//! Glommio Shard 0 symmetric Raft topology driver, atomic `io_uring` Raft state
//! persistence, log compaction (`InstallSnapshot`), dynamic voter reconfiguration,
//! autonomous quorum Split-Brain Resolver (`SbrPolicy`), live two-phase tablet
//! drain/activation (`H2-1`, `H2-2`), and optional AP [`GossipRingTopologyProvider`]
//! (Horizon 2.3 / 2.4).

use core::{
    cell::{Cell, RefCell},
    fmt,
    future::Future,
    task::Poll,
    time::Duration,
};
use std::{
    collections::{BTreeMap, BTreeSet},
    path::{Path, PathBuf},
    rc::Rc,
    sync::{
        Arc, Mutex, RwLock,
        atomic::{AtomicU64, Ordering},
    },
    time::Instant as StdInstant,
};

use actor_core::{
    ActorId, ClusterEvent, CorrelationId, GossipRingTopology, LocalId, MailboxConfig, MailboxItem,
    MailboxReceiver, MemberRecord, MemberStatus, NodeEpoch, NodeId, RaftAction, RaftConfig,
    RaftLogEntry, RaftObserverSnapshot, RaftPersistentState, RaftRole, RaftSnapshotData,
    RaftTopologyNode, ReplyTo, RouteEpoch, RouteRejection, ShardId, SharedMailboxRx,
    SharedMailboxTx, TabletId, TabletMigration, TabletOwner, TabletTable, TopologyCommand,
    TopologyEffect, TopologyProvider, TopologyStateMachine, WireFrame, decode_raft_state,
    encode_raft_state, shared_mailbox,
};

use crate::{
    persistence::atomic_write_file,
    remote::{
        config::ClusterError,
        framing::race_shutdown,
        gossip::execute_swim_actions,
        transport::{NodeTransportContext, push_control_frame},
    },
};

const RAFT_STATE_FILE: &str = "raft_state.bin";
const RAFT_STATE_TMP: &str = "raft_state.bin.tmp";
const MAX_PENDING_PROPOSALS: usize = 4096;

/// Autonomous Split-Brain Resolver (SBR) and auto-rebalancing policy evaluated by the
/// elected symmetric Raft topology leader.
///
/// Only the Raft quorum leader — which by definition resides in the strict majority
/// partition — ever commits quarantine or rebalance actions. Minority partitions can
/// never elect a leader or commit Raft entries, guaranteeing `H2-1` single-writer
/// fencing across network splits without external coordinators.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum SbrPolicy {
    /// Manual control only (default): callers invoke [`RaftTopologyProvider::quarantine_node`],
    /// [`RaftTopologyProvider::register_node`], and [`RaftTopologyProvider::rebalance`] explicitly.
    #[default]
    Disabled,
    /// Quorum-backed Split-Brain Resolver: the elected Raft majority leader autonomously
    /// quarantines peers that remain unreachable for at least `stable_after`, and optionally
    /// auto-registers newly discovered `Alive` SWIM peers and auto-rebalances tablets.
    QuorumKeepMajority {
        /// Minimum continuous duration a peer must remain unreachable before the Raft
        /// leader commits `TopologyCommand::QuarantineNode`.
        stable_after: Duration,
        /// When `true`, the leader automatically executes two-phase tablet migrations
        /// whenever [`TopologyStateMachine::plan_rebalance`] reports an imbalanced placement.
        auto_rebalance: bool,
        /// When `true`, the leader automatically proposes `TopologyCommand::RegisterNode`
        /// for `Alive` SWIM peers not yet active in the Raft topology state machine.
        auto_register_members: bool,
    },
}

/// Configuration for starting a symmetric Raft topology control plane on a
/// [`crate::remote::ClusterNode`].
#[derive(Clone, Debug)]
pub struct RaftClusterConfig {
    /// Voting cluster members participating in Raft quorum elections and log replication.
    pub voters: Vec<NodeId>,
    /// Initial deterministic [`TabletTable`] snapshot agreed upon at cluster bootstrap.
    pub initial_table: TabletTable,
    /// Initial `(NodeId, num_shards)` capacity slots registered in [`TopologyStateMachine`].
    pub initial_nodes: Vec<(NodeId, u16)>,
    /// Raft election, heartbeat, replication, and snapshot compaction tuning parameters.
    pub raft: RaftConfig,
    /// Optional directory for atomic Glommio `io_uring` Raft state persistence (`raft_state.bin`).
    ///
    /// When `Some(dir)`, every Raft term, vote, compacted snapshot, and log entry is durably
    /// persisted (`write(.tmp) -> fdatasync -> rename -> dir.sync`) BEFORE transmitting outbound RPCs.
    pub state_dir: Option<PathBuf>,
    /// Autonomous quorum Split-Brain Resolver and auto-rebalancing policy (default [`SbrPolicy::Disabled`]).
    pub sbr_policy: SbrPolicy,
    /// When `true`, starts this node as a non-voting Raft learner (`Ongaro §4.2.1`) that
    /// joins an existing cluster via `InstallSnapshot` rather than bootstrapping a new cluster.
    pub join_existing: bool,
}

impl RaftClusterConfig {
    /// Creates a [`RaftClusterConfig`] with balanced round-robin initial tablets across `nodes`.
    pub fn new(num_tablets: usize, nodes: &[(NodeId, u16)]) -> Self {
        let voters: Vec<NodeId> = nodes.iter().map(|&(n, _)| n).collect();
        let initial_table = TabletTable::round_robin(num_tablets, nodes, RouteEpoch(1));
        Self {
            voters,
            initial_table,
            initial_nodes: nodes.to_vec(),
            raft: RaftConfig::default(),
            state_dir: None,
            sbr_policy: SbrPolicy::Disabled,
            join_existing: false,
        }
    }

    /// Creates a [`RaftClusterConfig`] for a node joining an existing Raft cluster as a
    /// non-voting learner (`Ongaro §4.2.1`).
    ///
    /// A learner never starts elections or grants votes until promoted via
    /// [`RaftTopologyProvider::add_voter`], and awaits an authoritative `InstallSnapshot`
    /// from the cluster leader so its [`TabletTable`] matches the cluster bit-for-bit.
    ///
    /// If [`Self::with_state_dir`] points to an existing `raft_state.bin` with a committed
    /// snapshot, the node recovers its durable voter/topology state directly from disk.
    pub fn join_existing() -> Self {
        let placeholder = TabletTable::new(
            RouteEpoch(0),
            vec![TabletOwner {
                node: NodeId(0),
                shard: ShardId::LOCAL,
                epoch: RouteEpoch(0),
            }],
        );
        Self {
            voters: Vec::new(),
            initial_table: placeholder,
            initial_nodes: Vec::new(),
            raft: RaftConfig::default(),
            state_dir: None,
            sbr_policy: SbrPolicy::Disabled,
            join_existing: true,
        }
    }

    /// Overrides the [`RaftConfig`] timing, batching, and compaction parameters.
    #[must_use]
    pub const fn with_raft_config(mut self, raft: RaftConfig) -> Self {
        self.raft = raft;
        self
    }

    /// Enables crash-safe atomic `io_uring` persistence of Raft state inside `dir`.
    #[must_use]
    pub fn with_state_dir(mut self, dir: impl Into<PathBuf>) -> Self {
        self.state_dir = Some(dir.into());
        self
    }

    /// Configures the autonomous Split-Brain Resolver and auto-rebalancing policy.
    #[must_use]
    pub const fn with_sbr_policy(mut self, policy: SbrPolicy) -> Self {
        self.sbr_policy = policy;
        self
    }
}

/// Configuration for cloud-native dynamic first-boot cluster formation via
/// [`crate::remote::ClusterNode::bootstrap_raft_topology`].
///
/// Allows every container/pod in a deployment to share the exact same configuration without
/// pre-baked initial voter lists:
/// - If durable Raft state with a snapshot exists in [`Self::state_dir`], the node recovers
///   immediately without re-bootstrapping.
/// - If any reachable peer already belongs to an active Raft cluster, the node joins as a
///   non-voting learner (`InstallSnapshot` catch-up) and optionally registers itself as an
///   active worker node.
/// - Otherwise, once at least [`Self::min_contact_nodes`] `Alive` nodes have been stably
///   discovered for [`Self::stable_margin`], the single lowest-[`NodeId`] coordinator forms
///   the initial Raft seed cluster and promotes the remaining initial candidates one by one
///   (`Ongaro §4.1` / `§4.2.1`), mathematically eliminating split-brain initial formation
///   whenever `min_contact_nodes > initial_fleet_size / 2`.
#[derive(Clone, Debug)]
pub struct BootstrapConfig {
    /// Minimum number of stably discovered `Alive` nodes (including self) required before
    /// forming a brand-new Raft cluster (recommended: `> initial_fleet_size / 2`, e.g. `3`).
    pub min_contact_nodes: usize,
    /// Number of virtual tablets to allocate when forming a brand-new cluster.
    pub num_tablets: usize,
    /// Continuous duration the `Alive` membership set must remain unchanged before the
    /// deterministic lowest-[`NodeId`] coordinator initiates first-boot formation.
    pub stable_margin: Duration,
    /// Maximum time [`crate::remote::ClusterNode::bootstrap_raft_topology`] will wait to
    /// join an existing cluster or form a new cluster before returning a timeout error.
    pub bootstrap_timeout: Duration,
    /// Interval between peer leader-discovery probes while bootstrapping.
    pub probe_interval: Duration,
    /// When `true` (default), a node joining an already-running cluster automatically proposes
    /// `TopologyCommand::RegisterNode` to the leader and awaits `InstallSnapshot` catch-up
    /// before returning. When `false`, the node starts in learner mode and returns immediately
    /// so an external operator or [`SbrPolicy`] can register/promote it.
    pub auto_register_on_join: bool,
    /// Raft election, heartbeat, replication, and snapshot compaction tuning parameters.
    pub raft: RaftConfig,
    /// Optional directory for atomic Glommio `io_uring` Raft state persistence (`raft_state.bin`).
    pub state_dir: Option<PathBuf>,
    /// Autonomous quorum Split-Brain Resolver and auto-rebalancing policy.
    pub sbr_policy: SbrPolicy,
}

impl BootstrapConfig {
    /// Creates a [`BootstrapConfig`] requiring `min_contact_nodes` stably discovered nodes
    /// and `num_tablets` virtual tablets on initial cluster formation.
    pub fn new(min_contact_nodes: usize, num_tablets: usize) -> Self {
        Self {
            min_contact_nodes: min_contact_nodes.max(1),
            num_tablets: num_tablets.max(1),
            stable_margin: Duration::from_millis(500),
            bootstrap_timeout: Duration::from_secs(30),
            probe_interval: Duration::from_millis(100),
            auto_register_on_join: true,
            raft: RaftConfig::default(),
            state_dir: None,
            sbr_policy: SbrPolicy::Disabled,
        }
    }

    /// Sets the continuous membership stability margin before first-boot formation.
    #[must_use]
    pub const fn with_stable_margin(mut self, margin: Duration) -> Self {
        self.stable_margin = margin;
        self
    }

    /// Sets the overall timeout for cluster bootstrap or existing-cluster join.
    #[must_use]
    pub const fn with_bootstrap_timeout(mut self, timeout: Duration) -> Self {
        self.bootstrap_timeout = timeout;
        self
    }

    /// Sets the interval between leader-discovery probe cycles during bootstrap.
    #[must_use]
    pub const fn with_probe_interval(mut self, interval: Duration) -> Self {
        self.probe_interval = interval;
        self
    }

    /// Configures whether late-joining nodes automatically propose `RegisterNode` to the
    /// active leader and await snapshot catch-up before returning.
    #[must_use]
    pub const fn with_auto_register_on_join(mut self, enabled: bool) -> Self {
        self.auto_register_on_join = enabled;
        self
    }

    /// Overrides the [`RaftConfig`] timing, batching, and compaction parameters.
    #[must_use]
    pub const fn with_raft_config(mut self, raft: RaftConfig) -> Self {
        self.raft = raft;
        self
    }

    /// Enables crash-safe atomic `io_uring` persistence of Raft state inside `dir`.
    #[must_use]
    pub fn with_state_dir(mut self, dir: impl Into<PathBuf>) -> Self {
        self.state_dir = Some(dir.into());
        self
    }

    /// Configures the autonomous Split-Brain Resolver and auto-rebalancing policy.
    #[must_use]
    pub const fn with_sbr_policy(mut self, policy: SbrPolicy) -> Self {
        self.sbr_policy = policy;
        self
    }
}

/// Result returned when proposing a [`TopologyCommand`] through the Shard 0 Raft driver.
#[derive(Debug)]
pub(crate) enum ProposeOutcome {
    Committed(u64),
    NotLeader(Option<NodeId>),
    Closed,
}

/// Commands dispatched to the single-owner Shard 0 symmetric Raft driver.
pub(crate) enum RaftDriverCmd {
    RequestVote {
        term: u64,
        candidate_id: NodeId,
        last_log_index: u64,
        last_log_term: u64,
    },
    RequestVoteResp {
        voter_id: NodeId,
        term: u64,
        vote_granted: bool,
    },
    AppendEntries {
        term: u64,
        leader_id: NodeId,
        prev_log_index: u64,
        prev_log_term: u64,
        entries: Vec<RaftLogEntry>,
        leader_commit: u64,
    },
    AppendEntriesResp {
        follower_id: NodeId,
        term: u64,
        success: bool,
        match_index: u64,
    },
    InstallSnapshot {
        term: u64,
        leader_id: NodeId,
        snapshot: RaftSnapshotData,
    },
    InstallSnapshotResp {
        follower_id: NodeId,
        term: u64,
        success: bool,
        match_index: u64,
    },
    Propose {
        command: TopologyCommand,
        reply: ReplyTo<ProposeOutcome>,
    },
    CompactSnapshot {
        reply: ReplyTo<bool>,
    },
}

/// Correlation registry for follower-to-leader forwarded [`WireFrame::RaftPropose`] calls.
pub(crate) struct RaftProposalRegistry {
    next_id: AtomicU64,
    pending: Mutex<BTreeMap<CorrelationId, ReplyTo<ProposeOutcome>>>,
}

impl fmt::Debug for RaftProposalRegistry {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RaftProposalRegistry").finish()
    }
}

impl RaftProposalRegistry {
    pub(crate) fn new() -> Self {
        Self {
            next_id: AtomicU64::new(1),
            pending: Mutex::new(BTreeMap::new()),
        }
    }

    pub(crate) fn register(
        &self,
    ) -> Result<(CorrelationId, actor_core::ReplyFuture<ProposeOutcome>), ClusterError> {
        let mut guard = self.pending.lock().unwrap_or_else(|e| e.into_inner());
        if guard.len() >= MAX_PENDING_PROPOSALS {
            return Err(ClusterError::InvalidConfig(String::from(
                "max pending Raft proposals exceeded",
            )));
        }
        let id = CorrelationId(self.next_id.fetch_add(1, Ordering::Relaxed).max(1));
        let (tx, rx) = ReplyTo::channel();
        guard.insert(id, tx);
        Ok((id, rx))
    }

    pub(crate) fn complete(
        &self,
        corr_id: CorrelationId,
        accepted: bool,
        leader_hint: Option<NodeId>,
        committed_index: u64,
    ) {
        let waiter = {
            let mut guard = self.pending.lock().unwrap_or_else(|e| e.into_inner());
            guard.remove(&corr_id)
        };
        if let Some(tx) = waiter {
            let outcome = if accepted {
                ProposeOutcome::Committed(committed_index)
            } else {
                ProposeOutcome::NotLeader(leader_hint)
            };
            let _ = tx.send(outcome);
        }
    }

    pub(crate) fn remove(&self, corr_id: CorrelationId) {
        let dropped = {
            let mut guard = self.pending.lock().unwrap_or_else(|e| e.into_inner());
            guard.remove(&corr_id)
        };
        drop(dropped);
    }

    pub(crate) fn fail_all(&self) {
        let drained = {
            let mut guard = self.pending.lock().unwrap_or_else(|e| e.into_inner());
            core::mem::take(&mut *guard)
        };
        for tx in drained.into_values() {
            let _ = tx.send(ProposeOutcome::Closed);
        }
    }
}

struct RaftSnapshot {
    state_machine: TopologyStateMachine,
    role: RaftRole,
    leader_id: Option<NodeId>,
    current_term: u64,
    commit_index: u64,
    last_applied: u64,
    last_log_index: u64,
    snapshot_index: u64,
    voters: Vec<NodeId>,
    awaiting_snapshot: bool,
    match_indices: BTreeMap<NodeId, u64>,
}

/// Symmetric Raft-backed CP [`TopologyProvider`] governing virtual-tablet ownership,
/// two-phase lease-fenced rebalancing (`H2-1`, `H2-2`), and authoritative cluster
/// quarantine (`H2-4`) with zero consensus overhead on the actor data plane.
pub struct RaftTopologyProvider {
    snapshot: Arc<RwLock<RaftSnapshot>>,
    driver_tx: SharedMailboxTx<RaftDriverCmd>,
    ctx: Arc<NodeTransportContext>,
}

impl fmt::Debug for RaftTopologyProvider {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let snap = self.snapshot.read().unwrap_or_else(|e| e.into_inner());
        f.debug_struct("RaftTopologyProvider")
            .field("role", &snap.role)
            .field("leader_id", &snap.leader_id)
            .field("term", &snap.current_term)
            .field("commit_index", &snap.commit_index)
            .finish()
    }
}

impl RaftTopologyProvider {
    /// Starts the Shard 0 symmetric Raft driver and returns the [`RaftTopologyProvider`].
    pub(crate) async fn start(
        config: RaftClusterConfig,
        ctx: Arc<NodeTransportContext>,
    ) -> Result<Arc<Self>, ClusterError> {
        let (init_reply, init_rx) = ReplyTo::<
            Result<(SharedRaftSnapshot, SharedMailboxTx<RaftDriverCmd>), ClusterError>,
        >::channel();
        let ctx_s0 = Arc::clone(&ctx);

        ctx.invoker
            .exec_on_shard(ShardId::LOCAL, move |_sys| {
                tokio::task::spawn_local(async move {
                    let persisted = match &config.state_dir {
                        Some(dir) => match load_raft_state_from_dir(dir).await {
                            Ok(st) => st,
                            Err(err) => {
                                let _ = init_reply.send(Err(err));
                                return;
                            }
                        },
                        None => None,
                    };

                    let now = ctx_s0.now_instant();
                    let node = if config.join_existing {
                        match persisted {
                            Some(st) => RaftTopologyNode::from_persistent_learner(
                                ctx_s0.config.node_id,
                                config.raft,
                                st,
                                now,
                            ),
                            None => RaftTopologyNode::new_learner(
                                ctx_s0.config.node_id,
                                config.raft,
                                now,
                            ),
                        }
                    } else {
                        match persisted {
                            Some(st) => RaftTopologyNode::from_persistent(
                                ctx_s0.config.node_id,
                                config.voters.clone(),
                                config.raft,
                                config.initial_table.clone(),
                                &config.initial_nodes,
                                st,
                                now,
                            ),
                            None => RaftTopologyNode::new(
                                ctx_s0.config.node_id,
                                config.voters.clone(),
                                config.raft,
                                config.initial_table.clone(),
                                &config.initial_nodes,
                                now,
                            ),
                        }
                    };

                    let snapshot = Arc::new(RwLock::new(RaftSnapshot {
                        state_machine: node.state_machine().clone(),
                        role: node.role(),
                        leader_id: node.leader_id(),
                        current_term: node.current_term(),
                        commit_index: node.commit_index(),
                        last_applied: node.last_applied(),
                        last_log_index: node.last_log_index(),
                        snapshot_index: node.snapshot_index(),
                        voters: node.voters().to_vec(),
                        awaiting_snapshot: node.is_awaiting_snapshot(),
                        match_indices: node.match_indices().clone(),
                    }));

                    let (tx, rx) = shared_mailbox::<RaftDriverCmd>(
                        ActorId::new(ctx_s0.config.node_id, ShardId::LOCAL, LocalId(u64::MAX - 1)),
                        MailboxConfig::bounded(4096),
                    );
                    ctx_s0.set_raft_driver(tx.clone());

                    let _ = init_reply.send(Ok((Arc::clone(&snapshot), tx.clone())));
                    run_raft_driver(
                        node,
                        config.state_dir,
                        config.sbr_policy,
                        snapshot,
                        tx,
                        rx,
                        ctx_s0,
                    )
                    .await;
                });
            })
            .await
            .map_err(|_| ClusterError::Closed)?;

        let (snapshot, driver_tx) = match init_rx.await {
            Ok(Ok(pair)) => pair,
            Ok(Err(err)) => return Err(err),
            Err(_) => return Err(ClusterError::Closed),
        };

        Ok(Arc::new(Self {
            snapshot,
            driver_tx,
            ctx,
        }))
    }

    /// Returns `true` if this node is currently the elected Raft topology leader.
    #[inline]
    pub fn is_leader(&self) -> bool {
        self.snapshot.read().unwrap_or_else(|e| e.into_inner()).role == RaftRole::Leader
    }

    /// Returns the local node's current [`RaftRole`].
    #[inline]
    pub fn role(&self) -> RaftRole {
        self.snapshot.read().unwrap_or_else(|e| e.into_inner()).role
    }

    /// Returns the current known Raft leader [`NodeId`], if elected.
    #[inline]
    pub fn leader_id(&self) -> Option<NodeId> {
        self.snapshot
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .leader_id
    }

    /// Returns the current Raft election term.
    #[inline]
    pub fn current_term(&self) -> u64 {
        self.snapshot
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .current_term
    }

    /// Returns the highest committed 1-based Raft log index.
    #[inline]
    pub fn commit_index(&self) -> u64 {
        self.snapshot
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .commit_index
    }

    /// Returns the highest applied 1-based Raft log index reflected in this node's topology table.
    #[inline]
    pub fn last_applied(&self) -> u64 {
        self.snapshot
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .last_applied
    }

    /// Returns the log index covered by the latest compacted Raft snapshot (`0` if none).
    #[inline]
    pub fn snapshot_index(&self) -> u64 {
        self.snapshot
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .snapshot_index
    }

    /// Returns the currently active sorted Raft voting membership list.
    pub fn voters(&self) -> Vec<NodeId> {
        self.snapshot
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .voters
            .clone()
    }

    /// Returns `true` if this node is currently in the active Raft voting quorum.
    #[inline]
    pub fn is_voter(&self) -> bool {
        self.snapshot
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .voters
            .contains(&self.ctx.config.node_id)
    }

    /// Returns `true` once this node holds an authoritative topology table (always `true`
    /// for seeded nodes, and becomes `true` on `join_existing` learners once the initial
    /// `InstallSnapshot` from the leader is installed).
    #[inline]
    pub fn is_synced(&self) -> bool {
        !self
            .snapshot
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .awaiting_snapshot
    }

    /// Returns all currently active `(NodeId, num_shards)` capacity slots replicated in
    /// this node's Raft topology state machine.
    pub fn active_nodes(&self) -> Vec<(NodeId, u16)> {
        self.snapshot
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .state_machine
            .nodes()
            .values()
            .filter(|info| info.active)
            .map(|info| (info.node_id, info.num_shards))
            .collect()
    }

    /// Returns the highest known replicated log index for `peer` on the current leader (`0` if unknown).
    #[inline]
    pub fn peer_match_index(&self, peer: NodeId) -> u64 {
        self.snapshot
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .match_indices
            .get(&peer)
            .copied()
            .unwrap_or(0)
    }

    /// Requests immediate compaction of applied Raft log entries into a durable snapshot
    /// (`raft_state.bin` when `state_dir` is configured).
    ///
    /// Returns `Ok(true)` if a new snapshot was compacted and durably persisted, or
    /// `Ok(false)` if no newly applied entries existed beyond the previous snapshot.
    pub async fn compact_snapshot(&self) -> Result<bool, ClusterError> {
        let (reply, rx) = ReplyTo::<bool>::channel();
        self.driver_tx
            .try_send(RaftDriverCmd::CompactSnapshot { reply })
            .map_err(|_| ClusterError::Closed)?;
        match race_shutdown(rx, &self.ctx.shutdown, None).await {
            Some(Ok(compacted)) => Ok(compacted),
            _ => Err(ClusterError::Closed),
        }
    }

    /// Waits until this node holds an authoritative topology table ([`Self::is_synced`])
    /// and has applied Raft entries through at least `min_index`, or until `timeout` elapses.
    pub async fn wait_until_applied(&self, min_index: u64, timeout: Duration) -> bool {
        let start = std::time::Instant::now();
        loop {
            if self.is_synced() && self.last_applied() >= min_index {
                return true;
            }
            if self.ctx.shutdown.is_triggered() || start.elapsed() >= timeout {
                return false;
            }
            if race_shutdown(
                tokio::time::sleep(Duration::from_millis(10)),
                &self.ctx.shutdown,
                None,
            )
            .await
            .is_none()
            {
                return false;
            }
        }
    }

    /// Waits until this node holds an authoritative topology table ([`Self::is_synced`])
    /// or until `timeout` elapses.
    pub async fn wait_until_synced(&self, timeout: Duration) -> bool {
        let start = std::time::Instant::now();
        loop {
            if self.is_synced() {
                return true;
            }
            if self.ctx.shutdown.is_triggered() || start.elapsed() >= timeout {
                return false;
            }
            if race_shutdown(
                tokio::time::sleep(Duration::from_millis(10)),
                &self.ctx.shutdown,
                None,
            )
            .await
            .is_none()
            {
                return false;
            }
        }
    }

    /// Waits until this node becomes an active voting Raft member ([`Self::is_voter`])
    /// or until `timeout` elapses.
    pub async fn wait_until_voter(&self, timeout: Duration) -> bool {
        let start = std::time::Instant::now();
        loop {
            if self.is_synced() && self.is_voter() {
                return true;
            }
            if self.ctx.shutdown.is_triggered() || start.elapsed() >= timeout {
                return false;
            }
            if race_shutdown(
                tokio::time::sleep(Duration::from_millis(10)),
                &self.ctx.shutdown,
                None,
            )
            .await
            .is_none()
            {
                return false;
            }
        }
    }

    /// Waits on the Raft leader until `peer` has acknowledged replication of at least
    /// `min_index` (via `AppendEntriesResp` or `InstallSnapshotResp`), or until `timeout` elapses.
    pub async fn wait_for_peer_catchup(
        &self,
        peer: NodeId,
        min_index: u64,
        timeout: Duration,
    ) -> bool {
        let start = std::time::Instant::now();
        loop {
            if self.peer_match_index(peer) >= min_index {
                return true;
            }
            if self.ctx.shutdown.is_triggered() || start.elapsed() >= timeout {
                return false;
            }
            if race_shutdown(
                tokio::time::sleep(Duration::from_millis(10)),
                &self.ctx.shutdown,
                None,
            )
            .await
            .is_none()
            {
                return false;
            }
        }
    }

    /// Dynamically adds `node_id` as a voting Raft member (Ongaro §4.1 single-server change).
    pub async fn add_voter(&self, node_id: NodeId) -> Result<u64, ClusterError> {
        self.propose(TopologyCommand::AddVoter { node_id }).await
    }

    /// Dynamically removes `node_id` from the voting Raft member set (Ongaro §4.1).
    ///
    /// If the current leader removes itself, it steps down cleanly upon commit so the
    /// remaining voters elect a successor.
    pub async fn remove_voter(&self, node_id: NodeId) -> Result<u64, ClusterError> {
        self.propose(TopologyCommand::RemoveVoter { node_id }).await
    }

    /// Returns a snapshot of all tablets currently undergoing Phase 1 drain.
    pub fn draining_tablets(&self) -> Vec<TabletMigration> {
        self.snapshot
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .state_machine
            .draining()
            .values()
            .copied()
            .collect()
    }

    /// Captures a non-blocking [`RaftObserverSnapshot`] of this node's Raft control-plane state.
    pub fn observer_snapshot(&self) -> RaftObserverSnapshot {
        let snap = self.snapshot.read().unwrap_or_else(|e| e.into_inner());
        RaftObserverSnapshot {
            role: snap.role,
            term: snap.current_term,
            leader_id: snap.leader_id,
            commit_index: snap.commit_index,
            last_applied: snap.last_applied,
            last_log_index: snap.last_log_index,
            voters: snap.voters.clone(),
            migrations: snap.state_machine.draining().values().copied().collect(),
        }
    }

    /// Waits until this cluster elects a Raft leader (or until `timeout` elapses).
    pub async fn wait_for_leader(&self, timeout: Duration) -> Option<NodeId> {
        let start = std::time::Instant::now();
        loop {
            if let Some(leader) = self.leader_id() {
                return Some(leader);
            }
            if self.ctx.shutdown.is_triggered() || start.elapsed() >= timeout {
                return None;
            }
            race_shutdown(
                tokio::time::sleep(Duration::from_millis(10)),
                &self.ctx.shutdown,
                None,
            )
            .await?;
        }
    }

    /// Proposes a [`TopologyCommand`] through Raft quorum, transparently forwarding
    /// to the current leader when invoked on a follower.
    pub async fn propose(&self, command: TopologyCommand) -> Result<u64, ClusterError> {
        propose_via_raft(&self.driver_tx, &self.ctx, command, Duration::from_secs(5)).await
    }

    /// Registers or reactivates a node `(node_id, num_shards)` in Raft topology.
    pub async fn register_node(
        &self,
        node_id: NodeId,
        num_shards: u16,
    ) -> Result<u64, ClusterError> {
        self.propose(TopologyCommand::RegisterNode {
            node_id,
            num_shards,
        })
        .await
    }

    /// Authoritatively commits monotonic quarantine for `(node_id, node_epoch)` via Raft quorum
    /// (`H2-4`), enforcing quarantine across every cluster member.
    pub async fn quarantine_node(
        &self,
        node_id: NodeId,
        node_epoch: NodeEpoch,
    ) -> Result<u64, ClusterError> {
        self.propose(TopologyCommand::QuarantineNode {
            node_id,
            node_epoch,
        })
        .await
    }

    /// Initiates a two-phase lease-fenced migration (`H2-1`, `H2-2`) of `tablet` to
    /// `(to_node, to_shard)` and awaits full Phase 2 `CommitMigration` completion.
    pub async fn migrate_tablet(
        &self,
        tablet: TabletId,
        to_node: NodeId,
        to_shard: ShardId,
    ) -> Result<TabletOwner, ClusterError> {
        let _ = self
            .propose(TopologyCommand::BeginMigration {
                tablet,
                to_node,
                to_shard,
            })
            .await?;

        let start = std::time::Instant::now();
        let deadline = Duration::from_secs(10);
        loop {
            {
                let snap = self.snapshot.read().unwrap_or_else(|e| e.into_inner());
                let is_draining = snap.state_machine.migration(tablet).is_some();
                if !is_draining
                    && let Some(owner) = snap.state_machine.owner(tablet)
                    && owner.node == to_node
                    && owner.shard == to_shard
                {
                    return Ok(owner);
                }
            }
            if self.ctx.shutdown.is_triggered() {
                return Err(ClusterError::Closed);
            }
            if start.elapsed() >= deadline {
                return Err(ClusterError::InvalidConfig(format!(
                    "timed out waiting for tablet {tablet} migration to {to_node}/{to_shard}"
                )));
            }
            let slept = race_shutdown(
                tokio::time::sleep(Duration::from_millis(10)),
                &self.ctx.shutdown,
                None,
            )
            .await;
            if slept.is_none() {
                return Err(ClusterError::Closed);
            }
        }
    }

    /// Plans and executes minimal balanced tablet migrations across all currently active
    /// nodes in the Raft topology, awaiting Phase 2 completion for every moved tablet.
    pub async fn rebalance(&self) -> Result<usize, ClusterError> {
        let plan = {
            let snap = self.snapshot.read().unwrap_or_else(|e| e.into_inner());
            snap.state_machine.plan_rebalance()
        };
        let mut moved = 0usize;
        for (tablet, to_node, to_shard) in plan {
            self.migrate_tablet(tablet, to_node, to_shard).await?;
            moved += 1;
        }
        Ok(moved)
    }
}

impl TopologyProvider for RaftTopologyProvider {
    fn current_table(&self) -> TabletTable {
        self.snapshot
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .state_machine
            .table()
            .clone()
    }

    fn num_tablets(&self) -> usize {
        self.snapshot
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .state_machine
            .table()
            .num_tablets()
    }

    fn owner(&self, tablet: TabletId) -> Option<TabletOwner> {
        self.snapshot
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .state_machine
            .owner(tablet)
    }

    fn validate_ownership(
        &self,
        tablet: TabletId,
        expected_epoch: RouteEpoch,
        local_node: NodeId,
        local_shard: Option<ShardId>,
    ) -> Result<TabletOwner, RouteRejection> {
        self.snapshot
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .state_machine
            .validate_ownership(tablet, expected_epoch, local_node, local_shard)
    }

    fn on_not_owner_hint(&self, tablet: TabletId, owner: TabletOwner) -> bool {
        self.snapshot
            .write()
            .unwrap_or_else(|e| e.into_inner())
            .state_machine
            .apply_owner_hint(tablet, owner)
    }
}

/// Optional AP [`TopologyProvider`] backed by [`GossipRingTopology`] for stateless
/// or idempotent entity regions that prioritize availability over single-writer CP safety.
///
/// Reacts directly to SWIM [`ClusterEvent`]s, dynamically activating gained local tablets
/// and draining lost local tablets without Raft consensus.
pub struct GossipRingTopologyProvider {
    local_node: NodeId,
    ring: RwLock<GossipRingTopology>,
    ctx: Arc<NodeTransportContext>,
}

impl fmt::Debug for GossipRingTopologyProvider {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("GossipRingTopologyProvider")
            .field("local_node", &self.local_node)
            .field("num_tablets", &self.num_tablets())
            .finish()
    }
}

impl GossipRingTopologyProvider {
    /// Creates an AP [`GossipRingTopologyProvider`] seeded with currently reachable SWIM peers.
    pub(crate) fn new(num_tablets: usize, ctx: Arc<NodeTransportContext>) -> Arc<Self> {
        let initial_peers: Vec<(NodeId, u16)> = {
            let guard = ctx.membership.lock().unwrap_or_else(|e| e.into_inner());
            guard
                .reachable_peers()
                .into_iter()
                .map(|m| (m.node_id, m.num_shards))
                .collect()
        };
        let ring = GossipRingTopology::new(
            ctx.config.node_id,
            ctx.num_shards as u16,
            num_tablets,
            &initial_peers,
        );
        Arc::new(Self {
            local_node: ctx.config.node_id,
            ring: RwLock::new(ring),
            ctx,
        })
    }

    /// Returns the currently active `(NodeId, num_shards)` ring membership snapshot.
    pub fn active_nodes(&self) -> Vec<(NodeId, u16)> {
        self.ring
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .active_nodes()
            .iter()
            .map(|(&n, &s)| (n, s))
            .collect()
    }
}

impl TopologyProvider for GossipRingTopologyProvider {
    fn current_table(&self) -> TabletTable {
        self.ring
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .table()
            .clone()
    }

    fn num_tablets(&self) -> usize {
        self.ring
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .table()
            .num_tablets()
    }

    fn owner(&self, tablet: TabletId) -> Option<TabletOwner> {
        self.ring
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .table()
            .owner(tablet)
    }

    fn validate_ownership(
        &self,
        tablet: TabletId,
        expected_epoch: RouteEpoch,
        local_node: NodeId,
        local_shard: Option<ShardId>,
    ) -> Result<TabletOwner, RouteRejection> {
        self.ring
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .table()
            .validate_ownership(tablet, expected_epoch, local_node, local_shard)
    }

    fn on_not_owner_hint(&self, tablet: TabletId, owner: TabletOwner) -> bool {
        self.ring
            .write()
            .unwrap_or_else(|e| e.into_inner())
            .on_not_owner_hint(tablet, owner)
    }

    fn on_cluster_event(&self, event: &ClusterEvent) {
        let (gained, lost) = {
            let mut ring = self.ring.write().unwrap_or_else(|e| e.into_inner());
            let before: BTreeMap<TabletId, ShardId> = ring
                .table()
                .local_tablets(self.local_node)
                .into_iter()
                .collect();
            if !ring.on_cluster_event(event) {
                return;
            }
            let after: BTreeMap<TabletId, ShardId> = ring
                .table()
                .local_tablets(self.local_node)
                .into_iter()
                .collect();
            let gained: Vec<(TabletId, ShardId)> = after
                .iter()
                .filter(|&(t, s)| before.get(t) != Some(s))
                .map(|(&t, &s)| (t, s))
                .collect();
            let lost: Vec<TabletId> = before
                .keys()
                .filter(|t| !after.contains_key(t))
                .copied()
                .collect();
            (gained, lost)
        };

        if gained.is_empty() && lost.is_empty() {
            return;
        }
        let invoker = self.ctx.invoker.clone();
        let ctx = Arc::clone(&self.ctx);
        let _ = invoker.try_exec_on_shard(ShardId::LOCAL, move |_sys| {
            tokio::task::spawn_local(async move {
                for tablet in lost {
                    ctx.regions.drain_tablet_all_regions(tablet).await;
                }
                for (tablet, shard) in gained {
                    ctx.regions.activate_tablet_all_regions(tablet, shard).await;
                }
            });
        });
    }
}

pub(crate) async fn propose_via_raft(
    driver_tx: &SharedMailboxTx<RaftDriverCmd>,
    ctx: &Arc<NodeTransportContext>,
    command: TopologyCommand,
    timeout: Duration,
) -> Result<u64, ClusterError> {
    let start = std::time::Instant::now();
    loop {
        if ctx.shutdown.is_triggered() {
            return Err(ClusterError::Closed);
        }
        let (reply, rx) = ReplyTo::<ProposeOutcome>::channel();
        if driver_tx
            .try_send(RaftDriverCmd::Propose { command, reply })
            .is_err()
        {
            return Err(ClusterError::Closed);
        }
        let outcome = match race_shutdown(rx, &ctx.shutdown, None).await {
            Some(Ok(o)) => o,
            _ => return Err(ClusterError::Closed),
        };
        match outcome {
            ProposeOutcome::Committed(idx) => return Ok(idx),
            ProposeOutcome::Closed => return Err(ClusterError::Closed),
            ProposeOutcome::NotLeader(Some(leader)) if leader != ctx.config.node_id => {
                if let Ok(idx) = forward_propose_to_leader(leader, command, ctx).await {
                    return Ok(idx);
                }
            }
            ProposeOutcome::NotLeader(_) => {}
        }

        if start.elapsed() >= timeout {
            return Err(ClusterError::InvalidConfig(String::from(
                "Raft proposal timed out waiting for quorum leader",
            )));
        }
        let slept = race_shutdown(
            tokio::time::sleep(Duration::from_millis(20)),
            &ctx.shutdown,
            None,
        )
        .await;
        if slept.is_none() {
            return Err(ClusterError::Closed);
        }
    }
}

async fn send_propose_rpc(
    target: NodeId,
    command: TopologyCommand,
    timeout: Duration,
    ctx: &Arc<NodeTransportContext>,
) -> Result<ProposeOutcome, ClusterError> {
    let link = ctx.peer_links.get_or_spawn(target, 0, ctx);
    let session = match link.active_session() {
        Some(s) => s,
        None => {
            let connected = race_shutdown_timeout(
                link.wait_connected(),
                &ctx.shutdown,
                timeout.min(Duration::from_millis(300)),
            )
            .await;
            if !matches!(connected, Some(Ok(()))) {
                return Err(ClusterError::Closed);
            }
            link.active_session().ok_or(ClusterError::Closed)?
        }
    };

    let (corr_id, rx) = ctx.raft_proposals.register()?;
    struct ProposalGuard<'a> {
        reg: &'a RaftProposalRegistry,
        id: Option<CorrelationId>,
    }
    impl Drop for ProposalGuard<'_> {
        fn drop(&mut self) {
            if let Some(id) = self.id.take() {
                self.reg.remove(id);
            }
        }
    }
    let mut guard = ProposalGuard {
        reg: &ctx.raft_proposals,
        id: Some(corr_id),
    };

    let frame = WireFrame::RaftPropose { corr_id, command };
    if !push_control_frame(
        &session.lane,
        &frame,
        ctx.config.enable_crc32c,
        session.max_frame_bytes,
        &ctx.stats.frames_sent,
    ) {
        return Err(ClusterError::Closed);
    }

    let mut rx_fut = core::pin::pin!(rx);
    let mut timer = core::pin::pin!(tokio::time::sleep(timeout));
    let mut shut_fut = core::pin::pin!(ctx.shutdown.wait());
    let outcome = core::future::poll_fn(|cx| {
        if ctx.shutdown.is_triggered() {
            return Poll::Ready(None);
        }
        if let Poll::Ready(res) = rx_fut.as_mut().poll(cx) {
            return Poll::Ready(Some(res));
        }
        if timer.as_mut().poll(cx).is_ready() || shut_fut.as_mut().poll(cx).is_ready() {
            return Poll::Ready(None);
        }
        Poll::Pending
    })
    .await;
    guard.id = None;

    match outcome {
        Some(Ok(res)) => Ok(res),
        _ => Err(ClusterError::Closed),
    }
}

async fn forward_propose_to_leader(
    leader: NodeId,
    command: TopologyCommand,
    ctx: &Arc<NodeTransportContext>,
) -> Result<u64, ClusterError> {
    match send_propose_rpc(leader, command, Duration::from_millis(500), ctx).await {
        Ok(ProposeOutcome::Committed(idx)) => Ok(idx),
        _ => Err(ClusterError::Closed),
    }
}

/// Probes `peer` using an existing `RaftPropose(Noop)` RPC to detect whether `peer`
/// already belongs to an active Raft cluster, returning the active leader [`NodeId`] if found.
pub(crate) async fn probe_peer_for_raft_leader(
    ctx: &Arc<NodeTransportContext>,
    peer: NodeId,
    timeout: Duration,
) -> Option<NodeId> {
    if peer == ctx.config.node_id || timeout.is_zero() {
        return None;
    }
    match send_propose_rpc(peer, TopologyCommand::Noop, timeout, ctx).await {
        Ok(ProposeOutcome::Committed(_)) => Some(peer),
        Ok(ProposeOutcome::NotLeader(Some(leader))) => Some(leader),
        _ => None,
    }
}

/// Proposes `command` directly to `initial_leader`, following leader-hint redirects and
/// retrying across transient address-discovery/election gaps until `timeout` elapses.
pub(crate) async fn propose_direct_to_leader(
    ctx: &Arc<NodeTransportContext>,
    initial_leader: NodeId,
    command: TopologyCommand,
    timeout: Duration,
) -> Result<u64, ClusterError> {
    let start = StdInstant::now();
    let mut target = initial_leader;
    loop {
        if ctx.shutdown.is_triggered() {
            return Err(ClusterError::Closed);
        }
        let remaining = timeout.saturating_sub(start.elapsed());
        if remaining.is_zero() {
            return Err(ClusterError::Io(std::io::Error::new(
                std::io::ErrorKind::TimedOut,
                "timed out proposing topology command to Raft leader",
            )));
        }
        if target != ctx.config.node_id {
            match send_propose_rpc(
                target,
                command,
                remaining.min(Duration::from_millis(500)),
                ctx,
            )
            .await
            {
                Ok(ProposeOutcome::Committed(idx)) => return Ok(idx),
                Ok(ProposeOutcome::NotLeader(Some(new_leader)))
                    if new_leader != ctx.config.node_id =>
                {
                    target = new_leader;
                    continue;
                }
                _ => {}
            }
        }
        if let Some(observed) = ctx.observed_raft_leader()
            && observed != ctx.config.node_id
        {
            target = observed;
        }
        let sleep_dur = Duration::from_millis(25).min(timeout.saturating_sub(start.elapsed()));
        if !sleep_dur.is_zero()
            && race_shutdown(tokio::time::sleep(sleep_dur), &ctx.shutdown, None)
                .await
                .is_none()
        {
            return Err(ClusterError::Closed);
        }
    }
}

/// Checks on Shard 0 whether `dir/raft_state.bin` exists and contains a committed Raft snapshot.
pub(crate) async fn check_persisted_raft_snapshot(
    ctx: &Arc<NodeTransportContext>,
    dir: PathBuf,
) -> Result<bool, ClusterError> {
    let (reply, rx) = ReplyTo::<Result<bool, ClusterError>>::channel();
    ctx.invoker
        .exec_on_shard(ShardId::LOCAL, move |_sys| {
            tokio::task::spawn_local(async move {
                let res = load_raft_state_from_dir(&dir)
                    .await
                    .map(|opt| opt.is_some_and(|st| st.snapshot.is_some()));
                let _ = reply.send(res);
            });
        })
        .await
        .map_err(|_| ClusterError::Closed)?;
    match race_shutdown(rx, &ctx.shutdown, None).await {
        Some(Ok(res)) => res,
        _ => Err(ClusterError::Closed),
    }
}

async fn run_raft_driver(
    mut node: RaftTopologyNode,
    state_dir: Option<PathBuf>,
    sbr_policy: SbrPolicy,
    snapshot: Arc<RwLock<RaftSnapshot>>,
    driver_tx: SharedMailboxTx<RaftDriverCmd>,
    rx: SharedMailboxRx<RaftDriverCmd>,
    ctx: Arc<NodeTransportContext>,
) {
    let tick_period = (node.config().heartbeat_interval / 3)
        .min(Duration::from_millis(15))
        .max(Duration::from_millis(5));
    let mut commit_waiters: BTreeMap<u64, Vec<ReplyTo<ProposeOutcome>>> = BTreeMap::new();
    let mut draining_spawned: BTreeSet<(TabletId, RouteEpoch)> = BTreeSet::new();
    let mut activated_epochs: BTreeMap<TabletId, RouteEpoch> = BTreeMap::new();
    let mut last_raft_contact: BTreeMap<NodeId, StdInstant> = BTreeMap::new();
    let mut sbr_unreachable_since: BTreeMap<NodeId, StdInstant> = BTreeMap::new();
    let sbr_quarantine_inflight: Rc<RefCell<BTreeSet<(NodeId, NodeEpoch)>>> =
        Rc::new(RefCell::new(BTreeSet::new()));
    let sbr_register_inflight: Rc<RefCell<BTreeSet<(NodeId, u16)>>> =
        Rc::new(RefCell::new(BTreeSet::new()));
    let sbr_rebalance_inflight: Rc<Cell<bool>> = Rc::new(Cell::new(false));

    for info in node.state_machine().nodes().values() {
        if let Some(q_epoch) = info.quarantined_epoch {
            let swim_acts = ctx
                .membership
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .quarantine_node(info.node_id, q_epoch);
            execute_swim_actions(swim_acts, &ctx);
        }
    }

    for (tablet, _) in node
        .state_machine()
        .table()
        .local_tablets(ctx.config.node_id)
    {
        if node.state_machine().migration(tablet).is_none()
            && let Some(owner) = node.state_machine().owner(tablet)
        {
            activated_epochs.insert(tablet, owner.epoch);
        }
    }

    loop {
        if ctx.shutdown.is_triggered() {
            break;
        }

        enum WakeEvent {
            Cmd(RaftDriverCmd),
            Tick,
            Shutdown,
        }

        let wake = {
            let mut recv_fut = core::pin::pin!(rx.recv());
            let mut timer = core::pin::pin!(tokio::time::sleep(tick_period));
            let mut shut_fut = core::pin::pin!(ctx.shutdown.wait());
            core::future::poll_fn(|cx| {
                if ctx.shutdown.is_triggered() {
                    return Poll::Ready(WakeEvent::Shutdown);
                }
                if let Poll::Ready(item) = recv_fut.as_mut().poll(cx) {
                    return match item {
                        Some(MailboxItem::User(cmd)) => Poll::Ready(WakeEvent::Cmd(cmd)),
                        Some(MailboxItem::System(_)) => Poll::Ready(WakeEvent::Tick),
                        None => Poll::Ready(WakeEvent::Shutdown),
                    };
                }
                if timer.as_mut().poll(cx).is_ready() {
                    return Poll::Ready(WakeEvent::Tick);
                }
                if shut_fut.as_mut().poll(cx).is_ready() {
                    return Poll::Ready(WakeEvent::Shutdown);
                }
                Poll::Pending
            })
            .await
        };

        let mut pending_cmds = Vec::new();
        match wake {
            WakeEvent::Shutdown => break,
            WakeEvent::Cmd(cmd) => {
                pending_cmds.push(cmd);
                for _ in 0..32 {
                    match rx.try_recv() {
                        Some(MailboxItem::User(more)) => pending_cmds.push(more),
                        Some(MailboxItem::System(_)) => {}
                        None => break,
                    }
                }
            }
            WakeEvent::Tick => {}
        }

        let mut all_actions = Vec::new();
        let mut compact_replies: Vec<(ReplyTo<bool>, bool)> = Vec::new();
        let now = ctx.now_instant();
        let now_wall = StdInstant::now();

        for cmd in pending_cmds {
            match cmd {
                RaftDriverCmd::RequestVote {
                    term,
                    candidate_id,
                    last_log_index,
                    last_log_term,
                } => {
                    last_raft_contact.insert(candidate_id, now_wall);
                    all_actions.extend(node.on_request_vote(
                        term,
                        candidate_id,
                        last_log_index,
                        last_log_term,
                        now,
                    ));
                }
                RaftDriverCmd::RequestVoteResp {
                    voter_id,
                    term,
                    vote_granted,
                } => {
                    last_raft_contact.insert(voter_id, now_wall);
                    all_actions.extend(node.on_request_vote_resp(
                        voter_id,
                        term,
                        vote_granted,
                        now,
                    ));
                }
                RaftDriverCmd::AppendEntries {
                    term,
                    leader_id,
                    prev_log_index,
                    prev_log_term,
                    entries,
                    leader_commit,
                } => {
                    last_raft_contact.insert(leader_id, now_wall);
                    all_actions.extend(node.on_append_entries(
                        term,
                        leader_id,
                        prev_log_index,
                        prev_log_term,
                        &entries,
                        leader_commit,
                        now,
                    ));
                }
                RaftDriverCmd::AppendEntriesResp {
                    follower_id,
                    term,
                    success,
                    match_index,
                } => {
                    last_raft_contact.insert(follower_id, now_wall);
                    all_actions.extend(node.on_append_entries_resp(
                        follower_id,
                        term,
                        success,
                        match_index,
                        now,
                    ));
                }
                RaftDriverCmd::InstallSnapshot {
                    term,
                    leader_id,
                    snapshot: snap_data,
                } => {
                    last_raft_contact.insert(leader_id, now_wall);
                    all_actions.extend(node.on_install_snapshot(term, leader_id, snap_data, now));
                }
                RaftDriverCmd::InstallSnapshotResp {
                    follower_id,
                    term,
                    success,
                    match_index,
                } => {
                    last_raft_contact.insert(follower_id, now_wall);
                    all_actions.extend(node.on_install_snapshot_resp(
                        follower_id,
                        term,
                        success,
                        match_index,
                        now,
                    ));
                }
                RaftDriverCmd::Propose { command, reply } => match node.propose(command, now) {
                    Ok((idx, acts)) => {
                        if node.commit_index() >= idx {
                            let _ = reply.send(ProposeOutcome::Committed(idx));
                        } else {
                            commit_waiters.entry(idx).or_default().push(reply);
                        }
                        all_actions.extend(acts);
                    }
                    Err(hint) => {
                        let _ = reply.send(ProposeOutcome::NotLeader(hint));
                    }
                },
                RaftDriverCmd::CompactSnapshot { reply } => {
                    let compacted = node.compact_log();
                    if compacted {
                        all_actions.push(RaftAction::PersistState);
                    }
                    compact_replies.push((reply, compacted));
                }
            }
        }

        all_actions.extend(node.tick(now));

        let needs_persist = all_actions
            .iter()
            .any(|a| matches!(a, RaftAction::PersistState));
        if needs_persist
            && let Some(ref dir) = state_dir
            && persist_raft_state_atomic(dir, &node.persistent_state())
                .await
                .is_err()
        {
            continue;
        }

        {
            let mut snap = snapshot.write().unwrap_or_else(|e| e.into_inner());
            snap.state_machine = node.state_machine().clone();
            snap.role = node.role();
            snap.leader_id = node.leader_id();
            snap.current_term = node.current_term();
            snap.commit_index = node.commit_index();
            snap.last_applied = node.last_applied();
            snap.last_log_index = node.last_log_index();
            snap.snapshot_index = node.snapshot_index();
            snap.voters = node.voters().to_vec();
            snap.awaiting_snapshot = node.is_awaiting_snapshot();
            snap.match_indices = node.match_indices().clone();
        }

        for (reply, compacted) in compact_replies {
            let _ = reply.send(compacted);
        }

        let committed = node.commit_index();
        let ready_keys: Vec<u64> = commit_waiters
            .range(..=committed)
            .map(|(&k, _)| k)
            .collect();
        for idx in ready_keys {
            if let Some(waiters) = commit_waiters.remove(&idx) {
                for tx in waiters {
                    let _ = tx.send(ProposeOutcome::Committed(idx));
                }
            }
        }
        if !node.is_leader() && !commit_waiters.is_empty() {
            let hint = node.leader_id();
            let stale = core::mem::take(&mut commit_waiters);
            for waiters in stale.into_values() {
                for tx in waiters {
                    let _ = tx.send(ProposeOutcome::NotLeader(hint));
                }
            }
        }

        for action in all_actions {
            match action {
                RaftAction::PersistState => {}
                RaftAction::LeadershipChanged {
                    role: RaftRole::Leader,
                    ..
                } => {
                    sbr_unreachable_since.clear();
                    for &nid in node.state_machine().nodes().keys() {
                        last_raft_contact.insert(nid, now_wall);
                    }
                    let orphaned: Vec<(TabletId, RouteEpoch)> = node
                        .state_machine()
                        .draining()
                        .values()
                        .filter(|m| {
                            node.state_machine()
                                .nodes()
                                .get(&m.from_node)
                                .is_none_or(|info| !info.active)
                        })
                        .map(|m| (m.tablet, m.drain_epoch))
                        .collect();
                    for (tablet, drain_epoch) in orphaned {
                        let tx_c = driver_tx.clone();
                        let ctx_c = Arc::clone(&ctx);
                        tokio::task::spawn_local(async move {
                            let _ = propose_via_raft(
                                &tx_c,
                                &ctx_c,
                                TopologyCommand::CommitMigration {
                                    tablet,
                                    drain_epoch,
                                },
                                Duration::from_secs(3),
                            )
                            .await;
                        });
                    }
                }
                RaftAction::LeadershipChanged { .. } => {}
                RaftAction::SendRequestVote {
                    to,
                    term,
                    candidate_id,
                    last_log_index,
                    last_log_term,
                } => {
                    send_raft_frame(
                        to,
                        &WireFrame::RaftRequestVote {
                            term,
                            candidate_id,
                            last_log_index,
                            last_log_term,
                        },
                        &ctx,
                    );
                }
                RaftAction::SendRequestVoteResp {
                    to,
                    term,
                    vote_granted,
                } => {
                    send_raft_frame(
                        to,
                        &WireFrame::RaftRequestVoteResp {
                            term,
                            voter_id: ctx.config.node_id,
                            vote_granted,
                        },
                        &ctx,
                    );
                }
                RaftAction::SendAppendEntries {
                    to,
                    term,
                    leader_id,
                    prev_log_index,
                    prev_log_term,
                    entries,
                    leader_commit,
                } => {
                    send_raft_frame(
                        to,
                        &WireFrame::RaftAppendEntries {
                            term,
                            leader_id,
                            prev_log_index,
                            prev_log_term,
                            entries,
                            leader_commit,
                        },
                        &ctx,
                    );
                }
                RaftAction::SendAppendEntriesResp {
                    to,
                    term,
                    success,
                    match_index,
                } => {
                    send_raft_frame(
                        to,
                        &WireFrame::RaftAppendEntriesResp {
                            term,
                            follower_id: ctx.config.node_id,
                            success,
                            match_index,
                        },
                        &ctx,
                    );
                }
                RaftAction::SendInstallSnapshot {
                    to,
                    term,
                    leader_id,
                    snapshot: snap_data,
                } => {
                    send_raft_frame(
                        to,
                        &WireFrame::RaftInstallSnapshot {
                            term,
                            leader_id,
                            snapshot: snap_data,
                        },
                        &ctx,
                    );
                }
                RaftAction::SendInstallSnapshotResp {
                    to,
                    term,
                    success,
                    match_index,
                } => {
                    send_raft_frame(
                        to,
                        &WireFrame::RaftInstallSnapshotResp {
                            term,
                            follower_id: ctx.config.node_id,
                            success,
                            match_index,
                        },
                        &ctx,
                    );
                }
                RaftAction::SnapshotInstalled => {
                    for info in node.state_machine().nodes().values() {
                        if let Some(q_epoch) = info.quarantined_epoch {
                            let swim_acts = ctx
                                .membership
                                .lock()
                                .unwrap_or_else(|e| e.into_inner())
                                .quarantine_node(info.node_id, q_epoch);
                            execute_swim_actions(swim_acts, &ctx);
                        }
                    }

                    let mut desired_local: BTreeMap<TabletId, (ShardId, RouteEpoch)> =
                        BTreeMap::new();
                    for (tablet, shard) in node
                        .state_machine()
                        .table()
                        .local_tablets(ctx.config.node_id)
                    {
                        if node.state_machine().migration(tablet).is_none()
                            && let Some(owner) = node.state_machine().owner(tablet)
                        {
                            desired_local.insert(tablet, (shard, owner.epoch));
                        }
                    }

                    let to_drain: Vec<TabletId> = activated_epochs
                        .keys()
                        .filter(|t| !desired_local.contains_key(t))
                        .copied()
                        .collect();
                    for tablet in &to_drain {
                        activated_epochs.remove(tablet);
                    }

                    let mut to_activate: Vec<(TabletId, ShardId)> = Vec::new();
                    for (tablet, (shard, epoch)) in desired_local {
                        if activated_epochs.get(&tablet).copied() != Some(epoch) {
                            activated_epochs.insert(tablet, epoch);
                            to_activate.push((tablet, shard));
                        }
                    }

                    if !to_drain.is_empty() || !to_activate.is_empty() {
                        let ctx_s = Arc::clone(&ctx);
                        tokio::task::spawn_local(async move {
                            for tablet in to_drain {
                                ctx_s.regions.drain_tablet_all_regions(tablet).await;
                            }
                            for (tablet, shard) in to_activate {
                                ctx_s
                                    .regions
                                    .activate_tablet_all_regions(tablet, shard)
                                    .await;
                            }
                        });
                    }

                    for &migration in node.state_machine().draining().values() {
                        if migration.from_node == ctx.config.node_id
                            && draining_spawned.insert((migration.tablet, migration.drain_epoch))
                        {
                            let ctx_d = Arc::clone(&ctx);
                            let tx_d = driver_tx.clone();
                            tokio::task::spawn_local(async move {
                                drain_stream_and_finish_migration(migration, ctx_d, tx_d).await;
                            });
                        }
                    }
                }
                RaftAction::ApplyEffect { effect, .. } => match effect {
                    TopologyEffect::QuarantineNode {
                        node_id,
                        node_epoch,
                    } => {
                        let swim_acts = ctx
                            .membership
                            .lock()
                            .unwrap_or_else(|e| e.into_inner())
                            .quarantine_node(node_id, node_epoch);
                        execute_swim_actions(swim_acts, &ctx);

                        if node.is_leader() {
                            let orphan_migs: Vec<(TabletId, RouteEpoch)> = node
                                .state_machine()
                                .draining()
                                .values()
                                .filter(|m| m.from_node == node_id)
                                .map(|m| (m.tablet, m.drain_epoch))
                                .collect();
                            for (tablet, drain_epoch) in orphan_migs {
                                let tx_c = driver_tx.clone();
                                let ctx_c = Arc::clone(&ctx);
                                tokio::task::spawn_local(async move {
                                    let _ = propose_via_raft(
                                        &tx_c,
                                        &ctx_c,
                                        TopologyCommand::CommitMigration {
                                            tablet,
                                            drain_epoch,
                                        },
                                        Duration::from_secs(3),
                                    )
                                    .await;
                                });
                            }
                        }
                    }
                    TopologyEffect::BeginDrain { migration } => {
                        if node.state_machine().migration(migration.tablet) != Some(migration) {
                            continue;
                        }
                        if !draining_spawned.insert((migration.tablet, migration.drain_epoch)) {
                            continue;
                        }
                        if migration.from_node == ctx.config.node_id {
                            let ctx_d = Arc::clone(&ctx);
                            let tx_d = driver_tx.clone();
                            tokio::task::spawn_local(async move {
                                drain_stream_and_finish_migration(migration, ctx_d, tx_d).await;
                            });
                        } else if node.is_leader() {
                            let from_inactive = node
                                .state_machine()
                                .nodes()
                                .get(&migration.from_node)
                                .is_none_or(|info| !info.active);
                            if from_inactive {
                                let ctx_c = Arc::clone(&ctx);
                                let tx_c = driver_tx.clone();
                                tokio::task::spawn_local(async move {
                                    let _ = propose_via_raft(
                                        &tx_c,
                                        &ctx_c,
                                        TopologyCommand::CommitMigration {
                                            tablet: migration.tablet,
                                            drain_epoch: migration.drain_epoch,
                                        },
                                        Duration::from_secs(5),
                                    )
                                    .await;
                                });
                            }
                        }
                    }
                    TopologyEffect::CommitMigration {
                        tablet, new_owner, ..
                    } => {
                        if new_owner.node == ctx.config.node_id
                            && node.state_machine().owner(tablet) == Some(new_owner)
                            && node.state_machine().migration(tablet).is_none()
                            && activated_epochs.get(&tablet).copied() != Some(new_owner.epoch)
                        {
                            activated_epochs.insert(tablet, new_owner.epoch);
                            let ctx_a = Arc::clone(&ctx);
                            tokio::task::spawn_local(async move {
                                ctx_a
                                    .regions
                                    .activate_tablet_all_regions(tablet, new_owner.shard)
                                    .await;
                            });
                        }
                    }
                    TopologyEffect::AbortMigration { tablet, owner } => {
                        if owner.node == ctx.config.node_id
                            && node.state_machine().owner(tablet) == Some(owner)
                            && node.state_machine().migration(tablet).is_none()
                            && activated_epochs.get(&tablet).copied() != Some(owner.epoch)
                        {
                            activated_epochs.insert(tablet, owner.epoch);
                            let ctx_a = Arc::clone(&ctx);
                            tokio::task::spawn_local(async move {
                                ctx_a
                                    .regions
                                    .activate_tablet_all_regions(tablet, owner.shard)
                                    .await;
                            });
                        }
                    }
                    TopologyEffect::NodeRegistered { .. }
                    | TopologyEffect::VotersUpdated { .. } => {}
                },
            }
        }

        if node.is_leader()
            && let SbrPolicy::QuorumKeepMajority {
                stable_after,
                auto_rebalance,
                auto_register_members,
            } = sbr_policy
        {
            evaluate_leader_sbr(
                &node,
                stable_after,
                auto_rebalance,
                auto_register_members,
                now_wall,
                &last_raft_contact,
                &mut sbr_unreachable_since,
                &sbr_quarantine_inflight,
                &sbr_register_inflight,
                &sbr_rebalance_inflight,
                &driver_tx,
                &ctx,
            );
        }
    }

    for waiters in commit_waiters.into_values() {
        for tx in waiters {
            let _ = tx.send(ProposeOutcome::Closed);
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn evaluate_leader_sbr(
    node: &RaftTopologyNode,
    stable_after: Duration,
    auto_rebalance: bool,
    auto_register_members: bool,
    now_wall: StdInstant,
    last_raft_contact: &BTreeMap<NodeId, StdInstant>,
    sbr_unreachable_since: &mut BTreeMap<NodeId, StdInstant>,
    sbr_quarantine_inflight: &Rc<RefCell<BTreeSet<(NodeId, NodeEpoch)>>>,
    sbr_register_inflight: &Rc<RefCell<BTreeSet<(NodeId, u16)>>>,
    sbr_rebalance_inflight: &Rc<Cell<bool>>,
    driver_tx: &SharedMailboxTx<RaftDriverCmd>,
    ctx: &Arc<NodeTransportContext>,
) {
    let members: Vec<MemberRecord> = {
        let guard = ctx.membership.lock().unwrap_or_else(|e| e.into_inner());
        guard.members()
    };
    let member_map: BTreeMap<NodeId, MemberRecord> =
        members.iter().copied().map(|m| (m.node_id, m)).collect();

    if auto_register_members {
        for m in &members {
            if m.node_id == ctx.config.node_id || m.status != MemberStatus::Alive {
                continue;
            }
            let needs_register = match node.state_machine().nodes().get(&m.node_id) {
                None => true,
                Some(info) => {
                    !info.active && info.quarantined_epoch.is_none_or(|q| m.node_epoch > q)
                }
            };
            if needs_register {
                let key = (m.node_id, m.num_shards.max(1));
                if sbr_register_inflight.borrow_mut().insert(key) {
                    let inflight = Rc::clone(sbr_register_inflight);
                    let tx_r = driver_tx.clone();
                    let ctx_r = Arc::clone(ctx);
                    tokio::task::spawn_local(async move {
                        let _ = propose_via_raft(
                            &tx_r,
                            &ctx_r,
                            TopologyCommand::RegisterNode {
                                node_id: key.0,
                                num_shards: key.1,
                            },
                            Duration::from_secs(3),
                        )
                        .await;
                        inflight.borrow_mut().remove(&key);
                    });
                }
            }
        }
    }

    let raft_stale_window = node
        .config()
        .heartbeat_interval
        .saturating_mul(4)
        .max(Duration::from_millis(100));

    let active_peers: Vec<(NodeId, Option<NodeEpoch>)> = node
        .state_machine()
        .nodes()
        .iter()
        .filter(|&(&nid, info)| nid != ctx.config.node_id && info.active)
        .map(|(&nid, info)| (nid, info.quarantined_epoch))
        .collect();

    for (peer_id, prev_q_epoch) in active_peers {
        let swim_rec = member_map.get(&peer_id).copied();
        let swim_down = swim_rec.is_some_and(|r| {
            matches!(
                r.status,
                MemberStatus::Unreachable | MemberStatus::Quarantined
            )
        });
        let is_voter = node.voters().contains(&peer_id);
        let raft_silent = last_raft_contact
            .get(&peer_id)
            .is_none_or(|&last| now_wall.duration_since(last) >= raft_stale_window);

        let down_candidate = if is_voter {
            swim_down && raft_silent
        } else {
            swim_down
        };

        if down_candidate {
            let since = *sbr_unreachable_since.entry(peer_id).or_insert(now_wall);
            if now_wall.duration_since(since) >= stable_after {
                let target_epoch = swim_rec.map(|r| r.node_epoch).unwrap_or_else(|| {
                    NodeEpoch(prev_q_epoch.map_or(1, |e| e.as_u64().saturating_add(1)))
                });
                let key = (peer_id, target_epoch);
                if sbr_quarantine_inflight.borrow_mut().insert(key) {
                    let inflight = Rc::clone(sbr_quarantine_inflight);
                    let tx_q = driver_tx.clone();
                    let ctx_q = Arc::clone(ctx);
                    tokio::task::spawn_local(async move {
                        let _ = propose_via_raft(
                            &tx_q,
                            &ctx_q,
                            TopologyCommand::QuarantineNode {
                                node_id: key.0,
                                node_epoch: key.1,
                            },
                            Duration::from_secs(3),
                        )
                        .await;
                        inflight.borrow_mut().remove(&key);
                    });
                }
            }
        } else {
            sbr_unreachable_since.remove(&peer_id);
        }
    }

    if auto_rebalance
        && node.state_machine().draining().is_empty()
        && !sbr_rebalance_inflight.get()
        && let Some(&(tablet, to_node, to_shard)) = node.state_machine().plan_rebalance().first()
    {
        sbr_rebalance_inflight.set(true);
        let flag = Rc::clone(sbr_rebalance_inflight);
        let tx_m = driver_tx.clone();
        let ctx_m = Arc::clone(ctx);
        tokio::task::spawn_local(async move {
            let _ = propose_via_raft(
                &tx_m,
                &ctx_m,
                TopologyCommand::BeginMigration {
                    tablet,
                    to_node,
                    to_shard,
                },
                Duration::from_secs(5),
            )
            .await;
            flag.set(false);
        });
    }
}

async fn drain_stream_and_finish_migration(
    migration: TabletMigration,
    ctx: Arc<NodeTransportContext>,
    driver_tx: SharedMailboxTx<RaftDriverCmd>,
) {
    ctx.regions.drain_tablet_all_regions(migration.tablet).await;
    let command = match stream_tablet_state_for_migration(migration, &ctx).await {
        Ok(()) => TopologyCommand::CommitMigration {
            tablet: migration.tablet,
            drain_epoch: migration.drain_epoch,
        },
        Err(_) => TopologyCommand::AbortMigration {
            tablet: migration.tablet,
            drain_epoch: migration.drain_epoch,
        },
    };
    let _ = propose_via_raft(&driver_tx, &ctx, command, Duration::from_secs(5)).await;
}

async fn stream_tablet_state_for_migration(
    migration: TabletMigration,
    ctx: &Arc<NodeTransportContext>,
) -> Result<(), ClusterError> {
    let dispatchers = ctx.regions.all();
    if dispatchers.is_empty() {
        return Ok(());
    }

    let local_transfer = migration.to_node == ctx.config.node_id;
    let initial_cap = ctx
        .config
        .max_frame_bytes
        .saturating_sub(64)
        .clamp(1024, 256 * 1024);

    let mut remote_session = None;

    for dispatcher in dispatchers {
        let mut exported_cap = remote_session.as_ref().map_or(
            initial_cap,
            |s: &crate::remote::transport::ActiveSession| {
                s.max_frame_bytes
                    .min(ctx.config.max_frame_bytes)
                    .saturating_sub(64)
                    .clamp(1024, 256 * 1024)
            },
        );
        let mut chunks = dispatcher
            .export_tablet_state(migration.tablet, migration.from_shard, exported_cap)
            .await?;
        if chunks.is_empty() {
            continue;
        }
        if local_transfer {
            for chunk in chunks {
                dispatcher
                    .import_tablet_state_chunk(migration.tablet, migration.to_shard, chunk)
                    .await?;
            }
            continue;
        }

        if remote_session.is_none() {
            let link = ctx.peer_links.get_or_spawn(migration.to_node, 0, ctx);
            let sess = match link.active_session() {
                Some(s) => s,
                None => {
                    let connected = race_shutdown_timeout(
                        link.wait_connected(),
                        &ctx.shutdown,
                        Duration::from_secs(3),
                    )
                    .await;
                    if !matches!(connected, Some(Ok(()))) {
                        return Err(ClusterError::Closed);
                    }
                    link.active_session().ok_or(ClusterError::Closed)?
                }
            };
            let peer_cap = sess
                .max_frame_bytes
                .min(ctx.config.max_frame_bytes)
                .saturating_sub(64)
                .clamp(1024, 256 * 1024);
            if peer_cap < exported_cap {
                exported_cap = peer_cap;
                chunks = dispatcher
                    .export_tablet_state(migration.tablet, migration.from_shard, exported_cap)
                    .await?;
            }
            remote_session = Some(sess);
        }

        let sess = remote_session.as_ref().ok_or(ClusterError::Closed)?;
        let transfer_id = ctx.tablet_transfer_acks.next_transfer_id();
        let total = chunks.len();
        for (idx, chunk) in chunks.into_iter().enumerate() {
            let chunk_seq = idx as u32;
            let ack_rx = ctx.tablet_transfer_acks.register(transfer_id, chunk_seq);

            struct TransferAckGuard<'a> {
                ctx: &'a NodeTransportContext,
                transfer_id: CorrelationId,
                chunk_seq: u32,
            }
            impl Drop for TransferAckGuard<'_> {
                fn drop(&mut self) {
                    self.ctx
                        .tablet_transfer_acks
                        .remove(self.transfer_id, self.chunk_seq);
                }
            }
            let _guard = TransferAckGuard {
                ctx: ctx.as_ref(),
                transfer_id,
                chunk_seq,
            };

            let frame = WireFrame::TabletStateChunk {
                transfer_id,
                region_id: dispatcher.region_id(),
                tablet_id: migration.tablet,
                target_shard: migration.to_shard,
                drain_epoch: migration.drain_epoch,
                chunk_seq,
                is_last: idx + 1 == total,
                payload: chunk,
            };
            if !push_control_frame(
                &sess.lane,
                &frame,
                ctx.config.enable_crc32c,
                sess.max_frame_bytes,
                &ctx.stats.frames_sent,
            ) {
                return Err(ClusterError::Closed);
            }

            let ack = race_shutdown_timeout(ack_rx, &ctx.shutdown, Duration::from_secs(5)).await;
            match ack {
                Some(Ok(true)) => {}
                _ => return Err(ClusterError::Closed),
            }
        }
    }

    Ok(())
}

async fn race_shutdown_timeout<F: Future>(
    fut: F,
    shutdown: &crate::remote::framing::ShutdownSignal,
    timeout: Duration,
) -> Option<F::Output> {
    let mut fut = core::pin::pin!(fut);
    let mut timer = core::pin::pin!(tokio::time::sleep(timeout));
    let mut shut_fut = core::pin::pin!(shutdown.wait());
    core::future::poll_fn(|cx| {
        if shutdown.is_triggered() {
            return Poll::Ready(None);
        }
        if let Poll::Ready(out) = fut.as_mut().poll(cx) {
            return Poll::Ready(Some(out));
        }
        if timer.as_mut().poll(cx).is_ready() || shut_fut.as_mut().poll(cx).is_ready() {
            return Poll::Ready(None);
        }
        Poll::Pending
    })
    .await
}

fn send_raft_frame(target: NodeId, frame: &WireFrame, ctx: &Arc<NodeTransportContext>) {
    if target == ctx.config.node_id {
        return;
    }
    let link = ctx.peer_links.get_or_spawn(target, 0, ctx);
    if let Some(session) = link.active_session() {
        let _ = push_control_frame(
            &session.lane,
            frame,
            ctx.config.enable_crc32c,
            session.max_frame_bytes,
            &ctx.stats.frames_sent,
        );
    }
}

async fn persist_raft_state_atomic(
    dir: &Path,
    state: &RaftPersistentState,
) -> Result<(), ClusterError> {
    let dir_owned = dir.to_path_buf();
    let dir_for_create = dir_owned.clone();
    tokio::task::spawn_blocking(move || std::fs::create_dir_all(&dir_for_create))
        .await
        .map_err(|_| ClusterError::Closed)??;

    let mut encoded = Vec::new();
    encode_raft_state(state, &mut encoded)
        .map_err(|err| ClusterError::InvalidConfig(format!("raft state encode error: {err}")))?;

    let tmp_path = dir_owned.join(RAFT_STATE_TMP);
    let final_path = dir_owned.join(RAFT_STATE_FILE);

    atomic_write_file(dir_owned, tmp_path, final_path, encoded, true)
        .await
        .map_err(|err| ClusterError::Runtime(format!("raft state persistence error: {err}")))
}

async fn load_raft_state_from_dir(dir: &Path) -> Result<Option<RaftPersistentState>, ClusterError> {
    let final_path = dir.join(RAFT_STATE_FILE);
    let raw = tokio::task::spawn_blocking(move || match std::fs::read(&final_path) {
        Ok(bytes) => Ok(Some(bytes)),
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(err) => Err(err),
    })
    .await
    .map_err(|_| ClusterError::Closed)??;

    let Some(raw) = raw else {
        return Ok(None);
    };
    let state = decode_raft_state(&raw)
        .map_err(|err| ClusterError::InvalidConfig(format!("corrupt raft state file: {err}")))?;
    Ok(Some(state))
}

type SharedRaftSnapshot = Arc<RwLock<RaftSnapshot>>;
