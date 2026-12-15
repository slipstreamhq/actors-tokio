//! Runtime SWIM/gossip driver, `ClusterEvent` subscriber bus, and bounded
//! outbound remote death-watch registry for Horizon 2 Milestone 2.2.

use core::{cell::RefCell, fmt, time::Duration};
use std::{
    collections::{BTreeMap, BTreeSet},
    net::SocketAddr,
    rc::Rc,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
    time::Instant as StdInstant,
};

use actor_core::{
    ActorId, ClusterEvent, CorrelationId, DownEvent, ExitReason, HelloStatus, Incarnation,
    MemberStatus, NodeEpoch, NodeId, RegionId, RouteEpoch, ShardId, SharedWatchCallback,
    SubscriptionId, SwimAction, TabletId, WatcherId, WireFrame,
};

use crate::remote::{
    framing::{FrameReader, race_shutdown, write_single_frame_timeout},
    transport::{
        NodeTransportContext, dial_cluster_stream, push_control_frame, wire_max_frame_u32,
    },
};

const MAX_SEED_PROBE_TIMEOUT: Duration = Duration::from_secs(2);
const REMOTE_WATCHER_ID_TAG: u64 = 1u64 << 62;

type ClusterEventCallback = Arc<dyn Fn(ClusterEvent) + Send + Sync>;

struct ClusterEventBusState {
    next_id: u64,
    subscribers: BTreeMap<SubscriptionId, ClusterEventCallback>,
}

/// Thread-safe subscriber registry dispatching [`ClusterEvent`] notifications
/// strictly outside all transport locks.
pub(crate) struct ClusterEventBus {
    state: Mutex<ClusterEventBusState>,
}

impl fmt::Debug for ClusterEventBus {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ClusterEventBus").finish()
    }
}

impl ClusterEventBus {
    pub(crate) fn new() -> Self {
        Self {
            state: Mutex::new(ClusterEventBusState {
                next_id: 1,
                subscribers: BTreeMap::new(),
            }),
        }
    }

    pub(crate) fn subscribe(&self, callback: ClusterEventCallback) -> SubscriptionId {
        let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let id = SubscriptionId(guard.next_id);
        guard.next_id = guard.next_id.wrapping_add(1).max(1);
        guard.subscribers.insert(id, callback);
        id
    }

    pub(crate) fn unsubscribe(&self, id: SubscriptionId) -> bool {
        self.state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .subscribers
            .remove(&id)
            .is_some()
    }

    pub(crate) fn emit_all(&self, events: &[ClusterEvent]) {
        if events.is_empty() {
            return;
        }
        let callbacks: Vec<ClusterEventCallback> = {
            let guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
            if guard.subscribers.is_empty() {
                return;
            }
            guard.subscribers.values().cloned().collect()
        };
        for event in events {
            for cb in &callbacks {
                cb(event.clone());
            }
        }
    }

    pub(crate) fn clear(&self) {
        let dropped = {
            let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
            core::mem::take(&mut guard.subscribers)
        };
        drop(dropped);
    }
}

/// Target classification for an outbound remote death-watch subscription.
pub(crate) enum OutboundWatchKind {
    Entity {
        region_id: RegionId,
        tablet_id: TabletId,
        route_epoch: RouteEpoch,
        entity_key: Vec<u8>,
    },
    DirectActor {
        target: ActorId,
    },
}

/// Record describing an active outbound remote death-watch subscription.
pub(crate) struct OutboundWatchEntry {
    pub(crate) watch_id: CorrelationId,
    pub(crate) target_node: NodeId,
    pub(crate) kind: OutboundWatchKind,
    pub(crate) actor_id: ActorId,
    pub(crate) callback: SharedWatchCallback,
}

/// Bounded node-wide registry of outbound remote death-watch subscriptions.
pub(crate) struct RemoteWatchRegistry {
    max_watches: usize,
    next_id: AtomicU64,
    entries: Mutex<BTreeMap<CorrelationId, OutboundWatchEntry>>,
}

impl fmt::Debug for RemoteWatchRegistry {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RemoteWatchRegistry")
            .field("len", &self.len())
            .finish()
    }
}

impl RemoteWatchRegistry {
    pub(crate) fn new(max_watches: usize) -> Self {
        Self {
            max_watches: max_watches.max(1),
            next_id: AtomicU64::new(1),
            entries: Mutex::new(BTreeMap::new()),
        }
    }

    pub(crate) fn len(&self) -> usize {
        self.entries.lock().unwrap_or_else(|e| e.into_inner()).len()
    }

    pub(crate) fn alloc_watcher_id(&self) -> WatcherId {
        let seq = self.next_id.fetch_add(1, Ordering::Relaxed).max(1);
        WatcherId(REMOTE_WATCHER_ID_TAG | (seq & !REMOTE_WATCHER_ID_TAG))
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn register(
        &self,
        target_node: NodeId,
        region_id: RegionId,
        tablet_id: TabletId,
        route_epoch: RouteEpoch,
        entity_key: Vec<u8>,
        actor_id: ActorId,
        callback: SharedWatchCallback,
    ) -> Result<(WatcherId, CorrelationId), (WatcherId, SharedWatchCallback)> {
        let wid = self.alloc_watcher_id();
        let watch_id = CorrelationId(wid.0);
        let mut guard = self.entries.lock().unwrap_or_else(|e| e.into_inner());
        if guard.len() >= self.max_watches {
            drop(guard);
            return Err((wid, callback));
        }
        guard.insert(
            watch_id,
            OutboundWatchEntry {
                watch_id,
                target_node,
                kind: OutboundWatchKind::Entity {
                    region_id,
                    tablet_id,
                    route_epoch,
                    entity_key,
                },
                actor_id,
                callback,
            },
        );
        Ok((wid, watch_id))
    }

    pub(crate) fn register_direct_actor(
        &self,
        target_node: NodeId,
        target: ActorId,
        callback: SharedWatchCallback,
    ) -> Result<(WatcherId, CorrelationId), (WatcherId, SharedWatchCallback)> {
        let wid = self.alloc_watcher_id();
        let watch_id = CorrelationId(wid.0);
        let mut guard = self.entries.lock().unwrap_or_else(|e| e.into_inner());
        if guard.len() >= self.max_watches {
            drop(guard);
            return Err((wid, callback));
        }
        guard.insert(
            watch_id,
            OutboundWatchEntry {
                watch_id,
                target_node,
                kind: OutboundWatchKind::DirectActor { target },
                actor_id: target,
                callback,
            },
        );
        Ok((wid, watch_id))
    }

    pub(crate) fn remove(&self, wid: WatcherId) -> Option<(NodeId, OutboundWatchKind)> {
        let watch_id = CorrelationId(wid.0);
        let removed = {
            let mut guard = self.entries.lock().unwrap_or_else(|e| e.into_inner());
            guard.remove(&watch_id)
        };
        removed.map(|entry| (entry.target_node, entry.kind))
    }

    pub(crate) fn fire_one(&self, watch_id: CorrelationId, event: DownEvent) {
        let entry = {
            let mut guard = self.entries.lock().unwrap_or_else(|e| e.into_inner());
            guard.remove(&watch_id)
        };
        if let Some(entry) = entry {
            (entry.callback)(event);
        }
    }

    pub(crate) fn fail_node(&self, node: NodeId, node_epoch: NodeEpoch) {
        let matched: Vec<OutboundWatchEntry> = {
            let mut guard = self.entries.lock().unwrap_or_else(|e| e.into_inner());
            let ids: Vec<CorrelationId> = guard
                .iter()
                .filter_map(|(&id, entry)| {
                    if entry.target_node == node {
                        Some(id)
                    } else {
                        None
                    }
                })
                .collect();
            let mut drained = Vec::with_capacity(ids.len());
            for id in ids {
                if let Some(entry) = guard.remove(&id) {
                    drained.push(entry);
                }
            }
            drained
        };

        for entry in matched {
            let event = DownEvent {
                actor_id: entry.actor_id,
                incarnation: Incarnation(0),
                reason: ExitReason::NodeDown {
                    node,
                    node_epoch: node_epoch.as_u64(),
                },
            };
            (entry.callback)(event);
        }
    }

    pub(crate) fn watches_for_peer_shard(
        &self,
        peer: NodeId,
        source_shard: ShardId,
        num_shards: usize,
    ) -> Vec<WireFrame> {
        let guard = self.entries.lock().unwrap_or_else(|e| e.into_inner());
        let shards = num_shards.max(1);
        guard
            .values()
            .filter_map(|e| {
                if e.target_node != peer {
                    return None;
                }
                match &e.kind {
                    OutboundWatchKind::Entity {
                        region_id,
                        tablet_id,
                        route_epoch,
                        entity_key,
                    } if (tablet_id.as_usize() % shards) == source_shard.as_usize() => {
                        Some(WireFrame::WatchEntity {
                            watch_id: e.watch_id,
                            region_id: *region_id,
                            tablet_id: *tablet_id,
                            route_epoch: *route_epoch,
                            entity_key: entity_key.clone(),
                        })
                    }
                    OutboundWatchKind::DirectActor { target }
                        if (target.shard().as_usize() % shards) == source_shard.as_usize() =>
                    {
                        Some(WireFrame::WatchActor {
                            watch_id: e.watch_id,
                            target: *target,
                        })
                    }
                    _ => None,
                }
            })
            .collect()
    }

    pub(crate) fn clear(&self) {
        let dropped = {
            let mut guard = self.entries.lock().unwrap_or_else(|e| e.into_inner());
            core::mem::take(&mut *guard)
        };
        drop(dropped);
    }
}

/// Executes a batch of [`SwimAction`] directives outside all membership locks.
pub(crate) fn execute_swim_actions(actions: Vec<SwimAction>, ctx: &Arc<NodeTransportContext>) {
    if actions.is_empty() {
        return;
    }

    let mut events = Vec::new();
    for action in actions {
        match action {
            SwimAction::UpsertPeer { node_id, addr } => {
                ctx.upsert_peer(node_id, addr);
            }
            SwimAction::QuarantinePeer {
                node_id,
                node_epoch,
            } => {
                ctx.apply_quarantine(node_id, node_epoch);
            }
            SwimAction::SendPing {
                target,
                seq,
                digest,
                ..
            } => {
                let local_record = ctx
                    .membership
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .local_record();
                let link = ctx.peer_links.get_or_spawn(target, 0, ctx);
                if let Some(session) = link.active_session() {
                    let frame = WireFrame::GossipPing {
                        seq,
                        sender: local_record,
                        digest,
                    };
                    let _ = push_control_frame(
                        &session.lane,
                        &frame,
                        ctx.config.enable_crc32c,
                        session.max_frame_bytes,
                        &ctx.stats.frames_sent,
                    );
                }
            }
            SwimAction::SendPingReq {
                proxy,
                seq,
                target,
                target_addr,
                ..
            } => {
                let local_record = ctx
                    .membership
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .local_record();
                let link = ctx.peer_links.get_or_spawn(proxy, 0, ctx);
                if let Some(session) = link.active_session() {
                    let frame = WireFrame::GossipPingReq {
                        seq,
                        target_node: target,
                        target_addr,
                        requester_node: local_record.node_id,
                        requester_addr: local_record.addr,
                    };
                    let _ = push_control_frame(
                        &session.lane,
                        &frame,
                        ctx.config.enable_crc32c,
                        session.max_frame_bytes,
                        &ctx.stats.frames_sent,
                    );
                }
            }
            SwimAction::EmitEvent(ev) => {
                events.push(ev);
            }
        }
    }

    if !events.is_empty() {
        ctx.events.emit_all(&events);
    }
}

/// Spawns the Shard 0 SWIM gossip and seed discovery driver if gossip/seeds/discovery are enabled
/// (idempotent across calls; safe to trigger lazily via `ClusterNode::add_seed`).
pub(crate) fn start_gossip_driver(ctx: Arc<NodeTransportContext>) {
    if ctx.seeds.snapshot().is_empty()
        && ctx.config.seed_discovery.is_none()
        && !ctx.config.gossip_enabled
    {
        return;
    }
    ensure_gossip_driver_started(ctx);
}

pub(crate) fn ensure_gossip_driver_started(ctx: Arc<NodeTransportContext>) {
    if ctx
        .gossip_started
        .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
        .is_err()
    {
        return;
    }
    let ctx_s0 = Arc::clone(&ctx);
    if ctx
        .invoker
        .try_exec_on_shard(ShardId::LOCAL, move |_sys| {
            tokio::task::spawn_local(run_gossip_driver(ctx_s0));
        })
        .is_err()
    {
        ctx.gossip_started.store(false, Ordering::Release);
    }
}

struct SeedProbeGuard {
    addr: SocketAddr,
    in_flight: Rc<RefCell<BTreeSet<SocketAddr>>>,
}

impl Drop for SeedProbeGuard {
    fn drop(&mut self) {
        self.in_flight.borrow_mut().remove(&self.addr);
    }
}

struct DiscoveryPollGuard {
    in_flight: Rc<RefCell<bool>>,
}

impl Drop for DiscoveryPollGuard {
    fn drop(&mut self) {
        *self.in_flight.borrow_mut() = false;
    }
}

async fn run_gossip_driver(ctx: Arc<NodeTransportContext>) {
    let swim_cfg = ctx.config.swim;
    let tick_period = (swim_cfg.probe_interval / 4)
        .min(swim_cfg.direct_probe_timeout / 2)
        .min(Duration::from_millis(50))
        .max(Duration::from_millis(5));
    let seed_retry = swim_cfg.probe_interval.min(Duration::from_millis(250));
    let discovery_interval = ctx
        .config
        .seed_discovery_interval
        .max(Duration::from_millis(50));

    let in_flight_seeds: Rc<RefCell<BTreeSet<SocketAddr>>> = Rc::new(RefCell::new(BTreeSet::new()));
    let mut last_seed_attempt: BTreeMap<SocketAddr, StdInstant> = BTreeMap::new();
    let discovery_in_flight: Rc<RefCell<bool>> = Rc::new(RefCell::new(false));
    let mut last_discovery_attempt: Option<StdInstant> = None;

    loop {
        if ctx.shutdown.is_triggered() {
            break;
        }

        let now_std = StdInstant::now();
        if let Some(ref discovery) = ctx.config.seed_discovery {
            let due = last_discovery_attempt
                .is_none_or(|prev| now_std.saturating_duration_since(prev) >= discovery_interval);
            if due && !*discovery_in_flight.borrow() {
                last_discovery_attempt = Some(now_std);
                *discovery_in_flight.borrow_mut() = true;
                let disc = Arc::clone(discovery);
                let ctx_disc = Arc::clone(&ctx);
                let flag = Rc::clone(&discovery_in_flight);
                tokio::task::spawn_local(async move {
                    let _guard = DiscoveryPollGuard { in_flight: flag };
                    if let Some(Ok(addrs)) =
                        race_shutdown(disc.discover(), &ctx_disc.shutdown, None).await
                    {
                        ctx_disc.seeds.replace_discovered(addrs);
                    }
                });
            }
        }

        let (local_addr, known_alive_addrs, known_peer_ids) = {
            let guard = ctx.membership.lock().unwrap_or_else(|e| e.into_inner());
            let local_addr = guard.local_record().addr;
            let mut alive_addrs = BTreeSet::new();
            let mut peer_ids = BTreeSet::new();
            for m in guard.members() {
                peer_ids.insert(m.node_id);
                if m.status == MemberStatus::Alive {
                    alive_addrs.insert(m.addr);
                }
            }
            (local_addr, alive_addrs, peer_ids)
        };
        let bound_listen_addr = *ctx
            .bound_listen_addr
            .read()
            .unwrap_or_else(|e| e.into_inner());

        for seed_addr in ctx.seeds.snapshot() {
            if seed_addr == local_addr
                || seed_addr == bound_listen_addr
                || known_alive_addrs.contains(&seed_addr)
            {
                continue;
            }
            if in_flight_seeds.borrow().contains(&seed_addr) {
                continue;
            }
            if last_seed_attempt
                .get(&seed_addr)
                .is_some_and(|prev| now_std.saturating_duration_since(*prev) < seed_retry)
            {
                continue;
            }
            last_seed_attempt.insert(seed_addr, now_std);
            in_flight_seeds.borrow_mut().insert(seed_addr);
            let ctx_seed = Arc::clone(&ctx);
            let in_flight_clone = Rc::clone(&in_flight_seeds);
            tokio::task::spawn_local(probe_seed_once(seed_addr, ctx_seed, in_flight_clone));
        }

        for (peer_id, _addr) in ctx.peers.snapshot() {
            if peer_id != ctx.config.node_id && !known_peer_ids.contains(&peer_id) {
                let link = ctx.peer_links.get_or_spawn(peer_id, 0, &ctx);
                let _ = link.active_session();
            }
        }

        let actions = {
            let now = ctx.now_instant();
            ctx.membership
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .tick(now)
        };
        execute_swim_actions(actions, &ctx);

        let slept = race_shutdown(tokio::time::sleep(tick_period), &ctx.shutdown, None).await;
        if slept.is_none() {
            break;
        }
    }
}

async fn probe_seed_once(
    seed_addr: SocketAddr,
    ctx: Arc<NodeTransportContext>,
    in_flight: Rc<RefCell<BTreeSet<SocketAddr>>>,
) {
    let _guard = SeedProbeGuard {
        addr: seed_addr,
        in_flight,
    };
    let timeout = ctx.config.connect_timeout.min(MAX_SEED_PROBE_TIMEOUT);
    let Some(Ok(mut stream)) = dial_cluster_stream(seed_addr, timeout, &ctx, None).await else {
        return;
    };

    let hello = WireFrame::Hello {
        cluster_id: ctx.config.cluster_id,
        node_id: ctx.config.node_id,
        node_epoch: ctx.config.node_epoch,
        source_shard: ShardId::LOCAL,
        target_shard: ShardId::LOCAL,
        num_shards: ctx.num_shards as u16,
        initial_credits: ctx.config.initial_credits,
        max_frame_bytes: wire_max_frame_u32(ctx.config.max_frame_bytes),
    };
    let hs_timeout = ctx.config.handshake_timeout.min(MAX_SEED_PROBE_TIMEOUT);
    let wrote = race_shutdown(
        write_single_frame_timeout(
            &mut stream,
            &hello,
            ctx.config.enable_crc32c,
            ctx.config.max_frame_bytes,
            hs_timeout,
        ),
        &ctx.shutdown,
        None,
    )
    .await;
    if !matches!(wrote, Some(Ok(()))) {
        return;
    }
    ctx.stats.frames_sent.fetch_add(1, Ordering::Relaxed);

    let mut reader = FrameReader::new(ctx.config.max_frame_bytes);
    let ack_res = race_shutdown(
        reader.read_frame_timeout(&mut stream, hs_timeout),
        &ctx.shutdown,
        None,
    )
    .await;
    let Some(Ok(Some(WireFrame::HelloAck {
        status: HelloStatus::Ok,
        node_id: seed_node,
        node_epoch: seed_epoch,
        num_shards: seed_shards,
        max_frame_bytes: peer_max,
        ..
    }))) = ack_res
    else {
        return;
    };
    ctx.stats.frames_received.fetch_add(1, Ordering::Relaxed);

    if seed_node == ctx.config.node_id || ctx.is_quarantined(seed_node, seed_epoch) {
        return;
    }

    let effective_max = ctx.config.max_frame_bytes.min(peer_max as usize).max(64);
    reader.set_max_frame_bytes(effective_max);

    let (observe_actions, local_record, digest) = {
        let now = ctx.now_instant();
        let mut guard = ctx.membership.lock().unwrap_or_else(|e| e.into_inner());
        let acts = guard.observe_peer(seed_node, seed_epoch, seed_addr, seed_shards, now);
        let local = guard.local_record();
        let dig = guard.build_digest();
        (acts, local, dig)
    };
    execute_swim_actions(observe_actions, &ctx);

    let ping = WireFrame::GossipPing {
        seq: 0,
        sender: local_record,
        digest,
    };
    let ping_wrote = race_shutdown(
        write_single_frame_timeout(
            &mut stream,
            &ping,
            ctx.config.enable_crc32c,
            effective_max,
            hs_timeout,
        ),
        &ctx.shutdown,
        None,
    )
    .await;
    if !matches!(ping_wrote, Some(Ok(()))) {
        return;
    }
    ctx.stats.frames_sent.fetch_add(1, Ordering::Relaxed);

    let gossip_ack = race_shutdown(
        reader.read_frame_timeout(&mut stream, hs_timeout),
        &ctx.shutdown,
        None,
    )
    .await;
    if let Some(Ok(Some(WireFrame::GossipAck {
        seq,
        sender,
        digest,
    }))) = gossip_ack
    {
        ctx.stats.frames_received.fetch_add(1, Ordering::Relaxed);
        let actions = {
            let now = ctx.now_instant();
            ctx.membership
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .on_gossip_ack(seq, sender, &digest, now)
        };
        execute_swim_actions(actions, &ctx);
    }
}

/// Executes a bounded indirect SWIM proxy probe (`GossipPingReq`) against `target_addr`.
pub(crate) async fn run_indirect_proxy_probe(
    target_node: NodeId,
    target_addr: SocketAddr,
    timeout: Duration,
    ctx: &Arc<NodeTransportContext>,
) -> (bool, NodeEpoch) {
    let Some(Ok(mut stream)) = dial_cluster_stream(target_addr, timeout, ctx, None).await else {
        return (false, NodeEpoch(0));
    };

    let hello = WireFrame::Hello {
        cluster_id: ctx.config.cluster_id,
        node_id: ctx.config.node_id,
        node_epoch: ctx.config.node_epoch,
        source_shard: ShardId::LOCAL,
        target_shard: ShardId::LOCAL,
        num_shards: ctx.num_shards as u16,
        initial_credits: ctx.config.initial_credits,
        max_frame_bytes: wire_max_frame_u32(ctx.config.max_frame_bytes),
    };
    let wrote = race_shutdown(
        write_single_frame_timeout(
            &mut stream,
            &hello,
            ctx.config.enable_crc32c,
            ctx.config.max_frame_bytes,
            timeout,
        ),
        &ctx.shutdown,
        None,
    )
    .await;
    if !matches!(wrote, Some(Ok(()))) {
        return (false, NodeEpoch(0));
    }
    ctx.stats.frames_sent.fetch_add(1, Ordering::Relaxed);

    let mut reader = FrameReader::new(ctx.config.max_frame_bytes);
    let ack_res = race_shutdown(
        reader.read_frame_timeout(&mut stream, timeout),
        &ctx.shutdown,
        None,
    )
    .await;
    let Some(Ok(Some(WireFrame::HelloAck {
        status: HelloStatus::Ok,
        node_id,
        node_epoch,
        max_frame_bytes: peer_max,
        ..
    }))) = ack_res
    else {
        return (false, NodeEpoch(0));
    };
    ctx.stats.frames_received.fetch_add(1, Ordering::Relaxed);

    if node_id != target_node {
        return (false, NodeEpoch(0));
    }
    let effective_max = ctx.config.max_frame_bytes.min(peer_max as usize).max(64);
    reader.set_max_frame_bytes(effective_max);

    let (local_record, digest) = {
        let mut guard = ctx.membership.lock().unwrap_or_else(|e| e.into_inner());
        (guard.local_record(), guard.build_digest())
    };
    let ping = WireFrame::GossipPing {
        seq: 0,
        sender: local_record,
        digest,
    };
    let ping_wrote = race_shutdown(
        write_single_frame_timeout(
            &mut stream,
            &ping,
            ctx.config.enable_crc32c,
            effective_max,
            timeout,
        ),
        &ctx.shutdown,
        None,
    )
    .await;
    if !matches!(ping_wrote, Some(Ok(()))) {
        return (false, NodeEpoch(0));
    }
    ctx.stats.frames_sent.fetch_add(1, Ordering::Relaxed);

    let gossip_ack = race_shutdown(
        reader.read_frame_timeout(&mut stream, timeout),
        &ctx.shutdown,
        None,
    )
    .await;
    match gossip_ack {
        Some(Ok(Some(WireFrame::GossipAck { sender, .. }))) if sender.node_id == target_node => {
            ctx.stats.frames_received.fetch_add(1, Ordering::Relaxed);
            (true, node_epoch)
        }
        _ => (false, NodeEpoch(0)),
    }
}
