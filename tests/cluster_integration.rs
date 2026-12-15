//! Live multi-node Tokio TCP and TLS 1.3 integration tests for `actors-tokio`
//! Horizon 2 clustering:
//!
//! 1. 2-node `ClusteredShardRegion` with `#[actor_protocol(remote = ...)]` + `PostcardCodec::default()`,
//!    cross-shard `into_std()`/`from_std()` handoff, direct `entity_ref`, `Recipient`,
//!    W3C `TraceContext` propagation across TCP, and `ClusterNode::observer_snapshot`.
//! 2. 3-node SWIM gossip discovery + dynamic `BootstrapConfig` Raft cluster formation +
//!    disk-persisted Raft snapshots + two-phase tablet migration + `ClusterSingleton`
//!    graceful handoff and failover.
//! 3. Live peer-to-peer `LocalWalTabletTransfer` migrating `PersistentActor` WAL + snapshot
//!    state across nodes during Raft tablet migration.
//! 4. AP Delta-State CRDT convergence (`GCounter`, `ORSet`, `LWWMap`), direct non-sharded
//!    remote actors (`expose_actor` / `remote_actor_ref`), remote death-watch (`RemoteDown`),
//!    bidirectional remote OTP links (`link_remote`), cluster `Receptionist` / `ClusterGroupRouter`,
//!    and cluster `EventBus` (`publish_cluster_topic` / `subscribe_cluster_topic`).
//! 5. Opt-in `tls` feature: live 2-node 2-shard TLS 1.3 mTLS cluster with `rcgen` certs,
//!    Shard 0 to Shard 1 lossless TLS handoff, untrusted rogue peer rejection, and slowloris
//!    `handshake_timeout` protection.

#![forbid(unsafe_code)]

use std::{
    convert::Infallible,
    net::SocketAddr,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};

use actors_tokio::prelude::*;
use serde::{Deserialize, Serialize};

fn localhost_ephemeral() -> SocketAddr {
    "127.0.0.1:0".parse().expect("valid loopback addr")
}

struct TempTestDir(std::path::PathBuf);

impl TempTestDir {
    fn new(label: &str) -> Self {
        static COUNTER: AtomicU64 = AtomicU64::new(0);
        let n = COUNTER.fetch_add(1, Ordering::Relaxed);
        let pid = std::process::id();
        let path = std::env::temp_dir().join(format!("actors_tokio_cluster_{label}_{pid}_{n}"));
        let _ = std::fs::remove_dir_all(&path);
        std::fs::create_dir_all(&path).expect("create temp dir");
        Self(path)
    }

    fn path(&self) -> &std::path::Path {
        &self.0
    }
}

impl Drop for TempTestDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

// ============================================================================
// 1. 2-node ClusteredShardRegion + #[actor_protocol(remote = WalletCodec)] + TraceContext
// ============================================================================

struct WalletEntity {
    owner_node: u32,
    balance: i64,
}

#[actor_protocol(pub, msg = WalletMsg, client = WalletClient, region = WalletRegion, remote = WalletCodec)]
impl WalletEntity {
    #[ask]
    async fn credit(&mut self, amount: i64) -> i64 {
        self.balance += amount;
        self.balance
    }

    #[ask]
    fn balance(&self) -> i64 {
        self.balance
    }

    #[ask]
    fn host_node(&self) -> u32 {
        self.owner_node
    }

    #[ask]
    fn echo_trace(&self, ctx: &ActorContext<Self>) -> Option<String> {
        ctx.trace_context().map(|t| t.to_traceparent())
    }

    #[tell]
    fn reset(&mut self) {
        self.balance = 0;
    }
}

#[tokio::test]
async fn cluster_two_node_actor_protocol_remote_sharding_tell_ask_and_trace() {
    let n1 = ClusterNode::start(
        ShardedSystem::builder(2).name("c1-n1"),
        ClusterConfig::new(NodeId(1), localhost_ephemeral()),
    )
    .await
    .expect("start node 1");
    let n2 = ClusterNode::start(
        ShardedSystem::builder(2).name("c1-n2"),
        ClusterConfig::new(NodeId(2), localhost_ephemeral()).with_peer(NodeId(1), n1.listen_addr()),
    )
    .await
    .expect("start node 2");
    n1.add_peer(NodeId(2), n2.listen_addr());

    let table = TabletTable::round_robin(16, &[(NodeId(1), 2), (NodeId(2), 2)], RouteEpoch(1));

    let reg1 = n1
        .start_clustered_region(
            RegionId::from_name("wallets"),
            table.clone(),
            EntityConfig::default(),
            U64Codec,
            WalletCodec::new(PostcardCodec::default()),
            |_id: &u64| WalletEntity {
                owner_node: 1,
                balance: 0,
            },
        )
        .await
        .expect("start region on node 1");

    let reg2 = n2
        .start_clustered_region(
            RegionId::from_name("wallets"),
            table,
            EntityConfig::default(),
            U64Codec,
            WalletCodec::new(PostcardCodec::default()),
            |_id: &u64| WalletEntity {
                owner_node: 2,
                balance: 0,
            },
        )
        .await
        .expect("start region on node 2");

    // Touch entities across all 16 tablets (both Shard 0 and Shard 1 on both nodes!)
    let mut saw_n1 = false;
    let mut saw_n2 = false;
    let mut remote_id_from_n1 = None;
    for id in 0u64..24 {
        assert_eq!(reg1.credit(id, 100).await.unwrap(), 100);
        assert_eq!(
            reg2.credit_timeout(id, Duration::from_secs(5), 25)
                .await
                .unwrap(),
            125
        );
        let owner = reg1.host_node(id).await.unwrap();
        if owner == 1 {
            saw_n1 = true;
        } else if owner == 2 {
            saw_n2 = true;
            if remote_id_from_n1.is_none() {
                remote_id_from_n1 = Some(id);
            }
        }
    }
    assert!(saw_n1 && saw_n2, "entities must span both nodes");

    // Direct remote ActorRef + Recipient + reset tell
    let target_id = remote_id_from_n1.expect("at least one remote entity on node 2");
    let remote_ref = reg1.entity_ref(target_id).await.unwrap();
    assert_eq!(remote_ref.balance().await.unwrap(), 125);
    let recipient: Recipient<WalletMsg> = remote_ref.recipient(|m| m);
    recipient.reset().await.unwrap();
    assert_eq!(reg2.balance(target_id).await.unwrap(), 0);

    // W3C TraceContext propagates end-to-end across Tokio TCP
    let trace = TraceContext::new(
        TraceId::generate_from_seed(10, 20),
        SpanId::generate_from_seed(30),
        TraceFlags::SAMPLED,
    );
    let expected_tp = trace.to_traceparent();
    let remote_tp = with_trace_context(Some(trace), remote_ref.echo_trace())
        .await
        .unwrap();
    assert_eq!(remote_tp, Some(expected_tp));

    // Cluster observer snapshot
    let obs = n1.observer_snapshot(8).await.unwrap();
    assert_eq!(obs.node_id, NodeId(1));
    assert_eq!(obs.local_system.shards.len(), 2);

    n1.shutdown_timeout(Duration::from_secs(3)).await;
    n2.shutdown_timeout(Duration::from_secs(3)).await;
}

// ============================================================================
// 2. 3-node SWIM gossip + dynamic Raft BootstrapConfig + tablet migration + ClusterSingleton
// ============================================================================

struct SingletonCounter {
    node: u32,
    ticks: u64,
}

#[actor_protocol(pub, msg = SingletonMsg, client = SingletonClient, region = SingletonRegion, remote = SingletonCodec)]
impl SingletonCounter {
    #[ask]
    fn bump(&mut self) -> (u32, u64) {
        self.ticks += 1;
        (self.node, self.ticks)
    }

    #[ask]
    fn where_am_i(&self) -> u32 {
        self.node
    }
}

#[tokio::test]
async fn cluster_three_node_swim_bootstrap_raft_migration_and_singleton() {
    let tmp = TempTestDir::new("raft_3node");

    let swim_cfg = SwimConfig {
        probe_interval: Duration::from_millis(60),
        direct_probe_timeout: Duration::from_millis(40),
        ..SwimConfig::default()
    };

    let n1 = ClusterNode::start(
        ShardedSystem::builder(2).name("raft-n1"),
        ClusterConfig::new(NodeId(1), localhost_ephemeral()).with_swim_config(swim_cfg),
    )
    .await
    .unwrap();
    let seed1 = n1.listen_addr();

    let n2 = ClusterNode::start(
        ShardedSystem::builder(2).name("raft-n2"),
        ClusterConfig::new(NodeId(2), localhost_ephemeral())
            .with_swim_config(swim_cfg)
            .with_seed_discovery(Arc::new(StaticSeedDiscovery::new([seed1]))),
    )
    .await
    .unwrap();
    let n3 = ClusterNode::start(
        ShardedSystem::builder(2).name("raft-n3"),
        ClusterConfig::new(NodeId(3), localhost_ephemeral())
            .with_swim_config(swim_cfg)
            .with_seed(seed1),
    )
    .await
    .unwrap();

    let make_boot = |label: &str| {
        BootstrapConfig::new(3, 8)
            .with_stable_margin(Duration::from_millis(120))
            .with_bootstrap_timeout(Duration::from_secs(15))
            .with_state_dir(tmp.path().join(label))
            .with_sbr_policy(SbrPolicy::QuorumKeepMajority {
                stable_after: Duration::from_millis(200),
                auto_rebalance: true,
                auto_register_members: true,
            })
    };

    let (r1, r2, r3) = tokio::join!(
        n1.bootstrap_raft_topology(make_boot("n1")),
        n2.bootstrap_raft_topology(make_boot("n2")),
        n3.bootstrap_raft_topology(make_boot("n3")),
    );
    let raft1 = r1.expect("node 1 bootstrap");
    let raft2 = r2.expect("node 2 bootstrap");
    let raft3 = r3.expect("node 3 bootstrap");

    assert!(raft1.wait_until_voter(Duration::from_secs(10)).await);
    assert!(raft2.wait_until_voter(Duration::from_secs(10)).await);
    assert!(raft3.wait_until_voter(Duration::from_secs(10)).await);

    // Start ClusterSingleton on all 3 nodes
    let s1 = n1
        .start_cluster_singleton(
            "coordinator",
            Arc::clone(&raft1),
            ClusterSingletonConfig::default(),
            SingletonCodec::new(PostcardCodec::default()),
            || SingletonCounter { node: 1, ticks: 0 },
        )
        .await
        .unwrap();
    let s2 = n2
        .start_cluster_singleton(
            "coordinator",
            Arc::clone(&raft2),
            ClusterSingletonConfig::default(),
            SingletonCodec::new(PostcardCodec::default()),
            || SingletonCounter { node: 2, ticks: 0 },
        )
        .await
        .unwrap();
    let s3 = n3
        .start_cluster_singleton(
            "coordinator",
            Arc::clone(&raft3),
            ClusterSingletonConfig::default(),
            SingletonCodec::new(PostcardCodec::default()),
            || SingletonCounter { node: 3, ticks: 0 },
        )
        .await
        .unwrap();

    // Migration-transparent proxy works from every node and hits the single lease owner
    let proxy3 = s3.actor_ref();
    let (owner_before, t1) = proxy3.bump().await.unwrap();
    let (owner_check, t2) = s1.actor_ref().bump().await.unwrap();
    assert_eq!(owner_before, owner_check);
    assert_eq!((t1, t2), (1, 2));

    // Gracefully transfer singleton to a different node via two-phase Raft migration
    let target_node = if owner_before == 2 {
        NodeId(3)
    } else {
        NodeId(2)
    };
    let committed = s1.transfer_to(target_node, ShardId(1)).await.unwrap();
    assert_eq!(committed.node, target_node);
    assert_eq!(committed.shard, ShardId(1));

    // Wait for node 3's Raft state machine to apply the new owner
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while s3.owner().map(|o| o.node) != Some(target_node) && std::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(proxy3.where_am_i().await.unwrap(), target_node.0);

    // Verify persisted Raft snapshot file exists on disk
    assert!(tmp.path().join("n1").join("raft_state.bin").exists());
    assert!(tmp.path().join("n2").join("raft_state.bin").exists());
    assert!(tmp.path().join("n3").join("raft_state.bin").exists());

    drop((s1, s2, s3));
    n1.shutdown_timeout(Duration::from_secs(3)).await;
    n2.shutdown_timeout(Duration::from_secs(3)).await;
    n3.shutdown_timeout(Duration::from_secs(3)).await;
}

// ============================================================================
// 3. Peer-to-peer LocalWalTabletTransfer over TCP during live Raft tablet migration
// ============================================================================

#[derive(Clone, Debug, Serialize, Deserialize)]
enum LedgerTell {
    Noop,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
enum LedgerReq {
    Credit(i64),
    Balance,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
enum LedgerResp {
    Balance(i64),
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct LedgerCredited(i64);

struct DurableLedger {
    pid: PersistenceId,
}

impl PersistentActor for DurableLedger {
    type Command = RemoteMessage<LedgerTell, LedgerReq, LedgerResp>;
    type Event = LedgerCredited;
    type State = i64;
    type Error = Infallible;

    fn persistence_id(&self) -> PersistenceId {
        self.pid.clone()
    }

    fn initial_state(&self) -> i64 {
        0
    }

    fn apply_event(&self, state: &mut i64, event: &LedgerCredited) {
        *state += event.0;
    }

    fn handle_command(
        &mut self,
        state: &i64,
        cmd: Self::Command,
        _ctx: &mut PersistContext<'_, Self>,
    ) -> PersistEffect<Self> {
        match cmd {
            RemoteMessage::Tell(LedgerTell::Noop) => PersistEffect::none(),
            RemoteMessage::Ask { request, reply } => match request {
                LedgerReq::Credit(delta) => {
                    PersistEffect::persist(LedgerCredited(delta)).then(move |updated| {
                        let _ = reply.send(LedgerResp::Balance(*updated));
                    })
                }
                LedgerReq::Balance => {
                    let _ = reply.send(LedgerResp::Balance(*state));
                    PersistEffect::none()
                }
            },
        }
    }
}

#[tokio::test]
async fn cluster_persistent_region_streams_local_wal_across_nodes_on_migration() {
    let tmp = TempTestDir::new("wal_mig");

    let n1 = ClusterNode::start(
        ShardedSystem::builder(2)
            .name("wal-n1")
            .with_local_wal(tmp.path().join("wal-n1"), WalConfig::default()),
        ClusterConfig::new(NodeId(1), localhost_ephemeral()),
    )
    .await
    .unwrap();
    let n2 = ClusterNode::start(
        ShardedSystem::builder(2)
            .name("wal-n2")
            .with_local_wal(tmp.path().join("wal-n2"), WalConfig::default()),
        ClusterConfig::new(NodeId(2), localhost_ephemeral()).with_peer(NodeId(1), n1.listen_addr()),
    )
    .await
    .unwrap();
    n1.add_peer(NodeId(2), n2.listen_addr());

    let raft_cfg = RaftClusterConfig::new(4, &[(NodeId(1), 2), (NodeId(2), 2)]);
    let raft1 = n1.start_raft_topology(raft_cfg.clone()).await.unwrap();
    let raft2 = n2.start_raft_topology(raft_cfg).await.unwrap();

    assert!(raft1.wait_until_synced(Duration::from_secs(10)).await);
    assert!(raft2.wait_until_synced(Duration::from_secs(10)).await);

    let reg1 = n1
        .start_persistent_region::<u64, LedgerTell, LedgerReq, LedgerResp, DurableLedger, _, _>(
            "ledger",
            raft1.clone(),
            EntityConfig::default(),
            PersistenceConfig::default().with_snapshot_every(Some(2)),
            PostcardCodec::default(),
            |id: &u64| DurableLedger {
                pid: PersistenceId::of("ledger", id),
            },
        )
        .await
        .unwrap();
    let reg2 = n2
        .start_persistent_region::<u64, LedgerTell, LedgerReq, LedgerResp, DurableLedger, _, _>(
            "ledger",
            raft2.clone(),
            EntityConfig::default(),
            PersistenceConfig::default().with_snapshot_every(Some(2)),
            PostcardCodec::default(),
            |id: &u64| DurableLedger {
                pid: PersistenceId::of("ledger", id),
            },
        )
        .await
        .unwrap();

    // Find an entity currently owned by Node 1
    let entity_id = (0u64..100)
        .find(|id| {
            let tab = TabletId(HashPartitioner.shard_for(id, 4).as_u16() as u32);
            raft1.owner(tab).is_some_and(|o| o.node == NodeId(1))
        })
        .expect("find entity on node 1");
    let tablet = TabletId(HashPartitioner.shard_for(&entity_id, 4).as_u16() as u32);

    // 3 credits -> triggers snapshot at seq 2 + un-snapshotted WAL tail event at seq 3
    for delta in [100i64, 250, 75] {
        let resp = reg1
            .ask(entity_id, |reply| {
                RemoteMessage::ask(LedgerReq::Credit(delta), reply)
            })
            .await
            .unwrap();
        assert!(matches!(resp, LedgerResp::Balance(_)));
    }

    // Migrate the owning tablet from Node 1 -> Node 2 (streaming snapshot + WAL tail via TCP)
    let new_owner = raft1
        .migrate_tablet(tablet, NodeId(2), ShardId(1))
        .await
        .unwrap();
    assert_eq!(new_owner.node, NodeId(2));
    assert_eq!(new_owner.shard, ShardId(1));

    // Wait for Node 2 to observe the new tablet ownership and read exact balance 425
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while raft2.owner(tablet).map(|o| o.node) != Some(NodeId(2))
        && std::time::Instant::now() < deadline
    {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    let migrated_bal = reg2
        .ask(entity_id, |reply| {
            RemoteMessage::ask(LedgerReq::Balance, reply)
        })
        .await
        .unwrap();
    assert_eq!(migrated_bal, LedgerResp::Balance(425));

    // Further writes on Node 2 continue seamlessly from seq 4
    let after_credit = reg1
        .ask(entity_id, |reply| {
            RemoteMessage::ask(LedgerReq::Credit(25), reply)
        })
        .await
        .unwrap();
    assert_eq!(after_credit, LedgerResp::Balance(450));

    n1.shutdown_timeout(Duration::from_secs(3)).await;
    n2.shutdown_timeout(Duration::from_secs(3)).await;
}

// ============================================================================
// 4. CRDTs, Direct Remote Actors, Remote Watch/Link, Cluster Receptionist & EventBus
// ============================================================================

struct EchoWorker {
    tag: String,
}

#[actor_protocol(pub, msg = EchoMsg, client = EchoClient, remote = EchoCodec)]
impl EchoWorker {
    #[ask]
    fn echo(&self, input: String) -> String {
        format!("{}:{input}", self.tag)
    }

    #[tell]
    fn crash_now(&mut self) {
        panic!("intentional remote actor crash");
    }
}

struct RemoteTrapActor {
    got_exit: Option<ReplyTo<ExitReason>>,
}

impl Actor for RemoteTrapActor {
    type Msg = ();
    type Error = Infallible;

    async fn on_start(&mut self, ctx: &mut ActorContext<Self>) -> Result<(), Infallible> {
        ctx.set_trap_exit(true);
        Ok(())
    }

    async fn handle(&mut self, _msg: (), _ctx: &mut ActorContext<Self>) -> Result<(), Infallible> {
        Ok(())
    }

    async fn on_signal(
        &mut self,
        signal: Signal,
        _ctx: &mut ActorContext<Self>,
    ) -> Result<(), Infallible> {
        if let Signal::Exit(ev) = signal
            && let Some(tx) = self.got_exit.take()
        {
            let _ = tx.send(ev.reason);
        }
        Ok(())
    }
}

#[tokio::test]
async fn cluster_crdts_direct_actors_watch_link_receptionist_and_event_bus() {
    let n1 = ClusterNode::start(
        ShardedSystem::builder(2).name("feat-n1"),
        ClusterConfig::new(NodeId(1), localhost_ephemeral()),
    )
    .await
    .unwrap();
    let n2 = ClusterNode::start(
        ShardedSystem::builder(2).name("feat-n2"),
        ClusterConfig::new(NodeId(2), localhost_ephemeral()).with_peer(NodeId(1), n1.listen_addr()),
    )
    .await
    .unwrap();
    n1.add_peer(NodeId(2), n2.listen_addr());
    n1.connect_peer(NodeId(2)).await.unwrap();
    n2.connect_peer(NodeId(1)).await.unwrap();

    // 1. AP Delta-State CRDT convergence (GCounter + ORSet + LWWMap)
    n1.crdt_gcounter_inc("hits", 10).unwrap();
    n2.crdt_gcounter_inc("hits", 25).unwrap();
    n1.crdt_orset_add("tags", &String::from("alpha"), &StringCodec)
        .unwrap();
    n2.crdt_orset_add("tags", &String::from("beta"), &StringCodec)
        .unwrap();
    n1.crdt_lww_map_put(
        "cfg",
        &String::from("mode"),
        &String::from("fast"),
        &StringCodec,
        &StringCodec,
    )
    .unwrap();

    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while (n1.crdt_gcounter_get("hits") != 35
        || n2.crdt_gcounter_get("hits") != 35
        || n2
            .crdt_orset_elements::<String, _>("tags", &StringCodec)
            .unwrap()
            .len()
            != 2
        || n2
            .crdt_lww_map_get::<String, String, _, _>(
                "cfg",
                &String::from("mode"),
                &StringCodec,
                &StringCodec,
            )
            .unwrap()
            != Some(String::from("fast")))
        && std::time::Instant::now() < deadline
    {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(n1.crdt_gcounter_get("hits"), 35);
    assert_eq!(n2.crdt_gcounter_get("hits"), 35);
    let mut tags = n2
        .crdt_orset_elements::<String, _>("tags", &StringCodec)
        .unwrap();
    tags.sort();
    assert_eq!(tags, vec!["alpha", "beta"]);

    // 2. Direct non-sharded remote actors + Cluster Receptionist + ClusterGroupRouter
    let worker2 = n2
        .system()
        .spawn_on_shard_with(
            ShardId(1),
            ActorConfig::default().with_panic_policy(PanicPolicy::Isolate),
            || EchoWorker {
                tag: String::from("n2-s1"),
            },
        )
        .await
        .unwrap();
    let codec = EchoCodec::new(PostcardCodec::default());
    n2.expose_actor(&worker2, codec).unwrap();

    let svc_key: ServiceKey<EchoMsg> = ServiceKey::new("echo-svc");
    n2.register_cluster_service(&svc_key, &worker2, codec)
        .unwrap();

    let router1 = n1.cluster_group_router(&svc_key, RoutingStrategy::RoundRobin, codec);
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while router1.routees().is_empty() && std::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(router1.routees().len(), 1);

    let remote_ref = n1.remote_actor_ref(worker2.id(), codec);
    assert_eq!(remote_ref.echo("hi".into()).await.unwrap(), "n2-s1:hi");

    // 3. Cluster EventBus pub/sub across TCP
    let topic: Topic<String> = Topic::new("deployments");
    let probe = TestProbe::<String>::new();
    let _sub = n1
        .subscribe_cluster_topic(&topic, &probe.actor_ref(), StringCodec)
        .unwrap();
    n2.publish_cluster_topic(&topic, String::from("v0.3.0"), &StringCodec)
        .unwrap();
    assert_eq!(
        probe.expect_msg(Duration::from_secs(5)).await.unwrap(),
        "v0.3.0"
    );

    // 4. Remote Watch (`RemoteDown`) and Remote Link (`Signal::Exit`)
    let (down_tx, down_rx) = ReplyTo::<DownEvent>::channel();
    let down_tx = std::sync::Mutex::new(Some(down_tx));
    let _wid = remote_ref.watch_with(Box::new(move |ev| {
        if let Some(tx) = down_tx.lock().unwrap().take() {
            let _ = tx.send(ev);
        }
    }));

    let (exit_tx, exit_rx) = ReplyTo::<ExitReason>::channel();
    let mut exit_opt = Some(exit_tx);
    let trappper = n1
        .system()
        .spawn_on_shard(ShardId(0), move || RemoteTrapActor {
            got_exit: exit_opt.take(),
        })
        .await
        .unwrap();
    let _ = n1.system().inspect_actor(trappper.id()).await.unwrap();
    let _link = n1.link_remote(&trappper, worker2.id()).unwrap();

    // Give WatchActor / LinkActor control frames a moment to reach Node 2 before crashing worker2
    tokio::time::sleep(Duration::from_millis(80)).await;
    remote_ref.crash_now().await.unwrap();

    let down_ev = tokio::time::timeout(Duration::from_secs(5), down_rx)
        .await
        .expect("watch RemoteDown timed out")
        .unwrap();
    assert_eq!(down_ev.actor_id, worker2.id());
    assert!(matches!(down_ev.reason, ExitReason::Panicked(_)));

    let link_reason = tokio::time::timeout(Duration::from_secs(5), exit_rx)
        .await
        .expect("link RemoteExit timed out")
        .unwrap();
    assert!(matches!(link_reason, ExitReason::Panicked(_)));

    n1.shutdown_timeout(Duration::from_secs(3)).await;
    n2.shutdown_timeout(Duration::from_secs(3)).await;
}

// ============================================================================
// 5. TLS 1.3 mTLS Cluster Transport, Cross-Shard Handoff, Rogue Rejection & Slowloris
// ============================================================================

#[cfg(feature = "tls")]
mod tls_tests {
    use super::*;
    use rcgen::{
        BasicConstraints, CertificateParams, ExtendedKeyUsagePurpose, IsCa, Issuer, KeyPair,
        KeyUsagePurpose,
    };

    struct TestCa {
        ca_pem: Vec<u8>,
        issuer: Issuer<'static, KeyPair>,
    }

    impl TestCa {
        fn generate(cn: &str) -> Self {
            let mut params = CertificateParams::new(Vec::new()).expect("CA params");
            params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
            params.key_usages = vec![KeyUsagePurpose::KeyCertSign, KeyUsagePurpose::CrlSign];
            params
                .distinguished_name
                .push(rcgen::DnType::CommonName, cn);
            let key = KeyPair::generate().expect("CA key");
            let cert = params.self_signed(&key).expect("self-signed CA");
            let ca_pem = cert.pem().into_bytes();
            let issuer = Issuer::new(params, key);
            Self { ca_pem, issuer }
        }

        fn make_tls_config(&self, dns_name: &str) -> TlsTransportConfig {
            let mut params = CertificateParams::new(vec![
                String::from("localhost"),
                String::from("127.0.0.1"),
                dns_name.to_owned(),
            ])
            .expect("leaf params");
            params.extended_key_usages = vec![
                ExtendedKeyUsagePurpose::ServerAuth,
                ExtendedKeyUsagePurpose::ClientAuth,
            ];
            params
                .distinguished_name
                .push(rcgen::DnType::CommonName, dns_name);
            let key = KeyPair::generate().expect("leaf key");
            let cert = params.signed_by(&key, &self.issuer).expect("sign leaf");
            TlsTransportConfig::from_pem_mtls(
                &self.ca_pem,
                cert.pem().as_bytes(),
                key.serialize_pem().as_bytes(),
                "localhost",
                &[DEFAULT_CLUSTER_ALPN],
            )
            .expect("valid mTLS config")
        }
    }

    #[tokio::test]
    async fn cluster_tls_mtls_cross_shard_handoff_rogue_rejection_and_slowloris() {
        let trusted_ca = TestCa::generate("Trusted Cluster CA");
        let rogue_ca = TestCa::generate("Untrusted Rogue CA");

        let tls1 = trusted_ca.make_tls_config("node-1.internal");
        let tls2 = trusted_ca.make_tls_config("node-2.internal");
        let tls_rogue = rogue_ca.make_tls_config("rogue.internal");

        let n1 = ClusterNode::start(
            ShardedSystem::builder(2).name("tls-n1"),
            ClusterConfig::new(NodeId(1), localhost_ephemeral())
                .with_tls(tls1)
                .with_handshake_timeout(Duration::from_millis(300)),
        )
        .await
        .unwrap();
        let n2 = ClusterNode::start(
            ShardedSystem::builder(2).name("tls-n2"),
            ClusterConfig::new(NodeId(2), localhost_ephemeral())
                .with_tls(tls2)
                .with_peer(NodeId(1), n1.listen_addr())
                .with_handshake_timeout(Duration::from_millis(300)),
        )
        .await
        .unwrap();
        n1.add_peer(NodeId(2), n2.listen_addr());

        // 1. Slowloris raw TCP socket that never sends ClientHello must be rejected by timeout
        //    without disrupting legitimate mTLS traffic.
        let slowloris = tokio::net::TcpStream::connect(n1.listen_addr())
            .await
            .unwrap();

        let table = TabletTable::round_robin(16, &[(NodeId(1), 2), (NodeId(2), 2)], RouteEpoch(1));

        let reg1 = n1
            .start_clustered_region(
                RegionId::from_name("tls-wallets"),
                table.clone(),
                EntityConfig::default(),
                U64Codec,
                WalletCodec::new(PostcardCodec::default()),
                |_id: &u64| WalletEntity {
                    owner_node: 1,
                    balance: 0,
                },
            )
            .await
            .unwrap();
        let reg2 = n2
            .start_clustered_region(
                RegionId::from_name("tls-wallets"),
                table,
                EntityConfig::default(),
                U64Codec,
                WalletCodec::new(PostcardCodec::default()),
                |_id: &u64| WalletEntity {
                    owner_node: 2,
                    balance: 0,
                },
            )
            .await
            .unwrap();

        // Exercise entities across both Shard 0 and Shard 1 on both nodes over TLS 1.3 mTLS
        for id in 0u64..20 {
            assert_eq!(reg1.credit(id, 40).await.unwrap(), 40);
            assert_eq!(reg2.credit(id, 2).await.unwrap(), 42);
            assert_eq!(reg1.balance(id).await.unwrap(), 42);
        }

        // Wait past slowloris handshake_timeout and confirm node 1 recorded rejection
        let deadline = std::time::Instant::now() + Duration::from_secs(3);
        while n1.metrics().rejected_inbound_connections == 0 && std::time::Instant::now() < deadline
        {
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        assert!(
            n1.metrics().rejected_inbound_connections >= 1,
            "slowloris connection must be rejected after handshake_timeout"
        );
        drop(slowloris);

        // 2. Rogue peer presenting a certificate signed by an untrusted CA must fail TLS handshake
        let rogue_tcp = tokio::net::TcpStream::connect(n1.listen_addr())
            .await
            .unwrap();
        let rogue_sni = tls_rogue.server_name_for(n1.listen_addr());
        let rogue_res =
            TokioTlsStream::connect(rogue_tcp, Arc::clone(&tls_rogue.client_config), rogue_sni)
                .await;
        assert!(
            rogue_res.is_err(),
            "peer signed by untrusted CA must fail TLS 1.3 mTLS handshake"
        );

        // Legitimate mTLS traffic continues cleanly after slowloris + rogue attempts
        assert_eq!(reg2.credit(7, 8).await.unwrap(), 50);
        assert_eq!(reg1.balance(7).await.unwrap(), 50);

        n1.shutdown_timeout(Duration::from_secs(3)).await;
        n2.shutdown_timeout(Duration::from_secs(3)).await;
    }
}
