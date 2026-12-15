#![cfg_attr(loom, allow(dead_code, unused_imports))]

//! Peer-to-peer Tokio TCP (and optional TLS 1.3) cluster transport and masterless
//! virtual-tablet sharding.
//!
//! Enabled via the `cluster` cargo feature on `actors-tokio`:
//! - [`ClusterNode`]: Multi-shard Tokio `LocalSet` cluster node binding a single TCP listener
//!   on Shard 0 with direct `Send` stream handoff to target shards and pooled per-shard outbound links.
//! - [`RemoteShardTransport`]: Masterless virtual-tablet [`crate::ShardTransport`] with
//!   zero-serialization local fast path, credit-based remote backpressure, priority control
//!   lanes, and fencing-epoch (`NotOwner`) stale-route redirect.
//! - [`AsyncFrameRead`] / [`AsyncFrameWrite`]: Pluggable stream seam shared across plaintext TCP
//!   and optional TLS 1.3 (`tls` feature).

pub mod config;
pub mod crdt;
pub mod direct;
pub mod discovery;
pub mod framing;
pub(crate) mod gossip;
pub mod node;
pub mod raft;
pub mod singleton;
pub(crate) mod transport;

pub use self::{
    config::{ClusterConfig, ClusterError, ClusterMetrics, ClusterTransport, TcpKeepalive},
    crdt::MAX_CRDT_KEYS_PER_NODE,
    direct::{ClusterGroupRouter, RemoteLinkHandle},
    discovery::{
        DEFAULT_SEED_DISCOVERY_INTERVAL, DnsSeedDiscovery, MAX_DISCOVERED_SEEDS, SeedDiscovery,
        StaticSeedDiscovery,
    },
    framing::{AsyncFrameRead, AsyncFrameWrite, FrameReader, RemoteIoError, ShutdownSignal},
    node::{
        ClusterNode, ClusterObserverHandle, ClusterPublisher, ClusteredShardRegion,
        LocalWalTabletTransfer, NoopTabletStateTransfer, RemoteShardTransport,
        StaticTopologyProvider, TabletExportFuture, TabletImportFuture, TabletStateTransfer,
    },
    raft::{
        BootstrapConfig, GossipRingTopologyProvider, RaftClusterConfig, RaftTopologyProvider,
        SbrPolicy,
    },
    singleton::{
        ClusterSingleton, ClusterSingletonConfig, FixedTabletPartitioner, singleton_tablet_id,
    },
};
