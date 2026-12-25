//! Peer-to-peer Tokio TCP/TLS cluster transport and masterless virtual-tablet sharding
//! backed by [`actor_core::cluster`].

pub mod config;
pub mod discovery;
pub mod driver;
pub mod node;

pub use actor_core::cluster::{
    AsyncFrameRead, AsyncFrameWrite, BootstrapConfig, ClusterError, ClusterIoError,
    ClusterIoErrorKind, ClusterMetrics, ClusterPolicy, ClusterProfile, ClusterSingletonConfig,
    ControlPlaneTopologyProvider, DEFAULT_SEED_DISCOVERY_INTERVAL, FixedTabletPartitioner,
    FrameReader, IpCidr, IpFamilyPolicy, MAX_CRDT_KEYS_PER_NODE, MAX_DISCOVERED_SEEDS,
    NoopTabletStateTransfer, PolicyHook, PolicyViolation, RaftClusterConfig, RemoteIoError,
    RemoteLinkHandle, SbrPolicy, SeedDiscovery, SharedPolicyHook, ShutdownSignal,
    StaticSeedDiscovery, StaticTopologyProvider, TabletExportFuture, TabletImportFuture,
    TabletStateTransfer, TcpKeepalive, TransportCapabilities, singleton_tablet_id,
};

pub use self::{
    config::{ClusterConfig, ClusterTransport},
    discovery::{DnsSeedDiscovery, TokioDnsResolver},
    driver::{TokioClusterDriver, TokioRaftStateStorage},
    node::{
        ClusterGroupRouter, ClusterNode, ClusterObserverHandle, ClusterPublisher, ClusterSingleton,
        ClusteredShardRegion, GossipRingTopologyProvider, LocalWalTabletTransfer,
        RaftTopologyProvider, RemoteShardTransport,
    },
};
