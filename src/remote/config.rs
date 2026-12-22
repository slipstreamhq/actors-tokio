//! Configuration and transport selection for Tokio [`crate::remote::ClusterNode`].

use core::time::Duration;
use std::{collections::BTreeMap, net::SocketAddr, sync::Arc};

pub use actor_core::cluster::{
    ClusterError, ClusterIoError, ClusterIoErrorKind, ClusterMetrics, TcpKeepalive,
};
use actor_core::{
    DEFAULT_REMOTE_MAX_FRAME_BYTES, DowningPolicy, NodeEpoch, NodeId, SwimConfig,
    cluster::{
        ClusterCoreConfig, ClusterPolicy, ClusterProfile, DEFAULT_SEED_DISCOVERY_INTERVAL,
        SeedDiscovery, SharedPolicyHook, SharedSeedDiscovery, TransportCapabilities,
        default_node_epoch,
    },
};

/// Wire transport layer used by a [`crate::remote::ClusterNode`] for peer-to-peer cluster
/// links, SWIM gossip probes, Raft replication, CRDT sync, and sharded actor messaging.
#[derive(Clone, Debug, Default)]
pub enum ClusterTransport {
    /// Plaintext Tokio TCP (default; deploy on a trusted private VPC/mesh).
    #[default]
    Tcp,
    /// Encrypted TLS 1.3 / mTLS over Tokio TCP with lossless Shard 0 -> Shard K handoff.
    #[cfg(feature = "tls")]
    Tls(crate::tls::TlsTransportConfig),
}

impl ClusterTransport {
    /// Declares this transport's [`TransportCapabilities`] for fail-closed Ops policy checks.
    #[must_use]
    pub const fn capabilities(&self) -> TransportCapabilities {
        match self {
            Self::Tcp => TransportCapabilities::tcp_mux("tokio-tcp"),
            #[cfg(feature = "tls")]
            Self::Tls(_) => TransportCapabilities::mtls_mux("tokio-tls-mtls"),
        }
    }
}

/// Configuration for a Tokio [`crate::remote::ClusterNode`].
#[derive(Clone, Debug)]
pub struct ClusterConfig {
    /// Logical cluster identifier checked during every TCP `Hello` handshake.
    pub cluster_id: u64,
    /// Unique identifier of this node within the cluster.
    pub node_id: NodeId,
    /// Boot incarnation of this node (prevents stale session confusion across restarts).
    pub node_epoch: NodeEpoch,
    /// Socket address on which Shard 0 binds the node's single TCP listener (`127.0.0.1:0` supported).
    pub listen_addr: SocketAddr,
    /// Optional routable address advertised to peers in SWIM gossip.
    pub advertise_addr: Option<SocketAddr>,
    /// Static initial peer directory mapping remote [`NodeId`]s to their listening [`SocketAddr`].
    pub peers: BTreeMap<NodeId, SocketAddr>,
    /// Optional SWIM/gossip seed addresses dialed on startup to auto-discover peers.
    pub seeds: Vec<SocketAddr>,
    /// Optional pluggable [`SeedDiscovery`] provider polled periodically by Shard 0.
    pub seed_discovery: Option<SharedSeedDiscovery>,
    /// Refresh interval for polling [`Self::seed_discovery`] (default `5s`).
    pub seed_discovery_interval: Duration,
    /// SWIM gossip, Phi-accrual failure detector, and downing policy configuration.
    pub swim: SwimConfig,
    /// Explicitly enables the Shard 0 SWIM gossip driver even when `seeds` is empty.
    pub gossip_enabled: bool,
    /// Hard cap on simultaneous outbound remote death-watch subscriptions on this node.
    pub max_remote_watches: usize,
    /// Hard maximum frame body size in bytes (enforced before allocating body buffers).
    pub max_frame_bytes: usize,
    /// Initial per-connection data-lane frame credits advertised to peers (`>= 1`).
    pub initial_credits: u32,
    /// Maximum concurrent pending remote `ask` correlations tracked on this node.
    pub max_pending_replies: usize,
    /// Hard cap on simultaneous inbound TCP connections accepted by this node.
    pub max_inbound_connections: usize,
    /// Per-connection bounded outbound data-lane queue capacity.
    pub outbound_queue_capacity: usize,
    /// Whether to append and verify Castagnoli CRC32C trailers on every wire frame.
    pub enable_crc32c: bool,
    /// Maximum duration allowed for an accepted or dialed socket to complete `Hello`/`HelloAck`.
    pub handshake_timeout: Duration,
    /// Timeout for dialing a remote peer TCP socket.
    pub connect_timeout: Duration,
    /// Initial reconnect backoff after a failed dial or dropped peer connection.
    pub initial_reconnect_backoff: Duration,
    /// Maximum reconnect backoff cap.
    pub max_reconnect_backoff: Duration,
    /// Optional TCP keepalive probe configuration applied to all cluster sockets.
    pub tcp_keepalive: Option<TcpKeepalive>,
    /// Whether to enable `TCP_NODELAY` on cluster sockets (default `true`).
    pub tcp_nodelay: bool,
    /// Maximum number of transparent stale-route (`NotOwner`) redirect attempts per send.
    pub max_route_retries: u8,
    /// Peer-to-peer wire transport ([`ClusterTransport::Tcp`] or `Tls`).
    pub transport: ClusterTransport,
    /// Optional fail-closed Ops [`ClusterPolicy`] (transport encryption, mTLS, CIDR, IP family).
    pub policy: Option<ClusterPolicy>,
    /// Optional custom Ops [`actor_core::cluster::PolicyHook`] evaluated alongside [`Self::policy`].
    pub policy_hook: Option<SharedPolicyHook>,
    /// Optional availability zone / failure-domain identifier advertised to peers.
    pub zone: Option<String>,
    /// Optional custom Ops metadata `(key, value)` labels advertised to peers.
    pub labels: Vec<(String, String)>,
}

impl ClusterConfig {
    /// Creates a [`ClusterConfig`] with production-safe defaults for `(node_id, listen_addr)`.
    pub fn new(node_id: NodeId, listen_addr: SocketAddr) -> Self {
        Self {
            cluster_id: 1,
            node_id,
            node_epoch: default_node_epoch(),
            listen_addr,
            advertise_addr: None,
            peers: BTreeMap::new(),
            seeds: Vec::new(),
            seed_discovery: None,
            seed_discovery_interval: DEFAULT_SEED_DISCOVERY_INTERVAL,
            swim: SwimConfig::default(),
            gossip_enabled: false,
            max_remote_watches: 65_536,
            max_frame_bytes: DEFAULT_REMOTE_MAX_FRAME_BYTES,
            initial_credits: 256,
            max_pending_replies: 65_536,
            max_inbound_connections: 1024,
            outbound_queue_capacity: 1024,
            enable_crc32c: true,
            handshake_timeout: Duration::from_secs(5),
            connect_timeout: Duration::from_secs(5),
            initial_reconnect_backoff: Duration::from_millis(25),
            max_reconnect_backoff: Duration::from_secs(2),
            tcp_keepalive: Some(
                TcpKeepalive::new()
                    .with_time(Duration::from_secs(30))
                    .with_interval(Duration::from_secs(10))
                    .with_retries(3),
            ),
            tcp_nodelay: true,
            max_route_retries: 20,
            transport: ClusterTransport::Tcp,
            policy: None,
            policy_hook: None,
            zone: None,
            labels: Vec::new(),
        }
    }

    pub(crate) fn into_core_and_transport(self) -> (ClusterCoreConfig, ClusterTransport) {
        let transport = self.transport;
        let core = ClusterCoreConfig {
            cluster_id: self.cluster_id,
            node_id: self.node_id,
            node_epoch: self.node_epoch,
            listen_addr: self.listen_addr,
            advertise_addr: self.advertise_addr,
            peers: self.peers,
            seeds: self.seeds,
            seed_discovery: self.seed_discovery,
            seed_discovery_interval: self.seed_discovery_interval,
            swim: self.swim,
            gossip_enabled: self.gossip_enabled,
            max_remote_watches: self.max_remote_watches,
            max_frame_bytes: self.max_frame_bytes,
            initial_credits: self.initial_credits,
            max_pending_replies: self.max_pending_replies,
            max_inbound_connections: self.max_inbound_connections,
            outbound_queue_capacity: self.outbound_queue_capacity,
            enable_crc32c: self.enable_crc32c,
            handshake_timeout: self.handshake_timeout,
            connect_timeout: self.connect_timeout,
            initial_reconnect_backoff: self.initial_reconnect_backoff,
            max_reconnect_backoff: self.max_reconnect_backoff,
            tcp_keepalive: self.tcp_keepalive,
            tcp_nodelay: self.tcp_nodelay,
            max_route_retries: self.max_route_retries,
            policy: self.policy,
            policy_hook: self.policy_hook,
            zone: self.zone,
            labels: self.labels,
        };
        (core, transport)
    }

    /// Configures the peer-to-peer [`ClusterTransport`] (`Tcp` or `Tls`).
    #[must_use]
    pub fn with_transport(mut self, transport: ClusterTransport) -> Self {
        self.transport = transport;
        self
    }

    /// Enables TLS 1.3 / mTLS encryption for all cluster TCP links and SWIM probes.
    #[cfg(feature = "tls")]
    #[must_use]
    pub fn with_tls(mut self, tls: crate::tls::TlsTransportConfig) -> Self {
        self.transport = ClusterTransport::Tls(tls);
        self
    }

    /// Sets the logical cluster identifier validated during `Hello` handshakes.
    #[must_use]
    pub const fn with_cluster_id(mut self, cluster_id: u64) -> Self {
        self.cluster_id = cluster_id;
        self
    }

    /// Overrides the node boot [`NodeEpoch`] (useful in deterministic tests).
    #[must_use]
    pub const fn with_node_epoch(mut self, epoch: NodeEpoch) -> Self {
        self.node_epoch = epoch;
        self
    }

    /// Overrides the routable address advertised to peers in SWIM gossip.
    #[must_use]
    pub const fn with_advertise_addr(mut self, addr: SocketAddr) -> Self {
        self.advertise_addr = Some(addr);
        self
    }

    /// Registers an initial remote peer address in the node's peer directory.
    #[must_use]
    pub fn with_peer(mut self, peer: NodeId, addr: SocketAddr) -> Self {
        self.peers.insert(peer, addr);
        self
    }

    /// Adds a SWIM/gossip seed [`SocketAddr`] used for masterless peer discovery.
    #[must_use]
    pub fn with_seed(mut self, addr: SocketAddr) -> Self {
        if !self.seeds.contains(&addr) {
            self.seeds.push(addr);
        }
        self.gossip_enabled = true;
        self
    }

    /// Adds multiple SWIM/gossip seed addresses for masterless peer discovery.
    #[must_use]
    pub fn with_seeds<I>(mut self, seeds: I) -> Self
    where
        I: IntoIterator<Item = SocketAddr>,
    {
        for addr in seeds {
            if !self.seeds.contains(&addr) {
                self.seeds.push(addr);
            }
        }
        if !self.seeds.is_empty() {
            self.gossip_enabled = true;
        }
        self
    }

    /// Configures a pluggable asynchronous [`SeedDiscovery`] provider.
    #[must_use]
    pub fn with_seed_discovery(mut self, discovery: Arc<dyn SeedDiscovery>) -> Self {
        self.seed_discovery = Some(discovery);
        self.gossip_enabled = true;
        self
    }

    /// Sets the periodic refresh interval for [`Self::seed_discovery`] (clamped to `>= 50ms`).
    #[must_use]
    pub fn with_seed_discovery_interval(mut self, interval: Duration) -> Self {
        self.seed_discovery_interval = interval.max(Duration::from_millis(50));
        self
    }

    /// Configures SWIM gossip intervals, Phi-accrual parameters, and downing policy.
    #[must_use]
    pub const fn with_swim_config(mut self, swim: SwimConfig) -> Self {
        self.swim = swim;
        self.gossip_enabled = true;
        self
    }

    /// Overrides the quarantine [`DowningPolicy`] and enables the Shard 0 gossip driver.
    #[must_use]
    pub const fn with_downing_policy(mut self, policy: DowningPolicy) -> Self {
        self.swim.downing_policy = policy;
        self.gossip_enabled = true;
        self
    }

    /// Explicitly enables or disables the Shard 0 SWIM gossip driver.
    #[must_use]
    pub const fn with_gossip(mut self, enabled: bool) -> Self {
        self.gossip_enabled = enabled;
        self
    }

    /// Sets the hard cap on simultaneous outbound remote death-watch subscriptions.
    #[must_use]
    pub fn with_max_remote_watches(mut self, max: usize) -> Self {
        self.max_remote_watches = max.max(1);
        self
    }

    /// Sets the per-connection hard cap on frame body bytes.
    #[must_use]
    pub fn with_max_frame_bytes(mut self, max_frame_bytes: usize) -> Self {
        self.max_frame_bytes = max_frame_bytes.max(64);
        self
    }

    /// Sets the initial data-lane credit window advertised per TCP link.
    #[must_use]
    pub fn with_initial_credits(mut self, credits: u32) -> Self {
        self.initial_credits = credits.max(1);
        self
    }

    /// Sets the hard cap on concurrent inbound TCP connections.
    #[must_use]
    pub fn with_max_inbound_connections(mut self, max: usize) -> Self {
        self.max_inbound_connections = max.max(1);
        self
    }

    /// Enables or disables per-frame Castagnoli CRC32C trailers.
    #[must_use]
    pub const fn with_crc32c(mut self, enabled: bool) -> Self {
        self.enable_crc32c = enabled;
        self
    }

    /// Sets the handshake timeout for incoming and outgoing connections.
    #[must_use]
    pub const fn with_handshake_timeout(mut self, timeout: Duration) -> Self {
        self.handshake_timeout = timeout;
        self
    }

    /// Sets the TCP connect timeout for outbound peer links.
    #[must_use]
    pub const fn with_connect_timeout(mut self, timeout: Duration) -> Self {
        self.connect_timeout = timeout;
        self
    }

    /// Sets the maximum number of transparent `NotOwner` redirect retries per send.
    #[must_use]
    pub const fn with_max_route_retries(mut self, retries: u8) -> Self {
        self.max_route_retries = retries;
        self
    }

    /// Configures a named fail-closed Ops [`ClusterProfile`] preset.
    #[must_use]
    pub fn with_profile(mut self, profile: ClusterProfile) -> Self {
        self.policy = Some(ClusterPolicy::from_profile(profile));
        self
    }

    /// Configures an explicit declarative fail-closed [`ClusterPolicy`].
    #[must_use]
    pub fn with_policy(mut self, policy: ClusterPolicy) -> Self {
        self.policy = Some(policy);
        self
    }

    /// Attaches a custom Ops [`actor_core::cluster::PolicyHook`].
    #[must_use]
    pub fn with_policy_hook(mut self, hook: SharedPolicyHook) -> Self {
        self.policy_hook = Some(hook);
        self
    }

    /// Sets the node's availability zone / failure-domain identifier.
    #[must_use]
    pub fn with_zone(mut self, zone: impl Into<String>) -> Self {
        let z = zone.into();
        if !z.is_empty() {
            self.zone = Some(z);
        }
        self
    }

    /// Attaches a custom Ops metadata label `(key, value)`.
    #[must_use]
    pub fn with_label(mut self, key: impl Into<String>, value: impl Into<String>) -> Self {
        let k = key.into();
        let v = value.into();
        if !k.is_empty() {
            if let Some((_, existing)) = self.labels.iter_mut().find(|(ek, _)| *ek == k) {
                *existing = v;
            } else {
                self.labels.push((k, v));
            }
        }
        self
    }
}
