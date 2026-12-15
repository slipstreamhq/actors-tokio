//! Configuration, error types, and metrics for Tokio cluster nodes.

use core::{fmt, time::Duration};
use std::{
    collections::BTreeMap,
    io,
    net::SocketAddr,
    sync::Arc,
    time::{SystemTime, UNIX_EPOCH},
};

use actor_core::{DEFAULT_REMOTE_MAX_FRAME_BYTES, DowningPolicy, NodeEpoch, NodeId, SwimConfig};

use crate::remote::discovery::{
    DEFAULT_SEED_DISCOVERY_INTERVAL, SeedDiscovery, SharedSeedDiscovery,
};

/// Cross-platform TCP keepalive settings applied to cluster sockets via `socket2`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct TcpKeepalive {
    /// Idle duration before the first keepalive probe is sent.
    pub time: Option<Duration>,
    /// Interval between consecutive keepalive probes after the first.
    pub interval: Option<Duration>,
    /// Maximum number of unanswered keepalive probes (applied on Unix platforms that support it).
    pub retries: Option<u32>,
}

impl TcpKeepalive {
    /// Creates an empty [`TcpKeepalive`] configuration.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            time: None,
            interval: None,
            retries: None,
        }
    }

    /// Sets the idle duration before the first keepalive probe.
    #[must_use]
    pub const fn with_time(mut self, time: Duration) -> Self {
        self.time = Some(time);
        self
    }

    /// Sets the interval between consecutive keepalive probes.
    #[must_use]
    pub const fn with_interval(mut self, interval: Duration) -> Self {
        self.interval = Some(interval);
        self
    }

    /// Sets the keepalive retry count (applied on supported Unix platforms).
    #[must_use]
    pub const fn with_retries(mut self, retries: u32) -> Self {
        self.retries = Some(retries);
        self
    }

    pub(crate) fn to_socket2(self) -> socket2::TcpKeepalive {
        let mut ka = socket2::TcpKeepalive::new();
        if let Some(t) = self.time {
            ka = ka.with_time(t);
        }
        if let Some(i) = self.interval {
            ka = ka.with_interval(i);
        }
        #[cfg(any(
            target_os = "android",
            target_os = "dragonfly",
            target_os = "freebsd",
            target_os = "fuchsia",
            target_os = "illumos",
            target_os = "ios",
            target_os = "linux",
            target_os = "macos",
            target_os = "netbsd",
            target_os = "tvos",
            target_os = "visionos",
            target_os = "watchos",
        ))]
        if let Some(r) = self.retries {
            ka = ka.with_retries(r);
        }
        ka
    }
}

/// Errors returned while starting or operating a [`crate::remote::ClusterNode`].
#[derive(Debug)]
pub enum ClusterError {
    /// Underlying OS or Tokio I/O failure (bind failure, `EMFILE`, connection failure).
    Io(io::Error),
    /// Shard runtime or pool bootstrap error.
    Runtime(String),
    /// Internal shard executor channel closed during startup or dispatch.
    Closed,
    /// Invalid cluster or tablet configuration.
    InvalidConfig(String),
}

impl fmt::Display for ClusterError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Io(err) => write!(f, "cluster I/O error: {err}"),
            Self::Runtime(msg) => write!(f, "cluster runtime error: {msg}"),
            Self::Closed => f.write_str("cluster shard executor closed"),
            Self::InvalidConfig(msg) => write!(f, "invalid cluster config: {msg}"),
        }
    }
}

impl std::error::Error for ClusterError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Io(err) => Some(err),
            Self::Runtime(_) | Self::Closed | Self::InvalidConfig(_) => None,
        }
    }
}

impl From<io::Error> for ClusterError {
    fn from(err: io::Error) -> Self {
        Self::Io(err)
    }
}

/// Point-in-time health and traffic metrics for a [`crate::remote::ClusterNode`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ClusterMetrics {
    /// Currently active inbound peer TCP connections.
    pub active_inbound_connections: usize,
    /// Currently tracked outbound peer links across shards.
    pub outbound_links: usize,
    /// Total frames successfully encoded and queued onto peer links.
    pub frames_sent: u64,
    /// Total frames decoded from peer links.
    pub frames_received: u64,
    /// Total remote messages transparently redirected after a stale-epoch `NotOwner` hint.
    pub route_redirects: u64,
    /// Total inbound connections rejected due to handshake errors or connection cap.
    pub rejected_inbound_connections: u64,
    /// Number of remote peers currently tracked as permanently quarantined.
    pub quarantined_peers: usize,
    /// Number of active outbound remote death-watch subscriptions on this node.
    pub active_remote_watches: usize,
}

/// Wire transport layer used by a [`crate::remote::ClusterNode`] for peer-to-peer cluster
/// links, SWIM gossip probes, Raft replication, CRDT sync, and sharded actor messaging.
#[derive(Clone, Debug, Default)]
pub enum ClusterTransport {
    /// Plaintext Tokio TCP (default, intended for trusted private VPC or mesh networks).
    #[default]
    Tcp,
    /// Encrypted TLS 1.3 / mTLS over Tokio TCP with cross-shard stream handoff.
    #[cfg(feature = "tls")]
    Tls(crate::tls::TlsTransportConfig),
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
    /// Optional routable address advertised to peers in SWIM gossip (for Docker, Kubernetes, or NAT
    /// deployments where `listen_addr` binds `0.0.0.0:<port>`). Defaults to the bound `listen_addr`.
    pub advertise_addr: Option<SocketAddr>,
    /// Static initial peer directory mapping remote [`NodeId`]s to their listening [`SocketAddr`].
    pub peers: BTreeMap<NodeId, SocketAddr>,
    /// Optional SWIM/gossip seed addresses dialed on startup to auto-discover peers.
    pub seeds: Vec<SocketAddr>,
    /// Optional pluggable [`SeedDiscovery`] provider polled periodically by Shard 0 (e.g. DNS or K8s).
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
}

impl ClusterConfig {
    /// Creates a [`ClusterConfig`] with production-safe defaults for `(node_id, listen_addr)`.
    pub fn new(node_id: NodeId, listen_addr: SocketAddr) -> Self {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_nanos() as u64)
            .unwrap_or(1);
        let node_epoch = NodeEpoch(nanos.max(1));

        Self {
            cluster_id: 1,
            node_id,
            node_epoch,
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
        }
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

    /// Overrides the routable address advertised to peers in SWIM gossip (for Docker, Kubernetes, or NAT).
    ///
    /// If `addr.port() == 0`, inherits the actual OS-assigned bound port from `listen_addr`.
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

    /// Configures a pluggable asynchronous [`SeedDiscovery`] provider (such as [`crate::DnsSeedDiscovery`]
    /// or a custom Kubernetes/Consul resolver) and enables the Shard 0 gossip driver.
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

    /// Configures SWIM gossip intervals, Phi-accrual parameters, and downing policy,
    /// and enables the Shard 0 gossip driver.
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
}
