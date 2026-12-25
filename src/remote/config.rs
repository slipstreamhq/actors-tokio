//! Configuration and transport selection for Tokio [`crate::remote::ClusterNode`].

pub use actor_core::cluster::{
    ClusterError, ClusterIoError, ClusterIoErrorKind, ClusterMetrics, TcpKeepalive,
};
use actor_core::cluster::{ClusterNodeConfig, TransportCapabilities};
#[cfg(feature = "tls")]
use actor_core::cluster::SupportsTlsTransport;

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

#[cfg(feature = "tls")]
impl SupportsTlsTransport<crate::tls::TlsTransportConfig> for ClusterTransport {
    fn from_tls(tls: crate::tls::TlsTransportConfig) -> Self {
        Self::Tls(tls)
    }
}

/// Configuration for a Tokio [`crate::remote::ClusterNode`].
pub type ClusterConfig = ClusterNodeConfig<ClusterTransport>;
