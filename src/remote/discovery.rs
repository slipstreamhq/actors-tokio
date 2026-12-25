//! Async Tokio DNS [`SeedDiscovery`] plus re-exports from [`actor_core::cluster`].

pub use actor_core::cluster::{
    AsyncDnsResolver, DEFAULT_SEED_DISCOVERY_INTERVAL, DnsLookupFuture, MAX_DISCOVERED_SEEDS,
    SeedDiscovery, StaticSeedDiscovery,
};
use actor_core::cluster::ClusterIoError;

/// Async Tokio [`AsyncDnsResolver`] backed by [`tokio::net::lookup_host`].
#[derive(Clone, Copy, Debug, Default)]
pub struct TokioDnsResolver;

impl AsyncDnsResolver for TokioDnsResolver {
    fn lookup_host<'a>(&'a self, target: &'a str) -> DnsLookupFuture<'a> {
        Box::pin(async move {
            #[cfg(not(loom))]
            {
                let iter = tokio::net::lookup_host(target)
                    .await
                    .map_err(ClusterIoError::from)?;
                Ok(iter.collect())
            }
            #[cfg(loom)]
            {
                let _ = target;
                Err(ClusterIoError::from(std::io::Error::new(
                    std::io::ErrorKind::Unsupported,
                    "DNS lookup is unavailable under cfg(loom)",
                )))
            }
        })
    }
}

/// Async Tokio DNS [`SeedDiscovery`] resolving one or more `host:port` endpoints
/// via [`tokio::net::lookup_host`].
pub type DnsSeedDiscovery = actor_core::cluster::DnsSeedDiscovery<TokioDnsResolver>;
