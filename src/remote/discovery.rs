//! Async Tokio DNS [`SeedDiscovery`] plus re-exports from [`actor_core::cluster`].

use core::{future::Future, pin::Pin};
use std::{collections::BTreeSet, net::SocketAddr};

pub use actor_core::cluster::{
    DEFAULT_SEED_DISCOVERY_INTERVAL, MAX_DISCOVERED_SEEDS, SeedDiscovery, StaticSeedDiscovery,
};
use actor_core::cluster::ClusterError;

/// Async Tokio DNS [`SeedDiscovery`] resolving one or more `host:port` endpoints
/// via [`tokio::net::lookup_host`].
#[derive(Clone, Debug)]
pub struct DnsSeedDiscovery {
    targets: Vec<String>,
}

impl DnsSeedDiscovery {
    /// Creates a [`DnsSeedDiscovery`] for the given `host:port` target strings.
    pub fn new<I, S>(targets: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        let mut unique = BTreeSet::new();
        for target in targets {
            let s = target.into();
            if !s.is_empty() && unique.len() < MAX_DISCOVERED_SEEDS {
                unique.insert(s);
            }
        }
        Self {
            targets: unique.into_iter().collect(),
        }
    }

    /// Returns the configured `host:port` DNS target strings.
    #[inline]
    pub fn targets(&self) -> &[String] {
        &self.targets
    }
}

impl SeedDiscovery for DnsSeedDiscovery {
    fn discover(
        &self,
    ) -> Pin<Box<dyn Future<Output = Result<Vec<SocketAddr>, ClusterError>> + '_>> {
        let targets = self.targets.clone();
        Box::pin(async move {
            if targets.is_empty() {
                return Ok(Vec::new());
            }
            let mut resolved = BTreeSet::new();
            let mut last_err: Option<std::io::Error> = None;
            for target in &targets {
                if let Ok(addr) = target.parse::<SocketAddr>() {
                    if resolved.len() < MAX_DISCOVERED_SEEDS {
                        resolved.insert(addr);
                    }
                    continue;
                }
                #[cfg(not(loom))]
                match tokio::net::lookup_host(target.as_str()).await {
                    Ok(iter) => {
                        for addr in iter {
                            if resolved.len() >= MAX_DISCOVERED_SEEDS {
                                break;
                            }
                            resolved.insert(addr);
                        }
                    }
                    Err(err) => {
                        last_err = Some(err);
                    }
                }
                #[cfg(loom)]
                {
                    last_err = Some(std::io::Error::new(
                        std::io::ErrorKind::Unsupported,
                        "DNS lookup is unavailable under cfg(loom)",
                    ));
                }
            }
            if !resolved.is_empty() {
                Ok(resolved.into_iter().collect())
            } else if let Some(err) = last_err {
                Err(ClusterError::from(err))
            } else {
                Ok(Vec::new())
            }
        })
    }
}
