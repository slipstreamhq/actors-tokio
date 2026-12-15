//! Pluggable cluster seed discovery ([`SeedDiscovery`]), dynamic seed directory,
//! and built-in static / Tokio async DNS seed resolvers for containerized
//! and cloud-native deployments.

use core::{fmt, future::Future, pin::Pin, time::Duration};
use std::{collections::BTreeSet, net::SocketAddr, sync::Arc};

use crate::{remote::config::ClusterError, sync_loom::RwLock};

/// Hard ceiling on total seed addresses retained in a node's seed directory
/// or returned by a single [`SeedDiscovery::discover`] poll.
pub const MAX_DISCOVERED_SEEDS: usize = 512;

/// Default periodic refresh interval for [`SeedDiscovery`] polling on Shard 0.
pub const DEFAULT_SEED_DISCOVERY_INTERVAL: Duration = Duration::from_secs(5);

/// Pluggable asynchronous seed discovery seam for SWIM membership and dynamic
/// cluster bootstrapping (DNS SRV/A/AAAA, Kubernetes headless services, Consul,
/// cloud instance metadata, or static lists).
///
/// Polled directly on Shard 0's Tokio `LocalSet`, so returned futures do not
/// require `Send` and can directly await async I/O such as [`tokio::net::lookup_host`].
pub trait SeedDiscovery: fmt::Debug + Send + Sync + 'static {
    /// Resolves the current set of candidate peer listening addresses.
    ///
    /// Returning `Err(_)` triggers stale-while-revalidate behavior: the node retains
    /// previously discovered seeds and retries on the next discovery interval.
    fn discover(&self)
    -> Pin<Box<dyn Future<Output = Result<Vec<SocketAddr>, ClusterError>> + '_>>;
}

/// Static in-memory [`SeedDiscovery`] returning a fixed deduplicated list of addresses.
#[derive(Clone, Debug)]
pub struct StaticSeedDiscovery {
    addrs: Vec<SocketAddr>,
}

impl StaticSeedDiscovery {
    /// Creates a [`StaticSeedDiscovery`] from an iterator of peer socket addresses.
    pub fn new(addrs: impl IntoIterator<Item = SocketAddr>) -> Self {
        let unique: BTreeSet<SocketAddr> = addrs.into_iter().take(MAX_DISCOVERED_SEEDS).collect();
        Self {
            addrs: unique.into_iter().collect(),
        }
    }

    /// Returns the configured static seed addresses.
    #[inline]
    pub fn addrs(&self) -> &[SocketAddr] {
        &self.addrs
    }
}

impl SeedDiscovery for StaticSeedDiscovery {
    fn discover(
        &self,
    ) -> Pin<Box<dyn Future<Output = Result<Vec<SocketAddr>, ClusterError>> + '_>> {
        let addrs = self.addrs.clone();
        Box::pin(async move { Ok(addrs) })
    }
}

/// Async Tokio DNS [`SeedDiscovery`] resolving one or more `host:port` endpoints
/// (such as Kubernetes headless Service DNS names like `app-headless.default.svc:7000`
/// or literal `ip:port` addresses) via [`tokio::net::lookup_host`].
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
                Err(ClusterError::Io(err))
            } else {
                Ok(Vec::new())
            }
        })
    }
}

/// Resolves the effective advertised [`SocketAddr`] from an optional override and
/// the actual OS-bound listening address.
///
/// When `advertise` specifies port `0`, inherits the actual bound port from `bound`.
#[inline]
pub(crate) fn resolve_advertise_addr(
    advertise: Option<SocketAddr>,
    bound: SocketAddr,
) -> SocketAddr {
    match advertise {
        Some(adv) if adv.port() == 0 => SocketAddr::new(adv.ip(), bound.port()),
        Some(adv) => adv,
        None => bound,
    }
}

#[derive(Default)]
struct SeedDirectoryState {
    static_seeds: BTreeSet<SocketAddr>,
    discovered_seeds: BTreeSet<SocketAddr>,
}

/// Thread-safe bounded registry merging static/runtime seeds with periodically
/// refreshed [`SeedDiscovery`] results (stale-while-revalidate on discovery errors).
pub(crate) struct SeedDirectory {
    state: RwLock<SeedDirectoryState>,
}

impl fmt::Debug for SeedDirectory {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let guard = self.state.read().unwrap_or_else(|e| e.into_inner());
        f.debug_struct("SeedDirectory")
            .field("static_count", &guard.static_seeds.len())
            .field("discovered_count", &guard.discovered_seeds.len())
            .finish()
    }
}

impl SeedDirectory {
    pub(crate) fn new(initial_seeds: &[SocketAddr]) -> Self {
        let mut static_seeds = BTreeSet::new();
        for &addr in initial_seeds {
            if static_seeds.len() >= MAX_DISCOVERED_SEEDS {
                break;
            }
            static_seeds.insert(addr);
        }
        Self {
            state: RwLock::new(SeedDirectoryState {
                static_seeds,
                discovered_seeds: BTreeSet::new(),
            }),
        }
    }

    pub(crate) fn add_static(&self, addr: SocketAddr) -> bool {
        let mut guard = self.state.write().unwrap_or_else(|e| e.into_inner());
        if guard.static_seeds.contains(&addr) {
            return false;
        }
        if guard.static_seeds.len() >= MAX_DISCOVERED_SEEDS {
            return false;
        }
        guard.static_seeds.insert(addr)
    }

    pub(crate) fn remove_static(&self, addr: SocketAddr) -> bool {
        let mut guard = self.state.write().unwrap_or_else(|e| e.into_inner());
        let removed_static = guard.static_seeds.remove(&addr);
        let removed_disc = guard.discovered_seeds.remove(&addr);
        removed_static || removed_disc
    }

    pub(crate) fn replace_discovered(&self, addrs: Vec<SocketAddr>) {
        let mut next = BTreeSet::new();
        for addr in addrs {
            if next.len() >= MAX_DISCOVERED_SEEDS {
                break;
            }
            next.insert(addr);
        }
        let mut guard = self.state.write().unwrap_or_else(|e| e.into_inner());
        guard.discovered_seeds = next;
    }

    pub(crate) fn snapshot(&self) -> Vec<SocketAddr> {
        let guard = self.state.read().unwrap_or_else(|e| e.into_inner());
        let mut merged = BTreeSet::new();
        for &addr in &guard.static_seeds {
            if merged.len() >= MAX_DISCOVERED_SEEDS {
                break;
            }
            merged.insert(addr);
        }
        for &addr in &guard.discovered_seeds {
            if merged.len() >= MAX_DISCOVERED_SEEDS {
                break;
            }
            merged.insert(addr);
        }
        merged.into_iter().collect()
    }
}

/// Helper alias for storing an optional pluggable discovery provider.
pub(crate) type SharedSeedDiscovery = Arc<dyn SeedDiscovery>;

#[cfg(all(test, loom))]
mod loom_discovery_tests {
    use super::SeedDirectory;
    use std::net::{IpAddr, Ipv4Addr, SocketAddr};
    use std::sync::Arc;

    #[test]
    fn loom_seed_directory_concurrent_static_and_discovered_updates_never_lose_seeds() {
        loom::model(|| {
            let s1 = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 9001);
            let s2 = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 9002);
            let d1 = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 9010);
            let d2 = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 9011);

            let dir = Arc::new(SeedDirectory::new(&[s1]));
            let dir_a = Arc::clone(&dir);
            let dir_b = Arc::clone(&dir);

            let t1 = loom::thread::spawn(move || {
                assert!(dir_a.add_static(s2));
                let snap = dir_a.snapshot();
                assert!(snap.contains(&s1));
                assert!(snap.contains(&s2));
            });

            let t2 = loom::thread::spawn(move || {
                dir_b.replace_discovered(vec![d1, d2]);
                dir_b.replace_discovered(vec![d2]);
            });

            t1.join().unwrap();
            t2.join().unwrap();

            let final_snap = dir.snapshot();
            assert_eq!(final_snap, vec![s1, s2, d2]);
            assert!(dir.remove_static(s2));
            assert_eq!(dir.snapshot(), vec![s1, d2]);
        });
    }
}
