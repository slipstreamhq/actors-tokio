//! Per-shard [`LocalActorSystem`] wrapping [`actor_core::ActorSystem<TokioLocalRuntime>`]
//! with Tokio WAL helpers and `spawn_blocking` offload helpers.

pub use actor_core::SystemMetrics;
use actor_core::{
    ActorConfig, ActorSystem, Codec, DynamicChildError, JournalError, NodeId, PersistenceConfig,
    PersistentActor, PersistentActorAdapter, ShardId,
};
use core::{fmt, ops::Deref};
use std::{path::Path, sync::Arc};

use crate::{
    actor_ref::ActorRef,
    blocking::BlockingFnActor,
    persistence::{LocalWalBundle, TokioWal, WalConfig},
    pool::{PoolConfig, PoolRouter},
    runtime::TokioLocalRuntime,
};

/// Per-shard actor host bound to a single Tokio `LocalSet` / `LocalRuntime`.
///
/// Dereferences directly to [`actor_core::ActorSystem<TokioLocalRuntime>`] while adding
/// Tokio-specific local WAL and blocking-pool helpers.
#[derive(Clone, Debug)]
pub struct LocalActorSystem {
    core: ActorSystem<TokioLocalRuntime>,
}

impl Default for LocalActorSystem {
    fn default() -> Self {
        Self::new()
    }
}

impl Deref for LocalActorSystem {
    type Target = ActorSystem<TokioLocalRuntime>;

    #[inline]
    fn deref(&self) -> &Self::Target {
        &self.core
    }
}

impl AsRef<ActorSystem<TokioLocalRuntime>> for LocalActorSystem {
    #[inline]
    fn as_ref(&self) -> &ActorSystem<TokioLocalRuntime> {
        &self.core
    }
}

impl LocalActorSystem {
    /// Creates a new actor system on `(NodeId::LOCAL, ShardId::LOCAL)`.
    pub fn new() -> Self {
        Self::with_shard(NodeId::LOCAL, ShardId::LOCAL)
    }

    /// Creates a new actor system tagged with explicit `(node, shard)` identifiers.
    pub fn with_shard(node: NodeId, shard: ShardId) -> Self {
        Self {
            core: ActorSystem::with_shard(node, shard),
        }
    }

    #[inline]
    pub(crate) fn from_core(core: ActorSystem<TokioLocalRuntime>) -> Self {
        Self { core }
    }

    #[inline]
    pub(crate) fn into_core(self) -> ActorSystem<TokioLocalRuntime> {
        self.core
    }

    /// Opens (or reuses the already-registered) per-shard [`LocalWalBundle`] under
    /// `base_dir/shard-{id}`, attaches graceful shutdown WAL flushing automatically, and
    /// registers [`LocalWalBundle`], [`TokioWal`], and [`crate::TokioSnapshotStore`]
    /// in this shard's [`actor_core::ShardServices`].
    pub async fn ensure_local_wal(
        &self,
        base_dir: impl AsRef<Path>,
        wal_config: WalConfig,
    ) -> Result<LocalWalBundle, JournalError> {
        if let Some(existing) = self.service::<LocalWalBundle>() {
            return Ok((*existing).clone());
        }
        let shard_dir = base_dir
            .as_ref()
            .join(format!("shard-{}", self.shard().as_u16()));
        let bundle = LocalWalBundle::open(&shard_dir, wal_config).await?;
        self.attach_wal(bundle.wal());
        self.provide_service(bundle.wal().clone());
        self.provide_service(bundle.snapshots().clone());
        self.provide_service(bundle.clone());
        Ok(bundle)
    }

    /// Spawns a cross-shard-reachable [`PersistentActor`] backed by the [`LocalWalBundle`]
    /// registered on this shard (via [`Self::ensure_local_wal`] or `provide_service`).
    pub fn spawn_persistent_wal<P, C, F>(
        &self,
        actor_config: ActorConfig,
        persistence_config: PersistenceConfig,
        codec: C,
        mut factory: F,
    ) -> Result<ActorRef<P::Command>, JournalError>
    where
        P: PersistentActor,
        P::Command: Send,
        C: Codec<P::Event> + Codec<P::State> + Clone + 'static,
        F: FnMut() -> P + 'static,
    {
        let bundle = self.service::<LocalWalBundle>().ok_or_else(|| {
            JournalError::Io(String::from(
                "no LocalWalBundle registered on this shard: call ensure_local_wal() or ShardedSystemBuilder::with_local_wal()",
            ))
        })?;
        let journal = bundle.typed_journal::<P::Event, C>(codec.clone());
        let snaps = bundle.typed_snapshots::<P::State, C>(codec);
        Ok(self.spawn_with(actor_config, move || {
            PersistentActorAdapter::new(factory(), journal.clone(), snaps.clone(), persistence_config)
        }))
    }

    /// Spawns a cross-shard-reachable [`BlockingFnActor`] offloading every message via
    /// `tokio::task::spawn_blocking` with panic containment.
    pub fn spawn_blocking_fn<M, E, F>(&self, config: ActorConfig, handler: F) -> ActorRef<M>
    where
        M: Send + 'static,
        E: fmt::Display + Send + 'static,
        F: Fn(M) -> Result<(), E> + Send + Sync + 'static,
    {
        let shared = Arc::new(handler);
        self.spawn_with(config, move || {
            BlockingFnActor::from_arc(Arc::clone(&shared))
        })
    }

    /// Spawns a supervised shard-local worker pool of [`BlockingFnActor`]s providing exact
    /// bounded concurrency (`config.pool_size`) over blocking drivers or FFI closures.
    pub async fn spawn_blocking_pool<M, E, F>(
        &self,
        config: PoolConfig,
        handler: F,
    ) -> Result<PoolRouter<M>, DynamicChildError>
    where
        M: Send + 'static,
        E: fmt::Display + Send + 'static,
        F: Fn(M) -> Result<(), E> + Send + Sync + 'static,
    {
        let shared = Arc::new(handler);
        self.core
            .spawn_pool(config, move || {
                BlockingFnActor::from_arc(Arc::clone(&shared))
            })
            .await
    }

    /// Registers a shard-local [`TokioWal`] to be flushed and closed cleanly
    /// after all actors on this shard stop during shutdown.
    pub fn attach_wal(&self, wal: &TokioWal) {
        let wal = wal.clone();
        self.register_async_cleanup(move || async move {
            let _ = wal.close().await;
        });
    }
}
