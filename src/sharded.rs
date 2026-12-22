//! High-level multi-shard thread-per-core pool (`ShardedSystem` & `ShardedSystemBuilder`)
//! running one `current_thread` Tokio runtime + `LocalSet` per dedicated OS thread and
//! delegating shard orchestration to [`actor_core::ShardedCore<TokioLocalRuntime>`].

use core::{fmt, future::Future, hash::Hash, time::Duration};
use std::{path::PathBuf, sync::{Arc, mpsc}, thread::JoinHandle};

use actor_core::{
    Actor, ActorConfig, ActorId, ActorSysStatus, AskError, Codec, DurableStateActor, EntityConfig,
    FnContext, HashPartitioner, JournalError, LocalId, MailboxConfig, NodeId, PanicPolicy,
    Partitioner, PersistenceConfig, PersistentActor, PersistentActorAdapter, ShardControlCmd,
    ShardId, ShardedCore, SharedMailboxTx, StateStore, SystemObserverSnapshot,
    run_shard_control_loop, shared_mailbox,
};

use crate::{
    actor_ref::ActorRef,
    blocking::BlockingFnActor,
    persistence::{LocalWalBundle, WalConfig},
    persistent_term::PersistentTerm,
    pool::{PoolConfig, PoolRouter},
    pubsub::EventBus,
    receptionist::Receptionist,
    runtime::TokioLocalRuntime,
    sharding::{DirectShardTransport, ShardEndpoint, ShardRegion, spawn_shard_endpoint},
    system::LocalActorSystem,
};

/// Cheap, cloneable (`Send + Sync`) observability handle for a [`ShardedSystem`].
pub type ShardedObserverHandle = actor_core::ShardedObserverHandle<TokioLocalRuntime>;

/// Builder configuring a multi-shard thread-per-core [`ShardedSystem`] on Tokio `LocalSet`s.
pub struct ShardedSystemBuilder {
    num_shards: usize,
    name: String,
    node: NodeId,
    panic_policy: PanicPolicy,
    local_wal: Option<(PathBuf, WalConfig)>,
}

impl fmt::Debug for ShardedSystemBuilder {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ShardedSystemBuilder")
            .field("num_shards", &self.num_shards)
            .field("name", &self.name)
            .field("node", &self.node)
            .field("panic_policy", &self.panic_policy)
            .field("has_local_wal", &self.local_wal.is_some())
            .finish()
    }
}

impl ShardedSystemBuilder {
    /// Sets the OS thread name prefix for all shard threads in the pool.
    #[must_use]
    pub fn name(mut self, name: impl Into<String>) -> Self {
        self.name = name.into();
        self
    }

    /// Sets the logical [`NodeId`] assigned to actors spawned on this pool.
    #[must_use]
    pub const fn node(mut self, node: NodeId) -> Self {
        self.node = node;
        self
    }

    /// Sets the default [`PanicPolicy`] used for [`ShardRegion`] entity actors on this pool.
    #[must_use]
    pub const fn panic_policy(mut self, policy: PanicPolicy) -> Self {
        self.panic_policy = policy;
        self
    }

    /// Configures a system-wide per-shard local persistence directory (`TokioWal` + `TokioSnapshotStore`).
    #[must_use]
    pub fn with_local_wal(mut self, base_dir: impl Into<PathBuf>, wal_config: WalConfig) -> Self {
        self.local_wal = Some((base_dir.into(), wal_config));
        self
    }

    /// Starts `num_shards` dedicated OS threads, each running a `current_thread`
    /// Tokio runtime + `LocalSet` hosting a [`LocalActorSystem`].
    pub fn start(self) -> std::io::Result<ShardedSystem> {
        let num_shards = self.num_shards;
        let node = self.node;
        let panic_policy = self.panic_policy;
        let local_wal = self.local_wal;
        let name_prefix = self.name;

        let (ready_tx, ready_rx) = mpsc::channel::<
            Result<(ShardId, SharedMailboxTx<ShardControlCmd<TokioLocalRuntime>>), std::io::Error>,
        >();
        let mut handles: Vec<JoinHandle<()>> = Vec::with_capacity(num_shards);

        for idx in 0..num_shards {
            let shard_id = ShardId(idx as u16);
            let tx = ready_tx.clone();
            let thread_name = format!("{name_prefix}-{idx}");
            let spawn_res = std::thread::Builder::new().name(thread_name).spawn(move || {
                let rt = match tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                {
                    Ok(rt) => rt,
                    Err(err) => {
                        let _ = tx.send(Err(err));
                        return;
                    }
                };
                let local = tokio::task::LocalSet::new();
                local.block_on(&rt, async move {
                    let system = LocalActorSystem::with_shard(node, shard_id).into_core();
                    let ctrl_id = ActorId::new(node, shard_id, LocalId(0));
                    let (ctrl_tx, ctrl_rx) = shared_mailbox::<ShardControlCmd<TokioLocalRuntime>>(
                        ctrl_id,
                        MailboxConfig::bounded(256),
                    );

                    if tx.send(Ok((shard_id, ctrl_tx))).is_err() {
                        system.shutdown().await;
                        return;
                    }

                    run_shard_control_loop(system, ctrl_rx).await;
                });
            });

            match spawn_res {
                Ok(h) => handles.push(h),
                Err(err) => {
                    drop(ready_tx);
                    for handle in handles {
                        let _ = handle.join();
                    }
                    return Err(err);
                }
            }
        }
        drop(ready_tx);

        let mut pairs = Vec::with_capacity(num_shards);
        let mut init_err: Option<std::io::Error> = None;
        for _ in 0..num_shards {
            match ready_rx.recv() {
                Ok(Ok(pair)) => pairs.push(pair),
                Ok(Err(err)) => {
                    init_err = Some(err);
                    break;
                }
                Err(_) => {
                    init_err = Some(std::io::Error::other("shard pool failed to initialize"));
                    break;
                }
            }
        }

        if let Some(err) = init_err {
            for (_, ctrl) in &pairs {
                let (done, _rx) = mpsc::channel();
                let _ = ctrl.try_send(ShardControlCmd::ShutdownSync {
                    grace: Some(Duration::from_secs(1)),
                    done,
                });
            }
            for handle in handles {
                let _ = handle.join();
            }
            return Err(err);
        }

        pairs.sort_by_key(|(shard, _)| *shard);
        let shards = pairs.into_iter().map(|(_, tx)| tx).collect();
        let core = ShardedCore::from_shards(node, panic_policy, shards);

        Ok(ShardedSystem {
            core,
            local_wal,
            handles: Some(handles),
        })
    }
}

/// Hosts any number of strongly-typed [`ShardRegion`]s and per-shard actors across
/// `N` dedicated Tokio `LocalSet` threads with coordinated graceful shutdown.
pub struct ShardedSystem {
    core: ShardedCore<TokioLocalRuntime>,
    local_wal: Option<(PathBuf, WalConfig)>,
    handles: Option<Vec<JoinHandle<()>>>,
}

impl fmt::Debug for ShardedSystem {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ShardedSystem")
            .field("node", &self.core.node())
            .field("num_shards", &self.core.num_shards())
            .field("running", &self.handles.is_some())
            .finish()
    }
}

impl ShardedSystem {
    /// Creates a [`ShardedSystemBuilder`] for `num_shards` dedicated Tokio `LocalSet` threads.
    pub fn builder(num_shards: usize) -> ShardedSystemBuilder {
        assert!(num_shards > 0, "ShardedSystem requires at least 1 shard");
        ShardedSystemBuilder {
            num_shards,
            name: String::from("actors-tokio-shard"),
            node: NodeId::LOCAL,
            panic_policy: PanicPolicy::Isolate,
            local_wal: None,
        }
    }

    #[inline]
    pub(crate) fn core(&self) -> &ShardedCore<TokioLocalRuntime> {
        &self.core
    }

    /// Returns the cluster [`NodeId`] of this pool.
    #[inline]
    pub const fn node(&self) -> NodeId {
        self.core.node()
    }

    /// Returns the number of Tokio `LocalSet` shard threads in this pool.
    #[inline]
    pub fn num_shards(&self) -> usize {
        self.core.num_shards()
    }

    /// Returns the configured per-shard local WAL directory and [`WalConfig`], if enabled.
    #[inline]
    pub fn local_wal_config(&self) -> Option<(&PathBuf, WalConfig)> {
        self.local_wal.as_ref().map(|(dir, cfg)| (dir, *cfg))
    }

    /// Returns the shared cross-shard [`Receptionist`].
    #[inline]
    pub fn receptionist(&self) -> &Receptionist {
        self.core.receptionist()
    }

    /// Returns the shared cross-shard [`EventBus`].
    #[inline]
    pub fn event_bus(&self) -> &EventBus {
        self.core.event_bus()
    }

    /// Returns a cheap, cloneable (`Send + Sync`) [`ShardedObserverHandle`].
    pub fn observer_handle(&self) -> ShardedObserverHandle {
        self.core.observer_handle()
    }

    /// Runs `f` synchronously on `shard`'s [`LocalActorSystem`] and returns its result.
    pub async fn exec_on_shard<F, Out>(&self, shard: ShardId, f: F) -> Result<Out, AskError>
    where
        F: FnOnce(&LocalActorSystem) -> Out + Send + 'static,
        Out: Send + 'static,
    {
        self.core
            .exec_on_shard(shard, move |sys| f(&LocalActorSystem::from_core(sys.clone())))
            .await
    }

    /// Runs async closure `f` on `shard`'s [`LocalActorSystem`] and returns its result.
    pub async fn exec_async_on_shard<F, Fut, Out>(
        &self,
        shard: ShardId,
        f: F,
    ) -> Result<Out, AskError>
    where
        F: FnOnce(LocalActorSystem) -> Fut + Send + 'static,
        Fut: Future<Output = Out> + 'static,
        Out: Send + 'static,
    {
        self.core
            .exec_async_on_shard(shard, move |sys| f(LocalActorSystem::from_core(sys)))
            .await
    }

    /// Runs `init` once on every shard and registers the returned `!Send` service `T`.
    pub async fn provide_shard_service<T, F>(&self, init: F) -> Result<(), AskError>
    where
        T: 'static,
        F: Fn(ShardId) -> T + Send + Sync + 'static,
    {
        self.core.provide_shard_service(init).await
    }

    /// Runs async `init` once on every shard and registers the returned `!Send` service `T`.
    pub async fn provide_shard_service_async<T, F, Fut>(&self, init: F) -> Result<(), AskError>
    where
        T: 'static,
        Fut: Future<Output = T> + 'static,
        F: Fn(ShardId) -> Fut + Send + Sync + 'static,
    {
        self.core.provide_shard_service_async(init).await
    }

    /// Spawns a cross-shard actor onto `shard` using default [`ActorConfig`].
    pub async fn spawn_on_shard<A, F>(
        &self,
        shard: ShardId,
        factory: F,
    ) -> Result<ActorRef<A::Msg>, AskError>
    where
        A: Actor,
        A::Msg: Send,
        F: FnMut() -> A + Send + 'static,
    {
        self.core.spawn_on_shard(shard, factory).await
    }

    /// Spawns a cross-shard actor onto `shard` with explicit [`ActorConfig`].
    pub async fn spawn_on_shard_with<A, F>(
        &self,
        shard: ShardId,
        config: ActorConfig,
        factory: F,
    ) -> Result<ActorRef<A::Msg>, AskError>
    where
        A: Actor,
        A::Msg: Send,
        F: FnMut() -> A + Send + 'static,
    {
        self.core.spawn_on_shard_with(shard, config, factory).await
    }

    /// Spawns a cross-shard actor onto `shard` whose factory receives that shard's [`LocalActorSystem`].
    pub async fn spawn_on_shard_with_system<A, F, Fact>(
        &self,
        shard: ShardId,
        config: ActorConfig,
        make_factory: F,
    ) -> Result<ActorRef<A::Msg>, AskError>
    where
        A: Actor,
        A::Msg: Send,
        Fact: FnMut() -> A + 'static,
        F: FnOnce(&LocalActorSystem) -> Fact + Send + 'static,
    {
        self.core
            .spawn_on_shard_with_system(shard, config, move |sys| {
                make_factory(&LocalActorSystem::from_core(sys.clone()))
            })
            .await
    }

    /// Spawns one actor per shard (passing each shard its [`ShardId`]).
    pub async fn spawn_on_all_shards<A, F>(
        &self,
        config: ActorConfig,
        factory: F,
    ) -> Result<Vec<ActorRef<A::Msg>>, AskError>
    where
        A: Actor,
        A::Msg: Send,
        F: Fn(ShardId) -> A + Send + Sync + 'static,
    {
        self.core.spawn_on_all_shards(config, factory).await
    }

    /// Spawns one actor per shard whose factory receives that shard's [`LocalActorSystem`].
    pub async fn spawn_on_all_shards_with_system<A, F, Fact>(
        &self,
        config: ActorConfig,
        make_factory: F,
    ) -> Result<Vec<ActorRef<A::Msg>>, AskError>
    where
        A: Actor,
        A::Msg: Send,
        Fact: FnMut() -> A + 'static,
        F: Fn(&LocalActorSystem) -> Fact + Send + Sync + 'static,
    {
        self.core
            .spawn_on_all_shards_with_system(config, move |sys| {
                make_factory(&LocalActorSystem::from_core(sys.clone()))
            })
            .await
    }

    /// Spawns a closure actor (`FnActor`) on `shard` returning a cross-shard [`ActorRef<M>`].
    pub async fn spawn_fn_on_shard<M, E, F>(
        &self,
        shard: ShardId,
        config: ActorConfig,
        handler: F,
    ) -> Result<ActorRef<M>, AskError>
    where
        M: Send + 'static,
        E: fmt::Display + 'static,
        F: FnMut(M, &mut FnContext<'_, M>) -> Result<(), E> + Send + 'static,
    {
        self.core.spawn_fn_on_shard(shard, config, handler).await
    }

    /// Spawns an async closure actor (`AsyncFnActor`) on `shard`.
    pub async fn spawn_async_fn_on_shard<M, E, F, Fut>(
        &self,
        shard: ShardId,
        config: ActorConfig,
        handler: F,
    ) -> Result<ActorRef<M>, AskError>
    where
        M: Send + 'static,
        E: fmt::Display + 'static,
        Fut: Future<Output = Result<(), E>> + 'static,
        F: FnMut(M) -> Fut + Send + 'static,
    {
        self.core
            .spawn_async_fn_on_shard(shard, config, handler)
            .await
    }

    /// Spawns a [`BlockingFnActor`] on `shard` offloading every message via `spawn_blocking`.
    pub async fn spawn_blocking_on_shard<M, E, F>(
        &self,
        shard: ShardId,
        config: ActorConfig,
        handler: F,
    ) -> Result<ActorRef<M>, AskError>
    where
        M: Send + 'static,
        E: fmt::Display + Send + 'static,
        F: Fn(M) -> Result<(), E> + Send + Sync + 'static,
    {
        let shared = Arc::new(handler);
        self.spawn_on_shard_with(shard, config, move || {
            BlockingFnActor::from_arc(Arc::clone(&shared))
        })
        .await
    }

    /// Spawns a multi-shard supervised worker pool (`PoolRouter<M>`).
    pub async fn spawn_pool<A, F>(
        &self,
        config: PoolConfig,
        factory: F,
    ) -> Result<PoolRouter<A::Msg>, AskError>
    where
        A: Actor,
        A::Msg: Send,
        F: Fn() -> A + Send + Sync + 'static,
    {
        self.core.spawn_pool(config, factory).await
    }

    /// Spawns a supervised multi-shard worker pool (`PoolRouter<M>`) of [`BlockingFnActor`]s.
    pub async fn spawn_blocking_pool<M, E, F>(
        &self,
        config: PoolConfig,
        handler: F,
    ) -> Result<PoolRouter<M>, AskError>
    where
        M: Send + 'static,
        E: fmt::Display + Send + 'static,
        F: Fn(M) -> Result<(), E> + Send + Sync + 'static,
    {
        let shared = Arc::new(handler);
        self.spawn_pool(config, move || {
            BlockingFnActor::from_arc(Arc::clone(&shared))
        })
        .await
    }

    /// Creates a read-mostly [`PersistentTerm<T>`] mirrored onto every shard.
    pub async fn create_persistent_term<T: Send + Sync + 'static>(
        &self,
        initial: T,
    ) -> Result<PersistentTerm<T>, AskError> {
        self.core.create_persistent_term(initial).await
    }

    /// Starts a sharded entity [`ShardRegion`] across every shard using [`HashPartitioner`].
    pub async fn start_region<Id, A, F>(
        &self,
        config: EntityConfig,
        factory: F,
    ) -> Result<ShardRegion<Id, A::Msg>, AskError>
    where
        Id: Ord + Hash + Clone + Send + Sync + 'static,
        A: Actor,
        A::Msg: Send + 'static,
        F: Fn(&Id) -> A + Send + Sync + 'static,
    {
        self.core.start_region(config, factory).await
    }

    /// Starts a sharded entity [`ShardRegion`] across every shard using a custom [`Partitioner`].
    pub async fn start_region_with_partitioner<Id, A, P, F>(
        &self,
        config: EntityConfig,
        partitioner: P,
        factory: F,
    ) -> Result<ShardRegion<Id, A::Msg, DirectShardTransport<Id, A::Msg>, P>, AskError>
    where
        Id: Ord + Clone + Send + Sync + 'static,
        A: Actor,
        A::Msg: Send + 'static,
        P: Partitioner<Id>,
        F: Fn(&Id) -> A + Send + Sync + 'static,
    {
        self.core
            .start_region_with_partitioner(config, partitioner, factory)
            .await
    }

    /// Starts a sharded entity [`ShardRegion`] where each shard initializes `!Send` shard state.
    pub async fn start_region_with_shard_state<Id, A, P, S, Init, InitFut, F>(
        &self,
        config: EntityConfig,
        partitioner: P,
        init_shard: Init,
        factory: F,
    ) -> Result<ShardRegion<Id, A::Msg, DirectShardTransport<Id, A::Msg>, P>, AskError>
    where
        Id: Ord + Clone + Send + Sync + 'static,
        A: Actor,
        A::Msg: Send + 'static,
        P: Partitioner<Id>,
        S: 'static,
        Init: Fn(ShardId) -> InitFut + Send + Sync + 'static,
        InitFut: Future<Output = S> + 'static,
        F: Fn(&S, &Id) -> A + Send + Sync + 'static,
    {
        self.core
            .start_region_with_shard_state(config, partitioner, init_shard, factory)
            .await
    }

    /// Spawns a single [`PersistentActor`] on `shard` backed by [`ShardedSystemBuilder::with_local_wal`].
    pub async fn spawn_persistent<P, C, F>(
        &self,
        shard: ShardId,
        actor_config: ActorConfig,
        persistence_config: PersistenceConfig,
        codec: C,
        factory: F,
    ) -> Result<ActorRef<P::Command>, Result<JournalError, AskError>>
    where
        P: PersistentActor,
        P::Command: Send,
        C: Codec<P::Event> + Codec<P::State> + Clone + Send + 'static,
        F: FnMut() -> P + Send + 'static,
    {
        let wal_cfg = self.local_wal.clone();
        match self
            .exec_async_on_shard(shard, move |sys| async move {
                if let Some((dir, cfg)) = wal_cfg {
                    let _ = sys.ensure_local_wal(&dir, cfg).await?;
                }
                sys.spawn_persistent_wal(actor_config, persistence_config, codec, factory)
            })
            .await
        {
            Ok(Ok(addr)) => Ok(addr),
            Ok(Err(err)) => Err(Ok(err)),
            Err(ask_err) => Err(Err(ask_err)),
        }
    }

    /// Starts a multi-shard persistent [`ShardRegion`] backed by [`ShardedSystemBuilder::with_local_wal`].
    pub async fn start_persistent_region<Id, P, C, F>(
        &self,
        entity_config: EntityConfig,
        persistence_config: PersistenceConfig,
        codec: C,
        factory: F,
    ) -> Result<ShardRegion<Id, P::Command>, Result<JournalError, AskError>>
    where
        Id: Ord + Hash + Clone + Send + Sync + 'static,
        P: PersistentActor,
        P::Command: Send,
        C: Codec<P::Event> + Codec<P::State> + Clone + Send + Sync + 'static,
        F: Fn(&Id) -> P + Send + Sync + 'static,
    {
        self.start_persistent_region_with_partitioner(
            entity_config,
            persistence_config,
            HashPartitioner,
            codec,
            factory,
        )
        .await
    }

    /// Starts a multi-shard persistent [`ShardRegion`] with a custom [`Partitioner`].
    pub async fn start_persistent_region_with_partitioner<Id, P, C, Part, F>(
        &self,
        entity_config: EntityConfig,
        persistence_config: PersistenceConfig,
        partitioner: Part,
        codec: C,
        factory: F,
    ) -> Result<
        ShardRegion<Id, P::Command, DirectShardTransport<Id, P::Command>, Part>,
        Result<JournalError, AskError>,
    >
    where
        Id: Ord + Clone + Send + Sync + 'static,
        P: PersistentActor,
        P::Command: Send,
        C: Codec<P::Event> + Codec<P::State> + Clone + Send + Sync + 'static,
        Part: Partitioner<Id>,
        F: Fn(&Id) -> P + Send + Sync + 'static,
    {
        let wal_cfg = self.local_wal.clone();
        let codec = Arc::new(codec);
        let factory = Arc::new(factory);
        let panic_policy = self.core.panic_policy();
        let num_shards = self.num_shards();
        let mut endpoints: Vec<ShardEndpoint<Id, P::Command>> = Vec::with_capacity(num_shards);

        for shard_idx in 0..num_shards {
            let shard_id = ShardId(shard_idx as u16);
            let wal_cfg = wal_cfg.clone();
            let codec = Arc::clone(&codec);
            let factory = Arc::clone(&factory);
            let res = self
                .exec_async_on_shard(shard_id, move |sys| async move {
                    let bundle = if let Some((dir, cfg)) = wal_cfg {
                        sys.ensure_local_wal(&dir, cfg).await?
                    } else if let Some(bundle) = sys.service::<LocalWalBundle>() {
                        (*bundle).clone()
                    } else {
                        return Err(JournalError::Io(String::from(
                            "no persistence backend configured: call ShardedSystem::builder(...).with_local_wal(dir, wal_config) first",
                        )));
                    };
                    let ep = spawn_shard_endpoint(&sys, entity_config, panic_policy, move |id| {
                        let journal = bundle.typed_journal::<P::Event, C>((*codec).clone());
                        let snaps = bundle.typed_snapshots::<P::State, C>((*codec).clone());
                        PersistentActorAdapter::new(
                            factory(id),
                            journal,
                            snaps,
                            persistence_config,
                        )
                    });
                    Ok(ep)
                })
                .await;
            match res {
                Ok(Ok(ep)) => endpoints.push(ep),
                Ok(Err(err)) => return Err(Ok(err)),
                Err(ask_err) => return Err(Err(ask_err)),
            }
        }

        let transport = DirectShardTransport::from_endpoints(endpoints);
        Ok(ShardRegion::new(transport, partitioner))
    }

    /// Starts a sharded [`DurableStateActor`] [`ShardRegion`] backed by a per-shard `!Send` [`StateStore`].
    pub async fn start_state_region<D, S, Init, InitFut, F>(
        &self,
        entity_config: EntityConfig,
        state_config: actor_core::DurableStateConfig,
        init_store: Init,
        factory: F,
    ) -> Result<ShardRegion<D::Id, D::Msg>, AskError>
    where
        D: DurableStateActor,
        D::Id: Ord + Hash + Clone + Send + Sync + 'static,
        D::Msg: Send + 'static,
        S: StateStore<D::Id, D::State> + Clone + 'static,
        Init: Fn(ShardId) -> InitFut + Send + Sync + 'static,
        InitFut: Future<Output = S> + 'static,
        F: Fn(&D::Id) -> D + Send + Sync + 'static,
    {
        self.core
            .start_state_region(entity_config, state_config, init_store, factory)
            .await
    }

    /// Sends an out-of-band Erlang `sys:get_status` probe to `actor_id`.
    pub async fn inspect_actor(&self, actor_id: ActorId) -> Result<ActorSysStatus, AskError> {
        self.core.inspect_actor(actor_id).await
    }

    /// Captures a non-blocking Erlang `:observer`-style snapshot across every shard.
    pub async fn observer_snapshot(
        &self,
        top_entries: usize,
    ) -> Result<SystemObserverSnapshot, AskError> {
        self.core.observer_snapshot(top_entries).await
    }

    /// Gracefully shuts down every shard and joins all OS threads.
    pub async fn shutdown(mut self) {
        self.shutdown_inner_async(None).await;
    }

    /// Gracefully shuts down every shard with `Kill` escalation after `grace_period`, then joins threads.
    pub async fn shutdown_timeout(mut self, grace_period: Duration) {
        self.shutdown_inner_async(Some(grace_period)).await;
    }

    /// Synchronously shuts down every shard and joins all OS threads.
    pub fn shutdown_blocking(mut self) {
        self.shutdown_inner_blocking(None);
    }

    async fn shutdown_inner_async(&mut self, grace: Option<Duration>) {
        let Some(handles) = self.handles.take() else {
            return;
        };
        let _ = self.core.shutdown_shards(grace).await;
        let _ = tokio::task::spawn_blocking(move || {
            for handle in handles {
                let _ = handle.join();
            }
        })
        .await;
    }

    fn shutdown_inner_blocking(&mut self, grace: Option<Duration>) {
        let Some(handles) = self.handles.take() else {
            return;
        };
        self.core.shutdown_shards_blocking(grace);
        for handle in handles {
            let _ = handle.join();
        }
    }
}

impl Drop for ShardedSystem {
    fn drop(&mut self) {
        if self.handles.is_some() {
            self.shutdown_inner_blocking(Some(Duration::from_secs(2)));
        }
    }
}
