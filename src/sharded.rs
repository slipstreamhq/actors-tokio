//! High-level multi-shard thread-per-core pool (`ShardedSystem` & `ShardedSystemBuilder`).
//!
//! Spawns `N` dedicated OS threads, each owning a single-threaded Tokio
//! `current_thread` runtime + [`tokio::task::LocalSet`] and a [`LocalActorSystem`].
//! Works across Linux, macOS, and Windows while preserving `!Send` shard-local
//! state and zero-lock per-entity ownership.

use core::{fmt, future::Future, hash::Hash, pin::Pin, time::Duration};
use std::{
    path::PathBuf,
    rc::Rc,
    sync::{Arc, mpsc},
    thread::JoinHandle,
};

use actor_core::{
    Actor, ActorConfig, ActorId, ActorSysStatus, AskError, AsyncFnActor, Codec, DurableStateActor,
    DurableStateAdapter, DurableStateConfig, EntityConfig, FnActor, FnContext, HashPartitioner,
    JournalError, LocalId, MAX_OBSERVER_TOP_ENTRIES, MailboxConfig, MailboxItem, MailboxReceiver,
    NodeId, PanicPolicy, Partitioner, PersistenceConfig, PersistentActor, PersistentActorAdapter,
    ReplyTo, ShardId, ShardObserverSnapshot, SharedMailboxTx, StateStore, SystemObserverSnapshot,
    shared_mailbox,
};

use crate::{
    actor_ref::ActorRef,
    blocking::BlockingFnActor,
    persistence::{LocalWalBundle, WalConfig},
    persistent_term::PersistentTerm,
    pool::{PoolConfig, PoolRouter},
    pubsub::EventBus,
    receptionist::Receptionist,
    sharding::{DirectShardTransport, ShardEndpoint, ShardRegion, spawn_shard_endpoint},
    system::LocalActorSystem,
};

type ShardAsyncFn = Box<dyn FnOnce(LocalActorSystem) -> Pin<Box<dyn Future<Output = ()>>> + Send>;

enum ShardControlCmd {
    Exec(Box<dyn FnOnce(&LocalActorSystem) + Send>),
    ExecAsync(ShardAsyncFn),
    Shutdown {
        grace: Option<Duration>,
        reply: ReplyTo<()>,
    },
    ShutdownSync {
        grace: Option<Duration>,
        done: mpsc::Sender<()>,
    },
}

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

    /// Configures a system-wide per-shard local persistence directory (`TokioWal` and
    /// `TokioSnapshotStore` under `base_dir/shard-{id}`).
    ///
    /// Once configured, [`ShardedSystem::spawn_persistent`] and
    /// [`ShardedSystem::start_persistent_region`] transparently open, reuse, flush, and
    /// close per-shard WALs while actors can still look up `ctx.service::<TokioWal>()` or
    /// `ctx.service::<LocalWalBundle>()` directly.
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

        let (ready_tx, ready_rx) =
            mpsc::channel::<Result<(ShardId, SharedMailboxTx<ShardControlCmd>), std::io::Error>>();
        let mut handles: Vec<JoinHandle<()>> = Vec::with_capacity(num_shards);

        for idx in 0..num_shards {
            let shard_id = ShardId(idx as u16);
            let tx = ready_tx.clone();
            let thread_name = format!("{name_prefix}-{idx}");
            let spawn_res = std::thread::Builder::new()
                .name(thread_name)
                .spawn(move || {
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
                        let system = LocalActorSystem::with_shard(node, shard_id);
                        let ctrl_id = ActorId::new(node, shard_id, LocalId(0));
                        let (ctrl_tx, ctrl_rx) =
                            shared_mailbox::<ShardControlCmd>(ctrl_id, MailboxConfig::bounded(256));

                        if tx.send(Ok((shard_id, ctrl_tx))).is_err() {
                            system.shutdown().await;
                            return;
                        }

                        let mut shutdown_grace: Option<Duration> = None;
                        let mut async_ack: Option<ReplyTo<()>> = None;
                        let mut sync_ack: Option<mpsc::Sender<()>> = None;

                        while let Some(item) = ctrl_rx.recv().await {
                            if let MailboxItem::User(cmd) = item {
                                match cmd {
                                    ShardControlCmd::Exec(f) => f(&system),
                                    ShardControlCmd::ExecAsync(f) => f(system.clone()).await,
                                    ShardControlCmd::Shutdown { grace, reply } => {
                                        shutdown_grace = grace;
                                        async_ack = Some(reply);
                                        break;
                                    }
                                    ShardControlCmd::ShutdownSync { grace, done } => {
                                        shutdown_grace = grace;
                                        sync_ack = Some(done);
                                        break;
                                    }
                                }
                            }
                        }

                        match shutdown_grace {
                            Some(dur) => system.shutdown_timeout(dur).await,
                            None => system.shutdown().await,
                        }

                        if let Some(reply) = async_ack {
                            let _ = reply.send(());
                        }
                        if let Some(done) = sync_ack {
                            let _ = done.send(());
                        }
                    });
                });

            match spawn_res {
                Ok(h) => handles.push(h),
                Err(err) => {
                    drop(ready_tx);
                    for h in handles {
                        let _ = h.join();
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
                    if init_err.is_none() {
                        init_err = Some(err);
                    }
                }
                Err(_) => {
                    if init_err.is_none() {
                        init_err = Some(std::io::Error::other("shard pool failed to initialize"));
                    }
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
            for h in handles {
                let _ = h.join();
            }
            return Err(err);
        }

        pairs.sort_by_key(|(shard, _)| *shard);
        let shards = pairs.into_iter().map(|(_, tx)| tx).collect();

        Ok(ShardedSystem {
            node,
            panic_policy,
            local_wal,
            shards,
            receptionist: Receptionist::new(),
            event_bus: EventBus::new(),
            handles: Some(handles),
        })
    }
}

/// Handle allowing internal subsystems (such as [`PersistentTerm`]) to dispatch work
/// onto any shard in a [`ShardedSystem`].
#[derive(Clone)]
pub(crate) struct ShardInvoker {
    shards: Arc<[SharedMailboxTx<ShardControlCmd>]>,
}

impl ShardInvoker {
    pub(crate) async fn exec_on_shard(
        &self,
        shard: ShardId,
        f: impl FnOnce(&LocalActorSystem) + Send + 'static,
    ) -> Result<(), AskError> {
        let Some(ctrl) = self.shards.get(shard.as_usize()) else {
            return Err(AskError::Closed);
        };
        ctrl.send(ShardControlCmd::Exec(Box::new(f)))
            .await
            .map_err(|_| AskError::Closed)
    }

    pub(crate) fn try_exec_on_shard(
        &self,
        shard: ShardId,
        f: impl FnOnce(&LocalActorSystem) + Send + 'static,
    ) -> Result<(), AskError> {
        let Some(ctrl) = self.shards.get(shard.as_usize()) else {
            return Err(AskError::Closed);
        };
        ctrl.try_send(ShardControlCmd::Exec(Box::new(f)))
            .map_err(|err| match err {
                actor_core::TrySendError::Full(_) => AskError::Full,
                actor_core::TrySendError::Closed(_) | actor_core::TrySendError::Unavailable => {
                    AskError::Closed
                }
            })
    }
}

/// Cheap, cloneable (`Send + Sync`) observability handle for a [`ShardedSystem`].
#[derive(Clone)]
pub struct ShardedObserverHandle {
    node: NodeId,
    shards: Vec<SharedMailboxTx<ShardControlCmd>>,
}

impl fmt::Debug for ShardedObserverHandle {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ShardedObserverHandle")
            .field("node", &self.node)
            .field("num_shards", &self.shards.len())
            .finish()
    }
}

impl ShardedObserverHandle {
    /// Returns the number of Tokio `LocalSet` shards in this system.
    #[inline]
    pub fn num_shards(&self) -> usize {
        self.shards.len()
    }

    /// Sends an out-of-band Erlang `sys:get_status` probe to `actor_id`.
    pub async fn inspect_actor(&self, actor_id: ActorId) -> Result<ActorSysStatus, AskError> {
        if actor_id.node() != self.node {
            return Err(AskError::Closed);
        }
        let idx = actor_id.shard().as_usize();
        let Some(ctrl) = self.shards.get(idx) else {
            return Err(AskError::Closed);
        };
        let (reply, rx) = ReplyTo::channel();
        ctrl.send(ShardControlCmd::Exec(Box::new(move |sys| {
            let _ = sys.request_inspect_actor(actor_id, reply);
        })))
        .await
        .map_err(|_| AskError::Closed)?;
        rx.await
    }

    /// Captures a non-blocking Erlang `:observer` snapshot across all shards.
    pub async fn observer_snapshot(
        &self,
        top_entries: usize,
    ) -> Result<SystemObserverSnapshot, AskError> {
        collect_system_observer_snapshot(self.node, &self.shards, top_entries).await
    }
}

async fn collect_system_observer_snapshot(
    node: NodeId,
    shard_ctrls: &[SharedMailboxTx<ShardControlCmd>],
    top_entries: usize,
) -> Result<SystemObserverSnapshot, AskError> {
    let limit = top_entries.min(MAX_OBSERVER_TOP_ENTRIES);
    let mut rxs = Vec::with_capacity(shard_ctrls.len());
    for ctrl in shard_ctrls {
        let (reply, rx) = ReplyTo::<ShardObserverSnapshot>::channel();
        ctrl.send(ShardControlCmd::Exec(Box::new(move |system| {
            let _ = reply.send(system.observer_snapshot(limit));
        })))
        .await
        .map_err(|_| AskError::Closed)?;
        rxs.push(rx);
    }

    let mut shards = Vec::with_capacity(rxs.len());
    for rx in rxs {
        shards.push(rx.await?);
    }
    shards.sort_by_key(|s| s.shard);

    let mut total_active_actors = 0usize;
    let mut total_active_entities = 0usize;
    let mut total_passivating_entities = 0usize;
    let mut total_queued_messages = 0usize;
    let mut total_dead_letters = 0u64;
    let mut top_mailboxes = Vec::new();
    let mut top_entities = Vec::new();

    for s in &shards {
        total_active_actors = total_active_actors.saturating_add(s.active_actors);
        total_queued_messages = total_queued_messages.saturating_add(s.total_queued_messages);
        total_dead_letters = total_dead_letters.saturating_add(s.dead_letters);
        top_mailboxes.extend(s.top_mailboxes.iter().cloned());
        for r in &s.regions {
            total_active_entities = total_active_entities.saturating_add(r.active_entities);
            total_passivating_entities =
                total_passivating_entities.saturating_add(r.passivating_entities);
            top_entities.extend(r.top_entities.iter().cloned());
        }
    }

    top_mailboxes.sort_by_key(|a| core::cmp::Reverse(a.hotness_key()));
    top_mailboxes.truncate(limit);
    top_entities.sort_by_key(|a| core::cmp::Reverse(a.hotness_key()));
    top_entities.truncate(limit);

    Ok(SystemObserverSnapshot {
        node,
        shards,
        total_active_actors,
        total_active_entities,
        total_passivating_entities,
        total_queued_messages,
        total_dead_letters,
        top_mailboxes,
        top_entities,
    })
}

/// Hosts strongly-typed [`ShardRegion`]s and per-shard actors on `N` dedicated
/// Tokio `current_thread` + `LocalSet` shard threads with coordinated graceful shutdown.
pub struct ShardedSystem {
    node: NodeId,
    panic_policy: PanicPolicy,
    local_wal: Option<(PathBuf, WalConfig)>,
    shards: Vec<SharedMailboxTx<ShardControlCmd>>,
    receptionist: Receptionist,
    event_bus: EventBus,
    handles: Option<Vec<JoinHandle<()>>>,
}

impl fmt::Debug for ShardedSystem {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ShardedSystem")
            .field("node", &self.node)
            .field("num_shards", &self.shards.len())
            .field("has_local_wal", &self.local_wal.is_some())
            .field("running", &self.handles.is_some())
            .finish()
    }
}

impl ShardedSystem {
    /// Creates a [`ShardedSystemBuilder`] with `num_shards` dedicated shard threads.
    pub fn builder(num_shards: usize) -> ShardedSystemBuilder {
        assert!(num_shards > 0, "ShardedSystem requires at least 1 shard");
        assert!(
            num_shards <= u16::MAX as usize,
            "ShardedSystem supports at most {} shards",
            u16::MAX
        );
        ShardedSystemBuilder {
            num_shards,
            name: String::from("actor-shard"),
            node: NodeId::LOCAL,
            panic_policy: PanicPolicy::Isolate,
            local_wal: None,
        }
    }

    /// Returns the configured per-shard local WAL directory and [`WalConfig`], if enabled via
    /// [`ShardedSystemBuilder::with_local_wal`].
    #[inline]
    pub fn local_wal_config(&self) -> Option<(&PathBuf, WalConfig)> {
        self.local_wal.as_ref().map(|(dir, cfg)| (dir, *cfg))
    }

    #[allow(dead_code)]
    #[inline]
    pub(crate) const fn panic_policy(&self) -> PanicPolicy {
        self.panic_policy
    }

    /// Returns the number of Tokio `LocalSet` shards in this system.
    #[inline]
    pub fn num_shards(&self) -> usize {
        self.shards.len()
    }

    /// Returns the logical [`NodeId`] of this system.
    #[inline]
    pub const fn node(&self) -> NodeId {
        self.node
    }

    /// Returns the cross-shard [`Receptionist`] shared across all shards in this system.
    #[inline]
    pub fn receptionist(&self) -> &Receptionist {
        &self.receptionist
    }

    /// Returns the cross-shard [`EventBus`] shared across all shards in this system.
    #[inline]
    pub fn event_bus(&self) -> &EventBus {
        &self.event_bus
    }

    /// Returns a cloneable [`ShardedObserverHandle`] for out-of-band inspection.
    #[inline]
    pub fn observer_handle(&self) -> ShardedObserverHandle {
        ShardedObserverHandle {
            node: self.node,
            shards: self.shards.clone(),
        }
    }

    pub(crate) fn invoker(&self) -> ShardInvoker {
        ShardInvoker {
            shards: Arc::from(self.shards.clone()),
        }
    }

    #[allow(dead_code)]
    pub(crate) async fn exec_on_shard_async(
        &self,
        shard: ShardId,
        f: impl FnOnce(&LocalActorSystem) + Send + 'static,
    ) -> Result<(), AskError> {
        let Some(ctrl) = self.shards.get(shard.as_usize()) else {
            return Err(AskError::Closed);
        };
        ctrl.send(ShardControlCmd::Exec(Box::new(f)))
            .await
            .map_err(|_| AskError::Closed)
    }

    /// Runs `f` synchronously on the specified shard's [`LocalActorSystem`].
    pub async fn exec_on_shard<R, F>(&self, shard: ShardId, f: F) -> Result<R, AskError>
    where
        R: Send + 'static,
        F: FnOnce(&LocalActorSystem) -> R + Send + 'static,
    {
        let Some(ctrl) = self.shards.get(shard.as_usize()) else {
            return Err(AskError::Closed);
        };
        let (reply, rx) = ReplyTo::channel();
        ctrl.send(ShardControlCmd::Exec(Box::new(move |sys| {
            let _ = reply.send(f(sys));
        })))
        .await
        .map_err(|_| AskError::Closed)?;
        rx.await
    }

    /// Runs an async closure on the specified shard's [`LocalActorSystem`].
    pub async fn exec_async_on_shard<R, F, Fut>(&self, shard: ShardId, f: F) -> Result<R, AskError>
    where
        R: Send + 'static,
        Fut: Future<Output = R> + 'static,
        F: FnOnce(LocalActorSystem) -> Fut + Send + 'static,
    {
        let Some(ctrl) = self.shards.get(shard.as_usize()) else {
            return Err(AskError::Closed);
        };
        let (reply, rx) = ReplyTo::channel();
        ctrl.send(ShardControlCmd::ExecAsync(Box::new(move |sys| {
            Box::pin(async move {
                let _ = reply.send(f(sys).await);
            })
        })))
        .await
        .map_err(|_| AskError::Closed)?;
        rx.await
    }

    /// Runs `init` once on every shard and registers the returned `!Send` service `T`
    /// in each shard's [`actor_core::ShardServices`] registry (`ctx.service::<T>()`).
    pub async fn provide_shard_service<T, F>(&self, init: F) -> Result<(), AskError>
    where
        T: 'static,
        F: Fn(ShardId) -> T + Send + Sync + 'static,
    {
        let init = Arc::new(init);
        for shard_idx in 0..self.shards.len() {
            let shard_id = ShardId(shard_idx as u16);
            let init = Arc::clone(&init);
            self.exec_on_shard(shard_id, move |sys| {
                let svc = init(shard_id);
                sys.provide_service(svc);
            })
            .await?;
        }
        Ok(())
    }

    /// Runs async `init` once on every shard and registers the returned `!Send` service `T`
    /// in each shard's [`actor_core::ShardServices`] registry.
    pub async fn provide_shard_service_async<T, F, Fut>(&self, init: F) -> Result<(), AskError>
    where
        T: 'static,
        Fut: Future<Output = T> + 'static,
        F: Fn(ShardId) -> Fut + Send + Sync + 'static,
    {
        let init = Arc::new(init);
        for shard_idx in 0..self.shards.len() {
            let shard_id = ShardId(shard_idx as u16);
            let init = Arc::clone(&init);
            self.exec_async_on_shard(shard_id, move |sys| async move {
                let svc = init(shard_id).await;
                sys.provide_service(svc);
            })
            .await?;
        }
        Ok(())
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
        self.spawn_on_shard_with(shard, ActorConfig::default(), factory)
            .await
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
        self.exec_on_shard(shard, move |sys| sys.spawn_with(config, factory))
            .await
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
        self.exec_on_shard(shard, move |sys| {
            let factory = make_factory(sys);
            sys.spawn_with(config, factory)
        })
        .await
    }

    /// Spawns one actor per shard (`0..num_shards`) returning their [`ActorRef`]s in shard order.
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
        let factory = Arc::new(factory);
        let mut refs = Vec::with_capacity(self.shards.len());
        for shard_idx in 0..self.shards.len() {
            let shard_id = ShardId(shard_idx as u16);
            let f = Arc::clone(&factory);
            let addr = self
                .spawn_on_shard_with(shard_id, config, move || f(shard_id))
                .await?;
            refs.push(addr);
        }
        Ok(refs)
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
        let make_factory = Arc::new(make_factory);
        let mut refs = Vec::with_capacity(self.shards.len());
        for shard_idx in 0..self.shards.len() {
            let shard_id = ShardId(shard_idx as u16);
            let mf = Arc::clone(&make_factory);
            let addr = self
                .spawn_on_shard_with_system(shard_id, config, move |sys| mf(sys))
                .await?;
            refs.push(addr);
        }
        Ok(refs)
    }

    /// Spawns a cross-shard closure actor (`FnActor`) onto `shard`.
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
        let mut opt = Some(FnActor::new(handler));
        self.spawn_on_shard_with(shard, config, move || {
            opt.take().expect("FnActor spawns once")
        })
        .await
    }

    /// Spawns a cross-shard async closure actor (`AsyncFnActor`) onto `shard`.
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
        let mut opt = Some(AsyncFnActor::new(handler));
        self.spawn_on_shard_with(shard, config, move || {
            opt.take().expect("AsyncFnActor spawns once")
        })
        .await
    }

    /// Spawns a cross-shard [`BlockingFnActor`] onto `shard`.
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

    /// Spawns a supervised multi-shard worker pool of [`BlockingFnActor`]s striped across all shards.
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

    /// Creates a mirrored zero-atomic [`PersistentTerm<T>`] across every shard in this system.
    pub async fn create_persistent_term<T: Send + Sync + 'static>(
        &self,
        initial: T,
    ) -> Result<PersistentTerm<T>, AskError> {
        PersistentTerm::create(self.invoker(), self.shards.len(), initial).await
    }

    /// Starts a sharded entity [`ShardRegion`] across every shard using [`HashPartitioner`].
    pub async fn start_region<Id, A, F>(
        &self,
        config: EntityConfig,
        factory: F,
    ) -> Result<ShardRegion<Id, A::Msg, DirectShardTransport<Id, A::Msg>, HashPartitioner>, AskError>
    where
        Id: Ord + Hash + Clone + Send + Sync + 'static,
        A: Actor,
        A::Msg: Send + 'static,
        F: Fn(&Id) -> A + Send + Sync + 'static,
    {
        self.start_region_with_partitioner(config, HashPartitioner, factory)
            .await
    }

    /// Starts a sharded entity [`ShardRegion`] across every shard with a custom [`Partitioner`].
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
        let factory = Arc::new(factory);
        self.start_region_with_shard_state(
            config,
            partitioner,
            |_shard_id| async {},
            move |_state, id| factory(id),
        )
        .await
    }

    /// Starts a sharded entity [`ShardRegion`] with async per-shard `!Send` state initialization
    /// (for example opening a per-shard `pg-client-tokio::Pool` or local storage handle).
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
        let init_shard = Arc::new(init_shard);
        let factory = Arc::new(factory);
        let panic_policy = self.panic_policy;
        let mut endpoints: Vec<ShardEndpoint<Id, A::Msg>> = Vec::with_capacity(self.shards.len());

        for shard_idx in 0..self.shards.len() {
            let shard_id = ShardId(shard_idx as u16);
            let init = Arc::clone(&init_shard);
            let factory = Arc::clone(&factory);
            let endpoint = self
                .exec_async_on_shard(shard_id, move |sys| async move {
                    let state = Rc::new(init(shard_id).await);
                    spawn_shard_endpoint(&sys, config, panic_policy, move |id: &Id| {
                        factory(&state, id)
                    })
                })
                .await?;
            endpoints.push(endpoint);
        }

        let transport = DirectShardTransport::from_endpoints(endpoints);
        Ok(ShardRegion::new(transport, partitioner))
    }

    /// Spawns a single [`PersistentActor`] on `shard`, transparently backed by the system's
    /// configured [`ShardedSystemBuilder::with_local_wal`] (or a previously registered
    /// [`LocalWalBundle`] shard service).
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
            .exec_async_on_shard(shard, move |system| async move {
                if let Some((dir, cfg)) = wal_cfg {
                    let _ = system.ensure_local_wal(&dir, cfg).await?;
                }
                system.spawn_persistent_wal(actor_config, persistence_config, codec, factory)
            })
            .await
        {
            Ok(Ok(addr)) => Ok(addr),
            Ok(Err(err)) => Err(Ok(err)),
            Err(ask_err) => Err(Err(ask_err)),
        }
    }

    /// Starts a multi-shard persistent [`ShardRegion`] backed transparently by the system's
    /// configured [`ShardedSystemBuilder::with_local_wal`] (or a previously registered
    /// [`LocalWalBundle`] shard service).
    pub async fn start_persistent_region<Id, P, C, F>(
        &self,
        entity_config: EntityConfig,
        persistence_config: PersistenceConfig,
        codec: C,
        factory: F,
    ) -> Result<
        ShardRegion<Id, P::Command, DirectShardTransport<Id, P::Command>, HashPartitioner>,
        Result<JournalError, AskError>,
    >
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

    /// Starts a multi-shard persistent [`ShardRegion`] with a custom [`Partitioner`] backed
    /// by the system's configured [`ShardedSystemBuilder::with_local_wal`] (or a previously
    /// registered [`LocalWalBundle`] shard service).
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
        let panic_policy = self.panic_policy;
        let mut endpoints: Vec<ShardEndpoint<Id, P::Command>> =
            Vec::with_capacity(self.shards.len());

        for shard_idx in 0..self.shards.len() {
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
        state_config: DurableStateConfig,
        init_store: Init,
        factory: F,
    ) -> Result<
        ShardRegion<D::Id, D::Msg, DirectShardTransport<D::Id, D::Msg>, HashPartitioner>,
        AskError,
    >
    where
        D: DurableStateActor,
        D::Id: Ord + Hash + Clone + Send + Sync + 'static,
        D::Msg: Send + 'static,
        S: StateStore<D::Id, D::State> + Clone + 'static,
        Init: Fn(ShardId) -> InitFut + Send + Sync + 'static,
        InitFut: Future<Output = S> + 'static,
        F: Fn(&D::Id) -> D + Send + Sync + 'static,
    {
        self.start_region_with_shard_state(
            entity_config,
            HashPartitioner,
            init_store,
            move |store, id| DurableStateAdapter::new(factory(id), store.clone(), state_config),
        )
        .await
    }

    /// Sends an out-of-band Erlang `sys:get_status` probe to `actor_id` on its owning shard.
    pub async fn inspect_actor(&self, actor_id: ActorId) -> Result<ActorSysStatus, AskError> {
        self.observer_handle().inspect_actor(actor_id).await
    }

    /// Captures a non-blocking Erlang `:observer` snapshot across all shards.
    pub async fn observer_snapshot(
        &self,
        top_entries: usize,
    ) -> Result<SystemObserverSnapshot, AskError> {
        collect_system_observer_snapshot(self.node, &self.shards, top_entries).await
    }

    /// Gracefully drains and shuts down all shards and joins all shard OS threads.
    pub async fn shutdown(mut self) {
        self.shutdown_inner(None).await;
    }

    /// Gracefully shuts down all shards with a per-shard `grace_period`, escalating
    /// stuck actors to `Kill`, and joins all shard OS threads.
    pub async fn shutdown_timeout(mut self, grace_period: Duration) {
        self.shutdown_inner(Some(grace_period)).await;
    }

    async fn shutdown_inner(&mut self, grace: Option<Duration>) {
        let Some(handles) = self.handles.take() else {
            return;
        };
        let mut acks = Vec::with_capacity(self.shards.len());
        for ctrl in &self.shards {
            let (reply, rx) = ReplyTo::channel();
            if ctrl
                .send(ShardControlCmd::Shutdown { grace, reply })
                .await
                .is_ok()
            {
                acks.push(rx);
            }
        }
        for rx in acks {
            let _ = rx.await;
        }
        let _ = tokio::task::spawn_blocking(move || {
            for h in handles {
                let _ = h.join();
            }
        })
        .await;
    }

    /// Synchronously shuts down all shards and joins all shard OS threads.
    pub fn shutdown_blocking(mut self) {
        self.shutdown_blocking_inner(Some(Duration::from_secs(5)));
    }

    fn shutdown_blocking_inner(&mut self, grace: Option<Duration>) {
        let Some(handles) = self.handles.take() else {
            return;
        };
        let mut rxs = Vec::with_capacity(self.shards.len());
        for ctrl in &self.shards {
            let (done, rx) = mpsc::channel();
            if ctrl
                .try_send(ShardControlCmd::ShutdownSync { grace, done })
                .is_ok()
            {
                rxs.push(rx);
            }
        }
        for rx in rxs {
            let _ =
                rx.recv_timeout(grace.unwrap_or(Duration::from_secs(5)) + Duration::from_secs(1));
        }
        for h in handles {
            let _ = h.join();
        }
    }
}

impl Drop for ShardedSystem {
    fn drop(&mut self) {
        self.shutdown_blocking_inner(Some(Duration::from_secs(5)));
    }
}
