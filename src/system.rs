//! Per-shard [`LocalActorSystem`] running on a Tokio `LocalSet` (or `LocalRuntime`)
//! with [`TaskGate`] graceful shutdown and [`StdPanicBoundary`] panic isolation.

use core::{cell::Cell, fmt, future::Future, pin::Pin, time::Duration};
use std::{
    any::Any,
    cell::RefCell,
    collections::BTreeMap,
    path::Path,
    rc::Rc,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
};

use actor_core::{
    Actor, ActorConfig, ActorId, ActorIdGenerator, ActorMailboxEntry, ActorSysStatus,
    AskError, AsyncFnActor, Codec, DeadLetterHook, DurableStateActor, DurableStateAdapter,
    DurableStateConfig, DynamicChildError, EntityConfig, EventJournal, ExitReason, FnActor,
    FnContext, FsmAdapter, FsmConfig, JournalError, LocalEventBus, LocalMailboxRx, LocalMailboxTx,
    LocalReceptionist, LocalRef, LocalShardRegion, MAX_OBSERVER_TOP_ENTRIES, MailboxMetrics,
    MessagePriority, NodeId, PanicPolicy, PersistenceConfig, PersistentActor,
    PersistentActorAdapter, PollBoundary, RegionObserverSnapshot, ReplyTo, RunnerHooks,
    RuntimeHandle, SendDeadLetterHook, ShardId, ShardObserverSnapshot, ShardServices,
    SharedMailboxRx, SharedMailboxTx, SnapshotStore, StateMachineActor, StateStore,
    StdPanicBoundary, SupervisorBuilder, SupervisorConfig, SupervisorHandle, SupervisorMsg,
    TrackedMailbox, local_mailbox_with_dead_letters, local_priority_mailbox,
    run_actor_with_guard, shared_mailbox_with_dead_letters, shared_priority_mailbox,
};

use crate::{
    actor_ref::ActorRef,
    blocking::BlockingFnActor,
    persistence::{LocalWalBundle, TokioWal, WalConfig},
    persistent_term::{LocalTermReader, LocalTermSlot},
    pool::{PoolConfig, PoolRouter},
    runtime::{TaskGate, TokioLocalRuntime, tokio_timeout},
};

/// Point-in-time health and lifecycle counters for a shard's [`LocalActorSystem`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct SystemMetrics {
    /// Total number of root actors spawned on this system.
    pub spawned_actors: u64,
    /// Number of root actors currently running on this system.
    pub active_actors: usize,
    /// Total dead-letter events observed across actors spawned on this system.
    pub dead_letters: u64,
}

struct SystemActorHandle {
    stop_fn: Box<dyn Fn()>,
    kill_fn: Box<dyn Fn()>,
}

enum TrackedMailboxHandle {
    Local(Rc<dyn TrackedMailbox>),
    Shared(Arc<dyn TrackedMailbox + Send + Sync>),
}

impl TrackedMailboxHandle {
    #[inline]
    fn metrics(&self) -> MailboxMetrics {
        match self {
            Self::Local(mb) => mb.metrics(),
            Self::Shared(mb) => mb.metrics(),
        }
    }

    #[inline]
    fn inspect(&self, reply: ReplyTo<ActorSysStatus>) -> bool {
        match self {
            Self::Local(mb) => mb.request_sys_status(reply),
            Self::Shared(mb) => mb.request_sys_status(reply),
        }
    }

    #[inline]
    fn drain_and_stop(&self) {
        match self {
            Self::Local(mb) => mb.drain_and_stop(),
            Self::Shared(mb) => mb.drain_and_stop(),
        }
    }

    #[inline]
    fn kill(&self) {
        match self {
            Self::Local(mb) => mb.kill(),
            Self::Shared(mb) => mb.kill(),
        }
    }
}

const ACTOR_SLOT_NONE: usize = usize::MAX;

struct TrackedActor {
    id: ActorId,
    type_name: &'static str,
    ops: TrackedMailboxHandle,
}

enum ActorSlot {
    Occupied(TrackedActor),
    Vacant { next_free: usize },
}

struct TrackedActorTable {
    active: usize,
    slots: Vec<ActorSlot>,
    free_head: usize,
}

impl TrackedActorTable {
    const fn new() -> Self {
        Self {
            active: 0,
            slots: Vec::new(),
            free_head: ACTOR_SLOT_NONE,
        }
    }

    #[inline]
    fn insert(&mut self, actor: TrackedActor) -> usize {
        self.active = self.active.saturating_add(1);
        if self.free_head != ACTOR_SLOT_NONE {
            let idx = self.free_head;
            if let ActorSlot::Vacant { next_free } = self.slots[idx] {
                self.free_head = next_free;
            }
            self.slots[idx] = ActorSlot::Occupied(actor);
            idx
        } else {
            let idx = self.slots.len();
            self.slots.push(ActorSlot::Occupied(actor));
            idx
        }
    }

    #[inline]
    fn remove(&mut self, idx: usize, id: ActorId) {
        self.active = self.active.saturating_sub(1);
        if let Some(slot) = self.slots.get_mut(idx)
            && matches!(slot, ActorSlot::Occupied(entry) if entry.id == id)
        {
            *slot = ActorSlot::Vacant {
                next_free: self.free_head,
            };
            self.free_head = idx;
        }
    }

    #[inline]
    fn get_by_id(&self, id: ActorId) -> Option<&TrackedActor> {
        self.slots.iter().find_map(|s| match s {
            ActorSlot::Occupied(entry) if entry.id == id => Some(entry),
            _ => None,
        })
    }

    fn iter(&self) -> impl Iterator<Item = &TrackedActor> {
        self.slots.iter().filter_map(|s| match s {
            ActorSlot::Occupied(entry) => Some(entry),
            ActorSlot::Vacant { .. } => None,
        })
    }

    fn take_all(&mut self) -> Vec<TrackedActor> {
        self.free_head = ACTOR_SLOT_NONE;
        self.slots
            .drain(..)
            .filter_map(|s| match s {
                ActorSlot::Occupied(entry) => Some(entry),
                ActorSlot::Vacant { .. } => None,
            })
            .collect()
    }
}

struct ActorExitGuard {
    table: Rc<RefCell<TrackedActorTable>>,
    slot: usize,
    actor_id: ActorId,
    on_exit: Option<Box<dyn FnOnce(ExitReason)>>,
    reason: Option<ExitReason>,
}

impl ActorExitGuard {
    #[inline]
    fn finish(mut self, reason: ExitReason) {
        self.reason = Some(reason);
    }
}

impl Drop for ActorExitGuard {
    fn drop(&mut self) {
        self.table.borrow_mut().remove(self.slot, self.actor_id);
        if let Some(cb) = self.on_exit.take() {
            cb(self.reason.take().unwrap_or(ExitReason::Killed));
        }
    }
}

type EntityInspectFn = Box<dyn Fn(ReplyTo<ActorSysStatus>) -> bool>;
type RegionObserverFn = Box<dyn Fn(usize) -> Option<RegionObserverSnapshot>>;
type AsyncCleanupHook = Box<dyn FnOnce() -> Pin<Box<dyn Future<Output = ()>>>>;

struct SystemInner {
    node: NodeId,
    shard: ShardId,
    id_gen: Rc<ActorIdGenerator>,
    gate: TaskGate,
    runtime: TokioLocalRuntime,
    runtime_handle: RuntimeHandle,
    isolate_boundary: Rc<dyn PollBoundary>,
    propagate_boundary: Rc<dyn PollBoundary>,
    actors: Rc<RefCell<TrackedActorTable>>,
    entity_inspectors: Rc<RefCell<BTreeMap<ActorId, EntityInspectFn>>>,
    shutdown_hooks: RefCell<Vec<SystemActorHandle>>,
    region_observers: RefCell<Vec<RegionObserverFn>>,
    dead_letter: RefCell<Option<SendDeadLetterHook>>,
    cached_dead_letter_send: RefCell<Option<SendDeadLetterHook>>,
    cached_dead_letter_local: RefCell<Option<DeadLetterHook>>,
    dead_letter_count: Arc<AtomicU64>,
    spawned_actors: Cell<u64>,
    receptionist: LocalReceptionist,
    event_bus: LocalEventBus,
    services: ShardServices,
    persistent_terms: RefCell<BTreeMap<u64, Box<dyn Any>>>,
    async_cleanups: RefCell<Vec<AsyncCleanupHook>>,
}

/// Per-shard `!Send` actor host running inside a Tokio `LocalSet` (or `LocalRuntime`).
///
/// Tracks all spawned actors under a [`TaskGate`] for clean, deadline-bounded
/// graceful shutdown and supports both zero-atomic intra-core [`LocalRef<M>`]
/// actors and cross-shard [`ActorRef<M>`] actors.
#[derive(Clone)]
pub struct LocalActorSystem {
    inner: Rc<SystemInner>,
}

impl fmt::Debug for LocalActorSystem {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LocalActorSystem")
            .field("node", &self.inner.node)
            .field("shard", &self.inner.shard)
            .field("gate_open", &self.inner.gate.is_open())
            .finish()
    }
}

impl Default for LocalActorSystem {
    fn default() -> Self {
        Self::new()
    }
}

impl LocalActorSystem {
    /// Creates a new actor system on `(NodeId::LOCAL, ShardId::LOCAL)`.
    pub fn new() -> Self {
        Self::with_shard(NodeId::LOCAL, ShardId::LOCAL)
    }

    /// Creates a new actor system tagged with explicit `(node, shard)` identifiers.
    pub fn with_shard(node: NodeId, shard: ShardId) -> Self {
        let gate = TaskGate::new();
        let runtime = TokioLocalRuntime::with_gate(Some(gate.clone()));
        let id_gen = Rc::new(ActorIdGenerator::new(node, shard));
        let runtime_handle = RuntimeHandle::new(runtime.clone(), Rc::clone(&id_gen));
        let isolate_boundary: Rc<dyn PollBoundary> =
            Rc::new(StdPanicBoundary::new(PanicPolicy::Isolate));
        let propagate_boundary: Rc<dyn PollBoundary> =
            Rc::new(StdPanicBoundary::new(PanicPolicy::Propagate));
        Self {
            inner: Rc::new(SystemInner {
                node,
                shard,
                id_gen,
                gate,
                runtime,
                runtime_handle,
                isolate_boundary,
                propagate_boundary,
                actors: Rc::new(RefCell::new(TrackedActorTable::new())),
                entity_inspectors: Rc::new(RefCell::new(BTreeMap::new())),
                shutdown_hooks: RefCell::new(Vec::new()),
                region_observers: RefCell::new(Vec::new()),
                dead_letter: RefCell::new(None),
                cached_dead_letter_send: RefCell::new(None),
                cached_dead_letter_local: RefCell::new(None),
                dead_letter_count: Arc::new(AtomicU64::new(0)),
                spawned_actors: Cell::new(0),
                receptionist: LocalReceptionist::new(),
                event_bus: LocalEventBus::new(),
                services: ShardServices::new(),
                persistent_terms: RefCell::new(BTreeMap::new()),
                async_cleanups: RefCell::new(Vec::new()),
            }),
        }
    }

    /// Returns this shard's zero-atomic [`LocalEventBus`] for intra-shard topic pub/sub.
    #[inline]
    pub fn event_bus(&self) -> &LocalEventBus {
        &self.inner.event_bus
    }

    /// Registers a shard-local (`!Send` allowed) service of type `T` on this shard,
    /// accessible from any actor on this shard via `ctx.service::<T>()`.
    pub fn provide_service<T: 'static>(&self, service: T) -> Rc<T> {
        self.inner.services.provide(service)
    }

    /// Registers a pre-wrapped `Rc<T>` service on this shard.
    pub fn provide_service_rc<T: 'static>(&self, service: Rc<T>) {
        self.inner.services.provide_rc(service);
    }

    /// Looks up a previously registered shard-local service of type `T`.
    #[inline]
    #[must_use]
    pub fn service<T: 'static>(&self) -> Option<Rc<T>> {
        self.inner.services.get::<T>()
    }

    /// Returns a handle to this shard's [`ShardServices`] registry.
    #[inline]
    pub fn services(&self) -> &ShardServices {
        &self.inner.services
    }

    /// Opens (or reuses the already-registered) per-shard [`LocalWalBundle`] under
    /// `base_dir/shard-{id}`, attaches graceful shutdown WAL flushing automatically, and
    /// registers [`LocalWalBundle`], [`TokioWal`], and [`crate::TokioSnapshotStore`]
    /// in this shard's [`ShardServices`].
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
            .join(format!("shard-{}", self.inner.shard.as_u16()));
        let bundle = LocalWalBundle::open(&shard_dir, wal_config).await?;
        self.attach_wal(bundle.wal());
        self.provide_service(bundle.wal().clone());
        self.provide_service(bundle.snapshots().clone());
        self.provide_service(bundle.clone());
        Ok(bundle)
    }

    /// Spawns a cross-shard-reachable [`PersistentActor`] backed by the [`LocalWalBundle`]
    /// registered on this shard via [`Self::ensure_local_wal`] or [`Self::provide_service`].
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
            PersistentActorAdapter::new(
                factory(),
                journal.clone(),
                snaps.clone(),
                persistence_config,
            )
        }))
    }

    /// Spawns a shard-local closure actor (`FnActor`) with [`FnContext`] access.
    pub fn spawn_fn<M, E, F>(&self, handler: F) -> LocalRef<M>
    where
        M: 'static,
        E: fmt::Display + 'static,
        F: FnMut(M, &mut FnContext<'_, M>) -> Result<(), E> + 'static,
    {
        let mut opt = Some(FnActor::new(handler));
        self.spawn_local(move || opt.take().expect("FnActor spawns once"))
    }

    /// Spawns a cross-shard-reachable closure actor (`FnActor`) returning an [`ActorRef<M>`].
    pub fn spawn_fn_shared<M, E, F>(&self, handler: F) -> ActorRef<M>
    where
        M: Send + 'static,
        E: fmt::Display + 'static,
        F: FnMut(M, &mut FnContext<'_, M>) -> Result<(), E> + 'static,
    {
        let mut opt = Some(FnActor::new(handler));
        self.spawn(move || opt.take().expect("FnActor spawns once"))
    }

    /// Spawns a shard-local `!Send` async closure actor (`AsyncFnActor`) with zero boxing.
    pub fn spawn_async_fn<M, E, F, Fut>(&self, handler: F) -> LocalRef<M>
    where
        M: 'static,
        E: fmt::Display + 'static,
        Fut: Future<Output = Result<(), E>> + 'static,
        F: FnMut(M) -> Fut + 'static,
    {
        let mut opt = Some(AsyncFnActor::new(handler));
        self.spawn_local(move || opt.take().expect("AsyncFnActor spawns once"))
    }

    /// Spawns a cross-shard-reachable `!Send` async closure actor (`AsyncFnActor`)
    /// returning an [`ActorRef<M>`].
    pub fn spawn_async_fn_shared<M, E, F, Fut>(&self, handler: F) -> ActorRef<M>
    where
        M: Send + 'static,
        E: fmt::Display + 'static,
        Fut: Future<Output = Result<(), E>> + 'static,
        F: FnMut(M) -> Fut + 'static,
    {
        let mut opt = Some(AsyncFnActor::new(handler));
        self.spawn(move || opt.take().expect("AsyncFnActor spawns once"))
    }

    /// Spawns a cross-shard-reachable [`BlockingFnActor`] offloading every message onto
    /// Tokio's blocking thread pool with panic containment.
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
    /// bounded concurrency (`config.pool_size`) over blocking closures.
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
        self.spawn_pool(config, move || {
            BlockingFnActor::from_arc(Arc::clone(&shared))
        })
        .await
    }

    /// Spawns a cross-shard-reachable [`StateMachineActor`] (`gen_statem` FSM) wrapped in [`FsmAdapter`].
    pub fn spawn_fsm<F, Fact>(
        &self,
        actor_config: ActorConfig,
        fsm_config: FsmConfig,
        mut factory: Fact,
    ) -> ActorRef<F::Msg>
    where
        F: StateMachineActor,
        F::Msg: Send,
        Fact: FnMut() -> F + 'static,
    {
        self.spawn_with(actor_config, move || {
            FsmAdapter::with_config(factory(), fsm_config)
        })
    }

    /// Spawns a shard-local [`StateMachineActor`] (`gen_statem` FSM) wrapped in [`FsmAdapter`].
    pub fn spawn_fsm_local<F, Fact>(
        &self,
        actor_config: ActorConfig,
        fsm_config: FsmConfig,
        mut factory: Fact,
    ) -> LocalRef<F::Msg>
    where
        F: StateMachineActor,
        Fact: FnMut() -> F + 'static,
    {
        self.spawn_local_with(actor_config, move || {
            FsmAdapter::with_config(factory(), fsm_config)
        })
    }

    /// Spawns a cross-shard-reachable [`PersistentActor`] backed by any `!Send`
    /// [`EventJournal`] and [`SnapshotStore`].
    pub fn spawn_persistent<P, J, S, F>(
        &self,
        actor_config: ActorConfig,
        persistence_config: PersistenceConfig,
        journal: J,
        snapshots: S,
        mut factory: F,
    ) -> ActorRef<P::Command>
    where
        P: PersistentActor,
        P::Command: Send,
        J: EventJournal<P::Event> + Clone + 'static,
        S: SnapshotStore<P::State> + Clone + 'static,
        F: FnMut() -> P + 'static,
    {
        self.spawn_with(actor_config, move || {
            PersistentActorAdapter::new(
                factory(),
                journal.clone(),
                snapshots.clone(),
                persistence_config,
            )
        })
    }

    /// Spawns a cross-shard-reachable [`DurableStateActor`] backed by any `!Send` [`StateStore`].
    pub fn spawn_durable_state<D, S, F>(
        &self,
        actor_config: ActorConfig,
        state_config: DurableStateConfig,
        store: S,
        mut factory: F,
    ) -> ActorRef<D::Msg>
    where
        D: DurableStateActor,
        D::Msg: Send,
        S: StateStore<D::Id, D::State> + Clone,
        F: FnMut() -> D + 'static,
    {
        self.spawn_with(actor_config, move || {
            DurableStateAdapter::new(factory(), store.clone(), state_config)
        })
    }

    /// Returns a point-in-time [`SystemMetrics`] snapshot for this shard's actor system.
    #[inline]
    pub fn metrics(&self) -> SystemMetrics {
        SystemMetrics {
            spawned_actors: self.inner.spawned_actors.get(),
            active_actors: self.inner.actors.borrow().active,
            dead_letters: self.inner.dead_letter_count.load(Ordering::Relaxed),
        }
    }

    /// Registers a non-blocking region observer callback queried during [`Self::observer_snapshot`].
    pub fn register_region_observer(
        &self,
        observer: impl Fn(usize) -> Option<RegionObserverSnapshot> + 'static,
    ) {
        self.inner
            .region_observers
            .borrow_mut()
            .push(Box::new(observer));
    }

    pub(crate) fn register_entity_inspector(
        &self,
        actor_id: ActorId,
        inspect_fn: impl Fn(ReplyTo<ActorSysStatus>) -> bool + 'static,
    ) {
        self.inner
            .entity_inspectors
            .borrow_mut()
            .insert(actor_id, Box::new(inspect_fn));
    }

    pub(crate) fn unregister_entity_inspector(&self, actor_id: ActorId) {
        self.inner.entity_inspectors.borrow_mut().remove(&actor_id);
    }

    pub(crate) fn request_inspect_actor(
        &self,
        actor_id: ActorId,
        reply: ReplyTo<ActorSysStatus>,
    ) -> bool {
        {
            let actors = self.inner.actors.borrow();
            if let Some(entry) = actors.get_by_id(actor_id) {
                return entry.ops.inspect(reply);
            }
        }
        let entities = self.inner.entity_inspectors.borrow();
        entities
            .get(&actor_id)
            .is_some_and(|inspect_fn| inspect_fn(reply))
    }

    /// Sends an out-of-band Erlang `sys:get_status` inspection probe to the live actor
    /// identified by `actor_id` on this shard.
    pub async fn inspect_actor(&self, actor_id: ActorId) -> Result<ActorSysStatus, AskError> {
        let (reply, rx) = ReplyTo::channel();
        if !self.request_inspect_actor(actor_id, reply) {
            return Err(AskError::Closed);
        }
        rx.await
    }

    /// Captures a non-blocking Erlang `:observer`-style snapshot of this shard's live root actors,
    /// top `top_entries` hottest mailboxes, and registered shard regions.
    pub fn observer_snapshot(&self, top_entries: usize) -> ShardObserverSnapshot {
        let limit = top_entries.min(MAX_OBSERVER_TOP_ENTRIES);
        let mut total_queued_messages = 0usize;
        let mut total_enqueued = 0u64;
        let mut total_dropped = 0u64;
        let mut top_mailboxes = Vec::new();
        let active_actors = {
            let actors = self.inner.actors.borrow();
            top_mailboxes.reserve(actors.active);
            for entry in actors.iter() {
                let mb = entry.ops.metrics();
                total_queued_messages = total_queued_messages.saturating_add(mb.user_len);
                total_enqueued = total_enqueued.saturating_add(mb.enqueued_total);
                total_dropped = total_dropped.saturating_add(mb.dropped_total);
                top_mailboxes.push(ActorMailboxEntry {
                    actor_id: entry.id,
                    type_name: entry.type_name,
                    mailbox: mb,
                });
            }
            actors.active
        };
        top_mailboxes.sort_by_key(|a| core::cmp::Reverse(a.hotness_key()));
        top_mailboxes.truncate(limit);

        let mut regions = Vec::new();
        {
            let mut obs = self.inner.region_observers.borrow_mut();
            obs.retain(|f| match f(limit) {
                Some(snap) => {
                    regions.push(snap);
                    true
                }
                None => false,
            });
        }

        ShardObserverSnapshot {
            node: self.inner.node,
            shard: self.inner.shard,
            spawned_actors: self.inner.spawned_actors.get(),
            active_actors,
            dead_letters: self.inner.dead_letter_count.load(Ordering::Relaxed),
            total_queued_messages,
            total_enqueued,
            total_dropped,
            top_mailboxes,
            regions,
        }
    }

    /// Returns this shard's zero-atomic [`LocalReceptionist`] for intra-shard discovery.
    #[inline]
    pub fn receptionist(&self) -> &LocalReceptionist {
        &self.inner.receptionist
    }

    /// Registers an async cleanup hook invoked after all actors on this shard have stopped
    /// during [`Self::shutdown`], [`Self::shutdown_timeout`], or [`Self::kill_all`].
    pub fn register_async_cleanup<F, Fut>(&self, hook: F)
    where
        F: FnOnce() -> Fut + 'static,
        Fut: Future<Output = ()> + 'static,
    {
        self.inner
            .async_cleanups
            .borrow_mut()
            .push(Box::new(move || Box::pin(hook())));
    }

    /// Registers a shard-local [`TokioWal`] to be flushed and closed cleanly
    /// after all actors on this shard stop during shutdown.
    pub fn attach_wal(&self, wal: &TokioWal) {
        let wal = wal.clone();
        self.register_async_cleanup(move || async move {
            let _ = wal.close().await;
        });
    }

    async fn run_async_cleanups(&self) {
        let hooks = core::mem::take(&mut *self.inner.async_cleanups.borrow_mut());
        for hook in hooks.into_iter().rev() {
            hook().await;
        }
        self.inner.persistent_terms.borrow_mut().clear();
        self.inner.entity_inspectors.borrow_mut().clear();
        self.inner.region_observers.borrow_mut().clear();
    }

    pub(crate) fn install_persistent_term<T: 'static>(
        &self,
        id: u64,
        value: Arc<T>,
        generation: u64,
    ) {
        let slot: Rc<RefCell<LocalTermSlot<T>>> =
            Rc::new(RefCell::new(LocalTermSlot::new(value, generation)));
        self.inner
            .persistent_terms
            .borrow_mut()
            .insert(id, Box::new(slot));
    }

    pub(crate) fn update_persistent_term<T: 'static>(
        &self,
        id: u64,
        value: Arc<T>,
        generation: u64,
    ) {
        if let Some(boxed) = self.inner.persistent_terms.borrow().get(&id)
            && let Some(slot) = boxed.downcast_ref::<Rc<RefCell<LocalTermSlot<T>>>>()
        {
            slot.borrow_mut().update_if_newer(value, generation);
        }
    }

    pub(crate) fn get_persistent_term<T: 'static>(&self, id: u64) -> Option<LocalTermReader<T>> {
        let guard = self.inner.persistent_terms.borrow();
        let boxed = guard.get(&id)?;
        let slot = boxed.downcast_ref::<Rc<RefCell<LocalTermSlot<T>>>>()?;
        Some(LocalTermReader::from_slot(Rc::clone(slot)))
    }

    pub(crate) fn remove_persistent_term(&self, id: u64) {
        self.inner.persistent_terms.borrow_mut().remove(&id);
    }

    /// Returns this system's [`NodeId`].
    #[inline]
    pub fn node(&self) -> NodeId {
        self.inner.node
    }

    /// Returns this system's [`ShardId`].
    #[inline]
    pub fn shard(&self) -> ShardId {
        self.inner.shard
    }

    /// Returns the underlying [`TokioLocalRuntime`] bound to this system's [`TaskGate`].
    #[inline]
    pub fn runtime(&self) -> &TokioLocalRuntime {
        &self.inner.runtime
    }

    /// Allocates a fresh shard-unique [`ActorId`].
    #[inline]
    pub fn next_actor_id(&self) -> ActorId {
        self.inner.id_gen.next_id()
    }

    #[inline]
    pub(crate) fn runtime_handle(&self) -> RuntimeHandle {
        self.inner.runtime_handle.clone()
    }

    #[inline]
    pub(crate) fn dyn_boundary(&self, policy: PanicPolicy) -> Rc<dyn PollBoundary> {
        match policy {
            PanicPolicy::Isolate => Rc::clone(&self.inner.isolate_boundary),
            PanicPolicy::Propagate => Rc::clone(&self.inner.propagate_boundary),
        }
    }

    /// Installs a shard-wide dead-letter observability hook attached to all actors
    /// spawned subsequently on this system.
    pub fn set_dead_letter_hook(&self, hook: SendDeadLetterHook) {
        *self.inner.dead_letter.borrow_mut() = Some(hook);
        *self.inner.cached_dead_letter_send.borrow_mut() = None;
        *self.inner.cached_dead_letter_local.borrow_mut() = None;
    }

    fn current_dead_letter_send(&self) -> Option<SendDeadLetterHook> {
        let mut cache = self.inner.cached_dead_letter_send.borrow_mut();
        if let Some(hook) = cache.as_ref() {
            return Some(Arc::clone(hook));
        }
        let counter = Arc::clone(&self.inner.dead_letter_count);
        let user_hook = self.inner.dead_letter.borrow().clone();
        let hook: SendDeadLetterHook = Arc::new(move |ev| {
            counter.fetch_add(1, Ordering::Relaxed);
            if let Some(h) = &user_hook {
                h(ev);
            }
        });
        *cache = Some(Arc::clone(&hook));
        Some(hook)
    }

    pub(crate) fn current_dead_letter_local(&self) -> Option<DeadLetterHook> {
        let mut cache = self.inner.cached_dead_letter_local.borrow_mut();
        if let Some(hook) = cache.as_ref() {
            return Some(Rc::clone(hook));
        }
        let counter = Arc::clone(&self.inner.dead_letter_count);
        let user_hook = self.inner.dead_letter.borrow().clone();
        let hook: DeadLetterHook = Rc::new(move |ev| {
            counter.fetch_add(1, Ordering::Relaxed);
            if let Some(h) = &user_hook {
                h(ev);
            }
        });
        *cache = Some(Rc::clone(&hook));
        Some(hook)
    }

    #[inline]
    fn record_actor_spawn(&self, tracked: TrackedActor) -> usize {
        self.inner
            .spawned_actors
            .set(self.inner.spawned_actors.get().saturating_add(1));
        self.inner.actors.borrow_mut().insert(tracked)
    }

    /// Creates a [`SupervisorBuilder`] sharing this system's monotonic [`ActorIdGenerator`].
    pub fn supervisor_builder(&self, config: SupervisorConfig) -> SupervisorBuilder {
        SupervisorBuilder::new(config, Rc::clone(&self.inner.id_gen))
    }

    /// Builds and spawns a [`SupervisorBuilder`] onto this system (tracked by [`TaskGate`]),
    /// returning a [`LocalRef<SupervisorMsg>`] for inspection or graceful shutdown.
    pub fn spawn_supervisor(
        &self,
        builder: SupervisorBuilder,
        panic_policy: PanicPolicy,
    ) -> LocalRef<SupervisorMsg> {
        let runtime = self.inner.runtime.clone();
        let boundary = StdPanicBoundary::new(panic_policy);
        let sup_actor = builder.build(runtime, boundary);
        let mut opt = Some(sup_actor);
        let cfg = ActorConfig::default().with_panic_policy(panic_policy);
        self.spawn_local_with(cfg, move || {
            opt.take().expect("root supervisor starts once")
        })
    }

    /// Wraps a spawned supervisor [`LocalRef<SupervisorMsg>`] in a [`SupervisorHandle`]
    /// for ergonomic dynamic child management.
    pub fn supervisor_handle(&self, addr: LocalRef<SupervisorMsg>) -> SupervisorHandle {
        SupervisorHandle::new(addr, Rc::clone(&self.inner.id_gen))
    }

    /// Spawns an initially-empty dynamic supervisor returning a [`SupervisorHandle`].
    pub fn spawn_dynamic_supervisor(
        &self,
        config: SupervisorConfig,
        panic_policy: PanicPolicy,
    ) -> SupervisorHandle {
        let builder = self.supervisor_builder(config);
        let addr = self.spawn_supervisor(builder, panic_policy);
        self.supervisor_handle(addr)
    }

    /// Registers custom graceful-stop and force-kill callbacks invoked during shutdown.
    pub fn register_shutdown_hooks(
        &self,
        stop_fn: impl Fn() + 'static,
        kill_fn: impl Fn() + 'static,
    ) {
        self.inner
            .shutdown_hooks
            .borrow_mut()
            .push(SystemActorHandle {
                stop_fn: Box::new(stop_fn),
                kill_fn: Box::new(kill_fn),
            });
    }

    /// Spawns a zero-atomic, intra-core actor (`!Send` state & `!Send` messages allowed)
    /// using default [`ActorConfig`].
    pub fn spawn_local<A, F>(&self, factory: F) -> LocalRef<A::Msg>
    where
        A: Actor,
        F: FnMut() -> A + 'static,
    {
        self.spawn_local_with(ActorConfig::default(), factory)
    }

    /// Spawns a zero-atomic, intra-core actor with custom [`ActorConfig`].
    pub fn spawn_local_with<A, F>(&self, config: ActorConfig, factory: F) -> LocalRef<A::Msg>
    where
        A: Actor,
        F: FnMut() -> A + 'static,
    {
        let actor_id = self.inner.id_gen.next_id();
        let (tx, rx) = local_mailbox_with_dead_letters(
            actor_id,
            config.mailbox,
            self.current_dead_letter_local(),
        );
        self.spawn_local_from_mailbox(actor_id, tx, rx, config, factory)
    }

    /// Spawns a zero-atomic, intra-core actor backed by a prioritized user mailbox
    /// (`High` > `Normal` > `Low` dequeue order).
    pub fn spawn_local_priority<A, F, P>(
        &self,
        config: ActorConfig,
        classifier: P,
        factory: F,
    ) -> LocalRef<A::Msg>
    where
        A: Actor,
        F: FnMut() -> A + 'static,
        P: Fn(&A::Msg) -> MessagePriority + 'static,
    {
        let actor_id = self.inner.id_gen.next_id();
        let (tx, rx) = local_priority_mailbox(
            actor_id,
            config.mailbox,
            self.current_dead_letter_local(),
            classifier,
        );
        self.spawn_local_from_mailbox(actor_id, tx, rx, config, factory)
    }

    pub(crate) fn spawn_local_from_mailbox<A, F>(
        &self,
        actor_id: ActorId,
        tx: LocalMailboxTx<A::Msg>,
        rx: LocalMailboxRx<A::Msg>,
        config: ActorConfig,
        factory: F,
    ) -> LocalRef<A::Msg>
    where
        A: Actor,
        F: FnMut() -> A + 'static,
    {
        let tracked = TrackedMailboxHandle::Local(tx.tracked_handle());
        let addr = LocalRef::new(tx);

        let slot = self.record_actor_spawn(TrackedActor {
            id: actor_id,
            type_name: core::any::type_name::<A>(),
            ops: tracked,
        });
        let actors_table = Rc::clone(&self.inner.actors);
        let runtime = self.inner.runtime.clone();
        let runtime_handle = self.inner.runtime_handle.clone();
        let boundary = StdPanicBoundary::new(config.panic_policy);
        let dyn_boundary = self.dyn_boundary(config.panic_policy);
        let self_local = Some(addr.clone());

        let services = self.inner.services.clone();
        let exit_guard = ActorExitGuard {
            table: actors_table,
            slot,
            actor_id,
            on_exit: None,
            reason: None,
        };
        let Some(gate_guard) = runtime.try_acquire_gate_guard() else {
            return addr;
        };
        tokio::task::spawn_local(run_actor_with_guard(
            actor_id,
            factory,
            rx,
            None,
            self_local,
            config,
            runtime,
            boundary,
            runtime_handle,
            dyn_boundary,
            RunnerHooks {
                on_passivate: None,
                on_exit: None,
                id_gen: None,
                services: Some(services),
            },
            (exit_guard, gate_guard),
            |_, _| {},
        ));

        addr
    }

    /// Spawns a cross-shard-reachable actor backed by [`actor_core::SharedMailboxTx`]
    /// returning a `Send + Sync + Clone` [`ActorRef<A::Msg>`].
    pub fn spawn<A, F>(&self, factory: F) -> ActorRef<A::Msg>
    where
        A: Actor,
        A::Msg: Send,
        F: FnMut() -> A + 'static,
    {
        self.spawn_with(ActorConfig::default(), factory)
    }

    /// Spawns a cross-shard-reachable actor with custom [`ActorConfig`].
    pub fn spawn_with<A, F>(&self, config: ActorConfig, factory: F) -> ActorRef<A::Msg>
    where
        A: Actor,
        A::Msg: Send,
        F: FnMut() -> A + 'static,
    {
        self.spawn_with_hooks(config, RunnerHooks::default(), factory)
    }

    /// Spawns a cross-shard-reachable actor backed by a prioritized user mailbox
    /// (`High` > `Normal` > `Low` dequeue order).
    pub fn spawn_priority<A, F, P>(
        &self,
        config: ActorConfig,
        classifier: P,
        factory: F,
    ) -> ActorRef<A::Msg>
    where
        A: Actor,
        A::Msg: Send,
        F: FnMut() -> A + 'static,
        P: Fn(&A::Msg) -> MessagePriority + Send + Sync + 'static,
    {
        let actor_id = self.inner.id_gen.next_id();
        let (tx, rx) = shared_priority_mailbox(
            actor_id,
            config.mailbox,
            self.current_dead_letter_send(),
            classifier,
        );
        self.spawn_shared_from_mailbox(actor_id, tx, rx, config, RunnerHooks::default(), factory)
    }

    pub(crate) fn spawn_with_hooks<A, F>(
        &self,
        config: ActorConfig,
        hooks: RunnerHooks,
        factory: F,
    ) -> ActorRef<A::Msg>
    where
        A: Actor,
        A::Msg: Send,
        F: FnMut() -> A + 'static,
    {
        let actor_id = self.inner.id_gen.next_id();
        let (tx, rx) = shared_mailbox_with_dead_letters(
            actor_id,
            config.mailbox,
            self.current_dead_letter_send(),
        );
        self.spawn_shared_from_mailbox(actor_id, tx, rx, config, hooks, factory)
    }

    pub(crate) fn spawn_shared_from_mailbox<A, F>(
        &self,
        actor_id: ActorId,
        tx: SharedMailboxTx<A::Msg>,
        rx: SharedMailboxRx<A::Msg>,
        config: ActorConfig,
        mut hooks: RunnerHooks,
        factory: F,
    ) -> ActorRef<A::Msg>
    where
        A: Actor,
        A::Msg: Send,
        F: FnMut() -> A + 'static,
    {
        let tracked = TrackedMailboxHandle::Shared(tx.tracked_handle());
        let addr = ActorRef::new(tx);

        let slot = self.record_actor_spawn(TrackedActor {
            id: actor_id,
            type_name: core::any::type_name::<A>(),
            ops: tracked,
        });
        let actors_table = Rc::clone(&self.inner.actors);
        let prev_exit = hooks.on_exit.take();
        if hooks.services.is_none() {
            hooks.services = Some(self.inner.services.clone());
        }

        let runtime = self.inner.runtime.clone();
        let runtime_handle = match hooks.id_gen.take() {
            Some(id_gen) if !Rc::ptr_eq(&id_gen, &self.inner.id_gen) => {
                RuntimeHandle::new(runtime.clone(), id_gen)
            }
            _ => self.inner.runtime_handle.clone(),
        };
        let boundary = StdPanicBoundary::new(config.panic_policy);
        let dyn_boundary = self.dyn_boundary(config.panic_policy);
        let exit_guard = ActorExitGuard {
            table: actors_table,
            slot,
            actor_id,
            on_exit: prev_exit,
            reason: None,
        };

        let Some(gate_guard) = runtime.try_acquire_gate_guard() else {
            return addr;
        };
        tokio::task::spawn_local(run_actor_with_guard(
            actor_id,
            factory,
            rx,
            None,
            None,
            config,
            runtime,
            boundary,
            runtime_handle,
            dyn_boundary,
            hooks,
            (exit_guard, gate_guard),
            |(exit_guard, gate_guard), reason| {
                exit_guard.finish(reason);
                drop(gate_guard);
            },
        ));

        addr
    }

    /// Creates a single-shard [`LocalShardRegion`] tracked by this system's [`TaskGate`]
    /// and panic isolation boundary.
    pub fn local_shard_region<Id, A, F>(
        &self,
        config: EntityConfig,
        panic_policy: PanicPolicy,
        factory: F,
    ) -> LocalShardRegion<Id, A, F, TokioLocalRuntime, StdPanicBoundary>
    where
        Id: Ord + Clone + 'static,
        A: Actor,
        F: Fn(&Id) -> A + 'static,
    {
        LocalShardRegion::with_services(
            self.inner.node,
            self.inner.shard,
            config,
            factory,
            self.inner.runtime.clone(),
            StdPanicBoundary::new(panic_policy),
            self.inner.services.clone(),
        )
    }

    /// Gracefully drains and stops all actors spawned on this system and waits
    /// for [`TaskGate`] to close completely, then runs registered async cleanups.
    pub async fn shutdown(&self) {
        let tracked = self.inner.actors.borrow_mut().take_all();
        let hooks = core::mem::take(&mut *self.inner.shutdown_hooks.borrow_mut());
        for handle in &tracked {
            handle.ops.drain_and_stop();
        }
        for handle in &hooks {
            (handle.stop_fn)();
        }
        self.inner.gate.close().await;
        self.run_async_cleanups().await;
    }

    /// Attempts graceful shutdown up to `grace_period`, then escalates to
    /// [`actor_core::SystemSignal::Kill`] if actors remain stuck, completes
    /// [`TaskGate`] closure, and runs registered async cleanups.
    pub async fn shutdown_timeout(&self, grace_period: Duration) {
        let tracked = self.inner.actors.borrow_mut().take_all();
        let hooks = core::mem::take(&mut *self.inner.shutdown_hooks.borrow_mut());
        for handle in &tracked {
            handle.ops.drain_and_stop();
        }
        for handle in &hooks {
            (handle.stop_fn)();
        }

        if tokio_timeout(grace_period, self.inner.gate.close())
            .await
            .is_err()
        {
            for handle in &tracked {
                handle.ops.kill();
            }
            for handle in &hooks {
                (handle.kill_fn)();
            }
            self.inner.gate.close().await;
        }
        self.run_async_cleanups().await;
    }

    /// Sends [`actor_core::SystemSignal::Kill`] to every tracked actor immediately,
    /// waits for their tasks to exit, and runs registered async cleanups.
    pub async fn kill_all(&self) {
        let tracked = self.inner.actors.borrow_mut().take_all();
        let hooks = core::mem::take(&mut *self.inner.shutdown_hooks.borrow_mut());
        for handle in &tracked {
            handle.ops.kill();
        }
        for handle in &hooks {
            (handle.kill_fn)();
        }
        self.inner.gate.close().await;
        self.run_async_cleanups().await;
    }

    /// Spawns a cross-shard actor with an exit callback returning its final [`ExitReason`].
    pub fn spawn_observed<A, F>(
        &self,
        config: ActorConfig,
        on_exit: impl FnOnce(ExitReason) + 'static,
        factory: F,
    ) -> ActorRef<A::Msg>
    where
        A: Actor,
        A::Msg: Send,
        F: FnMut() -> A + 'static,
    {
        self.spawn_with_hooks(
            config,
            RunnerHooks {
                on_passivate: None,
                on_exit: Some(Box::new(on_exit)),
                id_gen: Some(Rc::clone(&self.inner.id_gen)),
                services: Some(self.inner.services.clone()),
            },
            factory,
        )
    }
}
