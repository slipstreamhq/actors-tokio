//! Multi-shard per-entity actor routing (`ShardRegion<Id, M>`) with pluggable
//! [`ShardTransport`], lazy per-entity activation, race-free passivation, and
//! zero head-of-line blocking end-to-end backpressure across Tokio `LocalSet` shards.

use core::{fmt, future::Future, time::Duration};
use std::{
    cell::RefCell,
    collections::{BTreeMap, VecDeque},
    convert::Infallible,
    rc::Rc,
    sync::Arc,
};

use actor_core::{
    Actor, ActorConfig, ActorContext, ActorRuntime, AskError, EntityConfig, EntityLifecycleState,
    EntityObserverEntry, ExitReason, HashPartitioner, MAX_OBSERVER_TOP_ENTRIES, MailboxConfig,
    MailboxMetrics, PanicPolicy, Partitioner, RegionObserverSnapshot, RegionTarget, ReplyChannel,
    ReplyFuture, ReplyTo, RunnerHooks, SendError, ShardError, ShardId, SignalSender,
    StdPanicBoundary, TimedRegionTarget, TraceContext, TrySendError, run_actor, shared_mailbox,
};

use crate::{
    actor_ref::ActorRef,
    runtime::{TokioLocalRuntime, tokio_timeout},
    system::LocalActorSystem,
};

#[cfg(feature = "cluster")]
pub(crate) type EntityWatchReply<M> =
    ReplyFuture<Result<(ActorRef<M>, actor_core::WatcherId), ExitReason>>;

/// Pluggable shard-to-shard routing transport for [`ShardRegion`].
///
/// Ships [`DirectShardTransport`] for in-process cross-core routing with zero
/// head-of-line blocking, while custom implementations can plug in remote transports.
pub trait ShardTransport<Id, M>: Clone + Send + Sync + 'static {
    /// Total number of shards reachable through this transport.
    fn num_shards(&self) -> usize;

    /// Asynchronously delivers `msg` to `entity_id` on `shard` with end-to-end backpressure.
    fn send_to_shard(
        &self,
        shard: ShardId,
        entity_id: Id,
        msg: M,
    ) -> impl Future<Output = Result<(), ShardError<M>>> + Send;

    /// Non-blockingly attempts to deliver `msg` to `entity_id` on `shard`.
    fn try_send_to_shard(
        &self,
        shard: ShardId,
        entity_id: Id,
        msg: M,
    ) -> impl Future<Output = Result<(), ShardError<M>>> + Send;

    /// Resolves (and lazily activates) a direct [`ActorRef<M>`] for `entity_id` on `shard`.
    fn resolve_entity(
        &self,
        shard: ShardId,
        entity_id: Id,
    ) -> impl Future<Output = Result<ActorRef<M>, ShardError<()>>> + Send;

    /// Requests idle passivation for `entity_id` on `shard`.
    fn passivate_entity(&self, shard: ShardId, entity_id: Id) -> Result<(), ShardError<()>>;

    /// Queries how many entities are currently tracked on `shard`.
    fn shard_entity_count(
        &self,
        shard: ShardId,
    ) -> impl Future<Output = Result<usize, AskError>> + Send;

    /// Gracefully shuts down all entities on `shard`.
    fn shutdown_shard(&self, shard: ShardId) -> impl Future<Output = ()> + Send;
}

enum DeliverOutcome<M> {
    Delivered,
    RetryDirect { addr: ActorRef<M>, msg: M },
    WaitPassivation { ready: ReplyFuture<()>, msg: M },
    RetryCoordinator(M),
    Closed(M),
}

enum ShardCommand<Id, M> {
    Deliver {
        id: Id,
        msg: M,
        reply: ReplyTo<DeliverOutcome<M>>,
    },
    TryDeliver {
        id: Id,
        msg: M,
        reply: ReplyTo<Result<(), ShardError<M>>>,
    },
    Resolve {
        id: Id,
        reply: ReplyTo<Result<ActorRef<M>, ShardError<()>>>,
    },
    Passivate {
        id: Id,
    },
    #[cfg(feature = "cluster")]
    Watch {
        id: Id,
        callback: actor_core::SharedWatchCallback,
        reply: ReplyTo<Result<(ActorRef<M>, actor_core::WatcherId), ExitReason>>,
    },
    EntityCount {
        reply: ReplyTo<usize>,
    },
    Shutdown {
        reply: ReplyTo<()>,
    },
}

enum EntitySlot<M> {
    Active {
        addr: ActorRef<M>,
        last_access: u64,
    },
    Passivating {
        pending: VecDeque<(M, Option<TraceContext>)>,
        waiters: Vec<ReplyTo<()>>,
    },
}

struct ShardHostState<Id, A, F>
where
    A: Actor,
{
    system: LocalActorSystem,
    config: EntityConfig,
    panic_policy: PanicPolicy,
    factory: F,
    entities: BTreeMap<Id, EntitySlot<A::Msg>>,
    lru_clock: u64,
    lru_order: BTreeMap<u64, Id>,
    closing: bool,
    shutdown_waiters: Vec<ReplyTo<()>>,
}

impl<Id, A, F> ShardHostState<Id, A, F>
where
    Id: Ord + Clone + Send + 'static,
    A: Actor,
    A::Msg: Send,
    F: Fn(&Id) -> A + 'static,
{
    fn next_lru_tick(&mut self) -> u64 {
        self.lru_clock = self.lru_clock.wrapping_add(1).max(1);
        self.lru_clock
    }

    fn touch_active(&mut self, id: &Id) {
        if let Some(EntitySlot::Active { last_access, .. }) = self.entities.get_mut(id) {
            let old = *last_access;
            self.lru_order.remove(&old);
            self.lru_clock = self.lru_clock.wrapping_add(1).max(1);
            let tick = self.lru_clock;
            *last_access = tick;
            self.lru_order.insert(tick, id.clone());
        }
    }

    fn collect_lru_evictions(&mut self, protect: &Id) -> Vec<ActorRef<A::Msg>> {
        let Some(cap) = self.config.effective_max_entities() else {
            return Vec::new();
        };
        let mut victims = Vec::new();
        while self.lru_order.len() > cap {
            let victim_pair = self
                .lru_order
                .iter()
                .find(|(_, candidate)| *candidate != protect)
                .map(|(&tick, id)| (tick, id.clone()));
            let Some((tick, victim_id)) = victim_pair else {
                break;
            };
            self.lru_order.remove(&tick);
            if let Some(slot @ EntitySlot::Active { .. }) = self.entities.get_mut(&victim_id) {
                let prev = core::mem::replace(
                    slot,
                    EntitySlot::Passivating {
                        pending: VecDeque::new(),
                        waiters: Vec::new(),
                    },
                );
                if let EntitySlot::Active { addr, .. } = prev {
                    victims.push(addr);
                }
            }
        }
        victims
    }

    fn notify_shutdown_if_empty(&mut self) -> Vec<ReplyTo<()>> {
        if self.closing && self.entities.is_empty() {
            core::mem::take(&mut self.shutdown_waiters)
        } else {
            Vec::new()
        }
    }
}

type SharedHostState<Id, A, F> = Rc<RefCell<ShardHostState<Id, A, F>>>;

fn spawn_shared_entity_locked<Id, A, F>(
    host_rc: &SharedHostState<Id, A, F>,
    state: &mut ShardHostState<Id, A, F>,
    entity_id: Id,
    mut prefill: VecDeque<(A::Msg, Option<TraceContext>)>,
) -> (ActorRef<A::Msg>, Vec<ActorRef<A::Msg>>)
where
    Id: Ord + Clone + Send + 'static,
    A: Actor,
    A::Msg: Send,
    F: Fn(&Id) -> A + 'static,
{
    let actor_id = state.system.next_actor_id();
    let (tx, rx) = shared_mailbox::<A::Msg>(actor_id, state.config.mailbox);
    let addr = ActorRef::new(tx.clone());

    let inspect_ref = addr.clone();
    state
        .system
        .register_entity_inspector(actor_id, move |reply| inspect_ref.request_sys_status(reply));

    while let Some((msg, trace)) = prefill.pop_front() {
        let _ = addr.try_tell_traced(msg, trace);
    }

    let tick = state.next_lru_tick();
    state.lru_order.insert(tick, entity_id.clone());
    state.entities.insert(
        entity_id.clone(),
        EntitySlot::Active {
            addr: addr.clone(),
            last_access: tick,
        },
    );
    let victims = state.collect_lru_evictions(&entity_id);

    let actor_config = ActorConfig {
        mailbox: state.config.mailbox,
        supervision: state.config.supervision,
        panic_policy: state.panic_policy,
        idle_timeout: state.config.idle_passivation,
    };

    let runtime: TokioLocalRuntime = state.system.runtime().clone();
    let boundary = StdPanicBoundary::new(state.panic_policy);

    let signal_tx: SignalSender = Rc::new(move |sig| {
        let _ = tx.send_system(sig);
    });

    let host_for_factory = Rc::clone(host_rc);
    let id_for_factory = entity_id.clone();
    let factory = move || {
        let state_ref = host_for_factory.borrow();
        (state_ref.factory)(&id_for_factory)
    };

    let host_for_passivate = Rc::clone(host_rc);
    let id_for_passivate = entity_id.clone();
    let on_passivate: Rc<dyn Fn()> = Rc::new(move || {
        passivate_entity_local(&host_for_passivate, &id_for_passivate);
    });

    let host_for_exit = Rc::clone(host_rc);
    let id_for_exit = entity_id;
    let system_for_exit = state.system.clone();
    let on_exit = Box::new(move |_reason: ExitReason| {
        system_for_exit.unregister_entity_inspector(actor_id);
        let (waiters, shutdown_waiters, dropped_pending, lru_victims) = {
            let mut state = host_for_exit.borrow_mut();
            let prev = state.entities.remove(&id_for_exit);
            match prev {
                Some(EntitySlot::Passivating { pending, waiters })
                    if !state.closing && !pending.is_empty() =>
                {
                    let (_, victims) = spawn_shared_entity_locked(
                        &host_for_exit,
                        &mut state,
                        id_for_exit.clone(),
                        pending,
                    );
                    (waiters, Vec::new(), VecDeque::new(), victims)
                }
                Some(EntitySlot::Passivating { pending, waiters }) => {
                    let sw = state.notify_shutdown_if_empty();
                    (waiters, sw, pending, Vec::new())
                }
                Some(EntitySlot::Active { last_access, .. }) => {
                    state.lru_order.remove(&last_access);
                    let sw = state.notify_shutdown_if_empty();
                    (Vec::new(), sw, VecDeque::new(), Vec::new())
                }
                None => {
                    let sw = state.notify_shutdown_if_empty();
                    (Vec::new(), sw, VecDeque::new(), Vec::new())
                }
            }
        };

        drop(dropped_pending);
        for victim in lru_victims {
            let _ = victim.passivate();
        }
        for waiter in waiters {
            let _ = waiter.send(());
        }
        for waiter in shutdown_waiters {
            let _ = waiter.send(());
        }
    });

    let hooks = RunnerHooks {
        on_passivate: Some(on_passivate),
        on_exit: Some(on_exit),
        id_gen: Some(state.system.id_gen()),
        services: Some(state.system.services().clone()),
    };

    let rt_spawn = runtime.clone();
    rt_spawn.spawn_local(async move {
        let _ = run_actor(
            actor_id,
            factory,
            rx,
            signal_tx,
            None,
            actor_config,
            runtime,
            boundary,
            hooks,
        )
        .await;
    });

    (addr, victims)
}

fn passivate_entity_local<Id, A, F>(host_rc: &SharedHostState<Id, A, F>, id: &Id)
where
    Id: Ord + Clone + Send + 'static,
    A: Actor,
    A::Msg: Send,
    F: Fn(&Id) -> A + 'static,
{
    let addr_to_stop = {
        let mut state = host_rc.borrow_mut();
        match state.entities.get_mut(id) {
            Some(slot @ EntitySlot::Active { .. }) => {
                let prev = core::mem::replace(
                    slot,
                    EntitySlot::Passivating {
                        pending: VecDeque::new(),
                        waiters: Vec::new(),
                    },
                );
                match prev {
                    EntitySlot::Active { addr, last_access } => {
                        state.lru_order.remove(&last_access);
                        Some(addr)
                    }
                    EntitySlot::Passivating { .. } => None,
                }
            }
            _ => None,
        }
    };
    if let Some(addr) = addr_to_stop {
        let _ = addr.passivate();
    }
}

struct ShardCoordinatorActor<Id, A, F>
where
    A: Actor,
{
    host: SharedHostState<Id, A, F>,
}

impl<Id, A, F> Actor for ShardCoordinatorActor<Id, A, F>
where
    Id: Ord + Clone + Send + 'static,
    A: Actor,
    A::Msg: Send,
    F: Fn(&Id) -> A + 'static,
{
    type Msg = ShardCommand<Id, A::Msg>;
    type Error = Infallible;

    async fn handle(
        &mut self,
        cmd: Self::Msg,
        ctx: &mut ActorContext<Self>,
    ) -> Result<(), Infallible> {
        let trace = ctx.trace_context();
        match cmd {
            ShardCommand::Deliver { id, msg, reply } => {
                enum Step<M> {
                    Reply(DeliverOutcome<M>),
                    TrySend(ActorRef<M>, M, Vec<ActorRef<M>>),
                }

                let step = {
                    let mut state = self.host.borrow_mut();
                    if state.closing {
                        Step::Reply(DeliverOutcome::Closed(msg))
                    } else {
                        let buf_cap = state.config.effective_passivating_buffer();
                        match state.entities.get_mut(&id) {
                            Some(EntitySlot::Active { addr, .. }) => {
                                let addr = addr.clone();
                                state.touch_active(&id);
                                Step::TrySend(addr, msg, Vec::new())
                            }
                            Some(EntitySlot::Passivating { pending, waiters }) => {
                                if pending.len() < buf_cap {
                                    pending.push_back((msg, trace));
                                    Step::Reply(DeliverOutcome::Delivered)
                                } else {
                                    let (tx, rx) = ReplyTo::channel();
                                    waiters.push(tx);
                                    Step::Reply(DeliverOutcome::WaitPassivation { ready: rx, msg })
                                }
                            }
                            None => {
                                let (addr, victims) = spawn_shared_entity_locked(
                                    &self.host,
                                    &mut state,
                                    id,
                                    VecDeque::new(),
                                );
                                Step::TrySend(addr, msg, victims)
                            }
                        }
                    }
                };

                let outcome = match step {
                    Step::Reply(outcome) => outcome,
                    Step::TrySend(addr, msg, victims) => {
                        for victim in victims {
                            let _ = victim.passivate();
                        }
                        match addr.try_tell_traced(msg, trace) {
                            Ok(()) => DeliverOutcome::Delivered,
                            Err(TrySendError::Full(msg)) => {
                                DeliverOutcome::RetryDirect { addr, msg }
                            }
                            Err(TrySendError::Closed(msg)) => DeliverOutcome::RetryCoordinator(msg),
                            Err(TrySendError::Unavailable) => {
                                unreachable!("local shard entity ref never returns Unavailable")
                            }
                        }
                    }
                };
                let _ = reply.send(outcome);
            }
            ShardCommand::TryDeliver { id, msg, reply } => {
                enum Step<M> {
                    Done(Result<(), ShardError<M>>),
                    TrySend(ActorRef<M>, M, Vec<ActorRef<M>>),
                }

                let step = {
                    let mut state = self.host.borrow_mut();
                    if state.closing {
                        Step::Done(Err(ShardError::Closed(msg)))
                    } else {
                        let buf_cap = state.config.effective_passivating_buffer();
                        match state.entities.get_mut(&id) {
                            Some(EntitySlot::Active { addr, .. }) => {
                                let addr = addr.clone();
                                state.touch_active(&id);
                                Step::TrySend(addr, msg, Vec::new())
                            }
                            Some(EntitySlot::Passivating { pending, .. }) => {
                                if pending.len() < buf_cap {
                                    pending.push_back((msg, trace));
                                    Step::Done(Ok(()))
                                } else {
                                    Step::Done(Err(ShardError::Full(msg)))
                                }
                            }
                            None => {
                                let (addr, victims) = spawn_shared_entity_locked(
                                    &self.host,
                                    &mut state,
                                    id,
                                    VecDeque::new(),
                                );
                                Step::TrySend(addr, msg, victims)
                            }
                        }
                    }
                };

                let res = match step {
                    Step::Done(res) => res,
                    Step::TrySend(addr, msg, victims) => {
                        for victim in victims {
                            let _ = victim.passivate();
                        }
                        match addr.try_tell_traced(msg, trace) {
                            Ok(()) => Ok(()),
                            Err(TrySendError::Full(m)) => Err(ShardError::Full(m)),
                            Err(TrySendError::Closed(m)) => Err(ShardError::Closed(m)),
                            Err(TrySendError::Unavailable) => Err(ShardError::Unavailable),
                        }
                    }
                };
                let _ = reply.send(res);
            }
            ShardCommand::Resolve { id, reply } => {
                let (res, victims) = {
                    let mut state = self.host.borrow_mut();
                    if state.closing {
                        (Err(ShardError::Closed(())), Vec::new())
                    } else {
                        match state.entities.get(&id) {
                            Some(EntitySlot::Active { addr, .. }) => {
                                let addr = addr.clone();
                                state.touch_active(&id);
                                (Ok(addr), Vec::new())
                            }
                            Some(EntitySlot::Passivating { .. }) => {
                                (Err(ShardError::Full(())), Vec::new())
                            }
                            None => {
                                let (addr, victims) = spawn_shared_entity_locked(
                                    &self.host,
                                    &mut state,
                                    id,
                                    VecDeque::new(),
                                );
                                (Ok(addr), victims)
                            }
                        }
                    }
                };
                for victim in victims {
                    let _ = victim.passivate();
                }
                let _ = reply.send(res);
            }
            ShardCommand::Passivate { id } => {
                passivate_entity_local(&self.host, &id);
            }
            #[cfg(feature = "cluster")]
            ShardCommand::Watch {
                id,
                callback,
                reply,
            } => {
                let (res, victims) = {
                    let mut state = self.host.borrow_mut();
                    if state.closing {
                        (Err(ExitReason::Normal), Vec::new())
                    } else {
                        match state.entities.get(&id) {
                            Some(EntitySlot::Active { addr, .. }) => {
                                let addr = addr.clone();
                                state.touch_active(&id);
                                (Ok(addr), Vec::new())
                            }
                            Some(EntitySlot::Passivating { .. }) => {
                                (Err(ExitReason::Passivated), Vec::new())
                            }
                            None => {
                                let (addr, victims) = spawn_shared_entity_locked(
                                    &self.host,
                                    &mut state,
                                    id,
                                    VecDeque::new(),
                                );
                                (Ok(addr), victims)
                            }
                        }
                    }
                };
                for victim in victims {
                    let _ = victim.passivate();
                }
                match res {
                    Ok(addr) => {
                        let wid = addr.watch_with(callback);
                        let _ = reply.send(Ok((addr, wid)));
                    }
                    Err(reason) => {
                        let _ = reply.send(Err(reason));
                    }
                }
            }
            ShardCommand::EntityCount { reply } => {
                let count = self.host.borrow().entities.len();
                let _ = reply.send(count);
            }
            ShardCommand::Shutdown { reply } => {
                let (addrs, waiters, dropped_pending, immediate_reply) = {
                    let mut state = self.host.borrow_mut();
                    state.closing = true;
                    let mut addrs = Vec::new();
                    let mut waiters = Vec::new();
                    let mut dropped_pending = Vec::new();
                    for slot in state.entities.values_mut() {
                        match slot {
                            EntitySlot::Active { addr, .. } => addrs.push(addr.clone()),
                            EntitySlot::Passivating {
                                pending,
                                waiters: w,
                            } => {
                                dropped_pending.extend(pending.drain(..));
                                waiters.append(w);
                            }
                        }
                    }
                    state.lru_order.clear();
                    if state.entities.is_empty() {
                        (addrs, waiters, dropped_pending, Some(reply))
                    } else {
                        state.shutdown_waiters.push(reply);
                        (addrs, waiters, dropped_pending, None)
                    }
                };
                drop(dropped_pending);
                for w in waiters {
                    let _ = w.send(());
                }
                for addr in addrs {
                    let _ = addr.drain_and_stop();
                }
                if let Some(reply) = immediate_reply {
                    let _ = reply.send(());
                }
            }
        }
        Ok(())
    }
}

/// Handle to one shard's entity coordinator, used to assemble a [`DirectShardTransport`].
pub struct ShardEndpoint<Id, M> {
    shard: ShardId,
    coord: ActorRef<ShardCommand<Id, M>>,
}

impl<Id, M> Clone for ShardEndpoint<Id, M> {
    #[inline]
    fn clone(&self) -> Self {
        Self {
            shard: self.shard,
            coord: self.coord.clone(),
        }
    }
}

impl<Id, M> fmt::Debug for ShardEndpoint<Id, M> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ShardEndpoint")
            .field("shard", &self.shard)
            .field("coord", &self.coord)
            .finish()
    }
}

impl<Id, M> ShardEndpoint<Id, M> {
    /// Returns the [`ShardId`] served by this endpoint.
    #[inline]
    pub const fn shard(&self) -> ShardId {
        self.shard
    }
}

/// Spawns a shard coordinator on `system` hosting all entities partitioned onto
/// `system.shard()`.
///
/// Call this once per shard, collect all [`ShardEndpoint`]s sorted by [`ShardId`],
/// and pass them to [`ShardRegion::direct`].
pub fn spawn_shard_endpoint<Id, A, F>(
    system: &LocalActorSystem,
    config: EntityConfig,
    panic_policy: PanicPolicy,
    factory: F,
) -> ShardEndpoint<Id, A::Msg>
where
    Id: Ord + Clone + Send + 'static,
    A: Actor,
    A::Msg: Send,
    F: Fn(&Id) -> A + 'static,
{
    let host = Rc::new(RefCell::new(ShardHostState {
        system: system.clone(),
        config,
        panic_policy,
        factory,
        entities: BTreeMap::new(),
        lru_clock: 0,
        lru_order: BTreeMap::new(),
        closing: false,
        shutdown_waiters: Vec::new(),
    }));

    let host_for_stop = Rc::clone(&host);
    let host_for_kill = Rc::clone(&host);
    system.register_shutdown_hooks(
        move || {
            let (addrs, waiters, dropped_pending) = {
                let mut state = host_for_stop.borrow_mut();
                state.closing = true;
                let mut addrs = Vec::new();
                let mut waiters = Vec::new();
                let mut dropped_pending = Vec::new();
                for slot in state.entities.values_mut() {
                    match slot {
                        EntitySlot::Active { addr, .. } => addrs.push(addr.clone()),
                        EntitySlot::Passivating {
                            pending,
                            waiters: w,
                        } => {
                            dropped_pending.extend(pending.drain(..));
                            waiters.append(w);
                        }
                    }
                }
                state.lru_order.clear();
                (addrs, waiters, dropped_pending)
            };
            drop(dropped_pending);
            for w in waiters {
                let _ = w.send(());
            }
            for addr in addrs {
                let _ = addr.drain_and_stop();
            }
        },
        move || {
            let (addrs, waiters, dropped_pending) = {
                let mut state = host_for_kill.borrow_mut();
                state.closing = true;
                let mut addrs = Vec::new();
                let mut waiters = Vec::new();
                let mut dropped_pending = Vec::new();
                for slot in state.entities.values_mut() {
                    match slot {
                        EntitySlot::Active { addr, .. } => addrs.push(addr.clone()),
                        EntitySlot::Passivating {
                            pending,
                            waiters: w,
                        } => {
                            dropped_pending.extend(pending.drain(..));
                            waiters.append(w);
                        }
                    }
                }
                (addrs, waiters, dropped_pending)
            };
            drop(dropped_pending);
            for w in waiters {
                let _ = w.send(());
            }
            for addr in addrs {
                let _ = addr.kill();
            }
        },
    );

    let host_obs = Rc::downgrade(&host);
    let shard_id = system.shard();
    let region_name = String::from(core::any::type_name::<A>());
    system.register_region_observer(move |top_n| {
        let host_rc = host_obs.upgrade()?;
        let state = host_rc.borrow();
        if state.closing && state.entities.is_empty() {
            return None;
        }
        let limit = top_n.min(MAX_OBSERVER_TOP_ENTRIES);
        let mut active_entities = 0usize;
        let mut passivating_entities = 0usize;
        let mut entries = Vec::with_capacity(state.entities.len());
        let mut passivating_idx = 0usize;
        for slot in state.entities.values() {
            match slot {
                EntitySlot::Active { addr, .. } => {
                    active_entities += 1;
                    entries.push(EntityObserverEntry {
                        shard: shard_id,
                        region_name: region_name.clone(),
                        entity_key: format!("{}", addr.id()),
                        actor_id: Some(addr.id()),
                        state: EntityLifecycleState::Active,
                        mailbox: addr.metrics(),
                        passivating_buffered: 0,
                    });
                }
                EntitySlot::Passivating { pending, .. } => {
                    passivating_entities += 1;
                    passivating_idx += 1;
                    entries.push(EntityObserverEntry {
                        shard: shard_id,
                        region_name: region_name.clone(),
                        entity_key: format!("passivating#{passivating_idx}"),
                        actor_id: None,
                        state: EntityLifecycleState::Passivating,
                        mailbox: MailboxMetrics::default(),
                        passivating_buffered: pending.len(),
                    });
                }
            }
        }
        entries.sort_by_key(|a| core::cmp::Reverse(a.hotness_key()));
        entries.truncate(limit);
        Some(RegionObserverSnapshot {
            shard: shard_id,
            region_name: region_name.clone(),
            active_entities,
            passivating_entities,
            max_entities: state.config.effective_max_entities(),
            top_entities: entries,
        })
    });

    let coord_config = ActorConfig::default()
        .with_mailbox(MailboxConfig::bounded(4096))
        .with_panic_policy(panic_policy);

    let host_clone = Rc::clone(&host);
    let coord = system.spawn_with(coord_config, move || ShardCoordinatorActor {
        host: Rc::clone(&host_clone),
    });

    ShardEndpoint {
        shard: system.shard(),
        coord,
    }
}

/// In-process cross-core [`ShardTransport`] using non-blocking coordinator dispatch
/// with direct [`ActorRef`] backpressure handoff (zero head-of-line blocking).
pub struct DirectShardTransport<Id, M> {
    shards: Arc<[ActorRef<ShardCommand<Id, M>>]>,
}

impl<Id, M> Clone for DirectShardTransport<Id, M> {
    #[inline]
    fn clone(&self) -> Self {
        Self {
            shards: Arc::clone(&self.shards),
        }
    }
}

impl<Id, M> fmt::Debug for DirectShardTransport<Id, M> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DirectShardTransport")
            .field("num_shards", &self.shards.len())
            .finish()
    }
}

impl<Id, M> DirectShardTransport<Id, M> {
    /// Builds a transport from one [`ShardEndpoint`] per shard (`0..N`).
    ///
    /// Endpoints are sorted by [`ShardId`] and verified to cover `0..endpoints.len()`
    /// contiguously.
    pub fn from_endpoints(mut endpoints: Vec<ShardEndpoint<Id, M>>) -> Self {
        assert!(
            !endpoints.is_empty(),
            "ShardRegion requires at least one shard"
        );
        endpoints.sort_by_key(|e| e.shard);
        for (idx, ep) in endpoints.iter().enumerate() {
            assert_eq!(
                ep.shard.as_usize(),
                idx,
                "shard endpoints must cover 0..N contiguously"
            );
        }
        let coords: Vec<_> = endpoints.into_iter().map(|e| e.coord).collect();
        Self {
            shards: Arc::from(coords),
        }
    }

    #[cfg(feature = "cluster")]
    pub(crate) fn single_endpoint(endpoint: ShardEndpoint<Id, M>) -> Self {
        Self {
            shards: Arc::from([endpoint.coord]),
        }
    }

    #[cfg(feature = "cluster")]
    pub(crate) fn try_watch_entity(
        &self,
        shard: ShardId,
        entity_id: Id,
        callback: actor_core::SharedWatchCallback,
    ) -> Result<EntityWatchReply<M>, ExitReason>
    where
        Id: Send + 'static,
        M: Send + 'static,
    {
        let Some(coord) = self.shard_coord(shard) else {
            return Err(ExitReason::Normal);
        };
        let (reply, rx) = ReplyTo::channel();
        match coord.try_tell(ShardCommand::Watch {
            id: entity_id,
            callback,
            reply,
        }) {
            Ok(()) => Ok(rx),
            Err(_) => Err(ExitReason::Normal),
        }
    }

    fn shard_coord(&self, shard: ShardId) -> Option<&ActorRef<ShardCommand<Id, M>>> {
        self.shards.get(shard.as_usize())
    }
}

impl<Id, M> ShardTransport<Id, M> for DirectShardTransport<Id, M>
where
    Id: Ord + Clone + Send + Sync + 'static,
    M: Send + 'static,
{
    #[inline]
    fn num_shards(&self) -> usize {
        self.shards.len()
    }

    async fn send_to_shard(
        &self,
        shard: ShardId,
        entity_id: Id,
        mut msg: M,
    ) -> Result<(), ShardError<M>> {
        let Some(coord) = self.shard_coord(shard) else {
            return Err(ShardError::InvalidShard {
                shard,
                num_shards: self.shards.len(),
                msg,
            });
        };

        let mut retries = 0u8;
        loop {
            let (reply, rx) = ReplyTo::channel();
            if let Err(err) = coord
                .tell(ShardCommand::Deliver {
                    id: entity_id.clone(),
                    msg,
                    reply,
                })
                .await
            {
                return match err {
                    SendError::Closed(ShardCommand::Deliver { msg: unsent, .. }) => {
                        Err(ShardError::Closed(unsent))
                    }
                    _ => Err(ShardError::Unavailable),
                };
            }

            match rx.await {
                Ok(DeliverOutcome::Delivered) => return Ok(()),
                Ok(DeliverOutcome::Closed(m)) => return Err(ShardError::Closed(m)),
                Ok(DeliverOutcome::RetryDirect { addr, msg: m }) => match addr.tell(m).await {
                    Ok(()) => return Ok(()),
                    Err(SendError::Closed(m)) => {
                        if retries >= 2 {
                            return Err(ShardError::Closed(m));
                        }
                        retries += 1;
                        msg = m;
                    }
                    Err(SendError::Unavailable) => return Err(ShardError::Unavailable),
                },
                Ok(DeliverOutcome::WaitPassivation { ready, msg: m }) => {
                    let _ = ready.await;
                    msg = m;
                }
                Ok(DeliverOutcome::RetryCoordinator(m)) => {
                    if retries >= 2 {
                        return Err(ShardError::Closed(m));
                    }
                    retries += 1;
                    msg = m;
                }
                Err(_) => return Err(ShardError::Unavailable),
            }
        }
    }

    async fn try_send_to_shard(
        &self,
        shard: ShardId,
        entity_id: Id,
        msg: M,
    ) -> Result<(), ShardError<M>> {
        let Some(coord) = self.shard_coord(shard) else {
            return Err(ShardError::InvalidShard {
                shard,
                num_shards: self.shards.len(),
                msg,
            });
        };

        let (reply, rx) = ReplyTo::channel();
        if let Err(err) = coord
            .tell(ShardCommand::TryDeliver {
                id: entity_id,
                msg,
                reply,
            })
            .await
        {
            return match err {
                SendError::Closed(ShardCommand::TryDeliver { msg: unsent, .. }) => {
                    Err(ShardError::Closed(unsent))
                }
                _ => Err(ShardError::Unavailable),
            };
        }

        match rx.await {
            Ok(res) => res,
            Err(_) => Err(ShardError::Unavailable),
        }
    }

    async fn resolve_entity(
        &self,
        shard: ShardId,
        entity_id: Id,
    ) -> Result<ActorRef<M>, ShardError<()>> {
        let Some(coord) = self.shard_coord(shard) else {
            return Err(ShardError::InvalidShard {
                shard,
                num_shards: self.shards.len(),
                msg: (),
            });
        };

        match coord
            .ask(|reply| ShardCommand::Resolve {
                id: entity_id,
                reply,
            })
            .await
        {
            Ok(res) => res,
            Err(_) => Err(ShardError::Closed(())),
        }
    }

    fn passivate_entity(&self, shard: ShardId, entity_id: Id) -> Result<(), ShardError<()>> {
        let Some(coord) = self.shard_coord(shard) else {
            return Err(ShardError::InvalidShard {
                shard,
                num_shards: self.shards.len(),
                msg: (),
            });
        };
        coord
            .try_tell(ShardCommand::Passivate { id: entity_id })
            .map_err(|err| match err {
                TrySendError::Full(_) => ShardError::Full(()),
                TrySendError::Closed(_) => ShardError::Closed(()),
                TrySendError::Unavailable => ShardError::Unavailable,
            })
    }

    async fn shard_entity_count(&self, shard: ShardId) -> Result<usize, AskError> {
        let Some(coord) = self.shard_coord(shard) else {
            return Err(AskError::Closed);
        };
        coord.ask(|reply| ShardCommand::EntityCount { reply }).await
    }

    async fn shutdown_shard(&self, shard: ShardId) {
        if let Some(coord) = self.shard_coord(shard) {
            let _ = coord.ask(|reply| ShardCommand::Shutdown { reply }).await;
        }
    }
}

/// Akka/Pekko-style multi-shard entity router (`Send + Sync + Clone`).
///
/// Routes messages by `Id` (for example, `UserId` -> `WalletActor(user_id)`) to the
/// owning shard, activating entities lazily on demand with per-entity
/// concurrency and true cross-core backpressure.
pub struct ShardRegion<Id, M, T = DirectShardTransport<Id, M>, P = HashPartitioner> {
    transport: T,
    partitioner: P,
    _marker: core::marker::PhantomData<fn(Id, M)>,
}

impl<Id, M, T: Clone, P: Clone> Clone for ShardRegion<Id, M, T, P> {
    #[inline]
    fn clone(&self) -> Self {
        Self {
            transport: self.transport.clone(),
            partitioner: self.partitioner.clone(),
            _marker: core::marker::PhantomData,
        }
    }
}

impl<Id, M, T: fmt::Debug, P: fmt::Debug> fmt::Debug for ShardRegion<Id, M, T, P> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ShardRegion")
            .field("transport", &self.transport)
            .field("partitioner", &self.partitioner)
            .finish()
    }
}

impl<Id, M> ShardRegion<Id, M, DirectShardTransport<Id, M>, HashPartitioner>
where
    Id: Ord + core::hash::Hash + Clone + Send + Sync + 'static,
    M: Send + 'static,
{
    /// Creates a [`ShardRegion`] using [`DirectShardTransport`] and [`HashPartitioner`].
    pub fn direct(endpoints: Vec<ShardEndpoint<Id, M>>) -> Self {
        Self::new(
            DirectShardTransport::from_endpoints(endpoints),
            HashPartitioner,
        )
    }
}

impl<Id, M, T, P> ShardRegion<Id, M, T, P>
where
    T: ShardTransport<Id, M>,
    P: Partitioner<Id>,
{
    /// Creates a [`ShardRegion`] over a custom [`ShardTransport`] and [`Partitioner`].
    pub fn new(transport: T, partitioner: P) -> Self {
        Self {
            transport,
            partitioner,
            _marker: core::marker::PhantomData,
        }
    }

    /// Returns a reference to the underlying [`ShardTransport`].
    #[inline]
    pub fn transport(&self) -> &T {
        &self.transport
    }

    /// Returns the number of shards in this region.
    #[inline]
    pub fn num_shards(&self) -> usize {
        self.transport.num_shards()
    }

    /// Computes which [`ShardId`] owns `entity_id`.
    #[inline]
    pub fn shard_for(&self, entity_id: &Id) -> ShardId {
        self.partitioner
            .shard_for(entity_id, self.transport.num_shards())
    }

    /// Asynchronously delivers `msg` to entity `entity_id` with full cross-core
    /// backpressure and zero head-of-line blocking.
    pub async fn tell(&self, entity_id: Id, msg: M) -> Result<(), ShardError<M>> {
        let shard = self.shard_for(&entity_id);
        self.transport.send_to_shard(shard, entity_id, msg).await
    }

    /// Non-blockingly delivers `msg` to entity `entity_id`.
    pub async fn try_tell(&self, entity_id: Id, msg: M) -> Result<(), ShardError<M>> {
        let shard = self.shard_for(&entity_id);
        self.transport
            .try_send_to_shard(shard, entity_id, msg)
            .await
    }

    /// Resolves (and lazily activates) a direct [`ActorRef<M>`] for `entity_id`,
    /// bypassing the shard coordinator for subsequent hot-entity messages.
    pub async fn entity_ref(&self, entity_id: Id) -> Result<ActorRef<M>, ShardError<()>> {
        let shard = self.shard_for(&entity_id);
        self.transport.resolve_entity(shard, entity_id).await
    }

    /// Sends a typed request to entity `entity_id` and awaits the reply.
    pub async fn ask<R: Send + 'static>(
        &self,
        entity_id: Id,
        make_msg: impl FnOnce(ReplyTo<R>) -> M,
    ) -> Result<R, AskError> {
        let (reply, rx) = ReplyTo::channel();
        self.tell(entity_id, make_msg(reply))
            .await
            .map_err(|err| match err {
                ShardError::Full(_) => AskError::Full,
                ShardError::Closed(_)
                | ShardError::Unavailable
                | ShardError::InvalidShard { .. } => AskError::Closed,
            })?;
        rx.await
    }

    /// Sends a typed request to entity `entity_id` with a whole-operation Tokio timeout.
    pub async fn ask_timeout<R: Send + 'static>(
        &self,
        entity_id: Id,
        duration: Duration,
        make_msg: impl FnOnce(ReplyTo<R>) -> M,
    ) -> Result<R, AskError> {
        tokio_timeout(duration, self.ask(entity_id, make_msg))
            .await
            .unwrap_or(Err(AskError::TimedOut(duration)))
    }

    /// Requests passivation for `entity_id` on its owning shard.
    pub fn passivate(&self, entity_id: Id) -> Result<(), ShardError<()>> {
        let shard = self.shard_for(&entity_id);
        self.transport.passivate_entity(shard, entity_id)
    }

    /// Returns the total active + passivating entity count summed across all shards.
    pub async fn total_entity_count(&self) -> usize {
        let mut total = 0usize;
        for idx in 0..self.transport.num_shards() {
            if let Ok(count) = self.transport.shard_entity_count(ShardId(idx as u16)).await {
                total += count;
            }
        }
        total
    }

    /// Gracefully shuts down all entities across every shard in the region.
    pub async fn shutdown(&self) {
        for idx in 0..self.transport.num_shards() {
            self.transport.shutdown_shard(ShardId(idx as u16)).await;
        }
    }
}

impl<Id, M, T, P> RegionTarget<Id, M> for ShardRegion<Id, M, T, P>
where
    Id: Ord + Clone + Send + Sync + 'static,
    M: Send + 'static,
    T: ShardTransport<Id, M>,
    P: Partitioner<Id>,
{
    #[inline]
    fn tell_entity(&self, id: Id, msg: M) -> impl Future<Output = Result<(), ShardError<M>>> {
        self.tell(id, msg)
    }

    #[inline]
    fn try_tell_entity(&self, id: Id, msg: M) -> impl Future<Output = Result<(), ShardError<M>>> {
        self.try_tell(id, msg)
    }

    async fn ask_entity<C: ReplyChannel>(
        &self,
        id: Id,
        make_msg: impl FnOnce(C) -> M,
    ) -> Result<C::Output, AskError> {
        let (reply, rx) = C::channel();
        self.tell(id, make_msg(reply))
            .await
            .map_err(|err| match err {
                ShardError::Full(_) => AskError::Full,
                ShardError::Closed(_)
                | ShardError::Unavailable
                | ShardError::InvalidShard { .. } => AskError::Closed,
            })?;
        rx.await
    }
}

impl<Id, M, T, P> TimedRegionTarget<Id, M> for ShardRegion<Id, M, T, P>
where
    Id: Ord + Clone + Send + Sync + 'static,
    M: Send + 'static,
    T: ShardTransport<Id, M>,
    P: Partitioner<Id>,
{
    async fn ask_entity_timeout<C: ReplyChannel>(
        &self,
        id: Id,
        duration: Duration,
        make_msg: impl FnOnce(C) -> M,
    ) -> Result<C::Output, AskError> {
        tokio_timeout(duration, self.ask_entity(id, make_msg))
            .await
            .unwrap_or(Err(AskError::TimedOut(duration)))
    }
}
