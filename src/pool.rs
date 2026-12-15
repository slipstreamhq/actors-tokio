//! Supervised worker-pool routers ([`PoolRouter<M>`]) with dynamic resizing and
//! deterministic consistent-hash routing.
//!
//! Unlike [`crate::GroupRouter`] (which routes across externally spawned actors registered
//! in a [`crate::Receptionist`]), [`PoolRouter<M>`] owns and supervises its worker actors
//! under OTP `OneForOne` supervision ([`ChildRestart::Permanent`]):
//!
//! - **Shard-local pool:** [`LocalActorSystem::spawn_pool`] runs all workers under one
//!   local supervisor on the calling shard.
//! - **Multi-shard balanced pool:** [`ShardedSystem::spawn_pool`] stripes workers evenly
//!   across every shard (`0..num_shards`), with one supervisor per shard.
//! - **Mailbox-preserving restarts & live resize:** Crashing/panicking workers restart in
//!   place preserving their [`ActorRef<M>`], and [`PoolRouter::resize`] scales the pool up
//!   or down live while atomically updating the virtual-node [`ConsistentHashRing`].

use core::{
    fmt,
    future::poll_fn,
    hash::Hash,
    sync::atomic::{AtomicUsize, Ordering},
    task::{Poll, Waker},
    time::Duration,
};
use std::{
    collections::VecDeque,
    sync::{Arc, Mutex, RwLock},
};

use actor_core::{
    Actor, ActorConfig, ActorContext, ActorId, AskError, ChildRestart, ConsistentHashRing,
    DEFAULT_VIRTUAL_NODES, DynamicChildError, MAX_VIRTUAL_NODES, MailboxConfig, PanicPolicy,
    ReplyTo, RestartPolicy, RouterError, RoutingStrategy, ShardId, SupervisorConfig,
    SupervisorHandle, TreeStrategy, TrySendError,
};

use crate::{
    actor_ref::ActorRef, sharded::ShardedSystem, supervisor::TokioSupervisorHandleExt,
    system::LocalActorSystem,
};

/// Configuration for a supervised [`PoolRouter`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PoolConfig {
    /// Initial number of supervised worker actors in the pool (default `4`).
    pub pool_size: usize,
    /// Primary routing strategy (default [`RoutingStrategy::RoundRobin`]).
    pub strategy: RoutingStrategy,
    /// Mailbox and per-actor settings applied to each spawned worker.
    pub worker_config: ActorConfig,
    /// Sliding-window restart budget for each shard's pool supervisor.
    pub supervisor_restart: RestartPolicy,
    /// Panic containment policy for pool workers (default [`PanicPolicy::Isolate`]).
    pub panic_policy: PanicPolicy,
    /// Virtual-node replicas per worker on the consistent-hash ring (default `32`).
    pub virtual_nodes: usize,
}

impl Default for PoolConfig {
    fn default() -> Self {
        Self {
            pool_size: 4,
            strategy: RoutingStrategy::RoundRobin,
            worker_config: ActorConfig::default(),
            supervisor_restart: RestartPolicy::new(10, Duration::from_secs(60)),
            panic_policy: PanicPolicy::Isolate,
            virtual_nodes: DEFAULT_VIRTUAL_NODES,
        }
    }
}

impl PoolConfig {
    /// Sets the initial worker count (`0` creates an empty pool ready for [`PoolRouter::resize`]).
    #[must_use]
    pub const fn with_pool_size(mut self, pool_size: usize) -> Self {
        self.pool_size = pool_size;
        self
    }

    /// Sets the primary [`RoutingStrategy`].
    #[must_use]
    pub const fn with_strategy(mut self, strategy: RoutingStrategy) -> Self {
        self.strategy = strategy;
        self
    }

    /// Sets the [`ActorConfig`] applied to every spawned worker.
    #[must_use]
    pub const fn with_worker_config(mut self, config: ActorConfig) -> Self {
        self.worker_config = config;
        self
    }

    /// Sets the supervisor restart budget for crashing workers.
    #[must_use]
    pub const fn with_supervisor_restart(mut self, policy: RestartPolicy) -> Self {
        self.supervisor_restart = policy;
        self
    }

    /// Sets the [`PanicPolicy`] applied to pool workers and supervisors.
    #[must_use]
    pub const fn with_panic_policy(mut self, policy: PanicPolicy) -> Self {
        self.panic_policy = policy;
        self
    }

    /// Sets virtual-node replicas per worker on the consistent-hash ring (`1..=256`).
    #[must_use]
    pub const fn with_virtual_nodes(mut self, virtual_nodes: usize) -> Self {
        self.virtual_nodes = if virtual_nodes == 0 {
            1
        } else if virtual_nodes > MAX_VIRTUAL_NODES {
            MAX_VIRTUAL_NODES
        } else {
            virtual_nodes
        };
        self
    }
}

enum PoolAgentCmd<M> {
    AddWorker {
        name: String,
        reply: ReplyTo<Result<ActorRef<M>, DynamicChildError>>,
    },
    RemoveWorker {
        name: String,
        reply: ReplyTo<Result<bool, AskError>>,
    },
    Shutdown,
}

struct PoolShardAgent<A, F>
where
    A: Actor,
    A::Msg: Send,
    F: Fn() -> A + Clone + 'static,
{
    sup: SupervisorHandle,
    worker_config: ActorConfig,
    factory: F,
}

impl<A, F> Actor for PoolShardAgent<A, F>
where
    A: Actor,
    A::Msg: Send,
    F: Fn() -> A + Clone + 'static,
{
    type Msg = PoolAgentCmd<A::Msg>;
    type Error = core::convert::Infallible;

    async fn handle(
        &mut self,
        msg: Self::Msg,
        ctx: &mut ActorContext<Self>,
    ) -> Result<(), Self::Error> {
        match msg {
            PoolAgentCmd::AddWorker { name, reply } => {
                let factory = self.factory.clone();
                let res = self
                    .sup
                    .start_child_shared(name, ChildRestart::Permanent, self.worker_config, factory)
                    .await;
                let _ = reply.send(res);
            }
            PoolAgentCmd::RemoveWorker { name, reply } => {
                let res = self.sup.remove_child(name).await;
                let _ = reply.send(res);
            }
            PoolAgentCmd::Shutdown => {
                let _ = self.sup.stop();
                ctx.stop();
            }
        }
        Ok(())
    }
}

struct WorkerSlot<M> {
    name: String,
    shard_idx: usize,
    actor: ActorRef<M>,
}

struct PoolTable<M> {
    slots: Vec<WorkerSlot<M>>,
    ring: ConsistentHashRing,
    next_worker_seq: u64,
}

impl<M> PoolTable<M> {
    fn rebuild_ring(&mut self, virtual_nodes: usize) {
        let ids: Vec<ActorId> = self.slots.iter().map(|s| s.actor.id()).collect();
        self.ring = ConsistentHashRing::from_actor_ids(&ids, virtual_nodes);
    }
}

struct ResizeLockState {
    locked: bool,
    waiters: VecDeque<Waker>,
}

struct ResizeGuard {
    state: Arc<Mutex<ResizeLockState>>,
}

impl Drop for ResizeGuard {
    fn drop(&mut self) {
        let next = {
            let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
            guard.locked = false;
            guard.waiters.pop_front()
        };
        if let Some(w) = next {
            w.wake();
        }
    }
}

struct PoolRouterInner<M: Send + 'static> {
    strategy: RoutingStrategy,
    virtual_nodes: usize,
    agents: Vec<ActorRef<PoolAgentCmd<M>>>,
    table: RwLock<PoolTable<M>>,
    cursor: AtomicUsize,
    resize_lock: Arc<Mutex<ResizeLockState>>,
}

/// Supervised worker-pool router (`Send + Sync + Clone`) supporting round-robin,
/// broadcast, deterministic consistent-hash keyed routing, and live [`Self::resize`].
pub struct PoolRouter<M: Send + 'static> {
    inner: Arc<PoolRouterInner<M>>,
}

impl<M: Send + 'static> Clone for PoolRouter<M> {
    #[inline]
    fn clone(&self) -> Self {
        Self {
            inner: Arc::clone(&self.inner),
        }
    }
}

impl<M: Send + 'static> fmt::Debug for PoolRouter<M> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PoolRouter")
            .field("strategy", &self.inner.strategy)
            .field("pool_size", &self.pool_size())
            .field("shards", &self.inner.agents.len())
            .finish()
    }
}

impl<M: Send + 'static> PoolRouter<M> {
    /// Returns the current number of supervised workers in this pool.
    #[inline]
    pub fn pool_size(&self) -> usize {
        self.inner
            .table
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .slots
            .len()
    }

    /// Returns the configured [`RoutingStrategy`].
    #[inline]
    pub fn strategy(&self) -> RoutingStrategy {
        self.inner.strategy
    }

    /// Returns a snapshot of all worker [`ActorRef<M>`] handles currently in the pool.
    pub fn workers(&self) -> Vec<ActorRef<M>> {
        self.inner
            .table
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .slots
            .iter()
            .map(|s| s.actor.clone())
            .collect()
    }

    fn pick_round_robin(&self) -> Option<ActorRef<M>> {
        let guard = self.inner.table.read().unwrap_or_else(|e| e.into_inner());
        let len = guard.slots.len();
        if len == 0 {
            return None;
        }
        let idx = self.inner.cursor.fetch_add(1, Ordering::Relaxed) % len;
        Some(guard.slots[idx].actor.clone())
    }

    fn pick_consistent_hash<K: Hash + ?Sized>(&self, key: &K) -> Option<ActorRef<M>> {
        let guard = self.inner.table.read().unwrap_or_else(|e| e.into_inner());
        let idx = guard.ring.pick_index(key)?;
        guard.slots.get(idx).map(|s| s.actor.clone())
    }

    /// Routes `msg` to the next worker in round-robin order with end-to-end backpressure.
    pub async fn tell(&self, msg: M) -> Result<(), RouterError> {
        let target = self.pick_round_robin().ok_or(RouterError::NoRoutees)?;
        target.tell(msg).await.map_err(|_| RouterError::Closed)
    }

    /// Non-blockingly routes `msg` to the next worker in round-robin order.
    pub fn try_tell(&self, msg: M) -> Result<(), RouterError> {
        let target = self.pick_round_robin().ok_or(RouterError::NoRoutees)?;
        match target.try_tell(msg) {
            Ok(()) => Ok(()),
            Err(TrySendError::Full(_)) => Err(RouterError::Full),
            Err(TrySendError::Closed(_) | TrySendError::Unavailable) => Err(RouterError::Closed),
        }
    }

    /// Deterministically routes `msg` to the worker owning `key` on the consistent-hash ring.
    pub async fn tell_keyed<K: Hash + ?Sized>(&self, key: &K, msg: M) -> Result<(), RouterError> {
        let target = self
            .pick_consistent_hash(key)
            .ok_or(RouterError::NoRoutees)?;
        target.tell(msg).await.map_err(|_| RouterError::Closed)
    }

    /// Non-blockingly routes `msg` to the worker owning `key` on the consistent-hash ring.
    pub fn try_tell_keyed<K: Hash + ?Sized>(&self, key: &K, msg: M) -> Result<(), RouterError> {
        let target = self
            .pick_consistent_hash(key)
            .ok_or(RouterError::NoRoutees)?;
        match target.try_tell(msg) {
            Ok(()) => Ok(()),
            Err(TrySendError::Full(_)) => Err(RouterError::Full),
            Err(TrySendError::Closed(_) | TrySendError::Unavailable) => Err(RouterError::Closed),
        }
    }

    /// Broadcasts `msg` (cloned) to every worker in the pool, returning the count delivered.
    pub async fn broadcast(&self, msg: M) -> Result<usize, RouterError>
    where
        M: Clone,
    {
        self.broadcast_with(|| msg.clone()).await
    }

    /// Broadcasts messages built by `make_msg` to every worker in the pool.
    pub async fn broadcast_with(
        &self,
        mut make_msg: impl FnMut() -> M,
    ) -> Result<usize, RouterError> {
        let targets = self.workers();
        if targets.is_empty() {
            return Err(RouterError::NoRoutees);
        }
        let mut delivered = 0usize;
        for target in targets {
            if target.tell(make_msg()).await.is_ok() {
                delivered += 1;
            }
        }
        if delivered == 0 {
            Err(RouterError::Closed)
        } else {
            Ok(delivered)
        }
    }

    /// Sends a typed request to the next worker in round-robin order and awaits its reply.
    pub async fn ask<R: Send + 'static>(
        &self,
        make_msg: impl FnOnce(ReplyTo<R>) -> M,
    ) -> Result<R, RouterError> {
        let target = self.pick_round_robin().ok_or(RouterError::NoRoutees)?;
        target.ask(make_msg).await.map_err(RouterError::Ask)
    }

    /// Sends a typed request to the next worker with a whole-operation Tokio deadline.
    pub async fn ask_timeout<R: Send + 'static>(
        &self,
        duration: Duration,
        make_msg: impl FnOnce(ReplyTo<R>) -> M,
    ) -> Result<R, RouterError> {
        let target = self.pick_round_robin().ok_or(RouterError::NoRoutees)?;
        target
            .ask_timeout(duration, make_msg)
            .await
            .map_err(RouterError::Ask)
    }

    /// Sends a typed request to the worker owning `key` on the consistent-hash ring.
    pub async fn ask_keyed<K: Hash + ?Sized, R: Send + 'static>(
        &self,
        key: &K,
        make_msg: impl FnOnce(ReplyTo<R>) -> M,
    ) -> Result<R, RouterError> {
        let target = self
            .pick_consistent_hash(key)
            .ok_or(RouterError::NoRoutees)?;
        target.ask(make_msg).await.map_err(RouterError::Ask)
    }

    /// Sends a typed request to the worker owning `key` with a whole-operation Tokio deadline.
    pub async fn ask_keyed_timeout<K: Hash + ?Sized, R: Send + 'static>(
        &self,
        key: &K,
        duration: Duration,
        make_msg: impl FnOnce(ReplyTo<R>) -> M,
    ) -> Result<R, RouterError> {
        let target = self
            .pick_consistent_hash(key)
            .ok_or(RouterError::NoRoutees)?;
        target
            .ask_timeout(duration, make_msg)
            .await
            .map_err(RouterError::Ask)
    }

    async fn acquire_resize_lock(&self) -> ResizeGuard {
        let lock = Arc::clone(&self.inner.resize_lock);
        poll_fn(|cx| {
            let mut guard = lock.lock().unwrap_or_else(|e| e.into_inner());
            if !guard.locked {
                guard.locked = true;
                Poll::Ready(())
            } else {
                guard.waiters.push_back(cx.waker().clone());
                Poll::Pending
            }
        })
        .await;
        ResizeGuard { state: lock }
    }

    /// Dynamically scales the worker pool up or down to `new_size` live workers,
    /// balancing newly spawned workers across all hosting shards and rebuilding the
    /// consistent-hash ring atomically.
    ///
    /// Concurrent `resize` calls are serialized cleanly without holding locks across `.await`.
    pub async fn resize(&self, new_size: usize) -> Result<usize, DynamicChildError> {
        let _guard = self.acquire_resize_lock().await;
        let num_agents = self.inner.agents.len();
        if num_agents == 0 {
            return Err(DynamicChildError::SupervisorClosed);
        }

        loop {
            let cur_len = self.pool_size();
            if cur_len == new_size {
                return Ok(cur_len);
            }

            if cur_len < new_size {
                let (seq, shard_idx) = {
                    let mut tbl = self.inner.table.write().unwrap_or_else(|e| e.into_inner());
                    let seq = tbl.next_worker_seq;
                    tbl.next_worker_seq = tbl.next_worker_seq.saturating_add(1);
                    let mut counts = vec![0usize; num_agents];
                    for s in &tbl.slots {
                        if let Some(c) = counts.get_mut(s.shard_idx) {
                            *c += 1;
                        }
                    }
                    let shard_idx = counts
                        .iter()
                        .enumerate()
                        .min_by_key(|&(_, &c)| c)
                        .map_or(0, |(idx, _)| idx);
                    (seq, shard_idx)
                };
                let name = format!("pool-worker-{seq}");
                let agent = &self.inner.agents[shard_idx];
                let worker = agent
                    .ask(|reply| PoolAgentCmd::AddWorker {
                        name: name.clone(),
                        reply,
                    })
                    .await
                    .map_err(|_| DynamicChildError::SupervisorClosed)??;

                let mut tbl = self.inner.table.write().unwrap_or_else(|e| e.into_inner());
                tbl.slots.push(WorkerSlot {
                    name,
                    shard_idx,
                    actor: worker,
                });
                tbl.rebuild_ring(self.inner.virtual_nodes);
            } else {
                let victim = {
                    let mut tbl = self.inner.table.write().unwrap_or_else(|e| e.into_inner());
                    let popped = tbl.slots.pop();
                    tbl.rebuild_ring(self.inner.virtual_nodes);
                    popped
                };
                if let Some(slot) = victim {
                    let agent = &self.inner.agents[slot.shard_idx];
                    let _ = agent
                        .ask(|reply| PoolAgentCmd::RemoveWorker {
                            name: slot.name,
                            reply,
                        })
                        .await;
                }
            }
        }
    }

    /// Gracefully shuts down all pool supervisors and their owned workers.
    pub fn shutdown(&self) {
        {
            let mut tbl = self.inner.table.write().unwrap_or_else(|e| e.into_inner());
            tbl.slots.clear();
            tbl.rebuild_ring(self.inner.virtual_nodes);
        }
        for agent in &self.inner.agents {
            let _ = agent.try_tell(PoolAgentCmd::Shutdown);
        }
    }
}

fn spawn_pool_agent_on_local<A, F>(
    sys: &LocalActorSystem,
    config: PoolConfig,
    factory: F,
) -> ActorRef<PoolAgentCmd<A::Msg>>
where
    A: Actor,
    A::Msg: Send,
    F: Fn() -> A + Clone + 'static,
{
    let sup_cfg = SupervisorConfig::new(TreeStrategy::OneForOne, config.supervisor_restart);
    let sup = sys.spawn_dynamic_supervisor(sup_cfg, config.panic_policy);
    let agent_cfg = ActorConfig::default()
        .with_mailbox(MailboxConfig::bounded(256))
        .with_panic_policy(config.panic_policy);
    let mut sup_opt = Some(sup);
    sys.spawn_with(agent_cfg, move || PoolShardAgent {
        sup: sup_opt.take().expect("pool agent spawns once"),
        worker_config: config.worker_config,
        factory: factory.clone(),
    })
}

impl LocalActorSystem {
    /// Spawns a supervised shard-local worker pool (`PoolRouter<A::Msg>`) managed by an
    /// OTP `OneForOne` dynamic supervisor (`ChildRestart::Permanent`) on this shard.
    pub async fn spawn_pool<A, F>(
        &self,
        config: PoolConfig,
        factory: F,
    ) -> Result<PoolRouter<A::Msg>, DynamicChildError>
    where
        A: Actor,
        A::Msg: Send,
        F: Fn() -> A + Clone + 'static,
    {
        let agent = spawn_pool_agent_on_local(self, config, factory);
        let router = PoolRouter {
            inner: Arc::new(PoolRouterInner {
                strategy: config.strategy,
                virtual_nodes: config.virtual_nodes.clamp(1, MAX_VIRTUAL_NODES),
                agents: vec![agent],
                table: RwLock::new(PoolTable {
                    slots: Vec::new(),
                    ring: ConsistentHashRing::default(),
                    next_worker_seq: 0,
                }),
                cursor: AtomicUsize::new(0),
                resize_lock: Arc::new(Mutex::new(ResizeLockState {
                    locked: false,
                    waiters: VecDeque::new(),
                })),
            }),
        };
        router.resize(config.pool_size).await?;
        Ok(router)
    }
}

impl ShardedSystem {
    /// Spawns a multi-shard supervised worker pool (`PoolRouter<A::Msg>`) striping workers
    /// evenly across every shard (`0..num_shards`) under per-shard OTP `OneForOne`
    /// dynamic supervisors (`ChildRestart::Permanent`).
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
        let factory = Arc::new(factory);
        let num_shards = self.num_shards();
        let mut agents = Vec::with_capacity(num_shards);

        for shard_idx in 0..num_shards {
            let shard = ShardId(shard_idx as u16);
            let fac = Arc::clone(&factory);
            let agent = self
                .exec_on_shard(shard, move |sys| {
                    spawn_pool_agent_on_local(sys, config, move || fac())
                })
                .await?;
            agents.push(agent);
        }

        let router = PoolRouter {
            inner: Arc::new(PoolRouterInner {
                strategy: config.strategy,
                virtual_nodes: config.virtual_nodes.clamp(1, MAX_VIRTUAL_NODES),
                agents,
                table: RwLock::new(PoolTable {
                    slots: Vec::new(),
                    ring: ConsistentHashRing::default(),
                    next_worker_seq: 0,
                }),
                cursor: AtomicUsize::new(0),
                resize_lock: Arc::new(Mutex::new(ResizeLockState {
                    locked: false,
                    waiters: VecDeque::new(),
                })),
            }),
        };
        router
            .resize(config.pool_size)
            .await
            .map_err(|_| AskError::Closed)?;
        Ok(router)
    }
}
