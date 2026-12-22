//! Tokio-specific extensions for [`ActorContext`], [`PersistContext`], [`FsmContext`],
//! [`StateContext`], and [`FnContext`] delegating cross-shard messaging to [`actor_core`]
//! and adding `tokio::task::spawn_blocking` offload helpers.

use actor_core::{
    Actor, ActorConfig, ActorContext, DurableStateActor, FnContext, FsmContext, LinkHandle,
    PersistContext, PersistentActor, SharedContextExt, SharedFnContextExt, SharedFsmContextExt,
    SharedPersistContextExt, SharedStateContextExt, StateContext, StateMachineActor, TimerHandle,
    WatcherId,
};

use crate::{
    actor_ref::ActorRef,
    blocking::{BlockingError, run_blocking_catch},
    runtime::TokioAmbient,
};

/// Extension trait adding cross-shard [`ActorRef`] self-addressing, monitoring,
/// bidirectional linking, and blocking offload onto [`ActorContext`].
pub trait TokioContextExt<A: Actor> {
    /// Returns this actor's cross-shard [`ActorRef<A::Msg>`] if backed by a `SharedMailbox`.
    fn self_ref(&self) -> Option<ActorRef<A::Msg>>
    where
        A::Msg: Send;

    /// Monitors a cross-shard `target` actor, delivering `Signal::Down` on termination.
    fn watch<M: Send + 'static>(&mut self, target: &ActorRef<M>) -> WatcherId;

    /// Stops monitoring `target` using the [`WatcherId`] returned by [`Self::watch`].
    fn unwatch<M: Send + 'static>(&self, target: &ActorRef<M>, watcher_id: WatcherId) -> bool;

    /// Establishes a bidirectional Erlang/OTP link with a cross-shard `target` actor.
    fn link<M: Send + 'static>(&mut self, target: &ActorRef<M>) -> LinkHandle;

    /// Spawns a cross-shard-reachable child actor owned by this parent using default [`ActorConfig`].
    fn spawn_child_shared<C, F>(&mut self, factory: F) -> ActorRef<C::Msg>
    where
        C: Actor,
        C::Msg: Send,
        F: FnMut() -> C + 'static;

    /// Spawns a cross-shard-reachable child actor owned by this parent with explicit [`ActorConfig`].
    fn spawn_child_shared_with<C, F>(&mut self, config: ActorConfig, factory: F) -> ActorRef<C::Msg>
    where
        C: Actor,
        C::Msg: Send,
        F: FnMut() -> C + 'static;

    /// Runs blocking closure `work` via `tokio::task::spawn_blocking` and pipes its mapped result back.
    fn pipe_blocking<F, T, Map>(&mut self, work: F, map: Map) -> TimerHandle
    where
        F: FnOnce() -> T + Send + 'static,
        T: Send + 'static,
        Map: FnOnce(T) -> A::Msg + 'static;

    /// Panic-safe variant of [`Self::pipe_blocking`] catching blocking-pool panics.
    fn pipe_blocking_catch<F, T, Map>(&mut self, work: F, map: Map) -> TimerHandle
    where
        F: FnOnce() -> T + Send + 'static,
        T: Send + 'static,
        Map: FnOnce(Result<T, BlockingError>) -> A::Msg + 'static;

    /// Keyed latest-wins variant of [`Self::pipe_blocking`].
    fn pipe_blocking_keyed<F, T, Map>(
        &mut self,
        key: impl Into<String>,
        work: F,
        map: Map,
    ) -> TimerHandle
    where
        F: FnOnce() -> T + Send + 'static,
        T: Send + 'static,
        Map: FnOnce(T) -> A::Msg + 'static;

    /// Keyed latest-wins variant of [`Self::pipe_blocking_catch`].
    fn pipe_blocking_catch_keyed<F, T, Map>(
        &mut self,
        key: impl Into<String>,
        work: F,
        map: Map,
    ) -> TimerHandle
    where
        F: FnOnce() -> T + Send + 'static,
        T: Send + 'static,
        Map: FnOnce(Result<T, BlockingError>) -> A::Msg + 'static;
}

impl<A: Actor> TokioContextExt<A> for ActorContext<A> {
    #[inline]
    fn self_ref(&self) -> Option<ActorRef<A::Msg>>
    where
        A::Msg: Send,
    {
        SharedContextExt::<A, TokioAmbient>::self_ref_shared(self)
    }

    #[inline]
    fn watch<M: Send + 'static>(&mut self, target: &ActorRef<M>) -> WatcherId {
        SharedContextExt::<A, TokioAmbient>::watch_shared(self, target)
    }

    #[inline]
    fn unwatch<M: Send + 'static>(&self, target: &ActorRef<M>, watcher_id: WatcherId) -> bool {
        SharedContextExt::<A, TokioAmbient>::unwatch_shared(self, target, watcher_id)
    }

    #[inline]
    fn link<M: Send + 'static>(&mut self, target: &ActorRef<M>) -> LinkHandle {
        SharedContextExt::<A, TokioAmbient>::link_shared(self, target)
    }

    #[inline]
    fn spawn_child_shared<C, F>(&mut self, factory: F) -> ActorRef<C::Msg>
    where
        C: Actor,
        C::Msg: Send,
        F: FnMut() -> C + 'static,
    {
        SharedContextExt::<A, TokioAmbient>::spawn_child_shared_actor(self, factory)
    }

    #[inline]
    fn spawn_child_shared_with<C, F>(&mut self, config: ActorConfig, factory: F) -> ActorRef<C::Msg>
    where
        C: Actor,
        C::Msg: Send,
        F: FnMut() -> C + 'static,
    {
        SharedContextExt::<A, TokioAmbient>::spawn_child_shared_actor_with(self, config, factory)
    }

    fn pipe_blocking<F, T, Map>(&mut self, work: F, map: Map) -> TimerHandle
    where
        F: FnOnce() -> T + Send + 'static,
        T: Send + 'static,
        Map: FnOnce(T) -> A::Msg + 'static,
    {
        self.pipe_to_self_opt(
            async move { tokio::task::spawn_blocking(work).await.ok() },
            move |opt| opt.map(map),
        )
    }

    fn pipe_blocking_catch<F, T, Map>(&mut self, work: F, map: Map) -> TimerHandle
    where
        F: FnOnce() -> T + Send + 'static,
        T: Send + 'static,
        Map: FnOnce(Result<T, BlockingError>) -> A::Msg + 'static,
    {
        self.pipe_to_self(run_blocking_catch(work), map)
    }

    fn pipe_blocking_keyed<F, T, Map>(
        &mut self,
        key: impl Into<String>,
        work: F,
        map: Map,
    ) -> TimerHandle
    where
        F: FnOnce() -> T + Send + 'static,
        T: Send + 'static,
        Map: FnOnce(T) -> A::Msg + 'static,
    {
        self.pipe_to_self_keyed_opt(
            key,
            async move { tokio::task::spawn_blocking(work).await.ok() },
            move |opt| opt.map(map),
        )
    }

    fn pipe_blocking_catch_keyed<F, T, Map>(
        &mut self,
        key: impl Into<String>,
        work: F,
        map: Map,
    ) -> TimerHandle
    where
        F: FnOnce() -> T + Send + 'static,
        T: Send + 'static,
        Map: FnOnce(Result<T, BlockingError>) -> A::Msg + 'static,
    {
        self.pipe_to_self_keyed(key, run_blocking_catch(work), map)
    }
}

/// Extension trait adding cross-shard [`ActorRef`] self-addressing onto [`PersistContext`].
pub trait TokioPersistContextExt<P: PersistentActor> {
    /// Returns this persistent actor's cross-shard [`ActorRef<P::Command>`] if backed by a `SharedMailbox`.
    fn self_ref(&self) -> Option<ActorRef<P::Command>>
    where
        P::Command: Send;
}

impl<P: PersistentActor> TokioPersistContextExt<P> for PersistContext<'_, P> {
    #[inline]
    fn self_ref(&self) -> Option<ActorRef<P::Command>>
    where
        P::Command: Send,
    {
        SharedPersistContextExt::<P, TokioAmbient>::self_ref_shared(self)
    }
}

/// Extension trait adding cross-shard [`ActorRef`] self-addressing onto [`FsmContext`].
pub trait TokioFsmContextExt<F: StateMachineActor> {
    /// Returns this FSM actor's cross-shard [`ActorRef<F::Msg>`] if backed by a `SharedMailbox`.
    fn self_ref(&self) -> Option<ActorRef<F::Msg>>
    where
        F::Msg: Send;
}

impl<F: StateMachineActor> TokioFsmContextExt<F> for FsmContext<'_, F> {
    #[inline]
    fn self_ref(&self) -> Option<ActorRef<F::Msg>>
    where
        F::Msg: Send,
    {
        SharedFsmContextExt::<F, TokioAmbient>::self_ref_shared(self)
    }
}

/// Extension trait adding cross-shard [`ActorRef`] self-addressing and blocking offload onto
/// [`StateContext`].
pub trait TokioStateContextExt<D: DurableStateActor> {
    /// Returns this durable-state actor's cross-shard [`ActorRef<D::Msg>`] if backed by a `SharedMailbox`.
    fn self_ref(&self) -> Option<ActorRef<D::Msg>>
    where
        D::Msg: Send;

    /// Offloads blocking `work` via `tokio::task::spawn_blocking` and pipes the mapped result back.
    fn pipe_blocking<F, T, Map>(&mut self, work: F, map: Map) -> TimerHandle
    where
        F: FnOnce() -> T + Send + 'static,
        T: Send + 'static,
        Map: FnOnce(T) -> D::Msg + 'static;

    /// Panic-safe variant of [`Self::pipe_blocking`] catching blocking-pool panics.
    fn pipe_blocking_catch<F, T, Map>(&mut self, work: F, map: Map) -> TimerHandle
    where
        F: FnOnce() -> T + Send + 'static,
        T: Send + 'static,
        Map: FnOnce(Result<T, BlockingError>) -> D::Msg + 'static;

    /// Keyed latest-wins variant of [`Self::pipe_blocking`].
    fn pipe_blocking_keyed<F, T, Map>(
        &mut self,
        key: impl Into<String>,
        work: F,
        map: Map,
    ) -> TimerHandle
    where
        F: FnOnce() -> T + Send + 'static,
        T: Send + 'static,
        Map: FnOnce(T) -> D::Msg + 'static;
}

impl<D: DurableStateActor> TokioStateContextExt<D> for StateContext<'_, D> {
    #[inline]
    fn self_ref(&self) -> Option<ActorRef<D::Msg>>
    where
        D::Msg: Send,
    {
        SharedStateContextExt::<D, TokioAmbient>::self_ref_shared(self)
    }

    fn pipe_blocking<F, T, Map>(&mut self, work: F, map: Map) -> TimerHandle
    where
        F: FnOnce() -> T + Send + 'static,
        T: Send + 'static,
        Map: FnOnce(T) -> D::Msg + 'static,
    {
        self.pipe_to_self_opt(
            async move { tokio::task::spawn_blocking(work).await.ok() },
            move |opt| opt.map(map),
        )
    }

    fn pipe_blocking_catch<F, T, Map>(&mut self, work: F, map: Map) -> TimerHandle
    where
        F: FnOnce() -> T + Send + 'static,
        T: Send + 'static,
        Map: FnOnce(Result<T, BlockingError>) -> D::Msg + 'static,
    {
        self.pipe_to_self(run_blocking_catch(work), map)
    }

    fn pipe_blocking_keyed<F, T, Map>(
        &mut self,
        key: impl Into<String>,
        work: F,
        map: Map,
    ) -> TimerHandle
    where
        F: FnOnce() -> T + Send + 'static,
        T: Send + 'static,
        Map: FnOnce(T) -> D::Msg + 'static,
    {
        self.pipe_to_self_keyed_opt(
            key,
            async move { tokio::task::spawn_blocking(work).await.ok() },
            move |opt| opt.map(map),
        )
    }
}

/// Extension trait adding cross-shard [`ActorRef`] self-addressing and blocking offload onto
/// [`FnContext`].
pub trait TokioFnContextExt<M: 'static> {
    /// Returns this closure actor's cross-shard [`ActorRef<M>`] if backed by a `SharedMailbox`.
    fn self_ref(&self) -> Option<ActorRef<M>>
    where
        M: Send;

    /// Offloads blocking `work` via `tokio::task::spawn_blocking` and pipes the mapped result back.
    fn pipe_blocking<F, T, Map>(&mut self, work: F, map: Map) -> TimerHandle
    where
        F: FnOnce() -> T + Send + 'static,
        T: Send + 'static,
        Map: FnOnce(T) -> M + 'static;

    /// Panic-safe variant of [`Self::pipe_blocking`] catching blocking-pool panics.
    fn pipe_blocking_catch<F, T, Map>(&mut self, work: F, map: Map) -> TimerHandle
    where
        F: FnOnce() -> T + Send + 'static,
        T: Send + 'static,
        Map: FnOnce(Result<T, BlockingError>) -> M + 'static;

    /// Keyed latest-wins variant of [`Self::pipe_blocking`].
    fn pipe_blocking_keyed<F, T, Map>(
        &mut self,
        key: impl Into<String>,
        work: F,
        map: Map,
    ) -> TimerHandle
    where
        F: FnOnce() -> T + Send + 'static,
        T: Send + 'static,
        Map: FnOnce(T) -> M + 'static;
}

impl<M: 'static> TokioFnContextExt<M> for FnContext<'_, M> {
    #[inline]
    fn self_ref(&self) -> Option<ActorRef<M>>
    where
        M: Send,
    {
        SharedFnContextExt::<M, TokioAmbient>::self_ref_shared(self)
    }

    fn pipe_blocking<F, T, Map>(&mut self, work: F, map: Map) -> TimerHandle
    where
        F: FnOnce() -> T + Send + 'static,
        T: Send + 'static,
        Map: FnOnce(T) -> M + 'static,
    {
        self.pipe_to_self_opt(
            async move { tokio::task::spawn_blocking(work).await.ok() },
            move |opt| opt.map(map),
        )
    }

    fn pipe_blocking_catch<F, T, Map>(&mut self, work: F, map: Map) -> TimerHandle
    where
        F: FnOnce() -> T + Send + 'static,
        T: Send + 'static,
        Map: FnOnce(Result<T, BlockingError>) -> M + 'static,
    {
        self.pipe_to_self(run_blocking_catch(work), map)
    }

    fn pipe_blocking_keyed<F, T, Map>(
        &mut self,
        key: impl Into<String>,
        work: F,
        map: Map,
    ) -> TimerHandle
    where
        F: FnOnce() -> T + Send + 'static,
        T: Send + 'static,
        Map: FnOnce(T) -> M + 'static,
    {
        self.pipe_to_self_keyed_opt(
            key,
            async move { tokio::task::spawn_blocking(work).await.ok() },
            move |opt| opt.map(map),
        )
    }
}
