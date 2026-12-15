//! Tokio extensions for [`ActorContext`], [`PersistContext`], [`FsmContext`],
//! [`StateContext`], and [`FnContext`] (cross-shard `self_ref`, watching,
//! bidirectional linking, child spawning, and `spawn_blocking` offload).

use std::{cell::RefCell, rc::Rc, sync::Arc};

use actor_core::{
    Actor, ActorConfig, ActorContext, DurableStateActor, FnContext, FsmContext, LinkHandle,
    PersistContext, PersistentActor, ReplyTo, SignalSender, StateContext, StateMachineActor,
    SystemSignal, TimerHandle, WatcherId, shared_mailbox,
};

use crate::{
    actor_ref::ActorRef,
    blocking::{BlockingError, run_blocking_catch},
};

struct UnwatchOnDrop<M: Send + 'static> {
    target: ActorRef<M>,
    watcher_id: WatcherId,
    active: bool,
}

impl<M: Send + 'static> UnwatchOnDrop<M> {
    fn disarm(&mut self) {
        self.active = false;
    }
}

impl<M: Send + 'static> Drop for UnwatchOnDrop<M> {
    fn drop(&mut self) {
        if self.active {
            let _ = self.target.unwatch(self.watcher_id);
        }
    }
}

/// Extension trait adding cross-shard [`ActorRef`] self-addressing, monitoring,
/// bidirectional linking, shared child spawning, and blocking offload onto [`ActorContext`].
pub trait TokioContextExt<A: Actor> {
    /// Returns this actor's cross-shard [`ActorRef<A::Msg>`] if backed by a `SharedMailbox`.
    fn self_ref(&self) -> Option<ActorRef<A::Msg>>
    where
        A::Msg: Send;

    /// Monitors a cross-shard `target` actor, delivering [`actor_core::Signal::Down`]
    /// to this actor's [`Actor::on_signal`] when `target` terminates (or immediately if dead).
    fn watch<M: Send + 'static>(&mut self, target: &ActorRef<M>) -> WatcherId;

    /// Stops monitoring `target` using the [`WatcherId`] returned by [`Self::watch`].
    fn unwatch<M: Send + 'static>(&self, target: &ActorRef<M>, watcher_id: WatcherId) -> bool;

    /// Establishes a bidirectional Erlang/OTP link with a cross-shard `target` actor.
    fn link<M: Send + 'static>(&mut self, target: &ActorRef<M>) -> LinkHandle;

    /// Spawns a cross-shard-reachable child actor (`ActorRef<C::Msg>`) owned by this parent.
    fn spawn_child_shared<C, F>(&mut self, factory: F) -> ActorRef<C::Msg>
    where
        C: Actor,
        C::Msg: Send,
        F: FnMut() -> C + 'static;

    /// Spawns a cross-shard-reachable child actor (`ActorRef<C::Msg>`) with explicit [`ActorConfig`].
    fn spawn_child_shared_with<C, F>(
        &mut self,
        config: ActorConfig,
        factory: F,
    ) -> ActorRef<C::Msg>
    where
        C: Actor,
        C::Msg: Send,
        F: FnMut() -> C + 'static;

    /// Runs blocking closure `work` on Tokio's blocking pool and pipes its mapped result back
    /// into this actor's mailbox (silently skipping delivery if the blocking task panicked/cancelled).
    fn pipe_blocking<F, T, Map>(&mut self, work: F, map: Map) -> TimerHandle
    where
        F: FnOnce() -> T + Send + 'static,
        T: Send + 'static,
        Map: FnOnce(T) -> A::Msg + 'static;

    /// Panic-safe variant of [`Self::pipe_blocking`] delivering `Result<T, BlockingError>` to `map`.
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
        self.self_shared_tx().map(ActorRef::new)
    }

    fn watch<M: Send + 'static>(&mut self, target: &ActorRef<M>) -> WatcherId {
        if let Some(send_tx) = self.send_signal_sender() {
            let tx = Arc::clone(send_tx);
            return target.watch_with(Box::new(move |event| {
                tx(SystemSignal::Down(event));
            }));
        }

        let (tx, rx) = ReplyTo::channel();
        let watcher_id = target.watch_with(Box::new(move |event| {
            let _ = tx.send(event);
        }));
        let local_sig = Rc::clone(self.signal_sender());
        let mut guard = UnwatchOnDrop {
            target: target.clone(),
            watcher_id,
            active: true,
        };
        self.spawn_linked(async move {
            if let Ok(event) = rx.await {
                guard.disarm();
                local_sig(SystemSignal::Down(event));
            }
        });
        watcher_id
    }

    #[inline]
    fn unwatch<M: Send + 'static>(&self, target: &ActorRef<M>, watcher_id: WatcherId) -> bool {
        target.unwatch(watcher_id)
    }

    fn link<M: Send + 'static>(&mut self, target: &ActorRef<M>) -> LinkHandle {
        let watcher_id = if let Some(send_tx) = self.send_signal_sender() {
            let tx = Arc::clone(send_tx);
            target.watch_with(Box::new(move |event| {
                tx(SystemSignal::Exit(event));
            }))
        } else {
            let (tx, rx) = ReplyTo::channel();
            let id = target.watch_with(Box::new(move |event| {
                let _ = tx.send(event);
            }));
            let local_sig = Rc::clone(self.signal_sender());
            let mut guard = UnwatchOnDrop {
                target: target.clone(),
                watcher_id: id,
                active: true,
            };
            self.spawn_linked(async move {
                if let Ok(event) = rx.await {
                    guard.disarm();
                    local_sig(SystemSignal::Exit(event));
                }
            });
            id
        };

        let target_notify = target.clone();
        let target_unwatch = target.clone();
        self.register_peer_link(
            Box::new(move |event| {
                let _ = target_notify.send_system(SystemSignal::Exit(event));
            }),
            Box::new(move || {
                let _ = target_unwatch.unwatch(watcher_id);
            }),
        )
    }

    fn spawn_child_shared<C, F>(&mut self, factory: F) -> ActorRef<C::Msg>
    where
        C: Actor,
        C::Msg: Send,
        F: FnMut() -> C + 'static,
    {
        self.spawn_child_shared_with(ActorConfig::default(), factory)
    }

    fn spawn_child_shared_with<C, F>(&mut self, config: ActorConfig, factory: F) -> ActorRef<C::Msg>
    where
        C: Actor,
        C::Msg: Send,
        F: FnMut() -> C + 'static,
    {
        let child_id = self.next_child_id();
        let (tx, rx) = shared_mailbox::<C::Msg>(child_id, config.mailbox);
        let child_ref = ActorRef::new(tx.clone());
        let stop_ref = child_ref.clone();
        let kill_ref = child_ref.clone();
        let signal_tx: SignalSender = Rc::new(move |sig| {
            let _ = tx.send_system(sig);
        });
        self.spawn_child_with_mailbox(
            child_id,
            config,
            rx,
            signal_tx,
            None,
            Box::new(move || {
                let _ = stop_ref.drain_and_stop();
            }),
            Box::new(move || {
                let _ = kill_ref.kill();
            }),
            factory,
        );
        child_ref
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
        let handle_slot: Rc<RefCell<Option<TimerHandle>>> = Rc::new(RefCell::new(None));
        let slot_for_fut = Rc::clone(&handle_slot);
        let handle = self.pipe_to_self_keyed(
            key,
            async move {
                match tokio::task::spawn_blocking(work).await {
                    Ok(val) => val,
                    Err(_) => {
                        if let Some(h) = slot_for_fut.borrow().as_ref() {
                            h.cancel();
                        }
                        core::future::pending().await
                    }
                }
            },
            map,
        );
        *handle_slot.borrow_mut() = Some(handle.clone());
        handle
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
        self.self_shared_tx().map(ActorRef::new)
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
        self.self_shared_tx().map(ActorRef::new)
    }
}

/// Extension trait adding cross-shard [`ActorRef`] self-addressing and blocking offload onto
/// [`StateContext`].
pub trait TokioStateContextExt<D: DurableStateActor> {
    /// Returns this durable-state actor's cross-shard [`ActorRef<D::Msg>`] if backed by a `SharedMailbox`.
    fn self_ref(&self) -> Option<ActorRef<D::Msg>>
    where
        D::Msg: Send;

    /// Offloads blocking `work` onto Tokio's blocking pool and pipes the mapped result back.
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
        self.self_shared_tx().map(ActorRef::new)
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
        let handle_slot: Rc<RefCell<Option<TimerHandle>>> = Rc::new(RefCell::new(None));
        let slot_for_fut = Rc::clone(&handle_slot);
        let handle = self.pipe_to_self_keyed(
            key,
            async move {
                match tokio::task::spawn_blocking(work).await {
                    Ok(val) => val,
                    Err(_) => {
                        if let Some(h) = slot_for_fut.borrow().as_ref() {
                            h.cancel();
                        }
                        core::future::pending().await
                    }
                }
            },
            map,
        );
        *handle_slot.borrow_mut() = Some(handle.clone());
        handle
    }
}

/// Extension trait adding cross-shard [`ActorRef`] self-addressing and blocking offload onto
/// [`FnContext`].
pub trait TokioFnContextExt<M: 'static> {
    /// Returns this closure actor's cross-shard [`ActorRef<M>`] if backed by a `SharedMailbox`.
    fn self_ref(&self) -> Option<ActorRef<M>>
    where
        M: Send;

    /// Offloads blocking `work` onto Tokio's blocking pool and pipes the mapped result back.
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
        self.self_shared_tx().map(ActorRef::new)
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
        let handle_slot: Rc<RefCell<Option<TimerHandle>>> = Rc::new(RefCell::new(None));
        let slot_for_fut = Rc::clone(&handle_slot);
        let handle = self.pipe_to_self_keyed(
            key,
            async move {
                match tokio::task::spawn_blocking(work).await {
                    Ok(val) => val,
                    Err(_) => {
                        if let Some(h) = slot_for_fut.borrow().as_ref() {
                            h.cancel();
                        }
                        core::future::pending().await
                    }
                }
            },
            map,
        );
        *handle_slot.borrow_mut() = Some(handle.clone());
        handle
    }
}
