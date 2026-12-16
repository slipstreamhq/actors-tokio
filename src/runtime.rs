//! Tokio `LocalSet` / `LocalRuntime` implementation of [`ActorRuntime`] with
//! cooperative yielding, Tokio timers (compatible with paused virtual time),
//! and [`TaskGate`]-tracked graceful shutdown.

use core::{
    fmt,
    future::{Future, poll_fn},
    pin::{Pin, pin},
    task::{Context, Poll, Waker},
    time::Duration,
};
use std::{cell::RefCell, rc::Rc};

use actor_core::{ActorRuntime, Instant};

struct TaskGateState {
    open: bool,
    active: usize,
    close_waker: Option<Waker>,
}

/// Shard-local `!Send` shutdown gate tracking all actor tasks spawned on a
/// [`crate::LocalActorSystem`].
///
/// Mirrors Glommio's `Gate` semantics in pure safe Rust: once [`Self::close`]
/// begins, new spawns are rejected and [`Self::close`] resolves only after
/// every in-flight task has exited (including unwinds or cancellations).
#[derive(Clone)]
pub struct TaskGate {
    state: Rc<RefCell<TaskGateState>>,
}

impl fmt::Debug for TaskGate {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let state = self.state.borrow();
        f.debug_struct("TaskGate")
            .field("open", &state.open)
            .field("active", &state.active)
            .finish()
    }
}

impl Default for TaskGate {
    fn default() -> Self {
        Self::new()
    }
}

pub(crate) struct GateGuard {
    state: Rc<RefCell<TaskGateState>>,
}

impl Drop for GateGuard {
    fn drop(&mut self) {
        let waker = {
            let mut st = self.state.borrow_mut();
            st.active = st.active.saturating_sub(1);
            if st.active == 0 && !st.open {
                st.close_waker.take()
            } else {
                None
            }
        };
        if let Some(w) = waker {
            w.wake();
        }
    }
}

impl TaskGate {
    /// Creates an open [`TaskGate`] with zero active tasks.
    pub fn new() -> Self {
        Self {
            state: Rc::new(RefCell::new(TaskGateState {
                open: true,
                active: 0,
                close_waker: None,
            })),
        }
    }

    /// Returns `true` if the gate is still accepting newly spawned tasks.
    #[inline]
    pub fn is_open(&self) -> bool {
        self.state.borrow().open
    }

    /// Returns the number of currently active tasks tracked by this gate.
    #[inline]
    pub fn active_count(&self) -> usize {
        self.state.borrow().active
    }

    /// Acquires a [`GateGuard`] if the gate is open, allowing callers to attach the guard
    /// directly inside a single `tokio::task::spawn_local(async move { ... })` block without
    /// nesting a second async state machine (which doubles future size).
    #[inline]
    pub(crate) fn try_acquire_guard(&self) -> Option<GateGuard> {
        {
            let mut st = self.state.borrow_mut();
            if !st.open {
                return None;
            }
            st.active += 1;
        }
        Some(GateGuard {
            state: Rc::clone(&self.state),
        })
    }

    /// Spawns `future` onto the current Tokio `LocalSet` / `LocalRuntime` if the
    /// gate is still open. Returns `false` and drops `future` once closing.
    pub fn spawn_local<F>(&self, future: F) -> bool
    where
        F: Future<Output = ()> + 'static,
    {
        let Some(guard) = self.try_acquire_guard() else {
            return false;
        };
        tokio::task::spawn_local(async move {
            let _guard = guard;
            future.await;
        });
        true
    }

    /// Prevents further spawns and resolves once all active tasks have exited.
    pub async fn close(&self) {
        {
            let mut st = self.state.borrow_mut();
            st.open = false;
            if st.active == 0 {
                return;
            }
        }
        poll_fn(|cx| {
            let mut st = self.state.borrow_mut();
            if st.active == 0 {
                Poll::Ready(())
            } else {
                if st
                    .close_waker
                    .as_ref()
                    .is_none_or(|w| !w.will_wake(cx.waker()))
                {
                    st.close_waker = Some(cx.waker().clone());
                }
                Poll::Pending
            }
        })
        .await;
    }
}

/// Cooperative thread-per-core [`ActorRuntime`] backed by the current Tokio
/// `LocalSet` (or `LocalRuntime`).
#[derive(Clone)]
pub struct TokioLocalRuntime {
    epoch: tokio::time::Instant,
    gate: Option<TaskGate>,
}

impl fmt::Debug for TokioLocalRuntime {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TokioLocalRuntime")
            .field("has_gate", &self.gate.is_some())
            .finish()
    }
}

impl Default for TokioLocalRuntime {
    fn default() -> Self {
        Self::new()
    }
}

impl TokioLocalRuntime {
    /// Creates a runtime spawning actors onto the current `LocalSet` without a shutdown gate.
    pub fn new() -> Self {
        Self {
            epoch: tokio::time::Instant::now(),
            gate: None,
        }
    }

    /// Creates a runtime bound to an optional [`TaskGate`] for tracked graceful shutdown.
    pub fn with_gate(gate: Option<TaskGate>) -> Self {
        Self {
            epoch: tokio::time::Instant::now(),
            gate,
        }
    }

    /// Returns the optional [`TaskGate`] tracking spawned actor tasks.
    #[inline]
    pub fn gate(&self) -> Option<&TaskGate> {
        self.gate.as_ref()
    }

    /// Acquires the optional [`TaskGate`] guard (`None` when the gate is closed).
    #[inline]
    pub(crate) fn try_acquire_gate_guard(&self) -> Option<Option<GateGuard>> {
        match &self.gate {
            Some(gate) => gate.try_acquire_guard().map(Some),
            None => Some(None),
        }
    }
}

enum TokioSleepState {
    Zero,
    Unpolled {
        deadline: Option<tokio::time::Instant>,
        duration: Duration,
    },
    Active(Pin<Box<tokio::time::Sleep>>),
}

/// Sleep future wrapping [`tokio::time::Sleep`] with a zero-allocation immediate
/// fast path for [`Duration::ZERO`] and lazy timer allocation on first poll.
pub struct TokioSleepFuture {
    state: TokioSleepState,
}

impl fmt::Debug for TokioSleepFuture {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TokioSleepFuture").finish()
    }
}

impl Future for TokioSleepFuture {
    type Output = ();

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        match &mut self.state {
            TokioSleepState::Zero => Poll::Ready(()),
            TokioSleepState::Unpolled { deadline, duration } => {
                let mut sleep = match *deadline {
                    Some(dl) => {
                        if tokio::time::Instant::now() >= dl {
                            self.state = TokioSleepState::Zero;
                            return Poll::Ready(());
                        }
                        Box::pin(tokio::time::sleep_until(dl))
                    }
                    None => Box::pin(tokio::time::sleep(*duration)),
                };
                let res = sleep.as_mut().poll(cx);
                if res.is_pending() {
                    self.state = TokioSleepState::Active(sleep);
                } else {
                    self.state = TokioSleepState::Zero;
                }
                res
            }
            TokioSleepState::Active(sleep) => sleep.as_mut().poll(cx),
        }
    }
}

impl ActorRuntime for TokioLocalRuntime {
    type SleepFuture = TokioSleepFuture;

    fn spawn_local<F>(&self, future: F)
    where
        F: Future<Output = ()> + 'static,
    {
        if let Some(gate) = &self.gate {
            let _ = gate.spawn_local(future);
            return;
        }
        tokio::task::spawn_local(future);
    }

    #[inline]
    fn need_preempt(&self) -> bool {
        false
    }

    #[inline]
    async fn yield_if_needed(&self) {
        let mut yielded = false;
        poll_fn(|cx| {
            if yielded {
                Poll::Ready(())
            } else {
                yielded = true;
                cx.waker().wake_by_ref();
                Poll::Pending
            }
        })
        .await;
    }

    #[inline]
    fn now(&self) -> Instant {
        let elapsed = tokio::time::Instant::now().saturating_duration_since(self.epoch);
        let nanos = u64::try_from(elapsed.as_nanos()).unwrap_or(u64::MAX);
        Instant::from_nanos(nanos)
    }

    #[inline]
    fn sleep(&self, duration: Duration) -> Self::SleepFuture {
        if duration.is_zero() {
            return TokioSleepFuture {
                state: TokioSleepState::Zero,
            };
        }
        TokioSleepFuture {
            state: TokioSleepState::Unpolled {
                deadline: tokio::time::Instant::now().checked_add(duration),
                duration,
            },
        }
    }
}

/// Races `fut` against a Tokio timer deadline, polling `fut` first so an
/// immediately ready future succeeds even when `duration` is zero.
pub(crate) async fn tokio_timeout<F: Future>(
    duration: Duration,
    fut: F,
) -> Result<F::Output, Duration> {
    let mut fut = pin!(fut);
    if duration.is_zero() {
        return poll_fn(|cx| match fut.as_mut().poll(cx) {
            Poll::Ready(val) => Poll::Ready(Ok(val)),
            Poll::Pending => Poll::Ready(Err(duration)),
        })
        .await;
    }
    let mut timer = pin!(tokio::time::sleep(duration));
    poll_fn(|cx| {
        if let Poll::Ready(val) = fut.as_mut().poll(cx) {
            return Poll::Ready(Ok(val));
        }
        if timer.as_mut().poll(cx).is_ready() {
            return Poll::Ready(Err(duration));
        }
        Poll::Pending
    })
    .await
}
