//! Tokio `LocalSet` / `LocalRuntime` implementation of [`ActorRuntime`] and
//! [`GatedActorRuntime`] with cooperative yielding, paused-time-compatible timers,
//! and [`TaskGate`]-tracked graceful shutdown.

use core::{
    fmt,
    future::{Future, poll_fn},
    pin::Pin,
    task::{Context, Poll},
    time::Duration,
};

pub use actor_core::runtime::TaskGate;
use actor_core::{
    ActorRuntime, Instant, PanicPolicy, StdPanicBoundary,
    runtime::{AmbientTimer, GateGuard, GatedActorRuntime},
};

/// Zero-sized ambient timer marker using [`TokioSleepFuture`] for
/// `ActorRef::ask_timeout`, `ShardRegion::ask_timeout`, and `TestProbe::recv_timeout`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub struct TokioAmbient;

impl AmbientTimer for TokioAmbient {
    type SleepFuture = TokioSleepFuture;

    #[inline]
    fn sleep(duration: Duration) -> Self::SleepFuture {
        TokioSleepFuture::new(duration)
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

impl TokioSleepFuture {
    #[inline]
    fn new(duration: Duration) -> Self {
        if duration.is_zero() {
            return Self {
                state: TokioSleepState::Zero,
            };
        }
        Self {
            state: TokioSleepState::Unpolled {
                deadline: tokio::time::Instant::now().checked_add(duration),
                duration,
            },
        }
    }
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
            let _ = gate.spawn_with(future, |boxed| {
                tokio::task::spawn_local(boxed);
            });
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
        TokioSleepFuture::new(duration)
    }
}

impl GatedActorRuntime for TokioLocalRuntime {
    type Gate = TaskGate;
    type Guard = Option<GateGuard>;
    type Timer = TokioAmbient;
    type Boundary = StdPanicBoundary;

    fn new_gated() -> (Self, Self::Gate) {
        let gate = TaskGate::new();
        let runtime = Self::with_gate(Some(gate.clone()));
        (runtime, gate)
    }

    #[inline]
    fn try_acquire_guard(&self) -> Option<Self::Guard> {
        match &self.gate {
            Some(gate) => gate.try_acquire_guard().map(Some),
            None => Some(None),
        }
    }

    #[inline]
    fn spawn_unguarded<F>(&self, future: F)
    where
        F: Future<Output = ()> + 'static,
    {
        tokio::task::spawn_local(future);
    }

    #[inline]
    fn boundary(&self, policy: PanicPolicy) -> Self::Boundary {
        StdPanicBoundary::new(policy)
    }
}
