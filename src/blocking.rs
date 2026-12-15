//! Panic-safe blocking offload primitives bridging synchronous drivers, legacy FFI,
//! and CPU-bound closures onto Tokio's blocking thread pool without stalling a
//! `LocalSet` shard executor.

use std::{
    any::Any,
    fmt,
    marker::PhantomData,
    panic::{AssertUnwindSafe, catch_unwind},
    sync::Arc,
};

use actor_core::{Actor, ActorContext};

/// Error returned when an offloaded blocking closure panics or is cancelled on
/// Tokio's blocking pool.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum BlockingError {
    /// Blocking closure panicked with the extracted diagnostic message.
    Panicked(String),
    /// Blocking task was cancelled before completing.
    Cancelled,
}

impl fmt::Display for BlockingError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Panicked(msg) => write!(f, "blocking task panicked: {msg}"),
            Self::Cancelled => f.write_str("blocking task was cancelled"),
        }
    }
}

impl std::error::Error for BlockingError {}

/// Actor error returned by [`BlockingFnActor`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum BlockingActorError<E> {
    /// Domain error returned by the blocking closure.
    Actor(E),
    /// Blocking closure panicked on the blocking pool.
    Panicked(String),
    /// Blocking task was cancelled before completing.
    Cancelled,
}

impl<E: fmt::Display> fmt::Display for BlockingActorError<E> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Actor(err) => write!(f, "{err}"),
            Self::Panicked(msg) => write!(f, "blocking gateway panicked: {msg}"),
            Self::Cancelled => f.write_str("blocking gateway task was cancelled"),
        }
    }
}

impl<E: fmt::Debug + fmt::Display> std::error::Error for BlockingActorError<E> {}

fn extract_panic_message(payload: Box<dyn Any + Send>) -> String {
    if let Some(s) = payload.downcast_ref::<&str>() {
        (*s).to_owned()
    } else if let Some(s) = payload.downcast_ref::<String>() {
        s.clone()
    } else {
        String::from("non-string panic payload")
    }
}

/// Executes `work` on Tokio's blocking thread pool (`tokio::task::spawn_blocking`)
/// while catching panics cleanly into [`BlockingError`].
pub async fn run_blocking_catch<F, R>(work: F) -> Result<R, BlockingError>
where
    F: FnOnce() -> R + Send + 'static,
    R: Send + 'static,
{
    let handle = tokio::task::spawn_blocking(move || {
        catch_unwind(AssertUnwindSafe(work))
            .map_err(|payload| BlockingError::Panicked(extract_panic_message(payload)))
    });
    match handle.await {
        Ok(res) => res,
        Err(join_err) => {
            if join_err.is_panic() {
                Err(BlockingError::Panicked(extract_panic_message(
                    join_err.into_panic(),
                )))
            } else {
                Err(BlockingError::Cancelled)
            }
        }
    }
}

/// Gateway actor offloading every incoming message onto Tokio's blocking thread pool
/// with panic containment and mailbox backpressure.
pub struct BlockingFnActor<M, E, F> {
    handler: Arc<F>,
    _marker: PhantomData<fn(M) -> Result<(), E>>,
}

impl<M, E, F> fmt::Debug for BlockingFnActor<M, E, F> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("BlockingFnActor").finish_non_exhaustive()
    }
}

impl<M, E, F> BlockingFnActor<M, E, F>
where
    M: Send + 'static,
    E: fmt::Display + Send + 'static,
    F: Fn(M) -> Result<(), E> + Send + Sync + 'static,
{
    /// Constructs a [`BlockingFnActor`] wrapping `handler`.
    #[inline]
    pub fn new(handler: F) -> Self {
        Self::from_arc(Arc::new(handler))
    }

    /// Constructs a [`BlockingFnActor`] sharing a pre-wrapped `Arc<F>` (used by worker pools).
    #[inline]
    pub const fn from_arc(handler: Arc<F>) -> Self {
        Self {
            handler,
            _marker: PhantomData,
        }
    }
}

impl<M, E, F> Actor for BlockingFnActor<M, E, F>
where
    M: Send + 'static,
    E: fmt::Display + Send + 'static,
    F: Fn(M) -> Result<(), E> + Send + Sync + 'static,
{
    type Msg = M;
    type Error = BlockingActorError<E>;

    async fn handle(
        &mut self,
        msg: M,
        _ctx: &mut ActorContext<Self>,
    ) -> Result<(), BlockingActorError<E>> {
        let f = Arc::clone(&self.handler);
        match run_blocking_catch(move || f(msg)).await {
            Ok(Ok(())) => Ok(()),
            Ok(Err(err)) => Err(BlockingActorError::Actor(err)),
            Err(BlockingError::Panicked(msg)) => Err(BlockingActorError::Panicked(msg)),
            Err(BlockingError::Cancelled) => Err(BlockingActorError::Cancelled),
        }
    }
}
