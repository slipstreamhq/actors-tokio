//! Cross-shard [`TestProbe<M>`] backed by [`actor_core::TestProbe`] with [`TokioAmbient`] timers.

use crate::runtime::TokioAmbient;

/// Cross-shard message-capture probe with Tokio ambient timeout helpers.
pub type TestProbe<M> = actor_core::TestProbe<M, TokioAmbient>;
