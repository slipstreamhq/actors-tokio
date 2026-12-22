//! Cross-shard typed topic pub/sub [`EventBus`] backed by [`actor_core::EventBus`].

use crate::runtime::TokioAmbient;

/// Cross-shard typed topic pub/sub bus with Tokio ambient timers.
pub type EventBus = actor_core::EventBus<TokioAmbient>;
