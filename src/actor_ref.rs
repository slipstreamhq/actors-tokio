//! Cross-shard `Send + Sync` actor handles ([`ActorRef<M>`] and [`Recipient<M>`])
//! backed by [`actor_core::actor_ref`] with [`TokioAmbient`] timers.

use crate::runtime::TokioAmbient;

/// Cross-shard `Send + Sync + Clone` actor handle with Tokio ambient timers.
pub type ActorRef<M> = actor_core::ActorRef<M, TokioAmbient>;

/// Future returned by [`ActorRef::tell`] / [`Recipient::tell`].
pub type ActorSendFuture<'a, M> = actor_core::ActorSendFuture<'a, M>;

/// Protocol-adapting cross-shard recipient handle with Tokio ambient timers.
pub type Recipient<M> = actor_core::Recipient<M, TokioAmbient>;
