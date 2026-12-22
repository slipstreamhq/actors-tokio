//! Cross-shard typed service discovery ([`Receptionist`]) and dynamic [`GroupRouter`]
//! backed by [`actor_core::shared_receptionist`].

use crate::runtime::TokioAmbient;

/// Cross-shard typed service directory with Tokio ambient timers.
pub type Receptionist = actor_core::Receptionist<TokioAmbient>;

/// Dynamic routing handle backed by a [`Receptionist`] service listing.
pub type GroupRouter<M> = actor_core::GroupRouter<M, TokioAmbient>;
