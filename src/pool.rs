//! Supervised worker pools ([`PoolConfig`] and [`PoolRouter<M>`])
//! backed by [`actor_core::pool`].

pub use actor_core::PoolConfig;

use crate::runtime::TokioAmbient;

/// Supervised dynamic worker pool router over Tokio shards.
pub type PoolRouter<M> = actor_core::PoolRouter<M, TokioAmbient>;
