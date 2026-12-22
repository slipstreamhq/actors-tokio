//! Read-mostly zero-atomic [`PersistentTerm<T>`] and [`LocalTermReader<T>`]
//! backed by [`actor_core::persistent_term`], plus [`SharedHeirSlot`] / [`SharedHeirGuard`].

pub use actor_core::{LocalTermReader, SharedHeirGuard, SharedHeirSlot};

use crate::runtime::TokioLocalRuntime;

/// Read-mostly cross-shard value mirrored onto every Tokio shard for zero-atomic reads.
pub type PersistentTerm<T> = actor_core::PersistentTerm<T, TokioLocalRuntime>;
