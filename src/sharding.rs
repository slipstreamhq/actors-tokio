//! Multi-shard per-entity actor routing ([`ShardRegion`], [`DirectShardTransport`],
//! [`ShardEndpoint`], [`ShardTransport`]) backed by [`actor_core::shared_sharding`].

pub use actor_core::ShardTransport;
use actor_core::{Actor, EntityConfig, HashPartitioner, PanicPolicy};

use crate::{runtime::TokioAmbient, system::LocalActorSystem};

/// In-process cross-shard [`ShardTransport`] backed by direct per-shard [`ShardEndpoint`]s.
pub type DirectShardTransport<Id, M> = actor_core::DirectShardTransport<Id, M, TokioAmbient>;

/// Shard-local entity host handle registered inside a [`DirectShardTransport`].
pub type ShardEndpoint<Id, M> = actor_core::ShardEndpoint<Id, M, TokioAmbient>;

/// Multi-shard per-entity routing region with Tokio ambient timers.
pub type ShardRegion<Id, M, T = DirectShardTransport<Id, M>, P = HashPartitioner> =
    actor_core::ShardRegion<Id, M, T, P>;

/// Spawns a shard-local entity host [`ShardEndpoint`] onto `system`.
pub fn spawn_shard_endpoint<Id, A, F>(
    system: &LocalActorSystem,
    config: EntityConfig,
    panic_policy: PanicPolicy,
    factory: F,
) -> ShardEndpoint<Id, A::Msg>
where
    Id: Ord + Clone + Send + 'static,
    A: Actor,
    A::Msg: Send,
    F: Fn(&Id) -> A + 'static,
{
    actor_core::spawn_shard_endpoint(system.as_ref(), config, panic_policy, factory)
}
