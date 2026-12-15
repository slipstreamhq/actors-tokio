//! Raft lease-fenced Cluster Singleton (`ClusterSingleton<M, MsgC>`).
//!
//! Unlike gossip-only "oldest member" singletons that can briefly double-activate
//! during asymmetric partitions, [`ClusterSingleton`] pins a single actor instance
//! to one virtual [`TabletId`] governed by [`RaftTopologyProvider`] (`H2-1`, `H2-2`,
//! `H2-4`):
//!
//! - **Strict single-owner exclusivity:** Only the node holding the current Raft
//!   lease epoch for `tablet_id` hosts the singleton actor.
//! - **Eager startup & failover:** With [`ClusterSingletonConfig::eager_start`]
//!   enabled (default), the singleton activates immediately on the owning node and
//!   automatically reactivates on the destination node upon graceful handoff
//!   ([`ClusterSingleton::transfer_to`]) or autonomous SBR failover.
//! - **Migration-transparent proxy:** [`ClusterSingleton::actor_ref`] returns a
//!   location-transparent [`ActorRef<M>`] that dynamically follows Raft migrations
//!   and failover without manual proxy reconstruction, using zero serialization on
//!   the local owner fast path.

use core::{fmt, future::Future, time::Duration};
use std::sync::Arc;

use actor_core::{
    Actor, AskError, EntityConfig, NodeId, Partitioner, RegionId, ReplyTo, ShardError, ShardId,
    TabletId, TabletOwner, TopologyProvider, UnitCodec,
};

use crate::{
    actor_ref::ActorRef,
    remote::{
        config::ClusterError,
        node::{ClusterNode, ClusteredShardRegion, NoopTabletStateTransfer, TabletStateTransfer},
        raft::RaftTopologyProvider,
    },
    system::LocalActorSystem,
};

/// Partitioner that maps every entity key onto one fixed virtual [`TabletId`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FixedTabletPartitioner(pub TabletId);

impl<Id> Partitioner<Id> for FixedTabletPartitioner {
    #[inline]
    fn shard_for(&self, _id: &Id, num_shards: usize) -> ShardId {
        assert!(num_shards > 0, "num_shards must be at least 1");
        ShardId((self.0.as_usize() % num_shards) as u16)
    }
}

/// Computes the canonical [`RegionId`] and deterministic default [`TabletId`] for
/// a named [`ClusterSingleton`] within a topology having `num_tablets` tablets.
pub fn singleton_tablet_id(
    name: &str,
    num_tablets: usize,
) -> Result<(RegionId, TabletId), ClusterError> {
    if name.is_empty() {
        return Err(ClusterError::InvalidConfig(String::from(
            "cluster singleton name must not be empty",
        )));
    }
    if num_tablets == 0 {
        return Err(ClusterError::InvalidConfig(String::from(
            "cluster topology must have at least 1 tablet",
        )));
    }
    let region_id = RegionId::from_name(&format!("__singleton__:{name}"));
    let tablet_id = TabletId(region_id.as_u32() % (num_tablets as u32));
    Ok((region_id, tablet_id))
}

/// Configuration for a Raft-fenced [`ClusterSingleton`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ClusterSingletonConfig {
    /// Entity mailbox, supervision, and optional passivation settings.
    pub entity: EntityConfig,
    /// When `true` (default), eagerly spawns the singleton on the owning node at
    /// startup and automatically reactivates it on the new owner after handoff or failover.
    pub eager_start: bool,
    /// Optional explicit virtual [`TabletId`] override (defaults to deterministic hash of `name`).
    pub tablet_id: Option<TabletId>,
}

impl Default for ClusterSingletonConfig {
    fn default() -> Self {
        Self {
            entity: EntityConfig::default(),
            eager_start: true,
            tablet_id: None,
        }
    }
}

impl ClusterSingletonConfig {
    /// Sets the underlying [`EntityConfig`] (mailbox, supervision, optional passivation).
    #[must_use]
    pub const fn with_entity_config(mut self, entity: EntityConfig) -> Self {
        self.entity = entity;
        self
    }

    /// Controls eager activation on start and upon Raft ownership handoff/failover.
    #[must_use]
    pub const fn with_eager_start(mut self, eager_start: bool) -> Self {
        self.eager_start = eager_start;
        self
    }

    /// Pins this singleton to an explicit [`TabletId`] within the Raft topology.
    #[must_use]
    pub const fn with_tablet_id(mut self, tablet_id: TabletId) -> Self {
        self.tablet_id = Some(tablet_id);
        self
    }
}

/// Location-transparent handle to a Raft-fenced Cluster Singleton actor (`H2-1`, `H2-2`).
///
/// Cloneable and `Send + Sync`; sends route zero-copy locally when this node owns
/// [`Self::tablet_id`] and over credit-backpressured peer-to-peer TCP otherwise,
/// retrying automatically across handoffs and SBR failover.
pub struct ClusterSingleton<M, MsgC> {
    name: Arc<str>,
    local_node: NodeId,
    region_id: RegionId,
    tablet_id: TabletId,
    raft: Arc<RaftTopologyProvider>,
    region: ClusteredShardRegion<(), M, UnitCodec, MsgC, FixedTabletPartitioner>,
}

impl<M, MsgC> Clone for ClusterSingleton<M, MsgC> {
    #[inline]
    fn clone(&self) -> Self {
        Self {
            name: Arc::clone(&self.name),
            local_node: self.local_node,
            region_id: self.region_id,
            tablet_id: self.tablet_id,
            raft: Arc::clone(&self.raft),
            region: self.region.clone(),
        }
    }
}

impl<M, MsgC> fmt::Debug for ClusterSingleton<M, MsgC> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ClusterSingleton")
            .field("name", &self.name)
            .field("region_id", &self.region_id)
            .field("tablet_id", &self.tablet_id)
            .field("owner", &self.owner())
            .finish()
    }
}

impl<M, MsgC> ClusterSingleton<M, MsgC> {
    /// Returns this singleton's logical cluster name.
    #[inline]
    pub fn name(&self) -> &str {
        &self.name
    }

    /// Returns the internal [`RegionId`] backing this singleton.
    #[inline]
    pub const fn region_id(&self) -> RegionId {
        self.region_id
    }

    /// Returns the virtual [`TabletId`] whose Raft lease governs singleton exclusivity.
    #[inline]
    pub const fn tablet_id(&self) -> TabletId {
        self.tablet_id
    }

    /// Returns the current Raft-committed [`TabletOwner`] hosting this singleton.
    #[inline]
    pub fn owner(&self) -> Option<TabletOwner> {
        self.raft.owner(self.tablet_id)
    }

    /// Returns `true` if this local cluster node currently owns the singleton's lease.
    #[inline]
    pub fn is_local_owner(&self) -> bool {
        self.owner().is_some_and(|o| o.node == self.local_node)
    }
}

impl<M, MsgC> ClusterSingleton<M, MsgC>
where
    M: Send + 'static,
    MsgC: actor_core::RemoteCodec<M>,
{
    /// Returns a migration-transparent [`ActorRef<M>`] proxy targeting this singleton.
    ///
    /// Every `tell`, `ask`, and `ask_timeout` sent through the returned [`ActorRef<M>`]
    /// consults the live Raft topology table and automatically follows graceful handoffs
    /// and SBR failover across cluster nodes.
    pub fn actor_ref(&self) -> ActorRef<M> {
        self.region.transport().entity_proxy_ref(self.tablet_id, ())
    }

    /// Sends `msg` to the cluster singleton with end-to-end credit backpressure and
    /// automatic fencing-epoch retry across migrations.
    pub async fn tell(&self, msg: M) -> Result<(), ShardError<M>> {
        self.region.tell((), msg).await
    }

    /// Attempts to send `msg` to the cluster singleton without awaiting backpressure.
    pub async fn try_tell(&self, msg: M) -> Result<(), ShardError<M>> {
        self.region.try_tell((), msg).await
    }

    /// Sends a request to the cluster singleton and awaits its typed reply (`ReplyTo<R>`).
    pub async fn ask<R, F>(&self, make_msg: F) -> Result<R, AskError>
    where
        R: Send + 'static,
        F: FnOnce(ReplyTo<R>) -> M,
    {
        self.region.ask((), make_msg).await
    }

    /// Sends a request to the cluster singleton and awaits its typed reply within `duration`.
    pub async fn ask_timeout<R, F>(&self, duration: Duration, make_msg: F) -> Result<R, AskError>
    where
        R: Send + 'static,
        F: FnOnce(ReplyTo<R>) -> M,
    {
        self.region.ask_timeout((), duration, make_msg).await
    }

    /// Ensures the singleton is activated on its current owner and returns a reference to it.
    pub async fn ensure_started(&self) -> Result<ActorRef<M>, ShardError<()>> {
        self.region.entity_ref(()).await
    }

    /// Performs a graceful, two-phase lease-fenced handoff (`H2-1`, `H2-2`) of this
    /// singleton to `(to_node, to_shard)`, streaming any configured local-NVMe
    /// [`TabletStateTransfer`] state before activating the new owner.
    ///
    /// Returns the committed [`TabletOwner`] immediately if already owned by `(to_node, to_shard)`.
    pub async fn transfer_to(
        &self,
        to_node: NodeId,
        to_shard: ShardId,
    ) -> Result<TabletOwner, ClusterError> {
        let draining = self
            .raft
            .draining_tablets()
            .iter()
            .any(|m| m.tablet == self.tablet_id);
        if !draining
            && let Some(cur) = self.owner()
            && cur.node == to_node
            && cur.shard == to_shard
        {
            return Ok(cur);
        }
        self.raft
            .migrate_tablet(self.tablet_id, to_node, to_shard)
            .await
    }
}

impl ClusterNode {
    /// Starts a Raft-fenced [`ClusterSingleton`] hosted by whichever node owns its
    /// virtual tablet in `raft` (`H2-1`, `H2-2`, `H2-4`).
    ///
    /// Call this on every participating cluster node with the same `name`, `raft`
    /// provider, and `config` so any node can host or fail over the singleton cleanly.
    pub async fn start_cluster_singleton<A, MsgC, F>(
        &self,
        name: &str,
        raft: Arc<RaftTopologyProvider>,
        config: ClusterSingletonConfig,
        msg_codec: MsgC,
        factory: F,
    ) -> Result<ClusterSingleton<A::Msg, MsgC>, ClusterError>
    where
        A: Actor,
        A::Msg: Send,
        MsgC: actor_core::RemoteCodec<A::Msg>,
        F: Fn() -> A + Send + Sync + 'static,
    {
        let factory = Arc::new(factory);
        self.start_cluster_singleton_with_state_transfer(
            name,
            raft,
            config,
            msg_codec,
            |_sys| async { Ok::<(), ClusterError>(()) },
            move |_state| factory(),
            NoopTabletStateTransfer,
        )
        .await
    }

    /// Starts a Raft-fenced [`ClusterSingleton`] with async per-shard `!Send` state
    /// initialization and optional local-NVMe [`TabletStateTransfer`] (e.g.,
    /// [`crate::LocalWalTabletTransfer`] for a durable [`crate::PersistentActor`] singleton).
    #[allow(clippy::too_many_arguments)]
    pub async fn start_cluster_singleton_with_state_transfer<A, S, Init, InitFut, MsgC, F, T, E>(
        &self,
        name: &str,
        raft: Arc<RaftTopologyProvider>,
        config: ClusterSingletonConfig,
        msg_codec: MsgC,
        init_shard: Init,
        factory: F,
        state_transfer: T,
    ) -> Result<ClusterSingleton<A::Msg, MsgC>, ClusterError>
    where
        A: Actor,
        A::Msg: Send,
        S: 'static,
        E: fmt::Display + Send + 'static,
        Init: Fn(LocalActorSystem) -> InitFut + Send + Sync + 'static,
        InitFut: Future<Output = Result<S, E>> + 'static,
        MsgC: actor_core::RemoteCodec<A::Msg>,
        F: Fn(&S) -> A + Send + Sync + 'static,
        T: TabletStateTransfer<S>,
    {
        let num_tablets = raft.num_tablets();
        let (region_id, default_tablet) = singleton_tablet_id(name, num_tablets)?;
        let tablet_id = match config.tablet_id {
            Some(explicit) => {
                if explicit.as_usize() >= num_tablets {
                    return Err(ClusterError::InvalidConfig(format!(
                        "singleton tablet {explicit} out of range for {num_tablets} tablets"
                    )));
                }
                explicit
            }
            None => default_tablet,
        };

        let topology: Arc<dyn TopologyProvider> = raft.clone();
        let eager_entity = config.eager_start.then_some((tablet_id, ()));
        let region = self
            .start_clustered_region_internal(
                region_id,
                topology,
                config.entity,
                FixedTabletPartitioner(tablet_id),
                UnitCodec,
                msg_codec,
                init_shard,
                move |_: &(), shard_state: &S| factory(shard_state),
                state_transfer,
                eager_entity,
            )
            .await?;

        Ok(ClusterSingleton {
            name: Arc::from(name),
            local_node: self.node_id(),
            region_id,
            tablet_id,
            raft,
            region,
        })
    }
}
