//! Tokio [`ClusterNode`] thin wrapper over [`actor_core::cluster::ClusterNodeCore`]
//! plus local-disk [`LocalWalTabletTransfer`].

use core::{fmt, future::Future, hash::Hash, ops::Deref, time::Duration};
use std::sync::Arc;

use actor_core::{
    Actor, AskError, Codec, DurableStateActor, DurableStateConfig, EntityConfig,
    EnvelopeRemoteCodec, HashPartitioner, JournalError, Partitioner, PersistenceConfig,
    PersistentActor, RegionId, RemoteCodec, RemoteMessage, StateStore, TabletTable,
    TopologyProvider,
    cluster::{
        BootstrapConfig, ClusterError, ClusterNodeCore, ClusterSingletonConfig, RaftClusterConfig,
        TabletStateTransfer,
    },
};

use crate::{
    persistence::{LocalWalBundle, TokioWalBackend},
    remote::{
        config::ClusterConfig,
        driver::{TokioClusterDriver, TokioRaftStateStorage},
    },
    runtime::TokioLocalRuntime,
    sharded::{ShardedSystem, ShardedSystemBuilder},
    system::LocalActorSystem,
};

/// Symmetric Raft-backed [`TopologyProvider`] for Tokio cluster nodes.
pub type RaftTopologyProvider =
    actor_core::cluster::RaftTopologyProvider<TokioLocalRuntime, TokioClusterDriver>;

/// AP SWIM/gossip hash-ring [`TopologyProvider`] for Tokio cluster nodes.
pub type GossipRingTopologyProvider =
    actor_core::cluster::GossipRingTopologyProvider<TokioLocalRuntime, TokioClusterDriver>;

/// Raft lease-fenced Cluster Singleton handle for Tokio cluster nodes.
pub type ClusterSingleton<M, MsgC> =
    actor_core::cluster::ClusterSingleton<M, MsgC, TokioLocalRuntime, TokioClusterDriver>;

/// Masterless virtual-tablet [`crate::ShardTransport`] for Tokio cluster nodes.
pub type RemoteShardTransport<Id, M, IdC, MsgC> =
    actor_core::cluster::RemoteShardTransport<Id, M, IdC, MsgC, TokioLocalRuntime, TokioClusterDriver>;

/// Clustered [`crate::ShardRegion`] alias over [`RemoteShardTransport`].
pub type ClusteredShardRegion<Id, M, IdC, MsgC, P = HashPartitioner> =
    actor_core::cluster::ClusteredShardRegion<
        Id,
        M,
        IdC,
        MsgC,
        TokioLocalRuntime,
        TokioClusterDriver,
        P,
    >;

/// Cheap, cloneable (`Send + Sync`) cluster observability handle.
pub type ClusterObserverHandle =
    actor_core::cluster::ClusterObserverHandle<TokioLocalRuntime, TokioClusterDriver>;

/// Lightweight, cloneable cluster topic & CRDT publisher registered on every shard.
pub type ClusterPublisher =
    actor_core::cluster::ClusterPublisher<TokioLocalRuntime, TokioClusterDriver>;

/// Cluster-wide dynamic group router backed by [`ClusterNode`].
pub type ClusterGroupRouter<M, C> =
    actor_core::cluster::ClusterGroupRouter<M, C, TokioLocalRuntime, TokioClusterDriver>;

/// Peer-to-peer tablet state transfer adapter for local [`crate::TokioWal`] +
/// [`crate::TokioSnapshotStore`] persistent actor regions.
pub type LocalWalTabletTransfer<S, Ext, Match> =
    actor_core::cluster::LocalWalTabletTransfer<TokioWalBackend, S, Ext, Match>;

/// Running multi-shard Tokio peer-to-peer cluster node delegating protocol orchestration
/// to [`ClusterNodeCore`] while managing the underlying [`ShardedSystem`] OS thread pool.
#[derive(Debug)]
pub struct ClusterNode {
    core: ClusterNodeCore<TokioLocalRuntime, TokioClusterDriver>,
    system: Option<ShardedSystem>,
}

impl Deref for ClusterNode {
    type Target = ClusterNodeCore<TokioLocalRuntime, TokioClusterDriver>;

    #[inline]
    fn deref(&self) -> &Self::Target {
        &self.core
    }
}

impl ClusterNode {
    /// Starts a peer-to-peer [`ClusterNode`] from `builder` using `config`.
    pub async fn start(
        builder: ShardedSystemBuilder,
        config: ClusterConfig,
    ) -> Result<Self, ClusterError> {
        let (core_cfg, transport) = config.into_core_and_transport();
        core_cfg.validate_transport(&transport.capabilities())?;
        let system = builder
            .node(core_cfg.node_id)
            .start()
            .map_err(ClusterError::from)?;
        let driver = TokioClusterDriver::new(transport);
        let core = ClusterNodeCore::start(system.core().clone(), core_cfg, driver).await?;
        Ok(Self {
            core,
            system: Some(system),
        })
    }

    /// Borrows the underlying [`ShardedSystem`].
    #[inline]
    pub fn system(&self) -> &ShardedSystem {
        self.system.as_ref().expect("ClusterNode system present")
    }

    /// Runs `init` once on every shard and registers the returned `!Send` service `T`.
    pub async fn provide_shard_service<T, Init, InitFut, E>(
        &self,
        init: Init,
    ) -> Result<(), Result<E, AskError>>
    where
        T: 'static,
        E: Send + 'static,
        Init: Fn(LocalActorSystem) -> InitFut + Send + Sync + 'static,
        InitFut: Future<Output = Result<T, E>> + 'static,
    {
        self.core
            .provide_shard_service(move |sys| init(LocalActorSystem::from_core(sys)))
            .await
    }

    /// Starts the Shard 0 symmetric Raft topology driver, automatically attaching
    /// [`TokioRaftStateStorage`] whenever `config.state_dir` is set.
    pub async fn start_raft_topology(
        &self,
        mut config: RaftClusterConfig,
    ) -> Result<Arc<RaftTopologyProvider>, ClusterError> {
        if config.storage.is_none()
            && let Some(ref dir) = config.state_dir
        {
            config.storage = Some(Arc::new(TokioRaftStateStorage::new(dir.clone())));
        }
        self.core.start_raft_topology(config).await
    }

    /// Dynamically bootstraps or joins a symmetric Raft topology cluster, automatically
    /// attaching [`TokioRaftStateStorage`] whenever `config.state_dir` is set.
    pub async fn bootstrap_raft_topology(
        &self,
        mut config: BootstrapConfig,
    ) -> Result<Arc<RaftTopologyProvider>, ClusterError> {
        if config.storage.is_none()
            && let Some(ref dir) = config.state_dir
        {
            config.storage = Some(Arc::new(TokioRaftStateStorage::new(dir.clone())));
        }
        self.core.bootstrap_raft_topology(config).await
    }

    /// Starts a clustered [`crate::ShardRegion`] with shard-local `!Send` state initialization.
    #[allow(clippy::too_many_arguments)]
    pub async fn start_clustered_region_with_shard_state<
        Id,
        A,
        S,
        Init,
        InitFut,
        IdC,
        MsgC,
        F,
        E,
    >(
        &self,
        region_id: RegionId,
        table: TabletTable,
        config: EntityConfig,
        id_codec: IdC,
        msg_codec: MsgC,
        init_shard: Init,
        factory: F,
    ) -> Result<ClusteredShardRegion<Id, A::Msg, IdC, MsgC>, ClusterError>
    where
        Id: Ord + Hash + Clone + Send + Sync + 'static,
        A: Actor,
        A::Msg: Send,
        S: 'static,
        E: fmt::Display + Send + 'static,
        Init: Fn(LocalActorSystem) -> InitFut + Send + Sync + 'static,
        InitFut: Future<Output = Result<S, E>> + 'static,
        IdC: Codec<Id> + Send + Sync + 'static,
        MsgC: RemoteCodec<A::Msg>,
        F: Fn(&Id, &S) -> A + Send + Sync + 'static,
    {
        self.core
            .start_clustered_region_with_shard_state(
                region_id,
                table,
                config,
                id_codec,
                msg_codec,
                move |sys| init_shard(LocalActorSystem::from_core(sys)),
                factory,
            )
            .await
    }

    /// Starts a clustered [`crate::ShardRegion`] with custom [`Partitioner`] and shard-local `!Send` state.
    #[allow(clippy::too_many_arguments)]
    pub async fn start_clustered_region_with_shard_state_and_partitioner<
        Id,
        A,
        S,
        Init,
        InitFut,
        IdC,
        MsgC,
        F,
        P,
        E,
    >(
        &self,
        region_id: RegionId,
        table: TabletTable,
        config: EntityConfig,
        partitioner: P,
        id_codec: IdC,
        msg_codec: MsgC,
        init_shard: Init,
        factory: F,
    ) -> Result<ClusteredShardRegion<Id, A::Msg, IdC, MsgC, P>, ClusterError>
    where
        Id: Ord + Clone + Send + Sync + 'static,
        A: Actor,
        A::Msg: Send,
        S: 'static,
        E: fmt::Display + Send + 'static,
        Init: Fn(LocalActorSystem) -> InitFut + Send + Sync + 'static,
        InitFut: Future<Output = Result<S, E>> + 'static,
        IdC: Codec<Id> + Send + Sync + 'static,
        MsgC: RemoteCodec<A::Msg>,
        F: Fn(&Id, &S) -> A + Send + Sync + 'static,
        P: Partitioner<Id> + Send + Sync,
    {
        self.core
            .start_clustered_region_with_shard_state_and_partitioner(
                region_id,
                table,
                config,
                partitioner,
                id_codec,
                msg_codec,
                move |sys| init_shard(LocalActorSystem::from_core(sys)),
                factory,
            )
            .await
    }

    /// Starts a clustered [`crate::ShardRegion`] backed by a pluggable [`TopologyProvider`].
    #[allow(clippy::too_many_arguments)]
    pub async fn start_clustered_region_with_topology<
        Id,
        A,
        S,
        Init,
        InitFut,
        IdC,
        MsgC,
        F,
        P,
        E,
    >(
        &self,
        region_id: RegionId,
        topology: Arc<dyn TopologyProvider>,
        config: EntityConfig,
        partitioner: P,
        id_codec: IdC,
        msg_codec: MsgC,
        init_shard: Init,
        factory: F,
    ) -> Result<ClusteredShardRegion<Id, A::Msg, IdC, MsgC, P>, ClusterError>
    where
        Id: Ord + Clone + Send + Sync + 'static,
        A: Actor,
        A::Msg: Send,
        S: 'static,
        E: fmt::Display + Send + 'static,
        Init: Fn(LocalActorSystem) -> InitFut + Send + Sync + 'static,
        InitFut: Future<Output = Result<S, E>> + 'static,
        IdC: Codec<Id> + Send + Sync + 'static,
        MsgC: RemoteCodec<A::Msg>,
        F: Fn(&Id, &S) -> A + Send + Sync + 'static,
        P: Partitioner<Id> + Send + Sync,
    {
        self.core
            .start_clustered_region_with_topology(
                region_id,
                topology,
                config,
                partitioner,
                id_codec,
                msg_codec,
                move |sys| init_shard(LocalActorSystem::from_core(sys)),
                factory,
            )
            .await
    }

    /// Starts a clustered [`crate::ShardRegion`] with shard-local `!Send` state and peer-to-peer
    /// [`TabletStateTransfer`].
    #[allow(clippy::too_many_arguments)]
    pub async fn start_clustered_region_with_state_transfer<
        Id,
        A,
        S,
        Init,
        InitFut,
        IdC,
        MsgC,
        F,
        P,
        T,
        E,
    >(
        &self,
        region_id: RegionId,
        topology: Arc<dyn TopologyProvider>,
        config: EntityConfig,
        partitioner: P,
        id_codec: IdC,
        msg_codec: MsgC,
        init_shard: Init,
        factory: F,
        transfer: T,
    ) -> Result<ClusteredShardRegion<Id, A::Msg, IdC, MsgC, P>, ClusterError>
    where
        Id: Ord + Clone + Send + Sync + 'static,
        A: Actor,
        A::Msg: Send,
        S: 'static,
        E: fmt::Display + Send + 'static,
        Init: Fn(LocalActorSystem) -> InitFut + Send + Sync + 'static,
        InitFut: Future<Output = Result<S, E>> + 'static,
        IdC: Codec<Id> + Clone + Send + Sync + 'static,
        MsgC: RemoteCodec<A::Msg> + Clone + Send + Sync + 'static,
        F: Fn(&Id, &S) -> A + Send + Sync + 'static,
        P: Partitioner<Id> + Send + Sync,
        T: TabletStateTransfer<S>,
    {
        self.core
            .start_clustered_region_with_state_transfer(
                region_id,
                topology,
                config,
                partitioner,
                id_codec,
                msg_codec,
                move |sys| init_shard(LocalActorSystem::from_core(sys)),
                factory,
                transfer,
            )
            .await
    }

    /// Starts a masterless clustered event-sourced [`PersistentActor`] region backed
    /// transparently by per-shard local `TokioWal` + `TokioSnapshotStore` and
    /// [`LocalWalTabletTransfer`].
    #[allow(clippy::too_many_arguments)]
    pub async fn start_persistent_region<Id, Tell, Req, Resp, P, C, F>(
        &self,
        region_name: &str,
        topology: Arc<dyn TopologyProvider>,
        entity_config: EntityConfig,
        persistence_config: PersistenceConfig,
        codec: C,
        factory: F,
    ) -> Result<
        ClusteredShardRegion<Id, RemoteMessage<Tell, Req, Resp>, C, EnvelopeRemoteCodec<C>>,
        ClusterError,
    >
    where
        Id: Ord + Hash + fmt::Display + core::str::FromStr + Clone + Send + Sync + 'static,
        Tell: Send + 'static,
        Req: Send + 'static,
        Resp: Send + 'static,
        P: PersistentActor<Command = RemoteMessage<Tell, Req, Resp>>,
        C: Codec<Id>
            + Codec<Tell>
            + Codec<Req>
            + Codec<Resp>
            + Codec<P::Event>
            + Codec<P::State>
            + Clone
            + Send
            + Sync
            + 'static,
        F: Fn(&Id) -> P + Send + Sync + 'static,
    {
        let wal_cfg = self
            .system()
            .local_wal_config()
            .map(|(dir, cfg)| (dir.clone(), cfg));
        self.core
            .start_persistent_region(
                region_name,
                topology,
                entity_config,
                persistence_config,
                codec,
                move |sys| {
                    let local_sys = LocalActorSystem::from_core(sys);
                    let wal_cfg = wal_cfg.clone();
                    async move {
                        if let Some((dir, cfg)) = wal_cfg {
                            local_sys.ensure_local_wal(&dir, cfg).await
                        } else if let Some(bundle) = local_sys.service::<LocalWalBundle>() {
                            Ok((*bundle).clone())
                        } else {
                            Err(JournalError::Io(String::from(
                                "no persistence backend configured — call ShardedSystem::builder(...).with_local_wal(dir, wal_config) first",
                            )))
                        }
                    }
                },
                factory,
            )
            .await
    }

    /// Starts a masterless clustered [`DurableStateActor`] region backed by any shared external
    /// [`StateStore<Id, D::State>`].
    #[allow(clippy::too_many_arguments)]
    pub async fn start_state_region<Id, Tell, Req, Resp, D, S, C, InitErr, SF, SFut, F>(
        &self,
        region_name: &str,
        topology: Arc<dyn TopologyProvider>,
        entity_config: EntityConfig,
        state_config: DurableStateConfig,
        codec: C,
        store_init: SF,
        factory: F,
    ) -> Result<
        ClusteredShardRegion<Id, RemoteMessage<Tell, Req, Resp>, C, EnvelopeRemoteCodec<C>>,
        ClusterError,
    >
    where
        Id: Ord + Hash + Clone + Send + Sync + 'static,
        Tell: Send + 'static,
        Req: Send + 'static,
        Resp: Send + 'static,
        D: DurableStateActor<Id = Id, Msg = RemoteMessage<Tell, Req, Resp>>,
        S: StateStore<Id, D::State> + Clone + 'static,
        C: Codec<Id> + Codec<Tell> + Codec<Req> + Codec<Resp> + Clone + Send + Sync + 'static,
        InitErr: fmt::Display + Send + 'static,
        SFut: Future<Output = Result<S, InitErr>> + 'static,
        SF: Fn(LocalActorSystem) -> SFut + Send + Sync + 'static,
        F: Fn(&Id) -> D + Send + Sync + 'static,
    {
        self.core
            .start_state_region(
                region_name,
                topology,
                entity_config,
                state_config,
                codec,
                move |sys| store_init(LocalActorSystem::from_core(sys)),
                factory,
            )
            .await
    }

    /// Starts a Raft lease-fenced Cluster Singleton with shard-local `!Send` state and
    /// [`TabletStateTransfer`].
    #[allow(clippy::too_many_arguments)]
    pub async fn start_cluster_singleton_with_state_transfer<
        A,
        S,
        Init,
        InitFut,
        MsgC,
        F,
        T,
        E,
    >(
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
        MsgC: RemoteCodec<A::Msg>,
        F: Fn(&S) -> A + Send + Sync + 'static,
        T: TabletStateTransfer<S>,
    {
        self.core
            .start_cluster_singleton_with_state_transfer(
                name,
                raft,
                config,
                msg_codec,
                move |sys| init_shard(LocalActorSystem::from_core(sys)),
                factory,
                state_transfer,
            )
            .await
    }

    /// Gracefully shuts down cluster transport and all Tokio shard threads.
    pub async fn shutdown(self) {
        self.shutdown_timeout(Duration::from_secs(5)).await;
    }

    /// Gracefully shuts down cluster transport and all Tokio shard threads with `grace_period`.
    pub async fn shutdown_timeout(mut self, grace_period: Duration) {
        self.core.shutdown_transport();
        if let Some(sys) = self.system.take() {
            sys.shutdown_timeout(grace_period).await;
        }
    }
}

impl Drop for ClusterNode {
    fn drop(&mut self) {
        self.core.shutdown_transport();
    }
}
