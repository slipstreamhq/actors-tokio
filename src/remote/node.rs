//! Tokio [`ClusterNode`] thin wrapper over [`actor_core::cluster::ClusterNodeCore`]
//! plus local-disk [`LocalWalTabletTransfer`].

use core::{fmt, future::Future, hash::Hash, marker::PhantomData, ops::Deref, time::Duration};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
};

use actor_core::{
    Actor, AskError, Codec, DurableStateActor, DurableStateAdapter, DurableStateConfig,
    EntityConfig, EnvelopeRemoteCodec, HashPartitioner, JournalError, Partitioner,
    PersistenceConfig, PersistenceId, PersistentActor, PersistentActorAdapter, RegionId,
    RemoteCodec, RemoteMessage, StateStore, TabletId, TabletTable, TabletWalEntityTransfer,
    TopologyProvider, decode_tablet_state_batch, pack_tablet_state_batches,
    cluster::{
        BootstrapConfig, ClusterError, ClusterNodeCore, ClusterSingletonConfig,
        NoopTabletStateTransfer, RaftClusterConfig, TabletExportFuture, TabletImportFuture,
        TabletStateTransfer,
    },
};

use crate::{
    persistence::{LocalWalBundle, TokioSnapshotStore, TokioWal},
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

/// Peer-to-peer tablet state transfer adapter for local [`TokioWal`] +
/// [`TokioSnapshotStore`] persistent actor regions.
pub struct LocalWalTabletTransfer<S, Ext, Match> {
    extract: Ext,
    matches_tablet: Match,
    _marker: PhantomData<fn(&S)>,
}

impl<S, Ext, Match> fmt::Debug for LocalWalTabletTransfer<S, Ext, Match> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LocalWalTabletTransfer").finish()
    }
}

impl<S, Ext, Match> LocalWalTabletTransfer<S, Ext, Match>
where
    S: 'static,
    Ext: for<'a> Fn(&'a S) -> (&'a TokioWal, &'a TokioSnapshotStore) + Send + Sync + 'static,
    Match: Fn(&PersistenceId, TabletId, usize) -> bool + Send + Sync + 'static,
{
    /// Creates a [`LocalWalTabletTransfer`] extracting `(&TokioWal, &TokioSnapshotStore)`
    /// from shard state `S` and matching entities to tablets via `matches_tablet`.
    pub fn new(extract: Ext, matches_tablet: Match) -> Self {
        Self {
            extract,
            matches_tablet,
            _marker: PhantomData,
        }
    }
}

impl<S, Ext, Match> TabletStateTransfer<S> for LocalWalTabletTransfer<S, Ext, Match>
where
    S: 'static,
    Ext: for<'a> Fn(&'a S) -> (&'a TokioWal, &'a TokioSnapshotStore) + Send + Sync + 'static,
    Match: Fn(&PersistenceId, TabletId, usize) -> bool + Send + Sync + 'static,
{
    fn export_tablet<'a>(
        &'a self,
        state: &'a S,
        tablet: TabletId,
        num_tablets: usize,
        max_chunk_bytes: usize,
    ) -> TabletExportFuture<'a> {
        Box::pin(async move {
            let (wal, snapshots) = (self.extract)(state);
            let exported_snaps = snapshots
                .export_matching_snapshots(|pid| (self.matches_tablet)(pid, tablet, num_tablets))
                .await
                .map_err(|err| format!("snapshot export failed: {err}"))?;

            let mut snap_seq_by_pid: BTreeMap<String, u64> = BTreeMap::new();
            for snap in &exported_snaps {
                snap_seq_by_pid.insert(snap.persistence_id.clone(), snap.seq_nr);
            }

            let raw_wal_entities = wal
                .export_matching_entities(|pid| (self.matches_tablet)(pid, tablet, num_tablets))
                .await
                .map_err(|err| format!("WAL export failed: {err}"))?;

            let mut seen_pids = BTreeSet::new();
            let mut wal_entities = Vec::with_capacity(raw_wal_entities.len());
            for mut ent in raw_wal_entities {
                seen_pids.insert(ent.persistence_id.clone());
                let snap_seq = snap_seq_by_pid
                    .get(&ent.persistence_id)
                    .copied()
                    .unwrap_or(0);
                let effective_deleted_to = ent.deleted_to.max(snap_seq);
                ent.deleted_to = effective_deleted_to;
                ent.events.retain(|ev| ev.seq_nr > effective_deleted_to);
                wal_entities.push(ent);
            }

            for (pid, snap_seq) in snap_seq_by_pid {
                if !seen_pids.contains(&pid) && snap_seq > 0 {
                    wal_entities.push(TabletWalEntityTransfer {
                        persistence_id: pid,
                        deleted_to: snap_seq,
                        events: Vec::new(),
                    });
                }
            }

            pack_tablet_state_batches(exported_snaps, wal_entities, max_chunk_bytes)
                .map_err(|err| format!("tablet state batch pack failed: {err}"))
        })
    }

    fn import_tablet_chunk<'a>(
        &'a self,
        state: &'a S,
        _tablet: TabletId,
        chunk: Vec<u8>,
    ) -> TabletImportFuture<'a> {
        Box::pin(async move {
            let batch = decode_tablet_state_batch(&chunk)
                .map_err(|err| format!("tablet state batch decode failed: {err}"))?;
            let (wal, snapshots) = (self.extract)(state);
            for snap in batch.snapshots {
                let pid = PersistenceId::try_new(snap.persistence_id)
                    .map_err(|err| format!("invalid snapshot persistence id: {err}"))?;
                snapshots
                    .import_raw(&pid, snap.seq_nr, snap.timestamp_ns, &snap.payload)
                    .await
                    .map_err(|err| format!("snapshot import failed: {err}"))?;
            }
            for ent in batch.wal_entities {
                let pid = PersistenceId::try_new(ent.persistence_id)
                    .map_err(|err| format!("invalid WAL persistence id: {err}"))?;
                wal.import_entity_state(&pid, ent.deleted_to, ent.events)
                    .await
                    .map_err(|err| format!("WAL import failed: {err}"))?;
            }
            Ok(())
        })
    }
}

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
        let prefix = format!("{region_name}:");
        let transfer = LocalWalTabletTransfer::new(
            |bundle: &LocalWalBundle| (bundle.wal(), bundle.snapshots()),
            move |pid: &PersistenceId, tablet: TabletId, num_tablets: usize| {
                pid.as_str()
                    .strip_prefix(&prefix)
                    .and_then(|raw| raw.parse::<Id>().ok())
                    .is_some_and(|id| {
                        HashPartitioner.shard_for(&id, num_tablets).as_usize() == tablet.as_usize()
                    })
            },
        );
        let codec_for_factory = codec.clone();
        self.start_clustered_region_with_state_transfer(
            RegionId::from_name(region_name),
            topology,
            entity_config,
            HashPartitioner,
            codec.clone(),
            EnvelopeRemoteCodec::new(codec),
            move |local_sys| {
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
            move |id: &Id, bundle: &LocalWalBundle| {
                let journal = bundle.typed_journal::<P::Event, C>(codec_for_factory.clone());
                let snaps = bundle.typed_snapshots::<P::State, C>(codec_for_factory.clone());
                PersistentActorAdapter::new(factory(id), journal, snaps, persistence_config)
            },
            transfer,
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
        self.start_clustered_region_with_state_transfer(
            RegionId::from_name(region_name),
            topology,
            entity_config,
            HashPartitioner,
            codec.clone(),
            EnvelopeRemoteCodec::new(codec),
            store_init,
            move |id: &Id, store: &S| {
                DurableStateAdapter::new(factory(id), store.clone(), state_config)
            },
            NoopTabletStateTransfer,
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
