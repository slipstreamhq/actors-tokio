//! Tokio multi-shard and shard-local demand-driven streaming pipelines
//! backed by [`actor_core::stream_sharded`].

use core::future::Future;

use actor_core::{
    AskError, AsyncOrder, AsyncStageMapper, BatchAcknowledger, BatchConfig, LocalPipelineHandle,
    ShardId, SharedSourceExt, StageBatchSink, StageConfig, StageMsg, StageProcessor, StageProducer,
    StreamSource, SyncFlow, WindowAggregator, WindowConfig, WindowedOutput,
};
pub use actor_core::{
    SharedKillSwitch, SharedQueueOfferFuture, SharedQueueProducer, SharedSourceQueue,
    shared_source_queue,
};

use crate::{
    actor_ref::ActorRef, runtime::TokioAmbient, sharded::ShardedSystem, system::LocalActorSystem,
};

/// Cross-shard `Send + Sync` handle controlling a multi-core demand-driven streaming pipeline.
pub type PipelineHandle = actor_core::PipelineHandle<TokioAmbient>;

impl ShardedSystem {
    /// Spawns a 2-stage demand-driven pipeline (`Producer -> BatchSink`) across shards.
    #[allow(clippy::too_many_arguments)]
    pub async fn spawn_pipeline_2<P, S, Ack, PF, SF>(
        &self,
        producer_shard: ShardId,
        sink_shard: ShardId,
        producer_factory: PF,
        sink_factory: SF,
        producer_config: StageConfig,
        batch_config: BatchConfig,
    ) -> Result<PipelineHandle, AskError>
    where
        P: StageProducer,
        P::Item: Send,
        P::Ack: Send,
        S: StageBatchSink<Item = P::Item>,
        Ack: BatchAcknowledger<P::Ack>,
        PF: FnOnce(&LocalActorSystem) -> P + Send + 'static,
        SF: FnOnce(&LocalActorSystem) -> (S, Ack) + Send + 'static,
    {
        self.core()
            .spawn_pipeline_2(
                producer_shard,
                sink_shard,
                move |sys| producer_factory(&LocalActorSystem::from_core(sys.clone())),
                move |sys| sink_factory(&LocalActorSystem::from_core(sys.clone())),
                producer_config,
                batch_config,
            )
            .await
    }

    /// Spawns a 3-stage demand-driven pipeline (`Producer -> Processor -> BatchSink`) across shards.
    #[allow(clippy::too_many_arguments)]
    pub async fn spawn_pipeline_3<P, Pr, S, Ack, PF, PrF, SF>(
        &self,
        producer_shard: ShardId,
        processor_shard: ShardId,
        sink_shard: ShardId,
        producer_factory: PF,
        processor_factory: PrF,
        sink_factory: SF,
        producer_config: StageConfig,
        processor_config: StageConfig,
        batch_config: BatchConfig,
    ) -> Result<PipelineHandle, AskError>
    where
        P: StageProducer,
        P::Item: Send,
        P::Ack: Send,
        Pr: StageProcessor<In = P::Item, Ack = P::Ack>,
        Pr::Out: Send,
        S: StageBatchSink<Item = Pr::Out>,
        Ack: BatchAcknowledger<P::Ack>,
        PF: FnOnce(&LocalActorSystem) -> P + Send + 'static,
        PrF: FnOnce(&LocalActorSystem) -> Pr + Send + 'static,
        SF: FnOnce(&LocalActorSystem) -> (S, Ack) + Send + 'static,
    {
        self.core()
            .spawn_pipeline_3(
                producer_shard,
                processor_shard,
                sink_shard,
                move |sys| producer_factory(&LocalActorSystem::from_core(sys.clone())),
                move |sys| processor_factory(&LocalActorSystem::from_core(sys.clone())),
                move |sys| sink_factory(&LocalActorSystem::from_core(sys.clone())),
                producer_config,
                processor_config,
                batch_config,
            )
            .await
    }

    /// Spawns a bounded-concurrency async-map pipeline (`Producer -> MapAsync -> BatchSink`).
    #[allow(clippy::too_many_arguments)]
    pub async fn spawn_map_async_pipeline<P, M, S, Ack, PF, MF, SF>(
        &self,
        producer_shard: ShardId,
        mapper_shard: ShardId,
        sink_shard: ShardId,
        producer_factory: PF,
        mapper_factory: MF,
        sink_factory: SF,
        parallelism: usize,
        order: AsyncOrder,
        producer_config: StageConfig,
        mapper_config: StageConfig,
        batch_config: BatchConfig,
    ) -> Result<PipelineHandle, AskError>
    where
        P: StageProducer,
        P::Item: Send,
        P::Ack: Send,
        M: AsyncStageMapper<In = P::Item, Ack = P::Ack>,
        M::Out: Send,
        M::Error: Send,
        S: StageBatchSink<Item = M::Out>,
        Ack: BatchAcknowledger<P::Ack>,
        PF: FnOnce(&LocalActorSystem) -> P + Send + 'static,
        MF: FnOnce(&LocalActorSystem) -> M + Send + 'static,
        SF: FnOnce(&LocalActorSystem) -> (S, Ack) + Send + 'static,
    {
        self.core()
            .spawn_map_async_pipeline(
                producer_shard,
                mapper_shard,
                sink_shard,
                move |sys| producer_factory(&LocalActorSystem::from_core(sys.clone())),
                move |sys| mapper_factory(&LocalActorSystem::from_core(sys.clone())),
                move |sys| sink_factory(&LocalActorSystem::from_core(sys.clone())),
                parallelism,
                order,
                producer_config,
                mapper_config,
                batch_config,
            )
            .await
    }

    /// Spawns a demand-balanced fan-out/fan-in pipeline across worker shards.
    #[allow(clippy::too_many_arguments)]
    pub async fn spawn_balanced_pipeline<P, Pr, S, Ack, PF, WF, SF>(
        &self,
        producer_shard: ShardId,
        worker_shards: &[ShardId],
        sink_shard: ShardId,
        producer_factory: PF,
        worker_factory: WF,
        sink_factory: SF,
        producer_config: StageConfig,
        worker_config: StageConfig,
        batch_config: BatchConfig,
    ) -> Result<PipelineHandle, AskError>
    where
        P: StageProducer,
        P::Item: Send,
        P::Ack: Send,
        Pr: StageProcessor<In = P::Item, Ack = P::Ack>,
        Pr::Out: Send,
        S: StageBatchSink<Item = Pr::Out>,
        Ack: BatchAcknowledger<P::Ack>,
        PF: FnOnce(&LocalActorSystem) -> P + Send + 'static,
        WF: Fn(usize, &LocalActorSystem) -> Pr + Send + Sync + 'static,
        SF: FnOnce(&LocalActorSystem) -> (S, Ack) + Send + 'static,
    {
        self.core()
            .spawn_balanced_pipeline(
                producer_shard,
                worker_shards,
                sink_shard,
                move |sys| producer_factory(&LocalActorSystem::from_core(sys.clone())),
                move |idx, sys| worker_factory(idx, &LocalActorSystem::from_core(sys.clone())),
                move |sys| sink_factory(&LocalActorSystem::from_core(sys.clone())),
                producer_config,
                worker_config,
                batch_config,
            )
            .await
    }

    /// Spawns a single-window event-time pipeline with optional late-event side output.
    #[allow(clippy::too_many_arguments, clippy::type_complexity)]
    pub async fn spawn_windowed_pipeline<P, Agg, S, PF, AF, SF>(
        &self,
        producer_shard: ShardId,
        window_shard: ShardId,
        sink_shard: ShardId,
        producer_factory: PF,
        aggregator_factory: AF,
        sink_factory: SF,
        side_output: Option<ActorRef<StageMsg<P::Item, P::Ack>>>,
        producer_config: StageConfig,
        window_config: WindowConfig,
        batch_config: BatchConfig,
    ) -> Result<PipelineHandle, AskError>
    where
        P: StageProducer,
        P::Item: Send,
        P::Ack: Send,
        Agg: WindowAggregator<Item = P::Item>,
        Agg::Key: Send,
        Agg::Out: Send,
        S: StageBatchSink<Item = WindowedOutput<Agg::Key, Agg::Out>>,
        PF: FnOnce(&LocalActorSystem) -> P + Send + 'static,
        AF: FnOnce(&LocalActorSystem) -> Agg + Send + 'static,
        SF: FnOnce(&LocalActorSystem) -> S + Send + 'static,
    {
        self.core()
            .spawn_windowed_pipeline(
                producer_shard,
                window_shard,
                sink_shard,
                move |sys| producer_factory(&LocalActorSystem::from_core(sys.clone())),
                move |sys| aggregator_factory(&LocalActorSystem::from_core(sys.clone())),
                move |sys| sink_factory(&LocalActorSystem::from_core(sys.clone())),
                side_output,
                producer_config,
                window_config,
                batch_config,
            )
            .await
    }

    /// Spawns a two-phase partitioned event-time windowing pipeline across shards.
    #[allow(clippy::too_many_arguments)]
    pub async fn spawn_partitioned_window_pipeline<
        P,
        LocalAgg,
        GlobalAgg,
        S,
        PF,
        LAF,
        GAF,
        SF,
    >(
        &self,
        branch_shards: &[ShardId],
        global_window_shard: ShardId,
        sink_shard: ShardId,
        producer_factory: PF,
        local_aggregator_factory: LAF,
        global_aggregator_factory: GAF,
        sink_factory: SF,
        producer_config: StageConfig,
        local_window_config: WindowConfig,
        global_window_config: WindowConfig,
        batch_config: BatchConfig,
    ) -> Result<PipelineHandle, AskError>
    where
        P: StageProducer,
        P::Item: Send,
        P::Ack: Send,
        LocalAgg: WindowAggregator<Item = P::Item>,
        LocalAgg::Key: Send,
        LocalAgg::Out: Send,
        GlobalAgg: WindowAggregator<Item = WindowedOutput<LocalAgg::Key, LocalAgg::Out>>,
        GlobalAgg::Key: Send,
        GlobalAgg::Out: Send,
        S: StageBatchSink<Item = WindowedOutput<GlobalAgg::Key, GlobalAgg::Out>>,
        PF: Fn(usize, &LocalActorSystem) -> P + Send + Sync + 'static,
        LAF: Fn(usize, &LocalActorSystem) -> LocalAgg + Send + Sync + 'static,
        GAF: FnOnce(&LocalActorSystem) -> GlobalAgg + Send + 'static,
        SF: FnOnce(&LocalActorSystem) -> S + Send + 'static,
    {
        self.core()
            .spawn_partitioned_window_pipeline(
                branch_shards,
                global_window_shard,
                sink_shard,
                move |idx, sys| producer_factory(idx, &LocalActorSystem::from_core(sys.clone())),
                move |idx, sys| {
                    local_aggregator_factory(idx, &LocalActorSystem::from_core(sys.clone()))
                },
                move |sys| global_aggregator_factory(&LocalActorSystem::from_core(sys.clone())),
                move |sys| sink_factory(&LocalActorSystem::from_core(sys.clone())),
                producer_config,
                local_window_config,
                global_window_config,
                batch_config,
            )
            .await
    }
}

/// Tokio execution extensions for fluent compile-time fused [`StreamSource`] pipelines.
pub trait TokioSourceExt<P, F>: Sized
where
    P: StageProducer,
    F: SyncFlow<In = P::Item, Ack = P::Ack>,
{
    /// Spawns this fused pipeline onto a single shard's [`LocalActorSystem`] with zero atomics.
    fn run_local<S, Ack>(
        self,
        system: &LocalActorSystem,
        sink: S,
        acknowledger: Ack,
        batch_config: BatchConfig,
    ) -> LocalPipelineHandle
    where
        S: StageBatchSink<Item = F::Out>,
        Ack: BatchAcknowledger<P::Ack>;

    /// Executes this fused pipeline on a single shard's [`LocalActorSystem`] and collects all items.
    fn collect_local(
        self,
        system: &LocalActorSystem,
    ) -> impl Future<Output = Result<Vec<F::Out>, String>>;

    /// Spawns this fused pipeline across distinct Tokio shard threads on [`ShardedSystem`].
    #[allow(clippy::too_many_arguments)]
    fn run_on_shards<S, Ack, SF>(
        self,
        sharded: &ShardedSystem,
        producer_shard: ShardId,
        processor_shard: ShardId,
        sink_shard: ShardId,
        sink_factory: SF,
        batch_config: BatchConfig,
    ) -> impl Future<Output = Result<PipelineHandle, AskError>>
    where
        P: Send,
        P::Item: Send,
        P::Ack: Send,
        F: Send,
        F::Out: Send,
        S: StageBatchSink<Item = F::Out>,
        Ack: BatchAcknowledger<P::Ack>,
        SF: FnOnce(&LocalActorSystem) -> (S, Ack) + Send + 'static;
}

impl<P, F> TokioSourceExt<P, F> for StreamSource<P, F>
where
    P: StageProducer,
    F: SyncFlow<In = P::Item, Ack = P::Ack>,
{
    fn run_local<S, Ack>(
        self,
        system: &LocalActorSystem,
        sink: S,
        acknowledger: Ack,
        batch_config: BatchConfig,
    ) -> LocalPipelineHandle
    where
        S: StageBatchSink<Item = F::Out>,
        Ack: BatchAcknowledger<P::Ack>,
    {
        self.run_local_on_system(system.as_ref(), sink, acknowledger, batch_config)
    }

    async fn collect_local(self, system: &LocalActorSystem) -> Result<Vec<F::Out>, String> {
        self.collect_local_on_system(system.as_ref()).await
    }

    async fn run_on_shards<S, Ack, SF>(
        self,
        sharded: &ShardedSystem,
        producer_shard: ShardId,
        processor_shard: ShardId,
        sink_shard: ShardId,
        sink_factory: SF,
        batch_config: BatchConfig,
    ) -> Result<PipelineHandle, AskError>
    where
        P: Send,
        P::Item: Send,
        P::Ack: Send,
        F: Send,
        F::Out: Send,
        S: StageBatchSink<Item = F::Out>,
        Ack: BatchAcknowledger<P::Ack>,
        SF: FnOnce(&LocalActorSystem) -> (S, Ack) + Send + 'static,
    {
        self.run_on_sharded_core(
            sharded.core(),
            producer_shard,
            processor_shard,
            sink_shard,
            move |sys| sink_factory(&LocalActorSystem::from_core(sys.clone())),
            batch_config,
        )
        .await
    }
}
