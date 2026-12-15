//! Tokio multi-shard and shard-local demand-driven streaming pipelines
//! (`Producer -> [Processor] -> BatchSink`).
//!
//! Bridges [`actor_core::stream`] onto Tokio `LocalSet` executors:
//!
//! - Implements [`StageChannel`] for cross-shard [`ActorRef<M>`], allowing a pipeline's
//!   stages to run on distinct Tokio shard threads (for example: Shard 0 `Producer` ->
//!   Shard 1 `Processor` -> Shard 2 `BatchSink`) with zero reverse-mailbox deadlock risk.
//! - Adds [`LocalActorSystem::spawn_pipeline_2`] and [`LocalActorSystem::spawn_pipeline_3`]
//!   for zero-atomic intra-shard `!Send` pipelines tracked by [`crate::TaskGate`].
//! - Adds [`ShardedSystem::spawn_pipeline_2`] and [`ShardedSystem::spawn_pipeline_3`]
//!   returning a cross-shard `Send + Sync` [`PipelineHandle`], while still letting each
//!   stage construct `!Send` shard-local resources inside its shard factory closure.

use core::{convert::Infallible, fmt, future::Future, time::Duration};
use std::{cell::RefCell, rc::Rc, sync::Arc};

use actor_core::{
    ActorConfig, ActorId, AskError, AsyncOrder, AsyncStageMapper, BalanceActor, BatchAcknowledger,
    BatchConfig, BatchSinkActor, EventTimeWindowActor, FanOutInputChannel, FanOutMsg,
    IndexedUpstream, LocalPipelineHandle, LocalRef, LocalReplyTo, MailboxConfig, MapAsyncActor,
    MapAsyncInputChannel, MapAsyncMsg, MapAsyncUpstream, MergeActor, MergeBranchChannel, MergeMsg,
    MergeUpstream, NoopAcknowledger, PanicPolicy, ProcessorActor, ProducerActor, ProducerMsg,
    ProducerUpstream, ReplyFuture, ReplyTo, RunnerHooks, SendError, ShardId, SharedCancelHandle,
    StageBatchSink, StageChannel, StageConfig, StageMetrics, StageMsg, StageProcessor,
    StageProducer, StageUpstream, StreamSource, SyncFlow, TrySendError, WindowAggregator,
    WindowConfig, WindowedOutput, local_mailbox_with_dead_letters, shared_mailbox,
};
pub use actor_core::{
    SharedKillSwitch, SharedQueueOfferFuture, SharedQueueProducer, SharedSourceQueue,
    shared_source_queue,
};

use crate::{actor_ref::ActorRef, sharded::ShardedSystem, system::LocalActorSystem};

impl<M: Send + 'static> StageChannel<M> for ActorRef<M> {
    #[inline]
    fn send_stage(&self, msg: M) -> impl Future<Output = Result<(), SendError<M>>> {
        self.tell(msg)
    }

    #[inline]
    fn try_send_stage(&self, msg: M) -> Result<(), TrySendError<M>> {
        self.try_tell(msg)
    }

    #[inline]
    fn stop_stage(&self) {
        let _ = self.stop();
    }
}

type SharedMetricsFn =
    Arc<dyn Fn(ReplyTo<StageMetrics>) -> Result<(), TrySendError<()>> + Send + Sync>;

/// Cross-shard `Send + Sync` handle controlling a multi-core demand-driven streaming pipeline
/// spawned on [`ShardedSystem`].
pub struct PipelineHandle {
    producer: ActorRef<ProducerMsg>,
    extra_producers: Vec<ActorRef<ProducerMsg>>,
    processor_metrics: Option<SharedMetricsFn>,
    sink_metrics: SharedMetricsFn,
    cancel_sink: Arc<dyn Fn() + Send + Sync>,
    complete_rx: Option<ReplyFuture<Result<StageMetrics, String>>>,
}

impl fmt::Debug for PipelineHandle {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PipelineHandle")
            .field("producer_id", &self.producer.id())
            .field("total_producers", &(1 + self.extra_producers.len()))
            .field("has_processor", &self.processor_metrics.is_some())
            .finish()
    }
}

impl PipelineHandle {
    /// Returns the primary cross-shard [`ActorRef<ProducerMsg>`] for direct control.
    #[inline]
    pub const fn producer_ref(&self) -> &ActorRef<ProducerMsg> {
        &self.producer
    }

    /// Returns all upstream [`ActorRef<ProducerMsg>`] handles (`1` for single-source pipelines,
    /// `N` for multi-partition fan-in pipelines).
    pub fn all_producer_refs(&self) -> Vec<ActorRef<ProducerMsg>> {
        let mut out = Vec::with_capacity(1 + self.extra_producers.len());
        out.push(self.producer.clone());
        out.extend(self.extra_producers.iter().cloned());
        out
    }

    /// Wakes all paused (`Pending`) producer stages immediately without waiting for `poll_interval`.
    #[inline]
    pub fn notify_available(&self) {
        let _ = self.producer.try_tell(ProducerMsg::NotifyAvailable);
        for extra in &self.extra_producers {
            let _ = extra.try_tell(ProducerMsg::NotifyAvailable);
        }
    }

    /// Requests graceful downstream-to-upstream cancellation of all pipeline stages.
    #[inline]
    pub fn cancel(&self) {
        (self.cancel_sink)();
    }

    /// Takes the completion future resolving once the sink finishes draining and flushing.
    pub fn take_completion(&mut self) -> Option<ReplyFuture<Result<StageMetrics, String>>> {
        self.complete_rx.take()
    }

    /// Awaits pipeline completion (or cancellation/failure), returning the sink's final [`StageMetrics`].
    pub async fn wait_complete(&mut self) -> Result<Result<StageMetrics, String>, AskError> {
        match self.complete_rx.take() {
            Some(rx) => rx.await,
            None => Err(AskError::Closed),
        }
    }

    /// Queries live [`StageMetrics`] from the producer stage across shards.
    pub async fn producer_metrics(&self) -> Result<StageMetrics, AskError> {
        self.producer.ask(ProducerMsg::Metrics).await
    }

    /// Queries live [`StageMetrics`] from the processor stage (`None` for 2-stage pipelines).
    pub async fn processor_metrics(&self) -> Option<Result<StageMetrics, AskError>> {
        let f = self.processor_metrics.as_ref()?;
        let (reply, rx) = ReplyTo::channel();
        if f(reply).is_err() {
            return Some(Err(AskError::Closed));
        }
        Some(rx.await)
    }

    /// Queries live [`StageMetrics`] from the batch sink stage across shards.
    pub async fn sink_metrics(&self) -> Result<StageMetrics, AskError> {
        let (reply, rx) = ReplyTo::channel();
        if (self.sink_metrics)(reply).is_err() {
            return Err(AskError::Closed);
        }
        rx.await
    }
}

impl SharedCancelHandle for PipelineHandle {
    #[inline]
    fn cancel_callback(&self) -> Arc<dyn Fn() + Send + Sync> {
        Arc::clone(&self.cancel_sink)
    }
}

fn pipeline_mailbox_capacity(
    producer_cfg: StageConfig,
    processor_cfg: Option<StageConfig>,
    batch_cfg: BatchConfig,
) -> usize {
    batch_cfg
        .stage
        .max_demand
        .max(batch_cfg.max_batch_size)
        .max(producer_cfg.max_demand)
        .max(processor_cfg.map_or(0, |c| c.max_demand))
        .max(32)
}

impl LocalActorSystem {
    /// Spawns a zero-atomic 2-stage demand-driven pipeline (`Producer -> BatchSink`) on this
    /// shard, tracked by [`crate::TaskGate`] for clean shutdown and panic isolation.
    pub fn spawn_pipeline_2<P, S, Ack>(
        &self,
        producer: P,
        sink: S,
        acknowledger: Ack,
        producer_config: StageConfig,
        batch_config: BatchConfig,
    ) -> LocalPipelineHandle
    where
        P: StageProducer,
        S: StageBatchSink<Item = P::Item>,
        Ack: BatchAcknowledger<P::Ack>,
    {
        let mb_cap = pipeline_mailbox_capacity(producer_config, None, batch_config);
        let actor_cfg = ActorConfig::default()
            .with_mailbox(MailboxConfig::bounded(mb_cap))
            .with_panic_policy(PanicPolicy::Isolate);

        let prod_id = self.next_actor_id();
        let (prod_tx, prod_rx) = local_mailbox_with_dead_letters::<ProducerMsg>(
            prod_id,
            actor_cfg.mailbox,
            self.current_dead_letter_local(),
        );
        let prod_ref = LocalRef::new(prod_tx.clone());

        let sink_id = self.next_actor_id();
        let (sink_tx, sink_rx) = local_mailbox_with_dead_letters::<StageMsg<P::Item, P::Ack>>(
            sink_id,
            actor_cfg.mailbox,
            self.current_dead_letter_local(),
        );
        let sink_ref = LocalRef::new(sink_tx.clone());

        let (complete_tx, complete_rx) = LocalReplyTo::channel();
        let mut prod_opt = Some(ProducerActor::new(
            producer,
            sink_ref.clone(),
            producer_config,
        ));
        let mut sink_opt = Some(
            BatchSinkActor::new(
                sink,
                acknowledger,
                ProducerUpstream::new(prod_ref.clone()),
                batch_config,
                None,
            )
            .with_local_complete(complete_tx),
        );

        let _ = self.spawn_local_from_mailbox(prod_id, prod_tx, prod_rx, actor_cfg, move || {
            prod_opt.take().expect("pipeline producer spawns once")
        });
        let _ = self.spawn_local_from_mailbox(sink_id, sink_tx, sink_rx, actor_cfg, move || {
            sink_opt.take().expect("pipeline sink spawns once")
        });

        let sink_for_metrics = sink_ref.clone();
        let sink_metrics = Rc::new(move |reply| {
            sink_for_metrics
                .try_tell(StageMsg::Metrics(reply))
                .map_err(|err| match err {
                    TrySendError::Full(_) => TrySendError::Full(()),
                    TrySendError::Closed(_) => TrySendError::Closed(()),
                    TrySendError::Unavailable => TrySendError::Unavailable,
                })
        });
        let cancel_sink = Rc::new(move || {
            if sink_ref.try_tell(StageMsg::Cancel).is_err() {
                let _ = sink_ref.stop();
            }
        });

        LocalPipelineHandle::from_parts(prod_ref, None, sink_metrics, cancel_sink, complete_rx)
    }

    /// Spawns a zero-atomic 3-stage demand-driven pipeline (`Producer -> Processor -> BatchSink`)
    /// on this shard, tracked by [`crate::TaskGate`] for clean shutdown and panic isolation.
    #[allow(clippy::too_many_arguments)]
    pub fn spawn_pipeline_3<P, Pr, S, Ack>(
        &self,
        producer: P,
        processor: Pr,
        sink: S,
        acknowledger: Ack,
        producer_config: StageConfig,
        processor_config: StageConfig,
        batch_config: BatchConfig,
    ) -> LocalPipelineHandle
    where
        P: StageProducer,
        Pr: StageProcessor<In = P::Item, Ack = P::Ack>,
        S: StageBatchSink<Item = Pr::Out>,
        Ack: BatchAcknowledger<P::Ack>,
    {
        let mb_cap =
            pipeline_mailbox_capacity(producer_config, Some(processor_config), batch_config);
        let actor_cfg = ActorConfig::default()
            .with_mailbox(MailboxConfig::bounded(mb_cap))
            .with_panic_policy(PanicPolicy::Isolate);

        let prod_id = self.next_actor_id();
        let (prod_tx, prod_rx) = local_mailbox_with_dead_letters::<ProducerMsg>(
            prod_id,
            actor_cfg.mailbox,
            self.current_dead_letter_local(),
        );
        let prod_ref = LocalRef::new(prod_tx.clone());

        let proc_id = self.next_actor_id();
        let (proc_tx, proc_rx) = local_mailbox_with_dead_letters::<StageMsg<P::Item, P::Ack>>(
            proc_id,
            actor_cfg.mailbox,
            self.current_dead_letter_local(),
        );
        let proc_ref = LocalRef::new(proc_tx.clone());

        let sink_id = self.next_actor_id();
        let (sink_tx, sink_rx) = local_mailbox_with_dead_letters::<StageMsg<Pr::Out, P::Ack>>(
            sink_id,
            actor_cfg.mailbox,
            self.current_dead_letter_local(),
        );
        let sink_ref = LocalRef::new(sink_tx.clone());

        let (complete_tx, complete_rx) = LocalReplyTo::channel();
        let mut prod_opt = Some(ProducerActor::new(
            producer,
            proc_ref.clone(),
            producer_config,
        ));
        let mut proc_opt = Some(ProcessorActor::new(
            processor,
            ProducerUpstream::new(prod_ref.clone()),
            sink_ref.clone(),
            processor_config,
        ));
        let mut sink_opt = Some(
            BatchSinkActor::new(
                sink,
                acknowledger,
                StageUpstream::new(proc_ref.clone()),
                batch_config,
                None,
            )
            .with_local_complete(complete_tx),
        );

        let _ = self.spawn_local_from_mailbox(prod_id, prod_tx, prod_rx, actor_cfg, move || {
            prod_opt.take().expect("pipeline producer spawns once")
        });
        let _ = self.spawn_local_from_mailbox(proc_id, proc_tx, proc_rx, actor_cfg, move || {
            proc_opt.take().expect("pipeline processor spawns once")
        });
        let _ = self.spawn_local_from_mailbox(sink_id, sink_tx, sink_rx, actor_cfg, move || {
            sink_opt.take().expect("pipeline sink spawns once")
        });

        let proc_for_metrics = proc_ref;
        let processor_metrics = Rc::new(move |reply| {
            proc_for_metrics
                .try_tell(StageMsg::Metrics(reply))
                .map_err(|err| match err {
                    TrySendError::Full(_) => TrySendError::Full(()),
                    TrySendError::Closed(_) => TrySendError::Closed(()),
                    TrySendError::Unavailable => TrySendError::Unavailable,
                })
        });
        let sink_for_metrics = sink_ref.clone();
        let sink_metrics = Rc::new(move |reply| {
            sink_for_metrics
                .try_tell(StageMsg::Metrics(reply))
                .map_err(|err| match err {
                    TrySendError::Full(_) => TrySendError::Full(()),
                    TrySendError::Closed(_) => TrySendError::Closed(()),
                    TrySendError::Unavailable => TrySendError::Unavailable,
                })
        });
        let cancel_sink = Rc::new(move || {
            if sink_ref.try_tell(StageMsg::Cancel).is_err() {
                let _ = sink_ref.stop();
            }
        });

        LocalPipelineHandle::from_parts(
            prod_ref,
            Some(processor_metrics),
            sink_metrics,
            cancel_sink,
            complete_rx,
        )
    }

    /// Spawns a zero-atomic 3-stage concurrent pipeline
    /// (`Producer -> MapAsyncActor(parallelism, order) -> BatchSink`) on this shard.
    #[allow(clippy::too_many_arguments)]
    pub fn spawn_map_async_pipeline<P, M, S, Ack>(
        &self,
        producer: P,
        mapper: M,
        sink: S,
        acknowledger: Ack,
        parallelism: usize,
        order: AsyncOrder,
        producer_config: StageConfig,
        mapper_config: StageConfig,
        batch_config: BatchConfig,
    ) -> LocalPipelineHandle
    where
        P: StageProducer,
        M: AsyncStageMapper<In = P::Item, Ack = P::Ack>,
        S: StageBatchSink<Item = M::Out>,
        Ack: BatchAcknowledger<P::Ack>,
    {
        let mb_cap = pipeline_mailbox_capacity(producer_config, Some(mapper_config), batch_config)
            .max(parallelism.saturating_mul(2));
        let actor_cfg = ActorConfig::default()
            .with_mailbox(MailboxConfig::bounded(mb_cap))
            .with_panic_policy(PanicPolicy::Isolate);

        let prod_id = self.next_actor_id();
        let (prod_tx, prod_rx) = local_mailbox_with_dead_letters::<ProducerMsg>(
            prod_id,
            actor_cfg.mailbox,
            self.current_dead_letter_local(),
        );
        let prod_ref = LocalRef::new(prod_tx.clone());

        let map_id = self.next_actor_id();
        let (map_tx, map_rx) = local_mailbox_with_dead_letters::<
            MapAsyncMsg<P::Item, M::Out, P::Ack, M::Error>,
        >(
            map_id, actor_cfg.mailbox, self.current_dead_letter_local()
        );
        let map_ref = LocalRef::new(map_tx.clone());

        let sink_id = self.next_actor_id();
        let (sink_tx, sink_rx) = local_mailbox_with_dead_letters::<StageMsg<M::Out, P::Ack>>(
            sink_id,
            actor_cfg.mailbox,
            self.current_dead_letter_local(),
        );
        let sink_ref = LocalRef::new(sink_tx.clone());

        let (complete_tx, complete_rx) = LocalReplyTo::channel();
        let mut prod_opt = Some(ProducerActor::new(
            producer,
            MapAsyncInputChannel::new(map_ref.clone()),
            producer_config,
        ));
        let mut map_opt = Some(MapAsyncActor::new(
            mapper,
            ProducerUpstream::new(prod_ref.clone()),
            sink_ref.clone(),
            parallelism,
            order,
            mapper_config,
        ));
        let mut sink_opt = Some(
            BatchSinkActor::new(
                sink,
                acknowledger,
                MapAsyncUpstream::new(map_ref.clone()),
                batch_config,
                None,
            )
            .with_local_complete(complete_tx),
        );

        let _ = self.spawn_local_from_mailbox(prod_id, prod_tx, prod_rx, actor_cfg, move || {
            prod_opt.take().expect("map_async producer spawns once")
        });
        let _ = self.spawn_local_from_mailbox(map_id, map_tx, map_rx, actor_cfg, move || {
            map_opt.take().expect("map_async processor spawns once")
        });
        let _ = self.spawn_local_from_mailbox(sink_id, sink_tx, sink_rx, actor_cfg, move || {
            sink_opt.take().expect("map_async sink spawns once")
        });

        let map_for_metrics = map_ref;
        let processor_metrics = Rc::new(move |reply| {
            map_for_metrics
                .try_tell(MapAsyncMsg::Stage(StageMsg::Metrics(reply)))
                .map_err(|err| match err {
                    TrySendError::Full(_) => TrySendError::Full(()),
                    TrySendError::Closed(_) => TrySendError::Closed(()),
                    TrySendError::Unavailable => TrySendError::Unavailable,
                })
        });
        let sink_for_metrics = sink_ref.clone();
        let sink_metrics = Rc::new(move |reply| {
            sink_for_metrics
                .try_tell(StageMsg::Metrics(reply))
                .map_err(|err| match err {
                    TrySendError::Full(_) => TrySendError::Full(()),
                    TrySendError::Closed(_) => TrySendError::Closed(()),
                    TrySendError::Unavailable => TrySendError::Unavailable,
                })
        });
        let cancel_sink = Rc::new(move || {
            if sink_ref.try_tell(StageMsg::Cancel).is_err() {
                let _ = sink_ref.stop();
            }
        });

        LocalPipelineHandle::from_parts(
            prod_ref,
            Some(processor_metrics),
            sink_metrics,
            cancel_sink,
            complete_rx,
        )
    }

    /// Spawns a zero-atomic 3-stage event-time windowed pipeline
    /// (`Producer -> EventTimeWindowActor -> BatchSink`) on this shard, with optional
    /// late-event side-output routing (`side_output`).
    #[allow(clippy::too_many_arguments)]
    pub fn spawn_windowed_pipeline<P, Agg, S>(
        &self,
        producer: P,
        aggregator: Agg,
        sink: S,
        side_output: Option<LocalRef<StageMsg<P::Item, P::Ack>>>,
        producer_config: StageConfig,
        window_config: WindowConfig,
        batch_config: BatchConfig,
    ) -> LocalPipelineHandle
    where
        P: StageProducer,
        Agg: WindowAggregator<Item = P::Item>,
        S: StageBatchSink<Item = WindowedOutput<Agg::Key, Agg::Out>>,
    {
        let mb_cap =
            pipeline_mailbox_capacity(producer_config, Some(window_config.stage), batch_config);
        let actor_cfg = ActorConfig::default()
            .with_mailbox(MailboxConfig::bounded(mb_cap))
            .with_panic_policy(PanicPolicy::Isolate);

        let prod_id = self.next_actor_id();
        let (prod_tx, prod_rx) = local_mailbox_with_dead_letters::<ProducerMsg>(
            prod_id,
            actor_cfg.mailbox,
            self.current_dead_letter_local(),
        );
        let prod_ref = LocalRef::new(prod_tx.clone());

        let win_id = self.next_actor_id();
        let (win_tx, win_rx) = local_mailbox_with_dead_letters::<StageMsg<P::Item, P::Ack>>(
            win_id,
            actor_cfg.mailbox,
            self.current_dead_letter_local(),
        );
        let win_ref = LocalRef::new(win_tx.clone());

        let sink_id = self.next_actor_id();
        let (sink_tx, sink_rx) = local_mailbox_with_dead_letters::<
            StageMsg<WindowedOutput<Agg::Key, Agg::Out>, ()>,
        >(
            sink_id, actor_cfg.mailbox, self.current_dead_letter_local()
        );
        let sink_ref = LocalRef::new(sink_tx.clone());

        let (complete_tx, complete_rx) = LocalReplyTo::channel();
        let mut prod_opt = Some(ProducerActor::new(
            producer,
            win_ref.clone(),
            producer_config,
        ));
        let _ = self.spawn_local_from_mailbox(prod_id, prod_tx, prod_rx, actor_cfg, move || {
            prod_opt.take().expect("windowed producer spawns once")
        });

        match side_output {
            Some(side) => {
                let mut win_opt = Some(
                    EventTimeWindowActor::new(
                        aggregator,
                        ProducerUpstream::new(prod_ref.clone()),
                        sink_ref.clone(),
                        window_config,
                    )
                    .with_side_output(side),
                );
                let _ =
                    self.spawn_local_from_mailbox(win_id, win_tx, win_rx, actor_cfg, move || {
                        win_opt.take().expect("windowed stage spawns once")
                    });
            }
            None => {
                let mut win_opt = Some(EventTimeWindowActor::new(
                    aggregator,
                    ProducerUpstream::new(prod_ref.clone()),
                    sink_ref.clone(),
                    window_config,
                ));
                let _ =
                    self.spawn_local_from_mailbox(win_id, win_tx, win_rx, actor_cfg, move || {
                        win_opt.take().expect("windowed stage spawns once")
                    });
            }
        }

        let mut sink_opt = Some(
            BatchSinkActor::new(
                sink,
                NoopAcknowledger,
                StageUpstream::new(win_ref.clone()),
                batch_config,
                None,
            )
            .with_local_complete(complete_tx),
        );
        let _ = self.spawn_local_from_mailbox(sink_id, sink_tx, sink_rx, actor_cfg, move || {
            sink_opt.take().expect("windowed sink spawns once")
        });

        let win_for_metrics = win_ref;
        let processor_metrics = Rc::new(move |reply| {
            win_for_metrics
                .try_tell(StageMsg::Metrics(reply))
                .map_err(|err| match err {
                    TrySendError::Full(_) => TrySendError::Full(()),
                    TrySendError::Closed(_) => TrySendError::Closed(()),
                    TrySendError::Unavailable => TrySendError::Unavailable,
                })
        });
        let sink_for_metrics = sink_ref.clone();
        let sink_metrics = Rc::new(move |reply| {
            sink_for_metrics
                .try_tell(StageMsg::Metrics(reply))
                .map_err(|err| match err {
                    TrySendError::Full(_) => TrySendError::Full(()),
                    TrySendError::Closed(_) => TrySendError::Closed(()),
                    TrySendError::Unavailable => TrySendError::Unavailable,
                })
        });
        let cancel_sink = Rc::new(move || {
            if sink_ref.try_tell(StageMsg::Cancel).is_err() {
                let _ = sink_ref.stop();
            }
        });

        LocalPipelineHandle::from_parts(
            prod_ref,
            Some(processor_metrics),
            sink_metrics,
            cancel_sink,
            complete_rx,
        )
    }
}

impl ShardedSystem {
    async fn alloc_actor_id_on_shard(&self, shard: ShardId) -> Result<ActorId, AskError> {
        let (reply, rx) = ReplyTo::channel();
        self.exec_on_shard_async(shard, move |sys| {
            let _ = reply.send(sys.next_actor_id());
        })
        .await?;
        rx.await
    }

    /// Spawns a cross-shard 2-stage demand-driven pipeline (`Producer -> BatchSink`) placing
    /// each stage on its chosen Tokio shard.
    ///
    /// Factory closures run directly inside their assigned shard's `LocalSet` executor so each
    /// stage may own `!Send` resources while `Item` and `Ack` flow across shards.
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
        let prod_id = self.alloc_actor_id_on_shard(producer_shard).await?;
        let sink_id = self.alloc_actor_id_on_shard(sink_shard).await?;

        let mb_cap = pipeline_mailbox_capacity(producer_config, None, batch_config);
        let actor_cfg = ActorConfig::default()
            .with_mailbox(MailboxConfig::bounded(mb_cap))
            .with_panic_policy(PanicPolicy::Isolate);

        let (prod_tx, prod_rx) = shared_mailbox::<ProducerMsg>(prod_id, actor_cfg.mailbox);
        let prod_ref = ActorRef::new(prod_tx.clone());

        let (sink_tx, sink_rx) =
            shared_mailbox::<StageMsg<P::Item, P::Ack>>(sink_id, actor_cfg.mailbox);
        let sink_ref = ActorRef::new(sink_tx.clone());

        let (complete_tx, complete_rx) = ReplyTo::channel();

        let sink_ref_for_prod = sink_ref.clone();
        let (p_ack, p_rx) = ReplyTo::channel();
        self.exec_on_shard_async(producer_shard, move |sys| {
            let producer = producer_factory(sys);
            let mut opt = Some(ProducerActor::new(
                producer,
                sink_ref_for_prod,
                producer_config,
            ));
            let _ = sys.spawn_shared_from_mailbox(
                prod_id,
                prod_tx,
                prod_rx,
                actor_cfg,
                RunnerHooks::default(),
                move || opt.take().expect("sharded pipeline producer spawns once"),
            );
            let _ = p_ack.send(());
        })
        .await?;
        p_rx.await?;

        let prod_ref_for_sink = prod_ref.clone();
        let (s_ack, s_rx) = ReplyTo::channel();
        if let Err(err) = self
            .exec_on_shard_async(sink_shard, move |sys| {
                let (sink, ack) = sink_factory(sys);
                let mut opt = Some(BatchSinkActor::new(
                    sink,
                    ack,
                    ProducerUpstream::new(prod_ref_for_sink),
                    batch_config,
                    Some(complete_tx),
                ));
                let _ = sys.spawn_shared_from_mailbox(
                    sink_id,
                    sink_tx,
                    sink_rx,
                    actor_cfg,
                    RunnerHooks::default(),
                    move || opt.take().expect("sharded pipeline sink spawns once"),
                );
                let _ = s_ack.send(());
            })
            .await
        {
            let _ = prod_ref.stop();
            return Err(err);
        }
        if let Err(err) = s_rx.await {
            let _ = prod_ref.stop();
            return Err(err);
        }

        let sink_for_metrics = sink_ref.clone();
        let sink_metrics: SharedMetricsFn = Arc::new(move |reply| {
            sink_for_metrics
                .try_tell(StageMsg::Metrics(reply))
                .map_err(|err| match err {
                    TrySendError::Full(_) => TrySendError::Full(()),
                    TrySendError::Closed(_) => TrySendError::Closed(()),
                    TrySendError::Unavailable => TrySendError::Unavailable,
                })
        });
        let cancel_sink: Arc<dyn Fn() + Send + Sync> = Arc::new(move || {
            if sink_ref.try_tell(StageMsg::Cancel).is_err() {
                let _ = sink_ref.stop();
            }
        });

        Ok(PipelineHandle {
            producer: prod_ref,
            extra_producers: Vec::new(),
            processor_metrics: None,
            sink_metrics,
            cancel_sink,
            complete_rx: Some(complete_rx),
        })
    }

    /// Spawns a cross-shard 3-stage demand-driven pipeline (`Producer -> Processor -> BatchSink`)
    /// placing each stage on its chosen Tokio shard.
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
        let prod_id = self.alloc_actor_id_on_shard(producer_shard).await?;
        let proc_id = self.alloc_actor_id_on_shard(processor_shard).await?;
        let sink_id = self.alloc_actor_id_on_shard(sink_shard).await?;

        let mb_cap =
            pipeline_mailbox_capacity(producer_config, Some(processor_config), batch_config);
        let actor_cfg = ActorConfig::default()
            .with_mailbox(MailboxConfig::bounded(mb_cap))
            .with_panic_policy(PanicPolicy::Isolate);

        let (prod_tx, prod_rx) = shared_mailbox::<ProducerMsg>(prod_id, actor_cfg.mailbox);
        let prod_ref = ActorRef::new(prod_tx.clone());

        let (proc_tx, proc_rx) =
            shared_mailbox::<StageMsg<P::Item, P::Ack>>(proc_id, actor_cfg.mailbox);
        let proc_ref = ActorRef::new(proc_tx.clone());

        let (sink_tx, sink_rx) =
            shared_mailbox::<StageMsg<Pr::Out, P::Ack>>(sink_id, actor_cfg.mailbox);
        let sink_ref = ActorRef::new(sink_tx.clone());

        let (complete_tx, complete_rx) = ReplyTo::channel();

        let proc_ref_for_prod = proc_ref.clone();
        let (p_ack, p_rx) = ReplyTo::channel();
        self.exec_on_shard_async(producer_shard, move |sys| {
            let producer = producer_factory(sys);
            let mut opt = Some(ProducerActor::new(
                producer,
                proc_ref_for_prod,
                producer_config,
            ));
            let _ = sys.spawn_shared_from_mailbox(
                prod_id,
                prod_tx,
                prod_rx,
                actor_cfg,
                RunnerHooks::default(),
                move || opt.take().expect("sharded pipeline producer spawns once"),
            );
            let _ = p_ack.send(());
        })
        .await?;
        p_rx.await?;

        let prod_ref_for_proc = prod_ref.clone();
        let sink_ref_for_proc = sink_ref.clone();
        let (pr_ack, pr_rx) = ReplyTo::channel();
        if let Err(err) = self
            .exec_on_shard_async(processor_shard, move |sys| {
                let processor = processor_factory(sys);
                let mut opt = Some(ProcessorActor::new(
                    processor,
                    ProducerUpstream::new(prod_ref_for_proc),
                    sink_ref_for_proc,
                    processor_config,
                ));
                let _ = sys.spawn_shared_from_mailbox(
                    proc_id,
                    proc_tx,
                    proc_rx,
                    actor_cfg,
                    RunnerHooks::default(),
                    move || opt.take().expect("sharded pipeline processor spawns once"),
                );
                let _ = pr_ack.send(());
            })
            .await
        {
            let _ = prod_ref.stop();
            return Err(err);
        }
        if let Err(err) = pr_rx.await {
            let _ = prod_ref.stop();
            return Err(err);
        }

        let proc_ref_for_sink = proc_ref.clone();
        let (s_ack, s_rx) = ReplyTo::channel();
        if let Err(err) = self
            .exec_on_shard_async(sink_shard, move |sys| {
                let (sink, ack) = sink_factory(sys);
                let mut opt = Some(BatchSinkActor::new(
                    sink,
                    ack,
                    StageUpstream::new(proc_ref_for_sink),
                    batch_config,
                    Some(complete_tx),
                ));
                let _ = sys.spawn_shared_from_mailbox(
                    sink_id,
                    sink_tx,
                    sink_rx,
                    actor_cfg,
                    RunnerHooks::default(),
                    move || opt.take().expect("sharded pipeline sink spawns once"),
                );
                let _ = s_ack.send(());
            })
            .await
        {
            let _ = proc_ref.stop();
            let _ = prod_ref.stop();
            return Err(err);
        }
        if let Err(err) = s_rx.await {
            let _ = proc_ref.stop();
            let _ = prod_ref.stop();
            return Err(err);
        }

        let proc_for_metrics = proc_ref;
        let processor_metrics: SharedMetricsFn = Arc::new(move |reply| {
            proc_for_metrics
                .try_tell(StageMsg::Metrics(reply))
                .map_err(|err| match err {
                    TrySendError::Full(_) => TrySendError::Full(()),
                    TrySendError::Closed(_) => TrySendError::Closed(()),
                    TrySendError::Unavailable => TrySendError::Unavailable,
                })
        });
        let sink_for_metrics = sink_ref.clone();
        let sink_metrics: SharedMetricsFn = Arc::new(move |reply| {
            sink_for_metrics
                .try_tell(StageMsg::Metrics(reply))
                .map_err(|err| match err {
                    TrySendError::Full(_) => TrySendError::Full(()),
                    TrySendError::Closed(_) => TrySendError::Closed(()),
                    TrySendError::Unavailable => TrySendError::Unavailable,
                })
        });
        let cancel_sink: Arc<dyn Fn() + Send + Sync> = Arc::new(move || {
            if sink_ref.try_tell(StageMsg::Cancel).is_err() {
                let _ = sink_ref.stop();
            }
        });

        Ok(PipelineHandle {
            producer: prod_ref,
            extra_producers: Vec::new(),
            processor_metrics: Some(processor_metrics),
            sink_metrics,
            cancel_sink,
            complete_rx: Some(complete_rx),
        })
    }

    /// Spawns a cross-shard 3-stage concurrent pipeline
    /// (`Producer -> MapAsyncActor(parallelism, order) -> BatchSink`) across chosen Tokio shards.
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
        let prod_id = self.alloc_actor_id_on_shard(producer_shard).await?;
        let map_id = self.alloc_actor_id_on_shard(mapper_shard).await?;
        let sink_id = self.alloc_actor_id_on_shard(sink_shard).await?;

        let mb_cap = pipeline_mailbox_capacity(producer_config, Some(mapper_config), batch_config)
            .max(parallelism.saturating_mul(2));
        let actor_cfg = ActorConfig::default()
            .with_mailbox(MailboxConfig::bounded(mb_cap))
            .with_panic_policy(PanicPolicy::Isolate);

        let (prod_tx, prod_rx) = shared_mailbox::<ProducerMsg>(prod_id, actor_cfg.mailbox);
        let prod_ref = ActorRef::new(prod_tx.clone());

        let (map_tx, map_rx) = shared_mailbox::<MapAsyncMsg<P::Item, M::Out, P::Ack, M::Error>>(
            map_id,
            actor_cfg.mailbox,
        );
        let map_ref = ActorRef::new(map_tx.clone());

        let (sink_tx, sink_rx) =
            shared_mailbox::<StageMsg<M::Out, P::Ack>>(sink_id, actor_cfg.mailbox);
        let sink_ref = ActorRef::new(sink_tx.clone());

        let (complete_tx, complete_rx) = ReplyTo::channel();

        let map_ref_for_prod = map_ref.clone();
        let (p_ack, p_rx) = ReplyTo::channel();
        self.exec_on_shard_async(producer_shard, move |sys| {
            let producer = producer_factory(sys);
            let mut opt = Some(ProducerActor::new(
                producer,
                MapAsyncInputChannel::new(map_ref_for_prod),
                producer_config,
            ));
            let _ = sys.spawn_shared_from_mailbox(
                prod_id,
                prod_tx,
                prod_rx,
                actor_cfg,
                RunnerHooks::default(),
                move || opt.take().expect("sharded map_async producer spawns once"),
            );
            let _ = p_ack.send(());
        })
        .await?;
        p_rx.await?;

        let prod_ref_for_map = prod_ref.clone();
        let sink_ref_for_map = sink_ref.clone();
        let (m_ack, m_rx) = ReplyTo::channel();
        if let Err(err) = self
            .exec_on_shard_async(mapper_shard, move |sys| {
                let mapper = mapper_factory(sys);
                let mut opt = Some(MapAsyncActor::new(
                    mapper,
                    ProducerUpstream::new(prod_ref_for_map),
                    sink_ref_for_map,
                    parallelism,
                    order,
                    mapper_config,
                ));
                let _ = sys.spawn_shared_from_mailbox(
                    map_id,
                    map_tx,
                    map_rx,
                    actor_cfg,
                    RunnerHooks::default(),
                    move || opt.take().expect("sharded map_async mapper spawns once"),
                );
                let _ = m_ack.send(());
            })
            .await
        {
            let _ = prod_ref.stop();
            return Err(err);
        }
        if let Err(err) = m_rx.await {
            let _ = prod_ref.stop();
            return Err(err);
        }

        let map_ref_for_sink = map_ref.clone();
        let (s_ack, s_rx) = ReplyTo::channel();
        if let Err(err) = self
            .exec_on_shard_async(sink_shard, move |sys| {
                let (sink, ack) = sink_factory(sys);
                let mut opt = Some(BatchSinkActor::new(
                    sink,
                    ack,
                    MapAsyncUpstream::new(map_ref_for_sink),
                    batch_config,
                    Some(complete_tx),
                ));
                let _ = sys.spawn_shared_from_mailbox(
                    sink_id,
                    sink_tx,
                    sink_rx,
                    actor_cfg,
                    RunnerHooks::default(),
                    move || opt.take().expect("sharded map_async sink spawns once"),
                );
                let _ = s_ack.send(());
            })
            .await
        {
            let _ = map_ref.stop();
            let _ = prod_ref.stop();
            return Err(err);
        }
        if let Err(err) = s_rx.await {
            let _ = map_ref.stop();
            let _ = prod_ref.stop();
            return Err(err);
        }

        let map_for_metrics = map_ref;
        let processor_metrics: SharedMetricsFn = Arc::new(move |reply| {
            map_for_metrics
                .try_tell(MapAsyncMsg::Stage(StageMsg::Metrics(reply)))
                .map_err(|err| match err {
                    TrySendError::Full(_) => TrySendError::Full(()),
                    TrySendError::Closed(_) => TrySendError::Closed(()),
                    TrySendError::Unavailable => TrySendError::Unavailable,
                })
        });
        let sink_for_metrics = sink_ref.clone();
        let sink_metrics: SharedMetricsFn = Arc::new(move |reply| {
            sink_for_metrics
                .try_tell(StageMsg::Metrics(reply))
                .map_err(|err| match err {
                    TrySendError::Full(_) => TrySendError::Full(()),
                    TrySendError::Closed(_) => TrySendError::Closed(()),
                    TrySendError::Unavailable => TrySendError::Unavailable,
                })
        });
        let cancel_sink: Arc<dyn Fn() + Send + Sync> = Arc::new(move || {
            if sink_ref.try_tell(StageMsg::Cancel).is_err() {
                let _ = sink_ref.stop();
            }
        });

        Ok(PipelineHandle {
            producer: prod_ref,
            extra_producers: Vec::new(),
            processor_metrics: Some(processor_metrics),
            sink_metrics,
            cancel_sink,
            complete_rx: Some(complete_rx),
        })
    }

    /// Spawns a multi-shard work-stealing diamond pipeline:
    /// `Producer (producer_shard) -> Balance -> [Processor on each shard in worker_shards] -> Merge -> BatchSink (sink_shard)`.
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
        if worker_shards.is_empty() {
            return Err(AskError::Closed);
        }
        let prod_id = self.alloc_actor_id_on_shard(producer_shard).await?;
        let bal_id = self.alloc_actor_id_on_shard(producer_shard).await?;
        let mut worker_ids = Vec::with_capacity(worker_shards.len());
        for &ws in worker_shards {
            worker_ids.push(self.alloc_actor_id_on_shard(ws).await?);
        }
        let merge_id = self.alloc_actor_id_on_shard(sink_shard).await?;
        let sink_id = self.alloc_actor_id_on_shard(sink_shard).await?;

        let mb_cap = pipeline_mailbox_capacity(producer_config, Some(worker_config), batch_config);
        let actor_cfg = ActorConfig::default()
            .with_mailbox(MailboxConfig::bounded(mb_cap))
            .with_panic_policy(PanicPolicy::Isolate);

        let (prod_tx, prod_rx) = shared_mailbox::<ProducerMsg>(prod_id, actor_cfg.mailbox);
        let prod_ref = ActorRef::new(prod_tx.clone());

        let (bal_tx, bal_rx) =
            shared_mailbox::<FanOutMsg<P::Item, P::Ack>>(bal_id, actor_cfg.mailbox);
        let bal_ref = ActorRef::new(bal_tx.clone());

        let mut worker_channels = Vec::with_capacity(worker_ids.len());
        let mut worker_refs = Vec::with_capacity(worker_ids.len());
        for &wid in &worker_ids {
            let (tx, rx) = shared_mailbox::<StageMsg<P::Item, P::Ack>>(wid, actor_cfg.mailbox);
            worker_refs.push(ActorRef::new(tx.clone()));
            worker_channels.push((wid, tx, rx));
        }

        let (merge_tx, merge_rx) =
            shared_mailbox::<MergeMsg<Pr::Out, P::Ack>>(merge_id, actor_cfg.mailbox);
        let merge_ref = ActorRef::new(merge_tx.clone());

        let (sink_tx, sink_rx) =
            shared_mailbox::<StageMsg<Pr::Out, P::Ack>>(sink_id, actor_cfg.mailbox);
        let sink_ref = ActorRef::new(sink_tx.clone());

        let (complete_tx, complete_rx) = ReplyTo::channel();

        let bal_ref_for_prod = bal_ref.clone();
        let prod_ref_for_bal = prod_ref.clone();
        let worker_refs_for_bal = worker_refs.clone();
        let (pb_ack, pb_rx) = ReplyTo::channel();
        self.exec_on_shard_async(producer_shard, move |sys| {
            let producer = producer_factory(sys);
            let mut p_opt = Some(ProducerActor::new(
                producer,
                FanOutInputChannel::new(bal_ref_for_prod),
                producer_config,
            ));
            let _ = sys.spawn_shared_from_mailbox(
                prod_id,
                prod_tx,
                prod_rx,
                actor_cfg,
                RunnerHooks::default(),
                move || p_opt.take().expect("balanced producer spawns once"),
            );

            let mut b_opt = Some(BalanceActor::new(
                ProducerUpstream::new(prod_ref_for_bal),
                worker_refs_for_bal,
                producer_config,
            ));
            let _ = sys.spawn_shared_from_mailbox(
                bal_id,
                bal_tx,
                bal_rx,
                actor_cfg,
                RunnerHooks::default(),
                move || b_opt.take().expect("balance stage spawns once"),
            );
            let _ = pb_ack.send(());
        })
        .await?;
        pb_rx.await?;

        let worker_factory = Arc::new(worker_factory);
        for (idx, ((wid, wtx, wrx), &ws)) in worker_channels
            .into_iter()
            .zip(worker_shards.iter())
            .enumerate()
        {
            let wf = Arc::clone(&worker_factory);
            let bal_up = IndexedUpstream::new(bal_ref.clone(), idx);
            let merge_down = MergeBranchChannel::new(merge_ref.clone(), idx);
            let (w_ack, w_rx) = ReplyTo::channel();
            self.exec_on_shard_async(ws, move |sys| {
                let proc = wf(idx, sys);
                let mut opt = Some(ProcessorActor::new(proc, bal_up, merge_down, worker_config));
                let _ = sys.spawn_shared_from_mailbox(
                    wid,
                    wtx,
                    wrx,
                    actor_cfg,
                    RunnerHooks::default(),
                    move || opt.take().expect("balanced worker spawns once"),
                );
                let _ = w_ack.send(());
            })
            .await?;
            w_rx.await?;
        }

        let worker_upstreams: Vec<_> = worker_refs.into_iter().map(StageUpstream::new).collect();
        let sink_ref_for_merge = sink_ref.clone();
        let merge_ref_for_sink = merge_ref.clone();
        let (ms_ack, ms_rx) = ReplyTo::channel();
        self.exec_on_shard_async(sink_shard, move |sys| {
            let mut m_opt = Some(MergeActor::new(
                worker_upstreams,
                sink_ref_for_merge,
                batch_config.stage,
            ));
            let _ = sys.spawn_shared_from_mailbox(
                merge_id,
                merge_tx,
                merge_rx,
                actor_cfg,
                RunnerHooks::default(),
                move || m_opt.take().expect("merge stage spawns once"),
            );

            let (sink, ack) = sink_factory(sys);
            let mut s_opt = Some(BatchSinkActor::new(
                sink,
                ack,
                MergeUpstream::new(merge_ref_for_sink),
                batch_config,
                Some(complete_tx),
            ));
            let _ = sys.spawn_shared_from_mailbox(
                sink_id,
                sink_tx,
                sink_rx,
                actor_cfg,
                RunnerHooks::default(),
                move || s_opt.take().expect("balanced sink spawns once"),
            );
            let _ = ms_ack.send(());
        })
        .await?;
        ms_rx.await?;

        let merge_for_metrics = merge_ref;
        let processor_metrics: SharedMetricsFn = Arc::new(move |reply| {
            merge_for_metrics
                .try_tell(MergeMsg::Metrics(reply))
                .map_err(|err| match err {
                    TrySendError::Full(_) => TrySendError::Full(()),
                    TrySendError::Closed(_) => TrySendError::Closed(()),
                    TrySendError::Unavailable => TrySendError::Unavailable,
                })
        });
        let sink_for_metrics = sink_ref.clone();
        let sink_metrics: SharedMetricsFn = Arc::new(move |reply| {
            sink_for_metrics
                .try_tell(StageMsg::Metrics(reply))
                .map_err(|err| match err {
                    TrySendError::Full(_) => TrySendError::Full(()),
                    TrySendError::Closed(_) => TrySendError::Closed(()),
                    TrySendError::Unavailable => TrySendError::Unavailable,
                })
        });
        let cancel_sink: Arc<dyn Fn() + Send + Sync> = Arc::new(move || {
            if sink_ref.try_tell(StageMsg::Cancel).is_err() {
                let _ = sink_ref.stop();
            }
        });

        Ok(PipelineHandle {
            producer: prod_ref,
            extra_producers: Vec::new(),
            processor_metrics: Some(processor_metrics),
            sink_metrics,
            cancel_sink,
            complete_rx: Some(complete_rx),
        })
    }

    /// Spawns a cross-shard 3-stage event-time windowed pipeline
    /// (`Producer (producer_shard) -> EventTimeWindowActor (window_shard) -> BatchSink (sink_shard)`)
    /// with optional late-event side-output routing (`side_output`).
    #[allow(clippy::too_many_arguments)]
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
        let prod_id = self.alloc_actor_id_on_shard(producer_shard).await?;
        let win_id = self.alloc_actor_id_on_shard(window_shard).await?;
        let sink_id = self.alloc_actor_id_on_shard(sink_shard).await?;

        let mb_cap =
            pipeline_mailbox_capacity(producer_config, Some(window_config.stage), batch_config);
        let actor_cfg = ActorConfig::default()
            .with_mailbox(MailboxConfig::bounded(mb_cap))
            .with_panic_policy(PanicPolicy::Isolate);

        let (prod_tx, prod_rx) = shared_mailbox::<ProducerMsg>(prod_id, actor_cfg.mailbox);
        let prod_ref = ActorRef::new(prod_tx.clone());

        let (win_tx, win_rx) =
            shared_mailbox::<StageMsg<P::Item, P::Ack>>(win_id, actor_cfg.mailbox);
        let win_ref = ActorRef::new(win_tx.clone());

        let (sink_tx, sink_rx) = shared_mailbox::<StageMsg<WindowedOutput<Agg::Key, Agg::Out>, ()>>(
            sink_id,
            actor_cfg.mailbox,
        );
        let sink_ref = ActorRef::new(sink_tx.clone());

        let (complete_tx, complete_rx) = ReplyTo::channel();

        let win_ref_for_prod = win_ref.clone();
        let (p_ack, p_rx) = ReplyTo::channel();
        self.exec_on_shard_async(producer_shard, move |sys| {
            let producer = producer_factory(sys);
            let mut opt = Some(ProducerActor::new(
                producer,
                win_ref_for_prod,
                producer_config,
            ));
            let _ = sys.spawn_shared_from_mailbox(
                prod_id,
                prod_tx,
                prod_rx,
                actor_cfg,
                RunnerHooks::default(),
                move || opt.take().expect("sharded windowed producer spawns once"),
            );
            let _ = p_ack.send(());
        })
        .await?;
        p_rx.await?;

        let prod_ref_for_win = prod_ref.clone();
        let sink_ref_for_win = sink_ref.clone();
        let (w_ack, w_rx) = ReplyTo::channel();
        if let Err(err) = self
            .exec_on_shard_async(window_shard, move |sys| {
                let agg = aggregator_factory(sys);
                match side_output {
                    Some(side) => {
                        let mut opt = Some(
                            EventTimeWindowActor::new(
                                agg,
                                ProducerUpstream::new(prod_ref_for_win),
                                sink_ref_for_win,
                                window_config,
                            )
                            .with_side_output(side),
                        );
                        let _ = sys.spawn_shared_from_mailbox(
                            win_id,
                            win_tx,
                            win_rx,
                            actor_cfg,
                            RunnerHooks::default(),
                            move || opt.take().expect("sharded window stage spawns once"),
                        );
                    }
                    None => {
                        let mut opt = Some(EventTimeWindowActor::new(
                            agg,
                            ProducerUpstream::new(prod_ref_for_win),
                            sink_ref_for_win,
                            window_config,
                        ));
                        let _ = sys.spawn_shared_from_mailbox(
                            win_id,
                            win_tx,
                            win_rx,
                            actor_cfg,
                            RunnerHooks::default(),
                            move || opt.take().expect("sharded window stage spawns once"),
                        );
                    }
                }
                let _ = w_ack.send(());
            })
            .await
        {
            let _ = prod_ref.stop();
            return Err(err);
        }
        if let Err(err) = w_rx.await {
            let _ = prod_ref.stop();
            return Err(err);
        }

        let win_ref_for_sink = win_ref.clone();
        let (s_ack, s_rx) = ReplyTo::channel();
        if let Err(err) = self
            .exec_on_shard_async(sink_shard, move |sys| {
                let sink = sink_factory(sys);
                let mut opt = Some(BatchSinkActor::new(
                    sink,
                    NoopAcknowledger,
                    StageUpstream::new(win_ref_for_sink),
                    batch_config,
                    Some(complete_tx),
                ));
                let _ = sys.spawn_shared_from_mailbox(
                    sink_id,
                    sink_tx,
                    sink_rx,
                    actor_cfg,
                    RunnerHooks::default(),
                    move || opt.take().expect("sharded window sink spawns once"),
                );
                let _ = s_ack.send(());
            })
            .await
        {
            let _ = win_ref.stop();
            let _ = prod_ref.stop();
            return Err(err);
        }
        if let Err(err) = s_rx.await {
            let _ = win_ref.stop();
            let _ = prod_ref.stop();
            return Err(err);
        }

        let win_for_metrics = win_ref;
        let processor_metrics: SharedMetricsFn = Arc::new(move |reply| {
            win_for_metrics
                .try_tell(StageMsg::Metrics(reply))
                .map_err(|err| match err {
                    TrySendError::Full(_) => TrySendError::Full(()),
                    TrySendError::Closed(_) => TrySendError::Closed(()),
                    TrySendError::Unavailable => TrySendError::Unavailable,
                })
        });
        let sink_for_metrics = sink_ref.clone();
        let sink_metrics: SharedMetricsFn = Arc::new(move |reply| {
            sink_for_metrics
                .try_tell(StageMsg::Metrics(reply))
                .map_err(|err| match err {
                    TrySendError::Full(_) => TrySendError::Full(()),
                    TrySendError::Closed(_) => TrySendError::Closed(()),
                    TrySendError::Unavailable => TrySendError::Unavailable,
                })
        });
        let cancel_sink: Arc<dyn Fn() + Send + Sync> = Arc::new(move || {
            if sink_ref.try_tell(StageMsg::Cancel).is_err() {
                let _ = sink_ref.stop();
            }
        });

        Ok(PipelineHandle {
            producer: prod_ref,
            extra_producers: Vec::new(),
            processor_metrics: Some(processor_metrics),
            sink_metrics,
            cancel_sink,
            complete_rx: Some(complete_rx),
        })
    }

    /// Spawns a two-stage cross-partition event-time fan-in streaming pipeline:
    ///
    /// - For each branch `i` in `0..branch_shards.len()` on `branch_shards[i]`:
    ///   `Producer(i) -> LocalEventTimeWindowActor(i)` pre-aggregates per-partition/per-key
    ///   windows locally on that Tokio shard (zero cross-shard traffic per raw event).
    /// - On `global_shard`:
    ///   `MergeActor` aligns event-time watermarks across **all** `N` branches via
    ///   `min(wm_0, ..., wm_{N-1})` and feeds `GlobalEventTimeWindowActor` (typically configured
    ///   with [`actor_core::WatermarkStrategy::UpstreamOnly`]) to compute exact global
    ///   cross-partition aggregates (such as Top-K rankings across all Kafka/Redpanda partitions).
    /// - On `sink_shard`:
    ///   `BatchSinkActor` receives the finalized global windowed outputs with end-to-end
    ///   pull backpressure cascading all the way back to every upstream partition producer.
    #[allow(clippy::too_many_arguments)]
    pub async fn spawn_partitioned_window_pipeline<P, LocalAgg, GlobalAgg, S, PF, LAF, GAF, SF>(
        &self,
        branch_shards: &[ShardId],
        global_shard: ShardId,
        sink_shard: ShardId,
        producer_factory: PF,
        local_agg_factory: LAF,
        global_agg_factory: GAF,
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
        if branch_shards.is_empty() {
            return Err(AskError::Closed);
        }

        let mb_cap = pipeline_mailbox_capacity(
            producer_config,
            Some(local_window_config.stage),
            batch_config,
        )
        .max(global_window_config.stage.max_demand.saturating_mul(2))
        .max(branch_shards.len().saturating_mul(16));
        let actor_cfg = ActorConfig::default()
            .with_mailbox(MailboxConfig::bounded(mb_cap))
            .with_panic_policy(PanicPolicy::Isolate);

        let merge_id = self.alloc_actor_id_on_shard(global_shard).await?;
        let global_win_id = self.alloc_actor_id_on_shard(global_shard).await?;
        let sink_id = self.alloc_actor_id_on_shard(sink_shard).await?;

        type LocalOut<LA> =
            WindowedOutput<<LA as WindowAggregator>::Key, <LA as WindowAggregator>::Out>;
        type GlobalOut<GA> =
            WindowedOutput<<GA as WindowAggregator>::Key, <GA as WindowAggregator>::Out>;

        let (merge_tx, merge_rx) =
            shared_mailbox::<MergeMsg<LocalOut<LocalAgg>, ()>>(merge_id, actor_cfg.mailbox);
        let merge_ref = ActorRef::new(merge_tx.clone());

        let (global_tx, global_rx) =
            shared_mailbox::<StageMsg<LocalOut<LocalAgg>, ()>>(global_win_id, actor_cfg.mailbox);
        let global_ref = ActorRef::new(global_tx.clone());

        let (sink_tx, sink_rx) =
            shared_mailbox::<StageMsg<GlobalOut<GlobalAgg>, ()>>(sink_id, actor_cfg.mailbox);
        let sink_ref = ActorRef::new(sink_tx.clone());

        let (complete_tx, complete_rx) = ReplyTo::channel();

        let producer_factory = Arc::new(producer_factory);
        let local_agg_factory = Arc::new(local_agg_factory);

        let mut prod_refs: Vec<ActorRef<ProducerMsg>> = Vec::with_capacity(branch_shards.len());
        let mut local_win_refs: Vec<ActorRef<StageMsg<P::Item, P::Ack>>> =
            Vec::with_capacity(branch_shards.len());

        for (idx, &branch_shard) in branch_shards.iter().enumerate() {
            let prod_id = match self.alloc_actor_id_on_shard(branch_shard).await {
                Ok(id) => id,
                Err(err) => {
                    for w in &local_win_refs {
                        let _ = w.stop();
                    }
                    for p in &prod_refs {
                        let _ = p.stop();
                    }
                    return Err(err);
                }
            };
            let local_win_id = match self.alloc_actor_id_on_shard(branch_shard).await {
                Ok(id) => id,
                Err(err) => {
                    for w in &local_win_refs {
                        let _ = w.stop();
                    }
                    for p in &prod_refs {
                        let _ = p.stop();
                    }
                    return Err(err);
                }
            };

            let (prod_tx, prod_rx) = shared_mailbox::<ProducerMsg>(prod_id, actor_cfg.mailbox);
            let prod_ref = ActorRef::new(prod_tx.clone());
            let (win_tx, win_rx) =
                shared_mailbox::<StageMsg<P::Item, P::Ack>>(local_win_id, actor_cfg.mailbox);
            let win_ref = ActorRef::new(win_tx.clone());

            let pf = Arc::clone(&producer_factory);
            let laf = Arc::clone(&local_agg_factory);
            let win_for_prod = win_ref.clone();
            let prod_for_win = prod_ref.clone();
            let merge_down = MergeBranchChannel::new(merge_ref.clone(), idx);
            let (ack, rx) = ReplyTo::channel();

            let spawn_res = self
                .exec_on_shard_async(branch_shard, move |sys| {
                    let producer = pf(idx, sys);
                    let mut p_opt =
                        Some(ProducerActor::new(producer, win_for_prod, producer_config));
                    let _ = sys.spawn_shared_from_mailbox(
                        prod_id,
                        prod_tx,
                        prod_rx,
                        actor_cfg,
                        RunnerHooks::default(),
                        move || p_opt.take().expect("partitioned producer spawns once"),
                    );

                    let local_agg = laf(idx, sys);
                    let mut w_opt = Some(EventTimeWindowActor::new(
                        local_agg,
                        ProducerUpstream::new(prod_for_win),
                        merge_down,
                        local_window_config,
                    ));
                    let _ = sys.spawn_shared_from_mailbox(
                        local_win_id,
                        win_tx,
                        win_rx,
                        actor_cfg,
                        RunnerHooks::default(),
                        move || w_opt.take().expect("partitioned local window spawns once"),
                    );
                    let _ = ack.send(());
                })
                .await;

            if let Err(err) = spawn_res {
                for w in &local_win_refs {
                    let _ = w.stop();
                }
                for p in &prod_refs {
                    let _ = p.stop();
                }
                return Err(err);
            }
            if let Err(err) = rx.await {
                for w in &local_win_refs {
                    let _ = w.stop();
                }
                for p in &prod_refs {
                    let _ = p.stop();
                }
                return Err(err);
            }

            prod_refs.push(prod_ref);
            local_win_refs.push(win_ref);
        }

        let local_upstreams: Vec<_> = local_win_refs
            .iter()
            .cloned()
            .map(StageUpstream::new)
            .collect();
        let global_for_merge = global_ref.clone();
        let merge_for_global = merge_ref.clone();
        let sink_for_global = sink_ref.clone();
        let (g_ack, g_rx) = ReplyTo::channel();
        let global_res = self
            .exec_on_shard_async(global_shard, move |sys| {
                let mut m_opt = Some(MergeActor::new(
                    local_upstreams,
                    global_for_merge,
                    global_window_config.stage,
                ));
                let _ = sys.spawn_shared_from_mailbox(
                    merge_id,
                    merge_tx,
                    merge_rx,
                    actor_cfg,
                    RunnerHooks::default(),
                    move || m_opt.take().expect("partitioned merge actor spawns once"),
                );

                let global_agg = global_agg_factory(sys);
                let mut gw_opt = Some(EventTimeWindowActor::new(
                    global_agg,
                    MergeUpstream::new(merge_for_global),
                    sink_for_global,
                    global_window_config,
                ));
                let _ = sys.spawn_shared_from_mailbox(
                    global_win_id,
                    global_tx,
                    global_rx,
                    actor_cfg,
                    RunnerHooks::default(),
                    move || {
                        gw_opt
                            .take()
                            .expect("partitioned global window spawns once")
                    },
                );
                let _ = g_ack.send(());
            })
            .await;

        if let Err(err) = global_res {
            for w in &local_win_refs {
                let _ = w.stop();
            }
            for p in &prod_refs {
                let _ = p.stop();
            }
            return Err(err);
        }
        if let Err(err) = g_rx.await {
            for w in &local_win_refs {
                let _ = w.stop();
            }
            for p in &prod_refs {
                let _ = p.stop();
            }
            return Err(err);
        }

        let global_for_sink = global_ref.clone();
        let (s_ack, s_rx) = ReplyTo::channel();
        let sink_res = self
            .exec_on_shard_async(sink_shard, move |sys| {
                let sink = sink_factory(sys);
                let mut s_opt = Some(BatchSinkActor::new(
                    sink,
                    NoopAcknowledger,
                    StageUpstream::new(global_for_sink),
                    batch_config,
                    Some(complete_tx),
                ));
                let _ = sys.spawn_shared_from_mailbox(
                    sink_id,
                    sink_tx,
                    sink_rx,
                    actor_cfg,
                    RunnerHooks::default(),
                    move || s_opt.take().expect("partitioned sink spawns once"),
                );
                let _ = s_ack.send(());
            })
            .await;

        if let Err(err) = sink_res {
            let _ = global_ref.stop();
            let _ = merge_ref.stop();
            for w in &local_win_refs {
                let _ = w.stop();
            }
            for p in &prod_refs {
                let _ = p.stop();
            }
            return Err(err);
        }
        if let Err(err) = s_rx.await {
            let _ = global_ref.stop();
            let _ = merge_ref.stop();
            for w in &local_win_refs {
                let _ = w.stop();
            }
            for p in &prod_refs {
                let _ = p.stop();
            }
            return Err(err);
        }

        let global_for_metrics = global_ref;
        let processor_metrics: SharedMetricsFn = Arc::new(move |reply| {
            global_for_metrics
                .try_tell(StageMsg::Metrics(reply))
                .map_err(|err| match err {
                    TrySendError::Full(_) => TrySendError::Full(()),
                    TrySendError::Closed(_) => TrySendError::Closed(()),
                    TrySendError::Unavailable => TrySendError::Unavailable,
                })
        });
        let sink_for_metrics = sink_ref.clone();
        let sink_metrics: SharedMetricsFn = Arc::new(move |reply| {
            sink_for_metrics
                .try_tell(StageMsg::Metrics(reply))
                .map_err(|err| match err {
                    TrySendError::Full(_) => TrySendError::Full(()),
                    TrySendError::Closed(_) => TrySendError::Closed(()),
                    TrySendError::Unavailable => TrySendError::Unavailable,
                })
        });
        let cancel_sink: Arc<dyn Fn() + Send + Sync> = Arc::new(move || {
            if sink_ref.try_tell(StageMsg::Cancel).is_err() {
                let _ = sink_ref.stop();
            }
        });

        let mut prod_iter = prod_refs.into_iter();
        let first_prod = prod_iter.next().expect("non-empty branch_shards checked");
        let extra_producers = prod_iter.collect();

        Ok(PipelineHandle {
            producer: first_prod,
            extra_producers,
            processor_metrics: Some(processor_metrics),
            sink_metrics,
            cancel_sink,
            complete_rx: Some(complete_rx),
        })
    }
}

struct LocalCollectSink<T> {
    items: Rc<RefCell<Vec<T>>>,
}

impl<T: 'static> StageBatchSink for LocalCollectSink<T> {
    type Item = T;
    type Error = Infallible;

    async fn flush_batch(&mut self, _batch_key: u64, items: Vec<T>) -> Result<(), Infallible> {
        self.items.borrow_mut().extend(items);
        Ok(())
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

    /// Executes this fused pipeline on a single shard's [`LocalActorSystem`] and collects all
    /// emitted payloads into a `Vec<F::Out>`.
    fn collect_local(
        self,
        system: &LocalActorSystem,
    ) -> impl Future<Output = Result<Vec<F::Out>, String>>;

    /// Spawns this fused pipeline across distinct Tokio shards on [`ShardedSystem`].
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
        let (producer, processor, prod_cfg, proc_cfg) = self.into_parts();
        system.spawn_pipeline_3(
            producer,
            processor,
            sink,
            acknowledger,
            prod_cfg,
            proc_cfg,
            batch_config,
        )
    }

    async fn collect_local(self, system: &LocalActorSystem) -> Result<Vec<F::Out>, String> {
        let out = Rc::new(RefCell::new(Vec::new()));
        let mut handle = self.run_local(
            system,
            LocalCollectSink {
                items: Rc::clone(&out),
            },
            NoopAcknowledger,
            BatchConfig::default()
                .with_max_batch_size(64)
                .with_max_batch_timeout(Duration::ZERO),
        );
        match handle.wait_complete().await {
            Ok(Ok(_metrics)) => Ok(Rc::try_unwrap(out)
                .map(RefCell::into_inner)
                .unwrap_or_else(|rc| core::mem::take(&mut *rc.borrow_mut()))),
            Ok(Err(reason)) => Err(reason),
            Err(err) => Err(format!("stream pipeline terminated unexpectedly: {err}")),
        }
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
        let (producer, processor, prod_cfg, proc_cfg) = self.into_parts();
        sharded
            .spawn_pipeline_3(
                producer_shard,
                processor_shard,
                sink_shard,
                move |_| producer,
                move |_| processor,
                sink_factory,
                prod_cfg,
                proc_cfg,
                batch_config,
            )
            .await
    }
}
