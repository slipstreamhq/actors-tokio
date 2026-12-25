//! Strongly-typed thread-per-core (`!Send` friendly) actor framework for Tokio
//! `LocalSet` and `LocalRuntime`, powered by [`actor_core`].
//!
//! Built on top of [`actor_core`] (`#![no_std]` + `alloc` with `std` cross-shard
//! primitives), this crate hosts actors on Tokio `LocalSet` executors across
//! Linux, macOS, and Windows:
//!
//! - [`LocalActorSystem`]: Per-shard `!Send` actor host with [`TaskGate`] graceful
//!   shutdown, dead-letter observability hooks, and [`PanicPolicy::Isolate`] fault containment.
//! - [`ShardedSystem`]: Multi-shard thread-per-core pool running one `current_thread`
//!   Tokio runtime + `LocalSet` per dedicated OS thread.
//! - [`SupervisorBuilder`], [`TokioSupervisorExt`], & [`TokioSupervisorHandleExt`]:
//!   OTP multi-child supervision trees supporting local and cross-shard children.
//! - [`LocalRef<M>`], [`ActorRef<M>`], & [`Recipient<M>`]: Zero-atomic intra-core
//!   handles alongside cross-shard `Send + Sync` handles with bounded backpressure.
//! - [`ShardRegion<Id, M>`]: Per-entity stateful sharding with lazy activation and
//!   race-free idle / LRU passivation.

#![forbid(unsafe_code)]
#![warn(missing_docs, missing_debug_implementations)]
#![cfg_attr(doc, deny(rustdoc::broken_intra_doc_links))]

pub mod actor_ref;
pub mod blocking;
pub mod context;
#[cfg(all(feature = "http", not(loom)))]
pub mod http;
pub mod persistence;
pub mod persistent_term;
pub mod pool;
pub mod pubsub;
pub mod receptionist;
#[cfg(feature = "cluster")]
pub mod remote;
pub mod runtime;
pub mod sharded;
pub mod sharding;
#[cfg(feature = "stream")]
pub mod stream;
pub mod supervisor;
pub mod system;
pub mod testkit;
#[cfg(feature = "tls")]
pub mod tls;

pub use actor_core as core;

pub use crate::{
    actor_ref::{ActorRef, ActorSendFuture, Recipient},
    blocking::{BlockingActorError, BlockingError, BlockingFnActor, run_blocking_catch},
    context::{
        TokioContextExt, TokioFnContextExt, TokioFsmContextExt, TokioPersistContextExt,
        TokioStateContextExt,
    },
    persistence::{
        LocalWalBundle, SyncPolicy, TokioOffsetStore, TokioReminderStore, TokioSnapshotStore,
        TokioWal, TypedSnapshotStore, TypedWalJournal, WalConfig, WalMetrics, WalRecoveryStats,
    },
    persistent_term::{LocalTermReader, PersistentTerm, SharedHeirGuard, SharedHeirSlot},
    pool::{PoolConfig, PoolRouter},
    pubsub::EventBus,
    receptionist::{GroupRouter, Receptionist},
    runtime::{TaskGate, TokioAmbient, TokioLocalRuntime, TokioSleepFuture},
    sharded::{ShardedObserverHandle, ShardedSystem, ShardedSystemBuilder},
    sharding::{
        DirectShardTransport, ShardEndpoint, ShardRegion, ShardTransport, spawn_shard_endpoint,
    },
    supervisor::{TokioSupervisorExt, TokioSupervisorHandleExt},
    system::{LocalActorSystem, SystemMetrics},
    testkit::TestProbe,
};

#[cfg(feature = "stream")]
pub use crate::stream::{
    PipelineHandle, SharedKillSwitch, SharedQueueOfferFuture, SharedQueueProducer,
    SharedSourceQueue, TokioSourceExt, shared_source_queue,
};
#[cfg(feature = "stream")]
pub use actor_core::SharedCancelHandle;

#[cfg(feature = "cluster")]
pub use crate::remote::{
    AsyncFrameRead, AsyncFrameWrite, BootstrapConfig, ClusterConfig, ClusterError,
    ClusterGroupRouter, ClusterIoError, ClusterIoErrorKind, ClusterMetrics, ClusterNode,
    ClusterObserverHandle, ClusterPolicy, ClusterProfile, ClusterPublisher, ClusterSingleton,
    ClusterSingletonConfig, ClusterTransport, ClusteredShardRegion, ControlPlaneTopologyProvider,
    DEFAULT_SEED_DISCOVERY_INTERVAL, DnsSeedDiscovery, FixedTabletPartitioner, FrameReader,
    GossipRingTopologyProvider, IpCidr, IpFamilyPolicy, LocalWalTabletTransfer,
    MAX_CRDT_KEYS_PER_NODE, MAX_DISCOVERED_SEEDS, NoopTabletStateTransfer, PolicyHook,
    PolicyViolation, RaftClusterConfig, RaftTopologyProvider, RemoteIoError, RemoteLinkHandle,
    RemoteShardTransport, SbrPolicy, SeedDiscovery, SharedPolicyHook, ShutdownSignal,
    StaticSeedDiscovery, StaticTopologyProvider, TabletExportFuture, TabletImportFuture,
    TabletStateTransfer, TcpKeepalive, TokioClusterDriver, TokioRaftStateStorage,
    TransportCapabilities, singleton_tablet_id,
};

#[cfg(feature = "tls")]
pub use crate::tls::{DEFAULT_CLUSTER_ALPN, TlsConfigError, TlsTransportConfig};
#[cfg(all(feature = "tls", not(loom)))]
pub use crate::tls::{TokioTlsReadHalf, TokioTlsStream, TokioTlsWriteHalf};

#[cfg(all(feature = "http", not(loom)))]
pub use crate::http::{
    ActorHttpError, ActorHttpServer, ActorHttpServerHandle, ActorObservabilityConfig,
    ActorRouterExt, ActorTraceLayer, ActorTraceService, DEFAULT_PORTABLE_MAX_BODY_BYTES,
    ExtraMetricsFn, ExtractedTrace, IngressMetrics, IngressMetricsLayer, IngressMetricsService,
    IntoHttpError, PROMETHEUS_CONTENT_TYPE, ReadinessCheckFn, ReadinessState, TRACEPARENT_HEADER,
    extract_or_new_trace_context, fresh_trace_context, healthz_route, http_response_into_axum,
    http1_core, inject_traceparent_header, metrics_route, observability_router, observer_route,
    owned_request_from_axum, portable_router_to_axum, readyz_route,
};
#[cfg(all(feature = "cluster-inspect", not(loom)))]
pub use crate::http::{
    ActorInspectState, AdminConfig, AdminMode, AdminRoute, CLUSTER_INSPECT_SCHEMA_VERSION,
    ClusterEventInspect, ClusterInspectSnapshot, DEFAULT_ADMIN_PORT, DEFAULT_ADMIN_PREFIX,
    HealthInspect, NvmeInspect, RaftInspectState, S3ActivityInspect, SwimMemberInspect,
    TabletInspect, cluster_inspect_health_route, cluster_inspect_metrics_route,
    cluster_inspect_route, cluster_inspect_router, format_prometheus_metrics,
    glommio_cluster_inspect,
};

pub use actor_core::{
    Actor, ActorConfig, ActorContext, ActorId, ActorIdGenerator, ActorMailboxEntry, ActorRuntime,
    ActorSysStatus, ActorTarget, AskError, AskRemoteCodec, AsyncFnActor, ChildRestart,
    ChildSnapshot, ClusterEvent, ClusterObserverSnapshot, Codec, CodecError, ConflictAction,
    ConsistentHashRing, ConsumerConfirmEvent, ConsumerDecision, CorrelationId, Crdt, CrdtData,
    CrdtDot, CrdtKind, CreditError, CreditProtocolViolation, CreditWindow, DEFAULT_MAX_FRAME_BYTES,
    DEFAULT_MAX_TRACKED_PRODUCERS, DEFAULT_REMOTE_MAX_FRAME_BYTES, DEFAULT_VIRTUAL_NODES,
    DeadLetterEvent, DeadLetterHook, DeadLetterReason, DecodedSnapshot, DecodedWalFrame,
    DelayedJournal, DeliveryAck, DeliveryAckCodec, DeliveryEnvelope, DeliveryOutcome, DownEvent,
    DowningPolicy, DurableStateActor, DurableStateAdapter, DurableStateConfig, DurableStateError,
    DynamicChildError, DynamicChildSpec, EntityConfig, EntityLifecycleState, EntityObserverEntry,
    EnvelopeRemoteCodec, EventEnvelope, EventJournal, ExitReason, FlushMode, FnActor, FnContext,
    FsmAdapter, FsmConfig, FsmContext, FsmEffect, FsmEnterEffect, GCounter, GossipRingTopology,
    HashPartitioner, HeirError, HeirGuard, HeirSlot, HelloStatus, I64Codec, InMemoryJournal,
    InMemoryOffsetStore, InMemoryReminderStore, InMemoryStateStore, InboundCreditTracker,
    Incarnation, Instant, JournalError, LWWMap, LWWRegister, LinkHandle, Listing, LocalEventBus,
    LocalGroupRouter, LocalId, LocalKillFuture, LocalMailboxRx, LocalMailboxTx, LocalOneshotFuture,
    LocalPersistentTerm, LocalReceptionist, LocalRecipient, LocalRecvTracedFuture, LocalRef,
    LocalReplyTo, LocalShardRegion, LocalTestProbe, MAX_CRDT_ENTRIES, MAX_CRDT_KEY_BYTES,
    MAX_CRDT_SYNC_KEY_BYTES, MAX_CRDT_VALUE_BYTES, MAX_GOSSIP_DIGEST_MEMBERS,
    MAX_OBSERVER_TOP_ENTRIES, MAX_PENDING_SYS_QUERIES, MAX_PERSISTENCE_ID_BYTES,
    MAX_RAFT_ENTRIES_PER_FRAME, MAX_RAFT_LOG_ENTRIES, MAX_RAFT_SNAPSHOT_NODES,
    MAX_RAFT_SNAPSHOT_TABLETS, MAX_RAFT_SNAPSHOT_VOTERS, MAX_REMINDER_KEY_BYTES,
    MAX_REMINDER_NAME_BYTES, MAX_REMINDER_PAYLOAD_BYTES, MAX_REMINDERS_PER_STORE,
    MAX_SERVICE_KEY_BYTES, MAX_SERVICE_SYNC_ENTRIES, MAX_TABLET_STATE_ENTITIES,
    MAX_TABLET_STATE_EVENTS_PER_ENTITY, MAX_TABLET_STATE_SNAPSHOTS, MAX_TOPIC_NAME_BYTES,
    MAX_VIRTUAL_NODES, MAX_WAL_EVENT_TAGS, MAX_WAL_TAG_BYTES, MailboxConfig, MailboxItem,
    MailboxMetrics, MailboxReceiver, MemberRecord, MemberStatus, MessagePriority, NodeEpoch,
    NodeId, NodeSlotInfo, NoopSnapshotStore, OFFSET_FILE_LEN, OFFSET_MAGIC, OFFSET_VERSION, ORSet,
    OverflowPolicy, PNCounter, PanicPolicy, Partitioner, PendingReply, PersistActorError,
    PersistContext, PersistEffect, PersistenceConfig, PersistenceId, PersistenceIdError,
    PersistentActor, PersistentActorAdapter, PhiAccrualConfig, PhiAccrualDetector,
    PlainRemoteCodec, PollBoundary, ProbeError, ProducerEvent, ProjectionConfig, ProjectionError,
    ProjectionHandler, ProjectionOffset, ProjectionOffsetStore, ProjectionRunner, PubSubError,
    QuarantineTable, RAFT_STATE_MAGIC, RAFT_STATE_VERSION, REMINDER_FILE_MAGIC,
    REMINDER_FILE_VERSION, REMINDER_HEADER_LEN, REMOTE_CRC_LEN, REMOTE_FRAME_HEADER_LEN,
    REMOTE_PROTOCOL_MAGIC, REMOTE_PROTOCOL_VERSION, RaftAction, RaftConfig, RaftLogEntry,
    RaftObserverSnapshot, RaftPersistentState, RaftRole, RaftSnapshotData, RaftTopologyNode,
    RawBytesCodec, RawReplySender, ReceptionistError, RecoveryMode, RegionId,
    RegionObserverSnapshot, RegionTarget, ReliableConsumerState, ReliableDeliveryError,
    ReliableProducerConfig, ReliableProducerState, ReminderRecord, ReminderScheduler,
    ReminderStore, ReminderTick, RemoteAsk, RemoteCodec, RemoteDecodeContext, RemoteEncodeContext,
    RemoteErrorCode, RemoteMessage, ReplyChannel, ReplyCorrelationTable, ReplyFuture, ReplySink,
    ReplyTo, RestartPolicy, RouteEpoch, RouteRejection, RouterError, RoutingStrategy, RunnerHooks,
    SelfMsgSender, SendDeadLetterHook, SendError, SendSignalSender, ServiceKey, ShardError,
    ShardId, ShardObserverSnapshot, ShardServices, SharedKillFuture, SharedMailboxRx,
    SharedMailboxTx, SharedRecvFuture, SharedRecvSystemFuture, SharedRecvTracedFuture,
    SharedSendFuture, SharedWatchCallback, Signal, SignalSender, SnapshotRecord, SnapshotStore,
    SpanId, StashBuffer, StateContext, StateEffect, StateMachineActor, StateStore, StateStoreError,
    StdPanicBoundary, StoredState, StringCodec, SubscriptionId, SupervisionStrategy,
    SupervisorActor, SupervisorBuilder, SupervisorConfig, SupervisorError, SupervisorHandle,
    SupervisorMsg, SwimAction, SwimConfig, SwimMembership, SystemObserverSnapshot, SystemSignal,
    TABLET_STATE_BATCH_MAGIC, TABLET_STATE_BATCH_VERSION, TRACE_CONTEXT_WIRE_LEN,
    TRACEPARENT_V0_LEN, TabletId, TabletMigration, TabletOwner, TabletSnapshotTransfer,
    TabletStateBatch, TabletTable, TabletWalEntityTransfer, TabletWalEventTransfer,
    TaggedEventEnvelope, TaggedEventStream, TellMode, TimedActorTarget, TimedRegionTarget,
    TimerHandle, Topic, TopologyCommand, TopologyEffect, TopologyProvider, TopologyStateMachine,
    TraceContext, TraceError, TraceFlags, TraceId, TraceScopeGuard, TreeStrategy, TrySendError,
    U32Codec, U64Codec, UnitCodec, WIRE_FLAG_CONTROL_PRIORITY, WIRE_FLAG_CRC32C,
    WIRE_FLAG_TRACE_CONTEXT, WalFormatError, WalRecordKind, WalScanResult, WalTagIter, WatcherId,
    WireError, WireFrame, WireHeader, advance_periodic_due, crc32c, crc32c_update,
    current_trace_context, decode_crdt_data, decode_frame, decode_frame_body,
    decode_frame_body_with_trace, decode_frame_header, decode_frame_with_trace, decode_offset_file,
    decode_raft_state, decode_reminders_snapshot, decode_reply, decode_tablet_state_batch,
    encode_crdt_data, encode_frame, encode_frame_with_trace, encode_offset_file, encode_raft_state,
    encode_reminders_snapshot, encode_reply, encode_tablet_state_batch, encode_tagged_event_frame,
    enter_trace_context, local_mailbox, local_mailbox_with_dead_letters, local_priority_mailbox,
    offset_filename_stem, pack_tablet_state_batches, run_actor, shared_mailbox,
    shared_mailbox_with_dead_letters, shared_priority_mailbox, timeout, with_trace_context,
};

#[cfg(feature = "stream")]
pub use actor_core::{
    AckStatus, AsyncFnBatchSink, AsyncFnProducer, AsyncOrder, AsyncStageMapper, BalanceActor,
    BatchAcknowledger, BatchByFlow, BatchConfig, BatchErrorPolicy, BatchSinkActor, BroadcastActor,
    ChainFlow, ConcatActor, ConflateActor, DEFAULT_BATCH_MAX_SIZE, DEFAULT_MAX_ACTIVE_WINDOWS,
    DEFAULT_STAGE_MAX_BUFFER, DEFAULT_STAGE_MAX_DEMAND, DedupFlow, DropChannel, EnvelopeBatch,
    EventTimeFlow, EventTimeWindowActor, ExtrapolateActor, FanOutInputChannel, FanOutMsg,
    FilterFlow, FilterMapFlow, FlatMapFlow, FlowBatch, FlowBuilder, FlowProcessor, FnAsyncMapper,
    IdentityFlow, IndexedUpstream, IterProducer, LocalKillSwitch, LocalPipelineHandle,
    LocalQueueOfferFuture, LocalQueueProducer, LocalSourceQueue, MAX_SLIDING_WINDOW_LEN,
    MAX_SLIDING_WINDOWS_PER_ITEM, MapAsyncActor, MapAsyncInputChannel, MapAsyncMsg,
    MapAsyncUpstream, MapEnvelopeFlow, MapFlow, MergeActor, MergeBranchChannel, MergeMsg,
    MergeUpstream, NoopAcknowledger, OffsetStoreAcknowledger, PartitionActor, ProcessOutput,
    ProcessorActor, ProduceOutput, ProducerActor, ProducerMsg, ProducerUpstream, QueueOfferError,
    QueueOverflowPolicy, RestartProducer, RestartSourceConfig, ScanFlow, SkipFlow, SlidingFlow,
    StageBatchSink, StageChannel, StageConfig, StageMetrics, StageMsg, StageProcessor,
    StageProducer, StageUpstream, StreamEnvelope, StreamSource, SyncFlow, TaggedStreamProducer,
    TakeFlow, TakeWhileFlow, ThrottleActor, ThrottleConfig, UpstreamControl, WatermarkStrategy,
    WindowAggregator, WindowAssigner, WindowBounds, WindowConfig, WindowedOutput, ZipActor,
    ZipLeftChannel, ZipMsg, ZipRightChannel, ZipUpstream, local_source_queue,
    spawn_local_pipeline_2, spawn_local_pipeline_3,
};

#[cfg(any(feature = "postcard", feature = "serde-json"))]
pub use actor_core::DEFAULT_MAX_CODEC_BYTES;

#[cfg(feature = "postcard")]
pub use actor_core::{PostcardCodec, decode_reply_postcard, encode_reply_postcard};

#[cfg(feature = "serde-json")]
pub use actor_core::{JsonCodec, decode_reply_json, encode_reply_json};

#[cfg(feature = "macros")]
pub use actor_core_macros::tokio_actor_protocol as actor_protocol;

/// Commonly used types for writing thread-per-core actors on Tokio `LocalSet`.
pub mod prelude {
    pub use crate::{
        Actor, ActorConfig, ActorContext, ActorId, ActorMailboxEntry, ActorRef, ActorSysStatus,
        ActorTarget, AskError, AsyncFnActor, BlockingActorError, BlockingError, BlockingFnActor,
        ChildRestart, ChildSnapshot, Codec, CodecError, ConflictAction, ConsistentHashRing,
        ConsumerConfirmEvent, ConsumerDecision, Crdt, CrdtData, CrdtDot, CrdtKind, DeadLetterEvent,
        DeadLetterReason, DeliveryAck, DeliveryAckCodec, DeliveryEnvelope, DownEvent,
        DurableStateActor, DurableStateAdapter, DurableStateConfig, DurableStateError,
        DynamicChildError, DynamicChildSpec, EntityConfig, EntityLifecycleState,
        EntityObserverEntry, EventBus, EventEnvelope, EventJournal, ExitReason, FlushMode, FnActor,
        FnContext, FsmAdapter, FsmConfig, FsmContext, FsmEffect, FsmEnterEffect, GCounter,
        GroupRouter, HashPartitioner, HeirError, HeirGuard, HeirSlot, InMemoryJournal,
        InMemoryOffsetStore, InMemoryReminderStore, InMemoryStateStore, Incarnation, JournalError,
        LWWMap, LWWRegister, LinkHandle, Listing, LocalActorSystem, LocalEventBus,
        LocalGroupRouter, LocalPersistentTerm, LocalReceptionist, LocalRecipient, LocalRef,
        LocalReplyTo, LocalShardRegion, LocalTermReader, LocalTestProbe, LocalWalBundle,
        MailboxConfig, MailboxMetrics, MessagePriority, NodeId, NoopSnapshotStore, ORSet,
        OverflowPolicy, PNCounter, PanicPolicy, Partitioner, PersistActorError, PersistContext,
        PersistEffect, PersistenceConfig, PersistenceId, PersistentActor, PersistentActorAdapter,
        PersistentTerm, PoolConfig, PoolRouter, ProbeError, ProducerEvent, ProjectionConfig,
        ProjectionError, ProjectionHandler, ProjectionOffset, ProjectionOffsetStore,
        ProjectionRunner, PubSubError, RawBytesCodec, Receptionist, ReceptionistError, Recipient,
        RecoveryMode, RegionObserverSnapshot, RegionTarget, ReliableConsumerState,
        ReliableDeliveryError, ReliableProducerConfig, ReliableProducerState, ReminderRecord,
        ReminderScheduler, ReminderStore, ReminderTick, ReplyTo, RestartPolicy, RouterError,
        RoutingStrategy, SendError, ServiceKey, ShardEndpoint, ShardError, ShardId,
        ShardObserverSnapshot, ShardRegion, ShardServices, ShardedObserverHandle, ShardedSystem,
        ShardedSystemBuilder, SharedHeirGuard, SharedHeirSlot, Signal, SnapshotRecord,
        SnapshotStore, SpanId, StateContext, StateEffect, StateMachineActor, StateStore,
        StateStoreError, StdPanicBoundary, StoredState, SubscriptionId, SupervisionStrategy,
        SupervisorActor, SupervisorBuilder, SupervisorConfig, SupervisorError, SupervisorHandle,
        SupervisorMsg, SyncPolicy, SystemMetrics, SystemObserverSnapshot, SystemSignal,
        TaggedEventEnvelope, TaggedEventStream, TaskGate, TestProbe, TimedActorTarget,
        TimedRegionTarget, TimerHandle, TokioContextExt, TokioFnContextExt, TokioFsmContextExt,
        TokioLocalRuntime, TokioOffsetStore, TokioPersistContextExt, TokioReminderStore,
        TokioSnapshotStore, TokioStateContextExt, TokioSupervisorExt, TokioSupervisorHandleExt,
        TokioWal, Topic, TraceContext, TraceError, TraceFlags, TraceId, TraceScopeGuard,
        TreeStrategy, TrySendError, TypedSnapshotStore, TypedWalJournal, WalConfig, WalMetrics,
        WalRecoveryStats, current_trace_context, enter_trace_context, run_blocking_catch,
        spawn_shard_endpoint, with_trace_context,
    };

    #[cfg(feature = "stream")]
    pub use crate::{
        AckStatus, AsyncFnBatchSink, AsyncFnProducer, AsyncOrder, AsyncStageMapper, BalanceActor,
        BatchAcknowledger, BatchConfig, BatchErrorPolicy, BatchSinkActor, BroadcastActor,
        ConcatActor, ConflateActor, DropChannel, EnvelopeBatch, EventTimeWindowActor,
        ExtrapolateActor, FanOutInputChannel, FanOutMsg, FlowBuilder, FlowProcessor, FnAsyncMapper,
        IndexedUpstream, IterProducer, LocalKillSwitch, LocalPipelineHandle, LocalQueueProducer,
        LocalSourceQueue, MapAsyncActor, MapAsyncInputChannel, MapAsyncMsg, MapAsyncUpstream,
        MergeActor, MergeBranchChannel, MergeMsg, MergeUpstream, NoopAcknowledger,
        OffsetStoreAcknowledger, PartitionActor, PipelineHandle, ProcessOutput, ProcessorActor,
        ProduceOutput, ProducerActor, ProducerMsg, ProducerUpstream, QueueOfferError,
        QueueOverflowPolicy, RestartProducer, RestartSourceConfig, SharedCancelHandle,
        SharedKillSwitch, SharedQueueProducer, SharedSourceQueue, StageBatchSink, StageChannel,
        StageConfig, StageMetrics, StageMsg, StageProcessor, StageProducer, StageUpstream,
        StreamEnvelope, StreamSource, SyncFlow, TaggedStreamProducer, ThrottleActor,
        ThrottleConfig, TokioSourceExt, UpstreamControl, WatermarkStrategy, WindowAggregator,
        WindowAssigner, WindowBounds, WindowConfig, WindowedOutput, ZipActor, ZipLeftChannel,
        ZipMsg, ZipRightChannel, ZipUpstream, local_source_queue, shared_source_queue,
        spawn_local_pipeline_2, spawn_local_pipeline_3,
    };

    #[cfg(feature = "postcard")]
    pub use crate::{PostcardCodec, decode_reply_postcard, encode_reply_postcard};

    #[cfg(feature = "serde-json")]
    pub use crate::{JsonCodec, decode_reply_json, encode_reply_json};

    #[cfg(feature = "macros")]
    pub use crate::actor_protocol;

    #[cfg(feature = "cluster")]
    pub use crate::{
        AskRemoteCodec, BootstrapConfig, ClusterConfig, ClusterError, ClusterEvent,
        ClusterGroupRouter, ClusterMetrics, ClusterNode, ClusterObserverHandle,
        ClusterObserverSnapshot, ClusterPublisher, ClusterSingleton, ClusterSingletonConfig,
        ClusterTransport, ClusteredShardRegion, CorrelationId, DnsSeedDiscovery, DowningPolicy,
        EnvelopeRemoteCodec, FixedTabletPartitioner, GossipRingTopology,
        GossipRingTopologyProvider, I64Codec, LocalWalTabletTransfer, MemberRecord, MemberStatus,
        NodeEpoch, NodeSlotInfo, NoopTabletStateTransfer, PhiAccrualConfig, PlainRemoteCodec,
        RaftClusterConfig, RaftConfig, RaftObserverSnapshot, RaftRole, RaftSnapshotData,
        RaftTopologyProvider, RegionId, RemoteAsk, RemoteCodec, RemoteDecodeContext,
        RemoteEncodeContext, RemoteLinkHandle, RemoteMessage, RemoteShardTransport, RouteEpoch,
        SbrPolicy, SeedDiscovery, StaticSeedDiscovery, StaticTopologyProvider, StringCodec,
        SwimConfig, TabletId, TabletMigration, TabletOwner, TabletSnapshotTransfer,
        TabletStateBatch, TabletStateTransfer, TabletTable, TabletWalEntityTransfer,
        TabletWalEventTransfer, TcpKeepalive, TopologyCommand, TopologyProvider, U32Codec,
        U64Codec, UnitCodec, decode_reply, decode_tablet_state_batch, encode_reply,
        encode_tablet_state_batch, pack_tablet_state_batches, singleton_tablet_id,
    };

    #[cfg(feature = "tls")]
    pub use crate::{DEFAULT_CLUSTER_ALPN, TlsConfigError, TlsTransportConfig};
    #[cfg(all(feature = "tls", not(loom)))]
    pub use crate::{TokioTlsReadHalf, TokioTlsStream, TokioTlsWriteHalf};

    #[cfg(all(feature = "http", not(loom)))]
    pub use crate::{
        ActorHttpError, ActorHttpServer, ActorHttpServerHandle, ActorObservabilityConfig,
        ActorRouterExt, ActorTraceLayer, ActorTraceService, DEFAULT_PORTABLE_MAX_BODY_BYTES,
        ExtraMetricsFn, ExtractedTrace, IngressMetrics, IngressMetricsLayer, IngressMetricsService,
        IntoHttpError, PROMETHEUS_CONTENT_TYPE, ReadinessCheckFn, ReadinessState,
        TRACEPARENT_HEADER, extract_or_new_trace_context, fresh_trace_context, healthz_route,
        http_response_into_axum, inject_traceparent_header, metrics_route, observability_router,
        observer_route, owned_request_from_axum, portable_router_to_axum, readyz_route,
    };
    #[cfg(all(feature = "cluster-inspect", not(loom)))]
    pub use crate::{
        ActorInspectState, AdminConfig, AdminMode, AdminRoute, CLUSTER_INSPECT_SCHEMA_VERSION,
        ClusterInspectSnapshot, HealthInspect, RaftInspectState, SwimMemberInspect, TabletInspect,
        cluster_inspect_health_route, cluster_inspect_metrics_route, cluster_inspect_route,
        cluster_inspect_router, format_prometheus_metrics,
    };
}
