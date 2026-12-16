//! Isolated runtime-adapter Criterion benchmarks for `actors-tokio`.
//!
//! Mirrors `glommio-actors/benches/adapter_bench.rs` with identical group names,
//! benchmark IDs, payloads, shard counts, and WAL configurations so both runtime
//! adapters can be tuned independently and compared apples-to-apples.

use core::{
    convert::Infallible,
    future::{Future, poll_fn},
    hint::black_box,
    pin::Pin,
    task::Poll,
    time::Duration,
};
use std::{
    path::PathBuf,
    sync::atomic::{AtomicU64, Ordering},
};

use actors_tokio::{
    Actor, ActorConfig, ActorContext, ActorRef, BatchConfig, EntityConfig, LocalActorSystem,
    LocalReplyTo, MailboxConfig, NoopAcknowledger, PanicPolicy, PersistenceId, ProcessOutput,
    ProduceOutput, ReplyTo, ShardId, ShardedSystem, StageBatchSink, StageConfig, StageProcessor,
    StageProducer, StreamEnvelope, SyncPolicy, TokioWal, WalConfig,
};
use criterion::{BatchSize, Criterion, Throughput, criterion_group, criterion_main};

// ============================================================================
// Shared benchmark actors & streaming stages
// ============================================================================

enum LocalMsg {
    Add(u64),
    Read(LocalReplyTo<u64>),
}

struct LocalCounterActor {
    sum: u64,
}

impl Actor for LocalCounterActor {
    type Msg = LocalMsg;
    type Error = Infallible;

    async fn handle(
        &mut self,
        msg: Self::Msg,
        _ctx: &mut ActorContext<Self>,
    ) -> Result<(), Infallible> {
        match msg {
            LocalMsg::Add(v) => {
                self.sum = self.sum.wrapping_add(v);
            }
            LocalMsg::Read(reply) => {
                let _ = reply.send(self.sum);
            }
        }
        Ok(())
    }
}

enum SharedMsg {
    Add(u64),
    Read(ReplyTo<u64>),
}

struct SharedCounterActor {
    sum: u64,
}

impl Actor for SharedCounterActor {
    type Msg = SharedMsg;
    type Error = Infallible;

    async fn handle(
        &mut self,
        msg: Self::Msg,
        _ctx: &mut ActorContext<Self>,
    ) -> Result<(), Infallible> {
        match msg {
            SharedMsg::Add(v) => {
                self.sum = self.sum.wrapping_add(v);
            }
            SharedMsg::Read(reply) => {
                let _ = reply.send(self.sum);
            }
        }
        Ok(())
    }
}

struct FanInCmd {
    count: u64,
    done: ReplyTo<()>,
}

struct FanInSenderActor {
    target: ActorRef<SharedMsg>,
}

impl Actor for FanInSenderActor {
    type Msg = FanInCmd;
    type Error = Infallible;

    async fn handle(
        &mut self,
        cmd: Self::Msg,
        _ctx: &mut ActorContext<Self>,
    ) -> Result<(), Infallible> {
        for i in 0..cmd.count {
            let _ = self.target.tell(SharedMsg::Add(i)).await;
        }
        let _ = cmd.done.send(());
        Ok(())
    }
}

struct RangeProducer {
    next: u64,
    limit: u64,
}

impl StageProducer for RangeProducer {
    type Item = u64;
    type Ack = ();
    type Error = Infallible;

    async fn produce(
        &mut self,
        demand: usize,
    ) -> Result<ProduceOutput<Self::Item, Self::Ack>, Self::Error> {
        if self.next >= self.limit {
            return Ok(ProduceOutput::Complete);
        }
        let remaining = (self.limit - self.next) as usize;
        let count = demand.min(remaining);
        let mut items = Vec::with_capacity(count);
        for _ in 0..count {
            items.push(StreamEnvelope::new(self.next));
            self.next += 1;
        }
        Ok(ProduceOutput::Items(items))
    }
}

struct DoubleProcessor;

impl StageProcessor for DoubleProcessor {
    type In = u64;
    type Out = u64;
    type Ack = ();
    type Error = Infallible;

    async fn process(
        &mut self,
        item: StreamEnvelope<Self::In, Self::Ack>,
    ) -> Result<ProcessOutput<Self::Out, Self::Ack>, Self::Error> {
        Ok(ProcessOutput::Emit(StreamEnvelope::new(
            item.payload.wrapping_mul(2),
        )))
    }
}

struct CountingSink {
    total: u64,
}

impl StageBatchSink for CountingSink {
    type Item = u64;
    type Error = Infallible;

    async fn flush_batch(&mut self, _key: u64, items: Vec<u64>) -> Result<(), Self::Error> {
        for v in items {
            self.total = self.total.wrapping_add(v);
        }
        black_box(self.total);
        Ok(())
    }
}

// ============================================================================
// Zero-dependency helpers
// ============================================================================

async fn join_all_local<F, T>(futs: Vec<F>) -> Vec<T>
where
    F: Future<Output = T>,
{
    let mut pinned: Vec<Option<Pin<Box<F>>>> =
        futs.into_iter().map(|f| Some(Box::pin(f))).collect();
    let mut results: Vec<Option<T>> = (0..pinned.len()).map(|_| None).collect();
    let mut remaining = pinned.len();

    poll_fn(|cx| {
        for idx in 0..pinned.len() {
            if let Some(fut) = pinned[idx].as_mut()
                && let Poll::Ready(val) = fut.as_mut().poll(cx)
            {
                pinned[idx] = None;
                results[idx] = Some(val);
                remaining -= 1;
            }
        }
        if remaining == 0 {
            Poll::Ready(())
        } else {
            Poll::Pending
        }
    })
    .await;

    results
        .into_iter()
        .map(|opt| opt.expect("joined future completed"))
        .collect()
}

static TEMP_DIR_SEQ: AtomicU64 = AtomicU64::new(0);

struct TempWalDir {
    path: PathBuf,
}

impl TempWalDir {
    fn new(tag: &str) -> Self {
        let base = std::env::var_os("WAL_BENCH_DIR")
            .map(PathBuf::from)
            .unwrap_or_else(std::env::temp_dir);
        let seq = TEMP_DIR_SEQ.fetch_add(1, Ordering::Relaxed);
        let pid = std::process::id();
        let path = base.join(format!("actors_tokio_bench_{tag}_{pid}_{seq}"));
        let _ = std::fs::remove_dir_all(&path);
        std::fs::create_dir_all(&path).expect("create temp wal dir");
        Self { path }
    }
}

impl Drop for TempWalDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.path);
    }
}

fn new_tokio_local_rt() -> (tokio::runtime::Runtime, tokio::task::LocalSet) {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("build tokio current_thread runtime");
    let local = tokio::task::LocalSet::new();
    (rt, local)
}

// ============================================================================
// Group 1: Single-shard local actor overhead
// ============================================================================

fn bench_local_actors(c: &mut Criterion) {
    let mut group = c.benchmark_group("local_actors");

    // 1. LocalRef burst 64 + ask barrier on LocalActorSystem
    {
        let (rt, local) = new_tokio_local_rt();
        let (sys, addr) = local.block_on(&rt, async {
            let sys = LocalActorSystem::new();
            let cfg = ActorConfig::default()
                .with_mailbox(MailboxConfig::bounded(256).with_batch_size(64));
            let addr = sys.spawn_local_with(cfg, || LocalCounterActor { sum: 0 });
            (sys, addr)
        });

        group.throughput(Throughput::Elements(65));
        group.bench_function("local_tell_burst_64", |b| {
            b.iter(|| {
                local.block_on(&rt, async {
                    for i in 0..64u64 {
                        addr.try_tell(LocalMsg::Add(black_box(i))).unwrap();
                    }
                    let sum = addr.ask(LocalMsg::Read).await.unwrap();
                    black_box(sum);
                });
            });
        });

        local.block_on(&rt, sys.shutdown());
    }

    // 2. LocalRef single ask roundtrip
    {
        let (rt, local) = new_tokio_local_rt();
        let (sys, addr) = local.block_on(&rt, async {
            let sys = LocalActorSystem::new();
            let addr = sys.spawn_local(|| LocalCounterActor { sum: 1 });
            (sys, addr)
        });

        group.throughput(Throughput::Elements(1));
        group.bench_function("local_ask_roundtrip", |b| {
            b.iter(|| {
                local.block_on(&rt, async {
                    let sum = addr.ask(LocalMsg::Read).await.unwrap();
                    black_box(sum);
                });
            });
        });

        local.block_on(&rt, sys.shutdown());
    }

    // 3. Shared ActorRef same-shard burst 64 + ask barrier
    {
        let (rt, local) = new_tokio_local_rt();
        let (sys, addr) = local.block_on(&rt, async {
            let sys = LocalActorSystem::new();
            let cfg = ActorConfig::default()
                .with_mailbox(MailboxConfig::bounded(256).with_batch_size(64));
            let addr = sys.spawn_with(cfg, || SharedCounterActor { sum: 0 });
            (sys, addr)
        });

        group.throughput(Throughput::Elements(65));
        group.bench_function("shared_same_shard_tell_burst_64", |b| {
            b.iter(|| {
                local.block_on(&rt, async {
                    for i in 0..64u64 {
                        addr.try_tell(SharedMsg::Add(black_box(i))).unwrap();
                    }
                    let sum = addr.ask(SharedMsg::Read).await.unwrap();
                    black_box(sum);
                });
            });
        });

        local.block_on(&rt, sys.shutdown());
    }

    // 4. Shared ActorRef same-shard ask roundtrip
    {
        let (rt, local) = new_tokio_local_rt();
        let (sys, addr) = local.block_on(&rt, async {
            let sys = LocalActorSystem::new();
            let addr = sys.spawn(|| SharedCounterActor { sum: 1 });
            (sys, addr)
        });

        group.throughput(Throughput::Elements(1));
        group.bench_function("shared_same_shard_ask_roundtrip", |b| {
            b.iter(|| {
                local.block_on(&rt, async {
                    let sum = addr.ask(SharedMsg::Read).await.unwrap();
                    black_box(sum);
                });
            });
        });

        local.block_on(&rt, sys.shutdown());
    }

    // 5. LocalShardRegion warm tell burst across 1,000 entities
    {
        let (rt, local) = new_tokio_local_rt();
        let (sys, region) = local.block_on(&rt, async {
            let sys = LocalActorSystem::new();
            let cfg = EntityConfig {
                mailbox: MailboxConfig::bounded(256).with_batch_size(64),
                ..EntityConfig::default()
            };
            let region = sys.local_shard_region(cfg, PanicPolicy::Isolate, |_id: &u64| {
                LocalCounterActor { sum: 0 }
            });
            for id in 0..1_000u64 {
                region.try_tell(id, LocalMsg::Add(1)).unwrap();
            }
            let _ = region.ask(999, LocalMsg::Read).await.unwrap();
            (sys, region)
        });

        let mut cursor = 0u64;
        group.throughput(Throughput::Elements(65));
        group.bench_function("local_region_warm_tell_1k", |b| {
            b.iter(|| {
                local.block_on(&rt, async {
                    for _ in 0..64 {
                        let id = cursor % 1_000;
                        cursor = cursor.wrapping_add(1);
                        region.try_tell(id, LocalMsg::Add(1)).unwrap();
                    }
                    let last_id = cursor.wrapping_sub(1) % 1_000;
                    let sum = region.ask(last_id, LocalMsg::Read).await.unwrap();
                    black_box(sum);
                });
            });
        });

        local.block_on(&rt, async {
            region.shutdown().await;
            sys.shutdown().await;
        });
    }

    // 6. Spawn + graceful teardown of 100 local actors on LocalActorSystem
    {
        let (rt, local) = new_tokio_local_rt();
        group.throughput(Throughput::Elements(100));
        group.bench_function("local_spawn_teardown_100", |b| {
            b.iter(|| {
                local.block_on(&rt, async {
                    let sys = LocalActorSystem::new();
                    for _ in 0..100 {
                        let _ = sys.spawn_local(|| LocalCounterActor { sum: 0 });
                    }
                    sys.shutdown().await;
                });
            });
        });
    }

    group.finish();
}

// ============================================================================
// Group 2: Cross-shard waking, fan-in, and DirectShardTransport
// ============================================================================

fn bench_cross_shard(c: &mut Criterion) {
    let mut group = c.benchmark_group("cross_shard");
    let (driver_rt, driver_local) = new_tokio_local_rt();

    let sharded = ShardedSystem::builder(4)
        .name("bench-tokio-shard")
        .start()
        .expect("start 4-shard tokio system");

    // 1. Cross-shard single ask RTT (driver Tokio LocalSet -> Shard 1)
    {
        let target = driver_local.block_on(&driver_rt, async {
            let cfg = ActorConfig::default()
                .with_mailbox(MailboxConfig::bounded(512).with_batch_size(64));
            sharded
                .spawn_on_shard_with(ShardId(1), cfg, || SharedCounterActor { sum: 1 })
                .await
                .unwrap()
        });

        group.throughput(Throughput::Elements(1));
        group.bench_function("actor_ref_cross_shard_ping_pong", |b| {
            b.iter(|| {
                driver_local.block_on(&driver_rt, async {
                    let v = target.ask(SharedMsg::Read).await.unwrap();
                    black_box(v);
                });
            });
        });

        let _ = target.stop();
    }

    // 2. Cross-shard burst 256 tells + 1 ask barrier
    {
        let target = driver_local.block_on(&driver_rt, async {
            let cfg = ActorConfig::default()
                .with_mailbox(MailboxConfig::bounded(1024).with_batch_size(64));
            sharded
                .spawn_on_shard_with(ShardId(1), cfg, || SharedCounterActor { sum: 0 })
                .await
                .unwrap()
        });

        group.throughput(Throughput::Elements(257));
        group.bench_function("actor_ref_cross_shard_burst_256", |b| {
            b.iter(|| {
                driver_local.block_on(&driver_rt, async {
                    for i in 0..256u64 {
                        target.try_tell(SharedMsg::Add(black_box(i))).unwrap();
                    }
                    let v = target.ask(SharedMsg::Read).await.unwrap();
                    black_box(v);
                });
            });
        });

        let _ = target.stop();
    }

    // 3. 4-to-1 cross-shard fan-in (4 sender shards -> 1 receiver shard, 256 msgs each = 1024)
    {
        let (target, senders) = driver_local.block_on(&driver_rt, async {
            let recv_cfg = ActorConfig::default()
                .with_mailbox(MailboxConfig::bounded(2048).with_batch_size(64));
            let target = sharded
                .spawn_on_shard_with(ShardId(0), recv_cfg, || SharedCounterActor { sum: 0 })
                .await
                .unwrap();

            let mut senders = Vec::with_capacity(4);
            for shard_idx in 0..4u16 {
                let t = target.clone();
                let sender = sharded
                    .spawn_on_shard(ShardId(shard_idx), move || FanInSenderActor {
                        target: t.clone(),
                    })
                    .await
                    .unwrap();
                senders.push(sender);
            }
            (target, senders)
        });

        group.throughput(Throughput::Elements(1024));
        group.bench_function("actor_ref_fanin_4to1_1024", |b| {
            b.iter(|| {
                driver_local.block_on(&driver_rt, async {
                    let mut waits = Vec::with_capacity(4);
                    for s in &senders {
                        let (tx, rx) = ReplyTo::channel();
                        s.try_tell(FanInCmd {
                            count: 256,
                            done: tx,
                        })
                        .unwrap();
                        waits.push(rx);
                    }
                    for rx in waits {
                        rx.await.unwrap();
                    }
                    let v = target.ask(SharedMsg::Read).await.unwrap();
                    black_box(v);
                });
            });
        });

        for s in senders {
            let _ = s.stop();
        }
        let _ = target.stop();
    }

    // 4-6. DirectShardTransport unlimited ShardRegion (warm tell 64, warm ask, resolved entity_ref ask)
    {
        let (region, cached_ref) = driver_local.block_on(&driver_rt, async {
            let cfg = EntityConfig {
                mailbox: MailboxConfig::bounded(256).with_batch_size(64),
                ..EntityConfig::default()
            };
            let region = sharded
                .start_region(cfg, |_id: &u64| SharedCounterActor { sum: 0 })
                .await
                .unwrap();
            for id in 0..256u64 {
                region.tell(id, SharedMsg::Add(1)).await.unwrap();
            }
            let cached_ref = region.entity_ref(42).await.unwrap();
            let _ = cached_ref.ask(SharedMsg::Read).await.unwrap();
            (region, cached_ref)
        });

        let mut cursor = 0u64;
        group.throughput(Throughput::Elements(64));
        group.bench_function("direct_shard_region_warm_tell_64", |b| {
            b.iter(|| {
                driver_local.block_on(&driver_rt, async {
                    for _ in 0..64 {
                        let id = cursor % 256;
                        cursor = cursor.wrapping_add(1);
                        region.tell(id, SharedMsg::Add(1)).await.unwrap();
                    }
                });
            });
        });

        group.throughput(Throughput::Elements(1));
        group.bench_function("direct_shard_region_warm_ask", |b| {
            b.iter(|| {
                driver_local.block_on(&driver_rt, async {
                    let v = region.ask(42, SharedMsg::Read).await.unwrap();
                    black_box(v);
                });
            });
        });

        group.throughput(Throughput::Elements(1));
        group.bench_function("direct_shard_region_entity_ref_ask", |b| {
            b.iter(|| {
                driver_local.block_on(&driver_rt, async {
                    let v = cached_ref.ask(SharedMsg::Read).await.unwrap();
                    black_box(v);
                });
            });
        });

        driver_local.block_on(&driver_rt, region.shutdown());
    }

    // 7. DirectShardTransport bounded LRU warm tell 64
    {
        let region = driver_local.block_on(&driver_rt, async {
            let cfg = EntityConfig {
                mailbox: MailboxConfig::bounded(256).with_batch_size(64),
                max_entities: Some(1024),
                ..EntityConfig::default()
            };
            let region = sharded
                .start_region(cfg, |_id: &u64| SharedCounterActor { sum: 0 })
                .await
                .unwrap();
            for id in 0..256u64 {
                region.tell(id, SharedMsg::Add(1)).await.unwrap();
            }
            region
        });

        let mut cursor = 0u64;
        group.throughput(Throughput::Elements(64));
        group.bench_function("direct_shard_region_warm_tell_bounded_lru_64", |b| {
            b.iter(|| {
                driver_local.block_on(&driver_rt, async {
                    for _ in 0..64 {
                        let id = cursor % 256;
                        cursor = cursor.wrapping_add(1);
                        region.tell(id, SharedMsg::Add(1)).await.unwrap();
                    }
                });
            });
        });

        driver_local.block_on(&driver_rt, region.shutdown());
    }

    // 8. DirectShardTransport cold activation of 100 entities across 4 shards
    {
        let region = driver_local.block_on(&driver_rt, async {
            let cfg = EntityConfig {
                mailbox: MailboxConfig::bounded(64).with_batch_size(32),
                ..EntityConfig::default()
            };
            sharded
                .start_region(cfg, |_id: &u64| SharedCounterActor { sum: 0 })
                .await
                .unwrap()
        });

        group.sample_size(25);
        group.measurement_time(Duration::from_secs(3));
        group.throughput(Throughput::Elements(100));
        group.bench_function("direct_shard_region_cold_activate_100", |b| {
            b.iter_batched(
                || {
                    driver_local.block_on(&driver_rt, async {
                        for id in 0..100u64 {
                            let _ = region.passivate(id);
                        }
                        while region.total_entity_count().await > 0 {
                            tokio::task::yield_now().await;
                        }
                    });
                },
                |()| {
                    driver_local.block_on(&driver_rt, async {
                        for id in 0..100u64 {
                            region.tell(id, SharedMsg::Add(1)).await.unwrap();
                        }
                    });
                },
                BatchSize::PerIteration,
            );
        });

        driver_local.block_on(&driver_rt, region.shutdown());
    }

    driver_local.block_on(&driver_rt, sharded.shutdown());
    group.finish();
}

// ============================================================================
// Group 3: Demand-driven streaming pipelines
// ============================================================================

fn bench_streaming(c: &mut Criterion) {
    let mut group = c.benchmark_group("streaming");
    group.sample_size(30);
    group.measurement_time(Duration::from_secs(3));

    const ITEMS: u64 = 10_000;
    let stage_cfg = StageConfig::default().with_demand(64, 32);
    let batch_cfg = BatchConfig::default()
        .with_demand(64, 32)
        .with_max_batch_size(64);

    // 1. Local 2-stage pipeline (10k items)
    {
        let (rt, local) = new_tokio_local_rt();
        let sys = local.block_on(&rt, async { LocalActorSystem::new() });

        group.throughput(Throughput::Elements(ITEMS));
        group.bench_function("local_pipeline_2_stage_10k", |b| {
            b.iter(|| {
                local.block_on(&rt, async {
                    let mut handle = sys.spawn_pipeline_2(
                        RangeProducer {
                            next: 0,
                            limit: ITEMS,
                        },
                        CountingSink { total: 0 },
                        NoopAcknowledger,
                        stage_cfg,
                        batch_cfg,
                    );
                    let metrics = handle.wait_complete().await.unwrap().unwrap();
                    black_box(metrics.items_out);
                });
            });
        });

        local.block_on(&rt, sys.shutdown());
    }

    // 2. Local 3-stage pipeline (10k items)
    {
        let (rt, local) = new_tokio_local_rt();
        let sys = local.block_on(&rt, async { LocalActorSystem::new() });

        group.throughput(Throughput::Elements(ITEMS));
        group.bench_function("local_pipeline_3_stage_10k", |b| {
            b.iter(|| {
                local.block_on(&rt, async {
                    let mut handle = sys.spawn_pipeline_3(
                        RangeProducer {
                            next: 0,
                            limit: ITEMS,
                        },
                        DoubleProcessor,
                        CountingSink { total: 0 },
                        NoopAcknowledger,
                        stage_cfg,
                        stage_cfg,
                        batch_cfg,
                    );
                    let metrics = handle.wait_complete().await.unwrap().unwrap();
                    black_box(metrics.items_out);
                });
            });
        });

        local.block_on(&rt, sys.shutdown());
    }

    // 3. Cross-shard 3-stage pipeline (Shard 0 -> Shard 1 -> Shard 2, 10k items)
    {
        let (driver_rt, driver_local) = new_tokio_local_rt();
        let sharded = ShardedSystem::builder(3)
            .name("bench-tokio-stream")
            .start()
            .expect("start 3-shard tokio stream system");

        group.throughput(Throughput::Elements(ITEMS));
        group.bench_function("cross_shard_pipeline_3_stage_10k", |b| {
            b.iter(|| {
                driver_local.block_on(&driver_rt, async {
                    let mut handle = sharded
                        .spawn_pipeline_3(
                            ShardId(0),
                            ShardId(1),
                            ShardId(2),
                            |_sys| RangeProducer {
                                next: 0,
                                limit: ITEMS,
                            },
                            |_sys| DoubleProcessor,
                            |_sys| (CountingSink { total: 0 }, NoopAcknowledger),
                            stage_cfg,
                            stage_cfg,
                            batch_cfg,
                        )
                        .await
                        .unwrap();
                    let metrics = handle.wait_complete().await.unwrap().unwrap();
                    black_box(metrics.items_out);
                });
            });
        });

        driver_local.block_on(&driver_rt, sharded.shutdown());
    }

    group.finish();
}

// ============================================================================
// Group 4: Per-shard group-commit WAL persistence
// ============================================================================

fn bench_wal_persistence(c: &mut Criterion) {
    let mut group = c.benchmark_group("wal_persistence");
    group.sample_size(30);
    group.measurement_time(Duration::from_secs(3));

    // 1. Single entity 64B append, SyncPolicy::None
    {
        let (rt, local) = new_tokio_local_rt();
        let dir = TempWalDir::new("single_nosync");
        let wal = local.block_on(&rt, async {
            TokioWal::open(
                &dir.path,
                WalConfig::default()
                    .with_sync_policy(SyncPolicy::None)
                    .with_sync_dir_on_rotate(false),
            )
            .await
            .unwrap()
        });
        let pid = PersistenceId::of("acct", 1);
        let mut seq = 0u64;

        group.throughput(Throughput::Elements(1));
        group.bench_function("wal_append_single_64b_nosync", |b| {
            b.iter(|| {
                local.block_on(&rt, async {
                    seq = wal
                        .append_raw(&pid, seq, vec![vec![0xABu8; 64]])
                        .await
                        .unwrap();
                    black_box(seq);
                });
            });
        });

        local.block_on(&rt, async {
            let _ = wal.close().await;
        });
    }

    // 2. Single entity 64B append, SyncPolicy::EveryBatch
    {
        let (rt, local) = new_tokio_local_rt();
        let dir = TempWalDir::new("single_sync");
        let wal = local.block_on(&rt, async {
            TokioWal::open(
                &dir.path,
                WalConfig::default()
                    .with_sync_policy(SyncPolicy::EveryBatch)
                    .with_sync_dir_on_rotate(false),
            )
            .await
            .unwrap()
        });
        let pid = PersistenceId::of("acct", 1);
        let mut seq = 0u64;

        group.throughput(Throughput::Elements(1));
        group.bench_function("wal_append_single_64b_every_batch", |b| {
            b.iter(|| {
                local.block_on(&rt, async {
                    seq = wal
                        .append_raw(&pid, seq, vec![vec![0xABu8; 64]])
                        .await
                        .unwrap();
                    black_box(seq);
                });
            });
        });

        local.block_on(&rt, async {
            let _ = wal.close().await;
        });
    }

    // 3. 32 concurrent entities x 64B group-commit, SyncPolicy::None
    {
        let (rt, local) = new_tokio_local_rt();
        let dir = TempWalDir::new("gc32_nosync");
        let wal = local.block_on(&rt, async {
            TokioWal::open(
                &dir.path,
                WalConfig::default()
                    .with_sync_policy(SyncPolicy::None)
                    .with_sync_dir_on_rotate(false)
                    .with_max_batch_ops(64),
            )
            .await
            .unwrap()
        });
        let pids: Vec<PersistenceId> = (0..32u64).map(|i| PersistenceId::of("acct", i)).collect();
        let mut seqs = vec![0u64; 32];

        group.throughput(Throughput::Elements(32));
        group.bench_function("wal_group_commit_32_entities_64b_nosync", |b| {
            b.iter(|| {
                local.block_on(&rt, async {
                    let futs: Vec<_> = pids
                        .iter()
                        .zip(seqs.iter())
                        .map(|(pid, &seq)| wal.append_raw(pid, seq, vec![vec![0xCDu8; 64]]))
                        .collect();
                    let res = join_all_local(futs).await;
                    for (slot, r) in seqs.iter_mut().zip(res) {
                        *slot = r.unwrap();
                    }
                    black_box(seqs[0]);
                });
            });
        });

        local.block_on(&rt, async {
            let _ = wal.close().await;
        });
    }

    // 4. 32 concurrent entities x 64B group-commit, SyncPolicy::EveryBatch
    {
        let (rt, local) = new_tokio_local_rt();
        let dir = TempWalDir::new("gc32_sync");
        let wal = local.block_on(&rt, async {
            TokioWal::open(
                &dir.path,
                WalConfig::default()
                    .with_sync_policy(SyncPolicy::EveryBatch)
                    .with_sync_dir_on_rotate(false)
                    .with_max_batch_ops(64),
            )
            .await
            .unwrap()
        });
        let pids: Vec<PersistenceId> = (0..32u64).map(|i| PersistenceId::of("acct", i)).collect();
        let mut seqs = vec![0u64; 32];

        group.throughput(Throughput::Elements(32));
        group.bench_function("wal_group_commit_32_entities_64b_every_batch", |b| {
            b.iter(|| {
                local.block_on(&rt, async {
                    let futs: Vec<_> = pids
                        .iter()
                        .zip(seqs.iter())
                        .map(|(pid, &seq)| wal.append_raw(pid, seq, vec![vec![0xCDu8; 64]]))
                        .collect();
                    let res = join_all_local(futs).await;
                    for (slot, r) in seqs.iter_mut().zip(res) {
                        *slot = r.unwrap();
                    }
                    black_box(seqs[0]);
                });
            });
        });

        local.block_on(&rt, async {
            let _ = wal.close().await;
        });
    }

    // 5. 64 concurrent entities x 1 KiB group-commit, SyncPolicy::None
    {
        let (rt, local) = new_tokio_local_rt();
        let dir = TempWalDir::new("gc64_1k_nosync");
        let wal = local.block_on(&rt, async {
            TokioWal::open(
                &dir.path,
                WalConfig::default()
                    .with_sync_policy(SyncPolicy::None)
                    .with_sync_dir_on_rotate(false)
                    .with_max_batch_ops(128),
            )
            .await
            .unwrap()
        });
        let pids: Vec<PersistenceId> = (0..64u64).map(|i| PersistenceId::of("acct", i)).collect();
        let mut seqs = vec![0u64; 64];

        group.throughput(Throughput::Bytes(64 * 1024));
        group.bench_function("wal_group_commit_64_entities_1k_nosync", |b| {
            b.iter(|| {
                local.block_on(&rt, async {
                    let futs: Vec<_> = pids
                        .iter()
                        .zip(seqs.iter())
                        .map(|(pid, &seq)| wal.append_raw(pid, seq, vec![vec![0xEFu8; 1024]]))
                        .collect();
                    let res = join_all_local(futs).await;
                    for (slot, r) in seqs.iter_mut().zip(res) {
                        *slot = r.unwrap();
                    }
                    black_box(seqs[0]);
                });
            });
        });

        local.block_on(&rt, async {
            let _ = wal.close().await;
        });
    }

    // 6. WAL cold recovery scan of 1,000 frames (128B each)
    {
        let (rt, local) = new_tokio_local_rt();
        let dir = TempWalDir::new("recovery_1000");
        local.block_on(&rt, async {
            let wal = TokioWal::open(
                &dir.path,
                WalConfig::default()
                    .with_sync_policy(SyncPolicy::None)
                    .with_sync_dir_on_rotate(false),
            )
            .await
            .unwrap();
            let pids: Vec<PersistenceId> = (0..25u64).map(|i| PersistenceId::of("rec", i)).collect();
            for round in 0..40u64 {
                let futs: Vec<_> = pids
                    .iter()
                    .map(|pid| wal.append_raw(pid, round, vec![vec![0x42u8; 128]]))
                    .collect();
                for r in join_all_local(futs).await {
                    r.unwrap();
                }
            }
            wal.close().await.unwrap();
        });

        group.throughput(Throughput::Elements(1000));
        group.bench_function("wal_recovery_scan_1000_frames", |b| {
            b.iter(|| {
                local.block_on(&rt, async {
                    let wal = TokioWal::open(
                        &dir.path,
                        WalConfig::default()
                            .with_sync_policy(SyncPolicy::None)
                            .with_sync_dir_on_rotate(false),
                    )
                    .await
                    .unwrap();
                    let recovered = wal.recovery_stats().frames_recovered;
                    debug_assert_eq!(recovered, 1000);
                    black_box(recovered);
                    wal.close().await.unwrap();
                });
            });
        });
    }

    group.finish();
}

criterion_group!(
    benches,
    bench_local_actors,
    bench_cross_shard,
    bench_streaming,
    bench_wal_persistence
);
criterion_main!(benches);
