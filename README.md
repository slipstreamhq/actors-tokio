# actors-tokio

Strongly-typed, thread-per-core (`!Send` friendly) actor framework for Tokio `LocalSet` and `LocalRuntime`, powered by [actor-core](https://github.com/slipstreamhq/actor-core).

`actors-tokio` brings the same formally-verified actor engine used by [glommio-actors](https://github.com/glommio/glommio-actors) onto Tokio across Linux, macOS, and Windows with `#![forbid(unsafe_code)]`.

## What It Provides

- **Single-shard (`LocalActorSystem`) on `tokio::task::LocalSet`:** Run `!Send` actors with zero-atomic `LocalMailbox` handles, `ShardServices` (e.g. a shard-local `pg-client-tokio::Pool`), OTP supervision trees (`OneForOne`, `OneForAll`, `RestForOne`, dynamic children), `gen_statem` FSMs, event-sourced `PersistentActor`s, `DurableStateActor`s, closure actors (`FnActor`, `AsyncFnActor`), and deadline-bounded `TaskGate` shutdown.
- **Multi-shard (`ShardedSystem`) thread-per-core pool:** Dedicated OS threads each running a `tokio::runtime::Builder::new_current_thread()` + `LocalSet`, connected via `actor-core`'s Loom-verified `SharedMailbox` (`ActorRef<M>` / `Recipient<M>`) with true per-actor bounded backpressure.
- **Per-entity sharding (`ShardRegion<Id, M>`):** Deterministic key partitioning, lazy entity activation, race-free idle and bounded-LRU passivation, and direct `entity_ref` resolution without shard head-of-line blocking.
- **Cross-platform per-shard WAL & persistence:** Group-commit `TokioWal` (segment rotation, CRC32C torn-tail crash recovery, tagged event queries, obsolete-segment pruning), atomic `TokioSnapshotStore`, `TokioOffsetStore`, `TokioReminderStore`, and `ShardedSystemBuilder::with_local_wal` with `spawn_persistent` and `start_persistent_region`.
- **Discovery, PubSub, pools, and state handover:** Cross-shard `Receptionist`, `GroupRouter` (`RoundRobin`, `Broadcast`, `ConsistentHash`), `EventBus`, dynamically resizable `PoolRouter`, zero-atomic `PersistentTerm` / `LocalTermReader`, `SharedHeirSlot`, `BlockingFnActor` / `pipe_blocking` (over `tokio::task::spawn_blocking`), and `TestProbe<M>`.
- **Opt-in multi-node clustering (`cluster` & `tls` features):** Masterless peer-to-peer Tokio TCP (and optional TLS 1.3 / mTLS via `rustls` + `tokio-rustls`) `ClusterNode` with reactor-affine Shard 0 to Shard K stream handoff, `ClusteredShardRegion`, SWIM gossip + Phi-accrual failure detection + quarantine + `DnsSeedDiscovery`, symmetric Raft topology + `BootstrapConfig` dynamic cluster formation + `SbrPolicy::QuorumKeepMajority`, Raft lease-fenced `ClusterSingleton`, peer-to-peer `LocalWalTabletTransfer`, AP Delta-State CRDTs (`GCounter`, `PNCounter`, `LWWRegister`, `ORSet`, `LWWMap`), direct remote actors with remote watch/link, cluster `Receptionist` / `ClusterGroupRouter`, and cluster `EventBus`.
- **Opt-in pull-backpressured streaming (`stream` feature):** `LocalActorSystem` and `ShardedSystem` pipelines (`Producer -> Processor / MapAsync / EventTimeWindow -> BatchSink`), fused `StreamSource` DSL (`TokioSourceExt`), `SharedSourceQueue`, and `SharedKillSwitch`.
- **Opt-in Axum / Hyper HTTP ingress (`http` feature):** `ActorTraceLayer` and `ExtractedTrace` for W3C `traceparent` propagation across work-stealing Tokio workers into local and clustered actors, `observability_router` and `ActorRouterExt` exposing `/healthz`, Raft/drain-aware `/readyz`, Prometheus `/metrics` with drop-safe `IngressMetricsLayer`, and plain-text/JSON `/observer`, JSON route helpers (`actor_ask_json`, `actor_tell_json`, `region_get_json`, `region_post_json`), canonical `ActorHttpError` status mappings, and `ActorHttpServer` graceful shutdown.

## Quick Example

```rust
use std::{convert::Infallible, time::Duration};
use actors_tokio::prelude::*;

enum WalletMsg {
    Credit { amount: i64, reply: ReplyTo<i64> },
    GetBalance { reply: ReplyTo<i64> },
}

struct WalletActor {
    balance: i64,
}

impl Actor for WalletActor {
    type Msg = WalletMsg;
    type Error = Infallible;

    async fn handle(
        &mut self,
        msg: WalletMsg,
        _ctx: &mut ActorContext<Self>,
    ) -> Result<(), Infallible> {
        match msg {
            WalletMsg::Credit { amount, reply } => {
                self.balance += amount;
                let _ = reply.send(self.balance);
            }
            WalletMsg::GetBalance { reply } => {
                let _ = reply.send(self.balance);
            }
        }
        Ok(())
    }
}

#[tokio::main]
async fn main() {
    let system = ShardedSystem::builder(4)
        .name("wallet-shard")
        .start()
        .unwrap();

    let wallets = system
        .start_region(
            EntityConfig::default()
                .with_mailbox(MailboxConfig::bounded(64))
                .with_idle_passivation(Some(Duration::from_secs(60))),
            |_user_id: &u64| WalletActor { balance: 0 },
        )
        .await
        .unwrap();

    let balance = wallets
        .ask(42u64, |reply| WalletMsg::Credit { amount: 100, reply })
        .await
        .unwrap();
    assert_eq!(balance, 100);

    system.shutdown().await;
}
```

## Features

- `cluster`: multi-node Tokio TCP clustering (`ClusterNode`, `ClusteredShardRegion`, SWIM + Phi-accrual, symmetric Raft + `BootstrapConfig`, `ClusterSingleton`, `LocalWalTabletTransfer`, AP CRDTs, direct remote actors, cluster `Receptionist` and `EventBus`).
- `http`: thin Axum / Hyper HTTP ingress and observability composable into any `Router<S>` before or after `.with_state(...)` (`ActorTraceLayer`, `ExtractedTrace`, `observability_router`, standalone `healthz_route`/`readyz_route`/`metrics_route`/`observer_route`, `ActorObservabilityConfig::{check_readiness, render_actor_metrics, render_prometheus}`, `ActorRouterExt`, `ActorHttpError`, `ActorHttpServer`).
- `tls`: enables `cluster` plus TLS 1.3 / mTLS peer transport over `rustls` and `tokio-rustls` (`TlsTransportConfig`, `TokioTlsStream`, ALPN, slowloris `handshake_timeout`, and Shard 0 to Shard K handoff).
- `macros`: enables `#[actor_protocol]` to generate message enums, `Actor` dispatch, typed handle/region client traits, and optional `RemoteCodec` implementations.
- `stream`: pull-backpressured streaming stages, fused DSL, event-time windows, `SharedSourceQueue`, `SharedKillSwitch`.
- `postcard`: `#![no_std]` `PostcardCodec`.
- `serde-json`: `JsonCodec`.
- `tracing`: structured `tracing` diagnostics for dead letters and lifecycle events.

## Verification

```bash
cargo test --all-features
RUSTFLAGS="--cfg loom" cargo test --all-features --lib --test loom_production --release
cargo clippy --all-targets --all-features -- -D warnings
RUSTDOCFLAGS="-D warnings" cargo doc --all-features --no-deps
```

## License

Dual-licensed under [Apache-2.0](LICENSE-APACHE) or [MIT](LICENSE-MIT).
