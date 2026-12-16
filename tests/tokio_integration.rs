//! End-to-end integration tests for `actors-tokio` covering single-shard
//! `LocalSet` actors, paused Tokio virtual time, OTP supervision, FSMs,
//! persistence, durable state, blocking offload, multi-shard `ShardedSystem`,
//! sharding/passivation, discovery, pubsub, worker pools, persistent terms,
//! tracing propagation, observer inspection, and streaming pipelines.

#![forbid(unsafe_code)]

use std::{
    cell::Cell,
    convert::Infallible,
    rc::Rc,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use actors_tokio::prelude::*;

// ============================================================================
// 1. Single-shard LocalSet: !Send actors, ShardServices, timers, Fn/AsyncFn,
//    PanicPolicy::Isolate, and TaskGate graceful + timeout shutdown
// ============================================================================

#[derive(Clone)]
struct LocalCounterService {
    hits: Rc<Cell<u64>>,
}

enum LocalMsg {
    IncLocal(LocalReplyTo<u64>),
    SchedulePulse(Duration, LocalReplyTo<u64>),
    PulseFired,
    PipeAsync(u64, LocalReplyTo<u64>),
    PipeDone(u64),
    PanicNow,
}

struct LocalWorker {
    count: Rc<Cell<u64>>,
    pending_pulse: Option<LocalReplyTo<u64>>,
    pending_pipe: Option<LocalReplyTo<u64>>,
}

impl Actor for LocalWorker {
    type Msg = LocalMsg;
    type Error = Infallible;

    async fn handle(
        &mut self,
        msg: LocalMsg,
        ctx: &mut ActorContext<Self>,
    ) -> Result<(), Infallible> {
        match msg {
            LocalMsg::IncLocal(reply) => {
                let svc = ctx
                    .service::<LocalCounterService>()
                    .expect("shard service registered");
                let svc_hits = svc.hits.get() + 1;
                svc.hits.set(svc_hits);
                let next = self.count.get() + 1;
                self.count.set(next);
                let _ = reply.send(next * 100 + svc_hits);
            }
            LocalMsg::SchedulePulse(delay, reply) => {
                self.pending_pulse = Some(reply);
                let _ = ctx.schedule_once_keyed("pulse", delay, LocalMsg::PulseFired);
            }
            LocalMsg::PulseFired => {
                let next = self.count.get() + 10;
                self.count.set(next);
                if let Some(reply) = self.pending_pulse.take() {
                    let _ = reply.send(next);
                }
            }
            LocalMsg::PipeAsync(val, reply) => {
                self.pending_pipe = Some(reply);
                let _ = ctx.pipe_to_self(
                    async move {
                        tokio::task::yield_now().await;
                        val * 3
                    },
                    LocalMsg::PipeDone,
                );
            }
            LocalMsg::PipeDone(computed) => {
                if let Some(reply) = self.pending_pipe.take() {
                    let _ = reply.send(computed);
                }
            }
            LocalMsg::PanicNow => panic!("intentional local worker panic"),
        }
        Ok(())
    }
}

#[tokio::test]
async fn local_set_not_send_actor_services_timers_pipe_and_panic_isolation() {
    let local = tokio::task::LocalSet::new();
    local
        .run_until(async {
            let sys = LocalActorSystem::new();
            let svc = LocalCounterService {
                hits: Rc::new(Cell::new(0)),
            };
            sys.provide_service(svc.clone());

            let shared_count = Rc::new(Cell::new(0u64));
            let count_clone = Rc::clone(&shared_count);
            let worker = sys.spawn_local_with(
                ActorConfig::default()
                    .with_panic_policy(PanicPolicy::Isolate)
                    .with_supervision(SupervisionStrategy::Restart(RestartPolicy::new(
                        3,
                        Duration::from_secs(10),
                    ))),
                move || LocalWorker {
                    count: Rc::clone(&count_clone),
                    pending_pulse: None,
                    pending_pipe: None,
                },
            );

            assert_eq!(worker.ask(LocalMsg::IncLocal).await.unwrap(), 101);
            assert_eq!(
                worker
                    .ask(|r| LocalMsg::SchedulePulse(Duration::from_millis(15), r))
                    .await
                    .unwrap(),
                11
            );
            assert_eq!(worker.ask(|r| LocalMsg::PipeAsync(7, r)).await.unwrap(), 21);

            // Trigger panic: isolated & restarted preserving mailbox!
            worker.tell(LocalMsg::PanicNow).await.unwrap();
            assert_eq!(worker.ask(LocalMsg::IncLocal).await.unwrap(), 1202);
            assert_eq!(svc.hits.get(), 2);

            // FnActor & AsyncFnActor
            let fn_ref = sys.spawn_fn(|(x, reply): (u32, ReplyTo<u32>), _ctx| {
                let _ = reply.send(x + 1);
                Ok::<(), Infallible>(())
            });
            assert_eq!(fn_ref.ask(|r| (41, r)).await.unwrap(), 42);

            let async_fn_ref = sys.spawn_async_fn(|(x, reply): (u32, ReplyTo<u32>)| async move {
                tokio::task::yield_now().await;
                let _ = reply.send(x * 2);
                Ok::<(), Infallible>(())
            });
            assert_eq!(async_fn_ref.ask(|r| (21, r)).await.unwrap(), 42);

            sys.shutdown().await;
            assert_eq!(sys.metrics().active_actors, 0);
        })
        .await;
}

#[tokio::test(start_paused = true)]
async fn paused_virtual_time_drives_actor_timers_and_ask_timeout() {
    let local = tokio::task::LocalSet::new();
    local
        .run_until(async {
            let sys = LocalActorSystem::new();
            let slow_actor = sys.spawn_fn(|(delay, reply): (Duration, ReplyTo<u64>), ctx| {
                if delay.is_zero() {
                    let _ = reply.send(99);
                } else {
                    let _ = ctx.schedule_once(delay, (Duration::ZERO, reply));
                }
                Ok::<(), Infallible>(())
            });

            // 1-hour timer completes instantly under paused Tokio time!
            let ask_fut = slow_actor.ask(|r| (Duration::from_secs(3600), r));
            tokio::pin!(ask_fut);

            tokio::time::advance(Duration::from_secs(1800)).await;
            tokio::task::yield_now().await;
            tokio::time::advance(Duration::from_secs(1801)).await;
            assert_eq!(ask_fut.await.unwrap(), 99);

            // ask_timeout expires deterministically under paused time
            let rt = TokioLocalRuntime::new();
            let timeout_res = slow_actor
                .ask_timeout(&rt, Duration::from_secs(10), |r| {
                    (Duration::from_secs(60), r)
                })
                .await;
            assert_eq!(
                timeout_res,
                Err(AskError::TimedOut(Duration::from_secs(10)))
            );

            sys.shutdown().await;
        })
        .await;
}

struct StuckActor;

impl Actor for StuckActor {
    type Msg = ();
    type Error = Infallible;

    async fn handle(&mut self, _msg: (), _ctx: &mut ActorContext<Self>) -> Result<(), Infallible> {
        tokio::time::sleep(Duration::from_secs(30)).await;
        Ok(())
    }
}

#[tokio::test]
async fn shutdown_timeout_escalates_to_kill_and_closes_gate() {
    let local = tokio::task::LocalSet::new();
    local
        .run_until(async {
            let sys = LocalActorSystem::new();
            let stuck = sys.spawn(|| StuckActor);
            stuck.tell(()).await.unwrap();
            tokio::task::yield_now().await;

            let start = tokio::time::Instant::now();
            sys.shutdown_timeout(Duration::from_millis(30)).await;
            assert!(start.elapsed() < Duration::from_secs(2));
            assert_eq!(sys.metrics().active_actors, 0);
        })
        .await;
}

// ============================================================================
// 2. OTP Supervision Trees, SharedHeirSlot, Links (trap_exit), and Watch
// ============================================================================

enum HeirMsg {
    Add(u64, ReplyTo<u64>),
    Crash,
}

struct HeirWorker {
    slot: SharedHeirSlot<u64>,
    state: Option<SharedHeirGuard<u64>>,
}

impl Actor for HeirWorker {
    type Msg = HeirMsg;
    type Error = Infallible;

    async fn on_start(&mut self, _ctx: &mut ActorContext<Self>) -> Result<(), Infallible> {
        self.state = Some(self.slot.try_claim_or_init(|| 0).expect("claim heir slot"));
        Ok(())
    }

    async fn handle(
        &mut self,
        msg: HeirMsg,
        _ctx: &mut ActorContext<Self>,
    ) -> Result<(), Infallible> {
        match msg {
            HeirMsg::Add(delta, reply) => {
                let g = self.state.as_mut().expect("checked out");
                **g += delta;
                let _ = reply.send(**g);
            }
            HeirMsg::Crash => panic!("crash with heir state checked out"),
        }
        Ok(())
    }
}

#[tokio::test]
async fn otp_supervision_shared_children_heir_handover_and_dynamic_children() {
    let local = tokio::task::LocalSet::new();
    local
        .run_until(async {
            let sys = LocalActorSystem::new();
            let slot = SharedHeirSlot::with_value(10u64);
            let slot_clone = slot.clone();

            let mut sup = sys.supervisor_builder(SupervisorConfig::new(
                TreeStrategy::RestForOne,
                RestartPolicy::new(5, Duration::from_secs(10)),
            ));
            let child_a = sup.child_shared(
                "heir-worker",
                ChildRestart::Permanent,
                ActorConfig::default().with_panic_policy(PanicPolicy::Isolate),
                move || HeirWorker {
                    slot: slot_clone.clone(),
                    state: None,
                },
            );
            let restarts_b = Arc::new(AtomicUsize::new(0));
            let restarts_b_clone = Arc::clone(&restarts_b);
            let child_b = sup.child_shared(
                "downstream",
                ChildRestart::Permanent,
                ActorConfig::default(),
                move || {
                    let starts = restarts_b_clone.fetch_add(1, Ordering::SeqCst) + 1;
                    FnActor::new(move |reply: ReplyTo<usize>, _ctx| {
                        let _ = reply.send(starts);
                        Ok::<(), Infallible>(())
                    })
                },
            );
            let sup_addr = sys.spawn_supervisor(sup, PanicPolicy::Isolate);
            let sup_handle = sys.supervisor_handle(sup_addr);

            assert_eq!(child_a.ask(|r| HeirMsg::Add(5, r)).await.unwrap(), 15);
            assert_eq!(child_b.ask(|r| r).await.unwrap(), 1);
            child_a.tell(HeirMsg::Crash).await.unwrap();
            // Heir state survives panic and RestForOne restarts child_a and child_b
            assert_eq!(child_a.ask(|r| HeirMsg::Add(7, r)).await.unwrap(), 22);
            assert_eq!(child_b.ask(|r| r).await.unwrap(), 2);

            // Dynamic child via TokioSupervisorHandleExt
            let dyn_ref = sup_handle
                .start_child_shared(
                    "dyn-child",
                    ChildRestart::Transient,
                    ActorConfig::default(),
                    || {
                        FnActor::new(|(n, reply): (u32, ReplyTo<u32>), _ctx| {
                            let _ = reply.send(n * 10);
                            Ok::<(), Infallible>(())
                        })
                    },
                )
                .await
                .unwrap();
            assert_eq!(dyn_ref.ask(|r| (4, r)).await.unwrap(), 40);
            assert_eq!(sup_handle.list_children().await.unwrap().len(), 3);

            sup_handle.remove_child("dyn-child").await.unwrap();
            assert_eq!(sup_handle.list_children().await.unwrap().len(), 2);

            sys.shutdown().await;
        })
        .await;
}

// ============================================================================
// 3. FSM (gen_statem), PersistentActor, and DurableStateActor
// ============================================================================

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum LockState {
    Locked,
    Unlocked,
}

enum LockMsg {
    Unlock(u32, ReplyTo<bool>),
    ReadSecret(ReplyTo<String>),
}

struct LockFsm;

impl StateMachineActor for LockFsm {
    type State = LockState;
    type Data = String;
    type Msg = LockMsg;
    type Error = Infallible;

    fn initial(&mut self) -> (LockState, String) {
        (LockState::Locked, String::from("top-secret"))
    }

    fn handle(
        &mut self,
        state: &LockState,
        data: &mut String,
        msg: LockMsg,
        _ctx: &mut FsmContext<'_, Self>,
    ) -> FsmEffect<Self> {
        match (state, msg) {
            (LockState::Locked, LockMsg::Unlock(code, reply)) => {
                if code == 1234 {
                    let _ = reply.send(true);
                    FsmEffect::transition(LockState::Unlocked)
                } else {
                    let _ = reply.send(false);
                    FsmEffect::stay()
                }
            }
            (LockState::Locked, LockMsg::ReadSecret(reply)) => {
                FsmEffect::stash(LockMsg::ReadSecret(reply))
            }
            (LockState::Unlocked, LockMsg::ReadSecret(reply)) => {
                let _ = reply.send(data.clone());
                FsmEffect::stay()
            }
            (LockState::Unlocked, LockMsg::Unlock(_, reply)) => {
                let _ = reply.send(true);
                FsmEffect::stay()
            }
        }
    }
}

enum CounterCmd {
    Add(i64, ReplyTo<i64>),
    Get(ReplyTo<i64>),
}

#[derive(Clone, Debug)]
struct Added(i64);

struct EventSourcedCounter;

impl PersistentActor for EventSourcedCounter {
    type Command = CounterCmd;
    type Event = Added;
    type State = i64;
    type Error = Infallible;

    fn persistence_id(&self) -> PersistenceId {
        PersistenceId::new("counter-1")
    }

    fn initial_state(&self) -> i64 {
        0
    }

    fn apply_event(&self, state: &mut i64, event: &Added) {
        *state += event.0;
    }

    fn handle_command(
        &mut self,
        state: &i64,
        cmd: CounterCmd,
        _ctx: &mut PersistContext<'_, Self>,
    ) -> PersistEffect<Self> {
        match cmd {
            CounterCmd::Add(delta, reply) => {
                PersistEffect::persist(Added(delta)).then(move |updated| {
                    let _ = reply.send(*updated);
                })
            }
            CounterCmd::Get(reply) => {
                let _ = reply.send(*state);
                PersistEffect::none()
            }
        }
    }
}

enum ProfileMsg {
    SetName(String, ReplyTo<String>),
    GetName(ReplyTo<String>),
}

struct ProfileActor {
    id: u64,
}

impl DurableStateActor for ProfileActor {
    type Id = u64;
    type State = String;
    type Msg = ProfileMsg;
    type Error = Infallible;

    fn entity_id(&self) -> u64 {
        self.id
    }

    fn default_state(&self) -> String {
        String::from("anon")
    }

    fn handle(
        &mut self,
        state: &mut String,
        msg: ProfileMsg,
        _ctx: &mut StateContext<'_, Self>,
    ) -> StateEffect<Self> {
        match msg {
            ProfileMsg::SetName(name, reply) => {
                *state = name;
                StateEffect::save().then(move |saved: &String| {
                    let _ = reply.send(saved.clone());
                })
            }
            ProfileMsg::GetName(reply) => {
                let _ = reply.send(state.clone());
                StateEffect::none()
            }
        }
    }
}

#[tokio::test]
async fn fsm_persistent_and_durable_state_actors_work_on_local_set() {
    let local = tokio::task::LocalSet::new();
    local
        .run_until(async {
            let sys = LocalActorSystem::new();

            // 1. FSM with stashing + auto-unstash on transition
            let fsm = sys.spawn_fsm(ActorConfig::default(), FsmConfig::default(), || LockFsm);
            let secret_fut = fsm.ask(LockMsg::ReadSecret);
            assert!(!fsm.ask(|r| LockMsg::Unlock(9999, r)).await.unwrap());
            assert!(fsm.ask(|r| LockMsg::Unlock(1234, r)).await.unwrap());
            assert_eq!(secret_fut.await.unwrap(), "top-secret");

            // 2. PersistentActor event-sourcing recovery
            let journal = InMemoryJournal::<Added>::new();
            let snapshots = NoopSnapshotStore;
            let p1 = sys.spawn_persistent(
                ActorConfig::default(),
                PersistenceConfig::default(),
                journal.clone(),
                snapshots,
                || EventSourcedCounter,
            );
            assert_eq!(p1.ask(|r| CounterCmd::Add(10, r)).await.unwrap(), 10);
            assert_eq!(p1.ask(|r| CounterCmd::Add(5, r)).await.unwrap(), 15);
            let _ = p1.drain_and_stop();

            let p2 = sys.spawn_persistent(
                ActorConfig::default(),
                PersistenceConfig::default(),
                journal,
                NoopSnapshotStore,
                || EventSourcedCounter,
            );
            assert_eq!(p2.ask(CounterCmd::Get).await.unwrap(), 15);

            // 3. DurableStateActor recovery
            let store = InMemoryStateStore::<u64, String>::new();
            let d1 = sys.spawn_durable_state(
                ActorConfig::default(),
                DurableStateConfig::default(),
                store.clone(),
                || ProfileActor { id: 7 },
            );
            assert_eq!(
                d1.ask(|r| ProfileMsg::SetName("Ada".into(), r))
                    .await
                    .unwrap(),
                "Ada"
            );
            let _ = d1.drain_and_stop();

            let d2 = sys.spawn_durable_state(
                ActorConfig::default(),
                DurableStateConfig::default(),
                store,
                || ProfileActor { id: 7 },
            );
            assert_eq!(d2.ask(ProfileMsg::GetName).await.unwrap(), "Ada");

            sys.shutdown().await;
        })
        .await;
}

// ============================================================================
// 4. Blocking offload: run_blocking_catch, pipe_blocking_catch, BlockingFnActor
// ============================================================================

enum BlockingActorMsg {
    Compute(u64, ReplyTo<Result<u64, BlockingError>>),
    ComputeKeyed(String, u64, ReplyTo<u64>),
    ResultCatch(Result<u64, BlockingError>),
    ResultKeyed(u64),
}

struct BlockingCaller {
    catch_reply: Option<ReplyTo<Result<u64, BlockingError>>>,
    keyed_reply: Option<ReplyTo<u64>>,
}

impl Actor for BlockingCaller {
    type Msg = BlockingActorMsg;
    type Error = Infallible;

    async fn handle(
        &mut self,
        msg: BlockingActorMsg,
        ctx: &mut ActorContext<Self>,
    ) -> Result<(), Infallible> {
        match msg {
            BlockingActorMsg::Compute(x, reply) => {
                self.catch_reply = Some(reply);
                let _ = ctx.pipe_blocking_catch(
                    move || {
                        if x == 0 {
                            panic!("divide by zero on blocking pool");
                        }
                        100 / x
                    },
                    BlockingActorMsg::ResultCatch,
                );
            }
            BlockingActorMsg::ComputeKeyed(key, x, reply) => {
                self.keyed_reply = Some(reply);
                let _ = ctx.pipe_blocking_keyed(key, move || x + 5, BlockingActorMsg::ResultKeyed);
            }
            BlockingActorMsg::ResultCatch(res) => {
                if let Some(r) = self.catch_reply.take() {
                    let _ = r.send(res);
                }
            }
            BlockingActorMsg::ResultKeyed(val) => {
                if let Some(r) = self.keyed_reply.take() {
                    let _ = r.send(val);
                }
            }
        }
        Ok(())
    }
}

#[tokio::test]
async fn blocking_offload_catches_panics_and_runs_blocking_pool() {
    let ok = run_blocking_catch(|| 6 * 7).await;
    assert_eq!(ok, Ok(42));
    let err = run_blocking_catch(|| -> u64 { panic!("boom on pool") }).await;
    assert_eq!(err, Err(BlockingError::Panicked("boom on pool".into())));

    let local = tokio::task::LocalSet::new();
    local
        .run_until(async {
            let sys = LocalActorSystem::new();
            let caller = sys.spawn(|| BlockingCaller {
                catch_reply: None,
                keyed_reply: None,
            });

            assert_eq!(
                caller
                    .ask(|r| BlockingActorMsg::Compute(4, r))
                    .await
                    .unwrap(),
                Ok(25)
            );
            assert_eq!(
                caller
                    .ask(|r| BlockingActorMsg::Compute(0, r))
                    .await
                    .unwrap(),
                Err(BlockingError::Panicked(
                    "divide by zero on blocking pool".into()
                ))
            );
            assert_eq!(
                caller
                    .ask(|r| BlockingActorMsg::ComputeKeyed("k1".into(), 10, r))
                    .await
                    .unwrap(),
                15
            );

            // Keyed blocking panic cancels cleanly without leaking TaskGate or TimerHandle
            let panicking_keyed = sys.spawn_fn(|reply: ReplyTo<()>, ctx| {
                let _ = ctx.pipe_blocking_keyed(
                    "panic-key",
                    || -> ReplyTo<()> { panic!("intentional keyed blocking panic") },
                    |r| r,
                );
                let _ = reply.send(());
                Ok::<(), Infallible>(())
            });
            panicking_keyed.ask(|r| r).await.unwrap();
            tokio::time::sleep(Duration::from_millis(20)).await;

            sys.shutdown().await;
            assert_eq!(sys.metrics().active_actors, 0);
        })
        .await;
}

// ============================================================================
// 4b. Cross-shard watch, bidirectional link + trap_exit, priority mailbox,
//     and ShardedSystem::shutdown_blocking
// ============================================================================

struct LinkTrapObserver {
    got_exit: ReplyTo<ExitReason>,
}

enum TrapMsg {
    LinkTo(ActorRef<()>),
}

impl Actor for LinkTrapObserver {
    type Msg = TrapMsg;
    type Error = Infallible;

    async fn on_start(&mut self, ctx: &mut ActorContext<Self>) -> Result<(), Infallible> {
        ctx.set_trap_exit(true);
        Ok(())
    }

    async fn handle(
        &mut self,
        msg: TrapMsg,
        ctx: &mut ActorContext<Self>,
    ) -> Result<(), Infallible> {
        match msg {
            TrapMsg::LinkTo(peer) => {
                let _ = ctx.link(&peer);
            }
        }
        Ok(())
    }

    async fn on_signal(
        &mut self,
        signal: Signal,
        _ctx: &mut ActorContext<Self>,
    ) -> Result<(), Infallible> {
        if let Signal::Exit(ev) = signal {
            let dummy = ReplyTo::channel().0;
            let tx = std::mem::replace(&mut self.got_exit, dummy);
            let _ = tx.send(ev.reason);
        }
        Ok(())
    }
}

struct WatchObserver {
    got_down: ReplyTo<ExitReason>,
}

enum WatchMsg {
    WatchPeer(ActorRef<()>),
}

impl Actor for WatchObserver {
    type Msg = WatchMsg;
    type Error = Infallible;

    async fn handle(
        &mut self,
        msg: WatchMsg,
        ctx: &mut ActorContext<Self>,
    ) -> Result<(), Infallible> {
        match msg {
            WatchMsg::WatchPeer(peer) => {
                let _ = ctx.watch(&peer);
            }
        }
        Ok(())
    }

    async fn on_signal(
        &mut self,
        signal: Signal,
        _ctx: &mut ActorContext<Self>,
    ) -> Result<(), Infallible> {
        if let Signal::Down(ev) = signal {
            let dummy = ReplyTo::channel().0;
            let tx = std::mem::replace(&mut self.got_down, dummy);
            let _ = tx.send(ev.reason);
        }
        Ok(())
    }
}

#[tokio::test]
async fn cross_shard_watch_link_trap_exit_priority_mailbox_and_blocking_shutdown() {
    let sys = ShardedSystem::builder(2).start().unwrap();

    let (exit_tx, exit_rx) = ReplyTo::channel();
    let (down_tx, down_rx) = ReplyTo::channel();

    let peer = sys
        .exec_on_shard(ShardId(0), |local_sys| {
            local_sys.spawn_with(
                ActorConfig::default().with_panic_policy(PanicPolicy::Isolate),
                || {
                    FnActor::new(|(): (), _ctx| {
                        panic!("peer boom");
                        #[allow(unreachable_code)]
                        Ok::<(), Infallible>(())
                    })
                },
            )
        })
        .await
        .unwrap();

    let mut exit_tx_opt = Some(exit_tx);
    let linker = sys
        .exec_on_shard(ShardId(1), move |local_sys| {
            local_sys.spawn(move || LinkTrapObserver {
                got_exit: exit_tx_opt.take().expect("once"),
            })
        })
        .await
        .unwrap();

    let mut down_tx_opt = Some(down_tx);
    let watcher = sys
        .exec_on_shard(ShardId(1), move |local_sys| {
            local_sys.spawn(move || WatchObserver {
                got_down: down_tx_opt.take().expect("once"),
            })
        })
        .await
        .unwrap();

    linker.tell(TrapMsg::LinkTo(peer.clone())).await.unwrap();
    watcher
        .tell(WatchMsg::WatchPeer(peer.clone()))
        .await
        .unwrap();
    // Ensure Shard 1 processed both LinkTo and WatchPeer before crashing peer on Shard 0
    let _ = sys.inspect_actor(linker.id()).await.unwrap();
    let _ = sys.inspect_actor(watcher.id()).await.unwrap();

    peer.tell(()).await.unwrap();

    let exit_reason = exit_rx.await.unwrap();
    let down_reason = down_rx.await.unwrap();
    assert!(matches!(exit_reason, ExitReason::Panicked(_)));
    assert!(matches!(down_reason, ExitReason::Panicked(_)));

    // Priority mailbox ordering on Shard 0
    let order = sys
        .exec_async_on_shard(ShardId(0), |local_sys| async move {
            let received = Arc::new(std::sync::Mutex::new(Vec::<&'static str>::new()));
            let recv_clone = Arc::clone(&received);
            let gate_started = Arc::new(tokio::sync::Notify::new());
            let gate_release = Arc::new(tokio::sync::Notify::new());
            let gs = Arc::clone(&gate_started);
            let gr = Arc::clone(&gate_release);

            let prio_ref = local_sys.spawn_priority(
                ActorConfig::default().with_mailbox(MailboxConfig::bounded(16)),
                |msg: &(&'static str, Option<ReplyTo<()>>)| match msg.0 {
                    "high" => MessagePriority::High,
                    "low" => MessagePriority::Low,
                    _ => MessagePriority::Normal,
                },
                move || {
                    let recv = Arc::clone(&recv_clone);
                    let gs = Arc::clone(&gs);
                    let gr = Arc::clone(&gr);
                    AsyncFnActor::new(move |(tag, done): (&'static str, Option<ReplyTo<()>>)| {
                        let recv = Arc::clone(&recv);
                        let gs = Arc::clone(&gs);
                        let gr = Arc::clone(&gr);
                        async move {
                            if tag == "block" {
                                gs.notify_one();
                                gr.notified().await;
                            } else {
                                recv.lock().unwrap().push(tag);
                            }
                            if let Some(r) = done {
                                let _ = r.send(());
                            }
                            Ok::<(), Infallible>(())
                        }
                    })
                },
            );

            prio_ref.tell(("block", None)).await.unwrap();
            gate_started.notified().await;

            // Enqueue Low, Normal, High while actor is busy on "block"
            prio_ref.tell(("low", None)).await.unwrap();
            prio_ref.tell(("normal", None)).await.unwrap();
            prio_ref.tell(("high", None)).await.unwrap();
            let (done_tx, done_rx) = ReplyTo::channel();
            prio_ref.tell(("low", Some(done_tx))).await.unwrap();

            gate_release.notify_one();
            done_rx.await.unwrap();
            received.lock().unwrap().clone()
        })
        .await
        .unwrap();
    assert_eq!(order, vec!["high", "normal", "low", "low"]);

    // Shutdown from a plain OS thread via shutdown_blocking
    std::thread::spawn(move || sys.shutdown_blocking())
        .join()
        .unwrap();
}

// ============================================================================
// 5. Multi-shard ShardedSystem: ShardRegion, shard state, DurableState region,
//    Receptionist/GroupRouter, EventBus, PoolRouter + resize, PersistentTerm,
//    TestProbe, TraceContext propagation, Observer & inspect_actor
// ============================================================================

enum AccountMsg {
    Deposit { amount: i64, reply: ReplyTo<i64> },
    ShardTag(ReplyTo<u16>),
    TraceEcho(ReplyTo<Option<TraceContext>>),
}

struct AccountEntity {
    balance: i64,
    shard_tag: u16,
    local_rc: Rc<Cell<u64>>,
}

impl Actor for AccountEntity {
    type Msg = AccountMsg;
    type Error = Infallible;

    async fn handle(
        &mut self,
        msg: AccountMsg,
        ctx: &mut ActorContext<Self>,
    ) -> Result<(), Infallible> {
        match msg {
            AccountMsg::Deposit { amount, reply } => {
                self.balance += amount;
                self.local_rc.set(self.local_rc.get() + 1);
                let _ = reply.send(self.balance);
            }
            AccountMsg::ShardTag(reply) => {
                let _ = reply.send(self.shard_tag);
            }
            AccountMsg::TraceEcho(reply) => {
                let _ = reply.send(ctx.trace_context());
            }
        }
        Ok(())
    }
}

#[tokio::test]
async fn sharded_system_end_to_end_regions_discovery_pubsub_pools_terms_and_observer() {
    let sys = ShardedSystem::builder(4)
        .name("test-shard")
        .start()
        .expect("start 4-shard system");
    assert_eq!(sys.num_shards(), 4);

    // 1. Per-shard !Send service registration
    sys.provide_shard_service(|shard| Rc::new(Cell::new(u64::from(shard.0) + 100)))
        .await
        .unwrap();

    // 2. ShardRegion with async !Send per-shard state + LRU passivation + TraceContext
    let region = sys
        .start_region_with_shard_state(
            EntityConfig::default()
                .with_mailbox(MailboxConfig::bounded(32))
                .with_max_entities(Some(4)),
            HashPartitioner,
            |shard| async move { (shard.0, Rc::new(Cell::new(0u64))) },
            |(shard_tag, rc), _id: &u64| AccountEntity {
                balance: 0,
                shard_tag: *shard_tag,
                local_rc: Rc::clone(rc),
            },
        )
        .await
        .unwrap();

    for id in 0u64..12 {
        let bal = region
            .ask(id, |reply| AccountMsg::Deposit { amount: 50, reply })
            .await
            .unwrap();
        assert_eq!(bal, 50);
    }

    // Direct entity_ref resolution
    let entity_ref = region.entity_ref(7u64).await.unwrap();
    let shard_tag = entity_ref.ask(AccountMsg::ShardTag).await.unwrap();
    assert!(shard_tag < 4);

    // W3C TraceContext propagation across shards
    let trace = TraceContext::new(
        TraceId::generate_from_seed(1, 2),
        SpanId::generate_from_seed(3),
        TraceFlags::SAMPLED,
    );
    let echoed = with_trace_context(Some(trace), entity_ref.ask(AccountMsg::TraceEcho))
        .await
        .unwrap();
    assert_eq!(echoed, Some(trace));

    // 3. DurableState region across shards
    let state_region = sys
        .start_state_region(
            EntityConfig::default(),
            DurableStateConfig::default(),
            |_shard| async { InMemoryStateStore::<u64, String>::new() },
            |id: &u64| ProfileActor { id: *id },
        )
        .await
        .unwrap();
    assert_eq!(
        state_region
            .ask(99u64, |r| ProfileMsg::SetName("Grace".into(), r))
            .await
            .unwrap(),
        "Grace"
    );
    assert_eq!(
        state_region.ask(99u64, ProfileMsg::GetName).await.unwrap(),
        "Grace"
    );

    // 4. Receptionist + GroupRouter + EventBus + TestProbe
    let receptionist = Receptionist::new();
    let key: ServiceKey<(u32, ReplyTo<u32>)> = ServiceKey::new("doublers");
    for shard_idx in 0u16..4 {
        let addr = sys
            .exec_on_shard(ShardId(shard_idx), |local_sys| {
                local_sys.spawn(|| {
                    FnActor::new(|(n, reply): (u32, ReplyTo<u32>), _ctx| {
                        let _ = reply.send(n * 2);
                        Ok::<(), Infallible>(())
                    })
                })
            })
            .await
            .unwrap();
        receptionist.register(&key, addr).unwrap();
    }
    let router = receptionist
        .group_router(&key, RoutingStrategy::RoundRobin)
        .unwrap();
    for i in 1u32..=8 {
        let (reply, rx) = ReplyTo::channel();
        router.tell((i, reply)).await.unwrap();
        assert_eq!(rx.await.unwrap(), i * 2);
    }

    let bus = EventBus::new();
    let topic: Topic<String> = Topic::new("alerts");
    let probe = TestProbe::<String>::new();
    let _sub_id = bus.subscribe(&topic, probe.actor_ref()).unwrap();
    assert_eq!(bus.publish(&topic, "ready".to_string()).unwrap(), 1);
    assert_eq!(
        probe.expect_msg(Duration::from_secs(1)).await.unwrap(),
        "ready"
    );

    // 5. PoolRouter + live resize + Blocking pool
    let pool = sys
        .spawn_pool(
            PoolConfig::default()
                .with_pool_size(4)
                .with_strategy(RoutingStrategy::RoundRobin),
            || {
                FnActor::new(|(x, reply): (u32, ReplyTo<u32>), _ctx| {
                    let _ = reply.send(x + 10);
                    Ok::<(), Infallible>(())
                })
            },
        )
        .await
        .unwrap();
    assert_eq!(pool.pool_size(), 4);
    assert_eq!(pool.ask(|r| (5, r)).await.unwrap(), 15);
    pool.resize(6).await.unwrap();
    assert_eq!(pool.pool_size(), 6);
    pool.resize(2).await.unwrap();
    assert_eq!(pool.pool_size(), 2);
    assert_eq!(pool.ask(|r| (12, r)).await.unwrap(), 22);

    let blocking_pool = sys
        .spawn_blocking_pool(
            PoolConfig::default().with_pool_size(2),
            |(x, reply): (u32, ReplyTo<u32>)| {
                let _ = reply.send(x * x);
                Ok::<(), Infallible>(())
            },
        )
        .await
        .unwrap();
    assert_eq!(blocking_pool.ask(|r| (9, r)).await.unwrap(), 81);

    // 6. PersistentTerm zero-atomic shard mirror
    let term = sys.create_persistent_term(100u64).await.unwrap();
    let reader_val = sys
        .exec_on_shard(ShardId(2), {
            let term = term.clone();
            move |local_sys| {
                let reader = term.local_reader(local_sys).expect("local reader");
                reader.with(|v| *v)
            }
        })
        .await
        .unwrap();
    assert_eq!(reader_val, 100);
    let new_gen = term.put(250u64).await;
    assert_eq!(new_gen, 2);
    let updated_val = sys
        .exec_on_shard(ShardId(2), {
            let term = term.clone();
            move |local_sys| {
                let reader = term.local_reader(local_sys).expect("local reader");
                (reader.with(|v| *v), reader.generation())
            }
        })
        .await
        .unwrap();
    assert_eq!(updated_val, (250, 2));

    // 7. Observer snapshot & sys:get_status inspect_actor
    let obs = sys.observer_snapshot(8).await.unwrap();
    assert_eq!(obs.shards.len(), 4);
    assert!(obs.total_active_actors > 0);
    let inspected = sys.inspect_actor(entity_ref.id()).await.unwrap();
    assert_eq!(inspected.actor_id, entity_ref.id());

    sys.shutdown().await;
}

// ============================================================================
// 6. Opt-in pull-backpressured streaming pipelines (`stream` feature)
// ============================================================================

#[cfg(feature = "stream")]
mod stream_tests {
    use std::{
        convert::Infallible,
        sync::{Arc, Mutex},
        time::Duration,
    };

    use actors_tokio::prelude::*;

    struct CollectSink {
        out: Arc<Mutex<Vec<u64>>>,
    }

    impl StageBatchSink for CollectSink {
        type Item = u64;
        type Error = Infallible;

        async fn flush_batch(
            &mut self,
            _batch_key: u64,
            items: Vec<u64>,
        ) -> Result<(), Infallible> {
            self.out.lock().unwrap().extend(items);
            Ok(())
        }
    }

    #[tokio::test]
    async fn stream_local_fused_dsl_and_cross_shard_pipeline_with_queue_and_kill_switch() {
        // 1. Local fused StreamSource DSL
        let local = tokio::task::LocalSet::new();
        local
            .run_until(async {
                let sys = LocalActorSystem::new();
                let items = StreamSource::from_iter(1u64..=10)
                    .filter(|x| x % 2 == 0)
                    .map(|x| x * 10)
                    .collect_local(&sys)
                    .await
                    .unwrap();
                assert_eq!(items, vec![20, 40, 60, 80, 100]);
                sys.shutdown().await;
            })
            .await;

        // 2. Cross-shard 3-stage pipeline via TokioSourceExt::run_on_shards
        let sys = ShardedSystem::builder(3).start().unwrap();
        let collected = Arc::new(Mutex::new(Vec::new()));
        let out_clone = Arc::clone(&collected);

        let mut handle = StreamSource::from_iter(1u64..=20)
            .map(|x| x + 1)
            .run_on_shards(
                &sys,
                ShardId(0),
                ShardId(1),
                ShardId(2),
                move |_local_sys| {
                    (
                        CollectSink {
                            out: Arc::clone(&out_clone),
                        },
                        NoopAcknowledger,
                    )
                },
                BatchConfig::default()
                    .with_max_batch_size(8)
                    .with_max_batch_timeout(Duration::from_millis(5)),
            )
            .await
            .unwrap();

        let metrics = handle.wait_complete().await.unwrap().unwrap();
        assert_eq!(metrics.items_out, 20);
        assert_eq!(*collected.lock().unwrap(), (2u64..=21).collect::<Vec<_>>());

        // 3. SharedSourceQueue + SharedKillSwitch cross-shard push-to-pull bridge
        let (queue, producer) =
            shared_source_queue::<u64, ()>(16, QueueOverflowPolicy::Backpressure);
        let q_out = Arc::new(Mutex::new(Vec::new()));
        let q_out_clone = Arc::clone(&q_out);

        let mut q_handle = sys
            .spawn_pipeline_2(
                ShardId(0),
                ShardId(1),
                move |_sys| producer,
                move |_sys| {
                    (
                        CollectSink {
                            out: Arc::clone(&q_out_clone),
                        },
                        NoopAcknowledger,
                    )
                },
                StageConfig::default(),
                BatchConfig::default()
                    .with_max_batch_size(4)
                    .with_max_batch_timeout(Duration::from_millis(5)),
            )
            .await
            .unwrap();
        queue.bind_producer(q_handle.producer_ref().clone());

        let ks = SharedKillSwitch::new();
        ks.attach(&q_handle);

        for v in 1u64..=5 {
            queue.offer(StreamEnvelope::new(v)).await.unwrap();
        }
        queue.complete();

        let q_metrics = q_handle.wait_complete().await.unwrap().unwrap();
        assert_eq!(q_metrics.items_out, 5);
        assert_eq!(*q_out.lock().unwrap(), vec![1, 2, 3, 4, 5]);
        ks.shutdown();

        sys.shutdown().await;
    }
}

// ============================================================================
// 7. Ergonomics: `#[actor_protocol]` macro & `spawn_fn_shared` / `spawn_async_fn_shared`
// ============================================================================

#[cfg(feature = "macros")]
mod macro_tests {
    use std::time::Duration;

    use actors_tokio::prelude::*;

    struct LedgerActor {
        balance: i64,
    }

    #[actor_protocol(pub, msg = LedgerMsg, client = LedgerClient, region = LedgerRegion, remote = LedgerCodec)]
    impl LedgerActor {
        #[ask]
        async fn credit(&mut self, amount: i64) -> i64 {
            self.balance += amount;
            self.balance
        }

        #[ask]
        fn balance(&self) -> i64 {
            self.balance
        }

        #[tell]
        fn reset(&mut self) {
            self.balance = 0;
        }
    }

    #[tokio::test]
    async fn actor_protocol_macro_works_across_actor_ref_recipient_and_shard_region() {
        let sys = ShardedSystem::builder(4).start().unwrap();

        // 1. Multi-shard ShardRegion with generated LedgerRegion + LedgerRegionTimeout
        let ledgers = sys
            .start_region(EntityConfig::default(), |_id: &u64| LedgerActor {
                balance: 0,
            })
            .await
            .unwrap();

        assert_eq!(ledgers.credit(42u64, 150).await.unwrap(), 150);
        assert_eq!(
            ledgers
                .balance_timeout(42u64, Duration::from_secs(1))
                .await
                .unwrap(),
            150
        );
        ledgers.reset(42u64).await.unwrap();
        assert_eq!(ledgers.balance(42u64).await.unwrap(), 0);

        // 2. Direct ActorRef + Recipient with generated LedgerClient + LedgerClientTimeout
        let direct = ledgers.entity_ref(42u64).await.unwrap();
        assert_eq!(direct.credit(75).await.unwrap(), 75);
        assert_eq!(
            direct
                .balance_timeout(Duration::from_secs(1))
                .await
                .unwrap(),
            75
        );
        let recipient: Recipient<LedgerMsg> = direct.recipient(|m| m);
        assert_eq!(recipient.balance().await.unwrap(), 75);
        recipient.reset().await.unwrap();
        assert_eq!(recipient.balance().await.unwrap(), 0);

        // 3. spawn_fn_shared & spawn_async_fn_shared ergonomics
        let fn_shared = sys
            .exec_on_shard(ShardId(0), |local| {
                local.spawn_fn_shared(|(x, reply): (u32, ReplyTo<u32>), _ctx| {
                    let _ = reply.send(x + 1);
                    Ok::<(), std::convert::Infallible>(())
                })
            })
            .await
            .unwrap();
        assert_eq!(fn_shared.ask(|r| (41, r)).await.unwrap(), 42);

        let async_shared = sys
            .exec_on_shard(ShardId(1), |local| {
                local.spawn_async_fn_shared(|(x, reply): (u32, ReplyTo<u32>)| async move {
                    tokio::task::yield_now().await;
                    let _ = reply.send(x * 3);
                    Ok::<(), std::convert::Infallible>(())
                })
            })
            .await
            .unwrap();
        assert_eq!(async_shared.ask(|r| (14, r)).await.unwrap(), 42);

        sys.shutdown().await;
    }
}

// ============================================================================
// 8. Per-shard TokioWal, TokioSnapshotStore, TokioOffsetStore, TokioReminderStore,
//    torn-tail recovery, segment rotation/pruning, and ShardedSystem::start_persistent_region
// ============================================================================

struct TempTestDir(std::path::PathBuf);

impl TempTestDir {
    fn new(label: &str) -> Self {
        use std::sync::atomic::{AtomicU64, Ordering};
        static COUNTER: AtomicU64 = AtomicU64::new(0);
        let n = COUNTER.fetch_add(1, Ordering::Relaxed);
        let pid = std::process::id();
        let path = std::env::temp_dir().join(format!("actors_tokio_test_{label}_{pid}_{n}"));
        let _ = std::fs::remove_dir_all(&path);
        std::fs::create_dir_all(&path).expect("create temp test dir");
        Self(path)
    }

    fn path(&self) -> &std::path::Path {
        &self.0
    }
}

impl Drop for TempTestDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct WalTestEvent(i64);

#[derive(Clone, Copy)]
struct WalI64Codec;

impl Codec<WalTestEvent> for WalI64Codec {
    fn encode(&self, value: &WalTestEvent, out: &mut Vec<u8>) -> Result<(), CodecError> {
        out.extend_from_slice(&value.0.to_le_bytes());
        Ok(())
    }

    fn decode(&self, bytes: &[u8]) -> Result<WalTestEvent, CodecError> {
        let arr: [u8; 8] = bytes
            .try_into()
            .map_err(|_| CodecError::new("expected 8 bytes"))?;
        Ok(WalTestEvent(i64::from_le_bytes(arr)))
    }
}

impl Codec<i64> for WalI64Codec {
    fn encode(&self, value: &i64, out: &mut Vec<u8>) -> Result<(), CodecError> {
        out.extend_from_slice(&value.to_le_bytes());
        Ok(())
    }

    fn decode(&self, bytes: &[u8]) -> Result<i64, CodecError> {
        let arr: [u8; 8] = bytes
            .try_into()
            .map_err(|_| CodecError::new("expected 8 bytes"))?;
        Ok(i64::from_le_bytes(arr))
    }
}

enum PersistentWalletCmd {
    Credit(i64, ReplyTo<i64>),
    Balance(ReplyTo<i64>),
}

struct PersistentWalletActor {
    id: PersistenceId,
}

impl PersistentActor for PersistentWalletActor {
    type Command = PersistentWalletCmd;
    type Event = WalTestEvent;
    type State = i64;
    type Error = Infallible;

    fn persistence_id(&self) -> PersistenceId {
        self.id.clone()
    }

    fn initial_state(&self) -> i64 {
        0
    }

    fn apply_event(&self, state: &mut i64, event: &WalTestEvent) {
        *state += event.0;
    }

    fn handle_command(
        &mut self,
        state: &i64,
        cmd: PersistentWalletCmd,
        _ctx: &mut PersistContext<'_, Self>,
    ) -> PersistEffect<Self> {
        match cmd {
            PersistentWalletCmd::Credit(delta, reply) => {
                PersistEffect::persist(WalTestEvent(delta)).then(move |updated| {
                    let _ = reply.send(*updated);
                })
            }
            PersistentWalletCmd::Balance(reply) => {
                let _ = reply.send(*state);
                PersistEffect::none()
            }
        }
    }
}

#[tokio::test]
async fn tokio_wal_rotation_pruning_torn_tail_offsets_reminders_and_persistent_region() {
    use std::io::Write;

    let tmp = TempTestDir::new("wal_full");

    // 1. Direct TokioWal + rotation + pruning + torn-tail recovery + snapshots + offsets + reminders
    let local = tokio::task::LocalSet::new();
    local
        .run_until(async {
            let wal_dir = tmp.path().join("direct-wal");
            let cfg = WalConfig::default()
                .with_segment_size_bytes(256)
                .with_sync_policy(SyncPolicy::EveryBatch);

            let wal = TokioWal::open(&wal_dir, cfg).await.unwrap();
            let pid = PersistenceId::new("acct-1");
            let journal = wal.typed::<WalTestEvent, _>(WalI64Codec);

            // Append across multiple rotated segments with tags
            let mut seq = 0u64;
            for i in 1i64..=12 {
                seq = journal
                    .append_tagged_events(
                        &pid,
                        seq,
                        &[WalTestEvent(i * 10)],
                        &[vec!["deposits".to_string()]],
                    )
                    .await
                    .unwrap();
            }
            assert_eq!(seq, 12);
            assert!(wal.metrics().rotations >= 1);

            // Tagged stream query
            let tagged = journal
                .load_events_by_tag("deposits", None, 100)
                .await
                .unwrap();
            assert_eq!(tagged.len(), 12);
            assert_eq!(tagged[11].event, WalTestEvent(120));

            // Delete older events and prune obsolete segments
            journal.delete_events_to(&pid, 6).await.unwrap();
            let pruned = wal.prune_segments().await.unwrap();
            assert!(pruned >= 1);
            wal.close().await.unwrap();

            // Append corrupt torn-tail bytes to the active WAL segment to simulate crash mid-write
            let mut seg_paths: Vec<std::path::PathBuf> = std::fs::read_dir(&wal_dir)
                .unwrap()
                .filter_map(|e| e.ok().map(|e| e.path()))
                .filter(|p| {
                    p.file_name()
                        .and_then(|s| s.to_str())
                        .is_some_and(|n| n.starts_with("wal-") && n.ends_with(".log"))
                })
                .collect();
            seg_paths.sort();
            let active_seg = seg_paths.last().unwrap();
            {
                let mut f = std::fs::OpenOptions::new()
                    .append(true)
                    .open(active_seg)
                    .unwrap();
                f.write_all(&[0xDE, 0xAD, 0xBE, 0xEF, 0x01, 0x02]).unwrap();
                f.sync_data().unwrap();
            }

            // Reopen and verify torn tail truncated while surviving records load cleanly
            let wal2 = TokioWal::open(&wal_dir, cfg).await.unwrap();
            assert_eq!(wal2.recovery_stats().truncated_tail_bytes, 6);
            let journal2 = wal2.typed::<WalTestEvent, _>(WalI64Codec);
            let remaining = journal2.load_events(&pid, 1).await.unwrap();
            assert_eq!(remaining.len(), 6);
            assert_eq!(remaining[0].seq_nr, 7);
            assert_eq!(remaining[5].seq_nr, 12);
            wal2.close().await.unwrap();

            // Atomic snapshots
            let snap_dir = tmp.path().join("snaps");
            let snaps = TokioSnapshotStore::open(&snap_dir).await.unwrap();
            let typed_snaps = snaps.typed::<i64, _>(WalI64Codec);
            typed_snaps.save_snapshot(&pid, 12, &780i64).await.unwrap();
            let loaded_snap = typed_snaps.load_latest(&pid).await.unwrap().unwrap();
            assert_eq!(loaded_snap.seq_nr, 12);
            assert_eq!(loaded_snap.state, 780);

            // Atomic projection offsets
            let off_dir = tmp.path().join("offsets");
            let offsets = TokioOffsetStore::open(&off_dir).await.unwrap();
            assert_eq!(offsets.load_offset("proj-a").await.unwrap(), None);
            let target_off = ProjectionOffset::new(3, 4096);
            offsets.save_offset("proj-a", target_off).await.unwrap();
            let offsets2 = TokioOffsetStore::open(&off_dir).await.unwrap();
            assert_eq!(
                offsets2.load_offset("proj-a").await.unwrap(),
                Some(target_off)
            );

            // Durable reminders
            let rem_dir = tmp.path().join("reminders");
            let reminders = TokioReminderStore::open(&rem_dir).await.unwrap();
            let rec = ReminderRecord {
                entity_key: b"order-7".to_vec(),
                name: "expire".into(),
                due_at_ms: 10_000,
                period_ms: None,
                payload: vec![1, 2, 3],
            };
            reminders.upsert(rec.clone()).await.unwrap();
            let reminders2 = TokioReminderStore::open(&rem_dir).await.unwrap();
            let loaded_rems = reminders2.load_all().await.unwrap();
            assert_eq!(loaded_rems, vec![rec]);
            assert!(reminders2.remove(b"order-7", "expire").await.unwrap());
            assert!(reminders2.load_all().await.unwrap().is_empty());
        })
        .await;

    // 2. ShardedSystemBuilder::with_local_wal + start_persistent_region + cold restart recovery
    let region_dir = tmp.path().join("sharded-wal");
    {
        let sys = ShardedSystem::builder(2)
            .with_local_wal(&region_dir, WalConfig::default())
            .start()
            .unwrap();

        let region = sys
            .start_persistent_region(
                EntityConfig::default(),
                PersistenceConfig::default().with_snapshot_every(Some(2)),
                WalI64Codec,
                |id: &u64| PersistentWalletActor {
                    id: PersistenceId::new(format!("wallet-{id}")),
                },
            )
            .await
            .unwrap();

        assert_eq!(
            region
                .ask(10u64, |r| PersistentWalletCmd::Credit(100, r))
                .await
                .unwrap(),
            100
        );
        assert_eq!(
            region
                .ask(10u64, |r| PersistentWalletCmd::Credit(55, r))
                .await
                .unwrap(),
            155
        );
        assert_eq!(
            region
                .ask(11u64, |r| PersistentWalletCmd::Credit(300, r))
                .await
                .unwrap(),
            300
        );

        // Also test single persistent actor via ShardedSystem::spawn_persistent
        let single = sys
            .spawn_persistent(
                ShardId(0),
                ActorConfig::default(),
                PersistenceConfig::default(),
                WalI64Codec,
                || PersistentWalletActor {
                    id: PersistenceId::new("singleton-vault"),
                },
            )
            .await
            .unwrap();
        assert_eq!(
            single
                .ask(|r| PersistentWalletCmd::Credit(999, r))
                .await
                .unwrap(),
            999
        );

        sys.shutdown().await;
    }

    // Cold restart on the exact same directory: verify full recovery from snapshot + WAL
    {
        let sys = ShardedSystem::builder(2)
            .with_local_wal(&region_dir, WalConfig::default())
            .start()
            .unwrap();

        let region = sys
            .start_persistent_region(
                EntityConfig::default(),
                PersistenceConfig::default().with_snapshot_every(Some(2)),
                WalI64Codec,
                |id: &u64| PersistentWalletActor {
                    id: PersistenceId::new(format!("wallet-{id}")),
                },
            )
            .await
            .unwrap();

        assert_eq!(
            region
                .ask(10u64, PersistentWalletCmd::Balance)
                .await
                .unwrap(),
            155
        );
        assert_eq!(
            region
                .ask(11u64, PersistentWalletCmd::Balance)
                .await
                .unwrap(),
            300
        );

        let single = sys
            .spawn_persistent(
                ShardId(0),
                ActorConfig::default(),
                PersistenceConfig::default(),
                WalI64Codec,
                || PersistentWalletActor {
                    id: PersistenceId::new("singleton-vault"),
                },
            )
            .await
            .unwrap();
        assert_eq!(single.ask(PersistentWalletCmd::Balance).await.unwrap(), 999);

        sys.shutdown().await;
    }
}

// ============================================================================
// 8. Stage 2 adversarial breaker tests: DirectShardTransport fast-path races,
//    indexed slab LRU eviction, lazy/zero TokioSleepFuture, and WAL edge cases
// ============================================================================

/// Regression test + design guard for `DirectShardTransport`'s `active_routes`
/// fast path, `passivate()` causal ordering, bounded-mailbox backpressure +
/// passivation fallback, trace propagation, indexed slab `LruList` eviction,
/// and concurrent shutdown races.
#[tokio::test]
async fn direct_shard_transport_fast_path_passivation_reactivation_and_shutdown_races() {
    use std::sync::atomic::AtomicU64;

    enum RaceMsg {
        Add(u64),
        Incarnation(ReplyTo<usize>),
        TraceEcho(ReplyTo<Option<TraceContext>>),
    }

    struct RaceEntity {
        incarnation: usize,
        delivered_sum: Arc<AtomicU64>,
    }

    impl Actor for RaceEntity {
        type Msg = RaceMsg;
        type Error = Infallible;

        async fn handle(
            &mut self,
            msg: RaceMsg,
            ctx: &mut ActorContext<Self>,
        ) -> Result<(), Infallible> {
            match msg {
                RaceMsg::Add(v) => {
                    self.delivered_sum.fetch_add(v, Ordering::Relaxed);
                }
                RaceMsg::Incarnation(reply) => {
                    let _ = reply.send(self.incarnation);
                }
                RaceMsg::TraceEcho(reply) => {
                    let _ = reply.send(ctx.trace_context());
                }
            }
            Ok(())
        }
    }

    let sys = ShardedSystem::builder(4)
        .name("fastpath-race")
        .start()
        .expect("start 4-shard system");

    // 1. Causal ordering regression: passivate(id) followed immediately by
    //    ask(id, ...) must NOT bypass the queued Passivate via active_routes.
    let incarnations = Arc::new(AtomicUsize::new(0));
    let delivered_sum = Arc::new(AtomicU64::new(0));
    let region = sys
        .start_region(
            EntityConfig::default().with_mailbox(MailboxConfig::bounded(4)),
            {
                let inc = Arc::clone(&incarnations);
                let sum = Arc::clone(&delivered_sum);
                move |_id: &u64| {
                    let n = inc.fetch_add(1, Ordering::AcqRel) + 1;
                    RaceEntity {
                        incarnation: n,
                        delivered_sum: Arc::clone(&sum),
                    }
                }
            },
        )
        .await
        .unwrap();

    assert_eq!(region.ask(42u64, RaceMsg::Incarnation).await.unwrap(), 1);
    for expected in 2usize..=21 {
        region.passivate(42u64).unwrap();
        let got = region.ask(42u64, RaceMsg::Incarnation).await.unwrap();
        assert_eq!(
            got, expected,
            "immediate ask after passivate must reactivate a fresh entity incarnation"
        );
    }

    // 2. Warm fast-path W3C TraceContext propagation.
    let trace = TraceContext::new(
        TraceId::generate_from_seed(11, 22),
        SpanId::generate_from_seed(33),
        TraceFlags::SAMPLED,
    );
    let echoed = with_trace_context(Some(trace), region.ask(42u64, RaceMsg::TraceEcho))
        .await
        .unwrap();
    assert_eq!(echoed, Some(trace));

    // 3. Concurrent hammering (tell + try_tell + entity_ref) across 4 shards
    //    with small bounded mailbox (cap=4) under continuous passivation storms:
    //    must deliver every accepted message with zero drops.
    delivered_sum.store(0, Ordering::Release);
    let expected_sum = Arc::new(AtomicU64::new(0));
    let stop_passivator = Arc::new(std::sync::atomic::AtomicBool::new(false));

    let pass_region = region.clone();
    let pass_stop = Arc::clone(&stop_passivator);
    let passivator = tokio::spawn(async move {
        let mut round = 0u64;
        while !pass_stop.load(Ordering::Acquire) {
            let _ = pass_region.passivate(round % 8);
            round = round.wrapping_add(1);
            if round.is_multiple_of(8) {
                tokio::task::yield_now().await;
            }
        }
    });

    let mut senders = Vec::new();
    for worker in 0u64..4 {
        let r = region.clone();
        let exp = Arc::clone(&expected_sum);
        senders.push(tokio::spawn(async move {
            for seq in 1u64..=300 {
                let id = (worker + seq) % 8;
                let val = worker * 1000 + seq;
                r.tell(id, RaceMsg::Add(val)).await.unwrap();
                exp.fetch_add(val, Ordering::Relaxed);
                if seq.is_multiple_of(5) && r.try_tell(id, RaceMsg::Add(1)).await.is_ok() {
                    exp.fetch_add(1, Ordering::Relaxed);
                }
                if seq.is_multiple_of(25) {
                    let _ = r.entity_ref(id).await;
                }
            }
        }));
    }

    for handle in senders {
        handle.await.unwrap();
    }
    stop_passivator.store(true, Ordering::Release);
    passivator.await.unwrap();

    // Flush every entity with an ask barrier so all queued messages are processed.
    for id in 0u64..8 {
        let _ = region.ask(id, RaceMsg::Incarnation).await.unwrap();
    }
    assert_eq!(
        delivered_sum.load(Ordering::Acquire),
        expected_sum.load(Ordering::Acquire),
        "concurrent passivation + backpressure fallback must lose zero messages"
    );

    // 4. Bounded indexed-slab LRU exact eviction order + free-list reuse.
    let evicted = Arc::new(std::sync::Mutex::new(Vec::<u64>::new()));
    struct LruProbeEntity {
        id: u64,
        evicted: Arc<std::sync::Mutex<Vec<u64>>>,
    }
    impl Actor for LruProbeEntity {
        type Msg = ReplyTo<u64>;
        type Error = Infallible;
        async fn handle(
            &mut self,
            reply: ReplyTo<u64>,
            _ctx: &mut ActorContext<Self>,
        ) -> Result<(), Infallible> {
            let _ = reply.send(self.id);
            Ok(())
        }
        async fn on_stop(&mut self, reason: &ExitReason, _ctx: &mut ActorContext<Self>) {
            if *reason == ExitReason::Passivated {
                self.evicted.lock().unwrap().push(self.id);
            }
        }
    }

    let lru_sys = ShardedSystem::builder(1).name("lru-exact").start().unwrap();
    let lru_region = lru_sys
        .start_region(
            EntityConfig::default().with_max_entities(Some(3)),
            {
                let ev = Arc::clone(&evicted);
                move |&id: &u64| LruProbeEntity {
                    id,
                    evicted: Arc::clone(&ev),
                }
            },
        )
        .await
        .unwrap();

    for id in [1u64, 2, 3] {
        assert_eq!(lru_region.ask(id, |r| r).await.unwrap(), id);
    }
    // Touch order: 1 (head->tail), 3 (already tail no-op), 1 again -> LRU order is [2, 3, 1].
    assert_eq!(lru_region.ask(1, |r| r).await.unwrap(), 1);
    assert_eq!(lru_region.ask(3, |r| r).await.unwrap(), 3);
    assert_eq!(lru_region.ask(1, |r| r).await.unwrap(), 1);
    // Activating 4 evicts 2; activating 5 evicts 3.
    assert_eq!(lru_region.ask(4, |r| r).await.unwrap(), 4);
    assert_eq!(lru_region.ask(5, |r| r).await.unwrap(), 5);
    // Exercise slot reuse across 40 more activations.
    for id in 6u64..=45 {
        assert_eq!(lru_region.ask(id, |r| r).await.unwrap(), id);
    }
    assert_eq!(lru_region.total_entity_count().await, 3);
    {
        let ev = evicted.lock().unwrap();
        assert_eq!(&ev[..2], &[2, 3], "slab LRU must evict exact oldest entries");
        assert!(ev.len() >= 42);
    }
    lru_sys.shutdown().await;

    // 5. Concurrent shutdown while hammering the fast path must terminate
    //    promptly with Closed/Unavailable and zero hangs.
    let hammer_region = region.clone();
    let hammer = tokio::spawn(async move {
        let mut saw_closed = false;
        for i in 0u64..10_000 {
            if hammer_region.tell(i % 8, RaceMsg::Add(1)).await.is_err() {
                saw_closed = true;
                break;
            }
            if i.is_multiple_of(16) {
                tokio::task::yield_now().await;
            }
        }
        saw_closed
    });
    tokio::task::yield_now().await;
    sys.shutdown().await;
    let saw_closed = tokio::time::timeout(Duration::from_secs(2), hammer)
        .await
        .expect("hammer task must not hang on shutdown")
        .unwrap();
    assert!(
        saw_closed || region.tell(0, RaceMsg::Add(1)).await.is_err(),
        "region must reject sends after shutdown"
    );
}

/// Regression test for `TokioLocalRuntime::sleep(Duration::ZERO)` immediate
/// completion, `ask_timeout(Duration::ZERO, ...)` fast timeout, lazy unpolled
/// timer drop, `Duration::MAX`, and paused virtual time semantics.
#[tokio::test]
async fn tokio_sleep_zero_lazy_cancelled_and_paused_time_edge_cases() {
    use actors_tokio::ActorRuntime;
    use core::{
        future::Future,
        pin::pin,
        task::{Context, Poll, Waker},
    };
    use std::time::Instant;

    let rt = TokioLocalRuntime::new();

    // 1. Real time: 20 consecutive Duration::ZERO sleeps must NOT hit Tokio's
    //    1 ms timer wheel (old code took >= 20 ms).
    let start = Instant::now();
    for _ in 0..20 {
        rt.sleep(Duration::ZERO).await;
    }
    let zero_elapsed = start.elapsed();
    assert!(
        zero_elapsed < Duration::from_millis(10),
        "20 Duration::ZERO sleeps took {zero_elapsed:?}; expected immediate fast path"
    );

    // 2. Dropping unpolled timers and Duration::MAX must never panic or hang.
    for _ in 0..1_000 {
        let _unused = rt.sleep(Duration::from_secs(60));
    }
    let _max_fut = rt.sleep(Duration::MAX);

    // 3. Real time: ask_timeout(Duration::ZERO, ...) on a slow actor must time
    //    out immediately without stalling 1 ms per call.
    let local = tokio::task::LocalSet::new();
    local
        .run_until(async {
            let sys = LocalActorSystem::new();
            let slow = sys.spawn(|| {
                AsyncFnActor::new(|reply: ReplyTo<u32>| async move {
                    tokio::time::sleep(Duration::from_secs(5)).await;
                    let _ = reply.send(1);
                    Ok::<(), Infallible>(())
                })
            });
            let t0 = Instant::now();
            for _ in 0..20 {
                let res = slow.ask_timeout(Duration::ZERO, |r| r).await;
                assert_eq!(res, Err(AskError::TimedOut(Duration::ZERO)));
            }
            let elapsed = t0.elapsed();
            assert!(
                elapsed < Duration::from_millis(10),
                "20 zero-timeout asks took {elapsed:?}; expected immediate timeout"
            );
            sys.shutdown_timeout(Duration::from_millis(20)).await;
        })
        .await;

    // 4. Paused virtual time: lazy deadline captured at creation time completes
    //    without allocation if time already advanced before first poll, and
    //    respects exact deadline when polled before expiry.
    tokio::time::pause();
    let rt_paused = TokioLocalRuntime::new();
    let mut pre_expired = pin!(rt_paused.sleep(Duration::from_millis(50)));
    tokio::time::advance(Duration::from_millis(100)).await;
    let waker = Waker::noop();
    let mut cx = Context::from_waker(waker);
    assert_eq!(
        pre_expired.as_mut().poll(&mut cx),
        Poll::Ready(()),
        "sleep whose deadline passed before first poll must be immediately Ready"
    );

    let mut exact = pin!(rt_paused.sleep(Duration::from_millis(50)));
    assert_eq!(exact.as_mut().poll(&mut cx), Poll::Pending);
    tokio::time::advance(Duration::from_millis(49)).await;
    assert_eq!(exact.as_mut().poll(&mut cx), Poll::Pending);
    // Tokio's timer wheel has 1 ms tick granularity when paused after real-time fractional ticks.
    tokio::time::advance(Duration::from_millis(2)).await;
    assert_eq!(exact.as_mut().poll(&mut cx), Poll::Ready(()));

    // Paused-time auto-advance works end-to-end on lazy TokioSleepFuture.
    let before_auto = tokio::time::Instant::now();
    rt_paused.sleep(Duration::from_secs(30)).await;
    assert!(before_auto.elapsed() >= Duration::from_secs(30));
}

/// Design guard + regression test for `TokioWal` untagged single/multi-event
/// fast paths, intra-batch conflict isolation, large (>256 KiB) segment
/// recovery, and 0-byte empty segment recovery.
#[tokio::test]
async fn tokio_wal_untagged_single_multi_conflict_and_large_segment_recovery() {
    let tmp = TempTestDir::new("wal_edge");
    let local = tokio::task::LocalSet::new();
    local
        .run_until(async {
            let wal_dir = tmp.path().join("wal-main");
            let cfg = WalConfig::default()
                .with_segment_size_bytes(4 * 1024 * 1024)
                .with_sync_policy(SyncPolicy::EveryBatch);
            let wal = TokioWal::open(&wal_dir, cfg).await.unwrap();

            let e1 = PersistenceId::new("entity-single");
            let e2 = PersistenceId::new("entity-multi");
            let e3 = PersistenceId::new("entity-tagged");

            // Empty append validates expected_seq_nr without mutating WAL.
            assert_eq!(wal.append_raw(&e1, 0, Vec::new()).await.unwrap(), 0);
            assert!(matches!(
                wal.append_raw(&e1, 5, Vec::new()).await,
                Err(JournalError::SequenceConflict {
                    expected: 5,
                    actual: 0,
                    ..
                })
            ));

            // Coalesce single untagged, multi untagged, tagged, and a conflicting
            // append into the same group-commit batch.
            let (r1, r1_conflict, r2, r3) = tokio::join!(
                wal.append_raw(&e1, 0, vec![b"one".to_vec()]),
                wal.append_raw(&e1, 0, vec![b"stale".to_vec()]),
                wal.append_raw(&e2, 0, vec![b"a".to_vec(), b"b".to_vec(), b"c".to_vec()]),
                wal.append_tagged_raw(&e3, 0, vec![(vec!["orders".to_owned()], b"t1".to_vec())]),
            );
            assert_eq!(r1.unwrap(), 1);
            assert!(matches!(
                r1_conflict,
                Err(JournalError::SequenceConflict {
                    expected: 0,
                    actual: 1,
                    ..
                })
            ));
            assert_eq!(r2.unwrap(), 3);
            assert_eq!(r3.unwrap(), 1);

            // Write > 300 KiB into the active segment to exercise large segment recovery.
            let big_payload = vec![0xABu8; 4096];
            let mut seq = 1u64;
            for _ in 0..80 {
                seq = wal
                    .append_raw(&e1, seq, vec![big_payload.clone()])
                    .await
                    .unwrap();
            }
            assert_eq!(seq, 81);
            wal.close().await.unwrap();

            // Cold reopen and verify every frame and tag recovered cleanly.
            let wal2 = TokioWal::open(&wal_dir, cfg).await.unwrap();
            assert_eq!(wal2.recovery_stats().frames_recovered, 85);
            let loaded_e1 = wal2.load_raw(&e1, 1).await.unwrap();
            assert_eq!(loaded_e1.len(), 81);
            assert_eq!(loaded_e1[0].2, b"one");
            assert_eq!(loaded_e1[80].2.len(), 4096);
            let loaded_e2 = wal2.load_raw(&e2, 1).await.unwrap();
            assert_eq!(loaded_e2.len(), 3);
            let tagged = wal2.load_tagged_raw("orders", None, 10).await.unwrap();
            assert_eq!(tagged.len(), 1);
            assert_eq!(tagged[0].event, b"t1");
            wal2.close().await.unwrap();
        })
        .await;
}

#[tokio::test]
async fn spawn_after_shutdown_cleans_up_active_actor_count_and_runs_exit_callback() {
    let local = tokio::task::LocalSet::new();
    local
        .run_until(async {
            let sys = LocalActorSystem::new();
            let a = sys.spawn_local(|| {
                FnActor::new(|_m: u32, _ctx| Ok::<(), Infallible>(()))
            });
            assert_eq!(sys.metrics().active_actors, 1);
            drop(a);
            sys.shutdown().await;
            assert_eq!(sys.metrics().active_actors, 0);

            // Spawning after gate closure drops the unpolled future immediately;
            // ActorExitGuard must still run and keep active_actors == 0.
            let _dead_local = sys.spawn_local(|| {
                FnActor::new(|_m: u32, _ctx| Ok::<(), Infallible>(()))
            });
            assert_eq!(sys.metrics().active_actors, 0);

            let exit_seen = Arc::new(std::sync::Mutex::new(None));
            let exit_seen_c = Arc::clone(&exit_seen);
            let _dead_obs = sys.spawn_observed(
                ActorConfig::default(),
                move |reason| {
                    *exit_seen_c.lock().unwrap() = Some(reason);
                },
                || FnActor::new(|_m: u32, _ctx| Ok::<(), Infallible>(())),
            );
            assert_eq!(sys.metrics().active_actors, 0);
            assert_eq!(*exit_seen.lock().unwrap(), Some(ExitReason::Killed));
        })
        .await;
}

#[tokio::test]
async fn shard_region_route_cache_invalidates_on_passivation_and_reactivation() {
    use std::sync::atomic::{AtomicU64, Ordering};

    let sys = ShardedSystem::builder(4).start().unwrap();
    let next_gen = Arc::new(AtomicU64::new(1));
    let next_gen_c = Arc::clone(&next_gen);

    let region = sys
        .start_region(EntityConfig::default(), move |_id: &u64| {
            let gen_id = next_gen_c.fetch_add(1, Ordering::Relaxed);
            FnActor::new(move |reply: ReplyTo<u64>, _ctx| {
                let _ = reply.send(gen_id);
                Ok::<(), Infallible>(())
            })
        })
        .await
        .unwrap();

    // Populate TLS route cache across all 4 shards.
    let mut initial_gens = Vec::new();
    for id in 0u64..16 {
        let g1 = region.ask(id, |r| r).await.unwrap();
        let g2 = region.ask(id, |r| r).await.unwrap();
        assert_eq!(g1, g2, "warm cached lookup must hit same entity instance");
        initial_gens.push(g1);
    }

    // Passivate every entity so ActiveDirectory removes them and bumps epoch.
    for id in 0u64..16 {
        region.passivate(id).unwrap();
    }
    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    while region.total_entity_count().await > 0 {
        assert!(
            tokio::time::Instant::now() < deadline,
            "entities did not passivate in time"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }

    // Re-activating must invalidate stale TLS entries and reach fresh generations.
    for (idx, &old_gen) in initial_gens.iter().enumerate() {
        let id = idx as u64;
        let new_gen = region.ask(id, |r| r).await.unwrap();
        assert!(
            new_gen > old_gen,
            "entity {id} must reactivate with a newer generation ({new_gen} > {old_gen})"
        );
        assert_eq!(region.ask(id, |r| r).await.unwrap(), new_gen);
    }

    region.shutdown().await;
    sys.shutdown().await;
}
