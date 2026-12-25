//! Integration and adversarial tests for `actors_tokio::http` (Axum ingress,
//! W3C `traceparent` propagation, `/healthz`, `/readyz`, `/metrics`, `/observer`,
//! cancellation/drop safety, and optional cluster/Raft readiness).

use std::{
    convert::Infallible,
    net::SocketAddr,
    pin::pin,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    task::{Context, Poll, Waker},
    time::Duration,
};

use actors_tokio::{
    Actor, ActorConfig, ActorContext, ActorHttpError, ActorHttpServer, ActorObservabilityConfig,
    ActorRouterExt, ActorTraceLayer, AskError, CodecError, EntityConfig, ExtractedTrace,
    IngressMetrics, IngressMetricsLayer, IntoHttpError, MailboxConfig, PROMETHEUS_CONTENT_TYPE,
    ReadinessState, ReplyTo, SendError, ShardedSystem, TRACEPARENT_HEADER, TraceContext,
    TrySendError, current_trace_context, extract_or_new_trace_context,
    http::{
        axum::{Router, body::Body, extract::State, routing::get},
        http_types::{HeaderMap, HeaderValue, Method, Request, StatusCode, header},
    },
    observability_router, observer_route,
};
use http_body_util::BodyExt;
use serde::{Deserialize, Serialize};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
    sync::Notify,
};
use tower::ServiceExt;
use tower_service::Service;

enum WalletMsg {
    Credit {
        amount: i64,
        reply: ReplyTo<WalletResp>,
    },
    Get {
        reply: ReplyTo<WalletResp>,
    },
    Slow {
        delay: Duration,
        reply: ReplyTo<WalletResp>,
    },
    Notify {
        amount: i64,
    },
    Stop,
}

#[derive(Debug, Deserialize, Serialize)]
struct CreditReq {
    amount: i64,
}

#[derive(Debug, Deserialize, Serialize, PartialEq, Eq)]
struct WalletResp {
    balance: i64,
    traceparent: Option<String>,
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
        ctx: &mut ActorContext<Self>,
    ) -> Result<(), Infallible> {
        let traceparent = ctx.trace_context().map(|t| t.to_traceparent());
        match msg {
            WalletMsg::Credit { amount, reply } => {
                self.balance += amount;
                let _ = reply.send(WalletResp {
                    balance: self.balance,
                    traceparent,
                });
            }
            WalletMsg::Get { reply } => {
                let _ = reply.send(WalletResp {
                    balance: self.balance,
                    traceparent,
                });
            }
            WalletMsg::Slow { delay, reply } => {
                tokio::time::sleep(delay).await;
                let _ = reply.send(WalletResp {
                    balance: self.balance,
                    traceparent,
                });
            }
            WalletMsg::Notify { amount } => {
                self.balance += amount;
            }
            WalletMsg::Stop => {
                ctx.stop();
            }
        }
        Ok(())
    }
}

async fn body_text(resp: actors_tokio::http::axum::response::Response) -> String {
    let bytes = resp.into_body().collect().await.unwrap().to_bytes();
    String::from_utf8(bytes.to_vec()).unwrap()
}

#[tokio::test]
async fn healthz_readyz_drain_and_custom_readiness_predicate() {
    let ready_flag = Arc::new(AtomicBool::new(true));
    let flag_clone = Arc::clone(&ready_flag);

    let cfg = ActorObservabilityConfig::new().with_readiness_check(move || {
        if flag_clone.load(Ordering::Acquire) {
            Ok(())
        } else {
            Err(String::from("dependency down"))
        }
    });
    let readiness = cfg.readiness();
    let app = Router::new().with_actor_observability(cfg);

    let resp = app
        .clone()
        .oneshot(Request::get("/healthz").body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(body_text(resp).await, "ok\n");

    let resp = app
        .clone()
        .oneshot(Request::get("/readyz").body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(body_text(resp).await, "ready\n");

    ready_flag.store(false, Ordering::Release);
    let resp = app
        .clone()
        .oneshot(Request::get("/readyz").body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(body_text(resp).await, "dependency down\n");

    ready_flag.store(true, Ordering::Release);
    readiness.set_draining();
    let resp = app
        .clone()
        .oneshot(Request::get("/readyz").body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(body_text(resp).await, "draining\n");

    let resp = app
        .clone()
        .oneshot(Request::get("/healthz").body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);

    readiness.set_ready();
    let resp = app
        .oneshot(Request::get("/readyz").body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
}

#[tokio::test]
async fn traceparent_extraction_actor_propagation_and_hostile_headers() {
    // Hostile and malformed headers must never panic and must produce fresh valid root traces.
    let hostile = [
        "",
        "not-a-trace",
        "ff-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
        "00-00000000000000000000000000000000-00f067aa0ba902b7-01",
        "00-4bf92f3577b34da6a3ce929d0e0e4736-0000000000000000-01",
        "00-4BF92F3577B34DA6A3CE929D0E0E4736-00f067aa0ba902b7-01",
        "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01-extra",
    ];
    for raw in hostile {
        let mut headers = HeaderMap::new();
        headers.insert(TRACEPARENT_HEADER, HeaderValue::from_str(raw).unwrap());
        let ctx = extract_or_new_trace_context(&headers);
        assert!(TraceContext::parse_traceparent(&ctx.to_traceparent()).is_ok());
    }
    let mut non_utf8 = HeaderMap::new();
    non_utf8.insert(
        TRACEPARENT_HEADER,
        HeaderValue::from_bytes(&[0xff, 0xfe, 0xfd]).unwrap(),
    );
    let ctx = extract_or_new_trace_context(&non_utf8);
    assert!(TraceContext::parse_traceparent(&ctx.to_traceparent()).is_ok());

    // End-to-end W3C traceparent propagation into a sharded actor and back on the HTTP response.
    let system = ShardedSystem::builder(2)
        .name("http-trace")
        .start()
        .unwrap();
    let wallet = system
        .spawn_on_shard(actors_tokio::ShardId(1), || WalletActor { balance: 10 })
        .await
        .unwrap();

    let app = Router::new()
        .route(
            "/trace-check",
            get(|ExtractedTrace(extracted): ExtractedTrace| async move {
                assert_eq!(current_trace_context(), Some(extracted));
                extracted.to_traceparent()
            }),
        )
        .actor_ask_json(
            Method::POST,
            "/wallet/credit",
            wallet,
            Duration::from_secs(2),
            |req: CreditReq, reply| WalletMsg::Credit {
                amount: req.amount,
                reply,
            },
        )
        .with_actor_tracing();

    let incoming = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";
    let parent = TraceContext::parse_traceparent(incoming).unwrap();

    let resp = app
        .clone()
        .oneshot(
            Request::get("/trace-check")
                .header(TRACEPARENT_HEADER, incoming)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let resp_header = resp
        .headers()
        .get(TRACEPARENT_HEADER)
        .unwrap()
        .to_str()
        .unwrap()
        .to_string();
    let body = body_text(resp).await;
    assert_eq!(body, resp_header);
    let child = TraceContext::parse_traceparent(&resp_header).unwrap();
    assert_eq!(child.trace_id, parent.trace_id);
    assert_ne!(child.parent_id, parent.parent_id);
    assert_eq!(child.trace_flags, parent.trace_flags);
    assert!(current_trace_context().is_none());

    let resp = app
        .oneshot(
            Request::post("/wallet/credit")
                .header(header::CONTENT_TYPE, "application/json")
                .header(TRACEPARENT_HEADER, incoming)
                .body(Body::from(r#"{"amount":5}"#))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let resp_trace = resp
        .headers()
        .get(TRACEPARENT_HEADER)
        .unwrap()
        .to_str()
        .unwrap()
        .to_string();
    let wallet_resp: WalletResp = serde_json::from_str(&body_text(resp).await).unwrap();
    assert_eq!(wallet_resp.balance, 15);
    assert_eq!(
        wallet_resp.traceparent.as_deref(),
        Some(resp_trace.as_str())
    );
    let actor_trace =
        TraceContext::parse_traceparent(wallet_resp.traceparent.as_deref().unwrap()).unwrap();
    assert_eq!(actor_trace.trace_id, parent.trace_id);
    assert!(current_trace_context().is_none());

    system.shutdown().await;
}

#[tokio::test]
async fn observer_text_json_top_clamping_and_missing_handle() {
    // Missing observer returns 404 JSON error.
    let bare = observability_router(ActorObservabilityConfig::new());
    let resp = bare
        .oneshot(Request::get("/observer").body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::NOT_FOUND);

    let system = ShardedSystem::builder(2).name("http-obs").start().unwrap();
    let _actor = system
        .spawn_on_shard(actors_tokio::ShardId::LOCAL, || WalletActor { balance: 0 })
        .await
        .unwrap();

    let cfg = ActorObservabilityConfig::new()
        .with_sharded_observer(system.observer_handle())
        .with_extra_metrics(|| async { String::from("custom_app_gauge 42") });
    let app = Router::new().with_actor_observability(cfg);

    // Plain text /observer with hostile top=999999999 (clamped safely) and top=0.
    for uri in ["/observer", "/observer?top=0", "/observer?top=999999999"] {
        let resp = app
            .clone()
            .oneshot(Request::get(uri).body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let text = body_text(resp).await;
        assert!(
            text.contains("actors"),
            "unexpected observer report: {text}"
        );
    }

    // JSON /observer via query param and Accept header.
    let resp = app
        .clone()
        .oneshot(
            Request::get("/observer?format=json")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let json: serde_json::Value = serde_json::from_str(&body_text(resp).await).unwrap();
    assert_eq!(json["shards"].as_u64(), Some(2));
    assert!(json["active_actors"].as_u64().unwrap_or(0) >= 1);
    assert!(json["report"].as_str().is_some_and(|s| !s.is_empty()));

    let resp = app
        .clone()
        .oneshot(
            Request::get("/observer")
                .header(header::ACCEPT, "application/json")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let json2: serde_json::Value = serde_json::from_str(&body_text(resp).await).unwrap();
    assert_eq!(json2["shards"].as_u64(), Some(2));

    // Prometheus /metrics includes ingress, actor, and custom extra metrics.
    let resp = app
        .oneshot(Request::get("/metrics").body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(
        resp.headers().get(header::CONTENT_TYPE).unwrap(),
        PROMETHEUS_CONTENT_TYPE
    );
    let metrics_text = body_text(resp).await;
    assert!(metrics_text.contains("actors_tokio_ingress_requests_total"));
    assert!(metrics_text.contains("actors_tokio_active_actors"));
    assert!(metrics_text.contains("custom_app_gauge 42"));

    system.shutdown().await;
}

#[tokio::test]
async fn in_flight_metrics_and_trace_context_recover_when_request_dropped_mid_flight() {
    let gate = Arc::new(Notify::new());
    let gate_clone = Arc::clone(&gate);
    let metrics = Arc::new(IngressMetrics::default());

    let mut svc = Router::new()
        .route(
            "/hang",
            get(move || {
                let gate = Arc::clone(&gate_clone);
                async move {
                    assert!(current_trace_context().is_some());
                    gate.notified().await;
                    "done"
                }
            }),
        )
        .layer(IngressMetricsLayer::new(Arc::clone(&metrics)))
        .layer(ActorTraceLayer);

    assert_eq!(metrics.requests_in_flight.load(Ordering::Acquire), 0);
    assert!(current_trace_context().is_none());

    let req = Request::get("/hang")
        .header(
            TRACEPARENT_HEADER,
            "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
        )
        .body(Body::empty())
        .unwrap();

    {
        let mut fut = pin!(svc.call(req));
        let waker = Waker::noop();
        let mut cx = Context::from_waker(waker);
        assert!(matches!(fut.as_mut().poll(&mut cx), Poll::Pending));
        assert_eq!(
            metrics.requests_in_flight.load(Ordering::Acquire),
            1,
            "in-flight gauge must be 1 while handler is suspended"
        );
        assert!(
            current_trace_context().is_none(),
            "trace context must be restored on Poll::Pending"
        );
        // Drop `fut` mid-flight to simulate client disconnect.
    }

    assert_eq!(
        metrics.requests_in_flight.load(Ordering::Acquire),
        0,
        "InFlightGuard must decrement requests_in_flight on dropped future"
    );
    assert!(current_trace_context().is_none());
}

#[tokio::test]
async fn actor_and_region_json_routes_and_error_status_mapping() {
    // Verify canonical error -> HTTP status mappings directly.
    assert_eq!(
        ActorHttpError::from(AskError::TimedOut(Duration::from_millis(5))).status(),
        StatusCode::GATEWAY_TIMEOUT
    );
    assert_eq!(
        ActorHttpError::from(AskError::Full).status(),
        StatusCode::TOO_MANY_REQUESTS
    );
    assert_eq!(
        ActorHttpError::from(AskError::Closed).status(),
        StatusCode::SERVICE_UNAVAILABLE
    );
    assert_eq!(
        ActorHttpError::from(SendError::Closed(())).status(),
        StatusCode::SERVICE_UNAVAILABLE
    );
    assert_eq!(
        ActorHttpError::from(TrySendError::Full(())).status(),
        StatusCode::TOO_MANY_REQUESTS
    );
    assert_eq!(
        TrySendError::<()>::Unavailable.into_http_error().status(),
        StatusCode::SERVICE_UNAVAILABLE
    );
    assert_eq!(
        ActorHttpError::from(CodecError::new("bad payload")).status(),
        StatusCode::BAD_REQUEST
    );

    let system = ShardedSystem::builder(2)
        .name("http-region")
        .start()
        .unwrap();
    let region = system
        .start_region(EntityConfig::default(), |_id: &u64| WalletActor {
            balance: 0,
        })
        .await
        .unwrap();

    // Small bounded actor to verify 429 on full mailbox, 504 on timeout, and 503 after stop.
    let single = system
        .spawn_on_shard_with(
            actors_tokio::ShardId::LOCAL,
            ActorConfig::default().with_mailbox(MailboxConfig::bounded(1)),
            || WalletActor { balance: 100 },
        )
        .await
        .unwrap();

    let app = Router::new()
        .region_get_json(
            "/wallets/{id}",
            "id",
            region.clone(),
            Duration::from_secs(2),
            |s| s.parse::<u64>().map_err(|e| e.to_string()),
            |reply| WalletMsg::Get { reply },
        )
        .region_post_json(
            "/wallets/{id}/credit",
            "id",
            region,
            Duration::from_secs(2),
            |s| s.parse::<u64>().map_err(|e| e.to_string()),
            |req: CreditReq, reply| WalletMsg::Credit {
                amount: req.amount,
                reply,
            },
        )
        .actor_tell_json(
            Method::POST,
            "/single/notify",
            single.clone(),
            |req: CreditReq| WalletMsg::Notify { amount: req.amount },
        )
        .actor_ask_json(
            Method::POST,
            "/single/slow",
            single.clone(),
            Duration::from_millis(25),
            |_req: CreditReq, reply| WalletMsg::Slow {
                delay: Duration::from_millis(200),
                reply,
            },
        )
        .with_actor_observability(
            ActorObservabilityConfig::new().with_sharded_observer(system.observer_handle()),
        );

    // POST credit then GET balance on sharded entity 42.
    let resp = app
        .clone()
        .oneshot(
            Request::post("/wallets/42/credit")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(r#"{"amount":25}"#))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let r: WalletResp = serde_json::from_str(&body_text(resp).await).unwrap();
    assert_eq!(r.balance, 25);

    let resp = app
        .clone()
        .oneshot(Request::get("/wallets/42").body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let r: WalletResp = serde_json::from_str(&body_text(resp).await).unwrap();
    assert_eq!(r.balance, 25);

    // Invalid key -> 400 Bad Request.
    let resp = app
        .clone()
        .oneshot(
            Request::get("/wallets/not-a-num")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::BAD_REQUEST);

    // Fire-and-forget tell -> 202 Accepted.
    let resp = app
        .clone()
        .oneshot(
            Request::post("/single/notify")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(r#"{"amount":7}"#))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::ACCEPTED);

    // Real full-mailbox 429: occupy the actor in `Slow`, fill its 1-slot bounded queue, then hit `actor_tell_json`.
    let slow_app = app.clone();
    let slow_task = tokio::spawn(async move {
        slow_app
            .oneshot(
                Request::post("/single/slow")
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(r#"{"amount":0}"#))
                    .unwrap(),
            )
            .await
            .unwrap()
    });
    // Wait briefly so the actor dequeues `Slow` and begins sleeping.
    tokio::time::sleep(Duration::from_millis(10)).await;
    // Fill the single remaining mailbox slot, then assert overflow returns 429.
    let mut saw_429 = false;
    for _ in 0..8 {
        let resp = app
            .clone()
            .oneshot(
                Request::post("/single/notify")
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(r#"{"amount":1}"#))
                    .unwrap(),
            )
            .await
            .unwrap();
        if resp.status() == StatusCode::TOO_MANY_REQUESTS {
            saw_429 = true;
            break;
        }
    }
    assert!(
        saw_429,
        "expected 429 Too Many Requests when bounded mailbox is full"
    );

    // Timeout -> 504 Gateway Timeout on the in-flight slow request.
    let resp = slow_task.await.unwrap();
    assert_eq!(resp.status(), StatusCode::GATEWAY_TIMEOUT);

    // Unmatched route -> 404 Not Found with traceparent echoed and http_4xx incremented.
    let resp = app
        .clone()
        .oneshot(Request::get("/does-not-exist").body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::NOT_FOUND);
    assert!(resp.headers().contains_key(TRACEPARENT_HEADER));

    // Stop actor -> subsequent tell returns 503 Service Unavailable.
    let _ = single.tell(WalletMsg::Stop).await;
    tokio::time::sleep(Duration::from_millis(250)).await;
    let resp = app
        .oneshot(
            Request::post("/single/notify")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(r#"{"amount":1}"#))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::SERVICE_UNAVAILABLE);

    system.shutdown().await;
}

async fn raw_http_get(addr: SocketAddr, path: &str, extra_headers: &str) -> String {
    let mut stream = TcpStream::connect(addr).await.unwrap();
    let req = format!(
        "GET {path} HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n{extra_headers}\r\n"
    );
    stream.write_all(req.as_bytes()).await.unwrap();
    let mut buf = Vec::new();
    stream.read_to_end(&mut buf).await.unwrap();
    String::from_utf8(buf).unwrap()
}

#[tokio::test]
async fn live_tcp_server_serves_observability_and_shuts_down_gracefully() {
    let system = ShardedSystem::builder(2).name("http-tcp").start().unwrap();
    let cfg = ActorObservabilityConfig::new().with_sharded_observer(system.observer_handle());
    let app = Router::new().with_actor_observability(cfg.clone());

    let server = ActorHttpServer::bind("127.0.0.1:0".parse().unwrap(), app, &cfg)
        .await
        .unwrap();
    let addr = server.listen_addr();

    let incoming = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";
    let resp = raw_http_get(addr, "/healthz", &format!("traceparent: {incoming}\r\n")).await;
    assert!(resp.starts_with("HTTP/1.1 200 OK"), "resp: {resp}");
    assert!(resp.contains("4bf92f3577b34da6a3ce929d0e0e4736"));
    assert!(resp.ends_with("\r\n\r\nok\n"));

    let ready = raw_http_get(addr, "/readyz", "").await;
    assert!(ready.starts_with("HTTP/1.1 200 OK"), "ready: {ready}");

    let metrics = raw_http_get(addr, "/metrics", "").await;
    assert!(metrics.starts_with("HTTP/1.1 200 OK"), "metrics: {metrics}");
    assert!(metrics.contains("actors_tokio_ingress_requests_total"));
    assert!(metrics.contains("actors_tokio_active_actors"));

    let readiness = server.readiness();
    server.shutdown(Duration::from_secs(2)).await;
    assert!(readiness.is_draining());

    system.shutdown().await;
}

#[cfg(feature = "cluster")]
#[tokio::test]
async fn cluster_observability_raft_readiness_metrics_and_observer_json() {
    use actors_tokio::{ClusterConfig, ClusterNode, NodeId, RaftClusterConfig};

    let node_id = NodeId(1);
    let node = ClusterNode::start(
        ShardedSystem::builder(2).name("http-cluster").node(node_id),
        ClusterConfig::new(node_id, "127.0.0.1:0".parse().unwrap()),
    )
    .await
    .unwrap();
    let raft = node
        .start_raft_topology(RaftClusterConfig::new(8, &[(node_id, 2)]))
        .await
        .unwrap();

    // Wait for single-node Raft quorum leader election.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while raft.leader_id().is_none() {
        assert!(
            tokio::time::Instant::now() < deadline,
            "single-node Raft failed to elect a leader"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    // Attach ONLY cluster_observer + raft_topology (no sharded_observer) to verify both
    // actor and cluster metrics render cleanly from cluster_observer alone.
    let cfg = ActorObservabilityConfig::new()
        .with_cluster_observer(node.observer_handle())
        .with_raft_topology(Arc::clone(&raft))
        .with_min_cluster_nodes(1);
    let app = Router::new().with_actor_observability(cfg);

    let ready = app
        .clone()
        .oneshot(Request::get("/readyz").body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(ready.status(), StatusCode::OK);

    // Requiring 2 live nodes on a 1-node cluster must flip /readyz to 503.
    let strict_app = Router::new().with_actor_observability(
        ActorObservabilityConfig::new()
            .with_cluster_observer(node.observer_handle())
            .with_raft_topology(Arc::clone(&raft))
            .with_min_cluster_nodes(2),
    );
    let unready = strict_app
        .oneshot(Request::get("/readyz").body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(unready.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert!(body_text(unready).await.contains("need at least 2"));

    let obs = app
        .clone()
        .oneshot(
            Request::get("/observer?format=json")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(obs.status(), StatusCode::OK);
    let json: serde_json::Value = serde_json::from_str(&body_text(obs).await).unwrap();
    assert_eq!(json["node_id"].as_u64(), Some(1));
    assert!(json["topology_epoch"].as_u64().unwrap_or(0) >= 1);
    assert!(json["report"].as_str().is_some_and(|s| !s.is_empty()));

    let metrics = app
        .oneshot(Request::get("/metrics").body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(metrics.status(), StatusCode::OK);
    let body = body_text(metrics).await;
    assert!(body.contains("actors_tokio_active_actors"));
    assert!(body.contains("actors_tokio_cluster_frames_sent_total"));

    node.shutdown().await;
}

#[test]
fn readiness_state_toggle() {
    let r = ReadinessState::new();
    assert!(!r.is_draining());
    r.set_draining();
    assert!(r.is_draining());
    r.set_ready();
    assert!(!r.is_draining());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn trace_context_survives_multi_thread_work_stealing_and_drop_cleanup() {
    let system = ShardedSystem::builder(2).name("http-mt").start().unwrap();
    let cfg = ActorObservabilityConfig::new().with_sharded_observer(system.observer_handle());
    let app = Router::new()
        .route(
            "/hop",
            get(|ExtractedTrace(extracted): ExtractedTrace| async move {
                for _ in 0..8 {
                    assert_eq!(current_trace_context(), Some(extracted));
                    tokio::task::yield_now().await;
                }
                assert_eq!(current_trace_context(), Some(extracted));
                extracted.to_traceparent()
            }),
        )
        .with_actor_observability(cfg.clone());

    let incoming = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";
    let parent = TraceContext::parse_traceparent(incoming).unwrap();

    let mut handles = Vec::new();
    for _ in 0..16 {
        let app = app.clone();
        handles.push(tokio::spawn(async move {
            let resp = app
                .oneshot(
                    Request::get("/hop")
                        .header(TRACEPARENT_HEADER, incoming)
                        .body(Body::empty())
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(resp.status(), StatusCode::OK);
            let hdr = resp
                .headers()
                .get(TRACEPARENT_HEADER)
                .unwrap()
                .to_str()
                .unwrap()
                .to_string();
            let body = body_text(resp).await;
            assert_eq!(body, hdr);
            let child = TraceContext::parse_traceparent(&hdr).unwrap();
            assert_eq!(child.trace_id, parent.trace_id);
            assert_ne!(child.parent_id, parent.parent_id);
            assert!(current_trace_context().is_none());
        }));
    }
    for h in handles {
        h.await.unwrap();
    }
    assert_eq!(cfg.metrics().requests_in_flight.load(Ordering::Acquire), 0);
    assert_eq!(cfg.metrics().http_2xx.load(Ordering::Acquire), 16);

    // Dropping ActorHttpServerHandle without calling shutdown() must flip draining and abort cleanly.
    let server = ActorHttpServer::bind("127.0.0.1:0".parse().unwrap(), app, &cfg)
        .await
        .unwrap();
    let readiness = server.readiness();
    assert!(!readiness.is_draining());
    drop(server);
    assert!(readiness.is_draining());

    system.shutdown().await;
}

#[tokio::test]
async fn embeds_cleanly_into_existing_stateful_axum_app_without_route_collisions() {
    #[derive(Clone)]
    struct AppState {
        service_name: &'static str,
        obs: ActorObservabilityConfig,
        wallets: actors_tokio::ShardRegion<u64, WalletMsg>,
    }

    let system = ShardedSystem::builder(2)
        .name("existing-app")
        .start()
        .unwrap();
    let wallets = system
        .start_region(EntityConfig::default(), |_id: &u64| WalletActor {
            balance: 50,
        })
        .await
        .unwrap();
    let obs = ActorObservabilityConfig::new().with_sharded_observer(system.observer_handle());

    let state = AppState {
        service_name: "legacy-billing",
        obs: obs.clone(),
        wallets: wallets.clone(),
    };

    // Case 1: Existing stateful app ALREADY owns /healthz, /readyz, and /metrics;
    // it embeds check_readiness(), render_actor_metrics(), observer_route() at a
    // custom path, and calls ActorRouterExt methods BEFORE `.with_state(state)`.
    let existing_app: Router = Router::<AppState>::new()
        .route(
            "/healthz",
            get(|State(st): State<AppState>| async move {
                format!("legacy-ok:{}\n", st.service_name)
            }),
        )
        .route(
            "/readyz",
            get(|State(st): State<AppState>| async move {
                match st.obs.check_readiness() {
                    Ok(()) => (StatusCode::OK, String::from("legacy-ready\n")),
                    Err(reason) => (
                        StatusCode::SERVICE_UNAVAILABLE,
                        format!("legacy-unready:{reason}\n"),
                    ),
                }
            }),
        )
        .route(
            "/metrics",
            get(|State(st): State<AppState>| async move {
                let mut out = String::from("legacy_app_up 1\n");
                out.push_str(&st.obs.render_actor_metrics().await);
                (
                    StatusCode::OK,
                    [(header::CONTENT_TYPE, PROMETHEUS_CONTENT_TYPE)],
                    out,
                )
            }),
        )
        .route(
            "/legacy/balance/{id}",
            get(
                |State(st): State<AppState>,
                 actors_tokio::http::axum::extract::Path(id): actors_tokio::http::axum::extract::Path<u64>| async move {
                    let resp = st
                        .wallets
                        .ask_timeout(id, Duration::from_secs(2), |reply| WalletMsg::Get { reply })
                        .await?;
                    Ok::<_, ActorHttpError>(actors_tokio::http::axum::Json(resp))
                },
            ),
        )
        .route("/internal/actors/observer", observer_route(obs.clone()))
        .region_post_json(
            "/actors/wallets/{id}/credit",
            "id",
            wallets.clone(),
            Duration::from_secs(2),
            |s| s.parse::<u64>().map_err(|e| e.to_string()),
            |req: CreditReq, reply| WalletMsg::Credit {
                amount: req.amount,
                reply,
            },
        )
        .with_actor_tracing()
        .with_state(state.clone());

    // Existing /healthz stays untouched.
    let resp = existing_app
        .clone()
        .oneshot(Request::get("/healthz").body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(body_text(resp).await, "legacy-ok:legacy-billing\n");

    // Existing /readyz embeds check_readiness() and flips on drain.
    let resp = existing_app
        .clone()
        .oneshot(Request::get("/readyz").body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(body_text(resp).await, "legacy-ready\n");

    obs.readiness().set_draining();
    let resp = existing_app
        .clone()
        .oneshot(Request::get("/readyz").body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(body_text(resp).await, "legacy-unready:draining\n");
    obs.readiness().set_ready();

    // Credit via region_post_json mounted BEFORE .with_state(), then read from legacy State handler.
    let incoming = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";
    let resp = existing_app
        .clone()
        .oneshot(
            Request::post("/actors/wallets/7/credit")
                .header(header::CONTENT_TYPE, "application/json")
                .header(TRACEPARENT_HEADER, incoming)
                .body(Body::from(r#"{"amount":25}"#))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let credited: WalletResp = serde_json::from_str(&body_text(resp).await).unwrap();
    assert_eq!(credited.balance, 75);

    let resp = existing_app
        .clone()
        .oneshot(
            Request::get("/legacy/balance/7")
                .header(TRACEPARENT_HEADER, incoming)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let fetched: WalletResp = serde_json::from_str(&body_text(resp).await).unwrap();
    assert_eq!(fetched.balance, 75);
    assert!(
        fetched
            .traceparent
            .as_deref()
            .is_some_and(|t| t.contains("4bf92f3577b34da6a3ce929d0e0e4736"))
    );

    // Existing /metrics combines legacy metrics + actor metrics.
    let resp = existing_app
        .clone()
        .oneshot(Request::get("/metrics").body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let metrics_body = body_text(resp).await;
    assert!(metrics_body.contains("legacy_app_up 1"));
    assert!(metrics_body.contains("actors_tokio_active_entities"));

    // Cherry-picked observer_route works at a custom path.
    let resp = existing_app
        .oneshot(
            Request::get("/internal/actors/observer?format=json")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let obs_json: serde_json::Value = serde_json::from_str(&body_text(resp).await).unwrap();
    assert!(obs_json["active_entities"].as_u64().unwrap_or(0) >= 1);

    // Case 2: Calling with_actor_observability directly on Router<AppState> BEFORE .with_state().
    let full_stateful_app: Router = Router::<AppState>::new()
        .route(
            "/whoami",
            get(|State(st): State<AppState>| async move { st.service_name }),
        )
        .with_actor_observability(obs)
        .with_state(state);

    let resp = full_stateful_app
        .clone()
        .oneshot(Request::get("/whoami").body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(body_text(resp).await, "legacy-billing");

    let resp = full_stateful_app
        .oneshot(Request::get("/readyz").body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(body_text(resp).await, "ready\n");

    system.shutdown().await;
}

#[cfg(feature = "cluster-inspect")]
#[tokio::test]
async fn unified_cluster_inspect_endpoints_standalone_custom_prefix_and_dedicated_mode() {
    use actors_tokio::{
        AdminConfig, CLUSTER_INSPECT_SCHEMA_VERSION, ClusterInspectSnapshot, HealthInspect,
        cluster_inspect_router,
    };

    let system = ShardedSystem::builder(2)
        .name("tokio-inspect")
        .start()
        .unwrap();
    let _actor = system
        .spawn_on_shard(actors_tokio::ShardId::LOCAL, || WalletActor { balance: 42 })
        .await
        .unwrap();

    // 1) Default SharedPort prefix `/_glommio/{cluster,metrics,health}`.
    let cfg = ActorObservabilityConfig::new()
        .with_sharded_observer(system.observer_handle())
        .with_cluster_name("tokio-dev")
        .with_service_name("wallet-tokio")
        .with_az("eu-north-1b")
        .with_app_port(8080);
    let readiness = cfg.readiness();
    let app = Router::new().with_actor_observability(cfg);

    let resp = app
        .clone()
        .oneshot(
            Request::get("/_glommio/cluster")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let snap: ClusterInspectSnapshot =
        serde_json::from_str(&body_text(resp).await).expect("deserialize ClusterInspectSnapshot");
    assert_eq!(snap.schema_version, CLUSTER_INSPECT_SCHEMA_VERSION);
    assert_eq!(snap.cluster_name, "tokio-dev");
    assert_eq!(snap.runtime, "tokio");
    assert_eq!(snap.service_name, "wallet-tokio");
    assert_eq!(snap.nic_driver, "tokio");
    assert_eq!(snap.cores, 2);
    assert_eq!(snap.az, "eu-north-1b");
    assert_eq!(snap.admin_port, 8080);
    assert_eq!(snap.raft.role, "Standalone");
    let actors = snap.actors.as_ref().expect("actors telemetry present");
    assert!(actors.active_actors >= 1);
    assert_eq!(actors.shards, 2);

    let resp = app
        .clone()
        .oneshot(
            Request::get("/_glommio/metrics")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(
        resp.headers().get(header::CONTENT_TYPE).unwrap(),
        PROMETHEUS_CONTENT_TYPE
    );
    let prom = body_text(resp).await;
    assert!(prom.contains("glommio_actors_active_actors "));
    assert!(prom.contains("glommio_swim_members_alive 1\n"));

    let resp = app
        .clone()
        .oneshot(Request::get("/_glommio/health").body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let health: HealthInspect =
        serde_json::from_str(&body_text(resp).await).expect("deserialize HealthInspect");
    assert!(health.ok);
    assert_eq!(health.runtime, "tokio");
    assert_eq!(health.service_name, "wallet-tokio");

    readiness.set_draining();
    let resp = app
        .oneshot(Request::get("/_glommio/health").body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::SERVICE_UNAVAILABLE);
    let bad_health: HealthInspect = serde_json::from_str(&body_text(resp).await).unwrap();
    assert!(!bad_health.ok);

    // 2) Custom prefix `/ops/internal` and DedicatedPort isolation.
    let custom_cfg = ActorObservabilityConfig::new()
        .with_sharded_observer(system.observer_handle())
        .with_admin_config(AdminConfig::shared("/ops/internal"));
    let custom_app = Router::new().with_actor_observability(custom_cfg);
    let ok_custom = custom_app
        .clone()
        .oneshot(
            Request::get("/ops/internal/cluster")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(ok_custom.status(), StatusCode::OK);
    let missing_default = custom_app
        .oneshot(
            Request::get("/_glommio/cluster")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(missing_default.status(), StatusCode::NOT_FOUND);

    let dedicated_cfg = ActorObservabilityConfig::new()
        .with_sharded_observer(system.observer_handle())
        .with_admin_config(AdminConfig::dedicated(9644, "/_glommio"));
    let app_port_router = Router::new().with_actor_observability(dedicated_cfg.clone());
    let admin_port_router: Router = cluster_inspect_router(dedicated_cfg);
    assert_eq!(
        app_port_router
            .oneshot(
                Request::get("/_glommio/cluster")
                    .body(Body::empty())
                    .unwrap()
            )
            .await
            .unwrap()
            .status(),
        StatusCode::NOT_FOUND
    );
    assert_eq!(
        admin_port_router
            .oneshot(
                Request::get("/_glommio/cluster")
                    .body(Body::empty())
                    .unwrap()
            )
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );

    system.shutdown().await;
}

#[cfg(all(feature = "cluster", feature = "cluster-inspect"))]
#[tokio::test]
async fn unified_cluster_inspect_reports_raft_tablets_and_swim_members() {
    use actors_tokio::{
        ClusterConfig, ClusterInspectSnapshot, ClusterNode, NodeId, RaftClusterConfig,
    };

    let node_id = NodeId(3);
    let node = ClusterNode::start(
        ShardedSystem::builder(2)
            .name("tokio-cluster-inspect")
            .node(node_id),
        ClusterConfig::new(node_id, "127.0.0.1:0".parse().unwrap()),
    )
    .await
    .unwrap();
    let raft = node
        .start_raft_topology(RaftClusterConfig::new(8, &[(node_id, 2)]))
        .await
        .unwrap();

    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while raft.leader_id().is_none() {
        assert!(tokio::time::Instant::now() < deadline);
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    let cfg = ActorObservabilityConfig::new()
        .with_cluster_observer(node.observer_handle())
        .with_raft_topology(Arc::clone(&raft))
        .with_cluster_name("tokio-prod");
    let app = Router::new().with_actor_observability(cfg);

    let resp = app
        .clone()
        .oneshot(
            Request::get("/_glommio/cluster")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let snap: ClusterInspectSnapshot = serde_json::from_str(&body_text(resp).await).unwrap();
    assert_eq!(snap.cluster_name, "tokio-prod");
    assert_eq!(snap.runtime, "tokio");
    assert_eq!(snap.node_id, 3);
    assert_eq!(snap.raft.role, "Leader");
    assert_eq!(snap.raft.leader_id, Some(3));
    assert!(snap.raft.is_voter);
    assert_eq!(snap.num_tablets, 8);
    assert_eq!(snap.tablets.len(), 8);
    assert!(snap.members.iter().any(|m| m.node_id == 3 && m.status == "Alive"));
    assert_eq!(snap.actors.as_ref().unwrap().shards, 2);

    let prom_resp = app
        .oneshot(
            Request::get("/_glommio/metrics")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let prom = body_text(prom_resp).await;
    assert!(prom.contains("glommio_raft_is_leader 1\n"));
    assert!(prom.contains("glommio_tablets_owned 8\n"));

    node.shutdown().await;
}

#[tokio::test]
async fn portable_router_mounts_on_axum_preserving_headers_head_405_and_body_limits() {
    use std::sync::atomic::AtomicUsize;

    use actors_tokio::{
        http::http1_core::{
            HttpResponse as PortableHttpResponse, RouteContext, SendHttpFuture,
            SendPortableMiddleware, SendPortableNext, SendPortableRouter,
        },
        portable_router_to_axum,
    };

    struct TagMiddleware;
    impl SendPortableMiddleware<AtomicUsize> for TagMiddleware {
        fn handle<'a>(
            &'a self,
            ctx: RouteContext,
            state: &'a AtomicUsize,
            next: SendPortableNext<'a, AtomicUsize>,
        ) -> SendHttpFuture<'a> {
            Box::pin(async move {
                state.fetch_add(1, Ordering::Relaxed);
                let mut resp = next.run(ctx).await;
                let _ = resp.headers.try_insert("X-Portable", "tokio-axum");
                // Smuggled framing header must be stripped by bridge.
                let _ = resp.headers.try_insert("Content-Length", "99999");
                resp
            })
        }
    }

    let calls = Arc::new(AtomicUsize::new(0));
    let portable = Arc::new(
        SendPortableRouter::<AtomicUsize>::new()
            .layer(TagMiddleware)
            .get("/items/:id", |ctx, _st| async move {
                let id = ctx.param("id").unwrap_or("").to_owned();
                let q = ctx.query_param("view").unwrap_or("").to_owned();
                let req_id = ctx.header("x-request-id").unwrap_or("").to_owned();
                PortableHttpResponse::ok_text(format!("{id}:{q}:{req_id}"))
                    .try_with_appended_header("Set-Cookie", "k1=v1")
                    .unwrap()
                    .try_with_appended_header("Set-Cookie", "k2=v2")
                    .unwrap()
            })
            .post("/echo", |ctx, _st| async move {
                PortableHttpResponse::created_json(ctx.body().to_vec())
            })
            .get("/static/*path", |ctx, _st| async move {
                let p = ctx.param("path").unwrap_or("").to_owned();
                PortableHttpResponse::ok_text(p)
            }),
    );

    let app = portable_router_to_axum(portable, Arc::clone(&calls), 32).with_actor_tracing();

    // Param + query + request header + multi-value response headers + outer ActorTraceLayer.
    let resp = app
        .clone()
        .oneshot(
            Request::get("/items/42?view=full")
                .header("x-request-id", "req-9")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(
        resp.headers().get("x-portable").unwrap().to_str().unwrap(),
        "tokio-axum"
    );
    assert!(resp.headers().get(TRACEPARENT_HEADER).is_some());
    assert_ne!(
        resp.headers()
            .get(header::CONTENT_LENGTH)
            .and_then(|v| v.to_str().ok()),
        Some("99999")
    );
    let cookies: Vec<&str> = resp
        .headers()
        .get_all(header::SET_COOKIE)
        .iter()
        .map(|v| v.to_str().unwrap())
        .collect();
    assert_eq!(cookies, vec!["k1=v1", "k2=v2"]);
    assert_eq!(body_text(resp).await, "42:full:req-9");

    // Automatic HEAD fallback strips body cleanly.
    let head = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::HEAD)
                .uri("/static/a/b/c.js")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(head.status(), StatusCode::OK);
    assert_eq!(body_text(head).await, "");

    // 405 Method Not Allowed carries Allow header.
    let bad_method = app
        .clone()
        .oneshot(
            Request::delete("/items/42")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(bad_method.status(), StatusCode::METHOD_NOT_ALLOWED);
    let allow = bad_method
        .headers()
        .get(header::ALLOW)
        .unwrap()
        .to_str()
        .unwrap();
    assert!(allow.contains("GET") && allow.contains("HEAD"));

    // Bounded POST body succeeds under limit and fails with 413 over limit.
    let ok_post = app
        .clone()
        .oneshot(
            Request::post("/echo")
                .body(Body::from(r#"{"ok":true}"#))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(ok_post.status(), StatusCode::CREATED);
    assert_eq!(body_text(ok_post).await, r#"{"ok":true}"#);

    let too_big = app
        .oneshot(
            Request::post("/echo")
                .body(Body::from(vec![b'z'; 64]))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(too_big.status(), StatusCode::PAYLOAD_TOO_LARGE);
    assert_eq!(calls.load(Ordering::Relaxed), 3);
}
