//! Thin Axum / Hyper HTTP ingress and observability helpers for `actors-tokio`.
//!
//! Enabled via the opt-in `http` Cargo feature (`actors-tokio = { features = ["http"] }`),
//! keeping zero HTTP dependencies in default builds. Provides:
//!
//! - **W3C Trace Context propagation** ([`ActorTraceLayer`], [`ExtractedTrace`],
//!   [`extract_or_new_trace_context`], [`inject_traceparent_header`]): extracts incoming
//!   `traceparent` headers using `actor-core`'s byte-safe parser, installs a child (or fresh
//!   root) [`TraceContext`] across every poll of the handler future (safe across Tokio
//!   work-stealing thread migrations), and echoes `traceparent` on HTTP responses.
//! - **Kubernetes & Prometheus observability** ([`ActorObservabilityConfig`],
//!   [`observability_router`], [`IngressMetrics`], [`IngressMetricsLayer`],
//!   [`ReadinessState`]): ready-to-mount `GET /healthz`, `GET /readyz` (drain, optional
//!   Raft leader quorum, minimum cluster nodes, and custom readiness predicate),
//!   `GET /metrics` (Prometheus text exposition `0.0.4`), and `GET /observer` (plain text or
//!   JSON Erlang `:observer` snapshots bounded by timeout and top-entry clamping).
//! - **Actor & `ShardRegion` Axum helpers** ([`ActorRouterExt`], [`ActorHttpError`],
//!   [`IntoHttpError`]): canonical HTTP status mappings (`400`, `429`, `500`, `503`, `504`)
//!   and one-line JSON routes over [`ActorRef`] and [`ShardRegion`].
//! - **Graceful server launcher** ([`ActorHttpServer`], [`ActorHttpServerHandle`]): binds
//!   or serves an Axum [`Router`] with readiness-flipping graceful drain.

use core::{
    fmt::{self, Write as _},
    future::{Future, poll_fn},
    hash::Hash,
    pin::{Pin, pin},
    task::{Context, Poll},
    time::Duration,
};
use std::{
    collections::HashMap,
    io,
    net::SocketAddr,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
    },
    time::{Instant as StdInstant, SystemTime, UNIX_EPOCH},
};

use ::http::{HeaderMap, Method, Request, Response, StatusCode, header};
use actor_core::{
    AskError, CodecError, MAX_OBSERVER_TOP_ENTRIES, Partitioner, ReplyTo, SendError, TraceContext,
    TrySendError,
};
use axum::{
    Json, Router,
    body::Body,
    extract::{FromRequestParts, Path, Query},
    response::IntoResponse,
    routing::{MethodFilter, MethodRouter, get, on, post},
};
use hyper::service::service_fn;
use hyper_util::{
    rt::{TokioExecutor, TokioIo},
    server::{conn::auto::Builder as AutoConnBuilder, graceful::GracefulShutdown},
};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use tokio::{net::TcpListener, sync::watch, task::JoinHandle};
use tower_layer::Layer;
use tower_service::Service;

use crate::{
    actor_ref::ActorRef,
    sharded::ShardedObserverHandle,
    sharding::{ShardRegion, ShardTransport},
};

#[cfg(feature = "cluster")]
use crate::remote::{ClusterError, ClusterObserverHandle, RaftTopologyProvider};

/// Re-export of the [`::http`] crate used for methods, headers, and status codes.
pub use ::http as http_types;
/// Re-export of the [`axum`] crate used by this integration layer.
pub use axum;
/// Re-export of the Tier 0 `#![no_std]` [`http1_core`] crate for portable HTTP routers
/// and request/response value types.
pub use http1_core;
/// Re-export of the Tier 0 [`glommio_cluster_inspect`] schema and Prometheus formatter
/// (enabled via the opt-in `cluster-inspect` Cargo feature).
#[cfg(feature = "cluster-inspect")]
pub use glommio_cluster_inspect::{
    self, ActorInspectState, AdminConfig, AdminMode, AdminRoute, CLUSTER_INSPECT_SCHEMA_VERSION,
    ClusterEventInspect, ClusterInspectSnapshot, DEFAULT_ADMIN_PORT, DEFAULT_ADMIN_PREFIX,
    HealthInspect, NvmeInspect, RaftInspectState, S3ActivityInspect, SwimMemberInspect,
    TabletInspect, format_prometheus_metrics,
};

pub use trace_core::{
    TRACEPARENT_HEADER, extract_or_new_trace_context, fresh_trace_context,
    inject_traceparent_header,
};

/// Canonical Prometheus text exposition format `Content-Type` header value.
pub const PROMETHEUS_CONTENT_TYPE: &str = "text/plain; version=0.0.4; charset=utf-8";

const LATENCY_BUCKET_BOUNDS_US: [u64; 6] = [1_000, 5_000, 25_000, 100_000, 500_000, 2_500_000];
const DEFAULT_OBSERVER_TOP_ENTRIES: usize = 16;
const DEFAULT_OBSERVER_TIMEOUT: Duration = Duration::from_secs(2);

/// Axum request-parts extractor returning the active W3C [`TraceContext`].
///
/// When [`ActorTraceLayer`] is attached to the router, returns the exact [`TraceContext`]
/// already installed for this request; otherwise extracts or creates one from the request
/// headers via [`extract_or_new_trace_context`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ExtractedTrace(pub TraceContext);

impl<S> FromRequestParts<S> for ExtractedTrace
where
    S: Send + Sync,
{
    type Rejection = core::convert::Infallible;

    async fn from_request_parts(
        parts: &mut ::http::request::Parts,
        _state: &S,
    ) -> Result<Self, Self::Rejection> {
        if let Some(trace) = parts.extensions.get::<TraceContext>().copied() {
            return Ok(Self(trace));
        }
        Ok(Self(extract_or_new_trace_context(&parts.headers)))
    }
}

/// Tower/Axum middleware layer propagating every incoming HTTP request's W3C `traceparent`
/// into `actor-core`'s ambient [`actor_core::current_trace_context`] scope across local
/// shards and remote cluster hops, and injecting `traceparent` onto outgoing HTTP responses.
///
/// Safe on Tokio's work-stealing multi-thread runtime: `actor_core::with_trace_context`
/// enters and restores thread-local state around every individual `poll`, never holding a
/// guard across `.await` points.
#[derive(Clone, Copy, Debug, Default)]
pub struct ActorTraceLayer;

impl<S> Layer<S> for ActorTraceLayer {
    type Service = ActorTraceService<S>;

    fn layer(&self, inner: S) -> Self::Service {
        ActorTraceService { inner }
    }
}

/// Service wrapper produced by [`ActorTraceLayer`].
#[derive(Clone, Debug)]
pub struct ActorTraceService<S> {
    inner: S,
}

impl<S, ReqBody, ResBody> Service<Request<ReqBody>> for ActorTraceService<S>
where
    S: Service<Request<ReqBody>, Response = Response<ResBody>>,
    S::Future: Send + 'static,
    S::Error: Send + 'static,
    ResBody: Send + 'static,
{
    type Response = Response<ResBody>;
    type Error = S::Error;
    type Future = Pin<Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send>>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.inner.poll_ready(cx)
    }

    fn call(&mut self, mut req: Request<ReqBody>) -> Self::Future {
        let trace = extract_or_new_trace_context(req.headers());
        req.extensions_mut().insert(trace);
        let fut = {
            let _guard = actor_core::enter_trace_context(Some(trace));
            self.inner.call(req)
        };
        Box::pin(actor_core::with_trace_context(Some(trace), async move {
            let mut resp = fut.await?;
            if !resp.headers().contains_key(TRACEPARENT_HEADER) {
                inject_traceparent_header(resp.headers_mut(), trace);
            }
            Ok(resp)
        }))
    }
}

/// Lock-free atomic HTTP ingress telemetry counters and latency histogram.
#[derive(Debug, Default)]
pub struct IngressMetrics {
    /// Currently executing HTTP requests.
    pub requests_in_flight: AtomicUsize,
    /// Total HTTP requests completed.
    pub requests_total: AtomicU64,
    /// Total HTTP `2xx` responses.
    pub http_2xx: AtomicU64,
    /// Total HTTP `4xx` responses.
    pub http_4xx: AtomicU64,
    /// Total HTTP `5xx` responses.
    pub http_5xx: AtomicU64,
    latency_buckets: [AtomicU64; 6],
    latency_count: AtomicU64,
    latency_sum_us: AtomicU64,
}

impl IngressMetrics {
    /// Records completion of one HTTP request with its response status code and latency in microseconds.
    pub fn record_request(&self, status_code: u16, latency_us: u64) {
        self.requests_total.fetch_add(1, Ordering::Relaxed);
        match status_code {
            200..=299 => {
                self.http_2xx.fetch_add(1, Ordering::Relaxed);
            }
            400..=499 => {
                self.http_4xx.fetch_add(1, Ordering::Relaxed);
            }
            500..=599 => {
                self.http_5xx.fetch_add(1, Ordering::Relaxed);
            }
            _ => {}
        }
        self.latency_count.fetch_add(1, Ordering::Relaxed);
        self.latency_sum_us.fetch_add(latency_us, Ordering::Relaxed);
        for (i, &bound) in LATENCY_BUCKET_BOUNDS_US.iter().enumerate() {
            if latency_us <= bound {
                self.latency_buckets[i].fetch_add(1, Ordering::Relaxed);
            }
        }
    }

    /// Renders Prometheus text exposition (`text/plain; version=0.0.4`) with optional
    /// domain-specific Prometheus metric text appended cleanly.
    pub fn render_prometheus(&self, extra_prometheus: Option<&str>) -> String {
        let mut out = String::with_capacity(2048);
        let _ = writeln!(
            out,
            "# HELP actors_tokio_ingress_requests_in_flight In-flight HTTP requests\n\
             # TYPE actors_tokio_ingress_requests_in_flight gauge\n\
             actors_tokio_ingress_requests_in_flight {}\n\
             # HELP actors_tokio_ingress_requests_total Total HTTP requests completed\n\
             # TYPE actors_tokio_ingress_requests_total counter\n\
             actors_tokio_ingress_requests_total {}\n\
             # HELP actors_tokio_ingress_http_responses_total HTTP responses by status class\n\
             # TYPE actors_tokio_ingress_http_responses_total counter\n\
             actors_tokio_ingress_http_responses_total{{class=\"2xx\"}} {}\n\
             actors_tokio_ingress_http_responses_total{{class=\"4xx\"}} {}\n\
             actors_tokio_ingress_http_responses_total{{class=\"5xx\"}} {}",
            self.requests_in_flight.load(Ordering::Relaxed),
            self.requests_total.load(Ordering::Relaxed),
            self.http_2xx.load(Ordering::Relaxed),
            self.http_4xx.load(Ordering::Relaxed),
            self.http_5xx.load(Ordering::Relaxed),
        );

        let count = self.latency_count.load(Ordering::Relaxed);
        let sum_sec = (self.latency_sum_us.load(Ordering::Relaxed) as f64) / 1_000_000.0;
        let _ = writeln!(
            out,
            "# HELP actors_tokio_ingress_request_duration_seconds HTTP request latency histogram\n\
             # TYPE actors_tokio_ingress_request_duration_seconds histogram"
        );
        let labels = ["0.001", "0.005", "0.025", "0.1", "0.5", "2.5"];
        for (i, label) in labels.iter().enumerate() {
            let _ = writeln!(
                out,
                "actors_tokio_ingress_request_duration_seconds_bucket{{le=\"{label}\"}} {}",
                self.latency_buckets[i].load(Ordering::Relaxed)
            );
        }
        let _ = writeln!(
            out,
            "actors_tokio_ingress_request_duration_seconds_bucket{{le=\"+Inf\"}} {count}\n\
             actors_tokio_ingress_request_duration_seconds_sum {sum_sec:.6}\n\
             actors_tokio_ingress_request_duration_seconds_count {count}"
        );

        if let Some(extra) = extra_prometheus
            && !extra.is_empty()
        {
            out.push_str(extra);
            if !extra.ends_with('\n') {
                out.push('\n');
            }
        }

        out
    }
}

struct InFlightGuard {
    metrics: Arc<IngressMetrics>,
}

impl InFlightGuard {
    #[inline]
    fn enter(metrics: Arc<IngressMetrics>) -> Self {
        metrics.requests_in_flight.fetch_add(1, Ordering::Relaxed);
        Self { metrics }
    }
}

impl Drop for InFlightGuard {
    #[inline]
    fn drop(&mut self) {
        self.metrics
            .requests_in_flight
            .fetch_sub(1, Ordering::Relaxed);
    }
}

/// Tower/Axum middleware layer recording in-flight requests, status classes, and latency
/// into an [`IngressMetrics`] handle.
///
/// Uses an RAII guard so dropped or cancelled request futures always decrement
/// `requests_in_flight`.
#[derive(Clone, Debug)]
pub struct IngressMetricsLayer {
    metrics: Arc<IngressMetrics>,
}

impl IngressMetricsLayer {
    /// Creates a new [`IngressMetricsLayer`] recording into `metrics`.
    pub fn new(metrics: Arc<IngressMetrics>) -> Self {
        Self { metrics }
    }
}

impl<S> Layer<S> for IngressMetricsLayer {
    type Service = IngressMetricsService<S>;

    fn layer(&self, inner: S) -> Self::Service {
        IngressMetricsService {
            inner,
            metrics: Arc::clone(&self.metrics),
        }
    }
}

/// Service wrapper produced by [`IngressMetricsLayer`].
#[derive(Clone, Debug)]
pub struct IngressMetricsService<S> {
    inner: S,
    metrics: Arc<IngressMetrics>,
}

impl<S, ReqBody, ResBody> Service<Request<ReqBody>> for IngressMetricsService<S>
where
    S: Service<Request<ReqBody>, Response = Response<ResBody>>,
    S::Future: Send + 'static,
    S::Error: Send + 'static,
    ResBody: Send + 'static,
{
    type Response = Response<ResBody>;
    type Error = S::Error;
    type Future = Pin<Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send>>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.inner.poll_ready(cx)
    }

    fn call(&mut self, req: Request<ReqBody>) -> Self::Future {
        let start = StdInstant::now();
        let guard = InFlightGuard::enter(Arc::clone(&self.metrics));
        let fut = self.inner.call(req);
        Box::pin(async move {
            let res = fut.await;
            let elapsed_us = u64::try_from(start.elapsed().as_micros()).unwrap_or(u64::MAX);
            if let Ok(ref resp) = res {
                guard
                    .metrics
                    .record_request(resp.status().as_u16(), elapsed_us);
            }
            drop(guard);
            res
        })
    }
}

/// Shared readiness and drain state toggled automatically during [`ActorHttpServerHandle::shutdown`].
#[derive(Debug, Default)]
pub struct ReadinessState {
    draining: AtomicBool,
}

impl ReadinessState {
    /// Creates a new [`ReadinessState`] starting in the ready (non-draining) state.
    pub fn new() -> Self {
        Self {
            draining: AtomicBool::new(false),
        }
    }

    /// Marks the server as draining so `GET /readyz` immediately flips to `503 Service Unavailable`.
    #[inline]
    pub fn set_draining(&self) {
        self.draining.store(true, Ordering::SeqCst);
    }

    /// Clears the draining flag so `GET /readyz` resumes reporting readiness.
    #[inline]
    pub fn set_ready(&self) {
        self.draining.store(false, Ordering::SeqCst);
    }

    /// Returns `true` once graceful shutdown / draining has begun.
    #[inline]
    pub fn is_draining(&self) -> bool {
        self.draining.load(Ordering::SeqCst)
    }
}

/// Structured HTTP error returned by actor and region Axum handlers.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ActorHttpError {
    status: StatusCode,
    message: String,
}

impl ActorHttpError {
    /// Creates an [`ActorHttpError`] with an explicit HTTP [`StatusCode`] and message.
    pub fn new(status: StatusCode, message: impl Into<String>) -> Self {
        Self {
            status,
            message: message.into(),
        }
    }

    /// Creates a `400 Bad Request` error.
    pub fn bad_request(message: impl Into<String>) -> Self {
        Self::new(StatusCode::BAD_REQUEST, message)
    }

    /// Creates a `404 Not Found` error.
    pub fn not_found(message: impl Into<String>) -> Self {
        Self::new(StatusCode::NOT_FOUND, message)
    }

    /// Creates a `429 Too Many Requests` error.
    pub fn too_many_requests(message: impl Into<String>) -> Self {
        Self::new(StatusCode::TOO_MANY_REQUESTS, message)
    }

    /// Creates a `500 Internal Server Error` error.
    pub fn internal(message: impl Into<String>) -> Self {
        Self::new(StatusCode::INTERNAL_SERVER_ERROR, message)
    }

    /// Creates a `503 Service Unavailable` error.
    pub fn service_unavailable(message: impl Into<String>) -> Self {
        Self::new(StatusCode::SERVICE_UNAVAILABLE, message)
    }

    /// Creates a `504 Gateway Timeout` error.
    pub fn gateway_timeout(message: impl Into<String>) -> Self {
        Self::new(StatusCode::GATEWAY_TIMEOUT, message)
    }

    /// Returns the HTTP [`StatusCode`] for this error.
    #[inline]
    pub const fn status(&self) -> StatusCode {
        self.status
    }

    /// Returns the human-readable error message.
    #[inline]
    pub fn message(&self) -> &str {
        &self.message
    }
}

impl fmt::Display for ActorHttpError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}: {}", self.status, self.message)
    }
}

impl std::error::Error for ActorHttpError {}

#[derive(Serialize)]
struct ErrorBody {
    error: String,
}

impl IntoResponse for ActorHttpError {
    fn into_response(self) -> axum::response::Response {
        (
            self.status,
            Json(ErrorBody {
                error: self.message,
            }),
        )
            .into_response()
    }
}

/// Maps `actors-tokio` and cluster errors into structured HTTP [`ActorHttpError`] responses.
pub trait IntoHttpError {
    /// Converts this error into an [`ActorHttpError`].
    fn into_http_error(self) -> ActorHttpError;
}

impl IntoHttpError for AskError {
    fn into_http_error(self) -> ActorHttpError {
        match self {
            AskError::TimedOut(dur) => {
                ActorHttpError::gateway_timeout(format!("actor timed out after {dur:?}"))
            }
            AskError::Full => ActorHttpError::too_many_requests("actor mailbox is full"),
            AskError::Closed => {
                ActorHttpError::service_unavailable("target actor stopped before replying")
            }
        }
    }
}

impl<M> IntoHttpError for SendError<M> {
    fn into_http_error(self) -> ActorHttpError {
        match self {
            SendError::Closed(_) => {
                ActorHttpError::service_unavailable("target actor mailbox closed")
            }
            SendError::Unavailable => {
                ActorHttpError::service_unavailable("remote actor transport unavailable")
            }
        }
    }
}

impl<M> IntoHttpError for TrySendError<M> {
    fn into_http_error(self) -> ActorHttpError {
        match self {
            TrySendError::Full(_) => ActorHttpError::too_many_requests("actor mailbox is full"),
            TrySendError::Closed(_) => {
                ActorHttpError::service_unavailable("target actor mailbox closed")
            }
            TrySendError::Unavailable => {
                ActorHttpError::service_unavailable("remote actor transport unavailable")
            }
        }
    }
}

impl IntoHttpError for CodecError {
    fn into_http_error(self) -> ActorHttpError {
        ActorHttpError::bad_request(format!("codec error: {self}"))
    }
}

#[cfg(feature = "cluster")]
impl IntoHttpError for ClusterError {
    fn into_http_error(self) -> ActorHttpError {
        match self {
            ClusterError::InvalidConfig(msg) => ActorHttpError::bad_request(msg),
            ClusterError::Closed => ActorHttpError::service_unavailable("cluster node closed"),
            ClusterError::Io(io_err)
                if io_err.kind() == crate::remote::ClusterIoErrorKind::TimedOut =>
            {
                ActorHttpError::gateway_timeout(io_err.to_string())
            }
            ClusterError::Io(io_err) => ActorHttpError::service_unavailable(io_err.to_string()),
            ClusterError::Runtime(msg) => ActorHttpError::internal(msg),
            ClusterError::Policy(violation) => {
                ActorHttpError::new(StatusCode::FORBIDDEN, violation.to_string())
            }
        }
    }
}

impl From<AskError> for ActorHttpError {
    fn from(err: AskError) -> Self {
        err.into_http_error()
    }
}

impl<M> From<SendError<M>> for ActorHttpError {
    fn from(err: SendError<M>) -> Self {
        err.into_http_error()
    }
}

impl<M> From<TrySendError<M>> for ActorHttpError {
    fn from(err: TrySendError<M>) -> Self {
        err.into_http_error()
    }
}

impl From<CodecError> for ActorHttpError {
    fn from(err: CodecError) -> Self {
        err.into_http_error()
    }
}

#[cfg(feature = "cluster")]
impl From<ClusterError> for ActorHttpError {
    fn from(err: ClusterError) -> Self {
        err.into_http_error()
    }
}

/// Custom readiness probe callback returning `Ok(())` when ready or `Err(reason)` when unready.
pub type ReadinessCheckFn = Arc<dyn Fn() -> Result<(), String> + Send + Sync>;

/// Optional async callback appending custom Prometheus metrics to `GET /metrics`.
pub type ExtraMetricsFn =
    Arc<dyn Fn() -> Pin<Box<dyn Future<Output = String> + Send>> + Send + Sync>;

/// Actor & cluster-aware observability configuration backing `GET /healthz`, `GET /readyz`,
/// `GET /metrics`, and `GET /observer`.
#[derive(Clone)]
pub struct ActorObservabilityConfig {
    /// Optional [`ShardedObserverHandle`] for actor Prometheus metrics and `/observer`.
    pub sharded_observer: Option<ShardedObserverHandle>,
    /// Optional [`ClusterObserverHandle`] for cluster readiness, metrics, and `/observer`.
    #[cfg(feature = "cluster")]
    pub cluster_observer: Option<ClusterObserverHandle>,
    /// Optional [`RaftTopologyProvider`] verified by `/readyz` for leader quorum.
    #[cfg(feature = "cluster")]
    pub raft_topology: Option<Arc<RaftTopologyProvider>>,
    /// Minimum total live cluster nodes (including self) required for `/readyz` (`0` = no check).
    pub min_cluster_nodes: usize,
    /// Maximum top mailboxes/entities returned by `/observer` (default: 16).
    pub observer_top_entries: usize,
    /// Timeout applied to `/observer` and `/metrics` shard snapshots (default: 2s).
    pub observer_timeout: Duration,
    /// Optional custom readiness predicate evaluated on every `GET /readyz`.
    pub readiness_check: Option<ReadinessCheckFn>,
    /// Optional async callback appending domain-specific Prometheus metrics to `GET /metrics`.
    pub extra_metrics: Option<ExtraMetricsFn>,
    /// Shared HTTP ingress metrics handle.
    pub metrics: Arc<IngressMetrics>,
    /// Shared readiness/drain state.
    pub readiness: Arc<ReadinessState>,
    /// Configurable admin placement and URL prefix for unified cluster inspection endpoints
    /// (default: `AdminConfig::shared("/_glommio")`).
    #[cfg(feature = "cluster-inspect")]
    pub admin_config: AdminConfig,
    /// Logical cluster name exported in [`ClusterInspectSnapshot`] (empty falls back to
    /// `"cluster-<cluster_id>"` when clustered or `"standalone"` otherwise).
    #[cfg(feature = "cluster-inspect")]
    pub cluster_name: String,
    /// Hosted service name exported in [`ClusterInspectSnapshot`] (default: `"actors-tokio"`).
    #[cfg(feature = "cluster-inspect")]
    pub service_name: String,
    /// Availability zone or environment label exported in [`ClusterInspectSnapshot`].
    #[cfg(feature = "cluster-inspect")]
    pub az: String,
    /// Advertised IPv4/host string exported in [`ClusterInspectSnapshot`].
    #[cfg(feature = "cluster-inspect")]
    pub advertised_ip: String,
    /// Advertised application HTTP port exported in [`ClusterInspectSnapshot`].
    #[cfg(feature = "cluster-inspect")]
    pub app_port: u16,
    /// Monotonic boot timestamp used for `uptime_ms` in [`ClusterInspectSnapshot`].
    #[cfg(feature = "cluster-inspect")]
    pub started_at: StdInstant,
}

impl Default for ActorObservabilityConfig {
    fn default() -> Self {
        Self::new()
    }
}

impl fmt::Debug for ActorObservabilityConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut s = f.debug_struct("ActorObservabilityConfig");
        s.field("has_sharded_observer", &self.sharded_observer.is_some());
        #[cfg(feature = "cluster")]
        {
            s.field("has_cluster_observer", &self.cluster_observer.is_some());
            s.field("has_raft_topology", &self.raft_topology.is_some());
        }
        #[cfg(feature = "cluster-inspect")]
        {
            s.field("admin_config", &self.admin_config)
                .field("cluster_name", &self.cluster_name)
                .field("service_name", &self.service_name)
                .field("az", &self.az)
                .field("advertised_ip", &self.advertised_ip)
                .field("app_port", &self.app_port);
        }
        s.field("min_cluster_nodes", &self.min_cluster_nodes)
            .field("observer_top_entries", &self.observer_top_entries)
            .field("observer_timeout", &self.observer_timeout)
            .field("has_readiness_check", &self.readiness_check.is_some())
            .field("has_extra_metrics", &self.extra_metrics.is_some())
            .finish()
    }
}

impl ActorObservabilityConfig {
    /// Creates a new [`ActorObservabilityConfig`] with fresh metrics and readiness handles.
    pub fn new() -> Self {
        Self {
            sharded_observer: None,
            #[cfg(feature = "cluster")]
            cluster_observer: None,
            #[cfg(feature = "cluster")]
            raft_topology: None,
            min_cluster_nodes: 0,
            observer_top_entries: DEFAULT_OBSERVER_TOP_ENTRIES,
            observer_timeout: DEFAULT_OBSERVER_TIMEOUT,
            readiness_check: None,
            extra_metrics: None,
            metrics: Arc::new(IngressMetrics::default()),
            readiness: Arc::new(ReadinessState::new()),
            #[cfg(feature = "cluster-inspect")]
            admin_config: AdminConfig::shared(DEFAULT_ADMIN_PREFIX),
            #[cfg(feature = "cluster-inspect")]
            cluster_name: String::new(),
            #[cfg(feature = "cluster-inspect")]
            service_name: String::from("actors-tokio"),
            #[cfg(feature = "cluster-inspect")]
            az: String::from("linux"),
            #[cfg(feature = "cluster-inspect")]
            advertised_ip: String::from("127.0.0.1"),
            #[cfg(feature = "cluster-inspect")]
            app_port: 0,
            #[cfg(feature = "cluster-inspect")]
            started_at: StdInstant::now(),
        }
    }

    /// Attaches a [`ShardedObserverHandle`] for `/metrics` and `/observer`.
    #[must_use]
    pub fn with_sharded_observer(mut self, handle: ShardedObserverHandle) -> Self {
        self.sharded_observer = Some(handle);
        self
    }

    /// Attaches a [`ClusterObserverHandle`] for `/readyz`, `/metrics`, and `/observer`.
    #[cfg(feature = "cluster")]
    #[must_use]
    pub fn with_cluster_observer(mut self, handle: ClusterObserverHandle) -> Self {
        self.cluster_observer = Some(handle);
        self
    }

    /// Attaches a [`RaftTopologyProvider`] so `/readyz` requires an elected leader.
    #[cfg(feature = "cluster")]
    #[must_use]
    pub fn with_raft_topology(mut self, raft: Arc<RaftTopologyProvider>) -> Self {
        self.raft_topology = Some(raft);
        self
    }

    /// Requires at least `min_nodes` reachable cluster nodes (including self) for `/readyz`.
    #[must_use]
    pub const fn with_min_cluster_nodes(mut self, min_nodes: usize) -> Self {
        self.min_cluster_nodes = min_nodes;
        self
    }

    /// Sets the default number of top mailboxes/entities returned by `/observer`
    /// (clamped to `1..=MAX_OBSERVER_TOP_ENTRIES`).
    #[must_use]
    pub const fn with_observer_top_entries(mut self, top_entries: usize) -> Self {
        self.observer_top_entries = top_entries;
        self
    }

    /// Sets the maximum time `/observer` and `/metrics` wait for shard snapshots.
    #[must_use]
    pub const fn with_observer_timeout(mut self, timeout: Duration) -> Self {
        self.observer_timeout = timeout;
        self
    }

    /// Attaches a custom readiness predicate evaluated on every `GET /readyz`.
    #[must_use]
    pub fn with_readiness_check(
        mut self,
        check: impl Fn() -> Result<(), String> + Send + Sync + 'static,
    ) -> Self {
        self.readiness_check = Some(Arc::new(check));
        self
    }

    /// Attaches an async callback appending domain-specific Prometheus metrics to `GET /metrics`.
    #[must_use]
    pub fn with_extra_metrics<F, Fut>(mut self, f: F) -> Self
    where
        F: Fn() -> Fut + Send + Sync + 'static,
        Fut: Future<Output = String> + Send + 'static,
    {
        self.extra_metrics = Some(Arc::new(move || Box::pin(f())));
        self
    }

    /// Shares an existing [`IngressMetrics`] handle with this config.
    #[must_use]
    pub fn with_metrics(mut self, metrics: Arc<IngressMetrics>) -> Self {
        self.metrics = metrics;
        self
    }

    /// Shares an existing [`ReadinessState`] handle with this config.
    #[must_use]
    pub fn with_readiness(mut self, readiness: Arc<ReadinessState>) -> Self {
        self.readiness = readiness;
        self
    }

    /// Configures placement and path prefix for the unified [`glommio_cluster_inspect`]
    /// admin endpoints (`<prefix>/cluster`, `<prefix>/metrics`, `<prefix>/health`).
    #[cfg(feature = "cluster-inspect")]
    #[must_use]
    pub fn with_admin_config(mut self, admin_config: AdminConfig) -> Self {
        self.admin_config = admin_config;
        self
    }

    /// Sets the logical cluster name reported in [`ClusterInspectSnapshot`].
    #[cfg(feature = "cluster-inspect")]
    #[must_use]
    pub fn with_cluster_name(mut self, cluster_name: impl Into<String>) -> Self {
        self.cluster_name = cluster_name.into();
        self
    }

    /// Sets the hosted service name reported in [`ClusterInspectSnapshot`].
    #[cfg(feature = "cluster-inspect")]
    #[must_use]
    pub fn with_service_name(mut self, service_name: impl Into<String>) -> Self {
        self.service_name = service_name.into();
        self
    }

    /// Sets the availability zone / environment label reported in [`ClusterInspectSnapshot`].
    #[cfg(feature = "cluster-inspect")]
    #[must_use]
    pub fn with_az(mut self, az: impl Into<String>) -> Self {
        self.az = az.into();
        self
    }

    /// Sets the advertised IPv4/host label reported in [`ClusterInspectSnapshot`].
    #[cfg(feature = "cluster-inspect")]
    #[must_use]
    pub fn with_advertised_ip(mut self, advertised_ip: impl Into<String>) -> Self {
        self.advertised_ip = advertised_ip.into();
        self
    }

    /// Sets the advertised application HTTP port reported in [`ClusterInspectSnapshot`].
    #[cfg(feature = "cluster-inspect")]
    #[must_use]
    pub const fn with_app_port(mut self, app_port: u16) -> Self {
        self.app_port = app_port;
        self
    }

    /// Builds a unified [`ClusterInspectSnapshot`] consumable by `glommio-cluster-observer`
    /// and Prometheus scrapers identically across bare-metal, Linux `io_uring`, and Tokio nodes.
    #[cfg(feature = "cluster-inspect")]
    pub async fn build_cluster_inspect_snapshot(&self) -> ClusterInspectSnapshot {
        let uptime_ms = u64::try_from(self.started_at.elapsed().as_millis()).unwrap_or(u64::MAX);
        let unix_secs = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |d| d.as_secs());
        let admin_port = self.admin_config.effective_port(self.app_port).unwrap_or(0);
        let admin_prefix = self.admin_config.prefix.clone();
        let app_requests = self.metrics.requests_total.load(Ordering::Relaxed);
        let service_name = if self.service_name.is_empty() {
            String::from("actors-tokio")
        } else {
            self.service_name.clone()
        };
        let timeout = self.observer_timeout;

        let mut node_id: u32 = 0;
        #[cfg_attr(not(feature = "cluster"), allow(unused_mut))]
        let mut node_epoch: u64 = 0;
        let mut cluster_name = self.cluster_name.clone();
        let mut cores: u16 = 1;
        #[cfg_attr(not(feature = "cluster"), allow(unused_mut))]
        let mut topology_epoch: u64 = 0;
        let mut raft_state = RaftInspectState {
            role: String::from("Standalone"),
            term: 0,
            leader_id: None,
            commit_index: 0,
            last_applied: 0,
            snapshot_index: 0,
            voters: Vec::new(),
            is_voter: true,
            awaiting_snapshot: false,
        };
        let mut members: Vec<SwimMemberInspect> = Vec::new();
        #[cfg_attr(not(feature = "cluster"), allow(unused_mut))]
        let mut tablets: Vec<TabletInspect> = Vec::new();
        let mut actors: Option<ActorInspectState> = None;
        #[cfg_attr(not(feature = "cluster"), allow(unused_mut))]
        let mut captured_system = false;

        #[cfg(feature = "cluster")]
        if let Some(ref cluster) = self.cluster_observer
            && let Ok(Ok(snap)) = tokio::time::timeout(timeout, cluster.observer_snapshot(4)).await
        {
            captured_system = true;
            node_id = snap.node_id.as_u32();
            node_epoch = snap.node_epoch.as_u64();
            if cluster_name.is_empty() {
                cluster_name = format!("cluster-{}", snap.cluster_id);
            }
            cores = u16::try_from(snap.local_system.shards.len())
                .unwrap_or(u16::MAX)
                .max(1);
            topology_epoch = snap.topology_epoch.as_u64();
            let cm = cluster.metrics();
            actors = Some(ActorInspectState {
                active_actors: snap.local_system.total_active_actors,
                active_entities: snap.local_system.total_active_entities,
                queued_messages: snap.local_system.total_queued_messages,
                dead_letters: snap.local_system.total_dead_letters,
                shards: cores,
                crdt_keys: snap.crdt_keys,
                active_inbound_connections: cm.active_inbound_connections,
                outbound_links: cm.outbound_links,
                frames_sent: cm.frames_sent,
                frames_received: cm.frames_received,
                route_redirects: cm.route_redirects,
                quarantined_peers: cm.quarantined_peers,
            });

            let mut migrations = Vec::new();
            if let Some(ref raft_provider) = self.raft_topology {
                let rs = raft_provider.observer_snapshot();
                raft_state = RaftInspectState {
                    role: raft_role_str(rs.role).to_owned(),
                    term: rs.term,
                    leader_id: rs.leader_id.map(actor_core::NodeId::as_u32),
                    commit_index: rs.commit_index,
                    last_applied: rs.last_applied,
                    snapshot_index: raft_provider.snapshot_index(),
                    voters: rs.voters.iter().map(|n| n.as_u32()).collect(),
                    is_voter: raft_provider.is_voter(),
                    awaiting_snapshot: false,
                };
                migrations = rs.migrations;
            } else if let Some(ref rs) = snap.raft {
                let voters: Vec<u32> = rs.voters.iter().map(|n| n.as_u32()).collect();
                let is_voter = voters.contains(&node_id);
                raft_state = RaftInspectState {
                    role: raft_role_str(rs.role).to_owned(),
                    term: rs.term,
                    leader_id: rs.leader_id.map(actor_core::NodeId::as_u32),
                    commit_index: rs.commit_index,
                    last_applied: rs.last_applied,
                    snapshot_index: 0,
                    voters,
                    is_voter,
                    awaiting_snapshot: false,
                };
                migrations = rs.migrations.clone();
            } else {
                raft_state.voters = vec![node_id];
            }

            tablets = snap
                .tablet_owners
                .iter()
                .map(|(tid, owner)| {
                    let mig = migrations.iter().find(|m| m.tablet == *tid);
                    TabletInspect {
                        tablet_id: tid.as_u32(),
                        owner_node: owner.node.as_u32(),
                        owner_shard: owner.shard.as_u16(),
                        epoch: owner.epoch.as_u64(),
                        state: if mig.is_some() {
                            String::from("Draining")
                        } else {
                            String::from("Active")
                        },
                        migrating_to: mig.map(|m| m.to_node.as_u32()),
                        key_count: 0,
                        lsn: 0,
                        last_s3_key: None,
                        last_s3_etag: None,
                    }
                })
                .collect();

            for m in &snap.members {
                let admin_base_url = if admin_port > 0 {
                    Some(format!("http://{}:{admin_port}", m.addr.ip()))
                } else {
                    None
                };
                members.push(SwimMemberInspect {
                    node_id: m.node_id.as_u32(),
                    node_epoch: m.node_epoch.as_u64(),
                    swim_addr: m.addr.to_string(),
                    admin_base_url,
                    status: member_status_str(m.status).to_owned(),
                    incarnation: m.incarnation,
                    num_shards: m.num_shards,
                    phi: None,
                });
            }
        }

        if !captured_system {
            if let Some(ref sys_handle) = self.sharded_observer
                && let Ok(Ok(sys)) =
                    tokio::time::timeout(timeout, sys_handle.observer_snapshot(4)).await
            {
                node_id = sys.node.as_u32();
                cores = u16::try_from(sys.shards.len()).unwrap_or(u16::MAX).max(1);
                actors = Some(ActorInspectState {
                    active_actors: sys.total_active_actors,
                    active_entities: sys.total_active_entities,
                    queued_messages: sys.total_queued_messages,
                    dead_letters: sys.total_dead_letters,
                    shards: cores,
                    ..Default::default()
                });
            }

            #[cfg(feature = "cluster")]
            if let Some(ref raft_provider) = self.raft_topology {
                let rs = raft_provider.observer_snapshot();
                raft_state = RaftInspectState {
                    role: raft_role_str(rs.role).to_owned(),
                    term: rs.term,
                    leader_id: rs.leader_id.map(actor_core::NodeId::as_u32),
                    commit_index: rs.commit_index,
                    last_applied: rs.last_applied,
                    snapshot_index: raft_provider.snapshot_index(),
                    voters: rs.voters.iter().map(|n| n.as_u32()).collect(),
                    is_voter: raft_provider.is_voter(),
                    awaiting_snapshot: false,
                };
            }

            if raft_state.voters.is_empty() {
                raft_state.voters.push(node_id);
            }
        }

        if cluster_name.is_empty() {
            cluster_name = String::from("standalone");
        }

        if !members.iter().any(|m| m.node_id == node_id) {
            let admin_base_url = if admin_port > 0 {
                Some(format!("http://{}:{admin_port}", self.advertised_ip))
            } else {
                None
            };
            members.push(SwimMemberInspect {
                node_id,
                node_epoch,
                swim_addr: format!("{}:0", self.advertised_ip),
                admin_base_url,
                status: String::from("Alive"),
                incarnation: 0,
                num_shards: cores,
                phi: None,
            });
        }
        members.sort_by_key(|m| m.node_id);

        ClusterInspectSnapshot {
            schema_version: CLUSTER_INSPECT_SCHEMA_VERSION,
            cluster_name,
            runtime: String::from("tokio"),
            service_name,
            node_id,
            node_epoch,
            arch: String::from(std::env::consts::ARCH),
            az: self.az.clone(),
            ipv4: self.advertised_ip.clone(),
            app_port: self.app_port,
            admin_port,
            admin_prefix,
            swim_port: 0,
            raft_port: 0,
            uptime_ms,
            unix_secs,
            cores,
            nic_driver: String::from("tokio"),
            s3_bucket: String::new(),
            s3_endpoint: String::new(),
            raft: raft_state,
            members,
            topology_epoch,
            num_tablets: u32::try_from(tablets.len()).unwrap_or(u32::MAX),
            tablets,
            nvme: NvmeInspect::default(),
            s3_ops: Vec::new(),
            events: Vec::new(),
            net_rx_packets: 0,
            net_tx_packets: 0,
            net_tx_drops: 0,
            app_requests,
            actors,
        }
    }

    /// Returns a clone of the shared [`IngressMetrics`] handle.
    pub fn metrics(&self) -> Arc<IngressMetrics> {
        Arc::clone(&self.metrics)
    }

    /// Returns a clone of the shared [`ReadinessState`] handle.
    pub fn readiness(&self) -> Arc<ReadinessState> {
        Arc::clone(&self.readiness)
    }

    /// Evaluates draining state, optional Raft leader quorum, minimum reachable cluster
    /// nodes, and any custom readiness predicate.
    ///
    /// Useful when plugging actor/cluster readiness into an existing application's own
    /// `/readyz` handler without mounting [`observability_router`].
    pub fn check_readiness(&self) -> Result<(), String> {
        if self.readiness.is_draining() {
            return Err(String::from("draining"));
        }
        #[cfg(feature = "cluster")]
        if let Some(ref raft) = self.raft_topology
            && raft.leader_id().is_none()
        {
            return Err(String::from("Raft topology has no elected leader"));
        }
        #[cfg(feature = "cluster")]
        if self.min_cluster_nodes > 0
            && let Some(ref cluster) = self.cluster_observer
        {
            let total_live = cluster.reachable_peers().len() + 1;
            if total_live < self.min_cluster_nodes {
                return Err(format!(
                    "cluster has {total_live} reachable nodes, need at least {}",
                    self.min_cluster_nodes
                ));
            }
        }
        if let Some(ref check) = self.readiness_check {
            check()?;
        }
        Ok(())
    }

    /// Renders actor, cluster, and `extra_metrics` Prometheus gauges/counters (bounded by
    /// `observer_timeout`) so an existing application's `/metrics` handler can append them
    /// directly onto its own Prometheus scrape output.
    pub async fn render_actor_metrics(&self) -> String {
        render_actor_metrics(self).await
    }

    /// Renders full Prometheus text exposition (`IngressMetrics` plus
    /// [`Self::render_actor_metrics`]).
    pub async fn render_prometheus(&self) -> String {
        let extra = render_actor_metrics(self).await;
        self.metrics.render_prometheus(Some(&extra))
    }
}

#[derive(Deserialize)]
struct ObserverQuery {
    format: Option<String>,
    top: Option<usize>,
}

#[derive(Serialize)]
struct SystemObserverJson {
    node_id: u32,
    shards: usize,
    active_actors: usize,
    active_entities: usize,
    queued_messages: usize,
    dead_letters: u64,
    report: String,
}

#[cfg(feature = "cluster")]
#[derive(Serialize)]
struct ClusterObserverJson {
    node_id: u32,
    cluster_id: u64,
    active_actors: usize,
    active_entities: usize,
    queued_messages: usize,
    dead_letters: u64,
    members: usize,
    quarantined_nodes: usize,
    topology_epoch: u64,
    crdt_keys: usize,
    report: String,
}

fn append_system_metrics(out: &mut String, sys: &actor_core::SystemObserverSnapshot) {
    let _ = writeln!(
        out,
        "# HELP actors_tokio_active_actors Currently active actors across all shards\n\
         # TYPE actors_tokio_active_actors gauge\n\
         actors_tokio_active_actors {}\n\
         # HELP actors_tokio_active_entities Currently active sharded entities\n\
         # TYPE actors_tokio_active_entities gauge\n\
         actors_tokio_active_entities {}\n\
         # HELP actors_tokio_queued_messages Currently queued mailbox messages\n\
         # TYPE actors_tokio_queued_messages gauge\n\
         actors_tokio_queued_messages {}\n\
         # HELP actors_tokio_dead_letters_total Total dead-lettered messages\n\
         # TYPE actors_tokio_dead_letters_total counter\n\
         actors_tokio_dead_letters_total {}",
        sys.total_active_actors,
        sys.total_active_entities,
        sys.total_queued_messages,
        sys.total_dead_letters,
    );
}

async fn render_actor_metrics(cfg: &ActorObservabilityConfig) -> String {
    let mut out = String::new();
    let timeout = cfg.observer_timeout;

    if let Some(ref handle) = cfg.sharded_observer {
        if let Ok(Ok(sys)) = tokio::time::timeout(timeout, handle.observer_snapshot(4)).await {
            append_system_metrics(&mut out, &sys);
        }
    } else {
        #[cfg(feature = "cluster")]
        if let Some(ref cluster) = cfg.cluster_observer
            && let Ok(Ok(snap)) = tokio::time::timeout(timeout, cluster.observer_snapshot(4)).await
        {
            append_system_metrics(&mut out, &snap.local_system);
        }
    }

    #[cfg(feature = "cluster")]
    if let Some(ref cluster) = cfg.cluster_observer {
        let cm = cluster.metrics();
        let _ = writeln!(
            out,
            "# HELP actors_tokio_cluster_active_inbound_connections Active inbound cluster links\n\
             # TYPE actors_tokio_cluster_active_inbound_connections gauge\n\
             actors_tokio_cluster_active_inbound_connections {}\n\
             # HELP actors_tokio_cluster_outbound_links Active outbound cluster peer links\n\
             # TYPE actors_tokio_cluster_outbound_links gauge\n\
             actors_tokio_cluster_outbound_links {}\n\
             # HELP actors_tokio_cluster_frames_sent_total Total cluster wire frames sent\n\
             # TYPE actors_tokio_cluster_frames_sent_total counter\n\
             actors_tokio_cluster_frames_sent_total {}\n\
             # HELP actors_tokio_cluster_frames_received_total Total cluster wire frames received\n\
             # TYPE actors_tokio_cluster_frames_received_total counter\n\
             actors_tokio_cluster_frames_received_total {}\n\
             # HELP actors_tokio_cluster_route_redirects_total Stale-epoch NotOwner redirects\n\
             # TYPE actors_tokio_cluster_route_redirects_total counter\n\
             actors_tokio_cluster_route_redirects_total {}\n\
             # HELP actors_tokio_cluster_quarantined_peers Quarantined cluster peer count\n\
             # TYPE actors_tokio_cluster_quarantined_peers gauge\n\
             actors_tokio_cluster_quarantined_peers {}",
            cm.active_inbound_connections,
            cm.outbound_links,
            cm.frames_sent,
            cm.frames_received,
            cm.route_redirects,
            cm.quarantined_peers,
        );
    }

    if let Some(ref extra_fn) = cfg.extra_metrics {
        let extra = extra_fn().await;
        if !extra.is_empty() {
            out.push_str(&extra);
            if !extra.ends_with('\n') {
                out.push('\n');
            }
        }
    }

    out
}

/// Builds a `GET` [`MethodRouter`] for a Kubernetes liveness probe (`200 OK`, `"ok\n"`).
///
/// Works on any stateful [`Router<S>`] so existing Axum applications can mount it at any path.
pub fn healthz_route<S>() -> MethodRouter<S>
where
    S: Clone + Send + Sync + 'static,
{
    get(|| async { (StatusCode::OK, "ok\n") })
}

/// Builds a `GET` [`MethodRouter`] evaluating [`ActorObservabilityConfig::check_readiness`]
/// (`200 OK` `"ready\n"` or `503 Service Unavailable`).
///
/// Works on any stateful [`Router<S>`] so existing Axum applications can mount it at any path.
pub fn readyz_route<S>(config: ActorObservabilityConfig) -> MethodRouter<S>
where
    S: Clone + Send + Sync + 'static,
{
    get(move || {
        let cfg = config.clone();
        async move {
            match cfg.check_readiness() {
                Ok(()) => (StatusCode::OK, String::from("ready\n")),
                Err(reason) => (StatusCode::SERVICE_UNAVAILABLE, format!("{reason}\n")),
            }
        }
    })
}

/// Builds a `GET` [`MethodRouter`] serving Prometheus text exposition
/// ([`ActorObservabilityConfig::render_prometheus`]).
///
/// Works on any stateful [`Router<S>`] so existing Axum applications can mount it at any path.
pub fn metrics_route<S>(config: ActorObservabilityConfig) -> MethodRouter<S>
where
    S: Clone + Send + Sync + 'static,
{
    get(move || {
        let cfg = config.clone();
        async move {
            let body = cfg.render_prometheus().await;
            (
                StatusCode::OK,
                [(header::CONTENT_TYPE, PROMETHEUS_CONTENT_TYPE)],
                body,
            )
        }
    })
}

/// Builds a `GET` [`MethodRouter`] serving plain-text or JSON Erlang `:observer` snapshots
/// (`?format=json` / `Accept: application/json`, `?top=N` clamped to `MAX_OBSERVER_TOP_ENTRIES`).
///
/// Works on any stateful [`Router<S>`] so existing Axum applications can cherry-pick just
/// the observer endpoint at any path (for example `.route("/internal/observer", observer_route(cfg))`)
/// without colliding with their own `/healthz`, `/readyz`, or `/metrics` routes.
pub fn observer_route<S>(config: ActorObservabilityConfig) -> MethodRouter<S>
where
    S: Clone + Send + Sync + 'static,
{
    get(
        move |headers: HeaderMap, Query(query): Query<ObserverQuery>| {
            let cfg = config.clone();
            async move {
                let wants_json = query.format.as_deref() == Some("json")
                    || headers
                        .get(header::ACCEPT)
                        .and_then(|v| v.to_str().ok())
                        .is_some_and(|v| v.contains("application/json"));
                let top = query
                    .top
                    .unwrap_or(cfg.observer_top_entries)
                    .clamp(1, MAX_OBSERVER_TOP_ENTRIES);
                let timeout = cfg.observer_timeout;

                #[cfg(feature = "cluster")]
                if let Some(ref cluster) = cfg.cluster_observer {
                    let snap =
                        match tokio::time::timeout(timeout, cluster.observer_snapshot(top)).await {
                            Ok(Ok(snap)) => snap,
                            Ok(Err(err)) => return err.into_http_error().into_response(),
                            Err(_) => {
                                return ActorHttpError::gateway_timeout(format!(
                                    "observer snapshot timed out after {timeout:?}"
                                ))
                                .into_response();
                            }
                        };
                    if wants_json {
                        let report = snap.to_string();
                        return (
                            StatusCode::OK,
                            Json(ClusterObserverJson {
                                node_id: snap.node_id.as_u32(),
                                cluster_id: snap.cluster_id,
                                active_actors: snap.local_system.total_active_actors,
                                active_entities: snap.local_system.total_active_entities,
                                queued_messages: snap.local_system.total_queued_messages,
                                dead_letters: snap.local_system.total_dead_letters,
                                members: snap.members.len(),
                                quarantined_nodes: snap.quarantined_nodes.len(),
                                topology_epoch: snap.topology_epoch.as_u64(),
                                crdt_keys: snap.crdt_keys,
                                report,
                            }),
                        )
                            .into_response();
                    }
                    return (
                        StatusCode::OK,
                        [(header::CONTENT_TYPE, "text/plain; charset=utf-8")],
                        snap.to_string(),
                    )
                        .into_response();
                }

                if let Some(ref sys) = cfg.sharded_observer {
                    let snap = match tokio::time::timeout(timeout, sys.observer_snapshot(top)).await
                    {
                        Ok(Ok(snap)) => snap,
                        Ok(Err(err)) => return err.into_http_error().into_response(),
                        Err(_) => {
                            return ActorHttpError::gateway_timeout(format!(
                                "observer snapshot timed out after {timeout:?}"
                            ))
                            .into_response();
                        }
                    };
                    if wants_json {
                        let report = snap.to_string();
                        return (
                            StatusCode::OK,
                            Json(SystemObserverJson {
                                node_id: snap.node.as_u32(),
                                shards: snap.shards.len(),
                                active_actors: snap.total_active_actors,
                                active_entities: snap.total_active_entities,
                                queued_messages: snap.total_queued_messages,
                                dead_letters: snap.total_dead_letters,
                                report,
                            }),
                        )
                            .into_response();
                    }
                    return (
                        StatusCode::OK,
                        [(header::CONTENT_TYPE, "text/plain; charset=utf-8")],
                        snap.to_string(),
                    )
                        .into_response();
                }

                ActorHttpError::not_found("no observer handle attached to ActorObservabilityConfig")
                    .into_response()
            }
        },
    )
}

#[cfg(all(feature = "cluster", feature = "cluster-inspect"))]
const fn raft_role_str(role: actor_core::RaftRole) -> &'static str {
    match role {
        actor_core::RaftRole::Leader => "Leader",
        actor_core::RaftRole::Candidate => "Candidate",
        actor_core::RaftRole::Follower => "Follower",
    }
}

#[cfg(all(feature = "cluster", feature = "cluster-inspect"))]
const fn member_status_str(status: actor_core::MemberStatus) -> &'static str {
    match status {
        actor_core::MemberStatus::Alive => "Alive",
        actor_core::MemberStatus::Suspect => "Suspect",
        actor_core::MemberStatus::Unreachable => "Unreachable",
        actor_core::MemberStatus::Quarantined => "Quarantined",
    }
}

/// Builds a `GET` [`MethodRouter`] serving a JSON [`ClusterInspectSnapshot`]
/// (`<admin_prefix>/cluster`) compatible with `glommio-cluster-observer`.
#[cfg(feature = "cluster-inspect")]
pub fn cluster_inspect_route<S>(config: ActorObservabilityConfig) -> MethodRouter<S>
where
    S: Clone + Send + Sync + 'static,
{
    get(move || {
        let cfg = config.clone();
        async move {
            let snap = cfg.build_cluster_inspect_snapshot().await;
            (StatusCode::OK, Json(snap))
        }
    })
}

/// Builds a `GET` [`MethodRouter`] serving unified Prometheus text exposition
/// formatted by [`format_prometheus_metrics`] (`<admin_prefix>/metrics`).
#[cfg(feature = "cluster-inspect")]
pub fn cluster_inspect_metrics_route<S>(config: ActorObservabilityConfig) -> MethodRouter<S>
where
    S: Clone + Send + Sync + 'static,
{
    get(move || {
        let cfg = config.clone();
        async move {
            let snap = cfg.build_cluster_inspect_snapshot().await;
            let body = format_prometheus_metrics(&snap);
            (
                StatusCode::OK,
                [(header::CONTENT_TYPE, PROMETHEUS_CONTENT_TYPE)],
                body,
            )
        }
    })
}

/// Builds a `GET` [`MethodRouter`] serving a JSON [`HealthInspect`] readiness payload
/// (`200 OK` when ready, `503 Service Unavailable` otherwise) at `<admin_prefix>/health`.
#[cfg(feature = "cluster-inspect")]
pub fn cluster_inspect_health_route<S>(config: ActorObservabilityConfig) -> MethodRouter<S>
where
    S: Clone + Send + Sync + 'static,
{
    get(move || {
        let cfg = config.clone();
        async move {
            let ok = cfg.check_readiness().is_ok();
            let snap = cfg.build_cluster_inspect_snapshot().await;
            let status = if ok {
                StatusCode::OK
            } else {
                StatusCode::SERVICE_UNAVAILABLE
            };
            (status, Json(snap.health(ok)))
        }
    })
}

/// Builds a standalone Axum [`Router<S>`] exposing ONLY the unified [`glommio_cluster_inspect`]
/// admin endpoints (`<prefix>/cluster`, `<prefix>/metrics`, `<prefix>/health`) whenever
/// `config.admin_config.mode` is not [`AdminMode::Disabled`].
///
/// Ideal for binding a dedicated internal admin listener on port `9644`
/// (`AdminConfig::dedicated(9644, "/_glommio")`) isolated from application traffic.
#[cfg(feature = "cluster-inspect")]
pub fn cluster_inspect_router<S>(config: ActorObservabilityConfig) -> Router<S>
where
    S: Clone + Send + Sync + 'static,
{
    if matches!(config.admin_config.mode, AdminMode::Disabled) {
        return Router::new();
    }
    let cluster_path = config.admin_config.cluster_path();
    let metrics_path = config.admin_config.metrics_path();
    let health_path = config.admin_config.health_path();
    Router::new()
        .route(&cluster_path, cluster_inspect_route(config.clone()))
        .route(&metrics_path, cluster_inspect_metrics_route(config.clone()))
        .route(&health_path, cluster_inspect_health_route(config))
}

/// Builds a standalone Axum [`Router<S>`] exposing `GET /healthz`, `GET /readyz`,
/// `GET /metrics`, and `GET /observer` from `config` (plus `<admin_prefix>/{cluster,metrics,health}`
/// when the `cluster-inspect` feature is enabled and `admin_config.mode` is [`AdminMode::SharedPort`]).
///
/// Works on any stateful [`Router<S>`] before or after `.with_state(...)` via
/// `app.merge(observability_router(cfg))` or `app.nest("/internal", observability_router(cfg))`,
/// or installed alongside [`IngressMetricsLayer`] and [`ActorTraceLayer`] via
/// [`ActorRouterExt::with_actor_observability`].
pub fn observability_router<S>(config: ActorObservabilityConfig) -> Router<S>
where
    S: Clone + Send + Sync + 'static,
{
    #[allow(unused_mut)]
    let mut router = Router::new()
        .route("/healthz", healthz_route())
        .route("/readyz", readyz_route(config.clone()))
        .route("/metrics", metrics_route(config.clone()))
        .route("/observer", observer_route(config.clone()));
    #[cfg(feature = "cluster-inspect")]
    if matches!(config.admin_config.mode, AdminMode::SharedPort) {
        let cluster_path = config.admin_config.cluster_path();
        let metrics_path = config.admin_config.metrics_path();
        let health_path = config.admin_config.health_path();
        router = router
            .route(&cluster_path, cluster_inspect_route(config.clone()))
            .route(&health_path, cluster_inspect_health_route(config.clone()));
        if metrics_path != "/metrics" {
            router = router.route(&metrics_path, cluster_inspect_metrics_route(config));
        }
    }
    router
}

fn method_router_for<S, H, T>(method: Method, handler: H) -> MethodRouter<S>
where
    S: Clone + Send + Sync + 'static,
    H: axum::handler::Handler<T, S>,
    T: 'static,
{
    if let Ok(filter) = MethodFilter::try_from(method) {
        on(filter, handler)
    } else {
        MethodRouter::new().fallback(handler)
    }
}

/// Extension trait adding actor/region JSON routes, `/healthz`, `/readyz`, `/metrics`,
/// `/observer`, and W3C `TraceContext` propagation directly onto an Axum [`Router`].
pub trait ActorRouterExt: Sized {
    /// Attaches [`ActorTraceLayer`] so every handler propagates W3C `traceparent` to actors.
    #[must_use]
    fn with_actor_tracing(self) -> Self;

    /// Mounts `/healthz`, `/readyz`, `/metrics`, `/observer`, [`IngressMetricsLayer`], and
    /// [`ActorTraceLayer`].
    #[must_use]
    fn with_actor_observability(self, config: ActorObservabilityConfig) -> Self;

    /// Maps an HTTP JSON request directly onto [`ActorRef::ask_timeout`].
    #[must_use]
    fn actor_ask_json<M, Req, Resp, F>(
        self,
        method: Method,
        pattern: &str,
        actor: ActorRef<M>,
        timeout: Duration,
        make_msg: F,
    ) -> Self
    where
        M: Send + 'static,
        Req: DeserializeOwned + Send + 'static,
        Resp: Serialize + Send + 'static,
        F: Fn(Req, ReplyTo<Resp>) -> M + Send + Sync + 'static;

    /// Maps an HTTP JSON request directly onto fire-and-forget [`ActorRef::try_tell`] (`202 Accepted`).
    #[must_use]
    fn actor_tell_json<M, Req, F>(
        self,
        method: Method,
        pattern: &str,
        actor: ActorRef<M>,
        make_msg: F,
    ) -> Self
    where
        M: Send + 'static,
        Req: DeserializeOwned + Send + 'static,
        F: Fn(Req) -> M + Send + Sync + 'static;

    /// Maps an HTTP `GET` with Axum path parameter `{param_name}` directly onto
    /// [`ShardRegion::ask_timeout`].
    #[must_use]
    fn region_get_json<Id, M, T, P, Resp, ParseKey, MakeMsg>(
        self,
        pattern: &str,
        param_name: &'static str,
        region: ShardRegion<Id, M, T, P>,
        timeout: Duration,
        parse_key: ParseKey,
        make_msg: MakeMsg,
    ) -> Self
    where
        Id: Hash + Eq + Clone + Send + Sync + 'static,
        M: Send + 'static,
        T: ShardTransport<Id, M> + Send + Sync + 'static,
        P: Partitioner<Id> + Send + Sync + 'static,
        Resp: Serialize + Send + 'static,
        ParseKey: Fn(&str) -> Result<Id, String> + Send + Sync + 'static,
        MakeMsg: Fn(ReplyTo<Resp>) -> M + Send + Sync + 'static;

    /// Maps an HTTP `POST` with Axum path parameter `{param_name}` and JSON body directly
    /// onto [`ShardRegion::ask_timeout`].
    #[must_use]
    #[allow(clippy::too_many_arguments)]
    fn region_post_json<Id, M, T, P, Req, Resp, ParseKey, MakeMsg>(
        self,
        pattern: &str,
        param_name: &'static str,
        region: ShardRegion<Id, M, T, P>,
        timeout: Duration,
        parse_key: ParseKey,
        make_msg: MakeMsg,
    ) -> Self
    where
        Id: Hash + Eq + Clone + Send + Sync + 'static,
        M: Send + 'static,
        T: ShardTransport<Id, M> + Send + Sync + 'static,
        P: Partitioner<Id> + Send + Sync + 'static,
        Req: DeserializeOwned + Send + 'static,
        Resp: Serialize + Send + 'static,
        ParseKey: Fn(&str) -> Result<Id, String> + Send + Sync + 'static,
        MakeMsg: Fn(Req, ReplyTo<Resp>) -> M + Send + Sync + 'static;
}

impl<S> ActorRouterExt for Router<S>
where
    S: Clone + Send + Sync + 'static,
{
    fn with_actor_tracing(self) -> Self {
        self.layer(ActorTraceLayer)
    }

    fn with_actor_observability(self, config: ActorObservabilityConfig) -> Self {
        let metrics = Arc::clone(&config.metrics);
        self.merge(observability_router(config))
            .layer(IngressMetricsLayer::new(metrics))
            .layer(ActorTraceLayer)
    }

    fn actor_ask_json<M, Req, Resp, F>(
        self,
        method: Method,
        pattern: &str,
        actor: ActorRef<M>,
        timeout: Duration,
        make_msg: F,
    ) -> Self
    where
        M: Send + 'static,
        Req: DeserializeOwned + Send + 'static,
        Resp: Serialize + Send + 'static,
        F: Fn(Req, ReplyTo<Resp>) -> M + Send + Sync + 'static,
    {
        let make_msg = Arc::new(make_msg);
        let expected_method = method.clone();
        let handler = move |req_method: Method, Json(payload): Json<Req>| {
            let actor = actor.clone();
            let make_msg = Arc::clone(&make_msg);
            let expected_method = expected_method.clone();
            async move {
                if req_method != expected_method {
                    return Err(ActorHttpError::new(
                        StatusCode::METHOD_NOT_ALLOWED,
                        format!("method {req_method} not allowed"),
                    ));
                }
                actor
                    .ask_timeout(timeout, |reply| make_msg(payload, reply))
                    .await
                    .map(Json)
                    .map_err(IntoHttpError::into_http_error)
            }
        };
        self.route(pattern, method_router_for(method, handler))
    }

    fn actor_tell_json<M, Req, F>(
        self,
        method: Method,
        pattern: &str,
        actor: ActorRef<M>,
        make_msg: F,
    ) -> Self
    where
        M: Send + 'static,
        Req: DeserializeOwned + Send + 'static,
        F: Fn(Req) -> M + Send + Sync + 'static,
    {
        let make_msg = Arc::new(make_msg);
        let expected_method = method.clone();
        let handler = move |req_method: Method, Json(payload): Json<Req>| {
            let actor = actor.clone();
            let make_msg = Arc::clone(&make_msg);
            let expected_method = expected_method.clone();
            async move {
                if req_method != expected_method {
                    return Err(ActorHttpError::new(
                        StatusCode::METHOD_NOT_ALLOWED,
                        format!("method {req_method} not allowed"),
                    ));
                }
                actor
                    .try_tell(make_msg(payload))
                    .map(|()| StatusCode::ACCEPTED)
                    .map_err(IntoHttpError::into_http_error)
            }
        };
        self.route(pattern, method_router_for(method, handler))
    }

    fn region_get_json<Id, M, T, P, Resp, ParseKey, MakeMsg>(
        self,
        pattern: &str,
        param_name: &'static str,
        region: ShardRegion<Id, M, T, P>,
        timeout: Duration,
        parse_key: ParseKey,
        make_msg: MakeMsg,
    ) -> Self
    where
        Id: Hash + Eq + Clone + Send + Sync + 'static,
        M: Send + 'static,
        T: ShardTransport<Id, M> + Send + Sync + 'static,
        P: Partitioner<Id> + Send + Sync + 'static,
        Resp: Serialize + Send + 'static,
        ParseKey: Fn(&str) -> Result<Id, String> + Send + Sync + 'static,
        MakeMsg: Fn(ReplyTo<Resp>) -> M + Send + Sync + 'static,
    {
        let parse_key = Arc::new(parse_key);
        let make_msg = Arc::new(make_msg);
        self.route(
            pattern,
            get(move |Path(params): Path<HashMap<String, String>>| {
                let region = region.clone();
                let parse_key = Arc::clone(&parse_key);
                let make_msg = Arc::clone(&make_msg);
                async move {
                    let Some(raw_id) = params.get(param_name) else {
                        return Err(ActorHttpError::bad_request(format!(
                            "missing path parameter {{{param_name}}}"
                        )));
                    };
                    let key = parse_key(raw_id).map_err(ActorHttpError::bad_request)?;
                    let res = match tokio::time::timeout(
                        timeout,
                        region.ask(key, |reply| make_msg(reply)),
                    )
                    .await
                    {
                        Ok(inner) => inner,
                        Err(_) => Err(AskError::TimedOut(timeout)),
                    };
                    res.map(Json).map_err(IntoHttpError::into_http_error)
                }
            }),
        )
    }

    fn region_post_json<Id, M, T, P, Req, Resp, ParseKey, MakeMsg>(
        self,
        pattern: &str,
        param_name: &'static str,
        region: ShardRegion<Id, M, T, P>,
        timeout: Duration,
        parse_key: ParseKey,
        make_msg: MakeMsg,
    ) -> Self
    where
        Id: Hash + Eq + Clone + Send + Sync + 'static,
        M: Send + 'static,
        T: ShardTransport<Id, M> + Send + Sync + 'static,
        P: Partitioner<Id> + Send + Sync + 'static,
        Req: DeserializeOwned + Send + 'static,
        Resp: Serialize + Send + 'static,
        ParseKey: Fn(&str) -> Result<Id, String> + Send + Sync + 'static,
        MakeMsg: Fn(Req, ReplyTo<Resp>) -> M + Send + Sync + 'static,
    {
        let parse_key = Arc::new(parse_key);
        let make_msg = Arc::new(make_msg);
        self.route(
            pattern,
            post(
                move |Path(params): Path<HashMap<String, String>>, Json(payload): Json<Req>| {
                    let region = region.clone();
                    let parse_key = Arc::clone(&parse_key);
                    let make_msg = Arc::clone(&make_msg);
                    async move {
                        let Some(raw_id) = params.get(param_name) else {
                            return Err(ActorHttpError::bad_request(format!(
                                "missing path parameter {{{param_name}}}"
                            )));
                        };
                        let key = parse_key(raw_id).map_err(ActorHttpError::bad_request)?;
                        let res = match tokio::time::timeout(
                            timeout,
                            region.ask(key, |reply| make_msg(payload, reply)),
                        )
                        .await
                        {
                            Ok(inner) => inner,
                            Err(_) => Err(AskError::TimedOut(timeout)),
                        };
                        res.map(Json).map_err(IntoHttpError::into_http_error)
                    }
                },
            ),
        )
    }
}

/// Default maximum request body size enforced by [`portable_router_to_axum`] (4 MiB).
pub const DEFAULT_PORTABLE_MAX_BODY_BYTES: usize = 4 * 1024 * 1024;

/// Converts an Axum [`Request<Body>`] into a portable [`http1_core::OwnedHttpRequest`],
/// enforcing `max_body_bytes` (`413 Payload Too Large`) and `http1-core` header limits
/// (`431 Request Header Fields Too Large` / `400 Bad Request`).
pub async fn owned_request_from_axum(
    req: Request<Body>,
    max_body_bytes: usize,
) -> Result<http1_core::OwnedHttpRequest, ActorHttpError> {
    let (parts, body) = req.into_parts();
    let method = parts.method.as_str().to_owned();
    let raw_path = parts
        .uri
        .path_and_query()
        .map_or("/", |pq| pq.as_str())
        .to_owned();

    let mut headers = http1_core::HeaderMap::new();
    for (name, val) in &parts.headers {
        let Ok(val_str) = val.to_str() else {
            continue;
        };
        if let Err(err) = headers.try_append(name.as_str(), val_str) {
            return match err {
                http1_core::Http1Error::HeaderTooLarge { .. } => Err(ActorHttpError::new(
                    StatusCode::REQUEST_HEADER_FIELDS_TOO_LARGE,
                    "too many HTTP request headers",
                )),
                other => Err(ActorHttpError::bad_request(format!(
                    "invalid HTTP request header: {other}"
                ))),
            };
        }
    }

    let bytes = axum::body::to_bytes(body, max_body_bytes)
        .await
        .map_err(|err| {
            let msg = err.to_string();
            if msg.contains("length limit") {
                ActorHttpError::new(
                    StatusCode::PAYLOAD_TOO_LARGE,
                    format!("request body exceeded limit of {max_body_bytes} bytes"),
                )
            } else {
                ActorHttpError::bad_request(format!("failed to read request body: {msg}"))
            }
        })?;

    Ok(http1_core::OwnedHttpRequest::new(method, raw_path, bytes.to_vec()).with_headers(headers))
}

/// Converts a portable [`http1_core::HttpResponse`] into an Axum [`Response<Body>`],
/// preserving numeric status code, `Content-Type`, and all non-framing headers (including
/// multi-value headers such as `Set-Cookie`).
#[must_use]
pub fn http_response_into_axum(resp: http1_core::HttpResponse) -> Response<Body> {
    let status =
        StatusCode::from_u16(resp.status_code()).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
    let mut out = Response::new(Body::from(resp.body));
    *out.status_mut() = status;

    let content_type = ::http::HeaderValue::from_str(resp.content_type)
        .unwrap_or_else(|_| ::http::HeaderValue::from_static("application/octet-stream"));
    out.headers_mut().insert(header::CONTENT_TYPE, content_type);

    for (name, value) in resp.headers.iter() {
        if name.eq_ignore_ascii_case("content-length")
            || name.eq_ignore_ascii_case("transfer-encoding")
            || name.eq_ignore_ascii_case("connection")
            || name.eq_ignore_ascii_case("content-type")
        {
            continue;
        }
        if let (Ok(hname), Ok(hval)) = (
            ::http::header::HeaderName::from_bytes(name.as_bytes()),
            ::http::HeaderValue::from_str(value),
        ) {
            out.headers_mut().append(hname, hval);
        }
    }
    out
}

/// Mounts a `#![no_std]` [`http1_core::SendPortableRouter<S>`] directly onto an Axum
/// [`Router`], preserving path parameters, wildcard routes, portable middleware, `HEAD`
/// fallback, `405 Allow` headers, and bounded request body enforcement (`max_body_bytes`).
///
/// The returned [`Router`] composes seamlessly with [`ActorRouterExt::with_actor_tracing`]
/// and [`ActorRouterExt::with_actor_observability`].
pub fn portable_router_to_axum<S: Send + Sync + 'static>(
    router: Arc<http1_core::SendPortableRouter<S>>,
    state: Arc<S>,
    max_body_bytes: usize,
) -> Router {
    Router::new().fallback(move |req: Request<Body>| {
        let router = Arc::clone(&router);
        let state = Arc::clone(&state);
        async move {
            let owned = match owned_request_from_axum(req, max_body_bytes).await {
                Ok(owned) => owned,
                Err(err) => return err.into_response(),
            };
            let resp = router.dispatch(owned, &state).await;
            http_response_into_axum(resp)
        }
    })
}

/// Handle to a running Axum HTTP server launched by [`ActorHttpServer`].
///
/// Calling [`Self::shutdown`] marks [`ReadinessState`] as draining, signals graceful HTTP
/// shutdown, and waits up to `grace_period` before aborting any straggling connections.
/// Dropping the handle without calling [`Self::shutdown`] triggers an immediate abort so
/// background listener tasks are never leaked.
pub struct ActorHttpServerHandle {
    listen_addr: SocketAddr,
    readiness: Arc<ReadinessState>,
    metrics: Arc<IngressMetrics>,
    shutdown_tx: Option<watch::Sender<bool>>,
    task: Option<JoinHandle<io::Result<()>>>,
}

impl fmt::Debug for ActorHttpServerHandle {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ActorHttpServerHandle")
            .field("listen_addr", &self.listen_addr)
            .field("draining", &self.readiness.is_draining())
            .finish()
    }
}

impl ActorHttpServerHandle {
    /// Returns the actual bound TCP [`SocketAddr`].
    #[inline]
    pub const fn listen_addr(&self) -> SocketAddr {
        self.listen_addr
    }

    /// Returns the shared [`ReadinessState`] handle.
    #[inline]
    pub fn readiness(&self) -> Arc<ReadinessState> {
        Arc::clone(&self.readiness)
    }

    /// Returns the shared [`IngressMetrics`] handle.
    #[inline]
    pub fn metrics(&self) -> Arc<IngressMetrics> {
        Arc::clone(&self.metrics)
    }

    /// Flips `/readyz` to `503 draining`, triggers graceful shutdown, and waits up to
    /// `grace_period` for in-flight HTTP traffic to drain before aborting.
    pub async fn shutdown(mut self, grace_period: Duration) {
        self.readiness.set_draining();
        if let Some(tx) = self.shutdown_tx.take() {
            let _ = tx.send(true);
        }
        if let Some(mut task) = self.task.take()
            && tokio::time::timeout(grace_period, &mut task).await.is_err()
        {
            task.abort();
            let _ = task.await;
        }
    }
}

impl Drop for ActorHttpServerHandle {
    fn drop(&mut self) {
        self.readiness.set_draining();
        if let Some(tx) = self.shutdown_tx.take() {
            let _ = tx.send(true);
        }
        if let Some(task) = self.task.take() {
            task.abort();
        }
    }
}

fn is_transient_accept_error(err: &io::Error) -> bool {
    let fd_limit = {
        #[cfg(unix)]
        {
            matches!(err.raw_os_error(), Some(23 | 24))
        }
        #[cfg(windows)]
        {
            matches!(err.raw_os_error(), Some(10024))
        }
        #[cfg(not(any(unix, windows)))]
        {
            false
        }
    };
    fd_limit
        || matches!(
            err.kind(),
            io::ErrorKind::ConnectionRefused
                | io::ErrorKind::ConnectionAborted
                | io::ErrorKind::ConnectionReset
                | io::ErrorKind::Interrupted
                | io::ErrorKind::WouldBlock
        )
}

/// Thin Tokio/Axum/Hyper HTTP server launcher with readiness-aware graceful shutdown.
#[derive(Debug)]
pub struct ActorHttpServer;

impl ActorHttpServer {
    /// Binds a [`TcpListener`] at `addr` and serves `router` on the current Tokio runtime.
    pub async fn bind(
        addr: SocketAddr,
        router: Router,
        config: &ActorObservabilityConfig,
    ) -> io::Result<ActorHttpServerHandle> {
        let listener = TcpListener::bind(addr).await?;
        Self::serve(listener, router, config)
    }

    /// Serves `router` over an already-bound [`TcpListener`] on the current Tokio runtime
    /// (supporting HTTP/1.1 and HTTP/2 via `hyper-util`), tying graceful shutdown to
    /// `config`'s [`ReadinessState`] and [`IngressMetrics`].
    pub fn serve(
        listener: TcpListener,
        router: Router,
        config: &ActorObservabilityConfig,
    ) -> io::Result<ActorHttpServerHandle> {
        let listen_addr = listener.local_addr()?;
        let readiness = config.readiness();
        let metrics = config.metrics();
        let (shutdown_tx, mut shutdown_rx) = watch::channel(false);

        let task = tokio::spawn(async move {
            let graceful = GracefulShutdown::new();
            let builder = AutoConnBuilder::new(TokioExecutor::new());

            loop {
                let next_conn = {
                    let mut shutdown_fut =
                        pin!(shutdown_rx.wait_for(|&shutting_down| shutting_down));
                    let mut accept_fut = pin!(listener.accept());
                    poll_fn(|cx| {
                        if shutdown_fut.as_mut().poll(cx).is_ready() {
                            return Poll::Ready(None);
                        }
                        match accept_fut.as_mut().poll(cx) {
                            Poll::Ready(res) => Poll::Ready(Some(res)),
                            Poll::Pending => Poll::Pending,
                        }
                    })
                    .await
                };

                let Some(accepted) = next_conn else {
                    break;
                };
                let (stream, _peer) = match accepted {
                    Ok(pair) => pair,
                    Err(err) if is_transient_accept_error(&err) => {
                        tokio::time::sleep(Duration::from_millis(5)).await;
                        continue;
                    }
                    Err(err) => return Err(err),
                };
                let _ = stream.set_nodelay(true);

                let svc_router = router.clone();
                let hyper_svc = service_fn(move |req: Request<hyper::body::Incoming>| {
                    let mut r = svc_router.clone();
                    async move { r.call(req.map(Body::new)).await }
                });
                let conn = builder
                    .serve_connection_with_upgrades(TokioIo::new(stream), hyper_svc)
                    .into_owned();
                let watched = graceful.watch(conn);
                tokio::spawn(async move {
                    let _ = watched.await;
                });
            }

            graceful.shutdown().await;
            Ok(())
        });

        Ok(ActorHttpServerHandle {
            listen_addr,
            readiness,
            metrics,
            shutdown_tx: Some(shutdown_tx),
            task: Some(task),
        })
    }
}
