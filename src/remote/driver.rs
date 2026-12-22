//! Tokio `LocalSet` implementation of [`actor_core::cluster::ClusterDriver`]
//! (plaintext TCP and TLS 1.3/mTLS with lossless Shard 0 -> Shard K handoff)
//! plus atomic [`TokioRaftStateStorage`].

use core::{future::Future, pin::Pin, time::Duration};
use std::{
    net::SocketAddr,
    path::{Path, PathBuf},
    sync::Arc,
};
#[cfg(not(loom))]
use std::io::{self, IoSlice};

#[cfg(not(loom))]
use actor_core::{
    ReplyTo, ShardId,
    cluster::{
        InboundConnGuard, InboundHelloOutcome, REJECT_WRITE_MAX_TIMEOUT, make_connection_limit_ack,
        perform_inbound_hello_handshake, race_shutdown, record_bound_listen_addr,
        run_connection_session, write_single_frame_timeout_on,
    },
};
use actor_core::{
    Instant, RaftPersistentState, decode_raft_state, encode_raft_state,
    cluster::{
        AsyncFrameRead, AsyncFrameWrite, ClusterDriver, ClusterError, ClusterIoError, DialFuture,
        FrameReader, NodeTransportContext, OutboundLane, OutboundSessionRef, RaftStateStorage,
        ShutdownSignal,
    },
};
#[cfg(not(loom))]
use socket2::{Domain, Protocol, SockRef, Socket, Type};
#[cfg(not(loom))]
use tokio::{
    io::{AsyncReadExt, AsyncWrite, AsyncWriteExt},
    net::{
        TcpListener, TcpStream,
        tcp::{OwnedReadHalf, OwnedWriteHalf},
    },
};

#[cfg(not(loom))]
use crate::persistence::atomic_write_file;
#[cfg(all(feature = "tls", not(loom)))]
use crate::tls::TokioTlsStream;
use crate::{remote::config::ClusterTransport, runtime::TokioLocalRuntime};

const RAFT_STATE_FILE: &str = "raft_state.bin";
const RAFT_STATE_TMP: &str = "raft_state.tmp";

#[cfg(not(loom))]
async fn write_all_vectored_io<W: AsyncWrite + Unpin>(
    writer: &mut W,
    mut bufs: &mut [IoSlice<'_>],
) -> io::Result<()> {
    IoSlice::advance_slices(&mut bufs, 0);
    while !bufs.is_empty() {
        let n = writer.write_vectored(bufs).await?;
        if n == 0 {
            return Err(io::Error::new(
                io::ErrorKind::WriteZero,
                "failed to write whole vectored buffer",
            ));
        }
        IoSlice::advance_slices(&mut bufs, n);
    }
    Ok(())
}

#[cfg(not(loom))]
pub(crate) async fn write_all_slices_async<W: AsyncWrite + Unpin>(
    writer: &mut W,
    bufs: &[&[u8]],
) -> Result<(), ClusterIoError> {
    if bufs.is_empty() {
        return Ok(());
    }
    if bufs.len() <= 64 {
        let mut stack = [IoSlice::new(&[]); 64];
        for (dst, src) in stack.iter_mut().zip(bufs.iter()) {
            *dst = IoSlice::new(src);
        }
        write_all_vectored_io(writer, &mut stack[..bufs.len()])
            .await
            .map_err(ClusterIoError::from)
    } else {
        let mut heap: Vec<IoSlice<'_>> = bufs.iter().map(|s| IoSlice::new(s)).collect();
        write_all_vectored_io(writer, &mut heap)
            .await
            .map_err(ClusterIoError::from)
    }
}

#[cfg(not(loom))]
fn keepalive_to_socket2(ka: actor_core::cluster::TcpKeepalive) -> socket2::TcpKeepalive {
    let mut out = socket2::TcpKeepalive::new();
    if let Some(t) = ka.time {
        out = out.with_time(t);
    }
    if let Some(i) = ka.interval {
        out = out.with_interval(i);
    }
    #[cfg(any(
        target_os = "android",
        target_os = "dragonfly",
        target_os = "freebsd",
        target_os = "fuchsia",
        target_os = "illumos",
        target_os = "ios",
        target_os = "linux",
        target_os = "macos",
        target_os = "netbsd",
        target_os = "tvos",
        target_os = "visionos",
        target_os = "watchos",
    ))]
    if let Some(r) = ka.retries {
        out = out.with_retries(r);
    }
    out
}

#[cfg(not(loom))]
fn configure_tcp_stream(stream: &TcpStream, cfg: &actor_core::cluster::ClusterCoreConfig) {
    let _ = stream.set_nodelay(cfg.tcp_nodelay);
    if let Some(keepalive) = cfg.tcp_keepalive {
        let sock = SockRef::from(stream);
        let _ = sock.set_tcp_keepalive(&keepalive_to_socket2(keepalive));
    }
}

#[cfg(not(loom))]
async fn race_io_timeout<T, F>(fut: F, duration: Duration) -> io::Result<T>
where
    F: Future<Output = io::Result<T>>,
{
    tokio::time::timeout(duration, fut).await.unwrap_or_else(|_| {
        Err(io::Error::new(
            io::ErrorKind::TimedOut,
            "cluster transport operation timed out",
        ))
    })
}

#[cfg(not(loom))]
struct TokioTcpWrap(TcpStream);
#[cfg(not(loom))]
struct TokioReadWrap(OwnedReadHalf);
#[cfg(not(loom))]
struct TokioWriteWrap(OwnedWriteHalf);

#[cfg(not(loom))]
impl AsyncFrameRead for TokioTcpWrap {
    #[inline]
    async fn read_into_vec(&mut self, buf: &mut Vec<u8>) -> Result<usize, ClusterIoError> {
        self.0.read_buf(buf).await.map_err(ClusterIoError::from)
    }
}

#[cfg(not(loom))]
impl AsyncFrameWrite for TokioTcpWrap {
    #[inline]
    async fn write_all_slices(&mut self, bufs: &[&[u8]]) -> Result<(), ClusterIoError> {
        write_all_slices_async(&mut self.0, bufs).await
    }
}

#[cfg(not(loom))]
impl AsyncFrameRead for TokioReadWrap {
    #[inline]
    async fn read_into_vec(&mut self, buf: &mut Vec<u8>) -> Result<usize, ClusterIoError> {
        self.0.read_buf(buf).await.map_err(ClusterIoError::from)
    }
}

#[cfg(not(loom))]
impl AsyncFrameWrite for TokioWriteWrap {
    #[inline]
    async fn write_all_slices(&mut self, bufs: &[&[u8]]) -> Result<(), ClusterIoError> {
        write_all_slices_async(&mut self.0, bufs).await
    }
}

enum DialStreamInner {
    #[cfg(not(loom))]
    Tcp(TcpStream),
    #[cfg(all(feature = "tls", not(loom)))]
    Tls(Box<TokioTlsStream>),
    #[cfg(loom)]
    Stub,
}

/// Dialed Tokio cluster stream supporting plaintext TCP and TLS 1.3/mTLS.
pub struct TokioDialStream(DialStreamInner);

impl core::fmt::Debug for TokioDialStream {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        match &self.0 {
            #[cfg(not(loom))]
            DialStreamInner::Tcp(_) => f.write_str("TokioDialStream::Tcp"),
            #[cfg(all(feature = "tls", not(loom)))]
            DialStreamInner::Tls(_) => f.write_str("TokioDialStream::Tls"),
            #[cfg(loom)]
            DialStreamInner::Stub => f.write_str("TokioDialStream::Stub"),
        }
    }
}

impl AsyncFrameRead for TokioDialStream {
    async fn read_into_vec(&mut self, buf: &mut Vec<u8>) -> Result<usize, ClusterIoError> {
        match &mut self.0 {
            #[cfg(not(loom))]
            DialStreamInner::Tcp(tcp) => tcp.read_buf(buf).await.map_err(ClusterIoError::from),
            #[cfg(all(feature = "tls", not(loom)))]
            DialStreamInner::Tls(tls) => tls.read_into_vec(buf).await,
            #[cfg(loom)]
            DialStreamInner::Stub => {
                let _ = buf;
                Ok(0)
            }
        }
    }
}

impl AsyncFrameWrite for TokioDialStream {
    async fn write_all_slices(&mut self, bufs: &[&[u8]]) -> Result<(), ClusterIoError> {
        match &mut self.0 {
            #[cfg(not(loom))]
            DialStreamInner::Tcp(tcp) => write_all_slices_async(tcp, bufs).await,
            #[cfg(all(feature = "tls", not(loom)))]
            DialStreamInner::Tls(tls) => tls.write_all_slices(bufs).await,
            #[cfg(loom)]
            DialStreamInner::Stub => {
                let _ = bufs;
                Ok(())
            }
        }
    }
}

/// Tokio `LocalSet` [`ClusterDriver`] backing [`crate::remote::ClusterNode`].
#[derive(Clone, Debug)]
pub struct TokioClusterDriver {
    epoch: std::time::Instant,
    transport: ClusterTransport,
}

impl TokioClusterDriver {
    /// Creates a new [`TokioClusterDriver`] with the given wire transport.
    pub fn new(transport: ClusterTransport) -> Self {
        Self {
            epoch: std::time::Instant::now(),
            transport,
        }
    }
}

type TokioCtx = NodeTransportContext<TokioLocalRuntime, TokioClusterDriver>;

impl ClusterDriver<TokioLocalRuntime> for TokioClusterDriver {
    type DialStream = TokioDialStream;

    #[inline]
    fn now(&self) -> Instant {
        let nanos = u64::try_from(self.epoch.elapsed().as_nanos()).unwrap_or(u64::MAX);
        Instant::from_nanos(nanos)
    }

    fn dial<'a>(
        &'a self,
        addr: SocketAddr,
        timeout: Duration,
        ctx: &'a Arc<TokioCtx>,
        _runtime: &'a TokioLocalRuntime,
        link_stop: Option<&'a ShutdownSignal>,
    ) -> DialFuture<'a, Self::DialStream> {
        #[cfg(loom)]
        {
            let _ = (addr, timeout, ctx, link_stop);
            Box::pin(async move { None })
        }
        #[cfg(not(loom))]
        Box::pin(async move {
            match &self.transport {
                ClusterTransport::Tcp => {
                    let tcp_res = race_shutdown(
                        race_io_timeout(TcpStream::connect(addr), timeout),
                        &ctx.shutdown,
                        link_stop,
                    )
                    .await?;
                    let tcp = match tcp_res {
                        Ok(s) => s,
                        Err(err) => return Some(Err(ClusterIoError::from(err))),
                    };
                    configure_tcp_stream(&tcp, &ctx.config);
                    Some(Ok(TokioDialStream(DialStreamInner::Tcp(tcp))))
                }
                #[cfg(feature = "tls")]
                ClusterTransport::Tls(tls_cfg) => {
                    let tcp_res = race_shutdown(
                        race_io_timeout(TcpStream::connect(addr), timeout),
                        &ctx.shutdown,
                        link_stop,
                    )
                    .await?;
                    let tcp = match tcp_res {
                        Ok(s) => s,
                        Err(err) => return Some(Err(ClusterIoError::from(err))),
                    };
                    configure_tcp_stream(&tcp, &ctx.config);
                    let sni = tls_cfg.server_name_for(addr);
                    let hs_timeout = timeout.min(ctx.config.handshake_timeout);
                    let tls_res = race_shutdown(
                        race_io_timeout(
                            TokioTlsStream::connect(tcp, Arc::clone(&tls_cfg.client_config), sni),
                            hs_timeout,
                        ),
                        &ctx.shutdown,
                        link_stop,
                    )
                    .await?;
                    match tls_res {
                        Ok(tls) => Some(Ok(TokioDialStream(DialStreamInner::Tls(Box::new(tls))))),
                        Err(err) => Some(Err(ClusterIoError::from(err))),
                    }
                }
            }
        })
    }

    fn run_dialed_session(
        &self,
        stream: Self::DialStream,
        reader: FrameReader,
        lane: OutboundLane,
        conn_stop: ShutdownSignal,
        effective_max_frame: usize,
        outbound_state: OutboundSessionRef,
        ctx: Arc<TokioCtx>,
        runtime: TokioLocalRuntime,
    ) -> Pin<Box<dyn Future<Output = ()>>> {
        #[cfg(loom)]
        {
            let _ = (
                stream,
                reader,
                lane,
                conn_stop,
                effective_max_frame,
                outbound_state,
                ctx,
                runtime,
            );
            Box::pin(async move {})
        }
        #[cfg(not(loom))]
        Box::pin(async move {
            match stream.0 {
                DialStreamInner::Tcp(tcp) => {
                    let (read_half, write_half) = tcp.into_split();
                    run_connection_session(
                        TokioReadWrap(read_half),
                        TokioWriteWrap(write_half),
                        reader,
                        lane,
                        conn_stop,
                        effective_max_frame,
                        Some(outbound_state),
                        ctx,
                        runtime,
                    )
                    .await;
                }
                #[cfg(feature = "tls")]
                DialStreamInner::Tls(tls) => {
                    let (read_half, write_half) = tls.split();
                    run_connection_session(
                        read_half,
                        write_half,
                        reader,
                        lane,
                        conn_stop,
                        effective_max_frame,
                        Some(outbound_state),
                        ctx,
                        runtime,
                    )
                    .await;
                }
            }
        })
    }

    fn start_inbound_listener(
        &self,
        ctx: Arc<TokioCtx>,
    ) -> Pin<Box<dyn Future<Output = Result<SocketAddr, ClusterError>>>> {
        #[cfg(loom)]
        {
            let _ = ctx;
            Box::pin(async move { Err(ClusterError::Closed) })
        }
        #[cfg(not(loom))]
        Box::pin(async move {
            let (reply, rx) = ReplyTo::<Result<SocketAddr, io::Error>>::channel();
            let ctx_s0 = Arc::clone(&ctx);
            ctx.invoker
                .exec_on_shard(ShardId::LOCAL, move |sys| {
                    let rt = sys.runtime().clone();
                    match &ctx_s0.driver.transport {
                        ClusterTransport::Tcp => bind_tcp_listener_on_shard0(ctx_s0, rt, reply),
                        #[cfg(feature = "tls")]
                        ClusterTransport::Tls(_) => bind_tcp_listener_on_shard0(ctx_s0, rt, reply),
                    }
                })
                .await
                .map_err(|_| ClusterError::Closed)?;

            match rx.await {
                Ok(Ok(addr)) => Ok(addr),
                Ok(Err(io_err)) => Err(ClusterError::from(io_err)),
                Err(_) => Err(ClusterError::Closed),
            }
        })
    }
}

#[cfg(not(loom))]
fn bind_tcp_listener_on_shard0(
    ctx_s0: Arc<TokioCtx>,
    runtime: TokioLocalRuntime,
    reply: ReplyTo<Result<SocketAddr, io::Error>>,
) {
    let bind_res = (|| -> io::Result<TcpListener> {
        let addr = ctx_s0.config.listen_addr;
        let socket = Socket::new(Domain::for_address(addr), Type::STREAM, Some(Protocol::TCP))?;
        #[cfg(unix)]
        socket.set_reuse_address(true)?;
        socket.set_nonblocking(true)?;
        socket.bind(&addr.into())?;
        socket.listen(1024)?;
        let std_listener: std::net::TcpListener = socket.into();
        TcpListener::from_std(std_listener)
    })();
    match bind_res {
        Ok(listener) => match listener.local_addr() {
            Ok(bound_addr) => {
                record_bound_listen_addr(&ctx_s0, bound_addr);
                let _ = reply.send(Ok(bound_addr));
                tokio::task::spawn_local(run_accept_loop(listener, ctx_s0, runtime));
            }
            Err(err) => {
                let _ = reply.send(Err(err));
            }
        },
        Err(err) => {
            let _ = reply.send(Err(err));
        }
    }
}

#[cfg(not(loom))]
async fn run_accept_loop(
    listener: TcpListener,
    ctx: Arc<TokioCtx>,
    runtime: TokioLocalRuntime,
) {
    loop {
        let accepted = race_shutdown(listener.accept(), &ctx.shutdown, None).await;
        let Some(accept_res) = accepted else {
            break;
        };

        let (stream, peer_addr) = match accept_res {
            Ok(pair) => pair,
            Err(err) if matches!(err.raw_os_error(), Some(12 | 23 | 24)) => {
                let _ = race_shutdown(
                    tokio::time::sleep(Duration::from_millis(20)),
                    &ctx.shutdown,
                    None,
                )
                .await;
                continue;
            }
            Err(_) => {
                if ctx.shutdown.is_triggered() {
                    break;
                }
                let _ = race_shutdown(
                    tokio::time::sleep(Duration::from_millis(10)),
                    &ctx.shutdown,
                    None,
                )
                .await;
                continue;
            }
        };

        if ctx.admit_inbound_addr(peer_addr).is_err() {
            drop(stream);
            continue;
        }

        let Some(guard) = ctx.try_acquire_inbound_conn() else {
            if matches!(ctx.driver.transport, ClusterTransport::Tcp) {
                if let Some(rej_guard) = ctx.try_acquire_reject_writer() {
                    let ctx_rej = Arc::clone(&ctx);
                    let rt_rej = runtime.clone();
                    let mut wrapped = TokioTcpWrap(stream);
                    tokio::task::spawn_local(async move {
                        let _rej_guard = rej_guard;
                        let ack = make_connection_limit_ack(&ctx_rej);
                        let timeout = ctx_rej.config.handshake_timeout.min(REJECT_WRITE_MAX_TIMEOUT);
                        let _ = race_shutdown(
                            write_single_frame_timeout_on(
                                &mut wrapped,
                                &ack,
                                ctx_rej.config.enable_crc32c,
                                ctx_rej.config.max_frame_bytes,
                                &rt_rej,
                                timeout,
                            ),
                            &ctx_rej.shutdown,
                            None,
                        )
                        .await;
                    });
                } else {
                    drop(stream);
                }
            } else {
                drop(stream);
            }
            continue;
        };

        let ctx_hs = Arc::clone(&ctx);
        let rt_hs = runtime.clone();
        tokio::task::spawn_local(handle_inbound_handshake(stream, guard, ctx_hs, rt_hs));
    }
}

#[cfg(not(loom))]
async fn handle_inbound_handshake(
    stream: TcpStream,
    guard: InboundConnGuard,
    ctx: Arc<TokioCtx>,
    runtime: TokioLocalRuntime,
) {
    configure_tcp_stream(&stream, &ctx.config);

    #[cfg(feature = "tls")]
    if let ClusterTransport::Tls(ref tls_cfg) = ctx.driver.transport {
        let tls_res = race_shutdown(
            race_io_timeout(
                TokioTlsStream::accept(stream, Arc::clone(&tls_cfg.server_config)),
                ctx.config.handshake_timeout,
            ),
            &ctx.shutdown,
            None,
        )
        .await;
        let Some(Ok(mut tls_stream)) = tls_res else {
            ctx.stats.record_rejected_inbound();
            return;
        };
        let Some(InboundHelloOutcome {
            assigned_shard,
            effective_max,
            conn_stop,
            lane,
            session_guard,
            leftover,
        }) = perform_inbound_hello_handshake(&mut tls_stream, &ctx, &runtime).await
        else {
            return;
        };

        if assigned_shard == ShardId::LOCAL {
            let _guard = guard;
            let _session_guard = session_guard;
            let (read_half, write_half) = tls_stream.split();
            let shard_reader = FrameReader::with_prefill(leftover, effective_max);
            run_connection_session(
                read_half,
                write_half,
                shard_reader,
                lane,
                conn_stop,
                effective_max,
                None,
                ctx,
                runtime,
            )
            .await;
            return;
        }

        let Ok((std_tcp, mut detached_tls)) = tls_stream.into_rebind_parts() else {
            return;
        };
        let invoker = ctx.invoker.clone();
        let shutdown_check = ctx.shutdown.clone();
        let _ = race_shutdown(
            invoker.exec_on_shard(assigned_shard, move |sys| {
                if ctx.shutdown.is_triggered() || conn_stop.is_triggered() {
                    drop(std_tcp);
                    drop(detached_tls);
                    drop(guard);
                    drop(session_guard);
                    return;
                }
                if std_tcp.set_nonblocking(true).is_err() {
                    return;
                }
                let Ok(bound) = TcpStream::from_std(std_tcp) else {
                    return;
                };
                let shard_rt = sys.runtime().clone();
                tokio::task::spawn_local(async move {
                    let _guard = guard;
                    let _session_guard = session_guard;
                    configure_tcp_stream(&bound, &ctx.config);
                    detached_tls.rebind_tcp(bound);
                    let (read_half, write_half) = detached_tls.split();
                    let shard_reader = FrameReader::with_prefill(leftover, effective_max);
                    run_connection_session(
                        read_half,
                        write_half,
                        shard_reader,
                        lane,
                        conn_stop,
                        effective_max,
                        None,
                        ctx,
                        shard_rt,
                    )
                    .await;
                });
            }),
            &shutdown_check,
            None,
        )
        .await;
        return;
    }

    let mut tcp_wrap = TokioTcpWrap(stream);
    let Some(InboundHelloOutcome {
        assigned_shard,
        effective_max,
        conn_stop,
        lane,
        session_guard,
        leftover,
    }) = perform_inbound_hello_handshake(&mut tcp_wrap, &ctx, &runtime).await
    else {
        return;
    };
    let stream = tcp_wrap.0;

    if assigned_shard == ShardId::LOCAL {
        let _guard = guard;
        let _session_guard = session_guard;
        let (read_half, write_half) = stream.into_split();
        let shard_reader = FrameReader::with_prefill(leftover, effective_max);
        run_connection_session(
            TokioReadWrap(read_half),
            TokioWriteWrap(write_half),
            shard_reader,
            lane,
            conn_stop,
            effective_max,
            None,
            ctx,
            runtime,
        )
        .await;
        return;
    }

    let Ok(std_tcp) = stream.into_std() else {
        return;
    };
    let invoker = ctx.invoker.clone();
    let shutdown_check = ctx.shutdown.clone();
    let _ = race_shutdown(
        invoker.exec_on_shard(assigned_shard, move |sys| {
            if ctx.shutdown.is_triggered() || conn_stop.is_triggered() {
                drop(std_tcp);
                drop(guard);
                drop(session_guard);
                return;
            }
            if std_tcp.set_nonblocking(true).is_err() {
                return;
            }
            let Ok(bound) = TcpStream::from_std(std_tcp) else {
                return;
            };
            let shard_rt = sys.runtime().clone();
            tokio::task::spawn_local(async move {
                let _guard = guard;
                let _session_guard = session_guard;
                configure_tcp_stream(&bound, &ctx.config);
                let (read_half, write_half) = bound.into_split();
                let shard_reader = FrameReader::with_prefill(leftover, effective_max);
                run_connection_session(
                    TokioReadWrap(read_half),
                    TokioWriteWrap(write_half),
                    shard_reader,
                    lane,
                    conn_stop,
                    effective_max,
                    None,
                    ctx,
                    shard_rt,
                )
                .await;
            });
        }),
        &shutdown_check,
        None,
    )
    .await;
}

/// Crash-safe Tokio [`RaftStateStorage`] persisting Raft state atomically via
/// temporary file write + `sync_all` + atomic `rename` + directory fsync.
#[derive(Clone, Debug)]
pub struct TokioRaftStateStorage {
    dir: PathBuf,
}

impl TokioRaftStateStorage {
    /// Creates a [`TokioRaftStateStorage`] rooted at `dir`.
    pub fn new(dir: impl Into<PathBuf>) -> Self {
        Self { dir: dir.into() }
    }

    /// Returns the state directory path.
    #[inline]
    pub fn dir(&self) -> &Path {
        &self.dir
    }
}

impl RaftStateStorage for TokioRaftStateStorage {
    fn load(
        &self,
    ) -> Pin<Box<dyn Future<Output = Result<Option<RaftPersistentState>, ClusterError>> + '_>> {
        Box::pin(async move {
            let final_path = self.dir.join(RAFT_STATE_FILE);
            let raw = tokio::task::spawn_blocking(move || match std::fs::read(&final_path) {
                Ok(bytes) => Ok(Some(bytes)),
                Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(None),
                Err(err) => Err(err),
            })
            .await
            .map_err(|_| ClusterError::Closed)??;

            let Some(raw) = raw else {
                return Ok(None);
            };
            let state = decode_raft_state(&raw).map_err(|err| {
                ClusterError::InvalidConfig(format!("corrupt raft state file: {err}"))
            })?;
            Ok(Some(state))
        })
    }

    fn persist(
        &self,
        state: RaftPersistentState,
    ) -> Pin<Box<dyn Future<Output = Result<(), ClusterError>> + '_>> {
        #[cfg(loom)]
        {
            let _ = state;
            Box::pin(async move { Ok(()) })
        }
        #[cfg(not(loom))]
        Box::pin(async move {
            let dir_owned = self.dir.clone();
            let dir_for_create = dir_owned.clone();
            tokio::task::spawn_blocking(move || std::fs::create_dir_all(&dir_for_create))
                .await
                .map_err(|_| ClusterError::Closed)??;

            let mut encoded = Vec::new();
            encode_raft_state(&state, &mut encoded).map_err(|err| {
                ClusterError::InvalidConfig(format!("raft state encode error: {err}"))
            })?;

            let tmp_path = dir_owned.join(RAFT_STATE_TMP);
            let final_path = dir_owned.join(RAFT_STATE_FILE);

            atomic_write_file(dir_owned, tmp_path, final_path, encoded, true)
                .await
                .map_err(|err| ClusterError::Runtime(format!("raft state persistence error: {err}")))
        })
    }
}
