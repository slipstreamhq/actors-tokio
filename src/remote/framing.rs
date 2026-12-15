//! Pluggable Tokio async frame reader/writer and multi-waiter shutdown signal.
//!
//! Abstracts frame I/O over [`AsyncFrameRead`] and [`AsyncFrameWrite`] (implemented
//! for Tokio's [`TcpStream`], [`OwnedReadHalf`], and [`OwnedWriteHalf`]) so plaintext TCP
//! and optional TLS 1.3 transports share the exact same framing and link loops.

use core::{
    fmt,
    future::Future,
    pin::Pin,
    task::{Context, Poll, Waker},
    time::Duration,
};
use std::{
    collections::VecDeque,
    io::{self, IoSlice},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
};

use actor_core::{
    REMOTE_FRAME_HEADER_LEN, TraceContext, WireError, WireFrame, WireHeader,
    decode_frame_body_with_trace, decode_frame_header, encode_frame,
};
#[cfg(not(loom))]
use tokio::{
    io::{AsyncReadExt, AsyncWrite, AsyncWriteExt},
    net::{
        TcpStream,
        tcp::{OwnedReadHalf, OwnedWriteHalf},
    },
};

use crate::runtime::tokio_timeout;

/// Errors produced while reading or writing wire frames over a transport stream.
#[derive(Debug)]
pub enum RemoteIoError {
    /// Underlying socket/stream I/O error.
    Io(io::Error),
    /// Wire framing or CRC32C protocol violation.
    Wire(WireError),
    /// Operation timed out before completing.
    TimedOut,
    /// Peer closed the connection cleanly mid-frame.
    UnexpectedEof,
}

impl fmt::Display for RemoteIoError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Io(err) => write!(f, "remote stream I/O error: {err}"),
            Self::Wire(err) => write!(f, "remote wire protocol error: {err}"),
            Self::TimedOut => f.write_str("remote stream operation timed out"),
            Self::UnexpectedEof => f.write_str("remote peer closed connection mid-frame"),
        }
    }
}

impl std::error::Error for RemoteIoError {}

impl From<io::Error> for RemoteIoError {
    fn from(err: io::Error) -> Self {
        Self::Io(err)
    }
}

impl From<WireError> for RemoteIoError {
    fn from(err: WireError) -> Self {
        Self::Wire(err)
    }
}

/// Pluggable async read half for cluster wire framing (TCP and TLS seam).
pub trait AsyncFrameRead {
    /// Appends bytes read from the stream into `buf`'s spare capacity.
    ///
    /// Returns `Ok(0)` unconditionally on end-of-stream.
    fn read_into_vec(&mut self, buf: &mut Vec<u8>) -> impl Future<Output = io::Result<usize>>;
}

/// Pluggable async write half for cluster wire framing (TCP and TLS seam).
pub trait AsyncFrameWrite {
    /// Writes all slices in `bufs` in order.
    fn write_all_slices(
        &mut self,
        bufs: &mut [IoSlice<'_>],
    ) -> impl Future<Output = io::Result<()>>;
}

#[cfg(not(loom))]
pub(crate) async fn write_all_vectored_async<W: AsyncWrite + Unpin>(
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
impl AsyncFrameRead for TcpStream {
    #[inline]
    async fn read_into_vec(&mut self, buf: &mut Vec<u8>) -> io::Result<usize> {
        self.read_buf(buf).await
    }
}

#[cfg(not(loom))]
impl AsyncFrameRead for OwnedReadHalf {
    #[inline]
    async fn read_into_vec(&mut self, buf: &mut Vec<u8>) -> io::Result<usize> {
        self.read_buf(buf).await
    }
}

#[cfg(not(loom))]
impl AsyncFrameWrite for TcpStream {
    #[inline]
    async fn write_all_slices(&mut self, bufs: &mut [IoSlice<'_>]) -> io::Result<()> {
        write_all_vectored_async(self, bufs).await
    }
}

#[cfg(not(loom))]
impl AsyncFrameWrite for OwnedWriteHalf {
    #[inline]
    async fn write_all_slices(&mut self, bufs: &mut [IoSlice<'_>]) -> io::Result<()> {
        write_all_vectored_async(self, bufs).await
    }
}

const READ_CHUNK_MIN_SPARE: usize = 4096;
const COMPACT_THRESHOLD: usize = 8192;
const MAX_IDLE_READ_BUF_CAP: usize = 64 * 1024;

/// Streaming binary frame decoder enforcing `max_frame_bytes` before body allocation
/// and preserving leftover bytes across Shard 0 to target-shard handoffs.
#[derive(Debug)]
pub struct FrameReader {
    buf: Vec<u8>,
    head: usize,
    max_frame_bytes: usize,
    pending_header: Option<WireHeader>,
}

impl FrameReader {
    /// Creates an empty [`FrameReader`] enforcing `max_frame_bytes`.
    pub fn new(max_frame_bytes: usize) -> Self {
        Self::with_prefill(Vec::new(), max_frame_bytes)
    }

    /// Creates a [`FrameReader`] seeded with `prefill` leftover bytes read during
    /// connection handshake prior to target-shard migration.
    pub fn with_prefill(prefill: Vec<u8>, max_frame_bytes: usize) -> Self {
        Self {
            buf: prefill,
            head: 0,
            max_frame_bytes,
            pending_header: None,
        }
    }

    /// Updates the negotiated per-connection frame ceiling (clamped down after `HelloAck`).
    pub fn set_max_frame_bytes(&mut self, max_frame_bytes: usize) {
        self.max_frame_bytes = max_frame_bytes;
    }

    /// Consumes this reader and returns any unread pipelined bytes still buffered.
    pub fn into_leftover(self) -> Vec<u8> {
        if self.head == 0 {
            self.buf
        } else if self.head >= self.buf.len() {
            Vec::new()
        } else {
            self.buf[self.head..].to_vec()
        }
    }

    /// Reads and decodes the next [`WireFrame`] from `reader`.
    ///
    /// Returns `Ok(None)` if the peer closed cleanly on an exact frame boundary.
    pub async fn read_frame<R: AsyncFrameRead>(
        &mut self,
        reader: &mut R,
    ) -> Result<Option<WireFrame>, RemoteIoError> {
        Ok(self.read_frame_with_trace(reader).await?.map(|(f, _)| f))
    }

    /// Reads and decodes the next [`WireFrame`] alongside any attached W3C [`TraceContext`].
    ///
    /// Returns `Ok(None)` if the peer closed cleanly on an exact frame boundary.
    pub async fn read_frame_with_trace<R: AsyncFrameRead>(
        &mut self,
        reader: &mut R,
    ) -> Result<Option<(WireFrame, Option<TraceContext>)>, RemoteIoError> {
        loop {
            let available = self.buf.len() - self.head;

            if let Some(header) = self.pending_header {
                let needed = REMOTE_FRAME_HEADER_LEN
                    .checked_add(header.remaining_len())
                    .ok_or(WireError::FrameTooLarge {
                        len: header.body_len as usize,
                        max: self.max_frame_bytes,
                    })?;
                if available >= needed {
                    let body_start = self.head + REMOTE_FRAME_HEADER_LEN;
                    let body_end = self.head + needed;
                    let (frame, trace) =
                        decode_frame_body_with_trace(header, &self.buf[body_start..body_end])?;
                    self.head = body_end;
                    self.pending_header = None;
                    self.maybe_compact();
                    return Ok(Some((frame, trace)));
                }
                let deficit = needed - available;
                self.reserve_for_read(deficit);
            } else if available >= REMOTE_FRAME_HEADER_LEN {
                let header_arr: [u8; REMOTE_FRAME_HEADER_LEN] = self.buf
                    [self.head..self.head + REMOTE_FRAME_HEADER_LEN]
                    .try_into()
                    .expect("header slice length checked");
                let header = decode_frame_header(&header_arr, self.max_frame_bytes)?;
                self.pending_header = Some(header);
                continue;
            } else {
                self.reserve_for_read(READ_CHUNK_MIN_SPARE);
            }

            let read = reader.read_into_vec(&mut self.buf).await?;
            if read == 0 {
                if self.buf.len() == self.head && self.pending_header.is_none() {
                    return Ok(None);
                }
                return Err(RemoteIoError::UnexpectedEof);
            }
        }
    }

    /// Reads one frame with a hard Tokio timer deadline (used for `Hello`/`HelloAck`).
    pub async fn read_frame_timeout<R: AsyncFrameRead>(
        &mut self,
        reader: &mut R,
        timeout: Duration,
    ) -> Result<Option<WireFrame>, RemoteIoError> {
        tokio_timeout(timeout, self.read_frame(reader))
            .await
            .unwrap_or(Err(RemoteIoError::TimedOut))
    }

    fn reserve_for_read(&mut self, min_extra: usize) {
        self.maybe_compact();
        let target = min_extra.max(READ_CHUNK_MIN_SPARE);
        let spare = self.buf.capacity() - self.buf.len();
        if spare < target && self.head > 0 {
            self.compact_now();
        }
        let spare = self.buf.capacity() - self.buf.len();
        if spare < target {
            self.buf.reserve(target);
        }
    }

    fn compact_now(&mut self) {
        if self.head == self.buf.len() {
            self.buf.clear();
            self.head = 0;
            if self.buf.capacity() > MAX_IDLE_READ_BUF_CAP {
                self.buf.shrink_to(MAX_IDLE_READ_BUF_CAP);
            }
        } else if self.head > 0 {
            self.buf.copy_within(self.head.., 0);
            let remaining = self.buf.len() - self.head;
            self.buf.truncate(remaining);
            self.head = 0;
        }
    }

    fn maybe_compact(&mut self) {
        if self.head == self.buf.len() || self.head >= COMPACT_THRESHOLD {
            self.compact_now();
        }
    }
}

/// Encodes and writes a single [`WireFrame`] to `writer` (used for handshakes).
pub async fn write_single_frame<W: AsyncFrameWrite>(
    writer: &mut W,
    frame: &WireFrame,
    with_crc32c: bool,
    max_frame_bytes: usize,
) -> Result<(), RemoteIoError> {
    let mut buf = Vec::with_capacity(64);
    encode_frame(frame, with_crc32c, max_frame_bytes, &mut buf)?;
    let mut slices = [IoSlice::new(&buf)];
    writer.write_all_slices(&mut slices).await?;
    Ok(())
}

/// Encodes and writes a single [`WireFrame`] with a hard Tokio timer deadline.
pub async fn write_single_frame_timeout<W: AsyncFrameWrite>(
    writer: &mut W,
    frame: &WireFrame,
    with_crc32c: bool,
    max_frame_bytes: usize,
    timeout: Duration,
) -> Result<(), RemoteIoError> {
    tokio_timeout(
        timeout,
        write_single_frame(writer, frame, with_crc32c, max_frame_bytes),
    )
    .await
    .unwrap_or(Err(RemoteIoError::TimedOut))
}

/// Writes a batch of pre-encoded wire frames in a single vectored write call.
pub async fn write_encoded_batch<W: AsyncFrameWrite>(
    writer: &mut W,
    batch: &[Vec<u8>],
) -> io::Result<()> {
    if batch.is_empty() {
        return Ok(());
    }
    let mut slices: Vec<IoSlice<'_>> = batch.iter().map(|b| IoSlice::new(b.as_slice())).collect();
    writer.write_all_slices(&mut slices).await
}

struct ShutdownWaiter {
    id: u64,
    waker: Waker,
}

struct ShutdownInner {
    triggered: AtomicBool,
    waiters: Mutex<ShutdownWaiters>,
}

struct ShutdownWaiters {
    next_id: u64,
    list: VecDeque<ShutdownWaiter>,
}

/// Multi-waiter, cancellation-safe broadcast signal used to stop accept, reader,
/// and writer tasks cleanly across all Tokio shards.
#[derive(Clone)]
pub struct ShutdownSignal {
    inner: Arc<ShutdownInner>,
}

impl fmt::Debug for ShutdownSignal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ShutdownSignal")
            .field("triggered", &self.is_triggered())
            .finish()
    }
}

impl Default for ShutdownSignal {
    fn default() -> Self {
        Self::new()
    }
}

impl ShutdownSignal {
    /// Creates a new untriggered shutdown signal.
    pub fn new() -> Self {
        Self {
            inner: Arc::new(ShutdownInner {
                triggered: AtomicBool::new(false),
                waiters: Mutex::new(ShutdownWaiters {
                    next_id: 1,
                    list: VecDeque::new(),
                }),
            }),
        }
    }

    /// Returns `true` if [`Self::trigger`] has been called.
    #[inline]
    pub fn is_triggered(&self) -> bool {
        self.inner.triggered.load(Ordering::Acquire)
    }

    /// Triggers the signal and wakes every currently awaiting task strictly outside the lock.
    pub fn trigger(&self) {
        self.inner.triggered.store(true, Ordering::Release);
        let wakers: Vec<Waker> = {
            let mut guard = self.inner.waiters.lock().unwrap_or_else(|e| e.into_inner());
            guard.list.drain(..).map(|w| w.waker).collect()
        };
        for waker in wakers {
            waker.wake();
        }
    }

    /// Returns a future resolving once [`Self::trigger`] has been called.
    pub fn wait(&self) -> ShutdownWaitFuture {
        ShutdownWaitFuture {
            inner: Arc::clone(&self.inner),
            waiter_id: None,
        }
    }
}

/// Future returned by [`ShutdownSignal::wait`], deregistering its waiter on `Drop`.
pub struct ShutdownWaitFuture {
    inner: Arc<ShutdownInner>,
    waiter_id: Option<u64>,
}

impl fmt::Debug for ShutdownWaitFuture {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ShutdownWaitFuture").finish()
    }
}

impl Future for ShutdownWaitFuture {
    type Output = ();

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        if self.inner.triggered.load(Ordering::Acquire) {
            return Poll::Ready(());
        }
        let mut guard = self.inner.waiters.lock().unwrap_or_else(|e| e.into_inner());
        if self.inner.triggered.load(Ordering::Acquire) {
            return Poll::Ready(());
        }
        let mut replaced_waker = None;
        if let Some(id) = self.waiter_id
            && let Some(entry) = guard.list.iter_mut().find(|w| w.id == id)
        {
            if !entry.waker.will_wake(cx.waker()) {
                replaced_waker = Some(core::mem::replace(&mut entry.waker, cx.waker().clone()));
            }
            drop(guard);
            drop(replaced_waker);
            return Poll::Pending;
        }
        let id = guard.next_id;
        guard.next_id = guard.next_id.wrapping_add(1).max(1);
        guard.list.push_back(ShutdownWaiter {
            id,
            waker: cx.waker().clone(),
        });
        drop(guard);
        self.waiter_id = Some(id);
        Poll::Pending
    }
}

impl Drop for ShutdownWaitFuture {
    fn drop(&mut self) {
        if let Some(id) = self.waiter_id.take() {
            let removed = {
                let mut guard = self.inner.waiters.lock().unwrap_or_else(|e| e.into_inner());
                guard
                    .list
                    .iter()
                    .position(|w| w.id == id)
                    .and_then(|pos| guard.list.remove(pos))
            };
            drop(removed);
        }
    }
}

/// Races `fut` against `shutdown` (and optional secondary `stop`), returning `None`
/// if shutdown fired before `fut` completed.
pub async fn race_shutdown<T>(
    fut: impl Future<Output = T>,
    shutdown: &ShutdownSignal,
    conn_stop: Option<&ShutdownSignal>,
) -> Option<T> {
    if shutdown.is_triggered() || conn_stop.is_some_and(ShutdownSignal::is_triggered) {
        return None;
    }
    let mut fut = core::pin::pin!(fut);
    let mut s1 = core::pin::pin!(shutdown.wait());
    let mut s2 = conn_stop.map(ShutdownSignal::wait);
    core::future::poll_fn(|cx| {
        if let Poll::Ready(val) = fut.as_mut().poll(cx) {
            return Poll::Ready(Some(val));
        }
        if s1.as_mut().poll(cx).is_ready() {
            return Poll::Ready(None);
        }
        if let Some(ref mut stop_fut) = s2
            && Pin::new(stop_fut).poll(cx).is_ready()
        {
            return Poll::Ready(None);
        }
        Poll::Pending
    })
    .await
}
