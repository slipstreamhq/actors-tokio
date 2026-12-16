//! Cross-platform Tokio per-shard group-commit Write-Ahead Log ([`TokioWal`]),
//! atomic [`TokioSnapshotStore`], [`TokioOffsetStore`], and [`TokioReminderStore`].
//!
//! Each Tokio `LocalSet` shard owns its own `!Send` [`TokioWal`] with zero
//! cross-thread contention on its in-memory index, a single active file
//! descriptor per shard, automatic group-commit coalescing across concurrent
//! entity actors, segment rotation, CRC32C torn-tail crash recovery, and
//! obsolete-segment pruning. Disk I/O executes on Tokio's blocking thread pool
//! (`tokio::task::spawn_blocking`) so the shard's `LocalSet` event loop never
//! stalls, and file operations work cleanly on Linux, macOS, and Windows.

use core::{
    cell::RefCell,
    fmt,
    future::poll_fn,
    marker::PhantomData,
    task::{Poll, Waker},
    time::Duration,
};
use std::{
    collections::{BTreeMap, VecDeque},
    fs::{File, OpenOptions},
    io::{self, ErrorKind, Write},
    path::{Path, PathBuf},
    rc::Rc,
    sync::{Arc, Mutex},
    time::{Instant, SystemTime, UNIX_EPOCH},
};

use actor_core::{
    Codec, DEFAULT_MAX_FRAME_BYTES, EventEnvelope, EventJournal, JournalError, LocalReplyTo,
    MAX_REMINDERS_PER_STORE, PersistenceId, ProjectionOffset, ProjectionOffsetStore, RecoveryMode,
    ReminderRecord, ReminderStore, SnapshotRecord, SnapshotStore, TabletSnapshotTransfer,
    TabletWalEntityTransfer, TabletWalEventTransfer, TaggedEventEnvelope, TaggedEventStream,
    WalRecordKind, decode_reminders_snapshot, encode_reminders_snapshot,
    wal_format::{
        WAL_SEGMENT_HEADER_LEN, decode_offset_file, decode_single_frame, decode_snapshot,
        encode_delete_marker_frame, encode_event_frame, encode_offset_file, encode_segment_header,
        encode_snapshot, encode_tagged_event_frame, offset_filename_stem, scan_segment,
        snapshot_filename_stem,
    },
};

/// Controls when [`TokioWal`] issues `sync_data` durability barriers.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum SyncPolicy {
    /// Calls `sync_data` once per coalesced group-commit batch before acknowledging callers.
    #[default]
    EveryBatch,
    /// Calls `sync_data` at most once per interval (plus on segment rotation and `close`).
    Periodic(Duration),
    /// Relies on the OS page cache and only calls `sync_data` on explicit [`TokioWal::flush`].
    None,
}

/// Configuration for a per-shard [`TokioWal`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct WalConfig {
    /// Target byte threshold at which the active segment rotates to a new file (default 64 MiB).
    pub segment_size_bytes: u64,
    /// Maximum allowed single WAL frame body size in bytes (default 16 MiB).
    pub max_frame_bytes: usize,
    /// Durability barrier policy (default [`SyncPolicy::EveryBatch`]).
    pub sync_policy: SyncPolicy,
    /// Whether to sync the parent directory on Unix when creating a new segment file.
    pub sync_dir_on_rotate: bool,
    /// Maximum number of queued append commands coalesced into one group-commit batch.
    pub max_batch_ops: usize,
    /// Recovery behavior when scanning the last (active) segment during [`TokioWal::open`].
    pub active_recovery_mode: RecoveryMode,
}

impl Default for WalConfig {
    fn default() -> Self {
        Self {
            segment_size_bytes: 64 * 1024 * 1024,
            max_frame_bytes: DEFAULT_MAX_FRAME_BYTES,
            sync_policy: SyncPolicy::EveryBatch,
            sync_dir_on_rotate: true,
            max_batch_ops: 256,
            active_recovery_mode: RecoveryMode::TruncateTail,
        }
    }
}

impl WalConfig {
    /// Sets the segment rotation byte threshold.
    pub const fn with_segment_size_bytes(mut self, bytes: u64) -> Self {
        self.segment_size_bytes = bytes;
        self
    }

    /// Sets the maximum frame body size in bytes.
    pub const fn with_max_frame_bytes(mut self, bytes: usize) -> Self {
        self.max_frame_bytes = bytes;
        self
    }

    /// Sets the durability [`SyncPolicy`].
    pub const fn with_sync_policy(mut self, policy: SyncPolicy) -> Self {
        self.sync_policy = policy;
        self
    }

    /// Sets whether directory metadata is synced upon segment creation (Unix).
    pub const fn with_sync_dir_on_rotate(mut self, enabled: bool) -> Self {
        self.sync_dir_on_rotate = enabled;
        self
    }

    /// Sets the maximum number of append requests coalesced per group-commit write.
    pub const fn with_max_batch_ops(mut self, max_ops: usize) -> Self {
        self.max_batch_ops = if max_ops == 0 { 1 } else { max_ops };
        self
    }

    /// Sets the recovery mode applied to the active (last) segment on open.
    pub const fn with_active_recovery_mode(mut self, mode: RecoveryMode) -> Self {
        self.active_recovery_mode = mode;
        self
    }
}

/// Summary statistics produced when opening and recovering a [`TokioWal`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct WalRecoveryStats {
    /// Number of existing WAL segment files scanned during open.
    pub segments_loaded: usize,
    /// Total valid event frames indexed during open.
    pub frames_recovered: usize,
    /// Torn or corrupted tail bytes truncated from the active segment during open.
    pub truncated_tail_bytes: usize,
}

/// Point-in-time throughput and group-commit metrics for a shard's [`TokioWal`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct WalMetrics {
    /// Total committed entity append requests.
    pub append_requests: u64,
    /// Total individual event frames written.
    pub frames_written: u64,
    /// Total framed bytes written to WAL segments.
    pub bytes_written: u64,
    /// Total coalesced group-commit disk writes (`append_requests / flushes` = avg batching).
    pub flushes: u64,
    /// Total `sync_data` calls issued.
    pub fdatasyncs: u64,
    /// Number of segment rotations performed.
    pub rotations: u64,
    /// Number of obsolete sealed segments deleted by pruning.
    pub segments_pruned: u64,
}

#[derive(Clone, Copy, Debug)]
struct WalFrameLoc {
    segment_id: u64,
    offset: u64,
    len: usize,
    seq_nr: u64,
}

#[derive(Clone, Debug)]
struct TaggedWalLoc {
    segment_id: u64,
    offset: u64,
    len: usize,
    seq_nr: u64,
    persistence_id: PersistenceId,
}

#[derive(Default)]
struct EntityWalIndex {
    last_seq_nr: u64,
    deleted_to: u64,
    latest_segment_id: u64,
    records: Vec<WalFrameLoc>,
}

struct WalIndex {
    entities: BTreeMap<String, EntityWalIndex>,
    segment_max_seq: BTreeMap<u64, BTreeMap<String, u64>>,
    tag_index: BTreeMap<String, Vec<TaggedWalLoc>>,
}

impl WalIndex {
    fn new() -> Self {
        Self {
            entities: BTreeMap::new(),
            segment_max_seq: BTreeMap::new(),
            tag_index: BTreeMap::new(),
        }
    }

    #[inline]
    fn last_seq_nr(&self, id: &PersistenceId) -> u64 {
        self.entities.get(id.as_str()).map_or(0, |e| e.last_seq_nr)
    }

    #[inline]
    fn deleted_to(&self, id: &PersistenceId) -> u64 {
        self.entities.get(id.as_str()).map_or(0, |e| e.deleted_to)
    }

    fn record_frame_str(&mut self, id: &str, loc: WalFrameLoc) {
        let ent = if let Some(ent) = self.entities.get_mut(id) {
            ent
        } else {
            self.entities.entry(String::from(id)).or_default()
        };
        if loc.seq_nr > ent.last_seq_nr {
            ent.last_seq_nr = loc.seq_nr;
        }
        if loc.segment_id > ent.latest_segment_id {
            ent.latest_segment_id = loc.segment_id;
        }
        if loc.seq_nr > ent.deleted_to {
            ent.records.push(loc);
        }

        let seg_map = self.segment_max_seq.entry(loc.segment_id).or_default();
        if let Some(seg_entry) = seg_map.get_mut(id) {
            if loc.seq_nr > *seg_entry {
                *seg_entry = loc.seq_nr;
            }
        } else {
            seg_map.insert(String::from(id), loc.seq_nr);
        }
    }

    fn record_tagged_frame<I, S>(&mut self, tags: I, loc: TaggedWalLoc)
    where
        I: IntoIterator<Item = S>,
        S: AsRef<str>,
    {
        let mut seen: Vec<String> = Vec::new();
        for tag in tags {
            let s = tag.as_ref();
            if s.is_empty() || seen.iter().any(|existing| existing == s) {
                continue;
            }
            seen.push(String::from(s));
            if let Some(entries) = self.tag_index.get_mut(s) {
                entries.push(loc.clone());
            } else {
                self.tag_index.insert(String::from(s), vec![loc.clone()]);
            }
        }
    }

    fn record_delete_marker_str(&mut self, id: &str, to_seq_nr: u64, segment_id: u64) {
        let ent = if let Some(ent) = self.entities.get_mut(id) {
            ent
        } else {
            self.entities.entry(String::from(id)).or_default()
        };
        if to_seq_nr > ent.deleted_to {
            ent.deleted_to = to_seq_nr;
        }
        if to_seq_nr > ent.last_seq_nr {
            ent.last_seq_nr = to_seq_nr;
        }
        if segment_id > ent.latest_segment_id {
            ent.latest_segment_id = segment_id;
        }
        ent.records.retain(|r| r.seq_nr > ent.deleted_to);

        let seg_map = self.segment_max_seq.entry(segment_id).or_default();
        if let Some(seg_entry) = seg_map.get_mut(id) {
            if to_seq_nr > *seg_entry {
                *seg_entry = to_seq_nr;
            }
        } else {
            seg_map.insert(String::from(id), to_seq_nr);
        }
    }

    fn collect_prunable_segments(&self, active_segment_id: u64) -> Vec<u64> {
        let mut prunable = Vec::new();
        for (&seg_id, entity_maxes) in &self.segment_max_seq {
            if seg_id >= active_segment_id {
                continue;
            }
            let all_obsolete = entity_maxes.iter().all(|(id, &max_seq)| {
                self.entities
                    .get(id.as_str())
                    .is_some_and(|e| e.deleted_to >= max_seq && e.latest_segment_id > seg_id)
            });
            if all_obsolete {
                prunable.push(seg_id);
            }
        }
        prunable
    }

    fn remove_pruned_segment(&mut self, seg_id: u64) {
        self.segment_max_seq.remove(&seg_id);
        for ent in self.entities.values_mut() {
            ent.records.retain(|r| r.segment_id != seg_id);
        }
        self.tag_index.retain(|_, locs| {
            locs.retain(|loc| loc.segment_id != seg_id);
            !locs.is_empty()
        });
    }
}

enum WalCmd {
    AppendUntagged {
        id: PersistenceId,
        expected_seq_nr: u64,
        payloads: Vec<Vec<u8>>,
        reply: LocalReplyTo<Result<u64, JournalError>>,
    },
    Append {
        id: PersistenceId,
        expected_seq_nr: u64,
        entries: Vec<(Vec<String>, Vec<u8>)>,
        reply: LocalReplyTo<Result<u64, JournalError>>,
    },
    DeleteTo {
        id: PersistenceId,
        to_seq_nr: u64,
        reply: LocalReplyTo<Result<(), JournalError>>,
    },
    ImportEntity {
        id: PersistenceId,
        deleted_to: u64,
        events: Vec<TabletWalEventTransfer>,
        reply: LocalReplyTo<Result<u64, JournalError>>,
    },
    Flush {
        reply: LocalReplyTo<Result<(), JournalError>>,
    },
    Prune {
        reply: LocalReplyTo<Result<usize, JournalError>>,
    },
    Close {
        reply: LocalReplyTo<Result<(), JournalError>>,
    },
}

struct WalSharedState {
    dir_path: PathBuf,
    config: WalConfig,
    index: WalIndex,
    recovery: WalRecoveryStats,
    metrics: WalMetrics,
    queue: VecDeque<WalCmd>,
    flusher_waker: Option<Waker>,
    closed: bool,
    flusher_exited: bool,
}

impl WalSharedState {
    fn push_cmd(&mut self, cmd: WalCmd) -> Option<Waker> {
        self.queue.push_back(cmd);
        self.flusher_waker.take()
    }
}

struct TokioWalInner {
    state: Rc<RefCell<WalSharedState>>,
}

impl Drop for TokioWalInner {
    fn drop(&mut self) {
        let waker = {
            let mut s = self.state.borrow_mut();
            s.closed = true;
            s.flusher_waker.take()
        };
        if let Some(w) = waker {
            w.wake();
        }
    }
}

/// Owned file handle passed across `tokio::task::spawn_blocking` boundaries.
type SharedFile = Arc<Mutex<Option<File>>>;

/// Per-shard, zero-lock-index Tokio group-commit Write-Ahead Log (`!Send + Clone`).
///
/// One `TokioWal` instance multiplexes arbitrarily many persistent entity actors on
/// the same Tokio `LocalSet` shard through [`Self::typed`], coalescing concurrent
/// appends into shared `write_all` + `sync_data` operations on Tokio's blocking pool
/// while maintaining strict per-entity optimistic sequence ordering and CRC32C
/// torn-tail crash recovery.
#[derive(Clone)]
pub struct TokioWal {
    inner: Rc<TokioWalInner>,
}

impl fmt::Debug for TokioWal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let s = self.inner.state.borrow();
        f.debug_struct("TokioWal")
            .field("dir", &s.dir_path)
            .field("closed", &s.closed)
            .field("metrics", &s.metrics)
            .finish()
    }
}

impl TokioWal {
    /// Opens (or creates) a per-shard WAL rooted at `dir`, recovering existing segments
    /// and launching the shard-local group-commit flusher task.
    pub async fn open(dir: impl AsRef<Path>, config: WalConfig) -> Result<Self, JournalError> {
        let dir_path = dir.as_ref().to_path_buf();
        let dir_for_blocking = dir_path.clone();

        let (index, recovery, active_file, active_segment_id, write_offset) =
            tokio::task::spawn_blocking(move || open_wal_blocking(&dir_for_blocking, config))
                .await
                .map_err(|_| JournalError::Closed)??;

        let state = Rc::new(RefCell::new(WalSharedState {
            dir_path,
            config,
            index,
            recovery,
            metrics: WalMetrics::default(),
            queue: VecDeque::new(),
            flusher_waker: None,
            closed: false,
            flusher_exited: false,
        }));

        let flusher_state = Rc::clone(&state);
        tokio::task::spawn_local(flusher_loop(
            flusher_state,
            Arc::new(Mutex::new(Some(active_file))),
            active_segment_id,
            write_offset,
        ));

        Ok(Self {
            inner: Rc::new(TokioWalInner { state }),
        })
    }

    /// Returns recovery statistics observed when this WAL was opened.
    #[inline]
    pub fn recovery_stats(&self) -> WalRecoveryStats {
        self.inner.state.borrow().recovery
    }

    /// Returns a point-in-time snapshot of write/group-commit metrics.
    #[inline]
    pub fn metrics(&self) -> WalMetrics {
        self.inner.state.borrow().metrics
    }

    /// Returns the directory containing this shard's WAL segments.
    pub fn dir_path(&self) -> PathBuf {
        self.inner.state.borrow().dir_path.clone()
    }

    /// Wraps this shard WAL with a typed [`Codec<E>`] implementing [`EventJournal<E>`].
    pub fn typed<E, C>(&self, codec: C) -> TypedWalJournal<E, C>
    where
        E: 'static,
        C: Codec<E> + 'static,
    {
        TypedWalJournal {
            wal: self.clone(),
            codec,
            _marker: PhantomData,
        }
    }

    /// Forces all queued writes to be written and synced to disk.
    pub async fn flush(&self) -> Result<(), JournalError> {
        let (reply, rx) = LocalReplyTo::channel();
        let waker = {
            let mut s = self.inner.state.borrow_mut();
            if s.closed || s.flusher_exited {
                return Err(JournalError::Closed);
            }
            s.push_cmd(WalCmd::Flush { reply })
        };
        if let Some(w) = waker {
            w.wake();
        }
        rx.await.map_err(|_| JournalError::Closed)?
    }

    /// Deletes sealed segments whose records have all been superseded by
    /// [`Self::delete_events_to`], returning the number of segment files removed.
    pub async fn prune_segments(&self) -> Result<usize, JournalError> {
        let (reply, rx) = LocalReplyTo::channel();
        let waker = {
            let mut s = self.inner.state.borrow_mut();
            if s.closed || s.flusher_exited {
                return Err(JournalError::Closed);
            }
            s.push_cmd(WalCmd::Prune { reply })
        };
        if let Some(w) = waker {
            w.wake();
        }
        rx.await.map_err(|_| JournalError::Closed)?
    }

    /// Flushes all pending appends, syncs the active segment, closes open file
    /// descriptors, and stops the shard-local flusher task cleanly.
    pub async fn close(&self) -> Result<(), JournalError> {
        let (reply, rx) = LocalReplyTo::channel();
        let waker = {
            let mut s = self.inner.state.borrow_mut();
            if s.flusher_exited {
                s.closed = true;
                return Ok(());
            }
            s.closed = true;
            s.push_cmd(WalCmd::Close { reply })
        };
        if let Some(w) = waker {
            w.wake();
        }
        rx.await.unwrap_or(Ok(()))
    }

    /// Durably records a retention watermark marking events up to `to_seq_nr` for `id`
    /// as superseded by a snapshot so obsolete sealed segments can be pruned safely across
    /// cold restarts while preserving exact per-entity sequence continuity.
    pub async fn delete_events_to(
        &self,
        id: &PersistenceId,
        to_seq_nr: u64,
    ) -> Result<(), JournalError> {
        if to_seq_nr == 0 {
            return Ok(());
        }
        let (reply, rx) = LocalReplyTo::channel();
        let waker = {
            let mut s = self.inner.state.borrow_mut();
            if s.closed || s.flusher_exited {
                return Err(JournalError::Closed);
            }
            s.push_cmd(WalCmd::DeleteTo {
                id: id.clone(),
                to_seq_nr,
                reply,
            })
        };
        if let Some(w) = waker {
            w.wake();
        }
        rx.await.map_err(|_| JournalError::Closed)?
    }

    /// Appends raw encoded event payloads for `id` via the shard group-commit flusher.
    pub async fn append_raw(
        &self,
        id: &PersistenceId,
        expected_seq_nr: u64,
        payloads: Vec<Vec<u8>>,
    ) -> Result<u64, JournalError> {
        if payloads.is_empty() {
            let current = self.inner.state.borrow().index.last_seq_nr(id);
            if current != expected_seq_nr {
                return Err(JournalError::SequenceConflict {
                    persistence_id: id.clone(),
                    expected: expected_seq_nr,
                    actual: current,
                });
            }
            return Ok(current);
        }

        let (reply, rx) = LocalReplyTo::channel();
        let waker = {
            let mut s = self.inner.state.borrow_mut();
            if s.closed || s.flusher_exited {
                return Err(JournalError::Closed);
            }
            s.push_cmd(WalCmd::AppendUntagged {
                id: id.clone(),
                expected_seq_nr,
                payloads,
                reply,
            })
        };
        if let Some(w) = waker {
            w.wake();
        }
        rx.await.map_err(|_| JournalError::Closed)?
    }

    /// Appends raw encoded event payloads with per-event UTF-8 projection tags for `id`.
    pub async fn append_tagged_raw(
        &self,
        id: &PersistenceId,
        expected_seq_nr: u64,
        entries: Vec<(Vec<String>, Vec<u8>)>,
    ) -> Result<u64, JournalError> {
        if entries.is_empty() {
            let current = self.inner.state.borrow().index.last_seq_nr(id);
            if current != expected_seq_nr {
                return Err(JournalError::SequenceConflict {
                    persistence_id: id.clone(),
                    expected: expected_seq_nr,
                    actual: current,
                });
            }
            return Ok(current);
        }

        let (reply, rx) = LocalReplyTo::channel();
        let waker = {
            let mut s = self.inner.state.borrow_mut();
            if s.closed || s.flusher_exited {
                return Err(JournalError::Closed);
            }
            s.push_cmd(WalCmd::Append {
                id: id.clone(),
                expected_seq_nr,
                entries,
                reply,
            })
        };
        if let Some(w) = waker {
            w.wake();
        }
        rx.await.map_err(|_| JournalError::Closed)?
    }

    /// Loads up to `limit` raw tagged events matching `tag` with stream offset strictly
    /// greater than `after_offset` (or from the beginning when `None`), in strict WAL order.
    pub async fn load_tagged_raw(
        &self,
        tag: &str,
        after_offset: Option<ProjectionOffset>,
        limit: usize,
    ) -> Result<Vec<TaggedEventEnvelope<Vec<u8>>>, JournalError> {
        if limit == 0 {
            return Ok(Vec::new());
        }
        let (locs, dir_path, max_frame_bytes) = {
            let s = self.inner.state.borrow();
            let locs: Vec<TaggedWalLoc> = s
                .index
                .tag_index
                .get(tag)
                .map(|entries| {
                    let start_idx = match after_offset {
                        Some(off) => entries.partition_point(|loc| {
                            ProjectionOffset::new(loc.segment_id, loc.offset) <= off
                        }),
                        None => 0,
                    };
                    entries[start_idx..].iter().take(limit).cloned().collect()
                })
                .unwrap_or_default();
            (locs, s.dir_path.clone(), s.config.max_frame_bytes)
        };

        if locs.is_empty() {
            return Ok(Vec::new());
        }

        tokio::task::spawn_blocking(move || {
            let mut results = Vec::with_capacity(locs.len());
            let mut current_seg: Option<(u64, File)> = None;

            for loc in locs {
                let need_open = current_seg
                    .as_ref()
                    .is_none_or(|(seg_id, _)| *seg_id != loc.segment_id);
                if need_open {
                    drop(current_seg.take());
                    let path = segment_path(&dir_path, loc.segment_id);
                    let file = File::open(&path).map_err(io_err_to_journal)?;
                    current_seg = Some((loc.segment_id, file));
                }

                let file = &mut current_seg.as_mut().expect("segment opened").1;
                let raw = read_exact_at_blocking(file, loc.offset, loc.len)?;
                let decoded = decode_single_frame(&raw, loc.offset as usize, max_frame_bytes)?;
                if decoded.persistence_id != loc.persistence_id.as_str()
                    || decoded.seq_nr != loc.seq_nr
                {
                    return Err(JournalError::CorruptData(format!(
                        "indexed tagged WAL frame mismatch for `{}` at seq {}",
                        loc.persistence_id, loc.seq_nr
                    )));
                }
                let tags: Vec<String> = decoded.tags().map(String::from).collect();
                results.push(TaggedEventEnvelope {
                    offset: ProjectionOffset::new(loc.segment_id, loc.offset),
                    persistence_id: loc.persistence_id,
                    seq_nr: decoded.seq_nr,
                    timestamp_ns: decoded.timestamp_ns,
                    tags,
                    event: decoded.payload.to_vec(),
                });
            }
            Ok(results)
        })
        .await
        .map_err(|_| JournalError::Closed)?
    }

    /// Returns all entity [`PersistenceId`]s currently indexed in this shard WAL.
    pub fn persistence_ids(&self) -> Vec<PersistenceId> {
        self.inner
            .state
            .borrow()
            .index
            .entities
            .keys()
            .map(|k| PersistenceId::new(k.clone()))
            .collect()
    }

    /// Returns `(deleted_to, last_seq_nr)` sequence watermarks for `id`.
    #[inline]
    pub fn entity_watermarks(&self, id: &PersistenceId) -> (u64, u64) {
        let s = self.inner.state.borrow();
        (s.index.deleted_to(id), s.index.last_seq_nr(id))
    }

    /// Exports all WAL entities whose [`PersistenceId`] matches `predicate` after flushing
    /// pending shard writes, preserving exact sequence numbers, timestamps, and retention
    /// watermarks for cross-node tablet state migration.
    pub async fn export_matching_entities<P>(
        &self,
        predicate: P,
    ) -> Result<Vec<TabletWalEntityTransfer>, JournalError>
    where
        P: Fn(&PersistenceId) -> bool,
    {
        self.flush().await?;
        let targets: Vec<(PersistenceId, u64)> = {
            let s = self.inner.state.borrow();
            s.index
                .entities
                .iter()
                .filter_map(|(id, ent)| {
                    let pid = PersistenceId::new(id.clone());
                    if predicate(&pid) {
                        Some((pid, ent.deleted_to))
                    } else {
                        None
                    }
                })
                .collect()
        };

        let mut exported = Vec::with_capacity(targets.len());
        for (id, deleted_to) in targets {
            let raw = self.load_raw(&id, deleted_to.saturating_add(1)).await?;
            let events = raw
                .into_iter()
                .map(|(seq_nr, timestamp_ns, payload)| TabletWalEventTransfer {
                    seq_nr,
                    timestamp_ns,
                    payload,
                })
                .collect();
            exported.push(TabletWalEntityTransfer {
                persistence_id: id.as_str().to_owned(),
                deleted_to,
                events,
            });
        }
        Ok(exported)
    }

    /// Durably imports an entity's retention watermark (`deleted_to`) and raw WAL events
    /// into this shard WAL via the group-commit flusher with mandatory `sync_data`.
    pub async fn import_entity_state(
        &self,
        id: &PersistenceId,
        deleted_to: u64,
        events: Vec<TabletWalEventTransfer>,
    ) -> Result<u64, JournalError> {
        let (reply, rx) = LocalReplyTo::channel();
        let waker = {
            let mut s = self.inner.state.borrow_mut();
            if s.closed || s.flusher_exited {
                return Err(JournalError::Closed);
            }
            s.push_cmd(WalCmd::ImportEntity {
                id: id.clone(),
                deleted_to,
                events,
                reply,
            })
        };
        if let Some(w) = waker {
            w.wake();
        }
        rx.await.map_err(|_| JournalError::Closed)?
    }

    /// Loads raw event payloads for `id` with `seq_nr >= from_seq_nr` from WAL segments.
    pub async fn load_raw(
        &self,
        id: &PersistenceId,
        from_seq_nr: u64,
    ) -> Result<Vec<(u64, u64, Vec<u8>)>, JournalError> {
        let (locs, dir_path, max_frame_bytes) = {
            let s = self.inner.state.borrow();
            let locs: Vec<WalFrameLoc> = s
                .index
                .entities
                .get(id.as_str())
                .map(|ent| {
                    ent.records
                        .iter()
                        .copied()
                        .filter(|r| r.seq_nr >= from_seq_nr)
                        .collect()
                })
                .unwrap_or_default();
            (locs, s.dir_path.clone(), s.config.max_frame_bytes)
        };

        if locs.is_empty() {
            return Ok(Vec::new());
        }

        let expected_id = id.clone();
        tokio::task::spawn_blocking(move || {
            let mut results = Vec::with_capacity(locs.len());
            let mut current_seg: Option<(u64, File)> = None;

            for loc in locs {
                let need_open = current_seg
                    .as_ref()
                    .is_none_or(|(seg_id, _)| *seg_id != loc.segment_id);
                if need_open {
                    drop(current_seg.take());
                    let path = segment_path(&dir_path, loc.segment_id);
                    let file = File::open(&path).map_err(io_err_to_journal)?;
                    current_seg = Some((loc.segment_id, file));
                }

                let file = &mut current_seg.as_mut().expect("segment opened").1;
                let raw = read_exact_at_blocking(file, loc.offset, loc.len)?;
                let decoded = decode_single_frame(&raw, loc.offset as usize, max_frame_bytes)?;
                if decoded.persistence_id != expected_id.as_str() || decoded.seq_nr != loc.seq_nr {
                    return Err(JournalError::CorruptData(format!(
                        "indexed WAL frame mismatch for `{expected_id}` at seq {}",
                        loc.seq_nr
                    )));
                }
                results.push((
                    decoded.seq_nr,
                    decoded.timestamp_ns,
                    decoded.payload.to_vec(),
                ));
            }
            Ok(results)
        })
        .await
        .map_err(|_| JournalError::Closed)?
    }
}

/// Typed [`EventJournal<E>`] view over a shared per-shard [`TokioWal`].
pub struct TypedWalJournal<E, C> {
    wal: TokioWal,
    codec: C,
    _marker: PhantomData<fn(E)>,
}

impl<E, C: Clone> Clone for TypedWalJournal<E, C> {
    fn clone(&self) -> Self {
        Self {
            wal: self.wal.clone(),
            codec: self.codec.clone(),
            _marker: PhantomData,
        }
    }
}

impl<E, C: fmt::Debug> fmt::Debug for TypedWalJournal<E, C> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TypedWalJournal")
            .field("wal", &self.wal)
            .field("codec", &self.codec)
            .finish()
    }
}

impl<E, C> TypedWalJournal<E, C> {
    /// Returns a reference to the underlying shard [`TokioWal`].
    #[inline]
    pub fn wal(&self) -> &TokioWal {
        &self.wal
    }
}

impl<E: 'static, C: Codec<E> + 'static> EventJournal<E> for TypedWalJournal<E, C> {
    async fn load_events(
        &self,
        id: &PersistenceId,
        from_seq_nr: u64,
    ) -> Result<Vec<EventEnvelope<E>>, JournalError> {
        let raw_list = self.wal.load_raw(id, from_seq_nr).await?;
        let mut out = Vec::with_capacity(raw_list.len());
        for (seq_nr, timestamp_ns, payload) in raw_list {
            let event = self.codec.decode(&payload)?;
            out.push(EventEnvelope {
                persistence_id: id.clone(),
                seq_nr,
                timestamp_ns,
                event,
            });
        }
        Ok(out)
    }

    async fn append_events(
        &self,
        id: &PersistenceId,
        expected_seq_nr: u64,
        events: &[E],
    ) -> Result<u64, JournalError> {
        let mut payloads = Vec::with_capacity(events.len());
        for ev in events {
            let mut buf = Vec::new();
            self.codec.encode(ev, &mut buf)?;
            payloads.push(buf);
        }
        self.wal.append_raw(id, expected_seq_nr, payloads).await
    }

    async fn append_tagged_events(
        &self,
        id: &PersistenceId,
        expected_seq_nr: u64,
        events: &[E],
        tags: &[Vec<String>],
    ) -> Result<u64, JournalError> {
        let mut entries = Vec::with_capacity(events.len());
        for (idx, ev) in events.iter().enumerate() {
            let mut buf = Vec::new();
            self.codec.encode(ev, &mut buf)?;
            let ev_tags = tags.get(idx).cloned().unwrap_or_default();
            entries.push((ev_tags, buf));
        }
        self.wal
            .append_tagged_raw(id, expected_seq_nr, entries)
            .await
    }

    async fn delete_events_to(
        &self,
        id: &PersistenceId,
        to_seq_nr: u64,
    ) -> Result<(), JournalError> {
        self.wal.delete_events_to(id, to_seq_nr).await
    }
}

impl<E: 'static, C: Codec<E> + 'static> TaggedEventStream<E> for TypedWalJournal<E, C> {
    async fn load_events_by_tag(
        &self,
        tag: &str,
        after_offset: Option<ProjectionOffset>,
        limit: usize,
    ) -> Result<Vec<TaggedEventEnvelope<E>>, JournalError> {
        let raw_list = self.wal.load_tagged_raw(tag, after_offset, limit).await?;
        let mut out = Vec::with_capacity(raw_list.len());
        for raw in raw_list {
            let event = self.codec.decode(&raw.event)?;
            out.push(TaggedEventEnvelope {
                offset: raw.offset,
                persistence_id: raw.persistence_id,
                seq_nr: raw.seq_nr,
                timestamp_ns: raw.timestamp_ns,
                tags: raw.tags,
                event,
            });
        }
        Ok(out)
    }
}

enum StagedFrames {
    SingleUntagged {
        rel_offset: usize,
        len: usize,
        seq_nr: u64,
    },
    Many(Vec<(usize, usize, u64, Vec<String>)>),
}

struct StagedAppend {
    id: PersistenceId,
    new_seq: u64,
    frames: StagedFrames,
    reply: LocalReplyTo<Result<u64, JournalError>>,
}

struct StagedDelete {
    id: PersistenceId,
    to_seq_nr: u64,
    reply: Option<LocalReplyTo<Result<(), JournalError>>>,
}

async fn flusher_loop(
    state: Rc<RefCell<WalSharedState>>,
    active_file: SharedFile,
    mut active_segment_id: u64,
    mut write_offset: u64,
) {
    let mut last_sync = Instant::now();
    let mut dirty_since_sync = false;

    let mut batch: Vec<WalCmd> = Vec::new();
    let mut staged: Vec<StagedAppend> = Vec::new();
    let mut staged_deletes: Vec<StagedDelete> = Vec::new();
    let mut batch_buf: Vec<u8> = Vec::with_capacity(4096);
    let mut flush_replies: Vec<LocalReplyTo<Result<(), JournalError>>> = Vec::new();
    let mut prune_replies: Vec<LocalReplyTo<Result<usize, JournalError>>> = Vec::new();
    let mut close_replies: Vec<LocalReplyTo<Result<(), JournalError>>> = Vec::new();
    let mut immediate_errors: Vec<(LocalReplyTo<Result<u64, JournalError>>, JournalError)> =
        Vec::new();
    let mut immediate_ok_seqs: Vec<(LocalReplyTo<Result<u64, JournalError>>, u64)> = Vec::new();
    let mut immediate_delete_errors: Vec<(LocalReplyTo<Result<(), JournalError>>, JournalError)> =
        Vec::new();
    let mut tentative_seq: BTreeMap<String, u64> = BTreeMap::new();
    let mut tentative_del: BTreeMap<String, u64> = BTreeMap::new();
    let mut success_replies: Vec<(LocalReplyTo<Result<u64, JournalError>>, u64)> = Vec::new();
    let mut delete_replies: Vec<LocalReplyTo<Result<(), JournalError>>> = Vec::new();

    loop {
        batch.clear();
        let has_work = poll_fn(|cx| {
            let mut s = state.borrow_mut();
            if !s.queue.is_empty() {
                let cap = s.config.max_batch_ops;
                let want = s.queue.len().min(cap);
                batch.reserve(want);
                while batch.len() < cap {
                    if let Some(cmd) = s.queue.pop_front() {
                        let is_close = matches!(cmd, WalCmd::Close { .. });
                        batch.push(cmd);
                        if is_close {
                            break;
                        }
                    } else {
                        break;
                    }
                }
                return Poll::Ready(true);
            }
            if s.closed {
                return Poll::Ready(false);
            }
            if s.flusher_waker
                .as_ref()
                .is_none_or(|w| !w.will_wake(cx.waker()))
            {
                s.flusher_waker = Some(cx.waker().clone());
            }
            Poll::Pending
        })
        .await;

        if !has_work {
            break;
        }

        let config = state.borrow().config;
        let track_tentative = batch.len() > 1;

        staged.clear();
        staged_deletes.clear();
        batch_buf.clear();
        flush_replies.clear();
        prune_replies.clear();
        close_replies.clear();
        immediate_errors.clear();
        immediate_ok_seqs.clear();
        immediate_delete_errors.clear();
        if track_tentative {
            tentative_seq.clear();
            tentative_del.clear();
        }
        let mut force_sync = false;

        {
            let s = state.borrow();
            let ts = now_unix_nanos();

            for cmd in batch.drain(..) {
                match cmd {
                    WalCmd::AppendUntagged {
                        id,
                        expected_seq_nr,
                        payloads,
                        reply,
                    } => {
                        let current_seq = if track_tentative {
                            tentative_seq
                                .get(id.as_str())
                                .copied()
                                .unwrap_or_else(|| s.index.last_seq_nr(&id))
                        } else {
                            s.index.last_seq_nr(&id)
                        };
                        if current_seq != expected_seq_nr {
                            immediate_errors.push((
                                reply,
                                JournalError::SequenceConflict {
                                    persistence_id: id,
                                    expected: expected_seq_nr,
                                    actual: current_seq,
                                },
                            ));
                            continue;
                        }

                        if payloads.len() == 1 {
                            let seq = current_seq.saturating_add(1);
                            let rel_offset = batch_buf.len();
                            match encode_event_frame(
                                id.as_str(),
                                seq,
                                ts,
                                &payloads[0],
                                config.max_frame_bytes,
                                &mut batch_buf,
                            ) {
                                Ok(frame_len) => {
                                    if track_tentative {
                                        if let Some(slot) = tentative_seq.get_mut(id.as_str()) {
                                            *slot = seq;
                                        } else {
                                            tentative_seq.insert(String::from(id.as_str()), seq);
                                        }
                                    }
                                    staged.push(StagedAppend {
                                        id,
                                        new_seq: seq,
                                        frames: StagedFrames::SingleUntagged {
                                            rel_offset,
                                            len: frame_len,
                                            seq_nr: seq,
                                        },
                                        reply,
                                    });
                                }
                                Err(err) => {
                                    batch_buf.truncate(rel_offset);
                                    immediate_errors.push((reply, err.into()));
                                }
                            }
                            continue;
                        }

                        let cmd_buf_start = batch_buf.len();
                        let mut frames = Vec::with_capacity(payloads.len());
                        let mut seq = current_seq;
                        let mut encode_err: Option<JournalError> = None;

                        for payload in payloads {
                            seq = seq.saturating_add(1);
                            let rel_offset = batch_buf.len();
                            match encode_event_frame(
                                id.as_str(),
                                seq,
                                ts,
                                &payload,
                                config.max_frame_bytes,
                                &mut batch_buf,
                            ) {
                                Ok(frame_len) => {
                                    frames.push((rel_offset, frame_len, seq, Vec::new()));
                                }
                                Err(err) => {
                                    batch_buf.truncate(cmd_buf_start);
                                    encode_err = Some(err.into());
                                    break;
                                }
                            }
                        }

                        if let Some(err) = encode_err {
                            immediate_errors.push((reply, err));
                        } else {
                            if track_tentative {
                                if let Some(slot) = tentative_seq.get_mut(id.as_str()) {
                                    *slot = seq;
                                } else {
                                    tentative_seq.insert(String::from(id.as_str()), seq);
                                }
                            }
                            staged.push(StagedAppend {
                                id,
                                new_seq: seq,
                                frames: StagedFrames::Many(frames),
                                reply,
                            });
                        }
                    }
                    WalCmd::Append {
                        id,
                        expected_seq_nr,
                        entries,
                        reply,
                    } => {
                        let current_seq = if track_tentative {
                            tentative_seq
                                .get(id.as_str())
                                .copied()
                                .unwrap_or_else(|| s.index.last_seq_nr(&id))
                        } else {
                            s.index.last_seq_nr(&id)
                        };
                        if current_seq != expected_seq_nr {
                            immediate_errors.push((
                                reply,
                                JournalError::SequenceConflict {
                                    persistence_id: id,
                                    expected: expected_seq_nr,
                                    actual: current_seq,
                                },
                            ));
                            continue;
                        }

                        let cmd_buf_start = batch_buf.len();
                        let mut frames = Vec::with_capacity(entries.len());
                        let mut seq = current_seq;
                        let mut encode_err: Option<JournalError> = None;

                        for (tags, payload) in entries {
                            seq = seq.saturating_add(1);
                            let rel_offset = batch_buf.len();
                            match encode_tagged_event_frame(
                                id.as_str(),
                                seq,
                                ts,
                                &tags,
                                &payload,
                                config.max_frame_bytes,
                                &mut batch_buf,
                            ) {
                                Ok(frame_len) => {
                                    frames.push((rel_offset, frame_len, seq, tags));
                                }
                                Err(err) => {
                                    batch_buf.truncate(cmd_buf_start);
                                    encode_err = Some(err.into());
                                    break;
                                }
                            }
                        }

                        if let Some(err) = encode_err {
                            immediate_errors.push((reply, err));
                        } else {
                            if track_tentative {
                                if let Some(slot) = tentative_seq.get_mut(id.as_str()) {
                                    *slot = seq;
                                } else {
                                    tentative_seq.insert(String::from(id.as_str()), seq);
                                }
                            }
                            staged.push(StagedAppend {
                                id,
                                new_seq: seq,
                                frames: StagedFrames::Many(frames),
                                reply,
                            });
                        }
                    }
                    WalCmd::DeleteTo {
                        id,
                        to_seq_nr,
                        reply,
                    } => {
                        match encode_delete_marker_frame(
                            id.as_str(),
                            to_seq_nr,
                            ts,
                            config.max_frame_bytes,
                            &mut batch_buf,
                        ) {
                            Ok(_) => {
                                if track_tentative {
                                    let current_seq = tentative_seq
                                        .get(id.as_str())
                                        .copied()
                                        .unwrap_or_else(|| s.index.last_seq_nr(&id));
                                    if to_seq_nr > current_seq {
                                        if let Some(slot) = tentative_seq.get_mut(id.as_str()) {
                                            *slot = to_seq_nr;
                                        } else {
                                            tentative_seq
                                                .insert(String::from(id.as_str()), to_seq_nr);
                                        }
                                    }
                                    let current_del = tentative_del
                                        .get(id.as_str())
                                        .copied()
                                        .unwrap_or_else(|| s.index.deleted_to(&id));
                                    if to_seq_nr > current_del {
                                        if let Some(slot) = tentative_del.get_mut(id.as_str()) {
                                            *slot = to_seq_nr;
                                        } else {
                                            tentative_del
                                                .insert(String::from(id.as_str()), to_seq_nr);
                                        }
                                    }
                                }
                                staged_deletes.push(StagedDelete {
                                    id,
                                    to_seq_nr,
                                    reply: Some(reply),
                                });
                            }
                            Err(err) => {
                                immediate_delete_errors.push((reply, err.into()));
                            }
                        }
                    }
                    WalCmd::ImportEntity {
                        id,
                        deleted_to,
                        mut events,
                        reply,
                    } => {
                        events.sort_by_key(|ev| ev.seq_nr);
                        let mut cur_seq = if track_tentative {
                            tentative_seq
                                .get(id.as_str())
                                .copied()
                                .unwrap_or_else(|| s.index.last_seq_nr(&id))
                        } else {
                            s.index.last_seq_nr(&id)
                        };
                        let mut cur_del = if track_tentative {
                            tentative_del
                                .get(id.as_str())
                                .copied()
                                .unwrap_or_else(|| s.index.deleted_to(&id))
                        } else {
                            s.index.deleted_to(&id)
                        };

                        let cmd_buf_start = batch_buf.len();
                        let mut pending_dels: Vec<u64> = Vec::new();
                        let mut frames: Vec<(usize, usize, u64, Vec<String>)> = Vec::new();
                        let mut encode_err: Option<JournalError> = None;

                        if deleted_to > cur_del {
                            match encode_delete_marker_frame(
                                id.as_str(),
                                deleted_to,
                                ts,
                                config.max_frame_bytes,
                                &mut batch_buf,
                            ) {
                                Ok(_) => {
                                    cur_del = deleted_to;
                                    if deleted_to > cur_seq {
                                        cur_seq = deleted_to;
                                    }
                                    pending_dels.push(deleted_to);
                                }
                                Err(err) => {
                                    batch_buf.truncate(cmd_buf_start);
                                    encode_err = Some(err.into());
                                }
                            }
                        }

                        if encode_err.is_none() {
                            for ev in &events {
                                if ev.seq_nr <= cur_seq {
                                    continue;
                                }
                                let expected_next = cur_seq.saturating_add(1);
                                if ev.seq_nr > expected_next {
                                    let gap_to = ev.seq_nr.saturating_sub(1);
                                    match encode_delete_marker_frame(
                                        id.as_str(),
                                        gap_to,
                                        ev.timestamp_ns,
                                        config.max_frame_bytes,
                                        &mut batch_buf,
                                    ) {
                                        Ok(_) => {
                                            if gap_to > cur_del {
                                                cur_del = gap_to;
                                            }
                                            cur_seq = gap_to;
                                            pending_dels.push(gap_to);
                                        }
                                        Err(err) => {
                                            batch_buf.truncate(cmd_buf_start);
                                            encode_err = Some(err.into());
                                            break;
                                        }
                                    }
                                }
                                let rel_offset = batch_buf.len();
                                match encode_event_frame(
                                    id.as_str(),
                                    ev.seq_nr,
                                    ev.timestamp_ns,
                                    &ev.payload,
                                    config.max_frame_bytes,
                                    &mut batch_buf,
                                ) {
                                    Ok(frame_len) => {
                                        frames.push((rel_offset, frame_len, ev.seq_nr, Vec::new()));
                                        cur_seq = ev.seq_nr;
                                    }
                                    Err(err) => {
                                        batch_buf.truncate(cmd_buf_start);
                                        encode_err = Some(err.into());
                                        break;
                                    }
                                }
                            }
                        }

                        if let Some(err) = encode_err {
                            immediate_errors.push((reply, err));
                        } else if pending_dels.is_empty() && frames.is_empty() {
                            immediate_ok_seqs.push((reply, cur_seq));
                        } else {
                            force_sync = true;
                            if track_tentative {
                                tentative_seq.insert(String::from(id.as_str()), cur_seq);
                                tentative_del.insert(String::from(id.as_str()), cur_del);
                            }
                            for del_to in pending_dels {
                                staged_deletes.push(StagedDelete {
                                    id: id.clone(),
                                    to_seq_nr: del_to,
                                    reply: None,
                                });
                            }
                            staged.push(StagedAppend {
                                id,
                                new_seq: cur_seq,
                                frames: StagedFrames::Many(frames),
                                reply,
                            });
                        }
                    }
                    WalCmd::Flush { reply } => flush_replies.push(reply),
                    WalCmd::Prune { reply } => prune_replies.push(reply),
                    WalCmd::Close { reply } => close_replies.push(reply),
                }
            }
        }

        for (reply, err) in immediate_errors.drain(..) {
            let _ = reply.send(Err(err));
        }
        for (reply, seq) in immediate_ok_seqs.drain(..) {
            let _ = reply.send(Ok(seq));
        }
        for (reply, err) in immediate_delete_errors.drain(..) {
            let _ = reply.send(Err(err));
        }

        let mut io_failure: Option<JournalError> = None;

        if !batch_buf.is_empty() {
            let need_rotate = write_offset > WAL_SEGMENT_HEADER_LEN as u64
                && write_offset.saturating_add(batch_buf.len() as u64) > config.segment_size_bytes;

            let must_sync = force_sync
                || !flush_replies.is_empty()
                || !close_replies.is_empty()
                || match config.sync_policy {
                    SyncPolicy::EveryBatch => true,
                    SyncPolicy::Periodic(interval) => last_sync.elapsed() >= interval,
                    SyncPolicy::None => false,
                };

            let total_bytes = batch_buf.len() as u64;
            let file_arc = Arc::clone(&active_file);
            let dir_for_write = if need_rotate {
                Some(state.borrow().dir_path.clone())
            } else {
                None
            };
            let cur_seg = active_segment_id;
            let cur_off = write_offset;
            let was_dirty = dirty_since_sync;
            let owned_buf = core::mem::take(&mut batch_buf);

            let (write_outcome, recycled_buf) = match tokio::task::spawn_blocking(move || {
                let res = (|| -> Result<(u64, u64, u64, bool, bool), JournalError> {
                    let mut guard = file_arc.lock().unwrap_or_else(|e| e.into_inner());
                    let mut fdatasyncs = 0u64;
                    let mut rotated = false;
                    let mut seg_id = cur_seg;
                    let mut base_offset = cur_off;

                    if let Some(dir_for_write) = dir_for_write {
                        if was_dirty && let Some(file) = guard.as_mut() {
                            file.sync_data().map_err(io_err_to_journal)?;
                            fdatasyncs += 1;
                        }
                        let next_seg_id = seg_id.saturating_add(1);
                        let next_path = segment_path(&dir_for_write, next_seg_id);
                        let next_file = create_segment_file_blocking(
                            &next_path,
                            config.sync_dir_on_rotate,
                            &dir_for_write,
                        )?;
                        *guard = Some(next_file);
                        seg_id = next_seg_id;
                        base_offset = WAL_SEGMENT_HEADER_LEN as u64;
                        rotated = true;
                    }

                    let file = guard.as_mut().ok_or(JournalError::Closed)?;
                    if let Err(err) = write_all_at_blocking(file, &owned_buf, base_offset) {
                        let _ = file.set_len(base_offset);
                        return Err(err);
                    }

                    let mut synced = false;
                    if must_sync {
                        file.sync_data().map_err(io_err_to_journal)?;
                        fdatasyncs += 1;
                        synced = true;
                    }

                    Ok((seg_id, base_offset, fdatasyncs, rotated, synced))
                })();
                (res, owned_buf)
            })
            .await
            {
                Ok(pair) => pair,
                Err(_) => (Err(JournalError::Closed), Vec::new()),
            };
            batch_buf = if recycled_buf.capacity() > 256 * 1024 {
                Vec::with_capacity(4096)
            } else {
                recycled_buf
            };

            match write_outcome {
                Ok((new_seg_id, base_offset, fdatasyncs, rotated, synced)) => {
                    active_segment_id = new_seg_id;
                    write_offset = base_offset.saturating_add(total_bytes);
                    if synced {
                        dirty_since_sync = false;
                        last_sync = Instant::now();
                    } else {
                        dirty_since_sync = true;
                    }

                    let mut frame_count = 0u64;
                    success_replies.clear();
                    delete_replies.clear();

                    {
                        let mut s = state.borrow_mut();
                        if rotated {
                            s.metrics.rotations += 1;
                        }
                        s.metrics.fdatasyncs += fdatasyncs;
                        for item in staged.drain(..) {
                            match item.frames {
                                StagedFrames::SingleUntagged {
                                    rel_offset,
                                    len,
                                    seq_nr,
                                } => {
                                    frame_count += 1;
                                    let abs_offset = base_offset.saturating_add(rel_offset as u64);
                                    s.index.record_frame_str(
                                        item.id.as_str(),
                                        WalFrameLoc {
                                            segment_id: active_segment_id,
                                            offset: abs_offset,
                                            len,
                                            seq_nr,
                                        },
                                    );
                                }
                                StagedFrames::Many(frames) => {
                                    for (rel_off, len, seq_nr, tags) in frames {
                                        frame_count += 1;
                                        let abs_offset = base_offset.saturating_add(rel_off as u64);
                                        s.index.record_frame_str(
                                            item.id.as_str(),
                                            WalFrameLoc {
                                                segment_id: active_segment_id,
                                                offset: abs_offset,
                                                len,
                                                seq_nr,
                                            },
                                        );
                                        if !tags.is_empty() {
                                            s.index.record_tagged_frame(
                                                &tags,
                                                TaggedWalLoc {
                                                    segment_id: active_segment_id,
                                                    offset: abs_offset,
                                                    len,
                                                    seq_nr,
                                                    persistence_id: item.id.clone(),
                                                },
                                            );
                                        }
                                    }
                                }
                            }
                            success_replies.push((item.reply, item.new_seq));
                        }
                        for del in staged_deletes.drain(..) {
                            s.index.record_delete_marker_str(
                                del.id.as_str(),
                                del.to_seq_nr,
                                active_segment_id,
                            );
                            if let Some(reply) = del.reply {
                                delete_replies.push(reply);
                            }
                        }
                        s.metrics.append_requests += success_replies.len() as u64;
                        s.metrics.frames_written += frame_count;
                        s.metrics.bytes_written += total_bytes;
                        s.metrics.flushes += 1;
                    }

                    for (reply, seq) in success_replies.drain(..) {
                        let _ = reply.send(Ok(seq));
                    }
                    for reply in delete_replies.drain(..) {
                        let _ = reply.send(Ok(()));
                    }
                }
                Err(err) => {
                    io_failure = Some(err.clone());
                    for item in staged.drain(..) {
                        let _ = item.reply.send(Err(err.clone()));
                    }
                    for del in staged_deletes.drain(..) {
                        if let Some(reply) = del.reply {
                            let _ = reply.send(Err(err.clone()));
                        }
                    }
                }
            }
        } else if (!flush_replies.is_empty() || !close_replies.is_empty()) && dirty_since_sync {
            let file_arc = Arc::clone(&active_file);
            let sync_res = tokio::task::spawn_blocking(move || {
                let guard = file_arc.lock().unwrap_or_else(|e| e.into_inner());
                if let Some(file) = guard.as_ref() {
                    file.sync_data().map_err(io_err_to_journal)?;
                }
                Ok::<(), JournalError>(())
            })
            .await
            .map_err(|_| JournalError::Closed)
            .and_then(|r| r);

            match sync_res {
                Ok(()) => {
                    dirty_since_sync = false;
                    last_sync = Instant::now();
                    state.borrow_mut().metrics.fdatasyncs += 1;
                }
                Err(err) => {
                    io_failure = Some(err);
                }
            }
        }

        for reply in flush_replies.drain(..) {
            match &io_failure {
                Some(err) => {
                    let _ = reply.send(Err(err.clone()));
                }
                None => {
                    let _ = reply.send(Ok(()));
                }
            }
        }

        if !prune_replies.is_empty() {
            let (prunable, dir_for_prune) = {
                let s = state.borrow();
                (
                    s.index.collect_prunable_segments(active_segment_id),
                    s.dir_path.clone(),
                )
            };

            let (removed_segs, prune_err) = tokio::task::spawn_blocking(move || {
                let mut removed = Vec::new();
                let mut first_err = None;
                for seg_id in prunable {
                    let path = segment_path(&dir_for_prune, seg_id);
                    match std::fs::remove_file(&path) {
                        Ok(()) => removed.push(seg_id),
                        Err(err) => {
                            first_err = Some(io_err_to_journal(err));
                            break;
                        }
                    }
                }
                (removed, first_err)
            })
            .await
            .unwrap_or_else(|_| (Vec::new(), Some(JournalError::Closed)));

            let removed_count = removed_segs.len();
            if !removed_segs.is_empty() {
                let mut s = state.borrow_mut();
                for seg_id in removed_segs {
                    s.index.remove_pruned_segment(seg_id);
                    s.metrics.segments_pruned += 1;
                }
            }

            for reply in prune_replies.drain(..) {
                match &prune_err {
                    Some(err) => {
                        let _ = reply.send(Err(err.clone()));
                    }
                    None => {
                        let _ = reply.send(Ok(removed_count));
                    }
                }
            }
        }

        if !close_replies.is_empty() {
            let close_res = match io_failure {
                Some(err) => Err(err),
                None => Ok(()),
            };
            let file_arc = Arc::clone(&active_file);
            let _ = tokio::task::spawn_blocking(move || {
                let _ = file_arc.lock().unwrap_or_else(|e| e.into_inner()).take();
            })
            .await;
            let pending_after_close = {
                let mut s = state.borrow_mut();
                s.closed = true;
                s.flusher_exited = true;
                s.flusher_waker = None;
                s.queue.drain(..).collect::<Vec<_>>()
            };
            for reply in close_replies.drain(..) {
                let _ = reply.send(close_res.clone());
            }
            fail_remaining_cmds(pending_after_close);
            return;
        }
    }

    let file_arc = Arc::clone(&active_file);
    let _ = tokio::task::spawn_blocking(move || {
        let mut guard = file_arc.lock().unwrap_or_else(|e| e.into_inner());
        if dirty_since_sync && let Some(file) = guard.as_ref() {
            let _ = file.sync_data();
        }
        let _ = guard.take();
    })
    .await;

    let remaining = {
        let mut s = state.borrow_mut();
        s.closed = true;
        s.flusher_exited = true;
        s.flusher_waker = None;
        s.queue.drain(..).collect::<Vec<_>>()
    };
    fail_remaining_cmds(remaining);
}

fn fail_remaining_cmds(cmds: Vec<WalCmd>) {
    for cmd in cmds {
        match cmd {
            WalCmd::AppendUntagged { reply, .. } | WalCmd::Append { reply, .. } => {
                let _ = reply.send(Err(JournalError::Closed));
            }
            WalCmd::DeleteTo { reply, .. } => {
                let _ = reply.send(Err(JournalError::Closed));
            }
            WalCmd::ImportEntity { reply, .. } => {
                let _ = reply.send(Err(JournalError::Closed));
            }
            WalCmd::Flush { reply } => {
                let _ = reply.send(Err(JournalError::Closed));
            }
            WalCmd::Prune { reply } => {
                let _ = reply.send(Err(JournalError::Closed));
            }
            WalCmd::Close { reply } => {
                let _ = reply.send(Ok(()));
            }
        }
    }
}

/// Atomic Tokio snapshot store writing checksummed snapshots via
/// `write(.tmp) -> sync_data -> close -> rename -> dir_sync` on Tokio's blocking pool.
#[derive(Clone, Debug)]
pub struct TokioSnapshotStore {
    dir_path: PathBuf,
    max_snapshot_bytes: usize,
    sync_dir: bool,
}

impl TokioSnapshotStore {
    /// Opens (creating if needed) a snapshot directory.
    pub async fn open(dir: impl AsRef<Path>) -> Result<Self, JournalError> {
        let dir_path = dir.as_ref().to_path_buf();
        let dir_clone = dir_path.clone();
        tokio::task::spawn_blocking(move || std::fs::create_dir_all(&dir_clone))
            .await
            .map_err(|_| JournalError::Closed)?
            .map_err(io_err_to_journal)?;
        Ok(Self {
            dir_path,
            max_snapshot_bytes: DEFAULT_MAX_FRAME_BYTES,
            sync_dir: true,
        })
    }

    /// Configures the maximum snapshot body size in bytes.
    pub const fn with_max_snapshot_bytes(mut self, bytes: usize) -> Self {
        self.max_snapshot_bytes = bytes;
        self
    }

    /// Configures whether directory metadata is synced after atomic rename (Unix).
    pub const fn with_sync_dir(mut self, enabled: bool) -> Self {
        self.sync_dir = enabled;
        self
    }

    /// Wraps this snapshot store with a typed [`Codec<S>`] implementing [`SnapshotStore<S>`].
    pub fn typed<S, C>(&self, codec: C) -> TypedSnapshotStore<S, C>
    where
        S: 'static,
        C: Codec<S> + 'static,
    {
        TypedSnapshotStore {
            store: self.clone(),
            codec,
            _marker: PhantomData,
        }
    }

    /// Atomically persists a raw snapshot payload for `id` at `seq_nr`.
    pub async fn save_raw(
        &self,
        id: &PersistenceId,
        seq_nr: u64,
        payload: &[u8],
    ) -> Result<(), JournalError> {
        self.save_raw_with_timestamp(id, seq_nr, now_unix_nanos(), payload)
            .await
    }

    async fn save_raw_with_timestamp(
        &self,
        id: &PersistenceId,
        seq_nr: u64,
        timestamp_ns: u64,
        payload: &[u8],
    ) -> Result<(), JournalError> {
        let stem = snapshot_filename_stem(id.as_str());
        let tmp_path = self.dir_path.join(format!("{stem}.snap.tmp"));
        let final_path = self.dir_path.join(format!("{stem}.snap"));

        let mut encoded = Vec::new();
        encode_snapshot(
            id.as_str(),
            seq_nr,
            timestamp_ns,
            payload,
            self.max_snapshot_bytes,
            &mut encoded,
        )?;

        atomic_write_file(
            self.dir_path.clone(),
            tmp_path,
            final_path,
            encoded,
            self.sync_dir,
        )
        .await
    }

    /// Exports all valid checksummed snapshots whose [`PersistenceId`] matches `predicate`
    /// for cross-node tablet state migration.
    pub async fn export_matching_snapshots<P>(
        &self,
        predicate: P,
    ) -> Result<Vec<TabletSnapshotTransfer>, JournalError>
    where
        P: Fn(&PersistenceId) -> bool,
    {
        let dir_path = self.dir_path.clone();
        let max_bytes = self.max_snapshot_bytes;
        type RawSnapshotEntry = (PersistenceId, u64, u64, Vec<u8>);
        let all =
            tokio::task::spawn_blocking(move || -> Result<Vec<RawSnapshotEntry>, JournalError> {
                let mut paths = Vec::new();
                for entry in std::fs::read_dir(&dir_path).map_err(io_err_to_journal)? {
                    let entry = entry.map_err(io_err_to_journal)?;
                    let path = entry.path();
                    if let Some(name) = path.file_name().and_then(|s| s.to_str())
                        && name.ends_with(".snap")
                    {
                        paths.push(path);
                    }
                }
                paths.sort();

                let mut out = Vec::new();
                for path in paths {
                    let raw = match std::fs::read(&path) {
                        Ok(bytes) => bytes,
                        Err(err) if err.kind() == ErrorKind::NotFound => continue,
                        Err(err) => return Err(io_err_to_journal(err)),
                    };
                    let decoded = decode_snapshot(&raw, max_bytes)?;
                    let pid = PersistenceId::try_new(decoded.persistence_id)
                        .map_err(|e| JournalError::CorruptData(e.to_string()))?;
                    out.push((
                        pid,
                        decoded.seq_nr,
                        decoded.timestamp_ns,
                        decoded.payload.to_vec(),
                    ));
                }
                Ok(out)
            })
            .await
            .map_err(|_| JournalError::Closed)??;

        let mut exported = Vec::new();
        for (pid, seq_nr, timestamp_ns, payload) in all {
            if predicate(&pid) {
                exported.push(TabletSnapshotTransfer {
                    persistence_id: pid.as_str().to_owned(),
                    seq_nr,
                    timestamp_ns,
                    payload,
                });
            }
        }
        Ok(exported)
    }

    /// Monotonically and atomically imports a raw snapshot payload for `id`.
    pub async fn import_raw(
        &self,
        id: &PersistenceId,
        seq_nr: u64,
        timestamp_ns: u64,
        payload: &[u8],
    ) -> Result<bool, JournalError> {
        if let Some((existing_seq, _, _)) = self.load_raw(id).await?
            && existing_seq >= seq_nr
        {
            return Ok(false);
        }
        self.save_raw_with_timestamp(id, seq_nr, timestamp_ns, payload)
            .await?;
        Ok(true)
    }

    /// Loads and CRC32C-verifies the latest raw snapshot for `id`, or `Ok(None)` if absent.
    pub async fn load_raw(
        &self,
        id: &PersistenceId,
    ) -> Result<Option<(u64, u64, Vec<u8>)>, JournalError> {
        let stem = snapshot_filename_stem(id.as_str());
        let final_path = self.dir_path.join(format!("{stem}.snap"));
        let max_bytes = self.max_snapshot_bytes;
        let expected_id = id.clone();

        tokio::task::spawn_blocking(move || {
            let raw = match std::fs::read(&final_path) {
                Ok(bytes) => bytes,
                Err(err) if err.kind() == ErrorKind::NotFound => return Ok(None),
                Err(err) => return Err(io_err_to_journal(err)),
            };
            let decoded = decode_snapshot(&raw, max_bytes)?;
            if decoded.persistence_id != expected_id.as_str() {
                return Err(JournalError::CorruptData(format!(
                    "snapshot persistence id mismatch: expected `{expected_id}`, got `{}`",
                    decoded.persistence_id
                )));
            }
            Ok(Some((
                decoded.seq_nr,
                decoded.timestamp_ns,
                decoded.payload.to_vec(),
            )))
        })
        .await
        .map_err(|_| JournalError::Closed)?
    }
}

/// Typed [`SnapshotStore<S>`] view over a [`TokioSnapshotStore`].
pub struct TypedSnapshotStore<S, C> {
    store: TokioSnapshotStore,
    codec: C,
    _marker: PhantomData<fn(S)>,
}

impl<S, C: Clone> Clone for TypedSnapshotStore<S, C> {
    fn clone(&self) -> Self {
        Self {
            store: self.store.clone(),
            codec: self.codec.clone(),
            _marker: PhantomData,
        }
    }
}

impl<S, C: fmt::Debug> fmt::Debug for TypedSnapshotStore<S, C> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TypedSnapshotStore")
            .field("store", &self.store)
            .field("codec", &self.codec)
            .finish()
    }
}

impl<S: 'static, C: Codec<S> + 'static> SnapshotStore<S> for TypedSnapshotStore<S, C> {
    async fn load_latest(
        &self,
        id: &PersistenceId,
    ) -> Result<Option<SnapshotRecord<S>>, JournalError> {
        let Some((seq_nr, timestamp_ns, payload)) = self.store.load_raw(id).await? else {
            return Ok(None);
        };
        let state = self.codec.decode(&payload)?;
        Ok(Some(SnapshotRecord {
            persistence_id: id.clone(),
            seq_nr,
            timestamp_ns,
            state,
        }))
    }

    async fn save_snapshot(
        &self,
        id: &PersistenceId,
        seq_nr: u64,
        state: &S,
    ) -> Result<(), JournalError> {
        let mut payload = Vec::new();
        self.codec.encode(state, &mut payload)?;
        self.store.save_raw(id, seq_nr, &payload).await
    }
}

/// Atomic Tokio [`ProjectionOffsetStore`] writing CRC32C-verified 32-byte offset checkpoints.
#[derive(Clone, Debug)]
pub struct TokioOffsetStore {
    dir_path: PathBuf,
    sync_dir: bool,
}

impl TokioOffsetStore {
    /// Opens (creating if needed) a directory storing projection offset checkpoints.
    pub async fn open(dir: impl AsRef<Path>) -> Result<Self, JournalError> {
        let dir_path = dir.as_ref().to_path_buf();
        let dir_clone = dir_path.clone();
        tokio::task::spawn_blocking(move || std::fs::create_dir_all(&dir_clone))
            .await
            .map_err(|_| JournalError::Closed)?
            .map_err(io_err_to_journal)?;
        Ok(Self {
            dir_path,
            sync_dir: true,
        })
    }

    /// Configures whether parent directory metadata is synced after atomic rename (Unix).
    pub const fn with_sync_dir(mut self, enabled: bool) -> Self {
        self.sync_dir = enabled;
        self
    }

    /// Returns the directory storing offset checkpoint files.
    pub fn dir_path(&self) -> &Path {
        &self.dir_path
    }
}

impl ProjectionOffsetStore for TokioOffsetStore {
    async fn load_offset(
        &self,
        projection_name: &str,
    ) -> Result<Option<ProjectionOffset>, JournalError> {
        if projection_name.is_empty() {
            return Err(JournalError::CorruptData(String::from(
                "projection name must not be empty",
            )));
        }
        let stem = offset_filename_stem(projection_name);
        let final_path = self.dir_path.join(format!("{stem}.off"));

        tokio::task::spawn_blocking(move || {
            let raw = match std::fs::read(&final_path) {
                Ok(bytes) => bytes,
                Err(err) if err.kind() == ErrorKind::NotFound => return Ok(None),
                Err(err) => return Err(io_err_to_journal(err)),
            };
            let (segment_id, position) = decode_offset_file(&raw)?;
            Ok(Some(ProjectionOffset::new(segment_id, position)))
        })
        .await
        .map_err(|_| JournalError::Closed)?
    }

    async fn save_offset(
        &self,
        projection_name: &str,
        offset: ProjectionOffset,
    ) -> Result<(), JournalError> {
        if projection_name.is_empty() {
            return Err(JournalError::CorruptData(String::from(
                "projection name must not be empty",
            )));
        }
        let stem = offset_filename_stem(projection_name);
        let tmp_path = self.dir_path.join(format!("{stem}.off.tmp"));
        let final_path = self.dir_path.join(format!("{stem}.off"));
        let encoded = encode_offset_file(offset.segment_id, offset.position).to_vec();

        atomic_write_file(
            self.dir_path.clone(),
            tmp_path,
            final_path,
            encoded,
            self.sync_dir,
        )
        .await
    }
}

struct ReminderLockState {
    locked: bool,
    waiters: VecDeque<Waker>,
    records: BTreeMap<(Vec<u8>, String), ReminderRecord>,
}

struct ReminderWriteGuard {
    state: Rc<RefCell<ReminderLockState>>,
}

impl Drop for ReminderWriteGuard {
    fn drop(&mut self) {
        let next = {
            let mut s = self.state.borrow_mut();
            s.locked = false;
            s.waiters.pop_front()
        };
        if let Some(w) = next {
            w.wake();
        }
    }
}

/// Atomic shard-local Tokio [`ReminderStore`] persisting CRC32C-verified durable reminders
/// with serialized concurrent write protection.
#[derive(Clone)]
pub struct TokioReminderStore {
    dir_path: PathBuf,
    sync_dir: bool,
    state: Rc<RefCell<ReminderLockState>>,
}

impl fmt::Debug for TokioReminderStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TokioReminderStore")
            .field("dir_path", &self.dir_path)
            .field("count", &self.state.borrow().records.len())
            .finish()
    }
}

impl TokioReminderStore {
    /// Opens (creating if needed) a shard-local reminder store directory and loads any
    /// existing durable reminders from `reminders.bin`.
    pub async fn open(dir: impl AsRef<Path>) -> Result<Self, JournalError> {
        let dir_path = dir.as_ref().to_path_buf();
        let dir_clone = dir_path.clone();

        let records = tokio::task::spawn_blocking(
            move || -> Result<BTreeMap<(Vec<u8>, String), ReminderRecord>, JournalError> {
                std::fs::create_dir_all(&dir_clone).map_err(io_err_to_journal)?;
                let final_path = dir_clone.join("reminders.bin");
                let mut records = BTreeMap::new();
                match std::fs::read(&final_path) {
                    Ok(raw) => {
                        for rec in decode_reminders_snapshot(&raw)? {
                            records.insert((rec.entity_key.clone(), rec.name.clone()), rec);
                        }
                    }
                    Err(err) if err.kind() == ErrorKind::NotFound => {}
                    Err(err) => return Err(io_err_to_journal(err)),
                }
                Ok(records)
            },
        )
        .await
        .map_err(|_| JournalError::Closed)??;

        Ok(Self {
            dir_path,
            sync_dir: true,
            state: Rc::new(RefCell::new(ReminderLockState {
                locked: false,
                waiters: VecDeque::new(),
                records,
            })),
        })
    }

    /// Configures whether parent directory metadata is synced after atomic rename (Unix).
    pub const fn with_sync_dir(mut self, enabled: bool) -> Self {
        self.sync_dir = enabled;
        self
    }

    /// Returns the directory containing `reminders.bin`.
    pub fn dir_path(&self) -> &Path {
        &self.dir_path
    }

    async fn acquire_write_lock(&self) -> ReminderWriteGuard {
        poll_fn(|cx| {
            let mut s = self.state.borrow_mut();
            if !s.locked {
                s.locked = true;
                Poll::Ready(())
            } else {
                s.waiters.push_back(cx.waker().clone());
                Poll::Pending
            }
        })
        .await;
        ReminderWriteGuard {
            state: Rc::clone(&self.state),
        }
    }

    async fn persist_records(&self, records: &[ReminderRecord]) -> Result<(), JournalError> {
        let tmp_path = self.dir_path.join("reminders.bin.tmp");
        let final_path = self.dir_path.join("reminders.bin");

        let mut encoded = Vec::new();
        encode_reminders_snapshot(records, &mut encoded)?;

        atomic_write_file(
            self.dir_path.clone(),
            tmp_path,
            final_path,
            encoded,
            self.sync_dir,
        )
        .await
    }
}

impl ReminderStore for TokioReminderStore {
    async fn load_all(&self) -> Result<Vec<ReminderRecord>, JournalError> {
        Ok(self.state.borrow().records.values().cloned().collect())
    }

    async fn upsert(&self, record: ReminderRecord) -> Result<(), JournalError> {
        record.validate()?;
        let _guard = self.acquire_write_lock().await;
        let key = (record.entity_key.clone(), record.name.clone());
        let proposed: Vec<ReminderRecord> = {
            let s = self.state.borrow();
            if !s.records.contains_key(&key) && s.records.len() >= MAX_REMINDERS_PER_STORE {
                return Err(JournalError::CorruptData(String::from(
                    "reminder store capacity exceeded",
                )));
            }
            let mut list: Vec<ReminderRecord> = s
                .records
                .iter()
                .filter(|(k, _)| *k != &key)
                .map(|(_, v)| v.clone())
                .collect();
            list.push(record.clone());
            list
        };
        self.persist_records(&proposed).await?;
        self.state.borrow_mut().records.insert(key, record);
        Ok(())
    }

    async fn remove(&self, entity_key: &[u8], name: &str) -> Result<bool, JournalError> {
        let _guard = self.acquire_write_lock().await;
        let key = (entity_key.to_vec(), String::from(name));
        let proposed: Option<Vec<ReminderRecord>> = {
            let s = self.state.borrow();
            if !s.records.contains_key(&key) {
                None
            } else {
                Some(
                    s.records
                        .iter()
                        .filter(|(k, _)| *k != &key)
                        .map(|(_, v)| v.clone())
                        .collect(),
                )
            }
        };
        let Some(proposed) = proposed else {
            return Ok(false);
        };
        self.persist_records(&proposed).await?;
        self.state.borrow_mut().records.remove(&key);
        Ok(true)
    }
}

/// Per-shard `!Send` persistence bundle pairing a shard's [`TokioWal`] event journal with
/// its atomic [`TokioSnapshotStore`].
#[derive(Clone, Debug)]
pub struct LocalWalBundle {
    wal: TokioWal,
    snapshots: TokioSnapshotStore,
}

impl LocalWalBundle {
    /// Opens a [`TokioWal`] (`dir/wal`) and [`TokioSnapshotStore`] (`dir/snaps`) on the
    /// current Tokio `LocalSet` shard.
    pub async fn open(dir: impl AsRef<Path>, wal_config: WalConfig) -> Result<Self, JournalError> {
        let base = dir.as_ref();
        let wal = TokioWal::open(base.join("wal"), wal_config).await?;
        let snapshots = TokioSnapshotStore::open(base.join("snaps")).await?;
        Ok(Self { wal, snapshots })
    }

    /// Wraps an already-opened [`TokioWal`] and [`TokioSnapshotStore`].
    #[must_use]
    pub const fn new(wal: TokioWal, snapshots: TokioSnapshotStore) -> Self {
        Self { wal, snapshots }
    }

    /// Returns a reference to the underlying shard-local [`TokioWal`].
    #[inline]
    #[must_use]
    pub const fn wal(&self) -> &TokioWal {
        &self.wal
    }

    /// Returns a reference to the underlying shard-local [`TokioSnapshotStore`].
    #[inline]
    #[must_use]
    pub const fn snapshots(&self) -> &TokioSnapshotStore {
        &self.snapshots
    }

    /// Creates a typed [`TypedWalJournal<E, C>`] sharing this bundle's WAL.
    #[inline]
    pub fn typed_journal<E: 'static, C: Codec<E> + Clone + 'static>(
        &self,
        codec: C,
    ) -> TypedWalJournal<E, C> {
        self.wal.typed(codec)
    }

    /// Creates a typed [`TypedSnapshotStore<S, C>`] sharing this bundle's snapshot store.
    #[inline]
    pub fn typed_snapshots<S: 'static, C: Codec<S> + Clone + 'static>(
        &self,
        codec: C,
    ) -> TypedSnapshotStore<S, C> {
        self.snapshots.typed(codec)
    }
}

// ============================================================================
// Cross-platform blocking filesystem helpers
// ============================================================================

fn open_wal_blocking(
    dir_path: &Path,
    config: WalConfig,
) -> Result<(WalIndex, WalRecoveryStats, File, u64, u64), JournalError> {
    std::fs::create_dir_all(dir_path).map_err(io_err_to_journal)?;
    let mut segment_ids = list_wal_segments(dir_path)?;
    segment_ids.sort_unstable();

    let mut index = WalIndex::new();
    let mut recovery = WalRecoveryStats::default();
    let mut active_segment_id: u64 = 1;
    let mut write_offset: u64 = WAL_SEGMENT_HEADER_LEN as u64;

    let active_file = if segment_ids.is_empty() {
        let seg_path = segment_path(dir_path, active_segment_id);
        create_segment_file_blocking(&seg_path, config.sync_dir_on_rotate, dir_path)?
    } else {
        let last_idx = segment_ids.len() - 1;
        let mut active_truncate_to: Option<u64> = None;

        for (i, &seg_id) in segment_ids.iter().enumerate() {
            let seg_path = segment_path(dir_path, seg_id);
            let raw = std::fs::read(&seg_path).map_err(io_err_to_journal)?;

            let mode = if i == last_idx {
                config.active_recovery_mode
            } else {
                RecoveryMode::Strict
            };
            let scan = scan_segment(&raw, config.max_frame_bytes, mode)?;
            recovery.segments_loaded += 1;
            recovery.frames_recovered += scan.frames.len();
            recovery.truncated_tail_bytes += scan.truncated_tail_bytes;

            for frame in scan.frames {
                if frame.persistence_id.is_empty()
                    || frame.persistence_id.len() > actor_core::MAX_PERSISTENCE_ID_BYTES
                {
                    return Err(JournalError::CorruptData(String::from(
                        "invalid persistence id length in WAL frame",
                    )));
                }
                match frame.kind {
                    WalRecordKind::Event => {
                        index.record_frame_str(
                            frame.persistence_id,
                            WalFrameLoc {
                                segment_id: seg_id,
                                offset: frame.frame_offset as u64,
                                len: frame.frame_len,
                                seq_nr: frame.seq_nr,
                            },
                        );
                    }
                    WalRecordKind::TaggedEvent => {
                        let pid = PersistenceId::try_new(frame.persistence_id)
                            .map_err(|e| JournalError::CorruptData(e.to_string()))?;
                        index.record_frame_str(
                            pid.as_str(),
                            WalFrameLoc {
                                segment_id: seg_id,
                                offset: frame.frame_offset as u64,
                                len: frame.frame_len,
                                seq_nr: frame.seq_nr,
                            },
                        );
                        index.record_tagged_frame(
                            frame.tags(),
                            TaggedWalLoc {
                                segment_id: seg_id,
                                offset: frame.frame_offset as u64,
                                len: frame.frame_len,
                                seq_nr: frame.seq_nr,
                                persistence_id: pid,
                            },
                        );
                    }
                    WalRecordKind::DeleteTo => {
                        index.record_delete_marker_str(frame.persistence_id, frame.seq_nr, seg_id);
                    }
                }
            }

            if i == last_idx {
                active_segment_id = seg_id;
                write_offset = scan.valid_end_offset as u64;
                if scan.truncated_tail_bytes > 0 {
                    active_truncate_to = Some(write_offset);
                }
            }
        }

        let active_path = segment_path(dir_path, active_segment_id);
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .open(&active_path)
            .map_err(io_err_to_journal)?;
        if let Some(trunc_len) = active_truncate_to {
            file.set_len(trunc_len).map_err(io_err_to_journal)?;
            file.sync_data().map_err(io_err_to_journal)?;
        }
        file
    };

    Ok((
        index,
        recovery,
        active_file,
        active_segment_id,
        write_offset,
    ))
}

fn segment_path(dir: &Path, seg_id: u64) -> PathBuf {
    dir.join(format!("wal-{seg_id:08}.log"))
}

fn parse_segment_id(file_name: &str) -> Option<u64> {
    let rest = file_name.strip_prefix("wal-")?.strip_suffix(".log")?;
    if rest.is_empty() || !rest.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    rest.parse::<u64>().ok()
}

fn list_wal_segments(dir: &Path) -> Result<Vec<u64>, JournalError> {
    let mut ids = Vec::new();
    let entries = std::fs::read_dir(dir).map_err(io_err_to_journal)?;
    for entry in entries {
        let entry = entry.map_err(io_err_to_journal)?;
        if let Some(name) = entry.file_name().to_str()
            && let Some(id) = parse_segment_id(name)
        {
            ids.push(id);
        }
    }
    Ok(ids)
}

fn create_segment_file_blocking(
    path: &Path,
    sync_dir: bool,
    dir_path: &Path,
) -> Result<File, JournalError> {
    let mut file = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(true)
        .open(path)
        .map_err(io_err_to_journal)?;
    let header = encode_segment_header();
    file.write_all(&header).map_err(io_err_to_journal)?;
    file.sync_data().map_err(io_err_to_journal)?;
    if sync_dir {
        sync_dir_blocking(dir_path).map_err(io_err_to_journal)?;
    }
    Ok(file)
}

fn write_all_at_blocking(file: &mut File, buf: &[u8], offset: u64) -> Result<(), JournalError> {
    if buf.is_empty() {
        return Ok(());
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::FileExt;
        file.write_all_at(buf, offset).map_err(io_err_to_journal)
    }
    #[cfg(not(unix))]
    {
        use std::io::{Seek, SeekFrom};
        file.seek(SeekFrom::Start(offset))
            .map_err(io_err_to_journal)?;
        file.write_all(buf).map_err(io_err_to_journal)
    }
}

fn read_exact_at_blocking(
    file: &mut File,
    offset: u64,
    total_len: usize,
) -> Result<Vec<u8>, JournalError> {
    let mut out = vec![0u8; total_len];
    #[cfg(unix)]
    {
        use std::os::unix::fs::FileExt;
        file.read_exact_at(&mut out, offset).map_err(|err| {
            if err.kind() == ErrorKind::UnexpectedEof {
                JournalError::CorruptData(format!(
                    "unexpected EOF reading {total_len} bytes at offset {offset}"
                ))
            } else {
                io_err_to_journal(err)
            }
        })?;
    }
    #[cfg(not(unix))]
    {
        use std::io::{Read, Seek, SeekFrom};
        file.seek(SeekFrom::Start(offset))
            .map_err(io_err_to_journal)?;
        file.read_exact(&mut out).map_err(|err| {
            if err.kind() == ErrorKind::UnexpectedEof {
                JournalError::CorruptData(format!(
                    "unexpected EOF reading {total_len} bytes at offset {offset}"
                ))
            } else {
                io_err_to_journal(err)
            }
        })?;
    }
    Ok(out)
}

pub(crate) async fn atomic_write_file(
    dir_path: PathBuf,
    tmp_path: PathBuf,
    final_path: PathBuf,
    bytes: Vec<u8>,
    sync_dir: bool,
) -> Result<(), JournalError> {
    tokio::task::spawn_blocking(move || {
        let mut tmp_file = File::create(&tmp_path).map_err(io_err_to_journal)?;
        if let Err(err) = tmp_file.write_all(&bytes) {
            drop(tmp_file);
            let _ = std::fs::remove_file(&tmp_path);
            return Err(io_err_to_journal(err));
        }
        if let Err(err) = tmp_file.sync_data() {
            drop(tmp_file);
            let _ = std::fs::remove_file(&tmp_path);
            return Err(io_err_to_journal(err));
        }
        // Close handle before rename so replacement works cleanly on Windows as well as Unix.
        drop(tmp_file);

        if let Err(err) = std::fs::rename(&tmp_path, &final_path) {
            let _ = std::fs::remove_file(&tmp_path);
            return Err(io_err_to_journal(err));
        }
        if sync_dir {
            sync_dir_blocking(&dir_path).map_err(io_err_to_journal)?;
        }
        Ok(())
    })
    .await
    .map_err(|_| JournalError::Closed)?
}

fn sync_dir_blocking(dir_path: &Path) -> io::Result<()> {
    #[cfg(unix)]
    {
        File::open(dir_path)?.sync_all()?;
    }
    #[cfg(not(unix))]
    {
        let _ = dir_path;
    }
    Ok(())
}

fn now_unix_nanos() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_nanos().min(u128::from(u64::MAX)) as u64)
}

fn io_err_to_journal(err: io::Error) -> JournalError {
    JournalError::Io(err.to_string())
}
