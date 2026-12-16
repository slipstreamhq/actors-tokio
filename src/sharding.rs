//! Multi-shard per-entity actor routing (`ShardRegion<Id, M>`) with pluggable
//! [`ShardTransport`], lazy per-entity activation, race-free passivation, and
//! zero head-of-line blocking end-to-end backpressure across Tokio `LocalSet` shards.

use core::{fmt, future::Future, pin::Pin, time::Duration};
use std::{
    cell::RefCell,
    collections::{BTreeMap, VecDeque},
    convert::Infallible,
    rc::Rc,
    sync::Arc,
};

use actor_core::{
    Actor, ActorConfig, ActorContext, AskError, EntityConfig, EntityLifecycleState,
    EntityObserverEntry, ExitReason, HashPartitioner, MAX_OBSERVER_TOP_ENTRIES, MailboxConfig,
    MailboxMetrics, PanicPolicy, Partitioner, RegionObserverSnapshot, RegionTarget, ReplyChannel,
    ReplyFuture, ReplyTo, RunnerHooks, SendError, ShardError, ShardId, StdPanicBoundary,
    TimedRegionTarget, TraceContext, TrySendError, run_actor_with_guard, shared_mailbox,
};

use crate::{
    actor_ref::ActorRef,
    runtime::{TokioLocalRuntime, tokio_timeout},
    sync_loom::{AtomicU64, Ordering, RwLock},
    system::LocalActorSystem,
};

#[cfg(feature = "cluster")]
pub(crate) type EntityWatchReply<M> =
    ReplyFuture<Result<(ActorRef<M>, actor_core::WatcherId), ExitReason>>;

/// Pluggable shard-to-shard routing transport for [`ShardRegion`].
///
/// Ships [`DirectShardTransport`] for in-process cross-core routing with zero
/// head-of-line blocking, while custom implementations can plug in remote transports.
pub trait ShardTransport<Id, M>: Clone + Send + Sync + 'static {
    /// Total number of shards reachable through this transport.
    fn num_shards(&self) -> usize;

    /// Asynchronously delivers `msg` to `entity_id` on `shard` with end-to-end backpressure.
    fn send_to_shard(
        &self,
        shard: ShardId,
        entity_id: Id,
        msg: M,
    ) -> impl Future<Output = Result<(), ShardError<M>>> + Send;

    /// Non-blockingly attempts to deliver `msg` to `entity_id` on `shard`.
    fn try_send_to_shard(
        &self,
        shard: ShardId,
        entity_id: Id,
        msg: M,
    ) -> impl Future<Output = Result<(), ShardError<M>>> + Send;

    /// Resolves (and lazily activates) a direct [`ActorRef<M>`] for `entity_id` on `shard`.
    fn resolve_entity(
        &self,
        shard: ShardId,
        entity_id: Id,
    ) -> impl Future<Output = Result<ActorRef<M>, ShardError<()>>> + Send;

    /// Requests idle passivation for `entity_id` on `shard`.
    fn passivate_entity(&self, shard: ShardId, entity_id: Id) -> Result<(), ShardError<()>>;

    /// Queries how many entities are currently tracked on `shard`.
    fn shard_entity_count(
        &self,
        shard: ShardId,
    ) -> impl Future<Output = Result<usize, AskError>> + Send;

    /// Gracefully shuts down all entities on `shard`.
    fn shutdown_shard(&self, shard: ShardId) -> impl Future<Output = ()> + Send;

    /// Hash-accelerated variant of [`Self::send_to_shard`] carrying an optional precomputed
    /// 64-bit routing hash from [`Partitioner::shard_and_hash`].
    #[inline]
    fn send_to_shard_hashed(
        &self,
        shard: ShardId,
        entity_id: Id,
        _hash: Option<u64>,
        msg: M,
    ) -> impl Future<Output = Result<(), ShardError<M>>> + Send {
        self.send_to_shard(shard, entity_id, msg)
    }

    /// Hash-accelerated variant of [`Self::try_send_to_shard`].
    #[inline]
    fn try_send_to_shard_hashed(
        &self,
        shard: ShardId,
        entity_id: Id,
        _hash: Option<u64>,
        msg: M,
    ) -> impl Future<Output = Result<(), ShardError<M>>> + Send {
        self.try_send_to_shard(shard, entity_id, msg)
    }

    /// Hash-accelerated variant of [`Self::resolve_entity`].
    #[inline]
    fn resolve_entity_hashed(
        &self,
        shard: ShardId,
        entity_id: Id,
        _hash: Option<u64>,
    ) -> impl Future<Output = Result<ActorRef<M>, ShardError<()>>> + Send {
        self.resolve_entity(shard, entity_id)
    }
}

enum DeliverOutcome<M> {
    Delivered,
    RetryDirect { addr: ActorRef<M>, msg: M },
    WaitPassivation { ready: ReplyFuture<()>, msg: M },
    RetryCoordinator(M),
    Closed(M),
}

enum ShardCommand<Id, M> {
    Deliver {
        id: Id,
        msg: M,
        reply: ReplyTo<DeliverOutcome<M>>,
    },
    TryDeliver {
        id: Id,
        msg: M,
        reply: ReplyTo<Result<(), ShardError<M>>>,
    },
    Resolve {
        id: Id,
        reply: ReplyTo<Result<ActorRef<M>, ShardError<()>>>,
    },
    Passivate {
        id: Id,
    },
    #[cfg(feature = "cluster")]
    Watch {
        id: Id,
        callback: actor_core::SharedWatchCallback,
        reply: ReplyTo<Result<(ActorRef<M>, actor_core::WatcherId), ExitReason>>,
    },
    EntityCount {
        reply: ReplyTo<usize>,
    },
    Shutdown {
        reply: ReplyTo<()>,
    },
}

const LRU_NONE: usize = usize::MAX;

enum LruEntry<Id> {
    Occupied { id: Id, prev: usize, next: usize },
    Vacant { next_free: usize },
}

/// Safe O(1) indexed doubly-linked LRU list avoiding `BTreeMap` churn and `Id::clone` on hits.
struct LruList<Id> {
    entries: Vec<LruEntry<Id>>,
    head: usize,
    tail: usize,
    free_head: usize,
    len: usize,
}

impl<Id> LruList<Id> {
    const fn new() -> Self {
        Self {
            entries: Vec::new(),
            head: LRU_NONE,
            tail: LRU_NONE,
            free_head: LRU_NONE,
            len: 0,
        }
    }

    #[inline]
    fn len(&self) -> usize {
        self.len
    }

    fn clear(&mut self) {
        self.entries.clear();
        self.head = LRU_NONE;
        self.tail = LRU_NONE;
        self.free_head = LRU_NONE;
        self.len = 0;
    }

    fn push_back(&mut self, id: Id) -> usize {
        let old_tail = self.tail;
        let idx = if self.free_head != LRU_NONE {
            let slot = self.free_head;
            if let LruEntry::Vacant { next_free } = self.entries[slot] {
                self.free_head = next_free;
            }
            self.entries[slot] = LruEntry::Occupied {
                id,
                prev: old_tail,
                next: LRU_NONE,
            };
            slot
        } else {
            let slot = self.entries.len();
            self.entries.push(LruEntry::Occupied {
                id,
                prev: old_tail,
                next: LRU_NONE,
            });
            slot
        };

        if old_tail != LRU_NONE {
            if let LruEntry::Occupied { next, .. } = &mut self.entries[old_tail] {
                *next = idx;
            }
        } else {
            self.head = idx;
        }
        self.tail = idx;
        self.len += 1;
        idx
    }

    #[inline]
    fn touch(&mut self, idx: usize) {
        if idx == LRU_NONE || idx == self.tail {
            return;
        }
        let (prev, next) = match self.entries[idx] {
            LruEntry::Occupied { prev, next, .. } => (prev, next),
            LruEntry::Vacant { .. } => return,
        };
        if prev != LRU_NONE {
            if let LruEntry::Occupied { next: pn, .. } = &mut self.entries[prev] {
                *pn = next;
            }
        } else {
            self.head = next;
        }
        if next != LRU_NONE
            && let LruEntry::Occupied { prev: np, .. } = &mut self.entries[next]
        {
            *np = prev;
        }

        let old_tail = self.tail;
        if old_tail != LRU_NONE
            && let LruEntry::Occupied { next: tn, .. } = &mut self.entries[old_tail]
        {
            *tn = idx;
        }
        if let LruEntry::Occupied {
            prev: p, next: n, ..
        } = &mut self.entries[idx]
        {
            *p = old_tail;
            *n = LRU_NONE;
        }
        self.tail = idx;
    }

    fn remove(&mut self, idx: usize) -> Option<Id> {
        if idx == LRU_NONE || idx >= self.entries.len() {
            return None;
        }
        let prev_entry = core::mem::replace(
            &mut self.entries[idx],
            LruEntry::Vacant {
                next_free: self.free_head,
            },
        );
        let LruEntry::Occupied { id, prev, next } = prev_entry else {
            self.entries[idx] = prev_entry;
            return None;
        };
        self.free_head = idx;

        if prev != LRU_NONE {
            if let LruEntry::Occupied { next: pn, .. } = &mut self.entries[prev] {
                *pn = next;
            }
        } else {
            self.head = next;
        }
        if next != LRU_NONE {
            if let LruEntry::Occupied { prev: np, .. } = &mut self.entries[next] {
                *np = prev;
            }
        } else {
            self.tail = prev;
        }
        self.len -= 1;
        Some(id)
    }

    fn evict_oldest_except(&mut self, protect: &Id) -> Option<Id>
    where
        Id: PartialEq,
    {
        let mut cursor = self.head;
        while cursor != LRU_NONE {
            match &self.entries[cursor] {
                LruEntry::Occupied { id, next, .. } => {
                    if id != protect {
                        return self.remove(cursor);
                    }
                    cursor = *next;
                }
                LruEntry::Vacant { .. } => break,
            }
        }
        None
    }
}

static NEXT_DIRECTORY_UID: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(1);

struct ActiveDirectoryInner<Id, M> {
    uid: u64,
    /// Monotonically bumped while holding `routes.write()` whenever any entry
    /// is removed or cleared. Stays read-only in shared L1 on warm lookups.
    epoch: AtomicU64,
    routes: RwLock<BTreeMap<Id, ActorRef<M>>>,
}

impl<Id: Ord, M> ActiveDirectoryInner<Id, M> {
    fn new() -> Self {
        Self {
            uid: NEXT_DIRECTORY_UID.fetch_add(1, std::sync::atomic::Ordering::Relaxed),
            epoch: AtomicU64::new(1),
            routes: RwLock::new(BTreeMap::new()),
        }
    }

    #[inline]
    fn insert(&self, id: Id, addr: ActorRef<M>) {
        let mut guard = self.routes.write().unwrap_or_else(|e| e.into_inner());
        if guard.insert(id, addr).is_some() {
            self.epoch.fetch_add(1, Ordering::AcqRel);
        }
    }

    #[inline]
    fn remove(&self, id: &Id) {
        let mut guard = self.routes.write().unwrap_or_else(|e| e.into_inner());
        if guard.remove(id).is_some() {
            self.epoch.fetch_add(1, Ordering::AcqRel);
        }
    }

    #[inline]
    fn clear(&self) {
        let mut guard = self.routes.write().unwrap_or_else(|e| e.into_inner());
        if !guard.is_empty() {
            guard.clear();
            self.epoch.fetch_add(1, Ordering::AcqRel);
        }
    }

    #[inline]
    fn read_with_epoch(&self, id: &Id) -> (u64, Option<ActorRef<M>>) {
        let guard = self.routes.read().unwrap_or_else(|e| e.into_inner());
        let ep = self.epoch.load(Ordering::Acquire);
        let addr = guard.get(id).cloned();
        (ep, addr)
    }
}

type ActiveDirectory<Id, M> = Arc<ActiveDirectoryInner<Id, M>>;

enum CacheTryDeliver<M> {
    Delivered,
    Full { addr: ActorRef<M>, msg: M },
    Unavailable,
    Miss(M),
}

#[cfg(not(loom))]
mod route_cache {
    use std::{any::Any, cell::RefCell, collections::BTreeMap};

    use actor_core::TrySendError;

    use super::{ActiveDirectory, ActorRef, CacheTryDeliver, Ordering};

    const MAX_CACHED_SLOTS_PER_THREAD: usize = 16;
    const MAX_CACHED_ENTITIES_PER_SLOT: usize = 4096;
    const INITIAL_HASH_CAP: usize = 64;

    /// Mixes a 64-bit partition hash (whose low bits are fixed per shard under power-of-two
    /// sharding) into uniformly distributed table bucket bits.
    #[inline(always)]
    fn mix_slot_hash(hash: u64) -> usize {
        let x = hash ^ (hash >> 33);
        let x = x.wrapping_mul(0xff51_afd7_ed55_8ccd);
        (x ^ (x >> 33)) as usize
    }

    struct RouteEntry<Id, M> {
        hash: u64,
        id: Id,
        addr: ActorRef<M>,
    }

    /// Compact tombstone-free open-addressed hash table keyed by precomputed 64-bit hash.
    struct FlatRouteTable<Id, M> {
        slots: Vec<Option<RouteEntry<Id, M>>>,
        len: usize,
    }

    impl<Id: Eq, M> FlatRouteTable<Id, M> {
        const fn new() -> Self {
            Self {
                slots: Vec::new(),
                len: 0,
            }
        }

        #[inline]
        fn len(&self) -> usize {
            self.len
        }

        #[inline]
        fn get(&self, hash: u64, id: &Id) -> Option<&ActorRef<M>> {
            let cap = self.slots.len();
            if cap == 0 {
                return None;
            }
            let mask = cap - 1;
            let mut idx = mix_slot_hash(hash) & mask;
            loop {
                match &self.slots[idx] {
                    Some(entry) if entry.hash == hash && entry.id == *id => return Some(&entry.addr),
                    Some(_) => idx = (idx + 1) & mask,
                    None => return None,
                }
            }
        }

        fn clear(&mut self) {
            if self.len == 0 {
                return;
            }
            for slot in &mut self.slots {
                *slot = None;
            }
            self.len = 0;
        }

        fn grow(&mut self) {
            let new_cap = if self.slots.is_empty() {
                INITIAL_HASH_CAP
            } else {
                self.slots.len() * 2
            };
            let mask = new_cap - 1;
            let mut new_slots: Vec<Option<RouteEntry<Id, M>>> =
                (0..new_cap).map(|_| None).collect();
            for entry in self.slots.drain(..).flatten() {
                let mut idx = mix_slot_hash(entry.hash) & mask;
                while new_slots[idx].is_some() {
                    idx = (idx + 1) & mask;
                }
                new_slots[idx] = Some(entry);
            }
            self.slots = new_slots;
        }

        fn insert(&mut self, hash: u64, id: Id, addr: ActorRef<M>) {
            if self.slots.is_empty() || (self.len + 1) * 16 > self.slots.len() * 11 {
                self.grow();
            }
            let mask = self.slots.len() - 1;
            let mut idx = mix_slot_hash(hash) & mask;
            loop {
                match &mut self.slots[idx] {
                    Some(entry) if entry.hash == hash && entry.id == id => {
                        entry.addr = addr;
                        return;
                    }
                    Some(_) => idx = (idx + 1) & mask,
                    slot @ None => {
                        *slot = Some(RouteEntry { hash, id, addr });
                        self.len += 1;
                        return;
                    }
                }
            }
        }

        fn remove(&mut self, hash: u64, id: &Id) {
            let cap = self.slots.len();
            if cap == 0 {
                return;
            }
            let mask = cap - 1;
            let mut idx = mix_slot_hash(hash) & mask;
            loop {
                match &self.slots[idx] {
                    Some(entry) if entry.hash == hash && entry.id == *id => break,
                    Some(_) => idx = (idx + 1) & mask,
                    None => return,
                }
            }
            self.slots[idx] = None;
            self.len -= 1;
            let mut hole = idx;
            let mut cur = (hole + 1) & mask;
            while let Some(entry) = &self.slots[cur] {
                let ideal = mix_slot_hash(entry.hash) & mask;
                if (hole.wrapping_sub(ideal) & mask) < (cur.wrapping_sub(ideal) & mask) {
                    self.slots[hole] = self.slots[cur].take();
                    hole = cur;
                }
                cur = (cur + 1) & mask;
            }
        }
    }

    struct TypedSlotCache<Id, M> {
        epoch: u64,
        hash_routes: FlatRouteTable<Id, M>,
        ord_routes: BTreeMap<Id, ActorRef<M>>,
    }

    impl<Id: Ord, M> TypedSlotCache<Id, M> {
        fn new(epoch: u64) -> Self {
            Self {
                epoch,
                hash_routes: FlatRouteTable::new(),
                ord_routes: BTreeMap::new(),
            }
        }

        #[inline]
        fn get(&self, hash: Option<u64>, id: &Id) -> Option<&ActorRef<M>> {
            match hash {
                Some(h) => self.hash_routes.get(h, id),
                None => self.ord_routes.get(id),
            }
        }

        #[inline]
        fn total_len(&self) -> usize {
            self.hash_routes.len() + self.ord_routes.len()
        }

        fn clear(&mut self) {
            self.hash_routes.clear();
            self.ord_routes.clear();
        }

        fn insert(&mut self, hash: Option<u64>, id: Id, addr: ActorRef<M>) {
            match hash {
                Some(h) => self.hash_routes.insert(h, id, addr),
                None => {
                    self.ord_routes.insert(id, addr);
                }
            }
        }

        fn remove(&mut self, hash: Option<u64>, id: &Id) {
            match hash {
                Some(h) => self.hash_routes.remove(h, id),
                None => {
                    self.ord_routes.remove(id);
                }
            }
        }
    }

    struct ThreadRouteCache {
        uids: [u64; MAX_CACHED_SLOTS_PER_THREAD],
        caches: [Option<Box<dyn Any>>; MAX_CACHED_SLOTS_PER_THREAD],
        len: usize,
        next_evict: usize,
    }

    impl ThreadRouteCache {
        const fn new() -> Self {
            Self {
                uids: [0; MAX_CACHED_SLOTS_PER_THREAD],
                caches: [const { None }; MAX_CACHED_SLOTS_PER_THREAD],
                len: 0,
                next_evict: 0,
            }
        }

        #[inline(always)]
        fn find_pos(&self, uid: u64) -> Option<usize> {
            let len = self.len;
            let mut i = 0;
            while i < len {
                if self.uids[i] == uid {
                    return Some(i);
                }
                i += 1;
            }
            None
        }
    }

    thread_local! {
        static CACHE: RefCell<ThreadRouteCache> = const { RefCell::new(ThreadRouteCache::new()) };
    }

    enum MissKind<M> {
        NotFound(M),
        StaleEpoch(M),
        ClosedEntry(M),
    }

    enum FastOutcome<M> {
        Done(CacheTryDeliver<M>),
        Miss(MissKind<M>),
    }

    #[inline]
    pub(super) fn try_deliver<Id, M>(
        dir: &ActiveDirectory<Id, M>,
        entity_id: &Id,
        hash: Option<u64>,
        msg: M,
    ) -> CacheTryDeliver<M>
    where
        Id: Ord + Clone + 'static,
        M: Send + 'static,
    {
        let cur_epoch = dir.epoch.load(Ordering::Acquire);
        let mut msg_slot = Some(msg);
        let fast = CACHE
            .try_with(|cell| {
                let msg = msg_slot.take().expect("try_with invokes closure once");
                let Ok(tc) = cell.try_borrow() else {
                    return FastOutcome::Miss(MissKind::NotFound(msg));
                };
                let Some(pos) = tc.find_pos(dir.uid) else {
                    return FastOutcome::Miss(MissKind::NotFound(msg));
                };
                let Some(typed) = tc.caches[pos]
                    .as_deref()
                    .and_then(|c| c.downcast_ref::<TypedSlotCache<Id, M>>())
                else {
                    return FastOutcome::Miss(MissKind::NotFound(msg));
                };
                if typed.epoch != cur_epoch {
                    return FastOutcome::Miss(MissKind::StaleEpoch(msg));
                }
                let Some(addr) = typed.get(hash, entity_id) else {
                    return FastOutcome::Miss(MissKind::NotFound(msg));
                };
                match addr.try_tell(msg) {
                    Ok(()) => FastOutcome::Done(CacheTryDeliver::Delivered),
                    Err(TrySendError::Full(m)) => FastOutcome::Done(CacheTryDeliver::Full {
                        addr: addr.clone(),
                        msg: m,
                    }),
                    Err(TrySendError::Closed(m)) => FastOutcome::Miss(MissKind::ClosedEntry(m)),
                    Err(TrySendError::Unavailable) => {
                        FastOutcome::Done(CacheTryDeliver::Unavailable)
                    }
                }
            })
            .unwrap_or_else(|_| {
                FastOutcome::Miss(MissKind::NotFound(
                    msg_slot.take().expect("closure not invoked on AccessError"),
                ))
            });

        match fast {
            FastOutcome::Done(outcome) => outcome,
            FastOutcome::Miss(miss) => try_deliver_miss(dir, entity_id, hash, cur_epoch, miss),
        }
    }

    #[cold]
    #[inline(never)]
    fn try_deliver_miss<Id, M>(
        dir: &ActiveDirectory<Id, M>,
        entity_id: &Id,
        hash: Option<u64>,
        cur_epoch: u64,
        miss: MissKind<M>,
    ) -> CacheTryDeliver<M>
    where
        Id: Ord + Clone + 'static,
        M: Send + 'static,
    {
        let msg = match miss {
            MissKind::NotFound(m) => m,
            MissKind::StaleEpoch(m) => {
                clear_slot_epoch::<Id, M>(dir.uid, cur_epoch);
                m
            }
            MissKind::ClosedEntry(m) => {
                remove_cached_entry::<Id, M>(dir.uid, hash, entity_id);
                return CacheTryDeliver::Miss(m);
            }
        };

        // Cache miss: read authoritative directory under RwLock (outside TLS borrow).
        let (ep, fetched) = dir.read_with_epoch(entity_id);
        let Some(addr) = fetched else {
            return CacheTryDeliver::Miss(msg);
        };

        match addr.try_tell(msg) {
            Ok(()) => {
                insert_cached(dir.uid, ep, hash, entity_id.clone(), addr);
                CacheTryDeliver::Delivered
            }
            Err(TrySendError::Full(m)) => {
                insert_cached(dir.uid, ep, hash, entity_id.clone(), addr.clone());
                CacheTryDeliver::Full { addr, msg: m }
            }
            Err(TrySendError::Closed(m)) => CacheTryDeliver::Miss(m),
            Err(TrySendError::Unavailable) => CacheTryDeliver::Unavailable,
        }
    }

    #[inline]
    pub(super) fn resolve<Id, M>(
        dir: &ActiveDirectory<Id, M>,
        entity_id: &Id,
        hash: Option<u64>,
    ) -> Option<ActorRef<M>>
    where
        Id: Ord + Clone + 'static,
        M: Send + 'static,
    {
        enum ResolveFast<M> {
            Hit(ActorRef<M>),
            NotFound,
            StaleEpoch,
            ClosedEntry,
        }

        let cur_epoch = dir.epoch.load(Ordering::Acquire);
        let fast = CACHE
            .try_with(|cell| {
                let Ok(tc) = cell.try_borrow() else {
                    return ResolveFast::NotFound;
                };
                let Some(pos) = tc.find_pos(dir.uid) else {
                    return ResolveFast::NotFound;
                };
                let Some(typed) = tc.caches[pos]
                    .as_deref()
                    .and_then(|c| c.downcast_ref::<TypedSlotCache<Id, M>>())
                else {
                    return ResolveFast::NotFound;
                };
                if typed.epoch != cur_epoch {
                    return ResolveFast::StaleEpoch;
                }
                let Some(addr) = typed.get(hash, entity_id) else {
                    return ResolveFast::NotFound;
                };
                if addr.is_closed() {
                    return ResolveFast::ClosedEntry;
                }
                ResolveFast::Hit(addr.clone())
            })
            .unwrap_or(ResolveFast::NotFound);

        match fast {
            ResolveFast::Hit(addr) => Some(addr),
            ResolveFast::NotFound => resolve_miss(dir, entity_id, hash, cur_epoch, false, false),
            ResolveFast::StaleEpoch => resolve_miss(dir, entity_id, hash, cur_epoch, true, false),
            ResolveFast::ClosedEntry => resolve_miss(dir, entity_id, hash, cur_epoch, false, true),
        }
    }

    #[cold]
    #[inline(never)]
    fn resolve_miss<Id, M>(
        dir: &ActiveDirectory<Id, M>,
        entity_id: &Id,
        hash: Option<u64>,
        cur_epoch: u64,
        stale_epoch: bool,
        closed_entry: bool,
    ) -> Option<ActorRef<M>>
    where
        Id: Ord + Clone + 'static,
        M: Send + 'static,
    {
        if stale_epoch {
            clear_slot_epoch::<Id, M>(dir.uid, cur_epoch);
        } else if closed_entry {
            remove_cached_entry::<Id, M>(dir.uid, hash, entity_id);
        }

        let (ep, fetched) = dir.read_with_epoch(entity_id);
        if let Some(addr) = fetched
            && !addr.is_closed()
        {
            insert_cached(dir.uid, ep, hash, entity_id.clone(), addr.clone());
            return Some(addr);
        }
        None
    }

    #[inline]
    pub(super) fn evict_slot(uid: u64) {
        let _ = CACHE.try_with(|cell| {
            if let Ok(mut tc) = cell.try_borrow_mut()
                && let Some(pos) = tc.find_pos(uid)
            {
                let last = tc.len - 1;
                if pos != last {
                    tc.uids[pos] = tc.uids[last];
                    tc.caches[pos] = tc.caches[last].take();
                } else {
                    tc.caches[last] = None;
                }
                tc.uids[last] = 0;
                tc.len = last;
            }
        });
    }

    #[cold]
    #[inline(never)]
    fn clear_slot_epoch<Id, M>(uid: u64, new_epoch: u64)
    where
        Id: Ord + 'static,
        M: 'static,
    {
        let _ = CACHE.try_with(|cell| {
            if let Ok(mut tc) = cell.try_borrow_mut()
                && let Some(pos) = tc.find_pos(uid)
                && let Some(typed) = tc.caches[pos]
                    .as_deref_mut()
                    .and_then(|c| c.downcast_mut::<TypedSlotCache<Id, M>>())
                && typed.epoch < new_epoch
            {
                typed.clear();
                typed.epoch = new_epoch;
            }
        });
    }

    #[cold]
    #[inline(never)]
    fn remove_cached_entry<Id, M>(uid: u64, hash: Option<u64>, entity_id: &Id)
    where
        Id: Ord + 'static,
        M: 'static,
    {
        let _ = CACHE.try_with(|cell| {
            if let Ok(mut tc) = cell.try_borrow_mut()
                && let Some(pos) = tc.find_pos(uid)
                && let Some(typed) = tc.caches[pos]
                    .as_deref_mut()
                    .and_then(|c| c.downcast_mut::<TypedSlotCache<Id, M>>())
            {
                typed.remove(hash, entity_id);
            }
        });
    }

    #[cold]
    #[inline(never)]
    fn insert_cached<Id, M>(uid: u64, epoch: u64, hash: Option<u64>, entity_id: Id, addr: ActorRef<M>)
    where
        Id: Ord + 'static,
        M: 'static,
    {
        let _ = CACHE.try_with(|cell| {
            let Ok(mut tc) = cell.try_borrow_mut() else {
                return;
            };
            if let Some(pos) = tc.find_pos(uid) {
                if let Some(typed) = tc.caches[pos]
                    .as_deref_mut()
                    .and_then(|c| c.downcast_mut::<TypedSlotCache<Id, M>>())
                {
                    if epoch < typed.epoch {
                        return;
                    }
                    if typed.epoch != epoch || typed.total_len() >= MAX_CACHED_ENTITIES_PER_SLOT {
                        typed.clear();
                        typed.epoch = epoch;
                    }
                    typed.insert(hash, entity_id, addr);
                }
                return;
            }
            let mut slot_cache = TypedSlotCache::new(epoch);
            slot_cache.insert(hash, entity_id, addr);
            let boxed: Box<dyn Any> = Box::new(slot_cache);
            if tc.len < MAX_CACHED_SLOTS_PER_THREAD {
                let idx = tc.len;
                tc.uids[idx] = uid;
                tc.caches[idx] = Some(boxed);
                tc.len += 1;
            } else {
                let idx = tc.next_evict % MAX_CACHED_SLOTS_PER_THREAD;
                tc.next_evict = tc.next_evict.wrapping_add(1);
                tc.uids[idx] = uid;
                tc.caches[idx] = Some(boxed);
            }
        });
    }
}

#[cfg(loom)]
mod route_cache {
    use actor_core::TrySendError;

    use super::{ActiveDirectory, ActorRef, CacheTryDeliver};

    #[inline]
    pub(super) fn try_deliver<Id, M>(
        dir: &ActiveDirectory<Id, M>,
        entity_id: &Id,
        _hash: Option<u64>,
        msg: M,
    ) -> CacheTryDeliver<M>
    where
        Id: Ord + Clone + 'static,
        M: Send + 'static,
    {
        let (_, fetched) = dir.read_with_epoch(entity_id);
        let Some(addr) = fetched else {
            return CacheTryDeliver::Miss(msg);
        };
        match addr.try_tell(msg) {
            Ok(()) => CacheTryDeliver::Delivered,
            Err(TrySendError::Full(m)) => CacheTryDeliver::Full { addr, msg: m },
            Err(TrySendError::Closed(m)) => CacheTryDeliver::Miss(m),
            Err(TrySendError::Unavailable) => CacheTryDeliver::Unavailable,
        }
    }

    #[inline]
    pub(super) fn resolve<Id, M>(
        dir: &ActiveDirectory<Id, M>,
        entity_id: &Id,
        _hash: Option<u64>,
    ) -> Option<ActorRef<M>>
    where
        Id: Ord + Clone + 'static,
        M: Send + 'static,
    {
        let (_, fetched) = dir.read_with_epoch(entity_id);
        fetched.filter(|addr| !addr.is_closed())
    }

    #[inline]
    pub(super) fn evict_slot(_uid: u64) {}
}

enum EntitySlot<M> {
    Active {
        addr: ActorRef<M>,
        lru_node: usize,
    },
    Passivating {
        pending: VecDeque<(M, Option<TraceContext>)>,
        waiters: Vec<ReplyTo<()>>,
    },
}

struct ShardHostState<Id, A, F>
where
    A: Actor,
{
    system: LocalActorSystem,
    config: EntityConfig,
    panic_policy: PanicPolicy,
    factory: F,
    entities: BTreeMap<Id, EntitySlot<A::Msg>>,
    lru: LruList<Id>,
    /// Direct active-entity route table populated when `max_entities` is unbounded so
    /// warm cross-shard tells/asks bypass the coordinator actor completely while falling
    /// back safely to the coordinator on passivation/exit.
    active_routes: Option<ActiveDirectory<Id, A::Msg>>,
    closing: bool,
    shutdown_waiters: Vec<ReplyTo<()>>,
}

impl<Id, A, F> ShardHostState<Id, A, F>
where
    Id: Ord + Clone + Send + 'static,
    A: Actor,
    A::Msg: Send,
    F: Fn(&Id) -> A + 'static,
{
    #[inline]
    fn touch_active_slot(&mut self, lru_node: usize) {
        if lru_node != LRU_NONE {
            self.lru.touch(lru_node);
        }
    }

    #[inline]
    fn publish_active_route(&self, id: Id, addr: ActorRef<A::Msg>) {
        if !self.closing
            && let Some(routes) = &self.active_routes
        {
            routes.insert(id, addr);
        }
    }

    #[inline]
    fn remove_active_route(&self, id: &Id) {
        if let Some(routes) = &self.active_routes {
            routes.remove(id);
        }
    }

    #[inline]
    fn clear_active_routes(&self) {
        if let Some(routes) = &self.active_routes {
            routes.clear();
        }
    }

    fn collect_lru_evictions(&mut self, protect: &Id) -> Vec<ActorRef<A::Msg>> {
        let Some(cap) = self.config.effective_max_entities() else {
            return Vec::new();
        };
        let mut victims = Vec::new();
        while self.lru.len() > cap {
            let Some(victim_id) = self.lru.evict_oldest_except(protect) else {
                break;
            };
            self.remove_active_route(&victim_id);
            if let Some(slot @ EntitySlot::Active { .. }) = self.entities.get_mut(&victim_id) {
                let prev = core::mem::replace(
                    slot,
                    EntitySlot::Passivating {
                        pending: VecDeque::new(),
                        waiters: Vec::new(),
                    },
                );
                if let EntitySlot::Active { addr, .. } = prev {
                    victims.push(addr);
                }
            }
        }
        victims
    }

    fn notify_shutdown_if_empty(&mut self) -> Vec<ReplyTo<()>> {
        if self.closing && self.entities.is_empty() {
            core::mem::take(&mut self.shutdown_waiters)
        } else {
            Vec::new()
        }
    }
}

type SharedHostState<Id, A, F> = Rc<RefCell<ShardHostState<Id, A, F>>>;

fn spawn_shared_entity_locked<Id, A, F>(
    host_rc: &SharedHostState<Id, A, F>,
    state: &mut ShardHostState<Id, A, F>,
    entity_id: Id,
    mut prefill: VecDeque<(A::Msg, Option<TraceContext>)>,
    publish_route_now: bool,
) -> (ActorRef<A::Msg>, Vec<ActorRef<A::Msg>>)
where
    Id: Ord + Clone + Send + 'static,
    A: Actor,
    A::Msg: Send,
    F: Fn(&Id) -> A + 'static,
{
    let actor_id = state.system.next_actor_id();
    let (tx, rx) = shared_mailbox::<A::Msg>(actor_id, state.config.mailbox);
    let addr = ActorRef::new(tx);

    let inspect_ref = addr.clone();
    state
        .system
        .register_entity_inspector(actor_id, move |reply| inspect_ref.request_sys_status(reply));

    while let Some((msg, trace)) = prefill.pop_front() {
        let _ = addr.try_tell_traced(msg, trace);
    }

    let lru_node = if state.config.effective_max_entities().is_some() {
        state.lru.push_back(entity_id.clone())
    } else {
        LRU_NONE
    };
    state.entities.insert(
        entity_id.clone(),
        EntitySlot::Active {
            addr: addr.clone(),
            lru_node,
        },
    );
    if publish_route_now {
        state.publish_active_route(entity_id.clone(), addr.clone());
    }
    let victims = state.collect_lru_evictions(&entity_id);

    let actor_config = ActorConfig {
        mailbox: state.config.mailbox,
        supervision: state.config.supervision,
        panic_policy: state.panic_policy,
        idle_timeout: state.config.idle_passivation,
    };

    let runtime: TokioLocalRuntime = state.system.runtime().clone();
    let runtime_handle = state.system.runtime_handle();
    let boundary = StdPanicBoundary::new(state.panic_policy);
    let dyn_boundary = state.system.dyn_boundary(state.panic_policy);

    let host_for_factory = Rc::clone(host_rc);
    let id_for_factory = entity_id.clone();
    let factory = move || {
        let state_ref = host_for_factory.borrow();
        (state_ref.factory)(&id_for_factory)
    };

    let host_for_passivate = Rc::clone(host_rc);
    let id_for_passivate = entity_id.clone();
    let on_passivate: Rc<dyn Fn()> = Rc::new(move || {
        passivate_entity_local(&host_for_passivate, &id_for_passivate);
    });

    let host_for_exit = Rc::clone(host_rc);
    let id_for_exit = entity_id;
    let system_for_exit = state.system.clone();
    let on_exit = Box::new(move |_reason: ExitReason| {
        system_for_exit.unregister_entity_inspector(actor_id);
        let (waiters, shutdown_waiters, dropped_pending, lru_victims) = {
            let mut state = host_for_exit.borrow_mut();
            let prev = state.entities.remove(&id_for_exit);
            match prev {
                Some(EntitySlot::Passivating { pending, waiters })
                    if !state.closing && !pending.is_empty() =>
                {
                    let (_, victims) = spawn_shared_entity_locked(
                        &host_for_exit,
                        &mut state,
                        id_for_exit.clone(),
                        pending,
                        true,
                    );
                    (waiters, Vec::new(), VecDeque::new(), victims)
                }
                Some(EntitySlot::Passivating { pending, waiters }) => {
                    let sw = state.notify_shutdown_if_empty();
                    (waiters, sw, pending, Vec::new())
                }
                Some(EntitySlot::Active { lru_node, .. }) => {
                    state.remove_active_route(&id_for_exit);
                    if lru_node != LRU_NONE {
                        state.lru.remove(lru_node);
                    }
                    let sw = state.notify_shutdown_if_empty();
                    (Vec::new(), sw, VecDeque::new(), Vec::new())
                }
                None => {
                    let sw = state.notify_shutdown_if_empty();
                    (Vec::new(), sw, VecDeque::new(), Vec::new())
                }
            }
        };

        drop(dropped_pending);
        for victim in lru_victims {
            let _ = victim.passivate();
        }
        for waiter in waiters {
            let _ = waiter.send(());
        }
        for waiter in shutdown_waiters {
            let _ = waiter.send(());
        }
    });

    let hooks = RunnerHooks {
        on_passivate: Some(on_passivate),
        on_exit: Some(on_exit),
        id_gen: None,
        services: Some(state.system.services().clone()),
    };

    if let Some(gate_guard) = runtime.try_acquire_gate_guard() {
        tokio::task::spawn_local(run_actor_with_guard(
            actor_id,
            factory,
            rx,
            None,
            None,
            actor_config,
            runtime,
            boundary,
            runtime_handle,
            dyn_boundary,
            hooks,
            gate_guard,
            |_, _| {},
        ));
    }

    (addr, victims)
}

fn passivate_entity_local<Id, A, F>(host_rc: &SharedHostState<Id, A, F>, id: &Id)
where
    Id: Ord + Clone + Send + 'static,
    A: Actor,
    A::Msg: Send,
    F: Fn(&Id) -> A + 'static,
{
    let addr_to_stop = {
        let mut state = host_rc.borrow_mut();
        match state.entities.get_mut(id) {
            Some(slot @ EntitySlot::Active { .. }) => {
                let prev = core::mem::replace(
                    slot,
                    EntitySlot::Passivating {
                        pending: VecDeque::new(),
                        waiters: Vec::new(),
                    },
                );
                match prev {
                    EntitySlot::Active { addr, lru_node } => {
                        state.remove_active_route(id);
                        if lru_node != LRU_NONE {
                            state.lru.remove(lru_node);
                        }
                        Some(addr)
                    }
                    EntitySlot::Passivating { .. } => None,
                }
            }
            _ => None,
        }
    };
    if let Some(addr) = addr_to_stop {
        let _ = addr.passivate();
    }
}

struct ShardCoordinatorActor<Id, A, F>
where
    A: Actor,
{
    host: SharedHostState<Id, A, F>,
}

impl<Id, A, F> Actor for ShardCoordinatorActor<Id, A, F>
where
    Id: Ord + Clone + Send + 'static,
    A: Actor,
    A::Msg: Send,
    F: Fn(&Id) -> A + 'static,
{
    type Msg = ShardCommand<Id, A::Msg>;
    type Error = Infallible;

    async fn handle(
        &mut self,
        cmd: Self::Msg,
        ctx: &mut ActorContext<Self>,
    ) -> Result<(), Infallible> {
        let trace = ctx.trace_context();
        match cmd {
            ShardCommand::Deliver { id, msg, reply } => {
                enum Step<Id, M> {
                    Reply(DeliverOutcome<M>),
                    TrySend {
                        addr: ActorRef<M>,
                        msg: M,
                        victims: Vec<ActorRef<M>>,
                        publish_id: Option<Id>,
                    },
                }

                let step = {
                    let mut state = self.host.borrow_mut();
                    if state.closing {
                        Step::Reply(DeliverOutcome::Closed(msg))
                    } else {
                        let buf_cap = state.config.effective_passivating_buffer();
                        match state.entities.get_mut(&id) {
                            Some(EntitySlot::Active { addr, lru_node }) => {
                                let addr = addr.clone();
                                let node = *lru_node;
                                state.touch_active_slot(node);
                                Step::TrySend {
                                    addr,
                                    msg,
                                    victims: Vec::new(),
                                    publish_id: None,
                                }
                            }
                            Some(EntitySlot::Passivating { pending, waiters }) => {
                                if pending.len() < buf_cap {
                                    pending.push_back((msg, trace));
                                    Step::Reply(DeliverOutcome::Delivered)
                                } else {
                                    let (tx, rx) = ReplyTo::channel();
                                    waiters.push(tx);
                                    Step::Reply(DeliverOutcome::WaitPassivation { ready: rx, msg })
                                }
                            }
                            None => {
                                let publish_id = if state.active_routes.is_some() {
                                    Some(id.clone())
                                } else {
                                    None
                                };
                                let (addr, victims) = spawn_shared_entity_locked(
                                    &self.host,
                                    &mut state,
                                    id,
                                    VecDeque::new(),
                                    false,
                                );
                                Step::TrySend {
                                    addr,
                                    msg,
                                    victims,
                                    publish_id,
                                }
                            }
                        }
                    }
                };

                let outcome = match step {
                    Step::Reply(outcome) => outcome,
                    Step::TrySend {
                        addr,
                        msg,
                        victims,
                        publish_id,
                    } => {
                        for victim in victims {
                            let _ = victim.passivate();
                        }
                        let outcome = match addr.try_tell_traced(msg, trace) {
                            Ok(()) => DeliverOutcome::Delivered,
                            Err(TrySendError::Full(msg)) => {
                                DeliverOutcome::RetryDirect {
                                    addr: addr.clone(),
                                    msg,
                                }
                            }
                            Err(TrySendError::Closed(msg)) => DeliverOutcome::RetryCoordinator(msg),
                            Err(TrySendError::Unavailable) => {
                                unreachable!("local shard entity ref never returns Unavailable")
                            }
                        };
                        if let Some(pid) = publish_id
                            && !matches!(
                                outcome,
                                DeliverOutcome::Closed(_) | DeliverOutcome::RetryCoordinator(_)
                            )
                        {
                            self.host.borrow().publish_active_route(pid, addr);
                        }
                        outcome
                    }
                };
                let _ = reply.send(outcome);
            }
            ShardCommand::TryDeliver { id, msg, reply } => {
                enum Step<Id, M> {
                    Done(Result<(), ShardError<M>>),
                    TrySend {
                        addr: ActorRef<M>,
                        msg: M,
                        victims: Vec<ActorRef<M>>,
                        publish_id: Option<Id>,
                    },
                }

                let step = {
                    let mut state = self.host.borrow_mut();
                    if state.closing {
                        Step::Done(Err(ShardError::Closed(msg)))
                    } else {
                        let buf_cap = state.config.effective_passivating_buffer();
                        match state.entities.get_mut(&id) {
                            Some(EntitySlot::Active { addr, lru_node }) => {
                                let addr = addr.clone();
                                let node = *lru_node;
                                state.touch_active_slot(node);
                                Step::TrySend {
                                    addr,
                                    msg,
                                    victims: Vec::new(),
                                    publish_id: None,
                                }
                            }
                            Some(EntitySlot::Passivating { pending, .. }) => {
                                if pending.len() < buf_cap {
                                    pending.push_back((msg, trace));
                                    Step::Done(Ok(()))
                                } else {
                                    Step::Done(Err(ShardError::Full(msg)))
                                }
                            }
                            None => {
                                let publish_id = if state.active_routes.is_some() {
                                    Some(id.clone())
                                } else {
                                    None
                                };
                                let (addr, victims) = spawn_shared_entity_locked(
                                    &self.host,
                                    &mut state,
                                    id,
                                    VecDeque::new(),
                                    false,
                                );
                                Step::TrySend {
                                    addr,
                                    msg,
                                    victims,
                                    publish_id,
                                }
                            }
                        }
                    }
                };

                let res = match step {
                    Step::Done(res) => res,
                    Step::TrySend {
                        addr,
                        msg,
                        victims,
                        publish_id,
                    } => {
                        for victim in victims {
                            let _ = victim.passivate();
                        }
                        let res = match addr.try_tell_traced(msg, trace) {
                            Ok(()) => Ok(()),
                            Err(TrySendError::Full(m)) => Err(ShardError::Full(m)),
                            Err(TrySendError::Closed(m)) => Err(ShardError::Closed(m)),
                            Err(TrySendError::Unavailable) => Err(ShardError::Unavailable),
                        };
                        if let Some(pid) = publish_id
                            && !matches!(res, Err(ShardError::Closed(_)))
                        {
                            self.host.borrow().publish_active_route(pid, addr);
                        }
                        res
                    }
                };
                let _ = reply.send(res);
            }
            ShardCommand::Resolve { id, reply } => {
                let (res, victims) = {
                    let mut state = self.host.borrow_mut();
                    if state.closing {
                        (Err(ShardError::Closed(())), Vec::new())
                    } else {
                        match state.entities.get(&id) {
                            Some(EntitySlot::Active { addr, lru_node }) => {
                                let addr = addr.clone();
                                let node = *lru_node;
                                state.touch_active_slot(node);
                                (Ok(addr), Vec::new())
                            }
                            Some(EntitySlot::Passivating { .. }) => {
                                (Err(ShardError::Full(())), Vec::new())
                            }
                            None => {
                                let (addr, victims) = spawn_shared_entity_locked(
                                    &self.host,
                                    &mut state,
                                    id,
                                    VecDeque::new(),
                                    true,
                                );
                                (Ok(addr), victims)
                            }
                        }
                    }
                };
                for victim in victims {
                    let _ = victim.passivate();
                }
                let _ = reply.send(res);
            }
            ShardCommand::Passivate { id } => {
                passivate_entity_local(&self.host, &id);
            }
            #[cfg(feature = "cluster")]
            ShardCommand::Watch {
                id,
                callback,
                reply,
            } => {
                let (res, victims) = {
                    let mut state = self.host.borrow_mut();
                    if state.closing {
                        (Err(ExitReason::Normal), Vec::new())
                    } else {
                        match state.entities.get(&id) {
                            Some(EntitySlot::Active { addr, lru_node }) => {
                                let addr = addr.clone();
                                let node = *lru_node;
                                state.touch_active_slot(node);
                                (Ok(addr), Vec::new())
                            }
                            Some(EntitySlot::Passivating { .. }) => {
                                (Err(ExitReason::Passivated), Vec::new())
                            }
                            None => {
                                let (addr, victims) = spawn_shared_entity_locked(
                                    &self.host,
                                    &mut state,
                                    id,
                                    VecDeque::new(),
                                    true,
                                );
                                (Ok(addr), victims)
                            }
                        }
                    }
                };
                for victim in victims {
                    let _ = victim.passivate();
                }
                match res {
                    Ok(addr) => {
                        let wid = addr.watch_with(callback);
                        let _ = reply.send(Ok((addr, wid)));
                    }
                    Err(reason) => {
                        let _ = reply.send(Err(reason));
                    }
                }
            }
            ShardCommand::EntityCount { reply } => {
                let count = self.host.borrow().entities.len();
                let _ = reply.send(count);
            }
            ShardCommand::Shutdown { reply } => {
                let (addrs, waiters, dropped_pending, immediate_reply) = {
                    let mut state = self.host.borrow_mut();
                    state.closing = true;
                    state.clear_active_routes();
                    let mut addrs = Vec::new();
                    let mut waiters = Vec::new();
                    let mut dropped_pending = Vec::new();
                    for slot in state.entities.values_mut() {
                        match slot {
                            EntitySlot::Active { addr, .. } => addrs.push(addr.clone()),
                            EntitySlot::Passivating {
                                pending,
                                waiters: w,
                            } => {
                                dropped_pending.extend(pending.drain(..));
                                waiters.append(w);
                            }
                        }
                    }
                    state.lru.clear();
                    if state.entities.is_empty() {
                        (addrs, waiters, dropped_pending, Some(reply))
                    } else {
                        state.shutdown_waiters.push(reply);
                        (addrs, waiters, dropped_pending, None)
                    }
                };
                drop(dropped_pending);
                for w in waiters {
                    let _ = w.send(());
                }
                for addr in addrs {
                    let _ = addr.drain_and_stop();
                }
                if let Some(reply) = immediate_reply {
                    let _ = reply.send(());
                }
            }
        }
        Ok(())
    }
}

/// Handle to one shard's entity coordinator, used to assemble a [`DirectShardTransport`].
pub struct ShardEndpoint<Id, M> {
    shard: ShardId,
    coord: ActorRef<ShardCommand<Id, M>>,
    active_routes: Option<ActiveDirectory<Id, M>>,
}

impl<Id, M> Clone for ShardEndpoint<Id, M> {
    #[inline]
    fn clone(&self) -> Self {
        Self {
            shard: self.shard,
            coord: self.coord.clone(),
            active_routes: self.active_routes.clone(),
        }
    }
}

impl<Id, M> fmt::Debug for ShardEndpoint<Id, M> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ShardEndpoint")
            .field("shard", &self.shard)
            .field("coord", &self.coord)
            .finish()
    }
}

impl<Id, M> ShardEndpoint<Id, M> {
    /// Returns the [`ShardId`] served by this endpoint.
    #[inline]
    pub const fn shard(&self) -> ShardId {
        self.shard
    }
}

/// Spawns a shard coordinator on `system` hosting all entities partitioned onto
/// `system.shard()`.
///
/// Call this once per shard, collect all [`ShardEndpoint`]s sorted by [`ShardId`],
/// and pass them to [`ShardRegion::direct`].
pub fn spawn_shard_endpoint<Id, A, F>(
    system: &LocalActorSystem,
    config: EntityConfig,
    panic_policy: PanicPolicy,
    factory: F,
) -> ShardEndpoint<Id, A::Msg>
where
    Id: Ord + Clone + Send + 'static,
    A: Actor,
    A::Msg: Send,
    F: Fn(&Id) -> A + 'static,
{
    let active_routes = if config.effective_max_entities().is_none() {
        Some(Arc::new(ActiveDirectoryInner::new()))
    } else {
        None
    };

    let host = Rc::new(RefCell::new(ShardHostState {
        system: system.clone(),
        config,
        panic_policy,
        factory,
        entities: BTreeMap::new(),
        lru: LruList::new(),
        active_routes: active_routes.clone(),
        closing: false,
        shutdown_waiters: Vec::new(),
    }));

    let host_for_stop = Rc::clone(&host);
    let host_for_kill = Rc::clone(&host);
    system.register_shutdown_hooks(
        move || {
            let (addrs, waiters, dropped_pending) = {
                let mut state = host_for_stop.borrow_mut();
                state.closing = true;
                state.clear_active_routes();
                let mut addrs = Vec::new();
                let mut waiters = Vec::new();
                let mut dropped_pending = Vec::new();
                for slot in state.entities.values_mut() {
                    match slot {
                        EntitySlot::Active { addr, .. } => addrs.push(addr.clone()),
                        EntitySlot::Passivating {
                            pending,
                            waiters: w,
                        } => {
                            dropped_pending.extend(pending.drain(..));
                            waiters.append(w);
                        }
                    }
                }
                state.lru.clear();
                (addrs, waiters, dropped_pending)
            };
            drop(dropped_pending);
            for w in waiters {
                let _ = w.send(());
            }
            for addr in addrs {
                let _ = addr.drain_and_stop();
            }
        },
        move || {
            let (addrs, waiters, dropped_pending) = {
                let mut state = host_for_kill.borrow_mut();
                state.closing = true;
                state.clear_active_routes();
                let mut addrs = Vec::new();
                let mut waiters = Vec::new();
                let mut dropped_pending = Vec::new();
                for slot in state.entities.values_mut() {
                    match slot {
                        EntitySlot::Active { addr, .. } => addrs.push(addr.clone()),
                        EntitySlot::Passivating {
                            pending,
                            waiters: w,
                        } => {
                            dropped_pending.extend(pending.drain(..));
                            waiters.append(w);
                        }
                    }
                }
                state.lru.clear();
                (addrs, waiters, dropped_pending)
            };
            drop(dropped_pending);
            for w in waiters {
                let _ = w.send(());
            }
            for addr in addrs {
                let _ = addr.kill();
            }
        },
    );

    let host_obs = Rc::downgrade(&host);
    let shard_id = system.shard();
    let region_name = String::from(core::any::type_name::<A>());
    system.register_region_observer(move |top_n| {
        let host_rc = host_obs.upgrade()?;
        let state = host_rc.borrow();
        if state.closing && state.entities.is_empty() {
            return None;
        }
        let limit = top_n.min(MAX_OBSERVER_TOP_ENTRIES);
        let mut active_entities = 0usize;
        let mut passivating_entities = 0usize;
        let mut entries = Vec::with_capacity(state.entities.len());
        let mut passivating_idx = 0usize;
        for slot in state.entities.values() {
            match slot {
                EntitySlot::Active { addr, .. } => {
                    active_entities += 1;
                    entries.push(EntityObserverEntry {
                        shard: shard_id,
                        region_name: region_name.clone(),
                        entity_key: format!("{}", addr.id()),
                        actor_id: Some(addr.id()),
                        state: EntityLifecycleState::Active,
                        mailbox: addr.metrics(),
                        passivating_buffered: 0,
                    });
                }
                EntitySlot::Passivating { pending, .. } => {
                    passivating_entities += 1;
                    passivating_idx += 1;
                    entries.push(EntityObserverEntry {
                        shard: shard_id,
                        region_name: region_name.clone(),
                        entity_key: format!("passivating#{passivating_idx}"),
                        actor_id: None,
                        state: EntityLifecycleState::Passivating,
                        mailbox: MailboxMetrics::default(),
                        passivating_buffered: pending.len(),
                    });
                }
            }
        }
        entries.sort_by_key(|a| core::cmp::Reverse(a.hotness_key()));
        entries.truncate(limit);
        Some(RegionObserverSnapshot {
            shard: shard_id,
            region_name: region_name.clone(),
            active_entities,
            passivating_entities,
            max_entities: state.config.effective_max_entities(),
            top_entities: entries,
        })
    });

    let coord_config = ActorConfig::default()
        .with_mailbox(MailboxConfig::bounded(4096))
        .with_panic_policy(panic_policy);

    let host_clone = Rc::clone(&host);
    let coord = system.spawn_with(coord_config, move || ShardCoordinatorActor {
        host: Rc::clone(&host_clone),
    });

    ShardEndpoint {
        shard: system.shard(),
        coord,
        active_routes,
    }
}

struct DirectShardSlot<Id, M> {
    coord: ActorRef<ShardCommand<Id, M>>,
    active_routes: Option<ActiveDirectory<Id, M>>,
}

/// In-process cross-core [`ShardTransport`] using non-blocking coordinator dispatch
/// with direct [`ActorRef`] backpressure handoff (zero head-of-line blocking).
pub struct DirectShardTransport<Id, M> {
    shards: Arc<[DirectShardSlot<Id, M>]>,
}

impl<Id, M> Clone for DirectShardTransport<Id, M> {
    #[inline]
    fn clone(&self) -> Self {
        Self {
            shards: Arc::clone(&self.shards),
        }
    }
}

impl<Id, M> fmt::Debug for DirectShardTransport<Id, M> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DirectShardTransport")
            .field("num_shards", &self.shards.len())
            .finish()
    }
}

type BoxSendFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

impl<Id, M> DirectShardTransport<Id, M> {
    /// Builds a transport from one [`ShardEndpoint`] per shard (`0..N`).
    ///
    /// Endpoints are sorted by [`ShardId`] and verified to cover `0..endpoints.len()`
    /// contiguously.
    pub fn from_endpoints(mut endpoints: Vec<ShardEndpoint<Id, M>>) -> Self {
        assert!(
            !endpoints.is_empty(),
            "ShardRegion requires at least one shard"
        );
        endpoints.sort_by_key(|e| e.shard);
        for (idx, ep) in endpoints.iter().enumerate() {
            assert_eq!(
                ep.shard.as_usize(),
                idx,
                "shard endpoints must cover 0..N contiguously"
            );
        }
        let slots: Vec<_> = endpoints
            .into_iter()
            .map(|e| DirectShardSlot {
                coord: e.coord,
                active_routes: e.active_routes,
            })
            .collect();
        Self {
            shards: Arc::from(slots),
        }
    }

    #[cfg(feature = "cluster")]
    pub(crate) fn single_endpoint(endpoint: ShardEndpoint<Id, M>) -> Self {
        Self {
            shards: Arc::from([DirectShardSlot {
                coord: endpoint.coord,
                active_routes: endpoint.active_routes,
            }]),
        }
    }

    #[cfg(feature = "cluster")]
    pub(crate) fn try_watch_entity(
        &self,
        shard: ShardId,
        entity_id: Id,
        callback: actor_core::SharedWatchCallback,
    ) -> Result<EntityWatchReply<M>, ExitReason>
    where
        Id: Send + 'static,
        M: Send + 'static,
    {
        let Some(coord) = self.shard_coord(shard) else {
            return Err(ExitReason::Normal);
        };
        let (reply, rx) = ReplyTo::channel();
        match coord.try_tell(ShardCommand::Watch {
            id: entity_id,
            callback,
            reply,
        }) {
            Ok(()) => Ok(rx),
            Err(_) => Err(ExitReason::Normal),
        }
    }

    #[inline]
    fn shard_slot(&self, shard: ShardId) -> Option<&DirectShardSlot<Id, M>> {
        self.shards.get(shard.as_usize())
    }

    #[inline]
    fn shard_coord(&self, shard: ShardId) -> Option<&ActorRef<ShardCommand<Id, M>>> {
        self.shards.get(shard.as_usize()).map(|slot| &slot.coord)
    }

    #[cold]
    #[inline(never)]
    fn send_to_shard_slow<'a>(
        &'a self,
        slot: &'a DirectShardSlot<Id, M>,
        entity_id: Id,
        mut msg: M,
        initial_addr: Option<ActorRef<M>>,
    ) -> BoxSendFuture<'a, Result<(), ShardError<M>>>
    where
        Id: Ord + Clone + Send + Sync + 'static,
        M: Send + 'static,
    {
        Box::pin(async move {
            if let Some(addr) = initial_addr {
                match addr.tell(msg).await {
                    Ok(()) => return Ok(()),
                    Err(SendError::Closed(m)) => {
                        msg = m;
                    }
                    Err(SendError::Unavailable) => return Err(ShardError::Unavailable),
                }
            }
            let coord = &slot.coord;
            let mut retries = 0u8;
            loop {
                let (reply, rx) = ReplyTo::channel();
                if let Err(err) = coord
                    .tell(ShardCommand::Deliver {
                        id: entity_id.clone(),
                        msg,
                        reply,
                    })
                    .await
                {
                    return match err {
                        SendError::Closed(ShardCommand::Deliver { msg: unsent, .. }) => {
                            Err(ShardError::Closed(unsent))
                        }
                        _ => Err(ShardError::Unavailable),
                    };
                }

                match rx.await {
                    Ok(DeliverOutcome::Delivered) => return Ok(()),
                    Ok(DeliverOutcome::Closed(m)) => return Err(ShardError::Closed(m)),
                    Ok(DeliverOutcome::RetryDirect { addr, msg: m }) => match addr.tell(m).await {
                        Ok(()) => return Ok(()),
                        Err(SendError::Closed(m)) => {
                            if retries >= 2 {
                                return Err(ShardError::Closed(m));
                            }
                            retries += 1;
                            msg = m;
                        }
                        Err(SendError::Unavailable) => return Err(ShardError::Unavailable),
                    },
                    Ok(DeliverOutcome::WaitPassivation { ready, msg: m }) => {
                        let _ = ready.await;
                        msg = m;
                    }
                    Ok(DeliverOutcome::RetryCoordinator(m)) => {
                        if retries >= 2 {
                            return Err(ShardError::Closed(m));
                        }
                        retries += 1;
                        msg = m;
                    }
                    Err(_) => return Err(ShardError::Unavailable),
                }
            }
        })
    }

    #[cold]
    #[inline(never)]
    fn try_send_to_shard_slow<'a>(
        &'a self,
        slot: &'a DirectShardSlot<Id, M>,
        entity_id: Id,
        msg: M,
    ) -> BoxSendFuture<'a, Result<(), ShardError<M>>>
    where
        Id: Ord + Clone + Send + Sync + 'static,
        M: Send + 'static,
    {
        Box::pin(async move {
            let coord = &slot.coord;
            let (reply, rx) = ReplyTo::channel();
            if let Err(err) = coord
                .tell(ShardCommand::TryDeliver {
                    id: entity_id,
                    msg,
                    reply,
                })
                .await
            {
                return match err {
                    SendError::Closed(ShardCommand::TryDeliver { msg: unsent, .. }) => {
                        Err(ShardError::Closed(unsent))
                    }
                    _ => Err(ShardError::Unavailable),
                };
            }

            match rx.await {
                Ok(res) => res,
                Err(_) => Err(ShardError::Unavailable),
            }
        })
    }

    #[cold]
    #[inline(never)]
    fn resolve_entity_slow<'a>(
        &'a self,
        slot: &'a DirectShardSlot<Id, M>,
        entity_id: Id,
    ) -> BoxSendFuture<'a, Result<ActorRef<M>, ShardError<()>>>
    where
        Id: Ord + Clone + Send + Sync + 'static,
        M: Send + 'static,
    {
        Box::pin(async move {
            match slot
                .coord
                .ask(|reply| ShardCommand::Resolve {
                    id: entity_id,
                    reply,
                })
                .await
            {
                Ok(res) => res,
                Err(_) => Err(ShardError::Closed(())),
            }
        })
    }
}

impl<Id, M> ShardTransport<Id, M> for DirectShardTransport<Id, M>
where
    Id: Ord + Clone + Send + Sync + 'static,
    M: Send + 'static,
{
    #[inline]
    fn num_shards(&self) -> usize {
        self.shards.len()
    }

    #[inline]
    async fn send_to_shard(
        &self,
        shard: ShardId,
        entity_id: Id,
        msg: M,
    ) -> Result<(), ShardError<M>> {
        self.send_to_shard_hashed(shard, entity_id, None, msg).await
    }

    #[inline]
    async fn send_to_shard_hashed(
        &self,
        shard: ShardId,
        entity_id: Id,
        hash: Option<u64>,
        mut msg: M,
    ) -> Result<(), ShardError<M>> {
        let Some(slot) = self.shard_slot(shard) else {
            return Err(ShardError::InvalidShard {
                shard,
                num_shards: self.shards.len(),
                msg,
            });
        };

        let mut initial_addr = None;
        if let Some(routes) = &slot.active_routes {
            match route_cache::try_deliver(routes, &entity_id, hash, msg) {
                CacheTryDeliver::Delivered => return Ok(()),
                CacheTryDeliver::Full { addr, msg: m } => {
                    initial_addr = Some(addr);
                    msg = m;
                }
                CacheTryDeliver::Unavailable => return Err(ShardError::Unavailable),
                CacheTryDeliver::Miss(m) => {
                    msg = m;
                }
            }
        }

        self.send_to_shard_slow(slot, entity_id, msg, initial_addr)
            .await
    }

    #[inline]
    async fn try_send_to_shard(
        &self,
        shard: ShardId,
        entity_id: Id,
        msg: M,
    ) -> Result<(), ShardError<M>> {
        self.try_send_to_shard_hashed(shard, entity_id, None, msg)
            .await
    }

    #[inline]
    async fn try_send_to_shard_hashed(
        &self,
        shard: ShardId,
        entity_id: Id,
        hash: Option<u64>,
        mut msg: M,
    ) -> Result<(), ShardError<M>> {
        let Some(slot) = self.shard_slot(shard) else {
            return Err(ShardError::InvalidShard {
                shard,
                num_shards: self.shards.len(),
                msg,
            });
        };

        if let Some(routes) = &slot.active_routes {
            match route_cache::try_deliver(routes, &entity_id, hash, msg) {
                CacheTryDeliver::Delivered => return Ok(()),
                CacheTryDeliver::Full { msg: m, .. } => return Err(ShardError::Full(m)),
                CacheTryDeliver::Unavailable => return Err(ShardError::Unavailable),
                CacheTryDeliver::Miss(m) => {
                    msg = m;
                }
            }
        }

        self.try_send_to_shard_slow(slot, entity_id, msg).await
    }

    #[inline]
    async fn resolve_entity(
        &self,
        shard: ShardId,
        entity_id: Id,
    ) -> Result<ActorRef<M>, ShardError<()>> {
        self.resolve_entity_hashed(shard, entity_id, None).await
    }

    #[inline]
    async fn resolve_entity_hashed(
        &self,
        shard: ShardId,
        entity_id: Id,
        hash: Option<u64>,
    ) -> Result<ActorRef<M>, ShardError<()>> {
        let Some(slot) = self.shard_slot(shard) else {
            return Err(ShardError::InvalidShard {
                shard,
                num_shards: self.shards.len(),
                msg: (),
            });
        };

        if let Some(routes) = &slot.active_routes
            && let Some(addr) = route_cache::resolve(routes, &entity_id, hash)
        {
            return Ok(addr);
        }

        self.resolve_entity_slow(slot, entity_id).await
    }

    fn passivate_entity(&self, shard: ShardId, entity_id: Id) -> Result<(), ShardError<()>> {
        let Some(slot) = self.shard_slot(shard) else {
            return Err(ShardError::InvalidShard {
                shard,
                num_shards: self.shards.len(),
                msg: (),
            });
        };
        if let Some(routes) = &slot.active_routes {
            routes.remove(&entity_id);
        }
        slot.coord
            .try_tell(ShardCommand::Passivate { id: entity_id })
            .map_err(|err| match err {
                TrySendError::Full(_) => ShardError::Full(()),
                TrySendError::Closed(_) => ShardError::Closed(()),
                TrySendError::Unavailable => ShardError::Unavailable,
            })
    }

    async fn shard_entity_count(&self, shard: ShardId) -> Result<usize, AskError> {
        let Some(coord) = self.shard_coord(shard) else {
            return Err(AskError::Closed);
        };
        coord.ask(|reply| ShardCommand::EntityCount { reply }).await
    }

    async fn shutdown_shard(&self, shard: ShardId) {
        if let Some(slot) = self.shard_slot(shard) {
            let _ = slot
                .coord
                .ask(|reply| ShardCommand::Shutdown { reply })
                .await;
            if let Some(routes) = &slot.active_routes {
                route_cache::evict_slot(routes.uid);
            }
        }
    }
}

/// Akka/Pekko-style multi-shard entity router (`Send + Sync + Clone`).
///
/// Routes messages by `Id` (for example, `UserId` -> `WalletActor(user_id)`) to the
/// owning shard, activating entities lazily on demand with per-entity
/// concurrency and true cross-core backpressure.
pub struct ShardRegion<Id, M, T = DirectShardTransport<Id, M>, P = HashPartitioner> {
    transport: T,
    partitioner: P,
    _marker: core::marker::PhantomData<fn(Id, M)>,
}

impl<Id, M, T: Clone, P: Clone> Clone for ShardRegion<Id, M, T, P> {
    #[inline]
    fn clone(&self) -> Self {
        Self {
            transport: self.transport.clone(),
            partitioner: self.partitioner.clone(),
            _marker: core::marker::PhantomData,
        }
    }
}

impl<Id, M, T: fmt::Debug, P: fmt::Debug> fmt::Debug for ShardRegion<Id, M, T, P> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ShardRegion")
            .field("transport", &self.transport)
            .field("partitioner", &self.partitioner)
            .finish()
    }
}

impl<Id, M> ShardRegion<Id, M, DirectShardTransport<Id, M>, HashPartitioner>
where
    Id: Ord + core::hash::Hash + Clone + Send + Sync + 'static,
    M: Send + 'static,
{
    /// Creates a [`ShardRegion`] using [`DirectShardTransport`] and [`HashPartitioner`].
    pub fn direct(endpoints: Vec<ShardEndpoint<Id, M>>) -> Self {
        Self::new(
            DirectShardTransport::from_endpoints(endpoints),
            HashPartitioner,
        )
    }
}

impl<Id, M, T, P> ShardRegion<Id, M, T, P>
where
    T: ShardTransport<Id, M>,
    P: Partitioner<Id>,
{
    /// Creates a [`ShardRegion`] over a custom [`ShardTransport`] and [`Partitioner`].
    pub fn new(transport: T, partitioner: P) -> Self {
        Self {
            transport,
            partitioner,
            _marker: core::marker::PhantomData,
        }
    }

    /// Returns a reference to the underlying [`ShardTransport`].
    #[inline]
    pub fn transport(&self) -> &T {
        &self.transport
    }

    /// Returns the number of shards in this region.
    #[inline]
    pub fn num_shards(&self) -> usize {
        self.transport.num_shards()
    }

    /// Computes which [`ShardId`] owns `entity_id`.
    #[inline]
    pub fn shard_for(&self, entity_id: &Id) -> ShardId {
        self.partitioner
            .shard_for(entity_id, self.transport.num_shards())
    }

    /// Asynchronously delivers `msg` to entity `entity_id` with full cross-core
    /// backpressure and zero head-of-line blocking.
    #[inline]
    pub fn tell(
        &self,
        entity_id: Id,
        msg: M,
    ) -> impl Future<Output = Result<(), ShardError<M>>> + Send + use<'_, Id, M, T, P> {
        let (shard, hash) = self
            .partitioner
            .shard_and_hash(&entity_id, self.transport.num_shards());
        self.transport
            .send_to_shard_hashed(shard, entity_id, hash, msg)
    }

    /// Non-blockingly delivers `msg` to entity `entity_id`.
    #[inline]
    pub fn try_tell(
        &self,
        entity_id: Id,
        msg: M,
    ) -> impl Future<Output = Result<(), ShardError<M>>> + Send + use<'_, Id, M, T, P> {
        let (shard, hash) = self
            .partitioner
            .shard_and_hash(&entity_id, self.transport.num_shards());
        self.transport
            .try_send_to_shard_hashed(shard, entity_id, hash, msg)
    }

    /// Resolves (and lazily activates) a direct [`ActorRef<M>`] for `entity_id`,
    /// bypassing the shard coordinator for subsequent hot-entity messages.
    #[inline]
    pub fn entity_ref(
        &self,
        entity_id: Id,
    ) -> impl Future<Output = Result<ActorRef<M>, ShardError<()>>> + Send + use<'_, Id, M, T, P>
    {
        let (shard, hash) = self
            .partitioner
            .shard_and_hash(&entity_id, self.transport.num_shards());
        self.transport
            .resolve_entity_hashed(shard, entity_id, hash)
    }

    /// Sends a typed request to entity `entity_id` and awaits the reply.
    pub async fn ask<R: Send + 'static>(
        &self,
        entity_id: Id,
        make_msg: impl FnOnce(ReplyTo<R>) -> M,
    ) -> Result<R, AskError> {
        let (reply, rx) = ReplyTo::channel();
        self.tell(entity_id, make_msg(reply))
            .await
            .map_err(|err| match err {
                ShardError::Full(_) => AskError::Full,
                ShardError::Closed(_)
                | ShardError::Unavailable
                | ShardError::InvalidShard { .. } => AskError::Closed,
            })?;
        rx.await
    }

    /// Sends a typed request to entity `entity_id` with a whole-operation Tokio timeout.
    pub async fn ask_timeout<R: Send + 'static>(
        &self,
        entity_id: Id,
        duration: Duration,
        make_msg: impl FnOnce(ReplyTo<R>) -> M,
    ) -> Result<R, AskError> {
        tokio_timeout(duration, self.ask(entity_id, make_msg))
            .await
            .unwrap_or(Err(AskError::TimedOut(duration)))
    }

    /// Requests passivation for `entity_id` on its owning shard.
    pub fn passivate(&self, entity_id: Id) -> Result<(), ShardError<()>> {
        let shard = self.shard_for(&entity_id);
        self.transport.passivate_entity(shard, entity_id)
    }

    /// Returns the total active + passivating entity count summed across all shards.
    pub async fn total_entity_count(&self) -> usize {
        let mut total = 0usize;
        for idx in 0..self.transport.num_shards() {
            if let Ok(count) = self.transport.shard_entity_count(ShardId(idx as u16)).await {
                total += count;
            }
        }
        total
    }

    /// Gracefully shuts down all entities across every shard in the region.
    pub async fn shutdown(&self) {
        for idx in 0..self.transport.num_shards() {
            self.transport.shutdown_shard(ShardId(idx as u16)).await;
        }
    }
}

impl<Id, M, T, P> RegionTarget<Id, M> for ShardRegion<Id, M, T, P>
where
    Id: Ord + Clone + Send + Sync + 'static,
    M: Send + 'static,
    T: ShardTransport<Id, M>,
    P: Partitioner<Id>,
{
    #[inline]
    fn tell_entity(&self, id: Id, msg: M) -> impl Future<Output = Result<(), ShardError<M>>> {
        self.tell(id, msg)
    }

    #[inline]
    fn try_tell_entity(&self, id: Id, msg: M) -> impl Future<Output = Result<(), ShardError<M>>> {
        self.try_tell(id, msg)
    }

    async fn ask_entity<C: ReplyChannel>(
        &self,
        id: Id,
        make_msg: impl FnOnce(C) -> M,
    ) -> Result<C::Output, AskError> {
        let (reply, rx) = C::channel();
        self.tell(id, make_msg(reply))
            .await
            .map_err(|err| match err {
                ShardError::Full(_) => AskError::Full,
                ShardError::Closed(_)
                | ShardError::Unavailable
                | ShardError::InvalidShard { .. } => AskError::Closed,
            })?;
        rx.await
    }
}

impl<Id, M, T, P> TimedRegionTarget<Id, M> for ShardRegion<Id, M, T, P>
where
    Id: Ord + Clone + Send + Sync + 'static,
    M: Send + 'static,
    T: ShardTransport<Id, M>,
    P: Partitioner<Id>,
{
    async fn ask_entity_timeout<C: ReplyChannel>(
        &self,
        id: Id,
        duration: Duration,
        make_msg: impl FnOnce(C) -> M,
    ) -> Result<C::Output, AskError> {
        tokio_timeout(duration, self.ask_entity(id, make_msg))
            .await
            .unwrap_or(Err(AskError::TimedOut(duration)))
    }
}
