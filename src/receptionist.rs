//! Cross-shard strongly-typed service discovery ([`Receptionist`]) and dynamic
//! [`GroupRouter`] backed by [`ActorRef`](crate::ActorRef) / [`Recipient`] liveness watches.
//!
//! `Receptionist` is `Send + Sync + Clone` and safe to share across every shard
//! in a [`ShardedSystem`](crate::ShardedSystem). Every internal mutex guard is
//! released before invoking `watch_with`, `unwatch`, or subscriber notifications
//! so re-entrant lookups and registrations can never deadlock.

use core::{
    any::{Any, TypeId, type_name},
    fmt,
    hash::Hash,
    time::Duration,
};
use std::{
    collections::BTreeMap,
    sync::{Arc, Weak},
};

use crate::sync_loom::{AtomicUsize, Mutex, Ordering, RwLock};

use actor_core::{
    ActorId, ConsistentHashRing, DEFAULT_VIRTUAL_NODES, Listing, ReceptionistError, ReplyTo,
    RouterError, RoutingStrategy, ServiceKey, SubscriptionId, WatcherId,
};

use crate::actor_ref::Recipient;

type SharedSubscriberCb<M> = Arc<dyn Fn(Listing<Recipient<M>>) + Send + Sync>;

struct RegisteredShared<M> {
    recipient: Recipient<M>,
    watcher_id: Option<WatcherId>,
}

struct SharedSubEntry<M> {
    callback: SharedSubscriberCb<M>,
    unwatch_fn: Option<Box<dyn FnOnce() + Send>>,
}

struct SharedKeyBucket<M: Send + 'static> {
    service_name: String,
    entries: BTreeMap<ActorId, RegisteredShared<M>>,
    subscribers: BTreeMap<SubscriptionId, SharedSubEntry<M>>,
}

impl<M: Send + 'static> SharedKeyBucket<M> {
    fn new(service_name: String) -> Self {
        Self {
            service_name,
            entries: BTreeMap::new(),
            subscribers: BTreeMap::new(),
        }
    }

    fn snapshot(&self) -> Listing<Recipient<M>> {
        let instances = self.entries.values().map(|e| e.recipient.clone()).collect();
        Listing::new(self.service_name.clone(), instances)
    }

    fn subscriber_callbacks(&self) -> Vec<SharedSubscriberCb<M>> {
        self.subscribers
            .values()
            .map(|s| Arc::clone(&s.callback))
            .collect()
    }
}

trait AnySharedBucket: Send {
    fn protocol_type_id(&self) -> TypeId;
    fn protocol_type_name(&self) -> &'static str;
    fn as_any(&self) -> &dyn Any;
    fn as_any_mut(&mut self) -> &mut dyn Any;
    fn remove_subscriber(&mut self, sub_id: SubscriptionId) -> Option<Box<dyn FnOnce() + Send>>;
    fn is_empty(&self) -> bool;
}

impl<M: Send + 'static> AnySharedBucket for SharedKeyBucket<M> {
    fn protocol_type_id(&self) -> TypeId {
        TypeId::of::<M>()
    }

    fn protocol_type_name(&self) -> &'static str {
        type_name::<M>()
    }

    fn as_any(&self) -> &dyn Any {
        self
    }

    fn as_any_mut(&mut self) -> &mut dyn Any {
        self
    }

    fn remove_subscriber(&mut self, sub_id: SubscriptionId) -> Option<Box<dyn FnOnce() + Send>> {
        self.subscribers.remove(&sub_id).and_then(|s| s.unwatch_fn)
    }

    fn is_empty(&self) -> bool {
        self.entries.is_empty() && self.subscribers.is_empty()
    }
}

struct ReceptionistInner {
    next_sub_id: u64,
    buckets: BTreeMap<String, Box<dyn AnySharedBucket>>,
    sub_to_key: BTreeMap<SubscriptionId, String>,
}

impl ReceptionistInner {
    fn new() -> Self {
        Self {
            next_sub_id: 1,
            buckets: BTreeMap::new(),
            sub_to_key: BTreeMap::new(),
        }
    }

    fn alloc_sub_id(&mut self) -> SubscriptionId {
        let id = SubscriptionId(self.next_sub_id);
        self.next_sub_id = self.next_sub_id.wrapping_add(1).max(1);
        id
    }

    fn get_or_create_bucket<M: Send + 'static>(
        &mut self,
        key: &ServiceKey<M>,
    ) -> Result<&mut SharedKeyBucket<M>, ReceptionistError> {
        if let Some(existing) = self.buckets.get(key.name())
            && existing.protocol_type_id() != TypeId::of::<M>()
        {
            return Err(ReceptionistError::TypeMismatch {
                key: String::from(key.name()),
                expected: existing.protocol_type_name(),
                actual: type_name::<M>(),
            });
        }
        let bucket = self
            .buckets
            .entry(String::from(key.name()))
            .or_insert_with(|| Box::new(SharedKeyBucket::<M>::new(String::from(key.name()))));
        Ok(bucket
            .as_any_mut()
            .downcast_mut::<SharedKeyBucket<M>>()
            .expect("bucket protocol verified above"))
    }

    fn get_bucket<M: Send + 'static>(
        &self,
        key: &ServiceKey<M>,
    ) -> Result<Option<&SharedKeyBucket<M>>, ReceptionistError> {
        let Some(existing) = self.buckets.get(key.name()) else {
            return Ok(None);
        };
        if existing.protocol_type_id() != TypeId::of::<M>() {
            return Err(ReceptionistError::TypeMismatch {
                key: String::from(key.name()),
                expected: existing.protocol_type_name(),
                actual: type_name::<M>(),
            });
        }
        Ok(existing.as_any().downcast_ref::<SharedKeyBucket<M>>())
    }

    fn get_bucket_mut<M: Send + 'static>(
        &mut self,
        key: &ServiceKey<M>,
    ) -> Result<Option<&mut SharedKeyBucket<M>>, ReceptionistError> {
        let Some(existing) = self.buckets.get_mut(key.name()) else {
            return Ok(None);
        };
        if existing.protocol_type_id() != TypeId::of::<M>() {
            return Err(ReceptionistError::TypeMismatch {
                key: String::from(key.name()),
                expected: existing.protocol_type_name(),
                actual: type_name::<M>(),
            });
        }
        Ok(existing.as_any_mut().downcast_mut::<SharedKeyBucket<M>>())
    }

    fn gc_bucket_if_empty(&mut self, name: &str) {
        if self.buckets.get(name).is_some_and(|b| b.is_empty()) {
            self.buckets.remove(name);
        }
    }
}

/// Cross-shard, strongly-typed service directory (`Send + Sync + Clone`).
///
/// Actors on any shard can register themselves (or protocol-adapted [`Recipient<M>`]
/// handles) under a [`ServiceKey<M>`]. Liveness is monitored via cross-core
/// [`Recipient::watch_with`], automatically deregistering terminated actors and
/// pushing fresh [`Listing`] snapshots to active subscribers.
#[derive(Clone)]
pub struct Receptionist {
    inner: Arc<Mutex<ReceptionistInner>>,
}

impl Default for Receptionist {
    fn default() -> Self {
        Self::new()
    }
}

impl fmt::Debug for Receptionist {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let keys = self.inner.lock().map_or(0, |guard| guard.buckets.len());
        f.debug_struct("Receptionist").field("keys", &keys).finish()
    }
}

impl Receptionist {
    /// Creates an empty cross-shard receptionist.
    pub fn new() -> Self {
        Self {
            inner: Arc::new(Mutex::new(ReceptionistInner::new())),
        }
    }

    /// Registers an [`ActorRef<M>`](crate::ActorRef) or protocol-adapted [`Recipient<M>`]
    /// under `key`.
    ///
    /// Automatically attaches a cross-core liveness watch that removes the actor and
    /// notifies subscribers if it terminates.
    pub fn register<M: Send + 'static>(
        &self,
        key: &ServiceKey<M>,
        target: impl Into<Recipient<M>>,
    ) -> Result<(), ReceptionistError> {
        let recipient: Recipient<M> = target.into();
        let actor_id = recipient.id();
        if recipient.is_closed() {
            return Err(ReceptionistError::ActorClosed(actor_id));
        }

        let need_watch = {
            let mut inner = self
                .inner
                .lock()
                .unwrap_or_else(|poison| poison.into_inner());
            let bucket = inner.get_or_create_bucket(key)?;
            if let Some(existing) = bucket.entries.get_mut(&actor_id) {
                existing.recipient = recipient.clone();
                false
            } else {
                bucket.entries.insert(
                    actor_id,
                    RegisteredShared {
                        recipient: recipient.clone(),
                        watcher_id: None,
                    },
                );
                true
            }
        };

        if need_watch {
            let weak: Weak<Mutex<ReceptionistInner>> = Arc::downgrade(&self.inner);
            let key_clone = key.clone();
            let wid = recipient.watch_with(Box::new(move |_| {
                if let Some(strong) = weak.upgrade() {
                    let rec = Receptionist { inner: strong };
                    let _ = rec.remove_internal(&key_clone, actor_id, false);
                }
            }));

            let (notify, orphan_wid) = {
                let mut inner = self
                    .inner
                    .lock()
                    .unwrap_or_else(|poison| poison.into_inner());
                if let Ok(Some(bucket)) = inner.get_bucket_mut(key) {
                    if let Some(entry) = bucket.entries.get_mut(&actor_id) {
                        entry.watcher_id = Some(wid);
                        (
                            Some((bucket.snapshot(), bucket.subscriber_callbacks())),
                            None,
                        )
                    } else {
                        (None, Some(wid))
                    }
                } else {
                    (None, Some(wid))
                }
            };

            if let Some(stale_wid) = orphan_wid {
                let _ = recipient.unwatch(stale_wid);
            }
            if let Some((listing, callbacks)) = notify {
                for cb in callbacks {
                    cb(listing.clone());
                }
            }
        } else {
            let notify = {
                let inner = self
                    .inner
                    .lock()
                    .unwrap_or_else(|poison| poison.into_inner());
                inner
                    .get_bucket(key)
                    .ok()
                    .flatten()
                    .map(|b| (b.snapshot(), b.subscriber_callbacks()))
            };
            if let Some((listing, callbacks)) = notify {
                for cb in callbacks {
                    cb(listing.clone());
                }
            }
        }

        Ok(())
    }

    /// Explicitly removes `actor_id` from `key`, cancelling its liveness watcher and
    /// notifying active subscribers.
    pub fn deregister<M: Send + 'static>(&self, key: &ServiceKey<M>, actor_id: ActorId) -> bool {
        self.remove_internal(key, actor_id, true)
    }

    fn remove_internal<M: Send + 'static>(
        &self,
        key: &ServiceKey<M>,
        actor_id: ActorId,
        unwatch_target: bool,
    ) -> bool {
        let (removed, notify) = {
            let mut inner = self
                .inner
                .lock()
                .unwrap_or_else(|poison| poison.into_inner());
            let Ok(Some(bucket)) = inner.get_bucket_mut(key) else {
                return false;
            };
            let removed = bucket.entries.remove(&actor_id);
            let notify = if removed.is_some() {
                Some((bucket.snapshot(), bucket.subscriber_callbacks()))
            } else {
                None
            };
            inner.gc_bucket_if_empty(key.name());
            (removed, notify)
        };

        if let Some(entry) = removed {
            if unwatch_target && let Some(wid) = entry.watcher_id {
                let _ = entry.recipient.unwatch(wid);
            }
            if let Some((listing, callbacks)) = notify {
                for cb in callbacks {
                    cb(listing.clone());
                }
            }
            true
        } else {
            false
        }
    }

    /// Returns a point-in-time [`Listing`] of all live instances registered under `key`.
    pub fn find<M: Send + 'static>(
        &self,
        key: &ServiceKey<M>,
    ) -> Result<Listing<Recipient<M>>, ReceptionistError> {
        let inner = self
            .inner
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        match inner.get_bucket(key)? {
            Some(bucket) => Ok(bucket.snapshot()),
            None => Ok(Listing::new(String::from(key.name()), Vec::new())),
        }
    }

    /// Subscribes an actor (via a [`Recipient`] accepting [`Listing`]) to membership
    /// updates for `key`.
    ///
    /// Delivers the current [`Listing`] immediately and automatically unsubscribes
    /// if the subscriber actor terminates.
    pub fn subscribe<M: Send + 'static>(
        &self,
        key: &ServiceKey<M>,
        subscriber: impl Into<Recipient<Listing<Recipient<M>>>>,
    ) -> Result<SubscriptionId, ReceptionistError> {
        let sub_recipient: Recipient<Listing<Recipient<M>>> = subscriber.into();
        if sub_recipient.is_closed() {
            return Err(ReceptionistError::ActorClosed(sub_recipient.id()));
        }
        let delivery_target = sub_recipient.clone();
        let cb: SharedSubscriberCb<M> = Arc::new(move |listing| {
            let _ = delivery_target.try_tell(listing);
        });

        let (sub_id, initial_listing) = {
            let mut inner = self
                .inner
                .lock()
                .unwrap_or_else(|poison| poison.into_inner());
            let sub_id = inner.alloc_sub_id();
            let bucket = inner.get_or_create_bucket(key)?;
            bucket.subscribers.insert(
                sub_id,
                SharedSubEntry {
                    callback: Arc::clone(&cb),
                    unwatch_fn: None,
                },
            );
            let snapshot = bucket.snapshot();
            inner.sub_to_key.insert(sub_id, String::from(key.name()));
            (sub_id, snapshot)
        };

        let weak = Arc::downgrade(&self.inner);
        let wid = sub_recipient.watch_with(Box::new(move |_| {
            if let Some(strong) = weak.upgrade() {
                let rec = Receptionist { inner: strong };
                let _ = rec.unsubscribe_internal(sub_id, false);
            }
        }));

        let unwatch_target = sub_recipient.clone();
        let attached = {
            let mut inner = self
                .inner
                .lock()
                .unwrap_or_else(|poison| poison.into_inner());
            if let Ok(Some(bucket)) = inner.get_bucket_mut(key)
                && let Some(entry) = bucket.subscribers.get_mut(&sub_id)
            {
                entry.unwatch_fn = Some(Box::new(move || {
                    let _ = unwatch_target.unwatch(wid);
                }));
                true
            } else {
                false
            }
        };

        if attached {
            cb(initial_listing);
        } else {
            let _ = sub_recipient.unwatch(wid);
        }
        Ok(sub_id)
    }

    /// Subscribes a direct thread-safe callback to membership updates for `key`,
    /// immediately invoking it with the current [`Listing`].
    pub fn subscribe_callback<M: Send + 'static>(
        &self,
        key: &ServiceKey<M>,
        callback: impl Fn(Listing<Recipient<M>>) + Send + Sync + 'static,
    ) -> Result<SubscriptionId, ReceptionistError> {
        let cb: SharedSubscriberCb<M> = Arc::new(callback);
        let (sub_id, initial_listing) = {
            let mut inner = self
                .inner
                .lock()
                .unwrap_or_else(|poison| poison.into_inner());
            let sub_id = inner.alloc_sub_id();
            let bucket = inner.get_or_create_bucket(key)?;
            bucket.subscribers.insert(
                sub_id,
                SharedSubEntry {
                    callback: Arc::clone(&cb),
                    unwatch_fn: None,
                },
            );
            let snapshot = bucket.snapshot();
            inner.sub_to_key.insert(sub_id, String::from(key.name()));
            (sub_id, snapshot)
        };
        cb(initial_listing);
        Ok(sub_id)
    }

    /// Cancels a subscription previously returned by [`Self::subscribe`] or
    /// [`Self::subscribe_callback`].
    pub fn unsubscribe(&self, sub_id: SubscriptionId) -> bool {
        self.unsubscribe_internal(sub_id, true)
    }

    fn unsubscribe_internal(&self, sub_id: SubscriptionId, run_unwatch: bool) -> bool {
        let (removed, unwatch_fn) = {
            let mut inner = self
                .inner
                .lock()
                .unwrap_or_else(|poison| poison.into_inner());
            let Some(key_name) = inner.sub_to_key.remove(&sub_id) else {
                return false;
            };
            let unwatch = inner
                .buckets
                .get_mut(&key_name)
                .and_then(|b| b.remove_subscriber(sub_id));
            inner.gc_bucket_if_empty(&key_name);
            (true, unwatch)
        };
        if run_unwatch && let Some(f) = unwatch_fn {
            f();
        }
        removed
    }

    /// Creates a dynamic cross-shard [`GroupRouter<M>`] subscribed to `key`.
    pub fn group_router<M: Send + 'static>(
        &self,
        key: &ServiceKey<M>,
        strategy: RoutingStrategy,
    ) -> Result<GroupRouter<M>, ReceptionistError> {
        GroupRouter::new(self.clone(), key, strategy)
    }
}

struct GroupRouterTable<M: Send + 'static> {
    routees: Vec<Recipient<M>>,
    ring: ConsistentHashRing,
}

struct GroupRouterInner<M: Send + 'static> {
    receptionist: Receptionist,
    sub_id: SubscriptionId,
    strategy: RoutingStrategy,
    table: Arc<RwLock<GroupRouterTable<M>>>,
    cursor: AtomicUsize,
}

impl<M: Send + 'static> Drop for GroupRouterInner<M> {
    fn drop(&mut self) {
        let _ = self.receptionist.unsubscribe(self.sub_id);
    }
}

/// Dynamic cross-shard router (`Send + Sync + Clone`) subscribed to a [`ServiceKey<M>`].
///
/// Shares a single subscription across clones and automatically unsubscribes when the
/// last clone is dropped.
pub struct GroupRouter<M: Send + 'static> {
    inner: Arc<GroupRouterInner<M>>,
}

impl<M: Send + 'static> Clone for GroupRouter<M> {
    #[inline]
    fn clone(&self) -> Self {
        Self {
            inner: Arc::clone(&self.inner),
        }
    }
}

impl<M: Send + 'static> fmt::Debug for GroupRouter<M> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("GroupRouter")
            .field("strategy", &self.inner.strategy)
            .field("routees", &self.routee_count())
            .finish()
    }
}

impl<M: Send + 'static> GroupRouter<M> {
    /// Creates a new cross-shard group router subscribed to `key`.
    pub fn new(
        receptionist: Receptionist,
        key: &ServiceKey<M>,
        strategy: RoutingStrategy,
    ) -> Result<Self, ReceptionistError> {
        let table = Arc::new(RwLock::new(GroupRouterTable {
            routees: Vec::new(),
            ring: ConsistentHashRing::default(),
        }));
        let table_cb = Arc::clone(&table);
        let sub_id = receptionist.subscribe_callback(key, move |listing| {
            let routees = listing.into_instances();
            let ids: Vec<ActorId> = routees.iter().map(Recipient::id).collect();
            let ring = ConsistentHashRing::from_actor_ids(&ids, DEFAULT_VIRTUAL_NODES);
            let mut guard = table_cb
                .write()
                .unwrap_or_else(|poison| poison.into_inner());
            guard.routees = routees;
            guard.ring = ring;
        })?;
        Ok(Self {
            inner: Arc::new(GroupRouterInner {
                receptionist,
                sub_id,
                strategy,
                table,
                cursor: AtomicUsize::new(0),
            }),
        })
    }

    /// Number of currently live routees registered under this router's service key.
    #[inline]
    pub fn routee_count(&self) -> usize {
        self.inner
            .table
            .read()
            .unwrap_or_else(|poison| poison.into_inner())
            .routees
            .len()
    }

    /// Returns the configured [`RoutingStrategy`].
    #[inline]
    pub fn strategy(&self) -> RoutingStrategy {
        self.inner.strategy
    }

    fn pick_round_robin(&self) -> Option<Recipient<M>> {
        let guard = self
            .inner
            .table
            .read()
            .unwrap_or_else(|poison| poison.into_inner());
        let len = guard.routees.len();
        if len == 0 {
            return None;
        }
        let idx = self.inner.cursor.fetch_add(1, Ordering::Relaxed) % len;
        Some(guard.routees[idx].clone())
    }

    fn pick_consistent_hash<K: Hash + ?Sized>(&self, key: &K) -> Option<Recipient<M>> {
        let guard = self
            .inner
            .table
            .read()
            .unwrap_or_else(|poison| poison.into_inner());
        let idx = guard.ring.pick_index(key)?;
        guard.routees.get(idx).cloned()
    }

    /// Asynchronously routes `msg` to the next live routee with backpressure.
    pub async fn tell(&self, msg: M) -> Result<(), RouterError> {
        let target = self.pick_round_robin().ok_or(RouterError::NoRoutees)?;
        target.tell(msg).await?;
        Ok(())
    }

    /// Non-blockingly routes `msg` to the next live routee.
    pub fn try_tell(&self, msg: M) -> Result<(), RouterError> {
        let target = self.pick_round_robin().ok_or(RouterError::NoRoutees)?;
        target.try_tell(msg)?;
        Ok(())
    }

    /// Deterministically routes `msg` to the live routee owning `key` on the consistent-hash ring.
    pub async fn tell_keyed<K: Hash + ?Sized>(&self, key: &K, msg: M) -> Result<(), RouterError> {
        let target = self
            .pick_consistent_hash(key)
            .ok_or(RouterError::NoRoutees)?;
        target.tell(msg).await?;
        Ok(())
    }

    /// Non-blockingly routes `msg` to the live routee owning `key` on the consistent-hash ring.
    pub fn try_tell_keyed<K: Hash + ?Sized>(&self, key: &K, msg: M) -> Result<(), RouterError> {
        let target = self
            .pick_consistent_hash(key)
            .ok_or(RouterError::NoRoutees)?;
        target.try_tell(msg)?;
        Ok(())
    }

    /// Broadcasts `msg` (cloned) to every currently live routee, returning the count delivered.
    pub async fn broadcast(&self, msg: M) -> Result<usize, RouterError>
    where
        M: Clone,
    {
        self.broadcast_with(|| msg.clone()).await
    }

    /// Broadcasts messages produced by `make_msg` to every currently live routee,
    /// supporting protocol enums that are not `Clone` (for example enums carrying [`ReplyTo`]).
    pub async fn broadcast_with(
        &self,
        mut make_msg: impl FnMut() -> M,
    ) -> Result<usize, RouterError> {
        let targets: Vec<Recipient<M>> = self
            .inner
            .table
            .read()
            .unwrap_or_else(|poison| poison.into_inner())
            .routees
            .clone();
        if targets.is_empty() {
            return Err(RouterError::NoRoutees);
        }
        let mut delivered = 0usize;
        for target in targets {
            if target.tell(make_msg()).await.is_ok() {
                delivered += 1;
            }
        }
        if delivered == 0 {
            Err(RouterError::Closed)
        } else {
            Ok(delivered)
        }
    }

    /// Sends a typed request to the next live routee and awaits its reply.
    pub async fn ask<R: Send + 'static>(
        &self,
        make_msg: impl FnOnce(ReplyTo<R>) -> M,
    ) -> Result<R, RouterError> {
        let target = self.pick_round_robin().ok_or(RouterError::NoRoutees)?;
        Ok(target.ask(make_msg).await?)
    }

    /// Sends a typed request to the live routee owning `key` on the consistent-hash ring.
    pub async fn ask_keyed<K: Hash + ?Sized, R: Send + 'static>(
        &self,
        key: &K,
        make_msg: impl FnOnce(ReplyTo<R>) -> M,
    ) -> Result<R, RouterError> {
        let target = self
            .pick_consistent_hash(key)
            .ok_or(RouterError::NoRoutees)?;
        Ok(target.ask(make_msg).await?)
    }

    /// Sends a typed request to the next live routee with a whole-operation Tokio deadline.
    pub async fn ask_timeout<R: Send + 'static>(
        &self,
        duration: Duration,
        make_msg: impl FnOnce(ReplyTo<R>) -> M,
    ) -> Result<R, RouterError> {
        let target = self.pick_round_robin().ok_or(RouterError::NoRoutees)?;
        Ok(target.ask_timeout(duration, make_msg).await?)
    }

    /// Sends a typed request to the live routee owning `key` with a whole-operation Tokio deadline.
    pub async fn ask_keyed_timeout<K: Hash + ?Sized, R: Send + 'static>(
        &self,
        key: &K,
        duration: Duration,
        make_msg: impl FnOnce(ReplyTo<R>) -> M,
    ) -> Result<R, RouterError> {
        let target = self
            .pick_consistent_hash(key)
            .ok_or(RouterError::NoRoutees)?;
        Ok(target.ask_timeout(duration, make_msg).await?)
    }
}
