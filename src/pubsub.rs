//! Cross-shard strongly-typed topic publish/subscribe ([`EventBus`]).
//!
//! `EventBus` is `Send + Sync + Clone` and safe to share across every shard in a
//! [`ShardedSystem`](crate::ShardedSystem). Every internal mutex guard is released
//! before invoking `watch_with`, `unwatch`, or message delivery.

use core::{
    any::{Any, TypeId, type_name},
    fmt,
};
use std::{
    collections::BTreeMap,
    sync::{Arc, Weak},
};

use crate::sync_loom::Mutex;

use actor_core::{PubSubError, SubscriptionId, Topic, WatcherId};

use crate::actor_ref::Recipient;

struct SharedSub<E> {
    recipient: Recipient<E>,
    watcher_id: Option<WatcherId>,
}

struct SharedTopicBucket<E: Send + 'static> {
    subscribers: BTreeMap<SubscriptionId, SharedSub<E>>,
}

impl<E: Send + 'static> SharedTopicBucket<E> {
    fn new() -> Self {
        Self {
            subscribers: BTreeMap::new(),
        }
    }
}

trait AnySharedTopic: Send {
    fn event_type_id(&self) -> TypeId;
    fn event_type_name(&self) -> &'static str;
    fn as_any(&self) -> &dyn Any;
    fn as_any_mut(&mut self) -> &mut dyn Any;
    fn remove_subscriber(&mut self, sub_id: SubscriptionId) -> Option<Box<dyn FnOnce() + Send>>;
    fn is_empty(&self) -> bool;
}

impl<E: Send + 'static> AnySharedTopic for SharedTopicBucket<E> {
    fn event_type_id(&self) -> TypeId {
        TypeId::of::<E>()
    }

    fn event_type_name(&self) -> &'static str {
        type_name::<E>()
    }

    fn as_any(&self) -> &dyn Any {
        self
    }

    fn as_any_mut(&mut self) -> &mut dyn Any {
        self
    }

    fn remove_subscriber(&mut self, sub_id: SubscriptionId) -> Option<Box<dyn FnOnce() + Send>> {
        let entry = self.subscribers.remove(&sub_id)?;
        let wid = entry.watcher_id?;
        let target = entry.recipient;
        Some(Box::new(move || {
            let _ = target.unwatch(wid);
        }))
    }

    fn is_empty(&self) -> bool {
        self.subscribers.is_empty()
    }
}

struct EventBusInner {
    next_sub_id: u64,
    topics: BTreeMap<String, Box<dyn AnySharedTopic>>,
    sub_to_topic: BTreeMap<SubscriptionId, String>,
}

impl EventBusInner {
    fn new() -> Self {
        Self {
            next_sub_id: 1,
            topics: BTreeMap::new(),
            sub_to_topic: BTreeMap::new(),
        }
    }

    fn alloc_sub_id(&mut self) -> SubscriptionId {
        let id = SubscriptionId(self.next_sub_id);
        self.next_sub_id = self.next_sub_id.wrapping_add(1).max(1);
        id
    }

    fn get_or_create_bucket<E: Send + 'static>(
        &mut self,
        topic: &Topic<E>,
    ) -> Result<&mut SharedTopicBucket<E>, PubSubError> {
        if let Some(existing) = self.topics.get(topic.name())
            && existing.event_type_id() != TypeId::of::<E>()
        {
            return Err(PubSubError::TypeMismatch {
                topic: String::from(topic.name()),
                expected: existing.event_type_name(),
                actual: type_name::<E>(),
            });
        }
        let bucket = self
            .topics
            .entry(String::from(topic.name()))
            .or_insert_with(|| Box::new(SharedTopicBucket::<E>::new()));
        Ok(bucket
            .as_any_mut()
            .downcast_mut::<SharedTopicBucket<E>>()
            .expect("topic event type verified above"))
    }

    fn get_bucket<E: Send + 'static>(
        &self,
        topic: &Topic<E>,
    ) -> Result<Option<&SharedTopicBucket<E>>, PubSubError> {
        let Some(existing) = self.topics.get(topic.name()) else {
            return Ok(None);
        };
        if existing.event_type_id() != TypeId::of::<E>() {
            return Err(PubSubError::TypeMismatch {
                topic: String::from(topic.name()),
                expected: existing.event_type_name(),
                actual: type_name::<E>(),
            });
        }
        Ok(existing.as_any().downcast_ref::<SharedTopicBucket<E>>())
    }

    fn get_bucket_mut<E: Send + 'static>(
        &mut self,
        topic: &Topic<E>,
    ) -> Result<Option<&mut SharedTopicBucket<E>>, PubSubError> {
        let Some(existing) = self.topics.get_mut(topic.name()) else {
            return Ok(None);
        };
        if existing.event_type_id() != TypeId::of::<E>() {
            return Err(PubSubError::TypeMismatch {
                topic: String::from(topic.name()),
                expected: existing.event_type_name(),
                actual: type_name::<E>(),
            });
        }
        Ok(existing.as_any_mut().downcast_mut::<SharedTopicBucket<E>>())
    }

    fn gc_topic_if_empty(&mut self, name: &str) {
        if self.topics.get(name).is_some_and(|b| b.is_empty()) {
            self.topics.remove(name);
        }
    }
}

/// Cross-shard strongly-typed topic publish/subscribe bus (`Send + Sync + Clone`).
///
/// Automatically unsubscribes terminated actors via cross-core [`Recipient::watch_with`].
#[derive(Clone)]
pub struct EventBus {
    inner: Arc<Mutex<EventBusInner>>,
}

impl Default for EventBus {
    fn default() -> Self {
        Self::new()
    }
}

impl fmt::Debug for EventBus {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let topics = self.inner.lock().map_or(0, |g| g.topics.len());
        f.debug_struct("EventBus").field("topics", &topics).finish()
    }
}

impl EventBus {
    /// Creates an empty cross-shard event bus.
    pub fn new() -> Self {
        Self {
            inner: Arc::new(Mutex::new(EventBusInner::new())),
        }
    }

    /// Subscribes an [`ActorRef<E>`](crate::ActorRef) or protocol-adapted [`Recipient<E>`]
    /// to `topic`, automatically unsubscribing if the subscriber terminates.
    pub fn subscribe<E: Send + 'static>(
        &self,
        topic: &Topic<E>,
        target: impl Into<Recipient<E>>,
    ) -> Result<SubscriptionId, PubSubError> {
        let recipient: Recipient<E> = target.into();
        if recipient.is_closed() {
            return Err(PubSubError::ActorClosed(recipient.id()));
        }

        let sub_id = {
            let mut inner = self
                .inner
                .lock()
                .unwrap_or_else(|poison| poison.into_inner());
            let sub_id = inner.alloc_sub_id();
            let bucket = inner.get_or_create_bucket(topic)?;
            bucket.subscribers.insert(
                sub_id,
                SharedSub {
                    recipient: recipient.clone(),
                    watcher_id: None,
                },
            );
            inner
                .sub_to_topic
                .insert(sub_id, String::from(topic.name()));
            sub_id
        };

        let weak: Weak<Mutex<EventBusInner>> = Arc::downgrade(&self.inner);
        let wid = recipient.watch_with(Box::new(move |_| {
            if let Some(strong) = weak.upgrade() {
                let bus = EventBus { inner: strong };
                let _ = bus.unsubscribe_internal(sub_id, false);
            }
        }));

        let attached = {
            let mut inner = self
                .inner
                .lock()
                .unwrap_or_else(|poison| poison.into_inner());
            if let Ok(Some(bucket)) = inner.get_bucket_mut(topic)
                && let Some(entry) = bucket.subscribers.get_mut(&sub_id)
            {
                entry.watcher_id = Some(wid);
                true
            } else {
                false
            }
        };

        if !attached {
            let _ = recipient.unwatch(wid);
        }

        Ok(sub_id)
    }

    /// Cancels a subscription returned by [`Self::subscribe`].
    pub fn unsubscribe(&self, sub_id: SubscriptionId) -> bool {
        self.unsubscribe_internal(sub_id, true)
    }

    fn unsubscribe_internal(&self, sub_id: SubscriptionId, run_unwatch: bool) -> bool {
        let (removed, unwatch_fn) = {
            let mut inner = self
                .inner
                .lock()
                .unwrap_or_else(|poison| poison.into_inner());
            let Some(topic_name) = inner.sub_to_topic.remove(&sub_id) else {
                return false;
            };
            let unwatch = inner
                .topics
                .get_mut(&topic_name)
                .and_then(|b| b.remove_subscriber(sub_id));
            inner.gc_topic_if_empty(&topic_name);
            (true, unwatch)
        };
        if run_unwatch && let Some(f) = unwatch_fn {
            f();
        }
        removed
    }

    /// Non-blockingly publishes `event` to every live subscriber of `topic` via `try_tell`,
    /// returning how many subscribers accepted the event.
    pub fn publish<E: Clone + Send + 'static>(
        &self,
        topic: &Topic<E>,
        event: E,
    ) -> Result<usize, PubSubError> {
        let targets: Vec<Recipient<E>> = {
            let inner = self
                .inner
                .lock()
                .unwrap_or_else(|poison| poison.into_inner());
            match inner.get_bucket(topic)? {
                Some(bucket) => bucket
                    .subscribers
                    .values()
                    .map(|s| s.recipient.clone())
                    .collect(),
                None => return Ok(0),
            }
        };

        let mut delivered = 0usize;
        let len = targets.len();
        for (i, target) in targets.into_iter().enumerate() {
            let msg = if i + 1 == len {
                return Ok(delivered + usize::from(target.try_tell(event).is_ok()));
            } else {
                event.clone()
            };
            if target.try_tell(msg).is_ok() {
                delivered += 1;
            }
        }
        Ok(delivered)
    }

    /// Asynchronously publishes `event` with bounded cross-core backpressure to every
    /// live subscriber of `topic`, returning how many accepted the event.
    pub async fn publish_async<E: Clone + Send + 'static>(
        &self,
        topic: &Topic<E>,
        event: E,
    ) -> Result<usize, PubSubError> {
        let targets: Vec<Recipient<E>> = {
            let inner = self
                .inner
                .lock()
                .unwrap_or_else(|poison| poison.into_inner());
            match inner.get_bucket(topic)? {
                Some(bucket) => bucket
                    .subscribers
                    .values()
                    .map(|s| s.recipient.clone())
                    .collect(),
                None => return Ok(0),
            }
        };

        let mut delivered = 0usize;
        let len = targets.len();
        for (i, target) in targets.into_iter().enumerate() {
            let msg = if i + 1 == len {
                return Ok(delivered + usize::from(target.tell(event).await.is_ok()));
            } else {
                event.clone()
            };
            if target.tell(msg).await.is_ok() {
                delivered += 1;
            }
        }
        Ok(delivered)
    }

    /// Returns the number of live subscribers registered for `topic`.
    pub fn subscriber_count<E: Send + 'static>(
        &self,
        topic: &Topic<E>,
    ) -> Result<usize, PubSubError> {
        let inner = self
            .inner
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        Ok(inner.get_bucket(topic)?.map_or(0, |b| b.subscribers.len()))
    }
}
