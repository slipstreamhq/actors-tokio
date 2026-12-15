//! Direct non-sharded remote actors (`ActorTell`, `WatchActor`/`UnwatchActor`),
//! bidirectional remote OTP links (`LinkActor`/`UnlinkActor`/`RemoteExit`),
//! cluster-wide service discovery (`ClusterServiceDirectory` + [`ClusterGroupRouter`]),
//! and cluster-wide topic pub/sub (`ClusterTopicBus`) (Milestone 2.6).

use core::{
    any::{Any, TypeId, type_name},
    fmt,
    future::Future,
    pin::Pin,
    sync::atomic::{AtomicU64, AtomicUsize, Ordering},
    time::Duration,
};
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex, RwLock, Weak},
};

use actor_core::{
    ActorId, AskError, Codec, CodecError, CorrelationId, CreditError, DeliveryOutcome, DownEvent,
    ExitReason, Incarnation, Listing, MAX_SERVICE_KEY_BYTES, MAX_SERVICE_SYNC_ENTRIES,
    MAX_TOPIC_NAME_BYTES, NodeEpoch, NodeId, PubSubError, RegionId, RemoteCodec,
    RemoteDecodeContext, ReplyTo, RouterError, RoutingStrategy, SendError, ServiceKey, ShardId,
    SharedWatchCallback, SubscriptionId, SystemSignal, TellMode, Topic, TrySendError, WatcherId,
    WireFrame, current_trace_context, encode_frame_with_trace,
};

use crate::{
    actor_ref::{ActorRef, RemoteActorTarget},
    remote::{
        config::ClusterError,
        gossip::OutboundWatchKind,
        transport::{
            ActiveSession, LocalLoopbackReplySender, NodeCorrelationRegistry, NodeTransportContext,
            TrackedEncodeContext, push_control_frame,
        },
    },
};

const MAX_REMOTE_LINKS: usize = 32_768;

/// Handle returned by [`crate::remote::ClusterNode::link_remote`] allowing explicit
/// remote unlink via [`crate::remote::ClusterNode::unlink_remote`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct RemoteLinkHandle {
    pub(crate) link_id: CorrelationId,
    pub(crate) local_actor: ActorId,
    pub(crate) remote_actor: ActorId,
}

impl RemoteLinkHandle {
    /// Returns the local actor identifier participating in this remote link.
    #[inline]
    pub const fn local_actor(&self) -> ActorId {
        self.local_actor
    }

    /// Returns the remote actor identifier participating in this remote link.
    #[inline]
    pub const fn remote_actor(&self) -> ActorId {
        self.remote_actor
    }
}

/// Object-safe dispatch target for an exposed direct non-sharded local actor.
pub(crate) trait DirectActorEndpoint: Send + Sync + 'static {
    fn is_closed(&self) -> bool;
    fn deliver_raw(
        &self,
        mode: TellMode,
        payload: Vec<u8>,
        decode_ctx: Arc<dyn RemoteDecodeContext + Send + Sync>,
    ) -> Pin<Box<dyn Future<Output = DeliveryOutcome> + Send>>;
    fn watch_with(&self, callback: SharedWatchCallback) -> WatcherId;
    fn unwatch(&self, id: WatcherId) -> bool;
    fn send_exit(&self, source: ActorId, reason: ExitReason);
}

struct TypedDirectEndpoint<M, C> {
    actor: ActorRef<M>,
    codec: C,
}

impl<M, C> DirectActorEndpoint for TypedDirectEndpoint<M, C>
where
    M: Send + 'static,
    C: RemoteCodec<M>,
{
    fn is_closed(&self) -> bool {
        self.actor.is_closed()
    }

    fn deliver_raw(
        &self,
        mode: TellMode,
        payload: Vec<u8>,
        decode_ctx: Arc<dyn RemoteDecodeContext + Send + Sync>,
    ) -> Pin<Box<dyn Future<Output = DeliveryOutcome> + Send>> {
        let msg = match self.codec.decode(&payload, decode_ctx.as_ref()) {
            Ok(m) => m,
            Err(err) => {
                let outcome = DeliveryOutcome::DecodeError(err.0);
                return Box::pin(async move { outcome });
            }
        };
        let actor = self.actor.clone();
        Box::pin(async move {
            match mode {
                TellMode::Tell => match actor.tell(msg).await {
                    Ok(()) => DeliveryOutcome::Accepted,
                    Err(SendError::Closed(_) | SendError::Unavailable) => DeliveryOutcome::Closed,
                },
                TellMode::TryTell => match actor.try_tell(msg) {
                    Ok(()) => DeliveryOutcome::Accepted,
                    Err(TrySendError::Full(_)) => DeliveryOutcome::Full,
                    Err(TrySendError::Closed(_) | TrySendError::Unavailable) => {
                        DeliveryOutcome::Closed
                    }
                },
            }
        })
    }

    fn watch_with(&self, callback: SharedWatchCallback) -> WatcherId {
        self.actor.watch_with(callback)
    }

    fn unwatch(&self, id: WatcherId) -> bool {
        self.actor.unwatch(id)
    }

    fn send_exit(&self, source: ActorId, reason: ExitReason) {
        let _ = self.actor.send_system(SystemSignal::Exit(DownEvent {
            actor_id: source,
            incarnation: Incarnation(0),
            reason,
        }));
    }
}

struct ExposedActorEntry {
    generation: u64,
    endpoint: Arc<dyn DirectActorEndpoint>,
    watcher_id: Option<WatcherId>,
}

/// Thread-safe registry of locally exposed non-sharded actors reachable via `ActorTell`,
/// `WatchActor`, and `LinkActor`.
pub(crate) struct DirectActorRegistry {
    next_gen: AtomicU64,
    entries: RwLock<BTreeMap<ActorId, ExposedActorEntry>>,
}

impl fmt::Debug for DirectActorRegistry {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DirectActorRegistry").finish()
    }
}

impl DirectActorRegistry {
    pub(crate) fn new() -> Self {
        Self {
            next_gen: AtomicU64::new(1),
            entries: RwLock::new(BTreeMap::new()),
        }
    }

    pub(crate) fn expose<M, C>(
        self: &Arc<Self>,
        actor: &ActorRef<M>,
        codec: C,
    ) -> Result<ActorId, ClusterError>
    where
        M: Send + 'static,
        C: RemoteCodec<M>,
    {
        if actor.is_closed() {
            return Err(ClusterError::Closed);
        }
        let id = actor.id();
        let generation = self.next_gen.fetch_add(1, Ordering::Relaxed).max(1);
        let endpoint: Arc<dyn DirectActorEndpoint> = Arc::new(TypedDirectEndpoint {
            actor: actor.clone(),
            codec,
        });

        let old_watch = {
            let mut guard = self.entries.write().unwrap_or_else(|e| e.into_inner());
            let prev = guard.insert(
                id,
                ExposedActorEntry {
                    generation,
                    endpoint: Arc::clone(&endpoint),
                    watcher_id: None,
                },
            );
            prev.and_then(|e| e.watcher_id.map(|w| (e.endpoint, w)))
        };
        if let Some((old_ep, old_wid)) = old_watch {
            let _ = old_ep.unwatch(old_wid);
        }

        let weak = Arc::downgrade(self);
        let wid = endpoint.watch_with(Box::new(move |_down: DownEvent| {
            if let Some(reg) = weak.upgrade() {
                let mut guard = reg.entries.write().unwrap_or_else(|e| e.into_inner());
                if guard.get(&id).is_some_and(|e| e.generation == generation) {
                    guard.remove(&id);
                }
            }
        }));

        let stale_wid = {
            let mut guard = self.entries.write().unwrap_or_else(|e| e.into_inner());
            if let Some(entry) = guard.get_mut(&id)
                && entry.generation == generation
            {
                entry.watcher_id = Some(wid);
                None
            } else {
                Some(wid)
            }
        };
        if let Some(stale) = stale_wid {
            let _ = endpoint.unwatch(stale);
        }

        Ok(id)
    }

    pub(crate) fn unexpose(&self, id: ActorId) -> bool {
        let removed = {
            let mut guard = self.entries.write().unwrap_or_else(|e| e.into_inner());
            guard.remove(&id)
        };
        if let Some(entry) = removed {
            if let Some(wid) = entry.watcher_id {
                let _ = entry.endpoint.unwatch(wid);
            }
            true
        } else {
            false
        }
    }

    pub(crate) fn get(&self, id: ActorId) -> Option<Arc<dyn DirectActorEndpoint>> {
        self.entries
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .get(&id)
            .map(|e| Arc::clone(&e.endpoint))
    }

    pub(crate) fn clear(&self) {
        let drained = {
            let mut guard = self.entries.write().unwrap_or_else(|e| e.into_inner());
            core::mem::take(&mut *guard)
        };
        for entry in drained.into_values() {
            if let Some(wid) = entry.watcher_id {
                let _ = entry.endpoint.unwatch(wid);
            }
        }
    }
}

struct DirectDeliveryAckGuard<'a> {
    correlations: &'a NodeCorrelationRegistry,
    delivery_id: Option<CorrelationId>,
}

impl Drop for DirectDeliveryAckGuard<'_> {
    fn drop(&mut self) {
        if let Some(id) = self.delivery_id.take() {
            self.correlations.remove_delivery_ack(id);
        }
    }
}

struct DirectReplyGuard<'a> {
    correlations: &'a NodeCorrelationRegistry,
    ids: Vec<CorrelationId>,
    sent_session: Option<ActiveSession>,
    enable_crc32c: bool,
    frames_sent: &'a AtomicU64,
}

impl Drop for DirectReplyGuard<'_> {
    fn drop(&mut self) {
        if !self.ids.is_empty() {
            self.correlations.remove_replies(&self.ids);
            if let Some(ref session) = self.sent_session {
                for &corr_id in &self.ids {
                    push_control_frame(
                        &session.lane,
                        &WireFrame::CancelReply { corr_id },
                        self.enable_crc32c,
                        session.max_frame_bytes,
                        self.frames_sent,
                    );
                }
            }
        }
    }
}

struct LocalLoopbackDecodeContext {
    sender: Arc<dyn actor_core::RawReplySender>,
}

impl RemoteDecodeContext for LocalLoopbackDecodeContext {
    fn reply_sender(&self) -> Arc<dyn actor_core::RawReplySender> {
        Arc::clone(&self.sender)
    }
}

/// Remote [`ActorRef<M>`] backend dispatching directly to an exposed [`ActorId`] via
/// `WireFrame::ActorTell` and `WireFrame::WatchActor`/`UnwatchActor`.
pub(crate) struct DirectRemoteActorTarget<M, C> {
    pub(crate) actor_id: ActorId,
    pub(crate) codec: C,
    pub(crate) ctx: Arc<NodeTransportContext>,
    pub(crate) _marker: core::marker::PhantomData<fn(M)>,
}

impl<M, C> RemoteActorTarget<M> for DirectRemoteActorTarget<M, C>
where
    M: Send + 'static,
    C: RemoteCodec<M>,
{
    fn is_closed(&self) -> bool {
        if self.ctx.shutdown.is_triggered() {
            return true;
        }
        if self.actor_id.node() == self.ctx.config.node_id {
            return self
                .ctx
                .direct_actors
                .get(self.actor_id)
                .is_none_or(|ep| ep.is_closed());
        }
        false
    }

    fn tell(&self, msg: M) -> Pin<Box<dyn Future<Output = Result<(), SendError<M>>> + Send + '_>> {
        Box::pin(async move {
            if self.ctx.shutdown.is_triggered() {
                return Err(SendError::Closed(msg));
            }
            let target_node = self.actor_id.node();

            if target_node == self.ctx.config.node_id {
                let Some(endpoint) = self.ctx.direct_actors.get(self.actor_id) else {
                    return Err(SendError::Closed(msg));
                };
                let mut payload = Vec::new();
                let mut encode_ctx = TrackedEncodeContext {
                    registry: &self.ctx.correlations,
                    peer: self.ctx.config.node_id,
                    conn_gen: 0,
                    registered: Vec::new(),
                    swept_cancelled: Vec::new(),
                };
                if self
                    .codec
                    .encode(msg, &mut encode_ctx, &mut payload)
                    .is_err()
                {
                    self.ctx.correlations.remove_replies(&encode_ctx.registered);
                    return Err(SendError::Unavailable);
                }
                let mut reply_guard = DirectReplyGuard {
                    correlations: &self.ctx.correlations,
                    ids: encode_ctx.registered,
                    sent_session: None,
                    enable_crc32c: self.ctx.config.enable_crc32c,
                    frames_sent: &self.ctx.stats.frames_sent,
                };
                let loopback: Arc<dyn RemoteDecodeContext + Send + Sync> =
                    Arc::new(LocalLoopbackDecodeContext {
                        sender: Arc::new(LocalLoopbackReplySender::new(
                            self.ctx.config.node_id,
                            Arc::clone(&self.ctx.correlations),
                        )),
                    });
                let outcome = endpoint
                    .deliver_raw(TellMode::Tell, payload, loopback)
                    .await;
                return match outcome {
                    DeliveryOutcome::Accepted => {
                        reply_guard.ids.clear();
                        Ok(())
                    }
                    _ => Err(SendError::Unavailable),
                };
            }

            let link = self.ctx.peer_links.get_or_spawn(
                target_node,
                self.actor_id.shard().as_usize(),
                &self.ctx,
            );
            let session = match link.acquire_credit().await {
                Ok(s) => s,
                Err(CreditError::Closed) => return Err(SendError::Closed(msg)),
                Err(CreditError::Exhausted) => return Err(SendError::Unavailable),
            };

            let mut payload = Vec::new();
            let mut encode_ctx = TrackedEncodeContext {
                registry: &self.ctx.correlations,
                peer: target_node,
                conn_gen: session.conn_gen,
                registered: Vec::new(),
                swept_cancelled: Vec::new(),
            };
            if self
                .codec
                .encode(msg, &mut encode_ctx, &mut payload)
                .is_err()
            {
                self.ctx.correlations.remove_replies(&encode_ctx.registered);
                link.refund_credit(session.conn_gen);
                return Err(SendError::Unavailable);
            }
            for corr_id in encode_ctx.swept_cancelled {
                push_control_frame(
                    &session.lane,
                    &WireFrame::CancelReply { corr_id },
                    self.ctx.config.enable_crc32c,
                    session.max_frame_bytes,
                    &self.ctx.stats.frames_sent,
                );
            }

            let mut reply_guard = DirectReplyGuard {
                correlations: &self.ctx.correlations,
                ids: encode_ctx.registered,
                sent_session: None,
                enable_crc32c: self.ctx.config.enable_crc32c,
                frames_sent: &self.ctx.stats.frames_sent,
            };
            let (delivery_id, delivery_rx) = self
                .ctx
                .correlations
                .register_delivery_ack(target_node, session.conn_gen);
            let mut ack_guard = DirectDeliveryAckGuard {
                correlations: &self.ctx.correlations,
                delivery_id: Some(delivery_id),
            };

            let frame = WireFrame::ActorTell {
                delivery_id,
                mode: TellMode::Tell,
                target: self.actor_id,
                region_id: RegionId(0),
                payload,
            };
            let mut encoded = Vec::with_capacity(76);
            if encode_frame_with_trace(
                &frame,
                current_trace_context(),
                self.ctx.config.enable_crc32c,
                session.max_frame_bytes,
                &mut encoded,
            )
            .is_err()
            {
                link.refund_credit(session.conn_gen);
                return Err(SendError::Unavailable);
            }

            if session.lane.push_data(encoded).is_err() {
                link.refund_credit(session.conn_gen);
                return Err(SendError::Unavailable);
            }
            reply_guard.sent_session = Some(session);
            self.ctx.stats.frames_sent.fetch_add(1, Ordering::Relaxed);

            let ack_res = delivery_rx.await;
            ack_guard.delivery_id = None;
            match ack_res {
                Ok(DeliveryOutcome::Accepted) => {
                    reply_guard.ids.clear();
                    reply_guard.sent_session = None;
                    Ok(())
                }
                _ => Err(SendError::Unavailable),
            }
        })
    }

    fn tell_traced(
        &self,
        msg: M,
        trace: Option<actor_core::TraceContext>,
    ) -> Pin<Box<dyn Future<Output = Result<(), SendError<M>>> + Send + '_>> {
        Box::pin(async move { actor_core::with_trace_context(trace, self.tell(msg)).await })
    }

    fn try_tell(&self, msg: M) -> Result<(), TrySendError<M>> {
        if self.ctx.shutdown.is_triggered() {
            return Err(TrySendError::Closed(msg));
        }
        let target_node = self.actor_id.node();
        if target_node == self.ctx.config.node_id {
            return Err(TrySendError::Unavailable);
        }
        let link = self.ctx.peer_links.get_or_spawn(
            target_node,
            self.actor_id.shard().as_usize(),
            &self.ctx,
        );
        let session = match link.try_acquire_credit() {
            Ok(s) => s,
            Err(CreditError::Exhausted) => return Err(TrySendError::Full(msg)),
            Err(CreditError::Closed) => return Err(TrySendError::Closed(msg)),
        };

        let mut payload = Vec::new();
        let mut encode_ctx = TrackedEncodeContext {
            registry: &self.ctx.correlations,
            peer: target_node,
            conn_gen: session.conn_gen,
            registered: Vec::new(),
            swept_cancelled: Vec::new(),
        };
        if self
            .codec
            .encode(msg, &mut encode_ctx, &mut payload)
            .is_err()
        {
            self.ctx.correlations.remove_replies(&encode_ctx.registered);
            link.refund_credit(session.conn_gen);
            return Err(TrySendError::Unavailable);
        }
        for corr_id in encode_ctx.swept_cancelled {
            push_control_frame(
                &session.lane,
                &WireFrame::CancelReply { corr_id },
                self.ctx.config.enable_crc32c,
                session.max_frame_bytes,
                &self.ctx.stats.frames_sent,
            );
        }
        let delivery_id = if encode_ctx.registered.is_empty() {
            CorrelationId::NONE
        } else {
            self.ctx.correlations.register_fire_and_forget_ack(
                target_node,
                session.conn_gen,
                encode_ctx.registered.clone(),
            )
        };
        let frame = WireFrame::ActorTell {
            delivery_id,
            mode: TellMode::TryTell,
            target: self.actor_id,
            region_id: RegionId(0),
            payload,
        };
        let mut encoded = Vec::with_capacity(76);
        if encode_frame_with_trace(
            &frame,
            current_trace_context(),
            self.ctx.config.enable_crc32c,
            session.max_frame_bytes,
            &mut encoded,
        )
        .is_err()
            || session.lane.push_data(encoded).is_err()
        {
            if !delivery_id.is_none() {
                self.ctx.correlations.remove_delivery_ack(delivery_id);
            }
            self.ctx.correlations.remove_replies(&encode_ctx.registered);
            link.refund_credit(session.conn_gen);
            return Err(TrySendError::Unavailable);
        }
        self.ctx.stats.frames_sent.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }

    fn passivate(&self) -> Result<(), SendError<()>> {
        Err(SendError::Unavailable)
    }

    fn watch_with(&self, callback: SharedWatchCallback) -> WatcherId {
        if self.actor_id.node() == self.ctx.config.node_id {
            if let Some(ep) = self.ctx.direct_actors.get(self.actor_id) {
                return ep.watch_with(callback);
            }
            let wid = self.ctx.watches.alloc_watcher_id();
            callback(DownEvent {
                actor_id: self.actor_id,
                incarnation: Incarnation(0),
                reason: ExitReason::Normal,
            });
            return wid;
        }

        let target_node = self.actor_id.node();
        let quarantined_epoch = {
            let guard = self
                .ctx
                .membership
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            match guard.member(target_node) {
                Some(m) if m.status == actor_core::MemberStatus::Quarantined => Some(m.node_epoch),
                Some(_) => None,
                None => guard.quarantined_epoch(target_node),
            }
        };
        if let Some(q_epoch) = quarantined_epoch {
            let wid = self.ctx.watches.alloc_watcher_id();
            callback(DownEvent {
                actor_id: self.actor_id,
                incarnation: Incarnation(0),
                reason: ExitReason::NodeDown {
                    node: target_node,
                    node_epoch: q_epoch.as_u64(),
                },
            });
            return wid;
        }

        match self
            .ctx
            .watches
            .register_direct_actor(target_node, self.actor_id, callback)
        {
            Ok((wid, watch_id)) => {
                let post_q = {
                    let guard = self
                        .ctx
                        .membership
                        .lock()
                        .unwrap_or_else(|e| e.into_inner());
                    match guard.member(target_node) {
                        Some(m) if m.status == actor_core::MemberStatus::Quarantined => {
                            Some(m.node_epoch)
                        }
                        Some(_) => None,
                        None => guard.quarantined_epoch(target_node),
                    }
                };
                if let Some(q_epoch) = post_q {
                    self.ctx.watches.fail_node(target_node, q_epoch);
                    return wid;
                }
                let frame = WireFrame::WatchActor {
                    watch_id,
                    target: self.actor_id,
                };
                self.ctx.send_control_to_peer(
                    target_node,
                    self.actor_id.shard().as_usize(),
                    &frame,
                );
                wid
            }
            Err((wid, cb)) => {
                cb(DownEvent {
                    actor_id: self.actor_id,
                    incarnation: Incarnation(0),
                    reason: ExitReason::Normal,
                });
                wid
            }
        }
    }

    fn unwatch(&self, id: WatcherId) -> bool {
        if self.actor_id.node() == self.ctx.config.node_id {
            return self
                .ctx
                .direct_actors
                .get(self.actor_id)
                .is_some_and(|ep| ep.unwatch(id));
        }
        let Some((target_node, kind)) = self.ctx.watches.remove(id) else {
            return false;
        };
        if let OutboundWatchKind::DirectActor { target } = kind {
            let frame = WireFrame::UnwatchActor {
                watch_id: CorrelationId(id.0),
                target,
            };
            self.ctx
                .send_control_to_peer(target_node, target.shard().as_usize(), &frame);
        }
        true
    }
}

type ExitDeliverFn = Box<dyn Fn(ActorId, ExitReason) + Send + Sync>;
type UnwatchLocalFn = Box<dyn FnOnce() + Send>;

struct RemoteLinkEntry {
    origin_node: NodeId,
    link_id: CorrelationId,
    local_actor: ActorId,
    remote_actor: ActorId,
    deliver_exit: ExitDeliverFn,
    unwatch_local: Option<UnwatchLocalFn>,
}

/// Bounded node-wide registry for bidirectional Erlang/OTP remote links across nodes.
pub(crate) struct RemoteLinkRegistry {
    next_id: AtomicU64,
    entries: Mutex<BTreeMap<(NodeId, CorrelationId), RemoteLinkEntry>>,
}

impl fmt::Debug for RemoteLinkRegistry {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RemoteLinkRegistry").finish()
    }
}

impl RemoteLinkRegistry {
    pub(crate) fn new() -> Self {
        Self {
            next_id: AtomicU64::new(1),
            entries: Mutex::new(BTreeMap::new()),
        }
    }

    pub(crate) fn initiate_link<M: Send + 'static>(
        &self,
        local: &ActorRef<M>,
        remote_actor: ActorId,
        ctx: &Arc<NodeTransportContext>,
    ) -> Result<RemoteLinkHandle, ClusterError> {
        if local.is_closed() {
            return Err(ClusterError::Closed);
        }
        let local_id = local.id();
        let origin_node = ctx.config.node_id;
        let remote_node = remote_actor.node();
        if remote_node == origin_node {
            return Err(ClusterError::InvalidConfig(String::from(
                "link_remote targets a remote node; use ctx.link for local actors",
            )));
        }

        let quarantined_epoch = {
            let guard = ctx.membership.lock().unwrap_or_else(|e| e.into_inner());
            match guard.member(remote_node) {
                Some(m) if m.status == actor_core::MemberStatus::Quarantined => Some(m.node_epoch),
                Some(_) => None,
                None => guard.quarantined_epoch(remote_node),
            }
        };
        if let Some(q_epoch) = quarantined_epoch {
            let _ = local.send_system(SystemSignal::Exit(DownEvent {
                actor_id: remote_actor,
                incarnation: Incarnation(0),
                reason: ExitReason::NodeDown {
                    node: remote_node,
                    node_epoch: q_epoch.as_u64(),
                },
            }));
            return Ok(RemoteLinkHandle {
                link_id: CorrelationId(0),
                local_actor: local_id,
                remote_actor,
            });
        }

        let link_id = CorrelationId(self.next_id.fetch_add(1, Ordering::Relaxed).max(1));
        let key = (origin_node, link_id);
        let local_for_exit = local.clone();
        let deliver_exit: ExitDeliverFn = Box::new(move |source, reason| {
            let _ = local_for_exit.send_system(SystemSignal::Exit(DownEvent {
                actor_id: source,
                incarnation: Incarnation(0),
                reason,
            }));
        });

        {
            let mut guard = self.entries.lock().unwrap_or_else(|e| e.into_inner());
            if guard.len() >= MAX_REMOTE_LINKS {
                return Err(ClusterError::InvalidConfig(String::from(
                    "max remote links exceeded",
                )));
            }
            guard.insert(
                key,
                RemoteLinkEntry {
                    origin_node,
                    link_id,
                    local_actor: local_id,
                    remote_actor,
                    deliver_exit,
                    unwatch_local: None,
                },
            );
        }

        let ctx_cb = Arc::downgrade(ctx);
        let wid = local.watch_with(Box::new(move |down: DownEvent| {
            if let Some(ctx_live) = ctx_cb.upgrade() {
                let removed = ctx_live
                    .remote_links
                    .entries
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .remove(&key);
                if let Some(entry) = removed {
                    let frame = WireFrame::RemoteExit {
                        link_id: entry.link_id,
                        source: entry.local_actor,
                        target: entry.remote_actor,
                        reason: down.reason,
                    };
                    ctx_live.send_control_to_peer(
                        entry.remote_actor.node(),
                        entry.remote_actor.shard().as_usize(),
                        &frame,
                    );
                }
            }
        }));

        let local_for_unwatch = local.clone();
        let unwatch_fn: UnwatchLocalFn = Box::new(move || {
            let _ = local_for_unwatch.unwatch(wid);
        });
        let stale = {
            let mut guard = self.entries.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(entry) = guard.get_mut(&key) {
                entry.unwatch_local = Some(unwatch_fn);
                None
            } else {
                Some(unwatch_fn)
            }
        };
        if let Some(unwatch) = stale {
            unwatch();
        } else {
            let post_q = {
                let guard = ctx.membership.lock().unwrap_or_else(|e| e.into_inner());
                match guard.member(remote_node) {
                    Some(m) if m.status == actor_core::MemberStatus::Quarantined => {
                        Some(m.node_epoch)
                    }
                    Some(_) => None,
                    None => guard.quarantined_epoch(remote_node),
                }
            };
            if let Some(q_epoch) = post_q {
                self.fail_node(remote_node, q_epoch);
            } else {
                let frame = WireFrame::LinkActor {
                    link_id,
                    initiator: local_id,
                    target: remote_actor,
                };
                ctx.send_control_to_peer(remote_node, remote_actor.shard().as_usize(), &frame);
            }
        }

        Ok(RemoteLinkHandle {
            link_id,
            local_actor: local_id,
            remote_actor,
        })
    }

    pub(crate) fn on_inbound_link(
        &self,
        link_id: CorrelationId,
        initiator: ActorId,
        target: ActorId,
        ctx: &Arc<NodeTransportContext>,
    ) {
        if target.node() != ctx.config.node_id {
            return;
        }
        let Some(endpoint) = ctx.direct_actors.get(target) else {
            let frame = WireFrame::RemoteExit {
                link_id,
                source: target,
                target: initiator,
                reason: ExitReason::Killed,
            };
            ctx.send_control_to_peer(initiator.node(), initiator.shard().as_usize(), &frame);
            return;
        };
        if endpoint.is_closed() {
            let frame = WireFrame::RemoteExit {
                link_id,
                source: target,
                target: initiator,
                reason: ExitReason::Killed,
            };
            ctx.send_control_to_peer(initiator.node(), initiator.shard().as_usize(), &frame);
            return;
        }

        let key = (initiator.node(), link_id);
        let ep_exit = Arc::clone(&endpoint);
        let deliver_exit: ExitDeliverFn = Box::new(move |source, reason| {
            ep_exit.send_exit(source, reason);
        });

        let already_exists = {
            let mut guard = self.entries.lock().unwrap_or_else(|e| e.into_inner());
            if guard.contains_key(&key) {
                true
            } else if guard.len() >= MAX_REMOTE_LINKS {
                return;
            } else {
                guard.insert(
                    key,
                    RemoteLinkEntry {
                        origin_node: initiator.node(),
                        link_id,
                        local_actor: target,
                        remote_actor: initiator,
                        deliver_exit,
                        unwatch_local: None,
                    },
                );
                false
            }
        };
        if already_exists {
            return;
        }

        let ctx_cb = Arc::downgrade(ctx);
        let wid = endpoint.watch_with(Box::new(move |down: DownEvent| {
            if let Some(ctx_live) = ctx_cb.upgrade() {
                let removed = ctx_live
                    .remote_links
                    .entries
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .remove(&key);
                if let Some(entry) = removed {
                    let frame = WireFrame::RemoteExit {
                        link_id: entry.link_id,
                        source: entry.local_actor,
                        target: entry.remote_actor,
                        reason: down.reason,
                    };
                    ctx_live.send_control_to_peer(
                        entry.remote_actor.node(),
                        entry.remote_actor.shard().as_usize(),
                        &frame,
                    );
                }
            }
        }));

        let ep_unwatch = Arc::clone(&endpoint);
        let unwatch_fn: UnwatchLocalFn = Box::new(move || {
            let _ = ep_unwatch.unwatch(wid);
        });
        let stale = {
            let mut guard = self.entries.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(entry) = guard.get_mut(&key) {
                entry.unwatch_local = Some(unwatch_fn);
                None
            } else {
                Some(unwatch_fn)
            }
        };
        if let Some(unwatch) = stale {
            unwatch();
        }
    }

    pub(crate) fn unlink(&self, handle: RemoteLinkHandle, ctx: &Arc<NodeTransportContext>) -> bool {
        let key = (ctx.config.node_id, handle.link_id);
        let removed = {
            let mut guard = self.entries.lock().unwrap_or_else(|e| e.into_inner());
            guard.remove(&key)
        };
        if let Some(mut entry) = removed {
            if let Some(unwatch) = entry.unwatch_local.take() {
                unwatch();
            }
            let frame = WireFrame::UnlinkActor {
                link_id: handle.link_id,
                initiator: handle.local_actor,
                target: handle.remote_actor,
            };
            ctx.send_control_to_peer(
                handle.remote_actor.node(),
                handle.remote_actor.shard().as_usize(),
                &frame,
            );
            true
        } else {
            false
        }
    }

    pub(crate) fn on_inbound_unlink(&self, link_id: CorrelationId, initiator: ActorId) {
        let key = (initiator.node(), link_id);
        let removed = {
            let mut guard = self.entries.lock().unwrap_or_else(|e| e.into_inner());
            guard.remove(&key)
        };
        if let Some(mut entry) = removed
            && let Some(unwatch) = entry.unwatch_local.take()
        {
            unwatch();
        }
    }

    pub(crate) fn on_inbound_exit(
        &self,
        local_node: NodeId,
        link_id: CorrelationId,
        source: ActorId,
        reason: ExitReason,
    ) {
        let removed = {
            let mut guard = self.entries.lock().unwrap_or_else(|e| e.into_inner());
            guard
                .remove(&(local_node, link_id))
                .or_else(|| guard.remove(&(source.node(), link_id)))
        };
        if let Some(mut entry) = removed {
            if let Some(unwatch) = entry.unwatch_local.take() {
                unwatch();
            }
            (entry.deliver_exit)(source, reason);
        }
    }

    pub(crate) fn fail_node(&self, peer: NodeId, node_epoch: NodeEpoch) {
        let matched: Vec<RemoteLinkEntry> = {
            let mut guard = self.entries.lock().unwrap_or_else(|e| e.into_inner());
            let keys: Vec<(NodeId, CorrelationId)> = guard
                .iter()
                .filter_map(|(&k, e)| {
                    if e.remote_actor.node() == peer {
                        Some(k)
                    } else {
                        None
                    }
                })
                .collect();
            let mut out = Vec::with_capacity(keys.len());
            for k in keys {
                if let Some(e) = guard.remove(&k) {
                    out.push(e);
                }
            }
            out
        };
        for mut entry in matched {
            if let Some(unwatch) = entry.unwatch_local.take() {
                unwatch();
            }
            (entry.deliver_exit)(
                entry.remote_actor,
                ExitReason::NodeDown {
                    node: peer,
                    node_epoch: node_epoch.as_u64(),
                },
            );
        }
    }

    pub(crate) fn links_for_peer_shard(
        &self,
        local_node: NodeId,
        peer: NodeId,
        source_shard: ShardId,
        num_shards: usize,
    ) -> Vec<WireFrame> {
        let guard = self.entries.lock().unwrap_or_else(|e| e.into_inner());
        let shards = num_shards.max(1);
        guard
            .values()
            .filter(|e| {
                e.origin_node == local_node
                    && e.remote_actor.node() == peer
                    && (e.remote_actor.shard().as_usize() % shards) == source_shard.as_usize()
            })
            .map(|e| WireFrame::LinkActor {
                link_id: e.link_id,
                initiator: e.local_actor,
                target: e.remote_actor,
            })
            .collect()
    }

    pub(crate) fn clear(&self) {
        let drained = {
            let mut guard = self.entries.lock().unwrap_or_else(|e| e.into_inner());
            core::mem::take(&mut *guard)
        };
        for mut entry in drained.into_values() {
            if let Some(unwatch) = entry.unwatch_local.take() {
                unwatch();
            }
        }
    }
}

struct LocalServiceEntry {
    typed_ref: Arc<dyn Any + Send + Sync>,
    unwatch_fn: Option<UnwatchLocalFn>,
}

struct RemoteNodeServices {
    node_epoch: NodeEpoch,
    revision: u64,
    entries: Vec<(String, ActorId)>,
}

struct ClusterServiceDirectoryInner {
    local_revision: u64,
    local_entries: BTreeMap<(String, ActorId), LocalServiceEntry>,
    remote_entries: BTreeMap<NodeId, RemoteNodeServices>,
}

/// Decentralized cluster-wide service registry synchronized via [`WireFrame::ServiceSync`]
/// and integrated with monotonic quarantine (`H2-4`).
pub(crate) struct ClusterServiceDirectory {
    inner: Mutex<ClusterServiceDirectoryInner>,
}

impl fmt::Debug for ClusterServiceDirectory {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ClusterServiceDirectory").finish()
    }
}

impl ClusterServiceDirectory {
    pub(crate) fn new() -> Self {
        Self {
            inner: Mutex::new(ClusterServiceDirectoryInner {
                local_revision: 0,
                local_entries: BTreeMap::new(),
                remote_entries: BTreeMap::new(),
            }),
        }
    }

    pub(crate) fn register_local<M, C>(
        &self,
        key: &ServiceKey<M>,
        actor: &ActorRef<M>,
        codec: C,
        ctx: &Arc<NodeTransportContext>,
    ) -> Result<(), ClusterError>
    where
        M: Send + 'static,
        C: RemoteCodec<M>,
    {
        if key.name().is_empty() || key.name().len() > MAX_SERVICE_KEY_BYTES {
            return Err(ClusterError::InvalidConfig(format!(
                "invalid cluster service key length: {}",
                key.name().len()
            )));
        }
        ctx.direct_actors.expose(actor, codec)?;

        let svc_name = String::from(key.name());
        let actor_id = actor.id();
        let map_key = (svc_name.clone(), actor_id);

        let (old_unwatch, sync_frame) = {
            let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            if !guard.local_entries.contains_key(&map_key)
                && guard.local_entries.len() >= MAX_SERVICE_SYNC_ENTRIES
            {
                return Err(ClusterError::InvalidConfig(format!(
                    "max local cluster services ({MAX_SERVICE_SYNC_ENTRIES}) exceeded"
                )));
            }
            let prev = guard.local_entries.insert(
                map_key.clone(),
                LocalServiceEntry {
                    typed_ref: Arc::new(actor.clone()),
                    unwatch_fn: None,
                },
            );
            guard.local_revision = guard.local_revision.saturating_add(1);
            let frame = Self::build_sync_locked(&guard, ctx.config.node_id, ctx.config.node_epoch);
            (prev.and_then(|e| e.unwatch_fn), frame)
        };
        if let Some(old_u) = old_unwatch {
            old_u();
        }

        let ctx_cb = Arc::downgrade(ctx);
        let key_cb = map_key.clone();
        let wid = actor.watch_with(Box::new(move |_down: DownEvent| {
            if let Some(ctx_live) = ctx_cb.upgrade() {
                let sync_after = {
                    let mut guard = ctx_live
                        .services
                        .inner
                        .lock()
                        .unwrap_or_else(|e| e.into_inner());
                    if guard.local_entries.remove(&key_cb).is_some() {
                        guard.local_revision = guard.local_revision.saturating_add(1);
                        Some(Self::build_sync_locked(
                            &guard,
                            ctx_live.config.node_id,
                            ctx_live.config.node_epoch,
                        ))
                    } else {
                        None
                    }
                };
                if let Some(frame) = sync_after {
                    ctx_live.broadcast_control_to_peers(&frame);
                }
            }
        }));

        let actor_unwatch = actor.clone();
        let unwatch_fn: UnwatchLocalFn = Box::new(move || {
            let _ = actor_unwatch.unwatch(wid);
        });
        let stale = {
            let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(entry) = guard.local_entries.get_mut(&map_key) {
                entry.unwatch_fn = Some(unwatch_fn);
                None
            } else {
                Some(unwatch_fn)
            }
        };
        if let Some(u) = stale {
            u();
        }

        ctx.broadcast_control_to_peers(&sync_frame);
        Ok(())
    }

    pub(crate) fn deregister_local<M>(
        &self,
        key: &ServiceKey<M>,
        actor_id: ActorId,
        ctx: &Arc<NodeTransportContext>,
    ) -> bool {
        let map_key = (String::from(key.name()), actor_id);
        let removed = {
            let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(entry) = guard.local_entries.remove(&map_key) {
                guard.local_revision = guard.local_revision.saturating_add(1);
                let frame =
                    Self::build_sync_locked(&guard, ctx.config.node_id, ctx.config.node_epoch);
                Some((entry.unwatch_fn, frame))
            } else {
                None
            }
        };
        if let Some((unwatch, frame)) = removed {
            if let Some(u) = unwatch {
                u();
            }
            ctx.broadcast_control_to_peers(&frame);
            true
        } else {
            false
        }
    }

    fn build_sync_locked(
        guard: &ClusterServiceDirectoryInner,
        node_id: NodeId,
        node_epoch: NodeEpoch,
    ) -> WireFrame {
        let entries = guard
            .local_entries
            .keys()
            .map(|(name, id)| (name.clone(), *id))
            .collect();
        WireFrame::ServiceSync {
            node_id,
            node_epoch,
            revision: guard.local_revision,
            entries,
        }
    }

    pub(crate) fn build_local_sync_frame(
        &self,
        node_id: NodeId,
        node_epoch: NodeEpoch,
    ) -> Option<WireFrame> {
        let guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        if guard.local_revision == 0 {
            return None;
        }
        Some(Self::build_sync_locked(&guard, node_id, node_epoch))
    }

    pub(crate) fn apply_remote_sync(
        &self,
        local_node: NodeId,
        node_id: NodeId,
        node_epoch: NodeEpoch,
        revision: u64,
        mut entries: Vec<(String, ActorId)>,
        ctx: &NodeTransportContext,
    ) {
        if node_id == local_node || ctx.is_quarantined(node_id, node_epoch) {
            return;
        }
        entries.retain(|(_, actor_id)| actor_id.node() == node_id);
        let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let accept = guard
            .remote_entries
            .get(&node_id)
            .is_none_or(|prev| (node_epoch, revision) > (prev.node_epoch, prev.revision));
        if accept {
            guard.remote_entries.insert(
                node_id,
                RemoteNodeServices {
                    node_epoch,
                    revision,
                    entries,
                },
            );
        }
    }

    pub(crate) fn purge_quarantined(&self, peer: NodeId, max_epoch: NodeEpoch) {
        let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        if guard
            .remote_entries
            .get(&peer)
            .is_some_and(|r| r.node_epoch <= max_epoch)
        {
            guard.remote_entries.remove(&peer);
        }
    }

    pub(crate) fn find<M, C>(
        &self,
        key: &ServiceKey<M>,
        codec: C,
        ctx: &Arc<NodeTransportContext>,
    ) -> Listing<ActorRef<M>>
    where
        M: Send + 'static,
        C: RemoteCodec<M> + Clone,
    {
        let name = key.name();
        let (local_refs, remote_ids): (Vec<ActorRef<M>>, Vec<ActorId>) = {
            let guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            let mut locals = Vec::new();
            for ((k, _), entry) in &guard.local_entries {
                if k == name
                    && let Some(actor_ref) = entry.typed_ref.downcast_ref::<ActorRef<M>>()
                {
                    locals.push(actor_ref.clone());
                }
            }
            let mut remotes = Vec::new();
            for remote_node in guard.remote_entries.values() {
                for (k, actor_id) in &remote_node.entries {
                    if k == name {
                        remotes.push(*actor_id);
                    }
                }
            }
            (locals, remotes)
        };

        let mut all = local_refs;
        for id in remote_ids {
            let target = Arc::new(DirectRemoteActorTarget {
                actor_id: id,
                codec: codec.clone(),
                ctx: Arc::clone(ctx),
                _marker: core::marker::PhantomData,
            });
            all.push(ActorRef::from_remote(id, target));
        }
        Listing::new(String::from(name), all)
    }

    pub(crate) fn clear(&self) {
        let drained = {
            let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            guard.remote_entries.clear();
            core::mem::take(&mut guard.local_entries)
        };
        for entry in drained.into_values() {
            if let Some(u) = entry.unwatch_fn {
                u();
            }
        }
    }
}

/// Dynamic cluster-wide [`GroupRouter`](crate::GroupRouter) routing messages across both
/// zero-serialization local actors and remote peer actors registered under a [`ServiceKey<M>`].
pub struct ClusterGroupRouter<M: 'static, C> {
    key: ServiceKey<M>,
    strategy: RoutingStrategy,
    codec: C,
    cursor: Arc<AtomicUsize>,
    ctx: Arc<NodeTransportContext>,
}

impl<M: 'static, C: Clone> Clone for ClusterGroupRouter<M, C> {
    fn clone(&self) -> Self {
        Self {
            key: self.key.clone(),
            strategy: self.strategy,
            codec: self.codec.clone(),
            cursor: Arc::clone(&self.cursor),
            ctx: Arc::clone(&self.ctx),
        }
    }
}

impl<M: 'static, C> fmt::Debug for ClusterGroupRouter<M, C> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ClusterGroupRouter")
            .field("key", &self.key.name())
            .field("strategy", &self.strategy)
            .finish()
    }
}

impl<M, C> ClusterGroupRouter<M, C>
where
    M: Send + 'static,
    C: RemoteCodec<M> + Clone,
{
    pub(crate) fn new(
        key: ServiceKey<M>,
        strategy: RoutingStrategy,
        codec: C,
        ctx: Arc<NodeTransportContext>,
    ) -> Self {
        Self {
            key,
            strategy,
            codec,
            cursor: Arc::new(AtomicUsize::new(0)),
            ctx,
        }
    }

    /// Returns a live [`Listing<ActorRef<M>>`] of all local and remote instances for this service.
    pub fn routees(&self) -> Listing<ActorRef<M>> {
        self.ctx
            .services
            .find(&self.key, self.codec.clone(), &self.ctx)
    }

    /// Routes `msg` asynchronously with end-to-end backpressure to the next live routee.
    pub async fn tell(&self, msg: M) -> Result<(), RouterError> {
        let routees = self.routees();
        let instances = routees.instances();
        if instances.is_empty() {
            return Err(RouterError::NoRoutees);
        }
        let idx = self.cursor.fetch_add(1, Ordering::Relaxed) % instances.len();
        instances[idx]
            .tell(msg)
            .await
            .map_err(|_| RouterError::Closed)
    }

    /// Non-blockingly routes `msg` to the next live routee.
    pub fn try_tell(&self, msg: M) -> Result<(), RouterError> {
        let routees = self.routees();
        let instances = routees.instances();
        if instances.is_empty() {
            return Err(RouterError::NoRoutees);
        }
        let idx = self.cursor.fetch_add(1, Ordering::Relaxed) % instances.len();
        instances[idx].try_tell(msg).map_err(|err| match err {
            TrySendError::Full(_) => RouterError::Full,
            TrySendError::Closed(_) | TrySendError::Unavailable => RouterError::Closed,
        })
    }

    /// Broadcasts `msg` (cloned) to every currently live routee across the cluster,
    /// returning the count delivered.
    pub async fn broadcast(&self, msg: M) -> Result<usize, RouterError>
    where
        M: Clone,
    {
        self.broadcast_with(|| msg.clone()).await
    }

    /// Broadcasts messages produced by `make_msg` to every currently live routee across
    /// the cluster, supporting protocol enums carrying non-`Clone` [`ReplyTo`] handles.
    pub async fn broadcast_with(
        &self,
        mut make_msg: impl FnMut() -> M,
    ) -> Result<usize, RouterError> {
        let routees = self.routees();
        let instances = routees.instances();
        if instances.is_empty() {
            return Err(RouterError::NoRoutees);
        }
        let mut delivered = 0usize;
        for target in instances {
            if target.tell(make_msg()).await.is_ok() {
                delivered += 1;
            }
        }
        if delivered > 0 {
            Ok(delivered)
        } else {
            Err(RouterError::Closed)
        }
    }

    /// Sends a typed request to one routee under [`RoutingStrategy::RoundRobin`] and awaits its reply.
    pub async fn ask<R: Send + 'static>(
        &self,
        make_msg: impl FnOnce(ReplyTo<R>) -> M,
    ) -> Result<R, RouterError> {
        if matches!(self.strategy, RoutingStrategy::Broadcast) {
            return Err(RouterError::Ask(AskError::Closed));
        }
        let routees = self.routees();
        let instances = routees.instances();
        if instances.is_empty() {
            return Err(RouterError::NoRoutees);
        }
        let idx = self.cursor.fetch_add(1, Ordering::Relaxed) % instances.len();
        instances[idx].ask(make_msg).await.map_err(RouterError::Ask)
    }

    /// Sends a typed request with a Glommio timer deadline under [`RoutingStrategy::RoundRobin`].
    pub async fn ask_timeout<R: Send + 'static>(
        &self,
        duration: Duration,
        make_msg: impl FnOnce(ReplyTo<R>) -> M,
    ) -> Result<R, RouterError> {
        if matches!(self.strategy, RoutingStrategy::Broadcast) {
            return Err(RouterError::Ask(AskError::Closed));
        }
        let routees = self.routees();
        let instances = routees.instances();
        if instances.is_empty() {
            return Err(RouterError::NoRoutees);
        }
        let idx = self.cursor.fetch_add(1, Ordering::Relaxed) % instances.len();
        instances[idx]
            .ask_timeout(duration, make_msg)
            .await
            .map_err(RouterError::Ask)
    }

    fn pick_consistent_hash<K: core::hash::Hash + ?Sized>(&self, key: &K) -> Option<ActorRef<M>> {
        let routees = self.routees();
        let mut instances = routees.into_instances();
        if instances.is_empty() {
            return None;
        }
        instances.sort_by_key(ActorRef::id);
        let ids: Vec<ActorId> = instances.iter().map(ActorRef::id).collect();
        let ring =
            actor_core::ConsistentHashRing::from_actor_ids(&ids, actor_core::DEFAULT_VIRTUAL_NODES);
        let idx = ring.pick_index(key)?;
        Some(instances.swap_remove(idx))
    }

    /// Deterministically routes `msg` to the cluster-wide routee owning `key` on the
    /// virtual-node consistent-hash ring (identical placement across all cluster nodes).
    pub async fn tell_keyed<K: core::hash::Hash + ?Sized>(
        &self,
        key: &K,
        msg: M,
    ) -> Result<(), RouterError> {
        let target = self
            .pick_consistent_hash(key)
            .ok_or(RouterError::NoRoutees)?;
        target.tell(msg).await.map_err(|_| RouterError::Closed)
    }

    /// Non-blockingly routes `msg` to the cluster-wide routee owning `key`.
    pub fn try_tell_keyed<K: core::hash::Hash + ?Sized>(
        &self,
        key: &K,
        msg: M,
    ) -> Result<(), RouterError> {
        let target = self
            .pick_consistent_hash(key)
            .ok_or(RouterError::NoRoutees)?;
        match target.try_tell(msg) {
            Ok(()) => Ok(()),
            Err(TrySendError::Full(_)) => Err(RouterError::Full),
            Err(TrySendError::Closed(_) | TrySendError::Unavailable) => Err(RouterError::Closed),
        }
    }

    /// Sends a typed request to the cluster-wide routee owning `key` and awaits its reply.
    pub async fn ask_keyed<K: core::hash::Hash + ?Sized, R: Send + 'static>(
        &self,
        key: &K,
        make_msg: impl FnOnce(ReplyTo<R>) -> M,
    ) -> Result<R, RouterError> {
        let target = self
            .pick_consistent_hash(key)
            .ok_or(RouterError::NoRoutees)?;
        target.ask(make_msg).await.map_err(RouterError::Ask)
    }

    /// Sends a typed request to the cluster-wide routee owning `key` with a Glommio deadline.
    pub async fn ask_keyed_timeout<K: core::hash::Hash + ?Sized, R: Send + 'static>(
        &self,
        key: &K,
        duration: Duration,
        make_msg: impl FnOnce(ReplyTo<R>) -> M,
    ) -> Result<R, RouterError> {
        let target = self
            .pick_consistent_hash(key)
            .ok_or(RouterError::NoRoutees)?;
        target
            .ask_timeout(duration, make_msg)
            .await
            .map_err(RouterError::Ask)
    }
}

struct ClusterTopicSub<E> {
    actor: ActorRef<E>,
    watcher_id: Option<WatcherId>,
}

type BytesDecoder<E> = Arc<dyn Fn(&[u8]) -> Result<E, CodecError> + Send + Sync>;

struct ClusterTopicBucket<E: Clone + Send + 'static> {
    decoder: BytesDecoder<E>,
    subscribers: BTreeMap<SubscriptionId, ClusterTopicSub<E>>,
}

trait AnyClusterTopic: Send {
    fn event_type_id(&self) -> TypeId;
    fn event_type_name(&self) -> &'static str;
    fn as_any(&self) -> &dyn Any;
    fn as_any_mut(&mut self) -> &mut dyn Any;
    fn remove_subscriber(&mut self, sub_id: SubscriptionId) -> Option<UnwatchLocalFn>;
    fn is_empty(&self) -> bool;
    fn deliver_remote_bytes(&self, payload: &[u8]) -> Vec<Box<dyn FnOnce() + Send>>;
}

impl<E: Clone + Send + 'static> AnyClusterTopic for ClusterTopicBucket<E> {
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

    fn remove_subscriber(&mut self, sub_id: SubscriptionId) -> Option<UnwatchLocalFn> {
        let sub = self.subscribers.remove(&sub_id)?;
        let wid = sub.watcher_id?;
        let actor = sub.actor;
        Some(Box::new(move || {
            let _ = actor.unwatch(wid);
        }))
    }

    fn is_empty(&self) -> bool {
        self.subscribers.is_empty()
    }

    fn deliver_remote_bytes(&self, payload: &[u8]) -> Vec<Box<dyn FnOnce() + Send>> {
        let Ok(event) = (self.decoder)(payload) else {
            return Vec::new();
        };
        let mut actions: Vec<Box<dyn FnOnce() + Send>> = Vec::with_capacity(self.subscribers.len());
        for sub in self.subscribers.values() {
            let actor = sub.actor.clone();
            let ev = event.clone();
            actions.push(Box::new(move || {
                let _ = actor.try_tell(ev);
            }));
        }
        actions
    }
}

struct ClusterTopicBusInner {
    next_sub_id: u64,
    topics: BTreeMap<String, Box<dyn AnyClusterTopic>>,
    sub_to_topic: BTreeMap<SubscriptionId, String>,
}

/// Cluster-wide strongly-typed topic publish/subscribe bus (`WireFrame::TopicPublish`)
/// with zero-serialization local fast path and automatic actor-exit unsubscription.
pub(crate) struct ClusterTopicBus {
    inner: Mutex<ClusterTopicBusInner>,
}

impl fmt::Debug for ClusterTopicBus {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ClusterTopicBus").finish()
    }
}

impl ClusterTopicBus {
    pub(crate) fn new() -> Self {
        Self {
            inner: Mutex::new(ClusterTopicBusInner {
                next_sub_id: 1,
                topics: BTreeMap::new(),
                sub_to_topic: BTreeMap::new(),
            }),
        }
    }

    pub(crate) fn subscribe<E, C>(
        self: &Arc<Self>,
        topic: &Topic<E>,
        actor: &ActorRef<E>,
        codec: C,
    ) -> Result<SubscriptionId, PubSubError>
    where
        E: Clone + Send + 'static,
        C: Codec<E> + Send + Sync + 'static,
    {
        if topic.name().is_empty() || topic.name().len() > MAX_TOPIC_NAME_BYTES {
            return Err(PubSubError::ActorClosed(actor.id()));
        }
        if actor.is_closed() {
            return Err(PubSubError::ActorClosed(actor.id()));
        }

        let decoder: BytesDecoder<E> = Arc::new(move |bytes: &[u8]| codec.decode(bytes));
        let sub_id = {
            let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(existing) = guard.topics.get(topic.name())
                && existing.event_type_id() != TypeId::of::<E>()
            {
                return Err(PubSubError::TypeMismatch {
                    topic: String::from(topic.name()),
                    expected: existing.event_type_name(),
                    actual: type_name::<E>(),
                });
            }
            let id = SubscriptionId(guard.next_sub_id);
            guard.next_sub_id = guard.next_sub_id.wrapping_add(1).max(1);
            let bucket = guard
                .topics
                .entry(String::from(topic.name()))
                .or_insert_with(|| {
                    Box::new(ClusterTopicBucket::<E> {
                        decoder,
                        subscribers: BTreeMap::new(),
                    })
                });
            let typed = bucket
                .as_any_mut()
                .downcast_mut::<ClusterTopicBucket<E>>()
                .expect("topic type checked above");
            typed.subscribers.insert(
                id,
                ClusterTopicSub {
                    actor: actor.clone(),
                    watcher_id: None,
                },
            );
            guard.sub_to_topic.insert(id, String::from(topic.name()));
            id
        };

        let weak: Weak<Self> = Arc::downgrade(self);
        let wid = actor.watch_with(Box::new(move |_down: DownEvent| {
            if let Some(bus) = weak.upgrade() {
                let mut guard = bus.inner.lock().unwrap_or_else(|e| e.into_inner());
                if let Some(topic_name) = guard.sub_to_topic.remove(&sub_id) {
                    if let Some(bucket) = guard.topics.get_mut(&topic_name) {
                        let _ = bucket.remove_subscriber(sub_id);
                    }
                    if guard.topics.get(&topic_name).is_some_and(|b| b.is_empty()) {
                        guard.topics.remove(&topic_name);
                    }
                }
            }
        }));

        let stale = {
            let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(bucket) = guard.topics.get_mut(topic.name())
                && let Some(typed) = bucket.as_any_mut().downcast_mut::<ClusterTopicBucket<E>>()
                && let Some(sub) = typed.subscribers.get_mut(&sub_id)
            {
                sub.watcher_id = Some(wid);
                None
            } else {
                Some(wid)
            }
        };
        if let Some(stale_wid) = stale {
            let _ = actor.unwatch(stale_wid);
        }

        Ok(sub_id)
    }

    pub(crate) fn unsubscribe(&self, sub_id: SubscriptionId) -> bool {
        let unwatch = {
            let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            let Some(topic_name) = guard.sub_to_topic.remove(&sub_id) else {
                return false;
            };
            let u = guard
                .topics
                .get_mut(&topic_name)
                .and_then(|b| b.remove_subscriber(sub_id));
            if guard.topics.get(&topic_name).is_some_and(|b| b.is_empty()) {
                guard.topics.remove(&topic_name);
            }
            u
        };
        if let Some(f) = unwatch {
            f();
        }
        true
    }

    pub(crate) fn publish<E, C>(
        &self,
        topic: &Topic<E>,
        event: E,
        codec: &C,
        ctx: &NodeTransportContext,
    ) -> Result<usize, ClusterError>
    where
        E: Clone + Send + 'static,
        C: Codec<E>,
    {
        if topic.name().is_empty() || topic.name().len() > MAX_TOPIC_NAME_BYTES {
            return Err(ClusterError::InvalidConfig(format!(
                "invalid cluster topic name length: {}",
                topic.name().len()
            )));
        }
        let local_targets: Vec<ActorRef<E>> = {
            let guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            match guard.topics.get(topic.name()) {
                None => Vec::new(),
                Some(bucket) => {
                    if bucket.event_type_id() != TypeId::of::<E>() {
                        return Err(ClusterError::InvalidConfig(format!(
                            "cluster topic `{}` type mismatch",
                            topic.name()
                        )));
                    }
                    let typed = bucket
                        .as_any()
                        .downcast_ref::<ClusterTopicBucket<E>>()
                        .expect("topic type checked above");
                    typed
                        .subscribers
                        .values()
                        .map(|s| s.actor.clone())
                        .collect()
                }
            }
        };

        let mut delivered = 0usize;
        for target in local_targets {
            if target.try_tell(event.clone()).is_ok() {
                delivered += 1;
            }
        }

        let mut payload = Vec::new();
        codec
            .encode(&event, &mut payload)
            .map_err(|err| ClusterError::InvalidConfig(format!("topic encode error: {err}")))?;
        let frame = WireFrame::TopicPublish {
            topic: String::from(topic.name()),
            payload,
        };
        let remote_peers = ctx.broadcast_control_to_peers(&frame);
        Ok(delivered + remote_peers)
    }

    pub(crate) fn deliver_remote(&self, topic: &str, payload: &[u8]) {
        let actions = {
            let guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            match guard.topics.get(topic) {
                Some(bucket) => bucket.deliver_remote_bytes(payload),
                None => return,
            }
        };
        for act in actions {
            act();
        }
    }

    pub(crate) fn clear(&self) {
        let mut unwatches = Vec::new();
        {
            let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            let sub_ids: Vec<(SubscriptionId, String)> = core::mem::take(&mut guard.sub_to_topic)
                .into_iter()
                .collect();
            for (sid, tname) in sub_ids {
                if let Some(bucket) = guard.topics.get_mut(&tname)
                    && let Some(u) = bucket.remove_subscriber(sid)
                {
                    unwatches.push(u);
                }
            }
            guard.topics.clear();
        }
        for u in unwatches {
            u();
        }
    }
}
