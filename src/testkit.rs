//! Cross-shard Akka TestKit-style [`TestProbe<M>`] backed by [`SharedMailboxRx<M>`]
//! and Tokio timers.

use core::{fmt, time::Duration};
use std::sync::atomic::{AtomicU64, Ordering};

use actor_core::{
    ActorId, ExitReason, Incarnation, LocalId, MailboxConfig, MailboxItem, MailboxMetrics,
    MailboxReceiver, NodeId, ProbeError, ShardId, SharedMailboxRx, shared_mailbox,
};

use crate::{
    actor_ref::{ActorRef, Recipient},
    runtime::tokio_timeout,
};

static NEXT_PROBE_ID: AtomicU64 = AtomicU64::new(1);

fn alloc_probe_actor_id() -> ActorId {
    let local = NEXT_PROBE_ID.fetch_add(1, Ordering::Relaxed);
    ActorId::new(NodeId(u32::MAX), ShardId(u16::MAX), LocalId(local))
}

/// Cross-shard test probe backed by a real [`ActorRef<M>`] (`SharedMailbox`).
///
/// Hand [`Self::actor_ref`] or [`Self::recipient`] to actors on any shard,
/// register it in a `Receptionist`, or subscribe it to an `EventBus`, then assert
/// protocol expectations with real Tokio deadlines.
pub struct TestProbe<M> {
    addr: ActorRef<M>,
    rx: SharedMailboxRx<M>,
}

impl<M> fmt::Debug for TestProbe<M> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TestProbe")
            .field("id", &self.addr.id())
            .finish()
    }
}

impl<M: Send + 'static> Default for TestProbe<M> {
    fn default() -> Self {
        Self::new()
    }
}

impl<M: Send + 'static> TestProbe<M> {
    /// Creates a new cross-shard test probe with a unique [`ActorId`] and default mailbox config.
    pub fn new() -> Self {
        Self::with_config(MailboxConfig::default())
    }

    /// Creates a new cross-shard test probe with explicit [`MailboxConfig`].
    pub fn with_config(config: MailboxConfig) -> Self {
        Self::with_id(alloc_probe_actor_id(), config)
    }

    /// Creates a new cross-shard test probe with explicit [`ActorId`] and [`MailboxConfig`].
    pub fn with_id(actor_id: ActorId, config: MailboxConfig) -> Self {
        let (tx, rx) = shared_mailbox(actor_id, config);
        Self {
            addr: ActorRef::new(tx),
            rx,
        }
    }

    /// Returns this probe's logical [`ActorId`].
    #[inline]
    pub const fn id(&self) -> ActorId {
        self.addr.id()
    }

    /// Returns a `Send + Sync + Clone` [`ActorRef<M>`] targeting this probe.
    #[inline]
    pub fn actor_ref(&self) -> ActorRef<M> {
        self.addr.clone()
    }

    /// Returns a `Send + Sync + Clone` [`Recipient<M>`] targeting this probe.
    #[inline]
    pub fn recipient(&self) -> Recipient<M> {
        Recipient::from(self.addr.clone())
    }

    /// Returns a point-in-time [`MailboxMetrics`] snapshot for this probe.
    #[inline]
    pub fn metrics(&self) -> MailboxMetrics {
        self.addr.metrics()
    }

    /// Closes this probe's mailbox, notifying any watchers with [`ExitReason::Normal`].
    pub fn close(&self) {
        self.rx.close(Incarnation::INITIAL, ExitReason::Normal);
    }

    /// Non-blockingly dequeues the next user message, skipping queued system signals.
    pub fn try_recv(&self) -> Option<M> {
        loop {
            match self.rx.try_recv()? {
                MailboxItem::System(_) => continue,
                MailboxItem::User(msg) => return Some(msg),
            }
        }
    }

    async fn recv_next_user(&self) -> Result<M, ProbeError> {
        loop {
            match self.rx.recv().await {
                Some(MailboxItem::System(_)) => continue,
                Some(MailboxItem::User(msg)) => return Ok(msg),
                None => return Err(ProbeError::Closed),
            }
        }
    }

    /// Awaits the next user message within `duration`.
    pub async fn expect_msg(&self, duration: Duration) -> Result<M, ProbeError> {
        match tokio_timeout(duration, self.recv_next_user()).await {
            Ok(res) => res,
            Err(dur) => Err(ProbeError::TimedOut(dur)),
        }
    }

    /// Asserts that no user message arrives during `duration`.
    pub async fn expect_no_msg(&self, duration: Duration) -> Result<(), ProbeError> {
        if self.try_recv().is_some() {
            return Err(ProbeError::UnexpectedMessage);
        }
        match tokio_timeout(duration, self.recv_next_user()).await {
            Ok(Ok(_)) => Err(ProbeError::UnexpectedMessage),
            Ok(Err(ProbeError::Closed)) => Err(ProbeError::Closed),
            Ok(Err(other)) => Err(other),
            Err(_) => Ok(()),
        }
    }

    /// Receives exactly `n` user messages within a whole-operation `total_timeout`.
    pub async fn receive_n(&self, n: usize, total_timeout: Duration) -> Result<Vec<M>, ProbeError> {
        let fut = async {
            let mut out = Vec::with_capacity(n);
            for _ in 0..n {
                out.push(self.recv_next_user().await?);
            }
            Ok(out)
        };
        match tokio_timeout(total_timeout, fut).await {
            Ok(res) => res,
            Err(dur) => Err(ProbeError::TimedOut(dur)),
        }
    }

    /// Drains user messages until `predicate` returns `Some(val)` within `total_timeout`.
    pub async fn fish_for_msg<T>(
        &self,
        total_timeout: Duration,
        mut predicate: impl FnMut(M) -> Option<T>,
    ) -> Result<T, ProbeError> {
        let fut = async {
            loop {
                let msg = self.recv_next_user().await?;
                if let Some(found) = predicate(msg) {
                    return Ok(found);
                }
            }
        };
        match tokio_timeout(total_timeout, fut).await {
            Ok(res) => res,
            Err(dur) => Err(ProbeError::TimedOut(dur)),
        }
    }
}
