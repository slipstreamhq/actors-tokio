//! Multi-shard read-mostly snapshots ([`PersistentTerm`] / [`LocalTermReader`]) and
//! cross-shard panic-safe supervision state handover ([`SharedHeirSlot`] / [`SharedHeirGuard`]).
//!
//! - [`PersistentTerm<T>`] mirrors immutable `Arc<T>` snapshots into every Tokio `LocalSet` shard's
//!   local table inside a [`crate::ShardedSystem`]. Actors reading via [`LocalTermReader::with`]
//!   execute **zero atomic instructions** and **zero cross-core cache-line writes** on the hot
//!   path.
//! - [`SharedHeirSlot<T>`] is the cross-shard `Send + Sync` companion to core's shard-local
//!   [`actor_core::HeirSlot<T>`], preserving warm in-memory state across supervised
//!   actor restarts and panics under [`actor_core::PanicPolicy::Isolate`].

use core::{cell::RefCell, fmt};
use std::{
    rc::Rc,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
};

use crate::sync_loom::RwLock;

use actor_core::{AskError, ReplyTo, ShardId};
pub use actor_core::{SharedHeirGuard, SharedHeirSlot};

use crate::{sharded::ShardInvoker, system::LocalActorSystem};

static NEXT_PERSISTENT_TERM_ID: AtomicU64 = AtomicU64::new(1);

pub(crate) struct LocalTermSlot<T> {
    current: Arc<T>,
    generation: u64,
}

impl<T> LocalTermSlot<T> {
    pub(crate) fn new(current: Arc<T>, generation: u64) -> Self {
        Self {
            current,
            generation,
        }
    }

    pub(crate) fn update_if_newer(&mut self, value: Arc<T>, generation: u64) {
        if generation > self.generation {
            self.current = value;
            self.generation = generation;
        }
    }
}

/// Zero-atomic shard-local reader handle for a [`PersistentTerm<T>`].
///
/// Obtained inside a shard via [`PersistentTerm::local_reader`] and stored directly
/// inside an actor struct. Calling [`Self::with`] borrows only this shard's private `!Send`
/// `RefCell` and dereferences shared read-only memory with zero atomic instructions and zero
/// `Arc` refcount bouncing across cores.
pub struct LocalTermReader<T> {
    slot: Rc<RefCell<LocalTermSlot<T>>>,
}

impl<T> Clone for LocalTermReader<T> {
    #[inline]
    fn clone(&self) -> Self {
        Self {
            slot: Rc::clone(&self.slot),
        }
    }
}

impl<T: fmt::Debug> fmt::Debug for LocalTermReader<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let slot = self.slot.borrow();
        f.debug_struct("LocalTermReader")
            .field("generation", &slot.generation)
            .field("current", &*slot.current)
            .finish()
    }
}

impl<T> LocalTermReader<T> {
    pub(crate) fn from_slot(slot: Rc<RefCell<LocalTermSlot<T>>>) -> Self {
        Self { slot }
    }

    /// Reads the shard's current immutable snapshot with zero atomic instructions and
    /// zero cross-core cache contention.
    ///
    /// Multiple nested `with` calls on the same shard are permitted; remote [`PersistentTerm::put`]
    /// updates execute on the shard's control loop between task yields and never conflict with
    /// an active `with` borrow.
    #[inline]
    pub fn with<R>(&self, f: impl FnOnce(&T) -> R) -> R {
        let borrow = self.slot.borrow();
        f(&borrow.current)
    }

    /// Clones an owned `Arc<T>` snapshot suitable for holding across `.await` suspension points.
    #[inline]
    pub fn get_arc(&self) -> Arc<T> {
        Arc::clone(&self.slot.borrow().current)
    }

    /// Returns the snapshot generation currently mirrored on this shard (zero atomics).
    #[inline]
    pub fn generation(&self) -> u64 {
        self.slot.borrow().generation
    }
}

struct PersistentTermInner<T: Send + Sync + 'static> {
    id: u64,
    canonical: RwLock<(u64, Arc<T>)>,
    invoker: ShardInvoker,
    num_shards: usize,
}

impl<T: Send + Sync + 'static> Drop for PersistentTermInner<T> {
    fn drop(&mut self) {
        let id = self.id;
        for idx in 0..self.num_shards {
            let _ = self
                .invoker
                .try_exec_on_shard(ShardId(idx as u16), move |sys| {
                    sys.remove_persistent_term(id);
                });
        }
    }
}

/// Multi-shard read-mostly immutable snapshot mirrored onto every core of a
/// [`crate::ShardedSystem`] (Erlang `persistent_term` analogue).
///
/// Rare updates via [`Self::put`] push a new `Arc<T>` generation monotonically to every
/// shard's local table, while actors read via [`Self::local_reader`] and
/// [`LocalTermReader::with`] with zero atomic operations on the hot path.
pub struct PersistentTerm<T: Send + Sync + 'static> {
    inner: Arc<PersistentTermInner<T>>,
}

impl<T: Send + Sync + 'static> Clone for PersistentTerm<T> {
    #[inline]
    fn clone(&self) -> Self {
        Self {
            inner: Arc::clone(&self.inner),
        }
    }
}

impl<T: Send + Sync + fmt::Debug + 'static> fmt::Debug for PersistentTerm<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let guard = self
            .inner
            .canonical
            .read()
            .unwrap_or_else(|e| e.into_inner());
        f.debug_struct("PersistentTerm")
            .field("id", &self.inner.id)
            .field("generation", &guard.0)
            .field("num_shards", &self.inner.num_shards)
            .field("current", &*guard.1)
            .finish()
    }
}

impl<T: Send + Sync + 'static> PersistentTerm<T> {
    pub(crate) async fn create(
        invoker: ShardInvoker,
        num_shards: usize,
        initial: T,
    ) -> Result<Self, AskError> {
        let id = NEXT_PERSISTENT_TERM_ID.fetch_add(1, Ordering::Relaxed);
        let initial_arc = Arc::new(initial);
        let generation = 1u64;

        let mut acks = Vec::with_capacity(num_shards);
        for idx in 0..num_shards {
            let shard = ShardId(idx as u16);
            let arc_for_shard = Arc::clone(&initial_arc);
            let (reply, rx) = ReplyTo::channel();
            if let Err(err) = invoker
                .exec_on_shard(shard, move |sys| {
                    sys.install_persistent_term(id, arc_for_shard, generation);
                    let _ = reply.send(());
                })
                .await
            {
                for prior in 0..idx {
                    let _ = invoker.try_exec_on_shard(ShardId(prior as u16), move |sys| {
                        sys.remove_persistent_term(id);
                    });
                }
                return Err(err);
            }
            acks.push(rx);
        }

        for rx in acks {
            if rx.await.is_err() {
                for idx in 0..num_shards {
                    let _ = invoker.try_exec_on_shard(ShardId(idx as u16), move |sys| {
                        sys.remove_persistent_term(id);
                    });
                }
                return Err(AskError::Closed);
            }
        }

        Ok(Self {
            inner: Arc::new(PersistentTermInner {
                id,
                canonical: RwLock::new((generation, initial_arc)),
                invoker,
                num_shards,
            }),
        })
    }

    /// Returns the shard-local zero-atomic [`LocalTermReader<T>`] bound to `system`,
    /// or `None` if `system` does not belong to the [`crate::ShardedSystem`] that created
    /// this [`PersistentTerm`].
    #[inline]
    pub fn local_reader(&self, system: &LocalActorSystem) -> Option<LocalTermReader<T>> {
        system.get_persistent_term::<T>(self.inner.id)
    }

    /// Reads the canonical `Arc<T>` snapshot from any thread (including non-shard callers).
    #[inline]
    pub fn get(&self) -> Arc<T> {
        let guard = self
            .inner
            .canonical
            .read()
            .unwrap_or_else(|e| e.into_inner());
        Arc::clone(&guard.1)
    }

    /// Returns the current canonical monotonic generation (starts at `1`).
    #[inline]
    pub fn generation(&self) -> u64 {
        self.inner
            .canonical
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .0
    }

    /// Publishes a new snapshot `value` across every live shard and awaits per-shard
    /// application so all shards observe the new generation before this future resolves.
    ///
    /// Concurrent `put` calls converge monotonically to the highest generation on every shard.
    pub async fn put(&self, value: T) -> u64 {
        let arc = Arc::new(value);
        let generation = {
            let mut guard = self
                .inner
                .canonical
                .write()
                .unwrap_or_else(|e| e.into_inner());
            guard.0 = guard.0.saturating_add(1);
            guard.1 = Arc::clone(&arc);
            guard.0
        };

        let id = self.inner.id;
        let mut acks = Vec::with_capacity(self.inner.num_shards);
        for idx in 0..self.inner.num_shards {
            let shard = ShardId(idx as u16);
            let arc_for_shard = Arc::clone(&arc);
            let (reply, rx) = ReplyTo::channel();
            if self
                .inner
                .invoker
                .exec_on_shard(shard, move |sys| {
                    sys.update_persistent_term(id, arc_for_shard, generation);
                    let _ = reply.send(());
                })
                .await
                .is_ok()
            {
                acks.push(rx);
            }
        }
        for rx in acks {
            let _ = rx.await;
        }
        generation
    }

    /// Atomically advances the canonical snapshot and dispatches best-effort non-blocking
    /// updates to every shard without awaiting completion.
    pub fn put_nonblocking(&self, value: T) -> u64 {
        let arc = Arc::new(value);
        let generation = {
            let mut guard = self
                .inner
                .canonical
                .write()
                .unwrap_or_else(|e| e.into_inner());
            guard.0 = guard.0.saturating_add(1);
            guard.1 = Arc::clone(&arc);
            guard.0
        };

        let id = self.inner.id;
        for idx in 0..self.inner.num_shards {
            let shard = ShardId(idx as u16);
            let arc_for_shard = Arc::clone(&arc);
            let _ = self.inner.invoker.try_exec_on_shard(shard, move |sys| {
                sys.update_persistent_term(id, arc_for_shard, generation);
            });
        }
        generation
    }
}
