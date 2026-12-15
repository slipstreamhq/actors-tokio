//! AP Distributed Data / Delta-State CRDT replication over [`ClusterNode`] (`WireFrame::CrdtSync`).
//!
//! Provides zero-coordination local reads and writes for [`GCounter`], [`PNCounter`],
//! [`LWWRegister`], [`ORSet`], and [`LWWMap`]:
//!
//! - Every local mutation applies immediately with zero network RTT and fans out a
//!   compact delta [`WireFrame::CrdtSync`] to all connected peers.
//! - Inbound merges that strictly advance local state notify change subscribers (outside
//!   all internal locks) and re-gossip to other peers so even non-full-mesh topologies
//!   converge deterministically, terminating immediately once idempotence holds.
//! - Newly connected or reconnected peers receive full anti-entropy snapshots on
//!   handshake so late joiners and healed partitions always converge.

use core::fmt;
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
};

use actor_core::{
    Codec, CrdtData, CrdtKind, GCounter, LWWMap, LWWRegister, MAX_CRDT_KEY_BYTES, NodeId, ORSet,
    PNCounter, SubscriptionId, WireFrame, decode_crdt_data, encode_crdt_data,
};

use crate::remote::{
    config::ClusterError,
    node::{ClusterNode, ClusterPublisher},
    transport::NodeTransportContext,
};

/// Maximum number of distinct CRDT keys hosted by one [`ClusterNode`].
pub const MAX_CRDT_KEYS_PER_NODE: usize = 4_096;

type CrdtChangeCallback = Arc<dyn Fn(&str) + Send + Sync>;

struct DistributedDataInner {
    entries: BTreeMap<String, CrdtData>,
    next_sub_id: u64,
    subscribers: BTreeMap<String, BTreeMap<SubscriptionId, CrdtChangeCallback>>,
    sub_to_key: BTreeMap<SubscriptionId, String>,
}

/// Thread-safe per-node store for AP Distributed Data CRDTs replicated over `WireFrame::CrdtSync`.
pub(crate) struct DistributedDataStore {
    inner: Mutex<DistributedDataInner>,
}

impl fmt::Debug for DistributedDataStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let len = self
            .inner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .entries
            .len();
        f.debug_struct("DistributedDataStore")
            .field("keys", &len)
            .finish()
    }
}

impl DistributedDataStore {
    pub(crate) fn new() -> Self {
        Self {
            inner: Mutex::new(DistributedDataInner {
                entries: BTreeMap::new(),
                next_sub_id: 1,
                subscribers: BTreeMap::new(),
                sub_to_key: BTreeMap::new(),
            }),
        }
    }

    fn validate_key(key: &str) -> Result<(), ClusterError> {
        if key.is_empty() || key.len() > MAX_CRDT_KEY_BYTES {
            return Err(ClusterError::InvalidConfig(format!(
                "CRDT key length {} out of bounds (1..={MAX_CRDT_KEY_BYTES})",
                key.len()
            )));
        }
        Ok(())
    }

    fn collect_callbacks(guard: &DistributedDataInner, key: &str) -> Vec<CrdtChangeCallback> {
        guard
            .subscribers
            .get(key)
            .map(|m| m.values().cloned().collect())
            .unwrap_or_default()
    }

    fn mutate_and_broadcast<R>(
        &self,
        key: &str,
        expected_kind: CrdtKind,
        default_ctor: impl FnOnce() -> CrdtData,
        mutate: impl FnOnce(&mut CrdtData) -> Result<(Option<CrdtData>, R), ClusterError>,
        ctx: &NodeTransportContext,
    ) -> Result<R, ClusterError> {
        Self::validate_key(key)?;
        let (delta_opt, out, callbacks) = {
            let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(existing) = guard.entries.get(key)
                && existing.kind() != expected_kind
            {
                return Err(ClusterError::InvalidConfig(format!(
                    "CRDT key `{key}` type mismatch: expected {}, found {}",
                    existing.kind(),
                    expected_kind
                )));
            }
            if !guard.entries.contains_key(key) && guard.entries.len() >= MAX_CRDT_KEYS_PER_NODE {
                return Err(ClusterError::InvalidConfig(format!(
                    "max CRDT keys ({MAX_CRDT_KEYS_PER_NODE}) exceeded"
                )));
            }
            let entry = guard
                .entries
                .entry(String::from(key))
                .or_insert_with(default_ctor);
            let (delta_opt, out) = mutate(entry)?;
            let cbs = if delta_opt.is_some() {
                Self::collect_callbacks(&guard, key)
            } else {
                Vec::new()
            };
            (delta_opt, out, cbs)
        };

        if let Some(delta) = delta_opt {
            let mut payload = Vec::new();
            encode_crdt_data(&delta, &mut payload)
                .map_err(|e| ClusterError::InvalidConfig(format!("CRDT encode error: {e}")))?;
            let frame = WireFrame::CrdtSync {
                key: String::from(key),
                payload,
            };
            let _ = ctx.broadcast_control_to_peers(&frame);
        }
        for cb in callbacks {
            cb(key);
        }
        Ok(out)
    }

    pub(crate) fn apply_remote_sync(
        &self,
        from_peer: Option<NodeId>,
        key: String,
        payload: Vec<u8>,
        ctx: &NodeTransportContext,
    ) {
        if Self::validate_key(&key).is_err() {
            return;
        }
        let Ok(incoming) = decode_crdt_data(&payload) else {
            return;
        };

        let (changed, callbacks) = {
            let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            let changed = match guard.entries.get_mut(&key) {
                Some(existing) => existing.try_merge(&incoming).unwrap_or(false),
                None => {
                    if guard.entries.len() >= MAX_CRDT_KEYS_PER_NODE {
                        return;
                    }
                    guard.entries.insert(key.clone(), incoming);
                    true
                }
            };
            let cbs = if changed {
                Self::collect_callbacks(&guard, &key)
            } else {
                Vec::new()
            };
            (changed, cbs)
        };

        if changed {
            let frame = WireFrame::CrdtSync {
                key: key.clone(),
                payload,
            };
            let _ = ctx.broadcast_control_to_peers_except(&frame, from_peer);
            for cb in callbacks {
                cb(&key);
            }
        }
    }

    pub(crate) fn build_full_sync_frames(&self) -> Vec<WireFrame> {
        let snapshot: Vec<(String, CrdtData)> = {
            let guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            guard
                .entries
                .iter()
                .map(|(k, v)| (k.clone(), v.clone()))
                .collect()
        };
        let mut frames = Vec::with_capacity(snapshot.len());
        for (key, data) in snapshot {
            let mut payload = Vec::new();
            if encode_crdt_data(&data, &mut payload).is_ok() {
                frames.push(WireFrame::CrdtSync { key, payload });
            }
        }
        frames
    }

    pub(crate) fn sync_all_to_peers(&self, ctx: &NodeTransportContext) -> usize {
        let frames = self.build_full_sync_frames();
        let mut sent = 0usize;
        for frame in &frames {
            sent = sent.saturating_add(ctx.broadcast_control_to_peers(frame));
        }
        sent
    }

    pub(crate) fn subscribe(&self, key: &str, callback: CrdtChangeCallback) -> SubscriptionId {
        let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let id = SubscriptionId(guard.next_sub_id);
        guard.next_sub_id = guard.next_sub_id.wrapping_add(1).max(1);
        guard
            .subscribers
            .entry(String::from(key))
            .or_default()
            .insert(id, callback);
        guard.sub_to_key.insert(id, String::from(key));
        id
    }

    pub(crate) fn unsubscribe(&self, id: SubscriptionId) -> bool {
        let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let Some(key) = guard.sub_to_key.remove(&id) else {
            return false;
        };
        let removed = guard
            .subscribers
            .get_mut(&key)
            .is_some_and(|m| m.remove(&id).is_some());
        if guard.subscribers.get(&key).is_some_and(BTreeMap::is_empty) {
            guard.subscribers.remove(&key);
        }
        removed
    }

    pub(crate) fn key_count(&self) -> usize {
        self.inner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .entries
            .len()
    }

    pub(crate) fn clear(&self) {
        let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        guard.entries.clear();
        guard.subscribers.clear();
        guard.sub_to_key.clear();
    }
}

impl ClusterNode {
    /// Increments the cluster-wide [`GCounter`] at `key` by `delta` with zero coordination
    /// latency, broadcasting a minimal delta to peers and returning the new local sum.
    pub fn crdt_gcounter_inc(&self, key: &str, delta: u64) -> Result<u64, ClusterError> {
        let node = self.node_id();
        self.ctx.crdts.mutate_and_broadcast(
            key,
            CrdtKind::GCounter,
            || CrdtData::GCounter(GCounter::new()),
            |data| {
                let CrdtData::GCounter(gc) = data else {
                    unreachable!("kind checked");
                };
                if delta == 0 {
                    return Ok((None, gc.value()));
                }
                let d = gc.increment(node, delta);
                Ok((Some(CrdtData::GCounter(d)), gc.value()))
            },
            &self.ctx,
        )
    }

    /// Reads the current converged local value of the [`GCounter`] at `key` (`0` if absent).
    pub fn crdt_gcounter_get(&self, key: &str) -> u64 {
        let guard = self
            .ctx
            .crdts
            .inner
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        match guard.entries.get(key) {
            Some(CrdtData::GCounter(gc)) => gc.value(),
            _ => 0,
        }
    }

    /// Increments the cluster-wide [`PNCounter`] at `key` by `delta`, returning the net value.
    pub fn crdt_pncounter_inc(&self, key: &str, delta: u64) -> Result<i128, ClusterError> {
        let node = self.node_id();
        self.ctx.crdts.mutate_and_broadcast(
            key,
            CrdtKind::PNCounter,
            || CrdtData::PNCounter(PNCounter::new()),
            |data| {
                let CrdtData::PNCounter(pn) = data else {
                    unreachable!("kind checked");
                };
                if delta == 0 {
                    return Ok((None, pn.value()));
                }
                let d = pn.increment(node, delta);
                Ok((Some(CrdtData::PNCounter(d)), pn.value()))
            },
            &self.ctx,
        )
    }

    /// Decrements the cluster-wide [`PNCounter`] at `key` by `delta`, returning the net value.
    pub fn crdt_pncounter_dec(&self, key: &str, delta: u64) -> Result<i128, ClusterError> {
        let node = self.node_id();
        self.ctx.crdts.mutate_and_broadcast(
            key,
            CrdtKind::PNCounter,
            || CrdtData::PNCounter(PNCounter::new()),
            |data| {
                let CrdtData::PNCounter(pn) = data else {
                    unreachable!("kind checked");
                };
                if delta == 0 {
                    return Ok((None, pn.value()));
                }
                let d = pn.decrement(node, delta);
                Ok((Some(CrdtData::PNCounter(d)), pn.value()))
            },
            &self.ctx,
        )
    }

    /// Reads the current converged local value of the [`PNCounter`] at `key` (`0` if absent).
    pub fn crdt_pncounter_get(&self, key: &str) -> i128 {
        let guard = self
            .ctx
            .crdts
            .inner
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        match guard.entries.get(key) {
            Some(CrdtData::PNCounter(pn)) => pn.value(),
            _ => 0,
        }
    }

    /// Sets the cluster-wide [`LWWRegister`] at `key` to `value` (encoded with `codec`),
    /// monotonically advancing the logical timestamp and replicating the update to peers.
    pub fn crdt_lww_set<V, C>(&self, key: &str, value: &V, codec: &C) -> Result<(), ClusterError>
    where
        C: Codec<V>,
    {
        let mut bytes = Vec::new();
        codec
            .encode(value, &mut bytes)
            .map_err(|e| ClusterError::InvalidConfig(format!("LWWRegister encode error: {e}")))?;
        let node = self.node_id();
        self.ctx.crdts.mutate_and_broadcast(
            key,
            CrdtKind::LWWRegister,
            || CrdtData::LWWRegister(LWWRegister::new()),
            |data| {
                let CrdtData::LWWRegister(reg) = data else {
                    unreachable!("kind checked");
                };
                let d = reg.set(node, bytes);
                Ok((Some(CrdtData::LWWRegister(d)), ()))
            },
            &self.ctx,
        )
    }

    /// Reads and decodes the current winning value of the [`LWWRegister`] at `key`.
    pub fn crdt_lww_get<V, C>(&self, key: &str, codec: &C) -> Result<Option<V>, ClusterError>
    where
        C: Codec<V>,
    {
        let raw = {
            let guard = self
                .ctx
                .crdts
                .inner
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            match guard.entries.get(key) {
                Some(CrdtData::LWWRegister(reg)) => reg.get().cloned(),
                _ => None,
            }
        };
        match raw {
            Some(bytes) => codec
                .decode(&bytes)
                .map(Some)
                .map_err(|e| ClusterError::InvalidConfig(format!("LWWRegister decode error: {e}"))),
            None => Ok(None),
        }
    }

    /// Adds `item` to the add-wins [`ORSet`] at `key`, broadcasting a minimal 1-dot delta.
    pub fn crdt_orset_add<T, C>(&self, key: &str, item: &T, codec: &C) -> Result<(), ClusterError>
    where
        C: Codec<T>,
    {
        let mut bytes = Vec::new();
        codec
            .encode(item, &mut bytes)
            .map_err(|e| ClusterError::InvalidConfig(format!("ORSet encode error: {e}")))?;
        let node = self.node_id();
        self.ctx.crdts.mutate_and_broadcast(
            key,
            CrdtKind::ORSet,
            || CrdtData::ORSet(ORSet::new()),
            |data| {
                let CrdtData::ORSet(set) = data else {
                    unreachable!("kind checked");
                };
                let d = set.add(node, bytes);
                Ok((Some(CrdtData::ORSet(d)), ()))
            },
            &self.ctx,
        )
    }

    /// Removes all locally observed dots for `item` from the [`ORSet`] at `key`,
    /// broadcasting a minimal tombstone delta to peers.
    pub fn crdt_orset_remove<T, C>(
        &self,
        key: &str,
        item: &T,
        codec: &C,
    ) -> Result<(), ClusterError>
    where
        C: Codec<T>,
    {
        DistributedDataStore::validate_key(key)?;
        let mut bytes = Vec::new();
        codec
            .encode(item, &mut bytes)
            .map_err(|e| ClusterError::InvalidConfig(format!("ORSet encode error: {e}")))?;
        let (delta_opt, callbacks) = {
            let mut guard = self
                .ctx
                .crdts
                .inner
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            let Some(entry) = guard.entries.get_mut(key) else {
                return Ok(());
            };
            let CrdtData::ORSet(set) = entry else {
                return Err(ClusterError::InvalidConfig(format!(
                    "CRDT key `{key}` type mismatch: expected {}, found {}",
                    entry.kind(),
                    CrdtKind::ORSet
                )));
            };
            let d = set.remove(&bytes);
            if d.tombstones().is_empty() {
                (None, Vec::new())
            } else {
                let cbs = DistributedDataStore::collect_callbacks(&guard, key);
                (Some(CrdtData::ORSet(d)), cbs)
            }
        };
        if let Some(delta) = delta_opt {
            let mut payload = Vec::new();
            encode_crdt_data(&delta, &mut payload)
                .map_err(|e| ClusterError::InvalidConfig(format!("CRDT encode error: {e}")))?;
            let frame = WireFrame::CrdtSync {
                key: String::from(key),
                payload,
            };
            let _ = self.ctx.broadcast_control_to_peers(&frame);
        }
        for cb in callbacks {
            cb(key);
        }
        Ok(())
    }

    /// Reads and decodes all live elements currently present in the [`ORSet`] at `key`.
    pub fn crdt_orset_elements<T, C>(&self, key: &str, codec: &C) -> Result<Vec<T>, ClusterError>
    where
        C: Codec<T>,
    {
        let raw_items: Vec<Vec<u8>> = {
            let guard = self
                .ctx
                .crdts
                .inner
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            match guard.entries.get(key) {
                Some(CrdtData::ORSet(set)) => set.iter().cloned().collect(),
                _ => Vec::new(),
            }
        };
        let mut out = Vec::with_capacity(raw_items.len());
        for bytes in raw_items {
            out.push(
                codec
                    .decode(&bytes)
                    .map_err(|e| ClusterError::InvalidConfig(format!("ORSet decode error: {e}")))?,
            );
        }
        Ok(out)
    }

    /// Inserts or updates `map_key -> value` in the [`LWWMap`] at `key`, broadcasting a 1-key delta.
    pub fn crdt_lww_map_put<K, V, KC, VC>(
        &self,
        key: &str,
        map_key: &K,
        value: &V,
        key_codec: &KC,
        val_codec: &VC,
    ) -> Result<(), ClusterError>
    where
        KC: Codec<K>,
        VC: Codec<V>,
    {
        let mut k_bytes = Vec::new();
        key_codec
            .encode(map_key, &mut k_bytes)
            .map_err(|e| ClusterError::InvalidConfig(format!("LWWMap key encode error: {e}")))?;
        let mut v_bytes = Vec::new();
        val_codec
            .encode(value, &mut v_bytes)
            .map_err(|e| ClusterError::InvalidConfig(format!("LWWMap value encode error: {e}")))?;
        let node = self.node_id();
        self.ctx.crdts.mutate_and_broadcast(
            key,
            CrdtKind::LWWMap,
            || CrdtData::LWWMap(LWWMap::new()),
            |data| {
                let CrdtData::LWWMap(map) = data else {
                    unreachable!("kind checked");
                };
                let d = map.put(node, k_bytes, v_bytes);
                Ok((Some(CrdtData::LWWMap(d)), ()))
            },
            &self.ctx,
        )
    }

    /// Deletes `map_key` from the [`LWWMap`] at `key` via a newer tombstone, broadcasting a 1-key delta.
    pub fn crdt_lww_map_remove<K, KC>(
        &self,
        key: &str,
        map_key: &K,
        key_codec: &KC,
    ) -> Result<(), ClusterError>
    where
        KC: Codec<K>,
    {
        let mut k_bytes = Vec::new();
        key_codec
            .encode(map_key, &mut k_bytes)
            .map_err(|e| ClusterError::InvalidConfig(format!("LWWMap key encode error: {e}")))?;
        let node = self.node_id();
        self.ctx.crdts.mutate_and_broadcast(
            key,
            CrdtKind::LWWMap,
            || CrdtData::LWWMap(LWWMap::new()),
            |data| {
                let CrdtData::LWWMap(map) = data else {
                    unreachable!("kind checked");
                };
                let d = map.remove(node, k_bytes);
                Ok((Some(CrdtData::LWWMap(d)), ()))
            },
            &self.ctx,
        )
    }

    /// Reads and decodes the current live value for `map_key` in the [`LWWMap`] at `key`.
    pub fn crdt_lww_map_get<K, V, KC, VC>(
        &self,
        key: &str,
        map_key: &K,
        key_codec: &KC,
        val_codec: &VC,
    ) -> Result<Option<V>, ClusterError>
    where
        KC: Codec<K>,
        VC: Codec<V>,
    {
        let mut k_bytes = Vec::new();
        key_codec
            .encode(map_key, &mut k_bytes)
            .map_err(|e| ClusterError::InvalidConfig(format!("LWWMap key encode error: {e}")))?;
        let raw = {
            let guard = self
                .ctx
                .crdts
                .inner
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            match guard.entries.get(key) {
                Some(CrdtData::LWWMap(map)) => map.get(&k_bytes).cloned(),
                _ => None,
            }
        };
        match raw {
            Some(bytes) => val_codec
                .decode(&bytes)
                .map(Some)
                .map_err(|e| ClusterError::InvalidConfig(format!("LWWMap decode error: {e}"))),
            None => Ok(None),
        }
    }

    /// Triggers an immediate full-state anti-entropy CRDT sync to all connected cluster peers,
    /// returning total `(key, peer)` sync frames pushed.
    pub fn crdt_sync_peers(&self) -> usize {
        self.ctx.crdts.sync_all_to_peers(&self.ctx)
    }

    /// Subscribes a callback invoked (outside internal locks) whenever local mutations or
    /// remote merges strictly advance the CRDT stored at `key`.
    pub fn subscribe_crdt_changes<F>(&self, key: &str, callback: F) -> SubscriptionId
    where
        F: Fn(&str) + Send + Sync + 'static,
    {
        self.ctx.crdts.subscribe(key, Arc::new(callback))
    }

    /// Unsubscribes a previously registered CRDT change callback.
    pub fn unsubscribe_crdt_changes(&self, id: SubscriptionId) -> bool {
        self.ctx.crdts.unsubscribe(id)
    }
}

impl ClusterPublisher {
    /// Increments the cluster-wide [`GCounter`] at `key` by `delta` with zero coordination
    /// latency, broadcasting a minimal delta to peers and returning the new local sum.
    pub fn crdt_gcounter_inc(&self, key: &str, delta: u64) -> Result<u64, ClusterError> {
        let ctx = self.upgrade_ctx()?;
        let node = ctx.config.node_id;
        ctx.crdts.mutate_and_broadcast(
            key,
            CrdtKind::GCounter,
            || CrdtData::GCounter(GCounter::new()),
            |data| {
                let CrdtData::GCounter(gc) = data else {
                    unreachable!("kind checked");
                };
                if delta == 0 {
                    return Ok((None, gc.value()));
                }
                let d = gc.increment(node, delta);
                Ok((Some(CrdtData::GCounter(d)), gc.value()))
            },
            &ctx,
        )
    }

    /// Reads the current converged local value of the [`GCounter`] at `key` (`0` if absent).
    pub fn crdt_gcounter_get(&self, key: &str) -> u64 {
        let Ok(ctx) = self.upgrade_ctx() else {
            return 0;
        };
        let guard = ctx.crdts.inner.lock().unwrap_or_else(|e| e.into_inner());
        match guard.entries.get(key) {
            Some(CrdtData::GCounter(gc)) => gc.value(),
            _ => 0,
        }
    }

    /// Increments the cluster-wide [`PNCounter`] at `key` by `delta`, returning the net value.
    pub fn crdt_pncounter_inc(&self, key: &str, delta: u64) -> Result<i128, ClusterError> {
        let ctx = self.upgrade_ctx()?;
        let node = ctx.config.node_id;
        ctx.crdts.mutate_and_broadcast(
            key,
            CrdtKind::PNCounter,
            || CrdtData::PNCounter(PNCounter::new()),
            |data| {
                let CrdtData::PNCounter(pn) = data else {
                    unreachable!("kind checked");
                };
                if delta == 0 {
                    return Ok((None, pn.value()));
                }
                let d = pn.increment(node, delta);
                Ok((Some(CrdtData::PNCounter(d)), pn.value()))
            },
            &ctx,
        )
    }

    /// Decrements the cluster-wide [`PNCounter`] at `key` by `delta`, returning the net value.
    pub fn crdt_pncounter_dec(&self, key: &str, delta: u64) -> Result<i128, ClusterError> {
        let ctx = self.upgrade_ctx()?;
        let node = ctx.config.node_id;
        ctx.crdts.mutate_and_broadcast(
            key,
            CrdtKind::PNCounter,
            || CrdtData::PNCounter(PNCounter::new()),
            |data| {
                let CrdtData::PNCounter(pn) = data else {
                    unreachable!("kind checked");
                };
                if delta == 0 {
                    return Ok((None, pn.value()));
                }
                let d = pn.decrement(node, delta);
                Ok((Some(CrdtData::PNCounter(d)), pn.value()))
            },
            &ctx,
        )
    }

    /// Reads the current converged local value of the [`PNCounter`] at `key` (`0` if absent).
    pub fn crdt_pncounter_get(&self, key: &str) -> i128 {
        let Ok(ctx) = self.upgrade_ctx() else {
            return 0;
        };
        let guard = ctx.crdts.inner.lock().unwrap_or_else(|e| e.into_inner());
        match guard.entries.get(key) {
            Some(CrdtData::PNCounter(pn)) => pn.value(),
            _ => 0,
        }
    }

    /// Adds `item` to the add-wins [`ORSet`] at `key`, broadcasting a minimal 1-dot delta.
    pub fn crdt_orset_add<T, C>(&self, key: &str, item: &T, codec: &C) -> Result<(), ClusterError>
    where
        C: Codec<T>,
    {
        let ctx = self.upgrade_ctx()?;
        let mut bytes = Vec::new();
        codec
            .encode(item, &mut bytes)
            .map_err(|e| ClusterError::InvalidConfig(format!("ORSet encode error: {e}")))?;
        let node = ctx.config.node_id;
        ctx.crdts.mutate_and_broadcast(
            key,
            CrdtKind::ORSet,
            || CrdtData::ORSet(ORSet::new()),
            |data| {
                let CrdtData::ORSet(set) = data else {
                    unreachable!("kind checked");
                };
                let d = set.add(node, bytes);
                Ok((Some(CrdtData::ORSet(d)), ()))
            },
            &ctx,
        )
    }

    /// Removes all locally observed dots for `item` from the [`ORSet`] at `key`,
    /// broadcasting a minimal tombstone delta to peers.
    pub fn crdt_orset_remove<T, C>(
        &self,
        key: &str,
        item: &T,
        codec: &C,
    ) -> Result<(), ClusterError>
    where
        C: Codec<T>,
    {
        let ctx = self.upgrade_ctx()?;
        DistributedDataStore::validate_key(key)?;
        let mut bytes = Vec::new();
        codec
            .encode(item, &mut bytes)
            .map_err(|e| ClusterError::InvalidConfig(format!("ORSet encode error: {e}")))?;
        let (delta_opt, callbacks) = {
            let mut guard = ctx.crdts.inner.lock().unwrap_or_else(|e| e.into_inner());
            let Some(entry) = guard.entries.get_mut(key) else {
                return Ok(());
            };
            let CrdtData::ORSet(set) = entry else {
                return Err(ClusterError::InvalidConfig(format!(
                    "CRDT key `{key}` type mismatch: expected {}, found {}",
                    entry.kind(),
                    CrdtKind::ORSet
                )));
            };
            let d = set.remove(&bytes);
            if d.tombstones().is_empty() {
                (None, Vec::new())
            } else {
                let cbs = DistributedDataStore::collect_callbacks(&guard, key);
                (Some(CrdtData::ORSet(d)), cbs)
            }
        };
        if let Some(delta) = delta_opt {
            let mut payload = Vec::new();
            encode_crdt_data(&delta, &mut payload)
                .map_err(|e| ClusterError::InvalidConfig(format!("CRDT encode error: {e}")))?;
            let frame = WireFrame::CrdtSync {
                key: String::from(key),
                payload,
            };
            let _ = ctx.broadcast_control_to_peers(&frame);
        }
        for cb in callbacks {
            cb(key);
        }
        Ok(())
    }

    /// Reads and decodes all live elements currently present in the [`ORSet`] at `key`.
    pub fn crdt_orset_elements<T, C>(&self, key: &str, codec: &C) -> Result<Vec<T>, ClusterError>
    where
        C: Codec<T>,
    {
        let ctx = self.upgrade_ctx()?;
        let raw_items: Vec<Vec<u8>> = {
            let guard = ctx.crdts.inner.lock().unwrap_or_else(|e| e.into_inner());
            match guard.entries.get(key) {
                Some(CrdtData::ORSet(set)) => set.iter().cloned().collect(),
                _ => Vec::new(),
            }
        };
        let mut out = Vec::with_capacity(raw_items.len());
        for bytes in raw_items {
            out.push(
                codec
                    .decode(&bytes)
                    .map_err(|e| ClusterError::InvalidConfig(format!("ORSet decode error: {e}")))?,
            );
        }
        Ok(out)
    }
}
