//! Internal synchronization shim switching `std::sync` primitives to `loom::sync`
//! under `#[cfg(loom)]` so Loom's exhaustive DPOR scheduler verifies production
//! concurrency primitives directly with zero model-to-code drift.

#[cfg(loom)]
pub(crate) use loom::sync::{
    Mutex, RwLock,
    atomic::{AtomicU64, AtomicUsize, Ordering},
};
#[cfg(not(loom))]
pub(crate) use std::sync::{
    Mutex, RwLock,
    atomic::{AtomicU64, AtomicUsize, Ordering},
};
