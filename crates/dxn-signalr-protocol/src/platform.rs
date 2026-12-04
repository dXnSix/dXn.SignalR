//! Platform-conditional concurrency bounds (`Send`/`Sync` on native, unconstrained on `wasm32`),
//! boxed futures, and poison-recovering lock helpers shared across client, server, and adapters.

use std::{future::Future, pin::Pin};

/// Platform-conditional `Send` bound.
///
/// On non-WASM targets (Tokio), types need `Send` for cross-thread usage.
/// On WASM targets (browser and Cloudflare Workers), execution is single-threaded, so `Send` is
/// not required.
#[cfg(not(target_arch = "wasm32"))]
pub trait MaybeSend: Send {}
#[cfg(not(target_arch = "wasm32"))]
impl<T: Send> MaybeSend for T {}

/// Platform-conditional `Send` bound (unconstrained on `wasm32`).
#[cfg(target_arch = "wasm32")]
pub trait MaybeSend {}
#[cfg(target_arch = "wasm32")]
impl<T> MaybeSend for T {}

/// Platform-conditional `Send + Sync` bound.
#[cfg(not(target_arch = "wasm32"))]
pub trait MaybeSendSync: Send + Sync {}
#[cfg(not(target_arch = "wasm32"))]
impl<T: Send + Sync> MaybeSendSync for T {}

/// Platform-conditional `Send + Sync` bound (unconstrained on `wasm32`).
#[cfg(target_arch = "wasm32")]
pub trait MaybeSendSync {}
#[cfg(target_arch = "wasm32")]
impl<T> MaybeSendSync for T {}

/// A heap-allocated pinned future that is `Send` on native targets and `?Send` on `wasm32`.
#[cfg(not(target_arch = "wasm32"))]
pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// A heap-allocated pinned future (single-threaded on `wasm32`).
#[cfg(target_arch = "wasm32")]
pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + 'a>>;

/// Mutex access that recovers from poisoning: a panic on another thread while it held the lock
/// must not turn every later use into a panic.
pub trait LockExt<T> {
    /// Acquires the lock, recovering the inner guard if poisoned.
    fn locked(&self) -> std::sync::MutexGuard<'_, T>;
}

impl<T> LockExt<T> for std::sync::Mutex<T> {
    fn locked(&self) -> std::sync::MutexGuard<'_, T> {
        self.lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

/// `RwLock` access that recovers from poisoning, like [`LockExt`].
pub trait RwLockExt<T> {
    /// Acquires a shared read guard, recovering if poisoned.
    fn read_locked(&self) -> std::sync::RwLockReadGuard<'_, T>;
    /// Acquires an exclusive write guard, recovering if poisoned.
    fn write_locked(&self) -> std::sync::RwLockWriteGuard<'_, T>;
}

impl<T> RwLockExt<T> for std::sync::RwLock<T> {
    fn read_locked(&self) -> std::sync::RwLockReadGuard<'_, T> {
        self.read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    fn write_locked(&self) -> std::sync::RwLockWriteGuard<'_, T> {
        self.write()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}
