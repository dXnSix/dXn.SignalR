//! Re-exports of platform-conditional concurrency bounds and poison-recovering lock helpers.

#[cfg(not(target_arch = "wasm32"))]
pub(crate) use dxn_signalr_protocol::platform::RwLockExt;
pub(crate) use dxn_signalr_protocol::platform::{LockExt, MaybeSend, MaybeSendSync};
