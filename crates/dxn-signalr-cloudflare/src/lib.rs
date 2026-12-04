//! Cloudflare Workers and Durable Objects adapter for [`dxn_signalr_server`].
//!
//! This crate bridges the runtime-agnostic [`dxn_signalr_server`] core onto Cloudflare Workers
//! and SQLite-backed Durable Objects using the WebSocket Hibernation API. Full runtime
//! implementation is delivered in Wave 3 (`cloudflare-adapter`); this skeleton locks the
//! workspace dependency graph and WASM compilation contract.

#![warn(missing_docs)]

pub use dxn_signalr_protocol as protocol;
pub use dxn_signalr_server as server;

/// Placeholder configuration for the Cloudflare Workers / Durable Objects SignalR adapter.
#[derive(Debug, Clone, Default)]
pub struct CloudflareHubOptions {
    /// Maximum serialized attachment size in bytes before connection `Items` spill to SQLite.
    pub attachment_spill_threshold_bytes: usize,
}
