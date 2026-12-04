//! Error types for the Cloudflare Workers and Durable Objects SignalR adapter.

use dxn_signalr_server::ServerError;
use thiserror::Error;

/// Errors produced by the Cloudflare Workers / Durable Objects SignalR adapter.
#[derive(Debug, Error)]
pub enum CloudflareError {
    /// Underlying SignalR server core error.
    #[error(transparent)]
    Server(#[from] ServerError),
    /// Serialization or deserialization error.
    #[error("serialization error: {0}")]
    Serialization(String),
    /// Durable Object SQLite storage error.
    #[error("sqlite storage error: {0}")]
    Storage(String),
    /// Cloudflare WebSocket hibernation platform limit violation (e.g. >16 KiB attachment,
    /// >10 tags, >256-char tag, or >2,048-char auto-response).
    #[error("platform limit exceeded: {0}")]
    LimitExceeded(String),
    /// Immutable WebSocket tag mutation or invalid tag usage.
    #[error("invalid websocket tag operation: {0}")]
    InvalidTag(String),
    /// Signed negotiate/connection token verification failed (malformed, tampered, or expired).
    #[error("invalid connection token: {0}")]
    InvalidToken(String),
    /// Authentication or authorization failure at the Edge Worker layer.
    #[error("unauthorized: {0}")]
    Unauthorized(String),
    /// Request attempted to access an internal-only endpoint (such as `/__dispatch`).
    #[error("forbidden internal endpoint: {0}")]
    Forbidden(String),
    /// Inter-Durable Object dispatch or network transport failure.
    #[error("inter-DO dispatch error: {0}")]
    Dispatch(String),
    /// Underlying WebSocket send/close failure.
    #[error("websocket error: {0}")]
    WebSocket(String),
    /// Configuration or invalid argument error.
    #[error("invalid configuration: {0}")]
    InvalidConfig(String),
}

impl From<serde_json::Error> for CloudflareError {
    fn from(err: serde_json::Error) -> Self {
        CloudflareError::Serialization(err.to_string())
    }
}

impl From<CloudflareError> for ServerError {
    fn from(err: CloudflareError) -> Self {
        match err {
            CloudflareError::Server(s) => s,
            CloudflareError::Unauthorized(msg) => ServerError::Unauthorized(msg),
            CloudflareError::WebSocket(msg) | CloudflareError::Dispatch(msg) => {
                ServerError::Io(msg)
            }
            other => ServerError::Internal(other.to_string()),
        }
    }
}

#[cfg(target_arch = "wasm32")]
impl From<worker::Error> for CloudflareError {
    fn from(err: worker::Error) -> Self {
        CloudflareError::Dispatch(err.to_string())
    }
}

#[cfg(target_arch = "wasm32")]
impl From<CloudflareError> for worker::Error {
    fn from(err: CloudflareError) -> Self {
        worker::Error::RustError(err.to_string())
    }
}
