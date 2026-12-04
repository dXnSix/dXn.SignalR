//! Error types for the runtime-agnostic SignalR server core.

use dxn_signalr_protocol::ProtocolError;
use thiserror::Error;

/// An exception explicitly safe to send to SignalR clients even when
/// `HubOptions::enable_detailed_errors` is `false` (ASP.NET Core's `HubException`).
#[derive(Debug, Clone, PartialEq, Eq, Error)]
#[error("{message}")]
pub struct HubException {
    /// Human-readable error message forwarded to the caller.
    pub message: String,
}

impl HubException {
    /// Creates a new [`HubException`] with the given client-visible message.
    pub fn new(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
        }
    }
}

/// Errors produced by SignalR server core operations.
#[derive(Debug, Error)]
pub enum ServerError {
    /// Wire-protocol framing, handshake, or serialization error.
    #[error("protocol error: {0}")]
    Protocol(#[from] ProtocolError),
    /// A client-safe [`HubException`] thrown by a hub method, filter, or client result.
    #[error("hub exception: {0}")]
    Hub(#[from] HubException),
    /// The invoked hub method does not exist.
    #[error("failed to invoke '{0}' because the method does not exist")]
    MethodNotFound(String),
    /// Invocation argument count or type mismatch.
    #[error("invalid hub invocation arguments: {0}")]
    InvalidArguments(String),
    /// Caller failed hub or method authorization checks.
    #[error("unauthorized: {0}")]
    Unauthorized(String),
    /// Target connection ID is not connected.
    #[error("connection '{0}' not found")]
    ConnectionNotFound(String),
    /// Connection disconnected before the operation completed.
    #[error("Connection '{0}' disconnected.")]
    ConnectionClosed(String),
    /// Invalid state or API misuse (ASP.NET Core `InvalidOperationException`).
    #[error("{0}")]
    InvalidOperation(String),
    /// Invalid configuration or out-of-range argument (`ArgumentOutOfRangeException`).
    #[error("invalid argument '{param}': {message}")]
    ArgumentOutOfRange {
        /// Parameter name.
        param: &'static str,
        /// Explanation.
        message: String,
    },
    /// Missing required argument (`ArgumentNullException`).
    #[error("missing required argument '{0}'")]
    ArgumentNull(&'static str),
    /// Incoming message exceeded `HubOptions::maximum_receive_message_size`.
    #[error("the maximum message size of {limit}B was exceeded (received {actual}B)")]
    MessageTooLarge {
        /// Configured limit in bytes.
        limit: usize,
        /// Received size in bytes.
        actual: usize,
    },
    /// Handshake did not complete within `HubOptions::handshake_timeout`.
    #[error("handshake timed out")]
    HandshakeTimeout,
    /// Client failed to send any message within `HubOptions::client_timeout_interval`.
    #[error("client timeout elapsed without receiving a message from the client")]
    ClientTimeout,
    /// Operation was cancelled via a [`crate::CancellationToken`].
    #[error("operation cancelled")]
    Cancelled,
    /// Requested hub protocol or version is not supported.
    #[error("unsupported hub protocol: {0}")]
    UnsupportedProtocol(String),
    /// Client attempted to open a stream with an already active stream ID.
    #[error("duplicate stream id '{0}'")]
    DuplicateStreamId(String),
    /// Feature or operation is not supported by this lifetime manager or proxy.
    #[error("{0}")]
    NotSupported(String),
    /// Transport or underlying I/O failure (`IOException`).
    #[error("io error: {0}")]
    Io(String),
    /// Unexpected internal server error (masked on wire unless `enable_detailed_errors` is true).
    #[error("internal server error: {0}")]
    Internal(String),
    /// Placeholder error returned by unimplemented Wave 1 stubs.
    #[error("not yet implemented (Wave 2): {0}")]
    NotImplemented(&'static str),
}

impl ServerError {
    /// Returns the error message formatted for a SignalR completion or close frame, respecting
    /// `enable_detailed_errors` (ASP.NET Core parity: `HubException` is always forwarded verbatim;
    /// other errors return a generic message unless detailed errors are enabled).
    pub fn wire_message(&self, enable_detailed_errors: bool) -> String {
        match self {
            ServerError::Hub(ex) => ex.message.clone(),
            _ if enable_detailed_errors => self.to_string(),
            _ => "An unexpected error occurred invoking hub method on the server.".to_string(),
        }
    }
}
