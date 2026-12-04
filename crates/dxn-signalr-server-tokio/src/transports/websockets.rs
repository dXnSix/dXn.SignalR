//! WebSockets server transport (HTTP/1.1 Upgrade + HTTP/2 Extended CONNECT RFC 8441),
//! matching ASP.NET Core's `WebSocketsServerTransport`.

use std::time::Duration;

use dxn_signalr_protocol::TransferFormat;
use dxn_signalr_server::ServerError;

use crate::options::WebSocketOptions;

/// WebSocket wire frame type selected from [`TransferFormat`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WebSocketMessageKind {
    /// UTF-8 text WebSocket frame.
    Text,
    /// Binary WebSocket frame.
    Binary,
}

/// Server-side WebSockets transport driver.
#[derive(Debug, Clone)]
pub struct WebSocketsTransport {
    options: WebSocketOptions,
}

impl Default for WebSocketsTransport {
    fn default() -> Self {
        Self::new(WebSocketOptions::default())
    }
}

impl WebSocketsTransport {
    /// Creates a new [`WebSocketsTransport`] with `options`.
    pub fn new(options: WebSocketOptions) -> Self {
        Self { options }
    }

    /// Returns the configured WebSocket close timeout.
    pub fn close_timeout(&self) -> Duration {
        self.options.close_timeout
    }

    /// Resolves the WebSocket frame type for a negotiated [`TransferFormat`].
    pub fn message_kind_for_format(format: TransferFormat) -> WebSocketMessageKind {
        match format {
            TransferFormat::Text => WebSocketMessageKind::Text,
            TransferFormat::Binary => WebSocketMessageKind::Binary,
        }
    }

    /// Invokes the configured `sub_protocol_selector`, if any.
    pub fn select_sub_protocol(&self, _offered: &[String]) -> Option<String> {
        todo!("Wave 2 (server-tokio): WebSocketsTransport::select_sub_protocol")
    }

    /// Validates that `format` is supported by WebSockets (`Text` or `Binary`).
    pub fn validate_transfer_format(&self, _format: TransferFormat) -> Result<(), ServerError> {
        todo!("Wave 2 (server-tokio): WebSocketsTransport::validate_transfer_format")
    }
}
