//! Native Tokio SignalR server transports (WebSockets, Server-Sent Events, Long Polling) and
//! transport factory.

pub mod long_polling;
pub mod sse;
pub mod websockets;

use dxn_signalr_protocol::{TransferFormat, TransportKind, Transports};
use dxn_signalr_server::ServerError;

pub use long_polling::{LongPollingResponse, LongPollingTransport};
pub use sse::{
    format_sse_message, format_sse_segments, is_sse_request, ServerSentEventsTransport,
    SSE_CONTENT_TYPE, SSE_INITIAL_MESSAGE,
};
pub use websockets::{
    compute_websocket_accept_key, is_websocket_upgrade_headers, WebSocketMessageKind,
    WebSocketsTransport,
};

/// Client/server transport selection helper matching ASP.NET Core's `DefaultTransportFactory`.
#[derive(Debug, Clone)]
pub struct DefaultTransportFactory {
    requested_transports: Transports,
    has_http_client: bool,
    websockets_supported: bool,
}

impl DefaultTransportFactory {
    /// Creates a [`DefaultTransportFactory`], rejecting invalid combinations (e.g. non-WebSockets
    /// transports requested without an HTTP client).
    pub fn new(
        requested_transports: Transports,
        has_http_client: bool,
        websockets_supported: bool,
    ) -> Result<Self, ServerError> {
        let needs_http = requested_transports.contains(TransportKind::ServerSentEvents)
            || requested_transports.contains(TransportKind::LongPolling);
        if !has_http_client && needs_http {
            return Err(ServerError::ArgumentNull("http_client"));
        }
        Ok(Self {
            requested_transports,
            has_http_client,
            websockets_supported,
        })
    }

    /// Returns whether an HTTP client is available for SSE/Long Polling.
    pub fn has_http_client(&self) -> bool {
        self.has_http_client
    }

    /// Selects the highest-priority transport available from `available_transports` matching
    /// `requested_format`.
    pub fn create_transport(
        &self,
        available_transports: Transports,
        requested_format: TransferFormat,
    ) -> Result<TransportKind, ServerError> {
        if self.websockets_supported
            && self
                .requested_transports
                .contains(TransportKind::WebSockets)
            && available_transports.contains(TransportKind::WebSockets)
        {
            return Ok(TransportKind::WebSockets);
        }

        if self
            .requested_transports
            .contains(TransportKind::ServerSentEvents)
            && available_transports.contains(TransportKind::ServerSentEvents)
            && requested_format == TransferFormat::Text
        {
            return Ok(TransportKind::ServerSentEvents);
        }

        if self
            .requested_transports
            .contains(TransportKind::LongPolling)
            && available_transports.contains(TransportKind::LongPolling)
        {
            return Ok(TransportKind::LongPolling);
        }

        Err(ServerError::InvalidOperation(
            "No requested transports available on the server.".to_string(),
        ))
    }
}
