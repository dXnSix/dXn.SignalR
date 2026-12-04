//! Native Tokio SignalR server transports (WebSockets, Server-Sent Events, Long Polling) and
//! transport factory.

pub mod long_polling;
pub mod sse;
pub mod websockets;

use dxn_signalr_protocol::{TransferFormat, TransportKind, Transports};
use dxn_signalr_server::ServerError;

pub use long_polling::LongPollingTransport;
pub use sse::{format_sse_message, format_sse_segments, is_sse_request, ServerSentEventsTransport};
pub use websockets::{WebSocketMessageKind, WebSocketsTransport};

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
        let _ = (requested_transports, has_http_client, websockets_supported);
        todo!("Wave 2 (server-tokio): DefaultTransportFactory::new")
    }

    /// Selects the highest-priority transport available from `available_transports` matching
    /// `requested_format`.
    pub fn create_transport(
        &self,
        _available_transports: Transports,
        _requested_format: TransferFormat,
    ) -> Result<TransportKind, ServerError> {
        let _ = (
            self.requested_transports,
            self.has_http_client,
            self.websockets_supported,
        );
        todo!("Wave 2 (server-tokio): DefaultTransportFactory::create_transport")
    }
}
