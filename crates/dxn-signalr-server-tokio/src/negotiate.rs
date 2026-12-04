//! `/negotiate` endpoint handler (`NegotiateHandler`).

use dxn_signalr_protocol::{NegotiatePayload, TransferFormat, TransportKind};
use dxn_signalr_server::ServerError;

use crate::{
    manager::{HttpConnectionContext, HttpConnectionManager},
    options::HttpConnectionDispatcherOptions,
};

/// Handles `POST /<hub>/negotiate` requests, producing ASP.NET Core SignalR v0/v1 JSON responses.
#[derive(Debug, Default, Clone, Copy)]
pub struct NegotiateHandler;

impl NegotiateHandler {
    /// Builds a [`NegotiatePayload`] for a newly reserved connection, filtering transports by
    /// `options` and optionally advertising `useStatefulReconnect` and `tokenLifetimeSeconds`.
    pub fn build_response(
        _connection: &HttpConnectionContext,
        _options: &HttpConnectionDispatcherOptions,
        _requested_version: u8,
        _client_requested_stateful_reconnect: bool,
        _now_ms: i64,
    ) -> Result<NegotiatePayload, ServerError> {
        todo!("Wave 2 (server-tokio): NegotiateHandler::build_response")
    }

    /// Executes a complete `/negotiate` request against `manager`.
    pub fn handle_negotiate(
        _manager: &HttpConnectionManager,
        _endpoint_key: &str,
        _options: &HttpConnectionDispatcherOptions,
        _negotiate_version_query: Option<&str>,
        _use_stateful_reconnect: bool,
        _user: Option<dxn_signalr_server::ClaimsPrincipal>,
        _now_ms: i64,
    ) -> Result<(u16, Vec<u8>), ServerError> {
        todo!("Wave 2 (server-tokio): NegotiateHandler::handle_negotiate")
    }

    /// Returns the supported [`TransferFormat`]s for `transport`.
    pub fn supported_transfer_formats(transport: TransportKind) -> Vec<TransferFormat> {
        match transport {
            TransportKind::WebSockets | TransportKind::LongPolling => {
                vec![TransferFormat::Text, TransferFormat::Binary]
            }
            TransportKind::ServerSentEvents => vec![TransferFormat::Text],
            _ => Vec::new(),
        }
    }
}
