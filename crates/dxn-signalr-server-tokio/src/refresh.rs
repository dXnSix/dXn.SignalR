//! `POST /<hub>/refresh` authentication refresh endpoint handler (`RefreshHandler`).

use dxn_signalr_server::{ClaimsPrincipal, ServerError};

use crate::{manager::HttpConnectionManager, options::HttpConnectionDispatcherOptions};

/// HTTP header carrying the SignalR connection token for `POST /refresh`.
pub const HEADER_CONNECTION_TOKEN: &str = "X-SignalR-Connection-Token";

/// Handles `POST /<hub>/refresh` requests, updating a connection's principal and expiration.
#[derive(Debug, Default, Clone, Copy)]
pub struct RefreshHandler;

/// Result returned by [`RefreshHandler::handle_refresh`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RefreshHttpResponse {
    /// HTTP status code (`200`, `400`, `403`, `404`, `405`).
    pub status: u16,
    /// Optional JSON response body (e.g. `{"tokenLifetimeSeconds": 300}`).
    pub body: Vec<u8>,
}

impl RefreshHandler {
    /// Executes a `POST /refresh` request (or rejects non-POST with `405 Method Not Allowed`).
    pub async fn handle_refresh(
        _manager: &HttpConnectionManager,
        _endpoint_key: &str,
        _options: &HttpConnectionDispatcherOptions,
        _method: &str,
        _header_connection_token: Option<&str>,
        _query_connection_token: Option<&str>,
        _incoming_user: Option<ClaimsPrincipal>,
        _authenticate_result_present: bool,
        _now_ms: i64,
    ) -> Result<RefreshHttpResponse, ServerError> {
        todo!("Wave 2 (server-tokio): RefreshHandler::handle_refresh")
    }
}
