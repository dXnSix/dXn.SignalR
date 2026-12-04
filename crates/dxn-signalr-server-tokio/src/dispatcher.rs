//! Core HTTP connection dispatcher (`HttpConnectionDispatcher`) routing negotiate, refresh,
//! WebSockets, Server-Sent Events, Long Polling (`GET`/`POST`/`DELETE`), and stateful reconnect.

use std::{collections::BTreeMap, sync::Arc};

use dxn_signalr_server::{ClaimsPrincipal, ConnectionHandler, ServerError};

use crate::{manager::HttpConnectionManager, options::HttpConnectionDispatcherOptions};

/// Runtime-independent HTTP request representation consumed by [`HttpConnectionDispatcher`],
/// allowing both Axum/Hyper adapters and fast in-process unit tests.
#[derive(Debug, Clone, Default)]
pub struct DispatchRequest {
    /// HTTP method (`"GET"`, `"POST"`, `"DELETE"`, etc.).
    pub method: String,
    /// Endpoint key / route path (e.g. `"/hub"`).
    pub endpoint_key: String,
    /// Request path (e.g. `"/hub"`, `"/hub/negotiate"`, `"/hub/refresh"`).
    pub path: String,
    /// Parsed query string parameters.
    pub query: BTreeMap<String, String>,
    /// Case-insensitive HTTP headers.
    pub headers: BTreeMap<String, String>,
    /// Optional request body bytes.
    pub body: Vec<u8>,
    /// Whether this request is a WebSocket upgrade request.
    pub is_websocket_request: bool,
    /// Authenticated or anonymous principal for this request.
    pub user: Option<ClaimsPrincipal>,
    /// Whether an authentication result feature is present on the HTTP request.
    pub has_authenticate_result: bool,
}

/// HTTP response produced by [`HttpConnectionDispatcher`].
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct DispatchResponse {
    /// HTTP status code (`200`, `204`, `400`, `403`, `404`, `405`, `409`, `500`, etc.).
    pub status: u16,
    /// Response headers.
    pub headers: BTreeMap<String, String>,
    /// Response body bytes.
    pub body: Vec<u8>,
    /// Whether response buffering was disabled (required for SSE).
    pub buffering_disabled: bool,
    /// Whether request timeout was disabled for this long-running connection.
    pub request_timeout_disabled: bool,
}

/// Routes SignalR HTTP transport requests to the appropriate transport and [`ConnectionHandler`]
/// (ASP.NET Core `HttpConnectionDispatcher`).
pub struct HttpConnectionDispatcher {
    manager: Arc<HttpConnectionManager>,
}

impl HttpConnectionDispatcher {
    /// Creates a new [`HttpConnectionDispatcher`] backed by `manager`.
    pub fn new(manager: Arc<HttpConnectionManager>) -> Self {
        Self { manager }
    }

    /// Returns the underlying [`HttpConnectionManager`].
    pub fn manager(&self) -> &Arc<HttpConnectionManager> {
        &self.manager
    }

    /// Dispatches a `/negotiate` request.
    pub async fn execute_negotiate(
        &self,
        _request: DispatchRequest,
        _options: &HttpConnectionDispatcherOptions,
    ) -> Result<DispatchResponse, ServerError> {
        todo!("Wave 2 (server-tokio): HttpConnectionDispatcher::execute_negotiate")
    }

    /// Dispatches a `/refresh` request.
    pub async fn execute_refresh(
        &self,
        _request: DispatchRequest,
        _options: &HttpConnectionDispatcherOptions,
    ) -> Result<DispatchResponse, ServerError> {
        todo!("Wave 2 (server-tokio): HttpConnectionDispatcher::execute_refresh")
    }

    /// Dispatches a transport request (`GET` WS/SSE/LP, `POST` send, `DELETE` terminate) to
    /// `handler`.
    pub async fn execute(
        &self,
        _request: DispatchRequest,
        _options: &HttpConnectionDispatcherOptions,
        _handler: Arc<dyn ConnectionHandler>,
    ) -> Result<DispatchResponse, ServerError> {
        todo!("Wave 2 (server-tokio): HttpConnectionDispatcher::execute")
    }
}
