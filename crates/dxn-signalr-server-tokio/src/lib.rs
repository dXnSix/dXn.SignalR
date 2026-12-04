//! Native Tokio/Hyper/Axum HTTP Connections and SignalR transports host.
//!
//! `dxn-signalr-server-tokio` implements the full ASP.NET Core `Microsoft.AspNetCore.Http.Connections`
//! and `Microsoft.AspNetCore.SignalR` HTTP host stack on top of [`dxn_signalr_server`]:
//!
//! - [`HttpConnectionDispatcher`] and [`HttpConnectionDispatcherOptions`] (with exact upstream
//!   defaults).
//! - [`HttpConnectionManager`] and [`HttpConnectionContext`] (connection reservation, heartbeat
//!   scanning, disconnect timeouts, auth expiration, and graceful shutdown).
//! - [`NegotiateHandler`] (`POST /negotiate` v0/v1, `useStatefulReconnect`, `tokenLifetimeSeconds`)
//!   and [`RefreshHandler`] (`POST /refresh`).
//! - Full transports: [`WebSocketsTransport`], [`ServerSentEventsTransport`], and
//!   [`LongPollingTransport`].
//! - Axum router integration via [`SignalRRouterExt`] (`map_hub`, `map_connection_handler`) and
//!   [`EndpointRouteRegistry`].

#![warn(missing_docs)]

pub mod auth;
pub mod axum;
pub mod dispatcher;
pub mod manager;
pub mod negotiate;
pub mod options;
pub mod refresh;
pub mod transports;

pub use dxn_signalr_protocol as protocol;
pub use dxn_signalr_server as server;

pub use auth::{compute_user_identity_key, principals_match_default, UserIdentityKey};
#[cfg(feature = "axum")]
pub use axum::SignalRRouterExt;
pub use axum::{EndpointRouteRegistry, MappedEndpoint};
pub use dispatcher::{DispatchRequest, DispatchResponse, HttpConnectionDispatcher};
pub use manager::{
    ConnectionMetricsSnapshot, HttpConnectionContext, HttpConnectionManager, HttpConnectionStatus,
};
pub use negotiate::NegotiateHandler;
pub use options::{
    ConnectionOptions, HttpConnectionDispatcherOptions, LongPollingOptions, SubProtocolSelector,
    WebSocketOptions, DEFAULT_APPLICATION_MAX_BUFFER_SIZE, DEFAULT_DISCONNECT_TIMEOUT,
    DEFAULT_LONG_POLLING_POLL_TIMEOUT, DEFAULT_TRANSPORT_MAX_BUFFER_SIZE,
    DEFAULT_TRANSPORT_SEND_TIMEOUT, DEFAULT_WEBSOCKET_CLOSE_TIMEOUT,
};
pub use refresh::{RefreshHandler, RefreshHttpResponse, HEADER_CONNECTION_TOKEN};
pub use transports::{
    format_sse_message, format_sse_segments, is_sse_request, DefaultTransportFactory,
    LongPollingTransport, ServerSentEventsTransport, WebSocketMessageKind, WebSocketsTransport,
};
