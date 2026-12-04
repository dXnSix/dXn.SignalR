//! Axum/Hyper routing adapters (`SignalRRouterExt::map_hub`, `map_connection_handler`) and
//! endpoint metadata models matching `MapConnectionHandlerTests` and `MapSignalRTests`.

use std::sync::Arc;

use dxn_signalr_server::{
    AuthorizationMetadata, ConnectionHandler, HubConnectionHandler, ServerError,
};

use crate::{dispatcher::HttpConnectionDispatcher, options::HttpConnectionDispatcherOptions};

/// Metadata attached to a mapped SignalR endpoint (negotiate, refresh, hub, auth, CORS, timeout).
#[derive(Debug, Clone)]
pub struct MappedEndpoint {
    /// Route pattern (e.g. `"/hub"`, `"/hub/negotiate"`, `"/hub/refresh"`).
    pub pattern: String,
    /// Whether this endpoint carries `NegotiateMetadata`.
    pub is_negotiate: bool,
    /// Whether this endpoint carries `AuthenticationRefreshMetadata`.
    pub is_authentication_refresh: bool,
    /// Whether request timeouts are disabled on this endpoint.
    pub disable_request_timeout: bool,
    /// Optional hub logical name (`HubMetadata`).
    pub hub_name: Option<String>,
    /// Collected authorization metadata (hub/endpoint attributes + options + conventions).
    pub authorization: Vec<AuthorizationMetadata>,
    /// Optional CORS policy name attached to this endpoint.
    pub cors_policy: Option<String>,
    /// Snapshot of dispatcher options attached to negotiate metadata.
    pub options: HttpConnectionDispatcherOptions,
}

/// Collection of mapped endpoints produced by [`EndpointRouteRegistry::map_connection_handler`] or
/// [`EndpointRouteRegistry::map_hub`].
#[derive(Debug, Default, Clone)]
pub struct EndpointRouteRegistry {
    endpoints: Vec<MappedEndpoint>,
    signalr_registered: bool,
}

impl EndpointRouteRegistry {
    /// Creates a new registry with SignalR services registered (`AddSignalR`).
    pub fn with_signalr() -> Self {
        Self {
            endpoints: Vec::new(),
            signalr_registered: true,
        }
    }

    /// Creates a registry WITHOUT SignalR services registered (for testing
    /// `MapSignalRTests.NotAddingSignalRServiceThrows`).
    pub fn without_signalr() -> Self {
        Self {
            endpoints: Vec::new(),
            signalr_registered: false,
        }
    }

    /// Maps a generic [`ConnectionHandler`] at `pattern`, registering `<pattern>` and
    /// `<pattern>/negotiate` (plus `<pattern>/refresh` when `enable_authentication_refresh` is
    /// enabled).
    pub fn map_connection_handler(
        &mut self,
        _pattern: &str,
        _handler: Arc<dyn ConnectionHandler>,
        _endpoint_auth: Vec<AuthorizationMetadata>,
        _options: HttpConnectionDispatcherOptions,
    ) -> Result<&mut [MappedEndpoint], ServerError> {
        let _ = (&self.endpoints, self.signalr_registered);
        todo!("Wave 2 (server-tokio): EndpointRouteRegistry::map_connection_handler")
    }

    /// Maps a [`HubConnectionHandler`] at `pattern`, validating SignalR service registration and
    /// attaching `HubMetadata` and hub authorization metadata.
    pub fn map_hub(
        &mut self,
        _pattern: &str,
        _handler: Arc<HubConnectionHandler>,
        _options: HttpConnectionDispatcherOptions,
    ) -> Result<&mut [MappedEndpoint], ServerError> {
        todo!("Wave 2 (server-tokio): EndpointRouteRegistry::map_hub")
    }

    /// Returns all currently mapped endpoints.
    pub fn endpoints(&self) -> &[MappedEndpoint] {
        &self.endpoints
    }
}

/// Extension trait mounting SignalR hubs and connection handlers onto an `axum::Router`.
#[cfg(feature = "axum")]
pub trait SignalRRouterExt: Sized {
    /// Mounts a SignalR hub at `pattern` (serving `<pattern>`, `<pattern>/negotiate`, and
    /// optionally `<pattern>/refresh`).
    fn map_hub(
        self,
        pattern: &str,
        dispatcher: Arc<HttpConnectionDispatcher>,
        handler: Arc<HubConnectionHandler>,
        options: HttpConnectionDispatcherOptions,
    ) -> Self;

    /// Mounts any [`ConnectionHandler`] at `pattern`.
    fn map_connection_handler(
        self,
        pattern: &str,
        dispatcher: Arc<HttpConnectionDispatcher>,
        handler: Arc<dyn ConnectionHandler>,
        options: HttpConnectionDispatcherOptions,
    ) -> Self;
}

#[cfg(feature = "axum")]
impl SignalRRouterExt for axum::Router {
    fn map_hub(
        self,
        pattern: &str,
        dispatcher: Arc<HttpConnectionDispatcher>,
        handler: Arc<HubConnectionHandler>,
        options: HttpConnectionDispatcherOptions,
    ) -> Self {
        self.map_connection_handler(pattern, dispatcher, handler, options)
    }

    fn map_connection_handler(
        self,
        _pattern: &str,
        _dispatcher: Arc<HttpConnectionDispatcher>,
        _handler: Arc<dyn ConnectionHandler>,
        _options: HttpConnectionDispatcherOptions,
    ) -> Self {
        todo!("Wave 2 (server-tokio): SignalRRouterExt::map_connection_handler")
    }
}
