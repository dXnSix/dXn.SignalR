//! HTTP connection lifecycle manager (`HttpConnectionManager`) and transport-level
//! `HttpConnectionContext`, matching ASP.NET Core's `HttpConnectionManager`.

use std::{
    collections::HashMap,
    sync::{Arc, Mutex, RwLock},
};

use dxn_signalr_protocol::{TransferFormat, TransportKind};
use dxn_signalr_server::{
    CancellationToken, CancellationTokenSource, ClaimsPrincipal, Clock,
    ConnectionAuthenticationRefreshFeature, FeatureCollection, ServerError, SystemClock,
};

use crate::options::ConnectionOptions;

/// Lifecycle state of a managed HTTP connection.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HttpConnectionStatus {
    /// Currently attached to an active HTTP/WebSocket/SSE/LongPolling request.
    Active,
    /// Between Long Polling requests or awaiting initial connect after `/negotiate`.
    Inactive,
    /// Permanently disposed; subsequent requests return `404 Not Found`.
    Disposed,
}

/// Metrics snapshot exposed by [`HttpConnectionManager`] (mirrors ASP.NET Core `HttpConnectionsMetrics`).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ConnectionMetricsSnapshot {
    /// Currently active connections.
    pub current_connections: u64,
    /// Total connections started since metrics listener attached.
    pub total_started: u64,
    /// Total connections stopped since metrics listener attached.
    pub total_stopped: u64,
}

/// Transport-level connection state owned by [`HttpConnectionManager`].
pub struct HttpConnectionContext {
    /// Public connection ID (exposed to hubs and logs).
    pub connection_id: String,
    /// Secret connection token used in `?id=` (equals `connection_id` for negotiate v0, distinct
    /// for negotiate v1).
    pub connection_token: String,
    /// Endpoint key that negotiated this connection (prevents cross-endpoint token reuse).
    pub endpoint_key: String,
    /// Negotiate version (`0` or `1`).
    pub negotiate_version: u8,
    /// Whether stateful reconnect was negotiated.
    pub use_stateful_reconnect: bool,
    status: Mutex<HttpConnectionStatus>,
    transport_type: Mutex<Option<TransportKind>>,
    transfer_format: Mutex<TransferFormat>,
    user: RwLock<Option<ClaimsPrincipal>>,
    auth_expiration_ms: Mutex<Option<i64>>,
    last_seen_ms: Mutex<i64>,
    features: Arc<FeatureCollection>,
    auth_refresh_feature: ConnectionAuthenticationRefreshFeature,
    aborted: CancellationTokenSource,
    closed_requested: CancellationTokenSource,
}

impl std::fmt::Debug for HttpConnectionContext {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HttpConnectionContext")
            .field("connection_id", &self.connection_id)
            .field("negotiate_version", &self.negotiate_version)
            .finish()
    }
}

impl HttpConnectionContext {
    /// Creates a new [`HttpConnectionContext`].
    pub fn new(
        connection_id: String,
        connection_token: String,
        endpoint_key: String,
        negotiate_version: u8,
        now_ms: i64,
    ) -> Self {
        let features = Arc::new(FeatureCollection::new());
        let auth_refresh_feature = ConnectionAuthenticationRefreshFeature::new();
        features.set(auth_refresh_feature.clone());
        Self {
            connection_id,
            connection_token,
            endpoint_key,
            negotiate_version,
            use_stateful_reconnect: false,
            status: Mutex::new(HttpConnectionStatus::Inactive),
            transport_type: Mutex::new(None),
            transfer_format: Mutex::new(TransferFormat::Text),
            user: RwLock::new(None),
            auth_expiration_ms: Mutex::new(None),
            last_seen_ms: Mutex::new(now_ms),
            features,
            auth_refresh_feature,
            aborted: CancellationTokenSource::new(),
            closed_requested: CancellationTokenSource::new(),
        }
    }

    /// Returns the current [`HttpConnectionStatus`].
    pub fn status(&self) -> HttpConnectionStatus {
        self.status
            .lock()
            .map(|g| *g)
            .unwrap_or(HttpConnectionStatus::Disposed)
    }

    /// Sets the [`HttpConnectionStatus`].
    pub fn set_status(&self, status: HttpConnectionStatus) {
        if let Ok(mut g) = self.status.lock() {
            *g = status;
        }
    }

    /// Returns the active [`TransportKind`], if assigned.
    pub fn transport_type(&self) -> Option<TransportKind> {
        self.transport_type.lock().ok().and_then(|g| *g)
    }

    /// Sets the active [`TransportKind`].
    pub fn set_transport_type(&self, kind: TransportKind) {
        if let Ok(mut g) = self.transport_type.lock() {
            *g = Some(kind);
        }
    }

    /// Returns the negotiated [`TransferFormat`].
    pub fn transfer_format(&self) -> TransferFormat {
        self.transfer_format
            .lock()
            .map(|g| *g)
            .unwrap_or(TransferFormat::Text)
    }

    /// Sets the negotiated [`TransferFormat`].
    pub fn set_transfer_format(&self, format: TransferFormat) {
        if let Ok(mut g) = self.transfer_format.lock() {
            *g = format;
        }
    }

    /// Returns the bound [`ClaimsPrincipal`], if any.
    pub fn user(&self) -> Option<ClaimsPrincipal> {
        self.user.read().ok().and_then(|g| g.clone())
    }

    /// Sets the bound [`ClaimsPrincipal`] directly.
    pub fn set_user(&self, user: Option<ClaimsPrincipal>) {
        if let Ok(mut g) = self.user.write() {
            *g = user;
        }
    }

    /// Returns the current authentication expiration in epoch milliseconds, if any.
    pub fn authentication_expiration_ms(&self) -> Option<i64> {
        self.auth_expiration_ms.lock().ok().and_then(|g| *g)
    }

    /// Updates the authentication expiration in epoch milliseconds.
    pub fn set_authentication_expiration_ms(&self, expires_ms: Option<i64>) {
        if let Ok(mut g) = self.auth_expiration_ms.lock() {
            *g = expires_ms;
        }
    }

    /// Updates the connection's user principal and expiration atomically, running validation and
    /// post-refresh callbacks (matching ASP.NET Core `HttpConnectionContext.UpdateUserAsync`).
    pub async fn update_user(
        &self,
        _new_user: ClaimsPrincipal,
        _new_expiration_ms: Option<i64>,
    ) -> Result<bool, ServerError> {
        todo!("Wave 2 (server-tokio): HttpConnectionContext::update_user")
    }

    /// Returns the connection's [`FeatureCollection`].
    pub fn features(&self) -> &Arc<FeatureCollection> {
        &self.features
    }

    /// Returns the [`ConnectionAuthenticationRefreshFeature`] bound to this connection.
    pub fn auth_refresh_feature(&self) -> &ConnectionAuthenticationRefreshFeature {
        &self.auth_refresh_feature
    }

    /// Returns the connection-aborted [`CancellationToken`].
    pub fn connection_aborted(&self) -> CancellationToken {
        self.aborted.token()
    }

    /// Returns the connection-closed-requested [`CancellationToken`] (triggered on auth expiration).
    pub fn connection_closed_requested(&self) -> CancellationToken {
        self.closed_requested.token()
    }

    /// Marks the connection aborted.
    pub fn abort(&self) {
        self.aborted.cancel();
    }

    /// Triggers graceful close request (e.g. on auth expiration).
    pub fn request_close(&self) {
        self.closed_requested.cancel();
    }

    /// Returns the last-seen activity timestamp in epoch milliseconds.
    pub fn last_seen_ms(&self) -> i64 {
        self.last_seen_ms.lock().map(|g| *g).unwrap_or(0)
    }

    /// Updates the last-seen timestamp.
    pub fn touch(&self, now_ms: i64) {
        if let Ok(mut g) = self.last_seen_ms.lock() {
            *g = now_ms;
        }
    }
}

/// Manages active and inactive HTTP connections, heartbeat scanning, disconnect timeouts, and
/// graceful shutdown (ASP.NET Core `HttpConnectionManager`).
pub struct HttpConnectionManager {
    connections: RwLock<HashMap<String, Arc<HttpConnectionContext>>>,
    options: ConnectionOptions,
    clock: Arc<dyn Clock>,
}

impl Default for HttpConnectionManager {
    fn default() -> Self {
        Self::new(ConnectionOptions::default(), Arc::new(SystemClock))
    }
}

impl HttpConnectionManager {
    /// Creates a new [`HttpConnectionManager`].
    pub fn new(options: ConnectionOptions, clock: Arc<dyn Clock>) -> Self {
        Self {
            connections: RwLock::new(HashMap::new()),
            options,
            clock,
        }
    }

    /// Returns the configured [`ConnectionOptions`].
    pub fn options(&self) -> &ConnectionOptions {
        &self.options
    }

    /// Reserves and registers a new connection for `negotiate_version` (`0` or `1`) on
    /// `endpoint_key`.
    pub fn create_connection(
        &self,
        _negotiate_version: u8,
        _endpoint_key: &str,
    ) -> Arc<HttpConnectionContext> {
        let _ = (&self.connections, &self.clock);
        todo!("Wave 2 (server-tokio): HttpConnectionManager::create_connection")
    }

    /// Registers an explicitly constructed [`HttpConnectionContext`].
    pub fn add_connection(&self, _connection: Arc<HttpConnectionContext>) {
        todo!("Wave 2 (server-tokio): HttpConnectionManager::add_connection")
    }

    /// Looks up a connection by its transport token (`?id=`).
    pub fn try_get_connection(&self, _token: &str) -> Option<Arc<HttpConnectionContext>> {
        todo!("Wave 2 (server-tokio): HttpConnectionManager::try_get_connection")
    }

    /// Removes a connection by its transport token.
    pub fn remove_connection(&self, _token: &str) -> Option<Arc<HttpConnectionContext>> {
        todo!("Wave 2 (server-tokio): HttpConnectionManager::remove_connection")
    }

    /// Disposes a connection (idempotent; concurrent callers await the same disposal).
    pub async fn dispose_and_remove(
        &self,
        _connection: &Arc<HttpConnectionContext>,
        _close_gracefully: bool,
    ) -> Result<(), ServerError> {
        todo!("Wave 2 (server-tokio): HttpConnectionManager::dispose_and_remove")
    }

    /// Closes and disposes all managed connections (on application shutdown).
    pub async fn close_connections(&self) -> Result<(), ServerError> {
        todo!("Wave 2 (server-tokio): HttpConnectionManager::close_connections")
    }

    /// Runs a single heartbeat scan pass, disposing timed-out inactive connections and requesting
    /// close on connections whose authentication has expired.
    pub async fn scan(&self) -> Result<(), ServerError> {
        todo!("Wave 2 (server-tokio): HttpConnectionManager::scan")
    }

    /// Returns current connection metrics.
    pub fn metrics(&self) -> ConnectionMetricsSnapshot {
        todo!("Wave 2 (server-tokio): HttpConnectionManager::metrics")
    }
}
