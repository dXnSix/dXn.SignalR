//! HTTP connection lifecycle manager (`HttpConnectionManager`) and transport-level
//! `HttpConnectionContext`, matching ASP.NET Core's `HttpConnectionManager`.

use std::{
    collections::HashMap,
    sync::{
        atomic::{AtomicBool, AtomicU64, Ordering},
        Arc, Mutex, RwLock,
    },
    time::Duration,
};

use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine as _};
use dxn_signalr_protocol::{BoxFuture, TransferFormat, TransportKind};
use dxn_signalr_server::{
    AuthenticationRefreshCallback, AuthenticationRefreshContext, CancellationToken,
    CancellationTokenSource, ClaimsPrincipal, Clock, ConnectionAuthenticationRefreshFeature,
    ConnectionHandler, FeatureCollection, FrameSink, RawFrame, ServerError,
    StatefulReconnectFeature, SystemClock, TransportConnectionContext,
};
use futures_channel::mpsc;
use futures_util::SinkExt;
use tokio::sync::{Notify, Semaphore};

use crate::{
    auth::{principals_match_default, UserIdentitySnapshot},
    options::{
        ConnectionOptions, HttpConnectionDispatcherOptions, DEFAULT_APPLICATION_MAX_BUFFER_SIZE,
        DEFAULT_TRANSPORT_MAX_BUFFER_SIZE, DEFAULT_TRANSPORT_SEND_TIMEOUT,
    },
};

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

/// Result of attempting to bind or transition a transport on an [`HttpConnectionContext`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SetTransportState {
    /// Transport bound or reconnect permitted.
    Success,
    /// Connection is already active on a non-reconnectable streaming transport.
    AlreadyActive,
    /// Client attempted to switch transports mid-connection.
    CannotChange,
}

/// Result of a two-phase [`HttpConnectionContext::update_user_with_policy`] attempt.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UserUpdateResult {
    /// Principal and expiration were updated and post-refresh callbacks invoked.
    Updated,
    /// Candidate token was older than the currently applied token, or raced a concurrent update.
    Stale,
    /// Rejected by the connection's `OnAuthenticationRefresh` policy or default identity match.
    Rejected,
    /// Rejected by `HttpConnectionDispatcherOptions::on_authentication_refresh`.
    AdditionalPolicyRejected,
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

/// Swappable outbound frame sink implementing [`FrameSink`] for a managed HTTP connection.
///
/// Supports backpressure via a bounded channel and atomic pipe swap during Stateful Reconnect.
struct ConnectionFrameSink {
    sender: RwLock<Option<mpsc::Sender<RawFrame>>>,
    max_buffer_bytes: usize,
    buffered_bytes: Arc<AtomicU64>,
    closed: AtomicBool,
    close_code: Mutex<Option<(u16, String)>>,
    close_notify: Notify,
}

impl ConnectionFrameSink {
    fn new(
        sender: mpsc::Sender<RawFrame>,
        max_buffer_bytes: usize,
        buffered_bytes: Arc<AtomicU64>,
    ) -> Self {
        Self {
            sender: RwLock::new(Some(sender)),
            max_buffer_bytes,
            buffered_bytes,
            closed: AtomicBool::new(false),
            close_code: Mutex::new(None),
            close_notify: Notify::new(),
        }
    }

    fn swap_sender(&self, new_sender: mpsc::Sender<RawFrame>) {
        if let Ok(mut guard) = self.sender.write() {
            *guard = Some(new_sender);
        }
        self.buffered_bytes.store(0, Ordering::SeqCst);
    }

    fn complete_output(&self) {
        if let Ok(mut guard) = self.sender.write() {
            *guard = None;
        }
        self.close_notify.notify_waiters();
    }

    fn close_info(&self) -> Option<(u16, String)> {
        self.close_code.lock().ok().and_then(|g| g.clone())
    }

    fn record_close(&self, code: u16, reason: String) {
        self.closed.store(true, Ordering::SeqCst);
        if let Ok(mut guard) = self.close_code.lock() {
            if guard.is_none() {
                *guard = Some((code, reason));
            }
        }
    }

    fn is_output_closed(&self) -> bool {
        self.sender.read().map(|g| g.is_none()).unwrap_or(true)
    }
}

impl FrameSink for ConnectionFrameSink {
    fn send_frame<'a>(&'a self, frame: RawFrame) -> BoxFuture<'a, Result<(), ServerError>> {
        Box::pin(async move {
            if self.closed.load(Ordering::SeqCst) {
                return Err(ServerError::ConnectionClosed(
                    "transport sink closed".to_string(),
                ));
            }
            let frame_len = frame.as_bytes().len() as u64;
            if self.max_buffer_bytes > 0 {
                // Soft backpressure wait if currently over buffer threshold is handled by the
                // bounded channel; record in-flight bytes for threshold observability.
                self.buffered_bytes.fetch_add(frame_len, Ordering::SeqCst);
            }
            let tx = self.sender.read().ok().and_then(|g| g.clone());
            let Some(mut tx) = tx else {
                self.buffered_bytes.fetch_sub(
                    frame_len.min(self.buffered_bytes.load(Ordering::SeqCst)),
                    Ordering::SeqCst,
                );
                return Err(ServerError::ConnectionClosed(
                    "transport output closed".to_string(),
                ));
            };
            if tx.send(frame).await.is_err() {
                self.buffered_bytes.fetch_sub(
                    frame_len.min(self.buffered_bytes.load(Ordering::SeqCst)),
                    Ordering::SeqCst,
                );
                return Err(ServerError::ConnectionClosed(
                    "transport receiver dropped".to_string(),
                ));
            }
            Ok(())
        })
    }

    fn close<'a>(&'a self, code: u16, reason: &'a str) -> BoxFuture<'a, Result<(), ServerError>> {
        let reason_owned = reason.to_string();
        Box::pin(async move {
            self.closed.store(true, Ordering::SeqCst);
            if let Ok(mut guard) = self.close_code.lock() {
                *guard = Some((code, reason_owned));
            }
            self.complete_output();
            Ok(())
        })
    }
}

struct UserState {
    user: Option<ClaimsPrincipal>,
    negotiated_user: Option<ClaimsPrincipal>,
    negotiated_user_identity: Option<UserIdentitySnapshot>,
    has_negotiated_user: bool,
    auth_expiration_ms: Option<i64>,
    user_version: u64,
}

struct SendTimeoutState {
    active: bool,
    started_at_ms: i64,
    cts: Option<CancellationTokenSource>,
}

struct PollState {
    active_cancel: Option<CancellationTokenSource>,
    previous_done: Option<tokio::sync::watch::Receiver<bool>>,
}

struct DisposeState {
    started: bool,
    completed: bool,
    error: Option<String>,
    notify: Arc<Notify>,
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
    stateful_reconnect_active: Arc<AtomicBool>,
    status: Mutex<HttpConnectionStatus>,
    transport_type: Mutex<Option<TransportKind>>,
    transfer_format: Mutex<TransferFormat>,
    supported_formats: Mutex<Vec<TransferFormat>>,
    user_state: Mutex<UserState>,
    last_seen_ms: Mutex<i64>,
    close_on_auth_expiration: AtomicBool,
    transport_send_timeout: Mutex<Duration>,
    send_timeout_state: Mutex<SendTimeoutState>,
    application_max_buffer_size: usize,
    transport_max_buffer_size: usize,
    features: Arc<FeatureCollection>,
    auth_refresh_feature: ConnectionAuthenticationRefreshFeature,
    aborted: CancellationTokenSource,
    closed_requested: CancellationTokenSource,
    // Application <-> transport duplex channels.
    inbound_tx: Mutex<Option<mpsc::Sender<RawFrame>>>,
    inbound_rx: Mutex<Option<mpsc::Receiver<RawFrame>>>,
    inbound_buffered_bytes: Arc<AtomicU64>,
    outbound_sink: Arc<ConnectionFrameSink>,
    outbound_rx: tokio::sync::Mutex<mpsc::Receiver<RawFrame>>,
    outbound_buffered_bytes: Arc<AtomicU64>,
    write_lock: tokio::sync::Mutex<()>,
    write_cancel: Mutex<CancellationTokenSource>,
    // Application & poll lifecycle tracking.
    application_started: AtomicBool,
    application_done_tx: tokio::sync::watch::Sender<Option<Result<(), String>>>,
    application_done_rx: tokio::sync::watch::Receiver<Option<Result<(), String>>>,
    poll_state: Mutex<PollState>,
    dispose_state: Mutex<DisposeState>,
    // Metrics flag ensuring start/stop are counted at most once per connection.
    metrics_started: AtomicBool,
    metrics_stopped: AtomicBool,
    // Optional backpressure permit semaphore for inbound writes.
    inbound_permits: Arc<Semaphore>,
}

impl std::fmt::Debug for HttpConnectionContext {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HttpConnectionContext")
            .field("connection_id", &self.connection_id)
            .field("negotiate_version", &self.negotiate_version)
            .finish()
    }
}

fn channel_capacity_for_bytes(max_bytes: usize) -> usize {
    if max_bytes == 0 {
        // 0 means unbounded in ASP.NET Core PipeOptions.
        4096
    } else {
        // Allow small bounded queues while still honoring backpressure for tiny thresholds.
        (max_bytes / 1024).clamp(1, 256)
    }
}

impl HttpConnectionContext {
    /// Creates a new [`HttpConnectionContext`] with default buffer sizes.
    pub fn new(
        connection_id: String,
        connection_token: String,
        endpoint_key: String,
        negotiate_version: u8,
        now_ms: i64,
    ) -> Self {
        Self::with_buffer_sizes(
            connection_id,
            connection_token,
            endpoint_key,
            negotiate_version,
            now_ms,
            DEFAULT_APPLICATION_MAX_BUFFER_SIZE,
            DEFAULT_TRANSPORT_MAX_BUFFER_SIZE,
            false,
            false,
            DEFAULT_TRANSPORT_SEND_TIMEOUT,
        )
    }

    /// Creates a new [`HttpConnectionContext`] configured from [`HttpConnectionDispatcherOptions`].
    #[allow(clippy::too_many_arguments)]
    pub fn with_buffer_sizes(
        connection_id: String,
        connection_token: String,
        endpoint_key: String,
        negotiate_version: u8,
        now_ms: i64,
        application_max_buffer_size: usize,
        transport_max_buffer_size: usize,
        use_stateful_reconnect: bool,
        close_on_auth_expiration: bool,
        transport_send_timeout: Duration,
    ) -> Self {
        let features = Arc::new(FeatureCollection::new());
        let auth_refresh_feature = ConnectionAuthenticationRefreshFeature::new();
        features.set(auth_refresh_feature.clone());

        let stateful_reconnect_active = Arc::new(AtomicBool::new(use_stateful_reconnect));
        if use_stateful_reconnect {
            features.set(StatefulReconnectFeature {
                buffer_size: transport_max_buffer_size.max(100_000),
                enabled: stateful_reconnect_active.clone(),
            });
        }

        let inbound_cap = channel_capacity_for_bytes(application_max_buffer_size);
        let outbound_cap = channel_capacity_for_bytes(transport_max_buffer_size);
        let (inbound_tx, inbound_rx) = mpsc::channel(inbound_cap);
        let (outbound_tx, outbound_rx) = mpsc::channel(outbound_cap);
        let outbound_buffered_bytes = Arc::new(AtomicU64::new(0));
        let outbound_sink = Arc::new(ConnectionFrameSink::new(
            outbound_tx,
            transport_max_buffer_size,
            outbound_buffered_bytes.clone(),
        ));
        let (app_done_tx, app_done_rx) = tokio::sync::watch::channel(None);

        let permit_budget = if application_max_buffer_size == 0 {
            usize::MAX / 2
        } else {
            application_max_buffer_size
        };

        Self {
            connection_id,
            connection_token,
            endpoint_key,
            negotiate_version,
            use_stateful_reconnect,
            stateful_reconnect_active,
            status: Mutex::new(HttpConnectionStatus::Inactive),
            transport_type: Mutex::new(None),
            transfer_format: Mutex::new(TransferFormat::Text),
            supported_formats: Mutex::new(vec![TransferFormat::Text, TransferFormat::Binary]),
            user_state: Mutex::new(UserState {
                user: None,
                negotiated_user: None,
                negotiated_user_identity: None,
                has_negotiated_user: false,
                auth_expiration_ms: None,
                user_version: 0,
            }),
            last_seen_ms: Mutex::new(now_ms),
            close_on_auth_expiration: AtomicBool::new(close_on_auth_expiration),
            transport_send_timeout: Mutex::new(transport_send_timeout),
            send_timeout_state: Mutex::new(SendTimeoutState {
                active: false,
                started_at_ms: now_ms,
                cts: None,
            }),
            application_max_buffer_size,
            transport_max_buffer_size,
            features,
            auth_refresh_feature,
            aborted: CancellationTokenSource::new(),
            closed_requested: CancellationTokenSource::new(),
            inbound_tx: Mutex::new(Some(inbound_tx)),
            inbound_rx: Mutex::new(Some(inbound_rx)),
            inbound_buffered_bytes: Arc::new(AtomicU64::new(0)),
            outbound_sink,
            outbound_rx: tokio::sync::Mutex::new(outbound_rx),
            outbound_buffered_bytes,
            write_lock: tokio::sync::Mutex::new(()),
            write_cancel: Mutex::new(CancellationTokenSource::new()),
            application_started: AtomicBool::new(false),
            application_done_tx: app_done_tx,
            application_done_rx: app_done_rx,
            poll_state: Mutex::new(PollState {
                active_cancel: None,
                previous_done: None,
            }),
            dispose_state: Mutex::new(DisposeState {
                started: false,
                completed: false,
                error: None,
                notify: Arc::new(Notify::new()),
            }),
            metrics_started: AtomicBool::new(false),
            metrics_stopped: AtomicBool::new(false),
            inbound_permits: Arc::new(Semaphore::new(permit_budget)),
        }
    }

    /// Returns the configured `application_max_buffer_size`.
    pub fn application_max_buffer_size(&self) -> usize {
        self.application_max_buffer_size
    }

    /// Returns the configured `transport_max_buffer_size`.
    pub fn transport_max_buffer_size(&self) -> usize {
        self.transport_max_buffer_size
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

    /// Atomically transitions the connection from [`HttpConnectionStatus::Inactive`] to
    /// [`HttpConnectionStatus::Active`], returning `Err(current_status)` otherwise.
    pub fn try_activate(&self) -> Result<(), HttpConnectionStatus> {
        let mut guard = self
            .status
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        match *guard {
            HttpConnectionStatus::Inactive => {
                *guard = HttpConnectionStatus::Active;
                Ok(())
            }
            other => Err(other),
        }
    }

    /// Transitions an `Active` connection back to `Inactive` and records `now_ms`.
    pub fn mark_inactive(&self, now_ms: i64) {
        if let Ok(mut g) = self.status.lock() {
            if *g == HttpConnectionStatus::Active {
                *g = HttpConnectionStatus::Inactive;
                self.touch(now_ms);
            }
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

    /// Attempts to bind `kind` on this connection, enforcing ASP.NET Core's transport rules:
    /// - First request binds the transport (`Success`).
    /// - Different transport mid-connection is rejected (`CannotChange`).
    /// - Reconnecting to a non-reconnectable streaming transport is rejected (`AlreadyActive`).
    pub fn try_set_transport(&self, kind: TransportKind) -> SetTransportState {
        let mut guard = self
            .transport_type
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        match *guard {
            None => {
                *guard = Some(kind);
                SetTransportState::Success
            }
            Some(existing) if existing != kind => SetTransportState::CannotChange,
            Some(existing) => {
                let reconnect_expected =
                    self.is_stateful_reconnect_enabled() || existing == TransportKind::LongPolling;
                if reconnect_expected {
                    SetTransportState::Success
                } else {
                    SetTransportState::AlreadyActive
                }
            }
        }
    }

    /// Returns whether stateful reconnect is still active (may be disabled on graceful close).
    pub fn is_stateful_reconnect_enabled(&self) -> bool {
        self.stateful_reconnect_active.load(Ordering::SeqCst)
    }

    /// Disables stateful reconnect on this connection (ASP.NET Core `DisableReconnect`).
    pub fn disable_reconnect(&self) {
        self.stateful_reconnect_active
            .store(false, Ordering::SeqCst);
    }

    /// Returns `true` if a subsequent `GET` transport request is permitted on this connection
    /// (Long Polling or active Stateful Reconnect).
    pub fn client_reconnect_expected(&self) -> bool {
        self.is_stateful_reconnect_enabled()
            || self.transport_type() == Some(TransportKind::LongPolling)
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

    /// Returns the supported [`TransferFormat`]s for the bound transport.
    pub fn supported_formats(&self) -> Vec<TransferFormat> {
        self.supported_formats
            .lock()
            .map(|g| g.clone())
            .unwrap_or_else(|_| vec![TransferFormat::Text])
    }

    /// Restricts the supported [`TransferFormat`]s (e.g. `[TransferFormat::Text]` for SSE).
    pub fn set_supported_formats(&self, formats: Vec<TransferFormat>) {
        if let Ok(mut g) = self.supported_formats.lock() {
            *g = formats;
        }
    }

    /// Records the principal captured during `/negotiate` so the first transport `GET` (or
    /// pre-connect `/refresh`) enforces identity binding.
    pub fn set_negotiated_user(&self, user: Option<ClaimsPrincipal>) {
        let snapshot = UserIdentitySnapshot::capture(user.as_ref());
        if let Ok(mut guard) = self.user_state.lock() {
            guard.has_negotiated_user = true;
            guard.negotiated_user = user;
            guard.negotiated_user_identity = snapshot;
        }
    }

    /// Returns `true` if this connection was created via `/negotiate` (even with an anonymous user).
    pub fn has_negotiated_user(&self) -> bool {
        self.user_state
            .lock()
            .map(|g| g.has_negotiated_user)
            .unwrap_or(false)
    }

    /// Returns `true` if either the active or negotiated principal carries a Windows identity.
    pub fn has_windows_identity_user(&self) -> bool {
        self.user_state
            .lock()
            .map(|g| {
                g.user.as_ref().is_some_and(ClaimsPrincipal::is_windows)
                    || g.negotiated_user
                        .as_ref()
                        .is_some_and(ClaimsPrincipal::is_windows)
            })
            .unwrap_or(false)
    }

    /// Checks whether `incoming` is associated with this connection under ASP.NET Core's default
    /// identity binding rules (matching `HttpConnectionContext.IsUserAssociatedWithConnection`).
    pub fn is_user_associated_with_connection(&self, incoming: Option<&ClaimsPrincipal>) -> bool {
        let guard = self
            .user_state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(ref current_user) = guard.user {
            return principals_match_default(Some(current_user), incoming).unwrap_or(false);
        }
        if !guard.has_negotiated_user {
            return true;
        }
        let incoming_snap = UserIdentitySnapshot::capture(incoming);
        UserIdentitySnapshot::matches(
            guard.negotiated_user_identity.as_ref(),
            incoming_snap.as_ref(),
        )
    }

    /// Sets the active connection user and releases the temporary negotiate user snapshot.
    pub fn set_user_and_release_negotiated_user(&self, user: Option<ClaimsPrincipal>) {
        if let Ok(mut guard) = self.user_state.lock() {
            guard.user = user;
            guard.user_version = guard.user_version.saturating_add(1);
            guard.has_negotiated_user = false;
            guard.negotiated_user = None;
            guard.negotiated_user_identity = None;
        }
    }

    /// Returns the bound [`ClaimsPrincipal`], if any.
    pub fn user(&self) -> Option<ClaimsPrincipal> {
        self.user_state.lock().ok().and_then(|g| g.user.clone())
    }

    /// Sets the bound [`ClaimsPrincipal`] directly.
    pub fn set_user(&self, user: Option<ClaimsPrincipal>) {
        if let Ok(mut guard) = self.user_state.lock() {
            guard.user = user;
            guard.user_version = guard.user_version.saturating_add(1);
        }
    }

    /// Returns the current authentication expiration in epoch milliseconds, if any.
    pub fn authentication_expiration_ms(&self) -> Option<i64> {
        self.user_state
            .lock()
            .ok()
            .and_then(|g| g.auth_expiration_ms)
    }

    /// Updates the authentication expiration in epoch milliseconds.
    pub fn set_authentication_expiration_ms(&self, expires_ms: Option<i64>) {
        if let Ok(mut guard) = self.user_state.lock() {
            guard.auth_expiration_ms = expires_ms;
        }
    }

    /// Configures whether [`HttpConnectionManager::scan`] triggers `request_close` upon expiration.
    pub fn set_close_on_authentication_expiration(&self, enabled: bool) {
        self.close_on_auth_expiration
            .store(enabled, Ordering::SeqCst);
    }

    /// Returns whether authentication expiration monitoring is enabled for this connection.
    pub fn is_authentication_expiration_enabled(&self) -> bool {
        self.close_on_auth_expiration.load(Ordering::SeqCst)
    }

    /// Sets the transport send timeout used by send cancellation tracking.
    pub fn set_transport_send_timeout(&self, timeout: Duration) {
        if let Ok(mut guard) = self.transport_send_timeout.lock() {
            *guard = timeout;
        }
    }

    /// Marks the start of a transport write for send-timeout monitoring and returns the active
    /// cancellation token.
    pub fn start_send_cancellation(&self, now_ms: i64) -> CancellationToken {
        let mut guard = self
            .send_timeout_state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let needs_new = guard
            .cts
            .as_ref()
            .is_none_or(|cts| cts.token().is_cancelled());
        if needs_new {
            guard.cts = Some(CancellationTokenSource::new());
        }
        guard.started_at_ms = now_ms;
        guard.active = true;
        guard
            .cts
            .as_ref()
            .map(CancellationTokenSource::token)
            .unwrap_or_else(CancellationToken::none)
    }

    /// Marks the active transport write as completed.
    pub fn stop_send_cancellation(&self) {
        if let Ok(mut guard) = self.send_timeout_state.lock() {
            guard.active = false;
        }
    }

    /// Cancels an in-flight transport write if it has exceeded `transport_send_timeout`.
    pub fn try_cancel_send(&self, now_ms: i64) -> bool {
        let timeout_ms = self
            .transport_send_timeout
            .lock()
            .map(|d| d.as_millis() as i64)
            .unwrap_or(0);
        if timeout_ms <= 0 {
            return false;
        }
        let mut guard = self
            .send_timeout_state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if guard.active && now_ms.saturating_sub(guard.started_at_ms) > timeout_ms {
            if let Some(ref cts) = guard.cts {
                cts.cancel();
            }
            guard.active = false;
            return true;
        }
        false
    }

    /// Updates the connection's user principal and expiration atomically, running validation and
    /// post-refresh callbacks (matching ASP.NET Core `HttpConnectionContext.UpdateUserAsync`).
    ///
    /// Returns `Ok(true)` if the user was updated, `Ok(false)` if rejected or stale.
    pub async fn update_user(
        &self,
        new_user: ClaimsPrincipal,
        new_expiration_ms: Option<i64>,
    ) -> Result<bool, ServerError> {
        let res = self
            .update_user_with_policy(new_user, new_expiration_ms, None)
            .await?;
        Ok(res == UserUpdateResult::Updated)
    }

    /// Full two-phase validate-then-publish principal update matching ASP.NET Core's internal
    /// `HttpConnectionContext.UpdateUserAsync` with an optional additional endpoint policy.
    pub async fn update_user_with_policy(
        &self,
        new_user: ClaimsPrincipal,
        new_expiration_ms: Option<i64>,
        additional_policy: Option<&AuthenticationRefreshCallback>,
    ) -> Result<UserUpdateResult, ServerError> {
        let (prev_version, prev_snapshot, conn_callback) = {
            let guard = self
                .user_state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);

            if is_expiration_stale(new_expiration_ms, guard.auth_expiration_ms) {
                return Ok(UserUpdateResult::Stale);
            }

            let prev_snapshot = guard
                .user
                .clone()
                .or_else(|| guard.negotiated_user.clone())
                .unwrap_or_else(ClaimsPrincipal::anonymous);
            let conn_callback = self.auth_refresh_feature.refresh_callback();
            (guard.user_version, prev_snapshot, conn_callback)
        };

        let refresh_ctx = AuthenticationRefreshContext {
            connection_id: self.connection_id.clone(),
            current_user: Some(prev_snapshot.clone()),
            new_user: Some(new_user.clone()),
            new_expiration_ms,
        };

        // Phase 1: Connection-level policy (or default identity match) outside the user lock.
        let conn_accepted = if let Some(ref cb) = conn_callback {
            match cb(refresh_ctx.clone()).await {
                Ok(accepted) => accepted,
                Err(err) => {
                    log::error!(
                        "OnAuthenticationRefresh callback failed for connection {}: {err}",
                        self.connection_id
                    );
                    false
                }
            }
        } else {
            principals_match_default(Some(&prev_snapshot), Some(&new_user)).unwrap_or(false)
        };

        if !conn_accepted {
            let guard = self
                .user_state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if self.has_validation_state_changed(
                &guard,
                new_expiration_ms,
                prev_version,
                conn_callback.as_ref(),
            ) {
                return Ok(UserUpdateResult::Stale);
            }
            return Ok(UserUpdateResult::Rejected);
        }

        // Additional endpoint-level policy (`HttpConnectionDispatcherOptions::on_authentication_refresh`).
        // Per ASP.NET Core, exceptions from this callback propagate to the caller.
        if let Some(policy) = additional_policy {
            let allowed = policy(refresh_ctx).await?;
            if !allowed {
                let guard = self
                    .user_state
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                if self.has_validation_state_changed(
                    &guard,
                    new_expiration_ms,
                    prev_version,
                    conn_callback.as_ref(),
                ) {
                    return Ok(UserUpdateResult::Stale);
                }
                return Ok(UserUpdateResult::AdditionalPolicyRejected);
            }
        }

        // Phase 2: Re-validate and publish atomically under the user lock.
        {
            let mut guard = self
                .user_state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if self.has_validation_state_changed(
                &guard,
                new_expiration_ms,
                prev_version,
                conn_callback.as_ref(),
            ) {
                return Ok(UserUpdateResult::Stale);
            }
            guard.user = Some(new_user.clone());
            guard.auth_expiration_ms = new_expiration_ms;
            guard.user_version = guard.user_version.saturating_add(1);
        }

        // Notify registered post-refresh callbacks outside the lock, swallowing any errors.
        let callbacks = self.auth_refresh_feature.refreshed_callbacks();
        for cb in callbacks {
            if let Err(err) = cb(new_user.clone()).await {
                log::error!(
                    "OnAuthenticationRefreshed callback failed for connection {}: {err}",
                    self.connection_id
                );
            }
        }

        Ok(UserUpdateResult::Updated)
    }

    fn has_validation_state_changed(
        &self,
        guard: &UserState,
        new_expiration_ms: Option<i64>,
        prev_version: u64,
        prev_callback: Option<&AuthenticationRefreshCallback>,
    ) -> bool {
        if is_expiration_stale(new_expiration_ms, guard.auth_expiration_ms) {
            return true;
        }
        if guard.user_version != prev_version {
            return true;
        }
        let current_cb = self.auth_refresh_feature.refresh_callback();
        match (prev_callback, current_cb.as_ref()) {
            (None, None) => false,
            (Some(a), Some(b)) => !Arc::ptr_eq(a, b),
            _ => true,
        }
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
        if let Ok(cts) = self.write_cancel.lock() {
            cts.cancel();
        }
        self.outbound_sink.complete_output();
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

    /// Returns the outbound [`FrameSink`] used by the application handler.
    pub fn outbound_sink(&self) -> Arc<dyn FrameSink> {
        self.outbound_sink.clone()
    }

    /// Returns the WebSocket close code and reason recorded by the application, if closed.
    pub fn outbound_close_info(&self) -> Option<(u16, String)> {
        self.outbound_sink.close_info()
    }

    /// Locks the transport outbound receiver (reads frames produced by the application).
    pub async fn lock_outbound_rx(&self) -> tokio::sync::MutexGuard<'_, mpsc::Receiver<RawFrame>> {
        self.outbound_rx.lock().await
    }

    /// Swaps the outbound transport channel during a Stateful Reconnect WebSocket replacement.
    /// Returns `false` if stateful reconnect has been disabled.
    pub async fn swap_outbound_pipe(&self) -> bool {
        if !self.is_stateful_reconnect_enabled() {
            return false;
        }
        let cap = channel_capacity_for_bytes(self.transport_max_buffer_size);
        let (tx, rx) = mpsc::channel(cap);
        self.outbound_sink.swap_sender(tx);
        let mut guard = self.outbound_rx.lock().await;
        *guard = rx;
        true
    }

    /// Accounts for `bytes` consumed by the transport from the outbound pipe.
    pub fn on_outbound_consumed(&self, bytes: usize) {
        let current = self.outbound_buffered_bytes.load(Ordering::SeqCst);
        self.outbound_buffered_bytes
            .fetch_sub((bytes as u64).min(current), Ordering::SeqCst);
    }

    /// Returns `true` if the application [`ConnectionHandler`] has already been started.
    pub fn is_application_started(&self) -> bool {
        self.application_started.load(Ordering::SeqCst)
    }

    /// Returns `true` if the application task has already finished.
    pub fn is_application_completed(&self) -> bool {
        self.application_done_rx.borrow().is_some()
    }

    /// Spawns `handler.on_connected(...)` once for this connection and returns a watch receiver
    /// signaling when the application finishes.
    pub fn ensure_application_started(
        self: &Arc<Self>,
        handler: Arc<dyn ConnectionHandler>,
    ) -> tokio::sync::watch::Receiver<Option<Result<(), String>>> {
        if !self.application_started.swap(true, Ordering::SeqCst) {
            let inbound = self
                .inbound_rx
                .lock()
                .ok()
                .and_then(|mut g| g.take())
                .unwrap_or_else(|| mpsc::channel(1).1);
            let ctx = TransportConnectionContext {
                connection_id: self.connection_id.clone(),
                user: self.user().unwrap_or_else(ClaimsPrincipal::anonymous),
                features: self.features.clone(),
                sink: self.outbound_sink.clone(),
                inbound,
                connection_aborted: self.aborted.token(),
                transfer_format: self.transfer_format(),
                use_stateful_reconnect: self.is_stateful_reconnect_enabled(),
            };
            let this = self.clone();
            tokio::spawn(async move {
                let res = handler.on_connected(ctx).await;
                let recorded = match res {
                    Ok(()) => Ok(()),
                    Err(err) => {
                        let msg = err.to_string();
                        this.outbound_sink.record_close(1011, msg.clone());
                        Err(msg)
                    }
                };
                this.outbound_sink.complete_output();
                let _ = this.application_done_tx.send(Some(recorded));
            });
        }
        self.application_done_rx.clone()
    }

    /// Waits for the application task to finish (if it was started).
    pub async fn wait_application_done(&self) -> Result<(), ServerError> {
        if !self.application_started.load(Ordering::SeqCst) {
            return Ok(());
        }
        let mut rx = self.application_done_rx.clone();
        loop {
            if let Some(ref outcome) = *rx.borrow() {
                return match outcome {
                    Ok(()) => Ok(()),
                    Err(msg) => Err(ServerError::Internal(msg.clone())),
                };
            }
            if rx.changed().await.is_err() {
                return Ok(());
            }
        }
    }

    /// Pushes an inbound frame from the transport (`POST` body or WebSocket frame) to the
    /// application handler, serialized by the connection's write lock and abortable on disposal.
    pub async fn write_inbound(&self, frame: RawFrame) -> Result<(), ServerError> {
        let _guard = self.write_lock.lock().await;
        if self.status() == HttpConnectionStatus::Disposed {
            return Err(ServerError::ConnectionNotFound(self.connection_id.clone()));
        }

        let frame_len = frame.as_bytes().len();
        let write_cancel = self
            .write_cancel
            .lock()
            .map(|c| c.token())
            .unwrap_or_else(|_| CancellationToken::none());

        if write_cancel.is_cancelled() {
            self.complete_inbound();
            return Err(ServerError::ConnectionNotFound(self.connection_id.clone()));
        }

        let tx = self.inbound_tx.lock().ok().and_then(|g| g.clone());
        let Some(mut tx) = tx else {
            return Err(ServerError::ConnectionNotFound(self.connection_id.clone()));
        };

        // Respect backpressure when `application_max_buffer_size > 0` without deadlocking dispose.
        if self.application_max_buffer_size > 0 && frame_len > 0 {
            let needed = frame_len.min(self.application_max_buffer_size) as u32;
            let cancel_notify = Arc::new(Notify::new());
            let notify_clone = cancel_notify.clone();
            write_cancel.register(move || notify_clone.notify_one());

            tokio::select! {
                permit = self.inbound_permits.acquire_many(needed) => {
                    if let Ok(permit) = permit {
                        // Release permit immediately upon channel send (channel itself provides
                        // frame backpressure; permits cap concurrent in-flight byte bursts).
                        permit.forget();
                        self.inbound_buffered_bytes.fetch_add(needed as u64, Ordering::SeqCst);
                    }
                }
                _ = cancel_notify.notified() => {
                    self.complete_inbound();
                    return Err(ServerError::ConnectionNotFound(self.connection_id.clone()));
                }
            }
        }

        let cancel_notify = Arc::new(Notify::new());
        let notify_clone = cancel_notify.clone();
        write_cancel.register(move || notify_clone.notify_one());

        let send_result = tokio::select! {
            res = tx.send(frame) => res,
            _ = cancel_notify.notified() => {
                self.complete_inbound();
                return Err(ServerError::ConnectionNotFound(self.connection_id.clone()));
            }
        };

        // Reclaim byte permits once the frame is queued or delivered.
        if self.application_max_buffer_size > 0 && frame_len > 0 {
            let needed = frame_len.min(self.application_max_buffer_size);
            self.inbound_permits.add_permits(needed);
            let cur = self.inbound_buffered_bytes.load(Ordering::SeqCst);
            self.inbound_buffered_bytes
                .fetch_sub((needed as u64).min(cur), Ordering::SeqCst);
        }

        if send_result.is_err() {
            return Err(ServerError::ConnectionNotFound(self.connection_id.clone()));
        }
        Ok(())
    }

    /// Closes the transport-to-application inbound channel (EOF for the application).
    pub fn complete_inbound(&self) {
        if let Ok(mut g) = self.inbound_tx.lock() {
            *g = None;
        }
    }

    /// Returns `true` if the transport-to-application inbound pipe has been closed.
    pub fn is_inbound_closed(&self) -> bool {
        self.inbound_tx.lock().map(|g| g.is_none()).unwrap_or(true)
    }

    /// Returns `true` if the application-to-transport outbound pipe has been closed.
    pub fn is_outbound_closed(&self) -> bool {
        self.outbound_sink.is_output_closed()
    }

    /// Cancels any currently active poll / WebSocket transport and waits for it to finish
    /// updating connection state before a replacement request activates.
    ///
    /// Returns `false` if the connection was disposed or canceled due to shutdown.
    pub async fn cancel_previous_poll(&self) -> bool {
        let (prev_cancel, prev_done) = {
            let mut ps = self
                .poll_state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if self.status() == HttpConnectionStatus::Disposed {
                return false;
            }
            (ps.active_cancel.take(), ps.previous_done.clone())
        };

        if let Some(cts) = prev_cancel {
            cts.cancel();
        }

        if let Some(mut done_rx) = prev_done {
            while !*done_rx.borrow() {
                if done_rx.changed().await.is_err() {
                    break;
                }
            }
        }

        if self.status() == HttpConnectionStatus::Disposed {
            return false;
        }

        if self.is_stateful_reconnect_enabled()
            && self.transport_type() == Some(TransportKind::WebSockets)
            && self.is_application_started()
            && !self.swap_outbound_pipe().await
        {
            return false;
        }

        self.status() != HttpConnectionStatus::Disposed
    }

    /// Registers a new active poll / streaming request, returning a cancellation token that fires
    /// if superseded and a guard that marks the request finished when dropped.
    pub fn register_active_poll(&self) -> (CancellationToken, ActivePollGuard) {
        let cts = CancellationTokenSource::new();
        let token = cts.token();
        let (done_tx, done_rx) = tokio::sync::watch::channel(false);
        {
            let mut ps = self
                .poll_state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            ps.active_cancel = Some(cts);
            ps.previous_done = Some(done_rx);
        }
        (token, ActivePollGuard { done_tx })
    }

    /// Idempotently disposes this connection (concurrent callers await the exact same disposal).
    pub async fn dispose_async(&self, close_gracefully: bool) -> Result<(), ServerError> {
        let (is_owner, notify) = {
            let mut ds = self
                .dispose_state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if ds.completed {
                return match &ds.error {
                    None => Ok(()),
                    Some(msg) => Err(ServerError::Internal(msg.clone())),
                };
            }
            if ds.started {
                (false, ds.notify.clone())
            } else {
                ds.started = true;
                self.set_status(HttpConnectionStatus::Disposed);
                (true, ds.notify.clone())
            }
        };

        if !is_owner {
            loop {
                let notified = notify.notified();
                {
                    let ds = self
                        .dispose_state
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner);
                    if ds.completed {
                        return match &ds.error {
                            None => Ok(()),
                            Some(msg) => Err(ServerError::Internal(msg.clone())),
                        };
                    }
                }
                notified.await;
            }
        }

        // Cancel any active poll or pending write.
        let prev_cancel = self
            .poll_state
            .lock()
            .ok()
            .and_then(|mut ps| ps.active_cancel.take());
        if let Some(cts) = prev_cancel {
            cts.cancel();
        }

        if !close_gracefully {
            if let Ok(cts) = self.write_cancel.lock() {
                cts.cancel();
            }
            self.complete_inbound();
            self.outbound_sink.complete_output();
            self.aborted.cancel();
        } else {
            self.complete_inbound();
        }

        let app_result = if self.is_application_started() {
            let wait = self.wait_application_done();
            match tokio::time::timeout(Duration::from_secs(5), wait).await {
                Ok(res) => res,
                Err(_) => {
                    self.aborted.cancel();
                    Ok(())
                }
            }
        } else {
            Ok(())
        };

        self.outbound_sink.complete_output();
        self.aborted.cancel();

        let err_msg = app_result.as_ref().err().map(ToString::to_string);
        {
            let mut ds = self
                .dispose_state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            ds.completed = true;
            ds.error = err_msg;
        }
        notify.notify_waiters();

        app_result
    }
}

/// RAII guard marking an active poll/transport request finished on drop.
pub struct ActivePollGuard {
    done_tx: tokio::sync::watch::Sender<bool>,
}

impl Drop for ActivePollGuard {
    fn drop(&mut self) {
        let _ = self.done_tx.send(true);
    }
}

fn is_expiration_stale(candidate: Option<i64>, current: Option<i64>) -> bool {
    match (candidate, current) {
        (Some(new_exp), Some(cur_exp)) => new_exp < cur_exp,
        _ => false,
    }
}

/// Generates a cryptographically random 128-bit base64url connection identifier/token,
/// matching ASP.NET Core's `HttpConnectionManager.MakeNewConnectionId`.
pub fn generate_connection_id() -> String {
    let mut buf = [0u8; 16];
    let _ = getrandom::fill(&mut buf);
    URL_SAFE_NO_PAD.encode(buf)
}

/// Manages active and inactive HTTP connections, heartbeat scanning, disconnect timeouts, and
/// graceful shutdown (ASP.NET Core `HttpConnectionManager`).
pub struct HttpConnectionManager {
    connections: RwLock<HashMap<String, Arc<HttpConnectionContext>>>,
    options: ConnectionOptions,
    clock: Arc<dyn Clock>,
    current_connections: AtomicU64,
    total_started: AtomicU64,
    total_stopped: AtomicU64,
    heartbeat_stop: CancellationTokenSource,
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
            current_connections: AtomicU64::new(0),
            total_started: AtomicU64::new(0),
            total_stopped: AtomicU64::new(0),
            heartbeat_stop: CancellationTokenSource::new(),
        }
    }

    /// Returns the configured [`ConnectionOptions`].
    pub fn options(&self) -> &ConnectionOptions {
        &self.options
    }

    /// Returns the [`Clock`] used by this manager.
    pub fn clock(&self) -> &Arc<dyn Clock> {
        &self.clock
    }

    /// Starts the background 1-second heartbeat scan loop on the current Tokio runtime.
    pub fn start_heartbeat(self: &Arc<Self>) -> tokio::task::JoinHandle<()> {
        let manager = self.clone();
        let stop = self.heartbeat_stop.token();
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(Duration::from_secs(1));
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            loop {
                interval.tick().await;
                if stop.is_cancelled() {
                    break;
                }
                if let Err(err) = manager.scan().await {
                    log::error!("HttpConnectionManager heartbeat scan failed: {err}");
                }
            }
        })
    }

    /// Reserves and registers a new connection for `negotiate_version` (`0` or `1`) on
    /// `endpoint_key`.
    pub fn create_connection(
        &self,
        negotiate_version: u8,
        endpoint_key: &str,
    ) -> Arc<HttpConnectionContext> {
        self.create_connection_with_options(
            negotiate_version,
            endpoint_key,
            &HttpConnectionDispatcherOptions::default(),
            false,
            None,
            false,
        )
    }

    /// Reserves and registers a new connection configured with full dispatcher options and an
    /// optional negotiated user principal.
    pub fn create_connection_with_options(
        &self,
        negotiate_version: u8,
        endpoint_key: &str,
        options: &HttpConnectionDispatcherOptions,
        use_stateful_reconnect: bool,
        negotiated_user: Option<ClaimsPrincipal>,
        has_negotiated_user: bool,
    ) -> Arc<HttpConnectionContext> {
        let connection_id = generate_connection_id();
        let connection_token = if negotiate_version > 0 {
            generate_connection_id()
        } else {
            connection_id.clone()
        };
        let now_ms = self.clock.now_epoch_ms();
        let close_on_auth =
            options.close_on_authentication_expiration || options.enable_authentication_refresh;
        let conn = Arc::new(HttpConnectionContext::with_buffer_sizes(
            connection_id,
            connection_token,
            endpoint_key.to_string(),
            negotiate_version,
            now_ms,
            options.application_max_buffer_size,
            options.transport_max_buffer_size,
            use_stateful_reconnect,
            close_on_auth,
            options.transport_send_timeout,
        ));
        if has_negotiated_user || negotiated_user.is_some() {
            conn.set_negotiated_user(negotiated_user);
        }
        self.add_connection(conn.clone());
        conn
    }

    /// Registers an explicitly constructed [`HttpConnectionContext`].
    pub fn add_connection(&self, connection: Arc<HttpConnectionContext>) {
        if let Ok(mut guard) = self.connections.write() {
            guard.insert(connection.connection_token.clone(), connection);
        }
    }

    /// Records that `connection`'s transport has started (for metrics parity).
    pub fn record_transport_started(&self, connection: &HttpConnectionContext) {
        if !connection.metrics_started.swap(true, Ordering::SeqCst) {
            self.current_connections.fetch_add(1, Ordering::SeqCst);
            self.total_started.fetch_add(1, Ordering::SeqCst);
        }
    }

    /// Looks up a connection by its transport token (`?id=`).
    pub fn try_get_connection(&self, token: &str) -> Option<Arc<HttpConnectionContext>> {
        self.connections
            .read()
            .ok()
            .and_then(|g| g.get(token).cloned())
    }

    /// Looks up a connection by its transport token, verifying it belongs to `endpoint_key`
    /// (prevents cross-endpoint token reuse).
    pub fn try_get_connection_for_endpoint(
        &self,
        token: &str,
        endpoint_key: &str,
    ) -> Option<Arc<HttpConnectionContext>> {
        self.try_get_connection(token)
            .filter(|c| c.endpoint_key == endpoint_key)
    }

    /// Removes a connection by its transport token.
    pub fn remove_connection(&self, token: &str) -> Option<Arc<HttpConnectionContext>> {
        let removed = self
            .connections
            .write()
            .ok()
            .and_then(|mut g| g.remove(token));
        if let Some(ref conn) = removed {
            if conn.metrics_started.load(Ordering::SeqCst)
                && !conn.metrics_stopped.swap(true, Ordering::SeqCst)
            {
                let cur = self.current_connections.load(Ordering::SeqCst);
                if cur > 0 {
                    self.current_connections.fetch_sub(1, Ordering::SeqCst);
                }
                self.total_stopped.fetch_add(1, Ordering::SeqCst);
            }
        }
        removed
    }

    /// Disposes a connection (idempotent; concurrent callers await the same disposal).
    pub async fn dispose_and_remove(
        &self,
        connection: &Arc<HttpConnectionContext>,
        close_gracefully: bool,
    ) -> Result<(), ServerError> {
        let result = connection.dispose_async(close_gracefully).await;
        self.remove_connection(&connection.connection_token);
        result
    }

    /// Closes and disposes all managed connections (on application shutdown).
    pub async fn close_connections(&self) -> Result<(), ServerError> {
        self.heartbeat_stop.cancel();
        let snapshot: Vec<Arc<HttpConnectionContext>> = self
            .connections
            .read()
            .map(|g| g.values().cloned().collect())
            .unwrap_or_default();

        for conn in snapshot {
            let _ = self.dispose_and_remove(&conn, false).await;
        }
        Ok(())
    }

    /// Runs a single heartbeat scan pass, disposing timed-out inactive connections, canceling
    /// stalled sends, and requesting close on connections whose authentication has expired.
    pub async fn scan(&self) -> Result<(), ServerError> {
        let now_ms = self.clock.now_epoch_ms();
        let timeout_ms = self.options.disconnect_timeout.as_millis() as i64;
        let snapshot: Vec<Arc<HttpConnectionContext>> = self
            .connections
            .read()
            .map(|g| g.values().cloned().collect())
            .unwrap_or_default();

        let mut timed_out = Vec::new();
        for conn in snapshot {
            if conn.status() == HttpConnectionStatus::Inactive
                && now_ms.saturating_sub(conn.last_seen_ms()) > timeout_ms
            {
                timed_out.push(conn);
                continue;
            }

            conn.try_cancel_send(now_ms);

            if conn.is_authentication_expiration_enabled() {
                if let Some(exp_ms) = conn.authentication_expiration_ms() {
                    if exp_ms < now_ms && !conn.connection_closed_requested().is_cancelled() {
                        conn.request_close();
                    }
                }
            }
        }

        for conn in timed_out {
            let _ = self.dispose_and_remove(&conn, true).await;
        }

        Ok(())
    }

    /// Returns current connection metrics.
    pub fn metrics(&self) -> ConnectionMetricsSnapshot {
        ConnectionMetricsSnapshot {
            current_connections: self.current_connections.load(Ordering::SeqCst),
            total_started: self.total_started.load(Ordering::SeqCst),
            total_stopped: self.total_stopped.load(Ordering::SeqCst),
        }
    }
}
