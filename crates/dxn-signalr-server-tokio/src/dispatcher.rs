//! Core HTTP connection dispatcher (`HttpConnectionDispatcher`) routing negotiate, refresh,
//! WebSockets, Server-Sent Events, Long Polling (`GET`/`POST`/`DELETE`), and stateful reconnect.

use std::{collections::BTreeMap, sync::Arc};

use dxn_signalr_protocol::{TransferFormat, TransportKind};
use dxn_signalr_server::{
    ClaimsPrincipal, ConnectionHandler, HttpContextFeature, InherentKeepAliveFeature, RawFrame,
    ServerError,
};
use futures_util::StreamExt;

use crate::{
    auth::claims_principal_content_equals,
    manager::{
        HttpConnectionContext, HttpConnectionManager, HttpConnectionStatus, SetTransportState,
        UserUpdateResult,
    },
    negotiate::{apply_maximum_authentication_expiration, NegotiateHandler},
    options::HttpConnectionDispatcherOptions,
    refresh::{RefreshHandler, HEADER_CONNECTION_TOKEN},
    transports::{
        is_sse_request, LongPollingTransport, ServerSentEventsTransport, SSE_CONTENT_TYPE,
    },
};

const HEADER_VALUE_NO_CACHE: &str = "no-cache";
const HEADER_VALUE_NO_CACHE_NO_STORE: &str = "no-cache, no-store";
const HEADER_VALUE_EPOCH_DATE: &str = "Thu, 01 Jan 1970 00:00:00 GMT";

/// Activity/telemetry tags attached to long-running SignalR transport connections
/// (mirrors ASP.NET Core `IHttpActivityFeature` `"http.long_running" = "true"` tag).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct HttpActivityFeature {
    /// Key-value telemetry tags recorded on the HTTP request activity.
    pub tags: BTreeMap<String, String>,
}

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

impl DispatchRequest {
    /// Looks up a query parameter case-insensitively.
    pub fn query_param(&self, name: &str) -> Option<&str> {
        self.query.get(name).map(String::as_str).or_else(|| {
            self.query
                .iter()
                .find(|(k, _)| k.eq_ignore_ascii_case(name))
                .map(|(_, v)| v.as_str())
        })
    }

    /// Looks up an HTTP header value case-insensitively.
    pub fn header(&self, name: &str) -> Option<&str> {
        self.headers.get(name).map(String::as_str).or_else(|| {
            self.headers
                .iter()
                .find(|(k, _)| k.eq_ignore_ascii_case(name))
                .map(|(_, v)| v.as_str())
        })
    }

    /// Collects all header values matching `name` case-insensitively.
    pub fn headers_named(&self, name: &str) -> Vec<&str> {
        self.headers
            .iter()
            .filter(|(k, _)| k.eq_ignore_ascii_case(name))
            .map(|(_, v)| v.as_str())
            .collect()
    }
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

impl DispatchResponse {
    fn plain(status: u16, body: impl Into<Vec<u8>>) -> Self {
        let mut headers = BTreeMap::new();
        headers.insert("content-type".to_string(), "text/plain".to_string());
        Self {
            status,
            headers,
            body: body.into(),
            buffering_disabled: false,
            request_timeout_disabled: false,
        }
    }

    fn json(status: u16, body: Vec<u8>) -> Self {
        let mut headers = BTreeMap::new();
        headers.insert("content-type".to_string(), "application/json".to_string());
        headers.insert("content-length".to_string(), body.len().to_string());
        Self {
            status,
            headers,
            body,
            buffering_disabled: false,
            request_timeout_disabled: false,
        }
    }

    fn add_no_cache_headers(&mut self) {
        self.headers.insert(
            "cache-control".to_string(),
            HEADER_VALUE_NO_CACHE_NO_STORE.to_string(),
        );
        self.headers
            .insert("pragma".to_string(), HEADER_VALUE_NO_CACHE.to_string());
        self.headers
            .insert("expires".to_string(), HEADER_VALUE_EPOCH_DATE.to_string());
    }
}

/// Result of preparing a transport connection prior to streaming (used by live Axum/Hyper
/// WebSocket and SSE handlers).
pub enum PreparedConnection {
    /// Connection validated and ready for transport execution.
    Ready(Arc<HttpConnectionContext>),
    /// Request rejected with an immediate HTTP response (`400`/`403`/`404`/`409`).
    Rejected(DispatchResponse),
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
        request: DispatchRequest,
        options: &HttpConnectionDispatcherOptions,
    ) -> Result<DispatchResponse, ServerError> {
        if !request.method.eq_ignore_ascii_case("POST") {
            return Ok(DispatchResponse::plain(405, Vec::new()));
        }

        let negotiate_version = request
            .query_param("negotiateVersion")
            .map(ToString::to_string);
        let use_stateful_reconnect = request
            .query_param("useStatefulReconnect")
            .is_some_and(|v| v.eq_ignore_ascii_case("true"));
        let now_ms = self.manager.clock().now_epoch_ms();
        let has_auth = request.has_authenticate_result
            || request
                .user
                .as_ref()
                .is_some_and(|u| u.expires_utc_ms.is_some());

        let (status, body) = NegotiateHandler::handle_negotiate_with_auth_result(
            &self.manager,
            &request.endpoint_key,
            options,
            negotiate_version.as_deref(),
            use_stateful_reconnect,
            request.user,
            has_auth,
            now_ms,
        )?;

        Ok(DispatchResponse::json(status, body))
    }

    /// Dispatches a `/refresh` request.
    pub async fn execute_refresh(
        &self,
        request: DispatchRequest,
        options: &HttpConnectionDispatcherOptions,
    ) -> Result<DispatchResponse, ServerError> {
        let header_token = request
            .header(HEADER_CONNECTION_TOKEN)
            .map(ToString::to_string);
        let query_token = request.query_param("id").map(ToString::to_string);
        let now_ms = self.manager.clock().now_epoch_ms();

        let resp = RefreshHandler::handle_refresh(
            &self.manager,
            &request.endpoint_key,
            options,
            &request.method,
            header_token.as_deref(),
            query_token.as_deref(),
            request.user,
            request.has_authenticate_result,
            now_ms,
        )
        .await?;

        if resp.status == 405 {
            Ok(DispatchResponse::plain(405, resp.body))
        } else {
            Ok(DispatchResponse::json(resp.status, resp.body))
        }
    }

    /// Validates and prepares a connection for live WebSocket or SSE streaming in Axum/Hyper.
    pub async fn prepare_transport_connection(
        &self,
        request: &DispatchRequest,
        transport: TransportKind,
        options: &HttpConnectionDispatcherOptions,
    ) -> Result<PreparedConnection, ServerError> {
        let connection = match transport {
            TransportKind::WebSockets => {
                match self.get_or_create_websocket_connection(request, options) {
                    Ok(conn) => conn,
                    Err(resp) => return Ok(PreparedConnection::Rejected(resp)),
                }
            }
            TransportKind::ServerSentEvents | TransportKind::LongPolling => {
                match self.get_existing_connection(request, transport == TransportKind::LongPolling)
                {
                    Ok(conn) => conn,
                    Err(resp) => return Ok(PreparedConnection::Rejected(resp)),
                }
            }
            _ => {
                return Ok(PreparedConnection::Rejected(DispatchResponse::plain(
                    404,
                    "Unsupported transport",
                )))
            }
        };

        if let Some(rejection) = self
            .ensure_connection_state(&connection, request, transport, options)
            .await?
        {
            return Ok(PreparedConnection::Rejected(rejection));
        }

        Ok(PreparedConnection::Ready(connection))
    }

    /// Dispatches a transport request (`GET`/`CONNECT` WS/SSE/LP, `POST` send, `DELETE` terminate)
    /// to `handler`.
    pub async fn execute(
        &self,
        request: DispatchRequest,
        options: &HttpConnectionDispatcherOptions,
        handler: Arc<dyn ConnectionHandler>,
    ) -> Result<DispatchResponse, ServerError> {
        if request.method.eq_ignore_ascii_case("POST") {
            return self.process_send(&request).await;
        }
        if request.method.eq_ignore_ascii_case("DELETE") {
            return self.process_delete(&request).await;
        }
        if !request.method.eq_ignore_ascii_case("GET")
            && !request.method.eq_ignore_ascii_case("CONNECT")
        {
            return Ok(DispatchResponse::plain(405, Vec::new()));
        }

        let accept_headers = request.headers_named("accept");
        let transport = if is_sse_request(&accept_headers) {
            TransportKind::ServerSentEvents
        } else if request.is_websocket_request || request.method.eq_ignore_ascii_case("CONNECT") {
            TransportKind::WebSockets
        } else {
            TransportKind::LongPolling
        };

        let connection = match self
            .prepare_transport_connection(&request, transport, options)
            .await?
        {
            PreparedConnection::Ready(conn) => conn,
            PreparedConnection::Rejected(resp) => return Ok(resp),
        };

        match transport {
            TransportKind::ServerSentEvents => self.execute_sse(connection, handler).await,
            TransportKind::LongPolling => {
                self.execute_long_polling(connection, options, handler)
                    .await
            }
            TransportKind::WebSockets => {
                self.execute_websocket_in_process(connection, &request, handler)
                    .await
            }
            _ => Ok(DispatchResponse::plain(404, "Unsupported transport")),
        }
    }

    async fn process_send(
        &self,
        request: &DispatchRequest,
    ) -> Result<DispatchResponse, ServerError> {
        let connection = match self.get_existing_connection(request, false) {
            Ok(c) => c,
            Err(resp) => return Ok(resp),
        };

        // Client must establish the transport via GET before sending via POST.
        let Some(transport) = connection.transport_type() else {
            return Ok(DispatchResponse::plain(400, Vec::new()));
        };

        if transport == TransportKind::WebSockets {
            return Ok(DispatchResponse::plain(
                405,
                "POST requests are not allowed for WebSocket connections.",
            ));
        }

        if !connection.is_user_associated_with_connection(request.user.as_ref()) {
            return Ok(DispatchResponse::plain(
                403,
                "The user associated with this connection changed.",
            ));
        }

        if connection.status() == HttpConnectionStatus::Disposed {
            return Ok(DispatchResponse::plain(404, Vec::new()));
        }

        let frame = match connection.transfer_format() {
            TransferFormat::Text => match String::from_utf8(request.body.clone()) {
                Ok(text) => RawFrame::Text(text),
                Err(_) => RawFrame::Binary(request.body.clone()),
            },
            TransferFormat::Binary => RawFrame::Binary(request.body.clone()),
        };

        match connection.write_inbound(frame).await {
            Ok(()) => Ok(DispatchResponse::plain(200, Vec::new())),
            Err(ServerError::ConnectionNotFound(_)) => Ok(DispatchResponse::plain(404, Vec::new())),
            Err(ServerError::Io(_)) => Ok(DispatchResponse::plain(400, Vec::new())),
            Err(other) => Err(other),
        }
    }

    async fn process_delete(
        &self,
        request: &DispatchRequest,
    ) -> Result<DispatchResponse, ServerError> {
        let connection = match self.get_existing_connection(request, false) {
            Ok(c) => c,
            Err(resp) => return Ok(resp),
        };

        if connection.transport_type() != Some(TransportKind::LongPolling) {
            return Ok(DispatchResponse::plain(
                400,
                "Cannot terminate this connection using the DELETE endpoint.",
            ));
        }

        if !connection.is_user_associated_with_connection(request.user.as_ref()) {
            return Ok(DispatchResponse::plain(
                403,
                "The user associated with this connection changed.",
            ));
        }

        let manager = self.manager.clone();
        let conn_clone = connection.clone();
        tokio::spawn(async move {
            let _ = manager.dispose_and_remove(&conn_clone, false).await;
        });

        Ok(DispatchResponse::plain(202, Vec::new()))
    }

    fn get_existing_connection(
        &self,
        request: &DispatchRequest,
        add_no_cache: bool,
    ) -> Result<Arc<HttpConnectionContext>, DispatchResponse> {
        let token = request.query_param("id").filter(|t| !t.is_empty());
        let Some(token) = token else {
            let mut resp = DispatchResponse::plain(400, "Connection ID required");
            if add_no_cache {
                resp.add_no_cache_headers();
            }
            return Err(resp);
        };

        let Some(conn) = self
            .manager
            .try_get_connection_for_endpoint(token, &request.endpoint_key)
        else {
            let mut resp = DispatchResponse::plain(404, "No Connection with that ID");
            if add_no_cache {
                resp.add_no_cache_headers();
            }
            return Err(resp);
        };

        if conn.status() == HttpConnectionStatus::Disposed {
            let mut resp = DispatchResponse::plain(404, "No Connection with that ID");
            if add_no_cache {
                resp.add_no_cache_headers();
            }
            return Err(resp);
        }

        Ok(conn)
    }

    fn get_or_create_websocket_connection(
        &self,
        request: &DispatchRequest,
        options: &HttpConnectionDispatcherOptions,
    ) -> Result<Arc<HttpConnectionContext>, DispatchResponse> {
        let token = request.query_param("id").filter(|t| !t.is_empty());
        match token {
            None => Ok(self.manager.create_connection_with_options(
                0,
                &request.endpoint_key,
                options,
                false,
                None,
                false,
            )),
            Some(tok) => {
                let Some(conn) = self
                    .manager
                    .try_get_connection_for_endpoint(tok, &request.endpoint_key)
                else {
                    return Err(DispatchResponse::plain(404, "No Connection with that ID"));
                };
                if conn.status() == HttpConnectionStatus::Disposed {
                    return Err(DispatchResponse::plain(404, "No Connection with that ID"));
                }
                Ok(conn)
            }
        }
    }

    async fn ensure_connection_state(
        &self,
        connection: &Arc<HttpConnectionContext>,
        request: &DispatchRequest,
        transport: TransportKind,
        options: &HttpConnectionDispatcherOptions,
    ) -> Result<Option<DispatchResponse>, ServerError> {
        let is_lp = transport == TransportKind::LongPolling;
        let supported = options.transports.contains(transport)
            && (transport != TransportKind::WebSockets || options.websockets_supported);
        if !supported {
            let mut resp = DispatchResponse::plain(
                404,
                format!(
                    "{} transport not supported by this end point type",
                    transport.name()
                ),
            );
            if is_lp {
                resp.add_no_cache_headers();
            }
            return Ok(Some(resp));
        }

        if connection.has_negotiated_user()
            && (connection.user().is_none() || connection.transport_type().is_none())
            && !connection.is_user_associated_with_connection(request.user.as_ref())
        {
            let mut resp =
                DispatchResponse::plain(403, "The user associated with this connection changed.");
            if is_lp {
                resp.add_no_cache_headers();
            }
            return Ok(Some(resp));
        }

        match connection.try_set_transport(transport) {
            SetTransportState::Success => {
                self.manager.record_transport_started(connection);
            }
            SetTransportState::AlreadyActive => {
                let mut resp = DispatchResponse::plain(409, Vec::new());
                if is_lp {
                    resp.add_no_cache_headers();
                }
                return Ok(Some(resp));
            }
            SetTransportState::CannotChange => {
                let mut resp =
                    DispatchResponse::plain(400, "Cannot change transports mid-connection");
                if is_lp {
                    resp.add_no_cache_headers();
                }
                return Ok(Some(resp));
            }
        }

        let is_stateful_reconnect = transport == TransportKind::WebSockets
            && connection.is_stateful_reconnect_enabled()
            && connection.is_application_started();
        let now_ms = self.manager.clock().now_epoch_ms();
        let mut user_refresh_handled = false;

        if let Some(current_user) = connection.user() {
            if connection.client_reconnect_expected() {
                let incoming = request
                    .user
                    .clone()
                    .unwrap_or_else(ClaimsPrincipal::anonymous);
                let can_refresh = options.enable_authentication_refresh
                    && (transport == TransportKind::LongPolling || is_stateful_reconnect)
                    && !incoming.is_windows()
                    && !current_user.is_windows();

                if !can_refresh {
                    if !connection.is_user_associated_with_connection(Some(&incoming)) {
                        let mut resp = DispatchResponse::plain(
                            403,
                            "The user associated with this connection changed.",
                        );
                        if is_lp {
                            resp.add_no_cache_headers();
                        }
                        return Ok(Some(resp));
                    }
                } else {
                    let new_exp = if request.has_authenticate_result {
                        apply_maximum_authentication_expiration(
                            incoming.expires_utc_ms,
                            options,
                            now_ms,
                        )
                    } else {
                        connection.authentication_expiration_ms()
                    };
                    let principal_changed =
                        !claims_principal_content_equals(&current_user, &incoming)
                            || new_exp != connection.authentication_expiration_ms();
                    let stale = matches!(
                        (new_exp, connection.authentication_expiration_ms()),
                        (Some(n), Some(c)) if n < c
                    );

                    user_refresh_handled = true;
                    let mut user_refresh_applied = false;

                    if principal_changed && !stale {
                        if transport == TransportKind::LongPolling
                            && !options.use_legacy_long_polling_authentication_refresh
                            && !connection.is_user_associated_with_connection(Some(&incoming))
                        {
                            let body = br#"{"error":"authentication_refresh_required"}"#.to_vec();
                            let mut resp = DispatchResponse::json(409, body);
                            resp.add_no_cache_headers();
                            return Ok(Some(resp));
                        }

                        let update_result = connection
                            .update_user_with_policy(
                                incoming.clone(),
                                new_exp,
                                options.on_authentication_refresh.as_ref(),
                            )
                            .await?;

                        match update_result {
                            UserUpdateResult::Rejected => {
                                let mut resp = DispatchResponse::plain(
                                    403,
                                    "The user associated with this connection changed.",
                                );
                                if is_lp {
                                    resp.add_no_cache_headers();
                                }
                                return Ok(Some(resp));
                            }
                            UserUpdateResult::AdditionalPolicyRejected => {
                                let body = br#"{"error":"permission_change_rejected"}"#.to_vec();
                                let mut resp = DispatchResponse::json(403, body);
                                if is_lp {
                                    resp.add_no_cache_headers();
                                }
                                let _ = self.manager.dispose_and_remove(connection, false).await;
                                return Ok(Some(resp));
                            }
                            UserUpdateResult::Updated => {
                                user_refresh_applied = true;
                            }
                            UserUpdateResult::Stale => {}
                        }
                    }

                    if !user_refresh_applied
                        && !connection.is_user_associated_with_connection(Some(&incoming))
                    {
                        let mut resp = DispatchResponse::plain(
                            403,
                            "The user associated with this connection changed.",
                        );
                        if is_lp {
                            resp.add_no_cache_headers();
                        }
                        return Ok(Some(resp));
                    }
                }
            }
        }

        // Record the long-running HTTP activity tag (matches ASP.NET Core ExecuteAsync).
        let mut tags = BTreeMap::new();
        tags.insert("http.long_running".to_string(), "true".to_string());
        connection.features().set(HttpActivityFeature { tags });

        // Configure transport-specific features.
        if transport == TransportKind::LongPolling {
            connection.features().set(InherentKeepAliveFeature {
                has_inherent_keep_alive: true,
            });
            if connection.features().get::<HttpContextFeature>().is_none() {
                connection.features().set(HttpContextFeature {
                    path: request.path.clone(),
                    query: request.query.clone(),
                    headers: request.headers.clone(),
                    remote_addr: None,
                    scheme: Some("http".to_string()),
                });
            }
        } else {
            connection.features().set(HttpContextFeature {
                path: request.path.clone(),
                query: request.query.clone(),
                headers: request.headers.clone(),
                remote_addr: None,
                scheme: Some("http".to_string()),
            });
        }

        if transport == TransportKind::ServerSentEvents {
            connection.set_supported_formats(vec![TransferFormat::Text]);
            connection.set_transfer_format(TransferFormat::Text);
        }

        if !user_refresh_handled {
            connection.set_user_and_release_negotiated_user(request.user.clone());
            if request.has_authenticate_result {
                let raw_exp = request.user.as_ref().and_then(|u| u.expires_utc_ms);
                let effective_exp = if request
                    .user
                    .as_ref()
                    .is_some_and(ClaimsPrincipal::is_windows)
                {
                    None
                } else {
                    apply_maximum_authentication_expiration(raw_exp, options, now_ms)
                };
                connection.set_authentication_expiration_ms(effective_exp);
            }
        }

        Ok(None)
    }

    async fn execute_sse(
        &self,
        connection: Arc<HttpConnectionContext>,
        handler: Arc<dyn ConnectionHandler>,
    ) -> Result<DispatchResponse, ServerError> {
        match connection.try_activate() {
            Ok(()) => {}
            Err(HttpConnectionStatus::Active) => {
                return Ok(DispatchResponse::plain(409, Vec::new()))
            }
            Err(HttpConnectionStatus::Disposed) => {
                return Ok(DispatchResponse::plain(404, Vec::new()))
            }
            Err(HttpConnectionStatus::Inactive) => {}
        }

        let _app_done = connection.ensure_application_started(handler);

        let mut messages: Vec<Vec<u8>> = Vec::new();
        {
            let mut rx = connection.lock_outbound_rx().await;
            while let Some(frame) = rx.next().await {
                let bytes = frame.into_bytes();
                connection.on_outbound_consumed(bytes.len());
                messages.push(bytes);
            }
        }

        let slices: Vec<&[u8]> = messages.iter().map(Vec::as_slice).collect();
        let body = ServerSentEventsTransport::new().encode_stream(&slices)?;

        let _ = self.manager.dispose_and_remove(&connection, true).await;

        let mut headers = BTreeMap::new();
        headers.insert("content-type".to_string(), SSE_CONTENT_TYPE.to_string());
        headers.insert("cache-control".to_string(), "no-cache,no-store".to_string());
        headers.insert("pragma".to_string(), HEADER_VALUE_NO_CACHE.to_string());
        headers.insert("content-encoding".to_string(), "identity".to_string());

        Ok(DispatchResponse {
            status: 200,
            headers,
            body,
            buffering_disabled: true,
            request_timeout_disabled: true,
        })
    }

    async fn execute_long_polling(
        &self,
        connection: Arc<HttpConnectionContext>,
        options: &HttpConnectionDispatcherOptions,
        handler: Arc<dyn ConnectionHandler>,
    ) -> Result<DispatchResponse, ServerError> {
        if !connection.cancel_previous_poll().await {
            let mut resp = DispatchResponse::plain(204, Vec::new());
            resp.add_no_cache_headers();
            return Ok(resp);
        }

        match connection.try_activate() {
            Ok(()) => {}
            Err(HttpConnectionStatus::Active) => {
                let mut resp = DispatchResponse::plain(409, Vec::new());
                resp.add_no_cache_headers();
                return Ok(resp);
            }
            Err(HttpConnectionStatus::Disposed) => {
                let mut resp = DispatchResponse::plain(404, Vec::new());
                resp.add_no_cache_headers();
                return Ok(resp);
            }
            Err(HttpConnectionStatus::Inactive) => {}
        }

        let (poll_cancel, _poll_guard) = connection.register_active_poll();
        let now_ms = self.manager.clock().now_epoch_ms();

        // First Long Polling GET initializes the connection and returns an immediate empty 200 OK.
        if !connection.is_application_started() {
            let _ = connection.ensure_application_started(handler);
            connection.mark_inactive(now_ms);
            let mut headers = BTreeMap::new();
            headers.insert(
                "content-type".to_string(),
                "application/octet-stream".to_string(),
            );
            headers.insert("content-length".to_string(), "0".to_string());
            let mut resp = DispatchResponse {
                status: 200,
                headers,
                body: Vec::new(),
                buffering_disabled: false,
                request_timeout_disabled: true,
            };
            resp.add_no_cache_headers();
            return Ok(resp);
        }

        let lp = LongPollingTransport::new(options.long_polling.clone());
        let lp_resp = {
            let mut rx = connection.lock_outbound_rx().await;
            lp.poll_raw_frames(&mut rx, poll_cancel.clone()).await?
        };

        if lp_resp.status == 204 {
            let superseded = poll_cancel.is_cancelled()
                && !connection.is_application_completed()
                && connection.status() != HttpConnectionStatus::Disposed;
            if superseded {
                connection.mark_inactive(self.manager.clock().now_epoch_ms());
                drop(_poll_guard);
            } else {
                drop(_poll_guard);
                let _ = self.manager.dispose_and_remove(&connection, false).await;
            }
            let mut resp = DispatchResponse::plain(204, Vec::new());
            resp.add_no_cache_headers();
            resp.request_timeout_disabled = true;
            return Ok(resp);
        }

        connection.mark_inactive(self.manager.clock().now_epoch_ms());
        let mut headers = BTreeMap::new();
        if lp_resp.body.is_empty() {
            headers.insert("content-type".to_string(), "text/plain".to_string());
            headers.insert("content-length".to_string(), "0".to_string());
        } else {
            headers.insert(
                "content-type".to_string(),
                "application/octet-stream".to_string(),
            );
            headers.insert("content-length".to_string(), lp_resp.body.len().to_string());
        }

        let mut resp = DispatchResponse {
            status: 200,
            headers,
            body: lp_resp.body,
            buffering_disabled: false,
            request_timeout_disabled: true,
        };
        resp.add_no_cache_headers();
        Ok(resp)
    }

    async fn execute_websocket_in_process(
        &self,
        connection: Arc<HttpConnectionContext>,
        request: &DispatchRequest,
        handler: Arc<dyn ConnectionHandler>,
    ) -> Result<DispatchResponse, ServerError> {
        if connection.is_stateful_reconnect_enabled() && !connection.cancel_previous_poll().await {
            return Ok(DispatchResponse::plain(204, Vec::new()));
        }

        match connection.try_activate() {
            Ok(()) => {}
            Err(HttpConnectionStatus::Active) => {
                return Ok(DispatchResponse::plain(409, Vec::new()))
            }
            Err(HttpConnectionStatus::Disposed) => {
                return Ok(DispatchResponse::plain(404, Vec::new()))
            }
            Err(HttpConnectionStatus::Inactive) => {}
        }

        let (poll_cancel, _poll_guard) = connection.register_active_poll();
        let _app_done = connection.ensure_application_started(handler);

        if !request.body.is_empty() {
            let frame = match connection.transfer_format() {
                TransferFormat::Text => match String::from_utf8(request.body.clone()) {
                    Ok(s) => RawFrame::Text(s),
                    Err(_) => RawFrame::Binary(request.body.clone()),
                },
                TransferFormat::Binary => RawFrame::Binary(request.body.clone()),
            };
            let _ = connection.write_inbound(frame).await;
        }
        if !connection.is_stateful_reconnect_enabled() {
            connection.complete_inbound();
        }

        let cancel_notify = Arc::new(tokio::sync::Notify::new());
        let notify_clone = cancel_notify.clone();
        poll_cancel.register(move || notify_clone.notify_one());

        let mut out_body = Vec::new();
        {
            let mut rx = connection.lock_outbound_rx().await;
            loop {
                if poll_cancel.is_cancelled() {
                    break;
                }
                tokio::select! {
                    biased;
                    frame = rx.next() => {
                        match frame {
                            Some(frame) => {
                                let bytes = frame.into_bytes();
                                connection.on_outbound_consumed(bytes.len());
                                out_body.extend_from_slice(&bytes);
                            }
                            None => break,
                        }
                    }
                    _ = cancel_notify.notified() => break,
                }
            }
        }

        let superseded = poll_cancel.is_cancelled()
            && !connection.is_application_completed()
            && connection.status() != HttpConnectionStatus::Disposed;
        if superseded {
            connection.mark_inactive(self.manager.clock().now_epoch_ms());
            drop(_poll_guard);
        } else if !connection.is_stateful_reconnect_enabled()
            || connection.is_application_completed()
        {
            drop(_poll_guard);
            let _ = self.manager.dispose_and_remove(&connection, true).await;
        } else {
            connection.mark_inactive(self.manager.clock().now_epoch_ms());
            drop(_poll_guard);
        }

        Ok(DispatchResponse {
            status: 200,
            headers: BTreeMap::new(),
            body: out_body,
            buffering_disabled: false,
            request_timeout_disabled: true,
        })
    }
}
