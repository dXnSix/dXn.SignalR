//! Axum/Hyper routing adapters (`SignalRRouterExt::map_hub`, `map_connection_handler`),
//! raw Hyper `Service` supporting HTTP/1.1 Upgrade + HTTP/2 Extended CONNECT (RFC 8441),
//! optional `rustls` TLS listener helpers, and endpoint metadata models matching
//! `MapConnectionHandlerTests` and `MapSignalRTests`.

use std::{collections::BTreeMap, future::Future, pin::Pin, sync::Arc};

use bytes::Bytes;
use dxn_signalr_protocol::{TransferFormat, TransportKind};
use dxn_signalr_server::{
    AuthorizationMetadata, ClaimsPrincipal, ConnectionHandler, HubConnectionHandler, ServerError,
};
use futures_util::StreamExt;
use http::{HeaderMap, HeaderName, HeaderValue, Method, Request, Response, StatusCode, Version};
use http_body_util::{BodyExt, Full, StreamBody};
use hyper::body::{Frame, Incoming};
use hyper_util::rt::{TokioExecutor, TokioIo};
use tokio::io::{AsyncRead, AsyncWrite};
use tokio_websockets::{Config, ServerBuilder};

use crate::{
    dispatcher::{DispatchRequest, DispatchResponse, HttpConnectionDispatcher, PreparedConnection},
    manager::HttpConnectionStatus,
    options::HttpConnectionDispatcherOptions,
    transports::{
        compute_websocket_accept_key, format_sse_message, is_sse_request,
        is_websocket_upgrade_headers, websockets::parse_offered_sub_protocols, WebSocketsTransport,
        SSE_CONTENT_TYPE, SSE_INITIAL_MESSAGE,
    },
};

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

fn normalize_pattern_base(pattern: &str) -> String {
    let trimmed = pattern.trim_end_matches('/');
    if trimmed.is_empty() {
        String::new()
    } else {
        trimmed.to_string()
    }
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
        pattern: &str,
        _handler: Arc<dyn ConnectionHandler>,
        endpoint_auth: Vec<AuthorizationMetadata>,
        options: HttpConnectionDispatcherOptions,
    ) -> Result<&mut [MappedEndpoint], ServerError> {
        let base = normalize_pattern_base(pattern);
        let mut combined_auth = endpoint_auth;
        combined_auth.extend(options.authorization_data.iter().cloned());

        let start_idx = self.endpoints.len();

        // 1. Primary execute endpoint (`<pattern>`), with DisableRequestTimeout metadata.
        self.endpoints.push(MappedEndpoint {
            pattern: pattern.to_string(),
            is_negotiate: false,
            is_authentication_refresh: false,
            disable_request_timeout: true,
            hub_name: None,
            authorization: combined_auth.clone(),
            cors_policy: None,
            options: options.clone(),
        });

        // 2. Negotiate endpoint (`<pattern>/negotiate`).
        self.endpoints.push(MappedEndpoint {
            pattern: format!("{base}/negotiate"),
            is_negotiate: true,
            is_authentication_refresh: false,
            disable_request_timeout: false,
            hub_name: None,
            authorization: combined_auth.clone(),
            cors_policy: None,
            options: options.clone(),
        });

        // 3. Optional authentication refresh endpoint (`<pattern>/refresh`).
        if options.enable_authentication_refresh {
            self.endpoints.push(MappedEndpoint {
                pattern: format!("{base}/refresh"),
                is_negotiate: false,
                is_authentication_refresh: true,
                disable_request_timeout: false,
                hub_name: None,
                authorization: combined_auth,
                cors_policy: None,
                options,
            });
        }

        Ok(&mut self.endpoints[start_idx..])
    }

    /// Maps a [`HubConnectionHandler`] at `pattern`, validating SignalR service registration and
    /// attaching `HubMetadata` and hub authorization metadata.
    pub fn map_hub(
        &mut self,
        pattern: &str,
        handler: Arc<HubConnectionHandler>,
        options: HttpConnectionDispatcherOptions,
    ) -> Result<&mut [MappedEndpoint], ServerError> {
        if !self.signalr_registered {
            return Err(ServerError::InvalidOperation(
                "Unable to find the required services. Please add all the required services by calling 'AddSignalR'.".to_string(),
            ));
        }

        let descriptor = handler.dispatcher().descriptor();
        let hub_name = descriptor.hub_name.clone();
        let hub_auth = descriptor.authorization_metadata.clone();
        let conn_handler: Arc<dyn ConnectionHandler> = handler;

        let endpoints = self.map_connection_handler(pattern, conn_handler, hub_auth, options)?;
        for ep in endpoints.iter_mut() {
            ep.hub_name = Some(hub_name.clone());
        }
        Ok(endpoints)
    }

    /// Returns all currently mapped endpoints.
    pub fn endpoints(&self) -> &[MappedEndpoint] {
        &self.endpoints
    }
}

/// Optional request-level principal extractor installed as an HTTP request extension.
#[derive(Clone, Debug)]
pub struct RequestPrincipalExtension(pub ClaimsPrincipal);

fn parse_query_map(query: Option<&str>) -> BTreeMap<String, String> {
    let mut map = BTreeMap::new();
    let Some(raw) = query else {
        return map;
    };
    for pair in raw.split('&') {
        if pair.is_empty() {
            continue;
        }
        let (k, v) = pair.split_once('=').unwrap_or((pair, ""));
        map.insert(percent_decode(k), percent_decode(v));
    }
    map
}

fn percent_decode(input: &str) -> String {
    let bytes = input.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        match bytes[i] {
            b'+' => {
                out.push(b' ');
                i += 1;
            }
            b'%' if i + 2 < bytes.len() => {
                if let (Some(h), Some(l)) = (hex_val(bytes[i + 1]), hex_val(bytes[i + 2])) {
                    out.push((h << 4) | l);
                    i += 3;
                } else {
                    out.push(b'%');
                    i += 1;
                }
            }
            b => {
                out.push(b);
                i += 1;
            }
        }
    }
    String::from_utf8_lossy(&out).into_owned()
}

fn hex_val(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}

fn header_map_to_btree(headers: &HeaderMap) -> BTreeMap<String, String> {
    let mut map = BTreeMap::new();
    for (name, value) in headers {
        if let Ok(val) = value.to_str() {
            let key = name.as_str().to_ascii_lowercase();
            map.entry(key)
                .and_modify(|existing: &mut String| {
                    existing.push_str(", ");
                    existing.push_str(val);
                })
                .or_insert_with(|| val.to_string());
        }
    }
    map
}

fn dispatch_response_to_http_full(resp: DispatchResponse) -> Response<BoxBody> {
    let status = StatusCode::from_u16(resp.status).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
    let mut builder = Response::builder().status(status);
    for (k, v) in resp.headers {
        if let (Ok(name), Ok(val)) = (
            HeaderName::from_bytes(k.as_bytes()),
            HeaderValue::from_str(&v),
        ) {
            builder = builder.header(name, val);
        }
    }
    builder
        .body(full_body(Bytes::from(resp.body)))
        .unwrap_or_else(|_| Response::new(full_body(Bytes::new())))
}

/// Boxed HTTP response body supporting both fixed payloads and live SSE streams.
pub type BoxBody = http_body_util::combinators::BoxBody<Bytes, std::convert::Infallible>;

fn full_body(bytes: Bytes) -> BoxBody {
    Full::new(bytes).boxed()
}

/// Raw Hyper [`hyper::service::Service`] serving a single SignalR endpoint (`<pattern>`,
/// `<pattern>/negotiate`, and optional `<pattern>/refresh`) with full HTTP/1.1 Upgrade AND
/// HTTP/2 Extended CONNECT (RFC 8441) WebSockets, live SSE streaming, and Long Polling.
#[derive(Clone)]
pub struct SignalRHyperService {
    pattern: String,
    negotiate_path: String,
    refresh_path: String,
    dispatcher: Arc<HttpConnectionDispatcher>,
    handler: Arc<dyn ConnectionHandler>,
    options: Arc<HttpConnectionDispatcherOptions>,
}

impl SignalRHyperService {
    /// Creates a new [`SignalRHyperService`] mounted at `pattern`.
    pub fn new(
        pattern: impl Into<String>,
        dispatcher: Arc<HttpConnectionDispatcher>,
        handler: Arc<dyn ConnectionHandler>,
        options: HttpConnectionDispatcherOptions,
    ) -> Self {
        let pattern = pattern.into();
        let base = normalize_pattern_base(&pattern);
        Self {
            negotiate_path: format!("{base}/negotiate"),
            refresh_path: format!("{base}/refresh"),
            pattern,
            dispatcher,
            handler,
            options: Arc::new(options),
        }
    }

    /// Handles an incoming Hyper HTTP/1.1 or HTTP/2 request.
    pub async fn handle_request(&self, req: Request<Incoming>) -> Response<BoxBody> {
        let method = req.method().clone();
        let version = req.version();
        let path = req.uri().path().to_string();
        let query = parse_query_map(req.uri().query());
        let headers = req.headers().clone();
        let header_map = header_map_to_btree(&headers);
        let user = req
            .extensions()
            .get::<RequestPrincipalExtension>()
            .map(|ext| ext.0.clone());
        let has_auth = user.is_some();

        let extended_proto = req
            .extensions()
            .get::<hyper::ext::Protocol>()
            .map(|p| p.as_str().to_string());
        let is_ws =
            is_websocket_upgrade_headers(method.as_str(), &headers, extended_proto.as_deref());

        // Route: /negotiate
        if path == self.negotiate_path {
            let dispatch_req = DispatchRequest {
                method: method.as_str().to_string(),
                endpoint_key: self.pattern.clone(),
                path,
                query,
                headers: header_map,
                body: Vec::new(),
                is_websocket_request: false,
                user,
                has_authenticate_result: has_auth,
            };
            return match self
                .dispatcher
                .execute_negotiate(dispatch_req, &self.options)
                .await
            {
                Ok(resp) => dispatch_response_to_http_full(resp),
                Err(_) => Response::builder()
                    .status(StatusCode::INTERNAL_SERVER_ERROR)
                    .body(full_body(Bytes::new()))
                    .unwrap_or_else(|_| Response::new(full_body(Bytes::new()))),
            };
        }

        // Route: /refresh
        if path == self.refresh_path {
            let dispatch_req = DispatchRequest {
                method: method.as_str().to_string(),
                endpoint_key: self.pattern.clone(),
                path,
                query,
                headers: header_map,
                body: Vec::new(),
                is_websocket_request: false,
                user,
                has_authenticate_result: has_auth,
            };
            return match self
                .dispatcher
                .execute_refresh(dispatch_req, &self.options)
                .await
            {
                Ok(resp) => dispatch_response_to_http_full(resp),
                Err(_) => Response::builder()
                    .status(StatusCode::INTERNAL_SERVER_ERROR)
                    .body(full_body(Bytes::new()))
                    .unwrap_or_else(|_| Response::new(full_body(Bytes::new()))),
            };
        }

        if path != self.pattern {
            return Response::builder()
                .status(StatusCode::NOT_FOUND)
                .body(full_body(Bytes::new()))
                .unwrap_or_else(|_| Response::new(full_body(Bytes::new())));
        }

        // Route: WebSockets (HTTP/1.1 Upgrade OR HTTP/2 Extended CONNECT RFC 8441)
        if is_ws && (method == Method::GET || method == Method::CONNECT) {
            let dispatch_req = DispatchRequest {
                method: method.as_str().to_string(),
                endpoint_key: self.pattern.clone(),
                path,
                query,
                headers: header_map,
                body: Vec::new(),
                is_websocket_request: true,
                user,
                has_authenticate_result: has_auth,
            };
            let connection = match self
                .dispatcher
                .prepare_transport_connection(
                    &dispatch_req,
                    TransportKind::WebSockets,
                    &self.options,
                )
                .await
            {
                Ok(PreparedConnection::Ready(c)) => c,
                Ok(PreparedConnection::Rejected(resp)) => {
                    return dispatch_response_to_http_full(resp);
                }
                Err(_) => {
                    return Response::builder()
                        .status(StatusCode::INTERNAL_SERVER_ERROR)
                        .body(full_body(Bytes::new()))
                        .unwrap_or_else(|_| Response::new(full_body(Bytes::new())));
                }
            };

            if connection.is_stateful_reconnect_enabled()
                && !connection.cancel_previous_poll().await
            {
                return Response::builder()
                    .status(StatusCode::NO_CONTENT)
                    .body(full_body(Bytes::new()))
                    .unwrap_or_else(|_| Response::new(full_body(Bytes::new())));
            }

            match connection.status() {
                HttpConnectionStatus::Active => {
                    return Response::builder()
                        .status(StatusCode::CONFLICT)
                        .body(full_body(Bytes::new()))
                        .unwrap_or_else(|_| Response::new(full_body(Bytes::new())));
                }
                HttpConnectionStatus::Disposed => {
                    return Response::builder()
                        .status(StatusCode::NOT_FOUND)
                        .body(full_body(Bytes::new()))
                        .unwrap_or_else(|_| Response::new(full_body(Bytes::new())));
                }
                HttpConnectionStatus::Inactive => {
                    connection.set_status(HttpConnectionStatus::Active);
                }
            }

            let ws_transport = WebSocketsTransport::new(self.options.web_sockets.clone());
            let offered = parse_offered_sub_protocols(&headers);
            let selected_subproto = ws_transport.select_sub_protocol(&offered);

            let on_upgrade = hyper::upgrade::on(req);
            let manager = self.dispatcher.manager().clone();
            let handler = self.handler.clone();

            let (cancel, poll_guard) = connection.register_active_poll();
            let _ = connection.ensure_application_started(handler);

            tokio::spawn(async move {
                let _guard = poll_guard;
                match on_upgrade.await {
                    Ok(upgraded) => {
                        let io = TokioIo::new(upgraded);
                        let ws_stream = ServerBuilder::new().config(Config::default()).serve(io);
                        let graceful = ws_transport
                            .run_stream(ws_stream, connection.clone(), cancel)
                            .await
                            .unwrap_or(false);
                        if graceful || !connection.client_reconnect_expected() {
                            let _ = manager.dispose_and_remove(&connection, true).await;
                        } else {
                            connection.mark_inactive(manager.clock().now_epoch_ms());
                        }
                    }
                    Err(err) => {
                        log::error!("WebSocket upgrade failed: {err}");
                        let _ = manager.dispose_and_remove(&connection, false).await;
                    }
                }
            });

            let mut resp_builder = if version == Version::HTTP_2 && method == Method::CONNECT {
                // RFC 8441: HTTP/2 Extended CONNECT succeeds with 200 OK.
                Response::builder().status(StatusCode::OK)
            } else {
                let key = headers
                    .get(http::header::SEC_WEBSOCKET_KEY)
                    .and_then(|v| v.to_str().ok())
                    .unwrap_or_default();
                let accept = compute_websocket_accept_key(key);
                Response::builder()
                    .status(StatusCode::SWITCHING_PROTOCOLS)
                    .header(http::header::UPGRADE, "websocket")
                    .header(http::header::CONNECTION, "Upgrade")
                    .header(http::header::SEC_WEBSOCKET_ACCEPT, accept)
            };

            if let Some(proto) = selected_subproto {
                if let Ok(val) = HeaderValue::from_str(&proto) {
                    resp_builder = resp_builder.header(http::header::SEC_WEBSOCKET_PROTOCOL, val);
                }
            }

            return resp_builder
                .body(full_body(Bytes::new()))
                .unwrap_or_else(|_| Response::new(full_body(Bytes::new())));
        }

        // Route: live Server-Sent Events streaming (`GET` with `Accept: text/event-stream`)
        let accept_values: Vec<&str> = headers
            .get_all(http::header::ACCEPT)
            .iter()
            .filter_map(|v| v.to_str().ok())
            .collect();
        if method == Method::GET && is_sse_request(&accept_values) {
            let dispatch_req = DispatchRequest {
                method: method.as_str().to_string(),
                endpoint_key: self.pattern.clone(),
                path,
                query,
                headers: header_map,
                body: Vec::new(),
                is_websocket_request: false,
                user,
                has_authenticate_result: has_auth,
            };
            let connection = match self
                .dispatcher
                .prepare_transport_connection(
                    &dispatch_req,
                    TransportKind::ServerSentEvents,
                    &self.options,
                )
                .await
            {
                Ok(PreparedConnection::Ready(c)) => c,
                Ok(PreparedConnection::Rejected(resp)) => {
                    return dispatch_response_to_http_full(resp);
                }
                Err(_) => {
                    return Response::builder()
                        .status(StatusCode::INTERNAL_SERVER_ERROR)
                        .body(full_body(Bytes::new()))
                        .unwrap_or_else(|_| Response::new(full_body(Bytes::new())));
                }
            };

            match connection.status() {
                HttpConnectionStatus::Active => {
                    return Response::builder()
                        .status(StatusCode::CONFLICT)
                        .body(full_body(Bytes::new()))
                        .unwrap_or_else(|_| Response::new(full_body(Bytes::new())));
                }
                HttpConnectionStatus::Disposed => {
                    return Response::builder()
                        .status(StatusCode::NOT_FOUND)
                        .body(full_body(Bytes::new()))
                        .unwrap_or_else(|_| Response::new(full_body(Bytes::new())));
                }
                HttpConnectionStatus::Inactive => {
                    connection.set_status(HttpConnectionStatus::Active);
                }
            }

            connection.set_supported_formats(vec![TransferFormat::Text]);
            connection.set_transfer_format(TransferFormat::Text);
            let _ = connection.ensure_application_started(self.handler.clone());

            let (mut chunk_tx, chunk_rx) = futures_channel::mpsc::channel::<
                Result<Frame<Bytes>, std::convert::Infallible>,
            >(64);
            let _ = chunk_tx.try_send(Ok(Frame::data(Bytes::from_static(SSE_INITIAL_MESSAGE))));

            let manager = self.dispatcher.manager().clone();
            tokio::spawn(async move {
                use futures_util::SinkExt;
                let mut rx = connection.lock_outbound_rx().await;
                while let Some(frame) = rx.next().await {
                    let raw = frame.into_bytes();
                    connection.on_outbound_consumed(raw.len());
                    if let Ok(formatted) = format_sse_message(&raw) {
                        if chunk_tx
                            .send(Ok(Frame::data(Bytes::from(formatted))))
                            .await
                            .is_err()
                        {
                            break;
                        }
                    }
                }
                drop(rx);
                let _ = manager.dispose_and_remove(&connection, true).await;
            });

            let body = BodyExt::boxed(StreamBody::new(chunk_rx));
            return Response::builder()
                .status(StatusCode::OK)
                .header(http::header::CONTENT_TYPE, SSE_CONTENT_TYPE)
                .header(http::header::CACHE_CONTROL, "no-cache,no-store")
                .header(http::header::PRAGMA, "no-cache")
                .header(http::header::CONTENT_ENCODING, "identity")
                .body(body)
                .unwrap_or_else(|_| Response::new(full_body(Bytes::new())));
        }

        // Route: Long Polling (`GET`, `POST`, `DELETE`) or unsupported method (`405`).
        let body_bytes = match req.into_body().collect().await {
            Ok(collected) => collected.to_bytes().to_vec(),
            Err(_) => {
                return Response::builder()
                    .status(StatusCode::BAD_REQUEST)
                    .body(full_body(Bytes::new()))
                    .unwrap_or_else(|_| Response::new(full_body(Bytes::new())));
            }
        };

        let dispatch_req = DispatchRequest {
            method: method.as_str().to_string(),
            endpoint_key: self.pattern.clone(),
            path,
            query,
            headers: header_map,
            body: body_bytes,
            is_websocket_request: false,
            user,
            has_authenticate_result: has_auth,
        };

        match self
            .dispatcher
            .execute(dispatch_req, &self.options, self.handler.clone())
            .await
        {
            Ok(resp) => dispatch_response_to_http_full(resp),
            Err(_) => Response::builder()
                .status(StatusCode::INTERNAL_SERVER_ERROR)
                .body(full_body(Bytes::new()))
                .unwrap_or_else(|_| Response::new(full_body(Bytes::new()))),
        }
    }
}

impl hyper::service::Service<Request<Incoming>> for SignalRHyperService {
    type Response = Response<BoxBody>;
    type Error = std::convert::Infallible;
    type Future = Pin<Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send>>;

    fn call(&self, req: Request<Incoming>) -> Self::Future {
        let this = self.clone();
        Box::pin(async move { Ok(this.handle_request(req).await) })
    }
}

/// Serves a single HTTP/1.1 connection (with WebSocket Upgrade support) using `service`.
pub async fn serve_http1_connection<I>(
    io: I,
    service: SignalRHyperService,
) -> Result<(), ServerError>
where
    I: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    hyper::server::conn::http1::Builder::new()
        .serve_connection(TokioIo::new(io), service)
        .with_upgrades()
        .await
        .map_err(|e| ServerError::Io(e.to_string()))
}

/// Serves a single HTTP/2 connection with RFC 8441 Extended CONNECT WebSockets enabled.
pub async fn serve_http2_connection<I>(
    io: I,
    service: SignalRHyperService,
) -> Result<(), ServerError>
where
    I: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    hyper::server::conn::http2::Builder::new(TokioExecutor::new())
        .enable_connect_protocol()
        .serve_connection(TokioIo::new(io), service)
        .await
        .map_err(|e| ServerError::Io(e.to_string()))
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
fn axum_response_from_dispatch(resp: DispatchResponse) -> axum::response::Response {
    let status = StatusCode::from_u16(resp.status).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
    let mut builder = Response::builder().status(status);
    for (k, v) in resp.headers {
        if let (Ok(name), Ok(val)) = (
            HeaderName::from_bytes(k.as_bytes()),
            HeaderValue::from_str(&v),
        ) {
            builder = builder.header(name, val);
        }
    }
    builder
        .body(axum::body::Body::from(resp.body))
        .unwrap_or_else(|_| axum::response::Response::new(axum::body::Body::empty()))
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
        pattern: &str,
        dispatcher: Arc<HttpConnectionDispatcher>,
        handler: Arc<dyn ConnectionHandler>,
        options: HttpConnectionDispatcherOptions,
    ) -> Self {
        use axum::routing::any;

        let base = normalize_pattern_base(pattern);
        let endpoint_key = Arc::new(pattern.to_string());
        let opts = Arc::new(options);

        // 1. `<pattern>/negotiate`
        let neg_dispatcher = dispatcher.clone();
        let neg_opts = opts.clone();
        let neg_key = endpoint_key.clone();
        let negotiate_route = format!("{base}/negotiate");

        let mut router = self.route(
            &negotiate_route,
            any(move |req: axum::extract::Request| {
                let dispatcher = neg_dispatcher.clone();
                let opts = neg_opts.clone();
                let endpoint_key = neg_key.clone();
                async move {
                    let dispatch_req = DispatchRequest {
                        method: req.method().as_str().to_string(),
                        endpoint_key: (*endpoint_key).clone(),
                        path: req.uri().path().to_string(),
                        query: parse_query_map(req.uri().query()),
                        headers: header_map_to_btree(req.headers()),
                        body: Vec::new(),
                        is_websocket_request: false,
                        user: req
                            .extensions()
                            .get::<RequestPrincipalExtension>()
                            .map(|e| e.0.clone()),
                        has_authenticate_result: req
                            .extensions()
                            .get::<RequestPrincipalExtension>()
                            .is_some(),
                    };
                    match dispatcher.execute_negotiate(dispatch_req, &opts).await {
                        Ok(resp) => axum_response_from_dispatch(resp),
                        Err(_) => axum::response::Response::builder()
                            .status(StatusCode::INTERNAL_SERVER_ERROR)
                            .body(axum::body::Body::empty())
                            .unwrap_or_else(|_| {
                                axum::response::Response::new(axum::body::Body::empty())
                            }),
                    }
                }
            }),
        );

        // 2. `<pattern>/refresh` (when enabled)
        if opts.enable_authentication_refresh {
            let ref_dispatcher = dispatcher.clone();
            let ref_opts = opts.clone();
            let ref_key = endpoint_key.clone();
            let refresh_route = format!("{base}/refresh");
            router = router.route(
                &refresh_route,
                any(move |req: axum::extract::Request| {
                    let dispatcher = ref_dispatcher.clone();
                    let opts = ref_opts.clone();
                    let endpoint_key = ref_key.clone();
                    async move {
                        let dispatch_req = DispatchRequest {
                            method: req.method().as_str().to_string(),
                            endpoint_key: (*endpoint_key).clone(),
                            path: req.uri().path().to_string(),
                            query: parse_query_map(req.uri().query()),
                            headers: header_map_to_btree(req.headers()),
                            body: Vec::new(),
                            is_websocket_request: false,
                            user: req
                                .extensions()
                                .get::<RequestPrincipalExtension>()
                                .map(|e| e.0.clone()),
                            has_authenticate_result: req
                                .extensions()
                                .get::<RequestPrincipalExtension>()
                                .is_some(),
                        };
                        match dispatcher.execute_refresh(dispatch_req, &opts).await {
                            Ok(resp) => axum_response_from_dispatch(resp),
                            Err(_) => axum::response::Response::builder()
                                .status(StatusCode::INTERNAL_SERVER_ERROR)
                                .body(axum::body::Body::empty())
                                .unwrap_or_else(|_| {
                                    axum::response::Response::new(axum::body::Body::empty())
                                }),
                        }
                    }
                }),
            );
        }

        // 3. `<pattern>` (WebSockets HTTP/1.1 + HTTP/2 RFC 8441, live SSE, Long Polling)
        let exec_dispatcher = dispatcher;
        let exec_handler = handler;
        let exec_opts = opts;
        let exec_key = endpoint_key;

        router.route(
            pattern,
            any(move |req: axum::extract::Request| {
                let dispatcher = exec_dispatcher.clone();
                let handler = exec_handler.clone();
                let opts = exec_opts.clone();
                let endpoint_key = exec_key.clone();
                async move {
                    let method = req.method().clone();
                    let version = req.version();
                    let path = req.uri().path().to_string();
                    let query = parse_query_map(req.uri().query());
                    let headers = req.headers().clone();
                    let header_map = header_map_to_btree(&headers);
                    let user = req
                        .extensions()
                        .get::<RequestPrincipalExtension>()
                        .map(|e| e.0.clone());
                    let has_auth = user.is_some();
                    let extended_proto = req
                        .extensions()
                        .get::<hyper::ext::Protocol>()
                        .map(|p| p.as_str().to_string());
                    let is_ws = is_websocket_upgrade_headers(
                        method.as_str(),
                        &headers,
                        extended_proto.as_deref(),
                    );

                    // WebSockets upgrade path
                    if is_ws && (method == Method::GET || method == Method::CONNECT) {
                        let dispatch_req = DispatchRequest {
                            method: method.as_str().to_string(),
                            endpoint_key: (*endpoint_key).clone(),
                            path,
                            query,
                            headers: header_map,
                            body: Vec::new(),
                            is_websocket_request: true,
                            user,
                            has_authenticate_result: has_auth,
                        };
                        let connection = match dispatcher
                            .prepare_transport_connection(
                                &dispatch_req,
                                TransportKind::WebSockets,
                                &opts,
                            )
                            .await
                        {
                            Ok(PreparedConnection::Ready(c)) => c,
                            Ok(PreparedConnection::Rejected(resp)) => {
                                return axum_response_from_dispatch(resp);
                            }
                            Err(_) => {
                                return axum::response::Response::builder()
                                    .status(StatusCode::INTERNAL_SERVER_ERROR)
                                    .body(axum::body::Body::empty())
                                    .unwrap_or_else(|_| {
                                        axum::response::Response::new(axum::body::Body::empty())
                                    });
                            }
                        };

                        if connection.is_stateful_reconnect_enabled()
                            && !connection.cancel_previous_poll().await
                        {
                            return axum::response::Response::builder()
                                .status(StatusCode::NO_CONTENT)
                                .body(axum::body::Body::empty())
                                .unwrap_or_else(|_| {
                                    axum::response::Response::new(axum::body::Body::empty())
                                });
                        }

                        match connection.status() {
                            HttpConnectionStatus::Active => {
                                return axum::response::Response::builder()
                                    .status(StatusCode::CONFLICT)
                                    .body(axum::body::Body::empty())
                                    .unwrap_or_else(|_| {
                                        axum::response::Response::new(axum::body::Body::empty())
                                    });
                            }
                            HttpConnectionStatus::Disposed => {
                                return axum::response::Response::builder()
                                    .status(StatusCode::NOT_FOUND)
                                    .body(axum::body::Body::empty())
                                    .unwrap_or_else(|_| {
                                        axum::response::Response::new(axum::body::Body::empty())
                                    });
                            }
                            HttpConnectionStatus::Inactive => {
                                connection.set_status(HttpConnectionStatus::Active);
                            }
                        }

                        let ws_transport = WebSocketsTransport::new(opts.web_sockets.clone());
                        let offered = parse_offered_sub_protocols(&headers);
                        let selected_subproto = ws_transport.select_sub_protocol(&offered);
                        let on_upgrade = hyper::upgrade::on(req);
                        let manager = dispatcher.manager().clone();

                        let (cancel, poll_guard) = connection.register_active_poll();
                        let _ = connection.ensure_application_started(handler);

                        tokio::spawn(async move {
                            let _guard = poll_guard;
                            if let Ok(upgraded) = on_upgrade.await {
                                let io = TokioIo::new(upgraded);
                                let ws_stream =
                                    ServerBuilder::new().config(Config::default()).serve(io);
                                let graceful = ws_transport
                                    .run_stream(ws_stream, connection.clone(), cancel)
                                    .await
                                    .unwrap_or(false);
                                if graceful || !connection.client_reconnect_expected() {
                                    let _ = manager.dispose_and_remove(&connection, true).await;
                                } else {
                                    connection.mark_inactive(manager.clock().now_epoch_ms());
                                }
                            } else {
                                let _ = manager.dispose_and_remove(&connection, false).await;
                            }
                        });

                        let mut builder = if version == Version::HTTP_2 && method == Method::CONNECT
                        {
                            Response::builder().status(StatusCode::OK)
                        } else {
                            let key = headers
                                .get(http::header::SEC_WEBSOCKET_KEY)
                                .and_then(|v| v.to_str().ok())
                                .unwrap_or_default();
                            let accept = compute_websocket_accept_key(key);
                            Response::builder()
                                .status(StatusCode::SWITCHING_PROTOCOLS)
                                .header(http::header::UPGRADE, "websocket")
                                .header(http::header::CONNECTION, "Upgrade")
                                .header(http::header::SEC_WEBSOCKET_ACCEPT, accept)
                        };
                        if let Some(proto) = selected_subproto {
                            if let Ok(val) = HeaderValue::from_str(&proto) {
                                builder = builder.header(http::header::SEC_WEBSOCKET_PROTOCOL, val);
                            }
                        }
                        return builder.body(axum::body::Body::empty()).unwrap_or_else(|_| {
                            axum::response::Response::new(axum::body::Body::empty())
                        });
                    }

                    // Live SSE streaming path
                    let accept_values: Vec<&str> = headers
                        .get_all(http::header::ACCEPT)
                        .iter()
                        .filter_map(|v| v.to_str().ok())
                        .collect();
                    if method == Method::GET && is_sse_request(&accept_values) {
                        let dispatch_req = DispatchRequest {
                            method: method.as_str().to_string(),
                            endpoint_key: (*endpoint_key).clone(),
                            path,
                            query,
                            headers: header_map,
                            body: Vec::new(),
                            is_websocket_request: false,
                            user,
                            has_authenticate_result: has_auth,
                        };
                        let connection = match dispatcher
                            .prepare_transport_connection(
                                &dispatch_req,
                                TransportKind::ServerSentEvents,
                                &opts,
                            )
                            .await
                        {
                            Ok(PreparedConnection::Ready(c)) => c,
                            Ok(PreparedConnection::Rejected(resp)) => {
                                return axum_response_from_dispatch(resp);
                            }
                            Err(_) => {
                                return axum::response::Response::builder()
                                    .status(StatusCode::INTERNAL_SERVER_ERROR)
                                    .body(axum::body::Body::empty())
                                    .unwrap_or_else(|_| {
                                        axum::response::Response::new(axum::body::Body::empty())
                                    });
                            }
                        };

                        match connection.status() {
                            HttpConnectionStatus::Active => {
                                return axum::response::Response::builder()
                                    .status(StatusCode::CONFLICT)
                                    .body(axum::body::Body::empty())
                                    .unwrap_or_else(|_| {
                                        axum::response::Response::new(axum::body::Body::empty())
                                    });
                            }
                            HttpConnectionStatus::Disposed => {
                                return axum::response::Response::builder()
                                    .status(StatusCode::NOT_FOUND)
                                    .body(axum::body::Body::empty())
                                    .unwrap_or_else(|_| {
                                        axum::response::Response::new(axum::body::Body::empty())
                                    });
                            }
                            HttpConnectionStatus::Inactive => {
                                connection.set_status(HttpConnectionStatus::Active);
                            }
                        }

                        connection.set_supported_formats(vec![TransferFormat::Text]);
                        connection.set_transfer_format(TransferFormat::Text);
                        let _ = connection.ensure_application_started(handler);

                        let (mut chunk_tx, chunk_rx) = futures_channel::mpsc::channel::<
                            Result<Bytes, std::convert::Infallible>,
                        >(64);
                        let _ = chunk_tx.try_send(Ok(Bytes::from_static(SSE_INITIAL_MESSAGE)));
                        let manager = dispatcher.manager().clone();

                        tokio::spawn(async move {
                            use futures_util::SinkExt;
                            let mut rx = connection.lock_outbound_rx().await;
                            while let Some(frame) = rx.next().await {
                                let raw = frame.into_bytes();
                                connection.on_outbound_consumed(raw.len());
                                if let Ok(formatted) = format_sse_message(&raw) {
                                    if chunk_tx.send(Ok(Bytes::from(formatted))).await.is_err() {
                                        break;
                                    }
                                }
                            }
                            drop(rx);
                            let _ = manager.dispose_and_remove(&connection, true).await;
                        });

                        return Response::builder()
                            .status(StatusCode::OK)
                            .header(http::header::CONTENT_TYPE, SSE_CONTENT_TYPE)
                            .header(http::header::CACHE_CONTROL, "no-cache,no-store")
                            .header(http::header::PRAGMA, "no-cache")
                            .header(http::header::CONTENT_ENCODING, "identity")
                            .body(axum::body::Body::from_stream(chunk_rx))
                            .unwrap_or_else(|_| {
                                axum::response::Response::new(axum::body::Body::empty())
                            });
                    }

                    // Long Polling (`GET`, `POST`, `DELETE`) and `405` fallback
                    let body_bytes = match req.into_body().collect().await {
                        Ok(collected) => collected.to_bytes().to_vec(),
                        Err(_) => {
                            return axum::response::Response::builder()
                                .status(StatusCode::BAD_REQUEST)
                                .body(axum::body::Body::empty())
                                .unwrap_or_else(|_| {
                                    axum::response::Response::new(axum::body::Body::empty())
                                });
                        }
                    };
                    let dispatch_req = DispatchRequest {
                        method: method.as_str().to_string(),
                        endpoint_key: (*endpoint_key).clone(),
                        path,
                        query,
                        headers: header_map,
                        body: body_bytes,
                        is_websocket_request: false,
                        user,
                        has_authenticate_result: has_auth,
                    };
                    match dispatcher.execute(dispatch_req, &opts, handler).await {
                        Ok(resp) => axum_response_from_dispatch(resp),
                        Err(_) => axum::response::Response::builder()
                            .status(StatusCode::INTERNAL_SERVER_ERROR)
                            .body(axum::body::Body::empty())
                            .unwrap_or_else(|_| {
                                axum::response::Response::new(axum::body::Body::empty())
                            }),
                    }
                }
            }),
        )
    }
}

/// Optional `rustls` TLS server helper supporting ALPN negotiation for HTTP/2 (`h2`) and HTTP/1.1
/// (`http/1.1`), matching `dXn.SignalR`'s `rustls` conventions.
#[cfg(feature = "tls")]
pub mod tls {
    use std::sync::Arc;

    use dxn_signalr_server::ServerError;
    use rustls::ServerConfig;
    use rustls_pki_types::{CertificateDer, PrivateKeyDer};
    use tokio::net::TcpStream;
    use tokio_rustls::{server::TlsStream, TlsAcceptor};

    use super::{serve_http1_connection, serve_http2_connection, SignalRHyperService};

    /// Builds a [`TlsAcceptor`] configured with `certs` and `key` and ALPN protocols
    /// `["h2", "http/1.1"]`.
    pub fn build_tls_acceptor(
        certs: Vec<CertificateDer<'static>>,
        key: PrivateKeyDer<'static>,
        enable_http2: bool,
    ) -> Result<TlsAcceptor, ServerError> {
        #[allow(deprecated)]
        let provider = Arc::new(rustls::crypto::ring::default_provider());
        let mut config = ServerConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .map_err(|e| ServerError::Internal(format!("TLS protocol config error: {e}")))?
            .with_no_client_auth()
            .with_single_cert(certs, key)
            .map_err(|e| ServerError::Internal(format!("TLS certificate error: {e}")))?;

        config.alpn_protocols = if enable_http2 {
            vec![b"h2".to_vec(), b"http/1.1".to_vec()]
        } else {
            vec![b"http/1.1".to_vec()]
        };

        Ok(TlsAcceptor::from(Arc::new(config)))
    }

    /// Accepts a TLS connection and serves it over HTTP/2 (when ALPN selected `h2`, with RFC 8441
    /// Extended CONNECT enabled) or HTTP/1.1 (with WebSocket Upgrade enabled).
    pub async fn serve_tls_connection(
        acceptor: &TlsAcceptor,
        stream: TcpStream,
        service: SignalRHyperService,
    ) -> Result<(), ServerError> {
        let tls_stream: TlsStream<TcpStream> = acceptor
            .accept(stream)
            .await
            .map_err(|e| ServerError::Io(format!("TLS handshake failed: {e}")))?;
        let is_h2 = tls_stream.get_ref().1.alpn_protocol() == Some(b"h2");
        if is_h2 {
            serve_http2_connection(tls_stream, service).await
        } else {
            serve_http1_connection(tls_stream, service).await
        }
    }
}
