mod hubs;
mod runtime;
mod state;

use std::{
    net::SocketAddr,
    pin::Pin,
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc,
    },
    task::{Context, Poll},
    time::Duration,
};

use axum::{
    body::Body,
    extract::Request,
    http::{header, HeaderName, HeaderValue, Method, StatusCode},
    middleware::{self, Next},
    response::{IntoResponse, Response},
    routing::{get, post},
    Json, Router,
};
use base64::{engine::general_purpose::STANDARD, Engine as _};
use dxn_signalr_protocol::Transports;
use dxn_signalr_server::{
    Claim, ClaimsIdentity, ClaimsPrincipal, ConnectionHandler, DefaultHubActivator,
    DefaultHubDispatcher, DynamicHub, HubContext, HubOptions, ServiceProvider, CLAIM_NAME,
};
use dxn_signalr_server_tokio::{
    axum::tls::build_tls_acceptor, compute_websocket_accept_key, is_websocket_upgrade_headers,
    ConnectionOptions, HttpConnectionDispatcher, HttpConnectionDispatcherOptions,
    HttpConnectionManager, RequestPrincipalExtension, SignalRRouterExt,
};
use http_body_util::BodyExt;
use hyper_util::{
    rt::{TokioExecutor, TokioIo},
    service::TowerToHyperService,
};
use rustls_pki_types::{pem::PemObject, CertificateDer, PrivateKeyDer};
use tokio::{
    io::{AsyncRead, AsyncWrite, ReadBuf},
    net::{TcpListener, TcpStream},
};
use tokio_websockets::{Config, ServerBuilder};

use crate::{
    hubs::{
        build_auth_hub_descriptor, build_connected_hub_descriptor, build_liveness_hub_descriptor,
        build_token_hub_descriptor, ConnectedHub, TestHub, GENERATION_CLAIM, SOURCE_CLAIM,
    },
    runtime::{TokioHubHandler, TrackingLifetimeManager},
    state::{describe_http_request, TcpAbortHandle, TestState},
};

#[derive(Clone, Copy)]
struct TcpSocketId(u64);

struct AbortableTcpStream {
    inner: Option<TcpStream>,
    handle: Arc<TcpAbortHandle>,
    abort_fut: Pin<Box<tokio::sync::futures::OwnedNotified>>,
    socket_id: u64,
    state: TestState,
}

impl AbortableTcpStream {
    fn new(
        stream: TcpStream,
        socket_id: u64,
        handle: Arc<TcpAbortHandle>,
        state: TestState,
    ) -> Self {
        // Use a small wrapper around the handle's notify; drop the underlying TCP stream as soon as aborted.
        let _ = &handle;
        let notify_ref = Arc::new(tokio::sync::Notify::new());
        let h_clone = handle.clone();
        let n_clone = notify_ref.clone();
        tokio::spawn(async move {
            h_clone.notified().await;
            n_clone.notify_waiters();
        });
        Self {
            inner: Some(stream),
            handle,
            abort_fut: Box::pin(notify_ref.notified_owned()),
            socket_id,
            state,
        }
    }

    fn check_aborted(&mut self, cx: &mut Context<'_>) -> bool {
        if self.handle.is_aborted() {
            self.inner = None;
            return true;
        }
        if Pin::new(&mut self.abort_fut).poll(cx).is_ready() {
            self.inner = None;
            return true;
        }
        false
    }
}

impl Drop for AbortableTcpStream {
    fn drop(&mut self) {
        self.state.unregister_tcp_socket(self.socket_id);
    }
}

impl AsyncRead for AbortableTcpStream {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        if self.check_aborted(cx) {
            return Poll::Ready(Ok(()));
        }
        match self.inner.as_mut() {
            Some(stream) => Pin::new(stream).poll_read(cx, buf),
            None => Poll::Ready(Ok(())),
        }
    }
}

impl AsyncWrite for AbortableTcpStream {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<std::io::Result<usize>> {
        if self.check_aborted(cx) {
            return Poll::Ready(Err(std::io::Error::new(
                std::io::ErrorKind::BrokenPipe,
                "aborted by test control",
            )));
        }
        match self.inner.as_mut() {
            Some(stream) => Pin::new(stream).poll_write(cx, buf),
            None => Poll::Ready(Err(std::io::Error::new(
                std::io::ErrorKind::BrokenPipe,
                "aborted by test control",
            ))),
        }
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        if self.check_aborted(cx) {
            return Poll::Ready(Err(std::io::Error::new(
                std::io::ErrorKind::BrokenPipe,
                "aborted by test control",
            )));
        }
        match self.inner.as_mut() {
            Some(stream) => Pin::new(stream).poll_flush(cx),
            None => Poll::Ready(Ok(())),
        }
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        if self.check_aborted(cx) {
            return Poll::Ready(Ok(()));
        }
        match self.inner.as_mut() {
            Some(stream) => Pin::new(stream).poll_shutdown(cx),
            None => Poll::Ready(Ok(())),
        }
    }
}

use std::future::Future;

const TEST_USER: &str = "e2e-user";
const TEST_PASSWORD: &str = "e2e-password";
const TEST_TOKEN: &str = "e2e-token";
const TEST_BEARER_USER: &str = "e2e-bearer";

fn build_test_hub_handler(state: &TestState, options: HubOptions) -> Arc<dyn ConnectionHandler> {
    let lifetime = Arc::new(TrackingLifetimeManager::new(state.clone()));
    let hub_context = HubContext::<TestHub>::new(lifetime.clone());
    let hub = Arc::new(TestHub::new(state.clone(), hub_context));
    let descriptor = Arc::new(
        TestHub::build_hub_descriptor("TestHub", hub.clone())
            .expect("TestHub descriptor builds cleanly"),
    );
    let services = Arc::new(ServiceProvider::new());
    services.register_arc(hub.clone());
    let factory_state = state.clone();
    let factory_lifetime = lifetime.clone();
    let activator = Arc::new(DefaultHubActivator::new(move || {
        TestHub::new(
            factory_state.clone(),
            HubContext::<TestHub>::new(factory_lifetime.clone()),
        )
    }));
    let dispatcher = Arc::new(DefaultHubDispatcher::new(
        descriptor,
        activator,
        lifetime.clone(),
        options.clone(),
        services,
    ));
    Arc::new(TokioHubHandler::new(
        dispatcher,
        lifetime,
        options,
        state.clone(),
    ))
}

fn build_connected_handler(state: &TestState) -> Arc<dyn ConnectionHandler> {
    let mut options = HubOptions::new();
    options.enable_detailed_errors = Some(true);
    let lifetime = Arc::new(TrackingLifetimeManager::new(state.clone()));
    let descriptor = Arc::new(
        build_connected_hub_descriptor(state.clone()).expect("ConnectedHub descriptor builds"),
    );
    let services = Arc::new(ServiceProvider::new());
    let activator = Arc::new(DefaultHubActivator::new(|| ConnectedHub));
    let dispatcher = Arc::new(DefaultHubDispatcher::new(
        descriptor,
        activator,
        lifetime.clone(),
        options.clone(),
        services,
    ));
    Arc::new(TokioHubHandler::new(
        dispatcher,
        lifetime,
        options,
        state.clone(),
    ))
}

fn build_dynamic_handler(
    state: &TestState,
    descriptor: dxn_signalr_server::HubDescriptor,
    options: HubOptions,
) -> Arc<dyn ConnectionHandler> {
    let lifetime = Arc::new(TrackingLifetimeManager::new(state.clone()));
    let services = Arc::new(ServiceProvider::new());
    let activator = Arc::new(DefaultHubActivator::new(|| DynamicHub));
    let dispatcher = Arc::new(DefaultHubDispatcher::new(
        Arc::new(descriptor),
        activator,
        lifetime.clone(),
        options.clone(),
        services,
    ));
    Arc::new(TokioHubHandler::new(
        dispatcher,
        lifetime,
        options,
        state.clone(),
    ))
}

fn parse_query_param(query: Option<&str>, key: &str) -> Option<String> {
    let raw = query?;
    for pair in raw.split('&') {
        if let Some((k, v)) = pair.split_once('=') {
            if k.eq_ignore_ascii_case(key) {
                return Some(percent_decode(v));
            }
        }
    }
    None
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
                let hi = (bytes[i + 1] as char).to_digit(16);
                let lo = (bytes[i + 2] as char).to_digit(16);
                if let (Some(h), Some(l)) = (hi, lo) {
                    out.push(((h << 4) | l) as u8);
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

fn make_principal(name: &str, scheme: &str, claims: Vec<Claim>) -> ClaimsPrincipal {
    let mut identity = ClaimsIdentity::authenticated(scheme, claims);
    identity.name = Some(name.to_string());
    ClaimsPrincipal {
        identities: vec![identity],
        ..Default::default()
    }
}

fn authenticate_test_auth(state: &TestState, req: &Request) -> Result<ClaimsPrincipal, StatusCode> {
    if let Some(auth) = req
        .headers()
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
    {
        if let Some(encoded) = auth
            .strip_prefix("Basic ")
            .or_else(|| auth.strip_prefix("basic "))
        {
            let decoded = STANDARD
                .decode(encoded.trim())
                .ok()
                .and_then(|b| String::from_utf8(b).ok())
                .unwrap_or_default();
            if decoded == format!("{TEST_USER}:{TEST_PASSWORD}") {
                return Ok(make_principal(
                    TEST_USER,
                    "Basic",
                    vec![
                        Claim::new(CLAIM_NAME, TEST_USER),
                        Claim::new(SOURCE_CLAIM, "header"),
                    ],
                ));
            }
            return Err(StatusCode::UNAUTHORIZED);
        }
        if let Some(token) = auth
            .strip_prefix("Bearer ")
            .or_else(|| auth.strip_prefix("bearer "))
        {
            if token.trim() == TEST_TOKEN {
                return Ok(make_principal(
                    TEST_BEARER_USER,
                    "Bearer",
                    vec![
                        Claim::new(CLAIM_NAME, TEST_BEARER_USER),
                        Claim::new(SOURCE_CLAIM, "header"),
                    ],
                ));
            }
            return Err(StatusCode::UNAUTHORIZED);
        }
        return Err(StatusCode::UNAUTHORIZED);
    }

    if let Some(token) = parse_query_param(req.uri().query(), "access_token") {
        if token == TEST_TOKEN {
            return Ok(make_principal(
                TEST_BEARER_USER,
                "Bearer",
                vec![
                    Claim::new(CLAIM_NAME, TEST_BEARER_USER),
                    Claim::new(SOURCE_CLAIM, "access_token"),
                ],
            ));
        }
        return Err(StatusCode::UNAUTHORIZED);
    }

    if let Some(conn_token) = parse_query_param(req.uri().query(), "id") {
        if let Some((name, scheme)) = state.get_auth_token_user(&conn_token) {
            return Ok(make_principal(
                &name,
                &scheme,
                vec![
                    Claim::new(CLAIM_NAME, name.clone()),
                    Claim::new(SOURCE_CLAIM, "token-binding"),
                ],
            ));
        }
    }

    Err(StatusCode::UNAUTHORIZED)
}

fn authenticate_rotating_token(
    state: &TestState,
    req: &Request,
) -> Result<ClaimsPrincipal, StatusCode> {
    let token = req
        .headers()
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .and_then(|auth| {
            auth.strip_prefix("Bearer ")
                .or_else(|| auth.strip_prefix("bearer "))
        })
        .map(|t| t.trim().to_string())
        .or_else(|| parse_query_param(req.uri().query(), "access_token"));

    let Some(token) = token.filter(|t| !t.is_empty()) else {
        return Err(StatusCode::UNAUTHORIZED);
    };
    let Some(gen) = state.validate_rotating_token(&token) else {
        return Err(StatusCode::UNAUTHORIZED);
    };
    Ok(make_principal(
        "e2e-rotating",
        "Bearer",
        vec![
            Claim::new(CLAIM_NAME, "e2e-rotating"),
            Claim::new(GENERATION_CLAIM, gen.to_string()),
        ],
    ))
}

fn add_cors_headers(resp: &mut Response) {
    let headers = resp.headers_mut();
    headers.insert(
        header::ACCESS_CONTROL_ALLOW_ORIGIN,
        HeaderValue::from_static("*"),
    );
    headers.insert(
        header::ACCESS_CONTROL_ALLOW_HEADERS,
        HeaderValue::from_static("*"),
    );
    headers.insert(
        header::ACCESS_CONTROL_ALLOW_METHODS,
        HeaderValue::from_static("*"),
    );
    headers.insert(
        HeaderName::from_static("access-control-expose-headers"),
        HeaderValue::from_static("*"),
    );
}

async fn test_controls_middleware(
    axum::extract::State(state): axum::extract::State<TestState>,
    mut req: Request,
    next: Next,
) -> Response {
    if req.method() == Method::OPTIONS {
        let mut resp = StatusCode::NO_CONTENT.into_response();
        add_cors_headers(&mut resp);
        return resp;
    }

    let path = req.uri().path().to_string();
    let method = req.method().clone();
    let version = req.version();

    // 1. Negotiate counting, recording, delay, and rejection.
    if method == Method::POST && path.to_ascii_lowercase().ends_with("/negotiate") {
        let hub_path = &path[..path.len() - "/negotiate".len()];
        state.count_negotiate(hub_path);
        let desc = describe_http_request(req.headers(), req.uri().query(), version, "negotiate");
        state.record_negotiate(hub_path, desc);
        if let Some(delay) = state.take_negotiation_delay(hub_path) {
            tokio::time::sleep(delay).await;
        }
        if state.is_rejected(hub_path) {
            let mut resp = (
                StatusCode::SERVICE_UNAVAILABLE,
                "negotiation temporarily rejected by the test control",
            )
                .into_response();
            add_cors_headers(&mut resp);
            return resp;
        }
    }

    // 2. Reject stateful resume when requested by test control.
    let extended_proto = req
        .extensions()
        .get::<hyper::ext::Protocol>()
        .map(|p| p.as_str().to_string());
    let is_ws =
        is_websocket_upgrade_headers(method.as_str(), req.headers(), extended_proto.as_deref());
    if is_ws {
        if let Some(token) = parse_query_param(req.uri().query(), "id") {
            if state.take_resume_rejection(&token) {
                let mut resp = StatusCode::NOT_FOUND.into_response();
                add_cors_headers(&mut resp);
                return resp;
            }
            // If this connection token already has a live stateful sink, pause outbound writes
            // before the transport swaps pipes so the server's Sequence message is strictly first.
            state.pause_stateful_sink(&token).await;
        }
    }

    // 3. Record transport request headers & bind TCP socket for `AbortPhysicalTransport`.
    if method == Method::GET || method == Method::CONNECT {
        if let Some(token) = parse_query_param(req.uri().query(), "id") {
            let desc = describe_http_request(req.headers(), req.uri().query(), version, &token);
            state.remember_transport_request(&token, desc);
            if let Some(sock) = req.extensions().get::<TcpSocketId>() {
                state.bind_token_socket(&token, sock.0);
            }
        }
    }

    // 4. Authentication for `/test-auth` and `/test-token`.
    let lower_path = path.to_ascii_lowercase();
    let is_test_auth_negotiate = lower_path == "/test-auth/negotiate";
    let mut auth_user_for_binding: Option<(String, String)> = None;

    if lower_path == "/test-auth"
        || lower_path == "/test-auth/negotiate"
        || lower_path == "/test-auth/refresh"
    {
        match authenticate_test_auth(&state, &req) {
            Ok(principal) => {
                if is_test_auth_negotiate {
                    let name = principal
                        .find_first(CLAIM_NAME)
                        .map(|c| c.value.clone())
                        .unwrap_or_default();
                    let scheme = principal
                        .identities
                        .first()
                        .and_then(|i| i.authentication_type.clone())
                        .unwrap_or_default();
                    auth_user_for_binding = Some((name, scheme));
                }
                req.extensions_mut()
                    .insert(RequestPrincipalExtension(principal));
            }
            Err(status) => {
                let mut resp = status.into_response();
                add_cors_headers(&mut resp);
                return resp;
            }
        }
    } else if lower_path == "/test-token"
        || lower_path == "/test-token/negotiate"
        || lower_path == "/test-token/refresh"
    {
        match authenticate_rotating_token(&state, &req) {
            Ok(principal) => {
                req.extensions_mut()
                    .insert(RequestPrincipalExtension(principal));
            }
            Err(status) => {
                let mut resp = status.into_response();
                add_cors_headers(&mut resp);
                return resp;
            }
        }
    }

    let mut resp = next.run(req).await;

    // Record connectionId -> connectionToken on every negotiate response, plus user binding for `/test-auth`.
    if method == Method::POST
        && lower_path.ends_with("/negotiate")
        && resp.status() == StatusCode::OK
    {
        let (parts, body) = resp.into_parts();
        if let Ok(collected) = body.collect().await {
            let bytes = collected.to_bytes();
            if let Ok(val) = serde_json::from_slice::<serde_json::Value>(&bytes) {
                if let Some(tok) = val.get("connectionToken").and_then(|v| v.as_str()) {
                    if let Some(cid) = val.get("connectionId").and_then(|v| v.as_str()) {
                        state.remember_connection_token(cid, tok.to_string());
                    }
                    if let Some((name, scheme)) = auth_user_for_binding {
                        state.remember_auth_token(tok, name, scheme);
                    }
                }
            }
            resp = Response::from_parts(parts, Body::from(bytes));
        } else {
            resp = Response::from_parts(parts, Body::empty());
        }
    }

    add_cors_headers(&mut resp);
    resp
}

async fn silent_handshake_handler(req: Request) -> Response {
    let headers = req.headers().clone();
    let is_ws = is_websocket_upgrade_headers(req.method().as_str(), &headers, None);
    if !is_ws {
        return StatusCode::BAD_REQUEST.into_response();
    }
    let key = headers
        .get(header::SEC_WEBSOCKET_KEY)
        .and_then(|v| v.to_str().ok())
        .unwrap_or_default()
        .to_string();
    let accept = compute_websocket_accept_key(&key);
    let on_upgrade = hyper::upgrade::on(req);
    tokio::spawn(async move {
        if let Ok(upgraded) = on_upgrade.await {
            let mut ws = ServerBuilder::new()
                .config(Config::default())
                .serve(TokioIo::new(upgraded));
            // Accept frames but never send the SignalR handshake response.
            use futures_util::StreamExt;
            while ws.next().await.is_some() {}
        }
    });
    Response::builder()
        .status(StatusCode::SWITCHING_PROTOCOLS)
        .header(header::UPGRADE, "websocket")
        .header(header::CONNECTION, "Upgrade")
        .header(header::SEC_WEBSOCKET_ACCEPT, accept)
        .body(Body::empty())
        .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response())
}

fn build_router(state: TestState, dispatcher: Arc<HttpConnectionDispatcher>) -> Router {
    let mut test_hub_opts = HubOptions::new();
    test_hub_opts.enable_detailed_errors = Some(true);
    test_hub_opts.maximum_receive_message_size = Some(4 * 1024 * 1024);

    let test_handler = build_test_hub_handler(&state, test_hub_opts.clone());
    let connected_handler = build_connected_handler(&state);

    let mut auth_hub_opts = HubOptions::new();
    auth_hub_opts.enable_detailed_errors = Some(true);
    let auth_handler = build_dynamic_handler(
        &state,
        build_auth_hub_descriptor().expect("AuthHub descriptor"),
        auth_hub_opts.clone(),
    );
    let token_handler = build_dynamic_handler(
        &state,
        build_token_hub_descriptor(state.clone()).expect("TokenHub descriptor"),
        auth_hub_opts,
    );

    let mut keepalive_opts = HubOptions::new();
    keepalive_opts.keep_alive_interval = Some(Duration::from_secs(1));
    keepalive_opts.client_timeout_interval = Some(Duration::from_secs(3));
    keepalive_opts.enable_detailed_errors = Some(true);
    let keepalive_handler = build_dynamic_handler(
        &state,
        build_liveness_hub_descriptor("KeepAliveHub").expect("KeepAliveHub descriptor"),
        keepalive_opts,
    );

    let mut silent_opts = HubOptions::new();
    silent_opts.keep_alive_interval = Some(Duration::from_secs(600));
    silent_opts.enable_detailed_errors = Some(true);
    let silent_handler = build_dynamic_handler(
        &state,
        build_liveness_hub_descriptor("SilentHub").expect("SilentHub descriptor"),
        silent_opts,
    );

    let default_disp = HttpConnectionDispatcherOptions::new();

    let mut stateful_disp = HttpConnectionDispatcherOptions::new();
    stateful_disp.allow_stateful_reconnects = true;

    let mut lp_disp = HttpConnectionDispatcherOptions::new();
    lp_disp.transports = Transports::LONG_POLLING;

    let mut no_ws_disp = HttpConnectionDispatcherOptions::new();
    no_ws_disp.transports = Transports::SERVER_SENT_EVENTS | Transports::LONG_POLLING;

    let mut auth_disp = HttpConnectionDispatcherOptions::new();
    auth_disp.enable_authentication_refresh = true;

    let mut liveness_disp = HttpConnectionDispatcherOptions::new();
    liveness_disp.long_polling.poll_timeout = Duration::from_secs(5);

    let reset_state = state.clone();
    let token_state = state.clone();
    let rotate_state = state.clone();
    let untrusted_state = state.clone();

    Router::new()
        .route("/", get(|| async { "Hello World!" }))
        .route(
            "/health",
            get(|| async {
                Json(serde_json::json!({ "status": "ready", "server": "rust-tokio" }))
            }),
        )
        .route(
            "/redirect/negotiate",
            post(|req: Request| async move {
                let host = req
                    .headers()
                    .get(header::HOST)
                    .and_then(|v| v.to_str().ok())
                    .unwrap_or("127.0.0.1");
                let scheme = req.uri().scheme_str().unwrap_or("http");
                Json(serde_json::json!({
                    "url": format!("{scheme}://{host}/test"),
                    "accessToken": "redirect-token"
                }))
            }),
        )
        .route(
            "/test-hang/negotiate",
            post(|| async {
                futures_util::future::pending::<()>().await;
                StatusCode::OK
            }),
        )
        .route("/silent-handshake", get(silent_handshake_handler))
        .route(
            "/e2e/token",
            get(move || {
                let s = token_state.clone();
                async move { s.issue_rotating_token() }
            }),
        )
        .route(
            "/e2e/rotate-token",
            post(move || {
                let s = rotate_state.clone();
                async move { Json(serde_json::json!({ "generation": s.rotate_tokens() })) }
            }),
        )
        .route(
            "/e2e/untrusted-tls",
            get(move || {
                let s = untrusted_state.clone();
                async move { Json(serde_json::json!({ "port": s.untrusted_tls_port() })) }
            }),
        )
        .route(
            "/e2e/reset",
            post(move || {
                let s = reset_state.clone();
                async move {
                    s.reset();
                    Json(serde_json::json!({ "status": "reset" }))
                }
            }),
        )
        .map_connection_handler(
            "/test",
            dispatcher.clone(),
            test_handler.clone(),
            default_disp.clone(),
        )
        .map_connection_handler(
            "/test-exhaust",
            dispatcher.clone(),
            test_handler.clone(),
            default_disp.clone(),
        )
        .map_connection_handler(
            "/test-tls",
            dispatcher.clone(),
            test_handler.clone(),
            default_disp.clone(),
        )
        .map_connection_handler(
            "/test-direct",
            dispatcher.clone(),
            test_handler.clone(),
            default_disp,
        )
        .map_connection_handler(
            "/test-stateful",
            dispatcher.clone(),
            test_handler.clone(),
            stateful_disp,
        )
        .map_connection_handler(
            "/test-longpolling",
            dispatcher.clone(),
            test_handler.clone(),
            lp_disp,
        )
        .map_connection_handler(
            "/test-no-websockets",
            dispatcher.clone(),
            test_handler,
            no_ws_disp,
        )
        .map_connection_handler(
            "/test-connected",
            dispatcher.clone(),
            connected_handler,
            HttpConnectionDispatcherOptions::new(),
        )
        .map_connection_handler(
            "/test-auth",
            dispatcher.clone(),
            auth_handler,
            auth_disp.clone(),
        )
        .map_connection_handler("/test-token", dispatcher.clone(), token_handler, auth_disp)
        .map_connection_handler(
            "/test-keepalive",
            dispatcher.clone(),
            keepalive_handler,
            liveness_disp.clone(),
        )
        .map_connection_handler("/test-silent", dispatcher, silent_handler, liveness_disp)
        .layer(middleware::from_fn_with_state(
            state,
            test_controls_middleware,
        ))
}

fn load_tls_materials(
    cert_path: &str,
    key_path: &str,
) -> Result<(Vec<CertificateDer<'static>>, PrivateKeyDer<'static>), String> {
    let certs: Vec<CertificateDer<'static>> = CertificateDer::pem_file_iter(cert_path)
        .map_err(|e| format!("failed to read certificate {cert_path}: {e}"))?
        .collect::<Result<Vec<_>, _>>()
        .map_err(|e| format!("failed to parse certificate {cert_path}: {e}"))?;
    let key = PrivateKeyDer::from_pem_file(key_path)
        .map_err(|e| format!("failed to read key {key_path}: {e}"))?;
    Ok((certs, key))
}

fn env_port(names: &[&str]) -> Option<u16> {
    for name in names {
        if let Ok(raw) = std::env::var(name) {
            if let Ok(port) = raw.trim().parse::<u16>() {
                return Some(port);
            }
        }
    }
    None
}

async fn serve_router_over_tls(
    listener: TcpListener,
    acceptor: tokio_rustls::TlsAcceptor,
    router: Router,
) {
    loop {
        let Ok((stream, _peer)) = listener.accept().await else {
            break;
        };
        let acceptor = acceptor.clone();
        let router = router.clone();
        tokio::spawn(async move {
            let Ok(tls_stream) = acceptor.accept(stream).await else {
                return;
            };
            let is_h2 = tls_stream.get_ref().1.alpn_protocol() == Some(b"h2");
            let svc = TowerToHyperService::new(router);
            let io = TokioIo::new(tls_stream);
            if is_h2 {
                let _ = hyper::server::conn::http2::Builder::new(TokioExecutor::new())
                    .enable_connect_protocol()
                    .serve_connection(io, svc)
                    .await;
            } else {
                let _ = hyper::server::conn::http1::Builder::new()
                    .serve_connection(io, svc)
                    .with_upgrades()
                    .await;
            }
        });
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    env_logger::Builder::from_env(env_logger::Env::default().default_filter_or("info")).init();

    let manager = Arc::new(HttpConnectionManager::new(
        ConnectionOptions::default(),
        Arc::new(dxn_signalr_server::SystemClock),
    ));
    let dispatcher = Arc::new(HttpConnectionDispatcher::new(manager.clone()));
    let state = TestState::new(manager.clone());

    // Periodic heartbeat scan for inactive connection disposal.
    let scan_manager = manager.clone();
    tokio::spawn(async move {
        let mut interval = tokio::time::interval(Duration::from_secs(1));
        loop {
            interval.tick().await;
            let _ = scan_manager.scan().await;
        }
    });

    // Optional untrusted TLS listener for TLS rejection tests.
    if let (Ok(cert_path), Ok(key_path)) = (
        std::env::var("TestTls__UntrustedCertificatePath"),
        std::env::var("TestTls__UntrustedKeyPath"),
    ) {
        if let Ok((certs, key)) = load_tls_materials(&cert_path, &key_path) {
            if let Ok(acceptor) = build_tls_acceptor(certs, key, false) {
                if let Ok(listener) = TcpListener::bind("127.0.0.1:0").await {
                    if let Ok(addr) = listener.local_addr() {
                        state.set_untrusted_tls_port(addr.port());
                        log::info!("rust-test-server untrusted TLS listening on https://{addr}");
                        tokio::spawn(async move {
                            loop {
                                let Ok((stream, _)) = listener.accept().await else {
                                    break;
                                };
                                let acc = acceptor.clone();
                                tokio::spawn(async move {
                                    let _ = acc.accept(stream).await;
                                });
                            }
                        });
                    }
                }
            }
        }
    }

    let app = build_router(state.clone(), dispatcher);

    // Optional HTTPS listener when Aspire provides HTTPS_PORT + TestTls certificate files.
    if let (Some(https_port), Ok(cert_path), Ok(key_path)) = (
        env_port(&["HTTPS_PORT"]),
        std::env::var("TestTls__CertificatePath"),
        std::env::var("TestTls__KeyPath"),
    ) {
        let (certs, key) = load_tls_materials(&cert_path, &key_path)?;
        let acceptor = build_tls_acceptor(certs, key, true)?;
        let https_addr = SocketAddr::from(([127, 0, 0, 1], https_port));
        let https_listener = TcpListener::bind(https_addr).await?;
        let bound_https = https_listener.local_addr()?;
        log::info!("rust-test-server HTTPS listening on https://{bound_https}");
        let https_app = app.clone();
        tokio::spawn(serve_router_over_tls(https_listener, acceptor, https_app));
    }

    // Primary HTTP listener on Aspire-allocated dynamic PORT (or ephemeral port 0).
    let http_port = env_port(&["PORT", "ASPNETCORE_HTTP_PORTS"]).unwrap_or(0);
    let http_addr = SocketAddr::from(([127, 0, 0, 1], http_port));
    let http_listener = TcpListener::bind(http_addr).await?;
    let bound_http = http_listener.local_addr()?;
    log::info!("rust-test-server HTTP listening on http://{bound_http}");

    let next_socket_id = Arc::new(AtomicU64::new(1));
    let ctrl_c = tokio::signal::ctrl_c();
    tokio::pin!(ctrl_c);

    loop {
        tokio::select! {
            _ = &mut ctrl_c => break,
            accept_res = http_listener.accept() => {
                let Ok((stream, _peer)) = accept_res else {
                    break;
                };
                let socket_id = next_socket_id.fetch_add(1, Ordering::SeqCst);
                let abort_handle = Arc::new(TcpAbortHandle::new());
                state.register_tcp_socket(socket_id, abort_handle.clone());
                let abortable = AbortableTcpStream::new(stream, socket_id, abort_handle, state.clone());
                let conn_app = app.clone().layer(middleware::from_fn(move |mut req: Request, next: Next| async move {
                    req.extensions_mut().insert(TcpSocketId(socket_id));
                    next.run(req).await
                }));
                let svc = TowerToHyperService::new(conn_app);
                tokio::spawn(async move {
                    let _ = hyper::server::conn::http1::Builder::new()
                        .serve_connection(TokioIo::new(abortable), svc)
                        .with_upgrades()
                        .await;
                });
            }
        }
    }

    Ok(())
}
