use std::{
    convert::Infallible,
    net::SocketAddr,
    path::PathBuf,
    sync::{Arc, Mutex, PoisonError},
    time::Duration,
};

use axum::{
    extract::State,
    http::{header, StatusCode as AxumStatusCode},
    response::{
        sse::{Event, KeepAlive, Sse},
        IntoResponse, Response,
    },
    routing::{get, post},
    Json, Router,
};
use bytes::Bytes;
use dxn_signalr_client::{CallbackHandler, ErrorKind, SignalRClient};
use futures_util::stream::{self, Stream};
use http::{Method, Request, StatusCode};
use http_body_util::{BodyExt, Full};
use hyper_util::rt::TokioIo;
use serde::{Deserialize, Serialize};
use tokio::{
    net::{TcpListener, TcpStream},
    sync::{broadcast, mpsc, Mutex as AsyncMutex, Notify},
};

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct TokenResponse {
    token: String,
    expires_utc_ms: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct CallerIdentity {
    user_id: String,
    role: String,
    token_generation: u32,
    connection_id: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct PublicServerStatus {
    service: String,
    authenticated: bool,
    connection_id: String,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
struct LogEntry {
    text: String,
    level: String,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
struct StateSnapshot {
    connected: bool,
    server_url: String,
    user_id: String,
    role: String,
    token_generation: u32,
    connection_id: Option<String>,
    connection_token: Option<String>,
    expires_utc_ms: i64,
    has_token: bool,
    events: Vec<LogEntry>,
}

#[derive(Debug, Clone, Serialize)]
#[serde(tag = "type", rename_all = "camelCase")]
enum UiEvent {
    Log {
        text: String,
        level: String,
    },
    State {
        connected: bool,
        user_id: String,
        role: String,
        token_generation: u32,
        connection_id: Option<String>,
        connection_token: Option<String>,
        expires_utc_ms: i64,
        has_token: bool,
    },
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ConnectRequest {
    role: Option<String>,
    user_id: Option<String>,
    ttl_seconds: Option<u64>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct RefreshRequest {
    target_role: String,
    ttl_seconds: Option<u64>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct AdminAlertRequest {
    message: String,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct NotifyUserRequest {
    target_user_id: String,
    message: String,
}

struct ActiveSession {
    client: SignalRClient,
    unregister_all: Vec<Box<dyn FnOnce() + Send + Sync>>,
}

struct SharedAuthState {
    connected: bool,
    user_id: String,
    role: String,
    token_generation: u32,
    connection_id: Option<String>,
    connection_token: Option<String>,
    current_jwt: Option<String>,
    expires_utc_ms: i64,
    events: Vec<LogEntry>,
}

#[derive(Clone)]
struct AppState {
    server_url: String,
    secure: bool,
    host: String,
    port: u16,
    session: Arc<AsyncMutex<Option<ActiveSession>>>,
    shared: Arc<Mutex<SharedAuthState>>,
    events_tx: broadcast::Sender<UiEvent>,
}

impl AppState {
    fn log_event(&self, text: impl Into<String>, level: &str) {
        let text = text.into();
        {
            let mut guard = self.shared.lock().unwrap_or_else(PoisonError::into_inner);
            guard.events.push(LogEntry {
                text: text.clone(),
                level: level.to_string(),
            });
            if guard.events.len() > 80 {
                let excess = guard.events.len() - 80;
                guard.events.drain(0..excess);
            }
        }
        let _ = self.events_tx.send(UiEvent::Log {
            text,
            level: level.to_string(),
        });
    }

    fn emit_state(&self) {
        let evt = {
            let guard = self.shared.lock().unwrap_or_else(PoisonError::into_inner);
            UiEvent::State {
                connected: guard.connected,
                user_id: guard.user_id.clone(),
                role: guard.role.clone(),
                token_generation: guard.token_generation,
                connection_id: guard.connection_id.clone(),
                connection_token: guard.connection_token.clone(),
                expires_utc_ms: guard.expires_utc_ms,
                has_token: guard.current_jwt.is_some() && guard.connection_token.is_some(),
            }
        };
        let _ = self.events_tx.send(evt);
    }

    fn snapshot(&self) -> StateSnapshot {
        let guard = self.shared.lock().unwrap_or_else(PoisonError::into_inner);
        StateSnapshot {
            connected: guard.connected,
            server_url: self.server_url.clone(),
            user_id: guard.user_id.clone(),
            role: guard.role.clone(),
            token_generation: guard.token_generation,
            connection_id: guard.connection_id.clone(),
            connection_token: guard.connection_token.clone(),
            expires_utc_ms: guard.expires_utc_ms,
            has_token: guard.current_jwt.is_some() && guard.connection_token.is_some(),
            events: guard.events.clone(),
        }
    }

    async fn disconnect_session(&self) {
        let previous = {
            let mut lock = self.session.lock().await;
            lock.take()
        };
        if let Some(sess) = previous {
            for unregister in sess.unregister_all {
                unregister();
            }
            sess.client.stop().await;
        }
        {
            let mut guard = self.shared.lock().unwrap_or_else(PoisonError::into_inner);
            guard.connected = false;
            guard.role = "Anonymous".to_string();
            guard.token_generation = 0;
            guard.connection_id = None;
            guard.connection_token = None;
            guard.current_jwt = None;
            guard.expires_utc_ms = 0;
        }
        self.emit_state();
    }

    async fn connect_session(
        &self,
        user_id: String,
        role: Option<String>,
        ttl_seconds: u64,
    ) -> Result<StateSnapshot, String> {
        self.disconnect_session().await;

        let clean_user = if user_id.trim().is_empty() {
            "web-alice".to_string()
        } else {
            user_id.trim().to_string()
        };
        let ttl = ttl_seconds.clamp(30, 3600);

        let (jwt_opt, role_label, gen, exp_ms) = if let Some(role_name) = role {
            let issued = fetch_jwt_with_ttl(&self.host, self.port, &clean_user, &role_name, 1, ttl)
                .await
                .map_err(|e| e.to_string())?;
            self.log_event(
                format!("Minted HS256 JWT for '{clean_user}' (role={role_name}, gen=1)"),
                "ok",
            );
            (Some(issued.token), role_name, 1u32, issued.expires_utc_ms)
        } else {
            self.log_event(
                "Connecting anonymously via Rust dxn-signalr-client (no Bearer token)…",
                "warn",
            );
            (None, "Anonymous".to_string(), 0u32, 0i64)
        };

        let captured_token: Arc<Mutex<Option<String>>> = Arc::new(Mutex::new(None));
        let token_slot = captured_token.clone();
        let jwt_for_connect = jwt_opt.clone();
        let secure = self.secure;
        let port = self.port;

        let mut client = SignalRClient::connect_with(&self.host, "hubs/enterprise", move |c| {
            if secure {
                c.secure();
            } else {
                c.unsecure();
            }
            c.with_port(i32::from(port));
            if let Some(ref token) = jwt_for_connect {
                c.authenticate_bearer(token.clone());
            }
            let slot = token_slot.clone();
            c.with_request_hook(move |req| {
                if let Some(tok) = extract_id_param(req.url()) {
                    *slot.lock().unwrap_or_else(PoisonError::into_inner) = Some(tok);
                }
            });
        })
        .await
        .map_err(|e| e.to_string())?;

        let st1 = self.clone();
        let r1 = client.register_typed(
            "AuthRefreshed",
            move |_ctx, (new_role, new_gen): (String, String)| {
                let parsed_gen = new_gen.parse::<u32>().unwrap_or(0);
                {
                    let mut guard = st1.shared.lock().unwrap_or_else(PoisonError::into_inner);
                    guard.role = new_role.clone();
                    if parsed_gen > 0 {
                        guard.token_generation = parsed_gen;
                    }
                }
                st1.emit_state();
                st1.log_event(
                    format!("Server pushed AuthRefreshed(role={new_role}, gen={new_gen}) on live Rust WebSocket!"),
                    "accent",
                );
            },
        );

        let st2 = self.clone();
        let r2 = client.register_typed(
            "AdminAlert",
            move |_ctx, (admin, message): (String, String)| {
                st2.log_event(format!("AdminAlert from '{admin}': {message}"), "accent");
            },
        );

        let st3 = self.clone();
        let r3 = client.register_typed(
            "UserNotification",
            move |_ctx, (sender, message): (String, String)| {
                st3.log_event(format!("UserNotification from '{sender}': {message}"), "ok");
            },
        );

        let pub_status: PublicServerStatus = client
            .invoke("PublicStatus".to_string())
            .await
            .map_err(|e| e.to_string())?;
        let conn_token = captured_token
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone();

        {
            let mut lock = self.session.lock().await;
            *lock = Some(ActiveSession {
                client,
                unregister_all: vec![
                    Box::new(move || r1.unregister()),
                    Box::new(move || r2.unregister()),
                    Box::new(move || r3.unregister()),
                ],
            });
        }
        {
            let mut guard = self.shared.lock().unwrap_or_else(PoisonError::into_inner);
            guard.connected = true;
            guard.user_id = clean_user.clone();
            guard.role = role_label.clone();
            guard.token_generation = gen;
            guard.connection_id = Some(pub_status.connection_id.clone());
            guard.connection_token = conn_token;
            guard.current_jwt = jwt_opt;
            guard.expires_utc_ms = exp_ms;
        }
        self.emit_state();
        self.log_event(
            format!(
                "Rust dxn-signalr-client connected to /hubs/enterprise (connectionId={}, role={role_label})",
                pub_status.connection_id
            ),
            "ok",
        );
        Ok(self.snapshot())
    }
}

fn client_port() -> u16 {
    for key in ["CLIENT_PORT", "PORT"] {
        if let Ok(raw) = std::env::var(key) {
            if let Ok(port) = raw.trim().parse::<u16>() {
                return port;
            }
        }
    }
    0
}

fn web_root() -> PathBuf {
    std::env::var("WEB_ROOT")
        .map(PathBuf::from)
        .unwrap_or_else(|_| PathBuf::from("web"))
}

async fn serve_file(path: PathBuf, content_type: &'static str) -> Response {
    match tokio::task::spawn_blocking(move || std::fs::read(&path)).await {
        Ok(Ok(bytes)) => (
            AxumStatusCode::OK,
            [
                (header::CONTENT_TYPE, content_type),
                (header::CACHE_CONTROL, "no-store"),
            ],
            bytes,
        )
            .into_response(),
        _ => (AxumStatusCode::NOT_FOUND, "asset not found").into_response(),
    }
}

fn parse_endpoint(raw: &str) -> Result<(bool, String, u16), Box<dyn std::error::Error>> {
    let trimmed = raw.trim().trim_end_matches('/');
    let (secure, rest) = if let Some(r) = trimmed.strip_prefix("https://") {
        (true, r)
    } else if let Some(r) = trimmed.strip_prefix("http://") {
        (false, r)
    } else {
        return Err(format!("SIGNALR_URL must start with http:// or https://, got '{raw}'").into());
    };
    let authority = rest.split('/').next().unwrap_or(rest);
    let (host, port_str) = authority
        .rsplit_once(':')
        .ok_or_else(|| format!("SIGNALR_URL must include an explicit port, got '{raw}'"))?;
    let port: u16 = port_str.parse()?;
    Ok((secure, host.to_string(), port))
}

async fn send_http_post(
    host: &str,
    port: u16,
    path_and_query: &str,
    headers: &[(&str, String)],
    body: Vec<u8>,
) -> Result<(StatusCode, Bytes), Box<dyn std::error::Error + Send + Sync>> {
    let stream = TcpStream::connect((host, port)).await?;
    let (mut sender, conn) = hyper::client::conn::http1::handshake(TokioIo::new(stream)).await?;
    tokio::spawn(async move {
        let _ = conn.await;
    });

    let mut builder = Request::builder()
        .method(Method::POST)
        .uri(path_and_query)
        .header("host", format!("{host}:{port}"));
    for (k, v) in headers {
        builder = builder.header(*k, v.as_str());
    }
    let req = builder.body(Full::new(Bytes::from(body)))?;
    let resp = sender.send_request(req).await?;
    let status = resp.status();
    let bytes = resp.into_body().collect().await?.to_bytes();
    Ok((status, bytes))
}

async fn fetch_jwt_with_ttl(
    host: &str,
    port: u16,
    user_id: &str,
    role: &str,
    generation: u32,
    ttl_seconds: u64,
) -> Result<TokenResponse, Box<dyn std::error::Error + Send + Sync>> {
    let body = serde_json::to_vec(&serde_json::json!({
        "userId": user_id,
        "role": role,
        "generation": generation,
        "ttlSeconds": ttl_seconds
    }))?;
    let (status, resp_bytes) = send_http_post(
        host,
        port,
        "/auth/token",
        &[("content-type", "application/json".to_string())],
        body,
    )
    .await?;
    if status != StatusCode::OK {
        return Err(format!(
            "POST /auth/token failed ({status}): {}",
            String::from_utf8_lossy(&resp_bytes)
        )
        .into());
    }
    Ok(serde_json::from_slice(&resp_bytes)?)
}

async fn fetch_jwt(
    host: &str,
    port: u16,
    user_id: &str,
    role: &str,
    generation: u32,
) -> Result<TokenResponse, Box<dyn std::error::Error + Send + Sync>> {
    fetch_jwt_with_ttl(host, port, user_id, role, generation, 180).await
}

fn extract_id_param(url: &str) -> Option<String> {
    let (_, query) = url.split_once('?')?;
    for pair in query.split('&') {
        if let Some((k, v)) = pair.split_once('=') {
            if k == "id" && !v.is_empty() {
                return Some(v.to_string());
            }
        }
    }
    None
}

async fn wait_for_len<T>(
    items: &Arc<Mutex<Vec<T>>>,
    notify: &Arc<Notify>,
    expected: usize,
) -> Result<(), Box<dyn std::error::Error>> {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        if items.lock().expect("lock").len() >= expected {
            return Ok(());
        }
        if tokio::time::Instant::now() >= deadline {
            return Err(format!("timed out waiting for {expected} events").into());
        }
        let _ = tokio::time::timeout(Duration::from_millis(100), notify.notified()).await;
    }
}

async fn api_state(State(state): State<AppState>) -> Json<StateSnapshot> {
    Json(state.snapshot())
}

async fn api_events(
    State(state): State<AppState>,
) -> Sse<impl Stream<Item = Result<Event, Infallible>>> {
    let rx = state.events_tx.subscribe();
    let stream = stream::unfold(rx, |mut rx| async move {
        loop {
            match rx.recv().await {
                Ok(event) => {
                    if let Ok(json) = serde_json::to_string(&event) {
                        return Some((Ok(Event::default().data(json)), rx));
                    }
                }
                Err(broadcast::error::RecvError::Lagged(_)) => continue,
                Err(broadcast::error::RecvError::Closed) => return None,
            }
        }
    });
    Sse::new(stream).keep_alive(KeepAlive::default())
}

async fn api_connect(State(state): State<AppState>, Json(req): Json<ConnectRequest>) -> Response {
    let user_id = req.user_id.unwrap_or_else(|| "web-alice".to_string());
    let ttl = req.ttl_seconds.unwrap_or(180);
    match state.connect_session(user_id, req.role, ttl).await {
        Ok(snap) => Json(snap).into_response(),
        Err(err) => {
            state.log_event(format!("Connect failed: {err}"), "err");
            (
                AxumStatusCode::BAD_GATEWAY,
                Json(serde_json::json!({ "error": err })),
            )
                .into_response()
        }
    }
}

async fn api_disconnect(State(state): State<AppState>) -> Json<StateSnapshot> {
    state.disconnect_session().await;
    state.log_event("Disconnected interactive Rust dxn-signalr-client.", "warn");
    Json(state.snapshot())
}

async fn api_refresh(State(state): State<AppState>, Json(req): Json<RefreshRequest>) -> Response {
    let (user_id, conn_token, next_gen) = {
        let guard = state.shared.lock().unwrap_or_else(PoisonError::into_inner);
        (
            guard.user_id.clone(),
            guard.connection_token.clone(),
            guard.token_generation + 1,
        )
    };
    let Some(tok) = conn_token else {
        return (
            AxumStatusCode::BAD_REQUEST,
            Json(serde_json::json!({ "error": "connect with a Bearer JWT first" })),
        )
            .into_response();
    };
    let ttl = req.ttl_seconds.unwrap_or(180).clamp(30, 3600);

    let issued = match fetch_jwt_with_ttl(
        &state.host,
        state.port,
        &user_id,
        &req.target_role,
        next_gen,
        ttl,
    )
    .await
    {
        Ok(t) => t,
        Err(err) => {
            return (
                AxumStatusCode::BAD_GATEWAY,
                Json(serde_json::json!({ "error": err.to_string() })),
            )
                .into_response();
        }
    };

    match send_http_post(
        &state.host,
        state.port,
        "/hubs/enterprise/refresh",
        &[
            ("x-signalr-connection-token", tok),
            ("authorization", format!("Bearer {}", issued.token)),
        ],
        Vec::new(),
    )
    .await
    {
        Ok((status, body_bytes)) => {
            let body_text = String::from_utf8_lossy(&body_bytes).into_owned();
            if status == StatusCode::OK {
                {
                    let mut guard = state.shared.lock().unwrap_or_else(PoisonError::into_inner);
                    guard.current_jwt = Some(issued.token);
                    guard.expires_utc_ms = issued.expires_utc_ms;
                    guard.token_generation = next_gen;
                    guard.role = req.target_role.clone();
                }
                state.emit_state();
                state.log_event(
                    format!(
                        "POST /hubs/enterprise/refresh succeeded (HTTP {}) -> role={}, gen={next_gen} WITHOUT disconnecting Rust WebSocket!",
                        status.as_u16(),
                        req.target_role
                    ),
                    "accent",
                );
            } else {
                state.log_event(
                    format!(
                        "POST /refresh rejected (HTTP {}): {body_text}",
                        status.as_u16()
                    ),
                    "err",
                );
            }
            Json(serde_json::json!({
                "status": status.as_u16(),
                "body": body_text,
                "state": state.snapshot()
            }))
            .into_response()
        }
        Err(err) => (
            AxumStatusCode::BAD_GATEWAY,
            Json(serde_json::json!({ "error": err.to_string() })),
        )
            .into_response(),
    }
}

async fn api_refresh_test_400(State(state): State<AppState>) -> Response {
    let (conn_token, jwt) = {
        let guard = state.shared.lock().unwrap_or_else(PoisonError::into_inner);
        (guard.connection_token.clone(), guard.current_jwt.clone())
    };
    let (Some(tok), Some(jwt)) = (conn_token, jwt) else {
        return (
            AxumStatusCode::BAD_REQUEST,
            Json(serde_json::json!({ "error": "connect with a Bearer JWT first" })),
        )
            .into_response();
    };
    match send_http_post(
        &state.host,
        state.port,
        &format!("/hubs/enterprise/refresh?id={tok}"),
        &[("authorization", format!("Bearer {jwt}"))],
        Vec::new(),
    )
    .await
    {
        Ok((status, body_bytes)) => {
            let body_text = String::from_utf8_lossy(&body_bytes).into_owned();
            state.log_event(
                format!(
                    "Security test (missing X-SignalR-Connection-Token header): HTTP {} (expected 400)",
                    status.as_u16()
                ),
                if status == StatusCode::BAD_REQUEST {
                    "ok"
                } else {
                    "err"
                },
            );
            Json(serde_json::json!({
                "status": status.as_u16(),
                "body": body_text
            }))
            .into_response()
        }
        Err(err) => (
            AxumStatusCode::BAD_GATEWAY,
            Json(serde_json::json!({ "error": err.to_string() })),
        )
            .into_response(),
    }
}

async fn api_refresh_test_403(State(state): State<AppState>) -> Response {
    let (conn_token, current_user, next_gen) = {
        let guard = state.shared.lock().unwrap_or_else(PoisonError::into_inner);
        (
            guard.connection_token.clone(),
            guard.user_id.clone(),
            guard.token_generation + 1,
        )
    };
    let Some(tok) = conn_token else {
        return (
            AxumStatusCode::BAD_REQUEST,
            Json(serde_json::json!({ "error": "connect with a Bearer JWT first" })),
        )
            .into_response();
    };
    let impostor =
        match fetch_jwt(&state.host, state.port, "impostor-user", "Admin", next_gen).await {
            Ok(t) => t,
            Err(err) => {
                return (
                    AxumStatusCode::BAD_GATEWAY,
                    Json(serde_json::json!({ "error": err.to_string() })),
                )
                    .into_response();
            }
        };

    match send_http_post(
        &state.host,
        state.port,
        "/hubs/enterprise/refresh",
        &[
            ("x-signalr-connection-token", tok),
            ("authorization", format!("Bearer {}", impostor.token)),
        ],
        Vec::new(),
    )
    .await
    {
        Ok((status, body_bytes)) => {
            let body_text = String::from_utf8_lossy(&body_bytes).into_owned();
            state.log_event(
                format!(
                    "Security test (cross-user JWT 'impostor-user' on '{current_user}'): HTTP {} (expected 403)",
                    status.as_u16()
                ),
                if status == StatusCode::FORBIDDEN {
                    "ok"
                } else {
                    "err"
                },
            );
            Json(serde_json::json!({
                "status": status.as_u16(),
                "body": body_text
            }))
            .into_response()
        }
        Err(err) => (
            AxumStatusCode::BAD_GATEWAY,
            Json(serde_json::json!({ "error": err.to_string() })),
        )
            .into_response(),
    }
}

async fn clone_active_client(state: &AppState) -> Result<SignalRClient, String> {
    let lock = state.session.lock().await;
    lock.as_ref()
        .map(|s| s.client.clone())
        .ok_or_else(|| "not connected".to_string())
}

async fn api_invoke_public_status(State(state): State<AppState>) -> Json<serde_json::Value> {
    let mut client = match clone_active_client(&state).await {
        Ok(c) => c,
        Err(err) => return Json(serde_json::json!({ "ok": false, "error": err })),
    };
    match client
        .invoke::<PublicServerStatus>("PublicStatus".to_string())
        .await
    {
        Ok(res) => {
            state.log_event(
                format!(
                    "PublicStatus => {}",
                    serde_json::to_string(&res).unwrap_or_default()
                ),
                "ok",
            );
            Json(serde_json::json!({ "ok": true, "result": res }))
        }
        Err(err) => {
            state.log_event(format!("PublicStatus failed: {err}"), "err");
            Json(serde_json::json!({ "ok": false, "error": err.to_string() }))
        }
    }
}

async fn api_invoke_who_am_i(State(state): State<AppState>) -> Json<serde_json::Value> {
    let mut client = match clone_active_client(&state).await {
        Ok(c) => c,
        Err(err) => return Json(serde_json::json!({ "ok": false, "error": err })),
    };
    match client.invoke::<CallerIdentity>("WhoAmI".to_string()).await {
        Ok(id) => {
            {
                let mut guard = state.shared.lock().unwrap_or_else(PoisonError::into_inner);
                guard.role = id.role.clone();
                guard.token_generation = id.token_generation;
            }
            state.emit_state();
            state.log_event(
                format!(
                    "WhoAmI => {}",
                    serde_json::to_string(&id).unwrap_or_default()
                ),
                "ok",
            );
            Json(serde_json::json!({ "ok": true, "result": id }))
        }
        Err(err) => {
            state.log_event(format!("WhoAmI denied: {err}"), "err");
            Json(serde_json::json!({ "ok": false, "error": err.to_string() }))
        }
    }
}

async fn api_invoke_admin_alert(
    State(state): State<AppState>,
    Json(req): Json<AdminAlertRequest>,
) -> Json<serde_json::Value> {
    let mut client = match clone_active_client(&state).await {
        Ok(c) => c,
        Err(err) => return Json(serde_json::json!({ "ok": false, "error": err })),
    };
    let msg = if req.message.trim().is_empty() {
        "Live elevated Admin alert!".to_string()
    } else {
        req.message.trim().to_string()
    };
    match client
        .invoke_with_args::<(), _>("BroadcastAdminAlert".to_string(), |args| {
            args.argument(&msg);
        })
        .await
    {
        Ok(()) => {
            state.log_event(
                "BroadcastAdminAlert succeeded on live Rust WebSocket!",
                "accent",
            );
            Json(serde_json::json!({ "ok": true }))
        }
        Err(err) => {
            state.log_event(
                format!("BroadcastAdminAlert denied (Admin policy required): {err}"),
                "err",
            );
            Json(serde_json::json!({ "ok": false, "error": err.to_string() }))
        }
    }
}

async fn api_invoke_notify_user(
    State(state): State<AppState>,
    Json(req): Json<NotifyUserRequest>,
) -> Json<serde_json::Value> {
    let mut client = match clone_active_client(&state).await {
        Ok(c) => c,
        Err(err) => return Json(serde_json::json!({ "ok": false, "error": err })),
    };
    let target = if req.target_user_id.trim().is_empty() {
        "bob".to_string()
    } else {
        req.target_user_id.trim().to_string()
    };
    let msg = if req.message.trim().is_empty() {
        "Hello!".to_string()
    } else {
        req.message.trim().to_string()
    };
    match client
        .invoke_with_args::<(), _>("NotifyUser".to_string(), |args| {
            args.argument(&target).argument(&msg);
        })
        .await
    {
        Ok(()) => {
            state.log_event(
                format!("NotifyUser('{target}', \"{msg}\") sent via Clients.User(...)"),
                "ok",
            );
            Json(serde_json::json!({ "ok": true }))
        }
        Err(err) => {
            state.log_event(format!("NotifyUser denied: {err}"), "err");
            Json(serde_json::json!({ "ok": false, "error": err.to_string() }))
        }
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    env_logger::Builder::from_env(env_logger::Env::default().default_filter_or("info")).init();

    let once_mode = std::env::args().any(|a| a == "--once");
    let endpoint = std::env::var("SIGNALR_URL").map_err(|_| {
        "SIGNALR_URL is not set. Run via `aspire run` or set SIGNALR_URL=http://127.0.0.1:<port>."
    })?;
    let (secure, host, port) = parse_endpoint(&endpoint)?;
    log::info!("running JWT auth + policy + POST /refresh demo against {endpoint}");

    // 1. Anonymous client can invoke `#[allow_anonymous] PublicStatus`, but not `#[authorize] WhoAmI`.
    let mut anon = SignalRClient::connect_with(&host, "hubs/enterprise", move |c| {
        if secure {
            c.secure();
        } else {
            c.unsecure();
        }
        c.with_port(i32::from(port));
    })
    .await?;
    let status: PublicServerStatus = anon.invoke("PublicStatus".to_string()).await?;
    assert_eq!(status.service, "enterprise-auth-hub");
    assert!(!status.authenticated);
    assert!(!status.connection_id.is_empty());

    let anon_err = anon
        .invoke::<CallerIdentity>("WhoAmI".to_string())
        .await
        .expect_err("anonymous caller must be denied WhoAmI");
    assert_eq!(anon_err.kind(), ErrorKind::Hub);
    anon.stop().await;

    // 2. Issue signed HS256 Bearer JWTs for Alice (User, gen=1) and Bob (User, gen=1).
    let alice_jwt_v1 = fetch_jwt(&host, port, "alice", "User", 1)
        .await
        .map_err(|e| e.to_string())?;
    let bob_jwt = fetch_jwt(&host, port, "bob", "User", 1)
        .await
        .map_err(|e| e.to_string())?;

    let alice_conn_token: Arc<Mutex<Option<String>>> = Arc::new(Mutex::new(None));
    let alice_slot = alice_conn_token.clone();
    let alice_token_str = alice_jwt_v1.token.clone();
    let mut alice = SignalRClient::connect_with(&host, "hubs/enterprise", move |c| {
        if secure {
            c.secure();
        } else {
            c.unsecure();
        }
        c.with_port(i32::from(port));
        c.authenticate_bearer(alice_token_str.clone());
        let slot = alice_slot.clone();
        c.with_request_hook(move |req| {
            if let Some(tok) = extract_id_param(req.url()) {
                *slot.lock().expect("lock") = Some(tok);
            }
        });
    })
    .await?;

    let bob_conn_token: Arc<Mutex<Option<String>>> = Arc::new(Mutex::new(None));
    let bob_slot = bob_conn_token.clone();
    let bob_token_str = bob_jwt.token.clone();
    let mut bob = SignalRClient::connect_with(&host, "hubs/enterprise", move |c| {
        if secure {
            c.secure();
        } else {
            c.unsecure();
        }
        c.with_port(i32::from(port));
        c.authenticate_bearer(bob_token_str.clone());
        let slot = bob_slot.clone();
        c.with_request_hook(move |req| {
            if let Some(tok) = extract_id_param(req.url()) {
                *slot.lock().expect("lock") = Some(tok);
            }
        });
    })
    .await?;

    let alice_refreshes: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let alice_refresh_notify = Arc::new(Notify::new());
    let ar = alice_refreshes.clone();
    let an = alice_refresh_notify.clone();
    let alice_refresh_reg = alice.register_typed(
        "AuthRefreshed",
        move |_ctx, (role, gen): (String, String)| {
            ar.lock().expect("lock").push(format!("{role}:{gen}"));
            an.notify_waiters();
        },
    );

    let (bob_inbox_tx, mut bob_inbox_rx) = mpsc::unbounded_channel::<(String, String)>();
    let bob_notifs: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let bob_notify = Arc::new(Notify::new());
    let bn_list = bob_notifs.clone();
    let bn = bob_notify.clone();
    let bob_tx = bob_inbox_tx;
    let bob_user_reg = bob.register_typed(
        "UserNotification",
        move |_ctx, (sender, msg): (String, String)| {
            bn_list
                .lock()
                .expect("lock")
                .push(format!("{sender}:{msg}"));
            bn.notify_waiters();
            let _ = bob_tx.send((sender, msg));
        },
    );

    let bob_alerts: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let bob_alert_notify = Arc::new(Notify::new());
    let ba_list = bob_alerts.clone();
    let ba = bob_alert_notify.clone();
    let bob_alert_reg =
        bob.register_typed("AdminAlert", move |_ctx, (admin, msg): (String, String)| {
            ba_list.lock().expect("lock").push(format!("{admin}:{msg}"));
            ba.notify_waiters();
        });

    let bob_refresh_reg = bob.register_typed(
        "AuthRefreshed",
        move |_ctx, (role, gen): (String, String)| {
            log::info!("[bob] AuthRefreshed callback: role={role}, gen={gen}");
        },
    );

    // 3. Verify Alice's initial ClaimsPrincipal and Admin denial.
    let who: CallerIdentity = alice.invoke("WhoAmI".to_string()).await?;
    assert_eq!(who.user_id, "alice");
    assert_eq!(who.role, "User");
    assert_eq!(who.token_generation, 1);

    let admin_denied = alice
        .invoke_with_args::<(), _>("BroadcastAdminAlert".to_string(), |args| {
            args.argument("Should be rejected");
        })
        .await
        .expect_err("User role must be denied Admin policy");
    assert_eq!(admin_denied.kind(), ErrorKind::Hub);

    // 4. Targeted Clients.User("bob") notification.
    alice
        .invoke_with_args::<(), _>("NotifyUser".to_string(), |args| {
            args.argument("bob").argument("Direct alert for Bob");
        })
        .await?;
    wait_for_len(&bob_notifs, &bob_notify, 1).await?;
    assert_eq!(
        bob_notifs.lock().expect("lock")[0],
        "alice:Direct alert for Bob"
    );

    // 5. Negative `POST /hubs/enterprise/refresh` checks.
    let alice_tok = alice_conn_token
        .lock()
        .expect("lock")
        .clone()
        .ok_or("failed to capture Alice's connectionToken")?;
    let bob_tok = bob_conn_token
        .lock()
        .expect("lock")
        .clone()
        .ok_or("failed to capture Bob's connectionToken")?;

    let (st_400, _) = send_http_post(
        &host,
        port,
        &format!("/hubs/enterprise/refresh?id={alice_tok}"),
        &[("authorization", format!("Bearer {}", alice_jwt_v1.token))],
        Vec::new(),
    )
    .await
    .map_err(|e| e.to_string())?;
    assert_eq!(st_400, StatusCode::BAD_REQUEST);

    let (st_403, _) = send_http_post(
        &host,
        port,
        "/hubs/enterprise/refresh",
        &[
            ("x-signalr-connection-token", alice_tok.clone()),
            ("authorization", format!("Bearer {}", bob_jwt.token)),
        ],
        Vec::new(),
    )
    .await
    .map_err(|e| e.to_string())?;
    assert_eq!(st_403, StatusCode::FORBIDDEN);

    // 6. Valid `POST /hubs/enterprise/refresh` elevating Alice to Admin (gen=2).
    let alice_jwt_v2 = fetch_jwt(&host, port, "alice", "Admin", 2)
        .await
        .map_err(|e| e.to_string())?;
    let (st_200, refresh_body) = send_http_post(
        &host,
        port,
        "/hubs/enterprise/refresh",
        &[
            ("x-signalr-connection-token", alice_tok.clone()),
            ("authorization", format!("Bearer {}", alice_jwt_v2.token)),
        ],
        Vec::new(),
    )
    .await
    .map_err(|e| e.to_string())?;
    assert_eq!(st_200, StatusCode::OK);
    let refresh_json: serde_json::Value = serde_json::from_slice(&refresh_body)?;
    assert!(refresh_json.get("tokenLifetimeSeconds").is_some());

    wait_for_len(&alice_refreshes, &alice_refresh_notify, 1).await?;
    assert_eq!(alice_refreshes.lock().expect("lock")[0], "Admin:2");

    // 7. Re-check WhoAmI and call BroadcastAdminAlert.
    let who_after: CallerIdentity = alice.invoke("WhoAmI".to_string()).await?;
    assert_eq!(who_after.role, "Admin");
    assert_eq!(who_after.token_generation, 2);

    alice
        .invoke_with_args::<(), _>("BroadcastAdminAlert".to_string(), |args| {
            args.argument("Cluster maintenance complete");
        })
        .await?;
    wait_for_len(&bob_alerts, &bob_alert_notify, 1).await?;
    assert_eq!(
        bob_alerts.lock().expect("lock")[0],
        "alice:Cluster maintenance complete"
    );

    log::info!("05-auth-jwt-and-refresh live verification PASSED!");

    if once_mode {
        alice_refresh_reg.unregister();
        bob_refresh_reg.unregister();
        bob_user_reg.unregister();
        bob_alert_reg.unregister();
        alice.stop().await;
        bob.stop().await;
        return Ok(());
    }

    while bob_inbox_rx.try_recv().is_ok() {}

    // Keep background peers `alice` and `bob` alive, rotating JWTs via POST /refresh and replying to NotifyUser.
    let mut bob_responder = bob.clone();
    let host_bg = host.clone();
    let bg_task = tokio::spawn(async move {
        let mut alice_gen = 2u32;
        let mut bob_gen = 1u32;
        let mut refresh_tick = tokio::time::interval(Duration::from_secs(45));
        refresh_tick.tick().await;
        loop {
            tokio::select! {
                maybe_msg = bob_inbox_rx.recv() => {
                    let Some((sender, msg)) = maybe_msg else { break; };
                    if sender != "bob" && sender != "alice" {
                        let reply = format!("Ack from Rust user 'bob': received \"{msg}\"");
                        let _ = bob_responder
                            .invoke_with_args::<(), _>("NotifyUser".to_string(), |args| {
                                args.argument(&sender).argument(&reply);
                            })
                            .await;
                    }
                }
                _ = refresh_tick.tick() => {
                    alice_gen += 1;
                    bob_gen += 1;
                    if let Ok(a_jwt) = fetch_jwt(&host_bg, port, "alice", "Admin", alice_gen).await {
                        let _ = send_http_post(
                            &host_bg,
                            port,
                            "/hubs/enterprise/refresh",
                            &[
                                ("x-signalr-connection-token", alice_tok.clone()),
                                ("authorization", format!("Bearer {}", a_jwt.token)),
                            ],
                            Vec::new(),
                        )
                        .await;
                    }
                    if let Ok(b_jwt) = fetch_jwt(&host_bg, port, "bob", "User", bob_gen).await {
                        let _ = send_http_post(
                            &host_bg,
                            port,
                            "/hubs/enterprise/refresh",
                            &[
                                ("x-signalr-connection-token", bob_tok.clone()),
                                ("authorization", format!("Bearer {}", b_jwt.token)),
                            ],
                            Vec::new(),
                        )
                        .await;
                    }
                }
            }
        }
    });

    let (events_tx, _) = broadcast::channel::<UiEvent>(256);
    let app_state = AppState {
        server_url: endpoint.clone(),
        secure,
        host: host.clone(),
        port,
        session: Arc::new(AsyncMutex::new(None)),
        shared: Arc::new(Mutex::new(SharedAuthState {
            connected: false,
            user_id: "web-alice".to_string(),
            role: "Anonymous".to_string(),
            token_generation: 0,
            connection_id: None,
            connection_token: None,
            current_jwt: None,
            expires_utc_ms: 0,
            events: Vec::new(),
        })),
        events_tx,
    };

    // Auto-connect the interactive Rust client as Reader (User) so the UI opens ready to test Admin denial & POST /refresh elevation.
    app_state
        .connect_session("web-alice".to_string(), Some("User".to_string()), 180)
        .await
        .map_err(|e| format!("failed to connect interactive auth client: {e}"))?;

    let root = web_root();
    let idx_path = root.join("index.html");
    let app_js_path = root.join("app.js");
    let css_path = root.join("style.css");

    let router = Router::new()
        .route("/health", get(|| async { (AxumStatusCode::OK, "ok") }))
        .route(
            "/",
            get(move || serve_file(idx_path.clone(), "text/html; charset=utf-8")),
        )
        .route(
            "/app.js",
            get(move || serve_file(app_js_path.clone(), "application/javascript; charset=utf-8")),
        )
        .route(
            "/style.css",
            get(move || serve_file(css_path.clone(), "text/css; charset=utf-8")),
        )
        .route("/api/state", get(api_state))
        .route("/events", get(api_events))
        .route("/api/connect", post(api_connect))
        .route("/api/disconnect", post(api_disconnect))
        .route("/api/refresh", post(api_refresh))
        .route("/api/refresh/test-400", post(api_refresh_test_400))
        .route("/api/refresh/test-403", post(api_refresh_test_403))
        .route("/api/invoke/public-status", post(api_invoke_public_status))
        .route("/api/invoke/who-am-i", post(api_invoke_who_am_i))
        .route("/api/invoke/admin-alert", post(api_invoke_admin_alert))
        .route("/api/invoke/notify-user", post(api_invoke_notify_user))
        .with_state(app_state.clone());

    let addr = SocketAddr::from(([127, 0, 0, 1], client_port()));
    let listener = TcpListener::bind(addr).await?;
    let local_addr = listener.local_addr()?;
    log::info!(
        "auth-jwt-refresh-client UI listening on http://{local_addr} (connected via Rust dxn-signalr-client to {endpoint}/hubs/enterprise)"
    );

    axum::serve(listener, router)
        .with_graceful_shutdown(async {
            let _ = tokio::signal::ctrl_c().await;
            log::info!("shutdown signal received, disconnecting auth clients...");
        })
        .await?;

    bg_task.abort();
    app_state.disconnect_session().await;
    alice_refresh_reg.unregister();
    bob_refresh_reg.unregister();
    bob_user_reg.unregister();
    bob_alert_reg.unregister();
    alice.stop().await;
    bob.stop().await;
    Ok(())
}
