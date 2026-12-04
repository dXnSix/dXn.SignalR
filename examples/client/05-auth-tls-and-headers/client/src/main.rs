use std::{
    collections::VecDeque,
    convert::Infallible,
    net::SocketAddr,
    path::{Path, PathBuf},
    sync::{
        atomic::{AtomicU32, Ordering},
        Arc, Mutex,
    },
    time::{SystemTime, UNIX_EPOCH},
};

use axum::{
    extract::State,
    http::{header, StatusCode},
    response::{
        sse::{Event, KeepAlive, Sse},
        IntoResponse, Response,
    },
    routing::{get, post},
    Json, Router,
};
use dxn_signalr_client::{ErrorKind, SignalRClient, Transports};
use futures_util::Stream;
use serde::{Deserialize, Serialize};
use tokio::{
    net::TcpListener,
    sync::{broadcast, Mutex as AsyncMutex},
};

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
struct SecuritySnapshot {
    user: String,
    role: String,
    token_generation: u32,
    client_app: String,
    correlation_id: String,
}

#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
struct AuditEvent {
    action: String,
    ok: bool,
    detail: serde_json::Value,
    timestamp_ms: u64,
}

struct ActiveHttpsSession {
    client: SignalRClient,
    role: String,
    client_app: String,
    correlation_id: String,
    skip_negotiation: bool,
    last_snapshot: Option<SecuritySnapshot>,
}

struct SecurityUiState {
    host: String,
    port: Option<i32>,
    https_url: String,
    ca_path: String,
    ca_pem: Vec<u8>,
    web_root: PathBuf,
    token_gen: Arc<AtomicU32>,
    request_seq: Arc<AtomicU32>,
    rotations: AtomicU32,
    session: AsyncMutex<Option<ActiveHttpsSession>>,
    audit: Mutex<VecDeque<AuditEvent>>,
    events_tx: broadcast::Sender<(String, String)>,
}

impl SecurityUiState {
    fn emit(&self, name: &str, payload: &impl Serialize) {
        if let Ok(json) = serde_json::to_string(payload) {
            let _ = self.events_tx.send((name.to_string(), json));
        }
    }

    fn record_audit(&self, action: &str, ok: bool, detail: serde_json::Value) {
        let ev = AuditEvent {
            action: action.to_string(),
            ok,
            detail,
            timestamp_ms: now_ms(),
        };
        {
            let mut guard = self.audit.lock().expect("audit lock");
            guard.push_front(ev.clone());
            while guard.len() > 30 {
                guard.pop_back();
            }
        }
        self.emit("audit", &ev);
    }

    fn token_prefix_for(role: &str) -> &'static str {
        match role {
            "admin" => "dxn-admin-gen-",
            "user" => "dxn-user-gen-",
            _ => "dxn-secret-gen-",
        }
    }

    async fn status_snapshot(&self) -> serde_json::Value {
        let guard = self.session.lock().await;
        match guard.as_ref() {
            Some(s) => serde_json::json!({
                "connected": true,
                "httpsEndpoint": self.https_url,
                "caPath": self.ca_path,
                "caBytes": self.ca_pem.len(),
                "role": s.role,
                "clientApp": s.client_app,
                "correlationId": s.correlation_id,
                "skipNegotiation": s.skip_negotiation,
                "connectionId": s.client.connection_id(),
                "tokenGeneration": s.last_snapshot.as_ref().map(|sn| sn.token_generation).unwrap_or(0),
                "rotations": self.rotations.load(Ordering::SeqCst),
                "lastSnapshot": s.last_snapshot,
            }),
            None => serde_json::json!({
                "connected": false,
                "httpsEndpoint": self.https_url,
                "caPath": self.ca_path,
                "caBytes": self.ca_pem.len(),
                "role": "none",
                "clientApp": "dxn-security-demo",
                "correlationId": "corr-0001",
                "skipNegotiation": false,
                "connectionId": serde_json::Value::Null,
                "tokenGeneration": self.token_gen.load(Ordering::SeqCst),
                "rotations": self.rotations.load(Ordering::SeqCst),
                "lastSnapshot": serde_json::Value::Null,
            }),
        }
    }

    async fn connect_https(
        self: &Arc<Self>,
        role: String,
        client_app: String,
        correlation_prefix: String,
        skip_negotiation: bool,
    ) -> Result<(serde_json::Value, SecuritySnapshot), String> {
        if let Some(old) = self.session.lock().await.take() {
            old.client.stop().await;
        }

        let hub_path = if skip_negotiation { "direct" } else { "secure" };
        let token_prefix = Self::token_prefix_for(&role);
        let token_gen_factory = self.token_gen.clone();
        let req_seq = self.request_seq.clone();
        let ca_pem = self.ca_pem.clone();
        let port = self.port;
        let app_hdr = client_app.clone();
        let corr_hdr = correlation_prefix.clone();

        let mut client = SignalRClient::new(&self.host, hub_path, move |c| {
            c.secure();
            if let Some(port) = port {
                c.with_port(port);
            }
            c.use_webpki_roots();
            c.with_additional_root_certificates_pem(ca_pem);

            c.with_access_token_factory(move || {
                let next_gen = token_gen_factory.fetch_add(1, Ordering::SeqCst) + 1;
                async move { Ok::<_, String>(format!("{token_prefix}{next_gen}")) }
            });

            c.with_header("X-Client-App", &app_hdr);
            let corr_base = corr_hdr.clone();
            c.with_request_hook(move |request| {
                let seq = req_seq.fetch_add(1, Ordering::SeqCst) + 1;
                let _ = request.set_header("X-Correlation-Id", format!("{corr_base}-{seq:04}"));
            });
            c.with_invocation_headers(|target| {
                vec![(
                    "traceparent".to_string(),
                    format!(
                        "00-4bf92f3577b34da6a3ce929d0e0e4736-{:016x}-01",
                        target.len()
                    ),
                )]
            });

            if skip_negotiation {
                c.with_transports(Transports::WEB_SOCKETS);
                c.skip_negotiation();
            }
        })
        .map_err(|e| format!("Failed to configure HTTPS Rust client: {e}"))?;

        client
            .start()
            .await
            .map_err(|e| format!("HTTPS/WSS connect failed ({:?}): {e}", e.kind()))?;

        let snapshot: SecuritySnapshot = client
            .invoke("WhoAmI".to_string())
            .await
            .map_err(|e| format!("WhoAmI failed: {e}"))?;

        *self.session.lock().await = Some(ActiveHttpsSession {
            client,
            role: snapshot.role.clone(),
            client_app: snapshot.client_app.clone(),
            correlation_id: snapshot.correlation_id.clone(),
            skip_negotiation,
            last_snapshot: Some(snapshot.clone()),
        });

        let status = self.status_snapshot().await;
        self.emit("status", &status);
        self.record_audit(
            if skip_negotiation {
                "Connect HTTPS/WSS (skip_negotiation /direct)"
            } else {
                "Connect HTTPS/WSS (negotiated /secure)"
            },
            true,
            serde_json::to_value(&snapshot).unwrap_or_default(),
        );
        Ok((status, snapshot))
    }
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

fn parse_https_endpoint(url: &str) -> Result<(String, Option<i32>), String> {
    let rest = url
        .strip_prefix("https://")
        .ok_or_else(|| format!("SIGNALR_HTTPS_URL must start with https://: {url}"))?;
    let authority = rest.split('/').next().unwrap_or_default();
    let (host, port) = match authority.rsplit_once(':') {
        Some((h, p)) => (
            h.to_string(),
            Some(
                p.parse::<i32>()
                    .map_err(|e| format!("invalid port in {url}: {e}"))?,
            ),
        ),
        None => (authority.to_string(), None),
    };
    Ok((host, port))
}

fn content_type_for(path: &Path) -> &'static str {
    match path.extension().and_then(|e| e.to_str()) {
        Some("html") => "text/html; charset=utf-8",
        Some("js") => "text/javascript; charset=utf-8",
        Some("css") => "text/css; charset=utf-8",
        Some("json") => "application/json; charset=utf-8",
        _ => "application/octet-stream",
    }
}

async fn serve_file(path: PathBuf) -> Response {
    match tokio::task::spawn_blocking(move || std::fs::read(&path).map(|bytes| (path, bytes))).await
    {
        Ok(Ok((path, bytes))) => Response::builder()
            .status(StatusCode::OK)
            .header(header::CONTENT_TYPE, content_type_for(&path))
            .header(header::CACHE_CONTROL, "no-store")
            .body(axum::body::Body::from(bytes))
            .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response()),
        _ => (StatusCode::NOT_FOUND, "File not found").into_response(),
    }
}

async fn serve_index(State(state): State<Arc<SecurityUiState>>) -> Response {
    serve_file(state.web_root.join("index.html")).await
}

async fn serve_app_js(State(state): State<Arc<SecurityUiState>>) -> Response {
    serve_file(state.web_root.join("app.js")).await
}

async fn serve_style_css(State(state): State<Arc<SecurityUiState>>) -> Response {
    serve_file(state.web_root.join("style.css")).await
}

async fn api_state(State(state): State<Arc<SecurityUiState>>) -> Json<serde_json::Value> {
    let mut snap = state.status_snapshot().await;
    let audit: Vec<AuditEvent> = state
        .audit
        .lock()
        .expect("audit lock")
        .iter()
        .cloned()
        .collect();
    if let Some(obj) = snap.as_object_mut() {
        obj.insert(
            "audit".to_string(),
            serde_json::to_value(audit).unwrap_or_default(),
        );
    }
    Json(snap)
}

async fn api_events(
    State(state): State<Arc<SecurityUiState>>,
) -> Sse<impl Stream<Item = Result<Event, Infallible>>> {
    let rx = state.events_tx.subscribe();
    let stream = futures_util::stream::unfold(rx, |mut rx| async move {
        loop {
            match rx.recv().await {
                Ok((name, data)) => {
                    let ev = Event::default().event(name).data(data);
                    return Some((Ok(ev), rx));
                }
                Err(broadcast::error::RecvError::Lagged(_)) => continue,
                Err(broadcast::error::RecvError::Closed) => return None,
            }
        }
    });
    Sse::new(stream).keep_alive(KeepAlive::default())
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ConnectRequest {
    role: Option<String>,
    client_app: Option<String>,
    correlation_id: Option<String>,
    skip_negotiation: Option<bool>,
}

async fn api_connect(
    State(state): State<Arc<SecurityUiState>>,
    Json(req): Json<ConnectRequest>,
) -> Response {
    let role = req.role.unwrap_or_else(|| "user".to_string());
    let client_app = req
        .client_app
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| "dxn-security-demo".to_string());
    let correlation_id = req
        .correlation_id
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| "corr".to_string());
    let skip_negotiation = req.skip_negotiation.unwrap_or(false);

    match state
        .connect_https(role, client_app, correlation_id, skip_negotiation)
        .await
    {
        Ok((status, snapshot)) => Json(serde_json::json!({
            "ok": true,
            "state": status,
            "snapshot": snapshot,
        }))
        .into_response(),
        Err(err) => (
            StatusCode::BAD_GATEWAY,
            Json(serde_json::json!({ "ok": false, "error": err })),
        )
            .into_response(),
    }
}

async fn api_rotate(State(state): State<Arc<SecurityUiState>>) -> Response {
    let mut guard = state.session.lock().await;
    let Some(sess) = guard.as_mut() else {
        return (
            StatusCode::CONFLICT,
            Json(serde_json::json!({ "ok": false, "error": "Not connected." })),
        )
            .into_response();
    };

    sess.client.stop().await;
    if let Err(err) = sess.client.start().await {
        return (
            StatusCode::BAD_GATEWAY,
            Json(serde_json::json!({ "ok": false, "error": err.to_string() })),
        )
            .into_response();
    }

    match sess
        .client
        .invoke::<SecuritySnapshot>("WhoAmI".to_string())
        .await
    {
        Ok(snapshot) => {
            sess.correlation_id = snapshot.correlation_id.clone();
            sess.last_snapshot = Some(snapshot.clone());
            drop(guard);
            state.rotations.fetch_add(1, Ordering::SeqCst);
            let status = state.status_snapshot().await;
            state.emit("status", &status);
            state.record_audit(
                "Rotate Token (with_access_token_factory over HTTPS/WSS)",
                true,
                serde_json::to_value(&snapshot).unwrap_or_default(),
            );
            Json(serde_json::json!({
                "ok": true,
                "state": status,
                "snapshot": snapshot,
            }))
            .into_response()
        }
        Err(err) => (
            StatusCode::BAD_GATEWAY,
            Json(serde_json::json!({ "ok": false, "error": err.to_string() })),
        )
            .into_response(),
    }
}

async fn api_disconnect(State(state): State<Arc<SecurityUiState>>) -> Json<serde_json::Value> {
    if let Some(old) = state.session.lock().await.take() {
        old.client.stop().await;
    }
    let status = state.status_snapshot().await;
    state.emit("status", &status);
    Json(serde_json::json!({ "ok": true, "state": status }))
}

async fn api_whoami(State(state): State<Arc<SecurityUiState>>) -> Response {
    let mut client = {
        let guard = state.session.lock().await;
        let Some(sess) = guard.as_ref() else {
            return (
                StatusCode::CONFLICT,
                Json(serde_json::json!({ "ok": false, "error": "Not connected." })),
            )
                .into_response();
        };
        sess.client.clone()
    };

    match client
        .invoke::<SecuritySnapshot>("WhoAmI".to_string())
        .await
    {
        Ok(snap) => {
            if let Some(sess) = state.session.lock().await.as_mut() {
                sess.last_snapshot = Some(snap.clone());
            }
            let status = state.status_snapshot().await;
            state.emit("status", &status);
            state.record_audit(
                "WhoAmI() over HTTPS/WSS",
                true,
                serde_json::to_value(&snap).unwrap_or_default(),
            );
            Json(serde_json::json!({ "ok": true, "snapshot": snap, "state": status }))
                .into_response()
        }
        Err(err) => (
            StatusCode::BAD_GATEWAY,
            Json(serde_json::json!({ "ok": false, "error": err.to_string() })),
        )
            .into_response(),
    }
}

#[derive(Deserialize)]
struct EchoRequest {
    text: Option<String>,
}

async fn api_echo(
    State(state): State<Arc<SecurityUiState>>,
    Json(req): Json<EchoRequest>,
) -> Response {
    let mut client = {
        let guard = state.session.lock().await;
        let Some(sess) = guard.as_ref() else {
            return (
                StatusCode::CONFLICT,
                Json(serde_json::json!({ "ok": false, "error": "Not connected." })),
            )
                .into_response();
        };
        sess.client.clone()
    };

    let text = req
        .text
        .filter(|s| !s.trim().is_empty())
        .unwrap_or_else(|| "Authenticated Rust HTTPS/WSS payload".to_string());
    match client
        .invoke_with_args::<String, _>("VerifyEcho".to_string(), |args| {
            args.argument(&text);
        })
        .await
    {
        Ok(reply) => {
            state.record_audit(
                "VerifyEcho() over HTTPS/WSS",
                true,
                serde_json::json!({ "reply": reply }),
            );
            Json(serde_json::json!({ "ok": true, "reply": reply })).into_response()
        }
        Err(err) => (
            StatusCode::BAD_GATEWAY,
            Json(serde_json::json!({ "ok": false, "error": err.to_string() })),
        )
            .into_response(),
    }
}

#[derive(Deserialize)]
struct AdminRequest {
    command: Option<String>,
}

async fn api_admin(
    State(state): State<Arc<SecurityUiState>>,
    Json(req): Json<AdminRequest>,
) -> Response {
    let mut client = {
        let guard = state.session.lock().await;
        let Some(sess) = guard.as_ref() else {
            return (
                StatusCode::CONFLICT,
                Json(serde_json::json!({ "ok": false, "error": "Not connected." })),
            )
                .into_response();
        };
        sess.client.clone()
    };

    let command = req
        .command
        .unwrap_or_else(|| "rotate-cluster-keys".to_string());
    match client
        .invoke_with_args::<String, _>("AdminAction".to_string(), |args| {
            args.argument(&command);
        })
        .await
    {
        Ok(res) => {
            state.record_audit(
                "AdminAction() — Authorized",
                true,
                serde_json::json!({ "result": res }),
            );
            Json(serde_json::json!({ "ok": true, "result": res })).into_response()
        }
        Err(err) => {
            let detail = serde_json::json!({
                "errorKind": format!("{:?}", err.kind()),
                "serverMessage": err.server_message(),
                "error": err.to_string(),
            });
            state.record_audit(
                "AdminAction() — Denied (HubException)",
                false,
                detail.clone(),
            );
            Json(serde_json::json!({
                "ok": false,
                "errorKind": format!("{:?}", err.kind()),
                "serverMessage": err.server_message(),
                "error": err.to_string(),
            }))
            .into_response()
        }
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Probe401Request {
    bad_token: Option<bool>,
}

async fn api_probe_401(
    State(state): State<Arc<SecurityUiState>>,
    Json(req): Json<Probe401Request>,
) -> Json<serde_json::Value> {
    let bad_token = req.bad_token.unwrap_or(false);
    let ca_pem = state.ca_pem.clone();
    let port = state.port;

    let res = SignalRClient::connect_with(&state.host, "secure", move |c| {
        c.secure();
        if let Some(port) = port {
            c.with_port(port);
        }
        c.use_webpki_roots();
        c.with_additional_root_certificates_pem(ca_pem.clone());
        if bad_token {
            c.authenticate_bearer("invalid-forged-token".to_string());
        }
    })
    .await;

    let payload = match res {
        Err(err) => serde_json::json!({
            "probe": if bad_token { "Invalid Bearer token over HTTPS" } else { "Missing Bearer token over HTTPS" },
            "rejected": true,
            "errorKind": format!("{:?}", err.kind()),
            "isAuthenticationError": err.kind() == ErrorKind::Authentication,
            "error": err.to_string(),
        }),
        Ok(client) => {
            client.stop().await;
            serde_json::json!({
                "rejected": false,
                "error": "Unexpectedly connected without valid credentials",
            })
        }
    };
    state.record_audit(
        if bad_token {
            "401 Probe (Invalid Token over HTTPS)"
        } else {
            "401 Probe (No Token over HTTPS)"
        },
        true,
        payload.clone(),
    );
    Json(payload)
}

fn client_port() -> u16 {
    std::env::var("CLIENT_PORT")
        .ok()
        .and_then(|v| v.trim().parse::<u16>().ok())
        .unwrap_or(0)
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    env_logger::Builder::from_env(env_logger::Env::default().default_filter_or("info")).init();

    let once_mode = std::env::args().any(|a| a == "--once");
    let https_url = std::env::var("SIGNALR_HTTPS_URL").map_err(|_| {
        "SIGNALR_HTTPS_URL is not set. Run via `aspire run` to generate TLS certificates and wire endpoints."
    })?;
    let ca_path = std::env::var("SIGNALR_CA_PATH").map_err(|_| {
        "SIGNALR_CA_PATH is not set. Run via `aspire run` to generate the ephemeral CA certificate."
    })?;

    let ca_pem = std::fs::read(&ca_path)?;
    let (host, port) = parse_https_endpoint(&https_url)?;
    log::info!(
        "Loaded custom root CA ({} bytes) from {ca_path}; targeting {https_url}",
        ca_pem.len()
    );

    // =========================================================================
    // 1. Negotiated HTTPS + Dynamic Bearer Token Factory + Custom Headers + TLS
    // =========================================================================
    log::info!(
        "=== 1. Negotiated HTTPS with dynamic token provider, custom headers & custom CA ==="
    );
    let token_gen = Arc::new(AtomicU32::new(0));
    let request_seq = Arc::new(AtomicU32::new(0));

    let token_gen_factory = token_gen.clone();
    let request_seq_hook = request_seq.clone();
    let ca_pem_negotiated = ca_pem.clone();

    let mut negotiated_client = SignalRClient::new(&host, "secure", move |c| {
        c.secure();
        if let Some(port) = port {
            c.with_port(port);
        }
        c.use_webpki_roots();
        c.with_additional_root_certificates_pem(ca_pem_negotiated);

        c.with_access_token_factory(move || {
            let next_gen = token_gen_factory.fetch_add(1, Ordering::SeqCst) + 1;
            async move { Ok::<_, String>(format!("dxn-secret-gen-{next_gen}")) }
        });

        c.with_header("X-Client-App", "dxn-security-demo");
        c.with_request_hook(move |request| {
            let seq = request_seq_hook.fetch_add(1, Ordering::SeqCst) + 1;
            let _ = request.set_header("X-Correlation-Id", format!("corr-{seq:04}"));
        });
        c.with_invocation_headers(|target| {
            vec![(
                "traceparent".to_string(),
                format!(
                    "00-4bf92f3577b34da6a3ce929d0e0e4736-{:016x}-01",
                    target.len()
                ),
            )]
        });
    })?;

    negotiated_client.start().await?;
    let first_snapshot: SecuritySnapshot = negotiated_client.invoke("WhoAmI".to_string()).await?;
    log::info!("First connect snapshot: {first_snapshot:?}");
    assert_eq!(first_snapshot.client_app, "dxn-security-demo");
    assert!(first_snapshot.correlation_id.starts_with("corr-"));
    assert!(first_snapshot.token_generation >= 1);

    negotiated_client.stop().await;
    negotiated_client.start().await?;
    let refreshed_snapshot: SecuritySnapshot =
        negotiated_client.invoke("WhoAmI".to_string()).await?;
    log::info!("After restart snapshot (refreshed token): {refreshed_snapshot:?}");
    assert!(
        refreshed_snapshot.token_generation > first_snapshot.token_generation,
        "expected fresh token generation after restart"
    );

    let echoed: String = negotiated_client
        .invoke_with_args("VerifyEcho".to_string(), |args| {
            args.argument("mutual trust over custom CA");
        })
        .await?;
    log::info!("VerifyEcho response: {echoed}");
    negotiated_client.stop().await;

    // =========================================================================
    // 2. Direct WebSocket Mode (`skip_negotiation`) + `authenticate_bearer`
    // =========================================================================
    log::info!("=== 2. Direct wss:// connection with skip_negotiation() & authenticate_bearer ===");
    let ca_pem_direct = ca_pem.clone();
    let mut direct_client = SignalRClient::connect_with(&host, "direct", move |c| {
        c.secure();
        if let Some(port) = port {
            c.with_port(port);
        }
        c.use_webpki_roots();
        c.with_additional_root_certificates_pem(ca_pem_direct.clone());
        c.authenticate_bearer("dxn-secret-gen-99".to_string());
        c.with_header("X-Client-App", "dxn-direct-ws");
        c.with_header("X-Correlation-Id", "corr-direct-0001");
        c.with_transports(Transports::WEB_SOCKETS);
        c.skip_negotiation();
    })
    .await?;

    assert!(
        direct_client.connection_id().is_none(),
        "skip_negotiation() bypasses /negotiate so connection_id() is None"
    );
    let direct_snapshot: SecuritySnapshot = direct_client.invoke("WhoAmI".to_string()).await?;
    log::info!("Direct skip_negotiation snapshot: {direct_snapshot:?}");
    assert_eq!(direct_snapshot.token_generation, 99);
    assert_eq!(direct_snapshot.client_app, "dxn-direct-ws");
    direct_client.stop().await;

    // =========================================================================
    // 3. Negative Verification: Invalid Bearer Token Rejected with 401
    // =========================================================================
    log::info!("=== 3. Verifying invalid Bearer token fails with ErrorKind::Authentication ===");
    let ca_pem_probe = ca_pem.clone();
    let rejected = SignalRClient::connect_with(&host, "secure", move |c| {
        c.secure();
        if let Some(port) = port {
            c.with_port(port);
        }
        c.use_webpki_roots();
        c.with_additional_root_certificates_pem(ca_pem_probe.clone());
        c.authenticate_bearer("invalid-token".to_string());
    })
    .await;

    match rejected {
        Err(err) if err.kind() == ErrorKind::Authentication => {
            log::info!("Observed expected authentication rejection: {err}");
        }
        Ok(_) => {
            return Err("expected invalid token connection to be rejected".into());
        }
        Err(other) => {
            return Err(format!("expected ErrorKind::Authentication, got {other:?}").into());
        }
    }

    if once_mode {
        log::info!("05-auth-tls-and-headers (--once) completed cleanly.");
        return Ok(());
    }

    let web_root = std::env::var("WEB_ROOT")
        .map(PathBuf::from)
        .unwrap_or_else(|_| PathBuf::from("web"));
    let (events_tx, _) = broadcast::channel::<(String, String)>(128);

    let ui_state = Arc::new(SecurityUiState {
        host,
        port,
        https_url,
        ca_path,
        ca_pem,
        web_root,
        token_gen,
        request_seq,
        rotations: AtomicU32::new(1),
        session: AsyncMutex::new(None),
        audit: Mutex::new(VecDeque::with_capacity(32)),
        events_tx,
    });

    if let Err(err) = ui_state
        .connect_https(
            "service".to_string(),
            "dxn-security-demo".to_string(),
            "corr".to_string(),
            false,
        )
        .await
    {
        log::warn!("Initial interactive HTTPS connect failed: {err}");
    }

    let router = Router::new()
        .route("/health", get(|| async { "ok" }))
        .route("/", get(serve_index))
        .route("/app.js", get(serve_app_js))
        .route("/style.css", get(serve_style_css))
        .route("/api/state", get(api_state))
        .route("/events", get(api_events))
        .route("/api/connect", post(api_connect))
        .route("/api/rotate", post(api_rotate))
        .route("/api/disconnect", post(api_disconnect))
        .route("/api/whoami", post(api_whoami))
        .route("/api/echo", post(api_echo))
        .route("/api/admin", post(api_admin))
        .route("/api/probe-401", post(api_probe_401))
        .with_state(ui_state.clone());

    let addr = SocketAddr::from(([127, 0, 0, 1], client_port()));
    let listener = TcpListener::bind(addr).await?;
    let bound = listener.local_addr()?;
    log::info!(
        "security-client interactive UI listening on http://{bound} (powered by Rust HTTPS/WSS dxn-signalr-client)"
    );

    axum::serve(listener, router)
        .with_graceful_shutdown(async {
            let _ = tokio::signal::ctrl_c().await;
        })
        .await?;

    if let Some(old) = ui_state.session.lock().await.take() {
        old.client.stop().await;
    }
    log::info!("05-auth-tls-and-headers stopped cleanly.");
    Ok(())
}
