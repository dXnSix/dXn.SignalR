use std::{
    convert::Infallible,
    net::SocketAddr,
    path::PathBuf,
    sync::{Arc, Mutex, PoisonError},
    time::{Duration, Instant},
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
use dxn_signalr_client::{
    CallbackHandler, HttpVersion, SignalRClient, StatefulReconnectConfig, Transports,
};
use futures_util::stream::{self, Stream};
use http::{Method, Request, StatusCode};
use http_body_util::{BodyExt, Empty};
use hyper_util::rt::TokioIo;
use serde::{Deserialize, Serialize};
use tokio::{
    net::{TcpListener, TcpStream},
    sync::{broadcast, Mutex as AsyncMutex},
};

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ConnectionDetails {
    connection_id: String,
    transport: String,
    transfer_format: String,
    stateful_reconnect: bool,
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
    https_url: Option<String>,
    tls_available: bool,
    transport: String,
    protocol: String,
    use_tls_h2: bool,
    stateful_reconnect: bool,
    details: Option<ConnectionDetails>,
    counter: i64,
    last_rtt_ms: Option<f64>,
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
        transport: String,
        protocol: String,
        use_tls_h2: bool,
        stateful_reconnect: bool,
        details: Option<ConnectionDetails>,
        counter: i64,
        last_rtt_ms: Option<f64>,
    },
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ConnectConfigRequest {
    transport: String,
    protocol: String,
    #[serde(default)]
    use_tls_h2: bool,
    #[serde(default = "default_true")]
    stateful_reconnect: bool,
}

fn default_true() -> bool {
    true
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct EchoRequest {
    message: String,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct BroadcastRequest {
    text: String,
}

#[derive(Clone)]
struct HttpsTarget {
    url: String,
    host: String,
    port: u16,
    ca_pem: Vec<u8>,
}

struct ActiveSession {
    client: SignalRClient,
    unregister_broadcast: Box<dyn FnOnce() + Send + Sync>,
}

struct SharedState {
    connected: bool,
    transport: String,
    protocol: String,
    use_tls_h2: bool,
    stateful_reconnect: bool,
    details: Option<ConnectionDetails>,
    counter: i64,
    last_rtt_ms: Option<f64>,
    events: Vec<LogEntry>,
}

#[derive(Clone)]
struct AppState {
    http_url: String,
    http_secure: bool,
    http_host: String,
    http_port: u16,
    https_target: Option<HttpsTarget>,
    session: Arc<AsyncMutex<Option<ActiveSession>>>,
    shared: Arc<Mutex<SharedState>>,
    events_tx: broadcast::Sender<UiEvent>,
}

impl AppState {
    fn log_line(&self, text: impl Into<String>, level: &str) {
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
                transport: guard.transport.clone(),
                protocol: guard.protocol.clone(),
                use_tls_h2: guard.use_tls_h2,
                stateful_reconnect: guard.stateful_reconnect,
                details: guard.details.clone(),
                counter: guard.counter,
                last_rtt_ms: guard.last_rtt_ms,
            }
        };
        let _ = self.events_tx.send(evt);
    }

    fn snapshot(&self) -> StateSnapshot {
        let guard = self.shared.lock().unwrap_or_else(PoisonError::into_inner);
        StateSnapshot {
            connected: guard.connected,
            server_url: self.http_url.clone(),
            https_url: self.https_target.as_ref().map(|t| t.url.clone()),
            tls_available: self.https_target.is_some(),
            transport: guard.transport.clone(),
            protocol: guard.protocol.clone(),
            use_tls_h2: guard.use_tls_h2,
            stateful_reconnect: guard.stateful_reconnect,
            details: guard.details.clone(),
            counter: guard.counter,
            last_rtt_ms: guard.last_rtt_ms,
            events: guard.events.clone(),
        }
    }

    async fn disconnect_session(&self) {
        let previous = {
            let mut lock = self.session.lock().await;
            lock.take()
        };
        if let Some(sess) = previous {
            (sess.unregister_broadcast)();
            sess.client.stop().await;
        }
        {
            let mut guard = self.shared.lock().unwrap_or_else(PoisonError::into_inner);
            guard.connected = false;
            guard.details = None;
            guard.counter = 0;
        }
        self.emit_state();
    }

    async fn connect_with_config(
        &self,
        cfg: ConnectConfigRequest,
    ) -> Result<StateSnapshot, String> {
        self.disconnect_session().await;

        let transport_name = match cfg.transport.as_str() {
            "ServerSentEvents" => "ServerSentEvents",
            "LongPolling" => "LongPolling",
            _ => "WebSockets",
        };
        let transport_mask = match transport_name {
            "ServerSentEvents" => Transports::SERVER_SENT_EVENTS,
            "LongPolling" => Transports::LONG_POLLING,
            _ => Transports::WEB_SOCKETS,
        };
        let proto_name = if transport_name == "ServerSentEvents" {
            "json"
        } else if cfg.protocol.eq_ignore_ascii_case("messagepack") {
            "messagepack"
        } else {
            "json"
        };
        let use_msgpack = proto_name == "messagepack";
        let use_tls_h2 = cfg.use_tls_h2 && self.https_target.is_some();
        let stateful = cfg.stateful_reconnect;

        let started = Instant::now();
        let mut client = if use_tls_h2 {
            let target = self
                .https_target
                .as_ref()
                .ok_or_else(|| "TLS/HTTP2 endpoint is not configured".to_string())?;
            let ca_pem = target.ca_pem.clone();
            let port = target.port;
            SignalRClient::connect_with(&target.host, "hubs/transport", move |c| {
                c.secure();
                c.with_port(i32::from(port));
                c.with_additional_root_certificates_pem(ca_pem.clone());
                c.with_transports(transport_mask);
                c.with_http_version(HttpVersion::Http2);
                if use_msgpack {
                    c.with_messagepack_protocol();
                }
                if stateful {
                    c.with_stateful_reconnect(StatefulReconnectConfig::default());
                }
            })
            .await
            .map_err(|e| e.to_string())?
        } else {
            let secure = self.http_secure;
            let port = self.http_port;
            SignalRClient::connect_with(&self.http_host, "hubs/transport", move |c| {
                if secure {
                    c.secure();
                } else {
                    c.unsecure();
                }
                c.with_port(i32::from(port));
                c.with_transports(transport_mask);
                c.with_http_version(HttpVersion::Http1);
                if use_msgpack {
                    c.with_messagepack_protocol();
                }
                if stateful {
                    c.with_stateful_reconnect(StatefulReconnectConfig::default());
                }
            })
            .await
            .map_err(|e| e.to_string())?
        };

        let connect_ms = (started.elapsed().as_secs_f64() * 1000.0 * 100.0).round() / 100.0;

        let st = self.clone();
        let reg = client.register_typed(
            "Broadcast",
            move |_ctx, (sender, text): (String, String)| {
                st.log_line(format!("[Broadcast] {sender}: {text}"), "accent");
            },
        );

        let inspect_t0 = Instant::now();
        let details: ConnectionDetails = client
            .invoke("InspectConnection".to_string())
            .await
            .map_err(|e| e.to_string())?;
        let rtt_ms = (inspect_t0.elapsed().as_secs_f64() * 1000.0 * 100.0).round() / 100.0;

        {
            let mut lock = self.session.lock().await;
            *lock = Some(ActiveSession {
                client,
                unregister_broadcast: Box::new(move || reg.unregister()),
            });
        }
        {
            let mut guard = self.shared.lock().unwrap_or_else(PoisonError::into_inner);
            guard.connected = true;
            guard.transport = transport_name.to_string();
            guard.protocol = proto_name.to_string();
            guard.use_tls_h2 = use_tls_h2;
            guard.stateful_reconnect = stateful;
            guard.details = Some(details.clone());
            guard.counter = 0;
            guard.last_rtt_ms = Some(rtt_ms);
        }

        let stack_label = if use_tls_h2 {
            "TLS + HTTP/2 (RFC 8441)"
        } else {
            "HTTP/1.1"
        };
        self.log_line(
            format!(
                "Rust dxn-signalr-client connected via {transport_name} ({}, {stack_label}, stateful={stateful}) in {connect_ms:.1} ms",
                proto_name.to_uppercase()
            ),
            "ok",
        );
        self.log_line(
            format!(
                "InspectConnection => transport={}, format={}, stateful={} ({rtt_ms:.2} ms)",
                details.transport, details.transfer_format, details.stateful_reconnect
            ),
            "ok",
        );
        self.emit_state();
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
        return Err(
            format!("endpoint URL must start with http:// or https://, got '{raw}'").into(),
        );
    };
    let authority = rest.split('/').next().unwrap_or(rest);
    let (host, port_str) = authority
        .rsplit_once(':')
        .ok_or_else(|| format!("endpoint URL must include an explicit port, got '{raw}'"))?;
    let port: u16 = port_str.parse()?;
    Ok((secure, host.to_string(), port))
}

async fn fetch_backend_info(
    host: &str,
    port: u16,
) -> Result<serde_json::Value, Box<dyn std::error::Error + Send + Sync>> {
    let stream = TcpStream::connect((host, port)).await?;
    let (mut sender, conn) = hyper::client::conn::http1::handshake(TokioIo::new(stream)).await?;
    tokio::spawn(async move {
        let _ = conn.await;
    });
    let req = Request::builder()
        .method(Method::GET)
        .uri("/api/info")
        .header("host", format!("{host}:{port}"))
        .body(Empty::<Bytes>::new())?;
    let resp = sender.send_request(req).await?;
    if resp.status() != StatusCode::OK {
        return Err(format!("GET /api/info returned {}", resp.status()).into());
    }
    let bytes = resp.into_body().collect().await?.to_bytes();
    Ok(serde_json::from_slice(&bytes)?)
}

async fn clone_active_client(state: &AppState) -> Result<SignalRClient, String> {
    let lock = state.session.lock().await;
    lock.as_ref()
        .map(|s| s.client.clone())
        .ok_or_else(|| "not connected".to_string())
}

async fn api_state(State(state): State<AppState>) -> Json<StateSnapshot> {
    Json(state.snapshot())
}

async fn api_info(State(state): State<AppState>) -> Response {
    match fetch_backend_info(&state.http_host, state.http_port).await {
        Ok(val) => Json(val).into_response(),
        Err(err) => (
            AxumStatusCode::BAD_GATEWAY,
            Json(serde_json::json!({ "error": err.to_string() })),
        )
            .into_response(),
    }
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

async fn api_connect(
    State(state): State<AppState>,
    Json(req): Json<ConnectConfigRequest>,
) -> Response {
    match state.connect_with_config(req).await {
        Ok(snap) => Json(snap).into_response(),
        Err(err) => {
            state.log_line(format!("Connect failed: {err}"), "err");
            (
                AxumStatusCode::BAD_GATEWAY,
                Json(serde_json::json!({ "error": err })),
            )
                .into_response()
        }
    }
}

async fn api_echo(State(state): State<AppState>, Json(req): Json<EchoRequest>) -> Response {
    let mut client = match clone_active_client(&state).await {
        Ok(c) => c,
        Err(err) => {
            return (
                AxumStatusCode::BAD_GATEWAY,
                Json(serde_json::json!({ "error": err })),
            )
                .into_response();
        }
    };
    let msg = if req.message.is_empty() {
        "ping".to_string()
    } else {
        req.message
    };
    let t0 = Instant::now();
    match client
        .invoke_with_args::<String, _>("Echo".to_string(), |args| {
            args.argument(&msg);
        })
        .await
    {
        Ok(echoed) => {
            let rtt_ms = (t0.elapsed().as_secs_f64() * 1000.0 * 100.0).round() / 100.0;
            let (transport, stack) = {
                let mut guard = state.shared.lock().unwrap_or_else(PoisonError::into_inner);
                guard.last_rtt_ms = Some(rtt_ms);
                (
                    guard.transport.clone(),
                    if guard.use_tls_h2 {
                        "TLS/H2"
                    } else {
                        "HTTP/1.1"
                    },
                )
            };
            state.log_line(
                format!("Echo(\"{echoed}\") via {transport} ({stack}) -> {rtt_ms:.2} ms"),
                "ok",
            );
            state.emit_state();
            Json(serde_json::json!({
                "echoed": echoed,
                "rttMs": rtt_ms,
                "transport": transport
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

async fn api_counter(State(state): State<AppState>) -> Response {
    let mut client = match clone_active_client(&state).await {
        Ok(c) => c,
        Err(err) => {
            return (
                AxumStatusCode::BAD_GATEWAY,
                Json(serde_json::json!({ "error": err })),
            )
                .into_response();
        }
    };
    match client.invoke::<i64>("IncrementCounter".to_string()).await {
        Ok(val) => {
            {
                let mut guard = state.shared.lock().unwrap_or_else(PoisonError::into_inner);
                guard.counter = val;
            }
            state.log_line(
                format!("IncrementCounter => {val} (stored on HubCallerContext items)"),
                "ok",
            );
            state.emit_state();
            Json(serde_json::json!({ "counter": val })).into_response()
        }
        Err(err) => (
            AxumStatusCode::BAD_GATEWAY,
            Json(serde_json::json!({ "error": err.to_string() })),
        )
            .into_response(),
    }
}

async fn api_inspect(State(state): State<AppState>) -> Response {
    let mut client = match clone_active_client(&state).await {
        Ok(c) => c,
        Err(err) => {
            return (
                AxumStatusCode::BAD_GATEWAY,
                Json(serde_json::json!({ "error": err })),
            )
                .into_response();
        }
    };
    let t0 = Instant::now();
    match client
        .invoke::<ConnectionDetails>("InspectConnection".to_string())
        .await
    {
        Ok(details) => {
            let rtt_ms = (t0.elapsed().as_secs_f64() * 1000.0 * 100.0).round() / 100.0;
            {
                let mut guard = state.shared.lock().unwrap_or_else(PoisonError::into_inner);
                guard.details = Some(details.clone());
                guard.last_rtt_ms = Some(rtt_ms);
            }
            state.log_line(
                format!(
                    "InspectConnection => transport={}, format={}, stateful={} ({rtt_ms:.2} ms)",
                    details.transport, details.transfer_format, details.stateful_reconnect
                ),
                "ok",
            );
            state.emit_state();
            Json(serde_json::json!({ "details": details, "rttMs": rtt_ms })).into_response()
        }
        Err(err) => (
            AxumStatusCode::BAD_GATEWAY,
            Json(serde_json::json!({ "error": err.to_string() })),
        )
            .into_response(),
    }
}

async fn api_broadcast(
    State(state): State<AppState>,
    Json(req): Json<BroadcastRequest>,
) -> Response {
    let text = req.text.trim().to_string();
    if text.is_empty() {
        return (
            AxumStatusCode::BAD_REQUEST,
            Json(serde_json::json!({ "error": "text cannot be empty" })),
        )
            .into_response();
    }
    let mut client = match clone_active_client(&state).await {
        Ok(c) => c,
        Err(err) => {
            return (
                AxumStatusCode::BAD_GATEWAY,
                Json(serde_json::json!({ "error": err })),
            )
                .into_response();
        }
    };
    let sender_label = {
        let guard = state.shared.lock().unwrap_or_else(PoisonError::into_inner);
        let stack = if guard.use_tls_h2 {
            "TLS/H2"
        } else {
            "HTTP/1.1"
        };
        format!("Rust UI ({}, {stack})", guard.transport)
    };
    match client
        .invoke_with_args::<(), _>("BroadcastMessage".to_string(), |args| {
            args.argument(&sender_label).argument(&text);
        })
        .await
    {
        Ok(()) => Json(serde_json::json!({ "sent": true })).into_response(),
        Err(err) => (
            AxumStatusCode::BAD_GATEWAY,
            Json(serde_json::json!({ "error": err.to_string() })),
        )
            .into_response(),
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    env_logger::Builder::from_env(env_logger::Env::default().default_filter_or("info")).init();

    let once_mode = std::env::args().any(|a| a == "--once");
    let http_url = std::env::var("SIGNALR_URL").map_err(|_| {
        "SIGNALR_URL is not set. Run via `aspire run` or set SIGNALR_URL=http://127.0.0.1:<port>."
    })?;
    let (http_secure, http_host, http_port) = parse_endpoint(&http_url)?;

    // 1. HTTP/1.1 WebSockets (JSON)
    log::info!("[1/5] testing HTTP/1.1 WebSockets on {http_url}/hubs/transport");
    let mut ws_client = SignalRClient::connect_with(&http_host, "hubs/transport", move |c| {
        if http_secure {
            c.secure();
        } else {
            c.unsecure();
        }
        c.with_port(i32::from(http_port));
        c.with_transports(Transports::WEB_SOCKETS);
        c.with_http_version(HttpVersion::Http1);
    })
    .await?;
    let ws_info: ConnectionDetails = ws_client.invoke("InspectConnection".to_string()).await?;
    let ws_echo: String = ws_client
        .invoke_with_args("Echo".to_string(), |a| {
            a.argument("hello-ws-http1");
        })
        .await?;
    assert!(!ws_info.connection_id.is_empty());
    assert_eq!(ws_info.transport, "WebSockets");
    assert_eq!(ws_echo, "hello-ws-http1");
    ws_client.stop().await;

    // 2. Server-Sent Events (SSE, JSON text transport)
    log::info!("[2/5] testing Server-Sent Events (SSE) on {http_url}/hubs/transport");
    let mut sse_client = SignalRClient::connect_with(&http_host, "hubs/transport", move |c| {
        if http_secure {
            c.secure();
        } else {
            c.unsecure();
        }
        c.with_port(i32::from(http_port));
        c.with_transports(Transports::SERVER_SENT_EVENTS);
    })
    .await?;
    let sse_info: ConnectionDetails = sse_client.invoke("InspectConnection".to_string()).await?;
    let sse_echo: String = sse_client
        .invoke_with_args("Echo".to_string(), |a| {
            a.argument("hello-sse");
        })
        .await?;
    assert_eq!(sse_info.transport, "ServerSentEvents");
    assert_eq!(sse_info.transfer_format, "Text");
    assert_eq!(sse_echo, "hello-sse");
    sse_client.stop().await;

    // 3. Long Polling (MessagePack binary transport + clean DELETE on stop)
    log::info!("[3/5] testing Long Polling (MessagePack) on {http_url}/hubs/transport");
    let mut lp_client = SignalRClient::connect_with(&http_host, "hubs/transport", move |c| {
        if http_secure {
            c.secure();
        } else {
            c.unsecure();
        }
        c.with_port(i32::from(http_port));
        c.with_transports(Transports::LONG_POLLING);
        c.with_messagepack_protocol();
    })
    .await?;
    let lp_info: ConnectionDetails = lp_client.invoke("InspectConnection".to_string()).await?;
    let lp_echo: String = lp_client
        .invoke_with_args("Echo".to_string(), |a| {
            a.argument("hello-long-polling-msgpack");
        })
        .await?;
    assert_eq!(lp_info.transport, "LongPolling");
    assert_eq!(lp_echo, "hello-long-polling-msgpack");
    lp_client.stop().await;

    // 4. Stateful Reconnect over WebSockets
    log::info!("[4/5] testing Stateful Reconnect on {http_url}/hubs/transport");
    let mut sr_client = SignalRClient::connect_with(&http_host, "hubs/transport", move |c| {
        if http_secure {
            c.secure();
        } else {
            c.unsecure();
        }
        c.with_port(i32::from(http_port));
        c.with_transports(Transports::WEB_SOCKETS);
        c.with_stateful_reconnect(StatefulReconnectConfig::default());
    })
    .await?;
    let sr_info: ConnectionDetails = sr_client.invoke("InspectConnection".to_string()).await?;
    let c1: i64 = sr_client.invoke("IncrementCounter".to_string()).await?;
    let c2: i64 = sr_client.invoke("IncrementCounter".to_string()).await?;
    assert!(sr_info.stateful_reconnect);
    assert_eq!((c1, c2), (1, 2));
    sr_client.stop().await;

    // 5. rustls TLS + HTTP/2 Extended CONNECT (RFC 8441) WebSockets
    let https_target = if let (Ok(https_url), Ok(ca_path)) = (
        std::env::var("SIGNALR_HTTPS_URL"),
        std::env::var("SIGNALR_TLS_CA_PATH"),
    ) {
        log::info!(
            "[5/5] testing TLS + HTTP/2 Extended CONNECT (RFC 8441) on {https_url}/hubs/transport"
        );
        let (_, https_host, https_port) = parse_endpoint(&https_url)?;
        let ca_pem = std::fs::read(&ca_path)?;

        let ca_clone = ca_pem.clone();
        let mut h2_ws = SignalRClient::connect_with(&https_host, "hubs/transport", move |c| {
            c.secure();
            c.with_port(i32::from(https_port));
            c.with_additional_root_certificates_pem(ca_clone.clone());
            c.with_transports(Transports::WEB_SOCKETS);
            c.with_http_version(HttpVersion::Http2);
        })
        .await?;
        let h2_info: ConnectionDetails = h2_ws.invoke("InspectConnection".to_string()).await?;
        let h2_echo: String = h2_ws
            .invoke_with_args("Echo".to_string(), |a| {
                a.argument("hello-tls-h2-rfc8441");
            })
            .await?;
        assert_eq!(h2_info.transport, "WebSockets");
        assert_eq!(h2_echo, "hello-tls-h2-rfc8441");
        h2_ws.stop().await;
        Some(HttpsTarget {
            url: https_url,
            host: https_host,
            port: https_port,
            ca_pem,
        })
    } else {
        log::info!(
            "[5/5] skipping TLS + HTTP/2 check (SIGNALR_HTTPS_URL / SIGNALR_TLS_CA_PATH not set)"
        );
        None
    };

    log::info!("06-all-transports-tls-h2 live verification PASSED!");

    if once_mode {
        return Ok(());
    }

    // Background monitor client publishing periodic latency probes.
    let (monitor, transport_label) = if let Some(ref target) = https_target {
        let ca_pem = target.ca_pem.clone();
        let https_port = target.port;
        let client = SignalRClient::connect_with(&target.host, "hubs/transport", move |c| {
            c.secure();
            c.with_port(i32::from(https_port));
            c.with_additional_root_certificates_pem(ca_pem.clone());
            c.with_transports(Transports::WEB_SOCKETS);
            c.with_http_version(HttpVersion::Http2);
            c.with_stateful_reconnect(StatefulReconnectConfig::default());
        })
        .await?;
        (client, "TLS+HTTP/2 RFC 8441 WebSockets (StatefulReconnect)")
    } else {
        let client = SignalRClient::connect_with(&http_host, "hubs/transport", move |c| {
            if http_secure {
                c.secure();
            } else {
                c.unsecure();
            }
            c.with_port(i32::from(http_port));
            c.with_transports(Transports::WEB_SOCKETS);
            c.with_stateful_reconnect(StatefulReconnectConfig::default());
        })
        .await?;
        (client, "HTTP/1.1 WebSockets (StatefulReconnect)")
    };

    let mut monitor_task_client = monitor.clone();
    let monitor_task = tokio::spawn(async move {
        let mut probe_tick = tokio::time::interval(Duration::from_secs(15));
        probe_tick.tick().await;
        let mut probe_seq = 1u64;
        loop {
            probe_tick.tick().await;
            let started = Instant::now();
            let payload = format!("probe-{probe_seq}");
            match monitor_task_client
                .invoke_with_args::<String, _>("Echo".to_string(), |a| {
                    a.argument(&payload);
                })
                .await
            {
                Ok(echoed) => {
                    let rtt_ms = started.elapsed().as_secs_f64() * 1000.0;
                    let counter: i64 = monitor_task_client
                        .invoke("IncrementCounter".to_string())
                        .await
                        .unwrap_or(0);
                    let summary = format!(
                        "{transport_label} ok — echo='{echoed}', rtt={rtt_ms:.2}ms, counter={counter}"
                    );
                    let _ = monitor_task_client
                        .invoke_with_args::<(), _>("BroadcastMessage".to_string(), |a| {
                            a.argument("Rust Monitor (TLS/H2)").argument(&summary);
                        })
                        .await;
                    probe_seq = probe_seq.wrapping_add(1);
                }
                Err(err) => {
                    log::warn!("[rust-monitor] echo probe failed: {err}");
                    break;
                }
            }
        }
    });

    let (events_tx, _) = broadcast::channel::<UiEvent>(256);
    let tls_available = https_target.is_some();
    let app_state = AppState {
        http_url: http_url.clone(),
        http_secure,
        http_host: http_host.clone(),
        http_port,
        https_target,
        session: Arc::new(AsyncMutex::new(None)),
        shared: Arc::new(Mutex::new(SharedState {
            connected: false,
            transport: "WebSockets".to_string(),
            protocol: "json".to_string(),
            use_tls_h2: tls_available,
            stateful_reconnect: true,
            details: None,
            counter: 0,
            last_rtt_ms: None,
            events: Vec::new(),
        })),
        events_tx,
    };

    // Start connected over TLS + HTTP/2 (RFC 8441) if available, otherwise HTTP/1.1 WebSockets.
    app_state
        .connect_with_config(ConnectConfigRequest {
            transport: "WebSockets".to_string(),
            protocol: "json".to_string(),
            use_tls_h2: tls_available,
            stateful_reconnect: true,
        })
        .await
        .map_err(|e| format!("failed to connect interactive transport client: {e}"))?;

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
        .route("/api/info", get(api_info))
        .route("/events", get(api_events))
        .route("/api/connect", post(api_connect))
        .route("/api/echo", post(api_echo))
        .route("/api/counter", post(api_counter))
        .route("/api/inspect", post(api_inspect))
        .route("/api/broadcast", post(api_broadcast))
        .with_state(app_state.clone());

    let addr = SocketAddr::from(([127, 0, 0, 1], client_port()));
    let listener = TcpListener::bind(addr).await?;
    let local_addr = listener.local_addr()?;
    log::info!(
        "all-transports-tls-h2-client UI listening on http://{local_addr} (connected via Rust dxn-signalr-client to {http_url}/hubs/transport)"
    );

    axum::serve(listener, router)
        .with_graceful_shutdown(async {
            let _ = tokio::signal::ctrl_c().await;
            log::info!("shutdown signal received, disconnecting transport clients...");
        })
        .await?;

    monitor_task.abort();
    app_state.disconnect_session().await;
    monitor.stop().await;
    Ok(())
}
