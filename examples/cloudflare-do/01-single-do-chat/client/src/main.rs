//! Interactive Rust `dxn-signalr-client` host for Example 01 (Single-Shard Cloudflare DO Chat).
//!
//! Runs end-to-end verification against the pure Cloudflare Durable Object SignalR backend
//! (`SIGNALR_URL`) with both JSON and MessagePack clients (`alice-json` and `bob-msgpack`), then
//! starts a local Axum web UI on `127.0.0.1:$CLIENT_PORT` so the browser interacts with the DO
//! entirely through real Rust `dxn-signalr-client` calls + Server-Sent Events (`/events`).
//! Pass `--once` to exit immediately after the startup verification checks.

use std::{
    collections::VecDeque,
    convert::Infallible,
    env,
    net::SocketAddr,
    path::PathBuf,
    sync::Arc,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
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
use bytes::Bytes;
use dxn_signalr_client::{CallbackHandler, SignalRClient};
use futures_util::{stream, SinkExt, Stream, StreamExt};
use http::{Method, Request};
use http_body_util::{BodyExt, Full};
use hyper_util::rt::TokioIo;
use serde::{Deserialize, Serialize};
use tokio::{
    net::{TcpListener, TcpStream},
    sync::{broadcast, mpsc, Mutex},
};
use tokio_websockets::{ClientBuilder, Message};
use url::Url;

const MAX_HISTORY: usize = 80;
const RECORD_SEP: char = '\x1e';

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ConnectionInfo {
    connection_id: String,
    shard: String,
    #[serde(default)]
    tags: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct DoStatus {
    shard: String,
    connection_id: String,
    tags: Vec<String>,
    live_websockets: usize,
    edge_json_ping_auto_response: String,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
struct ChatMessage {
    user: String,
    text: String,
    cid: Option<String>,
    kind: String,
    timestamp_ms: i64,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
struct LogEntry {
    message: String,
    level: String,
    timestamp_ms: i64,
}

#[derive(Debug, Clone, Serialize)]
#[serde(tag = "type", rename_all = "camelCase")]
enum UiEvent {
    State { snapshot: Box<StateSnapshot> },
    Message { message: ChatMessage },
    Log { entry: LogEntry },
    Ping { rtt_ms: f64, frame: String },
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
struct StateSnapshot {
    connected: bool,
    protocol: String,
    worker_url: String,
    connection_id: Option<String>,
    peer_connection_id: Option<String>,
    shard: String,
    tags: Vec<String>,
    live_websockets: Option<usize>,
    last_ping_rtt_ms: Option<f64>,
    who_am_i: Option<ConnectionInfo>,
    do_status: Option<DoStatus>,
    messages: Vec<ChatMessage>,
    logs: Vec<LogEntry>,
}

struct ActiveSession {
    client: SignalRClient,
    protocol: String,
    cleanups: Vec<Box<dyn FnOnce() + Send>>,
}

impl ActiveSession {
    fn shutdown(mut self) {
        for cleanup in self.cleanups.drain(..) {
            cleanup();
        }
        self.client.disconnect();
    }
}

struct SharedData {
    connected: bool,
    protocol: String,
    connection_id: Option<String>,
    peer_connection_id: Option<String>,
    shard: String,
    tags: Vec<String>,
    live_websockets: Option<usize>,
    last_ping_rtt_ms: Option<f64>,
    who_am_i: Option<ConnectionInfo>,
    do_status: Option<DoStatus>,
    messages: VecDeque<ChatMessage>,
    logs: VecDeque<LogEntry>,
}

#[derive(Clone)]
struct AppState {
    worker_url: Url,
    host: String,
    port: Option<i32>,
    secure: bool,
    web_root: PathBuf,
    active: Arc<Mutex<Option<ActiveSession>>>,
    data: Arc<Mutex<SharedData>>,
    events_tx: broadcast::Sender<UiEvent>,
}

impl AppState {
    async fn snapshot(&self) -> StateSnapshot {
        let d = self.data.lock().await;
        StateSnapshot {
            connected: d.connected,
            protocol: d.protocol.clone(),
            worker_url: self.worker_url.to_string(),
            connection_id: d.connection_id.clone(),
            peer_connection_id: d.peer_connection_id.clone(),
            shard: d.shard.clone(),
            tags: d.tags.clone(),
            live_websockets: d.live_websockets,
            last_ping_rtt_ms: d.last_ping_rtt_ms,
            who_am_i: d.who_am_i.clone(),
            do_status: d.do_status.clone(),
            messages: d.messages.iter().cloned().collect(),
            logs: d.logs.iter().cloned().collect(),
        }
    }

    async fn push_log(&self, message: impl Into<String>, level: &str) {
        let entry = LogEntry {
            message: message.into(),
            level: level.to_string(),
            timestamp_ms: now_ms(),
        };
        {
            let mut d = self.data.lock().await;
            if d.logs.len() >= MAX_HISTORY {
                d.logs.pop_front();
            }
            d.logs.push_back(entry.clone());
        }
        let _ = self.events_tx.send(UiEvent::Log { entry });
    }

    async fn push_message(&self, user: String, text: String, cid: Option<String>, kind: &str) {
        let message = ChatMessage {
            user,
            text,
            cid,
            kind: kind.to_string(),
            timestamp_ms: now_ms(),
        };
        {
            let mut d = self.data.lock().await;
            if d.messages.len() >= MAX_HISTORY {
                d.messages.pop_front();
            }
            d.messages.push_back(message.clone());
        }
        let _ = self.events_tx.send(UiEvent::Message { message });
    }

    async fn broadcast_state(&self) {
        let snapshot = self.snapshot().await;
        let _ = self.events_tx.send(UiEvent::State {
            snapshot: Box::new(snapshot),
        });
    }

    async fn connect_primary(&self, protocol: &str) -> Result<StateSnapshot, String> {
        let proto = if protocol.eq_ignore_ascii_case("msgpack") {
            "msgpack"
        } else {
            "json"
        };

        // Disconnect any existing primary client cleanly first.
        if let Some(old) = self.active.lock().await.take() {
            old.shutdown();
        }

        self.push_log(
            format!("Rust dxn-signalr-client negotiating /hubs/chat over WebSockets ({proto})..."),
            "",
        )
        .await;

        let use_msgpack = proto == "msgpack";
        let host = self.host.clone();
        let port = self.port;
        let secure = self.secure;

        let mut client = SignalRClient::new(&host, "hubs/chat", move |c| {
            if secure {
                c.secure();
            } else {
                c.unsecure();
            }
            if let Some(p) = port {
                c.with_port(p);
            }
            if use_msgpack {
                c.with_messagepack_protocol();
            }
        })
        .map_err(|e| e.to_string())?;

        let state_notice = self.clone();
        let on_notice = client.register_typed("SystemNotice", move |_ctx, (msg,): (String,)| {
            let st = state_notice.clone();
            tokio::spawn(async move {
                st.push_message(
                    "SignalRHubDO (OnConnected)".to_string(),
                    msg.clone(),
                    None,
                    "system",
                )
                .await;
                st.push_log(format!("SystemNotice: {msg}"), "ok").await;
            });
        });

        let state_msg = self.clone();
        let on_msg = client.register_typed(
            "ReceiveMessage",
            move |_ctx, (user, text, cid): (String, String, String)| {
                let st = state_msg.clone();
                tokio::spawn(async move {
                    let is_self = {
                        let d = st.data.lock().await;
                        d.connection_id.as_deref() == Some(cid.as_str())
                    };
                    let kind = if is_self { "self" } else { "normal" };
                    st.push_message(user, text, Some(cid), kind).await;
                });
            },
        );

        client.start().await.map_err(|e| e.to_string())?;

        let who: ConnectionInfo = client
            .invoke("WhoAmI".to_string())
            .await
            .map_err(|e| e.to_string())?;
        let status: DoStatus = client
            .invoke("DoStatus".to_string())
            .await
            .map_err(|e| e.to_string())?;

        {
            let mut d = self.data.lock().await;
            d.connected = true;
            d.protocol = proto.to_string();
            d.connection_id = Some(who.connection_id.clone());
            d.shard = status.shard.clone();
            d.tags = status.tags.clone();
            d.live_websockets = Some(status.live_websockets);
            d.who_am_i = Some(who);
            d.do_status = Some(status);
        }

        let session = ActiveSession {
            client,
            protocol: proto.to_string(),
            cleanups: vec![
                Box::new(move || on_notice.unregister()),
                Box::new(move || on_msg.unregister()),
            ],
        };
        *self.active.lock().await = Some(session);

        self.push_log(
            format!("Rust dxn-signalr-client connected to SignalRHubDO ({proto})"),
            "ok",
        )
        .await;
        self.broadcast_state().await;
        Ok(self.snapshot().await)
    }
}

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

fn parse_endpoint() -> (Url, String, Option<i32>, bool) {
    let raw = env::var("SIGNALR_URL")
        .expect("SIGNALR_URL must be provided by Aspire (never hardcode ports)");
    let parsed = Url::parse(&raw).expect("SIGNALR_URL must be a valid URL");
    let secure = parsed.scheme() == "https";
    let host = parsed
        .host_str()
        .expect("SIGNALR_URL must contain a host")
        .to_string();
    let port = parsed.port().map(i32::from);
    (parsed, host, port, secure)
}

async fn http_request(
    base: &Url,
    method: Method,
    path_and_query: &str,
    body: Bytes,
) -> Result<(u16, String), String> {
    let host = base.host_str().ok_or("missing host")?;
    let port = base.port_or_known_default().ok_or("missing port")?;
    let stream = TcpStream::connect((host, port))
        .await
        .map_err(|e| format!("TCP connect failed: {e}"))?;
    let io = TokioIo::new(stream);
    let (mut sender, conn) = hyper::client::conn::http1::handshake(io)
        .await
        .map_err(|e| format!("HTTP handshake failed: {e}"))?;
    tokio::spawn(async move {
        let _ = conn.await;
    });

    let req = Request::builder()
        .method(method)
        .uri(path_and_query)
        .header("host", format!("{host}:{port}"))
        .header("content-type", "application/json")
        .body(Full::new(body))
        .map_err(|e| e.to_string())?;

    let resp = sender
        .send_request(req)
        .await
        .map_err(|e| format!("HTTP request failed: {e}"))?;
    let status = resp.status().as_u16();
    let collected = resp
        .into_body()
        .collect()
        .await
        .map_err(|e| format!("HTTP body read failed: {e}"))?
        .to_bytes();
    Ok((status, String::from_utf8_lossy(&collected).into_owned()))
}

async fn probe_edge_json_ping(base: &Url) -> Result<f64, String> {
    let (status, body) = http_request(
        base,
        Method::POST,
        "/hubs/chat/negotiate?negotiateVersion=1",
        Bytes::new(),
    )
    .await?;
    if status != 200 {
        return Err(format!("negotiate HTTP {status}: {body}"));
    }
    let neg: serde_json::Value =
        serde_json::from_str(&body).map_err(|e| format!("invalid negotiate JSON: {e}"))?;
    let token = neg
        .get("connectionToken")
        .or_else(|| neg.get("connectionId"))
        .and_then(|v| v.as_str())
        .ok_or("negotiate response missing connectionToken")?;

    let ws_scheme = if base.scheme() == "https" {
        "wss"
    } else {
        "ws"
    };
    let host = base.host_str().ok_or("missing host")?;
    let port = base.port_or_known_default().ok_or("missing port")?;
    let encoded_token: String = url::form_urlencoded::byte_serialize(token.as_bytes()).collect();
    let ws_uri_str = format!("{ws_scheme}://{host}:{port}/hubs/chat?id={encoded_token}");
    let uri: http::Uri = ws_uri_str
        .parse()
        .map_err(|e| format!("invalid WebSocket URI: {e}"))?;

    let (mut ws, _) = ClientBuilder::from_uri(uri)
        .connect()
        .await
        .map_err(|e| format!("WebSocket connect failed: {e}"))?;

    let handshake = format!("{{\"protocol\":\"json\",\"version\":1}}{RECORD_SEP}");
    ws.send(Message::text(handshake))
        .await
        .map_err(|e| format!("handshake send failed: {e}"))?;

    // Wait for SignalR handshake response `{}\x1e`.
    tokio::time::timeout(Duration::from_secs(5), ws.next())
        .await
        .map_err(|_| "handshake response timeout".to_string())?
        .ok_or_else(|| "socket closed before handshake response".to_string())?
        .map_err(|e| format!("handshake read failed: {e}"))?;

    let ping_frame = format!("{{\"type\":6}}{RECORD_SEP}");
    let start = Instant::now();
    ws.send(Message::text(ping_frame))
        .await
        .map_err(|e| format!("ping send failed: {e}"))?;

    let deadline = Instant::now() + Duration::from_secs(5);
    while Instant::now() < deadline {
        let remaining = deadline.saturating_duration_since(Instant::now());
        match tokio::time::timeout(remaining, ws.next()).await {
            Ok(Some(Ok(msg))) => {
                if let Some(txt) = msg.as_text() {
                    if txt.contains("\"type\":6") {
                        let rtt_ms = start.elapsed().as_secs_f64() * 1000.0;
                        let _ = ws.close().await;
                        return Ok(rtt_ms);
                    }
                }
            }
            Ok(Some(Err(e))) => return Err(format!("WebSocket read error: {e}")),
            Ok(None) => return Err("WebSocket closed before ping response".to_string()),
            Err(_) => break,
        }
    }
    Err("Edge ping probe timed out".to_string())
}

async fn serve_asset(web_root: &std::path::Path, file: &str, content_type: &str) -> Response {
    match tokio::fs::read(web_root.join(file)).await {
        Ok(bytes) => ([(header::CONTENT_TYPE, content_type)], bytes).into_response(),
        Err(err) => (
            StatusCode::NOT_FOUND,
            format!("Missing asset '{file}': {err}"),
        )
            .into_response(),
    }
}

async fn get_index(State(st): State<AppState>) -> Response {
    serve_asset(&st.web_root, "index.html", "text/html; charset=utf-8").await
}

async fn get_css(State(st): State<AppState>) -> Response {
    serve_asset(&st.web_root, "style.css", "text/css; charset=utf-8").await
}

async fn get_js(State(st): State<AppState>) -> Response {
    serve_asset(
        &st.web_root,
        "app.js",
        "application/javascript; charset=utf-8",
    )
    .await
}

async fn get_state(State(st): State<AppState>) -> Json<StateSnapshot> {
    Json(st.snapshot().await)
}

async fn get_events(
    State(st): State<AppState>,
) -> Sse<impl Stream<Item = Result<Event, Infallible>>> {
    let rx = st.events_tx.subscribe();
    let stream = stream::unfold(rx, |mut rx| async move {
        loop {
            match rx.recv().await {
                Ok(ev) => {
                    let data = serde_json::to_string(&ev).unwrap_or_default();
                    return Some((Ok(Event::default().data(data)), rx));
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
struct ConnectReq {
    protocol: Option<String>,
}

async fn api_connect(
    State(st): State<AppState>,
    Json(req): Json<ConnectReq>,
) -> Result<Json<StateSnapshot>, (StatusCode, Json<serde_json::Value>)> {
    let proto = req.protocol.as_deref().unwrap_or("json");
    st.connect_primary(proto).await.map(Json).map_err(|err| {
        (
            StatusCode::BAD_GATEWAY,
            Json(serde_json::json!({ "error": err })),
        )
    })
}

async fn api_disconnect(State(st): State<AppState>) -> Json<StateSnapshot> {
    if let Some(old) = st.active.lock().await.take() {
        old.shutdown();
    }
    {
        let mut d = st.data.lock().await;
        d.connected = false;
        d.connection_id = None;
        d.tags.clear();
    }
    st.push_log("Rust dxn-signalr-client disconnected cleanly.", "warn")
        .await;
    st.broadcast_state().await;
    Json(st.snapshot().await)
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct SendReq {
    user: String,
    text: String,
}

async fn api_send(
    State(st): State<AppState>,
    Json(req): Json<SendReq>,
) -> Result<Json<serde_json::Value>, (StatusCode, Json<serde_json::Value>)> {
    let mut guard = st.active.lock().await;
    let Some(session) = guard.as_mut() else {
        return Err((
            StatusCode::CONFLICT,
            Json(serde_json::json!({ "error": "Client is not connected" })),
        ));
    };
    let user = if req.user.trim().is_empty() {
        "rust-ui-user".to_string()
    } else {
        req.user.trim().to_string()
    };
    let text = req.text.trim().to_string();
    if text.is_empty() {
        return Err((
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({ "error": "Message text cannot be empty" })),
        ));
    }
    session
        .client
        .send_with_args("SendMessage".to_string(), |a| {
            a.argument(&user).argument(&text);
        })
        .await
        .map_err(|e| {
            (
                StatusCode::BAD_GATEWAY,
                Json(serde_json::json!({ "error": e.to_string() })),
            )
        })?;
    Ok(Json(
        serde_json::json!({ "ok": true, "user": user, "text": text }),
    ))
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct EchoReq {
    text: String,
}

async fn api_echo(
    State(st): State<AppState>,
    Json(req): Json<EchoReq>,
) -> Result<Json<serde_json::Value>, (StatusCode, Json<serde_json::Value>)> {
    let mut guard = st.active.lock().await;
    let Some(session) = guard.as_mut() else {
        return Err((
            StatusCode::CONFLICT,
            Json(serde_json::json!({ "error": "Client is not connected" })),
        ));
    };
    let proto = session.protocol.clone();
    let t0 = Instant::now();
    let echoed: String = session
        .client
        .invoke_with_args("Echo".to_string(), |a| {
            a.argument(&req.text);
        })
        .await
        .map_err(|e| {
            (
                StatusCode::BAD_GATEWAY,
                Json(serde_json::json!({ "error": e.to_string() })),
            )
        })?;
    let latency_ms = t0.elapsed().as_secs_f64() * 1000.0;
    drop(guard);
    st.push_log(
        format!("Rust dxn-signalr-client Echo({proto}) returned in {latency_ms:.1} ms"),
        "ok",
    )
    .await;
    Ok(Json(serde_json::json!({
        "echoed": echoed,
        "latencyMs": latency_ms,
        "protocol": proto
    })))
}

async fn api_inspect(
    State(st): State<AppState>,
) -> Result<Json<serde_json::Value>, (StatusCode, Json<serde_json::Value>)> {
    let (who, status) = {
        let mut guard = st.active.lock().await;
        let Some(session) = guard.as_mut() else {
            return Err((
                StatusCode::CONFLICT,
                Json(serde_json::json!({ "error": "Client is not connected" })),
            ));
        };
        let who: ConnectionInfo =
            session
                .client
                .invoke("WhoAmI".to_string())
                .await
                .map_err(|e| {
                    (
                        StatusCode::BAD_GATEWAY,
                        Json(serde_json::json!({ "error": e.to_string() })),
                    )
                })?;
        let status: DoStatus = session
            .client
            .invoke("DoStatus".to_string())
            .await
            .map_err(|e| {
                (
                    StatusCode::BAD_GATEWAY,
                    Json(serde_json::json!({ "error": e.to_string() })),
                )
            })?;
        (who, status)
    };

    {
        let mut d = st.data.lock().await;
        d.connection_id = Some(who.connection_id.clone());
        d.shard = status.shard.clone();
        d.tags = status.tags.clone();
        d.live_websockets = Some(status.live_websockets);
        d.who_am_i = Some(who.clone());
        d.do_status = Some(status.clone());
    }

    st.push_log(
        format!(
            "Refreshed WhoAmI & DoStatus via Rust client (liveWebSockets={})",
            status.live_websockets
        ),
        "ok",
    )
    .await;
    st.broadcast_state().await;

    Ok(Json(serde_json::json!({
        "whoAmI": who,
        "doStatus": status
    })))
}

async fn api_ping(
    State(st): State<AppState>,
) -> Result<Json<serde_json::Value>, (StatusCode, Json<serde_json::Value>)> {
    let rtt_ms = probe_edge_json_ping(&st.worker_url).await.map_err(|err| {
        (
            StatusCode::BAD_GATEWAY,
            Json(serde_json::json!({ "error": err })),
        )
    })?;
    {
        let mut d = st.data.lock().await;
        d.last_ping_rtt_ms = Some(rtt_ms);
    }
    let frame = "{\"type\":6}\\x1e".to_string();
    let _ = st.events_tx.send(UiEvent::Ping {
        rtt_ms,
        frame: frame.clone(),
    });
    st.push_log(
        format!("Edge JSON ping probe ponged in {rtt_ms:.1} ms (zero-wake WebSocketRequestResponsePair)"),
        "ok",
    )
    .await;
    st.broadcast_state().await;
    Ok(Json(serde_json::json!({
        "rttMs": rtt_ms,
        "frame": frame
    })))
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let run_once = env::args().any(|arg| arg == "--once");
    let (worker_url, host, port, secure) = parse_endpoint();
    println!("[01-single-do-chat] Connecting to Cloudflare DO backend {worker_url}");

    // 1. Startup end-to-end verification (JSON + MessagePack clients against SignalRHubDO).
    let mut json_client = SignalRClient::new(&host, "hubs/chat", |c| {
        if secure {
            c.secure();
        } else {
            c.unsecure();
        }
        if let Some(p) = port {
            c.with_port(p);
        }
    })?;

    let (notice_tx, mut notice_rx) = mpsc::unbounded_channel::<String>();
    let on_notice = json_client.register_typed("SystemNotice", move |_ctx, (msg,): (String,)| {
        let _ = notice_tx.send(msg);
    });

    let (json_msg_tx, mut json_msg_rx) = mpsc::unbounded_channel::<(String, String, String)>();
    let on_json_msg = json_client.register_typed(
        "ReceiveMessage",
        move |_ctx, (user, text, cid): (String, String, String)| {
            let _ = json_msg_tx.send((user, text, cid));
        },
    );

    json_client.start().await?;
    let notice = tokio::time::timeout(Duration::from_secs(5), notice_rx.recv())
        .await?
        .ok_or("missing SystemNotice from OnConnected")?;
    println!("[JSON client] SystemNotice: {notice}");

    let mut mp_client = SignalRClient::new(&host, "hubs/chat", |c| {
        if secure {
            c.secure();
        } else {
            c.unsecure();
        }
        if let Some(p) = port {
            c.with_port(p);
        }
        c.with_messagepack_protocol();
    })?;

    let (mp_msg_tx, mut mp_msg_rx) = mpsc::unbounded_channel::<(String, String, String)>();
    let on_mp_msg = mp_client.register_typed(
        "ReceiveMessage",
        move |_ctx, (user, text, cid): (String, String, String)| {
            let _ = mp_msg_tx.send((user, text, cid));
        },
    );

    mp_client.start().await?;

    let json_info: ConnectionInfo = json_client.invoke("WhoAmI".to_string()).await?;
    let mp_info: ConnectionInfo = mp_client.invoke("WhoAmI".to_string()).await?;
    println!(
        "[JSON client] WhoAmI -> cid={}, shard={}, tags={:?}",
        json_info.connection_id, json_info.shard, json_info.tags
    );
    println!(
        "[MsgPack client] WhoAmI -> cid={}, shard={}, tags={:?}",
        mp_info.connection_id, mp_info.shard, mp_info.tags
    );

    let echoed: String = mp_client
        .invoke_with_args("Echo".to_string(), |a| {
            a.argument("hello-cloudflare-do");
        })
        .await?;
    assert_eq!(echoed, "hello-cloudflare-do");
    println!("[MsgPack client] Echo -> {echoed}");

    json_client
        .send_with_args("SendMessage".to_string(), |a| {
            a.argument("alice-json")
                .argument("Hello from JSON over WebSocket hibernation!");
        })
        .await?;

    let (u1, t1, _) = tokio::time::timeout(Duration::from_secs(5), json_msg_rx.recv())
        .await?
        .ok_or("JSON client did not receive broadcast")?;
    let (u2, t2, _) = tokio::time::timeout(Duration::from_secs(5), mp_msg_rx.recv())
        .await?
        .ok_or("MessagePack client did not receive broadcast")?;
    println!("[JSON client] Received broadcast: {u1}: {t1}");
    println!("[MsgPack client] Received broadcast: {u2}: {t2}");

    mp_client
        .send_with_args("SendMessage".to_string(), |a| {
            a.argument("bob-msgpack")
                .argument("Hello back from MessagePack!");
        })
        .await?;

    let (u3, t3, _) = tokio::time::timeout(Duration::from_secs(5), json_msg_rx.recv())
        .await?
        .ok_or("JSON client did not receive MessagePack broadcast")?;
    println!("[JSON client] Received MessagePack broadcast: {u3}: {t3}");

    // Cleanly close temporary verification JSON client; we will establish the managed primary
    // session below while keeping `bob-msgpack` connected as the live Rust MessagePack peer!
    on_notice.unregister();
    on_json_msg.unregister();
    json_client.disconnect();

    if run_once {
        on_mp_msg.unregister();
        mp_client.disconnect();
        println!("[01-single-do-chat] Verification passed (--once mode exiting).");
        return Ok(());
    }

    let web_root = env::var("WEB_ROOT")
        .map(PathBuf::from)
        .unwrap_or_else(|_| PathBuf::from("web"));
    let (events_tx, _) = broadcast::channel::<UiEvent>(128);

    let state = AppState {
        worker_url,
        host,
        port,
        secure,
        web_root,
        active: Arc::new(Mutex::new(None)),
        data: Arc::new(Mutex::new(SharedData {
            connected: false,
            protocol: "json".to_string(),
            connection_id: None,
            peer_connection_id: Some(mp_info.connection_id.clone()),
            shard: "chat-lobby".to_string(),
            tags: Vec::new(),
            live_websockets: None,
            last_ping_rtt_ms: None,
            who_am_i: None,
            do_status: None,
            messages: VecDeque::new(),
            logs: VecDeque::new(),
        })),
        events_tx,
    };

    state
        .push_log(
            format!(
                "Startup check passed: JSON + MessagePack cross-protocol fan-out verified (peer bob-msgpack cid={})",
                mp_info.connection_id
            ),
            "ok",
        )
        .await;
    state.connect_primary("json").await?;

    // Background companion Rust MessagePack peer (`bob-msgpack`) auto-replying to user messages.
    let peer_cid = mp_info.connection_id.clone();
    let peer_task = tokio::spawn(async move {
        let mut mp = mp_client;
        while let Some((user, text, cid)) = mp_msg_rx.recv().await {
            if user != "bob-msgpack" && cid != peer_cid {
                let reply =
                    format!("Echoing '{text}' back from Rust MessagePack peer (cid={peer_cid})");
                let _ = mp
                    .send_with_args("SendMessage".to_string(), |a| {
                        a.argument("bob-msgpack").argument(&reply);
                    })
                    .await;
            }
        }
        on_mp_msg.unregister();
        mp.disconnect();
    });

    let app = Router::new()
        .route("/health", get(|| async { "ok" }))
        .route("/", get(get_index))
        .route("/style.css", get(get_css))
        .route("/app.js", get(get_js))
        .route("/api/state", get(get_state))
        .route("/events", get(get_events))
        .route("/api/connect", post(api_connect))
        .route("/api/disconnect", post(api_disconnect))
        .route("/api/send", post(api_send))
        .route("/api/echo", post(api_echo))
        .route("/api/inspect", post(api_inspect))
        .route("/api/ping", post(api_ping))
        .with_state(state.clone());

    let bind_port: u16 = env::var("CLIENT_PORT")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(0);
    let listener = TcpListener::bind(SocketAddr::from(([127, 0, 0, 1], bind_port))).await?;
    let local_addr = listener.local_addr()?;
    println!(
        "[01-single-do-chat] Rust dxn-signalr-client interactive UI listening on http://{local_addr}"
    );

    axum::serve(listener, app)
        .with_graceful_shutdown(async {
            let _ = tokio::signal::ctrl_c().await;
            println!("[01-single-do-chat] Shutting down client UI...");
        })
        .await?;

    if let Some(active) = state.active.lock().await.take() {
        active.shutdown();
    }
    peer_task.abort();
    println!("[01-single-do-chat] Stopped cleanly.");
    Ok(())
}
