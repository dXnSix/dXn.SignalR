use std::{
    collections::VecDeque,
    convert::Infallible,
    net::SocketAddr,
    path::{Path, PathBuf},
    sync::Arc,
    time::{Duration, Instant},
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
use dxn_signalr_client::{CallbackHandler, SignalRClient};
use futures_util::stream::{self, Stream};
use serde::{Deserialize, Serialize};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    sync::{broadcast, mpsc, Mutex},
};

const MAX_RECENT_EVENTS: usize = 100;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct OrderEvent {
    order_id: String,
    customer: String,
    topic: String,
    total_cents: i64,
    status: String,
    source: String,
    emitted_at: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct OrderFollowUp {
    order_id: String,
    customer: String,
    topic: String,
    status: String,
    source: String,
    emitted_at: String,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct CreateOrderBody {
    order_id: String,
    customer: String,
    topic: String,
    total_cents: i64,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct UpdateOrderBody {
    order_id: String,
    status: String,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct CreateOrderResponse {
    order_id: String,
    dispatch_status: u16,
    follow_up_schedule_id: String,
    follow_up_epoch: i64,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct WorkflowMetrics {
    orders_created: i64,
    dispatches_sent: i64,
    follow_ups_fired: i64,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct OrdersSnapshot {
    actor_name: String,
    metrics: WorkflowMetrics,
    dispatch_audit_count: i64,
}

#[derive(Debug, Clone)]
struct ParsedEndpoint {
    secure: bool,
    host: String,
    port: u16,
}

#[derive(Debug, Clone, Serialize)]
#[serde(tag = "event", content = "data", rename_all = "snake_case")]
enum UiEvent {
    OrderEvent {
        protocol: String,
        payload: OrderEvent,
    },
    OrderFollowUp {
        protocol: String,
        payload: OrderFollowUp,
    },
    Status {
        connected: bool,
        protocol: String,
        topic: String,
        label: String,
    },
}

struct DualClients {
    json: SignalRClient,
    msgpack: SignalRClient,
    unregister_fns: Vec<Box<dyn FnOnce() + Send>>,
}

impl DualClients {
    fn shutdown(&mut self) {
        for unregister in self.unregister_fns.drain(..) {
            unregister();
        }
        self.json.disconnect();
        self.msgpack.disconnect();
    }
}

struct SessionState {
    connected_json: bool,
    connected_msgpack: bool,
    active_protocol: String,
    active_topic: String,
    json_received_count: u64,
    msgpack_received_count: u64,
    recent_events: VecDeque<UiEvent>,
}

struct AppState {
    rust_ep: ParsedEndpoint,
    actor_ep: ParsedEndpoint,
    rust_signalr_url: String,
    actor_url: String,
    web_root: PathBuf,
    clients: Mutex<DualClients>,
    session: Mutex<SessionState>,
    events_tx: broadcast::Sender<UiEvent>,
}

#[derive(Debug, Deserialize)]
struct ProtocolPayload {
    protocol: String,
}

#[derive(Debug, Deserialize)]
struct TopicPayload {
    topic: String,
}

#[derive(Debug, Deserialize)]
struct PingPayload {
    protocol: Option<String>,
}

fn parse_endpoint(var_name: &str, raw: &str) -> Result<ParsedEndpoint, String> {
    let trimmed = raw.trim().trim_end_matches('/');
    let (secure, remainder) = if let Some(rest) = trimmed.strip_prefix("https://") {
        (true, rest)
    } else if let Some(rest) = trimmed.strip_prefix("http://") {
        (false, rest)
    } else {
        return Err(format!(
            "{var_name} must start with http:// or https://, got '{raw}'"
        ));
    };

    let authority = remainder.split('/').next().unwrap_or(remainder);
    let (host, port) = match authority.rsplit_once(':') {
        Some((h, p)) => {
            let parsed_port: u16 = p
                .parse()
                .map_err(|_| format!("invalid port '{p}' in {var_name} '{raw}'"))?;
            (h.to_string(), parsed_port)
        }
        None => (authority.to_string(), if secure { 443 } else { 80 }),
    };

    Ok(ParsedEndpoint { secure, host, port })
}

fn decode_chunked_bytes(raw: &[u8]) -> Vec<u8> {
    let mut out = Vec::new();
    let mut rest = raw;
    while let Some(pos) = rest.windows(2).position(|w| w == b"\r\n") {
        let size_line = String::from_utf8_lossy(&rest[..pos]);
        let hex = size_line.split(';').next().unwrap_or(&size_line).trim();
        let Ok(size) = usize::from_str_radix(hex, 16) else {
            break;
        };
        let after_size = &rest[pos + 2..];
        if size == 0 || after_size.len() < size {
            break;
        }
        out.extend_from_slice(&after_size[..size]);
        rest = after_size[size..]
            .strip_prefix(b"\r\n")
            .unwrap_or(&after_size[size..]);
    }
    out
}

async fn http_request(
    endpoint: &ParsedEndpoint,
    method: &str,
    path: &str,
    json_body: Option<&str>,
) -> Result<(u16, String), String> {
    let mut stream = TcpStream::connect((endpoint.host.as_str(), endpoint.port))
        .await
        .map_err(|e| {
            format!(
                "failed to connect to {}:{}: {e}",
                endpoint.host, endpoint.port
            )
        })?;
    let body_bytes = json_body.unwrap_or("").as_bytes();
    let request = if json_body.is_some() {
        format!(
            "{method} {path} HTTP/1.1\r\nHost: {}:{}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
            endpoint.host,
            endpoint.port,
            body_bytes.len()
        )
    } else {
        format!(
            "{method} {path} HTTP/1.1\r\nHost: {}:{}\r\nConnection: close\r\n\r\n",
            endpoint.host, endpoint.port
        )
    };

    stream
        .write_all(request.as_bytes())
        .await
        .map_err(|e| format!("failed to write HTTP request: {e}"))?;
    if !body_bytes.is_empty() {
        stream
            .write_all(body_bytes)
            .await
            .map_err(|e| format!("failed to write HTTP body: {e}"))?;
    }
    stream
        .flush()
        .await
        .map_err(|e| format!("failed to flush HTTP request: {e}"))?;

    let mut raw_response = Vec::new();
    stream
        .read_to_end(&mut raw_response)
        .await
        .map_err(|e| format!("failed to read HTTP response: {e}"))?;

    let split_pos = raw_response
        .windows(4)
        .position(|w| w == b"\r\n\r\n")
        .ok_or_else(|| "malformed HTTP response from local Worker".to_string())?;
    let header_part = String::from_utf8_lossy(&raw_response[..split_pos]);
    let body_bytes = &raw_response[split_pos + 4..];

    let status_code: u16 = header_part
        .lines()
        .next()
        .and_then(|line| line.split_whitespace().nth(1))
        .and_then(|code| code.parse().ok())
        .ok_or_else(|| "missing HTTP status code".to_string())?;

    let is_chunked = header_part
        .to_ascii_lowercase()
        .contains("transfer-encoding: chunked");
    let decoded = if is_chunked {
        decode_chunked_bytes(body_bytes)
    } else {
        body_bytes.to_vec()
    };

    Ok((status_code, String::from_utf8_lossy(&decoded).into_owned()))
}

fn build_signalr_client(
    endpoint: &ParsedEndpoint,
    use_messagepack: bool,
) -> Result<SignalRClient, dxn_signalr_client::Error> {
    let secure = endpoint.secure;
    let port = i32::from(endpoint.port);
    SignalRClient::new(&endpoint.host, "hubs/events", |c| {
        if !secure {
            c.unsecure();
        }
        c.with_port(port);
        if use_messagepack {
            c.with_messagepack_protocol();
        }
    })
}

async fn record_event(state: &AppState, event: UiEvent) {
    {
        let mut session = state.session.lock().await;
        match &event {
            UiEvent::OrderEvent { protocol, .. } | UiEvent::OrderFollowUp { protocol, .. } => {
                if protocol == "json" {
                    session.json_received_count += 1;
                } else if protocol == "messagepack" {
                    session.msgpack_received_count += 1;
                }
            }
            UiEvent::Status { .. } => {}
        }
        if session.recent_events.len() >= MAX_RECENT_EVENTS {
            session.recent_events.pop_front();
        }
        session.recent_events.push_back(event.clone());
    }
    let _ = state.events_tx.send(event);
}

async fn fetch_orders_json(actor_ep: &ParsedEndpoint) -> serde_json::Value {
    match http_request(actor_ep, "GET", "/orders", None).await {
        Ok((200, body)) => serde_json::from_str(&body)
            .unwrap_or_else(|_| serde_json::json!({ "error": "invalid /orders JSON" })),
        Ok((status, body)) => serde_json::json!({ "error": format!("HTTP {status}: {body}") }),
        Err(err) => serde_json::json!({ "error": err }),
    }
}

async fn serve_static_file(
    web_root: &Path,
    file_name: &str,
    content_type: &'static str,
) -> Response {
    let path = web_root.join(file_name);
    match tokio::fs::read(&path).await {
        Ok(bytes) => ([(header::CONTENT_TYPE, content_type)], bytes).into_response(),
        Err(err) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Failed to read '{}': {err}", path.display()),
        )
            .into_response(),
    }
}

async fn health_handler() -> &'static str {
    "ok"
}

async fn index_handler(State(state): State<Arc<AppState>>) -> Response {
    serve_static_file(&state.web_root, "index.html", "text/html; charset=utf-8").await
}

async fn style_handler(State(state): State<Arc<AppState>>) -> Response {
    serve_static_file(&state.web_root, "style.css", "text/css; charset=utf-8").await
}

async fn script_handler(State(state): State<Arc<AppState>>) -> Response {
    serve_static_file(
        &state.web_root,
        "app.js",
        "application/javascript; charset=utf-8",
    )
    .await
}

async fn state_handler(State(state): State<Arc<AppState>>) -> Json<serde_json::Value> {
    let orders_snapshot = fetch_orders_json(&state.actor_ep).await;
    let session = state.session.lock().await;
    Json(serde_json::json!({
        "connectedJson": session.connected_json,
        "connectedMessagePack": session.connected_msgpack,
        "activeProtocol": session.active_protocol,
        "activeTopic": session.active_topic,
        "jsonReceivedCount": session.json_received_count,
        "msgpackReceivedCount": session.msgpack_received_count,
        "rustSignalrUrl": state.rust_signalr_url,
        "actorUrl": state.actor_url,
        "ordersSnapshot": orders_snapshot,
        "recentEvents": session.recent_events.iter().cloned().collect::<Vec<_>>(),
    }))
}

async fn get_orders_handler(State(state): State<Arc<AppState>>) -> Response {
    match http_request(&state.actor_ep, "GET", "/orders", None).await {
        Ok((status, body)) => {
            let code = StatusCode::from_u16(status).unwrap_or(StatusCode::BAD_GATEWAY);
            match serde_json::from_str::<serde_json::Value>(&body) {
                Ok(val) => (code, Json(val)).into_response(),
                Err(_) => (code, body).into_response(),
            }
        }
        Err(err) => (
            StatusCode::BAD_GATEWAY,
            Json(serde_json::json!({ "error": err })),
        )
            .into_response(),
    }
}

async fn create_order_handler(
    State(state): State<Arc<AppState>>,
    Json(payload): Json<CreateOrderBody>,
) -> Response {
    let body_str = match serde_json::to_string(&payload) {
        Ok(s) => s,
        Err(err) => {
            return (
                StatusCode::BAD_REQUEST,
                Json(serde_json::json!({ "error": err.to_string() })),
            )
                .into_response();
        }
    };

    match http_request(&state.actor_ep, "POST", "/orders", Some(&body_str)).await {
        Ok((status, body)) => {
            let code = StatusCode::from_u16(status).unwrap_or(StatusCode::BAD_GATEWAY);
            match serde_json::from_str::<serde_json::Value>(&body) {
                Ok(val) => (code, Json(val)).into_response(),
                Err(_) => (code, body).into_response(),
            }
        }
        Err(err) => (
            StatusCode::BAD_GATEWAY,
            Json(serde_json::json!({ "error": err })),
        )
            .into_response(),
    }
}

async fn update_order_handler(
    State(state): State<Arc<AppState>>,
    Json(payload): Json<UpdateOrderBody>,
) -> Response {
    let body_str = match serde_json::to_string(&payload) {
        Ok(s) => s,
        Err(err) => {
            return (
                StatusCode::BAD_REQUEST,
                Json(serde_json::json!({ "error": err.to_string() })),
            )
                .into_response();
        }
    };

    match http_request(&state.actor_ep, "POST", "/orders/update", Some(&body_str)).await {
        Ok((status, body)) => {
            let code = StatusCode::from_u16(status).unwrap_or(StatusCode::BAD_GATEWAY);
            match serde_json::from_str::<serde_json::Value>(&body) {
                Ok(val) => (code, Json(val)).into_response(),
                Err(_) => (code, body).into_response(),
            }
        }
        Err(err) => (
            StatusCode::BAD_GATEWAY,
            Json(serde_json::json!({ "error": err })),
        )
            .into_response(),
    }
}

async fn join_topic_handler(
    State(state): State<Arc<AppState>>,
    Json(payload): Json<TopicPayload>,
) -> Response {
    let topic = if payload.topic.trim().is_empty() {
        "orders-eu".to_string()
    } else {
        payload.topic.trim().to_string()
    };

    let (json_res, mp_res) = {
        let mut clients = state.clients.lock().await;
        let jr: Result<String, _> = clients
            .json
            .invoke_with_args("JoinTopic".to_string(), |args| {
                args.argument(&topic);
            })
            .await;
        let mr: Result<String, _> = clients
            .msgpack
            .invoke_with_args("JoinTopic".to_string(), |args| {
                args.argument(&topic);
            })
            .await;
        (jr, mr)
    };

    match (json_res, mp_res) {
        (Ok(j_topic), Ok(m_topic)) => {
            let active_protocol = {
                let mut session = state.session.lock().await;
                session.active_topic = topic.clone();
                session.active_protocol.clone()
            };
            Json(serde_json::json!({
                "topic": topic,
                "jsonJoined": j_topic,
                "messagepackJoined": m_topic,
                "activeProtocol": active_protocol,
            }))
            .into_response()
        }
        (Err(err), _) => (
            StatusCode::BAD_GATEWAY,
            Json(serde_json::json!({ "error": format!("JSON JoinTopic failed: {err}") })),
        )
            .into_response(),
        (_, Err(err)) => (
            StatusCode::BAD_GATEWAY,
            Json(serde_json::json!({ "error": format!("MessagePack JoinTopic failed: {err}") })),
        )
            .into_response(),
    }
}

async fn protocol_handler(
    State(state): State<Arc<AppState>>,
    Json(payload): Json<ProtocolPayload>,
) -> Response {
    let normalized = match payload.protocol.to_ascii_lowercase().as_str() {
        "json" => "json".to_string(),
        "messagepack" | "msgpack" => "messagepack".to_string(),
        "both" => "both".to_string(),
        other => {
            return (
                StatusCode::BAD_REQUEST,
                Json(serde_json::json!({
                    "error": format!("Unsupported protocol '{other}'; expected 'json', 'messagepack', or 'both'")
                })),
            )
                .into_response();
        }
    };

    let topic = {
        let mut session = state.session.lock().await;
        session.active_protocol = normalized.clone();
        session.active_topic.clone()
    };

    let label = match normalized.as_str() {
        "json" => "Connected (Rust JSON + MsgPack · Viewing JSON)".to_string(),
        "messagepack" => "Connected (Rust JSON + MsgPack · Viewing MessagePack)".to_string(),
        _ => "Connected (Rust Dual JSON + MessagePack)".to_string(),
    };

    let _ = state.events_tx.send(UiEvent::Status {
        connected: true,
        protocol: normalized.clone(),
        topic: topic.clone(),
        label,
    });

    Json(serde_json::json!({
        "activeProtocol": normalized,
        "activeTopic": topic,
    }))
    .into_response()
}

async fn ping_handler(
    State(state): State<Arc<AppState>>,
    Json(payload): Json<PingPayload>,
) -> Response {
    let selected = payload.protocol.unwrap_or_else(|| "both".to_string());
    let mode = selected.to_ascii_lowercase();
    let started = Instant::now();

    let mut clients = state.clients.lock().await;
    match mode.as_str() {
        "json" => match clients.json.invoke::<String>("PingHub".to_string()).await {
            Ok(reply) => Json(serde_json::json!({
                "protocol": "json",
                "reply": reply,
                "elapsedMs": started.elapsed().as_secs_f64() * 1000.0,
            }))
            .into_response(),
            Err(err) => (
                StatusCode::BAD_GATEWAY,
                Json(serde_json::json!({ "error": format!("JSON PingHub failed: {err}") })),
            )
                .into_response(),
        },
        "messagepack" | "msgpack" => {
            match clients.msgpack.invoke::<String>("PingHub".to_string()).await {
                Ok(reply) => Json(serde_json::json!({
                    "protocol": "messagepack",
                    "reply": reply,
                    "elapsedMs": started.elapsed().as_secs_f64() * 1000.0,
                }))
                .into_response(),
                Err(err) => (
                    StatusCode::BAD_GATEWAY,
                    Json(serde_json::json!({ "error": format!("MessagePack PingHub failed: {err}") })),
                )
                    .into_response(),
            }
        }
        _ => {
            let j_res = clients.json.invoke::<String>("PingHub".to_string()).await;
            let m_res = clients
                .msgpack
                .invoke::<String>("PingHub".to_string())
                .await;
            match (j_res, m_res) {
                (Ok(jr), Ok(mr)) => Json(serde_json::json!({
                    "protocol": "both",
                    "reply": format!("JSON={jr} | MessagePack={mr}"),
                    "jsonReply": jr,
                    "messagepackReply": mr,
                    "elapsedMs": started.elapsed().as_secs_f64() * 1000.0,
                }))
                .into_response(),
                (Err(err), _) | (_, Err(err)) => (
                    StatusCode::BAD_GATEWAY,
                    Json(serde_json::json!({ "error": format!("PingHub failed: {err}") })),
                )
                    .into_response(),
            }
        }
    }
}

async fn probe_dispatch_handler(State(state): State<Arc<AppState>>) -> Response {
    match http_request(
        &state.rust_ep,
        "POST",
        "/__dispatch",
        Some(r#"{"cmd":"send_all","method":"Blocked","args":[]}"#),
    )
    .await
    {
        Ok((status, body)) => Json(serde_json::json!({
            "target": format!("{}/__dispatch", state.rust_signalr_url),
            "status": status,
            "blocked": status == 403,
            "body": body,
        }))
        .into_response(),
        Err(err) => (
            StatusCode::BAD_GATEWAY,
            Json(serde_json::json!({ "error": err })),
        )
            .into_response(),
    }
}

async fn events_handler(
    State(state): State<Arc<AppState>>,
) -> Sse<impl Stream<Item = Result<Event, Infallible>>> {
    let rx = state.events_tx.subscribe();
    let stream = stream::unfold(rx, |mut rx| async move {
        loop {
            match rx.recv().await {
                Ok(evt) => {
                    let event_name = match &evt {
                        UiEvent::OrderEvent { .. } => "order_event",
                        UiEvent::OrderFollowUp { .. } => "order_followup",
                        UiEvent::Status { .. } => "status",
                    };
                    let data = serde_json::to_string(&evt).unwrap_or_else(|_| "{}".to_string());
                    return Some((Ok(Event::default().event(event_name).data(data)), rx));
                }
                Err(broadcast::error::RecvError::Lagged(_)) => continue,
                Err(broadcast::error::RecvError::Closed) => return None,
            }
        }
    });

    Sse::new(stream).keep_alive(
        KeepAlive::new()
            .interval(Duration::from_secs(15))
            .text("keep-alive"),
    )
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let run_once = std::env::args().any(|arg| arg == "--once");
    let rust_signalr_url = std::env::var("RUST_SIGNALR_URL").map_err(|_| {
        "RUST_SIGNALR_URL environment variable is required (set automatically by Aspire AppHost)"
    })?;
    let actor_url = std::env::var("ACTOR_URL").map_err(|_| {
        "ACTOR_URL environment variable is required (set automatically by Aspire AppHost)"
    })?;

    let rust_ep = parse_endpoint("RUST_SIGNALR_URL", &rust_signalr_url)?;
    let actor_ep = parse_endpoint("ACTOR_URL", &actor_url)?;

    // 1. Verify public `/__dispatch` on the Rust SignalR DO Worker is strictly blocked (403).
    let (blocked_status, _) = http_request(
        &rust_ep,
        "POST",
        "/__dispatch",
        Some(r#"{"cmd":"send_all","method":"Forbidden","args":[]}"#),
    )
    .await?;
    if blocked_status != 403 {
        return Err(
            format!("expected 403 Forbidden on public /__dispatch, got {blocked_status}").into(),
        );
    }
    println!("[client] security guard verified -> public POST /__dispatch returned 403 Forbidden");

    // 2. Connect TWO `dxn-signalr-client` instances: one JSON and one MessagePack.
    println!(
        "[client] connecting JSON and MessagePack clients to {rust_signalr_url}/hubs/events ..."
    );
    let mut json_client = build_signalr_client(&rust_ep, false)?;
    let mut msgpack_client = build_signalr_client(&rust_ep, true)?;

    let (json_evt_tx, mut json_evt_rx) = mpsc::unbounded_channel::<OrderEvent>();
    let (mp_evt_tx, mut mp_evt_rx) = mpsc::unbounded_channel::<OrderEvent>();
    let (json_fu_tx, mut json_fu_rx) = mpsc::unbounded_channel::<OrderFollowUp>();
    let (mp_fu_tx, mut mp_fu_rx) = mpsc::unbounded_channel::<OrderFollowUp>();

    let json_evt_sub =
        json_client.register_typed("OrderEvent", move |_ctx, (evt,): (OrderEvent,)| {
            let _ = json_evt_tx.send(evt);
        });
    let mp_evt_sub =
        msgpack_client.register_typed("OrderEvent", move |_ctx, (evt,): (OrderEvent,)| {
            let _ = mp_evt_tx.send(evt);
        });
    let json_fu_sub =
        json_client.register_typed("OrderFollowUp", move |_ctx, (fu,): (OrderFollowUp,)| {
            let _ = json_fu_tx.send(fu);
        });
    let mp_fu_sub =
        msgpack_client.register_typed("OrderFollowUp", move |_ctx, (fu,): (OrderFollowUp,)| {
            let _ = mp_fu_tx.send(fu);
        });

    json_client.start().await?;
    msgpack_client.start().await?;

    let json_pong: String = json_client.invoke("PingHub".to_string()).await?;
    let mp_pong: String = msgpack_client.invoke("PingHub".to_string()).await?;
    assert_eq!(json_pong, "pong-from-rust-signalr-do");
    assert_eq!(mp_pong, "pong-from-rust-signalr-do");
    println!("[client] Rust SignalRHubDO PingHub verified on both JSON and MessagePack");

    let topic = "orders-eu";
    let _: String = json_client
        .invoke_with_args("JoinTopic".to_string(), |args| {
            args.argument(topic);
        })
        .await?;
    let _: String = msgpack_client
        .invoke_with_args("JoinTopic".to_string(), |args| {
            args.argument(topic);
        })
        .await?;
    println!("[client] both JSON and MessagePack subscribers joined topic '{topic}'");

    // 3. Submit an order to the `@cloudflare/actors` TypeScript Worker.
    let order_payload = serde_json::to_string(&CreateOrderBody {
        order_id: "ORD-1001".to_string(),
        customer: "Ada Lovelace".to_string(),
        topic: topic.to_string(),
        total_cents: 49_900,
    })?;
    let (create_status, create_body) =
        http_request(&actor_ep, "POST", "/orders", Some(&order_payload)).await?;
    if create_status != 201 {
        return Err(format!(
            "expected 201 Created from actor /orders, got {create_status}: {create_body}"
        )
        .into());
    }
    let created: CreateOrderResponse = serde_json::from_str(&create_body)?;
    assert_eq!(created.order_id, "ORD-1001");
    assert_eq!(created.dispatch_status, 200);
    println!(
        "[actor] created '{}' -> immediate bridge HTTP {}, follow-up alarm '{}' at epoch {}",
        created.order_id,
        created.dispatch_status,
        created.follow_up_schedule_id,
        created.follow_up_epoch
    );

    // 4. Verify BOTH JSON and MessagePack clients received the immediate `OrderEvent`.
    let json_evt = tokio::time::timeout(Duration::from_secs(5), json_evt_rx.recv())
        .await?
        .ok_or("JSON client did not receive OrderEvent")?;
    let mp_evt = tokio::time::timeout(Duration::from_secs(5), mp_evt_rx.recv())
        .await?
        .ok_or("MessagePack client did not receive OrderEvent")?;

    assert_eq!(json_evt.order_id, "ORD-1001");
    assert_eq!(mp_evt.order_id, "ORD-1001");
    assert_eq!(mp_evt.total_cents, 49_900);
    assert_eq!(mp_evt.customer, "Ada Lovelace");
    assert_eq!(mp_evt.topic, topic);
    assert_eq!(mp_evt.status, "accepted");
    println!(
        "[client] immediate OrderEvent received on JSON ({}) and MessagePack ({}) from '{}'",
        json_evt.emitted_at, mp_evt.emitted_at, mp_evt.source
    );

    // 5. Wait for the `@cloudflare/actors` delayed alarm to push `OrderFollowUp` through Rust DO.
    let json_fu = tokio::time::timeout(Duration::from_secs(10), json_fu_rx.recv())
        .await?
        .ok_or("JSON client did not receive alarm-driven OrderFollowUp")?;
    let mp_fu = tokio::time::timeout(Duration::from_secs(10), mp_fu_rx.recv())
        .await?
        .ok_or("MessagePack client did not receive alarm-driven OrderFollowUp")?;

    assert_eq!(json_fu.order_id, "ORD-1001");
    assert_eq!(mp_fu.order_id, "ORD-1001");
    assert_eq!(json_fu.status, "fulfilled");
    assert_eq!(mp_fu.status, "fulfilled");
    assert_eq!(mp_fu.customer, "Ada Lovelace");
    assert_eq!(mp_fu.topic, topic);
    println!(
        "[client] alarm-driven OrderFollowUp received on JSON ({}) and MessagePack ({}) from '{}'",
        json_fu.emitted_at, mp_fu.emitted_at, mp_fu.source
    );

    // 6. Inspect SQLite + `@Persist` metrics from `OrderWorkflowActor`.
    let mut snapshot: Option<OrdersSnapshot> = None;
    for _ in 0..20 {
        let (list_status, list_body) = http_request(&actor_ep, "GET", "/orders", None).await?;
        if list_status != 200 {
            return Err(format!("expected 200 OK from GET /orders, got {list_status}").into());
        }
        let current: OrdersSnapshot = serde_json::from_str(&list_body)?;
        if current.metrics.orders_created >= 1
            && current.metrics.dispatches_sent >= 2
            && current.metrics.follow_ups_fired >= 1
            && current.dispatch_audit_count >= 2
        {
            snapshot = Some(current);
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let snapshot = snapshot.ok_or("OrderWorkflowActor did not record both dispatches in time")?;
    println!(
        "[actor] SQLite + @Persist verified -> actor='{}', ordersCreated={}, dispatchesSent={}, followUpsFired={}, auditRows={}",
        snapshot.actor_name,
        snapshot.metrics.orders_created,
        snapshot.metrics.dispatches_sent,
        snapshot.metrics.follow_ups_fired,
        snapshot.dispatch_audit_count
    );
    println!("[client] PASS: 04-actor-bridge-to-rust-signalr-do initial verification succeeded.");

    if run_once {
        json_evt_sub.unregister();
        mp_evt_sub.unregister();
        json_fu_sub.unregister();
        mp_fu_sub.unregister();
        json_client.disconnect();
        msgpack_client.disconnect();
        println!("[client] disconnected cleanly.");
        return Ok(());
    }

    let mut initial_events = VecDeque::with_capacity(MAX_RECENT_EVENTS);
    initial_events.push_back(UiEvent::OrderEvent {
        protocol: "json".to_string(),
        payload: json_evt,
    });
    initial_events.push_back(UiEvent::OrderEvent {
        protocol: "messagepack".to_string(),
        payload: mp_evt,
    });
    initial_events.push_back(UiEvent::OrderFollowUp {
        protocol: "json".to_string(),
        payload: json_fu,
    });
    initial_events.push_back(UiEvent::OrderFollowUp {
        protocol: "messagepack".to_string(),
        payload: mp_fu,
    });

    let web_root = std::env::var("WEB_ROOT")
        .map(PathBuf::from)
        .unwrap_or_else(|_| PathBuf::from("web"));
    let client_port: u16 = std::env::var("CLIENT_PORT")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(0);

    let (events_tx, _) = broadcast::channel::<UiEvent>(256);

    let state = Arc::new(AppState {
        rust_ep,
        actor_ep,
        rust_signalr_url: rust_signalr_url.clone(),
        actor_url: actor_url.clone(),
        web_root,
        clients: Mutex::new(DualClients {
            json: json_client,
            msgpack: msgpack_client,
            unregister_fns: vec![
                Box::new(move || json_evt_sub.unregister()),
                Box::new(move || mp_evt_sub.unregister()),
                Box::new(move || json_fu_sub.unregister()),
                Box::new(move || mp_fu_sub.unregister()),
            ],
        }),
        session: Mutex::new(SessionState {
            connected_json: true,
            connected_msgpack: true,
            active_protocol: "both".to_string(),
            active_topic: topic.to_string(),
            json_received_count: 2,
            msgpack_received_count: 2,
            recent_events: initial_events,
        }),
        events_tx,
    });

    let forward_state = Arc::clone(&state);
    let forward_task = tokio::spawn(async move {
        let mut heartbeat = tokio::time::interval(Duration::from_secs(60));
        heartbeat.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let _ = heartbeat.tick().await;

        loop {
            tokio::select! {
                Some(evt) = json_evt_rx.recv() => {
                    println!(
                        "[rust/JSON] OrderEvent orderId='{}' customer='{}' status='{}' totalCents={} source='{}' at {}",
                        evt.order_id, evt.customer, evt.status, evt.total_cents, evt.source, evt.emitted_at
                    );
                    record_event(&forward_state, UiEvent::OrderEvent {
                        protocol: "json".to_string(),
                        payload: evt,
                    }).await;
                }
                Some(evt) = mp_evt_rx.recv() => {
                    println!(
                        "[rust/MsgPack] OrderEvent orderId='{}' customer='{}' status='{}' totalCents={} source='{}' at {}",
                        evt.order_id, evt.customer, evt.status, evt.total_cents, evt.source, evt.emitted_at
                    );
                    record_event(&forward_state, UiEvent::OrderEvent {
                        protocol: "messagepack".to_string(),
                        payload: evt,
                    }).await;
                }
                Some(fu) = json_fu_rx.recv() => {
                    println!(
                        "[rust/JSON] OrderFollowUp orderId='{}' customer='{}' status='{}' source='{}' at {}",
                        fu.order_id, fu.customer, fu.status, fu.source, fu.emitted_at
                    );
                    record_event(&forward_state, UiEvent::OrderFollowUp {
                        protocol: "json".to_string(),
                        payload: fu,
                    }).await;
                }
                Some(fu) = mp_fu_rx.recv() => {
                    println!(
                        "[rust/MsgPack] OrderFollowUp orderId='{}' customer='{}' status='{}' source='{}' at {}",
                        fu.order_id, fu.customer, fu.status, fu.source, fu.emitted_at
                    );
                    record_event(&forward_state, UiEvent::OrderFollowUp {
                        protocol: "messagepack".to_string(),
                        payload: fu,
                    }).await;
                }
                _ = heartbeat.tick() => {
                    let mut clients = forward_state.clients.lock().await;
                    let j_ok = clients.json.invoke::<String>("PingHub".to_string()).await.is_ok();
                    let m_ok = clients.msgpack.invoke::<String>("PingHub".to_string()).await.is_ok();
                    println!(
                        "[client] dual-protocol heartbeat -> JSON PingHub={j_ok}, MessagePack PingHub={m_ok}"
                    );
                }
                else => break,
            }
        }
    });

    let app = Router::new()
        .route("/health", get(health_handler))
        .route("/", get(index_handler))
        .route("/style.css", get(style_handler))
        .route("/app.js", get(script_handler))
        .route("/api/state", get(state_handler))
        .route(
            "/api/orders",
            get(get_orders_handler).post(create_order_handler),
        )
        .route("/api/orders/update", post(update_order_handler))
        .route("/api/topic", post(join_topic_handler))
        .route("/api/protocol", post(protocol_handler))
        .route("/api/ping", post(ping_handler))
        .route("/api/probe-dispatch", post(probe_dispatch_handler))
        .route("/events", get(events_handler))
        .with_state(Arc::clone(&state));

    let addr = SocketAddr::from(([127, 0, 0, 1], client_port));
    let listener = TcpListener::bind(addr).await?;
    let bound_addr = listener.local_addr()?;
    println!(
        "[client] interactive Hybrid Order Console UI listening at http://{bound_addr} (actor: {actor_url}, rust-do: {rust_signalr_url}/hubs/events)"
    );

    axum::serve(listener, app)
        .with_graceful_shutdown(async {
            let _ = tokio::signal::ctrl_c().await;
            println!("[client] Ctrl+C received; disconnecting JSON and MessagePack subscribers...");
        })
        .await?;

    forward_task.abort();
    state.clients.lock().await.shutdown();
    println!("[client] disconnected cleanly.");
    Ok(())
}
