use std::{
    collections::VecDeque,
    convert::Infallible,
    net::SocketAddr,
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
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

const MAX_RECENT_EVENTS: usize = 60;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct SubscribeAck {
    channel: String,
    active_schedules: i64,
    alerts_fired: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ScheduleSummary {
    id: String,
    #[serde(rename = "type")]
    kind: String,
    callback: String,
    time: i64,
    cron: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct FiredAlertRecord {
    id: i64,
    schedule_id: String,
    channel: String,
    kind: String,
    message: String,
    fired_at: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct StatusHeartbeat {
    schedule_id: String,
    channel: String,
    cron: String,
    sequence: i64,
    active_sockets: i64,
    emitted_at: String,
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
    AlertFired(FiredAlertRecord),
    StatusHeartbeat(StatusHeartbeat),
    Status {
        connected: bool,
        channel: String,
        label: String,
    },
}

struct ManagedClient {
    client: SignalRClient,
    unregister_fns: Vec<Box<dyn FnOnce() + Send>>,
}

impl ManagedClient {
    fn shutdown(&mut self) {
        for unregister in self.unregister_fns.drain(..) {
            unregister();
        }
        self.client.disconnect();
    }
}

struct SessionState {
    connected: bool,
    active_channel: String,
    recent_heartbeats: VecDeque<StatusHeartbeat>,
}

struct AppState {
    endpoint: ParsedEndpoint,
    signalr_url: String,
    web_root: PathBuf,
    hub: Mutex<ManagedClient>,
    session: Mutex<SessionState>,
    events_tx: broadcast::Sender<UiEvent>,
    alert_tx: mpsc::UnboundedSender<FiredAlertRecord>,
    hb_tx: mpsc::UnboundedSender<StatusHeartbeat>,
}

#[derive(Debug, Deserialize)]
struct SubscribePayload {
    channel: String,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct DelayedAlarmPayload {
    channel: Option<String>,
    message: String,
    delay_seconds: i64,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct TimestampAlarmPayload {
    channel: Option<String>,
    message: String,
    offset_seconds: i64,
}

#[derive(Debug, Deserialize)]
struct CronAlarmPayload {
    channel: Option<String>,
    cron: String,
}

#[derive(Debug, Deserialize)]
struct CancelPayload {
    id: String,
}

fn parse_endpoint(raw: &str) -> Result<ParsedEndpoint, String> {
    let trimmed = raw.trim().trim_end_matches('/');
    let (secure, remainder) = if let Some(rest) = trimmed.strip_prefix("https://") {
        (true, rest)
    } else if let Some(rest) = trimmed.strip_prefix("http://") {
        (false, rest)
    } else {
        return Err(format!(
            "SIGNALR_URL must start with http:// or https://, got '{raw}'"
        ));
    };

    let authority = remainder.split('/').next().unwrap_or(remainder);
    let (host, port) = match authority.rsplit_once(':') {
        Some((h, p)) => {
            let parsed_port: u16 = p
                .parse()
                .map_err(|_| format!("invalid port '{p}' in SIGNALR_URL '{raw}'"))?;
            (h.to_string(), parsed_port)
        }
        None => (authority.to_string(), if secure { 443 } else { 80 }),
    };

    Ok(ParsedEndpoint { secure, host, port })
}

fn build_client(endpoint: &ParsedEndpoint) -> Result<SignalRClient, dxn_signalr_client::Error> {
    let secure = endpoint.secure;
    let port = i32::from(endpoint.port);
    SignalRClient::new(&endpoint.host, "alerts", |c| {
        if !secure {
            c.unsecure();
        }
        c.with_port(port);
    })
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

async fn http_get(endpoint: &ParsedEndpoint, path: &str) -> Result<(u16, String), String> {
    let mut stream = TcpStream::connect((endpoint.host.as_str(), endpoint.port))
        .await
        .map_err(|e| {
            format!(
                "failed to connect to {}:{}: {e}",
                endpoint.host, endpoint.port
            )
        })?;
    let request = format!(
        "GET {path} HTTP/1.1\r\nHost: {}:{}\r\nConnection: close\r\n\r\n",
        endpoint.host, endpoint.port
    );
    stream
        .write_all(request.as_bytes())
        .await
        .map_err(|e| format!("failed to write HTTP request: {e}"))?;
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
        .ok_or_else(|| "malformed HTTP response from Actor Worker".to_string())?;
    let header_str = String::from_utf8_lossy(&raw_response[..split_pos]);
    let body_bytes = &raw_response[split_pos + 4..];

    let status_code: u16 = header_str
        .lines()
        .next()
        .and_then(|line| line.split_whitespace().nth(1))
        .and_then(|code| code.parse().ok())
        .ok_or_else(|| "missing HTTP status code".to_string())?;

    let is_chunked = header_str
        .to_ascii_lowercase()
        .contains("transfer-encoding: chunked");
    let decoded = if is_chunked {
        decode_chunked_bytes(body_bytes)
    } else {
        body_bytes.to_vec()
    };

    Ok((status_code, String::from_utf8_lossy(&decoded).into_owned()))
}

async fn fetch_actor_schedules(endpoint: &ParsedEndpoint) -> serde_json::Value {
    match http_get(endpoint, "/schedules").await {
        Ok((200, body)) => serde_json::from_str(&body)
            .unwrap_or_else(|_| serde_json::json!({ "error": "invalid /schedules JSON" })),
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
    let (connected, active_channel, heartbeats) = {
        let s = state.session.lock().await;
        (
            s.connected,
            s.active_channel.clone(),
            s.recent_heartbeats.iter().cloned().collect::<Vec<_>>(),
        )
    };
    let snapshot = fetch_actor_schedules(&state.endpoint).await;
    let fired_alerts: Vec<FiredAlertRecord> = {
        let mut hub = state.hub.lock().await;
        hub.client
            .invoke_with_args("ListFiredAlerts".to_string(), |args| {
                args.argument(&active_channel);
            })
            .await
            .unwrap_or_default()
    };

    Json(serde_json::json!({
        "connected": connected,
        "signalrUrl": state.signalr_url,
        "activeChannel": active_channel,
        "snapshot": snapshot,
        "firedAlerts": fired_alerts,
        "recentHeartbeats": heartbeats,
    }))
}

async fn schedules_handler(State(state): State<Arc<AppState>>) -> Response {
    match http_get(&state.endpoint, "/schedules").await {
        Ok((200, body)) => match serde_json::from_str::<serde_json::Value>(&body) {
            Ok(val) => Json(val).into_response(),
            Err(err) => (
                StatusCode::BAD_GATEWAY,
                Json(serde_json::json!({ "error": format!("invalid /schedules JSON: {err}") })),
            )
                .into_response(),
        },
        Ok((status, body)) => (
            StatusCode::BAD_GATEWAY,
            Json(serde_json::json!({ "error": format!("HTTP {status}: {body}") })),
        )
            .into_response(),
        Err(err) => (
            StatusCode::BAD_GATEWAY,
            Json(serde_json::json!({ "error": err })),
        )
            .into_response(),
    }
}

async fn history_handler(State(state): State<Arc<AppState>>) -> Response {
    let channel = state.session.lock().await.active_channel.clone();
    let res: Result<Vec<FiredAlertRecord>, _> = {
        let mut hub = state.hub.lock().await;
        hub.client
            .invoke_with_args("ListFiredAlerts".to_string(), |args| {
                args.argument(&channel);
            })
            .await
    };
    match res {
        Ok(rows) => {
            Json(serde_json::json!({ "channel": channel, "firedAlerts": rows })).into_response()
        }
        Err(err) => (
            StatusCode::BAD_GATEWAY,
            Json(serde_json::json!({ "error": format!("ListFiredAlerts failed: {err}") })),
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
                        UiEvent::AlertFired(_) => "alert_fired",
                        UiEvent::StatusHeartbeat(_) => "status_heartbeat",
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

async fn subscribe_handler(
    State(state): State<Arc<AppState>>,
    Json(payload): Json<SubscribePayload>,
) -> Response {
    let channel = if payload.channel.trim().is_empty() {
        "ops".to_string()
    } else {
        payload.channel.trim().to_string()
    };

    let (ack_res, history_res) = {
        let mut hub = state.hub.lock().await;
        let ack: Result<SubscribeAck, _> = hub
            .client
            .invoke_with_args("Subscribe".to_string(), |args| {
                args.argument(&channel);
            })
            .await;
        let history: Result<Vec<FiredAlertRecord>, _> = hub
            .client
            .invoke_with_args("ListFiredAlerts".to_string(), |args| {
                args.argument(&channel);
            })
            .await;
        (ack, history)
    };

    match ack_res {
        Ok(ack) => {
            state.session.lock().await.active_channel = channel.clone();
            let snapshot = fetch_actor_schedules(&state.endpoint).await;
            Json(serde_json::json!({
                "ack": ack,
                "firedAlerts": history_res.unwrap_or_default(),
                "snapshot": snapshot,
            }))
            .into_response()
        }
        Err(err) => (
            StatusCode::BAD_GATEWAY,
            Json(serde_json::json!({ "error": format!("Subscribe failed: {err}") })),
        )
            .into_response(),
    }
}

async fn schedule_delayed_handler(
    State(state): State<Arc<AppState>>,
    Json(payload): Json<DelayedAlarmPayload>,
) -> Response {
    let channel = match payload.channel.filter(|c| !c.trim().is_empty()) {
        Some(c) => c,
        None => state.session.lock().await.active_channel.clone(),
    };
    let message = if payload.message.trim().is_empty() {
        "Delayed alert".to_string()
    } else {
        payload.message.trim().to_string()
    };
    let delay = payload.delay_seconds.max(2);

    let res: Result<ScheduleSummary, _> = {
        let mut hub = state.hub.lock().await;
        hub.client
            .invoke_with_args("ScheduleDelayedAlert".to_string(), |args| {
                args.argument(&channel).argument(&message).argument(delay);
            })
            .await
    };

    match res {
        Ok(schedule) => {
            let snapshot = fetch_actor_schedules(&state.endpoint).await;
            Json(serde_json::json!({ "schedule": schedule, "snapshot": snapshot })).into_response()
        }
        Err(err) => (
            StatusCode::BAD_GATEWAY,
            Json(serde_json::json!({ "error": format!("ScheduleDelayedAlert failed: {err}") })),
        )
            .into_response(),
    }
}

async fn schedule_timestamp_handler(
    State(state): State<Arc<AppState>>,
    Json(payload): Json<TimestampAlarmPayload>,
) -> Response {
    let channel = match payload.channel.filter(|c| !c.trim().is_empty()) {
        Some(c) => c,
        None => state.session.lock().await.active_channel.clone(),
    };
    let message = if payload.message.trim().is_empty() {
        "Timestamp alert".to_string()
    } else {
        payload.message.trim().to_string()
    };
    let offset = payload.offset_seconds.max(2);

    let res: Result<ScheduleSummary, _> = {
        let mut hub = state.hub.lock().await;
        hub.client
            .invoke_with_args("ScheduleTimestampAlert".to_string(), |args| {
                args.argument(&channel).argument(&message).argument(offset);
            })
            .await
    };

    match res {
        Ok(schedule) => {
            let snapshot = fetch_actor_schedules(&state.endpoint).await;
            Json(serde_json::json!({ "schedule": schedule, "snapshot": snapshot })).into_response()
        }
        Err(err) => (
            StatusCode::BAD_GATEWAY,
            Json(serde_json::json!({ "error": format!("ScheduleTimestampAlert failed: {err}") })),
        )
            .into_response(),
    }
}

async fn schedule_cron_handler(
    State(state): State<Arc<AppState>>,
    Json(payload): Json<CronAlarmPayload>,
) -> Response {
    let channel = match payload.channel.filter(|c| !c.trim().is_empty()) {
        Some(c) => c,
        None => state.session.lock().await.active_channel.clone(),
    };
    let cron = if payload.cron.trim().is_empty() {
        "* * * * *".to_string()
    } else {
        payload.cron.trim().to_string()
    };

    let res: Result<ScheduleSummary, _> = {
        let mut hub = state.hub.lock().await;
        hub.client
            .invoke_with_args("EnsureCronHeartbeat".to_string(), |args| {
                args.argument(&channel).argument(&cron);
            })
            .await
    };

    match res {
        Ok(schedule) => {
            let snapshot = fetch_actor_schedules(&state.endpoint).await;
            Json(serde_json::json!({ "schedule": schedule, "snapshot": snapshot })).into_response()
        }
        Err(err) => (
            StatusCode::BAD_GATEWAY,
            Json(serde_json::json!({ "error": format!("EnsureCronHeartbeat failed: {err}") })),
        )
            .into_response(),
    }
}

async fn cancel_schedule_handler(
    State(state): State<Arc<AppState>>,
    Json(payload): Json<CancelPayload>,
) -> Response {
    let res: Result<bool, _> = {
        let mut hub = state.hub.lock().await;
        hub.client
            .invoke_with_args("CancelSchedule".to_string(), |args| {
                args.argument(&payload.id);
            })
            .await
    };

    match res {
        Ok(cancelled) => {
            let snapshot = fetch_actor_schedules(&state.endpoint).await;
            Json(serde_json::json!({ "cancelled": cancelled, "snapshot": snapshot }))
                .into_response()
        }
        Err(err) => (
            StatusCode::BAD_GATEWAY,
            Json(serde_json::json!({ "error": format!("CancelSchedule failed: {err}") })),
        )
            .into_response(),
    }
}

async fn reconnect_handler(State(state): State<Arc<AppState>>) -> Response {
    let channel = state.session.lock().await.active_channel.clone();
    let _ = state.events_tx.send(UiEvent::Status {
        connected: false,
        channel: channel.clone(),
        label: "Reconnecting Rust dxn-signalr-client…".to_string(),
    });

    let mut new_client = match build_client(&state.endpoint) {
        Ok(c) => c,
        Err(err) => {
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(serde_json::json!({ "error": format!("build_client failed: {err}") })),
            )
                .into_response();
        }
    };

    let alert_tx = state.alert_tx.clone();
    let hb_tx = state.hb_tx.clone();
    let alert_sub =
        new_client.register_typed("AlertFired", move |_ctx, (alert,): (FiredAlertRecord,)| {
            let _ = alert_tx.send(alert);
        });
    let hb_sub =
        new_client.register_typed("StatusHeartbeat", move |_ctx, (hb,): (StatusHeartbeat,)| {
            let _ = hb_tx.send(hb);
        });

    if let Err(err) = new_client.start().await {
        return (
            StatusCode::BAD_GATEWAY,
            Json(serde_json::json!({ "error": format!("start() failed: {err}") })),
        )
            .into_response();
    }

    let ack_res: Result<SubscribeAck, _> = new_client
        .invoke_with_args("Subscribe".to_string(), |args| {
            args.argument(&channel);
        })
        .await;
    if let Err(err) = ack_res {
        new_client.disconnect();
        return (
            StatusCode::BAD_GATEWAY,
            Json(
                serde_json::json!({ "error": format!("Subscribe after reconnect failed: {err}") }),
            ),
        )
            .into_response();
    }

    let history: Vec<FiredAlertRecord> = new_client
        .invoke_with_args("ListFiredAlerts".to_string(), |args| {
            args.argument(&channel);
        })
        .await
        .unwrap_or_default();

    {
        let mut hub = state.hub.lock().await;
        hub.shutdown();
        *hub = ManagedClient {
            client: new_client,
            unregister_fns: vec![
                Box::new(move || alert_sub.unregister()),
                Box::new(move || hb_sub.unregister()),
            ],
        };
    }

    state.session.lock().await.connected = true;
    let _ = state.events_tx.send(UiEvent::Status {
        connected: true,
        channel: channel.clone(),
        label: "Connected (Rust dxn-signalr-client)".to_string(),
    });

    let snapshot = fetch_actor_schedules(&state.endpoint).await;
    Json(serde_json::json!({
        "connected": true,
        "channel": channel,
        "firedAlerts": history,
        "snapshot": snapshot,
    }))
    .into_response()
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let run_once = std::env::args().any(|arg| arg == "--once");
    let base_url = std::env::var("SIGNALR_URL").map_err(|_| {
        "SIGNALR_URL environment variable is required (set automatically by Aspire AppHost)"
    })?;
    let endpoint = parse_endpoint(&base_url)?;

    println!("[client] connecting alert subscriber to {base_url}/alerts ...");

    let mut client = build_client(&endpoint)?;

    let (alert_tx, mut alert_rx) = mpsc::unbounded_channel::<FiredAlertRecord>();
    let (hb_tx, mut hb_rx) = mpsc::unbounded_channel::<StatusHeartbeat>();
    let alert_tx_cb = alert_tx.clone();
    let hb_tx_cb = hb_tx.clone();
    let alert_sub =
        client.register_typed("AlertFired", move |_ctx, (alert,): (FiredAlertRecord,)| {
            let _ = alert_tx_cb.send(alert);
        });
    let heartbeat_sub =
        client.register_typed("StatusHeartbeat", move |_ctx, (hb,): (StatusHeartbeat,)| {
            let _ = hb_tx_cb.send(hb);
        });

    client.start().await?;

    let ack: SubscribeAck = client
        .invoke_with_args("Subscribe".to_string(), |args| {
            args.argument("ops");
        })
        .await?;
    println!(
        "[client] subscribed to '{}' (activeSchedules={}, alertsFired={})",
        ack.channel, ack.active_schedules, ack.alerts_fired
    );

    let delayed: ScheduleSummary = client
        .invoke_with_args("ScheduleDelayedAlert".to_string(), |args| {
            args.argument("ops")
                .argument("CPU spike alert (delayed 2s)")
                .argument(2);
        })
        .await?;
    println!(
        "[client] scheduled delayed alarm id='{}' type='{}' callback='{}' epoch={}",
        delayed.id, delayed.kind, delayed.callback, delayed.time
    );

    let timestamp: ScheduleSummary = client
        .invoke_with_args("ScheduleTimestampAlert".to_string(), |args| {
            args.argument("ops")
                .argument("Deployment window open (Date +3s)")
                .argument(3);
        })
        .await?;
    println!(
        "[client] scheduled timestamp alarm id='{}' type='{}' callback='{}' epoch={}",
        timestamp.id, timestamp.kind, timestamp.callback, timestamp.time
    );

    let cron: ScheduleSummary = client
        .invoke_with_args("EnsureCronHeartbeat".to_string(), |args| {
            args.argument("ops").argument("* * * * *");
        })
        .await?;
    assert_eq!(cron.kind, "cron");
    assert_eq!(cron.cron.as_deref(), Some("* * * * *"));
    println!(
        "[client] registered cron heartbeat id='{}' cron='{}' nextEpoch={}",
        cron.id,
        cron.cron.as_deref().unwrap_or_default(),
        cron.time
    );

    let schedules: Vec<ScheduleSummary> = client.invoke("ListSchedules".to_string()).await?;
    assert!(schedules.len() >= 3);
    println!(
        "[client] ListSchedules confirmed {} queued @cloudflare/actors alarms",
        schedules.len()
    );

    let mut saw_delayed = false;
    let mut saw_timestamp = false;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(12);

    while !(saw_delayed && saw_timestamp) && tokio::time::Instant::now() < deadline {
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        if let Ok(Some(fired)) = tokio::time::timeout(remaining, alert_rx.recv()).await {
            println!(
                "[client] AlertFired id={} scheduleId='{}' kind='{}' channel='{}' message='{}' at {}",
                fired.id, fired.schedule_id, fired.kind, fired.channel, fired.message, fired.fired_at
            );
            if fired.schedule_id == delayed.id && fired.kind == "delayed" {
                saw_delayed = true;
            }
            if fired.schedule_id == timestamp.id && fired.kind == "scheduled" {
                saw_timestamp = true;
            }
        }
    }

    if !saw_delayed || !saw_timestamp {
        return Err(format!(
            "timed out waiting for scheduled alarms (saw_delayed={saw_delayed}, saw_timestamp={saw_timestamp})"
        )
        .into());
    }

    let persisted: Vec<FiredAlertRecord> = client
        .invoke_with_args("ListFiredAlerts".to_string(), |args| {
            args.argument("ops");
        })
        .await?;
    assert!(persisted.len() >= 2);
    println!(
        "[client] SQLite fired_alerts history verified ({} records persisted)",
        persisted.len()
    );

    let cancelled: bool = client
        .invoke_with_args("CancelSchedule".to_string(), |args| {
            args.argument(&cron.id);
        })
        .await?;
    assert!(cancelled);
    println!(
        "[client] cancelled initial verification cron heartbeat '{}'",
        cron.id
    );
    println!("[client] PASS: 02-actor-scheduled-alerts-alarms initial verification succeeded.");

    if run_once {
        alert_sub.unregister();
        heartbeat_sub.unregister();
        client.disconnect();
        println!("[client] disconnected cleanly.");
        return Ok(());
    }

    let web_root = std::env::var("WEB_ROOT")
        .map(PathBuf::from)
        .unwrap_or_else(|_| PathBuf::from("web"));
    let client_port: u16 = std::env::var("CLIENT_PORT")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(0);

    let (events_tx, _) = broadcast::channel::<UiEvent>(256);

    let state = Arc::new(AppState {
        endpoint,
        signalr_url: base_url.clone(),
        web_root,
        hub: Mutex::new(ManagedClient {
            client,
            unregister_fns: vec![
                Box::new(move || alert_sub.unregister()),
                Box::new(move || heartbeat_sub.unregister()),
            ],
        }),
        session: Mutex::new(SessionState {
            connected: true,
            active_channel: "ops".to_string(),
            recent_heartbeats: VecDeque::with_capacity(MAX_RECENT_EVENTS),
        }),
        events_tx,
        alert_tx,
        hb_tx,
    });

    let forward_state = Arc::clone(&state);
    let forward_task = tokio::spawn(async move {
        let mut poll_tick = tokio::time::interval(Duration::from_secs(60));
        poll_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let _ = poll_tick.tick().await;

        loop {
            tokio::select! {
                Some(fired) = alert_rx.recv() => {
                    println!(
                        "[rust-subscriber] AlertFired id={} scheduleId='{}' kind='{}' channel='{}' message='{}' at {}",
                        fired.id, fired.schedule_id, fired.kind, fired.channel, fired.message, fired.fired_at
                    );
                    let _ = forward_state.events_tx.send(UiEvent::AlertFired(fired));
                }
                Some(hb) = hb_rx.recv() => {
                    println!(
                        "[rust-subscriber] StatusHeartbeat seq={} channel='{}' cron='{}' sockets={} at {} (id={})",
                        hb.sequence, hb.channel, hb.cron, hb.active_sockets, hb.emitted_at, hb.schedule_id
                    );
                    {
                        let mut session = forward_state.session.lock().await;
                        if session.recent_heartbeats.len() >= MAX_RECENT_EVENTS {
                            session.recent_heartbeats.pop_front();
                        }
                        session.recent_heartbeats.push_back(hb.clone());
                    }
                    let _ = forward_state.events_tx.send(UiEvent::StatusHeartbeat(hb));
                }
                _ = poll_tick.tick() => {
                    let mut hub = forward_state.hub.lock().await;
                    if let Ok(active) = hub.client.invoke::<Vec<ScheduleSummary>>("ListSchedules".to_string()).await {
                        println!(
                            "[client] live heartbeat -> {} active @cloudflare/actors alarm schedule(s) queued",
                            active.len()
                        );
                    }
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
        .route("/api/schedules", get(schedules_handler))
        .route("/api/history", get(history_handler))
        .route("/events", get(events_handler))
        .route("/api/subscribe", post(subscribe_handler))
        .route("/api/schedule/delayed", post(schedule_delayed_handler))
        .route("/api/schedule/timestamp", post(schedule_timestamp_handler))
        .route("/api/schedule/cron", post(schedule_cron_handler))
        .route("/api/schedule/cancel", post(cancel_schedule_handler))
        .route("/api/reconnect", post(reconnect_handler))
        .with_state(Arc::clone(&state));

    let addr = SocketAddr::from(([127, 0, 0, 1], client_port));
    let listener = TcpListener::bind(addr).await?;
    let bound_addr = listener.local_addr()?;
    println!(
        "[client] interactive Multi-Alarm Scheduler UI listening at http://{bound_addr} (backend: {base_url}/alerts)"
    );

    axum::serve(listener, app)
        .with_graceful_shutdown(async {
            let _ = tokio::signal::ctrl_c().await;
            println!("[client] Ctrl+C received; disconnecting alert subscriber...");
        })
        .await?;

    forward_task.abort();
    state.hub.lock().await.shutdown();
    println!("[client] disconnected cleanly.");
    Ok(())
}
