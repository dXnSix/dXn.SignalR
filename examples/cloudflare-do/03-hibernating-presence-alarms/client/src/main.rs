//! Interactive Rust `dxn-signalr-client` host for Example 03 (Hibernating Presence & Alarms).
//!
//! Verifies 1s zero-wake edge JSON pings, custom multiplexed DO alarms (`signalr_timers`),
//! and cold-start orphan reconciliation, then runs a local Axum HTTP UI on `127.0.0.1:$CLIENT_PORT`
//! backed by live Rust `dxn-signalr-client` calls + SSE (`/events`).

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

const MAX_LOGS: usize = 80;
const RECORD_SEP: char = '\x1e';

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct PresenceMember {
    connection_id: String,
    display_name: String,
    status: String,
    last_seen_ms: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct PendingTimer {
    timer_id: String,
    kind: String,
    fire_at_ms: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct HibernationReport {
    live_websockets: usize,
    pending_multiplexed_timers: usize,
    cold_start_orphans_cleaned: usize,
    cold_start_emptied_groups: usize,
    edge_json_ping_auto_response: String,
    roster: Vec<PresenceMember>,
    #[serde(default)]
    timers: Vec<PendingTimer>,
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
    Log { entry: LogEntry },
    Ping { rtt_ms: f64, frame: String },
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
struct StateSnapshot {
    connected: bool,
    worker_url: String,
    last_ping_rtt_ms: Option<f64>,
    report: Option<HibernationReport>,
    logs: Vec<LogEntry>,
}

struct ActivePresenceClient {
    client: SignalRClient,
    cleanups: Vec<Box<dyn FnOnce() + Send>>,
}

impl ActivePresenceClient {
    fn shutdown(mut self) {
        for cleanup in self.cleanups.drain(..) {
            cleanup();
        }
        self.client.disconnect();
    }
}

struct SharedData {
    connected: bool,
    last_ping_rtt_ms: Option<f64>,
    report: Option<HibernationReport>,
    logs: VecDeque<LogEntry>,
}

#[derive(Clone)]
struct AppState {
    worker_url: Url,
    host: String,
    port: Option<i32>,
    secure: bool,
    web_root: PathBuf,
    active: Arc<Mutex<Option<ActivePresenceClient>>>,
    data: Arc<Mutex<SharedData>>,
    events_tx: broadcast::Sender<UiEvent>,
}

impl AppState {
    async fn snapshot(&self) -> StateSnapshot {
        let d = self.data.lock().await;
        StateSnapshot {
            connected: d.connected,
            worker_url: self.worker_url.to_string(),
            last_ping_rtt_ms: d.last_ping_rtt_ms,
            report: d.report.clone(),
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
            if d.logs.len() >= MAX_LOGS {
                d.logs.pop_front();
            }
            d.logs.push_back(entry.clone());
        }
        let _ = self.events_tx.send(UiEvent::Log { entry });
    }

    async fn broadcast_state(&self) {
        let snapshot = self.snapshot().await;
        let _ = self.events_tx.send(UiEvent::State {
            snapshot: Box::new(snapshot),
        });
    }

    async fn refresh_report(&self) -> Result<HibernationReport, String> {
        let report = {
            let mut guard = self.active.lock().await;
            let Some(active) = guard.as_mut() else {
                return Err("Client is not connected".to_string());
            };
            active
                .client
                .invoke::<HibernationReport>("GetHibernationReport".to_string())
                .await
                .map_err(|e| e.to_string())?
        };
        {
            let mut d = self.data.lock().await;
            d.report = Some(report.clone());
        }
        self.broadcast_state().await;
        Ok(report)
    }

    async fn connect_primary(
        &self,
        display_name: &str,
        status: &str,
    ) -> Result<StateSnapshot, String> {
        if let Some(old) = self.active.lock().await.take() {
            old.shutdown();
        }

        let host = self.host.clone();
        let port = self.port;
        let secure = self.secure;

        let mut client = SignalRClient::new(&host, "hubs/presence", move |c| {
            if secure {
                c.secure();
            } else {
                c.unsecure();
            }
            if let Some(p) = port {
                c.with_port(p);
            }
            c.with_keep_alive_interval(Duration::from_secs(1));
        })
        .map_err(|e| e.to_string())?;

        let st_upd = self.clone();
        let on_upd = client.register_typed(
            "PresenceUpdated",
            move |_ctx, (name, st, cid): (String, String, String)| {
                let state = st_upd.clone();
                tokio::spawn(async move {
                    state
                        .push_log(
                            format!("PresenceUpdated: {name} -> '{st}' (cid={cid})"),
                            "ok",
                        )
                        .await;
                    let _ = state.refresh_report().await;
                });
            },
        );

        let st_sweep = self.clone();
        let on_sweep = client.register_typed(
            "PresenceSweepCompleted",
            move |_ctx, (marked_idle, total): (i64, i64)| {
                let state = st_sweep.clone();
                tokio::spawn(async move {
                    state
                        .push_log(
                            format!(
                                "DO ALARM FIRED: PresenceSweepCompleted -> markedIdle={marked_idle}, rosterTotal={total}"
                            ),
                            "warn",
                        )
                        .await;
                    let _ = state.refresh_report().await;
                });
            },
        );

        client.start().await.map_err(|e| e.to_string())?;
        client
            .send_with_args("CheckIn".to_string(), |a| {
                a.argument(display_name).argument(status);
            })
            .await
            .map_err(|e| e.to_string())?;

        let report: HibernationReport = client
            .invoke("GetHibernationReport".to_string())
            .await
            .map_err(|e| e.to_string())?;

        {
            let mut d = self.data.lock().await;
            d.connected = true;
            d.report = Some(report);
        }

        *self.active.lock().await = Some(ActivePresenceClient {
            client,
            cleanups: vec![
                Box::new(move || on_upd.unregister()),
                Box::new(move || on_sweep.unregister()),
            ],
        });

        self.push_log(
            format!(
                "Rust dxn-signalr-client connected to /hubs/presence (1s zero-wake JSON keep-alive pings enabled, checked in as '{display_name}')"
            ),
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

async fn http_post(base: &Url, path_and_query: &str) -> Result<(u16, String), String> {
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
        .method(Method::POST)
        .uri(path_and_query)
        .header("host", format!("{host}:{port}"))
        .body(Full::new(Bytes::new()))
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
    let (status, body) = http_post(base, "/hubs/presence/negotiate?negotiateVersion=1").await?;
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
    let uri: http::Uri = format!("{ws_scheme}://{host}:{port}/hubs/presence?id={encoded_token}")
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

    tokio::time::timeout(Duration::from_secs(5), ws.next())
        .await
        .map_err(|_| "handshake response timeout".to_string())?
        .ok_or_else(|| "socket closed before handshake".to_string())?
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
    display_name: Option<String>,
    status: Option<String>,
}

async fn api_connect(
    State(st): State<AppState>,
    Json(req): Json<ConnectReq>,
) -> Result<Json<StateSnapshot>, (StatusCode, Json<serde_json::Value>)> {
    let name = req
        .display_name
        .as_deref()
        .filter(|s| !s.trim().is_empty())
        .unwrap_or("rust-operator");
    let status = req.status.as_deref().unwrap_or("online");
    st.connect_primary(name, status)
        .await
        .map(Json)
        .map_err(|err| {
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
    }
    st.push_log(
        "Disconnected Rust dxn-signalr-client from PresenceHubDO.",
        "warn",
    )
    .await;
    st.broadcast_state().await;
    Json(st.snapshot().await)
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct CheckInReq {
    display_name: String,
    status: String,
}

async fn api_checkin(
    State(st): State<AppState>,
    Json(req): Json<CheckInReq>,
) -> Result<Json<HibernationReport>, (StatusCode, Json<serde_json::Value>)> {
    let name = if req.display_name.trim().is_empty() {
        "rust-operator".to_string()
    } else {
        req.display_name.trim().to_string()
    };
    let status = if req.status.trim().is_empty() {
        "online".to_string()
    } else {
        req.status.trim().to_string()
    };

    {
        let mut guard = st.active.lock().await;
        let Some(active) = guard.as_mut() else {
            return Err((
                StatusCode::CONFLICT,
                Json(serde_json::json!({ "error": "Client is not connected" })),
            ));
        };
        active
            .client
            .send_with_args("CheckIn".to_string(), |a| {
                a.argument(&name).argument(&status);
            })
            .await
            .map_err(|e| {
                (
                    StatusCode::BAD_GATEWAY,
                    Json(serde_json::json!({ "error": e.to_string() })),
                )
            })?;
    }

    let report = st.refresh_report().await.map_err(|err| {
        (
            StatusCode::BAD_GATEWAY,
            Json(serde_json::json!({ "error": err })),
        )
    })?;
    Ok(Json(report))
}

async fn api_report(
    State(st): State<AppState>,
) -> Result<Json<HibernationReport>, (StatusCode, Json<serde_json::Value>)> {
    st.refresh_report().await.map(Json).map_err(|err| {
        (
            StatusCode::BAD_GATEWAY,
            Json(serde_json::json!({ "error": err })),
        )
    })
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct SweepReq {
    delay_ms: i64,
    idle_threshold_ms: i64,
}

async fn api_sweep(
    State(st): State<AppState>,
    Json(req): Json<SweepReq>,
) -> Result<Json<serde_json::Value>, (StatusCode, Json<serde_json::Value>)> {
    let fire_at: i64 = {
        let mut guard = st.active.lock().await;
        let Some(active) = guard.as_mut() else {
            return Err((
                StatusCode::CONFLICT,
                Json(serde_json::json!({ "error": "Client is not connected" })),
            ));
        };
        active
            .client
            .invoke_with_args("SchedulePresenceSweep".to_string(), |a| {
                a.argument(req.delay_ms).argument(req.idle_threshold_ms);
            })
            .await
            .map_err(|e| {
                (
                    StatusCode::BAD_GATEWAY,
                    Json(serde_json::json!({ "error": e.to_string() })),
                )
            })?
    };

    st.push_log(
        format!(
            "Scheduled custom presence_sweep in signalr_timers (delay={}ms, idleThreshold={}ms, fireAt={})",
            req.delay_ms, req.idle_threshold_ms, fire_at
        ),
        "ok",
    )
    .await;
    let report = st.refresh_report().await.map_err(|err| {
        (
            StatusCode::BAD_GATEWAY,
            Json(serde_json::json!({ "error": err })),
        )
    })?;

    Ok(Json(serde_json::json!({
        "fireAtMs": fire_at,
        "report": report
    })))
}

async fn api_edge_ping(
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
        format!("Zero-wake edge JSON ping responded in {rtt_ms:.1} ms (0 DO wake)"),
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
    println!("[03-hibernating-presence-alarms] Connecting to Cloudflare DO backend {worker_url}");

    // 1. Startup end-to-end verification (1s zero-wake pings + multiplexed alarm sweep).
    let mut client = SignalRClient::new(&host, "hubs/presence", |c| {
        if secure {
            c.secure();
        } else {
            c.unsecure();
        }
        if let Some(p) = port {
            c.with_port(p);
        }
        c.with_keep_alive_interval(Duration::from_secs(1));
    })?;

    let (update_tx, mut update_rx) = mpsc::unbounded_channel::<(String, String, String)>();
    let on_update = client.register_typed(
        "PresenceUpdated",
        move |_ctx, (name, status, cid): (String, String, String)| {
            let _ = update_tx.send((name, status, cid));
        },
    );

    let (sweep_tx, mut sweep_rx) = mpsc::unbounded_channel::<(i64, i64)>();
    let on_sweep = client.register_typed(
        "PresenceSweepCompleted",
        move |_ctx, (marked_idle, total): (i64, i64)| {
            let _ = sweep_tx.send((marked_idle, total));
        },
    );

    client.start().await?;

    client
        .send_with_args("CheckIn".to_string(), |a| {
            a.argument("alice").argument("online");
        })
        .await?;
    let (name, status, cid) = tokio::time::timeout(Duration::from_secs(5), update_rx.recv())
        .await?
        .ok_or("missing PresenceUpdated")?;
    println!("[CheckIn] {name} is {status} (cid={cid})");

    let fire_at: i64 = client
        .invoke_with_args("SchedulePresenceSweep".to_string(), |a| {
            a.argument(1200i64).argument(500i64);
        })
        .await?;
    println!("[Multiplexed Alarm] Scheduled presence_sweep for epoch_ms={fire_at}");

    let before: HibernationReport = client.invoke("GetHibernationReport".to_string()).await?;
    println!(
        "[Before Sweep] live_ws={}, pending_timers={}, cold_start_orphans={}, auto_ping={:?}",
        before.live_websockets,
        before.pending_multiplexed_timers,
        before.cold_start_orphans_cleaned,
        before.edge_json_ping_auto_response
    );
    assert!(before.pending_multiplexed_timers >= 1);

    let (marked_idle, total) = tokio::time::timeout(Duration::from_secs(10), sweep_rx.recv())
        .await?
        .ok_or("PresenceSweepCompleted alarm broadcast did not arrive")?;
    println!(
        "[Alarm Fired] PresenceSweepCompleted -> marked_idle={marked_idle}, roster_total={total}"
    );

    let after: HibernationReport = client.invoke("GetHibernationReport".to_string()).await?;
    assert!(
        after
            .roster
            .iter()
            .any(|m| m.display_name == "alice" && m.status == "idle"),
        "expected alice to transition to idle after alarm sweep"
    );

    on_update.unregister();
    on_sweep.unregister();
    client.disconnect();

    if run_once {
        println!("[03-hibernating-presence-alarms] Verification passed (--once mode exiting).");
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
            last_ping_rtt_ms: None,
            report: None,
            logs: VecDeque::new(),
        })),
        events_tx,
    };

    state
        .push_log(
            format!(
                "Startup check passed: multiplexed DO alarm fired (markedIdle={marked_idle}, rosterTotal={total})"
            ),
            "ok",
        )
        .await;
    state.connect_primary("alice-rust", "online").await?;

    let app = Router::new()
        .route("/health", get(|| async { "ok" }))
        .route("/", get(get_index))
        .route("/style.css", get(get_css))
        .route("/app.js", get(get_js))
        .route("/api/state", get(get_state))
        .route("/events", get(get_events))
        .route("/api/connect", post(api_connect))
        .route("/api/disconnect", post(api_disconnect))
        .route("/api/checkin", post(api_checkin))
        .route("/api/report", post(api_report))
        .route("/api/sweep", post(api_sweep))
        .route("/api/edge-ping", post(api_edge_ping))
        .with_state(state.clone());

    let bind_port: u16 = env::var("CLIENT_PORT")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(0);
    let listener = TcpListener::bind(SocketAddr::from(([127, 0, 0, 1], bind_port))).await?;
    let local_addr = listener.local_addr()?;
    println!(
        "[03-hibernating-presence-alarms] Rust dxn-signalr-client interactive UI listening on http://{local_addr}"
    );

    axum::serve(listener, app)
        .with_graceful_shutdown(async {
            let _ = tokio::signal::ctrl_c().await;
            println!("[03-hibernating-presence-alarms] Shutting down client UI...");
        })
        .await?;

    if let Some(active) = state.active.lock().await.take() {
        active.shutdown();
    }
    println!("[03-hibernating-presence-alarms] Stopped cleanly.");
    Ok(())
}
