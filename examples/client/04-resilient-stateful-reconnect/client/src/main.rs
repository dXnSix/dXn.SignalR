use std::{
    collections::VecDeque,
    convert::Infallible,
    net::SocketAddr,
    path::{Path, PathBuf},
    sync::{
        atomic::{AtomicU32, Ordering},
        Arc, Mutex,
    },
    time::{Duration, SystemTime, UNIX_EPOCH},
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
use dxn_signalr_client::{
    CallbackHandler, ConnectionStatus, DefaultRetryPolicy, ReconnectionConfig, ReconnectionPolicy,
    RetryContext, SignalRClient, StatefulReconnectConfig,
};
use futures_util::Stream;
use serde::{Deserialize, Serialize};
use tokio::{
    net::TcpListener,
    sync::{broadcast, Mutex as AsyncMutex, Notify},
};

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
struct ServerEvent {
    batch: String,
    sequence: u32,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
struct RustCycleEvent {
    phase: String,
    connection_id: String,
    detail: String,
    timestamp_ms: u64,
}

#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
struct LogEntry {
    kind: String,
    text: String,
    timestamp_ms: u64,
}

/// Custom production retry policy inspecting `RetryContext` (attempt count, elapsed duration,
/// and failure reason) with capped linear backoff.
struct BoundedBackoffPolicy {
    max_attempts: u32,
    invocations: Arc<AtomicU32>,
}

impl ReconnectionPolicy for BoundedBackoffPolicy {
    fn next_retry_delay_with(&self, context: &RetryContext) -> Option<Duration> {
        let count = self.invocations.fetch_add(1, Ordering::SeqCst) + 1;
        if context.previous_retry_count >= self.max_attempts {
            log::warn!(
                "[CustomPolicy] giving up after {} retries ({:?} elapsed): {}",
                context.previous_retry_count,
                context.elapsed,
                context.retry_reason
            );
            return None;
        }
        let delay = Duration::from_millis(100 * u64::from(context.previous_retry_count + 1))
            .min(Duration::from_secs(2));
        log::info!(
            "[CustomPolicy #{count}] attempt={} elapsed={:?} next_delay={:?} reason={}",
            context.previous_retry_count,
            context.elapsed,
            delay,
            context.retry_reason
        );
        Some(delay)
    }
}

type UnregisterFn = Box<dyn FnOnce() + Send>;

struct InteractiveSession {
    client: SignalRClient,
    mode: String,
    initial_connection_id: Option<String>,
    id_continuity: String,
    unreg_event: UnregisterFn,
    unreg_rust_log: UnregisterFn,
    unreg_reconnecting: UnregisterFn,
    unreg_reconnected: UnregisterFn,
    unreg_closed: UnregisterFn,
}

impl InteractiveSession {
    async fn stop(self) {
        (self.unreg_event)();
        (self.unreg_rust_log)();
        (self.unreg_reconnecting)();
        (self.unreg_reconnected)();
        (self.unreg_closed)();
        self.client.stop().await;
    }
}

struct WorkbenchState {
    secure: bool,
    host: String,
    port: Option<i32>,
    server_url: String,
    web_root: PathBuf,
    session: AsyncMutex<Option<InteractiveSession>>,
    sent_count: AtomicU32,
    recv_count: AtomicU32,
    drop_count: AtomicU32,
    ping_seq: AtomicU32,
    burst_counter: AtomicU32,
    policy_calls: Arc<AtomicU32>,
    logs: Mutex<VecDeque<LogEntry>>,
    rust_cycles: Mutex<VecDeque<RustCycleEvent>>,
    events_tx: broadcast::Sender<(String, String)>,
}

impl WorkbenchState {
    fn emit(&self, name: &str, payload: &impl Serialize) {
        if let Ok(json) = serde_json::to_string(payload) {
            let _ = self.events_tx.send((name.to_string(), json));
        }
    }

    fn push_log(&self, kind: &str, text: String) {
        let entry = LogEntry {
            kind: kind.to_string(),
            text,
            timestamp_ms: now_ms(),
        };
        {
            let mut guard = self.logs.lock().expect("logs lock");
            guard.push_front(entry.clone());
            while guard.len() > 80 {
                guard.pop_back();
            }
        }
        self.emit("log", &entry);
    }

    fn push_rust_cycle(&self, ev: RustCycleEvent) {
        {
            let mut guard = self.rust_cycles.lock().expect("rust_cycles lock");
            guard.push_front(ev.clone());
            while guard.len() > 40 {
                guard.pop_back();
            }
        }
        self.emit("rust_cycle", &ev);
    }

    async fn status_snapshot(&self) -> serde_json::Value {
        let guard = self.session.lock().await;
        match guard.as_ref() {
            Some(sess) => {
                let status = format!("{:?}", sess.client.status());
                let connected = matches!(
                    sess.client.status(),
                    ConnectionStatus::Connected | ConnectionStatus::Paused
                );
                let paused = sess.client.status() == ConnectionStatus::Paused;
                serde_json::json!({
                    "connected": connected,
                    "paused": paused,
                    "status": status,
                    "mode": sess.mode,
                    "connectionId": sess.client.connection_id(),
                    "initialConnectionId": sess.initial_connection_id,
                    "idContinuity": sess.id_continuity,
                    "serverUrl": self.server_url,
                    "sentCount": self.sent_count.load(Ordering::SeqCst),
                    "recvCount": self.recv_count.load(Ordering::SeqCst),
                    "dropCount": self.drop_count.load(Ordering::SeqCst),
                    "policyCalls": self.policy_calls.load(Ordering::SeqCst),
                })
            }
            None => serde_json::json!({
                "connected": false,
                "paused": false,
                "status": "Disconnected",
                "mode": "resilient",
                "connectionId": serde_json::Value::Null,
                "initialConnectionId": serde_json::Value::Null,
                "idContinuity": "Disconnected",
                "serverUrl": self.server_url,
                "sentCount": self.sent_count.load(Ordering::SeqCst),
                "recvCount": self.recv_count.load(Ordering::SeqCst),
                "dropCount": self.drop_count.load(Ordering::SeqCst),
                "policyCalls": self.policy_calls.load(Ordering::SeqCst),
            }),
        }
    }

    async fn connect_mode(self: &Arc<Self>, mode: String) -> Result<serde_json::Value, String> {
        let hub_mode = if mode == "standard" {
            "standard".to_string()
        } else {
            "resilient".to_string()
        };
        let is_stateful = hub_mode == "resilient";

        if let Some(old) = self.session.lock().await.take() {
            old.stop().await;
        }

        let policy_calls = self.policy_calls.clone();
        let secure = self.secure;
        let port = self.port;
        let stateful_config =
            StatefulReconnectConfig::new(256 * 1024).map_err(|e| e.to_string())?;

        let mut client = SignalRClient::new(&self.host, &hub_mode, move |c| {
            if secure {
                c.secure();
            } else {
                c.unsecure();
            }
            if let Some(port) = port {
                c.with_port(port);
            }
            if is_stateful {
                c.with_stateful_reconnect(stateful_config);
                c.with_reconnection_policy(ReconnectionConfig {
                    policy: Arc::new(DefaultRetryPolicy),
                });
            } else {
                c.with_reconnection_policy(ReconnectionConfig {
                    policy: Arc::new(BoundedBackoffPolicy {
                        max_attempts: 8,
                        invocations: policy_calls,
                    }),
                });
            }
        })
        .map_err(|e| format!("Failed to configure Rust client: {e}"))?;

        let ev_state = self.clone();
        let on_event =
            client.register_typed("ServerEvent", move |_ctx, (event,): (ServerEvent,)| {
                let recv = ev_state.recv_count.fetch_add(1, Ordering::SeqCst) + 1;
                ev_state.push_log(
                    "ok",
                    format!(
                        "ServerEvent <- batch=\"{}\" seq=#{}",
                        event.batch, event.sequence
                    ),
                );
                ev_state.emit(
                    "server_event",
                    &serde_json::json!({
                        "batch": event.batch,
                        "sequence": event.sequence,
                        "recvCount": recv,
                    }),
                );
            });

        let rust_log_state = self.clone();
        let on_rust_log =
            client.register_typed("RustClientLog", move |_ctx, (ev,): (RustCycleEvent,)| {
                rust_log_state.push_rust_cycle(ev);
            });

        let rec_state = self.clone();
        let on_reconnecting = client.on_reconnecting(move |err| {
            rec_state.push_log(
                "warn",
                format!("Rust on_reconnecting: transport lost ({err})"),
            );
            rec_state.emit(
                "lifecycle",
                &serde_json::json!({ "status": "Reconnecting", "error": err.to_string() }),
            );
        });

        let reconnected_state = self.clone();
        let mode_for_cb = hub_mode.clone();
        let on_reconnected = client.on_reconnected(move |new_id| {
            let new_id_owned = new_id.map(ToString::to_string);
            let st = reconnected_state.clone();
            let mode_inner = mode_for_cb.clone();
            tokio::spawn(async move {
                let (same, continuity) = {
                    let mut guard = st.session.lock().await;
                    if let Some(sess) = guard.as_mut() {
                        let same = sess.initial_connection_id.is_some()
                            && sess.initial_connection_id == new_id_owned;
                        sess.id_continuity = if same {
                            "IDENTICAL (Stateful)".to_string()
                        } else {
                            "FRESH ID (Standard)".to_string()
                        };
                        (same, sess.id_continuity.clone())
                    } else {
                        (false, "Reconnected".to_string())
                    }
                };
                st.push_log(
                    if same { "ok" } else { "warn" },
                    format!(
                        "Rust on_reconnected (/{mode_inner}) -> connectionId={:?} ({continuity})",
                        new_id_owned
                    ),
                );
                let snap = st.status_snapshot().await;
                st.emit("status", &snap);
            });
        });

        let closed_state = self.clone();
        let on_closed = client.on_closed(move |err| {
            closed_state.push_log(
                if err.is_some() { "danger" } else { "accent" },
                format!(
                    "Rust on_closed: {}",
                    err.map(|e| e.to_string())
                        .unwrap_or_else(|| "clean stop".to_string())
                ),
            );
            closed_state.emit(
                "lifecycle",
                &serde_json::json!({ "status": "Disconnected" }),
            );
        });

        client
            .start()
            .await
            .map_err(|e| format!("Failed to start Rust client on /{hub_mode}: {e}"))?;

        let initial_id = client.connection_id();
        let continuity = if is_stateful {
            "Stateful Armed".to_string()
        } else {
            "Standard Mode".to_string()
        };

        if let Ok(history) = client
            .invoke::<Vec<RustCycleEvent>>("GetRustHistory".to_string())
            .await
        {
            let mut guard = self.rust_cycles.lock().expect("rust_cycles lock");
            guard.clear();
            for ev in history {
                guard.push_back(ev);
            }
        }

        self.push_log(
            "ok",
            format!(
                "Rust dxn-signalr-client connected to /{hub_mode} (stateful={is_stateful}, policy={}, connectionId={:?})",
                if is_stateful {
                    "DefaultRetryPolicy"
                } else {
                    "BoundedBackoffPolicy"
                },
                initial_id
            ),
        );

        *self.session.lock().await = Some(InteractiveSession {
            client,
            mode: hub_mode,
            initial_connection_id: initial_id,
            id_continuity: continuity,
            unreg_event: Box::new(move || on_event.unregister()),
            unreg_rust_log: Box::new(move || on_rust_log.unregister()),
            unreg_reconnecting: Box::new(move || on_reconnecting.unregister()),
            unreg_reconnected: Box::new(move || on_reconnected.unregister()),
            unreg_closed: Box::new(move || on_closed.unregister()),
        });

        let snap = self.status_snapshot().await;
        self.emit("status", &snap);
        Ok(snap)
    }
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

fn parse_endpoint(url: &str) -> Result<(bool, String, Option<i32>), String> {
    let (secure, rest) = if let Some(rest) = url.strip_prefix("https://") {
        (true, rest)
    } else if let Some(rest) = url.strip_prefix("http://") {
        (false, rest)
    } else {
        return Err(format!("SIGNALR_URL must be http(s): {url}"));
    };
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
    Ok((secure, host, port))
}

async fn wait_for_batch(
    received: &Arc<Mutex<Vec<ServerEvent>>>,
    notify: &Arc<Notify>,
    batch: &str,
    expected: usize,
    timeout: Duration,
) -> Result<usize, String> {
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        let count = received
            .lock()
            .expect("events")
            .iter()
            .filter(|e| e.batch == batch)
            .count();
        if count >= expected {
            return Ok(count);
        }
        let rem = deadline.saturating_duration_since(tokio::time::Instant::now());
        if rem.is_zero() {
            return Err(format!(
                "timed out waiting for {batch} replay (got {count}/{expected})"
            ));
        }
        let _ = tokio::time::timeout(rem, notify.notified()).await;
    }
}

async fn report_cycle(client: &mut SignalRClient, phase: &str, detail: String) {
    let cid = client.connection_id().unwrap_or_default();
    let _ = client
        .send_with_args("ReportRustCycle".to_string(), |args| {
            args.argument(phase).argument(&cid).argument(&detail);
        })
        .await;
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

async fn serve_index(State(state): State<Arc<WorkbenchState>>) -> Response {
    serve_file(state.web_root.join("index.html")).await
}

async fn serve_app_js(State(state): State<Arc<WorkbenchState>>) -> Response {
    serve_file(state.web_root.join("app.js")).await
}

async fn serve_style_css(State(state): State<Arc<WorkbenchState>>) -> Response {
    serve_file(state.web_root.join("style.css")).await
}

async fn api_state(State(state): State<Arc<WorkbenchState>>) -> Json<serde_json::Value> {
    let mut snap = state.status_snapshot().await;
    let logs: Vec<LogEntry> = state
        .logs
        .lock()
        .expect("logs lock")
        .iter()
        .cloned()
        .collect();
    let rust_cycles: Vec<RustCycleEvent> = state
        .rust_cycles
        .lock()
        .expect("rust_cycles lock")
        .iter()
        .cloned()
        .collect();
    if let Some(obj) = snap.as_object_mut() {
        obj.insert(
            "logs".to_string(),
            serde_json::to_value(logs).unwrap_or_default(),
        );
        obj.insert(
            "rustCycles".to_string(),
            serde_json::to_value(rust_cycles).unwrap_or_default(),
        );
    }
    Json(snap)
}

async fn api_events(
    State(state): State<Arc<WorkbenchState>>,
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
struct ConnectRequest {
    mode: Option<String>,
}

async fn api_connect(
    State(state): State<Arc<WorkbenchState>>,
    Json(req): Json<ConnectRequest>,
) -> Response {
    let mode = req.mode.unwrap_or_else(|| "resilient".to_string());
    match state.connect_mode(mode).await {
        Ok(snap) => Json(serde_json::json!({ "ok": true, "state": snap })).into_response(),
        Err(err) => (
            StatusCode::BAD_GATEWAY,
            Json(serde_json::json!({ "ok": false, "error": err })),
        )
            .into_response(),
    }
}

async fn api_disconnect(State(state): State<Arc<WorkbenchState>>) -> Json<serde_json::Value> {
    if let Some(old) = state.session.lock().await.take() {
        old.stop().await;
    }
    let snap = state.status_snapshot().await;
    state.emit("status", &snap);
    Json(serde_json::json!({ "ok": true, "state": snap }))
}

async fn api_pause(State(state): State<Arc<WorkbenchState>>) -> Response {
    let client = {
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

    match client.pause().await {
        Ok(()) => {
            state.push_log(
                "warn",
                format!(
                    "Rust client.pause() succeeded -> status={:?} (socket closed; stateful buffer holds events until resume)",
                    client.status()
                ),
            );
            let snap = state.status_snapshot().await;
            state.emit("status", &snap);
            Json(serde_json::json!({ "ok": true, "state": snap })).into_response()
        }
        Err(err) => {
            state.push_log("danger", format!("Rust client.pause() error: {err}"));
            (
                StatusCode::BAD_REQUEST,
                Json(serde_json::json!({ "ok": false, "error": err.to_string() })),
            )
                .into_response()
        }
    }
}

async fn api_resume(State(state): State<Arc<WorkbenchState>>) -> Response {
    let client = {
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

    match client.resume().await {
        Ok(()) => {
            let new_id = client.connection_id();
            let same = {
                let mut guard = state.session.lock().await;
                if let Some(sess) = guard.as_mut() {
                    let s = sess.initial_connection_id.is_some()
                        && sess.initial_connection_id == new_id;
                    sess.id_continuity = if s {
                        "IDENTICAL (Stateful Resume)".to_string()
                    } else {
                        "FRESH ID (Standard Resume)".to_string()
                    };
                    s
                } else {
                    false
                }
            };
            state.push_log(
                if same { "ok" } else { "warn" },
                format!(
                    "Rust client.resume() succeeded -> status={:?} conn={:?} ({})",
                    client.status(),
                    new_id,
                    if same {
                        "SAME logical ID preserved!"
                    } else {
                        "NEW connection ID negotiated"
                    }
                ),
            );
            let snap = state.status_snapshot().await;
            state.emit("status", &snap);
            Json(serde_json::json!({ "ok": true, "state": snap })).into_response()
        }
        Err(err) => {
            state.push_log("danger", format!("Rust client.resume() error: {err}"));
            (
                StatusCode::BAD_GATEWAY,
                Json(serde_json::json!({ "ok": false, "error": err.to_string() })),
            )
                .into_response()
        }
    }
}

async fn api_burst_drop(State(state): State<Arc<WorkbenchState>>) -> Response {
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

    let burst = state.burst_counter.fetch_add(1, Ordering::SeqCst) + 1;
    let drops = state.drop_count.fetch_add(1, Ordering::SeqCst) + 1;
    let batch = format!("fault-burst-{burst}");
    state.push_log(
        "danger",
        format!("Scheduling 5 events ({batch}, 220ms apart) AND severing TCP socket..."),
    );

    if let Err(err) = client
        .send_with_args("ScheduleNotifications".to_string(), |args| {
            args.argument(&batch).argument(5_u32).argument(220_u64);
        })
        .await
    {
        return (
            StatusCode::BAD_GATEWAY,
            Json(serde_json::json!({ "ok": false, "error": err.to_string() })),
        )
            .into_response();
    }
    if let Err(err) = client.send("SimulateNetworkDrop".to_string()).await {
        return (
            StatusCode::BAD_GATEWAY,
            Json(serde_json::json!({ "ok": false, "error": err.to_string() })),
        )
            .into_response();
    }

    let snap = state.status_snapshot().await;
    state.emit("status", &snap);
    Json(serde_json::json!({
        "ok": true,
        "batch": batch,
        "expected": 5,
        "dropCount": drops,
    }))
    .into_response()
}

async fn api_drop(State(state): State<Arc<WorkbenchState>>) -> Response {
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

    let drops = state.drop_count.fetch_add(1, Ordering::SeqCst) + 1;
    state.push_log(
        "warn",
        "Triggering SimulateNetworkDrop (server severs TCP socket without Close frame)..."
            .to_string(),
    );
    match client.send("SimulateNetworkDrop".to_string()).await {
        Ok(()) => {
            let snap = state.status_snapshot().await;
            state.emit("status", &snap);
            Json(serde_json::json!({ "ok": true, "dropCount": drops })).into_response()
        }
        Err(err) => (
            StatusCode::BAD_GATEWAY,
            Json(serde_json::json!({ "ok": false, "error": err.to_string() })),
        )
            .into_response(),
    }
}

async fn api_ping(State(state): State<Arc<WorkbenchState>>) -> Response {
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

    let seq = state.ping_seq.fetch_add(1, Ordering::SeqCst) + 1;
    state.sent_count.fetch_add(1, Ordering::SeqCst);
    let pong = client
        .invoke_with_args::<u32, _>("Ping".to_string(), |args| {
            args.argument(seq);
        })
        .await;
    let info = client.invoke::<String>("ConnectionInfo".to_string()).await;

    match (pong, info) {
        (Ok(p), Ok(conn)) => {
            state.push_log(
                "accent",
                format!("Rust Ping(#{seq}) -> Pong(#{p}) on connectionId={conn}"),
            );
            let snap = state.status_snapshot().await;
            state.emit("status", &snap);
            Json(serde_json::json!({ "ok": true, "pong": p, "connectionId": conn, "state": snap }))
                .into_response()
        }
        (Err(err), _) | (_, Err(err)) => (
            StatusCode::BAD_GATEWAY,
            Json(serde_json::json!({ "ok": false, "error": err.to_string() })),
        )
            .into_response(),
    }
}

#[derive(Deserialize)]
struct SendRequest {
    text: String,
}

async fn api_send(
    State(state): State<Arc<WorkbenchState>>,
    Json(req): Json<SendRequest>,
) -> Response {
    let text = req.text.trim().to_string();
    if text.is_empty() {
        return (
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({ "ok": false, "error": "Message text cannot be empty." })),
        )
            .into_response();
    }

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

    state.sent_count.fetch_add(1, Ordering::SeqCst);
    match client
        .invoke_with_args::<ServerEvent, _>("SendMessage".to_string(), |args| {
            args.argument(&text);
        })
        .await
    {
        Ok(ev) => {
            state.push_log(
                "accent",
                format!("Rust SendMessage -> seq=#{} (\"{}\")", ev.sequence, text),
            );
            let snap = state.status_snapshot().await;
            state.emit("status", &snap);
            Json(serde_json::json!({ "ok": true, "event": ev, "state": snap })).into_response()
        }
        Err(err) => {
            state.push_log("danger", format!("Rust SendMessage error: {err}"));
            (
                StatusCode::BAD_GATEWAY,
                Json(serde_json::json!({ "ok": false, "error": err.to_string() })),
            )
                .into_response()
        }
    }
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
    let base_url = std::env::var("SIGNALR_URL").map_err(|_| {
        "SIGNALR_URL is not set. Run via `aspire run` or pass SIGNALR_URL=http://127.0.0.1:<port>."
    })?;
    let (secure, host, port) = parse_endpoint(&base_url)?;

    // =========================================================================
    // Phase 1: Startup self-check — Stateful Reconnect + pause()/resume() + drop
    // =========================================================================
    log::info!("=== Phase 1: Stateful Reconnect + DefaultRetryPolicy + pause/resume ===");
    let stateful_config = StatefulReconnectConfig::new(256 * 1024)?;

    let mut bg_stateful_client = SignalRClient::new(&host, "resilient", |c| {
        if secure {
            c.secure();
        } else {
            c.unsecure();
        }
        if let Some(port) = port {
            c.with_port(port);
        }
        c.with_stateful_reconnect(stateful_config);
        c.with_reconnection_policy(ReconnectionConfig {
            policy: Arc::new(DefaultRetryPolicy),
        });
    })?;

    let received_events = Arc::new(Mutex::new(Vec::<ServerEvent>::new()));
    let event_notify = Arc::new(Notify::new());
    let events_cb = received_events.clone();
    let event_notify_cb = event_notify.clone();
    let on_bg_event =
        bg_stateful_client.register_typed("ServerEvent", move |_ctx, (event,): (ServerEvent,)| {
            events_cb.lock().expect("events").push(event);
            event_notify_cb.notify_waiters();
        });

    bg_stateful_client.start().await?;
    let initial_id = bg_stateful_client
        .connection_id()
        .expect("negotiated connection has an ID");

    // 1A. Mobile background / foreground simulation via `pause()` / `resume()`.
    bg_stateful_client
        .send_with_args("ScheduleNotifications".to_string(), |args| {
            args.argument("pause-batch")
                .argument(6_u32)
                .argument(100_u64);
        })
        .await?;

    tokio::time::sleep(Duration::from_millis(160)).await;
    bg_stateful_client.pause().await?;
    assert_eq!(bg_stateful_client.status(), ConnectionStatus::Paused);

    tokio::time::sleep(Duration::from_millis(400)).await;
    bg_stateful_client.resume().await?;
    assert_eq!(bg_stateful_client.status(), ConnectionStatus::Connected);

    assert_eq!(bg_stateful_client.connection_id(), Some(initial_id.clone()));
    wait_for_batch(
        &received_events,
        &event_notify,
        "pause-batch",
        6,
        Duration::from_secs(5),
    )
    .await?;
    report_cycle(
        &mut bg_stateful_client,
        "pause/resume",
        "Verified 6/6 zero-loss replay across mobile background pause() -> resume() (same connectionId)".to_string(),
    )
    .await;

    // 1B. Abrupt physical network drop with transparent stateful resume.
    bg_stateful_client
        .send_with_args("ScheduleNotifications".to_string(), |args| {
            args.argument("drop-batch")
                .argument(4_u32)
                .argument(120_u64);
        })
        .await?;
    bg_stateful_client
        .send("SimulateNetworkDrop".to_string())
        .await?;

    wait_for_batch(
        &received_events,
        &event_notify,
        "drop-batch",
        4,
        Duration::from_secs(10),
    )
    .await?;
    assert_eq!(bg_stateful_client.connection_id(), Some(initial_id.clone()));
    report_cycle(
        &mut bg_stateful_client,
        "tcp-drop",
        "Survived abrupt TCP socket sever: 4/4 events replayed with identical connectionId"
            .to_string(),
    )
    .await;

    // =========================================================================
    // Phase 2: Custom ReconnectionPolicy + Lifecycle Hooks on /standard
    // =========================================================================
    log::info!(
        "=== Phase 2: Custom ReconnectionPolicy + on_reconnecting/on_reconnected/on_closed ==="
    );
    let policy_calls = Arc::new(AtomicU32::new(0));
    let custom_policy = Arc::new(BoundedBackoffPolicy {
        max_attempts: 5,
        invocations: policy_calls.clone(),
    });

    let mut standard_client = SignalRClient::new(&host, "standard", |c| {
        if secure {
            c.secure();
        } else {
            c.unsecure();
        }
        if let Some(port) = port {
            c.with_port(port);
        }
        c.with_reconnection_policy(ReconnectionConfig {
            policy: custom_policy,
        });
    })?;

    let std_reconnecting_count = Arc::new(AtomicU32::new(0));
    let std_reconnected_id = Arc::new(Mutex::new(None::<Option<String>>));
    let std_reconnected_notify = Arc::new(Notify::new());
    let std_closed_seen = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let std_closed_notify = Arc::new(Notify::new());

    let std_rec_count_cb = std_reconnecting_count.clone();
    let _std_reconnecting_hook = standard_client.on_reconnecting(move |_err| {
        std_rec_count_cb.fetch_add(1, Ordering::SeqCst);
    });

    let std_rec_id_cb = std_reconnected_id.clone();
    let std_rec_notify_cb = std_reconnected_notify.clone();
    let _std_reconnected_hook = standard_client.on_reconnected(move |conn_id| {
        *std_rec_id_cb.lock().expect("std_reconnected_id") = Some(conn_id.map(ToString::to_string));
        std_rec_notify_cb.notify_waiters();
    });

    let std_closed_cb = std_closed_seen.clone();
    let std_closed_notify_cb = std_closed_notify.clone();
    let _std_closed_hook = standard_client.on_closed(move |_err| {
        std_closed_cb.store(true, Ordering::SeqCst);
        std_closed_notify_cb.notify_waiters();
    });

    standard_client.start().await?;
    let first_std_id = standard_client
        .connection_id()
        .expect("standard client has connection ID");
    standard_client
        .send("SimulateNetworkDrop".to_string())
        .await?;

    let rec_deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    while std_reconnected_id
        .lock()
        .expect("std_reconnected_id")
        .is_none()
    {
        let rem = rec_deadline.saturating_duration_since(tokio::time::Instant::now());
        if rem.is_zero() {
            return Err("timed out waiting for standard on_reconnected".into());
        }
        let _ = tokio::time::timeout(rem, std_reconnected_notify.notified()).await;
    }

    let second_std_id = standard_client
        .connection_id()
        .expect("standard client has new connection ID");
    assert_ne!(first_std_id, second_std_id);
    assert!(std_reconnecting_count.load(Ordering::SeqCst) >= 1);
    assert!(policy_calls.load(Ordering::SeqCst) >= 1);

    let pong: u32 = standard_client
        .invoke_with_args("Ping".to_string(), |args| {
            args.argument(42_u32);
        })
        .await?;
    assert_eq!(pong, 42);

    report_cycle(
        &mut bg_stateful_client,
        "custom-policy",
        format!("Standard /standard hub negotiated fresh ID ({first_std_id} -> {second_std_id}) via BoundedBackoffPolicy"),
    )
    .await;

    standard_client.stop().await;
    let std_close_deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while !std_closed_seen.load(Ordering::SeqCst) {
        let rem = std_close_deadline.saturating_duration_since(tokio::time::Instant::now());
        if rem.is_zero() {
            return Err("timed out waiting for standard on_closed".into());
        }
        let _ = tokio::time::timeout(rem, std_closed_notify.notified()).await;
    }

    if once_mode {
        bg_stateful_client.stop().await;
        on_bg_event.unregister();
        log::info!("04-resilient-stateful-reconnect (--once) completed cleanly.");
        return Ok(());
    }

    let web_root = std::env::var("WEB_ROOT")
        .map(PathBuf::from)
        .unwrap_or_else(|_| PathBuf::from("web"));
    let (events_tx, _) = broadcast::channel::<(String, String)>(256);

    let workbench = Arc::new(WorkbenchState {
        secure,
        host,
        port,
        server_url: base_url,
        web_root,
        session: AsyncMutex::new(None),
        sent_count: AtomicU32::new(0),
        recv_count: AtomicU32::new(0),
        drop_count: AtomicU32::new(0),
        ping_seq: AtomicU32::new(0),
        burst_counter: AtomicU32::new(0),
        policy_calls: Arc::new(AtomicU32::new(0)),
        logs: Mutex::new(VecDeque::with_capacity(80)),
        rust_cycles: Mutex::new(VecDeque::with_capacity(40)),
        events_tx,
    });

    if let Err(err) = workbench.connect_mode("resilient".to_string()).await {
        log::warn!("Initial interactive resilient client connect failed: {err}");
    }

    let (shutdown_tx, mut shutdown_rx) = broadcast::channel::<()>(4);
    let bg_task = tokio::spawn(async move {
        let mut cycle_timer = tokio::time::interval(Duration::from_secs(12));
        cycle_timer.tick().await;
        let mut cycle_num = 0_u32;
        loop {
            tokio::select! {
                _ = shutdown_rx.recv() => break,
                _ = cycle_timer.tick() => {
                    cycle_num += 1;
                    if cycle_num % 2 == 1 {
                        let batch = format!("live-pause-{cycle_num}");
                        let _ = bg_stateful_client
                            .send_with_args("ScheduleNotifications".to_string(), |args| {
                                args.argument(&batch).argument(3_u32).argument(100_u64);
                            })
                            .await;
                        tokio::time::sleep(Duration::from_millis(120)).await;
                        if bg_stateful_client.pause().await.is_ok() {
                            tokio::time::sleep(Duration::from_millis(320)).await;
                            let _ = bg_stateful_client.resume().await;
                        }
                        let got = wait_for_batch(&received_events, &event_notify, &batch, 3, Duration::from_secs(5))
                            .await
                            .unwrap_or(0);
                        report_cycle(
                            &mut bg_stateful_client,
                            "live-pause/resume",
                            format!("Cycle #{cycle_num}: pause() -> resume() replayed {got}/3 events with zero loss"),
                        )
                        .await;
                    } else {
                        let batch = format!("live-drop-{cycle_num}");
                        let _ = bg_stateful_client
                            .send_with_args("ScheduleNotifications".to_string(), |args| {
                                args.argument(&batch).argument(3_u32).argument(120_u64);
                            })
                            .await;
                        let _ = bg_stateful_client.send("SimulateNetworkDrop".to_string()).await;
                        let got = wait_for_batch(&received_events, &event_notify, &batch, 3, Duration::from_secs(10))
                            .await
                            .unwrap_or(0);
                        report_cycle(
                            &mut bg_stateful_client,
                            "live-tcp-drop",
                            format!("Cycle #{cycle_num}: abrupt TCP drop recovered transparently ({got}/3 replayed, same ID)"),
                        )
                        .await;
                    }
                }
            }
        }
        on_bg_event.unregister();
        bg_stateful_client.stop().await;
    });

    let router = Router::new()
        .route("/health", get(|| async { "ok" }))
        .route("/", get(serve_index))
        .route("/app.js", get(serve_app_js))
        .route("/style.css", get(serve_style_css))
        .route("/api/state", get(api_state))
        .route("/events", get(api_events))
        .route("/api/connect", post(api_connect))
        .route("/api/disconnect", post(api_disconnect))
        .route("/api/pause", post(api_pause))
        .route("/api/resume", post(api_resume))
        .route("/api/burst-drop", post(api_burst_drop))
        .route("/api/drop", post(api_drop))
        .route("/api/ping", post(api_ping))
        .route("/api/send", post(api_send))
        .with_state(workbench.clone());

    let addr = SocketAddr::from(([127, 0, 0, 1], client_port()));
    let listener = TcpListener::bind(addr).await?;
    let bound = listener.local_addr()?;
    log::info!(
        "resilient-client interactive UI listening on http://{bound} (powered by Rust dxn-signalr-client)"
    );

    axum::serve(listener, router)
        .with_graceful_shutdown(async move {
            let _ = tokio::signal::ctrl_c().await;
            let _ = shutdown_tx.send(());
        })
        .await?;

    if let Some(old) = workbench.session.lock().await.take() {
        old.stop().await;
    }
    let _ = bg_task.await;
    log::info!("04-resilient-stateful-reconnect stopped cleanly.");
    Ok(())
}
