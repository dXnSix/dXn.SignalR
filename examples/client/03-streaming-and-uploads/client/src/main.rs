use std::{
    collections::VecDeque,
    convert::Infallible,
    net::SocketAddr,
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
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
use dxn_signalr_client::{CallbackHandler, InvocationContext, SignalRClient};
use futures::{channel::mpsc, SinkExt, Stream, StreamExt};
use serde::{Deserialize, Serialize};
use tokio::{
    net::TcpListener,
    sync::{broadcast, oneshot, Mutex as AsyncMutex},
};

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
struct PriceTick {
    symbol: String,
    sequence: u32,
    price: f64,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
struct SensorReading {
    sequence: u32,
    temperature_c: f64,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
struct UploadSummary {
    sensor_id: String,
    count: u32,
    min_c: f64,
    max_c: f64,
    average_c: f64,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
struct OrderProposal {
    order_id: String,
    symbol: String,
    quantity: u32,
    limit_price: f64,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
struct ApprovalDecision {
    order_id: String,
    approved: bool,
    reason: String,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
struct HubActivity {
    kind: String,
    detail: String,
}

struct PendingApproval {
    proposal: OrderProposal,
    tx: oneshot::Sender<ApprovalDecision>,
}

struct ConsoleState {
    interactive_client: SignalRClient,
    server_url: String,
    web_root: PathBuf,
    stream_cancel: AsyncMutex<Option<oneshot::Sender<()>>>,
    pending_approval: Mutex<Option<PendingApproval>>,
    activity: Mutex<VecDeque<HubActivity>>,
    events_tx: broadcast::Sender<(String, String)>,
}

impl ConsoleState {
    fn emit(&self, name: &str, payload: &impl Serialize) {
        if let Ok(json) = serde_json::to_string(payload) {
            let _ = self.events_tx.send((name.to_string(), json));
        }
    }

    fn record_activity(&self, kind: &str, detail: String) {
        let ev = HubActivity {
            kind: kind.to_string(),
            detail,
        };
        {
            let mut guard = self.activity.lock().expect("activity lock");
            guard.push_front(ev.clone());
            while guard.len() > 60 {
                guard.pop_back();
            }
        }
        self.emit("activity", &ev);
    }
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

async fn connect_streaming(
    secure: bool,
    host: &str,
    port: Option<i32>,
) -> Result<SignalRClient, dxn_signalr_client::Error> {
    SignalRClient::connect_with(host, "streaming", |c| {
        if secure {
            c.secure();
        } else {
            c.unsecure();
        }
        if let Some(port) = port {
            c.with_port(port);
        }
    })
    .await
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

async fn serve_index(State(state): State<Arc<ConsoleState>>) -> Response {
    serve_file(state.web_root.join("index.html")).await
}

async fn serve_app_js(State(state): State<Arc<ConsoleState>>) -> Response {
    serve_file(state.web_root.join("app.js")).await
}

async fn serve_style_css(State(state): State<Arc<ConsoleState>>) -> Response {
    serve_file(state.web_root.join("style.css")).await
}

async fn api_state(State(state): State<Arc<ConsoleState>>) -> Json<serde_json::Value> {
    let mut client = state.interactive_client.clone();
    let canceled_count = client
        .invoke::<u32>("CanceledStreamCount".to_string())
        .await
        .unwrap_or(0);
    let has_worker = client
        .invoke::<bool>("HasRustWorker".to_string())
        .await
        .unwrap_or(false);
    let stream_active = state.stream_cancel.lock().await.is_some();
    let pending_proposal = state
        .pending_approval
        .lock()
        .expect("pending_approval lock")
        .as_ref()
        .map(|p| p.proposal.clone());
    let activity: Vec<HubActivity> = state
        .activity
        .lock()
        .expect("activity lock")
        .iter()
        .cloned()
        .collect();

    Json(serde_json::json!({
        "connected": true,
        "connectionId": state.interactive_client.connection_id(),
        "serverUrl": state.server_url,
        "canceledCount": canceled_count,
        "hasRustWorker": has_worker,
        "streamActive": stream_active,
        "pendingApproval": pending_proposal,
        "activity": activity,
    }))
}

async fn api_events(
    State(state): State<Arc<ConsoleState>>,
) -> Sse<impl Stream<Item = Result<Event, Infallible>>> {
    let rx = state.events_tx.subscribe();
    let stream = futures::stream::unfold(rx, |mut rx| async move {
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
struct StartStreamRequest {
    symbol: Option<String>,
    max_ticks: Option<u32>,
    interval_ms: Option<u64>,
}

async fn api_stream_start(
    State(state): State<Arc<ConsoleState>>,
    Json(req): Json<StartStreamRequest>,
) -> Json<serde_json::Value> {
    if let Some(prev_cancel) = state.stream_cancel.lock().await.take() {
        let _ = prev_cancel.send(());
    }

    let symbol = req.symbol.unwrap_or_else(|| "DXN".to_string());
    let max_ticks = req.max_ticks.unwrap_or(40).clamp(5, 200);
    let interval_ms = req.interval_ms.unwrap_or(250).clamp(50, 1500);

    let (cancel_tx, mut cancel_rx) = oneshot::channel::<()>();
    *state.stream_cancel.lock().await = Some(cancel_tx);

    state.record_activity(
        "stream",
        format!("Rust client started enumerate_with_args('StreamLivePrices', {symbol}, max={max_ticks}, {interval_ms}ms)"),
    );

    let task_state = state.clone();
    let task_symbol = symbol.clone();
    tokio::spawn(async move {
        let mut client = task_state.interactive_client.clone();
        let mut ticks = client
            .enumerate_with_args::<PriceTick, _>("StreamLivePrices".to_string(), |args| {
                args.argument(&task_symbol)
                    .argument(max_ticks)
                    .argument(interval_ms);
            })
            .await;

        let mut canceled = false;
        loop {
            tokio::select! {
                _ = &mut cancel_rx => {
                    canceled = true;
                    break;
                }
                maybe_tick = ticks.next() => {
                    match maybe_tick {
                        Some(tick) => {
                            task_state.emit("tick", &serde_json::json!({
                                "symbol": tick.symbol,
                                "sequence": tick.sequence,
                                "price": tick.price,
                                "maxTicks": max_ticks,
                            }));
                        }
                        None => break,
                    }
                }
            }
        }
        // Dropping `ticks` sends CancelInvocation when canceled early.
        drop(ticks);
        *task_state.stream_cancel.lock().await = None;

        if canceled {
            task_state.record_activity(
                "cancel",
                format!("Dropped Rust ManualStream for {task_symbol} -> sent CancelInvocation"),
            );
            tokio::time::sleep(Duration::from_millis(220)).await;
        } else {
            task_state.record_activity(
                "stream",
                format!("StreamLivePrices({task_symbol}) completed normally."),
            );
        }

        let canceled_count = client
            .invoke::<u32>("CanceledStreamCount".to_string())
            .await
            .unwrap_or(0);
        task_state.emit(
            "stream_done",
            &serde_json::json!({
                "canceled": canceled,
                "canceledCount": canceled_count,
            }),
        );
    });

    Json(serde_json::json!({
        "ok": true,
        "symbol": symbol,
        "maxTicks": max_ticks,
        "intervalMs": interval_ms,
    }))
}

async fn api_stream_cancel(State(state): State<Arc<ConsoleState>>) -> Json<serde_json::Value> {
    let was_active = if let Some(tx) = state.stream_cancel.lock().await.take() {
        let _ = tx.send(());
        true
    } else {
        false
    };
    Json(serde_json::json!({ "ok": true, "canceled": was_active }))
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct UploadRequest {
    sensor_id: Option<String>,
    count: Option<u32>,
    delay_ms: Option<u64>,
}

async fn api_upload(
    State(state): State<Arc<ConsoleState>>,
    Json(req): Json<UploadRequest>,
) -> Response {
    let sensor_id = req
        .sensor_id
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| "rust-thermo-01".to_string());
    let total = req.count.unwrap_or(10).clamp(2, 50);
    let delay_ms = req.delay_ms.unwrap_or(160).clamp(40, 600);

    let (mut upload_tx, upload_rx) = mpsc::channel::<SensorReading>(4);
    let progress_state = state.clone();
    let producer = tokio::spawn(async move {
        for i in 1..=total {
            let wave = (f64::from(i) * 0.7).sin() * 4.5;
            let temp = ((20.5 + wave + f64::from(i % 3) * 0.4) * 100.0).round() / 100.0;
            let reading = SensorReading {
                sequence: i,
                temperature_c: temp,
            };
            if upload_tx.send(reading).await.is_err() {
                break;
            }
            progress_state.emit(
                "upload_progress",
                &serde_json::json!({
                    "sent": i,
                    "total": total,
                    "temperatureC": temp,
                }),
            );
            tokio::time::sleep(Duration::from_millis(delay_ms)).await;
        }
    });

    let mut client = state.interactive_client.clone();
    let result = client
        .invoke_with_args::<UploadSummary, _>("UploadReadings".to_string(), |args| {
            args.argument(&sensor_id).stream(upload_rx);
        })
        .await;
    let _ = producer.await;

    match result {
        Ok(summary) => Json(serde_json::json!({ "ok": true, "summary": summary })).into_response(),
        Err(err) => (
            StatusCode::BAD_GATEWAY,
            Json(serde_json::json!({ "ok": false, "error": err.to_string() })),
        )
            .into_response(),
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ApprovalRequest {
    order_id: Option<String>,
    symbol: Option<String>,
    quantity: Option<u32>,
    limit_price: Option<f64>,
    mode: Option<String>,
}

async fn api_request_approval(
    State(state): State<Arc<ConsoleState>>,
    Json(req): Json<ApprovalRequest>,
) -> Response {
    let proposal = OrderProposal {
        order_id: req
            .order_id
            .filter(|s| !s.trim().is_empty())
            .unwrap_or_else(|| "ORD-2042".to_string()),
        symbol: req
            .symbol
            .filter(|s| !s.trim().is_empty())
            .unwrap_or_else(|| "DXN".to_string()),
        quantity: req.quantity.unwrap_or(40).max(1),
        limit_price: req.limit_price.unwrap_or(148.5).max(1.0),
    };

    let hub_method = if req.mode.as_deref() == Some("auto") {
        "RequestRustOrderApproval"
    } else {
        "RequestOrderApproval"
    };

    let mut client = state.interactive_client.clone();
    match client
        .invoke_with_args::<ApprovalDecision, _>(hub_method.to_string(), |args| {
            args.argument(&proposal);
        })
        .await
    {
        Ok(decision) => Json(serde_json::json!({
            "ok": true,
            "mode": if hub_method == "RequestRustOrderApproval" { "auto-risk-worker" } else { "interactive-rust-client" },
            "decision": decision,
        }))
        .into_response(),
        Err(err) => (
            StatusCode::BAD_GATEWAY,
            Json(serde_json::json!({ "ok": false, "error": err.to_string() })),
        )
            .into_response(),
    }
}

#[derive(Deserialize)]
struct DecideRequest {
    approved: bool,
    reason: Option<String>,
}

async fn api_decide_approval(
    State(state): State<Arc<ConsoleState>>,
    Json(req): Json<DecideRequest>,
) -> Response {
    let pending = state
        .pending_approval
        .lock()
        .expect("pending_approval lock")
        .take();
    let Some(pending) = pending else {
        return (
            StatusCode::CONFLICT,
            Json(serde_json::json!({ "ok": false, "error": "No pending ApproveOrder request." })),
        )
            .into_response();
    };
    let decision = ApprovalDecision {
        order_id: pending.proposal.order_id.clone(),
        approved: req.approved,
        reason: req
            .reason
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| {
                if req.approved {
                    "Approved interactively via Rust dxn-signalr-client ctx.complete()".to_string()
                } else {
                    "Rejected interactively via Rust dxn-signalr-client ctx.complete()".to_string()
                }
            }),
    };
    let _ = pending.tx.send(decision.clone());
    Json(serde_json::json!({ "ok": true, "decision": decision })).into_response()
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

    log::info!("Connecting streaming client to {base_url}/streaming");
    let mut worker_client = connect_streaming(secure, &host, port).await?;

    // 1. Server-to-client streaming (`enumerate_with_args`) with early cancellation.
    log::info!("--- 1. Server-to-client streaming with early cancellation ---");
    let mut ticks = worker_client
        .enumerate_with_args::<PriceTick, _>("StreamPrices".to_string(), |args| {
            args.argument("DXN").argument(100_u32);
        })
        .await;

    let mut received_ticks = 0_u32;
    while let Some(tick) = ticks.next().await {
        received_ticks += 1;
        log::info!(
            "[PriceTick #{received_ticks}] {} seq={} price={:.2}",
            tick.symbol,
            tick.sequence,
            tick.price
        );
        if received_ticks == 5 {
            log::info!("Dropping ManualStream early after 5 ticks to send CancelInvocation.");
            break;
        }
    }
    drop(ticks);
    assert_eq!(received_ticks, 5);

    tokio::time::sleep(Duration::from_millis(200)).await;
    let canceled_count: u32 = worker_client
        .invoke("CanceledStreamCount".to_string())
        .await?;
    log::info!("Server recorded {canceled_count} canceled stream(s).");
    assert!(
        canceled_count >= 1,
        "expected server to observe stream cancellation"
    );

    // 2. Client-to-server bounded upload stream (`ArgumentConfiguration::stream`).
    log::info!("--- 2. Client-to-server bounded upload stream ---");
    let (mut upload_tx, upload_rx) = mpsc::channel::<SensorReading>(4);
    let producer = tokio::spawn(async move {
        let temps = [21.4, 22.1, 23.8, 22.9, 24.5, 23.2];
        for (idx, temp) in temps.into_iter().enumerate() {
            let reading = SensorReading {
                sequence: (idx + 1) as u32,
                temperature_c: temp,
            };
            if upload_tx.send(reading).await.is_err() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    });

    let summary: UploadSummary = worker_client
        .invoke_with_args("UploadReadings".to_string(), |args| {
            args.argument("rust-lab-sensor").stream(upload_rx);
        })
        .await?;
    producer.await?;

    log::info!(
        "Upload summary for '{}': count={} min={:.1} C max={:.1} C avg={:.2} C",
        summary.sensor_id,
        summary.count,
        summary.min_c,
        summary.max_c,
        summary.average_c
    );
    assert_eq!(summary.count, 6);

    // 3. Bidirectional server-to-client `ClientResult` callback on auto risk worker.
    log::info!("--- 3. Bidirectional server-to-client ClientResult ---");
    let on_worker_approve = worker_client.register("ApproveOrder", |mut ctx| {
        if !ctx.expects_result() {
            return;
        }
        let proposal = ctx.argument::<OrderProposal>(0);
        InvocationContext::spawn(async move {
            match proposal {
                Ok(order) => {
                    let approved = order.quantity <= 100 && order.limit_price <= 200.0;
                    let decision = ApprovalDecision {
                        order_id: order.order_id.clone(),
                        approved,
                        reason: if approved {
                            "Auto-approved by Rust risk worker (qty <= 100 & price <= $200)"
                                .to_string()
                        } else {
                            "Rejected by Rust risk worker limit (qty > 100 or price > $200)"
                                .to_string()
                        },
                    };
                    if let Err(err) = ctx.complete(decision).await {
                        log::error!("Failed to send ClientResult completion: {err}");
                    }
                }
                Err(err) => {
                    let _ = ctx.fail(format!("Invalid OrderProposal: {err}")).await;
                }
            }
        });
    });

    let approved_order: ApprovalDecision = worker_client
        .invoke_with_args("RequestOrderApproval".to_string(), |args| {
            args.argument(OrderProposal {
                order_id: "ORD-1001".to_string(),
                symbol: "DXN".to_string(),
                quantity: 25,
                limit_price: 145.0,
            });
        })
        .await?;
    assert!(approved_order.approved);

    let rejected_order: ApprovalDecision = worker_client
        .invoke_with_args("RequestOrderApproval".to_string(), |args| {
            args.argument(OrderProposal {
                order_id: "ORD-1002".to_string(),
                symbol: "DXN".to_string(),
                quantity: 500,
                limit_price: 250.0,
            });
        })
        .await?;
    assert!(!rejected_order.approved);

    if once_mode {
        on_worker_approve.unregister();
        worker_client.stop().await;
        log::info!("03-streaming-and-uploads (--once) completed cleanly.");
        return Ok(());
    }

    worker_client
        .invoke::<()>("RegisterRiskWorker".to_string())
        .await?;

    // Second live Rust dxn-signalr-client dedicated to interactive UI operations & operator ClientResult decisions.
    let mut interactive_client = connect_streaming(secure, &host, port).await?;
    let web_root = std::env::var("WEB_ROOT")
        .map(PathBuf::from)
        .unwrap_or_else(|_| PathBuf::from("web"));
    let (events_tx, _) = broadcast::channel::<(String, String)>(256);

    let console_state = Arc::new(ConsoleState {
        interactive_client: interactive_client.clone(),
        server_url: base_url,
        web_root,
        stream_cancel: AsyncMutex::new(None),
        pending_approval: Mutex::new(None),
        activity: Mutex::new(VecDeque::with_capacity(64)),
        events_tx,
    });

    // Register HubActivity callback on interactive_client so server events stream to UI via SSE.
    let act_state = console_state.clone();
    let on_activity =
        interactive_client.register_typed("HubActivity", move |_ctx, (ev,): (HubActivity,)| {
            act_state.record_activity(&ev.kind, ev.detail);
        });

    // Register interactive ApproveOrder ClientResult callback on interactive_client!
    let approve_state = console_state.clone();
    let on_interactive_approve = interactive_client.register("ApproveOrder", move |mut ctx| {
        if !ctx.expects_result() {
            return;
        }
        let proposal = ctx.argument::<OrderProposal>(0);
        let state = approve_state.clone();
        InvocationContext::spawn(async move {
            match proposal {
                Ok(order) => {
                    let (tx, rx) = oneshot::channel::<ApprovalDecision>();
                    {
                        let mut guard = state
                            .pending_approval
                            .lock()
                            .expect("pending_approval lock");
                        *guard = Some(PendingApproval {
                            proposal: order.clone(),
                            tx,
                        });
                    }
                    state.record_activity(
                        "client-result",
                        format!(
                            "Server invoked ApproveOrder({}) on Rust dxn-signalr-client — awaiting operator decision...",
                            order.order_id
                        ),
                    );
                    state.emit("approval_request", &order);
                    match tokio::time::timeout(Duration::from_secs(120), rx).await {
                        Ok(Ok(decision)) => {
                            let _ = ctx.complete(decision).await;
                        }
                        _ => {
                            let _ = ctx
                                .fail("Operator did not respond before timeout".to_string())
                                .await;
                        }
                    }
                }
                Err(err) => {
                    let _ = ctx.fail(format!("Invalid OrderProposal: {err}")).await;
                }
            }
        });
    });

    let (shutdown_tx, mut shutdown_rx) = broadcast::channel::<()>(4);
    let periodic_client = worker_client.clone();
    let periodic_task = tokio::spawn(async move {
        let mut client = periodic_client;
        let mut periodic = tokio::time::interval(Duration::from_secs(15));
        periodic.tick().await;
        let mut cycle = 0_u32;
        loop {
            tokio::select! {
                _ = shutdown_rx.recv() => break,
                _ = periodic.tick() => {
                    cycle += 1;
                    let (mut tx, rx) = mpsc::channel::<SensorReading>(4);
                    let base_temp = 20.5 + f64::from(cycle % 6);
                    let prod = tokio::spawn(async move {
                        for i in 1..=4_u32 {
                            let _ = tx
                                .send(SensorReading {
                                    sequence: i,
                                    temperature_c: base_temp + f64::from(i) * 0.4,
                                })
                                .await;
                            tokio::time::sleep(Duration::from_millis(60)).await;
                        }
                    });
                    let sensor_name = format!("rust-periodic-{cycle:02}");
                    let _ = client
                        .invoke_with_args::<UploadSummary, _>("UploadReadings".to_string(), |args| {
                            args.argument(&sensor_name).stream(rx);
                        })
                        .await;
                    let _ = prod.await;
                }
            }
        }
    });

    let router = Router::new()
        .route("/health", get(|| async { "ok" }))
        .route("/", get(serve_index))
        .route("/app.js", get(serve_app_js))
        .route("/style.css", get(serve_style_css))
        .route("/api/state", get(api_state))
        .route("/events", get(api_events))
        .route("/api/stream/start", post(api_stream_start))
        .route("/api/stream/cancel", post(api_stream_cancel))
        .route("/api/upload", post(api_upload))
        .route("/api/approval/request", post(api_request_approval))
        .route("/api/approval/decide", post(api_decide_approval))
        .with_state(console_state.clone());

    let addr = SocketAddr::from(([127, 0, 0, 1], client_port()));
    let listener = TcpListener::bind(addr).await?;
    let bound = listener.local_addr()?;
    log::info!(
        "streaming-client interactive UI listening on http://{bound} (powered by Rust dxn-signalr-client)"
    );

    axum::serve(listener, router)
        .with_graceful_shutdown(async move {
            let _ = tokio::signal::ctrl_c().await;
            let _ = shutdown_tx.send(());
        })
        .await?;

    let _ = periodic_task.await;
    on_interactive_approve.unregister();
    on_activity.unregister();
    on_worker_approve.unregister();
    interactive_client.stop().await;
    worker_client.stop().await;
    log::info!("03-streaming-and-uploads stopped cleanly.");
    Ok(())
}
