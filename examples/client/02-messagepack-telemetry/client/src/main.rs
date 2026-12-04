use std::{
    collections::VecDeque,
    convert::Infallible,
    net::SocketAddr,
    path::{Path, PathBuf},
    sync::{
        atomic::{AtomicU64, AtomicUsize, Ordering},
        Arc, Mutex,
    },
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
use futures_util::Stream;
use serde::{Deserialize, Serialize};
use tokio::{
    net::TcpListener,
    sync::{broadcast, Notify},
};

/// PascalCase struct matching ASP.NET Core / .NET MessagePack serialization defaults.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "PascalCase")]
struct TelemetrySample {
    device_id: String,
    sequence: u64,
    cpu_percent: f64,
    memory_mb: u32,
    tags: Vec<String>,
}

/// camelCase summary returned by the hub.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
struct BatchSummary {
    accepted_count: u32,
    average_cpu: f64,
    peak_cpu: f64,
    total_ingested: u64,
}

/// camelCase live alert pushed by the hub.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
struct MetricAlert {
    device_id: String,
    sequence: u64,
    cpu_percent: f64,
    severity: String,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
struct ServerStats {
    total_samples: u64,
    total_alerts: u64,
    alert_threshold: f64,
    protocol: String,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
struct TelemetryUpdate {
    sample: TelemetrySample,
    total_samples: u64,
    total_alerts: u64,
    alert_threshold: f64,
}

struct DashboardState {
    client: SignalRClient,
    server_url: String,
    web_root: PathBuf,
    seq: AtomicU64,
    total_samples: AtomicU64,
    total_alerts: AtomicU64,
    alert_threshold: Mutex<f64>,
    protocol: Mutex<String>,
    recent_samples: Mutex<VecDeque<TelemetrySample>>,
    recent_alerts: Mutex<VecDeque<MetricAlert>>,
    events_tx: broadcast::Sender<(String, String)>,
}

impl DashboardState {
    fn emit(&self, name: &str, payload: &impl Serialize) {
        if let Ok(json) = serde_json::to_string(payload) {
            let _ = self.events_tx.send((name.to_string(), json));
        }
    }

    fn next_seq(&self) -> u64 {
        self.seq.fetch_add(1, Ordering::SeqCst) + 1
    }

    fn record_sample(&self, sample: TelemetrySample) {
        let mut guard = self.recent_samples.lock().expect("recent_samples lock");
        guard.push_back(sample);
        while guard.len() > 60 {
            guard.pop_front();
        }
    }

    fn record_alert(&self, alert: MetricAlert) {
        let mut guard = self.recent_alerts.lock().expect("recent_alerts lock");
        guard.push_front(alert);
        while guard.len() > 30 {
            guard.pop_back();
        }
    }

    fn set_threshold(&self, val: f64) {
        *self.alert_threshold.lock().expect("threshold lock") = val;
    }

    fn threshold(&self) -> f64 {
        *self.alert_threshold.lock().expect("threshold lock")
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

async fn serve_index(State(state): State<Arc<DashboardState>>) -> Response {
    serve_file(state.web_root.join("index.html")).await
}

async fn serve_app_js(State(state): State<Arc<DashboardState>>) -> Response {
    serve_file(state.web_root.join("app.js")).await
}

async fn serve_style_css(State(state): State<Arc<DashboardState>>) -> Response {
    serve_file(state.web_root.join("style.css")).await
}

async fn api_state(State(state): State<Arc<DashboardState>>) -> Json<serde_json::Value> {
    let recent_samples: Vec<TelemetrySample> = state
        .recent_samples
        .lock()
        .expect("recent_samples lock")
        .iter()
        .cloned()
        .collect();
    let recent_alerts: Vec<MetricAlert> = state
        .recent_alerts
        .lock()
        .expect("recent_alerts lock")
        .iter()
        .cloned()
        .collect();
    let protocol = state.protocol.lock().expect("protocol lock").clone();
    Json(serde_json::json!({
        "connected": true,
        "connectionId": state.client.connection_id(),
        "protocol": protocol,
        "serverUrl": state.server_url,
        "totalSamples": state.total_samples.load(Ordering::SeqCst),
        "totalAlerts": state.total_alerts.load(Ordering::SeqCst),
        "alertThreshold": state.threshold(),
        "recentSamples": recent_samples,
        "recentAlerts": recent_alerts,
    }))
}

async fn api_events(
    State(state): State<Arc<DashboardState>>,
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
struct BatchRequest {
    count: Option<usize>,
    include_spike: Option<bool>,
}

async fn api_ingest_batch(
    State(state): State<Arc<DashboardState>>,
    Json(req): Json<BatchRequest>,
) -> Response {
    let count = req.count.unwrap_or(15).clamp(1, 100);
    let include_spike = req.include_spike.unwrap_or(true);
    let mut batch = Vec::with_capacity(count);
    for i in 0..count {
        let seq = state.next_seq();
        let is_spike = include_spike && i + 1 == count;
        let cpu = if is_spike {
            96.4
        } else {
            ((32.0 + ((seq * 11) % 46) as f64) * 10.0).round() / 10.0
        };
        batch.push(TelemetrySample {
            device_id: "rust-ui-batch-node".to_string(),
            sequence: seq,
            cpu_percent: cpu,
            memory_mb: 2048 + (i as u32) * 16,
            tags: vec!["rust-client".to_string(), "msgpack-batch".to_string()],
        });
    }

    let mut client = state.client.clone();
    match client
        .invoke_with_args::<BatchSummary, _>("IngestBatch".to_string(), |args| {
            args.argument(&batch);
        })
        .await
    {
        Ok(summary) => Json(serde_json::json!({ "ok": true, "summary": summary })).into_response(),
        Err(err) => (
            StatusCode::BAD_GATEWAY,
            Json(serde_json::json!({ "ok": false, "error": err.to_string() })),
        )
            .into_response(),
    }
}

#[derive(Deserialize)]
struct ThresholdRequest {
    threshold: f64,
}

async fn api_threshold(
    State(state): State<Arc<DashboardState>>,
    Json(req): Json<ThresholdRequest>,
) -> Response {
    let mut client = state.client.clone();
    match client
        .invoke_with_args::<f64, _>("SetAlertThreshold".to_string(), |args| {
            args.argument(req.threshold);
        })
        .await
    {
        Ok(applied) => {
            state.set_threshold(applied);
            Json(serde_json::json!({ "ok": true, "threshold": applied })).into_response()
        }
        Err(err) => (
            StatusCode::BAD_GATEWAY,
            Json(serde_json::json!({ "ok": false, "error": err.to_string() })),
        )
            .into_response(),
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct PushSampleRequest {
    device_id: Option<String>,
    cpu_percent: Option<f64>,
}

async fn api_push_sample(
    State(state): State<Arc<DashboardState>>,
    Json(req): Json<PushSampleRequest>,
) -> Response {
    let seq = state.next_seq();
    let sample = TelemetrySample {
        device_id: req
            .device_id
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| "rust-probe-01".to_string()),
        sequence: seq,
        cpu_percent: req.cpu_percent.unwrap_or(50.0).clamp(0.0, 100.0),
        memory_mb: 1800,
        tags: vec!["rust-client".to_string(), "live".to_string()],
    };

    let mut client = state.client.clone();
    match client
        .send_with_args("PushSample".to_string(), |args| {
            args.argument(&sample);
        })
        .await
    {
        Ok(()) => Json(serde_json::json!({ "ok": true, "sample": sample })).into_response(),
        Err(err) => (
            StatusCode::BAD_GATEWAY,
            Json(serde_json::json!({ "ok": false, "error": err.to_string() })),
        )
            .into_response(),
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

    log::info!("Connecting MessagePack telemetry client to {base_url}/telemetry");
    let mut client = SignalRClient::new(&host, "telemetry", |c| {
        if secure {
            c.secure();
        } else {
            c.unsecure();
        }
        if let Some(port) = port {
            c.with_port(port);
        }
        c.with_messagepack_protocol();
    })?;

    let web_root = std::env::var("WEB_ROOT")
        .map(PathBuf::from)
        .unwrap_or_else(|_| PathBuf::from("web"));
    let (events_tx, _) = broadcast::channel::<(String, String)>(256);

    let alert_count = Arc::new(AtomicUsize::new(0));
    let alert_notify = Arc::new(Notify::new());

    let dashboard = Arc::new(DashboardState {
        client: client.clone(),
        server_url: base_url.clone(),
        web_root,
        seq: AtomicU64::new(0),
        total_samples: AtomicU64::new(0),
        total_alerts: AtomicU64::new(0),
        alert_threshold: Mutex::new(85.0),
        protocol: Mutex::new("messagepack".to_string()),
        recent_samples: Mutex::new(VecDeque::with_capacity(64)),
        recent_alerts: Mutex::new(VecDeque::with_capacity(32)),
        events_tx,
    });

    let dash_update = dashboard.clone();
    let on_update = client.register_typed(
        "TelemetryUpdate",
        move |_ctx, (update,): (TelemetryUpdate,)| {
            dash_update
                .total_samples
                .store(update.total_samples, Ordering::SeqCst);
            dash_update
                .total_alerts
                .store(update.total_alerts, Ordering::SeqCst);
            dash_update.set_threshold(update.alert_threshold);
            dash_update.record_sample(update.sample.clone());
            dash_update.emit("telemetry", &update);
        },
    );

    let alert_count_cb = alert_count.clone();
    let alert_notify_cb = alert_notify.clone();
    let dash_alert = dashboard.clone();
    let on_alert = client.register_typed("MetricAlert", move |_ctx, (alert,): (MetricAlert,)| {
        let seen = alert_count_cb.fetch_add(1, Ordering::SeqCst) + 1;
        log::info!(
            "[MetricAlert #{seen}] device={} seq={} cpu={:.1}% severity={}",
            alert.device_id,
            alert.sequence,
            alert.cpu_percent,
            alert.severity
        );
        dash_alert.record_alert(alert.clone());
        dash_alert.emit("alert", &alert);
        alert_notify_cb.notify_waiters();
    });

    let dash_thresh = dashboard.clone();
    let on_threshold =
        client.register_typed("ThresholdChanged", move |_ctx, (new_threshold,): (f64,)| {
            log::info!("[ThresholdChanged] Server alert threshold updated to {new_threshold:.1}%");
            dash_thresh.set_threshold(new_threshold);
            dash_thresh.emit(
                "threshold",
                &serde_json::json!({ "threshold": new_threshold }),
            );
        });

    client.start().await?;

    let started = Instant::now();

    // 1. Initial high-throughput batch ingestion over binary MessagePack (`invoke_with_args`).
    for batch_idx in 0..5_u32 {
        let mut batch = Vec::with_capacity(20);
        for item_idx in 0..20_u32 {
            let seq = dashboard.next_seq();
            let cpu_percent = if item_idx == 19 {
                92.5 + f64::from(batch_idx)
            } else {
                35.0 + f64::from((item_idx * 2) % 40)
            };
            batch.push(TelemetrySample {
                device_id: format!("edge-node-{:02}", (batch_idx % 3) + 1),
                sequence: seq,
                cpu_percent,
                memory_mb: 1024 + (item_idx * 32),
                tags: vec!["prod".to_string(), format!("batch-{batch_idx}")],
            });
        }

        let summary: BatchSummary = client
            .invoke_with_args("IngestBatch".to_string(), |args| {
                args.argument(&batch);
            })
            .await?;

        log::info!(
            "Batch {} accepted: count={} avg_cpu={:.1}% peak_cpu={:.1}% total={}",
            batch_idx + 1,
            summary.accepted_count,
            summary.average_cpu,
            summary.peak_cpu,
            summary.total_ingested
        );
    }

    // 2. Fire-and-forget live push samples (`send_with_args`), including one warning & one critical spike.
    for (idx, cpu) in [48.2_f64, 88.4, 97.1].into_iter().enumerate() {
        let seq = dashboard.next_seq();
        client
            .send_with_args("PushSample".to_string(), |args| {
                args.argument(TelemetrySample {
                    device_id: format!("rust-sensor-{:02}", idx + 1),
                    sequence: seq,
                    cpu_percent: cpu,
                    memory_mb: 2048,
                    tags: vec!["live".to_string(), "rust-msgpack".to_string()],
                });
            })
            .await?;
    }

    let expected_alerts = 7_usize;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while alert_count.load(Ordering::SeqCst) < expected_alerts {
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        if remaining.is_zero() {
            break;
        }
        let _ = tokio::time::timeout(remaining, alert_notify.notified()).await;
    }

    let stats: ServerStats = client.invoke("GetStats".to_string()).await?;
    let elapsed = started.elapsed();
    let rate = stats.total_samples as f64 / elapsed.as_secs_f64().max(0.001);

    log::info!(
        "Startup MessagePack benchmark complete: protocol={} samples={} server_alerts={} elapsed={:.1}ms ({:.0} samples/s)",
        stats.protocol,
        stats.total_samples,
        stats.total_alerts,
        elapsed.as_secs_f64() * 1000.0,
        rate
    );

    assert_eq!(
        stats.protocol, "messagepack",
        "expected messagepack protocol"
    );
    assert!(
        stats.total_samples >= 103,
        "expected at least 100 batch + 3 live samples"
    );
    assert!(alert_count.load(Ordering::SeqCst) >= expected_alerts);

    *dashboard.protocol.lock().expect("protocol lock") = stats.protocol.clone();
    dashboard
        .total_samples
        .store(stats.total_samples, Ordering::SeqCst);
    dashboard
        .total_alerts
        .store(stats.total_alerts, Ordering::SeqCst);
    dashboard.set_threshold(stats.alert_threshold);

    if once_mode {
        on_update.unregister();
        on_threshold.unregister();
        on_alert.unregister();
        client.stop().await;
        log::info!("02-messagepack-telemetry (--once) completed cleanly.");
        return Ok(());
    }

    // Seed recent samples from server so the sparkline is rich immediately on load.
    if let Ok(history) = client
        .invoke::<Vec<TelemetrySample>>("GetRecentSamples".to_string())
        .await
    {
        let mut guard = dashboard
            .recent_samples
            .lock()
            .expect("recent_samples lock");
        guard.clear();
        for s in history {
            guard.push_back(s);
        }
    }

    let (shutdown_tx, mut shutdown_rx) = broadcast::channel::<()>(4);
    let sensor_dash = dashboard.clone();
    let sensor_task = tokio::spawn(async move {
        let mut sensor_client = sensor_dash.client.clone();
        let mut ticker = tokio::time::interval(Duration::from_secs(2));
        ticker.tick().await;
        let mut cycle = 0_u64;
        loop {
            tokio::select! {
                _ = shutdown_rx.recv() => break,
                _ = ticker.tick() => {
                    cycle += 1;
                    let seq = sensor_dash.next_seq();
                    let cpu_percent = match cycle % 7 {
                        0 => 95.4,
                        4 => 87.8,
                        n => 34.0 + (n as f64) * 9.5 + ((seq % 5) as f64) * 1.4,
                    };
                    let sample = TelemetrySample {
                        device_id: format!("rust-sensor-{:02}", (cycle % 3) + 1),
                        sequence: seq,
                        cpu_percent: (cpu_percent * 10.0).round() / 10.0,
                        memory_mb: 1536 + ((cycle as u32 * 64) % 1024),
                        tags: vec!["live".to_string(), "msgpack".to_string()],
                    };
                    if let Err(err) = sensor_client
                        .send_with_args("PushSample".to_string(), |args| {
                            args.argument(&sample);
                        })
                        .await
                    {
                        log::warn!("PushSample error: {err}");
                    }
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
        .route("/api/ingest-batch", post(api_ingest_batch))
        .route("/api/threshold", post(api_threshold))
        .route("/api/push-sample", post(api_push_sample))
        .with_state(dashboard.clone());

    let addr = SocketAddr::from(([127, 0, 0, 1], client_port()));
    let listener = TcpListener::bind(addr).await?;
    let bound = listener.local_addr()?;
    log::info!(
        "telemetry-client interactive UI listening on http://{bound} (powered by Rust MessagePack dxn-signalr-client)"
    );

    axum::serve(listener, router)
        .with_graceful_shutdown(async move {
            let _ = tokio::signal::ctrl_c().await;
            let _ = shutdown_tx.send(());
        })
        .await?;

    let _ = sensor_task.await;
    on_update.unregister();
    on_threshold.unregister();
    on_alert.unregister();
    client.stop().await;
    log::info!("02-messagepack-telemetry stopped cleanly.");
    Ok(())
}
