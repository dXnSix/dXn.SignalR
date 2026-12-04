use std::{
    collections::HashMap,
    convert::Infallible,
    net::SocketAddr,
    path::PathBuf,
    sync::{
        atomic::{AtomicU32, AtomicU64, Ordering},
        Arc, Mutex, PoisonError,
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
use dxn_signalr_client::{CallbackHandler, InvocationContext, SignalRClient};
use futures::{
    channel::mpsc as futures_mpsc,
    stream::{self, Stream},
};
use serde::{Deserialize, Serialize};
use tokio::{
    net::TcpListener,
    sync::{broadcast, oneshot},
};

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct TelemetrySample {
    sensor_id: String,
    celsius: f64,
    seq: u32,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct IngestReport {
    sample_count: usize,
    min_celsius: f64,
    max_celsius: f64,
    avg_celsius: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct UploadSummary {
    file_name: String,
    chunk_count: usize,
    total_bytes: usize,
    checksum: u32,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct WorkerAck {
    batch_id: String,
    worker_name: String,
    accepted: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct WorkerHealth {
    worker_name: String,
    healthy: bool,
    queue_depth: u32,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct WorkerInfo {
    connection_id: String,
    worker_name: String,
    kind: String,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
struct ActivityEntry {
    text: String,
    level: String,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
struct PendingApprovalInfo {
    request_id: u64,
    batch_id: String,
    item_count: i64,
}

#[derive(Debug, Clone, Serialize)]
#[serde(tag = "type", rename_all = "camelCase")]
enum UiEvent {
    Activity {
        text: String,
        level: String,
    },
    Workers {
        workers: Vec<WorkerInfo>,
    },
    ApprovalRequest {
        request_id: u64,
        batch_id: String,
        item_count: i64,
    },
    ApprovalResolved {
        request_id: u64,
        batch_id: String,
        accepted: bool,
    },
    TelemetryProgress {
        sent: usize,
        total: usize,
        rate: f64,
    },
    ChunkProgress {
        sent: usize,
        total: usize,
        bytes: usize,
    },
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
struct StateSnapshot {
    connected: bool,
    server_url: String,
    self_worker: WorkerInfo,
    workers: Vec<WorkerInfo>,
    pending_approval: Option<PendingApprovalInfo>,
    activity: Vec<ActivityEntry>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct TelemetryUploadRequest {
    sensor_id: String,
    sample_count: u32,
    delay_ms: u64,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ChunkUploadRequest {
    file_name: String,
    lines: Vec<String>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ConfirmRpcRequest {
    target_connection_id: Option<String>,
    batch_id: String,
    item_count: u32,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct RespondApprovalRequest {
    request_id: u64,
    accepted: bool,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct HealthRpcRequest {
    target_connection_id: Option<String>,
}

struct PendingApprovalEntry {
    info: PendingApprovalInfo,
    tx: oneshot::Sender<bool>,
}

#[derive(Clone)]
struct AppState {
    server_url: String,
    console_client: SignalRClient,
    self_worker: WorkerInfo,
    workers: Arc<Mutex<Vec<WorkerInfo>>>,
    activity: Arc<Mutex<Vec<ActivityEntry>>>,
    pending_approvals: Arc<Mutex<HashMap<u64, PendingApprovalEntry>>>,
    events_tx: broadcast::Sender<UiEvent>,
}

impl AppState {
    fn log_activity(&self, text: impl Into<String>, level: &str) {
        let text = text.into();
        {
            let mut guard = self.activity.lock().unwrap_or_else(PoisonError::into_inner);
            guard.push(ActivityEntry {
                text: text.clone(),
                level: level.to_string(),
            });
            if guard.len() > 80 {
                let excess = guard.len() - 80;
                guard.drain(0..excess);
            }
        }
        let _ = self.events_tx.send(UiEvent::Activity {
            text,
            level: level.to_string(),
        });
    }

    async fn refresh_workers(&self) -> Result<Vec<WorkerInfo>, String> {
        let mut client = self.console_client.clone();
        let workers: Vec<WorkerInfo> = client
            .invoke("ListWorkers".to_string())
            .await
            .map_err(|e| e.to_string())?;
        {
            let mut guard = self.workers.lock().unwrap_or_else(PoisonError::into_inner);
            *guard = workers.clone();
        }
        let _ = self.events_tx.send(UiEvent::Workers {
            workers: workers.clone(),
        });
        Ok(workers)
    }

    fn snapshot(&self) -> StateSnapshot {
        let workers = self
            .workers
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone();
        let activity = self
            .activity
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone();
        let pending_approval = self
            .pending_approvals
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .values()
            .next()
            .map(|entry| entry.info.clone());

        StateSnapshot {
            connected: true,
            server_url: self.server_url.clone(),
            self_worker: self.self_worker.clone(),
            workers,
            pending_approval,
            activity,
        }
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
            StatusCode::OK,
            [
                (header::CONTENT_TYPE, content_type),
                (header::CACHE_CONTROL, "no-store"),
            ],
            bytes,
        )
            .into_response(),
        _ => (StatusCode::NOT_FOUND, "asset not found").into_response(),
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

async fn api_state(State(state): State<AppState>) -> Json<StateSnapshot> {
    let _ = state.refresh_workers().await;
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

async fn api_workers(State(state): State<AppState>) -> Response {
    match state.refresh_workers().await {
        Ok(workers) => Json(serde_json::json!({ "workers": workers })).into_response(),
        Err(err) => (
            StatusCode::BAD_GATEWAY,
            Json(serde_json::json!({ "error": err })),
        )
            .into_response(),
    }
}

async fn api_upload_telemetry(
    State(state): State<AppState>,
    Json(req): Json<TelemetryUploadRequest>,
) -> Response {
    let sensor_id = if req.sensor_id.trim().is_empty() {
        "rust-console-rack-01".to_string()
    } else {
        req.sensor_id.trim().to_string()
    };
    let total = req.sample_count.clamp(1, 100);
    let delay_ms = req.delay_ms.clamp(5, 250);

    let (tx, rx) = futures_mpsc::unbounded::<TelemetrySample>();
    let events_tx = state.events_tx.clone();
    tokio::spawn(async move {
        let started = Instant::now();
        for seq in 1..=total {
            let celsius = ((20.0 + (f64::from(seq) / 4.0).sin() * 3.5 + f64::from(seq % 5) * 0.4)
                * 100.0)
                .round()
                / 100.0;
            let sample = TelemetrySample {
                sensor_id: sensor_id.clone(),
                celsius,
                seq,
            };
            if tx.unbounded_send(sample).is_err() {
                break;
            }
            let elapsed = started.elapsed().as_secs_f64().max(0.001);
            let rate = ((f64::from(seq) / elapsed) * 10.0).round() / 10.0;
            let _ = events_tx.send(UiEvent::TelemetryProgress {
                sent: seq as usize,
                total: total as usize,
                rate,
            });
            tokio::time::sleep(Duration::from_millis(delay_ms)).await;
        }
        drop(tx);
    });

    let mut client = state.console_client.clone();
    match client
        .invoke_with_args::<IngestReport, _>("IngestReadings".to_string(), |args| {
            args.stream(rx);
        })
        .await
    {
        Ok(report) => Json(report).into_response(),
        Err(err) => (
            StatusCode::BAD_GATEWAY,
            Json(serde_json::json!({ "error": err.to_string() })),
        )
            .into_response(),
    }
}

async fn api_upload_chunks(
    State(state): State<AppState>,
    Json(req): Json<ChunkUploadRequest>,
) -> Response {
    let file_name = if req.file_name.trim().is_empty() {
        "telemetry-export.log".to_string()
    } else {
        req.file_name.trim().to_string()
    };
    let lines: Vec<String> = req
        .lines
        .into_iter()
        .filter(|l| !l.is_empty())
        .map(|l| {
            if l.ends_with('\n') {
                l
            } else {
                format!("{l}\n")
            }
        })
        .collect();
    if lines.is_empty() {
        return (
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({ "error": "provide at least one non-empty chunk line" })),
        )
            .into_response();
    }

    let total = lines.len();
    let (tx, rx) = futures_mpsc::unbounded::<String>();
    let events_tx = state.events_tx.clone();
    tokio::spawn(async move {
        let mut bytes = 0usize;
        for (idx, line) in lines.into_iter().enumerate() {
            bytes += line.len();
            if tx.unbounded_send(line).is_err() {
                break;
            }
            let _ = events_tx.send(UiEvent::ChunkProgress {
                sent: idx + 1,
                total,
                bytes,
            });
            tokio::time::sleep(Duration::from_millis(45)).await;
        }
        drop(tx);
    });

    let mut client = state.console_client.clone();
    match client
        .invoke_with_args::<UploadSummary, _>("UploadChunks".to_string(), |args| {
            args.argument(&file_name).stream(rx);
        })
        .await
    {
        Ok(summary) => Json(summary).into_response(),
        Err(err) => (
            StatusCode::BAD_GATEWAY,
            Json(serde_json::json!({ "error": err.to_string() })),
        )
            .into_response(),
    }
}

async fn api_rpc_confirm(
    State(state): State<AppState>,
    Json(req): Json<ConfirmRpcRequest>,
) -> Response {
    let target_id = req
        .target_connection_id
        .filter(|s| !s.trim().is_empty())
        .unwrap_or_else(|| state.self_worker.connection_id.clone());
    let batch_id = if req.batch_id.trim().is_empty() {
        "batch-live-001".to_string()
    } else {
        req.batch_id.trim().to_string()
    };
    let item_count = req.item_count;

    let started = Instant::now();
    let mut client = state.console_client.clone();
    let result: Result<WorkerAck, _> = if target_id == state.self_worker.connection_id {
        client
            .invoke_with_args("DispatchWorkWithConfirmation".to_string(), |args| {
                args.argument(&batch_id).argument(item_count);
            })
            .await
    } else {
        client
            .invoke_with_args("DispatchWorkToWorker".to_string(), |args| {
                args.argument(&target_id)
                    .argument(&batch_id)
                    .argument(item_count);
            })
            .await
    };

    let elapsed_ms = started.elapsed().as_millis() as u64;
    match result {
        Ok(ack) => Json(serde_json::json!({
            "elapsedMs": elapsed_ms,
            "ack": ack
        }))
        .into_response(),
        Err(err) => (
            StatusCode::BAD_GATEWAY,
            Json(serde_json::json!({ "error": err.to_string() })),
        )
            .into_response(),
    }
}

async fn api_rpc_respond(
    State(state): State<AppState>,
    Json(req): Json<RespondApprovalRequest>,
) -> Response {
    let entry = {
        let mut guard = state
            .pending_approvals
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        guard.remove(&req.request_id)
    };
    let Some(pending) = entry else {
        return (
            StatusCode::NOT_FOUND,
            Json(serde_json::json!({ "error": "no pending ConfirmBatch request found" })),
        )
            .into_response();
    };
    let batch_id = pending.info.batch_id.clone();
    let _ = pending.tx.send(req.accepted);
    let _ = state.events_tx.send(UiEvent::ApprovalResolved {
        request_id: req.request_id,
        batch_id: batch_id.clone(),
        accepted: req.accepted,
    });
    Json(serde_json::json!({
        "requestId": req.request_id,
        "batchId": batch_id,
        "accepted": req.accepted
    }))
    .into_response()
}

async fn api_rpc_health(
    State(state): State<AppState>,
    Json(req): Json<HealthRpcRequest>,
) -> Response {
    let target_id = req
        .target_connection_id
        .filter(|s| !s.trim().is_empty())
        .unwrap_or_else(|| state.self_worker.connection_id.clone());

    let started = Instant::now();
    let mut client = state.console_client.clone();
    let result: Result<WorkerHealth, _> = if target_id == state.self_worker.connection_id {
        client.invoke("ProbeWorkerHealth".to_string()).await
    } else {
        client
            .invoke_with_args("ProbeSpecificWorkerHealth".to_string(), |args| {
                args.argument(&target_id);
            })
            .await
    };

    let elapsed_ms = started.elapsed().as_millis() as u64;
    match result {
        Ok(health) => Json(serde_json::json!({
            "elapsedMs": elapsed_ms,
            "health": health
        }))
        .into_response(),
        Err(err) => (
            StatusCode::BAD_GATEWAY,
            Json(serde_json::json!({ "error": err.to_string() })),
        )
            .into_response(),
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
    log::info!("connecting telemetry worker client to {endpoint}/hubs/telemetry");

    // Companion edge-worker-01 client (runs initial verification and stays online in interactive mode).
    let mut edge_client = SignalRClient::new(&host, "hubs/telemetry", move |c| {
        if secure {
            c.secure();
        } else {
            c.unsecure();
        }
        c.with_port(i32::from(port));
    })?;

    let handled_batches = Arc::new(AtomicU32::new(0));
    let batches_ref = handled_batches.clone();
    let confirm_reg = edge_client.register("ConfirmBatch".to_string(), move |mut ctx| {
        assert!(ctx.expects_result(), "ConfirmBatch must expect a result");
        let batch_id: String = ctx.argument(0).unwrap_or_default();
        let item_count: i64 = ctx.argument(1).unwrap_or_default();
        let seq = batches_ref.fetch_add(1, Ordering::SeqCst) + 1;
        log::info!(
            "[edge-worker-01] server asked to confirm batch '{batch_id}' ({item_count} items, total_handled={seq})"
        );
        InvocationContext::spawn(async move {
            let ack = WorkerAck {
                batch_id,
                worker_name: "edge-worker-01".to_string(),
                accepted: item_count > 0,
            };
            if let Err(err) = ctx.complete(ack).await {
                log::error!("failed to return ConfirmBatch result: {err}");
            }
        });
    });

    let queue_ref = handled_batches;
    let health_reg = edge_client.register("HealthCheck".to_string(), move |mut ctx| {
        assert!(ctx.expects_result(), "HealthCheck must expect a result");
        let depth = (queue_ref.load(Ordering::SeqCst) % 5) + 1;
        log::info!("[edge-worker-01] server requested live HealthCheck (queue_depth={depth})");
        InvocationContext::spawn(async move {
            let health = WorkerHealth {
                worker_name: "edge-worker-01".to_string(),
                healthy: true,
                queue_depth: depth,
            };
            if let Err(err) = ctx.complete(health).await {
                log::error!("failed to return HealthCheck result: {err}");
            }
        });
    });

    edge_client.start().await?;

    let registered: WorkerInfo = edge_client
        .invoke_with_args("RegisterWorker".to_string(), |args| {
            args.argument("edge-worker-01").argument("rust");
        })
        .await?;
    log::info!(
        "registered Rust worker '{}' (kind={}, connection_id={})",
        registered.worker_name,
        registered.kind,
        registered.connection_id
    );

    // 1. Client-to-server upload stream of telemetry samples.
    let samples: Vec<TelemetrySample> = (1..=15)
        .map(|seq| TelemetrySample {
            sensor_id: "rack-a-01".to_string(),
            celsius: 20.0 + f64::from(seq) * 0.5,
            seq,
        })
        .collect();
    let report: IngestReport = edge_client
        .invoke_with_args("IngestReadings".to_string(), |args| {
            args.stream(stream::iter(samples));
        })
        .await?;
    assert_eq!(report.sample_count, 15);
    assert!((report.min_celsius - 20.5).abs() < 0.01);
    assert!((report.max_celsius - 27.5).abs() < 0.01);
    assert!((report.avg_celsius - 24.0).abs() < 0.01);

    // 2. Mixed positional argument + upload stream of file chunks.
    let chunks = vec![
        "chunk-01:header\n".to_string(),
        "chunk-02:payload-alpha\n".to_string(),
        "chunk-03:payload-beta\n".to_string(),
        "chunk-04:footer\n".to_string(),
    ];
    let expected_bytes: usize = chunks.iter().map(String::len).sum();
    let summary: UploadSummary = edge_client
        .invoke_with_args("UploadChunks".to_string(), |args| {
            args.argument("sensor-log.txt").stream(stream::iter(chunks));
        })
        .await?;
    assert_eq!(summary.file_name, "sensor-log.txt");
    assert_eq!(summary.chunk_count, 4);
    assert_eq!(summary.total_bytes, expected_bytes);

    // 3. Server-initiated RPC via SingleClientProxy::invoke_core ("ConfirmBatch").
    let ack: WorkerAck = edge_client
        .invoke_with_args("DispatchWorkWithConfirmation".to_string(), |args| {
            args.argument("batch-2026-01").argument(42u32);
        })
        .await?;
    assert_eq!(ack.batch_id, "batch-2026-01");
    assert_eq!(ack.worker_name, "edge-worker-01");
    assert!(ack.accepted);

    // 4. Server-initiated RPC via HubContext::clients().client(id).invoke_core ("HealthCheck").
    let health: WorkerHealth = edge_client.invoke("ProbeWorkerHealth".to_string()).await?;
    assert!(health.healthy);
    assert!(health.queue_depth >= 1);

    log::info!("03-upload-and-client-results live verification PASSED!");

    if once_mode {
        confirm_reg.unregister();
        health_reg.unregister();
        edge_client.stop().await;
        return Ok(());
    }

    // Build interactive console Rust client (`console-worker-rust`) whose ConfirmBatch RPC awaits
    // live Approve/Reject decisions from the browser UI!
    let mut console_client = SignalRClient::new(&host, "hubs/telemetry", move |c| {
        if secure {
            c.secure();
        } else {
            c.unsecure();
        }
        c.with_port(i32::from(port));
    })?;

    let (events_tx, _) = broadcast::channel::<UiEvent>(256);
    let pending_approvals: Arc<Mutex<HashMap<u64, PendingApprovalEntry>>> =
        Arc::new(Mutex::new(HashMap::new()));
    let next_request_id = Arc::new(AtomicU64::new(1));
    let activity: Arc<Mutex<Vec<ActivityEntry>>> = Arc::new(Mutex::new(Vec::new()));
    let workers_cache: Arc<Mutex<Vec<WorkerInfo>>> = Arc::new(Mutex::new(Vec::new()));

    let p_map = pending_approvals.clone();
    let req_seq = next_request_id.clone();
    let ev_tx = events_tx.clone();
    let act_ref = activity.clone();
    let console_confirm_reg = console_client.register("ConfirmBatch".to_string(), move |mut ctx| {
        let batch_id: String = ctx.argument(0).unwrap_or_default();
        let item_count: i64 = ctx.argument(1).unwrap_or_default();
        let request_id = req_seq.fetch_add(1, Ordering::SeqCst);
        let (tx, rx) = oneshot::channel::<bool>();

        {
            let mut guard = p_map.lock().unwrap_or_else(PoisonError::into_inner);
            guard.insert(
                request_id,
                PendingApprovalEntry {
                    info: PendingApprovalInfo {
                        request_id,
                        batch_id: batch_id.clone(),
                        item_count,
                    },
                    tx,
                },
            );
        }
        let notice = format!(
            "Incoming server RPC ConfirmBatch(\"{batch_id}\", {item_count}) on console-worker-rust — awaiting Approve/Reject!"
        );
        {
            let mut guard = act_ref.lock().unwrap_or_else(PoisonError::into_inner);
            guard.push(ActivityEntry {
                text: notice.clone(),
                level: "warn".to_string(),
            });
        }
        let _ = ev_tx.send(UiEvent::Activity {
            text: notice,
            level: "warn".to_string(),
        });
        let _ = ev_tx.send(UiEvent::ApprovalRequest {
            request_id,
            batch_id: batch_id.clone(),
            item_count,
        });

        let ev_done = ev_tx.clone();
        let act_done = act_ref.clone();
        InvocationContext::spawn(async move {
            let accepted = rx.await.unwrap_or(false);
            let done_msg = format!(
                "Rust console-worker-rust returned ConfirmBatch(\"{batch_id}\") -> accepted={accepted}"
            );
            {
                let mut guard = act_done.lock().unwrap_or_else(PoisonError::into_inner);
                guard.push(ActivityEntry {
                    text: done_msg.clone(),
                    level: if accepted { "ok" } else { "err" }.to_string(),
                });
            }
            let _ = ev_done.send(UiEvent::Activity {
                text: done_msg,
                level: if accepted { "ok" } else { "err" }.to_string(),
            });
            let ack = WorkerAck {
                batch_id,
                worker_name: "console-worker-rust".to_string(),
                accepted,
            };
            if let Err(err) = ctx.complete(ack).await {
                log::error!("failed to return console ConfirmBatch result: {err}");
            }
        });
    });

    let p_count = pending_approvals.clone();
    let ev_health = events_tx.clone();
    let act_health = activity.clone();
    let console_health_reg = console_client.register("HealthCheck".to_string(), move |mut ctx| {
        let depth = p_count.lock().unwrap_or_else(PoisonError::into_inner).len() as u32;
        let payload = WorkerHealth {
            worker_name: "console-worker-rust".to_string(),
            healthy: true,
            queue_depth: depth,
        };
        let msg = format!(
            "Rust console-worker-rust answered HealthCheck -> healthy=true, queueDepth={depth}"
        );
        {
            let mut guard = act_health.lock().unwrap_or_else(PoisonError::into_inner);
            guard.push(ActivityEntry {
                text: msg.clone(),
                level: "ok".to_string(),
            });
        }
        let _ = ev_health.send(UiEvent::Activity {
            text: msg,
            level: "ok".to_string(),
        });
        InvocationContext::spawn(async move {
            if let Err(err) = ctx.complete(payload).await {
                log::error!("failed to return console HealthCheck result: {err}");
            }
        });
    });

    console_client.start().await?;
    let self_worker: WorkerInfo = console_client
        .invoke_with_args("RegisterWorker".to_string(), |args| {
            args.argument("console-worker-rust")
                .argument("rust-interactive");
        })
        .await?;

    let app_state = AppState {
        server_url: endpoint.clone(),
        console_client: console_client.clone(),
        self_worker: self_worker.clone(),
        workers: workers_cache,
        activity,
        pending_approvals,
        events_tx,
    };

    let st_upload = app_state.clone();
    let upload_act_reg =
        console_client.register_typed("UploadActivity", move |_ctx, (summary,): (String,)| {
            st_upload.log_activity(summary, "ok");
        });

    let st_workers = app_state.clone();
    let workers_upd_reg = console_client.register("WorkersUpdated".to_string(), move |_ctx| {
        let st = st_workers.clone();
        tokio::spawn(async move {
            let _ = st.refresh_workers().await;
        });
    });

    app_state.log_activity(
        format!(
            "Connected interactive Rust worker '{}' ({})",
            self_worker.worker_name, self_worker.connection_id
        ),
        "ok",
    );
    let _ = app_state.refresh_workers().await;

    // Background periodic telemetry uploads from edge-worker-01.
    let mut periodic_edge = edge_client.clone();
    let periodic_task = tokio::spawn(async move {
        let mut upload_tick = tokio::time::interval(Duration::from_secs(18));
        upload_tick.tick().await;
        let mut batch_num = 1u32;
        loop {
            upload_tick.tick().await;
            let batch_samples: Vec<TelemetrySample> = (1..=6)
                .map(|seq| TelemetrySample {
                    sensor_id: format!("edge-rack-{batch_num:02}"),
                    celsius: 21.5 + f64::from((batch_num + seq) % 9) * 0.6,
                    seq,
                })
                .collect();
            match periodic_edge
                .invoke_with_args::<IngestReport, _>("IngestReadings".to_string(), |args| {
                    args.stream(stream::iter(batch_samples));
                })
                .await
            {
                Ok(rep) => {
                    log::info!(
                        "[edge-worker-01] periodic upload #{batch_num}: {} samples (avg={:.2}°C)",
                        rep.sample_count,
                        rep.avg_celsius
                    );
                    batch_num = batch_num.wrapping_add(1);
                }
                Err(err) => {
                    log::warn!("[edge-worker-01] periodic upload failed: {err}");
                    break;
                }
            }
        }
    });

    let root = web_root();
    let idx_path = root.join("index.html");
    let app_js_path = root.join("app.js");
    let css_path = root.join("style.css");

    let router = Router::new()
        .route("/health", get(|| async { (StatusCode::OK, "ok") }))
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
        .route("/api/workers", get(api_workers))
        .route("/api/upload/telemetry", post(api_upload_telemetry))
        .route("/api/upload/chunks", post(api_upload_chunks))
        .route("/api/rpc/confirm", post(api_rpc_confirm))
        .route("/api/rpc/respond", post(api_rpc_respond))
        .route("/api/rpc/health", post(api_rpc_health))
        .with_state(app_state);

    let addr = SocketAddr::from(([127, 0, 0, 1], client_port()));
    let listener = TcpListener::bind(addr).await?;
    let local_addr = listener.local_addr()?;
    log::info!(
        "upload-and-client-results-client UI listening on http://{local_addr} (connected via Rust dxn-signalr-client to {endpoint}/hubs/telemetry)"
    );

    axum::serve(listener, router)
        .with_graceful_shutdown(async {
            let _ = tokio::signal::ctrl_c().await;
            log::info!("shutdown signal received, disconnecting telemetry workers...");
        })
        .await?;

    periodic_task.abort();
    upload_act_reg.unregister();
    workers_upd_reg.unregister();
    console_confirm_reg.unregister();
    console_health_reg.unregister();
    console_client.stop().await;

    confirm_reg.unregister();
    health_reg.unregister();
    edge_client.stop().await;
    Ok(())
}
