use std::{
    collections::VecDeque,
    net::SocketAddr,
    path::{Path, PathBuf},
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc, Mutex,
    },
    time::Duration,
};

use axum::{
    extract::State,
    http::{header, StatusCode},
    response::{IntoResponse, Response},
    routing::get,
    Json, Router,
};
use dxn_signalr_macros::hub;
use dxn_signalr_server::{
    DefaultHubActivator, DefaultHubDispatcher, DefaultHubLifetimeManager,
    DefaultHubProtocolResolver, DefaultUserIdProvider, EncodedArg, Hub, HubCallerClients,
    HubCallerContext, HubConnectionHandler, HubOptions, ServerError, ServiceProvider, SystemClock,
};
use dxn_signalr_server_tokio::{
    ConnectionOptions, HttpConnectionDispatcher, HttpConnectionDispatcherOptions,
    HttpConnectionManager, SignalRRouterExt,
};
use serde::{Deserialize, Serialize};
use tokio::net::TcpListener;

/// PascalCase telemetry payload matching ASP.NET Core MessagePack DTO naming conventions.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "PascalCase")]
pub struct TelemetrySample {
    pub device_id: String,
    pub sequence: u64,
    pub cpu_percent: f64,
    pub memory_mb: u32,
    pub tags: Vec<String>,
}

/// camelCase summary returned per ingested batch.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct BatchSummary {
    pub accepted_count: u32,
    pub average_cpu: f64,
    pub peak_cpu: f64,
    pub total_ingested: u64,
}

/// camelCase live alert pushed from the hub to subscribed clients.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct MetricAlert {
    pub device_id: String,
    pub sequence: u64,
    pub cpu_percent: f64,
    pub severity: String,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ServerStats {
    pub total_samples: u64,
    pub total_alerts: u64,
    pub alert_threshold: f64,
    pub protocol: String,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct TelemetryUpdate {
    pub sample: TelemetrySample,
    pub total_samples: u64,
    pub total_alerts: u64,
    pub alert_threshold: f64,
}

#[derive(Clone)]
struct StaticAssets {
    web_root: PathBuf,
    vendor_dir: PathBuf,
}

struct TelemetryState {
    total_samples: AtomicU64,
    total_alerts: AtomicU64,
    alert_threshold: Mutex<f64>,
    recent_samples: Mutex<VecDeque<TelemetrySample>>,
    recent_alerts: Mutex<VecDeque<MetricAlert>>,
}

impl Default for TelemetryState {
    fn default() -> Self {
        Self {
            total_samples: AtomicU64::new(0),
            total_alerts: AtomicU64::new(0),
            alert_threshold: Mutex::new(85.0),
            recent_samples: Mutex::new(VecDeque::with_capacity(64)),
            recent_alerts: Mutex::new(VecDeque::with_capacity(32)),
        }
    }
}

impl TelemetryState {
    fn threshold(&self) -> f64 {
        *self.alert_threshold.lock().expect("threshold lock")
    }

    fn set_threshold(&self, next: f64) -> f64 {
        let clamped = next.clamp(10.0, 100.0);
        *self.alert_threshold.lock().expect("threshold lock") = clamped;
        clamped
    }

    fn push_recent_sample(&self, sample: TelemetrySample) {
        let mut guard = self.recent_samples.lock().expect("recent_samples lock");
        guard.push_back(sample);
        while guard.len() > 60 {
            guard.pop_front();
        }
    }

    fn push_recent_alert(&self, alert: MetricAlert) {
        let mut guard = self.recent_alerts.lock().expect("recent_alerts lock");
        guard.push_front(alert);
        while guard.len() > 30 {
            guard.pop_back();
        }
    }

    fn recent_samples(&self) -> Vec<TelemetrySample> {
        self.recent_samples
            .lock()
            .expect("recent_samples lock")
            .iter()
            .cloned()
            .collect()
    }

    fn recent_alerts(&self) -> Vec<MetricAlert> {
        self.recent_alerts
            .lock()
            .expect("recent_alerts lock")
            .iter()
            .cloned()
            .collect()
    }
}

pub struct TelemetryHub {
    state: Arc<TelemetryState>,
}

impl TelemetryHub {
    fn new(state: Arc<TelemetryState>) -> Self {
        Self { state }
    }
}

impl Hub for TelemetryHub {}

#[hub]
impl TelemetryHub {
    #[hub_method("IngestBatch")]
    pub async fn ingest_batch(
        &self,
        clients: Arc<dyn HubCallerClients>,
        samples: Vec<TelemetrySample>,
    ) -> Result<BatchSummary, ServerError> {
        let count = samples.len() as u32;
        let threshold = self.state.threshold();
        let mut sum_cpu = 0.0_f64;
        let mut peak_cpu = 0.0_f64;
        let mut last_sample: Option<TelemetrySample> = None;

        for sample in samples {
            sum_cpu += sample.cpu_percent;
            if sample.cpu_percent > peak_cpu {
                peak_cpu = sample.cpu_percent;
            }
            self.state.push_recent_sample(sample.clone());

            if sample.cpu_percent >= (threshold + 5.0).min(95.0) {
                self.state.total_alerts.fetch_add(1, Ordering::SeqCst);
                let alert = MetricAlert {
                    device_id: sample.device_id.clone(),
                    sequence: sample.sequence,
                    cpu_percent: sample.cpu_percent,
                    severity: "critical".to_string(),
                };
                self.state.push_recent_alert(alert.clone());
                let arg = EncodedArg::from_serialize(&alert)?;
                clients.all().send_core("MetricAlert", &[arg]).await?;
            }
            last_sample = Some(sample);
        }

        let total_ingested = self
            .state
            .total_samples
            .fetch_add(u64::from(count), Ordering::SeqCst)
            + u64::from(count);
        let average_cpu = if count > 0 {
            sum_cpu / f64::from(count)
        } else {
            0.0
        };

        if let Some(sample) = last_sample {
            let update = TelemetryUpdate {
                sample,
                total_samples: total_ingested,
                total_alerts: self.state.total_alerts.load(Ordering::SeqCst),
                alert_threshold: threshold,
            };
            let arg = EncodedArg::from_serialize(&update)?;
            let _ = clients.all().send_core("TelemetryUpdate", &[arg]).await;
        }

        Ok(BatchSummary {
            accepted_count: count,
            average_cpu,
            peak_cpu,
            total_ingested,
        })
    }

    #[hub_method("PushSample")]
    pub async fn push_sample(
        &self,
        clients: Arc<dyn HubCallerClients>,
        sample: TelemetrySample,
    ) -> Result<(), ServerError> {
        let threshold = self.state.threshold();
        let total_samples = self.state.total_samples.fetch_add(1, Ordering::SeqCst) + 1;
        self.state.push_recent_sample(sample.clone());

        if sample.cpu_percent >= threshold {
            self.state.total_alerts.fetch_add(1, Ordering::SeqCst);
            let alert = MetricAlert {
                device_id: sample.device_id.clone(),
                sequence: sample.sequence,
                cpu_percent: sample.cpu_percent,
                severity: if sample.cpu_percent >= (threshold + 8.0).min(95.0) {
                    "critical"
                } else {
                    "warning"
                }
                .to_string(),
            };
            self.state.push_recent_alert(alert.clone());
            let arg = EncodedArg::from_serialize(&alert)?;
            clients.all().send_core("MetricAlert", &[arg]).await?;
        }

        let update = TelemetryUpdate {
            sample,
            total_samples,
            total_alerts: self.state.total_alerts.load(Ordering::SeqCst),
            alert_threshold: threshold,
        };
        let arg = EncodedArg::from_serialize(&update)?;
        clients.all().send_core("TelemetryUpdate", &[arg]).await
    }

    #[hub_method("SetAlertThreshold")]
    pub async fn set_alert_threshold(
        &self,
        clients: Arc<dyn HubCallerClients>,
        threshold: f64,
    ) -> Result<f64, ServerError> {
        let updated = self.state.set_threshold(threshold);
        log::info!("telemetry-server: alert threshold updated to {updated:.1}%");
        let arg = EncodedArg::from_serialize(&updated)?;
        clients.all().send_core("ThresholdChanged", &[arg]).await?;
        Ok(updated)
    }

    #[hub_method("GetRecentSamples")]
    pub fn get_recent_samples(&self) -> Vec<TelemetrySample> {
        self.state.recent_samples()
    }

    #[hub_method("GetRecentAlerts")]
    pub fn get_recent_alerts(&self) -> Vec<MetricAlert> {
        self.state.recent_alerts()
    }

    #[hub_method("GetStats")]
    pub fn get_stats(&self, ctx: &HubCallerContext) -> ServerStats {
        let protocol = ctx
            .connection()
            .protocol()
            .map(|p| p.name().to_string())
            .unwrap_or_else(|| "unknown".to_string());
        ServerStats {
            total_samples: self.state.total_samples.load(Ordering::SeqCst),
            total_alerts: self.state.total_alerts.load(Ordering::SeqCst),
            alert_threshold: self.state.threshold(),
            protocol,
        }
    }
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

async fn serve_index(State(assets): State<StaticAssets>) -> Response {
    serve_file(assets.web_root.join("index.html")).await
}

async fn serve_app_js(State(assets): State<StaticAssets>) -> Response {
    serve_file(assets.web_root.join("app.js")).await
}

async fn serve_style_css(State(assets): State<StaticAssets>) -> Response {
    serve_file(assets.web_root.join("style.css")).await
}

async fn serve_signalr_vendor(State(assets): State<StaticAssets>) -> Response {
    serve_file(
        assets
            .vendor_dir
            .join("@microsoft")
            .join("signalr")
            .join("dist")
            .join("browser")
            .join("signalr.min.js"),
    )
    .await
}

async fn serve_msgpack_vendor(State(assets): State<StaticAssets>) -> Response {
    serve_file(
        assets
            .vendor_dir
            .join("@microsoft")
            .join("signalr-protocol-msgpack")
            .join("dist")
            .join("browser")
            .join("signalr-protocol-msgpack.min.js"),
    )
    .await
}

fn env_port() -> u16 {
    std::env::var("PORT")
        .ok()
        .and_then(|v| v.trim().parse::<u16>().ok())
        .unwrap_or(0)
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    env_logger::Builder::from_env(env_logger::Env::default().default_filter_or("info")).init();

    let web_root = std::env::var("WEB_ROOT")
        .map(PathBuf::from)
        .unwrap_or_else(|_| PathBuf::from("web"));
    let vendor_dir = std::env::var("SIGNALR_VENDOR_DIR")
        .map(PathBuf::from)
        .unwrap_or_else(|_| PathBuf::from("../../../tools-node/node_modules"));
    let assets = StaticAssets {
        web_root,
        vendor_dir,
    };

    let state = Arc::new(TelemetryState::default());
    let lifetime = Arc::new(DefaultHubLifetimeManager::new());
    let hub = Arc::new(TelemetryHub::new(state.clone()));
    let descriptor = Arc::new(TelemetryHub::build_hub_descriptor(
        "TelemetryHub",
        hub.clone(),
    )?);

    let services = Arc::new(ServiceProvider::new());
    services.register_arc(hub);

    let activator_state = state.clone();
    let activator = Arc::new(DefaultHubActivator::new(move || {
        TelemetryHub::new(activator_state.clone())
    }));

    let mut hub_options = HubOptions::new();
    hub_options.enable_detailed_errors = Some(true);
    hub_options.maximum_receive_message_size = Some(4 * 1024 * 1024);

    let dispatcher = Arc::new(DefaultHubDispatcher::new(
        descriptor,
        activator,
        lifetime.clone(),
        hub_options.clone(),
        services,
    ));
    let handler = Arc::new(HubConnectionHandler::new(
        dispatcher,
        lifetime,
        Arc::new(DefaultHubProtocolResolver::with_default_protocols()),
        Arc::new(DefaultUserIdProvider),
        hub_options,
        Arc::new(SystemClock),
    ));

    let manager = Arc::new(HttpConnectionManager::new(
        ConnectionOptions::default(),
        Arc::new(SystemClock),
    ));
    let scan_manager = manager.clone();
    tokio::spawn(async move {
        let mut interval = tokio::time::interval(Duration::from_secs(5));
        loop {
            interval.tick().await;
            let _ = scan_manager.scan().await;
        }
    });

    let http_dispatcher = Arc::new(HttpConnectionDispatcher::new(manager));

    let static_router = Router::new()
        .route("/", get(serve_index))
        .route("/app.js", get(serve_app_js))
        .route("/style.css", get(serve_style_css))
        .route("/vendor/signalr.min.js", get(serve_signalr_vendor))
        .route(
            "/vendor/signalr-protocol-msgpack.min.js",
            get(serve_msgpack_vendor),
        )
        .with_state(assets);

    let app = Router::new()
        .route(
            "/health",
            get(|| async {
                Json(serde_json::json!({
                    "status": "ready",
                    "hub": "/telemetry",
                    "ui": "/",
                    "protocols": ["json", "messagepack"]
                }))
            }),
        )
        .merge(static_router)
        .map_connection_handler(
            "/telemetry",
            http_dispatcher,
            handler,
            HttpConnectionDispatcherOptions::new(),
        );

    let addr = SocketAddr::from(([127, 0, 0, 1], env_port()));
    let listener = TcpListener::bind(addr).await?;
    let bound = listener.local_addr()?;
    log::info!("telemetry-server listening on http://{bound} (UI: /, hub: /telemetry)");

    axum::serve(listener, app)
        .with_graceful_shutdown(async {
            let _ = tokio::signal::ctrl_c().await;
        })
        .await?;

    Ok(())
}
