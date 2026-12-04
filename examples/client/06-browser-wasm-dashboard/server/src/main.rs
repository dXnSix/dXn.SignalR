use std::{
    net::SocketAddr,
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc,
    },
    time::Duration,
};

use axum::{
    extract::Request,
    http::{header, HeaderName, HeaderValue, Method, StatusCode},
    middleware::{self, Next},
    response::{IntoResponse, Response},
    routing::get,
    Json, Router,
};
use dxn_signalr_macros::hub;
use dxn_signalr_server::{
    DefaultHubActivator, DefaultHubDispatcher, DefaultHubLifetimeManager,
    DefaultHubProtocolResolver, DefaultUserIdProvider, EncodedArg, Hub, HubCallerClients,
    HubCallerContext, HubConnectionHandler, HubContext, HubOptions, ServerError, ServiceProvider,
    SystemClock,
};
use dxn_signalr_server_tokio::{
    ConnectionOptions, HttpConnectionDispatcher, HttpConnectionDispatcherOptions,
    HttpConnectionManager, SignalRRouterExt,
};
use serde::{Deserialize, Serialize};
use tokio::net::TcpListener;

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct DashboardMetric {
    pub sequence: u64,
    pub cpu_percent: f64,
    pub requests_per_sec: u32,
    pub p95_latency_ms: f64,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct DashboardEvent {
    pub kind: String,
    pub message: String,
}

#[derive(Default)]
struct DashboardState {
    tick: AtomicU64,
}

impl DashboardState {
    fn next_metric(&self) -> DashboardMetric {
        let seq = self.tick.fetch_add(1, Ordering::SeqCst) + 1;
        let phase = (seq % 12) as f64;
        DashboardMetric {
            sequence: seq,
            cpu_percent: ((32.0 + phase * 4.2) * 10.0).round() / 10.0,
            requests_per_sec: 1200 + ((seq as u32 * 37) % 450),
            p95_latency_ms: ((8.4 + (phase % 5.0) * 1.3) * 10.0).round() / 10.0,
        }
    }

    fn current_metric(&self) -> DashboardMetric {
        let seq = self.tick.load(Ordering::SeqCst);
        let phase = (seq % 12) as f64;
        DashboardMetric {
            sequence: seq,
            cpu_percent: ((32.0 + phase * 4.2) * 10.0).round() / 10.0,
            requests_per_sec: 1200 + ((seq as u32 * 37) % 450),
            p95_latency_ms: ((8.4 + (phase % 5.0) * 1.3) * 10.0).round() / 10.0,
        }
    }
}

pub struct DashboardHub {
    state: Arc<DashboardState>,
}

impl DashboardHub {
    fn new(state: Arc<DashboardState>) -> Self {
        Self { state }
    }
}

impl Hub for DashboardHub {}

#[hub]
impl DashboardHub {
    #[hub_method("GetSnapshot")]
    pub fn get_snapshot(&self) -> DashboardMetric {
        self.state.current_metric()
    }

    #[hub_method("Ping")]
    pub async fn ping(
        &self,
        ctx: &HubCallerContext,
        clients: Arc<dyn HubCallerClients>,
        note: String,
    ) -> Result<String, ServerError> {
        let protocol = ctx
            .connection()
            .protocol()
            .map(|p| p.name().to_string())
            .unwrap_or_else(|| "unknown".to_string());
        let reply = format!("Pong ({protocol}): {note}");
        let event = DashboardEvent {
            kind: "ping".to_string(),
            message: format!("Client {} sent ({protocol}): {note}", ctx.connection_id()),
        };
        let arg = EncodedArg::from_serialize(&event)?;
        clients.all().send_core("ReceiveEvent", &[arg]).await?;
        Ok(reply)
    }

    #[hub_method("BroadcastMessage")]
    pub async fn broadcast_message(
        &self,
        ctx: &HubCallerContext,
        clients: Arc<dyn HubCallerClients>,
        sender: String,
        text: String,
    ) -> Result<(), ServerError> {
        let protocol = ctx
            .connection()
            .protocol()
            .map(|p| p.name().to_string())
            .unwrap_or_else(|| "unknown".to_string());
        let event = DashboardEvent {
            kind: "broadcast".to_string(),
            message: format!("<{sender} via {protocol}> {text}"),
        };
        let arg = EncodedArg::from_serialize(&event)?;
        clients.all().send_core("ReceiveEvent", &[arg]).await
    }
}

fn add_cors_headers(
    resp: &mut Response,
    origin: Option<&HeaderValue>,
    requested_headers: Option<&HeaderValue>,
) {
    let headers = resp.headers_mut();
    if let Some(origin) = origin {
        headers.insert(header::ACCESS_CONTROL_ALLOW_ORIGIN, origin.clone());
        headers.insert(
            header::ACCESS_CONTROL_ALLOW_CREDENTIALS,
            HeaderValue::from_static("true"),
        );
        headers.insert(header::VARY, HeaderValue::from_static("Origin"));
    } else {
        headers.insert(
            header::ACCESS_CONTROL_ALLOW_ORIGIN,
            HeaderValue::from_static("*"),
        );
    }
    headers.insert(
        header::ACCESS_CONTROL_ALLOW_HEADERS,
        requested_headers.cloned().unwrap_or_else(|| {
            HeaderValue::from_static(
                "content-type, authorization, x-requested-with, x-signalr-user-agent",
            )
        }),
    );
    headers.insert(
        header::ACCESS_CONTROL_ALLOW_METHODS,
        HeaderValue::from_static("GET, POST, DELETE, OPTIONS"),
    );
    headers.insert(
        HeaderName::from_static("access-control-expose-headers"),
        HeaderValue::from_static("*"),
    );
}

async fn cors_middleware(req: Request, next: Next) -> Response {
    let origin = req.headers().get(header::ORIGIN).cloned();
    let requested_headers = req
        .headers()
        .get(header::ACCESS_CONTROL_REQUEST_HEADERS)
        .cloned();
    if req.method() == Method::OPTIONS {
        let mut resp = StatusCode::NO_CONTENT.into_response();
        add_cors_headers(&mut resp, origin.as_ref(), requested_headers.as_ref());
        return resp;
    }
    let mut resp = next.run(req).await;
    add_cors_headers(&mut resp, origin.as_ref(), requested_headers.as_ref());
    resp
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

    let state = Arc::new(DashboardState::default());
    let lifetime = Arc::new(DefaultHubLifetimeManager::new());
    let hub = Arc::new(DashboardHub::new(state.clone()));
    let descriptor = Arc::new(DashboardHub::build_hub_descriptor(
        "DashboardHub",
        hub.clone(),
    )?);
    let services = Arc::new(ServiceProvider::new());
    services.register_arc(hub);

    let activator_state = state.clone();
    let activator = Arc::new(DefaultHubActivator::new(move || {
        DashboardHub::new(activator_state.clone())
    }));

    let mut hub_options = HubOptions::new();
    hub_options.enable_detailed_errors = Some(true);

    let dispatcher = Arc::new(DefaultHubDispatcher::new(
        descriptor,
        activator,
        lifetime.clone(),
        hub_options.clone(),
        services,
    ));
    let handler = Arc::new(HubConnectionHandler::new(
        dispatcher,
        lifetime.clone(),
        Arc::new(DefaultHubProtocolResolver::with_default_protocols()),
        Arc::new(DefaultUserIdProvider),
        hub_options,
        Arc::new(SystemClock),
    ));

    // Periodic live telemetry broadcast to every connected browser WASM dashboard.
    let broadcast_ctx = HubContext::<DashboardHub>::new(lifetime);
    let broadcast_state = state.clone();
    tokio::spawn(async move {
        let mut interval = tokio::time::interval(Duration::from_secs(1));
        loop {
            interval.tick().await;
            let metric = broadcast_state.next_metric();
            if let Ok(arg) = EncodedArg::from_serialize(&metric) {
                let _ = broadcast_ctx
                    .clients()
                    .all()
                    .send_core("ReceiveMetric", &[arg])
                    .await;
            }
        }
    });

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

    let app = Router::new()
        .route(
            "/",
            get(|| async {
                Json(serde_json::json!({
                    "service": "dashboard-server",
                    "role": "signalr-backend-api",
                    "hubs": ["/dashboard"],
                    "protocols": ["json", "messagepack"],
                    "cors": "enabled",
                    "health": "/health"
                }))
            }),
        )
        .route(
            "/health",
            get(|| async {
                Json(serde_json::json!({
                    "status": "ready",
                    "hub": "/dashboard",
                    "protocols": ["json", "messagepack"]
                }))
            }),
        )
        .map_connection_handler(
            "/dashboard",
            http_dispatcher,
            handler,
            HttpConnectionDispatcherOptions::new(),
        )
        .layer(middleware::from_fn(cors_middleware));

    let addr = SocketAddr::from(([127, 0, 0, 1], env_port()));
    let listener = TcpListener::bind(addr).await?;
    let bound = listener.local_addr()?;
    log::info!(
        "dashboard-server listening on http://{bound} (SignalR hub: /dashboard, protocols: json + messagepack)"
    );

    axum::serve(listener, app)
        .with_graceful_shutdown(async {
            let _ = tokio::signal::ctrl_c().await;
        })
        .await?;

    Ok(())
}
