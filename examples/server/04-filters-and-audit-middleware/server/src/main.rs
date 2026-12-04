use std::{
    collections::HashMap,
    net::SocketAddr,
    path::PathBuf,
    sync::{Arc, Mutex, PoisonError},
    time::{Duration, Instant},
};

use axum::{
    http::{header, StatusCode},
    response::{IntoResponse, Response},
    routing::get,
    Json, Router,
};
use dxn_signalr_server::{
    hub, protocol::BoxFuture, DefaultHubActivator, DefaultHubDispatcher, DefaultHubLifetimeManager,
    DefaultHubProtocolResolver, DefaultUserIdProvider, EncodedArg, Hub, HubConnectionHandler,
    HubContext, HubDisconnectedNext, HubException, HubFilter, HubFilterNext, HubInvocationContext,
    HubLifetimeContext, HubLifetimeNext, HubOptions, ServerError, ServiceProvider, SystemClock,
};
use dxn_signalr_server_tokio::{
    ConnectionOptions, HttpConnectionDispatcher, HttpConnectionDispatcherOptions,
    HttpConnectionManager, SignalRRouterExt,
};
use serde::Serialize;
use tokio::net::TcpListener;

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct AuditEntry {
    pub event: String,
    pub connection_id: String,
    pub hub_name: String,
    pub method: Option<String>,
    pub outcome: String,
    pub duration_micros: u64,
}

#[derive(Clone)]
pub struct AuditLog {
    entries: Arc<Mutex<Vec<AuditEntry>>>,
    hub_context: Option<HubContext<OrderHub>>,
}

impl AuditLog {
    fn new(hub_context: HubContext<OrderHub>) -> Self {
        Self {
            entries: Arc::new(Mutex::new(Vec::new())),
            hub_context: Some(hub_context),
        }
    }

    fn record(&self, entry: AuditEntry) {
        log::info!(
            "[audit] event={} hub={} conn={} method={:?} outcome={} ({}us)",
            entry.event,
            entry.hub_name,
            entry.connection_id,
            entry.method,
            entry.outcome,
            entry.duration_micros
        );
        {
            let mut guard = self.entries.lock().unwrap_or_else(PoisonError::into_inner);
            guard.push(entry.clone());
            if guard.len() > 200 {
                let excess = guard.len() - 200;
                guard.drain(0..excess);
            }
        }
        if let Some(ref ctx) = self.hub_context {
            if let Ok(arg) = EncodedArg::from_serialize(&entry) {
                let ctx = ctx.clone();
                tokio::spawn(async move {
                    let _ = ctx.clients().all().send_core("AuditEvent", &[arg]).await;
                });
            }
        }
    }

    fn snapshot(&self) -> Vec<AuditEntry> {
        self.entries
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }
}

/// Filter 1 (outermost): structured audit logging across `invoke_method`, `on_connected`, and
/// `on_disconnected`, resolving `AuditLog` from `ServiceProvider`.
struct AuditLoggingFilter;

impl HubFilter for AuditLoggingFilter {
    fn invoke_method<'a>(
        &'a self,
        invocation_context: HubInvocationContext,
        next: HubFilterNext<'a>,
    ) -> BoxFuture<'a, Result<Option<EncodedArg>, ServerError>> {
        Box::pin(async move {
            let started = Instant::now();
            let conn_id = invocation_context.context.connection_id().to_string();
            let hub_name = invocation_context.hub_name.clone();
            let method = invocation_context.hub_method_name.clone();
            let audit = invocation_context.service_provider.get::<AuditLog>();

            let result = next(invocation_context).await;
            let outcome = match &result {
                Ok(_) => "ok".to_string(),
                Err(ServerError::Hub(h)) => format!("hub_exception:{}", h.message),
                Err(err) => format!("error:{err}"),
            };

            if let Some(log_store) = audit {
                log_store.record(AuditEntry {
                    event: "invoke".to_string(),
                    connection_id: conn_id,
                    hub_name,
                    method: Some(method),
                    outcome,
                    duration_micros: started.elapsed().as_micros() as u64,
                });
            }
            result
        })
    }

    fn on_connected<'a>(
        &'a self,
        context: HubLifetimeContext,
        next: HubLifetimeNext<'a>,
    ) -> BoxFuture<'a, Result<(), ServerError>> {
        Box::pin(async move {
            let started = Instant::now();
            let conn_id = context.context.connection_id().to_string();
            let hub_name = context.hub_name.clone();
            let audit = context.service_provider.get::<AuditLog>();

            let result = next(context).await;
            if let Some(log_store) = audit {
                log_store.record(AuditEntry {
                    event: "connected".to_string(),
                    connection_id: conn_id,
                    hub_name,
                    method: None,
                    outcome: if result.is_ok() { "ok" } else { "error" }.to_string(),
                    duration_micros: started.elapsed().as_micros() as u64,
                });
            }
            result
        })
    }

    fn on_disconnected<'a>(
        &'a self,
        context: HubLifetimeContext,
        exception: Option<ServerError>,
        next: HubDisconnectedNext<'a>,
    ) -> BoxFuture<'a, Result<(), ServerError>> {
        Box::pin(async move {
            let started = Instant::now();
            let conn_id = context.context.connection_id().to_string();
            let hub_name = context.hub_name.clone();
            let audit = context.service_provider.get::<AuditLog>();
            let reason = exception
                .as_ref()
                .map(|e| format!("error:{e}"))
                .unwrap_or_else(|| "clean".to_string());

            let result = next(context, exception).await;
            if let Some(log_store) = audit {
                log_store.record(AuditEntry {
                    event: "disconnected".to_string(),
                    connection_id: conn_id,
                    hub_name,
                    method: None,
                    outcome: reason,
                    duration_micros: started.elapsed().as_micros() as u64,
                });
            }
            result
        })
    }
}

/// Filter 2: per-connection sliding-window rate limiter + input validation short-circuiting with
/// `HubException` before the hub method executes.
struct ValidationAndRateLimitFilter {
    max_orders_per_window: usize,
    window: Duration,
    history: Mutex<HashMap<String, Vec<Instant>>>,
}

impl ValidationAndRateLimitFilter {
    fn new(max_orders_per_window: usize, window: Duration) -> Self {
        Self {
            max_orders_per_window,
            window,
            history: Mutex::new(HashMap::new()),
        }
    }
}

impl HubFilter for ValidationAndRateLimitFilter {
    fn invoke_method<'a>(
        &'a self,
        invocation_context: HubInvocationContext,
        next: HubFilterNext<'a>,
    ) -> BoxFuture<'a, Result<Option<EncodedArg>, ServerError>> {
        Box::pin(async move {
            if invocation_context
                .hub_method_name
                .eq_ignore_ascii_case("SubmitOrder")
            {
                // 1. Validate symbol and quantity before invoking the hub.
                let symbol: String = invocation_context
                    .hub_method_arguments
                    .first()
                    .ok_or_else(|| {
                        ServerError::Hub(HubException::new("Validation error: symbol is required."))
                    })?
                    .decode()?;
                if symbol.trim().is_empty() {
                    return Err(ServerError::Hub(HubException::new(
                        "Validation error: symbol cannot be blank.",
                    )));
                }

                let quantity: i32 = invocation_context
                    .hub_method_arguments
                    .get(1)
                    .ok_or_else(|| {
                        ServerError::Hub(HubException::new(
                            "Validation error: quantity is required.",
                        ))
                    })?
                    .decode()?;
                if quantity <= 0 {
                    return Err(ServerError::Hub(HubException::new(
                        "Validation error: quantity must be positive.",
                    )));
                }

                // 2. Enforce per-connection rate limit.
                let conn_id = invocation_context.context.connection_id().to_string();
                let now = Instant::now();
                let mut guard = self.history.lock().unwrap_or_else(PoisonError::into_inner);
                let timestamps = guard.entry(conn_id).or_default();
                timestamps.retain(|ts| now.saturating_duration_since(*ts) < self.window);
                if timestamps.len() >= self.max_orders_per_window {
                    return Err(ServerError::Hub(HubException::new(format!(
                        "Rate limit exceeded: max {} orders per {}s.",
                        self.max_orders_per_window,
                        self.window.as_secs()
                    ))));
                }
                timestamps.push(now);
            }

            next(invocation_context).await
        })
    }
}

/// Filter 3 (innermost): normalizes string arguments (trims whitespace, uppercases ticker symbol)
/// by mutating `invocation_context.hub_method_arguments`.
struct ArgumentNormalizationFilter;

impl HubFilter for ArgumentNormalizationFilter {
    fn invoke_method<'a>(
        &'a self,
        mut invocation_context: HubInvocationContext,
        next: HubFilterNext<'a>,
    ) -> BoxFuture<'a, Result<Option<EncodedArg>, ServerError>> {
        Box::pin(async move {
            if invocation_context
                .hub_method_name
                .eq_ignore_ascii_case("SubmitOrder")
            {
                if let Some(first) = invocation_context.hub_method_arguments.first_mut() {
                    if let Ok(symbol) = first.decode::<String>() {
                        *first = EncodedArg::from(symbol.trim().to_ascii_uppercase());
                    }
                }
                if let Some(third) = invocation_context.hub_method_arguments.get_mut(2) {
                    if let Ok(note) = third.decode::<String>() {
                        *third = EncodedArg::from(note.trim().to_string());
                    }
                }
            }

            next(invocation_context).await
        })
    }
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct OrderReceipt {
    pub symbol: String,
    pub quantity: i32,
    pub note: String,
    pub accepted: bool,
}

pub struct OrderHub {
    audit: AuditLog,
}

impl OrderHub {
    fn new(audit: AuditLog) -> Self {
        Self { audit }
    }
}

impl Hub for OrderHub {}

#[hub]
impl OrderHub {
    #[hub_method("SubmitOrder")]
    pub fn submit_order(&self, symbol: String, quantity: i32, note: String) -> OrderReceipt {
        log::info!(
            "OrderHub::SubmitOrder executed: symbol='{symbol}' qty={quantity} note='{note}'"
        );
        OrderReceipt {
            symbol,
            quantity,
            note,
            accepted: true,
        }
    }

    #[hub_method("GetAuditTrail")]
    pub fn get_audit_trail(&self) -> Vec<AuditEntry> {
        self.audit.snapshot()
    }

    #[hub_method("TriggerInternalError")]
    pub fn trigger_internal_error(&self) -> Result<(), ServerError> {
        Err(ServerError::Internal(
            "sensitive-db-connection-string-must-not-leak".to_string(),
        ))
    }
}

#[derive(Clone)]
struct WebAssets {
    web_root: PathBuf,
    vendor_dir: PathBuf,
}

impl WebAssets {
    fn from_env() -> Self {
        let web_root = std::env::var("WEB_ROOT")
            .map(PathBuf::from)
            .unwrap_or_else(|_| PathBuf::from("web"));
        let vendor_dir = std::env::var("SIGNALR_VENDOR_DIR")
            .map(PathBuf::from)
            .unwrap_or_else(|_| PathBuf::from("../../../tools-node/node_modules"));
        Self {
            web_root,
            vendor_dir,
        }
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
}

fn env_port() -> u16 {
    for key in ["PORT", "ASPNETCORE_HTTP_PORTS"] {
        if let Ok(raw) = std::env::var(key) {
            if let Ok(port) = raw.trim().parse::<u16>() {
                return port;
            }
        }
    }
    0
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    env_logger::Builder::from_env(env_logger::Env::default().default_filter_or("info")).init();

    let lifetime = Arc::new(DefaultHubLifetimeManager::new());
    let hub_context = HubContext::<OrderHub>::new(lifetime.clone());
    let audit = AuditLog::new(hub_context);
    let hub = Arc::new(OrderHub::new(audit.clone()));
    let descriptor = Arc::new(OrderHub::build_hub_descriptor("OrderHub", hub)?);

    let services = Arc::new(ServiceProvider::new());
    services.register(audit.clone());

    // Register the 3-stage filter pipeline in outer -> inner execution order.
    let mut hub_options = HubOptions::new();
    hub_options.enable_detailed_errors = Some(false);
    hub_options.add_filter(Arc::new(AuditLoggingFilter));
    hub_options.add_filter(Arc::new(ValidationAndRateLimitFilter::new(
        3,
        Duration::from_secs(2),
    )));
    hub_options.add_filter(Arc::new(ArgumentNormalizationFilter));

    let audit_for_activator = audit;
    let activator = Arc::new(DefaultHubActivator::new(move || {
        OrderHub::new(audit_for_activator.clone())
    }));

    let hub_dispatcher = Arc::new(DefaultHubDispatcher::new(
        descriptor,
        activator,
        lifetime.clone(),
        hub_options.clone(),
        services,
    ));

    let handler = Arc::new(HubConnectionHandler::new(
        hub_dispatcher,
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
    let http_dispatcher = Arc::new(HttpConnectionDispatcher::new(manager.clone()));

    let scan_manager = manager.clone();
    tokio::spawn(async move {
        let mut interval = tokio::time::interval(Duration::from_secs(2));
        loop {
            interval.tick().await;
            let _ = scan_manager.scan().await;
        }
    });

    let assets = WebAssets::from_env();
    let idx_path = assets.web_root.join("index.html");
    let app_js_path = assets.web_root.join("app.js");
    let css_path = assets.web_root.join("style.css");
    let signalr_js_path = assets
        .vendor_dir
        .join("@microsoft/signalr/dist/browser/signalr.min.js");
    let msgpack_js_path = assets
        .vendor_dir
        .join("@microsoft/signalr-protocol-msgpack/dist/browser/signalr-protocol-msgpack.min.js");

    let app = Router::new()
        .route(
            "/",
            get(move || WebAssets::serve_file(idx_path.clone(), "text/html; charset=utf-8")),
        )
        .route(
            "/app.js",
            get(move || {
                WebAssets::serve_file(app_js_path.clone(), "application/javascript; charset=utf-8")
            }),
        )
        .route(
            "/style.css",
            get(move || WebAssets::serve_file(css_path.clone(), "text/css; charset=utf-8")),
        )
        .route(
            "/vendor/signalr.min.js",
            get(move || {
                WebAssets::serve_file(
                    signalr_js_path.clone(),
                    "application/javascript; charset=utf-8",
                )
            }),
        )
        .route(
            "/vendor/signalr-protocol-msgpack.min.js",
            get(move || {
                WebAssets::serve_file(
                    msgpack_js_path.clone(),
                    "application/javascript; charset=utf-8",
                )
            }),
        )
        .route(
            "/health",
            get(|| async {
                Json(serde_json::json!({
                    "status": "ready",
                    "example": "04-filters-and-audit-middleware"
                }))
            }),
        )
        .map_hub(
            "/hubs/orders",
            http_dispatcher,
            handler,
            HttpConnectionDispatcherOptions::new(),
        );

    let addr = SocketAddr::from(([127, 0, 0, 1], env_port()));
    let listener = TcpListener::bind(addr).await?;
    let local_addr = listener.local_addr()?;
    log::info!("filters-audit-server listening on http://{local_addr} (hub at /hubs/orders)");

    axum::serve(listener, app)
        .with_graceful_shutdown(async {
            let _ = tokio::signal::ctrl_c().await;
            log::info!("shutdown signal received, draining connections...");
        })
        .await?;

    let _ = manager.close_connections().await;
    Ok(())
}
