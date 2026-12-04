use std::{convert::Infallible, net::SocketAddr, path::PathBuf, time::Duration};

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
use dxn_signalr_client::{CallbackHandler, ErrorKind, SignalRClient};
use futures_util::stream::{self, Stream};
use serde::{Deserialize, Serialize};
use tokio::{net::TcpListener, sync::broadcast};

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct OrderReceipt {
    symbol: String,
    quantity: i32,
    note: String,
    accepted: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct AuditEntry {
    event: String,
    connection_id: String,
    hub_name: String,
    method: Option<String>,
    outcome: String,
    duration_micros: u64,
}

#[derive(Debug, Clone, Serialize)]
#[serde(tag = "type", rename_all = "camelCase")]
enum UiEvent {
    Audit { entry: AuditEntry },
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct SubmitOrderRequest {
    symbol: String,
    quantity: i32,
    note: String,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct BurstRequest {
    count: Option<usize>,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
struct OrderOutcome {
    ok: bool,
    raw_symbol: String,
    raw_quantity: i32,
    raw_note: String,
    receipt: Option<OrderReceipt>,
    normalized: bool,
    error: Option<String>,
}

#[derive(Clone)]
struct AppState {
    server_url: String,
    ui_client: SignalRClient,
    events_tx: broadcast::Sender<UiEvent>,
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

async fn invoke_order(
    client: &mut SignalRClient,
    raw_symbol: String,
    raw_quantity: i32,
    raw_note: String,
) -> OrderOutcome {
    match client
        .invoke_with_args::<OrderReceipt, _>("SubmitOrder".to_string(), |args| {
            args.argument(&raw_symbol)
                .argument(raw_quantity)
                .argument(&raw_note);
        })
        .await
    {
        Ok(receipt) => {
            let normalized = receipt.symbol != raw_symbol || receipt.note != raw_note;
            OrderOutcome {
                ok: true,
                raw_symbol,
                raw_quantity,
                raw_note,
                receipt: Some(receipt),
                normalized,
                error: None,
            }
        }
        Err(err) => OrderOutcome {
            ok: false,
            raw_symbol,
            raw_quantity,
            raw_note,
            receipt: None,
            normalized: false,
            error: Some(err.to_string()),
        },
    }
}

async fn api_state(State(state): State<AppState>) -> Response {
    let mut client = state.ui_client.clone();
    let audit_trail = client
        .invoke::<Vec<AuditEntry>>("GetAuditTrail".to_string())
        .await
        .unwrap_or_default();
    Json(serde_json::json!({
        "connected": true,
        "serverUrl": state.server_url,
        "auditTrail": audit_trail
    }))
    .into_response()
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

async fn api_audit(State(state): State<AppState>) -> Response {
    let mut client = state.ui_client.clone();
    match client
        .invoke::<Vec<AuditEntry>>("GetAuditTrail".to_string())
        .await
    {
        Ok(trail) => Json(serde_json::json!({ "auditTrail": trail })).into_response(),
        Err(err) => (
            StatusCode::BAD_GATEWAY,
            Json(serde_json::json!({ "error": err.to_string() })),
        )
            .into_response(),
    }
}

async fn api_submit_order(
    State(state): State<AppState>,
    Json(req): Json<SubmitOrderRequest>,
) -> Json<OrderOutcome> {
    let mut client = state.ui_client.clone();
    Json(invoke_order(&mut client, req.symbol, req.quantity, req.note).await)
}

async fn api_burst_orders(
    State(state): State<AppState>,
    Json(req): Json<BurstRequest>,
) -> Json<serde_json::Value> {
    let count = req.count.unwrap_or(5).clamp(1, 10);
    let mut results = Vec::with_capacity(count);
    for idx in 1..=count {
        let mut client = state.ui_client.clone();
        let sym = format!("  burst{idx}  ");
        let qty = (idx as i32) * 5;
        let note = format!("  burst order #{idx}  ");
        results.push(invoke_order(&mut client, sym, qty, note).await);
    }
    Json(serde_json::json!({ "results": results }))
}

async fn api_internal_error(State(state): State<AppState>) -> Json<serde_json::Value> {
    let mut client = state.ui_client.clone();
    match client
        .invoke::<()>("TriggerInternalError".to_string())
        .await
    {
        Ok(()) => Json(serde_json::json!({ "ok": true })),
        Err(err) => Json(serde_json::json!({
            "ok": false,
            "error": err.to_string(),
            "masked": !err.to_string().contains("sensitive-db-connection-string")
        })),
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
    log::info!("connecting to {endpoint}/hubs/orders");

    let mut verify_client = SignalRClient::connect_with(&host, "hubs/orders", move |c| {
        if secure {
            c.secure();
        } else {
            c.unsecure();
        }
        c.with_port(i32::from(port));
    })
    .await?;

    // 1. ArgumentNormalizationFilter trims whitespace and uppercases ticker symbol.
    let receipt: OrderReceipt = verify_client
        .invoke_with_args("SubmitOrder".to_string(), |args| {
            args.argument("  dxn  ")
                .argument(10i32)
                .argument("  limit buy  ");
        })
        .await?;
    log::info!("normalized receipt #1: {receipt:?}");
    assert_eq!(receipt.symbol, "DXN");
    assert_eq!(receipt.quantity, 10);
    assert_eq!(receipt.note, "limit buy");
    assert!(receipt.accepted);

    // 2. ValidationAndRateLimitFilter short-circuits invalid input with HubException.
    let bad_err = verify_client
        .invoke_with_args::<OrderReceipt, _>("SubmitOrder".to_string(), |args| {
            args.argument("   ").argument(5i32).argument("invalid");
        })
        .await
        .expect_err("blank symbol must fail validation");
    assert_eq!(bad_err.kind(), ErrorKind::Hub);
    assert!(bad_err.to_string().contains("symbol cannot be blank"));

    let neg_err = verify_client
        .invoke_with_args::<OrderReceipt, _>("SubmitOrder".to_string(), |args| {
            args.argument("RUST").argument(-3i32).argument("negative");
        })
        .await
        .expect_err("non-positive quantity must fail validation");
    assert_eq!(neg_err.kind(), ErrorKind::Hub);
    assert!(neg_err.to_string().contains("quantity must be positive"));

    // 3. Exhaust the per-connection sliding-window rate limit (3 allowed per 2s; 1 already sent).
    for seq in 2..=3 {
        let ok: OrderReceipt = verify_client
            .invoke_with_args("SubmitOrder".to_string(), |args| {
                args.argument("rust")
                    .argument(seq)
                    .argument(format!("order #{seq}"));
            })
            .await?;
        assert_eq!(ok.symbol, "RUST");
    }

    let rate_err = verify_client
        .invoke_with_args::<OrderReceipt, _>("SubmitOrder".to_string(), |args| {
            args.argument("RUST").argument(4i32).argument("over limit");
        })
        .await
        .expect_err("4th order inside 2s window must hit rate limit");
    assert_eq!(rate_err.kind(), ErrorKind::Hub);
    assert!(rate_err.to_string().contains("Rate limit exceeded"));

    // 4. Non-HubException internal errors are masked when enable_detailed_errors = false.
    let masked_err = verify_client
        .invoke::<()>("TriggerInternalError".to_string())
        .await
        .expect_err("TriggerInternalError must return an error");
    assert_eq!(masked_err.kind(), ErrorKind::Hub);
    assert!(
        !masked_err
            .to_string()
            .contains("sensitive-db-connection-string"),
        "internal error details must not leak to clients"
    );

    // 5. Inspect audit entries recorded by AuditLoggingFilter.
    let trail: Vec<AuditEntry> = verify_client.invoke("GetAuditTrail".to_string()).await?;
    assert!(trail.iter().any(|e| e.event == "connected"));
    assert!(trail
        .iter()
        .any(|e| e.method.as_deref() == Some("SubmitOrder") && e.outcome == "ok"));
    assert!(trail
        .iter()
        .any(|e| e.outcome.contains("Rate limit exceeded")));

    log::info!("04-filters-and-audit-middleware live verification PASSED!");

    if once_mode {
        verify_client.stop().await;
        return Ok(());
    }

    // Connect a dedicated interactive Rust client so the user's 3-orders-per-2s rate limit window
    // is completely independent of the periodic background peer (`verify_client`).
    let mut ui_client = SignalRClient::connect_with(&host, "hubs/orders", move |c| {
        if secure {
            c.secure();
        } else {
            c.unsecure();
        }
        c.with_port(i32::from(port));
    })
    .await?;

    let (events_tx, _) = broadcast::channel::<UiEvent>(256);
    let ev_tx = events_tx.clone();
    let audit_reg = ui_client.register_typed("AuditEvent", move |_ctx, (entry,): (AuditEntry,)| {
        let _ = ev_tx.send(UiEvent::Audit { entry });
    });

    let mut bg_client = verify_client.clone();
    let bg_task = tokio::spawn(async move {
        let mut order_tick = tokio::time::interval(Duration::from_secs(14));
        order_tick.tick().await;
        let mut seq = 1i32;
        loop {
            order_tick.tick().await;
            let raw_symbol = match seq % 3 {
                0 => "  nvda  ",
                1 => "  aapl  ",
                _ => "  msft  ",
            };
            let qty = (seq % 20) + 1;
            let raw_note = format!("  rust-peer scheduled order #{seq}  ");
            match bg_client
                .invoke_with_args::<OrderReceipt, _>("SubmitOrder".to_string(), |args| {
                    args.argument(raw_symbol).argument(qty).argument(&raw_note);
                })
                .await
            {
                Ok(rec) => {
                    log::info!(
                        "[rust-peer] normalized order #{seq}: '{raw_symbol}' -> '{}' qty={} note='{}'",
                        rec.symbol,
                        rec.quantity,
                        rec.note
                    );
                    seq = seq.wrapping_add(1);
                }
                Err(err) => {
                    log::warn!("[rust-peer] periodic order failed: {err}");
                    break;
                }
            }
        }
    });

    let app_state = AppState {
        server_url: endpoint.clone(),
        ui_client: ui_client.clone(),
        events_tx,
    };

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
        .route("/api/audit", get(api_audit))
        .route("/api/orders", post(api_submit_order))
        .route("/api/orders/burst", post(api_burst_orders))
        .route("/api/internal-error", post(api_internal_error))
        .with_state(app_state);

    let addr = SocketAddr::from(([127, 0, 0, 1], client_port()));
    let listener = TcpListener::bind(addr).await?;
    let local_addr = listener.local_addr()?;
    log::info!(
        "filters-audit-client UI listening on http://{local_addr} (connected via Rust dxn-signalr-client to {endpoint}/hubs/orders)"
    );

    axum::serve(listener, router)
        .with_graceful_shutdown(async {
            let _ = tokio::signal::ctrl_c().await;
            log::info!("shutdown signal received, disconnecting order clients...");
        })
        .await?;

    bg_task.abort();
    audit_reg.unregister();
    ui_client.stop().await;
    verify_client.stop().await;
    Ok(())
}
