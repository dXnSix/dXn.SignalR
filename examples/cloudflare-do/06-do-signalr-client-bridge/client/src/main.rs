//! Interactive Rust `dxn-signalr-client` host for Example 06 (DO Outbound SignalR Client Bridge).
//!
//! Verifies end-to-end quote bridging from the upstream native Tokio SignalR server through the
//! Cloudflare Durable Object outbound SignalR client (`BridgeHubDO` + SQLite `bridge_events`)
//! to a downstream Rust `dxn-signalr-client`, then hosts a local Axum web UI on
//! `127.0.0.1:$CLIENT_PORT` streaming live relayed `EdgeQuote` events over SSE (`/events`).

use std::{
    collections::VecDeque,
    convert::Infallible,
    env,
    net::SocketAddr,
    path::PathBuf,
    sync::Arc,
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
use bytes::Bytes;
use dxn_signalr_client::{CallbackHandler, SignalRClient};
use futures_util::{stream, Stream};
use http::{Method, Request};
use http_body_util::{BodyExt, Full};
use hyper_util::rt::TokioIo;
use serde::{Deserialize, Serialize};
use tokio::{
    net::{TcpListener, TcpStream},
    sync::{broadcast, mpsc, Mutex},
};
use url::Url;

const MAX_LIVE_QUOTES: usize = 60;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct CachedQuote {
    seq: i64,
    symbol: String,
    price: f64,
    received_at_ms: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct BridgeStatus {
    upstream_url: Option<String>,
    ticker: String,
    status: String,
    cached_event_count: usize,
    hibernation_note: String,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
struct LiveQuote {
    symbol: String,
    price: f64,
    seq: i64,
    timestamp_ms: i64,
}

#[derive(Debug, Clone, Serialize)]
#[serde(tag = "type", rename_all = "camelCase")]
enum UiEvent {
    State { snapshot: Box<StateSnapshot> },
    Quote { quote: LiveQuote },
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
struct StateSnapshot {
    connected: bool,
    worker_url: String,
    upstream_url: String,
    bridge_status: Option<BridgeStatus>,
    cached_quotes: Vec<CachedQuote>,
    live_quotes: Vec<LiveQuote>,
}

struct SharedData {
    connected: bool,
    bridge_status: Option<BridgeStatus>,
    cached_quotes: Vec<CachedQuote>,
    live_quotes: VecDeque<LiveQuote>,
}

#[derive(Clone)]
struct AppState {
    worker_url: Url,
    upstream_raw: String,
    web_root: PathBuf,
    downstream: Arc<Mutex<SignalRClient>>,
    data: Arc<Mutex<SharedData>>,
    events_tx: broadcast::Sender<UiEvent>,
}

impl AppState {
    async fn snapshot(&self) -> StateSnapshot {
        let d = self.data.lock().await;
        StateSnapshot {
            connected: d.connected,
            worker_url: self.worker_url.to_string(),
            upstream_url: self.upstream_raw.clone(),
            bridge_status: d.bridge_status.clone(),
            cached_quotes: d.cached_quotes.clone(),
            live_quotes: d.live_quotes.iter().cloned().collect(),
        }
    }

    async fn push_quote(&self, symbol: String, price: f64, seq: i64) {
        let quote = LiveQuote {
            symbol,
            price,
            seq,
            timestamp_ms: now_ms(),
        };
        {
            let mut d = self.data.lock().await;
            if d.live_quotes.len() >= MAX_LIVE_QUOTES {
                d.live_quotes.pop_back();
            }
            d.live_quotes.push_front(quote.clone());
        }
        let _ = self.events_tx.send(UiEvent::Quote { quote });
    }

    async fn broadcast_state(&self) {
        let snapshot = self.snapshot().await;
        let _ = self.events_tx.send(UiEvent::State {
            snapshot: Box::new(snapshot),
        });
    }

    async fn refresh_bridge(&self) -> Result<(BridgeStatus, Vec<CachedQuote>), String> {
        let (status, quotes) = {
            let mut client = self.downstream.lock().await;
            let status: BridgeStatus = client
                .invoke("GetBridgeStatus".to_string())
                .await
                .map_err(|e| e.to_string())?;
            let quotes: Vec<CachedQuote> = client
                .invoke("GetCachedQuotes".to_string())
                .await
                .map_err(|e| e.to_string())?;
            (status, quotes)
        };
        {
            let mut d = self.data.lock().await;
            d.bridge_status = Some(status.clone());
            d.cached_quotes = quotes.clone();
        }
        self.broadcast_state().await;
        Ok((status, quotes))
    }
}

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

fn parse_url_env(name: &str) -> (Url, String, String, Option<i32>, bool) {
    let raw = env::var(name)
        .unwrap_or_else(|_| panic!("{name} must be provided by Aspire (never hardcode ports)"));
    let parsed = Url::parse(&raw).unwrap_or_else(|_| panic!("{name} must be a valid URL"));
    let secure = parsed.scheme() == "https";
    let host = parsed
        .host_str()
        .expect("URL must contain a host")
        .to_string();
    let port = parsed.port().map(i32::from);
    (parsed, raw, host, port, secure)
}

async fn http_post_json(
    base: &Url,
    path_and_query: &str,
    body: Bytes,
) -> Result<(u16, String), String> {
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
        .header("content-type", "application/json")
        .body(Full::new(body))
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
struct PublishUpstreamReq {
    symbol: String,
    price: f64,
}

async fn api_upstream_publish(
    State(st): State<AppState>,
    Json(req): Json<PublishUpstreamReq>,
) -> Result<Json<serde_json::Value>, (StatusCode, Json<serde_json::Value>)> {
    let symbol = if req.symbol.trim().is_empty() {
        "DXN".to_string()
    } else {
        req.symbol.trim().to_ascii_uppercase()
    };
    let payload = serde_json::json!({
        "symbol": symbol,
        "price": req.price
    })
    .to_string();

    let (status, body) = http_post_json(
        &st.worker_url,
        "/api/upstream/publish",
        Bytes::from(payload),
    )
    .await
    .map_err(|err| {
        (
            StatusCode::BAD_GATEWAY,
            Json(serde_json::json!({ "error": err })),
        )
    })?;
    Ok(Json(serde_json::json!({ "status": status, "body": body })))
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ConnectBridgeReq {
    ticker: Option<String>,
}

async fn api_bridge_connect(
    State(st): State<AppState>,
    Json(req): Json<ConnectBridgeReq>,
) -> Result<Json<serde_json::Value>, (StatusCode, Json<serde_json::Value>)> {
    let ticker = req
        .ticker
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or("DXN")
        .to_ascii_uppercase();
    let status: BridgeStatus = {
        let mut client = st.downstream.lock().await;
        client
            .invoke_with_args("ConnectUpstream".to_string(), |a| {
                a.argument(&st.upstream_raw).argument(&ticker);
            })
            .await
            .map_err(|e| {
                (
                    StatusCode::BAD_GATEWAY,
                    Json(serde_json::json!({ "error": e.to_string() })),
                )
            })?
    };
    let (_, quotes) = st.refresh_bridge().await.map_err(|err| {
        (
            StatusCode::BAD_GATEWAY,
            Json(serde_json::json!({ "error": err })),
        )
    })?;
    Ok(Json(serde_json::json!({
        "bridgeStatus": status,
        "cachedQuotes": quotes
    })))
}

async fn api_bridge_refresh(
    State(st): State<AppState>,
) -> Result<Json<serde_json::Value>, (StatusCode, Json<serde_json::Value>)> {
    let (status, quotes) = st.refresh_bridge().await.map_err(|err| {
        (
            StatusCode::BAD_GATEWAY,
            Json(serde_json::json!({ "error": err })),
        )
    })?;
    Ok(Json(serde_json::json!({
        "bridgeStatus": status,
        "cachedQuotes": quotes
    })))
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let run_once = env::args().any(|arg| arg == "--once");
    let (worker_url, edge_raw, edge_host, edge_port, edge_secure) = parse_url_env("SIGNALR_URL");
    let (_, upstream_raw, upstream_host, upstream_port, upstream_secure) =
        parse_url_env("UPSTREAM_SIGNALR_URL");

    println!("[06-do-signalr-client-bridge] Edge DO: {edge_raw}");
    println!("[06-do-signalr-client-bridge] Upstream Tokio Server: {upstream_raw}");

    let mut downstream = SignalRClient::new(&edge_host, "hubs/edge", |c| {
        if edge_secure {
            c.secure();
        } else {
            c.unsecure();
        }
        if let Some(p) = edge_port {
            c.with_port(p);
        }
    })?;

    let (quote_tx, mut quote_rx) = mpsc::unbounded_channel::<(String, f64, i64)>();
    let on_quote = downstream.register_typed(
        "EdgeQuote",
        move |_ctx, (symbol, price, seq): (String, f64, i64)| {
            let _ = quote_tx.send((symbol, price, seq));
        },
    );

    downstream.start().await?;

    let status: BridgeStatus = downstream
        .invoke_with_args("ConnectUpstream".to_string(), |a| {
            a.argument(&upstream_raw).argument("DXN");
        })
        .await?;
    println!(
        "[DO Bridge] ConnectUpstream -> status='{}', ticker='{}', upstream={:?}",
        status.status, status.ticker, status.upstream_url
    );

    let (s0, p0, q0) = tokio::time::timeout(Duration::from_secs(10), quote_rx.recv())
        .await?
        .ok_or("downstream client did not receive initial bridged snapshot")?;
    println!("[Downstream Edge Client] Received bridged snapshot: {s0} @ {p0:.2} (seq={q0})");

    let mut upstream_publisher = SignalRClient::connect_with(&upstream_host, "hubs/market", |c| {
        if upstream_secure {
            c.secure();
        } else {
            c.unsecure();
        }
        if let Some(p) = upstream_port {
            c.with_port(p);
        }
    })
    .await?;

    let mut initial_live = VecDeque::new();
    initial_live.push_front(LiveQuote {
        symbol: s0,
        price: p0,
        seq: q0,
        timestamp_ms: now_ms(),
    });

    for (seq, price) in [(1i64, 142.50f64), (2i64, 143.25f64)] {
        upstream_publisher
            .send_with_args("PublishQuote".to_string(), |a| {
                a.argument("DXN").argument(price).argument(seq);
            })
            .await?;

        let (sym, pr, got_seq) = tokio::time::timeout(Duration::from_secs(5), quote_rx.recv())
            .await?
            .ok_or("downstream client missed bridged EdgeQuote")?;
        println!(
            "[Downstream Edge Client] Received bridged quote: {sym} @ {pr:.2} (seq={got_seq})"
        );
        assert_eq!(sym, "DXN");
        assert_eq!(got_seq, seq);
        initial_live.push_front(LiveQuote {
            symbol: sym,
            price: pr,
            seq: got_seq,
            timestamp_ms: now_ms(),
        });
    }

    let cached: Vec<CachedQuote> = downstream.invoke("GetCachedQuotes".to_string()).await?;
    assert!(
        cached.len() >= 3,
        "expected at least 3 cached quotes in DO SQLite"
    );
    let final_status: BridgeStatus = downstream.invoke("GetBridgeStatus".to_string()).await?;

    if run_once {
        on_quote.unregister();
        upstream_publisher.disconnect();
        downstream.disconnect();
        println!("[06-do-signalr-client-bridge] Verification passed (--once mode exiting).");
        return Ok(());
    }

    let web_root = env::var("WEB_ROOT")
        .map(PathBuf::from)
        .unwrap_or_else(|_| PathBuf::from("web"));
    let (events_tx, _) = broadcast::channel::<UiEvent>(128);

    let downstream_arc = Arc::new(Mutex::new(downstream));
    let state = AppState {
        worker_url,
        upstream_raw,
        web_root,
        downstream: downstream_arc.clone(),
        data: Arc::new(Mutex::new(SharedData {
            connected: true,
            bridge_status: Some(final_status),
            cached_quotes: cached,
            live_quotes: initial_live,
        })),
        events_tx,
    };

    // Relay live EdgeQuote arrivals to SSE + refresh DO SQLite cache, and emit periodic market ticks.
    let relay_state = state.clone();
    let relay_task = tokio::spawn(async move {
        let mut pub_client = upstream_publisher;
        let mut tick = tokio::time::interval(Duration::from_secs(20));
        tick.tick().await;
        let mut next_seq: i64 = 3;
        let mut price: f64 = 143.25;
        let deltas = [0.45, -0.20, 0.80, -0.35, 0.60, -0.15];

        loop {
            tokio::select! {
                _ = tick.tick() => {
                    let delta = deltas[(next_seq as usize) % deltas.len()];
                    price = ((price + delta) * 100.0).round() / 100.0;
                    let seq = next_seq;
                    next_seq += 1;
                    let _ = pub_client
                        .send_with_args("PublishQuote".to_string(), |a| {
                            a.argument("DXN").argument(price).argument(seq);
                        })
                        .await;
                }
                Some((sym, pr, got_seq)) = quote_rx.recv() => {
                    println!("[Live Bridged EdgeQuote] {sym} @ {pr:.2} (seq={got_seq})");
                    relay_state.push_quote(sym, pr, got_seq).await;
                    let _ = relay_state.refresh_bridge().await;
                }
                else => break,
            }
        }
        pub_client.disconnect();
    });

    let app = Router::new()
        .route("/health", get(|| async { "ok" }))
        .route("/", get(get_index))
        .route("/style.css", get(get_css))
        .route("/app.js", get(get_js))
        .route("/api/state", get(get_state))
        .route("/events", get(get_events))
        .route("/api/upstream/publish", post(api_upstream_publish))
        .route("/api/bridge/connect", post(api_bridge_connect))
        .route("/api/bridge/refresh", post(api_bridge_refresh))
        .with_state(state);

    let bind_port: u16 = env::var("CLIENT_PORT")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(0);
    let listener = TcpListener::bind(SocketAddr::from(([127, 0, 0, 1], bind_port))).await?;
    let local_addr = listener.local_addr()?;
    println!(
        "[06-do-signalr-client-bridge] Rust dxn-signalr-client interactive UI listening on http://{local_addr}"
    );

    axum::serve(listener, app)
        .with_graceful_shutdown(async {
            let _ = tokio::signal::ctrl_c().await;
            println!("[06-do-signalr-client-bridge] Shutting down client UI...");
        })
        .await?;

    relay_task.abort();
    on_quote.unregister();
    downstream_arc.lock().await.disconnect();
    println!("[06-do-signalr-client-bridge] Stopped cleanly.");
    Ok(())
}
