//! Upstream native Tokio SignalR server (`MarketFeedHub` at `/hubs/market`).
//!
//! A Cloudflare Durable Object (`BridgeHubDO`) connects outbound to this server as a SignalR
//! client, subscribes to a ticker group, caches received quotes in DO SQLite, and fans them out
//! to downstream hibernating edge clients.

use std::{
    env,
    net::SocketAddr,
    sync::{
        atomic::{AtomicI64, Ordering},
        Arc,
    },
};

use axum::{
    extract::State,
    routing::{get, post},
    Json, Router,
};
use dxn_signalr_server::{
    DefaultHubActivator, DefaultHubDispatcher, DefaultHubLifetimeManager,
    DefaultHubProtocolResolver, DefaultUserIdProvider, DynamicHub, EncodedArg, HubBuilder,
    HubConnectionHandler, HubLifetimeManager, HubOptions, ServiceProvider, SystemClock,
};
use dxn_signalr_server_tokio::{
    ConnectionOptions, HttpConnectionDispatcher, HttpConnectionDispatcherOptions,
    HttpConnectionManager, SignalRRouterExt,
};
use serde::{Deserialize, Serialize};
use tokio::net::TcpListener;

#[derive(Clone)]
struct UpstreamAppState {
    lifetime: Arc<DefaultHubLifetimeManager>,
    next_seq: Arc<AtomicI64>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct PublishQuoteHttpRequest {
    symbol: String,
    price: f64,
    seq: Option<i64>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct PublishQuoteHttpResponse {
    symbol: String,
    price: f64,
    seq: i64,
}

async fn publish_quote_http(
    State(state): State<UpstreamAppState>,
    Json(req): Json<PublishQuoteHttpRequest>,
) -> Json<PublishQuoteHttpResponse> {
    let seq = match req.seq {
        Some(explicit) if explicit > 0 => {
            state.next_seq.fetch_max(explicit + 1, Ordering::Relaxed);
            explicit
        }
        _ => state.next_seq.fetch_add(1, Ordering::Relaxed),
    };
    println!(
        "[upstream-server] HTTP /api/publish quote: {} @ {:.2} (seq={seq})",
        req.symbol, req.price
    );
    let _ = state
        .lifetime
        .send_group(
            &req.symbol,
            "QuoteUpdated",
            &[
                EncodedArg::from(req.symbol.clone()),
                EncodedArg::Json(serde_json::json!(req.price)),
                EncodedArg::from(seq),
            ],
        )
        .await;
    Json(PublishQuoteHttpResponse {
        symbol: req.symbol,
        price: req.price,
        seq,
    })
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let port: u16 = env::var("PORT")
        .expect("PORT must be provided by Aspire (never hardcode ports)")
        .parse()?;

    let next_seq = Arc::new(AtomicI64::new(100));
    let hub_seq = next_seq.clone();

    let descriptor = Arc::new(
        HubBuilder::new("MarketFeedHub")
            .method("SubscribeTicker", |ctx, args, _| {
                Box::pin(async move {
                    let symbol: String = args[0].decode()?;
                    ctx.groups
                        .add_to_group(ctx.context.connection_id(), &symbol)
                        .await?;
                    println!(
                        "[upstream-server] Connection {} subscribed to ticker '{symbol}'",
                        ctx.context.connection_id()
                    );
                    // Send an immediate snapshot quote to the newly subscribed bridge DO.
                    ctx.clients
                        .caller()
                        .send_core(
                            "QuoteUpdated",
                            &[
                                EncodedArg::from(symbol),
                                EncodedArg::Json(serde_json::json!(100.0f64)),
                                EncodedArg::from(0i64),
                            ],
                        )
                        .await?;
                    Ok(None)
                })
            })
            .expect("register SubscribeTicker")
            .method("PublishQuote", move |ctx, args, _| {
                let seq_counter = hub_seq.clone();
                Box::pin(async move {
                    let symbol: String = args[0].decode()?;
                    let price: f64 = args[1].decode()?;
                    let seq: i64 = args[2].decode()?;
                    seq_counter.fetch_max(seq + 1, Ordering::Relaxed);
                    println!(
                        "[upstream-server] Publishing quote: {symbol} @ {price:.2} (seq={seq})"
                    );
                    ctx.clients
                        .group(symbol.clone())
                        .send_core(
                            "QuoteUpdated",
                            &[
                                EncodedArg::from(symbol),
                                EncodedArg::Json(serde_json::json!(price)),
                                EncodedArg::from(seq),
                            ],
                        )
                        .await?;
                    Ok(None)
                })
            })
            .expect("register PublishQuote")
            .build(),
    );

    let lifetime = Arc::new(DefaultHubLifetimeManager::new());
    let dispatcher = Arc::new(DefaultHubDispatcher::new(
        descriptor,
        Arc::new(DefaultHubActivator::<DynamicHub>::default()),
        lifetime.clone(),
        HubOptions::default(),
        Arc::new(ServiceProvider::new()),
    ));
    let clock = Arc::new(SystemClock);
    let hub_handler = Arc::new(HubConnectionHandler::new(
        dispatcher,
        lifetime.clone(),
        Arc::new(DefaultHubProtocolResolver::default()),
        Arc::new(DefaultUserIdProvider),
        HubOptions::default(),
        clock.clone(),
    ));

    let manager = Arc::new(HttpConnectionManager::new(
        ConnectionOptions::default(),
        clock,
    ));
    let http_dispatcher = Arc::new(HttpConnectionDispatcher::new(manager));

    let app_state = UpstreamAppState { lifetime, next_seq };

    let app = Router::new()
        .route(
            "/",
            get(|| async {
                "{\"example\":\"06-do-signalr-client-bridge-upstream\",\"status\":\"ready\",\"hub\":\"/hubs/market\",\"health\":\"/health\"}"
            }),
        )
        .route("/health", get(|| async { "ok" }))
        .route("/api/publish", post(publish_quote_http))
        .with_state(app_state)
        .map_hub(
            "/hubs/market",
            http_dispatcher,
            hub_handler,
            HttpConnectionDispatcherOptions::default(),
        );

    let addr = SocketAddr::from(([127, 0, 0, 1], port));
    let listener = TcpListener::bind(addr).await?;
    println!("[upstream-server] Listening on http://{addr} (SignalR hub: /hubs/market)");
    axum::serve(listener, app).await?;
    Ok(())
}
