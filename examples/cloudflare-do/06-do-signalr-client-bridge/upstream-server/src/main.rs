//! Upstream native Tokio SignalR server (`MarketFeedHub` at `/hubs/market`).
//!
//! A Cloudflare Durable Object (`BridgeHubDO`) connects outbound to this server as a SignalR
//! client, subscribes to a ticker group, caches received quotes in DO SQLite, and fans them out
//! to downstream hibernating edge clients.

use std::{env, net::SocketAddr, sync::Arc};

use axum::{routing::get, Router};
use dxn_signalr_server::{
    DefaultHubActivator, DefaultHubDispatcher, DefaultHubLifetimeManager,
    DefaultHubProtocolResolver, DefaultUserIdProvider, DynamicHub, EncodedArg, HubBuilder,
    HubConnectionHandler, HubOptions, ServiceProvider, SystemClock,
};
use dxn_signalr_server_tokio::{
    ConnectionOptions, HttpConnectionDispatcher, HttpConnectionDispatcherOptions,
    HttpConnectionManager, SignalRRouterExt,
};
use tokio::net::TcpListener;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let port: u16 = env::var("PORT")
        .expect("PORT must be provided by Aspire (never hardcode ports)")
        .parse()?;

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
            .method("PublishQuote", |ctx, args, _| {
                Box::pin(async move {
                    let symbol: String = args[0].decode()?;
                    let price: f64 = args[1].decode()?;
                    let seq: i64 = args[2].decode()?;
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
        lifetime,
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

    let app = Router::new()
        .route(
            "/",
            get(|| async {
                "{\"example\":\"06-do-signalr-client-bridge-upstream\",\"status\":\"ready\",\"hub\":\"/hubs/market\",\"health\":\"/health\"}"
            }),
        )
        .route("/health", get(|| async { "ok" }))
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
