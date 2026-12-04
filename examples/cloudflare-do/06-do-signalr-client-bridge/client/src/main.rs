//! Live `dxn-signalr-client` companion for Example 06 (SignalR Client Inside a Cloudflare DO Bridge).
//!
//! Orchestrates the full end-to-end flow:
//! 1. Connects a downstream edge client to the Cloudflare DO hub (`/hubs/edge`).
//! 2. Tells the Cloudflare DO to connect outbound as a SignalR client to the upstream Tokio
//!    SignalR server (`UPSTREAM_SIGNALR_URL/hubs/market`) and subscribe to ticker `"DXN"`.
//! 3. Verifies the upstream initial snapshot (`seq=0`) arrives downstream through the DO bridge.
//! 4. Connects an upstream publisher client to the Tokio server, publishes live quotes (`seq=1`,
//!    `seq=2`), verifies both arrive at the downstream client AND are cached in DO SQLite.
//! 5. Stays connected live publishing periodic upstream market ticks & logging relayed quotes
//!    until Ctrl+C (pass `--once` to exit after verification).

use std::{env, time::Duration};

use dxn_signalr_client::{CallbackHandler, SignalRClient};
use serde::Deserialize;
use tokio::sync::mpsc;
use url::Url;

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct CachedQuote {
    seq: i64,
    symbol: String,
    price: f64,
    received_at_ms: i64,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct BridgeStatus {
    upstream_url: Option<String>,
    ticker: String,
    status: String,
    cached_event_count: usize,
    hibernation_note: String,
}

fn parse_url_env(name: &str) -> (String, String, Option<i32>, bool) {
    let raw = env::var(name)
        .unwrap_or_else(|_| panic!("{name} must be provided by Aspire (never hardcode ports)"));
    let parsed = Url::parse(&raw).unwrap_or_else(|_| panic!("{name} must be a valid URL"));
    let secure = parsed.scheme() == "https";
    let host = parsed
        .host_str()
        .expect("URL must contain a host")
        .to_string();
    let port = parsed.port().map(i32::from);
    (raw, host, port, secure)
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let run_once = env::args().any(|arg| arg == "--once");
    let (edge_raw, edge_host, edge_port, edge_secure) = parse_url_env("SIGNALR_URL");
    let (upstream_raw, upstream_host, upstream_port, upstream_secure) =
        parse_url_env("UPSTREAM_SIGNALR_URL");

    println!("[06-do-signalr-client-bridge] Edge DO: {edge_raw}");
    println!("[06-do-signalr-client-bridge] Upstream Tokio Server: {upstream_raw}");

    // 1. Connect downstream edge client to Cloudflare DO `/hubs/edge`.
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

    // 2. Ask the Cloudflare DO to connect outbound as a SignalR client to `upstream-server`.
    let status: BridgeStatus = downstream
        .invoke_with_args("ConnectUpstream".to_string(), |a| {
            a.argument(&upstream_raw).argument("DXN");
        })
        .await?;
    println!(
        "[DO Bridge] ConnectUpstream -> status='{}', ticker='{}', upstream={:?}",
        status.status, status.ticker, status.upstream_url
    );
    println!("[DO Bridge] Architecture note: {}", status.hibernation_note);

    // Wait for the initial snapshot (`seq=0`) pushed by `MarketFeedHub::SubscribeTicker`.
    let (s0, p0, q0) = tokio::time::timeout(Duration::from_secs(10), quote_rx.recv())
        .await?
        .ok_or("downstream client did not receive initial bridged snapshot")?;
    println!("[Downstream Edge Client] Received bridged snapshot: {s0} @ {p0:.2} (seq={q0})");

    // 3. Connect an upstream publisher to the native Tokio SignalR server and publish live quotes.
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
    }

    // 4. Verify all received quotes were durably cached in DO SQLite `bridge_events`.
    let cached: Vec<CachedQuote> = downstream.invoke("GetCachedQuotes".to_string()).await?;
    println!("[DO SQLite Cache] Stored {} quotes:", cached.len());
    for q in &cached {
        println!(
            "  - seq={} symbol={} price={:.2} received_at_ms={}",
            q.seq, q.symbol, q.price, q.received_at_ms
        );
    }
    assert!(
        cached.len() >= 3,
        "expected at least 3 cached quotes in DO SQLite"
    );

    let final_status: BridgeStatus = downstream.invoke("GetBridgeStatus".to_string()).await?;
    println!(
        "[DO Bridge Final] status='{}', cached_events={}",
        final_status.status, final_status.cached_event_count
    );

    if !run_once {
        println!(
            "[06-do-signalr-client-bridge] Verification passed — streaming live upstream market ticks every 20s (Ctrl+C to stop)."
        );
        let mut tick = tokio::time::interval(Duration::from_secs(20));
        tick.tick().await;
        let mut next_seq: i64 = 3;
        let mut price: f64 = 143.25;
        let deltas = [0.45, -0.20, 0.80, -0.35, 0.60, -0.15];

        loop {
            tokio::select! {
                _ = tokio::signal::ctrl_c() => {
                    println!("[06-do-signalr-client-bridge] Shutting down live bridge companion...");
                    break;
                }
                _ = tick.tick() => {
                    let delta = deltas[(next_seq as usize) % deltas.len()];
                    price = ((price + delta) * 100.0).round() / 100.0;
                    let seq = next_seq;
                    next_seq += 1;
                    if let Err(err) = upstream_publisher
                        .send_with_args("PublishQuote".to_string(), |a| {
                            a.argument("DXN").argument(price).argument(seq);
                        })
                        .await
                    {
                        eprintln!("[06-do-signalr-client-bridge] Upstream publish error: {err}");
                    }
                }
                Some((sym, pr, got_seq)) = quote_rx.recv() => {
                    println!("[Live Bridged EdgeQuote] {sym} @ {pr:.2} (seq={got_seq})");
                }
            }
        }
    }

    on_quote.unregister();
    upstream_publisher.disconnect();
    downstream.disconnect();
    println!("[06-do-signalr-client-bridge] Demo completed successfully.");
    Ok(())
}
