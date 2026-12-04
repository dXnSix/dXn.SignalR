use std::{
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    },
    time::Duration,
};

use dxn_signalr_client::{CallbackHandler, SignalRClient};
use futures::StreamExt;
use serde::Deserialize;
use tokio::sync::Notify;

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct StockQuote {
    symbol: String,
    price: f64,
    sequence: u64,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct TickerStats {
    broadcast_ticks: u64,
    started_streams: u64,
    canceled_streams: u64,
    json_frame_bytes: usize,
    messagepack_frame_bytes: usize,
    cached_protocols: usize,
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

async fn wait_for_count(
    counter: &Arc<AtomicUsize>,
    notify: &Arc<Notify>,
    min_count: usize,
) -> Result<usize, Box<dyn std::error::Error>> {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        let cur = counter.load(Ordering::SeqCst);
        if cur >= min_count {
            return Ok(cur);
        }
        if tokio::time::Instant::now() >= deadline {
            return Err(format!("timed out waiting for {min_count} ticks (got {cur})").into());
        }
        let _ = tokio::time::timeout(Duration::from_millis(100), notify.notified()).await;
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
    log::info!("connecting simultaneous JSON and MessagePack clients to {endpoint}/hubs/ticker");

    // Client 1: JSON hub protocol
    let mut json_client = SignalRClient::connect_with(&host, "hubs/ticker", move |c| {
        if secure {
            c.secure();
        } else {
            c.unsecure();
        }
        c.with_port(i32::from(port));
    })
    .await?;

    // Client 2: MessagePack hub protocol
    let mut msgpack_client = SignalRClient::connect_with(&host, "hubs/ticker", move |c| {
        if secure {
            c.secure();
        } else {
            c.unsecure();
        }
        c.with_port(i32::from(port));
        c.with_messagepack_protocol();
    })
    .await?;

    let json_ticks = Arc::new(AtomicUsize::new(0));
    let json_notify = Arc::new(Notify::new());
    let mp_ticks = Arc::new(AtomicUsize::new(0));
    let mp_notify = Arc::new(Notify::new());

    let jt = json_ticks.clone();
    let jn = json_notify.clone();
    let json_reg =
        json_client.register_typed("MarketTick", move |_ctx, (quote,): (StockQuote,)| {
            let n = jt.fetch_add(1, Ordering::SeqCst) + 1;
            if n <= 3 {
                log::info!(
                    "[json] MarketTick #{n}: {} @ {:.2} (seq={})",
                    quote.symbol,
                    quote.price,
                    quote.sequence
                );
            }
            jn.notify_waiters();
        });

    let mt = mp_ticks.clone();
    let mn = mp_notify.clone();
    let mp_reg =
        msgpack_client.register_typed("MarketTick", move |_ctx, (quote,): (StockQuote,)| {
            let n = mt.fetch_add(1, Ordering::SeqCst) + 1;
            if n <= 3 {
                log::info!(
                    "[messagepack] MarketTick #{n}: {} @ {:.2} (seq={})",
                    quote.symbol,
                    quote.price,
                    quote.sequence
                );
            }
            mn.notify_waiters();
        });

    // 1. Verify unary HubBuilder invocation over both JSON and MessagePack.
    let q_json: StockQuote = json_client
        .invoke_with_args("GetQuote".to_string(), |args| {
            args.argument("AAPL");
        })
        .await?;
    let q_mp: StockQuote = msgpack_client
        .invoke_with_args("GetQuote".to_string(), |args| {
            args.argument("NVDA");
        })
        .await?;
    log::info!(
        "unary quotes: {}={:.2} (json), {}={:.2} (messagepack)",
        q_json.symbol,
        q_json.price,
        q_mp.symbol,
        q_mp.price
    );

    // 2. Verify out-of-band HubContext broadcasts reach both JSON and MessagePack clients.
    let j_count = wait_for_count(&json_ticks, &json_notify, 3).await?;
    let m_count = wait_for_count(&mp_ticks, &mp_notify, 3).await?;
    log::info!("received out-of-band HubContext broadcasts: json={j_count}, messagepack={m_count}");

    // 3. Server-to-client ServerStream + early CancelInvocation via drop(stream).
    let mut stream = msgpack_client
        .enumerate_with_args::<StockQuote, _>("StreamQuotes".to_string(), |args| {
            args.argument("AAPL").argument(500u32);
        })
        .await;
    let mut received_stream_items = Vec::new();
    while let Some(item) = stream.next().await {
        log::info!(
            "[stream] {} @ {:.2} (seq={})",
            item.symbol,
            item.price,
            item.sequence
        );
        received_stream_items.push(item);
        if received_stream_items.len() == 4 {
            break;
        }
    }
    assert_eq!(received_stream_items.len(), 4);
    // Dropping an open ManualStream sends CancelInvocation to the server.
    drop(stream);

    // Give the server a short window to process CancelInvocation and drop LiveQuoteStream.
    let mut canceled_observed = false;
    for _ in 0..20 {
        let stats: TickerStats = json_client.invoke("GetStats".to_string()).await?;
        if stats.canceled_streams >= 1 {
            log::info!(
                "server stats: broadcast_ticks={}, started_streams={}, canceled_streams={}, \
                 json_frame={}B, messagepack_frame={}B, cached_protocols={}",
                stats.broadcast_ticks,
                stats.started_streams,
                stats.canceled_streams,
                stats.json_frame_bytes,
                stats.messagepack_frame_bytes,
                stats.cached_protocols
            );
            assert_eq!(stats.cached_protocols, 2);
            assert!(stats.messagepack_frame_bytes < stats.json_frame_bytes);
            canceled_observed = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(
        canceled_observed,
        "expected server to observe CancelInvocation on StreamQuotes"
    );

    log::info!("02-builder-stock-ticker live verification PASSED!");

    if once_mode {
        json_reg.unregister();
        mp_reg.unregister();
        json_client.stop().await;
        msgpack_client.stop().await;
        return Ok(());
    }

    log::info!(
        "JSON and MessagePack Rust subscribers staying online consuming live MarketTicks... (Ctrl+C to stop)"
    );
    let mut report_interval = tokio::time::interval(Duration::from_secs(12));
    report_interval.tick().await;
    let ctrl_c = tokio::signal::ctrl_c();
    tokio::pin!(ctrl_c);

    loop {
        tokio::select! {
            _ = &mut ctrl_c => {
                log::info!("shutdown signal received, disconnecting ticker clients...");
                break;
            }
            _ = report_interval.tick() => {
                match json_client.invoke::<TickerStats>("GetStats".to_string()).await {
                    Ok(stats) => {
                        log::info!(
                            "[live-subscribers] ticks_rx(json={}, msgpack={}) | server(broadcasts={}, streams={} started / {} canceled)",
                            json_ticks.load(Ordering::SeqCst),
                            mp_ticks.load(Ordering::SeqCst),
                            stats.broadcast_ticks,
                            stats.started_streams,
                            stats.canceled_streams
                        );
                    }
                    Err(err) => {
                        log::warn!("[live-subscribers] GetStats failed: {err}");
                        break;
                    }
                }
            }
        }
    }

    json_reg.unregister();
    mp_reg.unregister();
    json_client.stop().await;
    msgpack_client.stop().await;
    Ok(())
}
