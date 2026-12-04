use std::time::Duration;

use dxn_signalr_client::{CallbackHandler, InvocationContext, SignalRClient};
use futures::{channel::mpsc, SinkExt, StreamExt};
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
struct PriceTick {
    symbol: String,
    sequence: u32,
    price: f64,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
struct SensorReading {
    sequence: u32,
    temperature_c: f64,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
struct UploadSummary {
    sensor_id: String,
    count: u32,
    min_c: f64,
    max_c: f64,
    average_c: f64,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
struct OrderProposal {
    order_id: String,
    symbol: String,
    quantity: u32,
    limit_price: f64,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
struct ApprovalDecision {
    order_id: String,
    approved: bool,
    reason: String,
}

fn parse_endpoint(url: &str) -> Result<(bool, String, Option<i32>), String> {
    let (secure, rest) = if let Some(rest) = url.strip_prefix("https://") {
        (true, rest)
    } else if let Some(rest) = url.strip_prefix("http://") {
        (false, rest)
    } else {
        return Err(format!("SIGNALR_URL must be http(s): {url}"));
    };
    let authority = rest.split('/').next().unwrap_or_default();
    let (host, port) = match authority.rsplit_once(':') {
        Some((h, p)) => (
            h.to_string(),
            Some(
                p.parse::<i32>()
                    .map_err(|e| format!("invalid port in {url}: {e}"))?,
            ),
        ),
        None => (authority.to_string(), None),
    };
    Ok((secure, host, port))
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    env_logger::Builder::from_env(env_logger::Env::default().default_filter_or("info")).init();

    let once_mode = std::env::args().any(|a| a == "--once");
    let base_url = std::env::var("SIGNALR_URL").map_err(|_| {
        "SIGNALR_URL is not set. Run via `aspire run` or pass SIGNALR_URL=http://127.0.0.1:<port>."
    })?;
    let (secure, host, port) = parse_endpoint(&base_url)?;

    log::info!("Connecting streaming client to {base_url}/streaming");
    let mut client = SignalRClient::connect_with(&host, "streaming", |c| {
        if secure {
            c.secure();
        } else {
            c.unsecure();
        }
        if let Some(port) = port {
            c.with_port(port);
        }
    })
    .await?;

    // 1. Server-to-client streaming (`enumerate_with_args`) with early cancellation.
    log::info!("--- 1. Server-to-client streaming with early cancellation ---");
    let mut ticks = client
        .enumerate_with_args::<PriceTick, _>("StreamPrices".to_string(), |args| {
            args.argument("DXN").argument(100_u32);
        })
        .await;

    let mut received_ticks = 0_u32;
    while let Some(tick) = ticks.next().await {
        received_ticks += 1;
        log::info!(
            "[PriceTick #{received_ticks}] {} seq={} price={:.2}",
            tick.symbol,
            tick.sequence,
            tick.price
        );
        if received_ticks == 5 {
            log::info!("Dropping ManualStream early after 5 ticks to send CancelInvocation.");
            break;
        }
    }
    drop(ticks);
    assert_eq!(received_ticks, 5);

    tokio::time::sleep(Duration::from_millis(200)).await;
    let canceled_count: u32 = client.invoke("CanceledStreamCount".to_string()).await?;
    log::info!("Server recorded {canceled_count} canceled stream(s).");
    assert!(
        canceled_count >= 1,
        "expected server to observe stream cancellation"
    );

    // 2. Client-to-server bounded upload stream (`ArgumentConfiguration::stream`).
    log::info!("--- 2. Client-to-server bounded upload stream ---");
    let (mut upload_tx, upload_rx) = mpsc::channel::<SensorReading>(4);
    let producer = tokio::spawn(async move {
        let temps = [21.4, 22.1, 23.8, 22.9, 24.5, 23.2];
        for (idx, temp) in temps.into_iter().enumerate() {
            let reading = SensorReading {
                sequence: (idx + 1) as u32,
                temperature_c: temp,
            };
            if upload_tx.send(reading).await.is_err() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    });

    let summary: UploadSummary = client
        .invoke_with_args("UploadReadings".to_string(), |args| {
            args.argument("rust-lab-sensor").stream(upload_rx);
        })
        .await?;
    producer.await?;

    log::info!(
        "Upload summary for '{}': count={} min={:.1} C max={:.1} C avg={:.2} C",
        summary.sensor_id,
        summary.count,
        summary.min_c,
        summary.max_c,
        summary.average_c
    );
    assert_eq!(summary.count, 6);

    // 3. Bidirectional server-to-client `ClientResult` callback.
    log::info!("--- 3. Bidirectional server-to-client ClientResult ---");
    let on_approve = client.register("ApproveOrder", |mut ctx| {
        if !ctx.expects_result() {
            return;
        }
        let proposal = ctx.argument::<OrderProposal>(0);
        InvocationContext::spawn(async move {
            match proposal {
                Ok(order) => {
                    let approved = order.quantity <= 100 && order.limit_price <= 200.0;
                    let decision = ApprovalDecision {
                        order_id: order.order_id.clone(),
                        approved,
                        reason: if approved {
                            "Auto-approved by Rust client (qty <= 100 & price <= $200)".to_string()
                        } else {
                            "Rejected by Rust client risk limit (qty > 100 or price > $200)"
                                .to_string()
                        },
                    };
                    log::info!(
                        "[Rust ClientResult <- ApproveOrder] order={} -> approved={} ({})",
                        decision.order_id,
                        decision.approved,
                        decision.reason
                    );
                    if let Err(err) = ctx.complete(decision).await {
                        log::error!("Failed to send ClientResult completion: {err}");
                    }
                }
                Err(err) => {
                    let _ = ctx.fail(format!("Invalid OrderProposal: {err}")).await;
                }
            }
        });
    });

    let approved_order: ApprovalDecision = client
        .invoke_with_args("RequestOrderApproval".to_string(), |args| {
            args.argument(OrderProposal {
                order_id: "ORD-1001".to_string(),
                symbol: "DXN".to_string(),
                quantity: 25,
                limit_price: 145.0,
            });
        })
        .await?;
    assert!(approved_order.approved);

    let rejected_order: ApprovalDecision = client
        .invoke_with_args("RequestOrderApproval".to_string(), |args| {
            args.argument(OrderProposal {
                order_id: "ORD-1002".to_string(),
                symbol: "DXN".to_string(),
                quantity: 500,
                limit_price: 250.0,
            });
        })
        .await?;
    assert!(!rejected_order.approved);

    if once_mode {
        on_approve.unregister();
        client.stop().await;
        log::info!("03-streaming-and-uploads (--once) completed cleanly.");
        return Ok(());
    }

    // Register as the live Rust ApproveOrder worker so the browser console can route ClientResult requests to us!
    client
        .invoke::<()>("RegisterRiskWorker".to_string())
        .await?;
    log::info!(
        "Rust streaming client is now live (conn={:?}), serving ApproveOrder ClientResult callbacks and running periodic uploads (Ctrl+C to stop)...",
        client.connection_id()
    );

    let ctrl_c = tokio::signal::ctrl_c();
    tokio::pin!(ctrl_c);
    let mut periodic = tokio::time::interval(Duration::from_secs(15));
    periodic.tick().await;
    let mut cycle = 0_u32;

    loop {
        tokio::select! {
            _ = &mut ctrl_c => {
                log::info!("Shutdown signal received; stopping streaming client...");
                break;
            }
            _ = periodic.tick() => {
                cycle += 1;
                let (mut tx, rx) = mpsc::channel::<SensorReading>(4);
                let base_temp = 20.5 + f64::from(cycle % 6);
                let prod = tokio::spawn(async move {
                    for i in 1..=4_u32 {
                        let _ = tx
                            .send(SensorReading {
                                sequence: i,
                                temperature_c: base_temp + f64::from(i) * 0.4,
                            })
                            .await;
                        tokio::time::sleep(Duration::from_millis(60)).await;
                    }
                });
                let sensor_name = format!("rust-periodic-{cycle:02}");
                match client
                    .invoke_with_args::<UploadSummary, _>("UploadReadings".to_string(), |args| {
                        args.argument(&sensor_name).stream(rx);
                    })
                    .await
                {
                    Ok(sum) => log::info!(
                        "[Periodic Upload] '{}' -> {} readings (avg {:.2} C)",
                        sum.sensor_id,
                        sum.count,
                        sum.average_c
                    ),
                    Err(err) => log::warn!("Periodic upload failed: {err}"),
                }
                let _ = prod.await;
            }
        }
    }

    on_approve.unregister();
    client.stop().await;
    log::info!("03-streaming-and-uploads stopped cleanly.");
    Ok(())
}
