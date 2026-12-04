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

    // Give the server a short window to observe CancelInvocation, then confirm.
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
            log::info!(
                "[Upload ->] seq={} temperature={:.1} C",
                reading.sequence,
                reading.temperature_c
            );
            if upload_tx.send(reading).await.is_err() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    });

    let summary: UploadSummary = client
        .invoke_with_args("UploadReadings".to_string(), |args| {
            args.argument("lab-sensor-01").stream(upload_rx);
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
                            "Within client risk limits".to_string()
                        } else {
                            "Exceeds client risk limits".to_string()
                        },
                    };
                    log::info!(
                        "[ClientResult <- ApproveOrder] order={} -> approved={} ({})",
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

    on_approve.unregister();
    client.stop().await;
    log::info!("03-streaming-and-uploads completed cleanly.");
    Ok(())
}
