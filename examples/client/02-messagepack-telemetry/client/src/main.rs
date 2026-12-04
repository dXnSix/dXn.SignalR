use std::{
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    },
    time::{Duration, Instant},
};

use dxn_signalr_client::{CallbackHandler, SignalRClient};
use serde::{Deserialize, Serialize};
use tokio::sync::Notify;

/// PascalCase struct matching ASP.NET Core / .NET MessagePack serialization defaults.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "PascalCase")]
struct TelemetrySample {
    device_id: String,
    sequence: u64,
    cpu_percent: f64,
    memory_mb: u32,
    tags: Vec<String>,
}

/// camelCase summary returned by the hub.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
struct BatchSummary {
    accepted_count: u32,
    average_cpu: f64,
    peak_cpu: f64,
    total_ingested: u64,
}

/// camelCase live alert pushed by the hub.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
struct MetricAlert {
    device_id: String,
    sequence: u64,
    cpu_percent: f64,
    severity: String,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
struct ServerStats {
    total_samples: u64,
    total_alerts: u64,
    protocol: String,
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

    log::info!("Connecting MessagePack telemetry client to {base_url}/telemetry");
    let mut client = SignalRClient::new(&host, "telemetry", |c| {
        if secure {
            c.secure();
        } else {
            c.unsecure();
        }
        if let Some(port) = port {
            c.with_port(port);
        }
        c.with_messagepack_protocol();
    })?;

    let alert_count = Arc::new(AtomicUsize::new(0));
    let alert_notify = Arc::new(Notify::new());
    let alert_count_cb = alert_count.clone();
    let alert_notify_cb = alert_notify.clone();

    let on_alert = client.register_typed("MetricAlert", move |_ctx, (alert,): (MetricAlert,)| {
        let seen = alert_count_cb.fetch_add(1, Ordering::SeqCst) + 1;
        log::info!(
            "[MetricAlert #{seen}] device={} seq={} cpu={:.1}% severity={}",
            alert.device_id,
            alert.sequence,
            alert.cpu_percent,
            alert.severity
        );
        alert_notify_cb.notify_waiters();
    });

    client.start().await?;

    let started = Instant::now();
    let mut seq = 0_u64;

    // 1. High-throughput batch ingestion over binary MessagePack (`invoke_with_args`).
    for batch_idx in 0..5_u32 {
        let mut batch = Vec::with_capacity(20);
        for item_idx in 0..20_u32 {
            seq += 1;
            let cpu_percent = if item_idx == 19 {
                92.5 + f64::from(batch_idx)
            } else {
                35.0 + f64::from((item_idx * 2) % 40)
            };
            batch.push(TelemetrySample {
                device_id: format!("edge-node-{:02}", (batch_idx % 3) + 1),
                sequence: seq,
                cpu_percent,
                memory_mb: 1024 + (item_idx * 32),
                tags: vec!["prod".to_string(), format!("batch-{batch_idx}")],
            });
        }

        let summary: BatchSummary = client
            .invoke_with_args("IngestBatch".to_string(), |args| {
                args.argument(&batch);
            })
            .await?;

        log::info!(
            "Batch {} accepted: count={} avg_cpu={:.1}% peak_cpu={:.1}% total={}",
            batch_idx + 1,
            summary.accepted_count,
            summary.average_cpu,
            summary.peak_cpu,
            summary.total_ingested
        );
    }

    // 2. Fire-and-forget live push samples (`send_with_args`), including one warning & one critical spike.
    for (idx, cpu) in [48.2_f64, 88.4, 97.1].into_iter().enumerate() {
        seq += 1;
        client
            .send_with_args("PushSample".to_string(), |args| {
                args.argument(TelemetrySample {
                    device_id: format!("sensor-live-{}", idx + 1),
                    sequence: seq,
                    cpu_percent: cpu,
                    memory_mb: 2048,
                    tags: vec!["live".to_string()],
                });
            })
            .await?;
    }

    // Wait for all 7 expected threshold alerts (5 from batches + 2 from live pushes).
    let expected_alerts = 7_usize;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while alert_count.load(Ordering::SeqCst) < expected_alerts {
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        if remaining.is_zero() {
            break;
        }
        let _ = tokio::time::timeout(remaining, alert_notify.notified()).await;
    }

    let stats: ServerStats = client.invoke("GetStats".to_string()).await?;
    let elapsed = started.elapsed();
    let rate = stats.total_samples as f64 / elapsed.as_secs_f64().max(0.001);

    log::info!(
        "Telemetry complete: protocol={} samples={} server_alerts={} client_alerts={} elapsed={:.1}ms ({:.0} samples/s)",
        stats.protocol,
        stats.total_samples,
        stats.total_alerts,
        alert_count.load(Ordering::SeqCst),
        elapsed.as_secs_f64() * 1000.0,
        rate
    );

    assert_eq!(
        stats.protocol, "messagepack",
        "expected messagepack protocol"
    );
    assert_eq!(
        stats.total_samples, 103,
        "expected 100 batch + 3 live samples"
    );
    assert_eq!(alert_count.load(Ordering::SeqCst), expected_alerts);

    on_alert.unregister();
    client.stop().await;
    log::info!("02-messagepack-telemetry completed cleanly.");
    Ok(())
}
