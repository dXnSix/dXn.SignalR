use dxn_signalr_client::{CallbackHandler, InvocationContext, SignalRClient};
use futures::stream;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
struct TelemetrySample {
    sensor_id: String,
    celsius: f64,
    seq: u32,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct IngestReport {
    sample_count: usize,
    min_celsius: f64,
    max_celsius: f64,
    avg_celsius: f64,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct UploadSummary {
    file_name: String,
    chunk_count: usize,
    total_bytes: usize,
    checksum: u32,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct WorkerAck {
    batch_id: String,
    worker_name: String,
    accepted: bool,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct WorkerHealth {
    worker_name: String,
    healthy: bool,
    queue_depth: u32,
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

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    env_logger::Builder::from_env(env_logger::Env::default().default_filter_or("info")).init();

    let endpoint = std::env::var("SIGNALR_URL").map_err(|_| {
        "SIGNALR_URL is not set. Run via `aspire run` or set SIGNALR_URL=http://127.0.0.1:<port>."
    })?;
    let (secure, host, port) = parse_endpoint(&endpoint)?;
    log::info!("connecting telemetry worker client to {endpoint}/hubs/telemetry");

    // Build client first so server-to-client RPC callbacks are registered before start().
    let mut client = SignalRClient::new(&host, "hubs/telemetry", move |c| {
        if secure {
            c.secure();
        } else {
            c.unsecure();
        }
        c.with_port(i32::from(port));
    })?;

    let confirm_reg = client.register("ConfirmBatch".to_string(), |mut ctx| {
        assert!(ctx.expects_result(), "ConfirmBatch must expect a result");
        let batch_id: String = ctx.argument(0).unwrap_or_default();
        let item_count: i64 = ctx.argument(1).unwrap_or_default();
        log::info!("[worker] server asked to confirm batch '{batch_id}' ({item_count} items)");
        InvocationContext::spawn(async move {
            let ack = WorkerAck {
                batch_id,
                worker_name: "edge-worker-01".to_string(),
                accepted: item_count > 0,
            };
            if let Err(err) = ctx.complete(ack).await {
                log::error!("failed to return ConfirmBatch result: {err}");
            }
        });
    });

    let health_reg = client.register("HealthCheck".to_string(), |mut ctx| {
        assert!(ctx.expects_result(), "HealthCheck must expect a result");
        log::info!("[worker] server requested live HealthCheck");
        InvocationContext::spawn(async move {
            let health = WorkerHealth {
                worker_name: "edge-worker-01".to_string(),
                healthy: true,
                queue_depth: 2,
            };
            if let Err(err) = ctx.complete(health).await {
                log::error!("failed to return HealthCheck result: {err}");
            }
        });
    });

    client.start().await?;

    // 1. Client-to-server upload stream of telemetry samples.
    let samples: Vec<TelemetrySample> = (1..=15)
        .map(|seq| TelemetrySample {
            sensor_id: "rack-a-01".to_string(),
            celsius: 20.0 + f64::from(seq) * 0.5,
            seq,
        })
        .collect();
    let report: IngestReport = client
        .invoke_with_args("IngestReadings".to_string(), |args| {
            args.stream(stream::iter(samples));
        })
        .await?;
    log::info!(
        "IngestReadings report: count={}, min={:.2}, max={:.2}, avg={:.2}",
        report.sample_count,
        report.min_celsius,
        report.max_celsius,
        report.avg_celsius
    );
    assert_eq!(report.sample_count, 15);
    assert!((report.min_celsius - 20.5).abs() < 0.01);
    assert!((report.max_celsius - 27.5).abs() < 0.01);
    assert!((report.avg_celsius - 24.0).abs() < 0.01);

    // 2. Mixed positional argument + upload stream of file chunks.
    let chunks = vec![
        "chunk-01:header\n".to_string(),
        "chunk-02:payload-alpha\n".to_string(),
        "chunk-03:payload-beta\n".to_string(),
        "chunk-04:footer\n".to_string(),
    ];
    let expected_bytes: usize = chunks.iter().map(String::len).sum();
    let summary: UploadSummary = client
        .invoke_with_args("UploadChunks".to_string(), |args| {
            args.argument("sensor-log.txt").stream(stream::iter(chunks));
        })
        .await?;
    log::info!(
        "UploadChunks summary: file='{}', chunks={}, bytes={}, checksum={}",
        summary.file_name,
        summary.chunk_count,
        summary.total_bytes,
        summary.checksum
    );
    assert_eq!(summary.file_name, "sensor-log.txt");
    assert_eq!(summary.chunk_count, 4);
    assert_eq!(summary.total_bytes, expected_bytes);

    // 3. Server-initiated RPC via SingleClientProxy::invoke_core ("ConfirmBatch").
    let ack: WorkerAck = client
        .invoke_with_args("DispatchWorkWithConfirmation".to_string(), |args| {
            args.argument("batch-2026-01").argument(42u32);
        })
        .await?;
    log::info!("DispatchWorkWithConfirmation returned: {ack:?}");
    assert_eq!(ack.batch_id, "batch-2026-01");
    assert_eq!(ack.worker_name, "edge-worker-01");
    assert!(ack.accepted);

    // 4. Server-initiated RPC via HubContext::clients().client(id).invoke_core ("HealthCheck").
    let health: WorkerHealth = client.invoke("ProbeWorkerHealth".to_string()).await?;
    log::info!("ProbeWorkerHealth returned: {health:?}");
    assert!(health.healthy);
    assert_eq!(health.queue_depth, 2);

    confirm_reg.unregister();
    health_reg.unregister();
    client.stop().await;

    log::info!("03-upload-and-client-results live verification PASSED!");
    Ok(())
}
