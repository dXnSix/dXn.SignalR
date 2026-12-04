use std::time::Duration;

use dxn_signalr_client::{ErrorKind, SignalRClient};
use serde::Deserialize;

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct OrderReceipt {
    symbol: String,
    quantity: i32,
    note: String,
    accepted: bool,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct AuditEntry {
    event: String,
    connection_id: String,
    hub_name: String,
    method: Option<String>,
    outcome: String,
    duration_micros: u64,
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

    let once_mode = std::env::args().any(|a| a == "--once");
    let endpoint = std::env::var("SIGNALR_URL").map_err(|_| {
        "SIGNALR_URL is not set. Run via `aspire run` or set SIGNALR_URL=http://127.0.0.1:<port>."
    })?;
    let (secure, host, port) = parse_endpoint(&endpoint)?;
    log::info!("connecting to {endpoint}/hubs/orders");

    let mut client = SignalRClient::connect_with(&host, "hubs/orders", move |c| {
        if secure {
            c.secure();
        } else {
            c.unsecure();
        }
        c.with_port(i32::from(port));
    })
    .await?;

    // 1. ArgumentNormalizationFilter trims whitespace and uppercases ticker symbol.
    let receipt: OrderReceipt = client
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
    let bad_err = client
        .invoke_with_args::<OrderReceipt, _>("SubmitOrder".to_string(), |args| {
            args.argument("   ").argument(5i32).argument("invalid");
        })
        .await
        .expect_err("blank symbol must fail validation");
    assert_eq!(bad_err.kind(), ErrorKind::Hub);
    log::info!("validation short-circuit message: {bad_err}");
    assert!(bad_err.to_string().contains("symbol cannot be blank"));

    let neg_err = client
        .invoke_with_args::<OrderReceipt, _>("SubmitOrder".to_string(), |args| {
            args.argument("RUST").argument(-3i32).argument("negative");
        })
        .await
        .expect_err("non-positive quantity must fail validation");
    assert_eq!(neg_err.kind(), ErrorKind::Hub);
    assert!(neg_err.to_string().contains("quantity must be positive"));

    // 3. Exhaust the per-connection sliding-window rate limit (3 allowed per 2s; 1 already sent).
    for seq in 2..=3 {
        let ok: OrderReceipt = client
            .invoke_with_args("SubmitOrder".to_string(), |args| {
                args.argument("rust")
                    .argument(seq)
                    .argument(format!("order #{seq}"));
            })
            .await?;
        assert_eq!(ok.symbol, "RUST");
    }

    let rate_err = client
        .invoke_with_args::<OrderReceipt, _>("SubmitOrder".to_string(), |args| {
            args.argument("RUST").argument(4i32).argument("over limit");
        })
        .await
        .expect_err("4th order inside 2s window must hit rate limit");
    assert_eq!(rate_err.kind(), ErrorKind::Hub);
    log::info!("rate-limit short-circuit message: {rate_err}");
    assert!(rate_err.to_string().contains("Rate limit exceeded"));

    // 4. Non-HubException internal errors are masked when enable_detailed_errors = false.
    let masked_err = client
        .invoke::<()>("TriggerInternalError".to_string())
        .await
        .expect_err("TriggerInternalError must return an error");
    assert_eq!(masked_err.kind(), ErrorKind::Hub);
    log::info!("masked internal error: {masked_err}");
    assert!(
        !masked_err
            .to_string()
            .contains("sensitive-db-connection-string"),
        "internal error details must not leak to clients"
    );

    // 5. Inspect audit entries recorded by AuditLoggingFilter (on_connected + invocations).
    let trail: Vec<AuditEntry> = client.invoke("GetAuditTrail".to_string()).await?;
    log::info!("audit trail contains {} entries:", trail.len());
    for entry in &trail {
        log::info!(
            "  event={} hub={} conn={} method={:?} outcome={} ({}us)",
            entry.event,
            entry.hub_name,
            entry.connection_id,
            entry.method,
            entry.outcome,
            entry.duration_micros
        );
    }
    assert!(trail.iter().any(|e| e.event == "connected"));
    assert!(trail
        .iter()
        .any(|e| e.method.as_deref() == Some("SubmitOrder") && e.outcome == "ok"));
    assert!(trail
        .iter()
        .any(|e| e.outcome.contains("Rate limit exceeded")));

    log::info!("04-filters-and-audit-middleware live verification PASSED!");

    if once_mode {
        client.stop().await;
        return Ok(());
    }

    log::info!(
        "Rust order client staying online sending periodic audited orders... (Ctrl+C to stop)"
    );
    let mut order_tick = tokio::time::interval(Duration::from_secs(14));
    order_tick.tick().await;
    let ctrl_c = tokio::signal::ctrl_c();
    tokio::pin!(ctrl_c);
    let mut seq = 1i32;

    loop {
        tokio::select! {
            _ = &mut ctrl_c => {
                log::info!("shutdown signal received, disconnecting order client...");
                break;
            }
            _ = order_tick.tick() => {
                let raw_symbol = match seq % 3 {
                    0 => "  nvda  ",
                    1 => "  aapl  ",
                    _ => "  msft  ",
                };
                let qty = (seq % 20) + 1;
                let raw_note = format!("  rust-peer scheduled order #{seq}  ");
                match client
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
        }
    }

    client.stop().await;
    Ok(())
}
