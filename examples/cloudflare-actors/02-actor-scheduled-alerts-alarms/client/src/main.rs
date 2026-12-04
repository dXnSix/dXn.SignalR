use std::time::Duration;

use dxn_signalr_client::{CallbackHandler, SignalRClient};
use serde::Deserialize;
use tokio::sync::mpsc;

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct SubscribeAck {
    channel: String,
    active_schedules: i64,
    alerts_fired: i64,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ScheduleSummary {
    id: String,
    #[serde(rename = "type")]
    kind: String,
    callback: String,
    time: i64,
    cron: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct FiredAlertRecord {
    id: i64,
    schedule_id: String,
    channel: String,
    kind: String,
    message: String,
    fired_at: String,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct StatusHeartbeat {
    schedule_id: String,
    channel: String,
    cron: String,
    sequence: i64,
    active_sockets: i64,
    emitted_at: String,
}

struct ParsedEndpoint {
    secure: bool,
    host: String,
    port: Option<i32>,
}

fn parse_endpoint(raw: &str) -> Result<ParsedEndpoint, String> {
    let trimmed = raw.trim().trim_end_matches('/');
    let (secure, remainder) = if let Some(rest) = trimmed.strip_prefix("https://") {
        (true, rest)
    } else if let Some(rest) = trimmed.strip_prefix("http://") {
        (false, rest)
    } else {
        return Err(format!(
            "SIGNALR_URL must start with http:// or https://, got '{raw}'"
        ));
    };

    let authority = remainder.split('/').next().unwrap_or(remainder);
    let (host, port) = match authority.rsplit_once(':') {
        Some((h, p)) => {
            let parsed_port: i32 = p
                .parse()
                .map_err(|_| format!("invalid port '{p}' in SIGNALR_URL '{raw}'"))?;
            (h.to_string(), Some(parsed_port))
        }
        None => (authority.to_string(), None),
    };

    Ok(ParsedEndpoint { secure, host, port })
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let run_once = std::env::args().any(|arg| arg == "--once");
    let base_url = std::env::var("SIGNALR_URL").map_err(|_| {
        "SIGNALR_URL environment variable is required (set automatically by Aspire AppHost)"
    })?;
    let endpoint = parse_endpoint(&base_url)?;

    println!("[client] connecting alert subscriber to {base_url}/alerts ...");

    let mut client = SignalRClient::new(&endpoint.host, "alerts", |c| {
        if !endpoint.secure {
            c.unsecure();
        }
        if let Some(port) = endpoint.port {
            c.with_port(port);
        }
    })?;

    let (alert_tx, mut alert_rx) = mpsc::unbounded_channel::<FiredAlertRecord>();
    let (hb_tx, mut hb_rx) = mpsc::unbounded_channel::<StatusHeartbeat>();
    let alert_sub =
        client.register_typed("AlertFired", move |_ctx, (alert,): (FiredAlertRecord,)| {
            let _ = alert_tx.send(alert);
        });

    let heartbeat_sub =
        client.register_typed("StatusHeartbeat", move |_ctx, (hb,): (StatusHeartbeat,)| {
            let _ = hb_tx.send(hb);
        });

    client.start().await?;

    let ack: SubscribeAck = client
        .invoke_with_args("Subscribe".to_string(), |args| {
            args.argument("ops");
        })
        .await?;
    println!(
        "[client] subscribed to '{}' (activeSchedules={}, alertsFired={})",
        ack.channel, ack.active_schedules, ack.alerts_fired
    );

    // 1. Delayed alarm (seconds)
    let delayed: ScheduleSummary = client
        .invoke_with_args("ScheduleDelayedAlert".to_string(), |args| {
            args.argument("ops")
                .argument("CPU spike alert (delayed 2s)")
                .argument(2);
        })
        .await?;
    println!(
        "[client] scheduled delayed alarm id='{}' type='{}' callback='{}' epoch={}",
        delayed.id, delayed.kind, delayed.callback, delayed.time
    );

    // 2. Timestamp (Date) alarm
    let timestamp: ScheduleSummary = client
        .invoke_with_args("ScheduleTimestampAlert".to_string(), |args| {
            args.argument("ops")
                .argument("Deployment window open (Date +3s)")
                .argument(3);
        })
        .await?;
    println!(
        "[client] scheduled timestamp alarm id='{}' type='{}' callback='{}' epoch={}",
        timestamp.id, timestamp.kind, timestamp.callback, timestamp.time
    );

    // 3. Cron recurring heartbeat alarm
    let cron: ScheduleSummary = client
        .invoke_with_args("EnsureCronHeartbeat".to_string(), |args| {
            args.argument("ops").argument("* * * * *");
        })
        .await?;
    assert_eq!(cron.kind, "cron");
    assert_eq!(cron.cron.as_deref(), Some("* * * * *"));
    println!(
        "[client] registered cron heartbeat id='{}' cron='{}' nextEpoch={}",
        cron.id,
        cron.cron.as_deref().unwrap_or_default(),
        cron.time
    );

    let schedules: Vec<ScheduleSummary> = client.invoke("ListSchedules".to_string()).await?;
    assert!(schedules.len() >= 3);
    println!(
        "[client] ListSchedules confirmed {} queued @cloudflare/actors alarms",
        schedules.len()
    );

    // Wait for both one-shot alarms (delayed + Date timestamp) to fire and push over SignalR.
    let mut saw_delayed = false;
    let mut saw_timestamp = false;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(12);

    while !(saw_delayed && saw_timestamp) && tokio::time::Instant::now() < deadline {
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        if let Ok(Some(fired)) = tokio::time::timeout(remaining, alert_rx.recv()).await {
            println!(
                "[client] AlertFired id={} scheduleId='{}' kind='{}' channel='{}' message='{}' at {}",
                fired.id, fired.schedule_id, fired.kind, fired.channel, fired.message, fired.fired_at
            );
            if fired.schedule_id == delayed.id && fired.kind == "delayed" {
                saw_delayed = true;
            }
            if fired.schedule_id == timestamp.id && fired.kind == "scheduled" {
                saw_timestamp = true;
            }
        }
    }

    if !saw_delayed || !saw_timestamp {
        return Err(format!(
            "timed out waiting for scheduled alarms (saw_delayed={saw_delayed}, saw_timestamp={saw_timestamp})"
        )
        .into());
    }

    let persisted: Vec<FiredAlertRecord> = client
        .invoke_with_args("ListFiredAlerts".to_string(), |args| {
            args.argument("ops");
        })
        .await?;
    assert!(persisted.len() >= 2);
    println!(
        "[client] SQLite fired_alerts history verified ({} records persisted)",
        persisted.len()
    );

    let cancelled: bool = client
        .invoke_with_args("CancelSchedule".to_string(), |args| {
            args.argument(&cron.id);
        })
        .await?;
    assert!(cancelled);
    println!(
        "[client] cancelled initial verification cron heartbeat '{}'",
        cron.id
    );
    println!("[client] PASS: 02-actor-scheduled-alerts-alarms initial verification succeeded.");

    if !run_once {
        println!(
            "[client] staying connected as live Rust alert subscriber on channel 'ops' — open {base_url} to schedule delayed/Date/cron alarms! (Ctrl+C to stop)"
        );

        let mut poll_tick = tokio::time::interval(Duration::from_secs(60));
        poll_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let _ = poll_tick.tick().await;

        loop {
            tokio::select! {
                _ = tokio::signal::ctrl_c() => {
                    println!("[client] Ctrl+C received; disconnecting alert subscriber...");
                    break;
                }
                Some(fired) = alert_rx.recv() => {
                    println!(
                        "[rust-subscriber] AlertFired id={} scheduleId='{}' kind='{}' channel='{}' message='{}' at {}",
                        fired.id, fired.schedule_id, fired.kind, fired.channel, fired.message, fired.fired_at
                    );
                }
                Some(hb) = hb_rx.recv() => {
                    println!(
                        "[rust-subscriber] StatusHeartbeat seq={} channel='{}' cron='{}' sockets={} at {} (id={})",
                        hb.sequence, hb.channel, hb.cron, hb.active_sockets, hb.emitted_at, hb.schedule_id
                    );
                }
                _ = poll_tick.tick() => {
                    if let Ok(active) = client.invoke::<Vec<ScheduleSummary>>("ListSchedules".to_string()).await {
                        println!(
                            "[client] live heartbeat -> {} active @cloudflare/actors alarm schedule(s) queued",
                            active.len()
                        );
                    }
                }
            }
        }
    }

    alert_sub.unregister();
    heartbeat_sub.unregister();
    client.disconnect();

    println!("[client] disconnected cleanly.");
    Ok(())
}
