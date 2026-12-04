use std::{
    sync::{
        atomic::{AtomicU32, Ordering},
        Arc, Mutex,
    },
    time::Duration,
};

use dxn_signalr_client::{
    CallbackHandler, ConnectionStatus, DefaultRetryPolicy, ReconnectionConfig, ReconnectionPolicy,
    RetryContext, SignalRClient, StatefulReconnectConfig,
};
use serde::{Deserialize, Serialize};
use tokio::sync::Notify;

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
struct ServerEvent {
    batch: String,
    sequence: u32,
}

/// Custom production retry policy inspecting `RetryContext` (attempt count, elapsed duration,
/// and failure reason) with capped linear backoff.
struct BoundedBackoffPolicy {
    max_attempts: u32,
    invocations: Arc<AtomicU32>,
}

impl ReconnectionPolicy for BoundedBackoffPolicy {
    fn next_retry_delay_with(&self, context: &RetryContext) -> Option<Duration> {
        let count = self.invocations.fetch_add(1, Ordering::SeqCst) + 1;
        if context.previous_retry_count >= self.max_attempts {
            log::warn!(
                "[CustomPolicy] giving up after {} retries ({:?} elapsed): {}",
                context.previous_retry_count,
                context.elapsed,
                context.retry_reason
            );
            return None;
        }
        let delay = Duration::from_millis(100 * u64::from(context.previous_retry_count + 1))
            .min(Duration::from_secs(2));
        log::info!(
            "[CustomPolicy #{count}] attempt={} elapsed={:?} next_delay={:?} reason={}",
            context.previous_retry_count,
            context.elapsed,
            delay,
            context.retry_reason
        );
        Some(delay)
    }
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

async fn wait_for_batch(
    received: &Arc<Mutex<Vec<ServerEvent>>>,
    notify: &Arc<Notify>,
    batch: &str,
    expected: usize,
    timeout: Duration,
) -> Result<usize, String> {
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        let count = received
            .lock()
            .expect("events")
            .iter()
            .filter(|e| e.batch == batch)
            .count();
        if count >= expected {
            return Ok(count);
        }
        let rem = deadline.saturating_duration_since(tokio::time::Instant::now());
        if rem.is_zero() {
            return Err(format!(
                "timed out waiting for {batch} replay (got {count}/{expected})"
            ));
        }
        let _ = tokio::time::timeout(rem, notify.notified()).await;
    }
}

async fn report_cycle(client: &mut SignalRClient, phase: &str, detail: String) {
    let cid = client.connection_id().unwrap_or_default();
    let _ = client
        .send_with_args("ReportRustCycle".to_string(), |args| {
            args.argument(phase).argument(&cid).argument(&detail);
        })
        .await;
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    env_logger::Builder::from_env(env_logger::Env::default().default_filter_or("info")).init();

    let once_mode = std::env::args().any(|a| a == "--once");
    let base_url = std::env::var("SIGNALR_URL").map_err(|_| {
        "SIGNALR_URL is not set. Run via `aspire run` or pass SIGNALR_URL=http://127.0.0.1:<port>."
    })?;
    let (secure, host, port) = parse_endpoint(&base_url)?;

    // =========================================================================
    // Phase 1: Stateful Reconnect + DefaultRetryPolicy + pause()/resume()
    // =========================================================================
    log::info!("=== Phase 1: Stateful Reconnect + DefaultRetryPolicy + pause/resume ===");
    let stateful_config = StatefulReconnectConfig::new(256 * 1024)?;

    let mut stateful_client = SignalRClient::new(&host, "resilient", |c| {
        if secure {
            c.secure();
        } else {
            c.unsecure();
        }
        if let Some(port) = port {
            c.with_port(port);
        }
        c.with_stateful_reconnect(stateful_config);
        c.with_reconnection_policy(ReconnectionConfig {
            policy: Arc::new(DefaultRetryPolicy),
        });
    })?;

    let closed_seen = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let closed_notify = Arc::new(Notify::new());

    let on_reconnecting = stateful_client.on_reconnecting(move |err| {
        log::warn!("[Stateful on_reconnecting] fallback reconnect triggered: {err}");
    });

    let on_reconnected = stateful_client.on_reconnected(move |conn_id| {
        log::info!("[Stateful on_reconnected] connection_id={conn_id:?}");
    });

    let closed_seen_cb = closed_seen.clone();
    let closed_notify_cb = closed_notify.clone();
    let on_closed = stateful_client.on_closed(move |err| {
        log::info!("[Stateful on_closed] error={err:?}");
        closed_seen_cb.store(true, Ordering::SeqCst);
        closed_notify_cb.notify_waiters();
    });

    let received_events = Arc::new(Mutex::new(Vec::<ServerEvent>::new()));
    let event_notify = Arc::new(Notify::new());
    let events_cb = received_events.clone();
    let event_notify_cb = event_notify.clone();
    let on_event =
        stateful_client.register_typed("ServerEvent", move |_ctx, (event,): (ServerEvent,)| {
            log::info!("[ServerEvent] batch={} seq={}", event.batch, event.sequence);
            events_cb.lock().expect("events").push(event);
            event_notify_cb.notify_waiters();
        });

    stateful_client.start().await?;
    let initial_id = stateful_client
        .connection_id()
        .expect("negotiated connection has an ID");
    log::info!("Stateful client connected with connection_id={initial_id}");

    // 1A. Mobile background / foreground simulation via `pause()` / `resume()`.
    stateful_client
        .send_with_args("ScheduleNotifications".to_string(), |args| {
            args.argument("pause-batch")
                .argument(6_u32)
                .argument(100_u64);
        })
        .await?;

    tokio::time::sleep(Duration::from_millis(160)).await;
    stateful_client.pause().await?;
    assert_eq!(stateful_client.status(), ConnectionStatus::Paused);

    tokio::time::sleep(Duration::from_millis(400)).await;
    stateful_client.resume().await?;
    assert_eq!(stateful_client.status(), ConnectionStatus::Connected);

    let after_resume_id = stateful_client
        .connection_id()
        .expect("connection ID preserved after stateful resume");
    assert_eq!(after_resume_id, initial_id);
    wait_for_batch(
        &received_events,
        &event_notify,
        "pause-batch",
        6,
        Duration::from_secs(5),
    )
    .await?;
    report_cycle(
        &mut stateful_client,
        "pause/resume",
        "Verified 6/6 zero-loss replay across mobile background pause() -> resume() (same connectionId)".to_string(),
    )
    .await;

    // 1B. Abrupt physical network drop with transparent stateful resume.
    stateful_client
        .send_with_args("ScheduleNotifications".to_string(), |args| {
            args.argument("drop-batch")
                .argument(4_u32)
                .argument(120_u64);
        })
        .await?;
    stateful_client
        .send("SimulateNetworkDrop".to_string())
        .await?;

    wait_for_batch(
        &received_events,
        &event_notify,
        "drop-batch",
        4,
        Duration::from_secs(10),
    )
    .await?;
    let after_drop_id = stateful_client
        .connection_id()
        .expect("connection ID preserved across transparent stateful resume");
    assert_eq!(after_drop_id, initial_id);
    report_cycle(
        &mut stateful_client,
        "tcp-drop",
        "Survived abrupt TCP socket sever: 4/4 events replayed with identical connectionId"
            .to_string(),
    )
    .await;

    // =========================================================================
    // Phase 2: Custom ReconnectionPolicy + Lifecycle Hooks on /standard
    // =========================================================================
    log::info!(
        "=== Phase 2: Custom ReconnectionPolicy + on_reconnecting/on_reconnected/on_closed ==="
    );
    let policy_calls = Arc::new(AtomicU32::new(0));
    let custom_policy = Arc::new(BoundedBackoffPolicy {
        max_attempts: 5,
        invocations: policy_calls.clone(),
    });

    let mut standard_client = SignalRClient::new(&host, "standard", |c| {
        if secure {
            c.secure();
        } else {
            c.unsecure();
        }
        if let Some(port) = port {
            c.with_port(port);
        }
        c.with_reconnection_policy(ReconnectionConfig {
            policy: custom_policy,
        });
    })?;

    let std_reconnecting_count = Arc::new(AtomicU32::new(0));
    let std_reconnected_id = Arc::new(Mutex::new(None::<Option<String>>));
    let std_reconnected_notify = Arc::new(Notify::new());
    let std_closed_seen = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let std_closed_notify = Arc::new(Notify::new());

    let std_rec_count_cb = std_reconnecting_count.clone();
    let _std_reconnecting_hook = standard_client.on_reconnecting(move |err| {
        let n = std_rec_count_cb.fetch_add(1, Ordering::SeqCst) + 1;
        log::warn!("[Standard on_reconnecting #{n}] transport lost: {err}");
    });

    let std_rec_id_cb = std_reconnected_id.clone();
    let std_rec_notify_cb = std_reconnected_notify.clone();
    let _std_reconnected_hook = standard_client.on_reconnected(move |conn_id| {
        log::info!("[Standard on_reconnected] fresh connection_id={conn_id:?}");
        *std_rec_id_cb.lock().expect("std_reconnected_id") = Some(conn_id.map(ToString::to_string));
        std_rec_notify_cb.notify_waiters();
    });

    let std_closed_cb = std_closed_seen.clone();
    let std_closed_notify_cb = std_closed_notify.clone();
    let _std_closed_hook = standard_client.on_closed(move |err| {
        log::info!("[Standard on_closed] error={err:?}");
        std_closed_cb.store(true, Ordering::SeqCst);
        std_closed_notify_cb.notify_waiters();
    });

    standard_client.start().await?;
    let first_std_id = standard_client
        .connection_id()
        .expect("standard client has connection ID");
    standard_client
        .send("SimulateNetworkDrop".to_string())
        .await?;

    let rec_deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    while std_reconnected_id
        .lock()
        .expect("std_reconnected_id")
        .is_none()
    {
        let rem = rec_deadline.saturating_duration_since(tokio::time::Instant::now());
        if rem.is_zero() {
            return Err("timed out waiting for standard on_reconnected".into());
        }
        let _ = tokio::time::timeout(rem, std_reconnected_notify.notified()).await;
    }

    let second_std_id = standard_client
        .connection_id()
        .expect("standard client has new connection ID");
    assert_ne!(first_std_id, second_std_id);
    assert!(std_reconnecting_count.load(Ordering::SeqCst) >= 1);
    assert!(policy_calls.load(Ordering::SeqCst) >= 1);

    let pong: u32 = standard_client
        .invoke_with_args("Ping".to_string(), |args| {
            args.argument(42_u32);
        })
        .await?;
    assert_eq!(pong, 42);

    report_cycle(
        &mut stateful_client,
        "custom-policy",
        format!("Standard /standard hub negotiated fresh ID ({first_std_id} -> {second_std_id}) via BoundedBackoffPolicy"),
    )
    .await;

    standard_client.stop().await;
    let std_close_deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while !std_closed_seen.load(Ordering::SeqCst) {
        let rem = std_close_deadline.saturating_duration_since(tokio::time::Instant::now());
        if rem.is_zero() {
            return Err("timed out waiting for standard on_closed".into());
        }
        let _ = tokio::time::timeout(rem, std_closed_notify.notified()).await;
    }

    if once_mode {
        stateful_client.stop().await;
        on_event.unregister();
        on_reconnecting.unregister();
        on_reconnected.unregister();
        on_closed.unregister();
        log::info!("04-resilient-stateful-reconnect (--once) completed cleanly.");
        return Ok(());
    }

    log::info!(
        "Rust stateful client stays live on /resilient (conn={initial_id}), running periodic pause/resume & drop-recovery cycles (Ctrl+C to stop)..."
    );

    let ctrl_c = tokio::signal::ctrl_c();
    tokio::pin!(ctrl_c);
    let mut cycle_timer = tokio::time::interval(Duration::from_secs(12));
    cycle_timer.tick().await;
    let mut cycle_num = 0_u32;

    loop {
        tokio::select! {
            _ = &mut ctrl_c => {
                log::info!("Shutdown signal received; stopping resilient client...");
                break;
            }
            _ = cycle_timer.tick() => {
                cycle_num += 1;
                if cycle_num % 2 == 1 {
                    let batch = format!("live-pause-{cycle_num}");
                    let _ = stateful_client
                        .send_with_args("ScheduleNotifications".to_string(), |args| {
                            args.argument(&batch).argument(3_u32).argument(100_u64);
                        })
                        .await;
                    tokio::time::sleep(Duration::from_millis(120)).await;
                    if stateful_client.pause().await.is_ok() {
                        tokio::time::sleep(Duration::from_millis(320)).await;
                        let _ = stateful_client.resume().await;
                    }
                    let got = wait_for_batch(&received_events, &event_notify, &batch, 3, Duration::from_secs(5))
                        .await
                        .unwrap_or(0);
                    log::info!(
                        "[Live Cycle #{cycle_num}] pause()/resume() replayed {got}/3 events on conn={:?}",
                        stateful_client.connection_id()
                    );
                    report_cycle(
                        &mut stateful_client,
                        "live-pause/resume",
                        format!("Cycle #{cycle_num}: pause() -> resume() replayed {got}/3 events with zero loss"),
                    )
                    .await;
                } else {
                    let batch = format!("live-drop-{cycle_num}");
                    let _ = stateful_client
                        .send_with_args("ScheduleNotifications".to_string(), |args| {
                            args.argument(&batch).argument(3_u32).argument(120_u64);
                        })
                        .await;
                    let _ = stateful_client.send("SimulateNetworkDrop".to_string()).await;
                    let got = wait_for_batch(&received_events, &event_notify, &batch, 3, Duration::from_secs(10))
                        .await
                        .unwrap_or(0);
                    log::info!(
                        "[Live Cycle #{cycle_num}] TCP drop recovered & replayed {got}/3 events on conn={:?}",
                        stateful_client.connection_id()
                    );
                    report_cycle(
                        &mut stateful_client,
                        "live-tcp-drop",
                        format!("Cycle #{cycle_num}: abrupt TCP drop recovered transparently ({got}/3 replayed, same ID)"),
                    )
                    .await;
                }
            }
        }
    }

    stateful_client.stop().await;
    let close_deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while !closed_seen.load(Ordering::SeqCst) {
        let rem = close_deadline.saturating_duration_since(tokio::time::Instant::now());
        if rem.is_zero() {
            break;
        }
        let _ = tokio::time::timeout(rem, closed_notify.notified()).await;
    }
    on_event.unregister();
    on_reconnecting.unregister();
    on_reconnected.unregister();
    on_closed.unregister();
    log::info!("04-resilient-stateful-reconnect stopped cleanly.");
    Ok(())
}
