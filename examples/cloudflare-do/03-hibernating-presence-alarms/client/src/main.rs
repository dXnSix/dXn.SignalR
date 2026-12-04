//! Live `dxn-signalr-client` companion for Example 03 (Hibernating Presence & Multiplexed Alarms).
//!
//! Exercises:
//! - Frequent JSON keep-alive pings (`with_keep_alive_interval(1s)`) answered by Cloudflare's
//!   zero-wake edge `WebSocketRequestResponsePair` (`{"type":6}\x1e`).
//! - Scheduling a multiplexed DO alarm (`signalr_timers`) that wakes the DO to sweep idle
//!   presence entries and broadcast `PresenceSweepCompleted`.
//! - Inspecting cold-start orphan SQLite reconciliation state.
//! - Staying connected live with the browser UI until Ctrl+C (pass `--once` to exit after checks).

use std::{env, time::Duration};

use dxn_signalr_client::{CallbackHandler, SignalRClient};
use serde::Deserialize;
use tokio::sync::mpsc;
use url::Url;

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct PresenceMember {
    connection_id: String,
    display_name: String,
    status: String,
    last_seen_ms: i64,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct HibernationReport {
    live_websockets: usize,
    pending_multiplexed_timers: usize,
    cold_start_orphans_cleaned: usize,
    cold_start_emptied_groups: usize,
    edge_json_ping_auto_response: String,
    roster: Vec<PresenceMember>,
}

fn parse_endpoint() -> (String, Option<i32>, bool) {
    let raw = env::var("SIGNALR_URL")
        .expect("SIGNALR_URL must be provided by Aspire (never hardcode ports)");
    let parsed = Url::parse(&raw).expect("SIGNALR_URL must be a valid URL");
    let secure = parsed.scheme() == "https";
    let host = parsed
        .host_str()
        .expect("SIGNALR_URL must contain a host")
        .to_string();
    let port = parsed.port().map(i32::from);
    (host, port, secure)
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let run_once = env::args().any(|arg| arg == "--once");
    let (host, port, secure) = parse_endpoint();
    println!("[03-hibernating-presence-alarms] Connecting to {host} (port={port:?})");

    let mut client = SignalRClient::new(&host, "hubs/presence", |c| {
        if secure {
            c.secure();
        } else {
            c.unsecure();
        }
        if let Some(p) = port {
            c.with_port(p);
        }
        // Send JSON pings every 1s — answered at the edge by WebSocket auto-response without waking DO.
        c.with_keep_alive_interval(Duration::from_secs(1));
    })?;

    let (update_tx, mut update_rx) = mpsc::unbounded_channel::<(String, String, String)>();
    let on_update = client.register_typed(
        "PresenceUpdated",
        move |_ctx, (name, status, cid): (String, String, String)| {
            let _ = update_tx.send((name, status, cid));
        },
    );

    let (sweep_tx, mut sweep_rx) = mpsc::unbounded_channel::<(i64, i64)>();
    let on_sweep = client.register_typed(
        "PresenceSweepCompleted",
        move |_ctx, (marked_idle, total): (i64, i64)| {
            let _ = sweep_tx.send((marked_idle, total));
        },
    );

    client.start().await?;

    // 1. Check in as online.
    client
        .send_with_args("CheckIn".to_string(), |a| {
            a.argument("alice").argument("online");
        })
        .await?;
    let (name, status, cid) = tokio::time::timeout(Duration::from_secs(5), update_rx.recv())
        .await?
        .ok_or("missing PresenceUpdated")?;
    println!("[CheckIn] {name} is {status} (cid={cid})");

    // 2. Schedule an idle presence sweep via the DO's single multiplexed alarm slot (`signalr_timers`).
    let fire_at: i64 = client
        .invoke_with_args("SchedulePresenceSweep".to_string(), |a| {
            a.argument(1200i64).argument(500i64);
        })
        .await?;
    println!("[Multiplexed Alarm] Scheduled presence_sweep for epoch_ms={fire_at}");

    let before: HibernationReport = client.invoke("GetHibernationReport".to_string()).await?;
    println!(
        "[Before Sweep] live_ws={}, pending_timers={}, cold_start_orphans={}, emptied_groups={}, auto_ping={:?}",
        before.live_websockets,
        before.pending_multiplexed_timers,
        before.cold_start_orphans_cleaned,
        before.cold_start_emptied_groups,
        before.edge_json_ping_auto_response
    );
    assert!(before.pending_multiplexed_timers >= 1);

    // 3. Stay idle while edge JSON pings flow and wait for the multiplexed DO alarm to fire!
    let (marked_idle, total) = tokio::time::timeout(Duration::from_secs(10), sweep_rx.recv())
        .await?
        .ok_or("PresenceSweepCompleted alarm broadcast did not arrive")?;
    println!(
        "[Alarm Fired] PresenceSweepCompleted -> marked_idle={marked_idle}, roster_total={total}"
    );

    let after: HibernationReport = client.invoke("GetHibernationReport".to_string()).await?;
    for member in &after.roster {
        println!(
            "[After Sweep] {} ({}) -> status='{}' (last_seen_ms={})",
            member.display_name, member.connection_id, member.status, member.last_seen_ms
        );
    }
    assert!(
        after
            .roster
            .iter()
            .any(|m| m.display_name == "alice" && m.status == "idle"),
        "expected alice to transition to idle after alarm sweep"
    );

    if !run_once {
        // Re-check-in as online so users opening the UI see alice live, then let edge pings flow.
        let _ = client
            .send_with_args("CheckIn".to_string(), |a| {
                a.argument("alice").argument("online");
            })
            .await;
        println!(
            "[03-hibernating-presence-alarms] Verification passed — staying connected with 1s zero-wake edge pings (Ctrl+C to stop)."
        );
        let mut checkin_tick = tokio::time::interval(Duration::from_secs(45));
        checkin_tick.tick().await;

        loop {
            tokio::select! {
                _ = tokio::signal::ctrl_c() => {
                    println!("[03-hibernating-presence-alarms] Shutting down live companion...");
                    break;
                }
                _ = checkin_tick.tick() => {
                    let _ = client
                        .send_with_args("CheckIn".to_string(), |a| {
                            a.argument("alice").argument("online");
                        })
                        .await;
                }
                Some((n, st, c)) = update_rx.recv() => {
                    println!("[Live PresenceUpdated] {n} ({c}) -> {st}");
                }
                Some((idle, tot)) = sweep_rx.recv() => {
                    println!("[Live Alarm Fired] PresenceSweepCompleted -> marked_idle={idle}, roster_total={tot}");
                }
            }
        }
    }

    on_update.unregister();
    on_sweep.unregister();
    client.disconnect();
    println!("[03-hibernating-presence-alarms] Demo completed successfully.");
    Ok(())
}
