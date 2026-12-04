//! Tier 1 Hibernation Eviction Tests (`simulate_hibernation()` completely drops and reconstructs
//! `SignalRHubDoCore` from surviving SQLite + hibernated WebSockets + attachments + single DO alarm).
//!
//! Covers:
//! - Handshake -> hibernate -> group join -> hibernate -> group broadcast -> hibernate
//! - Oversized `HubCallerContext.Items` (> spill threshold) transparent spill to SQLite
//!   `signalr_connection_items` -> hibernate -> exact item rehydration
//! - Cold-start orphan reconciliation against `state.get_websockets()`
//! - Multiplexed single DO alarm (`MIN(fire_at_ms)`): handshake timeout eviction + rescheduling
//! - Disconnect cleanup leaving zero rows in `signalr_groups`, `signalr_connection_items`,
//!   `signalr_timers`.

mod common;

use std::sync::Arc;

use common::MockDoHost;
use dxn_signalr_cloudflare::{
    CloudflareHubOptions, DoState, SignalRHubDoCore, SqlValue, TimerKind, MAX_ATTACHMENT_BYTES,
};
use dxn_signalr_server::{DynamicHub, EncodedArg, HubBuilder, RawFrame};
use futures_executor::block_on;

fn build_hibernation_hub_descriptor() -> Arc<dxn_signalr_server::HubDescriptor> {
    Arc::new(
        HubBuilder::new("HibernationHub")
            .method("JoinGroup", |ctx, args, _streams| {
                Box::pin(async move {
                    let group: String = args[0].decode()?;
                    ctx.groups
                        .add_to_group(ctx.context.connection_id(), &group)
                        .await?;
                    Ok(Some(EncodedArg::from(format!("joined:{group}"))))
                })
            })
            .unwrap()
            .method("SendToGroup", |ctx, args, _streams| {
                Box::pin(async move {
                    let group: String = args[0].decode()?;
                    let msg: String = args[1].decode()?;
                    ctx.clients
                        .group(group)
                        .send_core("GroupMsg", &[EncodedArg::from(msg)])
                        .await?;
                    Ok(None)
                })
            })
            .unwrap()
            .method("SetBigItem", |ctx, args, _streams| {
                Box::pin(async move {
                    let key: String = args[0].decode()?;
                    let value: String = args[1].decode()?;
                    ctx.context.set_item(key, serde_json::Value::String(value));
                    Ok(Some(EncodedArg::from(true)))
                })
            })
            .unwrap()
            .method("GetItemLen", |ctx, args, _streams| {
                Box::pin(async move {
                    let key: String = args[0].decode()?;
                    let len = ctx
                        .context
                        .get_item(&key)
                        .and_then(|v| v.as_str().map(str::len))
                        .unwrap_or(0) as i64;
                    Ok(Some(EncodedArg::from(len)))
                })
            })
            .unwrap()
            .build(),
    )
}

#[test]
fn full_hibernation_lifecycle_handshake_groups_broadcast_items_spill_and_cleanup() {
    block_on(async {
        let descriptor = build_hibernation_hub_descriptor();
        let mut host = MockDoHost::new("shard-hib", 1_700_000_000_000, move |state| {
            // Low threshold so tests exercise transparent SQLite spill well below 16 KiB.
            let opts = CloudflareHubOptions {
                attachment_spill_threshold_bytes: 2_048,
                ..Default::default()
            };
            SignalRHubDoCore::<DynamicHub>::with_default_activator(
                state,
                descriptor.clone(),
                opts,
                None,
            )
            .unwrap()
        });

        // 1. Connect two clients & complete JSON handshakes.
        let ws1 = host.connect_client("conn-1", Some("user-a")).await;
        let ws2 = host.connect_client("conn-2", Some("user-b")).await;
        assert!(
            host.state().current_alarm_ms().is_some(),
            "handshake timeout alarm must be scheduled on accept"
        );

        for ws in [&ws1, &ws2] {
            host.deliver(
                ws,
                RawFrame::Text("{\"protocol\":\"json\",\"version\":1}\x1e".to_string()),
            )
            .await;
            assert_eq!(
                ws.pop_outbound(),
                Some(RawFrame::Text("{}\x1e".to_string()))
            );
        }
        assert_eq!(
            host.state().current_alarm_ms(),
            None,
            "alarm must be cleared once all handshakes complete"
        );

        // HIBERNATE #1 — wipes all ephemeral RAM!
        host.simulate_hibernation();

        // 2. Both clients join group "room-42" after hibernation wakeup.
        host.deliver(
            &ws1,
            RawFrame::Text(
                r#"{"type":1,"invocationId":"j1","target":"JoinGroup","arguments":["room-42"]}"#
                    .to_string()
                    + "\x1e",
            ),
        )
        .await;
        host.deliver(
            &ws2,
            RawFrame::Text(
                r#"{"type":1,"invocationId":"j2","target":"JoinGroup","arguments":["room-42"]}"#
                    .to_string()
                    + "\x1e",
            ),
        )
        .await;
        assert!(matches!(
            ws1.pop_outbound(),
            Some(RawFrame::Text(ref t)) if t.contains("joined:room-42")
        ));
        assert!(matches!(
            ws2.pop_outbound(),
            Some(RawFrame::Text(ref t)) if t.contains("joined:room-42")
        ));

        // HIBERNATE #2 — wipes ephemeral protocol_cache; SQLite signalr_groups survives!
        host.simulate_hibernation();

        // 3. conn-1 broadcasts to "room-42" -> BOTH conn-1 and conn-2 receive it after cold wakeup!
        host.deliver(
            &ws1,
            RawFrame::Text(
                r#"{"type":1,"target":"SendToGroup","arguments":["room-42","after-hibernation"]}"#
                    .to_string()
                    + "\x1e",
            ),
        )
        .await;
        for ws in [&ws1, &ws2] {
            let frame = ws
                .pop_outbound()
                .expect("group member must receive broadcast");
            assert!(
                matches!(frame, RawFrame::Text(ref t) if t.contains("GroupMsg") && t.contains("after-hibernation")),
                "unexpected frame: {frame:?}"
            );
        }

        // HIBERNATE #3 — then write an oversized HubCallerContext.Items entry (10 KiB > 2 KiB spill threshold).
        host.simulate_hibernation();
        let big_payload = "Z".repeat(10_000);
        let set_item_frame = serde_json::json!({
            "type": 1,
            "invocationId": "big-1",
            "target": "SetBigItem",
            "arguments": ["blob", big_payload]
        })
        .to_string()
            + "\x1e";
        host.deliver(&ws1, RawFrame::Text(set_item_frame)).await;
        assert!(matches!(
            ws1.pop_outbound(),
            Some(RawFrame::Text(ref t)) if t.contains("\"result\":true")
        ));

        // Verify attachment stayed compact (<= 16 KiB) and spilled to SQLite `signalr_connection_items`.
        let att_len = ws1.attachment_len().expect("attachment present");
        assert!(
            att_len <= 1_024,
            "spilled attachment must stay tiny (well under {MAX_ATTACHMENT_BYTES}B), got {att_len}B"
        );
        let spilled_rows = host.core().store().load_connection_items("conn-1").unwrap();
        assert_eq!(
            spilled_rows
                .get("blob")
                .and_then(|v| v.as_str())
                .map(str::len),
            Some(10_000)
        );

        // HIBERNATE #4 — rehydrate spilled items transparently and read them back in a hub method!
        host.simulate_hibernation();
        host.deliver(
            &ws1,
            RawFrame::Text(
                r#"{"type":1,"invocationId":"get-1","target":"GetItemLen","arguments":["blob"]}"#
                    .to_string()
                    + "\x1e",
            ),
        )
        .await;
        let len_frame = ws1.pop_outbound().expect("GetItemLen reply");
        assert!(
            matches!(len_frame, RawFrame::Text(ref t) if t.contains("\"result\":10000")),
            "expected rehydrated item length 10000, got {len_frame:?}"
        );

        // 5. Disconnect conn-1 -> cleans up groups and spilled items in SQLite; conn-2 still in room-42.
        host.close_client(&ws1, 1000, "normal", true).await;
        host.simulate_hibernation();

        assert_eq!(
            host.core().store().group_members("room-42").unwrap(),
            vec!["conn-2".to_string()]
        );
        assert!(host
            .core()
            .store()
            .load_connection_items("conn-1")
            .unwrap()
            .is_empty());

        // Disconnect conn-2 -> room-42 completely emptied.
        host.close_client(&ws2, 1000, "normal", true).await;
        assert!(host
            .core()
            .store()
            .group_members("room-42")
            .unwrap()
            .is_empty());
        assert_eq!(host.hibernation_count(), 5);
    });
}

#[test]
fn cold_start_orphan_reconciliation_and_multiplexed_alarm_handshake_timeout() {
    block_on(async {
        let descriptor = build_hibernation_hub_descriptor();
        let mut host = MockDoHost::new("shard-alarm", 1_700_000_000_000, move |state| {
            SignalRHubDoCore::<DynamicHub>::with_default_activator(
                state,
                descriptor.clone(),
                CloudflareHubOptions::default(),
                None,
            )
            .unwrap()
        });

        // 1. Inject orphaned SQLite rows for a dead connection "ghost-conn" (simulating crash/reset).
        host.core()
            .store()
            .add_to_group("ghost-room", "ghost-conn")
            .unwrap();
        host.core()
            .store()
            .sql()
            .exec(
                "INSERT INTO signalr_connection_items (connection_id, item_key, item_value) \
                 VALUES (?, ?, ?)",
                &[
                    SqlValue::from("ghost-conn"),
                    SqlValue::from("k"),
                    SqlValue::from("\"v\""),
                ],
            )
            .unwrap();

        // Hibernate & cold start -> constructor reconciles orphans against `state.get_websockets()`!
        host.simulate_hibernation();
        let report = host.core().cold_start_reconcile_report();
        assert_eq!(
            report.orphaned_connection_ids,
            vec!["ghost-conn".to_string()]
        );
        assert_eq!(report.emptied_groups, vec!["ghost-room".to_string()]);
        assert!(host
            .core()
            .store()
            .group_members("ghost-room")
            .unwrap()
            .is_empty());
        assert!(host
            .core()
            .store()
            .load_connection_items("ghost-conn")
            .unwrap()
            .is_empty());

        // 2. Multiplexed single DO alarm: connect silent client (15s handshake timeout) + later timer (60s).
        let now = host.state().now_epoch_ms();
        let ws_silent = host.connect_client("silent-conn", None).await;
        let expected_hs_deadline = now + 15_000;
        assert_eq!(host.state().current_alarm_ms(), Some(expected_hs_deadline));

        // Add a later custom timer at now + 60_000 -> single DO alarm MUST stay at MIN (now + 15_000)!
        host.core()
            .alarms()
            .schedule_typed(
                "later-timer",
                TimerKind::Custom("audit".into()),
                "",
                now + 60_000,
                vec![],
            )
            .await
            .unwrap();
        assert_eq!(host.state().current_alarm_ms(), Some(expected_hs_deadline));

        // Hibernate before alarm fires!
        host.simulate_hibernation();

        // Advance clock by 15s and fire DO alarm -> silent socket evicted with code 1008,
        // and single DO alarm automatically reschedules to now + 60_000!
        host.state().advance_ms(15_000);
        let fired = host.core().alarm().await.unwrap();
        assert_eq!(fired, 1);
        assert_eq!(
            ws_silent.closed_state(),
            Some((Some(1008), Some("Handshake timed out.".to_string())))
        );
        assert_eq!(host.state().current_alarm_ms(), Some(now + 60_000));

        // Advance remaining 45s and fire alarm -> second timer fires and alarm clears to None!
        host.state().advance_ms(45_000);
        let fired2 = host.core().alarm().await.unwrap();
        assert_eq!(fired2, 1);
        assert_eq!(host.state().current_alarm_ms(), None);
    });
}
