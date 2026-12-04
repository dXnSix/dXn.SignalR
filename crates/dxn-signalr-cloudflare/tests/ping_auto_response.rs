//! Tier 1 Ping Auto-Response & MessagePack Fast-Path Tests.
//!
//! Verifies:
//! 1. JSON ping `{"type":6}\x1e` is answered directly at Cloudflare's edge with `{"type":6}\x1e`
//!    with **0 DO wake** (`do_wake_count == 0`), incrementing `edge_auto_response_count` and
//!    updating `ws.auto_response_timestamp_ms()`.
//! 2. MessagePack binary ping `[0x02, 0x91, 0x06]` hits the zero-allocation fast-path in
//!    `websocket_message`, replying `[0x02, 0x91, 0x06]` with **0 attachment deserializations**
//!    and **0 SQLite queries**!

mod common;

use std::sync::Arc;

use common::MockDoHost;
use dxn_signalr_cloudflare::{
    CloudflareHubOptions, DoState, DoWebSocket, SignalRHubDoCore, JSON_PING_PAYLOAD,
    MSGPACK_PING_BYTES,
};
use dxn_signalr_server::{DynamicHub, EncodedArg, HubBuilder, RawFrame};
use futures_executor::block_on;

fn echo_descriptor() -> Arc<dxn_signalr_server::HubDescriptor> {
    Arc::new(
        HubBuilder::new("PingTestHub")
            .method("Echo", |_ctx, args, _streams| {
                Box::pin(async move { Ok(args.into_iter().next()) })
            })
            .unwrap()
            .build(),
    )
}

#[test]
fn json_ping_auto_responds_at_edge_with_zero_do_wake_and_updates_timestamp() {
    block_on(async {
        let descriptor = echo_descriptor();
        let mut host = MockDoHost::new("ping-json", 1_700_000_000_000, move |state| {
            SignalRHubDoCore::<DynamicHub>::with_default_activator(
                state,
                descriptor.clone(),
                CloudflareHubOptions::default(),
                None,
            )
            .unwrap()
        });

        // Verify constructor configured the exact SignalR JSON ping pair.
        assert_eq!(
            host.state().get_websocket_auto_response(),
            Some((JSON_PING_PAYLOAD.to_string(), JSON_PING_PAYLOAD.to_string()))
        );

        let ws = host.connect_client("c-json-ping", None).await;
        host.deliver(
            &ws,
            RawFrame::Text("{\"protocol\":\"json\",\"version\":1}\x1e".to_string()),
        )
        .await;
        assert_eq!(
            ws.pop_outbound(),
            Some(RawFrame::Text("{}\x1e".to_string()))
        );

        // Hibernate DO and reset counters.
        host.simulate_hibernation();
        host.state().reset_counters();
        host.state().rusqlite().reset_query_count();
        ws.reset_attachment_read_count();

        // Advance clock and send 3 JSON pings -> ALL 3 answered at edge, 0 DO wakes, 0 SQL queries!
        let t1 = host.state().advance_ms(15_000);
        host.deliver(&ws, RawFrame::Text(JSON_PING_PAYLOAD.to_string()))
            .await;
        assert_eq!(ws.auto_response_timestamp_ms(), Some(t1));

        let t2 = host.state().advance_ms(15_000);
        host.deliver(&ws, RawFrame::Text(JSON_PING_PAYLOAD.to_string()))
            .await;
        assert_eq!(ws.auto_response_timestamp_ms(), Some(t2));

        let t3 = host.state().advance_ms(15_000);
        host.deliver(&ws, RawFrame::Text(JSON_PING_PAYLOAD.to_string()))
            .await;
        assert_eq!(ws.auto_response_timestamp_ms(), Some(t3));

        assert_eq!(host.state().edge_auto_response_count(), 3);
        assert_eq!(
            host.state().do_wake_count(),
            0,
            "JSON pings must NEVER wake the Durable Object"
        );
        assert_eq!(ws.attachment_read_count(), 0);
        assert_eq!(host.state().rusqlite().query_count(), 0);

        let replies = ws.drain_outbound();
        assert_eq!(
            replies,
            vec![
                RawFrame::Text(JSON_PING_PAYLOAD.to_string()),
                RawFrame::Text(JSON_PING_PAYLOAD.to_string()),
                RawFrame::Text(JSON_PING_PAYLOAD.to_string()),
            ]
        );

        // Normal invocation wakes DO and works cleanly afterwards.
        host.deliver(
            &ws,
            RawFrame::Text(
                r#"{"type":1,"invocationId":"1","target":"Echo","arguments":["alive"]}"#
                    .to_string()
                    + "\x1e",
            ),
        )
        .await;
        assert_eq!(host.state().do_wake_count(), 1);
        assert!(matches!(
            ws.pop_outbound(),
            Some(RawFrame::Text(ref t)) if t.contains("\"result\":\"alive\"")
        ));
    });
}

#[test]
fn messagepack_ping_hits_zero_alloc_fast_path_without_touching_attachment_or_sqlite() {
    block_on(async {
        let descriptor = echo_descriptor();
        let mut host = MockDoHost::new("ping-mp", 1_700_000_000_000, move |state| {
            SignalRHubDoCore::<DynamicHub>::with_default_activator(
                state,
                descriptor.clone(),
                CloudflareHubOptions::default(),
                None,
            )
            .unwrap()
        });

        let ws = host.connect_client("c-mp-ping", None).await;
        host.deliver(
            &ws,
            RawFrame::Text("{\"protocol\":\"json\",\"version\":1}\x1e".to_string()),
        )
        .await;
        assert_eq!(
            ws.pop_outbound(),
            Some(RawFrame::Text("{}\x1e".to_string()))
        );

        host.simulate_hibernation();
        host.state().reset_counters();
        host.state().rusqlite().reset_query_count();
        ws.reset_attachment_read_count();

        // Send exact MessagePack binary ping `[0x02, 0x91, 0x06]`.
        host.deliver(&ws, RawFrame::Binary(MSGPACK_PING_BYTES.to_vec()))
            .await;

        assert_eq!(
            host.state().edge_auto_response_count(),
            0,
            "binary frames cannot use edge text auto-response"
        );
        assert_eq!(host.state().do_wake_count(), 1);
        assert_eq!(
            ws.attachment_read_count(),
            0,
            "MessagePack ping fast-path must NOT deserialize attachment"
        );
        assert_eq!(
            host.state().rusqlite().query_count(),
            0,
            "MessagePack ping fast-path must NOT touch SQLite"
        );
        assert_eq!(
            ws.pop_outbound(),
            Some(RawFrame::Binary(MSGPACK_PING_BYTES.to_vec()))
        );

        // Verify broadcast still works after MessagePack ping.
        host.core()
            .lifetime_manager()
            .send_connection("c-mp-ping", "Check", &[EncodedArg::from(42)])
            .await
            .unwrap();
        assert!(matches!(
            ws.pop_outbound(),
            Some(RawFrame::Text(ref t)) if t.contains("Check") && t.contains("42")
        ));
    });
}
