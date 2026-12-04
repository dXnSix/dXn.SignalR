//! Tier 1 `MockDoHost` contract tests:
//! - Exact Cloudflare Durable Object Hibernation hard limits (>16,384 B attachment, >10 tags,
//!   >256-char tag, immutable tag mutation, binary auto-response, >2,048-char auto-response).
//! - Stateless Edge Worker Router (CORS preflight, JWT/Bearer/`?access_token` auth, header
//!   sanitization, single/partition/sticky `ShardRouter`s, WebSockets-only `/negotiate`,
//!   `skipNegotiation`, strict `403` block on public `/__dispatch` & `/__coordinator`).
//! - External `CloudflareHubContext` (single-shard & multi-shard global fan-out).
//! - Server-to-client streaming (`CancelInvocation`), client-to-server streaming, and
//!   multi-protocol (`JSON` + `MessagePack`) `SerializedHubMessage` broadcast optimization.

mod common;

use std::sync::Arc;

use common::{MockDoHost, MockDoState, MockMultiShardCluster, MockWebSocket};
use dxn_signalr_cloudflare::{
    CloudflareError, CloudflareHubContext, CloudflareHubOptions, ConnectionTokenSigner,
    CoordinatorCommand, CorsConfig, DoState, DoWebSocket, EdgeHttpRequest, EdgeRouteAction,
    EdgeWorkerRouter, HubControlCommand, JwtHs256Validator, PathPartitionShardRouter,
    SignalRHubDoCore, SingleShardRouter, StaticBearerValidator, StickyPoolShardRouter,
    WireCompletionOutcome, HEADER_CONNECTION_ID, HEADER_USER_ID, MAX_ATTACHMENT_BYTES,
    MAX_AUTO_RESPONSE_CHARS, MAX_WS_TAGS, MAX_WS_TAG_LEN,
};
use dxn_signalr_protocol::{NegotiatePayload, NegotiateProtocol};
use dxn_signalr_server::{
    DynamicHub, EncodedArg, HubBuilder, HubLifetimeManager, HubMethodDescriptor, RawFrame,
    ServerError,
};
use futures_executor::block_on;
use futures_util::StreamExt;

// ================================================================================================
// 1. Cloudflare Durable Object Hard Limits Enforcement
// ================================================================================================

#[test]
fn mock_do_host_rejects_attachment_over_16384_bytes() {
    let ws = MockWebSocket::new("conn-limit-1");
    let ok_payload = vec![b'a'; MAX_ATTACHMENT_BYTES];
    ws.serialize_attachment_bytes(&ok_payload)
        .expect("16,384 bytes must succeed");
    assert_eq!(ws.attachment_len(), Some(MAX_ATTACHMENT_BYTES));

    let oversized = vec![b'a'; MAX_ATTACHMENT_BYTES + 1];
    let err = ws
        .serialize_attachment_bytes(&oversized)
        .expect_err("16,385 bytes must fail");
    assert!(matches!(err, CloudflareError::LimitExceeded(_)));
}

#[test]
fn mock_do_host_rejects_more_than_10_tags_and_tag_over_256_chars_and_tag_mutation() {
    let state = MockDoState::new("shard-limits", 1_000);

    // > 10 tags rejected
    let ws1: Arc<dyn DoWebSocket> = MockWebSocket::new("c1");
    let eleven_tags: Vec<String> = (0..=MAX_WS_TAGS).map(|i| format!("t:{i}")).collect();
    let eleven_refs: Vec<&str> = eleven_tags.iter().map(String::as_str).collect();
    let err = state
        .accept_websocket_with_tags(&ws1, &eleven_refs)
        .expect_err("> 10 tags must fail");
    assert!(matches!(err, CloudflareError::LimitExceeded(_)));

    // > 256-char tag rejected
    let ws2: Arc<dyn DoWebSocket> = MockWebSocket::new("c2");
    let long_tag = "x".repeat(MAX_WS_TAG_LEN + 1);
    let err = state
        .accept_websocket_with_tags(&ws2, &[&long_tag])
        .expect_err("> 256-char tag must fail");
    assert!(matches!(err, CloudflareError::LimitExceeded(_)));

    // Valid tags accepted, subsequent mutation rejected
    let ws3: Arc<dyn DoWebSocket> = MockWebSocket::new("c3");
    state
        .accept_websocket_with_tags(&ws3, &["cid:c3", "uid:u3"])
        .expect("valid immutable tags accepted");
    let err = state
        .try_mutate_tags(&ws3, &["cid:c3", "grp:room1"])
        .expect_err("tag mutation after accept must fail");
    assert!(matches!(err, CloudflareError::InvalidTag(_)));
    let err2 = state
        .accept_websocket_with_tags(&ws3, &["cid:c3", "grp:room1"])
        .expect_err("re-accepting socket with new tags must fail");
    assert!(matches!(err2, CloudflareError::InvalidTag(_)));
}

#[test]
fn mock_do_host_rejects_binary_auto_response_and_over_2048_chars() {
    let state = MockDoState::new("shard-auto", 1_000);

    // Binary auto-response rejected
    let err = state
        .set_binary_auto_response(&[0x02, 0x91, 0x06], &[0x02, 0x91, 0x06])
        .expect_err("binary auto-response must fail");
    assert!(matches!(err, CloudflareError::LimitExceeded(_)));

    // > 2,048 chars rejected
    let too_long = "p".repeat(MAX_AUTO_RESPONSE_CHARS + 1);
    let err = state
        .set_websocket_auto_response(&too_long, "ok")
        .expect_err("> 2,048-char request must fail");
    assert!(matches!(err, CloudflareError::LimitExceeded(_)));

    let err = state
        .set_websocket_auto_response("ok", &too_long)
        .expect_err("> 2,048-char response must fail");
    assert!(matches!(err, CloudflareError::LimitExceeded(_)));

    // Exactly 2,048 chars succeeds
    let exact = "p".repeat(MAX_AUTO_RESPONSE_CHARS);
    state
        .set_websocket_auto_response(&exact, &exact)
        .expect("2,048 chars must succeed");
}

// ================================================================================================
// 2. Stateless Edge Worker Router (CORS, Auth, Header Sanitization, Shards, /__dispatch Block)
// ================================================================================================

#[test]
fn edge_router_blocks_public_dispatch_and_handles_cors_preflight() {
    let signer = ConnectionTokenSigner::new(b"test-secret-key-32-bytes-minimum").unwrap();
    let router = EdgeWorkerRouter::new(signer, Arc::new(SingleShardRouter::new("hub-default")))
        .with_cors(CorsConfig::default());

    // Strict public block on /__dispatch and /__coordinator
    for path in [
        "/__dispatch",
        "/__dispatch/extra",
        "/test/__dispatch",
        "/__coordinator",
    ] {
        let req = EdgeHttpRequest::new("POST", path);
        match router.route(&req, 1_000) {
            EdgeRouteAction::Respond(resp) => {
                assert!(
                    resp.status == 403 || resp.status == 404,
                    "expected 403/404 for {path}, got {}",
                    resp.status
                );
            }
            EdgeRouteAction::ForwardWebSocketToDo { .. } => {
                panic!("internal path {path} must never forward");
            }
        }
    }

    // OPTIONS CORS preflight
    let preflight = EdgeHttpRequest::new("OPTIONS", "/test/negotiate")
        .with_header("Origin", "https://app.example.com");
    match router.route(&preflight, 1_000) {
        EdgeRouteAction::Respond(resp) => {
            assert_eq!(resp.status, 204);
            assert_eq!(
                resp.headers
                    .get("access-control-allow-origin")
                    .map(String::as_str),
                Some("https://app.example.com")
            );
            assert_eq!(
                resp.headers
                    .get("access-control-allow-credentials")
                    .map(String::as_str),
                Some("true")
            );
            let allow_headers = resp.headers.get("access-control-allow-headers").unwrap();
            assert!(allow_headers.contains("x-signalr-user-agent"));
            assert!(allow_headers.contains("authorization"));
        }
        other => panic!("expected Respond, got {other:?}"),
    }
}

#[test]
fn edge_router_stateless_negotiate_jwt_auth_header_sanitization_and_sharding() {
    let secret = b"super-secret-signing-key-for-tests";
    let signer = ConnectionTokenSigner::new(secret.to_vec())
        .unwrap()
        .with_ttl_ms(30_000);
    let jwt_validator = Arc::new(JwtHs256Validator::new(secret.to_vec(), true));
    let router = EdgeWorkerRouter::new(
        signer,
        Arc::new(PathPartitionShardRouter::new("/hubs/sharded/", "default")),
    )
    .with_auth(jwt_validator, true);

    let now_ms = 1_700_000_000_000;

    // 1. Missing auth fails before touching any DO.
    let unauth = EdgeHttpRequest::new(
        "POST",
        "/hubs/sharded/room-alpha/negotiate?negotiateVersion=1",
    );
    match router.route(&unauth, now_ms) {
        EdgeRouteAction::Respond(resp) => assert_eq!(resp.status, 401),
        other => panic!("expected 401, got {other:?}"),
    }

    // 2. Valid HS256 JWT succeeds on stateless /negotiate with WebSockets-only transports!
    let jwt = JwtHs256Validator::sign_jwt(
        secret,
        &serde_json::json!({
            "sub": "alice",
            "role": "admin",
            "exp": (now_ms / 1000) + 300
        }),
    )
    .unwrap();
    let neg_req = EdgeHttpRequest::new(
        "POST",
        "/hubs/sharded/room-alpha/negotiate?negotiateVersion=1",
    )
    .with_header("Authorization", format!("Bearer {jwt}"))
    .with_header("Origin", "https://client.example.com");

    let (conn_id, conn_token) = match router.route(&neg_req, now_ms) {
        EdgeRouteAction::Respond(resp) => {
            assert_eq!(resp.status, 200);
            let parsed = NegotiateProtocol::parse_response(&resp.body).unwrap();
            match parsed {
                NegotiatePayload::V1(v1) => {
                    assert_eq!(v1.negotiate_version, 1);
                    assert_eq!(v1.available_transports.len(), 1);
                    assert_eq!(v1.available_transports[0].transport, "WebSockets");
                    assert_eq!(
                        v1.available_transports[0].transfer_formats,
                        vec!["Text".to_string(), "Binary".to_string()]
                    );
                    (v1.connection_id, v1.connection_token)
                }
                other => panic!("expected V1 negotiate response, got {other:?}"),
            }
        }
        other => panic!("expected Respond, got {other:?}"),
    };

    // 3. Upgrade with signed token + spoofed client X-SignalR-* headers -> spoofed headers stripped!
    let ws_req = EdgeHttpRequest::new("GET", &format!("/hubs/sharded/room-alpha?id={conn_token}"))
        .with_header("Upgrade", "websocket")
        .with_header("X-SignalR-User-Id", "evil-spoofed-user")
        .with_header("X-SignalR-Connection-Id", "evil-spoofed-cid")
        .with_header("X-SignalR-Custom", "must-be-stripped")
        .with_header("X-Client-Header", "preserved");

    match router.route(&ws_req, now_ms + 5_000) {
        EdgeRouteAction::ForwardWebSocketToDo {
            shard_id,
            connection_id,
            user_id,
            sanitized_headers,
            ..
        } => {
            assert_eq!(shard_id, "room-alpha");
            assert_eq!(connection_id, conn_id);
            assert_eq!(user_id.as_deref(), Some("alice"));
            assert_eq!(
                sanitized_headers.get(HEADER_USER_ID).map(String::as_str),
                Some("alice")
            );
            assert_eq!(
                sanitized_headers
                    .get(HEADER_CONNECTION_ID)
                    .map(String::as_str),
                Some(conn_id.as_str())
            );
            assert!(!sanitized_headers.contains_key("x-signalr-custom"));
            assert_eq!(
                sanitized_headers.get("x-client-header").map(String::as_str),
                Some("preserved")
            );
        }
        other => panic!("expected ForwardWebSocketToDo, got {other:?}"),
    }

    // 4. Expired token rejected on WS upgrade.
    match router.route(&ws_req, now_ms + 60_000) {
        EdgeRouteAction::Respond(resp) => assert_eq!(resp.status, 401),
        other => panic!("expected 401 for expired token, got {other:?}"),
    }

    // 5. Sticky pool sharding + skipNegotiation with ?access_token=
    let sticky_router = EdgeWorkerRouter::new(
        ConnectionTokenSigner::new(secret.to_vec()).unwrap(),
        Arc::new(StickyPoolShardRouter::new("pool", 4)),
    )
    .with_auth(
        Arc::new(StaticBearerValidator::new("e2e-token", "e2e-bearer")),
        true,
    );
    let skip_req = EdgeHttpRequest::new("GET", "/test-auth?access_token=e2e-token")
        .with_header("Upgrade", "websocket");
    match sticky_router.route(&skip_req, now_ms) {
        EdgeRouteAction::ForwardWebSocketToDo {
            shard_id, user_id, ..
        } => {
            assert!(shard_id.starts_with("pool-"));
            assert_eq!(user_id.as_deref(), Some("e2e-bearer"));
        }
        other => panic!("expected ForwardWebSocketToDo for skipNegotiation, got {other:?}"),
    }
}

// ================================================================================================
// 3. External CloudflareHubContext (Single-Shard & Multi-Shard Global Fan-Out)
// ================================================================================================

#[test]
fn external_cloudflare_hub_context_single_and_global_fanout() {
    block_on(async {
        let cluster = MockMultiShardCluster::new(1_700_000_000_000);
        cluster.enable_coordinator_fanout();
        let shard1 = cluster.create_shard();
        let shard2 = cluster.create_shard();

        let c1 = dxn_signalr_server::test_support::TestClient::with_id("c-1").with_user("u1");
        let c2 = dxn_signalr_server::test_support::TestClient::with_id("c-2").with_user("u2");
        shard1.on_connected(c1.connection.clone()).await.unwrap();
        shard2.on_connected(c2.connection.clone()).await.unwrap();

        // Single-shard CloudflareHubContext targets shard1 ONLY.
        let single = CloudflareHubContext::for_shard(cluster.clone(), shard1.shard_id());
        single
            .send_all("Notify", &[EncodedArg::from("shard1-only")])
            .await
            .unwrap();
        let f1 = c1.try_read().expect("c1 should receive single-shard push");
        let (_, target, args) = dxn_signalr_server::test_support::decode_json_invocation(&f1);
        assert_eq!(target, "Notify");
        assert_eq!(args, vec![serde_json::json!("shard1-only")]);
        assert!(
            c2.try_read().is_none(),
            "c2 must not receive shard1-only push"
        );

        // Global CloudflareHubContext fans out across BOTH shards via SignalRCoordinatorDO.
        let global = CloudflareHubContext::global(cluster.clone());
        let hub_ctx = global.as_hub_context::<DynamicHub>();
        hub_ctx
            .clients()
            .all()
            .send_core("GlobalBroadcast", &[EncodedArg::from("hello-all")])
            .await
            .unwrap();
        for c in [&c1, &c2] {
            let f = c.try_read().expect("both shards receive global push");
            let (_, target, args) = dxn_signalr_server::test_support::decode_json_invocation(&f);
            assert_eq!(target, "GlobalBroadcast");
            assert_eq!(args, vec![serde_json::json!("hello-all")]);
        }
    });
}

// ================================================================================================
// 4. Streaming (Server->Client + Client->Server) & Multi-Protocol Broadcast Optimization
// ================================================================================================

#[test]
fn streaming_and_multi_protocol_broadcast_work_in_do_core() {
    block_on(async {
        let build_descriptor = || {
            let sum_desc = HubMethodDescriptor::unary(
                "SumStream",
                Vec::new(),
                Arc::new(|_ctx, _args, mut streams| {
                    Box::pin(async move {
                        let mut rx = streams.remove(0).into_inner();
                        let mut sum = 0i64;
                        while let Some(item) = rx.next().await {
                            let payload = item?;
                            let n: i64 = payload
                                .decode()
                                .map_err(|e| ServerError::InvalidArguments(e.to_string()))?;
                            sum += n;
                        }
                        Ok(Some(EncodedArg::from(sum)))
                    })
                }),
            )
            .with_upload_streams(1);

            Arc::new(
                HubBuilder::new("StreamHub")
                    .stream_method("CounterStream", |_ctx, args, _streams| {
                        Box::pin(async move {
                            let count: i64 = args
                                .first()
                                .and_then(|a| a.decode::<i64>().ok())
                                .unwrap_or(3);
                            let items: Vec<Result<EncodedArg, ServerError>> =
                                (1..=count).map(|n| Ok(EncodedArg::from(n))).collect();
                            Ok(Box::pin(futures_util::stream::iter(items))
                                as dxn_signalr_server::ServerStream)
                        })
                    })
                    .unwrap()
                    .descriptor(sum_desc)
                    .unwrap()
                    .build(),
            )
        };

        let descriptor = build_descriptor();
        let host = MockDoHost::new("stream-shard", 1_700_000_000_000, move |state| {
            let opts = CloudflareHubOptions {
                durable_upload_streams: true,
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

        // Connect JSON client + MessagePack client for multi-protocol broadcast test.
        let ws_json = host.connect_client("c-json", Some("u-all")).await;
        host.deliver(
            &ws_json,
            RawFrame::Text("{\"protocol\":\"json\",\"version\":1}\x1e".to_string()),
        )
        .await;
        assert_eq!(
            ws_json.pop_outbound(),
            Some(RawFrame::Text("{}\x1e".to_string()))
        );

        #[cfg(feature = "messagepack")]
        let ws_mp = {
            let ws = host.connect_client("c-mp", Some("u-all")).await;
            host.deliver(
                &ws,
                RawFrame::Text("{\"protocol\":\"messagepack\",\"version\":1}\x1e".to_string()),
            )
            .await;
            assert_eq!(
                ws.pop_outbound(),
                Some(RawFrame::Text("{}\x1e".to_string()))
            );
            ws
        };

        // Multi-protocol broadcast via SerializedHubMessage (JSON text + MessagePack binary).
        host.core()
            .lifetime_manager()
            .send_user("u-all", "PingUser", &[EncodedArg::from("hi")])
            .await
            .unwrap();
        let json_msg = ws_json.pop_outbound().expect("json client got broadcast");
        assert!(matches!(json_msg, RawFrame::Text(ref t) if t.contains("PingUser")));
        #[cfg(feature = "messagepack")]
        {
            let mp_msg = ws_mp.pop_outbound().expect("msgpack client got broadcast");
            assert!(matches!(mp_msg, RawFrame::Binary(ref b) if !b.is_empty()));
        }

        // Server->Client streaming (`StreamInvocation`, type 4)
        host.deliver(
            &ws_json,
            RawFrame::Text(
                r#"{"type":4,"invocationId":"s1","target":"CounterStream","arguments":[3]}"#
                    .to_string()
                    + "\x1e",
            ),
        )
        .await;
        host.state().drain_wait_until().await;
        let stream_frames = ws_json.drain_outbound();
        assert_eq!(stream_frames.len(), 4); // 3 StreamItems + 1 Completion
        assert!(
            matches!(&stream_frames[0], RawFrame::Text(t) if t.contains("\"type\":2") && t.contains("\"item\":1"))
        );
        assert!(
            matches!(&stream_frames[2], RawFrame::Text(t) if t.contains("\"type\":2") && t.contains("\"item\":3"))
        );
        assert!(matches!(&stream_frames[3], RawFrame::Text(t) if t.contains("\"type\":3")));

        // Client->Server upload streaming (`SumStream` with streamIds=["up1"])
        host.deliver(
            &ws_json,
            RawFrame::Text(
                r#"{"type":1,"invocationId":"inv-sum","target":"SumStream","arguments":[],"streamIds":["up1"]}"#
                    .to_string()
                    + "\x1e",
            ),
        )
        .await;
        let bg_tasks = host.state().take_wait_until();
        assert_eq!(bg_tasks.len(), 1);
        let feed = async {
            host.deliver(
                &ws_json,
                RawFrame::Text(r#"{"type":2,"invocationId":"up1","item":10}"#.to_string() + "\x1e"),
            )
            .await;
            host.deliver(
                &ws_json,
                RawFrame::Text(r#"{"type":2,"invocationId":"up1","item":20}"#.to_string() + "\x1e"),
            )
            .await;
            host.deliver(
                &ws_json,
                RawFrame::Text(r#"{"type":3,"invocationId":"up1"}"#.to_string() + "\x1e"),
            )
            .await;
        };
        let (_, _) =
            futures_util::future::join(futures_util::future::join_all(bg_tasks), feed).await;
        let sum_frame = ws_json.pop_outbound().expect("SumStream completion");
        assert!(
            matches!(sum_frame, RawFrame::Text(ref t) if t.contains("\"invocationId\":\"inv-sum\"") && t.contains("\"result\":30")),
            "expected SumStream result 30, got {sum_frame:?}"
        );
    });
}

#[test]
fn coordinator_fanout_and_control_commands_json_round_trip() {
    let fanout = CoordinatorCommand::Fanout {
        command: HubControlCommand::SendAll {
            method: "ReceiveBroadcast".to_string(),
            args: vec![EncodedArg::from("global-fanout")],
        },
    };
    let wire = serde_json::to_string(&fanout).expect("serialize CoordinatorCommand::Fanout");
    let parsed_val: serde_json::Value = serde_json::from_str(&wire).expect("valid JSON");
    assert_eq!(parsed_val["cmd"], serde_json::json!("fanout"));
    assert_eq!(parsed_val["command"]["cmd"], serde_json::json!("send_all"));
    assert_eq!(
        parsed_val["command"]["method"],
        serde_json::json!("ReceiveBroadcast")
    );
    let round_tripped: CoordinatorCommand =
        serde_json::from_str(&wire).expect("deserialize CoordinatorCommand::Fanout");
    assert!(matches!(
        round_tripped,
        CoordinatorCommand::Fanout {
            command: HubControlCommand::SendAll { ref method, ref args }
        } if method == "ReceiveBroadcast" && args == &[EncodedArg::from("global-fanout")]
    ));

    let deliver = HubControlCommand::DeliverClientResult {
        conn_id: "c1".to_string(),
        invocation_id: "inv-1".to_string(),
        outcome: WireCompletionOutcome::JsonResult {
            raw_json: "42".to_string(),
        },
    };
    let deliver_wire = serde_json::to_string(&deliver).expect("serialize DeliverClientResult");
    let deliver_rt: HubControlCommand =
        serde_json::from_str(&deliver_wire).expect("deserialize DeliverClientResult");
    assert!(matches!(
        deliver_rt,
        HubControlCommand::DeliverClientResult {
            outcome: WireCompletionOutcome::JsonResult { ref raw_json },
            ..
        } if raw_json == "42"
    ));
}
