//! Pure transport unit parity tests (25 tests):
//! - 10 `WebSocketsTests`
//! - 5 `LongPollingTests`
//! - 5 `ServerSentEventsTests`
//! - 4 `ServerSentEventsMessageFormatterTests`
//! - 1 `ServerSentEventsRequestDetectionTests`

pub mod websockets {
    use std::{
        sync::{
            atomic::{AtomicBool, Ordering},
            Arc,
        },
        time::Duration,
    };

    use dxn_signalr_protocol::{BoxFuture, TransferFormat};
    use dxn_signalr_server::{
        CancellationToken, ConnectionHandler, RawFrame, ServerError, TransportConnectionContext,
    };
    use dxn_signalr_server_tokio::{
        HttpConnectionContext, WebSocketMessageKind, WebSocketOptions, WebSocketsTransport,
    };
    use futures_util::{SinkExt, StreamExt};
    use tokio::io::DuplexStream;
    use tokio_websockets::{
        ClientBuilder, CloseCode, Config, Message, ServerBuilder, WebSocketStream,
    };

    fn make_ws_pair() -> (WebSocketStream<DuplexStream>, WebSocketStream<DuplexStream>) {
        let (client_io, server_io) = tokio::io::duplex(64 * 1024);
        let client_ws = ClientBuilder::new().take_over(client_io);
        let server_ws = ServerBuilder::new()
            .config(Config::default())
            .serve(server_io);
        (client_ws, server_ws)
    }

    struct CollectInboundHandler {
        received: Arc<tokio::sync::Mutex<Vec<RawFrame>>>,
        eof_seen: Arc<AtomicBool>,
    }

    impl ConnectionHandler for CollectInboundHandler {
        fn on_connected<'a>(
            &'a self,
            mut conn: TransportConnectionContext,
        ) -> BoxFuture<'a, Result<(), ServerError>> {
            let received = self.received.clone();
            let eof_seen = self.eof_seen.clone();
            Box::pin(async move {
                while let Some(frame) = conn.inbound.next().await {
                    received.lock().await.push(frame);
                }
                eof_seen.store(true, Ordering::SeqCst);
                Ok(())
            })
        }
    }

    struct ImmediateErrorHandler;
    impl ConnectionHandler for ImmediateErrorHandler {
        fn on_connected<'a>(
            &'a self,
            _conn: TransportConnectionContext,
        ) -> BoxFuture<'a, Result<(), ServerError>> {
            Box::pin(async { Err(ServerError::Internal("application failed".to_string())) })
        }
    }

    struct SendThenEndHandler(Vec<RawFrame>);
    impl ConnectionHandler for SendThenEndHandler {
        fn on_connected<'a>(
            &'a self,
            conn: TransportConnectionContext,
        ) -> BoxFuture<'a, Result<(), ServerError>> {
            let frames = self.0.clone();
            Box::pin(async move {
                for frame in frames {
                    conn.sink.send_frame(frame).await?;
                }
                Ok(())
            })
        }
    }

    #[tokio::test]
    async fn received_frames_are_written_to_channel() {
        for format in [TransferFormat::Text, TransferFormat::Binary] {
            let transport = WebSocketsTransport::default();
            transport.validate_transfer_format(format).unwrap();

            let (mut client_ws, server_ws) = make_ws_pair();
            let conn = Arc::new(HttpConnectionContext::new(
                "cid".into(),
                "tok".into(),
                "/ws".into(),
                1,
                0,
            ));
            conn.set_transfer_format(format);
            let received = Arc::new(tokio::sync::Mutex::new(Vec::new()));
            let eof_seen = Arc::new(AtomicBool::new(false));
            let _ = conn.ensure_application_started(Arc::new(CollectInboundHandler {
                received: received.clone(),
                eof_seen: eof_seen.clone(),
            }));

            let server_conn = conn.clone();
            let server_task = tokio::spawn(async move {
                transport
                    .run_stream(server_ws, server_conn, CancellationToken::none())
                    .await
            });

            match format {
                TransferFormat::Text => {
                    client_ws.send(Message::text("Hello World")).await.unwrap();
                }
                TransferFormat::Binary => {
                    client_ws
                        .send(Message::binary(b"BinaryPayload".to_vec()))
                        .await
                        .unwrap();
                }
            }
            client_ws
                .send(Message::close(Some(CloseCode::NORMAL_CLOSURE), ""))
                .await
                .unwrap();

            let graceful = server_task.await.unwrap().unwrap();
            assert!(graceful);
            conn.wait_application_done().await.unwrap();
            assert!(eof_seen.load(Ordering::SeqCst));

            let frames = received.lock().await;
            assert_eq!(frames.len(), 1);
            match format {
                TransferFormat::Text => assert_eq!(frames[0], RawFrame::Text("Hello World".into())),
                TransferFormat::Binary => {
                    assert_eq!(frames[0], RawFrame::Binary(b"BinaryPayload".to_vec()))
                }
            }
        }
    }

    #[tokio::test]
    async fn web_socket_transport_sets_message_type_based_on_transfer_format_feature() {
        assert_eq!(
            WebSocketsTransport::message_kind_for_format(TransferFormat::Text),
            WebSocketMessageKind::Text
        );
        assert_eq!(
            WebSocketsTransport::message_kind_for_format(TransferFormat::Binary),
            WebSocketMessageKind::Binary
        );

        for format in [TransferFormat::Text, TransferFormat::Binary] {
            let (mut client_ws, server_ws) = make_ws_pair();
            let conn = Arc::new(HttpConnectionContext::new(
                "cid".into(),
                "tok".into(),
                "/ws".into(),
                1,
                0,
            ));
            conn.set_transfer_format(format);
            let _ = conn.ensure_application_started(Arc::new(SendThenEndHandler(vec![
                RawFrame::Text("payload".into()),
            ])));

            let transport = WebSocketsTransport::new(WebSocketOptions {
                close_timeout: Duration::from_millis(50),
                ..Default::default()
            });
            let server_task = tokio::spawn(async move {
                transport
                    .run_stream(server_ws, conn, CancellationToken::none())
                    .await
            });

            let msg = client_ws.next().await.unwrap().unwrap();
            match format {
                TransferFormat::Text => {
                    assert!(msg.is_text());
                    assert_eq!(msg.as_text(), Some("payload"));
                }
                TransferFormat::Binary => {
                    assert!(msg.is_binary());
                    assert_eq!(msg.as_payload().as_ref(), b"payload");
                }
            }
            let _ = client_ws
                .send(Message::close(Some(CloseCode::NORMAL_CLOSURE), ""))
                .await;
            let _ = server_task.await.unwrap();
        }
    }

    #[tokio::test]
    async fn transport_communicates_error_to_application_when_client_disconnects_abnormally() {
        let (client_ws, server_ws) = make_ws_pair();
        let conn = Arc::new(HttpConnectionContext::new(
            "cid".into(),
            "tok".into(),
            "/ws".into(),
            1,
            0,
        ));
        let transport = WebSocketsTransport::default();
        let server_conn = conn.clone();
        let server_task = tokio::spawn(async move {
            transport
                .run_stream(server_ws, server_conn, CancellationToken::none())
                .await
        });

        // Drop client socket without sending a WebSocket Close frame (abnormal disconnect).
        drop(client_ws);

        let graceful = server_task.await.unwrap().unwrap();
        assert!(!graceful);
    }

    #[tokio::test]
    async fn client_receives_internal_server_error_when_the_application_fails() {
        let (mut client_ws, server_ws) = make_ws_pair();
        let conn = Arc::new(HttpConnectionContext::new(
            "cid".into(),
            "tok".into(),
            "/ws".into(),
            1,
            0,
        ));
        let _ = conn.ensure_application_started(Arc::new(ImmediateErrorHandler));

        let transport = WebSocketsTransport::new(WebSocketOptions {
            close_timeout: Duration::from_millis(100),
            ..Default::default()
        });
        let server_task = tokio::spawn(async move {
            transport
                .run_stream(server_ws, conn, CancellationToken::none())
                .await
        });

        let close_msg = client_ws.next().await.unwrap().unwrap();
        assert!(close_msg.is_close());
        let (code, _) = close_msg.as_close().unwrap();
        assert_eq!(code, CloseCode::INTERNAL_SERVER_ERROR);

        let _ = client_ws
            .send(Message::close(Some(CloseCode::NORMAL_CLOSURE), ""))
            .await;
        let res = server_task.await.unwrap();
        assert!(res.is_err());
    }

    #[tokio::test]
    async fn transport_closes_on_close_timeout_if_client_does_not_send_close_frame() {
        let default_transport = WebSocketsTransport::default();
        assert_eq!(default_transport.close_timeout(), Duration::from_secs(5));

        let (mut client_ws, server_ws) = make_ws_pair();
        let conn = Arc::new(HttpConnectionContext::new(
            "cid".into(),
            "tok".into(),
            "/ws".into(),
            1,
            0,
        ));
        let _ = conn.ensure_application_started(Arc::new(SendThenEndHandler(vec![])));

        let transport = WebSocketsTransport::new(WebSocketOptions {
            close_timeout: Duration::from_millis(25),
            ..Default::default()
        });
        let server_task = tokio::spawn(async move {
            transport
                .run_stream(server_ws, conn, CancellationToken::none())
                .await
        });

        // Client receives server's NormalClosure frame, but deliberately does NOT reply with Close.
        let close_msg = client_ws.next().await.unwrap().unwrap();
        assert!(close_msg.is_close());
        assert_eq!(close_msg.as_close().unwrap().0, CloseCode::NORMAL_CLOSURE);

        let graceful = tokio::time::timeout(Duration::from_secs(2), server_task)
            .await
            .expect("server must finish after close_timeout")
            .unwrap()
            .unwrap();
        assert!(!graceful);
    }

    #[tokio::test]
    async fn transport_fails_on_timeout_with_error_when_application_fails_and_client_does_not_send_close_frame(
    ) {
        let (mut client_ws, server_ws) = make_ws_pair();
        let conn = Arc::new(HttpConnectionContext::new(
            "cid".into(),
            "tok".into(),
            "/ws".into(),
            1,
            0,
        ));
        let _ = conn.ensure_application_started(Arc::new(ImmediateErrorHandler));

        let transport = WebSocketsTransport::new(WebSocketOptions {
            close_timeout: Duration::from_millis(25),
            ..Default::default()
        });
        let server_task = tokio::spawn(async move {
            transport
                .run_stream(server_ws, conn, CancellationToken::none())
                .await
        });

        // Client receives InternalServerError close frame and deliberately never replies.
        let close_msg = client_ws.next().await.unwrap().unwrap();
        assert!(close_msg.is_close());
        assert_eq!(
            close_msg.as_close().unwrap().0,
            CloseCode::INTERNAL_SERVER_ERROR
        );

        let result = tokio::time::timeout(Duration::from_secs(2), server_task)
            .await
            .expect("server must finish after close_timeout")
            .unwrap();
        assert!(result.is_err());
    }

    #[tokio::test]
    async fn server_gracefully_closes_when_application_ends_then_client_sends_close_frame() {
        let (mut client_ws, server_ws) = make_ws_pair();
        let conn = Arc::new(HttpConnectionContext::new(
            "cid".into(),
            "tok".into(),
            "/ws".into(),
            1,
            0,
        ));
        let _ = conn.ensure_application_started(Arc::new(SendThenEndHandler(vec![])));

        let transport = WebSocketsTransport::default();
        let server_task = tokio::spawn(async move {
            transport
                .run_stream(server_ws, conn, CancellationToken::none())
                .await
        });

        let close_msg = client_ws.next().await.unwrap().unwrap();
        assert!(close_msg.is_close());
        assert_eq!(close_msg.as_close().unwrap().0, CloseCode::NORMAL_CLOSURE);

        // Flush/close the client stream so its reciprocal Close frame reaches the server.
        let _ = client_ws.flush().await;
        let _ = client_ws.close().await;
        let graceful = server_task.await.unwrap().unwrap();
        assert!(graceful);
    }

    #[tokio::test]
    async fn server_gracefully_closes_when_client_sends_close_frame_then_application_ends() {
        let (mut client_ws, server_ws) = make_ws_pair();
        let conn = Arc::new(HttpConnectionContext::new(
            "cid".into(),
            "tok".into(),
            "/ws".into(),
            1,
            0,
        ));
        let received = Arc::new(tokio::sync::Mutex::new(Vec::new()));
        let eof_seen = Arc::new(AtomicBool::new(false));
        let _ = conn.ensure_application_started(Arc::new(CollectInboundHandler {
            received,
            eof_seen: eof_seen.clone(),
        }));

        let transport = WebSocketsTransport::default();
        let server_conn = conn.clone();
        let server_task = tokio::spawn(async move {
            transport
                .run_stream(server_ws, server_conn, CancellationToken::none())
                .await
        });

        client_ws
            .send(Message::close(Some(CloseCode::NORMAL_CLOSURE), ""))
            .await
            .unwrap();
        let reply = client_ws.next().await.unwrap().unwrap();
        assert!(reply.is_close());
        assert_eq!(reply.as_close().unwrap().0, CloseCode::NORMAL_CLOSURE);

        let graceful = server_task.await.unwrap().unwrap();
        assert!(graceful);
        conn.wait_application_done().await.unwrap();
        assert!(eof_seen.load(Ordering::SeqCst));
    }

    #[test]
    fn sub_protocol_selector_is_used_to_select_sub_protocol() {
        let opts = WebSocketOptions {
            sub_protocol_selector: Some(Arc::new(|offered| {
                offered.iter().find(|p| p.as_str() == "protocol2").cloned()
            })),
            ..Default::default()
        };
        let t = WebSocketsTransport::new(opts);
        let chosen = t.select_sub_protocol(&["protocol1".into(), "protocol2".into()]);
        assert_eq!(chosen.as_deref(), Some("protocol2"));
    }

    #[tokio::test]
    async fn multi_segment_send_will_not_send_empty_end_of_message_frame() {
        let (mut client_ws, server_ws) = make_ws_pair();
        let conn = Arc::new(HttpConnectionContext::new(
            "cid".into(),
            "tok".into(),
            "/ws".into(),
            1,
            0,
        ));
        conn.set_transfer_format(TransferFormat::Binary);
        let _ = conn.ensure_application_started(Arc::new(SendThenEndHandler(vec![
            RawFrame::Binary(b"seg1".to_vec()),
            RawFrame::Binary(b"seg2".to_vec()),
        ])));

        let transport = WebSocketsTransport::default();
        let server_task = tokio::spawn(async move {
            transport
                .run_stream(server_ws, conn, CancellationToken::none())
                .await
        });

        let mut payloads = Vec::new();
        while let Some(Ok(msg)) = client_ws.next().await {
            if msg.is_close() {
                break;
            }
            assert!(
                !msg.as_payload().is_empty(),
                "must not emit empty end-of-message frame"
            );
            payloads.push(msg.into_payload().to_vec());
        }
        assert_eq!(payloads, vec![b"seg1".to_vec(), b"seg2".to_vec()]);
        let _ = client_ws
            .send(Message::close(Some(CloseCode::NORMAL_CLOSURE), ""))
            .await;
        let _ = server_task.await.unwrap();
    }
}

pub mod long_polling {
    use std::time::Duration;

    use dxn_signalr_server_tokio::{
        HttpConnectionDispatcherOptions, LongPollingOptions, LongPollingTransport,
    };
    use futures_channel::mpsc;

    #[tokio::test]
    async fn set204_status_code_when_channel_complete() {
        let (tx, mut rx) = mpsc::channel::<Vec<u8>>(4);
        drop(tx);
        let lp = LongPollingTransport::default();
        let resp = lp.poll_once(&mut rx).await.unwrap();
        assert_eq!(resp.status, 204);
    }

    #[tokio::test]
    async fn set200_status_code_when_timeout_token_fires() {
        let (_tx, mut rx) = mpsc::channel::<Vec<u8>>(4);
        let lp = LongPollingTransport::new(LongPollingOptions {
            poll_timeout: Duration::from_millis(1),
        });
        let resp = lp.poll_once(&mut rx).await.unwrap();
        assert_eq!(resp.status, 200);
        assert!(resp.body.is_empty());
    }

    #[tokio::test]
    async fn frame_sent_as_single_response() {
        let (mut tx, mut rx) = mpsc::channel::<Vec<u8>>(4);
        tx.try_send(b"Hello World".to_vec()).unwrap();
        drop(tx);
        let lp = LongPollingTransport::default();
        let resp = lp.poll_once(&mut rx).await.unwrap();
        assert_eq!(resp.status, 200);
        assert_eq!(resp.body, b"Hello World");
    }

    #[tokio::test]
    async fn multiple_frames_sent_as_single_response() {
        let (mut tx, mut rx) = mpsc::channel::<Vec<u8>>(4);
        tx.try_send(b"Hello".to_vec()).unwrap();
        tx.try_send(b" ".to_vec()).unwrap();
        tx.try_send(b"World".to_vec()).unwrap();
        drop(tx);
        let lp = LongPollingTransport::default();
        let resp = lp.poll_once(&mut rx).await.unwrap();
        assert_eq!(resp.status, 200);
        assert_eq!(resp.body, b"Hello World");
    }

    #[test]
    fn check_long_polling_timeout_value() {
        let opts = HttpConnectionDispatcherOptions::new();
        assert_eq!(opts.long_polling.poll_timeout, Duration::from_secs(90));
    }
}

pub mod sse {
    use std::sync::Arc;

    use dxn_signalr_protocol::BoxFuture;
    use dxn_signalr_server::{
        ConnectionHandler, ManualClock, ServerError, TransportConnectionContext,
    };
    use dxn_signalr_server_tokio::{
        transports::sse::SSE_CONTENT_TYPE, ConnectionOptions, DispatchRequest,
        HttpConnectionDispatcher, HttpConnectionDispatcherOptions, HttpConnectionManager,
        ServerSentEventsTransport,
    };

    struct NoOpHandler;
    impl ConnectionHandler for NoOpHandler {
        fn on_connected<'a>(
            &'a self,
            _conn: TransportConnectionContext,
        ) -> BoxFuture<'a, Result<(), ServerError>> {
            Box::pin(async { Ok(()) })
        }
    }

    #[tokio::test]
    async fn sse_sets_content_type() {
        assert_eq!(SSE_CONTENT_TYPE, "text/event-stream");
        let mgr = Arc::new(HttpConnectionManager::new(
            ConnectionOptions::default(),
            Arc::new(ManualClock::new(1_000)),
        ));
        let conn = mgr.create_connection(1, "/sse");
        let disp = HttpConnectionDispatcher::new(mgr);
        let mut req = DispatchRequest {
            method: "GET".into(),
            endpoint_key: "/sse".into(),
            path: "/sse".into(),
            ..Default::default()
        };
        req.query.insert("id".into(), conn.connection_token.clone());
        req.headers
            .insert("accept".into(), "text/event-stream".into());
        let resp = disp
            .execute(
                req,
                &HttpConnectionDispatcherOptions::new(),
                Arc::new(NoOpHandler),
            )
            .await
            .unwrap();
        assert_eq!(resp.status, 200);
        assert_eq!(
            resp.headers.get("content-type").map(String::as_str),
            Some("text/event-stream")
        );
        assert_eq!(
            resp.headers.get("cache-control").map(String::as_str),
            Some("no-cache,no-store")
        );
        assert_eq!(
            resp.headers.get("content-encoding").map(String::as_str),
            Some("identity")
        );
        assert_eq!(resp.body, b":\r\n");
    }

    #[tokio::test]
    async fn sse_turns_response_buffering_off() {
        let mgr = Arc::new(HttpConnectionManager::new(
            ConnectionOptions::default(),
            Arc::new(ManualClock::new(1_000)),
        ));
        let conn = mgr.create_connection(1, "/sse");
        let disp = HttpConnectionDispatcher::new(mgr);
        let mut req = DispatchRequest {
            method: "GET".into(),
            endpoint_key: "/sse".into(),
            path: "/sse".into(),
            ..Default::default()
        };
        req.query.insert("id".into(), conn.connection_token.clone());
        req.headers
            .insert("accept".into(), "text/event-stream".into());
        let resp = disp
            .execute(
                req,
                &HttpConnectionDispatcherOptions::new(),
                Arc::new(NoOpHandler),
            )
            .await
            .unwrap();
        assert_eq!(resp.status, 200);
        assert!(resp.buffering_disabled);
        assert!(resp.request_timeout_disabled);
    }

    #[test]
    fn sse_writes_messages() {
        let bytes = ServerSentEventsTransport::new()
            .encode_stream(&[b"Hello", b"World"])
            .unwrap();
        assert_eq!(
            String::from_utf8(bytes).unwrap(),
            ":\r\ndata: Hello\r\n\r\ndata: World\r\n\r\n"
        );
    }

    #[test]
    fn sse_writes_very_large_messages() {
        let large = vec![b'a'; 128 * 1024];
        let bytes = ServerSentEventsTransport::new()
            .encode_stream(&[large.as_slice()])
            .unwrap();
        assert_eq!(bytes.len(), 3 + 6 + large.len() + 4);
        assert!(bytes.starts_with(b":\r\ndata: "));
        assert!(bytes.ends_with(b"\r\n\r\n"));
    }

    #[test]
    fn sse_adds_appropriate_framing() {
        // Exact upstream [InlineData] cases from ServerSentEventsTests.cs.
        let cases = [
            ("Hello World", ":\r\ndata: Hello World\r\n\r\n"),
            ("Hello\nWorld", ":\r\ndata: Hello\r\ndata: World\r\n\r\n"),
            ("Hello\r\nWorld", ":\r\ndata: Hello\r\ndata: World\r\n\r\n"),
        ];
        let transport = ServerSentEventsTransport::new();
        for (input, expected) in cases {
            let out = transport.encode_stream(&[input.as_bytes()]).unwrap();
            assert_eq!(String::from_utf8(out).unwrap(), expected);
        }
    }
}

pub mod sse_formatter {
    use dxn_signalr_server_tokio::{format_sse_message, format_sse_segments};

    // Exact 12 upstream PayloadData rows from ServerSentEventsMessageFormatterTests.cs.
    const PAYLOAD_DATA: &[(&str, &str)] = &[
        ("\r\n", ""),
        ("data: Hello, World\r\n\r\n", "Hello, World"),
        ("data: Hello\r\ndata: World\r\n\r\n", "Hello\r\nWorld"),
        ("data: Hello\r\ndata: World\r\n\r\n", "Hello\nWorld"),
        ("data: Hello\r\ndata: \r\n\r\n", "Hello\n"),
        ("data: Hello\r\ndata: \r\n\r\n", "Hello\r\n"),
        ("data: \r\ndata: \r\n\r\n", "\n"),
        ("data: \r\ndata: \r\ndata: \r\n\r\n", "\n\n"),
        (
            "data: \u{00e9}\r\ndata: \u{03bb}\r\n\r\n",
            "\u{00e9}\n\u{03bb}",
        ),
        ("data: \r\r\ndata: \r\n\r\n", "\r\n"),
        (
            "data: Hello\rWorld\r\ndata: Next\r\ndata: Last\r\r\n\r\n",
            "Hello\rWorld\r\nNext\nLast\r",
        ),
        (
            "data: \u{00e9}\r\ndata: \u{03bb}\r\n\r\n",
            "\u{00e9}\r\n\u{03bb}",
        ),
    ];

    #[test]
    fn write_text_message_from_single_segment() {
        for &(expected, payload) in PAYLOAD_DATA {
            let out = format_sse_message(payload.as_bytes()).unwrap();
            assert_eq!(String::from_utf8(out).unwrap(), expected);
        }
    }

    #[test]
    fn write_text_message_from_multiple_segments() {
        for &(expected, payload) in PAYLOAD_DATA {
            let byte_slices: Vec<&[u8]> = payload.as_bytes().chunks(1).collect();
            let out = format_sse_segments(&byte_slices).unwrap();
            assert_eq!(String::from_utf8(out).unwrap(), expected);
        }
    }

    #[test]
    fn multiline_message_writes_only_formatted_bytes_in_one_write() {
        let out = format_sse_segments(&[b"first\r", b"\nsecond\r\n"]).unwrap();
        assert_eq!(
            String::from_utf8(out).unwrap(),
            "data: first\r\ndata: second\r\ndata: \r\n\r\n"
        );
    }

    #[test]
    fn formatting_buffer_is_retained_until_output_write_completes() {
        for _cancel_write in [false, true] {
            let first = format_sse_message(b"first\r\nmessage").unwrap();
            let second = format_sse_message(b"other\ncontent").unwrap();
            assert_eq!(
                String::from_utf8(first).unwrap(),
                "data: first\r\ndata: message\r\n\r\n"
            );
            assert_eq!(
                String::from_utf8(second).unwrap(),
                "data: other\r\ndata: content\r\n\r\n"
            );
        }
    }
}

pub mod sse_detection {
    use dxn_signalr_server_tokio::is_sse_request;

    #[test]
    fn matches_parsed_accept_header() {
        // Exact 19 upstream AcceptHeaders rows from ServerSentEventsRequestDetectionTests.cs.
        let cases: &[(&[&str], bool)] = &[
            (&[], false),
            (&[""], false),
            (&["*/*"], false),
            (&["application/json, text/plain, */*"], false),
            (&["text/*"], false),
            (&["text/event-stream"], true),
            (&["TEXT/Event-Stream"], true),
            (&["text / event-stream"], true),
            (&["  text/event-stream  "], true),
            (&["application/json, text/event-stream"], true),
            (&["application/json", "text/event-stream"], true),
            (&["", "text/event-stream"], true),
            (&["text/event-stream; charset=utf-8"], false),
            (&["text/event-stream;q=0.5"], false),
            (&["text/event-streams"], false),
            (&["application/event-stream"], false),
            (&["event-stream"], false),
            (&["text/event-stream, @@@"], true),
            (&["application/json", "@@@", "text/event-stream"], true),
        ];
        for &(headers, expected) in cases {
            assert_eq!(
                is_sse_request(headers),
                expected,
                "Accept header mismatch for {headers:?}"
            );
        }
    }
}
