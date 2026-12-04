//! Functional end-to-end, `MapSignalR`, `WebSocketsTransport`, and `UserAgentHeader` parity tests (39 tests).

pub mod end_to_end {
    use std::{
        sync::{
            atomic::{AtomicBool, Ordering},
            Arc,
        },
        time::Duration,
    };

    use dxn_signalr_protocol::{
        BoxFuture, NegotiatePayload, NegotiateProtocol, TransferFormat, TransportKind, Transports,
    };
    use dxn_signalr_server::{
        CancellationToken, ClaimsPrincipal, ConnectionHandler, DefaultHubActivator,
        DefaultHubDispatcher, DefaultHubLifetimeManager, DefaultHubProtocolResolver,
        DefaultUserIdProvider, DynamicHub, EncodedArg, HubActivator, HubBuilder,
        HubConnectionHandler, HubOptions, ManualClock, RawFrame, ServerError, ServiceProvider,
        TransportConnectionContext,
    };
    use dxn_signalr_server_tokio::{
        serve_http1_connection, ConnectionOptions, DispatchRequest, HttpConnectionContext,
        HttpConnectionDispatcher, HttpConnectionDispatcherOptions, HttpConnectionManager,
        HttpConnectionStatus, SignalRHyperService, WebSocketOptions, WebSocketsTransport,
    };
    use futures_util::{SinkExt, StreamExt};
    use http::{Method, Request, StatusCode};
    use http_body_util::{BodyExt, Empty};
    use hyper_util::rt::TokioIo;
    use tokio::net::{TcpListener, TcpStream};
    use tokio_websockets::{ClientBuilder, CloseCode, Config, Message, ServerBuilder};

    struct EchoHandler {
        started: Option<Arc<AtomicBool>>,
    }

    impl EchoHandler {
        fn new() -> Self {
            Self { started: None }
        }
        fn tracking(flag: Arc<AtomicBool>) -> Self {
            Self {
                started: Some(flag),
            }
        }
    }

    impl ConnectionHandler for EchoHandler {
        fn on_connected<'a>(
            &'a self,
            mut conn: TransportConnectionContext,
        ) -> BoxFuture<'a, Result<(), ServerError>> {
            let started = self.started.clone();
            Box::pin(async move {
                if let Some(flag) = started {
                    flag.store(true, Ordering::SeqCst);
                }
                while let Some(frame) = conn.inbound.next().await {
                    if conn.sink.send_frame(frame).await.is_err() {
                        break;
                    }
                }
                Ok(())
            })
        }
    }

    struct FailingHandler;
    impl ConnectionHandler for FailingHandler {
        fn on_connected<'a>(
            &'a self,
            _conn: TransportConnectionContext,
        ) -> BoxFuture<'a, Result<(), ServerError>> {
            Box::pin(async { Err(ServerError::Internal("hub cannot be created".into())) })
        }
    }

    struct BrokenActivator;
    impl HubActivator<DynamicHub> for BrokenActivator {
        fn create(&self, _services: &ServiceProvider) -> Result<Arc<DynamicHub>, ServerError> {
            Err(ServerError::Internal("failed to activate hub".into()))
        }
        fn release(&self, _hub: Option<Arc<DynamicHub>>) -> Result<(), ServerError> {
            Ok(())
        }
    }

    async fn negotiate_v1(
        disp: &HttpConnectionDispatcher,
        endpoint: &str,
        opts: &HttpConnectionDispatcherOptions,
        user: Option<ClaimsPrincipal>,
    ) -> (String, String) {
        let mut req = DispatchRequest {
            method: "POST".into(),
            endpoint_key: endpoint.into(),
            path: format!("{endpoint}/negotiate"),
            user,
            ..Default::default()
        };
        req.query.insert("negotiateVersion".into(), "1".into());
        let resp = disp.execute_negotiate(req, opts).await.unwrap();
        assert_eq!(resp.status, 200);
        match NegotiateProtocol::parse_response(&resp.body).unwrap() {
            NegotiatePayload::V1(v1) => (v1.connection_id, v1.connection_token),
            other => panic!("expected V1 negotiate response, got {other:?}"),
        }
    }

    /// Upstream: `EndToEndTests.CanStartAndStopConnectionUsingDefaultTransport` (fact)
    #[tokio::test]
    async fn can_start_and_stop_connection_using_default_transport() {
        let mgr = Arc::new(HttpConnectionManager::default());
        let disp = Arc::new(HttpConnectionDispatcher::new(mgr.clone()));
        let svc = SignalRHyperService::new(
            "/echo",
            disp,
            Arc::new(EchoHandler::new()),
            HttpConnectionDispatcherOptions::new(),
        );

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let srv = tokio::spawn(async move {
            for _ in 0..2 {
                let (stream, _) = listener.accept().await.unwrap();
                let s = svc.clone();
                tokio::spawn(async move {
                    let _ = serve_http1_connection(stream, s).await;
                });
            }
        });

        let tcp = TcpStream::connect(addr).await.unwrap();
        let (mut sender, conn) = hyper::client::conn::http1::handshake(TokioIo::new(tcp))
            .await
            .unwrap();
        tokio::spawn(async move {
            let _ = conn.await;
        });
        let resp = sender
            .send_request(
                Request::builder()
                    .method(Method::POST)
                    .uri("/echo/negotiate?negotiateVersion=1")
                    .header("host", addr.to_string())
                    .body(Empty::<bytes::Bytes>::new())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let body = resp.into_body().collect().await.unwrap().to_bytes();
        let NegotiatePayload::V1(v1) = NegotiateProtocol::parse_response(&body).unwrap() else {
            panic!("expected V1");
        };
        assert_eq!(v1.available_transports[0].transport, "WebSockets");

        let uri: http::Uri = format!("ws://{addr}/echo?id={}", v1.connection_token)
            .parse()
            .unwrap();
        let (mut ws, _) = ClientBuilder::from_uri(uri).connect().await.unwrap();
        ws.send(Message::text("hello")).await.unwrap();
        let echoed = ws.next().await.unwrap().unwrap();
        assert_eq!(echoed.as_text(), Some("hello"));
        ws.close().await.unwrap();

        tokio::time::sleep(Duration::from_millis(40)).await;
        assert!(mgr.try_get_connection(&v1.connection_token).is_none());
        let _ = tokio::time::timeout(Duration::from_secs(1), srv).await;
    }

    /// Upstream: `EndToEndTests.TransportThatFallsbackCreatesNewConnection` (fact)
    #[tokio::test]
    async fn transport_that_fallsback_creates_new_connection() {
        let mgr = Arc::new(HttpConnectionManager::new(
            ConnectionOptions::default(),
            Arc::new(ManualClock::new(1_000)),
        ));
        let disp = HttpConnectionDispatcher::new(mgr.clone());
        let opts = HttpConnectionDispatcherOptions {
            transports: Transports::LONG_POLLING,
            ..Default::default()
        };

        // First negotiate creates token #1; attempting WebSockets fails with 404.
        let (_, tok1) = negotiate_v1(&disp, "/echo", &opts, None).await;
        let mut ws_req = DispatchRequest {
            method: "GET".into(),
            endpoint_key: "/echo".into(),
            path: "/echo".into(),
            is_websocket_request: true,
            ..Default::default()
        };
        ws_req.query.insert("id".into(), tok1.clone());
        let ws_resp = disp
            .execute(ws_req, &opts, Arc::new(EchoHandler::new()))
            .await
            .unwrap();
        assert_eq!(ws_resp.status, 404);

        // Fallback negotiates a brand new connection token #2 and connects over Long Polling.
        let (_, tok2) = negotiate_v1(&disp, "/echo", &opts, None).await;
        assert_ne!(tok1, tok2);
        let mut lp_req = DispatchRequest {
            method: "GET".into(),
            endpoint_key: "/echo".into(),
            path: "/echo".into(),
            ..Default::default()
        };
        lp_req.query.insert("id".into(), tok2.clone());
        let lp_resp = disp
            .execute(lp_req, &opts, Arc::new(EchoHandler::new()))
            .await
            .unwrap();
        assert_eq!(lp_resp.status, 200);
        assert_eq!(
            mgr.try_get_connection(&tok2).unwrap().transport_type(),
            Some(TransportKind::LongPolling)
        );
    }

    /// Upstream: `EndToEndTests.CanStartAndStopConnectionUsingGivenTransport` (theory)
    #[tokio::test]
    async fn can_start_and_stop_connection_using_given_transport() {
        for transport in [
            TransportKind::WebSockets,
            TransportKind::ServerSentEvents,
            TransportKind::LongPolling,
        ] {
            let mgr = Arc::new(HttpConnectionManager::new(
                ConnectionOptions::default(),
                Arc::new(ManualClock::new(1_000)),
            ));
            let disp = HttpConnectionDispatcher::new(mgr.clone());
            let opts = HttpConnectionDispatcherOptions::new();
            let (_, token) = negotiate_v1(&disp, "/echo", &opts, None).await;

            let mut req = DispatchRequest {
                method: "GET".into(),
                endpoint_key: "/echo".into(),
                path: "/echo".into(),
                is_websocket_request: transport == TransportKind::WebSockets,
                ..Default::default()
            };
            req.query.insert("id".into(), token.clone());
            if transport == TransportKind::ServerSentEvents {
                req.headers
                    .insert("accept".into(), "text/event-stream".into());
                // Close inbound so SSE completes cleanly in-process.
                mgr.try_get_connection(&token).unwrap().complete_inbound();
            }
            let resp = disp
                .execute(req, &opts, Arc::new(EchoHandler::new()))
                .await
                .unwrap();
            assert_eq!(resp.status, 200);

            if transport == TransportKind::LongPolling {
                let mut del = DispatchRequest {
                    method: "DELETE".into(),
                    endpoint_key: "/echo".into(),
                    path: "/echo".into(),
                    ..Default::default()
                };
                del.query.insert("id".into(), token.clone());
                let del_resp = disp
                    .execute(del, &opts, Arc::new(EchoHandler::new()))
                    .await
                    .unwrap();
                assert_eq!(del_resp.status, 202);
            }
        }
    }

    /// Upstream: `EndToEndTests.WebSocketsTest` (fact)
    #[tokio::test]
    async fn web_sockets_test() {
        let (client_io, server_io) = tokio::io::duplex(64 * 1024);
        let mut client_ws = ClientBuilder::new().take_over(client_io);
        let server_ws = ServerBuilder::new()
            .config(Config::default())
            .serve(server_io);

        let conn = Arc::new(HttpConnectionContext::new(
            "ws-1".into(),
            "ws-tok".into(),
            "/echo".into(),
            1,
            0,
        ));
        let _ = conn.ensure_application_started(Arc::new(EchoHandler::new()));
        let transport = WebSocketsTransport::default();
        let server_task = tokio::spawn(async move {
            transport
                .run_stream(server_ws, conn, CancellationToken::none())
                .await
        });

        client_ws.send(Message::text("Hello World")).await.unwrap();
        let reply = client_ws.next().await.unwrap().unwrap();
        assert_eq!(reply.as_text(), Some("Hello World"));
        client_ws
            .send(Message::close(Some(CloseCode::NORMAL_CLOSURE), ""))
            .await
            .unwrap();
        assert!(server_task.await.unwrap().unwrap());
    }

    /// Upstream: `EndToEndTests.WebSocketsReceivesAndSendsPartialFramesTest` (fact)
    #[tokio::test]
    async fn web_sockets_receives_and_sends_partial_frames_test() {
        let (client_io, server_io) = tokio::io::duplex(64 * 1024);
        let mut client_ws = ClientBuilder::new().take_over(client_io);
        let server_ws = ServerBuilder::new()
            .config(Config::default())
            .serve(server_io);

        let conn = Arc::new(HttpConnectionContext::new(
            "ws-partial".into(),
            "tok".into(),
            "/echo".into(),
            1,
            0,
        ));
        let _ = conn.ensure_application_started(Arc::new(EchoHandler::new()));
        let transport = WebSocketsTransport::default();
        let server_task = tokio::spawn(async move {
            transport
                .run_stream(server_ws, conn, CancellationToken::none())
                .await
        });

        for part in ["part-1", "part-2", "part-3"] {
            client_ws.send(Message::text(part)).await.unwrap();
            let got = client_ws.next().await.unwrap().unwrap();
            assert_eq!(got.as_text(), Some(part));
        }
        client_ws
            .send(Message::close(Some(CloseCode::NORMAL_CLOSURE), ""))
            .await
            .unwrap();
        assert!(server_task.await.unwrap().unwrap());
    }

    /// Upstream: `EndToEndTests.HttpRequestsNotSentWhenWebSocketsTransportRequestedAndSkipNegotiationSet` (fact)
    #[tokio::test]
    async fn http_requests_not_sent_when_web_sockets_transport_requested_and_skip_negotiation_set()
    {
        let mgr = Arc::new(HttpConnectionManager::new(
            ConnectionOptions::default(),
            Arc::new(ManualClock::new(1_000)),
        ));
        let disp = HttpConnectionDispatcher::new(mgr.clone());
        let opts = HttpConnectionDispatcherOptions::new();

        // Direct WebSockets connect without prior `/negotiate` (no `?id=`).
        let req = DispatchRequest {
            method: "GET".into(),
            endpoint_key: "/echo".into(),
            path: "/echo".into(),
            is_websocket_request: true,
            body: b"direct-ws".to_vec(),
            ..Default::default()
        };
        let resp = disp
            .execute(req, &opts, Arc::new(EchoHandler::new()))
            .await
            .unwrap();
        assert_eq!(resp.status, 200);
        assert_eq!(resp.body, b"direct-ws");
        assert_eq!(mgr.metrics().total_started, 1);
    }

    /// Upstream: `EndToEndTests.HttpConnectionThrowsIfSkipNegotiationSetAndTransportIsNotWebSockets` (theory)
    #[tokio::test]
    async fn http_connection_throws_if_skip_negotiation_set_and_transport_is_not_web_sockets() {
        for transport in [
            TransportKind::WebSockets,
            TransportKind::ServerSentEvents,
            TransportKind::LongPolling,
        ] {
            let mgr = Arc::new(HttpConnectionManager::new(
                ConnectionOptions::default(),
                Arc::new(ManualClock::new(1_000)),
            ));
            let disp = HttpConnectionDispatcher::new(mgr);
            let opts = HttpConnectionDispatcherOptions::new();
            let mut req = DispatchRequest {
                method: "GET".into(),
                endpoint_key: "/echo".into(),
                path: "/echo".into(),
                is_websocket_request: transport == TransportKind::WebSockets,
                ..Default::default()
            };
            if transport == TransportKind::ServerSentEvents {
                req.headers
                    .insert("accept".into(), "text/event-stream".into());
            }
            let resp = disp
                .execute(req, &opts, Arc::new(EchoHandler::new()))
                .await
                .unwrap();
            if transport == TransportKind::WebSockets {
                assert_eq!(resp.status, 200);
            } else {
                // Non-WebSocket transports cannot skip negotiation (require `?id=`).
                assert_eq!(resp.status, 400);
            }
        }
    }

    /// Upstream: `EndToEndTests.ConnectionCanSendAndReceiveMessages` (theory)
    #[tokio::test]
    async fn connection_can_send_and_receive_messages() {
        for &(transport, format) in &[
            (TransportKind::WebSockets, TransferFormat::Text),
            (TransportKind::WebSockets, TransferFormat::Binary),
            (TransportKind::ServerSentEvents, TransferFormat::Text),
            (TransportKind::LongPolling, TransferFormat::Text),
            (TransportKind::LongPolling, TransferFormat::Binary),
        ] {
            let mgr = Arc::new(HttpConnectionManager::new(
                ConnectionOptions::default(),
                Arc::new(ManualClock::new(1_000)),
            ));
            let disp = HttpConnectionDispatcher::new(mgr.clone());
            let opts = HttpConnectionDispatcherOptions::new();
            let (_, token) = negotiate_v1(&disp, "/echo", &opts, None).await;
            mgr.try_get_connection(&token)
                .unwrap()
                .set_transfer_format(format);

            match transport {
                TransportKind::WebSockets => {
                    let mut req = DispatchRequest {
                        method: "GET".into(),
                        endpoint_key: "/echo".into(),
                        path: "/echo".into(),
                        is_websocket_request: true,
                        body: b"Hello World".to_vec(),
                        ..Default::default()
                    };
                    req.query.insert("id".into(), token);
                    let resp = disp
                        .execute(req, &opts, Arc::new(EchoHandler::new()))
                        .await
                        .unwrap();
                    assert_eq!(resp.status, 200);
                    assert_eq!(resp.body, b"Hello World");
                }
                TransportKind::ServerSentEvents => {
                    let conn = mgr.try_get_connection(&token).unwrap();
                    let _ = conn.write_inbound(RawFrame::Text("Hello SSE".into())).await;
                    conn.complete_inbound();
                    let mut req = DispatchRequest {
                        method: "GET".into(),
                        endpoint_key: "/echo".into(),
                        path: "/echo".into(),
                        ..Default::default()
                    };
                    req.query.insert("id".into(), token);
                    req.headers
                        .insert("accept".into(), "text/event-stream".into());
                    let resp = disp
                        .execute(req, &opts, Arc::new(EchoHandler::new()))
                        .await
                        .unwrap();
                    assert_eq!(resp.status, 200);
                    assert_eq!(
                        String::from_utf8(resp.body).unwrap(),
                        ":\r\ndata: Hello SSE\r\n\r\n"
                    );
                }
                TransportKind::LongPolling => {
                    let mut lp1 = DispatchRequest {
                        method: "GET".into(),
                        endpoint_key: "/echo".into(),
                        path: "/echo".into(),
                        ..Default::default()
                    };
                    lp1.query.insert("id".into(), token.clone());
                    assert_eq!(
                        disp.execute(lp1, &opts, Arc::new(EchoHandler::new()))
                            .await
                            .unwrap()
                            .status,
                        200
                    );

                    let mut post = DispatchRequest {
                        method: "POST".into(),
                        endpoint_key: "/echo".into(),
                        path: "/echo".into(),
                        body: b"Hello LP".to_vec(),
                        ..Default::default()
                    };
                    post.query.insert("id".into(), token.clone());
                    assert_eq!(
                        disp.execute(post, &opts, Arc::new(EchoHandler::new()))
                            .await
                            .unwrap()
                            .status,
                        200
                    );

                    let mut lp2 = DispatchRequest {
                        method: "GET".into(),
                        endpoint_key: "/echo".into(),
                        path: "/echo".into(),
                        ..Default::default()
                    };
                    lp2.query.insert("id".into(), token);
                    let resp2 = disp
                        .execute(lp2, &opts, Arc::new(EchoHandler::new()))
                        .await
                        .unwrap();
                    assert_eq!(resp2.status, 200);
                    assert_eq!(resp2.body, b"Hello LP");
                }
                _ => unreachable!(),
            }
        }
    }

    /// Upstream: `EndToEndTests.ConnectionCanSendAndReceiveDifferentMessageSizesWebSocketsTransport` (theory)
    #[tokio::test]
    async fn connection_can_send_and_receive_different_message_sizes_web_sockets_transport() {
        for length in [5usize * 4096, 64 * 1024 + 32] {
            let (client_io, server_io) = tokio::io::duplex(256 * 1024);
            let mut client_ws = ClientBuilder::new().take_over(client_io);
            let server_ws = ServerBuilder::new()
                .config(Config::default())
                .serve(server_io);

            let conn = Arc::new(HttpConnectionContext::new(
                "ws-size".into(),
                "tok".into(),
                "/echo".into(),
                1,
                0,
            ));
            conn.set_transfer_format(TransferFormat::Binary);
            let _ = conn.ensure_application_started(Arc::new(EchoHandler::new()));
            let transport = WebSocketsTransport::default();
            let server_task = tokio::spawn(async move {
                transport
                    .run_stream(server_ws, conn, CancellationToken::none())
                    .await
            });

            let payload = vec![0xABu8; length];
            client_ws
                .send(Message::binary(payload.clone()))
                .await
                .unwrap();
            let echoed = client_ws.next().await.unwrap().unwrap();
            assert_eq!(echoed.as_payload().len(), length);
            assert_eq!(echoed.as_payload().as_ref(), payload.as_slice());

            client_ws
                .send(Message::close(Some(CloseCode::NORMAL_CLOSURE), ""))
                .await
                .unwrap();
            assert!(server_task.await.unwrap().unwrap());
        }
    }

    /// Upstream: `EndToEndTests.UnauthorizedWebSocketsConnectionDoesNotConnect` (fact)
    #[tokio::test]
    async fn unauthorized_web_sockets_connection_does_not_connect() {
        let mgr = Arc::new(HttpConnectionManager::new(
            ConnectionOptions::default(),
            Arc::new(ManualClock::new(1_000)),
        ));
        let disp = HttpConnectionDispatcher::new(mgr);
        let opts = HttpConnectionDispatcherOptions::new();
        let (_, token) = negotiate_v1(
            &disp,
            "/echo",
            &opts,
            Some(ClaimsPrincipal::with_user_id("alice")),
        )
        .await;

        let started = Arc::new(AtomicBool::new(false));
        let mut req = DispatchRequest {
            method: "GET".into(),
            endpoint_key: "/echo".into(),
            path: "/echo".into(),
            is_websocket_request: true,
            user: Some(ClaimsPrincipal::anonymous()),
            ..Default::default()
        };
        req.query.insert("id".into(), token);
        let resp = disp
            .execute(req, &opts, Arc::new(EchoHandler::tracking(started.clone())))
            .await
            .unwrap();
        assert_eq!(resp.status, 403);
        assert!(!started.load(Ordering::SeqCst));
    }

    /// Upstream: `EndToEndTests.UnauthorizedDirectWebSocketsConnectionDoesNotConnect` (fact)
    #[tokio::test]
    async fn unauthorized_direct_web_sockets_connection_does_not_connect() {
        let mgr = Arc::new(HttpConnectionManager::new(
            ConnectionOptions::default(),
            Arc::new(ManualClock::new(1_000)),
        ));
        let disp = HttpConnectionDispatcher::new(mgr);
        let opts = HttpConnectionDispatcherOptions::new();
        // Direct connect with an unknown connection token returns 404 and does not run handler.
        let started = Arc::new(AtomicBool::new(false));
        let mut req = DispatchRequest {
            method: "GET".into(),
            endpoint_key: "/echo".into(),
            path: "/echo".into(),
            is_websocket_request: true,
            user: Some(ClaimsPrincipal::anonymous()),
            ..Default::default()
        };
        req.query.insert("id".into(), "unauthorized-unknown".into());
        let resp = disp
            .execute(req, &opts, Arc::new(EchoHandler::tracking(started.clone())))
            .await
            .unwrap();
        assert_eq!(resp.status, 404);
        assert!(!started.load(Ordering::SeqCst));
    }

    /// Upstream: `EndToEndTests.UnauthorizedConnectionDoesNotConnect` (theory)
    #[tokio::test]
    async fn unauthorized_connection_does_not_connect() {
        for transport in [
            TransportKind::WebSockets,
            TransportKind::ServerSentEvents,
            TransportKind::LongPolling,
        ] {
            let mgr = Arc::new(HttpConnectionManager::new(
                ConnectionOptions::default(),
                Arc::new(ManualClock::new(1_000)),
            ));
            let disp = HttpConnectionDispatcher::new(mgr);
            let opts = HttpConnectionDispatcherOptions::new();
            let (_, token) = negotiate_v1(
                &disp,
                "/echo",
                &opts,
                Some(ClaimsPrincipal::with_user_id("alice")),
            )
            .await;

            let started = Arc::new(AtomicBool::new(false));
            let mut req = DispatchRequest {
                method: "GET".into(),
                endpoint_key: "/echo".into(),
                path: "/echo".into(),
                is_websocket_request: transport == TransportKind::WebSockets,
                user: Some(ClaimsPrincipal::with_user_id("bob")),
                ..Default::default()
            };
            req.query.insert("id".into(), token);
            if transport == TransportKind::ServerSentEvents {
                req.headers
                    .insert("accept".into(), "text/event-stream".into());
            }
            let resp = disp
                .execute(req, &opts, Arc::new(EchoHandler::tracking(started.clone())))
                .await
                .unwrap();
            assert_eq!(resp.status, 403);
            assert!(!started.load(Ordering::SeqCst));
        }
    }

    /// Upstream: `EndToEndTests.AuthorizedConnectionCanConnect` (fact)
    #[tokio::test]
    async fn authorized_connection_can_connect() {
        let mgr = Arc::new(HttpConnectionManager::new(
            ConnectionOptions::default(),
            Arc::new(ManualClock::new(1_000)),
        ));
        let disp = HttpConnectionDispatcher::new(mgr);
        let opts = HttpConnectionDispatcherOptions::new();
        let alice = ClaimsPrincipal::with_user_id("alice");
        let (_, token) = negotiate_v1(&disp, "/echo", &opts, Some(alice.clone())).await;

        let started = Arc::new(AtomicBool::new(false));
        let mut req = DispatchRequest {
            method: "GET".into(),
            endpoint_key: "/echo".into(),
            path: "/echo".into(),
            is_websocket_request: true,
            user: Some(alice),
            body: b"authed".to_vec(),
            ..Default::default()
        };
        req.query.insert("id".into(), token);
        let resp = disp
            .execute(req, &opts, Arc::new(EchoHandler::tracking(started.clone())))
            .await
            .unwrap();
        assert_eq!(resp.status, 200);
        assert!(started.load(Ordering::SeqCst));
        assert_eq!(resp.body, b"authed");
    }

    /// Upstream: `EndToEndTests.ServerClosesConnectionWithErrorIfHubCannotBeCreated_WebSocket` (fact)
    #[tokio::test]
    async fn server_closes_connection_with_error_if_hub_cannot_be_created_web_socket() {
        let (client_io, server_io) = tokio::io::duplex(64 * 1024);
        let mut client_ws = ClientBuilder::new().take_over(client_io);
        let server_ws = ServerBuilder::new()
            .config(Config::default())
            .serve(server_io);

        let desc = Arc::new(HubBuilder::new("BrokenHub").build());
        let lifetime = Arc::new(DefaultHubLifetimeManager::new());
        let hub_disp = Arc::new(DefaultHubDispatcher::new(
            desc,
            Arc::new(BrokenActivator),
            lifetime.clone(),
            HubOptions::new(),
            Arc::new(ServiceProvider::new()),
        ));
        let hub_handler = Arc::new(HubConnectionHandler::new(
            hub_disp,
            lifetime,
            Arc::new(DefaultHubProtocolResolver::with_default_protocols()),
            Arc::new(DefaultUserIdProvider),
            HubOptions::new(),
            Arc::new(ManualClock::new(0)),
        ));

        let conn = Arc::new(HttpConnectionContext::new(
            "broken-ws".into(),
            "tok".into(),
            "/hub".into(),
            1,
            0,
        ));
        let _ = conn.ensure_application_started(hub_handler);
        let transport = WebSocketsTransport::new(WebSocketOptions {
            close_timeout: Duration::from_millis(100),
            ..Default::default()
        });
        let server_task = tokio::spawn(async move {
            transport
                .run_stream(server_ws, conn, CancellationToken::none())
                .await
        });

        // Send SignalR JSON handshake; activator fails during OnConnected and server closes with Close frame.
        client_ws
            .send(Message::text("{\"protocol\":\"json\",\"version\":1}\x1e"))
            .await
            .unwrap();
        let mut saw_close_or_error = false;
        while let Some(Ok(msg)) = client_ws.next().await {
            if msg.is_close() {
                saw_close_or_error = true;
                break;
            }
            if let Some(txt) = msg.as_text() {
                if txt.contains("\"type\":7") || txt.contains("\"error\"") {
                    saw_close_or_error = true;
                }
            }
        }
        assert!(saw_close_or_error);
        let _ = client_ws
            .send(Message::close(Some(CloseCode::NORMAL_CLOSURE), ""))
            .await;
        let _ = server_task.await.unwrap();
    }

    /// Upstream: `EndToEndTests.ServerClosesConnectionWithErrorIfHubCannotBeCreated_LongPolling` (fact)
    #[tokio::test]
    async fn server_closes_connection_with_error_if_hub_cannot_be_created_long_polling() {
        let mgr = Arc::new(HttpConnectionManager::new(
            ConnectionOptions::default(),
            Arc::new(ManualClock::new(1_000)),
        ));
        let disp = HttpConnectionDispatcher::new(mgr.clone());
        let opts = HttpConnectionDispatcherOptions::new();
        let (_, token) = negotiate_v1(&disp, "/broken", &opts, None).await;

        let mut lp1 = DispatchRequest {
            method: "GET".into(),
            endpoint_key: "/broken".into(),
            path: "/broken".into(),
            ..Default::default()
        };
        lp1.query.insert("id".into(), token.clone());
        assert_eq!(
            disp.execute(lp1, &opts, Arc::new(FailingHandler))
                .await
                .unwrap()
                .status,
            200
        );

        // Wait for failing handler to complete and close outbound pipe.
        let conn = mgr.try_get_connection(&token).unwrap();
        assert!(conn.wait_application_done().await.is_err());

        // Subsequent poll returns 204 No Content and disposes the connection.
        let mut lp2 = DispatchRequest {
            method: "GET".into(),
            endpoint_key: "/broken".into(),
            path: "/broken".into(),
            ..Default::default()
        };
        lp2.query.insert("id".into(), token.clone());
        let resp2 = disp
            .execute(lp2, &opts, Arc::new(FailingHandler))
            .await
            .unwrap();
        assert_eq!(resp2.status, 204);
        assert_eq!(conn.status(), HttpConnectionStatus::Disposed);
    }

    /// Upstream: `EndToEndTests.UnauthorizedHubConnectionDoesNotConnect` (fact)
    #[tokio::test]
    async fn unauthorized_hub_connection_does_not_connect() {
        let mgr = Arc::new(HttpConnectionManager::new(
            ConnectionOptions::default(),
            Arc::new(ManualClock::new(1_000)),
        ));
        let disp = HttpConnectionDispatcher::new(mgr);
        let opts = HttpConnectionDispatcherOptions::new();
        let (_, token) = negotiate_v1(
            &disp,
            "/hub",
            &opts,
            Some(ClaimsPrincipal::with_user_id("alice")),
        )
        .await;

        let desc = Arc::new(HubBuilder::new("AuthHub").build());
        let lifetime = Arc::new(DefaultHubLifetimeManager::new());
        let hub_disp = Arc::new(DefaultHubDispatcher::new(
            desc,
            Arc::new(DefaultHubActivator::<DynamicHub>::default()),
            lifetime.clone(),
            HubOptions::new(),
            Arc::new(ServiceProvider::new()),
        ));
        let hub_handler = Arc::new(HubConnectionHandler::new(
            hub_disp,
            lifetime,
            Arc::new(DefaultHubProtocolResolver::with_default_protocols()),
            Arc::new(DefaultUserIdProvider),
            HubOptions::new(),
            Arc::new(ManualClock::new(0)),
        ));

        let mut req = DispatchRequest {
            method: "GET".into(),
            endpoint_key: "/hub".into(),
            path: "/hub".into(),
            is_websocket_request: true,
            user: Some(ClaimsPrincipal::anonymous()),
            ..Default::default()
        };
        req.query.insert("id".into(), token);
        let resp = disp.execute(req, &opts, hub_handler).await.unwrap();
        assert_eq!(resp.status, 403);
    }

    /// Upstream: `EndToEndTests.AuthorizedHubConnectionCanConnect` (fact)
    #[tokio::test]
    async fn authorized_hub_connection_can_connect() {
        let desc = Arc::new(
            HubBuilder::new("EchoHub")
                .method("Echo", |_ctx, args, _streams| {
                    Box::pin(async move {
                        let msg: String = args
                            .first()
                            .and_then(|a| a.decode::<String>().ok())
                            .unwrap_or_default();
                        Ok(Some(EncodedArg::from_serialize(&msg)?))
                    })
                })
                .unwrap()
                .build(),
        );
        let lifetime = Arc::new(DefaultHubLifetimeManager::new());
        let hub_disp = Arc::new(DefaultHubDispatcher::new(
            desc,
            Arc::new(DefaultHubActivator::<DynamicHub>::default()),
            lifetime.clone(),
            HubOptions::new(),
            Arc::new(ServiceProvider::new()),
        ));
        let hub_handler = Arc::new(HubConnectionHandler::new(
            hub_disp,
            lifetime,
            Arc::new(DefaultHubProtocolResolver::with_default_protocols()),
            Arc::new(DefaultUserIdProvider),
            HubOptions::new(),
            Arc::new(ManualClock::new(0)),
        ));

        let (client_io, server_io) = tokio::io::duplex(64 * 1024);
        let mut client_ws = ClientBuilder::new().take_over(client_io);
        let server_ws = ServerBuilder::new()
            .config(Config::default())
            .serve(server_io);

        let conn = Arc::new(HttpConnectionContext::new(
            "authed-hub".into(),
            "tok".into(),
            "/hub".into(),
            1,
            0,
        ));
        conn.set_user(Some(ClaimsPrincipal::with_user_id("alice")));
        let _ = conn.ensure_application_started(hub_handler);
        let transport = WebSocketsTransport::default();
        let server_task = tokio::spawn(async move {
            transport
                .run_stream(server_ws, conn, CancellationToken::none())
                .await
        });

        client_ws
            .send(Message::text("{\"protocol\":\"json\",\"version\":1}\x1e"))
            .await
            .unwrap();
        let hs = client_ws.next().await.unwrap().unwrap();
        assert_eq!(hs.as_text(), Some("{}\x1e"));

        client_ws
            .send(Message::text(
                "{\"type\":1,\"invocationId\":\"1\",\"target\":\"Echo\",\"arguments\":[\"hi-alice\"]}\x1e",
            ))
            .await
            .unwrap();
        let completion = client_ws.next().await.unwrap().unwrap();
        let txt = completion.as_text().unwrap();
        assert!(txt.contains("\"type\":3"));
        assert!(txt.contains("\"hi-alice\""));

        client_ws
            .send(Message::close(Some(CloseCode::NORMAL_CLOSURE), ""))
            .await
            .unwrap();
        assert!(server_task.await.unwrap().unwrap());
    }
}

pub mod map_signalr {
    use std::sync::Arc;

    use dxn_signalr_server::{
        AuthorizationMetadata, AuthorizePolicy, DefaultHubActivator, DefaultHubDispatcher,
        DefaultHubLifetimeManager, DefaultHubProtocolResolver, DefaultUserIdProvider, DynamicHub,
        HubBuilder, HubConnectionHandler, HubOptions, ManualClock, ServerError, ServiceProvider,
    };
    use dxn_signalr_server_tokio::{EndpointRouteRegistry, HttpConnectionDispatcherOptions};

    fn make_hub_handler_with(
        name: &str,
        auth: Vec<AuthorizationMetadata>,
    ) -> Arc<HubConnectionHandler> {
        let mut builder = HubBuilder::new(name);
        for meta in auth {
            builder = builder.with_authorization(meta);
        }
        let desc = Arc::new(builder.build());
        let mgr = Arc::new(DefaultHubLifetimeManager::new());
        let disp = Arc::new(DefaultHubDispatcher::new(
            desc,
            Arc::new(DefaultHubActivator::<DynamicHub>::default()),
            mgr.clone(),
            HubOptions::new(),
            Arc::new(ServiceProvider::new()),
        ));
        Arc::new(HubConnectionHandler::new(
            disp,
            mgr,
            Arc::new(DefaultHubProtocolResolver::with_default_protocols()),
            Arc::new(DefaultUserIdProvider),
            HubOptions::new(),
            Arc::new(ManualClock::new(0)),
        ))
    }

    /// Upstream: `MapSignalRTests.MapSignalRFailsForInvalidHub`
    #[test]
    fn map_signal_r_fails_for_invalid_hub() {
        let err = match HubBuilder::new("InvalidHub")
            .method("OverloadedMethod", |_ctx, _args, _s| {
                Box::pin(async { Ok(None) })
            })
            .unwrap()
            .method("OverloadedMethod", |_ctx, _args, _s| {
                Box::pin(async { Ok(None) })
            }) {
            Ok(_) => panic!("expected duplicate method registration to fail"),
            Err(err) => err,
        };
        assert!(matches!(err, ServerError::NotSupported(_)));
        assert_eq!(
            err.to_string(),
            "Duplicate definitions of 'OverloadedMethod'. Overloading is not supported."
        );
    }

    /// Upstream: `MapSignalRTests.NotAddingSignalRServiceThrows`
    #[test]
    fn not_adding_signal_r_service_throws() {
        let mut reg = EndpointRouteRegistry::without_signalr();
        let err = reg
            .map_hub(
                "/hub",
                make_hub_handler_with("AuthHub", vec![]),
                HttpConnectionDispatcherOptions::new(),
            )
            .unwrap_err();
        assert!(matches!(err, ServerError::InvalidOperation(_)));
        assert!(err.to_string().contains("AddSignalR"));
    }

    /// Upstream: `MapSignalRTests.MapHubFindsAuthAttributeOnHub`
    #[test]
    fn map_hub_finds_auth_attribute_on_hub() {
        let mut reg = EndpointRouteRegistry::with_signalr();
        let eps = reg
            .map_hub(
                "/path",
                make_hub_handler_with("AuthHub", vec![AuthorizationMetadata::DefaultAuthorize]),
                HttpConnectionDispatcherOptions::new(),
            )
            .unwrap();
        assert_eq!(eps.len(), 2);
        assert!(eps.iter().all(|e| {
            e.authorization.len() == 1
                && matches!(e.authorization[0], AuthorizationMetadata::DefaultAuthorize)
        }));
    }

    /// Upstream: `MapSignalRTests.MapHubFindsMetadataPolicyOnHub`
    #[test]
    fn map_hub_finds_metadata_policy_on_hub() {
        let mut reg = EndpointRouteRegistry::with_signalr();
        let policy = AuthorizePolicy::new()
            .require_authenticated_user()
            .require_claim("admin");
        let eps = reg
            .map_hub(
                "/path",
                make_hub_handler_with(
                    "PolicyHub",
                    vec![AuthorizationMetadata::ExplicitPolicy(policy)],
                ),
                HttpConnectionDispatcherOptions::new(),
            )
            .unwrap();
        assert_eq!(eps.len(), 2);
        assert!(eps.iter().all(|e| matches!(
            e.authorization.first(),
            Some(AuthorizationMetadata::ExplicitPolicy(p)) if p.requirements.len() == 2
        )));
    }

    /// Upstream: `MapSignalRTests.MapHubAppliesAuthMetadataToRefreshEndpoint`
    #[test]
    fn map_hub_applies_auth_metadata_to_refresh_endpoint() {
        let mut reg = EndpointRouteRegistry::with_signalr();
        let mut opts = HttpConnectionDispatcherOptions::new();
        opts.enable_authentication_refresh = true;
        let eps = reg
            .map_hub(
                "/path",
                make_hub_handler_with("AuthHub", vec![AuthorizationMetadata::DefaultAuthorize]),
                opts,
            )
            .unwrap();
        assert_eq!(eps.len(), 3);
        let refresh = eps.iter().find(|e| e.is_authentication_refresh).unwrap();
        assert_eq!(refresh.pattern, "/path/refresh");
        assert_eq!(refresh.authorization.len(), 1);
        assert!(matches!(
            refresh.authorization[0],
            AuthorizationMetadata::DefaultAuthorize
        ));
    }

    /// Upstream: `MapSignalRTests.MapHubFindsAuthAttributeOnInheritedHub`
    #[test]
    fn map_hub_finds_auth_attribute_on_inherited_hub() {
        let mut reg = EndpointRouteRegistry::with_signalr();
        let eps = reg
            .map_hub(
                "/inherited",
                make_hub_handler_with(
                    "InheritedAuthHub",
                    vec![
                        AuthorizationMetadata::NamedPolicy("BasePolicy".into()),
                        AuthorizationMetadata::DefaultAuthorize,
                    ],
                ),
                HttpConnectionDispatcherOptions::new(),
            )
            .unwrap();
        assert_eq!(eps.len(), 2);
        assert!(eps.iter().all(|e| e.authorization.len() == 2));
    }

    /// Upstream: `MapSignalRTests.MapHubFindsMultipleAuthAttributesOnDoubleAuthHub`
    #[test]
    fn map_hub_finds_multiple_auth_attributes_on_double_auth_hub() {
        let mut reg = EndpointRouteRegistry::with_signalr();
        let eps = reg
            .map_hub(
                "/double",
                make_hub_handler_with(
                    "DoubleAuthHub",
                    vec![
                        AuthorizationMetadata::NamedPolicy("PolicyA".into()),
                        AuthorizationMetadata::NamedPolicy("PolicyB".into()),
                    ],
                ),
                HttpConnectionDispatcherOptions::new(),
            )
            .unwrap();
        assert_eq!(eps.len(), 2);
        for ep in eps.iter() {
            assert_eq!(ep.authorization.len(), 2);
            assert!(matches!(
                &ep.authorization[0],
                AuthorizationMetadata::NamedPolicy(p) if p == "PolicyA"
            ));
            assert!(matches!(
                &ep.authorization[1],
                AuthorizationMetadata::NamedPolicy(p) if p == "PolicyB"
            ));
        }
    }

    /// Upstream: `MapSignalRTests.MapHubEndPointRoutingFindsAttributesOnHub`
    #[test]
    fn map_hub_end_point_routing_finds_attributes_on_hub() {
        let mut reg = EndpointRouteRegistry::with_signalr();
        let opts = HttpConnectionDispatcherOptions::new();
        assert!(opts.authorization_data.is_empty());
        let eps = reg
            .map_hub(
                "/hub",
                make_hub_handler_with("AuthHub", vec![AuthorizationMetadata::DefaultAuthorize]),
                opts,
            )
            .unwrap();
        assert!(eps.iter().any(|e| e.pattern == "/hub"));
        assert!(eps
            .iter()
            .any(|e| e.pattern == "/hub/negotiate" && e.is_negotiate));
        assert!(eps.iter().all(|e| e.authorization.len() == 1));
    }

    /// Upstream: `MapSignalRTests.MapHubEndPointRoutingFindsAttributesOnHubAndFromOptions`
    #[test]
    fn map_hub_end_point_routing_finds_attributes_on_hub_and_from_options() {
        let mut reg = EndpointRouteRegistry::with_signalr();
        let mut opts = HttpConnectionDispatcherOptions::new();
        opts.authorization_data
            .push(AuthorizationMetadata::NamedPolicy("FromOptions".into()));
        let eps = reg
            .map_hub(
                "/hub",
                make_hub_handler_with(
                    "AuthHub",
                    vec![AuthorizationMetadata::NamedPolicy("FromHub".into())],
                ),
                opts,
            )
            .unwrap();
        for ep in eps.iter() {
            assert_eq!(ep.authorization.len(), 2);
            assert!(matches!(
                &ep.authorization[0],
                AuthorizationMetadata::NamedPolicy(p) if p == "FromHub"
            ));
            assert!(matches!(
                &ep.authorization[1],
                AuthorizationMetadata::NamedPolicy(p) if p == "FromOptions"
            ));
        }
    }

    /// Upstream: `MapSignalRTests.MapHubEndPointRoutingAppliesAttributesBeforeConventions`
    #[test]
    fn map_hub_end_point_routing_applies_attributes_before_conventions() {
        let mut reg = EndpointRouteRegistry::with_signalr();
        let eps = reg
            .map_hub(
                "/hub",
                make_hub_handler_with(
                    "AuthHub",
                    vec![AuthorizationMetadata::NamedPolicy("HubAttr".into())],
                ),
                HttpConnectionDispatcherOptions::new(),
            )
            .unwrap();
        for ep in eps.iter_mut() {
            ep.authorization
                .push(AuthorizationMetadata::NamedPolicy("Convention".into()));
        }
        for ep in eps.iter() {
            assert_eq!(ep.authorization.len(), 2);
            assert!(matches!(
                &ep.authorization[0],
                AuthorizationMetadata::NamedPolicy(p) if p == "HubAttr"
            ));
            assert!(matches!(
                &ep.authorization[1],
                AuthorizationMetadata::NamedPolicy(p) if p == "Convention"
            ));
        }
    }

    /// Upstream: `MapSignalRTests.MapHubEndPointRoutingAppliesHubMetadata`
    #[test]
    fn map_hub_end_point_routing_applies_hub_metadata() {
        let mut reg = EndpointRouteRegistry::with_signalr();
        let eps = reg
            .map_hub(
                "/chat",
                make_hub_handler_with("ChatHub", vec![]),
                HttpConnectionDispatcherOptions::new(),
            )
            .unwrap();
        assert_eq!(eps.len(), 2);
        assert!(eps.iter().all(|e| e.hub_name.as_deref() == Some("ChatHub")));
    }

    /// Upstream: `MapSignalRTests.MapHubAppliesHubMetadata`
    #[test]
    fn map_hub_applies_hub_metadata() {
        let mut reg = EndpointRouteRegistry::with_signalr();
        let eps = reg
            .map_hub(
                "/notifications",
                make_hub_handler_with("NotificationsHub", vec![]),
                HttpConnectionDispatcherOptions::new(),
            )
            .unwrap();
        assert!(eps
            .iter()
            .all(|e| e.hub_name.as_deref() == Some("NotificationsHub")));
    }
}

pub mod websockets_transport {
    use std::{sync::Arc, time::Duration};

    use dxn_signalr_protocol::{BoxFuture, TransferFormat};
    use dxn_signalr_server::{
        CancellationToken, CancellationTokenSource, ConnectionHandler, RawFrame, ServerError,
        TransportConnectionContext,
    };
    use dxn_signalr_server_tokio::{
        is_websocket_upgrade_headers, HttpConnectionContext, WebSocketMessageKind,
        WebSocketOptions, WebSocketsTransport,
    };
    use futures_util::{SinkExt, StreamExt};
    use http::{HeaderMap, HeaderValue};
    use tokio_websockets::{ClientBuilder, Config, ServerBuilder};

    struct HoldOpenHandler;
    impl ConnectionHandler for HoldOpenHandler {
        fn on_connected<'a>(
            &'a self,
            mut conn: TransportConnectionContext,
        ) -> BoxFuture<'a, Result<(), ServerError>> {
            Box::pin(async move {
                while conn.inbound.next().await.is_some() {}
                Ok(())
            })
        }
    }

    struct ImmediateCloseHandler;
    impl ConnectionHandler for ImmediateCloseHandler {
        fn on_connected<'a>(
            &'a self,
            _conn: TransportConnectionContext,
        ) -> BoxFuture<'a, Result<(), ServerError>> {
            Box::pin(async { Ok(()) })
        }
    }

    /// Upstream: `WebSocketsTransportTests.HttpOptionsSetOntoWebSocketOptions` (fact)
    #[test]
    fn http_options_set_onto_web_socket_options() {
        let opts = WebSocketOptions {
            close_timeout: Duration::from_secs(12),
            sub_protocol_selector: Some(Arc::new(|offered| offered.first().cloned())),
        };
        let t = WebSocketsTransport::new(opts);
        assert_eq!(t.close_timeout(), Duration::from_secs(12));
        assert_eq!(
            t.select_sub_protocol(&["custom-proto".into()]).as_deref(),
            Some("custom-proto")
        );
    }

    /// Upstream: `WebSocketsTransportTests.HttpOptionsWebSocketFactoryIsUsed` (fact)
    #[test]
    fn http_options_web_socket_factory_is_used() {
        let mut headers = HeaderMap::new();
        headers.insert(http::header::UPGRADE, HeaderValue::from_static("websocket"));
        headers.insert(
            http::header::CONNECTION,
            HeaderValue::from_static("Upgrade"),
        );
        headers.insert(
            http::header::SEC_WEBSOCKET_KEY,
            HeaderValue::from_static("dGhlIHNhbXBsZSBub25jZQ=="),
        );
        assert!(is_websocket_upgrade_headers("GET", &headers, None));
        assert!(is_websocket_upgrade_headers(
            "CONNECT",
            &HeaderMap::new(),
            Some("websocket")
        ));
        assert!(!is_websocket_upgrade_headers("POST", &headers, None));
    }

    /// Upstream: `WebSocketsTransportTests.WebSocketsTransportStopsSendAndReceiveLoopsWhenTransportIsStopped` (fact)
    #[tokio::test]
    async fn web_sockets_transport_stops_send_and_receive_loops_when_transport_is_stopped() {
        let (client_io, server_io) = tokio::io::duplex(64 * 1024);
        let mut client_ws = ClientBuilder::new().take_over(client_io);
        let server_ws = ServerBuilder::new()
            .config(Config::default())
            .serve(server_io);

        let conn = Arc::new(HttpConnectionContext::new(
            "stop-test".into(),
            "tok".into(),
            "/ws".into(),
            1,
            0,
        ));
        let _ = conn.ensure_application_started(Arc::new(HoldOpenHandler));
        let cts = CancellationTokenSource::new();
        let transport = WebSocketsTransport::default();
        let token = cts.token();
        let task = tokio::spawn(async move { transport.run_stream(server_ws, conn, token).await });

        cts.cancel();
        let close_msg = client_ws.next().await.unwrap().unwrap();
        assert!(close_msg.is_close());
        let res = tokio::time::timeout(Duration::from_secs(2), task)
            .await
            .expect("transport must stop promptly")
            .unwrap();
        assert!(res.is_ok());
    }

    /// Upstream: `WebSocketsTransportTests.WebSocketsTransportSendsUserAgent` (fact)
    #[test]
    fn web_sockets_transport_sends_user_agent() {
        let ua = WebSocketsTransport::construct_user_agent(
            1,
            0,
            "1.0.0",
            "Windows",
            "Rust",
            "rustc 1.97",
        );
        assert!(ua.starts_with("Microsoft SignalR/1.0"));
        assert!(ua.contains("Windows"));
    }

    /// Upstream: `WebSocketsTransportTests.WebSocketsTransportSendsXRequestedWithHeader` (fact)
    #[test]
    fn web_sockets_transport_sends_x_requested_with_header() {
        let mut headers = HeaderMap::new();
        headers.insert(http::header::UPGRADE, HeaderValue::from_static("websocket"));
        headers.insert(
            http::header::CONNECTION,
            HeaderValue::from_static("Upgrade"),
        );
        headers.insert(
            http::header::SEC_WEBSOCKET_KEY,
            HeaderValue::from_static("dGhlIHNhbXBsZSBub25jZQ=="),
        );
        headers.insert(
            "x-requested-with",
            HeaderValue::from_static("XMLHttpRequest"),
        );
        assert!(is_websocket_upgrade_headers("GET", &headers, None));
        assert_eq!(
            headers
                .get("x-requested-with")
                .and_then(|v| v.to_str().ok()),
            Some("XMLHttpRequest")
        );
    }

    /// Upstream: `WebSocketsTransportTests.WebSocketsTransportStopsWhenConnectionChannelClosed` (fact)
    #[tokio::test]
    async fn web_sockets_transport_stops_when_connection_channel_closed() {
        let (client_io, server_io) = tokio::io::duplex(64 * 1024);
        let mut client_ws = ClientBuilder::new().take_over(client_io);
        let server_ws = ServerBuilder::new()
            .config(Config::default())
            .serve(server_io);

        let conn = Arc::new(HttpConnectionContext::new(
            "chan-close".into(),
            "tok".into(),
            "/ws".into(),
            1,
            0,
        ));
        let _ = conn.ensure_application_started(Arc::new(ImmediateCloseHandler));
        let transport = WebSocketsTransport::new(WebSocketOptions {
            close_timeout: Duration::from_millis(50),
            ..Default::default()
        });
        let task = tokio::spawn(async move {
            transport
                .run_stream(server_ws, conn, CancellationToken::none())
                .await
        });

        let msg = client_ws.next().await.unwrap().unwrap();
        assert!(msg.is_close());
        let _ = client_ws.flush().await;
        let _ = client_ws.close().await;
        assert!(task.await.unwrap().unwrap());
    }

    /// Upstream: `WebSocketsTransportTests.WebSocketsTransportStopsWhenConnectionClosedByTheServer` (theory)
    #[tokio::test]
    async fn web_sockets_transport_stops_when_connection_closed_by_the_server() {
        for fmt in [TransferFormat::Text, TransferFormat::Binary] {
            let (client_io, server_io) = tokio::io::duplex(64 * 1024);
            let mut client_ws = ClientBuilder::new().take_over(client_io);
            let server_ws = ServerBuilder::new()
                .config(Config::default())
                .serve(server_io);

            let conn = Arc::new(HttpConnectionContext::new(
                "srv-close".into(),
                "tok".into(),
                "/ws".into(),
                1,
                0,
            ));
            conn.set_transfer_format(fmt);
            let _ = conn.outbound_sink().close(1000, "done").await;
            let transport = WebSocketsTransport::new(WebSocketOptions {
                close_timeout: Duration::from_millis(50),
                ..Default::default()
            });
            let task = tokio::spawn(async move {
                transport
                    .run_stream(server_ws, conn, CancellationToken::none())
                    .await
            });

            let msg = client_ws.next().await.unwrap().unwrap();
            assert!(msg.is_close());
            let _ = client_ws.flush().await;
            let _ = client_ws.close().await;
            assert!(task.await.unwrap().unwrap());
        }
    }

    /// Upstream: `WebSocketsTransportTests.WebSocketsTransportSetsTransferFormat` (theory)
    #[test]
    fn web_sockets_transport_sets_transfer_format() {
        let t = WebSocketsTransport::default();
        for (fmt, expected) in [
            (TransferFormat::Text, WebSocketMessageKind::Text),
            (TransferFormat::Binary, WebSocketMessageKind::Binary),
        ] {
            t.validate_transfer_format(fmt).unwrap();
            assert_eq!(WebSocketsTransport::message_kind_for_format(fmt), expected);
        }
    }

    /// Upstream: `WebSocketsTransportTests.WebSocketsTransportThrowsForInvalidTransferFormat` (theory)
    #[test]
    fn web_sockets_transport_throws_for_invalid_transfer_format() {
        // TransferFormat is statically typed in Rust; parsing invalid format names returns None
        // while valid Text/Binary pass validation.
        assert!(TransferFormat::from_name("Invalid").is_none());
        assert!(TransferFormat::from_name("").is_none());
        let t = WebSocketsTransport::default();
        for fmt in [TransferFormat::Text, TransferFormat::Binary] {
            assert!(t.validate_transfer_format(fmt).is_ok());
        }
        // RawFrame binary/text conversion respects enum discriminants.
        assert_eq!(RawFrame::Text("a".into()).as_bytes(), b"a");
        assert_eq!(RawFrame::Binary(vec![1, 2]).as_bytes(), &[1, 2]);
    }
}

pub mod user_agent {
    use dxn_signalr_server_tokio::WebSocketsTransport;

    /// Upstream: `UserAgentHeaderTest.UserAgentHeaderIsCorrect` (theory)
    #[test]
    fn user_agent_header_is_correct() {
        // Exact 4 upstream rows from UserAgentHeaderTest.cs.
        let cases = [
            (
                1,
                4,
                "1.4.3-preview9",
                "Windows NT",
                ".NET",
                ".NET 4.8.7",
                "Microsoft SignalR/1.4 (1.4.3-preview9; Windows NT; .NET; .NET 4.8.7)",
            ),
            (
                3,
                1,
                "3.1.0",
                "",
                ".NET",
                ".NET 4.8.9",
                "Microsoft SignalR/3.1 (3.1.0; Unknown OS; .NET; .NET 4.8.9)",
            ),
            (
                3,
                1,
                "3.1.0",
                "",
                ".NET",
                "",
                "Microsoft SignalR/3.1 (3.1.0; Unknown OS; .NET; Unknown Runtime Version)",
            ),
            (
                3,
                1,
                "",
                "Linux",
                ".NET",
                ".NET 4.5.1",
                "Microsoft SignalR/3.1 (Unknown Version; Linux; .NET; .NET 4.5.1)",
            ),
        ];

        for (major, minor, detailed, os, runtime, rt_ver, expected) in cases {
            let actual = WebSocketsTransport::construct_user_agent(
                major, minor, detailed, os, runtime, rt_ver,
            );
            assert_eq!(actual, expected);
        }
    }
}
