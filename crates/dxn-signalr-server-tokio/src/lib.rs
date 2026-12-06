//! Native Tokio/Hyper/Axum HTTP Connections and SignalR transports host.
//!
//! `dxn-signalr-server-tokio` implements the full ASP.NET Core `Microsoft.AspNetCore.Http.Connections`
//! and `Microsoft.AspNetCore.SignalR` HTTP host stack on top of [`dxn_signalr_server`]:
//!
//! - [`HttpConnectionDispatcher`] and [`HttpConnectionDispatcherOptions`] (with exact upstream
//!   defaults).
//! - [`HttpConnectionManager`] and [`HttpConnectionContext`] (connection reservation, heartbeat
//!   scanning, disconnect timeouts, auth expiration, and graceful shutdown).
//! - [`NegotiateHandler`] (`POST /negotiate` v0/v1, `useStatefulReconnect`, `tokenLifetimeSeconds`)
//!   and [`RefreshHandler`] (`POST /refresh`).
//! - Full transports: [`WebSocketsTransport`], [`ServerSentEventsTransport`], and
//!   [`LongPollingTransport`].
//! - Axum router integration via [`SignalRRouterExt`] (`map_hub`, `map_connection_handler`) and
//!   [`EndpointRouteRegistry`].

#![warn(missing_docs)]

pub mod auth;
pub mod axum;
pub mod dispatcher;
pub mod manager;
pub mod negotiate;
pub mod options;
pub mod refresh;
pub mod transports;

pub use dxn_signalr_protocol as protocol;
pub use dxn_signalr_server as server;

pub use auth::{
    claims_principal_content_equals, compute_user_identity_key, principals_match_default,
    UserIdentityKey, UserIdentitySnapshot,
};
#[cfg(feature = "axum")]
pub use axum::SignalRRouterExt;
pub use axum::{
    serve_http1_connection, serve_http2_connection, EndpointRouteRegistry, MappedEndpoint,
    RequestPrincipalExtension, SignalRHyperService,
};
pub use dispatcher::{
    DispatchRequest, DispatchResponse, HttpActivityFeature, HttpConnectionDispatcher,
    PreparedConnection,
};
pub use manager::{
    ActivePollGuard, ConnectionMetricsSnapshot, HttpConnectionContext, HttpConnectionManager,
    HttpConnectionStatus, SetTransportState, UserUpdateResult,
};
pub use negotiate::NegotiateHandler;
pub use options::{
    ConnectionOptions, HttpConnectionDispatcherOptions, LongPollingOptions, SubProtocolSelector,
    WebSocketOptions, DEFAULT_APPLICATION_MAX_BUFFER_SIZE, DEFAULT_DISCONNECT_TIMEOUT,
    DEFAULT_LONG_POLLING_POLL_TIMEOUT, DEFAULT_TRANSPORT_MAX_BUFFER_SIZE,
    DEFAULT_TRANSPORT_SEND_TIMEOUT, DEFAULT_WEBSOCKET_CLOSE_TIMEOUT,
};
pub use refresh::{RefreshHandler, RefreshHttpResponse, HEADER_CONNECTION_TOKEN};
pub use transports::{
    compute_websocket_accept_key, format_sse_message, format_sse_segments, is_sse_request,
    is_websocket_upgrade_headers, DefaultTransportFactory, LongPollingResponse,
    LongPollingTransport, ServerSentEventsTransport, WebSocketMessageKind, WebSocketsTransport,
};

#[cfg(test)]
mod runtime_integration_tests {
    use std::{collections::BTreeMap, sync::Arc, time::Duration};

    use dxn_signalr_protocol::{
        BoxFuture, NegotiatePayload, NegotiateProtocol, TransferFormat, TransportKind, Transports,
    };
    use dxn_signalr_server::{
        Claim, ClaimsIdentity, ClaimsPrincipal, ConnectionHandler, IdentityKind, ManualClock,
        RawFrame, ServerError, TransportConnectionContext, CLAIM_NAME, CLAIM_NAME_IDENTIFIER,
        CLAIM_UPN,
    };
    use futures_util::{SinkExt, StreamExt};
    use http::{Method, Request, StatusCode};
    use http_body_util::{BodyExt, Empty, Full};
    use hyper_util::rt::{TokioExecutor, TokioIo};
    use tokio::net::{TcpListener, TcpStream};
    use tokio_websockets::{ClientBuilder, Message};

    use super::*;

    struct EchoConnectionHandler;

    impl ConnectionHandler for EchoConnectionHandler {
        fn on_connected<'a>(
            &'a self,
            mut conn: TransportConnectionContext,
        ) -> BoxFuture<'a, Result<(), ServerError>> {
            Box::pin(async move {
                while let Some(frame) = conn.inbound.next().await {
                    let reply = match frame {
                        RawFrame::Text(s) => RawFrame::Text(format!("echo:{s}")),
                        RawFrame::Binary(b) => {
                            let mut out = b"bin:".to_vec();
                            out.extend_from_slice(&b);
                            RawFrame::Binary(out)
                        }
                    };
                    if conn.sink.send_frame(reply).await.is_err() {
                        break;
                    }
                }
                Ok(())
            })
        }
    }

    #[test]
    fn user_identity_snapshot_matches_upstream_precedence_and_edge_cases() {
        // 1. Preferred claim (`sub` > `NameIdentifier` > `Upn`) + issuer check.
        let p_sub_a =
            ClaimsPrincipal::authenticated("Bearer", vec![Claim::with_issuer("sub", "u1", "issA")]);
        let p_sub_a_same = ClaimsPrincipal::authenticated(
            "Cookie",
            vec![
                Claim::with_issuer("sub", "u1", "issA"),
                Claim::new("role", "admin"),
            ],
        );
        let p_sub_diff_iss =
            ClaimsPrincipal::authenticated("Bearer", vec![Claim::with_issuer("sub", "u1", "issB")]);
        assert!(principals_match_default(Some(&p_sub_a), Some(&p_sub_a_same)).unwrap());
        assert!(!principals_match_default(Some(&p_sub_a), Some(&p_sub_diff_iss)).unwrap());

        // 2. Fallback all-claims ignores claim ordering and unauthenticated identities.
        let mut f1 = ClaimsPrincipal::authenticated(
            "Bearer",
            vec![Claim::new("b", "2"), Claim::new("a", "1")],
        );
        f1.identities.push(ClaimsIdentity {
            name: None,
            authentication_type: None,
            is_authenticated: false,
            kind: IdentityKind::Standard,
            claims: vec![Claim::new("sub", "ignored-unauth")],
        });
        let f2 = ClaimsPrincipal::authenticated(
            "Bearer",
            vec![Claim::new("a", "1"), Claim::new("b", "2")],
        );
        let f3 = ClaimsPrincipal::authenticated(
            "Bearer",
            vec![Claim::new("a", "1"), Claim::new("b", "999")],
        );
        assert!(principals_match_default(Some(&f1), Some(&f2)).unwrap());
        assert!(!principals_match_default(Some(&f1), Some(&f3)).unwrap());

        // 3. Claimless named identity: case-insensitive for normal names, case-sensitive for HTTP(S) URIs.
        let named_upper = ClaimsPrincipal {
            identities: vec![ClaimsIdentity::named(
                "Alice",
                "Custom",
                IdentityKind::Generic,
            )],
            ..Default::default()
        };
        let named_lower = ClaimsPrincipal {
            identities: vec![ClaimsIdentity::named(
                "alice",
                "Custom",
                IdentityKind::Generic,
            )],
            ..Default::default()
        };
        assert!(principals_match_default(Some(&named_upper), Some(&named_lower)).unwrap());

        let uri_upper = ClaimsPrincipal {
            identities: vec![ClaimsIdentity::named(
                "https://example.com/Alice",
                "Custom",
                IdentityKind::Generic,
            )],
            ..Default::default()
        };
        let uri_lower = ClaimsPrincipal {
            identities: vec![ClaimsIdentity::named(
                "https://example.com/alice",
                "Custom",
                IdentityKind::Generic,
            )],
            ..Default::default()
        };
        assert!(!principals_match_default(Some(&uri_upper), Some(&uri_lower)).unwrap());

        // 4. Claim-based Name vs claimless named fallback with same name must NOT match.
        let claim_name =
            ClaimsPrincipal::authenticated("Bearer", vec![Claim::new(CLAIM_NAME, "alice")]);
        assert!(!principals_match_default(Some(&claim_name), Some(&named_lower)).unwrap());

        // 5. Anonymous vs anonymous matches; authenticated replacing anonymous rejects.
        let anon1 = ClaimsPrincipal::anonymous();
        let anon2 = ClaimsPrincipal::anonymous();
        assert!(principals_match_default(Some(&anon1), Some(&anon2)).unwrap());
        assert!(!principals_match_default(Some(&anon1), Some(&p_sub_a)).unwrap());

        // 6. UPN & NameIdentifier compute_user_identity_key stability.
        let upn = ClaimsPrincipal::authenticated("Bearer", vec![Claim::new(CLAIM_UPN, "a@b.c")]);
        let nameid = ClaimsPrincipal::authenticated(
            "Bearer",
            vec![Claim::new(CLAIM_NAME_IDENTIFIER, "id-1")],
        );
        assert!(compute_user_identity_key(&upn).is_some());
        assert!(compute_user_identity_key(&nameid).is_some());
        assert_ne!(
            compute_user_identity_key(&upn),
            compute_user_identity_key(&nameid)
        );
    }

    #[tokio::test]
    async fn live_http1_websockets_negotiated_and_skip_negotiation_and_subprotocol() {
        let manager = Arc::new(HttpConnectionManager::default());
        let dispatcher = Arc::new(HttpConnectionDispatcher::new(manager.clone()));
        let mut opts = HttpConnectionDispatcherOptions::new();
        opts.web_sockets.sub_protocol_selector = Some(Arc::new(|offered| {
            offered
                .iter()
                .find(|p| p.as_str() == "signalr-test")
                .cloned()
        }));

        let svc = SignalRHyperService::new(
            "/echo",
            dispatcher.clone(),
            Arc::new(EchoConnectionHandler),
            opts,
        );

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let server_task = tokio::spawn(async move {
            for _ in 0..3 {
                let (stream, _) = listener.accept().await.unwrap();
                let s = svc.clone();
                tokio::spawn(async move {
                    let _ = serve_http1_connection(stream, s).await;
                });
            }
        });

        // 1. Negotiate via HTTP/1.1 POST /echo/negotiate?negotiateVersion=1
        let tcp = TcpStream::connect(addr).await.unwrap();
        let (mut sender, conn) = hyper::client::conn::http1::handshake(TokioIo::new(tcp))
            .await
            .unwrap();
        tokio::spawn(async move {
            let _ = conn.await;
        });

        let req = Request::builder()
            .method(Method::POST)
            .uri("/echo/negotiate?negotiateVersion=1")
            .header("host", addr.to_string())
            .body(Empty::<bytes::Bytes>::new())
            .unwrap();
        let resp = sender.send_request(req).await.unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let body = resp.into_body().collect().await.unwrap().to_bytes();
        let NegotiatePayload::V1(v1) = NegotiateProtocol::parse_response(&body).unwrap() else {
            panic!("expected V1 negotiate response");
        };
        assert_ne!(v1.connection_id, v1.connection_token);

        // 2. Connect negotiated WebSocket with offered sub-protocol
        let uri: http::Uri = format!("ws://{addr}/echo?id={}", v1.connection_token)
            .parse()
            .unwrap();
        let (mut ws, upgrade_resp) = ClientBuilder::from_uri(uri)
            .add_header(
                http::header::SEC_WEBSOCKET_PROTOCOL,
                http::HeaderValue::from_static("other, signalr-test"),
            )
            .unwrap()
            .connect()
            .await
            .unwrap();
        assert_eq!(
            upgrade_resp
                .headers()
                .get(http::header::SEC_WEBSOCKET_PROTOCOL)
                .and_then(|v| v.to_str().ok()),
            Some("signalr-test")
        );

        ws.send(Message::text("hello")).await.unwrap();
        let reply = ws.next().await.unwrap().unwrap();
        assert_eq!(reply.as_text(), Some("echo:hello"));
        ws.close().await.unwrap();

        // 3. Direct skipNegotiation WebSocket connect (no `?id=`)
        let direct_uri: http::Uri = format!("ws://{addr}/echo").parse().unwrap();
        let (mut ws2, _) = ClientBuilder::from_uri(direct_uri).connect().await.unwrap();
        ws2.send(Message::text("direct")).await.unwrap();
        let reply2 = ws2.next().await.unwrap().unwrap();
        assert_eq!(reply2.as_text(), Some("echo:direct"));
        ws2.close().await.unwrap();

        let _ = tokio::time::timeout(Duration::from_secs(2), server_task).await;
    }

    #[tokio::test]
    async fn live_http2_extended_connect_rfc8441_websockets() {
        let manager = Arc::new(HttpConnectionManager::default());
        let dispatcher = Arc::new(HttpConnectionDispatcher::new(manager));
        let svc = SignalRHyperService::new(
            "/echo",
            dispatcher,
            Arc::new(EchoConnectionHandler),
            HttpConnectionDispatcherOptions::new(),
        );

        let (client_io, server_io) = tokio::io::duplex(64 * 1024);
        let server_task = tokio::spawn(async move {
            let _ = serve_http2_connection(server_io, svc).await;
        });

        let (mut sender, conn) = hyper::client::conn::http2::Builder::new(TokioExecutor::new())
            .handshake(TokioIo::new(client_io))
            .await
            .unwrap();
        tokio::spawn(async move {
            let _ = conn.await;
        });

        sender.ready().await.unwrap();
        let mut req = Request::builder()
            .method(Method::CONNECT)
            .uri("http://localhost/echo")
            .header(http::header::SEC_WEBSOCKET_VERSION, "13")
            .body(Full::new(bytes::Bytes::new()))
            .unwrap();
        req.extensions_mut()
            .insert(hyper::ext::Protocol::from_static("websocket"));

        let resp = sender.send_request(req).await.unwrap();
        assert_eq!(resp.status(), StatusCode::OK);

        let upgraded = hyper::upgrade::on(resp).await.unwrap();
        let mut ws = ClientBuilder::new().take_over(TokioIo::new(upgraded));

        ws.send(Message::text("h2-rfc8441")).await.unwrap();
        let reply = ws.next().await.unwrap().unwrap();
        assert_eq!(reply.as_text(), Some("echo:h2-rfc8441"));
        let _ = ws.close().await;

        drop(sender);
        let _ = tokio::time::timeout(Duration::from_secs(2), server_task).await;
    }

    #[cfg(feature = "axum")]
    #[tokio::test]
    async fn live_axum_router_sse_long_polling_and_refresh() {
        let clock = Arc::new(ManualClock::new(100_000));
        let manager = Arc::new(HttpConnectionManager::new(
            ConnectionOptions::default(),
            clock.clone(),
        ));
        let dispatcher = Arc::new(HttpConnectionDispatcher::new(manager.clone()));
        let mut opts = HttpConnectionDispatcherOptions::new();
        opts.enable_authentication_refresh = true;
        opts.long_polling.poll_timeout = Duration::from_millis(250);

        let app = ::axum::Router::new().map_connection_handler(
            "/hub",
            dispatcher,
            Arc::new(EchoConnectionHandler),
            opts,
        );

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let _ = ::axum::serve(listener, app).await;
        });

        // Helper for HTTP/1.1 requests
        let send_http = |method: Method,
                         uri: String,
                         headers: Vec<(&'static str, String)>,
                         body: Vec<u8>| async move {
            let tcp = TcpStream::connect(addr).await.unwrap();
            let (mut sender, conn) = hyper::client::conn::http1::handshake(TokioIo::new(tcp))
                .await
                .unwrap();
            tokio::spawn(async move {
                let _ = conn.await;
            });
            let mut builder = Request::builder()
                .method(method)
                .uri(uri)
                .header("host", addr.to_string());
            for (k, v) in headers {
                builder = builder.header(k, v);
            }
            let req = builder.body(Full::new(bytes::Bytes::from(body))).unwrap();
            let resp = sender.send_request(req).await.unwrap();
            let status = resp.status();
            let resp_headers = resp.headers().clone();
            let resp_body = resp.into_body().collect().await.unwrap().to_bytes();
            (status, resp_headers, resp_body)
        };

        // 1. Negotiate v1
        let (st, _, neg_body) = send_http(
            Method::POST,
            "/hub/negotiate?negotiateVersion=1".into(),
            vec![],
            vec![],
        )
        .await;
        assert_eq!(st, StatusCode::OK);
        let NegotiatePayload::V1(v1) = NegotiateProtocol::parse_response(&neg_body).unwrap() else {
            panic!("expected V1");
        };

        // 2. Non-POST negotiate -> 405
        let (st_405, _, _) = send_http(Method::GET, "/hub/negotiate".into(), vec![], vec![]).await;
        assert_eq!(st_405, StatusCode::METHOD_NOT_ALLOWED);

        // 3. First Long Polling GET -> 200 empty + no-cache headers
        let (lp1_st, lp1_hdrs, lp1_body) = send_http(
            Method::GET,
            format!("/hub?id={}", v1.connection_token),
            vec![],
            vec![],
        )
        .await;
        assert_eq!(lp1_st, StatusCode::OK);
        assert!(lp1_body.is_empty());
        assert_eq!(
            lp1_hdrs.get("cache-control").and_then(|v| v.to_str().ok()),
            Some("no-cache, no-store")
        );

        // 4. POST send -> 200 OK, then second Long Polling GET receives echoed payload!
        let (post_st, _, _) = send_http(
            Method::POST,
            format!("/hub?id={}", v1.connection_token),
            vec![],
            b"ping-lp".to_vec(),
        )
        .await;
        assert_eq!(post_st, StatusCode::OK);

        let (lp2_st, _, lp2_body) = send_http(
            Method::GET,
            format!("/hub?id={}", v1.connection_token),
            vec![],
            vec![],
        )
        .await;
        assert_eq!(lp2_st, StatusCode::OK);
        assert_eq!(&lp2_body[..], b"echo:ping-lp");

        // 5. Refresh endpoint: query-only token rejected with 400; header token succeeds with 200!
        let (ref_bad, _, _) = send_http(
            Method::POST,
            format!("/hub/refresh?id={}", v1.connection_token),
            vec![],
            vec![],
        )
        .await;
        assert_eq!(ref_bad, StatusCode::BAD_REQUEST);

        let (ref_ok, _, _) = send_http(
            Method::POST,
            "/hub/refresh".into(),
            vec![(HEADER_CONNECTION_TOKEN, v1.connection_token.clone())],
            vec![],
        )
        .await;
        assert_eq!(ref_ok, StatusCode::OK);

        // 6. DELETE terminates Long Polling with 202 Accepted
        let (del_st, _, _) = send_http(
            Method::DELETE,
            format!("/hub?id={}", v1.connection_token),
            vec![],
            vec![],
        )
        .await;
        assert_eq!(del_st, StatusCode::ACCEPTED);

        // 7. Live SSE streaming over Axum
        let (_, _, neg2_body) = send_http(
            Method::POST,
            "/hub/negotiate?negotiateVersion=1".into(),
            vec![],
            vec![],
        )
        .await;
        let NegotiatePayload::V1(v1_sse) = NegotiateProtocol::parse_response(&neg2_body).unwrap()
        else {
            panic!("expected V1");
        };

        let sse_tcp = TcpStream::connect(addr).await.unwrap();
        let (mut sse_sender, sse_conn) =
            hyper::client::conn::http1::handshake(TokioIo::new(sse_tcp))
                .await
                .unwrap();
        tokio::spawn(async move {
            let _ = sse_conn.await;
        });
        let sse_req = Request::builder()
            .method(Method::GET)
            .uri(format!("/hub?id={}", v1_sse.connection_token))
            .header("host", addr.to_string())
            .header("accept", "text/event-stream")
            .body(Empty::<bytes::Bytes>::new())
            .unwrap();
        let mut sse_resp = sse_sender.send_request(sse_req).await.unwrap();
        assert_eq!(sse_resp.status(), StatusCode::OK);
        assert_eq!(
            sse_resp
                .headers()
                .get("content-type")
                .and_then(|v| v.to_str().ok()),
            Some("text/event-stream")
        );

        // First chunk is initial `:\r\n`
        let first_chunk = sse_resp
            .body_mut()
            .frame()
            .await
            .unwrap()
            .unwrap()
            .into_data()
            .unwrap();
        assert_eq!(&first_chunk[..], b":\r\n");

        // Send a message via POST and read SSE formatted event!
        let (sse_post_st, _, _) = send_http(
            Method::POST,
            format!("/hub?id={}", v1_sse.connection_token),
            vec![],
            b"sse-msg".to_vec(),
        )
        .await;
        assert_eq!(sse_post_st, StatusCode::OK);

        let second_chunk = sse_resp
            .body_mut()
            .frame()
            .await
            .unwrap()
            .unwrap()
            .into_data()
            .unwrap();
        assert_eq!(&second_chunk[..], b"data: echo:sse-msg\r\n\r\n");

        server.abort();
    }

    #[tokio::test]
    async fn dispatcher_status_codes_and_stateful_reconnect_and_auth_expiration() {
        let clock = Arc::new(ManualClock::new(10_000));
        let manager = Arc::new(HttpConnectionManager::new(
            ConnectionOptions::default(),
            clock.clone(),
        ));
        let disp = HttpConnectionDispatcher::new(manager.clone());

        // Negotiate with UseStatefulReconnect + transport filtering + auth expiration
        let mut opts = HttpConnectionDispatcherOptions::new();
        opts.allow_stateful_reconnects = true;
        opts.enable_authentication_refresh = true;
        opts.transports = Transports::WEB_SOCKETS | Transports::LONG_POLLING;

        let mut neg_req = DispatchRequest {
            method: "POST".into(),
            endpoint_key: "/hub".into(),
            path: "/hub/negotiate".into(),
            user: Some(ClaimsPrincipal::with_user_id("alice").with_expiration(70_000)),
            has_authenticate_result: true,
            ..Default::default()
        };
        neg_req.query.insert("negotiateVersion".into(), "1".into());
        neg_req
            .query
            .insert("UseStatefulReconnect".into(), "true".into());

        let neg_resp = disp.execute_negotiate(neg_req, &opts).await.unwrap();
        assert_eq!(neg_resp.status, 200);
        let NegotiatePayload::V1(v1) = NegotiateProtocol::parse_response(&neg_resp.body).unwrap()
        else {
            panic!("expected V1");
        };
        assert!(v1.use_stateful_reconnect);
        assert_eq!(v1.token_lifetime_seconds, Some(60));
        assert_eq!(v1.available_transports.len(), 2);

        // Wrong endpoint cannot reuse token -> 404
        let mut wrong_ep = DispatchRequest {
            method: "GET".into(),
            endpoint_key: "/other".into(),
            path: "/other".into(),
            user: Some(ClaimsPrincipal::with_user_id("alice")),
            ..Default::default()
        };
        wrong_ep
            .query
            .insert("id".into(), v1.connection_token.clone());
        let r404 = disp
            .execute(wrong_ep, &opts, Arc::new(EchoConnectionHandler))
            .await
            .unwrap();
        assert_eq!(r404.status, 404);

        // Disabled SSE transport -> 404
        let mut sse_req = DispatchRequest {
            method: "GET".into(),
            endpoint_key: "/hub".into(),
            path: "/hub".into(),
            user: Some(ClaimsPrincipal::with_user_id("alice")),
            ..Default::default()
        };
        sse_req
            .query
            .insert("id".into(), v1.connection_token.clone());
        sse_req
            .headers
            .insert("accept".into(), "text/event-stream".into());
        let r_sse = disp
            .execute(sse_req, &opts, Arc::new(EchoConnectionHandler))
            .await
            .unwrap();
        assert_eq!(r_sse.status, 404);

        // Different user on first GET -> 403
        let mut bob_req = DispatchRequest {
            method: "GET".into(),
            endpoint_key: "/hub".into(),
            path: "/hub".into(),
            user: Some(ClaimsPrincipal::with_user_id("bob")),
            ..Default::default()
        };
        bob_req
            .query
            .insert("id".into(), v1.connection_token.clone());
        let r403 = disp
            .execute(bob_req, &opts, Arc::new(EchoConnectionHandler))
            .await
            .unwrap();
        assert_eq!(r403.status, 403);

        // Auth expiration scan triggers connection_closed_requested
        let conn = manager.try_get_connection(&v1.connection_token).unwrap();
        assert!(!conn.connection_closed_requested().is_cancelled());
        clock.set_ms(80_000);
        // Mark active so disconnect timeout doesn't reap before expiration check
        conn.set_status(HttpConnectionStatus::Active);
        manager.scan().await.unwrap();
        assert!(conn.connection_closed_requested().is_cancelled());

        // Unsupported HTTP method -> 405
        let put_req = DispatchRequest {
            method: "PUT".into(),
            endpoint_key: "/hub".into(),
            path: "/hub".into(),
            query: BTreeMap::new(),
            ..Default::default()
        };
        let r405 = disp
            .execute(put_req, &opts, Arc::new(EchoConnectionHandler))
            .await
            .unwrap();
        assert_eq!(r405.status, 405);
    }

    #[tokio::test]
    async fn live_stateful_reconnect_swaps_physical_websocket_without_restarting_handler() {
        let manager = Arc::new(HttpConnectionManager::default());
        let dispatcher = Arc::new(HttpConnectionDispatcher::new(manager.clone()));
        let mut opts = HttpConnectionDispatcherOptions::new();
        opts.allow_stateful_reconnects = true;

        let svc = SignalRHyperService::new(
            "/echo",
            dispatcher.clone(),
            Arc::new(EchoConnectionHandler),
            opts,
        );

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server_task = tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    break;
                };
                let s = svc.clone();
                tokio::spawn(async move {
                    let _ = serve_http1_connection(stream, s).await;
                });
            }
        });

        // 1. Negotiate with UseStatefulReconnect=true
        let tcp = TcpStream::connect(addr).await.unwrap();
        let (mut sender, conn) = hyper::client::conn::http1::handshake(TokioIo::new(tcp))
            .await
            .unwrap();
        tokio::spawn(async move {
            let _ = conn.await;
        });
        let req = Request::builder()
            .method(Method::POST)
            .uri("/echo/negotiate?negotiateVersion=1&UseStatefulReconnect=true")
            .header("host", addr.to_string())
            .body(Empty::<bytes::Bytes>::new())
            .unwrap();
        let resp = sender.send_request(req).await.unwrap();
        let body = resp.into_body().collect().await.unwrap().to_bytes();
        let NegotiatePayload::V1(v1) = NegotiateProtocol::parse_response(&body).unwrap() else {
            panic!("expected V1");
        };
        assert!(v1.use_stateful_reconnect);

        // 2. Connect WS #1, exchange a message, then drop TCP abruptly (no Close frame!)
        let uri: http::Uri = format!("ws://{addr}/echo?id={}", v1.connection_token)
            .parse()
            .unwrap();
        let (mut ws1, _) = ClientBuilder::from_uri(uri.clone())
            .connect()
            .await
            .unwrap();
        ws1.send(Message::text("before-drop")).await.unwrap();
        let reply1 = ws1.next().await.unwrap().unwrap();
        assert_eq!(reply1.as_text(), Some("echo:before-drop"));
        drop(ws1);

        // Give the server a brief moment to detect TCP EOF and mark the connection Inactive.
        tokio::time::sleep(Duration::from_millis(50)).await;
        let managed = manager.try_get_connection(&v1.connection_token).unwrap();
        assert_eq!(managed.status(), HttpConnectionStatus::Inactive);

        // 3. Reconnect WS #2 with the SAME connection token -> swaps pipe onto the SAME handler!
        let (mut ws2, _) = ClientBuilder::from_uri(uri).connect().await.unwrap();
        ws2.send(Message::text("after-reconnect")).await.unwrap();
        let reply2 = ws2.next().await.unwrap().unwrap();
        assert_eq!(reply2.as_text(), Some("echo:after-reconnect"));
        ws2.close().await.unwrap();

        server_task.abort();
    }

    #[test]
    fn transport_kind_and_format_helpers_cover_all_variants() {
        assert_eq!(
            NegotiateHandler::supported_transfer_formats(TransportKind::ServerSentEvents),
            vec![TransferFormat::Text]
        );
        assert_eq!(
            NegotiateHandler::supported_transfer_formats(TransportKind::WebSockets),
            vec![TransferFormat::Text, TransferFormat::Binary]
        );
        assert_eq!(
            NegotiateHandler::supported_transfer_formats(TransportKind::LongPolling),
            vec![TransferFormat::Text, TransferFormat::Binary]
        );
        assert_eq!(
            compute_websocket_accept_key("dGhlIHNhbXBsZSBub25jZQ=="),
            "s3pPLMBiTxaQ9kYGzzhZRbK+xOo="
        );
    }
}
