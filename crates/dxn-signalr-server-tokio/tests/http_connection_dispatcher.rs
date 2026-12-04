//! All 116 upstream `HttpConnectionDispatcherTests` (`common/Http.Connections/test/HttpConnectionDispatcherTests.cs`).
//!
//! Exercises [`HttpConnectionDispatcher`], [`HttpConnectionManager`], identity binding,
//! negotiate/refresh/transport routing, Long Polling/SSE/WebSockets lifecycle, stateful
//! reconnect, backpressure, timeouts, activity/keep-alive/timeout features, and metrics.

pub mod dispatcher {
    use std::{
        sync::{
            atomic::{AtomicBool, AtomicUsize, Ordering},
            Arc, Mutex,
        },
        time::Duration,
    };

    use dxn_signalr_protocol::{
        BoxFuture, NegotiatePayload, NegotiateProtocol, TransferFormat, TransportKind, Transports,
    };
    use dxn_signalr_server::{
        CancellationToken, Claim, ClaimsIdentity, ClaimsPrincipal, Clock, ConnectionHandler,
        HttpContextFeature, IdentityKind, InherentKeepAliveFeature, ManualClock, RawFrame,
        ServerError, StatefulReconnectFeature, TransportConnectionContext, CLAIM_NAME,
        CLAIM_NAME_IDENTIFIER, CLAIM_UPN,
    };
    use dxn_signalr_server_tokio::{
        compute_user_identity_key, serve_http1_connection, ConnectionOptions, DispatchRequest,
        DispatchResponse, HttpActivityFeature, HttpConnectionDispatcher,
        HttpConnectionDispatcherOptions, HttpConnectionManager, HttpConnectionStatus,
        SignalRHyperService, WebSocketsTransport,
    };
    use futures_util::{SinkExt, StreamExt};
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        sync::Notify,
    };
    use tokio_websockets::{ClientBuilder, ServerBuilder};

    // -------------------------------------------------------------------------
    // Shared Test Handlers & Helpers
    // -------------------------------------------------------------------------

    struct ImmediateCompleteHandler;
    impl ConnectionHandler for ImmediateCompleteHandler {
        fn on_connected<'a>(
            &'a self,
            _conn: TransportConnectionContext,
        ) -> BoxFuture<'a, Result<(), ServerError>> {
            Box::pin(async { Ok(()) })
        }
    }

    struct FailingHandler {
        message: &'static str,
    }
    impl ConnectionHandler for FailingHandler {
        fn on_connected<'a>(
            &'a self,
            _conn: TransportConnectionContext,
        ) -> BoxFuture<'a, Result<(), ServerError>> {
            let msg = self.message;
            Box::pin(async move { Err(ServerError::Internal(msg.to_string())) })
        }
    }

    struct EchoHandler;
    impl ConnectionHandler for EchoHandler {
        fn on_connected<'a>(
            &'a self,
            mut conn: TransportConnectionContext,
        ) -> BoxFuture<'a, Result<(), ServerError>> {
            Box::pin(async move {
                while let Some(frame) = conn.inbound.next().await {
                    conn.sink.send_frame(frame).await?;
                }
                Ok(())
            })
        }
    }

    struct HoldUntilNotifyHandler {
        started_tx: tokio::sync::watch::Sender<bool>,
        started_rx: tokio::sync::watch::Receiver<bool>,
        release_tx: tokio::sync::watch::Sender<bool>,
        release_rx: tokio::sync::watch::Receiver<bool>,
        finished: Arc<AtomicBool>,
        aborted_observed: Arc<AtomicBool>,
    }

    impl HoldUntilNotifyHandler {
        fn new() -> Arc<Self> {
            let (started_tx, started_rx) = tokio::sync::watch::channel(false);
            let (release_tx, release_rx) = tokio::sync::watch::channel(false);
            Arc::new(Self {
                started_tx,
                started_rx,
                release_tx,
                release_rx,
                finished: Arc::new(AtomicBool::new(false)),
                aborted_observed: Arc::new(AtomicBool::new(false)),
            })
        }

        async fn wait_started(&self) {
            let mut rx = self.started_rx.clone();
            while !*rx.borrow() {
                if rx.changed().await.is_err() {
                    break;
                }
            }
        }

        fn release(&self) {
            let _ = self.release_tx.send(true);
        }
    }

    impl ConnectionHandler for HoldUntilNotifyHandler {
        fn on_connected<'a>(
            &'a self,
            conn: TransportConnectionContext,
        ) -> BoxFuture<'a, Result<(), ServerError>> {
            let started_tx = self.started_tx.clone();
            let mut release_rx = self.release_rx.clone();
            let finished = self.finished.clone();
            let aborted_observed = self.aborted_observed.clone();
            Box::pin(async move {
                let _ = started_tx.send(true);
                let abort_notify = Arc::new(Notify::new());
                let abort_notify_cb = abort_notify.clone();
                let aborted_flag = aborted_observed.clone();
                conn.connection_aborted.register(move || {
                    aborted_flag.store(true, Ordering::SeqCst);
                    abort_notify_cb.notify_waiters();
                });
                if !conn.connection_aborted.is_cancelled() && !*release_rx.borrow() {
                    tokio::select! {
                        _ = release_rx.changed() => {}
                        _ = abort_notify.notified() => {
                            aborted_observed.store(true, Ordering::SeqCst);
                        }
                    }
                } else if conn.connection_aborted.is_cancelled() {
                    aborted_observed.store(true, Ordering::SeqCst);
                }
                finished.store(true, Ordering::SeqCst);
                Ok(())
            })
        }
    }

    struct CollectInboundHandler {
        received: Arc<Mutex<Vec<Vec<u8>>>>,
        release: Arc<Notify>,
        waits_for_release: bool,
    }

    impl CollectInboundHandler {
        fn new(waits_for_release: bool) -> Arc<Self> {
            Arc::new(Self {
                received: Arc::new(Mutex::new(Vec::new())),
                release: Arc::new(Notify::new()),
                waits_for_release,
            })
        }
    }

    impl ConnectionHandler for CollectInboundHandler {
        fn on_connected<'a>(
            &'a self,
            mut conn: TransportConnectionContext,
        ) -> BoxFuture<'a, Result<(), ServerError>> {
            let received = self.received.clone();
            let release = self.release.clone();
            let waits = self.waits_for_release;
            Box::pin(async move {
                while let Some(frame) = conn.inbound.next().await {
                    received.lock().unwrap().push(frame.into_bytes());
                }
                if waits {
                    release.notified().await;
                }
                Ok(())
            })
        }
    }

    struct FinalMessageAndCompleteHandler {
        message: Vec<u8>,
    }

    impl ConnectionHandler for FinalMessageAndCompleteHandler {
        fn on_connected<'a>(
            &'a self,
            conn: TransportConnectionContext,
        ) -> BoxFuture<'a, Result<(), ServerError>> {
            let msg = self.message.clone();
            Box::pin(async move {
                conn.sink.send_frame(RawFrame::Binary(msg)).await?;
                Ok(())
            })
        }
    }

    struct NeverReadInboundHandler {
        started_tx: tokio::sync::watch::Sender<bool>,
        started_rx: tokio::sync::watch::Receiver<bool>,
        aborted: Arc<Notify>,
    }

    impl NeverReadInboundHandler {
        fn new() -> Arc<Self> {
            let (started_tx, started_rx) = tokio::sync::watch::channel(false);
            Arc::new(Self {
                started_tx,
                started_rx,
                aborted: Arc::new(Notify::new()),
            })
        }

        async fn wait_started(&self) {
            let mut rx = self.started_rx.clone();
            while !*rx.borrow() {
                if rx.changed().await.is_err() {
                    break;
                }
            }
        }
    }

    impl ConnectionHandler for NeverReadInboundHandler {
        fn on_connected<'a>(
            &'a self,
            conn: TransportConnectionContext,
        ) -> BoxFuture<'a, Result<(), ServerError>> {
            let started_tx = self.started_tx.clone();
            let aborted = self.aborted.clone();
            Box::pin(async move {
                // Keep `conn` (and its `inbound` receiver) alive without draining it so backpressure builds up.
                let _ = started_tx.send(true);
                let abort_notify = Arc::new(Notify::new());
                let cb = abort_notify.clone();
                conn.connection_aborted
                    .register(move || cb.notify_waiters());
                if !conn.connection_aborted.is_cancelled() {
                    tokio::select! {
                        _ = abort_notify.notified() => {}
                        _ = aborted.notified() => {}
                    }
                }
                drop(conn);
                Ok(())
            })
        }
    }

    struct ScopedService {
        id: usize,
        disposed: Arc<AtomicBool>,
    }

    impl Drop for ScopedService {
        fn drop(&mut self) {
            self.disposed.store(true, Ordering::SeqCst);
        }
    }

    struct ScopedServiceHandler {
        next_scope_id: AtomicUsize,
        seen_ids: Arc<Mutex<Vec<usize>>>,
        disposed_flag: Arc<AtomicBool>,
        release: Arc<Notify>,
        started_tx: tokio::sync::watch::Sender<bool>,
        started_rx: tokio::sync::watch::Receiver<bool>,
    }

    impl ScopedServiceHandler {
        fn new() -> Arc<Self> {
            let (started_tx, started_rx) = tokio::sync::watch::channel(false);
            Arc::new(Self {
                next_scope_id: AtomicUsize::new(1),
                seen_ids: Arc::new(Mutex::new(Vec::new())),
                disposed_flag: Arc::new(AtomicBool::new(false)),
                release: Arc::new(Notify::new()),
                started_tx,
                started_rx,
            })
        }

        async fn wait_started(&self) {
            let mut rx = self.started_rx.clone();
            while !*rx.borrow() {
                if rx.changed().await.is_err() {
                    break;
                }
            }
        }
    }

    impl ConnectionHandler for ScopedServiceHandler {
        fn on_connected<'a>(
            &'a self,
            conn: TransportConnectionContext,
        ) -> BoxFuture<'a, Result<(), ServerError>> {
            let scope_id = self.next_scope_id.fetch_add(1, Ordering::SeqCst);
            let seen_ids = self.seen_ids.clone();
            let disposed = self.disposed_flag.clone();
            let release = self.release.clone();
            let started_tx = self.started_tx.clone();
            Box::pin(async move {
                let svc = Arc::new(ScopedService {
                    id: scope_id,
                    disposed,
                });
                conn.features.set(svc.clone());
                seen_ids.lock().unwrap().push(svc.id);
                let _ = started_tx.send(true);

                let abort_notify = Arc::new(Notify::new());
                let cb = abort_notify.clone();
                conn.connection_aborted
                    .register(move || cb.notify_waiters());
                if !conn.connection_aborted.is_cancelled() {
                    tokio::select! {
                        _ = release.notified() => {}
                        _ = abort_notify.notified() => {}
                    }
                }
                // Drop scope from features upon connection disposal.
                let _ = conn.features.remove::<Arc<ScopedService>>();
                drop(svc);
                Ok(())
            })
        }
    }

    fn make_dispatcher() -> (
        Arc<HttpConnectionManager>,
        HttpConnectionDispatcher,
        Arc<ManualClock>,
    ) {
        let clock = Arc::new(ManualClock::new(10_000));
        let mgr = Arc::new(HttpConnectionManager::new(
            ConnectionOptions::default(),
            clock.clone(),
        ));
        let disp = HttpConnectionDispatcher::new(mgr.clone());
        (mgr, disp, clock)
    }

    fn negotiate_req(endpoint: &str, version: Option<&str>) -> DispatchRequest {
        let mut req = DispatchRequest {
            method: "POST".into(),
            endpoint_key: endpoint.into(),
            path: format!("{endpoint}/negotiate"),
            ..Default::default()
        };
        if let Some(v) = version {
            req.query.insert("negotiateVersion".into(), v.into());
        }
        req
    }

    fn transport_req(
        endpoint: &str,
        transport: TransportKind,
        token: Option<&str>,
    ) -> DispatchRequest {
        let mut req = DispatchRequest {
            method: "GET".into(),
            endpoint_key: endpoint.into(),
            path: endpoint.into(),
            is_websocket_request: transport == TransportKind::WebSockets,
            ..Default::default()
        };
        if transport == TransportKind::ServerSentEvents {
            req.headers
                .insert("accept".into(), "text/event-stream".into());
        }
        if let Some(tok) = token {
            req.query.insert("id".into(), tok.into());
        }
        req
    }

    fn post_req(endpoint: &str, token: Option<&str>, body: &[u8]) -> DispatchRequest {
        let mut req = DispatchRequest {
            method: "POST".into(),
            endpoint_key: endpoint.into(),
            path: endpoint.into(),
            body: body.to_vec(),
            ..Default::default()
        };
        if let Some(tok) = token {
            req.query.insert("id".into(), tok.into());
        }
        req
    }

    fn delete_req(endpoint: &str, token: &str) -> DispatchRequest {
        let mut req = DispatchRequest {
            method: "DELETE".into(),
            endpoint_key: endpoint.into(),
            path: endpoint.into(),
            ..Default::default()
        };
        req.query.insert("id".into(), token.into());
        req
    }

    fn make_user(name_id: &str) -> ClaimsPrincipal {
        ClaimsPrincipal::authenticated("Test", vec![Claim::new(CLAIM_NAME_IDENTIFIER, name_id)])
    }

    fn make_user_with_claim(claim_type: &str, value: &str) -> ClaimsPrincipal {
        ClaimsPrincipal::authenticated("Test", vec![Claim::new(claim_type, value)])
    }

    fn make_user_with_claim_and_issuer(
        claim_type: &str,
        value: &str,
        issuer: &str,
    ) -> ClaimsPrincipal {
        ClaimsPrincipal::authenticated("Test", vec![Claim::with_issuer(claim_type, value, issuer)])
    }

    fn make_generic_user(name: &str) -> ClaimsPrincipal {
        let mut identity =
            ClaimsIdentity::authenticated("Generic", vec![Claim::new(CLAIM_NAME, name)]);
        identity.kind = IdentityKind::Generic;
        identity.name = Some(name.to_string());
        ClaimsPrincipal {
            identities: vec![identity],
            expires_utc_ms: None,
            authentication_scheme: Some("Generic".to_string()),
        }
    }

    fn make_unauthenticated_identity(claims: Vec<Claim>) -> ClaimsIdentity {
        let mut id = ClaimsIdentity::anonymous();
        id.claims = claims;
        id
    }

    fn make_custom_claimless_user(name: Option<&str>) -> ClaimsPrincipal {
        let mut identity = ClaimsIdentity::authenticated("Custom", Vec::new());
        identity.kind = IdentityKind::Custom("Custom".to_string());
        identity.name = name.map(ToString::to_string);
        ClaimsPrincipal {
            identities: vec![identity],
            expires_utc_ms: None,
            authentication_scheme: Some("Custom".to_string()),
        }
    }

    fn assert_no_cache_headers(resp: &DispatchResponse) {
        assert_eq!(
            resp.headers.get("cache-control").map(String::as_str),
            Some("no-cache, no-store")
        );
        assert_eq!(
            resp.headers.get("pragma").map(String::as_str),
            Some("no-cache")
        );
        assert_eq!(
            resp.headers.get("expires").map(String::as_str),
            Some("Thu, 01 Jan 1970 00:00:00 GMT")
        );
    }

    fn decode_negotiate(resp: &DispatchResponse) -> NegotiatePayload {
        NegotiateProtocol::parse_response(&resp.body).expect("valid negotiate payload")
    }

    fn token_from_negotiate(payload: &NegotiatePayload) -> String {
        match payload {
            NegotiatePayload::V0(v0) => v0.connection_id.clone(),
            NegotiatePayload::V1(v1) => v1.connection_token.clone(),
            other => panic!("expected V0/V1 negotiate payload, got {other:?}"),
        }
    }

    // -------------------------------------------------------------------------
    // Tests 1..28: Negotiate reservation, endpoint isolation, identity binding
    // -------------------------------------------------------------------------

    /// Upstream: `HttpConnectionDispatcherTests.NegotiateVersionZeroReservesConnectionIdAndReturnsIt` (fact)
    #[tokio::test]
    async fn negotiate_version_zero_reserves_connection_id_and_returns_it() {
        let (mgr, disp, _) = make_dispatcher();
        let opts = HttpConnectionDispatcherOptions::new();
        let resp = disp
            .execute_negotiate(negotiate_req("/hub", Some("0")), &opts)
            .await
            .unwrap();
        assert_eq!(resp.status, 200);
        let NegotiatePayload::V0(avail) = decode_negotiate(&resp) else {
            panic!("expected V0 negotiate payload");
        };
        assert_eq!(avail.negotiate_version, 0);
        assert!(!avail.connection_id.is_empty());
        let conn = mgr
            .try_get_connection(&avail.connection_id)
            .expect("v0 connection must be reserved by connectionId");
        assert_eq!(conn.connection_id, avail.connection_id);
        assert_eq!(conn.connection_token, avail.connection_id);
    }

    /// Upstream: `HttpConnectionDispatcherTests.NegotiateReservesConnectionTokenAndConnectionIdAndReturnsIt` (fact)
    #[tokio::test]
    async fn negotiate_reserves_connection_token_and_connection_id_and_returns_it() {
        let (mgr, disp, _) = make_dispatcher();
        let opts = HttpConnectionDispatcherOptions::new();
        let resp = disp
            .execute_negotiate(negotiate_req("/hub", Some("1")), &opts)
            .await
            .unwrap();
        assert_eq!(resp.status, 200);
        let NegotiatePayload::V1(avail) = decode_negotiate(&resp) else {
            panic!("expected V1 negotiate payload");
        };
        assert_eq!(avail.negotiate_version, 1);
        let token = avail.connection_token;
        assert_ne!(token, avail.connection_id);
        assert!(mgr.try_get_connection(&token).is_some());
        assert!(mgr.try_get_connection(&avail.connection_id).is_none());
    }

    /// Upstream: `HttpConnectionDispatcherTests.ConnectionTokenCanOnlyBeUsedOnEndpointThatNegotiatedIt` (fact)
    #[tokio::test]
    async fn connection_token_can_only_be_used_on_endpoint_that_negotiated_it() {
        let (_mgr, disp, _) = make_dispatcher();
        let opts = HttpConnectionDispatcherOptions::new();
        let neg = disp
            .execute_negotiate(negotiate_req("/hub-a", Some("1")), &opts)
            .await
            .unwrap();
        let token = token_from_negotiate(&decode_negotiate(&neg));

        let wrong_ep = disp
            .execute(
                transport_req("/hub-b", TransportKind::LongPolling, Some(&token)),
                &opts,
                Arc::new(ImmediateCompleteHandler),
            )
            .await
            .unwrap();
        assert_eq!(wrong_ep.status, 404);

        let right_ep = disp
            .execute(
                transport_req("/hub-a", TransportKind::LongPolling, Some(&token)),
                &opts,
                Arc::new(ImmediateCompleteHandler),
            )
            .await
            .unwrap();
        assert_eq!(right_ep.status, 200);
    }

    /// Upstream: `HttpConnectionDispatcherTests.NegotiatedWebSocketConnectionTokenCanOnlyBeUsedOnEndpointThatNegotiatedIt` (fact)
    #[tokio::test]
    async fn negotiated_web_socket_connection_token_can_only_be_used_on_endpoint_that_negotiated_it(
    ) {
        let (_mgr, disp, _) = make_dispatcher();
        let opts = HttpConnectionDispatcherOptions::new();
        let neg = disp
            .execute_negotiate(negotiate_req("/ws-a", Some("1")), &opts)
            .await
            .unwrap();
        let token = token_from_negotiate(&decode_negotiate(&neg));

        let wrong_ep = disp
            .execute(
                transport_req("/ws-b", TransportKind::WebSockets, Some(&token)),
                &opts,
                Arc::new(ImmediateCompleteHandler),
            )
            .await
            .unwrap();
        assert_eq!(wrong_ep.status, 404);

        let right_ep = disp
            .execute(
                transport_req("/ws-a", TransportKind::WebSockets, Some(&token)),
                &opts,
                Arc::new(ImmediateCompleteHandler),
            )
            .await
            .unwrap();
        assert_eq!(right_ep.status, 200);
    }

    /// Upstream: `HttpConnectionDispatcherTests.NegotiatedConnectionRejectsDifferentUserOnFirstGet` (theory)
    #[tokio::test]
    async fn negotiated_connection_rejects_different_user_on_first_get() {
        for transport in [
            TransportKind::LongPolling,
            TransportKind::ServerSentEvents,
            TransportKind::WebSockets,
        ] {
            for neg_ver in ["0", "1"] {
                let (_mgr, disp, _) = make_dispatcher();
                let opts = HttpConnectionDispatcherOptions::new();
                let mut neg = negotiate_req("/hub", Some(neg_ver));
                neg.user = Some(make_user("alice"));
                let neg_resp = disp.execute_negotiate(neg, &opts).await.unwrap();
                let token = token_from_negotiate(&decode_negotiate(&neg_resp));

                let mut get = transport_req("/hub", transport, Some(&token));
                get.user = Some(make_user("bob"));
                let resp = disp
                    .execute(get, &opts, Arc::new(ImmediateCompleteHandler))
                    .await
                    .unwrap();
                assert_eq!(
                    resp.status, 403,
                    "different user must be rejected on first GET for {transport:?} v{neg_ver}"
                );
            }
        }
    }

    /// Upstream: `HttpConnectionDispatcherTests.NegotiatedConnectionRejectsDifferentAuthenticatedUserWhenUnauthenticatedIdentitySharesSub` (theory)
    #[tokio::test]
    async fn negotiated_connection_rejects_different_authenticated_user_when_unauthenticated_identity_shares_sub(
    ) {
        let make_mixed = |real_id: &str| ClaimsPrincipal {
            identities: vec![
                make_unauthenticated_identity(vec![Claim::new("sub", "shared")]),
                ClaimsIdentity::authenticated(
                    "Test",
                    vec![Claim::new(CLAIM_NAME_IDENTIFIER, real_id)],
                ),
            ],
            expires_utc_ms: None,
            authentication_scheme: Some("Test".into()),
        };

        for transport in [
            TransportKind::LongPolling,
            TransportKind::ServerSentEvents,
            TransportKind::WebSockets,
        ] {
            let (_mgr, disp, _) = make_dispatcher();
            let opts = HttpConnectionDispatcherOptions::new();
            let mut neg = negotiate_req("/hub", Some("1"));
            neg.user = Some(make_mixed("alice"));
            let token = token_from_negotiate(&decode_negotiate(
                &disp.execute_negotiate(neg, &opts).await.unwrap(),
            ));

            let mut get = transport_req("/hub", transport, Some(&token));
            get.user = Some(make_mixed("bob"));
            let resp = disp
                .execute(get, &opts, Arc::new(ImmediateCompleteHandler))
                .await
                .unwrap();
            assert_eq!(resp.status, 403);
        }
    }

    /// Upstream: `HttpConnectionDispatcherTests.NegotiatedConnectionAllowsSameGenericIdentityUserOnFirstGet` (theory)
    #[tokio::test]
    async fn negotiated_connection_allows_same_generic_identity_user_on_first_get() {
        for transport in [
            TransportKind::LongPolling,
            TransportKind::ServerSentEvents,
            TransportKind::WebSockets,
        ] {
            let (_mgr, disp, _) = make_dispatcher();
            let opts = HttpConnectionDispatcherOptions::new();
            let mut neg = negotiate_req("/hub", Some("1"));
            neg.user = Some(make_generic_user("alice"));
            let token = token_from_negotiate(&decode_negotiate(
                &disp.execute_negotiate(neg, &opts).await.unwrap(),
            ));

            let mut get = transport_req("/hub", transport, Some(&token));
            get.user = Some(make_generic_user("alice"));
            let resp = disp
                .execute(get, &opts, Arc::new(ImmediateCompleteHandler))
                .await
                .unwrap();
            assert_eq!(resp.status, 200);
        }
    }

    /// Upstream: `HttpConnectionDispatcherTests.NegotiatedConnectionRejectsDifferentGenericIdentityUserOnFirstGet` (theory)
    #[tokio::test]
    async fn negotiated_connection_rejects_different_generic_identity_user_on_first_get() {
        for transport in [
            TransportKind::LongPolling,
            TransportKind::ServerSentEvents,
            TransportKind::WebSockets,
        ] {
            let (_mgr, disp, _) = make_dispatcher();
            let opts = HttpConnectionDispatcherOptions::new();
            let mut neg = negotiate_req("/hub", Some("1"));
            neg.user = Some(make_generic_user("alice"));
            let token = token_from_negotiate(&decode_negotiate(
                &disp.execute_negotiate(neg, &opts).await.unwrap(),
            ));

            let mut get = transport_req("/hub", transport, Some(&token));
            get.user = Some(make_generic_user("bob"));
            let resp = disp
                .execute(get, &opts, Arc::new(ImmediateCompleteHandler))
                .await
                .unwrap();
            assert_eq!(resp.status, 403);
        }
    }

    /// Upstream: `HttpConnectionDispatcherTests.NegotiatedConnectionAllowsSameCustomAuthenticatedIdentityOnFirstGet` (fact)
    #[tokio::test]
    async fn negotiated_connection_allows_same_custom_authenticated_identity_on_first_get() {
        let (_mgr, disp, _) = make_dispatcher();
        let opts = HttpConnectionDispatcherOptions::new();
        let mut neg = negotiate_req("/hub", Some("1"));
        neg.user = Some(make_custom_claimless_user(Some("alice")));
        let token = token_from_negotiate(&decode_negotiate(
            &disp.execute_negotiate(neg, &opts).await.unwrap(),
        ));

        let mut get = transport_req("/hub", TransportKind::LongPolling, Some(&token));
        get.user = Some(make_custom_claimless_user(Some("alice")));
        let resp = disp
            .execute(get, &opts, Arc::new(ImmediateCompleteHandler))
            .await
            .unwrap();
        assert_eq!(resp.status, 200);
    }

    /// Upstream: `HttpConnectionDispatcherTests.NegotiatedConnectionRejectsDifferentCustomAuthenticatedIdentityOnFirstGet` (fact)
    #[tokio::test]
    async fn negotiated_connection_rejects_different_custom_authenticated_identity_on_first_get() {
        let (_mgr, disp, _) = make_dispatcher();
        let opts = HttpConnectionDispatcherOptions::new();
        let mut neg = negotiate_req("/hub", Some("1"));
        neg.user = Some(make_custom_claimless_user(Some("alice")));
        let token = token_from_negotiate(&decode_negotiate(
            &disp.execute_negotiate(neg, &opts).await.unwrap(),
        ));

        let mut get = transport_req("/hub", TransportKind::LongPolling, Some(&token));
        get.user = Some(make_custom_claimless_user(Some("bob")));
        let resp = disp
            .execute(get, &opts, Arc::new(ImmediateCompleteHandler))
            .await
            .unwrap();
        assert_eq!(resp.status, 403);
    }

    /// Upstream: `HttpConnectionDispatcherTests.NegotiatedConnectionAllowsSameUserWithoutPreferredIdentityClaimOnFirstGet` (fact)
    #[tokio::test]
    async fn negotiated_connection_allows_same_user_without_preferred_identity_claim_on_first_get()
    {
        let (_mgr, disp, _) = make_dispatcher();
        let opts = HttpConnectionDispatcherOptions::new();
        let mut neg = negotiate_req("/hub", Some("1"));
        neg.user = Some(make_user_with_claim("employeeId", "42"));
        let token = token_from_negotiate(&decode_negotiate(
            &disp.execute_negotiate(neg, &opts).await.unwrap(),
        ));

        let mut get = transport_req("/hub", TransportKind::LongPolling, Some(&token));
        get.user = Some(make_user_with_claim("employeeId", "42"));
        let resp = disp
            .execute(get, &opts, Arc::new(ImmediateCompleteHandler))
            .await
            .unwrap();
        assert_eq!(resp.status, 200);
    }

    /// Upstream: `HttpConnectionDispatcherTests.NegotiatedConnectionFallbackIgnoresAuthenticatedClaimOrdering` (fact)
    #[tokio::test]
    async fn negotiated_connection_fallback_ignores_authenticated_claim_ordering() {
        let (_mgr, disp, _) = make_dispatcher();
        let opts = HttpConnectionDispatcherOptions::new();
        let mut neg = negotiate_req("/hub", Some("1"));
        neg.user = Some(ClaimsPrincipal::authenticated(
            "Test",
            vec![Claim::new("dept", "eng"), Claim::new("employeeId", "42")],
        ));
        let token = token_from_negotiate(&decode_negotiate(
            &disp.execute_negotiate(neg, &opts).await.unwrap(),
        ));

        let mut get = transport_req("/hub", TransportKind::LongPolling, Some(&token));
        get.user = Some(ClaimsPrincipal::authenticated(
            "Test",
            vec![Claim::new("employeeId", "42"), Claim::new("dept", "eng")],
        ));
        let resp = disp
            .execute(get, &opts, Arc::new(ImmediateCompleteHandler))
            .await
            .unwrap();
        assert_eq!(resp.status, 200);
    }

    /// Upstream: `HttpConnectionDispatcherTests.NegotiatedConnectionFallbackIgnoresUnauthenticatedIdentities` (fact)
    #[tokio::test]
    async fn negotiated_connection_fallback_ignores_unauthenticated_identities() {
        let (_mgr, disp, _) = make_dispatcher();
        let opts = HttpConnectionDispatcherOptions::new();
        let mut neg = negotiate_req("/hub", Some("1"));
        neg.user = Some(ClaimsPrincipal {
            identities: vec![
                make_unauthenticated_identity(vec![Claim::new("anon", "1")]),
                ClaimsIdentity::authenticated("Test", vec![Claim::new("employeeId", "42")]),
            ],
            expires_utc_ms: None,
            authentication_scheme: Some("Test".into()),
        });
        let token = token_from_negotiate(&decode_negotiate(
            &disp.execute_negotiate(neg, &opts).await.unwrap(),
        ));

        let mut get = transport_req("/hub", TransportKind::LongPolling, Some(&token));
        get.user = Some(ClaimsPrincipal {
            identities: vec![
                make_unauthenticated_identity(vec![Claim::new("anon", "different")]),
                ClaimsIdentity::authenticated("Test", vec![Claim::new("employeeId", "42")]),
            ],
            expires_utc_ms: None,
            authentication_scheme: Some("Test".into()),
        });
        let resp = disp
            .execute(get, &opts, Arc::new(ImmediateCompleteHandler))
            .await
            .unwrap();
        assert_eq!(resp.status, 200);
    }

    /// Upstream: `HttpConnectionDispatcherTests.NegotiatedConnectionFallbackRejectsChangedAuthenticatedClaims` (fact)
    #[tokio::test]
    async fn negotiated_connection_fallback_rejects_changed_authenticated_claims() {
        let (_mgr, disp, _) = make_dispatcher();
        let opts = HttpConnectionDispatcherOptions::new();
        let mut neg = negotiate_req("/hub", Some("1"));
        neg.user = Some(make_user_with_claim("employeeId", "42"));
        let token = token_from_negotiate(&decode_negotiate(
            &disp.execute_negotiate(neg, &opts).await.unwrap(),
        ));

        let mut get = transport_req("/hub", TransportKind::LongPolling, Some(&token));
        get.user = Some(make_user_with_claim("employeeId", "99"));
        let resp = disp
            .execute(get, &opts, Arc::new(ImmediateCompleteHandler))
            .await
            .unwrap();
        assert_eq!(resp.status, 403);
    }

    /// Upstream: `HttpConnectionDispatcherTests.NegotiatedConnectionRejectsSamePreferredClaimFromDifferentIssuerOnFirstGet` (fact)
    #[tokio::test]
    async fn negotiated_connection_rejects_same_preferred_claim_from_different_issuer_on_first_get()
    {
        let (_mgr, disp, _) = make_dispatcher();
        let opts = HttpConnectionDispatcherOptions::new();
        let mut neg = negotiate_req("/hub", Some("1"));
        neg.user = Some(make_user_with_claim_and_issuer(
            CLAIM_NAME_IDENTIFIER,
            "alice",
            "https://issuer-a",
        ));
        let token = token_from_negotiate(&decode_negotiate(
            &disp.execute_negotiate(neg, &opts).await.unwrap(),
        ));

        let mut get = transport_req("/hub", TransportKind::LongPolling, Some(&token));
        get.user = Some(make_user_with_claim_and_issuer(
            CLAIM_NAME_IDENTIFIER,
            "alice",
            "https://issuer-b",
        ));
        let resp = disp
            .execute(get, &opts, Arc::new(ImmediateCompleteHandler))
            .await
            .unwrap();
        assert_eq!(resp.status, 403);
    }

    /// Upstream: `HttpConnectionDispatcherTests.NegotiatedConnectionRejectsSameFallbackClaimFromDifferentIssuerOnFirstGet` (fact)
    #[tokio::test]
    async fn negotiated_connection_rejects_same_fallback_claim_from_different_issuer_on_first_get()
    {
        let (_mgr, disp, _) = make_dispatcher();
        let opts = HttpConnectionDispatcherOptions::new();
        let mut neg = negotiate_req("/hub", Some("1"));
        neg.user = Some(make_user_with_claim_and_issuer(
            "employeeId",
            "42",
            "https://issuer-a",
        ));
        let token = token_from_negotiate(&decode_negotiate(
            &disp.execute_negotiate(neg, &opts).await.unwrap(),
        ));

        let mut get = transport_req("/hub", TransportKind::LongPolling, Some(&token));
        get.user = Some(make_user_with_claim_and_issuer(
            "employeeId",
            "42",
            "https://issuer-b",
        ));
        let resp = disp
            .execute(get, &opts, Arc::new(ImmediateCompleteHandler))
            .await
            .unwrap();
        assert_eq!(resp.status, 403);
    }

    /// Upstream: `HttpConnectionDispatcherTests.NegotiatedConnectionAllowsClaimlessAuthenticatedIdentityOnFirstGet` (fact)
    #[tokio::test]
    async fn negotiated_connection_allows_claimless_authenticated_identity_on_first_get() {
        let (_mgr, disp, _) = make_dispatcher();
        let opts = HttpConnectionDispatcherOptions::new();
        let mut neg = negotiate_req("/hub", Some("1"));
        neg.user = Some(ClaimsPrincipal::authenticated("Test", Vec::new()));
        let token = token_from_negotiate(&decode_negotiate(
            &disp.execute_negotiate(neg, &opts).await.unwrap(),
        ));

        let mut get = transport_req("/hub", TransportKind::LongPolling, Some(&token));
        get.user = Some(ClaimsPrincipal::authenticated("Test", Vec::new()));
        let resp = disp
            .execute(get, &opts, Arc::new(ImmediateCompleteHandler))
            .await
            .unwrap();
        assert_eq!(resp.status, 200);
    }

    /// Upstream: `HttpConnectionDispatcherTests.NegotiatedConnectionRejectsClaimlessAuthenticatedIdentityReplacingRealUser` (fact)
    #[tokio::test]
    async fn negotiated_connection_rejects_claimless_authenticated_identity_replacing_real_user() {
        let (_mgr, disp, _) = make_dispatcher();
        let opts = HttpConnectionDispatcherOptions::new();
        let mut neg = negotiate_req("/hub", Some("1"));
        neg.user = Some(make_user("alice"));
        let token = token_from_negotiate(&decode_negotiate(
            &disp.execute_negotiate(neg, &opts).await.unwrap(),
        ));

        let mut get = transport_req("/hub", TransportKind::LongPolling, Some(&token));
        get.user = Some(ClaimsPrincipal::authenticated("Test", Vec::new()));
        let resp = disp
            .execute(get, &opts, Arc::new(ImmediateCompleteHandler))
            .await
            .unwrap();
        assert_eq!(resp.status, 403);
    }

    /// Upstream: `HttpConnectionDispatcherTests.NegotiatedConnectionRejectsAuthenticatedUserAfterNullUserNegotiate` (fact)
    #[tokio::test]
    async fn negotiated_connection_rejects_authenticated_user_after_null_user_negotiate() {
        let (_mgr, disp, _) = make_dispatcher();
        let opts = HttpConnectionDispatcherOptions::new();
        let neg = negotiate_req("/hub", Some("1")); // user = None (anonymous)
        let token = token_from_negotiate(&decode_negotiate(
            &disp.execute_negotiate(neg, &opts).await.unwrap(),
        ));

        let mut get = transport_req("/hub", TransportKind::LongPolling, Some(&token));
        get.user = Some(make_user("alice"));
        let resp = disp
            .execute(get, &opts, Arc::new(ImmediateCompleteHandler))
            .await
            .unwrap();
        assert_eq!(resp.status, 403);
    }

    /// Upstream: `HttpConnectionDispatcherTests.NonNegotiatedConnectionAllowsAuthenticatedUserOnFirstGet` (fact)
    #[tokio::test]
    async fn non_negotiated_connection_allows_authenticated_user_on_first_get() {
        let (_mgr, disp, _) = make_dispatcher();
        let opts = HttpConnectionDispatcherOptions::new();
        // Direct WebSocket connect without prior /negotiate (skipNegotiation).
        let mut get = transport_req("/hub", TransportKind::WebSockets, None);
        get.user = Some(make_user("alice"));
        let resp = disp
            .execute(get, &opts, Arc::new(ImmediateCompleteHandler))
            .await
            .unwrap();
        assert_eq!(resp.status, 200);
    }

    /// Upstream: `HttpConnectionDispatcherTests.NegotiatedConnectionAllowsSameClaimlessNamedIdentityUserOnFirstGet` (fact)
    #[tokio::test]
    async fn negotiated_connection_allows_same_claimless_named_identity_user_on_first_get() {
        let (_mgr, disp, _) = make_dispatcher();
        let opts = HttpConnectionDispatcherOptions::new();
        let mut neg = negotiate_req("/hub", Some("1"));
        neg.user = Some(make_custom_claimless_user(Some("alice@contoso.com")));
        let token = token_from_negotiate(&decode_negotiate(
            &disp.execute_negotiate(neg, &opts).await.unwrap(),
        ));

        let mut get = transport_req("/hub", TransportKind::LongPolling, Some(&token));
        get.user = Some(make_custom_claimless_user(Some("alice@contoso.com")));
        let resp = disp
            .execute(get, &opts, Arc::new(ImmediateCompleteHandler))
            .await
            .unwrap();
        assert_eq!(resp.status, 200);
    }

    /// Upstream: `HttpConnectionDispatcherTests.NegotiatedConnectionAllowsCaseInsensitiveClaimlessNamedIdentityUserOnFirstGet` (fact)
    #[tokio::test]
    async fn negotiated_connection_allows_case_insensitive_claimless_named_identity_user_on_first_get(
    ) {
        let (_mgr, disp, _) = make_dispatcher();
        let opts = HttpConnectionDispatcherOptions::new();
        let mut neg = negotiate_req("/hub", Some("1"));
        neg.user = Some(make_custom_claimless_user(Some("Alice")));
        let token = token_from_negotiate(&decode_negotiate(
            &disp.execute_negotiate(neg, &opts).await.unwrap(),
        ));

        let mut get = transport_req("/hub", TransportKind::LongPolling, Some(&token));
        get.user = Some(make_custom_claimless_user(Some("ALICE")));
        let resp = disp
            .execute(get, &opts, Arc::new(ImmediateCompleteHandler))
            .await
            .unwrap();
        assert_eq!(resp.status, 200);
    }

    /// Upstream: `HttpConnectionDispatcherTests.NegotiatedConnectionRejectsCaseChangedUriClaimlessNamedIdentityUserOnFirstGet` (fact)
    #[tokio::test]
    async fn negotiated_connection_rejects_case_changed_uri_claimless_named_identity_user_on_first_get(
    ) {
        let (_mgr, disp, _) = make_dispatcher();
        let opts = HttpConnectionDispatcherOptions::new();
        let mut neg = negotiate_req("/hub", Some("1"));
        neg.user = Some(make_custom_claimless_user(Some(
            "https://example.com/users/Alice",
        )));
        let token = token_from_negotiate(&decode_negotiate(
            &disp.execute_negotiate(neg, &opts).await.unwrap(),
        ));

        let mut get = transport_req("/hub", TransportKind::LongPolling, Some(&token));
        get.user = Some(make_custom_claimless_user(Some(
            "https://example.com/users/alice",
        )));
        let resp = disp
            .execute(get, &opts, Arc::new(ImmediateCompleteHandler))
            .await
            .unwrap();
        assert_eq!(resp.status, 403);
    }

    /// Upstream: `HttpConnectionDispatcherTests.NegotiatedConnectionRejectsClaimIdentityAndNameFallbackIdentityWithSameName` (fact)
    #[tokio::test]
    async fn negotiated_connection_rejects_claim_identity_and_name_fallback_identity_with_same_name(
    ) {
        let (_mgr, disp, _) = make_dispatcher();
        let opts = HttpConnectionDispatcherOptions::new();
        let mut neg = negotiate_req("/hub", Some("1"));
        neg.user = Some(make_user_with_claim(CLAIM_NAME, "alice"));
        let token = token_from_negotiate(&decode_negotiate(
            &disp.execute_negotiate(neg, &opts).await.unwrap(),
        ));

        let mut get = transport_req("/hub", TransportKind::LongPolling, Some(&token));
        get.user = Some(make_custom_claimless_user(Some("alice")));
        let resp = disp
            .execute(get, &opts, Arc::new(ImmediateCompleteHandler))
            .await
            .unwrap();
        assert_eq!(resp.status, 403);
    }

    /// Upstream: `HttpConnectionDispatcherTests.NegotiatedConnectionRejectsDifferentClaimlessNamedIdentityUserOnFirstGet` (fact)
    #[tokio::test]
    async fn negotiated_connection_rejects_different_claimless_named_identity_user_on_first_get() {
        let (_mgr, disp, _) = make_dispatcher();
        let opts = HttpConnectionDispatcherOptions::new();
        let mut neg = negotiate_req("/hub", Some("1"));
        neg.user = Some(make_custom_claimless_user(Some("alice")));
        let token = token_from_negotiate(&decode_negotiate(
            &disp.execute_negotiate(neg, &opts).await.unwrap(),
        ));

        let mut get = transport_req("/hub", TransportKind::LongPolling, Some(&token));
        get.user = Some(make_custom_claimless_user(Some("bob")));
        let resp = disp
            .execute(get, &opts, Arc::new(ImmediateCompleteHandler))
            .await
            .unwrap();
        assert_eq!(resp.status, 403);
    }

    /// Upstream: `HttpConnectionDispatcherTests.NegotiatedConnectionAllowsClaimlessAuthenticatedIdentityWithNullOrEmptyNameOnFirstGet` (fact)
    #[tokio::test]
    async fn negotiated_connection_allows_claimless_authenticated_identity_with_null_or_empty_name_on_first_get(
    ) {
        for name in [None, Some("")] {
            let (_mgr, disp, _) = make_dispatcher();
            let opts = HttpConnectionDispatcherOptions::new();
            let mut neg = negotiate_req("/hub", Some("1"));
            neg.user = Some(make_custom_claimless_user(name));
            let token = token_from_negotiate(&decode_negotiate(
                &disp.execute_negotiate(neg, &opts).await.unwrap(),
            ));

            let mut get = transport_req("/hub", TransportKind::LongPolling, Some(&token));
            get.user = Some(make_custom_claimless_user(name));
            let resp = disp
                .execute(get, &opts, Arc::new(ImmediateCompleteHandler))
                .await
                .unwrap();
            assert_eq!(resp.status, 200);
        }
    }

    /// Upstream: `HttpConnectionDispatcherTests.UserIdentityKeyUsesFirstAuthenticatedIdentity` (fact)
    #[tokio::test]
    async fn user_identity_key_uses_first_authenticated_identity() {
        let principal = ClaimsPrincipal {
            identities: vec![
                make_unauthenticated_identity(vec![Claim::new(CLAIM_NAME_IDENTIFIER, "ignored")]),
                ClaimsIdentity::authenticated(
                    "First",
                    vec![Claim::new(CLAIM_NAME_IDENTIFIER, "first-user")],
                ),
                ClaimsIdentity::authenticated(
                    "Second",
                    vec![Claim::new(CLAIM_NAME_IDENTIFIER, "second-user")],
                ),
            ],
            expires_utc_ms: None,
            authentication_scheme: Some("First".into()),
        };

        let key = compute_user_identity_key(&principal).expect("key must exist");
        let first_only = compute_user_identity_key(&ClaimsPrincipal::authenticated(
            "First",
            vec![Claim::new(CLAIM_NAME_IDENTIFIER, "first-user")],
        ))
        .unwrap();
        let second_only = compute_user_identity_key(&ClaimsPrincipal::authenticated(
            "Second",
            vec![Claim::new(CLAIM_NAME_IDENTIFIER, "second-user")],
        ))
        .unwrap();
        assert_eq!(key, first_only);
        assert_ne!(key, second_only);
    }

    /// Upstream: `HttpConnectionDispatcherTests.NegotiatedConnectionAllowsSameUserOnFirstGet` (theory)
    #[tokio::test]
    async fn negotiated_connection_allows_same_user_on_first_get() {
        for transport in [
            TransportKind::LongPolling,
            TransportKind::ServerSentEvents,
            TransportKind::WebSockets,
        ] {
            let (_mgr, disp, _) = make_dispatcher();
            let opts = HttpConnectionDispatcherOptions::new();
            let mut neg = negotiate_req("/hub", Some("1"));
            neg.user = Some(make_user("alice"));
            let token = token_from_negotiate(&decode_negotiate(
                &disp.execute_negotiate(neg, &opts).await.unwrap(),
            ));

            let mut get = transport_req("/hub", transport, Some(&token));
            get.user = Some(make_user("alice"));
            let resp = disp
                .execute(get, &opts, Arc::new(ImmediateCompleteHandler))
                .await
                .unwrap();
            assert_eq!(resp.status, 200);
        }
    }

    // -------------------------------------------------------------------------
    // Tests 29..58: Thresholds, negotiate validation, status codes, LP/SSE/WS
    // -------------------------------------------------------------------------

    /// Upstream: `HttpConnectionDispatcherTests.CheckThatThresholdValuesAreEnforced` (fact)
    #[tokio::test]
    async fn check_that_threshold_values_are_enforced() {
        let (mgr, disp, _) = make_dispatcher();
        let mut opts = HttpConnectionDispatcherOptions::new();
        opts.application_max_buffer_size = 16;
        opts.transport_max_buffer_size = 24;

        let neg = disp
            .execute_negotiate(negotiate_req("/hub", Some("1")), &opts)
            .await
            .unwrap();
        let token = token_from_negotiate(&decode_negotiate(&neg));
        let conn = mgr.try_get_connection(&token).unwrap();

        assert_eq!(conn.application_max_buffer_size(), 16);
        assert_eq!(conn.transport_max_buffer_size(), 24);
    }

    /// Upstream: `HttpConnectionDispatcherTests.InvalidNegotiateProtocolVersionThrows` (fact)
    #[tokio::test]
    async fn invalid_negotiate_protocol_version_throws() {
        let (_mgr, disp, _) = make_dispatcher();
        let opts = HttpConnectionDispatcherOptions::new();
        let resp = disp
            .execute_negotiate(negotiate_req("/hub", Some("not-an-int")), &opts)
            .await
            .unwrap();
        assert_eq!(resp.status, 200);
        match decode_negotiate(&resp) {
            NegotiatePayload::Error(e) => {
                assert!(
                    e.error.contains("non-integer"),
                    "unexpected error: {}",
                    e.error
                );
            }
            other => panic!("expected Error payload, got {other:?}"),
        }
    }

    /// Upstream: `HttpConnectionDispatcherTests.NoNegotiateVersionInQueryStringThrowsWhenMinProtocolVersionIsSet` (fact)
    #[tokio::test]
    async fn no_negotiate_version_in_query_string_throws_when_min_protocol_version_is_set() {
        let (_mgr, disp, _) = make_dispatcher();
        let mut opts = HttpConnectionDispatcherOptions::new();
        opts.minimum_protocol_version = 1;
        let resp = disp
            .execute_negotiate(negotiate_req("/hub", None), &opts)
            .await
            .unwrap();
        assert_eq!(resp.status, 200);
        match decode_negotiate(&resp) {
            NegotiatePayload::Error(e) => {
                assert!(
                    e.error.contains("'0'"),
                    "expected version '0' mismatch, got: {}",
                    e.error
                );
            }
            other => panic!("expected Error payload, got {other:?}"),
        }
    }

    /// Upstream: `HttpConnectionDispatcherTests.CheckThatThresholdValuesAreEnforcedWithSends` (theory)
    #[tokio::test]
    async fn check_that_threshold_values_are_enforced_with_sends() {
        for transport in [TransportKind::LongPolling, TransportKind::ServerSentEvents] {
            let (mgr, _disp, _) = make_dispatcher();
            let mut opts = HttpConnectionDispatcherOptions::new();
            opts.application_max_buffer_size = 8;
            opts.transport_max_buffer_size = 8;

            let conn = mgr.create_connection_with_options(1, "/hub", &opts, false, None, false);
            conn.set_transport_type(transport);
            let handler = NeverReadInboundHandler::new();
            let _ = conn.ensure_application_started(handler.clone());
            handler.wait_started().await;

            // Fill the tiny bounded inbound channel until a send blocks on backpressure.
            let mut blocked_send = None;
            for i in 0..8usize {
                let disp_ref = HttpConnectionDispatcher::new(mgr.clone());
                let token = conn.connection_token.clone();
                let opts_clone = opts.clone();
                let h_clone = handler.clone();
                let task = tokio::spawn(async move {
                    let payload = format!("msg{i:05}");
                    disp_ref
                        .execute(
                            post_req("/hub", Some(&token), payload.as_bytes()),
                            &opts_clone,
                            h_clone,
                        )
                        .await
                        .unwrap()
                });
                tokio::time::sleep(Duration::from_millis(25)).await;
                if task.is_finished() {
                    assert_eq!(task.await.unwrap().status, 200);
                } else {
                    blocked_send = Some(task);
                    break;
                }
            }
            let blocked_send = blocked_send
                .expect("sending past application_max_buffer_size must block on backpressure");
            assert!(
                !blocked_send.is_finished(),
                "send exceeding buffer threshold must block on backpressure for {transport:?}"
            );

            let _ =
                tokio::time::timeout(Duration::from_secs(2), mgr.dispose_and_remove(&conn, false))
                    .await
                    .expect("dispose_and_remove must not hang");
            let resp = tokio::time::timeout(Duration::from_secs(2), blocked_send)
                .await
                .expect("disposal must unblock backpressured send")
                .unwrap();
            assert_eq!(resp.status, 404);
        }
    }

    /// Upstream: `HttpConnectionDispatcherTests.NegotiateReturnsAvailableTransportsAfterFilteringByOptions` (theory)
    #[tokio::test]
    async fn negotiate_returns_available_transports_after_filtering_by_options() {
        let cases: &[(Transports, Vec<&str>)] = &[
            (
                Transports::all(),
                vec!["WebSockets", "ServerSentEvents", "LongPolling"],
            ),
            (Transports::NONE, vec![]),
            (
                Transports::LONG_POLLING | Transports::WEB_SOCKETS,
                vec!["WebSockets", "LongPolling"],
            ),
            (Transports::SERVER_SENT_EVENTS, vec!["ServerSentEvents"]),
        ];

        for (mask, expected) in cases {
            let (_mgr, disp, _) = make_dispatcher();
            let mut opts = HttpConnectionDispatcherOptions::new();
            opts.transports = *mask;
            let resp = disp
                .execute_negotiate(negotiate_req("/hub", Some("1")), &opts)
                .await
                .unwrap();
            assert_eq!(resp.status, 200);
            let NegotiatePayload::V1(avail) = decode_negotiate(&resp) else {
                panic!("expected V1");
            };
            let actual: Vec<&str> = avail
                .available_transports
                .iter()
                .map(|t| t.transport.as_str())
                .collect();
            assert_eq!(actual, *expected);
        }
    }

    /// Upstream: `HttpConnectionDispatcherTests.EndpointsThatAcceptConnectionId404WhenUnknownConnectionIdProvided` (theory)
    #[tokio::test]
    async fn endpoints_that_accept_connection_id404_when_unknown_connection_id_provided() {
        for transport in [
            TransportKind::LongPolling,
            TransportKind::ServerSentEvents,
            TransportKind::WebSockets,
        ] {
            let (_mgr, disp, _) = make_dispatcher();
            let opts = HttpConnectionDispatcherOptions::new();
            let resp = disp
                .execute(
                    transport_req("/hub", transport, Some("unknown-connection-token")),
                    &opts,
                    Arc::new(ImmediateCompleteHandler),
                )
                .await
                .unwrap();
            assert_eq!(resp.status, 404);
            if transport == TransportKind::LongPolling {
                assert_no_cache_headers(&resp);
            }
        }
    }

    /// Upstream: `HttpConnectionDispatcherTests.EndpointsThatAcceptConnectionId404WhenUnknownConnectionIdProvidedForPost` (fact)
    #[tokio::test]
    async fn endpoints_that_accept_connection_id404_when_unknown_connection_id_provided_for_post() {
        let (_mgr, disp, _) = make_dispatcher();
        let opts = HttpConnectionDispatcherOptions::new();
        let resp = disp
            .execute(
                post_req("/hub", Some("unknown-id"), b"hello"),
                &opts,
                Arc::new(ImmediateCompleteHandler),
            )
            .await
            .unwrap();
        assert_eq!(resp.status, 404);
    }

    /// Upstream: `HttpConnectionDispatcherTests.PostNotAllowedForWebSocketConnections` (fact)
    #[tokio::test]
    async fn post_not_allowed_for_web_socket_connections() {
        let (mgr, disp, _) = make_dispatcher();
        let opts = HttpConnectionDispatcherOptions::new();
        let conn = mgr.create_connection(1, "/hub");
        conn.set_transport_type(TransportKind::WebSockets);

        let resp = disp
            .execute(
                post_req("/hub", Some(&conn.connection_token), b"payload"),
                &opts,
                Arc::new(ImmediateCompleteHandler),
            )
            .await
            .unwrap();
        assert_eq!(resp.status, 405);
        assert!(String::from_utf8_lossy(&resp.body).contains("POST requests are not allowed"));
    }

    /// Upstream: `HttpConnectionDispatcherTests.PostReturns404IfConnectionDisposed` (fact)
    #[tokio::test]
    async fn post_returns404_if_connection_disposed() {
        let (mgr, disp, _) = make_dispatcher();
        let opts = HttpConnectionDispatcherOptions::new();
        let conn = mgr.create_connection(1, "/hub");
        conn.set_transport_type(TransportKind::LongPolling);
        conn.set_status(HttpConnectionStatus::Disposed);

        let resp = disp
            .execute(
                post_req("/hub", Some(&conn.connection_token), b"payload"),
                &opts,
                Arc::new(ImmediateCompleteHandler),
            )
            .await
            .unwrap();
        assert_eq!(resp.status, 404);
    }

    /// Upstream: `HttpConnectionDispatcherTests.TransportEndingGracefullyWaitsOnApplication` (theory)
    #[tokio::test]
    async fn transport_ending_gracefully_waits_on_application() {
        for transport in [TransportKind::ServerSentEvents, TransportKind::WebSockets] {
            let (mgr, disp, _) = make_dispatcher();
            let opts = HttpConnectionDispatcherOptions::new();
            let conn = mgr.create_connection(1, "/hub");
            let handler = HoldUntilNotifyHandler::new();

            let disp_task = HttpConnectionDispatcher::new(mgr.clone());
            let token = conn.connection_token.clone();
            let h_clone = handler.clone();
            let req_task = tokio::spawn(async move {
                disp_task
                    .execute(
                        transport_req("/hub", transport, Some(&token)),
                        &HttpConnectionDispatcherOptions::new(),
                        h_clone,
                    )
                    .await
                    .unwrap()
            });

            handler.wait_started().await;
            assert!(!handler.finished.load(Ordering::SeqCst));
            assert!(!req_task.is_finished());

            // Releasing the application completes the transport gracefully.
            handler.release();
            let resp = tokio::time::timeout(Duration::from_secs(2), req_task)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(resp.status, 200);
            assert!(handler.finished.load(Ordering::SeqCst));
            assert!(mgr.try_get_connection(&conn.connection_token).is_none());
            drop(disp);
            drop(opts);
        }
    }

    /// Upstream: `HttpConnectionDispatcherTests.TransportEndingGracefullyWaitsOnApplicationLongPolling` (fact)
    #[tokio::test]
    async fn transport_ending_gracefully_waits_on_application_long_polling() {
        let (mgr, disp, _) = make_dispatcher();
        let opts = HttpConnectionDispatcherOptions::new();
        let conn = mgr.create_connection(1, "/hub");
        let handler = HoldUntilNotifyHandler::new();

        // First poll starts the application and returns 200 immediately.
        let init_resp = disp
            .execute(
                transport_req(
                    "/hub",
                    TransportKind::LongPolling,
                    Some(&conn.connection_token),
                ),
                &opts,
                handler.clone(),
            )
            .await
            .unwrap();
        assert_eq!(init_resp.status, 200);
        handler.wait_started().await;

        // Graceful dispose waits on the application finishing cleanly.
        let mgr_dispose = mgr.clone();
        let conn_dispose = conn.clone();
        let dispose_task =
            tokio::spawn(async move { mgr_dispose.dispose_and_remove(&conn_dispose, true).await });

        tokio::time::sleep(Duration::from_millis(20)).await;
        assert!(!dispose_task.is_finished());

        handler.release();
        tokio::time::timeout(Duration::from_secs(2), dispose_task)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert!(handler.finished.load(Ordering::SeqCst));
        assert_eq!(conn.status(), HttpConnectionStatus::Disposed);
    }

    /// Upstream: `HttpConnectionDispatcherTests.PostSendsToConnection` (theory)
    #[tokio::test]
    async fn post_sends_to_connection() {
        for transport in [TransportKind::LongPolling, TransportKind::ServerSentEvents] {
            let (mgr, disp, _) = make_dispatcher();
            let opts = HttpConnectionDispatcherOptions::new();
            let conn = mgr.create_connection(1, "/hub");
            conn.set_transport_type(transport);
            let handler = CollectInboundHandler::new(false);
            let _ = conn.ensure_application_started(handler.clone());

            let resp = disp
                .execute(
                    post_req("/hub", Some(&conn.connection_token), b"Hello, World!"),
                    &opts,
                    handler.clone(),
                )
                .await
                .unwrap();
            assert_eq!(resp.status, 200);

            conn.complete_inbound();
            conn.wait_application_done().await.unwrap();
            let received = handler.received.lock().unwrap().clone();
            assert_eq!(received, vec![b"Hello, World!".to_vec()]);
        }
    }

    /// Upstream: `HttpConnectionDispatcherTests.PostSendsToConnectionInParallel` (theory)
    #[tokio::test]
    async fn post_sends_to_connection_in_parallel() {
        for transport in [TransportKind::LongPolling, TransportKind::ServerSentEvents] {
            let (mgr, _disp, _) = make_dispatcher();
            let conn = mgr.create_connection(1, "/hub");
            conn.set_transport_type(transport);
            let handler = CollectInboundHandler::new(false);
            let _ = conn.ensure_application_started(handler.clone());

            let mut tasks = Vec::new();
            for i in 0..8usize {
                let d = HttpConnectionDispatcher::new(mgr.clone());
                let tok = conn.connection_token.clone();
                let h = handler.clone();
                tasks.push(tokio::spawn(async move {
                    let payload = format!("msg-{i}");
                    d.execute(
                        post_req("/hub", Some(&tok), payload.as_bytes()),
                        &HttpConnectionDispatcherOptions::new(),
                        h,
                    )
                    .await
                    .unwrap()
                }));
            }

            for t in tasks {
                assert_eq!(t.await.unwrap().status, 200);
            }
            conn.complete_inbound();
            conn.wait_application_done().await.unwrap();
            let mut received: Vec<String> = handler
                .received
                .lock()
                .unwrap()
                .iter()
                .map(|b| String::from_utf8(b.clone()).unwrap())
                .collect();
            received.sort();
            let expected: Vec<String> = (0..8).map(|i| format!("msg-{i}")).collect();
            assert_eq!(received, expected);
        }
    }

    /// Upstream: `HttpConnectionDispatcherTests.ResponsesForLongPollingHaveCacheHeaders` (fact)
    #[tokio::test]
    async fn responses_for_long_polling_have_cache_headers() {
        let (_mgr, disp, _) = make_dispatcher();
        let opts = HttpConnectionDispatcherOptions::new();

        // Missing ID -> 400 with no-cache headers
        let missing = disp
            .execute(
                transport_req("/hub", TransportKind::LongPolling, None),
                &opts,
                Arc::new(ImmediateCompleteHandler),
            )
            .await
            .unwrap();
        assert_eq!(missing.status, 400);
        assert_no_cache_headers(&missing);

        // Unknown ID -> 404 with no-cache headers
        let unknown = disp
            .execute(
                transport_req("/hub", TransportKind::LongPolling, Some("does-not-exist")),
                &opts,
                Arc::new(ImmediateCompleteHandler),
            )
            .await
            .unwrap();
        assert_eq!(unknown.status, 404);
        assert_no_cache_headers(&unknown);

        // Initial poll (200) and closed poll (204) both carry no-cache headers
        let neg = disp
            .execute_negotiate(negotiate_req("/hub", Some("1")), &opts)
            .await
            .unwrap();
        let token = token_from_negotiate(&decode_negotiate(&neg));

        let first = disp
            .execute(
                transport_req("/hub", TransportKind::LongPolling, Some(&token)),
                &opts,
                Arc::new(ImmediateCompleteHandler),
            )
            .await
            .unwrap();
        assert_eq!(first.status, 200);
        assert_no_cache_headers(&first);

        let second = disp
            .execute(
                transport_req("/hub", TransportKind::LongPolling, Some(&token)),
                &opts,
                Arc::new(ImmediateCompleteHandler),
            )
            .await
            .unwrap();
        assert_eq!(second.status, 204);
        assert_no_cache_headers(&second);
    }

    /// Upstream: `HttpConnectionDispatcherTests.HttpContextFeatureForLongpollingWorksBetweenPolls` (fact)
    #[tokio::test]
    async fn http_context_feature_for_longpolling_works_between_polls() {
        let (mgr, disp, _) = make_dispatcher();
        let opts = HttpConnectionDispatcherOptions::new();
        let conn = mgr.create_connection(1, "/hub");
        let handler = HoldUntilNotifyHandler::new();

        let mut req1 = transport_req(
            "/hub",
            TransportKind::LongPolling,
            Some(&conn.connection_token),
        );
        req1.headers
            .insert("x-custom-init".into(), "initial-value".into());
        let resp1 = disp.execute(req1, &opts, handler.clone()).await.unwrap();
        assert_eq!(resp1.status, 200);
        assert_eq!(conn.status(), HttpConnectionStatus::Inactive);

        // Between polls, the HttpContextFeature captured on the initial request remains available.
        let feat = conn
            .features()
            .get::<HttpContextFeature>()
            .expect("HttpContextFeature must remain accessible between LP polls");
        assert_eq!(feat.path, "/hub");
        assert_eq!(
            feat.headers.get("x-custom-init").map(String::as_str),
            Some("initial-value")
        );

        let _ = mgr.dispose_and_remove(&conn, false).await;
    }

    /// Upstream: `HttpConnectionDispatcherTests.EndpointsThatRequireConnectionId400WhenNoConnectionIdProvided` (theory)
    #[tokio::test]
    async fn endpoints_that_require_connection_id400_when_no_connection_id_provided() {
        for transport in [TransportKind::LongPolling, TransportKind::ServerSentEvents] {
            let (_mgr, disp, _) = make_dispatcher();
            let opts = HttpConnectionDispatcherOptions::new();
            let resp = disp
                .execute(
                    transport_req("/hub", transport, None),
                    &opts,
                    Arc::new(ImmediateCompleteHandler),
                )
                .await
                .unwrap();
            assert_eq!(resp.status, 400);
            assert_eq!(
                String::from_utf8_lossy(&resp.body),
                "Connection ID required"
            );
        }
    }

    /// Upstream: `HttpConnectionDispatcherTests.IOExceptionWhenReadingRequestReturns400Response` (theory)
    #[tokio::test]
    async fn io_exception_when_reading_request_returns400_response() {
        for transport in [TransportKind::LongPolling, TransportKind::ServerSentEvents] {
            let (mgr, disp, _) = make_dispatcher();
            let conn = mgr.create_connection(1, "/hub");
            conn.set_transport_type(transport);
            let service = SignalRHyperService::new(
                "/hub",
                Arc::new(disp),
                Arc::new(ImmediateCompleteHandler),
                HttpConnectionDispatcherOptions::new(),
            );

            let (mut client_io, server_io) = tokio::io::duplex(4096);
            let srv = tokio::spawn(async move {
                let _ = serve_http1_connection(server_io, service).await;
            });

            // Send a POST with a malformed chunked body so reading the request body triggers an IO/decode error.
            let raw_req = format!(
                "POST /hub?id={} HTTP/1.1\r\nHost: localhost\r\nTransfer-Encoding: chunked\r\n\r\nNOT_HEX\r\n",
                conn.connection_token
            );
            client_io.write_all(raw_req.as_bytes()).await.unwrap();
            client_io.flush().await.unwrap();

            let mut response_buf = vec![0u8; 1024];
            let n = tokio::time::timeout(Duration::from_secs(2), client_io.read(&mut response_buf))
                .await
                .expect("server must respond with 400")
                .unwrap();
            let resp_text = String::from_utf8_lossy(&response_buf[..n]);
            assert!(
                resp_text.starts_with("HTTP/1.1 400"),
                "expected 400 Bad Request for malformed/errored body on {transport:?}, got: {resp_text:?}"
            );
            drop(client_io);
            let _ = tokio::time::timeout(Duration::from_secs(2), srv).await;
        }
    }

    /// Upstream: `HttpConnectionDispatcherTests.EndpointsThatRequireConnectionId400WhenNoConnectionIdProvidedForPost` (fact)
    #[tokio::test]
    async fn endpoints_that_require_connection_id400_when_no_connection_id_provided_for_post() {
        let (_mgr, disp, _) = make_dispatcher();
        let opts = HttpConnectionDispatcherOptions::new();
        let resp = disp
            .execute(
                post_req("/hub", None, b"data"),
                &opts,
                Arc::new(ImmediateCompleteHandler),
            )
            .await
            .unwrap();
        assert_eq!(resp.status, 400);
        assert_eq!(
            String::from_utf8_lossy(&resp.body),
            "Connection ID required"
        );
    }

    /// Upstream: `HttpConnectionDispatcherTests.EndPointThatOnlySupportsLongPollingRejectsOtherTransports` (theory)
    #[tokio::test]
    async fn end_point_that_only_supports_long_polling_rejects_other_transports() {
        let mut opts = HttpConnectionDispatcherOptions::new();
        opts.transports = Transports::LONG_POLLING;

        for &(transport, expected_status) in &[
            (TransportKind::LongPolling, 200u16),
            (TransportKind::ServerSentEvents, 404u16),
            (TransportKind::WebSockets, 404u16),
        ] {
            let (mgr, disp, _) = make_dispatcher();
            let conn = mgr.create_connection(1, "/hub");
            let resp = disp
                .execute(
                    transport_req("/hub", transport, Some(&conn.connection_token)),
                    &opts,
                    Arc::new(ImmediateCompleteHandler),
                )
                .await
                .unwrap();
            assert_eq!(resp.status, expected_status, "transport={transport:?}");
        }
    }

    /// Upstream: `HttpConnectionDispatcherTests.EndPointThatOnlySupportsSSERejectsOtherTransports` (theory)
    #[tokio::test]
    async fn end_point_that_only_supports_sse_rejects_other_transports() {
        let mut opts = HttpConnectionDispatcherOptions::new();
        opts.transports = Transports::SERVER_SENT_EVENTS;

        for &(transport, expected_status) in &[
            (TransportKind::ServerSentEvents, 200u16),
            (TransportKind::LongPolling, 404u16),
            (TransportKind::WebSockets, 404u16),
        ] {
            let (mgr, disp, _) = make_dispatcher();
            let conn = mgr.create_connection(1, "/hub");
            let resp = disp
                .execute(
                    transport_req("/hub", transport, Some(&conn.connection_token)),
                    &opts,
                    Arc::new(ImmediateCompleteHandler),
                )
                .await
                .unwrap();
            assert_eq!(resp.status, expected_status, "transport={transport:?}");
        }
    }

    /// Upstream: `HttpConnectionDispatcherTests.EndPointThatOnlySupportsWebSockesRejectsOtherTransports` (theory)
    #[tokio::test]
    async fn end_point_that_only_supports_web_sockes_rejects_other_transports() {
        let mut opts = HttpConnectionDispatcherOptions::new();
        opts.transports = Transports::WEB_SOCKETS;

        for &(transport, expected_status) in &[
            (TransportKind::WebSockets, 200u16),
            (TransportKind::ServerSentEvents, 404u16),
            (TransportKind::LongPolling, 404u16),
        ] {
            let (mgr, disp, _) = make_dispatcher();
            let conn = mgr.create_connection(1, "/hub");
            let resp = disp
                .execute(
                    transport_req("/hub", transport, Some(&conn.connection_token)),
                    &opts,
                    Arc::new(ImmediateCompleteHandler),
                )
                .await
                .unwrap();
            assert_eq!(resp.status, expected_status, "transport={transport:?}");
        }
    }

    /// Upstream: `HttpConnectionDispatcherTests.EndPointThatOnlySupportsWebSocketsAndSSERejectsLongPolling` (theory)
    #[tokio::test]
    async fn end_point_that_only_supports_web_sockets_and_sse_rejects_long_polling() {
        let mut opts = HttpConnectionDispatcherOptions::new();
        opts.transports = Transports::WEB_SOCKETS | Transports::SERVER_SENT_EVENTS;

        for &(transport, expected_status) in &[
            (TransportKind::WebSockets, 200u16),
            (TransportKind::ServerSentEvents, 200u16),
            (TransportKind::LongPolling, 404u16),
        ] {
            let (mgr, disp, _) = make_dispatcher();
            let conn = mgr.create_connection(1, "/hub");
            let resp = disp
                .execute(
                    transport_req("/hub", transport, Some(&conn.connection_token)),
                    &opts,
                    Arc::new(ImmediateCompleteHandler),
                )
                .await
                .unwrap();
            assert_eq!(resp.status, expected_status, "transport={transport:?}");
        }
    }

    /// Upstream: `HttpConnectionDispatcherTests.CompletedEndPointEndsConnection` (fact)
    #[tokio::test]
    async fn completed_end_point_ends_connection() {
        let (mgr, disp, _) = make_dispatcher();
        let opts = HttpConnectionDispatcherOptions::new();
        let conn = mgr.create_connection(1, "/hub");
        let resp = disp
            .execute(
                transport_req(
                    "/hub",
                    TransportKind::ServerSentEvents,
                    Some(&conn.connection_token),
                ),
                &opts,
                Arc::new(ImmediateCompleteHandler),
            )
            .await
            .unwrap();
        assert_eq!(resp.status, 200);
        assert!(mgr.try_get_connection(&conn.connection_token).is_none());
        assert_eq!(conn.status(), HttpConnectionStatus::Disposed);
    }

    /// Upstream: `HttpConnectionDispatcherTests.SynchronousExceptionEndsConnection` (fact)
    #[tokio::test]
    async fn synchronous_exception_ends_connection() {
        let (mgr, disp, _) = make_dispatcher();
        let opts = HttpConnectionDispatcherOptions::new();
        let conn = mgr.create_connection(1, "/hub");
        let resp = disp
            .execute(
                transport_req(
                    "/hub",
                    TransportKind::ServerSentEvents,
                    Some(&conn.connection_token),
                ),
                &opts,
                Arc::new(FailingHandler { message: "boom" }),
            )
            .await
            .unwrap();
        assert_eq!(resp.status, 200);
        assert!(mgr.try_get_connection(&conn.connection_token).is_none());
        assert_eq!(conn.status(), HttpConnectionStatus::Disposed);
        let err = conn.wait_application_done().await.unwrap_err();
        assert!(err.to_string().contains("boom"));
    }

    /// Upstream: `HttpConnectionDispatcherTests.CompletedEndPointEndsLongPollingConnection` (fact)
    #[tokio::test]
    async fn completed_end_point_ends_long_polling_connection() {
        let (mgr, disp, _) = make_dispatcher();
        let opts = HttpConnectionDispatcherOptions::new();
        let conn = mgr.create_connection(1, "/hub");

        let first = disp
            .execute(
                transport_req(
                    "/hub",
                    TransportKind::LongPolling,
                    Some(&conn.connection_token),
                ),
                &opts,
                Arc::new(ImmediateCompleteHandler),
            )
            .await
            .unwrap();
        assert_eq!(first.status, 200);

        let second = disp
            .execute(
                transport_req(
                    "/hub",
                    TransportKind::LongPolling,
                    Some(&conn.connection_token),
                ),
                &opts,
                Arc::new(ImmediateCompleteHandler),
            )
            .await
            .unwrap();
        assert_eq!(second.status, 204);
        assert_no_cache_headers(&second);
        assert!(mgr.try_get_connection(&conn.connection_token).is_none());
    }

    /// Upstream: `HttpConnectionDispatcherTests.Metrics` (fact)
    #[tokio::test]
    async fn metrics() {
        let (mgr, disp, _) = make_dispatcher();
        let opts = HttpConnectionDispatcherOptions::new();
        assert_eq!(mgr.metrics().current_connections, 0);
        assert_eq!(mgr.metrics().total_started, 0);
        assert_eq!(mgr.metrics().total_stopped, 0);

        let conn = mgr.create_connection(1, "/hub");
        let first = disp
            .execute(
                transport_req(
                    "/hub",
                    TransportKind::LongPolling,
                    Some(&conn.connection_token),
                ),
                &opts,
                Arc::new(ImmediateCompleteHandler),
            )
            .await
            .unwrap();
        assert_eq!(first.status, 200);
        assert_eq!(mgr.metrics().current_connections, 1);
        assert_eq!(mgr.metrics().total_started, 1);
        assert_eq!(mgr.metrics().total_stopped, 0);

        let second = disp
            .execute(
                transport_req(
                    "/hub",
                    TransportKind::LongPolling,
                    Some(&conn.connection_token),
                ),
                &opts,
                Arc::new(ImmediateCompleteHandler),
            )
            .await
            .unwrap();
        assert_eq!(second.status, 204);
        assert_eq!(mgr.metrics().current_connections, 0);
        assert_eq!(mgr.metrics().total_started, 1);
        assert_eq!(mgr.metrics().total_stopped, 1);
    }

    /// Upstream: `HttpConnectionDispatcherTests.Metrics_ListenStartAfterConnection_Empty` (fact)
    #[tokio::test]
    async fn metrics_listen_start_after_connection_empty() {
        let (mgr, disp, _) = make_dispatcher();
        let opts = HttpConnectionDispatcherOptions::new();
        let conn = mgr.create_connection(1, "/hub");

        // Removing a connection before any transport starts emits zero start/stop metrics.
        let unstarted = mgr.create_connection(1, "/hub");
        let _ = mgr.dispose_and_remove(&unstarted, false).await;
        assert_eq!(mgr.metrics().total_started, 0);
        assert_eq!(mgr.metrics().total_stopped, 0);

        // Start transport on `conn`, then snapshot after start: no new starts occur on subsequent polls,
        // and stopping decrements back to 0 without underflow.
        let first = disp
            .execute(
                transport_req(
                    "/hub",
                    TransportKind::LongPolling,
                    Some(&conn.connection_token),
                ),
                &opts,
                Arc::new(ImmediateCompleteHandler),
            )
            .await
            .unwrap();
        assert_eq!(first.status, 200);
        let after_start = mgr.metrics();
        assert_eq!(after_start.total_started, 1);

        let second = disp
            .execute(
                transport_req(
                    "/hub",
                    TransportKind::LongPolling,
                    Some(&conn.connection_token),
                ),
                &opts,
                Arc::new(ImmediateCompleteHandler),
            )
            .await
            .unwrap();
        assert_eq!(second.status, 204);
        assert_eq!(mgr.metrics().total_started, after_start.total_started);
        assert_eq!(mgr.metrics().current_connections, 0);
    }

    /// Upstream: `HttpConnectionDispatcherTests.LongPollingTimeoutSets200StatusCode` (fact)
    #[tokio::test]
    async fn long_polling_timeout_sets200_status_code() {
        let (mgr, disp, _) = make_dispatcher();
        let mut opts = HttpConnectionDispatcherOptions::new();
        opts.long_polling.poll_timeout = Duration::from_millis(25);
        let conn = mgr.create_connection(1, "/hub");
        let handler = HoldUntilNotifyHandler::new();

        let first = disp
            .execute(
                transport_req(
                    "/hub",
                    TransportKind::LongPolling,
                    Some(&conn.connection_token),
                ),
                &opts,
                handler.clone(),
            )
            .await
            .unwrap();
        assert_eq!(first.status, 200);

        // Second poll times out with 200 OK and empty body (NOT 204).
        let poll = disp
            .execute(
                transport_req(
                    "/hub",
                    TransportKind::LongPolling,
                    Some(&conn.connection_token),
                ),
                &opts,
                handler.clone(),
            )
            .await
            .unwrap();
        assert_eq!(poll.status, 200);
        assert!(poll.body.is_empty());
        assert_no_cache_headers(&poll);
        assert_eq!(conn.status(), HttpConnectionStatus::Inactive);

        let _ = mgr.dispose_and_remove(&conn, false).await;
    }

    /// Upstream: `HttpConnectionDispatcherTests.LongPollingConnectionClosesWhenSendTimeoutReached` (fact)
    #[tokio::test]
    async fn long_polling_connection_closes_when_send_timeout_reached() {
        let (mgr, disp, clock) = make_dispatcher();
        let mut opts = HttpConnectionDispatcherOptions::new();
        opts.transport_send_timeout = Duration::from_millis(50);
        let conn = mgr.create_connection_with_options(1, "/hub", &opts, false, None, false);
        let handler = HoldUntilNotifyHandler::new();

        let init = disp
            .execute(
                transport_req(
                    "/hub",
                    TransportKind::LongPolling,
                    Some(&conn.connection_token),
                ),
                &opts,
                handler.clone(),
            )
            .await
            .unwrap();
        assert_eq!(init.status, 200);

        let send_token = conn.start_send_cancellation(clock.now_epoch_ms());
        assert!(!send_token.is_cancelled());
        clock.advance_ms(100);
        mgr.scan().await.unwrap();
        assert!(
            send_token.is_cancelled(),
            "heartbeat scan must cancel LongPolling send token past transport_send_timeout"
        );

        let _ = mgr.dispose_and_remove(&conn, false).await;
    }

    /// Upstream: `HttpConnectionDispatcherTests.SSEConnectionClosesWhenSendTimeoutReached` (fact)
    #[tokio::test]
    async fn sse_connection_closes_when_send_timeout_reached() {
        let (mgr, _disp, clock) = make_dispatcher();
        let mut opts = HttpConnectionDispatcherOptions::new();
        opts.transport_send_timeout = Duration::from_millis(50);
        let conn = mgr.create_connection_with_options(1, "/hub", &opts, false, None, false);
        conn.set_transport_type(TransportKind::ServerSentEvents);
        conn.set_status(HttpConnectionStatus::Active);

        let send_token = conn.start_send_cancellation(clock.now_epoch_ms());
        assert!(!send_token.is_cancelled());
        clock.advance_ms(100);
        mgr.scan().await.unwrap();
        assert!(
            send_token.is_cancelled(),
            "heartbeat scan must cancel SSE send token past transport_send_timeout"
        );
    }

    // -------------------------------------------------------------------------
    // Tests 59..116: Send/close timeouts, concurrency, DELETE, stateful reconnect,
    //                backpressure, services, activity, auth expiration, timeouts
    // -------------------------------------------------------------------------

    /// Upstream: `HttpConnectionDispatcherTests.WebSocketConnectionClosesWhenSendTimeoutReached` (fact)
    #[tokio::test]
    async fn web_socket_connection_closes_when_send_timeout_reached() {
        let (mgr, _disp, clock) = make_dispatcher();
        let mut opts = HttpConnectionDispatcherOptions::new();
        opts.transport_send_timeout = Duration::from_millis(50);
        let conn = mgr.create_connection_with_options(1, "/hub", &opts, false, None, false);
        conn.set_transport_type(TransportKind::WebSockets);
        conn.set_status(HttpConnectionStatus::Active);

        let send_token = conn.start_send_cancellation(clock.now_epoch_ms());
        assert!(!send_token.is_cancelled());
        clock.advance_ms(100);
        mgr.scan().await.unwrap();
        assert!(
            send_token.is_cancelled(),
            "heartbeat scan must cancel WebSocket send token past transport_send_timeout"
        );
    }

    /// Upstream: `HttpConnectionDispatcherTests.WebSocketTransportTimesOutWhenCloseFrameNotReceived` (fact)
    #[tokio::test]
    async fn web_socket_transport_times_out_when_close_frame_not_received() {
        let (mgr, _disp, _) = make_dispatcher();
        let mut opts = HttpConnectionDispatcherOptions::new();
        opts.web_sockets.close_timeout = Duration::from_millis(60);
        let conn = mgr.create_connection_with_options(1, "/hub", &opts, false, None, false);

        let (client_io, server_io) = tokio::io::duplex(16 * 1024);
        let client_builder = ClientBuilder::new().uri("ws://localhost/hub").unwrap();
        let server_builder = ServerBuilder::new();
        let ((_client_ws, _), (_req, server_ws)) = tokio::try_join!(
            client_builder.connect_on(client_io),
            server_builder.accept(server_io)
        )
        .unwrap();

        let _ = conn.ensure_application_started(Arc::new(ImmediateCompleteHandler));
        let transport = WebSocketsTransport::new(opts.web_sockets.clone());

        // Client never reads or replies with a Close frame -> server times out after close_timeout.
        let started = std::time::Instant::now();
        let graceful = transport
            .run_stream(server_ws, conn.clone(), CancellationToken::none())
            .await
            .unwrap();
        assert!(
            !graceful,
            "must time out ungracefully when client never sends Close"
        );
        assert!(started.elapsed() >= Duration::from_millis(45));
    }

    /// Upstream: `HttpConnectionDispatcherTests.RequestToActiveConnectionId409ForStreamingTransports` (theory)
    #[tokio::test]
    async fn request_to_active_connection_id409_for_streaming_transports() {
        for transport in [TransportKind::ServerSentEvents, TransportKind::WebSockets] {
            let (mgr, disp, _) = make_dispatcher();
            let opts = HttpConnectionDispatcherOptions::new();
            let conn = mgr.create_connection(1, "/hub");
            let handler = HoldUntilNotifyHandler::new();

            let disp_first = HttpConnectionDispatcher::new(mgr.clone());
            let tok = conn.connection_token.clone();
            let h1 = handler.clone();
            let first_task = tokio::spawn(async move {
                disp_first
                    .execute(
                        transport_req("/hub", transport, Some(&tok)),
                        &HttpConnectionDispatcherOptions::new(),
                        h1,
                    )
                    .await
                    .unwrap()
            });

            handler.wait_started().await;

            // Second concurrent GET for an active non-reconnectable streaming transport must return 409.
            let second = disp
                .execute(
                    transport_req("/hub", transport, Some(&conn.connection_token)),
                    &opts,
                    handler.clone(),
                )
                .await
                .unwrap();
            assert_eq!(
                second.status, 409,
                "active {transport:?} must return 409 Conflict"
            );

            handler.release();
            let first = tokio::time::timeout(Duration::from_secs(2), first_task)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(first.status, 200);
        }
    }

    /// Upstream: `HttpConnectionDispatcherTests.RequestToActiveConnectionIdKillsPreviousConnectionLongPolling` (fact)
    #[tokio::test]
    async fn request_to_active_connection_id_kills_previous_connection_long_polling() {
        let (mgr, disp, _) = make_dispatcher();
        let mut opts = HttpConnectionDispatcherOptions::new();
        opts.long_polling.poll_timeout = Duration::from_secs(5);
        let conn = mgr.create_connection(1, "/hub");
        let handler = HoldUntilNotifyHandler::new();

        // Prime initial poll (returns 200 immediately).
        let init = disp
            .execute(
                transport_req(
                    "/hub",
                    TransportKind::LongPolling,
                    Some(&conn.connection_token),
                ),
                &opts,
                handler.clone(),
            )
            .await
            .unwrap();
        assert_eq!(init.status, 200);

        // Start poll 1 (blocks waiting for outbound data).
        let disp1 = HttpConnectionDispatcher::new(mgr.clone());
        let tok1 = conn.connection_token.clone();
        let opts1 = opts.clone();
        let h1 = handler.clone();
        let poll1 = tokio::spawn(async move {
            disp1
                .execute(
                    transport_req("/hub", TransportKind::LongPolling, Some(&tok1)),
                    &opts1,
                    h1,
                )
                .await
                .unwrap()
        });

        // Wait until poll 1 is active.
        for _ in 0..50 {
            if conn.status() == HttpConnectionStatus::Active {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert_eq!(conn.status(), HttpConnectionStatus::Active);

        // Start poll 2 — must cancel poll 1 with 204 and take over as Active.
        let disp2 = HttpConnectionDispatcher::new(mgr.clone());
        let tok2 = conn.connection_token.clone();
        let opts2 = opts.clone();
        let h2 = handler.clone();
        let poll2 = tokio::spawn(async move {
            disp2
                .execute(
                    transport_req("/hub", TransportKind::LongPolling, Some(&tok2)),
                    &opts2,
                    h2,
                )
                .await
                .unwrap()
        });

        let resp1 = tokio::time::timeout(Duration::from_secs(2), poll1)
            .await
            .expect("poll1 must finish when superseded")
            .unwrap();
        assert_eq!(resp1.status, 204);
        assert_no_cache_headers(&resp1);

        // Poll 2 should now be active and waiting.
        for _ in 0..50 {
            if conn.status() == HttpConnectionStatus::Active {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert_eq!(conn.status(), HttpConnectionStatus::Active);
        assert!(!poll2.is_finished());

        mgr.close_connections().await.unwrap();
        let resp2 = tokio::time::timeout(Duration::from_secs(2), poll2)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(resp2.status, 204);
    }

    /// Upstream: `HttpConnectionDispatcherTests.MultipleRequestsToActiveConnectionId409ForLongPolling` (fact)
    #[tokio::test]
    async fn multiple_requests_to_active_connection_id409_for_long_polling() {
        let (mgr, disp, _) = make_dispatcher();
        let mut opts = HttpConnectionDispatcherOptions::new();
        opts.long_polling.poll_timeout = Duration::from_secs(5);
        let conn = mgr.create_connection(1, "/hub");
        let handler = HoldUntilNotifyHandler::new();

        // Prime initial poll.
        let init = disp
            .execute(
                transport_req(
                    "/hub",
                    TransportKind::LongPolling,
                    Some(&conn.connection_token),
                ),
                &opts,
                handler.clone(),
            )
            .await
            .unwrap();
        assert_eq!(init.status, 200);

        // Hold a synthetic previous poll guard so both incoming polls wait for it together.
        let (_prev_cancel, prev_guard) = conn.register_active_poll();

        let d1 = HttpConnectionDispatcher::new(mgr.clone());
        let d2 = HttpConnectionDispatcher::new(mgr.clone());
        let tok = conn.connection_token.clone();
        let o1 = opts.clone();
        let o2 = opts.clone();
        let h1 = handler.clone();
        let h2 = handler.clone();

        let req1 = tokio::spawn(async move {
            d1.execute(
                transport_req("/hub", TransportKind::LongPolling, Some(&tok)),
                &o1,
                h1,
            )
            .await
            .unwrap()
        });
        let tok2 = conn.connection_token.clone();
        let req2 = tokio::spawn(async move {
            d2.execute(
                transport_req("/hub", TransportKind::LongPolling, Some(&tok2)),
                &o2,
                h2,
            )
            .await
            .unwrap()
        });

        tokio::time::sleep(Duration::from_millis(20)).await;
        assert!(!req1.is_finished());
        assert!(!req2.is_finished());

        // Release previous poll: one incoming poll wins Active, the other receives 409 Conflict.
        drop(prev_guard);

        let mut req1 = req1;
        let mut req2 = req2;
        let first_resp = tokio::select! {
            r = &mut req1 => {
                let r = r.unwrap();
                assert_eq!(r.status, 409);
                assert_no_cache_headers(&r);
                assert!(!req2.is_finished());
                mgr.close_connections().await.unwrap();
                let r2 = tokio::time::timeout(Duration::from_secs(2), req2).await.unwrap().unwrap();
                assert_eq!(r2.status, 204);
                r
            }
            r = &mut req2 => {
                let r = r.unwrap();
                assert_eq!(r.status, 409);
                assert_no_cache_headers(&r);
                assert!(!req1.is_finished());
                mgr.close_connections().await.unwrap();
                let r1 = tokio::time::timeout(Duration::from_secs(2), req1).await.unwrap().unwrap();
                assert_eq!(r1.status, 204);
                r
            }
        };
        assert_eq!(first_resp.status, 409);
    }

    /// Upstream: `HttpConnectionDispatcherTests.RequestToDisposedConnectionIdReturns404` (theory)
    #[tokio::test]
    async fn request_to_disposed_connection_id_returns404() {
        for transport in [
            TransportKind::LongPolling,
            TransportKind::ServerSentEvents,
            TransportKind::WebSockets,
        ] {
            let (mgr, disp, _) = make_dispatcher();
            let opts = HttpConnectionDispatcherOptions::new();
            let conn = mgr.create_connection(1, "/hub");
            conn.set_status(HttpConnectionStatus::Disposed);

            let resp = disp
                .execute(
                    transport_req("/hub", transport, Some(&conn.connection_token)),
                    &opts,
                    Arc::new(ImmediateCompleteHandler),
                )
                .await
                .unwrap();
            assert_eq!(resp.status, 404);
            if transport == TransportKind::LongPolling {
                assert_no_cache_headers(&resp);
            }
        }
    }

    /// Upstream: `HttpConnectionDispatcherTests.ConnectionStateSetToInactiveAfterPoll` (fact)
    #[tokio::test]
    async fn connection_state_set_to_inactive_after_poll() {
        let (mgr, disp, _) = make_dispatcher();
        let mut opts = HttpConnectionDispatcherOptions::new();
        opts.long_polling.poll_timeout = Duration::from_millis(20);
        let conn = mgr.create_connection(1, "/hub");
        let handler = HoldUntilNotifyHandler::new();

        let first = disp
            .execute(
                transport_req(
                    "/hub",
                    TransportKind::LongPolling,
                    Some(&conn.connection_token),
                ),
                &opts,
                handler.clone(),
            )
            .await
            .unwrap();
        assert_eq!(first.status, 200);
        assert_eq!(conn.status(), HttpConnectionStatus::Inactive);

        // Poll with timeout returns 200 and leaves connection Inactive.
        let second = disp
            .execute(
                transport_req(
                    "/hub",
                    TransportKind::LongPolling,
                    Some(&conn.connection_token),
                ),
                &opts,
                handler.clone(),
            )
            .await
            .unwrap();
        assert_eq!(second.status, 200);
        assert_eq!(conn.status(), HttpConnectionStatus::Inactive);

        let _ = mgr.dispose_and_remove(&conn, false).await;
    }

    /// Upstream: `HttpConnectionDispatcherTests.BlockingConnectionWorksWithStreamingConnections` (fact)
    #[tokio::test]
    async fn blocking_connection_works_with_streaming_connections() {
        let (mgr, _disp, _) = make_dispatcher();
        let conn = mgr.create_connection(1, "/hub");
        let handler = HoldUntilNotifyHandler::new();

        let d = HttpConnectionDispatcher::new(mgr.clone());
        let tok = conn.connection_token.clone();
        let h = handler.clone();
        let task = tokio::spawn(async move {
            d.execute(
                transport_req("/hub", TransportKind::ServerSentEvents, Some(&tok)),
                &HttpConnectionDispatcherOptions::new(),
                h,
            )
            .await
            .unwrap()
        });

        handler.wait_started().await;
        assert_eq!(conn.status(), HttpConnectionStatus::Active);

        conn.outbound_sink()
            .send_frame(RawFrame::Text("hello-sse".into()))
            .await
            .unwrap();
        handler.release();

        let resp = tokio::time::timeout(Duration::from_secs(2), task)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(resp.status, 200);
        let body = String::from_utf8(resp.body).unwrap();
        assert!(body.contains("data: hello-sse\r\n\r\n"), "body={body:?}");
    }

    /// Upstream: `HttpConnectionDispatcherTests.BlockingConnectionWorksWithLongPollingConnection` (fact)
    #[tokio::test]
    async fn blocking_connection_works_with_long_polling_connection() {
        let (mgr, disp, _) = make_dispatcher();
        let opts = HttpConnectionDispatcherOptions::new();
        let conn = mgr.create_connection(1, "/hub");
        let handler = HoldUntilNotifyHandler::new();

        // First poll returns immediately even while handler blocks!
        let init = tokio::time::timeout(
            Duration::from_secs(1),
            disp.execute(
                transport_req(
                    "/hub",
                    TransportKind::LongPolling,
                    Some(&conn.connection_token),
                ),
                &opts,
                handler.clone(),
            ),
        )
        .await
        .expect("initial LP poll must not block on handler")
        .unwrap();
        assert_eq!(init.status, 200);
        handler.wait_started().await;

        // App sends a message and poll delivers it while handler continues blocking.
        conn.outbound_sink()
            .send_frame(RawFrame::Text("lp-msg".into()))
            .await
            .unwrap();
        let poll = disp
            .execute(
                transport_req(
                    "/hub",
                    TransportKind::LongPolling,
                    Some(&conn.connection_token),
                ),
                &opts,
                handler.clone(),
            )
            .await
            .unwrap();
        assert_eq!(poll.status, 200);
        assert_eq!(poll.body, b"lp-msg");

        let _ = mgr.dispose_and_remove(&conn, false).await;
    }

    /// Upstream: `HttpConnectionDispatcherTests.AttemptingToPollWhileAlreadyPollingReplacesTheCurrentPoll` (fact)
    #[tokio::test]
    async fn attempting_to_poll_while_already_polling_replaces_the_current_poll() {
        let (mgr, disp, _) = make_dispatcher();
        let mut opts = HttpConnectionDispatcherOptions::new();
        opts.long_polling.poll_timeout = Duration::from_secs(5);
        let conn = mgr.create_connection(1, "/hub");
        let handler = HoldUntilNotifyHandler::new();

        let init = disp
            .execute(
                transport_req(
                    "/hub",
                    TransportKind::LongPolling,
                    Some(&conn.connection_token),
                ),
                &opts,
                handler.clone(),
            )
            .await
            .unwrap();
        assert_eq!(init.status, 200);

        let d1 = HttpConnectionDispatcher::new(mgr.clone());
        let tok1 = conn.connection_token.clone();
        let o1 = opts.clone();
        let h1 = handler.clone();
        let poll1 = tokio::spawn(async move {
            d1.execute(
                transport_req("/hub", TransportKind::LongPolling, Some(&tok1)),
                &o1,
                h1,
            )
            .await
            .unwrap()
        });

        for _ in 0..50 {
            if conn.status() == HttpConnectionStatus::Active {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }

        let d2 = HttpConnectionDispatcher::new(mgr.clone());
        let tok2 = conn.connection_token.clone();
        let o2 = opts.clone();
        let h2 = handler.clone();
        let poll2 = tokio::spawn(async move {
            d2.execute(
                transport_req("/hub", TransportKind::LongPolling, Some(&tok2)),
                &o2,
                h2,
            )
            .await
            .unwrap()
        });

        // Poll 1 finishes with 204 and empty body.
        let r1 = tokio::time::timeout(Duration::from_secs(2), poll1)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(r1.status, 204);
        assert!(r1.body.is_empty());
        assert_no_cache_headers(&r1);

        // Deliver a message from the app -> Poll 2 receives it with 200 OK.
        conn.outbound_sink()
            .send_frame(RawFrame::Text("Hello, World".into()))
            .await
            .unwrap();
        let r2 = tokio::time::timeout(Duration::from_secs(2), poll2)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(r2.status, 200);
        assert_eq!(r2.body, b"Hello, World");
        assert_no_cache_headers(&r2);

        let _ = mgr.dispose_and_remove(&conn, false).await;
    }

    /// Upstream: `HttpConnectionDispatcherTests.TransferModeSet` (theory)
    #[tokio::test]
    async fn transfer_mode_set() {
        for &(transport, expected_formats) in &[
            (
                TransportKind::LongPolling,
                &[TransferFormat::Text, TransferFormat::Binary][..],
            ),
            (TransportKind::ServerSentEvents, &[TransferFormat::Text][..]),
            (
                TransportKind::WebSockets,
                &[TransferFormat::Text, TransferFormat::Binary][..],
            ),
        ] {
            let (mgr, disp, _) = make_dispatcher();
            let opts = HttpConnectionDispatcherOptions::new();
            let conn = mgr.create_connection(1, "/hub");
            let resp = disp
                .execute(
                    transport_req("/hub", transport, Some(&conn.connection_token)),
                    &opts,
                    Arc::new(ImmediateCompleteHandler),
                )
                .await
                .unwrap();
            assert_eq!(resp.status, 200);
            assert_eq!(conn.supported_formats(), expected_formats);
        }
    }

    /// Upstream: `HttpConnectionDispatcherTests.LongPollingKeepsWindowsPrincipalAndIdentityBetweenRequests` (fact)
    #[tokio::test]
    async fn long_polling_keeps_windows_principal_and_identity_between_requests() {
        let (mgr, disp, _) = make_dispatcher();
        let opts = HttpConnectionDispatcherOptions::new();
        let win_user = ClaimsPrincipal::windows("CONTOSO\\alice");
        let conn = mgr.create_connection(1, "/hub");
        let handler = HoldUntilNotifyHandler::new();

        let mut req1 = transport_req(
            "/hub",
            TransportKind::LongPolling,
            Some(&conn.connection_token),
        );
        req1.user = Some(win_user.clone());
        let r1 = disp.execute(req1, &opts, handler.clone()).await.unwrap();
        assert_eq!(r1.status, 200);

        let stored = conn
            .user()
            .expect("Windows principal must be kept on connection");
        assert!(stored.is_windows());
        assert_eq!(stored.name(), Some("CONTOSO\\alice"));

        // Second poll with same Windows user preserves Windows identity without error.
        conn.outbound_sink()
            .send_frame(RawFrame::Text("ok".into()))
            .await
            .unwrap();
        let mut req2 = transport_req(
            "/hub",
            TransportKind::LongPolling,
            Some(&conn.connection_token),
        );
        req2.user = Some(win_user);
        let r2 = disp.execute(req2, &opts, handler.clone()).await.unwrap();
        assert_eq!(r2.status, 200);
        assert!(conn.user().unwrap().is_windows());

        let _ = mgr.dispose_and_remove(&conn, false).await;
    }

    /// Upstream: `HttpConnectionDispatcherTests.LongPollingKeepsWindowsIdentityWithoutWindowsPrincipalBetweenRequests` (fact)
    #[tokio::test]
    async fn long_polling_keeps_windows_identity_without_windows_principal_between_requests() {
        let (mgr, disp, _) = make_dispatcher();
        let opts = HttpConnectionDispatcherOptions::new();
        // ClaimsPrincipal wrapping a Windows ClaimsIdentity alongside a secondary claim.
        let mut win_identity =
            ClaimsIdentity::named("CONTOSO\\bob", "Negotiate", IdentityKind::Windows);
        win_identity.claims.push(Claim::new("role", "ops"));
        let principal = ClaimsPrincipal {
            identities: vec![win_identity],
            expires_utc_ms: None,
            authentication_scheme: Some("Negotiate".into()),
        };

        let conn = mgr.create_connection(1, "/hub");
        let handler = HoldUntilNotifyHandler::new();

        let mut req1 = transport_req(
            "/hub",
            TransportKind::LongPolling,
            Some(&conn.connection_token),
        );
        req1.user = Some(principal.clone());
        let r1 = disp.execute(req1, &opts, handler.clone()).await.unwrap();
        assert_eq!(r1.status, 200);
        assert!(conn.has_windows_identity_user());

        // Subsequent poll retains the Windows identity cleanly.
        conn.outbound_sink()
            .send_frame(RawFrame::Text("ping".into()))
            .await
            .unwrap();
        let mut req2 = transport_req(
            "/hub",
            TransportKind::LongPolling,
            Some(&conn.connection_token),
        );
        req2.user = Some(principal);
        let r2 = disp.execute(req2, &opts, handler.clone()).await.unwrap();
        assert_eq!(r2.status, 200);
        assert!(conn.has_windows_identity_user());
        assert_eq!(conn.user().unwrap().name(), Some("CONTOSO\\bob"));

        let _ = mgr.dispose_and_remove(&conn, false).await;
    }

    /// Upstream: `HttpConnectionDispatcherTests.WindowsIdentityNotClosed` (theory)
    #[tokio::test]
    async fn windows_identity_not_closed() {
        for transport in [
            TransportKind::LongPolling,
            TransportKind::ServerSentEvents,
            TransportKind::WebSockets,
        ] {
            let (mgr, disp, _) = make_dispatcher();
            let mut opts = HttpConnectionDispatcherOptions::new();
            opts.close_on_authentication_expiration = true;
            let mut win_user = ClaimsPrincipal::windows("CONTOSO\\alice");
            win_user.expires_utc_ms = Some(15_000);

            let conn = mgr.create_connection_with_options(1, "/hub", &opts, false, None, false);
            let mut req = transport_req("/hub", transport, Some(&conn.connection_token));
            req.user = Some(win_user);
            req.has_authenticate_result = true;

            let resp = disp
                .execute(req, &opts, Arc::new(ImmediateCompleteHandler))
                .await
                .unwrap();
            assert_eq!(resp.status, 200);
            // Windows identities must NEVER have an auth expiration set or be closed by auth expiry.
            assert_eq!(conn.authentication_expiration_ms(), None);
            assert!(!conn.connection_closed_requested().is_cancelled());
        }
    }

    /// Upstream: `HttpConnectionDispatcherTests.SetsInherentKeepAliveFeatureOnFirstLongPollingRequest` (fact)
    #[tokio::test]
    async fn sets_inherent_keep_alive_feature_on_first_long_polling_request() {
        let (mgr, disp, _) = make_dispatcher();
        let opts = HttpConnectionDispatcherOptions::new();
        let conn = mgr.create_connection(1, "/hub");
        assert!(conn.features().get::<InherentKeepAliveFeature>().is_none());

        let resp = disp
            .execute(
                transport_req(
                    "/hub",
                    TransportKind::LongPolling,
                    Some(&conn.connection_token),
                ),
                &opts,
                Arc::new(ImmediateCompleteHandler),
            )
            .await
            .unwrap();
        assert_eq!(resp.status, 200);
        let ka = conn
            .features()
            .get::<InherentKeepAliveFeature>()
            .expect("InherentKeepAliveFeature must be set on first LP request");
        assert!(ka.has_inherent_keep_alive);
    }

    /// Upstream: `HttpConnectionDispatcherTests.DeleteEndpointRejectsRequestToTerminateNonLongPollingTransport` (theory)
    #[tokio::test]
    async fn delete_endpoint_rejects_request_to_terminate_non_long_polling_transport() {
        for transport in [TransportKind::ServerSentEvents, TransportKind::WebSockets] {
            let (mgr, disp, _) = make_dispatcher();
            let opts = HttpConnectionDispatcherOptions::new();
            let conn = mgr.create_connection(1, "/hub");
            conn.set_transport_type(transport);

            let resp = disp
                .execute(
                    delete_req("/hub", &conn.connection_token),
                    &opts,
                    Arc::new(ImmediateCompleteHandler),
                )
                .await
                .unwrap();
            assert_eq!(resp.status, 400);
            assert!(String::from_utf8_lossy(&resp.body).contains("Cannot terminate"));
            assert!(mgr.try_get_connection(&conn.connection_token).is_some());
        }
    }

    /// Upstream: `HttpConnectionDispatcherTests.DeleteEndpointGracefullyTerminatesLongPolling` (fact)
    #[tokio::test]
    async fn delete_endpoint_gracefully_terminates_long_polling() {
        let (mgr, disp, _) = make_dispatcher();
        let mut opts = HttpConnectionDispatcherOptions::new();
        opts.long_polling.poll_timeout = Duration::from_secs(5);
        let conn = mgr.create_connection(1, "/hub");
        let handler = HoldUntilNotifyHandler::new();

        let init = disp
            .execute(
                transport_req(
                    "/hub",
                    TransportKind::LongPolling,
                    Some(&conn.connection_token),
                ),
                &opts,
                handler.clone(),
            )
            .await
            .unwrap();
        assert_eq!(init.status, 200);

        let d_poll = HttpConnectionDispatcher::new(mgr.clone());
        let tok = conn.connection_token.clone();
        let o_poll = opts.clone();
        let h_poll = handler.clone();
        let poll_task = tokio::spawn(async move {
            d_poll
                .execute(
                    transport_req("/hub", TransportKind::LongPolling, Some(&tok)),
                    &o_poll,
                    h_poll,
                )
                .await
                .unwrap()
        });

        for _ in 0..50 {
            if conn.status() == HttpConnectionStatus::Active {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }

        let del = disp
            .execute(
                delete_req("/hub", &conn.connection_token),
                &opts,
                handler.clone(),
            )
            .await
            .unwrap();
        assert_eq!(del.status, 202);

        let poll_resp = tokio::time::timeout(Duration::from_secs(2), poll_task)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(poll_resp.status, 204);

        for _ in 0..50 {
            if mgr.try_get_connection(&conn.connection_token).is_none() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(mgr.try_get_connection(&conn.connection_token).is_none());
        assert_eq!(conn.status(), HttpConnectionStatus::Disposed);
    }

    /// Upstream: `HttpConnectionDispatcherTests.DeleteEndpointGracefullyTerminatesLongPollingEvenWhenBetweenPolls` (fact)
    #[tokio::test]
    async fn delete_endpoint_gracefully_terminates_long_polling_even_when_between_polls() {
        let (mgr, disp, _) = make_dispatcher();
        let opts = HttpConnectionDispatcherOptions::new();
        let conn = mgr.create_connection(1, "/hub");
        let handler = HoldUntilNotifyHandler::new();

        let init = disp
            .execute(
                transport_req(
                    "/hub",
                    TransportKind::LongPolling,
                    Some(&conn.connection_token),
                ),
                &opts,
                handler.clone(),
            )
            .await
            .unwrap();
        assert_eq!(init.status, 200);
        assert_eq!(conn.status(), HttpConnectionStatus::Inactive);

        // DELETE arrives between polls (no active GET poll).
        let del = disp
            .execute(
                delete_req("/hub", &conn.connection_token),
                &opts,
                handler.clone(),
            )
            .await
            .unwrap();
        assert_eq!(del.status, 202);

        for _ in 0..50 {
            if mgr.try_get_connection(&conn.connection_token).is_none() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(mgr.try_get_connection(&conn.connection_token).is_none());
        assert_eq!(conn.status(), HttpConnectionStatus::Disposed);
    }

    /// Upstream: `HttpConnectionDispatcherTests.DeleteEndpointTerminatesLongPollingWithHangingApplication` (fact)
    #[tokio::test]
    async fn delete_endpoint_terminates_long_polling_with_hanging_application() {
        let (mgr, disp, _) = make_dispatcher();
        let opts = HttpConnectionDispatcherOptions::new();
        let conn = mgr.create_connection(1, "/hub");
        let handler = HoldUntilNotifyHandler::new();

        let init = disp
            .execute(
                transport_req(
                    "/hub",
                    TransportKind::LongPolling,
                    Some(&conn.connection_token),
                ),
                &opts,
                handler.clone(),
            )
            .await
            .unwrap();
        assert_eq!(init.status, 200);
        handler.wait_started().await;

        // Handler is hanging (release is never notified); DELETE must abort & dispose it.
        let del = disp
            .execute(
                delete_req("/hub", &conn.connection_token),
                &opts,
                handler.clone(),
            )
            .await
            .unwrap();
        assert_eq!(del.status, 202);

        for _ in 0..50 {
            if handler.finished.load(Ordering::SeqCst)
                && mgr.try_get_connection(&conn.connection_token).is_none()
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(handler.aborted_observed.load(Ordering::SeqCst));
        assert!(handler.finished.load(Ordering::SeqCst));
        assert!(mgr.try_get_connection(&conn.connection_token).is_none());
    }

    /// Upstream: `HttpConnectionDispatcherTests.PollCanReceiveFinalMessageAfterAppCompletes` (fact)
    #[tokio::test]
    async fn poll_can_receive_final_message_after_app_completes() {
        let (mgr, disp, _) = make_dispatcher();
        let opts = HttpConnectionDispatcherOptions::new();
        let conn = mgr.create_connection(1, "/hub");
        let handler = Arc::new(FinalMessageAndCompleteHandler {
            message: b"final-goodbye".to_vec(),
        });

        let init = disp
            .execute(
                transport_req(
                    "/hub",
                    TransportKind::LongPolling,
                    Some(&conn.connection_token),
                ),
                &opts,
                handler.clone(),
            )
            .await
            .unwrap();
        assert_eq!(init.status, 200);

        // Wait until the application has written its final message and completed.
        conn.wait_application_done().await.unwrap();
        assert!(conn.is_application_completed());

        // Next poll MUST still receive the buffered final message with 200 OK.
        let poll_final = disp
            .execute(
                transport_req(
                    "/hub",
                    TransportKind::LongPolling,
                    Some(&conn.connection_token),
                ),
                &opts,
                handler.clone(),
            )
            .await
            .unwrap();
        assert_eq!(poll_final.status, 200);
        assert_eq!(poll_final.body, b"final-goodbye");

        // Subsequent poll now observes EOF and returns 204 and removes connection.
        let poll_eof = disp
            .execute(
                transport_req(
                    "/hub",
                    TransportKind::LongPolling,
                    Some(&conn.connection_token),
                ),
                &opts,
                handler,
            )
            .await
            .unwrap();
        assert_eq!(poll_eof.status, 204);
        assert!(mgr.try_get_connection(&conn.connection_token).is_none());
    }

    /// Upstream: `HttpConnectionDispatcherTests.NegotiateDoesNotReturnWebSocketsWhenNotAvailable` (fact)
    #[tokio::test]
    async fn negotiate_does_not_return_web_sockets_when_not_available() {
        let (_mgr, disp, _) = make_dispatcher();
        let mut opts = HttpConnectionDispatcherOptions::new();
        opts.websockets_supported = false;

        let resp = disp
            .execute_negotiate(negotiate_req("/hub", Some("1")), &opts)
            .await
            .unwrap();
        assert_eq!(resp.status, 200);
        let NegotiatePayload::V1(avail) = decode_negotiate(&resp) else {
            panic!("expected V1");
        };
        assert!(
            avail
                .available_transports
                .iter()
                .all(|t| t.transport != "WebSockets"),
            "WebSockets must be excluded when websockets_supported == false"
        );
    }

    /// Upstream: `HttpConnectionDispatcherTests.NegotiateDoesNotReturnUseStatefulReconnectWhenNotEnabledOnServer` (fact)
    #[tokio::test]
    async fn negotiate_does_not_return_use_stateful_reconnect_when_not_enabled_on_server() {
        let (_mgr, disp, _) = make_dispatcher();
        let mut opts = HttpConnectionDispatcherOptions::new();
        opts.allow_stateful_reconnects = false;
        let mut req = negotiate_req("/hub", Some("1"));
        req.query
            .insert("useStatefulReconnect".into(), "true".into());

        let resp = disp.execute_negotiate(req, &opts).await.unwrap();
        assert_eq!(resp.status, 200);
        let NegotiatePayload::V1(avail) = decode_negotiate(&resp) else {
            panic!("expected V1");
        };
        assert!(!avail.use_stateful_reconnect);
    }

    /// Upstream: `HttpConnectionDispatcherTests.NegotiateDoesNotReturnUseStatefulReconnectWhenEnabledOnServerButNotRequestedByClient` (fact)
    #[tokio::test]
    async fn negotiate_does_not_return_use_stateful_reconnect_when_enabled_on_server_but_not_requested_by_client(
    ) {
        let (_mgr, disp, _) = make_dispatcher();
        let mut opts = HttpConnectionDispatcherOptions::new();
        opts.allow_stateful_reconnects = true;
        let req = negotiate_req("/hub", Some("1")); // no useStatefulReconnect query param

        let resp = disp.execute_negotiate(req, &opts).await.unwrap();
        assert_eq!(resp.status, 200);
        let NegotiatePayload::V1(avail) = decode_negotiate(&resp) else {
            panic!("expected V1");
        };
        assert!(!avail.use_stateful_reconnect);
    }

    /// Upstream: `HttpConnectionDispatcherTests.NegotiateReturnsUseStatefulReconnectWhenEnabledOnServerAndRequestedByClient` (fact)
    #[tokio::test]
    async fn negotiate_returns_use_stateful_reconnect_when_enabled_on_server_and_requested_by_client(
    ) {
        let (_mgr, disp, _) = make_dispatcher();
        let mut opts = HttpConnectionDispatcherOptions::new();
        opts.allow_stateful_reconnects = true;
        let mut req = negotiate_req("/hub", Some("1"));
        req.query
            .insert("useStatefulReconnect".into(), "true".into());

        let resp = disp.execute_negotiate(req, &opts).await.unwrap();
        assert_eq!(resp.status, 200);
        let NegotiatePayload::V1(avail) = decode_negotiate(&resp) else {
            panic!("expected V1");
        };
        assert!(avail.use_stateful_reconnect);
    }

    /// Upstream: `HttpConnectionDispatcherTests.ReconnectStopsPreviousConnection` (fact)
    #[tokio::test]
    async fn reconnect_stops_previous_connection() {
        let (mgr, _disp, _) = make_dispatcher();
        let mut opts = HttpConnectionDispatcherOptions::new();
        opts.allow_stateful_reconnects = true;
        let conn = mgr.create_connection_with_options(1, "/hub", &opts, true, None, false);
        let handler = HoldUntilNotifyHandler::new();

        let d1 = HttpConnectionDispatcher::new(mgr.clone());
        let tok1 = conn.connection_token.clone();
        let o1 = opts.clone();
        let h1 = handler.clone();
        let first_ws = tokio::spawn(async move {
            d1.execute(
                transport_req("/hub", TransportKind::WebSockets, Some(&tok1)),
                &o1,
                h1,
            )
            .await
            .unwrap()
        });

        handler.wait_started().await;
        assert_eq!(conn.status(), HttpConnectionStatus::Active);

        // Replacement WS GET with the same token supersedes the previous WS connection.
        let d2 = HttpConnectionDispatcher::new(mgr.clone());
        let tok2 = conn.connection_token.clone();
        let o2 = opts.clone();
        let h2 = handler.clone();
        let second_ws = tokio::spawn(async move {
            d2.execute(
                transport_req("/hub", TransportKind::WebSockets, Some(&tok2)),
                &o2,
                h2,
            )
            .await
            .unwrap()
        });

        let first_resp = tokio::time::timeout(Duration::from_secs(2), first_ws)
            .await
            .expect("replacement stateful reconnect must stop previous WS")
            .unwrap();
        assert_eq!(first_resp.status, 200);

        // Application is still alive and can send over the swapped pipe to the second WS!
        for _ in 0..50 {
            if conn.status() == HttpConnectionStatus::Active {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        conn.outbound_sink()
            .send_frame(RawFrame::Text("after-reconnect".into()))
            .await
            .unwrap();
        handler.release();

        let second_resp = tokio::time::timeout(Duration::from_secs(2), second_ws)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(second_resp.status, 200);
        assert_eq!(second_resp.body, b"after-reconnect");
    }

    /// Upstream: `HttpConnectionDispatcherTests.StatefulReconnectWithDifferentUserNameRejectsRequestAndKeepsConnection` (fact)
    #[tokio::test]
    async fn stateful_reconnect_with_different_user_name_rejects_request_and_keeps_connection() {
        let (mgr, disp, _) = make_dispatcher();
        let mut opts = HttpConnectionDispatcherOptions::new();
        opts.allow_stateful_reconnects = true;
        let conn = mgr.create_connection_with_options(
            1,
            "/hub",
            &opts,
            true,
            Some(make_user("alice")),
            true,
        );
        let handler = HoldUntilNotifyHandler::new();

        let d1 = HttpConnectionDispatcher::new(mgr.clone());
        let tok = conn.connection_token.clone();
        let o1 = opts.clone();
        let h1 = handler.clone();
        let first_ws = tokio::spawn(async move {
            let mut req = transport_req("/hub", TransportKind::WebSockets, Some(&tok));
            req.user = Some(make_user("alice"));
            d1.execute(req, &o1, h1).await.unwrap()
        });

        handler.wait_started().await;
        assert_eq!(conn.status(), HttpConnectionStatus::Active);

        // Bob attempts stateful reconnect -> 403 Forbidden, and Alice's connection stays active!
        let mut bad_req = transport_req(
            "/hub",
            TransportKind::WebSockets,
            Some(&conn.connection_token),
        );
        bad_req.user = Some(make_user("bob"));
        let bad_resp = disp.execute(bad_req, &opts, handler.clone()).await.unwrap();
        assert_eq!(bad_resp.status, 403);
        assert!(
            !first_ws.is_finished(),
            "rejected reconnect must NOT disrupt existing connection"
        );
        assert_eq!(conn.status(), HttpConnectionStatus::Active);

        handler.release();
        let r1 = tokio::time::timeout(Duration::from_secs(2), first_ws)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(r1.status, 200);
    }

    /// Upstream: `HttpConnectionDispatcherTests.StatefulReconnectWithSameUserNameSucceeds` (fact)
    #[tokio::test]
    async fn stateful_reconnect_with_same_user_name_succeeds() {
        let (mgr, _disp, _) = make_dispatcher();
        let mut opts = HttpConnectionDispatcherOptions::new();
        opts.allow_stateful_reconnects = true;
        let conn = mgr.create_connection_with_options(
            1,
            "/hub",
            &opts,
            true,
            Some(make_user("alice")),
            true,
        );
        let handler = HoldUntilNotifyHandler::new();

        let d1 = HttpConnectionDispatcher::new(mgr.clone());
        let tok1 = conn.connection_token.clone();
        let o1 = opts.clone();
        let h1 = handler.clone();
        let first_ws = tokio::spawn(async move {
            let mut req = transport_req("/hub", TransportKind::WebSockets, Some(&tok1));
            req.user = Some(make_user("alice"));
            d1.execute(req, &o1, h1).await.unwrap()
        });

        handler.wait_started().await;

        let d2 = HttpConnectionDispatcher::new(mgr.clone());
        let tok2 = conn.connection_token.clone();
        let o2 = opts.clone();
        let h2 = handler.clone();
        let second_ws = tokio::spawn(async move {
            let mut req = transport_req("/hub", TransportKind::WebSockets, Some(&tok2));
            req.user = Some(make_user("alice"));
            d2.execute(req, &o2, h2).await.unwrap()
        });

        let r1 = tokio::time::timeout(Duration::from_secs(2), first_ws)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(r1.status, 200);

        for _ in 0..50 {
            if conn.status() == HttpConnectionStatus::Active {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        conn.outbound_sink()
            .send_frame(RawFrame::Text("same-user-ok".into()))
            .await
            .unwrap();
        handler.release();

        let r2 = tokio::time::timeout(Duration::from_secs(2), second_ws)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(r2.status, 200);
        assert_eq!(r2.body, b"same-user-ok");
    }

    /// Upstream: `HttpConnectionDispatcherTests.LongPollingWithDifferentUserNameRejectsPoll` (fact)
    #[tokio::test]
    async fn long_polling_with_different_user_name_rejects_poll() {
        let (mgr, disp, _) = make_dispatcher();
        let opts = HttpConnectionDispatcherOptions::new();
        let conn = mgr.create_connection(1, "/hub");
        let handler = HoldUntilNotifyHandler::new();

        let mut req1 = transport_req(
            "/hub",
            TransportKind::LongPolling,
            Some(&conn.connection_token),
        );
        req1.user = Some(make_user("alice"));
        assert_eq!(
            disp.execute(req1, &opts, handler.clone())
                .await
                .unwrap()
                .status,
            200
        );

        let mut req2 = transport_req(
            "/hub",
            TransportKind::LongPolling,
            Some(&conn.connection_token),
        );
        req2.user = Some(make_user("bob"));
        let r2 = disp.execute(req2, &opts, handler.clone()).await.unwrap();
        assert_eq!(r2.status, 403);
        assert_no_cache_headers(&r2);

        let _ = mgr.dispose_and_remove(&conn, false).await;
    }

    /// Upstream: `HttpConnectionDispatcherTests.SendWithDifferentUserNameRejectsRequestDespitePermissiveUserRefreshPolicy` (fact)
    #[tokio::test]
    async fn send_with_different_user_name_rejects_request_despite_permissive_user_refresh_policy()
    {
        let (mgr, disp, _) = make_dispatcher();
        let mut opts = HttpConnectionDispatcherOptions::new();
        opts.enable_authentication_refresh = true;
        opts.on_authentication_refresh = Some(Arc::new(|_| Box::pin(async { Ok(true) })));

        let conn = mgr.create_connection_with_options(1, "/hub", &opts, false, None, false);
        conn.auth_refresh_feature()
            .set_refresh_callback(Some(Arc::new(|_| Box::pin(async { Ok(true) }))));
        let handler = HoldUntilNotifyHandler::new();

        let mut init = transport_req(
            "/hub",
            TransportKind::LongPolling,
            Some(&conn.connection_token),
        );
        init.user = Some(make_user("alice"));
        assert_eq!(
            disp.execute(init, &opts, handler.clone())
                .await
                .unwrap()
                .status,
            200
        );

        let mut send = post_req("/hub", Some(&conn.connection_token), b"tamper");
        send.user = Some(make_user("bob"));
        let resp = disp.execute(send, &opts, handler.clone()).await.unwrap();
        assert_eq!(resp.status, 403);

        let _ = mgr.dispose_and_remove(&conn, false).await;
    }

    /// Upstream: `HttpConnectionDispatcherTests.DeleteWithDifferentUserNameRejectsRequestDespitePermissiveUserRefreshPolicy` (fact)
    #[tokio::test]
    async fn delete_with_different_user_name_rejects_request_despite_permissive_user_refresh_policy(
    ) {
        let (mgr, disp, _) = make_dispatcher();
        let mut opts = HttpConnectionDispatcherOptions::new();
        opts.enable_authentication_refresh = true;
        opts.on_authentication_refresh = Some(Arc::new(|_| Box::pin(async { Ok(true) })));

        let conn = mgr.create_connection_with_options(1, "/hub", &opts, false, None, false);
        conn.auth_refresh_feature()
            .set_refresh_callback(Some(Arc::new(|_| Box::pin(async { Ok(true) }))));
        let handler = HoldUntilNotifyHandler::new();

        let mut init = transport_req(
            "/hub",
            TransportKind::LongPolling,
            Some(&conn.connection_token),
        );
        init.user = Some(make_user("alice"));
        assert_eq!(
            disp.execute(init, &opts, handler.clone())
                .await
                .unwrap()
                .status,
            200
        );

        let mut del = delete_req("/hub", &conn.connection_token);
        del.user = Some(make_user("bob"));
        let resp = disp.execute(del, &opts, handler.clone()).await.unwrap();
        assert_eq!(resp.status, 403);
        assert!(mgr.try_get_connection(&conn.connection_token).is_some());

        let _ = mgr.dispose_and_remove(&conn, false).await;
    }

    /// Upstream: `HttpConnectionDispatcherTests.LongPollingWithDifferentUpnClaimRejectsPoll` (fact)
    #[tokio::test]
    async fn long_polling_with_different_upn_claim_rejects_poll() {
        let (mgr, disp, _) = make_dispatcher();
        let opts = HttpConnectionDispatcherOptions::new();
        let conn = mgr.create_connection(1, "/hub");
        let handler = HoldUntilNotifyHandler::new();

        let mut req1 = transport_req(
            "/hub",
            TransportKind::LongPolling,
            Some(&conn.connection_token),
        );
        req1.user = Some(make_user_with_claim(CLAIM_UPN, "alice@contoso.com"));
        assert_eq!(
            disp.execute(req1, &opts, handler.clone())
                .await
                .unwrap()
                .status,
            200
        );

        let mut req2 = transport_req(
            "/hub",
            TransportKind::LongPolling,
            Some(&conn.connection_token),
        );
        req2.user = Some(make_user_with_claim(CLAIM_UPN, "bob@contoso.com"));
        let r2 = disp.execute(req2, &opts, handler.clone()).await.unwrap();
        assert_eq!(r2.status, 403);

        let _ = mgr.dispose_and_remove(&conn, false).await;
    }

    /// Upstream: `HttpConnectionDispatcherTests.LongPollingAuthenticatedUserWithoutStableIdentityRejectsNewPrincipal` (fact)
    #[tokio::test]
    async fn long_polling_authenticated_user_without_stable_identity_rejects_new_principal() {
        let (mgr, disp, _) = make_dispatcher();
        let opts = HttpConnectionDispatcherOptions::new();
        let conn = mgr.create_connection(1, "/hub");
        let handler = HoldUntilNotifyHandler::new();

        let mut req1 = transport_req(
            "/hub",
            TransportKind::LongPolling,
            Some(&conn.connection_token),
        );
        req1.user = Some(make_user_with_claim("employeeId", "100"));
        assert_eq!(
            disp.execute(req1, &opts, handler.clone())
                .await
                .unwrap()
                .status,
            200
        );

        let mut req2 = transport_req(
            "/hub",
            TransportKind::LongPolling,
            Some(&conn.connection_token),
        );
        req2.user = Some(make_user_with_claim("employeeId", "200"));
        let r2 = disp.execute(req2, &opts, handler.clone()).await.unwrap();
        assert_eq!(r2.status, 403);

        let _ = mgr.dispose_and_remove(&conn, false).await;
    }

    /// Upstream: `HttpConnectionDispatcherTests.LongPollingAuthenticatedUserWithoutStableIdentityAllowsEquivalentPrincipal` (fact)
    #[tokio::test]
    async fn long_polling_authenticated_user_without_stable_identity_allows_equivalent_principal() {
        let (mgr, disp, _) = make_dispatcher();
        let opts = HttpConnectionDispatcherOptions::new();
        let conn = mgr.create_connection(1, "/hub");
        let handler = HoldUntilNotifyHandler::new();

        let mut req1 = transport_req(
            "/hub",
            TransportKind::LongPolling,
            Some(&conn.connection_token),
        );
        req1.user = Some(make_user_with_claim("employeeId", "100"));
        assert_eq!(
            disp.execute(req1, &opts, handler.clone())
                .await
                .unwrap()
                .status,
            200
        );

        conn.outbound_sink()
            .send_frame(RawFrame::Text("ok".into()))
            .await
            .unwrap();
        let mut req2 = transport_req(
            "/hub",
            TransportKind::LongPolling,
            Some(&conn.connection_token),
        );
        req2.user = Some(make_user_with_claim("employeeId", "100"));
        let r2 = disp.execute(req2, &opts, handler.clone()).await.unwrap();
        assert_eq!(r2.status, 200);
        assert_eq!(r2.body, b"ok");

        let _ = mgr.dispose_and_remove(&conn, false).await;
    }

    /// Upstream: `HttpConnectionDispatcherTests.LongPollingAnonymousUserWithoutStableIdentityAllowsNewPrincipal` (fact)
    #[tokio::test]
    async fn long_polling_anonymous_user_without_stable_identity_allows_new_principal() {
        let (mgr, disp, _) = make_dispatcher();
        let opts = HttpConnectionDispatcherOptions::new();
        let conn = mgr.create_connection(1, "/hub");
        let handler = HoldUntilNotifyHandler::new();

        let mut req1 = transport_req(
            "/hub",
            TransportKind::LongPolling,
            Some(&conn.connection_token),
        );
        req1.user = Some(ClaimsPrincipal::anonymous());
        assert_eq!(
            disp.execute(req1, &opts, handler.clone())
                .await
                .unwrap()
                .status,
            200
        );

        conn.outbound_sink()
            .send_frame(RawFrame::Text("anon-ok".into()))
            .await
            .unwrap();
        let mut req2 = transport_req(
            "/hub",
            TransportKind::LongPolling,
            Some(&conn.connection_token),
        );
        req2.user = Some(ClaimsPrincipal::anonymous());
        let r2 = disp.execute(req2, &opts, handler.clone()).await.unwrap();
        assert_eq!(r2.status, 200);
        assert_eq!(r2.body, b"anon-ok");

        let _ = mgr.dispose_and_remove(&conn, false).await;
    }

    /// Upstream: `HttpConnectionDispatcherTests.SendBeforeGetIsRejected` (fact)
    #[tokio::test]
    async fn send_before_get_is_rejected() {
        let (mgr, disp, _) = make_dispatcher();
        let opts = HttpConnectionDispatcherOptions::new();
        let conn = mgr.create_connection(1, "/hub");
        // No transport bound yet (GET has not occurred).
        let resp = disp
            .execute(
                post_req("/hub", Some(&conn.connection_token), b"early"),
                &opts,
                Arc::new(ImmediateCompleteHandler),
            )
            .await
            .unwrap();
        assert_eq!(resp.status, 400);
    }

    /// Upstream: `HttpConnectionDispatcherTests.SendWithDifferentAuthIsRejected` (fact)
    #[tokio::test]
    async fn send_with_different_auth_is_rejected() {
        let (mgr, disp, _) = make_dispatcher();
        let opts = HttpConnectionDispatcherOptions::new();
        let conn = mgr.create_connection(1, "/hub");
        let handler = HoldUntilNotifyHandler::new();

        let mut init = transport_req(
            "/hub",
            TransportKind::LongPolling,
            Some(&conn.connection_token),
        );
        init.user = Some(make_user_with_claim("employeeId", "1"));
        assert_eq!(
            disp.execute(init, &opts, handler.clone())
                .await
                .unwrap()
                .status,
            200
        );

        let mut bad_post = post_req("/hub", Some(&conn.connection_token), b"forged");
        bad_post.user = Some(make_user_with_claim("employeeId", "2"));
        let post_resp = disp
            .execute(bad_post, &opts, handler.clone())
            .await
            .unwrap();
        assert_eq!(post_resp.status, 403);

        // Subsequent valid GET still succeeds.
        conn.outbound_sink()
            .send_frame(RawFrame::Text("Unblock".into()))
            .await
            .unwrap();
        let mut good_get = transport_req(
            "/hub",
            TransportKind::LongPolling,
            Some(&conn.connection_token),
        );
        good_get.user = Some(make_user_with_claim("employeeId", "1"));
        let get_resp = disp
            .execute(good_get, &opts, handler.clone())
            .await
            .unwrap();
        assert_eq!(get_resp.status, 200);
        assert_eq!(get_resp.body, b"Unblock");

        let _ = mgr.dispose_and_remove(&conn, false).await;
    }

    /// Upstream: `HttpConnectionDispatcherTests.SendWithDifferentAuthIsRejectedWhileFirstGetIsInitializing` (theory)
    #[tokio::test]
    async fn send_with_different_auth_is_rejected_while_first_get_is_initializing() {
        for transport in [TransportKind::LongPolling, TransportKind::ServerSentEvents] {
            let (mgr, disp, _) = make_dispatcher();
            let opts = HttpConnectionDispatcherOptions::new();
            // Connection has negotiated user and transport set, but first GET has not populated `conn.user()` yet.
            let conn = mgr.create_connection_with_options(
                1,
                "/hub",
                &opts,
                false,
                Some(make_user_with_claim("employeeId", "attacker")),
                true,
            );
            conn.set_transport_type(transport);
            assert!(conn.user().is_none());

            let mut post = post_req("/hub", Some(&conn.connection_token), b"EXTRADATA Hi");
            post.user = Some(make_user_with_claim("employeeId", "victim"));
            let resp = disp
                .execute(post, &opts, Arc::new(ImmediateCompleteHandler))
                .await
                .unwrap();
            assert_eq!(resp.status, 403);
        }
    }

    /// Upstream: `HttpConnectionDispatcherTests.DisableReconnectDisallowsReplacementConnection` (fact)
    #[tokio::test]
    async fn disable_reconnect_disallows_replacement_connection() {
        let (mgr, disp, _) = make_dispatcher();
        let mut opts = HttpConnectionDispatcherOptions::new();
        opts.allow_stateful_reconnects = true;
        let conn = mgr.create_connection_with_options(1, "/hub", &opts, true, None, false);
        let handler = HoldUntilNotifyHandler::new();

        let d1 = HttpConnectionDispatcher::new(mgr.clone());
        let tok = conn.connection_token.clone();
        let o1 = opts.clone();
        let h1 = handler.clone();
        let initial_ws = tokio::spawn(async move {
            d1.execute(
                transport_req("/hub", TransportKind::WebSockets, Some(&tok)),
                &o1,
                h1,
            )
            .await
            .unwrap()
        });

        handler.wait_started().await;
        let feat = conn
            .features()
            .get::<StatefulReconnectFeature>()
            .expect("StatefulReconnectFeature must be present");
        assert!(feat.enabled.load(Ordering::SeqCst));
        conn.disable_reconnect();
        assert!(!feat.enabled.load(Ordering::SeqCst));
        assert!(!conn.is_stateful_reconnect_enabled());

        // Replacement WS GET is now disallowed with 409 Conflict.
        let replacement = disp
            .execute(
                transport_req(
                    "/hub",
                    TransportKind::WebSockets,
                    Some(&conn.connection_token),
                ),
                &opts,
                handler.clone(),
            )
            .await
            .unwrap();
        assert_eq!(replacement.status, 409);

        handler.release();
        let r1 = tokio::time::timeout(Duration::from_secs(2), initial_ws)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(r1.status, 200);
    }

    /// Upstream: `HttpConnectionDispatcherTests.WriteThatIsDisposedBeforeCompleteReturns404` (fact)
    #[tokio::test]
    async fn write_that_is_disposed_before_complete_returns404() {
        let (mgr, _disp, _) = make_dispatcher();
        let mut opts = HttpConnectionDispatcherOptions::new();
        opts.application_max_buffer_size = 8;
        let conn = mgr.create_connection_with_options(1, "/hub", &opts, false, None, false);
        conn.set_transport_type(TransportKind::LongPolling);
        let handler = NeverReadInboundHandler::new();
        let _ = conn.ensure_application_started(handler.clone());
        handler.wait_started().await;

        // Fill inbound buffer until a write blocks on backpressure.
        let mut pending_write = None;
        for i in 0..8usize {
            let d = HttpConnectionDispatcher::new(mgr.clone());
            let tok = conn.connection_token.clone();
            let o = opts.clone();
            let h = handler.clone();
            let task = tokio::spawn(async move {
                let payload = format!("pend{i:04}");
                d.execute(post_req("/hub", Some(&tok), payload.as_bytes()), &o, h)
                    .await
                    .unwrap()
            });
            tokio::time::sleep(Duration::from_millis(20)).await;
            if task.is_finished() {
                assert_eq!(task.await.unwrap().status, 200);
            } else {
                pending_write = Some(task);
                break;
            }
        }
        let pending_write = pending_write.expect("write must block on backpressure");
        assert!(!pending_write.is_finished());

        let _ = mgr.dispose_and_remove(&conn, false).await;
        let resp = tokio::time::timeout(Duration::from_secs(2), pending_write)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(resp.status, 404);
    }

    /// Upstream: `HttpConnectionDispatcherTests.CanDisposeWhileWriteLockIsBlockedOnBackpressureAndResponseReturns404` (fact)
    #[tokio::test]
    async fn can_dispose_while_write_lock_is_blocked_on_backpressure_and_response_returns404() {
        let (mgr, _disp, _) = make_dispatcher();
        let mut opts = HttpConnectionDispatcherOptions::new();
        opts.application_max_buffer_size = 8;
        let conn = mgr.create_connection_with_options(1, "/hub", &opts, false, None, false);
        conn.set_transport_type(TransportKind::LongPolling);
        let handler = NeverReadInboundHandler::new();
        let _ = conn.ensure_application_started(handler.clone());
        handler.wait_started().await;

        // Saturate inbound buffer so w1 holds write_lock blocked on backpressure.
        let mut w1 = None;
        for i in 0..8usize {
            let d = HttpConnectionDispatcher::new(mgr.clone());
            let tok = conn.connection_token.clone();
            let o = opts.clone();
            let h = handler.clone();
            let task = tokio::spawn(async move {
                let payload = format!("fill{i:04}");
                d.execute(post_req("/hub", Some(&tok), payload.as_bytes()), &o, h)
                    .await
                    .unwrap()
            });
            tokio::time::sleep(Duration::from_millis(20)).await;
            if task.is_finished() {
                assert_eq!(task.await.unwrap().status, 200);
            } else {
                w1 = Some(task);
                break;
            }
        }
        let w1 = w1.expect("first write must block holding write_lock");

        // Launch a second concurrent write waiting on write_lock.
        let d2 = HttpConnectionDispatcher::new(mgr.clone());
        let tok2 = conn.connection_token.clone();
        let o2 = opts.clone();
        let h2 = handler.clone();
        let w2 = tokio::spawn(async move {
            d2.execute(post_req("/hub", Some(&tok2), b"blocked2"), &o2, h2)
                .await
                .unwrap()
        });

        tokio::time::sleep(Duration::from_millis(25)).await;
        assert!(!w1.is_finished());
        assert!(!w2.is_finished());

        // Dispose MUST complete without deadlocking against write_lock and unblock both writes with 404.
        tokio::time::timeout(Duration::from_secs(2), mgr.dispose_and_remove(&conn, false))
            .await
            .expect("dispose must not deadlock while write_lock is held on backpressure")
            .unwrap();

        assert_eq!(w1.await.unwrap().status, 404);
        assert_eq!(w2.await.unwrap().status, 404);
    }

    /// Upstream: `HttpConnectionDispatcherTests.LongPollingCanPollIfWritePipeHasBackpressure` (fact)
    #[tokio::test]
    async fn long_polling_can_poll_if_write_pipe_has_backpressure() {
        let (mgr, disp, _) = make_dispatcher();
        let mut opts = HttpConnectionDispatcherOptions::new();
        opts.application_max_buffer_size = 8;
        opts.transport_max_buffer_size = 128;
        let conn = mgr.create_connection_with_options(1, "/hub", &opts, false, None, false);
        let handler = NeverReadInboundHandler::new();

        // Prime initial poll.
        assert_eq!(
            disp.execute(
                transport_req(
                    "/hub",
                    TransportKind::LongPolling,
                    Some(&conn.connection_token)
                ),
                &opts,
                handler.clone(),
            )
            .await
            .unwrap()
            .status,
            200
        );
        handler.wait_started().await;

        // Saturate inbound write pipe so a POST blocks on backpressure.
        let mut blocked_post = None;
        for i in 0..8usize {
            let d = HttpConnectionDispatcher::new(mgr.clone());
            let tok = conn.connection_token.clone();
            let o = opts.clone();
            let h = handler.clone();
            let task = tokio::spawn(async move {
                let payload = format!("back{i:04}");
                d.execute(post_req("/hub", Some(&tok), payload.as_bytes()), &o, h)
                    .await
                    .unwrap()
            });
            tokio::time::sleep(Duration::from_millis(20)).await;
            if task.is_finished() {
                assert_eq!(task.await.unwrap().status, 200);
            } else {
                blocked_post = Some(task);
                break;
            }
        }
        let blocked_post = blocked_post.expect("POST must block on inbound backpressure");
        assert!(!blocked_post.is_finished());

        // While POST is blocked on inbound backpressure, LP GET poll MUST still succeed and deliver outbound data!
        conn.outbound_sink()
            .send_frame(RawFrame::Text("still-polling".into()))
            .await
            .unwrap();
        let poll = tokio::time::timeout(
            Duration::from_secs(2),
            disp.execute(
                transport_req(
                    "/hub",
                    TransportKind::LongPolling,
                    Some(&conn.connection_token),
                ),
                &opts,
                handler.clone(),
            ),
        )
        .await
        .expect("LP GET poll must not be blocked by inbound POST backpressure")
        .unwrap();
        assert_eq!(poll.status, 200);
        assert_eq!(poll.body, b"still-polling");

        let _ = mgr.dispose_and_remove(&conn, false).await;
        let _ = blocked_post.await;
    }

    /// Upstream: `HttpConnectionDispatcherTests.ErrorDuringPollWillCloseConnection` (fact)
    #[tokio::test]
    async fn error_during_poll_will_close_connection() {
        let (mgr, disp, _) = make_dispatcher();
        let opts = HttpConnectionDispatcherOptions::new();
        let conn = mgr.create_connection(1, "/hub");
        let handler = Arc::new(FailingHandler {
            message: "poll-app-error",
        });

        let init = disp
            .execute(
                transport_req(
                    "/hub",
                    TransportKind::LongPolling,
                    Some(&conn.connection_token),
                ),
                &opts,
                handler.clone(),
            )
            .await
            .unwrap();
        assert_eq!(init.status, 200);

        let err = conn.wait_application_done().await.unwrap_err();
        assert!(err.to_string().contains("poll-app-error"));

        // Next poll sees the closed/errored outbound channel -> returns 204 and closes/removes connection.
        let poll = disp
            .execute(
                transport_req(
                    "/hub",
                    TransportKind::LongPolling,
                    Some(&conn.connection_token),
                ),
                &opts,
                handler,
            )
            .await
            .unwrap();
        assert_eq!(poll.status, 204);
        assert!(mgr.try_get_connection(&conn.connection_token).is_none());
        assert_eq!(conn.status(), HttpConnectionStatus::Disposed);
    }

    /// Upstream: `HttpConnectionDispatcherTests.LongPollingConnectionClosingTriggersConnectionClosedToken` (fact)
    #[tokio::test]
    async fn long_polling_connection_closing_triggers_connection_closed_token() {
        let (mgr, disp, _) = make_dispatcher();
        let opts = HttpConnectionDispatcherOptions::new();
        let conn = mgr.create_connection(1, "/hub");
        let handler = HoldUntilNotifyHandler::new();

        assert_eq!(
            disp.execute(
                transport_req(
                    "/hub",
                    TransportKind::LongPolling,
                    Some(&conn.connection_token)
                ),
                &opts,
                handler.clone(),
            )
            .await
            .unwrap()
            .status,
            200
        );
        handler.wait_started().await;
        assert!(!conn.connection_aborted().is_cancelled());

        let _ = mgr.dispose_and_remove(&conn, false).await;
        assert!(conn.connection_aborted().is_cancelled());
        assert!(handler.aborted_observed.load(Ordering::SeqCst));
    }

    /// Upstream: `HttpConnectionDispatcherTests.SSEConnectionClosingTriggersConnectionClosedToken` (fact)
    #[tokio::test]
    async fn sse_connection_closing_triggers_connection_closed_token() {
        let (mgr, _disp, _) = make_dispatcher();
        let conn = mgr.create_connection(1, "/hub");
        let handler = HoldUntilNotifyHandler::new();

        let d = HttpConnectionDispatcher::new(mgr.clone());
        let tok = conn.connection_token.clone();
        let h = handler.clone();
        let sse_task = tokio::spawn(async move {
            d.execute(
                transport_req("/hub", TransportKind::ServerSentEvents, Some(&tok)),
                &HttpConnectionDispatcherOptions::new(),
                h,
            )
            .await
            .unwrap()
        });

        handler.wait_started().await;
        assert!(!conn.connection_aborted().is_cancelled());

        let _ = mgr.dispose_and_remove(&conn, false).await;
        assert!(conn.connection_aborted().is_cancelled());
        assert!(handler.aborted_observed.load(Ordering::SeqCst));
        let _ = tokio::time::timeout(Duration::from_secs(2), sse_task).await;
    }

    /// Upstream: `HttpConnectionDispatcherTests.WebSocketConnectionClosingTriggersConnectionClosedToken` (fact)
    #[tokio::test]
    async fn web_socket_connection_closing_triggers_connection_closed_token() {
        let (mgr, _disp, _) = make_dispatcher();
        let conn = mgr.create_connection(1, "/hub");
        let handler = HoldUntilNotifyHandler::new();

        let d = HttpConnectionDispatcher::new(mgr.clone());
        let tok = conn.connection_token.clone();
        let h = handler.clone();
        let ws_task = tokio::spawn(async move {
            d.execute(
                transport_req("/hub", TransportKind::WebSockets, Some(&tok)),
                &HttpConnectionDispatcherOptions::new(),
                h,
            )
            .await
            .unwrap()
        });

        handler.wait_started().await;
        assert!(!conn.connection_aborted().is_cancelled());

        let _ = mgr.dispose_and_remove(&conn, false).await;
        assert!(conn.connection_aborted().is_cancelled());
        assert!(handler.aborted_observed.load(Ordering::SeqCst));
        let _ = tokio::time::timeout(Duration::from_secs(2), ws_task).await;
    }

    /// Upstream: `HttpConnectionDispatcherTests.ServerClosingClosesWebSocketConnection` (fact)
    #[tokio::test]
    async fn server_closing_closes_web_socket_connection() {
        let (mgr, _disp, _) = make_dispatcher();
        let conn = mgr.create_connection(1, "/hub");
        let (client_io, server_io) = tokio::io::duplex(16 * 1024);

        let client_builder = ClientBuilder::new().uri("ws://localhost/hub").unwrap();
        let server_builder = ServerBuilder::new();
        let ((mut client_ws, _), (_req, server_ws)) = tokio::try_join!(
            client_builder.connect_on(client_io),
            server_builder.accept(server_io)
        )
        .unwrap();

        let _ = conn.ensure_application_started(Arc::new(EchoHandler));
        let transport = WebSocketsTransport::default();
        let conn_srv = conn.clone();
        let srv_task = tokio::spawn(async move {
            transport
                .run_stream(server_ws, conn_srv, CancellationToken::none())
                .await
        });

        // Server initiates shutdown -> sends Close frame to client.
        let mgr_close = mgr.clone();
        let close_task = tokio::spawn(async move { mgr_close.close_connections().await });

        let close_frame = tokio::time::timeout(Duration::from_secs(2), client_ws.next())
            .await
            .expect("client must receive server Close frame")
            .unwrap()
            .unwrap();
        assert!(close_frame.is_close());
        let _ = client_ws.flush().await;
        let _ = client_ws.close().await;

        close_task.await.unwrap().unwrap();
        let _ = tokio::time::timeout(Duration::from_secs(2), srv_task).await;
        assert_eq!(conn.status(), HttpConnectionStatus::Disposed);
    }

    /// Upstream: `HttpConnectionDispatcherTests.AbortingConnectionAbortsHttpContextAndTriggersConnectionClosedToken` (fact)
    #[tokio::test]
    async fn aborting_connection_aborts_http_context_and_triggers_connection_closed_token() {
        let (mgr, _disp, _) = make_dispatcher();
        let conn = mgr.create_connection(1, "/hub");
        let handler = HoldUntilNotifyHandler::new();
        let _ = conn.ensure_application_started(handler.clone());
        handler.wait_started().await;

        assert!(!conn.connection_aborted().is_cancelled());
        conn.abort();
        assert!(conn.connection_aborted().is_cancelled());
        assert!(conn.is_outbound_closed());

        conn.wait_application_done().await.unwrap();
        assert!(handler.aborted_observed.load(Ordering::SeqCst));
        assert!(handler.finished.load(Ordering::SeqCst));
    }

    /// Upstream: `HttpConnectionDispatcherTests.ServicesAvailableWithLongPolling` (fact)
    #[tokio::test]
    async fn services_available_with_long_polling() {
        let (mgr, disp, _) = make_dispatcher();
        let opts = HttpConnectionDispatcherOptions::new();
        let conn = mgr.create_connection(1, "/hub");
        let handler = ScopedServiceHandler::new();

        let init = disp
            .execute(
                transport_req(
                    "/hub",
                    TransportKind::LongPolling,
                    Some(&conn.connection_token),
                ),
                &opts,
                handler.clone(),
            )
            .await
            .unwrap();
        assert_eq!(init.status, 200);
        handler.wait_started().await;

        let svc = conn
            .features()
            .get::<Arc<ScopedService>>()
            .expect("connection-scoped service must be available during Long Polling");
        assert_eq!(svc.id, 1);
        assert!(!handler.disposed_flag.load(Ordering::SeqCst));
        drop(svc);

        let _ = mgr.dispose_and_remove(&conn, false).await;
    }

    /// Upstream: `HttpConnectionDispatcherTests.ServicesPreserveScopeWithLongPolling` (fact)
    #[tokio::test]
    async fn services_preserve_scope_with_long_polling() {
        let (mgr, disp, _) = make_dispatcher();
        let opts = HttpConnectionDispatcherOptions::new();
        let conn = mgr.create_connection(1, "/hub");
        let handler = ScopedServiceHandler::new();

        assert_eq!(
            disp.execute(
                transport_req(
                    "/hub",
                    TransportKind::LongPolling,
                    Some(&conn.connection_token)
                ),
                &opts,
                handler.clone(),
            )
            .await
            .unwrap()
            .status,
            200
        );
        handler.wait_started().await;
        let first_id = conn.features().get::<Arc<ScopedService>>().unwrap().id;

        // Run a second Long Polling GET and verify the exact same scope instance is preserved.
        conn.outbound_sink()
            .send_frame(RawFrame::Text("tick".into()))
            .await
            .unwrap();
        let poll2 = disp
            .execute(
                transport_req(
                    "/hub",
                    TransportKind::LongPolling,
                    Some(&conn.connection_token),
                ),
                &opts,
                handler.clone(),
            )
            .await
            .unwrap();
        assert_eq!(poll2.status, 200);
        let second_id = conn.features().get::<Arc<ScopedService>>().unwrap().id;
        assert_eq!(first_id, second_id);
        assert_eq!(handler.seen_ids.lock().unwrap().len(), 1);

        let _ = mgr.dispose_and_remove(&conn, false).await;
    }

    /// Upstream: `HttpConnectionDispatcherTests.DisposeLongPollingConnectionDisposesServiceScope` (fact)
    #[tokio::test]
    async fn dispose_long_polling_connection_disposes_service_scope() {
        let (mgr, disp, _) = make_dispatcher();
        let opts = HttpConnectionDispatcherOptions::new();
        let conn = mgr.create_connection(1, "/hub");
        let handler = ScopedServiceHandler::new();

        assert_eq!(
            disp.execute(
                transport_req(
                    "/hub",
                    TransportKind::LongPolling,
                    Some(&conn.connection_token)
                ),
                &opts,
                handler.clone(),
            )
            .await
            .unwrap()
            .status,
            200
        );
        handler.wait_started().await;
        assert!(!handler.disposed_flag.load(Ordering::SeqCst));

        mgr.dispose_and_remove(&conn, false).await.unwrap();
        assert!(
            handler.disposed_flag.load(Ordering::SeqCst),
            "disposing Long Polling connection must drop its service scope"
        );
        assert!(conn.features().get::<Arc<ScopedService>>().is_none());
    }

    /// Upstream: `HttpConnectionDispatcherTests.LongRunningActivityTagSetOnExecuteAsync` (fact)
    #[tokio::test]
    async fn long_running_activity_tag_set_on_execute_async() {
        let (mgr, disp, _) = make_dispatcher();
        let opts = HttpConnectionDispatcherOptions::new();
        let conn = mgr.create_connection(1, "/hub");
        assert!(conn.features().get::<HttpActivityFeature>().is_none());

        let resp = disp
            .execute(
                transport_req(
                    "/hub",
                    TransportKind::LongPolling,
                    Some(&conn.connection_token),
                ),
                &opts,
                Arc::new(ImmediateCompleteHandler),
            )
            .await
            .unwrap();
        assert_eq!(resp.status, 200);
        let activity = conn
            .features()
            .get::<HttpActivityFeature>()
            .expect("HttpActivityFeature must be set on Execute");
        assert_eq!(
            activity.tags.get("http.long_running").map(String::as_str),
            Some("true")
        );
    }

    /// Upstream: `HttpConnectionDispatcherTests.ConnectionClosedRequestedTriggeredOnAuthExpiration` (fact)
    #[tokio::test]
    async fn connection_closed_requested_triggered_on_auth_expiration() {
        let (mgr, disp, clock) = make_dispatcher();
        let mut opts = HttpConnectionDispatcherOptions::new();
        opts.close_on_authentication_expiration = true;

        let conn = mgr.create_connection_with_options(1, "/hub", &opts, false, None, false);
        let mut user = make_user("alice");
        user.expires_utc_ms = Some(clock.now_epoch_ms() + 1_000);

        let mut req = transport_req(
            "/hub",
            TransportKind::LongPolling,
            Some(&conn.connection_token),
        );
        req.user = Some(user);
        req.has_authenticate_result = true;

        let handler = HoldUntilNotifyHandler::new();
        assert_eq!(
            disp.execute(req, &opts, handler.clone())
                .await
                .unwrap()
                .status,
            200
        );
        assert!(!conn.connection_closed_requested().is_cancelled());

        // Advance past expiration and run heartbeat scan -> ConnectionClosedRequested fires!
        clock.advance_ms(1_500);
        mgr.scan().await.unwrap();
        assert!(conn.connection_closed_requested().is_cancelled());

        let _ = mgr.dispose_and_remove(&conn, false).await;
    }

    /// Upstream: `HttpConnectionDispatcherTests.AuthenticationExpirationSetOnAuthenticatedConnectionWithJWT` (theory)
    #[tokio::test]
    async fn authentication_expiration_set_on_authenticated_connection_with_jwt() {
        for transport in [
            TransportKind::LongPolling,
            TransportKind::ServerSentEvents,
            TransportKind::WebSockets,
        ] {
            let (mgr, disp, clock) = make_dispatcher();
            let mut opts = HttpConnectionDispatcherOptions::new();
            opts.close_on_authentication_expiration = true;
            let expected_exp = clock.now_epoch_ms() + 60_000;

            let conn = mgr.create_connection_with_options(1, "/hub", &opts, false, None, false);
            let mut jwt_user = ClaimsPrincipal::authenticated(
                "Bearer",
                vec![Claim::new(CLAIM_NAME_IDENTIFIER, "jwt-alice")],
            );
            jwt_user.expires_utc_ms = Some(expected_exp);

            let mut req = transport_req("/hub", transport, Some(&conn.connection_token));
            req.user = Some(jwt_user);
            req.has_authenticate_result = true;

            let resp = disp
                .execute(req, &opts, Arc::new(ImmediateCompleteHandler))
                .await
                .unwrap();
            assert_eq!(resp.status, 200);
            assert_eq!(conn.authentication_expiration_ms(), Some(expected_exp));
        }
    }

    /// Upstream: `HttpConnectionDispatcherTests.AuthenticationExpirationSetOnAuthenticatedConnectionWithCookies` (theory)
    #[tokio::test]
    async fn authentication_expiration_set_on_authenticated_connection_with_cookies() {
        for transport in [
            TransportKind::LongPolling,
            TransportKind::ServerSentEvents,
            TransportKind::WebSockets,
        ] {
            let (mgr, disp, clock) = make_dispatcher();
            let mut opts = HttpConnectionDispatcherOptions::new();
            opts.close_on_authentication_expiration = true;
            let expected_exp = clock.now_epoch_ms() + 120_000;

            let conn = mgr.create_connection_with_options(1, "/hub", &opts, false, None, false);
            let mut cookie_user = ClaimsPrincipal::authenticated(
                "Cookies",
                vec![Claim::new(CLAIM_NAME_IDENTIFIER, "cookie-alice")],
            );
            cookie_user.expires_utc_ms = Some(expected_exp);

            let mut req = transport_req("/hub", transport, Some(&conn.connection_token));
            req.user = Some(cookie_user);
            req.has_authenticate_result = true;

            let resp = disp
                .execute(req, &opts, Arc::new(ImmediateCompleteHandler))
                .await
                .unwrap();
            assert_eq!(resp.status, 200);
            assert_eq!(conn.authentication_expiration_ms(), Some(expected_exp));
        }
    }

    /// Upstream: `HttpConnectionDispatcherTests.AuthenticationExpirationUsesCorrectScheme` (theory)
    #[tokio::test]
    async fn authentication_expiration_uses_correct_scheme() {
        for transport in [
            TransportKind::LongPolling,
            TransportKind::ServerSentEvents,
            TransportKind::WebSockets,
        ] {
            let (mgr, disp, clock) = make_dispatcher();
            let mut opts = HttpConnectionDispatcherOptions::new();
            opts.close_on_authentication_expiration = true;
            opts.maximum_authentication_expiration = Some(Duration::from_secs(30));

            let conn = mgr.create_connection_with_options(1, "/hub", &opts, false, None, false);
            let mut user = ClaimsPrincipal::authenticated(
                "CustomScheme",
                vec![Claim::new(CLAIM_NAME_IDENTIFIER, "scheme-user")],
            );
            // Requested expiration exceeds cap -> capped by maximum_authentication_expiration.
            user.expires_utc_ms = Some(clock.now_epoch_ms() + 300_000);

            let mut req = transport_req("/hub", transport, Some(&conn.connection_token));
            req.user = Some(user);
            req.has_authenticate_result = true;

            let resp = disp
                .execute(req, &opts, Arc::new(ImmediateCompleteHandler))
                .await
                .unwrap();
            assert_eq!(resp.status, 200);
            assert_eq!(
                conn.user().unwrap().authentication_scheme.as_deref(),
                Some("CustomScheme")
            );
            assert_eq!(
                conn.authentication_expiration_ms(),
                Some(clock.now_epoch_ms() + 30_000)
            );
        }
    }

    /// Upstream: `HttpConnectionDispatcherTests.AuthenticationExpirationSetToMaxValueByDefault` (fact)
    #[tokio::test]
    async fn authentication_expiration_set_to_max_value_by_default() {
        let (mgr, disp, _) = make_dispatcher();
        let opts = HttpConnectionDispatcherOptions::new();
        let conn = mgr.create_connection(1, "/hub");

        let resp = disp
            .execute(
                transport_req(
                    "/hub",
                    TransportKind::LongPolling,
                    Some(&conn.connection_token),
                ),
                &opts,
                Arc::new(ImmediateCompleteHandler),
            )
            .await
            .unwrap();
        assert_eq!(resp.status, 200);
        // Without an authentication expiration, no expiry is scheduled (equivalent to DateTimeOffset.MaxValue).
        assert_eq!(conn.authentication_expiration_ms(), None);
        assert!(!conn.is_authentication_expiration_enabled());
    }

    /// Upstream: `HttpConnectionDispatcherTests.RequestTimeoutDisabledWhenConnected` (theory)
    #[tokio::test]
    async fn request_timeout_disabled_when_connected() {
        for transport in [
            TransportKind::LongPolling,
            TransportKind::ServerSentEvents,
            TransportKind::WebSockets,
        ] {
            let (mgr, disp, _) = make_dispatcher();
            let opts = HttpConnectionDispatcherOptions::new();
            let conn = mgr.create_connection(1, "/hub");
            let resp = disp
                .execute(
                    transport_req("/hub", transport, Some(&conn.connection_token)),
                    &opts,
                    Arc::new(ImmediateCompleteHandler),
                )
                .await
                .unwrap();
            assert_eq!(resp.status, 200);
            assert!(
                resp.request_timeout_disabled,
                "request timeout must be disabled for connected {transport:?}"
            );
        }
    }

    /// Upstream: `HttpConnectionDispatcherTests.DisableRequestTimeoutInLongPolling` (fact)
    #[tokio::test]
    async fn disable_request_timeout_in_long_polling() {
        let (mgr, disp, _) = make_dispatcher();
        let mut opts = HttpConnectionDispatcherOptions::new();
        opts.long_polling.poll_timeout = Duration::from_millis(15);
        let conn = mgr.create_connection(1, "/hub");
        let handler = HoldUntilNotifyHandler::new();

        // Initial poll disables request timeout.
        let init = disp
            .execute(
                transport_req(
                    "/hub",
                    TransportKind::LongPolling,
                    Some(&conn.connection_token),
                ),
                &opts,
                handler.clone(),
            )
            .await
            .unwrap();
        assert_eq!(init.status, 200);
        assert!(init.request_timeout_disabled);

        // Subsequent poll timeout response also disables request timeout.
        let poll = disp
            .execute(
                transport_req(
                    "/hub",
                    TransportKind::LongPolling,
                    Some(&conn.connection_token),
                ),
                &opts,
                handler.clone(),
            )
            .await
            .unwrap();
        assert_eq!(poll.status, 200);
        assert!(poll.request_timeout_disabled);

        // Closing 204 poll also disables request timeout.
        handler.release();
        conn.wait_application_done().await.unwrap();
        let done = disp
            .execute(
                transport_req(
                    "/hub",
                    TransportKind::LongPolling,
                    Some(&conn.connection_token),
                ),
                &opts,
                handler,
            )
            .await
            .unwrap();
        assert_eq!(done.status, 204);
        assert!(done.request_timeout_disabled);
    }
}
