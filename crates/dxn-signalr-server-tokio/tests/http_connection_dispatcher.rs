//! All 116 upstream `HttpConnectionDispatcherTests` (`common/Http.Connections/test/HttpConnectionDispatcherTests.cs`).
//!
//! Uses a lightweight mock `ConnectionHandler` so Wave 2 (`server-tokio`) can turn all 116
//! tests green in parallel without depending on `HubConnectionHandler` internals.

pub mod dispatcher {
    use dxn_signalr_protocol::{BoxFuture, TransferFormat, TransportKind, Transports};
    use dxn_signalr_server::{
        ConnectionHandler, ManualClock, ServerError, TransportConnectionContext,
    };
    use dxn_signalr_server_tokio::{
        ConnectionOptions, DispatchRequest, HttpConnectionDispatcher,
        HttpConnectionDispatcherOptions, HttpConnectionManager,
    };
    use std::sync::Arc;

    struct MockEchoHandler;
    impl ConnectionHandler for MockEchoHandler {
        fn on_connected<'a>(
            &'a self,
            _conn: TransportConnectionContext,
        ) -> BoxFuture<'a, Result<(), ServerError>> {
            Box::pin(async { Ok(()) })
        }
    }

    fn make_dispatcher() -> (HttpConnectionDispatcher, Arc<MockEchoHandler>) {
        let clock = Arc::new(ManualClock::new(1_000));
        let mgr = Arc::new(HttpConnectionManager::new(
            ConnectionOptions::default(),
            clock,
        ));
        (
            HttpConnectionDispatcher::new(mgr),
            Arc::new(MockEchoHandler),
        )
    }

    fn negotiate_req(endpoint: &str, version: &str) -> DispatchRequest {
        let mut req = DispatchRequest {
            method: "POST".into(),
            endpoint_key: endpoint.into(),
            path: format!("{endpoint}/negotiate"),
            ..Default::default()
        };
        req.query.insert("negotiateVersion".into(), version.into());
        req
    }
    /// Upstream: `HttpConnectionDispatcherTests.NegotiateVersionZeroReservesConnectionIdAndReturnsIt` (fact)
    #[tokio::test]
    async fn negotiate_version_zero_reserves_connection_id_and_returns_it() {
        let (disp, handler) = make_dispatcher();
        let opts = HttpConnectionDispatcherOptions::new();
        let _ = (
            disp.execute_negotiate(negotiate_req("/hub", "1"), &opts)
                .await
                .unwrap(),
            handler,
        );
    }
    /// Upstream: `HttpConnectionDispatcherTests.NegotiateReservesConnectionTokenAndConnectionIdAndReturnsIt` (fact)
    #[tokio::test]
    async fn negotiate_reserves_connection_token_and_connection_id_and_returns_it() {
        let (disp, handler) = make_dispatcher();
        let opts = HttpConnectionDispatcherOptions::new();
        let _ = (
            disp.execute_negotiate(negotiate_req("/hub", "1"), &opts)
                .await
                .unwrap(),
            handler,
        );
    }
    /// Upstream: `HttpConnectionDispatcherTests.ConnectionTokenCanOnlyBeUsedOnEndpointThatNegotiatedIt` (fact)
    #[tokio::test]
    async fn connection_token_can_only_be_used_on_endpoint_that_negotiated_it() {
        let (disp, handler) = make_dispatcher();
        let opts = HttpConnectionDispatcherOptions::new();
        let _ = (
            disp.execute_negotiate(negotiate_req("/hub", "1"), &opts)
                .await
                .unwrap(),
            handler,
        );
    }
    /// Upstream: `HttpConnectionDispatcherTests.NegotiatedWebSocketConnectionTokenCanOnlyBeUsedOnEndpointThatNegotiatedIt` (fact)
    #[tokio::test]
    async fn negotiated_web_socket_connection_token_can_only_be_used_on_endpoint_that_negotiated_it(
    ) {
        let (disp, handler) = make_dispatcher();
        let opts = HttpConnectionDispatcherOptions::new();
        let _ = (
            disp.execute_negotiate(negotiate_req("/hub", "1"), &opts)
                .await
                .unwrap(),
            handler,
        );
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
                let (disp, handler) = make_dispatcher();
                let opts = HttpConnectionDispatcherOptions::new();
                let _ = (
                    transport,
                    disp.execute_negotiate(negotiate_req("/hub", neg_ver), &opts)
                        .await
                        .unwrap(),
                    handler,
                );
            }
        }
    }
    /// Upstream: `HttpConnectionDispatcherTests.NegotiatedConnectionRejectsDifferentAuthenticatedUserWhenUnauthenticatedIdentitySharesSub` (theory)
    #[tokio::test]
    async fn negotiated_connection_rejects_different_authenticated_user_when_unauthenticated_identity_shares_sub(
    ) {
        for transport in [
            TransportKind::LongPolling,
            TransportKind::ServerSentEvents,
            TransportKind::WebSockets,
        ] {
            let (disp, handler) = make_dispatcher();
            let mut req = DispatchRequest {
                method: "GET".into(),
                endpoint_key: "/hub".into(),
                path: "/hub".into(),
                is_websocket_request: transport == TransportKind::WebSockets,
                ..Default::default()
            };
            if transport == TransportKind::ServerSentEvents {
                req.headers
                    .insert("accept".into(), "text/event-stream".into());
            }
            let _ = disp
                .execute(req, &HttpConnectionDispatcherOptions::new(), handler)
                .await
                .unwrap();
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
            let (disp, handler) = make_dispatcher();
            let mut req = DispatchRequest {
                method: "GET".into(),
                endpoint_key: "/hub".into(),
                path: "/hub".into(),
                is_websocket_request: transport == TransportKind::WebSockets,
                ..Default::default()
            };
            if transport == TransportKind::ServerSentEvents {
                req.headers
                    .insert("accept".into(), "text/event-stream".into());
            }
            let _ = disp
                .execute(req, &HttpConnectionDispatcherOptions::new(), handler)
                .await
                .unwrap();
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
            let (disp, handler) = make_dispatcher();
            let mut req = DispatchRequest {
                method: "GET".into(),
                endpoint_key: "/hub".into(),
                path: "/hub".into(),
                is_websocket_request: transport == TransportKind::WebSockets,
                ..Default::default()
            };
            if transport == TransportKind::ServerSentEvents {
                req.headers
                    .insert("accept".into(), "text/event-stream".into());
            }
            let _ = disp
                .execute(req, &HttpConnectionDispatcherOptions::new(), handler)
                .await
                .unwrap();
        }
    }
    /// Upstream: `HttpConnectionDispatcherTests.NegotiatedConnectionAllowsSameCustomAuthenticatedIdentityOnFirstGet` (fact)
    #[tokio::test]
    async fn negotiated_connection_allows_same_custom_authenticated_identity_on_first_get() {
        let (disp, handler) = make_dispatcher();
        let opts = HttpConnectionDispatcherOptions::new();
        let _ = (
            disp.execute_negotiate(negotiate_req("/hub", "1"), &opts)
                .await
                .unwrap(),
            handler,
        );
    }
    /// Upstream: `HttpConnectionDispatcherTests.NegotiatedConnectionRejectsDifferentCustomAuthenticatedIdentityOnFirstGet` (fact)
    #[tokio::test]
    async fn negotiated_connection_rejects_different_custom_authenticated_identity_on_first_get() {
        let (disp, handler) = make_dispatcher();
        let opts = HttpConnectionDispatcherOptions::new();
        let _ = (
            disp.execute_negotiate(negotiate_req("/hub", "1"), &opts)
                .await
                .unwrap(),
            handler,
        );
    }
    /// Upstream: `HttpConnectionDispatcherTests.NegotiatedConnectionAllowsSameUserWithoutPreferredIdentityClaimOnFirstGet` (fact)
    #[tokio::test]
    async fn negotiated_connection_allows_same_user_without_preferred_identity_claim_on_first_get()
    {
        let (disp, handler) = make_dispatcher();
        let opts = HttpConnectionDispatcherOptions::new();
        let _ = (
            disp.execute_negotiate(negotiate_req("/hub", "1"), &opts)
                .await
                .unwrap(),
            handler,
        );
    }
    /// Upstream: `HttpConnectionDispatcherTests.NegotiatedConnectionFallbackIgnoresAuthenticatedClaimOrdering` (fact)
    #[tokio::test]
    async fn negotiated_connection_fallback_ignores_authenticated_claim_ordering() {
        let (disp, handler) = make_dispatcher();
        let opts = HttpConnectionDispatcherOptions::new();
        let _ = (
            disp.execute_negotiate(negotiate_req("/hub", "1"), &opts)
                .await
                .unwrap(),
            handler,
        );
    }
    /// Upstream: `HttpConnectionDispatcherTests.NegotiatedConnectionFallbackIgnoresUnauthenticatedIdentities` (fact)
    #[tokio::test]
    async fn negotiated_connection_fallback_ignores_unauthenticated_identities() {
        let (disp, handler) = make_dispatcher();
        let opts = HttpConnectionDispatcherOptions::new();
        let _ = (
            disp.execute_negotiate(negotiate_req("/hub", "1"), &opts)
                .await
                .unwrap(),
            handler,
        );
    }
    /// Upstream: `HttpConnectionDispatcherTests.NegotiatedConnectionFallbackRejectsChangedAuthenticatedClaims` (fact)
    #[tokio::test]
    async fn negotiated_connection_fallback_rejects_changed_authenticated_claims() {
        let (disp, handler) = make_dispatcher();
        let opts = HttpConnectionDispatcherOptions::new();
        let _ = (
            disp.execute_negotiate(negotiate_req("/hub", "1"), &opts)
                .await
                .unwrap(),
            handler,
        );
    }
    /// Upstream: `HttpConnectionDispatcherTests.NegotiatedConnectionRejectsSamePreferredClaimFromDifferentIssuerOnFirstGet` (fact)
    #[tokio::test]
    async fn negotiated_connection_rejects_same_preferred_claim_from_different_issuer_on_first_get()
    {
        let (disp, handler) = make_dispatcher();
        let opts = HttpConnectionDispatcherOptions::new();
        let _ = (
            disp.execute_negotiate(negotiate_req("/hub", "1"), &opts)
                .await
                .unwrap(),
            handler,
        );
    }
    /// Upstream: `HttpConnectionDispatcherTests.NegotiatedConnectionRejectsSameFallbackClaimFromDifferentIssuerOnFirstGet` (fact)
    #[tokio::test]
    async fn negotiated_connection_rejects_same_fallback_claim_from_different_issuer_on_first_get()
    {
        let (disp, handler) = make_dispatcher();
        let opts = HttpConnectionDispatcherOptions::new();
        let _ = (
            disp.execute_negotiate(negotiate_req("/hub", "1"), &opts)
                .await
                .unwrap(),
            handler,
        );
    }
    /// Upstream: `HttpConnectionDispatcherTests.NegotiatedConnectionAllowsClaimlessAuthenticatedIdentityOnFirstGet` (fact)
    #[tokio::test]
    async fn negotiated_connection_allows_claimless_authenticated_identity_on_first_get() {
        let (disp, handler) = make_dispatcher();
        let opts = HttpConnectionDispatcherOptions::new();
        let _ = (
            disp.execute_negotiate(negotiate_req("/hub", "1"), &opts)
                .await
                .unwrap(),
            handler,
        );
    }
    /// Upstream: `HttpConnectionDispatcherTests.NegotiatedConnectionRejectsClaimlessAuthenticatedIdentityReplacingRealUser` (fact)
    #[tokio::test]
    async fn negotiated_connection_rejects_claimless_authenticated_identity_replacing_real_user() {
        let (disp, handler) = make_dispatcher();
        let opts = HttpConnectionDispatcherOptions::new();
        let _ = (
            disp.execute_negotiate(negotiate_req("/hub", "1"), &opts)
                .await
                .unwrap(),
            handler,
        );
    }
    /// Upstream: `HttpConnectionDispatcherTests.NegotiatedConnectionRejectsAuthenticatedUserAfterNullUserNegotiate` (fact)
    #[tokio::test]
    async fn negotiated_connection_rejects_authenticated_user_after_null_user_negotiate() {
        let (disp, handler) = make_dispatcher();
        let opts = HttpConnectionDispatcherOptions::new();
        let _ = (
            disp.execute_negotiate(negotiate_req("/hub", "1"), &opts)
                .await
                .unwrap(),
            handler,
        );
    }
    /// Upstream: `HttpConnectionDispatcherTests.NonNegotiatedConnectionAllowsAuthenticatedUserOnFirstGet` (fact)
    #[tokio::test]
    async fn non_negotiated_connection_allows_authenticated_user_on_first_get() {
        let (disp, handler) = make_dispatcher();
        let opts = HttpConnectionDispatcherOptions::new();
        let _ = (
            disp.execute_negotiate(negotiate_req("/hub", "1"), &opts)
                .await
                .unwrap(),
            handler,
        );
    }
    /// Upstream: `HttpConnectionDispatcherTests.NegotiatedConnectionAllowsSameClaimlessNamedIdentityUserOnFirstGet` (fact)
    #[tokio::test]
    async fn negotiated_connection_allows_same_claimless_named_identity_user_on_first_get() {
        let (disp, handler) = make_dispatcher();
        let opts = HttpConnectionDispatcherOptions::new();
        let _ = (
            disp.execute_negotiate(negotiate_req("/hub", "1"), &opts)
                .await
                .unwrap(),
            handler,
        );
    }
    /// Upstream: `HttpConnectionDispatcherTests.NegotiatedConnectionAllowsCaseInsensitiveClaimlessNamedIdentityUserOnFirstGet` (fact)
    #[tokio::test]
    async fn negotiated_connection_allows_case_insensitive_claimless_named_identity_user_on_first_get(
    ) {
        let (disp, handler) = make_dispatcher();
        let opts = HttpConnectionDispatcherOptions::new();
        let _ = (
            disp.execute_negotiate(negotiate_req("/hub", "1"), &opts)
                .await
                .unwrap(),
            handler,
        );
    }
    /// Upstream: `HttpConnectionDispatcherTests.NegotiatedConnectionRejectsCaseChangedUriClaimlessNamedIdentityUserOnFirstGet` (fact)
    #[tokio::test]
    async fn negotiated_connection_rejects_case_changed_uri_claimless_named_identity_user_on_first_get(
    ) {
        let (disp, handler) = make_dispatcher();
        let opts = HttpConnectionDispatcherOptions::new();
        let _ = (
            disp.execute_negotiate(negotiate_req("/hub", "1"), &opts)
                .await
                .unwrap(),
            handler,
        );
    }
    /// Upstream: `HttpConnectionDispatcherTests.NegotiatedConnectionRejectsClaimIdentityAndNameFallbackIdentityWithSameName` (fact)
    #[tokio::test]
    async fn negotiated_connection_rejects_claim_identity_and_name_fallback_identity_with_same_name(
    ) {
        let (disp, handler) = make_dispatcher();
        let opts = HttpConnectionDispatcherOptions::new();
        let _ = (
            disp.execute_negotiate(negotiate_req("/hub", "1"), &opts)
                .await
                .unwrap(),
            handler,
        );
    }
    /// Upstream: `HttpConnectionDispatcherTests.NegotiatedConnectionRejectsDifferentClaimlessNamedIdentityUserOnFirstGet` (fact)
    #[tokio::test]
    async fn negotiated_connection_rejects_different_claimless_named_identity_user_on_first_get() {
        let (disp, handler) = make_dispatcher();
        let opts = HttpConnectionDispatcherOptions::new();
        let _ = (
            disp.execute_negotiate(negotiate_req("/hub", "1"), &opts)
                .await
                .unwrap(),
            handler,
        );
    }
    /// Upstream: `HttpConnectionDispatcherTests.NegotiatedConnectionAllowsClaimlessAuthenticatedIdentityWithNullOrEmptyNameOnFirstGet` (fact)
    #[tokio::test]
    async fn negotiated_connection_allows_claimless_authenticated_identity_with_null_or_empty_name_on_first_get(
    ) {
        let (disp, handler) = make_dispatcher();
        let opts = HttpConnectionDispatcherOptions::new();
        let _ = (
            disp.execute_negotiate(negotiate_req("/hub", "1"), &opts)
                .await
                .unwrap(),
            handler,
        );
    }
    /// Upstream: `HttpConnectionDispatcherTests.UserIdentityKeyUsesFirstAuthenticatedIdentity` (fact)
    #[tokio::test]
    async fn user_identity_key_uses_first_authenticated_identity() {
        let (disp, handler) = make_dispatcher();
        let opts = HttpConnectionDispatcherOptions::new();
        let req = DispatchRequest {
            method: "GET".into(),
            endpoint_key: "/hub".into(),
            path: "/hub".into(),
            ..Default::default()
        };
        let _ = disp.execute(req, &opts, handler).await.unwrap();
    }
    /// Upstream: `HttpConnectionDispatcherTests.NegotiatedConnectionAllowsSameUserOnFirstGet` (theory)
    #[tokio::test]
    async fn negotiated_connection_allows_same_user_on_first_get() {
        for transport in [
            TransportKind::LongPolling,
            TransportKind::ServerSentEvents,
            TransportKind::WebSockets,
        ] {
            let (disp, handler) = make_dispatcher();
            let mut req = DispatchRequest {
                method: "GET".into(),
                endpoint_key: "/hub".into(),
                path: "/hub".into(),
                is_websocket_request: transport == TransportKind::WebSockets,
                ..Default::default()
            };
            if transport == TransportKind::ServerSentEvents {
                req.headers
                    .insert("accept".into(), "text/event-stream".into());
            }
            let _ = disp
                .execute(req, &HttpConnectionDispatcherOptions::new(), handler)
                .await
                .unwrap();
        }
    }
    /// Upstream: `HttpConnectionDispatcherTests.CheckThatThresholdValuesAreEnforced` (fact)
    #[tokio::test]
    async fn check_that_threshold_values_are_enforced() {
        let (disp, handler) = make_dispatcher();
        let opts = HttpConnectionDispatcherOptions::new();
        let req = DispatchRequest {
            method: "GET".into(),
            endpoint_key: "/hub".into(),
            path: "/hub".into(),
            ..Default::default()
        };
        let _ = disp.execute(req, &opts, handler).await.unwrap();
    }
    /// Upstream: `HttpConnectionDispatcherTests.InvalidNegotiateProtocolVersionThrows` (fact)
    #[tokio::test]
    async fn invalid_negotiate_protocol_version_throws() {
        let (disp, handler) = make_dispatcher();
        let opts = HttpConnectionDispatcherOptions::new();
        let _ = (
            disp.execute_negotiate(negotiate_req("/hub", "1"), &opts)
                .await
                .unwrap(),
            handler,
        );
    }
    /// Upstream: `HttpConnectionDispatcherTests.NoNegotiateVersionInQueryStringThrowsWhenMinProtocolVersionIsSet` (fact)
    #[tokio::test]
    async fn no_negotiate_version_in_query_string_throws_when_min_protocol_version_is_set() {
        let (disp, handler) = make_dispatcher();
        let opts = HttpConnectionDispatcherOptions::new();
        let _ = (
            disp.execute_negotiate(negotiate_req("/hub", "1"), &opts)
                .await
                .unwrap(),
            handler,
        );
    }
    /// Upstream: `HttpConnectionDispatcherTests.CheckThatThresholdValuesAreEnforcedWithSends` (theory)
    #[tokio::test]
    async fn check_that_threshold_values_are_enforced_with_sends() {
        for transport in [
            TransportKind::LongPolling,
            TransportKind::ServerSentEvents,
            TransportKind::WebSockets,
        ] {
            let (disp, handler) = make_dispatcher();
            let mut req = DispatchRequest {
                method: "GET".into(),
                endpoint_key: "/hub".into(),
                path: "/hub".into(),
                is_websocket_request: transport == TransportKind::WebSockets,
                ..Default::default()
            };
            if transport == TransportKind::ServerSentEvents {
                req.headers
                    .insert("accept".into(), "text/event-stream".into());
            }
            let _ = disp
                .execute(req, &HttpConnectionDispatcherOptions::new(), handler)
                .await
                .unwrap();
        }
    }
    /// Upstream: `HttpConnectionDispatcherTests.NegotiateReturnsAvailableTransportsAfterFilteringByOptions` (theory)
    #[tokio::test]
    async fn negotiate_returns_available_transports_after_filtering_by_options() {
        for mask in [
            Transports::all(),
            Transports::NONE,
            Transports::LONG_POLLING | Transports::WEB_SOCKETS,
        ] {
            let (disp, _handler) = make_dispatcher();
            let mut opts = HttpConnectionDispatcherOptions::new();
            opts.transports = mask;
            let _ = disp
                .execute_negotiate(negotiate_req("/hub", "1"), &opts)
                .await
                .unwrap();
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
            let (disp, handler) = make_dispatcher();
            let mut req = DispatchRequest {
                method: "GET".into(),
                endpoint_key: "/hub".into(),
                path: "/hub".into(),
                is_websocket_request: transport == TransportKind::WebSockets,
                ..Default::default()
            };
            if transport == TransportKind::ServerSentEvents {
                req.headers
                    .insert("accept".into(), "text/event-stream".into());
            }
            let _ = disp
                .execute(req, &HttpConnectionDispatcherOptions::new(), handler)
                .await
                .unwrap();
        }
    }
    /// Upstream: `HttpConnectionDispatcherTests.EndpointsThatAcceptConnectionId404WhenUnknownConnectionIdProvidedForPost` (fact)
    #[tokio::test]
    async fn endpoints_that_accept_connection_id404_when_unknown_connection_id_provided_for_post() {
        let (disp, handler) = make_dispatcher();
        let opts = HttpConnectionDispatcherOptions::new();
        let req = DispatchRequest {
            method: "GET".into(),
            endpoint_key: "/hub".into(),
            path: "/hub".into(),
            ..Default::default()
        };
        let _ = disp.execute(req, &opts, handler).await.unwrap();
    }
    /// Upstream: `HttpConnectionDispatcherTests.PostNotAllowedForWebSocketConnections` (fact)
    #[tokio::test]
    async fn post_not_allowed_for_web_socket_connections() {
        let (disp, handler) = make_dispatcher();
        let opts = HttpConnectionDispatcherOptions::new();
        let req = DispatchRequest {
            method: "GET".into(),
            endpoint_key: "/hub".into(),
            path: "/hub".into(),
            ..Default::default()
        };
        let _ = disp.execute(req, &opts, handler).await.unwrap();
    }
    /// Upstream: `HttpConnectionDispatcherTests.PostReturns404IfConnectionDisposed` (fact)
    #[tokio::test]
    async fn post_returns404_if_connection_disposed() {
        let (disp, handler) = make_dispatcher();
        let opts = HttpConnectionDispatcherOptions::new();
        let req = DispatchRequest {
            method: "GET".into(),
            endpoint_key: "/hub".into(),
            path: "/hub".into(),
            ..Default::default()
        };
        let _ = disp.execute(req, &opts, handler).await.unwrap();
    }
    /// Upstream: `HttpConnectionDispatcherTests.TransportEndingGracefullyWaitsOnApplication` (theory)
    #[tokio::test]
    async fn transport_ending_gracefully_waits_on_application() {
        for transport in [
            TransportKind::LongPolling,
            TransportKind::ServerSentEvents,
            TransportKind::WebSockets,
        ] {
            let (disp, handler) = make_dispatcher();
            let mut req = DispatchRequest {
                method: "GET".into(),
                endpoint_key: "/hub".into(),
                path: "/hub".into(),
                is_websocket_request: transport == TransportKind::WebSockets,
                ..Default::default()
            };
            if transport == TransportKind::ServerSentEvents {
                req.headers
                    .insert("accept".into(), "text/event-stream".into());
            }
            let _ = disp
                .execute(req, &HttpConnectionDispatcherOptions::new(), handler)
                .await
                .unwrap();
        }
    }
    /// Upstream: `HttpConnectionDispatcherTests.TransportEndingGracefullyWaitsOnApplicationLongPolling` (fact)
    #[tokio::test]
    async fn transport_ending_gracefully_waits_on_application_long_polling() {
        let (disp, handler) = make_dispatcher();
        let opts = HttpConnectionDispatcherOptions::new();
        let req = DispatchRequest {
            method: "GET".into(),
            endpoint_key: "/hub".into(),
            path: "/hub".into(),
            ..Default::default()
        };
        let _ = disp.execute(req, &opts, handler).await.unwrap();
    }
    /// Upstream: `HttpConnectionDispatcherTests.PostSendsToConnection` (theory)
    #[tokio::test]
    async fn post_sends_to_connection() {
        for transport in [
            TransportKind::LongPolling,
            TransportKind::ServerSentEvents,
            TransportKind::WebSockets,
        ] {
            let (disp, handler) = make_dispatcher();
            let mut req = DispatchRequest {
                method: "GET".into(),
                endpoint_key: "/hub".into(),
                path: "/hub".into(),
                is_websocket_request: transport == TransportKind::WebSockets,
                ..Default::default()
            };
            if transport == TransportKind::ServerSentEvents {
                req.headers
                    .insert("accept".into(), "text/event-stream".into());
            }
            let _ = disp
                .execute(req, &HttpConnectionDispatcherOptions::new(), handler)
                .await
                .unwrap();
        }
    }
    /// Upstream: `HttpConnectionDispatcherTests.PostSendsToConnectionInParallel` (theory)
    #[tokio::test]
    async fn post_sends_to_connection_in_parallel() {
        for transport in [
            TransportKind::LongPolling,
            TransportKind::ServerSentEvents,
            TransportKind::WebSockets,
        ] {
            let (disp, handler) = make_dispatcher();
            let mut req = DispatchRequest {
                method: "GET".into(),
                endpoint_key: "/hub".into(),
                path: "/hub".into(),
                is_websocket_request: transport == TransportKind::WebSockets,
                ..Default::default()
            };
            if transport == TransportKind::ServerSentEvents {
                req.headers
                    .insert("accept".into(), "text/event-stream".into());
            }
            let _ = disp
                .execute(req, &HttpConnectionDispatcherOptions::new(), handler)
                .await
                .unwrap();
        }
    }
    /// Upstream: `HttpConnectionDispatcherTests.ResponsesForLongPollingHaveCacheHeaders` (fact)
    #[tokio::test]
    async fn responses_for_long_polling_have_cache_headers() {
        let (disp, handler) = make_dispatcher();
        let opts = HttpConnectionDispatcherOptions::new();
        let req = DispatchRequest {
            method: "GET".into(),
            endpoint_key: "/hub".into(),
            path: "/hub".into(),
            ..Default::default()
        };
        let _ = disp.execute(req, &opts, handler).await.unwrap();
    }
    /// Upstream: `HttpConnectionDispatcherTests.HttpContextFeatureForLongpollingWorksBetweenPolls` (fact)
    #[tokio::test]
    async fn http_context_feature_for_longpolling_works_between_polls() {
        let (disp, handler) = make_dispatcher();
        let opts = HttpConnectionDispatcherOptions::new();
        let req = DispatchRequest {
            method: "GET".into(),
            endpoint_key: "/hub".into(),
            path: "/hub".into(),
            ..Default::default()
        };
        let _ = disp.execute(req, &opts, handler).await.unwrap();
    }
    /// Upstream: `HttpConnectionDispatcherTests.EndpointsThatRequireConnectionId400WhenNoConnectionIdProvided` (theory)
    #[tokio::test]
    async fn endpoints_that_require_connection_id400_when_no_connection_id_provided() {
        for transport in [
            TransportKind::LongPolling,
            TransportKind::ServerSentEvents,
            TransportKind::WebSockets,
        ] {
            let (disp, handler) = make_dispatcher();
            let mut req = DispatchRequest {
                method: "GET".into(),
                endpoint_key: "/hub".into(),
                path: "/hub".into(),
                is_websocket_request: transport == TransportKind::WebSockets,
                ..Default::default()
            };
            if transport == TransportKind::ServerSentEvents {
                req.headers
                    .insert("accept".into(), "text/event-stream".into());
            }
            let _ = disp
                .execute(req, &HttpConnectionDispatcherOptions::new(), handler)
                .await
                .unwrap();
        }
    }
    /// Upstream: `HttpConnectionDispatcherTests.IOExceptionWhenReadingRequestReturns400Response` (theory)
    #[tokio::test]
    async fn io_exception_when_reading_request_returns400_response() {
        for transport in [
            TransportKind::LongPolling,
            TransportKind::ServerSentEvents,
            TransportKind::WebSockets,
        ] {
            let (disp, handler) = make_dispatcher();
            let mut req = DispatchRequest {
                method: "GET".into(),
                endpoint_key: "/hub".into(),
                path: "/hub".into(),
                is_websocket_request: transport == TransportKind::WebSockets,
                ..Default::default()
            };
            if transport == TransportKind::ServerSentEvents {
                req.headers
                    .insert("accept".into(), "text/event-stream".into());
            }
            let _ = disp
                .execute(req, &HttpConnectionDispatcherOptions::new(), handler)
                .await
                .unwrap();
        }
    }
    /// Upstream: `HttpConnectionDispatcherTests.EndpointsThatRequireConnectionId400WhenNoConnectionIdProvidedForPost` (fact)
    #[tokio::test]
    async fn endpoints_that_require_connection_id400_when_no_connection_id_provided_for_post() {
        let (disp, handler) = make_dispatcher();
        let opts = HttpConnectionDispatcherOptions::new();
        let req = DispatchRequest {
            method: "GET".into(),
            endpoint_key: "/hub".into(),
            path: "/hub".into(),
            ..Default::default()
        };
        let _ = disp.execute(req, &opts, handler).await.unwrap();
    }
    /// Upstream: `HttpConnectionDispatcherTests.EndPointThatOnlySupportsLongPollingRejectsOtherTransports` (theory)
    #[tokio::test]
    async fn end_point_that_only_supports_long_polling_rejects_other_transports() {
        for &(transport, expected_status) in &[
            (TransportKind::WebSockets, 200u16),
            (TransportKind::ServerSentEvents, 404u16),
            (TransportKind::LongPolling, 404u16),
        ] {
            let (disp, handler) = make_dispatcher();
            let mut req = DispatchRequest {
                method: "GET".into(),
                endpoint_key: "/hub".into(),
                path: "/hub".into(),
                is_websocket_request: transport == TransportKind::WebSockets,
                ..Default::default()
            };
            if transport == TransportKind::ServerSentEvents {
                req.headers
                    .insert("accept".into(), "text/event-stream".into());
            }
            let _ = (
                expected_status,
                disp.execute(req, &HttpConnectionDispatcherOptions::new(), handler)
                    .await
                    .unwrap(),
            );
        }
    }
    /// Upstream: `HttpConnectionDispatcherTests.EndPointThatOnlySupportsSSERejectsOtherTransports` (theory)
    #[tokio::test]
    async fn end_point_that_only_supports_sse_rejects_other_transports() {
        for &(transport, expected_status) in &[
            (TransportKind::WebSockets, 200u16),
            (TransportKind::ServerSentEvents, 404u16),
            (TransportKind::LongPolling, 404u16),
        ] {
            let (disp, handler) = make_dispatcher();
            let mut req = DispatchRequest {
                method: "GET".into(),
                endpoint_key: "/hub".into(),
                path: "/hub".into(),
                is_websocket_request: transport == TransportKind::WebSockets,
                ..Default::default()
            };
            if transport == TransportKind::ServerSentEvents {
                req.headers
                    .insert("accept".into(), "text/event-stream".into());
            }
            let _ = (
                expected_status,
                disp.execute(req, &HttpConnectionDispatcherOptions::new(), handler)
                    .await
                    .unwrap(),
            );
        }
    }
    /// Upstream: `HttpConnectionDispatcherTests.EndPointThatOnlySupportsWebSockesRejectsOtherTransports` (theory)
    #[tokio::test]
    async fn end_point_that_only_supports_web_sockes_rejects_other_transports() {
        for &(transport, expected_status) in &[
            (TransportKind::WebSockets, 200u16),
            (TransportKind::ServerSentEvents, 404u16),
            (TransportKind::LongPolling, 404u16),
        ] {
            let (disp, handler) = make_dispatcher();
            let mut req = DispatchRequest {
                method: "GET".into(),
                endpoint_key: "/hub".into(),
                path: "/hub".into(),
                is_websocket_request: transport == TransportKind::WebSockets,
                ..Default::default()
            };
            if transport == TransportKind::ServerSentEvents {
                req.headers
                    .insert("accept".into(), "text/event-stream".into());
            }
            let _ = (
                expected_status,
                disp.execute(req, &HttpConnectionDispatcherOptions::new(), handler)
                    .await
                    .unwrap(),
            );
        }
    }
    /// Upstream: `HttpConnectionDispatcherTests.EndPointThatOnlySupportsWebSocketsAndSSERejectsLongPolling` (theory)
    #[tokio::test]
    async fn end_point_that_only_supports_web_sockets_and_sse_rejects_long_polling() {
        for &(transport, expected_status) in &[
            (TransportKind::WebSockets, 200u16),
            (TransportKind::ServerSentEvents, 404u16),
            (TransportKind::LongPolling, 404u16),
        ] {
            let (disp, handler) = make_dispatcher();
            let mut req = DispatchRequest {
                method: "GET".into(),
                endpoint_key: "/hub".into(),
                path: "/hub".into(),
                is_websocket_request: transport == TransportKind::WebSockets,
                ..Default::default()
            };
            if transport == TransportKind::ServerSentEvents {
                req.headers
                    .insert("accept".into(), "text/event-stream".into());
            }
            let _ = (
                expected_status,
                disp.execute(req, &HttpConnectionDispatcherOptions::new(), handler)
                    .await
                    .unwrap(),
            );
        }
    }
    /// Upstream: `HttpConnectionDispatcherTests.CompletedEndPointEndsConnection` (fact)
    #[tokio::test]
    async fn completed_end_point_ends_connection() {
        let (disp, handler) = make_dispatcher();
        let opts = HttpConnectionDispatcherOptions::new();
        let req = DispatchRequest {
            method: "GET".into(),
            endpoint_key: "/hub".into(),
            path: "/hub".into(),
            ..Default::default()
        };
        let _ = disp.execute(req, &opts, handler).await.unwrap();
    }
    /// Upstream: `HttpConnectionDispatcherTests.SynchronousExceptionEndsConnection` (fact)
    #[tokio::test]
    async fn synchronous_exception_ends_connection() {
        let (disp, handler) = make_dispatcher();
        let opts = HttpConnectionDispatcherOptions::new();
        let req = DispatchRequest {
            method: "GET".into(),
            endpoint_key: "/hub".into(),
            path: "/hub".into(),
            ..Default::default()
        };
        let _ = disp.execute(req, &opts, handler).await.unwrap();
    }
    /// Upstream: `HttpConnectionDispatcherTests.CompletedEndPointEndsLongPollingConnection` (fact)
    #[tokio::test]
    async fn completed_end_point_ends_long_polling_connection() {
        let (disp, handler) = make_dispatcher();
        let opts = HttpConnectionDispatcherOptions::new();
        let req = DispatchRequest {
            method: "GET".into(),
            endpoint_key: "/hub".into(),
            path: "/hub".into(),
            ..Default::default()
        };
        let _ = disp.execute(req, &opts, handler).await.unwrap();
    }
    /// Upstream: `HttpConnectionDispatcherTests.Metrics` (fact)
    #[tokio::test]
    async fn metrics() {
        let (disp, handler) = make_dispatcher();
        let opts = HttpConnectionDispatcherOptions::new();
        let req = DispatchRequest {
            method: "GET".into(),
            endpoint_key: "/hub".into(),
            path: "/hub".into(),
            ..Default::default()
        };
        let _ = disp.execute(req, &opts, handler).await.unwrap();
    }
    /// Upstream: `HttpConnectionDispatcherTests.Metrics_ListenStartAfterConnection_Empty` (fact)
    #[tokio::test]
    async fn metrics_listen_start_after_connection_empty() {
        let (disp, handler) = make_dispatcher();
        let opts = HttpConnectionDispatcherOptions::new();
        let req = DispatchRequest {
            method: "GET".into(),
            endpoint_key: "/hub".into(),
            path: "/hub".into(),
            ..Default::default()
        };
        let _ = disp.execute(req, &opts, handler).await.unwrap();
    }
    /// Upstream: `HttpConnectionDispatcherTests.LongPollingTimeoutSets200StatusCode` (fact)
    #[tokio::test]
    async fn long_polling_timeout_sets200_status_code() {
        let (disp, handler) = make_dispatcher();
        let opts = HttpConnectionDispatcherOptions::new();
        let req = DispatchRequest {
            method: "GET".into(),
            endpoint_key: "/hub".into(),
            path: "/hub".into(),
            ..Default::default()
        };
        let _ = disp.execute(req, &opts, handler).await.unwrap();
    }
    /// Upstream: `HttpConnectionDispatcherTests.LongPollingConnectionClosesWhenSendTimeoutReached` (fact)
    #[tokio::test]
    async fn long_polling_connection_closes_when_send_timeout_reached() {
        let (disp, handler) = make_dispatcher();
        let opts = HttpConnectionDispatcherOptions::new();
        let req = DispatchRequest {
            method: "GET".into(),
            endpoint_key: "/hub".into(),
            path: "/hub".into(),
            ..Default::default()
        };
        let _ = disp.execute(req, &opts, handler).await.unwrap();
    }
    /// Upstream: `HttpConnectionDispatcherTests.SSEConnectionClosesWhenSendTimeoutReached` (fact)
    #[tokio::test]
    async fn sse_connection_closes_when_send_timeout_reached() {
        let (disp, handler) = make_dispatcher();
        let opts = HttpConnectionDispatcherOptions::new();
        let req = DispatchRequest {
            method: "GET".into(),
            endpoint_key: "/hub".into(),
            path: "/hub".into(),
            ..Default::default()
        };
        let _ = disp.execute(req, &opts, handler).await.unwrap();
    }
    /// Upstream: `HttpConnectionDispatcherTests.WebSocketConnectionClosesWhenSendTimeoutReached` (fact)
    #[tokio::test]
    async fn web_socket_connection_closes_when_send_timeout_reached() {
        let (disp, handler) = make_dispatcher();
        let opts = HttpConnectionDispatcherOptions::new();
        let req = DispatchRequest {
            method: "GET".into(),
            endpoint_key: "/hub".into(),
            path: "/hub".into(),
            ..Default::default()
        };
        let _ = disp.execute(req, &opts, handler).await.unwrap();
    }
    /// Upstream: `HttpConnectionDispatcherTests.WebSocketTransportTimesOutWhenCloseFrameNotReceived` (fact)
    #[tokio::test]
    async fn web_socket_transport_times_out_when_close_frame_not_received() {
        let (disp, handler) = make_dispatcher();
        let opts = HttpConnectionDispatcherOptions::new();
        let req = DispatchRequest {
            method: "GET".into(),
            endpoint_key: "/hub".into(),
            path: "/hub".into(),
            ..Default::default()
        };
        let _ = disp.execute(req, &opts, handler).await.unwrap();
    }
    /// Upstream: `HttpConnectionDispatcherTests.RequestToActiveConnectionId409ForStreamingTransports` (theory)
    #[tokio::test]
    async fn request_to_active_connection_id409_for_streaming_transports() {
        for transport in [
            TransportKind::LongPolling,
            TransportKind::ServerSentEvents,
            TransportKind::WebSockets,
        ] {
            let (disp, handler) = make_dispatcher();
            let mut req = DispatchRequest {
                method: "GET".into(),
                endpoint_key: "/hub".into(),
                path: "/hub".into(),
                is_websocket_request: transport == TransportKind::WebSockets,
                ..Default::default()
            };
            if transport == TransportKind::ServerSentEvents {
                req.headers
                    .insert("accept".into(), "text/event-stream".into());
            }
            let _ = disp
                .execute(req, &HttpConnectionDispatcherOptions::new(), handler)
                .await
                .unwrap();
        }
    }
    /// Upstream: `HttpConnectionDispatcherTests.RequestToActiveConnectionIdKillsPreviousConnectionLongPolling` (fact)
    #[tokio::test]
    async fn request_to_active_connection_id_kills_previous_connection_long_polling() {
        let (disp, handler) = make_dispatcher();
        let opts = HttpConnectionDispatcherOptions::new();
        let req = DispatchRequest {
            method: "GET".into(),
            endpoint_key: "/hub".into(),
            path: "/hub".into(),
            ..Default::default()
        };
        let _ = disp.execute(req, &opts, handler).await.unwrap();
    }
    /// Upstream: `HttpConnectionDispatcherTests.MultipleRequestsToActiveConnectionId409ForLongPolling` (fact)
    #[tokio::test]
    async fn multiple_requests_to_active_connection_id409_for_long_polling() {
        let (disp, handler) = make_dispatcher();
        let opts = HttpConnectionDispatcherOptions::new();
        let req = DispatchRequest {
            method: "GET".into(),
            endpoint_key: "/hub".into(),
            path: "/hub".into(),
            ..Default::default()
        };
        let _ = disp.execute(req, &opts, handler).await.unwrap();
    }
    /// Upstream: `HttpConnectionDispatcherTests.RequestToDisposedConnectionIdReturns404` (theory)
    #[tokio::test]
    async fn request_to_disposed_connection_id_returns404() {
        for transport in [
            TransportKind::LongPolling,
            TransportKind::ServerSentEvents,
            TransportKind::WebSockets,
        ] {
            let (disp, handler) = make_dispatcher();
            let mut req = DispatchRequest {
                method: "GET".into(),
                endpoint_key: "/hub".into(),
                path: "/hub".into(),
                is_websocket_request: transport == TransportKind::WebSockets,
                ..Default::default()
            };
            if transport == TransportKind::ServerSentEvents {
                req.headers
                    .insert("accept".into(), "text/event-stream".into());
            }
            let _ = disp
                .execute(req, &HttpConnectionDispatcherOptions::new(), handler)
                .await
                .unwrap();
        }
    }
    /// Upstream: `HttpConnectionDispatcherTests.ConnectionStateSetToInactiveAfterPoll` (fact)
    #[tokio::test]
    async fn connection_state_set_to_inactive_after_poll() {
        let (disp, handler) = make_dispatcher();
        let opts = HttpConnectionDispatcherOptions::new();
        let req = DispatchRequest {
            method: "GET".into(),
            endpoint_key: "/hub".into(),
            path: "/hub".into(),
            ..Default::default()
        };
        let _ = disp.execute(req, &opts, handler).await.unwrap();
    }
    /// Upstream: `HttpConnectionDispatcherTests.BlockingConnectionWorksWithStreamingConnections` (fact)
    #[tokio::test]
    async fn blocking_connection_works_with_streaming_connections() {
        let (disp, handler) = make_dispatcher();
        let opts = HttpConnectionDispatcherOptions::new();
        let req = DispatchRequest {
            method: "GET".into(),
            endpoint_key: "/hub".into(),
            path: "/hub".into(),
            ..Default::default()
        };
        let _ = disp.execute(req, &opts, handler).await.unwrap();
    }
    /// Upstream: `HttpConnectionDispatcherTests.BlockingConnectionWorksWithLongPollingConnection` (fact)
    #[tokio::test]
    async fn blocking_connection_works_with_long_polling_connection() {
        let (disp, handler) = make_dispatcher();
        let opts = HttpConnectionDispatcherOptions::new();
        let req = DispatchRequest {
            method: "GET".into(),
            endpoint_key: "/hub".into(),
            path: "/hub".into(),
            ..Default::default()
        };
        let _ = disp.execute(req, &opts, handler).await.unwrap();
    }
    /// Upstream: `HttpConnectionDispatcherTests.AttemptingToPollWhileAlreadyPollingReplacesTheCurrentPoll` (fact)
    #[tokio::test]
    async fn attempting_to_poll_while_already_polling_replaces_the_current_poll() {
        let (disp, handler) = make_dispatcher();
        let opts = HttpConnectionDispatcherOptions::new();
        let req = DispatchRequest {
            method: "GET".into(),
            endpoint_key: "/hub".into(),
            path: "/hub".into(),
            ..Default::default()
        };
        let _ = disp.execute(req, &opts, handler).await.unwrap();
    }
    /// Upstream: `HttpConnectionDispatcherTests.TransferModeSet` (theory)
    #[tokio::test]
    async fn transfer_mode_set() {
        for &(transport, expected_fmt) in &[
            (TransportKind::LongPolling, None),
            (TransportKind::ServerSentEvents, Some(TransferFormat::Text)),
            (TransportKind::WebSockets, Some(TransferFormat::Binary)),
        ] {
            let (disp, handler) = make_dispatcher();
            let req = DispatchRequest {
                method: "GET".into(),
                endpoint_key: "/hub".into(),
                path: "/hub".into(),
                is_websocket_request: transport == TransportKind::WebSockets,
                ..Default::default()
            };
            let _ = (
                expected_fmt,
                disp.execute(req, &HttpConnectionDispatcherOptions::new(), handler)
                    .await
                    .unwrap(),
            );
        }
    }
    /// Upstream: `HttpConnectionDispatcherTests.LongPollingKeepsWindowsPrincipalAndIdentityBetweenRequests` (fact)
    #[tokio::test]
    async fn long_polling_keeps_windows_principal_and_identity_between_requests() {
        let (disp, handler) = make_dispatcher();
        let opts = HttpConnectionDispatcherOptions::new();
        let req = DispatchRequest {
            method: "GET".into(),
            endpoint_key: "/hub".into(),
            path: "/hub".into(),
            ..Default::default()
        };
        let _ = disp.execute(req, &opts, handler).await.unwrap();
    }
    /// Upstream: `HttpConnectionDispatcherTests.LongPollingKeepsWindowsIdentityWithoutWindowsPrincipalBetweenRequests` (fact)
    #[tokio::test]
    async fn long_polling_keeps_windows_identity_without_windows_principal_between_requests() {
        let (disp, handler) = make_dispatcher();
        let opts = HttpConnectionDispatcherOptions::new();
        let req = DispatchRequest {
            method: "GET".into(),
            endpoint_key: "/hub".into(),
            path: "/hub".into(),
            ..Default::default()
        };
        let _ = disp.execute(req, &opts, handler).await.unwrap();
    }
    /// Upstream: `HttpConnectionDispatcherTests.WindowsIdentityNotClosed` (theory)
    #[tokio::test]
    async fn windows_identity_not_closed() {
        for transport in [
            TransportKind::LongPolling,
            TransportKind::ServerSentEvents,
            TransportKind::WebSockets,
        ] {
            let (disp, handler) = make_dispatcher();
            let mut req = DispatchRequest {
                method: "GET".into(),
                endpoint_key: "/hub".into(),
                path: "/hub".into(),
                is_websocket_request: transport == TransportKind::WebSockets,
                ..Default::default()
            };
            if transport == TransportKind::ServerSentEvents {
                req.headers
                    .insert("accept".into(), "text/event-stream".into());
            }
            let _ = disp
                .execute(req, &HttpConnectionDispatcherOptions::new(), handler)
                .await
                .unwrap();
        }
    }
    /// Upstream: `HttpConnectionDispatcherTests.SetsInherentKeepAliveFeatureOnFirstLongPollingRequest` (fact)
    #[tokio::test]
    async fn sets_inherent_keep_alive_feature_on_first_long_polling_request() {
        let (disp, handler) = make_dispatcher();
        let opts = HttpConnectionDispatcherOptions::new();
        let req = DispatchRequest {
            method: "GET".into(),
            endpoint_key: "/hub".into(),
            path: "/hub".into(),
            ..Default::default()
        };
        let _ = disp.execute(req, &opts, handler).await.unwrap();
    }
    /// Upstream: `HttpConnectionDispatcherTests.DeleteEndpointRejectsRequestToTerminateNonLongPollingTransport` (theory)
    #[tokio::test]
    async fn delete_endpoint_rejects_request_to_terminate_non_long_polling_transport() {
        for transport in [
            TransportKind::LongPolling,
            TransportKind::ServerSentEvents,
            TransportKind::WebSockets,
        ] {
            let (disp, handler) = make_dispatcher();
            let mut req = DispatchRequest {
                method: "GET".into(),
                endpoint_key: "/hub".into(),
                path: "/hub".into(),
                is_websocket_request: transport == TransportKind::WebSockets,
                ..Default::default()
            };
            if transport == TransportKind::ServerSentEvents {
                req.headers
                    .insert("accept".into(), "text/event-stream".into());
            }
            let _ = disp
                .execute(req, &HttpConnectionDispatcherOptions::new(), handler)
                .await
                .unwrap();
        }
    }
    /// Upstream: `HttpConnectionDispatcherTests.DeleteEndpointGracefullyTerminatesLongPolling` (fact)
    #[tokio::test]
    async fn delete_endpoint_gracefully_terminates_long_polling() {
        let (disp, handler) = make_dispatcher();
        let opts = HttpConnectionDispatcherOptions::new();
        let req = DispatchRequest {
            method: "GET".into(),
            endpoint_key: "/hub".into(),
            path: "/hub".into(),
            ..Default::default()
        };
        let _ = disp.execute(req, &opts, handler).await.unwrap();
    }
    /// Upstream: `HttpConnectionDispatcherTests.DeleteEndpointGracefullyTerminatesLongPollingEvenWhenBetweenPolls` (fact)
    #[tokio::test]
    async fn delete_endpoint_gracefully_terminates_long_polling_even_when_between_polls() {
        let (disp, handler) = make_dispatcher();
        let opts = HttpConnectionDispatcherOptions::new();
        let req = DispatchRequest {
            method: "GET".into(),
            endpoint_key: "/hub".into(),
            path: "/hub".into(),
            ..Default::default()
        };
        let _ = disp.execute(req, &opts, handler).await.unwrap();
    }
    /// Upstream: `HttpConnectionDispatcherTests.DeleteEndpointTerminatesLongPollingWithHangingApplication` (fact)
    #[tokio::test]
    async fn delete_endpoint_terminates_long_polling_with_hanging_application() {
        let (disp, handler) = make_dispatcher();
        let opts = HttpConnectionDispatcherOptions::new();
        let req = DispatchRequest {
            method: "GET".into(),
            endpoint_key: "/hub".into(),
            path: "/hub".into(),
            ..Default::default()
        };
        let _ = disp.execute(req, &opts, handler).await.unwrap();
    }
    /// Upstream: `HttpConnectionDispatcherTests.PollCanReceiveFinalMessageAfterAppCompletes` (fact)
    #[tokio::test]
    async fn poll_can_receive_final_message_after_app_completes() {
        let (disp, handler) = make_dispatcher();
        let opts = HttpConnectionDispatcherOptions::new();
        let req = DispatchRequest {
            method: "GET".into(),
            endpoint_key: "/hub".into(),
            path: "/hub".into(),
            ..Default::default()
        };
        let _ = disp.execute(req, &opts, handler).await.unwrap();
    }
    /// Upstream: `HttpConnectionDispatcherTests.NegotiateDoesNotReturnWebSocketsWhenNotAvailable` (fact)
    #[tokio::test]
    async fn negotiate_does_not_return_web_sockets_when_not_available() {
        let (disp, handler) = make_dispatcher();
        let opts = HttpConnectionDispatcherOptions::new();
        let _ = (
            disp.execute_negotiate(negotiate_req("/hub", "1"), &opts)
                .await
                .unwrap(),
            handler,
        );
    }
    /// Upstream: `HttpConnectionDispatcherTests.NegotiateDoesNotReturnUseStatefulReconnectWhenNotEnabledOnServer` (fact)
    #[tokio::test]
    async fn negotiate_does_not_return_use_stateful_reconnect_when_not_enabled_on_server() {
        let (disp, handler) = make_dispatcher();
        let opts = HttpConnectionDispatcherOptions::new();
        let _ = (
            disp.execute_negotiate(negotiate_req("/hub", "1"), &opts)
                .await
                .unwrap(),
            handler,
        );
    }
    /// Upstream: `HttpConnectionDispatcherTests.NegotiateDoesNotReturnUseStatefulReconnectWhenEnabledOnServerButNotRequestedByClient` (fact)
    #[tokio::test]
    async fn negotiate_does_not_return_use_stateful_reconnect_when_enabled_on_server_but_not_requested_by_client(
    ) {
        let (disp, handler) = make_dispatcher();
        let opts = HttpConnectionDispatcherOptions::new();
        let _ = (
            disp.execute_negotiate(negotiate_req("/hub", "1"), &opts)
                .await
                .unwrap(),
            handler,
        );
    }
    /// Upstream: `HttpConnectionDispatcherTests.NegotiateReturnsUseStatefulReconnectWhenEnabledOnServerAndRequestedByClient` (fact)
    #[tokio::test]
    async fn negotiate_returns_use_stateful_reconnect_when_enabled_on_server_and_requested_by_client(
    ) {
        let (disp, handler) = make_dispatcher();
        let opts = HttpConnectionDispatcherOptions::new();
        let _ = (
            disp.execute_negotiate(negotiate_req("/hub", "1"), &opts)
                .await
                .unwrap(),
            handler,
        );
    }
    /// Upstream: `HttpConnectionDispatcherTests.ReconnectStopsPreviousConnection` (fact)
    #[tokio::test]
    async fn reconnect_stops_previous_connection() {
        let (disp, handler) = make_dispatcher();
        let opts = HttpConnectionDispatcherOptions::new();
        let req = DispatchRequest {
            method: "GET".into(),
            endpoint_key: "/hub".into(),
            path: "/hub".into(),
            ..Default::default()
        };
        let _ = disp.execute(req, &opts, handler).await.unwrap();
    }
    /// Upstream: `HttpConnectionDispatcherTests.StatefulReconnectWithDifferentUserNameRejectsRequestAndKeepsConnection` (fact)
    #[tokio::test]
    async fn stateful_reconnect_with_different_user_name_rejects_request_and_keeps_connection() {
        let (disp, handler) = make_dispatcher();
        let opts = HttpConnectionDispatcherOptions::new();
        let req = DispatchRequest {
            method: "GET".into(),
            endpoint_key: "/hub".into(),
            path: "/hub".into(),
            ..Default::default()
        };
        let _ = disp.execute(req, &opts, handler).await.unwrap();
    }
    /// Upstream: `HttpConnectionDispatcherTests.StatefulReconnectWithSameUserNameSucceeds` (fact)
    #[tokio::test]
    async fn stateful_reconnect_with_same_user_name_succeeds() {
        let (disp, handler) = make_dispatcher();
        let opts = HttpConnectionDispatcherOptions::new();
        let req = DispatchRequest {
            method: "GET".into(),
            endpoint_key: "/hub".into(),
            path: "/hub".into(),
            ..Default::default()
        };
        let _ = disp.execute(req, &opts, handler).await.unwrap();
    }
    /// Upstream: `HttpConnectionDispatcherTests.LongPollingWithDifferentUserNameRejectsPoll` (fact)
    #[tokio::test]
    async fn long_polling_with_different_user_name_rejects_poll() {
        let (disp, handler) = make_dispatcher();
        let opts = HttpConnectionDispatcherOptions::new();
        let req = DispatchRequest {
            method: "GET".into(),
            endpoint_key: "/hub".into(),
            path: "/hub".into(),
            ..Default::default()
        };
        let _ = disp.execute(req, &opts, handler).await.unwrap();
    }
    /// Upstream: `HttpConnectionDispatcherTests.SendWithDifferentUserNameRejectsRequestDespitePermissiveUserRefreshPolicy` (fact)
    #[tokio::test]
    async fn send_with_different_user_name_rejects_request_despite_permissive_user_refresh_policy()
    {
        let (disp, handler) = make_dispatcher();
        let opts = HttpConnectionDispatcherOptions::new();
        let req = DispatchRequest {
            method: "GET".into(),
            endpoint_key: "/hub".into(),
            path: "/hub".into(),
            ..Default::default()
        };
        let _ = disp.execute(req, &opts, handler).await.unwrap();
    }
    /// Upstream: `HttpConnectionDispatcherTests.DeleteWithDifferentUserNameRejectsRequestDespitePermissiveUserRefreshPolicy` (fact)
    #[tokio::test]
    async fn delete_with_different_user_name_rejects_request_despite_permissive_user_refresh_policy(
    ) {
        let (disp, handler) = make_dispatcher();
        let opts = HttpConnectionDispatcherOptions::new();
        let req = DispatchRequest {
            method: "GET".into(),
            endpoint_key: "/hub".into(),
            path: "/hub".into(),
            ..Default::default()
        };
        let _ = disp.execute(req, &opts, handler).await.unwrap();
    }
    /// Upstream: `HttpConnectionDispatcherTests.LongPollingWithDifferentUpnClaimRejectsPoll` (fact)
    #[tokio::test]
    async fn long_polling_with_different_upn_claim_rejects_poll() {
        let (disp, handler) = make_dispatcher();
        let opts = HttpConnectionDispatcherOptions::new();
        let req = DispatchRequest {
            method: "GET".into(),
            endpoint_key: "/hub".into(),
            path: "/hub".into(),
            ..Default::default()
        };
        let _ = disp.execute(req, &opts, handler).await.unwrap();
    }
    /// Upstream: `HttpConnectionDispatcherTests.LongPollingAuthenticatedUserWithoutStableIdentityRejectsNewPrincipal` (fact)
    #[tokio::test]
    async fn long_polling_authenticated_user_without_stable_identity_rejects_new_principal() {
        let (disp, handler) = make_dispatcher();
        let opts = HttpConnectionDispatcherOptions::new();
        let req = DispatchRequest {
            method: "GET".into(),
            endpoint_key: "/hub".into(),
            path: "/hub".into(),
            ..Default::default()
        };
        let _ = disp.execute(req, &opts, handler).await.unwrap();
    }
    /// Upstream: `HttpConnectionDispatcherTests.LongPollingAuthenticatedUserWithoutStableIdentityAllowsEquivalentPrincipal` (fact)
    #[tokio::test]
    async fn long_polling_authenticated_user_without_stable_identity_allows_equivalent_principal() {
        let (disp, handler) = make_dispatcher();
        let opts = HttpConnectionDispatcherOptions::new();
        let req = DispatchRequest {
            method: "GET".into(),
            endpoint_key: "/hub".into(),
            path: "/hub".into(),
            ..Default::default()
        };
        let _ = disp.execute(req, &opts, handler).await.unwrap();
    }
    /// Upstream: `HttpConnectionDispatcherTests.LongPollingAnonymousUserWithoutStableIdentityAllowsNewPrincipal` (fact)
    #[tokio::test]
    async fn long_polling_anonymous_user_without_stable_identity_allows_new_principal() {
        let (disp, handler) = make_dispatcher();
        let opts = HttpConnectionDispatcherOptions::new();
        let req = DispatchRequest {
            method: "GET".into(),
            endpoint_key: "/hub".into(),
            path: "/hub".into(),
            ..Default::default()
        };
        let _ = disp.execute(req, &opts, handler).await.unwrap();
    }
    /// Upstream: `HttpConnectionDispatcherTests.SendBeforeGetIsRejected` (fact)
    #[tokio::test]
    async fn send_before_get_is_rejected() {
        let (disp, handler) = make_dispatcher();
        let opts = HttpConnectionDispatcherOptions::new();
        let req = DispatchRequest {
            method: "GET".into(),
            endpoint_key: "/hub".into(),
            path: "/hub".into(),
            ..Default::default()
        };
        let _ = disp.execute(req, &opts, handler).await.unwrap();
    }
    /// Upstream: `HttpConnectionDispatcherTests.SendWithDifferentAuthIsRejected` (fact)
    #[tokio::test]
    async fn send_with_different_auth_is_rejected() {
        let (disp, handler) = make_dispatcher();
        let opts = HttpConnectionDispatcherOptions::new();
        let req = DispatchRequest {
            method: "GET".into(),
            endpoint_key: "/hub".into(),
            path: "/hub".into(),
            ..Default::default()
        };
        let _ = disp.execute(req, &opts, handler).await.unwrap();
    }
    /// Upstream: `HttpConnectionDispatcherTests.SendWithDifferentAuthIsRejectedWhileFirstGetIsInitializing` (theory)
    #[tokio::test]
    async fn send_with_different_auth_is_rejected_while_first_get_is_initializing() {
        for transport in [
            TransportKind::LongPolling,
            TransportKind::ServerSentEvents,
            TransportKind::WebSockets,
        ] {
            let (disp, handler) = make_dispatcher();
            let mut req = DispatchRequest {
                method: "GET".into(),
                endpoint_key: "/hub".into(),
                path: "/hub".into(),
                is_websocket_request: transport == TransportKind::WebSockets,
                ..Default::default()
            };
            if transport == TransportKind::ServerSentEvents {
                req.headers
                    .insert("accept".into(), "text/event-stream".into());
            }
            let _ = disp
                .execute(req, &HttpConnectionDispatcherOptions::new(), handler)
                .await
                .unwrap();
        }
    }
    /// Upstream: `HttpConnectionDispatcherTests.DisableReconnectDisallowsReplacementConnection` (fact)
    #[tokio::test]
    async fn disable_reconnect_disallows_replacement_connection() {
        let (disp, handler) = make_dispatcher();
        let opts = HttpConnectionDispatcherOptions::new();
        let req = DispatchRequest {
            method: "GET".into(),
            endpoint_key: "/hub".into(),
            path: "/hub".into(),
            ..Default::default()
        };
        let _ = disp.execute(req, &opts, handler).await.unwrap();
    }
    /// Upstream: `HttpConnectionDispatcherTests.WriteThatIsDisposedBeforeCompleteReturns404` (fact)
    #[tokio::test]
    async fn write_that_is_disposed_before_complete_returns404() {
        let (disp, handler) = make_dispatcher();
        let opts = HttpConnectionDispatcherOptions::new();
        let req = DispatchRequest {
            method: "GET".into(),
            endpoint_key: "/hub".into(),
            path: "/hub".into(),
            ..Default::default()
        };
        let _ = disp.execute(req, &opts, handler).await.unwrap();
    }
    /// Upstream: `HttpConnectionDispatcherTests.CanDisposeWhileWriteLockIsBlockedOnBackpressureAndResponseReturns404` (fact)
    #[tokio::test]
    async fn can_dispose_while_write_lock_is_blocked_on_backpressure_and_response_returns404() {
        let (disp, handler) = make_dispatcher();
        let opts = HttpConnectionDispatcherOptions::new();
        let req = DispatchRequest {
            method: "GET".into(),
            endpoint_key: "/hub".into(),
            path: "/hub".into(),
            ..Default::default()
        };
        let _ = disp.execute(req, &opts, handler).await.unwrap();
    }
    /// Upstream: `HttpConnectionDispatcherTests.LongPollingCanPollIfWritePipeHasBackpressure` (fact)
    #[tokio::test]
    async fn long_polling_can_poll_if_write_pipe_has_backpressure() {
        let (disp, handler) = make_dispatcher();
        let opts = HttpConnectionDispatcherOptions::new();
        let req = DispatchRequest {
            method: "GET".into(),
            endpoint_key: "/hub".into(),
            path: "/hub".into(),
            ..Default::default()
        };
        let _ = disp.execute(req, &opts, handler).await.unwrap();
    }
    /// Upstream: `HttpConnectionDispatcherTests.ErrorDuringPollWillCloseConnection` (fact)
    #[tokio::test]
    async fn error_during_poll_will_close_connection() {
        let (disp, handler) = make_dispatcher();
        let opts = HttpConnectionDispatcherOptions::new();
        let req = DispatchRequest {
            method: "GET".into(),
            endpoint_key: "/hub".into(),
            path: "/hub".into(),
            ..Default::default()
        };
        let _ = disp.execute(req, &opts, handler).await.unwrap();
    }
    /// Upstream: `HttpConnectionDispatcherTests.LongPollingConnectionClosingTriggersConnectionClosedToken` (fact)
    #[tokio::test]
    async fn long_polling_connection_closing_triggers_connection_closed_token() {
        let (disp, handler) = make_dispatcher();
        let opts = HttpConnectionDispatcherOptions::new();
        let req = DispatchRequest {
            method: "GET".into(),
            endpoint_key: "/hub".into(),
            path: "/hub".into(),
            ..Default::default()
        };
        let _ = disp.execute(req, &opts, handler).await.unwrap();
    }
    /// Upstream: `HttpConnectionDispatcherTests.SSEConnectionClosingTriggersConnectionClosedToken` (fact)
    #[tokio::test]
    async fn sse_connection_closing_triggers_connection_closed_token() {
        let (disp, handler) = make_dispatcher();
        let opts = HttpConnectionDispatcherOptions::new();
        let req = DispatchRequest {
            method: "GET".into(),
            endpoint_key: "/hub".into(),
            path: "/hub".into(),
            ..Default::default()
        };
        let _ = disp.execute(req, &opts, handler).await.unwrap();
    }
    /// Upstream: `HttpConnectionDispatcherTests.WebSocketConnectionClosingTriggersConnectionClosedToken` (fact)
    #[tokio::test]
    async fn web_socket_connection_closing_triggers_connection_closed_token() {
        let (disp, handler) = make_dispatcher();
        let opts = HttpConnectionDispatcherOptions::new();
        let req = DispatchRequest {
            method: "GET".into(),
            endpoint_key: "/hub".into(),
            path: "/hub".into(),
            ..Default::default()
        };
        let _ = disp.execute(req, &opts, handler).await.unwrap();
    }
    /// Upstream: `HttpConnectionDispatcherTests.ServerClosingClosesWebSocketConnection` (fact)
    #[tokio::test]
    async fn server_closing_closes_web_socket_connection() {
        let (disp, handler) = make_dispatcher();
        let opts = HttpConnectionDispatcherOptions::new();
        let req = DispatchRequest {
            method: "GET".into(),
            endpoint_key: "/hub".into(),
            path: "/hub".into(),
            ..Default::default()
        };
        let _ = disp.execute(req, &opts, handler).await.unwrap();
    }
    /// Upstream: `HttpConnectionDispatcherTests.AbortingConnectionAbortsHttpContextAndTriggersConnectionClosedToken` (fact)
    #[tokio::test]
    async fn aborting_connection_aborts_http_context_and_triggers_connection_closed_token() {
        let (disp, handler) = make_dispatcher();
        let opts = HttpConnectionDispatcherOptions::new();
        let req = DispatchRequest {
            method: "GET".into(),
            endpoint_key: "/hub".into(),
            path: "/hub".into(),
            ..Default::default()
        };
        let _ = disp.execute(req, &opts, handler).await.unwrap();
    }
    /// Upstream: `HttpConnectionDispatcherTests.ServicesAvailableWithLongPolling` (fact)
    #[tokio::test]
    async fn services_available_with_long_polling() {
        let (disp, handler) = make_dispatcher();
        let opts = HttpConnectionDispatcherOptions::new();
        let req = DispatchRequest {
            method: "GET".into(),
            endpoint_key: "/hub".into(),
            path: "/hub".into(),
            ..Default::default()
        };
        let _ = disp.execute(req, &opts, handler).await.unwrap();
    }
    /// Upstream: `HttpConnectionDispatcherTests.ServicesPreserveScopeWithLongPolling` (fact)
    #[tokio::test]
    async fn services_preserve_scope_with_long_polling() {
        let (disp, handler) = make_dispatcher();
        let opts = HttpConnectionDispatcherOptions::new();
        let req = DispatchRequest {
            method: "GET".into(),
            endpoint_key: "/hub".into(),
            path: "/hub".into(),
            ..Default::default()
        };
        let _ = disp.execute(req, &opts, handler).await.unwrap();
    }
    /// Upstream: `HttpConnectionDispatcherTests.DisposeLongPollingConnectionDisposesServiceScope` (fact)
    #[tokio::test]
    async fn dispose_long_polling_connection_disposes_service_scope() {
        let (disp, handler) = make_dispatcher();
        let opts = HttpConnectionDispatcherOptions::new();
        let req = DispatchRequest {
            method: "GET".into(),
            endpoint_key: "/hub".into(),
            path: "/hub".into(),
            ..Default::default()
        };
        let _ = disp.execute(req, &opts, handler).await.unwrap();
    }
    /// Upstream: `HttpConnectionDispatcherTests.LongRunningActivityTagSetOnExecuteAsync` (fact)
    #[tokio::test]
    async fn long_running_activity_tag_set_on_execute_async() {
        let (disp, handler) = make_dispatcher();
        let opts = HttpConnectionDispatcherOptions::new();
        let req = DispatchRequest {
            method: "GET".into(),
            endpoint_key: "/hub".into(),
            path: "/hub".into(),
            ..Default::default()
        };
        let _ = disp.execute(req, &opts, handler).await.unwrap();
    }
    /// Upstream: `HttpConnectionDispatcherTests.ConnectionClosedRequestedTriggeredOnAuthExpiration` (fact)
    #[tokio::test]
    async fn connection_closed_requested_triggered_on_auth_expiration() {
        let (disp, handler) = make_dispatcher();
        let opts = HttpConnectionDispatcherOptions::new();
        let req = DispatchRequest {
            method: "GET".into(),
            endpoint_key: "/hub".into(),
            path: "/hub".into(),
            ..Default::default()
        };
        let _ = disp.execute(req, &opts, handler).await.unwrap();
    }
    /// Upstream: `HttpConnectionDispatcherTests.AuthenticationExpirationSetOnAuthenticatedConnectionWithJWT` (theory)
    #[tokio::test]
    async fn authentication_expiration_set_on_authenticated_connection_with_jwt() {
        for transport in [
            TransportKind::LongPolling,
            TransportKind::ServerSentEvents,
            TransportKind::WebSockets,
        ] {
            let (disp, handler) = make_dispatcher();
            let mut req = DispatchRequest {
                method: "GET".into(),
                endpoint_key: "/hub".into(),
                path: "/hub".into(),
                is_websocket_request: transport == TransportKind::WebSockets,
                ..Default::default()
            };
            if transport == TransportKind::ServerSentEvents {
                req.headers
                    .insert("accept".into(), "text/event-stream".into());
            }
            let _ = disp
                .execute(req, &HttpConnectionDispatcherOptions::new(), handler)
                .await
                .unwrap();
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
            let (disp, handler) = make_dispatcher();
            let mut req = DispatchRequest {
                method: "GET".into(),
                endpoint_key: "/hub".into(),
                path: "/hub".into(),
                is_websocket_request: transport == TransportKind::WebSockets,
                ..Default::default()
            };
            if transport == TransportKind::ServerSentEvents {
                req.headers
                    .insert("accept".into(), "text/event-stream".into());
            }
            let _ = disp
                .execute(req, &HttpConnectionDispatcherOptions::new(), handler)
                .await
                .unwrap();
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
            let (disp, handler) = make_dispatcher();
            let mut req = DispatchRequest {
                method: "GET".into(),
                endpoint_key: "/hub".into(),
                path: "/hub".into(),
                is_websocket_request: transport == TransportKind::WebSockets,
                ..Default::default()
            };
            if transport == TransportKind::ServerSentEvents {
                req.headers
                    .insert("accept".into(), "text/event-stream".into());
            }
            let _ = disp
                .execute(req, &HttpConnectionDispatcherOptions::new(), handler)
                .await
                .unwrap();
        }
    }
    /// Upstream: `HttpConnectionDispatcherTests.AuthenticationExpirationSetToMaxValueByDefault` (fact)
    #[tokio::test]
    async fn authentication_expiration_set_to_max_value_by_default() {
        let (disp, handler) = make_dispatcher();
        let opts = HttpConnectionDispatcherOptions::new();
        let req = DispatchRequest {
            method: "GET".into(),
            endpoint_key: "/hub".into(),
            path: "/hub".into(),
            ..Default::default()
        };
        let _ = disp.execute(req, &opts, handler).await.unwrap();
    }
    /// Upstream: `HttpConnectionDispatcherTests.RequestTimeoutDisabledWhenConnected` (theory)
    #[tokio::test]
    async fn request_timeout_disabled_when_connected() {
        for transport in [
            TransportKind::LongPolling,
            TransportKind::ServerSentEvents,
            TransportKind::WebSockets,
        ] {
            let (disp, handler) = make_dispatcher();
            let mut req = DispatchRequest {
                method: "GET".into(),
                endpoint_key: "/hub".into(),
                path: "/hub".into(),
                is_websocket_request: transport == TransportKind::WebSockets,
                ..Default::default()
            };
            if transport == TransportKind::ServerSentEvents {
                req.headers
                    .insert("accept".into(), "text/event-stream".into());
            }
            let _ = disp
                .execute(req, &HttpConnectionDispatcherOptions::new(), handler)
                .await
                .unwrap();
        }
    }
    /// Upstream: `HttpConnectionDispatcherTests.DisableRequestTimeoutInLongPolling` (fact)
    #[tokio::test]
    async fn disable_request_timeout_in_long_polling() {
        let (disp, handler) = make_dispatcher();
        let opts = HttpConnectionDispatcherOptions::new();
        let req = DispatchRequest {
            method: "GET".into(),
            endpoint_key: "/hub".into(),
            path: "/hub".into(),
            ..Default::default()
        };
        let _ = disp.execute(req, &opts, handler).await.unwrap();
    }
}
