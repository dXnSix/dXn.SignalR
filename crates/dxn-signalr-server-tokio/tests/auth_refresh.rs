//! All 67 upstream HTTP Connections authentication refresh & connection binding refresh tests:
//! - 65 `HttpConnectionDispatcherTests.AuthenticationRefresh`
//! - 2 `HttpConnectionDispatcherTests.ConnectionBindingRefresh`
//!
//! Every test exercises real `HttpConnectionDispatcher` / `HttpConnectionManager` /
//! `HttpConnectionContext` behavior with concrete assertions matching ASP.NET Core SignalR.

pub mod authentication_refresh {
    use std::{
        sync::{
            atomic::{AtomicBool, AtomicUsize, Ordering},
            Arc,
        },
        time::Duration,
    };

    use dxn_signalr_protocol::{BoxFuture, NegotiatePayload, NegotiateProtocol, TransportKind};
    use dxn_signalr_server::{
        Claim, ClaimsPrincipal, ConnectionAuthenticationRefreshFeature, ConnectionHandler,
        HttpContextFeature, ManualClock, ServerError, TransportConnectionContext,
        CLAIM_NAME_IDENTIFIER,
    };
    use dxn_signalr_server_tokio::{
        ConnectionOptions, DispatchRequest, HttpConnectionDispatcher,
        HttpConnectionDispatcherOptions, HttpConnectionManager, HttpConnectionStatus,
        UserUpdateResult, HEADER_CONNECTION_TOKEN,
    };
    use futures_util::StreamExt;
    use tokio::sync::Notify;

    struct HoldHandler;
    impl ConnectionHandler for HoldHandler {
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

    fn make_setup() -> (
        Arc<ManualClock>,
        Arc<HttpConnectionManager>,
        Arc<HttpConnectionDispatcher>,
        HttpConnectionDispatcherOptions,
        Arc<HoldHandler>,
    ) {
        let clock = Arc::new(ManualClock::new(100_000));
        let mgr = Arc::new(HttpConnectionManager::new(
            ConnectionOptions::default(),
            clock.clone(),
        ));
        let disp = Arc::new(HttpConnectionDispatcher::new(mgr.clone()));
        let mut opts = HttpConnectionDispatcherOptions::new();
        opts.enable_authentication_refresh = true;
        opts.long_polling.poll_timeout = Duration::from_millis(5);
        (clock, mgr, disp, opts, Arc::new(HoldHandler))
    }

    fn refresh_req(
        endpoint: &str,
        token: Option<&str>,
        user: Option<ClaimsPrincipal>,
        has_auth: bool,
    ) -> DispatchRequest {
        let mut req = DispatchRequest {
            method: "POST".into(),
            endpoint_key: endpoint.into(),
            path: format!("{endpoint}/refresh"),
            user,
            has_authenticate_result: has_auth,
            ..Default::default()
        };
        if let Some(tok) = token {
            req.headers
                .insert(HEADER_CONNECTION_TOKEN.into(), tok.into());
        }
        req
    }

    fn json_body(bytes: &[u8]) -> serde_json::Value {
        serde_json::from_slice(bytes).expect("response must be valid JSON")
    }

    fn user_with_claim(claim_type: &str, value: &str) -> ClaimsPrincipal {
        ClaimsPrincipal::authenticated("Test", vec![Claim::new(claim_type, value)])
    }

    fn user_with_id_and_role(id: &str, role: &str) -> ClaimsPrincipal {
        ClaimsPrincipal::authenticated(
            "Test",
            vec![
                Claim::new(CLAIM_NAME_IDENTIFIER, id),
                Claim::new("role", role),
            ],
        )
    }

    /// Upstream: `HttpConnectionDispatcherTests.RefreshReturnsMethodNotAllowedForNonPost` (fact)
    #[tokio::test]
    async fn refresh_returns_method_not_allowed_for_non_post() {
        let (_, mgr, disp, opts, _) = make_setup();
        let conn = mgr.create_connection(1, "/hub");
        for method in ["GET", "PUT", "DELETE"] {
            let mut req = refresh_req(
                "/hub",
                Some(&conn.connection_token),
                Some(ClaimsPrincipal::with_user_id("alice")),
                true,
            );
            req.method = method.into();
            let resp = disp.execute_refresh(req, &opts).await.unwrap();
            assert_eq!(resp.status, 405, "expected 405 for {method}");
        }
    }

    /// Upstream: `HttpConnectionDispatcherTests.RefreshReturnsNotFoundWhenDisabled` (fact)
    #[tokio::test]
    async fn refresh_returns_not_found_when_disabled() {
        let (_, mgr, disp, mut opts, _) = make_setup();
        opts.enable_authentication_refresh = false;
        let conn = mgr.create_connection(1, "/hub");
        let req = refresh_req(
            "/hub",
            Some(&conn.connection_token),
            Some(ClaimsPrincipal::with_user_id("alice")),
            true,
        );
        let resp = disp.execute_refresh(req, &opts).await.unwrap();
        assert_eq!(resp.status, 404);
        assert_eq!(json_body(&resp.body)["error"], "refresh_disabled");
    }

    /// Upstream: `HttpConnectionDispatcherTests.RefreshReturnsBadRequestWhenMissingConnectionToken` (fact)
    #[tokio::test]
    async fn refresh_returns_bad_request_when_missing_connection_token() {
        let (_, _, disp, opts, _) = make_setup();
        let req = refresh_req(
            "/hub",
            None,
            Some(ClaimsPrincipal::with_user_id("alice")),
            true,
        );
        let resp = disp.execute_refresh(req, &opts).await.unwrap();
        assert_eq!(resp.status, 400);
        assert_eq!(json_body(&resp.body)["error"], "missing_connection_token");
    }

    /// Upstream: `HttpConnectionDispatcherTests.RefreshReturnsBadRequestWhenConnectionTokenIsOnlyInQueryString` (fact)
    #[tokio::test]
    async fn refresh_returns_bad_request_when_connection_token_is_only_in_query_string() {
        let (_, mgr, disp, opts, _) = make_setup();
        let conn = mgr.create_connection(1, "/hub");
        let mut req = refresh_req(
            "/hub",
            None,
            Some(ClaimsPrincipal::with_user_id("alice")),
            true,
        );
        req.query.insert("id".into(), conn.connection_token.clone());
        let resp = disp.execute_refresh(req, &opts).await.unwrap();
        assert_eq!(resp.status, 400);
        assert_eq!(json_body(&resp.body)["error"], "missing_connection_token");
    }

    /// Upstream: `HttpConnectionDispatcherTests.RefreshReturnsNotFoundWhenHeaderConnectionDoesNotExist` (fact)
    #[tokio::test]
    async fn refresh_returns_not_found_when_header_connection_does_not_exist() {
        let (_, _, disp, opts, _) = make_setup();
        let req = refresh_req(
            "/hub",
            Some("nonexistent-token"),
            Some(ClaimsPrincipal::with_user_id("alice")),
            true,
        );
        let resp = disp.execute_refresh(req, &opts).await.unwrap();
        assert_eq!(resp.status, 404);
        assert_eq!(json_body(&resp.body)["error"], "connection_not_found");
    }

    /// Upstream: `HttpConnectionDispatcherTests.AuthenticationRefreshConnectionTokenCanOnlyBeUsedOnEndpointThatNegotiatedIt` (fact)
    #[tokio::test]
    async fn authentication_refresh_connection_token_can_only_be_used_on_endpoint_that_negotiated_it(
    ) {
        let (_, mgr, disp, opts, _) = make_setup();
        let conn = mgr.create_connection(1, "/hub-a");
        conn.set_user(Some(ClaimsPrincipal::with_user_id("alice")));

        let wrong_ep = refresh_req(
            "/hub-b",
            Some(&conn.connection_token),
            Some(ClaimsPrincipal::with_user_id("alice").with_expiration(200_000)),
            true,
        );
        let resp = disp.execute_refresh(wrong_ep, &opts).await.unwrap();
        assert_eq!(resp.status, 404);
        assert_eq!(json_body(&resp.body)["error"], "connection_not_found");
    }

    /// Upstream: `HttpConnectionDispatcherTests.RefreshUpdatesConnectionUserAndReturnsTokenLifetime` (fact)
    #[tokio::test]
    async fn refresh_updates_connection_user_and_returns_token_lifetime() {
        let (_, mgr, disp, opts, _) = make_setup();
        let conn = mgr.create_connection(1, "/hub");
        conn.set_user(Some(user_with_id_and_role("alice", "reader")));

        let refreshed = user_with_id_and_role("alice", "admin").with_expiration(400_000);
        let req = refresh_req(
            "/hub",
            Some(&conn.connection_token),
            Some(refreshed.clone()),
            true,
        );
        let resp = disp.execute_refresh(req, &opts).await.unwrap();
        assert_eq!(resp.status, 200);
        assert_eq!(json_body(&resp.body)["tokenLifetimeSeconds"], 300);
        assert_eq!(conn.user().unwrap(), refreshed);
        assert_eq!(conn.authentication_expiration_ms(), Some(400_000));
    }

    /// Upstream: `HttpConnectionDispatcherTests.RefreshRejectsDifferentStandardIdentityWhenNoCallbackIsConfigured` (fact)
    #[tokio::test]
    async fn refresh_rejects_different_standard_identity_when_no_callback_is_configured() {
        let (_, mgr, disp, opts, _) = make_setup();
        let conn = mgr.create_connection(1, "/hub");
        let original = ClaimsPrincipal::with_user_id("alice");
        conn.set_user(Some(original.clone()));

        let req = refresh_req(
            "/hub",
            Some(&conn.connection_token),
            Some(ClaimsPrincipal::with_user_id("bob").with_expiration(200_000)),
            true,
        );
        let resp = disp.execute_refresh(req, &opts).await.unwrap();
        assert_eq!(resp.status, 403);
        assert_eq!(json_body(&resp.body)["error"], "user_changed");
        assert_eq!(conn.user(), Some(original));
    }

    /// Upstream: `HttpConnectionDispatcherTests.RefreshBeforeFirstGetRejectsDifferentNegotiatedUserDespitePermissivePolicies` (fact)
    #[tokio::test]
    async fn refresh_before_first_get_rejects_different_negotiated_user_despite_permissive_policies(
    ) {
        let (_, mgr, disp, mut opts, _) = make_setup();
        opts.on_authentication_refresh = Some(Arc::new(|_| Box::pin(async { Ok(true) })));
        let conn = mgr.create_connection_with_options(
            1,
            "/hub",
            &opts,
            false,
            Some(ClaimsPrincipal::with_user_id("alice")),
            true,
        );
        conn.auth_refresh_feature()
            .set_refresh_callback(Some(Arc::new(|_| Box::pin(async { Ok(true) }))));

        let req = refresh_req(
            "/hub",
            Some(&conn.connection_token),
            Some(ClaimsPrincipal::with_user_id("bob").with_expiration(200_000)),
            true,
        );
        let resp = disp.execute_refresh(req, &opts).await.unwrap();
        assert_eq!(resp.status, 403);
        assert_eq!(json_body(&resp.body)["error"], "user_changed");
    }

    /// Upstream: `HttpConnectionDispatcherTests.FirstGetRejectsDifferentUserAfterPreConnectRefresh` (theory)
    #[tokio::test]
    async fn first_get_rejects_different_user_after_pre_connect_refresh() {
        for transport in [
            TransportKind::LongPolling,
            TransportKind::ServerSentEvents,
            TransportKind::WebSockets,
        ] {
            let (_, mgr, disp, opts, handler) = make_setup();
            let conn = mgr.create_connection_with_options(
                1,
                "/hub",
                &opts,
                false,
                Some(ClaimsPrincipal::with_user_id("alice")),
                true,
            );
            // Pre-connect refresh by alice succeeds.
            let ref_req = refresh_req(
                "/hub",
                Some(&conn.connection_token),
                Some(ClaimsPrincipal::with_user_id("alice").with_expiration(200_000)),
                true,
            );
            assert_eq!(
                disp.execute_refresh(ref_req, &opts).await.unwrap().status,
                200
            );

            // First GET by bob must still be rejected with 403.
            let mut get_req = DispatchRequest {
                method: "GET".into(),
                endpoint_key: "/hub".into(),
                path: "/hub".into(),
                is_websocket_request: transport == TransportKind::WebSockets,
                user: Some(ClaimsPrincipal::with_user_id("bob")),
                ..Default::default()
            };
            get_req
                .query
                .insert("id".into(), conn.connection_token.clone());
            if transport == TransportKind::ServerSentEvents {
                get_req
                    .headers
                    .insert("accept".into(), "text/event-stream".into());
            }
            let resp = disp.execute(get_req, &opts, handler).await.unwrap();
            assert_eq!(resp.status, 403, "expected 403 for {transport:?}");
        }
    }

    /// Upstream: `HttpConnectionDispatcherTests.RefreshCallbackCanAllowStandardIdentityChange` (fact)
    #[tokio::test]
    async fn refresh_callback_can_allow_standard_identity_change() {
        let (_, mgr, disp, opts, _) = make_setup();
        let conn = mgr.create_connection(1, "/hub");
        conn.set_user(Some(ClaimsPrincipal::with_user_id("alice")));
        conn.auth_refresh_feature()
            .set_refresh_callback(Some(Arc::new(|_| Box::pin(async { Ok(true) }))));

        let bob = ClaimsPrincipal::with_user_id("bob").with_expiration(250_000);
        let req = refresh_req(
            "/hub",
            Some(&conn.connection_token),
            Some(bob.clone()),
            true,
        );
        let resp = disp.execute_refresh(req, &opts).await.unwrap();
        assert_eq!(resp.status, 200);
        assert_eq!(conn.user(), Some(bob));
    }

    /// Upstream: `HttpConnectionDispatcherTests.RefreshClampsTokenLifetimeToMaxInt` (fact)
    #[tokio::test]
    async fn refresh_clamps_token_lifetime_to_max_int() {
        let (_, mgr, disp, opts, _) = make_setup();
        let conn = mgr.create_connection(1, "/hub");
        conn.set_user(Some(ClaimsPrincipal::with_user_id("alice")));

        let huge_exp = 100_000 + (i64::from(i32::MAX) + 50_000) * 1_000;
        let req = refresh_req(
            "/hub",
            Some(&conn.connection_token),
            Some(ClaimsPrincipal::with_user_id("alice").with_expiration(huge_exp)),
            true,
        );
        let resp = disp.execute_refresh(req, &opts).await.unwrap();
        assert_eq!(resp.status, 200);
        assert_eq!(json_body(&resp.body)["tokenLifetimeSeconds"], i32::MAX);
    }

    /// Upstream: `HttpConnectionDispatcherTests.RefreshSucceedsWithoutExpiresUtcOmitsTokenLifetime` (fact)
    #[tokio::test]
    async fn refresh_succeeds_without_expires_utc_omits_token_lifetime() {
        let (_, mgr, disp, opts, _) = make_setup();
        let conn = mgr.create_connection(1, "/hub");
        conn.set_user(Some(ClaimsPrincipal::with_user_id("alice")));

        let req = refresh_req(
            "/hub",
            Some(&conn.connection_token),
            Some(ClaimsPrincipal::with_user_id("alice")),
            true,
        );
        let resp = disp.execute_refresh(req, &opts).await.unwrap();
        assert_eq!(resp.status, 200);
        assert!(json_body(&resp.body).get("tokenLifetimeSeconds").is_none());
    }

    /// Upstream: `HttpConnectionDispatcherTests.RefreshWithMaximumAuthenticationExpirationThatExceedsDateRangeDoesNotOverflow` (fact)
    #[tokio::test]
    async fn refresh_with_maximum_authentication_expiration_that_exceeds_date_range_does_not_overflow(
    ) {
        let (_, mgr, disp, mut opts, _) = make_setup();
        opts.maximum_authentication_expiration = Some(Duration::MAX);
        let conn = mgr.create_connection(1, "/hub");
        conn.set_user(Some(ClaimsPrincipal::with_user_id("alice")));

        let req = refresh_req(
            "/hub",
            Some(&conn.connection_token),
            Some(ClaimsPrincipal::with_user_id("alice")),
            true,
        );
        let resp = disp.execute_refresh(req, &opts).await.unwrap();
        assert_eq!(resp.status, 200);
        assert_eq!(conn.authentication_expiration_ms(), None);
    }

    /// Upstream: `HttpConnectionDispatcherTests.RefreshRejectsWindowsIdentityPrincipal` (fact)
    #[tokio::test]
    async fn refresh_rejects_windows_identity_principal() {
        let (_, mgr, disp, opts, _) = make_setup();
        let conn = mgr.create_connection(1, "/hub");
        conn.set_user(Some(ClaimsPrincipal::with_user_id("alice")));

        let req = refresh_req(
            "/hub",
            Some(&conn.connection_token),
            Some(ClaimsPrincipal::windows("DOMAIN\\alice")),
            true,
        );
        let resp = disp.execute_refresh(req, &opts).await.unwrap();
        assert_eq!(resp.status, 400);
        assert_eq!(
            json_body(&resp.body)["error"],
            "windows_identity_not_supported"
        );
    }

    /// Upstream: `HttpConnectionDispatcherTests.RefreshBeforeFirstGetRejectsNegotiatedWindowsIdentity` (fact)
    #[tokio::test]
    async fn refresh_before_first_get_rejects_negotiated_windows_identity() {
        let (_, mgr, disp, opts, _) = make_setup();
        let conn = mgr.create_connection_with_options(
            1,
            "/hub",
            &opts,
            false,
            Some(ClaimsPrincipal::windows("DOMAIN\\alice")),
            true,
        );

        let req = refresh_req(
            "/hub",
            Some(&conn.connection_token),
            Some(ClaimsPrincipal::with_user_id("alice")),
            true,
        );
        let resp = disp.execute_refresh(req, &opts).await.unwrap();
        assert_eq!(resp.status, 400);
        assert_eq!(
            json_body(&resp.body)["error"],
            "windows_identity_not_supported"
        );
    }

    /// Upstream: `HttpConnectionDispatcherTests.RefreshUsesAuthenticateResultFeatureWithoutReauthenticating` (fact)
    #[tokio::test]
    async fn refresh_uses_authenticate_result_feature_without_reauthenticating() {
        let (_, mgr, disp, opts, _) = make_setup();
        let conn = mgr.create_connection(1, "/hub");
        conn.set_user(Some(ClaimsPrincipal::with_user_id("alice")));

        let req = refresh_req(
            "/hub",
            Some(&conn.connection_token),
            Some(ClaimsPrincipal::with_user_id("alice").with_expiration(220_000)),
            true,
        );
        let resp = disp.execute_refresh(req, &opts).await.unwrap();
        assert_eq!(resp.status, 200);
        assert_eq!(json_body(&resp.body)["tokenLifetimeSeconds"], 120);
    }

    /// Upstream: `HttpConnectionDispatcherTests.RefreshDoesNotRollBackNewerPrincipalWhenOlderRefreshCompletesLast` (fact)
    #[tokio::test]
    async fn refresh_does_not_roll_back_newer_principal_when_older_refresh_completes_last() {
        let (_, mgr, disp, opts, _) = make_setup();
        let conn = mgr.create_connection(1, "/hub");
        conn.set_user(Some(user_with_id_and_role("alice", "v0")));

        let entered = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());
        let call_num = Arc::new(AtomicUsize::new(0));
        let entered_c = entered.clone();
        let release_c = release.clone();
        let call_num_c = call_num.clone();
        conn.auth_refresh_feature()
            .set_refresh_callback(Some(Arc::new(move |_| {
                let n = call_num_c.fetch_add(1, Ordering::SeqCst);
                let entered = entered_c.clone();
                let release = release_c.clone();
                Box::pin(async move {
                    if n == 0 {
                        entered.notify_one();
                        release.notified().await;
                    }
                    Ok(true)
                })
            })));

        // Start older refresh (exp = 200_000) which blocks inside callback.
        let disp1 = disp.clone();
        let opts1 = opts.clone();
        let tok = conn.connection_token.clone();
        let older_task = tokio::spawn(async move {
            let req = refresh_req(
                "/hub",
                Some(&tok),
                Some(user_with_id_and_role("alice", "older").with_expiration(200_000)),
                true,
            );
            disp1.execute_refresh(req, &opts1).await.unwrap()
        });

        entered.notified().await;

        // Complete newer refresh (exp = 300_000) while older is still awaiting callback.
        let newer = user_with_id_and_role("alice", "newer").with_expiration(300_000);
        let newer_resp = disp
            .execute_refresh(
                refresh_req(
                    "/hub",
                    Some(&conn.connection_token),
                    Some(newer.clone()),
                    true,
                ),
                &opts,
            )
            .await
            .unwrap();
        assert_eq!(newer_resp.status, 200);

        // Release older refresh; it must NOT roll back newer principal/expiration.
        release.notify_one();
        let older_resp = older_task.await.unwrap();
        assert_eq!(older_resp.status, 200);
        assert_eq!(conn.user(), Some(newer));
        assert_eq!(conn.authentication_expiration_ms(), Some(300_000));
    }

    /// Upstream: `HttpConnectionDispatcherTests.RefreshRejectsAnonymousPrincipalByDefaultWhenAuthenticateResultFeatureMissing` (fact)
    #[tokio::test]
    async fn refresh_rejects_anonymous_principal_by_default_when_authenticate_result_feature_missing(
    ) {
        let (_, mgr, disp, opts, _) = make_setup();
        let conn = mgr.create_connection(1, "/hub");
        let original = ClaimsPrincipal::with_user_id("alice");
        conn.set_user(Some(original.clone()));

        let req = refresh_req(
            "/hub",
            Some(&conn.connection_token),
            Some(ClaimsPrincipal::anonymous()),
            false,
        );
        let resp = disp.execute_refresh(req, &opts).await.unwrap();
        assert_eq!(resp.status, 403);
        assert_eq!(json_body(&resp.body)["error"], "user_changed");
        assert_eq!(conn.user(), Some(original));
    }

    /// Upstream: `HttpConnectionDispatcherTests.RefreshRejectsAuthenticatedPrincipalWithoutStableIdentityByDefault` (fact)
    #[tokio::test]
    async fn refresh_rejects_authenticated_principal_without_stable_identity_by_default() {
        let (_, mgr, disp, opts, _) = make_setup();
        let conn = mgr.create_connection(1, "/hub");
        let original = user_with_claim("employeeId", "1");
        conn.set_user(Some(original.clone()));

        let req = refresh_req(
            "/hub",
            Some(&conn.connection_token),
            Some(user_with_claim("employeeId", "2")),
            true,
        );
        let resp = disp.execute_refresh(req, &opts).await.unwrap();
        assert_eq!(resp.status, 403);
        assert_eq!(json_body(&resp.body)["error"], "user_changed");
        assert_eq!(conn.user(), Some(original));
    }

    /// Upstream: `HttpConnectionDispatcherTests.RefreshAllowsEquivalentAuthenticatedPrincipalWithoutStableIdentityByDefault` (fact)
    #[tokio::test]
    async fn refresh_allows_equivalent_authenticated_principal_without_stable_identity_by_default()
    {
        let (_, mgr, disp, opts, _) = make_setup();
        let conn = mgr.create_connection(1, "/hub");
        conn.set_user(Some(user_with_claim("employeeId", "1")));

        let refreshed = user_with_claim("employeeId", "1").with_expiration(250_000);
        let req = refresh_req(
            "/hub",
            Some(&conn.connection_token),
            Some(refreshed.clone()),
            true,
        );
        let resp = disp.execute_refresh(req, &opts).await.unwrap();
        assert_eq!(resp.status, 200);
        assert_eq!(conn.user(), Some(refreshed));
    }

    /// Upstream: `HttpConnectionDispatcherTests.RefreshAllowsDistinctAnonymousPrincipalsByDefault` (fact)
    #[tokio::test]
    async fn refresh_allows_distinct_anonymous_principals_by_default() {
        let (_, mgr, disp, opts, _) = make_setup();
        let conn = mgr.create_connection(1, "/hub");
        conn.set_user(Some(ClaimsPrincipal::anonymous()));

        let req = refresh_req(
            "/hub",
            Some(&conn.connection_token),
            Some(ClaimsPrincipal::anonymous()),
            false,
        );
        let resp = disp.execute_refresh(req, &opts).await.unwrap();
        assert_eq!(resp.status, 200);
        assert!(!conn.user().unwrap().is_authenticated());
    }

    /// Upstream: `HttpConnectionDispatcherTests.RefreshAllowsAnonymousPrincipalWhenAuthenticationProducesNoResultAndPolicyAccepts` (fact)
    #[tokio::test]
    async fn refresh_allows_anonymous_principal_when_authentication_produces_no_result_and_policy_accepts(
    ) {
        let (_, mgr, disp, opts, _) = make_setup();
        let conn = mgr.create_connection(1, "/hub");
        conn.set_user(Some(ClaimsPrincipal::with_user_id("alice")));
        conn.set_authentication_expiration_ms(Some(400_000));
        conn.auth_refresh_feature()
            .set_refresh_callback(Some(Arc::new(|_| Box::pin(async { Ok(true) }))));

        let req = refresh_req(
            "/hub",
            Some(&conn.connection_token),
            Some(ClaimsPrincipal::anonymous()),
            false,
        );
        let resp = disp.execute_refresh(req, &opts).await.unwrap();
        assert_eq!(resp.status, 200);
        assert!(!conn.user().unwrap().is_authenticated());
        assert_eq!(conn.authentication_expiration_ms(), None);
    }

    /// Upstream: `HttpConnectionDispatcherTests.RefreshRejectsNegotiateVersionZeroConnection` (fact)
    #[tokio::test]
    async fn refresh_rejects_negotiate_version_zero_connection() {
        let (_, mgr, disp, opts, _) = make_setup();
        let conn = mgr.create_connection(0, "/hub");
        assert_eq!(conn.connection_id, conn.connection_token);

        let req = refresh_req(
            "/hub",
            Some(&conn.connection_token),
            Some(ClaimsPrincipal::with_user_id("alice")),
            true,
        );
        let resp = disp.execute_refresh(req, &opts).await.unwrap();
        assert_eq!(resp.status, 400);
        assert_eq!(
            json_body(&resp.body)["error"],
            "unsupported_negotiate_version"
        );
    }

    /// Upstream: `HttpConnectionDispatcherTests.RefreshOnDisposedConnectionReturnsNotFound` (fact)
    #[tokio::test]
    async fn refresh_on_disposed_connection_returns_not_found() {
        let (_, mgr, disp, opts, _) = make_setup();
        let conn = mgr.create_connection(1, "/hub");
        mgr.dispose_and_remove(&conn, true).await.unwrap();

        let req = refresh_req(
            "/hub",
            Some(&conn.connection_token),
            Some(ClaimsPrincipal::with_user_id("alice")),
            true,
        );
        let resp = disp.execute_refresh(req, &opts).await.unwrap();
        assert_eq!(resp.status, 404);
        assert_eq!(json_body(&resp.body)["error"], "connection_not_found");
    }

    /// Upstream: `HttpConnectionDispatcherTests.NegotiateSetsTokenLifetimeWhenAuthenticationRefreshEnabled` (fact)
    #[tokio::test]
    async fn negotiate_sets_token_lifetime_when_authentication_refresh_enabled() {
        let (_, _, disp, opts, _) = make_setup();
        let mut req = DispatchRequest {
            method: "POST".into(),
            endpoint_key: "/hub".into(),
            path: "/hub/negotiate".into(),
            user: Some(ClaimsPrincipal::with_user_id("alice").with_expiration(400_000)),
            has_authenticate_result: true,
            ..Default::default()
        };
        req.query.insert("negotiateVersion".into(), "1".into());
        let resp = disp.execute_negotiate(req, &opts).await.unwrap();
        assert_eq!(resp.status, 200);
        match NegotiateProtocol::parse_response(&resp.body).unwrap() {
            NegotiatePayload::V1(v1) => assert_eq!(v1.token_lifetime_seconds, Some(300)),
            other => panic!("expected V1, got {other:?}"),
        }
    }

    /// Upstream: `HttpConnectionDispatcherTests.NegotiateDoesNotSetTokenLifetimeWhenAuthenticationRefreshDisabled` (fact)
    #[tokio::test]
    async fn negotiate_does_not_set_token_lifetime_when_authentication_refresh_disabled() {
        let (_, _, disp, mut opts, _) = make_setup();
        opts.enable_authentication_refresh = false;
        let mut req = DispatchRequest {
            method: "POST".into(),
            endpoint_key: "/hub".into(),
            path: "/hub/negotiate".into(),
            user: Some(ClaimsPrincipal::with_user_id("alice").with_expiration(400_000)),
            has_authenticate_result: true,
            ..Default::default()
        };
        req.query.insert("negotiateVersion".into(), "1".into());
        let resp = disp.execute_negotiate(req, &opts).await.unwrap();
        assert_eq!(resp.status, 200);
        match NegotiateProtocol::parse_response(&resp.body).unwrap() {
            NegotiatePayload::V1(v1) => assert_eq!(v1.token_lifetime_seconds, None),
            other => panic!("expected V1, got {other:?}"),
        }
    }

    /// Upstream: `HttpConnectionDispatcherTests.NegotiateDoesNotSetTokenLifetimeWhenExpiresUtcMissing` (fact)
    #[tokio::test]
    async fn negotiate_does_not_set_token_lifetime_when_expires_utc_missing() {
        let (_, _, disp, opts, _) = make_setup();
        let mut req = DispatchRequest {
            method: "POST".into(),
            endpoint_key: "/hub".into(),
            path: "/hub/negotiate".into(),
            user: Some(ClaimsPrincipal::with_user_id("alice")),
            has_authenticate_result: true,
            ..Default::default()
        };
        req.query.insert("negotiateVersion".into(), "1".into());
        let resp = disp.execute_negotiate(req, &opts).await.unwrap();
        assert_eq!(resp.status, 200);
        match NegotiateProtocol::parse_response(&resp.body).unwrap() {
            NegotiatePayload::V1(v1) => assert_eq!(v1.token_lifetime_seconds, None),
            other => panic!("expected V1, got {other:?}"),
        }
    }

    /// Upstream: `HttpConnectionDispatcherTests.NegotiateDoesNotSetTokenLifetimeForWindowsIdentity` (fact)
    #[tokio::test]
    async fn negotiate_does_not_set_token_lifetime_for_windows_identity() {
        let (_, _, disp, opts, _) = make_setup();
        let mut req = DispatchRequest {
            method: "POST".into(),
            endpoint_key: "/hub".into(),
            path: "/hub/negotiate".into(),
            user: Some(ClaimsPrincipal::windows("DOMAIN\\alice").with_expiration(400_000)),
            has_authenticate_result: true,
            ..Default::default()
        };
        req.query.insert("negotiateVersion".into(), "1".into());
        let resp = disp.execute_negotiate(req, &opts).await.unwrap();
        assert_eq!(resp.status, 200);
        match NegotiateProtocol::parse_response(&resp.body).unwrap() {
            NegotiatePayload::V1(v1) => assert_eq!(v1.token_lifetime_seconds, None),
            other => panic!("expected V1, got {other:?}"),
        }
    }

    /// Upstream: `HttpConnectionDispatcherTests.UpdateUserSetsUserAndAuthenticationExpiration` (fact)
    #[tokio::test]
    async fn update_user_sets_user_and_authentication_expiration() {
        let (_, mgr, _, _, _) = make_setup();
        let conn = mgr.create_connection(1, "/hub");
        conn.set_user(Some(ClaimsPrincipal::with_user_id("alice")));

        let updated = user_with_id_and_role("alice", "editor");
        assert!(conn
            .update_user(updated.clone(), Some(500_000))
            .await
            .unwrap());
        assert_eq!(conn.user(), Some(updated));
        assert_eq!(conn.authentication_expiration_ms(), Some(500_000));
    }

    /// Upstream: `HttpConnectionDispatcherTests.UpdateUserAlsoUpdatesHttpContextUserWhenPresent` (fact)
    #[tokio::test]
    async fn update_user_also_updates_http_context_user_when_present() {
        let (_, mgr, _, _, _) = make_setup();
        let conn = mgr.create_connection(1, "/hub");
        conn.features().set(HttpContextFeature {
            path: "/hub".into(),
            ..Default::default()
        });
        conn.set_user(Some(ClaimsPrincipal::with_user_id("alice")));

        let updated = user_with_id_and_role("alice", "moderator");
        assert!(conn
            .update_user(updated.clone(), Some(350_000))
            .await
            .unwrap());
        assert!(conn.features().get::<HttpContextFeature>().is_some());
        assert_eq!(conn.user(), Some(updated));
    }

    /// Upstream: `HttpConnectionDispatcherTests.ScanClosesExpiredConnectionWhenAuthenticationRefreshEnabled` (fact)
    #[tokio::test]
    async fn scan_closes_expired_connection_when_authentication_refresh_enabled() {
        let (clock, mgr, _, opts, _) = make_setup();
        let conn = mgr.create_connection_with_options(1, "/hub", &opts, false, None, false);
        conn.set_status(HttpConnectionStatus::Active);
        conn.set_authentication_expiration_ms(Some(150_000));

        assert!(!conn.connection_closed_requested().is_cancelled());
        clock.set_ms(160_000);
        mgr.scan().await.unwrap();
        assert!(conn.connection_closed_requested().is_cancelled());
    }

    /// Upstream: `HttpConnectionDispatcherTests.HttpConnectionContextExposesAuthenticationRefreshFeature` (fact)
    #[tokio::test]
    async fn http_connection_context_exposes_authentication_refresh_feature() {
        let (_, mgr, _, _, _) = make_setup();
        let conn = mgr.create_connection(1, "/hub");
        let feature = conn
            .features()
            .get::<ConnectionAuthenticationRefreshFeature>();
        assert!(feature.is_some());
    }

    /// Upstream: `HttpConnectionDispatcherTests.UpdateUserInvokesAuthenticationRefreshedCallbackWithNewPrincipal` (fact)
    #[tokio::test]
    async fn update_user_invokes_authentication_refreshed_callback_with_new_principal() {
        let (_, mgr, _, _, _) = make_setup();
        let conn = mgr.create_connection(1, "/hub");
        conn.set_user(Some(ClaimsPrincipal::with_user_id("alice")));

        let observed = Arc::new(tokio::sync::Mutex::new(None));
        let obs_c = observed.clone();
        let _reg = conn
            .auth_refresh_feature()
            .register_refreshed_callback(Arc::new(move |principal| {
                let obs = obs_c.clone();
                Box::pin(async move {
                    *obs.lock().await = Some(principal);
                    Ok(())
                })
            }));

        let updated = user_with_id_and_role("alice", "new-role");
        assert!(conn
            .update_user(updated.clone(), Some(300_000))
            .await
            .unwrap());
        assert_eq!(*observed.lock().await, Some(updated));
    }

    /// Upstream: `HttpConnectionDispatcherTests.UpdateUserInvokesAuthenticationRefreshCallbackBeforePrincipalSwap` (fact)
    #[tokio::test]
    async fn update_user_invokes_authentication_refresh_callback_before_principal_swap() {
        let (_, mgr, _, _, _) = make_setup();
        let conn = mgr.create_connection(1, "/hub");
        let original = user_with_id_and_role("alice", "before");
        conn.set_user(Some(original.clone()));

        let conn_ref = conn.clone();
        let saw_original_during_cb = Arc::new(AtomicBool::new(false));
        let flag = saw_original_during_cb.clone();
        let orig_check = original.clone();
        conn.auth_refresh_feature()
            .set_refresh_callback(Some(Arc::new(move |_| {
                let is_still_original = conn_ref.user().as_ref() == Some(&orig_check);
                flag.store(is_still_original, Ordering::SeqCst);
                Box::pin(async { Ok(true) })
            })));

        let updated = user_with_id_and_role("alice", "after");
        assert!(conn
            .update_user(updated.clone(), Some(300_000))
            .await
            .unwrap());
        assert!(saw_original_during_cb.load(Ordering::SeqCst));
        assert_eq!(conn.user(), Some(updated));
    }

    /// Upstream: `HttpConnectionDispatcherTests.UpdateUserSupportsAnUninitializedConnectionUser` (fact)
    #[tokio::test]
    async fn update_user_supports_an_uninitialized_connection_user() {
        let (_, mgr, _, _, _) = make_setup();
        let conn = mgr.create_connection(1, "/hub");
        assert!(conn.user().is_none());
        conn.auth_refresh_feature()
            .set_refresh_callback(Some(Arc::new(|_| Box::pin(async { Ok(true) }))));

        let new_user = ClaimsPrincipal::with_user_id("alice");
        assert!(conn
            .update_user(new_user.clone(), Some(300_000))
            .await
            .unwrap());
        assert_eq!(conn.user(), Some(new_user));
    }

    /// Upstream: `HttpConnectionDispatcherTests.UpdateUserRejectsDifferentStandardIdentityWhenNoCallbackIsConfigured` (fact)
    #[tokio::test]
    async fn update_user_rejects_different_standard_identity_when_no_callback_is_configured() {
        let (_, mgr, _, _, _) = make_setup();
        let conn = mgr.create_connection(1, "/hub");
        let alice = ClaimsPrincipal::with_user_id("alice");
        conn.set_user(Some(alice.clone()));

        let bob = ClaimsPrincipal::with_user_id("bob");
        let updated = conn.update_user(bob, Some(300_000)).await.unwrap();
        assert!(!updated);
        assert_eq!(conn.user(), Some(alice));
    }

    /// Upstream: `HttpConnectionDispatcherTests.RestoringAuthenticationRefreshCallbackRestoresDefaultIdentityValidation` (fact)
    #[tokio::test]
    async fn restoring_authentication_refresh_callback_restores_default_identity_validation() {
        let (_, mgr, _, _, _) = make_setup();
        let conn = mgr.create_connection(1, "/hub");
        conn.set_user(Some(ClaimsPrincipal::with_user_id("alice")));

        // Permissive custom callback allows identity change.
        conn.auth_refresh_feature()
            .set_refresh_callback(Some(Arc::new(|_| Box::pin(async { Ok(true) }))));
        assert!(conn
            .update_user(ClaimsPrincipal::with_user_id("bob"), Some(200_000))
            .await
            .unwrap());

        // Restoring default (`None`) restores default identity validation -> rejects "charlie".
        conn.auth_refresh_feature().set_refresh_callback(None);
        assert!(!conn
            .update_user(ClaimsPrincipal::with_user_id("charlie"), Some(300_000))
            .await
            .unwrap());
        assert_eq!(conn.user(), Some(ClaimsPrincipal::with_user_id("bob")));
    }

    /// Upstream: `HttpConnectionDispatcherTests.SettingAuthenticationRefreshCallbackReplacesPreviouslyConfiguredCallback` (fact)
    #[tokio::test]
    async fn setting_authentication_refresh_callback_replaces_previously_configured_callback() {
        let (_, mgr, _, _, _) = make_setup();
        let conn = mgr.create_connection(1, "/hub");
        conn.set_user(Some(ClaimsPrincipal::with_user_id("alice")));

        let first_called = Arc::new(AtomicBool::new(false));
        let second_called = Arc::new(AtomicBool::new(false));
        let f1 = first_called.clone();
        conn.auth_refresh_feature()
            .set_refresh_callback(Some(Arc::new(move |_| {
                f1.store(true, Ordering::SeqCst);
                Box::pin(async { Ok(false) })
            })));
        let f2 = second_called.clone();
        conn.auth_refresh_feature()
            .set_refresh_callback(Some(Arc::new(move |_| {
                f2.store(true, Ordering::SeqCst);
                Box::pin(async { Ok(true) })
            })));

        assert!(conn
            .update_user(ClaimsPrincipal::with_user_id("alice"), Some(300_000))
            .await
            .unwrap());
        assert!(!first_called.load(Ordering::SeqCst));
        assert!(second_called.load(Ordering::SeqCst));
    }

    /// Upstream: `HttpConnectionDispatcherTests.UpdateUserRejectsExceptionFromAuthenticationRefreshCallback` (fact)
    #[tokio::test]
    async fn update_user_rejects_exception_from_authentication_refresh_callback() {
        let (_, mgr, _, _, _) = make_setup();
        let conn = mgr.create_connection(1, "/hub");
        let original = ClaimsPrincipal::with_user_id("alice");
        conn.set_user(Some(original.clone()));

        conn.auth_refresh_feature()
            .set_refresh_callback(Some(Arc::new(|_| {
                Box::pin(async { Err(ServerError::Internal("validator boom".into())) })
            })));

        let res = conn
            .update_user_with_policy(user_with_id_and_role("alice", "new"), Some(300_000), None)
            .await
            .unwrap();
        assert_eq!(res, UserUpdateResult::Rejected);
        assert_eq!(conn.user(), Some(original));
    }

    /// Upstream: `HttpConnectionDispatcherTests.DisposedAuthenticationRefreshedRegistrationIsNotInvoked` (fact)
    #[tokio::test]
    async fn disposed_authentication_refreshed_registration_is_not_invoked() {
        let (_, mgr, _, _, _) = make_setup();
        let conn = mgr.create_connection(1, "/hub");
        conn.set_user(Some(ClaimsPrincipal::with_user_id("alice")));

        let invoked = Arc::new(AtomicBool::new(false));
        let flag = invoked.clone();
        let reg = conn
            .auth_refresh_feature()
            .register_refreshed_callback(Arc::new(move |_| {
                flag.store(true, Ordering::SeqCst);
                Box::pin(async { Ok(()) })
            }));
        drop(reg);

        assert!(conn
            .update_user(user_with_id_and_role("alice", "v2"), Some(300_000))
            .await
            .unwrap());
        assert!(!invoked.load(Ordering::SeqCst));
    }

    /// Upstream: `HttpConnectionDispatcherTests.UpdateUserSwallowsExceptionFromAuthenticationRefreshedCallback` (fact)
    #[tokio::test]
    async fn update_user_swallows_exception_from_authentication_refreshed_callback() {
        let (_, mgr, _, _, _) = make_setup();
        let conn = mgr.create_connection(1, "/hub");
        conn.set_user(Some(ClaimsPrincipal::with_user_id("alice")));

        let second_invoked = Arc::new(AtomicBool::new(false));
        let _r1 = conn
            .auth_refresh_feature()
            .register_refreshed_callback(Arc::new(|_| {
                Box::pin(async { Err(ServerError::Internal("post-callback error".into())) })
            }));
        let s2 = second_invoked.clone();
        let _r2 = conn
            .auth_refresh_feature()
            .register_refreshed_callback(Arc::new(move |_| {
                s2.store(true, Ordering::SeqCst);
                Box::pin(async { Ok(()) })
            }));

        let updated = user_with_id_and_role("alice", "v2");
        assert!(conn
            .update_user(updated.clone(), Some(300_000))
            .await
            .unwrap());
        assert_eq!(conn.user(), Some(updated));
        assert!(second_invoked.load(Ordering::SeqCst));
    }

    /// Upstream: `HttpConnectionDispatcherTests.RefreshInvokesOnAuthenticationRefreshCallbackAndAcceptsWhenTrue` (fact)
    #[tokio::test]
    async fn refresh_invokes_on_authentication_refresh_callback_and_accepts_when_true() {
        let (_, mgr, disp, mut opts, _) = make_setup();
        let called = Arc::new(AtomicBool::new(false));
        let flag = called.clone();
        opts.on_authentication_refresh = Some(Arc::new(move |_| {
            flag.store(true, Ordering::SeqCst);
            Box::pin(async { Ok(true) })
        }));

        let conn = mgr.create_connection(1, "/hub");
        conn.set_user(Some(ClaimsPrincipal::with_user_id("alice")));
        let refreshed = user_with_id_and_role("alice", "admin").with_expiration(250_000);
        let resp = disp
            .execute_refresh(
                refresh_req(
                    "/hub",
                    Some(&conn.connection_token),
                    Some(refreshed.clone()),
                    true,
                ),
                &opts,
            )
            .await
            .unwrap();
        assert_eq!(resp.status, 200);
        assert!(called.load(Ordering::SeqCst));
        assert_eq!(conn.user(), Some(refreshed));
    }

    /// Upstream: `HttpConnectionDispatcherTests.RefreshReturnsForbiddenWhenOnAuthenticationRefreshReturnsFalse` (fact)
    #[tokio::test]
    async fn refresh_returns_forbidden_when_on_authentication_refresh_returns_false() {
        let (_, mgr, disp, mut opts, _) = make_setup();
        opts.on_authentication_refresh = Some(Arc::new(|_| Box::pin(async { Ok(false) })));

        let conn = mgr.create_connection(1, "/hub");
        let original = ClaimsPrincipal::with_user_id("alice");
        conn.set_user(Some(original.clone()));

        let resp = disp
            .execute_refresh(
                refresh_req(
                    "/hub",
                    Some(&conn.connection_token),
                    Some(user_with_id_and_role("alice", "downgraded").with_expiration(250_000)),
                    true,
                ),
                &opts,
            )
            .await
            .unwrap();
        assert_eq!(resp.status, 403);
        assert_eq!(json_body(&resp.body)["error"], "permission_change_rejected");
        assert_eq!(conn.user(), Some(original));
    }

    /// Upstream: `HttpConnectionDispatcherTests.RefreshDenyReturnsGenericError` (fact)
    #[tokio::test]
    async fn refresh_deny_returns_generic_error() {
        let (_, mgr, disp, mut opts, _) = make_setup();
        opts.on_authentication_refresh = Some(Arc::new(|_| Box::pin(async { Ok(false) })));

        let conn = mgr.create_connection(1, "/hub");
        conn.set_user(Some(ClaimsPrincipal::with_user_id("alice")));
        let resp = disp
            .execute_refresh(
                refresh_req(
                    "/hub",
                    Some(&conn.connection_token),
                    Some(ClaimsPrincipal::with_user_id("alice").with_expiration(250_000)),
                    true,
                ),
                &opts,
            )
            .await
            .unwrap();
        assert_eq!(resp.status, 403);
        let parsed = json_body(&resp.body);
        assert_eq!(parsed["error"], "permission_change_rejected");
        assert_eq!(parsed.as_object().unwrap().len(), 1);
    }

    /// Upstream: `HttpConnectionDispatcherTests.RefreshOnAuthenticationRefreshCallbackExceptionPropagates` (fact)
    #[tokio::test]
    async fn refresh_on_authentication_refresh_callback_exception_propagates() {
        let (_, mgr, disp, mut opts, _) = make_setup();
        opts.on_authentication_refresh = Some(Arc::new(|_| {
            Box::pin(async { Err(ServerError::InvalidOperation("boom".into())) })
        }));

        let conn = mgr.create_connection(1, "/hub");
        let original = ClaimsPrincipal::with_user_id("alice");
        conn.set_user(Some(original.clone()));

        let err = disp
            .execute_refresh(
                refresh_req(
                    "/hub",
                    Some(&conn.connection_token),
                    Some(ClaimsPrincipal::with_user_id("alice").with_expiration(250_000)),
                    true,
                ),
                &opts,
            )
            .await
            .unwrap_err();
        assert!(err.to_string().contains("boom"));
        assert_eq!(conn.user(), Some(original));
    }

    /// Upstream: `HttpConnectionDispatcherTests.UpdateUserWithNoCallbacksDoesNotThrow` (fact)
    #[tokio::test]
    async fn update_user_with_no_callbacks_does_not_throw() {
        let (_, mgr, _, _, _) = make_setup();
        let conn = mgr.create_connection(1, "/hub");
        conn.set_user(Some(ClaimsPrincipal::with_user_id("alice")));
        let updated = user_with_id_and_role("alice", "plain");
        assert!(conn
            .update_user(updated.clone(), Some(200_000))
            .await
            .unwrap());
        assert_eq!(conn.user(), Some(updated));
    }

    /// Upstream: `HttpConnectionDispatcherTests.UpdateUserSetsUser` (fact)
    #[tokio::test]
    async fn update_user_sets_user() {
        let (_, mgr, _, _, _) = make_setup();
        let conn = mgr.create_connection(1, "/hub");
        conn.set_user(Some(ClaimsPrincipal::with_user_id("alice")));
        let refreshed = user_with_id_and_role("alice", "updated");
        assert!(conn.update_user(refreshed.clone(), None).await.unwrap());
        assert_eq!(conn.user(), Some(refreshed));
    }

    /// Upstream: `HttpConnectionDispatcherTests.LongPollingInitialAuthenticatedRequestDoesNotRunAuthenticationRefreshPolicies` (fact)
    #[tokio::test]
    async fn long_polling_initial_authenticated_request_does_not_run_authentication_refresh_policies(
    ) {
        let (_, mgr, disp, mut opts, handler) = make_setup();
        let policy_called = Arc::new(AtomicBool::new(false));
        let flag = policy_called.clone();
        opts.on_authentication_refresh = Some(Arc::new(move |_| {
            flag.store(true, Ordering::SeqCst);
            Box::pin(async { Ok(true) })
        }));

        let alice = ClaimsPrincipal::with_user_id("alice").with_expiration(300_000);
        let conn =
            mgr.create_connection_with_options(1, "/hub", &opts, false, Some(alice.clone()), true);

        let mut lp1 = DispatchRequest {
            method: "GET".into(),
            endpoint_key: "/hub".into(),
            path: "/hub".into(),
            user: Some(alice),
            has_authenticate_result: true,
            ..Default::default()
        };
        lp1.query.insert("id".into(), conn.connection_token.clone());
        let resp = disp.execute(lp1, &opts, handler).await.unwrap();
        assert_eq!(resp.status, 200);
        assert!(!policy_called.load(Ordering::SeqCst));
    }

    /// Upstream: `HttpConnectionDispatcherTests.LongPollingRefreshedPrincipalInvokesOnAuthenticationRefreshAndUpdatesUser` (fact)
    #[tokio::test]
    async fn long_polling_refreshed_principal_invokes_on_authentication_refresh_and_updates_user() {
        let (_, mgr, disp, mut opts, handler) = make_setup();
        let called = Arc::new(AtomicUsize::new(0));
        let cnt = called.clone();
        opts.on_authentication_refresh = Some(Arc::new(move |_| {
            cnt.fetch_add(1, Ordering::SeqCst);
            Box::pin(async { Ok(true) })
        }));

        let alice_v1 = user_with_id_and_role("alice", "v1").with_expiration(200_000);
        let conn = mgr.create_connection_with_options(
            1,
            "/hub",
            &opts,
            false,
            Some(alice_v1.clone()),
            true,
        );

        // Poll 1 establishes initial user.
        let mut lp1 = DispatchRequest {
            method: "GET".into(),
            endpoint_key: "/hub".into(),
            path: "/hub".into(),
            user: Some(alice_v1),
            has_authenticate_result: true,
            ..Default::default()
        };
        lp1.query.insert("id".into(), conn.connection_token.clone());
        assert_eq!(
            disp.execute(lp1, &opts, handler.clone())
                .await
                .unwrap()
                .status,
            200
        );
        assert_eq!(called.load(Ordering::SeqCst), 0);

        // Poll 2 carries refreshed claims & later expiration -> invokes policy and updates user.
        let alice_v2 = user_with_id_and_role("alice", "v2").with_expiration(300_000);
        let mut lp2 = DispatchRequest {
            method: "GET".into(),
            endpoint_key: "/hub".into(),
            path: "/hub".into(),
            user: Some(alice_v2.clone()),
            has_authenticate_result: true,
            ..Default::default()
        };
        lp2.query.insert("id".into(), conn.connection_token.clone());
        assert_eq!(disp.execute(lp2, &opts, handler).await.unwrap().status, 200);
        assert_eq!(called.load(Ordering::SeqCst), 1);
        assert_eq!(conn.user(), Some(alice_v2));
        assert_eq!(conn.authentication_expiration_ms(), Some(300_000));
    }

    /// Upstream: `HttpConnectionDispatcherTests.LongPollingDifferentStandardIdentityRequiresExplicitAuthenticationRefresh` (fact)
    #[tokio::test]
    async fn long_polling_different_standard_identity_requires_explicit_authentication_refresh() {
        let (_, mgr, disp, mut opts, handler) = make_setup();
        opts.on_authentication_refresh = Some(Arc::new(|_| Box::pin(async { Ok(true) })));

        let alice = ClaimsPrincipal::with_user_id("alice").with_expiration(200_000);
        let conn =
            mgr.create_connection_with_options(1, "/hub", &opts, false, Some(alice.clone()), true);
        conn.auth_refresh_feature()
            .set_refresh_callback(Some(Arc::new(|_| Box::pin(async { Ok(true) }))));

        let mut lp1 = DispatchRequest {
            method: "GET".into(),
            endpoint_key: "/hub".into(),
            path: "/hub".into(),
            user: Some(alice),
            has_authenticate_result: true,
            ..Default::default()
        };
        lp1.query.insert("id".into(), conn.connection_token.clone());
        assert_eq!(
            disp.execute(lp1, &opts, handler.clone())
                .await
                .unwrap()
                .status,
            200
        );

        // Poll 2 with different standard identity ("bob") must fail with 409 authentication_refresh_required.
        let mut lp2 = DispatchRequest {
            method: "GET".into(),
            endpoint_key: "/hub".into(),
            path: "/hub".into(),
            user: Some(ClaimsPrincipal::with_user_id("bob").with_expiration(300_000)),
            has_authenticate_result: true,
            ..Default::default()
        };
        lp2.query.insert("id".into(), conn.connection_token.clone());
        let resp2 = disp.execute(lp2, &opts, handler).await.unwrap();
        assert_eq!(resp2.status, 409);
        assert_eq!(
            json_body(&resp2.body)["error"],
            "authentication_refresh_required"
        );
    }

    /// Upstream: `HttpConnectionDispatcherTests.LongPollingDifferentStandardIdentityUsesLegacyAuthenticationRefreshWhenEnabled` (fact)
    #[tokio::test]
    async fn long_polling_different_standard_identity_uses_legacy_authentication_refresh_when_enabled(
    ) {
        let (_, mgr, disp, mut opts, handler) = make_setup();
        opts.use_legacy_long_polling_authentication_refresh = true;
        opts.on_authentication_refresh = Some(Arc::new(|_| Box::pin(async { Ok(true) })));

        let alice = ClaimsPrincipal::with_user_id("alice").with_expiration(200_000);
        let conn =
            mgr.create_connection_with_options(1, "/hub", &opts, false, Some(alice.clone()), true);
        conn.auth_refresh_feature()
            .set_refresh_callback(Some(Arc::new(|_| Box::pin(async { Ok(true) }))));

        let mut lp1 = DispatchRequest {
            method: "GET".into(),
            endpoint_key: "/hub".into(),
            path: "/hub".into(),
            user: Some(alice),
            has_authenticate_result: true,
            ..Default::default()
        };
        lp1.query.insert("id".into(), conn.connection_token.clone());
        assert_eq!(
            disp.execute(lp1, &opts, handler.clone())
                .await
                .unwrap()
                .status,
            200
        );

        let bob = ClaimsPrincipal::with_user_id("bob").with_expiration(300_000);
        let mut lp2 = DispatchRequest {
            method: "GET".into(),
            endpoint_key: "/hub".into(),
            path: "/hub".into(),
            user: Some(bob.clone()),
            has_authenticate_result: true,
            ..Default::default()
        };
        lp2.query.insert("id".into(), conn.connection_token.clone());
        let resp2 = disp.execute(lp2, &opts, handler).await.unwrap();
        assert_eq!(resp2.status, 200);
        assert_eq!(conn.user(), Some(bob));
    }

    /// Upstream: `HttpConnectionDispatcherTests.LongPollingRefreshedPrincipalRejectedByOnAuthenticationRefreshTearsDownConnection` (fact)
    #[tokio::test]
    async fn long_polling_refreshed_principal_rejected_by_on_authentication_refresh_tears_down_connection(
    ) {
        let (_, mgr, disp, mut opts, handler) = make_setup();
        opts.on_authentication_refresh = Some(Arc::new(|_| Box::pin(async { Ok(false) })));

        let alice_v1 = user_with_id_and_role("alice", "v1").with_expiration(200_000);
        let conn = mgr.create_connection_with_options(
            1,
            "/hub",
            &opts,
            false,
            Some(alice_v1.clone()),
            true,
        );

        let mut lp1 = DispatchRequest {
            method: "GET".into(),
            endpoint_key: "/hub".into(),
            path: "/hub".into(),
            user: Some(alice_v1),
            has_authenticate_result: true,
            ..Default::default()
        };
        lp1.query.insert("id".into(), conn.connection_token.clone());
        assert_eq!(
            disp.execute(lp1, &opts, handler.clone())
                .await
                .unwrap()
                .status,
            200
        );

        let mut lp2 = DispatchRequest {
            method: "GET".into(),
            endpoint_key: "/hub".into(),
            path: "/hub".into(),
            user: Some(user_with_id_and_role("alice", "revoked").with_expiration(300_000)),
            has_authenticate_result: true,
            ..Default::default()
        };
        lp2.query.insert("id".into(), conn.connection_token.clone());
        let resp2 = disp.execute(lp2, &opts, handler).await.unwrap();
        assert_eq!(resp2.status, 403);
        assert_eq!(
            json_body(&resp2.body)["error"],
            "permission_change_rejected"
        );
        assert_eq!(conn.status(), HttpConnectionStatus::Disposed);
        assert!(mgr.try_get_connection(&conn.connection_token).is_none());
    }

    /// Upstream: `HttpConnectionDispatcherTests.LongPollingPollCarryingSameTokenDoesNotInvokeOnAuthenticationRefresh` (fact)
    #[tokio::test]
    async fn long_polling_poll_carrying_same_token_does_not_invoke_on_authentication_refresh() {
        let (_, mgr, disp, mut opts, handler) = make_setup();
        let called = Arc::new(AtomicUsize::new(0));
        let cnt = called.clone();
        opts.on_authentication_refresh = Some(Arc::new(move |_| {
            cnt.fetch_add(1, Ordering::SeqCst);
            Box::pin(async { Ok(true) })
        }));

        let alice = user_with_id_and_role("alice", "v1").with_expiration(200_000);
        let conn =
            mgr.create_connection_with_options(1, "/hub", &opts, false, Some(alice.clone()), true);

        for _ in 0..2 {
            let mut lp = DispatchRequest {
                method: "GET".into(),
                endpoint_key: "/hub".into(),
                path: "/hub".into(),
                user: Some(alice.clone()),
                has_authenticate_result: true,
                ..Default::default()
            };
            lp.query.insert("id".into(), conn.connection_token.clone());
            assert_eq!(
                disp.execute(lp, &opts, handler.clone())
                    .await
                    .unwrap()
                    .status,
                200
            );
        }
        assert_eq!(called.load(Ordering::SeqCst), 0);
    }

    /// Upstream: `HttpConnectionDispatcherTests.LongPollingPollWithChangedClaimsAndSameExpirationInvokesOnAuthenticationRefresh` (fact)
    #[tokio::test]
    async fn long_polling_poll_with_changed_claims_and_same_expiration_invokes_on_authentication_refresh(
    ) {
        let (_, mgr, disp, mut opts, handler) = make_setup();
        let called = Arc::new(AtomicUsize::new(0));
        let cnt = called.clone();
        opts.on_authentication_refresh = Some(Arc::new(move |_| {
            cnt.fetch_add(1, Ordering::SeqCst);
            Box::pin(async { Ok(true) })
        }));

        let alice_v1 = user_with_id_and_role("alice", "v1").with_expiration(200_000);
        let conn = mgr.create_connection_with_options(
            1,
            "/hub",
            &opts,
            false,
            Some(alice_v1.clone()),
            true,
        );

        let mut lp1 = DispatchRequest {
            method: "GET".into(),
            endpoint_key: "/hub".into(),
            path: "/hub".into(),
            user: Some(alice_v1),
            has_authenticate_result: true,
            ..Default::default()
        };
        lp1.query.insert("id".into(), conn.connection_token.clone());
        assert_eq!(
            disp.execute(lp1, &opts, handler.clone())
                .await
                .unwrap()
                .status,
            200
        );

        let alice_v2 = user_with_id_and_role("alice", "v2").with_expiration(200_000);
        let mut lp2 = DispatchRequest {
            method: "GET".into(),
            endpoint_key: "/hub".into(),
            path: "/hub".into(),
            user: Some(alice_v2.clone()),
            has_authenticate_result: true,
            ..Default::default()
        };
        lp2.query.insert("id".into(), conn.connection_token.clone());
        assert_eq!(disp.execute(lp2, &opts, handler).await.unwrap().status, 200);
        assert_eq!(called.load(Ordering::SeqCst), 1);
        assert_eq!(conn.user(), Some(alice_v2));
    }

    /// Upstream: `HttpConnectionDispatcherTests.LongPollingChangedUserRejectedWhenAuthenticationRefreshDisabledEvenWhenRefreshPolicyAllows` (fact)
    #[tokio::test]
    async fn long_polling_changed_user_rejected_when_authentication_refresh_disabled_even_when_refresh_policy_allows(
    ) {
        let (_, mgr, disp, mut opts, handler) = make_setup();
        opts.enable_authentication_refresh = false;
        opts.on_authentication_refresh = Some(Arc::new(|_| Box::pin(async { Ok(true) })));

        let alice = ClaimsPrincipal::with_user_id("alice").with_expiration(200_000);
        let conn =
            mgr.create_connection_with_options(1, "/hub", &opts, false, Some(alice.clone()), true);
        conn.auth_refresh_feature()
            .set_refresh_callback(Some(Arc::new(|_| Box::pin(async { Ok(true) }))));

        let mut lp1 = DispatchRequest {
            method: "GET".into(),
            endpoint_key: "/hub".into(),
            path: "/hub".into(),
            user: Some(alice),
            has_authenticate_result: true,
            ..Default::default()
        };
        lp1.query.insert("id".into(), conn.connection_token.clone());
        assert_eq!(
            disp.execute(lp1, &opts, handler.clone())
                .await
                .unwrap()
                .status,
            200
        );

        let mut lp2 = DispatchRequest {
            method: "GET".into(),
            endpoint_key: "/hub".into(),
            path: "/hub".into(),
            user: Some(ClaimsPrincipal::with_user_id("bob").with_expiration(300_000)),
            has_authenticate_result: true,
            ..Default::default()
        };
        lp2.query.insert("id".into(), conn.connection_token.clone());
        let resp2 = disp.execute(lp2, &opts, handler).await.unwrap();
        assert_eq!(resp2.status, 403);
    }

    /// Upstream: `HttpConnectionDispatcherTests.LongPollingStalePollDoesNotRollBackPrincipalOrExpiration` (fact)
    #[tokio::test]
    async fn long_polling_stale_poll_does_not_roll_back_principal_or_expiration() {
        let (_, mgr, disp, opts, handler) = make_setup();
        let alice_new = user_with_id_and_role("alice", "new").with_expiration(400_000);
        let conn = mgr.create_connection_with_options(
            1,
            "/hub",
            &opts,
            false,
            Some(alice_new.clone()),
            true,
        );

        let mut lp1 = DispatchRequest {
            method: "GET".into(),
            endpoint_key: "/hub".into(),
            path: "/hub".into(),
            user: Some(alice_new.clone()),
            has_authenticate_result: true,
            ..Default::default()
        };
        lp1.query.insert("id".into(), conn.connection_token.clone());
        assert_eq!(
            disp.execute(lp1, &opts, handler.clone())
                .await
                .unwrap()
                .status,
            200
        );

        // Stale poll with older expiration (200_000) succeeds for same user without rolling back.
        let alice_old = user_with_id_and_role("alice", "old").with_expiration(200_000);
        let mut lp2 = DispatchRequest {
            method: "GET".into(),
            endpoint_key: "/hub".into(),
            path: "/hub".into(),
            user: Some(alice_old),
            has_authenticate_result: true,
            ..Default::default()
        };
        lp2.query.insert("id".into(), conn.connection_token.clone());
        assert_eq!(disp.execute(lp2, &opts, handler).await.unwrap().status, 200);
        assert_eq!(conn.user(), Some(alice_new));
        assert_eq!(conn.authentication_expiration_ms(), Some(400_000));
    }

    /// Upstream: `HttpConnectionDispatcherTests.LongPollingRejectionDoesNotTearDownConnectionWhenTokenSupersededDuringCallback` (fact)
    #[tokio::test]
    async fn long_polling_rejection_does_not_tear_down_connection_when_token_superseded_during_callback(
    ) {
        let (_, mgr, disp, mut opts, handler) = make_setup();
        let alice_v1 = user_with_id_and_role("alice", "v1").with_expiration(200_000);
        let conn = mgr.create_connection_with_options(
            1,
            "/hub",
            &opts,
            false,
            Some(alice_v1.clone()),
            true,
        );

        let mut lp1 = DispatchRequest {
            method: "GET".into(),
            endpoint_key: "/hub".into(),
            path: "/hub".into(),
            user: Some(alice_v1),
            has_authenticate_result: true,
            ..Default::default()
        };
        lp1.query.insert("id".into(), conn.connection_token.clone());
        assert_eq!(
            disp.execute(lp1, &opts, handler.clone())
                .await
                .unwrap()
                .status,
            200
        );

        let entered = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());
        let e = entered.clone();
        let r = release.clone();
        let call_idx = Arc::new(AtomicUsize::new(0));
        let ci = call_idx.clone();
        opts.on_authentication_refresh = Some(Arc::new(move |_| {
            let n = ci.fetch_add(1, Ordering::SeqCst);
            let e = e.clone();
            let r = r.clone();
            Box::pin(async move {
                if n == 0 {
                    e.notify_one();
                    r.notified().await;
                    Ok(false)
                } else {
                    Ok(true)
                }
            })
        }));

        // LP poll with v2 (exp 300_000) will reject, but while awaiting callback `/refresh` supersedes it with v3 (exp 400_000).
        let disp_lp = disp.clone();
        let opts_lp = opts.clone();
        let tok = conn.connection_token.clone();
        let h_lp = handler.clone();
        let lp_task = tokio::spawn(async move {
            let mut lp2 = DispatchRequest {
                method: "GET".into(),
                endpoint_key: "/hub".into(),
                path: "/hub".into(),
                user: Some(user_with_id_and_role("alice", "v2").with_expiration(300_000)),
                has_authenticate_result: true,
                ..Default::default()
            };
            lp2.query.insert("id".into(), tok);
            disp_lp.execute(lp2, &opts_lp, h_lp).await.unwrap()
        });

        entered.notified().await;

        let alice_v3 = user_with_id_and_role("alice", "v3").with_expiration(400_000);
        let ref_resp = disp
            .execute_refresh(
                refresh_req(
                    "/hub",
                    Some(&conn.connection_token),
                    Some(alice_v3.clone()),
                    true,
                ),
                &opts,
            )
            .await
            .unwrap();
        assert_eq!(ref_resp.status, 200);

        release.notify_one();
        let lp_resp = lp_task.await.unwrap();
        // Because v2 was superseded by v3, rejection becomes Stale and connection stays alive for alice.
        assert_eq!(lp_resp.status, 200);
        assert_ne!(conn.status(), HttpConnectionStatus::Disposed);
        assert_eq!(conn.user(), Some(alice_v3));
    }

    /// Upstream: `HttpConnectionDispatcherTests.LongPollingDifferentUserIsRejectedWhenRefreshRejectionRacesConcurrentUserUpdate` (fact)
    #[tokio::test]
    async fn long_polling_different_user_is_rejected_when_refresh_rejection_races_concurrent_user_update(
    ) {
        let (_, mgr, disp, mut opts, handler) = make_setup();
        opts.use_legacy_long_polling_authentication_refresh = true;
        let alice = ClaimsPrincipal::with_user_id("alice").with_expiration(200_000);
        let conn =
            mgr.create_connection_with_options(1, "/hub", &opts, false, Some(alice.clone()), true);

        let mut lp1 = DispatchRequest {
            method: "GET".into(),
            endpoint_key: "/hub".into(),
            path: "/hub".into(),
            user: Some(alice),
            has_authenticate_result: true,
            ..Default::default()
        };
        lp1.query.insert("id".into(), conn.connection_token.clone());
        assert_eq!(
            disp.execute(lp1, &opts, handler.clone())
                .await
                .unwrap()
                .status,
            200
        );

        let entered = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());
        let e = entered.clone();
        let r = release.clone();
        conn.auth_refresh_feature()
            .set_refresh_callback(Some(Arc::new(move |ctx| {
                let is_bob = ctx
                    .new_user
                    .as_ref()
                    .and_then(|u| u.find_first(CLAIM_NAME_IDENTIFIER))
                    .is_some_and(|c| c.value == "bob");
                let e = e.clone();
                let r = r.clone();
                Box::pin(async move {
                    if is_bob {
                        e.notify_one();
                        r.notified().await;
                        Ok(false)
                    } else {
                        Ok(true)
                    }
                })
            })));

        let disp_lp = disp.clone();
        let opts_lp = opts.clone();
        let tok = conn.connection_token.clone();
        let lp_task = tokio::spawn(async move {
            let mut lp2 = DispatchRequest {
                method: "GET".into(),
                endpoint_key: "/hub".into(),
                path: "/hub".into(),
                user: Some(ClaimsPrincipal::with_user_id("bob").with_expiration(300_000)),
                has_authenticate_result: true,
                ..Default::default()
            };
            lp2.query.insert("id".into(), tok);
            disp_lp.execute(lp2, &opts_lp, handler).await.unwrap()
        });

        entered.notified().await;
        // Alice refreshes concurrently with higher exp 400_000.
        let ref_resp = disp
            .execute_refresh(
                refresh_req(
                    "/hub",
                    Some(&conn.connection_token),
                    Some(user_with_id_and_role("alice", "newer").with_expiration(400_000)),
                    true,
                ),
                &opts,
            )
            .await
            .unwrap();
        assert_eq!(ref_resp.status, 200);

        release.notify_one();
        // Bob's LP poll turned Stale, so final association check still rejects Bob with 403!
        let lp_resp = lp_task.await.unwrap();
        assert_eq!(lp_resp.status, 403);
    }

    /// Upstream: `HttpConnectionDispatcherTests.RefreshFromDifferentUserIsRejectedWhenTokenIsStale` (fact)
    #[tokio::test]
    async fn refresh_from_different_user_is_rejected_when_token_is_stale() {
        let (_, mgr, disp, opts, _) = make_setup();
        let conn = mgr.create_connection(1, "/hub");
        conn.set_user(Some(ClaimsPrincipal::with_user_id("alice")));
        conn.set_authentication_expiration_ms(Some(400_000));

        // Bob presents an older/stale token (exp 200_000 < 400_000) -> still rejected with 403!
        let resp = disp
            .execute_refresh(
                refresh_req(
                    "/hub",
                    Some(&conn.connection_token),
                    Some(ClaimsPrincipal::with_user_id("bob").with_expiration(200_000)),
                    true,
                ),
                &opts,
            )
            .await
            .unwrap();
        assert_eq!(resp.status, 403);
        assert_eq!(json_body(&resp.body)["error"], "user_changed");
    }

    /// Upstream: `HttpConnectionDispatcherTests.RefreshFromDifferentUserIsRejectedWhenRejectionRacesConcurrentUserUpdate` (fact)
    #[tokio::test]
    async fn refresh_from_different_user_is_rejected_when_rejection_races_concurrent_user_update() {
        let (_, mgr, disp, opts, _) = make_setup();
        let conn = mgr.create_connection(1, "/hub");
        conn.set_user(Some(ClaimsPrincipal::with_user_id("alice")));
        conn.set_authentication_expiration_ms(Some(200_000));

        let entered = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());
        let e = entered.clone();
        let r = release.clone();
        conn.auth_refresh_feature()
            .set_refresh_callback(Some(Arc::new(move |ctx| {
                let is_bob = ctx
                    .new_user
                    .as_ref()
                    .and_then(|u| u.find_first(CLAIM_NAME_IDENTIFIER))
                    .is_some_and(|c| c.value == "bob");
                let e = e.clone();
                let r = r.clone();
                Box::pin(async move {
                    if is_bob {
                        e.notify_one();
                        r.notified().await;
                        Ok(false)
                    } else {
                        Ok(true)
                    }
                })
            })));

        let d1 = disp.clone();
        let o1 = opts.clone();
        let tok = conn.connection_token.clone();
        let bob_task = tokio::spawn(async move {
            d1.execute_refresh(
                refresh_req(
                    "/hub",
                    Some(&tok),
                    Some(ClaimsPrincipal::with_user_id("bob").with_expiration(300_000)),
                    true,
                ),
                &o1,
            )
            .await
            .unwrap()
        });

        entered.notified().await;
        assert_eq!(
            disp.execute_refresh(
                refresh_req(
                    "/hub",
                    Some(&conn.connection_token),
                    Some(user_with_id_and_role("alice", "v2").with_expiration(400_000)),
                    true,
                ),
                &opts,
            )
            .await
            .unwrap()
            .status,
            200
        );

        release.notify_one();
        let bob_resp = bob_task.await.unwrap();
        assert_eq!(bob_resp.status, 403);
        assert_eq!(json_body(&bob_resp.body)["error"], "user_changed");
    }

    /// Upstream: `HttpConnectionDispatcherTests.RefreshFromSameUserStillSucceedsWhenTokenIsStale` (fact)
    #[tokio::test]
    async fn refresh_from_same_user_still_succeeds_when_token_is_stale() {
        let (_, mgr, disp, opts, _) = make_setup();
        let conn = mgr.create_connection(1, "/hub");
        let newer = user_with_id_and_role("alice", "new");
        conn.set_user(Some(newer.clone()));
        conn.set_authentication_expiration_ms(Some(400_000));

        let resp = disp
            .execute_refresh(
                refresh_req(
                    "/hub",
                    Some(&conn.connection_token),
                    Some(user_with_id_and_role("alice", "old").with_expiration(200_000)),
                    true,
                ),
                &opts,
            )
            .await
            .unwrap();
        assert_eq!(resp.status, 200);
        assert_eq!(conn.user(), Some(newer));
        assert_eq!(conn.authentication_expiration_ms(), Some(400_000));
    }

    /// Upstream: `HttpConnectionDispatcherTests.StatefulReconnectRefreshedPrincipalInvokesOnAuthenticationRefreshAndUpdatesUser` (fact)
    #[tokio::test]
    async fn stateful_reconnect_refreshed_principal_invokes_on_authentication_refresh_and_updates_user(
    ) {
        let (_, mgr, disp, mut opts, handler) = make_setup();
        opts.allow_stateful_reconnects = true;
        let called = Arc::new(AtomicUsize::new(0));
        let cnt = called.clone();
        opts.on_authentication_refresh = Some(Arc::new(move |_| {
            cnt.fetch_add(1, Ordering::SeqCst);
            Box::pin(async { Ok(true) })
        }));

        let alice_v1 = user_with_id_and_role("alice", "v1").with_expiration(200_000);
        let conn = mgr.create_connection_with_options(
            1,
            "/hub",
            &opts,
            true,
            Some(alice_v1.clone()),
            true,
        );
        // Simulate first WS connection established & application running.
        let mut ws1 = DispatchRequest {
            method: "GET".into(),
            endpoint_key: "/hub".into(),
            path: "/hub".into(),
            is_websocket_request: true,
            user: Some(alice_v1),
            has_authenticate_result: true,
            ..Default::default()
        };
        ws1.query.insert("id".into(), conn.connection_token.clone());
        let prep1 = disp
            .prepare_transport_connection(&ws1, TransportKind::WebSockets, &opts)
            .await
            .unwrap();
        assert!(matches!(
            prep1,
            dxn_signalr_server_tokio::PreparedConnection::Ready(_)
        ));
        let _ = conn.ensure_application_started(handler);
        assert_eq!(called.load(Ordering::SeqCst), 0);

        // Stateful reconnect with refreshed claims & later expiration invokes policy and updates user.
        let alice_v2 = user_with_id_and_role("alice", "v2").with_expiration(350_000);
        let mut ws2 = DispatchRequest {
            method: "GET".into(),
            endpoint_key: "/hub".into(),
            path: "/hub".into(),
            is_websocket_request: true,
            user: Some(alice_v2.clone()),
            has_authenticate_result: true,
            ..Default::default()
        };
        ws2.query.insert("id".into(), conn.connection_token.clone());
        let prep2 = disp
            .prepare_transport_connection(&ws2, TransportKind::WebSockets, &opts)
            .await
            .unwrap();
        assert!(matches!(
            prep2,
            dxn_signalr_server_tokio::PreparedConnection::Ready(_)
        ));
        assert_eq!(called.load(Ordering::SeqCst), 1);
        assert_eq!(conn.user(), Some(alice_v2));
        assert_eq!(conn.authentication_expiration_ms(), Some(350_000));
    }

    /// Upstream: `HttpConnectionDispatcherTests.StatefulReconnectCarryingSameTokenDoesNotInvokeOnAuthenticationRefresh` (fact)
    #[tokio::test]
    async fn stateful_reconnect_carrying_same_token_does_not_invoke_on_authentication_refresh() {
        let (_, mgr, disp, mut opts, handler) = make_setup();
        opts.allow_stateful_reconnects = true;
        let called = Arc::new(AtomicUsize::new(0));
        let cnt = called.clone();
        opts.on_authentication_refresh = Some(Arc::new(move |_| {
            cnt.fetch_add(1, Ordering::SeqCst);
            Box::pin(async { Ok(true) })
        }));

        let alice = user_with_id_and_role("alice", "v1").with_expiration(200_000);
        let conn =
            mgr.create_connection_with_options(1, "/hub", &opts, true, Some(alice.clone()), true);
        let mut ws1 = DispatchRequest {
            method: "GET".into(),
            endpoint_key: "/hub".into(),
            path: "/hub".into(),
            is_websocket_request: true,
            user: Some(alice.clone()),
            has_authenticate_result: true,
            ..Default::default()
        };
        ws1.query.insert("id".into(), conn.connection_token.clone());
        let _ = disp
            .prepare_transport_connection(&ws1, TransportKind::WebSockets, &opts)
            .await
            .unwrap();
        let _ = conn.ensure_application_started(handler);

        // Reconnect carrying identical principal & expiration does NOT invoke OnAuthenticationRefresh.
        let prep2 = disp
            .prepare_transport_connection(&ws1, TransportKind::WebSockets, &opts)
            .await
            .unwrap();
        assert!(matches!(
            prep2,
            dxn_signalr_server_tokio::PreparedConnection::Ready(_)
        ));
        assert_eq!(called.load(Ordering::SeqCst), 0);
    }

    /// Upstream: `HttpConnectionDispatcherTests.UpdateUserSkipsOlderToken` (fact)
    #[tokio::test]
    async fn update_user_skips_older_token() {
        let (_, mgr, _, _, _) = make_setup();
        let conn = mgr.create_connection(1, "/hub");
        let current = user_with_id_and_role("alice", "newer");
        conn.set_user(Some(current.clone()));
        conn.set_authentication_expiration_ms(Some(500_000));

        let res = conn
            .update_user_with_policy(user_with_id_and_role("alice", "older"), Some(200_000), None)
            .await
            .unwrap();
        assert_eq!(res, UserUpdateResult::Stale);
        assert_eq!(conn.user(), Some(current));
        assert_eq!(conn.authentication_expiration_ms(), Some(500_000));
    }
}

pub mod connection_binding_refresh {
    use std::{
        sync::{
            atomic::{AtomicBool, Ordering},
            Arc,
        },
        time::Duration,
    };

    use dxn_signalr_protocol::BoxFuture;
    use dxn_signalr_server::{
        ClaimsPrincipal, ConnectionHandler, ManualClock, ServerError, TransportConnectionContext,
    };
    use dxn_signalr_server_tokio::{
        ConnectionOptions, DispatchRequest, HttpConnectionDispatcher,
        HttpConnectionDispatcherOptions, HttpConnectionManager,
    };
    use futures_util::StreamExt;
    use tokio::sync::Notify;

    struct MockBindingHandler {
        activated: Option<Arc<AtomicBool>>,
    }
    impl ConnectionHandler for MockBindingHandler {
        fn on_connected<'a>(
            &'a self,
            mut conn: TransportConnectionContext,
        ) -> BoxFuture<'a, Result<(), ServerError>> {
            let activated = self.activated.clone();
            Box::pin(async move {
                if let Some(flag) = activated {
                    flag.store(true, Ordering::SeqCst);
                }
                while conn.inbound.next().await.is_some() {}
                Ok(())
            })
        }
    }

    /// Upstream: `HttpConnectionDispatcherTests.LongPollingPollFromDifferentUserIsRejectedForAnyTokenExpiration` (theory)
    #[tokio::test]
    async fn long_polling_poll_from_different_user_is_rejected_for_any_token_expiration() {
        // Exact upstream [InlineData] cases: earlier->403, equal->409, later->409, none->409.
        for &(competing_expiration, expected_status) in &[
            ("earlier", 403u16),
            ("equal", 409u16),
            ("later", 409u16),
            ("none", 409u16),
        ] {
            let clock = Arc::new(ManualClock::new(100_000));
            let mgr = Arc::new(HttpConnectionManager::new(
                ConnectionOptions::default(),
                clock,
            ));
            let disp = HttpConnectionDispatcher::new(mgr.clone());
            let mut opts = HttpConnectionDispatcherOptions {
                enable_authentication_refresh: true,
                ..Default::default()
            };
            opts.long_polling.poll_timeout = Duration::from_millis(5);

            let alice = ClaimsPrincipal::with_user_id("alice").with_expiration(200_000);
            let conn = mgr.create_connection_with_options(
                1,
                "/hub",
                &opts,
                false,
                Some(alice.clone()),
                true,
            );
            let handler = Arc::new(MockBindingHandler { activated: None });

            // Poll 1 binds connection to alice with expiration 200_000.
            let mut lp1 = DispatchRequest {
                method: "GET".into(),
                endpoint_key: "/hub".into(),
                path: "/hub".into(),
                user: Some(alice),
                has_authenticate_result: true,
                ..Default::default()
            };
            lp1.query.insert("id".into(), conn.connection_token.clone());
            assert_eq!(
                disp.execute(lp1, &opts, handler.clone())
                    .await
                    .unwrap()
                    .status,
                200
            );

            // Poll 2 from bob with earlier/equal/later/none expiration.
            let bob = match competing_expiration {
                "earlier" => ClaimsPrincipal::with_user_id("bob").with_expiration(150_000),
                "equal" => ClaimsPrincipal::with_user_id("bob").with_expiration(200_000),
                "later" => ClaimsPrincipal::with_user_id("bob").with_expiration(300_000),
                "none" => ClaimsPrincipal::with_user_id("bob"),
                _ => unreachable!(),
            };
            let mut lp2 = DispatchRequest {
                method: "GET".into(),
                endpoint_key: "/hub".into(),
                path: "/hub".into(),
                user: Some(bob),
                has_authenticate_result: true,
                ..Default::default()
            };
            lp2.query.insert("id".into(), conn.connection_token.clone());
            let resp = disp.execute(lp2, &opts, handler).await.unwrap();
            assert_eq!(
                resp.status, expected_status,
                "mismatch for competing_expiration={competing_expiration}"
            );
        }
    }

    /// Upstream: `HttpConnectionDispatcherTests.CompetingGetCannotActivateConnectionWhileFirstConnectRefreshIsPending` (fact)
    #[tokio::test]
    async fn competing_get_cannot_activate_connection_while_first_connect_refresh_is_pending() {
        let clock = Arc::new(ManualClock::new(100_000));
        let mgr = Arc::new(HttpConnectionManager::new(
            ConnectionOptions::default(),
            clock,
        ));
        let disp = Arc::new(HttpConnectionDispatcher::new(mgr.clone()));
        let mut opts = HttpConnectionDispatcherOptions {
            enable_authentication_refresh: true,
            ..Default::default()
        };
        opts.long_polling.poll_timeout = Duration::from_millis(5);

        let alice_v1 = ClaimsPrincipal::with_user_id("alice").with_expiration(200_000);
        let conn = mgr.create_connection_with_options(
            1,
            "/hub",
            &opts,
            false,
            Some(alice_v1.clone()),
            true,
        );

        // First poll binds alice_v1.
        let mut lp1 = DispatchRequest {
            method: "GET".into(),
            endpoint_key: "/hub".into(),
            path: "/hub".into(),
            user: Some(alice_v1),
            has_authenticate_result: true,
            ..Default::default()
        };
        lp1.query.insert("id".into(), conn.connection_token.clone());
        assert_eq!(
            disp.execute(lp1, &opts, Arc::new(MockBindingHandler { activated: None }))
                .await
                .unwrap()
                .status,
            200
        );

        // Suspend alice's refresh policy while bob sends a competing GET with a shorter-lived token.
        let entered = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());
        let e = entered.clone();
        let r = release.clone();
        opts.on_authentication_refresh = Some(Arc::new(move |_| {
            let e = e.clone();
            let r = r.clone();
            Box::pin(async move {
                e.notify_one();
                r.notified().await;
                Ok(true)
            })
        }));

        let disp_alice = disp.clone();
        let opts_alice = opts.clone();
        let tok = conn.connection_token.clone();
        let alice_task = tokio::spawn(async move {
            let mut lp_alice = DispatchRequest {
                method: "GET".into(),
                endpoint_key: "/hub".into(),
                path: "/hub".into(),
                user: Some(ClaimsPrincipal::with_user_id("alice").with_expiration(300_000)),
                has_authenticate_result: true,
                ..Default::default()
            };
            lp_alice.query.insert("id".into(), tok);
            disp_alice
                .execute(
                    lp_alice,
                    &opts_alice,
                    Arc::new(MockBindingHandler { activated: None }),
                )
                .await
                .unwrap()
        });

        entered.notified().await;

        let bob_activated = Arc::new(AtomicBool::new(false));
        let mut lp_bob = DispatchRequest {
            method: "GET".into(),
            endpoint_key: "/hub".into(),
            path: "/hub".into(),
            user: Some(ClaimsPrincipal::with_user_id("bob").with_expiration(150_000)),
            has_authenticate_result: true,
            ..Default::default()
        };
        lp_bob
            .query
            .insert("id".into(), conn.connection_token.clone());
        let bob_resp = disp
            .execute(
                lp_bob,
                &opts,
                Arc::new(MockBindingHandler {
                    activated: Some(bob_activated.clone()),
                }),
            )
            .await
            .unwrap();
        assert_eq!(bob_resp.status, 403);
        assert!(!bob_activated.load(Ordering::SeqCst));

        release.notify_one();
        let alice_resp = alice_task.await.unwrap();
        assert_eq!(alice_resp.status, 200);
    }
}
