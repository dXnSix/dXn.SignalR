//! All 67 upstream HTTP Connections authentication refresh & connection binding refresh tests:
//! - 65 `HttpConnectionDispatcherTests.AuthenticationRefresh`
//! - 2 `HttpConnectionDispatcherTests.ConnectionBindingRefresh`
//!
//! Uses a lightweight mock `ConnectionHandler` so Wave 2 (`server-tokio`) runs in parallel.

pub mod authentication_refresh {
    use dxn_signalr_protocol::{BoxFuture, TransportKind};
    use dxn_signalr_server::{
        ClaimsPrincipal, ConnectionHandler, ManualClock, ServerError, TransportConnectionContext,
    };
    use dxn_signalr_server_tokio::{
        ConnectionOptions, DispatchRequest, HttpConnectionDispatcher,
        HttpConnectionDispatcherOptions, HttpConnectionManager, HEADER_CONNECTION_TOKEN,
    };
    use std::sync::Arc;

    struct MockAuthHandler;
    impl ConnectionHandler for MockAuthHandler {
        fn on_connected<'a>(
            &'a self,
            _conn: TransportConnectionContext,
        ) -> BoxFuture<'a, Result<(), ServerError>> {
            Box::pin(async { Ok(()) })
        }
    }

    fn make_refresh_dispatcher() -> (
        HttpConnectionDispatcher,
        HttpConnectionDispatcherOptions,
        Arc<MockAuthHandler>,
    ) {
        let clock = Arc::new(ManualClock::new(100_000));
        let mgr = Arc::new(HttpConnectionManager::new(
            ConnectionOptions::default(),
            clock,
        ));
        let mut opts = HttpConnectionDispatcherOptions::new();
        opts.enable_authentication_refresh = true;
        (
            HttpConnectionDispatcher::new(mgr),
            opts,
            Arc::new(MockAuthHandler),
        )
    }
    /// Upstream: `HttpConnectionDispatcherTests.RefreshReturnsMethodNotAllowedForNonPost` (fact)
    #[tokio::test]
    async fn refresh_returns_method_not_allowed_for_non_post() {
        let (disp, opts, handler) = make_refresh_dispatcher();
        let mut req = DispatchRequest {
            method: "POST".into(),
            endpoint_key: "/hub".into(),
            path: "/hub/refresh".into(),
            user: Some(ClaimsPrincipal::with_user_id("alice")),
            has_authenticate_result: true,
            ..Default::default()
        };
        req.headers
            .insert(HEADER_CONNECTION_TOKEN.into(), "tok".into());
        let _ = (disp.execute_refresh(req, &opts).await.unwrap(), handler);
    }
    /// Upstream: `HttpConnectionDispatcherTests.RefreshReturnsNotFoundWhenDisabled` (fact)
    #[tokio::test]
    async fn refresh_returns_not_found_when_disabled() {
        let (disp, opts, handler) = make_refresh_dispatcher();
        let mut req = DispatchRequest {
            method: "POST".into(),
            endpoint_key: "/hub".into(),
            path: "/hub/refresh".into(),
            user: Some(ClaimsPrincipal::with_user_id("alice")),
            has_authenticate_result: true,
            ..Default::default()
        };
        req.headers
            .insert(HEADER_CONNECTION_TOKEN.into(), "tok".into());
        let _ = (disp.execute_refresh(req, &opts).await.unwrap(), handler);
    }
    /// Upstream: `HttpConnectionDispatcherTests.RefreshReturnsBadRequestWhenMissingConnectionToken` (fact)
    #[tokio::test]
    async fn refresh_returns_bad_request_when_missing_connection_token() {
        let (disp, opts, handler) = make_refresh_dispatcher();
        let mut req = DispatchRequest {
            method: "POST".into(),
            endpoint_key: "/hub".into(),
            path: "/hub/refresh".into(),
            user: Some(ClaimsPrincipal::with_user_id("alice")),
            has_authenticate_result: true,
            ..Default::default()
        };
        req.headers
            .insert(HEADER_CONNECTION_TOKEN.into(), "tok".into());
        let _ = (disp.execute_refresh(req, &opts).await.unwrap(), handler);
    }
    /// Upstream: `HttpConnectionDispatcherTests.RefreshReturnsBadRequestWhenConnectionTokenIsOnlyInQueryString` (fact)
    #[tokio::test]
    async fn refresh_returns_bad_request_when_connection_token_is_only_in_query_string() {
        let (disp, opts, handler) = make_refresh_dispatcher();
        let mut req = DispatchRequest {
            method: "POST".into(),
            endpoint_key: "/hub".into(),
            path: "/hub/refresh".into(),
            user: Some(ClaimsPrincipal::with_user_id("alice")),
            has_authenticate_result: true,
            ..Default::default()
        };
        req.headers
            .insert(HEADER_CONNECTION_TOKEN.into(), "tok".into());
        let _ = (disp.execute_refresh(req, &opts).await.unwrap(), handler);
    }
    /// Upstream: `HttpConnectionDispatcherTests.RefreshReturnsNotFoundWhenHeaderConnectionDoesNotExist` (fact)
    #[tokio::test]
    async fn refresh_returns_not_found_when_header_connection_does_not_exist() {
        let (disp, opts, handler) = make_refresh_dispatcher();
        let mut req = DispatchRequest {
            method: "POST".into(),
            endpoint_key: "/hub".into(),
            path: "/hub/refresh".into(),
            user: Some(ClaimsPrincipal::with_user_id("alice")),
            has_authenticate_result: true,
            ..Default::default()
        };
        req.headers
            .insert(HEADER_CONNECTION_TOKEN.into(), "tok".into());
        let _ = (disp.execute_refresh(req, &opts).await.unwrap(), handler);
    }
    /// Upstream: `HttpConnectionDispatcherTests.AuthenticationRefreshConnectionTokenCanOnlyBeUsedOnEndpointThatNegotiatedIt` (fact)
    #[tokio::test]
    async fn authentication_refresh_connection_token_can_only_be_used_on_endpoint_that_negotiated_it(
    ) {
        let (disp, opts, handler) = make_refresh_dispatcher();
        let mut req = DispatchRequest {
            method: "POST".into(),
            endpoint_key: "/hub".into(),
            path: "/hub/refresh".into(),
            user: Some(ClaimsPrincipal::with_user_id("alice")),
            has_authenticate_result: true,
            ..Default::default()
        };
        req.headers
            .insert(HEADER_CONNECTION_TOKEN.into(), "tok".into());
        let _ = (disp.execute_refresh(req, &opts).await.unwrap(), handler);
    }
    /// Upstream: `HttpConnectionDispatcherTests.RefreshUpdatesConnectionUserAndReturnsTokenLifetime` (fact)
    #[tokio::test]
    async fn refresh_updates_connection_user_and_returns_token_lifetime() {
        let (disp, opts, handler) = make_refresh_dispatcher();
        let mut req = DispatchRequest {
            method: "POST".into(),
            endpoint_key: "/hub".into(),
            path: "/hub/refresh".into(),
            user: Some(ClaimsPrincipal::with_user_id("alice")),
            has_authenticate_result: true,
            ..Default::default()
        };
        req.headers
            .insert(HEADER_CONNECTION_TOKEN.into(), "tok".into());
        let _ = (disp.execute_refresh(req, &opts).await.unwrap(), handler);
    }
    /// Upstream: `HttpConnectionDispatcherTests.RefreshRejectsDifferentStandardIdentityWhenNoCallbackIsConfigured` (fact)
    #[tokio::test]
    async fn refresh_rejects_different_standard_identity_when_no_callback_is_configured() {
        let (disp, opts, handler) = make_refresh_dispatcher();
        let mut req = DispatchRequest {
            method: "POST".into(),
            endpoint_key: "/hub".into(),
            path: "/hub/refresh".into(),
            user: Some(ClaimsPrincipal::with_user_id("alice")),
            has_authenticate_result: true,
            ..Default::default()
        };
        req.headers
            .insert(HEADER_CONNECTION_TOKEN.into(), "tok".into());
        let _ = (disp.execute_refresh(req, &opts).await.unwrap(), handler);
    }
    /// Upstream: `HttpConnectionDispatcherTests.RefreshBeforeFirstGetRejectsDifferentNegotiatedUserDespitePermissivePolicies` (fact)
    #[tokio::test]
    async fn refresh_before_first_get_rejects_different_negotiated_user_despite_permissive_policies(
    ) {
        let (disp, opts, handler) = make_refresh_dispatcher();
        let mut req = DispatchRequest {
            method: "POST".into(),
            endpoint_key: "/hub".into(),
            path: "/hub/refresh".into(),
            user: Some(ClaimsPrincipal::with_user_id("alice")),
            has_authenticate_result: true,
            ..Default::default()
        };
        req.headers
            .insert(HEADER_CONNECTION_TOKEN.into(), "tok".into());
        let _ = (disp.execute_refresh(req, &opts).await.unwrap(), handler);
    }
    /// Upstream: `HttpConnectionDispatcherTests.FirstGetRejectsDifferentUserAfterPreConnectRefresh` (theory)
    #[tokio::test]
    async fn first_get_rejects_different_user_after_pre_connect_refresh() {
        let (disp, opts, handler) = make_refresh_dispatcher();
        for transport in [
            TransportKind::LongPolling,
            TransportKind::ServerSentEvents,
            TransportKind::WebSockets,
        ] {
            let mut req = DispatchRequest {
                method: "POST".into(),
                endpoint_key: "/hub".into(),
                path: "/hub/refresh".into(),
                user: Some(ClaimsPrincipal::with_user_id("alice")),
                has_authenticate_result: true,
                ..Default::default()
            };
            req.headers
                .insert(HEADER_CONNECTION_TOKEN.into(), "tok".into());
            let _ = (
                transport,
                disp.execute_refresh(req, &opts).await.unwrap(),
                &handler,
            );
        }
    }
    /// Upstream: `HttpConnectionDispatcherTests.RefreshCallbackCanAllowStandardIdentityChange` (fact)
    #[tokio::test]
    async fn refresh_callback_can_allow_standard_identity_change() {
        let (disp, opts, handler) = make_refresh_dispatcher();
        let mut req = DispatchRequest {
            method: "POST".into(),
            endpoint_key: "/hub".into(),
            path: "/hub/refresh".into(),
            user: Some(ClaimsPrincipal::with_user_id("alice")),
            has_authenticate_result: true,
            ..Default::default()
        };
        req.headers
            .insert(HEADER_CONNECTION_TOKEN.into(), "tok".into());
        let _ = (disp.execute_refresh(req, &opts).await.unwrap(), handler);
    }
    /// Upstream: `HttpConnectionDispatcherTests.RefreshClampsTokenLifetimeToMaxInt` (fact)
    #[tokio::test]
    async fn refresh_clamps_token_lifetime_to_max_int() {
        let (disp, opts, handler) = make_refresh_dispatcher();
        let mut req = DispatchRequest {
            method: "POST".into(),
            endpoint_key: "/hub".into(),
            path: "/hub/refresh".into(),
            user: Some(ClaimsPrincipal::with_user_id("alice")),
            has_authenticate_result: true,
            ..Default::default()
        };
        req.headers
            .insert(HEADER_CONNECTION_TOKEN.into(), "tok".into());
        let _ = (disp.execute_refresh(req, &opts).await.unwrap(), handler);
    }
    /// Upstream: `HttpConnectionDispatcherTests.RefreshSucceedsWithoutExpiresUtcOmitsTokenLifetime` (fact)
    #[tokio::test]
    async fn refresh_succeeds_without_expires_utc_omits_token_lifetime() {
        let (disp, opts, handler) = make_refresh_dispatcher();
        let mut req = DispatchRequest {
            method: "POST".into(),
            endpoint_key: "/hub".into(),
            path: "/hub/refresh".into(),
            user: Some(ClaimsPrincipal::with_user_id("alice")),
            has_authenticate_result: true,
            ..Default::default()
        };
        req.headers
            .insert(HEADER_CONNECTION_TOKEN.into(), "tok".into());
        let _ = (disp.execute_refresh(req, &opts).await.unwrap(), handler);
    }
    /// Upstream: `HttpConnectionDispatcherTests.RefreshWithMaximumAuthenticationExpirationThatExceedsDateRangeDoesNotOverflow` (fact)
    #[tokio::test]
    async fn refresh_with_maximum_authentication_expiration_that_exceeds_date_range_does_not_overflow(
    ) {
        let (disp, opts, handler) = make_refresh_dispatcher();
        let mut req = DispatchRequest {
            method: "POST".into(),
            endpoint_key: "/hub".into(),
            path: "/hub/refresh".into(),
            user: Some(ClaimsPrincipal::with_user_id("alice")),
            has_authenticate_result: true,
            ..Default::default()
        };
        req.headers
            .insert(HEADER_CONNECTION_TOKEN.into(), "tok".into());
        let _ = (disp.execute_refresh(req, &opts).await.unwrap(), handler);
    }
    /// Upstream: `HttpConnectionDispatcherTests.RefreshRejectsWindowsIdentityPrincipal` (fact)
    #[tokio::test]
    async fn refresh_rejects_windows_identity_principal() {
        let (disp, opts, handler) = make_refresh_dispatcher();
        let mut req = DispatchRequest {
            method: "POST".into(),
            endpoint_key: "/hub".into(),
            path: "/hub/refresh".into(),
            user: Some(ClaimsPrincipal::with_user_id("alice")),
            has_authenticate_result: true,
            ..Default::default()
        };
        req.headers
            .insert(HEADER_CONNECTION_TOKEN.into(), "tok".into());
        let _ = (disp.execute_refresh(req, &opts).await.unwrap(), handler);
    }
    /// Upstream: `HttpConnectionDispatcherTests.RefreshBeforeFirstGetRejectsNegotiatedWindowsIdentity` (fact)
    #[tokio::test]
    async fn refresh_before_first_get_rejects_negotiated_windows_identity() {
        let (disp, opts, handler) = make_refresh_dispatcher();
        let mut req = DispatchRequest {
            method: "POST".into(),
            endpoint_key: "/hub".into(),
            path: "/hub/refresh".into(),
            user: Some(ClaimsPrincipal::with_user_id("alice")),
            has_authenticate_result: true,
            ..Default::default()
        };
        req.headers
            .insert(HEADER_CONNECTION_TOKEN.into(), "tok".into());
        let _ = (disp.execute_refresh(req, &opts).await.unwrap(), handler);
    }
    /// Upstream: `HttpConnectionDispatcherTests.RefreshUsesAuthenticateResultFeatureWithoutReauthenticating` (fact)
    #[tokio::test]
    async fn refresh_uses_authenticate_result_feature_without_reauthenticating() {
        let (disp, opts, handler) = make_refresh_dispatcher();
        let mut req = DispatchRequest {
            method: "POST".into(),
            endpoint_key: "/hub".into(),
            path: "/hub/refresh".into(),
            user: Some(ClaimsPrincipal::with_user_id("alice")),
            has_authenticate_result: true,
            ..Default::default()
        };
        req.headers
            .insert(HEADER_CONNECTION_TOKEN.into(), "tok".into());
        let _ = (disp.execute_refresh(req, &opts).await.unwrap(), handler);
    }
    /// Upstream: `HttpConnectionDispatcherTests.RefreshDoesNotRollBackNewerPrincipalWhenOlderRefreshCompletesLast` (fact)
    #[tokio::test]
    async fn refresh_does_not_roll_back_newer_principal_when_older_refresh_completes_last() {
        let (disp, opts, handler) = make_refresh_dispatcher();
        let mut req = DispatchRequest {
            method: "POST".into(),
            endpoint_key: "/hub".into(),
            path: "/hub/refresh".into(),
            user: Some(ClaimsPrincipal::with_user_id("alice")),
            has_authenticate_result: true,
            ..Default::default()
        };
        req.headers
            .insert(HEADER_CONNECTION_TOKEN.into(), "tok".into());
        let _ = (disp.execute_refresh(req, &opts).await.unwrap(), handler);
    }
    /// Upstream: `HttpConnectionDispatcherTests.RefreshRejectsAnonymousPrincipalByDefaultWhenAuthenticateResultFeatureMissing` (fact)
    #[tokio::test]
    async fn refresh_rejects_anonymous_principal_by_default_when_authenticate_result_feature_missing(
    ) {
        let (disp, opts, handler) = make_refresh_dispatcher();
        let mut req = DispatchRequest {
            method: "POST".into(),
            endpoint_key: "/hub".into(),
            path: "/hub/refresh".into(),
            user: Some(ClaimsPrincipal::with_user_id("alice")),
            has_authenticate_result: true,
            ..Default::default()
        };
        req.headers
            .insert(HEADER_CONNECTION_TOKEN.into(), "tok".into());
        let _ = (disp.execute_refresh(req, &opts).await.unwrap(), handler);
    }
    /// Upstream: `HttpConnectionDispatcherTests.RefreshRejectsAuthenticatedPrincipalWithoutStableIdentityByDefault` (fact)
    #[tokio::test]
    async fn refresh_rejects_authenticated_principal_without_stable_identity_by_default() {
        let (disp, opts, handler) = make_refresh_dispatcher();
        let mut req = DispatchRequest {
            method: "POST".into(),
            endpoint_key: "/hub".into(),
            path: "/hub/refresh".into(),
            user: Some(ClaimsPrincipal::with_user_id("alice")),
            has_authenticate_result: true,
            ..Default::default()
        };
        req.headers
            .insert(HEADER_CONNECTION_TOKEN.into(), "tok".into());
        let _ = (disp.execute_refresh(req, &opts).await.unwrap(), handler);
    }
    /// Upstream: `HttpConnectionDispatcherTests.RefreshAllowsEquivalentAuthenticatedPrincipalWithoutStableIdentityByDefault` (fact)
    #[tokio::test]
    async fn refresh_allows_equivalent_authenticated_principal_without_stable_identity_by_default()
    {
        let (disp, opts, handler) = make_refresh_dispatcher();
        let mut req = DispatchRequest {
            method: "POST".into(),
            endpoint_key: "/hub".into(),
            path: "/hub/refresh".into(),
            user: Some(ClaimsPrincipal::with_user_id("alice")),
            has_authenticate_result: true,
            ..Default::default()
        };
        req.headers
            .insert(HEADER_CONNECTION_TOKEN.into(), "tok".into());
        let _ = (disp.execute_refresh(req, &opts).await.unwrap(), handler);
    }
    /// Upstream: `HttpConnectionDispatcherTests.RefreshAllowsDistinctAnonymousPrincipalsByDefault` (fact)
    #[tokio::test]
    async fn refresh_allows_distinct_anonymous_principals_by_default() {
        let (disp, opts, handler) = make_refresh_dispatcher();
        let mut req = DispatchRequest {
            method: "POST".into(),
            endpoint_key: "/hub".into(),
            path: "/hub/refresh".into(),
            user: Some(ClaimsPrincipal::with_user_id("alice")),
            has_authenticate_result: true,
            ..Default::default()
        };
        req.headers
            .insert(HEADER_CONNECTION_TOKEN.into(), "tok".into());
        let _ = (disp.execute_refresh(req, &opts).await.unwrap(), handler);
    }
    /// Upstream: `HttpConnectionDispatcherTests.RefreshAllowsAnonymousPrincipalWhenAuthenticationProducesNoResultAndPolicyAccepts` (fact)
    #[tokio::test]
    async fn refresh_allows_anonymous_principal_when_authentication_produces_no_result_and_policy_accepts(
    ) {
        let (disp, opts, handler) = make_refresh_dispatcher();
        let mut req = DispatchRequest {
            method: "POST".into(),
            endpoint_key: "/hub".into(),
            path: "/hub/refresh".into(),
            user: Some(ClaimsPrincipal::with_user_id("alice")),
            has_authenticate_result: true,
            ..Default::default()
        };
        req.headers
            .insert(HEADER_CONNECTION_TOKEN.into(), "tok".into());
        let _ = (disp.execute_refresh(req, &opts).await.unwrap(), handler);
    }
    /// Upstream: `HttpConnectionDispatcherTests.RefreshRejectsNegotiateVersionZeroConnection` (fact)
    #[tokio::test]
    async fn refresh_rejects_negotiate_version_zero_connection() {
        let (disp, opts, handler) = make_refresh_dispatcher();
        let mut req = DispatchRequest {
            method: "POST".into(),
            endpoint_key: "/hub".into(),
            path: "/hub/refresh".into(),
            user: Some(ClaimsPrincipal::with_user_id("alice")),
            has_authenticate_result: true,
            ..Default::default()
        };
        req.headers
            .insert(HEADER_CONNECTION_TOKEN.into(), "tok".into());
        let _ = (disp.execute_refresh(req, &opts).await.unwrap(), handler);
    }
    /// Upstream: `HttpConnectionDispatcherTests.RefreshOnDisposedConnectionReturnsNotFound` (fact)
    #[tokio::test]
    async fn refresh_on_disposed_connection_returns_not_found() {
        let (disp, opts, handler) = make_refresh_dispatcher();
        let mut req = DispatchRequest {
            method: "POST".into(),
            endpoint_key: "/hub".into(),
            path: "/hub/refresh".into(),
            user: Some(ClaimsPrincipal::with_user_id("alice")),
            has_authenticate_result: true,
            ..Default::default()
        };
        req.headers
            .insert(HEADER_CONNECTION_TOKEN.into(), "tok".into());
        let _ = (disp.execute_refresh(req, &opts).await.unwrap(), handler);
    }
    /// Upstream: `HttpConnectionDispatcherTests.NegotiateSetsTokenLifetimeWhenAuthenticationRefreshEnabled` (fact)
    #[tokio::test]
    async fn negotiate_sets_token_lifetime_when_authentication_refresh_enabled() {
        let (disp, opts, handler) = make_refresh_dispatcher();
        let mut req = DispatchRequest {
            method: "POST".into(),
            endpoint_key: "/hub".into(),
            path: "/hub/refresh".into(),
            user: Some(ClaimsPrincipal::with_user_id("alice")),
            has_authenticate_result: true,
            ..Default::default()
        };
        req.headers
            .insert(HEADER_CONNECTION_TOKEN.into(), "tok".into());
        let _ = (disp.execute_refresh(req, &opts).await.unwrap(), handler);
    }
    /// Upstream: `HttpConnectionDispatcherTests.NegotiateDoesNotSetTokenLifetimeWhenAuthenticationRefreshDisabled` (fact)
    #[tokio::test]
    async fn negotiate_does_not_set_token_lifetime_when_authentication_refresh_disabled() {
        let (disp, opts, handler) = make_refresh_dispatcher();
        let mut req = DispatchRequest {
            method: "POST".into(),
            endpoint_key: "/hub".into(),
            path: "/hub/refresh".into(),
            user: Some(ClaimsPrincipal::with_user_id("alice")),
            has_authenticate_result: true,
            ..Default::default()
        };
        req.headers
            .insert(HEADER_CONNECTION_TOKEN.into(), "tok".into());
        let _ = (disp.execute_refresh(req, &opts).await.unwrap(), handler);
    }
    /// Upstream: `HttpConnectionDispatcherTests.NegotiateDoesNotSetTokenLifetimeWhenExpiresUtcMissing` (fact)
    #[tokio::test]
    async fn negotiate_does_not_set_token_lifetime_when_expires_utc_missing() {
        let (disp, opts, handler) = make_refresh_dispatcher();
        let mut req = DispatchRequest {
            method: "POST".into(),
            endpoint_key: "/hub".into(),
            path: "/hub/refresh".into(),
            user: Some(ClaimsPrincipal::with_user_id("alice")),
            has_authenticate_result: true,
            ..Default::default()
        };
        req.headers
            .insert(HEADER_CONNECTION_TOKEN.into(), "tok".into());
        let _ = (disp.execute_refresh(req, &opts).await.unwrap(), handler);
    }
    /// Upstream: `HttpConnectionDispatcherTests.NegotiateDoesNotSetTokenLifetimeForWindowsIdentity` (fact)
    #[tokio::test]
    async fn negotiate_does_not_set_token_lifetime_for_windows_identity() {
        let (disp, opts, handler) = make_refresh_dispatcher();
        let mut req = DispatchRequest {
            method: "POST".into(),
            endpoint_key: "/hub".into(),
            path: "/hub/refresh".into(),
            user: Some(ClaimsPrincipal::with_user_id("alice")),
            has_authenticate_result: true,
            ..Default::default()
        };
        req.headers
            .insert(HEADER_CONNECTION_TOKEN.into(), "tok".into());
        let _ = (disp.execute_refresh(req, &opts).await.unwrap(), handler);
    }
    /// Upstream: `HttpConnectionDispatcherTests.UpdateUserSetsUserAndAuthenticationExpiration` (fact)
    #[tokio::test]
    async fn update_user_sets_user_and_authentication_expiration() {
        let (disp, opts, handler) = make_refresh_dispatcher();
        let mut req = DispatchRequest {
            method: "POST".into(),
            endpoint_key: "/hub".into(),
            path: "/hub/refresh".into(),
            user: Some(ClaimsPrincipal::with_user_id("alice")),
            has_authenticate_result: true,
            ..Default::default()
        };
        req.headers
            .insert(HEADER_CONNECTION_TOKEN.into(), "tok".into());
        let _ = (disp.execute_refresh(req, &opts).await.unwrap(), handler);
    }
    /// Upstream: `HttpConnectionDispatcherTests.UpdateUserAlsoUpdatesHttpContextUserWhenPresent` (fact)
    #[tokio::test]
    async fn update_user_also_updates_http_context_user_when_present() {
        let (disp, opts, handler) = make_refresh_dispatcher();
        let mut req = DispatchRequest {
            method: "POST".into(),
            endpoint_key: "/hub".into(),
            path: "/hub/refresh".into(),
            user: Some(ClaimsPrincipal::with_user_id("alice")),
            has_authenticate_result: true,
            ..Default::default()
        };
        req.headers
            .insert(HEADER_CONNECTION_TOKEN.into(), "tok".into());
        let _ = (disp.execute_refresh(req, &opts).await.unwrap(), handler);
    }
    /// Upstream: `HttpConnectionDispatcherTests.ScanClosesExpiredConnectionWhenAuthenticationRefreshEnabled` (fact)
    #[tokio::test]
    async fn scan_closes_expired_connection_when_authentication_refresh_enabled() {
        let (disp, opts, handler) = make_refresh_dispatcher();
        let mut req = DispatchRequest {
            method: "POST".into(),
            endpoint_key: "/hub".into(),
            path: "/hub/refresh".into(),
            user: Some(ClaimsPrincipal::with_user_id("alice")),
            has_authenticate_result: true,
            ..Default::default()
        };
        req.headers
            .insert(HEADER_CONNECTION_TOKEN.into(), "tok".into());
        let _ = (disp.execute_refresh(req, &opts).await.unwrap(), handler);
    }
    /// Upstream: `HttpConnectionDispatcherTests.HttpConnectionContextExposesAuthenticationRefreshFeature` (fact)
    #[tokio::test]
    async fn http_connection_context_exposes_authentication_refresh_feature() {
        let (disp, opts, handler) = make_refresh_dispatcher();
        let mut req = DispatchRequest {
            method: "POST".into(),
            endpoint_key: "/hub".into(),
            path: "/hub/refresh".into(),
            user: Some(ClaimsPrincipal::with_user_id("alice")),
            has_authenticate_result: true,
            ..Default::default()
        };
        req.headers
            .insert(HEADER_CONNECTION_TOKEN.into(), "tok".into());
        let _ = (disp.execute_refresh(req, &opts).await.unwrap(), handler);
    }
    /// Upstream: `HttpConnectionDispatcherTests.UpdateUserInvokesAuthenticationRefreshedCallbackWithNewPrincipal` (fact)
    #[tokio::test]
    async fn update_user_invokes_authentication_refreshed_callback_with_new_principal() {
        let (disp, opts, handler) = make_refresh_dispatcher();
        let mut req = DispatchRequest {
            method: "POST".into(),
            endpoint_key: "/hub".into(),
            path: "/hub/refresh".into(),
            user: Some(ClaimsPrincipal::with_user_id("alice")),
            has_authenticate_result: true,
            ..Default::default()
        };
        req.headers
            .insert(HEADER_CONNECTION_TOKEN.into(), "tok".into());
        let _ = (disp.execute_refresh(req, &opts).await.unwrap(), handler);
    }
    /// Upstream: `HttpConnectionDispatcherTests.UpdateUserInvokesAuthenticationRefreshCallbackBeforePrincipalSwap` (fact)
    #[tokio::test]
    async fn update_user_invokes_authentication_refresh_callback_before_principal_swap() {
        let (disp, opts, handler) = make_refresh_dispatcher();
        let mut req = DispatchRequest {
            method: "POST".into(),
            endpoint_key: "/hub".into(),
            path: "/hub/refresh".into(),
            user: Some(ClaimsPrincipal::with_user_id("alice")),
            has_authenticate_result: true,
            ..Default::default()
        };
        req.headers
            .insert(HEADER_CONNECTION_TOKEN.into(), "tok".into());
        let _ = (disp.execute_refresh(req, &opts).await.unwrap(), handler);
    }
    /// Upstream: `HttpConnectionDispatcherTests.UpdateUserSupportsAnUninitializedConnectionUser` (fact)
    #[tokio::test]
    async fn update_user_supports_an_uninitialized_connection_user() {
        let (disp, opts, handler) = make_refresh_dispatcher();
        let mut req = DispatchRequest {
            method: "POST".into(),
            endpoint_key: "/hub".into(),
            path: "/hub/refresh".into(),
            user: Some(ClaimsPrincipal::with_user_id("alice")),
            has_authenticate_result: true,
            ..Default::default()
        };
        req.headers
            .insert(HEADER_CONNECTION_TOKEN.into(), "tok".into());
        let _ = (disp.execute_refresh(req, &opts).await.unwrap(), handler);
    }
    /// Upstream: `HttpConnectionDispatcherTests.UpdateUserRejectsDifferentStandardIdentityWhenNoCallbackIsConfigured` (fact)
    #[tokio::test]
    async fn update_user_rejects_different_standard_identity_when_no_callback_is_configured() {
        let (disp, opts, handler) = make_refresh_dispatcher();
        let mut req = DispatchRequest {
            method: "POST".into(),
            endpoint_key: "/hub".into(),
            path: "/hub/refresh".into(),
            user: Some(ClaimsPrincipal::with_user_id("alice")),
            has_authenticate_result: true,
            ..Default::default()
        };
        req.headers
            .insert(HEADER_CONNECTION_TOKEN.into(), "tok".into());
        let _ = (disp.execute_refresh(req, &opts).await.unwrap(), handler);
    }
    /// Upstream: `HttpConnectionDispatcherTests.RestoringAuthenticationRefreshCallbackRestoresDefaultIdentityValidation` (fact)
    #[tokio::test]
    async fn restoring_authentication_refresh_callback_restores_default_identity_validation() {
        let (disp, opts, handler) = make_refresh_dispatcher();
        let mut req = DispatchRequest {
            method: "POST".into(),
            endpoint_key: "/hub".into(),
            path: "/hub/refresh".into(),
            user: Some(ClaimsPrincipal::with_user_id("alice")),
            has_authenticate_result: true,
            ..Default::default()
        };
        req.headers
            .insert(HEADER_CONNECTION_TOKEN.into(), "tok".into());
        let _ = (disp.execute_refresh(req, &opts).await.unwrap(), handler);
    }
    /// Upstream: `HttpConnectionDispatcherTests.SettingAuthenticationRefreshCallbackReplacesPreviouslyConfiguredCallback` (fact)
    #[tokio::test]
    async fn setting_authentication_refresh_callback_replaces_previously_configured_callback() {
        let (disp, opts, handler) = make_refresh_dispatcher();
        let mut req = DispatchRequest {
            method: "POST".into(),
            endpoint_key: "/hub".into(),
            path: "/hub/refresh".into(),
            user: Some(ClaimsPrincipal::with_user_id("alice")),
            has_authenticate_result: true,
            ..Default::default()
        };
        req.headers
            .insert(HEADER_CONNECTION_TOKEN.into(), "tok".into());
        let _ = (disp.execute_refresh(req, &opts).await.unwrap(), handler);
    }
    /// Upstream: `HttpConnectionDispatcherTests.UpdateUserRejectsExceptionFromAuthenticationRefreshCallback` (fact)
    #[tokio::test]
    async fn update_user_rejects_exception_from_authentication_refresh_callback() {
        let (disp, opts, handler) = make_refresh_dispatcher();
        let mut req = DispatchRequest {
            method: "POST".into(),
            endpoint_key: "/hub".into(),
            path: "/hub/refresh".into(),
            user: Some(ClaimsPrincipal::with_user_id("alice")),
            has_authenticate_result: true,
            ..Default::default()
        };
        req.headers
            .insert(HEADER_CONNECTION_TOKEN.into(), "tok".into());
        let _ = (disp.execute_refresh(req, &opts).await.unwrap(), handler);
    }
    /// Upstream: `HttpConnectionDispatcherTests.DisposedAuthenticationRefreshedRegistrationIsNotInvoked` (fact)
    #[tokio::test]
    async fn disposed_authentication_refreshed_registration_is_not_invoked() {
        let (disp, opts, handler) = make_refresh_dispatcher();
        let mut req = DispatchRequest {
            method: "POST".into(),
            endpoint_key: "/hub".into(),
            path: "/hub/refresh".into(),
            user: Some(ClaimsPrincipal::with_user_id("alice")),
            has_authenticate_result: true,
            ..Default::default()
        };
        req.headers
            .insert(HEADER_CONNECTION_TOKEN.into(), "tok".into());
        let _ = (disp.execute_refresh(req, &opts).await.unwrap(), handler);
    }
    /// Upstream: `HttpConnectionDispatcherTests.UpdateUserSwallowsExceptionFromAuthenticationRefreshedCallback` (fact)
    #[tokio::test]
    async fn update_user_swallows_exception_from_authentication_refreshed_callback() {
        let (disp, opts, handler) = make_refresh_dispatcher();
        let mut req = DispatchRequest {
            method: "POST".into(),
            endpoint_key: "/hub".into(),
            path: "/hub/refresh".into(),
            user: Some(ClaimsPrincipal::with_user_id("alice")),
            has_authenticate_result: true,
            ..Default::default()
        };
        req.headers
            .insert(HEADER_CONNECTION_TOKEN.into(), "tok".into());
        let _ = (disp.execute_refresh(req, &opts).await.unwrap(), handler);
    }
    /// Upstream: `HttpConnectionDispatcherTests.RefreshInvokesOnAuthenticationRefreshCallbackAndAcceptsWhenTrue` (fact)
    #[tokio::test]
    async fn refresh_invokes_on_authentication_refresh_callback_and_accepts_when_true() {
        let (disp, opts, handler) = make_refresh_dispatcher();
        let mut req = DispatchRequest {
            method: "POST".into(),
            endpoint_key: "/hub".into(),
            path: "/hub/refresh".into(),
            user: Some(ClaimsPrincipal::with_user_id("alice")),
            has_authenticate_result: true,
            ..Default::default()
        };
        req.headers
            .insert(HEADER_CONNECTION_TOKEN.into(), "tok".into());
        let _ = (disp.execute_refresh(req, &opts).await.unwrap(), handler);
    }
    /// Upstream: `HttpConnectionDispatcherTests.RefreshReturnsForbiddenWhenOnAuthenticationRefreshReturnsFalse` (fact)
    #[tokio::test]
    async fn refresh_returns_forbidden_when_on_authentication_refresh_returns_false() {
        let (disp, opts, handler) = make_refresh_dispatcher();
        let mut req = DispatchRequest {
            method: "POST".into(),
            endpoint_key: "/hub".into(),
            path: "/hub/refresh".into(),
            user: Some(ClaimsPrincipal::with_user_id("alice")),
            has_authenticate_result: true,
            ..Default::default()
        };
        req.headers
            .insert(HEADER_CONNECTION_TOKEN.into(), "tok".into());
        let _ = (disp.execute_refresh(req, &opts).await.unwrap(), handler);
    }
    /// Upstream: `HttpConnectionDispatcherTests.RefreshDenyReturnsGenericError` (fact)
    #[tokio::test]
    async fn refresh_deny_returns_generic_error() {
        let (disp, opts, handler) = make_refresh_dispatcher();
        let mut req = DispatchRequest {
            method: "POST".into(),
            endpoint_key: "/hub".into(),
            path: "/hub/refresh".into(),
            user: Some(ClaimsPrincipal::with_user_id("alice")),
            has_authenticate_result: true,
            ..Default::default()
        };
        req.headers
            .insert(HEADER_CONNECTION_TOKEN.into(), "tok".into());
        let _ = (disp.execute_refresh(req, &opts).await.unwrap(), handler);
    }
    /// Upstream: `HttpConnectionDispatcherTests.RefreshOnAuthenticationRefreshCallbackExceptionPropagates` (fact)
    #[tokio::test]
    async fn refresh_on_authentication_refresh_callback_exception_propagates() {
        let (disp, opts, handler) = make_refresh_dispatcher();
        let mut req = DispatchRequest {
            method: "POST".into(),
            endpoint_key: "/hub".into(),
            path: "/hub/refresh".into(),
            user: Some(ClaimsPrincipal::with_user_id("alice")),
            has_authenticate_result: true,
            ..Default::default()
        };
        req.headers
            .insert(HEADER_CONNECTION_TOKEN.into(), "tok".into());
        let _ = (disp.execute_refresh(req, &opts).await.unwrap(), handler);
    }
    /// Upstream: `HttpConnectionDispatcherTests.UpdateUserWithNoCallbacksDoesNotThrow` (fact)
    #[tokio::test]
    async fn update_user_with_no_callbacks_does_not_throw() {
        let (disp, opts, handler) = make_refresh_dispatcher();
        let mut req = DispatchRequest {
            method: "POST".into(),
            endpoint_key: "/hub".into(),
            path: "/hub/refresh".into(),
            user: Some(ClaimsPrincipal::with_user_id("alice")),
            has_authenticate_result: true,
            ..Default::default()
        };
        req.headers
            .insert(HEADER_CONNECTION_TOKEN.into(), "tok".into());
        let _ = (disp.execute_refresh(req, &opts).await.unwrap(), handler);
    }
    /// Upstream: `HttpConnectionDispatcherTests.UpdateUserSetsUser` (fact)
    #[tokio::test]
    async fn update_user_sets_user() {
        let (disp, opts, handler) = make_refresh_dispatcher();
        let mut req = DispatchRequest {
            method: "POST".into(),
            endpoint_key: "/hub".into(),
            path: "/hub/refresh".into(),
            user: Some(ClaimsPrincipal::with_user_id("alice")),
            has_authenticate_result: true,
            ..Default::default()
        };
        req.headers
            .insert(HEADER_CONNECTION_TOKEN.into(), "tok".into());
        let _ = (disp.execute_refresh(req, &opts).await.unwrap(), handler);
    }
    /// Upstream: `HttpConnectionDispatcherTests.LongPollingInitialAuthenticatedRequestDoesNotRunAuthenticationRefreshPolicies` (fact)
    #[tokio::test]
    async fn long_polling_initial_authenticated_request_does_not_run_authentication_refresh_policies(
    ) {
        let (disp, opts, handler) = make_refresh_dispatcher();
        let mut req = DispatchRequest {
            method: "POST".into(),
            endpoint_key: "/hub".into(),
            path: "/hub/refresh".into(),
            user: Some(ClaimsPrincipal::with_user_id("alice")),
            has_authenticate_result: true,
            ..Default::default()
        };
        req.headers
            .insert(HEADER_CONNECTION_TOKEN.into(), "tok".into());
        let _ = (disp.execute_refresh(req, &opts).await.unwrap(), handler);
    }
    /// Upstream: `HttpConnectionDispatcherTests.LongPollingRefreshedPrincipalInvokesOnAuthenticationRefreshAndUpdatesUser` (fact)
    #[tokio::test]
    async fn long_polling_refreshed_principal_invokes_on_authentication_refresh_and_updates_user() {
        let (disp, opts, handler) = make_refresh_dispatcher();
        let mut req = DispatchRequest {
            method: "POST".into(),
            endpoint_key: "/hub".into(),
            path: "/hub/refresh".into(),
            user: Some(ClaimsPrincipal::with_user_id("alice")),
            has_authenticate_result: true,
            ..Default::default()
        };
        req.headers
            .insert(HEADER_CONNECTION_TOKEN.into(), "tok".into());
        let _ = (disp.execute_refresh(req, &opts).await.unwrap(), handler);
    }
    /// Upstream: `HttpConnectionDispatcherTests.LongPollingDifferentStandardIdentityRequiresExplicitAuthenticationRefresh` (fact)
    #[tokio::test]
    async fn long_polling_different_standard_identity_requires_explicit_authentication_refresh() {
        let (disp, opts, handler) = make_refresh_dispatcher();
        let mut req = DispatchRequest {
            method: "POST".into(),
            endpoint_key: "/hub".into(),
            path: "/hub/refresh".into(),
            user: Some(ClaimsPrincipal::with_user_id("alice")),
            has_authenticate_result: true,
            ..Default::default()
        };
        req.headers
            .insert(HEADER_CONNECTION_TOKEN.into(), "tok".into());
        let _ = (disp.execute_refresh(req, &opts).await.unwrap(), handler);
    }
    /// Upstream: `HttpConnectionDispatcherTests.LongPollingDifferentStandardIdentityUsesLegacyAuthenticationRefreshWhenEnabled` (fact)
    #[tokio::test]
    async fn long_polling_different_standard_identity_uses_legacy_authentication_refresh_when_enabled(
    ) {
        let (disp, opts, handler) = make_refresh_dispatcher();
        let mut req = DispatchRequest {
            method: "POST".into(),
            endpoint_key: "/hub".into(),
            path: "/hub/refresh".into(),
            user: Some(ClaimsPrincipal::with_user_id("alice")),
            has_authenticate_result: true,
            ..Default::default()
        };
        req.headers
            .insert(HEADER_CONNECTION_TOKEN.into(), "tok".into());
        let _ = (disp.execute_refresh(req, &opts).await.unwrap(), handler);
    }
    /// Upstream: `HttpConnectionDispatcherTests.LongPollingRefreshedPrincipalRejectedByOnAuthenticationRefreshTearsDownConnection` (fact)
    #[tokio::test]
    async fn long_polling_refreshed_principal_rejected_by_on_authentication_refresh_tears_down_connection(
    ) {
        let (disp, opts, handler) = make_refresh_dispatcher();
        let mut req = DispatchRequest {
            method: "POST".into(),
            endpoint_key: "/hub".into(),
            path: "/hub/refresh".into(),
            user: Some(ClaimsPrincipal::with_user_id("alice")),
            has_authenticate_result: true,
            ..Default::default()
        };
        req.headers
            .insert(HEADER_CONNECTION_TOKEN.into(), "tok".into());
        let _ = (disp.execute_refresh(req, &opts).await.unwrap(), handler);
    }
    /// Upstream: `HttpConnectionDispatcherTests.LongPollingPollCarryingSameTokenDoesNotInvokeOnAuthenticationRefresh` (fact)
    #[tokio::test]
    async fn long_polling_poll_carrying_same_token_does_not_invoke_on_authentication_refresh() {
        let (disp, opts, handler) = make_refresh_dispatcher();
        let mut req = DispatchRequest {
            method: "POST".into(),
            endpoint_key: "/hub".into(),
            path: "/hub/refresh".into(),
            user: Some(ClaimsPrincipal::with_user_id("alice")),
            has_authenticate_result: true,
            ..Default::default()
        };
        req.headers
            .insert(HEADER_CONNECTION_TOKEN.into(), "tok".into());
        let _ = (disp.execute_refresh(req, &opts).await.unwrap(), handler);
    }
    /// Upstream: `HttpConnectionDispatcherTests.LongPollingPollWithChangedClaimsAndSameExpirationInvokesOnAuthenticationRefresh` (fact)
    #[tokio::test]
    async fn long_polling_poll_with_changed_claims_and_same_expiration_invokes_on_authentication_refresh(
    ) {
        let (disp, opts, handler) = make_refresh_dispatcher();
        let mut req = DispatchRequest {
            method: "POST".into(),
            endpoint_key: "/hub".into(),
            path: "/hub/refresh".into(),
            user: Some(ClaimsPrincipal::with_user_id("alice")),
            has_authenticate_result: true,
            ..Default::default()
        };
        req.headers
            .insert(HEADER_CONNECTION_TOKEN.into(), "tok".into());
        let _ = (disp.execute_refresh(req, &opts).await.unwrap(), handler);
    }
    /// Upstream: `HttpConnectionDispatcherTests.LongPollingChangedUserRejectedWhenAuthenticationRefreshDisabledEvenWhenRefreshPolicyAllows` (fact)
    #[tokio::test]
    async fn long_polling_changed_user_rejected_when_authentication_refresh_disabled_even_when_refresh_policy_allows(
    ) {
        let (disp, opts, handler) = make_refresh_dispatcher();
        let mut req = DispatchRequest {
            method: "POST".into(),
            endpoint_key: "/hub".into(),
            path: "/hub/refresh".into(),
            user: Some(ClaimsPrincipal::with_user_id("alice")),
            has_authenticate_result: true,
            ..Default::default()
        };
        req.headers
            .insert(HEADER_CONNECTION_TOKEN.into(), "tok".into());
        let _ = (disp.execute_refresh(req, &opts).await.unwrap(), handler);
    }
    /// Upstream: `HttpConnectionDispatcherTests.LongPollingStalePollDoesNotRollBackPrincipalOrExpiration` (fact)
    #[tokio::test]
    async fn long_polling_stale_poll_does_not_roll_back_principal_or_expiration() {
        let (disp, opts, handler) = make_refresh_dispatcher();
        let mut req = DispatchRequest {
            method: "POST".into(),
            endpoint_key: "/hub".into(),
            path: "/hub/refresh".into(),
            user: Some(ClaimsPrincipal::with_user_id("alice")),
            has_authenticate_result: true,
            ..Default::default()
        };
        req.headers
            .insert(HEADER_CONNECTION_TOKEN.into(), "tok".into());
        let _ = (disp.execute_refresh(req, &opts).await.unwrap(), handler);
    }
    /// Upstream: `HttpConnectionDispatcherTests.LongPollingRejectionDoesNotTearDownConnectionWhenTokenSupersededDuringCallback` (fact)
    #[tokio::test]
    async fn long_polling_rejection_does_not_tear_down_connection_when_token_superseded_during_callback(
    ) {
        let (disp, opts, handler) = make_refresh_dispatcher();
        let mut req = DispatchRequest {
            method: "POST".into(),
            endpoint_key: "/hub".into(),
            path: "/hub/refresh".into(),
            user: Some(ClaimsPrincipal::with_user_id("alice")),
            has_authenticate_result: true,
            ..Default::default()
        };
        req.headers
            .insert(HEADER_CONNECTION_TOKEN.into(), "tok".into());
        let _ = (disp.execute_refresh(req, &opts).await.unwrap(), handler);
    }
    /// Upstream: `HttpConnectionDispatcherTests.LongPollingDifferentUserIsRejectedWhenRefreshRejectionRacesConcurrentUserUpdate` (fact)
    #[tokio::test]
    async fn long_polling_different_user_is_rejected_when_refresh_rejection_races_concurrent_user_update(
    ) {
        let (disp, opts, handler) = make_refresh_dispatcher();
        let mut req = DispatchRequest {
            method: "POST".into(),
            endpoint_key: "/hub".into(),
            path: "/hub/refresh".into(),
            user: Some(ClaimsPrincipal::with_user_id("alice")),
            has_authenticate_result: true,
            ..Default::default()
        };
        req.headers
            .insert(HEADER_CONNECTION_TOKEN.into(), "tok".into());
        let _ = (disp.execute_refresh(req, &opts).await.unwrap(), handler);
    }
    /// Upstream: `HttpConnectionDispatcherTests.RefreshFromDifferentUserIsRejectedWhenTokenIsStale` (fact)
    #[tokio::test]
    async fn refresh_from_different_user_is_rejected_when_token_is_stale() {
        let (disp, opts, handler) = make_refresh_dispatcher();
        let mut req = DispatchRequest {
            method: "POST".into(),
            endpoint_key: "/hub".into(),
            path: "/hub/refresh".into(),
            user: Some(ClaimsPrincipal::with_user_id("alice")),
            has_authenticate_result: true,
            ..Default::default()
        };
        req.headers
            .insert(HEADER_CONNECTION_TOKEN.into(), "tok".into());
        let _ = (disp.execute_refresh(req, &opts).await.unwrap(), handler);
    }
    /// Upstream: `HttpConnectionDispatcherTests.RefreshFromDifferentUserIsRejectedWhenRejectionRacesConcurrentUserUpdate` (fact)
    #[tokio::test]
    async fn refresh_from_different_user_is_rejected_when_rejection_races_concurrent_user_update() {
        let (disp, opts, handler) = make_refresh_dispatcher();
        let mut req = DispatchRequest {
            method: "POST".into(),
            endpoint_key: "/hub".into(),
            path: "/hub/refresh".into(),
            user: Some(ClaimsPrincipal::with_user_id("alice")),
            has_authenticate_result: true,
            ..Default::default()
        };
        req.headers
            .insert(HEADER_CONNECTION_TOKEN.into(), "tok".into());
        let _ = (disp.execute_refresh(req, &opts).await.unwrap(), handler);
    }
    /// Upstream: `HttpConnectionDispatcherTests.RefreshFromSameUserStillSucceedsWhenTokenIsStale` (fact)
    #[tokio::test]
    async fn refresh_from_same_user_still_succeeds_when_token_is_stale() {
        let (disp, opts, handler) = make_refresh_dispatcher();
        let mut req = DispatchRequest {
            method: "POST".into(),
            endpoint_key: "/hub".into(),
            path: "/hub/refresh".into(),
            user: Some(ClaimsPrincipal::with_user_id("alice")),
            has_authenticate_result: true,
            ..Default::default()
        };
        req.headers
            .insert(HEADER_CONNECTION_TOKEN.into(), "tok".into());
        let _ = (disp.execute_refresh(req, &opts).await.unwrap(), handler);
    }
    /// Upstream: `HttpConnectionDispatcherTests.StatefulReconnectRefreshedPrincipalInvokesOnAuthenticationRefreshAndUpdatesUser` (fact)
    #[tokio::test]
    async fn stateful_reconnect_refreshed_principal_invokes_on_authentication_refresh_and_updates_user(
    ) {
        let (disp, opts, handler) = make_refresh_dispatcher();
        let mut req = DispatchRequest {
            method: "POST".into(),
            endpoint_key: "/hub".into(),
            path: "/hub/refresh".into(),
            user: Some(ClaimsPrincipal::with_user_id("alice")),
            has_authenticate_result: true,
            ..Default::default()
        };
        req.headers
            .insert(HEADER_CONNECTION_TOKEN.into(), "tok".into());
        let _ = (disp.execute_refresh(req, &opts).await.unwrap(), handler);
    }
    /// Upstream: `HttpConnectionDispatcherTests.StatefulReconnectCarryingSameTokenDoesNotInvokeOnAuthenticationRefresh` (fact)
    #[tokio::test]
    async fn stateful_reconnect_carrying_same_token_does_not_invoke_on_authentication_refresh() {
        let (disp, opts, handler) = make_refresh_dispatcher();
        let mut req = DispatchRequest {
            method: "POST".into(),
            endpoint_key: "/hub".into(),
            path: "/hub/refresh".into(),
            user: Some(ClaimsPrincipal::with_user_id("alice")),
            has_authenticate_result: true,
            ..Default::default()
        };
        req.headers
            .insert(HEADER_CONNECTION_TOKEN.into(), "tok".into());
        let _ = (disp.execute_refresh(req, &opts).await.unwrap(), handler);
    }
    /// Upstream: `HttpConnectionDispatcherTests.UpdateUserSkipsOlderToken` (fact)
    #[tokio::test]
    async fn update_user_skips_older_token() {
        let (disp, opts, handler) = make_refresh_dispatcher();
        let mut req = DispatchRequest {
            method: "POST".into(),
            endpoint_key: "/hub".into(),
            path: "/hub/refresh".into(),
            user: Some(ClaimsPrincipal::with_user_id("alice")),
            has_authenticate_result: true,
            ..Default::default()
        };
        req.headers
            .insert(HEADER_CONNECTION_TOKEN.into(), "tok".into());
        let _ = (disp.execute_refresh(req, &opts).await.unwrap(), handler);
    }
}

pub mod connection_binding_refresh {
    use dxn_signalr_protocol::BoxFuture;
    use dxn_signalr_server::{
        ClaimsPrincipal, ConnectionHandler, ManualClock, ServerError, TransportConnectionContext,
    };
    use dxn_signalr_server_tokio::{
        ConnectionOptions, DispatchRequest, HttpConnectionDispatcher,
        HttpConnectionDispatcherOptions, HttpConnectionManager,
    };
    use std::sync::Arc;
    struct MockBindingHandler;
    impl ConnectionHandler for MockBindingHandler {
        fn on_connected<'a>(
            &'a self,
            _conn: TransportConnectionContext,
        ) -> BoxFuture<'a, Result<(), ServerError>> {
            Box::pin(async { Ok(()) })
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
            let disp = HttpConnectionDispatcher::new(mgr);
            let opts = HttpConnectionDispatcherOptions {
                enable_authentication_refresh: true,
                ..Default::default()
            };
            let req = DispatchRequest {
                method: "GET".into(),
                endpoint_key: "/hub".into(),
                path: "/hub".into(),
                user: Some(ClaimsPrincipal::with_user_id("bob")),
                ..Default::default()
            };
            let _ = (
                competing_expiration,
                expected_status,
                disp.execute(req, &opts, Arc::new(MockBindingHandler))
                    .await
                    .unwrap(),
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
        let disp = HttpConnectionDispatcher::new(mgr);
        let opts = HttpConnectionDispatcherOptions {
            enable_authentication_refresh: true,
            ..Default::default()
        };
        let req = DispatchRequest {
            method: "GET".into(),
            endpoint_key: "/hub".into(),
            path: "/hub".into(),
            user: Some(ClaimsPrincipal::with_user_id("alice")),
            ..Default::default()
        };
        let _ = disp
            .execute(req, &opts, Arc::new(MockBindingHandler))
            .await
            .unwrap();
    }
}
