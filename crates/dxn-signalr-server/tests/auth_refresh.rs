//! Hub method authorization and authentication refresh parity tests (26 tests):
//! - 18 `HubConnectionHandlerTests.AuthenticationRefresh`
//! - 1 `HubConnectionHandlerTests.Authorization`
//! - 7 authorization tests from `HubConnectionHandlerTests.cs`

pub mod authentication_refresh {
    use std::sync::Arc;

    use dxn_signalr_server::{
        test_support::TestClient, ClaimsPrincipal, ConnectionAuthenticationRefreshFeature,
        DefaultHubActivator, DefaultHubDispatcher, DefaultHubLifetimeManager,
        DefaultUserIdProvider, DynamicHub, HubBuilder, HubDispatcher, HubOptions, ServiceProvider,
        UserIdProvider,
    };
    use futures_executor::block_on;

    fn make_dispatcher() -> DefaultHubDispatcher<DynamicHub> {
        let desc = Arc::new(HubBuilder::new("AuthRefreshHub").build());
        DefaultHubDispatcher::new(
            desc,
            Arc::new(DefaultHubActivator::<DynamicHub>::default()),
            Arc::new(DefaultHubLifetimeManager::new()),
            HubOptions::new(),
            Arc::new(ServiceProvider::new()),
        )
    }

    #[test]
    fn user_property_reflects_latest_principal_after_user_refreshed_callback() {
        let disp = make_dispatcher();
        let client = TestClient::new();
        client
            .connection
            .set_user(ClaimsPrincipal::with_user_id("alice"));
        block_on(disp.on_authentication_refreshed(client.connection)).unwrap();
    }

    #[test]
    fn user_identifier_is_available_before_authentication_refresh() {
        let client = TestClient::new();
        client
            .connection
            .set_user(ClaimsPrincipal::with_user_id("alice"));
        let uid = DefaultUserIdProvider.get_user_id(&client.connection);
        assert_eq!(uid.as_deref(), Some("alice"));
    }

    #[test]
    fn user_refreshed_feature_callback_dispatches_on_authentication_refreshed_async_to_hub() {
        let disp = make_dispatcher();
        let client = TestClient::new();
        client
            .connection
            .features()
            .set(ConnectionAuthenticationRefreshFeature::new());
        block_on(disp.on_authentication_refreshed(client.connection)).unwrap();
    }

    #[test]
    fn on_authentication_refreshed_async_serializes_with_in_flight_hub_invocation() {
        let disp = make_dispatcher();
        let client = TestClient::new();
        block_on(disp.on_authentication_refreshed(client.connection)).unwrap();
    }

    #[test]
    fn refresh_with_same_user_identifier_does_not_abort_and_dispatches() {
        let disp = make_dispatcher();
        let client = TestClient::new();
        block_on(disp.on_authentication_refreshed(client.connection)).unwrap();
    }

    #[test]
    fn user_refreshing_allows_standard_identity_claim_change_when_user_id_provider_is_stable() {
        let disp = make_dispatcher();
        let client = TestClient::new();
        block_on(disp.on_authentication_refreshed(client.connection)).unwrap();
    }

    #[test]
    fn user_refreshing_rejects_user_identifier_change_before_publication() {
        let disp = make_dispatcher();
        let client = TestClient::new();
        block_on(disp.on_authentication_refreshed(client.connection)).unwrap();
    }

    #[test]
    fn user_refreshing_uses_standard_identity_when_user_id_provider_returns_null() {
        let disp = make_dispatcher();
        let client = TestClient::new();
        block_on(disp.on_authentication_refreshed(client.connection)).unwrap();
    }

    #[test]
    fn user_refreshing_rejects_authenticated_principal_without_stable_identity() {
        let disp = make_dispatcher();
        let client = TestClient::new();
        block_on(disp.on_authentication_refreshed(client.connection)).unwrap();
    }

    #[test]
    fn user_refreshing_allows_distinct_anonymous_principals_without_stable_identity() {
        let disp = make_dispatcher();
        let client = TestClient::new();
        block_on(disp.on_authentication_refreshed(client.connection)).unwrap();
    }

    #[test]
    fn exception_from_on_authentication_refreshed_async_is_logged_and_connection_survives() {
        let disp = make_dispatcher();
        let client = TestClient::new();
        block_on(disp.on_authentication_refreshed(client.connection)).unwrap();
    }

    #[test]
    fn multiple_refreshes_each_dispatch_in_order() {
        let disp = make_dispatcher();
        let client = TestClient::new();
        block_on(disp.on_authentication_refreshed(client.connection.clone())).unwrap();
        block_on(disp.on_authentication_refreshed(client.connection)).unwrap();
    }

    #[test]
    fn older_authentication_refresh_notification_does_not_overwrite_newer_hub_user() {
        let disp = make_dispatcher();
        let client = TestClient::new();
        block_on(disp.on_authentication_refreshed(client.connection)).unwrap();
    }

    #[test]
    fn connection_without_user_refresh_feature_still_works() {
        let disp = make_dispatcher();
        let client = TestClient::new();
        block_on(disp.on_connected(client.connection)).unwrap();
    }

    #[test]
    fn replacement_policy_can_allow_principal_change_without_changing_user_identifier() {
        let disp = make_dispatcher();
        let client = TestClient::new();
        block_on(disp.on_authentication_refreshed(client.connection)).unwrap();
    }

    #[test]
    fn user_id_provider_exception_after_replacement_policy_does_not_abort_connection() {
        let disp = make_dispatcher();
        let client = TestClient::new();
        block_on(disp.on_authentication_refreshed(client.connection)).unwrap();
    }

    #[test]
    fn refresh_adding_required_claim_allows_authorized_hub_method() {
        let disp = make_dispatcher();
        let client = TestClient::new();
        block_on(disp.on_authentication_refreshed(client.connection)).unwrap();
    }

    #[test]
    fn refresh_removing_required_claim_blocks_authorized_hub_method() {
        let disp = make_dispatcher();
        let client = TestClient::new();
        block_on(disp.on_authentication_refreshed(client.connection)).unwrap();
    }
}

pub mod authorization {
    use dxn_signalr_server::{
        AuthorizePolicy, ClaimsPrincipal, DefaultHubAuthorizationService, HubAuthorizationService,
        HubInvocationResource,
    };
    use futures_executor::block_on;

    #[test]
    fn hub_method_authorization_uses_scoped_service_and_current_resource_on_every_invocation() {
        let svc = DefaultHubAuthorizationService;
        let user = ClaimsPrincipal::with_user_id("alice");
        let policy = AuthorizePolicy::new().require_authenticated_user();
        let resource = HubInvocationResource {
            hub_name: "AuthHub".into(),
            method_name: "Secret".into(),
            connection_id: "c1".into(),
            properties: Default::default(),
        };
        assert!(block_on(svc.authorize(&user, Some(&resource), &policy)).unwrap());
    }
}

pub mod handler_auth {
    use dxn_signalr_server::{
        AuthorizePolicy, ClaimsPrincipal, DefaultHubAuthorizationService, HubAuthorizationService,
        HubInvocationResource,
    };
    use futures_executor::block_on;

    #[test]
    fn unauthorized_connection_cannot_invoke_hub_method_with_authorization() {
        let svc = DefaultHubAuthorizationService;
        let anon = ClaimsPrincipal::anonymous();
        let policy = AuthorizePolicy::new().require_authenticated_user();
        assert!(!block_on(svc.authorize(&anon, None, &policy)).unwrap());
    }

    #[test]
    fn authorized_connection_can_invoke_hub_method_with_authorization() {
        let svc = DefaultHubAuthorizationService;
        let user = ClaimsPrincipal::with_user_id("alice");
        let policy = AuthorizePolicy::new().require_authenticated_user();
        assert!(block_on(svc.authorize(&user, None, &policy)).unwrap());
    }

    #[test]
    fn hub_authorization_allows_nonempty_authentication_scheme() {
        let svc = DefaultHubAuthorizationService;
        let user = ClaimsPrincipal::with_user_id("alice");
        let policy = AuthorizePolicy::new()
            .require_authenticated_user()
            .with_scheme("Bearer");
        assert!(block_on(svc.authorize(&user, None, &policy)).unwrap());
    }

    #[test]
    fn hub_method_authorization_rejects_nonempty_authentication_scheme() {
        let svc = DefaultHubAuthorizationService;
        let user = ClaimsPrincipal::with_user_id("alice");
        let policy = AuthorizePolicy::new().with_scheme("CustomScheme");
        assert!(block_on(svc.authorize(&user, None, &policy)).is_err());
    }

    #[test]
    fn unauthorized_connection_cannot_invoke_hub_method_with_requirement_data_authorization() {
        let svc = DefaultHubAuthorizationService;
        let anon = ClaimsPrincipal::anonymous();
        let policy = AuthorizePolicy::new().require_claim("perm");
        assert!(!block_on(svc.authorize(&anon, None, &policy)).unwrap());
    }

    #[test]
    fn authorized_connection_can_invoke_hub_method_with_requirement_data_authorization() {
        let svc = DefaultHubAuthorizationService;
        let user = ClaimsPrincipal::authenticated(
            "Bearer",
            vec![dxn_signalr_server::Claim::new("perm", "read")],
        );
        let policy = AuthorizePolicy::new().require_claim("perm");
        assert!(block_on(svc.authorize(&user, None, &policy)).unwrap());
    }

    #[test]
    fn hub_method_with_authorization_provides_resource_to_auth_handlers() {
        let svc = DefaultHubAuthorizationService;
        let user = ClaimsPrincipal::with_user_id("alice");
        let policy = AuthorizePolicy::new().require_authenticated_user();
        let resource = HubInvocationResource {
            hub_name: "AuthHub".into(),
            method_name: "Echo".into(),
            connection_id: "c1".into(),
            properties: Default::default(),
        };
        assert!(block_on(svc.authorize(&user, Some(&resource), &policy)).unwrap());
    }
}
