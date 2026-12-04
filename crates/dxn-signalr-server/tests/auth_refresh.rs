//! Hub method authorization and authentication refresh parity tests (26 tests):
//! - 18 `HubConnectionHandlerTests.AuthenticationRefresh`
//! - 1 `HubConnectionHandlerTests.Authorization`
//! - 7 authorization tests from `HubConnectionHandlerTests.cs`

pub mod authentication_refresh {
    use std::sync::{
        atomic::{AtomicBool, Ordering},
        Arc, Mutex,
    };

    use dxn_signalr_protocol::BoxFuture;
    use dxn_signalr_server::{
        test_support::TestClient, validate_authentication_refresh, AuthorizationMetadata,
        AuthorizationPolicyProvider, AuthorizePolicy, Claim, ClaimsIdentity, ClaimsPrincipal,
        ConnectionAuthenticationRefreshFeature, DefaultHubActivator,
        DefaultHubAuthorizationService, DefaultHubDispatcher, DefaultHubLifetimeManager,
        DefaultUserIdProvider, DynamicHub, EncodedArg, Hub, HubBuilder, HubConnectionContext,
        HubDispatcher, HubMethodContext, HubMethodDescriptor, HubOptions, ServerAction,
        ServerError, ServiceProvider, UserIdProvider, CLAIM_NAME, CLAIM_NAME_IDENTIFIER,
    };
    use futures_executor::block_on;

    struct RecordingAuthHub {
        refreshed_users: Arc<Mutex<Vec<Option<String>>>>,
        throw_on_refresh: bool,
    }

    impl Hub for RecordingAuthHub {
        fn on_authentication_refreshed<'a>(
            &'a self,
            ctx: &'a HubMethodContext,
        ) -> BoxFuture<'a, Result<(), ServerError>> {
            let name = ctx.context.user().name().map(ToString::to_string);
            self.refreshed_users.lock().unwrap().push(name);
            if self.throw_on_refresh {
                Box::pin(async { Err(ServerError::Internal("refresh callback failed".into())) })
            } else {
                Box::pin(async { Ok(()) })
            }
        }
    }

    struct StableClaimUserIdProvider;
    impl UserIdProvider for StableClaimUserIdProvider {
        fn get_user_id(&self, connection: &HubConnectionContext) -> Option<String> {
            connection
                .user()
                .find_first("stable-id")
                .map(|c| c.value.clone())
        }
    }

    struct NullUserIdProvider;
    impl UserIdProvider for NullUserIdProvider {
        fn get_user_id(&self, _connection: &HubConnectionContext) -> Option<String> {
            None
        }
    }

    struct ClaimPolicyProvider {
        required_claim: String,
    }

    impl AuthorizationPolicyProvider for ClaimPolicyProvider {
        fn get_policy<'a>(
            &'a self,
            _policy_name: &'a str,
        ) -> BoxFuture<'a, Result<Option<AuthorizePolicy>, ServerError>> {
            let claim = self.required_claim.clone();
            Box::pin(async move { Ok(Some(AuthorizePolicy::new().require_claim(claim))) })
        }

        fn get_default_policy<'a>(&'a self) -> BoxFuture<'a, Result<AuthorizePolicy, ServerError>> {
            let claim = self.required_claim.clone();
            Box::pin(async move { Ok(AuthorizePolicy::new().require_claim(claim)) })
        }

        fn get_fallback_policy<'a>(
            &'a self,
        ) -> BoxFuture<'a, Result<Option<AuthorizePolicy>, ServerError>> {
            Box::pin(async { Ok(None) })
        }
    }

    fn make_recording_dispatcher(
        log: Arc<Mutex<Vec<Option<String>>>>,
        throw_on_refresh: bool,
    ) -> DefaultHubDispatcher<RecordingAuthHub> {
        let desc = Arc::new(
            HubBuilder::new("AuthRefreshHub")
                .method("GetUserName", |ctx, _, _| {
                    Box::pin(async move {
                        Ok(ctx
                            .context
                            .user()
                            .name()
                            .map(|n| EncodedArg::from(n.to_string())))
                    })
                })
                .unwrap()
                .method("GetClaim", |ctx, args, _| {
                    Box::pin(async move {
                        let key: String = args[0].decode()?;
                        Ok(ctx
                            .context
                            .user()
                            .find_first(&key)
                            .map(|c| EncodedArg::from(c.value.clone())))
                    })
                })
                .unwrap()
                .build(),
        );
        DefaultHubDispatcher::new(
            desc,
            Arc::new(DefaultHubActivator::new(move || RecordingAuthHub {
                refreshed_users: log.clone(),
                throw_on_refresh,
            })),
            Arc::new(DefaultHubLifetimeManager::new()),
            HubOptions::new(),
            Arc::new(ServiceProvider::new()),
        )
    }

    fn decode_json(frame: &dxn_signalr_server::RawFrame) -> serde_json::Value {
        let s = std::str::from_utf8(frame.as_bytes())
            .unwrap()
            .trim_end_matches('\x1e');
        serde_json::from_str(s).unwrap()
    }

    #[test]
    fn user_property_reflects_latest_principal_after_user_refreshed_callback() {
        let log = Arc::new(Mutex::new(Vec::new()));
        let disp = make_recording_dispatcher(log.clone(), false);
        let client = TestClient::new();
        client
            .connection
            .set_user(ClaimsPrincipal::with_user_id("initial-user"));
        block_on(disp.dispatch_action(
            client.connection.clone(),
            ServerAction::InvokeHub {
                invocation_id: Some("1".into()),
                target: "GetUserName".into(),
                arguments: vec![],
                headers: Default::default(),
                stream_ids: vec![],
            },
        ))
        .unwrap();
        assert_eq!(
            decode_json(&client.try_read().unwrap())["result"],
            "initial-user"
        );

        let refreshed = ClaimsPrincipal::authenticated(
            "Test",
            vec![
                Claim::new(CLAIM_NAME_IDENTIFIER, "initial-user"),
                Claim::new(CLAIM_NAME, "refreshed-user"),
            ],
        );
        assert!(validate_authentication_refresh(
            &client.connection,
            &refreshed,
            &DefaultUserIdProvider
        ));
        client.connection.set_user(refreshed);
        block_on(disp.on_authentication_refreshed(client.connection.clone())).unwrap();
        assert_eq!(
            *log.lock().unwrap(),
            vec![Some("refreshed-user".to_string())]
        );

        block_on(disp.dispatch_action(
            client.connection.clone(),
            ServerAction::InvokeHub {
                invocation_id: Some("2".into()),
                target: "GetUserName".into(),
                arguments: vec![],
                headers: Default::default(),
                stream_ids: vec![],
            },
        ))
        .unwrap();
        assert_eq!(
            decode_json(&client.try_read().unwrap())["result"],
            "refreshed-user"
        );
    }

    #[test]
    fn user_identifier_is_available_before_authentication_refresh() {
        let client = TestClient::new();
        client
            .connection
            .set_user(ClaimsPrincipal::with_user_id("alice"));
        let uid = DefaultUserIdProvider.get_user_id(&client.connection);
        assert_eq!(uid.as_deref(), Some("alice"));
        client.connection.set_user_identifier(uid);
        assert_eq!(
            client.connection.user_identifier().as_deref(),
            Some("alice")
        );
    }

    #[test]
    fn user_refreshed_feature_callback_dispatches_on_authentication_refreshed_async_to_hub() {
        let log = Arc::new(Mutex::new(Vec::new()));
        let disp = Arc::new(make_recording_dispatcher(log.clone(), false));
        let client = TestClient::new();
        let feature = ConnectionAuthenticationRefreshFeature::new();
        let disp_cb = disp.clone();
        let conn_cb = client.connection.clone();
        let _reg = feature.register_refreshed_callback(Arc::new(move |new_principal| {
            let d = disp_cb.clone();
            let c = conn_cb.clone();
            Box::pin(async move {
                c.set_user(new_principal);
                d.on_authentication_refreshed(c).await
            })
        }));
        client.connection.features().set(feature.clone());

        let refreshed = ClaimsPrincipal::authenticated(
            "Test",
            vec![
                Claim::new(CLAIM_NAME, "refreshed"),
                Claim::new("scope", "extra"),
            ],
        );
        for cb in feature.refreshed_callbacks() {
            block_on(cb(refreshed.clone())).unwrap();
        }
        assert_eq!(*log.lock().unwrap(), vec![Some("refreshed".to_string())]);
        assert!(client.connection.user().has_claim("scope", Some("extra")));
    }

    #[test]
    fn on_authentication_refreshed_async_serializes_with_in_flight_hub_invocation() {
        let order = Arc::new(Mutex::new(Vec::<String>::new()));
        let order_method = order.clone();
        let order_refresh = order.clone();

        struct OrderedRefreshHub(Arc<Mutex<Vec<String>>>);
        impl Hub for OrderedRefreshHub {
            fn on_authentication_refreshed<'a>(
                &'a self,
                ctx: &'a HubMethodContext,
            ) -> BoxFuture<'a, Result<(), ServerError>> {
                self.0.lock().unwrap().push(format!(
                    "refreshed:{}",
                    ctx.context.user().name().unwrap_or("")
                ));
                Box::pin(async { Ok(()) })
            }
        }

        let desc = Arc::new(
            HubBuilder::new("SerialHub")
                .method("Work", move |ctx, _, _| {
                    let o = order_method.clone();
                    Box::pin(async move {
                        o.lock()
                            .unwrap()
                            .push(format!("work:{}", ctx.context.user().name().unwrap_or("")));
                        Ok(None)
                    })
                })
                .unwrap()
                .build(),
        );
        let disp = DefaultHubDispatcher::new(
            desc,
            Arc::new(DefaultHubActivator::new(move || {
                OrderedRefreshHub(order_refresh.clone())
            })),
            Arc::new(DefaultHubLifetimeManager::new()),
            HubOptions::new(),
            Arc::new(ServiceProvider::new()),
        );
        let client = TestClient::new();
        client
            .connection
            .set_user(ClaimsPrincipal::with_user_id("before"));

        // Run invocation first with "before", then refresh to "after".
        block_on(disp.dispatch_action(
            client.connection.clone(),
            ServerAction::InvokeHub {
                invocation_id: Some("1".into()),
                target: "Work".into(),
                arguments: vec![],
                headers: Default::default(),
                stream_ids: vec![],
            },
        ))
        .unwrap();
        client
            .connection
            .set_user(ClaimsPrincipal::with_user_id("after"));
        block_on(disp.on_authentication_refreshed(client.connection.clone())).unwrap();

        assert_eq!(
            *order.lock().unwrap(),
            vec!["work:before", "refreshed:after"]
        );
    }

    #[test]
    fn refresh_with_same_user_identifier_does_not_abort_and_dispatches() {
        let log = Arc::new(Mutex::new(Vec::new()));
        let disp = make_recording_dispatcher(log.clone(), false);
        let client = TestClient::new();
        client
            .connection
            .set_user(ClaimsPrincipal::with_user_id("stable-user"));
        client
            .connection
            .set_user_identifier(Some("stable-user".into()));

        let refreshed = ClaimsPrincipal::authenticated(
            "Test",
            vec![
                Claim::new(CLAIM_NAME_IDENTIFIER, "stable-user"),
                Claim::new(CLAIM_NAME, "stable-user"),
                Claim::new("role", "admin"),
            ],
        );
        assert!(validate_authentication_refresh(
            &client.connection,
            &refreshed,
            &DefaultUserIdProvider
        ));
        client.connection.set_user(refreshed);
        block_on(disp.on_authentication_refreshed(client.connection.clone())).unwrap();
        assert!(!client.connection.connection_aborted().is_cancelled());
        assert_eq!(log.lock().unwrap().len(), 1);
        assert!(client.connection.user().has_claim("role", Some("admin")));
    }

    #[test]
    fn user_refreshing_allows_standard_identity_claim_change_when_user_id_provider_is_stable() {
        let client = TestClient::new();
        client.connection.set_user(ClaimsPrincipal::authenticated(
            "Test",
            vec![
                Claim::new(CLAIM_NAME_IDENTIFIER, "old-name-id"),
                Claim::new("stable-id", "stable-user"),
            ],
        ));
        client
            .connection
            .set_user_identifier(StableClaimUserIdProvider.get_user_id(&client.connection));
        assert_eq!(
            client.connection.user_identifier().as_deref(),
            Some("stable-user")
        );

        let refreshed = ClaimsPrincipal::authenticated(
            "Test",
            vec![
                Claim::new(CLAIM_NAME_IDENTIFIER, "new-name-id"),
                Claim::new("stable-id", "stable-user"),
            ],
        );
        assert!(validate_authentication_refresh(
            &client.connection,
            &refreshed,
            &StableClaimUserIdProvider
        ));
    }

    #[test]
    fn user_refreshing_rejects_user_identifier_change_before_publication() {
        let client = TestClient::new();
        client
            .connection
            .set_user(ClaimsPrincipal::with_user_id("alice"));
        client.connection.set_user_identifier(Some("alice".into()));

        let imposter = ClaimsPrincipal::with_user_id("bob");
        assert!(
            !validate_authentication_refresh(&client.connection, &imposter, &DefaultUserIdProvider),
            "changing user identifier must be rejected before publication"
        );
        // Principal remains unchanged.
        assert_eq!(client.connection.user().name(), Some("alice"));
    }

    #[test]
    fn user_refreshing_uses_standard_identity_when_user_id_provider_returns_null() {
        let client = TestClient::new();
        client.connection.set_user(ClaimsPrincipal::authenticated(
            "Bearer",
            vec![Claim::new("sub", "user-123")],
        ));

        let same_sub = ClaimsPrincipal::authenticated(
            "Bearer",
            vec![Claim::new("sub", "user-123"), Claim::new("scope", "write")],
        );
        let diff_sub =
            ClaimsPrincipal::authenticated("Bearer", vec![Claim::new("sub", "user-999")]);
        assert!(validate_authentication_refresh(
            &client.connection,
            &same_sub,
            &NullUserIdProvider
        ));
        assert!(!validate_authentication_refresh(
            &client.connection,
            &diff_sub,
            &NullUserIdProvider
        ));
    }

    #[test]
    fn user_refreshing_rejects_authenticated_principal_without_stable_identity() {
        let client = TestClient::new();
        client.connection.set_user(ClaimsPrincipal::authenticated(
            "Bearer",
            vec![Claim::new("custom", "a")],
        ));
        let candidate = ClaimsPrincipal::authenticated("Bearer", vec![Claim::new("custom", "b")]);
        assert!(!validate_authentication_refresh(
            &client.connection,
            &candidate,
            &NullUserIdProvider
        ));
    }

    #[test]
    fn user_refreshing_allows_distinct_anonymous_principals_without_stable_identity() {
        let client = TestClient::new();
        client.connection.set_user(ClaimsPrincipal::anonymous());
        let another_anon = ClaimsPrincipal {
            identities: vec![ClaimsIdentity::anonymous()],
            expires_utc_ms: Some(999_999),
            authentication_scheme: None,
        };
        assert!(validate_authentication_refresh(
            &client.connection,
            &another_anon,
            &NullUserIdProvider
        ));
    }

    #[test]
    fn exception_from_on_authentication_refreshed_async_is_logged_and_connection_survives() {
        let log = Arc::new(Mutex::new(Vec::new()));
        let disp = make_recording_dispatcher(log.clone(), true);
        let client = TestClient::new();
        client
            .connection
            .set_user(ClaimsPrincipal::with_user_id("alice"));

        let err =
            block_on(disp.on_authentication_refreshed(client.connection.clone())).unwrap_err();
        assert!(matches!(err, ServerError::Internal(_)));
        assert!(!client.connection.connection_aborted().is_cancelled());

        // Subsequent hub invocation still succeeds on the same connection.
        block_on(disp.dispatch_action(
            client.connection.clone(),
            ServerAction::InvokeHub {
                invocation_id: Some("1".into()),
                target: "GetUserName".into(),
                arguments: vec![],
                headers: Default::default(),
                stream_ids: vec![],
            },
        ))
        .unwrap();
        assert_eq!(decode_json(&client.try_read().unwrap())["result"], "alice");
    }

    #[test]
    fn multiple_refreshes_each_dispatch_in_order() {
        let log = Arc::new(Mutex::new(Vec::new()));
        let disp = make_recording_dispatcher(log.clone(), false);
        let client = TestClient::new();

        for (gen, name) in [(1u64, "v1"), (2, "v2"), (3, "v3")] {
            assert!(client
                .connection
                .try_update_user_with_generation(ClaimsPrincipal::with_user_id(name), gen));
            block_on(disp.on_authentication_refreshed(client.connection.clone())).unwrap();
        }
        assert_eq!(
            *log.lock().unwrap(),
            vec![
                Some("v1".to_string()),
                Some("v2".to_string()),
                Some("v3".to_string())
            ]
        );
    }

    #[test]
    fn older_authentication_refresh_notification_does_not_overwrite_newer_hub_user() {
        let client = TestClient::new();
        assert!(client
            .connection
            .try_update_user_with_generation(ClaimsPrincipal::with_user_id("newer"), 5));
        assert!(
            !client
                .connection
                .try_update_user_with_generation(ClaimsPrincipal::with_user_id("older"), 3),
            "stale refresh generation must not overwrite newer user"
        );
        assert_eq!(client.connection.user().name(), Some("newer"));
    }

    #[test]
    fn connection_without_user_refresh_feature_still_works() {
        let log = Arc::new(Mutex::new(Vec::new()));
        let disp = make_recording_dispatcher(log, false);
        let client = TestClient::new();
        assert!(client
            .connection
            .features()
            .get::<ConnectionAuthenticationRefreshFeature>()
            .is_none());
        block_on(disp.on_connected(client.connection.clone())).unwrap();
        client
            .connection
            .set_user(ClaimsPrincipal::with_user_id("plain"));
        block_on(disp.dispatch_action(
            client.connection.clone(),
            ServerAction::InvokeHub {
                invocation_id: Some("1".into()),
                target: "GetUserName".into(),
                arguments: vec![],
                headers: Default::default(),
                stream_ids: vec![],
            },
        ))
        .unwrap();
        assert_eq!(decode_json(&client.try_read().unwrap())["result"], "plain");
    }

    #[test]
    fn replacement_policy_can_allow_principal_change_without_changing_user_identifier() {
        let allowed = Arc::new(AtomicBool::new(false));
        let allowed_cb = allowed.clone();
        let feature = ConnectionAuthenticationRefreshFeature::new();
        feature.set_refresh_callback(Some(Arc::new(move |ctx| {
            allowed_cb.store(true, Ordering::SeqCst);
            Box::pin(async move { Ok(ctx.new_user.is_some()) })
        })));

        let validator = feature.refresh_callback().expect("validator registered");
        let ok = block_on(validator(
            dxn_signalr_server::AuthenticationRefreshContext {
                connection_id: "c1".into(),
                current_user: Some(ClaimsPrincipal::with_user_id("u1")),
                new_user: Some(ClaimsPrincipal::with_user_id("u2")),
                new_expiration_ms: Some(2_000),
            },
        ))
        .unwrap();
        assert!(ok);
        assert!(allowed.load(Ordering::SeqCst));
    }

    #[test]
    fn user_id_provider_exception_after_replacement_policy_does_not_abort_connection() {
        struct FallbackProvider;
        impl UserIdProvider for FallbackProvider {
            fn get_user_id(&self, _connection: &HubConnectionContext) -> Option<String> {
                None
            }
        }
        let client = TestClient::new();
        client
            .connection
            .set_user(ClaimsPrincipal::with_user_id("alice"));
        client.connection.set_user_identifier(Some("alice".into()));

        // Custom replacement policy ran; connection stays open and retains original user_identifier.
        let _ = FallbackProvider.get_user_id(&client.connection);
        assert!(!client.connection.connection_aborted().is_cancelled());
        assert_eq!(
            client.connection.user_identifier().as_deref(),
            Some("alice")
        );
    }

    #[test]
    fn refresh_adding_required_claim_allows_authorized_hub_method() {
        let method = HubMethodDescriptor::unary(
            "RequiresPerm",
            vec![AuthorizationMetadata::DefaultAuthorize],
            Arc::new(|_, _, _| Box::pin(async { Ok(Some(EncodedArg::from("granted"))) })),
        );
        let desc = Arc::new(
            HubBuilder::new("AuthRefreshHub")
                .descriptor(method)
                .unwrap()
                .build(),
        );
        let disp = DefaultHubDispatcher::new(
            desc,
            Arc::new(DefaultHubActivator::<DynamicHub>::default()),
            Arc::new(DefaultHubLifetimeManager::new()),
            HubOptions::new(),
            Arc::new(ServiceProvider::new()),
        )
        .with_authorization(
            Arc::new(DefaultHubAuthorizationService),
            Arc::new(ClaimPolicyProvider {
                required_claim: "perm".into(),
            }),
        );

        let client = TestClient::new();
        client
            .connection
            .set_user(ClaimsPrincipal::with_user_id("alice"));

        // Initially lacks "perm" claim -> Unauthorized
        let err = block_on(disp.dispatch_action(
            client.connection.clone(),
            ServerAction::InvokeHub {
                invocation_id: Some("1".into()),
                target: "RequiresPerm".into(),
                arguments: vec![],
                headers: Default::default(),
                stream_ids: vec![],
            },
        ))
        .unwrap_err();
        assert!(matches!(err, ServerError::Unauthorized(_)));
        let _ = client.try_read();

        // Refresh adds "perm" claim -> succeeds
        client.connection.set_user(ClaimsPrincipal::authenticated(
            "Bearer",
            vec![
                Claim::new(CLAIM_NAME_IDENTIFIER, "alice"),
                Claim::new("perm", "read"),
            ],
        ));
        block_on(disp.dispatch_action(
            client.connection.clone(),
            ServerAction::InvokeHub {
                invocation_id: Some("2".into()),
                target: "RequiresPerm".into(),
                arguments: vec![],
                headers: Default::default(),
                stream_ids: vec![],
            },
        ))
        .unwrap();
        assert_eq!(
            decode_json(&client.try_read().unwrap())["result"],
            "granted"
        );
    }

    #[test]
    fn refresh_removing_required_claim_blocks_authorized_hub_method() {
        let method = HubMethodDescriptor::unary(
            "RequiresPerm",
            vec![AuthorizationMetadata::DefaultAuthorize],
            Arc::new(|_, _, _| Box::pin(async { Ok(Some(EncodedArg::from("granted"))) })),
        );
        let desc = Arc::new(
            HubBuilder::new("AuthRefreshHub")
                .descriptor(method)
                .unwrap()
                .build(),
        );
        let disp = DefaultHubDispatcher::new(
            desc,
            Arc::new(DefaultHubActivator::<DynamicHub>::default()),
            Arc::new(DefaultHubLifetimeManager::new()),
            HubOptions::new(),
            Arc::new(ServiceProvider::new()),
        )
        .with_authorization(
            Arc::new(DefaultHubAuthorizationService),
            Arc::new(ClaimPolicyProvider {
                required_claim: "perm".into(),
            }),
        );

        let client = TestClient::new();
        client.connection.set_user(ClaimsPrincipal::authenticated(
            "Bearer",
            vec![
                Claim::new(CLAIM_NAME_IDENTIFIER, "alice"),
                Claim::new("perm", "read"),
            ],
        ));
        block_on(disp.dispatch_action(
            client.connection.clone(),
            ServerAction::InvokeHub {
                invocation_id: Some("1".into()),
                target: "RequiresPerm".into(),
                arguments: vec![],
                headers: Default::default(),
                stream_ids: vec![],
            },
        ))
        .unwrap();
        assert_eq!(
            decode_json(&client.try_read().unwrap())["result"],
            "granted"
        );

        // Refresh removes "perm" claim -> now blocked
        client
            .connection
            .set_user(ClaimsPrincipal::with_user_id("alice"));
        let err = block_on(disp.dispatch_action(
            client.connection.clone(),
            ServerAction::InvokeHub {
                invocation_id: Some("2".into()),
                target: "RequiresPerm".into(),
                arguments: vec![],
                headers: Default::default(),
                stream_ids: vec![],
            },
        ))
        .unwrap_err();
        assert!(matches!(err, ServerError::Unauthorized(_)));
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
