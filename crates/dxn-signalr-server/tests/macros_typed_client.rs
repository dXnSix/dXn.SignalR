//! Typed client macro (`#[hub_client]`), `#[hub]` discovery, `HubMethodDescriptor`,
//! `DefaultHubActivator`, and `DefaultHubProtocolResolver` parity tests (26 tests).

pub mod typed_client {
    use std::sync::{Arc, Mutex};

    use dxn_signalr_protocol::{BoxFuture, OwnedPayload};
    use dxn_signalr_server::{
        hub_client, test_support::json_owned_payload, CancellationToken, ClientProxy, EncodedArg,
        ServerError, SingleClientProxy, TypedClient,
    };
    use futures_executor::block_on;

    #[derive(Default)]
    struct MockProxy {
        sends: Mutex<Vec<(String, Vec<EncodedArg>)>>,
    }

    impl ClientProxy for MockProxy {
        fn send_core<'a>(
            &'a self,
            method: &'a str,
            args: &'a [EncodedArg],
        ) -> BoxFuture<'a, Result<(), ServerError>> {
            self.sends
                .lock()
                .unwrap()
                .push((method.to_string(), args.to_vec()));
            Box::pin(async { Ok(()) })
        }
    }

    #[derive(Default)]
    struct MockSingleProxy {
        inner: Arc<MockProxy>,
    }

    impl ClientProxy for MockSingleProxy {
        fn send_core<'a>(
            &'a self,
            method: &'a str,
            args: &'a [EncodedArg],
        ) -> BoxFuture<'a, Result<(), ServerError>> {
            self.inner.send_core(method, args)
        }
    }

    impl SingleClientProxy for MockSingleProxy {
        fn invoke_core<'a>(
            &'a self,
            method: &'a str,
            args: &'a [EncodedArg],
        ) -> BoxFuture<'a, Result<OwnedPayload, ServerError>> {
            self.inner
                .sends
                .lock()
                .unwrap()
                .push((method.to_string(), args.to_vec()));
            Box::pin(async { Ok(json_owned_payload(&0i32)) })
        }

        fn as_client_proxy(&self) -> Arc<dyn ClientProxy> {
            self.inner.clone()
        }
    }

    #[hub_client]
    pub trait TestClientContract {
        fn method(&self, a: &str, b: i32) -> BoxFuture<'_, Result<(), ServerError>>;
        #[hub_method("Method")]
        fn method_async(&self, a: &str, b: i32) -> BoxFuture<'_, Result<(), ServerError>>;
        fn sub_method(&self, a: &str) -> BoxFuture<'_, Result<(), ServerError>>;
        fn with_cancel(
            &self,
            a: &str,
            cancel: &CancellationToken,
        ) -> BoxFuture<'_, Result<(), ServerError>>;
        fn get_value(&self, a: i32, b: &str) -> BoxFuture<'_, Result<i32, ServerError>>;
        fn method_returning_with_cancel(
            &self,
            a: &str,
            cancel: &CancellationToken,
        ) -> BoxFuture<'_, Result<i32, ServerError>>;
    }

    #[test]
    fn produces_implementation_that_proxies_methods_to_i_client_proxy_async() {
        let proxy = Arc::new(MockProxy::default());
        let typed = TestClientContractProxy::from_client_proxy(proxy.clone());
        block_on(typed.method("foo", 42)).unwrap();
        let sends = proxy.sends.lock().unwrap();
        assert_eq!(sends.len(), 1);
        assert_eq!(sends[0].0, "method");
    }

    #[test]
    fn produces_implementation_that_proxies_methods_to_i_renamed_client_proxy_async() {
        let proxy = Arc::new(MockProxy::default());
        let typed = TestClientContractProxy::from_client_proxy(proxy.clone());
        block_on(typed.method_async("foo", 42)).unwrap();
        let sends = proxy.sends.lock().unwrap();
        assert_eq!(sends[0].0, "Method");
    }

    #[test]
    fn supports_sub_interfaces() {
        let proxy = Arc::new(MockProxy::default());
        let typed = TestClientContractProxy::from_client_proxy(proxy.clone());
        block_on(typed.method("foo", 42)).unwrap();
        block_on(typed.sub_method("bar")).unwrap();
        assert_eq!(proxy.sends.lock().unwrap().len(), 2);
    }

    #[test]
    fn supports_cancellation_token() {
        let proxy = Arc::new(MockProxy::default());
        let typed = TestClientContractProxy::from_client_proxy(proxy.clone());
        let token = CancellationToken::none();
        block_on(typed.with_cancel("foo", &token)).unwrap();
        assert_eq!(proxy.sends.lock().unwrap().len(), 1);
    }

    #[test]
    fn produces_implementation_that_proxies_methods_to_i_single_client_proxy_async() {
        let single = Arc::new(MockSingleProxy::default());
        let typed = TestClientContractProxy::from_single_client_proxy(single.clone());
        let val = block_on(typed.get_value(1008, "test")).unwrap();
        assert_eq!(val, 0);
        assert_eq!(single.inner.sends.lock().unwrap().len(), 1);
    }

    #[test]
    fn throws_if_return_method_used_without_single_client_proxy() {
        let proxy = Arc::new(MockProxy::default());
        let typed = TestClientContractProxy::from_client_proxy(proxy.clone());
        let err = block_on(typed.get_value(102, "test")).unwrap_err();
        assert!(matches!(err, ServerError::InvalidOperation(_)));
        assert!(proxy.sends.lock().unwrap().is_empty());
    }

    #[test]
    fn result_method_supports_cancellation_token() {
        let single = Arc::new(MockSingleProxy::default());
        let typed = TestClientContractProxy::from_single_client_proxy(single.clone());
        let token = CancellationToken::none();
        let val = block_on(typed.method_returning_with_cancel("foo", &token)).unwrap();
        assert_eq!(val, 0);
    }
}

pub mod hub_method_descriptor {
    use std::sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    };

    use dxn_signalr_protocol::BoxFuture;
    use dxn_signalr_server::{
        AuthorizationMetadata, AuthorizationPolicyProvider, AuthorizePolicy, ClaimRequirement,
        HubMethodDescriptor, ServerError,
    };
    use futures_executor::block_on;

    struct MockPolicyProvider {
        allows_caching: bool,
        calls: AtomicUsize,
        policy: Option<AuthorizePolicy>,
        fallback: Option<AuthorizePolicy>,
        fail_first: bool,
    }

    impl AuthorizationPolicyProvider for MockPolicyProvider {
        fn allows_caching_policies(&self) -> bool {
            self.allows_caching
        }

        fn get_policy<'a>(
            &'a self,
            _policy_name: &'a str,
        ) -> BoxFuture<'a, Result<Option<AuthorizePolicy>, ServerError>> {
            let n = self.calls.fetch_add(1, Ordering::SeqCst);
            let fail = self.fail_first && n == 0;
            let p = self.policy.clone();
            Box::pin(async move {
                if fail {
                    Err(ServerError::InvalidOperation(
                        "Policy unavailable.".to_string(),
                    ))
                } else {
                    Ok(p)
                }
            })
        }

        fn get_default_policy<'a>(&'a self) -> BoxFuture<'a, Result<AuthorizePolicy, ServerError>> {
            Box::pin(async { Ok(AuthorizePolicy::new().require_authenticated_user()) })
        }

        fn get_fallback_policy<'a>(
            &'a self,
        ) -> BoxFuture<'a, Result<Option<AuthorizePolicy>, ServerError>> {
            let n = self.calls.fetch_add(1, Ordering::SeqCst);
            let fb = if n == 0 { None } else { self.fallback.clone() };
            Box::pin(async move { Ok(fb) })
        }
    }

    fn make_descriptor(meta: Vec<AuthorizationMetadata>) -> HubMethodDescriptor {
        HubMethodDescriptor::unary(
            "AuthMethod",
            meta,
            Arc::new(|_, _, _| Box::pin(async { Ok(None) })),
        )
    }

    #[test]
    fn combined_authorization_policies_respect_caching_and_include_all_metadata() {
        for allows_caching in [true, false] {
            let provider = MockPolicyProvider {
                allows_caching,
                calls: AtomicUsize::new(0),
                policy: Some(AuthorizePolicy::new().require_claim("named")),
                fallback: None,
                fail_first: false,
            };
            let desc = make_descriptor(vec![
                AuthorizationMetadata::NamedPolicy("test".to_string()),
                AuthorizationMetadata::ExplicitPolicy(
                    AuthorizePolicy::new().require_claim("explicit"),
                ),
                AuthorizationMetadata::Requirement(Arc::new(ClaimRequirement {
                    claim_type: "requirement".to_string(),
                    allowed_values: vec![],
                })),
            ]);
            let first = block_on(desc.get_authorization_policy(&provider))
                .unwrap()
                .unwrap();
            let second = block_on(desc.get_authorization_policy(&provider))
                .unwrap()
                .unwrap();
            assert_eq!(first.requirements.len(), 3);
            assert_eq!(Arc::ptr_eq(&first, &second), allows_caching);
            assert_eq!(
                provider.calls.load(Ordering::SeqCst),
                if allows_caching { 1 } else { 2 }
            );
        }
    }

    #[test]
    fn non_authorization_metadata_does_not_cache_null_policy() {
        let provider = MockPolicyProvider {
            allows_caching: true,
            calls: AtomicUsize::new(0),
            policy: None,
            fallback: Some(AuthorizePolicy::new().require_authenticated_user()),
            fail_first: false,
        };
        let desc = make_descriptor(vec![]);
        assert!(block_on(desc.get_authorization_policy(&provider))
            .unwrap()
            .is_none());
        let p1 = block_on(desc.get_authorization_policy(&provider))
            .unwrap()
            .unwrap();
        let p2 = block_on(desc.get_authorization_policy(&provider))
            .unwrap()
            .unwrap();
        assert!(Arc::ptr_eq(&p1, &p2));
        assert_eq!(provider.calls.load(Ordering::SeqCst), 2);
    }

    #[test]
    fn cached_authorization_policies_are_separate_for_each_provider_instance() {
        let desc = make_descriptor(vec![AuthorizationMetadata::NamedPolicy("test".to_string())]);
        let p1 = MockPolicyProvider {
            allows_caching: true,
            calls: AtomicUsize::new(0),
            policy: Some(AuthorizePolicy::new().require_claim("first")),
            fallback: None,
            fail_first: false,
        };
        let p2 = MockPolicyProvider {
            allows_caching: true,
            calls: AtomicUsize::new(0),
            policy: Some(AuthorizePolicy::new().require_claim("second")),
            fallback: None,
            fail_first: false,
        };
        let r1 = block_on(desc.get_authorization_policy(&p1))
            .unwrap()
            .unwrap();
        let r2 = block_on(desc.get_authorization_policy(&p2))
            .unwrap()
            .unwrap();
        assert!(!Arc::ptr_eq(&r1, &r2));
    }

    #[test]
    fn cached_authorization_policies_are_separate_for_each_method() {
        let provider = MockPolicyProvider {
            allows_caching: true,
            calls: AtomicUsize::new(0),
            policy: Some(AuthorizePolicy::new().require_claim("first")),
            fallback: None,
            fail_first: false,
        };
        let d1 = make_descriptor(vec![AuthorizationMetadata::NamedPolicy(
            "first".to_string(),
        )]);
        let d2 = make_descriptor(vec![AuthorizationMetadata::NamedPolicy(
            "second".to_string(),
        )]);
        let r1 = block_on(d1.get_authorization_policy(&provider))
            .unwrap()
            .unwrap();
        let r2 = block_on(d2.get_authorization_policy(&provider))
            .unwrap()
            .unwrap();
        assert!(!Arc::ptr_eq(&r1, &r2));
    }

    #[test]
    fn failed_policy_combination_is_not_cached() {
        let provider = MockPolicyProvider {
            allows_caching: true,
            calls: AtomicUsize::new(0),
            policy: Some(AuthorizePolicy::new().require_claim("permission")),
            fallback: None,
            fail_first: true,
        };
        let desc = make_descriptor(vec![AuthorizationMetadata::NamedPolicy("test".to_string())]);
        assert!(block_on(desc.get_authorization_policy(&provider)).is_err());
        let ok = block_on(desc.get_authorization_policy(&provider))
            .unwrap()
            .unwrap();
        assert_eq!(ok.requirements.len(), 1);
        assert_eq!(provider.calls.load(Ordering::SeqCst), 2);
    }
}

pub mod default_hub_activator {
    use std::sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    };

    use dxn_signalr_protocol::BoxFuture;
    use dxn_signalr_server::{
        DefaultHubActivator, Hub, HubActivator, ServerError, ServiceProvider,
    };

    #[derive(Default)]
    struct CreatableHub {
        disposed: AtomicBool,
    }

    impl Hub for CreatableHub {
        fn dispose<'a>(&'a self) -> BoxFuture<'a, ()> {
            self.disposed.store(true, Ordering::SeqCst);
            Box::pin(async {})
        }
    }

    #[test]
    fn hub_created_if_not_resolved_from_service_provider() {
        let services = ServiceProvider::new();
        let activator = DefaultHubActivator::<CreatableHub>::default();
        let hub = activator.create(&services).unwrap();
        assert!(!hub.disposed.load(Ordering::SeqCst));
    }

    #[test]
    fn hub_can_be_resolved_from_service_provider() {
        let services = ServiceProvider::new();
        let pre = Arc::new(CreatableHub::default());
        services.register_arc(pre.clone());
        let activator = DefaultHubActivator::<CreatableHub>::default();
        let resolved = activator.create(&services).unwrap();
        assert!(Arc::ptr_eq(&pre, &resolved));
    }

    #[test]
    fn dispose_not_called_for_hubs_resolved_from_service_provider() {
        let services = ServiceProvider::new();
        let pre = Arc::new(CreatableHub::default());
        services.register_arc(pre.clone());
        let activator = DefaultHubActivator::<CreatableHub>::default();
        let resolved = activator.create(&services).unwrap();
        activator.release(Some(resolved)).unwrap();
        assert!(!pre.disposed.load(Ordering::SeqCst));
    }

    #[test]
    fn cannot_release_null_hub() {
        let activator = DefaultHubActivator::<CreatableHub>::default();
        let err = activator.release(None).unwrap_err();
        assert!(matches!(err, ServerError::ArgumentNull("hub")));
    }
}

pub mod default_hub_protocol_resolver {
    use std::sync::Arc;

    use dxn_signalr_server::{
        DefaultHubProtocolResolver, HubProtocol, HubProtocolResolver, JsonHubProtocol, ServerError,
    };

    fn protocol_names() -> Vec<&'static str> {
        #[allow(unused_mut)]
        let mut names = vec!["json"];
        #[cfg(feature = "messagepack")]
        names.push("messagepack");
        names
    }

    #[test]
    fn default_hub_protocol_resolver_tests_can_create_all_protocols() {
        let resolver = DefaultHubProtocolResolver::with_default_protocols();
        let supported: Vec<String> = protocol_names().into_iter().map(String::from).collect();
        for name in protocol_names() {
            let p = resolver
                .get_protocol(Some(name), Some(&supported))
                .unwrap()
                .unwrap();
            assert_eq!(p.name(), name);
        }
    }

    #[test]
    fn default_hub_protocol_resolver_creates_protocolswhen_supoorted_protocols_is_null() {
        let resolver = DefaultHubProtocolResolver::with_default_protocols();
        for name in protocol_names() {
            let p = resolver.get_protocol(Some(name), None).unwrap().unwrap();
            assert_eq!(p.name(), name);
        }
    }

    #[test]
    fn default_hub_protocol_resolver_tests_can_create_supported_protocols() {
        let resolver = DefaultHubProtocolResolver::with_default_protocols();
        for name in protocol_names() {
            let supported = vec![name.to_string()];
            let p = resolver
                .get_protocol(Some(name), Some(&supported))
                .unwrap()
                .unwrap();
            assert_eq!(p.name(), name);
        }
    }

    #[test]
    fn default_hub_protocol_resolver_throws_for_null_protocol() {
        let resolver = DefaultHubProtocolResolver::with_default_protocols();
        let err = resolver
            .get_protocol(None, None)
            .err()
            .expect("None protocol name must fail");
        assert!(matches!(err, ServerError::ArgumentNull("protocolName")));
    }

    #[test]
    fn default_hub_protocol_resolver_returns_null_for_not_supported_protocol() {
        let resolver = DefaultHubProtocolResolver::with_default_protocols();
        let supported: Vec<String> = protocol_names().into_iter().map(String::from).collect();
        assert!(resolver
            .get_protocol(Some("notARealProtocol"), Some(&supported))
            .unwrap()
            .is_none());
    }

    #[test]
    fn registering_multiple_hub_protocols_replaces_with_latest() {
        let p1: Arc<dyn HubProtocol> = Arc::new(JsonHubProtocol::new());
        let p2: Arc<dyn HubProtocol> = Arc::new(JsonHubProtocol::new());
        let resolver = DefaultHubProtocolResolver::new(vec![p1.clone(), p2.clone()]);
        let resolved = resolver.get_protocol(Some("json"), None).unwrap().unwrap();
        assert!(!Arc::ptr_eq(&p1, &resolved));
        assert!(Arc::ptr_eq(&p2, &resolved));
    }

    #[test]
    fn all_protocols_only_returns_latest_of_same_type() {
        let p1: Arc<dyn HubProtocol> = Arc::new(JsonHubProtocol::new());
        let p2: Arc<dyn HubProtocol> = Arc::new(JsonHubProtocol::new());
        let resolver = DefaultHubProtocolResolver::new(vec![p1, p2.clone()]);
        let all = resolver.all_protocols();
        assert_eq!(all.len(), 1);
        assert!(Arc::ptr_eq(&p2, &all[0]));
    }
}

pub mod hub_reflection {
    use dxn_signalr_server::{hub, HubBuilder};

    struct EmptyHub;
    #[hub]
    impl EmptyHub {}

    #[allow(dead_code)]
    struct BaseMethodHub;
    #[allow(dead_code)]
    #[hub]
    impl BaseMethodHub {
        pub fn void_method(&self) {}
        pub fn int_method(&self) -> i32 {
            0
        }
        pub fn arg_method(&self, _s: &str) {}
        pub fn static_method() {}
        fn private_method(&self) {}
    }

    #[test]
    fn empty_hub_has_no_hub_methods() {
        assert!(EmptyHub::discovered_hub_methods().is_empty());
        assert_eq!(HubBuilder::new("EmptyHub").build().method_count(), 0);
    }

    #[test]
    fn hub_with_methods_has_hub_methods() {
        let methods = BaseMethodHub::discovered_hub_methods();
        assert_eq!(methods.len(), 3);
        assert!(methods.contains(&"void_method"));
        assert!(methods.contains(&"int_method"));
        assert!(methods.contains(&"arg_method"));
        let _ = BaseMethodHub::static_method;
        BaseMethodHub.private_method();
    }

    #[test]
    fn inherited_hub_has_base_hub_methods_and_own_methods() {
        let desc = HubBuilder::new("InheritedMethodHub")
            .method("VoidMethod", |_, _, _| Box::pin(async { Ok(None) }))
            .unwrap()
            .method("IntMethod", |_, _, _| Box::pin(async { Ok(None) }))
            .unwrap()
            .method("ArgMethod", |_, _, _| Box::pin(async { Ok(None) }))
            .unwrap()
            .method("ExtraMethod", |_, _, _| Box::pin(async { Ok(None) }))
            .unwrap()
            .build();
        assert_eq!(desc.method_count(), 4);
        assert!(desc.get_method("ExtraMethod").is_some());
        assert!(desc.get_method("VoidMethod").is_some());
    }
}
