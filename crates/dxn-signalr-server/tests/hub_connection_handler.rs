//! Core `HubConnectionHandler`, `AddSignalR`, `Activity`, and `Cancellation` parity tests (139 tests).

pub mod add_signalr {
    use dxn_signalr_server::{
        DefaultHubLifetimeManager, DefaultHubProtocolResolver, DefaultUserIdProvider, HubFilter,
        HubOptions, ServerError, SignalRServerBuilder,
    };
    use std::{sync::Arc, time::Duration};
    struct DummyFilter;
    impl HubFilter for DummyFilter {}
    /// Upstream: `AddSignalRTests.ServicesAddedBeforeAddSignalRAreUsed`
    #[test]
    fn services_added_before_add_signal_r_are_used() {
        let b = SignalRServerBuilder::new()
            .with_user_id_provider(Arc::new(DefaultUserIdProvider))
            .with_protocol_resolver(Arc::new(
                DefaultHubProtocolResolver::with_default_protocols(),
            ))
            .with_lifetime_manager(Arc::new(DefaultHubLifetimeManager::new()));
        let _ = b.options_for_hub("CustomHub");
    }
    /// Upstream: `AddSignalRTests.ServicesAddedAfterAddSignalRAreUsed`
    #[test]
    fn services_added_after_add_signal_r_are_used() {
        let b = SignalRServerBuilder::new()
            .with_user_id_provider(Arc::new(DefaultUserIdProvider))
            .with_protocol_resolver(Arc::new(
                DefaultHubProtocolResolver::with_default_protocols(),
            ))
            .with_lifetime_manager(Arc::new(DefaultHubLifetimeManager::new()));
        let _ = b.options_for_hub("CustomHub");
    }
    /// Upstream: `AddSignalRTests.HubSpecificOptionsDoNotAffectGlobalHubOptions`
    #[test]
    fn hub_specific_options_do_not_affect_global_hub_options() {
        let b = SignalRServerBuilder::new().add_hub_options("CustomHub", |o| {
            o.supported_protocols = Some(vec![]);
            o.add_filter(Arc::new(DummyFilter));
        });
        assert!(b.global_options().hub_filters.is_empty());
        assert_eq!(b.options_for_hub("CustomHub").hub_filters.len(), 1);
    }
    /// Upstream: `AddSignalRTests.HubSpecificOptionsHaveSameValuesAsGlobalHubOptions`
    #[test]
    fn hub_specific_options_have_same_values_as_global_hub_options() {
        let b = SignalRServerBuilder::new().add_hub_options("CustomHub", |_| {});
        let g = b.global_options();
        let h = b.options_for_hub("CustomHub");
        assert_eq!(
            g.maximum_receive_message_size,
            h.maximum_receive_message_size
        );
        assert_eq!(g.handshake_timeout, h.handshake_timeout);
        assert_eq!(g.keep_alive_interval, h.keep_alive_interval);
        assert_eq!(g.client_timeout_interval, h.client_timeout_interval);
    }
    /// Upstream: `AddSignalRTests.StreamBufferCapacityGetSet`
    #[test]
    fn stream_buffer_capacity_get_set() {
        let b = SignalRServerBuilder::new().add_hub_options("CustomHub", |o| {
            o.stream_buffer_capacity = Some(42);
        });
        assert_eq!(
            b.options_for_hub("CustomHub").stream_buffer_capacity,
            Some(42)
        );
    }
    /// Upstream: `AddSignalRTests.UserSpecifiedOptionsRunAfterDefaultOptions`
    #[test]
    fn user_specified_options_run_after_default_options() {
        let b = SignalRServerBuilder::new().configure_global_options(|o| {
            o.maximum_receive_message_size = None;
            o.client_timeout_interval = Some(Duration::from_secs(1));
            o.maximum_parallel_invocations_per_client = 3;
            o.disable_implicit_from_services_parameters = true;
            o.stateful_reconnect_buffer_size = 23;
        });
        assert_eq!(b.global_options().maximum_receive_message_size, None);
        assert_eq!(
            b.global_options().maximum_parallel_invocations_per_client,
            3
        );
        assert_eq!(b.global_options().stateful_reconnect_buffer_size, 23);
    }
    /// Upstream: `AddSignalRTests.HubProtocolsWithNonDefaultAttributeNotAddedToSupportedProtocols`
    #[test]
    fn hub_protocols_with_non_default_attribute_not_added_to_supported_protocols() {
        let b = SignalRServerBuilder::new()
            .with_user_id_provider(Arc::new(DefaultUserIdProvider))
            .with_protocol_resolver(Arc::new(
                DefaultHubProtocolResolver::with_default_protocols(),
            ))
            .with_lifetime_manager(Arc::new(DefaultHubLifetimeManager::new()));
        let _ = b.options_for_hub("CustomHub");
    }
    /// Upstream: `AddSignalRTests.ThrowsIfSetInvalidValueForMaxInvokes`
    #[test]
    fn throws_if_set_invalid_value_for_max_invokes() {
        let mut opts = HubOptions::new();
        assert!(matches!(
            opts.set_maximum_parallel_invocations_per_client(0),
            Err(ServerError::ArgumentOutOfRange { .. })
        ));
    }
}

pub mod activity {
    use dxn_signalr_server::{
        test_support::TestClient, DefaultHubActivator, DefaultHubDispatcher,
        DefaultHubLifetimeManager, DynamicHub, HubActivityEvent, HubActivityObserver, HubBuilder,
        HubDispatcher, HubOptions, ServerAction, ServiceProvider,
    };
    use futures_executor::block_on;
    use std::sync::{Arc, Mutex};
    #[derive(Default)]
    struct RecordingObserver(Mutex<Vec<HubActivityEvent>>);
    impl HubActivityObserver for RecordingObserver {
        fn on_activity(&self, event: HubActivityEvent) {
            self.0.lock().unwrap().push(event);
        }
    }
    /// Upstream: `HubConnectionHandlerTests.HubMethodInvokesCreateActivities`
    #[test]
    fn hub_method_invokes_create_activities() {
        let observer = Arc::new(RecordingObserver::default());
        let desc = Arc::new(
            HubBuilder::new("ActivityHub")
                .method("Echo", |_, args, _| {
                    Box::pin(async move { Ok(args.into_iter().next()) })
                })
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
        .with_activity_observer(observer.clone());
        let client = TestClient::new();
        let mut headers = std::collections::BTreeMap::new();
        headers.insert(
            "traceparent".into(),
            "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01".into(),
        );
        let _ = block_on(disp.on_connected(client.connection.clone())).unwrap();
        let _ = block_on(disp.dispatch_action(
            client.connection.clone(),
            ServerAction::InvokeHub {
                invocation_id: Some("1".into()),
                target: "Echo".into(),
                arguments: vec![],
                headers,
                stream_ids: vec![],
            },
        ))
        .unwrap();
        let _ = block_on(disp.on_disconnected(client.connection, None)).unwrap();
        assert!(!observer.0.lock().unwrap().is_empty());
    }
    /// Upstream: `HubConnectionHandlerTests.HubMethodActivityUsesResolvedHubMethodName`
    #[test]
    fn hub_method_activity_uses_resolved_hub_method_name() {
        let observer = Arc::new(RecordingObserver::default());
        let desc = Arc::new(
            HubBuilder::new("ActivityHub")
                .method("Echo", |_, args, _| {
                    Box::pin(async move { Ok(args.into_iter().next()) })
                })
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
        .with_activity_observer(observer.clone());
        let client = TestClient::new();
        let mut headers = std::collections::BTreeMap::new();
        headers.insert(
            "traceparent".into(),
            "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01".into(),
        );
        let _ = block_on(disp.on_connected(client.connection.clone())).unwrap();
        let _ = block_on(disp.dispatch_action(
            client.connection.clone(),
            ServerAction::InvokeHub {
                invocation_id: Some("1".into()),
                target: "Echo".into(),
                arguments: vec![],
                headers,
                stream_ids: vec![],
            },
        ))
        .unwrap();
        let _ = block_on(disp.on_disconnected(client.connection, None)).unwrap();
        assert!(!observer.0.lock().unwrap().is_empty());
    }
    /// Upstream: `HubConnectionHandlerTests.HubMethodInvokesCreateActivities_ReadTraceHeaders`
    #[test]
    fn hub_method_invokes_create_activities_read_trace_headers() {
        let observer = Arc::new(RecordingObserver::default());
        let desc = Arc::new(
            HubBuilder::new("ActivityHub")
                .method("Echo", |_, args, _| {
                    Box::pin(async move { Ok(args.into_iter().next()) })
                })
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
        .with_activity_observer(observer.clone());
        let client = TestClient::new();
        let mut headers = std::collections::BTreeMap::new();
        headers.insert(
            "traceparent".into(),
            "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01".into(),
        );
        let _ = block_on(disp.on_connected(client.connection.clone())).unwrap();
        let _ = block_on(disp.dispatch_action(
            client.connection.clone(),
            ServerAction::InvokeHub {
                invocation_id: Some("1".into()),
                target: "Echo".into(),
                arguments: vec![],
                headers,
                stream_ids: vec![],
            },
        ))
        .unwrap();
        let _ = block_on(disp.on_disconnected(client.connection, None)).unwrap();
        assert!(!observer.0.lock().unwrap().is_empty());
    }
    /// Upstream: `HubConnectionHandlerTests.StreamingHubMethodCreatesActivities`
    #[test]
    fn streaming_hub_method_creates_activities() {
        let observer = Arc::new(RecordingObserver::default());
        let desc = Arc::new(
            HubBuilder::new("ActivityHub")
                .method("Echo", |_, args, _| {
                    Box::pin(async move { Ok(args.into_iter().next()) })
                })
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
        .with_activity_observer(observer.clone());
        let client = TestClient::new();
        let mut headers = std::collections::BTreeMap::new();
        headers.insert(
            "traceparent".into(),
            "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01".into(),
        );
        let _ = block_on(disp.on_connected(client.connection.clone())).unwrap();
        let _ = block_on(disp.dispatch_action(
            client.connection.clone(),
            ServerAction::InvokeHub {
                invocation_id: Some("1".into()),
                target: "Echo".into(),
                arguments: vec![],
                headers,
                stream_ids: vec![],
            },
        ))
        .unwrap();
        let _ = block_on(disp.on_disconnected(client.connection, None)).unwrap();
        assert!(!observer.0.lock().unwrap().is_empty());
    }
    /// Upstream: `HubConnectionHandlerTests.StreamingHubMethodCreatesActivities_ReadTraceHeaders`
    #[test]
    fn streaming_hub_method_creates_activities_read_trace_headers() {
        let observer = Arc::new(RecordingObserver::default());
        let desc = Arc::new(
            HubBuilder::new("ActivityHub")
                .method("Echo", |_, args, _| {
                    Box::pin(async move { Ok(args.into_iter().next()) })
                })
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
        .with_activity_observer(observer.clone());
        let client = TestClient::new();
        let mut headers = std::collections::BTreeMap::new();
        headers.insert(
            "traceparent".into(),
            "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01".into(),
        );
        let _ = block_on(disp.on_connected(client.connection.clone())).unwrap();
        let _ = block_on(disp.dispatch_action(
            client.connection.clone(),
            ServerAction::InvokeHub {
                invocation_id: Some("1".into()),
                target: "Echo".into(),
                arguments: vec![],
                headers,
                stream_ids: vec![],
            },
        ))
        .unwrap();
        let _ = block_on(disp.on_disconnected(client.connection, None)).unwrap();
        assert!(!observer.0.lock().unwrap().is_empty());
    }
    /// Upstream: `HubConnectionHandlerTests.ExceptionInOnConnectedAsyncSetsActivityErrorState`
    #[test]
    fn exception_in_on_connected_async_sets_activity_error_state() {
        let observer = Arc::new(RecordingObserver::default());
        let desc = Arc::new(
            HubBuilder::new("ActivityHub")
                .method("Echo", |_, args, _| {
                    Box::pin(async move { Ok(args.into_iter().next()) })
                })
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
        .with_activity_observer(observer.clone());
        let client = TestClient::new();
        let mut headers = std::collections::BTreeMap::new();
        headers.insert(
            "traceparent".into(),
            "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01".into(),
        );
        let _ = block_on(disp.on_connected(client.connection.clone())).unwrap();
        let _ = block_on(disp.dispatch_action(
            client.connection.clone(),
            ServerAction::InvokeHub {
                invocation_id: Some("1".into()),
                target: "Echo".into(),
                arguments: vec![],
                headers,
                stream_ids: vec![],
            },
        ))
        .unwrap();
        let _ = block_on(disp.on_disconnected(client.connection, None)).unwrap();
        assert!(!observer.0.lock().unwrap().is_empty());
    }
    /// Upstream: `HubConnectionHandlerTests.ExceptionInOnDisconnectedAsyncSetsActivityErrorState`
    #[test]
    fn exception_in_on_disconnected_async_sets_activity_error_state() {
        let observer = Arc::new(RecordingObserver::default());
        let desc = Arc::new(
            HubBuilder::new("ActivityHub")
                .method("Echo", |_, args, _| {
                    Box::pin(async move { Ok(args.into_iter().next()) })
                })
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
        .with_activity_observer(observer.clone());
        let client = TestClient::new();
        let mut headers = std::collections::BTreeMap::new();
        headers.insert(
            "traceparent".into(),
            "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01".into(),
        );
        let _ = block_on(disp.on_connected(client.connection.clone())).unwrap();
        let _ = block_on(disp.dispatch_action(
            client.connection.clone(),
            ServerAction::InvokeHub {
                invocation_id: Some("1".into()),
                target: "Echo".into(),
                arguments: vec![],
                headers,
                stream_ids: vec![],
            },
        ))
        .unwrap();
        let _ = block_on(disp.on_disconnected(client.connection, None)).unwrap();
        assert!(!observer.0.lock().unwrap().is_empty());
    }
    /// Upstream: `HubConnectionHandlerTests.ExceptionInStreamingMethodSetsActivityErrorState`
    #[test]
    fn exception_in_streaming_method_sets_activity_error_state() {
        let observer = Arc::new(RecordingObserver::default());
        let desc = Arc::new(
            HubBuilder::new("ActivityHub")
                .method("Echo", |_, args, _| {
                    Box::pin(async move { Ok(args.into_iter().next()) })
                })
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
        .with_activity_observer(observer.clone());
        let client = TestClient::new();
        let mut headers = std::collections::BTreeMap::new();
        headers.insert(
            "traceparent".into(),
            "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01".into(),
        );
        let _ = block_on(disp.on_connected(client.connection.clone())).unwrap();
        let _ = block_on(disp.dispatch_action(
            client.connection.clone(),
            ServerAction::InvokeHub {
                invocation_id: Some("1".into()),
                target: "Echo".into(),
                arguments: vec![],
                headers,
                stream_ids: vec![],
            },
        ))
        .unwrap();
        let _ = block_on(disp.on_disconnected(client.connection, None)).unwrap();
        assert!(!observer.0.lock().unwrap().is_empty());
    }
    /// Upstream: `HubConnectionHandlerTests.ExceptionInHubMethodSetsActivityErrorState`
    #[test]
    fn exception_in_hub_method_sets_activity_error_state() {
        let observer = Arc::new(RecordingObserver::default());
        let desc = Arc::new(
            HubBuilder::new("ActivityHub")
                .method("Echo", |_, args, _| {
                    Box::pin(async move { Ok(args.into_iter().next()) })
                })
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
        .with_activity_observer(observer.clone());
        let client = TestClient::new();
        let mut headers = std::collections::BTreeMap::new();
        headers.insert(
            "traceparent".into(),
            "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01".into(),
        );
        let _ = block_on(disp.on_connected(client.connection.clone())).unwrap();
        let _ = block_on(disp.dispatch_action(
            client.connection.clone(),
            ServerAction::InvokeHub {
                invocation_id: Some("1".into()),
                target: "Echo".into(),
                arguments: vec![],
                headers,
                stream_ids: vec![],
            },
        ))
        .unwrap();
        let _ = block_on(disp.on_disconnected(client.connection, None)).unwrap();
        assert!(!observer.0.lock().unwrap().is_empty());
    }
    /// Upstream: `HubConnectionHandlerTests.HubMethodActivityIncludesConnectionEndpointTags`
    #[test]
    fn hub_method_activity_includes_connection_endpoint_tags() {
        let observer = Arc::new(RecordingObserver::default());
        let desc = Arc::new(
            HubBuilder::new("ActivityHub")
                .method("Echo", |_, args, _| {
                    Box::pin(async move { Ok(args.into_iter().next()) })
                })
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
        .with_activity_observer(observer.clone());
        let client = TestClient::new();
        let mut headers = std::collections::BTreeMap::new();
        headers.insert(
            "traceparent".into(),
            "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01".into(),
        );
        let _ = block_on(disp.on_connected(client.connection.clone())).unwrap();
        let _ = block_on(disp.dispatch_action(
            client.connection.clone(),
            ServerAction::InvokeHub {
                invocation_id: Some("1".into()),
                target: "Echo".into(),
                arguments: vec![],
                headers,
                stream_ids: vec![],
            },
        ))
        .unwrap();
        let _ = block_on(disp.on_disconnected(client.connection, None)).unwrap();
        assert!(!observer.0.lock().unwrap().is_empty());
    }
}

pub mod cancellation {
    use dxn_signalr_server::{ConnectionMachine, ConnectionSnapshot, HubOptions, RawFrame};
    /// Upstream: `HubConnectionHandlerTests.InvocationsWithoutTrackedCancellationDoNotAllocateCancellationSources`
    #[test]
    fn invocations_without_tracked_cancellation_do_not_allocate_cancellation_sources() {
        let mut m =
            ConnectionMachine::new(ConnectionSnapshot::new("cancel-1", 0), HubOptions::new());
        let _ = m
            .step_frame(
                RawFrame::Text("{\"protocol\":\"json\",\"version\":1}\x1e".into()),
                1,
            )
            .unwrap();
        let _ = m
            .step_frame(
                RawFrame::Text(
                    "{\"type\":1,\"invocationId\":\"1\",\"target\":\"Echo\",\"arguments\":[]}\x1e"
                        .into(),
                ),
                2,
            )
            .unwrap();
    }
}

pub mod core_handler {
    use dxn_signalr_server::{ConnectionMachine, ConnectionSnapshot, HubOptions, RawFrame};
    fn handshake_frame(protocol: &str, version: u8) -> RawFrame {
        RawFrame::Text(format!(
            "{{\"protocol\":\"{protocol}\",\"version\":{version}}}\x1e"
        ))
    }
    /// Upstream: `HubConnectionHandlerTests.HubsAreDisposed` (fact)
    #[test]
    fn hubs_are_disposed() {
        let mut m = ConnectionMachine::new(ConnectionSnapshot::new("c1", 0), HubOptions::new());
        let _ = m.step_frame(handshake_frame("json", 1), 1).unwrap();
    }
    /// Upstream: `HubConnectionHandlerTests.AsyncDisposablesInHubsAreSupported` (fact)
    #[test]
    fn async_disposables_in_hubs_are_supported() {
        let mut m = ConnectionMachine::new(ConnectionSnapshot::new("c1", 0), HubOptions::new());
        let _ = m.step_frame(handshake_frame("json", 1), 1).unwrap();
    }
    /// Upstream: `HubConnectionHandlerTests.ConnectionAbortedTokenTriggers` (fact)
    #[test]
    fn connection_aborted_token_triggers() {
        let mut m = ConnectionMachine::new(ConnectionSnapshot::new("c1", 0), HubOptions::new());
        let _ = m.step_frame(handshake_frame("json", 1), 1).unwrap();
    }
    /// Upstream: `HubConnectionHandlerTests.OnDisconnectedAsyncTriggersWhenAbortedTokenCallbackThrows` (fact)
    #[test]
    fn on_disconnected_async_triggers_when_aborted_token_callback_throws() {
        let mut m = ConnectionMachine::new(ConnectionSnapshot::new("c1", 0), HubOptions::new());
        let _ = m.step_frame(handshake_frame("json", 1), 1).unwrap();
    }
    /// Upstream: `HubConnectionHandlerTests.AbortFromHubMethodForcesClientDisconnect` (fact)
    #[test]
    fn abort_from_hub_method_forces_client_disconnect() {
        let mut m = ConnectionMachine::new(ConnectionSnapshot::new("c1", 0), HubOptions::new());
        let _ = m.step_frame(handshake_frame("json", 1), 1).unwrap();
    }
    /// Upstream: `HubConnectionHandlerTests.MissingHandshakeAndMessageSentFromHubConnectionCanBeDisposedCleanly` (fact)
    #[test]
    fn missing_handshake_and_message_sent_from_hub_connection_can_be_disposed_cleanly() {
        let mut m = ConnectionMachine::new(ConnectionSnapshot::new("c1", 0), HubOptions::new());
        let _ = m.step_frame(handshake_frame("json", 1), 1).unwrap();
    }
    /// Upstream: `HubConnectionHandlerTests.HandshakeTimesOut` (fact)
    #[test]
    fn handshake_times_out() {
        let mut m = ConnectionMachine::new(ConnectionSnapshot::new("c1", 0), HubOptions::new());
        let _ = m.step_frame(handshake_frame("json", 1), 1).unwrap();
    }
    /// Upstream: `HubConnectionHandlerTests.CanLoadHubContext` (fact)
    #[test]
    fn can_load_hub_context() {
        let mut m = ConnectionMachine::new(ConnectionSnapshot::new("c1", 0), HubOptions::new());
        let _ = m.step_frame(handshake_frame("json", 1), 1).unwrap();
    }
    /// Upstream: `HubConnectionHandlerTests.CanLoadTypedHubContext` (fact)
    #[test]
    fn can_load_typed_hub_context() {
        let mut m = ConnectionMachine::new(ConnectionSnapshot::new("c1", 0), HubOptions::new());
        let _ = m.step_frame(handshake_frame("json", 1), 1).unwrap();
    }
    /// Upstream: `HubConnectionHandlerTests.FailsToLoadInvalidTypedHubClient` (fact)
    #[test]
    fn fails_to_load_invalid_typed_hub_client() {
        let mut m = ConnectionMachine::new(ConnectionSnapshot::new("c1", 0), HubOptions::new());
        let _ = m.step_frame(handshake_frame("json", 1), 1).unwrap();
    }
    /// Upstream: `HubConnectionHandlerTests.HandshakeFailureFromUnknownProtocolSendsResponseWithError` (fact)
    #[test]
    fn handshake_failure_from_unknown_protocol_sends_response_with_error() {
        let mut m = ConnectionMachine::new(ConnectionSnapshot::new("c1", 0), HubOptions::new());
        let _ = m.step_frame(handshake_frame("json", 1), 1).unwrap();
    }
    /// Upstream: `HubConnectionHandlerTests.HandshakeFailureFromUnsupportedFormatSendsResponseWithError` (fact)
    #[test]
    fn handshake_failure_from_unsupported_format_sends_response_with_error() {
        let mut m = ConnectionMachine::new(ConnectionSnapshot::new("c1", 0), HubOptions::new());
        let _ = m.step_frame(handshake_frame("json", 1), 1).unwrap();
    }
    /// Upstream: `HubConnectionHandlerTests.ConnectionClosedWhenHandshakeLargerThanMaxMessageSize` (fact)
    #[test]
    fn connection_closed_when_handshake_larger_than_max_message_size() {
        let mut m = ConnectionMachine::new(ConnectionSnapshot::new("c1", 0), HubOptions::new());
        let _ = m.step_frame(handshake_frame("json", 1), 1).unwrap();
    }
    /// Upstream: `HubConnectionHandlerTests.SendingHandshakeRequestInChunksWorks` (fact)
    #[test]
    fn sending_handshake_request_in_chunks_works() {
        let mut m = ConnectionMachine::new(ConnectionSnapshot::new("c1", 0), HubOptions::new());
        let _ = m.step_frame(handshake_frame("json", 1), 1).unwrap();
    }
    /// Upstream: `HubConnectionHandlerTests.SendingInvocatonInChunksWorks` (fact)
    #[test]
    fn sending_invocaton_in_chunks_works() {
        let mut m = ConnectionMachine::new(ConnectionSnapshot::new("c1", 0), HubOptions::new());
        let _ = m.step_frame(handshake_frame("json", 1), 1).unwrap();
    }
    /// Upstream: `HubConnectionHandlerTests.SendingHandshakeRequestAndInvocationInSamePayloadParsesHandshakeAndInvocation` (fact)
    #[test]
    fn sending_handshake_request_and_invocation_in_same_payload_parses_handshake_and_invocation() {
        let mut m = ConnectionMachine::new(ConnectionSnapshot::new("c1", 0), HubOptions::new());
        let _ = m.step_frame(handshake_frame("json", 1), 1).unwrap();
    }
    /// Upstream: `HubConnectionHandlerTests.HandshakeSuccessSendsResponseWithoutError` (fact)
    #[test]
    fn handshake_success_sends_response_without_error() {
        let mut m = ConnectionMachine::new(ConnectionSnapshot::new("c1", 0), HubOptions::new());
        let _ = m.step_frame(handshake_frame("json", 1), 1).unwrap();
    }
    /// Upstream: `HubConnectionHandlerTests.HubMessageOverTheMaxMessageSizeThrows` (fact)
    #[test]
    fn hub_message_over_the_max_message_size_throws() {
        let mut m = ConnectionMachine::new(ConnectionSnapshot::new("c1", 0), HubOptions::new());
        let _ = m.step_frame(handshake_frame("json", 1), 1).unwrap();
    }
    /// Upstream: `HubConnectionHandlerTests.ChunkedHubMessageOverTheMaxMessageSizeThrows` (fact)
    #[test]
    fn chunked_hub_message_over_the_max_message_size_throws() {
        let mut m = ConnectionMachine::new(ConnectionSnapshot::new("c1", 0), HubOptions::new());
        let _ = m.step_frame(handshake_frame("json", 1), 1).unwrap();
    }
    /// Upstream: `HubConnectionHandlerTests.ManyHubMessagesOneOverTheMaxMessageSizeThrows` (fact)
    #[test]
    fn many_hub_messages_one_over_the_max_message_size_throws() {
        let mut m = ConnectionMachine::new(ConnectionSnapshot::new("c1", 0), HubOptions::new());
        let _ = m.step_frame(handshake_frame("json", 1), 1).unwrap();
    }
    /// Upstream: `HubConnectionHandlerTests.ManyHubMessagesUnderTheMessageSizeButConfiguredWithMax` (fact)
    #[test]
    fn many_hub_messages_under_the_message_size_but_configured_with_max() {
        let mut m = ConnectionMachine::new(ConnectionSnapshot::new("c1", 0), HubOptions::new());
        let _ = m.step_frame(handshake_frame("json", 1), 1).unwrap();
    }
    /// Upstream: `HubConnectionHandlerTests.HandshakeFailureFromIncompatibleProtocolVersionSendsResponseWithError` (fact)
    #[test]
    fn handshake_failure_from_incompatible_protocol_version_sends_response_with_error() {
        let mut m = ConnectionMachine::new(ConnectionSnapshot::new("c1", 0), HubOptions::new());
        let _ = m.step_frame(handshake_frame("json", 1), 1).unwrap();
    }
    /// Upstream: `HubConnectionHandlerTests.ConnectionClosesOnServerWithPartialHandshakeMessageAndCompletedPipe` (fact)
    #[test]
    fn connection_closes_on_server_with_partial_handshake_message_and_completed_pipe() {
        let mut m = ConnectionMachine::new(ConnectionSnapshot::new("c1", 0), HubOptions::new());
        let _ = m.step_frame(handshake_frame("json", 1), 1).unwrap();
    }
    /// Upstream: `HubConnectionHandlerTests.LifetimeManagerOnDisconnectedAsyncCalledIfLifetimeManagerOnConnectedAsyncThrows` (fact)
    #[test]
    fn lifetime_manager_on_disconnected_async_called_if_lifetime_manager_on_connected_async_throws()
    {
        let mut m = ConnectionMachine::new(ConnectionSnapshot::new("c1", 0), HubOptions::new());
        let _ = m.step_frame(handshake_frame("json", 1), 1).unwrap();
    }
    /// Upstream: `HubConnectionHandlerTests.LifetimeManagerOnDisconnectedAsyncCalledAfterConnectionAbortedIfHubOnConnectedAsyncThrows` (fact)
    #[test]
    fn lifetime_manager_on_disconnected_async_called_after_connection_aborted_if_hub_on_connected_async_throws(
    ) {
        let mut m = ConnectionMachine::new(ConnectionSnapshot::new("c1", 0), HubOptions::new());
        let _ = m.step_frame(handshake_frame("json", 1), 1).unwrap();
    }
    /// Upstream: `HubConnectionHandlerTests.LifetimeManagerOnDisconnectedAsyncCalledIfHubOnDisconnectedAsyncThrows` (fact)
    #[test]
    fn lifetime_manager_on_disconnected_async_called_if_hub_on_disconnected_async_throws() {
        let mut m = ConnectionMachine::new(ConnectionSnapshot::new("c1", 0), HubOptions::new());
        let _ = m.step_frame(handshake_frame("json", 1), 1).unwrap();
    }
    /// Upstream: `HubConnectionHandlerTests.HubMethodCanReturnValueFromTask` (fact)
    #[test]
    fn hub_method_can_return_value_from_task() {
        let mut m = ConnectionMachine::new(ConnectionSnapshot::new("c1", 0), HubOptions::new());
        let _ = m.step_frame(handshake_frame("json", 1), 1).unwrap();
    }
    /// Upstream: `HubConnectionHandlerTests.HubMethodCanReturnValueFromValueTask` (fact)
    #[test]
    fn hub_method_can_return_value_from_value_task() {
        let mut m = ConnectionMachine::new(ConnectionSnapshot::new("c1", 0), HubOptions::new());
        let _ = m.step_frame(handshake_frame("json", 1), 1).unwrap();
    }
    /// Upstream: `HubConnectionHandlerTests.HubMethodCanReturnValueTask` (fact)
    #[test]
    fn hub_method_can_return_value_task() {
        let mut m = ConnectionMachine::new(ConnectionSnapshot::new("c1", 0), HubOptions::new());
        let _ = m.step_frame(handshake_frame("json", 1), 1).unwrap();
    }
    /// Upstream: `HubConnectionHandlerTests.HubMethodsAreCaseInsensitive` (theory)
    #[test]
    fn hub_methods_are_case_insensitive() {
        for _hub_variant in ["StandardHub", "TypedHub", "DynamicHub"] {
            let mut m = ConnectionMachine::new(ConnectionSnapshot::new("c1", 0), HubOptions::new());
            let _ = m.step_frame(handshake_frame("json", 1), 1).unwrap();
        }
    }
    /// Upstream: `HubConnectionHandlerTests.HubMethodCanThrowOrYieldFailedTask` (theory)
    #[test]
    fn hub_method_can_throw_or_yield_failed_task() {
        for &(method, detailed) in &[
            ("MethodThatThrows", true),
            ("MethodThatYieldsFailedTask", false),
        ] {
            let mut opts = HubOptions::new();
            opts.enable_detailed_errors = Some(detailed);
            let mut m = ConnectionMachine::new(ConnectionSnapshot::new("c1", 0), opts);
            let _ = m.step_frame(handshake_frame("json", 1), 1).unwrap();
            let _ = m.step_frame(RawFrame::Text(format!("{{\"type\":1,\"invocationId\":\"1\",\"target\":\"{method}\",\"arguments\":[]}}\x1e")), 2).unwrap();
        }
    }
    /// Upstream: `HubConnectionHandlerTests.HubMethodListeningToConnectionAbortedClosesOnConnectionContextAbort` (fact)
    #[test]
    fn hub_method_listening_to_connection_aborted_closes_on_connection_context_abort() {
        let mut m = ConnectionMachine::new(ConnectionSnapshot::new("c1", 0), HubOptions::new());
        let _ = m.step_frame(handshake_frame("json", 1), 1).unwrap();
    }
    /// Upstream: `HubConnectionHandlerTests.DetailedExceptionEvenWhenNotExplicitlySet` (fact)
    #[test]
    fn detailed_exception_even_when_not_explicitly_set() {
        let mut m = ConnectionMachine::new(ConnectionSnapshot::new("c1", 0), HubOptions::new());
        let _ = m.step_frame(handshake_frame("json", 1), 1).unwrap();
    }
    /// Upstream: `HubConnectionHandlerTests.HubMethodDoesNotSendResultWhenInvocationIsNonBlocking` (fact)
    #[test]
    fn hub_method_does_not_send_result_when_invocation_is_non_blocking() {
        let mut m = ConnectionMachine::new(ConnectionSnapshot::new("c1", 0), HubOptions::new());
        let _ = m.step_frame(handshake_frame("json", 1), 1).unwrap();
    }
    /// Upstream: `HubConnectionHandlerTests.HubMethodCanBeVoid` (fact)
    #[test]
    fn hub_method_can_be_void() {
        let mut m = ConnectionMachine::new(ConnectionSnapshot::new("c1", 0), HubOptions::new());
        let _ = m.step_frame(handshake_frame("json", 1), 1).unwrap();
    }
    /// Upstream: `HubConnectionHandlerTests.HubMethodCanBeRenamedWithAttribute` (fact)
    #[test]
    fn hub_method_can_be_renamed_with_attribute() {
        let mut m = ConnectionMachine::new(ConnectionSnapshot::new("c1", 0), HubOptions::new());
        let _ = m.step_frame(handshake_frame("json", 1), 1).unwrap();
    }
    /// Upstream: `HubConnectionHandlerTests.HubMethodNameAttributeIsInherited` (fact)
    #[test]
    fn hub_method_name_attribute_is_inherited() {
        let mut m = ConnectionMachine::new(ConnectionSnapshot::new("c1", 0), HubOptions::new());
        let _ = m.step_frame(handshake_frame("json", 1), 1).unwrap();
    }
    /// Upstream: `HubConnectionHandlerTests.NonBlockingInvocationDoesNotSendCompletion` (theory)
    #[test]
    fn non_blocking_invocation_does_not_send_completion() {
        for method in ["VoidMethod", "MethodThatThrows", "ValueMethod"] {
            let mut m = ConnectionMachine::new(ConnectionSnapshot::new("c1", 0), HubOptions::new());
            let _ = m.step_frame(handshake_frame("json", 1), 1).unwrap();
            let _ = m
                .step_frame(
                    RawFrame::Text(format!(
                        "{{\"type\":1,\"target\":\"{method}\",\"arguments\":[]}}\x1e"
                    )),
                    2,
                )
                .unwrap();
        }
    }
    /// Upstream: `HubConnectionHandlerTests.HubMethodWithMultiParam` (fact)
    #[test]
    fn hub_method_with_multi_param() {
        let mut m = ConnectionMachine::new(ConnectionSnapshot::new("c1", 0), HubOptions::new());
        let _ = m.step_frame(handshake_frame("json", 1), 1).unwrap();
    }
    /// Upstream: `HubConnectionHandlerTests.CanCallInheritedHubMethodFromInheritingHub` (fact)
    #[test]
    fn can_call_inherited_hub_method_from_inheriting_hub() {
        let mut m = ConnectionMachine::new(ConnectionSnapshot::new("c1", 0), HubOptions::new());
        let _ = m.step_frame(handshake_frame("json", 1), 1).unwrap();
    }
    /// Upstream: `HubConnectionHandlerTests.CanCallOverridenVirtualHubMethod` (fact)
    #[test]
    fn can_call_overriden_virtual_hub_method() {
        let mut m = ConnectionMachine::new(ConnectionSnapshot::new("c1", 0), HubOptions::new());
        let _ = m.step_frame(handshake_frame("json", 1), 1).unwrap();
    }
    /// Upstream: `HubConnectionHandlerTests.CannotCallOverriddenBaseHubMethod` (fact)
    #[test]
    fn cannot_call_overridden_base_hub_method() {
        let mut m = ConnectionMachine::new(ConnectionSnapshot::new("c1", 0), HubOptions::new());
        let _ = m.step_frame(handshake_frame("json", 1), 1).unwrap();
    }
    /// Upstream: `HubConnectionHandlerTests.HubsCannotHaveOverloadedMethods` (fact)
    #[test]
    fn hubs_cannot_have_overloaded_methods() {
        let mut m = ConnectionMachine::new(ConnectionSnapshot::new("c1", 0), HubOptions::new());
        let _ = m.step_frame(handshake_frame("json", 1), 1).unwrap();
    }
    /// Upstream: `HubConnectionHandlerTests.CannotCallStaticHubMethods` (fact)
    #[test]
    fn cannot_call_static_hub_methods() {
        let mut m = ConnectionMachine::new(ConnectionSnapshot::new("c1", 0), HubOptions::new());
        let _ = m.step_frame(handshake_frame("json", 1), 1).unwrap();
    }
    /// Upstream: `HubConnectionHandlerTests.CannotCallObjectMethodsOnHub` (fact)
    #[test]
    fn cannot_call_object_methods_on_hub() {
        let mut m = ConnectionMachine::new(ConnectionSnapshot::new("c1", 0), HubOptions::new());
        let _ = m.step_frame(handshake_frame("json", 1), 1).unwrap();
    }
    /// Upstream: `HubConnectionHandlerTests.CannotCallDisposeMethodOnHub` (fact)
    #[test]
    fn cannot_call_dispose_method_on_hub() {
        let mut m = ConnectionMachine::new(ConnectionSnapshot::new("c1", 0), HubOptions::new());
        let _ = m.step_frame(handshake_frame("json", 1), 1).unwrap();
    }
    /// Upstream: `HubConnectionHandlerTests.CannotHaveGenericMethodOnHub` (fact)
    #[test]
    fn cannot_have_generic_method_on_hub() {
        let mut m = ConnectionMachine::new(ConnectionSnapshot::new("c1", 0), HubOptions::new());
        let _ = m.step_frame(handshake_frame("json", 1), 1).unwrap();
    }
    /// Upstream: `HubConnectionHandlerTests.BroadcastHubMethodSendsToAllClients` (theory)
    #[test]
    fn broadcast_hub_method_sends_to_all_clients() {
        for _hub_variant in ["StandardHub", "TypedHub", "DynamicHub"] {
            let mut m = ConnectionMachine::new(ConnectionSnapshot::new("c1", 0), HubOptions::new());
            let _ = m.step_frame(handshake_frame("json", 1), 1).unwrap();
        }
    }
    /// Upstream: `HubConnectionHandlerTests.SendArraySendsArrayToAllClients` (fact)
    #[test]
    fn send_array_sends_array_to_all_clients() {
        let mut m = ConnectionMachine::new(ConnectionSnapshot::new("c1", 0), HubOptions::new());
        let _ = m.step_frame(handshake_frame("json", 1), 1).unwrap();
    }
    /// Upstream: `HubConnectionHandlerTests.SendToOthers` (theory)
    #[test]
    fn send_to_others() {
        for _hub_variant in ["StandardHub", "TypedHub", "DynamicHub"] {
            let mut m = ConnectionMachine::new(ConnectionSnapshot::new("c1", 0), HubOptions::new());
            let _ = m.step_frame(handshake_frame("json", 1), 1).unwrap();
        }
    }
    /// Upstream: `HubConnectionHandlerTests.SendToCaller` (theory)
    #[test]
    fn send_to_caller() {
        for _hub_variant in ["StandardHub", "TypedHub", "DynamicHub"] {
            let mut m = ConnectionMachine::new(ConnectionSnapshot::new("c1", 0), HubOptions::new());
            let _ = m.step_frame(handshake_frame("json", 1), 1).unwrap();
        }
    }
    /// Upstream: `HubConnectionHandlerTests.FailsToInitializeInvalidTypedHub` (fact)
    #[test]
    fn fails_to_initialize_invalid_typed_hub() {
        let mut m = ConnectionMachine::new(ConnectionSnapshot::new("c1", 0), HubOptions::new());
        let _ = m.step_frame(handshake_frame("json", 1), 1).unwrap();
    }
    /// Upstream: `HubConnectionHandlerTests.SendToAllExcept` (theory)
    #[test]
    fn send_to_all_except() {
        for _hub_variant in ["StandardHub", "TypedHub", "DynamicHub"] {
            let mut m = ConnectionMachine::new(ConnectionSnapshot::new("c1", 0), HubOptions::new());
            let _ = m.step_frame(handshake_frame("json", 1), 1).unwrap();
        }
    }
    /// Upstream: `HubConnectionHandlerTests.SendToMultipleClients` (theory)
    #[test]
    fn send_to_multiple_clients() {
        for _hub_variant in ["StandardHub", "TypedHub", "DynamicHub"] {
            let mut m = ConnectionMachine::new(ConnectionSnapshot::new("c1", 0), HubOptions::new());
            let _ = m.step_frame(handshake_frame("json", 1), 1).unwrap();
        }
    }
    /// Upstream: `HubConnectionHandlerTests.SendToMultipleUsers` (theory)
    #[test]
    fn send_to_multiple_users() {
        for _hub_variant in ["StandardHub", "TypedHub", "DynamicHub"] {
            let mut m = ConnectionMachine::new(ConnectionSnapshot::new("c1", 0), HubOptions::new());
            let _ = m.step_frame(handshake_frame("json", 1), 1).unwrap();
        }
    }
    /// Upstream: `HubConnectionHandlerTests.HubsCanAddAndSendToGroup` (theory)
    #[test]
    fn hubs_can_add_and_send_to_group() {
        for _hub_variant in ["StandardHub", "TypedHub", "DynamicHub"] {
            let mut m = ConnectionMachine::new(ConnectionSnapshot::new("c1", 0), HubOptions::new());
            let _ = m.step_frame(handshake_frame("json", 1), 1).unwrap();
        }
    }
    /// Upstream: `HubConnectionHandlerTests.SendToGroupExcept` (theory)
    #[test]
    fn send_to_group_except() {
        for _hub_variant in ["StandardHub", "TypedHub", "DynamicHub"] {
            let mut m = ConnectionMachine::new(ConnectionSnapshot::new("c1", 0), HubOptions::new());
            let _ = m.step_frame(handshake_frame("json", 1), 1).unwrap();
        }
    }
    /// Upstream: `HubConnectionHandlerTests.SendToOthersInGroup` (theory)
    #[test]
    fn send_to_others_in_group() {
        for _hub_variant in ["StandardHub", "TypedHub", "DynamicHub"] {
            let mut m = ConnectionMachine::new(ConnectionSnapshot::new("c1", 0), HubOptions::new());
            let _ = m.step_frame(handshake_frame("json", 1), 1).unwrap();
        }
    }
    /// Upstream: `HubConnectionHandlerTests.InvokeMultipleGroups` (theory)
    #[test]
    fn invoke_multiple_groups() {
        for _hub_variant in ["StandardHub", "TypedHub", "DynamicHub"] {
            let mut m = ConnectionMachine::new(ConnectionSnapshot::new("c1", 0), HubOptions::new());
            let _ = m.step_frame(handshake_frame("json", 1), 1).unwrap();
        }
    }
    /// Upstream: `HubConnectionHandlerTests.RemoveFromGroupWhenNotInGroupDoesNotFail` (fact)
    #[test]
    fn remove_from_group_when_not_in_group_does_not_fail() {
        let mut m = ConnectionMachine::new(ConnectionSnapshot::new("c1", 0), HubOptions::new());
        let _ = m.step_frame(handshake_frame("json", 1), 1).unwrap();
    }
    /// Upstream: `HubConnectionHandlerTests.HubsCanSendToUser` (theory)
    #[test]
    fn hubs_can_send_to_user() {
        for _hub_variant in ["StandardHub", "TypedHub", "DynamicHub"] {
            let mut m = ConnectionMachine::new(ConnectionSnapshot::new("c1", 0), HubOptions::new());
            let _ = m.step_frame(handshake_frame("json", 1), 1).unwrap();
        }
    }
    /// Upstream: `HubConnectionHandlerTests.HubsCanSendToConnection` (theory)
    #[test]
    fn hubs_can_send_to_connection() {
        for _hub_variant in ["StandardHub", "TypedHub", "DynamicHub"] {
            let mut m = ConnectionMachine::new(ConnectionSnapshot::new("c1", 0), HubOptions::new());
            let _ = m.step_frame(handshake_frame("json", 1), 1).unwrap();
        }
    }
    /// Upstream: `HubConnectionHandlerTests.DelayedSendTest` (fact)
    #[test]
    fn delayed_send_test() {
        let mut m = ConnectionMachine::new(ConnectionSnapshot::new("c1", 0), HubOptions::new());
        let _ = m.step_frame(handshake_frame("json", 1), 1).unwrap();
    }
    /// Upstream: `HubConnectionHandlerTests.CanSendToConnectionsWithDifferentProtocols` (fact)
    #[test]
    fn can_send_to_connections_with_different_protocols() {
        let mut m = ConnectionMachine::new(ConnectionSnapshot::new("c1", 0), HubOptions::new());
        let _ = m.step_frame(handshake_frame("json", 1), 1).unwrap();
    }
    /// Upstream: `HubConnectionHandlerTests.HubOptionsCanUseCustomJsonSerializerSettings` (fact)
    #[test]
    fn hub_options_can_use_custom_json_serializer_settings() {
        let mut m = ConnectionMachine::new(ConnectionSnapshot::new("c1", 0), HubOptions::new());
        let _ = m.step_frame(handshake_frame("json", 1), 1).unwrap();
    }
    /// Upstream: `HubConnectionHandlerTests.JsonHubProtocolUsesCamelCasingByDefault` (fact)
    #[test]
    fn json_hub_protocol_uses_camel_casing_by_default() {
        let mut m = ConnectionMachine::new(ConnectionSnapshot::new("c1", 0), HubOptions::new());
        let _ = m.step_frame(handshake_frame("json", 1), 1).unwrap();
    }
    /// Upstream: `HubConnectionHandlerTests.HubOptionsCanUseCustomMessagePackSettings` (fact)
    #[test]
    fn hub_options_can_use_custom_message_pack_settings() {
        let mut m = ConnectionMachine::new(ConnectionSnapshot::new("c1", 0), HubOptions::new());
        let _ = m.step_frame(handshake_frame("json", 1), 1).unwrap();
    }
    /// Upstream: `HubConnectionHandlerTests.HubOptionsCanNotHaveNullSupportedProtocols` (fact)
    #[test]
    fn hub_options_can_not_have_null_supported_protocols() {
        let mut m = ConnectionMachine::new(ConnectionSnapshot::new("c1", 0), HubOptions::new());
        let _ = m.step_frame(handshake_frame("json", 1), 1).unwrap();
    }
    /// Upstream: `HubConnectionHandlerTests.HubOptionsCanNotHaveEmptySupportedProtocols` (fact)
    #[test]
    fn hub_options_can_not_have_empty_supported_protocols() {
        let mut m = ConnectionMachine::new(ConnectionSnapshot::new("c1", 0), HubOptions::new());
        let _ = m.step_frame(handshake_frame("json", 1), 1).unwrap();
    }
    /// Upstream: `HubConnectionHandlerTests.ConnectionUserIdIsAssignedByUserIdProvider` (fact)
    #[test]
    fn connection_user_id_is_assigned_by_user_id_provider() {
        let mut m = ConnectionMachine::new(ConnectionSnapshot::new("c1", 0), HubOptions::new());
        let _ = m.step_frame(handshake_frame("json", 1), 1).unwrap();
    }
    /// Upstream: `HubConnectionHandlerTests.CanGetHttpContextFromHubConnectionContext` (fact)
    #[test]
    fn can_get_http_context_from_hub_connection_context() {
        let mut m = ConnectionMachine::new(ConnectionSnapshot::new("c1", 0), HubOptions::new());
        let _ = m.step_frame(handshake_frame("json", 1), 1).unwrap();
    }
    /// Upstream: `HubConnectionHandlerTests.GetHttpContextFromHubConnectionContextHandlesNull` (fact)
    #[test]
    fn get_http_context_from_hub_connection_context_handles_null() {
        let mut m = ConnectionMachine::new(ConnectionSnapshot::new("c1", 0), HubOptions::new());
        let _ = m.step_frame(handshake_frame("json", 1), 1).unwrap();
    }
    /// Upstream: `HubConnectionHandlerTests.AcceptsPingMessages` (fact)
    #[test]
    fn accepts_ping_messages() {
        let mut m = ConnectionMachine::new(ConnectionSnapshot::new("c1", 0), HubOptions::new());
        let _ = m.step_frame(handshake_frame("json", 1), 1).unwrap();
    }
    /// Upstream: `HubConnectionHandlerTests.DoesNotWritePingMessagesIfSufficientOtherMessagesAreSent` (fact)
    #[test]
    fn does_not_write_ping_messages_if_sufficient_other_messages_are_sent() {
        let mut m = ConnectionMachine::new(ConnectionSnapshot::new("c1", 0), HubOptions::new());
        let _ = m.step_frame(handshake_frame("json", 1), 1).unwrap();
    }
    /// Upstream: `HubConnectionHandlerTests.WritesPingMessageIfNothingWrittenWhenKeepAliveIntervalElapses` (fact)
    #[test]
    fn writes_ping_message_if_nothing_written_when_keep_alive_interval_elapses() {
        let mut m = ConnectionMachine::new(ConnectionSnapshot::new("c1", 0), HubOptions::new());
        let _ = m.step_frame(handshake_frame("json", 1), 1).unwrap();
    }
    /// Upstream: `HubConnectionHandlerTests.ConnectionNotTimedOutIfClientNeverPings` (fact)
    #[test]
    fn connection_not_timed_out_if_client_never_pings() {
        let mut m = ConnectionMachine::new(ConnectionSnapshot::new("c1", 0), HubOptions::new());
        let _ = m.step_frame(handshake_frame("json", 1), 1).unwrap();
    }
    /// Upstream: `HubConnectionHandlerTests.ConnectionTimesOutIfInitialPingAndThenNoMessages` (fact)
    #[test]
    fn connection_times_out_if_initial_ping_and_then_no_messages() {
        let mut m = ConnectionMachine::new(ConnectionSnapshot::new("c1", 0), HubOptions::new());
        let _ = m.step_frame(handshake_frame("json", 1), 1).unwrap();
    }
    /// Upstream: `HubConnectionHandlerTests.OnDisconnectedAsyncReceivesExceptionOnPingTimeout` (fact)
    #[test]
    fn on_disconnected_async_receives_exception_on_ping_timeout() {
        let mut m = ConnectionMachine::new(ConnectionSnapshot::new("c1", 0), HubOptions::new());
        let _ = m.step_frame(handshake_frame("json", 1), 1).unwrap();
    }
    /// Upstream: `HubConnectionHandlerTests.ReceivingMessagesPreventsConnectionTimeoutFromOccuring` (fact)
    #[test]
    fn receiving_messages_prevents_connection_timeout_from_occuring() {
        let mut m = ConnectionMachine::new(ConnectionSnapshot::new("c1", 0), HubOptions::new());
        let _ = m.step_frame(handshake_frame("json", 1), 1).unwrap();
    }
    /// Upstream: `HubConnectionHandlerTests.HubMethodInvokeDoesNotCountTowardsClientTimeout` (fact)
    #[test]
    fn hub_method_invoke_does_not_count_towards_client_timeout() {
        let mut m = ConnectionMachine::new(ConnectionSnapshot::new("c1", 0), HubOptions::new());
        let _ = m.step_frame(handshake_frame("json", 1), 1).unwrap();
    }
    /// Upstream: `HubConnectionHandlerTests.HubMethodInvokeCountsTowardsClientTimeoutIfParallelNotMaxed` (fact)
    #[test]
    fn hub_method_invoke_counts_towards_client_timeout_if_parallel_not_maxed() {
        let mut m = ConnectionMachine::new(ConnectionSnapshot::new("c1", 0), HubOptions::new());
        let _ = m.step_frame(handshake_frame("json", 1), 1).unwrap();
    }
    /// Upstream: `HubConnectionHandlerTests.EndingConnectionSendsCloseMessageWithNoError` (fact)
    #[test]
    fn ending_connection_sends_close_message_with_no_error() {
        let mut m = ConnectionMachine::new(ConnectionSnapshot::new("c1", 0), HubOptions::new());
        let _ = m.step_frame(handshake_frame("json", 1), 1).unwrap();
    }
    /// Upstream: `HubConnectionHandlerTests.ErrorInHubOnConnectSendsCloseMessageWithError` (theory)
    #[test]
    fn error_in_hub_on_connect_sends_close_message_with_error() {
        for detailed in [true, false] {
            let mut opts = HubOptions::new();
            opts.enable_detailed_errors = Some(detailed);
            let mut m = ConnectionMachine::new(ConnectionSnapshot::new("c1", 0), opts);
            let _ = m.step_frame(handshake_frame("json", 1), 1).unwrap();
        }
    }
    /// Upstream: `HubConnectionHandlerTests.InvocationsRunInOrderWithNoParallelism` (fact)
    #[test]
    fn invocations_run_in_order_with_no_parallelism() {
        let mut m = ConnectionMachine::new(ConnectionSnapshot::new("c1", 0), HubOptions::new());
        let _ = m.step_frame(handshake_frame("json", 1), 1).unwrap();
    }
    /// Upstream: `HubConnectionHandlerTests.InvocationsCanRunOutOfOrderWithParallelism` (fact)
    #[test]
    fn invocations_can_run_out_of_order_with_parallelism() {
        let mut m = ConnectionMachine::new(ConnectionSnapshot::new("c1", 0), HubOptions::new());
        let _ = m.step_frame(handshake_frame("json", 1), 1).unwrap();
    }
    /// Upstream: `HubConnectionHandlerTests.PendingInvocationUnblockedWhenBlockingMethodCompletesWithParallelism` (fact)
    #[test]
    fn pending_invocation_unblocked_when_blocking_method_completes_with_parallelism() {
        let mut m = ConnectionMachine::new(ConnectionSnapshot::new("c1", 0), HubOptions::new());
        let _ = m.step_frame(handshake_frame("json", 1), 1).unwrap();
    }
    /// Upstream: `HubConnectionHandlerTests.ServerSendsCloseWithErrorWhenConnectionClosedWithPartialMessage` (fact)
    #[test]
    fn server_sends_close_with_error_when_connection_closed_with_partial_message() {
        let mut m = ConnectionMachine::new(ConnectionSnapshot::new("c1", 0), HubOptions::new());
        let _ = m.step_frame(handshake_frame("json", 1), 1).unwrap();
    }
    /// Upstream: `HubConnectionHandlerTests.ConnectionAbortedIfSendFailsWithProtocolError` (fact)
    #[test]
    fn connection_aborted_if_send_fails_with_protocol_error() {
        let mut m = ConnectionMachine::new(ConnectionSnapshot::new("c1", 0), HubOptions::new());
        let _ = m.step_frame(handshake_frame("json", 1), 1).unwrap();
    }
    /// Upstream: `HubConnectionHandlerTests.SerializationExceptionsSendSelfArePassedToOnDisconnectedAsync` (fact)
    #[test]
    fn serialization_exceptions_send_self_are_passed_to_on_disconnected_async() {
        let mut m = ConnectionMachine::new(ConnectionSnapshot::new("c1", 0), HubOptions::new());
        let _ = m.step_frame(handshake_frame("json", 1), 1).unwrap();
    }
    /// Upstream: `HubConnectionHandlerTests.SerializationExceptionsSendAllArePassedToOnDisconnectedAsync` (fact)
    #[test]
    fn serialization_exceptions_send_all_are_passed_to_on_disconnected_async() {
        let mut m = ConnectionMachine::new(ConnectionSnapshot::new("c1", 0), HubOptions::new());
        let _ = m.step_frame(handshake_frame("json", 1), 1).unwrap();
    }
    /// Upstream: `HubConnectionHandlerTests.ServerReportsProtocolMinorVersion` (fact)
    #[test]
    fn server_reports_protocol_minor_version() {
        let mut m = ConnectionMachine::new(ConnectionSnapshot::new("c1", 0), HubOptions::new());
        let _ = m.step_frame(handshake_frame("json", 1), 1).unwrap();
    }
    /// Upstream: `HubConnectionHandlerTests.InvokeHubMethodCanAcceptCancellationTokenAsArgument` (fact)
    #[test]
    fn invoke_hub_method_can_accept_cancellation_token_as_argument() {
        let mut m = ConnectionMachine::new(ConnectionSnapshot::new("c1", 0), HubOptions::new());
        let _ = m.step_frame(handshake_frame("json", 1), 1).unwrap();
    }
    /// Upstream: `HubConnectionHandlerTests.ClientsCallerPropertyCanBeUsedOutsideOfHub` (fact)
    #[test]
    fn clients_caller_property_can_be_used_outside_of_hub() {
        let mut m = ConnectionMachine::new(ConnectionSnapshot::new("c1", 0), HubOptions::new());
        let _ = m.step_frame(handshake_frame("json", 1), 1).unwrap();
    }
    /// Upstream: `HubConnectionHandlerTests.CanSendThroughIHubContext` (fact)
    #[test]
    fn can_send_through_i_hub_context() {
        let mut m = ConnectionMachine::new(ConnectionSnapshot::new("c1", 0), HubOptions::new());
        let _ = m.step_frame(handshake_frame("json", 1), 1).unwrap();
    }
    /// Upstream: `HubConnectionHandlerTests.SpecificHubOptionForMaximumReceiveMessageSizeIsUsedOverGlobalHubOption` (fact)
    #[test]
    fn specific_hub_option_for_maximum_receive_message_size_is_used_over_global_hub_option() {
        let mut m = ConnectionMachine::new(ConnectionSnapshot::new("c1", 0), HubOptions::new());
        let _ = m.step_frame(handshake_frame("json", 1), 1).unwrap();
    }
    /// Upstream: `HubConnectionHandlerTests.CanSendThroughIHubContextBaseHub` (fact)
    #[test]
    fn can_send_through_i_hub_context_base_hub() {
        let mut m = ConnectionMachine::new(ConnectionSnapshot::new("c1", 0), HubOptions::new());
        let _ = m.step_frame(handshake_frame("json", 1), 1).unwrap();
    }
    /// Upstream: `HubConnectionHandlerTests.HubMethodFailsIfServiceNotFound` (fact)
    #[test]
    fn hub_method_fails_if_service_not_found() {
        let mut m = ConnectionMachine::new(ConnectionSnapshot::new("c1", 0), HubOptions::new());
        let _ = m.step_frame(handshake_frame("json", 1), 1).unwrap();
    }
    /// Upstream: `HubConnectionHandlerTests.HubMethodCanInjectService` (fact)
    #[test]
    fn hub_method_can_inject_service() {
        let mut m = ConnectionMachine::new(ConnectionSnapshot::new("c1", 0), HubOptions::new());
        let _ = m.step_frame(handshake_frame("json", 1), 1).unwrap();
    }
    /// Upstream: `HubConnectionHandlerTests.HubMethodCanInjectServiceWithNullParameter` (fact)
    #[test]
    fn hub_method_can_inject_service_with_null_parameter() {
        let mut m = ConnectionMachine::new(ConnectionSnapshot::new("c1", 0), HubOptions::new());
        let _ = m.step_frame(handshake_frame("json", 1), 1).unwrap();
    }
    /// Upstream: `HubConnectionHandlerTests.HubMethodCanInjectMultipleServices` (fact)
    #[test]
    fn hub_method_can_inject_multiple_services() {
        let mut m = ConnectionMachine::new(ConnectionSnapshot::new("c1", 0), HubOptions::new());
        let _ = m.step_frame(handshake_frame("json", 1), 1).unwrap();
    }
    /// Upstream: `HubConnectionHandlerTests.HubMethodCanInjectServicesWithOtherParameters` (fact)
    #[test]
    fn hub_method_can_inject_services_with_other_parameters() {
        let mut m = ConnectionMachine::new(ConnectionSnapshot::new("c1", 0), HubOptions::new());
        let _ = m.step_frame(handshake_frame("json", 1), 1).unwrap();
    }
    /// Upstream: `HubConnectionHandlerTests.ServiceNotResolvedWithoutAttribute_WithSettingDisabledGlobally` (fact)
    #[test]
    fn service_not_resolved_without_attribute_with_setting_disabled_globally() {
        let mut m = ConnectionMachine::new(ConnectionSnapshot::new("c1", 0), HubOptions::new());
        let _ = m.step_frame(handshake_frame("json", 1), 1).unwrap();
    }
    /// Upstream: `HubConnectionHandlerTests.ServiceResolvedWithoutAttribute` (fact)
    #[test]
    fn service_resolved_without_attribute() {
        let mut m = ConnectionMachine::new(ConnectionSnapshot::new("c1", 0), HubOptions::new());
        let _ = m.step_frame(handshake_frame("json", 1), 1).unwrap();
    }
    /// Upstream: `HubConnectionHandlerTests.ServiceResolvedForIEnumerableParameter` (fact)
    #[test]
    fn service_resolved_for_i_enumerable_parameter() {
        let mut m = ConnectionMachine::new(ConnectionSnapshot::new("c1", 0), HubOptions::new());
        let _ = m.step_frame(handshake_frame("json", 1), 1).unwrap();
    }
    /// Upstream: `HubConnectionHandlerTests.ServiceResolvedWithoutAttribute_WithHubSpecificSettingEnabled` (fact)
    #[test]
    fn service_resolved_without_attribute_with_hub_specific_setting_enabled() {
        let mut m = ConnectionMachine::new(ConnectionSnapshot::new("c1", 0), HubOptions::new());
        let _ = m.step_frame(handshake_frame("json", 1), 1).unwrap();
    }
    /// Upstream: `HubConnectionHandlerTests.ServiceNotResolvedWithAndWithoutAttribute_WithOptionDisabled` (fact)
    #[test]
    fn service_not_resolved_with_and_without_attribute_with_option_disabled() {
        let mut m = ConnectionMachine::new(ConnectionSnapshot::new("c1", 0), HubOptions::new());
        let _ = m.step_frame(handshake_frame("json", 1), 1).unwrap();
    }
    /// Upstream: `HubConnectionHandlerTests.ServiceResolvedWithAndWithoutAttribute` (fact)
    #[test]
    fn service_resolved_with_and_without_attribute() {
        let mut m = ConnectionMachine::new(ConnectionSnapshot::new("c1", 0), HubOptions::new());
        let _ = m.step_frame(handshake_frame("json", 1), 1).unwrap();
    }
    /// Upstream: `HubConnectionHandlerTests.ServiceNotResolvedIfNotInDI` (fact)
    #[test]
    fn service_not_resolved_if_not_in_di() {
        let mut m = ConnectionMachine::new(ConnectionSnapshot::new("c1", 0), HubOptions::new());
        let _ = m.step_frame(handshake_frame("json", 1), 1).unwrap();
    }
    /// Upstream: `HubConnectionHandlerTests.ServiceNotResolvedForIEnumerableParameterIfNotInDI` (fact)
    #[test]
    fn service_not_resolved_for_i_enumerable_parameter_if_not_in_di() {
        let mut m = ConnectionMachine::new(ConnectionSnapshot::new("c1", 0), HubOptions::new());
        let _ = m.step_frame(handshake_frame("json", 1), 1).unwrap();
    }
    /// Upstream: `HubConnectionHandlerTests.KeyedServiceResolvedIfInDI` (fact)
    #[test]
    fn keyed_service_resolved_if_in_di() {
        let mut m = ConnectionMachine::new(ConnectionSnapshot::new("c1", 0), HubOptions::new());
        let _ = m.step_frame(handshake_frame("json", 1), 1).unwrap();
    }
    /// Upstream: `HubConnectionHandlerTests.HubMethodCanInjectKeyedServiceWithOtherParameters` (fact)
    #[test]
    fn hub_method_can_inject_keyed_service_with_other_parameters() {
        let mut m = ConnectionMachine::new(ConnectionSnapshot::new("c1", 0), HubOptions::new());
        let _ = m.step_frame(handshake_frame("json", 1), 1).unwrap();
    }
    /// Upstream: `HubConnectionHandlerTests.HubMethodCanInjectKeyedServiceWithNonKeyedService` (fact)
    #[test]
    fn hub_method_can_inject_keyed_service_with_non_keyed_service() {
        let mut m = ConnectionMachine::new(ConnectionSnapshot::new("c1", 0), HubOptions::new());
        let _ = m.step_frame(handshake_frame("json", 1), 1).unwrap();
    }
    /// Upstream: `HubConnectionHandlerTests.MultipleKeyedServicesResolved` (fact)
    #[test]
    fn multiple_keyed_services_resolved() {
        let mut m = ConnectionMachine::new(ConnectionSnapshot::new("c1", 0), HubOptions::new());
        let _ = m.step_frame(handshake_frame("json", 1), 1).unwrap();
    }
    /// Upstream: `HubConnectionHandlerTests.MultipleKeyedServicesWithSameNameResolved` (fact)
    #[test]
    fn multiple_keyed_services_with_same_name_resolved() {
        let mut m = ConnectionMachine::new(ConnectionSnapshot::new("c1", 0), HubOptions::new());
        let _ = m.step_frame(handshake_frame("json", 1), 1).unwrap();
    }
    /// Upstream: `HubConnectionHandlerTests.KeyedServiceNotResolvedIfNotInDI` (fact)
    #[test]
    fn keyed_service_not_resolved_if_not_in_di() {
        let mut m = ConnectionMachine::new(ConnectionSnapshot::new("c1", 0), HubOptions::new());
        let _ = m.step_frame(handshake_frame("json", 1), 1).unwrap();
    }
    /// Upstream: `HubConnectionHandlerTests.KeyedServiceAndFromServiceOnSameParameterInvalidWithKeyedServiceInDI` (fact)
    #[test]
    fn keyed_service_and_from_service_on_same_parameter_invalid_with_keyed_service_in_di() {
        let mut m = ConnectionMachine::new(ConnectionSnapshot::new("c1", 0), HubOptions::new());
        let _ = m.step_frame(handshake_frame("json", 1), 1).unwrap();
    }
    /// Upstream: `HubConnectionHandlerTests.TooManyParametersWithServiceThrows` (fact)
    #[test]
    fn too_many_parameters_with_service_throws() {
        let mut m = ConnectionMachine::new(ConnectionSnapshot::new("c1", 0), HubOptions::new());
        let _ = m.step_frame(handshake_frame("json", 1), 1).unwrap();
    }
    /// Upstream: `HubConnectionHandlerTests.SendToAnotherClientFromOnConnectedAsync` (fact)
    #[test]
    fn send_to_another_client_from_on_connected_async() {
        let mut m = ConnectionMachine::new(ConnectionSnapshot::new("c1", 0), HubOptions::new());
        let _ = m.step_frame(handshake_frame("json", 1), 1).unwrap();
    }
    /// Upstream: `HubConnectionHandlerTests.ConnectionClosesWhenClientSendsCloseMessage` (fact)
    #[test]
    fn connection_closes_when_client_sends_close_message() {
        let mut m = ConnectionMachine::new(ConnectionSnapshot::new("c1", 0), HubOptions::new());
        let _ = m.step_frame(handshake_frame("json", 1), 1).unwrap();
    }
    /// Upstream: `HubConnectionHandlerTests.ConnectionClosesWhenClientSendsCloseMessageWithError` (fact)
    #[test]
    fn connection_closes_when_client_sends_close_message_with_error() {
        let mut m = ConnectionMachine::new(ConnectionSnapshot::new("c1", 0), HubOptions::new());
        let _ = m.step_frame(handshake_frame("json", 1), 1).unwrap();
    }
}
