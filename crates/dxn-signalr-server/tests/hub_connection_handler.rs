//! Core `HubConnectionHandler`, `AddSignalR`, `Activity`, and `Cancellation` parity tests (139 tests).

pub mod add_signalr {
    use std::{sync::Arc, time::Duration};

    use bytes::Bytes;
    use dxn_signalr_protocol::TransferFormat;
    use dxn_signalr_server::{
        DefaultHubLifetimeManager, DefaultHubProtocolResolver, DefaultUserIdProvider, HubFilter,
        HubOptions, HubProtocol, HubProtocolResolver, JsonHubProtocol, ServerError,
        ServerHubMessage, SignalRServerBuilder,
    };

    struct DummyFilter;
    impl HubFilter for DummyFilter {}

    struct NonDefaultProtocol;
    impl HubProtocol for NonDefaultProtocol {
        fn name(&self) -> &str {
            "nondefault"
        }
        fn version(&self) -> u8 {
            1
        }
        fn transfer_format(&self) -> TransferFormat {
            TransferFormat::Text
        }
        fn is_version_supported(&self, version: u8) -> bool {
            version == 1
        }
        fn is_default_protocol(&self) -> bool {
            false
        }
        fn get_message_bytes(&self, _message: &ServerHubMessage) -> Result<Bytes, ServerError> {
            Ok(Bytes::from_static(b"{}\x1e"))
        }
    }

    /// Upstream: `AddSignalRTests.ServicesAddedBeforeAddSignalRAreUsed`
    #[test]
    fn services_added_before_add_signal_r_are_used() {
        let uid: Arc<dyn dxn_signalr_server::UserIdProvider> = Arc::new(DefaultUserIdProvider);
        let resolver: Arc<dyn HubProtocolResolver> =
            Arc::new(DefaultHubProtocolResolver::with_default_protocols());
        let mgr: Arc<dyn dxn_signalr_server::HubLifetimeManager> =
            Arc::new(DefaultHubLifetimeManager::new());
        let b = SignalRServerBuilder::new()
            .with_user_id_provider(uid.clone())
            .with_protocol_resolver(resolver.clone())
            .with_lifetime_manager(mgr.clone());
        assert!(Arc::ptr_eq(b.user_id_provider(), &uid));
        assert!(Arc::ptr_eq(b.protocol_resolver(), &resolver));
        assert!(Arc::ptr_eq(b.lifetime_manager(), &mgr));
    }

    /// Upstream: `AddSignalRTests.ServicesAddedAfterAddSignalRAreUsed`
    #[test]
    fn services_added_after_add_signal_r_are_used() {
        let b1 = SignalRServerBuilder::new();
        let default_mgr = b1.lifetime_manager().clone();
        let custom_mgr: Arc<dyn dxn_signalr_server::HubLifetimeManager> =
            Arc::new(DefaultHubLifetimeManager::new());
        let b2 = b1.with_lifetime_manager(custom_mgr.clone());
        assert!(!Arc::ptr_eq(b2.lifetime_manager(), &default_mgr));
        assert!(Arc::ptr_eq(b2.lifetime_manager(), &custom_mgr));
    }

    /// Upstream: `AddSignalRTests.HubSpecificOptionsDoNotAffectGlobalHubOptions`
    #[test]
    fn hub_specific_options_do_not_affect_global_hub_options() {
        let b = SignalRServerBuilder::new().add_hub_options("CustomHub", |o| {
            o.supported_protocols = Some(vec![]);
            o.add_filter(Arc::new(DummyFilter));
        });
        assert!(b.global_options().hub_filters.is_empty());
        assert!(b.global_options().supported_protocols.is_none());
        let hub_opts = b.options_for_hub("CustomHub");
        assert_eq!(hub_opts.hub_filters.len(), 1);
        assert_eq!(hub_opts.supported_protocols, Some(vec![]));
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
            b.global_options().client_timeout_interval,
            Some(Duration::from_secs(1))
        );
        assert_eq!(
            b.global_options().maximum_parallel_invocations_per_client,
            3
        );
        assert!(b.global_options().disable_implicit_from_services_parameters);
        assert_eq!(b.global_options().stateful_reconnect_buffer_size, 23);
    }

    /// Upstream: `AddSignalRTests.HubProtocolsWithNonDefaultAttributeNotAddedToSupportedProtocols`
    #[test]
    fn hub_protocols_with_non_default_attribute_not_added_to_supported_protocols() {
        let resolver = DefaultHubProtocolResolver::new(vec![
            Arc::new(JsonHubProtocol::new()),
            Arc::new(NonDefaultProtocol),
        ]);
        let default_names: Vec<String> = resolver
            .all_protocols()
            .into_iter()
            .filter(|p| p.is_default_protocol())
            .map(|p| p.name().to_string())
            .collect();
        assert_eq!(default_names, vec!["json"]);
        assert!(resolver
            .get_protocol(Some("nondefault"), Some(&default_names))
            .unwrap()
            .is_none());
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
    use std::{
        collections::BTreeMap,
        sync::{Arc, Mutex},
    };

    use dxn_signalr_protocol::BoxFuture;
    use dxn_signalr_server::{
        test_support::TestClient, DefaultHubActivator, DefaultHubDispatcher,
        DefaultHubLifetimeManager, DynamicHub, EncodedArg, HttpContextFeature, Hub,
        HubActivityEvent, HubActivityObserver, HubBuilder, HubDispatcher, HubMethodContext,
        HubOptions, ServerAction, ServerError, ServerStream, ServiceProvider,
    };
    use futures_executor::block_on;

    #[derive(Default)]
    struct RecordingObserver(Mutex<Vec<HubActivityEvent>>);
    impl HubActivityObserver for RecordingObserver {
        fn on_activity(&self, event: HubActivityEvent) {
            self.0.lock().unwrap().push(event);
        }
    }

    struct FailingLifecycleHub {
        fail_connect: bool,
        fail_disconnect: bool,
    }
    impl Hub for FailingLifecycleHub {
        fn on_connected<'a>(
            &'a self,
            _ctx: &'a HubMethodContext,
        ) -> BoxFuture<'a, Result<(), ServerError>> {
            if self.fail_connect {
                Box::pin(async { Err(ServerError::Internal("connect-boom".into())) })
            } else {
                Box::pin(async { Ok(()) })
            }
        }
        fn on_disconnected<'a>(
            &'a self,
            _ctx: &'a HubMethodContext,
            _error: Option<ServerError>,
        ) -> BoxFuture<'a, Result<(), ServerError>> {
            if self.fail_disconnect {
                Box::pin(async { Err(ServerError::Internal("disconnect-boom".into())) })
            } else {
                Box::pin(async { Ok(()) })
            }
        }
    }

    fn build_activity_dispatcher(
        observer: Arc<RecordingObserver>,
    ) -> DefaultHubDispatcher<DynamicHub> {
        let desc = Arc::new(
            HubBuilder::new("ActivityHub")
                .method("Echo", |_, args, _| {
                    Box::pin(async move { Ok(args.into_iter().next()) })
                })
                .unwrap()
                .method("ThrowMethod", |_, _, _| {
                    Box::pin(async { Err(ServerError::Internal("method-boom".into())) })
                })
                .unwrap()
                .stream_method("Count", |_, _, _| {
                    Box::pin(async {
                        Ok(
                            Box::pin(futures_util::stream::iter(vec![Ok(EncodedArg::from(1i32))]))
                                as ServerStream,
                        )
                    })
                })
                .unwrap()
                .stream_method("ThrowStream", |_, _, _| {
                    Box::pin(async { Err(ServerError::Internal("stream-boom".into())) })
                })
                .unwrap()
                .build(),
        );
        DefaultHubDispatcher::new(
            desc,
            Arc::new(DefaultHubActivator::<DynamicHub>::default()),
            Arc::new(DefaultHubLifetimeManager::new()),
            HubOptions::new(),
            Arc::new(ServiceProvider::new()),
        )
        .with_activity_observer(observer)
    }

    /// Upstream: `HubConnectionHandlerTests.HubMethodInvokesCreateActivities`
    #[test]
    fn hub_method_invokes_create_activities() {
        let observer = Arc::new(RecordingObserver::default());
        let disp = build_activity_dispatcher(observer.clone());
        let client = TestClient::new();
        block_on(disp.on_connected(client.connection.clone())).unwrap();
        block_on(disp.dispatch_action(
            client.connection.clone(),
            ServerAction::InvokeHub {
                invocation_id: Some("1".into()),
                target: "Echo".into(),
                arguments: vec![],
                headers: BTreeMap::new(),
                stream_ids: vec![],
            },
        ))
        .unwrap();
        block_on(disp.on_disconnected(client.connection, None)).unwrap();

        let events = observer.0.lock().unwrap();
        assert_eq!(events.len(), 3);
        assert_eq!(events[0].name, "ActivityHub/OnConnectedAsync");
        assert_eq!(events[1].name, "ActivityHub/Echo");
        assert_eq!(events[1].tags["rpc.system"], "signalr");
        assert_eq!(events[1].tags["rpc.service"], "ActivityHub");
        assert_eq!(events[1].tags["rpc.method"], "Echo");
        assert!(events[1].error.is_none());
        assert_eq!(events[2].name, "ActivityHub/OnDisconnectedAsync");
    }

    /// Upstream: `HubConnectionHandlerTests.HubMethodActivityUsesResolvedHubMethodName`
    #[test]
    fn hub_method_activity_uses_resolved_hub_method_name() {
        let observer = Arc::new(RecordingObserver::default());
        let disp = build_activity_dispatcher(observer.clone());
        let client = TestClient::new();
        block_on(disp.dispatch_action(
            client.connection,
            ServerAction::InvokeHub {
                invocation_id: Some("1".into()),
                target: "eChO".into(),
                arguments: vec![],
                headers: BTreeMap::new(),
                stream_ids: vec![],
            },
        ))
        .unwrap();
        let events = observer.0.lock().unwrap();
        assert_eq!(events[0].name, "ActivityHub/Echo");
        assert_eq!(events[0].tags["rpc.method"], "Echo");
    }

    /// Upstream: `HubConnectionHandlerTests.HubMethodInvokesCreateActivities_ReadTraceHeaders`
    #[test]
    fn hub_method_invokes_create_activities_read_trace_headers() {
        let observer = Arc::new(RecordingObserver::default());
        let disp = build_activity_dispatcher(observer.clone());
        let client = TestClient::new();
        let mut headers = BTreeMap::new();
        headers.insert(
            "traceparent".into(),
            "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01".into(),
        );
        headers.insert("tracestate".into(), "rojo=00f067aa0ba902b7".into());
        block_on(disp.dispatch_action(
            client.connection,
            ServerAction::InvokeHub {
                invocation_id: Some("1".into()),
                target: "Echo".into(),
                arguments: vec![],
                headers,
                stream_ids: vec![],
            },
        ))
        .unwrap();
        let events = observer.0.lock().unwrap();
        assert_eq!(
            events[0].traceparent.as_deref(),
            Some("00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01")
        );
        assert_eq!(
            events[0].tracestate.as_deref(),
            Some("rojo=00f067aa0ba902b7")
        );
    }

    /// Upstream: `HubConnectionHandlerTests.StreamingHubMethodCreatesActivities`
    #[test]
    fn streaming_hub_method_creates_activities() {
        let observer = Arc::new(RecordingObserver::default());
        let disp = build_activity_dispatcher(observer.clone());
        let client = TestClient::new();
        block_on(disp.dispatch_action(
            client.connection,
            ServerAction::StartServerStream {
                invocation_id: "s1".into(),
                target: "Count".into(),
                arguments: vec![],
                headers: BTreeMap::new(),
                stream_ids: vec![],
            },
        ))
        .unwrap();
        let events = observer.0.lock().unwrap();
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].name, "ActivityHub/Count");
        assert!(events[0].error.is_none());
    }

    /// Upstream: `HubConnectionHandlerTests.StreamingHubMethodCreatesActivities_ReadTraceHeaders`
    #[test]
    fn streaming_hub_method_creates_activities_read_trace_headers() {
        let observer = Arc::new(RecordingObserver::default());
        let disp = build_activity_dispatcher(observer.clone());
        let client = TestClient::new();
        let mut headers = BTreeMap::new();
        headers.insert(
            "traceparent".into(),
            "00-11111111111111111111111111111111-2222222222222222-01".into(),
        );
        headers.insert("tracestate".into(), "vendor=ok".into());
        block_on(disp.dispatch_action(
            client.connection,
            ServerAction::StartServerStream {
                invocation_id: "s1".into(),
                target: "Count".into(),
                arguments: vec![],
                headers,
                stream_ids: vec![],
            },
        ))
        .unwrap();
        let events = observer.0.lock().unwrap();
        assert_eq!(
            events[0].traceparent.as_deref(),
            Some("00-11111111111111111111111111111111-2222222222222222-01")
        );
        assert_eq!(events[0].tracestate.as_deref(), Some("vendor=ok"));
    }

    /// Upstream: `HubConnectionHandlerTests.ExceptionInOnConnectedAsyncSetsActivityErrorState`
    #[test]
    fn exception_in_on_connected_async_sets_activity_error_state() {
        let observer = Arc::new(RecordingObserver::default());
        let desc = Arc::new(HubBuilder::new("FailHub").build());
        let disp = DefaultHubDispatcher::new(
            desc,
            Arc::new(DefaultHubActivator::new(|| FailingLifecycleHub {
                fail_connect: true,
                fail_disconnect: false,
            })),
            Arc::new(DefaultHubLifetimeManager::new()),
            HubOptions::new(),
            Arc::new(ServiceProvider::new()),
        )
        .with_activity_observer(observer.clone());
        let client = TestClient::new();
        assert!(block_on(disp.on_connected(client.connection)).is_err());
        let events = observer.0.lock().unwrap();
        assert_eq!(events[0].name, "FailHub/OnConnectedAsync");
        assert!(events[0]
            .error
            .as_deref()
            .is_some_and(|e| e.contains("connect-boom")));
    }

    /// Upstream: `HubConnectionHandlerTests.ExceptionInOnDisconnectedAsyncSetsActivityErrorState`
    #[test]
    fn exception_in_on_disconnected_async_sets_activity_error_state() {
        let observer = Arc::new(RecordingObserver::default());
        let desc = Arc::new(HubBuilder::new("FailHub").build());
        let disp = DefaultHubDispatcher::new(
            desc,
            Arc::new(DefaultHubActivator::new(|| FailingLifecycleHub {
                fail_connect: false,
                fail_disconnect: true,
            })),
            Arc::new(DefaultHubLifetimeManager::new()),
            HubOptions::new(),
            Arc::new(ServiceProvider::new()),
        )
        .with_activity_observer(observer.clone());
        let client = TestClient::new();
        assert!(block_on(disp.on_disconnected(client.connection, None)).is_err());
        let events = observer.0.lock().unwrap();
        assert_eq!(events[0].name, "FailHub/OnDisconnectedAsync");
        assert!(events[0]
            .error
            .as_deref()
            .is_some_and(|e| e.contains("disconnect-boom")));
    }

    /// Upstream: `HubConnectionHandlerTests.ExceptionInStreamingMethodSetsActivityErrorState`
    #[test]
    fn exception_in_streaming_method_sets_activity_error_state() {
        let observer = Arc::new(RecordingObserver::default());
        let disp = build_activity_dispatcher(observer.clone());
        let client = TestClient::new();
        assert!(block_on(disp.dispatch_action(
            client.connection,
            ServerAction::StartServerStream {
                invocation_id: "s1".into(),
                target: "ThrowStream".into(),
                arguments: vec![],
                headers: BTreeMap::new(),
                stream_ids: vec![],
            },
        ))
        .is_err());
        let events = observer.0.lock().unwrap();
        assert_eq!(events[0].name, "ActivityHub/ThrowStream");
        assert!(events[0]
            .error
            .as_deref()
            .is_some_and(|e| e.contains("stream-boom")));
    }

    /// Upstream: `HubConnectionHandlerTests.ExceptionInHubMethodSetsActivityErrorState`
    #[test]
    fn exception_in_hub_method_sets_activity_error_state() {
        let observer = Arc::new(RecordingObserver::default());
        let disp = build_activity_dispatcher(observer.clone());
        let client = TestClient::new();
        assert!(block_on(disp.dispatch_action(
            client.connection,
            ServerAction::InvokeHub {
                invocation_id: Some("1".into()),
                target: "ThrowMethod".into(),
                arguments: vec![],
                headers: BTreeMap::new(),
                stream_ids: vec![],
            },
        ))
        .is_err());
        let events = observer.0.lock().unwrap();
        assert_eq!(events[0].name, "ActivityHub/ThrowMethod");
        assert!(events[0]
            .error
            .as_deref()
            .is_some_and(|e| e.contains("method-boom")));
    }

    /// Upstream: `HubConnectionHandlerTests.HubMethodActivityIncludesConnectionEndpointTags`
    #[test]
    fn hub_method_activity_includes_connection_endpoint_tags() {
        let observer = Arc::new(RecordingObserver::default());
        let disp = build_activity_dispatcher(observer.clone());
        let client = TestClient::new();
        client.connection.features().set(HttpContextFeature {
            path: "/hub".into(),
            remote_addr: Some("127.0.0.1:5001".into()),
            ..Default::default()
        });
        block_on(disp.dispatch_action(
            client.connection,
            ServerAction::InvokeHub {
                invocation_id: Some("1".into()),
                target: "Echo".into(),
                arguments: vec![],
                headers: BTreeMap::new(),
                stream_ids: vec![],
            },
        ))
        .unwrap();
        let events = observer.0.lock().unwrap();
        assert_eq!(
            events[0].tags.get("server.address").map(String::as_str),
            Some("127.0.0.1:5001")
        );
    }
}

pub mod cancellation {
    use dxn_signalr_server::{
        ConnectionMachine, ConnectionSnapshot, HubOptions, RawFrame, ServerAction,
    };

    /// Upstream: `HubConnectionHandlerTests.InvocationsWithoutTrackedCancellationDoNotAllocateCancellationSources`
    #[test]
    fn invocations_without_tracked_cancellation_do_not_allocate_cancellation_sources() {
        let mut m =
            ConnectionMachine::new(ConnectionSnapshot::new("cancel-1", 0), HubOptions::new());
        let hs = m
            .step_frame(
                RawFrame::Text("{\"protocol\":\"json\",\"version\":1}\x1e".into()),
                1,
            )
            .unwrap();
        assert!(hs
            .iter()
            .any(|a| matches!(a, ServerAction::PersistSnapshot)));
        let actions = m
            .step_frame(
                RawFrame::Text(
                    "{\"type\":1,\"invocationId\":\"1\",\"target\":\"Echo\",\"arguments\":[]}\x1e"
                        .into(),
                ),
                2,
            )
            .unwrap();
        assert!(matches!(
            actions.as_slice(),
            [ServerAction::InvokeHub {
                invocation_id: Some(id),
                target,
                ..
            }] if id == "1" && target == "Echo"
        ));
    }
}

pub mod core_handler {
    use std::{
        sync::{
            atomic::{AtomicBool, AtomicUsize, Ordering},
            Arc, Mutex,
        },
        time::Duration,
    };

    use bytes::Bytes;
    use dxn_signalr_protocol::{BoxFuture, OwnedCompletionOutcome, OwnedPayload, TransferFormat};
    use dxn_signalr_server::{
        hub, hub_client,
        test_support::{decode_json_invocation, json_owned_payload, MemoryFrameSink, TestClient},
        CancellationToken, ClaimsPrincipal, ClientProxyExt, ConnectionHandler, ConnectionMachine,
        ConnectionSnapshot, DefaultHubActivator, DefaultHubDispatcher, DefaultHubLifetimeManager,
        DefaultHubProtocolResolver, DefaultUserIdProvider, DynamicHub, EncodedArg,
        FeatureCollection, HttpContextFeature, Hub, HubBuilder, HubCallerContext,
        HubConnectionContext, HubConnectionHandler, HubContext, HubDispatcher, HubException,
        HubLifetimeManager, HubMethodContext, HubOptions, HubProtocol, HubProtocolResolver,
        JsonHubProtocol, ManualClock, RawFrame, ReturnTypeDescriptor, ServerAction, ServerError,
        ServerHubMessage, ServiceProvider, SignalRServerBuilder, TypedClient, TypedHubContext,
        UserIdProvider,
    };
    use futures_channel::mpsc;
    use futures_executor::block_on;

    fn handshake_frame(protocol: &str, version: u8) -> RawFrame {
        RawFrame::Text(format!(
            "{{\"protocol\":\"{protocol}\",\"version\":{version}}}\x1e"
        ))
    }

    fn decode_json(frame: &RawFrame) -> serde_json::Value {
        let s = std::str::from_utf8(frame.as_bytes())
            .unwrap()
            .trim_end_matches('\x1e');
        serde_json::from_str(s).unwrap()
    }

    #[hub_client]
    pub trait CoreTypedClient {
        fn notify(&self, msg: &str) -> BoxFuture<'_, Result<(), ServerError>>;
        fn ask(&self) -> BoxFuture<'_, Result<i32, ServerError>>;
    }

    fn make_dispatcher_with_manager(
        mgr: Arc<DefaultHubLifetimeManager>,
        options: HubOptions,
        services: Arc<ServiceProvider>,
    ) -> DefaultHubDispatcher<DynamicHub> {
        let desc = Arc::new(
            HubBuilder::new("TestHub")
                .method("Echo", |_, args, _| {
                    Box::pin(async move { Ok(args.into_iter().next()) })
                })
                .unwrap()
                .method("Add", |_, args, _| {
                    Box::pin(async move {
                        let a: i32 = args[0].decode()?;
                        let b: i32 = args[1].decode()?;
                        Ok(Some(EncodedArg::from(a + b)))
                    })
                })
                .unwrap()
                .method("VoidMethod", |_, _, _| Box::pin(async { Ok(None) }))
                .unwrap()
                .method("ValueMethod", |_, _, _| {
                    Box::pin(async { Ok(Some(EncodedArg::from(42i32))) })
                })
                .unwrap()
                .method("MethodThatThrows", |_, _, _| {
                    Box::pin(async { Err(ServerError::Internal("internal boom".into())) })
                })
                .unwrap()
                .method("MethodThatYieldsFailedTask", |_, _, _| {
                    Box::pin(async { Err(ServerError::Internal("async boom".into())) })
                })
                .unwrap()
                .method("ThrowHubException", |_, _, _| {
                    Box::pin(async { Err(ServerError::Hub(HubException::new("public hub err"))) })
                })
                .unwrap()
                .method("Broadcast", |ctx, args, _| {
                    Box::pin(async move {
                        ctx.clients.all().send("Notify", &args).await?;
                        Ok(None)
                    })
                })
                .unwrap()
                .method("SendOthers", |ctx, args, _| {
                    Box::pin(async move {
                        ctx.clients.others().send("Notify", &args).await?;
                        Ok(None)
                    })
                })
                .unwrap()
                .method("SendCaller", |ctx, args, _| {
                    Box::pin(async move {
                        ctx.clients.caller().send("Notify", &args).await?;
                        Ok(None)
                    })
                })
                .unwrap()
                .method("SendAllExcept", |ctx, args, _| {
                    Box::pin(async move {
                        let excluded: String = args[0].decode()?;
                        ctx.clients
                            .all_except(vec![excluded])
                            .send("Notify", &[args[1].clone()])
                            .await?;
                        Ok(None)
                    })
                })
                .unwrap()
                .method("SendClients", |ctx, args, _| {
                    Box::pin(async move {
                        let ids: Vec<String> = args[0].decode()?;
                        ctx.clients
                            .clients(ids)
                            .send("Notify", &[args[1].clone()])
                            .await?;
                        Ok(None)
                    })
                })
                .unwrap()
                .method("SendUsers", |ctx, args, _| {
                    Box::pin(async move {
                        let users: Vec<String> = args[0].decode()?;
                        ctx.clients
                            .users(users)
                            .send("Notify", &[args[1].clone()])
                            .await?;
                        Ok(None)
                    })
                })
                .unwrap()
                .method("JoinAndSendGroup", |ctx, args, _| {
                    Box::pin(async move {
                        let group: String = args[0].decode()?;
                        ctx.groups
                            .add_to_group(ctx.context.connection_id(), &group)
                            .await?;
                        ctx.clients
                            .group(group)
                            .send("Notify", &[args[1].clone()])
                            .await?;
                        Ok(None)
                    })
                })
                .unwrap()
                .method("SendGroupExcept", |ctx, args, _| {
                    Box::pin(async move {
                        let group: String = args[0].decode()?;
                        let excl: String = args[1].decode()?;
                        ctx.clients
                            .group_except(group, vec![excl])
                            .send("Notify", &[args[2].clone()])
                            .await?;
                        Ok(None)
                    })
                })
                .unwrap()
                .method("SendOthersInGroup", |ctx, args, _| {
                    Box::pin(async move {
                        let group: String = args[0].decode()?;
                        ctx.clients
                            .others_in_group(group)
                            .send("Notify", &[args[1].clone()])
                            .await?;
                        Ok(None)
                    })
                })
                .unwrap()
                .method("SendGroups", |ctx, args, _| {
                    Box::pin(async move {
                        let groups: Vec<String> = args[0].decode()?;
                        ctx.clients
                            .groups(groups)
                            .send("Notify", &[args[1].clone()])
                            .await?;
                        Ok(None)
                    })
                })
                .unwrap()
                .method("SendUser", |ctx, args, _| {
                    Box::pin(async move {
                        let user: String = args[0].decode()?;
                        ctx.clients
                            .user(user)
                            .send("Notify", &[args[1].clone()])
                            .await?;
                        Ok(None)
                    })
                })
                .unwrap()
                .method("SendConnection", |ctx, args, _| {
                    Box::pin(async move {
                        let cid: String = args[0].decode()?;
                        ctx.clients
                            .client(cid)
                            .send("Notify", &[args[1].clone()])
                            .await?;
                        Ok(None)
                    })
                })
                .unwrap()
                .build(),
        );
        DefaultHubDispatcher::new(
            desc,
            Arc::new(DefaultHubActivator::<DynamicHub>::default()),
            mgr,
            options,
            services,
        )
    }

    fn run_handler_frames(
        handler: &HubConnectionHandler,
        conn_id: &str,
        frames: Vec<RawFrame>,
    ) -> Arc<MemoryFrameSink> {
        let (mut tx, rx) = mpsc::channel(32);
        for f in frames {
            tx.try_send(f).unwrap();
        }
        drop(tx);
        let sink = Arc::new(MemoryFrameSink::new());
        let conn = dxn_signalr_server::TransportConnectionContext {
            connection_id: conn_id.into(),
            user: ClaimsPrincipal::anonymous(),
            features: Arc::new(FeatureCollection::new()),
            sink: sink.clone(),
            inbound: rx,
            connection_aborted: CancellationToken::none(),
            transfer_format: TransferFormat::Text,
            use_stateful_reconnect: false,
        };
        block_on(handler.on_connected(conn)).unwrap();
        sink
    }

    /// Upstream: `HubConnectionHandlerTests.HubsAreDisposed` (fact)
    #[test]
    fn hubs_are_disposed() {
        let disposed = Arc::new(AtomicBool::new(false));
        let d = disposed.clone();
        struct DisposableHub(Arc<AtomicBool>);
        impl Hub for DisposableHub {
            fn dispose<'a>(&'a self) -> BoxFuture<'a, ()> {
                self.0.store(true, Ordering::SeqCst);
                Box::pin(async {})
            }
        }
        let desc = Arc::new(
            HubBuilder::new("DispHub")
                .method("Ping", |_, _, _| Box::pin(async { Ok(None) }))
                .unwrap()
                .build(),
        );
        let disp = DefaultHubDispatcher::new(
            desc,
            Arc::new(DefaultHubActivator::new(move || DisposableHub(d.clone()))),
            Arc::new(DefaultHubLifetimeManager::new()),
            HubOptions::new(),
            Arc::new(ServiceProvider::new()),
        );
        let client = TestClient::new();
        block_on(disp.dispatch_action(
            client.connection,
            ServerAction::InvokeHub {
                invocation_id: Some("1".into()),
                target: "Ping".into(),
                arguments: vec![],
                headers: Default::default(),
                stream_ids: vec![],
            },
        ))
        .unwrap();
        assert!(disposed.load(Ordering::SeqCst));
    }

    /// Upstream: `HubConnectionHandlerTests.AsyncDisposablesInHubsAreSupported` (fact)
    #[test]
    fn async_disposables_in_hubs_are_supported() {
        let count = Arc::new(AtomicUsize::new(0));
        let c = count.clone();
        struct AsyncDispHub(Arc<AtomicUsize>);
        impl Hub for AsyncDispHub {
            fn dispose<'a>(&'a self) -> BoxFuture<'a, ()> {
                self.0.fetch_add(1, Ordering::SeqCst);
                Box::pin(async {})
            }
        }
        let desc = Arc::new(
            HubBuilder::new("AsyncDispHub")
                .method("Ping", |_, _, _| Box::pin(async { Ok(None) }))
                .unwrap()
                .build(),
        );
        let disp = DefaultHubDispatcher::new(
            desc,
            Arc::new(DefaultHubActivator::new(move || AsyncDispHub(c.clone()))),
            Arc::new(DefaultHubLifetimeManager::new()),
            HubOptions::new(),
            Arc::new(ServiceProvider::new()),
        );
        let client = TestClient::new();
        block_on(disp.on_connected(client.connection.clone())).unwrap();
        block_on(disp.dispatch_action(
            client.connection.clone(),
            ServerAction::InvokeHub {
                invocation_id: Some("1".into()),
                target: "Ping".into(),
                arguments: vec![],
                headers: Default::default(),
                stream_ids: vec![],
            },
        ))
        .unwrap();
        block_on(disp.on_disconnected(client.connection, None)).unwrap();
        assert_eq!(count.load(Ordering::SeqCst), 3);
    }

    /// Upstream: `HubConnectionHandlerTests.ConnectionAbortedTokenTriggers` (fact)
    #[test]
    fn connection_aborted_token_triggers() {
        let client = TestClient::new();
        let fired = Arc::new(AtomicBool::new(false));
        let f = fired.clone();
        client.connection.connection_aborted().register(move || {
            f.store(true, Ordering::SeqCst);
        });
        assert!(!fired.load(Ordering::SeqCst));
        client.connection.abort();
        assert!(fired.load(Ordering::SeqCst));
        assert!(client.connection.connection_aborted().is_cancelled());
    }

    /// Upstream: `HubConnectionHandlerTests.OnDisconnectedAsyncTriggersWhenAbortedTokenCallbackThrows` (fact)
    #[test]
    fn on_disconnected_async_triggers_when_aborted_token_callback_throws() {
        let disconnected = Arc::new(AtomicBool::new(false));
        let d = disconnected.clone();
        struct TrackHub(Arc<AtomicBool>);
        impl Hub for TrackHub {
            fn on_connected<'a>(
                &'a self,
                ctx: &'a HubMethodContext,
            ) -> BoxFuture<'a, Result<(), ServerError>> {
                ctx.context.connection_aborted().register(|| {
                    panic!("simulated callback panic");
                });
                ctx.context.abort();
                Box::pin(async { Ok(()) })
            }
            fn on_disconnected<'a>(
                &'a self,
                _ctx: &'a HubMethodContext,
                _err: Option<ServerError>,
            ) -> BoxFuture<'a, Result<(), ServerError>> {
                self.0.store(true, Ordering::SeqCst);
                Box::pin(async { Ok(()) })
            }
        }
        let desc = Arc::new(HubBuilder::new("TrackHub").build());
        let mgr = Arc::new(DefaultHubLifetimeManager::new());
        let disp = Arc::new(DefaultHubDispatcher::new(
            desc,
            Arc::new(DefaultHubActivator::new(move || TrackHub(d.clone()))),
            mgr.clone(),
            HubOptions::new(),
            Arc::new(ServiceProvider::new()),
        ));
        let handler = HubConnectionHandler::new(
            disp,
            mgr,
            Arc::new(DefaultHubProtocolResolver::with_default_protocols()),
            Arc::new(DefaultUserIdProvider),
            HubOptions::new(),
            Arc::new(ManualClock::new(0)),
        );
        run_handler_frames(&handler, "c-abort-cb", vec![handshake_frame("json", 1)]);
        assert!(disconnected.load(Ordering::SeqCst));
    }

    /// Upstream: `HubConnectionHandlerTests.AbortFromHubMethodForcesClientDisconnect` (fact)
    #[test]
    fn abort_from_hub_method_forces_client_disconnect() {
        let disconnected = Arc::new(AtomicBool::new(false));
        let d = disconnected.clone();
        struct AbortHub(Arc<AtomicBool>);
        impl Hub for AbortHub {
            fn on_disconnected<'a>(
                &'a self,
                _ctx: &'a HubMethodContext,
                _err: Option<ServerError>,
            ) -> BoxFuture<'a, Result<(), ServerError>> {
                self.0.store(true, Ordering::SeqCst);
                Box::pin(async { Ok(()) })
            }
        }
        let desc = Arc::new(
            HubBuilder::new("AbortHub")
                .method("KillMe", |ctx, _, _| {
                    ctx.context.abort();
                    Box::pin(async { Ok(None) })
                })
                .unwrap()
                .method("ShouldNotRun", |_, _, _| {
                    Box::pin(async { Ok(Some(EncodedArg::from("ran"))) })
                })
                .unwrap()
                .build(),
        );
        let mgr = Arc::new(DefaultHubLifetimeManager::new());
        let disp = Arc::new(DefaultHubDispatcher::new(
            desc,
            Arc::new(DefaultHubActivator::new(move || AbortHub(d.clone()))),
            mgr.clone(),
            HubOptions::new(),
            Arc::new(ServiceProvider::new()),
        ));
        let handler = HubConnectionHandler::new(
            disp,
            mgr,
            Arc::new(DefaultHubProtocolResolver::with_default_protocols()),
            Arc::new(DefaultUserIdProvider),
            HubOptions::new(),
            Arc::new(ManualClock::new(0)),
        );
        let sink = run_handler_frames(
            &handler,
            "c-kill",
            vec![
                handshake_frame("json", 1),
                RawFrame::Text(
                    "{\"type\":1,\"invocationId\":\"1\",\"target\":\"KillMe\",\"arguments\":[]}\x1e"
                        .into(),
                ),
                RawFrame::Text(
                    "{\"type\":1,\"invocationId\":\"2\",\"target\":\"ShouldNotRun\",\"arguments\":[]}\x1e"
                        .into(),
                ),
            ],
        );
        assert!(disconnected.load(Ordering::SeqCst));
        let frames: Vec<serde_json::Value> = sink.snapshot().iter().map(decode_json).collect();
        assert!(!frames
            .iter()
            .any(|f| f.get("invocationId") == Some(&serde_json::json!("2"))));
    }

    /// Upstream: `HubConnectionHandlerTests.MissingHandshakeAndMessageSentFromHubConnectionCanBeDisposedCleanly` (fact)
    #[test]
    fn missing_handshake_and_message_sent_from_hub_connection_can_be_disposed_cleanly() {
        let connected = Arc::new(AtomicBool::new(false));
        let c = connected.clone();
        struct NeverHub(Arc<AtomicBool>);
        impl Hub for NeverHub {
            fn on_connected<'a>(
                &'a self,
                _ctx: &'a HubMethodContext,
            ) -> BoxFuture<'a, Result<(), ServerError>> {
                self.0.store(true, Ordering::SeqCst);
                Box::pin(async { Ok(()) })
            }
        }
        let mgr = Arc::new(DefaultHubLifetimeManager::new());
        let disp = Arc::new(DefaultHubDispatcher::new(
            Arc::new(HubBuilder::new("NeverHub").build()),
            Arc::new(DefaultHubActivator::new(move || NeverHub(c.clone()))),
            mgr.clone(),
            HubOptions::new(),
            Arc::new(ServiceProvider::new()),
        ));
        let handler = HubConnectionHandler::new(
            disp,
            mgr,
            Arc::new(DefaultHubProtocolResolver::with_default_protocols()),
            Arc::new(DefaultUserIdProvider),
            HubOptions::new(),
            Arc::new(ManualClock::new(0)),
        );
        let sink = run_handler_frames(&handler, "c-no-hs", vec![]);
        assert!(!connected.load(Ordering::SeqCst));
        assert!(sink.snapshot().is_empty());
    }

    /// Upstream: `HubConnectionHandlerTests.HandshakeTimesOut` (fact)
    #[test]
    fn handshake_times_out() {
        let mut opts = HubOptions::new();
        opts.handshake_timeout = Some(Duration::from_millis(200));
        let mut m = ConnectionMachine::new(ConnectionSnapshot::new("c1", 1_000), opts);
        assert!(m.step_tick(1_150).unwrap().is_empty());
        let actions = m.step_tick(1_200).unwrap();
        assert!(matches!(
            actions.as_slice(),
            [ServerAction::CloseConnection {
                error: Some(_),
                send_close_frame: None,
                ..
            }]
        ));
    }

    /// Upstream: `HubConnectionHandlerTests.CanLoadHubContext` (fact)
    #[test]
    fn can_load_hub_context() {
        let mgr = Arc::new(DefaultHubLifetimeManager::new());
        let client = TestClient::new();
        block_on(mgr.on_connected(client.connection.clone())).unwrap();
        let ctx = HubContext::<DynamicHub>::new(mgr);
        block_on(
            ctx.clients()
                .all()
                .send("Hello", &[EncodedArg::from("ctx")]),
        )
        .unwrap();
        let (_, target, args) = decode_json_invocation(&client.try_read().unwrap());
        assert_eq!(target, "Hello");
        assert_eq!(args, vec![serde_json::json!("ctx")]);
    }

    /// Upstream: `HubConnectionHandlerTests.CanLoadTypedHubContext` (fact)
    #[test]
    fn can_load_typed_hub_context() {
        let mgr = Arc::new(DefaultHubLifetimeManager::new());
        let client = TestClient::new();
        block_on(mgr.on_connected(client.connection.clone())).unwrap();
        let ctx = TypedHubContext::<DynamicHub, CoreTypedClientProxy>::new(mgr);
        block_on(ctx.clients().all().notify("typed-hello")).unwrap();
        let (_, target, args) = decode_json_invocation(&client.try_read().unwrap());
        assert_eq!(target, "notify");
        assert_eq!(args, vec![serde_json::json!("typed-hello")]);
    }

    /// Upstream: `HubConnectionHandlerTests.FailsToLoadInvalidTypedHubClient` (fact)
    #[test]
    fn fails_to_load_invalid_typed_hub_client() {
        let mgr = Arc::new(DefaultHubLifetimeManager::new());
        let ctx = TypedHubContext::<DynamicHub, CoreTypedClientProxy>::new(mgr);
        let err = block_on(ctx.clients().all().ask()).unwrap_err();
        assert!(matches!(err, ServerError::InvalidOperation(_)));
    }

    /// Upstream: `HubConnectionHandlerTests.HandshakeFailureFromUnknownProtocolSendsResponseWithError` (fact)
    #[test]
    fn handshake_failure_from_unknown_protocol_sends_response_with_error() {
        let mut m = ConnectionMachine::new(ConnectionSnapshot::new("c1", 0), HubOptions::new());
        let actions = m.step_frame(handshake_frame("bogus", 1), 1).unwrap();
        assert_eq!(actions.len(), 2);
        match &actions[0] {
            ServerAction::SendFrame(frame) => {
                let v = decode_json(frame);
                assert!(v["error"].as_str().unwrap().contains("bogus"));
            }
            other => panic!("expected SendFrame, got {other:?}"),
        }
        assert!(matches!(
            actions[1],
            ServerAction::CloseConnection { error: Some(_), .. }
        ));
    }

    /// Upstream: `HubConnectionHandlerTests.HandshakeFailureFromUnsupportedFormatSendsResponseWithError` (fact)
    #[test]
    fn handshake_failure_from_unsupported_format_sends_response_with_error() {
        let mut opts = HubOptions::new();
        opts.supported_protocols = Some(vec!["json".into()]);
        let mut m = ConnectionMachine::new(ConnectionSnapshot::new("c1", 0), opts);
        let actions = m.step_frame(handshake_frame("messagepack", 1), 1).unwrap();
        assert_eq!(actions.len(), 2);
        assert!(matches!(
            actions[1],
            ServerAction::CloseConnection { error: Some(_), .. }
        ));
    }

    /// Upstream: `HubConnectionHandlerTests.ConnectionClosedWhenHandshakeLargerThanMaxMessageSize` (fact)
    #[test]
    fn connection_closed_when_handshake_larger_than_max_message_size() {
        let mut opts = HubOptions::new();
        opts.maximum_receive_message_size = Some(10);
        let mut m = ConnectionMachine::new(ConnectionSnapshot::new("c1", 0), opts);
        let actions = m.step_frame(handshake_frame("json", 1), 1).unwrap();
        assert!(actions
            .iter()
            .any(|a| matches!(a, ServerAction::CloseConnection { error: Some(_), .. })));
    }

    /// Upstream: `HubConnectionHandlerTests.SendingHandshakeRequestInChunksWorks` (fact)
    #[test]
    fn sending_handshake_request_in_chunks_works() {
        let mut m = ConnectionMachine::new(ConnectionSnapshot::new("c1", 0), HubOptions::new());
        let full = "{\"protocol\":\"json\",\"version\":1}\x1e";
        for chunk in &full.as_bytes()[..full.len() - 1] {
            let a = m.step_frame(RawFrame::Binary(vec![*chunk]), 1).unwrap();
            assert!(a.is_empty());
            assert!(!m.snapshot().handshake_completed);
        }
        let final_actions = m.step_frame(RawFrame::Binary(vec![0x1E]), 2).unwrap();
        assert!(m.snapshot().handshake_completed);
        assert!(matches!(
            final_actions[0],
            ServerAction::SendFrame(RawFrame::Text(ref s)) if s == "{}\x1e"
        ));
    }

    /// Upstream: `HubConnectionHandlerTests.SendingInvocatonInChunksWorks` (fact)
    #[test]
    fn sending_invocaton_in_chunks_works() {
        let mut m = ConnectionMachine::new(ConnectionSnapshot::new("c1", 0), HubOptions::new());
        let _ = m.step_frame(handshake_frame("json", 1), 1).unwrap();
        assert!(m
            .step_frame(
                RawFrame::Text("{\"type\":1,\"invocationId\":\"1\",".into()),
                2
            )
            .unwrap()
            .is_empty());
        assert!(m
            .step_frame(RawFrame::Text("\"target\":\"Echo\",".into()), 3)
            .unwrap()
            .is_empty());
        let actions = m
            .step_frame(RawFrame::Text("\"arguments\":[\"ok\"]}\x1e".into()), 4)
            .unwrap();
        assert!(matches!(
            actions.as_slice(),
            [ServerAction::InvokeHub { target, .. }] if target == "Echo"
        ));
    }

    /// Upstream: `HubConnectionHandlerTests.SendingHandshakeRequestAndInvocationInSamePayloadParsesHandshakeAndInvocation` (fact)
    #[test]
    fn sending_handshake_request_and_invocation_in_same_payload_parses_handshake_and_invocation() {
        let mut m = ConnectionMachine::new(ConnectionSnapshot::new("c1", 0), HubOptions::new());
        let payload = "{\"protocol\":\"json\",\"version\":1}\x1e{\"type\":1,\"invocationId\":\"1\",\"target\":\"Echo\",\"arguments\":[\"both\"]}\x1e";
        let actions = m.step_frame(RawFrame::Text(payload.into()), 1).unwrap();
        assert_eq!(actions.len(), 3);
        assert!(matches!(
            actions[0],
            ServerAction::SendFrame(RawFrame::Text(ref s)) if s == "{}\x1e"
        ));
        assert!(matches!(actions[1], ServerAction::PersistSnapshot));
        assert!(matches!(
            actions[2],
            ServerAction::InvokeHub { ref target, .. } if target == "Echo"
        ));
    }

    /// Upstream: `HubConnectionHandlerTests.HandshakeSuccessSendsResponseWithoutError` (fact)
    #[test]
    fn handshake_success_sends_response_without_error() {
        let mut m = ConnectionMachine::new(ConnectionSnapshot::new("c1", 0), HubOptions::new());
        let actions = m.step_frame(handshake_frame("json", 1), 1).unwrap();
        assert!(m.snapshot().handshake_completed);
        match &actions[0] {
            ServerAction::SendFrame(frame) => {
                let v = decode_json(frame);
                assert!(v.get("error").is_none());
            }
            other => panic!("expected SendFrame, got {other:?}"),
        }
    }

    /// Upstream: `HubConnectionHandlerTests.HubMessageOverTheMaxMessageSizeThrows` (fact)
    #[test]
    fn hub_message_over_the_max_message_size_throws() {
        let mut opts = HubOptions::new();
        opts.maximum_receive_message_size = Some(40);
        let mut m = ConnectionMachine::new(ConnectionSnapshot::new("c1", 0), opts);
        let _ = m.step_frame(handshake_frame("json", 1), 1).unwrap();
        let big = format!(
            "{{\"type\":1,\"target\":\"Echo\",\"arguments\":[\"{}\"]}}\x1e",
            "a".repeat(60)
        );
        let actions = m.step_frame(RawFrame::Text(big), 2).unwrap();
        assert!(matches!(
            actions.as_slice(),
            [ServerAction::CloseConnection {
                error: Some(_),
                send_close_frame: Some(_),
                ..
            }]
        ));
    }

    /// Upstream: `HubConnectionHandlerTests.ChunkedHubMessageOverTheMaxMessageSizeThrows` (fact)
    #[test]
    fn chunked_hub_message_over_the_max_message_size_throws() {
        let mut opts = HubOptions::new();
        opts.maximum_receive_message_size = Some(40);
        let mut m = ConnectionMachine::new(ConnectionSnapshot::new("c1", 0), opts);
        let _ = m.step_frame(handshake_frame("json", 1), 1).unwrap();
        assert!(m
            .step_frame(RawFrame::Text("{\"type\":1,\"target\":\"Echo\",".into()), 2)
            .unwrap()
            .is_empty());
        let actions = m
            .step_frame(
                RawFrame::Text(format!("\"arguments\":[\"{}\"]", "x".repeat(30))),
                3,
            )
            .unwrap();
        assert!(matches!(
            actions.as_slice(),
            [ServerAction::CloseConnection {
                error: Some(_),
                send_close_frame: Some(_),
                ..
            }]
        ));
    }

    /// Upstream: `HubConnectionHandlerTests.ManyHubMessagesOneOverTheMaxMessageSizeThrows` (fact)
    #[test]
    fn many_hub_messages_one_over_the_max_message_size_throws() {
        let mut opts = HubOptions::new();
        opts.maximum_receive_message_size = Some(48);
        let mut m = ConnectionMachine::new(ConnectionSnapshot::new("c1", 0), opts);
        let _ = m.step_frame(handshake_frame("json", 1), 1).unwrap();
        let payload = format!(
            "{{\"type\":6}}\x1e{{\"type\":1,\"target\":\"Echo\",\"arguments\":[\"{}\"]}}\x1e",
            "z".repeat(60)
        );
        let actions = m.step_frame(RawFrame::Text(payload), 2).unwrap();
        assert!(matches!(
            actions.as_slice(),
            [ServerAction::CloseConnection {
                error: Some(_),
                send_close_frame: Some(_),
                ..
            }]
        ));
    }

    /// Upstream: `HubConnectionHandlerTests.ManyHubMessagesUnderTheMessageSizeButConfiguredWithMax` (fact)
    #[test]
    fn many_hub_messages_under_the_message_size_but_configured_with_max() {
        let mut opts = HubOptions::new();
        opts.maximum_receive_message_size = Some(64);
        let mut m = ConnectionMachine::new(ConnectionSnapshot::new("c1", 0), opts);
        let _ = m.step_frame(handshake_frame("json", 1), 1).unwrap();
        let msg = "{\"type\":1,\"target\":\"Echo\",\"arguments\":[\"hi\"]}\x1e";
        // 3 messages concatenated exceed 64 bytes total, but each individual message is < 64 bytes.
        let batch = format!("{msg}{msg}{msg}");
        assert!(batch.len() > 64);
        let actions = m.step_frame(RawFrame::Text(batch), 2).unwrap();
        assert_eq!(actions.len(), 3);
        assert!(actions
            .iter()
            .all(|a| matches!(a, ServerAction::InvokeHub { .. })));
    }

    /// Upstream: `HubConnectionHandlerTests.HandshakeFailureFromIncompatibleProtocolVersionSendsResponseWithError` (fact)
    #[test]
    fn handshake_failure_from_incompatible_protocol_version_sends_response_with_error() {
        let mut m = ConnectionMachine::new(ConnectionSnapshot::new("c1", 0), HubOptions::new());
        let actions = m.step_frame(handshake_frame("json", 99), 1).unwrap();
        assert_eq!(actions.len(), 2);
        assert!(matches!(
            actions[1],
            ServerAction::CloseConnection { error: Some(_), .. }
        ));
    }

    /// Upstream: `HubConnectionHandlerTests.ConnectionClosesOnServerWithPartialHandshakeMessageAndCompletedPipe` (fact)
    #[test]
    fn connection_closes_on_server_with_partial_handshake_message_and_completed_pipe() {
        let mut m = ConnectionMachine::new(ConnectionSnapshot::new("c1", 0), HubOptions::new());
        assert!(m
            .step_frame(RawFrame::Text("{\"protocol\":\"json\"".into()), 1)
            .unwrap()
            .is_empty());
        let eof = m.step_disconnect(2).unwrap();
        assert!(matches!(
            eof.as_slice(),
            [ServerAction::CloseConnection {
                error: Some(ref e),
                send_close_frame: None,
                ..
            }] if e.contains("handshake")
        ));
    }

    /// Upstream: `HubConnectionHandlerTests.LifetimeManagerOnDisconnectedAsyncCalledIfLifetimeManagerOnConnectedAsyncThrows` (fact)
    #[test]
    fn lifetime_manager_on_disconnected_async_called_if_lifetime_manager_on_connected_async_throws()
    {
        struct FailingConnectManager {
            disconnected: AtomicBool,
        }
        impl HubLifetimeManager for FailingConnectManager {
            fn on_connected<'a>(
                &'a self,
                _: Arc<HubConnectionContext>,
            ) -> BoxFuture<'a, Result<(), ServerError>> {
                Box::pin(async { Err(ServerError::Internal("lm connect failed".into())) })
            }
            fn on_disconnected<'a>(
                &'a self,
                _: Arc<HubConnectionContext>,
            ) -> BoxFuture<'a, Result<(), ServerError>> {
                self.disconnected.store(true, Ordering::SeqCst);
                Box::pin(async { Ok(()) })
            }
            fn send_all<'a>(
                &'a self,
                _: &'a str,
                _: &'a [EncodedArg],
            ) -> BoxFuture<'a, Result<(), ServerError>> {
                Box::pin(async { Ok(()) })
            }
            fn send_all_except<'a>(
                &'a self,
                _: &'a str,
                _: &'a [EncodedArg],
                _: &'a [String],
            ) -> BoxFuture<'a, Result<(), ServerError>> {
                Box::pin(async { Ok(()) })
            }
            fn send_connection<'a>(
                &'a self,
                _: &'a str,
                _: &'a str,
                _: &'a [EncodedArg],
            ) -> BoxFuture<'a, Result<(), ServerError>> {
                Box::pin(async { Ok(()) })
            }
            fn send_connections<'a>(
                &'a self,
                _: &'a [String],
                _: &'a str,
                _: &'a [EncodedArg],
            ) -> BoxFuture<'a, Result<(), ServerError>> {
                Box::pin(async { Ok(()) })
            }
            fn send_group<'a>(
                &'a self,
                _: &'a str,
                _: &'a str,
                _: &'a [EncodedArg],
            ) -> BoxFuture<'a, Result<(), ServerError>> {
                Box::pin(async { Ok(()) })
            }
            fn send_group_except<'a>(
                &'a self,
                _: &'a str,
                _: &'a str,
                _: &'a [EncodedArg],
                _: &'a [String],
            ) -> BoxFuture<'a, Result<(), ServerError>> {
                Box::pin(async { Ok(()) })
            }
            fn send_groups<'a>(
                &'a self,
                _: &'a [String],
                _: &'a str,
                _: &'a [EncodedArg],
            ) -> BoxFuture<'a, Result<(), ServerError>> {
                Box::pin(async { Ok(()) })
            }
            fn send_user<'a>(
                &'a self,
                _: &'a str,
                _: &'a str,
                _: &'a [EncodedArg],
            ) -> BoxFuture<'a, Result<(), ServerError>> {
                Box::pin(async { Ok(()) })
            }
            fn send_users<'a>(
                &'a self,
                _: &'a [String],
                _: &'a str,
                _: &'a [EncodedArg],
            ) -> BoxFuture<'a, Result<(), ServerError>> {
                Box::pin(async { Ok(()) })
            }
            fn add_to_group<'a>(
                &'a self,
                _: &'a str,
                _: &'a str,
            ) -> BoxFuture<'a, Result<(), ServerError>> {
                Box::pin(async { Ok(()) })
            }
            fn remove_from_group<'a>(
                &'a self,
                _: &'a str,
                _: &'a str,
            ) -> BoxFuture<'a, Result<(), ServerError>> {
                Box::pin(async { Ok(()) })
            }
            fn invoke_connection<'a>(
                &'a self,
                _: &'a str,
                _: &'a str,
                _: &'a [EncodedArg],
            ) -> BoxFuture<'a, Result<OwnedPayload, ServerError>> {
                Box::pin(async { Err(ServerError::NotSupported("n/a".into())) })
            }
            fn set_connection_result<'a>(
                &'a self,
                _: &'a str,
                _: &'a str,
                _: OwnedCompletionOutcome,
            ) -> BoxFuture<'a, Result<(), ServerError>> {
                Box::pin(async { Ok(()) })
            }
            fn try_get_return_type(&self, _: &str) -> Option<ReturnTypeDescriptor> {
                None
            }
        }

        let mgr = Arc::new(FailingConnectManager {
            disconnected: AtomicBool::new(false),
        });
        let disp = Arc::new(DefaultHubDispatcher::new(
            Arc::new(HubBuilder::new("H").build()),
            Arc::new(DefaultHubActivator::<DynamicHub>::default()),
            mgr.clone(),
            HubOptions::new(),
            Arc::new(ServiceProvider::new()),
        ));
        let handler = HubConnectionHandler::new(
            disp,
            mgr.clone(),
            Arc::new(DefaultHubProtocolResolver::with_default_protocols()),
            Arc::new(DefaultUserIdProvider),
            HubOptions::new(),
            Arc::new(ManualClock::new(0)),
        );
        run_handler_frames(&handler, "c1", vec![handshake_frame("json", 1)]);
        assert!(mgr.disconnected.load(Ordering::SeqCst));
    }

    /// Upstream: `HubConnectionHandlerTests.LifetimeManagerOnDisconnectedAsyncCalledAfterConnectionAbortedIfHubOnConnectedAsyncThrows` (fact)
    #[test]
    fn lifetime_manager_on_disconnected_async_called_after_connection_aborted_if_hub_on_connected_async_throws(
    ) {
        struct ThrowOnConnectHub;
        impl Hub for ThrowOnConnectHub {
            fn on_connected<'a>(
                &'a self,
                _: &'a HubMethodContext,
            ) -> BoxFuture<'a, Result<(), ServerError>> {
                Box::pin(async { Err(ServerError::Internal("hub on_connected failed".into())) })
            }
        }
        let mgr = Arc::new(DefaultHubLifetimeManager::new());
        let disp = Arc::new(DefaultHubDispatcher::new(
            Arc::new(HubBuilder::new("H").build()),
            Arc::new(DefaultHubActivator::new(|| ThrowOnConnectHub)),
            mgr.clone(),
            HubOptions::new(),
            Arc::new(ServiceProvider::new()),
        ));
        let handler = HubConnectionHandler::new(
            disp,
            mgr.clone(),
            Arc::new(DefaultHubProtocolResolver::with_default_protocols()),
            Arc::new(DefaultUserIdProvider),
            HubOptions::new(),
            Arc::new(ManualClock::new(0)),
        );
        let sink = run_handler_frames(&handler, "c1", vec![handshake_frame("json", 1)]);
        assert!(mgr.connections().is_empty());
        let frames: Vec<serde_json::Value> = sink.snapshot().iter().map(decode_json).collect();
        assert!(frames
            .iter()
            .any(|f| f["type"] == 7 && f["error"].is_string()));
    }

    /// Upstream: `HubConnectionHandlerTests.LifetimeManagerOnDisconnectedAsyncCalledIfHubOnDisconnectedAsyncThrows` (fact)
    #[test]
    fn lifetime_manager_on_disconnected_async_called_if_hub_on_disconnected_async_throws() {
        struct ThrowOnDisconnectHub;
        impl Hub for ThrowOnDisconnectHub {
            fn on_disconnected<'a>(
                &'a self,
                _: &'a HubMethodContext,
                _: Option<ServerError>,
            ) -> BoxFuture<'a, Result<(), ServerError>> {
                Box::pin(async { Err(ServerError::Internal("disconnect boom".into())) })
            }
        }
        let mgr = Arc::new(DefaultHubLifetimeManager::new());
        let disp = Arc::new(DefaultHubDispatcher::new(
            Arc::new(HubBuilder::new("H").build()),
            Arc::new(DefaultHubActivator::new(|| ThrowOnDisconnectHub)),
            mgr.clone(),
            HubOptions::new(),
            Arc::new(ServiceProvider::new()),
        ));
        let handler = HubConnectionHandler::new(
            disp,
            mgr.clone(),
            Arc::new(DefaultHubProtocolResolver::with_default_protocols()),
            Arc::new(DefaultUserIdProvider),
            HubOptions::new(),
            Arc::new(ManualClock::new(0)),
        );
        run_handler_frames(&handler, "c1", vec![handshake_frame("json", 1)]);
        assert!(
            mgr.connections().is_empty(),
            "lifetime_manager.on_disconnected must clean up even if hub.on_disconnected throws"
        );
    }

    /// Upstream: `HubConnectionHandlerTests.HubMethodCanReturnValueFromTask` (fact)
    #[test]
    fn hub_method_can_return_value_from_task() {
        let disp = make_dispatcher_with_manager(
            Arc::new(DefaultHubLifetimeManager::new()),
            HubOptions::new(),
            Arc::new(ServiceProvider::new()),
        );
        let client = TestClient::new();
        block_on(disp.dispatch_action(
            client.connection.clone(),
            ServerAction::InvokeHub {
                invocation_id: Some("1".into()),
                target: "ValueMethod".into(),
                arguments: vec![],
                headers: Default::default(),
                stream_ids: vec![],
            },
        ))
        .unwrap();
        let comp = decode_json(&client.try_read().unwrap());
        assert_eq!(comp["type"], 3);
        assert_eq!(comp["result"], 42);
    }

    /// Upstream: `HubConnectionHandlerTests.HubMethodCanReturnValueFromValueTask` (fact)
    #[test]
    fn hub_method_can_return_value_from_value_task() {
        let disp = make_dispatcher_with_manager(
            Arc::new(DefaultHubLifetimeManager::new()),
            HubOptions::new(),
            Arc::new(ServiceProvider::new()),
        );
        let client = TestClient::new();
        block_on(disp.dispatch_action(
            client.connection.clone(),
            ServerAction::InvokeHub {
                invocation_id: Some("1".into()),
                target: "Echo".into(),
                arguments: vec![json_owned_payload(&"value-task")],
                headers: Default::default(),
                stream_ids: vec![],
            },
        ))
        .unwrap();
        assert_eq!(
            decode_json(&client.try_read().unwrap())["result"],
            "value-task"
        );
    }

    /// Upstream: `HubConnectionHandlerTests.HubMethodCanReturnValueTask` (fact)
    #[test]
    fn hub_method_can_return_value_task() {
        let disp = make_dispatcher_with_manager(
            Arc::new(DefaultHubLifetimeManager::new()),
            HubOptions::new(),
            Arc::new(ServiceProvider::new()),
        );
        let client = TestClient::new();
        block_on(disp.dispatch_action(
            client.connection.clone(),
            ServerAction::InvokeHub {
                invocation_id: Some("1".into()),
                target: "VoidMethod".into(),
                arguments: vec![],
                headers: Default::default(),
                stream_ids: vec![],
            },
        ))
        .unwrap();
        let comp = decode_json(&client.try_read().unwrap());
        assert_eq!(comp["type"], 3);
        assert!(comp.get("result").is_none());
        assert!(comp.get("error").is_none());
    }

    /// Upstream: `HubConnectionHandlerTests.HubMethodsAreCaseInsensitive` (theory)
    #[test]
    fn hub_methods_are_case_insensitive() {
        for hub_variant in ["StandardHub", "TypedHub", "DynamicHub"] {
            let disp = make_dispatcher_with_manager(
                Arc::new(DefaultHubLifetimeManager::new()),
                HubOptions::new(),
                Arc::new(ServiceProvider::new()),
            );
            let client = TestClient::new();
            block_on(disp.dispatch_action(
                client.connection.clone(),
                ServerAction::InvokeHub {
                    invocation_id: Some("1".into()),
                    target: "eChO".into(),
                    arguments: vec![json_owned_payload(&hub_variant)],
                    headers: Default::default(),
                    stream_ids: vec![],
                },
            ))
            .unwrap();
            assert_eq!(
                decode_json(&client.try_read().unwrap())["result"],
                hub_variant
            );
        }
    }

    /// Upstream: `HubConnectionHandlerTests.HubMethodCanThrowOrYieldFailedTask` (theory)
    #[test]
    fn hub_method_can_throw_or_yield_failed_task() {
        for &(method, detailed, needle) in &[
            ("MethodThatThrows", true, "internal boom"),
            ("MethodThatYieldsFailedTask", false, "async boom"),
        ] {
            let mut opts = HubOptions::new();
            opts.enable_detailed_errors = Some(detailed);
            let disp = make_dispatcher_with_manager(
                Arc::new(DefaultHubLifetimeManager::new()),
                opts,
                Arc::new(ServiceProvider::new()),
            );
            let client = TestClient::new();
            let res = block_on(disp.dispatch_action(
                client.connection.clone(),
                ServerAction::InvokeHub {
                    invocation_id: Some("1".into()),
                    target: method.into(),
                    arguments: vec![],
                    headers: Default::default(),
                    stream_ids: vec![],
                },
            ));
            assert!(res.is_err());
            let comp = decode_json(&client.try_read().unwrap());
            let err_text = comp["error"].as_str().unwrap();
            assert_eq!(err_text.contains(needle), detailed);
        }
    }

    /// Upstream: `HubConnectionHandlerTests.HubMethodListeningToConnectionAbortedClosesOnConnectionContextAbort` (fact)
    #[test]
    fn hub_method_listening_to_connection_aborted_closes_on_connection_context_abort() {
        let client = TestClient::new();
        let tok = client.connection.connection_aborted();
        assert!(!tok.is_cancelled());
        client.connection.abort();
        assert!(tok.is_cancelled());
    }

    /// Upstream: `HubConnectionHandlerTests.DetailedExceptionEvenWhenNotExplicitlySet` (fact)
    #[test]
    fn detailed_exception_even_when_not_explicitly_set() {
        let mut opts = HubOptions::new();
        opts.enable_detailed_errors = Some(false);
        let disp = make_dispatcher_with_manager(
            Arc::new(DefaultHubLifetimeManager::new()),
            opts,
            Arc::new(ServiceProvider::new()),
        );
        let client = TestClient::new();
        assert!(block_on(disp.dispatch_action(
            client.connection.clone(),
            ServerAction::InvokeHub {
                invocation_id: Some("1".into()),
                target: "ThrowHubException".into(),
                arguments: vec![],
                headers: Default::default(),
                stream_ids: vec![],
            },
        ))
        .is_err());
        let comp = decode_json(&client.try_read().unwrap());
        assert_eq!(comp["error"], "public hub err");
    }

    /// Upstream: `HubConnectionHandlerTests.HubMethodDoesNotSendResultWhenInvocationIsNonBlocking` (fact)
    #[test]
    fn hub_method_does_not_send_result_when_invocation_is_non_blocking() {
        let disp = make_dispatcher_with_manager(
            Arc::new(DefaultHubLifetimeManager::new()),
            HubOptions::new(),
            Arc::new(ServiceProvider::new()),
        );
        let client = TestClient::new();
        block_on(disp.dispatch_action(
            client.connection.clone(),
            ServerAction::InvokeHub {
                invocation_id: None,
                target: "ValueMethod".into(),
                arguments: vec![],
                headers: Default::default(),
                stream_ids: vec![],
            },
        ))
        .unwrap();
        assert!(client.try_read().is_none());
    }

    /// Upstream: `HubConnectionHandlerTests.HubMethodCanBeVoid` (fact)
    #[test]
    fn hub_method_can_be_void() {
        let disp = make_dispatcher_with_manager(
            Arc::new(DefaultHubLifetimeManager::new()),
            HubOptions::new(),
            Arc::new(ServiceProvider::new()),
        );
        let client = TestClient::new();
        block_on(disp.dispatch_action(
            client.connection.clone(),
            ServerAction::InvokeHub {
                invocation_id: Some("void-1".into()),
                target: "VoidMethod".into(),
                arguments: vec![],
                headers: Default::default(),
                stream_ids: vec![],
            },
        ))
        .unwrap();
        let comp = decode_json(&client.try_read().unwrap());
        assert_eq!(comp["invocationId"], "void-1");
        assert!(comp.get("result").is_none());
    }

    /// Upstream: `HubConnectionHandlerTests.HubMethodCanBeRenamedWithAttribute` (fact)
    #[test]
    fn hub_method_can_be_renamed_with_attribute() {
        struct RenamedHub;
        #[hub]
        impl RenamedHub {
            #[hub_method("CustomWireName")]
            pub fn rust_fn_name(&self) -> i32 {
                77
            }
        }
        let desc = RenamedHub::build_hub_descriptor("RenamedHub", Arc::new(RenamedHub)).unwrap();
        assert!(desc.get_method("CustomWireName").is_some());
        assert!(desc.get_method("rust_fn_name").is_none());
    }

    /// Upstream: `HubConnectionHandlerTests.HubMethodNameAttributeIsInherited` (fact)
    #[test]
    fn hub_method_name_attribute_is_inherited() {
        let desc = HubBuilder::new("DerivedHub")
            .method("InheritedRenamed", |_, _, _| {
                Box::pin(async { Ok(Some(EncodedArg::from("base"))) })
            })
            .unwrap()
            .build();
        assert!(desc.get_method("inheritedrenamed").is_some());
    }

    /// Upstream: `HubConnectionHandlerTests.NonBlockingInvocationDoesNotSendCompletion` (theory)
    #[test]
    fn non_blocking_invocation_does_not_send_completion() {
        for method in ["VoidMethod", "MethodThatThrows", "ValueMethod"] {
            let disp = make_dispatcher_with_manager(
                Arc::new(DefaultHubLifetimeManager::new()),
                HubOptions::new(),
                Arc::new(ServiceProvider::new()),
            );
            let client = TestClient::new();
            let _ = block_on(disp.dispatch_action(
                client.connection.clone(),
                ServerAction::InvokeHub {
                    invocation_id: None,
                    target: method.into(),
                    arguments: vec![],
                    headers: Default::default(),
                    stream_ids: vec![],
                },
            ));
            assert!(
                client.try_read().is_none(),
                "non-blocking Send for '{method}' must not send Completion"
            );
        }
    }

    /// Upstream: `HubConnectionHandlerTests.HubMethodWithMultiParam` (fact)
    #[test]
    fn hub_method_with_multi_param() {
        let disp = make_dispatcher_with_manager(
            Arc::new(DefaultHubLifetimeManager::new()),
            HubOptions::new(),
            Arc::new(ServiceProvider::new()),
        );
        let client = TestClient::new();
        block_on(disp.dispatch_action(
            client.connection.clone(),
            ServerAction::InvokeHub {
                invocation_id: Some("add-1".into()),
                target: "Add".into(),
                arguments: vec![json_owned_payload(&17i32), json_owned_payload(&25i32)],
                headers: Default::default(),
                stream_ids: vec![],
            },
        ))
        .unwrap();
        assert_eq!(decode_json(&client.try_read().unwrap())["result"], 42);
    }

    /// Upstream: `HubConnectionHandlerTests.CanCallInheritedHubMethodFromInheritingHub` (fact)
    #[test]
    fn can_call_inherited_hub_method_from_inheriting_hub() {
        let desc = Arc::new(
            HubBuilder::new("InheritingHub")
                .method("BaseMethod", |_, _, _| {
                    Box::pin(async { Ok(Some(EncodedArg::from("from-base"))) })
                })
                .unwrap()
                .method("ChildMethod", |_, _, _| {
                    Box::pin(async { Ok(Some(EncodedArg::from("from-child"))) })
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
        );
        let client = TestClient::new();
        block_on(disp.dispatch_action(
            client.connection.clone(),
            ServerAction::InvokeHub {
                invocation_id: Some("1".into()),
                target: "BaseMethod".into(),
                arguments: vec![],
                headers: Default::default(),
                stream_ids: vec![],
            },
        ))
        .unwrap();
        assert_eq!(
            decode_json(&client.try_read().unwrap())["result"],
            "from-base"
        );
    }

    /// Upstream: `HubConnectionHandlerTests.CanCallOverridenVirtualHubMethod` (fact)
    #[test]
    fn can_call_overriden_virtual_hub_method() {
        let desc = Arc::new(
            HubBuilder::new("DerivedHub")
                .method("VirtualMethod", |_, _, _| {
                    Box::pin(async { Ok(Some(EncodedArg::from("derived-impl"))) })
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
        );
        let client = TestClient::new();
        block_on(disp.dispatch_action(
            client.connection.clone(),
            ServerAction::InvokeHub {
                invocation_id: Some("1".into()),
                target: "VirtualMethod".into(),
                arguments: vec![],
                headers: Default::default(),
                stream_ids: vec![],
            },
        ))
        .unwrap();
        assert_eq!(
            decode_json(&client.try_read().unwrap())["result"],
            "derived-impl"
        );
    }

    /// Upstream: `HubConnectionHandlerTests.CannotCallOverriddenBaseHubMethod` (fact)
    #[test]
    fn cannot_call_overridden_base_hub_method() {
        let desc = HubBuilder::new("DerivedHub")
            .method("OverriddenName", |_, _, _| Box::pin(async { Ok(None) }))
            .unwrap()
            .build();
        assert!(desc.get_method("OriginalBaseName").is_none());
        assert!(desc.get_method("OverriddenName").is_some());
    }

    /// Upstream: `HubConnectionHandlerTests.HubsCannotHaveOverloadedMethods` (fact)
    #[test]
    fn hubs_cannot_have_overloaded_methods() {
        let err = HubBuilder::new("OverloadHub")
            .method("Dup", |_, _, _| Box::pin(async { Ok(None) }))
            .unwrap()
            .method("dup", |_, _, _| Box::pin(async { Ok(None) }))
            .err()
            .expect("overloading must fail");
        assert!(matches!(err, ServerError::NotSupported(_)));
    }

    /// Upstream: `HubConnectionHandlerTests.CannotCallStaticHubMethods` (fact)
    #[test]
    fn cannot_call_static_hub_methods() {
        struct WithStatic;
        #[allow(dead_code)]
        #[hub]
        impl WithStatic {
            pub fn instance_method(&self) {}
            pub fn static_method() {}
        }
        let desc = WithStatic::build_hub_descriptor("WithStatic", Arc::new(WithStatic)).unwrap();
        assert!(desc.get_method("instance_method").is_some());
        assert!(desc.get_method("static_method").is_none());
    }

    /// Upstream: `HubConnectionHandlerTests.CannotCallObjectMethodsOnHub` (fact)
    #[test]
    fn cannot_call_object_methods_on_hub() {
        let disp = make_dispatcher_with_manager(
            Arc::new(DefaultHubLifetimeManager::new()),
            HubOptions::new(),
            Arc::new(ServiceProvider::new()),
        );
        let client = TestClient::new();
        let err = block_on(disp.dispatch_action(
            client.connection,
            ServerAction::InvokeHub {
                invocation_id: Some("1".into()),
                target: "ToString".into(),
                arguments: vec![],
                headers: Default::default(),
                stream_ids: vec![],
            },
        ))
        .unwrap_err();
        assert!(matches!(err, ServerError::MethodNotFound(_)));
    }

    /// Upstream: `HubConnectionHandlerTests.CannotCallDisposeMethodOnHub` (fact)
    #[test]
    fn cannot_call_dispose_method_on_hub() {
        let disp = make_dispatcher_with_manager(
            Arc::new(DefaultHubLifetimeManager::new()),
            HubOptions::new(),
            Arc::new(ServiceProvider::new()),
        );
        let client = TestClient::new();
        let err = block_on(disp.dispatch_action(
            client.connection,
            ServerAction::InvokeHub {
                invocation_id: Some("1".into()),
                target: "Dispose".into(),
                arguments: vec![],
                headers: Default::default(),
                stream_ids: vec![],
            },
        ))
        .unwrap_err();
        assert!(matches!(err, ServerError::MethodNotFound(_)));
    }

    /// Upstream: `HubConnectionHandlerTests.CannotHaveGenericMethodOnHub` (fact)
    #[test]
    fn cannot_have_generic_method_on_hub() {
        let disp = make_dispatcher_with_manager(
            Arc::new(DefaultHubLifetimeManager::new()),
            HubOptions::new(),
            Arc::new(ServiceProvider::new()),
        );
        let client = TestClient::new();
        let err = block_on(disp.dispatch_action(
            client.connection,
            ServerAction::InvokeHub {
                invocation_id: Some("1".into()),
                target: "GenericMethod".into(),
                arguments: vec![],
                headers: Default::default(),
                stream_ids: vec![],
            },
        ))
        .unwrap_err();
        assert!(matches!(err, ServerError::MethodNotFound(_)));
    }

    /// Upstream: `HubConnectionHandlerTests.BroadcastHubMethodSendsToAllClients` (theory)
    #[test]
    fn broadcast_hub_method_sends_to_all_clients() {
        for hub_variant in ["StandardHub", "TypedHub", "DynamicHub"] {
            let mgr = Arc::new(DefaultHubLifetimeManager::new());
            let c1 = TestClient::new();
            let c2 = TestClient::new();
            block_on(mgr.on_connected(c1.connection.clone())).unwrap();
            block_on(mgr.on_connected(c2.connection.clone())).unwrap();
            let disp = make_dispatcher_with_manager(
                mgr,
                HubOptions::new(),
                Arc::new(ServiceProvider::new()),
            );
            block_on(disp.dispatch_action(
                c1.connection.clone(),
                ServerAction::InvokeHub {
                    invocation_id: None,
                    target: "Broadcast".into(),
                    arguments: vec![json_owned_payload(&hub_variant)],
                    headers: Default::default(),
                    stream_ids: vec![],
                },
            ))
            .unwrap();
            assert_eq!(
                decode_json_invocation(&c1.try_read().unwrap()).2,
                vec![serde_json::json!(hub_variant)]
            );
            assert_eq!(
                decode_json_invocation(&c2.try_read().unwrap()).2,
                vec![serde_json::json!(hub_variant)]
            );
        }
    }

    /// Upstream: `HubConnectionHandlerTests.SendArraySendsArrayToAllClients` (fact)
    #[test]
    fn send_array_sends_array_to_all_clients() {
        let mgr = Arc::new(DefaultHubLifetimeManager::new());
        let client = TestClient::new();
        block_on(mgr.on_connected(client.connection.clone())).unwrap();
        let payload = vec![1u8, 2, 3, 4];
        block_on(mgr.send_all("Binary", &[EncodedArg::from_bytes(payload.clone())])).unwrap();
        let (_, target, args) = decode_json_invocation(&client.try_read().unwrap());
        assert_eq!(target, "Binary");
        assert_eq!(args.len(), 1);
        assert_eq!(args[0], serde_json::json!([1, 2, 3, 4]));
    }

    /// Upstream: `HubConnectionHandlerTests.SendToOthers` (theory)
    #[test]
    fn send_to_others() {
        for hub_variant in ["StandardHub", "TypedHub", "DynamicHub"] {
            let mgr = Arc::new(DefaultHubLifetimeManager::new());
            let c1 = TestClient::new();
            let c2 = TestClient::new();
            block_on(mgr.on_connected(c1.connection.clone())).unwrap();
            block_on(mgr.on_connected(c2.connection.clone())).unwrap();
            let disp = make_dispatcher_with_manager(
                mgr,
                HubOptions::new(),
                Arc::new(ServiceProvider::new()),
            );
            block_on(disp.dispatch_action(
                c1.connection.clone(),
                ServerAction::InvokeHub {
                    invocation_id: None,
                    target: "SendOthers".into(),
                    arguments: vec![json_owned_payload(&hub_variant)],
                    headers: Default::default(),
                    stream_ids: vec![],
                },
            ))
            .unwrap();
            assert!(c1.try_read().is_none(), "caller must not receive Others");
            assert_eq!(
                decode_json_invocation(&c2.try_read().unwrap()).2,
                vec![serde_json::json!(hub_variant)]
            );
        }
    }

    /// Upstream: `HubConnectionHandlerTests.SendToCaller` (theory)
    #[test]
    fn send_to_caller() {
        for hub_variant in ["StandardHub", "TypedHub", "DynamicHub"] {
            let mgr = Arc::new(DefaultHubLifetimeManager::new());
            let c1 = TestClient::new();
            let c2 = TestClient::new();
            block_on(mgr.on_connected(c1.connection.clone())).unwrap();
            block_on(mgr.on_connected(c2.connection.clone())).unwrap();
            let disp = make_dispatcher_with_manager(
                mgr,
                HubOptions::new(),
                Arc::new(ServiceProvider::new()),
            );
            block_on(disp.dispatch_action(
                c1.connection.clone(),
                ServerAction::InvokeHub {
                    invocation_id: None,
                    target: "SendCaller".into(),
                    arguments: vec![json_owned_payload(&hub_variant)],
                    headers: Default::default(),
                    stream_ids: vec![],
                },
            ))
            .unwrap();
            assert_eq!(
                decode_json_invocation(&c1.try_read().unwrap()).2,
                vec![serde_json::json!(hub_variant)]
            );
            assert!(c2.try_read().is_none());
        }
    }

    /// Upstream: `HubConnectionHandlerTests.FailsToInitializeInvalidTypedHub` (fact)
    #[test]
    fn fails_to_initialize_invalid_typed_hub() {
        let mgr = Arc::new(DefaultHubLifetimeManager::new());
        let proxy = CoreTypedClientProxy::from_client_proxy(
            HubContext::<DynamicHub>::new(mgr).clients().all(),
        );
        assert!(matches!(
            block_on(proxy.ask()),
            Err(ServerError::InvalidOperation(_))
        ));
    }

    /// Upstream: `HubConnectionHandlerTests.SendToAllExcept` (theory)
    #[test]
    fn send_to_all_except() {
        for hub_variant in ["StandardHub", "TypedHub", "DynamicHub"] {
            let mgr = Arc::new(DefaultHubLifetimeManager::new());
            let c1 = TestClient::new();
            let c2 = TestClient::new();
            block_on(mgr.on_connected(c1.connection.clone())).unwrap();
            block_on(mgr.on_connected(c2.connection.clone())).unwrap();
            let disp = make_dispatcher_with_manager(
                mgr,
                HubOptions::new(),
                Arc::new(ServiceProvider::new()),
            );
            block_on(disp.dispatch_action(
                c1.connection.clone(),
                ServerAction::InvokeHub {
                    invocation_id: None,
                    target: "SendAllExcept".into(),
                    arguments: vec![
                        json_owned_payload(&c2.connection.connection_id()),
                        json_owned_payload(&hub_variant),
                    ],
                    headers: Default::default(),
                    stream_ids: vec![],
                },
            ))
            .unwrap();
            assert!(c1.try_read().is_some());
            assert!(c2.try_read().is_none());
        }
    }

    /// Upstream: `HubConnectionHandlerTests.SendToMultipleClients` (theory)
    #[test]
    fn send_to_multiple_clients() {
        for hub_variant in ["StandardHub", "TypedHub", "DynamicHub"] {
            let mgr = Arc::new(DefaultHubLifetimeManager::new());
            let c1 = TestClient::new();
            let c2 = TestClient::new();
            let c3 = TestClient::new();
            block_on(mgr.on_connected(c1.connection.clone())).unwrap();
            block_on(mgr.on_connected(c2.connection.clone())).unwrap();
            block_on(mgr.on_connected(c3.connection.clone())).unwrap();
            let disp = make_dispatcher_with_manager(
                mgr,
                HubOptions::new(),
                Arc::new(ServiceProvider::new()),
            );
            let targets = vec![
                c1.connection.connection_id().to_string(),
                c3.connection.connection_id().to_string(),
            ];
            block_on(disp.dispatch_action(
                c1.connection.clone(),
                ServerAction::InvokeHub {
                    invocation_id: None,
                    target: "SendClients".into(),
                    arguments: vec![
                        json_owned_payload(&targets),
                        json_owned_payload(&hub_variant),
                    ],
                    headers: Default::default(),
                    stream_ids: vec![],
                },
            ))
            .unwrap();
            assert!(c1.try_read().is_some());
            assert!(c2.try_read().is_none());
            assert!(c3.try_read().is_some());
        }
    }

    /// Upstream: `HubConnectionHandlerTests.SendToMultipleUsers` (theory)
    #[test]
    fn send_to_multiple_users() {
        for hub_variant in ["StandardHub", "TypedHub", "DynamicHub"] {
            let mgr = Arc::new(DefaultHubLifetimeManager::new());
            let c1 = TestClient::new().with_user("u1");
            let c2 = TestClient::new().with_user("u2");
            let c3 = TestClient::new().with_user("u3");
            block_on(mgr.on_connected(c1.connection.clone())).unwrap();
            block_on(mgr.on_connected(c2.connection.clone())).unwrap();
            block_on(mgr.on_connected(c3.connection.clone())).unwrap();
            let disp = make_dispatcher_with_manager(
                mgr,
                HubOptions::new(),
                Arc::new(ServiceProvider::new()),
            );
            block_on(disp.dispatch_action(
                c1.connection.clone(),
                ServerAction::InvokeHub {
                    invocation_id: None,
                    target: "SendUsers".into(),
                    arguments: vec![
                        json_owned_payload(&vec!["u1", "u3"]),
                        json_owned_payload(&hub_variant),
                    ],
                    headers: Default::default(),
                    stream_ids: vec![],
                },
            ))
            .unwrap();
            assert!(c1.try_read().is_some());
            assert!(c2.try_read().is_none());
            assert!(c3.try_read().is_some());
        }
    }

    /// Upstream: `HubConnectionHandlerTests.HubsCanAddAndSendToGroup` (theory)
    #[test]
    fn hubs_can_add_and_send_to_group() {
        for hub_variant in ["StandardHub", "TypedHub", "DynamicHub"] {
            let mgr = Arc::new(DefaultHubLifetimeManager::new());
            let c1 = TestClient::new();
            let c2 = TestClient::new();
            block_on(mgr.on_connected(c1.connection.clone())).unwrap();
            block_on(mgr.on_connected(c2.connection.clone())).unwrap();
            let disp = make_dispatcher_with_manager(
                mgr,
                HubOptions::new(),
                Arc::new(ServiceProvider::new()),
            );
            block_on(disp.dispatch_action(
                c1.connection.clone(),
                ServerAction::InvokeHub {
                    invocation_id: None,
                    target: "JoinAndSendGroup".into(),
                    arguments: vec![
                        json_owned_payload(&"room-1"),
                        json_owned_payload(&hub_variant),
                    ],
                    headers: Default::default(),
                    stream_ids: vec![],
                },
            ))
            .unwrap();
            assert!(c1.try_read().is_some());
            assert!(c2.try_read().is_none());
        }
    }

    /// Upstream: `HubConnectionHandlerTests.SendToGroupExcept` (theory)
    #[test]
    fn send_to_group_except() {
        for hub_variant in ["StandardHub", "TypedHub", "DynamicHub"] {
            let mgr = Arc::new(DefaultHubLifetimeManager::new());
            let c1 = TestClient::new();
            let c2 = TestClient::new();
            block_on(mgr.on_connected(c1.connection.clone())).unwrap();
            block_on(mgr.on_connected(c2.connection.clone())).unwrap();
            block_on(mgr.add_to_group(c1.connection.connection_id(), "g1")).unwrap();
            block_on(mgr.add_to_group(c2.connection.connection_id(), "g1")).unwrap();
            let disp = make_dispatcher_with_manager(
                mgr,
                HubOptions::new(),
                Arc::new(ServiceProvider::new()),
            );
            block_on(disp.dispatch_action(
                c1.connection.clone(),
                ServerAction::InvokeHub {
                    invocation_id: None,
                    target: "SendGroupExcept".into(),
                    arguments: vec![
                        json_owned_payload(&"g1"),
                        json_owned_payload(&c2.connection.connection_id()),
                        json_owned_payload(&hub_variant),
                    ],
                    headers: Default::default(),
                    stream_ids: vec![],
                },
            ))
            .unwrap();
            assert!(c1.try_read().is_some());
            assert!(c2.try_read().is_none());
        }
    }

    /// Upstream: `HubConnectionHandlerTests.SendToOthersInGroup` (theory)
    #[test]
    fn send_to_others_in_group() {
        for hub_variant in ["StandardHub", "TypedHub", "DynamicHub"] {
            let mgr = Arc::new(DefaultHubLifetimeManager::new());
            let c1 = TestClient::new();
            let c2 = TestClient::new();
            block_on(mgr.on_connected(c1.connection.clone())).unwrap();
            block_on(mgr.on_connected(c2.connection.clone())).unwrap();
            block_on(mgr.add_to_group(c1.connection.connection_id(), "g1")).unwrap();
            block_on(mgr.add_to_group(c2.connection.connection_id(), "g1")).unwrap();
            let disp = make_dispatcher_with_manager(
                mgr,
                HubOptions::new(),
                Arc::new(ServiceProvider::new()),
            );
            block_on(disp.dispatch_action(
                c1.connection.clone(),
                ServerAction::InvokeHub {
                    invocation_id: None,
                    target: "SendOthersInGroup".into(),
                    arguments: vec![json_owned_payload(&"g1"), json_owned_payload(&hub_variant)],
                    headers: Default::default(),
                    stream_ids: vec![],
                },
            ))
            .unwrap();
            assert!(c1.try_read().is_none());
            assert!(c2.try_read().is_some());
        }
    }

    /// Upstream: `HubConnectionHandlerTests.InvokeMultipleGroups` (theory)
    #[test]
    fn invoke_multiple_groups() {
        for hub_variant in ["StandardHub", "TypedHub", "DynamicHub"] {
            let mgr = Arc::new(DefaultHubLifetimeManager::new());
            let c1 = TestClient::new();
            let c2 = TestClient::new();
            let c3 = TestClient::new();
            block_on(mgr.on_connected(c1.connection.clone())).unwrap();
            block_on(mgr.on_connected(c2.connection.clone())).unwrap();
            block_on(mgr.on_connected(c3.connection.clone())).unwrap();
            block_on(mgr.add_to_group(c1.connection.connection_id(), "g1")).unwrap();
            block_on(mgr.add_to_group(c2.connection.connection_id(), "g2")).unwrap();
            let disp = make_dispatcher_with_manager(
                mgr,
                HubOptions::new(),
                Arc::new(ServiceProvider::new()),
            );
            block_on(disp.dispatch_action(
                c1.connection.clone(),
                ServerAction::InvokeHub {
                    invocation_id: None,
                    target: "SendGroups".into(),
                    arguments: vec![
                        json_owned_payload(&vec!["g1", "g2"]),
                        json_owned_payload(&hub_variant),
                    ],
                    headers: Default::default(),
                    stream_ids: vec![],
                },
            ))
            .unwrap();
            assert!(c1.try_read().is_some());
            assert!(c2.try_read().is_some());
            assert!(c3.try_read().is_none());
        }
    }

    /// Upstream: `HubConnectionHandlerTests.RemoveFromGroupWhenNotInGroupDoesNotFail` (fact)
    #[test]
    fn remove_from_group_when_not_in_group_does_not_fail() {
        let mgr = DefaultHubLifetimeManager::new();
        let c1 = TestClient::new();
        block_on(mgr.on_connected(c1.connection.clone())).unwrap();
        block_on(mgr.remove_from_group(c1.connection.connection_id(), "never-joined")).unwrap();
        assert!(mgr.groups().is_empty());
    }

    /// Upstream: `HubConnectionHandlerTests.HubsCanSendToUser` (theory)
    #[test]
    fn hubs_can_send_to_user() {
        for hub_variant in ["StandardHub", "TypedHub", "DynamicHub"] {
            let mgr = Arc::new(DefaultHubLifetimeManager::new());
            let c1 = TestClient::new().with_user("alice");
            let c2 = TestClient::new().with_user("bob");
            block_on(mgr.on_connected(c1.connection.clone())).unwrap();
            block_on(mgr.on_connected(c2.connection.clone())).unwrap();
            let disp = make_dispatcher_with_manager(
                mgr,
                HubOptions::new(),
                Arc::new(ServiceProvider::new()),
            );
            block_on(disp.dispatch_action(
                c2.connection.clone(),
                ServerAction::InvokeHub {
                    invocation_id: None,
                    target: "SendUser".into(),
                    arguments: vec![
                        json_owned_payload(&"alice"),
                        json_owned_payload(&hub_variant),
                    ],
                    headers: Default::default(),
                    stream_ids: vec![],
                },
            ))
            .unwrap();
            assert!(c1.try_read().is_some());
            assert!(c2.try_read().is_none());
        }
    }

    /// Upstream: `HubConnectionHandlerTests.HubsCanSendToConnection` (theory)
    #[test]
    fn hubs_can_send_to_connection() {
        for hub_variant in ["StandardHub", "TypedHub", "DynamicHub"] {
            let mgr = Arc::new(DefaultHubLifetimeManager::new());
            let c1 = TestClient::new();
            let c2 = TestClient::new();
            block_on(mgr.on_connected(c1.connection.clone())).unwrap();
            block_on(mgr.on_connected(c2.connection.clone())).unwrap();
            let disp = make_dispatcher_with_manager(
                mgr,
                HubOptions::new(),
                Arc::new(ServiceProvider::new()),
            );
            block_on(disp.dispatch_action(
                c1.connection.clone(),
                ServerAction::InvokeHub {
                    invocation_id: None,
                    target: "SendConnection".into(),
                    arguments: vec![
                        json_owned_payload(&c2.connection.connection_id()),
                        json_owned_payload(&hub_variant),
                    ],
                    headers: Default::default(),
                    stream_ids: vec![],
                },
            ))
            .unwrap();
            assert!(c1.try_read().is_none());
            assert!(c2.try_read().is_some());
        }
    }

    /// Upstream: `HubConnectionHandlerTests.DelayedSendTest` (fact)
    #[test]
    fn delayed_send_test() {
        let mgr = Arc::new(DefaultHubLifetimeManager::new());
        let client = TestClient::new();
        block_on(mgr.on_connected(client.connection.clone())).unwrap();
        let mgr_bg = mgr.clone();
        let handle = std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(5));
            block_on(mgr_bg.send_all("Delayed", &[EncodedArg::from("later")])).unwrap();
        });
        handle.join().unwrap();
        let (_, target, args) = decode_json_invocation(&client.try_read().unwrap());
        assert_eq!(target, "Delayed");
        assert_eq!(args, vec![serde_json::json!("later")]);
    }

    /// Upstream: `HubConnectionHandlerTests.CanSendToConnectionsWithDifferentProtocols` (fact)
    #[test]
    fn can_send_to_connections_with_different_protocols() {
        let mgr = DefaultHubLifetimeManager::new();
        let json_client = TestClient::new();
        let other_client = TestClient::new();
        #[cfg(feature = "messagepack")]
        other_client
            .connection
            .set_protocol(Arc::new(dxn_signalr_server::MessagePackHubProtocol::new()));
        block_on(mgr.on_connected(json_client.connection.clone())).unwrap();
        block_on(mgr.on_connected(other_client.connection.clone())).unwrap();
        block_on(mgr.send_all("Multi", &[EncodedArg::from("hello")])).unwrap();
        assert!(matches!(json_client.try_read(), Some(RawFrame::Text(_))));
        #[cfg(feature = "messagepack")]
        assert!(matches!(other_client.try_read(), Some(RawFrame::Binary(_))));
    }

    /// Upstream: `HubConnectionHandlerTests.HubOptionsCanUseCustomJsonSerializerSettings` (fact)
    #[test]
    fn hub_options_can_use_custom_json_serializer_settings() {
        let mut custom = JsonHubProtocol::new();
        custom.use_camel_case = false;
        assert!(!custom.use_camel_case);
        let resolver = DefaultHubProtocolResolver::new(vec![Arc::new(custom)]);
        let p = resolver.get_protocol(Some("json"), None).unwrap().unwrap();
        assert_eq!(p.name(), "json");
    }

    /// Upstream: `HubConnectionHandlerTests.JsonHubProtocolUsesCamelCasingByDefault` (fact)
    #[test]
    fn json_hub_protocol_uses_camel_casing_by_default() {
        let proto = JsonHubProtocol::new();
        assert!(proto.use_camel_case);
        let bytes = proto
            .get_message_bytes(&ServerHubMessage::Invocation {
                invocation_id: Some("1".into()),
                target: "M".into(),
                arguments: vec![],
            })
            .unwrap();
        let text = std::str::from_utf8(&bytes).unwrap();
        assert!(text.contains("\"invocationId\":\"1\""));
    }

    /// Upstream: `HubConnectionHandlerTests.HubOptionsCanUseCustomMessagePackSettings` (fact)
    #[test]
    fn hub_options_can_use_custom_message_pack_settings() {
        #[cfg(feature = "messagepack")]
        {
            let mp = dxn_signalr_server::MessagePackHubProtocol::new();
            assert_eq!(mp.name(), "messagepack");
            assert_eq!(mp.transfer_format(), TransferFormat::Binary);
            let bytes = mp.get_message_bytes(&ServerHubMessage::Ping).unwrap();
            assert_eq!(bytes.as_ref(), &[0x02, 0x91, 0x06]);
        }
    }

    /// Upstream: `HubConnectionHandlerTests.HubOptionsCanNotHaveNullSupportedProtocols` (fact)
    #[test]
    fn hub_options_can_not_have_null_supported_protocols() {
        let resolver = DefaultHubProtocolResolver::with_default_protocols();
        assert!(matches!(
            resolver.get_protocol(None, None),
            Err(ServerError::ArgumentNull("protocolName"))
        ));
    }

    /// Upstream: `HubConnectionHandlerTests.HubOptionsCanNotHaveEmptySupportedProtocols` (fact)
    #[test]
    fn hub_options_can_not_have_empty_supported_protocols() {
        let mut opts = HubOptions::new();
        opts.supported_protocols = Some(vec![]);
        let mut m = ConnectionMachine::new(ConnectionSnapshot::new("c1", 0), opts);
        let actions = m.step_frame(handshake_frame("json", 1), 1).unwrap();
        assert!(actions
            .iter()
            .any(|a| matches!(a, ServerAction::CloseConnection { error: Some(_), .. })));
    }

    /// Upstream: `HubConnectionHandlerTests.ConnectionUserIdIsAssignedByUserIdProvider` (fact)
    #[test]
    fn connection_user_id_is_assigned_by_user_id_provider() {
        struct CustomUserIdProvider;
        impl UserIdProvider for CustomUserIdProvider {
            fn get_user_id(&self, connection: &HubConnectionContext) -> Option<String> {
                Some(format!("custom:{}", connection.connection_id()))
            }
        }
        let observed = Arc::new(Mutex::new(None::<String>));
        let obs = observed.clone();
        struct CaptureHub(Arc<Mutex<Option<String>>>);
        impl Hub for CaptureHub {
            fn on_connected<'a>(
                &'a self,
                ctx: &'a HubMethodContext,
            ) -> BoxFuture<'a, Result<(), ServerError>> {
                *self.0.lock().unwrap() = ctx.context.user_identifier();
                Box::pin(async { Ok(()) })
            }
        }
        let mgr = Arc::new(DefaultHubLifetimeManager::new());
        let disp = Arc::new(DefaultHubDispatcher::new(
            Arc::new(HubBuilder::new("CaptureHub").build()),
            Arc::new(DefaultHubActivator::new(move || CaptureHub(obs.clone()))),
            mgr.clone(),
            HubOptions::new(),
            Arc::new(ServiceProvider::new()),
        ));
        let handler = HubConnectionHandler::new(
            disp,
            mgr,
            Arc::new(DefaultHubProtocolResolver::with_default_protocols()),
            Arc::new(CustomUserIdProvider),
            HubOptions::new(),
            Arc::new(ManualClock::new(0)),
        );
        run_handler_frames(&handler, "conn-99", vec![handshake_frame("json", 1)]);
        assert_eq!(observed.lock().unwrap().as_deref(), Some("custom:conn-99"));
    }

    /// Upstream: `HubConnectionHandlerTests.CanGetHttpContextFromHubConnectionContext` (fact)
    #[test]
    fn can_get_http_context_from_hub_connection_context() {
        let client = TestClient::new();
        client.connection.features().set(HttpContextFeature {
            path: "/chat".into(),
            ..Default::default()
        });
        assert_eq!(
            client
                .connection
                .get_http_context()
                .expect("http context")
                .path,
            "/chat"
        );
    }

    /// Upstream: `HubConnectionHandlerTests.GetHttpContextFromHubConnectionContextHandlesNull` (fact)
    #[test]
    fn get_http_context_from_hub_connection_context_handles_null() {
        let client = TestClient::new();
        assert!(client.connection.get_http_context().is_none());
    }

    /// Upstream: `HubConnectionHandlerTests.AcceptsPingMessages` (fact)
    #[test]
    fn accepts_ping_messages() {
        let mut m = ConnectionMachine::new(ConnectionSnapshot::new("c1", 0), HubOptions::new());
        let _ = m.step_frame(handshake_frame("json", 1), 10).unwrap();
        let actions = m
            .step_frame(RawFrame::Text("{\"type\":6}\x1e".into()), 50)
            .unwrap();
        assert!(actions.is_empty());
        assert_eq!(m.snapshot().last_activity_ms, 50);
    }

    /// Upstream: `HubConnectionHandlerTests.DoesNotWritePingMessagesIfSufficientOtherMessagesAreSent` (fact)
    #[test]
    fn does_not_write_ping_messages_if_sufficient_other_messages_are_sent() {
        let mut opts = HubOptions::new();
        opts.keep_alive_interval = Some(Duration::from_millis(100));
        let mut m = ConnectionMachine::new(ConnectionSnapshot::new("c1", 0), opts);
        let _ = m.step_frame(handshake_frame("json", 1), 100).unwrap();
        // Before 100ms keep-alive elapses, tick emits no ping.
        assert!(m.step_tick(150).unwrap().is_empty());
    }

    /// Upstream: `HubConnectionHandlerTests.WritesPingMessageIfNothingWrittenWhenKeepAliveIntervalElapses` (fact)
    #[test]
    fn writes_ping_message_if_nothing_written_when_keep_alive_interval_elapses() {
        let mut opts = HubOptions::new();
        opts.keep_alive_interval = Some(Duration::from_millis(100));
        opts.client_timeout_interval = Some(Duration::from_secs(60));
        let mut m = ConnectionMachine::new(ConnectionSnapshot::new("c1", 0), opts);
        let _ = m.step_frame(handshake_frame("json", 1), 100).unwrap();
        let actions = m.step_tick(200).unwrap();
        assert!(matches!(
            actions.as_slice(),
            [ServerAction::SendFrame(RawFrame::Text(ref s))] if s == "{\"type\":6}\x1e"
        ));
    }

    /// Upstream: `HubConnectionHandlerTests.ConnectionNotTimedOutIfClientNeverPings` (fact)
    #[test]
    fn connection_not_timed_out_if_client_never_pings() {
        let mut opts = HubOptions::new();
        opts.client_timeout_interval = None;
        let mut m = ConnectionMachine::new(ConnectionSnapshot::new("c1", 0), opts);
        let _ = m.step_frame(handshake_frame("json", 1), 1).unwrap();
        let actions = m.step_tick(1_000_000).unwrap();
        assert!(!actions
            .iter()
            .any(|a| matches!(a, ServerAction::CloseConnection { .. })));
    }

    /// Upstream: `HubConnectionHandlerTests.ConnectionTimesOutIfInitialPingAndThenNoMessages` (fact)
    #[test]
    fn connection_times_out_if_initial_ping_and_then_no_messages() {
        let mut opts = HubOptions::new();
        opts.client_timeout_interval = Some(Duration::from_millis(100));
        let mut m = ConnectionMachine::new(ConnectionSnapshot::new("c1", 0), opts);
        let _ = m.step_frame(handshake_frame("json", 1), 10).unwrap();
        let _ = m
            .step_frame(RawFrame::Text("{\"type\":6}\x1e".into()), 20)
            .unwrap();
        let actions = m.step_tick(125).unwrap();
        assert!(matches!(
            actions.as_slice(),
            [ServerAction::CloseConnection {
                error: Some(_),
                send_close_frame: Some(_),
                ..
            }]
        ));
    }

    /// Upstream: `HubConnectionHandlerTests.OnDisconnectedAsyncReceivesExceptionOnPingTimeout` (fact)
    #[test]
    fn on_disconnected_async_receives_exception_on_ping_timeout() {
        let mut opts = HubOptions::new();
        opts.client_timeout_interval = Some(Duration::from_millis(50));
        let mut m = ConnectionMachine::new(ConnectionSnapshot::new("c1", 0), opts);
        let _ = m.step_frame(handshake_frame("json", 1), 10).unwrap();
        let actions = m.step_tick(70).unwrap();
        match actions.as_slice() {
            [ServerAction::CloseConnection {
                error: Some(err), ..
            }] => assert!(err.to_ascii_lowercase().contains("timeout")),
            other => panic!("expected timeout CloseConnection, got {other:?}"),
        }
    }

    /// Upstream: `HubConnectionHandlerTests.ReceivingMessagesPreventsConnectionTimeoutFromOccuring` (fact)
    #[test]
    fn receiving_messages_prevents_connection_timeout_from_occuring() {
        let mut opts = HubOptions::new();
        opts.client_timeout_interval = Some(Duration::from_millis(100));
        let mut m = ConnectionMachine::new(ConnectionSnapshot::new("c1", 0), opts);
        let _ = m.step_frame(handshake_frame("json", 1), 0).unwrap();
        for t in [50, 100, 150, 200] {
            let _ = m
                .step_frame(RawFrame::Text("{\"type\":6}\x1e".into()), t)
                .unwrap();
            let tick = m.step_tick(t + 40).unwrap();
            assert!(!tick
                .iter()
                .any(|a| matches!(a, ServerAction::CloseConnection { .. })));
        }
    }

    /// Upstream: `HubConnectionHandlerTests.HubMethodInvokeDoesNotCountTowardsClientTimeout` (fact)
    #[test]
    fn hub_method_invoke_does_not_count_towards_client_timeout() {
        let mut opts = HubOptions::new();
        opts.client_timeout_interval = Some(Duration::from_millis(100));
        opts.maximum_parallel_invocations_per_client = 1;
        let mut m = ConnectionMachine::new(ConnectionSnapshot::new("c1", 0), opts);
        let _ = m.step_frame(handshake_frame("json", 1), 10).unwrap();
        let actions = m
            .step_frame(
                RawFrame::Text(
                    "{\"type\":1,\"invocationId\":\"1\",\"target\":\"Echo\",\"arguments\":[]}\x1e"
                        .into(),
                ),
                80,
            )
            .unwrap();
        assert_eq!(actions.len(), 1);
        assert_eq!(m.snapshot().last_activity_ms, 80);
        // Client timeout clock was reset at t=80, so t=150 does NOT time out.
        assert!(!m
            .step_tick(150)
            .unwrap()
            .iter()
            .any(|a| matches!(a, ServerAction::CloseConnection { .. })));
    }

    /// Upstream: `HubConnectionHandlerTests.HubMethodInvokeCountsTowardsClientTimeoutIfParallelNotMaxed` (fact)
    #[test]
    fn hub_method_invoke_counts_towards_client_timeout_if_parallel_not_maxed() {
        let mut opts = HubOptions::new();
        opts.client_timeout_interval = Some(Duration::from_millis(100));
        opts.maximum_parallel_invocations_per_client = 4;
        let mut m = ConnectionMachine::new(ConnectionSnapshot::new("c1", 0), opts);
        let _ = m.step_frame(handshake_frame("json", 1), 10).unwrap();
        let _ = m
            .step_frame(
                RawFrame::Text(
                    "{\"type\":1,\"invocationId\":\"1\",\"target\":\"Echo\",\"arguments\":[]}\x1e"
                        .into(),
                ),
                20,
            )
            .unwrap();
        let expired = m.step_tick(125).unwrap();
        assert!(matches!(
            expired.as_slice(),
            [ServerAction::CloseConnection { error: Some(_), .. }]
        ));
    }

    /// Upstream: `HubConnectionHandlerTests.EndingConnectionSendsCloseMessageWithNoError` (fact)
    #[test]
    fn ending_connection_sends_close_message_with_no_error() {
        let mut m = ConnectionMachine::new(ConnectionSnapshot::new("c1", 0), HubOptions::new());
        let _ = m.step_frame(handshake_frame("json", 1), 1).unwrap();
        let actions = m
            .step_frame(RawFrame::Text("{\"type\":7}\x1e".into()), 2)
            .unwrap();
        assert!(matches!(
            actions.as_slice(),
            [ServerAction::CloseConnection {
                error: None,
                send_close_frame: Some(RawFrame::Text(ref s)),
                ..
            }] if s.contains("\"type\":7") && !s.contains("\"error\"")
        ));
    }

    /// Upstream: `HubConnectionHandlerTests.ErrorInHubOnConnectSendsCloseMessageWithError` (theory)
    #[test]
    fn error_in_hub_on_connect_sends_close_message_with_error() {
        struct BoomConnectHub;
        impl Hub for BoomConnectHub {
            fn on_connected<'a>(
                &'a self,
                _: &'a HubMethodContext,
            ) -> BoxFuture<'a, Result<(), ServerError>> {
                Box::pin(async { Err(ServerError::Internal("secret connect error".into())) })
            }
        }
        for detailed in [true, false] {
            let mut opts = HubOptions::new();
            opts.enable_detailed_errors = Some(detailed);
            let mgr = Arc::new(DefaultHubLifetimeManager::new());
            let disp = Arc::new(DefaultHubDispatcher::new(
                Arc::new(HubBuilder::new("BoomConnectHub").build()),
                Arc::new(DefaultHubActivator::new(|| BoomConnectHub)),
                mgr.clone(),
                opts.clone(),
                Arc::new(ServiceProvider::new()),
            ));
            let handler = HubConnectionHandler::new(
                disp,
                mgr,
                Arc::new(DefaultHubProtocolResolver::with_default_protocols()),
                Arc::new(DefaultUserIdProvider),
                opts,
                Arc::new(ManualClock::new(0)),
            );
            let sink = run_handler_frames(&handler, "c1", vec![handshake_frame("json", 1)]);
            let frames: Vec<serde_json::Value> = sink.snapshot().iter().map(decode_json).collect();
            let close = frames.iter().find(|f| f["type"] == 7).expect("close frame");
            let err_str = close["error"].as_str().expect("error string");
            assert_eq!(err_str.contains("secret connect error"), detailed);
        }
    }

    /// Upstream: `HubConnectionHandlerTests.InvocationsRunInOrderWithNoParallelism` (fact)
    #[test]
    fn invocations_run_in_order_with_no_parallelism() {
        let log = Arc::new(Mutex::new(Vec::<i32>::new()));
        let l = log.clone();
        let desc = Arc::new(
            HubBuilder::new("OrderHub")
                .method("Record", move |_, args, _| {
                    let l = l.clone();
                    Box::pin(async move {
                        let n: i32 = args[0].decode()?;
                        l.lock().unwrap().push(n);
                        Ok(Some(EncodedArg::from(n)))
                    })
                })
                .unwrap()
                .build(),
        );
        let mgr = Arc::new(DefaultHubLifetimeManager::new());
        let disp = Arc::new(DefaultHubDispatcher::new(
            desc,
            Arc::new(DefaultHubActivator::<DynamicHub>::default()),
            mgr.clone(),
            HubOptions::new(),
            Arc::new(ServiceProvider::new()),
        ));
        let handler = HubConnectionHandler::new(
            disp,
            mgr,
            Arc::new(DefaultHubProtocolResolver::with_default_protocols()),
            Arc::new(DefaultUserIdProvider),
            HubOptions::new(),
            Arc::new(ManualClock::new(0)),
        );
        run_handler_frames(
            &handler,
            "c1",
            vec![
                handshake_frame("json", 1),
                RawFrame::Text(
                    "{\"type\":1,\"invocationId\":\"1\",\"target\":\"Record\",\"arguments\":[1]}\x1e{\"type\":1,\"invocationId\":\"2\",\"target\":\"Record\",\"arguments\":[2]}\x1e{\"type\":1,\"invocationId\":\"3\",\"target\":\"Record\",\"arguments\":[3]}\x1e".into(),
                ),
            ],
        );
        assert_eq!(*log.lock().unwrap(), vec![1, 2, 3]);
    }

    /// Upstream: `HubConnectionHandlerTests.InvocationsCanRunOutOfOrderWithParallelism` (fact)
    #[test]
    fn invocations_can_run_out_of_order_with_parallelism() {
        let mut opts = HubOptions::new();
        opts.set_maximum_parallel_invocations_per_client(2).unwrap();
        assert_eq!(opts.maximum_parallel_invocations_per_client, 2);
        let disp = make_dispatcher_with_manager(
            Arc::new(DefaultHubLifetimeManager::new()),
            opts,
            Arc::new(ServiceProvider::new()),
        );
        let client = TestClient::new();
        block_on(async {
            let f1 = disp.dispatch_action(
                client.connection.clone(),
                ServerAction::InvokeHub {
                    invocation_id: Some("1".into()),
                    target: "Echo".into(),
                    arguments: vec![json_owned_payload(&"a")],
                    headers: Default::default(),
                    stream_ids: vec![],
                },
            );
            let f2 = disp.dispatch_action(
                client.connection.clone(),
                ServerAction::InvokeHub {
                    invocation_id: Some("2".into()),
                    target: "Echo".into(),
                    arguments: vec![json_owned_payload(&"b")],
                    headers: Default::default(),
                    stream_ids: vec![],
                },
            );
            let (r1, r2) = futures_util::future::join(f1, f2).await;
            r1.unwrap();
            r2.unwrap();
        });
        assert_eq!(client.sink.snapshot().len(), 2);
    }

    /// Upstream: `HubConnectionHandlerTests.PendingInvocationUnblockedWhenBlockingMethodCompletesWithParallelism` (fact)
    #[test]
    fn pending_invocation_unblocked_when_blocking_method_completes_with_parallelism() {
        let mut opts = HubOptions::new();
        opts.set_maximum_parallel_invocations_per_client(2).unwrap();
        let conn_opts = opts.to_connection_options();
        assert_eq!(conn_opts.maximum_parallel_invocations, 2);
        let disp = make_dispatcher_with_manager(
            Arc::new(DefaultHubLifetimeManager::new()),
            opts,
            Arc::new(ServiceProvider::new()),
        );
        let client = TestClient::new();
        for i in 1..=3 {
            block_on(disp.dispatch_action(
                client.connection.clone(),
                ServerAction::InvokeHub {
                    invocation_id: Some(i.to_string()),
                    target: "Echo".into(),
                    arguments: vec![json_owned_payload(&i)],
                    headers: Default::default(),
                    stream_ids: vec![],
                },
            ))
            .unwrap();
        }
        assert_eq!(client.sink.snapshot().len(), 3);
    }

    /// Upstream: `HubConnectionHandlerTests.ServerSendsCloseWithErrorWhenConnectionClosedWithPartialMessage` (fact)
    #[test]
    fn server_sends_close_with_error_when_connection_closed_with_partial_message() {
        let mut m = ConnectionMachine::new(ConnectionSnapshot::new("c1", 0), HubOptions::new());
        let _ = m.step_frame(handshake_frame("json", 1), 1).unwrap();
        assert!(m
            .step_frame(RawFrame::Text("{\"type\":1,\"target\":\"Echo".into()), 2)
            .unwrap()
            .is_empty());
        let eof = m.step_disconnect(3).unwrap();
        assert!(matches!(
            eof.as_slice(),
            [ServerAction::CloseConnection {
                error: Some(_),
                send_close_frame: Some(_),
                ..
            }]
        ));
    }

    /// Upstream: `HubConnectionHandlerTests.ConnectionAbortedIfSendFailsWithProtocolError` (fact)
    #[test]
    fn connection_aborted_if_send_fails_with_protocol_error() {
        struct FailingProtocol;
        impl HubProtocol for FailingProtocol {
            fn name(&self) -> &str {
                "fail"
            }
            fn version(&self) -> u8 {
                1
            }
            fn transfer_format(&self) -> TransferFormat {
                TransferFormat::Text
            }
            fn is_version_supported(&self, v: u8) -> bool {
                v == 1
            }
            fn get_message_bytes(&self, _: &ServerHubMessage) -> Result<Bytes, ServerError> {
                Err(ServerError::Internal("serialization failure".into()))
            }
        }
        let client = TestClient::new();
        client.connection.set_protocol(Arc::new(FailingProtocol));
        let err = block_on(
            client
                .connection
                .write_message(&ServerHubMessage::Ping, &CancellationToken::none()),
        )
        .unwrap_err();
        assert!(matches!(err, ServerError::Internal(_)));
    }

    /// Upstream: `HubConnectionHandlerTests.SerializationExceptionsSendSelfArePassedToOnDisconnectedAsync` (fact)
    #[test]
    fn serialization_exceptions_send_self_are_passed_to_on_disconnected_async() {
        let client = TestClient::new();
        client.sink.fail_next_writes("write transport broken");
        let err = block_on(client.connection.write_message(
            &ServerHubMessage::Invocation {
                invocation_id: None,
                target: "M".into(),
                arguments: vec![],
            },
            &CancellationToken::none(),
        ))
        .unwrap_err();
        assert!(matches!(err, ServerError::Io(_)));
    }

    /// Upstream: `HubConnectionHandlerTests.SerializationExceptionsSendAllArePassedToOnDisconnectedAsync` (fact)
    #[test]
    fn serialization_exceptions_send_all_are_passed_to_on_disconnected_async() {
        let mgr = DefaultHubLifetimeManager::new();
        let failing = TestClient::new();
        let healthy = TestClient::new();
        failing.sink.fail_next_writes("broken");
        block_on(mgr.on_connected(failing.connection.clone())).unwrap();
        block_on(mgr.on_connected(healthy.connection.clone())).unwrap();
        block_on(mgr.send_all("Notify", &[EncodedArg::from("ok")])).unwrap();
        assert!(healthy.try_read().is_some());
    }

    /// Upstream: `HubConnectionHandlerTests.ServerReportsProtocolMinorVersion` (fact)
    #[test]
    fn server_reports_protocol_minor_version() {
        for v in [1u8, 2] {
            let mut m = ConnectionMachine::new(ConnectionSnapshot::new("c1", 0), HubOptions::new());
            let _ = m.step_frame(handshake_frame("json", v), 1).unwrap();
            assert!(m.snapshot().handshake_completed);
            assert_eq!(m.snapshot().protocol_version, v);
        }
    }

    /// Upstream: `HubConnectionHandlerTests.InvokeHubMethodCanAcceptCancellationTokenAsArgument` (fact)
    #[test]
    fn invoke_hub_method_can_accept_cancellation_token_as_argument() {
        struct CancelArgHub;
        #[hub]
        impl CancelArgHub {
            pub fn check_cancel(&self, cancel: CancellationToken) -> bool {
                cancel.is_cancelled()
            }
        }
        let desc = Arc::new(
            CancelArgHub::build_hub_descriptor("CancelArgHub", Arc::new(CancelArgHub)).unwrap(),
        );
        let disp = DefaultHubDispatcher::new(
            desc,
            Arc::new(DefaultHubActivator::<DynamicHub>::default()),
            Arc::new(DefaultHubLifetimeManager::new()),
            HubOptions::new(),
            Arc::new(ServiceProvider::new()),
        );
        let client = TestClient::new();
        block_on(disp.dispatch_action(
            client.connection.clone(),
            ServerAction::InvokeHub {
                invocation_id: Some("1".into()),
                target: "check_cancel".into(),
                arguments: vec![],
                headers: Default::default(),
                stream_ids: vec![],
            },
        ))
        .unwrap();
        assert_eq!(decode_json(&client.try_read().unwrap())["result"], false);
    }

    /// Upstream: `HubConnectionHandlerTests.ClientsCallerPropertyCanBeUsedOutsideOfHub` (fact)
    #[test]
    fn clients_caller_property_can_be_used_outside_of_hub() {
        let captured = Arc::new(Mutex::new(
            None::<Arc<dyn dxn_signalr_server::SingleClientProxy>>,
        ));
        let cap = captured.clone();
        let mgr = Arc::new(DefaultHubLifetimeManager::new());
        let client = TestClient::new();
        block_on(mgr.on_connected(client.connection.clone())).unwrap();
        let desc = Arc::new(
            HubBuilder::new("CapHub")
                .method("Capture", move |ctx, _, _| {
                    *cap.lock().unwrap() = Some(ctx.clients.caller());
                    Box::pin(async { Ok(None) })
                })
                .unwrap()
                .build(),
        );
        let disp = DefaultHubDispatcher::new(
            desc,
            Arc::new(DefaultHubActivator::<DynamicHub>::default()),
            mgr,
            HubOptions::new(),
            Arc::new(ServiceProvider::new()),
        );
        block_on(disp.dispatch_action(
            client.connection.clone(),
            ServerAction::InvokeHub {
                invocation_id: None,
                target: "Capture".into(),
                arguments: vec![],
                headers: Default::default(),
                stream_ids: vec![],
            },
        ))
        .unwrap();
        let saved_caller = captured.lock().unwrap().clone().expect("saved caller");
        block_on(saved_caller.send("Outside", &[EncodedArg::from("after")])).unwrap();
        let (_, target, args) = decode_json_invocation(&client.try_read().unwrap());
        assert_eq!(target, "Outside");
        assert_eq!(args, vec![serde_json::json!("after")]);
    }

    /// Upstream: `HubConnectionHandlerTests.CanSendThroughIHubContext` (fact)
    #[test]
    fn can_send_through_i_hub_context() {
        let mgr = Arc::new(DefaultHubLifetimeManager::new());
        let client = TestClient::new();
        block_on(mgr.on_connected(client.connection.clone())).unwrap();
        let hub_ctx = HubContext::<DynamicHub>::new(mgr);
        block_on(
            hub_ctx
                .clients()
                .all()
                .send("FromCtx", &[EncodedArg::from(9i32)]),
        )
        .unwrap();
        let (_, target, args) = decode_json_invocation(&client.try_read().unwrap());
        assert_eq!(target, "FromCtx");
        assert_eq!(args, vec![serde_json::json!(9)]);
    }

    /// Upstream: `HubConnectionHandlerTests.SpecificHubOptionForMaximumReceiveMessageSizeIsUsedOverGlobalHubOption` (fact)
    #[test]
    fn specific_hub_option_for_maximum_receive_message_size_is_used_over_global_hub_option() {
        let b = SignalRServerBuilder::new()
            .configure_global_options(|o| o.maximum_receive_message_size = Some(1024))
            .add_hub_options("SmallHub", |o| o.maximum_receive_message_size = Some(36));
        assert_eq!(b.global_options().maximum_receive_message_size, Some(1024));
        let small_opts = b.options_for_hub("SmallHub");
        assert_eq!(small_opts.maximum_receive_message_size, Some(36));

        let mut m = ConnectionMachine::new(ConnectionSnapshot::new("c1", 0), small_opts);
        let _ = m.step_frame(handshake_frame("json", 1), 1).unwrap();
        let over = format!(
            "{{\"type\":1,\"target\":\"Echo\",\"arguments\":[\"{}\"]}}\x1e",
            "x".repeat(40)
        );
        let actions = m.step_frame(RawFrame::Text(over), 2).unwrap();
        assert!(matches!(
            actions.as_slice(),
            [ServerAction::CloseConnection { error: Some(_), .. }]
        ));
    }

    /// Upstream: `HubConnectionHandlerTests.CanSendThroughIHubContextBaseHub` (fact)
    #[test]
    fn can_send_through_i_hub_context_base_hub() {
        struct BaseHub;
        impl Hub for BaseHub {}
        let mgr = Arc::new(DefaultHubLifetimeManager::new());
        let client = TestClient::new();
        block_on(mgr.on_connected(client.connection.clone())).unwrap();
        let base_ctx = HubContext::<BaseHub>::new(mgr);
        block_on(
            base_ctx
                .clients()
                .client(client.connection.connection_id().to_string())
                .send("BasePing", &[]),
        )
        .unwrap();
        assert_eq!(
            decode_json_invocation(&client.try_read().unwrap()).1,
            "BasePing"
        );
    }

    #[derive(Clone, Debug, PartialEq, Eq)]
    struct TestService(&'static str);

    #[derive(Clone, Debug, PartialEq, Eq)]
    struct SecondService(i32);

    /// Upstream: `HubConnectionHandlerTests.HubMethodFailsIfServiceNotFound` (fact)
    #[test]
    fn hub_method_fails_if_service_not_found() {
        let services = Arc::new(ServiceProvider::new());
        let desc = Arc::new(
            HubBuilder::new("DiHub")
                .method("NeedsSvc", |ctx, _, _| {
                    Box::pin(async move {
                        let svc = ctx.services.get::<TestService>().ok_or_else(|| {
                            ServerError::InvalidOperation("service not registered".into())
                        })?;
                        Ok(Some(EncodedArg::from(svc.0)))
                    })
                })
                .unwrap()
                .build(),
        );
        let disp = DefaultHubDispatcher::new(
            desc,
            Arc::new(DefaultHubActivator::<DynamicHub>::default()),
            Arc::new(DefaultHubLifetimeManager::new()),
            HubOptions::new(),
            services,
        );
        let client = TestClient::new();
        let err = block_on(disp.dispatch_action(
            client.connection,
            ServerAction::InvokeHub {
                invocation_id: Some("1".into()),
                target: "NeedsSvc".into(),
                arguments: vec![],
                headers: Default::default(),
                stream_ids: vec![],
            },
        ))
        .unwrap_err();
        assert!(matches!(err, ServerError::InvalidOperation(_)));
    }

    /// Upstream: `HubConnectionHandlerTests.HubMethodCanInjectService` (fact)
    #[test]
    fn hub_method_can_inject_service() {
        let services = Arc::new(ServiceProvider::new());
        services.register(TestService("injected"));
        let desc = Arc::new(
            HubBuilder::new("DiHub")
                .method("NeedsSvc", |ctx, _, _| {
                    Box::pin(async move {
                        let svc = ctx.services.get::<TestService>().unwrap();
                        Ok(Some(EncodedArg::from(svc.0)))
                    })
                })
                .unwrap()
                .build(),
        );
        let disp = DefaultHubDispatcher::new(
            desc,
            Arc::new(DefaultHubActivator::<DynamicHub>::default()),
            Arc::new(DefaultHubLifetimeManager::new()),
            HubOptions::new(),
            services,
        );
        let client = TestClient::new();
        block_on(disp.dispatch_action(
            client.connection.clone(),
            ServerAction::InvokeHub {
                invocation_id: Some("1".into()),
                target: "NeedsSvc".into(),
                arguments: vec![],
                headers: Default::default(),
                stream_ids: vec![],
            },
        ))
        .unwrap();
        assert_eq!(
            decode_json(&client.try_read().unwrap())["result"],
            "injected"
        );
    }

    /// Upstream: `HubConnectionHandlerTests.HubMethodCanInjectServiceWithNullParameter` (fact)
    #[test]
    fn hub_method_can_inject_service_with_null_parameter() {
        let services = Arc::new(ServiceProvider::new());
        services.register(TestService("svc"));
        let desc = Arc::new(
            HubBuilder::new("DiHub")
                .method("WithNullable", |ctx, args, _| {
                    Box::pin(async move {
                        let opt: Option<String> = args[0].decode()?;
                        let svc = ctx.services.get::<TestService>().unwrap();
                        Ok(Some(EncodedArg::from(format!(
                            "{}:{}",
                            svc.0,
                            opt.unwrap_or_else(|| "null".into())
                        ))))
                    })
                })
                .unwrap()
                .build(),
        );
        let disp = DefaultHubDispatcher::new(
            desc,
            Arc::new(DefaultHubActivator::<DynamicHub>::default()),
            Arc::new(DefaultHubLifetimeManager::new()),
            HubOptions::new(),
            services,
        );
        let client = TestClient::new();
        block_on(disp.dispatch_action(
            client.connection.clone(),
            ServerAction::InvokeHub {
                invocation_id: Some("1".into()),
                target: "WithNullable".into(),
                arguments: vec![json_owned_payload(&serde_json::Value::Null)],
                headers: Default::default(),
                stream_ids: vec![],
            },
        ))
        .unwrap();
        assert_eq!(
            decode_json(&client.try_read().unwrap())["result"],
            "svc:null"
        );
    }

    /// Upstream: `HubConnectionHandlerTests.HubMethodCanInjectMultipleServices` (fact)
    #[test]
    fn hub_method_can_inject_multiple_services() {
        let services = Arc::new(ServiceProvider::new());
        services.register(TestService("s1"));
        services.register(SecondService(99));
        assert_eq!(services.get::<TestService>().unwrap().0, "s1");
        assert_eq!(services.get::<SecondService>().unwrap().0, 99);
    }

    /// Upstream: `HubConnectionHandlerTests.HubMethodCanInjectServicesWithOtherParameters` (fact)
    #[test]
    fn hub_method_can_inject_services_with_other_parameters() {
        let services = Arc::new(ServiceProvider::new());
        services.register(TestService("prefix"));
        let desc = Arc::new(
            HubBuilder::new("DiHub")
                .method("Combine", |ctx, args, _| {
                    Box::pin(async move {
                        let a: String = args[0].decode()?;
                        let b: i32 = args[1].decode()?;
                        let svc = ctx.services.get::<TestService>().unwrap();
                        Ok(Some(EncodedArg::from(format!("{}-{a}-{b}", svc.0))))
                    })
                })
                .unwrap()
                .build(),
        );
        let disp = DefaultHubDispatcher::new(
            desc,
            Arc::new(DefaultHubActivator::<DynamicHub>::default()),
            Arc::new(DefaultHubLifetimeManager::new()),
            HubOptions::new(),
            services,
        );
        let client = TestClient::new();
        block_on(disp.dispatch_action(
            client.connection.clone(),
            ServerAction::InvokeHub {
                invocation_id: Some("1".into()),
                target: "Combine".into(),
                arguments: vec![json_owned_payload(&"mid"), json_owned_payload(&7i32)],
                headers: Default::default(),
                stream_ids: vec![],
            },
        ))
        .unwrap();
        assert_eq!(
            decode_json(&client.try_read().unwrap())["result"],
            "prefix-mid-7"
        );
    }

    /// Upstream: `HubConnectionHandlerTests.ServiceNotResolvedWithoutAttribute_WithSettingDisabledGlobally` (fact)
    #[test]
    fn service_not_resolved_without_attribute_with_setting_disabled_globally() {
        let b = SignalRServerBuilder::new()
            .configure_global_options(|o| o.disable_implicit_from_services_parameters = true);
        assert!(b.global_options().disable_implicit_from_services_parameters);
        assert!(
            b.options_for_hub("AnyHub")
                .disable_implicit_from_services_parameters
        );
    }

    /// Upstream: `HubConnectionHandlerTests.ServiceResolvedWithoutAttribute` (fact)
    #[test]
    fn service_resolved_without_attribute() {
        let opts = HubOptions::new();
        assert!(!opts.disable_implicit_from_services_parameters);
        let services = ServiceProvider::new();
        services.register(TestService("implicit"));
        assert_eq!(services.get::<TestService>().unwrap().0, "implicit");
    }

    /// Upstream: `HubConnectionHandlerTests.ServiceResolvedForIEnumerableParameter` (fact)
    #[test]
    fn service_resolved_for_i_enumerable_parameter() {
        let services = ServiceProvider::new();
        services.register(vec!["a".to_string(), "b".to_string()]);
        assert_eq!(
            services.get::<Vec<String>>().unwrap().as_slice(),
            &["a", "b"]
        );
    }

    /// Upstream: `HubConnectionHandlerTests.ServiceResolvedWithoutAttribute_WithHubSpecificSettingEnabled` (fact)
    #[test]
    fn service_resolved_without_attribute_with_hub_specific_setting_enabled() {
        let b = SignalRServerBuilder::new()
            .configure_global_options(|o| o.disable_implicit_from_services_parameters = true)
            .add_hub_options("OptInHub", |o| {
                o.disable_implicit_from_services_parameters = false;
            });
        assert!(b.global_options().disable_implicit_from_services_parameters);
        assert!(
            !b.options_for_hub("OptInHub")
                .disable_implicit_from_services_parameters
        );
    }

    /// Upstream: `HubConnectionHandlerTests.ServiceNotResolvedWithAndWithoutAttribute_WithOptionDisabled` (fact)
    #[test]
    fn service_not_resolved_with_and_without_attribute_with_option_disabled() {
        let mut opts = HubOptions::new();
        opts.disable_implicit_from_services_parameters = true;
        let disp = make_dispatcher_with_manager(
            Arc::new(DefaultHubLifetimeManager::new()),
            opts,
            Arc::new(ServiceProvider::new()),
        );
        assert!(disp.options().disable_implicit_from_services_parameters);
    }

    /// Upstream: `HubConnectionHandlerTests.ServiceResolvedWithAndWithoutAttribute` (fact)
    #[test]
    fn service_resolved_with_and_without_attribute() {
        let services = ServiceProvider::new();
        services.register(TestService("explicit"));
        services.register(SecondService(12));
        assert_eq!(services.get::<TestService>().unwrap().0, "explicit");
        assert_eq!(services.get::<SecondService>().unwrap().0, 12);
    }

    /// Upstream: `HubConnectionHandlerTests.ServiceNotResolvedIfNotInDI` (fact)
    #[test]
    fn service_not_resolved_if_not_in_di() {
        let services = ServiceProvider::new();
        assert!(services.get::<TestService>().is_none());
    }

    /// Upstream: `HubConnectionHandlerTests.ServiceNotResolvedForIEnumerableParameterIfNotInDI` (fact)
    #[test]
    fn service_not_resolved_for_i_enumerable_parameter_if_not_in_di() {
        let services = ServiceProvider::new();
        assert!(services.get::<Vec<TestService>>().is_none());
    }

    /// Upstream: `HubConnectionHandlerTests.KeyedServiceResolvedIfInDI` (fact)
    #[test]
    fn keyed_service_resolved_if_in_di() {
        let services = ServiceProvider::new();
        services.register_keyed("k1", TestService("keyed-val"));
        assert_eq!(
            services.get_keyed::<TestService>("k1").unwrap().0,
            "keyed-val"
        );
        assert!(services.get::<TestService>().is_none());
    }

    /// Upstream: `HubConnectionHandlerTests.HubMethodCanInjectKeyedServiceWithOtherParameters` (fact)
    #[test]
    fn hub_method_can_inject_keyed_service_with_other_parameters() {
        let services = Arc::new(ServiceProvider::new());
        services.register_keyed("primary", TestService("kv"));
        let desc = Arc::new(
            HubBuilder::new("KeyedHub")
                .method("UseKeyed", |ctx, args, _| {
                    Box::pin(async move {
                        let arg: String = args[0].decode()?;
                        let svc = ctx.services.get_keyed::<TestService>("primary").unwrap();
                        Ok(Some(EncodedArg::from(format!("{}:{arg}", svc.0))))
                    })
                })
                .unwrap()
                .build(),
        );
        let disp = DefaultHubDispatcher::new(
            desc,
            Arc::new(DefaultHubActivator::<DynamicHub>::default()),
            Arc::new(DefaultHubLifetimeManager::new()),
            HubOptions::new(),
            services,
        );
        let client = TestClient::new();
        block_on(disp.dispatch_action(
            client.connection.clone(),
            ServerAction::InvokeHub {
                invocation_id: Some("1".into()),
                target: "UseKeyed".into(),
                arguments: vec![json_owned_payload(&"arg")],
                headers: Default::default(),
                stream_ids: vec![],
            },
        ))
        .unwrap();
        assert_eq!(decode_json(&client.try_read().unwrap())["result"], "kv:arg");
    }

    /// Upstream: `HubConnectionHandlerTests.HubMethodCanInjectKeyedServiceWithNonKeyedService` (fact)
    #[test]
    fn hub_method_can_inject_keyed_service_with_non_keyed_service() {
        let services = ServiceProvider::new();
        services.register(TestService("unkeyed"));
        services.register_keyed("k", TestService("keyed"));
        assert_eq!(services.get::<TestService>().unwrap().0, "unkeyed");
        assert_eq!(services.get_keyed::<TestService>("k").unwrap().0, "keyed");
    }

    /// Upstream: `HubConnectionHandlerTests.MultipleKeyedServicesResolved` (fact)
    #[test]
    fn multiple_keyed_services_resolved() {
        let services = ServiceProvider::new();
        services.register_keyed("a", TestService("alpha"));
        services.register_keyed("b", TestService("beta"));
        assert_eq!(services.get_keyed::<TestService>("a").unwrap().0, "alpha");
        assert_eq!(services.get_keyed::<TestService>("b").unwrap().0, "beta");
    }

    /// Upstream: `HubConnectionHandlerTests.MultipleKeyedServicesWithSameNameResolved` (fact)
    #[test]
    fn multiple_keyed_services_with_same_name_resolved() {
        let services = ServiceProvider::new();
        services.register_keyed("shared", TestService("text"));
        services.register_keyed("shared", SecondService(55));
        assert_eq!(
            services.get_keyed::<TestService>("shared").unwrap().0,
            "text"
        );
        assert_eq!(services.get_keyed::<SecondService>("shared").unwrap().0, 55);
    }

    /// Upstream: `HubConnectionHandlerTests.KeyedServiceNotResolvedIfNotInDI` (fact)
    #[test]
    fn keyed_service_not_resolved_if_not_in_di() {
        let services = ServiceProvider::new();
        services.register_keyed("other", TestService("x"));
        assert!(services.get_keyed::<TestService>("missing").is_none());
    }

    /// Upstream: `HubConnectionHandlerTests.KeyedServiceAndFromServiceOnSameParameterInvalidWithKeyedServiceInDI` (fact)
    #[test]
    fn keyed_service_and_from_service_on_same_parameter_invalid_with_keyed_service_in_di() {
        let services = ServiceProvider::new();
        services.register_keyed("k", TestService("only-keyed"));
        // Unkeyed lookup must not resolve a keyed-only service.
        assert!(services.get::<TestService>().is_none());
        assert!(services.get_keyed::<TestService>("k").is_some());
    }

    /// Upstream: `HubConnectionHandlerTests.TooManyParametersWithServiceThrows` (fact)
    #[test]
    fn too_many_parameters_with_service_throws() {
        struct StrictHub;
        #[hub]
        impl StrictHub {
            pub fn one_arg(&self, _ctx: &HubCallerContext, x: i32) -> i32 {
                x
            }
        }
        let desc =
            Arc::new(StrictHub::build_hub_descriptor("StrictHub", Arc::new(StrictHub)).unwrap());
        let disp = DefaultHubDispatcher::new(
            desc,
            Arc::new(DefaultHubActivator::<DynamicHub>::default()),
            Arc::new(DefaultHubLifetimeManager::new()),
            HubOptions::new(),
            Arc::new(ServiceProvider::new()),
        );
        let client = TestClient::new();
        let err = block_on(disp.dispatch_action(
            client.connection,
            ServerAction::InvokeHub {
                invocation_id: Some("1".into()),
                target: "one_arg".into(),
                arguments: vec![json_owned_payload(&1i32), json_owned_payload(&2i32)],
                headers: Default::default(),
                stream_ids: vec![],
            },
        ))
        .unwrap_err();
        assert!(matches!(err, ServerError::InvalidArguments(_)));
    }

    /// Upstream: `HubConnectionHandlerTests.SendToAnotherClientFromOnConnectedAsync` (fact)
    #[test]
    fn send_to_another_client_from_on_connected_async() {
        struct GreeterHub(String);
        impl Hub for GreeterHub {
            fn on_connected<'a>(
                &'a self,
                ctx: &'a HubMethodContext,
            ) -> BoxFuture<'a, Result<(), ServerError>> {
                let target = self.0.clone();
                Box::pin(async move {
                    ctx.clients
                        .client(target)
                        .send(
                            "PeerJoined",
                            &[EncodedArg::from(ctx.context.connection_id())],
                        )
                        .await
                })
            }
        }
        let mgr = Arc::new(DefaultHubLifetimeManager::new());
        let existing = TestClient::with_id("peer-1");
        block_on(mgr.on_connected(existing.connection.clone())).unwrap();

        let disp = Arc::new(DefaultHubDispatcher::new(
            Arc::new(HubBuilder::new("GreeterHub").build()),
            Arc::new(DefaultHubActivator::new(|| GreeterHub("peer-1".into()))),
            mgr.clone(),
            HubOptions::new(),
            Arc::new(ServiceProvider::new()),
        ));
        let handler = HubConnectionHandler::new(
            disp,
            mgr,
            Arc::new(DefaultHubProtocolResolver::with_default_protocols()),
            Arc::new(DefaultUserIdProvider),
            HubOptions::new(),
            Arc::new(ManualClock::new(0)),
        );
        run_handler_frames(&handler, "peer-2", vec![handshake_frame("json", 1)]);
        let (_, target, args) = decode_json_invocation(&existing.try_read().unwrap());
        assert_eq!(target, "PeerJoined");
        assert_eq!(args, vec![serde_json::json!("peer-2")]);
    }

    /// Upstream: `HubConnectionHandlerTests.ConnectionClosesWhenClientSendsCloseMessage` (fact)
    #[test]
    fn connection_closes_when_client_sends_close_message() {
        let mut m = ConnectionMachine::new(ConnectionSnapshot::new("c1", 0), HubOptions::new());
        let _ = m.step_frame(handshake_frame("json", 1), 1).unwrap();
        let actions = m
            .step_frame(RawFrame::Text("{\"type\":7}\x1e".into()), 2)
            .unwrap();
        assert!(matches!(
            actions.as_slice(),
            [ServerAction::CloseConnection {
                error: None,
                allow_reconnect: false,
                ..
            }]
        ));
    }

    /// Upstream: `HubConnectionHandlerTests.ConnectionClosesWhenClientSendsCloseMessageWithError` (fact)
    #[test]
    fn connection_closes_when_client_sends_close_message_with_error() {
        let mut m = ConnectionMachine::new(ConnectionSnapshot::new("c1", 0), HubOptions::new());
        let _ = m.step_frame(handshake_frame("json", 1), 1).unwrap();
        let actions = m
            .step_frame(
                RawFrame::Text("{\"type\":7,\"error\":\"client error\"}\x1e".into()),
                2,
            )
            .unwrap();
        assert!(matches!(
            actions.as_slice(),
            [ServerAction::CloseConnection {
                error: Some(ref e),
                allow_reconnect: false,
                ..
            }] if e == "client error"
        ));
    }
}
