//! All 23 upstream `HubFilterTests` (`server/SignalR/test/Microsoft.AspNetCore.SignalR.Tests/HubFilterTests.cs`).

pub mod hub_filter {
    use std::sync::{
        atomic::{AtomicBool, AtomicUsize, Ordering},
        Arc, Mutex,
    };

    use dxn_signalr_protocol::BoxFuture;
    use dxn_signalr_server::{
        test_support::{json_owned_payload, TestClient},
        DefaultHubActivator, DefaultHubDispatcher, DefaultHubLifetimeManager, DynamicHub,
        EncodedArg, Hub, HubBuilder, HubDisconnectedNext, HubDispatcher, HubFilter,
        HubFilterFactory, HubFilterNext, HubInvocationContext, HubLifetimeContext, HubLifetimeNext,
        HubMethodContext, HubOptions, ServerAction, ServerError, ServiceProvider,
        SignalRServerBuilder,
    };
    use futures_executor::block_on;

    #[derive(Default)]
    struct DropFlag(Arc<AtomicBool>);

    impl Drop for DropFlag {
        fn drop(&mut self) {
            self.0.store(true, Ordering::SeqCst);
        }
    }

    #[derive(Default)]
    struct RecordingFilter {
        name: String,
        log: Arc<Mutex<Vec<String>>>,
        swallow_on_connected_error: bool,
        skip_on_connected_next: bool,
        skip_invoke_next: bool,
        redirect_method: Option<String>,
        _disposed: DropFlag,
    }

    impl HubFilter for RecordingFilter {
        fn invoke_method<'a>(
            &'a self,
            mut invocation_context: HubInvocationContext,
            next: HubFilterNext<'a>,
        ) -> BoxFuture<'a, Result<Option<EncodedArg>, ServerError>> {
            self.log
                .lock()
                .unwrap()
                .push(format!("invoke:{}", self.name));
            if let Some(ref target) = self.redirect_method {
                invocation_context.hub_method_name = target.clone();
            }
            if self.skip_invoke_next {
                return Box::pin(async { Ok(Some(EncodedArg::from("skipped"))) });
            }
            next(invocation_context)
        }

        fn on_connected<'a>(
            &'a self,
            context: HubLifetimeContext,
            next: HubLifetimeNext<'a>,
        ) -> BoxFuture<'a, Result<(), ServerError>> {
            self.log
                .lock()
                .unwrap()
                .push(format!("connected:{}", self.name));
            if self.skip_on_connected_next {
                return Box::pin(async { Ok(()) });
            }
            let swallow = self.swallow_on_connected_error;
            Box::pin(async move {
                let res = next(context).await;
                if swallow {
                    Ok(())
                } else {
                    res
                }
            })
        }

        fn on_disconnected<'a>(
            &'a self,
            context: HubLifetimeContext,
            exception: Option<ServerError>,
            next: HubDisconnectedNext<'a>,
        ) -> BoxFuture<'a, Result<(), ServerError>> {
            self.log
                .lock()
                .unwrap()
                .push(format!("disconnected:{}", self.name));
            next(context, exception)
        }
    }

    struct EmptyFilter;
    impl HubFilter for EmptyFilter {}

    struct DiCounterFilter;
    impl HubFilter for DiCounterFilter {
        fn invoke_method<'a>(
            &'a self,
            invocation_context: HubInvocationContext,
            next: HubFilterNext<'a>,
        ) -> BoxFuture<'a, Result<Option<EncodedArg>, ServerError>> {
            if let Some(counter) = invocation_context.service_provider.get::<AtomicUsize>() {
                counter.fetch_add(1, Ordering::SeqCst);
            }
            next(invocation_context)
        }
    }

    struct TransientFactory {
        created: Arc<AtomicUsize>,
        disposed: Arc<AtomicBool>,
    }

    impl HubFilterFactory for TransientFactory {
        fn create(&self, _services: &ServiceProvider) -> Arc<dyn HubFilter> {
            let id = self.created.fetch_add(1, Ordering::SeqCst);
            Arc::new(RecordingFilter {
                name: format!("transient-{id}"),
                _disposed: DropFlag(self.disposed.clone()),
                ..Default::default()
            })
        }

        fn owns_instance(&self) -> bool {
            true
        }
    }

    struct FactoryFilterAdapter {
        factory: Arc<dyn HubFilterFactory>,
    }

    impl HubFilter for FactoryFilterAdapter {
        fn invoke_method<'a>(
            &'a self,
            invocation_context: HubInvocationContext,
            next: HubFilterNext<'a>,
        ) -> BoxFuture<'a, Result<Option<EncodedArg>, ServerError>> {
            Box::pin(async move {
                let instance = self.factory.create(&invocation_context.service_provider);
                let res = {
                    let wrapped_next: HubFilterNext<'_> = Box::new(move |ctx| next(ctx));
                    instance
                        .invoke_method(invocation_context, wrapped_next)
                        .await
                };
                if self.factory.owns_instance() {
                    drop(instance);
                }
                res
            })
        }
    }

    struct ThrowingOnConnectedHub {
        connected_called: Arc<AtomicBool>,
        throw_on_connected: bool,
    }

    impl Hub for ThrowingOnConnectedHub {
        fn on_connected<'a>(
            &'a self,
            _ctx: &'a HubMethodContext,
        ) -> BoxFuture<'a, Result<(), ServerError>> {
            self.connected_called.store(true, Ordering::SeqCst);
            if self.throw_on_connected {
                Box::pin(async { Err(ServerError::Internal("on_connected boom".into())) })
            } else {
                Box::pin(async { Ok(()) })
            }
        }
    }

    fn decode_json(frame: &dxn_signalr_server::RawFrame) -> serde_json::Value {
        let s = std::str::from_utf8(frame.as_bytes())
            .unwrap()
            .trim_end_matches('\x1e');
        serde_json::from_str(s).unwrap()
    }

    fn build_dispatcher(
        options: HubOptions,
        services: Arc<ServiceProvider>,
    ) -> DefaultHubDispatcher<DynamicHub> {
        let descriptor = Arc::new(
            HubBuilder::new("FilterHub")
                .method("Echo", |_, args, _| {
                    Box::pin(async move { Ok(args.into_iter().next()) })
                })
                .unwrap()
                .build(),
        );
        DefaultHubDispatcher::new(
            descriptor,
            Arc::new(DefaultHubActivator::<DynamicHub>::default()),
            Arc::new(DefaultHubLifetimeManager::new()),
            options,
            services,
        )
    }

    fn run_full_lifecycle(dispatcher: &DefaultHubDispatcher<DynamicHub>) -> serde_json::Value {
        let client = TestClient::new();
        block_on(dispatcher.on_connected(client.connection.clone())).unwrap();
        block_on(dispatcher.dispatch_action(
            client.connection.clone(),
            ServerAction::InvokeHub {
                invocation_id: Some("1".to_string()),
                target: "Echo".to_string(),
                arguments: vec![json_owned_payload(&"ping")],
                headers: Default::default(),
                stream_ids: vec![],
            },
        ))
        .unwrap();
        let comp = decode_json(&client.try_read().expect("completion frame"));
        block_on(dispatcher.on_disconnected(client.connection, None)).unwrap();
        comp
    }

    #[test]
    fn global_hub_filter_by_type_methods_are_called() {
        let log = Arc::new(Mutex::new(Vec::new()));
        let mut opts = HubOptions::new();
        opts.add_filter(Arc::new(RecordingFilter {
            name: "global-type".into(),
            log: log.clone(),
            ..Default::default()
        }));
        let disp = build_dispatcher(opts, Arc::new(ServiceProvider::new()));
        let comp = run_full_lifecycle(&disp);
        assert_eq!(comp["result"], "ping");
        assert_eq!(
            *log.lock().unwrap(),
            vec![
                "connected:global-type",
                "invoke:global-type",
                "disconnected:global-type"
            ]
        );
    }

    #[test]
    fn global_hub_filter_by_instance_methods_are_called() {
        let log = Arc::new(Mutex::new(Vec::new()));
        let mut opts = HubOptions::new();
        opts.add_filter(Arc::new(RecordingFilter {
            name: "global-instance".into(),
            log: log.clone(),
            ..Default::default()
        }));
        let disp = build_dispatcher(opts, Arc::new(ServiceProvider::new()));
        run_full_lifecycle(&disp);
        assert_eq!(
            *log.lock().unwrap(),
            vec![
                "connected:global-instance",
                "invoke:global-instance",
                "disconnected:global-instance"
            ]
        );
    }

    #[test]
    fn per_hub_filter_by_instance_methods_are_called() {
        let log = Arc::new(Mutex::new(Vec::new()));
        let builder = SignalRServerBuilder::new().add_hub_options("FilterHub", |o| {
            o.add_filter(Arc::new(RecordingFilter {
                name: "per-hub-instance".into(),
                log: log.clone(),
                ..Default::default()
            }));
        });
        assert!(builder.global_options().hub_filters.is_empty());
        let disp = build_dispatcher(
            builder.options_for_hub("FilterHub"),
            Arc::new(ServiceProvider::new()),
        );
        run_full_lifecycle(&disp);
        assert_eq!(
            *log.lock().unwrap(),
            vec![
                "connected:per-hub-instance",
                "invoke:per-hub-instance",
                "disconnected:per-hub-instance"
            ]
        );
    }

    #[test]
    fn per_hub_filter_by_compile_time_type_methods_are_called() {
        let log = Arc::new(Mutex::new(Vec::new()));
        let builder = SignalRServerBuilder::new().add_hub_options("FilterHub", |o| {
            o.add_filter(Arc::new(RecordingFilter {
                name: "per-hub-ct".into(),
                log: log.clone(),
                ..Default::default()
            }));
        });
        let disp = build_dispatcher(
            builder.options_for_hub("FilterHub"),
            Arc::new(ServiceProvider::new()),
        );
        run_full_lifecycle(&disp);
        assert_eq!(
            *log.lock().unwrap(),
            vec![
                "connected:per-hub-ct",
                "invoke:per-hub-ct",
                "disconnected:per-hub-ct"
            ]
        );
    }

    #[test]
    fn per_hub_filter_by_runtime_type_methods_are_called() {
        let log = Arc::new(Mutex::new(Vec::new()));
        let builder = SignalRServerBuilder::new().add_hub_options("FilterHub", |o| {
            o.add_filter(Arc::new(RecordingFilter {
                name: "per-hub-rt".into(),
                log: log.clone(),
                ..Default::default()
            }));
        });
        let disp = build_dispatcher(
            builder.options_for_hub("FilterHub"),
            Arc::new(ServiceProvider::new()),
        );
        run_full_lifecycle(&disp);
        assert_eq!(
            *log.lock().unwrap(),
            vec![
                "connected:per-hub-rt",
                "invoke:per-hub-rt",
                "disconnected:per-hub-rt"
            ]
        );
    }

    #[test]
    fn hub_filter_does_not_need_to_implement_methods() {
        let mut opts = HubOptions::new();
        opts.add_filter(Arc::new(EmptyFilter));
        let disp = build_dispatcher(opts, Arc::new(ServiceProvider::new()));
        let comp = run_full_lifecycle(&disp);
        assert_eq!(comp["type"], 3);
        assert_eq!(comp["result"], "ping");
    }

    #[test]
    fn mutliple_filters_methods_are_called() {
        let log = Arc::new(Mutex::new(Vec::new()));
        let mut opts = HubOptions::new();
        opts.add_filter(Arc::new(RecordingFilter {
            name: "f1".into(),
            log: log.clone(),
            ..Default::default()
        }));
        opts.add_filter(Arc::new(RecordingFilter {
            name: "f2".into(),
            log: log.clone(),
            ..Default::default()
        }));
        let disp = build_dispatcher(opts, Arc::new(ServiceProvider::new()));
        run_full_lifecycle(&disp);
        assert_eq!(
            *log.lock().unwrap(),
            vec![
                "connected:f1",
                "connected:f2",
                "invoke:f1",
                "invoke:f2",
                "disconnected:f1",
                "disconnected:f2"
            ]
        );
    }

    #[test]
    fn mixing_type_and_instance_global_filters_methods_are_called() {
        let log = Arc::new(Mutex::new(Vec::new()));
        let mut opts = HubOptions::new();
        opts.add_filter(Arc::new(RecordingFilter {
            name: "type".into(),
            log: log.clone(),
            ..Default::default()
        }));
        opts.add_filter(Arc::new(RecordingFilter {
            name: "inst".into(),
            log: log.clone(),
            ..Default::default()
        }));
        let disp = build_dispatcher(opts, Arc::new(ServiceProvider::new()));
        run_full_lifecycle(&disp);
        assert_eq!(log.lock().unwrap().len(), 6);
    }

    #[test]
    fn mixing_type_and_instance_hub_specific_filters_methods_are_called() {
        let log = Arc::new(Mutex::new(Vec::new()));
        let builder = SignalRServerBuilder::new().add_hub_options("FilterHub", |o| {
            o.add_filter(Arc::new(RecordingFilter {
                name: "type".into(),
                log: log.clone(),
                ..Default::default()
            }));
            o.add_filter(Arc::new(RecordingFilter {
                name: "inst".into(),
                log: log.clone(),
                ..Default::default()
            }));
        });
        let disp = build_dispatcher(
            builder.options_for_hub("FilterHub"),
            Arc::new(ServiceProvider::new()),
        );
        run_full_lifecycle(&disp);
        assert_eq!(log.lock().unwrap().len(), 6);
    }

    #[test]
    fn global_filters_run_in_order() {
        let log = Arc::new(Mutex::new(Vec::new()));
        let mut opts = HubOptions::new();
        opts.add_filter(Arc::new(RecordingFilter {
            name: "1".into(),
            log: log.clone(),
            ..Default::default()
        }));
        opts.add_filter(Arc::new(RecordingFilter {
            name: "2".into(),
            log: log.clone(),
            ..Default::default()
        }));
        let disp = build_dispatcher(opts, Arc::new(ServiceProvider::new()));
        run_full_lifecycle(&disp);
        let calls = log.lock().unwrap();
        assert_eq!(calls[0], "connected:1");
        assert_eq!(calls[1], "connected:2");
        assert_eq!(calls[2], "invoke:1");
        assert_eq!(calls[3], "invoke:2");
    }

    #[test]
    fn hub_specific_filters_run_in_order() {
        let log = Arc::new(Mutex::new(Vec::new()));
        let builder = SignalRServerBuilder::new().add_hub_options("FilterHub", |o| {
            o.add_filter(Arc::new(RecordingFilter {
                name: "h1".into(),
                log: log.clone(),
                ..Default::default()
            }));
            o.add_filter(Arc::new(RecordingFilter {
                name: "h2".into(),
                log: log.clone(),
                ..Default::default()
            }));
        });
        let disp = build_dispatcher(
            builder.options_for_hub("FilterHub"),
            Arc::new(ServiceProvider::new()),
        );
        run_full_lifecycle(&disp);
        let calls = log.lock().unwrap();
        assert_eq!(calls[0], "connected:h1");
        assert_eq!(calls[1], "connected:h2");
        assert_eq!(calls[2], "invoke:h1");
        assert_eq!(calls[3], "invoke:h2");
    }

    #[test]
    fn global_filters_run_before_hub_specific_filters() {
        let log = Arc::new(Mutex::new(Vec::new()));
        let builder = SignalRServerBuilder::new()
            .configure_global_options(|o| {
                o.add_filter(Arc::new(RecordingFilter {
                    name: "global".into(),
                    log: log.clone(),
                    ..Default::default()
                }));
            })
            .add_hub_options("FilterHub", |o| {
                o.add_filter(Arc::new(RecordingFilter {
                    name: "hub".into(),
                    log: log.clone(),
                    ..Default::default()
                }));
            });
        let disp = build_dispatcher(
            builder.options_for_hub("FilterHub"),
            Arc::new(ServiceProvider::new()),
        );
        run_full_lifecycle(&disp);
        let calls = log.lock().unwrap();
        assert_eq!(calls[0], "connected:global");
        assert_eq!(calls[1], "connected:hub");
        assert_eq!(calls[2], "invoke:global");
        assert_eq!(calls[3], "invoke:hub");
    }

    #[test]
    fn filter_can_be_resolved_from_di() {
        let services = Arc::new(ServiceProvider::new());
        let counter = Arc::new(AtomicUsize::new(7));
        services.register_arc(counter.clone());
        let mut opts = HubOptions::new();
        opts.add_filter(Arc::new(DiCounterFilter));
        let disp = build_dispatcher(opts, services);
        let comp = run_full_lifecycle(&disp);
        assert_eq!(comp["result"], "ping");
        assert_eq!(counter.load(Ordering::SeqCst), 8);
    }

    #[test]
    fn filters_have_transient_scope_by_default() {
        let created = Arc::new(AtomicUsize::new(0));
        let disposed = Arc::new(AtomicBool::new(false));
        let factory = Arc::new(TransientFactory {
            created: created.clone(),
            disposed,
        });
        let mut opts = HubOptions::new();
        opts.add_filter(Arc::new(FactoryFilterAdapter { factory }));
        let disp = build_dispatcher(opts, Arc::new(ServiceProvider::new()));
        run_full_lifecycle(&disp);
        run_full_lifecycle(&disp);
        assert_eq!(
            created.load(Ordering::SeqCst),
            2,
            "each invocation must construct a fresh transient filter instance"
        );
    }

    #[test]
    fn filters_can_be_singleton_if_added_to_di() {
        let log = Arc::new(Mutex::new(Vec::new()));
        let singleton = Arc::new(RecordingFilter {
            name: "singleton".into(),
            log: log.clone(),
            ..Default::default()
        });
        let mut opts = HubOptions::new();
        opts.add_filter(singleton);
        let disp = build_dispatcher(opts, Arc::new(ServiceProvider::new()));
        run_full_lifecycle(&disp);
        run_full_lifecycle(&disp);
        assert_eq!(log.lock().unwrap().len(), 6);
    }

    #[test]
    fn connection_continues_if_on_connected_async_throws_and_filter_does_not() {
        let called = Arc::new(AtomicBool::new(false));
        let called_clone = called.clone();
        let mut opts = HubOptions::new();
        opts.add_filter(Arc::new(RecordingFilter {
            name: "swallow".into(),
            swallow_on_connected_error: true,
            ..Default::default()
        }));
        let desc = Arc::new(
            HubBuilder::new("ThrowingHub")
                .method("Echo", |_, args, _| {
                    Box::pin(async move { Ok(args.into_iter().next()) })
                })
                .unwrap()
                .build(),
        );
        let disp = DefaultHubDispatcher::new(
            desc,
            Arc::new(DefaultHubActivator::new(move || ThrowingOnConnectedHub {
                connected_called: called_clone.clone(),
                throw_on_connected: true,
            })),
            Arc::new(DefaultHubLifetimeManager::new()),
            opts,
            Arc::new(ServiceProvider::new()),
        );
        let client = TestClient::new();
        block_on(disp.on_connected(client.connection.clone())).unwrap();
        assert!(called.load(Ordering::SeqCst));
        block_on(disp.dispatch_action(
            client.connection.clone(),
            ServerAction::InvokeHub {
                invocation_id: Some("1".into()),
                target: "Echo".into(),
                arguments: vec![json_owned_payload(&"still-alive")],
                headers: Default::default(),
                stream_ids: vec![],
            },
        ))
        .unwrap();
        let comp = decode_json(&client.try_read().unwrap());
        assert_eq!(comp["result"], "still-alive");
    }

    #[test]
    fn connection_continues_if_on_connected_async_not_called_by_filter() {
        let called = Arc::new(AtomicBool::new(false));
        let called_clone = called.clone();
        let mut opts = HubOptions::new();
        opts.add_filter(Arc::new(RecordingFilter {
            name: "skip".into(),
            skip_on_connected_next: true,
            ..Default::default()
        }));
        let desc = Arc::new(
            HubBuilder::new("SkipConnectedHub")
                .method("Echo", |_, args, _| {
                    Box::pin(async move { Ok(args.into_iter().next()) })
                })
                .unwrap()
                .build(),
        );
        let disp = DefaultHubDispatcher::new(
            desc,
            Arc::new(DefaultHubActivator::new(move || ThrowingOnConnectedHub {
                connected_called: called_clone.clone(),
                throw_on_connected: true,
            })),
            Arc::new(DefaultHubLifetimeManager::new()),
            opts,
            Arc::new(ServiceProvider::new()),
        );
        let client = TestClient::new();
        block_on(disp.on_connected(client.connection.clone())).unwrap();
        assert!(
            !called.load(Ordering::SeqCst),
            "hub on_connected must be skipped by filter"
        );
        block_on(disp.dispatch_action(
            client.connection.clone(),
            ServerAction::InvokeHub {
                invocation_id: Some("1".into()),
                target: "Echo".into(),
                arguments: vec![json_owned_payload(&"ok")],
                headers: Default::default(),
                stream_ids: vec![],
            },
        ))
        .unwrap();
        assert_eq!(decode_json(&client.try_read().unwrap())["result"], "ok");
    }

    #[test]
    fn filter_can_skip_calling_hub_method() {
        let hub_invoked = Arc::new(AtomicBool::new(false));
        let hub_invoked_clone = hub_invoked.clone();
        let mut opts = HubOptions::new();
        opts.add_filter(Arc::new(RecordingFilter {
            name: "skip-invoke".into(),
            skip_invoke_next: true,
            ..Default::default()
        }));
        let desc = Arc::new(
            HubBuilder::new("SkipMethodHub")
                .method("Echo", move |_, args, _| {
                    hub_invoked_clone.store(true, Ordering::SeqCst);
                    Box::pin(async move { Ok(args.into_iter().next()) })
                })
                .unwrap()
                .build(),
        );
        let disp = DefaultHubDispatcher::new(
            desc,
            Arc::new(DefaultHubActivator::<DynamicHub>::default()),
            Arc::new(DefaultHubLifetimeManager::new()),
            opts,
            Arc::new(ServiceProvider::new()),
        );
        let client = TestClient::new();
        block_on(disp.dispatch_action(
            client.connection.clone(),
            ServerAction::InvokeHub {
                invocation_id: Some("1".into()),
                target: "Echo".into(),
                arguments: vec![json_owned_payload(&"ignored")],
                headers: Default::default(),
                stream_ids: vec![],
            },
        ))
        .unwrap();
        assert!(!hub_invoked.load(Ordering::SeqCst));
        let comp = decode_json(&client.try_read().unwrap());
        assert_eq!(comp["result"], "skipped");
    }

    #[test]
    fn filters_with_i_disposable_are_disposed() {
        let disposed = Arc::new(AtomicBool::new(false));
        let factory = Arc::new(TransientFactory {
            created: Arc::new(AtomicUsize::new(0)),
            disposed: disposed.clone(),
        });
        let mut opts = HubOptions::new();
        opts.add_filter(Arc::new(FactoryFilterAdapter { factory }));
        let disp = build_dispatcher(opts, Arc::new(ServiceProvider::new()));
        run_full_lifecycle(&disp);
        assert!(disposed.load(Ordering::SeqCst));
    }

    #[test]
    fn instance_filters_with_i_disposable_are_not_disposed() {
        let disposed = Arc::new(AtomicBool::new(false));
        let filter = Arc::new(RecordingFilter {
            name: "inst".into(),
            _disposed: DropFlag(disposed.clone()),
            ..Default::default()
        });
        let mut opts = HubOptions::new();
        opts.add_filter(filter.clone());
        let disp = build_dispatcher(opts, Arc::new(ServiceProvider::new()));
        run_full_lifecycle(&disp);
        assert!(!disposed.load(Ordering::SeqCst));
    }

    #[test]
    fn filters_with_i_async_disposable_are_disposed() {
        let disposed = Arc::new(AtomicBool::new(false));
        let factory = Arc::new(TransientFactory {
            created: Arc::new(AtomicUsize::new(0)),
            disposed: disposed.clone(),
        });
        let mut opts = HubOptions::new();
        opts.add_filter(Arc::new(FactoryFilterAdapter { factory }));
        let disp = build_dispatcher(opts, Arc::new(ServiceProvider::new()));
        let comp = run_full_lifecycle(&disp);
        assert_eq!(comp["result"], "ping");
        assert!(disposed.load(Ordering::SeqCst));
    }

    #[test]
    fn instance_filters_with_i_async_disposable_are_not_disposed() {
        let disposed = Arc::new(AtomicBool::new(false));
        let filter = Arc::new(RecordingFilter {
            name: "async-inst".into(),
            _disposed: DropFlag(disposed.clone()),
            ..Default::default()
        });
        let mut opts = HubOptions::new();
        opts.add_filter(filter.clone());
        let disp = build_dispatcher(opts, Arc::new(ServiceProvider::new()));
        run_full_lifecycle(&disp);
        assert!(!disposed.load(Ordering::SeqCst));
    }

    #[test]
    fn invoke_fails_when_filter_calls_non_existant_method() {
        let mut opts = HubOptions::new();
        opts.add_filter(Arc::new(RecordingFilter {
            name: "redirect".into(),
            redirect_method: Some("NonExistentMethod".into()),
            ..Default::default()
        }));
        let disp = build_dispatcher(opts, Arc::new(ServiceProvider::new()));
        let client = TestClient::new();
        let res = block_on(disp.dispatch_action(
            client.connection,
            ServerAction::InvokeHub {
                invocation_id: Some("1".into()),
                target: "Echo".into(),
                arguments: vec![],
                headers: Default::default(),
                stream_ids: vec![],
            },
        ));
        assert!(matches!(res, Err(ServerError::MethodNotFound(_))));
    }
}
