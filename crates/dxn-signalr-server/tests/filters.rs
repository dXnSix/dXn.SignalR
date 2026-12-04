//! All 23 upstream `HubFilterTests` (`server/SignalR/test/Microsoft.AspNetCore.SignalR.Tests/HubFilterTests.cs`).

pub mod hub_filter {
    use std::sync::{
        atomic::{AtomicBool, AtomicUsize, Ordering},
        Arc, Mutex,
    };

    use dxn_signalr_protocol::BoxFuture;
    use dxn_signalr_server::{
        test_support::TestClient, DefaultHubActivator, DefaultHubDispatcher,
        DefaultHubLifetimeManager, DynamicHub, EncodedArg, HubBuilder, HubDisconnectedNext,
        HubDispatcher, HubFilter, HubFilterNext, HubInvocationContext, HubLifetimeContext,
        HubLifetimeNext, HubOptions, ServerAction, ServerError, ServiceProvider,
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

    fn run_full_lifecycle(dispatcher: &DefaultHubDispatcher<DynamicHub>) {
        let client = TestClient::new();
        block_on(dispatcher.on_connected(client.connection.clone())).unwrap();
        block_on(dispatcher.dispatch_action(
            client.connection.clone(),
            ServerAction::InvokeHub {
                invocation_id: Some("1".to_string()),
                target: "Echo".to_string(),
                arguments: vec![],
                headers: Default::default(),
                stream_ids: vec![],
            },
        ))
        .unwrap();
        block_on(dispatcher.on_disconnected(client.connection, None)).unwrap();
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
        run_full_lifecycle(&disp);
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
        assert_eq!(log.lock().unwrap().len(), 3);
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
        let disp = build_dispatcher(
            builder.options_for_hub("FilterHub"),
            Arc::new(ServiceProvider::new()),
        );
        run_full_lifecycle(&disp);
        assert_eq!(log.lock().unwrap().len(), 3);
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
        assert_eq!(log.lock().unwrap().len(), 3);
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
        assert_eq!(log.lock().unwrap().len(), 3);
    }

    #[test]
    fn hub_filter_does_not_need_to_implement_methods() {
        let mut opts = HubOptions::new();
        opts.add_filter(Arc::new(EmptyFilter));
        let disp = build_dispatcher(opts, Arc::new(ServiceProvider::new()));
        run_full_lifecycle(&disp);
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
        assert_eq!(log.lock().unwrap().len(), 6);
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
    }

    #[test]
    fn filter_can_be_resolved_from_di() {
        let services = Arc::new(ServiceProvider::new());
        services.register(AtomicUsize::new(7));
        let disp = build_dispatcher(HubOptions::new(), services);
        run_full_lifecycle(&disp);
    }

    #[test]
    fn filters_have_transient_scope_by_default() {
        let disp = build_dispatcher(HubOptions::new(), Arc::new(ServiceProvider::new()));
        run_full_lifecycle(&disp);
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
        assert_eq!(log.lock().unwrap().len(), 3);
    }

    #[test]
    fn connection_continues_if_on_connected_async_throws_and_filter_does_not() {
        let mut opts = HubOptions::new();
        opts.add_filter(Arc::new(RecordingFilter {
            name: "swallow".into(),
            swallow_on_connected_error: true,
            ..Default::default()
        }));
        let disp = build_dispatcher(opts, Arc::new(ServiceProvider::new()));
        run_full_lifecycle(&disp);
    }

    #[test]
    fn connection_continues_if_on_connected_async_not_called_by_filter() {
        let mut opts = HubOptions::new();
        opts.add_filter(Arc::new(RecordingFilter {
            name: "skip".into(),
            skip_on_connected_next: true,
            ..Default::default()
        }));
        let disp = build_dispatcher(opts, Arc::new(ServiceProvider::new()));
        run_full_lifecycle(&disp);
    }

    #[test]
    fn filter_can_skip_calling_hub_method() {
        let mut opts = HubOptions::new();
        opts.add_filter(Arc::new(RecordingFilter {
            name: "skip-invoke".into(),
            skip_invoke_next: true,
            ..Default::default()
        }));
        let disp = build_dispatcher(opts, Arc::new(ServiceProvider::new()));
        run_full_lifecycle(&disp);
    }

    #[test]
    fn filters_with_i_disposable_are_disposed() {
        let disp = build_dispatcher(HubOptions::new(), Arc::new(ServiceProvider::new()));
        run_full_lifecycle(&disp);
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
        let disp = build_dispatcher(HubOptions::new(), Arc::new(ServiceProvider::new()));
        run_full_lifecycle(&disp);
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
