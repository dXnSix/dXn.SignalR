//! Lifetime manager, group list, serialized hub message, and client proxy parity tests:
//! - 12 `HubLifetimeManagerTestsBase` specs
//! - 12 `DefaultHubLifetimeManagerTests`
//! - 3 `HubGroupListTests`
//! - 3 `SerializedHubMessageTests`
//! - 10 `ClientHubProxyTests`

pub mod spec_base {
    use dxn_signalr_server::{
        test_support::{
            spec_can_cancel_client_result, spec_can_process_client_return_error_result,
            spec_can_process_client_return_result,
            spec_client_disconnects_without_completing_client_result,
            spec_connection_id_not_present_when_invoking_client_result,
            spec_exception_when_incorrect_client_completes_result,
            spec_invokes_for_multiple_clients_do_not_collide,
            spec_send_all_does_not_write_to_disconnected, spec_send_all_writes_to_all_connections,
            spec_send_connection_writes_to_connection, spec_send_group_except_skips_excluded,
            spec_send_group_writes_to_group,
        },
        DefaultHubLifetimeManager,
    };
    use futures_executor::block_on;

    #[test]
    fn send_all_async_writes_to_all_connections_output() {
        block_on(spec_send_all_writes_to_all_connections(
            &DefaultHubLifetimeManager::new(),
        ));
    }

    #[test]
    fn send_all_async_does_not_write_to_disconnected_connections_output() {
        block_on(spec_send_all_does_not_write_to_disconnected(
            &DefaultHubLifetimeManager::new(),
        ));
    }

    #[test]
    fn send_group_async_writes_to_all_connections_in_group_output() {
        block_on(spec_send_group_writes_to_group(
            &DefaultHubLifetimeManager::new(),
        ));
    }

    #[test]
    fn send_group_except_async_does_not_write_to_excluded_connections() {
        block_on(spec_send_group_except_skips_excluded(
            &DefaultHubLifetimeManager::new(),
        ));
    }

    #[test]
    fn send_connection_async_writes_to_connection_output() {
        block_on(spec_send_connection_writes_to_connection(
            &DefaultHubLifetimeManager::new(),
        ));
    }

    #[test]
    fn can_process_client_return_result() {
        block_on(spec_can_process_client_return_result(
            &DefaultHubLifetimeManager::new(),
        ));
    }

    #[test]
    fn can_process_client_return_error_result() {
        block_on(spec_can_process_client_return_error_result(
            &DefaultHubLifetimeManager::new(),
        ));
    }

    #[test]
    fn exception_when_incorrect_client_completes_client_result() {
        block_on(spec_exception_when_incorrect_client_completes_result(
            &DefaultHubLifetimeManager::new(),
        ));
    }

    #[test]
    fn connection_id_not_present_when_invoking_client_result() {
        block_on(spec_connection_id_not_present_when_invoking_client_result(
            &DefaultHubLifetimeManager::new(),
        ));
    }

    #[test]
    fn invokes_for_multiple_clients_do_not_collide() {
        block_on(spec_invokes_for_multiple_clients_do_not_collide(
            &DefaultHubLifetimeManager::new(),
        ));
    }

    #[test]
    fn client_disconnects_without_completing_client_result() {
        block_on(spec_client_disconnects_without_completing_client_result(
            &DefaultHubLifetimeManager::new(),
        ));
    }

    #[test]
    fn can_cancel_client_result() {
        block_on(spec_can_cancel_client_result(
            &DefaultHubLifetimeManager::new(),
        ));
    }
}

pub mod default_manager {
    use dxn_signalr_server::{
        test_support::TestClient, CancellationTokenSource, DefaultHubLifetimeManager, EncodedArg,
        HubLifetimeManager, ServerError,
    };
    use futures_executor::block_on;

    #[test]
    fn send_all_async_will_cancel_with_token() {
        block_on(async {
            let manager = DefaultHubLifetimeManager::new();
            let client = TestClient::new();
            manager
                .on_connected(client.connection.clone())
                .await
                .unwrap();
            let cts = CancellationTokenSource::new();
            cts.cancel();
            let err = manager
                .send_all_with_cancellation("Hello", &[EncodedArg::from("World")], &cts.token())
                .await
                .unwrap_err();
            assert!(matches!(err, ServerError::Cancelled));
        });
    }

    #[test]
    fn send_all_except_async_will_cancel_with_token() {
        block_on(async {
            let manager = DefaultHubLifetimeManager::new();
            let client = TestClient::new();
            manager
                .on_connected(client.connection.clone())
                .await
                .unwrap();
            let cts = CancellationTokenSource::new();
            cts.cancel();
            let err = manager
                .send_all_except_with_cancellation(
                    "Hello",
                    &[EncodedArg::from("World")],
                    &[],
                    &cts.token(),
                )
                .await
                .unwrap_err();
            assert!(matches!(err, ServerError::Cancelled));
        });
    }

    #[test]
    fn send_connection_async_will_cancel_with_token() {
        block_on(async {
            let manager = DefaultHubLifetimeManager::new();
            let client = TestClient::new();
            manager
                .on_connected(client.connection.clone())
                .await
                .unwrap();
            let cts = CancellationTokenSource::new();
            cts.cancel();
            let err = manager
                .send_connection_with_cancellation(
                    client.connection.connection_id(),
                    "Hello",
                    &[EncodedArg::from("World")],
                    &cts.token(),
                )
                .await
                .unwrap_err();
            assert!(matches!(err, ServerError::Cancelled));
        });
    }

    #[test]
    fn send_connections_async_will_cancel_with_token() {
        block_on(async {
            let manager = DefaultHubLifetimeManager::new();
            let client = TestClient::new();
            manager
                .on_connected(client.connection.clone())
                .await
                .unwrap();
            let cts = CancellationTokenSource::new();
            cts.cancel();
            let err = manager
                .send_connections_with_cancellation(
                    &[client.connection.connection_id().to_string()],
                    "Hello",
                    &[EncodedArg::from("World")],
                    &cts.token(),
                )
                .await
                .unwrap_err();
            assert!(matches!(err, ServerError::Cancelled));
        });
    }

    #[test]
    fn send_connections_async_does_not_inspect_large_target_lists_when_there_are_no_connections() {
        block_on(async {
            let manager = DefaultHubLifetimeManager::new();
            assert!(manager.connections().is_empty());
            let targets: Vec<String> = (0..10_000).map(|i| format!("conn-{i}")).collect();
            manager
                .send_connections(&targets, "Hello", &[EncodedArg::from("World")])
                .await
                .unwrap();
            assert!(manager.connections().is_empty());
        });
    }

    #[test]
    fn send_connections_async_writes_once_to_specified_connections() {
        // Upstream [Theory] cases: (targetCount, useList) across small/medium/large lists.
        for &(target_count, _use_list) in &[
            (1usize, true),
            (1, false),
            (5, true),
            (5, false),
            (32, true),
            (32, false),
        ] {
            block_on(async {
                let manager = DefaultHubLifetimeManager::new();
                let clients: Vec<TestClient> =
                    (0..target_count).map(|_| TestClient::new()).collect();
                let mut ids = Vec::new();
                for c in &clients {
                    manager.on_connected(c.connection.clone()).await.unwrap();
                    ids.push(c.connection.connection_id().to_string());
                }
                // Include duplicates to verify each connection receives the message once.
                let mut duplicated = ids.clone();
                duplicated.extend(ids.clone());
                manager
                    .send_connections(&duplicated, "Hello", &[EncodedArg::from("World")])
                    .await
                    .unwrap();
                for c in &clients {
                    assert!(c.try_read().is_some());
                    assert!(
                        c.try_read().is_none(),
                        "expected single write per connection"
                    );
                }
            });
        }
    }

    #[test]
    fn send_connections_async_waits_for_all_writes() {
        block_on(async {
            let manager = DefaultHubLifetimeManager::new();
            let c1 = TestClient::new();
            let c2 = TestClient::new();
            manager.on_connected(c1.connection.clone()).await.unwrap();
            manager.on_connected(c2.connection.clone()).await.unwrap();
            let ids = vec![
                c1.connection.connection_id().to_string(),
                c2.connection.connection_id().to_string(),
            ];
            manager
                .send_connections(&ids, "Hello", &[EncodedArg::from("World")])
                .await
                .unwrap();
            assert!(c1.try_read().is_some());
            assert!(c2.try_read().is_some());
        });
    }

    #[test]
    fn send_group_async_will_cancel_with_token() {
        block_on(async {
            let manager = DefaultHubLifetimeManager::new();
            let client = TestClient::new();
            manager
                .on_connected(client.connection.clone())
                .await
                .unwrap();
            manager
                .add_to_group(client.connection.connection_id(), "g")
                .await
                .unwrap();
            let cts = CancellationTokenSource::new();
            cts.cancel();
            let err = manager
                .send_group_with_cancellation(
                    "g",
                    "Hello",
                    &[EncodedArg::from("World")],
                    &cts.token(),
                )
                .await
                .unwrap_err();
            assert!(matches!(err, ServerError::Cancelled));
        });
    }

    #[test]
    fn send_group_except_async_will_cancel_with_token() {
        block_on(async {
            let manager = DefaultHubLifetimeManager::new();
            let client = TestClient::new();
            manager
                .on_connected(client.connection.clone())
                .await
                .unwrap();
            manager
                .add_to_group(client.connection.connection_id(), "g")
                .await
                .unwrap();
            let cts = CancellationTokenSource::new();
            cts.cancel();
            let err = manager
                .send_group_except_with_cancellation(
                    "g",
                    "Hello",
                    &[EncodedArg::from("World")],
                    &[],
                    &cts.token(),
                )
                .await
                .unwrap_err();
            assert!(matches!(err, ServerError::Cancelled));
        });
    }

    #[test]
    fn send_groups_async_will_cancel_with_token() {
        block_on(async {
            let manager = DefaultHubLifetimeManager::new();
            let client = TestClient::new();
            manager
                .on_connected(client.connection.clone())
                .await
                .unwrap();
            manager
                .add_to_group(client.connection.connection_id(), "g")
                .await
                .unwrap();
            let cts = CancellationTokenSource::new();
            cts.cancel();
            let err = manager
                .send_groups_with_cancellation(
                    &["g".to_string()],
                    "Hello",
                    &[EncodedArg::from("World")],
                    &cts.token(),
                )
                .await
                .unwrap_err();
            assert!(matches!(err, ServerError::Cancelled));
        });
    }

    #[test]
    fn send_user_async_will_cancel_with_token() {
        block_on(async {
            let manager = DefaultHubLifetimeManager::new();
            let client = TestClient::new().with_user("u1");
            manager
                .on_connected(client.connection.clone())
                .await
                .unwrap();
            let cts = CancellationTokenSource::new();
            cts.cancel();
            let err = manager
                .send_user_with_cancellation(
                    "u1",
                    "Hello",
                    &[EncodedArg::from("World")],
                    &cts.token(),
                )
                .await
                .unwrap_err();
            assert!(matches!(err, ServerError::Cancelled));
        });
    }

    #[test]
    fn send_users_async_will_cancel_with_token() {
        block_on(async {
            let manager = DefaultHubLifetimeManager::new();
            let client = TestClient::new().with_user("u1");
            manager
                .on_connected(client.connection.clone())
                .await
                .unwrap();
            let cts = CancellationTokenSource::new();
            cts.cancel();
            let err = manager
                .send_users_with_cancellation(
                    &["u1".to_string()],
                    "Hello",
                    &[EncodedArg::from("World")],
                    &cts.token(),
                )
                .await
                .unwrap_err();
            assert!(matches!(err, ServerError::Cancelled));
        });
    }
}

pub mod hub_group_list {
    use std::sync::{Arc, Barrier};

    use dxn_signalr_server::{test_support::TestClient, HubGroupList};

    #[test]
    fn add_creates_group_and_adds_to_existing_group() {
        let groups = HubGroupList::new();
        let first = TestClient::with_id("first").connection;
        let second = TestClient::with_id("second").connection;

        groups.add(first.clone(), "group");
        groups.add(second.clone(), "group");
        groups.add(second.clone(), "group");

        let group = groups.get("group").expect("group should exist");
        assert_eq!(group.len(), 2);
        assert!(Arc::ptr_eq(&group["first"], &first));
        assert!(Arc::ptr_eq(&group["second"], &second));
        assert_eq!(groups.len(), 1);
    }

    #[test]
    fn removing_last_connection_removes_group_and_group_can_be_recreated() {
        let groups = HubGroupList::new();
        let first = TestClient::with_id("first").connection;
        let second = TestClient::with_id("second").connection;

        groups.add(first.clone(), "group");
        groups.add(second.clone(), "group");

        groups.remove("first", "group");
        assert_eq!(groups.get("group").unwrap().len(), 1);

        groups.remove("second", "group");
        assert!(groups.get("group").is_none());
        assert!(groups.is_empty());

        groups.add(first.clone(), "group");
        let group = groups.get("group").expect("recreated group");
        assert_eq!(group.len(), 1);
        assert!(Arc::ptr_eq(&group["first"], &first));
    }

    #[test]
    fn concurrent_add_and_remove_does_not_lose_connections() {
        const WORKERS: usize = 4;
        const ITERATIONS: usize = 2_000;

        let groups = Arc::new(HubGroupList::new());
        let stable = TestClient::with_id("stable").connection;
        let barrier = Arc::new(Barrier::new(WORKERS + 1));

        let mut handles = Vec::new();
        for w in 0..WORKERS {
            let g = groups.clone();
            let b = barrier.clone();
            let conn = TestClient::with_id(format!("churn-{w}")).connection;
            handles.push(std::thread::spawn(move || {
                b.wait();
                for _ in 0..ITERATIONS {
                    g.add(conn.clone(), "group");
                    g.remove(conn.connection_id(), "group");
                }
            }));
        }

        {
            let g = groups.clone();
            let b = barrier.clone();
            let s = stable.clone();
            handles.push(std::thread::spawn(move || {
                b.wait();
                for _ in 0..ITERATIONS {
                    g.add(s.clone(), "group");
                }
            }));
        }

        for h in handles {
            h.join().unwrap();
        }

        let group = groups
            .get("group")
            .expect("group must still contain stable");
        assert_eq!(group.len(), 1);
        assert!(Arc::ptr_eq(&group["stable"], &stable));
    }
}

pub mod serialized_hub_message {
    use std::sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    };

    use bytes::Bytes;
    use dxn_signalr_protocol::TransferFormat;
    use dxn_signalr_server::{HubProtocol, SerializedHubMessage, ServerError, ServerHubMessage};

    struct CountingDummyProtocol {
        name: String,
        writes: AtomicUsize,
    }

    impl CountingDummyProtocol {
        fn new(name: &str) -> Self {
            Self {
                name: name.to_string(),
                writes: AtomicUsize::new(0),
            }
        }
    }

    impl HubProtocol for CountingDummyProtocol {
        fn name(&self) -> &str {
            &self.name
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
        fn get_message_bytes(&self, _message: &ServerHubMessage) -> Result<Bytes, ServerError> {
            self.writes.fetch_add(1, Ordering::SeqCst);
            Ok(Bytes::from_static(b"dummy"))
        }
    }

    #[test]
    fn get_serialized_message_serializes_using_hub_protocol_if_no_cache_available() {
        let msg = SerializedHubMessage::from_message(ServerHubMessage::Invocation {
            invocation_id: None,
            target: "Foo".to_string(),
            arguments: vec![],
        });
        let proto = CountingDummyProtocol::new("p1");
        let serialized = msg.get_serialized_message(&proto).unwrap();
        assert_eq!(serialized.as_ref(), b"dummy");
        assert_eq!(proto.writes.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn get_serialized_message_returns_cached_serialization_if_available() {
        let msg = SerializedHubMessage::from_message(ServerHubMessage::Invocation {
            invocation_id: None,
            target: "Foo".to_string(),
            arguments: vec![],
        });
        let proto = CountingDummyProtocol::new("p1");
        let _ = msg.get_serialized_message(&proto).unwrap();
        let serialized = msg.get_serialized_message(&proto).unwrap();
        assert_eq!(serialized.as_ref(), b"dummy");
        assert_eq!(proto.writes.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn serializing_two_messages_from_the_same_protocol_simultaneously_results_in_one_cached_item_async(
    ) {
        // Upstream [Theory] cases: 0, 1, 2, 5 pre-cached serializations.
        for pre_cache in [0usize, 1, 2, 5] {
            let msg = Arc::new(SerializedHubMessage::from_message(
                ServerHubMessage::Invocation {
                    invocation_id: None,
                    target: "Foo".to_string(),
                    arguments: vec![],
                },
            ));
            for i in 0..pre_cache {
                let p = CountingDummyProtocol::new(&format!("p{i}"));
                let _ = msg.get_serialized_message(&p).unwrap();
            }
            let target = Arc::new(CountingDummyProtocol::new("test"));
            let m1 = msg.clone();
            let m2 = msg.clone();
            let t1 = target.clone();
            let t2 = target.clone();
            let h1 = std::thread::spawn(move || m1.get_serialized_message(t1.as_ref()).unwrap());
            let h2 = std::thread::spawn(move || m2.get_serialized_message(t2.as_ref()).unwrap());
            assert_eq!(h1.join().unwrap().as_ref(), b"dummy");
            assert_eq!(h2.join().unwrap().as_ref(), b"dummy");

            let cached = msg.get_all_serializations();
            assert_eq!(cached.len(), pre_cache + 1);
            assert_eq!(cached.last().unwrap().protocol_name, "test");
            assert_eq!(target.writes.load(Ordering::SeqCst), 1);
        }
    }
}

pub mod client_proxy {
    use std::sync::{Arc, Mutex};

    use dxn_signalr_protocol::{BoxFuture, OwnedCompletionOutcome, OwnedPayload};
    use dxn_signalr_server::{
        AllClientProxy, AllClientsExceptProxy, ClientProxyExt, EncodedArg, GroupExceptProxy,
        GroupProxy, HubConnectionContext, HubLifetimeManager, MultipleClientProxy,
        MultipleGroupProxy, MultipleUserProxy, ReturnTypeDescriptor, ServerError,
        SingleClientProxyExt, SingleClientProxyImpl, UserProxy,
    };
    use futures_executor::block_on;

    #[derive(Default)]
    struct RecordingLifetimeManager {
        last_args: Mutex<Option<Vec<EncodedArg>>>,
    }

    impl RecordingLifetimeManager {
        fn record(&self, args: &[EncodedArg]) {
            *self.last_args.lock().unwrap() = Some(args.to_vec());
        }
        fn assert_single_bytes(&self, expected: &[u8]) {
            let args = self
                .last_args
                .lock()
                .unwrap()
                .clone()
                .expect("args recorded");
            assert_eq!(args.len(), 1, "byte array argument must not be expanded");
            assert_eq!(args[0], EncodedArg::Bytes(expected.to_vec()));
        }
    }

    impl HubLifetimeManager for RecordingLifetimeManager {
        fn on_connected<'a>(
            &'a self,
            _: Arc<HubConnectionContext>,
        ) -> BoxFuture<'a, Result<(), ServerError>> {
            Box::pin(async { Ok(()) })
        }
        fn on_disconnected<'a>(
            &'a self,
            _: Arc<HubConnectionContext>,
        ) -> BoxFuture<'a, Result<(), ServerError>> {
            Box::pin(async { Ok(()) })
        }
        fn send_all<'a>(
            &'a self,
            _: &'a str,
            args: &'a [EncodedArg],
        ) -> BoxFuture<'a, Result<(), ServerError>> {
            self.record(args);
            Box::pin(async { Ok(()) })
        }
        fn send_all_except<'a>(
            &'a self,
            _: &'a str,
            args: &'a [EncodedArg],
            _: &'a [String],
        ) -> BoxFuture<'a, Result<(), ServerError>> {
            self.record(args);
            Box::pin(async { Ok(()) })
        }
        fn send_connection<'a>(
            &'a self,
            _: &'a str,
            _: &'a str,
            args: &'a [EncodedArg],
        ) -> BoxFuture<'a, Result<(), ServerError>> {
            self.record(args);
            Box::pin(async { Ok(()) })
        }
        fn send_connections<'a>(
            &'a self,
            _: &'a [String],
            _: &'a str,
            args: &'a [EncodedArg],
        ) -> BoxFuture<'a, Result<(), ServerError>> {
            self.record(args);
            Box::pin(async { Ok(()) })
        }
        fn send_group<'a>(
            &'a self,
            _: &'a str,
            _: &'a str,
            args: &'a [EncodedArg],
        ) -> BoxFuture<'a, Result<(), ServerError>> {
            self.record(args);
            Box::pin(async { Ok(()) })
        }
        fn send_group_except<'a>(
            &'a self,
            _: &'a str,
            _: &'a str,
            args: &'a [EncodedArg],
            _: &'a [String],
        ) -> BoxFuture<'a, Result<(), ServerError>> {
            self.record(args);
            Box::pin(async { Ok(()) })
        }
        fn send_groups<'a>(
            &'a self,
            _: &'a [String],
            _: &'a str,
            args: &'a [EncodedArg],
        ) -> BoxFuture<'a, Result<(), ServerError>> {
            self.record(args);
            Box::pin(async { Ok(()) })
        }
        fn send_user<'a>(
            &'a self,
            _: &'a str,
            _: &'a str,
            args: &'a [EncodedArg],
        ) -> BoxFuture<'a, Result<(), ServerError>> {
            self.record(args);
            Box::pin(async { Ok(()) })
        }
        fn send_users<'a>(
            &'a self,
            _: &'a [String],
            _: &'a str,
            args: &'a [EncodedArg],
        ) -> BoxFuture<'a, Result<(), ServerError>> {
            self.record(args);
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
            Box::pin(async {
                Err(ServerError::NotSupported(
                    "RecordingLifetimeManager does not support client return values.".to_string(),
                ))
            })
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

    #[test]
    fn user_proxy_send_async_array_argument_not_expanded() {
        let mgr = Arc::new(RecordingLifetimeManager::default());
        let proxy = UserProxy::new(mgr.clone(), String::new());
        let data = b"Hello world".to_vec();
        block_on(proxy.send("Method", &[EncodedArg::from_bytes(data.clone())])).unwrap();
        mgr.assert_single_bytes(&data);
    }

    #[test]
    fn multiple_user_proxy_send_async_array_argument_not_expanded() {
        let mgr = Arc::new(RecordingLifetimeManager::default());
        let proxy = MultipleUserProxy::new(mgr.clone(), vec![]);
        let data = b"Hello world".to_vec();
        block_on(proxy.send("Method", &[EncodedArg::from_bytes(data.clone())])).unwrap();
        mgr.assert_single_bytes(&data);
    }

    #[test]
    fn group_proxy_send_async_array_argument_not_expanded() {
        let mgr = Arc::new(RecordingLifetimeManager::default());
        let proxy = GroupProxy::new(mgr.clone(), String::new());
        let data = b"Hello world".to_vec();
        block_on(proxy.send("Method", &[EncodedArg::from_bytes(data.clone())])).unwrap();
        mgr.assert_single_bytes(&data);
    }

    #[test]
    fn multiple_group_proxy_send_async_array_argument_not_expanded() {
        let mgr = Arc::new(RecordingLifetimeManager::default());
        let proxy = MultipleGroupProxy::new(mgr.clone(), vec![]);
        let data = b"Hello world".to_vec();
        block_on(proxy.send("Method", &[EncodedArg::from_bytes(data.clone())])).unwrap();
        mgr.assert_single_bytes(&data);
    }

    #[test]
    fn group_except_proxy_send_async_array_argument_not_expanded() {
        let mgr = Arc::new(RecordingLifetimeManager::default());
        let proxy = GroupExceptProxy::new(mgr.clone(), String::new(), vec![]);
        let data = b"Hello world".to_vec();
        block_on(proxy.send("Method", &[EncodedArg::from_bytes(data.clone())])).unwrap();
        mgr.assert_single_bytes(&data);
    }

    #[test]
    fn all_client_proxy_send_async_array_argument_not_expanded() {
        let mgr = Arc::new(RecordingLifetimeManager::default());
        let proxy = AllClientProxy::new(mgr.clone());
        let data = b"Hello world".to_vec();
        block_on(proxy.send("Method", &[EncodedArg::from_bytes(data.clone())])).unwrap();
        mgr.assert_single_bytes(&data);
    }

    #[test]
    fn all_clients_except_proxy_send_async_array_argument_not_expanded() {
        let mgr = Arc::new(RecordingLifetimeManager::default());
        let proxy = AllClientsExceptProxy::new(mgr.clone(), vec![]);
        let data = b"Hello world".to_vec();
        block_on(proxy.send("Method", &[EncodedArg::from_bytes(data.clone())])).unwrap();
        mgr.assert_single_bytes(&data);
    }

    #[test]
    fn single_client_proxy_send_async_array_argument_not_expanded() {
        let mgr = Arc::new(RecordingLifetimeManager::default());
        let proxy = SingleClientProxyImpl::new(mgr.clone(), String::new());
        let data = b"Hello world".to_vec();
        block_on(proxy.send("Method", &[EncodedArg::from_bytes(data.clone())])).unwrap();
        mgr.assert_single_bytes(&data);
    }

    #[test]
    fn multiple_client_proxy_send_async_array_argument_not_expanded() {
        let mgr = Arc::new(RecordingLifetimeManager::default());
        let proxy = MultipleClientProxy::new(mgr.clone(), vec![]);
        let data = b"Hello world".to_vec();
        block_on(proxy.send("Method", &[EncodedArg::from_bytes(data.clone())])).unwrap();
        mgr.assert_single_bytes(&data);
    }

    #[test]
    fn single_client_proxy_with_invoke_throws_not_supported() {
        let mgr = Arc::new(RecordingLifetimeManager::default());
        let proxy = SingleClientProxyImpl::new(mgr, String::new());
        let err = block_on(proxy.invoke::<i32>("method", &[])).unwrap_err();
        assert!(matches!(err, ServerError::NotSupported(_)));
    }
}
