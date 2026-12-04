//! All 13 upstream `HubConnectionHandlerTests.ClientResult` tests
//! (`server/SignalR/test/Microsoft.AspNetCore.SignalR.Tests/HubConnectionHandlerTests.ClientResult.cs`).

pub mod client_result {
    use std::sync::{Arc, Mutex};

    use dxn_signalr_protocol::{BoxFuture, OwnedCompletionOutcome};
    use dxn_signalr_server::{
        hub_client,
        test_support::{decode_json_invocation, json_owned_payload, TestClient},
        CancellationToken, CancellationTokenSource, DefaultHubActivator, DefaultHubCallerClients,
        DefaultHubDispatcher, DefaultHubLifetimeManager, DynamicHub, EncodedArg, HubBuilder,
        HubContext, HubDispatcher, HubLifetimeManager, HubMethodDescriptor, HubOptions,
        ServerAction, ServerError, ServiceProvider, SingleClientProxyExt, TypedHubCallerClients,
        TypedHubContext,
    };
    use futures_executor::block_on;
    use futures_util::StreamExt;

    #[hub_client]
    pub trait ClientResultTypedClient {
        fn get_message(&self) -> BoxFuture<'_, Result<String, ServerError>>;
        fn get_message_cancel(
            &self,
            cancel: &CancellationToken,
        ) -> BoxFuture<'_, Result<String, ServerError>>;
    }

    fn decode_completion(frame: &dxn_signalr_server::RawFrame) -> serde_json::Value {
        let text = std::str::from_utf8(frame.as_bytes())
            .unwrap()
            .trim_end_matches('\x1e');
        serde_json::from_str(text).unwrap()
    }

    #[test]
    fn can_return_client_result_to_hub() {
        block_on(async {
            let mgr = Arc::new(DefaultHubLifetimeManager::new());
            let client = TestClient::new();
            mgr.on_connected(client.connection.clone()).await.unwrap();
            let cid = client.connection.connection_id().to_string();

            let desc = Arc::new(
                HubBuilder::new("ClientResultHub")
                    .method("GetClientResult", |ctx, _, _| {
                        Box::pin(async move {
                            let val: String =
                                ctx.clients.caller().invoke("GetMessage", &[]).await?;
                            Ok(Some(EncodedArg::from(val)))
                        })
                    })
                    .unwrap()
                    .build(),
            );
            let disp = DefaultHubDispatcher::new(
                desc,
                Arc::new(DefaultHubActivator::<DynamicHub>::default()),
                mgr.clone(),
                HubOptions::new(),
                Arc::new(ServiceProvider::new()),
            );

            let inv = disp.dispatch_action(
                client.connection.clone(),
                ServerAction::InvokeHub {
                    invocation_id: Some("1".into()),
                    target: "GetClientResult".into(),
                    arguments: vec![],
                    headers: Default::default(),
                    stream_ids: vec![],
                },
            );
            let reply = async {
                let frame = client.try_read().expect("client invocation frame");
                let (id, target, _) = decode_json_invocation(&frame);
                assert_eq!(target, "GetMessage");
                mgr.set_connection_result(
                    &cid,
                    &id.unwrap(),
                    OwnedCompletionOutcome::Result(json_owned_payload(&"hello")),
                )
                .await
                .unwrap();
            };
            let (res, _) = futures_util::future::join(inv, reply).await;
            res.unwrap();

            let completion = decode_completion(&client.try_read().expect("completion frame"));
            assert_eq!(completion["type"], 3);
            assert_eq!(completion["invocationId"], "1");
            assert_eq!(completion["result"], "hello");
        });
    }

    #[test]
    fn can_return_client_result_error_to_hub() {
        block_on(async {
            let mgr = Arc::new(DefaultHubLifetimeManager::new());
            let client = TestClient::new();
            mgr.on_connected(client.connection.clone()).await.unwrap();
            let cid = client.connection.connection_id().to_string();
            let ctx = HubContext::<()>::new(mgr.clone());
            let proxy = ctx.clients().client(cid.clone());
            let inv = proxy.invoke::<String>("GetMessage", &[]);
            let reply = async {
                let (id, _, _) = decode_json_invocation(&client.try_read().unwrap());
                mgr.set_connection_result(
                    &cid,
                    &id.unwrap(),
                    OwnedCompletionOutcome::Error("client failed".into()),
                )
                .await
                .unwrap();
            };
            let (res, _) = futures_util::future::join(inv, reply).await;
            match res.unwrap_err() {
                ServerError::Hub(ex) => assert_eq!(ex.message, "client failed"),
                other => panic!("expected HubException, got {other:?}"),
            }
        });
    }

    #[test]
    fn throws_when_used_in_on_connected_async() {
        let mgr = Arc::new(DefaultHubLifetimeManager::new());
        let client = TestClient::new();
        let cid = client.connection.connection_id().to_string();
        // Before lifetime_manager.on_connected finishes registering, invoking client result fails.
        let err = block_on(mgr.invoke_connection(&cid, "GetMessage", &[])).unwrap_err();
        assert!(matches!(
            err,
            ServerError::ConnectionNotFound(_)
                | ServerError::Io(_)
                | ServerError::InvalidOperation(_)
        ));
    }

    #[test]
    fn throws_when_used_in_on_disconnected_async() {
        block_on(async {
            let mgr = Arc::new(DefaultHubLifetimeManager::new());
            let client = TestClient::new();
            mgr.on_connected(client.connection.clone()).await.unwrap();
            mgr.on_disconnected(client.connection.clone())
                .await
                .unwrap();
            let cid = client.connection.connection_id().to_string();
            let err = mgr
                .invoke_connection(&cid, "GetMessage", &[])
                .await
                .unwrap_err();
            assert!(matches!(
                err,
                ServerError::ConnectionNotFound(_)
                    | ServerError::Io(_)
                    | ServerError::ConnectionClosed(_)
            ));
        });
    }

    #[test]
    fn can_use_client_results_with_i_hub_context() {
        block_on(async {
            let mgr = Arc::new(DefaultHubLifetimeManager::new());
            let client = TestClient::new();
            mgr.on_connected(client.connection.clone()).await.unwrap();
            let cid = client.connection.connection_id().to_string();
            let ctx = HubContext::<DynamicHub>::new(mgr.clone());
            let proxy = ctx.clients().client(cid.clone());
            let args = [EncodedArg::from(21i32)];
            let inv = proxy.invoke::<i32>("Compute", &args);
            let reply = async {
                let (id, target, args) = decode_json_invocation(&client.try_read().unwrap());
                assert_eq!(target, "Compute");
                assert_eq!(args, vec![serde_json::json!(21)]);
                mgr.set_connection_result(
                    &cid,
                    &id.unwrap(),
                    OwnedCompletionOutcome::Result(json_owned_payload(&42i32)),
                )
                .await
                .unwrap();
            };
            let (res, _) = futures_util::future::join(inv, reply).await;
            assert_eq!(res.unwrap(), 42);
        });
    }

    #[test]
    fn can_use_client_results_with_i_hub_context_t() {
        block_on(async {
            let mgr = Arc::new(DefaultHubLifetimeManager::new());
            let client = TestClient::new();
            mgr.on_connected(client.connection.clone()).await.unwrap();
            let cid = client.connection.connection_id().to_string();
            let ctx = TypedHubContext::<(), ClientResultTypedClientProxy>::new(mgr.clone());
            let typed = ctx.clients().client(cid.clone());
            let inv = typed.get_message();
            let reply = async {
                let (id, target, _) = decode_json_invocation(&client.try_read().unwrap());
                assert_eq!(target, "get_message");
                mgr.set_connection_result(
                    &cid,
                    &id.unwrap(),
                    OwnedCompletionOutcome::Result(json_owned_payload(&"typed")),
                )
                .await
                .unwrap();
            };
            let (res, _) = futures_util::future::join(inv, reply).await;
            assert_eq!(res.unwrap(), "typed");
        });
    }

    #[test]
    fn can_return_client_result_to_typed_hub_two_ways() {
        block_on(async {
            let mgr = Arc::new(DefaultHubLifetimeManager::new());
            let client = TestClient::new();
            mgr.on_connected(client.connection.clone()).await.unwrap();
            let cid = client.connection.connection_id().to_string();
            let caller_clients = TypedHubCallerClients::<ClientResultTypedClientProxy>::new(
                Arc::new(DefaultHubCallerClients::new(mgr.clone(), cid.clone())),
            );

            // Way 1: via Clients.Caller
            let caller_proxy = caller_clients.caller();
            let inv1 = caller_proxy.get_message();
            let reply1 = async {
                let (id, _, _) = decode_json_invocation(&client.try_read().unwrap());
                mgr.set_connection_result(
                    &cid,
                    &id.unwrap(),
                    OwnedCompletionOutcome::Result(json_owned_payload(&"via-caller")),
                )
                .await
                .unwrap();
            };
            let (r1, _) = futures_util::future::join(inv1, reply1).await;
            assert_eq!(r1.unwrap(), "via-caller");

            // Way 2: via Clients.Client(connectionId)
            let client_proxy = caller_clients.client(&cid);
            let inv2 = client_proxy.get_message();
            let reply2 = async {
                let (id, _, _) = decode_json_invocation(&client.try_read().unwrap());
                mgr.set_connection_result(
                    &cid,
                    &id.unwrap(),
                    OwnedCompletionOutcome::Result(json_owned_payload(&"via-client")),
                )
                .await
                .unwrap();
            };
            let (r2, _) = futures_util::future::join(inv2, reply2).await;
            assert_eq!(r2.unwrap(), "via-client");
        });
    }

    #[test]
    fn client_result_from_hub_does_not_block_receive_loop() {
        block_on(async {
            let mgr = Arc::new(DefaultHubLifetimeManager::new());
            let client = TestClient::new();
            mgr.on_connected(client.connection.clone()).await.unwrap();
            let cid = client.connection.connection_id().to_string();

            let desc = Arc::new(
                HubBuilder::new("NonBlockingHub")
                    .method("AwaitClient", |ctx, _, _| {
                        Box::pin(async move {
                            let v: String = ctx.clients.caller().invoke("GetValue", &[]).await?;
                            Ok(Some(EncodedArg::from(v)))
                        })
                    })
                    .unwrap()
                    .method("PingEcho", |_, args, _| {
                        Box::pin(async move { Ok(args.into_iter().next()) })
                    })
                    .unwrap()
                    .build(),
            );
            let disp = DefaultHubDispatcher::new(
                desc,
                Arc::new(DefaultHubActivator::<DynamicHub>::default()),
                mgr.clone(),
                HubOptions::new(),
                Arc::new(ServiceProvider::new()),
            );

            let first = disp.dispatch_action(
                client.connection.clone(),
                ServerAction::InvokeHub {
                    invocation_id: Some("inv-1".into()),
                    target: "AwaitClient".into(),
                    arguments: vec![],
                    headers: Default::default(),
                    stream_ids: vec![],
                },
            );
            let second_and_reply = async {
                // First invocation has emitted GetValue to client and is awaiting completion.
                let (client_inv_id, target, _) =
                    decode_json_invocation(&client.try_read().unwrap());
                assert_eq!(target, "GetValue");

                // While first invocation is still pending, another invocation runs to completion.
                disp.dispatch_action(
                    client.connection.clone(),
                    ServerAction::InvokeHub {
                        invocation_id: Some("inv-2".into()),
                        target: "PingEcho".into(),
                        arguments: vec![json_owned_payload(&"unblocked")],
                        headers: Default::default(),
                        stream_ids: vec![],
                    },
                )
                .await
                .unwrap();
                let echo_comp = decode_completion(&client.try_read().unwrap());
                assert_eq!(echo_comp["invocationId"], "inv-2");
                assert_eq!(echo_comp["result"], "unblocked");

                // Now complete the pending client result.
                mgr.set_connection_result(
                    &cid,
                    &client_inv_id.unwrap(),
                    OwnedCompletionOutcome::Result(json_owned_payload(&"client-done")),
                )
                .await
                .unwrap();
            };

            let (r1, _) = futures_util::future::join(first, second_and_reply).await;
            r1.unwrap();
            let comp1 = decode_completion(&client.try_read().unwrap());
            assert_eq!(comp1["invocationId"], "inv-1");
            assert_eq!(comp1["result"], "client-done");
        });
    }

    #[test]
    fn client_result_from_background_thread_in_hub_method_works() {
        let mgr = Arc::new(DefaultHubLifetimeManager::new());
        let client = TestClient::new();
        block_on(mgr.on_connected(client.connection.clone())).unwrap();
        let cid = client.connection.connection_id().to_string();

        let captured = Arc::new(Mutex::new(None::<String>));
        let captured_bg = captured.clone();
        let mgr_bg = mgr.clone();
        let cid_bg = cid.clone();

        let handle = std::thread::spawn(move || {
            let ctx = HubContext::<DynamicHub>::new(mgr_bg);
            let val = block_on(ctx.clients().client(cid_bg).invoke::<String>("FromBg", &[]))
                .expect("background client result");
            *captured_bg.lock().unwrap() = Some(val);
        });

        // Wait briefly for the background thread to emit the invocation frame.
        let frame = loop {
            if let Some(f) = client.try_read() {
                break f;
            }
            std::thread::yield_now();
        };
        let (inv_id, target, _) = decode_json_invocation(&frame);
        assert_eq!(target, "FromBg");
        block_on(mgr.set_connection_result(
            &cid,
            &inv_id.unwrap(),
            OwnedCompletionOutcome::Result(json_owned_payload(&"bg-ok")),
        ))
        .unwrap();

        handle.join().unwrap();
        assert_eq!(captured.lock().unwrap().as_deref(), Some("bg-ok"));
    }

    #[test]
    fn can_cancel_client_results_with_i_hub_context_t() {
        // Upstream [Theory] cases: "MessagePack", "Json".
        for protocol in ["MessagePack", "Json"] {
            block_on(async {
                let mgr = Arc::new(DefaultHubLifetimeManager::new());
                let client = TestClient::new();
                #[cfg(feature = "messagepack")]
                if protocol == "MessagePack" {
                    client
                        .connection
                        .set_protocol(Arc::new(dxn_signalr_server::MessagePackHubProtocol::new()));
                }
                let _ = protocol;
                mgr.on_connected(client.connection.clone()).await.unwrap();
                let cid = client.connection.connection_id().to_string();
                let ctx = TypedHubContext::<(), ClientResultTypedClientProxy>::new(mgr.clone());
                let cts = CancellationTokenSource::new();
                let tok = cts.token();
                let typed = ctx.clients().client(cid);
                cts.cancel();
                let err = typed.get_message_cancel(&tok).await.unwrap_err();
                assert!(matches!(err, ServerError::Cancelled | ServerError::Hub(_)));
            });
        }
    }

    #[test]
    fn can_cancel_client_results_with_i_hub_context() {
        block_on(async {
            let mgr = Arc::new(DefaultHubLifetimeManager::new());
            let client = TestClient::new();
            mgr.on_connected(client.connection.clone()).await.unwrap();
            let cid = client.connection.connection_id().to_string();
            let ctx = HubContext::<()>::new(mgr.clone());
            let cts = CancellationTokenSource::new();
            cts.cancel();
            let proxy = ctx.clients().client(cid);
            let err = proxy
                .invoke_with_cancellation::<String>(
                    "GetMessage",
                    &[EncodedArg::from("x")],
                    &cts.token(),
                )
                .await
                .unwrap_err();
            assert!(matches!(err, ServerError::Cancelled | ServerError::Hub(_)));
        });
    }

    #[test]
    fn client_result_in_upload_streaming_method_works() {
        block_on(async {
            let mgr = Arc::new(DefaultHubLifetimeManager::new());
            let client = TestClient::new();
            mgr.on_connected(client.connection.clone()).await.unwrap();
            let cid = client.connection.connection_id().to_string();

            let upload_desc = HubMethodDescriptor::unary(
                "UploadAndAsk",
                vec![],
                Arc::new(|ctx, _, mut streams| {
                    Box::pin(async move {
                        let mut rx = streams.remove(0).into_inner();
                        let mut collected = Vec::new();
                        while let Some(item) = rx.next().await {
                            collected.push(item?.decode::<String>()?);
                        }
                        let suffix: String = ctx.clients.caller().invoke("GetSuffix", &[]).await?;
                        Ok(Some(EncodedArg::from(format!(
                            "{}:{suffix}",
                            collected.join(",")
                        ))))
                    })
                }),
            )
            .with_upload_streams(1);
            let desc = Arc::new(
                HubBuilder::new("UploadResultHub")
                    .descriptor(upload_desc)
                    .unwrap()
                    .build(),
            );
            let disp = DefaultHubDispatcher::new(
                desc,
                Arc::new(DefaultHubActivator::<DynamicHub>::default()),
                mgr.clone(),
                HubOptions::new(),
                Arc::new(ServiceProvider::new()),
            );

            let invoke_fut = disp.dispatch_action(
                client.connection.clone(),
                ServerAction::InvokeHub {
                    invocation_id: Some("up-1".into()),
                    target: "UploadAndAsk".into(),
                    arguments: vec![],
                    headers: Default::default(),
                    stream_ids: vec!["s1".into()],
                },
            );
            let driver = async {
                disp.dispatch_action(
                    client.connection.clone(),
                    ServerAction::PushClientStreamItem {
                        stream_id: "s1".into(),
                        item: json_owned_payload(&"a"),
                    },
                )
                .await
                .unwrap();
                disp.dispatch_action(
                    client.connection.clone(),
                    ServerAction::CompleteClientStream {
                        stream_id: "s1".into(),
                        error: None,
                    },
                )
                .await
                .unwrap();
                // Wait for the hub to invoke GetSuffix on the client.
                let frame = loop {
                    if let Some(f) = client.try_read() {
                        break f;
                    }
                    let mut yielded = false;
                    futures_util::future::poll_fn(|cx| {
                        if yielded {
                            std::task::Poll::Ready(())
                        } else {
                            yielded = true;
                            cx.waker().wake_by_ref();
                            std::task::Poll::Pending
                        }
                    })
                    .await;
                };
                let (inv_id, target, _) = decode_json_invocation(&frame);
                assert_eq!(target, "GetSuffix");
                mgr.set_connection_result(
                    &cid,
                    &inv_id.unwrap(),
                    OwnedCompletionOutcome::Result(json_owned_payload(&"end")),
                )
                .await
                .unwrap();
            };

            let (res, _) = futures_util::future::join(invoke_fut, driver).await;
            res.unwrap();
            let comp = decode_completion(&client.try_read().unwrap());
            assert_eq!(comp["invocationId"], "up-1");
            assert_eq!(comp["result"], "a:end");
        });
    }

    #[test]
    fn client_result_in_streaming_method_works() {
        block_on(async {
            let mgr = Arc::new(DefaultHubLifetimeManager::new());
            let client = TestClient::new();
            mgr.on_connected(client.connection.clone()).await.unwrap();
            let cid = client.connection.connection_id().to_string();

            let desc = Arc::new(
                HubBuilder::new("StreamResultHub")
                    .stream_method("StreamWithResult", |ctx, _, _| {
                        Box::pin(async move {
                            let val: String = ctx.clients.caller().invoke("GetItem", &[]).await?;
                            Ok(
                                Box::pin(futures_util::stream::iter(vec![Ok(EncodedArg::from(
                                    val,
                                ))]))
                                    as dxn_signalr_server::ServerStream,
                            )
                        })
                    })
                    .unwrap()
                    .build(),
            );
            let disp = DefaultHubDispatcher::new(
                desc,
                Arc::new(DefaultHubActivator::<DynamicHub>::default()),
                mgr.clone(),
                HubOptions::new(),
                Arc::new(ServiceProvider::new()),
            );

            let stream_fut = disp.dispatch_action(
                client.connection.clone(),
                ServerAction::StartServerStream {
                    invocation_id: "st-1".into(),
                    target: "StreamWithResult".into(),
                    arguments: vec![],
                    headers: Default::default(),
                    stream_ids: vec![],
                },
            );
            let reply_fut = async {
                let (inv_id, target, _) = decode_json_invocation(&client.try_read().unwrap());
                assert_eq!(target, "GetItem");
                mgr.set_connection_result(
                    &cid,
                    &inv_id.unwrap(),
                    OwnedCompletionOutcome::Result(json_owned_payload(&"streamed-client-val")),
                )
                .await
                .unwrap();
            };

            let (res, _) = futures_util::future::join(stream_fut, reply_fut).await;
            res.unwrap();
            let item = decode_completion(&client.try_read().unwrap());
            assert_eq!(item["type"], 2);
            assert_eq!(item["item"], "streamed-client-val");
            let comp = decode_completion(&client.try_read().unwrap());
            assert_eq!(comp["type"], 3);
            assert_eq!(comp["invocationId"], "st-1");
        });
    }
}
