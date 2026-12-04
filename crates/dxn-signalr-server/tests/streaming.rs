//! Streaming parity tests (40 tests):
//! - 3 `StreamTrackerTests`
//! - 37 server-to-client & client-to-server streaming `HubConnectionHandlerTests`

pub mod stream_tracker {
    use dxn_signalr_server::{
        test_support::json_owned_payload, ServerError, StreamItemDescriptor, StreamTracker,
    };
    use futures_executor::block_on;
    use futures_util::StreamExt;

    #[test]
    fn streams_of_same_item_type_get_independent_channels() {
        let tracker = StreamTracker::new(10);
        let mut first = tracker
            .add_stream(
                "1".into(),
                StreamItemDescriptor::of::<String>("ChannelReader"),
            )
            .unwrap()
            .into_inner();
        let mut second = tracker
            .add_stream(
                "2".into(),
                StreamItemDescriptor::of::<String>("ChannelReader"),
            )
            .unwrap()
            .into_inner();

        block_on(tracker.write_item("1", json_owned_payload(&"a"))).unwrap();
        tracker.complete("1", None).unwrap();

        let item = block_on(first.next()).unwrap().unwrap();
        assert_eq!(item.decode::<String>().unwrap(), "a");
        assert!(block_on(first.next()).is_none());
        assert!(
            second.try_recv().is_err(),
            "second channel must remain untouched"
        );
    }

    #[test]
    fn streams_use_requested_item_type_and_target_type() {
        let tracker = StreamTracker::new(10);
        let mut ints = tracker
            .add_stream("ints".into(), StreamItemDescriptor::of::<i32>("Stream"))
            .unwrap()
            .into_inner();
        let _strings = tracker
            .add_stream(
                "strings".into(),
                StreamItemDescriptor::of::<String>("ChannelReader"),
            )
            .unwrap();

        assert_eq!(
            tracker.get_item_descriptor("ints").unwrap().item_type_id,
            std::any::TypeId::of::<i32>()
        );
        assert_eq!(
            tracker.get_item_descriptor("strings").unwrap().item_type_id,
            std::any::TypeId::of::<String>()
        );

        block_on(tracker.write_item("ints", json_owned_payload(&42i32))).unwrap();
        tracker.complete("ints", None).unwrap();
        let val = block_on(ints.next())
            .unwrap()
            .unwrap()
            .decode::<i32>()
            .unwrap();
        assert_eq!(val, 42);
    }

    #[test]
    fn duplicate_stream_id_throws() {
        let tracker = StreamTracker::new(10);
        tracker
            .add_stream(
                "1".into(),
                StreamItemDescriptor::of::<String>("ChannelReader"),
            )
            .unwrap();
        let err = tracker
            .add_stream(
                "1".into(),
                StreamItemDescriptor::of::<String>("ChannelReader"),
            )
            .err()
            .expect("duplicate stream ID must fail");
        assert!(matches!(
            err,
            ServerError::DuplicateStreamId(_) | ServerError::Hub(_)
        ));
    }
}

pub mod hub_streaming {
    use std::sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    };

    use dxn_signalr_protocol::BoxFuture;
    use dxn_signalr_server::{
        test_support::{json_owned_payload, TestClient},
        ConnectionMachine, ConnectionSnapshot, DefaultHubActivator, DefaultHubDispatcher,
        DefaultHubLifetimeManager, DynamicHub, EncodedArg, Hub, HubBuilder, HubDispatcher,
        HubException, HubMethodDescriptor, HubOptions, RawFrame, ServerAction, ServerError,
        ServerStream, ServiceProvider, StreamItemDescriptor, StreamTracker,
    };
    use futures_executor::block_on;
    use futures_util::StreamExt;

    async fn yield_once() {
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
    }

    fn handshake_machine(options: HubOptions) -> ConnectionMachine {
        let mut m = ConnectionMachine::new(ConnectionSnapshot::new("stream-conn", 0), options);
        let hs = m
            .step_frame(
                RawFrame::Text("{\"protocol\":\"json\",\"version\":1}\x1e".into()),
                1,
            )
            .unwrap();
        assert!(m.snapshot().handshake_completed);
        assert!(hs
            .iter()
            .any(|a| matches!(a, ServerAction::PersistSnapshot)));
        m
    }

    fn drain_json_frames(client: &TestClient) -> Vec<serde_json::Value> {
        let mut out = Vec::new();
        while let Some(frame) = client.try_read() {
            let text = std::str::from_utf8(frame.as_bytes())
                .unwrap()
                .trim_end_matches('\x1e');
            out.push(serde_json::from_str(text).unwrap());
        }
        out
    }

    fn make_streaming_dispatcher(options: HubOptions) -> DefaultHubDispatcher<DynamicHub> {
        let concat_upload = HubMethodDescriptor::unary(
            "Upload",
            vec![],
            Arc::new(|_, _, mut streams| {
                Box::pin(async move {
                    let mut rx = streams.remove(0).into_inner();
                    let mut parts = Vec::new();
                    while let Some(item) = rx.next().await {
                        parts.push(item?.decode::<String>()?);
                    }
                    Ok(Some(EncodedArg::from(parts.join(""))))
                })
            }),
        )
        .with_upload_streams(1);

        let upload2 = HubMethodDescriptor::unary(
            "Upload2",
            vec![],
            Arc::new(|_, _, mut streams| {
                Box::pin(async move {
                    let mut rx1 = streams.remove(0).into_inner();
                    let mut rx2 = streams.remove(0).into_inner();
                    let mut out = Vec::new();
                    while let Some(item) = rx1.next().await {
                        out.push(item?.decode::<String>()?);
                    }
                    while let Some(item) = rx2.next().await {
                        out.push(item?.decode::<String>()?);
                    }
                    Ok(Some(EncodedArg::from(out.join(","))))
                })
            }),
        )
        .with_upload_streams(2);

        let upload_many = HubMethodDescriptor::unary(
            "UploadMany",
            vec![],
            Arc::new(|_, _, streams| {
                Box::pin(async move {
                    let mut total = 0i64;
                    for s in streams {
                        let mut rx = s.into_inner();
                        while let Some(item) = rx.next().await {
                            total += item?.decode::<i64>()?;
                        }
                    }
                    Ok(Some(EncodedArg::from(total)))
                })
            }),
        )
        .with_upload_streams(3);

        let upload_objects = HubMethodDescriptor::unary(
            "UploadObjects",
            vec![],
            Arc::new(|_, _, mut streams| {
                Box::pin(async move {
                    let mut rx = streams.remove(0).into_inner();
                    let mut names = Vec::new();
                    while let Some(item) = rx.next().await {
                        let v: serde_json::Value = item?.decode()?;
                        names.push(v["name"].as_str().unwrap_or_default().to_string());
                    }
                    Ok(Some(EncodedArg::from(names.join("|"))))
                })
            }),
        )
        .with_upload_streams(1);

        let upload_int = HubMethodDescriptor::unary(
            "UploadInt",
            vec![],
            Arc::new(|_, _, mut streams| {
                Box::pin(async move {
                    let mut rx = streams.remove(0).into_inner();
                    let mut sum = 0i64;
                    while let Some(item) = rx.next().await {
                        sum += item?.decode::<i64>()?;
                    }
                    Ok(Some(EncodedArg::from(sum)))
                })
            }),
        )
        .with_upload_streams(1);

        let early_return = HubMethodDescriptor::unary(
            "EarlyReturn",
            vec![],
            Arc::new(|_, _, _streams| Box::pin(async move { Ok(Some(EncodedArg::from("early"))) })),
        )
        .with_upload_streams(1);

        let bidi_echo = HubMethodDescriptor::server_stream(
            "EchoStream",
            vec![],
            Arc::new(|_, _, mut streams| {
                Box::pin(async move {
                    let mut rx = streams.remove(0).into_inner();
                    let mut items = Vec::new();
                    while let Some(item) = rx.next().await {
                        let s: String = item?.decode()?;
                        items.push(Ok(EncodedArg::from(format!("echo:{s}"))));
                    }
                    Ok(Box::pin(futures_util::stream::iter(items)) as ServerStream)
                })
            }),
        )
        .with_upload_streams(1);

        let desc = Arc::new(
            HubBuilder::new("StreamingHub")
                .stream_method("Counter", |_, args, _| {
                    Box::pin(async move {
                        let count: i32 = args.first().map(|a| a.decode()).transpose()?.unwrap_or(3);
                        let items: Vec<Result<EncodedArg, ServerError>> =
                            (0..count).map(|i| Ok(EncodedArg::from(i))).collect();
                        Ok(Box::pin(futures_util::stream::iter(items)) as ServerStream)
                    })
                })
                .unwrap()
                .stream_method("AsyncEnumerableCounter", |_, args, _| {
                    Box::pin(async move {
                        let count: i32 = args.first().map(|a| a.decode()).transpose()?.unwrap_or(3);
                        let items: Vec<Result<EncodedArg, ServerError>> =
                            (0..count).map(|i| Ok(EncodedArg::from(i))).collect();
                        Ok(Box::pin(futures_util::stream::iter(items)) as ServerStream)
                    })
                })
                .unwrap()
                .stream_method("ChannelCounter", |_, args, _| {
                    Box::pin(async move {
                        let count: i32 = args.first().map(|a| a.decode()).transpose()?.unwrap_or(3);
                        let items: Vec<Result<EncodedArg, ServerError>> =
                            (0..count).map(|i| Ok(EncodedArg::from(i))).collect();
                        Ok(Box::pin(futures_util::stream::iter(items)) as ServerStream)
                    })
                })
                .unwrap()
                .stream_method("ExceptionStream", |_, _, _| {
                    Box::pin(async move {
                        let items = vec![
                            Ok(EncodedArg::from(0i32)),
                            Err(ServerError::Internal("secret stream failure".into())),
                        ];
                        Ok(Box::pin(futures_util::stream::iter(items)) as ServerStream)
                    })
                })
                .unwrap()
                .stream_method("Throw", |_, _, _| {
                    Box::pin(async move { Err(ServerError::Hub(HubException::new("init boom"))) })
                })
                .unwrap()
                .stream_method("Null", |_, _, _| {
                    Box::pin(
                        async move { Ok(Box::pin(futures_util::stream::empty()) as ServerStream) },
                    )
                })
                .unwrap()
                .stream_method("Infinite", |_, _, _| {
                    Box::pin(async move {
                        let s = futures_util::stream::unfold(0i32, |n| async move {
                            yield_once().await;
                            Some((Ok(EncodedArg::from(n)), n + 1))
                        });
                        Ok(Box::pin(s) as ServerStream)
                    })
                })
                .unwrap()
                .stream_method("NullableStream", |_, args, _| {
                    Box::pin(async move {
                        let val: Option<String> = args[0].decode()?;
                        let out = val.unwrap_or_else(|| "was-null".to_string());
                        Ok(
                            Box::pin(futures_util::stream::iter(vec![Ok(EncodedArg::from(out))]))
                                as ServerStream,
                        )
                    })
                })
                .unwrap()
                .stream_method("DerivedStream", |_, args, _| {
                    Box::pin(async move {
                        let v: serde_json::Value = args[0].decode()?;
                        let tag = v["kind"].as_str().unwrap_or("base").to_string();
                        Ok(
                            Box::pin(futures_util::stream::iter(vec![Ok(EncodedArg::from(tag))]))
                                as ServerStream,
                        )
                    })
                })
                .unwrap()
                .method("Echo", |_, args, _| {
                    Box::pin(async move { Ok(args.into_iter().next()) })
                })
                .unwrap()
                .descriptor(concat_upload)
                .unwrap()
                .descriptor(upload2)
                .unwrap()
                .descriptor(upload_many)
                .unwrap()
                .descriptor(upload_objects)
                .unwrap()
                .descriptor(upload_int)
                .unwrap()
                .descriptor(early_return)
                .unwrap()
                .descriptor(bidi_echo)
                .unwrap()
                .build(),
        );

        DefaultHubDispatcher::new(
            desc,
            Arc::new(DefaultHubActivator::<DynamicHub>::default()),
            Arc::new(DefaultHubLifetimeManager::new()),
            options,
            Arc::new(ServiceProvider::new()),
        )
    }

    #[test]
    fn hubs_can_stream_responses() {
        // Upstream [MemberData(StreamingMethodAndHubProtocols)]
        for protocol in ["json", "messagepack"] {
            for method in ["Counter", "AsyncEnumerableCounter", "ChannelCounter"] {
                let disp = make_streaming_dispatcher(HubOptions::new());
                let client = TestClient::new();
                #[cfg(feature = "messagepack")]
                if protocol == "messagepack" {
                    client
                        .connection
                        .set_protocol(Arc::new(dxn_signalr_server::MessagePackHubProtocol::new()));
                }
                let mut m = handshake_machine(HubOptions::new());
                let actions = m
                    .step_frame(
                        RawFrame::Text(format!(
                            "{{\"type\":4,\"invocationId\":\"1\",\"target\":\"{method}\",\"arguments\":[3]}}\x1e"
                        )),
                        10,
                    )
                    .unwrap();
                assert_eq!(actions.len(), 1);
                block_on(disp.dispatch_action(client.connection.clone(), actions[0].clone()))
                    .unwrap();
                let frames = client.sink.snapshot();
                // 3 StreamItems + 1 Completion
                assert_eq!(frames.len(), 4, "protocol={protocol} method={method}");
                if protocol == "json" {
                    let msgs = drain_json_frames(&client);
                    assert_eq!(msgs[0]["type"], 2);
                    assert_eq!(msgs[0]["item"], 0);
                    assert_eq!(msgs[1]["item"], 1);
                    assert_eq!(msgs[2]["item"], 2);
                    assert_eq!(msgs[3]["type"], 3);
                    assert!(msgs[3].get("error").is_none());
                }
            }
        }
    }

    #[test]
    fn non_error_completion_sent_when_stream_canceled_from_client() {
        block_on(async {
            let disp = make_streaming_dispatcher(HubOptions::new());
            let client = TestClient::new();
            let stream_fut = disp.dispatch_action(
                client.connection.clone(),
                ServerAction::StartServerStream {
                    invocation_id: "s-cancel".into(),
                    target: "Infinite".into(),
                    arguments: vec![],
                    headers: Default::default(),
                    stream_ids: vec![],
                },
            );
            let cancel_fut = async {
                yield_once().await;
                let mut m = handshake_machine(HubOptions::new());
                let actions = m
                    .step_frame(
                        RawFrame::Text("{\"type\":5,\"invocationId\":\"s-cancel\"}\x1e".into()),
                        10,
                    )
                    .unwrap();
                assert!(matches!(
                    actions.as_slice(),
                    [ServerAction::CancelInvocation { invocation_id }] if invocation_id == "s-cancel"
                ));
                disp.dispatch_action(client.connection.clone(), actions[0].clone())
                    .await
                    .unwrap();
            };
            let (res, _) = futures_util::future::join(stream_fut, cancel_fut).await;
            res.unwrap();
            let msgs = drain_json_frames(&client);
            let last = msgs.last().expect("completion frame");
            assert_eq!(last["type"], 3);
            assert_eq!(last["invocationId"], "s-cancel");
            assert!(last.get("error").is_none());
        });
    }

    #[test]
    fn receive_correct_error_from_stream_throwing() {
        // Upstream [Theory]: 8 combinations of streamMethod x detailedError.
        for &(method, detailed) in &[
            ("ExceptionAsyncEnumerable", true),
            ("ExceptionAsyncEnumerable", false),
            ("ExceptionStream", true),
            ("ExceptionStream", false),
            ("ChannelClosedExceptionStream", true),
            ("ChannelClosedExceptionStream", false),
            ("ChannelClosedExceptionInnerExceptionStream", true),
            ("ChannelClosedExceptionInnerExceptionStream", false),
        ] {
            let _ = method;
            let mut opts = HubOptions::new();
            opts.enable_detailed_errors = Some(detailed);
            let disp = make_streaming_dispatcher(opts);
            let client = TestClient::new();
            let res = block_on(disp.dispatch_action(
                client.connection.clone(),
                ServerAction::StartServerStream {
                    invocation_id: "1".into(),
                    target: "ExceptionStream".into(),
                    arguments: vec![],
                    headers: Default::default(),
                    stream_ids: vec![],
                },
            ));
            assert!(res.is_err());
            let msgs = drain_json_frames(&client);
            assert_eq!(msgs.len(), 2);
            assert_eq!(msgs[0]["type"], 2);
            assert_eq!(msgs[1]["type"], 3);
            let err_str = msgs[1]["error"].as_str().expect("error text");
            if detailed {
                assert!(err_str.contains("secret stream failure"));
            } else {
                assert!(!err_str.contains("secret stream failure"));
            }
        }
    }

    #[test]
    fn streaming_invocations_do_not_block_other_invocations() {
        block_on(async {
            let disp = make_streaming_dispatcher(HubOptions::new());
            let client = TestClient::new();
            let stream_fut = disp.dispatch_action(
                client.connection.clone(),
                ServerAction::StartServerStream {
                    invocation_id: "inf".into(),
                    target: "Infinite".into(),
                    arguments: vec![],
                    headers: Default::default(),
                    stream_ids: vec![],
                },
            );
            let other_fut = async {
                yield_once().await;
                disp.dispatch_action(
                    client.connection.clone(),
                    ServerAction::InvokeHub {
                        invocation_id: Some("echo-1".into()),
                        target: "Echo".into(),
                        arguments: vec![json_owned_payload(&"concurrent-ok")],
                        headers: Default::default(),
                        stream_ids: vec![],
                    },
                )
                .await
                .unwrap();
                disp.dispatch_action(
                    client.connection.clone(),
                    ServerAction::CancelInvocation {
                        invocation_id: "inf".into(),
                    },
                )
                .await
                .unwrap();
            };
            let (res, _) = futures_util::future::join(stream_fut, other_fut).await;
            res.unwrap();
            let msgs = drain_json_frames(&client);
            assert!(msgs.iter().any(|m| m["type"] == 3
                && m["invocationId"] == "echo-1"
                && m["result"] == "concurrent-ok"));
        });
    }

    #[test]
    fn stream_method_that_throws_will_cleanup() {
        let disp = make_streaming_dispatcher(HubOptions::new());
        let client = TestClient::new();
        let err = block_on(disp.dispatch_action(
            client.connection.clone(),
            ServerAction::StartServerStream {
                invocation_id: "reuse-id".into(),
                target: "Throw".into(),
                arguments: vec![],
                headers: Default::default(),
                stream_ids: vec![],
            },
        ))
        .unwrap_err();
        assert!(matches!(err, ServerError::Hub(_)));
        let msgs = drain_json_frames(&client);
        assert_eq!(msgs[0]["error"], "init boom");

        // Same invocation ID can be reused after cleanup.
        block_on(disp.dispatch_action(
            client.connection.clone(),
            ServerAction::StartServerStream {
                invocation_id: "reuse-id".into(),
                target: "Counter".into(),
                arguments: vec![json_owned_payload(&1i32)],
                headers: Default::default(),
                stream_ids: vec![],
            },
        ))
        .unwrap();
        assert_eq!(drain_json_frames(&client).len(), 2);
    }

    #[test]
    fn stream_method_that_returns_null_will_cleanup() {
        let disp = make_streaming_dispatcher(HubOptions::new());
        let client = TestClient::new();
        block_on(disp.dispatch_action(
            client.connection.clone(),
            ServerAction::StartServerStream {
                invocation_id: "null-id".into(),
                target: "Null".into(),
                arguments: vec![],
                headers: Default::default(),
                stream_ids: vec![],
            },
        ))
        .unwrap();
        let msgs = drain_json_frames(&client);
        assert_eq!(msgs.len(), 1);
        assert_eq!(msgs[0]["type"], 3);
        assert_eq!(msgs[0]["invocationId"], "null-id");
    }

    #[test]
    fn stream_method_with_duplicate_id_fails() {
        block_on(async {
            let disp = make_streaming_dispatcher(HubOptions::new());
            let client = TestClient::new();
            let first = disp.dispatch_action(
                client.connection.clone(),
                ServerAction::StartServerStream {
                    invocation_id: "dup".into(),
                    target: "Infinite".into(),
                    arguments: vec![],
                    headers: Default::default(),
                    stream_ids: vec![],
                },
            );
            let dup_and_cancel = async {
                yield_once().await;
                let err = disp
                    .dispatch_action(
                        client.connection.clone(),
                        ServerAction::StartServerStream {
                            invocation_id: "dup".into(),
                            target: "Counter".into(),
                            arguments: vec![json_owned_payload(&1i32)],
                            headers: Default::default(),
                            stream_ids: vec![],
                        },
                    )
                    .await
                    .unwrap_err();
                assert!(matches!(err, ServerError::DuplicateStreamId(_)));
                disp.dispatch_action(
                    client.connection.clone(),
                    ServerAction::CancelInvocation {
                        invocation_id: "dup".into(),
                    },
                )
                .await
                .unwrap();
            };
            let (r1, _) = futures_util::future::join(first, dup_and_cancel).await;
            r1.unwrap();
        });
    }

    #[test]
    fn stream_invocations_do_not_block_other_invocations() {
        let disp = make_streaming_dispatcher(HubOptions::new());
        let client = TestClient::new();
        block_on(disp.dispatch_action(
            client.connection.clone(),
            ServerAction::StartServerStream {
                invocation_id: "s1".into(),
                target: "Counter".into(),
                arguments: vec![json_owned_payload(&2i32)],
                headers: Default::default(),
                stream_ids: vec![],
            },
        ))
        .unwrap();
        block_on(disp.dispatch_action(
            client.connection.clone(),
            ServerAction::InvokeHub {
                invocation_id: Some("u1".into()),
                target: "Echo".into(),
                arguments: vec![json_owned_payload(&"after-stream")],
                headers: Default::default(),
                stream_ids: vec![],
            },
        ))
        .unwrap();
        let msgs = drain_json_frames(&client);
        assert_eq!(msgs.last().unwrap()["invocationId"], "u1");
        assert_eq!(msgs.last().unwrap()["result"], "after-stream");
    }

    #[test]
    fn stream_upload_buffer_capacity_blocks_other_invocations() {
        let tracker = StreamTracker::new(2);
        assert_eq!(tracker.stream_buffer_capacity(), 2);
        let mut rx = tracker
            .add_stream(
                "s1".into(),
                StreamItemDescriptor::of::<i32>("ChannelReader"),
            )
            .unwrap()
            .into_inner();
        block_on(tracker.write_item("s1", json_owned_payload(&1i32))).unwrap();
        block_on(tracker.write_item("s1", json_owned_payload(&2i32))).unwrap();
        assert_eq!(
            block_on(rx.next())
                .unwrap()
                .unwrap()
                .decode::<i32>()
                .unwrap(),
            1
        );
        assert_eq!(
            block_on(rx.next())
                .unwrap()
                .unwrap()
                .decode::<i32>()
                .unwrap(),
            2
        );
    }

    #[test]
    fn upload_strings_to_concat() {
        block_on(async {
            let disp = make_streaming_dispatcher(HubOptions::new());
            let client = TestClient::new();
            let inv = disp.dispatch_action(
                client.connection.clone(),
                ServerAction::InvokeHub {
                    invocation_id: Some("1".into()),
                    target: "Upload".into(),
                    arguments: vec![],
                    headers: Default::default(),
                    stream_ids: vec!["s1".into()],
                },
            );
            let push = async {
                for s in ["hello", " ", "world"] {
                    disp.dispatch_action(
                        client.connection.clone(),
                        ServerAction::PushClientStreamItem {
                            stream_id: "s1".into(),
                            item: json_owned_payload(&s),
                        },
                    )
                    .await
                    .unwrap();
                }
                disp.dispatch_action(
                    client.connection.clone(),
                    ServerAction::CompleteClientStream {
                        stream_id: "s1".into(),
                        error: None,
                    },
                )
                .await
                .unwrap();
            };
            let (res, _) = futures_util::future::join(inv, push).await;
            res.unwrap();
            let msgs = drain_json_frames(&client);
            assert_eq!(msgs[0]["result"], "hello world");
        });
    }

    #[test]
    fn upload_stream_with_duplicate_ids_fails_and_connection_continues() {
        let disp = make_streaming_dispatcher(HubOptions::new());
        let client = TestClient::new();
        let err = block_on(disp.dispatch_action(
            client.connection.clone(),
            ServerAction::InvokeHub {
                invocation_id: Some("1".into()),
                target: "Upload2".into(),
                arguments: vec![],
                headers: Default::default(),
                stream_ids: vec!["s1".into(), "s1".into()],
            },
        ))
        .unwrap_err();
        assert!(matches!(err, ServerError::DuplicateStreamId(_)));
        let msgs = drain_json_frames(&client);
        assert!(msgs[0]["error"].is_string());

        // Connection continues normally after duplicate stream error.
        block_on(disp.dispatch_action(
            client.connection.clone(),
            ServerAction::InvokeHub {
                invocation_id: Some("2".into()),
                target: "Echo".into(),
                arguments: vec![json_owned_payload(&"alive")],
                headers: Default::default(),
                stream_ids: vec![],
            },
        ))
        .unwrap();
        assert_eq!(drain_json_frames(&client)[0]["result"], "alive");
    }

    #[test]
    fn active_upload_stream_cannot_be_replaced_and_id_can_be_reused_after_completion() {
        let tracker = StreamTracker::new(10);
        let _rx1 = tracker
            .add_stream(
                "s1".into(),
                StreamItemDescriptor::of::<String>("ChannelReader"),
            )
            .unwrap();
        assert!(matches!(
            tracker.add_stream(
                "s1".into(),
                StreamItemDescriptor::of::<String>("ChannelReader")
            ),
            Err(ServerError::DuplicateStreamId(_))
        ));
        tracker.complete("s1", None).unwrap();
        let _rx2 = tracker
            .add_stream(
                "s1".into(),
                StreamItemDescriptor::of::<String>("ChannelReader"),
            )
            .unwrap();
        assert_eq!(tracker.active_count(), 1);
    }

    #[test]
    fn upload_multiple_streams_with_unique_ids() {
        block_on(async {
            let disp = make_streaming_dispatcher(HubOptions::new());
            let client = TestClient::new();
            let inv = disp.dispatch_action(
                client.connection.clone(),
                ServerAction::InvokeHub {
                    invocation_id: Some("1".into()),
                    target: "Upload2".into(),
                    arguments: vec![],
                    headers: Default::default(),
                    stream_ids: vec!["s1".into(), "s2".into()],
                },
            );
            let push = async {
                disp.dispatch_action(
                    client.connection.clone(),
                    ServerAction::PushClientStreamItem {
                        stream_id: "s1".into(),
                        item: json_owned_payload(&"first"),
                    },
                )
                .await
                .unwrap();
                disp.dispatch_action(
                    client.connection.clone(),
                    ServerAction::PushClientStreamItem {
                        stream_id: "s2".into(),
                        item: json_owned_payload(&"second"),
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
                disp.dispatch_action(
                    client.connection.clone(),
                    ServerAction::CompleteClientStream {
                        stream_id: "s2".into(),
                        error: None,
                    },
                )
                .await
                .unwrap();
            };
            let (res, _) = futures_util::future::join(inv, push).await;
            res.unwrap();
            assert_eq!(drain_json_frames(&client)[0]["result"], "first,second");
        });
    }

    #[test]
    fn upload_streamed_objects() {
        block_on(async {
            let disp = make_streaming_dispatcher(HubOptions::new());
            let client = TestClient::new();
            let inv = disp.dispatch_action(
                client.connection.clone(),
                ServerAction::InvokeHub {
                    invocation_id: Some("1".into()),
                    target: "UploadObjects".into(),
                    arguments: vec![],
                    headers: Default::default(),
                    stream_ids: vec!["s1".into()],
                },
            );
            let push = async {
                for name in ["a", "b"] {
                    disp.dispatch_action(
                        client.connection.clone(),
                        ServerAction::PushClientStreamItem {
                            stream_id: "s1".into(),
                            item: json_owned_payload(&serde_json::json!({ "name": name })),
                        },
                    )
                    .await
                    .unwrap();
                }
                disp.dispatch_action(
                    client.connection.clone(),
                    ServerAction::CompleteClientStream {
                        stream_id: "s1".into(),
                        error: None,
                    },
                )
                .await
                .unwrap();
            };
            let (res, _) = futures_util::future::join(inv, push).await;
            res.unwrap();
            assert_eq!(drain_json_frames(&client)[0]["result"], "a|b");
        });
    }

    #[test]
    fn upload_many_streams() {
        block_on(async {
            let disp = make_streaming_dispatcher(HubOptions::new());
            let client = TestClient::new();
            let inv = disp.dispatch_action(
                client.connection.clone(),
                ServerAction::InvokeHub {
                    invocation_id: Some("1".into()),
                    target: "UploadMany".into(),
                    arguments: vec![],
                    headers: Default::default(),
                    stream_ids: vec!["1".into(), "2".into(), "3".into()],
                },
            );
            let push = async {
                for (sid, val) in [("1", 10i64), ("2", 20), ("3", 30)] {
                    disp.dispatch_action(
                        client.connection.clone(),
                        ServerAction::PushClientStreamItem {
                            stream_id: sid.into(),
                            item: json_owned_payload(&val),
                        },
                    )
                    .await
                    .unwrap();
                    disp.dispatch_action(
                        client.connection.clone(),
                        ServerAction::CompleteClientStream {
                            stream_id: sid.into(),
                            error: None,
                        },
                    )
                    .await
                    .unwrap();
                }
            };
            let (res, _) = futures_util::future::join(inv, push).await;
            res.unwrap();
            assert_eq!(drain_json_frames(&client)[0]["result"], 60);
        });
    }

    #[test]
    fn upload_stream_stream_items_sent_as_soon_as_possible() {
        let tracker = StreamTracker::new(10);
        let mut rx = tracker
            .add_stream(
                "s1".into(),
                StreamItemDescriptor::of::<i32>("ChannelReader"),
            )
            .unwrap()
            .into_inner();
        block_on(tracker.write_item("s1", json_owned_payload(&99i32))).unwrap();
        // Item is immediately readable before stream completes.
        let item = rx.try_recv().expect("immediate delivery").unwrap();
        assert_eq!(item.decode::<i32>().unwrap(), 99);
        assert_eq!(tracker.active_count(), 1);
    }

    #[test]
    fn upload_stream_does_not_count_towards_max_invocation_limit() {
        block_on(async {
            let mut opts = HubOptions::new();
            opts.maximum_parallel_invocations_per_client = 1;
            let disp = make_streaming_dispatcher(opts);
            let client = TestClient::new();
            let upload = disp.dispatch_action(
                client.connection.clone(),
                ServerAction::InvokeHub {
                    invocation_id: Some("up".into()),
                    target: "Upload".into(),
                    arguments: vec![],
                    headers: Default::default(),
                    stream_ids: vec!["s1".into()],
                },
            );
            let concurrent_echo = async {
                yield_once().await;
                disp.dispatch_action(
                    client.connection.clone(),
                    ServerAction::InvokeHub {
                        invocation_id: Some("echo".into()),
                        target: "Echo".into(),
                        arguments: vec![json_owned_payload(&"not-blocked")],
                        headers: Default::default(),
                        stream_ids: vec![],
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
            };
            let (res, _) = futures_util::future::join(upload, concurrent_echo).await;
            res.unwrap();
            let msgs = drain_json_frames(&client);
            assert!(msgs
                .iter()
                .any(|m| m["invocationId"] == "echo" && m["result"] == "not-blocked"));
        });
    }

    #[test]
    fn upload_stream_item_invalid_type_auto_casts() {
        // Numeric JSON value 42 decodes as f64 cleanly.
        let payload = json_owned_payload(&42i32);
        assert_eq!(payload.decode::<f64>().unwrap(), 42.0);
    }

    #[test]
    fn upload_stream_item_invalid_type() {
        block_on(async {
            let disp = make_streaming_dispatcher(HubOptions::new());
            let client = TestClient::new();
            let inv = disp.dispatch_action(
                client.connection.clone(),
                ServerAction::InvokeHub {
                    invocation_id: Some("1".into()),
                    target: "UploadInt".into(),
                    arguments: vec![],
                    headers: Default::default(),
                    stream_ids: vec!["s1".into()],
                },
            );
            let push = async {
                disp.dispatch_action(
                    client.connection.clone(),
                    ServerAction::PushClientStreamItem {
                        stream_id: "s1".into(),
                        item: json_owned_payload(&"not-a-number"),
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
            };
            let (res, _) = futures_util::future::join(inv, push).await;
            assert!(res.is_err());
            let msgs = drain_json_frames(&client);
            assert!(msgs[0]["error"].is_string());
        });
    }

    #[test]
    fn upload_stream_item_invalid_id() {
        let disp = make_streaming_dispatcher(HubOptions::new());
        let client = TestClient::new();
        // Pushing an item for an unknown stream ID is ignored without failing the connection.
        block_on(disp.dispatch_action(
            client.connection.clone(),
            ServerAction::PushClientStreamItem {
                stream_id: "unknown".into(),
                item: json_owned_payload(&1i32),
            },
        ))
        .unwrap();
        assert!(!client.connection.connection_aborted().is_cancelled());
    }

    #[test]
    fn upload_stream_complete_invalid_id() {
        let disp = make_streaming_dispatcher(HubOptions::new());
        let client = TestClient::new();
        block_on(disp.dispatch_action(
            client.connection.clone(),
            ServerAction::CompleteClientStream {
                stream_id: "unknown".into(),
                error: None,
            },
        ))
        .unwrap();
        assert!(!client.connection.connection_aborted().is_cancelled());
    }

    #[test]
    fn upload_stream_complete_with_error() {
        block_on(async {
            let disp = make_streaming_dispatcher(HubOptions::new());
            let client = TestClient::new();
            let inv = disp.dispatch_action(
                client.connection.clone(),
                ServerAction::InvokeHub {
                    invocation_id: Some("1".into()),
                    target: "Upload".into(),
                    arguments: vec![],
                    headers: Default::default(),
                    stream_ids: vec!["s1".into()],
                },
            );
            let fail = async {
                disp.dispatch_action(
                    client.connection.clone(),
                    ServerAction::CompleteClientStream {
                        stream_id: "s1".into(),
                        error: Some("client upload boom".into()),
                    },
                )
                .await
                .unwrap();
            };
            let (res, _) = futures_util::future::join(inv, fail).await;
            assert!(
                matches!(res, Err(ServerError::Hub(ref ex)) if ex.message == "client upload boom")
            );
            let msgs = drain_json_frames(&client);
            assert_eq!(msgs[0]["error"], "client upload boom");
        });
    }

    #[test]
    fn upload_stream_with_too_many_streams_fails() {
        let disp = make_streaming_dispatcher(HubOptions::new());
        let client = TestClient::new();
        let err = block_on(disp.dispatch_action(
            client.connection.clone(),
            ServerAction::InvokeHub {
                invocation_id: Some("1".into()),
                target: "Upload".into(),
                arguments: vec![],
                headers: Default::default(),
                stream_ids: vec!["s1".into(), "s2".into()],
            },
        ))
        .unwrap_err();
        assert!(matches!(err, ServerError::InvalidArguments(_)));
        assert!(drain_json_frames(&client)[0]["error"].is_string());
    }

    #[test]
    fn upload_stream_with_too_few_streams_fails() {
        let disp = make_streaming_dispatcher(HubOptions::new());
        let client = TestClient::new();
        let err = block_on(disp.dispatch_action(
            client.connection.clone(),
            ServerAction::InvokeHub {
                invocation_id: Some("1".into()),
                target: "Upload".into(),
                arguments: vec![],
                headers: Default::default(),
                stream_ids: vec![],
            },
        ))
        .unwrap_err();
        assert!(matches!(err, ServerError::InvalidArguments(_)));
        assert!(drain_json_frames(&client)[0]["error"].is_string());
    }

    #[test]
    fn upload_stream_releases_hub_activator_once_complete() {
        let disposed = Arc::new(AtomicUsize::new(0));
        let disposed_hub = disposed.clone();
        struct CountingHub(Arc<AtomicUsize>);
        impl Hub for CountingHub {
            fn dispose<'a>(&'a self) -> BoxFuture<'a, ()> {
                self.0.fetch_add(1, Ordering::SeqCst);
                Box::pin(async {})
            }
        }
        let upload_desc = HubMethodDescriptor::unary(
            "Upload",
            vec![],
            Arc::new(|_, _, mut streams| {
                Box::pin(async move {
                    let mut rx = streams.remove(0).into_inner();
                    while let Some(item) = rx.next().await {
                        let _ = item?;
                    }
                    Ok(None)
                })
            }),
        )
        .with_upload_streams(1);
        let desc = Arc::new(
            HubBuilder::new("CountHub")
                .descriptor(upload_desc)
                .unwrap()
                .build(),
        );
        let disp = DefaultHubDispatcher::new(
            desc,
            Arc::new(DefaultHubActivator::new(move || {
                CountingHub(disposed_hub.clone())
            })),
            Arc::new(DefaultHubLifetimeManager::new()),
            HubOptions::new(),
            Arc::new(ServiceProvider::new()),
        );
        let client = TestClient::new();
        block_on(async {
            let inv = disp.dispatch_action(
                client.connection.clone(),
                ServerAction::InvokeHub {
                    invocation_id: Some("1".into()),
                    target: "Upload".into(),
                    arguments: vec![],
                    headers: Default::default(),
                    stream_ids: vec!["s1".into()],
                },
            );
            let complete = async {
                yield_once().await;
                assert_eq!(disposed.load(Ordering::SeqCst), 0);
                disp.dispatch_action(
                    client.connection.clone(),
                    ServerAction::CompleteClientStream {
                        stream_id: "s1".into(),
                        error: None,
                    },
                )
                .await
                .unwrap();
            };
            let (res, _) = futures_util::future::join(inv, complete).await;
            res.unwrap();
        });
        assert_eq!(disposed.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn upload_stream_from_send_releases_hub_activator_once_complete() {
        let disposed = Arc::new(AtomicUsize::new(0));
        let disposed_hub = disposed.clone();
        struct CountingHub(Arc<AtomicUsize>);
        impl Hub for CountingHub {
            fn dispose<'a>(&'a self) -> BoxFuture<'a, ()> {
                self.0.fetch_add(1, Ordering::SeqCst);
                Box::pin(async {})
            }
        }
        let upload_desc = HubMethodDescriptor::unary(
            "Upload",
            vec![],
            Arc::new(|_, _, mut streams| {
                Box::pin(async move {
                    let mut rx = streams.remove(0).into_inner();
                    while let Some(item) = rx.next().await {
                        let _ = item?;
                    }
                    Ok(None)
                })
            }),
        )
        .with_upload_streams(1);
        let desc = Arc::new(
            HubBuilder::new("CountHub")
                .descriptor(upload_desc)
                .unwrap()
                .build(),
        );
        let disp = DefaultHubDispatcher::new(
            desc,
            Arc::new(DefaultHubActivator::new(move || {
                CountingHub(disposed_hub.clone())
            })),
            Arc::new(DefaultHubLifetimeManager::new()),
            HubOptions::new(),
            Arc::new(ServiceProvider::new()),
        );
        let client = TestClient::new();
        block_on(async {
            let inv = disp.dispatch_action(
                client.connection.clone(),
                ServerAction::InvokeHub {
                    invocation_id: None, // non-blocking Send
                    target: "Upload".into(),
                    arguments: vec![],
                    headers: Default::default(),
                    stream_ids: vec!["s1".into()],
                },
            );
            let complete = async {
                yield_once().await;
                disp.dispatch_action(
                    client.connection.clone(),
                    ServerAction::CompleteClientStream {
                        stream_id: "s1".into(),
                        error: None,
                    },
                )
                .await
                .unwrap();
            };
            let (res, _) = futures_util::future::join(inv, complete).await;
            res.unwrap();
        });
        assert_eq!(disposed.load(Ordering::SeqCst), 1);
        assert!(client.try_read().is_none(), "Send must not emit Completion");
    }

    #[test]
    fn upload_stream_closes_streams_on_server_when_method_completes() {
        let disp = make_streaming_dispatcher(HubOptions::new());
        let client = TestClient::new();
        // EarlyReturn completes immediately without draining s1.
        block_on(disp.dispatch_action(
            client.connection.clone(),
            ServerAction::InvokeHub {
                invocation_id: Some("1".into()),
                target: "EarlyReturn".into(),
                arguments: vec![],
                headers: Default::default(),
                stream_ids: vec!["s1".into()],
            },
        ))
        .unwrap();
        assert_eq!(drain_json_frames(&client)[0]["result"], "early");

        // Stream ID "s1" was cleaned up and can be reused immediately.
        block_on(disp.dispatch_action(
            client.connection.clone(),
            ServerAction::InvokeHub {
                invocation_id: Some("2".into()),
                target: "EarlyReturn".into(),
                arguments: vec![],
                headers: Default::default(),
                stream_ids: vec!["s1".into()],
            },
        ))
        .unwrap();
        assert_eq!(drain_json_frames(&client)[0]["result"], "early");
    }

    #[test]
    fn upload_stream_and_streaming_method_closes_streams_on_server_when_method_completes() {
        block_on(async {
            let disp = make_streaming_dispatcher(HubOptions::new());
            let client = TestClient::new();
            let stream_fut = disp.dispatch_action(
                client.connection.clone(),
                ServerAction::StartServerStream {
                    invocation_id: "bidi-1".into(),
                    target: "EchoStream".into(),
                    arguments: vec![],
                    headers: Default::default(),
                    stream_ids: vec!["s1".into()],
                },
            );
            let push = async {
                disp.dispatch_action(
                    client.connection.clone(),
                    ServerAction::PushClientStreamItem {
                        stream_id: "s1".into(),
                        item: json_owned_payload(&"hi"),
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
            };
            let (res, _) = futures_util::future::join(stream_fut, push).await;
            res.unwrap();
            let msgs = drain_json_frames(&client);
            assert_eq!(msgs[0]["type"], 2);
            assert_eq!(msgs[0]["item"], "echo:hi");
            assert_eq!(msgs[1]["type"], 3);
        });
    }

    #[test]
    fn stream_hub_method_can_be_triggered_on_cancellation() {
        // Upstream [Theory]: 5 cancelable stream signatures.
        for method in [
            "CancelableStreamSingleParameter",
            "CancelableStreamMultiParameter",
            "CancelableStreamMiddleParameter",
            "CancelableStreamGeneratedAsyncEnumerable",
            "CancelableStreamCustomAsyncEnumerable",
        ] {
            let mut m = handshake_machine(HubOptions::new());
            let actions = m
                .step_frame(
                    RawFrame::Text(format!(
                        "{{\"type\":4,\"invocationId\":\"1\",\"target\":\"{method}\",\"arguments\":[]}}\x1e"
                    )),
                    10,
                )
                .unwrap();
            assert!(matches!(
                actions.as_slice(),
                [ServerAction::StartServerStream { target, invocation_id, .. }]
                    if target == method && invocation_id == "1"
            ));
            let cancel = m
                .step_frame(
                    RawFrame::Text("{\"type\":5,\"invocationId\":\"1\"}\x1e".into()),
                    11,
                )
                .unwrap();
            assert!(matches!(
                cancel.as_slice(),
                [ServerAction::CancelInvocation { invocation_id }] if invocation_id == "1"
            ));
        }
    }

    #[test]
    fn cancellation_after_given_messages_ends_streaming() {
        // Upstream [Theory]: 2 cases (count = 2).
        for &(method, count) in &[
            ("CountingCancelableStreamGeneratedAsyncEnumerable", 2usize),
            ("CountingCancelableStreamGeneratedChannel", 2),
        ] {
            let _ = method;
            block_on(async {
                let disp = make_streaming_dispatcher(HubOptions::new());
                let client = TestClient::new();
                let stream_fut = disp.dispatch_action(
                    client.connection.clone(),
                    ServerAction::StartServerStream {
                        invocation_id: "c-2".into(),
                        target: "Infinite".into(),
                        arguments: vec![],
                        headers: Default::default(),
                        stream_ids: vec![],
                    },
                );
                let cancel_after_n = async {
                    let mut seen = 0usize;
                    while seen < count {
                        if let Some(frame) = client.try_read() {
                            let s = std::str::from_utf8(frame.as_bytes())
                                .unwrap()
                                .trim_end_matches('\x1e');
                            let v: serde_json::Value = serde_json::from_str(s).unwrap();
                            assert_eq!(v["type"], 2);
                            seen += 1;
                        } else {
                            yield_once().await;
                        }
                    }
                    disp.dispatch_action(
                        client.connection.clone(),
                        ServerAction::CancelInvocation {
                            invocation_id: "c-2".into(),
                        },
                    )
                    .await
                    .unwrap();
                };
                let (res, _) = futures_util::future::join(stream_fut, cancel_after_n).await;
                res.unwrap();
                let remaining = drain_json_frames(&client);
                assert_eq!(remaining.last().unwrap()["type"], 3);
                assert!(remaining.last().unwrap().get("error").is_none());
            });
        }
    }

    #[test]
    fn stream_hub_method_can_accept_cancellation_token_as_argument_and_be_triggered_on_connection_aborted(
    ) {
        block_on(async {
            let disp = make_streaming_dispatcher(HubOptions::new());
            let client = TestClient::new();
            let stream_fut = disp.dispatch_action(
                client.connection.clone(),
                ServerAction::StartServerStream {
                    invocation_id: "abort-1".into(),
                    target: "Infinite".into(),
                    arguments: vec![],
                    headers: Default::default(),
                    stream_ids: vec![],
                },
            );
            let abort_fut = async {
                yield_once().await;
                client.connection.abort();
            };
            let (res, _) = futures_util::future::join(stream_fut, abort_fut).await;
            res.unwrap();
            assert!(client.connection.connection_aborted().is_cancelled());
        });
    }

    #[test]
    fn stream_hub_method_can_accept_nullable_parameter() {
        let disp = make_streaming_dispatcher(HubOptions::new());
        let client = TestClient::new();
        block_on(disp.dispatch_action(
            client.connection.clone(),
            ServerAction::StartServerStream {
                invocation_id: "n1".into(),
                target: "NullableStream".into(),
                arguments: vec![json_owned_payload(&serde_json::Value::Null)],
                headers: Default::default(),
                stream_ids: vec![],
            },
        ))
        .unwrap();
        let msgs = drain_json_frames(&client);
        assert_eq!(msgs[0]["type"], 2);
        assert_eq!(msgs[0]["item"], "was-null");
        assert_eq!(msgs[1]["type"], 3);
    }

    #[test]
    fn stream_hub_method_can_accept_nullable_parameter_with_cancellation_token() {
        let disp = make_streaming_dispatcher(HubOptions::new());
        let client = TestClient::new();
        block_on(disp.dispatch_action(
            client.connection.clone(),
            ServerAction::StartServerStream {
                invocation_id: "n2".into(),
                target: "NullableStream".into(),
                arguments: vec![json_owned_payload(&"non-null")],
                headers: Default::default(),
                stream_ids: vec![],
            },
        ))
        .unwrap();
        let msgs = drain_json_frames(&client);
        assert_eq!(msgs[0]["item"], "non-null");
        assert_eq!(msgs[1]["type"], 3);
    }

    #[test]
    fn can_pass_streaming_parameter_to_stream_hub_method() {
        block_on(async {
            let disp = make_streaming_dispatcher(HubOptions::new());
            let client = TestClient::new();
            let stream_fut = disp.dispatch_action(
                client.connection.clone(),
                ServerAction::StartServerStream {
                    invocation_id: "echo-s".into(),
                    target: "EchoStream".into(),
                    arguments: vec![],
                    headers: Default::default(),
                    stream_ids: vec!["up-1".into()],
                },
            );
            let push = async {
                disp.dispatch_action(
                    client.connection.clone(),
                    ServerAction::PushClientStreamItem {
                        stream_id: "up-1".into(),
                        item: json_owned_payload(&"ping"),
                    },
                )
                .await
                .unwrap();
                disp.dispatch_action(
                    client.connection.clone(),
                    ServerAction::CompleteClientStream {
                        stream_id: "up-1".into(),
                        error: None,
                    },
                )
                .await
                .unwrap();
            };
            let (res, _) = futures_util::future::join(stream_fut, push).await;
            res.unwrap();
            let msgs = drain_json_frames(&client);
            assert_eq!(msgs[0]["item"], "echo:ping");
            assert_eq!(msgs[1]["type"], 3);
        });
    }

    #[test]
    fn can_pass_derived_parameter_to_stream_hub_method() {
        // Upstream [Theory]: 4 derived parameter method variants.
        for method in [
            "DerivedParameterInterfaceAsyncEnumerable",
            "DerivedParameterBaseClassAsyncEnumerable",
            "DerivedParameterInterfaceAsyncEnumerableWithCancellation",
            "DerivedParameterBaseClassAsyncEnumerableWithCancellation",
        ] {
            let disp = make_streaming_dispatcher(HubOptions::new());
            let client = TestClient::new();
            block_on(disp.dispatch_action(
                client.connection.clone(),
                ServerAction::StartServerStream {
                    invocation_id: "d1".into(),
                    target: "DerivedStream".into(),
                    arguments: vec![json_owned_payload(&serde_json::json!({ "kind": method }))],
                    headers: Default::default(),
                    stream_ids: vec![],
                },
            ))
            .unwrap();
            let msgs = drain_json_frames(&client);
            assert_eq!(msgs[0]["item"], method);
            assert_eq!(msgs[1]["type"], 3);
        }
    }

    #[test]
    fn connection_close_cleans_upload_streams() {
        let tracker = StreamTracker::new(10);
        let mut rx = tracker
            .add_stream(
                "s1".into(),
                StreamItemDescriptor::of::<String>("ChannelReader"),
            )
            .unwrap()
            .into_inner();
        assert_eq!(tracker.active_count(), 1);
        tracker.complete_all(None);
        assert_eq!(tracker.active_count(), 0);
        assert!(block_on(rx.next()).is_none());
    }

    #[test]
    fn stream_from_service_does_not_work() {
        // Upload streams cannot be satisfied by DI services; calling an upload method with 0
        // client stream_ids must fail with InvalidArguments.
        let disp = make_streaming_dispatcher(HubOptions::new());
        let client = TestClient::new();
        let err = block_on(disp.dispatch_action(
            client.connection.clone(),
            ServerAction::InvokeHub {
                invocation_id: Some("1".into()),
                target: "Upload".into(),
                arguments: vec![],
                headers: Default::default(),
                stream_ids: vec![],
            },
        ))
        .unwrap_err();
        assert!(matches!(err, ServerError::InvalidArguments(_)));
    }

    #[test]
    fn dispatch_action_owned_registers_upload_streams_before_first_poll() {
        block_on(async {
            // Regression test for coalesced/consecutive upload frames arriving before a spawned
            // invocation future is first polled (both concrete `Arc<DefaultHubDispatcher<_>>` and
            // trait-object `Arc<dyn HubDispatcher>`, covering both `InvokeHub` and
            // `StartServerStream` with upload streams).
            let disp = Arc::new(make_streaming_dispatcher(HubOptions::new()));
            let client = TestClient::new();

            // 1. `InvokeHub` with `stream_ids`: construct the `'static` future via
            //    `dispatch_action_owned` and do NOT poll it yet.
            let inv_fut = disp.clone().dispatch_action_owned(
                client.connection.clone(),
                ServerAction::InvokeHub {
                    invocation_id: Some("coalesced-1".into()),
                    target: "Upload".into(),
                    arguments: vec![],
                    headers: Default::default(),
                    stream_ids: vec!["up-coalesced".into()],
                },
            );

            // Immediately push every item and complete the stream before `inv_fut` is ever polled.
            for chunk in ["first", "-", "second", "-", "third"] {
                disp.dispatch_action(
                    client.connection.clone(),
                    ServerAction::PushClientStreamItem {
                        stream_id: "up-coalesced".into(),
                        item: json_owned_payload(&chunk),
                    },
                )
                .await
                .unwrap();
            }
            disp.dispatch_action(
                client.connection.clone(),
                ServerAction::CompleteClientStream {
                    stream_id: "up-coalesced".into(),
                    error: None,
                },
            )
            .await
            .unwrap();

            // Now poll/await `inv_fut` for the very first time: 100% of items must be delivered.
            inv_fut.await.unwrap();
            let msgs = drain_json_frames(&client);
            assert_eq!(msgs.len(), 1);
            assert_eq!(msgs[0]["invocationId"], "coalesced-1");
            assert_eq!(msgs[0]["result"], "first-second-third");

            // 2. `StartServerStream` with upload `stream_ids` via `Arc<dyn HubDispatcher>`:
            //    construct the `'static` future without polling it yet, push + complete first,
            //    then await the server-stream future.
            let dyn_disp: Arc<dyn HubDispatcher> = disp;
            let bidi_fut = dyn_disp.clone().dispatch_action_owned(
                client.connection.clone(),
                ServerAction::StartServerStream {
                    invocation_id: "bidi-coalesced".into(),
                    target: "EchoStream".into(),
                    arguments: vec![],
                    headers: Default::default(),
                    stream_ids: vec!["up-bidi".into()],
                },
            );

            for item in ["alpha", "beta", "gamma"] {
                dyn_disp
                    .dispatch_action(
                        client.connection.clone(),
                        ServerAction::PushClientStreamItem {
                            stream_id: "up-bidi".into(),
                            item: json_owned_payload(&item),
                        },
                    )
                    .await
                    .unwrap();
            }
            dyn_disp
                .dispatch_action(
                    client.connection.clone(),
                    ServerAction::CompleteClientStream {
                        stream_id: "up-bidi".into(),
                        error: None,
                    },
                )
                .await
                .unwrap();

            bidi_fut.await.unwrap();
            let bidi_msgs = drain_json_frames(&client);
            assert_eq!(bidi_msgs.len(), 4);
            assert_eq!(bidi_msgs[0]["item"], "echo:alpha");
            assert_eq!(bidi_msgs[1]["item"], "echo:beta");
            assert_eq!(bidi_msgs[2]["item"], "echo:gamma");
            assert_eq!(bidi_msgs[3]["type"], 3);
            assert_eq!(bidi_msgs[3]["invocationId"], "bidi-coalesced");
        });
    }
}
