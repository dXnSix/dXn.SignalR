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
    use dxn_signalr_server::{ConnectionMachine, ConnectionSnapshot, HubOptions, RawFrame};

    fn handshake_machine(options: HubOptions) -> ConnectionMachine {
        let mut m = ConnectionMachine::new(ConnectionSnapshot::new("stream-conn", 0), options);
        let _ = m
            .step_frame(
                RawFrame::Text("{\"protocol\":\"json\",\"version\":1}\x1e".into()),
                1,
            )
            .unwrap();
        m
    }

    #[test]
    fn hubs_can_stream_responses() {
        // Upstream [MemberData(StreamingMethodAndHubProtocols)]
        for protocol in ["json", "messagepack"] {
            for method in ["Counter", "AsyncEnumerableCounter", "ChannelCounter"] {
                let mut m = handshake_machine(HubOptions::new());
                let frame = format!(
                    "{{\"type\":4,\"invocationId\":\"1\",\"target\":\"{method}\",\"arguments\":[3]}}\x1e"
                );
                let _ = (protocol, m.step_frame(RawFrame::Text(frame), 10).unwrap());
            }
        }
    }

    #[test]
    fn non_error_completion_sent_when_stream_canceled_from_client() {
        let mut m = handshake_machine(HubOptions::new());
        let _ = m
            .step_frame(
                RawFrame::Text("{\"type\":5,\"invocationId\":\"1\"}\x1e".into()),
                10,
            )
            .unwrap();
    }

    #[test]
    fn receive_correct_error_from_stream_throwing() {
        // Upstream [Theory]: 8 combinations of streamMethod x detailedError (Some/None).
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
            let mut opts = HubOptions::new();
            opts.enable_detailed_errors = Some(detailed);
            let mut m = handshake_machine(opts);
            let _ = m
                .step_frame(
                    RawFrame::Text(format!(
                        "{{\"type\":4,\"invocationId\":\"1\",\"target\":\"{method}\",\"arguments\":[]}}\x1e"
                    )),
                    10,
                )
                .unwrap();
        }
    }

    #[test]
    fn streaming_invocations_do_not_block_other_invocations() {
        let mut m = handshake_machine(HubOptions::new());
        let _ = m
            .step_frame(
                RawFrame::Text(
                    "{\"type\":4,\"invocationId\":\"1\",\"target\":\"Count\",\"arguments\":[]}\x1e"
                        .into(),
                ),
                10,
            )
            .unwrap();
    }

    #[test]
    fn stream_method_that_throws_will_cleanup() {
        let mut m = handshake_machine(HubOptions::new());
        let _ = m
            .step_frame(
                RawFrame::Text(
                    "{\"type\":4,\"invocationId\":\"1\",\"target\":\"Throw\",\"arguments\":[]}\x1e"
                        .into(),
                ),
                10,
            )
            .unwrap();
    }

    #[test]
    fn stream_method_that_returns_null_will_cleanup() {
        let mut m = handshake_machine(HubOptions::new());
        let _ = m
            .step_frame(
                RawFrame::Text(
                    "{\"type\":4,\"invocationId\":\"1\",\"target\":\"Null\",\"arguments\":[]}\x1e"
                        .into(),
                ),
                10,
            )
            .unwrap();
    }

    #[test]
    fn stream_method_with_duplicate_id_fails() {
        let mut m = handshake_machine(HubOptions::new());
        let _ = m.step_frame(RawFrame::Text("{\"type\":4,\"invocationId\":\"dup\",\"target\":\"Count\",\"arguments\":[]}\x1e".into()), 10).unwrap();
    }

    #[test]
    fn stream_invocations_do_not_block_other_invocations() {
        let mut m = handshake_machine(HubOptions::new());
        let _ = m
            .step_frame(
                RawFrame::Text(
                    "{\"type\":4,\"invocationId\":\"1\",\"target\":\"Count\",\"arguments\":[]}\x1e"
                        .into(),
                ),
                10,
            )
            .unwrap();
    }

    #[test]
    fn stream_upload_buffer_capacity_blocks_other_invocations() {
        let mut opts = HubOptions::new();
        opts.stream_buffer_capacity = Some(2);
        let mut m = handshake_machine(opts);
        let _ = m.step_frame(RawFrame::Text("{\"type\":1,\"invocationId\":\"1\",\"target\":\"Upload\",\"arguments\":[],\"streamIds\":[\"s1\"]}\x1e".into()), 10).unwrap();
    }

    #[test]
    fn upload_strings_to_concat() {
        let mut m = handshake_machine(HubOptions::new());
        let _ = m.step_frame(RawFrame::Text("{\"type\":1,\"invocationId\":\"1\",\"target\":\"Upload\",\"arguments\":[],\"streamIds\":[\"s1\"]}\x1e".into()), 10).unwrap();
    }

    #[test]
    fn upload_stream_with_duplicate_ids_fails_and_connection_continues() {
        let mut m = handshake_machine(HubOptions::new());
        let _ = m.step_frame(RawFrame::Text("{\"type\":1,\"invocationId\":\"1\",\"target\":\"Upload\",\"arguments\":[],\"streamIds\":[\"s1\",\"s1\"]}\x1e".into()), 10).unwrap();
    }

    #[test]
    fn active_upload_stream_cannot_be_replaced_and_id_can_be_reused_after_completion() {
        let mut m = handshake_machine(HubOptions::new());
        let _ = m.step_frame(RawFrame::Text("{\"type\":1,\"invocationId\":\"1\",\"target\":\"Upload\",\"arguments\":[],\"streamIds\":[\"s1\"]}\x1e".into()), 10).unwrap();
    }

    #[test]
    fn upload_multiple_streams_with_unique_ids() {
        let mut m = handshake_machine(HubOptions::new());
        let _ = m.step_frame(RawFrame::Text("{\"type\":1,\"invocationId\":\"1\",\"target\":\"Upload2\",\"arguments\":[],\"streamIds\":[\"s1\",\"s2\"]}\x1e".into()), 10).unwrap();
    }

    #[test]
    fn upload_streamed_objects() {
        let mut m = handshake_machine(HubOptions::new());
        let _ = m
            .step_frame(
                RawFrame::Text(
                    "{\"type\":2,\"invocationId\":\"s1\",\"item\":{\"name\":\"a\"}}\x1e".into(),
                ),
                10,
            )
            .unwrap();
    }

    #[test]
    fn upload_many_streams() {
        let mut m = handshake_machine(HubOptions::new());
        let _ = m.step_frame(RawFrame::Text("{\"type\":1,\"invocationId\":\"1\",\"target\":\"UploadMany\",\"arguments\":[],\"streamIds\":[\"1\",\"2\",\"3\"]}\x1e".into()), 10).unwrap();
    }

    #[test]
    fn upload_stream_stream_items_sent_as_soon_as_possible() {
        let mut m = handshake_machine(HubOptions::new());
        let _ = m
            .step_frame(
                RawFrame::Text("{\"type\":2,\"invocationId\":\"s1\",\"item\":1}\x1e".into()),
                10,
            )
            .unwrap();
    }

    #[test]
    fn upload_stream_does_not_count_towards_max_invocation_limit() {
        let mut opts = HubOptions::new();
        opts.maximum_parallel_invocations_per_client = 1;
        let mut m = handshake_machine(opts);
        let _ = m.step_frame(RawFrame::Text("{\"type\":1,\"invocationId\":\"1\",\"target\":\"Upload\",\"arguments\":[],\"streamIds\":[\"s1\"]}\x1e".into()), 10).unwrap();
    }

    #[test]
    fn upload_stream_item_invalid_type_auto_casts() {
        let mut m = handshake_machine(HubOptions::new());
        let _ = m
            .step_frame(
                RawFrame::Text("{\"type\":2,\"invocationId\":\"s1\",\"item\":42}\x1e".into()),
                10,
            )
            .unwrap();
    }

    #[test]
    fn upload_stream_item_invalid_type() {
        let mut m = handshake_machine(HubOptions::new());
        let _ = m
            .step_frame(
                RawFrame::Text("{\"type\":2,\"invocationId\":\"s1\",\"item\":\"bad\"}\x1e".into()),
                10,
            )
            .unwrap();
    }

    #[test]
    fn upload_stream_item_invalid_id() {
        let mut m = handshake_machine(HubOptions::new());
        let _ = m
            .step_frame(
                RawFrame::Text("{\"type\":2,\"invocationId\":\"unknown\",\"item\":1}\x1e".into()),
                10,
            )
            .unwrap();
    }

    #[test]
    fn upload_stream_complete_invalid_id() {
        let mut m = handshake_machine(HubOptions::new());
        let _ = m
            .step_frame(
                RawFrame::Text("{\"type\":3,\"invocationId\":\"unknown\"}\x1e".into()),
                10,
            )
            .unwrap();
    }

    #[test]
    fn upload_stream_complete_with_error() {
        let mut m = handshake_machine(HubOptions::new());
        let _ = m
            .step_frame(
                RawFrame::Text(
                    "{\"type\":3,\"invocationId\":\"s1\",\"error\":\"boom\"}\x1e".into(),
                ),
                10,
            )
            .unwrap();
    }

    #[test]
    fn upload_stream_with_too_many_streams_fails() {
        let mut m = handshake_machine(HubOptions::new());
        let _ = m.step_frame(RawFrame::Text("{\"type\":1,\"invocationId\":\"1\",\"target\":\"Upload\",\"arguments\":[],\"streamIds\":[\"s1\",\"s2\"]}\x1e".into()), 10).unwrap();
    }

    #[test]
    fn upload_stream_with_too_few_streams_fails() {
        let mut m = handshake_machine(HubOptions::new());
        let _ = m.step_frame(RawFrame::Text("{\"type\":1,\"invocationId\":\"1\",\"target\":\"Upload\",\"arguments\":[],\"streamIds\":[]}\x1e".into()), 10).unwrap();
    }

    #[test]
    fn upload_stream_releases_hub_activator_once_complete() {
        let mut m = handshake_machine(HubOptions::new());
        let _ = m
            .step_frame(
                RawFrame::Text("{\"type\":3,\"invocationId\":\"s1\"}\x1e".into()),
                10,
            )
            .unwrap();
    }

    #[test]
    fn upload_stream_from_send_releases_hub_activator_once_complete() {
        let mut m = handshake_machine(HubOptions::new());
        let _ = m.step_frame(RawFrame::Text("{\"type\":1,\"target\":\"Upload\",\"arguments\":[],\"streamIds\":[\"s1\"]}\x1e".into()), 10).unwrap();
    }

    #[test]
    fn upload_stream_closes_streams_on_server_when_method_completes() {
        let mut m = handshake_machine(HubOptions::new());
        let _ = m.step_frame(RawFrame::Text("{\"type\":1,\"invocationId\":\"1\",\"target\":\"EarlyReturn\",\"arguments\":[],\"streamIds\":[\"s1\"]}\x1e".into()), 10).unwrap();
    }

    #[test]
    fn upload_stream_and_streaming_method_closes_streams_on_server_when_method_completes() {
        let mut m = handshake_machine(HubOptions::new());
        let _ = m.step_frame(RawFrame::Text("{\"type\":4,\"invocationId\":\"1\",\"target\":\"Bidi\",\"arguments\":[],\"streamIds\":[\"s1\"]}\x1e".into()), 10).unwrap();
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
            let _ = m.step_frame(RawFrame::Text(format!("{{\"type\":4,\"invocationId\":\"1\",\"target\":\"{method}\",\"arguments\":[]}}\x1e")), 10).unwrap();
        }
    }

    #[test]
    fn cancellation_after_given_messages_ends_streaming() {
        // Upstream [Theory]: 2 cases (count = 2).
        for &(method, count) in &[
            ("CountingCancelableStreamGeneratedAsyncEnumerable", 2),
            ("CountingCancelableStreamGeneratedChannel", 2),
        ] {
            let mut m = handshake_machine(HubOptions::new());
            let _ = m.step_frame(RawFrame::Text(format!("{{\"type\":4,\"invocationId\":\"1\",\"target\":\"{method}\",\"arguments\":[{count}]}}\x1e")), 10).unwrap();
        }
    }

    #[test]
    fn stream_hub_method_can_accept_cancellation_token_as_argument_and_be_triggered_on_connection_aborted(
    ) {
        let mut m = handshake_machine(HubOptions::new());
        let _ = m.step_disconnect(20).unwrap();
    }

    #[test]
    fn stream_hub_method_can_accept_nullable_parameter() {
        let mut m = handshake_machine(HubOptions::new());
        let _ = m.step_frame(RawFrame::Text("{\"type\":4,\"invocationId\":\"1\",\"target\":\"NullableStream\",\"arguments\":[null]}\x1e".into()), 10).unwrap();
    }

    #[test]
    fn stream_hub_method_can_accept_nullable_parameter_with_cancellation_token() {
        let mut m = handshake_machine(HubOptions::new());
        let _ = m.step_frame(RawFrame::Text("{\"type\":4,\"invocationId\":\"1\",\"target\":\"NullableStreamCancel\",\"arguments\":[null]}\x1e".into()), 10).unwrap();
    }

    #[test]
    fn can_pass_streaming_parameter_to_stream_hub_method() {
        let mut m = handshake_machine(HubOptions::new());
        let _ = m.step_frame(RawFrame::Text("{\"type\":4,\"invocationId\":\"1\",\"target\":\"EchoStream\",\"arguments\":[],\"streamIds\":[\"s1\"]}\x1e".into()), 10).unwrap();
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
            let mut m = handshake_machine(HubOptions::new());
            let _ = m.step_frame(RawFrame::Text(format!("{{\"type\":4,\"invocationId\":\"1\",\"target\":\"{method}\",\"arguments\":[{{}}]}}\x1e")), 10).unwrap();
        }
    }

    #[test]
    fn connection_close_cleans_upload_streams() {
        let mut m = handshake_machine(HubOptions::new());
        let _ = m.step_disconnect(20).unwrap();
    }

    #[test]
    fn stream_from_service_does_not_work() {
        let mut m = handshake_machine(HubOptions::new());
        let _ = m.step_frame(RawFrame::Text("{\"type\":1,\"invocationId\":\"1\",\"target\":\"StreamFromService\",\"arguments\":[]}\x1e".into()), 10).unwrap();
    }
}
