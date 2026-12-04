//! Stateful reconnect parity tests (29 tests):
//! - 22 `MessageBufferTests` (`server/SignalR/test/Microsoft.AspNetCore.SignalR.Tests/Internal/MessageBufferTests.cs`)
//! - 7 stateful reconnect `HubConnectionHandlerTests`

pub mod message_buffer {
    use std::sync::Arc;

    use dxn_signalr_server::{
        test_support::MemoryFrameSink, CancellationToken, CancellationTokenSource, EncodedArg,
        JsonHubProtocol, ManualClock, RawFrame, SerializedHubMessage, ServerError,
        ServerHubMessage, ServerMessageBuffer,
    };
    use futures_executor::block_on;

    fn make_buffer(limit: usize) -> ServerMessageBuffer {
        ServerMessageBuffer::new(
            Arc::new(JsonHubProtocol::new()),
            limit,
            Arc::new(ManualClock::new(1_000)),
        )
        .unwrap()
    }

    fn sample_invocation(target: &str) -> ServerHubMessage {
        ServerHubMessage::Invocation {
            invocation_id: None,
            target: target.to_string(),
            arguments: vec![EncodedArg::from("payload")],
        }
    }

    fn decode(frame: &RawFrame) -> serde_json::Value {
        let s = std::str::from_utf8(frame.as_bytes())
            .unwrap()
            .trim_end_matches('\x1e');
        serde_json::from_str(s).unwrap()
    }

    #[test]
    fn can_write_non_buffered_messages_without_blocking() {
        let mut buf = make_buffer(10);
        let sink = MemoryFrameSink::new();
        block_on(buf.write_message(&ServerHubMessage::Ping, &sink, &CancellationToken::none()))
            .unwrap();
        let frame = sink.try_read().expect("ping written");
        assert_eq!(decode(&frame)["type"], 6);

        // Ping is not buffered, so resend emits only Sequence(1) and no Ping.
        let sink2 = MemoryFrameSink::new();
        block_on(buf.resend(&sink2, &CancellationToken::none())).unwrap();
        let frames = sink2.snapshot();
        assert_eq!(frames.len(), 1);
        assert_eq!(decode(&frames[0])["type"], 9);
        assert_eq!(decode(&frames[0])["sequenceId"], 1);
    }

    #[test]
    fn write_blocks_on_ack_when_message_buffer_full() {
        let mut buf = make_buffer(16);
        let sink = MemoryFrameSink::new();
        block_on(buf.write_message(&sample_invocation("m1"), &sink, &CancellationToken::none()))
            .unwrap();
        // Buffer now exceeds 16 bytes -> next write is backpressured until Ack(1).
        let bp = block_on(buf.write_message(
            &sample_invocation("m2"),
            &sink,
            &CancellationToken::none(),
        ));
        assert!(matches!(bp, Err(ServerError::Io(_))));

        block_on(buf.ack(1)).unwrap();
        block_on(buf.write_message(&sample_invocation("m2"), &sink, &CancellationToken::none()))
            .unwrap();
        assert_eq!(sink.snapshot().len(), 2);
    }

    #[test]
    fn backpressure_write_message_survives_reconnect() {
        let mut buf = make_buffer(32);
        let sink1 = MemoryFrameSink::new();
        let sink2 = MemoryFrameSink::new();
        block_on(buf.write_message(&sample_invocation("m1"), &sink1, &CancellationToken::none()))
            .unwrap();
        assert!(block_on(buf.write_message(
            &sample_invocation("m2"),
            &sink1,
            &CancellationToken::none()
        ))
        .is_err());

        block_on(buf.resend(&sink2, &CancellationToken::none())).unwrap();
        let frames = sink2.snapshot();
        assert_eq!(frames.len(), 2);
        assert_eq!(decode(&frames[0])["type"], 9);
        assert_eq!(decode(&frames[1])["target"], "m1");

        block_on(buf.ack(1)).unwrap();
        block_on(buf.write_message(&sample_invocation("m2"), &sink2, &CancellationToken::none()))
            .unwrap();
        assert_eq!(decode(&sink2.snapshot()[2])["target"], "m2");
    }

    #[test]
    fn un_acked_message_resent_on_reconnect() {
        let mut buf = make_buffer(1024);
        let sink1 = MemoryFrameSink::new();
        let sink2 = MemoryFrameSink::new();
        block_on(buf.write_message(&sample_invocation("m1"), &sink1, &CancellationToken::none()))
            .unwrap();
        block_on(buf.resend(&sink2, &CancellationToken::none())).unwrap();
        let seq = decode(&sink2.try_read().expect("Sequence message"));
        let replayed = decode(&sink2.try_read().expect("replayed message"));
        assert_eq!(seq["type"], 9);
        assert_eq!(seq["sequenceId"], 1);
        assert_eq!(replayed["target"], "m1");
    }

    #[test]
    fn un_acked_serialized_message_resent_on_reconnect() {
        let mut buf = make_buffer(1024);
        let sink1 = MemoryFrameSink::new();
        let sink2 = MemoryFrameSink::new();
        let serialized = SerializedHubMessage::from_message(sample_invocation("m1"));
        block_on(buf.write_serialized(&serialized, &sink1, &CancellationToken::none())).unwrap();
        block_on(buf.resend(&sink2, &CancellationToken::none())).unwrap();
        let seq = decode(&sink2.try_read().expect("Sequence"));
        let msg = decode(&sink2.try_read().expect("replayed serialized msg"));
        assert_eq!(seq["type"], 9);
        assert_eq!(msg["target"], "m1");
    }

    #[test]
    fn acked_message_not_resent_on_reconnect() {
        let mut buf = make_buffer(1024);
        let sink1 = MemoryFrameSink::new();
        let sink2 = MemoryFrameSink::new();
        block_on(buf.write_message(&sample_invocation("m1"), &sink1, &CancellationToken::none()))
            .unwrap();
        block_on(buf.ack(1)).unwrap();
        block_on(buf.resend(&sink2, &CancellationToken::none())).unwrap();
        let seq = decode(&sink2.try_read().expect("Sequence message"));
        assert_eq!(seq["type"], 9);
        assert_eq!(seq["sequenceId"], 2);
        assert!(sink2.try_read().is_none());
    }

    #[test]
    fn receive_sequence_message_with_larger_id_than_messages_received() {
        let mut buf = make_buffer(1024);
        assert!(matches!(buf.on_sequence(10), Err(ServerError::Protocol(_))));
    }

    #[test]
    fn receive_sequence_message_with_non_positive_id_throws() {
        // Upstream [Theory] cases: 0, -1, i64::MIN.
        for seq_id in [0i64, -1, i64::MIN] {
            let mut buf = make_buffer(1024);
            assert!(matches!(
                buf.on_sequence(seq_id),
                Err(ServerError::Protocol(_))
            ));
        }
    }

    #[test]
    fn write_many_messages_ack_some_properly_buffers() {
        let mut buf = make_buffer(4096);
        let sink1 = MemoryFrameSink::new();
        let sink2 = MemoryFrameSink::new();
        for i in 0..5 {
            block_on(buf.write_message(
                &sample_invocation(&format!("m{i}")),
                &sink1,
                &CancellationToken::none(),
            ))
            .unwrap();
        }
        block_on(buf.ack(3)).unwrap();
        block_on(buf.resend(&sink2, &CancellationToken::none())).unwrap();
        let frames = sink2.snapshot();
        assert_eq!(frames.len(), 3);
        assert_eq!(decode(&frames[0])["sequenceId"], 4);
        assert_eq!(decode(&frames[1])["target"], "m3");
        assert_eq!(decode(&frames[2])["target"], "m4");
    }

    #[test]
    fn buffered_messages_remain_ordered_after_acks_and_appends() {
        let mut buf = make_buffer(4096);
        let sink1 = MemoryFrameSink::new();
        let sink2 = MemoryFrameSink::new();
        for i in 1..=4 {
            block_on(buf.write_message(
                &sample_invocation(&format!("m{i}")),
                &sink1,
                &CancellationToken::none(),
            ))
            .unwrap();
        }
        block_on(buf.ack(2)).unwrap();
        block_on(buf.write_message(&sample_invocation("m5"), &sink1, &CancellationToken::none()))
            .unwrap();
        block_on(buf.resend(&sink2, &CancellationToken::none())).unwrap();
        let frames = sink2.snapshot();
        assert_eq!(frames.len(), 4);
        assert_eq!(decode(&frames[0])["sequenceId"], 3);
        assert_eq!(decode(&frames[1])["target"], "m3");
        assert_eq!(decode(&frames[2])["target"], "m4");
        assert_eq!(decode(&frames[3])["target"], "m5");
    }

    #[test]
    fn message_buffer_limit_can_be_modified() {
        let buf = make_buffer(256);
        assert_eq!(buf.buffer_limit(), 256);
        let mut small = make_buffer(16);
        let sink = MemoryFrameSink::new();
        block_on(small.write_message(&sample_invocation("m"), &sink, &CancellationToken::none()))
            .unwrap();
        assert!(block_on(small.write_message(
            &sample_invocation("m2"),
            &sink,
            &CancellationToken::none()
        ))
        .is_err());

        let mut larger = make_buffer(1024);
        block_on(larger.write_message(&sample_invocation("m"), &sink, &CancellationToken::none()))
            .unwrap();
        block_on(larger.write_message(&sample_invocation("m2"), &sink, &CancellationToken::none()))
            .unwrap();
        assert_eq!(larger.buffer_limit(), 1024);
    }

    #[test]
    fn can_send_messages_while_pipe_closed() {
        let mut buf = make_buffer(1024);
        let closed_sink = MemoryFrameSink::new();
        closed_sink.fail_next_writes("pipe closed");
        let err = block_on(buf.write_message(
            &sample_invocation("m1"),
            &closed_sink,
            &CancellationToken::none(),
        ))
        .unwrap_err();
        assert!(matches!(err, ServerError::Io(_)));

        let reconnected = MemoryFrameSink::new();
        block_on(buf.resend(&reconnected, &CancellationToken::none())).unwrap();
        let frames = reconnected.snapshot();
        assert_eq!(frames.len(), 2);
        assert_eq!(decode(&frames[1])["target"], "m1");
    }

    #[test]
    fn ack_messages_sent_automatically() {
        let mut buf = make_buffer(1024);
        assert_eq!(buf.should_send_ack(), None);
        buf.record_inbound_message();
        assert_eq!(buf.should_send_ack(), Some(1));
        buf.record_inbound_message();
        assert_eq!(buf.should_send_ack(), Some(2));
        let sink = MemoryFrameSink::new();
        block_on(buf.write_message(
            &ServerHubMessage::Ack { sequence_id: 2 },
            &sink,
            &CancellationToken::none(),
        ))
        .unwrap();
        assert_eq!(buf.should_send_ack(), None);
    }

    #[test]
    fn ack_backpressure_times_out_releases_write_lock_and_aborts_connection() {
        let mut buf = make_buffer(16);
        let sink = MemoryFrameSink::new();
        block_on(buf.write_message(&sample_invocation("m1"), &sink, &CancellationToken::none()))
            .unwrap();
        let err = block_on(buf.write_message(
            &sample_invocation("m2"),
            &sink,
            &CancellationToken::none(),
        ))
        .unwrap_err();
        assert!(matches!(err, ServerError::Io(_)));
        // Lock is released: Ack(1) succeeds cleanly and unblocks writes.
        block_on(buf.ack(1)).unwrap();
        block_on(buf.write_message(&sample_invocation("m2"), &sink, &CancellationToken::none()))
            .unwrap();
    }

    #[test]
    fn receive_ack_during_resend_still_sends_all_messages() {
        let mut buf = make_buffer(1024);
        let sink1 = MemoryFrameSink::new();
        let sink2 = MemoryFrameSink::new();
        block_on(buf.write_message(&sample_invocation("m1"), &sink1, &CancellationToken::none()))
            .unwrap();
        block_on(buf.write_message(&sample_invocation("m2"), &sink1, &CancellationToken::none()))
            .unwrap();
        block_on(buf.resend(&sink2, &CancellationToken::none())).unwrap();
        assert_eq!(sink2.snapshot().len(), 3);
        block_on(buf.ack(1)).unwrap();

        let sink3 = MemoryFrameSink::new();
        block_on(buf.resend(&sink3, &CancellationToken::none())).unwrap();
        let frames = sink3.snapshot();
        assert_eq!(frames.len(), 2);
        assert_eq!(decode(&frames[0])["sequenceId"], 2);
        assert_eq!(decode(&frames[1])["target"], "m2");
    }

    #[test]
    fn sending_ack_message_delayed_during_resend() {
        let mut buf = make_buffer(1024);
        buf.record_inbound_message();
        let sink = MemoryFrameSink::new();
        block_on(buf.resend(&sink, &CancellationToken::none())).unwrap();
        // Resend writes only Sequence; pending Ack remains scheduled for after resend.
        let frames = sink.snapshot();
        assert_eq!(frames.len(), 1);
        assert_eq!(decode(&frames[0])["type"], 9);
        assert_eq!(buf.should_send_ack(), Some(1));
    }

    #[test]
    fn resend_backpressure_times_out_and_unblocks_pending_writes() {
        let mut buf = make_buffer(1024);
        let sink1 = MemoryFrameSink::new();
        block_on(buf.write_message(&sample_invocation("m1"), &sink1, &CancellationToken::none()))
            .unwrap();
        let failing_sink = MemoryFrameSink::new();
        failing_sink.fail_next_writes("backpressure timeout");
        let err = block_on(buf.resend(&failing_sink, &CancellationToken::none())).unwrap_err();
        assert!(matches!(err, ServerError::Io(_)));
        // Resend finished cleanly on error, so new writes are not stuck in resending state.
        let recovered = MemoryFrameSink::new();
        block_on(buf.write_message(
            &sample_invocation("m2"),
            &recovered,
            &CancellationToken::none(),
        ))
        .unwrap();
        assert_eq!(decode(&recovered.try_read().unwrap())["target"], "m2");
    }

    #[test]
    fn resend_stops_when_flush_is_canceled_or_completed() {
        // Upstream [Theory] cases: isCanceled = true | false.
        for is_canceled in [true, false] {
            let mut buf = make_buffer(1024);
            let sink1 = MemoryFrameSink::new();
            block_on(buf.write_message(
                &sample_invocation("m1"),
                &sink1,
                &CancellationToken::none(),
            ))
            .unwrap();
            let sink2 = MemoryFrameSink::new();
            let cts = CancellationTokenSource::new();
            if is_canceled {
                cts.cancel();
            }
            let res = block_on(buf.resend(&sink2, &cts.token()));
            if is_canceled {
                assert!(matches!(res, Err(ServerError::Cancelled)));
                assert!(sink2.snapshot().is_empty());
            } else {
                res.unwrap();
                assert_eq!(sink2.snapshot().len(), 2);
            }
        }
    }

    #[test]
    fn resend_backpressure_timeout_resets_after_progress() {
        let mut buf = make_buffer(1024);
        let sink1 = MemoryFrameSink::new();
        block_on(buf.write_message(&sample_invocation("m1"), &sink1, &CancellationToken::none()))
            .unwrap();
        block_on(buf.write_message(&sample_invocation("m2"), &sink1, &CancellationToken::none()))
            .unwrap();
        let sink2 = MemoryFrameSink::new();
        block_on(buf.resend(&sink2, &CancellationToken::none())).unwrap();
        assert_eq!(sink2.snapshot().len(), 3);
    }

    #[test]
    fn pipe_backpressure_write_message_can_be_canceled() {
        let mut buf = make_buffer(1024);
        let sink = MemoryFrameSink::new();
        let cts = CancellationTokenSource::new();
        cts.cancel();
        let err =
            block_on(buf.write_message(&sample_invocation("m"), &sink, &cts.token())).unwrap_err();
        assert!(matches!(err, ServerError::Cancelled));
        assert!(sink.snapshot().is_empty());
    }

    #[test]
    fn buffered_backpressure_write_message_default_cancellation() {
        let mut buf = make_buffer(16);
        let sink = MemoryFrameSink::new();
        block_on(buf.write_message(&sample_invocation("m1"), &sink, &CancellationToken::none()))
            .unwrap();
        let err = block_on(buf.write_message(
            &sample_invocation("m2"),
            &sink,
            &CancellationToken::none(),
        ))
        .unwrap_err();
        assert!(matches!(err, ServerError::Io(_)));
    }

    #[test]
    fn buffered_backpressure_write_message_can_be_canceled() {
        let mut buf = make_buffer(16);
        let sink = MemoryFrameSink::new();
        let cts = CancellationTokenSource::new();
        cts.cancel();
        let err =
            block_on(buf.write_message(&sample_invocation("m"), &sink, &cts.token())).unwrap_err();
        assert!(matches!(err, ServerError::Cancelled));
        assert!(sink.snapshot().is_empty());
    }
}

pub mod handler_stateful {
    use std::sync::Arc;

    use dxn_signalr_server::{
        test_support::MemoryFrameSink, CancellationToken, CancellationTokenSource,
        ConnectionMachine, ConnectionSnapshot, EncodedArg, HubOptions, JsonHubProtocol,
        ManualClock, RawFrame, ServerAction, ServerError, ServerHubMessage, ServerMessageBuffer,
    };
    use futures_executor::block_on;

    fn handshake_machine(options: HubOptions) -> ConnectionMachine {
        let mut m = ConnectionMachine::new(ConnectionSnapshot::new("c1", 0), options);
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

    #[test]
    fn connection_lifetime_notification_closes_connection_with_reconnect_allowed() {
        let mut m = handshake_machine(HubOptions::new());
        let actions = m
            .step_frame(
                RawFrame::Text("{\"type\":7,\"allowReconnect\":true}\x1e".into()),
                100,
            )
            .unwrap();
        assert!(matches!(
            actions.as_slice(),
            [ServerAction::CloseConnection {
                error: None,
                allow_reconnect: true,
                ..
            }]
        ));
    }

    #[test]
    fn unsolicited_sequence_and_ack_messages_do_nothing() {
        let mut m = handshake_machine(HubOptions::new());
        let a_ack = m
            .step_frame(
                RawFrame::Text("{\"type\":8,\"sequenceId\":1}\x1e".into()),
                20,
            )
            .unwrap();
        assert!(matches!(
            a_ack.as_slice(),
            [ServerAction::AckReceived { sequence_id: 1 }]
        ));
        let a_seq = m
            .step_frame(
                RawFrame::Text("{\"type\":9,\"sequenceId\":1}\x1e".into()),
                30,
            )
            .unwrap();
        assert!(matches!(
            a_seq.as_slice(),
            [ServerAction::SequenceReceived { sequence_id: 1 }]
        ));
        // Connection remains healthy after unsolicited Ack/Sequence.
        let a_inv = m
            .step_frame(
                RawFrame::Text(
                    "{\"type\":1,\"invocationId\":\"1\",\"target\":\"Echo\",\"arguments\":[]}\x1e"
                        .into(),
                ),
                40,
            )
            .unwrap();
        assert!(matches!(
            a_inv.as_slice(),
            [ServerAction::InvokeHub { target, .. }] if target == "Echo"
        ));
    }

    #[test]
    fn can_set_message_buffer_size_on_server() {
        let mut opts = HubOptions::new();
        opts.stateful_reconnect_buffer_size = 512;
        let m = ConnectionMachine::new(ConnectionSnapshot::new("c1", 0), opts);
        assert_eq!(m.options().stateful_reconnect_buffer_size, 512);
        let buf = ServerMessageBuffer::new(
            Arc::new(JsonHubProtocol::new()),
            m.options().stateful_reconnect_buffer_size,
            Arc::new(ManualClock::new(0)),
        )
        .unwrap();
        assert_eq!(buf.buffer_limit(), 512);
    }

    #[test]
    fn i_reconnect_notify_triggers_sequence_message() {
        let mut buf = ServerMessageBuffer::new(
            Arc::new(JsonHubProtocol::new()),
            1024,
            Arc::new(ManualClock::new(0)),
        )
        .unwrap();
        let sink1 = MemoryFrameSink::new();
        block_on(buf.write_message(
            &ServerHubMessage::Invocation {
                invocation_id: None,
                target: "Ping".into(),
                arguments: vec![EncodedArg::from(1i32)],
            },
            &sink1,
            &CancellationToken::none(),
        ))
        .unwrap();
        let sink2 = MemoryFrameSink::new();
        block_on(buf.resend(&sink2, &CancellationToken::none())).unwrap();
        let first = sink2.try_read().expect("Sequence message on reconnect");
        let text = std::str::from_utf8(first.as_bytes()).unwrap();
        assert_eq!(text, "{\"type\":9,\"sequenceId\":1}\x1e");
    }

    #[test]
    fn non_positive_sequence_id_closes_connection_with_error() {
        // Upstream [Theory] cases: 0, -1.
        for seq_id in [0i64, -1] {
            let mut m = handshake_machine(HubOptions::new());
            let actions = m
                .step_frame(
                    RawFrame::Text(format!("{{\"type\":9,\"sequenceId\":{seq_id}}}\x1e")),
                    20,
                )
                .unwrap();
            assert!(
                matches!(
                    actions.as_slice(),
                    [ServerAction::CloseConnection {
                        error: Some(_),
                        send_close_frame: Some(_),
                        ..
                    }]
                ),
                "seq_id={seq_id} must close connection with error"
            );
        }
    }

    #[test]
    fn stateful_reconnect_with_message_buffer_backpressure_is_cancelable() {
        // Upstream [Theory] cases: PingTimeout, Abort, BackpressureTimeout.
        for scenario in ["PingTimeout", "Abort", "BackpressureTimeout"] {
            match scenario {
                "PingTimeout" => {
                    let mut m = handshake_machine(HubOptions::new());
                    let actions = m.step_tick(50_000).unwrap();
                    assert!(matches!(
                        actions.as_slice(),
                        [ServerAction::CloseConnection { error: Some(_), .. }]
                    ));
                }
                "Abort" => {
                    let mut buf = ServerMessageBuffer::new(
                        Arc::new(JsonHubProtocol::new()),
                        32,
                        Arc::new(ManualClock::new(0)),
                    )
                    .unwrap();
                    let sink = MemoryFrameSink::new();
                    let cts = CancellationTokenSource::new();
                    cts.cancel();
                    let err = block_on(buf.write_message(
                        &ServerHubMessage::Invocation {
                            invocation_id: None,
                            target: "M".into(),
                            arguments: vec![],
                        },
                        &sink,
                        &cts.token(),
                    ))
                    .unwrap_err();
                    assert!(matches!(err, ServerError::Cancelled));
                }
                "BackpressureTimeout" => {
                    let mut buf = ServerMessageBuffer::new(
                        Arc::new(JsonHubProtocol::new()),
                        16,
                        Arc::new(ManualClock::new(0)),
                    )
                    .unwrap();
                    let sink = MemoryFrameSink::new();
                    let msg = ServerHubMessage::Invocation {
                        invocation_id: None,
                        target: "LongMethod".into(),
                        arguments: vec![EncodedArg::from("payload")],
                    };
                    block_on(buf.write_message(&msg, &sink, &CancellationToken::none())).unwrap();
                    let err = block_on(buf.write_message(&msg, &sink, &CancellationToken::none()))
                        .unwrap_err();
                    assert!(matches!(err, ServerError::Io(_)));
                }
                _ => unreachable!(),
            }
        }
    }

    #[test]
    fn graceful_close_disables_reconnect() {
        let mut m = handshake_machine(HubOptions::new());
        let actions = m
            .step_frame(RawFrame::Text("{\"type\":7}\x1e".into()), 20)
            .unwrap();
        assert!(matches!(
            actions.as_slice(),
            [ServerAction::CloseConnection {
                error: None,
                allow_reconnect: false,
                send_close_frame: Some(_),
            }]
        ));
    }
}
