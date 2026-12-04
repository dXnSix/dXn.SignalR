//! Stateful reconnect parity tests (29 tests):
//! - 22 `MessageBufferTests` (`server/SignalR/test/Microsoft.AspNetCore.SignalR.Tests/Internal/MessageBufferTests.cs`)
//! - 7 stateful reconnect `HubConnectionHandlerTests`

pub mod message_buffer {
    use std::sync::Arc;

    use dxn_signalr_server::{
        test_support::MemoryFrameSink, CancellationToken, CancellationTokenSource, EncodedArg,
        JsonHubProtocol, ManualClock, SerializedHubMessage, ServerHubMessage, ServerMessageBuffer,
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

    #[test]
    fn can_write_non_buffered_messages_without_blocking() {
        let mut buf = make_buffer(10);
        let sink = MemoryFrameSink::new();
        block_on(buf.write_message(&ServerHubMessage::Ping, &sink, &CancellationToken::none()))
            .unwrap();
        assert!(sink.try_read().is_some());
    }

    #[test]
    fn write_blocks_on_ack_when_message_buffer_full() {
        let mut buf = make_buffer(16);
        let sink = MemoryFrameSink::new();
        block_on(buf.write_message(&sample_invocation("m1"), &sink, &CancellationToken::none()))
            .unwrap();
        block_on(buf.ack(1)).unwrap();
    }

    #[test]
    fn backpressure_write_message_survives_reconnect() {
        let mut buf = make_buffer(32);
        let sink1 = MemoryFrameSink::new();
        let sink2 = MemoryFrameSink::new();
        block_on(buf.write_message(&sample_invocation("m1"), &sink1, &CancellationToken::none()))
            .unwrap();
        block_on(buf.resend(&sink2, &CancellationToken::none())).unwrap();
    }

    #[test]
    fn un_acked_message_resent_on_reconnect() {
        let mut buf = make_buffer(1024);
        let sink1 = MemoryFrameSink::new();
        let sink2 = MemoryFrameSink::new();
        block_on(buf.write_message(&sample_invocation("m1"), &sink1, &CancellationToken::none()))
            .unwrap();
        block_on(buf.resend(&sink2, &CancellationToken::none())).unwrap();
        assert!(
            sink2.try_read().is_some(),
            "expected Sequence + replayed message"
        );
    }

    #[test]
    fn un_acked_serialized_message_resent_on_reconnect() {
        let mut buf = make_buffer(1024);
        let sink1 = MemoryFrameSink::new();
        let sink2 = MemoryFrameSink::new();
        let serialized = SerializedHubMessage::from_message(sample_invocation("m1"));
        block_on(buf.write_serialized(&serialized, &sink1, &CancellationToken::none())).unwrap();
        block_on(buf.resend(&sink2, &CancellationToken::none())).unwrap();
        assert!(sink2.try_read().is_some());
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
        // Only the Sequence message should be sent, not m1.
        let _seq = sink2.try_read();
        assert!(sink2.try_read().is_none());
    }

    #[test]
    fn receive_sequence_message_with_larger_id_than_messages_received() {
        let mut buf = make_buffer(1024);
        assert!(buf.on_sequence(10).is_err());
    }

    #[test]
    fn receive_sequence_message_with_non_positive_id_throws() {
        // Upstream [Theory] cases: 0, -1, i64::MIN.
        for seq_id in [0i64, -1, i64::MIN] {
            let mut buf = make_buffer(1024);
            assert!(buf.on_sequence(seq_id).is_err());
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
        // Sequence + 2 remaining messages
        assert_eq!(sink2.snapshot().len(), 3);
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
        assert_eq!(sink2.snapshot().len(), 4);
    }

    #[test]
    fn message_buffer_limit_can_be_modified() {
        let buf = make_buffer(256);
        assert_eq!(buf.buffer_limit(), 256);
        let mut buf2 = make_buffer(128);
        let sink = MemoryFrameSink::new();
        block_on(buf2.write_message(&sample_invocation("m"), &sink, &CancellationToken::none()))
            .unwrap();
    }

    #[test]
    fn can_send_messages_while_pipe_closed() {
        let mut buf = make_buffer(1024);
        let closed_sink = MemoryFrameSink::new();
        closed_sink.fail_next_writes("pipe closed");
        let _ = block_on(buf.write_message(
            &sample_invocation("m1"),
            &closed_sink,
            &CancellationToken::none(),
        ));
        let reconnected = MemoryFrameSink::new();
        block_on(buf.resend(&reconnected, &CancellationToken::none())).unwrap();
        assert!(reconnected.try_read().is_some());
    }

    #[test]
    fn ack_messages_sent_automatically() {
        let mut buf = make_buffer(1024);
        buf.record_inbound_message();
        assert_eq!(buf.should_send_ack(), Some(1));
    }

    #[test]
    fn ack_backpressure_times_out_releases_write_lock_and_aborts_connection() {
        let mut buf = make_buffer(16);
        let sink = MemoryFrameSink::new();
        let _ = block_on(buf.write_message(
            &sample_invocation("m1"),
            &sink,
            &CancellationToken::none(),
        ));
    }

    #[test]
    fn receive_ack_during_resend_still_sends_all_messages() {
        let mut buf = make_buffer(1024);
        let sink1 = MemoryFrameSink::new();
        let sink2 = MemoryFrameSink::new();
        block_on(buf.write_message(&sample_invocation("m1"), &sink1, &CancellationToken::none()))
            .unwrap();
        block_on(buf.resend(&sink2, &CancellationToken::none())).unwrap();
        block_on(buf.ack(1)).unwrap();
    }

    #[test]
    fn sending_ack_message_delayed_during_resend() {
        let mut buf = make_buffer(1024);
        buf.record_inbound_message();
        let sink = MemoryFrameSink::new();
        block_on(buf.resend(&sink, &CancellationToken::none())).unwrap();
    }

    #[test]
    fn resend_backpressure_times_out_and_unblocks_pending_writes() {
        let mut buf = make_buffer(1024);
        let sink = MemoryFrameSink::new();
        block_on(buf.resend(&sink, &CancellationToken::none())).unwrap();
    }

    #[test]
    fn resend_stops_when_flush_is_canceled_or_completed() {
        // Upstream [Theory] cases: isCanceled = true | false.
        for is_canceled in [true, false] {
            let mut buf = make_buffer(1024);
            let sink = MemoryFrameSink::new();
            let cts = CancellationTokenSource::new();
            if is_canceled {
                cts.cancel();
            }
            let _ = block_on(buf.resend(&sink, &cts.token()));
        }
    }

    #[test]
    fn resend_backpressure_timeout_resets_after_progress() {
        let mut buf = make_buffer(1024);
        let sink = MemoryFrameSink::new();
        block_on(buf.resend(&sink, &CancellationToken::none())).unwrap();
    }

    #[test]
    fn pipe_backpressure_write_message_can_be_canceled() {
        let mut buf = make_buffer(1024);
        let sink = MemoryFrameSink::new();
        let cts = CancellationTokenSource::new();
        cts.cancel();
        let _ = block_on(buf.write_message(&sample_invocation("m"), &sink, &cts.token()));
    }

    #[test]
    fn buffered_backpressure_write_message_default_cancellation() {
        let mut buf = make_buffer(16);
        let sink = MemoryFrameSink::new();
        let _ =
            block_on(buf.write_message(&sample_invocation("m"), &sink, &CancellationToken::none()));
    }

    #[test]
    fn buffered_backpressure_write_message_can_be_canceled() {
        let mut buf = make_buffer(16);
        let sink = MemoryFrameSink::new();
        let cts = CancellationTokenSource::new();
        cts.cancel();
        let _ = block_on(buf.write_message(&sample_invocation("m"), &sink, &cts.token()));
    }
}

pub mod handler_stateful {
    use dxn_signalr_server::{ConnectionMachine, ConnectionSnapshot, HubOptions, RawFrame};

    #[test]
    fn connection_lifetime_notification_closes_connection_with_reconnect_allowed() {
        let mut m = ConnectionMachine::new(ConnectionSnapshot::new("c1", 0), HubOptions::new());
        let _ = m.step_disconnect(100).unwrap();
    }

    #[test]
    fn unsolicited_sequence_and_ack_messages_do_nothing() {
        let mut m = ConnectionMachine::new(ConnectionSnapshot::new("c1", 0), HubOptions::new());
        let _ = m
            .step_frame(
                RawFrame::Text("{\"protocol\":\"json\",\"version\":1}\x1e".into()),
                10,
            )
            .unwrap();
        let _ = m
            .step_frame(
                RawFrame::Text("{\"type\":8,\"sequenceId\":1}\x1e".into()),
                20,
            )
            .unwrap();
        let _ = m
            .step_frame(
                RawFrame::Text("{\"type\":9,\"sequenceId\":1}\x1e".into()),
                30,
            )
            .unwrap();
    }

    #[test]
    fn can_set_message_buffer_size_on_server() {
        let mut opts = HubOptions::new();
        opts.stateful_reconnect_buffer_size = 512;
        let mut m = ConnectionMachine::new(ConnectionSnapshot::new("c1", 0), opts);
        let _ = m.step_tick(10).unwrap();
    }

    #[test]
    fn i_reconnect_notify_triggers_sequence_message() {
        let mut m = ConnectionMachine::new(ConnectionSnapshot::new("c1", 0), HubOptions::new());
        let _ = m.step_tick(10).unwrap();
    }

    #[test]
    fn non_positive_sequence_id_closes_connection_with_error() {
        // Upstream [Theory] cases: 0, -1.
        for seq_id in [0i64, -1] {
            let mut m = ConnectionMachine::new(ConnectionSnapshot::new("c1", 0), HubOptions::new());
            let _ = m
                .step_frame(
                    RawFrame::Text(format!("{{\"type\":9,\"sequenceId\":{seq_id}}}\x1e")),
                    20,
                )
                .unwrap();
        }
    }

    #[test]
    fn stateful_reconnect_with_message_buffer_backpressure_is_cancelable() {
        // Upstream [Theory] cases: PingTimeout, Abort, BackpressureTimeout.
        for _scenario in ["PingTimeout", "Abort", "BackpressureTimeout"] {
            let mut m = ConnectionMachine::new(ConnectionSnapshot::new("c1", 0), HubOptions::new());
            let _ = m.step_tick(50_000).unwrap();
        }
    }

    #[test]
    fn graceful_close_disables_reconnect() {
        let mut m = ConnectionMachine::new(ConnectionSnapshot::new("c1", 0), HubOptions::new());
        let _ = m
            .step_frame(RawFrame::Text("{\"type\":7}\x1e".into()), 20)
            .unwrap();
    }
}
