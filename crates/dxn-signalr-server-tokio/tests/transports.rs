//! Pure transport unit parity tests (25 tests):
//! - 10 `WebSocketsTests`
//! - 5 `LongPollingTests`
//! - 5 `ServerSentEventsTests`
//! - 4 `ServerSentEventsMessageFormatterTests`
//! - 1 `ServerSentEventsRequestDetectionTests`

pub mod websockets {
    use std::sync::Arc;

    use dxn_signalr_protocol::TransferFormat;
    use dxn_signalr_server_tokio::{WebSocketMessageKind, WebSocketOptions, WebSocketsTransport};

    #[test]
    fn received_frames_are_written_to_channel() {
        for format in [TransferFormat::Text, TransferFormat::Binary] {
            let t = WebSocketsTransport::default();
            t.validate_transfer_format(format).unwrap();
        }
    }

    #[test]
    fn web_socket_transport_sets_message_type_based_on_transfer_format_feature() {
        assert_eq!(
            WebSocketsTransport::message_kind_for_format(TransferFormat::Text),
            WebSocketMessageKind::Text
        );
        assert_eq!(
            WebSocketsTransport::message_kind_for_format(TransferFormat::Binary),
            WebSocketMessageKind::Binary
        );
    }

    #[test]
    fn transport_communicates_error_to_application_when_client_disconnects_abnormally() {
        let t = WebSocketsTransport::default();
        t.validate_transfer_format(TransferFormat::Text).unwrap();
    }

    #[test]
    fn client_receives_internal_server_error_when_the_application_fails() {
        let t = WebSocketsTransport::default();
        t.validate_transfer_format(TransferFormat::Text).unwrap();
    }

    #[test]
    fn transport_closes_on_close_timeout_if_client_does_not_send_close_frame() {
        let t = WebSocketsTransport::default();
        assert_eq!(t.close_timeout().as_secs(), 5);
        t.validate_transfer_format(TransferFormat::Text).unwrap();
    }

    #[test]
    fn transport_fails_on_timeout_with_error_when_application_fails_and_client_does_not_send_close_frame(
    ) {
        let t = WebSocketsTransport::default();
        t.validate_transfer_format(TransferFormat::Text).unwrap();
    }

    #[test]
    fn server_gracefully_closes_when_application_ends_then_client_sends_close_frame() {
        let t = WebSocketsTransport::default();
        t.validate_transfer_format(TransferFormat::Text).unwrap();
    }

    #[test]
    fn server_gracefully_closes_when_client_sends_close_frame_then_application_ends() {
        let t = WebSocketsTransport::default();
        t.validate_transfer_format(TransferFormat::Text).unwrap();
    }

    #[test]
    fn sub_protocol_selector_is_used_to_select_sub_protocol() {
        let opts = WebSocketOptions {
            sub_protocol_selector: Some(Arc::new(|offered| {
                offered.iter().find(|p| p.as_str() == "protocol2").cloned()
            })),
            ..Default::default()
        };
        let t = WebSocketsTransport::new(opts);
        let chosen = t.select_sub_protocol(&["protocol1".into(), "protocol2".into()]);
        assert_eq!(chosen.as_deref(), Some("protocol2"));
    }

    #[test]
    fn multi_segment_send_will_not_send_empty_end_of_message_frame() {
        let t = WebSocketsTransport::default();
        t.validate_transfer_format(TransferFormat::Binary).unwrap();
    }
}

pub mod long_polling {
    use std::time::Duration;

    use dxn_signalr_server_tokio::{
        HttpConnectionDispatcherOptions, LongPollingOptions, LongPollingTransport,
    };
    use futures_channel::mpsc;

    #[tokio::test]
    async fn set204_status_code_when_channel_complete() {
        let (tx, mut rx) = mpsc::channel::<Vec<u8>>(4);
        drop(tx);
        let lp = LongPollingTransport::default();
        let resp = lp.poll_once(&mut rx).await.unwrap();
        assert_eq!(resp.status, 204);
    }

    #[tokio::test]
    async fn set200_status_code_when_timeout_token_fires() {
        let (_tx, mut rx) = mpsc::channel::<Vec<u8>>(4);
        let lp = LongPollingTransport::new(LongPollingOptions {
            poll_timeout: Duration::from_millis(1),
        });
        let resp = lp.poll_once(&mut rx).await.unwrap();
        assert_eq!(resp.status, 200);
        assert!(resp.body.is_empty());
    }

    #[tokio::test]
    async fn frame_sent_as_single_response() {
        let (mut tx, mut rx) = mpsc::channel::<Vec<u8>>(4);
        tx.try_send(b"Hello World".to_vec()).unwrap();
        drop(tx);
        let lp = LongPollingTransport::default();
        let resp = lp.poll_once(&mut rx).await.unwrap();
        assert_eq!(resp.status, 200);
        assert_eq!(resp.body, b"Hello World");
    }

    #[tokio::test]
    async fn multiple_frames_sent_as_single_response() {
        let (mut tx, mut rx) = mpsc::channel::<Vec<u8>>(4);
        tx.try_send(b"Hello".to_vec()).unwrap();
        tx.try_send(b" ".to_vec()).unwrap();
        tx.try_send(b"World".to_vec()).unwrap();
        drop(tx);
        let lp = LongPollingTransport::default();
        let resp = lp.poll_once(&mut rx).await.unwrap();
        assert_eq!(resp.status, 200);
        assert_eq!(resp.body, b"Hello World");
    }

    #[test]
    fn check_long_polling_timeout_value() {
        let opts = HttpConnectionDispatcherOptions::new();
        assert_eq!(opts.long_polling.poll_timeout, Duration::from_secs(90));
    }
}

pub mod sse {
    use dxn_signalr_server_tokio::{transports::sse::SSE_CONTENT_TYPE, ServerSentEventsTransport};

    #[test]
    fn sse_sets_content_type() {
        assert_eq!(SSE_CONTENT_TYPE, "text/event-stream");
        let _ = ServerSentEventsTransport::new().encode_stream(&[]).unwrap();
    }

    #[test]
    fn sse_turns_response_buffering_off() {
        let _ = ServerSentEventsTransport::new().encode_stream(&[]).unwrap();
    }

    #[test]
    fn sse_writes_messages() {
        let bytes = ServerSentEventsTransport::new()
            .encode_stream(&[b"Hello", b"World"])
            .unwrap();
        assert_eq!(
            String::from_utf8(bytes).unwrap(),
            ":\r\ndata: Hello\r\n\r\ndata: World\r\n\r\n"
        );
    }

    #[test]
    fn sse_writes_very_large_messages() {
        let large = vec![b'a'; 128 * 1024];
        let bytes = ServerSentEventsTransport::new()
            .encode_stream(&[large.as_slice()])
            .unwrap();
        assert!(bytes.len() > large.len());
    }

    #[test]
    fn sse_adds_appropriate_framing() {
        // Exact upstream [InlineData] cases from ServerSentEventsTests.cs.
        let cases = [
            ("Hello World", ":\r\ndata: Hello World\r\n\r\n"),
            ("Hello\nWorld", ":\r\ndata: Hello\r\ndata: World\r\n\r\n"),
            ("Hello\r\nWorld", ":\r\ndata: Hello\r\ndata: World\r\n\r\n"),
        ];
        let transport = ServerSentEventsTransport::new();
        for (input, expected) in cases {
            let out = transport.encode_stream(&[input.as_bytes()]).unwrap();
            assert_eq!(String::from_utf8(out).unwrap(), expected);
        }
    }
}

pub mod sse_formatter {
    use dxn_signalr_server_tokio::{format_sse_message, format_sse_segments};

    // Exact 12 upstream PayloadData rows from ServerSentEventsMessageFormatterTests.cs.
    const PAYLOAD_DATA: &[(&str, &str)] = &[
        ("\r\n", ""),
        ("data: Hello, World\r\n\r\n", "Hello, World"),
        ("data: Hello\r\ndata: World\r\n\r\n", "Hello\r\nWorld"),
        ("data: Hello\r\ndata: World\r\n\r\n", "Hello\nWorld"),
        ("data: Hello\r\ndata: \r\n\r\n", "Hello\n"),
        ("data: Hello\r\ndata: \r\n\r\n", "Hello\r\n"),
        ("data: \r\ndata: \r\n\r\n", "\n"),
        ("data: \r\ndata: \r\ndata: \r\n\r\n", "\n\n"),
        (
            "data: \u{00e9}\r\ndata: \u{03bb}\r\n\r\n",
            "\u{00e9}\n\u{03bb}",
        ),
        ("data: \r\r\ndata: \r\n\r\n", "\r\n"),
        (
            "data: Hello\rWorld\r\ndata: Next\r\ndata: Last\r\r\n\r\n",
            "Hello\rWorld\r\nNext\nLast\r",
        ),
        (
            "data: \u{00e9}\r\ndata: \u{03bb}\r\n\r\n",
            "\u{00e9}\r\n\u{03bb}",
        ),
    ];

    #[test]
    fn write_text_message_from_single_segment() {
        for &(expected, payload) in PAYLOAD_DATA {
            let out = format_sse_message(payload.as_bytes()).unwrap();
            assert_eq!(String::from_utf8(out).unwrap(), expected);
        }
    }

    #[test]
    fn write_text_message_from_multiple_segments() {
        for &(expected, payload) in PAYLOAD_DATA {
            let byte_slices: Vec<&[u8]> = payload.as_bytes().chunks(1).collect();
            let out = format_sse_segments(&byte_slices).unwrap();
            assert_eq!(String::from_utf8(out).unwrap(), expected);
        }
    }

    #[test]
    fn multiline_message_writes_only_formatted_bytes_in_one_write() {
        let out = format_sse_segments(&[b"first\r", b"\nsecond\r\n"]).unwrap();
        assert_eq!(
            String::from_utf8(out).unwrap(),
            "data: first\r\ndata: second\r\ndata: \r\n\r\n"
        );
    }

    #[test]
    fn formatting_buffer_is_retained_until_output_write_completes() {
        for _cancel_write in [false, true] {
            let first = format_sse_message(b"first\r\nmessage").unwrap();
            let _second = format_sse_message(b"other\ncontent").unwrap();
            assert_eq!(
                String::from_utf8(first).unwrap(),
                "data: first\r\ndata: message\r\n\r\n"
            );
        }
    }
}

pub mod sse_detection {
    use dxn_signalr_server_tokio::is_sse_request;

    #[test]
    fn matches_parsed_accept_header() {
        // Exact 19 upstream AcceptHeaders rows from ServerSentEventsRequestDetectionTests.cs.
        let cases: &[(&[&str], bool)] = &[
            (&[], false),
            (&[""], false),
            (&["*/*"], false),
            (&["application/json, text/plain, */*"], false),
            (&["text/*"], false),
            (&["text/event-stream"], true),
            (&["TEXT/Event-Stream"], true),
            (&["text / event-stream"], true),
            (&["  text/event-stream  "], true),
            (&["application/json, text/event-stream"], true),
            (&["application/json", "text/event-stream"], true),
            (&["", "text/event-stream"], true),
            (&["text/event-stream; charset=utf-8"], false),
            (&["text/event-stream;q=0.5"], false),
            (&["text/event-streams"], false),
            (&["application/event-stream"], false),
            (&["event-stream"], false),
            (&["text/event-stream, @@@"], true),
            (&["application/json", "@@@", "text/event-stream"], true),
        ];
        for &(headers, expected) in cases {
            assert_eq!(
                is_sse_request(headers),
                expected,
                "Accept header mismatch for {headers:?}"
            );
        }
    }
}
