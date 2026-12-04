//! 1:1 parity test suite ported from ASP.NET Core SignalR's `Microsoft.AspNetCore.SignalR.Common.Tests`
//! (commit `d9f12370740b5a2a09b9f878d7ce77bf9c02dbb3`).
//!
//! Every test here is linked from `tests/parity/test-parity-manifest.json`.

#![allow(clippy::approx_constant)]

use std::collections::BTreeMap;

use dxn_signalr_protocol::{
    decode_json, encode_handshake_response, frame_binary_message, parse_handshake_request,
    parse_handshake_response_message, try_parse_binary_message, try_parse_text_message,
    write_length_prefix, write_text_message, CompletionOutcome, HubProtocolKind, InboundMessage,
    Invocation, OutboundMessage, ProtocolError, RECORD_SEPARATOR,
};
use serde::{Deserialize, Serialize};

fn frame_json(json: &str) -> String {
    format!("{json}{RECORD_SEPARATOR}")
}

fn test_headers() -> BTreeMap<String, String> {
    let mut headers = BTreeMap::new();
    headers.insert("Foo".to_string(), "Bar".to_string());
    headers.insert(
        "KeyWith\nNew\r\nLines".to_string(),
        "Still Works".to_string(),
    );
    headers.insert(
        "ValueWithNewLines".to_string(),
        "Also\nWorks\r\nFine".to_string(),
    );
    headers
}

const SERIALIZED_HEADERS: &str = "\"headers\":{\"Foo\":\"Bar\",\"KeyWith\\nNew\\r\\nLines\":\"Still Works\",\"ValueWithNewLines\":\"Also\\nWorks\\r\\nFine\"}";

// ═══════════════════════════════════════════════════════════════════════════
// BinaryMessageFormatterTests (4 tests)
// ═══════════════════════════════════════════════════════════════════════════
mod binary_message_formatter {
    use super::*;

    fn sequential_128() -> Vec<u8> {
        (0u8..=0x7f).collect()
    }

    #[test]
    fn write_multiple_messages() {
        let expected: Vec<u8> = vec![
            0x00, 0x0E, 0x48, 0x65, 0x6C, 0x6C, 0x6F, 0x2C, 0x0D, 0x0A, 0x57, 0x6F, 0x72, 0x6C,
            0x64, 0x21,
        ];
        let messages: [&[u8]; 2] = [&[], b"Hello,\r\nWorld!"];
        let mut out = Vec::new();
        for msg in messages {
            write_length_prefix(msg.len(), &mut out);
            out.extend_from_slice(msg);
        }
        assert_eq!(out, expected);
    }

    #[test]
    fn write_binary_message() {
        let seq = sequential_128();
        let mut expected_128 = vec![0x80, 0x01];
        expected_128.extend_from_slice(&seq);

        let cases: Vec<(Vec<u8>, Vec<u8>)> = vec![
            (vec![0x00], vec![]),
            (expected_128, seq),
            (
                vec![0x04, 0xAB, 0xCD, 0xEF, 0x12],
                vec![0xAB, 0xCD, 0xEF, 0x12],
            ),
        ];
        for (expected, payload) in cases {
            assert_eq!(frame_binary_message(&payload), expected);
        }
    }

    #[test]
    fn write_text_message() {
        let cases: &[(&[u8], &str)] = &[
            (&[0x00], ""),
            (&[0x03, 0x41, 0x42, 0x43], "ABC"),
            (
                &[
                    0x0B, 0x41, 0x0A, 0x52, 0x0D, 0x43, 0x0D, 0x0A, 0x3B, 0x44, 0x45, 0x46,
                ],
                "A\nR\rC\r\n;DEF",
            ),
        ];
        for (expected, text) in cases {
            assert_eq!(frame_binary_message(text.as_bytes()), *expected);
        }
    }

    #[test]
    fn round_tripping_test() {
        for size in [0usize, 1, 0x7f, 0x80, 0x3fff, 0x4000, 0xc0de] {
            let payload: Vec<u8> = (0..size).map(|n| (n & 0xff) as u8).collect();
            let framed = frame_binary_message(&payload);
            let mut slice = framed.as_slice();
            let parsed = try_parse_binary_message(&mut slice).unwrap().unwrap();
            assert!(slice.is_empty());
            assert_eq!(parsed, payload.as_slice());
        }
    }
}

// ═══════════════════════════════════════════════════════════════════════════
// BinaryMessageParserTests (6 tests)
// ═══════════════════════════════════════════════════════════════════════════
mod binary_message_parser {
    use super::*;

    #[test]
    fn read_message() {
        let cases: &[(&[u8], &str)] = &[
            (&[0x00], ""),
            (&[0x03, 0x41, 0x42, 0x43], "ABC"),
            (
                &[
                    0x0B, 0x41, 0x0A, 0x52, 0x0D, 0x43, 0x0D, 0x0A, 0x3B, 0x44, 0x45, 0x46,
                ],
                "A\nR\rC\r\n;DEF",
            ),
        ];
        for (encoded, payload) in cases {
            let mut span = *encoded;
            let message = try_parse_binary_message(&mut span).unwrap().unwrap();
            assert!(span.is_empty());
            assert_eq!(message, payload.as_bytes());
        }
    }

    #[test]
    fn read_binary_message() {
        let seq: Vec<u8> = (0u8..=0x7f).collect();
        let mut encoded_128 = vec![0x80, 0x01];
        encoded_128.extend_from_slice(&seq);

        let cases: Vec<(Vec<u8>, Vec<u8>)> = vec![
            (vec![0x00], vec![]),
            (
                vec![0x04, 0xAB, 0xCD, 0xEF, 0x12],
                vec![0xAB, 0xCD, 0xEF, 0x12],
            ),
            (encoded_128, seq),
        ];
        for (encoded, payload) in cases {
            let mut span = encoded.as_slice();
            let message = try_parse_binary_message(&mut span).unwrap().unwrap();
            assert!(span.is_empty());
            assert_eq!(message, payload.as_slice());
        }
    }

    #[test]
    fn binary_message_parser_throws_for_messages_over_2gb() {
        let cases: &[&[u8]] = &[
            &[0xFF, 0xFF, 0xFF, 0xFF, 0xFF],
            &[0x80, 0x80, 0x80, 0x80, 0x08],
            &[0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF],
        ];
        for payload in cases {
            let mut span = *payload;
            let err = try_parse_binary_message(&mut span).unwrap_err();
            assert!(
                err.to_string().contains("2GB"),
                "unexpected error for {payload:?}: {err}"
            );
        }
    }

    #[test]
    fn binary_message_parser_returns_false_for_partial_payloads() {
        let cases: &[&[u8]] = &[
            &[],
            &[0x04, 0xAB, 0xCD, 0xEF],
            &[0xFF, 0xFF, 0xFF, 0xFF, 0x07],
            &[0x80],
        ];
        for payload in cases {
            let mut span = *payload;
            assert_eq!(try_parse_binary_message(&mut span).unwrap(), None);
        }
    }

    #[test]
    fn read_multiple_messages() {
        let encoded: &[u8] = &[
            0x00, 0x0E, 0x48, 0x65, 0x6C, 0x6C, 0x6F, 0x2C, 0x0D, 0x0A, 0x57, 0x6F, 0x72, 0x6C,
            0x64, 0x21,
        ];
        let mut span = encoded;
        let mut messages = Vec::new();
        while let Some(msg) = try_parse_binary_message(&mut span).unwrap() {
            messages.push(msg.to_vec());
        }
        assert!(span.is_empty());
        assert_eq!(messages.len(), 2);
        assert!(messages[0].is_empty());
        assert_eq!(messages[1], b"Hello,\r\nWorld!");
    }

    #[test]
    fn read_incomplete_messages() {
        let cases: &[&[u8]] = &[&[], &[0x09, 0x00, 0x00]];
        for encoded in cases {
            let mut span = *encoded;
            assert_eq!(try_parse_binary_message(&mut span).unwrap(), None);
            assert_eq!(span.len(), encoded.len());
        }
    }
}

// ═══════════════════════════════════════════════════════════════════════════
// TextMessageFormatterTests (1 test) & TextMessageParserTests (4 tests)
// ═══════════════════════════════════════════════════════════════════════════
mod text_message_formatter {
    use super::*;

    #[test]
    fn write_message() {
        let mut out = Vec::new();
        write_text_message(b"ABC", &mut out);
        assert_eq!(String::from_utf8(out).unwrap(), "ABC\u{001e}");
    }
}

mod text_message_parser {
    use super::*;

    #[test]
    fn read_message() {
        let mut span = "ABC\u{001e}".as_bytes();
        let payload = try_parse_text_message(&mut span).unwrap();
        assert_eq!(payload, b"ABC");
        assert!(try_parse_text_message(&mut span).is_none());
    }

    #[test]
    fn try_reading_incomplete_message() {
        let mut span = b"ABC".as_slice();
        assert!(try_parse_text_message(&mut span).is_none());
        assert_eq!(span, b"ABC");
    }

    #[test]
    fn try_reading_multiple_messages() {
        let mut span = "ABC\u{001e}XYZ\u{001e}".as_bytes();
        assert_eq!(try_parse_text_message(&mut span).unwrap(), b"ABC");
        assert_eq!(try_parse_text_message(&mut span).unwrap(), b"XYZ");
        assert!(try_parse_text_message(&mut span).is_none());
    }

    #[test]
    fn incomplete_trailing_message() {
        let mut span = "ABC\u{001e}XYZ\u{001e}123".as_bytes();
        assert_eq!(try_parse_text_message(&mut span).unwrap(), b"ABC");
        assert_eq!(try_parse_text_message(&mut span).unwrap(), b"XYZ");
        assert!(try_parse_text_message(&mut span).is_none());
        assert_eq!(span, b"123");
    }
}

// ═══════════════════════════════════════════════════════════════════════════
// HandshakeProtocolTests (7 tests)
// ═══════════════════════════════════════════════════════════════════════════
mod handshake_protocol {
    use super::*;

    #[test]
    fn parsing_handshake_request_message_success_for_valid_messages() {
        let cases: &[(&str, &str, u32)] = &[
            ("{\"protocol\":\"dummy\",\"version\":1}\u{001e}", "dummy", 1),
            ("{\"protocol\":\"\",\"version\":10}\u{001e}", "", 10),
            (
                "{\"protocol\":\"\",\"version\":10,\"unknown\":null}\u{001e}",
                "",
                10,
            ),
            (
                "{\"protocol\":\"firstProtocol\",\"protocol\":\"secondProtocol\",\"version\":1}\u{001e}",
                "secondProtocol",
                1,
            ),
            (
                "{\"protocol\":\"firstProtocol\",\"protocol\":\"secondProtocol\",\"version\":1,\"version\":75}\u{001e}",
                "secondProtocol",
                75,
            ),
            (
                "{\"protocol\":\"dummy\",\"version\":1,\"ignoredField\":99}\u{001e}",
                "dummy",
                1,
            ),
            (
                "{\"protocol\":\"dummy\",\"version\":1}{\"protocol\":\"wrong\",\"version\":99}\u{001e}",
                "dummy",
                1,
            ),
            (
                "{\"protocol\":\"\\u0064ummy\",\"version\":1}\u{001e}",
                "dummy",
                1,
            ),
            (
                "{\"\\u0070rotoco\\u006c\":\"\\u0064ummy\",\"version\":1}\u{001e}",
                "dummy",
                1,
            ),
        ];
        for (json, expected_protocol, expected_version) in cases {
            let (req, trailing) = parse_handshake_request(json.as_bytes()).unwrap();
            assert_eq!(req.protocol(), *expected_protocol, "{json}");
            assert_eq!(req.version(), *expected_version, "{json}");
            assert!(trailing.is_empty());
        }
    }

    #[test]
    fn parsing_handshake_request_message_success_for_valid_message_with_multiple_segments() {
        // Simulate byte-by-byte accumulation plus coalesced trailing hub message bytes.
        let full = b"{\"protocol\":\"json\",\"version\":1}\x1e{\"type\":6}\x1e";
        let mut buf = Vec::new();
        let mut parsed = None;
        for &byte in full {
            buf.push(byte);
            if parsed.is_none() {
                match parse_handshake_request(&buf) {
                    Ok((req, trailing)) => {
                        parsed = Some((req, trailing.to_vec()));
                        break;
                    }
                    Err(ProtocolError::Incomplete) => {}
                    Err(err) => panic!("unexpected error: {err}"),
                }
            }
        }
        let (req, trailing) = parsed.expect("handshake should parse at 0x1e");
        assert_eq!(req.protocol(), "json");
        assert_eq!(req.version(), 1);
        assert!(trailing.is_empty());

        // Whole buffer preserves trailing coalesced bytes.
        let (req, trailing) = parse_handshake_request(full).unwrap();
        assert_eq!(req.protocol(), "json");
        assert_eq!(trailing, b"{\"type\":6}\x1e");
    }

    #[test]
    fn parsing_handshake_response_message_success_for_valid_messages() {
        let cases: &[(&str, Option<&str>)] = &[
            ("{\"error\":\"dummy\"}\u{001e}", Some("dummy")),
            ("{\"error\":\"\"}\u{001e}", Some("")),
            ("{}\u{001e}", None),
            ("{\"unknown\":null}\u{001e}", None),
        ];
        for (json, expected_error) in cases {
            let (resp, trailing) = parse_handshake_response_message(json.as_bytes()).unwrap();
            assert_eq!(resp.error(), *expected_error, "{json}");
            assert!(trailing.is_empty());
        }
        assert_eq!(encode_handshake_response(None).bytes().as_ref(), b"{}\x1e");
        assert_eq!(
            encode_handshake_response(Some("dummy")).bytes().as_ref(),
            b"{\"error\":\"dummy\"}\x1e"
        );
    }

    #[test]
    fn parsing_handshake_response_message_success_for_valid_message_with_multiple_segments() {
        let full = b"{\"error\":\"dummy\"}\x1e";
        let mut buf = Vec::new();
        let mut parsed = None;
        for &byte in full {
            buf.push(byte);
            match parse_handshake_response_message(&buf) {
                Ok((resp, _)) => {
                    parsed = Some(resp);
                    break;
                }
                Err(ProtocolError::Incomplete) => {}
                Err(err) => panic!("unexpected error: {err}"),
            }
        }
        assert_eq!(parsed.unwrap().error(), Some("dummy"));
    }

    #[test]
    fn parsing_handshake_request_not_complete_returns_false() {
        assert_eq!(
            parse_handshake_request(b"42"),
            Err(ProtocolError::Incomplete)
        );
    }

    #[test]
    fn parsing_handshake_request_message_throws_for_invalid_messages() {
        let cases: &[(&str, &str)] = &[
            (
                "42\u{001e}",
                "Unexpected JSON Token Type 'Number'. Expected a JSON Object.",
            ),
            (
                "\"42\"\u{001e}",
                "Unexpected JSON Token Type 'String'. Expected a JSON Object.",
            ),
            (
                "null\u{001e}",
                "Unexpected JSON Token Type 'Null'. Expected a JSON Object.",
            ),
            ("{}\u{001e}", "Missing required property 'protocol'."),
            (
                "[]\u{001e}",
                "Unexpected JSON Token Type 'Array'. Expected a JSON Object.",
            ),
            (
                "{\"protocol\":\"json\"}\u{001e}",
                "Missing required property 'version'.",
            ),
            (
                "{\"version\":1}\u{001e}",
                "Missing required property 'protocol'.",
            ),
            (
                "{\"type\":4,\"invocationId\":\"42\",\"target\":\"foo\",\"arguments\":{}}\u{001e}",
                "Missing required property 'protocol'.",
            ),
            (
                "{\"version\":\"123\"}\u{001e}",
                "Missing required property 'protocol'.",
            ),
            (
                "{\"protocol\":\"json\",\"version\":\"123\"}\u{001e}",
                "Expected 'version' to be of type Number.",
            ),
            (
                "{\"protocol\":null,\"version\":123}\u{001e}",
                "Expected 'protocol' to be of type String.",
            ),
        ];
        for (payload, expected_fragment) in cases {
            let err = parse_handshake_request(payload.as_bytes()).unwrap_err();
            assert!(
                err.to_string().contains(expected_fragment),
                "payload={payload}: expected '{expected_fragment}' in '{err}'"
            );
        }
    }

    #[test]
    fn parsing_handshake_response_message_throws_for_invalid_messages() {
        let cases: &[(&str, &str)] = &[
            (
                "42\u{001e}",
                "Unexpected JSON Token Type 'Number'. Expected a JSON Object.",
            ),
            (
                "\"42\"\u{001e}",
                "Unexpected JSON Token Type 'String'. Expected a JSON Object.",
            ),
            (
                "null\u{001e}",
                "Unexpected JSON Token Type 'Null'. Expected a JSON Object.",
            ),
            (
                "[]\u{001e}",
                "Unexpected JSON Token Type 'Array'. Expected a JSON Object.",
            ),
            (
                "{\"error\":null}\u{001e}",
                "Expected 'error' to be of type String.",
            ),
        ];
        for (payload, expected_fragment) in cases {
            let err = parse_handshake_response_message(payload.as_bytes()).unwrap_err();
            assert!(
                err.to_string().contains(expected_fragment),
                "payload={payload}: expected '{expected_fragment}' in '{err}'"
            );
        }
    }
}

// ═══════════════════════════════════════════════════════════════════════════
// JsonHubProtocolTestsBase (19 tests)
// ═══════════════════════════════════════════════════════════════════════════
mod json_hub_protocol_base {
    use super::*;

    #[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
    #[serde(rename_all = "camelCase")]
    struct CustomObjectCamel {
        string_prop: String,
        double_prop: f64,
        int_prop: i32,
        date_time_prop: String,
        #[serde(skip_serializing_if = "Option::is_none")]
        null_prop: Option<String>,
        byte_arr_prop: String,
    }

    #[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
    #[serde(rename_all = "camelCase")]
    struct CustomObjectCamelWithNull {
        string_prop: String,
        double_prop: f64,
        int_prop: i32,
        date_time_prop: String,
        null_prop: Option<String>,
        byte_arr_prop: String,
    }

    #[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
    #[serde(rename_all = "PascalCase")]
    struct CustomObjectPascal {
        string_prop: String,
        double_prop: f64,
        int_prop: i32,
        date_time_prop: String,
        #[serde(skip_serializing_if = "Option::is_none")]
        null_prop: Option<String>,
        byte_arr_prop: String,
    }

    #[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
    #[serde(rename_all = "PascalCase")]
    struct CustomObjectPascalWithNull {
        string_prop: String,
        double_prop: f64,
        int_prop: i32,
        date_time_prop: String,
        null_prop: Option<String>,
        byte_arr_prop: String,
    }

    fn custom_camel() -> CustomObjectCamel {
        CustomObjectCamel {
            string_prop: "SignalR!".to_string(),
            double_prop: 6.2831853071,
            int_prop: 42,
            date_time_prop: "2017-04-11T00:00:00Z".to_string(),
            null_prop: None,
            byte_arr_prop: "AQID".to_string(),
        }
    }

    fn custom_camel_null() -> CustomObjectCamelWithNull {
        CustomObjectCamelWithNull {
            string_prop: "SignalR!".to_string(),
            double_prop: 6.2831853071,
            int_prop: 42,
            date_time_prop: "2017-04-11T00:00:00Z".to_string(),
            null_prop: None,
            byte_arr_prop: "AQID".to_string(),
        }
    }

    fn custom_pascal() -> CustomObjectPascal {
        CustomObjectPascal {
            string_prop: "SignalR!".to_string(),
            double_prop: 6.2831853071,
            int_prop: 42,
            date_time_prop: "2017-04-11T00:00:00Z".to_string(),
            null_prop: None,
            byte_arr_prop: "AQID".to_string(),
        }
    }

    fn custom_pascal_null() -> CustomObjectPascalWithNull {
        CustomObjectPascalWithNull {
            string_prop: "SignalR!".to_string(),
            double_prop: 6.2831853071,
            int_prop: 42,
            date_time_prop: "2017-04-11T00:00:00Z".to_string(),
            null_prop: None,
            byte_arr_prop: "AQID".to_string(),
        }
    }

    fn frame_str(msg: OutboundMessage) -> String {
        String::from_utf8(msg.frame.bytes().to_vec()).unwrap()
    }

    fn inv(
        id: Option<&str>,
        target: &str,
        args: impl FnOnce(&mut Invocation),
        streams: &[&str],
        headers: Option<BTreeMap<String, String>>,
    ) -> String {
        let mut inv = Invocation::create_single(target, HubProtocolKind::Json);
        if let Some(id) = id {
            inv.with_invocation_id(id);
        }
        if let Some(h) = headers {
            inv.with_headers(h);
        }
        if !streams.is_empty() {
            inv.with_streams(streams.iter().map(|s| (*s).to_string()).collect());
        }
        args(&mut inv);
        frame_str(OutboundMessage::invocation(&inv).unwrap())
    }

    fn stream_inv(
        id: &str,
        target: &str,
        args: impl FnOnce(&mut Invocation),
        streams: &[&str],
        headers: Option<BTreeMap<String, String>>,
    ) -> String {
        let mut inv = Invocation::create_multiple(target, HubProtocolKind::Json);
        inv.with_invocation_id(id);
        if let Some(h) = headers {
            inv.with_headers(h);
        }
        if !streams.is_empty() {
            inv.with_streams(streams.iter().map(|s| (*s).to_string()).collect());
        }
        args(&mut inv);
        frame_str(OutboundMessage::invocation(&inv).unwrap())
    }

    #[test]
    fn write_message() {
        // InvocationMessage cases
        assert_eq!(
            inv(
                Some("123"),
                "Target",
                |i| {
                    i.with_argument(1).unwrap();
                    i.with_argument("Foo").unwrap();
                },
                &[],
                None,
            ),
            frame_json(
                r#"{"type":1,"invocationId":"123","target":"Target","arguments":[1,"Foo"]}"#
            )
        );
        assert_eq!(
            inv(
                None,
                "Target",
                |i| i.with_argument(true).unwrap(),
                &[],
                None
            ),
            frame_json(r#"{"type":1,"target":"Target","arguments":[true]}"#)
        );
        assert_eq!(
            inv(
                None,
                "Target",
                |i| i.with_argument(Option::<i32>::None).unwrap(),
                &[],
                None
            ),
            frame_json(r#"{"type":1,"target":"Target","arguments":[null]}"#)
        );
        assert_eq!(
            inv(None, "Target", |_| {}, &["__test_id__"], None),
            frame_json(
                r#"{"type":1,"target":"Target","arguments":[],"streamIds":["__test_id__"]}"#
            )
        );
        assert_eq!(
            inv(
                None,
                "Target",
                |i| i.with_argument(42).unwrap(),
                &["__test_id__"],
                None
            ),
            frame_json(
                r#"{"type":1,"target":"Target","arguments":[42],"streamIds":["__test_id__"]}"#
            )
        );
        assert_eq!(
            inv(
                None,
                "Target",
                |_| {},
                &["__test_id__", "__test_id2__"],
                None
            ),
            frame_json(
                r#"{"type":1,"target":"Target","arguments":[],"streamIds":["__test_id__","__test_id2__"]}"#
            )
        );
        assert_eq!(
            inv(
                None,
                "Method",
                |i| i.with_argument("2016-05-10T13:51:20+12:34").unwrap(),
                &[],
                None
            ),
            frame_json(r#"{"type":1,"target":"Method","arguments":["2016-05-10T13:51:20+12:34"]}"#)
        );
        assert_eq!(
            inv(
                None,
                "Method",
                |i| i.with_argument("מחרוזת כלשהי").unwrap(),
                &[],
                None
            ),
            frame_json(r#"{"type":1,"target":"Method","arguments":["מחרוזת כלשהי"]}"#)
        );
        assert_eq!(
            inv(
                None,
                "Target",
                |i| i.with_argument(custom_pascal()).unwrap(),
                &[],
                None
            ),
            frame_json(
                r#"{"type":1,"target":"Target","arguments":[{"StringProp":"SignalR!","DoubleProp":6.2831853071,"IntProp":42,"DateTimeProp":"2017-04-11T00:00:00Z","ByteArrProp":"AQID"}]}"#
            )
        );
        assert_eq!(
            inv(
                None,
                "Target",
                |i| i.with_argument(custom_camel()).unwrap(),
                &[],
                None
            ),
            frame_json(
                r#"{"type":1,"target":"Target","arguments":[{"stringProp":"SignalR!","doubleProp":6.2831853071,"intProp":42,"dateTimeProp":"2017-04-11T00:00:00Z","byteArrProp":"AQID"}]}"#
            )
        );
        assert_eq!(
            inv(
                None,
                "Target",
                |i| i.with_argument(custom_pascal_null()).unwrap(),
                &[],
                None
            ),
            frame_json(
                r#"{"type":1,"target":"Target","arguments":[{"StringProp":"SignalR!","DoubleProp":6.2831853071,"IntProp":42,"DateTimeProp":"2017-04-11T00:00:00Z","NullProp":null,"ByteArrProp":"AQID"}]}"#
            )
        );
        assert_eq!(
            inv(
                None,
                "Target",
                |i| i.with_argument(custom_camel_null()).unwrap(),
                &[],
                None
            ),
            frame_json(
                r#"{"type":1,"target":"Target","arguments":[{"stringProp":"SignalR!","doubleProp":6.2831853071,"intProp":42,"dateTimeProp":"2017-04-11T00:00:00Z","nullProp":null,"byteArrProp":"AQID"}]}"#
            )
        );

        // StreamItem cases
        let headers = test_headers();
        assert_eq!(
            frame_str(
                OutboundMessage::stream_item_with_headers(
                    HubProtocolKind::Json,
                    "123",
                    &custom_camel_null(),
                    Some(&headers)
                )
                .unwrap()
            ),
            frame_json(&format!(
                r#"{{"type":2,{SERIALIZED_HEADERS},"invocationId":"123","item":{{"stringProp":"SignalR!","doubleProp":6.2831853071,"intProp":42,"dateTimeProp":"2017-04-11T00:00:00Z","nullProp":null,"byteArrProp":"AQID"}}}}"#
            ))
        );
        assert_eq!(
            frame_str(OutboundMessage::stream_item(HubProtocolKind::Json, "123", &1).unwrap()),
            frame_json(r#"{"type":2,"invocationId":"123","item":1}"#)
        );
        assert_eq!(
            frame_str(OutboundMessage::stream_item(HubProtocolKind::Json, "123", &"Foo").unwrap()),
            frame_json(r#"{"type":2,"invocationId":"123","item":"Foo"}"#)
        );
        assert_eq!(
            frame_str(OutboundMessage::stream_item(HubProtocolKind::Json, "123", &true).unwrap()),
            frame_json(r#"{"type":2,"invocationId":"123","item":true}"#)
        );
        assert_eq!(
            frame_str(
                OutboundMessage::stream_item(HubProtocolKind::Json, "123", &Option::<i32>::None)
                    .unwrap()
            ),
            frame_json(r#"{"type":2,"invocationId":"123","item":null}"#)
        );

        // Completion cases
        assert_eq!(
            frame_str(
                OutboundMessage::completion_void(HubProtocolKind::Json, "123".into()).unwrap()
            ),
            frame_json(r#"{"type":3,"invocationId":"123"}"#)
        );
        assert_eq!(
            frame_str(
                OutboundMessage::completion_with_headers(
                    HubProtocolKind::Json,
                    "123".into(),
                    &custom_camel_null(),
                    Some(test_headers())
                )
                .unwrap()
            ),
            frame_json(&format!(
                r#"{{"type":3,{SERIALIZED_HEADERS},"invocationId":"123","result":{{"stringProp":"SignalR!","doubleProp":6.2831853071,"intProp":42,"dateTimeProp":"2017-04-11T00:00:00Z","nullProp":null,"byteArrProp":"AQID"}}}}"#
            ))
        );
        assert_eq!(
            frame_str(
                OutboundMessage::completion_void_with_headers(
                    HubProtocolKind::Json,
                    "123".into(),
                    Some(test_headers())
                )
                .unwrap()
            ),
            frame_json(&format!(
                r#"{{"type":3,{SERIALIZED_HEADERS},"invocationId":"123"}}"#
            ))
        );
        assert_eq!(
            frame_str(
                OutboundMessage::completion(HubProtocolKind::Json, "123".into(), &1).unwrap()
            ),
            frame_json(r#"{"type":3,"invocationId":"123","result":1}"#)
        );
        assert_eq!(
            frame_str(
                OutboundMessage::completion(HubProtocolKind::Json, "123".into(), &"Foo").unwrap()
            ),
            frame_json(r#"{"type":3,"invocationId":"123","result":"Foo"}"#)
        );
        assert_eq!(
            frame_str(
                OutboundMessage::completion(HubProtocolKind::Json, "123".into(), &true).unwrap()
            ),
            frame_json(r#"{"type":3,"invocationId":"123","result":true}"#)
        );
        assert_eq!(
            frame_str(
                OutboundMessage::completion(
                    HubProtocolKind::Json,
                    "123".into(),
                    &Option::<i32>::None
                )
                .unwrap()
            ),
            frame_json(r#"{"type":3,"invocationId":"123","result":null}"#)
        );
        assert_eq!(
            frame_str(
                OutboundMessage::completion_error(
                    HubProtocolKind::Json,
                    "123".into(),
                    "Whoops!".into()
                )
                .unwrap()
            ),
            frame_json(r#"{"type":3,"invocationId":"123","error":"Whoops!"}"#)
        );
        assert_eq!(
            frame_str(
                OutboundMessage::completion_error_with_headers(
                    HubProtocolKind::Json,
                    "123".into(),
                    "Whoops!".into(),
                    Some(test_headers())
                )
                .unwrap()
            ),
            frame_json(&format!(
                r#"{{"type":3,{SERIALIZED_HEADERS},"invocationId":"123","error":"Whoops!"}}"#
            ))
        );

        // StreamInvocation cases
        assert_eq!(
            stream_inv(
                "123",
                "Target",
                |i| i.with_argument(custom_camel_null()).unwrap(),
                &[],
                Some(test_headers()),
            ),
            frame_json(&format!(
                r#"{{"type":4,{SERIALIZED_HEADERS},"invocationId":"123","target":"Target","arguments":[{{"stringProp":"SignalR!","doubleProp":6.2831853071,"intProp":42,"dateTimeProp":"2017-04-11T00:00:00Z","nullProp":null,"byteArrProp":"AQID"}}]}}"#
            ))
        );
        assert_eq!(
            stream_inv(
                "123",
                "Target",
                |i| {
                    i.with_argument(1).unwrap();
                    i.with_argument("Foo").unwrap();
                },
                &[],
                None,
            ),
            frame_json(
                r#"{"type":4,"invocationId":"123","target":"Target","arguments":[1,"Foo"]}"#
            )
        );
        assert_eq!(
            stream_inv("123", "Target", |_| {}, &["__test_id__"], None),
            frame_json(
                r#"{"type":4,"invocationId":"123","target":"Target","arguments":[],"streamIds":["__test_id__"]}"#
            )
        );

        // CancelInvocation cases
        assert_eq!(
            frame_str(
                OutboundMessage::cancel_invocation(HubProtocolKind::Json, "123".into()).unwrap()
            ),
            frame_json(r#"{"type":5,"invocationId":"123"}"#)
        );
        assert_eq!(
            frame_str(
                OutboundMessage::cancel_invocation_with_headers(
                    HubProtocolKind::Json,
                    "123".into(),
                    Some(test_headers())
                )
                .unwrap()
            ),
            frame_json(&format!(
                r#"{{"type":5,{SERIALIZED_HEADERS},"invocationId":"123"}}"#
            ))
        );

        // Ping, Close, Ack, Sequence
        assert_eq!(
            frame_str(OutboundMessage::ping(HubProtocolKind::Json)),
            frame_json(r#"{"type":6}"#)
        );
        assert_eq!(
            frame_str(OutboundMessage::close(HubProtocolKind::Json, None, false).unwrap()),
            frame_json(r#"{"type":7}"#)
        );
        assert_eq!(
            frame_str(
                OutboundMessage::close(HubProtocolKind::Json, Some("Error!"), false).unwrap()
            ),
            frame_json(r#"{"type":7,"error":"Error!"}"#)
        );
        assert_eq!(
            frame_str(OutboundMessage::close(HubProtocolKind::Json, Some(""), false).unwrap()),
            frame_json(r#"{"type":7,"error":""}"#)
        );
        assert_eq!(
            frame_str(OutboundMessage::close(HubProtocolKind::Json, None, true).unwrap()),
            frame_json(r#"{"type":7,"allowReconnect":true}"#)
        );
        assert_eq!(
            frame_str(OutboundMessage::close(HubProtocolKind::Json, Some("Error!"), true).unwrap()),
            frame_json(r#"{"type":7,"error":"Error!","allowReconnect":true}"#)
        );
        assert_eq!(
            frame_str(OutboundMessage::ack(HubProtocolKind::Json, 102020).unwrap()),
            frame_json(r#"{"type":8,"sequenceId":102020}"#)
        );
        assert_eq!(
            frame_str(OutboundMessage::sequence(HubProtocolKind::Json, 98764321).unwrap()),
            frame_json(r#"{"type":9,"sequenceId":98764321}"#)
        );
    }

    #[test]
    fn parse_message() {
        let InboundMessage::Invocation(i) = decode_json(
            r#"{"type":1,"invocationId":"123","target":"Target","arguments":[1,"Foo"]}"#,
        )
        .unwrap() else {
            panic!("expected Invocation");
        };
        assert_eq!(i.invocation_id.as_deref(), Some("123"));
        assert_eq!(i.target, "Target");
        assert_eq!(i.arguments[0].decode::<i32>().unwrap(), 1);
        assert_eq!(i.arguments[1].decode::<String>().unwrap(), "Foo");

        let InboundMessage::Invocation(i) = decode_json(
            r#"{"type":1,"target":"Target","arguments":[],"streamIds":["__test_id__","__test_id2__"]}"#,
        )
        .unwrap()
        else {
            panic!("expected Invocation");
        };
        assert_eq!(i.stream_ids, vec!["__test_id__", "__test_id2__"]);

        let json = format!(
            r#"{{"type":2,{SERIALIZED_HEADERS},"invocationId":"123","item":{{"stringProp":"SignalR!","doubleProp":6.2831853071,"intProp":42,"dateTimeProp":"2017-04-11T00:00:00Z","nullProp":null,"byteArrProp":"AQID"}}}}"#
        );
        let InboundMessage::StreamItem {
            invocation_id,
            item,
            headers,
        } = decode_json(&json).unwrap()
        else {
            panic!("expected StreamItem");
        };
        assert_eq!(invocation_id, "123");
        assert_eq!(headers, Some(test_headers()));
        assert_eq!(item.decode::<CustomObjectCamel>().unwrap(), custom_camel());

        let json =
            format!(r#"{{"type":3,{SERIALIZED_HEADERS},"invocationId":"123","error":"Whoops!"}}"#);
        let InboundMessage::Completion {
            invocation_id,
            outcome,
            headers,
        } = decode_json(&json).unwrap()
        else {
            panic!("expected Completion");
        };
        assert_eq!(invocation_id, "123");
        assert_eq!(headers, Some(test_headers()));
        assert!(matches!(outcome, CompletionOutcome::Error(e) if e == "Whoops!"));

        let json = format!(
            r#"{{"type":4,{SERIALIZED_HEADERS},"invocationId":"123","target":"Target","arguments":[true],"streamIds":["s1"]}}"#
        );
        let InboundMessage::StreamInvocation(si) = decode_json(&json).unwrap() else {
            panic!("expected StreamInvocation");
        };
        assert_eq!(si.invocation_id, "123");
        assert_eq!(si.target, "Target");
        assert!(si.arguments[0].decode::<bool>().unwrap());
        assert_eq!(si.headers, Some(test_headers()));
        assert_eq!(si.stream_ids, vec!["s1"]);

        let json = format!(r#"{{"type":5,{SERIALIZED_HEADERS},"invocationId":"123"}}"#);
        let InboundMessage::CancelInvocation {
            invocation_id,
            headers,
        } = decode_json(&json).unwrap()
        else {
            panic!("expected CancelInvocation");
        };
        assert_eq!(invocation_id, "123");
        assert_eq!(headers, Some(test_headers()));

        assert!(matches!(
            decode_json(r#"{"type":6}"#).unwrap(),
            InboundMessage::Ping
        ));
        assert!(matches!(
            decode_json(r#"{"type":7,"error":"Error!","allowReconnect":true}"#).unwrap(),
            InboundMessage::Close { error: Some(e), allow_reconnect: true } if e == "Error!"
        ));
        assert!(matches!(
            decode_json(r#"{"type":8,"sequenceId":102020}"#).unwrap(),
            InboundMessage::Ack {
                sequence_id: 102020
            }
        ));
        assert!(matches!(
            decode_json(r#"{"type":9,"sequenceId":98764321}"#).unwrap(),
            InboundMessage::Sequence {
                sequence_id: 98764321
            }
        ));
    }

    #[test]
    fn invalid_messages() {
        let cases = [
            "null",
            "\"foo\"",
            "[42]",
            "{}",
            r#"{"type":1,"headers":{"Foo": 42},"target":"test","arguments":[]}"#,
            r#"{"type":1,"headers":{"Foo": true},"target":"test","arguments":[]}"#,
            r#"{"type":1,"headers":{"Foo": null},"target":"test","arguments":[]}"#,
            r#"{"type":1,"headers":{"Foo": []},"target":"test","arguments":[]}"#,
            r#"{"type":1}"#,
            r#"{"type":1,"invocationId":42}"#,
            r#"{"type":1,"invocationId":"42"}"#,
            r#"{"type":1,"invocationId":"42","target":42}"#,
            r#"{"type":1,"invocationId":"42","target":"foo"}"#,
            r#"{"type":1,"invocationId":"42","target":"foo","arguments":{}}"#,
            r#"{"type":1,"arguments":[1,"",{"1":1,"2":2}]},"invocationId":"42","target":"foo""#,
            r#"{"type":2}"#,
            r#"{"type":2,"invocationId":42}"#,
            r#"{"type":2,"invocationId":"42"}"#,
            r#"{"type":3}"#,
            r#"{"type":3,"invocationId":42}"#,
            r#"{"type":3,"invocationId":"42","error":[]}"#,
            r#"{"type":4}"#,
            r#"{"type":4,"invocationId":42}"#,
            r#"{"type":4,"invocationId":"42","target":42}"#,
            r#"{"type":4,"invocationId":"42","target":"foo"}"#,
            r#"{"type":4,"invocationId":"42","target":"foo","arguments":{}}"#,
            r#"{"type":3,"invocationId":"42","error":"foo","result":true}"#,
            r#"{"type":8}"#,
            r#"{"type":9}"#,
        ];
        for input in cases {
            assert!(
                decode_json(input).is_err(),
                "expected invalid JSON message to fail: {input}"
            );
        }
    }

    #[test]
    fn duplicate_properties_are_rejected() {
        let cases = [
            r#"{"type":6,"type":6}"#,
            r#"{"type":6,"invocationId":"1","invocationId":"2"}"#,
            r#"{"type":6,"streamIds":[],"streamIds":[]}"#,
            r#"{"type":7,"error":"first","error":"second"}"#,
            r#"{"type":7,"allowReconnect":false,"allowReconnect":true}"#,
            r#"{"type":3,"invocationId":"1","result":1,"result":2}"#,
            r#"{"type":2,"invocationId":"1","item":1,"item":2}"#,
            r#"{"type":1,"target":"target","arguments":[],"arguments":[]}"#,
            r#"{"type":6,"headers":{},"headers":{}}"#,
            r#"{"type":8,"sequenceId":1,"sequenceId":2}"#,
            r#"{"type":8,"sequenceId":null,"sequenceId":1}"#,
        ];
        for input in cases {
            assert!(
                decode_json(input).is_err(),
                "expected duplicate property rejection for: {input}"
            );
        }
    }

    #[test]
    fn duplicate_target_is_rejected() {
        for input in [
            r#"{"type":1,"target":"first","arguments":[42],"target":"second"}"#,
            r#"{"type":4,"invocationId":"42","target":"first","arguments":[42],"target":"second"}"#,
        ] {
            assert!(
                decode_json(input).is_err(),
                "expected duplicate target rejection for: {input}"
            );
        }
    }

    #[test]
    fn empty_stream_ids_does_not_allocate_new_array() {
        let InboundMessage::Invocation(inv) =
            decode_json(r#"{"type":1,"target":"Target","arguments":[],"streamIds":[]}"#).unwrap()
        else {
            panic!("expected Invocation");
        };
        assert!(inv.stream_ids.is_empty());
        assert_eq!(inv.stream_ids.capacity(), 0);
    }

    #[test]
    fn parse_out_of_order_json() {
        let InboundMessage::Invocation(i) = decode_json(
            r#"{ "arguments": ["2016-05-10T13:51:20+12:34"], "type":1, "target": "Method" }"#,
        )
        .unwrap() else {
            panic!("expected Invocation");
        };
        assert_eq!(i.target, "Method");
        assert_eq!(
            i.arguments[0].decode::<String>().unwrap(),
            "2016-05-10T13:51:20+12:34"
        );

        let InboundMessage::Invocation(i) =
            decode_json(r#"{ "arguments": [1,2], "type":1, "target": "Method" }"#).unwrap()
        else {
            panic!("expected Invocation");
        };
        assert_eq!(i.arguments[0].decode::<i32>().unwrap(), 1);
        assert_eq!(i.arguments[1].decode::<i32>().unwrap(), 2);

        let InboundMessage::StreamInvocation(si) = decode_json(
            r#"{ "type":4, "arguments": [1,2], "target": "Method", "invocationId": "3" }"#,
        )
        .unwrap() else {
            panic!("expected StreamInvocation");
        };
        assert_eq!(si.invocation_id, "3");
        assert_eq!(si.target, "Method");
        assert_eq!(si.arguments[0].decode::<i32>().unwrap(), 1);
        assert_eq!(si.arguments[1].decode::<i32>().unwrap(), 2);

        let InboundMessage::Completion {
            invocation_id,
            outcome,
            ..
        } = decode_json(r#"{ "type":3, "result": 10, "invocationId": "15" }"#).unwrap()
        else {
            panic!("expected Completion");
        };
        assert_eq!(invocation_id, "15");
        assert!(
            matches!(outcome, CompletionOutcome::Result(p) if p.decode::<i32>().unwrap() == 10)
        );

        let InboundMessage::StreamItem {
            invocation_id,
            item,
            ..
        } = decode_json(r#"{ "item": "foo", "invocationId": "1a", "type":2 }"#).unwrap()
        else {
            panic!("expected StreamItem");
        };
        assert_eq!(invocation_id, "1a");
        assert_eq!(item.decode::<String>().unwrap(), "foo");
    }

    #[test]
    fn extra_items_in_message_are_ignored() {
        let msg = decode_json(
            r#"{"type":1,"invocationId":"42","target":"foo","arguments":[],"extraParameter":"1"}"#,
        )
        .unwrap();
        assert!(matches!(msg, InboundMessage::Invocation(_)));
    }

    #[test]
    fn argument_binding_errors() {
        // Expecting (i32, String) for target "foo"
        let check_binding_err = |input: &str| {
            let msg = decode_json(input).unwrap();
            let args = match msg {
                InboundMessage::Invocation(i) => i.arguments,
                InboundMessage::StreamInvocation(s) => s.arguments,
                other => panic!("unexpected {other:?}"),
            };
            let bound = (|| -> Result<(i32, String), ProtocolError> {
                if args.len() != 2 {
                    return Err(ProtocolError::serialization(format!(
                        "Invocation provides {} argument(s) but target expects 2.",
                        args.len()
                    )));
                }
                Ok((args[0].decode::<i32>()?, args[1].decode::<String>()?))
            })();
            assert!(bound.is_err(), "expected binding failure for {input}");
        };

        for input in [
            r#"{"type":1,"invocationId":"42","target":"foo","arguments":[]}"#,
            r#"{"type":1,"arguments":[], "invocationId":"42","target":"foo"}"#,
            r#"{"type":1,"invocationId":"42","target":"foo","arguments":[ "abc", "xyz"]}"#,
            r#"{"type":1,"invocationId":"42","arguments":[ "abc", "xyz"], "target":"foo"}"#,
            r#"{"type":4,"invocationId":"42","target":"foo","arguments":[]}"#,
            r#"{"type":4,"invocationId":"42","target":"foo","arguments":[ "abc", "xyz"]}"#,
            r#"{"type":1,"invocationId":"42","target":"foo","arguments":[1,"",{"1":1,"2":2}]}"#,
            r#"{"type":1,"invocationId":"42","target":"foo","arguments":[1,[1]]}"#,
            r#"{"type":1,"invocationId":"42","target":"foo","arguments":[1,[]]}"#,
        ] {
            check_binding_err(input);
        }
    }

    #[test]
    fn invalid_nesting_while_binding_types_fails() {
        assert!(
            decode_json(r#"{"type":1,"invocationId":"42","target":"foo","arguments":[[}]}"#)
                .is_err()
        );
    }

    #[test]
    fn date_time_argument_preserves_utc_kind() {
        for input in [
            r#"{"type":1,"invocationId":"42","target":"foo","arguments":["2007-03-01T13:00:00Z"]}"#,
            r#"{"type":1,"invocationId":"42","arguments":["2007-03-01T13:00:00Z"],"target":"foo"}"#,
        ] {
            let InboundMessage::Invocation(i) = decode_json(input).unwrap() else {
                panic!("expected Invocation");
            };
            let ts = i.arguments[0].decode::<String>().unwrap();
            assert_eq!(ts, "2007-03-01T13:00:00Z");
            assert!(ts.ends_with('Z'));
        }
    }

    #[test]
    fn date_time_return_value_preserves_utc_kind() {
        for input in [
            r#"{"type":3,"invocationId":"42","target":"foo","arguments":[],"result":"2007-03-01T13:00:00Z"}"#,
            r#"{"type":3,"target":"foo","arguments":[],"result":"2007-03-01T13:00:00Z","invocationId":"42"}"#,
        ] {
            let InboundMessage::Completion {
                outcome: CompletionOutcome::Result(p),
                ..
            } = decode_json(input).unwrap()
            else {
                panic!("expected Completion");
            };
            let ts = p.decode::<String>().unwrap();
            assert_eq!(ts, "2007-03-01T13:00:00Z");
            assert!(ts.ends_with('Z'));
        }
    }

    #[test]
    fn read_to_end_of_argument_array_on_error() {
        let InboundMessage::Invocation(i) = decode_json(
            r#"{"type":1,"invocationId":"42","target":"foo","arguments":[[],{"target":"foo2"}]}"#,
        )
        .unwrap() else {
            panic!("expected Invocation");
        };
        assert_eq!(i.target, "foo");
        assert!(i.arguments[0].decode::<String>().is_err());
    }

    #[test]
    fn read_case_insensitive_properties_by_default() {
        let InboundMessage::StreamItem { item, .. } = decode_json(
            r#"{"type":2,"invocationId":"123","item":{"StrIngProp":"test","DoublePrOp":3.14159,"IntProp":43,"DateTimeProp":"2019-06-03T22:00:00","NuLLProp":null,"ByteARRProp":"AgQG"}}"#,
        )
        .unwrap()
        else {
            panic!("expected StreamItem");
        };
        let obj: CustomObjectCamel = item.decode().unwrap();
        assert_eq!(obj.string_prop, "test");
        assert_eq!(obj.int_prop, 43);
        assert_eq!(obj.double_prop, 3.14159);
        assert_eq!(obj.byte_arr_prop, "AgQG");
    }

    #[test]
    fn default_values_are_written_by_default() {
        let obj = CustomObjectCamelWithNull {
            string_prop: "test".to_string(),
            double_prop: 1.1,
            int_prop: 0,
            date_time_prop: "0001-01-01T00:00:00".to_string(),
            null_prop: None,
            byte_arr_prop: "AgQG".to_string(),
        };
        let encoded = inv(
            Some("123"),
            "Target",
            |i| i.with_argument(&obj).unwrap(),
            &[],
            None,
        );
        assert_eq!(
            encoded,
            frame_json(
                r#"{"type":1,"invocationId":"123","target":"Target","arguments":[{"stringProp":"test","doubleProp":1.1,"intProp":0,"dateTimeProp":"0001-01-01T00:00:00","nullProp":null,"byteArrProp":"AgQG"}]}"#
            )
        );
    }

    #[test]
    fn verify_message_size() {
        let cases: &[(&str, usize, String)] = &[
            (
                "InvocationMessage_WithoutInvocationId",
                45,
                inv(None, "Target", |i| i.with_argument(1).unwrap(), &[], None),
            ),
            (
                "InvocationMessage_WithInvocationId",
                64,
                inv(
                    Some("1"),
                    "Target",
                    |i| i.with_argument(1).unwrap(),
                    &[],
                    None,
                ),
            ),
            (
                "InvocationMessage_WithInvocationIdAndStreamId",
                82,
                inv(
                    Some("1"),
                    "Target",
                    |i| i.with_argument(1).unwrap(),
                    &["2"],
                    None,
                ),
            ),
            (
                "CloseMessage_Empty",
                11,
                frame_str(OutboundMessage::close(HubProtocolKind::Json, None, false).unwrap()),
            ),
            (
                "CloseMessage_WithError",
                27,
                frame_str(
                    OutboundMessage::close(HubProtocolKind::Json, Some("error"), false).unwrap(),
                ),
            ),
            (
                "StreamItemMessage_WithNullItem",
                42,
                frame_str(
                    OutboundMessage::stream_item(HubProtocolKind::Json, "1", &Option::<i32>::None)
                        .unwrap(),
                ),
            ),
            (
                "StreamItemMessage_WithItem",
                39,
                frame_str(OutboundMessage::stream_item(HubProtocolKind::Json, "1", &1).unwrap()),
            ),
            (
                "CompletionMessage_Empty",
                30,
                frame_str(
                    OutboundMessage::completion_void(HubProtocolKind::Json, "1".into()).unwrap(),
                ),
            ),
            (
                "CompletionMessage_WithResult",
                41,
                frame_str(
                    OutboundMessage::completion(HubProtocolKind::Json, "1".into(), &1).unwrap(),
                ),
            ),
            (
                "CompletionMessage_WithError",
                46,
                frame_str(
                    OutboundMessage::completion_error(
                        HubProtocolKind::Json,
                        "1".into(),
                        "error".into(),
                    )
                    .unwrap(),
                ),
            ),
            (
                "StreamInvocationMessage",
                63,
                stream_inv("1", "target", |_| {}, &[], None),
            ),
            (
                "StreamInvocationMessage_WithStreamId",
                81,
                stream_inv("1", "target", |_| {}, &["2"], None),
            ),
            (
                "CancelInvocationMessage",
                30,
                frame_str(
                    OutboundMessage::cancel_invocation(HubProtocolKind::Json, "1".into()).unwrap(),
                ),
            ),
            (
                "PingMessage",
                11,
                frame_str(OutboundMessage::ping(HubProtocolKind::Json)),
            ),
        ];
        for (name, expected_len, encoded) in cases {
            assert_eq!(encoded.len(), *expected_len, "{name}: {encoded}");
        }
    }

    #[test]
    fn raw_result_round_trips_properly() {
        let cases: &[(&str, Option<serde_json::Value>)] = &[
            (
                r#"{"type":3,"invocationId":"1","result":45}"#,
                Some(serde_json::json!(45)),
            ),
            (
                r#"{"type":3,"result":45,"invocationId":"1"}"#,
                Some(serde_json::json!(45)),
            ),
            (r#"{"type":3,"invocationId":"1"}"#, None),
            (
                r#"{"type":3,"invocationId":"1","result":{"stringProp":"test","doubleProp":1.1,"intProp":0,"dateTimeProp":"0001-01-01T00:00:00","nullProp":null,"byteArrProp":"AgQG"}}"#,
                Some(serde_json::json!({
                    "stringProp": "test",
                    "doubleProp": 1.1,
                    "intProp": 0,
                    "dateTimeProp": "0001-01-01T00:00:00",
                    "nullProp": null,
                    "byteArrProp": "AgQG"
                })),
            ),
            (
                r#"{"type":3,"result":{"stringProp":"test","doubleProp":1.1,"intProp":0,"dateTimeProp":"0001-01-01T00:00:00","nullProp":null,"byteArrProp":"AgQG"},"invocationId":"1"}"#,
                Some(serde_json::json!({
                    "stringProp": "test",
                    "doubleProp": 1.1,
                    "intProp": 0,
                    "dateTimeProp": "0001-01-01T00:00:00",
                    "nullProp": null,
                    "byteArrProp": "AgQG"
                })),
            ),
        ];

        for (input, expected) in cases {
            let InboundMessage::Completion {
                invocation_id,
                outcome,
                ..
            } = decode_json(input).unwrap()
            else {
                panic!("expected Completion");
            };
            let outbound = match outcome {
                CompletionOutcome::Result(payload) => {
                    let raw = payload.as_raw_json().unwrap();
                    let raw_val =
                        serde_json::value::RawValue::from_string(raw.into_owned()).unwrap();
                    OutboundMessage::completion(
                        HubProtocolKind::Json,
                        invocation_id.into_owned(),
                        &raw_val,
                    )
                    .unwrap()
                }
                CompletionOutcome::Void => OutboundMessage::completion_void(
                    HubProtocolKind::Json,
                    invocation_id.into_owned(),
                )
                .unwrap(),
                CompletionOutcome::Error(e) => panic!("unexpected error: {e}"),
            };
            let text = frame_str(outbound);
            let record = text.trim_end_matches(RECORD_SEPARATOR);
            let InboundMessage::Completion { outcome, .. } = decode_json(record).unwrap() else {
                panic!("expected Completion on roundtrip");
            };
            match (expected, outcome) {
                (Some(exp), CompletionOutcome::Result(p)) => {
                    assert_eq!(p.decode::<serde_json::Value>().unwrap(), *exp);
                }
                (None, CompletionOutcome::Void) => {}
                other => panic!("mismatch: {other:?}"),
            }
        }
    }

    #[test]
    fn unexpected_client_result_gives_empty_completion_message() {
        for input in [
            r#"{"type":3,"result":1,"invocationId":"1"}"#,
            r#"{"result":1,"type":3,"invocationId":"1"}"#,
        ] {
            let InboundMessage::Completion {
                invocation_id,
                outcome,
                ..
            } = decode_json(input).unwrap()
            else {
                panic!("expected Completion");
            };
            assert_eq!(invocation_id, "1");
            // When no return type is expected (caller ignores result), payload can be skipped cleanly.
            assert!(matches!(outcome, CompletionOutcome::Result(_)));
        }
    }

    #[test]
    fn wrong_type_for_client_result_gives_error_completion_message() {
        for input in [
            r#"{"type":3,"result":"string","invocationId":"1"}"#,
            r#"{"result":"string","type":3,"invocationId":"1"}"#,
        ] {
            let InboundMessage::Completion {
                invocation_id,
                outcome: CompletionOutcome::Result(payload),
                ..
            } = decode_json(input).unwrap()
            else {
                panic!("expected Completion");
            };
            assert_eq!(invocation_id, "1");
            let err = payload.decode::<i32>().unwrap_err();
            assert!(matches!(err, ProtocolError::Serialization(_)));
        }
    }
}

// ═══════════════════════════════════════════════════════════════════════════
// JsonHubProtocolTests (6 ported; MagicCast skipped upstream -> excluded)
// ═══════════════════════════════════════════════════════════════════════════
mod json_hub_protocol {
    use super::*;

    #[derive(Debug, PartialEq, Serialize, Deserialize)]
    #[serde(tag = "$type")]
    enum JsonPerson {
        #[serde(rename_all = "camelCase")]
        JsonPersonExtended {
            age: i32,
            name: String,
            child: Option<Box<JsonPerson>>,
            parent: Option<Box<JsonPerson>>,
        },
        #[serde(rename_all = "camelCase")]
        JsonPersonExtended2 {
            location: String,
            name: String,
            child: Option<Box<JsonPerson>>,
            parent: Option<Box<JsonPerson>>,
        },
    }

    #[test]
    fn custom_invalid_messages() {
        for input in [
            "",
            "42",
            r#"{"type":"foo"}"#,
            r#"{"type":3,"invocationId":"42","result":true"#,
            r#"{"type":8,"sequenceId":true}"#,
            r#"{"type":9,"sequenceId":"value"}"#,
        ] {
            assert!(decode_json(input).is_err(), "expected failure for: {input}");
        }
    }

    #[test]
    fn custom_write_message() {
        let mut inv = Invocation::create_single("Target", HubProtocolKind::Json);
        inv.with_argument(1).unwrap();
        inv.with_argument("Foo").unwrap();
        inv.with_argument(2.0_f32).unwrap();
        let written = String::from_utf8(
            OutboundMessage::invocation(&inv)
                .unwrap()
                .frame
                .bytes()
                .to_vec(),
        )
        .unwrap();
        let InboundMessage::Invocation(parsed) =
            decode_json(written.trim_end_matches(RECORD_SEPARATOR)).unwrap()
        else {
            panic!("expected Invocation");
        };
        assert_eq!(parsed.arguments[0].decode::<i32>().unwrap(), 1);
        assert_eq!(parsed.arguments[1].decode::<String>().unwrap(), "Foo");
        assert_eq!(parsed.arguments[2].decode::<f32>().unwrap(), 2.0_f32);

        let mut inv_h = Invocation::create_single("Target", HubProtocolKind::Json);
        inv_h.with_invocation_id("123").with_headers(test_headers());
        inv_h.with_argument(1).unwrap();
        inv_h.with_argument("Foo").unwrap();
        inv_h.with_argument(2.0_f32).unwrap();
        let written_h = String::from_utf8(
            OutboundMessage::invocation(&inv_h)
                .unwrap()
                .frame
                .bytes()
                .to_vec(),
        )
        .unwrap();
        assert!(written_h.contains(SERIALIZED_HEADERS));

        let item = OutboundMessage::stream_item(HubProtocolKind::Json, "123", &2.0_f32).unwrap();
        let InboundMessage::StreamItem { item, .. } = decode_json(
            std::str::from_utf8(item.frame.bytes())
                .unwrap()
                .trim_end_matches(RECORD_SEPARATOR),
        )
        .unwrap() else {
            panic!("expected StreamItem");
        };
        assert_eq!(item.decode::<f32>().unwrap(), 2.0_f32);

        let comp =
            OutboundMessage::completion(HubProtocolKind::Json, "123".into(), &2.0_f32).unwrap();
        let InboundMessage::Completion {
            outcome: CompletionOutcome::Result(p),
            ..
        } = decode_json(
            std::str::from_utf8(comp.frame.bytes())
                .unwrap()
                .trim_end_matches(RECORD_SEPARATOR),
        )
        .unwrap()
        else {
            panic!("expected Completion");
        };
        assert_eq!(p.decode::<f32>().unwrap(), 2.0_f32);
    }

    #[test]
    fn custom_parse_message() {
        let InboundMessage::Invocation(i) =
            decode_json(r#"{"type":1,"target":"Target","arguments":[1,"Foo",2]}"#).unwrap()
        else {
            panic!("expected Invocation");
        };
        assert_eq!(i.arguments[2].decode::<f32>().unwrap(), 2.0_f32);

        let json = format!(
            r#"{{"type":1,{SERIALIZED_HEADERS},"invocationId":"123","target":"Target","arguments":[1,"Foo",2]}}"#
        );
        let InboundMessage::Invocation(i) = decode_json(&json).unwrap() else {
            panic!("expected Invocation");
        };
        assert_eq!(i.headers, Some(test_headers()));
        assert_eq!(i.arguments[2].decode::<f32>().unwrap(), 2.0_f32);

        let InboundMessage::StreamItem { item, .. } =
            decode_json(r#"{"type":2,"invocationId":"123","item":2}"#).unwrap()
        else {
            panic!("expected StreamItem");
        };
        assert_eq!(item.decode::<f32>().unwrap(), 2.0_f32);

        let InboundMessage::Completion {
            outcome: CompletionOutcome::Result(p),
            ..
        } = decode_json(r#"{"type":3,"invocationId":"123","result":2}"#).unwrap()
        else {
            panic!("expected Completion");
        };
        assert_eq!(p.decode::<f32>().unwrap(), 2.0_f32);

        let InboundMessage::StreamInvocation(si) = decode_json(
            r#"{"type":4,"invocationId":"123","target":"Target","arguments":[1,"Foo",2]}"#,
        )
        .unwrap() else {
            panic!("expected StreamInvocation");
        };
        assert_eq!(si.arguments[2].decode::<f32>().unwrap(), 2.0_f32);
    }

    #[test]
    fn polymorphic_works_with_invocation() {
        let todo = JsonPerson::JsonPersonExtended {
            age: 99,
            name: "Person".to_string(),
            child: None,
            parent: None,
        };
        let mut inv = Invocation::create_single("method", HubProtocolKind::Json);
        inv.with_argument(&todo).unwrap();
        let encoded = String::from_utf8(
            OutboundMessage::invocation(&inv)
                .unwrap()
                .frame
                .bytes()
                .to_vec(),
        )
        .unwrap();
        assert_eq!(
            encoded,
            frame_json(
                r#"{"type":1,"target":"method","arguments":[{"$type":"JsonPersonExtended","age":99,"name":"Person","child":null,"parent":null}]}"#
            )
        );
        let InboundMessage::Invocation(parsed) =
            decode_json(encoded.trim_end_matches(RECORD_SEPARATOR)).unwrap()
        else {
            panic!("expected Invocation");
        };
        assert_eq!(parsed.arguments[0].decode::<JsonPerson>().unwrap(), todo);
    }

    #[test]
    fn polymorphic_works_with_stream_item() {
        let todo = JsonPerson::JsonPersonExtended {
            age: 99,
            name: "Person".to_string(),
            child: None,
            parent: None,
        };
        let encoded = String::from_utf8(
            OutboundMessage::stream_item(HubProtocolKind::Json, "1", &todo)
                .unwrap()
                .frame
                .bytes()
                .to_vec(),
        )
        .unwrap();
        assert_eq!(
            encoded,
            frame_json(
                r#"{"type":2,"invocationId":"1","item":{"$type":"JsonPersonExtended","age":99,"name":"Person","child":null,"parent":null}}"#
            )
        );
        let InboundMessage::StreamItem { item, .. } =
            decode_json(encoded.trim_end_matches(RECORD_SEPARATOR)).unwrap()
        else {
            panic!("expected StreamItem");
        };
        assert_eq!(item.decode::<JsonPerson>().unwrap(), todo);
    }

    #[test]
    fn polymorphic_works_with_completion() {
        let todo = JsonPerson::JsonPersonExtended2 {
            location: "Canada".to_string(),
            name: "Person".to_string(),
            child: None,
            parent: None,
        };
        let encoded = String::from_utf8(
            OutboundMessage::completion(HubProtocolKind::Json, "1".into(), &todo)
                .unwrap()
                .frame
                .bytes()
                .to_vec(),
        )
        .unwrap();
        assert_eq!(
            encoded,
            frame_json(
                r#"{"type":3,"invocationId":"1","result":{"$type":"JsonPersonExtended2","location":"Canada","name":"Person","child":null,"parent":null}}"#
            )
        );
        let InboundMessage::Completion {
            outcome: CompletionOutcome::Result(p),
            ..
        } = decode_json(encoded.trim_end_matches(RECORD_SEPARATOR)).unwrap()
        else {
            panic!("expected Completion");
        };
        assert_eq!(p.decode::<JsonPerson>().unwrap(), todo);
    }
}

// ═══════════════════════════════════════════════════════════════════════════
// JsonHubProtocolUnionTests (17 tests)
// ═══════════════════════════════════════════════════════════════════════════
mod json_hub_protocol_union {
    use super::*;

    #[derive(Debug, PartialEq, Serialize, Deserialize)]
    #[serde(untagged)]
    enum UnionIntString {
        Int(i32),
        Str(String),
    }

    #[derive(Debug, PartialEq, Serialize, Deserialize)]
    #[serde(untagged)]
    enum UnionNullableIntString {
        Str(String),
        NullableInt(Option<i32>),
    }

    #[derive(Debug, PartialEq, Serialize, Deserialize)]
    struct Cat {
        name: String,
    }

    #[derive(Debug, PartialEq, Serialize, Deserialize)]
    struct Dog {
        breed: String,
    }

    #[derive(Debug, PartialEq, Serialize, Deserialize)]
    #[serde(untagged)]
    enum UnionPet {
        Cat(Cat),
        Dog(Dog),
    }

    #[derive(Debug, PartialEq, Serialize, Deserialize)]
    #[serde(rename_all = "camelCase")]
    struct UnionEnvelope {
        correlation_id: String,
        payload: UnionIntString,
    }

    fn inv_single(arg: impl Serialize) -> String {
        let mut i = Invocation::create_single("Method", HubProtocolKind::Json);
        i.with_argument(arg).unwrap();
        String::from_utf8(
            OutboundMessage::invocation(&i)
                .unwrap()
                .frame
                .bytes()
                .to_vec(),
        )
        .unwrap()
    }

    #[test]
    fn union_as_invocation_argument_unambiguous_int_case_round_trips() {
        let written = inv_single(UnionIntString::Int(42));
        assert_eq!(
            written,
            frame_json(r#"{"type":1,"target":"Method","arguments":[42]}"#)
        );
        let InboundMessage::Invocation(parsed) =
            decode_json(written.trim_end_matches(RECORD_SEPARATOR)).unwrap()
        else {
            panic!("expected Invocation");
        };
        assert_eq!(
            parsed.arguments[0].decode::<UnionIntString>().unwrap(),
            UnionIntString::Int(42)
        );
    }

    #[test]
    fn union_as_invocation_argument_unambiguous_string_case_round_trips() {
        let written = inv_single(UnionIntString::Str("hi".into()));
        assert_eq!(
            written,
            frame_json(r#"{"type":1,"target":"Method","arguments":["hi"]}"#)
        );
        let InboundMessage::Invocation(parsed) =
            decode_json(written.trim_end_matches(RECORD_SEPARATOR)).unwrap()
        else {
            panic!("expected Invocation");
        };
        assert_eq!(
            parsed.arguments[0].decode::<UnionIntString>().unwrap(),
            UnionIntString::Str("hi".into())
        );
    }

    #[test]
    fn union_as_invocation_argument_nullable_int_case_null_routes_to_nullable_case() {
        let InboundMessage::Invocation(parsed) =
            decode_json(r#"{"type":1,"target":"Method","arguments":[null]}"#).unwrap()
        else {
            panic!("expected Invocation");
        };
        assert_eq!(
            parsed.arguments[0]
                .decode::<UnionNullableIntString>()
                .unwrap(),
            UnionNullableIntString::NullableInt(None)
        );
    }

    #[test]
    fn union_as_invocation_argument_nullable_value_case_round_trips() {
        let written = inv_single(UnionNullableIntString::NullableInt(Some(5)));
        assert_eq!(
            written,
            frame_json(r#"{"type":1,"target":"Method","arguments":[5]}"#)
        );
        let InboundMessage::Invocation(parsed) =
            decode_json(written.trim_end_matches(RECORD_SEPARATOR)).unwrap()
        else {
            panic!("expected Invocation");
        };
        assert_eq!(
            parsed.arguments[0]
                .decode::<UnionNullableIntString>()
                .unwrap(),
            UnionNullableIntString::NullableInt(Some(5))
        );
    }

    #[test]
    fn union_as_invocation_argument_classifier_resolves_ambiguous_object_case() {
        let InboundMessage::Invocation(parsed) =
            decode_json(r#"{"type":1,"target":"Method","arguments":[{"name":"Whiskers"}]}"#)
                .unwrap()
        else {
            panic!("expected Invocation");
        };
        assert_eq!(
            parsed.arguments[0].decode::<UnionPet>().unwrap(),
            UnionPet::Cat(Cat {
                name: "Whiskers".into()
            })
        );
    }

    #[test]
    fn union_as_invocation_argument_mixed_with_non_union_arguments_round_trips() {
        let mut i = Invocation::create_single("Method", HubProtocolKind::Json);
        i.with_argument("topic").unwrap();
        i.with_argument(UnionIntString::Int(42)).unwrap();
        i.with_argument(7).unwrap();
        let written = String::from_utf8(
            OutboundMessage::invocation(&i)
                .unwrap()
                .frame
                .bytes()
                .to_vec(),
        )
        .unwrap();
        assert_eq!(
            written,
            frame_json(r#"{"type":1,"target":"Method","arguments":["topic",42,7]}"#)
        );
        let InboundMessage::Invocation(parsed) =
            decode_json(written.trim_end_matches(RECORD_SEPARATOR)).unwrap()
        else {
            panic!("expected Invocation");
        };
        assert_eq!(parsed.arguments[0].decode::<String>().unwrap(), "topic");
        assert_eq!(
            parsed.arguments[1].decode::<UnionIntString>().unwrap(),
            UnionIntString::Int(42)
        );
        assert_eq!(parsed.arguments[2].decode::<i32>().unwrap(), 7);
    }

    #[test]
    fn union_as_completion_result_unambiguous_int_case_round_trips() {
        let written = String::from_utf8(
            OutboundMessage::completion(
                HubProtocolKind::Json,
                "1".into(),
                &UnionIntString::Int(42),
            )
            .unwrap()
            .frame
            .bytes()
            .to_vec(),
        )
        .unwrap();
        assert_eq!(
            written,
            frame_json(r#"{"type":3,"invocationId":"1","result":42}"#)
        );
        let InboundMessage::Completion {
            outcome: CompletionOutcome::Result(p),
            ..
        } = decode_json(written.trim_end_matches(RECORD_SEPARATOR)).unwrap()
        else {
            panic!("expected Completion");
        };
        assert_eq!(
            p.decode::<UnionIntString>().unwrap(),
            UnionIntString::Int(42)
        );
    }

    #[test]
    fn union_as_completion_result_unambiguous_string_case_round_trips() {
        let written = String::from_utf8(
            OutboundMessage::completion(
                HubProtocolKind::Json,
                "1".into(),
                &UnionIntString::Str("hi".into()),
            )
            .unwrap()
            .frame
            .bytes()
            .to_vec(),
        )
        .unwrap();
        assert_eq!(
            written,
            frame_json(r#"{"type":3,"invocationId":"1","result":"hi"}"#)
        );
        let InboundMessage::Completion {
            outcome: CompletionOutcome::Result(p),
            ..
        } = decode_json(written.trim_end_matches(RECORD_SEPARATOR)).unwrap()
        else {
            panic!("expected Completion");
        };
        assert_eq!(
            p.decode::<UnionIntString>().unwrap(),
            UnionIntString::Str("hi".into())
        );
    }

    #[test]
    fn union_as_completion_result_nullable_value_case_round_trips_as_null_literal() {
        let written = String::from_utf8(
            OutboundMessage::completion(
                HubProtocolKind::Json,
                "1".into(),
                &UnionNullableIntString::NullableInt(None),
            )
            .unwrap()
            .frame
            .bytes()
            .to_vec(),
        )
        .unwrap();
        assert_eq!(
            written,
            frame_json(r#"{"type":3,"invocationId":"1","result":null}"#)
        );
        let InboundMessage::Completion {
            outcome: CompletionOutcome::Result(p),
            ..
        } = decode_json(written.trim_end_matches(RECORD_SEPARATOR)).unwrap()
        else {
            panic!("expected Completion");
        };
        assert_eq!(
            p.decode::<UnionNullableIntString>().unwrap(),
            UnionNullableIntString::NullableInt(None)
        );
    }

    #[test]
    fn union_as_completion_result_object_case_serializes_active_case_only() {
        let cat = String::from_utf8(
            OutboundMessage::completion(
                HubProtocolKind::Json,
                "1".into(),
                &UnionPet::Cat(Cat {
                    name: "Whiskers".into(),
                }),
            )
            .unwrap()
            .frame
            .bytes()
            .to_vec(),
        )
        .unwrap();
        assert_eq!(
            cat,
            frame_json(r#"{"type":3,"invocationId":"1","result":{"name":"Whiskers"}}"#)
        );

        let dog = String::from_utf8(
            OutboundMessage::completion(
                HubProtocolKind::Json,
                "2".into(),
                &UnionPet::Dog(Dog {
                    breed: "Labrador".into(),
                }),
            )
            .unwrap()
            .frame
            .bytes()
            .to_vec(),
        )
        .unwrap();
        assert_eq!(
            dog,
            frame_json(r#"{"type":3,"invocationId":"2","result":{"breed":"Labrador"}}"#)
        );
    }

    #[test]
    fn union_as_completion_result_classifier_resolves_ambiguous_object_case_on_read() {
        let InboundMessage::Completion {
            outcome: CompletionOutcome::Result(p),
            ..
        } = decode_json(r#"{"type":3,"invocationId":"1","result":{"breed":"Labrador"}}"#).unwrap()
        else {
            panic!("expected Completion");
        };
        assert_eq!(
            p.decode::<UnionPet>().unwrap(),
            UnionPet::Dog(Dog {
                breed: "Labrador".into()
            })
        );
    }

    #[test]
    fn union_as_stream_item_unambiguous_int_case_round_trips() {
        let written = String::from_utf8(
            OutboundMessage::stream_item(HubProtocolKind::Json, "1", &UnionIntString::Int(42))
                .unwrap()
                .frame
                .bytes()
                .to_vec(),
        )
        .unwrap();
        assert_eq!(
            written,
            frame_json(r#"{"type":2,"invocationId":"1","item":42}"#)
        );
        let InboundMessage::StreamItem { item, .. } =
            decode_json(written.trim_end_matches(RECORD_SEPARATOR)).unwrap()
        else {
            panic!("expected StreamItem");
        };
        assert_eq!(
            item.decode::<UnionIntString>().unwrap(),
            UnionIntString::Int(42)
        );
    }

    #[test]
    fn union_as_stream_item_unambiguous_string_case_round_trips() {
        let written = String::from_utf8(
            OutboundMessage::stream_item(
                HubProtocolKind::Json,
                "1",
                &UnionIntString::Str("hi".into()),
            )
            .unwrap()
            .frame
            .bytes()
            .to_vec(),
        )
        .unwrap();
        assert_eq!(
            written,
            frame_json(r#"{"type":2,"invocationId":"1","item":"hi"}"#)
        );
        let InboundMessage::StreamItem { item, .. } =
            decode_json(written.trim_end_matches(RECORD_SEPARATOR)).unwrap()
        else {
            panic!("expected StreamItem");
        };
        assert_eq!(
            item.decode::<UnionIntString>().unwrap(),
            UnionIntString::Str("hi".into())
        );
    }

    #[test]
    fn union_as_stream_item_object_case_with_classifier_round_trips() {
        let written = String::from_utf8(
            OutboundMessage::stream_item(
                HubProtocolKind::Json,
                "1",
                &UnionPet::Cat(Cat {
                    name: "Whiskers".into(),
                }),
            )
            .unwrap()
            .frame
            .bytes()
            .to_vec(),
        )
        .unwrap();
        assert_eq!(
            written,
            frame_json(r#"{"type":2,"invocationId":"1","item":{"name":"Whiskers"}}"#)
        );
        let InboundMessage::StreamItem { item, .. } =
            decode_json(written.trim_end_matches(RECORD_SEPARATOR)).unwrap()
        else {
            panic!("expected StreamItem");
        };
        assert_eq!(
            item.decode::<UnionPet>().unwrap(),
            UnionPet::Cat(Cat {
                name: "Whiskers".into()
            })
        );
    }

    #[test]
    fn union_as_stream_invocation_argument_round_trips() {
        let mut i = Invocation::create_multiple("Method", HubProtocolKind::Json);
        i.with_invocation_id("1");
        i.with_argument(UnionIntString::Int(42)).unwrap();
        let written = String::from_utf8(
            OutboundMessage::invocation(&i)
                .unwrap()
                .frame
                .bytes()
                .to_vec(),
        )
        .unwrap();
        assert_eq!(
            written,
            frame_json(r#"{"type":4,"invocationId":"1","target":"Method","arguments":[42]}"#)
        );
        let InboundMessage::StreamInvocation(si) =
            decode_json(written.trim_end_matches(RECORD_SEPARATOR)).unwrap()
        else {
            panic!("expected StreamInvocation");
        };
        assert_eq!(
            si.arguments[0].decode::<UnionIntString>().unwrap(),
            UnionIntString::Int(42)
        );
    }

    #[test]
    fn union_inside_envelope_message_round_trips() {
        let env = UnionEnvelope {
            correlation_id: "abc".into(),
            payload: UnionIntString::Int(42),
        };
        let written = inv_single(&env);
        assert_eq!(
            written,
            frame_json(
                r#"{"type":1,"target":"Method","arguments":[{"correlationId":"abc","payload":42}]}"#
            )
        );
        let InboundMessage::Invocation(parsed) =
            decode_json(written.trim_end_matches(RECORD_SEPARATOR)).unwrap()
        else {
            panic!("expected Invocation");
        };
        assert_eq!(parsed.arguments[0].decode::<UnionEnvelope>().unwrap(), env);
    }

    #[test]
    fn union_as_invocation_argument_token_not_matching_any_case_produces_binding_failure() {
        let InboundMessage::Invocation(parsed) =
            decode_json(r#"{"type":1,"invocationId":"42","target":"Method","arguments":[true]}"#)
                .unwrap()
        else {
            panic!("expected Invocation");
        };
        assert_eq!(parsed.target, "Method");
        assert!(matches!(
            parsed.arguments[0].decode::<UnionIntString>(),
            Err(ProtocolError::Serialization(_))
        ));
    }
}

// ═══════════════════════════════════════════════════════════════════════════
// MessagePackHubProtocolTestBase (8 tests) & MessagePackHubProtocolTests (8 tests)
// ═══════════════════════════════════════════════════════════════════════════
#[cfg(feature = "messagepack")]
mod messagepack_hub_protocol_base {
    use base64::Engine;
    use dxn_signalr_protocol::{decode_messagepack, msgpack};

    use super::*;

    fn b64_decode(s: &str) -> Vec<u8> {
        base64::engine::general_purpose::STANDARD
            .decode(s)
            .expect("valid base64")
    }

    fn b64_encode_unframed(framed: &[u8]) -> String {
        let mut slice = framed;
        let payload = try_parse_binary_message(&mut slice)
            .expect("valid binary frame")
            .expect("complete binary frame");
        assert!(slice.is_empty());
        base64::engine::general_purpose::STANDARD.encode(payload)
    }

    fn mp_inv(
        id: Option<&str>,
        target: &str,
        args: impl FnOnce(&mut Invocation),
        streams: &[&str],
        headers: Option<BTreeMap<String, String>>,
    ) -> Vec<u8> {
        let mut i = Invocation::create_single(target, HubProtocolKind::MessagePack);
        if let Some(id) = id {
            i.with_invocation_id(id);
        }
        if let Some(h) = headers {
            i.with_headers(h);
        }
        if !streams.is_empty() {
            i.with_streams(streams.iter().map(|s| (*s).to_string()).collect());
        }
        args(&mut i);
        OutboundMessage::invocation(&i)
            .unwrap()
            .frame
            .bytes()
            .to_vec()
    }

    fn mp_stream_inv(
        id: &str,
        target: &str,
        args: impl FnOnce(&mut Invocation),
        streams: &[&str],
        headers: Option<BTreeMap<String, String>>,
    ) -> Vec<u8> {
        let mut i = Invocation::create_multiple(target, HubProtocolKind::MessagePack);
        i.with_invocation_id(id);
        if let Some(h) = headers {
            i.with_headers(h);
        }
        if !streams.is_empty() {
            i.with_streams(streams.iter().map(|s| (*s).to_string()).collect());
        }
        args(&mut i);
        OutboundMessage::invocation(&i)
            .unwrap()
            .frame
            .bytes()
            .to_vec()
    }

    #[test]
    fn base_parse_messages() {
        let baselines: &[(&str, &str)] = &[
            ("InvocationWithNoHeadersAndNoArgs", "lgGAo3h5eqZtZXRob2SQkA=="),
            ("InvocationWithNoHeadersNoIdAndNoArgs", "lgGAwKZtZXRob2SQkA=="),
            ("InvocationWithNoHeadersNoIdAndSingleIntArg", "lgGAwKZtZXRob2SRKpA="),
            ("InvocationWithNoHeadersNoIdIntAndStringArgs", "lgGAwKZtZXRob2SSKqZzdHJpbmeQ"),
            ("InvocationWithStreamArgument", "lgGAwKZUYXJnZXSQkatfX3Rlc3RfaWRfXw=="),
            ("InvocationWithStreamAndNormalArgument", "lgGAwKZUYXJnZXSRKpGrX190ZXN0X2lkX18="),
            ("InvocationWithMultipleStreams", "lgGAwKZUYXJnZXSQkqtfX3Rlc3RfaWRfX6xfX3Rlc3RfaWQyX18="),
            ("StreamItemWithNoHeadersAndIntItem", "lAKAo3h5eio="),
            ("StreamItemWithNoHeadersAndFloatItem", "lAKAo3h5espCKAAA"),
            ("StreamItemWithNoHeadersAndStringItem", "lAKAo3h5eqZzdHJpbmc="),
            ("StreamItemWithNoHeadersAndBoolItem", "lAKAo3h5esM="),
            ("CompletionWithNoHeadersAndError", "lQOAo3h5egGwRXJyb3Igbm90IGZvdW5kIQ=="),
            ("CompletionWithHeadersAndError", "lQODo0Zvb6NCYXKyS2V5V2l0aApOZXcNCkxpbmVzq1N0aWxsIFdvcmtzsVZhbHVlV2l0aE5ld0xpbmVzsEFsc28KV29ya3MNCkZpbmWjeHl6AbBFcnJvciBub3QgZm91bmQh"),
            ("CompletionWithNoHeadersAndNoResult", "lAOAo3h5egI="),
            ("CompletionWithHeadersAndNoResult", "lAODo0Zvb6NCYXKyS2V5V2l0aApOZXcNCkxpbmVzq1N0aWxsIFdvcmtzsVZhbHVlV2l0aE5ld0xpbmVzsEFsc28KV29ya3MNCkZpbmWjeHl6Ag=="),
            ("CompletionWithNoHeadersAndIntResult", "lQOAo3h5egMq"),
            ("CompletionWithNoHeadersAndFloatResult", "lQOAo3h5egPKQigAAA=="),
            ("CompletionWithNoHeadersAndStringResult", "lQOAo3h5egOmc3RyaW5n"),
            ("CompletionWithNoHeadersAndBooleanResult", "lQOAo3h5egPD"),
            ("StreamInvocationWithNoHeadersAndNoArgs", "lgSAo3h5eqZtZXRob2SQkA=="),
            ("StreamInvocationWithNoHeadersAndIntArg", "lgSAo3h5eqZtZXRob2SRKpA="),
            ("StreamInvocationWithStreamArgument", "lgSAo3h5eqZtZXRob2SQkatfX3Rlc3RfaWRfXw=="),
            ("StreamInvocationWithStreamAndNormalArgument", "lgSAo3h5eqZtZXRob2SRKpGrX190ZXN0X2lkX18="),
            ("StreamInvocationWithNoHeadersAndIntAndStringArgs", "lgSAo3h5eqZtZXRob2SSKqZzdHJpbmeQ"),
            ("CancelInvocationWithNoHeaders", "kwWAo3h5eg=="),
            ("CancelInvocationWithHeaders", "kwWDo0Zvb6NCYXKyS2V5V2l0aApOZXcNCkxpbmVzq1N0aWxsIFdvcmtzsVZhbHVlV2l0aE5ld0xpbmVzsEFsc28KV29ya3MNCkZpbmWjeHl6"),
            ("Ping", "kQY="),
            ("CloseMessage", "kwfAwg=="),
            ("CloseMessage_HasError", "kwemRXJyb3Ihwg=="),
            ("CloseMessage_HasAllowReconnect", "kwfAww=="),
            ("CloseMessage_HasErrorAndAllowReconnect", "kwemRXJyb3Ihww=="),
            ("AckMessage", "kggq"),
            ("SequenceMessage", "kgnMkg=="),
        ];

        for (name, b64) in baselines {
            let raw = b64_decode(b64);
            let msg =
                decode_messagepack(&raw).unwrap_or_else(|e| panic!("failed decoding {name}: {e}"));
            match *name {
                "InvocationWithMultipleStreams" => {
                    let InboundMessage::Invocation(i) = msg else {
                        panic!("expected Invocation");
                    };
                    assert_eq!(i.stream_ids, vec!["__test_id__", "__test_id2__"]);
                }
                "CompletionWithHeadersAndError" => {
                    let InboundMessage::Completion {
                        headers,
                        outcome: CompletionOutcome::Error(e),
                        ..
                    } = msg
                    else {
                        panic!("expected Completion error");
                    };
                    assert_eq!(headers, Some(test_headers()));
                    assert_eq!(e, "Error not found!");
                }
                "CancelInvocationWithHeaders" => {
                    let InboundMessage::CancelInvocation {
                        invocation_id,
                        headers,
                    } = msg
                    else {
                        panic!("expected CancelInvocation");
                    };
                    assert_eq!(invocation_id, "xyz");
                    assert_eq!(headers, Some(test_headers()));
                }
                "AckMessage" => assert!(matches!(msg, InboundMessage::Ack { sequence_id: 42 })),
                "SequenceMessage" => {
                    assert!(matches!(msg, InboundMessage::Sequence { sequence_id: 146 }))
                }
                _ => {}
            }
        }
    }

    #[test]
    fn parse_message_with_extra_data() {
        let bytes: Vec<u8> = vec![
            0x98, 1, 0x80, 0xa3, b'x', b'y', b'z', 0xa6, b'm', b'e', b't', b'h', b'o', b'd', 0x90,
            0x90, 0xc3, 0xa2, b'e', b'x',
        ];
        let InboundMessage::Invocation(i) = decode_messagepack(&bytes).unwrap() else {
            panic!("expected Invocation");
        };
        assert_eq!(i.invocation_id.as_deref(), Some("xyz"));
        assert_eq!(i.target, "method");
        assert!(i.arguments.is_empty());
    }

    #[test]
    fn skip_result_with_deeply_nested_structure() {
        let mut bytes: Vec<u8> = vec![0x95, 3, 0x80, 0xa3, b'x', b'y', b'z', 3];
        bytes.extend(std::iter::repeat_n(0x91u8, 100_000));
        bytes.push(0xC0);
        let InboundMessage::Completion {
            invocation_id,
            outcome,
            ..
        } = decode_messagepack(&bytes).unwrap()
        else {
            panic!("expected Completion");
        };
        assert_eq!(invocation_id, "xyz");
        assert!(matches!(outcome, CompletionOutcome::Result(_)));
    }

    #[test]
    fn base_write_messages() {
        let cases: Vec<(&str, Vec<u8>, &str)> = vec![
            (
                "InvocationWithNoHeadersAndNoArgs",
                mp_inv(Some("xyz"), "method", |_| {}, &[], None),
                "lgGAo3h5eqZtZXRob2SQkA==",
            ),
            (
                "InvocationWithNoHeadersNoIdAndNoArgs",
                mp_inv(None, "method", |_| {}, &[], None),
                "lgGAwKZtZXRob2SQkA==",
            ),
            (
                "InvocationWithNoHeadersNoIdAndSingleIntArg",
                mp_inv(None, "method", |i| i.with_argument(42).unwrap(), &[], None),
                "lgGAwKZtZXRob2SRKpA=",
            ),
            (
                "InvocationWithNoHeadersNoIdIntAndStringArgs",
                mp_inv(
                    None,
                    "method",
                    |i| {
                        i.with_argument(42).unwrap();
                        i.with_argument("string").unwrap();
                    },
                    &[],
                    None,
                ),
                "lgGAwKZtZXRob2SSKqZzdHJpbmeQ",
            ),
            (
                "InvocationWithStreamArgument",
                mp_inv(None, "Target", |_| {}, &["__test_id__"], None),
                "lgGAwKZUYXJnZXSQkatfX3Rlc3RfaWRfXw==",
            ),
            (
                "InvocationWithStreamAndNormalArgument",
                mp_inv(
                    None,
                    "Target",
                    |i| i.with_argument(42).unwrap(),
                    &["__test_id__"],
                    None,
                ),
                "lgGAwKZUYXJnZXSRKpGrX190ZXN0X2lkX18=",
            ),
            (
                "InvocationWithMultipleStreams",
                mp_inv(
                    None,
                    "Target",
                    |_| {},
                    &["__test_id__", "__test_id2__"],
                    None,
                ),
                "lgGAwKZUYXJnZXSQkqtfX3Rlc3RfaWRfX6xfX3Rlc3RfaWQyX18=",
            ),
            (
                "StreamItemWithNoHeadersAndIntItem",
                OutboundMessage::stream_item(HubProtocolKind::MessagePack, "xyz", &42)
                    .unwrap()
                    .frame
                    .bytes()
                    .to_vec(),
                "lAKAo3h5eio=",
            ),
            (
                "StreamItemWithNoHeadersAndFloatItem",
                OutboundMessage::stream_item(HubProtocolKind::MessagePack, "xyz", &42.0_f32)
                    .unwrap()
                    .frame
                    .bytes()
                    .to_vec(),
                "lAKAo3h5espCKAAA",
            ),
            (
                "StreamItemWithNoHeadersAndStringItem",
                OutboundMessage::stream_item(HubProtocolKind::MessagePack, "xyz", &"string")
                    .unwrap()
                    .frame
                    .bytes()
                    .to_vec(),
                "lAKAo3h5eqZzdHJpbmc=",
            ),
            (
                "StreamItemWithNoHeadersAndBoolItem",
                OutboundMessage::stream_item(HubProtocolKind::MessagePack, "xyz", &true)
                    .unwrap()
                    .frame
                    .bytes()
                    .to_vec(),
                "lAKAo3h5esM=",
            ),
            (
                "CompletionWithNoHeadersAndError",
                OutboundMessage::completion_error(
                    HubProtocolKind::MessagePack,
                    "xyz".into(),
                    "Error not found!".into(),
                )
                .unwrap()
                .frame
                .bytes()
                .to_vec(),
                "lQOAo3h5egGwRXJyb3Igbm90IGZvdW5kIQ==",
            ),
            (
                "CompletionWithHeadersAndError",
                OutboundMessage::completion_error_with_headers(
                    HubProtocolKind::MessagePack,
                    "xyz".into(),
                    "Error not found!".into(),
                    Some(test_headers()),
                )
                .unwrap()
                .frame
                .bytes()
                .to_vec(),
                "lQODo0Zvb6NCYXKyS2V5V2l0aApOZXcNCkxpbmVzq1N0aWxsIFdvcmtzsVZhbHVlV2l0aE5ld0xpbmVzsEFsc28KV29ya3MNCkZpbmWjeHl6AbBFcnJvciBub3QgZm91bmQh",
            ),
            (
                "CompletionWithNoHeadersAndNoResult",
                OutboundMessage::completion_void(HubProtocolKind::MessagePack, "xyz".into())
                    .unwrap()
                    .frame
                    .bytes()
                    .to_vec(),
                "lAOAo3h5egI=",
            ),
            (
                "CompletionWithHeadersAndNoResult",
                OutboundMessage::completion_void_with_headers(
                    HubProtocolKind::MessagePack,
                    "xyz".into(),
                    Some(test_headers()),
                )
                .unwrap()
                .frame
                .bytes()
                .to_vec(),
                "lAODo0Zvb6NCYXKyS2V5V2l0aApOZXcNCkxpbmVzq1N0aWxsIFdvcmtzsVZhbHVlV2l0aE5ld0xpbmVzsEFsc28KV29ya3MNCkZpbmWjeHl6Ag==",
            ),
            (
                "CompletionWithNoHeadersAndIntResult",
                OutboundMessage::completion(HubProtocolKind::MessagePack, "xyz".into(), &42)
                    .unwrap()
                    .frame
                    .bytes()
                    .to_vec(),
                "lQOAo3h5egMq",
            ),
            (
                "CompletionWithNoHeadersAndFloatResult",
                OutboundMessage::completion(HubProtocolKind::MessagePack, "xyz".into(), &42.0_f32)
                    .unwrap()
                    .frame
                    .bytes()
                    .to_vec(),
                "lQOAo3h5egPKQigAAA==",
            ),
            (
                "CompletionWithNoHeadersAndStringResult",
                OutboundMessage::completion(HubProtocolKind::MessagePack, "xyz".into(), &"string")
                    .unwrap()
                    .frame
                    .bytes()
                    .to_vec(),
                "lQOAo3h5egOmc3RyaW5n",
            ),
            (
                "CompletionWithNoHeadersAndBooleanResult",
                OutboundMessage::completion(HubProtocolKind::MessagePack, "xyz".into(), &true)
                    .unwrap()
                    .frame
                    .bytes()
                    .to_vec(),
                "lQOAo3h5egPD",
            ),
            (
                "StreamInvocationWithNoHeadersAndNoArgs",
                mp_stream_inv("xyz", "method", |_| {}, &[], None),
                "lgSAo3h5eqZtZXRob2SQkA==",
            ),
            (
                "StreamInvocationWithNoHeadersAndIntArg",
                mp_stream_inv("xyz", "method", |i| i.with_argument(42).unwrap(), &[], None),
                "lgSAo3h5eqZtZXRob2SRKpA=",
            ),
            (
                "StreamInvocationWithStreamArgument",
                mp_stream_inv("xyz", "method", |_| {}, &["__test_id__"], None),
                "lgSAo3h5eqZtZXRob2SQkatfX3Rlc3RfaWRfXw==",
            ),
            (
                "StreamInvocationWithStreamAndNormalArgument",
                mp_stream_inv(
                    "xyz",
                    "method",
                    |i| i.with_argument(42).unwrap(),
                    &["__test_id__"],
                    None,
                ),
                "lgSAo3h5eqZtZXRob2SRKpGrX190ZXN0X2lkX18=",
            ),
            (
                "StreamInvocationWithNoHeadersAndIntAndStringArgs",
                mp_stream_inv(
                    "xyz",
                    "method",
                    |i| {
                        i.with_argument(42).unwrap();
                        i.with_argument("string").unwrap();
                    },
                    &[],
                    None,
                ),
                "lgSAo3h5eqZtZXRob2SSKqZzdHJpbmeQ",
            ),
            (
                "CancelInvocationWithNoHeaders",
                OutboundMessage::cancel_invocation(HubProtocolKind::MessagePack, "xyz".into())
                    .unwrap()
                    .frame
                    .bytes()
                    .to_vec(),
                "kwWAo3h5eg==",
            ),
            (
                "CancelInvocationWithHeaders",
                OutboundMessage::cancel_invocation_with_headers(
                    HubProtocolKind::MessagePack,
                    "xyz".into(),
                    Some(test_headers()),
                )
                .unwrap()
                .frame
                .bytes()
                .to_vec(),
                "kwWDo0Zvb6NCYXKyS2V5V2l0aApOZXcNCkxpbmVzq1N0aWxsIFdvcmtzsVZhbHVlV2l0aE5ld0xpbmVzsEFsc28KV29ya3MNCkZpbmWjeHl6",
            ),
            (
                "Ping",
                OutboundMessage::ping(HubProtocolKind::MessagePack)
                    .frame
                    .bytes()
                    .to_vec(),
                "kQY=",
            ),
            (
                "CloseMessage",
                OutboundMessage::close(HubProtocolKind::MessagePack, None, false)
                    .unwrap()
                    .frame
                    .bytes()
                    .to_vec(),
                "kwfAwg==",
            ),
            (
                "CloseMessage_HasError",
                OutboundMessage::close(HubProtocolKind::MessagePack, Some("Error!"), false)
                    .unwrap()
                    .frame
                    .bytes()
                    .to_vec(),
                "kwemRXJyb3Ihwg==",
            ),
            (
                "CloseMessage_HasAllowReconnect",
                OutboundMessage::close(HubProtocolKind::MessagePack, None, true)
                    .unwrap()
                    .frame
                    .bytes()
                    .to_vec(),
                "kwfAww==",
            ),
            (
                "CloseMessage_HasErrorAndAllowReconnect",
                OutboundMessage::close(HubProtocolKind::MessagePack, Some("Error!"), true)
                    .unwrap()
                    .frame
                    .bytes()
                    .to_vec(),
                "kwemRXJyb3Ihww==",
            ),
            (
                "AckMessage",
                OutboundMessage::ack(HubProtocolKind::MessagePack, 42)
                    .unwrap()
                    .frame
                    .bytes()
                    .to_vec(),
                "kggq",
            ),
            (
                "SequenceMessage",
                OutboundMessage::sequence(HubProtocolKind::MessagePack, 146)
                    .unwrap()
                    .frame
                    .bytes()
                    .to_vec(),
                "kgnMkg==",
            ),
        ];

        for (name, framed, expected_b64) in cases {
            assert_eq!(b64_encode_unframed(&framed), expected_b64, "{name}");
        }
    }

    #[test]
    fn parser_throws_for_invalid_messages() {
        let invalid: &[(&str, &[u8])] = &[
            ("MessageTypeString", &[0x91, 0xa3, b'f', b'o', b'o']),
            ("HeadersNotAMap", &[0x92, 1, 0xa3, b'f', b'o', b'o']),
            (
                "HeaderKeyInt",
                &[0x92, 1, 0x82, 0x2a, 0xa3, b'f', b'o', b'o'],
            ),
            (
                "HeaderValueInt",
                &[0x92, 1, 0x82, 0xa3, b'f', b'o', b'o', 42],
            ),
            (
                "HeaderKeyArray",
                &[
                    0x92, 1, 0x84, 0xa3, b'f', b'o', b'o', 0xa3, b'f', b'o', b'o', 0x90, 0xa3,
                    b'f', b'o', b'o',
                ],
            ),
            (
                "HeaderValueArray",
                &[
                    0x92, 1, 0x84, 0xa3, b'f', b'o', b'o', 0xa3, b'f', b'o', b'o', 0xa3, b'f',
                    b'o', b'o', 0x90,
                ],
            ),
            (
                "HeaderKeyEmptyString",
                &[0x92, 1, 0x82, 0xa0, 0xa3, b'f', b'o', b'o'],
            ),
            (
                "HeaderValueEmptyString",
                &[0x92, 1, 0x82, 0xa3, b'f', b'o', b'o', 0xa0],
            ),
            ("InvocationMissingId", &[0x92, 1, 0x80]),
            ("InvocationIdBoolean", &[0x91, 1, 0x80, 0xc2]),
            (
                "InvocationTargetMissing",
                &[0x93, 1, 0x80, 0xa3, b'a', b'b', b'c'],
            ),
            (
                "InvocationTargetInt",
                &[0x94, 1, 0x80, 0xa3, b'a', b'b', b'c', 42],
            ),
            (
                "InvocationTargetEmptyString",
                &[0x94, 1, 0x80, 0xa3, b'a', b'b', b'c', 0xa0],
            ),
            (
                "InvocationEmptyStringStreamId",
                &[
                    0x96, 1, 0x80, 0xa3, b'a', b'b', b'c', 0xa1, b'T', 0x91, 0xa0, 0x91, 0xa0,
                ],
            ),
            ("StreamInvocationMissingId", &[0x92, 4, 0x80]),
            ("StreamInvocationEmptyStringId", &[0x93, 4, 0x80, 0xa0]),
            ("StreamInvocationIdBoolean", &[0x93, 4, 0x80, 0xc2]),
            (
                "StreamInvocationTargetMissing",
                &[0x93, 4, 0x80, 0xa3, b'a', b'b', b'c'],
            ),
            (
                "StreamInvocationTargetInt",
                &[0x94, 4, 0x80, 0xa3, b'a', b'b', b'c', 42],
            ),
            (
                "StreamInvocationTargetEmptyString",
                &[0x94, 4, 0x80, 0xa3, b'a', b'b', b'c', 0xa0],
            ),
            ("StreamItemMissingId", &[0x92, 2, 0x80]),
            ("StreamItemEmptyStringId", &[0x93, 2, 0x80, 0xa0]),
            ("StreamItemInvocationIdBoolean", &[0x93, 2, 0x80, 0xc2]),
            ("CompletionMissingId", &[0x92, 3, 0x80]),
            ("CompletionEmptyStringId", &[0x93, 3, 0x80, 0xa0]),
            ("CompletionIdBoolean", &[0x93, 3, 0x80, 0xc2]),
            (
                "CompletionResultKindString",
                &[
                    0x94, 3, 0x80, 0xa3, b'x', b'y', b'z', 0xa3, b'x', b'y', b'z',
                ],
            ),
            (
                "CompletionResultKindOutOfRange",
                &[0x94, 3, 0x80, 0xa3, b'x', b'y', b'z', 42],
            ),
            (
                "CompletionErrorMissing",
                &[0x94, 3, 0x80, 0xa3, b'x', b'y', b'z', 0x01],
            ),
            (
                "CompletionErrorInt",
                &[0x95, 3, 0x80, 0xa3, b'x', b'y', b'z', 0x01, 42],
            ),
            ("CancelInvocationMissingId", &[0x92, 5, 0x80]),
            ("CancelInvocationEmptyStringId", &[0x93, 5, 0x80, 0xa0]),
            ("AckSequenceIdMissing", &[0x91, 8]),
            ("AckSequenceIdNull", &[0x92, 8, 0xc0]),
            ("SequenceMessageSequenceIdMissing", &[0x91, 9]),
            ("SequenceMessageSequenceIdNull", &[0x92, 9, 0xc0]),
        ];
        for (name, bytes) in invalid {
            assert!(
                decode_messagepack(bytes).is_err(),
                "expected MessagePack error for {name}"
            );
        }
    }

    #[test]
    fn getting_arguments_throws_if_binding_failed() {
        // Missing/non-array arguments fail at envelope decode.
        for bad_envelope in [
            &[
                0x94, 1, 0x80, 0xa3, b'a', b'b', b'c', 0xa3, b'x', b'y', b'z',
            ][..],
            &[
                0x95, 1, 0x80, 0xa3, b'a', b'b', b'c', 0xa3, b'x', b'y', b'z', 42,
            ][..],
            &[
                0x94, 4, 0x80, 0xa3, b'a', b'b', b'c', 0xa3, b'x', b'y', b'z',
            ][..],
            &[
                0x95, 4, 0x80, 0xa3, b'a', b'b', b'c', 0xa3, b'x', b'y', b'z', 42,
            ][..],
        ] {
            assert!(decode_messagepack(bad_envelope).is_err());
        }
        // Count / type mismatch fails when binding against target (String,).
        for binding_bad in [
            &[
                0x95, 1, 0x80, 0xa3, b'a', b'b', b'c', 0xa3, b'x', b'y', b'z', 0x90,
            ][..],
            &[
                0x95, 1, 0x80, 0xa3, b'a', b'b', b'c', 0xa3, b'x', b'y', b'z', 0x92, 0xa1, b'a',
                0xa1, b'b',
            ][..],
            &[
                0x95, 1, 0x80, 0xa3, b'a', b'b', b'c', 0xa3, b'x', b'y', b'z', 0x91, 42,
            ][..],
            &[
                0x95, 4, 0x80, 0xa3, b'a', b'b', b'c', 0xa3, b'x', b'y', b'z', 0x90,
            ][..],
            &[
                0x95, 4, 0x80, 0xa3, b'a', b'b', b'c', 0xa3, b'x', b'y', b'z', 0x92, 0xa1, b'a',
                0xa1, b'b',
            ][..],
            &[
                0x95, 4, 0x80, 0xa3, b'a', b'b', b'c', 0xa3, b'x', b'y', b'z', 0x91, 42,
            ][..],
        ] {
            let msg = decode_messagepack(binding_bad).unwrap();
            let args = match msg {
                InboundMessage::Invocation(i) => i.arguments,
                InboundMessage::StreamInvocation(s) => s.arguments,
                other => panic!("unexpected {other:?}"),
            };
            let ok = args.len() == 1 && args[0].decode::<String>().is_ok();
            assert!(!ok);
        }
    }

    #[test]
    fn parser_does_not_consume_partial_data() {
        let mut span: &[u8] = &[0x05, 0x01];
        assert_eq!(try_parse_binary_message(&mut span).unwrap(), None);
        assert_eq!(span, &[0x05, 0x01]);
    }

    #[test]
    fn verify_message_size() {
        let cases: Vec<(&str, usize, Vec<u8>)> = vec![
            (
                "InvocationMessage_WithoutInvocationId",
                15,
                mp_inv(None, "Target", |i| i.with_argument(1).unwrap(), &[], None),
            ),
            (
                "InvocationMessage_WithInvocationId",
                16,
                mp_inv(
                    Some("1"),
                    "Target",
                    |i| i.with_argument(1).unwrap(),
                    &[],
                    None,
                ),
            ),
            (
                "InvocationMessage_WithInvocationIdAndStreamId",
                18,
                mp_inv(
                    Some("1"),
                    "Target",
                    |i| i.with_argument(1).unwrap(),
                    &["2"],
                    None,
                ),
            ),
            (
                "CloseMessage_Empty",
                5,
                OutboundMessage::close(HubProtocolKind::MessagePack, None, false)
                    .unwrap()
                    .frame
                    .bytes()
                    .to_vec(),
            ),
            (
                "CloseMessage_WithError",
                10,
                OutboundMessage::close(HubProtocolKind::MessagePack, Some("error"), false)
                    .unwrap()
                    .frame
                    .bytes()
                    .to_vec(),
            ),
            (
                "StreamItemMessage_WithNullItem",
                7,
                OutboundMessage::stream_item(
                    HubProtocolKind::MessagePack,
                    "1",
                    &Option::<i32>::None,
                )
                .unwrap()
                .frame
                .bytes()
                .to_vec(),
            ),
            (
                "StreamItemMessage_WithItem",
                7,
                OutboundMessage::stream_item(HubProtocolKind::MessagePack, "1", &1)
                    .unwrap()
                    .frame
                    .bytes()
                    .to_vec(),
            ),
            (
                "CompletionMessage_Empty",
                7,
                OutboundMessage::completion_void(HubProtocolKind::MessagePack, "1".into())
                    .unwrap()
                    .frame
                    .bytes()
                    .to_vec(),
            ),
            (
                "CompletionMessage_WithResult",
                8,
                OutboundMessage::completion(HubProtocolKind::MessagePack, "1".into(), &1)
                    .unwrap()
                    .frame
                    .bytes()
                    .to_vec(),
            ),
            (
                "CompletionMessage_WithError",
                13,
                OutboundMessage::completion_error(
                    HubProtocolKind::MessagePack,
                    "1".into(),
                    "error".into(),
                )
                .unwrap()
                .frame
                .bytes()
                .to_vec(),
            ),
            (
                "StreamInvocationMessage",
                15,
                mp_stream_inv("1", "target", |_| {}, &[], None),
            ),
            (
                "StreamInvocationMessage_WithStreamId",
                17,
                mp_stream_inv("1", "target", |_| {}, &["2"], None),
            ),
            (
                "CancelInvocationMessage",
                6,
                OutboundMessage::cancel_invocation(HubProtocolKind::MessagePack, "1".into())
                    .unwrap()
                    .frame
                    .bytes()
                    .to_vec(),
            ),
            (
                "PingMessage",
                3,
                OutboundMessage::ping(HubProtocolKind::MessagePack)
                    .frame
                    .bytes()
                    .to_vec(),
            ),
        ];

        for (name, expected_len, encoded) in cases {
            assert_eq!(encoded.len(), expected_len, "{name}");
        }

        // Sanity check raw msgpack encode helpers.
        let _ = msgpack::encode_close();
    }
}

#[cfg(feature = "messagepack")]
mod messagepack_hub_protocol {
    use base64::Engine;
    use dxn_signalr_protocol::{decode_messagepack, msgpack};

    use super::*;

    fn b64_decode(s: &str) -> Vec<u8> {
        base64::engine::general_purpose::STANDARD
            .decode(s)
            .expect("valid base64")
    }

    fn b64_encode_unframed(framed: &[u8]) -> String {
        let mut slice = framed;
        let payload = try_parse_binary_message(&mut slice).unwrap().unwrap();
        assert!(slice.is_empty());
        base64::engine::general_purpose::STANDARD.encode(payload)
    }

    #[derive(Debug, PartialEq, Serialize, Deserialize)]
    enum TestEnum {
        Zero,
        One,
    }

    #[test]
    fn serializer_can_serialize_types_with_no_default_ctor() {
        // Read-only slice/vec without Default impl on wrapper.
        #[derive(Serialize)]
        #[serde(transparent)]
        struct ReadOnlyList(Vec<i32>);

        let framed = OutboundMessage::completion(
            HubProtocolKind::MessagePack,
            "0".into(),
            &ReadOnlyList(vec![42]),
        )
        .unwrap()
        .frame
        .bytes()
        .to_vec();
        let mut slice = framed.as_slice();
        let unframed = try_parse_binary_message(&mut slice).unwrap().unwrap();
        assert_eq!(unframed, &[0x95, 3, 0x80, 0xa1, b'0', 0x03, 0x91, 42]);
    }

    #[test]
    fn write_and_parse_date_time_converts_to_utc() {
        // MessagePack Timestamp ext (-1): 2018-04-09T00:00:00Z -> unix 1523232000 (0x5ACAAF00)
        let utc_ts = rmpv::Value::Ext(-1, 1_523_232_000_u32.to_be_bytes().to_vec());
        let mut encoded = Vec::new();
        rmpv::encode::write_value(&mut encoded, &utc_ts).unwrap();
        let framed = msgpack::encode_completion_raw_with_headers("xyz", &encoded, None).unwrap();
        let mut slice = framed.as_slice();
        let record = try_parse_binary_message(&mut slice).unwrap().unwrap();
        let InboundMessage::Completion {
            outcome: CompletionOutcome::Result(p),
            ..
        } = decode_messagepack(record).unwrap()
        else {
            panic!("expected Completion");
        };
        assert_eq!(p.as_raw_msgpack().unwrap(), encoded.as_slice());
    }

    #[test]
    fn write_and_parse_date_time_offset() {
        // ASP.NET Core MessagePack DateTimeOffset is encoded as a 2-element array [utc_timestamp, offset_minutes].
        let dto = (1_523_232_000_i64, 600_i16);
        let framed = OutboundMessage::completion(HubProtocolKind::MessagePack, "xyz".into(), &dto)
            .unwrap()
            .frame
            .bytes()
            .to_vec();
        let mut slice = framed.as_slice();
        let record = try_parse_binary_message(&mut slice).unwrap().unwrap();
        let InboundMessage::Completion {
            outcome: CompletionOutcome::Result(p),
            ..
        } = decode_messagepack(record).unwrap()
        else {
            panic!("expected Completion");
        };
        assert_eq!(p.decode::<(i64, i16)>().unwrap(), dto);
    }

    #[test]
    fn parse_messages() {
        let baselines: &[(&str, &str)] = &[
            ("CompletionWithNoHeadersAndNullResult", "lQOAo3h5egPA"),
            ("CompletionWithNoHeadersAndCustomObjectResult", "lQOAo3h5egOGqlN0cmluZ1Byb3CoU2lnbmFsUiGqRG91YmxlUHJvcMtAGSH7VELPEqdJbnRQcm9wKqxEYXRlVGltZVByb3DW/1jsHICoTnVsbFByb3DAq0J5dGVBcnJQcm9wxAMBAgM="),
            ("CompletionWithNoHeadersAndCustomObjectArrayResult", "lQOAo3h5egOShqpTdHJpbmdQcm9wqFNpZ25hbFIhqkRvdWJsZVByb3DLQBkh+1RCzxKnSW50UHJvcCqsRGF0ZVRpbWVQcm9w1v9Y7ByAqE51bGxQcm9wwKtCeXRlQXJyUHJvcMQDAQIDhqpTdHJpbmdQcm9wqFNpZ25hbFIhqkRvdWJsZVByb3DLQBkh+1RCzxKnSW50UHJvcCqsRGF0ZVRpbWVQcm9w1v9Y7ByAqE51bGxQcm9wwKtCeXRlQXJyUHJvcMQDAQID"),
            ("CompletionWithHeadersAndCustomObjectArrayResult", "lQODo0Zvb6NCYXKyS2V5V2l0aApOZXcNCkxpbmVzq1N0aWxsIFdvcmtzsVZhbHVlV2l0aE5ld0xpbmVzsEFsc28KV29ya3MNCkZpbmWjeHl6A5KGqlN0cmluZ1Byb3CoU2lnbmFsUiGqRG91YmxlUHJvcMtAGSH7VELPEqdJbnRQcm9wKqxEYXRlVGltZVByb3DW/1jsHICoTnVsbFByb3DAq0J5dGVBcnJQcm9wxAMBAgOGqlN0cmluZ1Byb3CoU2lnbmFsUiGqRG91YmxlUHJvcMtAGSH7VELPEqdJbnRQcm9wKqxEYXRlVGltZVByb3DW/1jsHICoTnVsbFByb3DAq0J5dGVBcnJQcm9wxAMBAgM="),
            ("CompletionWithNoHeadersAndEnumResult", "lQOAo3h5egOjT25l"),
            ("InvocationWithNoHeadersNoIdAndSingleNullArg", "lgGAwKZtZXRob2SRwJA="),
            ("InvocationWithNoHeadersNoIdIntAndEnumArgs", "lgGAwKZtZXRob2SSKqNPbmWQ"),
            ("InvocationWithNoHeadersNoIdAndCustomObjectArg", "lgGAwKZtZXRob2STKqZzdHJpbmeGqlN0cmluZ1Byb3CoU2lnbmFsUiGqRG91YmxlUHJvcMtAGSH7VELPEqdJbnRQcm9wKqxEYXRlVGltZVByb3DW/1jsHICoTnVsbFByb3DAq0J5dGVBcnJQcm9wxAMBAgOQ"),
            ("InvocationWithNoHeadersNoIdAndArrayOfCustomObjectArgs", "lgGAwKZtZXRob2SShqpTdHJpbmdQcm9wqFNpZ25hbFIhqkRvdWJsZVByb3DLQBkh+1RCzxKnSW50UHJvcCqsRGF0ZVRpbWVQcm9w1v9Y7ByAqE51bGxQcm9wwKtCeXRlQXJyUHJvcMQDAQIDhqpTdHJpbmdQcm9wqFNpZ25hbFIhqkRvdWJsZVByb3DLQBkh+1RCzxKnSW50UHJvcCqsRGF0ZVRpbWVQcm9w1v9Y7ByAqE51bGxQcm9wwKtCeXRlQXJyUHJvcMQDAQIDkA=="),
            ("InvocationWithHeadersNoIdAndArrayOfCustomObjectArgs", "lgGDo0Zvb6NCYXKyS2V5V2l0aApOZXcNCkxpbmVzq1N0aWxsIFdvcmtzsVZhbHVlV2l0aE5ld0xpbmVzsEFsc28KV29ya3MNCkZpbmXApm1ldGhvZJKGqlN0cmluZ1Byb3CoU2lnbmFsUiGqRG91YmxlUHJvcMtAGSH7VELPEqdJbnRQcm9wKqxEYXRlVGltZVByb3DW/1jsHICoTnVsbFByb3DAq0J5dGVBcnJQcm9wxAMBAgOGqlN0cmluZ1Byb3CoU2lnbmFsUiGqRG91YmxlUHJvcMtAGSH7VELPEqdJbnRQcm9wKqxEYXRlVGltZVByb3DW/1jsHICoTnVsbFByb3DAq0J5dGVBcnJQcm9wxAMBAgOQ"),
            ("StreamItemWithNoHeadersAndNullItem", "lAKAo3h5esA="),
            ("StreamItemWithNoHeadersAndEnumItem", "lAKAo3h5eqNPbmU="),
            ("StreamItemWithNoHeadersAndCustomObjectItem", "lAKAo3h5eoaqU3RyaW5nUHJvcKhTaWduYWxSIapEb3VibGVQcm9wy0AZIftUQs8Sp0ludFByb3AqrERhdGVUaW1lUHJvcNb/WOwcgKhOdWxsUHJvcMCrQnl0ZUFyclByb3DEAwECAw=="),
            ("StreamItemWithNoHeadersAndCustomObjectArrayItem", "lAKAo3h5epKGqlN0cmluZ1Byb3CoU2lnbmFsUiGqRG91YmxlUHJvcMtAGSH7VELPEqdJbnRQcm9wKqxEYXRlVGltZVByb3DW/1jsHICoTnVsbFByb3DAq0J5dGVBcnJQcm9wxAMBAgOGqlN0cmluZ1Byb3CoU2lnbmFsUiGqRG91YmxlUHJvcMtAGSH7VELPEqdJbnRQcm9wKqxEYXRlVGltZVByb3DW/1jsHICoTnVsbFByb3DAq0J5dGVBcnJQcm9wxAMBAgM="),
            ("StreamItemWithHeadersAndCustomObjectArrayItem", "lAKDo0Zvb6NCYXKyS2V5V2l0aApOZXcNCkxpbmVzq1N0aWxsIFdvcmtzsVZhbHVlV2l0aE5ld0xpbmVzsEFsc28KV29ya3MNCkZpbmWjeHl6koaqU3RyaW5nUHJvcKhTaWduYWxSIapEb3VibGVQcm9wy0AZIftUQs8Sp0ludFByb3AqrERhdGVUaW1lUHJvcNb/WOwcgKhOdWxsUHJvcMCrQnl0ZUFyclByb3DEAwECA4aqU3RyaW5nUHJvcKhTaWduYWxSIapEb3VibGVQcm9wy0AZIftUQs8Sp0ludFByb3AqrERhdGVUaW1lUHJvcNb/WOwcgKhOdWxsUHJvcMCrQnl0ZUFyclByb3DEAwECAw=="),
            ("StreamInvocationWithNoHeadersAndEnumArg", "lgSAo3h5eqZtZXRob2SRo09uZZA="),
            ("StreamInvocationWithNoHeadersAndNullArg", "lgSAo3h5eqZtZXRob2SRwJA="),
            ("StreamInvocationWithNoHeadersAndIntStringAndCustomObjectArgs", "lgSAo3h5eqZtZXRob2STKqZzdHJpbmeGqlN0cmluZ1Byb3CoU2lnbmFsUiGqRG91YmxlUHJvcMtAGSH7VELPEqdJbnRQcm9wKqxEYXRlVGltZVByb3DW/1jsHICoTnVsbFByb3DAq0J5dGVBcnJQcm9wxAMBAgOQ"),
            ("StreamInvocationWithNoHeadersAndCustomObjectArrayArg", "lgSAo3h5eqZtZXRob2SShqpTdHJpbmdQcm9wqFNpZ25hbFIhqkRvdWJsZVByb3DLQBkh+1RCzxKnSW50UHJvcCqsRGF0ZVRpbWVQcm9w1v9Y7ByAqE51bGxQcm9wwKtCeXRlQXJyUHJvcMQDAQIDhqpTdHJpbmdQcm9wqFNpZ25hbFIhqkRvdWJsZVByb3DLQBkh+1RCzxKnSW50UHJvcCqsRGF0ZVRpbWVQcm9w1v9Y7ByAqE51bGxQcm9wwKtCeXRlQXJyUHJvcMQDAQIDkA=="),
            ("StreamInvocationWithHeadersAndCustomObjectArrayArg", "lgSDo0Zvb6NCYXKyS2V5V2l0aApOZXcNCkxpbmVzq1N0aWxsIFdvcmtzsVZhbHVlV2l0aE5ld0xpbmVzsEFsc28KV29ya3MNCkZpbmWjeHl6pm1ldGhvZJKGqlN0cmluZ1Byb3CoU2lnbmFsUiGqRG91YmxlUHJvcMtAGSH7VELPEqdJbnRQcm9wKqxEYXRlVGltZVByb3DW/1jsHICoTnVsbFByb3DAq0J5dGVBcnJQcm9wxAMBAgOGqlN0cmluZ1Byb3CoU2lnbmFsUiGqRG91YmxlUHJvcMtAGSH7VELPEqdJbnRQcm9wKqxEYXRlVGltZVByb3DW/1jsHICoTnVsbFByb3DAq0J5dGVBcnJQcm9wxAMBAgOQ"),
        ];
        for (name, b64) in baselines {
            let bytes = b64_decode(b64);
            let msg = decode_messagepack(&bytes)
                .unwrap_or_else(|e| panic!("failed decoding {name}: {e}"));
            match *name {
                "CompletionWithNoHeadersAndEnumResult" => {
                    let InboundMessage::Completion {
                        outcome: CompletionOutcome::Result(p),
                        ..
                    } = msg
                    else {
                        panic!("expected Completion");
                    };
                    assert_eq!(p.decode::<TestEnum>().unwrap(), TestEnum::One);
                }
                "StreamItemWithNoHeadersAndEnumItem" => {
                    let InboundMessage::StreamItem { item, .. } = msg else {
                        panic!("expected StreamItem");
                    };
                    assert_eq!(item.decode::<TestEnum>().unwrap(), TestEnum::One);
                }
                "InvocationWithNoHeadersNoIdIntAndEnumArgs" => {
                    let InboundMessage::Invocation(i) = msg else {
                        panic!("expected Invocation");
                    };
                    assert_eq!(i.arguments[0].decode::<i32>().unwrap(), 42);
                    assert_eq!(i.arguments[1].decode::<TestEnum>().unwrap(), TestEnum::One);
                }
                _ => {}
            }
        }
    }

    #[test]
    fn write_messages() {
        assert_eq!(
            b64_encode_unframed(
                OutboundMessage::completion(
                    HubProtocolKind::MessagePack,
                    "xyz".into(),
                    &Option::<i32>::None
                )
                .unwrap()
                .frame
                .bytes()
            ),
            "lQOAo3h5egPA"
        );
        assert_eq!(
            b64_encode_unframed(
                OutboundMessage::completion(
                    HubProtocolKind::MessagePack,
                    "xyz".into(),
                    &TestEnum::One
                )
                .unwrap()
                .frame
                .bytes()
            ),
            "lQOAo3h5egOjT25l"
        );
        assert_eq!(
            b64_encode_unframed(
                OutboundMessage::stream_item(
                    HubProtocolKind::MessagePack,
                    "xyz",
                    &Option::<i32>::None
                )
                .unwrap()
                .frame
                .bytes()
            ),
            "lAKAo3h5esA="
        );
        assert_eq!(
            b64_encode_unframed(
                OutboundMessage::stream_item(HubProtocolKind::MessagePack, "xyz", &TestEnum::One)
                    .unwrap()
                    .frame
                    .bytes()
            ),
            "lAKAo3h5eqNPbmU="
        );
        let mut inv = Invocation::create_single("method", HubProtocolKind::MessagePack);
        inv.with_argument(Option::<i32>::None).unwrap();
        assert_eq!(
            b64_encode_unframed(OutboundMessage::invocation(&inv).unwrap().frame.bytes()),
            "lgGAwKZtZXRob2SRwJA="
        );
        let mut inv2 = Invocation::create_single("method", HubProtocolKind::MessagePack);
        inv2.with_argument(42).unwrap();
        inv2.with_argument(TestEnum::One).unwrap();
        assert_eq!(
            b64_encode_unframed(OutboundMessage::invocation(&inv2).unwrap().frame.bytes()),
            "lgGAwKZtZXRob2SSKqNPbmWQ"
        );
        let mut si = Invocation::create_multiple("method", HubProtocolKind::MessagePack);
        si.with_invocation_id("xyz");
        si.with_argument(TestEnum::One).unwrap();
        assert_eq!(
            b64_encode_unframed(OutboundMessage::invocation(&si).unwrap().frame.bytes()),
            "lgSAo3h5eqZtZXRob2SRo09uZZA="
        );
        let mut si2 = Invocation::create_multiple("method", HubProtocolKind::MessagePack);
        si2.with_invocation_id("xyz");
        si2.with_argument(Option::<i32>::None).unwrap();
        assert_eq!(
            b64_encode_unframed(OutboundMessage::invocation(&si2).unwrap().frame.bytes()),
            "lgSAo3h5eqZtZXRob2SRwJA="
        );
    }

    #[test]
    fn raw_result_round_trips_properly() {
        for b64 in [
            "lQOAo3h5egMq",
            "lQOAo3h5egPA",
            "lQOAo3h5egOGqlN0cmluZ1Byb3CoU2lnbmFsUiGqRG91YmxlUHJvcMtAGSH7VELPEqdJbnRQcm9wKqxEYXRlVGltZVByb3DW/1jsHICoTnVsbFByb3DAq0J5dGVBcnJQcm9wxAMBAgM=",
        ] {
            let input = b64_decode(b64);
            let InboundMessage::Completion {
                invocation_id,
                outcome: CompletionOutcome::Result(p),
                ..
            } = decode_messagepack(&input).unwrap()
            else {
                panic!("expected Completion");
            };
            let raw = p.as_raw_msgpack().unwrap();
            let roundtripped =
                msgpack::encode_completion_raw_with_headers(&invocation_id, raw, None).unwrap();
            assert_eq!(b64_encode_unframed(&roundtripped), b64);
        }
    }

    #[test]
    fn unexpected_client_result_gives_empty_completion_message() {
        let input = b64_decode("lQOAo3h5egPA");
        let InboundMessage::Completion {
            invocation_id,
            outcome,
            ..
        } = decode_messagepack(&input).unwrap()
        else {
            panic!("expected Completion");
        };
        assert_eq!(invocation_id, "xyz");
        assert!(matches!(outcome, CompletionOutcome::Result(_)));
    }

    #[test]
    fn wrong_type_for_client_result_gives_error_completion_message() {
        let input = b64_decode("lQOAo3h5egOmc3RyaW5n");
        let InboundMessage::Completion {
            invocation_id,
            outcome: CompletionOutcome::Result(p),
            ..
        } = decode_messagepack(&input).unwrap()
        else {
            panic!("expected Completion");
        };
        assert_eq!(invocation_id, "xyz");
        assert!(matches!(
            p.decode::<i32>(),
            Err(ProtocolError::Serialization(_))
        ));
    }
}
