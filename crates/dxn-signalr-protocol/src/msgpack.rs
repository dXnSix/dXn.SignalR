//! MessagePack hub-protocol encoding and decoding helpers.

use std::{collections::BTreeMap, io::Cursor};

use crate::{
    error::ProtocolError,
    framing::{frame_binary_message, write_varint_array, MAX_VARINT_PREFIX},
    invoke::Invocation,
    negotiate::MessageType,
};

fn encoding(error: impl std::fmt::Display) -> ProtocolError {
    ProtocolError::serialization(format!("cannot encode a MessagePack message: {error}"))
}

/// A buffer for one message with room for its length prefix in front ([`finish_frame`]), so a
/// frame is written with one allocation and no copy into a second buffer.
fn frame_buffer(capacity: usize) -> Vec<u8> {
    let mut buf = Vec::with_capacity(MAX_VARINT_PREFIX + capacity);
    buf.resize(MAX_VARINT_PREFIX, 0);
    buf
}

/// Frames the message written after [`frame_buffer`]'s reserved prefix, in place.
fn finish_frame(mut buf: Vec<u8>) -> Vec<u8> {
    let mut prefix = [0; MAX_VARINT_PREFIX];
    let written = write_varint_array(buf.len().saturating_sub(MAX_VARINT_PREFIX), &mut prefix);
    let start = MAX_VARINT_PREFIX - written;
    for (slot, byte) in buf.iter_mut().skip(start).zip(prefix.iter().take(written)) {
        *slot = *byte;
    }
    buf.drain(..start);
    buf
}

/// Re-export of [`crate::framing::frame_binary_message`] for convenience.
pub fn frame_message(payload: &[u8]) -> Vec<u8> {
    frame_binary_message(payload)
}

/// Re-export of [`crate::framing::decode_varint`] for convenience.
pub fn decode_varint(data: &[u8]) -> Result<(usize, usize), ProtocolError> {
    crate::framing::decode_varint(data)
}

/// Re-export of [`crate::framing::encode_varint`] for convenience.
pub fn encode_varint(value: usize) -> Vec<u8> {
    crate::framing::encode_varint(value)
}

/// Encodes headers as a MessagePack map. Empty/absent headers encode as fixmap 0 (`0x80`).
fn encode_headers(
    buf: &mut Vec<u8>,
    headers: Option<&BTreeMap<String, String>>,
) -> Result<(), ProtocolError> {
    match headers {
        Some(h) if !h.is_empty() => {
            let len = u32::try_from(h.len())
                .map_err(|_| ProtocolError::serialization("too many MessagePack headers"))?;
            rmp::encode::write_map_len(buf, len).map_err(encoding)?;
            for (k, v) in h {
                rmp::encode::write_str(buf, k).map_err(encoding)?;
                rmp::encode::write_str(buf, v).map_err(encoding)?;
            }
        }
        _ => {
            rmp::encode::write_map_len(buf, 0).map_err(encoding)?;
        }
    }
    Ok(())
}

/// Writes an Invocation (type 1) or StreamInvocation (type 4) around arguments that are already
/// MessagePack-encoded, without decoding them again.
///
/// Layout: `[Type, Headers, InvocationId?, Target, Arguments, StreamIds]` (6 elements).
fn write_invocation(
    buf: &mut Vec<u8>,
    msg_type: u8,
    headers: Option<&BTreeMap<String, String>>,
    invocation_id: Option<&str>,
    target: &str,
    (argument_count, arguments): (u32, &[u8]),
    stream_ids: &[String],
) -> Result<(), ProtocolError> {
    let length = |count: usize| {
        u32::try_from(count).map_err(|_| ProtocolError::serialization("too many MessagePack items"))
    };

    rmp::encode::write_array_len(buf, 6).map_err(encoding)?;
    rmp::encode::write_uint(buf, u64::from(msg_type)).map_err(encoding)?;
    encode_headers(buf, headers)?;

    match invocation_id {
        Some(id) => rmp::encode::write_str(buf, id).map_err(encoding)?,
        None => rmp::encode::write_nil(buf).map_err(encoding)?,
    }

    rmp::encode::write_str(buf, target).map_err(encoding)?;

    rmp::encode::write_array_len(buf, argument_count).map_err(encoding)?;
    buf.extend_from_slice(arguments);

    rmp::encode::write_array_len(buf, length(stream_ids.len())?).map_err(encoding)?;
    for id in stream_ids {
        rmp::encode::write_str(buf, id).map_err(encoding)?;
    }

    Ok(())
}

fn invocation_capacity(arguments: &[u8], target: &str) -> usize {
    arguments.len() + target.len() + 64
}

/// Encodes and frames an `Invocation` or `StreamInvocation` from its encoded arguments into one
/// buffer.
pub fn encode_invocation_frame(invocation: &Invocation) -> Result<Vec<u8>, ProtocolError> {
    let arguments = invocation.msgpack_arguments();
    let mut buf = frame_buffer(invocation_capacity(arguments.1, invocation.target()));
    write_invocation(
        &mut buf,
        invocation.message_type() as u8,
        invocation.headers().as_ref(),
        invocation.invocation_id(),
        invocation.target(),
        arguments,
        invocation.stream_ids(),
    )?;
    Ok(finish_frame(buf))
}

/// Encodes an unframed `Invocation` (type 1) or `StreamInvocation` (type 4) from `rmpv::Value`
/// arguments.
pub fn encode_invocation(
    msg_type: u8,
    headers: Option<&BTreeMap<String, String>>,
    invocation_id: Option<&str>,
    target: &str,
    arguments: &[rmpv::Value],
    stream_ids: &[String],
) -> Result<Vec<u8>, ProtocolError> {
    let mut encoded = Vec::new();
    for argument in arguments {
        rmpv::encode::write_value(&mut encoded, argument).map_err(encoding)?;
    }
    let mut buf = Vec::with_capacity(invocation_capacity(&encoded, target));
    write_invocation(
        &mut buf,
        msg_type,
        headers,
        invocation_id,
        target,
        (
            u32::try_from(arguments.len())
                .map_err(|_| ProtocolError::serialization("too many MessagePack items"))?,
            &encoded,
        ),
        stream_ids,
    )?;
    Ok(buf)
}

/// Encodes and frames a non-void `Completion` (type 3) without headers.
///
/// Layout: `[3, Headers, InvocationId, ResultKind=3, Result]`.
pub fn encode_completion<T: serde::Serialize>(
    invocation_id: &str,
    result: &T,
) -> Result<Vec<u8>, ProtocolError> {
    encode_completion_with_headers(invocation_id, result, None)
}

/// Encodes and frames a non-void `Completion` (type 3) with optional headers.
pub fn encode_completion_with_headers<T: serde::Serialize>(
    invocation_id: &str,
    result: &T,
    headers: Option<&BTreeMap<String, String>>,
) -> Result<Vec<u8>, ProtocolError> {
    let encoded = rmp_serde::to_vec_named(result).map_err(|error| {
        ProtocolError::serialization(format!("cannot encode the completion result: {error}"))
    })?;
    encode_completion_raw_with_headers(invocation_id, &encoded, headers)
}

/// Encodes and frames a non-void `Completion` (type 3) from pre-encoded MessagePack result bytes.
pub fn encode_completion_raw_with_headers(
    invocation_id: &str,
    raw_result: &[u8],
    headers: Option<&BTreeMap<String, String>>,
) -> Result<Vec<u8>, ProtocolError> {
    let mut payload = frame_buffer(raw_result.len() + invocation_id.len() + 16);
    rmp::encode::write_array_len(&mut payload, 5).map_err(encoding)?;
    rmp::encode::write_uint(&mut payload, u64::from(MessageType::Completion as u8))
        .map_err(encoding)?;
    encode_headers(&mut payload, headers)?;
    rmp::encode::write_str(&mut payload, invocation_id).map_err(encoding)?;
    rmp::encode::write_uint(&mut payload, 3).map_err(encoding)?;
    payload.extend_from_slice(raw_result);
    Ok(finish_frame(payload))
}

/// Encodes and frames an error `Completion` (type 3) without headers.
///
/// Layout: `[3, Headers, InvocationId, ResultKind=1, Error]`.
pub fn encode_completion_error(
    invocation_id: &str,
    message: &str,
) -> Result<Vec<u8>, ProtocolError> {
    encode_completion_error_with_headers(invocation_id, message, None)
}

/// Encodes and frames an error `Completion` (type 3) with optional headers.
pub fn encode_completion_error_with_headers(
    invocation_id: &str,
    message: &str,
    headers: Option<&BTreeMap<String, String>>,
) -> Result<Vec<u8>, ProtocolError> {
    let mut payload = frame_buffer(invocation_id.len() + message.len() + 16);
    rmp::encode::write_array_len(&mut payload, 5).map_err(encoding)?;
    rmp::encode::write_uint(&mut payload, u64::from(MessageType::Completion as u8))
        .map_err(encoding)?;
    encode_headers(&mut payload, headers)?;
    rmp::encode::write_str(&mut payload, invocation_id).map_err(encoding)?;
    rmp::encode::write_uint(&mut payload, 1).map_err(encoding)?;
    rmp::encode::write_str(&mut payload, message).map_err(encoding)?;
    Ok(finish_frame(payload))
}

/// Encodes and frames a void `Completion` (type 3) without headers.
///
/// Layout: `[3, Headers, InvocationId, ResultKind=2]`.
pub fn encode_completion_void(invocation_id: &str) -> Result<Vec<u8>, ProtocolError> {
    encode_completion_void_with_headers(invocation_id, None)
}

/// Encodes and frames a void `Completion` (type 3) with optional headers.
pub fn encode_completion_void_with_headers(
    invocation_id: &str,
    headers: Option<&BTreeMap<String, String>>,
) -> Result<Vec<u8>, ProtocolError> {
    let mut payload = frame_buffer(invocation_id.len() + 16);
    rmp::encode::write_array_len(&mut payload, 4).map_err(encoding)?;
    rmp::encode::write_uint(&mut payload, u64::from(MessageType::Completion as u8))
        .map_err(encoding)?;
    encode_headers(&mut payload, headers)?;
    rmp::encode::write_str(&mut payload, invocation_id).map_err(encoding)?;
    rmp::encode::write_uint(&mut payload, 2).map_err(encoding)?;
    Ok(finish_frame(payload))
}

/// Encodes and frames a `StreamItem` (type 2) without headers.
///
/// Layout: `[2, Headers, InvocationId, Item]`.
pub fn encode_stream_item<T: serde::Serialize>(
    stream_id: &str,
    item: &T,
) -> Result<Vec<u8>, ProtocolError> {
    encode_stream_item_with_headers(stream_id, item, None)
}

/// Encodes and frames a `StreamItem` (type 2) with optional headers.
pub fn encode_stream_item_with_headers<T: serde::Serialize>(
    stream_id: &str,
    item: &T,
    headers: Option<&BTreeMap<String, String>>,
) -> Result<Vec<u8>, ProtocolError> {
    let encoded = rmp_serde::to_vec_named(item).map_err(|error| {
        ProtocolError::serialization(format!(
            "cannot encode a stream item as MessagePack: {error}"
        ))
    })?;
    encode_stream_item_raw_with_headers(stream_id, &encoded, headers)
}

/// Encodes and frames a `StreamItem` (type 2) from pre-encoded MessagePack item bytes.
pub fn encode_stream_item_raw_with_headers(
    stream_id: &str,
    raw_item: &[u8],
    headers: Option<&BTreeMap<String, String>>,
) -> Result<Vec<u8>, ProtocolError> {
    let mut payload = frame_buffer(raw_item.len() + stream_id.len() + 16);
    rmp::encode::write_array_len(&mut payload, 4).map_err(encoding)?;
    rmp::encode::write_uint(&mut payload, u64::from(MessageType::StreamItem as u8))
        .map_err(encoding)?;
    encode_headers(&mut payload, headers)?;
    rmp::encode::write_str(&mut payload, stream_id).map_err(encoding)?;
    payload.extend_from_slice(raw_item);
    Ok(finish_frame(payload))
}

/// Encodes and frames `CancelInvocation` (type 5) without headers.
///
/// Layout: `[5, Headers, InvocationId]`.
pub fn encode_cancel_invocation(invocation_id: &str) -> Result<Vec<u8>, ProtocolError> {
    encode_cancel_invocation_with_headers(invocation_id, None)
}

/// Encodes and frames `CancelInvocation` (type 5) with optional headers.
pub fn encode_cancel_invocation_with_headers(
    invocation_id: &str,
    headers: Option<&BTreeMap<String, String>>,
) -> Result<Vec<u8>, ProtocolError> {
    let mut payload = frame_buffer(invocation_id.len() + 16);
    rmp::encode::write_array_len(&mut payload, 3).map_err(encoding)?;
    rmp::encode::write_uint(&mut payload, u64::from(MessageType::CancelInvocation as u8))
        .map_err(encoding)?;
    encode_headers(&mut payload, headers)?;
    rmp::encode::write_str(&mut payload, invocation_id).map_err(encoding)?;
    Ok(finish_frame(payload))
}

/// Encodes an unframed `Ping` (type 6). Layout: `[6]` (`0x91, 0x06`).
pub fn encode_ping() -> Vec<u8> {
    vec![0x91, 0x06]
}

/// Encodes an unframed empty `Close` (type 7): `[7, nil, false]` (`0x93, 0x07, 0xc0, 0xc2`).
pub fn encode_close() -> Vec<u8> {
    vec![0x93, 0x07, 0xc0, 0xc2]
}

/// Encodes and frames a `Close` (type 7) with optional `error` and `allow_reconnect`.
///
/// Layout: `[7, Error?, AllowReconnect]`.
pub fn encode_close_frame(
    error: Option<&str>,
    allow_reconnect: bool,
) -> Result<Vec<u8>, ProtocolError> {
    let cap = error.map_or(0, str::len) + 8;
    let mut payload = frame_buffer(cap);
    rmp::encode::write_array_len(&mut payload, 3).map_err(encoding)?;
    rmp::encode::write_uint(&mut payload, u64::from(MessageType::Close as u8)).map_err(encoding)?;
    match error {
        Some(message) => rmp::encode::write_str(&mut payload, message).map_err(encoding)?,
        None => rmp::encode::write_nil(&mut payload).map_err(encoding)?,
    }
    rmp::encode::write_bool(&mut payload, allow_reconnect).map_err(encoding)?;
    Ok(finish_frame(payload))
}

/// Parses a full unframed MessagePack message into an `rmpv::Value` array.
pub fn parse_msgpack_message(data: &[u8]) -> Result<Vec<rmpv::Value>, ProtocolError> {
    let value = rmpv::decode::read_value(&mut Cursor::new(data)).map_err(|e| {
        ProtocolError::protocol(format!("cannot parse the MessagePack message: {e}"))
    })?;

    match value {
        rmpv::Value::Array(items) => Ok(items),
        _ => Err(ProtocolError::protocol(
            "the MessagePack message is not an array",
        )),
    }
}

/// Converts a `serde_json::Value` into an `rmpv::Value`.
pub fn json_value_to_msgpack(value: &serde_json::Value) -> rmpv::Value {
    match value {
        serde_json::Value::Null => rmpv::Value::Nil,
        serde_json::Value::Bool(b) => rmpv::Value::Boolean(*b),
        serde_json::Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                rmpv::Value::Integer(rmpv::Integer::from(i))
            } else if let Some(u) = n.as_u64() {
                rmpv::Value::Integer(rmpv::Integer::from(u))
            } else if let Some(f) = n.as_f64() {
                rmpv::Value::F64(f)
            } else {
                rmpv::Value::Nil
            }
        }
        serde_json::Value::String(s) => rmpv::Value::String(rmpv::Utf8String::from(s.as_str())),
        serde_json::Value::Array(arr) => {
            rmpv::Value::Array(arr.iter().map(json_value_to_msgpack).collect())
        }
        serde_json::Value::Object(obj) => rmpv::Value::Map(
            obj.iter()
                .map(|(k, v)| {
                    (
                        rmpv::Value::String(rmpv::Utf8String::from(k.as_str())),
                        json_value_to_msgpack(v),
                    )
                })
                .collect(),
        ),
    }
}

/// Converts PascalCase or any case to camelCase (lowercase first letter).
fn to_camel_case(s: &str) -> String {
    let mut result = String::with_capacity(s.len());
    let mut chars = s.chars();
    if let Some(first) = chars.next() {
        result.push(first.to_ascii_lowercase());
    }
    result.extend(chars);
    result
}

fn transform_keys(value: &rmpv::Value, transform: fn(&str) -> String) -> rmpv::Value {
    match value {
        rmpv::Value::Map(entries) => rmpv::Value::Map(
            entries
                .iter()
                .map(|(k, v)| {
                    let new_key = match k {
                        rmpv::Value::String(s) => rmpv::Value::String(rmpv::Utf8String::from(
                            transform(s.as_str().unwrap_or("")),
                        )),
                        _ => k.clone(),
                    };
                    (new_key, transform_keys(v, transform))
                })
                .collect(),
        ),
        rmpv::Value::Array(arr) => {
            rmpv::Value::Array(arr.iter().map(|v| transform_keys(v, transform)).collect())
        }
        other => other.clone(),
    }
}

fn normalize_keys_to_camel(value: &rmpv::Value) -> rmpv::Value {
    transform_keys(value, to_camel_case)
}

/// Decodes one MessagePack payload into `T`: directly, and if that fails once more with map keys
/// converted from PascalCase to camelCase (as servers using .NET property names send them).
pub fn decode_payload<T: serde::de::DeserializeOwned>(bytes: &[u8]) -> Result<T, ProtocolError> {
    if let Ok(value) = rmp_serde::from_slice::<T>(bytes) {
        return Ok(value);
    }
    let value = rmpv::decode::read_value(&mut Cursor::new(bytes)).map_err(|error| {
        ProtocolError::serialization(format!(
            "cannot decode the payload into {}: {error}",
            std::any::type_name::<T>()
        ))
    })?;
    value_to_type(&value)
}

/// Deserializes an `rmpv::Value` into a concrete Rust type via `rmp-serde`.
///
/// Handles both array format (.NET `StandardResolver`) and map format
/// (`ContractlessStandardResolver`), normalizing PascalCase keys to camelCase as a fallback.
pub fn value_to_type<T: serde::de::DeserializeOwned>(
    value: &rmpv::Value,
) -> Result<T, ProtocolError> {
    let mut buf = Vec::new();
    rmpv::encode::write_value(&mut buf, value).map_err(encoding)?;

    if let Ok(result) = rmp_serde::from_slice::<T>(&buf) {
        return Ok(result);
    }

    let normalized = normalize_keys_to_camel(value);
    let mut buf = Vec::new();
    rmpv::encode::write_value(&mut buf, &normalized).map_err(encoding)?;
    rmp_serde::from_slice::<T>(&buf).map_err(|e| {
        ProtocolError::serialization(format!(
            "cannot decode the payload into {}: {e}",
            std::any::type_name::<T>()
        ))
    })
}

#[cfg(test)]
mod tests {
    use base64::Engine;

    use super::*;
    use crate::framing::try_parse_binary_message;

    fn split_framed(mut data: &[u8]) -> Result<Vec<Vec<u8>>, ProtocolError> {
        let mut messages = Vec::new();
        while !data.is_empty() {
            let Some(msg) = try_parse_binary_message(&mut data)? else {
                return Err(ProtocolError::protocol("truncated framed message"));
            };
            messages.push(msg.to_vec());
        }
        Ok(messages)
    }

    #[test]
    fn test_varint_roundtrip() {
        for &value in &[0, 1, 53, 127, 128, 5248, 16384, 2_147_483_647] {
            let encoded = encode_varint(value);
            let (decoded, consumed) = decode_varint(&encoded).unwrap();
            assert_eq!(decoded, value);
            assert_eq!(consumed, encoded.len());
        }
    }

    #[test]
    fn test_varint_known_values() {
        assert_eq!(encode_varint(53), vec![0x35]);
        assert_eq!(encode_varint(5248), vec![0x80, 0x29]);
    }

    #[test]
    fn test_close_frame_matches_aspnetcore_baselines() {
        let b64 = |framed: Vec<u8>| {
            let payloads = split_framed(&framed).unwrap();
            assert_eq!(payloads.len(), 1);
            base64::engine::general_purpose::STANDARD.encode(&payloads[0])
        };
        assert_eq!(b64(encode_close_frame(None, false).unwrap()), "kwfAwg==");
        assert_eq!(
            b64(encode_close_frame(Some("Error!"), false).unwrap()),
            "kwemRXJyb3Ihwg=="
        );
        assert_eq!(b64(encode_close_frame(None, true).unwrap()), "kwfAww==");
        assert_eq!(
            b64(encode_close_frame(Some("Error!"), true).unwrap()),
            "kwemRXJyb3Ihww=="
        );
    }

    #[test]
    fn cancel_invocation_uses_the_signalr_messagepack_wire_shape() {
        let framed = encode_cancel_invocation("stream_42").expect("cancel should encode");
        let payloads = split_framed(&framed).expect("cancel should be framed");
        assert_eq!(payloads.len(), 1);

        let items = parse_msgpack_message(&payloads[0]).expect("cancel should parse");
        assert_eq!(items.len(), 3);
        assert_eq!(items[0].as_u64(), Some(5));
        assert!(matches!(&items[1], rmpv::Value::Map(headers) if headers.is_empty()));
        assert_eq!(items[2].as_str(), Some("stream_42"));
    }

    #[test]
    fn encode_completion_preserves_wire_names() {
        let framed = encode_completion("callback-7", &serde_json::json!({"wireName": 42}))
            .expect("completion should encode");
        let payloads = split_framed(&framed).expect("completion should be framed");
        assert_eq!(payloads.len(), 1);

        let items = parse_msgpack_message(&payloads[0]).expect("completion should parse");
        assert_eq!(items[0].as_u64(), Some(3));
        assert_eq!(items[2].as_str(), Some("callback-7"));
        assert_eq!(items[3].as_u64(), Some(3));
        assert_eq!(
            items[4],
            rmpv::Value::Map(vec![
                (rmpv::Value::from("wireName"), rmpv::Value::from(42),)
            ])
        );
    }

    #[test]
    fn test_value_to_type_normalizes_pascal_case() {
        #[derive(Debug, serde::Deserialize, PartialEq)]
        #[serde(rename_all = "camelCase")]
        struct TestStruct {
            display_name: String,
            item_value: i32,
        }

        let val = rmpv::Value::Map(vec![
            (
                rmpv::Value::String("DisplayName".into()),
                rmpv::Value::String("test".into()),
            ),
            (
                rmpv::Value::String("ItemValue".into()),
                rmpv::Value::Integer(42.into()),
            ),
        ]);

        let result: TestStruct = value_to_type(&val).unwrap();
        assert_eq!(
            result,
            TestStruct {
                display_name: "test".to_string(),
                item_value: 42
            }
        );
    }
}
