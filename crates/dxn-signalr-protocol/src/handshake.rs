//! Client and server SignalR handshake protocol helpers (`0x1E`-terminated JSON records).

use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::{
    codec::SerializedFrame,
    error::ProtocolError,
    messages::{MessageParser, RECORD_SEPARATOR_BYTE},
};

/// Sent by the client to negotiate the hub protocol name and version.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HandshakeRequest {
    /// The requested hub protocol name (for example `"json"` or `"messagepack"`).
    pub protocol: String,
    /// The requested hub protocol version (`1` or `2`).
    pub version: u32,
}

impl HandshakeRequest {
    /// Creates a handshake request for `protocol` at version `1`.
    pub fn new(protocol: impl ToString) -> Self {
        Self {
            protocol: protocol.to_string(),
            version: 1,
        }
    }

    /// Creates a handshake request for `protocol` at `version`.
    pub fn with_version(protocol: impl ToString, version: u32) -> Self {
        Self {
            protocol: protocol.to_string(),
            version,
        }
    }

    /// The requested protocol name.
    pub fn protocol(&self) -> &str {
        &self.protocol
    }

    /// The requested protocol version.
    pub fn version(&self) -> u32 {
        self.version
    }

    /// Encodes the handshake request as a `0x1E`-terminated JSON frame.
    pub fn to_json_frame(&self) -> Result<SerializedFrame, ProtocolError> {
        MessageParser::to_json(self)
            .map(SerializedFrame::text)
            .map_err(|error| {
                ProtocolError::serialization(format!("cannot encode handshake request: {error}"))
            })
    }
}

/// Sent by the server in response to a [`HandshakeRequest`]. Contains an `error` if the handshake
/// was rejected.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HandshakeResponse {
    /// The server's handshake error, if any.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    /// Present only when a peer sent a hub message instead of a handshake response.
    #[serde(rename = "type", default, skip_serializing_if = "Option::is_none")]
    message_type: Option<Value>,
}

impl HandshakeResponse {
    /// Creates an empty successful handshake response (`{}`).
    pub fn empty() -> Self {
        Self {
            error: None,
            message_type: None,
        }
    }

    /// Creates a handshake response carrying an error message.
    pub fn with_error(error: impl Into<String>) -> Self {
        Self {
            error: Some(error.into()),
            message_type: None,
        }
    }

    /// The server's handshake error, if it rejected the handshake.
    pub fn error(&self) -> Option<&str> {
        self.error.as_deref()
    }

    /// Whether the record is a hub message (it has a `type`) rather than a handshake response.
    pub fn is_hub_message(&self) -> bool {
        self.message_type.is_some()
    }
}

fn json_token_name(value: &Value) -> &'static str {
    match value {
        Value::Null => "Null",
        Value::Bool(true) => "True",
        Value::Bool(false) => "False",
        Value::Number(_) => "Number",
        Value::String(_) => "String",
        Value::Array(_) => "Array",
        Value::Object(_) => "Object",
    }
}

/// Parses the first JSON value from `record`, ignoring any trailing JSON objects in the same
/// record (matching ASP.NET Core's `Utf8JsonReader` loop stopping at `EndObject`).
fn parse_first_json_value(record: &[u8]) -> Result<Value, ProtocolError> {
    if record.iter().all(u8::is_ascii_whitespace) {
        return Err(ProtocolError::handshake(
            "the SignalR handshake failed: empty handshake record",
        ));
    }
    let mut stream = serde_json::Deserializer::from_slice(record).into_iter::<Value>();
    match stream.next() {
        Some(Ok(value)) => Ok(value),
        Some(Err(error)) => Err(ProtocolError::handshake(format!(
            "the SignalR handshake failed: invalid JSON: {error}"
        ))),
        None => Err(ProtocolError::handshake(
            "the SignalR handshake failed: empty handshake record",
        )),
    }
}

/// Parses a client's handshake request from `frame`, splitting at the first `0x1E` separator and
/// preserving any coalesced trailing hub-message bytes.
///
/// Returns [`ProtocolError::Incomplete`] when `frame` does not yet contain `0x1E`.
pub fn parse_handshake_request(frame: &[u8]) -> Result<(HandshakeRequest, &[u8]), ProtocolError> {
    let Some(end) = frame.iter().position(|byte| *byte == RECORD_SEPARATOR_BYTE) else {
        return Err(ProtocolError::Incomplete);
    };
    let (record, rest) = frame.split_at(end);
    let trailing = rest.get(1..).unwrap_or_default();

    let value = parse_first_json_value(record)?;
    let Value::Object(map) = value else {
        return Err(ProtocolError::handshake(format!(
            "Unexpected JSON Token Type '{}'. Expected a JSON Object.",
            json_token_name(&value)
        )));
    };

    let protocol = match map.get("protocol") {
        Some(Value::String(protocol)) => protocol.clone(),
        Some(_) => {
            return Err(ProtocolError::handshake(
                "Expected 'protocol' to be of type String.",
            ));
        }
        None => {
            let content = String::from_utf8_lossy(record);
            return Err(ProtocolError::handshake(format!(
                "Missing required property 'protocol'. Message content: {content}"
            )));
        }
    };

    let version = match map.get("version") {
        Some(Value::Number(num)) => {
            let Some(v) = num.as_u64().and_then(|n| u32::try_from(n).ok()) else {
                return Err(ProtocolError::handshake(
                    "Expected 'version' to be of type Number.",
                ));
            };
            v
        }
        Some(_) => {
            return Err(ProtocolError::handshake(
                "Expected 'version' to be of type Number.",
            ));
        }
        None => {
            let content = String::from_utf8_lossy(record);
            return Err(ProtocolError::handshake(format!(
                "Missing required property 'version'. Message content: {content}"
            )));
        }
    };

    Ok((HandshakeRequest { protocol, version }, trailing))
}

/// Convenience wrapper around [`parse_handshake_request`] that returns `Ok(None)` when `frame`
/// does not yet contain `0x1E`.
pub fn try_parse_handshake_request(
    frame: &[u8],
) -> Result<Option<(HandshakeRequest, &[u8])>, ProtocolError> {
    match parse_handshake_request(frame) {
        Ok(parsed) => Ok(Some(parsed)),
        Err(ProtocolError::Incomplete) => Ok(None),
        Err(error) => Err(error),
    }
}

/// Encodes a server handshake response as a `0x1E`-terminated JSON frame (`{}\x1e` on success,
/// `{"error":"..."}\x1e` when `error` is non-empty).
pub fn encode_handshake_response(error: Option<&str>) -> SerializedFrame {
    match error {
        Some(message) if !message.is_empty() => {
            let mut out = Vec::with_capacity(message.len() + 16);
            out.extend_from_slice(b"{\"error\":");
            if serde_json::to_writer(&mut out, message).is_err() {
                return SerializedFrame::text("{\"error\":\"handshake failed\"}\u{1e}");
            }
            out.extend_from_slice(b"}\x1e");
            SerializedFrame::json(out)
        }
        _ => SerializedFrame::text("{}\u{1e}"),
    }
}

/// Parses a server's handshake response message from `frame`, splitting at the first `0x1E`
/// separator and returning `(HandshakeResponse, trailing_bytes)`.
///
/// Returns [`ProtocolError::Incomplete`] when `frame` does not yet contain `0x1E`.
pub fn parse_handshake_response_message(
    frame: &[u8],
) -> Result<(HandshakeResponse, &[u8]), ProtocolError> {
    let Some(end) = frame.iter().position(|byte| *byte == RECORD_SEPARATOR_BYTE) else {
        return Err(ProtocolError::Incomplete);
    };
    let (record, rest) = frame.split_at(end);
    let trailing = rest.get(1..).unwrap_or_default();

    if record.iter().all(u8::is_ascii_whitespace) {
        return Err(ProtocolError::handshake(
            "the SignalR handshake failed: the server sent an empty response",
        ));
    }

    let value = parse_first_json_value(record)?;
    let Value::Object(map) = value else {
        return Err(ProtocolError::handshake(format!(
            "Unexpected JSON Token Type '{}'. Expected a JSON Object.",
            json_token_name(&value)
        )));
    };

    if map.contains_key("type") {
        return Err(ProtocolError::handshake(
            "the SignalR handshake failed: expected a handshake response from the server",
        ));
    }

    let error = match map.get("error") {
        Some(Value::String(err)) => Some(err.clone()),
        Some(_) => {
            return Err(ProtocolError::handshake(
                "Expected 'error' to be of type String.",
            ));
        }
        None => None,
    };

    Ok((
        HandshakeResponse {
            error,
            message_type: None,
        },
        trailing,
    ))
}

/// Validates the server's handshake response for a client connection.
///
/// The handshake response is always a JSON record even when the hub protocol is MessagePack.
/// An `error` field, a hub message, an empty, incomplete, or malformed response fails the
/// handshake. Returns any coalesced bytes following the record separator.
pub fn parse_handshake_response(frame: &[u8]) -> Result<&[u8], ProtocolError> {
    let (response, trailing) =
        parse_handshake_response_message(frame).map_err(|error| match error {
            ProtocolError::Incomplete => ProtocolError::handshake(
                "the SignalR handshake failed: the server sent an invalid response",
            ),
            other => other,
        })?;
    if let Some(error) = response.error() {
        return Err(ProtocolError::handshake(format!(
            "the SignalR handshake failed: {error}"
        )));
    }
    Ok(trailing)
}
