//! Outbound SignalR message builders (`Invocation`, `Completion`, `StreamItem`, `CancelInvocation`,
//! and `Close`).

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use crate::{error::ProtocolError, hub_protocol::HubProtocolKind, negotiate::MessageType};

/// The argument buffer's first allocation.
const ARGUMENTS_CAPACITY: usize = 128;

/// Indicates a request to invoke a particular method (`target`) with provided `arguments` on the
/// remote endpoint.
///
/// Each argument is encoded once, when it is added, in the connection's hub protocol; the message
/// is then written around the encoded arguments.
#[derive(Debug, Clone)]
pub struct Invocation {
    r#type: MessageType,
    headers: Option<BTreeMap<String, String>>,
    invocation_id: Option<String>,
    target: String,
    /// The JSON-encoded arguments, comma-separated, written straight into one buffer.
    arguments: Vec<u8>,
    stream_ids: Option<Vec<String>>,
    /// The protocol the arguments are encoded in.
    protocol: HubProtocolKind,
    /// The MessagePack-encoded arguments (named maps, so serde renames reach the peer), one after
    /// another in one buffer, and how many there are.
    #[cfg(feature = "messagepack")]
    msgpack_arguments: Vec<u8>,
    #[cfg(feature = "messagepack")]
    msgpack_argument_count: u32,
}

impl Invocation {
    fn create(message_type: MessageType, target: String, protocol: HubProtocolKind) -> Self {
        Invocation {
            r#type: message_type,
            headers: None,
            invocation_id: None,
            target,
            arguments: Vec::new(),
            stream_ids: None,
            protocol,
            #[cfg(feature = "messagepack")]
            msgpack_arguments: Vec::new(),
            #[cfg(feature = "messagepack")]
            msgpack_argument_count: 0,
        }
    }

    /// Creates a non-streaming `Invocation` (type `1`).
    pub fn create_single(target: impl Into<String>, protocol: HubProtocolKind) -> Self {
        Self::create(MessageType::Invocation, target.into(), protocol)
    }

    /// Creates a server-streaming `StreamInvocation` (type `4`).
    pub fn create_multiple(target: impl Into<String>, protocol: HubProtocolKind) -> Self {
        Self::create(MessageType::StreamInvocation, target.into(), protocol)
    }

    /// Encodes `data` in the invocation's protocol and appends it.
    pub fn with_argument<T: Serialize>(&mut self, data: T) -> Result<(), ProtocolError> {
        match self.protocol {
            HubProtocolKind::Json => {
                let start = self.arguments.len();
                if start > 0 {
                    self.arguments.push(b',');
                } else {
                    self.arguments.reserve(ARGUMENTS_CAPACITY);
                }
                if let Err(error) = serde_json::to_writer(&mut self.arguments, &data) {
                    self.arguments.truncate(start);
                    return Err(ProtocolError::serialization(format!(
                        "cannot encode an argument as JSON: {error}"
                    )));
                }
            }
            #[cfg(feature = "messagepack")]
            HubProtocolKind::MessagePack => {
                let start = self.msgpack_arguments.len();
                if start == 0 {
                    self.msgpack_arguments.reserve(ARGUMENTS_CAPACITY);
                }
                if let Err(error) =
                    rmp_serde::encode::write_named(&mut self.msgpack_arguments, &data)
                {
                    self.msgpack_arguments.truncate(start);
                    return Err(ProtocolError::serialization(format!(
                        "cannot encode an argument as MessagePack: {error}"
                    )));
                }
                self.msgpack_argument_count =
                    self.msgpack_argument_count.checked_add(1).ok_or_else(|| {
                        ProtocolError::serialization("too many MessagePack arguments")
                    })?;
            }
        }
        Ok(())
    }

    /// Appends a pre-encoded raw JSON argument slice (when the protocol is JSON).
    pub fn with_raw_json_argument(&mut self, raw_json: &[u8]) -> Result<(), ProtocolError> {
        if self.protocol != HubProtocolKind::Json {
            return Err(ProtocolError::serialization(
                "raw JSON arguments require HubProtocolKind::Json",
            ));
        }
        if !self.arguments.is_empty() {
            self.arguments.push(b',');
        }
        self.arguments.extend_from_slice(raw_json);
        Ok(())
    }

    /// Appends a pre-encoded raw MessagePack argument byte slice (when the protocol is MessagePack).
    #[cfg(feature = "messagepack")]
    pub fn with_raw_msgpack_argument(&mut self, raw_msgpack: &[u8]) -> Result<(), ProtocolError> {
        if self.protocol != HubProtocolKind::MessagePack {
            return Err(ProtocolError::serialization(
                "raw MessagePack arguments require HubProtocolKind::MessagePack",
            ));
        }
        self.msgpack_arguments.extend_from_slice(raw_msgpack);
        self.msgpack_argument_count = self
            .msgpack_argument_count
            .checked_add(1)
            .ok_or_else(|| ProtocolError::serialization("too many MessagePack arguments"))?;
        Ok(())
    }

    /// Sets the message headers (none when `headers` is empty).
    pub fn with_headers(&mut self, headers: BTreeMap<String, String>) -> &mut Self {
        self.headers = (!headers.is_empty()).then_some(headers);
        self
    }

    /// The message headers, if any.
    pub fn headers(&self) -> &Option<BTreeMap<String, String>> {
        &self.headers
    }

    /// Sets the invocation identifier.
    pub fn with_invocation_id(&mut self, invocation_id: impl ToString) -> &mut Self {
        self.invocation_id = Some(invocation_id.to_string());
        self
    }

    /// Sets client-to-server upload stream identifiers (omitted when empty).
    pub fn with_streams(&mut self, stream_ids: Vec<String>) -> &mut Self {
        if !stream_ids.is_empty() {
            self.stream_ids = Some(stream_ids);
        }
        self
    }

    /// The hub protocol the arguments are encoded in.
    pub fn protocol(&self) -> HubProtocolKind {
        self.protocol
    }

    /// The SignalR message type (`Invocation` or `StreamInvocation`).
    pub fn message_type(&self) -> MessageType {
        self.r#type
    }

    /// The invocation identifier, if present.
    pub fn invocation_id(&self) -> Option<&str> {
        self.invocation_id.as_deref()
    }

    /// The target method name.
    pub fn target(&self) -> &str {
        &self.target
    }

    /// How many MessagePack arguments there are, and their concatenated encodings.
    #[cfg(feature = "messagepack")]
    pub fn msgpack_arguments(&self) -> (u32, &[u8]) {
        (self.msgpack_argument_count, &self.msgpack_arguments)
    }

    /// The stream identifiers, if any.
    pub fn stream_ids(&self) -> &[String] {
        self.stream_ids.as_deref().unwrap_or_default()
    }

    /// Writes the JSON record (with its `0x1E` separator) in SignalR's canonical member order:
    /// `type`, `headers`, `invocationId`, `target`, `arguments`, `streamIds`.
    pub fn json_record(&self) -> Result<Vec<u8>, serde_json::Error> {
        let mut record = Vec::with_capacity(
            self.arguments.len()
                + self.target.len()
                + self.invocation_id.as_ref().map_or(0, String::len)
                + 64,
        );
        record.extend_from_slice(b"{\"type\":");
        serde_json::to_writer(&mut record, &self.r#type)?;
        if let Some(headers) = &self.headers {
            record.extend_from_slice(b",\"headers\":");
            serde_json::to_writer(&mut record, headers)?;
        }
        if let Some(invocation_id) = &self.invocation_id {
            record.extend_from_slice(b",\"invocationId\":");
            serde_json::to_writer(&mut record, invocation_id)?;
        }
        record.extend_from_slice(b",\"target\":");
        serde_json::to_writer(&mut record, &self.target)?;
        record.extend_from_slice(b",\"arguments\":[");
        record.extend_from_slice(&self.arguments);
        record.push(b']');
        if let Some(stream_ids) = &self.stream_ids {
            record.extend_from_slice(b",\"streamIds\":");
            serde_json::to_writer(&mut record, stream_ids)?;
        }
        record.extend_from_slice(b"}\x1e");
        Ok(record)
    }
}

/// Indicates a previous `Invocation` or `StreamInvocation` has completed.
///
/// Contains an error if the invocation concluded with an error, or a result for non-void
/// invocations. Neither is present for void completions or normal stream termination.
#[derive(Debug, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct Completion<R> {
    r#type: MessageType,
    #[serde(skip_serializing_if = "Option::is_none")]
    headers: Option<BTreeMap<String, String>>,
    invocation_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    result: Option<R>,
    #[serde(skip_serializing_if = "Option::is_none")]
    error: Option<String>,
}

impl<R> Completion<R> {
    /// Creates a result completion for `invocation_id`.
    pub fn create_result(invocation_id: String, data: R) -> Self {
        Completion {
            r#type: MessageType::Completion,
            invocation_id,
            result: Some(data),
            error: None,
            headers: None,
        }
    }

    /// Attaches optional headers (empty maps are omitted on the wire).
    pub fn with_headers(mut self, headers: Option<BTreeMap<String, String>>) -> Self {
        self.headers = headers.filter(|h| !h.is_empty());
        self
    }
}

impl Completion<()> {
    /// Creates a void completion (neither result nor error).
    pub fn create_void(invocation_id: String) -> Self {
        Completion {
            r#type: MessageType::Completion,
            invocation_id,
            result: None,
            error: None,
            headers: None,
        }
    }

    /// Creates an error completion carrying `message`.
    pub fn create_error(invocation_id: String, message: String) -> Self {
        Completion {
            r#type: MessageType::Completion,
            invocation_id,
            result: None,
            error: Some(message),
            headers: None,
        }
    }
}

/// One item of a stream (`invocationId` is the stream id).
#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct StreamItem<'a, T> {
    r#type: MessageType,
    #[serde(skip_serializing_if = "Option::is_none")]
    headers: Option<&'a BTreeMap<String, String>>,
    invocation_id: &'a str,
    item: &'a T,
}

impl<'a, T> StreamItem<'a, T> {
    /// Creates a stream item without headers.
    pub fn new(stream_id: &'a str, item: &'a T) -> Self {
        Self {
            r#type: MessageType::StreamItem,
            headers: None,
            invocation_id: stream_id,
            item,
        }
    }

    /// Attaches optional headers (empty maps are omitted on the wire).
    pub fn with_headers(mut self, headers: Option<&'a BTreeMap<String, String>>) -> Self {
        self.headers = headers.filter(|h| !h.is_empty());
        self
    }
}

/// Requests cancellation of a streaming invocation that the caller no longer consumes.
#[derive(Debug, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct CancelInvocation {
    r#type: MessageType,
    #[serde(skip_serializing_if = "Option::is_none")]
    headers: Option<BTreeMap<String, String>>,
    invocation_id: String,
}

impl CancelInvocation {
    /// Creates a cancel invocation message without headers.
    pub fn new(invocation_id: String) -> Self {
        Self {
            r#type: MessageType::CancelInvocation,
            headers: None,
            invocation_id,
        }
    }

    /// Attaches optional headers (empty maps are omitted on the wire).
    pub fn with_headers(mut self, headers: Option<BTreeMap<String, String>>) -> Self {
        self.headers = headers.filter(|h| !h.is_empty());
        self
    }
}

fn is_false(value: &bool) -> bool {
    !*value
}

/// A SignalR Close message (`type: 7`) with optional error text and reconnect permission.
#[derive(Debug, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct Close<'a> {
    r#type: MessageType,
    #[serde(skip_serializing_if = "Option::is_none")]
    error: Option<&'a str>,
    #[serde(skip_serializing_if = "is_false")]
    allow_reconnect: bool,
}

impl<'a> Close<'a> {
    /// Creates a Close message.
    pub fn new(error: Option<&'a str>, allow_reconnect: bool) -> Self {
        Self {
            r#type: MessageType::Close,
            error,
            allow_reconnect,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{CancelInvocation, Close};
    use crate::messages::MessageParser;

    #[test]
    fn cancel_invocation_uses_the_signalr_json_wire_shape() {
        let encoded = MessageParser::to_json(&CancelInvocation::new("stream_42".to_string()))
            .expect("cancel invocation should serialize");

        assert_eq!(
            encoded,
            "{\"type\":5,\"invocationId\":\"stream_42\"}\u{001e}"
        );
    }

    #[test]
    fn close_uses_the_signalr_json_wire_shape() {
        assert_eq!(
            MessageParser::to_json(&Close::new(None, false)).unwrap(),
            "{\"type\":7}\u{001e}"
        );
        assert_eq!(
            MessageParser::to_json(&Close::new(Some("Error!"), false)).unwrap(),
            "{\"type\":7,\"error\":\"Error!\"}\u{001e}"
        );
        assert_eq!(
            MessageParser::to_json(&Close::new(Some(""), false)).unwrap(),
            "{\"type\":7,\"error\":\"\"}\u{001e}"
        );
        assert_eq!(
            MessageParser::to_json(&Close::new(None, true)).unwrap(),
            "{\"type\":7,\"allowReconnect\":true}\u{001e}"
        );
        assert_eq!(
            MessageParser::to_json(&Close::new(Some("Error!"), true)).unwrap(),
            "{\"type\":7,\"error\":\"Error!\",\"allowReconnect\":true}\u{001e}"
        );
    }
}
