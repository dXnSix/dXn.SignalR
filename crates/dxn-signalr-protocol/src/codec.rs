//! Bidirectional SignalR hub-protocol codec for JSON and MessagePack.
//!
//! Each inbound record is decoded in a single pass into an [`InboundMessage`] that borrows its
//! strings and undecoded payloads from the frame; payloads (results, stream items, or invocation
//! arguments) are deserialized lazily into the concrete type requested by the consumer.

use std::{borrow::Cow, collections::BTreeMap};

use bytes::Bytes;
use serde::{de::DeserializeOwned, Deserialize, Deserializer, Serialize};
use serde_json::value::RawValue;

use crate::{
    error::ProtocolError,
    hub_protocol::HubProtocolKind,
    invoke::{CancelInvocation, Close, Completion, Invocation, StreamItem},
    messages::{MessageParser, RECORD_SEPARATOR},
    negotiate::MessageType,
    stateful::{Ack, Sequence},
};

/// The member of a JSON record that holds its payload when recognized via the compact fast path.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum JsonMember {
    /// A stream item's `item`.
    Item,
    /// A completion's `result`.
    Result,
}

/// An undecoded payload borrowed from a frame.
#[derive(Clone, Copy, Debug)]
pub enum Payload<'a> {
    /// A JSON value located by the envelope decode.
    Json(&'a RawValue),
    /// The payload member of a whole JSON record, decoded together with the record's other
    /// members in one pass.
    JsonMember {
        /// The complete JSON record string.
        record: &'a str,
        /// Which member holds the payload.
        member: JsonMember,
    },
    /// Raw MessagePack value bytes.
    #[cfg(feature = "messagepack")]
    MessagePack(&'a [u8]),
}

#[derive(Deserialize)]
#[serde(bound = "T: DeserializeOwned")]
struct ItemMember<T> {
    item: T,
}

#[derive(Deserialize)]
#[serde(bound = "T: DeserializeOwned")]
struct ResultMember<T> {
    #[serde(default)]
    error: Option<String>,
    result: Option<T>,
}

#[derive(Deserialize)]
struct ErrorMember {
    #[serde(default)]
    error: Option<String>,
}

fn json_decode_error<T>(error: serde_json::Error) -> ProtocolError {
    ProtocolError::serialization(format!(
        "cannot decode the payload into {}: {error}",
        std::any::type_name::<T>()
    ))
}

fn retry_case_insensitive<T: DeserializeOwned>(json: &str, member: Option<&str>) -> Option<T> {
    let value: serde_json::Value = serde_json::from_str(json).ok()?;
    let value = match member {
        Some(member) => value
            .get(member)
            .cloned()
            .unwrap_or(serde_json::Value::Null),
        None => value,
    };
    crate::case_insensitive::decode(value).ok()
}

impl<'a> Payload<'a> {
    /// Deserializes the payload into `T`; a type mismatch returns [`ProtocolError::Serialization`].
    /// A JSON payload whose object keys differ from `T`'s only in case decodes on a second pass.
    pub fn decode<T: DeserializeOwned>(self) -> Result<T, ProtocolError> {
        match self {
            Payload::Json(raw) => serde_json::from_str(raw.get())
                .or_else(|exact| retry_case_insensitive(raw.get(), None).ok_or(exact))
                .map_err(json_decode_error::<T>),
            Payload::JsonMember {
                record,
                member: JsonMember::Item,
            } => serde_json::from_str::<ItemMember<T>>(record)
                .map(|member| member.item)
                .or_else(|exact| retry_case_insensitive(record, Some("item")).ok_or(exact))
                .map_err(json_decode_error::<T>),
            Payload::JsonMember {
                record,
                member: JsonMember::Result,
            } => match serde_json::from_str::<ResultMember<T>>(record) {
                Ok(ResultMember {
                    error: Some(error), ..
                }) => Err(ProtocolError::hub(error)),
                Ok(ResultMember {
                    result: Some(result),
                    ..
                }) => Ok(result),
                Ok(ResultMember { result: None, .. }) => {
                    serde_json::from_str("null").map_err(json_decode_error::<T>)
                }
                Err(exact) => retry_case_insensitive(record, Some("result"))
                    .ok_or_else(|| json_decode_error::<T>(exact)),
            },
            #[cfg(feature = "messagepack")]
            Payload::MessagePack(bytes) => crate::msgpack::decode_payload(bytes),
        }
    }

    /// The server's error of a result completion recognized in the compact shape, if present.
    pub fn server_error(self) -> Option<String> {
        match self {
            Payload::JsonMember {
                record,
                member: JsonMember::Result,
            } => serde_json::from_str::<ErrorMember>(record)
                .ok()
                .and_then(|member| member.error),
            _ => None,
        }
    }

    /// Returns the raw JSON text if this payload is a JSON `RawValue` (or extracts it from a
    /// compact `JsonMember` record).
    pub fn as_raw_json(self) -> Option<Cow<'a, str>> {
        match self {
            Payload::Json(raw) => Some(Cow::Borrowed(raw.get())),
            Payload::JsonMember { record, member } => {
                #[derive(Deserialize)]
                struct RawItem<'b> {
                    #[serde(borrow)]
                    item: &'b RawValue,
                }
                #[derive(Deserialize)]
                struct RawResult<'b> {
                    #[serde(borrow)]
                    result: &'b RawValue,
                }
                match member {
                    JsonMember::Item => serde_json::from_str::<RawItem<'a>>(record)
                        .ok()
                        .map(|r| Cow::Borrowed(r.item.get())),
                    JsonMember::Result => serde_json::from_str::<RawResult<'a>>(record)
                        .ok()
                        .map(|r| Cow::Borrowed(r.result.get())),
                }
            }
            #[cfg(feature = "messagepack")]
            Payload::MessagePack(_) => None,
        }
    }

    /// Returns the raw MessagePack bytes if this payload is MessagePack.
    #[cfg(feature = "messagepack")]
    pub fn as_raw_msgpack(self) -> Option<&'a [u8]> {
        match self {
            Payload::MessagePack(bytes) => Some(bytes),
            _ => None,
        }
    }

    /// Converts this borrowed payload into an [`OwnedPayload`] that can outlive the frame.
    pub fn into_owned(self) -> OwnedPayload {
        match self {
            Payload::Json(raw) => OwnedPayload::Json(raw.to_owned()),
            Payload::JsonMember { record, member } => OwnedPayload::JsonMember {
                record: record.to_owned(),
                member,
            },
            #[cfg(feature = "messagepack")]
            Payload::MessagePack(bytes) => OwnedPayload::MessagePack(bytes.to_vec()),
        }
    }
}

/// An undecoded payload owned by a callback context, hub invocation, or server action.
#[derive(Clone, Debug)]
pub enum OwnedPayload {
    /// Owned raw JSON value.
    Json(Box<RawValue>),
    /// Owned complete JSON record with its payload member selector.
    JsonMember {
        /// Complete JSON record text.
        record: String,
        /// Which member holds the payload.
        member: JsonMember,
    },
    /// Owned raw MessagePack bytes.
    #[cfg(feature = "messagepack")]
    MessagePack(Vec<u8>),
}

impl OwnedPayload {
    /// Borrows this owned payload as a [`Payload`].
    pub fn as_payload(&self) -> Payload<'_> {
        match self {
            OwnedPayload::Json(raw) => Payload::Json(raw),
            OwnedPayload::JsonMember { record, member } => Payload::JsonMember {
                record,
                member: *member,
            },
            #[cfg(feature = "messagepack")]
            OwnedPayload::MessagePack(bytes) => Payload::MessagePack(bytes),
        }
    }

    /// Decodes the payload into `T`.
    pub fn decode<T: DeserializeOwned>(&self) -> Result<T, ProtocolError> {
        self.as_payload().decode()
    }
}

/// How an invocation or stream completed (borrowed from the inbound frame).
#[derive(Debug)]
pub enum CompletionOutcome<'a> {
    /// A result payload to decode into the expected type.
    Result(Payload<'a>),
    /// A void method, or a stream that ended normally.
    Void,
    /// The remote error message.
    Error(Cow<'a, str>),
}

impl CompletionOutcome<'_> {
    /// Converts this outcome into an [`OwnedCompletionOutcome`].
    pub fn into_owned(self) -> OwnedCompletionOutcome {
        match self {
            CompletionOutcome::Result(payload) => {
                OwnedCompletionOutcome::Result(payload.into_owned())
            }
            CompletionOutcome::Void => OwnedCompletionOutcome::Void,
            CompletionOutcome::Error(error) => OwnedCompletionOutcome::Error(error.into_owned()),
        }
    }
}

/// Owned completion outcome (for async client-result resolution and server state machines).
#[derive(Clone, Debug)]
pub enum OwnedCompletionOutcome {
    /// A result payload to decode into the expected type.
    Result(OwnedPayload),
    /// A void completion.
    Void,
    /// The remote error message.
    Error(String),
}

impl OwnedCompletionOutcome {
    /// Borrows this outcome as a [`CompletionOutcome`].
    pub fn as_outcome(&self) -> CompletionOutcome<'_> {
        match self {
            OwnedCompletionOutcome::Result(payload) => {
                CompletionOutcome::Result(payload.as_payload())
            }
            OwnedCompletionOutcome::Void => CompletionOutcome::Void,
            OwnedCompletionOutcome::Error(error) => CompletionOutcome::Error(Cow::Borrowed(error)),
        }
    }
}

/// An inbound `Invocation` (type `1`).
#[derive(Debug)]
pub struct InboundInvocation<'a> {
    /// Optional invocation identifier (present when a result is expected).
    pub invocation_id: Option<Cow<'a, str>>,
    /// Target method name.
    pub target: Cow<'a, str>,
    /// Positional invocation arguments (undecoded).
    pub arguments: Vec<Payload<'a>>,
    /// Optional message headers.
    pub headers: Option<BTreeMap<String, String>>,
    /// Optional upload stream identifiers.
    pub stream_ids: Vec<Cow<'a, str>>,
}

/// An inbound `StreamInvocation` (type `4`).
#[derive(Debug)]
pub struct InboundStreamInvocation<'a> {
    /// Invocation identifier for the stream.
    pub invocation_id: Cow<'a, str>,
    /// Target streaming method name.
    pub target: Cow<'a, str>,
    /// Positional invocation arguments (undecoded).
    pub arguments: Vec<Payload<'a>>,
    /// Optional message headers.
    pub headers: Option<BTreeMap<String, String>>,
    /// Optional upload stream identifiers.
    pub stream_ids: Vec<Cow<'a, str>>,
}

/// One inbound SignalR hub message, decoded in a single pass.
#[derive(Debug)]
pub enum InboundMessage<'a> {
    /// Type `1`: method invocation.
    Invocation(InboundInvocation<'a>),
    /// Type `2`: stream item.
    StreamItem {
        /// Invocation or stream identifier.
        invocation_id: Cow<'a, str>,
        /// Undecoded stream item payload.
        item: Payload<'a>,
        /// Optional message headers.
        headers: Option<BTreeMap<String, String>>,
    },
    /// Type `3`: completion.
    Completion {
        /// Invocation or stream identifier.
        invocation_id: Cow<'a, str>,
        /// Result, void, or error outcome.
        outcome: CompletionOutcome<'a>,
        /// Optional message headers.
        headers: Option<BTreeMap<String, String>>,
    },
    /// Type `4`: server-streaming invocation request.
    StreamInvocation(InboundStreamInvocation<'a>),
    /// Type `5`: cancellation request for an active streaming invocation.
    CancelInvocation {
        /// Invocation identifier to cancel.
        invocation_id: Cow<'a, str>,
        /// Optional message headers.
        headers: Option<BTreeMap<String, String>>,
    },
    /// Type `6`: keep-alive ping.
    Ping,
    /// Type `7`: close message.
    Close {
        /// Optional close error text.
        error: Option<Cow<'a, str>>,
        /// Whether the peer permits reconnection.
        allow_reconnect: bool,
    },
    /// Type `8`: stateful reconnect acknowledgement.
    Ack {
        /// Cumulative acknowledged sequence number.
        sequence_id: u64,
    },
    /// Type `9`: stateful reconnect starting sequence number.
    Sequence {
        /// Starting sequence number of the subsequent replay.
        sequence_id: u64,
    },
    /// An unknown numeric message type code (silently ignored for forward compatibility).
    Other(u8),
}

impl InboundMessage<'_> {
    /// The SignalR [`MessageType`] of this inbound message.
    pub fn message_type(&self) -> MessageType {
        match self {
            InboundMessage::Invocation(_) => MessageType::Invocation,
            InboundMessage::StreamItem { .. } => MessageType::StreamItem,
            InboundMessage::Completion { .. } => MessageType::Completion,
            InboundMessage::StreamInvocation(_) => MessageType::StreamInvocation,
            InboundMessage::CancelInvocation { .. } => MessageType::CancelInvocation,
            InboundMessage::Ping => MessageType::Ping,
            InboundMessage::Close { .. } => MessageType::Close,
            InboundMessage::Ack { .. } => MessageType::Ack,
            InboundMessage::Sequence { .. } => MessageType::Sequence,
            InboundMessage::Other(_) => MessageType::Other,
        }
    }
}

/// Converts a numeric SignalR type code to [`MessageType`].
pub fn message_type(code: u64) -> MessageType {
    match code {
        1 => MessageType::Invocation,
        2 => MessageType::StreamItem,
        3 => MessageType::Completion,
        4 => MessageType::StreamInvocation,
        5 => MessageType::CancelInvocation,
        6 => MessageType::Ping,
        7 => MessageType::Close,
        8 => MessageType::Ack,
        9 => MessageType::Sequence,
        _ => MessageType::Other,
    }
}

fn malformed(message_type: MessageType, field: &str) -> ProtocolError {
    ProtocolError::protocol(format!("the {message_type:?} message has no valid {field}"))
}

// ── JSON ────────────────────────────────────────────────────────────────

/// Splits a JSON text frame into its non-empty records without copying.
pub fn json_records(frame: &str) -> impl Iterator<Item = &str> {
    frame
        .split(RECORD_SEPARATOR)
        .filter(|record| !record.is_empty())
}

/// Deserializes a field that may be `null` as `Some(raw)` (absent stays `None`).
fn present<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Option<&'de RawValue>, D::Error> {
    <&RawValue>::deserialize(deserializer).map(Some)
}

/// Deserializes an optional string, borrowing it from the record unless it contains escapes.
fn borrowed<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Option<Cow<'de, str>>, D::Error> {
    #[derive(Deserialize)]
    struct Borrowed<'a>(#[serde(borrow)] Cow<'a, str>);
    Option::<Borrowed<'de>>::deserialize(deserializer).map(|value| value.map(|value| value.0))
}

/// Deserializes an optional array of borrowed strings (rejecting null elements).
fn borrowed_vec<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<Vec<Cow<'de, str>>>, D::Error> {
    #[derive(Deserialize)]
    struct Borrowed<'a>(#[serde(borrow)] Cow<'a, str>);
    let items: Option<Vec<Borrowed<'de>>> = Option::deserialize(deserializer)?;
    Ok(items.map(|v| v.into_iter().map(|b| b.0).collect()))
}

/// Distinguishes `sequenceId: null` (present, invalid for Ack/Sequence) from absent `sequenceId`,
/// while letting serde catch duplicate `"sequenceId"` keys.
fn sequence_id_field<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<Option<u64>>, D::Error> {
    Option::<u64>::deserialize(deserializer).map(Some)
}

/// Every field a JSON SignalR hub message can carry; payloads stay raw.
#[derive(Deserialize)]
struct JsonEnvelope<'a> {
    #[serde(rename = "type")]
    kind: u64,
    #[serde(
        borrow,
        default,
        rename = "invocationId",
        deserialize_with = "borrowed"
    )]
    invocation_id: Option<Cow<'a, str>>,
    #[serde(borrow, default, deserialize_with = "borrowed")]
    target: Option<Cow<'a, str>>,
    #[serde(borrow, default)]
    arguments: Option<Vec<&'a RawValue>>,
    #[serde(borrow, default, deserialize_with = "present")]
    item: Option<&'a RawValue>,
    #[serde(borrow, default, deserialize_with = "present")]
    result: Option<&'a RawValue>,
    #[serde(borrow, default, deserialize_with = "borrowed")]
    error: Option<Cow<'a, str>>,
    #[serde(default, rename = "allowReconnect")]
    allow_reconnect: Option<bool>,
    #[serde(default)]
    headers: Option<BTreeMap<String, String>>,
    #[serde(
        borrow,
        default,
        rename = "streamIds",
        deserialize_with = "borrowed_vec"
    )]
    stream_ids: Option<Vec<Cow<'a, str>>>,
    #[serde(default, rename = "sequenceId", deserialize_with = "sequence_id_field")]
    sequence_id: Option<Option<u64>>,
}

/// Recognizes the compact shape ASP.NET Core writes for stream items and result completions,
/// `{"type":2,"invocationId":"<id>","item":<payload>}` and
/// `{"type":3,"invocationId":"<id>","result":<payload>}`, from the record's prefix alone.
///
/// Any other shape (headers, errors, escaped ids, duplicate top-level keys, truncated records)
/// falls through to the general [`JsonEnvelope`] decode.
fn decode_json_compact(record: &str) -> Option<InboundMessage<'_>> {
    if !record.ends_with('}') {
        return None;
    }
    let rest = record.strip_prefix("{\"type\":")?;
    let kind = rest.as_bytes().first().copied()?;
    let rest = rest.get(1..)?.strip_prefix(",\"invocationId\":\"")?;
    let end = rest.find('"')?;
    let invocation_id = rest.get(..end)?;
    if invocation_id.contains('\\') {
        return None;
    }
    let rest = rest.get(end..)?;
    let (member_rest, is_item) = match kind {
        b'2' => (rest.strip_prefix("\",\"item\":")?, true),
        b'3' => (rest.strip_prefix("\",\"result\":")?, false),
        _ => return None,
    };
    // Fall back to the full envelope parser if any envelope property name appears in the tail,
    // ensuring duplicate properties, headers, and mutually exclusive error+result are always
    // validated by serde.
    if member_rest.contains("\"type\":")
        || member_rest.contains("\"invocationId\":")
        || member_rest.contains("\"headers\":")
        || member_rest.contains("\"error\":")
        || member_rest.contains("\"item\":")
        || member_rest.contains("\"result\":")
    {
        return None;
    }
    if is_item {
        Some(InboundMessage::StreamItem {
            invocation_id: Cow::Borrowed(invocation_id),
            item: Payload::JsonMember {
                record,
                member: JsonMember::Item,
            },
            headers: None,
        })
    } else {
        Some(InboundMessage::Completion {
            invocation_id: Cow::Borrowed(invocation_id),
            outcome: CompletionOutcome::Result(Payload::JsonMember {
                record,
                member: JsonMember::Result,
            }),
            headers: None,
        })
    }
}

/// Decodes one JSON hub message record (without its `0x1E` record separator) in a single pass.
pub fn decode_json(record: &str) -> Result<InboundMessage<'_>, ProtocolError> {
    if !record.trim_start().starts_with('{') {
        return Err(ProtocolError::protocol(
            "cannot parse the message: expected a JSON object",
        ));
    }
    if let Some(message) = decode_json_compact(record) {
        return Ok(message);
    }
    let envelope: JsonEnvelope<'_> = match serde_json::from_str(record) {
        Ok(envelope) => envelope,
        Err(error) => {
            let error_text = error.to_string();
            // Duplicate properties must always be rejected (even on Close messages).
            if error_text.contains("duplicate field") {
                return Err(ProtocolError::protocol(format!(
                    "duplicate property in message: {error_text}"
                )));
            }
            // A malformed Close (e.g., mistyped error/allowReconnect) still closes without
            // reconnect permission, matching the official SignalR clients.
            #[derive(Deserialize)]
            struct Kind {
                #[serde(rename = "type")]
                kind: u64,
            }
            if let Ok(Kind { kind: 7 }) = serde_json::from_str::<Kind>(record) {
                return Ok(InboundMessage::Close {
                    error: None,
                    allow_reconnect: false,
                });
            }
            return Err(ProtocolError::protocol(format!(
                "cannot parse the message: {error_text}"
            )));
        }
    };
    let headers = envelope.headers.filter(|h| !h.is_empty());
    let stream_ids = envelope.stream_ids.unwrap_or_default();
    let msg_type = message_type(envelope.kind);
    Ok(match msg_type {
        MessageType::Invocation => InboundMessage::Invocation(InboundInvocation {
            invocation_id: envelope.invocation_id,
            target: envelope
                .target
                .ok_or_else(|| malformed(msg_type, "target"))?,
            arguments: envelope
                .arguments
                .ok_or_else(|| malformed(msg_type, "arguments"))?
                .into_iter()
                .map(Payload::Json)
                .collect(),
            headers,
            stream_ids,
        }),
        MessageType::StreamItem => InboundMessage::StreamItem {
            invocation_id: envelope
                .invocation_id
                .ok_or_else(|| malformed(msg_type, "invocation id"))?,
            item: Payload::Json(envelope.item.ok_or_else(|| malformed(msg_type, "item"))?),
            headers,
        },
        MessageType::Completion => {
            let invocation_id = envelope
                .invocation_id
                .ok_or_else(|| malformed(msg_type, "invocation id"))?;
            let outcome = match (envelope.error, envelope.result) {
                (Some(_), Some(_)) => {
                    return Err(ProtocolError::protocol(
                        "The 'error' and 'result' properties are mutually exclusive.",
                    ));
                }
                (Some(error), None) => CompletionOutcome::Error(error),
                (None, Some(result)) => CompletionOutcome::Result(Payload::Json(result)),
                (None, None) => CompletionOutcome::Void,
            };
            InboundMessage::Completion {
                invocation_id,
                outcome,
                headers,
            }
        }
        MessageType::StreamInvocation => {
            let target = envelope
                .target
                .ok_or_else(|| malformed(msg_type, "target"))?;
            let invocation_id = envelope
                .invocation_id
                .ok_or_else(|| malformed(msg_type, "invocation id"))?;
            let arguments = envelope
                .arguments
                .ok_or_else(|| malformed(msg_type, "arguments"))?
                .into_iter()
                .map(Payload::Json)
                .collect();
            InboundMessage::StreamInvocation(InboundStreamInvocation {
                invocation_id,
                target,
                arguments,
                headers,
                stream_ids,
            })
        }
        MessageType::CancelInvocation => InboundMessage::CancelInvocation {
            invocation_id: envelope
                .invocation_id
                .ok_or_else(|| malformed(msg_type, "invocation id"))?,
            headers,
        },
        MessageType::Ping => InboundMessage::Ping,
        MessageType::Close => InboundMessage::Close {
            error: envelope.error,
            allow_reconnect: envelope.allow_reconnect.unwrap_or(false),
        },
        MessageType::Ack => {
            let sequence_id = envelope
                .sequence_id
                .flatten()
                .ok_or_else(|| malformed(msg_type, "sequenceId"))?;
            InboundMessage::Ack { sequence_id }
        }
        MessageType::Sequence => {
            let sequence_id = envelope
                .sequence_id
                .flatten()
                .ok_or_else(|| malformed(msg_type, "sequenceId"))?;
            InboundMessage::Sequence { sequence_id }
        }
        MessageType::Other => InboundMessage::Other(u8::try_from(envelope.kind).unwrap_or(255)),
    })
}

// ── MessagePack ─────────────────────────────────────────────────────────

/// Splits a binary frame into its varint-prefixed MessagePack messages without copying.
#[cfg(feature = "messagepack")]
pub fn messagepack_records(frame: &[u8]) -> MessagePackRecords<'_> {
    MessagePackRecords { rest: frame }
}

/// Iterator over varint-prefixed binary records in a frame.
#[cfg(feature = "messagepack")]
pub struct MessagePackRecords<'a> {
    rest: &'a [u8],
}

#[cfg(feature = "messagepack")]
impl<'a> Iterator for MessagePackRecords<'a> {
    type Item = Result<&'a [u8], ProtocolError>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.rest.is_empty() {
            return None;
        }
        let record = crate::framing::decode_varint(self.rest).and_then(|(length, prefix)| {
            let end = prefix
                .checked_add(length)
                .filter(|end| *end <= self.rest.len())
                .ok_or_else(|| {
                    ProtocolError::protocol("the frame ends inside a MessagePack message")
                })?;
            let record = self.rest.get(prefix..end).unwrap_or_default();
            self.rest = self.rest.get(end..).unwrap_or_default();
            Ok(record)
        });
        if record.is_err() {
            self.rest = &[];
        }
        Some(record)
    }
}

/// A zero-copy MessagePack reader over one message.
#[cfg(feature = "messagepack")]
struct Reader<'a> {
    data: &'a [u8],
    position: usize,
}

#[cfg(feature = "messagepack")]
impl<'a> Reader<'a> {
    fn new(data: &'a [u8]) -> Self {
        Self { data, position: 0 }
    }

    fn truncated() -> ProtocolError {
        ProtocolError::protocol("the MessagePack message is truncated")
    }

    fn take(&mut self, count: usize) -> Result<&'a [u8], ProtocolError> {
        let end = self
            .position
            .checked_add(count)
            .filter(|end| *end <= self.data.len())
            .ok_or_else(Self::truncated)?;
        let bytes = self
            .data
            .get(self.position..end)
            .ok_or_else(Self::truncated)?;
        self.position = end;
        Ok(bytes)
    }

    fn byte(&mut self) -> Result<u8, ProtocolError> {
        self.take(1)
            .map(|bytes| bytes.first().copied().unwrap_or_default())
    }

    fn peek(&self) -> Result<u8, ProtocolError> {
        self.data
            .get(self.position)
            .copied()
            .ok_or_else(Self::truncated)
    }

    fn big_endian(&mut self, count: usize) -> Result<u64, ProtocolError> {
        Ok(self
            .take(count)?
            .iter()
            .fold(0u64, |value, byte| (value << 8) | u64::from(*byte)))
    }

    fn remaining(&self) -> usize {
        self.data.len().saturating_sub(self.position)
    }

    fn array_len(&mut self) -> Result<usize, ProtocolError> {
        let length = match self.byte()? {
            marker @ 0x90..=0x9f => u64::from(marker & 0x0f),
            0xdc => self.big_endian(2)?,
            0xdd => self.big_endian(4)?,
            _ => {
                return Err(ProtocolError::protocol(
                    "the MessagePack message is not an array",
                ))
            }
        };
        usize::try_from(length).map_err(|_| Self::truncated())
    }

    fn map_len(&mut self) -> Result<usize, ProtocolError> {
        let length = match self.byte()? {
            marker @ 0x80..=0x8f => u64::from(marker & 0x0f),
            0xde => self.big_endian(2)?,
            0xdf => self.big_endian(4)?,
            _ => {
                return Err(ProtocolError::protocol(
                    "Reading map length for 'headers' failed.",
                ))
            }
        };
        usize::try_from(length).map_err(|_| Self::truncated())
    }

    fn headers(&mut self) -> Result<Option<BTreeMap<String, String>>, ProtocolError> {
        let count = self.map_len()?;
        if count == 0 {
            return Ok(None);
        }
        // Each map entry takes at least 2 bytes.
        if count > self.remaining() / 2 {
            return Err(Self::truncated());
        }
        let mut map = BTreeMap::new();
        for _ in 0..count {
            let key = self.str()?;
            if key.is_empty() {
                return Err(ProtocolError::protocol("Null or empty key in header."));
            }
            let value = self.str()?;
            if value.is_empty() {
                return Err(ProtocolError::protocol("Null or empty value in header."));
            }
            map.insert(key.to_string(), value.to_string());
        }
        Ok(Some(map))
    }

    fn uint(&mut self) -> Result<u64, ProtocolError> {
        let marker = self.byte()?;
        match marker {
            0x00..=0x7f => Ok(u64::from(marker)),
            0xcc => self.big_endian(1),
            0xcd => self.big_endian(2),
            0xce => self.big_endian(4),
            0xcf => self.big_endian(8),
            0xd0..=0xd3 => {
                let width = 1usize << (marker - 0xd0);
                let raw = self.big_endian(width)?;
                let sign_bit = 1u64 << (width * 8 - 1);
                if raw & sign_bit == 0 {
                    Ok(raw)
                } else {
                    Err(ProtocolError::protocol("a MessagePack integer is negative"))
                }
            }
            _ => Err(ProtocolError::protocol(
                "a MessagePack integer was expected",
            )),
        }
    }

    fn str_or_nil(&mut self) -> Result<Option<&'a str>, ProtocolError> {
        if self.peek()? == 0xc0 {
            self.position += 1;
            return Ok(None);
        }
        self.str().map(Some)
    }

    fn str(&mut self) -> Result<&'a str, ProtocolError> {
        let length = match self.byte()? {
            marker @ 0xa0..=0xbf => u64::from(marker & 0x1f),
            0xd9 => self.big_endian(1)?,
            0xda => self.big_endian(2)?,
            0xdb => self.big_endian(4)?,
            _ => return Err(ProtocolError::protocol("a MessagePack string was expected")),
        };
        let length = usize::try_from(length).map_err(|_| Self::truncated())?;
        std::str::from_utf8(self.take(length)?)
            .map_err(|_| ProtocolError::protocol("a MessagePack string is not UTF-8"))
    }

    fn non_empty_str(&mut self, field: &str) -> Result<&'a str, ProtocolError> {
        let value = self.str()?;
        if value.is_empty() {
            return Err(ProtocolError::protocol(format!(
                "Null or empty {field} received."
            )));
        }
        Ok(value)
    }

    fn stream_ids(&mut self) -> Result<Vec<Cow<'a, str>>, ProtocolError> {
        let count = self.array_len()?;
        let mut ids = Vec::with_capacity(count.min(self.remaining()));
        for _ in 0..count {
            let id = self.non_empty_str("value in streamIds")?;
            ids.push(Cow::Borrowed(id));
        }
        Ok(ids)
    }

    fn bool_or_default(&mut self) -> Result<bool, ProtocolError> {
        match self.byte()? {
            0xc3 => Ok(true),
            0xc2 | 0xc0 => Ok(false),
            _ => Err(ProtocolError::protocol(
                "a MessagePack boolean was expected",
            )),
        }
    }

    /// Skips one complete value iteratively (bounded stack even for 100k+ nested arrays).
    fn skip(&mut self) -> Result<(), ProtocolError> {
        let mut pending: usize = 1;
        while pending > 0 {
            pending -= 1;
            let marker = self.byte()?;
            let (skip, children): (u64, u64) = match marker {
                0x00..=0x7f | 0xe0..=0xff | 0xc0 | 0xc2 | 0xc3 => (0, 0),
                0x80..=0x8f => (0, 2 * u64::from(marker & 0x0f)),
                0x90..=0x9f => (0, u64::from(marker & 0x0f)),
                0xa0..=0xbf => (u64::from(marker & 0x1f), 0),
                0xc4 | 0xd9 => (self.big_endian(1)?, 0),
                0xc5 | 0xda => (self.big_endian(2)?, 0),
                0xc6 | 0xdb => (self.big_endian(4)?, 0),
                0xc7 => (self.big_endian(1)? + 1, 0),
                0xc8 => (self.big_endian(2)? + 1, 0),
                0xc9 => (self.big_endian(4)? + 1, 0),
                0xca => (4, 0),
                0xcb => (8, 0),
                0xcc | 0xd0 => (1, 0),
                0xcd | 0xd1 => (2, 0),
                0xce | 0xd2 => (4, 0),
                0xcf | 0xd3 => (8, 0),
                0xd4 => (2, 0),
                0xd5 => (3, 0),
                0xd6 => (5, 0),
                0xd7 => (9, 0),
                0xd8 => (17, 0),
                0xdc => (0, self.big_endian(2)?),
                0xdd => (0, self.big_endian(4)?),
                0xde => (0, 2 * self.big_endian(2)?),
                0xdf => (0, 2 * self.big_endian(4)?),
                0xc1 => {
                    return Err(ProtocolError::protocol(
                        "the MessagePack message uses a reserved marker",
                    ))
                }
            };
            self.take(usize::try_from(skip).map_err(|_| Self::truncated())?)?;
            let children = usize::try_from(children).map_err(|_| Self::truncated())?;
            pending = pending
                .checked_add(children)
                .filter(|pending| *pending <= self.remaining())
                .ok_or_else(Self::truncated)?;
        }
        Ok(())
    }

    fn value(&mut self) -> Result<&'a [u8], ProtocolError> {
        let start = self.position;
        self.skip()?;
        self.data
            .get(start..self.position)
            .ok_or_else(Self::truncated)
    }
}

/// Decodes one MessagePack hub message (without its varint length prefix) in a single pass.
#[cfg(feature = "messagepack")]
pub fn decode_messagepack(record: &[u8]) -> Result<InboundMessage<'_>, ProtocolError> {
    let mut reader = Reader::new(record);
    let length = reader.array_len()?;
    if length == 0 {
        return Err(ProtocolError::protocol(
            "the MessagePack message is an empty array",
        ));
    }
    let code = reader.uint()?;
    let msg_type = message_type(code);
    let need = |minimum: usize| {
        if length < minimum {
            Err(ProtocolError::protocol(format!(
                "the {msg_type:?} message has {length} items, fewer than {minimum}"
            )))
        } else {
            Ok(())
        }
    };
    Ok(match msg_type {
        MessageType::Invocation => {
            need(5)?;
            let headers = reader.headers()?;
            let invocation_id = reader.str_or_nil()?.map(Cow::Borrowed);
            let target = Cow::Borrowed(reader.non_empty_str("target for Invocation message")?);
            let count = reader.array_len()?;
            let mut arguments = Vec::with_capacity(count.min(reader.remaining()));
            for _ in 0..count {
                arguments.push(Payload::MessagePack(reader.value()?));
            }
            let stream_ids = if length >= 6 {
                reader.stream_ids()?
            } else {
                Vec::new()
            };
            InboundMessage::Invocation(InboundInvocation {
                invocation_id,
                target,
                arguments,
                headers,
                stream_ids,
            })
        }
        MessageType::StreamItem => {
            need(4)?;
            let headers = reader.headers()?;
            let invocation_id =
                Cow::Borrowed(reader.non_empty_str("invocation ID for StreamItem message")?);
            InboundMessage::StreamItem {
                invocation_id,
                item: Payload::MessagePack(reader.value()?),
                headers,
            }
        }
        MessageType::Completion => {
            need(4)?;
            let headers = reader.headers()?;
            let invocation_id =
                Cow::Borrowed(reader.non_empty_str("invocation ID for Completion message")?);
            let outcome = match reader.uint()? {
                1 => {
                    need(5)?;
                    CompletionOutcome::Error(Cow::Borrowed(reader.str()?))
                }
                2 => CompletionOutcome::Void,
                3 => {
                    need(5)?;
                    CompletionOutcome::Result(Payload::MessagePack(reader.value()?))
                }
                kind => {
                    return Err(ProtocolError::protocol(format!(
                        "the completion has an unknown result kind {kind}"
                    )))
                }
            };
            InboundMessage::Completion {
                invocation_id,
                outcome,
                headers,
            }
        }
        MessageType::StreamInvocation => {
            need(5)?;
            let headers = reader.headers()?;
            let invocation_id =
                Cow::Borrowed(reader.non_empty_str("invocation ID for StreamInvocation message")?);
            let target =
                Cow::Borrowed(reader.non_empty_str("target for StreamInvocation message")?);
            let count = reader.array_len()?;
            let mut arguments = Vec::with_capacity(count.min(reader.remaining()));
            for _ in 0..count {
                arguments.push(Payload::MessagePack(reader.value()?));
            }
            let stream_ids = if length >= 6 {
                reader.stream_ids()?
            } else {
                Vec::new()
            };
            InboundMessage::StreamInvocation(InboundStreamInvocation {
                invocation_id,
                target,
                arguments,
                headers,
                stream_ids,
            })
        }
        MessageType::CancelInvocation => {
            need(3)?;
            let headers = reader.headers()?;
            let invocation_id =
                Cow::Borrowed(reader.non_empty_str("invocation ID for CancelInvocation message")?);
            InboundMessage::CancelInvocation {
                invocation_id,
                headers,
            }
        }
        MessageType::Close => {
            let error = if length > 1 {
                let start = reader.position;
                match reader.str_or_nil() {
                    Ok(error) => error,
                    Err(_) => {
                        reader.position = start;
                        if reader.skip().is_err() {
                            reader.position = reader.data.len();
                        }
                        None
                    }
                }
            } else {
                None
            };
            let allow_reconnect = length > 2 && reader.bool_or_default().unwrap_or(false);
            InboundMessage::Close {
                error: error.map(Cow::Borrowed),
                allow_reconnect,
            }
        }
        MessageType::Ping => InboundMessage::Ping,
        MessageType::Ack => {
            need(2)?;
            let sequence_id = reader.uint()?;
            InboundMessage::Ack { sequence_id }
        }
        MessageType::Sequence => {
            need(2)?;
            let sequence_id = reader.uint()?;
            InboundMessage::Sequence { sequence_id }
        }
        MessageType::Other => InboundMessage::Other(u8::try_from(code).unwrap_or(255)),
    })
}

// ── Outbound ────────────────────────────────────────────────────────────

/// An encoded outbound frame. Clones share the underlying `Bytes` buffer cheaply.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum SerializedFrame {
    /// A UTF-8 text frame (JSON).
    Text(Bytes),
    /// A binary frame (MessagePack).
    #[cfg(feature = "messagepack")]
    Binary(Bytes),
}

impl SerializedFrame {
    /// Wraps a UTF-8 string as a text frame.
    pub fn text(text: impl Into<String>) -> Self {
        Self::Text(Bytes::from(text.into()))
    }

    /// Wraps UTF-8 JSON bytes as a text frame.
    pub fn json(record: Vec<u8>) -> Self {
        Self::Text(Bytes::from(record))
    }

    /// Wraps binary bytes as a binary frame.
    #[cfg(feature = "messagepack")]
    pub fn binary(bytes: impl Into<Vec<u8>>) -> Self {
        Self::Binary(Bytes::from(bytes.into()))
    }

    /// Returns the encoded byte length.
    pub fn len(&self) -> usize {
        self.bytes().len()
    }

    /// Returns whether the encoded frame is empty.
    pub fn is_empty(&self) -> bool {
        self.bytes().is_empty()
    }

    /// Returns the encoded bytes.
    pub fn bytes(&self) -> &Bytes {
        match self {
            Self::Text(value) => value,
            #[cfg(feature = "messagepack")]
            Self::Binary(value) => value,
        }
    }

    /// Views `text` bytes as UTF-8 `&str`.
    pub fn as_text(text: &Bytes) -> Result<&str, ProtocolError> {
        std::str::from_utf8(text).map_err(|_| ProtocolError::protocol("a text frame is not UTF-8"))
    }
}

/// One encoded outbound hub message. Its type is known from construction, so nothing parses it
/// again to classify or track it.
#[derive(Clone, Debug)]
pub struct OutboundMessage {
    /// The SignalR message type.
    pub message_type: MessageType,
    /// The serialized wire frame.
    pub frame: SerializedFrame,
    /// Whether a peer awaits a reply on this message (used for native write scheduling).
    pub awaited: bool,
}

fn json_frame(message: &impl Serialize) -> Result<SerializedFrame, ProtocolError> {
    MessageParser::to_json(message)
        .map(SerializedFrame::text)
        .map_err(|error| {
            ProtocolError::serialization(format!("cannot encode the message as JSON: {error}"))
        })
}

impl OutboundMessage {
    /// Encodes an `Invocation` or `StreamInvocation`.
    pub fn invocation(invocation: &Invocation) -> Result<Self, ProtocolError> {
        let frame = match invocation.protocol() {
            HubProtocolKind::Json => {
                SerializedFrame::json(invocation.json_record().map_err(|error| {
                    ProtocolError::serialization(format!(
                        "cannot encode the message as JSON: {error}"
                    ))
                })?)
            }
            #[cfg(feature = "messagepack")]
            HubProtocolKind::MessagePack => {
                SerializedFrame::binary(crate::msgpack::encode_invocation_frame(invocation)?)
            }
        };
        Ok(Self {
            message_type: invocation.message_type(),
            frame,
            awaited: invocation.invocation_id().is_some(),
        })
    }

    /// Encodes a result `Completion` without headers.
    pub fn completion<T: Serialize>(
        protocol: HubProtocolKind,
        invocation_id: String,
        result: &T,
    ) -> Result<Self, ProtocolError> {
        Self::completion_with_headers(protocol, invocation_id, result, None)
    }

    /// Encodes a result `Completion` with optional headers.
    pub fn completion_with_headers<T: Serialize>(
        protocol: HubProtocolKind,
        invocation_id: String,
        result: &T,
        headers: Option<BTreeMap<String, String>>,
    ) -> Result<Self, ProtocolError> {
        let frame = match protocol {
            HubProtocolKind::Json => {
                json_frame(&Completion::create_result(invocation_id, result).with_headers(headers))?
            }
            #[cfg(feature = "messagepack")]
            HubProtocolKind::MessagePack => {
                SerializedFrame::binary(crate::msgpack::encode_completion_with_headers(
                    &invocation_id,
                    result,
                    headers.as_ref(),
                )?)
            }
        };
        Ok(Self {
            message_type: MessageType::Completion,
            frame,
            awaited: true,
        })
    }

    /// Encodes a void `Completion` without headers.
    pub fn completion_void(
        protocol: HubProtocolKind,
        invocation_id: String,
    ) -> Result<Self, ProtocolError> {
        Self::completion_void_with_headers(protocol, invocation_id, None)
    }

    /// Encodes a void `Completion` with optional headers.
    pub fn completion_void_with_headers(
        protocol: HubProtocolKind,
        invocation_id: String,
        headers: Option<BTreeMap<String, String>>,
    ) -> Result<Self, ProtocolError> {
        let frame = match protocol {
            HubProtocolKind::Json => {
                json_frame(&Completion::create_void(invocation_id).with_headers(headers))?
            }
            #[cfg(feature = "messagepack")]
            HubProtocolKind::MessagePack => {
                SerializedFrame::binary(crate::msgpack::encode_completion_void_with_headers(
                    &invocation_id,
                    headers.as_ref(),
                )?)
            }
        };
        Ok(Self {
            message_type: MessageType::Completion,
            frame,
            awaited: false,
        })
    }

    /// Encodes an error `Completion` without headers.
    pub fn completion_error(
        protocol: HubProtocolKind,
        invocation_id: String,
        message: String,
    ) -> Result<Self, ProtocolError> {
        Self::completion_error_with_headers(protocol, invocation_id, message, None)
    }

    /// Encodes an error `Completion` with optional headers.
    pub fn completion_error_with_headers(
        protocol: HubProtocolKind,
        invocation_id: String,
        message: String,
        headers: Option<BTreeMap<String, String>>,
    ) -> Result<Self, ProtocolError> {
        let frame = match protocol {
            HubProtocolKind::Json => {
                json_frame(&Completion::create_error(invocation_id, message).with_headers(headers))?
            }
            #[cfg(feature = "messagepack")]
            HubProtocolKind::MessagePack => {
                SerializedFrame::binary(crate::msgpack::encode_completion_error_with_headers(
                    &invocation_id,
                    &message,
                    headers.as_ref(),
                )?)
            }
        };
        Ok(Self {
            message_type: MessageType::Completion,
            frame,
            awaited: true,
        })
    }

    /// Encodes a `StreamItem` without headers.
    pub fn stream_item<T: Serialize>(
        protocol: HubProtocolKind,
        stream_id: &str,
        item: &T,
    ) -> Result<Self, ProtocolError> {
        Self::stream_item_with_headers(protocol, stream_id, item, None)
    }

    /// Encodes a `StreamItem` with optional headers.
    pub fn stream_item_with_headers<T: Serialize>(
        protocol: HubProtocolKind,
        stream_id: &str,
        item: &T,
        headers: Option<&BTreeMap<String, String>>,
    ) -> Result<Self, ProtocolError> {
        let frame = match protocol {
            HubProtocolKind::Json => {
                let item = serde_json::value::to_raw_value(item).map_err(|error| {
                    ProtocolError::serialization(format!(
                        "cannot encode a stream item as JSON: {error}"
                    ))
                })?;
                json_frame(&StreamItem::new(stream_id, &item).with_headers(headers))?
            }
            #[cfg(feature = "messagepack")]
            HubProtocolKind::MessagePack => SerializedFrame::binary(
                crate::msgpack::encode_stream_item_with_headers(stream_id, item, headers)?,
            ),
        };
        Ok(Self {
            message_type: MessageType::StreamItem,
            frame,
            awaited: false,
        })
    }

    /// Encodes the `Completion` that ends a stream: void when `error` is `None`, or error
    /// completion when `error` is `Some`.
    pub fn stream_completion(
        protocol: HubProtocolKind,
        stream_id: String,
        error: Option<String>,
    ) -> Result<Self, ProtocolError> {
        match error {
            Some(message) => Self::completion_error(protocol, stream_id, message),
            None => Self::completion_void(protocol, stream_id),
        }
    }

    /// Encodes a `CancelInvocation` without headers.
    pub fn cancel_invocation(
        protocol: HubProtocolKind,
        invocation_id: String,
    ) -> Result<Self, ProtocolError> {
        Self::cancel_invocation_with_headers(protocol, invocation_id, None)
    }

    /// Encodes a `CancelInvocation` with optional headers.
    pub fn cancel_invocation_with_headers(
        protocol: HubProtocolKind,
        invocation_id: String,
        headers: Option<BTreeMap<String, String>>,
    ) -> Result<Self, ProtocolError> {
        let frame = match protocol {
            HubProtocolKind::Json => {
                json_frame(&CancelInvocation::new(invocation_id).with_headers(headers))?
            }
            #[cfg(feature = "messagepack")]
            HubProtocolKind::MessagePack => {
                SerializedFrame::binary(crate::msgpack::encode_cancel_invocation_with_headers(
                    &invocation_id,
                    headers.as_ref(),
                )?)
            }
        };
        Ok(Self {
            message_type: MessageType::CancelInvocation,
            frame,
            awaited: false,
        })
    }

    /// Encodes a `Ping` (type `6`).
    pub fn ping(protocol: HubProtocolKind) -> Self {
        Self {
            message_type: MessageType::Ping,
            frame: crate::liveness::ping_frame(protocol),
            awaited: false,
        }
    }

    /// Encodes a `Close` (type `7`) with optional error text and `allow_reconnect` flag.
    pub fn close(
        protocol: HubProtocolKind,
        error: Option<&str>,
        allow_reconnect: bool,
    ) -> Result<Self, ProtocolError> {
        let frame = match protocol {
            HubProtocolKind::Json => json_frame(&Close::new(error, allow_reconnect))?,
            #[cfg(feature = "messagepack")]
            HubProtocolKind::MessagePack => {
                SerializedFrame::binary(crate::msgpack::encode_close_frame(error, allow_reconnect)?)
            }
        };
        Ok(Self {
            message_type: MessageType::Close,
            frame,
            awaited: false,
        })
    }

    /// Encodes a stateful `Ack` (type `8`).
    pub fn ack(protocol: HubProtocolKind, sequence_id: u64) -> Result<Self, ProtocolError> {
        let frame = match protocol {
            HubProtocolKind::Json => json_frame(&Ack::new(sequence_id))?,
            #[cfg(feature = "messagepack")]
            HubProtocolKind::MessagePack => SerializedFrame::binary(
                crate::stateful::encode_messagepack_control(MessageType::Ack, sequence_id)?,
            ),
        };
        Ok(Self {
            message_type: MessageType::Ack,
            frame,
            awaited: false,
        })
    }

    /// Encodes a stateful `Sequence` (type `9`).
    pub fn sequence(protocol: HubProtocolKind, sequence_id: u64) -> Result<Self, ProtocolError> {
        let frame = match protocol {
            HubProtocolKind::Json => json_frame(&Sequence::new(sequence_id))?,
            #[cfg(feature = "messagepack")]
            HubProtocolKind::MessagePack => SerializedFrame::binary(
                crate::stateful::encode_messagepack_control(MessageType::Sequence, sequence_id)?,
            ),
        };
        Ok(Self {
            message_type: MessageType::Sequence,
            frame,
            awaited: false,
        })
    }
}

#[cfg(test)]
mod wire_codec {
    use std::borrow::Cow;

    use super::{decode_json, json_records, CompletionOutcome, InboundMessage};
    use crate::{error::ProtocolError, negotiate::MessageType};

    #[derive(Debug, PartialEq, serde::Deserialize, serde::Serialize)]
    struct Entity {
        number: i32,
        text: String,
    }

    fn json(record: &str) -> InboundMessage<'_> {
        decode_json(record).unwrap()
    }

    #[test]
    fn wire_codec_json_invocation_keeps_raw_arguments_headers_and_stream_ids() {
        let message = json(
            r#"{"type":1,"headers":{"Foo":"Bar"},"invocationId":"7","target":"Notify","arguments":[1,{"number":2,"text":"x"},null],"streamIds":["s1","s2"]}"#,
        );
        let InboundMessage::Invocation(invocation) = message else {
            panic!("an invocation was expected");
        };
        assert!(matches!(invocation.invocation_id, Some(Cow::Borrowed("7"))));
        assert!(matches!(invocation.target, Cow::Borrowed("Notify")));
        assert_eq!(
            invocation
                .headers
                .as_ref()
                .and_then(|h| h.get("Foo"))
                .map(String::as_str),
            Some("Bar")
        );
        assert_eq!(invocation.stream_ids, vec!["s1", "s2"]);
        assert_eq!(invocation.arguments.len(), 3);
        assert_eq!(invocation.arguments[0].decode::<i32>().unwrap(), 1);
        assert_eq!(
            invocation.arguments[1].decode::<Entity>().unwrap(),
            Entity {
                number: 2,
                text: "x".to_string()
            }
        );
        assert_eq!(
            invocation.arguments[2].decode::<Option<i32>>().unwrap(),
            None
        );
    }

    #[test]
    fn wire_codec_json_stream_invocation_and_cancel_invocation() {
        let InboundMessage::StreamInvocation(si) = json(
            r#"{"type":4,"headers":{"k":"v"},"invocationId":"s1","target":"Counter","arguments":[10],"streamIds":["u1"]}"#,
        ) else {
            panic!("expected StreamInvocation");
        };
        assert_eq!(si.invocation_id, "s1");
        assert_eq!(si.target, "Counter");
        assert_eq!(si.arguments.len(), 1);
        assert_eq!(si.arguments[0].decode::<i32>().unwrap(), 10);
        assert_eq!(si.stream_ids, vec!["u1"]);
        assert_eq!(
            si.headers
                .as_ref()
                .and_then(|h| h.get("k"))
                .map(String::as_str),
            Some("v")
        );

        let InboundMessage::CancelInvocation {
            invocation_id,
            headers,
        } = json(r#"{"type":5,"headers":{"k":"v"},"invocationId":"s1"}"#)
        else {
            panic!("expected CancelInvocation");
        };
        assert_eq!(invocation_id, "s1");
        assert_eq!(
            headers
                .as_ref()
                .and_then(|h| h.get("k"))
                .map(String::as_str),
            Some("v")
        );
    }

    #[test]
    fn wire_codec_json_close_ping_control_and_unknown_types() {
        assert!(matches!(
            json(r#"{"type":7,"error":"bye","allowReconnect":true}"#),
            InboundMessage::Close { error: Some(error), allow_reconnect: true } if error == "bye"
        ));
        assert!(matches!(
            json(r#"{"type":7,"error":""}"#),
            InboundMessage::Close {
                error: Some(error),
                allow_reconnect: false
            } if error.is_empty()
        ));
        assert!(matches!(json(r#"{"type":6}"#), InboundMessage::Ping));
        assert!(matches!(
            json(r#"{"type":8,"sequenceId":5}"#),
            InboundMessage::Ack { sequence_id: 5 }
        ));
        assert!(matches!(
            json(r#"{"type":9,"sequenceId":5}"#),
            InboundMessage::Sequence { sequence_id: 5 }
        ));
        assert!(matches!(json(r#"{"type":42}"#), InboundMessage::Other(42)));
    }

    #[test]
    fn wire_codec_json_multi_record_frames_split_without_empty_records() {
        let frame = "{\"type\":6}\u{1e}{\"type\":2,\"invocationId\":\"S\",\"item\":1}\u{1e}";
        let types: Vec<_> = json_records(frame)
            .map(|record| decode_json(record).unwrap().message_type())
            .collect();
        assert_eq!(types, [MessageType::Ping, MessageType::StreamItem]);
    }

    #[test]
    fn wire_codec_json_malformed_input_is_an_error() {
        for record in [
            "not json",
            "{}",
            r#"{"type":"x"}"#,
            r#"{"type":1}"#,
            r#"{"type":1,"target":"Tick"}"#,
            r#"{"type":2,"invocationId":"S"}"#,
            r#"{"type":3}"#,
            r#"{"type":3,"invocationId":"1","error":"e","result":1}"#,
            r#"{"type":1,"target":"x","arguments":5}"#,
            "{\"type\":1,",
        ] {
            let error = decode_json(record).unwrap_err();
            assert!(
                matches!(error, ProtocolError::Protocol(_)),
                "{record}: {error}"
            );
        }
    }

    #[test]
    fn wire_codec_json_payload_mismatch_is_a_serialization_error() {
        let InboundMessage::StreamItem { item, .. } =
            json(r#"{"type":2,"invocationId":"S","item":"text"}"#)
        else {
            panic!("a stream item was expected");
        };
        assert!(matches!(
            item.decode::<i32>().unwrap_err(),
            ProtocolError::Serialization(_)
        ));
    }

    #[test]
    fn wire_codec_json_completion_outcomes() {
        let outcome = |record| match decode_json(record).unwrap() {
            InboundMessage::Completion { outcome, .. } => outcome,
            other => panic!("expected Completion, got {other:?}"),
        };
        match outcome(r#"{"type":3,"invocationId":"1","result":42}"#) {
            CompletionOutcome::Result(payload) => assert_eq!(payload.decode::<i32>().unwrap(), 42),
            other => panic!("{other:?}"),
        }
        assert!(matches!(
            outcome(r#"{"type":3,"invocationId":"1"}"#),
            CompletionOutcome::Void
        ));
        assert!(matches!(
            outcome(r#"{"type":3,"invocationId":"1","error":"boom"}"#),
            CompletionOutcome::Error(Cow::Borrowed("boom"))
        ));
    }
}
