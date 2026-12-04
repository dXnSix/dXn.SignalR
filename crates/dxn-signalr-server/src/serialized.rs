//! Encoded arguments, cached [`SerializedHubMessage`], and [`HubProtocolResolver`].

use std::sync::{Arc, Mutex, PoisonError};

use bytes::Bytes;
use dxn_signalr_protocol::{
    HubProtocolKind, Invocation, MaybeSendSync, OutboundMessage, TransferFormat,
};
use serde::{Deserialize, Serialize};

use crate::error::ServerError;

/// A dynamically-typed, cloneable SignalR hub method argument or return value ready for
/// multi-protocol serialization (JSON and MessagePack).
///
/// Byte buffers (`EncodedArg::Bytes`) stay a single argument element and are never expanded into
/// separate arguments, matching ASP.NET Core's `ClientHubProxyTests` array-argument behavior.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum EncodedArg {
    /// Arbitrary JSON-compatible value (including null, bool, numbers, strings, arrays, objects).
    Json(serde_json::Value),
    /// Raw binary byte array (serialized as base64 in JSON or binary bin-ext in MessagePack).
    Bytes(Vec<u8>),
}

impl EncodedArg {
    /// Serializes any [`Serialize`] value into an [`EncodedArg`].
    pub fn from_serialize<T: Serialize>(value: &T) -> Result<Self, ServerError> {
        let json = serde_json::to_value(value)
            .map_err(|e| ServerError::Internal(format!("failed to encode argument: {e}")))?;
        Ok(EncodedArg::Json(json))
    }

    /// Wraps raw bytes as a single opaque binary argument (never expanded).
    pub fn from_bytes(bytes: impl Into<Vec<u8>>) -> Self {
        EncodedArg::Bytes(bytes.into())
    }

    /// Attempts to deserialize this argument into `T`.
    pub fn decode<T: serde::de::DeserializeOwned>(&self) -> Result<T, ServerError> {
        match self {
            EncodedArg::Json(v) => serde_json::from_value(v.clone())
                .map_err(|e| ServerError::InvalidArguments(e.to_string())),
            EncodedArg::Bytes(b) => serde_json::from_value(serde_json::Value::Array(
                b.iter()
                    .map(|&byte| serde_json::Value::from(byte))
                    .collect(),
            ))
            .map_err(|e| ServerError::InvalidArguments(e.to_string())),
        }
    }
}

impl From<&str> for EncodedArg {
    fn from(value: &str) -> Self {
        EncodedArg::Json(serde_json::Value::String(value.to_string()))
    }
}

impl From<String> for EncodedArg {
    fn from(value: String) -> Self {
        EncodedArg::Json(serde_json::Value::String(value))
    }
}

impl From<i32> for EncodedArg {
    fn from(value: i32) -> Self {
        EncodedArg::Json(serde_json::Value::from(value))
    }
}

impl From<i64> for EncodedArg {
    fn from(value: i64) -> Self {
        EncodedArg::Json(serde_json::Value::from(value))
    }
}

impl From<bool> for EncodedArg {
    fn from(value: bool) -> Self {
        EncodedArg::Json(serde_json::Value::from(value))
    }
}

impl From<Vec<u8>> for EncodedArg {
    fn from(value: Vec<u8>) -> Self {
        EncodedArg::Bytes(value)
    }
}

impl From<serde_json::Value> for EncodedArg {
    fn from(value: serde_json::Value) -> Self {
        EncodedArg::Json(value)
    }
}

/// High-level server outbound hub message before protocol-specific framing.
#[derive(Debug, Clone, PartialEq)]
pub enum ServerHubMessage {
    /// Hub invocation (`type: 1`).
    Invocation {
        /// Optional invocation ID (set for client-result invocations).
        invocation_id: Option<String>,
        /// Target client method name.
        target: String,
        /// Positional method arguments.
        arguments: Vec<EncodedArg>,
    },
    /// Stream item (`type: 2`).
    StreamItem {
        /// Stream invocation ID.
        invocation_id: String,
        /// Item value.
        item: EncodedArg,
    },
    /// Completion (`type: 3`).
    Completion {
        /// Invocation ID.
        invocation_id: String,
        /// Optional error string.
        error: Option<String>,
        /// Optional return result.
        result: Option<EncodedArg>,
    },
    /// Keep-alive ping (`type: 6`).
    Ping,
    /// Graceful or error close (`type: 7`).
    Close {
        /// Optional error message.
        error: Option<String>,
        /// Whether stateful reconnect is allowed.
        allow_reconnect: bool,
    },
    /// Stateful reconnect ack (`type: 8`).
    Ack {
        /// Sequence number acknowledged.
        sequence_id: u64,
    },
    /// Stateful reconnect sequence reset (`type: 9`).
    Sequence {
        /// Starting sequence ID.
        sequence_id: u64,
    },
}

/// Object-safe hub protocol interface matching ASP.NET Core's `IHubProtocol`.
pub trait HubProtocol: MaybeSendSync {
    /// Protocol name negotiated in the handshake (e.g. `"json"`, `"messagepack"`).
    fn name(&self) -> &str;
    /// Highest supported protocol version.
    fn version(&self) -> u8;
    /// Underlying wire transfer format (`Text` or `Binary`).
    fn transfer_format(&self) -> TransferFormat;
    /// Whether this protocol supports the requested handshake version.
    fn is_version_supported(&self, version: u8) -> bool;
    /// Whether this protocol is automatically included in default `HubOptions::supported_protocols`
    /// (mirrors ASP.NET Core's `[NonDefaultHubProtocol]` attribute).
    fn is_default_protocol(&self) -> bool {
        true
    }
    /// Serializes a [`ServerHubMessage`] into wire-framed bytes.
    fn get_message_bytes(&self, message: &ServerHubMessage) -> Result<Bytes, ServerError>;
    /// Optional corresponding built-in [`HubProtocolKind`].
    fn protocol_kind(&self) -> Option<HubProtocolKind> {
        HubProtocolKind::from_protocol_name(self.name())
    }
}

/// Built-in JSON hub protocol implementation.
#[derive(Debug, Default, Clone)]
pub struct JsonHubProtocol {
    /// Whether object keys are formatted as camelCase by default (true in ASP.NET Core).
    pub use_camel_case: bool,
}

impl JsonHubProtocol {
    /// Creates a [`JsonHubProtocol`] with ASP.NET Core default camelCase settings.
    pub fn new() -> Self {
        Self {
            use_camel_case: true,
        }
    }
}

fn encode_server_hub_message(
    kind: HubProtocolKind,
    message: &ServerHubMessage,
) -> Result<Bytes, ServerError> {
    let outbound = match message {
        ServerHubMessage::Invocation {
            invocation_id,
            target,
            arguments,
        } => {
            let mut inv = Invocation::create_single(target.clone(), kind);
            if let Some(id) = invocation_id {
                inv.with_invocation_id(id);
            }
            for arg in arguments {
                inv.with_argument(arg)?;
            }
            OutboundMessage::invocation(&inv)?
        }
        ServerHubMessage::StreamItem {
            invocation_id,
            item,
        } => OutboundMessage::stream_item(kind, invocation_id, item)?,
        ServerHubMessage::Completion {
            invocation_id,
            error,
            result,
        } => {
            if let Some(err) = error {
                OutboundMessage::completion_error(kind, invocation_id.clone(), err.clone())?
            } else if let Some(res) = result {
                OutboundMessage::completion(kind, invocation_id.clone(), res)?
            } else {
                OutboundMessage::completion_void(kind, invocation_id.clone())?
            }
        }
        ServerHubMessage::Ping => OutboundMessage::ping(kind),
        ServerHubMessage::Close {
            error,
            allow_reconnect,
        } => OutboundMessage::close(kind, error.as_deref(), *allow_reconnect)?,
        ServerHubMessage::Ack { sequence_id } => OutboundMessage::ack(kind, *sequence_id)?,
        ServerHubMessage::Sequence { sequence_id } => {
            OutboundMessage::sequence(kind, *sequence_id)?
        }
    };
    Ok(outbound.frame.bytes().clone())
}

impl HubProtocol for JsonHubProtocol {
    fn name(&self) -> &str {
        "json"
    }

    fn version(&self) -> u8 {
        HubProtocolKind::Json.version()
    }

    fn transfer_format(&self) -> TransferFormat {
        TransferFormat::Text
    }

    fn is_version_supported(&self, version: u8) -> bool {
        HubProtocolKind::Json.is_version_supported(version)
    }

    fn get_message_bytes(&self, message: &ServerHubMessage) -> Result<Bytes, ServerError> {
        encode_server_hub_message(HubProtocolKind::Json, message)
    }
}

/// Built-in MessagePack hub protocol implementation.
#[cfg(feature = "messagepack")]
#[derive(Debug, Default, Clone)]
pub struct MessagePackHubProtocol;

#[cfg(feature = "messagepack")]
impl MessagePackHubProtocol {
    /// Creates a [`MessagePackHubProtocol`].
    pub fn new() -> Self {
        Self
    }
}

#[cfg(feature = "messagepack")]
impl HubProtocol for MessagePackHubProtocol {
    fn name(&self) -> &str {
        "messagepack"
    }

    fn version(&self) -> u8 {
        HubProtocolKind::MessagePack.version()
    }

    fn transfer_format(&self) -> TransferFormat {
        TransferFormat::Binary
    }

    fn is_version_supported(&self, version: u8) -> bool {
        HubProtocolKind::MessagePack.is_version_supported(version)
    }

    fn get_message_bytes(&self, message: &ServerHubMessage) -> Result<Bytes, ServerError> {
        encode_server_hub_message(HubProtocolKind::MessagePack, message)
    }
}

/// A pre-serialized hub message paired with its protocol name (ASP.NET Core `SerializedMessage`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SerializedMessage {
    /// Protocol name used to produce `serialized`.
    pub protocol_name: String,
    /// Framed wire bytes.
    pub serialized: Bytes,
}

impl SerializedMessage {
    /// Creates a new [`SerializedMessage`].
    pub fn new(protocol_name: impl Into<String>, serialized: impl Into<Bytes>) -> Self {
        Self {
            protocol_name: protocol_name.into(),
            serialized: serialized.into(),
        }
    }
}

/// Caches per-protocol serializations of a single [`ServerHubMessage`] across fan-out writes,
/// matching ASP.NET Core's `SerializedHubMessage`.
#[derive(Debug)]
pub struct SerializedHubMessage {
    message: Option<ServerHubMessage>,
    cached: Mutex<Vec<SerializedMessage>>,
}

impl SerializedHubMessage {
    /// Creates a lazily-serialized wrapper around `message`.
    pub fn from_message(message: ServerHubMessage) -> Self {
        Self {
            message: Some(message),
            cached: Mutex::new(Vec::new()),
        }
    }

    /// Creates a wrapper pre-populated with already-serialized protocol payloads.
    pub fn from_serialized(messages: Vec<SerializedMessage>) -> Self {
        Self {
            message: None,
            cached: Mutex::new(messages),
        }
    }

    /// Returns the original unserialized message, if available.
    pub fn message(&self) -> Option<&ServerHubMessage> {
        self.message.as_ref()
    }

    /// Returns the cached serialized bytes for `protocol`, serializing once under lock on miss.
    pub fn get_serialized_message(&self, protocol: &dyn HubProtocol) -> Result<Bytes, ServerError> {
        let mut guard = self.cached.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(existing) = guard
            .iter()
            .find(|entry| entry.protocol_name.eq_ignore_ascii_case(protocol.name()))
        {
            return Ok(existing.serialized.clone());
        }
        let message = self.message.as_ref().ok_or_else(|| {
            ServerError::UnsupportedProtocol(format!(
                "no pre-serialized payload available for protocol '{}'",
                protocol.name()
            ))
        })?;
        let bytes = protocol.get_message_bytes(message)?;
        guard.push(SerializedMessage::new(protocol.name(), bytes.clone()));
        Ok(bytes)
    }

    /// Returns all currently cached [`SerializedMessage`] entries.
    pub fn get_all_serializations(&self) -> Vec<SerializedMessage> {
        self.cached
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }
}

/// Resolves hub protocols by name, matching ASP.NET Core's `IHubProtocolResolver`.
pub trait HubProtocolResolver: MaybeSendSync {
    /// Returns all registered hub protocols (latest registration wins per protocol name).
    fn all_protocols(&self) -> Vec<Arc<dyn HubProtocol>>;

    /// Resolves `protocol_name` if it is registered and allowed by `supported_protocols`.
    fn get_protocol(
        &self,
        protocol_name: Option<&str>,
        supported_protocols: Option<&[String]>,
    ) -> Result<Option<Arc<dyn HubProtocol>>, ServerError>;
}

/// Default [`HubProtocolResolver`] matching ASP.NET Core's `DefaultHubProtocolResolver`.
pub struct DefaultHubProtocolResolver {
    protocols: Vec<Arc<dyn HubProtocol>>,
}

impl DefaultHubProtocolResolver {
    /// Creates a resolver from the given list of hub protocols (latest duplicate name wins).
    pub fn new(protocols: Vec<Arc<dyn HubProtocol>>) -> Self {
        Self { protocols }
    }

    /// Creates a resolver populated with the crate's built-in protocols (`json`, plus
    /// `messagepack` when the `messagepack` feature is enabled).
    pub fn with_default_protocols() -> Self {
        #[allow(unused_mut)]
        let mut protocols: Vec<Arc<dyn HubProtocol>> = vec![Arc::new(JsonHubProtocol::new())];
        #[cfg(feature = "messagepack")]
        protocols.push(Arc::new(MessagePackHubProtocol::new()));
        Self::new(protocols)
    }
}

impl Default for DefaultHubProtocolResolver {
    fn default() -> Self {
        Self::with_default_protocols()
    }
}

impl HubProtocolResolver for DefaultHubProtocolResolver {
    fn all_protocols(&self) -> Vec<Arc<dyn HubProtocol>> {
        let mut deduped: Vec<Arc<dyn HubProtocol>> = Vec::with_capacity(self.protocols.len());
        for protocol in &self.protocols {
            if let Some(slot) = deduped
                .iter_mut()
                .find(|existing| existing.name().eq_ignore_ascii_case(protocol.name()))
            {
                *slot = protocol.clone();
            } else {
                deduped.push(protocol.clone());
            }
        }
        deduped
    }

    fn get_protocol(
        &self,
        protocol_name: Option<&str>,
        supported_protocols: Option<&[String]>,
    ) -> Result<Option<Arc<dyn HubProtocol>>, ServerError> {
        let Some(name) = protocol_name else {
            return Err(ServerError::ArgumentNull("protocolName"));
        };
        if let Some(supported) = supported_protocols {
            if !supported.iter().any(|s| s.eq_ignore_ascii_case(name)) {
                return Ok(None);
            }
        }
        Ok(self
            .protocols
            .iter()
            .rev()
            .find(|p| p.name().eq_ignore_ascii_case(name))
            .cloned())
    }
}
