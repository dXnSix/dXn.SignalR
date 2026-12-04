//! SignalR hub message types and `/negotiate` protocol request/response models.

use serde::{Deserialize, Serialize};
use serde_json::Value;
use serde_repr::{Deserialize_repr, Serialize_repr};

use crate::error::ProtocolError;

/// SignalR Hub Protocol numeric message type discriminator.
#[derive(Debug, Serialize_repr, Deserialize_repr, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(u8)]
pub enum MessageType {
    /// Type `1`: invokes a method on the remote endpoint.
    Invocation = 1,
    /// Type `2`: sends one item of an active stream.
    StreamItem = 2,
    /// Type `3`: completes an invocation or stream (result, void, or error).
    Completion = 3,
    /// Type `4`: starts a server-to-client streaming invocation.
    StreamInvocation = 4,
    /// Type `5`: cancels an in-flight streaming invocation.
    CancelInvocation = 5,
    /// Type `6`: keep-alive ping.
    Ping = 6,
    /// Type `7`: closes the connection with an optional error and reconnect hint.
    Close = 7,
    /// Type `8`: acknowledges receipt of stateful messages up to `sequenceId`.
    Ack = 8,
    /// Type `9`: resets the starting sequence number after a stateful reconnect.
    Sequence = 9,
    /// An unknown/future message type code.
    Other = 255,
}

fn is_false(value: &bool) -> bool {
    !*value
}

/// Transport entry advertised in `availableTransports`.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TransportSpec {
    /// Transport name (`"WebSockets"`, `"ServerSentEvents"`, `"LongPolling"`).
    pub transport: String,
    /// Supported transfer formats (`"Text"`, `"Binary"`).
    pub transfer_formats: Vec<String>,
}

/// Negotiate response version 0: `connectionId` is used directly as `?id=` on the transport URL.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NegotiateResponseV0 {
    /// Public connection identifier (also the transport id in v0).
    pub connection_id: String,
    /// Absent in servers that predate negotiate versions (`0`).
    #[serde(default)]
    pub negotiate_version: u8,
    /// Transports and transfer formats supported by the server.
    pub available_transports: Vec<TransportSpec>,
    /// Whether the server enabled stateful reconnect for this connection.
    #[serde(default, skip_serializing_if = "is_false")]
    pub use_stateful_reconnect: bool,
    /// Optional auth token lifetime in seconds for `/refresh`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub token_lifetime_seconds: Option<u64>,
}

/// Negotiate response version 1: adds `connectionToken`, which must be used as `?id=` instead of
/// `connectionId`.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NegotiateResponseV1 {
    /// Public connection identifier.
    pub connection_id: String,
    /// Secret transport token sent as `?id=` on transport requests.
    pub connection_token: String,
    /// Negotiate protocol version (`1`).
    pub negotiate_version: u8,
    /// Transports and transfer formats supported by the server.
    pub available_transports: Vec<TransportSpec>,
    /// Whether the server enabled stateful reconnect for this connection.
    #[serde(default, skip_serializing_if = "is_false")]
    pub use_stateful_reconnect: bool,
    /// Optional auth token lifetime in seconds for `/refresh`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub token_lifetime_seconds: Option<u64>,
}

/// Negotiate redirect response (e.g., Azure SignalR Service or custom sharded edge router).
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NegotiateRedirect {
    /// Destination hub URL to negotiate against next.
    pub url: String,
    /// Optional bearer token for the redirected endpoint.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub access_token: Option<String>,
}

/// Negotiate error response (for example, unsupported negotiate version).
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NegotiateError {
    /// Server-supplied negotiate error message.
    pub error: String,
}

/// Parsed direct negotiate response — version is determined from `negotiateVersion` in the JSON.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum NegotiateResponse {
    /// Negotiate version 0 response.
    V0(NegotiateResponseV0),
    /// Negotiate version 1 response.
    V1(NegotiateResponseV1),
}

/// Helper for version detection during deserialization.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct NegotiateVersionProbe {
    /// A response without `negotiateVersion` is version 0, as in the official clients.
    #[serde(default)]
    negotiate_version: u8,
}

impl NegotiateResponse {
    /// Deserializes a direct negotiate response from JSON, selecting V0 or V1 based on
    /// `negotiateVersion`.
    pub fn from_json(text: &str) -> Result<Self, serde_json::Error> {
        let probe: NegotiateVersionProbe = serde_json::from_str(text)?;

        if probe.negotiate_version >= 1 {
            let v1: NegotiateResponseV1 = serde_json::from_str(text)?;
            Ok(NegotiateResponse::V1(v1))
        } else {
            let v0: NegotiateResponseV0 = serde_json::from_str(text)?;
            Ok(NegotiateResponse::V0(v0))
        }
    }

    /// The id the transport connects with: the v1 connection token, else the v0 connection id.
    pub fn transport_id(&self) -> &str {
        match self {
            NegotiateResponse::V0(v) => &v.connection_id,
            NegotiateResponse::V1(v) => &v.connection_token,
        }
    }

    /// The public connection identifier.
    pub fn connection_id(&self) -> &str {
        match self {
            NegotiateResponse::V0(v) => &v.connection_id,
            NegotiateResponse::V1(v) => &v.connection_id,
        }
    }

    /// The transports advertised by the server.
    pub fn available_transports(&self) -> &[TransportSpec] {
        match self {
            NegotiateResponse::V0(v) => &v.available_transports,
            NegotiateResponse::V1(v) => &v.available_transports,
        }
    }

    /// Whether the server enabled stateful reconnect.
    pub fn use_stateful_reconnect(&self) -> bool {
        match self {
            NegotiateResponse::V0(v) => v.use_stateful_reconnect,
            NegotiateResponse::V1(v) => v.use_stateful_reconnect,
        }
    }

    /// Optional auth token lifetime in seconds, when advertised by the server.
    pub fn token_lifetime_seconds(&self) -> Option<u64> {
        match self {
            NegotiateResponse::V0(v) => v.token_lifetime_seconds,
            NegotiateResponse::V1(v) => v.token_lifetime_seconds,
        }
    }
}

/// Any valid `/negotiate` response payload: direct V0/V1, redirect, or error.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum NegotiatePayload {
    /// Negotiate version 0 response.
    V0(NegotiateResponseV0),
    /// Negotiate version 1 response.
    V1(NegotiateResponseV1),
    /// Redirect to another endpoint.
    Redirect(NegotiateRedirect),
    /// Negotiate error.
    Error(NegotiateError),
}

/// Negotiate protocol parser and writer matching ASP.NET Core's `NegotiateProtocol`.
pub struct NegotiateProtocol;

impl NegotiateProtocol {
    /// Parses a `/negotiate` JSON response payload, explicitly rejecting legacy ASP.NET SignalR
    /// 2.x responses that contain `"ProtocolVersion"`.
    pub fn parse_response(bytes: &[u8]) -> Result<NegotiatePayload, ProtocolError> {
        let value: Value = serde_json::from_slice(bytes).map_err(|error| {
            ProtocolError::negotiate(format!("Invalid negotiation response received: {error}"))
        })?;
        let Value::Object(map) = &value else {
            return Err(ProtocolError::negotiate(
                "Invalid negotiation response received: expected a JSON object",
            ));
        };

        if map.contains_key("ProtocolVersion") {
            return Err(ProtocolError::negotiate(
                "Detected a connection attempt to an ASP.NET SignalR Server. This client only \
                 supports connecting to an ASP.NET Core SignalR Server.",
            ));
        }

        if let Some(err_value) = map.get("error") {
            if let Some(error) = err_value.as_str() {
                return Ok(NegotiatePayload::Error(NegotiateError {
                    error: error.to_string(),
                }));
            }
            if !err_value.is_null() {
                return Err(ProtocolError::negotiate(
                    "Invalid negotiation response received: expected 'error' to be a string",
                ));
            }
        }

        if let Some(url_value) = map.get("url") {
            if let Some(url) = url_value.as_str() {
                let access_token = match map.get("accessToken") {
                    Some(Value::String(token)) => Some(token.clone()),
                    Some(Value::Null) | None => None,
                    Some(_) => {
                        return Err(ProtocolError::negotiate(
                            "Invalid negotiation response received: expected 'accessToken' to be a string",
                        ));
                    }
                };
                return Ok(NegotiatePayload::Redirect(NegotiateRedirect {
                    url: url.to_string(),
                    access_token,
                }));
            }
            if !url_value.is_null() {
                return Err(ProtocolError::negotiate(
                    "Invalid negotiation response received: expected 'url' to be a string",
                ));
            }
        }

        let version = match map.get("negotiateVersion") {
            Some(Value::Number(n)) => n.as_u64().ok_or_else(|| {
                ProtocolError::negotiate(
                    "Invalid negotiation response received: expected 'negotiateVersion' to be an integer",
                )
            })?,
            Some(Value::Null) | None => 0,
            Some(_) => {
                return Err(ProtocolError::negotiate(
                    "Invalid negotiation response received: expected 'negotiateVersion' to be a number",
                ));
            }
        };

        if version >= 1 {
            let v1: NegotiateResponseV1 = serde_json::from_value(value).map_err(|error| {
                ProtocolError::negotiate(format!("Invalid negotiation response received: {error}"))
            })?;
            Ok(NegotiatePayload::V1(v1))
        } else {
            let v0: NegotiateResponseV0 = serde_json::from_value(value).map_err(|error| {
                ProtocolError::negotiate(format!("Invalid negotiation response received: {error}"))
            })?;
            Ok(NegotiatePayload::V0(v0))
        }
    }

    /// Serializes a [`NegotiatePayload`] as JSON bytes.
    pub fn write_response(payload: &NegotiatePayload) -> Result<Vec<u8>, ProtocolError> {
        let result = match payload {
            NegotiatePayload::V0(v0) => serde_json::to_vec(v0),
            NegotiatePayload::V1(v1) => serde_json::to_vec(v1),
            NegotiatePayload::Redirect(redirect) => serde_json::to_vec(redirect),
            NegotiatePayload::Error(error) => serde_json::to_vec(error),
        };
        result.map_err(|error| {
            ProtocolError::serialization(format!("cannot encode negotiate response: {error}"))
        })
    }
}

#[cfg(test)]
mod stateful_negotiate_tests {
    use super::{NegotiatePayload, NegotiateProtocol, NegotiateResponse};

    const TRANSPORTS: &str = r#"[{"transport":"WebSockets","transferFormats":["Text","Binary"]}]"#;

    #[test]
    fn stateful_capability_defaults_off_and_reads_explicit_true() {
        let disabled = format!(
            r#"{{"connectionId":"id","connectionToken":"token","negotiateVersion":1,"availableTransports":{TRANSPORTS}}}"#
        );
        let enabled = format!(
            r#"{{"connectionId":"id","connectionToken":"token","negotiateVersion":1,"useStatefulReconnect":true,"tokenLifetimeSeconds":300,"availableTransports":{TRANSPORTS}}}"#
        );
        let parsed_disabled = NegotiateResponse::from_json(&disabled).unwrap();
        assert!(!parsed_disabled.use_stateful_reconnect());
        assert_eq!(parsed_disabled.token_lifetime_seconds(), None);

        let parsed_enabled = NegotiateResponse::from_json(&enabled).unwrap();
        assert!(parsed_enabled.use_stateful_reconnect());
        assert_eq!(parsed_enabled.token_lifetime_seconds(), Some(300));
    }

    #[test]
    fn negotiate_protocol_rejects_legacy_signalr_2x_and_handles_redirect_and_error() {
        let legacy = br#"{"Url":"/signalr","ConnectionToken":"abc","ProtocolVersion":"1.5"}"#;
        let err = NegotiateProtocol::parse_response(legacy).unwrap_err();
        assert!(err.to_string().contains("ASP.NET SignalR Server"));

        let redirect = NegotiateProtocol::parse_response(
            br#"{"url":"https://edge.example.com/hub","accessToken":"tok"}"#,
        )
        .unwrap();
        assert!(matches!(
            redirect,
            NegotiatePayload::Redirect(ref r)
                if r.url == "https://edge.example.com/hub" && r.access_token.as_deref() == Some("tok")
        ));

        let neg_err =
            NegotiateProtocol::parse_response(br#"{"error":"unsupported version"}"#).unwrap();
        assert!(matches!(
            neg_err,
            NegotiatePayload::Error(ref e) if e.error == "unsupported version"
        ));
    }
}
