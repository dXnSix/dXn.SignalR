//! JSON record separator constants and lightweight JSON envelope helpers.

use serde::{de::DeserializeOwned, Serialize};

use crate::error::ProtocolError;

/// The ASCII Record Separator (`0x1E`) terminating every JSON SignalR frame.
pub const RECORD_SEPARATOR: &str = "\u{001E}";

/// The ASCII Record Separator byte (`0x1E`).
pub const RECORD_SEPARATOR_BYTE: u8 = 0x1E;

/// Helper for encoding and parsing JSON-framed SignalR messages.
pub struct MessageParser;

impl MessageParser {
    /// Serializes `value` to JSON followed by [`RECORD_SEPARATOR`].
    pub fn to_json<T: ?Sized + Serialize>(value: &T) -> Result<String, serde_json::Error> {
        let serialized = serde_json::to_string(value)?;
        Ok(serialized + RECORD_SEPARATOR)
    }

    /// Parses a hub message envelope; a record that does not parse is a protocol error.
    pub fn parse_message<T: DeserializeOwned>(message: &str) -> Result<T, ProtocolError> {
        serde_json::from_str::<T>(message)
            .map_err(|error| ProtocolError::protocol(format!("cannot parse the message: {error}")))
    }
}
