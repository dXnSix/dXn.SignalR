//! SignalR hub protocol selection and version negotiation helpers.

use serde::{Deserialize, Serialize};

/// Protocol selection for a SignalR hub connection.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, Serialize, Deserialize)]
pub enum HubProtocolKind {
    /// The JSON hub protocol (text frames), the default.
    #[default]
    Json,
    /// The MessagePack hub protocol (binary frames), enabled with the `messagepack` feature.
    #[cfg(feature = "messagepack")]
    MessagePack,
}

impl HubProtocolKind {
    /// Returns the protocol name string used in the handshake (`"json"` or `"messagepack"`).
    pub fn protocol_name(&self) -> &'static str {
        match self {
            HubProtocolKind::Json => "json",
            #[cfg(feature = "messagepack")]
            HubProtocolKind::MessagePack => "messagepack",
        }
    }

    /// Resolves a hub protocol from its handshake name (case-insensitively, matching ASP.NET Core).
    pub fn from_protocol_name(name: &str) -> Option<Self> {
        if name.eq_ignore_ascii_case("json") {
            return Some(HubProtocolKind::Json);
        }
        #[cfg(feature = "messagepack")]
        if name.eq_ignore_ascii_case("messagepack") {
            return Some(HubProtocolKind::MessagePack);
        }
        None
    }

    /// Returns the transfer format expected in negotiation (`"Text"` or `"Binary"`).
    pub fn transfer_format(&self) -> &'static str {
        match self {
            HubProtocolKind::Json => "Text",
            #[cfg(feature = "messagepack")]
            HubProtocolKind::MessagePack => "Binary",
        }
    }

    /// Returns the latest protocol version implemented by this hub protocol (`2`).
    pub const fn version(&self) -> u8 {
        2
    }

    /// Returns whether `version` is supported by this hub protocol (`1` or `2`).
    pub const fn is_version_supported(&self, version: u8) -> bool {
        version == 1 || version == 2
    }
}

#[cfg(test)]
mod tests {
    use super::HubProtocolKind;

    #[test]
    fn protocol_lookup_and_versions_match_aspnetcore() {
        assert_eq!(
            HubProtocolKind::from_protocol_name("json"),
            Some(HubProtocolKind::Json)
        );
        assert_eq!(
            HubProtocolKind::from_protocol_name("JSON"),
            Some(HubProtocolKind::Json)
        );
        assert_eq!(HubProtocolKind::from_protocol_name("xml"), None);
        assert_eq!(HubProtocolKind::Json.version(), 2);
        assert!(!HubProtocolKind::Json.is_version_supported(0));
        assert!(HubProtocolKind::Json.is_version_supported(1));
        assert!(HubProtocolKind::Json.is_version_supported(2));
        assert!(!HubProtocolKind::Json.is_version_supported(3));

        #[cfg(feature = "messagepack")]
        {
            assert_eq!(
                HubProtocolKind::from_protocol_name("messagepack"),
                Some(HubProtocolKind::MessagePack)
            );
            assert_eq!(
                HubProtocolKind::from_protocol_name("MessagePack"),
                Some(HubProtocolKind::MessagePack)
            );
            assert_eq!(HubProtocolKind::MessagePack.version(), 2);
            assert!(HubProtocolKind::MessagePack.is_version_supported(1));
            assert!(HubProtocolKind::MessagePack.is_version_supported(2));
            assert!(!HubProtocolKind::MessagePack.is_version_supported(3));
        }
    }
}
