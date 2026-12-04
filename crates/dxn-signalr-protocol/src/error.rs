//! Protocol-layer errors with zero runtime dependencies.

use thiserror::Error;

/// Errors produced by SignalR wire framing, handshake, negotiation, serialization, and stateful
/// sequencing.
#[derive(Clone, Debug, Eq, PartialEq, Error)]
pub enum ProtocolError {
    /// A malformed or unexpected wire message or framing violation.
    #[error("{0}")]
    Protocol(String),
    /// A payload could not be encoded or decoded.
    #[error("{0}")]
    Serialization(String),
    /// A SignalR handshake request or response was rejected or invalid.
    #[error("{0}")]
    Handshake(String),
    /// More bytes are required before a complete record or handshake can be parsed.
    #[error("incomplete SignalR frame")]
    Incomplete,
    /// A negotiate payload could not be parsed or represented a legacy SignalR 2.x server.
    #[error("{0}")]
    Negotiate(String),
    /// A configuration parameter is invalid.
    #[error("invalid configuration ({setting}): {message}")]
    Configuration {
        /// The name of the rejected configuration setting.
        setting: &'static str,
        /// Why the setting was rejected.
        message: String,
    },
    /// The remote hub returned an error completion.
    #[error("{0}")]
    Hub(String),
    /// The logical stateful connection was disposed or canceled.
    #[error("{0}")]
    Canceled(String),
    /// A writer for a superseded physical transport attempted to track a stateful frame.
    #[error("{0}")]
    StaleTransport(String),
}

impl ProtocolError {
    /// Creates a [`ProtocolError::Protocol`].
    pub fn protocol(message: impl Into<String>) -> Self {
        Self::Protocol(message.into())
    }

    /// Creates a [`ProtocolError::Serialization`].
    pub fn serialization(message: impl Into<String>) -> Self {
        Self::Serialization(message.into())
    }

    /// Creates a [`ProtocolError::Handshake`].
    pub fn handshake(message: impl Into<String>) -> Self {
        Self::Handshake(message.into())
    }

    /// Creates a [`ProtocolError::Negotiate`].
    pub fn negotiate(message: impl Into<String>) -> Self {
        Self::Negotiate(message.into())
    }

    /// Creates a [`ProtocolError::Configuration`].
    pub fn configuration(setting: &'static str, message: impl Into<String>) -> Self {
        Self::Configuration {
            setting,
            message: message.into(),
        }
    }

    /// Creates a [`ProtocolError::Hub`].
    pub fn hub(message: impl Into<String>) -> Self {
        Self::Hub(message.into())
    }

    /// Creates a [`ProtocolError::Canceled`].
    pub fn canceled(message: impl Into<String>) -> Self {
        Self::Canceled(message.into())
    }

    /// Creates a [`ProtocolError::StaleTransport`].
    pub fn stale_transport(message: impl Into<String>) -> Self {
        Self::StaleTransport(message.into())
    }
}
