//! Transport identities shared by negotiation, connection loops, servers, and the error model.

use std::fmt;

/// Transfer format negotiated for a SignalR transport.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub enum TransferFormat {
    /// UTF-8 text frames (JSON).
    Text,
    /// Binary frames (MessagePack or UTF-8 bytes over binary WebSockets).
    Binary,
}

impl TransferFormat {
    /// The transfer format's name in negotiate responses (`"Text"` or `"Binary"`).
    pub fn name(self) -> &'static str {
        match self {
            TransferFormat::Text => "Text",
            TransferFormat::Binary => "Binary",
        }
    }

    /// Parses a negotiate transfer format name.
    pub fn from_name(name: &str) -> Option<Self> {
        match name {
            "Text" => Some(TransferFormat::Text),
            "Binary" => Some(TransferFormat::Binary),
            _ => None,
        }
    }
}

impl fmt::Display for TransferFormat {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.name())
    }
}

/// A SignalR transport.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
#[non_exhaustive]
pub enum TransportKind {
    /// WebSockets.
    WebSockets,
    /// Server-Sent Events (text transfer format only).
    ServerSentEvents,
    /// Long Polling.
    LongPolling,
}

impl TransportKind {
    /// The transport's name in negotiate responses (`availableTransports[].transport`).
    pub fn name(self) -> &'static str {
        match self {
            TransportKind::WebSockets => "WebSockets",
            TransportKind::ServerSentEvents => "ServerSentEvents",
            TransportKind::LongPolling => "LongPolling",
        }
    }

    /// The transport a negotiate response names, if known.
    pub fn from_name(name: &str) -> Option<Self> {
        [
            TransportKind::WebSockets,
            TransportKind::ServerSentEvents,
            TransportKind::LongPolling,
        ]
        .into_iter()
        .find(|kind| kind.name() == name)
    }

    fn bit(self) -> u8 {
        match self {
            TransportKind::WebSockets => 1,
            TransportKind::ServerSentEvents => 2,
            TransportKind::LongPolling => 4,
        }
    }
}

/// A set of SignalR transports, combined with `|`. Every transport is enabled by default.
///
/// ```
/// use dxn_signalr_protocol::{TransportKind, Transports};
///
/// let fallbacks = Transports::WEB_SOCKETS | Transports::LONG_POLLING;
/// assert!(fallbacks.contains(TransportKind::LongPolling));
/// assert!(!fallbacks.contains(TransportKind::ServerSentEvents));
/// ```
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub struct Transports(u8);

impl Transports {
    /// No transports.
    pub const NONE: Transports = Transports(0);
    /// WebSockets.
    pub const WEB_SOCKETS: Transports = Transports(1);
    /// Server-Sent Events (text transfer format only, so never with MessagePack).
    pub const SERVER_SENT_EVENTS: Transports = Transports(2);
    /// Long Polling.
    pub const LONG_POLLING: Transports = Transports(4);

    /// Every transport (the default).
    pub const fn all() -> Self {
        Transports(7)
    }

    /// Whether `kind` is in the set.
    pub const fn contains(self, kind: TransportKind) -> bool {
        let bit = match kind {
            TransportKind::WebSockets => 1,
            TransportKind::ServerSentEvents => 2,
            TransportKind::LongPolling => 4,
        };
        self.0 & bit != 0
    }

    /// Whether the set is exactly `kind`.
    pub fn is_only(self, kind: TransportKind) -> bool {
        self.0 == kind.bit()
    }

    /// Whether no transport is enabled.
    pub const fn is_empty(self) -> bool {
        self.0 == 0
    }
}

impl Default for Transports {
    fn default() -> Self {
        Self::all()
    }
}

impl From<TransportKind> for Transports {
    fn from(kind: TransportKind) -> Self {
        Transports(kind.bit())
    }
}

impl std::ops::BitOr for Transports {
    type Output = Transports;

    fn bitor(self, other: Transports) -> Transports {
        Transports(self.0 | other.0)
    }
}

impl std::ops::BitOrAssign for Transports {
    fn bitor_assign(&mut self, other: Transports) {
        self.0 |= other.0;
    }
}

impl fmt::Display for TransportKind {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.name())
    }
}
