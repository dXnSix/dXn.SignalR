//! `HttpConnectionDispatcherOptions`, `LongPollingOptions`, `WebSocketOptions`, and
//! `ConnectionOptions` with exact ASP.NET Core `Microsoft.AspNetCore.Http.Connections` defaults.

use std::{sync::Arc, time::Duration};

use dxn_signalr_protocol::Transports;
use dxn_signalr_server::{AuthenticationRefreshCallback, AuthorizationMetadata, ServerError};

/// Exact ASP.NET Core default `ApplicationMaxBufferSize` (`65_536` bytes = 64 KiB).
pub const DEFAULT_APPLICATION_MAX_BUFFER_SIZE: usize = 65_536;
/// Exact ASP.NET Core default `TransportMaxBufferSize` (`65_536` bytes = 64 KiB).
pub const DEFAULT_TRANSPORT_MAX_BUFFER_SIZE: usize = 65_536;
/// Exact ASP.NET Core default `TransportSendTimeout` (`10s`).
pub const DEFAULT_TRANSPORT_SEND_TIMEOUT: Duration = Duration::from_secs(10);
/// Exact ASP.NET Core default `LongPollingOptions.PollTimeout` (`90s`).
pub const DEFAULT_LONG_POLLING_POLL_TIMEOUT: Duration = Duration::from_secs(90);
/// Exact ASP.NET Core default `WebSocketOptions.CloseTimeout` (`5s`).
pub const DEFAULT_WEBSOCKET_CLOSE_TIMEOUT: Duration = Duration::from_secs(5);
/// Exact ASP.NET Core default `ConnectionOptions.DisconnectTimeout` (`15s`).
pub const DEFAULT_DISCONNECT_TIMEOUT: Duration = Duration::from_secs(15);

/// Subprotocol selection callback for WebSocket upgrades.
pub type SubProtocolSelector = Arc<dyn Fn(&[String]) -> Option<String> + Send + Sync>;

/// Long Polling transport configuration (ASP.NET Core `LongPollingOptions`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LongPollingOptions {
    /// Maximum duration a Long Polling `GET` waits for data before returning `200 OK` (`90s`).
    pub poll_timeout: Duration,
}

impl Default for LongPollingOptions {
    fn default() -> Self {
        Self {
            poll_timeout: DEFAULT_LONG_POLLING_POLL_TIMEOUT,
        }
    }
}

/// WebSockets transport configuration (ASP.NET Core `WebSocketOptions`).
#[derive(Clone)]
pub struct WebSocketOptions {
    /// Maximum time to wait for a peer WebSocket close frame (`5s`).
    pub close_timeout: Duration,
    /// Optional selector invoked with client-offered `Sec-WebSocket-Protocol` values.
    pub sub_protocol_selector: Option<SubProtocolSelector>,
}

impl std::fmt::Debug for WebSocketOptions {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WebSocketOptions")
            .field("close_timeout", &self.close_timeout)
            .field(
                "has_sub_protocol_selector",
                &self.sub_protocol_selector.is_some(),
            )
            .finish()
    }
}

impl Default for WebSocketOptions {
    fn default() -> Self {
        Self {
            close_timeout: DEFAULT_WEBSOCKET_CLOSE_TIMEOUT,
            sub_protocol_selector: None,
        }
    }
}

/// Connection manager options (ASP.NET Core `ConnectionOptions`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConnectionOptions {
    /// Time an inactive connection is kept alive before being disposed (`15s`).
    pub disconnect_timeout: Duration,
}

impl Default for ConnectionOptions {
    fn default() -> Self {
        Self {
            disconnect_timeout: DEFAULT_DISCONNECT_TIMEOUT,
        }
    }
}

/// Dispatcher options matching ASP.NET Core's `HttpConnectionDispatcherOptions` verbatim.
#[derive(Clone)]
pub struct HttpConnectionDispatcherOptions {
    /// Enabled transports bitmask (default: all transports).
    pub transports: Transports,
    /// Maximum buffer size between transport and application (`65_536`).
    pub application_max_buffer_size: usize,
    /// Maximum buffer size between application and transport (`65_536`).
    pub transport_max_buffer_size: usize,
    /// Maximum time allowed for a transport write before aborting (`10s`).
    pub transport_send_timeout: Duration,
    /// Minimum negotiate protocol version accepted (`0`).
    pub minimum_protocol_version: u8,
    /// Whether stateful reconnect is enabled (`false`).
    pub allow_stateful_reconnects: bool,
    /// Whether to close connections automatically when authentication expires (`false`).
    pub close_on_authentication_expiration: bool,
    /// Whether `POST /refresh` and auth-refresh callbacks are enabled (`false`).
    pub enable_authentication_refresh: bool,
    /// Whether Long Polling polls carrying a different standard identity fall back to legacy
    /// in-poll authentication refresh instead of requiring explicit `POST /refresh` (`false`).
    pub use_legacy_long_polling_authentication_refresh: bool,
    /// Optional callback deciding whether a refreshed principal may replace the current principal.
    pub on_authentication_refresh: Option<AuthenticationRefreshCallback>,
    /// Optional upper bound on advertised/accepted authentication expiration.
    pub maximum_authentication_expiration: Option<Duration>,
    /// Long Polling specific options.
    pub long_polling: LongPollingOptions,
    /// WebSockets specific options.
    pub web_sockets: WebSocketOptions,
    /// Authorization metadata configured on the endpoint options.
    pub authorization_data: Vec<AuthorizationMetadata>,
    /// Whether the underlying server supports WebSockets (default: `true`).
    pub websockets_supported: bool,
}

impl std::fmt::Debug for HttpConnectionDispatcherOptions {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HttpConnectionDispatcherOptions")
            .field("transports", &self.transports)
            .field(
                "application_max_buffer_size",
                &self.application_max_buffer_size,
            )
            .field("transport_max_buffer_size", &self.transport_max_buffer_size)
            .field("transport_send_timeout", &self.transport_send_timeout)
            .field("minimum_protocol_version", &self.minimum_protocol_version)
            .field("allow_stateful_reconnects", &self.allow_stateful_reconnects)
            .field(
                "close_on_authentication_expiration",
                &self.close_on_authentication_expiration,
            )
            .field(
                "enable_authentication_refresh",
                &self.enable_authentication_refresh,
            )
            .field(
                "maximum_authentication_expiration",
                &self.maximum_authentication_expiration,
            )
            .field("long_polling", &self.long_polling)
            .field("web_sockets", &self.web_sockets)
            .finish()
    }
}

impl Default for HttpConnectionDispatcherOptions {
    fn default() -> Self {
        Self {
            transports: Transports::all(),
            application_max_buffer_size: DEFAULT_APPLICATION_MAX_BUFFER_SIZE,
            transport_max_buffer_size: DEFAULT_TRANSPORT_MAX_BUFFER_SIZE,
            transport_send_timeout: DEFAULT_TRANSPORT_SEND_TIMEOUT,
            minimum_protocol_version: 0,
            allow_stateful_reconnects: false,
            close_on_authentication_expiration: false,
            enable_authentication_refresh: false,
            use_legacy_long_polling_authentication_refresh: false,
            on_authentication_refresh: None,
            maximum_authentication_expiration: None,
            long_polling: LongPollingOptions::default(),
            web_sockets: WebSocketOptions::default(),
            authorization_data: Vec::new(),
            websockets_supported: true,
        }
    }
}

impl HttpConnectionDispatcherOptions {
    /// Creates [`HttpConnectionDispatcherOptions`] with exact ASP.NET Core defaults.
    pub fn new() -> Self {
        Self::default()
    }

    /// Sets `application_max_buffer_size`, rejecting negative values (`i64 < 0`).
    pub fn set_application_max_buffer_size(&mut self, value: i64) -> Result<(), ServerError> {
        if value < 0 {
            return Err(ServerError::ArgumentOutOfRange {
                param: "application_max_buffer_size",
                message: "ApplicationMaxBufferSize cannot be negative.".to_string(),
            });
        }
        self.application_max_buffer_size = value as usize;
        Ok(())
    }

    /// Sets `transport_max_buffer_size`, rejecting negative values (`i64 < 0`).
    pub fn set_transport_max_buffer_size(&mut self, value: i64) -> Result<(), ServerError> {
        if value < 0 {
            return Err(ServerError::ArgumentOutOfRange {
                param: "transport_max_buffer_size",
                message: "TransportMaxBufferSize cannot be negative.".to_string(),
            });
        }
        self.transport_max_buffer_size = value as usize;
        Ok(())
    }

    /// Sets `maximum_authentication_expiration`, rejecting non-positive durations (`<= 0`).
    pub fn set_maximum_authentication_expiration(
        &mut self,
        value: Option<Duration>,
    ) -> Result<(), ServerError> {
        if let Some(d) = value {
            if d.is_zero() {
                return Err(ServerError::ArgumentOutOfRange {
                    param: "maximum_authentication_expiration",
                    message: "MaximumAuthenticationExpiration must be positive.".to_string(),
                });
            }
        }
        self.maximum_authentication_expiration = value;
        Ok(())
    }
}
