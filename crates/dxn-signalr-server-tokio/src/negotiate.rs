//! `/negotiate` endpoint handler (`NegotiateHandler`).

use dxn_signalr_protocol::{
    NegotiateError, NegotiatePayload, NegotiateProtocol, NegotiateRedirect, NegotiateResponseV0,
    NegotiateResponseV1, TransferFormat, TransportKind, TransportSpec,
};
use dxn_signalr_server::{ClaimsPrincipal, ServerError};

use crate::{
    manager::{HttpConnectionContext, HttpConnectionManager},
    options::HttpConnectionDispatcherOptions,
};

/// Highest negotiate protocol version supported by this server (`1`).
pub const MAX_NEGOTIATE_PROTOCOL_VERSION: u8 = 1;

/// Applies `options.maximum_authentication_expiration` safely without overflowing `i64`.
///
/// `None` represents "no expiration" (`DateTimeOffset.MaxValue` in ASP.NET Core).
pub(crate) fn apply_maximum_authentication_expiration(
    expiration_ms: Option<i64>,
    options: &HttpConnectionDispatcherOptions,
    now_ms: i64,
) -> Option<i64> {
    let Some(max_dur) = options.maximum_authentication_expiration else {
        return expiration_ms;
    };
    let max_ms_u128 = max_dur.as_millis();
    let max_headroom = (i64::MAX as i128).saturating_sub(now_ms as i128);
    let capped = if (max_ms_u128 as i128) >= max_headroom {
        None
    } else {
        Some(now_ms.saturating_add(max_ms_u128 as i64))
    };
    match (expiration_ms, capped) {
        (Some(exp), Some(cap)) => Some(exp.min(cap)),
        (Some(exp), None) => Some(exp),
        (None, Some(cap)) => Some(cap),
        (None, None) => None,
    }
}

/// Computes `tokenLifetimeSeconds` clamped to `i32::MAX`, returning `None` when absent or `<= 0`.
pub(crate) fn compute_token_lifetime_seconds(
    expiration_ms: Option<i64>,
    now_ms: i64,
) -> Option<u64> {
    let exp_ms = expiration_ms?;
    let diff_ms = exp_ms.saturating_sub(now_ms);
    if diff_ms <= 0 {
        return None;
    }
    let secs = ((diff_ms as f64) / 1000.0).min(i32::MAX as f64) as u64;
    if secs == 0 {
        None
    } else {
        Some(secs)
    }
}

/// Handles `POST /<hub>/negotiate` requests, producing ASP.NET Core SignalR v0/v1 JSON responses.
#[derive(Debug, Default, Clone, Copy)]
pub struct NegotiateHandler;

impl NegotiateHandler {
    /// Builds a [`NegotiatePayload`] for a newly reserved connection, filtering transports by
    /// `options` and optionally advertising `useStatefulReconnect` and `tokenLifetimeSeconds`.
    pub fn build_response(
        connection: &HttpConnectionContext,
        options: &HttpConnectionDispatcherOptions,
        requested_version: u8,
        client_requested_stateful_reconnect: bool,
        now_ms: i64,
    ) -> Result<NegotiatePayload, ServerError> {
        let mut available_transports = Vec::new();
        if options.transports.contains(TransportKind::WebSockets) && options.websockets_supported {
            available_transports.push(TransportSpec {
                transport: TransportKind::WebSockets.name().to_string(),
                transfer_formats: Self::supported_transfer_formats(TransportKind::WebSockets)
                    .into_iter()
                    .map(|f| f.name().to_string())
                    .collect(),
            });
        }
        if options.transports.contains(TransportKind::ServerSentEvents) {
            available_transports.push(TransportSpec {
                transport: TransportKind::ServerSentEvents.name().to_string(),
                transfer_formats: Self::supported_transfer_formats(TransportKind::ServerSentEvents)
                    .into_iter()
                    .map(|f| f.name().to_string())
                    .collect(),
            });
        }
        if options.transports.contains(TransportKind::LongPolling) {
            available_transports.push(TransportSpec {
                transport: TransportKind::LongPolling.name().to_string(),
                transfer_formats: Self::supported_transfer_formats(TransportKind::LongPolling)
                    .into_iter()
                    .map(|f| f.name().to_string())
                    .collect(),
            });
        }

        let use_stateful_reconnect =
            options.allow_stateful_reconnects && client_requested_stateful_reconnect;

        let token_lifetime_seconds =
            if options.enable_authentication_refresh && !connection.has_windows_identity_user() {
                compute_token_lifetime_seconds(connection.authentication_expiration_ms(), now_ms)
            } else {
                None
            };

        let version = requested_version.min(MAX_NEGOTIATE_PROTOCOL_VERSION);
        if version == 0 {
            Ok(NegotiatePayload::V0(NegotiateResponseV0 {
                connection_id: connection.connection_id.clone(),
                negotiate_version: 0,
                available_transports,
                use_stateful_reconnect,
                token_lifetime_seconds,
            }))
        } else {
            Ok(NegotiatePayload::V1(NegotiateResponseV1 {
                connection_id: connection.connection_id.clone(),
                connection_token: connection.connection_token.clone(),
                negotiate_version: version,
                available_transports,
                use_stateful_reconnect,
                token_lifetime_seconds,
            }))
        }
    }

    /// Executes a complete `/negotiate` request against `manager`.
    pub fn handle_negotiate(
        manager: &HttpConnectionManager,
        endpoint_key: &str,
        options: &HttpConnectionDispatcherOptions,
        negotiate_version_query: Option<&str>,
        use_stateful_reconnect: bool,
        user: Option<ClaimsPrincipal>,
        now_ms: i64,
    ) -> Result<(u16, Vec<u8>), ServerError> {
        let has_auth_result = user
            .as_ref()
            .is_some_and(|u| u.expires_utc_ms.is_some() || u.is_authenticated());
        Self::handle_negotiate_with_auth_result(
            manager,
            endpoint_key,
            options,
            negotiate_version_query,
            use_stateful_reconnect,
            user,
            has_auth_result,
            now_ms,
        )
    }

    /// Executes a complete `/negotiate` request with explicit `authenticate_result_present` state.
    #[allow(clippy::too_many_arguments)]
    pub fn handle_negotiate_with_auth_result(
        manager: &HttpConnectionManager,
        endpoint_key: &str,
        options: &HttpConnectionDispatcherOptions,
        negotiate_version_query: Option<&str>,
        use_stateful_reconnect: bool,
        user: Option<ClaimsPrincipal>,
        authenticate_result_present: bool,
        now_ms: i64,
    ) -> Result<(u16, Vec<u8>), ServerError> {
        let mut error_msg: Option<String> = None;
        let mut client_protocol_version: u8 = 0;

        if let Some(raw_ver) = negotiate_version_query {
            match raw_ver.parse::<i32>() {
                Err(_) => {
                    error_msg =
                        Some("The client requested a non-integer protocol version.".to_string());
                }
                Ok(parsed) if parsed < i32::from(options.minimum_protocol_version) => {
                    error_msg = Some(format!(
                        "The client requested version '{parsed}', but the server does not support this version."
                    ));
                }
                Ok(parsed) => {
                    client_protocol_version = if parsed > i32::from(MAX_NEGOTIATE_PROTOCOL_VERSION)
                    {
                        MAX_NEGOTIATE_PROTOCOL_VERSION
                    } else {
                        parsed as u8
                    };
                }
            }
        } else if options.minimum_protocol_version > 0 {
            error_msg = Some(
                "The client requested version '0', but the server does not support this version."
                    .to_string(),
            );
        }

        if let Some(err) = error_msg {
            let payload = NegotiatePayload::Error(NegotiateError { error: err });
            let bytes = NegotiateProtocol::write_response(&payload)?;
            return Ok((200, bytes));
        }

        let effective_stateful = options.allow_stateful_reconnects && use_stateful_reconnect;
        let connection = manager.create_connection_with_options(
            client_protocol_version,
            endpoint_key,
            options,
            effective_stateful,
            user.clone(),
            true,
        );

        if options.enable_authentication_refresh
            && authenticate_result_present
            && !connection.has_windows_identity_user()
        {
            let raw_exp = user.as_ref().and_then(|u| u.expires_utc_ms);
            let effective_exp = apply_maximum_authentication_expiration(raw_exp, options, now_ms);
            connection.set_authentication_expiration_ms(effective_exp);
        }

        let payload = Self::build_response(
            &connection,
            options,
            client_protocol_version,
            use_stateful_reconnect,
            now_ms,
        )?;
        let bytes = NegotiateProtocol::write_response(&payload)?;
        Ok((200, bytes))
    }

    /// Builds a JSON redirect negotiate response (`{"url": ..., "accessToken": ...}`).
    pub fn redirect_response(
        url: impl Into<String>,
        access_token: Option<String>,
    ) -> Result<(u16, Vec<u8>), ServerError> {
        let payload = NegotiatePayload::Redirect(NegotiateRedirect {
            url: url.into(),
            access_token,
        });
        let bytes = NegotiateProtocol::write_response(&payload)?;
        Ok((200, bytes))
    }

    /// Returns the supported [`TransferFormat`]s for `transport`.
    pub fn supported_transfer_formats(transport: TransportKind) -> Vec<TransferFormat> {
        match transport {
            TransportKind::WebSockets | TransportKind::LongPolling => {
                vec![TransferFormat::Text, TransferFormat::Binary]
            }
            TransportKind::ServerSentEvents => vec![TransferFormat::Text],
            _ => Vec::new(),
        }
    }
}
