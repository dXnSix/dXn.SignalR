//! `POST /<hub>/refresh` authentication refresh endpoint handler (`RefreshHandler`).

use dxn_signalr_server::{ClaimsPrincipal, ServerError};
use serde::Serialize;

use crate::{
    manager::{HttpConnectionManager, HttpConnectionStatus, UserUpdateResult},
    negotiate::{apply_maximum_authentication_expiration, compute_token_lifetime_seconds},
    options::HttpConnectionDispatcherOptions,
};

/// HTTP header carrying the SignalR connection token for `POST /refresh`.
pub const HEADER_CONNECTION_TOKEN: &str = "X-SignalR-Connection-Token";

/// Handles `POST /<hub>/refresh` requests, updating a connection's principal and expiration.
#[derive(Debug, Default, Clone, Copy)]
pub struct RefreshHandler;

/// Result returned by [`RefreshHandler::handle_refresh`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RefreshHttpResponse {
    /// HTTP status code (`200`, `400`, `403`, `404`, `405`).
    pub status: u16,
    /// Optional JSON response body (e.g. `{"tokenLifetimeSeconds": 300}`).
    pub body: Vec<u8>,
}

#[derive(Serialize)]
struct RefreshErrorPayload<'a> {
    error: &'a str,
}

#[derive(Serialize)]
struct RefreshOkPayload {
    #[serde(
        rename = "tokenLifetimeSeconds",
        skip_serializing_if = "Option::is_none"
    )]
    token_lifetime_seconds: Option<u64>,
}

fn json_error(status: u16, error: &str) -> Result<RefreshHttpResponse, ServerError> {
    let body = serde_json::to_vec(&RefreshErrorPayload { error })
        .map_err(|e| ServerError::Internal(e.to_string()))?;
    Ok(RefreshHttpResponse { status, body })
}

impl RefreshHandler {
    /// Executes a `POST /refresh` request (or rejects non-POST with `405 Method Not Allowed`).
    #[allow(clippy::too_many_arguments)]
    pub async fn handle_refresh(
        manager: &HttpConnectionManager,
        endpoint_key: &str,
        options: &HttpConnectionDispatcherOptions,
        method: &str,
        header_connection_token: Option<&str>,
        _query_connection_token: Option<&str>,
        incoming_user: Option<ClaimsPrincipal>,
        authenticate_result_present: bool,
        now_ms: i64,
    ) -> Result<RefreshHttpResponse, ServerError> {
        if !method.eq_ignore_ascii_case("POST") {
            return Ok(RefreshHttpResponse {
                status: 405,
                body: Vec::new(),
            });
        }

        if !options.enable_authentication_refresh {
            return json_error(404, "refresh_disabled");
        }

        // Unlike transport requests, /refresh requires the private connection token strictly in
        // the `X-SignalR-Connection-Token` header (never query string).
        let Some(token) = header_connection_token.filter(|t| !t.is_empty()) else {
            return json_error(400, "missing_connection_token");
        };

        let Some(connection) = manager.try_get_connection_for_endpoint(token, endpoint_key) else {
            return json_error(404, "connection_not_found");
        };

        if connection.status() == HttpConnectionStatus::Disposed {
            return json_error(404, "connection_not_found");
        }

        // Negotiate v0 connections have no secret token (`connection_id == connection_token`).
        if connection.connection_id == connection.connection_token {
            return json_error(400, "unsupported_negotiate_version");
        }

        let new_principal = incoming_user.unwrap_or_else(ClaimsPrincipal::anonymous);
        if connection.has_windows_identity_user() || new_principal.is_windows() {
            return json_error(400, "windows_identity_not_supported");
        }

        // Before the first transport GET establishes connection.user, the negotiate principal is
        // the connection identity and refresh policies must not bypass that initial binding.
        if connection.user().is_none()
            && connection.has_negotiated_user()
            && !connection.is_user_associated_with_connection(Some(&new_principal))
        {
            return json_error(403, "user_changed");
        }

        let new_expiration_ms = if !authenticate_result_present {
            None
        } else {
            apply_maximum_authentication_expiration(new_principal.expires_utc_ms, options, now_ms)
        };

        let update_result = connection
            .update_user_with_policy(
                new_principal.clone(),
                new_expiration_ms,
                options.on_authentication_refresh.as_ref(),
            )
            .await?;

        match update_result {
            UserUpdateResult::Rejected => return json_error(403, "user_changed"),
            UserUpdateResult::AdditionalPolicyRejected => {
                return json_error(403, "permission_change_rejected")
            }
            UserUpdateResult::Stale => {
                if !connection.is_user_associated_with_connection(Some(&new_principal)) {
                    return json_error(403, "user_changed");
                }
            }
            UserUpdateResult::Updated => {}
        }

        let token_lifetime_seconds = compute_token_lifetime_seconds(new_expiration_ms, now_ms);
        let body = serde_json::to_vec(&RefreshOkPayload {
            token_lifetime_seconds,
        })
        .map_err(|e| ServerError::Internal(e.to_string()))?;

        Ok(RefreshHttpResponse { status: 200, body })
    }
}
