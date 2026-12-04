//! WebSockets server transport (HTTP/1.1 Upgrade + HTTP/2 Extended CONNECT RFC 8441),
//! matching ASP.NET Core's `WebSocketsServerTransport`.

use std::{sync::Arc, time::Duration};

use base64::{engine::general_purpose::STANDARD, Engine as _};
use dxn_signalr_protocol::TransferFormat;
use dxn_signalr_server::{CancellationToken, RawFrame, ServerError};
use futures_util::{SinkExt, StreamExt};
use sha1_smol::Sha1;
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::sync::Notify;
use tokio_websockets::{CloseCode, Message, WebSocketStream};

use crate::{manager::HttpConnectionContext, options::WebSocketOptions};

/// RFC 6455 Section 1.3 WebSocket accept GUID.
const WEBSOCKET_GUID: &str = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11";

/// WebSocket wire frame type selected from [`TransferFormat`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WebSocketMessageKind {
    /// UTF-8 text WebSocket frame.
    Text,
    /// Binary WebSocket frame.
    Binary,
}

/// Computes the RFC 6455 `Sec-WebSocket-Accept` response header value for `sec_websocket_key`.
pub fn compute_websocket_accept_key(sec_websocket_key: &str) -> String {
    let mut sha1 = Sha1::new();
    sha1.update(sec_websocket_key.trim().as_bytes());
    sha1.update(WEBSOCKET_GUID.as_bytes());
    STANDARD.encode(sha1.digest().bytes())
}

/// Detects whether an HTTP/1.1 Upgrade or HTTP/2 Extended CONNECT (RFC 8441) request is a
/// WebSocket upgrade request.
pub fn is_websocket_upgrade_headers(
    method: &str,
    headers: &http::HeaderMap,
    extended_connect_protocol: Option<&str>,
) -> bool {
    if method.eq_ignore_ascii_case("CONNECT") {
        return extended_connect_protocol
            .is_some_and(|proto| proto.eq_ignore_ascii_case("websocket"));
    }

    if !method.eq_ignore_ascii_case("GET") {
        return false;
    }

    let has_upgrade = headers
        .get_all(http::header::UPGRADE)
        .iter()
        .filter_map(|v| v.to_str().ok())
        .any(|v| {
            v.split(',')
                .any(|tok| tok.trim().eq_ignore_ascii_case("websocket"))
        });

    let has_connection_upgrade = headers
        .get_all(http::header::CONNECTION)
        .iter()
        .filter_map(|v| v.to_str().ok())
        .any(|v| {
            v.split(',')
                .any(|tok| tok.trim().eq_ignore_ascii_case("upgrade"))
        });

    let has_key = headers.contains_key(http::header::SEC_WEBSOCKET_KEY);

    has_upgrade && has_connection_upgrade && has_key
}

/// Parses comma-separated `Sec-WebSocket-Protocol` offered values from request headers.
pub fn parse_offered_sub_protocols(headers: &http::HeaderMap) -> Vec<String> {
    headers
        .get_all(http::header::SEC_WEBSOCKET_PROTOCOL)
        .iter()
        .filter_map(|v| v.to_str().ok())
        .flat_map(|v| v.split(','))
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToString::to_string)
        .collect()
}

/// Server-side WebSockets transport driver.
#[derive(Debug, Clone)]
pub struct WebSocketsTransport {
    options: WebSocketOptions,
}

impl Default for WebSocketsTransport {
    fn default() -> Self {
        Self::new(WebSocketOptions::default())
    }
}

impl WebSocketsTransport {
    /// Creates a new [`WebSocketsTransport`] with `options`.
    pub fn new(options: WebSocketOptions) -> Self {
        Self { options }
    }

    /// Returns the configured WebSocket close timeout.
    pub fn close_timeout(&self) -> Duration {
        self.options.close_timeout
    }

    /// Resolves the WebSocket frame type for a negotiated [`TransferFormat`].
    pub fn message_kind_for_format(format: TransferFormat) -> WebSocketMessageKind {
        match format {
            TransferFormat::Text => WebSocketMessageKind::Text,
            TransferFormat::Binary => WebSocketMessageKind::Binary,
        }
    }

    /// Invokes the configured `sub_protocol_selector`, if any.
    pub fn select_sub_protocol(&self, offered: &[String]) -> Option<String> {
        self.options
            .sub_protocol_selector
            .as_ref()
            .and_then(|selector| selector(offered))
    }

    /// Validates that `format` is supported by WebSockets (`Text` or `Binary`).
    pub fn validate_transfer_format(&self, format: TransferFormat) -> Result<(), ServerError> {
        match format {
            TransferFormat::Text | TransferFormat::Binary => Ok(()),
        }
    }

    /// Formats the SignalR client `User-Agent` header matching ASP.NET Core's
    /// `Constants.ConstructUserAgent`.
    pub fn construct_user_agent(
        major: u32,
        minor: u32,
        detailed_version: &str,
        os: &str,
        runtime: &str,
        runtime_version: &str,
    ) -> String {
        let detailed = if detailed_version.is_empty() {
            "Unknown Version"
        } else {
            detailed_version
        };
        let os_str = if os.is_empty() { "Unknown OS" } else { os };
        let rt_ver = if runtime_version.is_empty() {
            "Unknown Runtime Version"
        } else {
            runtime_version
        };
        format!("Microsoft SignalR/{major}.{minor} ({detailed}; {os_str}; {runtime}; {rt_ver})")
    }

    /// Pumps a live upgraded `tokio-websockets` server stream bidirectionally against
    /// `connection`, honoring `close_timeout`, `TransferFormat`, and stateful reconnect
    /// cancellation.
    ///
    /// Returns `Ok(true)` if the peer closed gracefully with a WebSocket Close frame, or
    /// `Ok(false)` on abnormal disconnect, timeout, or cancellation (allowing stateful reconnect
    /// to keep the connection alive).
    pub async fn run_stream<S>(
        &self,
        stream: WebSocketStream<S>,
        connection: Arc<HttpConnectionContext>,
        cancel: CancellationToken,
    ) -> Result<bool, ServerError>
    where
        S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
    {
        let (mut ws_sink, mut ws_stream) = stream.split();
        let close_timeout = self.options.close_timeout;

        let cancel_notify = Arc::new(Notify::new());
        let notify_clone = cancel_notify.clone();
        cancel.register(move || notify_clone.notify_one());

        let abort_token = connection.connection_aborted();
        let abort_notify = Arc::new(Notify::new());
        let abort_clone = abort_notify.clone();
        abort_token.register(move || abort_clone.notify_one());

        let mut outbound_rx = connection.lock_outbound_rx().await;
        let mut graceful_close = false;
        let mut app_failed = false;

        loop {
            tokio::select! {
                _ = cancel_notify.notified() => {
                    // Superseded (e.g. stateful reconnect socket swap) or shutdown.
                    let _ = ws_sink.send(Message::close(Some(CloseCode::NORMAL_CLOSURE), "")).await;
                    let _ = ws_sink.flush().await;
                    break;
                }
                _ = abort_notify.notified() => {
                    let _ = ws_sink.send(Message::close(Some(CloseCode::NORMAL_CLOSURE), "")).await;
                    let _ = ws_sink.flush().await;
                    break;
                }
                inbound_opt = ws_stream.next() => {
                    match inbound_opt {
                        Some(Ok(msg)) => {
                            if msg.is_close() {
                                graceful_close = true;
                                connection.complete_inbound();
                                // Drain any remaining application output within close_timeout.
                                let _ = tokio::time::timeout(close_timeout, async {
                                    while let Some(frame) = outbound_rx.next().await {
                                        let kind = Self::message_kind_for_format(connection.transfer_format());
                                        let out_msg = frame_to_ws_message(frame, kind);
                                        if ws_sink.send(out_msg).await.is_err() {
                                            break;
                                        }
                                    }
                                    let _ = ws_sink.send(Message::close(Some(CloseCode::NORMAL_CLOSURE), "")).await;
                                    let _ = ws_sink.flush().await;
                                }).await;
                                break;
                            } else if msg.is_ping() {
                                let payload = msg.into_payload();
                                let _ = ws_sink.send(Message::pong(payload)).await;
                            } else if msg.is_pong() {
                                // Ignore unsolicited pongs.
                            } else if msg.is_text() {
                                if let Some(text) = msg.as_text() {
                                    if connection.write_inbound(RawFrame::Text(text.to_string())).await.is_err() {
                                        break;
                                    }
                                }
                            } else if msg.is_binary() {
                                let bytes = msg.into_payload().to_vec();
                                if connection.write_inbound(RawFrame::Binary(bytes)).await.is_err() {
                                    break;
                                }
                            }
                        }
                        Some(Err(_)) | None => {
                            // Abnormal disconnect (premature close without Close frame).
                            graceful_close = false;
                            break;
                        }
                    }
                }
                outbound_opt = outbound_rx.next() => {
                    match outbound_opt {
                        Some(frame) => {
                            let len = frame.as_bytes().len();
                            connection.on_outbound_consumed(len);
                            let kind = Self::message_kind_for_format(connection.transfer_format());
                            let ws_msg = frame_to_ws_message(frame, kind);
                            if ws_sink.send(ws_msg).await.is_err() {
                                break;
                            }
                        }
                        None => {
                            // Application finished; check whether it closed with an error.
                            let close_code = match connection.outbound_close_info() {
                                Some((1011, _)) => {
                                    app_failed = true;
                                    CloseCode::INTERNAL_SERVER_ERROR
                                }
                                _ => CloseCode::NORMAL_CLOSURE,
                            };
                            let _ = ws_sink.send(Message::close(Some(close_code), "")).await;
                            let _ = ws_sink.flush().await;

                            // Wait up to `close_timeout` for peer's reciprocal Close frame.
                            let _ = tokio::time::timeout(close_timeout, async {
                                while let Some(Ok(msg)) = ws_stream.next().await {
                                    if msg.is_close() {
                                        graceful_close = true;
                                        break;
                                    }
                                }
                            }).await;
                            break;
                        }
                    }
                }
            }
        }

        if app_failed {
            return Err(ServerError::Internal(
                "application terminated WebSocket connection with error".to_string(),
            ));
        }

        Ok(graceful_close)
    }
}

fn frame_to_ws_message(frame: RawFrame, kind: WebSocketMessageKind) -> Message {
    match kind {
        WebSocketMessageKind::Text => match frame {
            RawFrame::Text(s) => Message::text(s),
            RawFrame::Binary(b) => match String::from_utf8(b) {
                Ok(s) => Message::text(s),
                Err(e) => Message::binary(e.into_bytes()),
            },
        },
        WebSocketMessageKind::Binary => Message::binary(frame.into_bytes()),
    }
}
