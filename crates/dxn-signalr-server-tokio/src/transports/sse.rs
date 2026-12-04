//! Server-Sent Events (SSE) transport and message formatter matching ASP.NET Core's
//! `ServerSentEventsServerTransport` and `ServerSentEventsMessageFormatter`.

use dxn_signalr_server::ServerError;

/// Content-Type header value emitted for SSE responses.
pub const SSE_CONTENT_TYPE: &str = "text/event-stream";
/// Initial SSE comment sent to flush headers (`:\r\n`).
pub const SSE_INITIAL_MESSAGE: &[u8] = b":\r\n";

/// Formats a single-segment text payload into SSE `data:` framing (`data: <line>\r\n...\r\n`).
pub fn format_sse_message(_payload: &[u8]) -> Result<Vec<u8>, ServerError> {
    todo!("Wave 2 (server-tokio): format_sse_message")
}

/// Formats a multi-segment payload into SSE `data:` framing without allocating intermediate
/// broken line splits.
pub fn format_sse_segments(_segments: &[&[u8]]) -> Result<Vec<u8>, ServerError> {
    todo!("Wave 2 (server-tokio): format_sse_segments")
}

/// Detects whether an HTTP request's `Accept` header(s) select Server-Sent Events
/// (`text/event-stream`), matching `ServerSentEventsRequestDetectionTests`.
pub fn is_sse_request(_accept_headers: &[&str]) -> bool {
    todo!("Wave 2 (server-tokio): is_sse_request")
}

/// Server-side Server-Sent Events transport driver.
#[derive(Debug, Default, Clone)]
pub struct ServerSentEventsTransport;

impl ServerSentEventsTransport {
    /// Creates a new [`ServerSentEventsTransport`].
    pub fn new() -> Self {
        Self
    }

    /// Formats a stream of outgoing text frames into a complete SSE response body (prefixed with
    /// `:\r\n`).
    pub fn encode_stream(&self, _messages: &[&[u8]]) -> Result<Vec<u8>, ServerError> {
        todo!("Wave 2 (server-tokio): ServerSentEventsTransport::encode_stream")
    }
}
