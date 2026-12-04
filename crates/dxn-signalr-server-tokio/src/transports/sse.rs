//! Server-Sent Events (SSE) transport and message formatter matching ASP.NET Core's
//! `ServerSentEventsServerTransport` and `ServerSentEventsMessageFormatter`.

use dxn_signalr_server::ServerError;

/// Content-Type header value emitted for SSE responses.
pub const SSE_CONTENT_TYPE: &str = "text/event-stream";
/// Initial SSE comment sent to flush headers (`:\r\n`).
pub const SSE_INITIAL_MESSAGE: &[u8] = b":\r\n";

const DATA_PREFIX: &[u8] = b"data: ";
const CRLF: &[u8] = b"\r\n";

/// Formats a single-segment text payload into SSE `data:` framing (`data: <line>\r\n...\r\n`).
///
/// Mirrors ASP.NET Core's `ServerSentEventsMessageFormatter.WriteMessageAsync` verbatim, including
/// empty payload handling (`\r\n`) and CRLF trimming across line breaks.
pub fn format_sse_message(payload: &[u8]) -> Result<Vec<u8>, ServerError> {
    if payload.is_empty() {
        return Ok(CRLF.to_vec());
    }

    if !payload.contains(&b'\n') {
        let mut out = Vec::with_capacity(DATA_PREFIX.len() + payload.len() + CRLF.len() * 2);
        out.extend_from_slice(DATA_PREFIX);
        out.extend_from_slice(payload);
        out.extend_from_slice(CRLF);
        out.extend_from_slice(CRLF);
        return Ok(out);
    }

    let lf_count = payload.iter().filter(|&&b| b == b'\n').count();
    let capacity = payload.len()
        + DATA_PREFIX.len()
        + CRLF.len() * 2
        + lf_count * (DATA_PREFIX.len() + CRLF.len() - 1);
    let mut out = Vec::with_capacity(capacity);

    let mut remaining = payload;
    loop {
        match remaining.iter().position(|&b| b == b'\n') {
            Some(lf_idx) => {
                let mut line = &remaining[..lf_idx];
                // Preserve exact ASP.NET Core CRLF trimming semantics: only trim trailing '\r'
                // when `line.len() > 1` (matches `ServerSentEventsMessageFormatter.ReadLine`).
                if line.len() > 1 && line.last() == Some(&b'\r') {
                    line = &line[..line.len() - 1];
                }
                out.extend_from_slice(DATA_PREFIX);
                out.extend_from_slice(line);
                out.extend_from_slice(CRLF);
                remaining = &remaining[lf_idx + 1..];
            }
            None => {
                out.extend_from_slice(DATA_PREFIX);
                out.extend_from_slice(remaining);
                out.extend_from_slice(CRLF);
                break;
            }
        }
    }

    out.extend_from_slice(CRLF);
    Ok(out)
}

/// Formats a multi-segment payload into SSE `data:` framing without allocating broken line splits
/// across segment boundaries.
pub fn format_sse_segments(segments: &[&[u8]]) -> Result<Vec<u8>, ServerError> {
    let total_len: usize = segments.iter().map(|s| s.len()).sum();
    if total_len == 0 {
        return Ok(CRLF.to_vec());
    }
    if segments.len() == 1 {
        return format_sse_message(segments[0]);
    }
    let mut combined = Vec::with_capacity(total_len);
    for seg in segments {
        combined.extend_from_slice(seg);
    }
    format_sse_message(&combined)
}

/// Detects whether an HTTP request's `Accept` header(s) select Server-Sent Events
/// (`text/event-stream`), matching `ServerSentEventsRequestDetectionTests`.
pub fn is_sse_request(accept_headers: &[&str]) -> bool {
    for header in accept_headers {
        for item in header.split(',') {
            let trimmed = item.trim();
            if trimmed.is_empty() || trimmed.contains(';') {
                continue;
            }
            let Some((media_type, subtype)) = trimmed.split_once('/') else {
                continue;
            };
            if subtype.contains('/') {
                continue;
            }
            if media_type.trim().eq_ignore_ascii_case("text")
                && subtype.trim().eq_ignore_ascii_case("event-stream")
            {
                return true;
            }
        }
    }
    false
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
    pub fn encode_stream(&self, messages: &[&[u8]]) -> Result<Vec<u8>, ServerError> {
        let mut out = Vec::from(SSE_INITIAL_MESSAGE);
        for msg in messages {
            let formatted = format_sse_message(msg)?;
            out.extend_from_slice(&formatted);
        }
        Ok(out)
    }
}
