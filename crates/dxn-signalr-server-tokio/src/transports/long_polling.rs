//! Long Polling server transport (`GET` poll, `POST` send, `DELETE` terminate), matching
//! ASP.NET Core's `LongPollingServerTransport`.

use std::time::Duration;

use dxn_signalr_server::ServerError;

use crate::options::LongPollingOptions;

/// Outcome of a single Long Polling `GET` request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LongPollingResponse {
    /// HTTP status code: `200` (data or poll timeout) or `204` (channel complete / closed).
    pub status: u16,
    /// Concatenated response payload bytes.
    pub body: Vec<u8>,
    /// Whether `Cache-Control: no-cache, no-store` headers were applied.
    pub has_no_cache_headers: bool,
}

/// Server-side Long Polling transport driver.
#[derive(Debug, Clone)]
pub struct LongPollingTransport {
    options: LongPollingOptions,
}

impl Default for LongPollingTransport {
    fn default() -> Self {
        Self::new(LongPollingOptions::default())
    }
}

impl LongPollingTransport {
    /// Creates a new [`LongPollingTransport`] with `options`.
    pub fn new(options: LongPollingOptions) -> Self {
        Self { options }
    }

    /// Returns the configured poll timeout.
    pub fn poll_timeout(&self) -> Duration {
        self.options.poll_timeout
    }

    /// Executes a single Long Polling receive cycle against `rx`, returning `204` when closed,
    /// `200` empty on timeout, or `200` with all immediately available frames combined.
    pub async fn poll_once(
        &self,
        _rx: &mut futures_channel::mpsc::Receiver<Vec<u8>>,
    ) -> Result<LongPollingResponse, ServerError> {
        todo!("Wave 2 (server-tokio): LongPollingTransport::poll_once")
    }
}
