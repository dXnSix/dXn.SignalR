//! Long Polling server transport (`GET` poll, `POST` send, `DELETE` terminate), matching
//! ASP.NET Core's `LongPollingServerTransport`.

use std::{sync::Arc, time::Duration};

use dxn_signalr_server::{CancellationToken, RawFrame, ServerError};
use futures_util::StreamExt;
use tokio::sync::Notify;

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
        rx: &mut futures_channel::mpsc::Receiver<Vec<u8>>,
    ) -> Result<LongPollingResponse, ServerError> {
        match tokio::time::timeout(self.options.poll_timeout, rx.next()).await {
            Err(_) => Ok(LongPollingResponse {
                status: 200,
                body: Vec::new(),
                has_no_cache_headers: true,
            }),
            Ok(None) => Ok(LongPollingResponse {
                status: 204,
                body: Vec::new(),
                has_no_cache_headers: true,
            }),
            Ok(Some(first)) => {
                let mut body = first;
                while let Ok(next) = rx.try_recv() {
                    body.extend_from_slice(&next);
                }
                Ok(LongPollingResponse {
                    status: 200,
                    body,
                    has_no_cache_headers: true,
                })
            }
        }
    }

    /// Executes a Long Polling receive cycle against a connection's [`RawFrame`] outbound receiver
    /// with supersede/termination cancellation support.
    pub async fn poll_raw_frames(
        &self,
        rx: &mut futures_channel::mpsc::Receiver<RawFrame>,
        cancel: CancellationToken,
    ) -> Result<LongPollingResponse, ServerError> {
        if cancel.is_cancelled() {
            return Ok(LongPollingResponse {
                status: 204,
                body: Vec::new(),
                has_no_cache_headers: true,
            });
        }

        let cancel_notify = Arc::new(Notify::new());
        let notify_clone = cancel_notify.clone();
        cancel.register(move || notify_clone.notify_one());

        let timeout_fut = tokio::time::sleep(self.options.poll_timeout);
        tokio::pin!(timeout_fut);

        tokio::select! {
            biased;
            item = rx.next() => {
                match item {
                    None => Ok(LongPollingResponse {
                        status: 204,
                        body: Vec::new(),
                        has_no_cache_headers: true,
                    }),
                    Some(first) => {
                        let mut body = first.into_bytes();
                        while let Ok(next) = rx.try_recv() {
                            body.extend_from_slice(next.as_bytes());
                        }
                        Ok(LongPollingResponse {
                            status: 200,
                            body,
                            has_no_cache_headers: true,
                        })
                    }
                }
            }
            _ = cancel_notify.notified() => {
                Ok(LongPollingResponse {
                    status: 204,
                    body: Vec::new(),
                    has_no_cache_headers: true,
                })
            }
            _ = &mut timeout_fut => {
                Ok(LongPollingResponse {
                    status: 200,
                    body: Vec::new(),
                    has_no_cache_headers: true,
                })
            }
        }
    }
}
