//! Runtime-agnostic observability / distributed tracing observer for hub invocations and
//! lifecycle hooks (mirrors ASP.NET Core's `HubConnectionHandlerTests.Activity` spans & W3C
//! `traceparent`/`tracestate` propagation).

use std::collections::BTreeMap;

use dxn_signalr_protocol::MaybeSendSync;

/// Structured activity span recorded for a hub lifecycle event or method invocation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HubActivityEvent {
    /// Span operation name (e.g. `"{HubName}/{MethodName}"`, `"OnConnectedAsync"`, `"OnDisconnectedAsync"`).
    pub name: String,
    /// Optional W3C `traceparent` header extracted from invocation headers.
    pub traceparent: Option<String>,
    /// Optional W3C `tracestate` header extracted from invocation headers.
    pub tracestate: Option<String>,
    /// Structured span tags (e.g. `rpc.system`, `rpc.service`, `rpc.method`, `server.address`, `server.port`).
    pub tags: BTreeMap<String, String>,
    /// Error status message if the invocation or lifecycle hook failed.
    pub error: Option<String>,
}

/// Observer invoked whenever the hub dispatcher records a tracing activity span.
pub trait HubActivityObserver: MaybeSendSync {
    /// Called when an activity span finishes.
    fn on_activity(&self, event: HubActivityEvent);
}
