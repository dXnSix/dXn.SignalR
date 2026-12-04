//! Re-exports of the shared `dxn-signalr-protocol` wire layer for internal client modules.

#[cfg(all(
    not(target_arch = "wasm32"),
    feature = "messagepack",
    any(test, feature = "bench-internals")
))]
pub(crate) use dxn_signalr_protocol::msgpack;
pub(crate) use dxn_signalr_protocol::{
    codec, framing, handshake, hub_protocol, invoke, messages, negotiate, stateful,
};
