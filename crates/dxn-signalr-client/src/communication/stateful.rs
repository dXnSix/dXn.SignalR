//! Stateful reconnect replay buffer re-exported from `dxn-signalr-protocol`.

#[cfg(any(not(target_arch = "wasm32"), test))]
pub(crate) use dxn_signalr_protocol::stateful::STALE_TRANSPORT;
pub(crate) use dxn_signalr_protocol::{
    codec::SerializedFrame,
    stateful::{StatefulMessageBuffer, TrackResult},
};
