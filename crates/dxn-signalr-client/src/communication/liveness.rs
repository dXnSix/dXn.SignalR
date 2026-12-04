//! Connection liveness shared by both targets, backed by `dxn-signalr-protocol`.

use std::time::Duration;

#[cfg(target_arch = "wasm32")]
pub(crate) use dxn_signalr_protocol::liveness::LivenessAction;
pub(crate) use dxn_signalr_protocol::liveness::{
    close_frame, ping_frame, ClockSource, LivenessClock, LivenessConfig, LivenessTracker,
    WakeCheck, LIVENESS_TICK,
};

use crate::error::Error;

/// The error of a suspension found at a wake (`WakeCheck::SuspendedDropped`): the server timeout,
/// as the official .NET client's `OnServerTimeout` reports it when its timer finds the deadline
/// passed, so the reconnection policy runs at once.
pub(crate) fn suspended_timeout(late_ms: u64, server_timeout: Duration) -> Error {
    log::warn!(
        "The app was suspended for about {} s and nothing arrived from the server for the server \
         timeout; the connection is considered lost",
        late_ms / 1_000
    );
    Error::timed_out(crate::TimeoutOperation::ServerTimeout, server_timeout)
}

/// Validates the server's handshake response and returns any coalesced trailing hub-message bytes.
pub(crate) fn parse_handshake_response(frame: &[u8]) -> Result<&[u8], Error> {
    dxn_signalr_protocol::handshake::parse_handshake_response(frame).map_err(Error::from)
}

#[cfg(test)]
mod liveness_client_tests {
    use std::time::Duration;

    use super::{parse_handshake_response, suspended_timeout};

    #[test]
    fn liveness_options_reach_the_connection_recipe() {
        let mut configuration =
            crate::client::ConnectionConfiguration::new("localhost".into(), "hub".into());
        configuration.with_keep_alive_interval(Duration::from_secs(1));
        configuration.with_server_timeout(Duration::from_secs(2));
        configuration.with_handshake_timeout(Duration::from_secs(3));
        configuration.with_connect_timeout(Duration::from_secs(4));
        let liveness = configuration.connection_recipe().liveness();
        assert_eq!(liveness.keep_alive_interval, Duration::from_secs(1));
        assert_eq!(liveness.server_timeout, Duration::from_secs(2));
        assert_eq!(liveness.handshake_timeout, Duration::from_secs(3));
        assert_eq!(liveness.connect_timeout, Duration::from_secs(4));
    }

    #[test]
    fn liveness_handshake_error_maps_to_client_handshake_kind() {
        let rejected = parse_handshake_response(
            b"{\"error\":\"Requested protocol 'x' is not available.\"}\x1e",
        )
        .unwrap_err();
        assert_eq!(rejected.kind(), crate::ErrorKind::Handshake);
        assert!(rejected.to_string().contains("not available"), "{rejected}");
    }

    #[test]
    fn suspension_drops_the_transport_with_the_server_timeout_as_dotnet() {
        let error = suspended_timeout(40_000, Duration::from_secs(30));
        assert_eq!(error.kind(), crate::ErrorKind::Timeout);
        assert_eq!(
            error.timeout_operation(),
            Some(crate::TimeoutOperation::ServerTimeout)
        );
        assert!(error.allows_reconnect(), "the reconnection policy runs");
        assert!(
            !crate::communication::common::resumes_transparently(&error),
            "as .NET, a server timeout is not resumed"
        );
    }
}
