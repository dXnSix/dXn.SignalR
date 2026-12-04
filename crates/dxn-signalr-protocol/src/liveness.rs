//! Connection liveness tracking: keep-alive pings, peer-timeout detection, suspension detection,
//! and protocol-specific control frames (`Ping` and empty `Close`).

use std::time::Duration;

use crate::{codec::SerializedFrame, hub_protocol::HubProtocolKind};

/// Keep-alive, server-timeout, handshake-timeout, and connection-setup durations (matching the
/// official SignalR clients' defaults).
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct LivenessConfig {
    /// Keep-alive ping interval (default 15 s).
    pub keep_alive_interval: Duration,
    /// Timeout before a silent peer is considered disconnected (default 30 s).
    pub server_timeout: Duration,
    /// Handshake completion timeout (default 15 s).
    pub handshake_timeout: Duration,
    /// Bounds each negotiate request and transport open (default 120 s).
    pub connect_timeout: Duration,
    /// Bounds how long graceful `stop` waits for transport close (default 5 s).
    pub close_timeout: Duration,
    /// Maximum Long Polling poll hold duration (default 100 s).
    pub long_polling_timeout: Duration,
}

impl Default for LivenessConfig {
    fn default() -> Self {
        Self {
            keep_alive_interval: Duration::from_secs(15),
            server_timeout: Duration::from_secs(30),
            handshake_timeout: Duration::from_secs(15),
            connect_timeout: Duration::from_secs(120),
            close_timeout: Duration::from_secs(5),
            long_polling_timeout: Duration::from_secs(100),
        }
    }
}

/// The official .NET client checks its liveness timers once per second, so a zero keep-alive
/// interval or server timeout acts as one second.
const ZERO_TIMER: Duration = Duration::from_secs(1);

fn timer(value: Duration) -> Duration {
    if value.is_zero() {
        ZERO_TIMER
    } else {
        value
    }
}

impl LivenessConfig {
    /// Reports configuration combinations that cannot work reliably.
    pub fn warnings(&self) -> Vec<String> {
        let mut warnings = Vec::new();
        for (name, value) in [
            ("keep-alive interval", self.keep_alive_interval),
            ("server timeout", self.server_timeout),
        ] {
            if value.is_zero() {
                warnings.push(format!(
                    "the {name} is zero; it acts as {ZERO_TIMER:?}, the official .NET client's timer tick"
                ));
            }
        }
        for (name, value) in [
            ("handshake timeout", self.handshake_timeout),
            ("connect timeout", self.connect_timeout),
        ] {
            if value.is_zero() {
                warnings.push(format!(
                    "the {name} is zero, so every connection attempt times out at once"
                ));
            }
        }
        let keep_alive = timer(self.keep_alive_interval);
        let server_timeout = timer(self.server_timeout);
        if server_timeout <= keep_alive {
            warnings.push(format!(
                "the server timeout ({server_timeout:?}) is not greater than the keep-alive \
                 interval ({keep_alive:?}), so the connection is considered lost whenever the \
                 server is idle; the server's keep-alive interval should be well below the \
                 client's server timeout (the defaults are 15 s and 30 s)"
            ));
        }
        warnings
    }

    /// Logs every warning from [`warnings`](Self::warnings) via `log::warn!`.
    pub fn warn(&self) {
        for warning in self.warnings() {
            log::warn!("{warning}");
        }
    }
}

/// The clock sources a [`LivenessClock`] reads, in milliseconds.
pub trait ClockSource {
    /// A monotonic reading in milliseconds.
    fn monotonic_ms(&self) -> u64;
    /// The wall clock in milliseconds, which advances during device sleep (`None` if unavailable).
    fn wall_ms(&self) -> Option<u64>;
}

const WALL_CLOCK_JUMP_MS: u64 = 1_000;

/// Monotonic millisecond liveness clock that accounts for device sleep observed via wall clock
/// jumps greater than one second.
#[derive(Debug)]
pub struct LivenessClock<S> {
    source: S,
    started: u64,
    monotonic: u64,
    wall: Option<u64>,
    slept: u64,
}

impl<S: ClockSource> LivenessClock<S> {
    /// Creates a new liveness clock anchored at the source's current readings.
    pub fn new(source: S) -> Self {
        let monotonic = source.monotonic_ms();
        let wall = source.wall_ms();
        Self {
            source,
            started: monotonic,
            monotonic,
            wall,
            slept: 0,
        }
    }

    /// Reads the current liveness timestamp in milliseconds.
    pub fn now(&mut self) -> u64 {
        let monotonic = self.source.monotonic_ms().max(self.monotonic);
        let wall = self.source.wall_ms();
        let monotonic_elapsed = monotonic - self.monotonic;
        if let (Some(wall), Some(previous)) = (wall, self.wall) {
            let wall_elapsed = wall.saturating_sub(previous);
            if wall_elapsed > monotonic_elapsed.saturating_add(WALL_CLOCK_JUMP_MS) {
                self.slept = self.slept.saturating_add(wall_elapsed - monotonic_elapsed);
            }
        }
        self.monotonic = monotonic;
        if wall.is_some() {
            self.wall = wall;
        }
        (monotonic - self.started).saturating_add(self.slept)
    }
}

/// How often the official .NET client checks its liveness timers (1 second).
pub const LIVENESS_TICK: Duration = Duration::from_secs(1);

/// Result of [`LivenessTracker::check_wake`].
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum WakeCheck {
    /// The wake arrived on time (or within normal scheduling jitter).
    OnTime,
    /// The app was suspended, but a frame arrived within the server timeout: send a Ping at once.
    SuspendedPing,
    /// The app was suspended and nothing arrived within the server timeout: transport is lost.
    SuspendedDropped {
        /// How many milliseconds late the wake fired.
        late_ms: u64,
    },
}

/// Action returned by [`LivenessTracker::poll`].
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum LivenessAction {
    /// Nothing is due before `next_deadline` (milliseconds on the caller's clock).
    Idle {
        /// Next timestamp at which a ping or timeout will become due.
        next_deadline: u64,
    },
    /// No frame was sent for a keep-alive interval: send a Ping and call `on_sent`.
    SendPing,
    /// No frame was received for the server timeout: the transport is dead.
    TimedOut,
}

/// Tracks the last sent and received frame timestamps of one physical connection.
#[derive(Clone, Debug)]
pub struct LivenessTracker {
    keep_alive_ms: u64,
    server_timeout_ms: u64,
    last_sent: u64,
    last_received: u64,
}

impl LivenessTracker {
    /// Creates a new tracker initialized at `now` (milliseconds).
    pub fn new(config: &LivenessConfig, now: u64) -> Self {
        Self {
            keep_alive_ms: timer(config.keep_alive_interval).as_millis() as u64,
            server_timeout_ms: timer(config.server_timeout).as_millis() as u64,
            last_sent: now,
            last_received: now,
        }
    }

    /// Records that a frame was sent at `now`.
    pub fn on_sent(&mut self, now: u64) {
        self.last_sent = self.last_sent.max(now);
    }

    /// Records that a frame was received at `now`.
    pub fn on_received(&mut self, now: u64) {
        self.last_received = self.last_received.max(now);
    }

    /// Polls what liveness action is due at `now`.
    pub fn poll(&self, now: u64) -> LivenessAction {
        let timeout_at = self.last_received.saturating_add(self.server_timeout_ms);
        if now >= timeout_at {
            return LivenessAction::TimedOut;
        }
        let ping_at = self.last_sent.saturating_add(self.keep_alive_ms);
        if now >= ping_at {
            return LivenessAction::SendPing;
        }
        LivenessAction::Idle {
            next_deadline: ping_at.min(timeout_at),
        }
    }

    /// Timestamp when the next keep-alive ping is due without outbound traffic.
    pub fn ping_deadline(&self) -> u64 {
        self.last_sent.saturating_add(self.keep_alive_ms)
    }

    /// Timestamp when the peer timeout expires without inbound traffic.
    pub fn timeout_deadline(&self) -> u64 {
        self.last_received.saturating_add(self.server_timeout_ms)
    }

    /// Checks whether a timer wake scheduled for `scheduled` that actually ran at `now` indicates
    /// process or device suspension.
    pub fn check_wake(&self, scheduled: u64, now: u64) -> WakeCheck {
        let late_ms = now.saturating_sub(scheduled);
        if late_ms <= self.keep_alive_ms {
            return WakeCheck::OnTime;
        }
        if now >= self.timeout_deadline() {
            WakeCheck::SuspendedDropped { late_ms }
        } else {
            WakeCheck::SuspendedPing
        }
    }
}

/// Returns the protocol-specific Ping frame: JSON `{"type":6}\x1e` or MessagePack `[0x02, 0x91, 0x06]`.
pub fn ping_frame(protocol: HubProtocolKind) -> SerializedFrame {
    match protocol {
        HubProtocolKind::Json => SerializedFrame::text("{\"type\":6}\u{1e}"),
        #[cfg(feature = "messagepack")]
        HubProtocolKind::MessagePack => {
            SerializedFrame::binary(crate::msgpack::frame_message(&crate::msgpack::encode_ping()))
        }
    }
}

/// Returns the empty SignalR Close frame: JSON `{"type":7}\x1e` or MessagePack `[0x04, 0x93, 0x07, 0xc0, 0xc2]`.
pub fn close_frame(protocol: HubProtocolKind) -> SerializedFrame {
    match protocol {
        HubProtocolKind::Json => SerializedFrame::text("{\"type\":7}\u{1e}"),
        #[cfg(feature = "messagepack")]
        HubProtocolKind::MessagePack => SerializedFrame::binary(crate::msgpack::frame_message(
            &crate::msgpack::encode_close(),
        )),
    }
}
