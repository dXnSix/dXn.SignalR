//! Shared helpers for the end-to-end scenarios.

use std::{future::Future, sync::Arc, time::Duration};

use dxn_signalr_client::{
    ConnectionConfiguration, ConstantDelayPolicy, Error, ReconnectionConfig, SignalRClient,
};
use serde::{Deserialize, Serialize};

/// The test hub's simple entity (`TestEntity` in `dXn.SignalR.TestService`).
#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub struct TestEntity {
    pub number: i32,
    pub text: String,
}

/// Upper bound for one scenario; the runner kills the process after 60 seconds.
pub const SCENARIO_TIMEOUT: Duration = Duration::from_secs(50);

/// How long an idle Long Polling client must stay connected: Long Polling keeps itself alive, so
/// the client sends no keep-alive Pings and runs no server timeout over it.
pub const LONG_POLLING_IDLE: Duration = Duration::from_secs(45);

/// The bound of the liveness scenarios, which idle for [`LONG_POLLING_IDLE`] over Long Polling
/// (the catalog bounds those cells at 120 seconds).
pub const LIVENESS_SCENARIO_TIMEOUT: Duration = Duration::from_secs(110);

/// Wire protocol selected by the scenario's test name.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Protocol {
    Json,
    #[cfg_attr(not(feature = "messagepack"), allow(dead_code))]
    MessagePack,
}

/// A parsed `http(s)://host[:port]` service endpoint.
#[derive(Clone, Debug)]
pub struct ServiceEndpoint {
    pub host: String,
    pub port: Option<i32>,
    pub secure: bool,
}

impl ServiceEndpoint {
    /// Applies host security and port to a connection configuration.
    pub fn apply(&self, configuration: &mut ConnectionConfiguration) {
        if self.secure {
            configuration.secure();
        } else {
            configuration.unsecure();
        }
        if let Some(port) = self.port {
            configuration.with_port(port);
        }
    }
}

/// Reads a required runner-provided variable.
pub fn required_variable(name: &str) -> String {
    std::env::var(name).unwrap_or_else(|_| {
        panic!(
            "{name} is not set; run end-to-end scenarios through \
             `dotnet test dotnet/dXn.SignalR.E2E.Tests --filter Category=E2E`"
        )
    })
}

/// Parses an absolute HTTP(S) URL into the parts `connect_with` needs.
pub fn parse_endpoint(url: &str) -> ServiceEndpoint {
    let (secure, rest) = if let Some(rest) = url.strip_prefix("https://") {
        (true, rest)
    } else if let Some(rest) = url.strip_prefix("http://") {
        (false, rest)
    } else {
        panic!("service URL must be http(s): {url}");
    };
    let authority = rest.split('/').next().unwrap_or_default();
    let (host, port) = match authority.rsplit_once(':') {
        Some((host, port)) => (
            host,
            Some(
                port.parse()
                    .unwrap_or_else(|_| panic!("invalid port in {url}")),
            ),
        ),
        None => (authority, None),
    };
    ServiceEndpoint {
        host: host.to_string(),
        port,
        secure,
    }
}

/// The plaintext SignalR test service endpoint.
pub fn service() -> ServiceEndpoint {
    parse_endpoint(&required_variable("DXN_SIGNALR_E2E_SERVICE_URL"))
}

/// Selects the protocol on a configuration.
pub fn apply_protocol(configuration: &mut ConnectionConfiguration, protocol: Protocol) {
    match protocol {
        Protocol::Json => {}
        #[cfg(feature = "messagepack")]
        Protocol::MessagePack => {
            configuration.with_messagepack_protocol();
        }
        #[cfg(not(feature = "messagepack"))]
        Protocol::MessagePack => {
            let _ = configuration;
            panic!("MessagePack scenarios require the messagepack feature")
        }
    }
}

/// Restricts a connection to the cell's transport (`DXN_SIGNALR_TRANSPORT`, which the runner
/// passes); WebSockets cells keep the default transports.
pub fn apply_transport(configuration: &mut ConnectionConfiguration) {
    let transports = match std::env::var("DXN_SIGNALR_TRANSPORT").as_deref() {
        Ok("long-polling") => dxn_signalr_client::Transports::LONG_POLLING,
        Ok("server-sent-events") => dxn_signalr_client::Transports::SERVER_SENT_EVENTS,
        _ => return,
    };
    configuration.with_transports(transports);
}

/// Whether the cell runs over Long Polling (`DXN_SIGNALR_TRANSPORT`).
pub fn long_polling() -> bool {
    std::env::var("DXN_SIGNALR_TRANSPORT").as_deref() == Ok("long-polling")
}

/// Whether the cell runs over an HTTP transport (Long Polling or Server-Sent Events), whose
/// requests keep the token negotiate fetched.
pub fn http_transport() -> bool {
    matches!(
        std::env::var("DXN_SIGNALR_TRANSPORT").as_deref(),
        Ok("long-polling" | "server-sent-events")
    )
}

/// A fast bounded reconnect policy for scenarios that drop the transport.
pub fn fast_reconnect() -> ReconnectionConfig {
    ReconnectionConfig {
        policy: Arc::new(ConstantDelayPolicy::new(
            Duration::from_millis(50),
            Some(100),
        )),
    }
}

/// Connects without unwrapping, for scenarios that expect `connect_with` to fail.
pub async fn try_connect<F>(
    hub: &str,
    protocol: Protocol,
    mut configure: F,
) -> Result<SignalRClient, Error>
where
    F: FnMut(&mut ConnectionConfiguration),
{
    let endpoint = service();
    SignalRClient::connect_with(&endpoint.host, hub, |configuration| {
        endpoint.apply(configuration);
        apply_protocol(configuration, protocol);
        apply_transport(configuration);
        configure(configuration);
    })
    .await
}

/// Connects to `hub` on the test service with the selected protocol and extra configuration.
pub async fn connect<F>(hub: &str, protocol: Protocol, mut configure: F) -> SignalRClient
where
    F: FnMut(&mut ConnectionConfiguration),
{
    // Client logs reach the cell diagnostics when RUST_LOG is set.
    let _ = env_logger::builder().is_test(true).try_init();
    let endpoint = service();
    SignalRClient::connect_with(&endpoint.host, hub, |configuration| {
        endpoint.apply(configuration);
        apply_protocol(configuration, protocol);
        apply_transport(configuration);
        configure(configuration);
    })
    .await
    .unwrap_or_else(|error| panic!("connect to {hub} failed: {error}"))
}

/// Builds a client for `hub` on the test service that is not started yet.
pub fn unstarted<F>(hub: &str, protocol: Protocol, configure: F) -> SignalRClient
where
    F: FnOnce(&mut ConnectionConfiguration),
{
    let _ = env_logger::builder().is_test(true).try_init();
    let endpoint = service();
    SignalRClient::new(&endpoint.host, hub, |configuration| {
        endpoint.apply(configuration);
        apply_protocol(configuration, protocol);
        apply_transport(configuration);
        configure(configuration);
    })
    .unwrap_or_else(|error| panic!("the client for {hub} was rejected: {error}"))
}

/// Runs a scenario under the scenario bound. A watchdog on a plain OS thread reports a scenario
/// that outlives the bound, which can only happen when the runtime thread itself is blocked (the
/// bound is a Tokio timer), and ends the process so the cell fails with that diagnosis.
pub async fn bounded<F: Future<Output = ()>>(name: &str, scenario: F) {
    bounded_within(name, SCENARIO_TIMEOUT, scenario).await;
}

/// How long soak scenarios run: `DXN_SIGNALR_SOAK_SECONDS` (the runner forwards it), 120 seconds
/// by default.
pub fn soak_duration() -> Duration {
    std::env::var("DXN_SIGNALR_SOAK_SECONDS")
        .ok()
        .and_then(|seconds| seconds.parse::<u64>().ok())
        .filter(|seconds| *seconds > 0)
        .map_or(Duration::from_secs(120), Duration::from_secs)
}

/// [`bounded`] with a scenario-specific bound (soak scenarios: the runner allows the soak
/// duration plus 60 seconds).
pub async fn bounded_within<F: Future<Output = ()>>(name: &str, limit: Duration, scenario: F) {
    raise_scenario_thread_priority();
    let finished = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let watched = finished.clone();
    let label = name.to_string();
    std::thread::spawn(move || {
        std::thread::sleep(limit + Duration::from_secs(3));
        if !watched.load(std::sync::atomic::Ordering::Acquire) {
            eprintln!(
                "watchdog: {label} is still running {:?} after its start; the Tokio timer did not fire, so the runtime thread is blocked",
                limit + Duration::from_secs(3)
            );
            std::process::exit(102);
        }
    });
    let result = tokio::time::timeout(limit, scenario).await;
    finished.store(true, std::sync::atomic::Ordering::Release);
    result.unwrap_or_else(|_| panic!("{name} exceeded {limit:?}"));
}

/// On the iOS simulator the scenario binary is launched with `xcrun simctl spawn`, not as a
/// foreground app, and the system throttles and coalesces its wakeups; the scenario thread (which
/// runs the whole current-thread runtime) asks for the user-interactive class a foreground app's
/// networking would have.
#[cfg(target_os = "ios")]
fn raise_scenario_thread_priority() {
    /// `QOS_CLASS_USER_INTERACTIVE` from `<sys/qos.h>`.
    const QOS_CLASS_USER_INTERACTIVE: u32 = 0x21;
    extern "C" {
        fn pthread_set_qos_class_self_np(qos_class: u32, relative_priority: i32) -> i32;
    }
    // SAFETY: the call only changes the calling thread's scheduling class.
    let status = unsafe { pthread_set_qos_class_self_np(QOS_CLASS_USER_INTERACTIVE, 0) };
    if status != 0 {
        eprintln!("cannot raise the scenario thread's QoS class: error {status}");
    }
}

#[cfg(not(target_os = "ios"))]
fn raise_scenario_thread_priority() {}

/// Polls `probe` until it returns `Some`, failing with `what` after `limit`.
pub async fn eventually<T, F, Fut>(what: &str, limit: Duration, mut probe: F) -> T
where
    F: FnMut() -> Fut,
    Fut: Future<Output = Option<T>>,
{
    tokio::time::timeout(limit, async {
        loop {
            if let Some(value) = probe().await {
                return value;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("timed out after {limit:?} waiting for {what}"))
}

/// Declares the `json` and `messagepack` tests of a scenario module.
#[macro_export]
macro_rules! protocol_tests {
    ($name:literal) => {
        $crate::protocol_tests!($name, $crate::support::SCENARIO_TIMEOUT);
    };
    ($name:literal, $limit:expr) => {
        #[tokio::test]
        async fn json() {
            $crate::support::bounded_within(
                concat!($name, " json"),
                $limit,
                scenario($crate::support::Protocol::Json),
            )
            .await;
        }

        #[cfg(feature = "messagepack")]
        #[tokio::test]
        async fn messagepack() {
            $crate::support::bounded_within(
                concat!($name, " messagepack"),
                $limit,
                scenario($crate::support::Protocol::MessagePack),
            )
            .await;
        }
    };
}

/// Returns the hub-side connection id of the current logical connection.
pub async fn connection_identity(client: &mut SignalRClient) -> Result<String, Error> {
    client
        .invoke::<String>("ConnectionIdentity".to_string())
        .await
}
