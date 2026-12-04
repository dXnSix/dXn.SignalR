//! End-to-end runtime verification of `#[hub]` macro codegen, `HubConnectionHandler`,
//! authorization, streaming, and error masking.

#![cfg(feature = "macros")]

use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
};

use dxn_signalr_protocol::{BoxFuture, TransferFormat};
use dxn_signalr_server::{
    hub, test_support::MemoryFrameSink, AuthorizationPolicyProvider, AuthorizePolicy,
    CancellationToken, ClaimsPrincipal, ConnectionHandler, DefaultHubActivator,
    DefaultHubAuthorizationService, DefaultHubDispatcher, DefaultHubLifetimeManager,
    DefaultHubProtocolResolver, DefaultUserIdProvider, EncodedArg, FeatureCollection, Hub,
    HubCallerContext, HubConnectionHandler, HubException, HubMethodContext, HubOptions,
    ManualClock, RawFrame, ServerError, ServerStream, ServiceProvider, TransportConnectionContext,
};
use futures_channel::mpsc;
use futures_executor::block_on;

struct MacroTestHub {
    connected_count: Arc<AtomicUsize>,
    disconnected_count: Arc<AtomicUsize>,
}

impl Hub for MacroTestHub {
    fn on_connected<'a>(
        &'a self,
        _ctx: &'a HubMethodContext,
    ) -> BoxFuture<'a, Result<(), ServerError>> {
        self.connected_count.fetch_add(1, Ordering::SeqCst);
        Box::pin(async { Ok(()) })
    }

    fn on_disconnected<'a>(
        &'a self,
        _ctx: &'a HubMethodContext,
        _error: Option<ServerError>,
    ) -> BoxFuture<'a, Result<(), ServerError>> {
        self.disconnected_count.fetch_add(1, Ordering::SeqCst);
        Box::pin(async { Ok(()) })
    }
}

#[hub]
impl MacroTestHub {
    #[hub_method("CustomEcho")]
    pub fn echo(&self, ctx: &HubCallerContext, msg: &str) -> String {
        format!("{}:{msg}", ctx.connection_id())
    }

    pub async fn fail_hub(&self) -> Result<(), ServerError> {
        Err(ServerError::Hub(HubException::new("safe hub error")))
    }

    pub fn fail_internal(&self) -> Result<(), ServerError> {
        Err(ServerError::Internal("secret stack trace".into()))
    }

    #[authorize]
    pub fn secret(&self) -> &'static str {
        "top-secret"
    }

    pub fn count_stream(&self, n: i32) -> ServerStream {
        let items: Vec<Result<EncodedArg, ServerError>> =
            (0..n).map(|i| Ok(EncodedArg::from(i))).collect();
        Box::pin(futures_util::stream::iter(items))
    }
}

struct SimplePolicyProvider;
impl AuthorizationPolicyProvider for SimplePolicyProvider {
    fn get_policy<'a>(
        &'a self,
        _policy_name: &'a str,
    ) -> BoxFuture<'a, Result<Option<AuthorizePolicy>, ServerError>> {
        Box::pin(async { Ok(None) })
    }

    fn get_default_policy<'a>(&'a self) -> BoxFuture<'a, Result<AuthorizePolicy, ServerError>> {
        Box::pin(async { Ok(AuthorizePolicy::new().require_authenticated_user()) })
    }

    fn get_fallback_policy<'a>(
        &'a self,
    ) -> BoxFuture<'a, Result<Option<AuthorizePolicy>, ServerError>> {
        Box::pin(async { Ok(None) })
    }
}

#[test]
fn full_handler_end_to_end_with_hub_macro_streaming_and_auth() {
    let connected = Arc::new(AtomicUsize::new(0));
    let disconnected = Arc::new(AtomicUsize::new(0));
    let hub = Arc::new(MacroTestHub {
        connected_count: connected.clone(),
        disconnected_count: disconnected.clone(),
    });
    let descriptor =
        Arc::new(MacroTestHub::build_hub_descriptor("MacroTestHub", hub.clone()).unwrap());
    let services = Arc::new(ServiceProvider::new());
    services.register_arc(hub);

    let lifetime = Arc::new(DefaultHubLifetimeManager::new());
    let dispatcher = Arc::new(
        DefaultHubDispatcher::new(
            descriptor,
            Arc::new(DefaultHubActivator::<MacroTestHub>::new(|| MacroTestHub {
                connected_count: Arc::new(AtomicUsize::new(0)),
                disconnected_count: Arc::new(AtomicUsize::new(0)),
            })),
            lifetime.clone(),
            HubOptions::new(),
            services,
        )
        .with_authorization(
            Arc::new(DefaultHubAuthorizationService),
            Arc::new(SimplePolicyProvider),
        ),
    );

    let handler = HubConnectionHandler::new(
        dispatcher,
        lifetime,
        Arc::new(DefaultHubProtocolResolver::with_default_protocols()),
        Arc::new(DefaultUserIdProvider),
        HubOptions::new(),
        Arc::new(ManualClock::new(100)),
    );

    let (mut tx, rx) = mpsc::channel(16);
    let sink = Arc::new(MemoryFrameSink::new());

    tx.try_send(RawFrame::Text(
        "{\"protocol\":\"json\",\"version\":1}\x1e".into(),
    ))
    .unwrap();
    // Case-insensitive renamed method
    tx.try_send(RawFrame::Text(
        "{\"type\":1,\"invocationId\":\"1\",\"target\":\"customecho\",\"arguments\":[\"hello\"]}\x1e"
            .into(),
    ))
    .unwrap();
    // HubException visible even with detailed errors disabled
    tx.try_send(RawFrame::Text(
        "{\"type\":1,\"invocationId\":\"2\",\"target\":\"fail_hub\",\"arguments\":[]}\x1e".into(),
    ))
    .unwrap();
    // Internal error masked when detailed errors disabled
    tx.try_send(RawFrame::Text(
        "{\"type\":1,\"invocationId\":\"3\",\"target\":\"fail_internal\",\"arguments\":[]}\x1e"
            .into(),
    ))
    .unwrap();
    // Unauthorized method on anonymous user
    tx.try_send(RawFrame::Text(
        "{\"type\":1,\"invocationId\":\"4\",\"target\":\"secret\",\"arguments\":[]}\x1e".into(),
    ))
    .unwrap();
    // Server-to-client stream
    tx.try_send(RawFrame::Text(
        "{\"type\":4,\"invocationId\":\"5\",\"target\":\"count_stream\",\"arguments\":[2]}\x1e"
            .into(),
    ))
    .unwrap();
    // Graceful close
    tx.try_send(RawFrame::Text("{\"type\":7}\x1e".into()))
        .unwrap();
    drop(tx);

    let conn = TransportConnectionContext {
        connection_id: "conn-42".into(),
        user: ClaimsPrincipal::anonymous(),
        features: Arc::new(FeatureCollection::new()),
        sink: sink.clone(),
        inbound: rx,
        connection_aborted: CancellationToken::none(),
        transfer_format: TransferFormat::Text,
        use_stateful_reconnect: false,
    };

    block_on(handler.on_connected(conn)).unwrap();

    assert_eq!(connected.load(Ordering::SeqCst), 1);
    assert_eq!(disconnected.load(Ordering::SeqCst), 1);

    let frames: Vec<String> = sink
        .snapshot()
        .into_iter()
        .map(|f| String::from_utf8(f.into_bytes()).unwrap())
        .collect();
    assert_eq!(frames[0], "{}\x1e");
    assert!(
        frames[1].contains("\"invocationId\":\"1\"") && frames[1].contains("\"conn-42:hello\"")
    );
    assert!(frames[2].contains("\"invocationId\":\"2\"") && frames[2].contains("safe hub error"));
    assert!(
        frames[3].contains("\"invocationId\":\"3\"") && !frames[3].contains("secret stack trace")
    );
    assert!(frames[4].contains("\"invocationId\":\"4\"") && frames[4].contains("\"error\":"));
    assert!(frames[5].contains("\"type\":2") && frames[5].contains("\"item\":0"));
    assert!(frames[6].contains("\"type\":2") && frames[6].contains("\"item\":1"));
    assert!(frames[7].contains("\"type\":3") && frames[7].contains("\"invocationId\":\"5\""));
    assert!(frames[8].contains("\"type\":7"));
}
