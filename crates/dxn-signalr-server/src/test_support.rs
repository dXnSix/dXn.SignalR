//! Reusable SignalR server test harness and upstream ASP.NET Core `Specification.Tests` runners
//! (`run_lifetime_manager_spec` [12 tests] and `run_scaleout_lifetime_manager_spec` [23 tests]).
//!
//! Enabled via the `test-support` feature so both `dxn-signalr-server` (`DefaultHubLifetimeManager`)
//! and `dxn-signalr-cloudflare` (multi-shard Cloudflare DO backplane in Wave 3) execute the exact
//! same 35 upstream specification tests!

use std::{
    collections::{HashMap, HashSet, VecDeque},
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc, Mutex, PoisonError,
    },
};

use dxn_signalr_protocol::{BoxFuture, MaybeSendSync, OwnedCompletionOutcome, OwnedPayload};
use futures_channel::oneshot;

use crate::{
    client_results::ClientResultsManager,
    clients::ReturnTypeDescriptor,
    connection::{
        CancellationToken, CancellationTokenSource, HubConnectionContext, HubConnectionStore,
        HubGroupList,
    },
    error::{HubException, ServerError},
    lifetime::HubLifetimeManager,
    machine::{FrameSink, RawFrame},
    options::HubConnectionContextOptions,
    serialized::{EncodedArg, JsonHubProtocol, SerializedHubMessage, ServerHubMessage},
};

/// In-memory [`FrameSink`] capturing every frame written to a simulated client.
#[derive(Default)]
pub struct MemoryFrameSink {
    frames: Mutex<VecDeque<RawFrame>>,
    closed: Mutex<Option<(u16, String)>>,
    fail_writes: Mutex<Option<String>>,
}

impl MemoryFrameSink {
    /// Creates an empty [`MemoryFrameSink`].
    pub fn new() -> Self {
        Self::default()
    }

    /// Configures this sink to fail future writes with an I/O error (for failure-isolation specs).
    pub fn fail_next_writes(&self, message: impl Into<String>) {
        if let Ok(mut g) = self.fail_writes.lock() {
            *g = Some(message.into());
        }
    }

    /// Pops the oldest captured [`RawFrame`], if any.
    pub fn try_read(&self) -> Option<RawFrame> {
        self.frames.lock().ok().and_then(|mut g| g.pop_front())
    }

    /// Returns all currently buffered frames without draining them.
    pub fn snapshot(&self) -> Vec<RawFrame> {
        self.frames
            .lock()
            .map(|g| g.iter().cloned().collect())
            .unwrap_or_default()
    }

    /// Returns `(code, reason)` if [`FrameSink::close`] was called.
    pub fn closed_reason(&self) -> Option<(u16, String)> {
        self.closed.lock().ok().and_then(|g| g.clone())
    }
}

impl FrameSink for MemoryFrameSink {
    fn send_frame<'a>(&'a self, frame: RawFrame) -> BoxFuture<'a, Result<(), ServerError>> {
        Box::pin(async move {
            if let Ok(g) = self.fail_writes.lock() {
                if let Some(err) = g.as_ref() {
                    return Err(ServerError::Io(err.clone()));
                }
            }
            if let Ok(mut g) = self.frames.lock() {
                g.push_back(frame);
            }
            Ok(())
        })
    }

    fn close<'a>(&'a self, code: u16, reason: &'a str) -> BoxFuture<'a, Result<(), ServerError>> {
        Box::pin(async move {
            if let Ok(mut g) = self.closed.lock() {
                *g = Some((code, reason.to_string()));
            }
            Ok(())
        })
    }
}

/// Simulated SignalR client with an in-memory [`MemoryFrameSink`] and [`HubConnectionContext`].
pub struct TestClient {
    /// Underlying connection context registered with a [`HubLifetimeManager`].
    pub connection: Arc<HubConnectionContext>,
    /// Underlying frame sink capturing server messages.
    pub sink: Arc<MemoryFrameSink>,
}

static NEXT_TEST_CONN_ID: AtomicU64 = AtomicU64::new(1);

impl TestClient {
    /// Creates a new [`TestClient`] using the JSON hub protocol.
    pub fn new() -> Self {
        let id = format!(
            "test-conn-{}",
            NEXT_TEST_CONN_ID.fetch_add(1, Ordering::SeqCst)
        );
        Self::with_id(id)
    }

    /// Creates a new [`TestClient`] with an explicit connection ID.
    pub fn with_id(connection_id: impl Into<String>) -> Self {
        let sink = Arc::new(MemoryFrameSink::new());
        let connection = Arc::new(HubConnectionContext::new(
            connection_id,
            sink.clone(),
            HubConnectionContextOptions::default(),
        ));
        connection.set_protocol(Arc::new(JsonHubProtocol::new()));
        Self { connection, sink }
    }

    /// Assigns a user identifier to this test client.
    pub fn with_user(self, user_id: impl Into<String>) -> Self {
        self.connection.set_user_identifier(Some(user_id.into()));
        self
    }

    /// Attempts to read the next captured frame without blocking.
    pub fn try_read(&self) -> Option<RawFrame> {
        self.sink.try_read()
    }
}

impl Default for TestClient {
    fn default() -> Self {
        Self::new()
    }
}

/// Decodes a JSON invocation frame emitted by a [`HubLifetimeManager`] into `(invocation_id, target, args)`.
pub fn decode_json_invocation(
    frame: &RawFrame,
) -> (Option<String>, String, Vec<serde_json::Value>) {
    let text = std::str::from_utf8(frame.as_bytes())
        .expect("JSON frame must be valid UTF-8")
        .trim_end_matches('\x1e');
    let value: serde_json::Value =
        serde_json::from_str(text).expect("frame must be valid SignalR JSON");
    assert_eq!(
        value["type"],
        serde_json::json!(1),
        "expected InvocationMessage"
    );
    let inv_id = value
        .get("invocationId")
        .and_then(|v| v.as_str())
        .map(ToString::to_string);
    let target = value["target"]
        .as_str()
        .expect("invocation must have target")
        .to_string();
    let args = value["arguments"].as_array().cloned().unwrap_or_default();
    (inv_id, target, args)
}

/// Builds a JSON [`OwnedPayload`] from any serializable value.
pub fn json_owned_payload<T: serde::Serialize>(value: &T) -> OwnedPayload {
    let raw = serde_json::value::to_raw_value(value).expect("valid JSON value");
    OwnedPayload::Json(raw)
}

// ================================================================================================
// 12 Upstream Specification Tests: HubLifetimeManagerTestsBase<THub>
// ================================================================================================

/// Specification test 1/12: `HubLifetimeManagerTestsBase.SendAllAsyncWritesToAllConnectionsOutput`.
pub async fn spec_send_all_writes_to_all_connections<M: HubLifetimeManager>(manager: &M) {
    let client1 = TestClient::new();
    let client2 = TestClient::new();
    manager
        .on_connected(client1.connection.clone())
        .await
        .unwrap();
    manager
        .on_connected(client2.connection.clone())
        .await
        .unwrap();

    manager
        .send_all("Hello", &[EncodedArg::from("World")])
        .await
        .unwrap();

    for client in [&client1, &client2] {
        let frame = client.try_read().expect("expected InvocationMessage");
        let (_, target, args) = decode_json_invocation(&frame);
        assert_eq!(target, "Hello");
        assert_eq!(args, vec![serde_json::json!("World")]);
    }
}

/// Specification test 2/12: `HubLifetimeManagerTestsBase.SendAllAsyncDoesNotWriteToDisconnectedConnectionsOutput`.
pub async fn spec_send_all_does_not_write_to_disconnected<M: HubLifetimeManager>(manager: &M) {
    let client1 = TestClient::new();
    let client2 = TestClient::new();
    manager
        .on_connected(client1.connection.clone())
        .await
        .unwrap();
    manager
        .on_connected(client2.connection.clone())
        .await
        .unwrap();
    manager
        .on_disconnected(client2.connection.clone())
        .await
        .unwrap();

    manager
        .send_all("Hello", &[EncodedArg::from("World")])
        .await
        .unwrap();

    let frame = client1.try_read().expect("expected InvocationMessage");
    let (_, target, args) = decode_json_invocation(&frame);
    assert_eq!(target, "Hello");
    assert_eq!(args, vec![serde_json::json!("World")]);
    assert!(client2.try_read().is_none());
}

/// Specification test 3/12: `HubLifetimeManagerTestsBase.SendGroupAsyncWritesToAllConnectionsInGroupOutput`.
pub async fn spec_send_group_writes_to_group<M: HubLifetimeManager>(manager: &M) {
    let client1 = TestClient::new();
    let client2 = TestClient::new();
    manager
        .on_connected(client1.connection.clone())
        .await
        .unwrap();
    manager
        .on_connected(client2.connection.clone())
        .await
        .unwrap();
    manager
        .add_to_group(client1.connection.connection_id(), "group")
        .await
        .unwrap();

    manager
        .send_group("group", "Hello", &[EncodedArg::from("World")])
        .await
        .unwrap();

    let frame = client1.try_read().expect("expected InvocationMessage");
    let (_, target, args) = decode_json_invocation(&frame);
    assert_eq!(target, "Hello");
    assert_eq!(args, vec![serde_json::json!("World")]);
    assert!(client2.try_read().is_none());
}

/// Specification test 4/12: `HubLifetimeManagerTestsBase.SendGroupExceptAsyncDoesNotWriteToExcludedConnections`.
pub async fn spec_send_group_except_skips_excluded<M: HubLifetimeManager>(manager: &M) {
    let client1 = TestClient::new();
    let client2 = TestClient::new();
    manager
        .on_connected(client1.connection.clone())
        .await
        .unwrap();
    manager
        .on_connected(client2.connection.clone())
        .await
        .unwrap();
    manager
        .add_to_group(client1.connection.connection_id(), "group1")
        .await
        .unwrap();
    manager
        .add_to_group(client2.connection.connection_id(), "group1")
        .await
        .unwrap();

    manager
        .send_group_except(
            "group1",
            "Hello",
            &[EncodedArg::from("World")],
            &[client2.connection.connection_id().to_string()],
        )
        .await
        .unwrap();

    let frame = client1.try_read().expect("expected InvocationMessage");
    let (_, target, args) = decode_json_invocation(&frame);
    assert_eq!(target, "Hello");
    assert_eq!(args, vec![serde_json::json!("World")]);
    assert!(client2.try_read().is_none());
}

/// Specification test 5/12: `HubLifetimeManagerTestsBase.SendConnectionAsyncWritesToConnectionOutput`.
pub async fn spec_send_connection_writes_to_connection<M: HubLifetimeManager>(manager: &M) {
    let client = TestClient::new();
    manager
        .on_connected(client.connection.clone())
        .await
        .unwrap();

    manager
        .send_connection(
            client.connection.connection_id(),
            "Hello",
            &[EncodedArg::from("World")],
        )
        .await
        .unwrap();

    let frame = client.try_read().expect("expected InvocationMessage");
    let (_, target, args) = decode_json_invocation(&frame);
    assert_eq!(target, "Hello");
    assert_eq!(args, vec![serde_json::json!("World")]);
}

/// Specification test 6/12: `HubLifetimeManagerTestsBase.CanProcessClientReturnResult`.
pub async fn spec_can_process_client_return_result<M: HubLifetimeManager>(manager: &M) {
    let client = TestClient::new();
    manager
        .on_connected(client.connection.clone())
        .await
        .unwrap();
    let cid = client.connection.connection_id().to_string();
    let args = vec![EncodedArg::from("test")];

    let invoke_fut = manager.invoke_connection(&cid, "Result", &args);
    let complete_fut = async {
        let frame = client.try_read().expect("expected client invocation");
        let (inv_id, target, inv_args) = decode_json_invocation(&frame);
        assert_eq!(target, "Result");
        assert_eq!(inv_args, vec![serde_json::json!("test")]);
        let inv_id = inv_id.expect("invocationId required");
        manager
            .set_connection_result(
                &cid,
                &inv_id,
                OwnedCompletionOutcome::Result(json_owned_payload(&10i32)),
            )
            .await
            .unwrap();
    };
    let (res, _) = futures_util::future::join(invoke_fut, complete_fut).await;
    assert_eq!(res.unwrap().decode::<i64>().unwrap(), 10);
}

/// Specification test 7/12: `HubLifetimeManagerTestsBase.CanProcessClientReturnErrorResult`.
pub async fn spec_can_process_client_return_error_result<M: HubLifetimeManager>(manager: &M) {
    let client = TestClient::new();
    manager
        .on_connected(client.connection.clone())
        .await
        .unwrap();
    let cid = client.connection.connection_id().to_string();
    let args = vec![EncodedArg::from("test")];

    let invoke_fut = manager.invoke_connection(&cid, "Result", &args);
    let complete_fut = async {
        let frame = client.try_read().expect("expected client invocation");
        let (inv_id, _, _) = decode_json_invocation(&frame);
        let inv_id = inv_id.expect("invocationId required");
        manager
            .set_connection_result(
                &cid,
                &inv_id,
                OwnedCompletionOutcome::Error("Error from client".to_string()),
            )
            .await
            .unwrap();
    };
    let (res, _) = futures_util::future::join(invoke_fut, complete_fut).await;
    match res.unwrap_err() {
        ServerError::Hub(ex) => assert_eq!(ex.message, "Error from client"),
        other => panic!("expected HubException, got {other:?}"),
    }
}

/// Specification test 8/12: `HubLifetimeManagerTestsBase.ExceptionWhenIncorrectClientCompletesClientResult`.
pub async fn spec_exception_when_incorrect_client_completes_result<M: HubLifetimeManager>(
    manager: &M,
) {
    let client1 = TestClient::new();
    let client2 = TestClient::new();
    manager
        .on_connected(client1.connection.clone())
        .await
        .unwrap();
    manager
        .on_connected(client2.connection.clone())
        .await
        .unwrap();
    let cid1 = client1.connection.connection_id().to_string();
    let cid2 = client2.connection.connection_id().to_string();
    let args = vec![EncodedArg::from("test")];

    let invoke_fut = manager.invoke_connection(&cid1, "Result", &args);
    let complete_fut = async {
        let frame = client1.try_read().expect("expected client invocation");
        let (inv_id, _, _) = decode_json_invocation(&frame);
        let inv_id = inv_id.expect("invocationId required");
        let err = manager
            .set_connection_result(
                &cid2,
                &inv_id,
                OwnedCompletionOutcome::Error("Error from client".to_string()),
            )
            .await
            .unwrap_err();
        assert!(matches!(err, ServerError::InvalidOperation(_)));
        // Original invocation remains completable by client1.
        manager
            .set_connection_result(
                &cid1,
                &inv_id,
                OwnedCompletionOutcome::Result(json_owned_payload(&10i32)),
            )
            .await
            .unwrap();
    };
    let (res, _) = futures_util::future::join(invoke_fut, complete_fut).await;
    assert_eq!(res.unwrap().decode::<i64>().unwrap(), 10);
}

/// Specification test 9/12: `HubLifetimeManagerTestsBase.ConnectionIDNotPresentWhenInvokingClientResult`.
pub async fn spec_connection_id_not_present_when_invoking_client_result<M: HubLifetimeManager>(
    manager: &M,
) {
    let client = TestClient::new();
    manager
        .on_connected(client.connection.clone())
        .await
        .unwrap();
    let err = manager
        .invoke_connection("none", "Result", &[EncodedArg::from("test")])
        .await
        .unwrap_err();
    assert!(matches!(
        err,
        ServerError::Io(_) | ServerError::ConnectionNotFound(_) | ServerError::ConnectionClosed(_)
    ));
}

/// Specification test 10/12: `HubLifetimeManagerTestsBase.InvokesForMultipleClientsDoNotCollide`.
pub async fn spec_invokes_for_multiple_clients_do_not_collide<M: HubLifetimeManager>(manager: &M) {
    let client1 = TestClient::new();
    let client2 = TestClient::new();
    manager
        .on_connected(client1.connection.clone())
        .await
        .unwrap();
    manager
        .on_connected(client2.connection.clone())
        .await
        .unwrap();
    let cid1 = client1.connection.connection_id().to_string();
    let cid2 = client2.connection.connection_id().to_string();
    let args = vec![EncodedArg::from("test")];

    let inv1 = manager.invoke_connection(&cid1, "Result", &args);
    let inv2 = manager.invoke_connection(&cid2, "Result", &args);
    let driver = async {
        let (id1, _, _) = decode_json_invocation(&client1.try_read().expect("inv1"));
        let (id2, _, _) = decode_json_invocation(&client2.try_read().expect("inv2"));
        manager
            .set_connection_result(
                &cid2,
                &id2.unwrap(),
                OwnedCompletionOutcome::Error("error".to_string()),
            )
            .await
            .unwrap();
        manager
            .set_connection_result(
                &cid1,
                &id1.unwrap(),
                OwnedCompletionOutcome::Result(json_owned_payload(&3i32)),
            )
            .await
            .unwrap();
    };
    let (r1, r2, _) = futures_util::future::join3(inv1, inv2, driver).await;
    assert!(r2.is_err());
    assert_eq!(r1.unwrap().decode::<i32>().unwrap(), 3);
}

/// Specification test 11/12: `HubLifetimeManagerTestsBase.ClientDisconnectsWithoutCompletingClientResult`.
pub async fn spec_client_disconnects_without_completing_client_result<M: HubLifetimeManager>(
    manager: &M,
) {
    let client = TestClient::new();
    manager
        .on_connected(client.connection.clone())
        .await
        .unwrap();
    let cid = client.connection.connection_id().to_string();
    let args = vec![EncodedArg::from("test")];

    let inv = manager.invoke_connection(&cid, "Result", &args);
    let disconnect = async {
        client.connection.abort();
        manager
            .on_disconnected(client.connection.clone())
            .await
            .unwrap();
    };
    let (res, _) = futures_util::future::join(inv, disconnect).await;
    let err = res.unwrap_err();
    assert!(err.to_string().contains(&cid));
}

/// Specification test 12/12: `HubLifetimeManagerTestsBase.CanCancelClientResult`.
pub async fn spec_can_cancel_client_result<M: HubLifetimeManager>(manager: &M) {
    let client = TestClient::new();
    manager
        .on_connected(client.connection.clone())
        .await
        .unwrap();
    let cid = client.connection.connection_id().to_string();
    let args = vec![EncodedArg::from("test")];
    let cts = CancellationTokenSource::new();
    let token = cts.token();

    let inv = manager.invoke_connection_with_cancellation(&cid, "Result", &args, &token);
    let cancel_and_late_reply = async {
        let frame = client.try_read().expect("expected invocation");
        let (inv_id, _, _) = decode_json_invocation(&frame);
        cts.cancel();
        // Late response after cancel must be a no-op and not error.
        let _ = manager
            .set_connection_result(
                &cid,
                &inv_id.unwrap(),
                OwnedCompletionOutcome::Result(json_owned_payload(&1i32)),
            )
            .await;
    };
    let (res, _) = futures_util::future::join(inv, cancel_and_late_reply).await;
    assert!(matches!(
        res,
        Err(ServerError::Hub(_)) | Err(ServerError::Cancelled)
    ));
}

/// Runs all 12 `HubLifetimeManagerTestsBase` specification tests against managers constructed by
/// `create_manager`.
pub async fn run_lifetime_manager_spec<M, F>(create_manager: F)
where
    M: HubLifetimeManager,
    F: Fn() -> M,
{
    spec_send_all_writes_to_all_connections(&create_manager()).await;
    spec_send_all_does_not_write_to_disconnected(&create_manager()).await;
    spec_send_group_writes_to_group(&create_manager()).await;
    spec_send_group_except_skips_excluded(&create_manager()).await;
    spec_send_connection_writes_to_connection(&create_manager()).await;
    spec_can_process_client_return_result(&create_manager()).await;
    spec_can_process_client_return_error_result(&create_manager()).await;
    spec_exception_when_incorrect_client_completes_result(&create_manager()).await;
    spec_connection_id_not_present_when_invoking_client_result(&create_manager()).await;
    spec_invokes_for_multiple_clients_do_not_collide(&create_manager()).await;
    spec_client_disconnects_without_completing_client_result(&create_manager()).await;
    spec_can_cancel_client_result(&create_manager()).await;
}

// ================================================================================================
// 23 Upstream Specification Tests: ScaleoutHubLifetimeManagerTests<TBackplane>
// ================================================================================================

/// Factory trait implemented by multi-server/multi-shard backplane harnesses (such as Wave 3's
/// Cloudflare multi-shard Durable Object coordinator/backplane) to run all 23 upstream
/// `ScaleoutHubLifetimeManagerTests`.
pub trait ScaleoutHarness: MaybeSendSync {
    /// Backplane handle shared between simulated server shards.
    type Backplane;
    /// Per-shard [`HubLifetimeManager`] connected to the shared backplane.
    type Manager: HubLifetimeManager;

    /// Creates a fresh isolated backplane instance.
    fn create_backplane(&self) -> Self::Backplane;

    /// Creates a new server shard lifetime manager attached to `backplane`.
    fn create_manager(&self, backplane: &Self::Backplane) -> Self::Manager;

    /// Returns the number of messages published to `backplane` (used by test 12/23:
    /// `InvokeConnectionAsyncForLocalConnectionDoesNotPublishToBackplane`).
    fn published_backplane_messages(&self, _backplane: &Self::Backplane) -> Option<usize> {
        None
    }
}

fn assert_hello_world(client: &TestClient) {
    let frame = client.try_read().expect("expected InvocationMessage");
    let (_, target, args) = decode_json_invocation(&frame);
    assert_eq!(target, "Hello");
    assert_eq!(args, vec![serde_json::json!("World")]);
}

/// Scaleout spec 1/23: `InvokeAllAsyncWithMultipleServersWritesToAllConnectionsOutput`.
pub async fn scaleout_01_invoke_all_multiple_servers<H: ScaleoutHarness>(harness: &H) {
    let bp = harness.create_backplane();
    let m1 = harness.create_manager(&bp);
    let m2 = harness.create_manager(&bp);
    let c1 = TestClient::new();
    let c2 = TestClient::new();
    m1.on_connected(c1.connection.clone()).await.unwrap();
    m2.on_connected(c2.connection.clone()).await.unwrap();
    m1.send_all("Hello", &[EncodedArg::from("World")])
        .await
        .unwrap();
    assert_hello_world(&c1);
    assert_hello_world(&c2);
}

/// Scaleout spec 2/23: `InvokeAllAsyncWithMultipleServersDoesNotWriteToDisconnectedConnectionsOutput`.
pub async fn scaleout_02_invoke_all_skips_disconnected<H: ScaleoutHarness>(harness: &H) {
    let bp = harness.create_backplane();
    let m1 = harness.create_manager(&bp);
    let m2 = harness.create_manager(&bp);
    let c1 = TestClient::new();
    let c2 = TestClient::new();
    m1.on_connected(c1.connection.clone()).await.unwrap();
    m2.on_connected(c2.connection.clone()).await.unwrap();
    m2.on_disconnected(c2.connection.clone()).await.unwrap();
    m2.send_all("Hello", &[EncodedArg::from("World")])
        .await
        .unwrap();
    assert_hello_world(&c1);
    assert!(c2.try_read().is_none());
}

/// Scaleout spec 3/23: `InvokeConnectionAsyncOnServerWithoutConnectionWritesOutputToConnection`.
pub async fn scaleout_03_invoke_connection_across_servers<H: ScaleoutHarness>(harness: &H) {
    let bp = harness.create_backplane();
    let m1 = harness.create_manager(&bp);
    let m2 = harness.create_manager(&bp);
    let c = TestClient::new();
    m1.on_connected(c.connection.clone()).await.unwrap();
    m2.send_connection(
        c.connection.connection_id(),
        "Hello",
        &[EncodedArg::from("World")],
    )
    .await
    .unwrap();
    assert_hello_world(&c);
}

/// Scaleout spec 4/23: `InvokeGroupAsyncOnServerWithoutConnectionWritesOutputToGroupConnection`.
pub async fn scaleout_04_invoke_group_across_servers<H: ScaleoutHarness>(harness: &H) {
    let bp = harness.create_backplane();
    let m1 = harness.create_manager(&bp);
    let m2 = harness.create_manager(&bp);
    let c = TestClient::new();
    m1.on_connected(c.connection.clone()).await.unwrap();
    m1.add_to_group(c.connection.connection_id(), "name")
        .await
        .unwrap();
    m2.send_group("name", "Hello", &[EncodedArg::from("World")])
        .await
        .unwrap();
    assert_hello_world(&c);
}

/// Scaleout spec 5/23: `DisconnectConnectionRemovesConnectionFromGroup`.
pub async fn scaleout_05_disconnect_removes_from_group<H: ScaleoutHarness>(harness: &H) {
    let bp = harness.create_backplane();
    let m = harness.create_manager(&bp);
    let c = TestClient::new();
    m.on_connected(c.connection.clone()).await.unwrap();
    m.add_to_group(c.connection.connection_id(), "name")
        .await
        .unwrap();
    m.on_disconnected(c.connection.clone()).await.unwrap();
    m.send_group("name", "Hello", &[EncodedArg::from("World")])
        .await
        .unwrap();
    assert!(c.try_read().is_none());
}

/// Scaleout spec 6/23: `RemoveGroupFromLocalConnectionNotInGroupDoesNothing`.
pub async fn scaleout_06_remove_group_local_not_in_group_noop<H: ScaleoutHarness>(harness: &H) {
    let bp = harness.create_backplane();
    let m = harness.create_manager(&bp);
    let c = TestClient::new();
    m.on_connected(c.connection.clone()).await.unwrap();
    m.remove_from_group(c.connection.connection_id(), "name")
        .await
        .unwrap();
}

/// Scaleout spec 7/23: `RemoveGroupFromConnectionOnDifferentServerNotInGroupDoesNothing`.
pub async fn scaleout_07_remove_group_remote_not_in_group_noop<H: ScaleoutHarness>(harness: &H) {
    let bp = harness.create_backplane();
    let m1 = harness.create_manager(&bp);
    let m2 = harness.create_manager(&bp);
    let c = TestClient::new();
    m1.on_connected(c.connection.clone()).await.unwrap();
    m2.remove_from_group(c.connection.connection_id(), "name")
        .await
        .unwrap();
}

/// Scaleout spec 8/23: `AddGroupAsyncForConnectionOnDifferentServerWorks`.
pub async fn scaleout_08_add_group_remote_connection<H: ScaleoutHarness>(harness: &H) {
    let bp = harness.create_backplane();
    let m1 = harness.create_manager(&bp);
    let m2 = harness.create_manager(&bp);
    let c = TestClient::new();
    m1.on_connected(c.connection.clone()).await.unwrap();
    m2.add_to_group(c.connection.connection_id(), "name")
        .await
        .unwrap();
    m2.send_group("name", "Hello", &[EncodedArg::from("World")])
        .await
        .unwrap();
    assert_hello_world(&c);
}

/// Scaleout spec 9/23: `AddGroupAsyncForLocalConnectionAlreadyInGroupDoesNothing`.
pub async fn scaleout_09_add_group_local_idempotent<H: ScaleoutHarness>(harness: &H) {
    let bp = harness.create_backplane();
    let m = harness.create_manager(&bp);
    let c = TestClient::new();
    m.on_connected(c.connection.clone()).await.unwrap();
    m.add_to_group(c.connection.connection_id(), "name")
        .await
        .unwrap();
    m.add_to_group(c.connection.connection_id(), "name")
        .await
        .unwrap();
    m.send_group("name", "Hello", &[EncodedArg::from("World")])
        .await
        .unwrap();
    assert_hello_world(&c);
    assert!(c.try_read().is_none());
}

/// Scaleout spec 10/23: `AddGroupAsyncForConnectionOnDifferentServerAlreadyInGroupDoesNothing`.
pub async fn scaleout_10_add_group_remote_idempotent<H: ScaleoutHarness>(harness: &H) {
    let bp = harness.create_backplane();
    let m1 = harness.create_manager(&bp);
    let m2 = harness.create_manager(&bp);
    let c = TestClient::new();
    m1.on_connected(c.connection.clone()).await.unwrap();
    m1.add_to_group(c.connection.connection_id(), "name")
        .await
        .unwrap();
    m2.add_to_group(c.connection.connection_id(), "name")
        .await
        .unwrap();
    m2.send_group("name", "Hello", &[EncodedArg::from("World")])
        .await
        .unwrap();
    assert_hello_world(&c);
    assert!(c.try_read().is_none());
}

/// Scaleout spec 11/23: `RemoveGroupAsyncForConnectionOnDifferentServerWorks`.
pub async fn scaleout_11_remove_group_remote_connection<H: ScaleoutHarness>(harness: &H) {
    let bp = harness.create_backplane();
    let m1 = harness.create_manager(&bp);
    let m2 = harness.create_manager(&bp);
    let c = TestClient::new();
    m1.on_connected(c.connection.clone()).await.unwrap();
    m1.add_to_group(c.connection.connection_id(), "name")
        .await
        .unwrap();
    m2.remove_from_group(c.connection.connection_id(), "name")
        .await
        .unwrap();
    m2.send_group("name", "Hello", &[EncodedArg::from("World")])
        .await
        .unwrap();
    assert!(c.try_read().is_none());
}

/// Scaleout spec 12/23: `InvokeConnectionAsyncForLocalConnectionDoesNotPublishToBackplane`.
pub async fn scaleout_12_local_connection_does_not_publish<H: ScaleoutHarness>(harness: &H) {
    let bp = harness.create_backplane();
    let m1 = harness.create_manager(&bp);
    let c = TestClient::new();
    m1.on_connected(c.connection.clone()).await.unwrap();
    let before = harness.published_backplane_messages(&bp);
    m1.send_connection(
        c.connection.connection_id(),
        "Hello",
        &[EncodedArg::from("World")],
    )
    .await
    .unwrap();
    assert_hello_world(&c);
    if let (Some(b), Some(a)) = (before, harness.published_backplane_messages(&bp)) {
        assert_eq!(b, a, "local send_connection must bypass backplane publish");
    }
}

/// Scaleout spec 13/23: `WritingToRemoteConnectionThatFailsDoesNotThrow`.
pub async fn scaleout_13_failing_remote_connection_does_not_throw<H: ScaleoutHarness>(harness: &H) {
    let bp = harness.create_backplane();
    let m1 = harness.create_manager(&bp);
    let m2 = harness.create_manager(&bp);
    let c = TestClient::new();
    c.sink.fail_next_writes("simulated write failure");
    m1.on_connected(c.connection.clone()).await.unwrap();
    m2.send_connection(
        c.connection.connection_id(),
        "Hello",
        &[EncodedArg::from("World")],
    )
    .await
    .unwrap();
}

/// Scaleout spec 14/23: `WritingToGroupWithOneConnectionFailingSecondConnectionStillReceivesMessage`.
pub async fn scaleout_14_group_one_failing_second_receives<H: ScaleoutHarness>(harness: &H) {
    let bp = harness.create_backplane();
    let m1 = harness.create_manager(&bp);
    let m2 = harness.create_manager(&bp);
    let c1 = TestClient::new();
    let c2 = TestClient::new();
    c1.sink.fail_next_writes("simulated write failure");
    m1.on_connected(c1.connection.clone()).await.unwrap();
    m1.on_connected(c2.connection.clone()).await.unwrap();
    m1.add_to_group(c1.connection.connection_id(), "name")
        .await
        .unwrap();
    m1.add_to_group(c2.connection.connection_id(), "name")
        .await
        .unwrap();
    m2.send_group("name", "Hello", &[EncodedArg::from("World")])
        .await
        .unwrap();
    assert_hello_world(&c2);
}

/// Scaleout spec 15/23: `InvokeUserSendsToAllConnectionsForUser`.
pub async fn scaleout_15_invoke_user_sends_to_all_connections<H: ScaleoutHarness>(harness: &H) {
    let bp = harness.create_backplane();
    let m1 = harness.create_manager(&bp);
    let m2 = harness.create_manager(&bp);
    let c1 = TestClient::new().with_user("userA");
    let c2 = TestClient::new().with_user("userA");
    m1.on_connected(c1.connection.clone()).await.unwrap();
    m2.on_connected(c2.connection.clone()).await.unwrap();
    m1.send_user("userA", "Hello", &[EncodedArg::from("World")])
        .await
        .unwrap();
    assert_hello_world(&c1);
    assert_hello_world(&c2);
}

/// Scaleout spec 16/23: `StillSubscribedToUserAfterOneOfMultipleConnectionsAssociatedWithUserDisconnects`.
pub async fn scaleout_16_user_stays_subscribed_after_one_disconnects<H: ScaleoutHarness>(
    harness: &H,
) {
    let bp = harness.create_backplane();
    let m1 = harness.create_manager(&bp);
    let m2 = harness.create_manager(&bp);
    let c1 = TestClient::new().with_user("userA");
    let c2 = TestClient::new().with_user("userA");
    m1.on_connected(c1.connection.clone()).await.unwrap();
    m1.on_connected(c2.connection.clone()).await.unwrap();
    m1.on_disconnected(c1.connection.clone()).await.unwrap();
    m2.send_user("userA", "Hello", &[EncodedArg::from("World")])
        .await
        .unwrap();
    assert!(c1.try_read().is_none());
    assert_hello_world(&c2);
}

/// Scaleout spec 17/23: `CanProcessClientReturnResultAcrossServers`.
pub async fn scaleout_17_client_return_result_across_servers<H: ScaleoutHarness>(harness: &H) {
    let bp = harness.create_backplane();
    let m1 = harness.create_manager(&bp);
    let m2 = harness.create_manager(&bp);
    let c = TestClient::new();
    m1.on_connected(c.connection.clone()).await.unwrap();
    let cid = c.connection.connection_id().to_string();
    let args = vec![EncodedArg::from("test")];

    let invoke_fut = m2.invoke_connection(&cid, "Result", &args);
    let reply_fut = async {
        let frame = c.try_read().expect("expected cross-server invocation");
        let (inv_id, _, _) = decode_json_invocation(&frame);
        m1.set_connection_result(
            &cid,
            &inv_id.unwrap(),
            OwnedCompletionOutcome::Result(json_owned_payload(&10i32)),
        )
        .await
        .unwrap();
    };
    let (res, _) = futures_util::future::join(invoke_fut, reply_fut).await;
    assert_eq!(res.unwrap().decode::<i64>().unwrap(), 10);
}

/// Scaleout spec 18/23: `CanProcessClientReturnErrorResultAcrossServers`.
pub async fn scaleout_18_client_return_error_across_servers<H: ScaleoutHarness>(harness: &H) {
    let bp = harness.create_backplane();
    let m1 = harness.create_manager(&bp);
    let m2 = harness.create_manager(&bp);
    let c = TestClient::new();
    m1.on_connected(c.connection.clone()).await.unwrap();
    let cid = c.connection.connection_id().to_string();
    let args = vec![EncodedArg::from("test")];

    let invoke_fut = m2.invoke_connection(&cid, "Result", &args);
    let reply_fut = async {
        let frame = c.try_read().expect("expected cross-server invocation");
        let (inv_id, _, _) = decode_json_invocation(&frame);
        m1.set_connection_result(
            &cid,
            &inv_id.unwrap(),
            OwnedCompletionOutcome::Error("Error from client".to_string()),
        )
        .await
        .unwrap();
    };
    let (res, _) = futures_util::future::join(invoke_fut, reply_fut).await;
    match res.unwrap_err() {
        ServerError::Hub(ex) => assert_eq!(ex.message, "Error from client"),
        other => panic!("expected HubException, got {other:?}"),
    }
}

/// Scaleout spec 19/23: `ConnectionIDNotPresentMultiServerWhenInvokingClientResult`.
pub async fn scaleout_19_connection_id_not_present_multi_server<H: ScaleoutHarness>(harness: &H) {
    let bp = harness.create_backplane();
    let m1 = harness.create_manager(&bp);
    let _m2 = harness.create_manager(&bp);
    let err = m1
        .invoke_connection("missing-id", "Result", &[EncodedArg::from("test")])
        .await
        .unwrap_err();
    assert!(matches!(
        err,
        ServerError::Io(_) | ServerError::ConnectionNotFound(_) | ServerError::ConnectionClosed(_)
    ));
}

/// Scaleout spec 20/23: `ClientDisconnectsWithoutCompletingClientResultOnSecondServer`.
pub async fn scaleout_20_client_disconnects_on_second_server<H: ScaleoutHarness>(harness: &H) {
    let bp = harness.create_backplane();
    let m1 = harness.create_manager(&bp);
    let m2 = harness.create_manager(&bp);
    let c = TestClient::new();
    m1.on_connected(c.connection.clone()).await.unwrap();
    let cid = c.connection.connection_id().to_string();
    let args = vec![EncodedArg::from("test")];

    let invoke_fut = m2.invoke_connection(&cid, "Result", &args);
    let disconnect_fut = async {
        c.connection.abort();
        m1.on_disconnected(c.connection.clone()).await.unwrap();
    };
    let (res, _) = futures_util::future::join(invoke_fut, disconnect_fut).await;
    assert!(res.is_err());
}

/// Scaleout spec 21/23: `InvocationsFromDifferentServersUseUniqueIDs`.
pub async fn scaleout_21_invocations_from_different_servers_unique_ids<H: ScaleoutHarness>(
    harness: &H,
) {
    let bp = harness.create_backplane();
    let m1 = harness.create_manager(&bp);
    let m2 = harness.create_manager(&bp);
    let c = TestClient::new();
    m1.on_connected(c.connection.clone()).await.unwrap();
    let cid = c.connection.connection_id().to_string();
    let args = vec![EncodedArg::from("test")];

    let inv1 = m1.invoke_connection(&cid, "Result", &args);
    let inv2 = m2.invoke_connection(&cid, "Result", &args);
    let driver = async {
        let (id1, _, _) = decode_json_invocation(&c.try_read().expect("inv1"));
        let (id2, _, _) = decode_json_invocation(&c.try_read().expect("inv2"));
        let id1 = id1.unwrap();
        let id2 = id2.unwrap();
        assert_ne!(id1, id2, "cross-server invocation IDs must be unique");
        m1.set_connection_result(
            &cid,
            &id1,
            OwnedCompletionOutcome::Result(json_owned_payload(&1i32)),
        )
        .await
        .unwrap();
        m1.set_connection_result(
            &cid,
            &id2,
            OwnedCompletionOutcome::Result(json_owned_payload(&2i32)),
        )
        .await
        .unwrap();
    };
    let (r1, r2, _) = futures_util::future::join3(inv1, inv2, driver).await;
    assert_eq!(r1.unwrap().decode::<i32>().unwrap(), 1);
    assert_eq!(r2.unwrap().decode::<i32>().unwrap(), 2);
}

/// Scaleout spec 22/23: `ConnectionDoesNotExist_FailsInvokeConnectionAsync`.
pub async fn scaleout_22_connection_does_not_exist_fails_invoke<H: ScaleoutHarness>(harness: &H) {
    let bp = harness.create_backplane();
    let m1 = harness.create_manager(&bp);
    let err = m1
        .invoke_connection("non-existent", "Result", &[EncodedArg::from("test")])
        .await
        .unwrap_err();
    assert!(matches!(
        err,
        ServerError::Io(_) | ServerError::ConnectionNotFound(_) | ServerError::ConnectionClosed(_)
    ));
}

/// Scaleout spec 23/23: `ClientReturnResultAcrossServersWithWrongReturnedTypeErrors`.
pub async fn scaleout_23_client_return_wrong_type_errors<H: ScaleoutHarness>(harness: &H) {
    let bp = harness.create_backplane();
    let m1 = harness.create_manager(&bp);
    let m2 = harness.create_manager(&bp);
    let c = TestClient::new();
    m1.on_connected(c.connection.clone()).await.unwrap();
    let cid = c.connection.connection_id().to_string();
    let args = vec![EncodedArg::from("test")];

    let invoke_fut = m2.invoke_connection(&cid, "Result", &args);
    let reply_fut = async {
        let frame = c.try_read().expect("expected cross-server invocation");
        let (inv_id, _, _) = decode_json_invocation(&frame);
        m1.set_connection_result(
            &cid,
            &inv_id.unwrap(),
            OwnedCompletionOutcome::Result(json_owned_payload(&"not-an-int")),
        )
        .await
        .unwrap();
    };
    let (res, _) = futures_util::future::join(invoke_fut, reply_fut).await;
    let payload = res.unwrap();
    assert!(payload.decode::<i32>().is_err());
}

/// Runs all **23** upstream `ScaleoutHubLifetimeManagerTests` against `harness` (reusable by
/// Wave 2's in-memory backplane and Wave 3's multi-shard Cloudflare Durable Objects backplane!).
pub async fn run_scaleout_lifetime_manager_spec<H: ScaleoutHarness>(harness: &H) {
    scaleout_01_invoke_all_multiple_servers(harness).await;
    scaleout_02_invoke_all_skips_disconnected(harness).await;
    scaleout_03_invoke_connection_across_servers(harness).await;
    scaleout_04_invoke_group_across_servers(harness).await;
    scaleout_05_disconnect_removes_from_group(harness).await;
    scaleout_06_remove_group_local_not_in_group_noop(harness).await;
    scaleout_07_remove_group_remote_not_in_group_noop(harness).await;
    scaleout_08_add_group_remote_connection(harness).await;
    scaleout_09_add_group_local_idempotent(harness).await;
    scaleout_10_add_group_remote_idempotent(harness).await;
    scaleout_11_remove_group_remote_connection(harness).await;
    scaleout_12_local_connection_does_not_publish(harness).await;
    scaleout_13_failing_remote_connection_does_not_throw(harness).await;
    scaleout_14_group_one_failing_second_receives(harness).await;
    scaleout_15_invoke_user_sends_to_all_connections(harness).await;
    scaleout_16_user_stays_subscribed_after_one_disconnects(harness).await;
    scaleout_17_client_return_result_across_servers(harness).await;
    scaleout_18_client_return_error_across_servers(harness).await;
    scaleout_19_connection_id_not_present_multi_server(harness).await;
    scaleout_20_client_disconnects_on_second_server(harness).await;
    scaleout_21_invocations_from_different_servers_unique_ids(harness).await;
    scaleout_22_connection_does_not_exist_fails_invoke(harness).await;
    scaleout_23_client_return_wrong_type_errors(harness).await;
}

/// In-memory multi-server backplane harness executing all 23 upstream
/// `ScaleoutHubLifetimeManagerTests` in `dxn-signalr-server`.
#[derive(Default)]
pub struct InMemoryScaleoutHarness;

struct PendingCrossServerResult {
    target_conn_id: String,
    return_type: ReturnTypeDescriptor,
    tx: oneshot::Sender<Result<OwnedPayload, ServerError>>,
}

struct InMemoryServerNode {
    server_id: String,
    connections: HubConnectionStore,
    groups: HubGroupList,
    local_results: ClientResultsManager,
    next_invocation_id: AtomicU64,
}

impl InMemoryServerNode {
    fn new(server_id: String) -> Self {
        Self {
            server_id,
            connections: HubConnectionStore::new(),
            groups: HubGroupList::new(),
            local_results: ClientResultsManager::new(),
            next_invocation_id: AtomicU64::new(1),
        }
    }

    fn next_inv_id(&self) -> String {
        format!(
            "{}-{}",
            self.server_id,
            self.next_invocation_id.fetch_add(1, Ordering::SeqCst)
        )
    }
}

#[derive(Default)]
struct InMemoryBackplaneState {
    published_messages: usize,
    next_server_id: u64,
    servers: Vec<Arc<InMemoryServerNode>>,
    cross_server_results: HashMap<String, PendingCrossServerResult>,
}

/// Shared in-memory backplane instance routing broadcasts, group operations, and cross-server
/// client results across simulated server nodes.
#[derive(Default, Clone)]
pub struct InMemoryBackplane {
    state: Arc<Mutex<InMemoryBackplaneState>>,
}

impl InMemoryBackplane {
    /// Returns the number of messages published across the backplane.
    pub fn published_messages(&self) -> usize {
        self.state
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .published_messages
    }

    fn register_server(&self) -> Arc<InMemoryServerNode> {
        let mut guard = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        guard.next_server_id += 1;
        let node = Arc::new(InMemoryServerNode::new(format!(
            "srv-{}",
            guard.next_server_id
        )));
        guard.servers.push(node.clone());
        node
    }

    fn record_publish(&self) {
        self.state
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .published_messages += 1;
    }

    fn all_servers(&self) -> Vec<Arc<InMemoryServerNode>> {
        self.state
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .servers
            .clone()
    }

    fn abort_cross_server_results(&self, conn_id: &str) {
        let to_abort: Vec<PendingCrossServerResult> = {
            let mut guard = self.state.lock().unwrap_or_else(PoisonError::into_inner);
            let matching: Vec<String> = guard
                .cross_server_results
                .iter()
                .filter(|(_, p)| p.target_conn_id == conn_id)
                .map(|(k, _)| k.clone())
                .collect();
            matching
                .into_iter()
                .filter_map(|k| guard.cross_server_results.remove(&k))
                .collect()
        };
        for pending in to_abort {
            let _ = pending
                .tx
                .send(Err(ServerError::ConnectionClosed(conn_id.to_string())));
        }
    }
}

/// Per-server lifetime manager attached to [`InMemoryBackplane`].
pub struct InMemoryScaleoutManager {
    backplane: InMemoryBackplane,
    node: Arc<InMemoryServerNode>,
}

async fn scaleout_broadcast(
    connections: Vec<Arc<HubConnectionContext>>,
    method: &str,
    args: &[EncodedArg],
) {
    if connections.is_empty() {
        return;
    }
    let serialized = SerializedHubMessage::from_message(ServerHubMessage::Invocation {
        invocation_id: None,
        target: method.to_string(),
        arguments: args.to_vec(),
    });
    for conn in connections {
        let _ = conn
            .write_serialized(&serialized, &CancellationToken::none())
            .await;
    }
}

impl HubLifetimeManager for InMemoryScaleoutManager {
    fn on_connected<'a>(
        &'a self,
        conn: Arc<HubConnectionContext>,
    ) -> BoxFuture<'a, Result<(), ServerError>> {
        Box::pin(async move {
            self.node.connections.add(conn);
            Ok(())
        })
    }

    fn on_disconnected<'a>(
        &'a self,
        conn: Arc<HubConnectionContext>,
    ) -> BoxFuture<'a, Result<(), ServerError>> {
        Box::pin(async move {
            let cid = conn.connection_id();
            self.node.connections.remove(cid);
            self.node.groups.remove_disconnected_connection(cid);
            self.node.local_results.abort_connection(cid);
            self.backplane.abort_cross_server_results(cid);
            Ok(())
        })
    }

    fn send_all<'a>(
        &'a self,
        method: &'a str,
        args: &'a [EncodedArg],
    ) -> BoxFuture<'a, Result<(), ServerError>> {
        Box::pin(async move {
            self.backplane.record_publish();
            let mut conns = Vec::new();
            for srv in self.backplane.all_servers() {
                conns.extend(srv.connections.all());
            }
            scaleout_broadcast(conns, method, args).await;
            Ok(())
        })
    }

    fn send_all_except<'a>(
        &'a self,
        method: &'a str,
        args: &'a [EncodedArg],
        excluded: &'a [String],
    ) -> BoxFuture<'a, Result<(), ServerError>> {
        Box::pin(async move {
            self.backplane.record_publish();
            let excl: HashSet<&str> = excluded.iter().map(String::as_str).collect();
            let mut conns = Vec::new();
            for srv in self.backplane.all_servers() {
                conns.extend(
                    srv.connections
                        .all()
                        .into_iter()
                        .filter(|c| !excl.contains(c.connection_id())),
                );
            }
            scaleout_broadcast(conns, method, args).await;
            Ok(())
        })
    }

    fn send_connection<'a>(
        &'a self,
        conn_id: &'a str,
        method: &'a str,
        args: &'a [EncodedArg],
    ) -> BoxFuture<'a, Result<(), ServerError>> {
        Box::pin(async move {
            // Fast path: local connection bypasses backplane publish (Scaleout spec 12/23).
            if let Some(local) = self.node.connections.get(conn_id) {
                let msg = ServerHubMessage::Invocation {
                    invocation_id: None,
                    target: method.to_string(),
                    arguments: args.to_vec(),
                };
                let _ = local.write_message(&msg, &CancellationToken::none()).await;
                return Ok(());
            }
            self.backplane.record_publish();
            for srv in self.backplane.all_servers() {
                if let Some(remote) = srv.connections.get(conn_id) {
                    let msg = ServerHubMessage::Invocation {
                        invocation_id: None,
                        target: method.to_string(),
                        arguments: args.to_vec(),
                    };
                    let _ = remote.write_message(&msg, &CancellationToken::none()).await;
                    break;
                }
            }
            Ok(())
        })
    }

    fn send_connections<'a>(
        &'a self,
        conn_ids: &'a [String],
        method: &'a str,
        args: &'a [EncodedArg],
    ) -> BoxFuture<'a, Result<(), ServerError>> {
        Box::pin(async move {
            self.backplane.record_publish();
            let mut seen = HashSet::new();
            let mut conns = Vec::new();
            let servers = self.backplane.all_servers();
            for cid in conn_ids {
                if seen.insert(cid.as_str()) {
                    for srv in &servers {
                        if let Some(c) = srv.connections.get(cid) {
                            conns.push(c);
                            break;
                        }
                    }
                }
            }
            scaleout_broadcast(conns, method, args).await;
            Ok(())
        })
    }

    fn send_group<'a>(
        &'a self,
        group: &'a str,
        method: &'a str,
        args: &'a [EncodedArg],
    ) -> BoxFuture<'a, Result<(), ServerError>> {
        Box::pin(async move {
            self.backplane.record_publish();
            let mut conns = Vec::new();
            for srv in self.backplane.all_servers() {
                if let Some(members) = srv.groups.get(group) {
                    conns.extend(members.into_values());
                }
            }
            scaleout_broadcast(conns, method, args).await;
            Ok(())
        })
    }

    fn send_group_except<'a>(
        &'a self,
        group: &'a str,
        method: &'a str,
        args: &'a [EncodedArg],
        excluded: &'a [String],
    ) -> BoxFuture<'a, Result<(), ServerError>> {
        Box::pin(async move {
            self.backplane.record_publish();
            let excl: HashSet<&str> = excluded.iter().map(String::as_str).collect();
            let mut conns = Vec::new();
            for srv in self.backplane.all_servers() {
                if let Some(members) = srv.groups.get(group) {
                    conns.extend(
                        members
                            .into_iter()
                            .filter(|(id, _)| !excl.contains(id.as_str()))
                            .map(|(_, c)| c),
                    );
                }
            }
            scaleout_broadcast(conns, method, args).await;
            Ok(())
        })
    }

    fn send_groups<'a>(
        &'a self,
        groups: &'a [String],
        method: &'a str,
        args: &'a [EncodedArg],
    ) -> BoxFuture<'a, Result<(), ServerError>> {
        Box::pin(async move {
            self.backplane.record_publish();
            let mut conns = Vec::new();
            for srv in self.backplane.all_servers() {
                for g in groups {
                    if let Some(members) = srv.groups.get(g) {
                        conns.extend(members.into_values());
                    }
                }
            }
            scaleout_broadcast(conns, method, args).await;
            Ok(())
        })
    }

    fn send_user<'a>(
        &'a self,
        user_id: &'a str,
        method: &'a str,
        args: &'a [EncodedArg],
    ) -> BoxFuture<'a, Result<(), ServerError>> {
        Box::pin(async move {
            self.backplane.record_publish();
            let mut conns = Vec::new();
            for srv in self.backplane.all_servers() {
                conns.extend(
                    srv.connections
                        .all()
                        .into_iter()
                        .filter(|c| c.user_identifier().as_deref() == Some(user_id)),
                );
            }
            scaleout_broadcast(conns, method, args).await;
            Ok(())
        })
    }

    fn send_users<'a>(
        &'a self,
        user_ids: &'a [String],
        method: &'a str,
        args: &'a [EncodedArg],
    ) -> BoxFuture<'a, Result<(), ServerError>> {
        Box::pin(async move {
            self.backplane.record_publish();
            let users: HashSet<&str> = user_ids.iter().map(String::as_str).collect();
            let mut conns = Vec::new();
            for srv in self.backplane.all_servers() {
                conns.extend(srv.connections.all().into_iter().filter(|c| {
                    c.user_identifier()
                        .as_deref()
                        .is_some_and(|u| users.contains(u))
                }));
            }
            scaleout_broadcast(conns, method, args).await;
            Ok(())
        })
    }

    fn add_to_group<'a>(
        &'a self,
        conn_id: &'a str,
        group: &'a str,
    ) -> BoxFuture<'a, Result<(), ServerError>> {
        Box::pin(async move {
            if let Some(local) = self.node.connections.get(conn_id) {
                self.node.groups.add(local, group);
                return Ok(());
            }
            self.backplane.record_publish();
            for srv in self.backplane.all_servers() {
                if let Some(remote) = srv.connections.get(conn_id) {
                    srv.groups.add(remote, group);
                    break;
                }
            }
            Ok(())
        })
    }

    fn remove_from_group<'a>(
        &'a self,
        conn_id: &'a str,
        group: &'a str,
    ) -> BoxFuture<'a, Result<(), ServerError>> {
        Box::pin(async move {
            if self.node.connections.get(conn_id).is_some() {
                self.node.groups.remove(conn_id, group);
                return Ok(());
            }
            self.backplane.record_publish();
            for srv in self.backplane.all_servers() {
                if srv.connections.get(conn_id).is_some() {
                    srv.groups.remove(conn_id, group);
                    break;
                }
            }
            Ok(())
        })
    }

    fn invoke_connection<'a>(
        &'a self,
        conn_id: &'a str,
        method: &'a str,
        args: &'a [EncodedArg],
    ) -> BoxFuture<'a, Result<OwnedPayload, ServerError>> {
        Box::pin(async move {
            let invocation_id = self.node.next_inv_id();
            if let Some(local) = self.node.connections.get(conn_id) {
                let rx = self.node.local_results.add_invocation(
                    conn_id.to_string(),
                    invocation_id.clone(),
                    ReturnTypeDescriptor::of::<OwnedPayload>(),
                    &CancellationToken::none(),
                );
                let msg = ServerHubMessage::Invocation {
                    invocation_id: Some(invocation_id.clone()),
                    target: method.to_string(),
                    arguments: args.to_vec(),
                };
                if let Err(err) = local.write_message(&msg, &CancellationToken::none()).await {
                    self.node.local_results.remove_invocation(&invocation_id);
                    return Err(err);
                }
                return match rx.await {
                    Ok(res) => res,
                    Err(_) => Err(ServerError::ConnectionClosed(conn_id.to_string())),
                };
            }

            self.backplane.record_publish();
            let remote = self
                .backplane
                .all_servers()
                .into_iter()
                .find_map(|srv| srv.connections.get(conn_id));
            let Some(remote) = remote else {
                return Err(ServerError::Io(format!(
                    "Connection '{conn_id}' does not exist."
                )));
            };

            let (tx, rx) = oneshot::channel();
            {
                let mut guard = self
                    .backplane
                    .state
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner);
                guard.cross_server_results.insert(
                    invocation_id.clone(),
                    PendingCrossServerResult {
                        target_conn_id: conn_id.to_string(),
                        return_type: ReturnTypeDescriptor::of::<OwnedPayload>(),
                        tx,
                    },
                );
            }
            let msg = ServerHubMessage::Invocation {
                invocation_id: Some(invocation_id.clone()),
                target: method.to_string(),
                arguments: args.to_vec(),
            };
            if let Err(err) = remote.write_message(&msg, &CancellationToken::none()).await {
                self.backplane
                    .state
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .cross_server_results
                    .remove(&invocation_id);
                return Err(err);
            }
            match rx.await {
                Ok(res) => res,
                Err(_) => Err(ServerError::ConnectionClosed(conn_id.to_string())),
            }
        })
    }

    fn set_connection_result<'a>(
        &'a self,
        conn_id: &'a str,
        invocation_id: &'a str,
        outcome: OwnedCompletionOutcome,
    ) -> BoxFuture<'a, Result<(), ServerError>> {
        Box::pin(async move {
            if self
                .node
                .local_results
                .try_get_return_type(invocation_id)
                .is_some()
            {
                return self.node.local_results.try_complete_result(
                    conn_id,
                    invocation_id,
                    outcome,
                );
            }
            let pending = {
                let mut guard = self
                    .backplane
                    .state
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner);
                if let Some(existing) = guard.cross_server_results.get(invocation_id) {
                    if existing.target_conn_id != conn_id {
                        return Err(ServerError::InvalidOperation(format!(
                            "Connection ID '{conn_id}' is not valid for invocation ID '{invocation_id}'."
                        )));
                    }
                }
                guard.cross_server_results.remove(invocation_id)
            };
            if let Some(entry) = pending {
                let result = match outcome {
                    OwnedCompletionOutcome::Result(payload) => Ok(payload),
                    OwnedCompletionOutcome::Void => {
                        serde_json::value::to_raw_value(&serde_json::Value::Null)
                            .map(OwnedPayload::Json)
                            .map_err(|e| ServerError::Internal(e.to_string()))
                    }
                    OwnedCompletionOutcome::Error(msg) => {
                        Err(ServerError::Hub(HubException::new(msg)))
                    }
                };
                let _ = entry.tx.send(result);
            }
            Ok(())
        })
    }

    fn try_get_return_type(&self, invocation_id: &str) -> Option<ReturnTypeDescriptor> {
        if let Some(rt) = self.node.local_results.try_get_return_type(invocation_id) {
            return Some(rt);
        }
        self.backplane
            .state
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .cross_server_results
            .get(invocation_id)
            .map(|p| p.return_type.clone())
    }
}

impl ScaleoutHarness for InMemoryScaleoutHarness {
    type Backplane = InMemoryBackplane;
    type Manager = InMemoryScaleoutManager;

    fn create_backplane(&self) -> Self::Backplane {
        InMemoryBackplane::default()
    }

    fn create_manager(&self, backplane: &Self::Backplane) -> Self::Manager {
        let node = backplane.register_server();
        InMemoryScaleoutManager {
            backplane: backplane.clone(),
            node,
        }
    }

    fn published_backplane_messages(&self, backplane: &Self::Backplane) -> Option<usize> {
        Some(backplane.published_messages())
    }
}

#[allow(dead_code)]
fn _assert_return_type_descriptor_used() {
    let _ = ReturnTypeDescriptor::of::<i32>();
}
