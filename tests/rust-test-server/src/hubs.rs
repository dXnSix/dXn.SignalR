use std::{
    future::Future,
    pin::Pin,
    sync::Arc,
    task::{Context, Poll},
    time::Duration,
};

use dxn_signalr_macros::{hub, hub_client};
use dxn_signalr_protocol::{BoxFuture, TransportKind};
use dxn_signalr_server::{
    ClientStreamReceiver, EncodedArg, GroupManager, Hub, HubBuilder, HubCallerClients,
    HubCallerContext, HubContext, HubDescriptor, HubException, HubMethodContext, ServerError,
    ServerStream, SingleClientProxyExt, TypedHubCallerClients, CLAIM_NAME,
};
use futures_core::Stream;
use futures_util::{SinkExt, StreamExt};
use serde::{Deserialize, Serialize};

use crate::{
    runtime::format_transfer_format,
    state::{describe_btree_request, CancellationProbeSnapshot, CancellationProbeState, TestState},
};

pub const SOURCE_CLAIM: &str = "e2e-auth-source";
pub const GENERATION_CLAIM: &str = "e2e-token-generation";

/// Strongly-typed client proxy demonstrating `#[hub_client]` + `#[hub_method]` codegen.
#[hub_client]
pub trait TestClientContract {
    #[hub_method("ReceiveBroadcast")]
    fn receive_broadcast(&self, message: &str) -> BoxFuture<'_, Result<(), ServerError>>;

    #[hub_method("ReceiveGroupMessage")]
    fn receive_group_message(
        &self,
        group: &str,
        message: &str,
    ) -> BoxFuture<'_, Result<(), ServerError>>;

    #[hub_method("ReceiveUserMessage")]
    fn receive_user_message(&self, message: &str) -> BoxFuture<'_, Result<(), ServerError>>;
}

/// Wire names match `TestEntity` in `.NET` `dXn.SignalR.TestService` and the Rust client scenarios.
#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub struct TestEntity {
    pub number: i32,
    pub text: String,
}

/// Wire names match `ComplexEntity` in `.NET` `dXn.SignalR.TestService`.
#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub struct ComplexEntity {
    pub entity_id: i32,
    pub display_name: String,
    pub tags: Vec<String>,
    pub nested: Option<TestEntity>,
    pub optional_note: Option<String>,
}

#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct TransportDetails {
    pub connection_id: String,
    pub transport_id: String,
    pub transfer_format: String,
    pub transport: String,
}

/// Main SignalR test hub built with the `#[hub]` and `#[hub_method]` procedural macros.
pub struct TestHub {
    state: TestState,
    hub_context: HubContext<TestHub>,
}

impl TestHub {
    pub fn new(state: TestState, hub_context: HubContext<TestHub>) -> Self {
        Self { state, hub_context }
    }
}

impl Hub for TestHub {}

#[hub]
impl TestHub {
    #[hub_method("SingleEntity")]
    pub async fn single_entity(&self) -> TestEntity {
        TestEntity {
            number: 1,
            text: "test".to_string(),
        }
    }

    #[hub_method("ConnectionIdentity")]
    pub fn connection_identity(&self, ctx: &HubCallerContext) -> String {
        ctx.connection_id().to_string()
    }

    #[hub_method("TransportDetails")]
    pub fn transport_details(&self, ctx: &HubCallerContext) -> TransportDetails {
        let cid = ctx.connection_id().to_string();
        let token = self
            .state
            .connection_token(&cid)
            .or_else(|| {
                ctx.get_http_context()
                    .and_then(|h| h.query.get("id").cloned())
            })
            .unwrap_or_default();

        let (transfer_format, transport) = if let Some(http_conn) = self
            .state
            .http_manager()
            .try_get_connection(if token.is_empty() { &cid } else { &token })
        {
            let transport_name = match http_conn.transport_type() {
                Some(TransportKind::WebSockets) => "WebSockets",
                Some(TransportKind::ServerSentEvents) => "ServerSentEvents",
                Some(TransportKind::LongPolling) => "LongPolling",
                _ => "WebSockets",
            };
            let proto_format = ctx
                .connection()
                .protocol()
                .map(|p| format_transfer_format(p.transfer_format()))
                .unwrap_or_else(|| format_transfer_format(http_conn.transfer_format()));
            (proto_format.to_string(), transport_name.to_string())
        } else {
            let proto_format = ctx
                .connection()
                .protocol()
                .map(|p| format_transfer_format(p.transfer_format()))
                .unwrap_or("Text");
            (proto_format.to_string(), "WebSockets".to_string())
        };

        TransportDetails {
            connection_id: cid,
            transport_id: token,
            transfer_format,
            transport,
        }
    }

    /// Echoes any JSON/MessagePack value (works for both `Echo(7)` and `Echo("hello")`).
    #[hub_method("Echo")]
    pub fn echo(&self, value: serde_json::Value) -> serde_json::Value {
        value
    }

    #[hub_method("Add")]
    pub fn add(&self, a: i32, b: i32) -> i32 {
        a + b
    }

    #[hub_method("ThrowHubException")]
    pub fn throw_hub_exception(&self, message: String) -> Result<i32, ServerError> {
        Err(ServerError::Hub(HubException::new(message)))
    }

    #[hub_method("ThrowError")]
    pub fn throw_error(&self, message: String) -> Result<i32, ServerError> {
        Err(ServerError::Internal(message))
    }

    #[hub_method("Fail")]
    pub fn fail(&self, message: String) -> Result<i32, ServerError> {
        Err(ServerError::Internal(message))
    }

    #[hub_method("VoidCall")]
    pub fn void_call(&self, ctx: &HubCallerContext) {
        self.state
            .record_send(ctx.connection_id(), "void-call".to_string());
    }

    #[hub_method("AccessTokenProbe")]
    pub fn access_token_probe(&self, ctx: &HubCallerContext) -> String {
        if let Some(http) = ctx.get_http_context() {
            if let Some(auth) = http.headers.get("authorization") {
                if let Some(rest) = auth
                    .strip_prefix("Bearer ")
                    .or_else(|| auth.strip_prefix("bearer "))
                {
                    return rest.trim().to_string();
                }
            }
            if let Some(tok) = http.query.get("access_token") {
                return tok.clone();
            }
        }
        String::new()
    }

    #[hub_method("EchoComplex")]
    pub fn echo_complex(&self, entity: ComplexEntity) -> ComplexEntity {
        let mut tags = entity.tags;
        tags.push("server".to_string());
        ComplexEntity {
            entity_id: entity.entity_id + 1,
            display_name: entity.display_name.to_uppercase(),
            tags,
            nested: entity.nested.map(|n| TestEntity {
                text: n.text,
                number: n.number * 2,
            }),
            optional_note: entity.optional_note,
        }
    }

    #[hub_method("DescribeComplex")]
    pub fn describe_complex(&self, entity: ComplexEntity) -> String {
        let nested_desc = match entity.nested {
            Some(n) => format!("{}:{}", n.text, n.number),
            None => ":".to_string(),
        };
        let note = entity.optional_note.unwrap_or_else(|| "null".to_string());
        format!(
            "{}|{}|{}|{}|{}",
            entity.entity_id,
            entity.display_name,
            entity.tags.join(","),
            nested_desc,
            note
        )
    }

    #[hub_method("Record")]
    pub fn record(&self, ctx: &HubCallerContext, value: String) {
        self.state.record_send(ctx.connection_id(), value);
    }

    #[hub_method("RecordPair")]
    pub fn record_pair(&self, ctx: &HubCallerContext, text: String, number: i32) {
        self.state
            .record_send(ctx.connection_id(), format!("{text}:{number}"));
    }

    #[hub_method("RecordedSends")]
    pub fn recorded_sends(&self, ctx: &HubCallerContext) -> Vec<String> {
        self.state.recorded_sends(ctx.connection_id())
    }

    #[hub_method("JoinGroup")]
    pub async fn join_group(
        &self,
        ctx: &HubCallerContext,
        groups: Arc<dyn GroupManager>,
        group_name: String,
    ) -> Result<(), ServerError> {
        groups.add_to_group(ctx.connection_id(), &group_name).await
    }

    #[hub_method("LeaveGroup")]
    pub async fn leave_group(
        &self,
        ctx: &HubCallerContext,
        groups: Arc<dyn GroupManager>,
        group_name: String,
    ) -> Result<(), ServerError> {
        groups
            .remove_from_group(ctx.connection_id(), &group_name)
            .await
    }

    #[hub_method("SendToGroup")]
    pub async fn send_to_group(
        &self,
        clients: Arc<dyn HubCallerClients>,
        group_name: String,
        message: String,
    ) -> Result<(), ServerError> {
        let typed = TypedHubCallerClients::<TestClientContractProxy>::new(clients);
        typed
            .group(group_name.clone())
            .receive_group_message(&group_name, &message)
            .await
    }

    #[hub_method("BroadcastAll")]
    pub async fn broadcast_all(
        &self,
        clients: Arc<dyn HubCallerClients>,
        message: String,
    ) -> Result<(), ServerError> {
        let typed = TypedHubCallerClients::<TestClientContractProxy>::new(clients);
        typed.all().receive_broadcast(&message).await
    }

    #[hub_method("SendToUser")]
    pub async fn send_to_user(
        &self,
        clients: Arc<dyn HubCallerClients>,
        user_id: String,
        message: String,
    ) -> Result<(), ServerError> {
        let proxy = TestClientContractProxy::new(clients.user(user_id));
        proxy.receive_user_message(&message).await
    }

    #[hub_method("TriggerCallback")]
    pub async fn trigger_callback(
        &self,
        clients: Arc<dyn HubCallerClients>,
        callback: String,
    ) -> Result<(), ServerError> {
        clients.caller().send_core(&callback, &[]).await
    }

    #[hub_method("TriggerEntityCallback")]
    pub async fn trigger_entity_callback(
        &self,
        clients: Arc<dyn HubCallerClients>,
        callback: String,
    ) -> Result<(), ServerError> {
        let arg = EncodedArg::from_serialize(&TestEntity {
            text: "callback".to_string(),
            number: 1,
        })?;
        clients.caller().send_core(&callback, &[arg]).await
    }

    #[hub_method("TriggerMultiArgumentCallback")]
    pub async fn trigger_multi_argument_callback(
        &self,
        clients: Arc<dyn HubCallerClients>,
        callback: String,
    ) -> Result<(), ServerError> {
        let args = [
            EncodedArg::from("alpha"),
            EncodedArg::from(42i32),
            EncodedArg::from_serialize(&TestEntity {
                text: "multi".to_string(),
                number: 7,
            })?,
        ];
        clients.caller().send_core(&callback, &args).await
    }

    #[hub_method("TriggerEntityResponse")]
    pub async fn trigger_entity_response(
        &self,
        clients: Arc<dyn HubCallerClients>,
        callback: String,
    ) -> Result<bool, ServerError> {
        let arg = EncodedArg::from_serialize(&TestEntity {
            text: "requested response".to_string(),
            number: 1,
        })?;
        let ret: TestEntity = clients.caller().invoke(&callback, &[arg]).await?;
        Ok(ret.number == 1)
    }

    #[hub_method("RequestClientResult")]
    pub fn request_client_result(&self, ctx: &HubCallerContext, callback: String, value: i32) {
        let connection_id = ctx.connection_id().to_string();
        let hub_context = self.hub_context.clone();
        let state = self.state.clone();
        tokio::spawn(async move {
            let client = hub_context.clients().client(connection_id.clone());
            let arg = EncodedArg::from(value);
            let res = tokio::time::timeout(
                Duration::from_secs(20),
                client.invoke::<i32>(&callback, &[arg]),
            )
            .await;
            match res {
                Ok(Ok(val)) => state.record_client_result(&connection_id, val),
                Ok(Err(ServerError::Hub(err))) => {
                    state.record_client_result_error(&connection_id, err.message);
                }
                Ok(Err(err)) => {
                    state.record_client_result_error(&connection_id, err.to_string());
                }
                Err(_) => {
                    state.record_client_result_error(
                        &connection_id,
                        "Client didn't provide a result.".to_string(),
                    );
                }
            }
        });
    }

    #[hub_method("ClientResult")]
    pub fn client_result(&self, ctx: &HubCallerContext) -> Option<i32> {
        self.state.client_result(ctx.connection_id())
    }

    #[hub_method("TakeClientResultError")]
    pub fn take_client_result_error(&self, ctx: &HubCallerContext) -> Option<String> {
        self.state.take_client_result_error(ctx.connection_id())
    }

    #[hub_method("DisconnectCount")]
    pub fn disconnect_count(&self, connection_id: String) -> i32 {
        self.state.disconnect_count(&connection_id)
    }

    #[hub_method("DisconnectError")]
    pub fn disconnect_error(&self, connection_id: String) -> Option<String> {
        self.state.disconnect_error(&connection_id)
    }

    #[hub_method("NegotiateRequest")]
    pub fn negotiate_request(&self, hub_path: String) -> Vec<String> {
        self.state.negotiate_request(&hub_path)
    }

    #[hub_method("TransportRequest")]
    pub fn transport_request(&self, ctx: &HubCallerContext) -> Vec<String> {
        let cid = ctx.connection_id();
        let token = self.state.connection_token(cid);
        let stored = self.state.transport_request(cid, token.as_deref());
        if !stored.is_empty() {
            return stored;
        }
        if let Some(http) = ctx.get_http_context() {
            return describe_btree_request(&http.headers, &http.query, cid);
        }
        Vec::new()
    }

    #[hub_method("ClientCloseMessages")]
    pub fn client_close_messages(&self) -> i32 {
        self.state.client_close_messages()
    }

    #[hub_method("DelayNextNegotiation")]
    pub fn delay_next_negotiation(&self, hub_path: String, milliseconds: i32) {
        self.state
            .delay_next_negotiation(&hub_path, Duration::from_millis(milliseconds.max(0) as u64));
    }

    #[hub_method("EchoText")]
    pub fn echo_text(&self, payload: String) -> String {
        payload
    }

    #[hub_method("TextLength")]
    pub fn text_length(&self, payload: String) -> i32 {
        payload.len() as i32
    }

    #[hub_method("LargeText")]
    pub fn large_text(&self, length: i32) -> String {
        "x".repeat(length.max(0) as usize)
    }

    #[hub_method("ScheduleServerClose")]
    pub fn schedule_server_close(
        &self,
        ctx: &HubCallerContext,
        allow_reconnect: bool,
        delay_milliseconds: i32,
    ) {
        self.state.schedule_close(
            ctx.connection_id(),
            allow_reconnect,
            Duration::from_millis(delay_milliseconds.max(0) as u64),
        );
    }

    #[hub_method("RejectNegotiation")]
    pub fn reject_negotiation(&self, hub_path: String, milliseconds: i32) {
        self.state
            .reject_negotiation(&hub_path, Duration::from_millis(milliseconds.max(0) as u64));
    }

    #[hub_method("NegotiateCount")]
    pub fn negotiate_count(&self, hub_path: String) -> i32 {
        self.state.negotiate_count(&hub_path)
    }

    #[hub_method("ResetCancellationProbe")]
    pub fn reset_cancellation_probe(&self, ctx: &HubCallerContext) -> bool {
        self.state.reset_cancellation_probe(ctx.connection_id());
        true
    }

    #[hub_method("CancellationProbeStatus")]
    pub fn cancellation_probe_status(&self, ctx: &HubCallerContext) -> CancellationProbeSnapshot {
        self.state
            .cancellation_probe(ctx.connection_id())
            .snapshot()
    }

    #[hub_method("CancellationProbeStream")]
    pub fn cancellation_probe_stream(
        &self,
        ctx: &HubCallerContext,
        delay_milliseconds: i32,
    ) -> ServerStream {
        let probe = self.state.cancellation_probe(ctx.connection_id());
        probe.start();
        let delay = Duration::from_millis(delay_milliseconds.max(1) as u64);
        Box::pin(ProbeTimerStream {
            probe,
            delay,
            next_value: 0,
            sleep: Box::pin(tokio::time::sleep(delay)),
            finished_normally: false,
        })
    }

    #[hub_method("CounterStream")]
    pub fn counter_stream(&self, count: i32, delay_milliseconds: i32) -> ServerStream {
        let count = count.max(0);
        let delay = Duration::from_millis(delay_milliseconds.max(0) as u64);
        Box::pin(async_stream_from_channel(move |mut tx| async move {
            for i in 1..=count {
                if !delay.is_zero() {
                    tokio::time::sleep(delay).await;
                }
                if tx.send(Ok(EncodedArg::from(i))).await.is_err() {
                    break;
                }
            }
        }))
    }

    #[hub_method("FailingSequence")]
    pub fn failing_sequence(&self, count: i32, fail_after: i32) -> ServerStream {
        Box::pin(async_stream_from_channel(move |mut tx| async move {
            for value in 1..=count {
                if value > fail_after {
                    let _ = tx
                        .send(Err(ServerError::Internal(format!(
                            "FailingSequence failed after {fail_after} items"
                        ))))
                        .await;
                    return;
                }
                tokio::task::yield_now().await;
                if tx.send(Ok(EncodedArg::from(value))).await.is_err() {
                    return;
                }
            }
        }))
    }

    #[hub_method("OrderedSequence")]
    pub fn ordered_sequence(&self, count: i32, delay_milliseconds: i32) -> ServerStream {
        let delay = Duration::from_millis(delay_milliseconds.max(0) as u64);
        Box::pin(async_stream_from_channel(move |mut tx| async move {
            for value in 1..=count {
                if !delay.is_zero() {
                    tokio::time::sleep(delay).await;
                }
                if tx.send(Ok(EncodedArg::from(value))).await.is_err() {
                    break;
                }
            }
        }))
    }

    #[hub_method("TriggerOrderedCallbacks")]
    pub async fn trigger_ordered_callbacks(
        &self,
        clients: Arc<dyn HubCallerClients>,
        callback: String,
        count: i32,
    ) -> Result<(), ServerError> {
        for value in 1..=count {
            clients
                .caller()
                .send_core(&callback, &[EncodedArg::from(value)])
                .await?;
        }
        Ok(())
    }

    #[hub_method("HundredEntities")]
    pub fn hundred_entities(&self) -> ServerStream {
        Box::pin(async_stream_from_channel(|mut tx| async move {
            for i in 0..100 {
                let entity = TestEntity {
                    number: i + 1,
                    text: format!("test {}", i + 1),
                };
                let encoded = match EncodedArg::from_serialize(&entity) {
                    Ok(v) => v,
                    Err(e) => {
                        let _ = tx.send(Err(e)).await;
                        return;
                    }
                };
                if tx.send(Ok(encoded)).await.is_err() {
                    break;
                }
            }
        }))
    }

    #[hub_method("MillionEntities")]
    pub fn million_entities(&self, ctx: &HubCallerContext) -> ServerStream {
        let aborted = ctx.connection_aborted();
        Box::pin(async_stream_from_channel(move |mut tx| async move {
            for i in 0..100_000 {
                if aborted.is_cancelled() {
                    break;
                }
                let entity = TestEntity {
                    number: i + 1,
                    text: format!("test {}", i + 1),
                };
                let encoded = match EncodedArg::from_serialize(&entity) {
                    Ok(v) => v,
                    Err(e) => {
                        let _ = tx.send(Err(e)).await;
                        return;
                    }
                };
                if tx.send(Ok(encoded)).await.is_err() {
                    break;
                }
            }
        }))
    }

    #[hub_method("PushEntity")]
    pub fn push_entity(&self, _entity: TestEntity) -> bool {
        true
    }

    #[hub_method("PushTwoEntities")]
    pub fn push_two_entities(&self, entity1: TestEntity, entity2: TestEntity) -> TestEntity {
        TestEntity {
            text: format!("{}_{}", entity1.text, entity2.text),
            number: entity1.number + entity2.number,
        }
    }

    #[hub_method("DelayedConnectionIdentity")]
    pub async fn delayed_connection_identity(
        &self,
        ctx: &HubCallerContext,
        delay_milliseconds: i32,
    ) -> String {
        tokio::time::sleep(Duration::from_millis(delay_milliseconds.max(0) as u64)).await;
        ctx.connection_id().to_string()
    }

    #[hub_method("AbortPhysicalTransport")]
    pub async fn abort_physical_transport(&self, ctx: &HubCallerContext) {
        let cid = ctx.connection_id().to_string();
        let token = self.state.connection_token(&cid);
        tokio::time::sleep(Duration::from_millis(1200)).await;
        self.state.increment_transport_abort(&cid);
        sever_physical_transport(&self.state, &cid, token.as_deref()).await;
    }

    #[hub_method("AbortPhysicalTransportAndRejectResume")]
    pub async fn abort_physical_transport_and_reject_resume(&self, ctx: &HubCallerContext) {
        let cid = ctx.connection_id().to_string();
        let token = self.state.connection_token(&cid);
        tokio::time::sleep(Duration::from_millis(1200)).await;
        if let Some(ref tok) = token {
            self.state.reject_next_resume(tok);
        }
        self.state.increment_transport_abort(&cid);
        sever_physical_transport(&self.state, &cid, token.as_deref()).await;
    }

    #[hub_method("ResumeRejections")]
    pub fn resume_rejections(&self) -> i32 {
        self.state.resume_rejections()
    }

    #[hub_method("TransportAbortCount")]
    pub fn transport_abort_count(&self, ctx: &HubCallerContext) -> i32 {
        self.state.transport_abort_count(ctx.connection_id())
    }

    #[hub_method("IssueToken")]
    pub fn issue_token(&self) -> String {
        self.state.issue_rotating_token()
    }

    #[hub_method("RotateTokens")]
    pub fn rotate_tokens(&self) -> i32 {
        self.state.rotate_tokens()
    }

    #[hub_method("SumStream")]
    pub async fn sum_stream(&self, numbers: ClientStreamReceiver) -> Result<i32, ServerError> {
        sum_receiver(numbers).await
    }

    #[hub_method("SumChannel")]
    pub async fn sum_channel(&self, numbers: ClientStreamReceiver) -> Result<i32, ServerError> {
        sum_receiver(numbers).await
    }

    #[hub_method("SumWithOffset")]
    pub async fn sum_with_offset(
        &self,
        offset: i32,
        numbers: ClientStreamReceiver,
    ) -> Result<i32, ServerError> {
        Ok(offset + sum_receiver(numbers).await?)
    }

    #[hub_method("DoubleStream")]
    pub fn double_stream(&self, numbers: ClientStreamReceiver) -> ServerStream {
        let mut rx = numbers.into_inner();
        Box::pin(async_stream_from_channel(move |mut tx| async move {
            while let Some(item) = rx.next().await {
                match item {
                    Ok(payload) => match payload.decode::<i32>() {
                        Ok(n) => {
                            if tx.send(Ok(EncodedArg::from(n * 2))).await.is_err() {
                                break;
                            }
                        }
                        Err(err) => {
                            let _ = tx.send(Err(ServerError::Protocol(err))).await;
                            break;
                        }
                    },
                    Err(err) => {
                        let _ = tx.send(Err(err)).await;
                        break;
                    }
                }
            }
        }))
    }

    #[hub_method("ObserveStream")]
    pub async fn observe_stream(
        &self,
        ctx: &HubCallerContext,
        numbers: ClientStreamReceiver,
    ) -> Result<i32, ServerError> {
        let cid = ctx.connection_id().to_string();
        match sum_receiver(numbers).await {
            Ok(sum) => {
                self.state
                    .record_stream_outcome(&cid, format!("completed:{sum}"));
                Ok(sum)
            }
            Err(err) => {
                self.state
                    .record_stream_outcome(&cid, format!("error:{}", server_error_message(&err)));
                Err(err)
            }
        }
    }

    #[hub_method("ObserveUpload")]
    pub fn observe_upload(
        &self,
        ctx: &HubCallerContext,
        numbers: ClientStreamReceiver,
    ) -> ServerStream {
        let cid = ctx.connection_id().to_string();
        let state = self.state.clone();
        tokio::spawn(async move {
            match sum_receiver(numbers).await {
                Ok(sum) => state.record_stream_outcome(&cid, format!("completed:{sum}")),
                Err(err) => state
                    .record_stream_outcome(&cid, format!("error:{}", server_error_message(&err))),
            }
        });
        // Keep stream open until canceled (matches TestHub.ObserveUpload returning an open ChannelReader).
        Box::pin(async_stream_from_channel(|tx| async move {
            let _keep_open = tx;
            futures_util::future::pending::<()>().await;
        }))
    }

    #[hub_method("StreamOutcome")]
    pub fn stream_outcome(&self, ctx: &HubCallerContext) -> String {
        self.state.stream_outcome(ctx.connection_id())
    }
}

async fn sum_receiver(numbers: ClientStreamReceiver) -> Result<i32, ServerError> {
    let mut rx = numbers.into_inner();
    let mut sum = 0i32;
    while let Some(item) = rx.next().await {
        let payload = item?;
        let n: i32 = payload.decode()?;
        sum += n;
    }
    Ok(sum)
}

fn server_error_message(err: &ServerError) -> String {
    match err {
        ServerError::Hub(h) => h.message.clone(),
        other => other.to_string(),
    }
}

async fn sever_physical_transport(state: &TestState, connection_id: &str, token: Option<&str>) {
    let key = token.unwrap_or(connection_id);
    if let Some(http_conn) = state.http_manager().try_get_connection(key) {
        if http_conn.is_stateful_reconnect_enabled() {
            // Pause live outbound writes before severing the socket so all subsequent frames are
            // buffered for ordered replay after the resumed transport exchanges Sequence messages.
            state.pause_stateful_sink(key).await;
            state.pause_stateful_sink(connection_id).await;
            // Abruptly sever the underlying TCP socket (no WebSocket Close frame) so the server
            // transitions the connection to Inactive without disposing it, matching Kestrel's
            // `HttpContext.Abort()`.
            if state.abort_token_socket(key) || state.abort_token_socket(connection_id) {
                return;
            }
            let _ = http_conn.cancel_previous_poll().await;
            return;
        }
        // For non-stateful connections (WS / SSE / Long Polling), sever TCP + dispose.
        let _ = state.abort_token_socket(key);
        let _ = state.abort_token_socket(connection_id);
        let _ = http_conn.cancel_previous_poll().await;
        let _ = state
            .http_manager()
            .dispose_and_remove(&http_conn, false)
            .await;
    } else {
        let _ = state.abort_token_socket(key);
        let _ = state.abort_token_socket(connection_id);
    }
}

fn async_stream_from_channel<F, Fut>(
    producer: F,
) -> futures_channel::mpsc::Receiver<Result<EncodedArg, ServerError>>
where
    F: FnOnce(futures_channel::mpsc::Sender<Result<EncodedArg, ServerError>>) -> Fut
        + Send
        + 'static,
    Fut: std::future::Future<Output = ()> + Send + 'static,
{
    let (tx, rx) = futures_channel::mpsc::channel(32);
    tokio::spawn(producer(tx));
    rx
}

struct ProbeTimerStream {
    probe: Arc<CancellationProbeState>,
    delay: Duration,
    next_value: i32,
    sleep: Pin<Box<tokio::time::Sleep>>,
    finished_normally: bool,
}

impl Stream for ProbeTimerStream {
    type Item = Result<EncodedArg, ServerError>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        match self.sleep.as_mut().poll(cx) {
            Poll::Pending => Poll::Pending,
            Poll::Ready(()) => {
                self.next_value += 1;
                let next_deadline = tokio::time::Instant::now() + self.delay;
                self.sleep.as_mut().reset(next_deadline);
                Poll::Ready(Some(Ok(EncodedArg::from(self.next_value))))
            }
        }
    }
}

impl Drop for ProbeTimerStream {
    fn drop(&mut self) {
        if !self.finished_normally {
            self.probe.finish(true);
        }
    }
}

// ---------------------------------------------------------------------------
// Macro-free HubBuilder hubs (`/test-connected`, `/test-auth`, `/test-token`,
// `/test-keepalive`, `/test-silent`)
// ---------------------------------------------------------------------------

/// ConnectedHub built with macro-free `Hub` trait + `HubBuilder`.
pub struct ConnectedHub;

impl Hub for ConnectedHub {
    fn on_connected<'a>(
        &'a self,
        ctx: &'a HubMethodContext,
    ) -> BoxFuture<'a, Result<(), ServerError>> {
        Box::pin(async move {
            let cid = EncodedArg::from(ctx.context.connection_id());
            ctx.clients.caller().send_core("connected", &[cid]).await
        })
    }
}

pub fn build_connected_hub_descriptor(state: TestState) -> Result<HubDescriptor, ServerError> {
    let close_state = state;
    Ok(HubBuilder::new("ConnectedHub")
        .method("ConnectionIdentity", |ctx, _args, _streams| {
            Box::pin(async move { Ok(Some(EncodedArg::from(ctx.context.connection_id()))) })
        })?
        .method("ScheduleServerClose", move |ctx, args, _streams| {
            let state = close_state.clone();
            Box::pin(async move {
                let allow_reconnect: bool = args
                    .first()
                    .ok_or_else(|| ServerError::InvalidArguments("missing allowReconnect".into()))?
                    .decode()?;
                let delay_ms: i32 = args
                    .get(1)
                    .ok_or_else(|| ServerError::InvalidArguments("missing delayMs".into()))?
                    .decode()?;
                state.schedule_close(
                    ctx.context.connection_id(),
                    allow_reconnect,
                    Duration::from_millis(delay_ms.max(0) as u64),
                );
                Ok(None)
            })
        })?
        .build())
}

/// AuthHub built with macro-free `HubBuilder`.
pub fn build_auth_hub_descriptor() -> Result<HubDescriptor, ServerError> {
    Ok(HubBuilder::new("AuthHub")
        .method("AuthenticatedIdentity", |ctx, _args, _streams| {
            Box::pin(async move {
                let user = ctx.context.user();
                let auth_type = user
                    .identities
                    .first()
                    .and_then(|i| i.authentication_type.as_deref())
                    .unwrap_or("");
                let name = user
                    .find_first(CLAIM_NAME)
                    .map(|c| c.value.as_str())
                    .or_else(|| user.identities.first().and_then(|i| i.name.as_deref()))
                    .unwrap_or("");
                Ok(Some(EncodedArg::from(format!("{auth_type}:{name}"))))
            })
        })?
        .method("AuthenticationSource", |ctx, _args, _streams| {
            Box::pin(async move {
                let user = ctx.context.user();
                let source = user
                    .find_first(SOURCE_CLAIM)
                    .map(|c| c.value.as_str())
                    .unwrap_or("none");
                Ok(Some(EncodedArg::from(source)))
            })
        })?
        .method("WhoAmI", |ctx, _args, _streams| {
            Box::pin(async move {
                let user = ctx.context.user();
                let name = user
                    .find_first(CLAIM_NAME)
                    .map(|c| c.value.as_str())
                    .or_else(|| user.identities.first().and_then(|i| i.name.as_deref()))
                    .unwrap_or("");
                Ok(Some(EncodedArg::from(name)))
            })
        })?
        .method("Echo", |_ctx, args, _streams| {
            Box::pin(async move {
                let val: serde_json::Value = args
                    .first()
                    .ok_or_else(|| ServerError::InvalidArguments("missing value".into()))?
                    .decode()?;
                Ok(Some(EncodedArg::Json(val)))
            })
        })?
        .build())
}

/// TokenHub built with macro-free `HubBuilder`.
pub fn build_token_hub_descriptor(state: TestState) -> Result<HubDescriptor, ServerError> {
    let abort_state = state;
    Ok(HubBuilder::new("TokenHub")
        .method("TokenGeneration", |ctx, _args, _streams| {
            Box::pin(async move {
                let user = ctx.context.user();
                let gen: i32 = user
                    .find_first(GENERATION_CLAIM)
                    .and_then(|c| c.value.parse().ok())
                    .unwrap_or(0);
                Ok(Some(EncodedArg::from(gen)))
            })
        })?
        .method("Abort", move |ctx, _args, _streams| {
            let state = abort_state.clone();
            Box::pin(async move {
                let cid = ctx.context.connection_id().to_string();
                let token = state.connection_token(&cid);
                sever_physical_transport(&state, &cid, token.as_deref()).await;
                Ok(None)
            })
        })?
        .build())
}

/// KeepAliveHub & SilentHub built with macro-free `HubBuilder`.
pub fn build_liveness_hub_descriptor(name: &str) -> Result<HubDescriptor, ServerError> {
    Ok(HubBuilder::new(name)
        .method("ConnectionIdentity", |ctx, _args, _streams| {
            Box::pin(async move { Ok(Some(EncodedArg::from(ctx.context.connection_id()))) })
        })?
        .build())
}
