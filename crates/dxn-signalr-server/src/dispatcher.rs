//! Hub method dispatcher (`HubDispatcher` & `DefaultHubDispatcher`).

use std::{
    collections::{BTreeMap, HashMap},
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc, Mutex, PoisonError,
    },
};

use dxn_signalr_protocol::{BoxFuture, MaybeSendSync, OwnedPayload};

use crate::{
    activity::{HubActivityEvent, HubActivityObserver},
    auth::{AuthorizationPolicyProvider, HubAuthorizationService, HubInvocationResource},
    clients::DefaultHubCallerClients,
    connection::{CancellationToken, CancellationTokenSource, HubConnectionContext},
    context::HubCallerContext,
    error::ServerError,
    filter::{
        HubDisconnectedNext, HubFilter, HubFilterNext, HubInvocationContext, HubLifetimeContext,
        HubLifetimeNext,
    },
    groups::DefaultGroupManager,
    hub::{Hub, HubActivator, HubDescriptor, HubMethodContext, ServiceProvider},
    lifetime::HubLifetimeManager,
    machine::ServerAction,
    options::{HubOptions, DEFAULT_STREAM_BUFFER_CAPACITY},
    serialized::{EncodedArg, ServerHubMessage},
    streaming::{ClientStreamReceiver, StreamItemDescriptor, StreamTracker},
};

/// Dispatches decoded hub protocol actions to hub methods and lifecycle hooks (ASP.NET Core
/// `HubDispatcher<THub>`).
pub trait HubDispatcher: MaybeSendSync + 'static {
    /// Invokes the hub's `on_connected` hook (through any configured [`HubFilter`]s).
    fn on_connected<'a>(
        &'a self,
        connection: Arc<HubConnectionContext>,
    ) -> BoxFuture<'a, Result<(), ServerError>>;

    /// Invokes the hub's `on_disconnected` hook (through any configured [`HubFilter`]s).
    fn on_disconnected<'a>(
        &'a self,
        connection: Arc<HubConnectionContext>,
        error: Option<ServerError>,
    ) -> BoxFuture<'a, Result<(), ServerError>>;

    /// Invokes the hub's `on_authentication_refreshed` hook.
    fn on_authentication_refreshed<'a>(
        &'a self,
        connection: Arc<HubConnectionContext>,
    ) -> BoxFuture<'a, Result<(), ServerError>>;

    /// Dispatches a single [`ServerAction`] produced by [`crate::ConnectionMachine`].
    fn dispatch_action<'a>(
        &'a self,
        connection: Arc<HubConnectionContext>,
        action: ServerAction,
    ) -> BoxFuture<'a, Result<(), ServerError>>;

    /// Dispatches a single [`ServerAction`] with an owned `Arc<Self>`, returning a `'static`
    /// future suitable for spawning onto an executor (e.g. `tokio::spawn`).
    ///
    /// Implementations that support client-to-server upload streams (such as
    /// [`DefaultHubDispatcher`]) register upload stream IDs synchronously **before** returning
    /// the future so subsequent coalesced [`ServerAction::PushClientStreamItem`] /
    /// [`ServerAction::CompleteClientStream`] actions cannot race ahead of the spawned task.
    fn dispatch_action_owned(
        self: Arc<Self>,
        connection: Arc<HubConnectionContext>,
        action: ServerAction,
    ) -> BoxFuture<'static, Result<(), ServerError>> {
        Box::pin(async move { self.dispatch_action(connection, action).await })
    }

    /// Returns the hub's [`HubDescriptor`].
    fn descriptor(&self) -> &HubDescriptor;
}

struct ConnectionDispatchState {
    upload_streams: StreamTracker,
    next_server_stream_token: AtomicU64,
    active_server_streams: Mutex<HashMap<String, (u64, CancellationTokenSource)>>,
}

impl ConnectionDispatchState {
    fn new(stream_buffer_capacity: usize) -> Self {
        Self {
            upload_streams: StreamTracker::new(stream_buffer_capacity),
            next_server_stream_token: AtomicU64::new(1),
            active_server_streams: Mutex::new(HashMap::new()),
        }
    }

    fn cancel_all(&self) {
        self.upload_streams.complete_all(None);
        let sources: Vec<CancellationTokenSource> = self
            .active_server_streams
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .drain()
            .map(|(_, (_, s))| s)
            .collect();
        for src in sources {
            src.cancel();
        }
    }
}

struct UploadStreamGuard {
    state: Arc<ConnectionDispatchState>,
    registered_ids: Vec<String>,
}

impl UploadStreamGuard {
    fn new(state: Arc<ConnectionDispatchState>, registered_ids: Vec<String>) -> Self {
        Self {
            state,
            registered_ids,
        }
    }

    fn complete_all(&mut self) {
        for sid in self.registered_ids.drain(..) {
            let _ = self.state.upload_streams.complete(&sid, None);
        }
    }
}

impl Drop for UploadStreamGuard {
    fn drop(&mut self) {
        self.complete_all();
    }
}

struct PreparedUploadStreams {
    receivers: Result<Vec<ClientStreamReceiver>, ServerError>,
    guard: UploadStreamGuard,
}

struct ServerStreamGuard {
    state: Arc<ConnectionDispatchState>,
    entry: Option<(String, u64)>,
}

impl ServerStreamGuard {
    fn empty(state: Arc<ConnectionDispatchState>) -> Self {
        Self { state, entry: None }
    }

    fn new(state: Arc<ConnectionDispatchState>, invocation_id: String, token: u64) -> Self {
        Self {
            state,
            entry: Some((invocation_id, token)),
        }
    }

    fn remove(&mut self) {
        if let Some((inv_id, token)) = self.entry.take() {
            let mut active = self
                .state
                .active_server_streams
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            if active
                .get(&inv_id)
                .is_some_and(|(current_token, _)| *current_token == token)
            {
                active.remove(&inv_id);
            }
        }
    }
}

impl Drop for ServerStreamGuard {
    fn drop(&mut self) {
        self.remove();
    }
}

struct PreparedServerStream {
    cancel_token: Option<CancellationToken>,
    duplicate: bool,
    guard: ServerStreamGuard,
}

enum PreparedAction {
    InvokeHub {
        invocation_id: Option<String>,
        target: String,
        arguments: Vec<OwnedPayload>,
        headers: BTreeMap<String, String>,
        upload: PreparedUploadStreams,
    },
    StartServerStream {
        invocation_id: String,
        target: String,
        arguments: Vec<OwnedPayload>,
        headers: BTreeMap<String, String>,
        upload: PreparedUploadStreams,
        server_stream: PreparedServerStream,
    },
    Other(ServerAction),
}

/// Default [`HubDispatcher`] implementing full ASP.NET Core SignalR dispatch semantics:
/// case-insensitive method lookup, filter chaining, method authorization, parallel invocation
/// limits, streaming, client results, and activity spans.
pub struct DefaultHubDispatcher<H: Hub> {
    descriptor: Arc<HubDescriptor>,
    activator: Arc<dyn HubActivator<H>>,
    lifetime_manager: Arc<dyn HubLifetimeManager>,
    options: HubOptions,
    services: Arc<ServiceProvider>,
    filters: Vec<Arc<dyn HubFilter>>,
    auth_service: Option<Arc<dyn HubAuthorizationService>>,
    policy_provider: Option<Arc<dyn AuthorizationPolicyProvider>>,
    activity_observer: Option<Arc<dyn HubActivityObserver>>,
    connections: Mutex<HashMap<String, Arc<ConnectionDispatchState>>>,
}

impl<H: Hub> DefaultHubDispatcher<H> {
    /// Creates a new [`DefaultHubDispatcher`].
    pub fn new(
        descriptor: Arc<HubDescriptor>,
        activator: Arc<dyn HubActivator<H>>,
        lifetime_manager: Arc<dyn HubLifetimeManager>,
        options: HubOptions,
        services: Arc<ServiceProvider>,
    ) -> Self {
        let filters = options.hub_filters.clone();
        Self {
            descriptor,
            activator,
            lifetime_manager,
            options,
            services,
            filters,
            auth_service: None,
            policy_provider: None,
            activity_observer: None,
            connections: Mutex::new(HashMap::new()),
        }
    }

    /// Attaches an authorization service and policy provider for hub method authorization.
    pub fn with_authorization(
        mut self,
        auth_service: Arc<dyn HubAuthorizationService>,
        policy_provider: Arc<dyn AuthorizationPolicyProvider>,
    ) -> Self {
        self.auth_service = Some(auth_service);
        self.policy_provider = Some(policy_provider);
        self
    }

    /// Attaches a [`HubActivityObserver`] to capture tracing/activity spans.
    pub fn with_activity_observer(mut self, observer: Arc<dyn HubActivityObserver>) -> Self {
        self.activity_observer = Some(observer);
        self
    }

    /// Returns the dispatcher's [`HubOptions`].
    pub fn options(&self) -> &HubOptions {
        &self.options
    }

    /// Returns the configured [`HubLifetimeManager`].
    pub fn lifetime_manager(&self) -> &Arc<dyn HubLifetimeManager> {
        &self.lifetime_manager
    }

    /// Dispatches a single [`ServerAction`] with an owned `Arc<Self>`, returning a `'static`
    /// future suitable for spawning onto an executor (e.g. `tokio::spawn`).
    ///
    /// Any client-to-server upload `stream_ids` carried by [`ServerAction::InvokeHub`] or
    /// [`ServerAction::StartServerStream`] (as well as server-stream cancellation tracking) are
    /// registered synchronously **before** returning the future so coalesced or consecutive
    /// [`ServerAction::PushClientStreamItem`], [`ServerAction::CompleteClientStream`], and
    /// [`ServerAction::CancelInvocation`] actions dispatched on the receive loop never race
    /// ahead of the spawned task.
    pub fn dispatch_action_owned(
        self: Arc<Self>,
        connection: Arc<HubConnectionContext>,
        action: ServerAction,
    ) -> BoxFuture<'static, Result<(), ServerError>> {
        let prepared = self.prepare_action(&connection, action);
        Box::pin(async move { self.execute_prepared_action(connection, prepared).await })
    }

    fn prepare_upload_streams(
        &self,
        state: &Arc<ConnectionDispatchState>,
        stream_ids: &[String],
    ) -> PreparedUploadStreams {
        let mut receivers = Vec::with_capacity(stream_ids.len());
        let mut registered_ids = Vec::with_capacity(stream_ids.len());
        for sid in stream_ids {
            match state.upload_streams.add_stream(
                sid.clone(),
                StreamItemDescriptor::of::<OwnedPayload>("ChannelReader"),
            ) {
                Ok(rx) => {
                    receivers.push(rx);
                    registered_ids.push(sid.clone());
                }
                Err(err) => {
                    for added in registered_ids.drain(..) {
                        let _ = state.upload_streams.complete(&added, None);
                    }
                    return PreparedUploadStreams {
                        receivers: Err(err),
                        guard: UploadStreamGuard::new(state.clone(), Vec::new()),
                    };
                }
            }
        }
        PreparedUploadStreams {
            receivers: Ok(receivers),
            guard: UploadStreamGuard::new(state.clone(), registered_ids),
        }
    }

    fn prepare_server_stream(
        &self,
        state: &Arc<ConnectionDispatchState>,
        target: &str,
        invocation_id: &str,
    ) -> PreparedServerStream {
        if self.descriptor.get_method(target).is_none() {
            return PreparedServerStream {
                cancel_token: None,
                duplicate: false,
                guard: ServerStreamGuard::empty(state.clone()),
            };
        }
        let cancel_src = CancellationTokenSource::new();
        let cancel_token = cancel_src.token();
        let token = state
            .next_server_stream_token
            .fetch_add(1, Ordering::Relaxed);
        let mut active = state
            .active_server_streams
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if active.contains_key(invocation_id) {
            PreparedServerStream {
                cancel_token: None,
                duplicate: true,
                guard: ServerStreamGuard::empty(state.clone()),
            }
        } else {
            active.insert(invocation_id.to_string(), (token, cancel_src));
            PreparedServerStream {
                cancel_token: Some(cancel_token),
                duplicate: false,
                guard: ServerStreamGuard::new(state.clone(), invocation_id.to_string(), token),
            }
        }
    }

    fn prepare_action(
        &self,
        connection: &HubConnectionContext,
        action: ServerAction,
    ) -> PreparedAction {
        match action {
            ServerAction::InvokeHub {
                invocation_id,
                target,
                arguments,
                headers,
                stream_ids,
            } => {
                let state = self.connection_state(connection.connection_id());
                let upload = self.prepare_upload_streams(&state, &stream_ids);
                PreparedAction::InvokeHub {
                    invocation_id,
                    target,
                    arguments,
                    headers,
                    upload,
                }
            }
            ServerAction::StartServerStream {
                invocation_id,
                target,
                arguments,
                headers,
                stream_ids,
            } => {
                let state = self.connection_state(connection.connection_id());
                let upload = self.prepare_upload_streams(&state, &stream_ids);
                let server_stream = self.prepare_server_stream(&state, &target, &invocation_id);
                PreparedAction::StartServerStream {
                    invocation_id,
                    target,
                    arguments,
                    headers,
                    upload,
                    server_stream,
                }
            }
            other => PreparedAction::Other(other),
        }
    }

    async fn execute_prepared_action(
        &self,
        connection: Arc<HubConnectionContext>,
        prepared: PreparedAction,
    ) -> Result<(), ServerError> {
        match prepared {
            PreparedAction::InvokeHub {
                invocation_id,
                target,
                arguments,
                headers,
                upload,
            } => {
                let mut upload_guard = upload.guard;
                let resolved_name = self
                    .descriptor
                    .get_method(&target)
                    .map(|m| m.name.clone())
                    .unwrap_or_else(|| target.clone());
                let encoded_args = match decode_owned_args(arguments) {
                    Ok(args) => args,
                    Err(err) => {
                        upload_guard.complete_all();
                        if let Some(inv_id) = invocation_id {
                            let msg = ServerHubMessage::Completion {
                                invocation_id: inv_id,
                                error: Some(
                                    err.wire_message(self.options.detailed_errors_enabled()),
                                ),
                                result: None,
                            };
                            let _ = connection
                                .write_message(&msg, &CancellationToken::none())
                                .await;
                        }
                        self.emit_activity(&connection, &resolved_name, &headers, Some(&err));
                        return Err(err);
                    }
                };

                let upload_receivers = match upload.receivers {
                    Ok(receivers) => receivers,
                    Err(err) => {
                        upload_guard.complete_all();
                        if let Some(inv_id) = invocation_id {
                            let msg = ServerHubMessage::Completion {
                                invocation_id: inv_id,
                                error: Some(
                                    err.wire_message(self.options.detailed_errors_enabled()),
                                ),
                                result: None,
                            };
                            let _ = connection
                                .write_message(&msg, &CancellationToken::none())
                                .await;
                        }
                        self.emit_activity(&connection, &resolved_name, &headers, Some(&err));
                        return Err(err);
                    }
                };

                let inv_ctx = HubInvocationContext {
                    context: HubCallerContext::new(connection.clone()),
                    service_provider: self.services.clone(),
                    hub_name: self.descriptor.hub_name.clone(),
                    hub_method_name: target,
                    hub_method_arguments: encoded_args,
                };
                let res = self
                    .run_invoke_filters(&self.filters, inv_ctx, upload_receivers)
                    .await;
                upload_guard.complete_all();
                self.emit_activity(&connection, &resolved_name, &headers, res.as_ref().err());

                match res {
                    Ok(val) => {
                        if let Some(inv_id) = invocation_id {
                            let msg = ServerHubMessage::Completion {
                                invocation_id: inv_id,
                                error: None,
                                result: val,
                            };
                            connection
                                .write_message(&msg, &CancellationToken::none())
                                .await?;
                        }
                        Ok(())
                    }
                    Err(err) => {
                        if let Some(inv_id) = invocation_id {
                            let msg = ServerHubMessage::Completion {
                                invocation_id: inv_id,
                                error: Some(
                                    err.wire_message(self.options.detailed_errors_enabled()),
                                ),
                                result: None,
                            };
                            let _ = connection
                                .write_message(&msg, &CancellationToken::none())
                                .await;
                        }
                        Err(err)
                    }
                }
            }
            PreparedAction::StartServerStream {
                invocation_id,
                target,
                arguments,
                headers,
                upload,
                server_stream,
            } => {
                let mut upload_guard = upload.guard;
                let mut server_stream_guard = server_stream.guard;

                let method = match self.descriptor.get_method(&target) {
                    Some(m) => m,
                    None => {
                        server_stream_guard.remove();
                        upload_guard.complete_all();
                        let err = ServerError::MethodNotFound(target.clone());
                        let msg = ServerHubMessage::Completion {
                            invocation_id,
                            error: Some(err.wire_message(self.options.detailed_errors_enabled())),
                            result: None,
                        };
                        let _ = connection
                            .write_message(&msg, &CancellationToken::none())
                            .await;
                        self.emit_activity(&connection, &target, &headers, Some(&err));
                        return Err(err);
                    }
                };
                let resolved_name = method.name.clone();
                if let Err(err) = self.authorize_method(&connection, &method).await {
                    server_stream_guard.remove();
                    upload_guard.complete_all();
                    let msg = ServerHubMessage::Completion {
                        invocation_id,
                        error: Some(err.wire_message(self.options.detailed_errors_enabled())),
                        result: None,
                    };
                    let _ = connection
                        .write_message(&msg, &CancellationToken::none())
                        .await;
                    self.emit_activity(&connection, &resolved_name, &headers, Some(&err));
                    return Err(err);
                }
                let encoded_args = decode_owned_args(arguments)?;
                let upload_receivers = match upload.receivers {
                    Ok(receivers) => receivers,
                    Err(err) => {
                        server_stream_guard.remove();
                        upload_guard.complete_all();
                        let msg = ServerHubMessage::Completion {
                            invocation_id,
                            error: Some(err.wire_message(self.options.detailed_errors_enabled())),
                            result: None,
                        };
                        let _ = connection
                            .write_message(&msg, &CancellationToken::none())
                            .await;
                        self.emit_activity(&connection, &resolved_name, &headers, Some(&err));
                        return Err(err);
                    }
                };
                if server_stream.duplicate {
                    upload_guard.complete_all();
                    let err = ServerError::DuplicateStreamId(invocation_id.clone());
                    let msg = ServerHubMessage::Completion {
                        invocation_id,
                        error: Some(err.wire_message(self.options.detailed_errors_enabled())),
                        result: None,
                    };
                    let _ = connection
                        .write_message(&msg, &CancellationToken::none())
                        .await;
                    return Err(err);
                }
                let cancel_token = server_stream
                    .cancel_token
                    .unwrap_or_else(CancellationToken::none);

                let hub = self.activator.create(&self.services)?;
                let method_ctx = self.make_method_context(connection.clone());
                let stream_res = method
                    .invoke_stream(method_ctx, encoded_args, upload_receivers)
                    .await;

                let mut final_err: Option<ServerError> = None;
                match stream_res {
                    Ok(mut stream) => {
                        let aborted = connection.connection_aborted();
                        while !cancel_token.is_cancelled() && !aborted.is_cancelled() {
                            let next_item =
                                futures_util::future::poll_fn(|cx| stream.as_mut().poll_next(cx))
                                    .await;
                            match next_item {
                                Some(Ok(item)) => {
                                    let msg = ServerHubMessage::StreamItem {
                                        invocation_id: invocation_id.clone(),
                                        item,
                                    };
                                    if let Err(err) = connection
                                        .write_message(&msg, &CancellationToken::none())
                                        .await
                                    {
                                        final_err = Some(err);
                                        break;
                                    }
                                }
                                Some(Err(err)) => {
                                    final_err = Some(err);
                                    break;
                                }
                                None => break,
                            }
                        }
                    }
                    Err(err) => {
                        final_err = Some(err);
                    }
                }

                server_stream_guard.remove();
                upload_guard.complete_all();
                let _ = self.activator.release(Some(hub));

                let completion = ServerHubMessage::Completion {
                    invocation_id,
                    error: final_err
                        .as_ref()
                        .map(|e| e.wire_message(self.options.detailed_errors_enabled())),
                    result: None,
                };
                let _ = connection
                    .write_message(&completion, &CancellationToken::none())
                    .await;
                self.emit_activity(&connection, &resolved_name, &headers, final_err.as_ref());
                match final_err {
                    Some(err) => Err(err),
                    None => Ok(()),
                }
            }
            PreparedAction::Other(action) => match action {
                ServerAction::SendFrame(frame) => connection.sink().send_frame(frame).await,
                ServerAction::PersistSnapshot => Ok(()),
                ServerAction::PushClientStreamItem { stream_id, item } => {
                    let state = self.connection_state(connection.connection_id());
                    let _ = state.upload_streams.write_item(&stream_id, item).await;
                    Ok(())
                }
                ServerAction::CompleteClientStream { stream_id, error } => {
                    let state = self.connection_state(connection.connection_id());
                    let _ = state.upload_streams.complete(&stream_id, error);
                    Ok(())
                }
                ServerAction::CancelInvocation { invocation_id } => {
                    let state = self.connection_state(connection.connection_id());
                    let entry = state
                        .active_server_streams
                        .lock()
                        .unwrap_or_else(PoisonError::into_inner)
                        .remove(&invocation_id);
                    if let Some((_, src)) = entry {
                        src.cancel();
                    }
                    Ok(())
                }
                ServerAction::ResolveClientResult {
                    invocation_id,
                    outcome,
                } => {
                    self.lifetime_manager
                        .set_connection_result(connection.connection_id(), &invocation_id, outcome)
                        .await
                }
                ServerAction::AckReceived { .. } | ServerAction::SequenceReceived { .. } => Ok(()),
                ServerAction::CloseConnection {
                    error,
                    send_close_frame,
                    ..
                } => {
                    if let Some(frame) = send_close_frame {
                        let _ = connection.sink().send_frame(frame).await;
                    }
                    connection.abort();
                    let (code, reason) = match error {
                        Some(ref err) => (1011, err.as_str()),
                        None => (1000, ""),
                    };
                    let _ = connection.sink().close(code, reason).await;
                    Ok(())
                }
                ServerAction::InvokeHub { .. } | ServerAction::StartServerStream { .. } => {
                    unreachable!("prepared actions are matched in earlier arms")
                }
            },
        }
    }

    fn connection_state(&self, connection_id: &str) -> Arc<ConnectionDispatchState> {
        let mut guard = self
            .connections
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        guard
            .entry(connection_id.to_string())
            .or_insert_with(|| {
                Arc::new(ConnectionDispatchState::new(
                    self.options
                        .stream_buffer_capacity
                        .unwrap_or(DEFAULT_STREAM_BUFFER_CAPACITY),
                ))
            })
            .clone()
    }

    fn make_method_context(&self, connection: Arc<HubConnectionContext>) -> HubMethodContext {
        let cid = connection.connection_id().to_string();
        HubMethodContext {
            context: HubCallerContext::new(connection),
            clients: Arc::new(DefaultHubCallerClients::new(
                self.lifetime_manager.clone(),
                cid,
            )),
            groups: Arc::new(DefaultGroupManager::new(self.lifetime_manager.clone())),
            services: self.services.clone(),
        }
    }

    fn emit_activity(
        &self,
        connection: &HubConnectionContext,
        method_name: &str,
        headers: &BTreeMap<String, String>,
        error: Option<&ServerError>,
    ) {
        let Some(ref observer) = self.activity_observer else {
            return;
        };
        let mut tags = BTreeMap::new();
        tags.insert("rpc.system".to_string(), "signalr".to_string());
        tags.insert("rpc.service".to_string(), self.descriptor.hub_name.clone());
        tags.insert("rpc.method".to_string(), method_name.to_string());
        if let Some(http) = connection.get_http_context() {
            if let Some(ref addr) = http.remote_addr {
                tags.insert("server.address".to_string(), addr.clone());
            }
        }
        observer.on_activity(HubActivityEvent {
            name: format!("{}/{}", self.descriptor.hub_name, method_name),
            traceparent: headers.get("traceparent").cloned(),
            tracestate: headers.get("tracestate").cloned(),
            tags,
            error: error.map(ToString::to_string),
        });
    }

    fn run_on_connected_filters<'a>(
        &'a self,
        filters: &'a [Arc<dyn HubFilter>],
        context: HubLifetimeContext,
    ) -> BoxFuture<'a, Result<(), ServerError>> {
        Box::pin(async move {
            if let Some((first, rest)) = filters.split_first() {
                let next: HubLifetimeNext<'a> =
                    Box::new(move |ctx| self.run_on_connected_filters(rest, ctx));
                first.on_connected(context, next).await
            } else {
                let hub = self.activator.create(&self.services)?;
                let method_ctx = self.make_method_context(context.context.connection().clone());
                let res = hub.on_connected(&method_ctx).await;
                let _ = self.activator.release(Some(hub));
                res
            }
        })
    }

    fn run_on_disconnected_filters<'a>(
        &'a self,
        filters: &'a [Arc<dyn HubFilter>],
        context: HubLifetimeContext,
        error: Option<ServerError>,
    ) -> BoxFuture<'a, Result<(), ServerError>> {
        Box::pin(async move {
            if let Some((first, rest)) = filters.split_first() {
                let next: HubDisconnectedNext<'a> =
                    Box::new(move |ctx, err| self.run_on_disconnected_filters(rest, ctx, err));
                first.on_disconnected(context, error, next).await
            } else {
                let hub = self.activator.create(&self.services)?;
                let method_ctx = self.make_method_context(context.context.connection().clone());
                let res = hub.on_disconnected(&method_ctx, error).await;
                let _ = self.activator.release(Some(hub));
                res
            }
        })
    }

    fn run_invoke_filters<'a>(
        &'a self,
        filters: &'a [Arc<dyn HubFilter>],
        invocation_context: HubInvocationContext,
        upload_receivers: Vec<ClientStreamReceiver>,
    ) -> BoxFuture<'a, Result<Option<EncodedArg>, ServerError>> {
        Box::pin(async move {
            if let Some((first, rest)) = filters.split_first() {
                let next: HubFilterNext<'a> =
                    Box::new(move |ctx| self.run_invoke_filters(rest, ctx, upload_receivers));
                first.invoke_method(invocation_context, next).await
            } else {
                let method = self
                    .descriptor
                    .get_method(&invocation_context.hub_method_name)
                    .ok_or_else(|| {
                        ServerError::MethodNotFound(invocation_context.hub_method_name.clone())
                    })?;
                if method.stream_parameter_count != upload_receivers.len() {
                    return Err(ServerError::InvalidArguments(format!(
                        "Method '{}' expects {} stream(s), received {}.",
                        method.name,
                        method.stream_parameter_count,
                        upload_receivers.len()
                    )));
                }
                self.authorize_method(invocation_context.context.connection(), &method)
                    .await?;
                let hub = self.activator.create(&self.services)?;
                let method_ctx =
                    self.make_method_context(invocation_context.context.connection().clone());
                let res = method
                    .invoke_unary(
                        method_ctx,
                        invocation_context.hub_method_arguments,
                        upload_receivers,
                    )
                    .await;
                let _ = self.activator.release(Some(hub));
                res
            }
        })
    }

    async fn authorize_method(
        &self,
        connection: &HubConnectionContext,
        method: &crate::hub::HubMethodDescriptor,
    ) -> Result<(), ServerError> {
        let (Some(ref auth_svc), Some(ref policy_provider)) =
            (&self.auth_service, &self.policy_provider)
        else {
            return Ok(());
        };
        let Some(policy) = method
            .get_authorization_policy(policy_provider.as_ref())
            .await?
        else {
            return Ok(());
        };
        let resource = HubInvocationResource {
            hub_name: self.descriptor.hub_name.clone(),
            method_name: method.name.clone(),
            connection_id: connection.connection_id().to_string(),
            properties: BTreeMap::new(),
        };
        let user = connection.user();
        let allowed = auth_svc.authorize(&user, Some(&resource), &policy).await?;
        if !allowed {
            return Err(ServerError::Unauthorized(format!(
                "Failed to invoke '{}' because user is unauthorized.",
                method.name
            )));
        }
        Ok(())
    }
}

fn decode_owned_args(arguments: Vec<OwnedPayload>) -> Result<Vec<EncodedArg>, ServerError> {
    let mut out = Vec::with_capacity(arguments.len());
    for payload in arguments {
        let value = payload.decode::<serde_json::Value>()?;
        out.push(EncodedArg::Json(value));
    }
    Ok(out)
}

impl<H: Hub> HubDispatcher for DefaultHubDispatcher<H> {
    fn on_connected<'a>(
        &'a self,
        connection: Arc<HubConnectionContext>,
    ) -> BoxFuture<'a, Result<(), ServerError>> {
        Box::pin(async move {
            let _ = self.connection_state(connection.connection_id());
            let lifetime_ctx = HubLifetimeContext {
                context: HubCallerContext::new(connection.clone()),
                service_provider: self.services.clone(),
                hub_name: self.descriptor.hub_name.clone(),
            };
            let res = self
                .run_on_connected_filters(&self.filters, lifetime_ctx)
                .await;
            self.emit_activity(
                &connection,
                "OnConnectedAsync",
                &BTreeMap::new(),
                res.as_ref().err(),
            );
            res
        })
    }

    fn on_disconnected<'a>(
        &'a self,
        connection: Arc<HubConnectionContext>,
        error: Option<ServerError>,
    ) -> BoxFuture<'a, Result<(), ServerError>> {
        Box::pin(async move {
            let state = self
                .connections
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .remove(connection.connection_id());
            if let Some(state) = state {
                state.cancel_all();
            }
            let lifetime_ctx = HubLifetimeContext {
                context: HubCallerContext::new(connection.clone()),
                service_provider: self.services.clone(),
                hub_name: self.descriptor.hub_name.clone(),
            };
            let res = self
                .run_on_disconnected_filters(&self.filters, lifetime_ctx, error)
                .await;
            self.emit_activity(
                &connection,
                "OnDisconnectedAsync",
                &BTreeMap::new(),
                res.as_ref().err(),
            );
            res
        })
    }

    fn on_authentication_refreshed<'a>(
        &'a self,
        connection: Arc<HubConnectionContext>,
    ) -> BoxFuture<'a, Result<(), ServerError>> {
        Box::pin(async move {
            let hub = self.activator.create(&self.services)?;
            let method_ctx = self.make_method_context(connection);
            let res = hub.on_authentication_refreshed(&method_ctx).await;
            let _ = self.activator.release(Some(hub));
            res
        })
    }

    fn dispatch_action<'a>(
        &'a self,
        connection: Arc<HubConnectionContext>,
        action: ServerAction,
    ) -> BoxFuture<'a, Result<(), ServerError>> {
        let prepared = self.prepare_action(&connection, action);
        Box::pin(async move { self.execute_prepared_action(connection, prepared).await })
    }

    fn dispatch_action_owned(
        self: Arc<Self>,
        connection: Arc<HubConnectionContext>,
        action: ServerAction,
    ) -> BoxFuture<'static, Result<(), ServerError>> {
        DefaultHubDispatcher::dispatch_action_owned(self, connection, action)
    }

    fn descriptor(&self) -> &HubDescriptor {
        &self.descriptor
    }
}
