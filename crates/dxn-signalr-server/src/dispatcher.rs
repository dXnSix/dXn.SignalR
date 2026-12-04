//! Hub method dispatcher (`HubDispatcher` & `DefaultHubDispatcher`).

use std::{
    collections::{BTreeMap, HashMap},
    sync::{Arc, Mutex, PoisonError},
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
pub trait HubDispatcher: MaybeSendSync {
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

    /// Returns the hub's [`HubDescriptor`].
    fn descriptor(&self) -> &HubDescriptor;
}

struct ConnectionDispatchState {
    upload_streams: StreamTracker,
    active_server_streams: Mutex<HashMap<String, CancellationTokenSource>>,
}

impl ConnectionDispatchState {
    fn new(stream_buffer_capacity: usize) -> Self {
        Self {
            upload_streams: StreamTracker::new(stream_buffer_capacity),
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
            .map(|(_, s)| s)
            .collect();
        for src in sources {
            src.cancel();
        }
    }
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
        Box::pin(async move {
            match action {
                ServerAction::SendFrame(frame) => connection.sink().send_frame(frame).await,
                ServerAction::PersistSnapshot => Ok(()),
                ServerAction::InvokeHub {
                    invocation_id,
                    target,
                    arguments,
                    headers,
                    stream_ids,
                } => {
                    let state = self.connection_state(connection.connection_id());
                    let resolved_name = self
                        .descriptor
                        .get_method(&target)
                        .map(|m| m.name.clone())
                        .unwrap_or_else(|| target.clone());
                    let encoded_args = match decode_owned_args(arguments) {
                        Ok(args) => args,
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
                            self.emit_activity(&connection, &resolved_name, &headers, Some(&err));
                            return Err(err);
                        }
                    };

                    let mut upload_receivers = Vec::with_capacity(stream_ids.len());
                    for sid in &stream_ids {
                        match state.upload_streams.add_stream(
                            sid.clone(),
                            StreamItemDescriptor::of::<OwnedPayload>("ChannelReader"),
                        ) {
                            Ok(rx) => upload_receivers.push(rx),
                            Err(err) => {
                                for added in &stream_ids {
                                    let _ = state.upload_streams.complete(added, None);
                                }
                                if let Some(inv_id) = invocation_id {
                                    let msg =
                                        ServerHubMessage::Completion {
                                            invocation_id: inv_id,
                                            error: Some(err.wire_message(
                                                self.options.detailed_errors_enabled(),
                                            )),
                                            result: None,
                                        };
                                    let _ = connection
                                        .write_message(&msg, &CancellationToken::none())
                                        .await;
                                }
                                self.emit_activity(
                                    &connection,
                                    &resolved_name,
                                    &headers,
                                    Some(&err),
                                );
                                return Err(err);
                            }
                        }
                    }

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
                    for sid in &stream_ids {
                        let _ = state.upload_streams.complete(sid, None);
                    }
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
                ServerAction::StartServerStream {
                    invocation_id,
                    target,
                    arguments,
                    headers,
                    stream_ids,
                } => {
                    let state = self.connection_state(connection.connection_id());
                    let method = match self.descriptor.get_method(&target) {
                        Some(m) => m,
                        None => {
                            let err = ServerError::MethodNotFound(target.clone());
                            let msg = ServerHubMessage::Completion {
                                invocation_id,
                                error: Some(
                                    err.wire_message(self.options.detailed_errors_enabled()),
                                ),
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
                    let mut upload_receivers = Vec::with_capacity(stream_ids.len());
                    for sid in &stream_ids {
                        upload_receivers.push(state.upload_streams.add_stream(
                            sid.clone(),
                            StreamItemDescriptor::of::<OwnedPayload>("ChannelReader"),
                        )?);
                    }

                    let cancel_src = CancellationTokenSource::new();
                    let cancel_token = cancel_src.token();
                    let duplicate = {
                        let mut active = state
                            .active_server_streams
                            .lock()
                            .unwrap_or_else(PoisonError::into_inner);
                        if active.contains_key(&invocation_id) {
                            true
                        } else {
                            active.insert(invocation_id.clone(), cancel_src);
                            false
                        }
                    };
                    if duplicate {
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
                                let next_item = futures_util::future::poll_fn(|cx| {
                                    stream.as_mut().poll_next(cx)
                                })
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

                    state
                        .active_server_streams
                        .lock()
                        .unwrap_or_else(PoisonError::into_inner)
                        .remove(&invocation_id);
                    for sid in &stream_ids {
                        let _ = state.upload_streams.complete(sid, None);
                    }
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
                    let src = state
                        .active_server_streams
                        .lock()
                        .unwrap_or_else(PoisonError::into_inner)
                        .remove(&invocation_id);
                    if let Some(src) = src {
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
            }
        })
    }

    fn descriptor(&self) -> &HubDescriptor {
        &self.descriptor
    }
}
