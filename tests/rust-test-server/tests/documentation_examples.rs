//! Compiled copies of every ```` ```rust ```` block in `docs/server/*.md`.

#![allow(dead_code, unused, clippy::all, clippy::pedantic)]

#[rustfmt::skip]
mod server_docs {
    /// `docs/server/01-getting-started.md`, "Option A: Defining a hub with `#[hub]` and `#[hub_client]`".
    mod macro_hub {
        use std::sync::Arc;
        use dxn_signalr_server::{
            hub, hub_client, protocol::BoxFuture, GroupManager, Hub, HubCallerClients, HubCallerContext,
            ServerError, TypedHubCallerClients,
        };

        #[hub_client]
        pub trait ChatClient {
            #[hub_method("ReceiveMessage")]
            fn receive_message(&self, user: &str, text: &str) -> BoxFuture<'_, Result<(), ServerError>>;
        }

        pub struct ChatHub;

        impl Hub for ChatHub {}

        #[hub]
        impl ChatHub {
            #[hub_method("SendMessage")]
            pub async fn send_message(
                &self,
                clients: Arc<dyn HubCallerClients>,
                user: String,
                text: String,
            ) -> Result<(), ServerError> {
                let typed = TypedHubCallerClients::<ChatClientProxy>::new(clients);
                typed.all().receive_message(&user, &text).await
            }

            #[hub_method("JoinRoom")]
            pub async fn join_room(
                &self,
                ctx: &HubCallerContext,
                groups: Arc<dyn GroupManager>,
                room: String,
            ) -> Result<(), ServerError> {
                groups.add_to_group(ctx.connection_id(), &room).await
            }
        }
    }

    /// `docs/server/01-getting-started.md`, "Option B: Defining a hub without macros (`HubBuilder`)".
    mod builder_hub {
        use dxn_signalr_server::{EncodedArg, HubBuilder, HubDescriptor, ServerError};

        fn build_echo_hub() -> Result<HubDescriptor, ServerError> {
            Ok(HubBuilder::new("EchoHub")
                .method("Echo", |_ctx, args, _streams| {
                    Box::pin(async move {
                        let text: String = args
                            .first()
                            .ok_or_else(|| ServerError::InvalidArguments("missing text".into()))?
                            .decode()?;
                        Ok(Some(EncodedArg::from(text)))
                    })
                })?
                .build())
        }
    }

    /// `docs/server/01-getting-started.md`, "Hosting on Axum (`SignalRRouterExt`)".
    mod axum_host {
        use std::sync::Arc;
        use axum::Router;
        use dxn_signalr_server::{
            DefaultHubActivator, DefaultHubDispatcher, DefaultHubLifetimeManager,
            DefaultHubProtocolResolver, DefaultUserIdProvider, DynamicHub, EncodedArg, HubBuilder,
            HubConnectionHandler, HubOptions, ServiceProvider, SystemClock,
        };
        use dxn_signalr_server_tokio::{
            HttpConnectionDispatcher, HttpConnectionDispatcherOptions, HttpConnectionManager,
            SignalRRouterExt,
        };

        fn build_router() -> Result<Router, dxn_signalr_server::ServerError> {
            let descriptor = Arc::new(
                HubBuilder::new("DemoHub")
                    .method("Ping", |_ctx, _args, _streams| {
                        Box::pin(async move { Ok(Some(EncodedArg::from("pong"))) })
                    })?
                    .build(),
            );

            let lifetime = Arc::new(DefaultHubLifetimeManager::new());
            let services = Arc::new(ServiceProvider::new());
            let activator = Arc::new(DefaultHubActivator::new(|| DynamicHub));
            let hub_options = HubOptions::new();

            let hub_dispatcher = Arc::new(DefaultHubDispatcher::new(
                descriptor,
                activator,
                lifetime.clone(),
                hub_options.clone(),
                services,
            ));
            let handler = Arc::new(HubConnectionHandler::new(
                hub_dispatcher,
                lifetime,
                Arc::new(DefaultHubProtocolResolver::with_default_protocols()),
                Arc::new(DefaultUserIdProvider),
                hub_options,
                Arc::new(SystemClock),
            ));

            let manager = Arc::new(HttpConnectionManager::default());
            let http_dispatcher = Arc::new(HttpConnectionDispatcher::new(manager));

            let mut transport_options = HttpConnectionDispatcherOptions::new();
            transport_options.allow_stateful_reconnects = true;

            Ok(Router::new().map_hub("/hubs/demo", http_dispatcher, handler, transport_options))
        }
    }

    /// `docs/server/02-hubs-and-dispatch.md`, "The `Hub` trait".
    mod greeting_hub {
        use dxn_signalr_server::{protocol::BoxFuture, EncodedArg, Hub, HubMethodContext, ServerError};

        #[derive(Default)]
        pub struct GreetingHub;

        impl Hub for GreetingHub {
            fn on_connected<'a>(
                &'a self,
                ctx: &'a HubMethodContext,
            ) -> BoxFuture<'a, Result<(), ServerError>> {
                Box::pin(async move {
                    ctx.clients
                        .caller()
                        .send_core("Welcome", &[EncodedArg::from(ctx.context.connection_id())])
                        .await
                })
            }

            fn on_disconnected<'a>(
                &'a self,
                ctx: &'a HubMethodContext,
                error: Option<ServerError>,
            ) -> BoxFuture<'a, Result<(), ServerError>> {
                Box::pin(async move {
                    log::info!(
                        "disconnected {}: {:?}",
                        ctx.context.connection_id(),
                        error.map(|e| e.to_string())
                    );
                    Ok(())
                })
            }
        }
    }

    /// `docs/server/02-hubs-and-dispatch.md`, "Out-of-band broadcasts (`HubContext` & `TypedHubContext`)".
    mod hub_context_broadcast {
        use std::sync::Arc;
        use dxn_signalr_server::{
            ClientProxy, DefaultHubLifetimeManager, EncodedArg, HubContext, ServerError,
        };

        async fn broadcast_alert(lifetime: Arc<DefaultHubLifetimeManager>) -> Result<(), ServerError> {
            let hub_context = HubContext::<()>::new(lifetime);
            hub_context
                .clients()
                .all()
                .send_core("Alert", &[EncodedArg::from("deployment complete")])
                .await
        }
    }

    /// `docs/server/03-macros-and-typed-clients.md`, "`#[hub_client]` strongly-typed proxies".
    mod macros_and_typed_clients {
        use std::sync::Arc;
        use dxn_signalr_server::{
            hub, hub_client, protocol::BoxFuture, CancellationToken, Hub, HubCallerClients,
            HubCallerContext, ServerError, TypedHubCallerClients,
        };

        #[hub_client]
        pub trait NotificationClient {
            #[hub_method("Notify")]
            fn notify(&self, message: &str) -> BoxFuture<'_, Result<(), ServerError>>;

            #[hub_method("ConfirmAction")]
            fn confirm_action(
                &self,
                prompt: &str,
                cancel: &CancellationToken,
            ) -> BoxFuture<'_, Result<bool, ServerError>>;
        }

        pub struct NotificationHub;
        impl Hub for NotificationHub {}

        #[hub]
        impl NotificationHub {
            #[authorize("AdminOnly")]
            #[hub_method("BroadcastNotice")]
            pub async fn broadcast_notice(
                &self,
                clients: Arc<dyn HubCallerClients>,
                text: String,
            ) -> Result<(), ServerError> {
                let typed = TypedHubCallerClients::<NotificationClientProxy>::new(clients);
                typed.all().notify(&text).await
            }

            #[allow_anonymous]
            #[hub_method("AskCaller")]
            pub async fn ask_caller(
                &self,
                _ctx: &HubCallerContext,
                clients: Arc<dyn HubCallerClients>,
                cancel: CancellationToken,
                prompt: String,
            ) -> Result<bool, ServerError> {
                let typed = TypedHubCallerClients::<NotificationClientProxy>::new(clients);
                typed.caller().confirm_action(&prompt, &cancel).await
            }
        }
    }

    /// `docs/server/04-streaming-and-client-results.md`, "Server-to-client streaming (`ServerStream`)".
    mod server_streaming {
        use dxn_signalr_server::{EncodedArg, HubBuilder, HubDescriptor, ServerError, ServerStream};
        use futures_util::stream;

        fn build_counter_hub() -> Result<HubDescriptor, ServerError> {
            Ok(HubBuilder::new("StreamHub")
                .stream_method("Count", |_ctx, args, _streams| {
                    Box::pin(async move {
                        let count: i32 = args
                            .first()
                            .map(|a| a.decode())
                            .transpose()?
                            .unwrap_or(5);
                        let items: Vec<Result<EncodedArg, ServerError>> =
                            (1..=count).map(|n| Ok(EncodedArg::from(n))).collect();
                        Ok(Box::pin(stream::iter(items)) as ServerStream)
                    })
                })?
                .build())
        }
    }

    /// `docs/server/04-streaming-and-client-results.md`, "Client-to-server upload streaming".
    mod upload_streaming {
        use std::sync::Arc;
        use dxn_signalr_server::{
            ClientStreamReceiver, EncodedArg, HubBuilder, HubDescriptor, HubMethodDescriptor, ServerError,
        };
        use futures_util::StreamExt;

        fn build_upload_hub() -> Result<HubDescriptor, ServerError> {
            let sum_desc = HubMethodDescriptor::unary(
                "SumStream",
                Vec::new(),
                Arc::new(|_ctx, _args, mut streams: Vec<ClientStreamReceiver>| {
                    Box::pin(async move {
                        let mut rx = streams
                            .pop()
                            .ok_or_else(|| ServerError::InvalidArguments("missing stream".into()))?
                            .into_inner();
                        let mut total: i64 = 0;
                        while let Some(item) = rx.next().await {
                            let payload = item?;
                            let value: i64 = payload.decode()?;
                            total += value;
                        }
                        Ok(Some(EncodedArg::from(total)))
                    })
                }),
            )
            .with_upload_streams(1);

            Ok(HubBuilder::new("UploadHub").descriptor(sum_desc)?.build())
        }
    }

    /// `docs/server/04-streaming-and-client-results.md`, "Server-to-client client results".
    mod client_results {
        use dxn_signalr_server::{
            EncodedArg, HubBuilder, HubDescriptor, ServerError, SingleClientProxyExt,
        };

        fn build_client_result_hub() -> Result<HubDescriptor, ServerError> {
            Ok(HubBuilder::new("ApprovalHub")
                .method("RequestApproval", |ctx, args, _streams| {
                    Box::pin(async move {
                        let amount: f64 = args
                            .first()
                            .ok_or_else(|| ServerError::InvalidArguments("missing amount".into()))?
                            .decode()?;
                        let approved: bool = ctx
                            .clients
                            .caller()
                            .invoke("ConfirmPurchase", &[EncodedArg::from_serialize(&amount)?])
                            .await?;
                        Ok(Some(EncodedArg::from(approved)))
                    })
                })?
                .build())
        }
    }

    /// `docs/server/05-filters-and-authorization.md`, "Hub filter middleware (`HubFilter`)".
    mod hub_filters {
        use std::sync::Arc;
        use dxn_signalr_server::{
            protocol::BoxFuture, EncodedArg, HubFilter, HubFilterNext, HubInvocationContext, HubOptions,
            ServerError,
        };

        struct LoggingFilter;

        impl HubFilter for LoggingFilter {
            fn invoke_method<'a>(
                &'a self,
                invocation_context: HubInvocationContext,
                next: HubFilterNext<'a>,
            ) -> BoxFuture<'a, Result<Option<EncodedArg>, ServerError>> {
                Box::pin(async move {
                    let method = invocation_context.hub_method_name.clone();
                    log::info!("invoking {method}");
                    let result = next(invocation_context).await;
                    log::info!("completed {method}: ok={}", result.is_ok());
                    result
                })
            }
        }

        fn configure_filters() -> HubOptions {
            let mut options = HubOptions::new();
            options.add_filter(Arc::new(LoggingFilter));
            options
        }
    }

    /// `docs/server/05-filters-and-authorization.md`, "Policy-based authorization".
    mod authorization_policies {
        use std::sync::Arc;
        use dxn_signalr_server::{
            protocol::BoxFuture, AuthorizationPolicyProvider, AuthorizePolicy,
            DefaultHubAuthorizationService, ServerError, CLAIM_ROLE,
        };

        struct StaticPolicyProvider;

        impl AuthorizationPolicyProvider for StaticPolicyProvider {
            fn get_policy<'a>(
                &'a self,
                policy_name: &'a str,
            ) -> BoxFuture<'a, Result<Option<AuthorizePolicy>, ServerError>> {
                Box::pin(async move {
                    match policy_name {
                        "AdminOnly" => Ok(Some(
                            AuthorizePolicy::new()
                                .require_authenticated_user()
                                .require_claim_value(CLAIM_ROLE, "admin"),
                        )),
                        _ => Ok(None),
                    }
                })
            }

            fn get_default_policy<'a>(&'a self) -> BoxFuture<'a, Result<AuthorizePolicy, ServerError>> {
                Box::pin(async move { Ok(AuthorizePolicy::new().require_authenticated_user()) })
            }

            fn get_fallback_policy<'a>(
                &'a self,
            ) -> BoxFuture<'a, Result<Option<AuthorizePolicy>, ServerError>> {
                Box::pin(async move { Ok(None) })
            }
        }

        fn build_auth_components() -> (Arc<DefaultHubAuthorizationService>, Arc<StaticPolicyProvider>) {
            (
                Arc::new(DefaultHubAuthorizationService),
                Arc::new(StaticPolicyProvider),
            )
        }
    }

    /// `docs/server/06-transports-and-tokio-host.md`, "Stateful reconnect".
    mod stateful_options_example {
        use dxn_signalr_server_tokio::HttpConnectionDispatcherOptions;

        fn stateful_options() -> HttpConnectionDispatcherOptions {
            let mut options = HttpConnectionDispatcherOptions::new();
            options.allow_stateful_reconnects = true;
            options
        }
    }

    /// `docs/server/06-transports-and-tokio-host.md`, "Hyper and TLS hosting".
    mod hyper_service_example {
        use std::sync::Arc;
        use dxn_signalr_server::{
            DefaultHubActivator, DefaultHubDispatcher, DefaultHubLifetimeManager,
            DefaultHubProtocolResolver, DefaultUserIdProvider, DynamicHub, HubBuilder,
            HubConnectionHandler, HubOptions, ServiceProvider, SystemClock,
        };
        use dxn_signalr_server_tokio::{
            HttpConnectionDispatcher, HttpConnectionDispatcherOptions, HttpConnectionManager,
            SignalRHyperService,
        };

        fn build_hyper_service() -> SignalRHyperService {
            let descriptor = Arc::new(HubBuilder::new("RawHub").build());
            let lifetime = Arc::new(DefaultHubLifetimeManager::new());
            let options = HubOptions::new();
            let hub_dispatcher = Arc::new(DefaultHubDispatcher::new(
                descriptor,
                Arc::new(DefaultHubActivator::new(|| DynamicHub)),
                lifetime.clone(),
                options.clone(),
                Arc::new(ServiceProvider::new()),
            ));
            let handler = Arc::new(HubConnectionHandler::new(
                hub_dispatcher,
                lifetime,
                Arc::new(DefaultHubProtocolResolver::with_default_protocols()),
                Arc::new(DefaultUserIdProvider),
                options,
                Arc::new(SystemClock),
            ));
            let http_dispatcher = Arc::new(HttpConnectionDispatcher::new(Arc::new(
                HttpConnectionManager::default(),
            )));
            SignalRHyperService::new(
                "/hub",
                http_dispatcher,
                handler,
                HttpConnectionDispatcherOptions::new(),
            )
        }
    }

    /// `docs/server/06-transports-and-tokio-host.md`, "TLS acceptor".
    mod tls_acceptor_example {
        use dxn_signalr_server::ServerError;
        use dxn_signalr_server_tokio::axum::tls::build_tls_acceptor;
        use rustls_pki_types::{CertificateDer, PrivateKeyDer};
        use tokio_rustls::TlsAcceptor;

        fn create_tls_acceptor(
            certs: Vec<CertificateDer<'static>>,
            key: PrivateKeyDer<'static>,
        ) -> Result<TlsAcceptor, ServerError> {
            // Negotiates ALPN `h2` and `http/1.1` using rustls's `ring` provider.
            build_tls_acceptor(certs, key, true)
        }
    }

    /// `docs/server/07-sans-io-and-parity.md`, "Pure Sans-I/O `ConnectionMachine`".
    mod sans_io_machine_example {
        use dxn_signalr_server::{
            ConnectionMachine, ConnectionSnapshot, HubOptions, RawFrame, ServerAction,
        };

        fn step_handshake_example() -> Result<bool, dxn_signalr_server::ServerError> {
            let snapshot = ConnectionSnapshot::new("conn-1", 1_700_000_000_000);
            let mut machine = ConnectionMachine::new(snapshot, HubOptions::new());

            let actions = machine.step_frame(
                RawFrame::Text("{\"protocol\":\"json\",\"version\":1}\x1e".to_string()),
                1_700_000_000_050,
            )?;

            let sent_handshake_ack = actions
                .iter()
                .any(|action| matches!(action, ServerAction::SendFrame(RawFrame::Text(t)) if t == "{}\x1e"));
            Ok(sent_handshake_ack && machine.snapshot().handshake_completed)
        }
    }
}

#[test]
fn server_documentation_examples_match_their_compiled_copies() {
    fn normalized(text: &str) -> String {
        let lines: Vec<&str> = text
            .lines()
            .map(str::trim)
            .filter(|line| !line.is_empty())
            .collect();
        format!("\n{}\n", lines.join("\n"))
    }

    fn collect_markdown(dir: &std::path::Path, out: &mut Vec<std::path::PathBuf>) {
        let mut entries: Vec<_> = std::fs::read_dir(dir)
            .unwrap_or_else(|e| panic!("failed to read {}: {e}", dir.display()))
            .map(|entry| entry.expect("dir entry").path())
            .collect();
        entries.sort();
        for path in entries {
            if path.is_dir() {
                collect_markdown(&path, out);
            } else if path.extension().is_some_and(|ext| ext == "md") {
                out.push(path);
            }
        }
    }

    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .expect("tests/")
        .parent()
        .expect("repository root");
    let server_docs_dir = root.join("docs").join("server");
    let mut documents = Vec::new();
    collect_markdown(&server_docs_dir, &mut documents);
    assert!(
        !documents.is_empty(),
        "no markdown files found under {}",
        server_docs_dir.display()
    );

    let copies = normalized(include_str!("documentation_examples.rs"));
    let mut checked = 0;
    let mut missing = Vec::new();
    for doc_path in &documents {
        let text = std::fs::read_to_string(doc_path).expect("server documentation file");
        let mut block: Option<(usize, Vec<&str>)> = None;
        for (number, line) in text.lines().enumerate() {
            match &mut block {
                None if line == "```rust" => block = Some((number + 1, Vec::new())),
                Some((start, lines)) if line.starts_with("```") => {
                    checked += 1;
                    if !copies.contains(&normalized(&lines.join("\n"))) {
                        missing.push(format!("{}:{start}", doc_path.display()));
                    }
                    block = None;
                }
                Some((_, lines)) => lines.push(line),
                None => {}
            }
        }
    }
    assert!(checked > 0, "no Rust examples found in docs/server/");
    assert!(
        missing.is_empty(),
        "these server documentation examples have no compiled copy:\n{}",
        missing.join("\n")
    );
}
