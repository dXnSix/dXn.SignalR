//! Compiled copies of every ```` ```rust ```` block in `docs/16-server.md`.

#![allow(dead_code, unused, clippy::all, clippy::pedantic)]

#[rustfmt::skip]
mod server_docs {
    /// `docs/16-server.md`, "Defining a hub with `#[hub]` and `#[hub_client]`".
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

    /// `docs/16-server.md`, "Defining a hub without macros (`HubBuilder`)".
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

    /// `docs/16-server.md`, "Hosting on Axum (`SignalRRouterExt`)".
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

    /// `docs/16-server.md`, "Out-of-band broadcasts (`HubContext`)".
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

    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .expect("tests/")
        .parent()
        .expect("repository root");
    let doc_path = root.join("docs").join("16-server.md");
    let text = std::fs::read_to_string(&doc_path).expect("docs/16-server.md");
    let copies = normalized(include_str!("documentation_examples.rs"));

    let mut checked = 0;
    let mut missing = Vec::new();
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
    assert!(checked > 0, "no Rust examples found in docs/16-server.md");
    assert!(
        missing.is_empty(),
        "these server documentation examples have no compiled copy:\n{}",
        missing.join("\n")
    );
}
