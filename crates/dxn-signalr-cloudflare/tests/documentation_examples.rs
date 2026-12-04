//! Compiled copies of every ```` ```rust ```` block in `docs/cloudflare/*.md`.
//!
//! Runtime-agnostic `dxn-signalr-cloudflare` snippets compile on both native and `wasm32`, while
//! `worker` SDK entrypoint snippets compile under `#[cfg(target_arch = "wasm32")]`.

#![allow(dead_code, unused, clippy::all, clippy::pedantic)]

#[rustfmt::skip]
mod cloudflare_docs {
    /// `docs/cloudflare/01-getting-started.md`, "Edge Worker and `SignalRHubDO` quickstart".
    mod edge_router_quickstart {
        use std::sync::Arc;
        use dxn_signalr_cloudflare::{
            ConnectionTokenSigner, CorsConfig, EdgeWorkerRouter, SingleShardRouter,
        };

        fn build_edge_router(secret: &[u8]) -> Result<EdgeWorkerRouter, dxn_signalr_cloudflare::CloudflareError> {
            let signer = ConnectionTokenSigner::new(secret.to_vec())?;
            Ok(
                EdgeWorkerRouter::new(signer, Arc::new(SingleShardRouter::new("chat-default")))
                    .with_cors(CorsConfig::default()),
            )
        }
    }

    /// `docs/cloudflare/02-hibernation-and-storage.md`, "Immutable WebSocket tags (`cid:` and `uid:`)".
    mod immutable_tags_example {
        use dxn_signalr_cloudflare::{
            build_immutable_tags, connection_id_from_tags, user_id_from_tags,
        };

        fn inspect_tags() -> Result<(), dxn_signalr_cloudflare::CloudflareError> {
            let tags = build_immutable_tags("conn-42", Some("alice"))?;
            assert_eq!(connection_id_from_tags(&tags), Some("conn-42"));
            assert_eq!(user_id_from_tags(&tags), Some("alice"));
            Ok(())
        }
    }

    /// `docs/cloudflare/03-ping-streaming-and-client-results.md`, "Zero-allocation MessagePack ping fast path".
    mod ping_constants_example {
        use dxn_signalr_cloudflare::{JSON_PING_PAYLOAD, MSGPACK_PING_BYTES};

        fn verify_wire_ping_constants() {
            assert_eq!(JSON_PING_PAYLOAD, "{\"type\":6}\x1e");
            assert_eq!(MSGPACK_PING_BYTES, &[0x02, 0x91, 0x06]);
        }
    }

    /// `docs/cloudflare/04-sharding-and-hub-context.md`, "`ShardRouter` strategies".
    mod sharded_routers_example {
        use std::sync::Arc;
        use dxn_signalr_cloudflare::{
            ConnectionTokenSigner, CorsConfig, EdgeWorkerRouter, JwtHs256Validator,
            PathPartitionShardRouter, StickyPoolShardRouter,
        };

        fn build_sharded_routers(
            token_secret: &[u8],
            jwt_secret: &[u8],
        ) -> Result<(EdgeWorkerRouter, EdgeWorkerRouter), dxn_signalr_cloudflare::CloudflareError> {
            let room_router = EdgeWorkerRouter::new(
                ConnectionTokenSigner::new(token_secret.to_vec())?,
                Arc::new(PathPartitionShardRouter::new("/hubs/rooms/", "lobby")),
            )
            .with_auth(Arc::new(JwtHs256Validator::new(jwt_secret.to_vec(), true)), true)
            .with_cors(CorsConfig::default());

            let pool_router = EdgeWorkerRouter::new(
                ConnectionTokenSigner::new(token_secret.to_vec())?,
                Arc::new(StickyPoolShardRouter::new("chat-shard", 8)),
            )
            .with_cors(CorsConfig::default());

            Ok((room_router, pool_router))
        }
    }

    /// `docs/cloudflare/04-sharding-and-hub-context.md`, "External `CloudflareHubContext`".
    mod external_hub_context_example {
        use std::sync::Arc;
        use dxn_signalr_cloudflare::{CloudflareHubContext, DoShardClient};
        use dxn_signalr_server::{ClientProxy, EncodedArg, ServerError};

        async fn push_room_announcement(
            shard_client: Arc<dyn DoShardClient>,
            room: &str,
            text: &str,
        ) -> Result<(), ServerError> {
            let cf_ctx = CloudflareHubContext::for_shard(shard_client, room);
            let hub_ctx = cf_ctx.as_hub_context::<()>();
            hub_ctx
                .clients()
                .all()
                .send_core("Announcement", &[EncodedArg::from(text)])
                .await
        }
    }
}

#[cfg(target_arch = "wasm32")]
#[rustfmt::skip]
mod worker_docs {
    /// `docs/cloudflare/01-getting-started.md`, "Edge Worker and `SignalRHubDO` quickstart (worker SDK)".
    mod worker_do_quickstart {
        use std::{collections::BTreeMap, sync::Arc};
        use dxn_signalr_cloudflare::{
            build_immutable_tags,
            edge::worker_bridge::handle_worker_request,
            is_internal_dispatch_path,
            platform::worker_impl::{WorkerDoState, WorkerWebSocket},
            CloudflareHubOptions, ConnectionTokenSigner, CorsConfig, DoWebSocket, EdgeWorkerRouter,
            HubControlCommand, SignalRHubDoCore, SingleShardRouter, UpgradeMetadata,
        };
        use dxn_signalr_server::{DynamicHub, EncodedArg, HubBuilder, RawFrame};
        use worker::*;

        #[event(fetch)]
        pub async fn fetch(req: Request, env: Env, _ctx: Context) -> Result<Response> {
            let path = req.url()?.path().to_string();
            if is_internal_dispatch_path(&path) {
                return Response::error("Forbidden", 403);
            }

            let secret = env.secret("SIGNALR_TOKEN_SECRET")?.to_string();
            let signer = ConnectionTokenSigner::new(secret.into_bytes()).map_err(worker::Error::from)?;
            let router = EdgeWorkerRouter::new(signer, Arc::new(SingleShardRouter::new("default")))
                .with_cors(CorsConfig::default());

            handle_worker_request(&router, req, &env, "SIGNALR_HUB")
                .await
                .map_err(worker::Error::from)
        }

        #[durable_object]
        pub struct SignalRHubDO {
            worker_state: Arc<WorkerDoState>,
            core: SignalRHubDoCore<DynamicHub>,
        }

        impl DurableObject for SignalRHubDO {
            fn new(state: State, _env: Env) -> Self {
                let worker_state = Arc::new(WorkerDoState::new(state));
                let descriptor = Arc::new(
                    HubBuilder::new("ChatHub")
                        .method("Echo", |_ctx, args, _| {
                            Box::pin(async move { Ok(args.into_iter().next()) })
                        })
                        .expect("Echo method")
                        .build(),
                );
                let core = SignalRHubDoCore::<DynamicHub>::with_default_activator(
                    worker_state.clone(),
                    descriptor,
                    CloudflareHubOptions::default(),
                    None,
                )
                .expect("SignalRHubDoCore");
                Self { worker_state, core }
            }

            async fn fetch(&self, mut req: Request) -> Result<Response> {
                let url = req.url()?;
                if req.method() == Method::Post && url.path() == "/__dispatch" {
                    let cmd: HubControlCommand = req.json().await?;
                    let resp = self
                        .core
                        .handle_internal_dispatch(cmd)
                        .await
                        .map_err(worker::Error::from)?;
                    return Response::from_json(&resp);
                }

                let headers: BTreeMap<String, String> = req
                    .headers()
                    .entries()
                    .map(|(k, v)| (k.to_ascii_lowercase(), v))
                    .collect();
                let query: BTreeMap<String, String> = url
                    .query_pairs()
                    .map(|(k, v)| (k.into_owned(), v.into_owned()))
                    .collect();
                let meta = UpgradeMetadata::from_headers(&headers, query).map_err(worker::Error::from)?;

                let pair = WebSocketPair::new()?;
                let tags = build_immutable_tags(&meta.connection_id, meta.user_id.as_deref())
                    .map_err(worker::Error::from)?;
                let tag_refs: Vec<&str> = tags.iter().map(String::as_str).collect();
                let accepted = self
                    .worker_state
                    .accept_worker_websocket(pair.server, &meta.connection_id, &tag_refs)
                    .map_err(worker::Error::from)?;
                self.core
                    .initialize_accepted_websocket(accepted, meta)
                    .await
                    .map_err(worker::Error::from)?;

                Response::from_websocket(pair.client)
            }

            async fn websocket_message(
                &self,
                ws: WebSocket,
                message: WebSocketIncomingMessage,
            ) -> Result<()> {
                let wrapped: Arc<dyn DoWebSocket> =
                    Arc::new(WorkerWebSocket::from_state(self.worker_state.inner(), ws));
                let frame = match message {
                    WebSocketIncomingMessage::String(s) => RawFrame::Text(s),
                    WebSocketIncomingMessage::Binary(b) => RawFrame::Binary(b),
                };
                self.core
                    .websocket_message(wrapped, frame)
                    .await
                    .map_err(worker::Error::from)
            }

            async fn websocket_close(
                &self,
                ws: WebSocket,
                code: usize,
                reason: String,
                was_clean: bool,
            ) -> Result<()> {
                let wrapped: Arc<dyn DoWebSocket> =
                    Arc::new(WorkerWebSocket::from_state(self.worker_state.inner(), ws));
                self.core
                    .websocket_close(wrapped, code as u16, &reason, was_clean)
                    .await
                    .map_err(worker::Error::from)
            }

            async fn websocket_error(&self, ws: WebSocket, error: Error) -> Result<()> {
                let wrapped: Arc<dyn DoWebSocket> =
                    Arc::new(WorkerWebSocket::from_state(self.worker_state.inner(), ws));
                self.core
                    .websocket_error(wrapped, &error.to_string())
                    .await
                    .map_err(worker::Error::from)
            }

            async fn alarm(&self) -> Result<Response> {
                self.core.alarm().await.map_err(worker::Error::from)?;
                Response::ok("ok")
            }
        }
    }
}

#[cfg(not(target_arch = "wasm32"))]
#[test]
fn cloudflare_documentation_examples_match_their_compiled_copies() {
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
        .expect("crates/")
        .parent()
        .expect("repository root");
    let cf_docs_dir = root.join("docs").join("cloudflare");
    let mut documents = Vec::new();
    collect_markdown(&cf_docs_dir, &mut documents);
    assert!(
        !documents.is_empty(),
        "no markdown files found under {}",
        cf_docs_dir.display()
    );

    let copies = normalized(include_str!("documentation_examples.rs"));
    let mut checked = 0;
    let mut missing = Vec::new();
    for doc_path in &documents {
        let text = std::fs::read_to_string(doc_path).expect("cloudflare documentation file");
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
    assert!(checked > 0, "no Rust examples found in docs/cloudflare/");
    assert!(
        missing.is_empty(),
        "these cloudflare documentation examples have no compiled copy:\n{}",
        missing.join("\n")
    );
}
