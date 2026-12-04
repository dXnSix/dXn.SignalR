//! Cloudflare Workers & SQLite Durable Objects SignalR E2E test fixture matching `context.md` §3.4.
//!
//! Exposed HTTP / SignalR endpoints:
//! - `GET /health` -> `200 OK` (`"ok"`)
//! - `POST /e2e/reset` -> `200 OK` (clears shard & coordinator state)
//! - `POST /test/negotiate` & `GET /test` -> `TestHub` parity methods
//! - `POST /test-connected/negotiate` & `GET /test-connected` -> `OnConnected` greeting hub
//! - `POST /test-auth/negotiate` & `GET /test-auth` -> Bearer/Basic/`?access_token` auth hub
//! - `POST /hubs/sharded/{shard}/negotiate` & `GET /hubs/sharded/{shard}` -> partitioned DO hub
//! - `POST /e2e/hub-context/broadcast` -> external `CloudflareHubContext` single & global fan-out
//! - Public `/__dispatch` & `/__coordinator` -> strictly blocked (`403 Forbidden`)

#![allow(clippy::arc_with_non_send_sync)]

use std::{
    collections::{BTreeMap, HashMap},
    sync::{Arc, Mutex, PoisonError},
};

use base64::{engine::general_purpose::STANDARD as BASE64_STD, Engine};
use dxn_signalr_cloudflare::{
    build_immutable_tags,
    edge::worker_bridge::{from_worker_request, handle_worker_request, to_worker_response},
    extract_bearer_or_query_token, is_internal_dispatch_path,
    platform::worker_impl::{WorkerDoState, WorkerShardClient, WorkerWebSocket},
    AuthOutcome, CloudflareHubContext, CloudflareHubOptions, ConnectionTokenSigner,
    CoordinatorCommand, CorsConfig, DoState, DoWebSocket, EdgeAuthValidator, EdgeHttpRequest,
    EdgeWorkerRouter, HubControlCommand, PathPartitionShardRouter, SignalRCoordinatorCore,
    SignalRHubDoCore, SingleShardRouter, UpgradeMetadata,
};
use dxn_signalr_protocol::BoxFuture;
use dxn_signalr_server::{
    DefaultHubActivator, EncodedArg, Hub, HubBuilder, HubDescriptor, HubException,
    HubLifetimeManager, HubMethodContext, HubMethodDescriptor, RawFrame, ServerError, ServerStream,
    ServiceProvider,
};
use futures_util::StreamExt;
use serde::{Deserialize, Serialize};
use worker::*;

const SIGNING_SECRET: &[u8] = b"dxn-signalr-cloudflare-e2e-fixture-secret-key";
const E2E_TOKEN: &str = "e2e-token";
const E2E_USER: &str = "e2e-user";
const E2E_PASSWORD: &str = "e2e-password";
const E2E_BEARER_USER: &str = "e2e-bearer";
const SOURCE_CLAIM: &str = "e2e-auth-source";

// ================================================================================================
// Shared E2E Probe State (lives strictly inside this test fixture, never in library src/)
// ================================================================================================

#[derive(Default)]
struct FixtureProbes {
    recorded: Mutex<HashMap<String, Vec<String>>>,
    client_results: Mutex<HashMap<String, i64>>,
    client_result_errors: Mutex<HashMap<String, String>>,
    stream_outcomes: Mutex<HashMap<String, String>>,
}

impl FixtureProbes {
    fn record(&self, conn_id: &str, value: String) {
        self.recorded
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .entry(conn_id.to_string())
            .or_default()
            .push(value);
    }

    fn recorded(&self, conn_id: &str) -> Vec<String> {
        self.recorded
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(conn_id)
            .cloned()
            .unwrap_or_default()
    }

    fn set_client_result(&self, conn_id: &str, val: i64) {
        self.client_results
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(conn_id.to_string(), val);
    }

    fn get_client_result(&self, conn_id: &str) -> Option<i64> {
        self.client_results
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(conn_id)
            .copied()
    }

    fn set_client_result_error(&self, conn_id: &str, err: String) {
        self.client_result_errors
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(conn_id.to_string(), err);
    }

    fn take_client_result_error(&self, conn_id: &str) -> Option<String> {
        self.client_result_errors
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(conn_id)
    }

    fn set_stream_outcome(&self, conn_id: &str, outcome: String) {
        self.stream_outcomes
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(conn_id.to_string(), outcome);
    }

    fn stream_outcome(&self, conn_id: &str) -> String {
        self.stream_outcomes
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(conn_id)
            .cloned()
            .unwrap_or_else(|| "none".to_string())
    }

    fn clear(&self) {
        self.recorded
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clear();
        self.client_results
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clear();
        self.client_result_errors
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clear();
        self.stream_outcomes
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clear();
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct TestEntity {
    number: i64,
    text: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct ComplexEntity {
    entity_id: i64,
    display_name: String,
    tags: Vec<String>,
    nested: Option<TestEntity>,
    optional_note: Option<String>,
}

// ================================================================================================
// FixtureHub — implements OnConnected greeting on `/test-connected` + all TestHub parity methods
// ================================================================================================

#[derive(Default)]
struct FixtureHub;

impl Hub for FixtureHub {
    fn on_connected<'a>(
        &'a self,
        ctx: &'a HubMethodContext,
    ) -> BoxFuture<'a, Result<(), ServerError>> {
        Box::pin(async move {
            let is_connected_hub = ctx
                .context
                .get_http_context()
                .is_some_and(|http| http.path.starts_with("/test-connected"));
            if is_connected_hub {
                ctx.clients
                    .caller()
                    .send_core(
                        "connected",
                        &[EncodedArg::from(ctx.context.connection_id())],
                    )
                    .await?;
            }
            Ok(())
        })
    }
}

fn build_fixture_descriptor() -> Arc<HubDescriptor> {
    let sum_stream_desc = HubMethodDescriptor::unary(
        "SumStream",
        Vec::new(),
        Arc::new(|_ctx, _args, mut streams| {
            Box::pin(async move {
                let mut rx = streams.remove(0).into_inner();
                let mut sum = 0i64;
                while let Some(item) = rx.next().await {
                    let payload = item?;
                    let n: i64 = payload
                        .decode()
                        .map_err(|e| ServerError::InvalidArguments(e.to_string()))?;
                    sum += n;
                }
                Ok(Some(EncodedArg::from(sum)))
            })
        }),
    )
    .with_upload_streams(1);

    let sum_channel_desc = HubMethodDescriptor::unary(
        "SumChannel",
        Vec::new(),
        Arc::new(|_ctx, _args, mut streams| {
            Box::pin(async move {
                let mut rx = streams.remove(0).into_inner();
                let mut sum = 0i64;
                while let Some(item) = rx.next().await {
                    let payload = item?;
                    let n: i64 = payload
                        .decode()
                        .map_err(|e| ServerError::InvalidArguments(e.to_string()))?;
                    sum += n;
                }
                Ok(Some(EncodedArg::from(sum)))
            })
        }),
    )
    .with_upload_streams(1);

    let sum_with_offset_desc = HubMethodDescriptor::unary(
        "SumWithOffset",
        Vec::new(),
        Arc::new(|_ctx, args, mut streams| {
            Box::pin(async move {
                let offset: i64 = args.first().map(|a| a.decode()).transpose()?.unwrap_or(0);
                let mut rx = streams.remove(0).into_inner();
                let mut sum = offset;
                while let Some(item) = rx.next().await {
                    let payload = item?;
                    let n: i64 = payload
                        .decode()
                        .map_err(|e| ServerError::InvalidArguments(e.to_string()))?;
                    sum += n;
                }
                Ok(Some(EncodedArg::from(sum)))
            })
        }),
    )
    .with_upload_streams(1);

    let double_stream_desc = HubMethodDescriptor::server_stream(
        "DoubleStream",
        Vec::new(),
        Arc::new(|_ctx, _args, mut streams| {
            Box::pin(async move {
                let rx = streams.remove(0).into_inner();
                let mapped = rx.map(|item| {
                    let payload = item?;
                    let n: i64 = payload
                        .decode()
                        .map_err(|e| ServerError::InvalidArguments(e.to_string()))?;
                    Ok(EncodedArg::from(n * 2))
                });
                Ok(Box::pin(mapped) as ServerStream)
            })
        }),
    )
    .with_upload_streams(1);

    let observe_stream_desc = HubMethodDescriptor::unary(
        "ObserveStream",
        Vec::new(),
        Arc::new(|ctx, _args, mut streams| {
            Box::pin(async move {
                let conn_id = ctx.context.connection_id().to_string();
                let mut rx = streams.remove(0).into_inner();
                let mut sum = 0i64;
                while let Some(item) = rx.next().await {
                    match item {
                        Ok(payload) => {
                            let n: i64 = payload
                                .decode()
                                .map_err(|e| ServerError::InvalidArguments(e.to_string()))?;
                            sum += n;
                        }
                        Err(err) => {
                            let msg = match &err {
                                ServerError::Hub(ex) => ex.message.clone(),
                                other => other.to_string(),
                            };
                            if let Some(probes) = ctx.services.get::<FixtureProbes>() {
                                probes.set_stream_outcome(&conn_id, format!("error:{msg}"));
                            }
                            return Err(err);
                        }
                    }
                }
                if let Some(probes) = ctx.services.get::<FixtureProbes>() {
                    probes.set_stream_outcome(&conn_id, format!("completed:{sum}"));
                }
                Ok(Some(EncodedArg::from(sum)))
            })
        }),
    )
    .with_upload_streams(1);

    let observe_upload_desc = HubMethodDescriptor::server_stream(
        "ObserveUpload",
        Vec::new(),
        Arc::new(|ctx, _args, mut streams| {
            Box::pin(async move {
                let conn_id = ctx.context.connection_id().to_string();
                let probes = ctx.services.get::<FixtureProbes>();
                let mut rx = streams.remove(0).into_inner();
                worker::wasm_bindgen_futures::spawn_local(async move {
                    let mut sum = 0i64;
                    let outcome = loop {
                        match rx.next().await {
                            Some(Ok(payload)) => {
                                if let Ok(n) = payload.decode::<i64>() {
                                    sum += n;
                                }
                            }
                            Some(Err(err)) => {
                                let msg = match &err {
                                    ServerError::Hub(ex) => ex.message.clone(),
                                    other => other.to_string(),
                                };
                                break format!("error:{msg}");
                            }
                            None => break format!("completed:{sum}"),
                        }
                    };
                    if let Some(probes) = probes {
                        probes.set_stream_outcome(&conn_id, outcome);
                    }
                });
                Ok(Box::pin(futures_util::stream::pending()) as ServerStream)
            })
        }),
    )
    .with_upload_streams(1);

    let builder = HubBuilder::new("TestHub")
        .method("Echo", |_ctx, args, _| {
            Box::pin(async move { Ok(args.into_iter().next()) })
        })
        .unwrap()
        .method("EchoText", |_ctx, args, _| {
            Box::pin(async move { Ok(args.into_iter().next()) })
        })
        .unwrap()
        .method("TextLength", |_ctx, args, _| {
            Box::pin(async move {
                let s: String = args[0].decode()?;
                Ok(Some(EncodedArg::from(s.len() as i64)))
            })
        })
        .unwrap()
        .method("LargeText", |_ctx, args, _| {
            Box::pin(async move {
                let len: usize = args[0].decode()?;
                Ok(Some(EncodedArg::from("x".repeat(len))))
            })
        })
        .unwrap()
        .method("Add", |_ctx, args, _| {
            Box::pin(async move {
                let a: i64 = args[0].decode()?;
                let b: i64 = args[1].decode()?;
                Ok(Some(EncodedArg::from(a + b)))
            })
        })
        .unwrap()
        .method("ThrowHubException", |_ctx, args, _| {
            Box::pin(async move {
                let msg = args
                    .first()
                    .and_then(|a| a.decode::<String>().ok())
                    .unwrap_or_else(|| "Hub error".to_string());
                Err(ServerError::Hub(HubException::new(msg)))
            })
        })
        .unwrap()
        .method("ThrowError", |_ctx, args, _| {
            Box::pin(async move {
                let msg = args
                    .first()
                    .and_then(|a| a.decode::<String>().ok())
                    .unwrap_or_else(|| "Internal failure".to_string());
                Err(ServerError::Internal(msg))
            })
        })
        .unwrap()
        .method("Fail", |_ctx, args, _| {
            Box::pin(async move {
                let msg = args
                    .first()
                    .and_then(|a| a.decode::<String>().ok())
                    .unwrap_or_else(|| "Failure".to_string());
                Err(ServerError::Internal(msg))
            })
        })
        .unwrap()
        .method("ConnectionIdentity", |ctx, _args, _| {
            Box::pin(async move { Ok(Some(EncodedArg::from(ctx.context.connection_id()))) })
        })
        .unwrap()
        .method("SingleEntity", |_ctx, _args, _| {
            Box::pin(async move {
                let entity = TestEntity {
                    number: 1,
                    text: "test".to_string(),
                };
                Ok(Some(EncodedArg::from_serialize(&entity)?))
            })
        })
        .unwrap()
        .method("EchoComplex", |_ctx, args, _| {
            Box::pin(async move {
                let entity: ComplexEntity = args[0].decode()?;
                let mut tags = entity.tags;
                tags.push("server".to_string());
                let out = ComplexEntity {
                    entity_id: entity.entity_id + 1,
                    display_name: entity.display_name.to_uppercase(),
                    tags,
                    nested: entity.nested.map(|n| TestEntity {
                        text: n.text,
                        number: n.number * 2,
                    }),
                    optional_note: entity.optional_note,
                };
                Ok(Some(EncodedArg::from_serialize(&out)?))
            })
        })
        .unwrap()
        .method("DescribeComplex", |_ctx, args, _| {
            Box::pin(async move {
                let entity: ComplexEntity = args[0].decode()?;
                let nested = match entity.nested {
                    Some(n) => format!("{}:{}", n.text, n.number),
                    None => ":".to_string(),
                };
                let desc = format!(
                    "{}|{}|{}|{}|{}",
                    entity.entity_id,
                    entity.display_name,
                    entity.tags.join(","),
                    nested,
                    entity.optional_note.as_deref().unwrap_or("null")
                );
                Ok(Some(EncodedArg::from(desc)))
            })
        })
        .unwrap()
        .method("PushEntity", |_ctx, _args, _| {
            Box::pin(async move { Ok(Some(EncodedArg::from(true))) })
        })
        .unwrap()
        .method("PushTwoEntities", |_ctx, args, _| {
            Box::pin(async move {
                let e1: TestEntity = args[0].decode()?;
                let e2: TestEntity = args[1].decode()?;
                let out = TestEntity {
                    text: format!("{}_{}", e1.text, e2.text),
                    number: e1.number + e2.number,
                };
                Ok(Some(EncodedArg::from_serialize(&out)?))
            })
        })
        .unwrap()
        .method("VoidCall", |ctx, _args, _| {
            Box::pin(async move {
                if let Some(probes) = ctx.services.get::<FixtureProbes>() {
                    probes.record(ctx.context.connection_id(), "void-call".to_string());
                }
                Ok(None)
            })
        })
        .unwrap()
        .method("Record", |ctx, args, _| {
            Box::pin(async move {
                let val: String = args[0].decode()?;
                if let Some(probes) = ctx.services.get::<FixtureProbes>() {
                    probes.record(ctx.context.connection_id(), val);
                }
                Ok(None)
            })
        })
        .unwrap()
        .method("RecordPair", |ctx, args, _| {
            Box::pin(async move {
                let text: String = args[0].decode()?;
                let num: i64 = args[1].decode()?;
                if let Some(probes) = ctx.services.get::<FixtureProbes>() {
                    probes.record(ctx.context.connection_id(), format!("{text}:{num}"));
                }
                Ok(None)
            })
        })
        .unwrap()
        .method("RecordedSends", |ctx, _args, _| {
            Box::pin(async move {
                let items = ctx
                    .services
                    .get::<FixtureProbes>()
                    .map(|p| p.recorded(ctx.context.connection_id()))
                    .unwrap_or_default();
                Ok(Some(EncodedArg::from_serialize(&items)?))
            })
        })
        .unwrap()
        .method("JoinGroup", |ctx, args, _| {
            Box::pin(async move {
                let group: String = args[0].decode()?;
                ctx.groups
                    .add_to_group(ctx.context.connection_id(), &group)
                    .await?;
                Ok(None)
            })
        })
        .unwrap()
        .method("LeaveGroup", |ctx, args, _| {
            Box::pin(async move {
                let group: String = args[0].decode()?;
                ctx.groups
                    .remove_from_group(ctx.context.connection_id(), &group)
                    .await?;
                Ok(None)
            })
        })
        .unwrap()
        .method("SendToGroup", |ctx, args, _| {
            Box::pin(async move {
                let group: String = args[0].decode()?;
                if args.len() >= 3 {
                    let target: String = args[1].decode()?;
                    ctx.clients
                        .group(group)
                        .send_core(&target, &args[2..])
                        .await?;
                } else {
                    let msg: String = args[1].decode()?;
                    ctx.clients
                        .group(group.clone())
                        .send_core(
                            "ReceiveGroupMessage",
                            &[EncodedArg::from(group), EncodedArg::from(msg)],
                        )
                        .await?;
                }
                Ok(None)
            })
        })
        .unwrap()
        .method("BroadcastAll", |ctx, args, _| {
            Box::pin(async move {
                if args.len() >= 2 {
                    let target: String = args[0].decode()?;
                    ctx.clients.all().send_core(&target, &args[1..]).await?;
                } else if let Some(msg) = args.first() {
                    ctx.clients
                        .all()
                        .send_core("ReceiveBroadcast", std::slice::from_ref(msg))
                        .await?;
                }
                Ok(None)
            })
        })
        .unwrap()
        .method("SendToUser", |ctx, args, _| {
            Box::pin(async move {
                let user_id: String = args[0].decode()?;
                if args.len() >= 3 {
                    let target: String = args[1].decode()?;
                    ctx.clients
                        .user(user_id)
                        .send_core(&target, &args[2..])
                        .await?;
                } else if let Some(msg) = args.get(1) {
                    ctx.clients
                        .user(user_id)
                        .send_core("UserMessage", std::slice::from_ref(msg))
                        .await?;
                }
                Ok(None)
            })
        })
        .unwrap()
        .method("TriggerCallback", |ctx, args, _| {
            Box::pin(async move {
                let callback: String = args[0].decode()?;
                ctx.clients
                    .caller()
                    .send_core(&callback, &args[1..])
                    .await?;
                Ok(None)
            })
        })
        .unwrap()
        .method("TriggerEntityCallback", |ctx, args, _| {
            Box::pin(async move {
                let callback: String = args[0].decode()?;
                let entity = TestEntity {
                    text: "callback".to_string(),
                    number: 1,
                };
                ctx.clients
                    .caller()
                    .send_core(&callback, &[EncodedArg::from_serialize(&entity)?])
                    .await?;
                Ok(None)
            })
        })
        .unwrap()
        .method("TriggerMultiArgumentCallback", |ctx, args, _| {
            Box::pin(async move {
                let callback: String = args[0].decode()?;
                let entity = TestEntity {
                    text: "multi".to_string(),
                    number: 7,
                };
                ctx.clients
                    .caller()
                    .send_core(
                        &callback,
                        &[
                            EncodedArg::from("alpha"),
                            EncodedArg::from(42i64),
                            EncodedArg::from_serialize(&entity)?,
                        ],
                    )
                    .await?;
                Ok(None)
            })
        })
        .unwrap()
        .method("TriggerOrderedCallbacks", |ctx, args, _| {
            Box::pin(async move {
                let callback: String = args[0].decode()?;
                let count: i64 = args[1].decode()?;
                for value in 1..=count {
                    ctx.clients
                        .caller()
                        .send_core(&callback, &[EncodedArg::from(value)])
                        .await?;
                }
                Ok(None)
            })
        })
        .unwrap()
        .method("RequestClientResult", |ctx, args, _| {
            Box::pin(async move {
                let callback: String = args[0].decode()?;
                let value = args
                    .get(1)
                    .cloned()
                    .unwrap_or_else(|| EncodedArg::from(0i64));
                let conn_id = ctx.context.connection_id().to_string();
                let res = ctx.clients.caller().invoke_core(&callback, &[value]).await;
                if let Some(probes) = ctx.services.get::<FixtureProbes>() {
                    match res {
                        Ok(payload) => {
                            if let Ok(n) = payload.decode::<i64>() {
                                probes.set_client_result(&conn_id, n);
                            }
                            let val: serde_json::Value =
                                payload.decode().unwrap_or(serde_json::Value::Null);
                            Ok(Some(EncodedArg::Json(val)))
                        }
                        Err(ServerError::Hub(ex)) => {
                            probes.set_client_result_error(&conn_id, ex.message.clone());
                            Err(ServerError::Hub(ex))
                        }
                        Err(err) => Err(err),
                    }
                } else {
                    let payload = res?;
                    let val: serde_json::Value = payload
                        .decode()
                        .map_err(|e| ServerError::InvalidArguments(e.to_string()))?;
                    Ok(Some(EncodedArg::Json(val)))
                }
            })
        })
        .unwrap()
        .method("ClientResult", |ctx, _args, _| {
            Box::pin(async move {
                let res = ctx
                    .services
                    .get::<FixtureProbes>()
                    .and_then(|p| p.get_client_result(ctx.context.connection_id()));
                Ok(Some(EncodedArg::from_serialize(&res)?))
            })
        })
        .unwrap()
        .method("TakeClientResultError", |ctx, _args, _| {
            Box::pin(async move {
                let res = ctx
                    .services
                    .get::<FixtureProbes>()
                    .and_then(|p| p.take_client_result_error(ctx.context.connection_id()));
                Ok(Some(EncodedArg::from_serialize(&res)?))
            })
        })
        .unwrap()
        .method("TriggerEntityResponse", |ctx, args, _| {
            Box::pin(async move {
                let callback: String = args[0].decode()?;
                let entity = TestEntity {
                    text: "requested response".to_string(),
                    number: 1,
                };
                let payload = ctx
                    .clients
                    .caller()
                    .invoke_core(&callback, &[EncodedArg::from_serialize(&entity)?])
                    .await?;
                let ret: TestEntity = payload
                    .decode()
                    .map_err(|e| ServerError::InvalidArguments(e.to_string()))?;
                Ok(Some(EncodedArg::from(ret.number == 1)))
            })
        })
        .unwrap()
        .method("AuthenticatedIdentity", |ctx, _args, _| {
            Box::pin(async move {
                let principal = ctx.context.user();
                let auth_type = principal
                    .identities
                    .first()
                    .and_then(|i| i.authentication_type.as_deref())
                    .unwrap_or("");
                let name = ctx.context.user_identifier().unwrap_or_default();
                Ok(Some(EncodedArg::from(format!("{auth_type}:{name}"))))
            })
        })
        .unwrap()
        .method("AuthenticationSource", |ctx, _args, _| {
            Box::pin(async move {
                let principal = ctx.context.user();
                let src = principal
                    .find_first(SOURCE_CLAIM)
                    .map(|c| c.value.as_str())
                    .unwrap_or("token-binding");
                Ok(Some(EncodedArg::from(src)))
            })
        })
        .unwrap()
        .method("AccessTokenProbe", |ctx, _args, _| {
            Box::pin(async move {
                let token = ctx
                    .context
                    .get_http_context()
                    .and_then(|http| {
                        http.headers
                            .get("authorization")
                            .and_then(|h| {
                                h.strip_prefix("Bearer ")
                                    .or_else(|| h.strip_prefix("bearer "))
                                    .map(|s| s.trim().to_string())
                            })
                            .or_else(|| http.query.get("access_token").cloned())
                    })
                    .unwrap_or_default();
                Ok(Some(EncodedArg::from(token)))
            })
        })
        .unwrap()
        .stream_method("CounterStream", |_ctx, args, _| {
            Box::pin(async move {
                let count: i64 = args.first().map(|a| a.decode()).transpose()?.unwrap_or(5);
                let items: Vec<Result<EncodedArg, ServerError>> =
                    (1..=count).map(|n| Ok(EncodedArg::from(n))).collect();
                Ok(Box::pin(futures_util::stream::iter(items)) as ServerStream)
            })
        })
        .unwrap()
        .stream_method("OrderedSequence", |_ctx, args, _| {
            Box::pin(async move {
                let count: i64 = args.first().map(|a| a.decode()).transpose()?.unwrap_or(5);
                let items: Vec<Result<EncodedArg, ServerError>> =
                    (1..=count).map(|n| Ok(EncodedArg::from(n))).collect();
                Ok(Box::pin(futures_util::stream::iter(items)) as ServerStream)
            })
        })
        .unwrap()
        .stream_method("HundredEntities", |_ctx, _args, _| {
            Box::pin(async move {
                let mut items = Vec::with_capacity(100);
                for i in 1..=100 {
                    let entity = TestEntity {
                        number: i,
                        text: format!("test {i}"),
                    };
                    items.push(EncodedArg::from_serialize(&entity));
                }
                Ok(Box::pin(futures_util::stream::iter(items)) as ServerStream)
            })
        })
        .unwrap()
        .stream_method("FailingSequence", |_ctx, args, _| {
            Box::pin(async move {
                let count: i64 = args.first().map(|a| a.decode()).transpose()?.unwrap_or(5);
                let fail_after: i64 = args.get(1).map(|a| a.decode()).transpose()?.unwrap_or(2);
                let mut items = Vec::new();
                for value in 1..=count {
                    if value > fail_after {
                        items.push(Err(ServerError::Internal(format!(
                            "FailingSequence failed after {fail_after} items"
                        ))));
                        break;
                    }
                    items.push(Ok(EncodedArg::from(value)));
                }
                Ok(Box::pin(futures_util::stream::iter(items)) as ServerStream)
            })
        })
        .unwrap()
        .method("StreamOutcome", |ctx, _args, _| {
            Box::pin(async move {
                let out = ctx
                    .services
                    .get::<FixtureProbes>()
                    .map(|p| p.stream_outcome(ctx.context.connection_id()))
                    .unwrap_or_else(|| "none".to_string());
                Ok(Some(EncodedArg::from(out)))
            })
        })
        .unwrap()
        .descriptor(sum_stream_desc)
        .unwrap()
        .descriptor(sum_channel_desc)
        .unwrap()
        .descriptor(sum_with_offset_desc)
        .unwrap()
        .descriptor(double_stream_desc)
        .unwrap()
        .descriptor(observe_stream_desc)
        .unwrap()
        .descriptor(observe_upload_desc)
        .unwrap()
        .build();

    Arc::new(builder)
}

// ================================================================================================
// FixtureAuthValidator for `/test-auth` (parity with TestAuthenticationHandler.cs)
// ================================================================================================

struct FixtureAuthValidator;

impl EdgeAuthValidator for FixtureAuthValidator {
    fn authenticate(&self, req: &EdgeHttpRequest, _now_ms: i64) -> AuthOutcome {
        if let Some(auth) = req.header("authorization") {
            if let Some(rest) = auth
                .strip_prefix("Basic ")
                .or_else(|| auth.strip_prefix("basic "))
            {
                let decoded = BASE64_STD
                    .decode(rest.trim())
                    .ok()
                    .and_then(|b| String::from_utf8(b).ok())
                    .unwrap_or_default();
                if decoded == format!("{E2E_USER}:{E2E_PASSWORD}") {
                    return AuthOutcome::Authenticated {
                        user_id: E2E_USER.to_string(),
                        auth_type: "Basic".to_string(),
                        claims: vec![(SOURCE_CLAIM.to_string(), "header".to_string())],
                    };
                }
                return AuthOutcome::Rejected("Invalid Basic credentials".to_string());
            }
        }
        if let Some((token, source)) = extract_bearer_or_query_token(req) {
            if token == E2E_TOKEN {
                return AuthOutcome::Authenticated {
                    user_id: E2E_BEARER_USER.to_string(),
                    auth_type: "Bearer".to_string(),
                    claims: vec![(SOURCE_CLAIM.to_string(), source.to_string())],
                };
            }
            return AuthOutcome::Rejected("Invalid bearer token".to_string());
        }
        AuthOutcome::Rejected("Missing credentials".to_string())
    }
}

// ================================================================================================
// Public Edge Worker Fetch Entrypoint
// ================================================================================================

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct HubContextBroadcastRequest {
    shard: Option<String>,
    #[serde(default)]
    global: bool,
    group: Option<String>,
    user: Option<String>,
    connection_id: Option<String>,
    target: Option<String>,
    method: Option<String>,
    message: Option<serde_json::Value>,
    #[serde(default)]
    args: Vec<serde_json::Value>,
    #[serde(default)]
    arguments: Vec<serde_json::Value>,
}

#[event(fetch)]
pub async fn fetch(mut req: Request, env: Env, _ctx: Context) -> Result<Response> {
    let url = req.url()?;
    let path = url.path().to_string();

    // 1. Strictly block public access to internal DO dispatch / coordinator routes.
    if is_internal_dispatch_path(&path) {
        return Response::error("Forbidden", 403);
    }

    // 2. Health check (`GET /health`).
    if req.method() == Method::Get && path == "/health" {
        return Response::ok("ok");
    }

    // 3. Test state reset (`POST /e2e/reset`).
    if req.method() == Method::Post && path == "/e2e/reset" {
        if let Ok(ns) = env.durable_object("SIGNALR_COORDINATOR") {
            if let Ok(stub) = ns.id_from_name("default").and_then(|id| id.get_stub()) {
                let mut init = RequestInit::new();
                init.with_method(Method::Post);
                if let Ok(reset_req) =
                    Request::new_with_init("https://signalr.internal/__reset", &init)
                {
                    let _ = stub.fetch_with_request(reset_req).await;
                }
            }
        }
        if let Ok(ns) = env.durable_object("SIGNALR_HUB") {
            for shard in ["test", "test-connected", "test-auth", "default"] {
                if let Ok(stub) = ns.id_from_name(shard).and_then(|id| id.get_stub()) {
                    let mut init = RequestInit::new();
                    init.with_method(Method::Post);
                    if let Ok(reset_req) =
                        Request::new_with_init("https://signalr.internal/__reset", &init)
                    {
                        let _ = stub.fetch_with_request(reset_req).await;
                    }
                }
            }
        }
        return Response::ok("ok");
    }

    // 4. External `CloudflareHubContext` broadcast endpoint (`POST /e2e/hub-context/broadcast`).
    if req.method() == Method::Post && path == "/e2e/hub-context/broadcast" {
        let body: HubContextBroadcastRequest = req.json().await?;
        let method = body
            .method
            .or(body.target)
            .unwrap_or_else(|| "ReceiveBroadcast".to_string());
        let raw_args = if !body.arguments.is_empty() {
            body.arguments
        } else if !body.args.is_empty() {
            body.args
        } else if let Some(msg) = body.message {
            vec![msg]
        } else {
            Vec::new()
        };
        let encoded_args: Vec<EncodedArg> = raw_args.into_iter().map(EncodedArg::Json).collect();

        let hub_ctx = if body.global || body.shard.is_none() {
            CloudflareHubContext::global_from_env(&env, "SIGNALR_HUB", "SIGNALR_COORDINATOR")
        } else {
            CloudflareHubContext::for_partition(
                &env,
                "SIGNALR_HUB",
                body.shard.unwrap_or_else(|| "test".to_string()),
            )
        };

        let result = if let Some(group) = body.group {
            hub_ctx.send_group(&group, &method, &encoded_args).await
        } else if let Some(user) = body.user {
            hub_ctx.send_user(&user, &method, &encoded_args).await
        } else if let Some(conn_id) = body.connection_id {
            hub_ctx
                .send_connection(&conn_id, &method, &encoded_args)
                .await
        } else {
            hub_ctx.send_all(&method, &encoded_args).await
        };

        return match result {
            Ok(()) => Response::ok("ok"),
            Err(err) => Response::error(err.to_string(), 500),
        };
    }

    // 5. Route SignalR hubs via stateless EdgeWorkerRouter (zero DO wake on `/negotiate` & CORS!).
    let signer =
        ConnectionTokenSigner::new(SIGNING_SECRET.to_vec()).map_err(worker::Error::from)?;
    let router = if path.starts_with("/test-connected") {
        EdgeWorkerRouter::new(signer, Arc::new(SingleShardRouter::new("test-connected")))
            .with_cors(CorsConfig::default())
    } else if path.starts_with("/test-auth") {
        EdgeWorkerRouter::new(signer, Arc::new(SingleShardRouter::new("test-auth")))
            .with_auth(Arc::new(FixtureAuthValidator), true)
            .with_cors(CorsConfig::default())
    } else if path.starts_with("/hubs/sharded/") {
        EdgeWorkerRouter::new(
            signer,
            Arc::new(PathPartitionShardRouter::new("/hubs/sharded/", "default")),
        )
        .with_cors(CorsConfig::default())
    } else if path.starts_with("/test") {
        EdgeWorkerRouter::new(signer, Arc::new(SingleShardRouter::new("test")))
            .with_cors(CorsConfig::default())
    } else {
        let edge_req = from_worker_request(&req).map_err(worker::Error::from)?;
        let mut resp = dxn_signalr_cloudflare::EdgeHttpResponse::text(404, "Not Found");
        CorsConfig::default().apply(&edge_req, &mut resp);
        return to_worker_response(resp).map_err(worker::Error::from);
    };

    handle_worker_request(&router, req, &env, "SIGNALR_HUB")
        .await
        .map_err(worker::Error::from)
}

// ================================================================================================
// SQLite-backed Hibernation-First SignalRHubDO
// ================================================================================================

#[durable_object]
pub struct SignalRHubDO {
    worker_state: Arc<WorkerDoState>,
    probes: Arc<FixtureProbes>,
    core: SignalRHubDoCore<FixtureHub>,
}

impl DurableObject for SignalRHubDO {
    fn new(state: State, env: Env) -> Self {
        let worker_state = Arc::new(WorkerDoState::new(state));
        let shard_client = Arc::new(WorkerShardClient::new(
            env,
            "SIGNALR_HUB",
            Some("SIGNALR_COORDINATOR".to_string()),
        ));
        let probes = Arc::new(FixtureProbes::default());
        let services = Arc::new(ServiceProvider::new());
        services.register_arc(probes.clone());

        let core = SignalRHubDoCore::with_multi_shard(
            worker_state.clone(),
            build_fixture_descriptor(),
            Arc::new(DefaultHubActivator::<FixtureHub>::default()),
            services,
            CloudflareHubOptions::default(),
            shard_client,
        )
        .expect("initialize SignalRHubDoCore");

        Self {
            worker_state,
            probes,
            core,
        }
    }

    async fn fetch(&self, mut req: Request) -> Result<Response> {
        let url = req.url()?;
        let path = url.path();

        if req.method() == Method::Get && path == "/health" {
            return Response::ok("ok");
        }

        if req.method() == Method::Post && path == "/__dispatch" {
            let cmd: HubControlCommand = req.json().await?;
            let resp = self
                .core
                .handle_internal_dispatch(cmd)
                .await
                .map_err(worker::Error::from)?;
            return Response::from_json(&resp);
        }

        if req.method() == Method::Post && path == "/__reset" {
            self.probes.clear();
            for ws in self.worker_state.get_websockets() {
                let _ = ws.close(Some(1000), Some("reset"));
            }
            return Response::ok("ok");
        }

        // WebSocket upgrade from EdgeWorkerRouter.
        let mut headers_map = BTreeMap::new();
        for (k, v) in req.headers().entries() {
            headers_map.insert(k.to_ascii_lowercase(), v);
        }
        let mut query_map = BTreeMap::new();
        for (k, v) in url.query_pairs() {
            query_map.insert(k.into_owned(), v.into_owned());
        }
        let meta =
            UpgradeMetadata::from_headers(&headers_map, query_map).map_err(worker::Error::from)?;

        let pair = WebSocketPair::new()?;
        let tags = build_immutable_tags(&meta.connection_id, meta.user_id.as_deref())
            .map_err(worker::Error::from)?;
        let tag_refs: Vec<&str> = tags.iter().map(String::as_str).collect();
        let accepted_ws = self
            .worker_state
            .accept_worker_websocket(pair.server, &meta.connection_id, &tag_refs)
            .map_err(worker::Error::from)?;
        self.core
            .initialize_accepted_websocket(accepted_ws, meta)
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

// ================================================================================================
// SQLite-backed SignalRCoordinatorDO (multi-shard directory & parallel fan-out)
// ================================================================================================

#[durable_object]
pub struct SignalRCoordinatorDO {
    core: SignalRCoordinatorCore,
}

impl DurableObject for SignalRCoordinatorDO {
    fn new(state: State, env: Env) -> Self {
        let worker_state = Arc::new(WorkerDoState::new(state));
        let shard_client = Arc::new(WorkerShardClient::new(
            env,
            "SIGNALR_HUB",
            Some("SIGNALR_COORDINATOR".to_string()),
        ));
        let core = SignalRCoordinatorCore::new(worker_state, Some(shard_client))
            .expect("initialize SignalRCoordinatorCore");
        Self { core }
    }

    async fn fetch(&self, mut req: Request) -> Result<Response> {
        let url = req.url()?;
        if req.method() == Method::Get && url.path() == "/health" {
            return Response::ok("ok");
        }
        if req.method() == Method::Post && url.path() == "/__reset" {
            self.core.clear_all().map_err(worker::Error::from)?;
            return Response::ok("ok");
        }
        let cmd: CoordinatorCommand = req.json().await?;
        let resp = self
            .core
            .handle_command(cmd)
            .await
            .map_err(worker::Error::from)?;
        Response::from_json(&resp)
    }
}
