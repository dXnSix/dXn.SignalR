//! Live `dxn-signalr-client` companion for Example 01 (Single-Shard Cloudflare DO Chat).
//!
//! Connects two clients to the same `SignalRHubDO` shard — one over JSON and one over
//! MessagePack — verifies `OnConnected` notices, RPC (`WhoAmI`, `Echo`), and cross-protocol
//! broadcast fan-out (`SendMessage` -> `ReceiveMessage`), then stays connected participating
//! live with the browser UI until Ctrl+C (pass `--once` to exit after the initial verification).

use std::{env, time::Duration};

use dxn_signalr_client::{CallbackHandler, SignalRClient};
use serde::Deserialize;
use tokio::sync::mpsc;
use url::Url;

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ConnectionInfo {
    connection_id: String,
    shard: String,
    #[serde(default)]
    tags: Vec<String>,
}

fn parse_endpoint() -> (String, Option<i32>, bool) {
    let raw = env::var("SIGNALR_URL")
        .expect("SIGNALR_URL must be provided by Aspire (never hardcode ports)");
    let parsed = Url::parse(&raw).expect("SIGNALR_URL must be a valid URL");
    let secure = parsed.scheme() == "https";
    let host = parsed
        .host_str()
        .expect("SIGNALR_URL must contain a host")
        .to_string();
    let port = parsed.port().map(i32::from);
    (host, port, secure)
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let run_once = env::args().any(|arg| arg == "--once");
    let (host, port, secure) = parse_endpoint();
    println!("[01-single-do-chat] Connecting to {host} (port={port:?}, secure={secure})");

    // 1. JSON client: register callbacks before `start()` so `OnConnected` notices arrive.
    let mut json_client = SignalRClient::new(&host, "hubs/chat", |c| {
        if secure {
            c.secure();
        } else {
            c.unsecure();
        }
        if let Some(p) = port {
            c.with_port(p);
        }
    })?;

    let (notice_tx, mut notice_rx) = mpsc::unbounded_channel::<String>();
    let on_notice = json_client.register_typed("SystemNotice", move |_ctx, (msg,): (String,)| {
        let _ = notice_tx.send(msg);
    });

    let (json_msg_tx, mut json_msg_rx) = mpsc::unbounded_channel::<(String, String, String)>();
    let on_json_msg = json_client.register_typed(
        "ReceiveMessage",
        move |_ctx, (user, text, cid): (String, String, String)| {
            let _ = json_msg_tx.send((user, text, cid));
        },
    );

    json_client.start().await?;
    let notice = tokio::time::timeout(Duration::from_secs(5), notice_rx.recv())
        .await?
        .ok_or("missing SystemNotice from OnConnected")?;
    println!("[JSON client] SystemNotice: {notice}");

    // 2. MessagePack client on the exact same Durable Object shard.
    let mut mp_client = SignalRClient::new(&host, "hubs/chat", |c| {
        if secure {
            c.secure();
        } else {
            c.unsecure();
        }
        if let Some(p) = port {
            c.with_port(p);
        }
        c.with_messagepack_protocol();
    })?;

    let (mp_msg_tx, mut mp_msg_rx) = mpsc::unbounded_channel::<(String, String, String)>();
    let on_mp_msg = mp_client.register_typed(
        "ReceiveMessage",
        move |_ctx, (user, text, cid): (String, String, String)| {
            let _ = mp_msg_tx.send((user, text, cid));
        },
    );

    mp_client.start().await?;

    // 3. Verify RPC calls on both protocols.
    let json_info: ConnectionInfo = json_client.invoke("WhoAmI".to_string()).await?;
    let mp_info: ConnectionInfo = mp_client.invoke("WhoAmI".to_string()).await?;
    println!(
        "[JSON client] WhoAmI -> cid={}, shard={}, tags={:?}",
        json_info.connection_id, json_info.shard, json_info.tags
    );
    println!(
        "[MsgPack client] WhoAmI -> cid={}, shard={}, tags={:?}",
        mp_info.connection_id, mp_info.shard, mp_info.tags
    );

    let echoed: String = mp_client
        .invoke_with_args("Echo".to_string(), |a| {
            a.argument("hello-cloudflare-do");
        })
        .await?;
    assert_eq!(echoed, "hello-cloudflare-do");
    println!("[MsgPack client] Echo -> {echoed}");

    // 4. Cross-protocol broadcast: JSON sender -> JSON + MessagePack receivers.
    json_client
        .send_with_args("SendMessage".to_string(), |a| {
            a.argument("alice-json")
                .argument("Hello from JSON over WebSocket hibernation!");
        })
        .await?;

    let (u1, t1, _) = tokio::time::timeout(Duration::from_secs(5), json_msg_rx.recv())
        .await?
        .ok_or("JSON client did not receive broadcast")?;
    let (u2, t2, _) = tokio::time::timeout(Duration::from_secs(5), mp_msg_rx.recv())
        .await?
        .ok_or("MessagePack client did not receive broadcast")?;
    println!("[JSON client] Received broadcast: {u1}: {t1}");
    println!("[MsgPack client] Received broadcast: {u2}: {t2}");

    // 5. Reverse cross-protocol broadcast: MessagePack sender -> JSON receiver.
    mp_client
        .send_with_args("SendMessage".to_string(), |a| {
            a.argument("bob-msgpack")
                .argument("Hello back from MessagePack!");
        })
        .await?;

    let (u3, t3, _) = tokio::time::timeout(Duration::from_secs(5), json_msg_rx.recv())
        .await?
        .ok_or("JSON client did not receive MessagePack broadcast")?;
    println!("[JSON client] Received MessagePack broadcast: {u3}: {t3}");

    if !run_once {
        println!(
            "[01-single-do-chat] Verification passed — staying connected live with browser UI (Ctrl+C to stop)."
        );
        let mut heartbeat = tokio::time::interval(Duration::from_secs(25));
        heartbeat.tick().await;
        let mut tick_count: u64 = 0;

        loop {
            tokio::select! {
                _ = tokio::signal::ctrl_c() => {
                    println!("[01-single-do-chat] Shutting down live companion...");
                    break;
                }
                _ = heartbeat.tick() => {
                    tick_count += 1;
                    let (sender, msg) = if tick_count % 2 == 1 {
                        ("alice-json", format!("Live JSON heartbeat #{tick_count} from Rust client"))
                    } else {
                        ("bob-msgpack", format!("Live MessagePack heartbeat #{tick_count} from Rust client"))
                    };
                    let send_res = if tick_count % 2 == 1 {
                        json_client
                            .send_with_args("SendMessage".to_string(), |a| {
                                a.argument(sender).argument(&msg);
                            })
                            .await
                    } else {
                        mp_client
                            .send_with_args("SendMessage".to_string(), |a| {
                                a.argument(sender).argument(&msg);
                            })
                            .await
                    };
                    if let Err(err) = send_res {
                        eprintln!("[01-single-do-chat] Heartbeat send error: {err}");
                    }
                }
                Some((user, text, cid)) = json_msg_rx.recv() => {
                    println!("[Live JSON rx] {user} ({cid}): {text}");
                    if user != "alice-json" && user != "bob-msgpack" {
                        let reply = format!("Echoing '{text}' back from Rust MessagePack client (cid={})", mp_info.connection_id);
                        let _ = mp_client
                            .send_with_args("SendMessage".to_string(), |a| {
                                a.argument("bob-msgpack").argument(&reply);
                            })
                            .await;
                    }
                }
                Some((user, text, cid)) = mp_msg_rx.recv() => {
                    println!("[Live MsgPack rx] {user} ({cid}): {text}");
                }
            }
        }
    }

    on_notice.unregister();
    on_json_msg.unregister();
    on_mp_msg.unregister();
    json_client.disconnect();
    mp_client.disconnect();
    println!("[01-single-do-chat] Demo completed successfully.");
    Ok(())
}
