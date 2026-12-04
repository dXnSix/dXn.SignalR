//! Live `dxn-signalr-client` companion for Example 02 (Room-Sharded Collaborative Workspace).
//!
//! Connects Alice & Bob to `/hubs/rooms/design` and Carol to `/hubs/rooms/engineering`, proves
//! strict room DO isolation, SQLite `signalr_groups` sub-channels, and transparent SQLite
//! `signalr_connection_items` spill when per-connection `Items` exceed the attachment threshold,
//! then stays connected live across both room Durable Objects until Ctrl+C (pass `--once` to exit
//! after verification).

use std::{env, time::Duration};

use dxn_signalr_client::{CallbackHandler, SignalRClient};
use serde::Deserialize;
use tokio::sync::mpsc;
use url::Url;

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct DraftSaved {
    key: String,
    bytes: usize,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct StorageInspection {
    room_shard: String,
    connection_id: String,
    joined_channels: Vec<String>,
    spilled_item_keys: Vec<String>,
    in_memory_item_count: usize,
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

async fn connect_room(
    host: &str,
    port: Option<i32>,
    secure: bool,
    room: &str,
) -> Result<SignalRClient, dxn_signalr_client::Error> {
    let hub = format!("hubs/rooms/{room}");
    SignalRClient::connect_with(host, &hub, |c| {
        if secure {
            c.secure();
        } else {
            c.unsecure();
        }
        if let Some(p) = port {
            c.with_port(p);
        }
    })
    .await
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let run_once = env::args().any(|arg| arg == "--once");
    let (host, port, secure) = parse_endpoint();
    println!("[02-room-sharded-collab] Connecting rooms to {host} (port={port:?})");

    let mut alice = connect_room(&host, port, secure, "design").await?;
    let mut bob = connect_room(&host, port, secure, "design").await?;
    let mut carol = connect_room(&host, port, secure, "engineering").await?;

    let (bob_tx, mut bob_rx) = mpsc::unbounded_channel::<(String, String, String)>();
    let on_bob = bob.register_typed(
        "ChannelUpdate",
        move |_ctx, (channel, author, update): (String, String, String)| {
            let _ = bob_tx.send((channel, author, update));
        },
    );

    let (carol_tx, mut carol_rx) = mpsc::unbounded_channel::<(String, String, String)>();
    let on_carol = carol.register_typed(
        "ChannelUpdate",
        move |_ctx, (channel, author, update): (String, String, String)| {
            let _ = carol_tx.send((channel, author, update));
        },
    );

    let alice_room: String = alice.invoke("RoomInfo".to_string()).await?;
    let carol_room: String = carol.invoke("RoomInfo".to_string()).await?;
    println!("[RoomInfo] Alice shard='{alice_room}', Carol shard='{carol_room}'");
    assert_eq!(alice_room, "design");
    assert_eq!(carol_room, "engineering");

    // 1. SQLite `signalr_groups` sub-channels inside each room DO.
    alice
        .invoke_with_args::<(), _>("JoinChannel".to_string(), |a| {
            a.argument("whiteboard");
        })
        .await?;
    bob.invoke_with_args::<(), _>("JoinChannel".to_string(), |a| {
        a.argument("whiteboard");
    })
    .await?;
    carol
        .invoke_with_args::<(), _>("JoinChannel".to_string(), |a| {
            a.argument("whiteboard");
        })
        .await?;

    alice
        .send_with_args("PublishToChannel".to_string(), |a| {
            a.argument("whiteboard")
                .argument("alice")
                .argument("Updated wireframe v2");
        })
        .await?;

    let (ch, author, upd) = tokio::time::timeout(Duration::from_secs(5), bob_rx.recv())
        .await?
        .ok_or("Bob in room 'design' did not receive whiteboard update")?;
    println!("[Room 'design' / Bob] Received ({ch}) from {author}: {upd}");

    // Carol is in room 'engineering' (different DO shard) and must NOT receive 'design' traffic.
    assert!(
        tokio::time::timeout(Duration::from_millis(350), carol_rx.recv())
            .await
            .is_err(),
        "Carol in 'engineering' must be isolated from 'design'"
    );
    println!("[Room 'engineering' / Carol] Verified strict DO shard isolation.");

    // 2. Small `Context.Items` stay inline inside the WebSocket attachment (zero SQLite spill).
    let small: DraftSaved = alice
        .invoke_with_args("SaveDraft".to_string(), |a| {
            a.argument("sticky-note").argument("short inline note");
        })
        .await?;
    let before_spill: StorageInspection = alice.invoke("InspectStorage".to_string()).await?;
    println!(
        "[Inline attachment] Room '{}' saved '{}' ({} B) -> spilled_keys={:?}, groups={:?}",
        before_spill.room_shard,
        small.key,
        small.bytes,
        before_spill.spilled_item_keys,
        before_spill.joined_channels
    );
    assert!(before_spill.spilled_item_keys.is_empty());

    // 3. Large `Context.Items` (> 2 KiB demo threshold / 16 KiB Cloudflare ceiling) spill to SQLite.
    let large_payload = "design-doc-block-".repeat(250);
    let large: DraftSaved = alice
        .invoke_with_args("SaveDraft".to_string(), |a| {
            a.argument("architecture-spec").argument(&large_payload);
        })
        .await?;
    let after_spill: StorageInspection = alice.invoke("InspectStorage".to_string()).await?;
    println!(
        "[SQLite spill] Saved '{}' ({} B) -> cid={}, spilled_keys={:?}, total_items={}",
        large.key,
        large.bytes,
        after_spill.connection_id,
        after_spill.spilled_item_keys,
        after_spill.in_memory_item_count
    );
    assert!(
        after_spill
            .spilled_item_keys
            .iter()
            .any(|k| k == "architecture-spec"),
        "expected architecture-spec to spill into SQLite signalr_connection_items"
    );

    let reloaded: Option<String> = alice
        .invoke_with_args("LoadDraft".to_string(), |a| {
            a.argument("architecture-spec");
        })
        .await?;
    assert_eq!(reloaded.as_deref(), Some(large_payload.as_str()));
    println!(
        "[SQLite spill] Transparently rehydrated {} B draft from SQLite.",
        large_payload.len()
    );

    if !run_once {
        println!(
            "[02-room-sharded-collab] Verification passed — staying connected live in rooms 'design' & 'engineering' (Ctrl+C to stop)."
        );
        let mut tick = tokio::time::interval(Duration::from_secs(30));
        tick.tick().await;
        let mut seq: u64 = 0;

        loop {
            tokio::select! {
                _ = tokio::signal::ctrl_c() => {
                    println!("[02-room-sharded-collab] Shutting down live companion...");
                    break;
                }
                _ = tick.tick() => {
                    seq += 1;
                    if seq % 2 == 1 {
                        let _ = alice
                            .send_with_args("PublishToChannel".to_string(), |a| {
                                a.argument("whiteboard")
                                    .argument("alice-rust")
                                    .argument(format!("Design room pulse #{seq} (isolated in DO 'design')"));
                            })
                            .await;
                    } else {
                        let _ = carol
                            .send_with_args("PublishToChannel".to_string(), |a| {
                                a.argument("whiteboard")
                                    .argument("carol-rust")
                                    .argument(format!("Engineering room pulse #{seq} (isolated in DO 'engineering')"));
                            })
                            .await;
                    }
                }
                Some((channel, author, update)) = bob_rx.recv() => {
                    println!("[Room 'design' / Bob rx] #{channel} <{author}>: {update}");
                    if author != "alice" && author != "alice-rust" && author != "bob-rust" {
                        let _ = bob
                            .send_with_args("PublishToChannel".to_string(), |a| {
                                a.argument(&channel)
                                    .argument("bob-rust")
                                    .argument(format!("Ack in DO 'design' #{channel}: received '{update}'"));
                            })
                            .await;
                    }
                }
                Some((channel, author, update)) = carol_rx.recv() => {
                    println!("[Room 'engineering' / Carol rx] #{channel} <{author}>: {update}");
                    if author != "carol" && author != "carol-rust" {
                        let _ = carol
                            .send_with_args("PublishToChannel".to_string(), |a| {
                                a.argument(&channel)
                                    .argument("carol-rust")
                                    .argument(format!("Ack in DO 'engineering' #{channel}: received '{update}'"));
                            })
                            .await;
                    }
                }
            }
        }
    }

    on_bob.unregister();
    on_carol.unregister();
    alice.disconnect();
    bob.disconnect();
    carol.disconnect();
    println!("[02-room-sharded-collab] Demo completed successfully.");
    Ok(())
}
