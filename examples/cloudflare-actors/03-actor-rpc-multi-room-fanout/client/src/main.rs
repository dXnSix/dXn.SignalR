use std::time::Duration;

use dxn_signalr_client::{CallbackHandler, SignalRClient};
use serde::Deserialize;
use tokio::sync::mpsc;

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct RoomPresenceSummary {
    room_id: String,
    member_count: i64,
    updated_at: String,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct IdentifyResult {
    room_id: String,
    user: String,
    member_count: i64,
    directory: Vec<RoomPresenceSummary>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct GlobalBroadcastResult {
    rooms_reached: i64,
    sockets_delivered: i64,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct WhisperAck {
    target_room: String,
    delivered: i64,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct CrossRoomAnnouncement {
    from_room: String,
    sender: String,
    text: String,
    delivered_at: String,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct RoomWhisper {
    from_room: String,
    target_room: String,
    sender: String,
    text: String,
    sent_at: String,
}

struct ParsedEndpoint {
    secure: bool,
    host: String,
    port: Option<i32>,
}

fn parse_endpoint(raw: &str) -> Result<ParsedEndpoint, String> {
    let trimmed = raw.trim().trim_end_matches('/');
    let (secure, remainder) = if let Some(rest) = trimmed.strip_prefix("https://") {
        (true, rest)
    } else if let Some(rest) = trimmed.strip_prefix("http://") {
        (false, rest)
    } else {
        return Err(format!(
            "SIGNALR_URL must start with http:// or https://, got '{raw}'"
        ));
    };

    let authority = remainder.split('/').next().unwrap_or(remainder);
    let (host, port) = match authority.rsplit_once(':') {
        Some((h, p)) => {
            let parsed_port: i32 = p
                .parse()
                .map_err(|_| format!("invalid port '{p}' in SIGNALR_URL '{raw}'"))?;
            (h.to_string(), Some(parsed_port))
        }
        None => (authority.to_string(), None),
    };

    Ok(ParsedEndpoint { secure, host, port })
}

fn build_room_client(
    endpoint: &ParsedEndpoint,
    room: &str,
) -> Result<SignalRClient, dxn_signalr_client::Error> {
    let secure = endpoint.secure;
    let port = endpoint.port;
    let hub_path = format!("rooms/{room}");
    SignalRClient::new(&endpoint.host, &hub_path, |c| {
        if !secure {
            c.unsecure();
        }
        if let Some(p) = port {
            c.with_port(p);
        }
    })
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let run_once = std::env::args().any(|arg| arg == "--once");
    let base_url = std::env::var("SIGNALR_URL").map_err(|_| {
        "SIGNALR_URL environment variable is required (set automatically by Aspire AppHost)"
    })?;
    let endpoint = parse_endpoint(&base_url)?;

    println!(
        "[client] connecting Alice to {base_url}/rooms/alpha and Bob to {base_url}/rooms/beta ..."
    );

    let mut alice = build_room_client(&endpoint, "alpha")?;
    let mut bob = build_room_client(&endpoint, "beta")?;

    let (alice_ann_tx, mut alice_ann_rx) = mpsc::unbounded_channel::<CrossRoomAnnouncement>();
    let (bob_ann_tx, mut bob_ann_rx) = mpsc::unbounded_channel::<CrossRoomAnnouncement>();
    let (alice_whisper_tx, mut alice_whisper_rx) = mpsc::unbounded_channel::<RoomWhisper>();
    let (bob_whisper_tx, mut bob_whisper_rx) = mpsc::unbounded_channel::<RoomWhisper>();

    let alice_ann_sub = alice.register_typed(
        "GlobalAnnouncement",
        move |_ctx, (ann,): (CrossRoomAnnouncement,)| {
            let _ = alice_ann_tx.send(ann);
        },
    );
    let bob_ann_sub = bob.register_typed(
        "GlobalAnnouncement",
        move |_ctx, (ann,): (CrossRoomAnnouncement,)| {
            let _ = bob_ann_tx.send(ann);
        },
    );
    let alice_whisper_sub =
        alice.register_typed("RoomWhisper", move |_ctx, (whisper,): (RoomWhisper,)| {
            let _ = alice_whisper_tx.send(whisper);
        });
    let bob_whisper_sub =
        bob.register_typed("RoomWhisper", move |_ctx, (whisper,): (RoomWhisper,)| {
            let _ = bob_whisper_tx.send(whisper);
        });

    alice.start().await?;
    bob.start().await?;

    let alice_id: IdentifyResult = alice
        .invoke_with_args("Identify".to_string(), |args| {
            args.argument("alice");
        })
        .await?;
    println!(
        "[alice] identified in room='{}' user='{}' members={} (directory rooms={})",
        alice_id.room_id,
        alice_id.user,
        alice_id.member_count,
        alice_id.directory.len()
    );

    let bob_id: IdentifyResult = bob
        .invoke_with_args("Identify".to_string(), |args| {
            args.argument("bob");
        })
        .await?;
    println!(
        "[bob] identified in room='{}' user='{}' members={} (directory rooms={})",
        bob_id.room_id,
        bob_id.user,
        bob_id.member_count,
        bob_id.directory.len()
    );

    let directory: Vec<RoomPresenceSummary> = alice.invoke("ListDirectory".to_string()).await?;
    let has_alpha = directory
        .iter()
        .any(|r| r.room_id == "alpha" && r.member_count >= 1);
    let has_beta = directory
        .iter()
        .any(|r| r.room_id == "beta" && r.member_count >= 1);
    if !has_alpha || !has_beta {
        return Err(
            format!("expected both 'alpha' and 'beta' in directory, got {directory:?}").into(),
        );
    }
    for entry in &directory {
        println!(
            "[directory] room='{}' members={} updatedAt={}",
            entry.room_id, entry.member_count, entry.updated_at
        );
    }

    // 1. RoomActor("alpha") -> RPC DirectoryActor("global") -> parallel RPC fan-out to alpha & beta.
    let broadcast: GlobalBroadcastResult = alice
        .invoke_with_args("AnnounceGlobally".to_string(), |args| {
            args.argument("Cluster maintenance complete across all rooms");
        })
        .await?;
    assert!(broadcast.rooms_reached >= 2);
    assert!(broadcast.sockets_delivered >= 2);
    println!(
        "[alice] AnnounceGlobally reached {} rooms ({} sockets)",
        broadcast.rooms_reached, broadcast.sockets_delivered
    );

    let alice_ann = tokio::time::timeout(Duration::from_secs(5), alice_ann_rx.recv())
        .await?
        .ok_or("Alice did not receive GlobalAnnouncement")?;
    let bob_ann = tokio::time::timeout(Duration::from_secs(5), bob_ann_rx.recv())
        .await?
        .ok_or("Bob did not receive GlobalAnnouncement")?;

    assert_eq!(alice_ann.from_room, "alpha");
    assert_eq!(bob_ann.from_room, "alpha");
    assert_eq!(bob_ann.sender, "alice");
    println!(
        "[bob] GlobalAnnouncement received from '{}' by '{}' at {}: {}",
        bob_ann.from_room, bob_ann.sender, bob_ann.delivered_at, bob_ann.text
    );

    // 2. Direct peer-to-peer Actor RPC: RoomActor("beta") -> RoomActor.get("alpha").deliverRoomWhisper(...)
    let whisper_ack: WhisperAck = bob
        .invoke_with_args("WhisperRoom".to_string(), |args| {
            args.argument("alpha")
                .argument("Direct Actor.get(\"alpha\") RPC whisper from beta!");
        })
        .await?;
    assert_eq!(whisper_ack.target_room, "alpha");
    assert!(whisper_ack.delivered >= 1);

    let received_whisper = tokio::time::timeout(Duration::from_secs(5), alice_whisper_rx.recv())
        .await?
        .ok_or("Alice did not receive direct RoomWhisper")?;
    assert_eq!(received_whisper.from_room, "beta");
    assert_eq!(received_whisper.target_room, "alpha");
    assert_eq!(received_whisper.sender, "bob");
    println!(
        "[alice] RoomWhisper received from '{}' -> '{}' by '{}' at {}: {}",
        received_whisper.from_room,
        received_whisper.target_room,
        received_whisper.sender,
        received_whisper.sent_at,
        received_whisper.text
    );
    println!("[client] PASS: 03-actor-rpc-multi-room-fanout initial verification succeeded.");

    if !run_once {
        println!(
            "[client] staying connected as live Rust peers: Alice in '/rooms/alpha' & Bob in '/rooms/beta' — open {base_url} to test cross-room RPC! (Ctrl+C to stop)"
        );

        let mut presence_tick = tokio::time::interval(Duration::from_secs(60));
        presence_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let _ = presence_tick.tick().await;

        loop {
            tokio::select! {
                _ = tokio::signal::ctrl_c() => {
                    println!("[client] Ctrl+C received; disconnecting Alice and Bob...");
                    break;
                }
                Some(ann) = bob_ann_rx.recv() => {
                    println!(
                        "[bob/beta] GlobalAnnouncement from '{}' by '{}': {}",
                        ann.from_room, ann.sender, ann.text
                    );
                    if ann.sender != "alice" && ann.sender != "bob" {
                        let ack_text = format!(
                            "Bob (Rust peer in /rooms/beta) received your global broadcast: \"{}\"",
                            ann.text
                        );
                        let _ : Result<WhisperAck, _> = bob
                            .invoke_with_args("WhisperRoom".to_string(), |args| {
                                args.argument(&ann.from_room).argument(&ack_text);
                            })
                            .await;
                    }
                }
                Some(ann) = alice_ann_rx.recv() => {
                    println!(
                        "[alice/alpha] GlobalAnnouncement from '{}' by '{}': {}",
                        ann.from_room, ann.sender, ann.text
                    );
                }
                Some(whisper) = alice_whisper_rx.recv() => {
                    println!(
                        "[alice/alpha] RoomWhisper from '{}' by '{}': {}",
                        whisper.from_room, whisper.sender, whisper.text
                    );
                    if whisper.sender != "alice" && whisper.sender != "bob" {
                        let reply = format!(
                            "Alice (Rust peer in /rooms/alpha) got your direct Actor RPC whisper: \"{}\"",
                            whisper.text
                        );
                        let _ : Result<WhisperAck, _> = alice
                            .invoke_with_args("WhisperRoom".to_string(), |args| {
                                args.argument(&whisper.from_room).argument(&reply);
                            })
                            .await;
                    }
                }
                Some(whisper) = bob_whisper_rx.recv() => {
                    println!(
                        "[bob/beta] RoomWhisper from '{}' by '{}': {}",
                        whisper.from_room, whisper.sender, whisper.text
                    );
                    if whisper.sender != "alice" && whisper.sender != "bob" {
                        let reply = format!(
                            "Bob (Rust peer in /rooms/beta) got your direct Actor RPC whisper: \"{}\"",
                            whisper.text
                        );
                        let _ : Result<WhisperAck, _> = bob
                            .invoke_with_args("WhisperRoom".to_string(), |args| {
                                args.argument(&whisper.from_room).argument(&reply);
                            })
                            .await;
                    }
                }
                _ = presence_tick.tick() => {
                    if let Ok(rooms) = alice.invoke::<Vec<RoomPresenceSummary>>("ListDirectory".to_string()).await {
                        println!("[client] DirectoryActor live snapshot: {} active room(s)", rooms.len());
                    }
                }
            }
        }
    }

    alice_ann_sub.unregister();
    bob_ann_sub.unregister();
    alice_whisper_sub.unregister();
    bob_whisper_sub.unregister();
    alice.disconnect();
    bob.disconnect();

    println!("[client] disconnected cleanly.");
    Ok(())
}
