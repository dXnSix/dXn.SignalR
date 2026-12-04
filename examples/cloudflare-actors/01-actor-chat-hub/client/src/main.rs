use std::time::Duration;

use dxn_signalr_client::{CallbackHandler, SignalRClient};
use serde::Deserialize;
use tokio::sync::mpsc;

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ChatRecord {
    id: i64,
    room: String,
    sender: String,
    body: String,
    sent_at: String,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ChatStats {
    actor_name: String,
    total_messages: i64,
    total_connections: i64,
    active_sockets: i64,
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

fn build_client(endpoint: &ParsedEndpoint) -> Result<SignalRClient, dxn_signalr_client::Error> {
    let secure = endpoint.secure;
    let port = endpoint.port;
    SignalRClient::new(&endpoint.host, "chat", |c| {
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

    println!("[client] connecting Alice and Bob to {base_url}/chat ...");

    let mut alice = build_client(&endpoint)?;
    let mut bob = build_client(&endpoint)?;

    let (alice_msg_tx, mut alice_msg_rx) = mpsc::unbounded_channel::<ChatRecord>();
    let (bob_msg_tx, mut bob_msg_rx) = mpsc::unbounded_channel::<ChatRecord>();
    let (bob_join_tx, mut bob_join_rx) = mpsc::unbounded_channel::<(String, String)>();

    let alice_sub = alice.register_typed("ReceiveMessage", move |_ctx, (msg,): (ChatRecord,)| {
        let _ = alice_msg_tx.send(msg);
    });
    let bob_sub = bob.register_typed("ReceiveMessage", move |_ctx, (msg,): (ChatRecord,)| {
        let _ = bob_msg_tx.send(msg);
    });
    let bob_join_sub =
        bob.register_typed("UserJoined", move |_ctx, (room, user): (String, String)| {
            let _ = bob_join_tx.send((room, user));
        });

    alice.start().await?;
    bob.start().await?;
    println!("[client] SignalR WebSocket handshake complete for Alice and Bob");

    let echoed: String = alice
        .invoke_with_args("Echo".to_string(), |args| {
            args.argument("hello-cloudflare-actors");
        })
        .await?;
    assert_eq!(echoed, "hello-cloudflare-actors");
    println!("[client] Echo verified -> '{echoed}'");

    let bob_history: Vec<ChatRecord> = bob
        .invoke_with_args("JoinRoom".to_string(), |args| {
            args.argument("general").argument("bob");
        })
        .await?;
    println!(
        "[client] Bob joined room 'general' (history count: {})",
        bob_history.len()
    );

    let alice_history: Vec<ChatRecord> = alice
        .invoke_with_args("JoinRoom".to_string(), |args| {
            args.argument("general").argument("alice");
        })
        .await?;
    println!(
        "[client] Alice joined room 'general' (history count: {})",
        alice_history.len()
    );

    // Wait for Bob to observe Alice joining the room.
    let mut observed_alice_join = false;
    let join_deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while tokio::time::Instant::now() < join_deadline {
        if let Ok(Some((room, user))) =
            tokio::time::timeout(Duration::from_secs(2), bob_join_rx.recv()).await
        {
            println!("[bob] UserJoined -> room='{room}', user='{user}'");
            if room == "general" && user == "alice" {
                observed_alice_join = true;
                break;
            }
        }
    }
    if !observed_alice_join {
        return Err("Bob did not receive UserJoined for Alice".into());
    }

    let sent_record: ChatRecord = alice
        .invoke_with_args("SendToRoom".to_string(), |args| {
            args.argument("general")
                .argument("alice")
                .argument("Hello from Rust dxn-signalr-client over @cloudflare/actors!");
        })
        .await?;
    println!(
        "[alice] SendToRoom persisted id={} at {}",
        sent_record.id, sent_record.sent_at
    );

    let alice_received = tokio::time::timeout(Duration::from_secs(5), alice_msg_rx.recv())
        .await?
        .ok_or("Alice did not receive broadcasted ReceiveMessage")?;
    let bob_received = tokio::time::timeout(Duration::from_secs(5), bob_msg_rx.recv())
        .await?
        .ok_or("Bob did not receive broadcasted ReceiveMessage")?;

    assert_eq!(alice_received.body, sent_record.body);
    assert_eq!(bob_received.body, sent_record.body);
    assert_eq!(bob_received.sender, "alice");
    assert_eq!(bob_received.room, "general");
    println!(
        "[bob] ReceiveMessage verified -> id={}, room='{}', sender='{}', body='{}'",
        bob_received.id, bob_received.room, bob_received.sender, bob_received.body
    );

    let stats: ChatStats = alice.invoke("GetStats".to_string()).await?;
    assert!(stats.total_messages >= 1);
    assert!(stats.total_connections >= 2);
    println!(
        "[client] @Persist stats verified -> actor='{}', totalMessages={}, totalConnections={}, activeSockets={}",
        stats.actor_name, stats.total_messages, stats.total_connections, stats.active_sockets
    );
    println!("[client] PASS: 01-actor-chat-hub initial verification succeeded.");

    if !run_once {
        println!(
            "[client] staying connected as live Rust peers ('alice' & 'bob') in room 'general' — open {base_url} in your browser to chat! (Ctrl+C to stop)"
        );

        let mut heartbeat = tokio::time::interval(Duration::from_secs(45));
        heartbeat.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let _ = heartbeat.tick().await;

        loop {
            tokio::select! {
                _ = tokio::signal::ctrl_c() => {
                    println!("[client] Ctrl+C received; disconnecting Rust peers...");
                    break;
                }
                Some((room, user)) = bob_join_rx.recv() => {
                    if user != "alice" && user != "bob" {
                        println!("[rust-peer] '{user}' joined room '{room}' -> greeting from Alice");
                        let greeting = format!(
                            "Welcome {user}! I'm Alice (live Rust dxn-signalr-client peer). Send a message or type 'stats' to query @Persist counters."
                        );
                        let _ : Result<ChatRecord, _> = alice
                            .invoke_with_args("SendToRoom".to_string(), |args| {
                                args.argument(&room).argument("alice").argument(&greeting);
                            })
                            .await;
                    }
                }
                Some(msg) = bob_msg_rx.recv() => {
                    if msg.sender != "alice" && msg.sender != "bob" {
                        println!(
                            "[rust-peer] received from '{}' in '{}': {}",
                            msg.sender, msg.room, msg.body
                        );
                        let lower = msg.body.to_ascii_lowercase();
                        let reply = if lower.contains("stats") {
                            match bob.invoke::<ChatStats>("GetStats".to_string()).await {
                                Ok(s) => format!(
                                    "@Persist snapshot from Rust peer Bob -> messages={}, connections={}, activeSockets={} (actor='{}')",
                                    s.total_messages, s.total_connections, s.active_sockets, s.actor_name
                                ),
                                Err(err) => format!("Bob failed to read stats: {err}"),
                            }
                        } else if lower.contains("echo") {
                            match alice
                                .invoke_with_args::<String, _>("Echo".to_string(), |args| {
                                    args.argument(&msg.body);
                                })
                                .await
                            {
                                Ok(echo) => format!("Alice verified Echo RPC -> \"{echo}\""),
                                Err(err) => format!("Alice Echo RPC error: {err}"),
                            }
                        } else {
                            format!(
                                "Bob (Rust dxn-signalr-client) received #{}: \"{}\"",
                                msg.id, msg.body
                            )
                        };
                        let _ : Result<ChatRecord, _> = bob
                            .invoke_with_args("SendToRoom".to_string(), |args| {
                                args.argument(&msg.room).argument("bob").argument(&reply);
                            })
                            .await;
                    }
                }
                Some(_) = alice_msg_rx.recv() => {
                    // Drain Alice's broadcast queue while Bob handles interactive replies.
                }
                _ = heartbeat.tick() => {
                    if let Ok(s) = alice.invoke::<ChatStats>("GetStats".to_string()).await {
                        println!(
                            "[client] live heartbeat -> actor='{}', totalMessages={}, totalConnections={}, activeSockets={}",
                            s.actor_name, s.total_messages, s.total_connections, s.active_sockets
                        );
                    }
                }
            }
        }
    }

    alice_sub.unregister();
    bob_sub.unregister();
    bob_join_sub.unregister();
    alice.disconnect();
    bob.disconnect();

    println!("[client] disconnected cleanly.");
    Ok(())
}
