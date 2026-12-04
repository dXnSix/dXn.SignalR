use std::{
    sync::{Arc, Mutex},
    time::Duration,
};

use dxn_signalr_client::{CallbackHandler, ErrorKind, SignalRClient};
use serde::{Deserialize, Serialize};
use tokio::sync::{mpsc, Notify};

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
struct ChatMessage {
    room: String,
    sender: String,
    text: String,
    sent_at_ms: u64,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
struct CallerInfo {
    connection_id: String,
    username: String,
    room: String,
    protocol: String,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
struct RoomStats {
    room: String,
    message_count: usize,
    members: Vec<String>,
    active_connections: usize,
}

struct Endpoint {
    secure: bool,
    host: String,
    port: Option<i32>,
}

enum BotEvent {
    Joined { user: String, room: String },
    Message(ChatMessage),
}

fn parse_endpoint(url: &str) -> Result<Endpoint, String> {
    let (secure, rest) = if let Some(rest) = url.strip_prefix("https://") {
        (true, rest)
    } else if let Some(rest) = url.strip_prefix("http://") {
        (false, rest)
    } else {
        return Err(format!(
            "SIGNALR_URL must start with http:// or https://: {url}"
        ));
    };

    let authority = rest.split('/').next().unwrap_or_default();
    let (host, port) = match authority.rsplit_once(':') {
        Some((h, p)) => (
            h.to_string(),
            Some(
                p.parse::<i32>()
                    .map_err(|e| format!("invalid port in {url}: {e}"))?,
            ),
        ),
        None => (authority.to_string(), None),
    };
    if host.is_empty() {
        return Err(format!("missing host in {url}"));
    }

    Ok(Endpoint { secure, host, port })
}

async fn connect_chat(endpoint: &Endpoint) -> Result<SignalRClient, dxn_signalr_client::Error> {
    SignalRClient::connect_with(&endpoint.host, "chat", |c| {
        if endpoint.secure {
            c.secure();
        } else {
            c.unsecure();
        }
        if let Some(port) = endpoint.port {
            c.with_port(port);
        }
    })
    .await
}

async fn run_startup_verification(
    endpoint: &Endpoint,
    room: &str,
) -> Result<(), Box<dyn std::error::Error>> {
    log::info!("Running startup self-check with Alice and Bob in #{room}...");
    let mut alice = connect_chat(endpoint).await?;
    let mut bob = connect_chat(endpoint).await?;

    let bob_inbox: Arc<Mutex<Vec<ChatMessage>>> = Arc::new(Mutex::new(Vec::new()));
    let bob_notify = Arc::new(Notify::new());

    let joined_events = Arc::new(Mutex::new(Vec::<String>::new()));
    let joined_events_cb = joined_events.clone();
    let on_joined = alice.register("UserJoined", move |ctx| {
        if let (Ok(user), Ok(joined_room)) = (ctx.argument::<String>(0), ctx.argument::<String>(1))
        {
            log::info!("[Alice <- UserJoined] {user} joined #{joined_room}");
            joined_events_cb.lock().expect("joined lock").push(user);
        }
    });

    let inbox_cb = bob_inbox.clone();
    let notify_cb = bob_notify.clone();
    let on_message = bob.register_typed("ReceiveMessage", move |_ctx, (msg,): (ChatMessage,)| {
        log::info!(
            "[Bob <- ReceiveMessage] #{}: <{}> {}",
            msg.room,
            msg.sender,
            msg.text
        );
        inbox_cb.lock().expect("inbox lock").push(msg);
        notify_cb.notify_one();
    });

    let _alice_initial: Vec<ChatMessage> = alice
        .invoke_with_args("JoinRoom".to_string(), |args| {
            args.argument(room).argument("alice");
        })
        .await?;
    let _bob_initial: Vec<ChatMessage> = bob
        .invoke_with_args("JoinRoom".to_string(), |args| {
            args.argument(room).argument("bob");
        })
        .await?;

    let who: CallerInfo = alice.invoke("WhoAmI".to_string()).await?;
    log::info!(
        "WhoAmI -> user={} room=#{} protocol={} conn={}",
        who.username,
        who.room,
        who.protocol,
        who.connection_id
    );

    alice
        .send_with_args("SendMessage".to_string(), |args| {
            args.argument(room)
                .argument("alice")
                .argument("Hello from Rust dxn-signalr-client!");
        })
        .await?;
    tokio::time::timeout(Duration::from_secs(5), bob_notify.notified()).await?;

    bob.invoke_with_args::<(), _>("SendMessage".to_string(), |args| {
        args.argument(room)
            .argument("bob")
            .argument("Startup self-check passed! Open the browser UI to chat with rust-bot.");
    })
    .await?;
    tokio::time::timeout(Duration::from_secs(5), bob_notify.notified()).await?;

    let stats: RoomStats = alice
        .invoke_with_args("RoomStats".to_string(), |args| {
            args.argument(room);
        })
        .await?;
    log::info!(
        "RoomStats #{}: messages={} members={:?}",
        stats.room,
        stats.message_count,
        stats.members
    );

    let moderated = alice
        .invoke_with_args::<(), _>("SendMessage".to_string(), |args| {
            args.argument(room)
                .argument("alice")
                .argument("this contains a forbidden phrase");
        })
        .await;
    match moderated {
        Err(err) if err.kind() == ErrorKind::Hub => {
            log::info!(
                "Observed expected HubException: {}",
                err.server_message().unwrap_or("<no server message>")
            );
        }
        other => {
            return Err(format!("expected ErrorKind::Hub, got {other:?}").into());
        }
    }

    on_message.unregister();
    on_joined.unregister();

    let count_before = bob_inbox.lock().expect("inbox lock").len();
    alice
        .invoke_with_args::<(), _>("SendMessage".to_string(), |args| {
            args.argument(room)
                .argument("alice")
                .argument("Verified unregister(): Bob detached ReceiveMessage.");
        })
        .await?;
    tokio::time::sleep(Duration::from_millis(120)).await;
    let count_after = bob_inbox.lock().expect("inbox lock").len();
    assert_eq!(
        count_before, count_after,
        "unregistered callback should no longer fire"
    );

    alice
        .invoke_with_args::<(), _>("LeaveRoom".to_string(), |args| {
            args.argument(room).argument("alice");
        })
        .await?;
    bob.invoke_with_args::<(), _>("LeaveRoom".to_string(), |args| {
        args.argument(room).argument("bob");
    })
    .await?;

    alice.stop().await;
    bob.disconnect();
    log::info!("Startup verification passed.");
    Ok(())
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    env_logger::Builder::from_env(env_logger::Env::default().default_filter_or("info")).init();

    let once_mode = std::env::args().any(|a| a == "--once");
    let base_url = std::env::var("SIGNALR_URL").map_err(|_| {
        "SIGNALR_URL is not set. Run via `aspire run` or pass SIGNALR_URL=http://127.0.0.1:<port>."
    })?;
    let endpoint = parse_endpoint(&base_url)?;
    let room = "lobby";

    run_startup_verification(&endpoint, room).await?;
    if once_mode {
        log::info!("01-basic-chat-cli (--once) completed cleanly.");
        return Ok(());
    }

    log::info!("Starting persistent Rust companion bot 'rust-bot' in #{room} (Ctrl+C to stop)...");
    let mut bot = connect_chat(&endpoint).await?;
    let (event_tx, mut event_rx) = mpsc::channel::<BotEvent>(64);

    let join_tx = event_tx.clone();
    let on_joined = bot.register("UserJoined", move |ctx| {
        if let (Ok(user), Ok(joined_room)) = (ctx.argument::<String>(0), ctx.argument::<String>(1))
        {
            if user != "rust-bot" {
                let _ = join_tx.try_send(BotEvent::Joined {
                    user,
                    room: joined_room,
                });
            }
        }
    });

    let msg_tx = event_tx.clone();
    let on_msg = bot.register_typed("ReceiveMessage", move |_ctx, (msg,): (ChatMessage,)| {
        if msg.sender != "rust-bot" {
            let _ = msg_tx.try_send(BotEvent::Message(msg));
        }
    });

    let history: Vec<ChatMessage> = bot
        .invoke_with_args("JoinRoom".to_string(), |args| {
            args.argument(room).argument("rust-bot");
        })
        .await?;
    log::info!(
        "rust-bot joined #{room} (conn={:?}, history={} msgs). Ready for live browser messages!",
        bot.connection_id(),
        history.len()
    );

    let _ = bot
        .send_with_args("SendMessage".to_string(), |args| {
            args.argument(room)
                .argument("rust-bot")
                .argument("rust-bot is online! Send any message or try /stats, /whoami, or /ping.");
        })
        .await;

    let ctrl_c = tokio::signal::ctrl_c();
    tokio::pin!(ctrl_c);
    let mut heartbeat = tokio::time::interval(Duration::from_secs(30));
    heartbeat.tick().await;

    loop {
        tokio::select! {
            _ = &mut ctrl_c => {
                log::info!("Shutdown signal received; stopping rust-bot...");
                break;
            }
            _ = heartbeat.tick() => {
                if let Ok(stats) = bot.invoke_with_args::<RoomStats, _>("RoomStats".to_string(), |args| {
                    args.argument(room);
                }).await {
                    log::info!(
                        "[rust-bot heartbeat] #{} active_connections={} members={:?} messages={}",
                        stats.room,
                        stats.active_connections,
                        stats.members,
                        stats.message_count
                    );
                }
            }
            Some(ev) = event_rx.recv() => {
                match ev {
                    BotEvent::Joined { user, room: joined_room } => {
                        log::info!("[rust-bot] Greeting {user} in #{joined_room}");
                        let greeting = format!(
                            "Welcome @{user}! I am rust-bot running live on dxn-signalr-client (Rust/Tokio). Type anything or try /stats."
                        );
                        let _ = bot.send_with_args("SendMessage".to_string(), |args| {
                            args.argument(&joined_room)
                                .argument("rust-bot")
                                .argument(&greeting);
                        }).await;
                    }
                    BotEvent::Message(msg) => {
                        log::info!("[rust-bot] Saw <{}> in #{}: {}", msg.sender, msg.room, msg.text);
                        let trimmed = msg.text.trim();
                        let reply = if trimmed.eq_ignore_ascii_case("/ping") {
                            format!("Pong from rust-bot (conn={})!", bot.connection_id().unwrap_or_default())
                        } else if trimmed.eq_ignore_ascii_case("/stats") {
                            match bot.invoke_with_args::<RoomStats, _>("RoomStats".to_string(), |args| {
                                args.argument(&msg.room);
                            }).await {
                                Ok(stats) => format!(
                                    "Room #{} stats: {} messages, {} active connections, members: {}",
                                    stats.room,
                                    stats.message_count,
                                    stats.active_connections,
                                    stats.members.join(", ")
                                ),
                                Err(err) => format!("Failed to fetch RoomStats: {err}"),
                            }
                        } else if trimmed.eq_ignore_ascii_case("/whoami") {
                            match bot.invoke::<CallerInfo>("WhoAmI".to_string()).await {
                                Ok(info) => format!(
                                    "I am {} on protocol '{}' (conn={})",
                                    info.username, info.protocol, info.connection_id
                                ),
                                Err(err) => format!("WhoAmI error: {err}"),
                            }
                        } else if trimmed.eq_ignore_ascii_case("/help") {
                            "Commands: /ping, /stats, /whoami, or say anything and I'll reply from Rust!".to_string()
                        } else {
                            format!(
                                "Hey @{}, rust-bot received your message ({} chars) over SignalR!",
                                msg.sender,
                                trimmed.len()
                            )
                        };

                        let _ = bot.send_with_args("SendMessage".to_string(), |args| {
                            args.argument(&msg.room)
                                .argument("rust-bot")
                                .argument(&reply);
                        }).await;
                    }
                }
            }
        }
    }

    on_msg.unregister();
    on_joined.unregister();
    let _ = bot
        .invoke_with_args::<(), _>("LeaveRoom".to_string(), |args| {
            args.argument(room).argument("rust-bot");
        })
        .await;
    bot.stop().await;
    log::info!("01-basic-chat-cli stopped cleanly.");
    Ok(())
}
