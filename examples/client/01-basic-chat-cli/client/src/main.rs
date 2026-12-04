use std::{
    sync::{Arc, Mutex},
    time::Duration,
};

use dxn_signalr_client::{CallbackHandler, ErrorKind, SignalRClient};
use serde::{Deserialize, Serialize};
use tokio::sync::Notify;

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
struct ChatMessage {
    room: String,
    sender: String,
    text: String,
    sent_at_ms: u64,
}

struct Endpoint {
    secure: bool,
    host: String,
    port: Option<i32>,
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

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    env_logger::Builder::from_env(env_logger::Env::default().default_filter_or("info")).init();

    let base_url = std::env::var("SIGNALR_URL").map_err(|_| {
        "SIGNALR_URL is not set. Run via `aspire run` or pass SIGNALR_URL=http://127.0.0.1:<port>."
    })?;
    let endpoint = parse_endpoint(&base_url)?;
    let room = "lobby";

    log::info!("Connecting Alice and Bob to {base_url}/chat");
    let mut alice = connect_chat(&endpoint).await?;
    let mut bob = connect_chat(&endpoint).await?;

    let bob_inbox: Arc<Mutex<Vec<ChatMessage>>> = Arc::new(Mutex::new(Vec::new()));
    let bob_notify = Arc::new(Notify::new());

    // Register a low-level callback via `register` (manual argument decoding).
    let joined_events = Arc::new(Mutex::new(Vec::<String>::new()));
    let joined_events_cb = joined_events.clone();
    let on_joined = alice.register("UserJoined", move |ctx| {
        if let (Ok(user), Ok(joined_room)) = (ctx.argument::<String>(0), ctx.argument::<String>(1))
        {
            log::info!("[Alice <- UserJoined] {user} joined #{joined_room}");
            joined_events_cb.lock().expect("joined lock").push(user);
        }
    });

    // Register a typed callback via `register_typed` on Bob's connection.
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

    // 1. Both users join the room with `invoke_with_args`.
    let alice_initial: Vec<ChatMessage> = alice
        .invoke_with_args("JoinRoom".to_string(), |args| {
            args.argument(room).argument("alice");
        })
        .await?;
    log::info!(
        "Alice joined #{room} (prior history: {} messages)",
        alice_initial.len()
    );

    let bob_initial: Vec<ChatMessage> = bob
        .invoke_with_args("JoinRoom".to_string(), |args| {
            args.argument(room).argument("bob");
        })
        .await?;
    log::info!(
        "Bob joined #{room} (prior history: {} messages)",
        bob_initial.len()
    );

    // 2. Alice sends a fire-and-forget message with `send_with_args`.
    alice
        .send_with_args("SendMessage".to_string(), |args| {
            args.argument(room)
                .argument("alice")
                .argument("Hello from Rust SignalR!");
        })
        .await?;

    // Wait for Bob to receive Alice's broadcast.
    tokio::time::timeout(Duration::from_secs(5), bob_notify.notified()).await?;

    // 3. Demonstrate `invoke_with_args` for a second message and verify room history.
    bob.invoke_with_args::<(), _>("SendMessage".to_string(), |args| {
        args.argument(room)
            .argument("bob")
            .argument("Welcome aboard, Alice!");
    })
    .await?;
    tokio::time::timeout(Duration::from_secs(5), bob_notify.notified()).await?;

    let history: Vec<ChatMessage> = alice
        .invoke_with_args("GetHistory".to_string(), |args| {
            args.argument(room);
        })
        .await?;
    log::info!(
        "Room #{room} history now contains {} messages",
        history.len()
    );
    assert_eq!(history.len(), 2, "expected 2 persisted room messages");

    // 4. Demonstrate structured `HubException` error handling (`ErrorKind::Hub`).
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

    // 5. Unregister callbacks so later broadcasts are ignored by this handle.
    on_message.unregister();
    on_joined.unregister();

    let count_before_unregistered_send = bob_inbox.lock().expect("inbox lock").len();
    alice
        .invoke_with_args::<(), _>("SendMessage".to_string(), |args| {
            args.argument(room)
                .argument("alice")
                .argument("Sent after Bob unregistered ReceiveMessage");
        })
        .await?;
    tokio::time::sleep(Duration::from_millis(150)).await;
    let count_after_unregistered_send = bob_inbox.lock().expect("inbox lock").len();
    assert_eq!(
        count_before_unregistered_send, count_after_unregistered_send,
        "unregistered callback should no longer fire"
    );
    log::info!("Verified unregistered callback did not receive subsequent messages.");

    // 6. Leave room and cleanly disconnect both clients.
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
    log::info!("01-basic-chat-cli completed cleanly.");
    Ok(())
}
