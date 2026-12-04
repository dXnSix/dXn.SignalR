use std::{
    sync::{Arc, Mutex},
    time::Duration,
};

use dxn_signalr_client::{CallbackHandler, SignalRClient};
use serde::Deserialize;
use tokio::sync::Notify;

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct JoinResult {
    room: String,
    connection_id: String,
    member_count: usize,
}

fn parse_endpoint(raw: &str) -> Result<(bool, String, u16), Box<dyn std::error::Error>> {
    let trimmed = raw.trim().trim_end_matches('/');
    let (secure, rest) = if let Some(r) = trimmed.strip_prefix("https://") {
        (true, r)
    } else if let Some(r) = trimmed.strip_prefix("http://") {
        (false, r)
    } else {
        return Err(format!("SIGNALR_URL must start with http:// or https://, got '{raw}'").into());
    };
    let authority = rest.split('/').next().unwrap_or(rest);
    let (host, port_str) = authority
        .rsplit_once(':')
        .ok_or_else(|| format!("SIGNALR_URL must include an explicit port, got '{raw}'"))?;
    let port: u16 = port_str.parse()?;
    Ok((secure, host.to_string(), port))
}

async fn connect_chat_client(
    secure: bool,
    host: &str,
    port: u16,
) -> Result<SignalRClient, dxn_signalr_client::Error> {
    SignalRClient::connect_with(host, "hubs/chat", move |c| {
        if secure {
            c.secure();
        } else {
            c.unsecure();
        }
        c.with_port(i32::from(port));
    })
    .await
}

async fn wait_for_len<T>(
    items: &Arc<Mutex<Vec<T>>>,
    notify: &Arc<Notify>,
    expected: usize,
) -> Result<(), Box<dyn std::error::Error>> {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        if items.lock().expect("lock").len() >= expected {
            return Ok(());
        }
        if tokio::time::Instant::now() >= deadline {
            return Err(format!(
                "timed out waiting for {expected} events (got {})",
                items.lock().expect("lock").len()
            )
            .into());
        }
        let _ = tokio::time::timeout(Duration::from_millis(100), notify.notified()).await;
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    env_logger::Builder::from_env(env_logger::Env::default().default_filter_or("info")).init();

    let endpoint = std::env::var("SIGNALR_URL").map_err(|_| {
        "SIGNALR_URL is not set. Run via `aspire run` or set SIGNALR_URL=http://127.0.0.1:<port>."
    })?;
    let (secure, host, port) = parse_endpoint(&endpoint)?;
    log::info!("connecting 3 chat clients to {endpoint}/hubs/chat");

    let mut alice = connect_chat_client(secure, &host, port).await?;
    let mut bob = connect_chat_client(secure, &host, port).await?;
    let mut charlie = connect_chat_client(secure, &host, port).await?;

    let alice_notices: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let alice_notify = Arc::new(Notify::new());
    let bob_events: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let bob_notify = Arc::new(Notify::new());
    let charlie_events: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));

    let a_notices = alice_notices.clone();
    let a_not = alice_notify.clone();
    let alice_notice_reg = alice.register_typed("RoomNotice", move |_ctx, (text,): (String,)| {
        log::info!("[alice] RoomNotice: {text}");
        a_notices.lock().expect("lock").push(text);
        a_not.notify_waiters();
    });

    let b_ev = bob_events.clone();
    let b_not = bob_notify.clone();
    let bob_join_reg =
        bob.register_typed("UserJoined", move |_ctx, (room, user): (String, String)| {
            let line = format!("joined:#{room}:{user}");
            log::info!("[bob] UserJoined: {line}");
            b_ev.lock().expect("lock").push(line);
            b_not.notify_waiters();
        });

    let b_ev = bob_events.clone();
    let b_not = bob_notify.clone();
    let bob_msg_reg = bob.register_typed(
        "ReceiveMessage",
        move |_ctx, (room, user, text): (String, String, String)| {
            let line = format!("msg:#{room}:{user}:{text}");
            log::info!("[bob] ReceiveMessage: {line}");
            b_ev.lock().expect("lock").push(line);
            b_not.notify_waiters();
        },
    );

    let b_ev = bob_events.clone();
    let b_not = bob_notify.clone();
    let bob_sys_reg = bob.register_typed("SystemAnnouncement", move |_ctx, (text,): (String,)| {
        let line = format!("sys:{text}");
        log::info!("[bob] SystemAnnouncement: {line}");
        b_ev.lock().expect("lock").push(line);
        b_not.notify_waiters();
    });

    let c_ev = charlie_events.clone();
    let charlie_msg_reg = charlie.register_typed(
        "ReceiveMessage",
        move |_ctx, (room, user, text): (String, String, String)| {
            c_ev.lock()
                .expect("lock")
                .push(format!("msg:#{room}:{user}:{text}"));
        },
    );
    let c_ev = charlie_events.clone();
    let charlie_sys_reg =
        charlie.register_typed("SystemAnnouncement", move |_ctx, (text,): (String,)| {
            c_ev.lock().expect("lock").push(format!("sys:{text}"));
        });

    // 1. Verify connection identity via WhoAmI.
    let charlie_id: String = charlie.invoke("WhoAmI".to_string()).await?;
    log::info!("charlie connection_id = {charlie_id}");

    // 2. Bob joins #rust-room, then Alice joins #rust-room (Bob receives UserJoined via others_in_group).
    let bob_join: JoinResult = bob
        .invoke_with_args("JoinRoom".to_string(), |args| {
            args.argument("rust-room").argument("Bob");
        })
        .await?;
    assert_eq!(bob_join.room, "rust-room");
    assert_eq!(bob_join.member_count, 1);

    let alice_join: JoinResult = alice
        .invoke_with_args("JoinRoom".to_string(), |args| {
            args.argument("rust-room").argument("Alice");
        })
        .await?;
    assert_eq!(alice_join.member_count, 2);
    log::info!(
        "alice ({}) joined #{} ({} members)",
        alice_join.connection_id,
        alice_join.room,
        alice_join.member_count
    );

    wait_for_len(&alice_notices, &alice_notify, 1).await?;
    wait_for_len(&bob_events, &bob_notify, 1).await?;
    assert!(bob_events
        .lock()
        .expect("lock")
        .iter()
        .any(|e| e == "joined:#rust-room:Alice"));

    // 3. Alice sends a message to #rust-room (Bob receives via others_in_group, Alice gets caller notice).
    alice
        .invoke_with_args::<(), _>("SendToRoom".to_string(), |args| {
            args.argument("rust-room")
                .argument("Alice")
                .argument("Hello from #[hub] + #[hub_client]!");
        })
        .await?;

    wait_for_len(&alice_notices, &alice_notify, 2).await?;
    wait_for_len(&bob_events, &bob_notify, 2).await?;
    assert!(bob_events
        .lock()
        .expect("lock")
        .iter()
        .any(|e| e == "msg:#rust-room:Alice:Hello from #[hub] + #[hub_client]!"));

    // 4. BroadcastExcept excluding Charlie (Bob receives SystemAnnouncement, Charlie receives nothing).
    alice
        .invoke_with_args::<(), _>("BroadcastExcept".to_string(), |args| {
            args.argument(&charlie_id)
                .argument("Maintenance window in 10 minutes");
        })
        .await?;

    wait_for_len(&bob_events, &bob_notify, 3).await?;
    assert!(bob_events
        .lock()
        .expect("lock")
        .iter()
        .any(|e| e == "sys:Maintenance window in 10 minutes"));

    // 5. Bob leaves #rust-room; subsequent messages to #rust-room no longer reach Bob.
    let remaining: usize = bob
        .invoke_with_args("LeaveRoom".to_string(), |args| {
            args.argument("rust-room").argument("Bob");
        })
        .await?;
    assert_eq!(remaining, 1);

    alice
        .invoke_with_args::<(), _>("SendToRoom".to_string(), |args| {
            args.argument("rust-room")
                .argument("Alice")
                .argument("After Bob left");
        })
        .await?;
    tokio::time::sleep(Duration::from_millis(150)).await;

    assert_eq!(bob_events.lock().expect("lock").len(), 3);
    assert!(
        charlie_events.lock().expect("lock").is_empty(),
        "charlie was excluded and not in #rust-room"
    );

    alice_notice_reg.unregister();
    bob_join_reg.unregister();
    bob_msg_reg.unregister();
    bob_sys_reg.unregister();
    charlie_msg_reg.unregister();
    charlie_sys_reg.unregister();

    alice.stop().await;
    bob.stop().await;
    charlie.stop().await;

    log::info!("01-macro-chat-server live verification PASSED!");
    Ok(())
}
