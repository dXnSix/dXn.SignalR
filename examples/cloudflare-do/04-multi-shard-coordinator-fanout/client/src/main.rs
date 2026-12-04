//! Live `dxn-signalr-client` demo for Example 04 (Multi-Shard Coordinator & Global Fan-Out).
//!
//! Connects 3 authenticated users (`alice`, `bob`, `carol`) across a 3-shard `StickyPoolShardRouter`
//! pool (`pool-0`, `pool-1`, `pool-2`), then exercises:
//! 1. Cross-shard `All` broadcast via `SignalRCoordinatorDO`.
//! 2. Cross-shard `Group` fan-out (`alerts` group spanning multiple shards).
//! 3. Cross-shard `User` direct messaging (`uid:` tags + coordinator user index).
//! 4. Cross-shard `InvokeAsync` client result (Alice's shard invokes Bob's client on a peer shard).
//! 5. External `CloudflareHubContext::global_from_env` broadcast via `POST /admin/announce`.

use std::{collections::HashSet, env, time::Duration};

use dxn_signalr_client::{CallbackHandler, InvocationContext, SignalRClient};
use serde::Deserialize;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
    sync::mpsc,
};
use url::Url;

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ShardIdentity {
    connection_id: String,
    user_id: Option<String>,
    shard_id: String,
}

fn parse_endpoint() -> (Url, String, Option<i32>, bool) {
    let raw = env::var("SIGNALR_URL")
        .expect("SIGNALR_URL must be provided by Aspire (never hardcode ports)");
    let parsed = Url::parse(&raw).expect("SIGNALR_URL must be a valid URL");
    let secure = parsed.scheme() == "https";
    let host = parsed
        .host_str()
        .expect("SIGNALR_URL must contain a host")
        .to_string();
    let port = parsed.port().map(i32::from);
    (parsed, host, port, secure)
}

async fn connect_user(
    host: &str,
    port: Option<i32>,
    secure: bool,
    user: &str,
) -> Result<SignalRClient, dxn_signalr_client::Error> {
    SignalRClient::connect_with(host, "hubs/global", |c| {
        if secure {
            c.secure();
        } else {
            c.unsecure();
        }
        if let Some(p) = port {
            c.with_port(p);
        }
        c.authenticate_bearer(format!("user:{user}"));
    })
    .await
}

async fn post_json(base: &Url, path: &str, body: &str) -> Result<u16, Box<dyn std::error::Error>> {
    let host = base.host_str().ok_or("missing host")?;
    let port = base.port_or_known_default().ok_or("missing port")?;
    let mut stream = TcpStream::connect((host, port)).await?;
    let req = format!(
        "POST {path} HTTP/1.1\r\nHost: {host}:{port}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    stream.write_all(req.as_bytes()).await?;
    let mut response = String::new();
    stream.read_to_string(&mut response).await?;
    let status = response
        .lines()
        .next()
        .and_then(|line| line.split_whitespace().nth(1))
        .and_then(|code| code.parse::<u16>().ok())
        .unwrap_or(0);
    Ok(status)
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let (base_url, host, port, secure) = parse_endpoint();
    println!("[04-multi-shard-coordinator-fanout] Connecting 3 clients to {base_url}");

    let mut alice = connect_user(&host, port, secure, "alice").await?;
    let mut bob = connect_user(&host, port, secure, "bob").await?;
    let mut carol = connect_user(&host, port, secure, "carol").await?;

    let alice_id: ShardIdentity = alice.invoke("ShardIdentity".to_string()).await?;
    let bob_id: ShardIdentity = bob.invoke("ShardIdentity".to_string()).await?;
    let carol_id: ShardIdentity = carol.invoke("ShardIdentity".to_string()).await?;

    println!(
        "[Shards] alice={} ({:?}), bob={} ({:?}), carol={} ({:?})",
        alice_id.shard_id,
        alice_id.user_id,
        bob_id.shard_id,
        bob_id.user_id,
        carol_id.shard_id,
        carol_id.user_id
    );
    let distinct_shards: HashSet<&str> = [
        alice_id.shard_id.as_str(),
        bob_id.shard_id.as_str(),
        carol_id.shard_id.as_str(),
    ]
    .into_iter()
    .collect();
    println!("[Shards] Distinct Durable Object shards active: {distinct_shards:?}");

    // Register callbacks across all three shards.
    let (carol_global_tx, mut carol_global_rx) = mpsc::unbounded_channel::<(String, String)>();
    let on_carol_global = carol.register_typed(
        "GlobalBroadcast",
        move |_ctx, (sender, msg): (String, String)| {
            let _ = carol_global_tx.send((sender, msg));
        },
    );

    let (bob_group_tx, mut bob_group_rx) = mpsc::unbounded_channel::<(String, String)>();
    let on_bob_group = bob.register_typed(
        "GroupBroadcast",
        move |_ctx, (group, msg): (String, String)| {
            let _ = bob_group_tx.send((group, msg));
        },
    );

    let (carol_user_tx, mut carol_user_rx) = mpsc::unbounded_channel::<String>();
    let on_carol_user = carol.register_typed("UserDirect", move |_ctx, (msg,): (String,)| {
        let _ = carol_user_tx.send(msg);
    });

    let (bob_announce_tx, mut bob_announce_rx) = mpsc::unbounded_channel::<(String, String)>();
    let on_bob_announce = bob.register_typed(
        "SystemAnnouncement",
        move |_ctx, (title, body): (String, String)| {
            let _ = bob_announce_tx.send((title, body));
        },
    );

    // Bob handles cross-shard server-to-client `InvokeAsync` (`ApproveQuestion`).
    let on_bob_approve = bob.register("ApproveQuestion".to_string(), |mut ctx| {
        let prompt: String = ctx.argument(0).unwrap_or_default();
        InvocationContext::spawn(async move {
            let _ = ctx.complete(format!("approved-by-bob: {prompt}")).await;
        });
    });

    // 1. Cross-shard `All` broadcast (Alice -> Carol on another shard).
    alice
        .send_with_args("BroadcastGlobal".to_string(), |a| {
            a.argument("Hello across all Durable Object shards!");
        })
        .await?;
    let (sender, msg) = tokio::time::timeout(Duration::from_secs(5), carol_global_rx.recv())
        .await?
        .ok_or("Carol missed cross-shard GlobalBroadcast")?;
    println!("[GlobalBroadcast] Carol received from {sender}: {msg}");

    // 2. Cross-shard `Group` fan-out (`ops` group).
    bob.invoke_with_args::<(), _>("JoinGlobalGroup".to_string(), |a| {
        a.argument("ops");
    })
    .await?;
    alice
        .send_with_args("SendGlobalGroup".to_string(), |a| {
            a.argument("ops").argument("Deploy green on all regions");
        })
        .await?;
    let (grp, gmsg) = tokio::time::timeout(Duration::from_secs(5), bob_group_rx.recv())
        .await?
        .ok_or("Bob missed cross-shard GroupBroadcast")?;
    println!("[GroupBroadcast] Bob received on group '{grp}': {gmsg}");

    // 3. Cross-shard `User` direct send (Alice -> user 'carol').
    alice
        .send_with_args("SendUserDirect".to_string(), |a| {
            a.argument("carol")
                .argument("Direct ping via coordinator user index");
        })
        .await?;
    let umsg = tokio::time::timeout(Duration::from_secs(5), carol_user_rx.recv())
        .await?
        .ok_or("Carol missed cross-shard UserDirect")?;
    println!("[UserDirect] Carol received: {umsg}");

    // 4. Cross-shard `InvokeAsync` client result (Alice's shard invokes Bob's client on Bob's shard).
    let approval: String = alice
        .invoke_with_args("AskPeerClient".to_string(), |a| {
            a.argument(&bob_id.connection_id)
                .argument("Promote release v1.2.0?");
        })
        .await?;
    println!("[Cross-Shard InvokeAsync] Alice received Bob's client result: {approval}");
    assert_eq!(approval, "approved-by-bob: Promote release v1.2.0?");

    // 5. External `CloudflareHubContext::global_from_env` broadcast via HTTP `POST /admin/announce`.
    let body = serde_json::json!({
        "title": "Maintenance",
        "body": "Zero-downtime rolling upgrade complete"
    })
    .to_string();
    let status = post_json(&base_url, "/admin/announce", &body).await?;
    assert_eq!(status, 200);
    let (title, announce_body) =
        tokio::time::timeout(Duration::from_secs(5), bob_announce_rx.recv())
            .await?
            .ok_or("Bob missed external CloudflareHubContext announcement")?;
    println!("[External CloudflareHubContext] Bob received '{title}': {announce_body}");

    on_carol_global.unregister();
    on_bob_group.unregister();
    on_carol_user.unregister();
    on_bob_announce.unregister();
    on_bob_approve.unregister();
    alice.disconnect();
    bob.disconnect();
    carol.disconnect();
    println!("[04-multi-shard-coordinator-fanout] Demo completed successfully.");
    Ok(())
}
