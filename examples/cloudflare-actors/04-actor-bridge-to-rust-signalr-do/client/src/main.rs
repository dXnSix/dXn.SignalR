use std::time::Duration;

use dxn_signalr_client::{CallbackHandler, SignalRClient};
use serde::{Deserialize, Serialize};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
    sync::mpsc,
};

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
struct OrderEvent {
    order_id: String,
    customer: String,
    topic: String,
    total_cents: i64,
    status: String,
    source: String,
    emitted_at: String,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
struct OrderFollowUp {
    order_id: String,
    customer: String,
    topic: String,
    status: String,
    source: String,
    emitted_at: String,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
struct CreateOrderBody<'a> {
    order_id: &'a str,
    customer: &'a str,
    topic: &'a str,
    total_cents: i64,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct CreateOrderResponse {
    order_id: String,
    dispatch_status: u16,
    follow_up_schedule_id: String,
    follow_up_epoch: i64,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct WorkflowMetrics {
    orders_created: i64,
    dispatches_sent: i64,
    follow_ups_fired: i64,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct OrdersSnapshot {
    actor_name: String,
    metrics: WorkflowMetrics,
    dispatch_audit_count: i64,
}

struct ParsedEndpoint {
    secure: bool,
    host: String,
    port: u16,
}

fn parse_endpoint(var_name: &str, raw: &str) -> Result<ParsedEndpoint, String> {
    let trimmed = raw.trim().trim_end_matches('/');
    let (secure, remainder) = if let Some(rest) = trimmed.strip_prefix("https://") {
        (true, rest)
    } else if let Some(rest) = trimmed.strip_prefix("http://") {
        (false, rest)
    } else {
        return Err(format!(
            "{var_name} must start with http:// or https://, got '{raw}'"
        ));
    };

    let authority = remainder.split('/').next().unwrap_or(remainder);
    let (host, port) = match authority.rsplit_once(':') {
        Some((h, p)) => {
            let parsed_port: u16 = p
                .parse()
                .map_err(|_| format!("invalid port '{p}' in {var_name} '{raw}'"))?;
            (h.to_string(), parsed_port)
        }
        None => (authority.to_string(), if secure { 443 } else { 80 }),
    };

    Ok(ParsedEndpoint { secure, host, port })
}

fn decode_chunked_body(raw: &str) -> String {
    let mut out = String::new();
    let mut rest = raw;
    while let Some((size_line, after_size)) = rest.split_once("\r\n") {
        let hex = size_line.split(';').next().unwrap_or(size_line).trim();
        let Ok(size) = usize::from_str_radix(hex, 16) else {
            break;
        };
        if size == 0 || after_size.len() < size {
            break;
        }
        out.push_str(&after_size[..size]);
        rest = after_size[size..].strip_prefix("\r\n").unwrap_or("");
    }
    out
}

async fn http_request(
    endpoint: &ParsedEndpoint,
    method: &str,
    path: &str,
    json_body: Option<&str>,
) -> Result<(u16, String), Box<dyn std::error::Error>> {
    let mut stream = TcpStream::connect((endpoint.host.as_str(), endpoint.port)).await?;
    let body_bytes = json_body.unwrap_or("").as_bytes();
    let request = if json_body.is_some() {
        format!(
            "{method} {path} HTTP/1.1\r\nHost: {}:{}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
            endpoint.host,
            endpoint.port,
            body_bytes.len()
        )
    } else {
        format!(
            "{method} {path} HTTP/1.1\r\nHost: {}:{}\r\nConnection: close\r\n\r\n",
            endpoint.host, endpoint.port
        )
    };

    stream.write_all(request.as_bytes()).await?;
    if !body_bytes.is_empty() {
        stream.write_all(body_bytes).await?;
    }
    stream.flush().await?;

    let mut raw_response = Vec::new();
    stream.read_to_end(&mut raw_response).await?;
    let text = String::from_utf8_lossy(&raw_response);
    let (header_part, body_part) = text
        .split_once("\r\n\r\n")
        .ok_or("malformed HTTP response from local Worker")?;
    let status_code: u16 = header_part
        .lines()
        .next()
        .and_then(|line| line.split_whitespace().nth(1))
        .and_then(|code| code.parse().ok())
        .ok_or("missing HTTP status code")?;

    let is_chunked = header_part
        .to_ascii_lowercase()
        .contains("transfer-encoding: chunked");
    let body = if is_chunked {
        decode_chunked_body(body_part)
    } else {
        body_part.to_string()
    };

    Ok((status_code, body))
}

fn build_signalr_client(
    endpoint: &ParsedEndpoint,
    use_messagepack: bool,
) -> Result<SignalRClient, dxn_signalr_client::Error> {
    let secure = endpoint.secure;
    let port = i32::from(endpoint.port);
    SignalRClient::new(&endpoint.host, "hubs/events", |c| {
        if !secure {
            c.unsecure();
        }
        c.with_port(port);
        if use_messagepack {
            c.with_messagepack_protocol();
        }
    })
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let run_once = std::env::args().any(|arg| arg == "--once");
    let rust_signalr_url = std::env::var("RUST_SIGNALR_URL").map_err(|_| {
        "RUST_SIGNALR_URL environment variable is required (set automatically by Aspire AppHost)"
    })?;
    let actor_url = std::env::var("ACTOR_URL").map_err(|_| {
        "ACTOR_URL environment variable is required (set automatically by Aspire AppHost)"
    })?;

    let rust_ep = parse_endpoint("RUST_SIGNALR_URL", &rust_signalr_url)?;
    let actor_ep = parse_endpoint("ACTOR_URL", &actor_url)?;

    // 1. Verify public `/__dispatch` on the Rust SignalR DO Worker is strictly blocked (403).
    let (blocked_status, _) = http_request(
        &rust_ep,
        "POST",
        "/__dispatch",
        Some(r#"{"cmd":"send_all","method":"Forbidden","args":[]}"#),
    )
    .await?;
    if blocked_status != 403 {
        return Err(
            format!("expected 403 Forbidden on public /__dispatch, got {blocked_status}").into(),
        );
    }
    println!("[client] security guard verified -> public POST /__dispatch returned 403 Forbidden");

    // 2. Connect TWO `dxn-signalr-client` instances: one JSON and one MessagePack.
    println!(
        "[client] connecting JSON and MessagePack clients to {rust_signalr_url}/hubs/events ..."
    );
    let mut json_client = build_signalr_client(&rust_ep, false)?;
    let mut msgpack_client = build_signalr_client(&rust_ep, true)?;

    let (json_evt_tx, mut json_evt_rx) = mpsc::unbounded_channel::<OrderEvent>();
    let (mp_evt_tx, mut mp_evt_rx) = mpsc::unbounded_channel::<OrderEvent>();
    let (json_fu_tx, mut json_fu_rx) = mpsc::unbounded_channel::<OrderFollowUp>();
    let (mp_fu_tx, mut mp_fu_rx) = mpsc::unbounded_channel::<OrderFollowUp>();

    let json_evt_sub =
        json_client.register_typed("OrderEvent", move |_ctx, (evt,): (OrderEvent,)| {
            let _ = json_evt_tx.send(evt);
        });
    let mp_evt_sub =
        msgpack_client.register_typed("OrderEvent", move |_ctx, (evt,): (OrderEvent,)| {
            let _ = mp_evt_tx.send(evt);
        });
    let json_fu_sub =
        json_client.register_typed("OrderFollowUp", move |_ctx, (fu,): (OrderFollowUp,)| {
            let _ = json_fu_tx.send(fu);
        });
    let mp_fu_sub =
        msgpack_client.register_typed("OrderFollowUp", move |_ctx, (fu,): (OrderFollowUp,)| {
            let _ = mp_fu_tx.send(fu);
        });

    json_client.start().await?;
    msgpack_client.start().await?;

    let json_pong: String = json_client.invoke("PingHub".to_string()).await?;
    let mp_pong: String = msgpack_client.invoke("PingHub".to_string()).await?;
    assert_eq!(json_pong, "pong-from-rust-signalr-do");
    assert_eq!(mp_pong, "pong-from-rust-signalr-do");
    println!("[client] Rust SignalRHubDO PingHub verified on both JSON and MessagePack");

    let topic = "orders-eu";
    let _: String = json_client
        .invoke_with_args("JoinTopic".to_string(), |args| {
            args.argument(topic);
        })
        .await?;
    let _: String = msgpack_client
        .invoke_with_args("JoinTopic".to_string(), |args| {
            args.argument(topic);
        })
        .await?;
    println!("[client] both JSON and MessagePack subscribers joined topic '{topic}'");

    // 3. Submit an order to the `@cloudflare/actors` TypeScript Worker.
    let order_payload = serde_json::to_string(&CreateOrderBody {
        order_id: "ORD-1001",
        customer: "Ada Lovelace",
        topic,
        total_cents: 49_900,
    })?;
    let (create_status, create_body) =
        http_request(&actor_ep, "POST", "/orders", Some(&order_payload)).await?;
    if create_status != 201 {
        return Err(format!(
            "expected 201 Created from actor /orders, got {create_status}: {create_body}"
        )
        .into());
    }
    let created: CreateOrderResponse = serde_json::from_str(&create_body)?;
    assert_eq!(created.order_id, "ORD-1001");
    assert_eq!(created.dispatch_status, 200);
    println!(
        "[actor] created '{}' -> immediate bridge HTTP {}, follow-up alarm '{}' at epoch {}",
        created.order_id,
        created.dispatch_status,
        created.follow_up_schedule_id,
        created.follow_up_epoch
    );

    // 4. Verify BOTH JSON and MessagePack clients received the immediate `OrderEvent`.
    let json_evt = tokio::time::timeout(Duration::from_secs(5), json_evt_rx.recv())
        .await?
        .ok_or("JSON client did not receive OrderEvent")?;
    let mp_evt = tokio::time::timeout(Duration::from_secs(5), mp_evt_rx.recv())
        .await?
        .ok_or("MessagePack client did not receive OrderEvent")?;

    assert_eq!(json_evt.order_id, "ORD-1001");
    assert_eq!(mp_evt.order_id, "ORD-1001");
    assert_eq!(mp_evt.total_cents, 49_900);
    assert_eq!(mp_evt.customer, "Ada Lovelace");
    assert_eq!(mp_evt.topic, topic);
    assert_eq!(mp_evt.status, "accepted");
    println!(
        "[client] immediate OrderEvent received on JSON ({}) and MessagePack ({}) from '{}'",
        json_evt.emitted_at, mp_evt.emitted_at, mp_evt.source
    );

    // 5. Wait for the `@cloudflare/actors` delayed alarm to push `OrderFollowUp` through Rust DO.
    let json_fu = tokio::time::timeout(Duration::from_secs(10), json_fu_rx.recv())
        .await?
        .ok_or("JSON client did not receive alarm-driven OrderFollowUp")?;
    let mp_fu = tokio::time::timeout(Duration::from_secs(10), mp_fu_rx.recv())
        .await?
        .ok_or("MessagePack client did not receive alarm-driven OrderFollowUp")?;

    assert_eq!(json_fu.order_id, "ORD-1001");
    assert_eq!(mp_fu.order_id, "ORD-1001");
    assert_eq!(json_fu.status, "fulfilled");
    assert_eq!(mp_fu.status, "fulfilled");
    assert_eq!(mp_fu.customer, "Ada Lovelace");
    assert_eq!(mp_fu.topic, topic);
    println!(
        "[client] alarm-driven OrderFollowUp received on JSON ({}) and MessagePack ({}) from '{}'",
        json_fu.emitted_at, mp_fu.emitted_at, mp_fu.source
    );

    // 6. Inspect SQLite + `@Persist` metrics from `OrderWorkflowActor`.
    let mut snapshot: Option<OrdersSnapshot> = None;
    for _ in 0..20 {
        let (list_status, list_body) = http_request(&actor_ep, "GET", "/orders", None).await?;
        if list_status != 200 {
            return Err(format!("expected 200 OK from GET /orders, got {list_status}").into());
        }
        let current: OrdersSnapshot = serde_json::from_str(&list_body)?;
        if current.metrics.orders_created >= 1
            && current.metrics.dispatches_sent >= 2
            && current.metrics.follow_ups_fired >= 1
            && current.dispatch_audit_count >= 2
        {
            snapshot = Some(current);
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let snapshot = snapshot.ok_or("OrderWorkflowActor did not record both dispatches in time")?;
    println!(
        "[actor] SQLite + @Persist verified -> actor='{}', ordersCreated={}, dispatchesSent={}, followUpsFired={}, auditRows={}",
        snapshot.actor_name,
        snapshot.metrics.orders_created,
        snapshot.metrics.dispatches_sent,
        snapshot.metrics.follow_ups_fired,
        snapshot.dispatch_audit_count
    );
    println!("[client] PASS: 04-actor-bridge-to-rust-signalr-do initial verification succeeded.");

    if !run_once {
        println!(
            "[client] staying connected as live dual-protocol (JSON + MessagePack) Rust subscribers on topic '{topic}' — open {actor_url} to submit & update orders! (Ctrl+C to stop)"
        );

        let mut heartbeat = tokio::time::interval(Duration::from_secs(60));
        heartbeat.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let _ = heartbeat.tick().await;

        loop {
            tokio::select! {
                _ = tokio::signal::ctrl_c() => {
                    println!("[client] Ctrl+C received; disconnecting JSON and MessagePack subscribers...");
                    break;
                }
                Some(evt) = json_evt_rx.recv() => {
                    println!(
                        "[rust/JSON] OrderEvent orderId='{}' customer='{}' status='{}' totalCents={} source='{}' at {}",
                        evt.order_id, evt.customer, evt.status, evt.total_cents, evt.source, evt.emitted_at
                    );
                }
                Some(evt) = mp_evt_rx.recv() => {
                    println!(
                        "[rust/MsgPack] OrderEvent orderId='{}' customer='{}' status='{}' totalCents={} source='{}' at {}",
                        evt.order_id, evt.customer, evt.status, evt.total_cents, evt.source, evt.emitted_at
                    );
                }
                Some(fu) = json_fu_rx.recv() => {
                    println!(
                        "[rust/JSON] OrderFollowUp orderId='{}' customer='{}' status='{}' source='{}' at {}",
                        fu.order_id, fu.customer, fu.status, fu.source, fu.emitted_at
                    );
                }
                Some(fu) = mp_fu_rx.recv() => {
                    println!(
                        "[rust/MsgPack] OrderFollowUp orderId='{}' customer='{}' status='{}' source='{}' at {}",
                        fu.order_id, fu.customer, fu.status, fu.source, fu.emitted_at
                    );
                }
                _ = heartbeat.tick() => {
                    let j_ok = json_client.invoke::<String>("PingHub".to_string()).await.is_ok();
                    let m_ok = msgpack_client.invoke::<String>("PingHub".to_string()).await.is_ok();
                    println!(
                        "[client] dual-protocol heartbeat -> JSON PingHub={j_ok}, MessagePack PingHub={m_ok}"
                    );
                }
            }
        }
    }

    json_evt_sub.unregister();
    mp_evt_sub.unregister();
    json_fu_sub.unregister();
    mp_fu_sub.unregister();
    json_client.disconnect();
    msgpack_client.disconnect();

    println!("[client] disconnected cleanly.");
    Ok(())
}
