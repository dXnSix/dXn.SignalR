//! Live `dxn-signalr-client` companion for Example 05 (Edge HS256 JWT + Webhook `CloudflareHubContext`).
//!
//! Verifies 4 security & integration invariants end-to-end, then stays connected live as
//! `customer-42` subscribed to `merchant:acme` participating with the browser UI until Ctrl+C
//! (pass `--once` to exit after verification).

use std::{
    env,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use dxn_signalr_client::{CallbackHandler, SignalRClient};
use dxn_signalr_cloudflare::JwtHs256Validator;
use serde::Deserialize;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
    sync::mpsc,
};
use url::Url;

const DEFAULT_JWT_SECRET: &[u8] = b"dxn-signalr-ex-05-jwt-hs256-secret-change-in-prod";
const DEFAULT_WEBHOOK_KEY: &str = "dxn-signalr-ex-05-webhook-key-change-in-prod";

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct AuthProfile {
    connection_id: String,
    user_id: Option<String>,
    auth_type: Option<String>,
    role: Option<String>,
    auth_source: Option<String>,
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

async fn send_http_post(
    base: &Url,
    path: &str,
    headers: &[(&str, &str)],
    body: &str,
) -> Result<u16, Box<dyn std::error::Error>> {
    let host = base.host_str().ok_or("missing host")?;
    let port = base.port_or_known_default().ok_or("missing port")?;
    let mut stream = TcpStream::connect((host, port)).await?;
    let mut req = format!(
        "POST {path} HTTP/1.1\r\nHost: {host}:{port}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n",
        body.len()
    );
    for (k, v) in headers {
        req.push_str(&format!("{k}: {v}\r\n"));
    }
    req.push_str("\r\n");
    req.push_str(body);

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
    let run_once = env::args().any(|arg| arg == "--once");
    let (base_url, host, port, secure) = parse_endpoint();
    println!("[05-edge-jwt-and-hub-context-webhook] Testing against {base_url}");

    // 1. Public `/__dispatch` must be strictly blocked (`403 Forbidden`).
    let dispatch_status = send_http_post(&base_url, "/__dispatch", &[], "{}").await?;
    println!("[Security] Public POST /__dispatch -> HTTP {dispatch_status}");
    assert_eq!(dispatch_status, 403);

    // 2. Unauthenticated `/hubs/orders/negotiate` must return `401 Unauthorized` at the Edge.
    let anon_status = send_http_post(
        &base_url,
        "/hubs/orders/negotiate?negotiateVersion=1",
        &[],
        "",
    )
    .await?;
    println!("[Security] Unauthenticated /negotiate -> HTTP {anon_status}");
    assert_eq!(anon_status, 401);

    // 3. Mint a valid HS256 JWT for `customer-42` AND attempt to spoof `X-SignalR-User-Id: admin`.
    let exp = SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs() as i64 + 3600;
    let jwt = JwtHs256Validator::sign_jwt(
        DEFAULT_JWT_SECRET,
        &serde_json::json!({
            "sub": "customer-42",
            "role": "buyer",
            "exp": exp
        }),
    )?;

    let mut customer = SignalRClient::new(&host, "hubs/orders", |c| {
        if secure {
            c.secure();
        } else {
            c.unsecure();
        }
        if let Some(p) = port {
            c.with_port(p);
        }
        c.authenticate_bearer(jwt.clone());
        // Attempted client spoofing — must be stripped by EdgeWorkerRouter!
        c.with_header("X-SignalR-User-Id", "spoofed-admin");
    })?;

    let (order_tx, mut order_rx) = mpsc::unbounded_channel::<(String, String)>();
    let on_order = customer.register_typed(
        "OrderStatusChanged",
        move |_ctx, (order_id, status): (String, String)| {
            let _ = order_tx.send((order_id, status));
        },
    );

    let (merchant_tx, mut merchant_rx) = mpsc::unbounded_channel::<(String, String, String)>();
    let on_merchant = customer.register_typed(
        "MerchantOrderAlert",
        move |_ctx, (order_id, customer_id, status): (String, String, String)| {
            let _ = merchant_tx.send((order_id, customer_id, status));
        },
    );

    customer.start().await?;

    let profile: AuthProfile = customer.invoke("WhoAmI".to_string()).await?;
    println!(
        "[Auth] Verified DO profile: cid={}, user_id={:?}, auth_type={:?}, role={:?}, source={:?}",
        profile.connection_id,
        profile.user_id,
        profile.auth_type,
        profile.role,
        profile.auth_source
    );
    assert_eq!(profile.user_id.as_deref(), Some("customer-42"));
    assert_eq!(profile.role.as_deref(), Some("buyer"));

    let subscribed_group: String = customer
        .invoke_with_args("SubscribeMerchant".to_string(), |a| {
            a.argument("acme");
        })
        .await?;
    println!("[Group] Subscribed to {subscribed_group}");

    // 4. Fire external webhook -> Edge Worker pushes via `CloudflareHubContext`.
    let webhook_payload = serde_json::json!({
        "orderId": "ORD-9001",
        "customerId": "customer-42",
        "merchant": "acme",
        "status": "shipped"
    })
    .to_string();
    let webhook_status = send_http_post(
        &base_url,
        "/webhooks/order-event",
        &[("X-Webhook-Key", DEFAULT_WEBHOOK_KEY)],
        &webhook_payload,
    )
    .await?;
    assert_eq!(webhook_status, 200);

    let (oid, st) = tokio::time::timeout(Duration::from_secs(5), order_rx.recv())
        .await?
        .ok_or("missing OrderStatusChanged from webhook")?;
    println!("[Webhook -> User push] OrderStatusChanged: order={oid}, status={st}");

    let (moid, mcid, mst) = tokio::time::timeout(Duration::from_secs(5), merchant_rx.recv())
        .await?
        .ok_or("missing MerchantOrderAlert from webhook")?;
    println!(
        "[Webhook -> Group push] MerchantOrderAlert: order={moid}, customer={mcid}, status={mst}"
    );

    if !run_once {
        println!(
            "[05-edge-jwt-and-hub-context-webhook] Verification passed — staying connected live as customer-42 on merchant:acme (Ctrl+C to stop)."
        );
        let statuses = [
            "processing",
            "packed",
            "shipped",
            "out-for-delivery",
            "delivered",
        ];
        let mut order_num: u64 = 9002;
        let mut tick = tokio::time::interval(Duration::from_secs(45));
        tick.tick().await;

        loop {
            tokio::select! {
                _ = tokio::signal::ctrl_c() => {
                    println!("[05-edge-jwt-and-hub-context-webhook] Shutting down live companion...");
                    break;
                }
                _ = tick.tick() => {
                    let st = statuses[(order_num as usize) % statuses.len()];
                    let payload = serde_json::json!({
                        "orderId": format!("ORD-{order_num}"),
                        "customerId": "customer-42",
                        "merchant": "acme",
                        "status": st
                    })
                    .to_string();
                    order_num += 1;
                    let _ = send_http_post(
                        &base_url,
                        "/webhooks/order-event",
                        &[("X-Webhook-Key", DEFAULT_WEBHOOK_KEY)],
                        &payload,
                    )
                    .await;
                }
                Some((oid, st)) = order_rx.recv() => {
                    println!("[Live User Push -> customer-42] OrderStatusChanged: order={oid}, status={st}");
                }
                Some((moid, mcid, mst)) = merchant_rx.recv() => {
                    println!("[Live Group Push -> merchant:acme] MerchantOrderAlert: order={moid}, customer={mcid}, status={mst}");
                }
            }
        }
    }

    on_order.unregister();
    on_merchant.unregister();
    customer.disconnect();
    println!("[05-edge-jwt-and-hub-context-webhook] Demo completed successfully.");
    Ok(())
}
