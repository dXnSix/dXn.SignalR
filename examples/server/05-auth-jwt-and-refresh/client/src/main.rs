use std::{
    sync::{Arc, Mutex},
    time::Duration,
};

use bytes::Bytes;
use dxn_signalr_client::{CallbackHandler, ErrorKind, SignalRClient};
use http::{Method, Request, StatusCode};
use http_body_util::{BodyExt, Full};
use hyper_util::rt::TokioIo;
use serde::Deserialize;
use tokio::{
    net::TcpStream,
    sync::{mpsc, Notify},
};

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct TokenResponse {
    token: String,
    expires_utc_ms: i64,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct CallerIdentity {
    user_id: String,
    role: String,
    token_generation: u32,
    connection_id: String,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct PublicServerStatus {
    service: String,
    authenticated: bool,
    connection_id: String,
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

async fn send_http_post(
    host: &str,
    port: u16,
    path_and_query: &str,
    headers: &[(&str, String)],
    body: Vec<u8>,
) -> Result<(StatusCode, Bytes), Box<dyn std::error::Error>> {
    let stream = TcpStream::connect((host, port)).await?;
    let (mut sender, conn) = hyper::client::conn::http1::handshake(TokioIo::new(stream)).await?;
    tokio::spawn(async move {
        let _ = conn.await;
    });

    let mut builder = Request::builder()
        .method(Method::POST)
        .uri(path_and_query)
        .header("host", format!("{host}:{port}"));
    for (k, v) in headers {
        builder = builder.header(*k, v.as_str());
    }
    let req = builder.body(Full::new(Bytes::from(body)))?;
    let resp = sender.send_request(req).await?;
    let status = resp.status();
    let bytes = resp.into_body().collect().await?.to_bytes();
    Ok((status, bytes))
}

async fn fetch_jwt(
    host: &str,
    port: u16,
    user_id: &str,
    role: &str,
    generation: u32,
) -> Result<TokenResponse, Box<dyn std::error::Error>> {
    let body = serde_json::to_vec(&serde_json::json!({
        "userId": user_id,
        "role": role,
        "generation": generation,
        "ttlSeconds": 180
    }))?;
    let (status, resp_bytes) = send_http_post(
        host,
        port,
        "/auth/token",
        &[("content-type", "application/json".to_string())],
        body,
    )
    .await?;
    assert_eq!(status, StatusCode::OK, "POST /auth/token failed");
    Ok(serde_json::from_slice(&resp_bytes)?)
}

fn extract_id_param(url: &str) -> Option<String> {
    let (_, query) = url.split_once('?')?;
    for pair in query.split('&') {
        if let Some((k, v)) = pair.split_once('=') {
            if k == "id" && !v.is_empty() {
                return Some(v.to_string());
            }
        }
    }
    None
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
            return Err(format!("timed out waiting for {expected} events").into());
        }
        let _ = tokio::time::timeout(Duration::from_millis(100), notify.notified()).await;
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    env_logger::Builder::from_env(env_logger::Env::default().default_filter_or("info")).init();

    let once_mode = std::env::args().any(|a| a == "--once");
    let endpoint = std::env::var("SIGNALR_URL").map_err(|_| {
        "SIGNALR_URL is not set. Run via `aspire run` or set SIGNALR_URL=http://127.0.0.1:<port>."
    })?;
    let (secure, host, port) = parse_endpoint(&endpoint)?;
    log::info!("running JWT auth + policy + POST /refresh demo against {endpoint}");

    // 1. Anonymous client can invoke `#[allow_anonymous] PublicStatus`, but not `#[authorize] WhoAmI`.
    let mut anon = SignalRClient::connect_with(&host, "hubs/enterprise", move |c| {
        if secure {
            c.secure();
        } else {
            c.unsecure();
        }
        c.with_port(i32::from(port));
    })
    .await?;
    let status: PublicServerStatus = anon.invoke("PublicStatus".to_string()).await?;
    log::info!("anonymous PublicStatus: {status:?}");
    assert_eq!(status.service, "enterprise-auth-hub");
    assert!(!status.authenticated);
    assert!(!status.connection_id.is_empty());

    let anon_err = anon
        .invoke::<CallerIdentity>("WhoAmI".to_string())
        .await
        .expect_err("anonymous caller must be denied WhoAmI");
    assert_eq!(anon_err.kind(), ErrorKind::Hub);
    log::info!("anonymous WhoAmI rejected as expected: {anon_err}");
    anon.stop().await;

    // 2. Issue signed HS256 Bearer JWTs for Alice (User, gen=1) and Bob (User, gen=1).
    let alice_jwt_v1 = fetch_jwt(&host, port, "alice", "User", 1).await?;
    let bob_jwt = fetch_jwt(&host, port, "bob", "User", 1).await?;
    log::info!(
        "issued initial JWTs (alice exp={}, bob exp={})",
        alice_jwt_v1.expires_utc_ms,
        bob_jwt.expires_utc_ms
    );

    // Capture Alice's and Bob's negotiated connectionTokens via request hooks for live POST /refresh.
    let alice_conn_token: Arc<Mutex<Option<String>>> = Arc::new(Mutex::new(None));
    let alice_slot = alice_conn_token.clone();
    let alice_token_str = alice_jwt_v1.token.clone();
    let mut alice = SignalRClient::connect_with(&host, "hubs/enterprise", move |c| {
        if secure {
            c.secure();
        } else {
            c.unsecure();
        }
        c.with_port(i32::from(port));
        c.authenticate_bearer(alice_token_str.clone());
        let slot = alice_slot.clone();
        c.with_request_hook(move |req| {
            if let Some(tok) = extract_id_param(req.url()) {
                *slot.lock().expect("lock") = Some(tok);
            }
        });
    })
    .await?;

    let bob_conn_token: Arc<Mutex<Option<String>>> = Arc::new(Mutex::new(None));
    let bob_slot = bob_conn_token.clone();
    let bob_token_str = bob_jwt.token.clone();
    let mut bob = SignalRClient::connect_with(&host, "hubs/enterprise", move |c| {
        if secure {
            c.secure();
        } else {
            c.unsecure();
        }
        c.with_port(i32::from(port));
        c.authenticate_bearer(bob_token_str.clone());
        let slot = bob_slot.clone();
        c.with_request_hook(move |req| {
            if let Some(tok) = extract_id_param(req.url()) {
                *slot.lock().expect("lock") = Some(tok);
            }
        });
    })
    .await?;

    let alice_refreshes: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let alice_refresh_notify = Arc::new(Notify::new());
    let ar = alice_refreshes.clone();
    let an = alice_refresh_notify.clone();
    let alice_refresh_reg = alice.register_typed(
        "AuthRefreshed",
        move |_ctx, (role, gen): (String, String)| {
            log::info!("[alice] AuthRefreshed callback: role={role}, gen={gen}");
            ar.lock().expect("lock").push(format!("{role}:{gen}"));
            an.notify_waiters();
        },
    );

    let (bob_inbox_tx, mut bob_inbox_rx) = mpsc::unbounded_channel::<(String, String)>();
    let bob_notifs: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let bob_notify = Arc::new(Notify::new());
    let bn_list = bob_notifs.clone();
    let bn = bob_notify.clone();
    let bob_tx = bob_inbox_tx;
    let bob_user_reg = bob.register_typed(
        "UserNotification",
        move |_ctx, (sender, msg): (String, String)| {
            log::info!("[bob] UserNotification from {sender}: {msg}");
            bn_list
                .lock()
                .expect("lock")
                .push(format!("{sender}:{msg}"));
            bn.notify_waiters();
            let _ = bob_tx.send((sender, msg));
        },
    );

    let bob_alerts: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let bob_alert_notify = Arc::new(Notify::new());
    let ba_list = bob_alerts.clone();
    let ba = bob_alert_notify.clone();
    let bob_alert_reg =
        bob.register_typed("AdminAlert", move |_ctx, (admin, msg): (String, String)| {
            log::info!("[bob] AdminAlert from {admin}: {msg}");
            ba_list.lock().expect("lock").push(format!("{admin}:{msg}"));
            ba.notify_waiters();
        });

    let bob_refresh_reg = bob.register_typed(
        "AuthRefreshed",
        move |_ctx, (role, gen): (String, String)| {
            log::info!("[bob] AuthRefreshed callback: role={role}, gen={gen}");
        },
    );

    // 3. Verify Alice's initial ClaimsPrincipal and that `#[authorize("Admin")]` rejects User role.
    let who: CallerIdentity = alice.invoke("WhoAmI".to_string()).await?;
    log::info!("alice WhoAmI (before refresh): {who:?}");
    assert_eq!(who.user_id, "alice");
    assert_eq!(who.role, "User");
    assert_eq!(who.token_generation, 1);
    assert!(!who.connection_id.is_empty());

    let admin_denied = alice
        .invoke_with_args::<(), _>("BroadcastAdminAlert".to_string(), |args| {
            args.argument("Should be rejected");
        })
        .await
        .expect_err("User role must be denied Admin policy");
    assert_eq!(admin_denied.kind(), ErrorKind::Hub);
    log::info!("alice BroadcastAdminAlert rejected before refresh: {admin_denied}");

    // 4. Targeted Clients.User("bob") notification.
    alice
        .invoke_with_args::<(), _>("NotifyUser".to_string(), |args| {
            args.argument("bob").argument("Direct alert for Bob");
        })
        .await?;
    wait_for_len(&bob_notifs, &bob_notify, 1).await?;
    assert_eq!(
        bob_notifs.lock().expect("lock")[0],
        "alice:Direct alert for Bob"
    );

    // 5. Negative `POST /hubs/enterprise/refresh` checks:
    let alice_tok = alice_conn_token
        .lock()
        .expect("lock")
        .clone()
        .ok_or("failed to capture Alice's connectionToken")?;
    let bob_tok = bob_conn_token
        .lock()
        .expect("lock")
        .clone()
        .ok_or("failed to capture Bob's connectionToken")?;

    // 5a. Query-only `?id=` without `X-SignalR-Connection-Token` header -> 400 Bad Request.
    let (st_400, _) = send_http_post(
        &host,
        port,
        &format!("/hubs/enterprise/refresh?id={alice_tok}"),
        &[("authorization", format!("Bearer {}", alice_jwt_v1.token))],
        Vec::new(),
    )
    .await?;
    assert_eq!(st_400, StatusCode::BAD_REQUEST);
    log::info!("query-only /refresh rejected with 400 Bad Request as required");

    // 5b. Cross-user refresh (Bob's JWT on Alice's connection) -> 403 Forbidden.
    let (st_403, _) = send_http_post(
        &host,
        port,
        "/hubs/enterprise/refresh",
        &[
            ("x-signalr-connection-token", alice_tok.clone()),
            ("authorization", format!("Bearer {}", bob_jwt.token)),
        ],
        Vec::new(),
    )
    .await?;
    assert_eq!(st_403, StatusCode::FORBIDDEN);
    log::info!("cross-user /refresh rejected with 403 Forbidden as required");

    // 6. Valid `POST /hubs/enterprise/refresh` elevating Alice to Admin (gen=2) on the live socket!
    let alice_jwt_v2 = fetch_jwt(&host, port, "alice", "Admin", 2).await?;
    let (st_200, refresh_body) = send_http_post(
        &host,
        port,
        "/hubs/enterprise/refresh",
        &[
            ("x-signalr-connection-token", alice_tok.clone()),
            ("authorization", format!("Bearer {}", alice_jwt_v2.token)),
        ],
        Vec::new(),
    )
    .await?;
    assert_eq!(st_200, StatusCode::OK);
    let refresh_json: serde_json::Value = serde_json::from_slice(&refresh_body)?;
    log::info!("POST /hubs/enterprise/refresh succeeded: {refresh_json}");
    assert!(refresh_json.get("tokenLifetimeSeconds").is_some());

    // Wait for `Hub::on_authentication_refreshed` notification.
    wait_for_len(&alice_refreshes, &alice_refresh_notify, 1).await?;
    assert_eq!(alice_refreshes.lock().expect("lock")[0], "Admin:2");

    // 7. Re-check WhoAmI and call `#[authorize("Admin")] BroadcastAdminAlert` — now succeeds!
    let who_after: CallerIdentity = alice.invoke("WhoAmI".to_string()).await?;
    log::info!("alice WhoAmI (after refresh): {who_after:?}");
    assert_eq!(who_after.role, "Admin");
    assert_eq!(who_after.token_generation, 2);

    alice
        .invoke_with_args::<(), _>("BroadcastAdminAlert".to_string(), |args| {
            args.argument("Cluster maintenance complete");
        })
        .await?;
    wait_for_len(&bob_alerts, &bob_alert_notify, 1).await?;
    assert_eq!(
        bob_alerts.lock().expect("lock")[0],
        "alice:Cluster maintenance complete"
    );

    log::info!("05-auth-jwt-and-refresh live verification PASSED!");

    if once_mode {
        alice_refresh_reg.unregister();
        bob_refresh_reg.unregister();
        bob_user_reg.unregister();
        bob_alert_reg.unregister();
        alice.stop().await;
        bob.stop().await;
        return Ok(());
    }

    // Drain initial message sent during showcase before entering interactive responder loop.
    while bob_inbox_rx.try_recv().is_ok() {}

    log::info!(
        "Rust peers 'alice' (Admin) and 'bob' (User) staying online with automatic JWT rotation via POST /refresh... (Ctrl+C to stop)"
    );

    let mut alice_gen = 2u32;
    let mut bob_gen = 1u32;
    let mut refresh_tick = tokio::time::interval(Duration::from_secs(45));
    refresh_tick.tick().await;
    let ctrl_c = tokio::signal::ctrl_c();
    tokio::pin!(ctrl_c);

    loop {
        tokio::select! {
            _ = &mut ctrl_c => {
                log::info!("shutdown signal received, disconnecting auth clients...");
                break;
            }
            Some((sender, msg)) = bob_inbox_rx.recv() => {
                if sender != "bob" && sender != "alice" {
                    let reply = format!("Ack from Rust user 'bob': received \"{msg}\"");
                    if let Err(err) = bob
                        .invoke_with_args::<(), _>("NotifyUser".to_string(), |args| {
                            args.argument(&sender).argument(&reply);
                        })
                        .await
                    {
                        log::warn!("[bob] failed to reply to {sender}: {err}");
                    }
                }
            }
            _ = refresh_tick.tick() => {
                alice_gen += 1;
                bob_gen += 1;
                if let Ok(a_jwt) = fetch_jwt(&host, port, "alice", "Admin", alice_gen).await {
                    let _ = send_http_post(
                        &host,
                        port,
                        "/hubs/enterprise/refresh",
                        &[
                            ("x-signalr-connection-token", alice_tok.clone()),
                            ("authorization", format!("Bearer {}", a_jwt.token)),
                        ],
                        Vec::new(),
                    )
                    .await;
                }
                if let Ok(b_jwt) = fetch_jwt(&host, port, "bob", "User", bob_gen).await {
                    let _ = send_http_post(
                        &host,
                        port,
                        "/hubs/enterprise/refresh",
                        &[
                            ("x-signalr-connection-token", bob_tok.clone()),
                            ("authorization", format!("Bearer {}", b_jwt.token)),
                        ],
                        Vec::new(),
                    )
                    .await;
                }
                log::info!(
                    "[auth-rotation] rotated live JWTs via POST /refresh (alice=Admin gen={alice_gen}, bob=User gen={bob_gen})"
                );
            }
        }
    }

    alice_refresh_reg.unregister();
    bob_refresh_reg.unregister();
    bob_user_reg.unregister();
    bob_alert_reg.unregister();
    alice.stop().await;
    bob.stop().await;
    Ok(())
}
