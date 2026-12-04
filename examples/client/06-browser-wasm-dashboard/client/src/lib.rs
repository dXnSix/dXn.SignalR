use std::cell::RefCell;

use dxn_signalr_client::SignalRClient;
use serde::{Deserialize, Serialize};
use wasm_bindgen::prelude::*;

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
struct DashboardMetric {
    sequence: u64,
    cpu_percent: f64,
    requests_per_sec: u32,
    p95_latency_ms: f64,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
struct DashboardEvent {
    kind: String,
    message: String,
}

thread_local! {
    static CLIENT: RefCell<Option<SignalRClient>> = const { RefCell::new(None) };
}

#[wasm_bindgen(start)]
pub fn init_panic_hook() {
    console_error_panic_hook::set_once();
}

fn parse_endpoint(url: &str) -> Result<(bool, String, Option<i32>), String> {
    let (secure, rest) = if let Some(rest) = url.strip_prefix("https://") {
        (true, rest)
    } else if let Some(rest) = url.strip_prefix("http://") {
        (false, rest)
    } else {
        return Err(format!(
            "Base URL must start with http:// or https://: {url}"
        ));
    };
    let authority = rest.split('/').next().unwrap_or_default();
    let (host, port) = match authority.rsplit_once(':') {
        Some((h, p)) => (
            h.to_string(),
            Some(
                p.parse::<i32>()
                    .map_err(|e| format!("Invalid port in URL {url}: {e}"))?,
            ),
        ),
        None => (authority.to_string(), None),
    };
    if host.is_empty() {
        return Err(format!("Missing host in URL: {url}"));
    }
    Ok((secure, host, port))
}

fn set_text(element_id: &str, text: &str) {
    if let Some(window) = web_sys::window() {
        if let Some(document) = window.document() {
            if let Some(el) = document.get_element_by_id(element_id) {
                el.set_text_content(Some(text));
            }
        }
    }
}

fn set_attr(element_id: &str, name: &str, value: &str) {
    if let Some(window) = web_sys::window() {
        if let Some(document) = window.document() {
            if let Some(el) = document.get_element_by_id(element_id) {
                let _ = el.set_attribute(name, value);
            }
        }
    }
}

fn set_status_badge(label: &str, badge_class: &str) {
    set_text("connection-status", label);
    set_attr("connection-status", "class", badge_class);
}

fn prepend_feed_item(text: &str) {
    let Some(window) = web_sys::window() else {
        return;
    };
    let Some(document) = window.document() else {
        return;
    };
    let Some(feed) = document.get_element_by_id("event-feed") else {
        return;
    };
    let Ok(li) = document.create_element("li") else {
        return;
    };
    li.set_text_content(Some(text));

    if let Some(first_child) = feed.first_child() {
        let _ = feed.insert_before(&li, Some(&first_child));
    } else {
        let _ = feed.append_child(&li);
    }

    while feed.child_element_count() > 30 {
        if let Some(last) = feed.last_child() {
            let _ = feed.remove_child(&last);
        } else {
            break;
        }
    }
}

fn render_metric(metric: &DashboardMetric) {
    set_text("metric-cpu", &format!("{:.1}%", metric.cpu_percent));
    set_text("metric-rps", &metric.requests_per_sec.to_string());
    set_text(
        "metric-latency",
        &format!("{:.1} ms", metric.p95_latency_ms),
    );
    set_text("metric-seq", &format!("#{}", metric.sequence));

    let cpu_pct = metric.cpu_percent.clamp(0.0, 100.0);
    set_attr("bar-cpu", "style", &format!("width: {cpu_pct:.1}%"));
    let rps_pct = ((f64::from(metric.requests_per_sec) / 2000.0) * 100.0).clamp(5.0, 100.0);
    set_attr("bar-rps", "style", &format!("width: {rps_pct:.1}%"));
    let lat_pct = ((metric.p95_latency_ms / 20.0) * 100.0).clamp(5.0, 100.0);
    set_attr("bar-latency", "style", &format!("width: {lat_pct:.1}%"));
}

/// Connects the browser WASM `dxn-signalr-client` to `/dashboard` using either `"json"` or
/// `"messagepack"`, registers live DOM-updating callbacks, and returns the negotiated connection ID.
#[wasm_bindgen]
pub async fn connect_dashboard(base_url: String, protocol: String) -> Result<String, JsValue> {
    let previous = CLIENT.with(|slot| slot.borrow_mut().take());
    if let Some(prev) = previous {
        prev.stop().await;
    }

    let (secure, host, port) = parse_endpoint(&base_url).map_err(|e| JsValue::from_str(&e))?;
    let use_messagepack = match protocol.as_str() {
        "messagepack" => true,
        "json" => false,
        other => {
            return Err(JsValue::from_str(&format!(
                "Unsupported protocol '{other}': expected 'json' or 'messagepack'"
            )));
        }
    };

    set_status_badge("Connecting via Rust WASM...", "badge badge-warn");

    let mut client = SignalRClient::new(&host, "dashboard", |c| {
        if secure {
            c.secure();
        } else {
            c.unsecure();
        }
        if let Some(port) = port {
            c.with_port(port);
        }
        if use_messagepack {
            c.with_messagepack_protocol();
        }
    })
    .map_err(|e| JsValue::from_str(&format!("Client configuration failed: {e}")))?;

    let _on_metric =
        client.register_typed("ReceiveMetric", |_ctx, (metric,): (DashboardMetric,)| {
            render_metric(&metric);
        });

    let _on_event = client.register_typed("ReceiveEvent", |_ctx, (event,): (DashboardEvent,)| {
        prepend_feed_item(&format!("[{}] {}", event.kind, event.message));
    });

    let _on_closed = client.on_closed(|error| match error {
        Some(err) => {
            set_status_badge("Closed (error)", "badge badge-danger");
            prepend_feed_item(&format!("[closed] {err}"));
        }
        None => {
            set_status_badge("Disconnected", "badge badge-idle");
        }
    });

    client
        .start()
        .await
        .map_err(|e| JsValue::from_str(&format!("Failed to connect: {e}")))?;

    let conn_id = client
        .connection_id()
        .unwrap_or_else(|| "direct-websocket".to_string());
    set_status_badge(
        &format!("Connected ({protocol}) — {conn_id}"),
        "badge badge-ok",
    );
    set_text(
        "active-protocol",
        if use_messagepack {
            "Wire: MessagePack (Binary)"
        } else {
            "Wire: JSON (Text)"
        },
    );
    prepend_feed_item(&format!(
        "[connected] Rust WASM dxn-signalr-client connected (protocol={protocol}, id={conn_id})"
    ));

    if let Ok(snapshot) = client
        .invoke::<DashboardMetric>("GetSnapshot".to_string())
        .await
    {
        render_metric(&snapshot);
    }

    CLIENT.with(|slot| *slot.borrow_mut() = Some(client));
    Ok(conn_id)
}

/// Invokes `GetSnapshot` over the active WASM SignalR connection and updates the metric cards.
#[wasm_bindgen]
pub async fn fetch_snapshot() -> Result<u64, JsValue> {
    let mut client = CLIENT
        .with(|slot| slot.borrow().clone())
        .ok_or_else(|| JsValue::from_str("Not connected to SignalR hub"))?;

    let snapshot: DashboardMetric = client
        .invoke("GetSnapshot".to_string())
        .await
        .map_err(|e| JsValue::from_str(&format!("GetSnapshot failed: {e}")))?;

    render_metric(&snapshot);
    prepend_feed_item(&format!(
        "[snapshot] tick #{} cpu={:.1}% rps={} p95={:.1}ms",
        snapshot.sequence, snapshot.cpu_percent, snapshot.requests_per_sec, snapshot.p95_latency_ms
    ));
    Ok(snapshot.sequence)
}

/// Sends a typed RPC `Ping` invocation over the live browser WebSocket and returns the reply.
#[wasm_bindgen]
pub async fn send_ping(note: String) -> Result<String, JsValue> {
    let mut client = CLIENT
        .with(|slot| slot.borrow().clone())
        .ok_or_else(|| JsValue::from_str("Not connected to SignalR hub"))?;

    let reply: String = client
        .invoke_with_args("Ping".to_string(), |args| {
            args.argument(&note);
        })
        .await
        .map_err(|e| JsValue::from_str(&format!("Ping failed: {e}")))?;

    prepend_feed_item(&format!("[reply] {reply}"));
    Ok(reply)
}

/// Broadcasts a message to every connected browser tab via `BroadcastMessage`.
#[wasm_bindgen]
pub async fn send_broadcast(sender: String, text: String) -> Result<(), JsValue> {
    let mut client = CLIENT
        .with(|slot| slot.borrow().clone())
        .ok_or_else(|| JsValue::from_str("Not connected to SignalR hub"))?;

    client
        .send_with_args("BroadcastMessage".to_string(), |args| {
            args.argument(&sender).argument(&text);
        })
        .await
        .map_err(|e| JsValue::from_str(&format!("BroadcastMessage failed: {e}")))?;

    Ok(())
}

/// Gracefully closes the active browser SignalR connection.
#[wasm_bindgen]
pub async fn disconnect_dashboard() -> Result<(), JsValue> {
    let active = CLIENT.with(|slot| slot.borrow_mut().take());
    if let Some(client) = active {
        client.stop().await;
    }
    set_status_badge("Disconnected", "badge badge-idle");
    prepend_feed_item("[disconnected] closed cleanly by user");
    Ok(())
}
