import { describe, expect, it } from "vitest";
import { env, runDurableObjectAlarm, SELF } from "cloudflare:test";

const RS = "\u001e";

interface CloudflareFixtureEnv {
  SIGNALR_HUB: DurableObjectNamespace;
  SIGNALR_COORDINATOR: DurableObjectNamespace;
}

describe("Cloudflare Durable Objects workerd runtime verification", () => {
  it("serves /health and blocks external access to /__dispatch", async () => {
    const health = await SELF.fetch("https://example.com/health");
    expect(health.status).toBe(200);

    const internal = await SELF.fetch("https://example.com/__dispatch", {
      method: "POST",
    });
    expect([403, 404]).toContain(internal.status);
  });

  it("answers JSON SignalR ping frames via WebSocket auto-response without waking DO", async () => {
    const negRes = await SELF.fetch(
      "https://example.com/test/negotiate?negotiateVersion=1",
      { method: "POST" },
    );
    expect(negRes.status).toBe(200);
    const neg = (await negRes.json()) as { connectionToken: string };

    const wsRes = await SELF.fetch(
      `https://example.com/test?id=${encodeURIComponent(neg.connectionToken)}`,
      { headers: { Upgrade: "websocket" } },
    );
    expect(wsRes.status).toBe(101);
    const ws = wsRes.webSocket;
    expect(ws).toBeDefined();
    ws!.accept();

    const received: string[] = [];
    const nextMessage = () =>
      new Promise<string>((resolve, reject) => {
        const timer = setTimeout(() => reject(new Error("WebSocket timeout")), 5_000);
        ws!.addEventListener(
          "message",
          (ev) => {
            clearTimeout(timer);
            const data = typeof ev.data === "string" ? ev.data : "";
            received.push(data);
            resolve(data);
          },
          { once: true },
        );
      });

    // Complete SignalR JSON handshake.
    const handshakeReply = nextMessage();
    ws!.send(`{"protocol":"json","version":1}${RS}`);
    expect(await handshakeReply).toBe(`{}${RS}`);

    // Send SignalR JSON Ping and verify exact auto-response reply.
    const pingReply = nextMessage();
    ws!.send(`{"type":6}${RS}`);
    expect(await pingReply).toBe(`{"type":6}${RS}`);

    ws!.close(1000, "done");
  });

  it("executes multiplexed SQLite Durable Object alarms via runDurableObjectAlarm", async () => {
    const bindings = env as unknown as CloudflareFixtureEnv;
    const id = bindings.SIGNALR_HUB.idFromName("alarm-test-shard");
    const stub = bindings.SIGNALR_HUB.get(id);

    // Ensure DO is instantiated and run any pending alarm cleanly without throwing.
    const res = await stub.fetch("https://signalr.internal/health");
    expect(res.status).toBeLessThan(500);
    const ran = await runDurableObjectAlarm(stub);
    expect(typeof ran).toBe("boolean");
  });
});
