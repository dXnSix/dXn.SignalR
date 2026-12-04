import { describe, expect, it } from "vitest";
import * as signalR from "@microsoft/signalr";
import { MessagePackHubProtocol } from "@microsoft/signalr-protocol-msgpack";

const serviceUrl = process.env.DXN_SIGNALR_E2E_SERVICE_URL;
const serverKind = process.env.DXN_SIGNALR_E2E_SERVER ?? "rust";

if (!serviceUrl) {
  throw new Error(
    "DXN_SIGNALR_E2E_SERVICE_URL is not set; run through Aspire (`dotnet test dotnet/dXn.SignalR.E2E.Tests --filter Category=ServerInterop`).",
  );
}

function buildConnection(
  hubPath: string,
  protocol: "json" | "messagepack",
  options: signalR.IHttpConnectionOptions = {},
): signalR.HubConnection {
  const builder = new signalR.HubConnectionBuilder()
    .withUrl(`${serviceUrl}${hubPath}`, options)
    .configureLogging(signalR.LogLevel.Warning);
  if (protocol === "messagepack") {
    builder.withHubProtocol(new MessagePackHubProtocol());
  }
  return builder.build();
}

function waitForEvent<T>(
  connection: signalR.HubConnection,
  methodName: string,
  timeoutMs = 10_000,
): Promise<T> {
  const promise = new Promise<T>((resolve, reject) => {
    const timer = setTimeout(
      () => reject(new Error(`Timed out waiting for '${methodName}'`)),
      timeoutMs,
    );
    connection.on(methodName, (...args: unknown[]) => {
      clearTimeout(timer);
      resolve((args.length === 1 ? args[0] : args) as T);
    });
  });
  // Prevent unhandled rejection noise if an earlier assertion in the same test fails first.
  promise.catch(() => {});
  return promise;
}

describe(`@microsoft/signalr JS client interop against ${serverKind}`, () => {
  for (const protocol of ["json", "messagepack"] as const) {
    it(`WebSockets invoke, errors, groups, broadcast, streaming & upload (${protocol})`, async () => {
      const primary = buildConnection("/test", protocol, {
        transport: signalR.HttpTransportType.WebSockets,
      });
      const peer = buildConnection("/test", protocol, {
        transport: signalR.HttpTransportType.WebSockets,
      });

      const broadcastPromise = waitForEvent<string>(peer, "ReceiveBroadcast");
      const groupPromise = waitForEvent<[string, string]>(peer, "ReceiveGroupMessage");

      await primary.start();
      await peer.start();
      try {
        expect(await primary.invoke<string>("Echo", `hello-js-${protocol}`)).toBe(
          `hello-js-${protocol}`,
        );
        expect(await primary.invoke<number>("Add", 14, 28)).toBe(42);

        await expect(
          primary.invoke("ThrowHubException", "js-hub-error"),
        ).rejects.toThrow(/js-hub-error/);

        await peer.invoke("JoinGroup", `js-room-${protocol}`);
        await primary.invoke("SendToGroup", `js-room-${protocol}`, "hello-group-js");
        expect(await groupPromise).toEqual([`js-room-${protocol}`, "hello-group-js"]);

        await primary.invoke("BroadcastAll", `broadcast-${protocol}`);
        expect(await broadcastPromise).toBe(`broadcast-${protocol}`);

        // Server-to-client streaming
        const items: number[] = [];
        await new Promise<void>((resolve, reject) => {
          primary.stream<number>("CounterStream", 5, 1).subscribe({
            next: (item) => items.push(item),
            error: reject,
            complete: resolve,
          });
        });
        expect(items).toEqual([1, 2, 3, 4, 5]);

        // Client-to-server upload streaming
        const subject = new signalR.Subject<number>();
        const sumPromise = primary.invoke<number>("SumStream", subject);
        subject.next(3);
        subject.next(7);
        subject.next(11);
        subject.complete();
        expect(await sumPromise).toBe(21);
      } finally {
        await primary.stop();
        await peer.stop();
      }
    });

    it(`skipNegotiation direct WebSocket (${protocol})`, async () => {
      const directPath = serverKind === "rust" ? "/test-direct" : "/test";
      const direct = buildConnection(directPath, protocol, {
        transport: signalR.HttpTransportType.WebSockets,
        skipNegotiation: true,
      });
      await direct.start();
      try {
        expect(await direct.invoke<number>("Add", 20, 22)).toBe(42);
      } finally {
        await direct.stop();
      }
    });

    it(`/test-connected greeting and /test-auth Bearer token (${protocol})`, async () => {
      const connected = buildConnection("/test-connected", protocol, {
        transport: signalR.HttpTransportType.WebSockets,
      });
      const greetingPromise = waitForEvent<string>(connected, "connected");
      await connected.start();
      try {
        const greetedId = await greetingPromise;
        expect(greetedId.length).toBeGreaterThan(0);
      } finally {
        await connected.stop();
      }

      const auth = buildConnection("/test-auth", protocol, {
        transport: signalR.HttpTransportType.WebSockets,
        accessTokenFactory: () => "e2e-token",
      });
      await auth.start();
      try {
        expect(await auth.invoke<string>("Echo", "auth-js-ok")).toBe("auth-js-ok");
      } finally {
        await auth.stop();
      }
    });
  }

  if (serverKind === "rust") {
    it("Long Polling and Server-Sent Events transports against Rust Tokio server", async () => {
      const lp = buildConnection("/test-longpolling", "json", {
        transport: signalR.HttpTransportType.LongPolling,
      });
      await lp.start();
      try {
        expect(await lp.invoke<number>("Add", 10, 5)).toBe(15);
      } finally {
        await lp.stop();
      }

      const sse = buildConnection("/test-no-websockets", "json", {
        transport: signalR.HttpTransportType.ServerSentEvents,
      });
      await sse.start();
      try {
        expect(await sse.invoke<string>("Echo", "sse-js-ok")).toBe("sse-js-ok");
      } finally {
        await sse.stop();
      }
    });
  }

  if (serverKind === "cloudflare") {
    it("Cloudflare sharded DO hub fan-out and internal __dispatch protection", async () => {
      const blocked = await fetch(`${serviceUrl}/__dispatch`, { method: "POST" });
      expect([403, 404]).toContain(blocked.status);

      const shardA = buildConnection("/hubs/sharded/js-a", "json", {
        transport: signalR.HttpTransportType.WebSockets,
      });
      const shardB = buildConnection("/hubs/sharded/js-b", "json", {
        transport: signalR.HttpTransportType.WebSockets,
      });
      const aMsg = waitForEvent<string>(shardA, "ReceiveBroadcast");
      const bMsg = waitForEvent<string>(shardB, "ReceiveBroadcast");

      await shardA.start();
      await shardB.start();
      try {
        const res = await fetch(`${serviceUrl}/e2e/hub-context/broadcast`, {
          method: "POST",
          headers: { "content-type": "application/json" },
          body: JSON.stringify({
            method: "ReceiveBroadcast",
            args: ["js-multi-shard"],
            message: "js-multi-shard",
            shard: null,
          }),
        });
        const bodyText = res.ok ? "" : await res.text();
        expect(res.ok, `POST /e2e/hub-context/broadcast failed (${res.status}): ${bodyText}`).toBe(
          true,
        );
        expect(await aMsg).toBe("js-multi-shard");
        expect(await bMsg).toBe("js-multi-shard");
      } finally {
        await shardA.stop();
        await shardB.stop();
      }
    });
  }
});
