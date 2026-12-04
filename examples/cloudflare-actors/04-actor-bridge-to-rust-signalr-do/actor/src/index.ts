import {
  Actor,
  Persist,
  handler,
  isErrorRetryable,
  tryN,
  type ActorConfiguration,
  type ActorState,
} from "@cloudflare/actors";

export interface Env {
  OrderWorkflowActor: DurableObjectNamespace<OrderWorkflowActor>;
  RUST_SIGNALR_URL: string;
  BRIDGE_TOKEN?: string;
}

interface WorkflowMetrics {
  ordersCreated: number;
  dispatchesSent: number;
  followUpsFired: number;
}

interface CreateOrderRequest {
  orderId: string;
  customer: string;
  topic: string;
  totalCents: number;
  shard?: string;
}

interface UpdateOrderRequest {
  orderId: string;
  status: string;
  shard?: string;
}

interface FollowUpAlarmPayload {
  orderId: string;
  customer: string;
  topic: string;
  shard: string;
}

/**
 * Wire-compatible TypeScript representation of `dxn_signalr_cloudflare::HubControlCommand`.
 * `EncodedArg` in `dxn-signalr-server` is `#[serde(untagged)]`, so JSON values serialize directly
 * inside `args` and are automatically re-encoded into both JSON and MessagePack by `SignalRHubDO`.
 */
type HubControlCommand =
  | {
      cmd: "send_all";
      method: string;
      args: unknown[];
    }
  | {
      cmd: "send_group";
      group: string;
      method: string;
      args: unknown[];
    };

interface BridgeDispatchEnvelope {
  shard: string;
  command: HubControlCommand;
}

const WORKFLOW_MIGRATIONS: Actor<Env>["storage"]["migrations"] = [
  {
    idMonotonicInc: 1,
    description: "Create orders and dispatch_audit tables",
    sql: `
      CREATE TABLE IF NOT EXISTS orders (
        order_id TEXT PRIMARY KEY,
        customer TEXT NOT NULL,
        topic TEXT NOT NULL,
        total_cents INTEGER NOT NULL,
        status TEXT NOT NULL,
        created_at TEXT NOT NULL
      );
      CREATE TABLE IF NOT EXISTS dispatch_audit (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        order_id TEXT NOT NULL,
        method TEXT NOT NULL,
        shard TEXT NOT NULL,
        status_code INTEGER NOT NULL,
        dispatched_at TEXT NOT NULL
      );
    `,
  },
];

/**
 * Domain workflow Actor built with `@cloudflare/actors`.
 *
 * Owns SQLite domain tables, `@Persist` workflow counters, and multi-alarm follow-up scheduling,
 * while delegating high-throughput JSON + MessagePack SignalR fan-out to the paired Rust
 * `dxn-signalr-cloudflare` (`SignalRHubDO`) Worker via `HubControlCommand` dispatch.
 */
export class OrderWorkflowActor extends Actor<Env> {
  @Persist
  metrics: WorkflowMetrics = {
    ordersCreated: 0,
    dispatchesSent: 0,
    followUpsFired: 0,
  };

  static override configuration = (_request?: Request): ActorConfiguration => ({});

  static override async nameFromRequest(request: Request): Promise<string> {
    const url = new URL(request.url);
    return url.searchParams.get("tenant") ?? "default";
  }

  constructor(ctx?: ActorState, env?: Env) {
    super(ctx, env);
    this.storage.migrations = WORKFLOW_MIGRATIONS;
    if (ctx) {
      ctx.blockConcurrencyWhile(async () => {
        await this.storage.runMigrations();
      });
    }
  }

  protected override async onInit(): Promise<void> {
    await this.storage.runMigrations();
  }

  protected override async onRequest(request: Request): Promise<Response> {
    const url = new URL(request.url);

    if (request.method === "GET" && url.pathname === "/") {
      return new Response(
        JSON.stringify({
          example: "04-actor-bridge-to-rust-signalr-do",
          role: "actor-order-workflow",
          status: "ready",
          orders: "/orders",
          health: "/health",
        }),
        {
          status: 200,
          headers: { "Content-Type": "application/json; charset=utf-8" },
        },
      );
    }

    if (request.method === "GET" && url.pathname === "/health") {
      return new Response("ok", { status: 200 });
    }

    if (request.method === "GET" && url.pathname === "/api/config") {
      return Response.json({
        example: "04-actor-bridge-to-rust-signalr-do",
        actorName: this.name ?? "default",
        rustSignalrUrl: this.env.RUST_SIGNALR_URL?.replace(/\/+$/, "") ?? "",
        defaultShard: "events-default",
        defaultTopic: "orders-eu",
      });
    }

    if (request.method === "POST" && url.pathname === "/orders/update") {
      const body = (await request.json()) as UpdateOrderRequest;
      const orderId = String(body.orderId ?? "").trim();
      const status = String(body.status ?? "").trim();
      if (!orderId || !status) {
        return Response.json({ error: "orderId and status are required" }, { status: 400 });
      }

      const existing = this.sql<{
        order_id: string;
        customer: string;
        topic: string;
        total_cents: number;
      }>`
        SELECT order_id, customer, topic, total_cents
        FROM orders
        WHERE order_id = ${orderId}
      `;
      if (existing.length === 0) {
        return Response.json({ error: `Order '${orderId}' not found` }, { status: 404 });
      }

      const row = existing[0];
      const shard = body.shard ?? "events-default";
      const updatedAt = new Date().toISOString();

      this.sql`
        UPDATE orders
        SET status = ${status}
        WHERE order_id = ${orderId}
      `;

      const eventPayload = {
        orderId: row.order_id,
        customer: row.customer,
        topic: row.topic,
        totalCents: row.total_cents,
        status,
        source: "cloudflare-actors-update",
        emittedAt: updatedAt,
      };

      const dispatchStatus = await this.dispatchToRustSignalR(row.order_id, {
        shard,
        command: {
          cmd: "send_group",
          group: row.topic,
          method: "OrderEvent",
          args: [eventPayload],
        },
      });

      return Response.json({
        orderId: row.order_id,
        status,
        dispatchStatus,
        metrics: this.metrics,
      });
    }

    if (request.method === "POST" && url.pathname === "/orders") {
      const body = (await request.json()) as CreateOrderRequest;
      const shard = body.shard ?? "events-default";
      const createdAt = new Date().toISOString();

      this.sql`
        INSERT INTO orders (order_id, customer, topic, total_cents, status, created_at)
        VALUES (${body.orderId}, ${body.customer}, ${body.topic}, ${body.totalCents}, 'accepted', ${createdAt})
        ON CONFLICT(order_id) DO UPDATE
          SET customer = ${body.customer},
              topic = ${body.topic},
              total_cents = ${body.totalCents},
              status = 'accepted',
              created_at = ${createdAt}
      `;
      this.metrics.ordersCreated += 1;

      const eventPayload = {
        orderId: body.orderId,
        customer: body.customer,
        topic: body.topic,
        totalCents: body.totalCents,
        status: "accepted",
        source: "cloudflare-actors-http",
        emittedAt: createdAt,
      };

      const dispatchStatus = await this.dispatchToRustSignalR(body.orderId, {
        shard,
        command: {
          cmd: "send_group",
          group: body.topic,
          method: "OrderEvent",
          args: [eventPayload],
        },
      });

      const followUp = await this.alarms.schedule<FollowUpAlarmPayload>(2, "onOrderFollowUp", {
        orderId: body.orderId,
        customer: body.customer,
        topic: body.topic,
        shard,
      });

      return Response.json(
        {
          orderId: body.orderId,
          dispatchStatus,
          followUpScheduleId: followUp.id,
          followUpEpoch: followUp.time,
          metrics: this.metrics,
        },
        { status: 201 },
      );
    }

    if (request.method === "GET" && url.pathname === "/orders") {
      const orders = this.sql<{
        order_id: string;
        customer: string;
        topic: string;
        total_cents: number;
        status: string;
        created_at: string;
      }>`
        SELECT order_id, customer, topic, total_cents, status, created_at
        FROM orders
        ORDER BY created_at DESC
        LIMIT 25
      `;
      const audits = this.sql<{
        id: number;
        order_id: string;
        method: string;
        shard: string;
        status_code: number;
        dispatched_at: string;
      }>`
        SELECT id, order_id, method, shard, status_code, dispatched_at
        FROM dispatch_audit
        ORDER BY id DESC
        LIMIT 25
      `;

      return Response.json({
        actorName: this.name ?? "default",
        metrics: this.metrics,
        orders: orders.map((row) => ({
          orderId: row.order_id,
          customer: row.customer,
          topic: row.topic,
          totalCents: row.total_cents,
          status: row.status,
          createdAt: row.created_at,
        })),
        dispatchAuditCount: audits.length,
        dispatchAudits: audits.map((a) => ({
          id: a.id,
          orderId: a.order_id,
          method: a.method,
          shard: a.shard,
          statusCode: a.status_code,
          dispatchedAt: a.dispatched_at,
        })),
      });
    }

    return new Response("Not Found", { status: 404 });
  }

  /**
   * Alarm callback scheduled 2 seconds after order creation. Transitions the order to
   * `"fulfilled"` in SQLite and pushes `OrderFollowUp` through the Rust `SignalRHubDO`.
   */
  async onOrderFollowUp(payload: FollowUpAlarmPayload): Promise<void> {
    await this.storage.runMigrations();
    const fulfilledAt = new Date().toISOString();

    this.sql`
      UPDATE orders
      SET status = 'fulfilled'
      WHERE order_id = ${payload.orderId}
    `;
    this.metrics.followUpsFired += 1;

    const followUpEvent = {
      orderId: payload.orderId,
      customer: payload.customer,
      topic: payload.topic,
      status: "fulfilled",
      source: "cloudflare-actors-alarm",
      emittedAt: fulfilledAt,
    };

    await this.dispatchToRustSignalR(payload.orderId, {
      shard: payload.shard,
      command: {
        cmd: "send_group",
        group: payload.topic,
        method: "OrderFollowUp",
        args: [followUpEvent],
      },
    });
  }

  private async dispatchToRustSignalR(
    orderId: string,
    envelope: BridgeDispatchEnvelope,
  ): Promise<number> {
    const baseUrl = this.env.RUST_SIGNALR_URL?.replace(/\/+$/, "");
    if (!baseUrl) {
      throw new Error("RUST_SIGNALR_URL binding is required on OrderWorkflowActor");
    }

    const headers = new Headers({
      "Content-Type": "application/json",
    });
    if (this.env.BRIDGE_TOKEN) {
      headers.set("X-Bridge-Token", this.env.BRIDGE_TOKEN);
    }

    const response = await tryN(
      3,
      async () => {
        const res = await fetch(`${baseUrl}/internal/bridge/dispatch`, {
          method: "POST",
          headers,
          body: JSON.stringify(envelope),
        });
        if (res.status >= 500) {
          throw new Error(`Rust SignalR DO bridge returned HTTP ${res.status}`);
        }
        return res;
      },
      {
        baseDelayMs: 100,
        maxDelayMs: 500,
        isRetryable: (err) => isErrorRetryable(err) || err instanceof Error,
      },
    );

    const dispatchedAt = new Date().toISOString();
    this.sql`
      INSERT INTO dispatch_audit (order_id, method, shard, status_code, dispatched_at)
      VALUES (${orderId}, ${envelope.command.method}, ${envelope.shard}, ${response.status}, ${dispatchedAt})
    `;

    if (!response.ok) {
      const detail = await response.text();
      throw new Error(`Bridge dispatch failed (${response.status}): ${detail}`);
    }

    this.metrics.dispatchesSent += 1;
    return response.status;
  }
}

export default handler(OrderWorkflowActor);
