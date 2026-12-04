import {
  Actor,
  Persist,
  handler,
  type ActorConfiguration,
  type ActorState,
} from "@cloudflare/actors";
import type { Schedule } from "@cloudflare/actors/alarms";
import {
  SIGNALR_HANDSHAKE_OK,
  SIGNALR_PING_FRAME,
  corsHeaders,
  createNegotiateResponse,
  encodeCompletion,
  encodeCompletionError,
  encodeInvocation,
  readAttachment,
  sendSignalRFrame,
  splitSignalRRecords,
  writeAttachment,
  type SignalRHandshakeRequest,
  type SignalRInboundMessage,
} from "./signalr";

export interface Env {
  AlertSchedulerActor: DurableObjectNamespace<AlertSchedulerActor>;
}

interface AlertCounters {
  alertsFired: number;
  heartbeatsFired: number;
}

interface AlertAlarmPayload {
  channel: string;
  message: string;
  kind: "delayed" | "scheduled";
}

interface HeartbeatAlarmPayload {
  channel: string;
  cron: string;
}

interface FiredAlertRecord {
  id: number;
  scheduleId: string;
  channel: string;
  kind: string;
  message: string;
  firedAt: string;
}

interface ScheduleSummary {
  id: string;
  type: "scheduled" | "delayed" | "cron";
  callback: string;
  time: number;
  cron?: string;
}

const ALERT_MIGRATIONS: Actor<Env>["storage"]["migrations"] = [
  {
    idMonotonicInc: 1,
    description: "Create alert_subscriptions and fired_alerts tables",
    sql: `
      CREATE TABLE IF NOT EXISTS alert_subscriptions (
        connection_id TEXT NOT NULL,
        channel TEXT NOT NULL,
        subscribed_at TEXT NOT NULL,
        PRIMARY KEY (connection_id, channel)
      );
      CREATE TABLE IF NOT EXISTS fired_alerts (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        schedule_id TEXT NOT NULL,
        channel TEXT NOT NULL,
        kind TEXT NOT NULL,
        message TEXT NOT NULL,
        fired_at TEXT NOT NULL
      );
      CREATE INDEX IF NOT EXISTS idx_fired_alerts_channel ON fired_alerts (channel, id DESC);
    `,
  },
];

export class AlertSchedulerActor extends Actor<Env> {
  @Persist
  counters: AlertCounters = {
    alertsFired: 0,
    heartbeatsFired: 0,
  };

  static override configuration = (_request?: Request): ActorConfiguration => ({
    sockets: {
      upgradePath: "/alerts",
      autoResponse: {
        ping: SIGNALR_PING_FRAME,
        pong: SIGNALR_PING_FRAME,
      },
    },
  });

  static override async nameFromRequest(request: Request): Promise<string> {
    const url = new URL(request.url);
    return url.searchParams.get("tenant") ?? "default";
  }

  constructor(ctx?: ActorState, env?: Env) {
    super(ctx, env);
    this.storage.migrations = ALERT_MIGRATIONS;
    if (ctx) {
      ctx.setWebSocketAutoResponse(
        new WebSocketRequestResponsePair(SIGNALR_PING_FRAME, SIGNALR_PING_FRAME),
      );
      ctx.blockConcurrencyWhile(async () => {
        await this.storage.runMigrations();
      });
    }
  }

  protected override async onInit(): Promise<void> {
    await this.storage.runMigrations();
  }

  protected override shouldUpgradeSocket(request: Request): boolean {
    return request.headers.get("Upgrade")?.toLowerCase() === "websocket";
  }

  protected override async onRequest(request: Request): Promise<Response> {
    const url = new URL(request.url);

    if (request.method === "OPTIONS") {
      return new Response(null, { status: 204, headers: corsHeaders(request) });
    }

    if (request.method === "GET" && url.pathname === "/") {
      const headers = corsHeaders(request);
      headers.set("Content-Type", "application/json; charset=utf-8");
      return new Response(
        JSON.stringify({
          example: "02-actor-scheduled-alerts-alarms",
          status: "ready",
          hub: "/alerts",
          schedules: "/schedules",
          health: "/health",
        }),
        { status: 200, headers },
      );
    }

    if (request.method === "GET" && url.pathname === "/health") {
      return new Response("ok", { status: 200 });
    }

    if (request.method === "POST" && url.pathname === "/alerts/negotiate") {
      return createNegotiateResponse(request);
    }

    if (request.method === "GET" && url.pathname === "/schedules") {
      const headers = corsHeaders(request);
      headers.set("Content-Type", "application/json; charset=utf-8");
      return new Response(
        JSON.stringify({
          counters: this.counters,
          activeSockets: this.ctx.getWebSockets().length,
          schedules: this.listScheduleSummaries(),
        }),
        { status: 200, headers },
      );
    }

    return new Response("Not Found", { status: 404 });
  }

  protected override onWebSocketConnect(ws: WebSocket, _request: Request): void {
    const attachment = readAttachment(ws);
    writeAttachment(ws, { ...attachment, handshakeComplete: false });
  }

  protected override onWebSocketMessage(ws: WebSocket, message: string | ArrayBuffer): void {
    this.ctx.waitUntil(this.handleSignalRPayload(ws, message));
  }

  protected override onWebSocketDisconnect(ws: WebSocket): void {
    const { connectionId } = readAttachment(ws);
    this.sql`DELETE FROM alert_subscriptions WHERE connection_id = ${connectionId}`;
  }

  /**
   * Alarm callback invoked by `@cloudflare/actors` `Alarms` for one-shot delayed and
   * timestamp (`Date`) alerts. Must be public so `alarms.schedule(..., "onAlertTriggered", ...)`
   * resolves it on `this`.
   */
  async onAlertTriggered(
    payload: AlertAlarmPayload,
    schedule?: Schedule<AlertAlarmPayload>,
  ): Promise<void> {
    await this.storage.runMigrations();
    const firedAt = new Date().toISOString();
    const scheduleId = schedule?.id ?? "alarm";

    this.sql`
      INSERT INTO fired_alerts (schedule_id, channel, kind, message, fired_at)
      VALUES (${scheduleId}, ${payload.channel}, ${payload.kind}, ${payload.message}, ${firedAt})
    `;

    const inserted = this.sql<{ id: number }>`SELECT last_insert_rowid() AS id`;
    const record: FiredAlertRecord = {
      id: inserted[0]?.id ?? 0,
      scheduleId,
      channel: payload.channel,
      kind: payload.kind,
      message: payload.message,
      firedAt,
    };

    this.counters.alertsFired += 1;
    this.broadcastToChannel(payload.channel, "AlertFired", record);
  }

  /**
   * Alarm callback invoked by `@cloudflare/actors` `Alarms` for recurring cron heartbeats.
   */
  async onHeartbeatCron(
    payload: HeartbeatAlarmPayload,
    schedule?: Schedule<HeartbeatAlarmPayload>,
  ): Promise<void> {
    await this.storage.runMigrations();
    this.counters.heartbeatsFired += 1;

    const heartbeat = {
      scheduleId: schedule?.id ?? "cron",
      channel: payload.channel,
      cron: payload.cron,
      sequence: this.counters.heartbeatsFired,
      activeSockets: this.ctx.getWebSockets().length,
      emittedAt: new Date().toISOString(),
    };

    this.broadcastToChannel(payload.channel, "StatusHeartbeat", heartbeat);
  }

  private async handleSignalRPayload(ws: WebSocket, message: string | ArrayBuffer): Promise<void> {
    const records = splitSignalRRecords(message);
    for (const record of records) {
      const attachment = readAttachment(ws);
      if (!attachment.handshakeComplete) {
        let handshake: SignalRHandshakeRequest;
        try {
          handshake = JSON.parse(record) as SignalRHandshakeRequest;
        } catch {
          sendSignalRFrame(ws, `{"error":"Invalid SignalR handshake JSON."}\x1e`);
          ws.close(1002, "Invalid handshake");
          return;
        }

        if (handshake.protocol !== "json" || handshake.version !== 1) {
          sendSignalRFrame(
            ws,
            `{"error":"Only SignalR JSON protocol v1 is supported by AlertSchedulerActor."}\x1e`,
          );
          ws.close(1002, "Unsupported protocol");
          return;
        }

        writeAttachment(ws, { ...attachment, handshakeComplete: true });
        sendSignalRFrame(ws, SIGNALR_HANDSHAKE_OK);
        continue;
      }

      let parsed: SignalRInboundMessage;
      try {
        parsed = JSON.parse(record) as SignalRInboundMessage;
      } catch {
        continue;
      }

      if (parsed.type === 6) {
        sendSignalRFrame(ws, SIGNALR_PING_FRAME);
        continue;
      }

      if (parsed.type === 7) {
        ws.close(1000, "Client requested close");
        return;
      }

      if (parsed.type === 1 && parsed.target) {
        await this.dispatchHubInvocation(ws, attachment.connectionId, parsed);
      }
    }
  }

  private async dispatchHubInvocation(
    ws: WebSocket,
    connectionId: string,
    msg: SignalRInboundMessage,
  ): Promise<void> {
    const method = (msg.target ?? "").toLowerCase();
    const args = msg.arguments ?? [];

    try {
      let result: unknown;
      switch (method) {
        case "subscribe": {
          const channel = String(args[0] ?? "ops");
          const now = new Date().toISOString();
          this.sql`
            INSERT INTO alert_subscriptions (connection_id, channel, subscribed_at)
            VALUES (${connectionId}, ${channel}, ${now})
            ON CONFLICT(connection_id, channel) DO UPDATE SET subscribed_at = ${now}
          `;
          result = {
            channel,
            activeSchedules: this.alarms.getSchedules().length,
            alertsFired: this.counters.alertsFired,
          };
          break;
        }
        case "scheduledelayedalert": {
          const channel = String(args[0] ?? "ops");
          const message = String(args[1] ?? "Delayed alert");
          const delaySeconds = Math.max(2, Number(args[2] ?? 2));
          const schedule = await this.alarms.schedule<AlertAlarmPayload>(
            delaySeconds,
            "onAlertTriggered",
            { channel, message, kind: "delayed" },
          );
          result = this.toScheduleSummary(schedule);
          break;
        }
        case "scheduletimestampalert": {
          const channel = String(args[0] ?? "ops");
          const message = String(args[1] ?? "Timestamp alert");
          const offsetSeconds = Math.max(2, Number(args[2] ?? 3));
          const targetDate = new Date(Date.now() + offsetSeconds * 1000);
          const schedule = await this.alarms.schedule<AlertAlarmPayload>(
            targetDate,
            "onAlertTriggered",
            { channel, message, kind: "scheduled" },
          );
          result = this.toScheduleSummary(schedule);
          break;
        }
        case "ensurecronheartbeat": {
          const channel = String(args[0] ?? "ops");
          const cronExpr = String(args[1] ?? "* * * * *");
          const existing = this.alarms
            .getSchedules<HeartbeatAlarmPayload>({ type: "cron" })
            .find(
              (entry) =>
                entry.payload.channel === channel &&
                entry.type === "cron" &&
                entry.cron === cronExpr,
            );
          const schedule =
            existing ??
            (await this.alarms.schedule<HeartbeatAlarmPayload>(cronExpr, "onHeartbeatCron", {
              channel,
              cron: cronExpr,
            }));
          result = this.toScheduleSummary(schedule);
          break;
        }
        case "listschedules": {
          result = this.listScheduleSummaries();
          break;
        }
        case "cancelschedule": {
          const id = String(args[0] ?? "");
          result = await this.alarms.cancelSchedule(id);
          break;
        }
        case "listfiredalerts": {
          const channel = String(args[0] ?? "ops");
          const rows = this.sql<{
            id: number;
            schedule_id: string;
            channel: string;
            kind: string;
            message: string;
            fired_at: string;
          }>`
            SELECT id, schedule_id, channel, kind, message, fired_at
            FROM fired_alerts
            WHERE channel = ${channel}
            ORDER BY id DESC
            LIMIT 25
          `;
          result = rows.reverse().map((row) => ({
            id: row.id,
            scheduleId: row.schedule_id,
            channel: row.channel,
            kind: row.kind,
            message: row.message,
            firedAt: row.fired_at,
          }));
          break;
        }
        default: {
          if (msg.invocationId) {
            sendSignalRFrame(
              ws,
              encodeCompletionError(msg.invocationId, `Unknown hub method '${msg.target}'.`),
            );
          }
          return;
        }
      }

      if (msg.invocationId) {
        sendSignalRFrame(ws, encodeCompletion(msg.invocationId, result));
      }
    } catch (err) {
      if (msg.invocationId) {
        const message = err instanceof Error ? err.message : String(err);
        sendSignalRFrame(ws, encodeCompletionError(msg.invocationId, message));
      }
    }
  }

  private listScheduleSummaries(): ScheduleSummary[] {
    return this.alarms.getSchedules<unknown>().map((entry) => this.toScheduleSummary(entry));
  }

  private toScheduleSummary(entry: Schedule<unknown>): ScheduleSummary {
    const summary: ScheduleSummary = {
      id: entry.id,
      type: entry.type,
      callback: String(entry.callback),
      time: entry.time,
    };
    if (entry.type === "cron") {
      summary.cron = entry.cron;
    }
    return summary;
  }

  private broadcastToChannel(channel: string, target: string, ...args: unknown[]): void {
    const rows = this.sql<{ connection_id: string }>`
      SELECT connection_id FROM alert_subscriptions WHERE channel = ${channel}
    `;
    const subscribers = new Set(rows.map((r) => r.connection_id));
    const frame = encodeInvocation(target, ...args);

    for (const socket of this.ctx.getWebSockets()) {
      const attachment = readAttachment(socket);
      if (attachment.handshakeComplete && subscribers.has(attachment.connectionId)) {
        sendSignalRFrame(socket, frame);
      }
    }
  }
}

export default handler(AlertSchedulerActor);
