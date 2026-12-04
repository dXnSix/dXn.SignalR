import {
  Actor,
  handler,
  type ActorConfiguration,
  type ActorState,
} from "@cloudflare/actors";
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
  RoomActor: DurableObjectNamespace<RoomActor>;
  DirectoryActor: DurableObjectNamespace<DirectoryActor>;
}

export interface RoomPresenceSummary {
  roomId: string;
  memberCount: number;
  updatedAt: string;
}

export interface CrossRoomAnnouncement {
  fromRoom: string;
  sender: string;
  text: string;
  deliveredAt: string;
}

export interface RoomWhisperPayload {
  fromRoom: string;
  targetRoom: string;
  sender: string;
  text: string;
  sentAt: string;
}

export interface GlobalBroadcastResult {
  roomsReached: number;
  socketsDelivered: number;
}

const DIRECTORY_MIGRATIONS: Actor<Env>["storage"]["migrations"] = [
  {
    idMonotonicInc: 1,
    description: "Create active_rooms presence directory table",
    sql: `
      CREATE TABLE IF NOT EXISTS active_rooms (
        room_id TEXT PRIMARY KEY,
        member_count INTEGER NOT NULL,
        updated_at TEXT NOT NULL
      );
    `,
  },
];

const ROOM_MIGRATIONS: Actor<Env>["storage"]["migrations"] = [
  {
    idMonotonicInc: 1,
    description: "Create room_members table",
    sql: `
      CREATE TABLE IF NOT EXISTS room_members (
        connection_id TEXT PRIMARY KEY,
        user_name TEXT NOT NULL,
        joined_at TEXT NOT NULL
      );
    `,
  },
];

/**
 * Global singleton coordinator actor tracking active room presence across all `RoomActor`
 * instances and performing parallel cross-room SignalR announcement fan-out via `Actor.get(id)`.
 */
export class DirectoryActor extends Actor<Env> {
  static override configuration = (_request?: Request): ActorConfiguration => ({});

  constructor(ctx?: ActorState, env?: Env) {
    super(ctx, env);
    this.storage.migrations = DIRECTORY_MIGRATIONS;
    if (ctx) {
      ctx.blockConcurrencyWhile(async () => {
        await this.storage.runMigrations();
      });
    }
  }

  protected override async onInit(): Promise<void> {
    await this.storage.runMigrations();
  }

  async updateRoomPresence(roomId: string, memberCount: number): Promise<RoomPresenceSummary[]> {
    await this.storage.runMigrations();
    const updatedAt = new Date().toISOString();

    if (memberCount <= 0) {
      this.sql`DELETE FROM active_rooms WHERE room_id = ${roomId}`;
    } else {
      this.sql`
        INSERT INTO active_rooms (room_id, member_count, updated_at)
        VALUES (${roomId}, ${memberCount}, ${updatedAt})
        ON CONFLICT(room_id) DO UPDATE
          SET member_count = ${memberCount}, updated_at = ${updatedAt}
      `;
    }

    return this.listRooms();
  }

  async listRooms(): Promise<RoomPresenceSummary[]> {
    await this.storage.runMigrations();
    const rows = this.sql<{ room_id: string; member_count: number; updated_at: string }>`
      SELECT room_id, member_count, updated_at
      FROM active_rooms
      ORDER BY room_id ASC
    `;

    return rows.map((row) => ({
      roomId: row.room_id,
      memberCount: row.member_count,
      updatedAt: row.updated_at,
    }));
  }

  async broadcastGlobalAnnouncement(
    fromRoom: string,
    sender: string,
    text: string,
  ): Promise<GlobalBroadcastResult> {
    const rooms = await this.listRooms();
    const payload: CrossRoomAnnouncement = {
      fromRoom,
      sender,
      text,
      deliveredAt: new Date().toISOString(),
    };

    const counts = await Promise.all(
      rooms.map(async (room) => {
        const stub = RoomActor.get(room.roomId);
        return stub.deliverCrossRoomAnnouncement(payload);
      }),
    );

    return {
      roomsReached: rooms.length,
      socketsDelivered: counts.reduce((sum, count) => sum + count, 0),
    };
  }
}

/**
 * Per-room SignalR Hub Actor. Each `/rooms/<roomId>` URL maps to its own isolated Durable Object
 * instance, coordinating with `DirectoryActor.get("global")` and sibling `RoomActor.get(otherRoom)`
 * instances via Cloudflare Actor RPC.
 */
export class RoomActor extends Actor<Env> {
  static override configuration = (_request?: Request): ActorConfiguration => ({
    sockets: {
      upgradePath: "/rooms",
      autoResponse: {
        ping: SIGNALR_PING_FRAME,
        pong: SIGNALR_PING_FRAME,
      },
    },
  });

  static override async nameFromRequest(request: Request): Promise<string> {
    const url = new URL(request.url);
    const match = /^\/rooms\/([^/]+)/.exec(url.pathname);
    return match?.[1] ?? "lobby";
  }

  constructor(ctx?: ActorState, env?: Env) {
    super(ctx, env);
    this.storage.migrations = ROOM_MIGRATIONS;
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
          example: "03-actor-rpc-multi-room-fanout",
          status: "ready",
          hubPattern: "/rooms/{room}",
          directory: "/directory",
          health: "/health",
        }),
        { status: 200, headers },
      );
    }

    if (request.method === "GET" && url.pathname === "/health") {
      return new Response("ok", { status: 200 });
    }

    if (request.method === "GET" && url.pathname === "/directory") {
      const directory = DirectoryActor.get("global");
      const rooms = await directory.listRooms();
      const headers = corsHeaders(request);
      headers.set("Content-Type", "application/json; charset=utf-8");
      return new Response(JSON.stringify({ rooms }), { status: 200, headers });
    }

    if (request.method === "POST" && /^\/rooms\/[^/]+\/negotiate$/.test(url.pathname)) {
      return createNegotiateResponse(request);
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
    this.sql`DELETE FROM room_members WHERE connection_id = ${connectionId}`;
    const remaining = this.countRoomMembers();
    const roomId = this.name ?? "lobby";
    this.ctx.waitUntil(DirectoryActor.get("global").updateRoomPresence(roomId, remaining));
  }

  /**
   * RPC target called by `DirectoryActor` during parallel cross-room fan-out.
   */
  async deliverCrossRoomAnnouncement(payload: CrossRoomAnnouncement): Promise<number> {
    return this.broadcastRoomFrame(encodeInvocation("GlobalAnnouncement", payload));
  }

  /**
   * RPC target called directly by a sibling `RoomActor` for targeted cross-room whispers.
   */
  async deliverRoomWhisper(
    fromRoom: string,
    targetRoom: string,
    sender: string,
    text: string,
  ): Promise<number> {
    const payload: RoomWhisperPayload = {
      fromRoom,
      targetRoom,
      sender,
      text,
      sentAt: new Date().toISOString(),
    };
    return this.broadcastRoomFrame(encodeInvocation("RoomWhisper", payload));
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
            `{"error":"Only SignalR JSON protocol v1 is supported by RoomActor."}\x1e`,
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
    const roomId = this.name ?? "lobby";

    try {
      let result: unknown;
      switch (method) {
        case "identify": {
          const user = String(args[0] ?? "anonymous");
          const now = new Date().toISOString();
          const attachment = readAttachment(ws);
          writeAttachment(ws, { ...attachment, user });

          this.sql`
            INSERT INTO room_members (connection_id, user_name, joined_at)
            VALUES (${connectionId}, ${user}, ${now})
            ON CONFLICT(connection_id) DO UPDATE SET user_name = ${user}, joined_at = ${now}
          `;

          const memberCount = this.countRoomMembers();
          const directory = await DirectoryActor.get("global").updateRoomPresence(
            roomId,
            memberCount,
          );
          result = { roomId, user, memberCount, directory };
          break;
        }
        case "listdirectory": {
          result = await DirectoryActor.get("global").listRooms();
          break;
        }
        case "announceglobally": {
          const text = String(args[0] ?? "");
          const sender = readAttachment(ws).user ?? "anonymous";
          result = await DirectoryActor.get("global").broadcastGlobalAnnouncement(
            roomId,
            sender,
            text,
          );
          break;
        }
        case "whisperroom": {
          const targetRoom = String(args[0] ?? "lobby");
          const text = String(args[1] ?? "");
          const sender = readAttachment(ws).user ?? "anonymous";
          const delivered = await RoomActor.get(targetRoom).deliverRoomWhisper(
            roomId,
            targetRoom,
            sender,
            text,
          );
          result = { targetRoom, delivered };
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

  private countRoomMembers(): number {
    const rows = this.sql<{ count: number }>`SELECT COUNT(*) AS count FROM room_members`;
    return rows[0]?.count ?? 0;
  }

  private broadcastRoomFrame(frame: string): number {
    let delivered = 0;
    for (const socket of this.ctx.getWebSockets()) {
      const attachment = readAttachment(socket);
      if (attachment.handshakeComplete && sendSignalRFrame(socket, frame)) {
        delivered += 1;
      }
    }
    return delivered;
  }
}

export default handler(RoomActor);
