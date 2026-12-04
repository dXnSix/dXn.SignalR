import {
  Actor,
  Persist,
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
  ChatHubActor: DurableObjectNamespace<ChatHubActor>;
}

interface ChatStats {
  totalMessages: number;
  totalConnections: number;
}

interface ChatMessageRow {
  id: number;
  room: string;
  sender: string;
  body: string;
  sentAt: string;
}

interface RoomMemberRow {
  connection_id: string;
  room: string;
  user_name: string;
}

const CHAT_MIGRATIONS: Actor<Env>["storage"]["migrations"] = [
  {
    idMonotonicInc: 1,
    description: "Create chat_messages and room_memberships tables",
    sql: `
      CREATE TABLE IF NOT EXISTS chat_messages (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        room TEXT NOT NULL,
        sender TEXT NOT NULL,
        body TEXT NOT NULL,
        sent_at TEXT NOT NULL
      );
      CREATE INDEX IF NOT EXISTS idx_chat_messages_room ON chat_messages (room, id DESC);
      CREATE TABLE IF NOT EXISTS room_memberships (
        connection_id TEXT NOT NULL,
        room TEXT NOT NULL,
        user_name TEXT NOT NULL,
        joined_at TEXT NOT NULL,
        PRIMARY KEY (connection_id, room)
      );
    `,
  },
];

export class ChatHubActor extends Actor<Env> {
  @Persist
  stats: ChatStats = {
    totalMessages: 0,
    totalConnections: 0,
  };

  static override configuration = (_request?: Request): ActorConfiguration => ({
    sockets: {
      upgradePath: "/chat",
      autoResponse: {
        ping: SIGNALR_PING_FRAME,
        pong: SIGNALR_PING_FRAME,
      },
    },
  });

  static override async nameFromRequest(request: Request): Promise<string> {
    const url = new URL(request.url);
    return url.searchParams.get("hub") ?? "default";
  }

  constructor(ctx?: ActorState, env?: Env) {
    super(ctx, env);
    this.storage.migrations = CHAT_MIGRATIONS;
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
          example: "01-actor-chat-hub",
          status: "ready",
          hub: "/chat",
          stats: "/stats",
          health: "/health",
        }),
        { status: 200, headers },
      );
    }

    if (request.method === "GET" && url.pathname === "/health") {
      return new Response("ok", { status: 200 });
    }

    if (request.method === "POST" && url.pathname === "/chat/negotiate") {
      return createNegotiateResponse(request);
    }

    if (request.method === "GET" && url.pathname === "/stats") {
      const members = this.sql<{
        connection_id: string;
        room: string;
        user_name: string;
        joined_at: string;
      }>`
        SELECT connection_id, room, user_name, joined_at
        FROM room_memberships
        ORDER BY room ASC, joined_at ASC
      `;
      const persistedRows = this.sql<{ count: number }>`
        SELECT COUNT(*) AS count FROM chat_messages
      `;
      const headers = corsHeaders(request);
      headers.set("Content-Type", "application/json; charset=utf-8");
      return new Response(
        JSON.stringify({
          actorName: this.name ?? "default",
          totalMessages: this.stats.totalMessages,
          totalConnections: this.stats.totalConnections,
          activeSockets: this.ctx.getWebSockets().length,
          persistedMessages: persistedRows[0]?.count ?? 0,
          members: members.map((m) => ({
            connectionId: m.connection_id,
            room: m.room,
            user: m.user_name,
            joinedAt: m.joined_at,
          })),
        }),
        { status: 200, headers },
      );
    }

    return new Response("Not Found", { status: 404 });
  }

  protected override onWebSocketConnect(ws: WebSocket, _request: Request): void {
    this.stats.totalConnections += 1;
    const attachment = readAttachment(ws);
    writeAttachment(ws, { ...attachment, handshakeComplete: false });
  }

  protected override onWebSocketMessage(ws: WebSocket, message: string | ArrayBuffer): void {
    this.ctx.waitUntil(this.handleSignalRPayload(ws, message));
  }

  protected override onWebSocketDisconnect(ws: WebSocket): void {
    const { connectionId } = readAttachment(ws);
    this.sql`DELETE FROM room_memberships WHERE connection_id = ${connectionId}`;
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
            `{"error":"Only SignalR JSON protocol v1 is supported by ChatHubActor."}\x1e`,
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
        case "echo": {
          result = String(args[0] ?? "");
          break;
        }
        case "joinroom": {
          const room = String(args[0] ?? "general");
          const user = String(args[1] ?? "anonymous");
          result = this.handleJoinRoom(ws, connectionId, room, user);
          break;
        }
        case "sendtoroom": {
          const room = String(args[0] ?? "general");
          const user = String(args[1] ?? "anonymous");
          const text = String(args[2] ?? "");
          result = this.handleSendToRoom(room, user, text);
          break;
        }
        case "getstats": {
          result = {
            actorName: this.name ?? "default",
            totalMessages: this.stats.totalMessages,
            totalConnections: this.stats.totalConnections,
            activeSockets: this.ctx.getWebSockets().length,
          };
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

  private handleJoinRoom(
    ws: WebSocket,
    connectionId: string,
    room: string,
    user: string,
  ): ChatMessageRow[] {
    const now = new Date().toISOString();
    const attachment = readAttachment(ws);
    writeAttachment(ws, { ...attachment, user });

    this.sql`
      INSERT INTO room_memberships (connection_id, room, user_name, joined_at)
      VALUES (${connectionId}, ${room}, ${user}, ${now})
      ON CONFLICT(connection_id, room) DO UPDATE SET user_name = ${user}, joined_at = ${now}
    `;

    this.broadcastToRoom(room, "UserJoined", room, user);

    const rows = this.sql<{
      id: number;
      room: string;
      sender: string;
      body: string;
      sent_at: string;
    }>`
      SELECT id, room, sender, body, sent_at
      FROM chat_messages
      WHERE room = ${room}
      ORDER BY id DESC
      LIMIT 20
    `;

    return rows.reverse().map((row) => ({
      id: row.id,
      room: row.room,
      sender: row.sender,
      body: row.body,
      sentAt: row.sent_at,
    }));
  }

  private handleSendToRoom(room: string, user: string, text: string): ChatMessageRow {
    const sentAt = new Date().toISOString();
    this.sql`
      INSERT INTO chat_messages (room, sender, body, sent_at)
      VALUES (${room}, ${user}, ${text}, ${sentAt})
    `;

    const inserted = this.sql<{ id: number }>`SELECT last_insert_rowid() AS id`;
    const record: ChatMessageRow = {
      id: inserted[0]?.id ?? 0,
      room,
      sender: user,
      body: text,
      sentAt,
    };

    this.stats.totalMessages += 1;
    this.broadcastToRoom(room, "ReceiveMessage", record);
    return record;
  }

  private broadcastToRoom(room: string, target: string, ...args: unknown[]): void {
    const members = this.sql<RoomMemberRow>`
      SELECT connection_id, room, user_name
      FROM room_memberships
      WHERE room = ${room}
    `;
    const memberIds = new Set(members.map((m) => m.connection_id));
    const frame = encodeInvocation(target, ...args);

    for (const socket of this.ctx.getWebSockets()) {
      const attachment = readAttachment(socket);
      if (attachment.handshakeComplete && memberIds.has(attachment.connectionId)) {
        sendSignalRFrame(socket, frame);
      }
    }
  }
}

export default handler(ChatHubActor);
