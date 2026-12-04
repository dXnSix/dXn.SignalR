/**
 * ASP.NET Core SignalR JSON Hub Protocol v1 framing and negotiation helpers
 * for Cloudflare Actors (`@cloudflare/actors`) WebSocket hibernation.
 */

export const RECORD_SEPARATOR = "\x1e";
export const SIGNALR_PING_FRAME = `{"type":6}${RECORD_SEPARATOR}`;
export const SIGNALR_HANDSHAKE_OK = `{}${RECORD_SEPARATOR}`;

export interface SignalRHandshakeRequest {
  protocol?: string;
  version?: number;
}

export interface SignalRInboundMessage {
  type: number;
  invocationId?: string;
  target?: string;
  arguments?: unknown[];
  error?: string;
}

export interface SignalRSocketAttachment {
  connectionId: string;
  queryParams: Record<string, string>;
  handshakeComplete?: boolean;
  user?: string;
}

export function corsHeaders(request: Request): Headers {
  const origin = request.headers.get("Origin") ?? "*";
  const headers = new Headers({
    "Access-Control-Allow-Origin": origin,
    "Access-Control-Allow-Methods": "GET, POST, OPTIONS",
    "Access-Control-Allow-Headers": "Content-Type, Authorization, X-Requested-With, X-SignalR-User-Agent",
  });
  if (origin !== "*") {
    headers.set("Access-Control-Allow-Credentials", "true");
    headers.set("Vary", "Origin");
  }
  return headers;
}

export function createNegotiateResponse(request: Request): Response {
  const url = new URL(request.url);
  const negotiateVersion = Number(url.searchParams.get("negotiateVersion") ?? "0");
  const connectionId = crypto.randomUUID();
  const payload =
    negotiateVersion >= 1
      ? {
          negotiateVersion: 1,
          connectionId,
          connectionToken: connectionId,
          availableTransports: [
            {
              transport: "WebSockets",
              transferFormats: ["Text"],
            },
          ],
        }
      : {
          connectionId,
          availableTransports: [
            {
              transport: "WebSockets",
              transferFormats: ["Text"],
            },
          ],
        };

  const headers = corsHeaders(request);
  headers.set("Content-Type", "application/json; charset=utf-8");
  return new Response(JSON.stringify(payload), { status: 200, headers });
}

export function splitSignalRRecords(raw: string | ArrayBuffer): string[] {
  const text = typeof raw === "string" ? raw : new TextDecoder().decode(raw);
  return text
    .split(RECORD_SEPARATOR)
    .map((segment) => segment.trim())
    .filter((segment) => segment.length > 0);
}

export function encodeInvocation(target: string, ...args: unknown[]): string {
  return `${JSON.stringify({ type: 1, target, arguments: args })}${RECORD_SEPARATOR}`;
}

export function encodeCompletion(invocationId: string, result?: unknown): string {
  const payload: Record<string, unknown> = {
    type: 3,
    invocationId,
  };
  if (result !== undefined) {
    payload.result = result;
  }
  return `${JSON.stringify(payload)}${RECORD_SEPARATOR}`;
}

export function encodeCompletionError(invocationId: string, error: string): string {
  return `${JSON.stringify({ type: 3, invocationId, error })}${RECORD_SEPARATOR}`;
}

export function readAttachment(ws: WebSocket): SignalRSocketAttachment {
  const existing = (ws.deserializeAttachment?.() ?? {}) as Partial<SignalRSocketAttachment>;
  return {
    connectionId: existing.connectionId ?? crypto.randomUUID(),
    queryParams: existing.queryParams ?? {},
    handshakeComplete: existing.handshakeComplete ?? false,
    user: existing.user,
  };
}

export function writeAttachment(ws: WebSocket, next: SignalRSocketAttachment): void {
  ws.serializeAttachment?.(next);
}

export function sendSignalRFrame(ws: WebSocket, frame: string): boolean {
  try {
    ws.send(frame);
    return true;
  } catch {
    return false;
  }
}
