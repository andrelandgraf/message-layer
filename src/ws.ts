import type { IncomingMessage, Server as HttpServer } from "node:http";
import type { Socket } from "node:net";
import { Predicate, Result, Schema } from "effect";
import { WebSocketServer } from "ws";
import type { RawData, WebSocket } from "ws";
import { NonNegativeIntSchema, formatSchemaError } from "./core/schemas.js";
import type { EventBus } from "./event-bus.js";
import { isWebSocketEventDeliverable } from "./event-support.js";
import { parsePrincipalHeader } from "./http/helpers.js";
import type { MessageLayerService } from "./service.js";
import { NotFoundError, PermissionError, StreamTypeSchema } from "./types.js";
import type { DomainEvent, Principal, StreamType } from "./types.js";

export type WebSocketServerHandle = {
  readonly wss: WebSocketServer;
  readonly close: () => Promise<void>;
};

const SubscribeMessageSchema = Schema.Struct({
  type: Schema.Literal("subscribe"),
  streamId: Schema.NonEmptyString,
  streamType: Schema.optional(StreamTypeSchema),
  fromSeq: Schema.optional(NonNegativeIntSchema),
});

const UnsubscribeMessageSchema = Schema.Struct({
  type: Schema.Literal("unsubscribe"),
  streamId: Schema.NonEmptyString,
});

const PingMessageSchema = Schema.Struct({
  type: Schema.Literal("ping"),
});

const ClientMessageSchema = Schema.Union([
  SubscribeMessageSchema,
  UnsubscribeMessageSchema,
  PingMessageSchema,
]);

type SubscribeMessage = typeof SubscribeMessageSchema.Type;

type Subscription = {
  readonly streamId: string;
  readonly streamType: StreamType;
  readonly unsubscribe: () => void;
};

type WsServerFrame =
  | { readonly type: "welcome"; readonly actorId: string; readonly orgId: string }
  | { readonly type: "pong" }
  | { readonly type: "subscribed"; readonly streamId: string; readonly lastSeq: number }
  | { readonly type: "unsubscribed"; readonly streamId: string }
  | { readonly type: "event"; readonly event: DomainEvent }
  | {
      readonly type: "error";
      readonly error: string;
      readonly code?: string;
      readonly streamId?: string;
    };

type SendFrame = (frame: WsServerFrame) => void;

type ConnectionContext = {
  readonly principal: Principal;
  readonly service: MessageLayerService;
  readonly bus: EventBus;
  readonly subscriptions: Map<string, Subscription>;
  readonly send: SendFrame;
  readonly logger: (message: string) => void;
};

export const rawDataToString = (raw: RawData): string => {
  if (Predicate.isString(raw)) {
    return raw;
  }

  if (Buffer.isBuffer(raw)) {
    return raw.toString("utf8");
  }

  if (Array.isArray(raw)) {
    return Buffer.concat(raw).toString("utf8");
  }

  return Buffer.from(raw).toString("utf8");
};

export const extractPrincipal = (req: IncomingMessage, url: URL): Principal | null => {
  const headerValue = req.headers["x-principal"];
  const headerStr = Array.isArray(headerValue) ? headerValue[0] : headerValue;
  const fromHeader = parsePrincipalHeader(headerStr);

  if (fromHeader !== null) {
    return fromHeader;
  }

  const queryValue = url.searchParams.get("principal") ?? undefined;

  return parsePrincipalHeader(queryValue);
};

const inferStreamType = async (
  service: MessageLayerService,
  streamId: string,
): Promise<StreamType> => {
  const dbResult = await service.db.query("SELECT id FROM channels WHERE id=?", [streamId]);

  return dbResult.rows.length > 0 ? "channel" : "thread";
};

type LiveSubscriptionTarget = {
  readonly streamId: string;
  readonly streamType: StreamType;
  readonly state: { lastSeq: number };
};

const deliverLiveEvent = async (
  ctx: ConnectionContext,
  target: LiveSubscriptionTarget,
  event: DomainEvent,
): Promise<void> => {
  if (!isWebSocketEventDeliverable(event)) {
    return;
  }

  if (event.streamSeq !== null && event.streamSeq <= target.state.lastSeq) {
    return;
  }

  try {
    await ctx.service.assertCanReadStream(ctx.principal, target.streamId, target.streamType);
  } catch (error) {
    const existing = ctx.subscriptions.get(target.streamId);

    existing?.unsubscribe();
    ctx.subscriptions.delete(target.streamId);

    const message = error instanceof PermissionError ? error.message : "subscription revoked";

    ctx.send({
      type: "error",
      error: message,
      code: "PERMISSION_DENIED",
      streamId: target.streamId,
    });
    ctx.send({ type: "unsubscribed", streamId: target.streamId });

    return;
  }

  if (event.streamSeq !== null) {
    target.state.lastSeq = event.streamSeq;
  }

  ctx.send({ type: "event", event });
};

const replayEvents = (
  send: SendFrame,
  replay: readonly DomainEvent[],
  fromSeq: number,
): number => {
  let lastSeq = fromSeq;

  for (const event of replay) {
    if (isWebSocketEventDeliverable(event)) {
      send({ type: "event", event });
      lastSeq = Math.max(lastSeq, Number(event.streamSeq));
    }
  }

  return lastSeq;
};

const handleSubscribe = async (ctx: ConnectionContext, msg: SubscribeMessage): Promise<void> => {
  if (ctx.subscriptions.has(msg.streamId)) {
    ctx.send({ type: "error", error: "already subscribed", streamId: msg.streamId });

    return;
  }

  const fromSeq = msg.fromSeq ?? 0;

  try {
    const resolvedStreamType =
      msg.streamType ?? (await inferStreamType(ctx.service, msg.streamId));

    const replay = await ctx.service.subscribe(ctx.principal, msg.streamId, {
      streamType: resolvedStreamType,
      fromSeq,
    });

    const state = { lastSeq: replayEvents(ctx.send, replay, fromSeq) };

    const target: LiveSubscriptionTarget = {
      streamId: msg.streamId,
      streamType: resolvedStreamType,
      state,
    };

    const unsubscribe = ctx.bus.subscribe(
      (event) => {
        void deliverLiveEvent(ctx, target, event);
      },
      { orgId: ctx.principal.orgId, streamId: msg.streamId },
    );

    ctx.subscriptions.set(msg.streamId, {
      streamId: msg.streamId,
      streamType: resolvedStreamType,
      unsubscribe,
    });
    ctx.send({ type: "subscribed", streamId: msg.streamId, lastSeq: state.lastSeq });
  } catch (error) {
    if (error instanceof PermissionError) {
      ctx.send({ type: "error", error: error.message, code: "PERMISSION_DENIED" });
    } else if (error instanceof NotFoundError) {
      ctx.send({ type: "error", error: error.message, code: "NOT_FOUND" });
    } else {
      ctx.logger(`[ws] subscribe failed: ${String(error)}`);
      ctx.send({ type: "error", error: "internal error" });
    }
  }
};

const parseClientFrame = (
  raw: RawData,
):
  | { readonly ok: true; readonly msg: typeof ClientMessageSchema.Type }
  | { readonly ok: false; readonly error: string } => {
  let parsed: unknown = undefined;

  try {
    parsed = JSON.parse(rawDataToString(raw));
  } catch {
    return { ok: false, error: "invalid json" };
  }

  const decoded = Schema.decodeUnknownResult(ClientMessageSchema)(parsed);

  if (Result.isFailure(decoded)) {
    return { ok: false, error: `invalid frame: ${formatSchemaError(decoded.failure)}` };
  }

  return { ok: true, msg: decoded.success };
};

const handleIncomingMessage = async (ctx: ConnectionContext, raw: RawData): Promise<void> => {
  const frame = parseClientFrame(raw);

  if (!frame.ok) {
    ctx.send({ type: "error", error: frame.error });

    return;
  }

  const { msg } = frame;

  if (msg.type === "ping") {
    ctx.send({ type: "pong" });

    return;
  }

  if (msg.type === "unsubscribe") {
    const existing = ctx.subscriptions.get(msg.streamId);

    if (existing !== undefined) {
      existing.unsubscribe();
      ctx.subscriptions.delete(msg.streamId);
    }

    ctx.send({ type: "unsubscribed", streamId: msg.streamId });

    return;
  }

  await handleSubscribe(ctx, msg);
};

export const sendFrameSafe = (
  ws: Pick<WebSocket, "readyState" | "OPEN" | "send" | "close">,
  frame: WsServerFrame,
  cleanup: () => void,
): void => {
  if (ws.readyState !== ws.OPEN) {
    return;
  }

  try {
    ws.send(JSON.stringify(frame));
  } catch {
    cleanup();
    ws.close();
  }
};

type ConnectionParams = {
  readonly ws: WebSocket;
  readonly principal: Principal;
  readonly service: MessageLayerService;
  readonly bus: EventBus;
  readonly logger: (message: string) => void;
};

const handleConnection = (params: ConnectionParams): void => {
  const { ws, principal, service, bus, logger } = params;
  const subscriptions = new Map<string, Subscription>();

  const cleanup = () => {
    for (const sub of subscriptions.values()) {
      sub.unsubscribe();
    }

    subscriptions.clear();
  };

  const send: SendFrame = (frame) => {
    sendFrameSafe(ws, frame, cleanup);
  };

  const ctx: ConnectionContext = { principal, service, bus, subscriptions, send, logger };

  ws.on("message", (raw) => {
    void handleIncomingMessage(ctx, raw);
  });

  ws.on("close", cleanup);
  ws.on("error", cleanup);

  send({ type: "welcome", actorId: principal.actorId, orgId: principal.orgId });
};

export const attachWebSocketServer = (
  httpServer: HttpServer,
  service: MessageLayerService,
  bus: EventBus,
  options: { readonly path?: string; readonly logger?: (message: string) => void } = {},
): WebSocketServerHandle => {
  const path = options.path ?? "/v1/ws";
  const logger = options.logger ?? console.error;
  const wss = new WebSocketServer({ noServer: true });

  const onUpgrade = (req: IncomingMessage, socket: Socket, head: Buffer) => {
    const url = new URL(req.url ?? "/", "http://localhost");

    if (url.pathname !== path) {
      return;
    }

    const principal = extractPrincipal(req, url);

    if (principal === null) {
      socket.write("HTTP/1.1 401 Unauthorized\r\n\r\n");
      socket.destroy();

      return;
    }

    wss.handleUpgrade(req, socket, head, (ws) => {
      handleConnection({ ws, principal, service, bus, logger });
    });
  };

  httpServer.on("upgrade", onUpgrade);

  return {
    wss,
    close: async () => {
      httpServer.off("upgrade", onUpgrade);

      for (const client of wss.clients) {
        client.close(1000, "server closing");
      }

      const { promise, resolve } = Promise.withResolvers<undefined>();

      wss.close(() => {
        resolve(undefined);
      });
      await promise;
    },
  };
};
