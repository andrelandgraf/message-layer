import type { IncomingMessage, Server as HttpServer } from "node:http";
import type { Socket } from "node:net";
import { Result, Schema } from "effect";
import { WebSocketServer } from "ws";
import type { WebSocket } from "ws";
import type { EventBus } from "./event-bus.js";
import { isWebSocketEventDeliverable } from "./event-support.js";
import { parsePrincipalHeader } from "./http/helpers.js";
import type { MessageLayerService } from "./service.js";
import { NotFoundError, PermissionError, StreamTypeSchema } from "./types.js";
import type { DomainEvent, Principal, StreamType } from "./types.js";

export type WebSocketServerHandle = {
  wss: WebSocketServer;
  close: () => Promise<void>;
};

const SubscribeMessageSchema = Schema.Struct({
  type: Schema.Literal("subscribe"),
  streamId: Schema.NonEmptyString,
  streamType: Schema.optional(StreamTypeSchema),
  fromSeq: Schema.optional(Schema.Finite),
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

type Subscription = {
  readonly streamId: string;
  readonly streamType: StreamType;
  readonly unsubscribe: () => void;
};

const extractPrincipal = (req: IncomingMessage, url: URL): Principal | null => {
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

const handleConnection = (
  ws: WebSocket,
  principal: Principal,
  service: MessageLayerService,
  bus: EventBus,
): void => {
  const subscriptions = new Map<string, Subscription>();

  const cleanup = () => {
    for (const sub of subscriptions.values()) {
      sub.unsubscribe();
    }

    subscriptions.clear();
  };

  const safeSend = (payload: object) => {
    if (ws.readyState !== ws.OPEN) {
      return;
    }

    try {
      ws.send(JSON.stringify(payload));
    } catch {
      // ignore transient send failures; the socket closes on its own
    }
  };

  ws.on("message", (raw) => {
    void (async () => {
      const text = typeof raw === "string" ? raw : Buffer.from(raw as Buffer).toString("utf8");
      const decoded = Schema.decodeResult(Schema.fromJsonString(ClientMessageSchema))(text);

      if (Result.isFailure(decoded)) {
        try {
          JSON.parse(text);
          safeSend({ type: "error", error: "unknown message type" });
        } catch {
          safeSend({ type: "error", error: "invalid json" });
        }

        return;
      }

      const msg = decoded.success;

      try {
        if (msg.type === "ping") {
          safeSend({ type: "pong" });

          return;
        }

        if (msg.type === "unsubscribe") {
          const sub = subscriptions.get(msg.streamId);

          if (sub !== undefined) {
            sub.unsubscribe();
            subscriptions.delete(msg.streamId);
          }

          safeSend({ type: "unsubscribed", streamId: msg.streamId });

          return;
        }

        if (subscriptions.has(msg.streamId)) {
          safeSend({ type: "error", error: "already subscribed", streamId: msg.streamId });

          return;
        }

        const fromSeq = msg.fromSeq ?? 0;
        const replay = await service.subscribe(principal, msg.streamId, {
          streamType: msg.streamType,
          fromSeq,
        });
        const resolvedStreamType: StreamType =
          msg.streamType ?? (await inferStreamType(service, msg.streamId));

        let lastSeq = fromSeq;

        for (const event of replay) {
          if (!isWebSocketEventDeliverable(event)) {
            continue;
          }

          safeSend({ type: "event", event });

          if (event.streamSeq !== null) {
            lastSeq = Math.max(lastSeq, event.streamSeq);
          }
        }

        let active = true;

        const unsubscribe = bus.subscribe((event: DomainEvent) => {
          if (!active) {
            return;
          }

          void (async () => {
            if (
              !isWebSocketEventDeliverable(event) ||
              event.streamId !== msg.streamId ||
              event.orgId !== principal.orgId
            ) {
              return;
            }

            if (event.streamSeq !== null && event.streamSeq <= lastSeq) {
              return;
            }

            try {
              await service.assertCanReadStream(principal, msg.streamId, resolvedStreamType);
            } catch (error) {
              active = false;
              unsubscribe();
              subscriptions.delete(msg.streamId);

              const message =
                error instanceof PermissionError ? error.message : "subscription revoked";

              safeSend({
                type: "error",
                error: message,
                code: "PERMISSION_DENIED",
                streamId: msg.streamId,
              });
              safeSend({ type: "unsubscribed", streamId: msg.streamId });

              return;
            }

            if (event.streamSeq !== null) {
              lastSeq = event.streamSeq;
            }

            safeSend({ type: "event", event });
          })();
        });

        subscriptions.set(msg.streamId, {
          streamId: msg.streamId,
          streamType: resolvedStreamType,
          unsubscribe,
        });
        safeSend({ type: "subscribed", streamId: msg.streamId, lastSeq });
      } catch (error) {
        if (error instanceof PermissionError) {
          safeSend({ type: "error", error: error.message, code: "PERMISSION_DENIED" });
        } else if (error instanceof NotFoundError) {
          safeSend({ type: "error", error: error.message, code: "NOT_FOUND" });
        } else if (error instanceof Error) {
          safeSend({ type: "error", error: error.message });
        } else {
          safeSend({ type: "error", error: "unexpected error" });
        }
      }
    })();
  });

  ws.on("close", cleanup);
  ws.on("error", cleanup);

  safeSend({ type: "welcome", actorId: principal.actorId, orgId: principal.orgId });
};

export const attachWebSocketServer = (
  httpServer: HttpServer,
  service: MessageLayerService,
  bus: EventBus,
  options: { readonly path?: string } = {},
): WebSocketServerHandle => {
  const path = options.path ?? "/v1/ws";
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
      handleConnection(ws, principal, service, bus);
    });
  };

  httpServer.on("upgrade", onUpgrade);

  return {
    wss,
    close: async () => {
      httpServer.off("upgrade", onUpgrade);

      for (const client of wss.clients) {
        try {
          client.close(1000, "server closing");
        } catch {
          // ignore close errors
        }
      }

      const { promise, resolve } = Promise.withResolvers<undefined>();

      wss.close(() => resolve(undefined));
      await promise;
    },
  };
};
