import { Effect } from "effect";
import { HttpServerRequest } from "effect/http";
import { MessageService } from "../core/messages.js";
import type { MessageLayerHttpApp } from "./app.js";
import {
  decodeJsonBody,
  decodeOptionalIntQueryParam,
  getSearchParams,
  jsonResponse,
  readPathParam,
  requirePrincipalEffect,
} from "./helpers.js";
import {
  parseQueryMessagesParams,
  parseUnreadSummaryParams,
} from "./query-messages-params.js";
import {
  AppendMessageBodySchema,
  RedactMessageBodySchema,
  UpdateCursorBodySchema,
} from "./schemas.js";

const registerMessageQueryRoutes = (app: MessageLayerHttpApp): void => {
  app.addEffectRoute(
    "GET",
    "/v1/messages",
    Effect.gen(function* () {
      const principal = yield* requirePrincipalEffect;
      const req = yield* HttpServerRequest.HttpServerRequest;
      const options = yield* parseQueryMessagesParams(getSearchParams(req));
      const messages = yield* MessageService;
      const result = yield* messages.queryMessages(principal, options);

      return jsonResponse(result);
    }),
  );

  app.addEffectRoute(
    "GET",
    "/v1/unread",
    Effect.gen(function* () {
      const principal = yield* requirePrincipalEffect;
      const req = yield* HttpServerRequest.HttpServerRequest;
      const options = yield* parseUnreadSummaryParams(getSearchParams(req));
      const messages = yield* MessageService;
      const result = yield* messages.getUnreadSummary(principal, options);

      return jsonResponse(result);
    }),
  );

  app.addEffectRoute(
    "POST",
    "/v1/messages",
    Effect.gen(function* () {
      const principal = yield* requirePrincipalEffect;
      const body = yield* decodeJsonBody(AppendMessageBodySchema);
      const messages = yield* MessageService;

      const result = yield* messages.appendMessage(principal, {
        streamId: body.streamId,
        streamType: body.streamType,
        parts: [...body.parts],
        idempotencyKey: body.idempotencyKey,
        autoRequestOnDeny: body.autoRequestOnDeny,
      });

      return jsonResponse(result);
    }),
  );

  app.addEffectRoute(
    "POST",
    "/v1/messages/:messageId/redact",
    Effect.gen(function* () {
      const principal = yield* requirePrincipalEffect;
      const messageId = yield* readPathParam("messageId");
      const body = yield* decodeJsonBody(RedactMessageBodySchema);
      const messages = yield* MessageService;

      yield* messages.redactMessage(principal, messageId, body.reason ?? "");

      return jsonResponse({ ok: true });
    }),
  );
};

const registerMessageStreamRoutes = (app: MessageLayerHttpApp): void => {
  app.addEffectRoute(
    "GET",
    "/v1/streams/:streamId/messages",
    Effect.gen(function* () {
      const principal = yield* requirePrincipalEffect;
      const streamId = yield* readPathParam("streamId");
      const req = yield* HttpServerRequest.HttpServerRequest;
      const query = getSearchParams(req);
      const afterSeq = (yield* decodeOptionalIntQueryParam(query, "afterSeq")) ?? 0;
      const limit = (yield* decodeOptionalIntQueryParam(query, "limit")) ?? 50;
      const messages = yield* MessageService;
      const list = yield* messages.listMessages(principal, streamId, { afterSeq, limit });

      return jsonResponse({ messages: list });
    }),
  );

  app.addEffectRoute(
    "GET",
    "/v1/streams/:streamId/subscribe",
    Effect.gen(function* () {
      const principal = yield* requirePrincipalEffect;
      const streamId = yield* readPathParam("streamId");
      const req = yield* HttpServerRequest.HttpServerRequest;
      const query = getSearchParams(req);
      const fromSeq = (yield* decodeOptionalIntQueryParam(query, "fromSeq")) ?? 0;
      const messages = yield* MessageService;
      const events = yield* messages.subscribe(principal, streamId, { fromSeq });

      return jsonResponse({ events });
    }),
  );

  app.addEffectRoute(
    "POST",
    "/v1/cursors",
    Effect.gen(function* () {
      const principal = yield* requirePrincipalEffect;
      const body = yield* decodeJsonBody(UpdateCursorBodySchema);
      const messages = yield* MessageService;

      yield* messages.updateCursor(principal, body.streamId, body.lastSeenSeq, body.lastAckSeq);

      return jsonResponse({ ok: true });
    }),
  );

  app.addEffectRoute(
    "GET",
    "/v1/streams/:streamId/cursor",
    Effect.gen(function* () {
      const principal = yield* requirePrincipalEffect;
      const streamId = yield* readPathParam("streamId");
      const messages = yield* MessageService;
      const cursor = yield* messages.getCursor(principal, streamId);

      return jsonResponse({ cursor });
    }),
  );
};

export const registerMessageRoutes = (app: MessageLayerHttpApp): void => {
  registerMessageQueryRoutes(app);
  registerMessageStreamRoutes(app);
};
