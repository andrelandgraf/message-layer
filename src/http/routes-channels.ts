import { Effect } from "effect";
import { ChannelService } from "../core/channels.js";
import type { MessageLayerHttpApp } from "./app.js";
import {
  decodeJsonBody,
  jsonResponse,
  readPathParam,
  requirePrincipalEffect,
} from "./helpers.js";
import {
  ChannelMemberBodySchema,
  CreateChannelBodySchema,
  CreateThreadBodySchema,
} from "./schemas.js";

const registerChannelMemberRoutes = (app: MessageLayerHttpApp): void => {
  app.addEffectRoute(
    "POST",
    "/v1/channels/:channelId/members",
    Effect.gen(function* () {
      const principal = yield* requirePrincipalEffect;
      const channelId = yield* readPathParam("channelId");
      const body = yield* decodeJsonBody(ChannelMemberBodySchema);
      const channels = yield* ChannelService;

      yield* channels.addChannelMember(principal, channelId, body.actorId, body.role ?? "member");

      return jsonResponse({ ok: true });
    }),
  );

  app.addEffectRoute(
    "DELETE",
    "/v1/channels/:channelId/members/:actorId",
    Effect.gen(function* () {
      const principal = yield* requirePrincipalEffect;
      const channelId = yield* readPathParam("channelId");
      const actorId = yield* readPathParam("actorId");
      const channels = yield* ChannelService;

      yield* channels.removeChannelMember(principal, channelId, actorId);

      return jsonResponse({ ok: true });
    }),
  );

  app.addEffectRoute(
    "GET",
    "/v1/channels/:channelId/members",
    Effect.gen(function* () {
      const principal = yield* requirePrincipalEffect;
      const channelId = yield* readPathParam("channelId");
      const channels = yield* ChannelService;
      const members = yield* channels.listChannelMembers(principal, channelId);

      return jsonResponse({ members });
    }),
  );
};

const registerThreadRoutes = (app: MessageLayerHttpApp): void => {
  app.addEffectRoute(
    "POST",
    "/v1/threads",
    Effect.gen(function* () {
      const principal = yield* requirePrincipalEffect;
      const body = yield* decodeJsonBody(CreateThreadBodySchema);
      const channels = yield* ChannelService;

      const threadId = yield* channels.createThread(
        principal,
        body.channelId,
        body.parentMessageId,
        body.visibility ?? "private",
      );

      return jsonResponse({ threadId });
    }),
  );

  app.addEffectRoute(
    "GET",
    "/v1/channels/:channelId/threads",
    Effect.gen(function* () {
      const principal = yield* requirePrincipalEffect;
      const channelId = yield* readPathParam("channelId");
      const channels = yield* ChannelService;
      const threads = yield* channels.listThreads(principal, channelId);

      return jsonResponse({ threads });
    }),
  );
};

export const registerChannelRoutes = (app: MessageLayerHttpApp): void => {
  app.addEffectRoute(
    "POST",
    "/v1/channels",
    Effect.gen(function* () {
      const principal = yield* requirePrincipalEffect;
      const body = yield* decodeJsonBody(CreateChannelBodySchema);
      const channels = yield* ChannelService;

      const channelId = yield* channels.createChannel(
        principal,
        body.name,
        body.visibility ?? "private",
      );

      return jsonResponse({ channelId });
    }),
  );

  app.addEffectRoute(
    "GET",
    "/v1/channels",
    Effect.gen(function* () {
      const principal = yield* requirePrincipalEffect;
      const channels = yield* ChannelService;
      const list = yield* channels.listChannels(principal);

      return jsonResponse({ channels: list });
    }),
  );

  app.addEffectRoute(
    "DELETE",
    "/v1/channels/:channelId",
    Effect.gen(function* () {
      const principal = yield* requirePrincipalEffect;
      const channelId = yield* readPathParam("channelId");
      const channels = yield* ChannelService;

      yield* channels.deleteChannel(principal, channelId);

      return jsonResponse({ ok: true });
    }),
  );

  registerChannelMemberRoutes(app);
  registerThreadRoutes(app);
};
