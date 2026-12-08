import { Effect } from "effect";
import { GrantService } from "../core/grants.js";
import { OrgService } from "../core/orgs.js";
import type { MessageLayerHttpApp } from "./app.js";
import {
  decodeJsonBody,
  decodeOptionalJsonBody,
  jsonResponse,
  readPathParam,
  requirePrincipalEffect,
} from "./helpers.js";
import {
  CreateActorBodySchema,
  CreateOrgBodySchema,
  RevokeAllGrantsBodySchema,
} from "./schemas.js";

export const registerOrgRoutes = (app: MessageLayerHttpApp): void => {
  app.addEffectRoute("GET", "/health", Effect.succeed(jsonResponse({ ok: true })));

  app.addEffectRoute(
    "POST",
    "/v1/orgs",
    Effect.gen(function* () {
      const body = yield* decodeJsonBody(CreateOrgBodySchema);
      const orgs = yield* OrgService;
      const orgId = yield* orgs.createOrg(body.name);

      return jsonResponse({ orgId });
    }),
  );

  app.addEffectRoute(
    "POST",
    "/v1/actors",
    Effect.gen(function* () {
      const body = yield* decodeJsonBody(CreateActorBodySchema);
      const orgs = yield* OrgService;
      const actorId = yield* orgs.createActor(body.orgId, body.actorType, body.displayName);

      return jsonResponse({ actorId });
    }),
  );

  app.addEffectRoute(
    "DELETE",
    "/v1/orgs/:orgId",
    Effect.gen(function* () {
      const principal = yield* requirePrincipalEffect;
      const orgId = yield* readPathParam("orgId");
      const orgs = yield* OrgService;

      yield* orgs.deleteOrg(principal, orgId);

      return jsonResponse({ ok: true });
    }),
  );

  app.addEffectRoute(
    "GET",
    "/v1/actors",
    Effect.gen(function* () {
      const principal = yield* requirePrincipalEffect;
      const orgs = yield* OrgService;
      const actors = yield* orgs.listActorSummaries(principal);

      return jsonResponse({ actors });
    }),
  );

  app.addEffectRoute(
    "GET",
    "/v1/members",
    Effect.gen(function* () {
      const principal = yield* requirePrincipalEffect;
      const orgs = yield* OrgService;
      const members = yield* orgs.listMembers(principal);

      return jsonResponse({ members });
    }),
  );

  app.addEffectRoute(
    "POST",
    "/v1/actors/:actorId/revoke-grants",
    Effect.gen(function* () {
      const principal = yield* requirePrincipalEffect;
      const actorId = yield* readPathParam("actorId");
      const parsed = yield* decodeOptionalJsonBody(RevokeAllGrantsBodySchema);
      const grants = yield* GrantService;

      const result = yield* grants.revokeAllGrantsForActor(
        principal,
        actorId,
        parsed?.reason ?? "",
      );

      return jsonResponse(result);
    }),
  );

  app.addEffectRoute(
    "GET",
    "/v1/actors/:actorId/grants",
    Effect.gen(function* () {
      const principal = yield* requirePrincipalEffect;
      const actorId = yield* readPathParam("actorId");
      const grants = yield* GrantService;
      const list = yield* grants.listActorEffectiveGrants(principal, actorId);

      return jsonResponse({ grants: list });
    }),
  );
};
