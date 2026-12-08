import { Effect } from "effect";
import { HttpServerRequest } from "effect/http";
import { ResourceNotFoundError, ValidationFailedError } from "../core/errors.js";
import { GrantService } from "../core/grants.js";
import { PermissionRequestService } from "../core/permission-requests.js";
import type { MessageLayerHttpApp } from "./app.js";
import {
  decodeJsonBody,
  getSearchParams,
  jsonResponse,
  readPathParam,
  requirePrincipalEffect,
} from "./helpers.js";
import {
  CreateGrantBodySchema,
  CreatePermissionRequestBodySchema,
  ResolvePermissionRequestBodySchema,
} from "./schemas.js";

const registerPermissionRequestRoutes = (app: MessageLayerHttpApp): void => {
  app.addEffectRoute(
    "POST",
    "/v1/permission-requests",
    Effect.gen(function* () {
      const principal = yield* requirePrincipalEffect;
      const body = yield* decodeJsonBody(CreatePermissionRequestBodySchema);
      const requests = yield* PermissionRequestService;

      const requestId = yield* requests.createPermissionRequest({
        principal,
        action: body.action,
        resourceType: body.resourceType,
        resourceId: body.resourceId ?? null,
        context: body.context ?? {},
      });

      return jsonResponse({ requestId });
    }),
  );

  app.addEffectRoute(
    "GET",
    "/v1/permission-requests",
    Effect.gen(function* () {
      const principal = yield* requirePrincipalEffect;
      const req = yield* HttpServerRequest.HttpServerRequest;
      const actorId = getSearchParams(req).get("actorId") ?? undefined;
      const requests = yield* PermissionRequestService;
      const list = yield* requests.listOpenPermissionRequests(principal, actorId);

      return jsonResponse({ requests: list });
    }),
  );

  app.addEffectRoute(
    "GET",
    "/v1/permission-requests/:requestId",
    Effect.gen(function* () {
      const principal = yield* requirePrincipalEffect;
      const requestId = yield* readPathParam("requestId");
      const requests = yield* PermissionRequestService;
      const request = yield* requests.getPermissionRequest(principal, requestId);

      if (request === null) {
        return yield* ResourceNotFoundError.make({
          message: `permission request not found: ${requestId}`,
        });
      }

      return jsonResponse({ request });
    }),
  );

  app.addEffectRoute(
    "POST",
    "/v1/permission-requests/:requestId/resolve",
    Effect.gen(function* () {
      const principal = yield* requirePrincipalEffect;
      const requestId = yield* readPathParam("requestId");
      const body = yield* decodeJsonBody(ResolvePermissionRequestBodySchema);
      const requests = yield* PermissionRequestService;

      const result = yield* requests.resolvePermissionRequest({
        principal,
        requestId,
        approve: body.approve,
        options: {
          notes: body.notes,
          expiresAt: body.expiresAt ?? null,
          maxUses: body.maxUses ?? null,
        },
      });

      return jsonResponse({ ok: true, ...result });
    }),
  );
};

export const registerGrantRoutes = (app: MessageLayerHttpApp): void => {
  app.addEffectRoute(
    "POST",
    "/v1/grants",
    Effect.gen(function* () {
      const principal = yield* requirePrincipalEffect;
      const body = yield* decodeJsonBody(CreateGrantBodySchema);
      const grants = yield* GrantService;

      const grantId = yield* grants.createGrant({
        principal,
        actorId: body.actorId,
        resourceType: body.resourceType,
        resourceId: body.resourceId ?? null,
        capability: body.capability,
        expiresAt: body.expiresAt ?? null,
        constraints: body.constraints ?? {},
        maxUses: body.maxUses ?? null,
      });

      return jsonResponse({ grantId });
    }),
  );

  app.addEffectRoute(
    "POST",
    "/v1/grants/:grantId/revoke",
    Effect.gen(function* () {
      const principal = yield* requirePrincipalEffect;
      const grantId = yield* readPathParam("grantId");
      const grants = yield* GrantService;

      yield* grants.revokeGrant(principal, grantId);

      return jsonResponse({ ok: true });
    }),
  );

  app.addEffectRoute(
    "GET",
    "/v1/grants/check",
    Effect.gen(function* () {
      const principal = yield* requirePrincipalEffect;
      const req = yield* HttpServerRequest.HttpServerRequest;
      const query = getSearchParams(req);
      const actorId = query.get("actorId") ?? principal.actorId;
      const capability = query.get("capability");

      if (capability === null || capability.length === 0) {
        return yield* ValidationFailedError.make({
          message: "capability query param required",
        });
      }

      const grants = yield* GrantService;
      const hasGrant = yield* grants.checkGrantForPrincipal(principal, actorId, capability);

      return jsonResponse({ hasGrant });
    }),
  );

  registerPermissionRequestRoutes(app);
};
