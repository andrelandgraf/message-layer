import { Effect } from "effect";
import { HttpServerRequest, HttpServerResponse } from "effect/http";
import { ArtifactService } from "../core/artifacts.js";
import { AuditService } from "../core/audit.js";
import { ClientService } from "../core/clients.js";
import { CommandService } from "../core/commands.js";
import { PermissionDeniedError } from "../core/errors.js";
import { decodeStrictBase64, sanitizeDispositionFilename } from "../core/utils.js";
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
  ClientBodySchema,
  RegisterArtifactBodySchema,
  RegisterCommandBodySchema,
} from "./schemas.js";

const registerCommandRoutes = (app: MessageLayerHttpApp): void => {
  app.addEffectRoute(
    "POST",
    "/v1/commands",
    Effect.gen(function* () {
      const principal = yield* requirePrincipalEffect;
      const body = yield* decodeJsonBody(RegisterCommandBodySchema);
      const commands = yield* CommandService;

      const result = yield* commands.registerCommand(principal, {
        name: body.name,
        description: body.description,
        argsSchema: body.argsSchema,
        channelId: body.channelId,
      });

      return jsonResponse(result, 201);
    }),
  );

  app.addEffectRoute(
    "GET",
    "/v1/commands",
    Effect.gen(function* () {
      const principal = yield* requirePrincipalEffect;
      const req = yield* HttpServerRequest.HttpServerRequest;
      const channelId = getSearchParams(req).get("channelId") ?? null;
      const commands = yield* CommandService;
      const list = yield* commands.listCommands(principal, channelId);

      return jsonResponse({ commands: list });
    }),
  );

  app.addEffectRoute(
    "DELETE",
    "/v1/commands/:commandId",
    Effect.gen(function* () {
      const principal = yield* requirePrincipalEffect;
      const commandId = yield* readPathParam("commandId");
      const commands = yield* CommandService;

      yield* commands.deleteCommand(principal, commandId);

      return jsonResponse({ ok: true });
    }),
  );
};

const registerArtifactRoutes = (app: MessageLayerHttpApp): void => {
  app.addEffectRoute(
    "POST",
    "/v1/artifacts",
    Effect.gen(function* () {
      const principal = yield* requirePrincipalEffect;
      const body = yield* decodeJsonBody(RegisterArtifactBodySchema);
      const content = yield* decodeStrictBase64(body.contentBase64);
      const artifacts = yield* ArtifactService;

      const record = yield* artifacts.registerArtifact(principal, {
        streamId: body.streamId,
        streamType: body.streamType,
        filename: body.filename,
        contentType: body.contentType,
        content,
        sha256: body.sha256,
      });

      return jsonResponse({ artifact: record });
    }),
  );

  app.addEffectRoute(
    "GET",
    "/v1/artifacts/:artifactId",
    Effect.gen(function* () {
      const principal = yield* requirePrincipalEffect;
      const artifactId = yield* readPathParam("artifactId");
      const artifacts = yield* ArtifactService;
      const record = yield* artifacts.getArtifactMetadata(principal, artifactId);

      return jsonResponse({ artifact: record });
    }),
  );

  app.addEffectRoute(
    "GET",
    "/v1/artifacts/:artifactId/content",
    Effect.gen(function* () {
      const principal = yield* requirePrincipalEffect;
      const artifactId = yield* readPathParam("artifactId");
      const artifacts = yield* ArtifactService;
      const { metadata, content } = yield* artifacts.downloadArtifact(principal, artifactId);

      return HttpServerResponse.uint8Array(new Uint8Array(content), {
        status: 200,
        contentType: metadata.contentType,
        headers: {
          "x-content-type-options": "nosniff",
          "content-disposition": `attachment; filename="${sanitizeDispositionFilename(metadata.filename)}"`,
          "x-artifact-id": metadata.id,
          "x-artifact-size": String(metadata.size),
          "x-artifact-sha256": metadata.sha256,
        },
      });
    }),
  );

  app.addEffectRoute(
    "GET",
    "/v1/streams/:streamId/artifacts",
    Effect.gen(function* () {
      const principal = yield* requirePrincipalEffect;
      const streamId = yield* readPathParam("streamId");
      const req = yield* HttpServerRequest.HttpServerRequest;
      const includeDeleted = getSearchParams(req).get("includeDeleted") === "true";
      const artifacts = yield* ArtifactService;
      const list = yield* artifacts.listArtifacts(principal, streamId, { includeDeleted });

      return jsonResponse({ artifacts: list });
    }),
  );

  app.addEffectRoute(
    "DELETE",
    "/v1/artifacts/:artifactId",
    Effect.gen(function* () {
      const principal = yield* requirePrincipalEffect;
      const artifactId = yield* readPathParam("artifactId");
      const req = yield* HttpServerRequest.HttpServerRequest;
      const reason = getSearchParams(req).get("reason") ?? "";
      const artifacts = yield* ArtifactService;

      yield* artifacts.deleteArtifact(principal, artifactId, reason);

      return jsonResponse({ ok: true });
    }),
  );
};

const registerAuditAndClientRoutes = (app: MessageLayerHttpApp): void => {
  app.addEffectRoute(
    "POST",
    "/v1/clients",
    Effect.gen(function* () {
      const principal = yield* requirePrincipalEffect;
      const body = yield* decodeJsonBody(ClientBodySchema);
      const clients = yield* ClientService;
      const clientId = yield* clients.registerClient(principal, body.endpoint, body.metadata ?? {});

      return jsonResponse({ clientId });
    }),
  );

  app.addEffectRoute(
    "GET",
    "/v1/audit/rows",
    Effect.gen(function* () {
      const principal = yield* requirePrincipalEffect;

      if (!principal.scopes.includes("audit:read")) {
        return yield* PermissionDeniedError.make({ message: "missing audit:read scope" });
      }

      const req = yield* HttpServerRequest.HttpServerRequest;
      const query = getSearchParams(req);
      const actorId = query.get("actorId") ?? undefined;
      const parsedLimit = yield* decodeOptionalIntQueryParam(query, "limit");
      const limit = parsedLimit === undefined ? undefined : Math.max(1, Math.min(5000, parsedLimit));
      const audit = yield* AuditService;
      const rows = yield* audit.auditRows(principal.orgId, { actorId, limit });

      return jsonResponse({ rows });
    }),
  );

  app.addEffectRoute(
    "GET",
    "/v1/audit/verify",
    Effect.gen(function* () {
      const principal = yield* requirePrincipalEffect;

      if (!principal.scopes.includes("audit:read")) {
        return yield* PermissionDeniedError.make({ message: "missing audit:read scope" });
      }

      const audit = yield* AuditService;
      const result = yield* audit.verifyAuditChain(principal.orgId);

      return jsonResponse(result);
    }),
  );
};

export const registerResourceRoutes = (app: MessageLayerHttpApp): void => {
  registerCommandRoutes(app);
  registerArtifactRoutes(app);
  registerAuditAndClientRoutes(app);
};
