import { timingSafeEqual } from "node:crypto";
import { createNeonRealtimeNotifier } from "@neon/durable-streams/neon";
import { createS3ChunkStorage } from "@neon/durable-streams/s3";
import { parseTriggerDelivery } from "@neon/functions/triggers";
import { createRealtime, rawSql } from "@neon/realtime/server";
import { Effect, Result, Schema } from "effect";
import {
  InProcessEventBus,
  LocalFileSystemStorageAdapter,
  MessageLayer,
  NotFoundError,
  PermissionError,
  createApp,
  createPostgresDatabaseFromPool,
} from "message-layer";
import type { Principal, SqlDatabase, StorageAdapter } from "message-layer";
import { S3StorageAdapter } from "message-layer/storage/s3";
import {
  createNeonDurableStreamsTransport,
  migrateNeonDurableStreams,
} from "message-layer/transports/neon-durable-streams";
import type {
  AuthenticatedStreamPrincipal,
  NeonDurableStreamsTransport,
} from "message-layer/transports/neon-durable-streams";
import type { Pool } from "pg";
import { AuthBackendUnavailableError, createNeonAuthVerifier } from "./auth.js";

export const IDENTITY_TABLE_SQL = `
CREATE TABLE IF NOT EXISTS neon_auth_identities (
  org_id TEXT NOT NULL,
  subject TEXT NOT NULL,
  actor_id TEXT NOT NULL,
  created_at TEXT NOT NULL,
  PRIMARY KEY (org_id, subject)
);
`;

const SealRequestSchema = Schema.Struct({
  streamId: Schema.String,
  limit: Schema.optional(
    Schema.Finite.pipe(Schema.check(Schema.isInt(), Schema.isBetween({ minimum: 1, maximum: 200 }))),
  ),
});

export type NeonBaasAppOptions = {
  readonly pool: Pool;
  readonly databaseName?: string;
  readonly initializeSchema?: boolean;
  readonly autoMigrateStreams?: boolean;
  readonly durableStreamsSchema?: string;
  readonly durableStreamsBasePath?: string;
  readonly environmentId?: string;
  readonly allowedOrigins?: readonly string[];
  readonly auth?: {
    readonly jwksUrl: string;
    readonly issuer?: string;
    readonly audience?: string;
    readonly defaultOrgId?: string;
    readonly refreshCooldownMs?: number;
    readonly fetch?: (url: string) => Promise<Response>;
  };
  readonly allowHeaderPrincipalFallback?: boolean;
  readonly objectStorage?: {
    readonly endpoint: string;
    readonly region: string;
    readonly artifactsBucket: string;
    readonly streamsBucket?: string;
    readonly accessKeyId?: string;
    readonly secretAccessKey?: string;
    readonly allowHttp?: boolean;
  };
  readonly localArtifactsDir?: string;
  readonly realtime?: {
    readonly url?: string;
    readonly secret: string;
  };
  readonly cronSecret?: string;
  readonly logger?: (message: string) => void;
};

export type NeonBaasApp = {
  readonly fetch: (request: Request) => Promise<Response>;
  readonly service: MessageLayer;
  readonly db: SqlDatabase;
  readonly transport: NeonDurableStreamsTransport;
  readonly close: () => Promise<void>;
};

type LiveMessageRow = {
  readonly id: string;
  readonly org_id: string;
  readonly stream_id: string;
  readonly stream_seq: number;
  readonly actor_id: string;
  readonly created_at: string;
  readonly redacted: number;
};

const formatErrorMessage = (error: unknown): string =>
  error instanceof Error ? error.message : String(error);

const normalizeStreamBasePath = (raw?: string): string => {
  const trimmed = (raw ?? "/v1/stream").trim();
  const withLeading = trimmed.startsWith("/") ? trimmed : `/${trimmed}`;

  return withLeading.length > 1 && withLeading.endsWith("/")
    ? withLeading.slice(0, -1)
    : withLeading;
};

const matchesPrefix = (pathname: string, basePath: string): boolean =>
  pathname === basePath || pathname.startsWith(`${basePath}/`);

const constantTimeBearerEquals = (expected: string, headerValue: string | null): boolean => {
  if (headerValue === null) {
    return false;
  }

  const [scheme, token, ...rest] = headerValue.trim().split(/\s+/u);

  if (scheme?.toLowerCase() !== "bearer" || token === undefined || rest.length > 0) {
    return false;
  }

  const expectedBuf = Buffer.from(expected, "utf8");
  const actualBuf = Buffer.from(token, "utf8");

  if (expectedBuf.length !== actualBuf.length) {
    return false;
  }

  return timingSafeEqual(expectedBuf, actualBuf);
};

const parseFallbackPrincipal = (request: Request): Principal | null => {
  const raw = request.headers.get("x-principal");

  if (raw === null || raw.trim().length === 0) {
    return null;
  }

  const FallbackPrincipalSchema = Schema.Struct({
    actorId: Schema.String,
    orgId: Schema.String,
    scopes: Schema.Array(Schema.String),
    provider: Schema.optional(Schema.String),
  });

  const decoded = Schema.decodeResult(Schema.fromJsonString(FallbackPrincipalSchema))(raw);

  if (Result.isFailure(decoded)) {
    return null;
  }

  return {
    actorId: decoded.success.actorId,
    orgId: decoded.success.orgId,
    scopes: [...decoded.success.scopes],
    provider: decoded.success.provider ?? "header",
  };
};

const createAppStorage = (options: NeonBaasAppOptions): StorageAdapter => {
  if (options.objectStorage !== undefined) {
    return new S3StorageAdapter({
      bucket: options.objectStorage.artifactsBucket,
      region: options.objectStorage.region,
      endpoint: options.objectStorage.endpoint,
      forcePathStyle: true,
      credentials:
        options.objectStorage.accessKeyId !== undefined &&
        options.objectStorage.secretAccessKey !== undefined
          ? {
              accessKeyId: options.objectStorage.accessKeyId,
              secretAccessKey: options.objectStorage.secretAccessKey,
            }
          : undefined,
    });
  }

  return new LocalFileSystemStorageAdapter(
    options.localArtifactsDir ?? ".data/neon-baas-artifacts",
  );
};

const createIdentityResolver = (db: SqlDatabase, service: MessageLayer) => {
  const inflight = new Map<string, Promise<string>>();

  const provision = async (
    orgId: string,
    subject: string,
    displayName: string,
  ): Promise<string> => {
    const existing = await db.query(
      "SELECT actor_id FROM neon_auth_identities WHERE org_id = ? AND subject = ?",
      [orgId, subject],
    );

    const mapped = existing.rows[0]?.actor_id;

    if (typeof mapped === "string" && mapped.length > 0) {
      return mapped;
    }

    const newActorId = await service.createActor(orgId, "human", displayName);

    const inserted = await db.query(
      `INSERT INTO neon_auth_identities (org_id, subject, actor_id, created_at)
       VALUES (?, ?, ?, ?)
       ON CONFLICT (org_id, subject) DO NOTHING
       RETURNING actor_id`,
      [orgId, subject, newActorId, new Date().toISOString()],
    );

    if (inserted.rows.length > 0) {
      return newActorId;
    }

    await db.query("DELETE FROM actors WHERE org_id = ? AND id = ?", [orgId, newActorId]);

    const resolved = await db.query(
      "SELECT actor_id FROM neon_auth_identities WHERE org_id = ? AND subject = ?",
      [orgId, subject],
    );

    const finalId = resolved.rows[0]?.actor_id;

    if (typeof finalId !== "string" || finalId.length === 0) {
      throw new Error(`Failed to persist identity mapping for subject ${subject} in org ${orgId}`);
    }

    return finalId;
  };

  return (orgId: string, subject: string, displayName: string): Promise<string> => {
    const key = `${orgId}:${subject}`;
    const existing = inflight.get(key);

    if (existing !== undefined) {
      return existing;
    }

    const pending = provision(orgId, subject, displayName).finally(() => {
      inflight.delete(key);
    });

    inflight.set(key, pending);

    return pending;
  };
};

export const createNeonBaasApp = async (options: NeonBaasAppOptions): Promise<NeonBaasApp> => {
  const logger = options.logger ?? (() => undefined);
  const databaseName = options.databaseName ?? "neondb";
  const basePath = normalizeStreamBasePath(options.durableStreamsBasePath);

  const db = await createPostgresDatabaseFromPool(options.pool, {
    closePool: false,
    initializeSchema: options.initializeSchema ?? true,
  });

  if (options.initializeSchema ?? true) {
    await db.query(IDENTITY_TABLE_SQL);
  }

  const bus = new InProcessEventBus(logger);
  const storage = createAppStorage(options);
  const service = new MessageLayer(db, { bus, storage });
  const httpApp = createApp(service);

  const chunkObjects =
    options.objectStorage?.streamsBucket !== undefined
      ? createS3ChunkStorage({
          endpoint: options.objectStorage.endpoint,
          region: options.objectStorage.region,
          bucket: options.objectStorage.streamsBucket,
          allowHttp: options.objectStorage.allowHttp,
          credentials:
            options.objectStorage.accessKeyId !== undefined &&
            options.objectStorage.secretAccessKey !== undefined
              ? {
                  accessKeyId: options.objectStorage.accessKeyId,
                  secretAccessKey: options.objectStorage.secretAccessKey,
                }
              : undefined,
        })
      : undefined;

  const notifier =
    options.realtime?.url !== undefined
      ? createNeonRealtimeNotifier({
          url: options.realtime.url,
          secret: options.realtime.secret,
          db: databaseName,
          onError: (error) => {
            logger(`[neon-realtime] ${formatErrorMessage(error)}`);
          },
        })
      : undefined;

  const realtimeSealer =
    options.realtime !== undefined
      ? createRealtime({
          secret: options.realtime.secret,
          db: databaseName,
        })
      : null;

  if (options.autoMigrateStreams ?? true) {
    await Effect.runPromise(
      migrateNeonDurableStreams(options.pool, {
        schema: options.durableStreamsSchema,
        environmentId: options.environmentId,
        storageIdentity: chunkObjects?.identity,
      }),
    );
  }

  const authVerifier =
    options.auth !== undefined ? createNeonAuthVerifier(options.auth) : null;
  const resolveOrProvisionActorId = createIdentityResolver(db, service);

  const authenticateSession = async (
    request: Request,
  ): Promise<AuthenticatedStreamPrincipal | null> => {
    if (authVerifier !== null) {
      const identity = await authVerifier.verifyRequest(request);

      if (identity !== null) {
        const actorId = await resolveOrProvisionActorId(
          identity.orgId,
          identity.subject,
          identity.displayName,
        );

        return {
          principal: {
            actorId,
            orgId: identity.orgId,
            scopes: [...identity.scopes],
            provider: "neon-auth",
          },
          expiresAt: identity.expiresAtMs,
        };
      }
    }

    if (options.allowHeaderPrincipalFallback ?? false) {
      const fallback = parseFallbackPrincipal(request);

      return fallback === null ? null : { principal: fallback };
    }

    return null;
  };

  const transport = createNeonDurableStreamsTransport({
    pool: options.pool,
    service,
    bus,
    schema: options.durableStreamsSchema,
    environmentId: options.environmentId,
    basePath,
    allowedOrigins: options.allowedOrigins,
    storage: chunkObjects === undefined ? undefined : { objects: chunkObjects },
    live: notifier === undefined ? undefined : { notifier },
    authenticatePrincipal: authenticateSession,
    logger,
    onError: (error) => {
      logger(`[neon-durable-streams] ${formatErrorMessage(error)}`);
    },
  });

  const handleRealtimeSeal = async (request: Request, principal: Principal): Promise<Response> => {
    if (realtimeSealer === null) {
      return Response.json(
        { error: { code: "realtime_unconfigured", message: "Neon Realtime is not configured" } },
        { status: 503 },
      );
    }

    const rawText = await request.text();
    const decoded = Schema.decodeResult(Schema.fromJsonString(SealRequestSchema))(rawText);

    if (Result.isFailure(decoded)) {
      return Response.json(
        {
          error: {
            code: "validation_error",
            message: "streamId (and optional integer limit 1..200) required",
          },
        },
        { status: 400 },
      );
    }

    const { streamId } = decoded.success;
    const limit = decoded.success.limit ?? 50;

    try {
      await service.assertCanReadStream(principal, streamId);
    } catch (error) {
      if (error instanceof PermissionError || error instanceof NotFoundError) {
        return Response.json(
          { error: { code: "forbidden", message: "caller cannot read stream" } },
          { status: 403 },
        );
      }

      logger(`[neon-realtime] seal authorization failed: ${formatErrorMessage(error)}`);

      return Response.json(
        { error: { code: "internal_error", message: "failed to authorize stream" } },
        { status: 500 },
      );
    }

    const sealed = await realtimeSealer.seal({
      query: rawSql<LiveMessageRow>(
        "SELECT id, org_id, stream_id, stream_seq, actor_id, created_at, redacted FROM messages WHERE org_id = $1 AND stream_id = $2 ORDER BY stream_seq DESC LIMIT $3",
        [principal.orgId, streamId, limit],
      ),
    });

    return Response.json({
      realtimeUrl: options.realtime?.url ?? null,
      sealedQuery: sealed,
    });
  };

  const handleMaintenance = async (request: Request): Promise<Response> => {
    const authorizedBySecret =
      options.cronSecret !== undefined &&
      options.cronSecret.length > 0 &&
      constantTimeBearerEquals(options.cronSecret, request.headers.get("authorization"));

    const authorizedByTrigger = (await parseTriggerDelivery(request.clone())).ok;

    if (!authorizedBySecret && !authorizedByTrigger) {
      return Response.json(
        {
          error: {
            code: "unauthorized",
            message: "invalid trigger delivery or maintenance secret",
          },
        },
        { status: 401 },
      );
    }

    const result = await transport.maintain({
      maxChunks: 64,
      maxSubscriptionWork: 64,
      timeBudgetMs: 40_000,
    });

    return Response.json({ ok: true, maintenance: result });
  };

  const forwardWithPrincipal = async (request: Request, principal: Principal): Promise<Response> => {
    const headers = new Headers(request.headers);

    headers.set("x-principal", JSON.stringify(principal));

    const forwarded = new Request(request, { headers });

    return httpApp.fetch(forwarded);
  };

  const authenticateOrRespond = async (request: Request): Promise<Principal | Response> => {
    try {
      const session = await authenticateSession(request);

      if (session === null) {
        return Response.json(
          { error: { code: "unauthorized", message: "missing or invalid bearer token" } },
          { status: 401 },
        );
      }

      return session.principal;
    } catch (error) {
      if (error instanceof AuthBackendUnavailableError) {
        logger(`[neon-auth] JWKS lookup failed: ${formatErrorMessage(error)}`);

        return Response.json(
          { error: { code: "auth_unavailable", message: "authentication backend unavailable" } },
          { status: 503 },
        );
      }

      logger(`[neon-auth] identity provisioning failed: ${formatErrorMessage(error)}`);

      return Response.json(
        { error: { code: "internal_error", message: "failed to provision authenticated actor" } },
        { status: 500 },
      );
    }
  };

  const fetch = async (request: Request): Promise<Response> => {
    const { pathname } = new URL(request.url);

    if (pathname === "/health" && request.method === "GET") {
      try {
        const streamsHealth = await transport.inspectHealth();

        return Response.json(
          {
            ok: streamsHealth.ready,
            primitives: {
              postgres: true,
              durableStreams: streamsHealth,
              objectStorage: options.objectStorage !== undefined ? "neon-s3" : "local",
              realtime: realtimeSealer !== null,
              auth: authVerifier !== null ? "neon-auth-jwks" : "disabled",
            },
          },
          { status: streamsHealth.ready ? 200 : 503 },
        );
      } catch (error) {
        logger(`[neon-baas] health check failed: ${formatErrorMessage(error)}`);

        return Response.json({ ok: false }, { status: 503 });
      }
    }

    if (pathname === "/internal/maintain" && request.method === "POST") {
      return handleMaintenance(request);
    }

    if (matchesPrefix(pathname, basePath)) {
      return transport.fetch(request);
    }

    if (pathname === "/v1/realtime/seal" && request.method === "POST") {
      const principalOrResponse = await authenticateOrRespond(request);

      if (principalOrResponse instanceof Response) {
        return principalOrResponse;
      }

      return handleRealtimeSeal(request, principalOrResponse);
    }

    if (pathname.startsWith("/v1/")) {
      const principalOrResponse = await authenticateOrRespond(request);

      if (principalOrResponse instanceof Response) {
        return principalOrResponse;
      }

      return forwardWithPrincipal(request, principalOrResponse);
    }

    return httpApp.fetch(request);
  };

  return {
    fetch,
    service,
    db,
    transport,
    close: async () => {
      await transport.close();
      notifier?.close();
      chunkObjects?.close();
      await httpApp.dispose();
      await service.dispose();
      await db.close?.();
    },
  };
};
