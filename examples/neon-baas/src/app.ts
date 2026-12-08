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
  createApp,
  createNeonDurableStreamsTransport,
  createPostgresDatabaseFromPool,
  matchesBasePath,
  migrateNeonDurableStreams,
  normalizeBasePath,
} from "message-layer";
import type {
  NeonDurableStreamsTransport,
  Principal,
  SqlDatabase,
  StorageAdapter,
} from "message-layer";
import { S3StorageAdapter } from "message-layer/storage/s3";
import type { Pool } from "pg";
import { createNeonAuthVerifier } from "./auth.js";

const SealRequestSchema = Schema.Struct({
  streamId: Schema.String,
  limit: Schema.optional(Schema.Finite.pipe(Schema.check(Schema.isInt(), Schema.isBetween({ minimum: 1, maximum: 200 })))),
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
    readonly defaultOrgId?: string;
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

export const createNeonBaasApp = async (options: NeonBaasAppOptions): Promise<NeonBaasApp> => {
  const logger = options.logger ?? (() => undefined);
  const databaseName = options.databaseName ?? "neondb";
  const basePath = normalizeBasePath(options.durableStreamsBasePath);

  const db = await createPostgresDatabaseFromPool(options.pool, {
    closePool: false,
    initializeSchema: options.initializeSchema ?? true,
  });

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

  const authenticatePrincipal = async (request: Request): Promise<Principal | null> => {
    if (authVerifier !== null) {
      const verified = await authVerifier.authenticateRequest(request);

      if (verified !== null) {
        return verified;
      }
    }

    if (options.allowHeaderPrincipalFallback ?? false) {
      return parseFallbackPrincipal(request);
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
    authenticatePrincipal,
    logger,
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
        { error: { code: "validation_error", message: "streamId (and optional integer limit 1..200) required" } },
        { status: 400 },
      );
    }

    const { streamId } = decoded.success;
    const limit = decoded.success.limit ?? 50;

    try {
      await service.assertCanReadStream(principal, streamId);
    } catch {
      return Response.json(
        { error: { code: "forbidden", message: "caller cannot read stream" } },
        { status: 403 },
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
    const triggerCheck = await parseTriggerDelivery(request.clone());

    const authorizedBySecret =
      options.cronSecret !== undefined &&
      options.cronSecret.length > 0 &&
      constantTimeBearerEquals(options.cronSecret, request.headers.get("authorization"));

    if (!triggerCheck.ok && !authorizedBySecret) {
      return Response.json(
        { error: { code: "unauthorized", message: "invalid trigger delivery or maintenance secret" } },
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
              auth: authVerifier !== null ? "neon-auth-jwks" : "header-fallback",
            },
          },
          { status: 200 },
        );
      } catch {
        return Response.json({ ok: false }, { status: 503 });
      }
    }

    if (pathname === "/internal/maintain" && request.method === "POST") {
      return handleMaintenance(request);
    }

    if (matchesBasePath(pathname, basePath)) {
      return transport.fetch(request);
    }

    if (pathname === "/v1/realtime/seal" && request.method === "POST") {
      const principal = await authenticatePrincipal(request);

      if (principal === null) {
        return Response.json(
          { error: { code: "unauthorized", message: "missing or invalid bearer token" } },
          { status: 401 },
        );
      }

      return handleRealtimeSeal(request, principal);
    }

    if (pathname.startsWith("/v1/")) {
      const principal = await authenticatePrincipal(request);

      if (principal === null) {
        return Response.json(
          { error: { code: "unauthorized", message: "missing or invalid bearer token" } },
          { status: 401 },
        );
      }

      return forwardWithPrincipal(request, principal);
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
