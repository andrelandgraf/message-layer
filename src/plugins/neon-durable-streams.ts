import type { LiveOptions, StorageOptions } from "@neon/durable-streams";
import { Pool } from "pg";
import type { PluginRuntimeContext, ServerPlugin } from "../plugins.js";
import {
  createNeonDurableStreamsTransport,
  migrateNeonDurableStreams,
} from "../transports/neon-durable-streams.js";
import type {
  AuthenticatePrincipalResult,
  NeonDurableStreamsTransport,
} from "../transports/neon-durable-streams.js";
import { formatErrorDetail } from "../transports/neon-durable-streams/errors.js";
import { normalizeBasePath } from "../transports/neon-durable-streams/protocol.js";

export type NeonDurableStreamsPluginOptions = {
  readonly pool?: Pool;
  readonly connectionString?: string;
  readonly schema?: string;
  readonly environmentId?: string;
  readonly basePath?: string;
  readonly publicBaseUrl?: string;
  readonly allowedOrigins?: readonly string[];
  readonly storage?: StorageOptions;
  readonly live?: LiveOptions;
  readonly maxLiveSessionMs?: number;
  readonly autoMigrate?: boolean;
  readonly authenticatePrincipal?: (
    request: Request,
  ) => AuthenticatePrincipalResult | Promise<AuthenticatePrincipalResult>;
};

type ResolvedPluginPool = {
  readonly pool: Pool;
  readonly managedPool: Pool | null;
};

const resolvePluginPool = (
  options: NeonDurableStreamsPluginOptions | undefined,
  ctx: PluginRuntimeContext,
): ResolvedPluginPool => {
  if (options?.pool !== undefined) {
    return { pool: options.pool, managedPool: null };
  }

  const connectionString =
    options?.connectionString ??
    (ctx.config.storage.adapter === "postgres" ? ctx.config.storage.path : undefined) ??
    ctx.env.DATABASE_URL;

  if (connectionString === undefined || connectionString.trim().length === 0) {
    throw new Error(
      "neon-durable-streams plugin requires a Postgres pool, connectionString, or DATABASE_URL",
    );
  }

  const managedPool = new Pool({
    connectionString,
    ssl: { rejectUnauthorized: false },
    connectionTimeoutMillis: 10_000,
    query_timeout: 10_000,
  });

  return { pool: managedPool, managedPool };
};

const buildTransportOptions = (
  pool: Pool,
  basePath: string,
  ctx: PluginRuntimeContext,
  options: NeonDurableStreamsPluginOptions | undefined,
) => ({
  pool,
  service: ctx.service,
  bus: ctx.bus,
  schema: options?.schema,
  environmentId: options?.environmentId,
  basePath,
  publicBaseUrl: options?.publicBaseUrl,
  allowedOrigins: options?.allowedOrigins,
  storage: options?.storage,
  live: options?.live,
  maxLiveSessionMs: options?.maxLiveSessionMs,
  authenticatePrincipal: options?.authenticatePrincipal,
  logger: ctx.logger,
});

export type NeonDurableStreamsServerPlugin = ServerPlugin & {
  readonly getTransport: () => NeonDurableStreamsTransport | null;
};

export const neonDurableStreamsPlugin = (
  options?: NeonDurableStreamsPluginOptions,
): NeonDurableStreamsServerPlugin => {
  const basePath = normalizeBasePath(options?.basePath);

  if (!basePath.startsWith("/v1/")) {
    throw new Error(
      `neon-durable-streams plugin basePath must start with "/v1/" to stay behind message-layer auth (received "${basePath}")`,
    );
  }

  const autoMigrate = options?.autoMigrate ?? false;

  let transport: NeonDurableStreamsTransport | null = null;
  let managedPool: Pool | null = null;

  return {
    name: "neon-durable-streams",
    getTransport: () => transport,
    setup: async (ctx) => {
      const { pool, managedPool: ownedPool } = resolvePluginPool(options, ctx);

      try {
        if (autoMigrate) {
          await ctx.service.runtime.runPromise(
            migrateNeonDurableStreams(pool, {
              schema: options?.schema,
              environmentId: options?.environmentId,
              storageIdentity: options?.storage?.objects.identity,
            }),
          );
        }

        const activeTransport = createNeonDurableStreamsTransport(
          buildTransportOptions(pool, basePath, ctx, options),
        );

        managedPool = ownedPool;
        transport = activeTransport;
      } catch (error) {
        if (ownedPool !== null) {
          await ownedPool.end();
        }

        throw error;
      }
    },
    registerRoutes: (ctx) => {
      const activeTransport = transport;

      if (activeTransport === null) {
        return;
      }

      ctx.app.get(`${basePath}/_health`, async () => {
        try {
          const health = await activeTransport.inspectHealth();

          return Response.json(health, { status: health.ready ? 200 : 503 });
        } catch (error) {
          ctx.logger(
            `[neon-durable-streams] health check failed: ${formatErrorDetail(error)}`,
          );

          return Response.json({ ready: false }, { status: 503 });
        }
      });

      const forward = async (c: { readonly req: { readonly raw: Request } }) =>
        activeTransport.fetch(c.req.raw);

      ctx.app.all(`${basePath}/*`, forward);
    },
    dispose: async () => {
      const currentTransport = transport;
      const currentPool = managedPool;

      transport = null;
      managedPool = null;

      try {
        if (currentTransport !== null) {
          await currentTransport.close({ deadlineMs: 4000 });
        }
      } finally {
        if (currentPool !== null) {
          await currentPool.end();
        }
      }
    },
  };
};
