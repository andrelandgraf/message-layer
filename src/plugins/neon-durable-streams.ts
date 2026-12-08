import type { LiveOptions, StorageOptions, SubscriptionOptions } from "@neon/durable-streams";
import { migrate } from "@neon/durable-streams/migrations";
import { Pool } from "pg";
import type { Principal } from "../core/schemas.js";
import type { FetchWrapper, PluginRuntimeContext, ServerPlugin } from "../plugins.js";
import {
  createNeonDurableStreamsTransport,
  matchesBasePath,
  normalizeBasePath,
  toTransportErrorMessage,
} from "../transports/neon-durable-streams.js";
import type { NeonDurableStreamsTransport } from "../transports/neon-durable-streams.js";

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
  readonly subscriptions?: SubscriptionOptions;
  readonly allowExternalWrites?: boolean;
  readonly mirrorEvents?: boolean;
  readonly autoMigrate?: boolean;
  readonly authenticatePrincipal?: (
    request: Request,
  ) => Principal | null | Promise<Principal | null>;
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
  });

  return { pool: managedPool, managedPool };
};

const buildMountWrapper = (
  basePath: string,
  activeTransport: NeonDurableStreamsTransport,
  logger: (message: string) => void,
): FetchWrapper => {
  const healthPath = `${basePath}/_health`;

  return (next) => async (request: Request, ...args: unknown[]) => {
    const { pathname } = new URL(request.url);

    if (pathname === healthPath && request.method === "GET") {
      try {
        const health = await activeTransport.inspectHealth();

        return Response.json(health, { status: 200 });
      } catch (error) {
        logger(`[neon-durable-streams] health check failed: ${toTransportErrorMessage(error)}`);

        return Response.json({ ready: false }, { status: 503 });
      }
    }

    if (matchesBasePath(pathname, basePath)) {
      return activeTransport.fetch(request);
    }

    return next(request, ...args);
  };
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
  subscriptions: options?.subscriptions,
  allowExternalWrites: options?.allowExternalWrites,
  mirrorEvents: options?.mirrorEvents,
  authenticatePrincipal: options?.authenticatePrincipal,
  logger: ctx.logger,
});

export const neonDurableStreamsPlugin = (
  options?: NeonDurableStreamsPluginOptions,
): ServerPlugin => {
  const basePath = normalizeBasePath(options?.basePath);
  const autoMigrate = options?.autoMigrate ?? true;

  let transport: NeonDurableStreamsTransport | null = null;
  let managedPool: Pool | null = null;

  return {
    name: "neon-durable-streams",
    setup: async (ctx) => {
      const { pool, managedPool: ownedPool } = resolvePluginPool(options, ctx);

      try {
        if (autoMigrate) {
          await migrate(pool, {
            schema: options?.schema,
            environmentId: options?.environmentId,
            storageIdentity: options?.storage?.objects.identity,
          });
        }

        const activeTransport = createNeonDurableStreamsTransport(
          buildTransportOptions(pool, basePath, ctx, options),
        );

        managedPool = ownedPool;
        transport = activeTransport;
        ctx.wrapFetch(buildMountWrapper(basePath, activeTransport, ctx.logger));
      } catch (error) {
        if (ownedPool !== null) {
          await ownedPool.end();
        }

        throw error;
      }
    },
    dispose: async () => {
      const currentTransport = transport;
      const currentPool = managedPool;

      transport = null;
      managedPool = null;

      if (currentTransport !== null) {
        await currentTransport.close();
      }

      if (currentPool !== null) {
        await currentPool.end();
      }
    },
  };
};
