import { attachDatabasePool } from "@neon/functions";
import { Pool } from "pg";
import { createNeonBaasApp } from "./app.js";
import type { NeonBaasApp } from "./app.js";
import { readDurableStreamsEnv } from "./env.js";

const requireEnv = (name: string): string => {
  const value = process.env[name]?.trim();

  if (value === undefined || value.length === 0) {
    throw new Error(`Missing required environment variable: ${name}`);
  }

  return value;
};

const resolveAuthIssuer = (): string | undefined => {
  const explicit = process.env.NEON_AUTH_ISSUER?.trim();

  if (explicit !== undefined && explicit.length > 0) {
    return explicit;
  }

  const baseUrl = process.env.NEON_AUTH_BASE_URL?.trim();

  return baseUrl !== undefined && baseUrl.length > 0 ? new URL(baseUrl).origin : undefined;
};

const databaseUrl = requireEnv("DATABASE_URL");
const databaseName = decodeURIComponent(new URL(databaseUrl).pathname.slice(1)) || "neondb";

const pool = new Pool({
  connectionString: databaseUrl,
  max: 5,
  connectionTimeoutMillis: 10_000,
  query_timeout: 10_000,
});

attachDatabasePool(pool);

let appPromise: Promise<NeonBaasApp> | null = null;

const getApp = async (): Promise<NeonBaasApp> => {
  if (appPromise === null) {
    const jwksUrl = process.env.NEON_AUTH_JWKS_URL?.trim();
    const realtimeUrl = process.env.NEON_REALTIME_URL?.trim();
    const realtimeSecret = process.env.NEON_REALTIME_SECRET?.trim();
    const hasRealtimeUrl = realtimeUrl !== undefined && realtimeUrl.length > 0;
    const hasRealtimeSecret = realtimeSecret !== undefined && realtimeSecret.length > 0;

    if (hasRealtimeUrl !== hasRealtimeSecret) {
      throw new Error(
        "NEON_REALTIME_URL and NEON_REALTIME_SECRET must either both be set or both be unset",
      );
    }

    const streamsEnv = readDurableStreamsEnv(process.env);

    appPromise = createNeonBaasApp({
      pool,
      databaseName,
      initializeSchema: false,
      autoMigrateStreams: false,
      durableStreamsSchema: streamsEnv.schema,
      environmentId: streamsEnv.environmentId,
      auth:
        jwksUrl !== undefined && jwksUrl.length > 0
          ? {
              jwksUrl,
              issuer: resolveAuthIssuer(),
              audience: process.env.NEON_AUTH_AUDIENCE?.trim() || undefined,
              defaultOrgId: process.env.MESSAGE_LAYER_ORG_ID?.trim() || undefined,
            }
          : undefined,
      allowHeaderPrincipalFallback: process.env.ALLOW_HEADER_PRINCIPAL_FALLBACK === "true",
      objectStorage: streamsEnv.objectStorage,
      realtime:
        hasRealtimeUrl && hasRealtimeSecret
          ? {
              url: realtimeUrl,
              secret: realtimeSecret,
            }
          : undefined,
      cronSecret: process.env.CRON_SECRET?.trim() || undefined,
      logger: (message) => {
        console.log(message);
      },
    }).catch((error: unknown) => {
      appPromise = null;
      throw error;
    });
  }

  return appPromise;
};

export default {
  fetch: async (request: Request): Promise<Response> => {
    const app = await getApp();

    return app.fetch(request);
  },
};
