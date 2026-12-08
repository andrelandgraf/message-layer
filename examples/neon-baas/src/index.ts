import { attachDatabasePool } from "@neon/functions";
import { Pool } from "pg";
import { createNeonBaasApp } from "./app.js";
import type { NeonBaasApp } from "./app.js";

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
});

attachDatabasePool(pool);

let appPromise: Promise<NeonBaasApp> | null = null;

const getApp = async (): Promise<NeonBaasApp> => {
  if (appPromise === null) {
    const jwksUrl = process.env.NEON_AUTH_JWKS_URL?.trim();
    const s3Endpoint = process.env.AWS_ENDPOINT_URL_S3?.trim();
    const s3Region = process.env.AWS_REGION?.trim() || "us-east-2";
    const realtimeSecret = process.env.NEON_REALTIME_SECRET?.trim();

    appPromise = createNeonBaasApp({
      pool,
      databaseName,
      initializeSchema: false,
      autoMigrateStreams: false,
      durableStreamsSchema: process.env.DS_SCHEMA?.trim() || "durable_streams",
      environmentId: process.env.DS_ENVIRONMENT_ID?.trim() || undefined,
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
      objectStorage:
        s3Endpoint !== undefined && s3Endpoint.length > 0
          ? {
              endpoint: s3Endpoint,
              region: s3Region,
              artifactsBucket: process.env.ARTIFACTS_BUCKET?.trim() || "artifacts",
              streamsBucket: process.env.DS_BUCKET?.trim() || "streams",
              accessKeyId: process.env.AWS_ACCESS_KEY_ID?.trim() || undefined,
              secretAccessKey: process.env.AWS_SECRET_ACCESS_KEY?.trim() || undefined,
            }
          : undefined,
      realtime:
        realtimeSecret !== undefined && realtimeSecret.length > 0
          ? {
              url: process.env.NEON_REALTIME_URL?.trim() || undefined,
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
