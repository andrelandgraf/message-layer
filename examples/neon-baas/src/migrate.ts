import { createS3ChunkStorage } from "@neon/durable-streams/s3";
import { Effect } from "effect";
import { MessageLayer, createPostgresDatabaseFromPool } from "message-layer";
import { migrateNeonDurableStreams } from "message-layer/transports/neon-durable-streams";
import { Pool } from "pg";
import { IDENTITY_TABLE_SQL } from "./app.js";

const ensureDefaultOrg = async (
  db: Awaited<ReturnType<typeof createPostgresDatabaseFromPool>>,
): Promise<string> => {
  const configuredOrgId = process.env.MESSAGE_LAYER_ORG_ID?.trim();

  if (configuredOrgId !== undefined && configuredOrgId.length > 0) {
    const existing = await db.query("SELECT id FROM organizations WHERE id = ?", [configuredOrgId]);

    if (existing.rows.length === 0) {
      throw new Error(
        `Configured MESSAGE_LAYER_ORG_ID (${configuredOrgId}) does not exist in organizations table`,
      );
    }

    return configuredOrgId;
  }

  const orgName = process.env.MESSAGE_LAYER_ORG_NAME?.trim() || "Neon BaaS";
  const found = await db.query("SELECT id FROM organizations WHERE name = ? LIMIT 1", [orgName]);
  const existingId = found.rows[0]?.id;

  if (typeof existingId === "string" && existingId.length > 0) {
    return existingId;
  }

  const service = new MessageLayer(db);

  try {
    return await service.createOrg(orgName);
  } finally {
    await service.dispose();
  }
};

const main = async (): Promise<void> => {
  const connectionString =
    process.env.DIRECT_DATABASE_URL?.trim() || process.env.DATABASE_URL?.trim();

  if (connectionString === undefined || connectionString.length === 0) {
    throw new Error("Set DIRECT_DATABASE_URL (or DATABASE_URL) before running migrations");
  }

  const directPool = new Pool({ connectionString, max: 2 });

  const s3Endpoint = process.env.AWS_ENDPOINT_URL_S3?.trim();
  const streamsBucket = process.env.DS_BUCKET?.trim();

  const objects =
    s3Endpoint !== undefined &&
    s3Endpoint.length > 0 &&
    streamsBucket !== undefined &&
    streamsBucket.length > 0
      ? createS3ChunkStorage({
          endpoint: s3Endpoint,
          region: process.env.AWS_REGION?.trim() || "us-east-2",
          bucket: streamsBucket,
          credentials:
            process.env.AWS_ACCESS_KEY_ID && process.env.AWS_SECRET_ACCESS_KEY
              ? {
                  accessKeyId: process.env.AWS_ACCESS_KEY_ID,
                  secretAccessKey: process.env.AWS_SECRET_ACCESS_KEY,
                }
              : undefined,
        })
      : undefined;

  try {
    const db = await createPostgresDatabaseFromPool(directPool, {
      closePool: false,
      initializeSchema: true,
    });

    await db.query(IDENTITY_TABLE_SQL);
    const orgId = await ensureDefaultOrg(db);
    await db.close?.();

    const applied = await Effect.runPromise(
      migrateNeonDurableStreams(directPool, {
        schema: process.env.DS_SCHEMA?.trim() || "durable_streams",
        environmentId: process.env.DS_ENVIRONMENT_ID?.trim(),
        storageIdentity: objects?.identity,
      }),
    );

    console.log(
      JSON.stringify({
        ok: true,
        orgId,
        messageLayerSchema: "applied",
        durableStreamsMigrations: applied,
        storageIdentity: objects?.identity ?? null,
      }),
    );
  } finally {
    objects?.close();
    await directPool.end();
  }
};

await main();
