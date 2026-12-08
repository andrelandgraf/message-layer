import { createS3ChunkStorage } from "@neon/durable-streams/s3";
import { Effect } from "effect";
import { MessageLayer, createPostgresDatabaseFromPool } from "message-layer";
import { migrateNeonDurableStreams } from "message-layer/transports/neon-durable-streams";
import { Pool } from "pg";
import { IDENTITY_TABLE_SQL } from "./app.js";
import { readDurableStreamsEnv } from "./env.js";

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
    process.env.DATABASE_URL_UNPOOLED?.trim() || process.env.DATABASE_URL?.trim();

  if (connectionString === undefined || connectionString.length === 0) {
    throw new Error("Set DATABASE_URL_UNPOOLED (or DATABASE_URL) before running migrations");
  }

  const directPool = new Pool({ connectionString, max: 2 });
  const streamsEnv = readDurableStreamsEnv(process.env);

  const objects =
    streamsEnv.objectStorage === undefined
      ? undefined
      : createS3ChunkStorage({
          endpoint: streamsEnv.objectStorage.endpoint,
          region: streamsEnv.objectStorage.region,
          bucket: streamsEnv.objectStorage.streamsBucket,
          credentials:
            streamsEnv.objectStorage.accessKeyId !== undefined &&
            streamsEnv.objectStorage.secretAccessKey !== undefined
              ? {
                  accessKeyId: streamsEnv.objectStorage.accessKeyId,
                  secretAccessKey: streamsEnv.objectStorage.secretAccessKey,
                }
              : undefined,
        });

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
        schema: streamsEnv.schema,
        environmentId: streamsEnv.environmentId,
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
