import { createS3ChunkStorage } from "@neon/durable-streams/s3";
import { Effect } from "effect";
import { createPostgresDatabaseFromPool } from "message-layer";
import { migrateNeonDurableStreams } from "message-layer/transports/neon-durable-streams";
import { Pool } from "pg";

const IDENTITY_TABLE_SQL = `
CREATE TABLE IF NOT EXISTS neon_auth_identities (
  org_id TEXT NOT NULL,
  subject TEXT NOT NULL,
  actor_id TEXT NOT NULL,
  created_at TEXT NOT NULL,
  PRIMARY KEY (org_id, subject)
);
`;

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
