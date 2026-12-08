import { Schema } from "effect";
import type { DbClient } from "../../db.js";
import type { PluginRuntimeContext } from "../../plugins.js";
import type { StorageAdapter } from "../../storage.js";
import { PermissionError, StreamTypeSchema, ValidationError } from "../../types.js";
import type { Principal } from "../../types.js";
import { StreamStatusSchema } from "../durable-streams/shared.js";
import { decodeFirstSqlRow } from "../sql-decode.js";

const NullableString = Schema.NullOr(Schema.String);

export const DSS_SCHEMA_SQL: readonly string[] = [
  `CREATE TABLE IF NOT EXISTS dss_streams (
    id            TEXT PRIMARY KEY,
    org_id        TEXT NOT NULL,
    actor_id      TEXT NOT NULL,
    target_stream_id   TEXT,
    target_stream_type TEXT,
    content_type  TEXT NOT NULL DEFAULT 'text/plain; charset=utf-8',
    chunk_count   INTEGER NOT NULL DEFAULT 0,
    byte_count    INTEGER NOT NULL DEFAULT 0,
    status        TEXT NOT NULL DEFAULT 'open',
    committed_message_id TEXT,
    metadata_json TEXT NOT NULL DEFAULT '{}',
    created_at    TEXT NOT NULL,
    updated_at    TEXT NOT NULL,
    closed_at     TEXT,
    FOREIGN KEY (org_id) REFERENCES organizations(id) ON DELETE CASCADE,
    FOREIGN KEY (actor_id) REFERENCES actors(id) ON DELETE CASCADE
  )`,
  "CREATE INDEX IF NOT EXISTS idx_dss_streams_org_actor ON dss_streams(org_id, actor_id, created_at)",
  "CREATE INDEX IF NOT EXISTS idx_dss_streams_org_target ON dss_streams(org_id, target_stream_id)",
];

export const DssStreamRowSchema = Schema.Struct({
  id: Schema.String,
  org_id: Schema.String,
  actor_id: Schema.String,
  target_stream_id: NullableString,
  target_stream_type: Schema.NullOr(StreamTypeSchema),
  content_type: Schema.String,
  chunk_count: Schema.Finite,
  byte_count: Schema.Finite,
  status: StreamStatusSchema,
  committed_message_id: NullableString,
  metadata_json: Schema.String,
  created_at: Schema.String,
  updated_at: Schema.String,
  closed_at: NullableString,
});

export type DssStreamRow = typeof DssStreamRowSchema.Type;

export const dssChunkKey = (orgId: string, streamId: string, offset: number): string =>
  // Zero-pad to 10 digits so lexicographic object listings match numeric offset order.
  `${orgId}/dss/${streamId}/chunk-${String(offset).padStart(10, "0")}`;

export const dssManifestKey = (orgId: string, streamId: string): string =>
  `${orgId}/dss/${streamId}/manifest.json`;

export const loadDssStream = async (db: DbClient, id: string): Promise<DssStreamRow | null> => {
  const res = await db.query(
    `SELECT id,org_id,actor_id,target_stream_id,target_stream_type,
            content_type,chunk_count,byte_count,status,committed_message_id,
            metadata_json,created_at,updated_at,closed_at
       FROM dss_streams
      WHERE id=?
      LIMIT 1`,
    [id],
  );

  return decodeFirstSqlRow(DssStreamRowSchema, res.rows, "dss_streams");
};

export const assertDssReadAccess = async (
  row: DssStreamRow,
  principal: Principal,
  ctx: PluginRuntimeContext,
): Promise<void> => {
  if (row.org_id !== principal.orgId) {
    throw new PermissionError("stream not found");
  }

  if (row.actor_id === principal.actorId) {
    return;
  }

  if (row.target_stream_id !== null && row.target_stream_id.length > 0) {
    await ctx.service.assertCanReadStream(principal, row.target_stream_id);

    return;
  }

  if (await ctx.service.checkGrant(principal.orgId, principal.actorId, "durable_stream:read")) {
    return;
  }

  throw new PermissionError("missing durable_stream:read");
};

export const assertDssWriteAccess = async (
  row: DssStreamRow,
  principal: Principal,
  ctx: PluginRuntimeContext,
): Promise<void> => {
  if (row.org_id !== principal.orgId) {
    throw new PermissionError("stream not found");
  }

  if (row.actor_id === principal.actorId) {
    return;
  }

  if (await ctx.service.checkGrant(principal.orgId, principal.actorId, "durable_stream:write")) {
    return;
  }

  throw new PermissionError("missing durable_stream:write");
};

export const readDssChunkRange = async (
  storage: StorageAdapter,
  input: {
    readonly orgId: string;
    readonly streamId: string;
    readonly startOffset: number;
    readonly endOffset: number;
  },
): Promise<{ readonly offset: number; readonly text: string }[]> => {
  if (input.endOffset < input.startOffset) {
    return [];
  }

  const out: { readonly offset: number; readonly text: string }[] = [];

  // oxlint-disable-next-line anti-slop-martinfowler/loops -- sequential storage reads bound S3/adapter fan-out
  for (let offset = input.startOffset; offset <= input.endOffset; offset += 1) {
    // oxlint-disable-next-line no-await-in-loop -- bound storage adapter request concurrency for large chunk ranges
    const obj = await storage.get(dssChunkKey(input.orgId, input.streamId, offset));

    if (obj !== null) {
      out.push({ offset, text: obj.content.toString("utf8") });
    }
  }

  return out;
};

export const appendDssChunksTx = async (
  ctx: PluginRuntimeContext,
  input: {
    readonly streamId: string;
    readonly orgId: string;
    readonly chunks: readonly { readonly text: string }[];
    readonly now: string;
  },
): Promise<{ readonly offset: number; readonly totalBytes: number }> => {
  const encodedChunks = input.chunks.map((chunk) => Buffer.from(chunk.text, "utf8"));
  const addedBytes = encodedChunks.reduce((sum, buf) => sum + buf.byteLength, 0);

  return ctx.db.tx(async (tx) => {
    const lockedRes = await tx.query(
      `SELECT id,org_id,actor_id,target_stream_id,target_stream_type,
              content_type,chunk_count,byte_count,status,committed_message_id,
              metadata_json,created_at,updated_at,closed_at
         FROM dss_streams
        WHERE id=?
        FOR UPDATE`,
      [input.streamId],
    );

    const locked = decodeFirstSqlRow(DssStreamRowSchema, lockedRes.rows, "dss_streams");

    if (locked === null) {
      throw new ValidationError("stream not found");
    }

    if (locked.status !== "open") {
      throw new ValidationError("stream is closed");
    }

    const baseOffset = locked.chunk_count;

    // Write chunks sequentially while holding the row lock to bound storage fan-out and ensure
    // readers never observe an updated chunk_count before objects exist in storage.
    for (const [index, bytes] of encodedChunks.entries()) {
      // oxlint-disable-next-line no-await-in-loop -- bound storage request concurrency per append batch
      await ctx.service.storage.put(
        dssChunkKey(input.orgId, input.streamId, baseOffset + index + 1),
        bytes,
        { contentType: locked.content_type },
      );
    }

    const nextOffset = baseOffset + encodedChunks.length;
    const totalBytes = locked.byte_count + addedBytes;

    await tx.query("UPDATE dss_streams SET chunk_count=?, byte_count=?, updated_at=? WHERE id=?", [
      nextOffset,
      totalBytes,
      input.now,
      input.streamId,
    ]);

    return { offset: nextOffset, totalBytes };
  });
};
