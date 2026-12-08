import { Effect, Schema } from "effect";
import type { DatabaseApi } from "./db.js";
import { ResourceNotFoundError, ValidationFailedError } from "./errors.js";
import { decodeStreamType } from "./privacy.js";
import { StreamTypeSchema } from "./schemas.js";
import type { ArtifactRecord, RegisterArtifactInput } from "./types.js";
import { sha256Hex } from "./utils.js";

export const ArtifactRowSchema = Schema.Struct({
  id: Schema.String,
  org_id: Schema.String,
  stream_id: Schema.String,
  stream_type: StreamTypeSchema,
  storage_kind: Schema.String,
  storage_key: Schema.String,
  filename: Schema.String,
  content_type: Schema.String,
  size: Schema.Finite,
  sha256: Schema.String,
  created_by_actor_id: Schema.String,
  created_at: Schema.String,
  deleted: Schema.Finite,
  deleted_at: Schema.NullOr(Schema.String),
  deleted_by_actor_id: Schema.NullOr(Schema.String),
});

export const mapArtifactRow = (row: typeof ArtifactRowSchema.Type): ArtifactRecord => ({
  id: row.id,
  orgId: row.org_id,
  streamId: row.stream_id,
  streamType: row.stream_type,
  filename: row.filename,
  contentType: row.content_type,
  size: row.size,
  sha256: row.sha256,
  storageKind: row.storage_kind,
  createdByActorId: row.created_by_actor_id,
  createdAt: row.created_at,
  deleted: row.deleted === 1,
  deletedAt: row.deleted_at,
  deletedByActorId: row.deleted_by_actor_id,
});

export const loadArtifactRow = (db: DatabaseApi, orgId: string, artifactId: string) =>
  Effect.gen(function* () {
    const row = yield* db.queryRowOne(
      `SELECT id,org_id,stream_id,stream_type,storage_kind,storage_key,filename,content_type,size,sha256,
              created_by_actor_id,created_at,deleted,deleted_at,deleted_by_actor_id
       FROM artifacts WHERE id=? AND org_id=?`,
      [artifactId, orgId],
      ArtifactRowSchema,
    );

    if (row === null) {
      return yield* ResourceNotFoundError.make({ message: `artifact not found: ${artifactId}` });
    }

    return mapArtifactRow(row);
  });

export const validateRegisterInput = (input: RegisterArtifactInput, maxArtifactBytes: number) =>
  Effect.gen(function* () {
    const streamType = yield* decodeStreamType(input.streamType);

    if (input.streamId.length === 0) {
      return yield* ValidationFailedError.make({ message: "streamId is required" });
    }

    if (input.filename.length === 0) {
      return yield* ValidationFailedError.make({ message: "filename is required" });
    }

    if (input.contentType.length === 0) {
      return yield* ValidationFailedError.make({ message: "contentType is required" });
    }

    if (!Buffer.isBuffer(input.content)) {
      return yield* ValidationFailedError.make({ message: "content must be a Buffer" });
    }

    if (input.content.byteLength === 0) {
      return yield* ValidationFailedError.make({ message: "content must be non-empty" });
    }

    if (input.content.byteLength > maxArtifactBytes) {
      return yield* ValidationFailedError.make({
        message: `content exceeds maxArtifactBytes (${input.content.byteLength} > ${maxArtifactBytes})`,
      });
    }

    const computedSha = sha256Hex(input.content);

    if (input.sha256 !== undefined && input.sha256.toLowerCase() !== computedSha) {
      return yield* ValidationFailedError.make({
        message: "sha256 mismatch with provided content",
      });
    }

    return { streamType, computedSha };
  });
