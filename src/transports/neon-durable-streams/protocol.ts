import { Predicate, Result, Schema } from "effect";
import { EventTypeSchema, JsonRecordSchema, formatSchemaError } from "../../core/schemas.js";
import type { JsonValue } from "../../core/schemas.js";
import type { DomainEvent } from "../../core/types.js";

export const DEFAULT_NEON_DURABLE_STREAMS_BASE_PATH = "/v1/stream";

export const STREAM_PATH_PREFIX = "streams/";

const STREAM_ID_PATTERN = /^[A-Za-z0-9._-]+$/u;

export const DomainEventFrameSchema = Schema.Struct({
  type: EventTypeSchema,
  payload: JsonRecordSchema,
  orgId: Schema.String,
  streamId: Schema.NullOr(Schema.String),
  streamSeq: Schema.NullOr(Schema.Finite),
  createdAt: Schema.String,
});

export const DomainEventFrameArraySchema = Schema.Array(DomainEventFrameSchema);

export const normalizeBasePath = (basePath?: string): string => {
  if (basePath === undefined) {
    return DEFAULT_NEON_DURABLE_STREAMS_BASE_PATH;
  }

  const trimmed = basePath.trim();

  if (
    trimmed.length === 0 ||
    !trimmed.startsWith("/") ||
    trimmed.endsWith("/") ||
    trimmed.includes("..")
  ) {
    throw new Error(
      `invalid durable-streams basePath "${basePath}": must start with "/", not end with "/", and contain no ".."`,
    );
  }

  return trimmed;
};

export const isValidStreamId = (streamId: string): boolean =>
  streamId.length > 0 &&
  streamId !== "." &&
  streamId !== ".." &&
  STREAM_ID_PATTERN.test(streamId);

export const toDurableStreamPath = (streamId: string): string => {
  if (!isValidStreamId(streamId)) {
    throw new Error(`invalid streamId for durable stream path: "${streamId}"`);
  }

  return `${STREAM_PATH_PREFIX}${streamId}`;
};

export const parseDurableStreamPath = (path: string): { readonly streamId: string } | null => {
  const normalized = path.startsWith("/") ? path.slice(1) : path;

  if (!normalized.startsWith(STREAM_PATH_PREFIX)) {
    return null;
  }

  const streamId = normalized.slice(STREAM_PATH_PREFIX.length);

  if (!isValidStreamId(streamId)) {
    return null;
  }

  return { streamId };
};

export type MirrorAction =
  | { readonly kind: "append"; readonly streamId: string }
  | { readonly kind: "delete"; readonly streamId: string };

const toDeleteActions = (ids: JsonValue | undefined): readonly MirrorAction[] =>
  Array.isArray(ids)
    ? ids
        .filter(
          (id): id is string => Predicate.isString(id) && isValidStreamId(id),
        )
        .map((streamId): MirrorAction => ({ kind: "delete", streamId }))
    : [];

export const resolveMirrorActions = (event: DomainEvent): readonly MirrorAction[] => {
  if (event.type === "audit.logged" && event.payload.kind === "channel.deleted") {
    const { channelId, threadIds } = event.payload;

    const channelActions: readonly MirrorAction[] =
      Predicate.isString(channelId) && isValidStreamId(channelId)
        ? [{ kind: "delete", streamId: channelId }]
        : [];

    return [...channelActions, ...toDeleteActions(threadIds)];
  }

  if (event.type === "audit.logged" && event.payload.kind === "org.deleted") {
    return [
      ...toDeleteActions(event.payload.channelIds),
      ...toDeleteActions(event.payload.threadIds),
    ];
  }

  if (event.streamId !== null && isValidStreamId(event.streamId)) {
    return [{ kind: "append", streamId: event.streamId }];
  }

  return [];
};

export const decodeDomainEventFrames = (
  bodyText: string,
):
  | { readonly ok: true; readonly events: readonly DomainEvent[] }
  | { readonly ok: false; readonly message: string; readonly failure: unknown } => {
  const trimmed = bodyText.trim();

  if (trimmed.length === 0) {
    return { ok: true, events: [] };
  }

  const decoded = Schema.decodeResult(Schema.fromJsonString(DomainEventFrameArraySchema))(trimmed);

  if (Result.isFailure(decoded)) {
    return {
      ok: false,
      message: formatSchemaError(decoded.failure),
      failure: decoded.failure,
    };
  }

  return { ok: true, events: decoded.success };
};
