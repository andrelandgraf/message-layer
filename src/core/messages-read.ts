import { Effect, Schema } from "effect";
import type { RuntimeClockIdApi } from "./clock-id.js";
import type { DatabaseApi } from "./db.js";
import { ValidationFailedError } from "./errors.js";
import type { EventBusApi, EventEmitterApi } from "./events.js";
import type { GrantApi } from "./grants.js";
import type { PermissionRequestApi } from "./permission-requests.js";
import { decodeStreamType } from "./privacy.js";
import type { PrivacyApi } from "./privacy.js";
import { EventTypeSchema, MessagePartTypeSchema } from "./schemas.js";
import type { Principal, StreamType } from "./schemas.js";
import type { CursorRecord, DomainEvent, MessageRecord } from "./types.js";
import { parseJsonRecord } from "./utils.js";

const DEFAULT_LIST_LIMIT = 50;
const MAX_LIST_LIMIT = 500;

const ListedMessageRowSchema = Schema.Struct({
  id: Schema.String,
  stream_seq: Schema.Finite,
  actor_id: Schema.String,
  created_at: Schema.String,
  redacted: Schema.Finite,
  redacted_at: Schema.NullOr(Schema.String),
});

const ListedPartRowSchema = Schema.Struct({
  part_index: Schema.Finite,
  part_type: MessagePartTypeSchema,
  payload_json: Schema.String,
});

const SubscribedEventRowSchema = Schema.Struct({
  event_type: EventTypeSchema,
  payload_json: Schema.String,
  stream_seq: Schema.NullOr(Schema.Finite),
  created_at: Schema.String,
});

const CursorRowSchema = Schema.Struct({
  last_seen_seq: Schema.Finite,
  last_ack_seq: Schema.Finite,
  updated_at: Schema.String,
});

export type MessageDeps = {
  readonly db: DatabaseApi;
  readonly clockId: RuntimeClockIdApi;
  readonly bus: EventBusApi;
  readonly emitter: EventEmitterApi;
  readonly privacy: PrivacyApi;
  readonly grants: GrantApi;
  readonly requests: PermissionRequestApi;
};

export const listMessagesOp = (deps: MessageDeps) =>
  Effect.fn("messages.list")(function* (
    principal: Principal,
    streamId: string,
    options: {
      readonly streamType?: StreamType;
      readonly afterSeq?: number;
      readonly limit?: number;
    } = {},
  ) {
    yield* deps.privacy.assertOrgActor(principal);

    const streamType =
      options.streamType === undefined
        ? yield* deps.privacy.inferStreamType(streamId)
        : yield* decodeStreamType(options.streamType);

    yield* deps.privacy.assertStreamReadable(principal, streamId, streamType);

    const afterSeq = options.afterSeq ?? 0;
    const limit = Math.min(Math.max(options.limit ?? DEFAULT_LIST_LIMIT, 1), MAX_LIST_LIMIT);

    const rows = yield* deps.db.queryRows(
      `SELECT id,stream_seq,actor_id,created_at,redacted,redacted_at
       FROM messages WHERE org_id=? AND stream_id=? AND stream_seq>? ORDER BY stream_seq ASC LIMIT ?`,
      [principal.orgId, streamId, afterSeq, limit],
      ListedMessageRowSchema,
    );

    return yield* Effect.forEach(
      rows,
      (row) =>
        Effect.gen(function* () {
          const isRedacted = row.redacted === 1;

          const parts = isRedacted
            ? []
            : (yield* deps.db.queryRows(
                "SELECT part_index,part_type,payload_json FROM message_parts WHERE message_id=? ORDER BY part_index ASC",
                [row.id],
                ListedPartRowSchema,
              )).map((part) => ({
                index: part.part_index,
                type: part.part_type,
                payload: parseJsonRecord(part.payload_json),
              }));

          return {
            id: row.id,
            streamSeq: row.stream_seq,
            actorId: row.actor_id,
            createdAt: row.created_at,
            redacted: isRedacted,
            redactedAt: row.redacted_at,
            parts,
          } satisfies MessageRecord;
        }),
      { concurrency: 1 },
    );
  });

export const subscribeOp = (deps: MessageDeps) =>
  Effect.fn("messages.subscribe")(function* (
    principal: Principal,
    streamId: string,
    options: {
      readonly streamType?: StreamType;
      readonly fromSeq?: number;
      readonly limit?: number;
    } = {},
  ) {
    yield* deps.privacy.assertOrgActor(principal);

    const streamType =
      options.streamType === undefined
        ? yield* deps.privacy.inferStreamType(streamId)
        : yield* decodeStreamType(options.streamType);

    yield* deps.privacy.assertStreamReadable(principal, streamId, streamType);

    const fromSeq = options.fromSeq ?? 0;
    const limit = Math.min(Math.max(options.limit ?? 200, 1), MAX_LIST_LIMIT * 2);

    const rows = yield* deps.db.queryRows(
      `SELECT event_type,payload_json,stream_seq,created_at FROM events
       WHERE org_id=? AND stream_id=? AND COALESCE(stream_seq,0)>?
       ORDER BY COALESCE(stream_seq,0) ASC, created_at ASC
       LIMIT ?`,
      [principal.orgId, streamId, fromSeq, limit],
      SubscribedEventRowSchema,
    );

    return rows.map((row): DomainEvent => ({
      type: row.event_type,
      payload: parseJsonRecord(row.payload_json),
      orgId: principal.orgId,
      streamId,
      streamSeq: row.stream_seq,
      createdAt: row.created_at,
    }));
  });

export const updateCursorOp = (deps: MessageDeps) =>
  Effect.fn("messages.update_cursor")(function* (
    principal: Principal,
    streamId: string,
    lastSeenSeq: number,
    lastAckSeq: number,
  ) {
    yield* deps.privacy.assertOrgActor(principal);

    if (!Number.isFinite(lastSeenSeq) || lastSeenSeq < 0) {
      return yield* ValidationFailedError.make({ message: "lastSeenSeq must be >= 0" });
    }

    if (!Number.isFinite(lastAckSeq) || lastAckSeq < 0) {
      return yield* ValidationFailedError.make({ message: "lastAckSeq must be >= 0" });
    }

    const streamType = yield* deps.privacy.inferStreamType(streamId);

    yield* deps.privacy.assertStreamReadable(principal, streamId, streamType);

    const cursorId = yield* deps.clockId.nextId;
    const now = yield* deps.clockId.nowIso;

    const event = yield* deps.db.tx((tx) =>
      Effect.gen(function* () {
        yield* tx.query(
          `INSERT INTO cursors(id,org_id,actor_id,stream_id,last_seen_seq,last_ack_seq,updated_at)
           VALUES (?,?,?,?,?,?,?)
           ON CONFLICT (org_id,actor_id,stream_id)
           DO UPDATE SET last_seen_seq=EXCLUDED.last_seen_seq,last_ack_seq=EXCLUDED.last_ack_seq,updated_at=EXCLUDED.updated_at`,
          [cursorId, principal.orgId, principal.actorId, streamId, lastSeenSeq, lastAckSeq, now],
        );

        return yield* deps.emitter.emit(tx, {
          orgId: principal.orgId,
          streamId,
          eventType: "cursor.updated",
          payload: {
            orgId: principal.orgId,
            actorId: principal.actorId,
            streamId,
            lastSeenSeq,
            lastAckSeq,
          },
        });
      }),
    );

    yield* deps.bus.publish(event);
  });

export const getCursorOp = (deps: MessageDeps) =>
  Effect.fn("messages.get_cursor")(function* (principal: Principal, streamId: string) {
    yield* deps.privacy.assertOrgActor(principal);

    const streamType = yield* deps.privacy.inferStreamType(streamId);

    yield* deps.privacy.assertStreamReadable(principal, streamId, streamType);

    const row = yield* deps.db.queryRowOne(
      "SELECT last_seen_seq,last_ack_seq,updated_at FROM cursors WHERE org_id=? AND actor_id=? AND stream_id=?",
      [principal.orgId, principal.actorId, streamId],
      CursorRowSchema,
    );

    if (row === null) {
      return null;
    }

    return {
      lastSeenSeq: row.last_seen_seq,
      lastAckSeq: row.last_ack_seq,
      updatedAt: row.updated_at,
    } satisfies CursorRecord;
  });
