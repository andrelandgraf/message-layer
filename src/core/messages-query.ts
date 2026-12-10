import { Effect, Schema } from "effect";
import { buildQueryMessagesSql, buildUnreadSummarySql } from "./messages-query-sql.js";
import {
  encodeQueryCursor,
  validateQueryMessagesOptions,
  validateUnreadSummaryOptions,
} from "./messages-query-validation.js";
import type { MessageDeps } from "./messages-read.js";
import { MessagePartTypeSchema, StreamTypeSchema } from "./schemas.js";
import type { Principal } from "./schemas.js";
import type {
  MessageRecordPart,
  QueriedMessageRecord,
  QueryMessagesOptions,
  QueryMessagesResult,
  UnreadStreamSummary,
  UnreadSummaryOptions,
  UnreadSummaryResult,
} from "./types.js";
import { parseJsonRecord } from "./utils.js";

const QueriedMessageRowSchema = Schema.Struct({
  id: Schema.String,
  stream_id: Schema.String,
  stream_type: StreamTypeSchema,
  channel_id: Schema.String,
  stream_seq: Schema.Finite,
  actor_id: Schema.String,
  created_at: Schema.String,
  redacted: Schema.Finite,
  redacted_at: Schema.NullOr(Schema.String),
});

const BatchedPartRowSchema = Schema.Struct({
  message_id: Schema.String,
  part_index: Schema.Finite,
  part_type: MessagePartTypeSchema,
  payload_json: Schema.String,
});

const UnreadSummaryRowSchema = Schema.Struct({
  stream_id: Schema.String,
  stream_type: StreamTypeSchema,
  channel_id: Schema.String,
  cursor_seq: Schema.Finite,
  unread_count: Schema.Finite,
  latest_seq: Schema.Finite,
  latest_created_at: Schema.String,
  total_unread: Schema.Finite,
  total_streams: Schema.Finite,
});

const loadPartsForMessages = (deps: MessageDeps, messageIds: readonly string[]) =>
  Effect.gen(function* () {
    if (messageIds.length === 0) {
      return new Map<string, MessageRecordPart[]>();
    }

    const placeholders = messageIds.map(() => "?").join(",");

    const partRows = yield* deps.db.queryRows(
      `SELECT message_id, part_index, part_type, payload_json
       FROM message_parts
       WHERE message_id IN (${placeholders})
       ORDER BY message_id ASC, part_index ASC`,
      [...messageIds],
      BatchedPartRowSchema,
    );

    const grouped = Map.groupBy(partRows, (part) => part.message_id);

    return new Map<string, MessageRecordPart[]>(
      [...grouped.entries()].map(([messageId, rows]) => [
        messageId,
        rows.map((part) => ({
          index: part.part_index,
          type: part.part_type,
          payload: parseJsonRecord(part.payload_json),
        })),
      ]),
    );
  });

export const queryMessagesOp = (deps: MessageDeps) =>
  Effect.fn("messages.query")(function* (
    principal: Principal,
    options: QueryMessagesOptions = {},
  ) {
    yield* deps.privacy.assertOrgActor(principal);

    const validated = yield* validateQueryMessagesOptions(options);

    if (validated.empty) {
      return { messages: [], nextCursor: null, hasMore: false } satisfies QueryMessagesResult;
    }

    const { sql, params } = buildQueryMessagesSql(principal, validated);
    const rows = yield* deps.db.queryRows(sql, params, QueriedMessageRowSchema);

    const hasMore = rows.length > validated.limit;
    const pageRows = hasMore ? rows.slice(0, validated.limit) : rows;
    const activeIds = pageRows.filter((row) => row.redacted !== 1).map((row) => row.id);
    const partsByMessage = yield* loadPartsForMessages(deps, activeIds);

    const messages: QueriedMessageRecord[] = pageRows.map((row) => ({
      id: row.id,
      streamId: row.stream_id,
      streamType: row.stream_type,
      channelId: row.channel_id,
      streamSeq: row.stream_seq,
      actorId: row.actor_id,
      createdAt: row.created_at,
      redacted: row.redacted === 1,
      redactedAt: row.redacted_at,
      parts: partsByMessage.get(row.id) ?? [],
    }));

    const tail = hasMore ? pageRows.at(-1) : undefined;

    const nextCursor =
      tail === undefined
        ? null
        : encodeQueryCursor({
            createdAt: tail.created_at,
            streamId: tail.stream_id,
            streamSeq: tail.stream_seq,
            order: validated.order,
          });

    return { messages, nextCursor, hasMore } satisfies QueryMessagesResult;
  });

export const getUnreadSummaryOp = (deps: MessageDeps) =>
  Effect.fn("messages.unread_summary")(function* (
    principal: Principal,
    options: UnreadSummaryOptions = {},
  ) {
    yield* deps.privacy.assertOrgActor(principal);

    const validated = yield* validateUnreadSummaryOptions(options);

    if (validated.empty) {
      return {
        unread: validated.unread,
        totalUnread: 0,
        totalStreams: 0,
        streams: [],
      } satisfies UnreadSummaryResult;
    }

    const { sql, params } = buildUnreadSummarySql(principal, validated);
    const rows = yield* deps.db.queryRows(sql, params, UnreadSummaryRowSchema);

    const first = rows.at(0);

    const streams: UnreadStreamSummary[] = rows.map((row) => ({
      streamId: row.stream_id,
      streamType: row.stream_type,
      channelId: row.channel_id,
      unreadCount: row.unread_count,
      cursorSeq: row.cursor_seq,
      latestSeq: row.latest_seq,
      latestCreatedAt: row.latest_created_at,
    }));

    return {
      unread: validated.unread,
      totalUnread: first?.total_unread ?? 0,
      totalStreams: first?.total_streams ?? 0,
      streams,
    } satisfies UnreadSummaryResult;
  });
