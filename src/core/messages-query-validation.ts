import { Effect, Schema } from "effect";
import { ValidationFailedError } from "./errors.js";
import {
  formatSchemaError,
  MessagePartTypeSchema,
  MessageQueryScopeSchema,
  PositiveIntSchema,
  QueryMessagesOrderSchema,
  StreamTypeSchema,
  UnreadWatermarkSchema,
} from "./schemas.js";
import type {
  MessagePartType,
  MessageQueryScope,
  QueryMessagesOrder,
  StreamType,
  UnreadWatermark,
} from "./schemas.js";
import type {
  MessageQueryFilter,
  QueryMessagesOptions,
  UnreadSummaryOptions,
} from "./types.js";

const DEFAULT_QUERY_LIMIT = 50;
const DEFAULT_SUMMARY_LIMIT = 100;
const MAX_QUERY_LIMIT = 500;
const MAX_STREAM_IDS = 100;

const QueryCursorPayloadSchema = Schema.Struct({
  createdAt: Schema.NonEmptyString,
  streamId: Schema.NonEmptyString,
  streamSeq: PositiveIntSchema,
  order: QueryMessagesOrderSchema,
});

export type QueryCursorPayload = typeof QueryCursorPayloadSchema.Type;

export type ValidatedMessageQueryFilter = {
  readonly scope: MessageQueryScope;
  readonly streamIds: readonly string[] | undefined;
  readonly channelId: string | undefined;
  readonly streamTypes: readonly StreamType[] | undefined;
  readonly authorActorId: string | undefined;
  readonly excludeActorId: string | undefined;
  readonly excludeSelf: boolean;
  readonly partTypes: readonly MessagePartType[] | undefined;
  readonly mentionedActorId: string | undefined;
  readonly commandOwnerActorId: string | undefined;
  readonly commandName: string | undefined;
  readonly targetActorId: string | undefined;
  readonly since: string | undefined;
  readonly until: string | undefined;
  readonly includeRedacted: boolean;
  readonly empty: boolean;
};

export type ValidatedQueryMessagesOptions = ValidatedMessageQueryFilter & {
  readonly unread: UnreadWatermark | undefined;
  readonly order: QueryMessagesOrder;
  readonly cursor: QueryCursorPayload | undefined;
  readonly limit: number;
};

export type ValidatedUnreadSummaryOptions = ValidatedMessageQueryFilter & {
  readonly unread: UnreadWatermark;
  readonly limit: number;
};

const ISO_TIMESTAMP_PATTERN =
  /^(?<year>\d{4})-(?<month>\d{2})-(?<day>\d{2})T(?<hour>\d{2}):(?<minute>\d{2}):(?<second>\d{2})(?:\.\d{1,9})?(?:Z|[+-](?<tzHour>\d{2}):(?<tzMinute>\d{2}))$/u;

const isValidIsoCalendarTimestamp = (value: string): boolean => {
  const groups = ISO_TIMESTAMP_PATTERN.exec(value)?.groups;

  if (groups === undefined) {
    return false;
  }

  const year = Number(groups.year);
  const month = Number(groups.month);
  const day = Number(groups.day);

  if (Number(groups.hour) > 23) {
    return false;
  }

  if (
    groups.tzHour !== undefined &&
    (Number(groups.tzHour) > 23 || Number(groups.tzMinute) > 59)
  ) {
    return false;
  }

  const calendarCheck = new Date(Date.UTC(year, month - 1, day));

  return (
    calendarCheck.getUTCFullYear() === year &&
    calendarCheck.getUTCMonth() === month - 1 &&
    calendarCheck.getUTCDate() === day
  );
};

export const encodeQueryCursor = (payload: QueryCursorPayload): string =>
  Buffer.from(JSON.stringify(payload), "utf8").toString("base64url");

export const decodeQueryCursor = (
  token: string,
  expectedOrder: QueryMessagesOrder,
): Effect.Effect<QueryCursorPayload, ValidationFailedError> =>
  Effect.gen(function* () {
    if (token.length === 0) {
      return yield* ValidationFailedError.make({ message: "cursor must be non-empty" });
    }

    const decodedJson = Buffer.from(token, "base64url").toString("utf8");

    const payload = yield* Schema.decodeEffect(
      Schema.fromJsonString(QueryCursorPayloadSchema),
    )(decodedJson).pipe(
      Effect.mapError((cause) =>
        ValidationFailedError.make({
          message: `invalid cursor: ${formatSchemaError(cause)}`,
          cause,
        }),
      ),
    );

    if (payload.order !== expectedOrder) {
      return yield* ValidationFailedError.make({
        message: `cursor order (${payload.order}) does not match requested order (${expectedOrder})`,
      });
    }

    return payload;
  });

const validateOptionalNonEmptyString = (
  value: string | undefined,
  name: string,
): Effect.Effect<string | undefined, ValidationFailedError> => {
  if (value === undefined) {
    return Effect.undefined;
  }

  const trimmed = value.trim();

  if (trimmed.length === 0) {
    return Effect.fail(ValidationFailedError.make({ message: `${name} must be non-empty` }));
  }

  return Effect.succeed(trimmed);
};

const validateOptionalIsoTimestamp = (
  value: string | undefined,
  name: string,
): Effect.Effect<string | undefined, ValidationFailedError> => {
  if (value === undefined) {
    return Effect.undefined;
  }

  const trimmed = value.trim();
  const parsed = isValidIsoCalendarTimestamp(trimmed) ? Date.parse(trimmed) : Number.NaN;

  if (Number.isNaN(parsed)) {
    return Effect.fail(
      ValidationFailedError.make({
        message: `${name} must be a valid ISO-8601 timestamp with timezone`,
      }),
    );
  }

  return Effect.succeed(new Date(parsed).toISOString());
};

const validateOptionalCommandName = (
  value: string | undefined,
): Effect.Effect<string | undefined, ValidationFailedError> => {
  if (value === undefined) {
    return Effect.undefined;
  }

  const trimmed = value.trim();

  if (trimmed.length === 0) {
    return Effect.fail(ValidationFailedError.make({ message: "commandName must be non-empty" }));
  }

  if (trimmed.includes(":")) {
    return Effect.fail(
      ValidationFailedError.make({
        message:
          "commandName must not include an owner prefix; pass commandOwnerActorId to filter by owner",
      }),
    );
  }

  return Effect.succeed(trimmed);
};

const validateLimit = (
  value: number | undefined,
  defaultValue: number,
): Effect.Effect<number, ValidationFailedError> => {
  if (value === undefined) {
    return Effect.succeed(defaultValue);
  }

  if (!Number.isInteger(value) || value < 1 || value > MAX_QUERY_LIMIT) {
    return Effect.fail(
      ValidationFailedError.make({
        message: `limit must be an integer between 1 and ${MAX_QUERY_LIMIT}`,
      }),
    );
  }

  return Effect.succeed(value);
};

const decodeEnumField = <A extends string, I>(
  schema: Schema.Codec<A, I>,
  value: string,
  name: string,
): Effect.Effect<A, ValidationFailedError> =>
  Schema.decodeUnknownEffect(schema)(value).pipe(
    Effect.mapError((cause) =>
      ValidationFailedError.make({ message: `${name}: ${formatSchemaError(cause)}`, cause }),
    ),
  );

const validateStreamIds = (
  streamIds: readonly string[] | undefined,
): Effect.Effect<readonly string[] | undefined, ValidationFailedError> =>
  Effect.gen(function* () {
    if (streamIds === undefined) {
      return undefined;
    }

    if (streamIds.length > MAX_STREAM_IDS) {
      return yield* ValidationFailedError.make({
        message: `streamIds cannot exceed ${MAX_STREAM_IDS} items`,
      });
    }

    const deduped: string[] = [];
    const seen = new Set<string>();

    for (const rawId of streamIds) {
      const id = rawId.trim();

      if (id.length === 0) {
        return yield* ValidationFailedError.make({
          message: "streamIds must contain only non-empty strings",
        });
      }

      if (!seen.has(id)) {
        seen.add(id);
        deduped.push(id);
      }
    }

    return deduped;
  });

const validateEnumArray = <A extends string, I>(
  schema: Schema.Codec<A, I>,
  values: readonly string[] | undefined,
  name: string,
): Effect.Effect<readonly A[] | undefined, ValidationFailedError> =>
  Effect.gen(function* () {
    if (values === undefined) {
      return undefined;
    }

    const decoded = yield* Effect.forEach(values, (item) => decodeEnumField(schema, item, name), {
      concurrency: 1,
    });

    return [...new Set(decoded)];
  });

export const validateMessageQueryFilter = (
  filter: MessageQueryFilter,
): Effect.Effect<ValidatedMessageQueryFilter, ValidationFailedError> =>
  Effect.gen(function* () {
    const scope =
      filter.scope === undefined
        ? "readable"
        : yield* decodeEnumField(MessageQueryScopeSchema, filter.scope, "scope");

    const streamIds = yield* validateStreamIds(filter.streamIds);
    const channelId = yield* validateOptionalNonEmptyString(filter.channelId, "channelId");
    const streamTypes = yield* validateEnumArray(StreamTypeSchema, filter.streamTypes, "streamTypes");

    const authorActorId = yield* validateOptionalNonEmptyString(
      filter.authorActorId,
      "authorActorId",
    );

    const excludeActorId = yield* validateOptionalNonEmptyString(
      filter.excludeActorId,
      "excludeActorId",
    );

    const partTypes = yield* validateEnumArray(
      MessagePartTypeSchema,
      filter.partTypes,
      "partTypes",
    );

    const mentionedActorId = yield* validateOptionalNonEmptyString(
      filter.mentionedActorId,
      "mentionedActorId",
    );

    const commandOwnerActorId = yield* validateOptionalNonEmptyString(
      filter.commandOwnerActorId,
      "commandOwnerActorId",
    );

    const commandName = yield* validateOptionalCommandName(filter.commandName);

    const targetActorId = yield* validateOptionalNonEmptyString(
      filter.targetActorId,
      "targetActorId",
    );

    const since = yield* validateOptionalIsoTimestamp(filter.since, "since");
    const until = yield* validateOptionalIsoTimestamp(filter.until, "until");

    const empty =
      (streamIds !== undefined && streamIds.length === 0) ||
      (streamTypes !== undefined && streamTypes.length === 0) ||
      (partTypes !== undefined && partTypes.length === 0);

    return {
      scope,
      streamIds,
      channelId,
      streamTypes,
      authorActorId,
      excludeActorId,
      excludeSelf: filter.excludeSelf === true,
      partTypes,
      mentionedActorId,
      commandOwnerActorId,
      commandName,
      targetActorId,
      since,
      until,
      includeRedacted: filter.includeRedacted === true,
      empty,
    };
  });

export const validateQueryMessagesOptions = (
  options: QueryMessagesOptions,
): Effect.Effect<ValidatedQueryMessagesOptions, ValidationFailedError> =>
  Effect.gen(function* () {
    const base = yield* validateMessageQueryFilter(options);

    const unread =
      options.unread === undefined
        ? undefined
        : yield* decodeEnumField(UnreadWatermarkSchema, options.unread, "unread");

    const order =
      options.order === undefined
        ? "asc"
        : yield* decodeEnumField(QueryMessagesOrderSchema, options.order, "order");

    const cursor =
      options.cursor === undefined ? undefined : yield* decodeQueryCursor(options.cursor, order);

    const limit = yield* validateLimit(options.limit, DEFAULT_QUERY_LIMIT);

    return { ...base, unread, order, cursor, limit };
  });

export const validateUnreadSummaryOptions = (
  options: UnreadSummaryOptions,
): Effect.Effect<ValidatedUnreadSummaryOptions, ValidationFailedError> =>
  Effect.gen(function* () {
    const base = yield* validateMessageQueryFilter(options);

    const unread =
      options.unread === undefined
        ? "seen"
        : yield* decodeEnumField(UnreadWatermarkSchema, options.unread, "unread");

    const limit = yield* validateLimit(options.limit, DEFAULT_SUMMARY_LIMIT);

    return { ...base, unread, limit };
  });
