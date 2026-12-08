import { Effect, Schema } from "effect";
import { ValidationFailedError } from "../core/errors.js";
import {
  formatSchemaError,
  MessagePartTypeSchema,
  MessageQueryScopeSchema,
  QueryMessagesOrderSchema,
  StreamTypeSchema,
  UnreadWatermarkSchema,
} from "../core/schemas.js";
import type {
  MessageQueryFilter,
  QueryMessagesOptions,
  UnreadSummaryOptions,
} from "../core/types.js";
import { decodeOptionalIntQueryParam } from "./helpers.js";

const decodeOptionalBoolQueryParam = (
  query: URLSearchParams,
  name: string,
): Effect.Effect<boolean | undefined, ValidationFailedError> => {
  const raw = query.get(name);

  if (raw === null) {
    return Effect.undefined;
  }

  if (raw === "true") {
    return Effect.succeed(true);
  }

  if (raw === "false") {
    return Effect.succeed(false);
  }

  return Effect.fail(ValidationFailedError.make({ message: `${name}: expected "true" or "false"` }));
};

const decodeOptionalStringQueryParam = (
  query: URLSearchParams,
  name: string,
): string | undefined => query.get(name) ?? undefined;

const decodeOptionalEnumQueryParam = <A, I>(
  query: URLSearchParams,
  name: string,
  schema: Schema.Codec<A, I>,
): Effect.Effect<A | undefined, ValidationFailedError> => {
  const raw = query.get(name);

  if (raw === null) {
    return Effect.undefined;
  }

  return Schema.decodeUnknownEffect(schema)(raw).pipe(
    Effect.mapError((cause) =>
      ValidationFailedError.make({ message: `${name}: ${formatSchemaError(cause)}`, cause }),
    ),
  );
};

const decodeOptionalRepeatedStrings = (
  query: URLSearchParams,
  name: string,
): readonly string[] | undefined => {
  const values = query.getAll(name);

  return values.length === 0 ? undefined : values;
};

const decodeOptionalRepeatedEnums = <A, I>(
  query: URLSearchParams,
  name: string,
  schema: Schema.Codec<A, I>,
): Effect.Effect<readonly A[] | undefined, ValidationFailedError> => {
  const values = query.getAll(name);

  if (values.length === 0) {
    return Effect.undefined;
  }

  return Effect.forEach(
    values,
    (value) =>
      Schema.decodeUnknownEffect(schema)(value).pipe(
        Effect.mapError((cause) =>
          ValidationFailedError.make({ message: `${name}: ${formatSchemaError(cause)}`, cause }),
        ),
      ),
    { concurrency: 1 },
  );
};

const parseSharedFilterParams = (
  query: URLSearchParams,
): Effect.Effect<MessageQueryFilter, ValidationFailedError> =>
  Effect.gen(function* () {
    const scope = yield* decodeOptionalEnumQueryParam(query, "scope", MessageQueryScopeSchema);
    const streamTypes = yield* decodeOptionalRepeatedEnums(query, "streamType", StreamTypeSchema);
    const partTypes = yield* decodeOptionalRepeatedEnums(query, "partType", MessagePartTypeSchema);
    const excludeSelf = yield* decodeOptionalBoolQueryParam(query, "excludeSelf");
    const includeRedacted = yield* decodeOptionalBoolQueryParam(query, "includeRedacted");

    return {
      scope,
      streamIds: decodeOptionalRepeatedStrings(query, "streamId"),
      channelId: decodeOptionalStringQueryParam(query, "channelId"),
      streamTypes,
      authorActorId: decodeOptionalStringQueryParam(query, "authorActorId"),
      excludeActorId: decodeOptionalStringQueryParam(query, "excludeActorId"),
      excludeSelf,
      partTypes,
      mentionedActorId: decodeOptionalStringQueryParam(query, "mentionedActorId"),
      commandOwnerActorId: decodeOptionalStringQueryParam(query, "commandOwnerActorId"),
      commandName: decodeOptionalStringQueryParam(query, "commandName"),
      targetActorId: decodeOptionalStringQueryParam(query, "targetActorId"),
      since: decodeOptionalStringQueryParam(query, "since"),
      until: decodeOptionalStringQueryParam(query, "until"),
      includeRedacted,
    };
  });

export const parseQueryMessagesParams = (
  query: URLSearchParams,
): Effect.Effect<QueryMessagesOptions, ValidationFailedError> =>
  Effect.gen(function* () {
    const filter = yield* parseSharedFilterParams(query);
    const unread = yield* decodeOptionalEnumQueryParam(query, "unread", UnreadWatermarkSchema);
    const order = yield* decodeOptionalEnumQueryParam(query, "order", QueryMessagesOrderSchema);
    const cursor = decodeOptionalStringQueryParam(query, "cursor");
    const limit = yield* decodeOptionalIntQueryParam(query, "limit");

    return { ...filter, unread, order, cursor, limit };
  });

export const parseUnreadSummaryParams = (
  query: URLSearchParams,
): Effect.Effect<UnreadSummaryOptions, ValidationFailedError> =>
  Effect.gen(function* () {
    const filter = yield* parseSharedFilterParams(query);
    const unread = yield* decodeOptionalEnumQueryParam(query, "unread", UnreadWatermarkSchema);
    const limit = yield* decodeOptionalIntQueryParam(query, "limit");

    return { ...filter, unread, limit };
  });
