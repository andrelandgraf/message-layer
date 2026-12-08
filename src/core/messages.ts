import { Context, Effect, Layer, Schema } from "effect";
import { RuntimeClockId } from "./clock-id.js";
import { DatabaseService } from "./db.js";
import type { DatabaseError } from "./errors.js";
import { PermissionDeniedError, ResourceNotFoundError, ValidationFailedError } from "./errors.js";
import { EventBusService, EventEmitterService } from "./events.js";
import { GrantService } from "./grants.js";
import {
  buildAppendRequestContext,
  buildCommandInvokeRequestContext,
  collectCommandParts,
  collectMentionParts,
} from "./messages-parts.js";
import type { CommandPartInput } from "./messages-parts.js";
import { getUnreadSummaryOp, queryMessagesOp } from "./messages-query.js";
import { getCursorOp, listMessagesOp, subscribeOp, updateCursorOp } from "./messages-read.js";
import type { MessageDeps } from "./messages-read.js";
import { ExistingMessageRowSchema, insertMessageInTx } from "./messages-write.js";
import { PermissionRequestService } from "./permission-requests.js";
import { PrivacyService, decodeStreamType } from "./privacy.js";
import { formatSchemaError, MessagePartSchema, StreamTypeSchema } from "./schemas.js";
import type { MessagePart, Principal, StreamType } from "./schemas.js";
import type {
  AppendMessageInput,
  AppendMessageResult,
  CursorRecord,
  DomainEvent,
  MessageRecord,
  QueryMessagesOptions,
  QueryMessagesResult,
  UnreadSummaryOptions,
  UnreadSummaryResult,
} from "./types.js";

const RedactRowSchema = Schema.Struct({
  id: Schema.String,
  stream_id: Schema.String,
  stream_type: StreamTypeSchema,
  actor_id: Schema.String,
  redacted: Schema.Finite,
});

const checkPreAppendCapabilities = (
  deps: MessageDeps,
  params: {
    readonly principal: Principal;
    readonly input: AppendMessageInput;
    readonly streamType: StreamType;
    readonly parts: readonly MessagePart[];
    readonly commands: readonly CommandPartInput[];
  },
) =>
  Effect.gen(function* () {
    const canAppend = yield* deps.grants.hasGrant({
      principal: params.principal,
      capability: "message:append",
      resourceType: params.streamType,
      resourceId: params.input.streamId,
    });

    if (!canAppend) {
      if (params.input.autoRequestOnDeny === true) {
        const requestId = yield* deps.requests.createPermissionRequest({
          principal: params.principal,
          action: "message:append",
          resourceType: params.streamType,
          resourceId: params.input.streamId,
          context: buildAppendRequestContext(params.input, params.parts),
        });

        return {
          denied: true as const,
          requestId,
          capability: "message:append",
          resourceType: params.streamType,
          resourceId: params.input.streamId,
        };
      }

      return yield* PermissionDeniedError.make({
        message: "missing message:append",
        capability: "message:append",
        resourceType: params.streamType,
        resourceId: params.input.streamId,
      });
    }

    if (params.commands.length > 0) {
      const canInvoke = yield* deps.grants.hasGrant({
        principal: params.principal,
        capability: "command:invoke",
        resourceType: params.streamType,
        resourceId: params.input.streamId,
      });

      if (!canInvoke) {
        if (params.input.autoRequestOnDeny === true) {
          const requestId = yield* deps.requests.createPermissionRequest({
            principal: params.principal,
            action: "command:invoke",
            resourceType: params.streamType,
            resourceId: params.input.streamId,
            context: buildCommandInvokeRequestContext(params.input, params.commands),
          });

          return {
            denied: true as const,
            requestId,
            capability: "command:invoke",
            resourceType: params.streamType,
            resourceId: params.input.streamId,
          };
        }

        return yield* PermissionDeniedError.make({
          message: "missing command:invoke",
          capability: "command:invoke",
          resourceType: params.streamType,
          resourceId: params.input.streamId,
        });
      }
    }

    return null;
  });

const validateAppendInput = (input: AppendMessageInput) =>
  Effect.gen(function* () {
    const streamType = yield* decodeStreamType(input.streamType);

    if (input.streamId.length === 0) {
      return yield* ValidationFailedError.make({ message: "streamId is required" });
    }

    if (input.idempotencyKey.length === 0) {
      return yield* ValidationFailedError.make({ message: "idempotencyKey is required" });
    }

    const parts = yield* Effect.forEach(
      input.parts,
      (part) =>
        Schema.decodeEffect(MessagePartSchema)(part).pipe(
          Effect.mapError((cause) =>
            ValidationFailedError.make({
              message: `invalid message part: ${formatSchemaError(cause)}`,
              cause,
            }),
          ),
        ),
      { concurrency: 1 },
    );

    if (parts.length === 0) {
      return yield* ValidationFailedError.make({ message: "parts must be non-empty" });
    }

    return { streamType, parts };
  });

const appendMessageOp = (deps: MessageDeps) =>
  Effect.fn("messages.append")(function* (
    principal: Principal,
    input: AppendMessageInput,
  ): Effect.fn.Return<
    AppendMessageResult,
    PermissionDeniedError | ResourceNotFoundError | ValidationFailedError | DatabaseError
  > {
    yield* deps.privacy.assertOrgActor(principal);

    const { streamType, parts } = yield* validateAppendInput(input);

    const resolved = yield* deps.privacy.assertStreamReadable(
      principal,
      input.streamId,
      streamType,
    );

    const mentions = yield* collectMentionParts({
      db: deps.db,
      privacy: deps.privacy,
      principal,
      resolved,
      parts,
    });

    const commands = yield* collectCommandParts(deps.db, principal, resolved.channelId, parts);

    const preExisting = yield* deps.db.queryRowOne(
      "SELECT id,stream_seq FROM messages WHERE org_id=? AND stream_id=? AND actor_id=? AND idempotency_key=?",
      [principal.orgId, input.streamId, principal.actorId, input.idempotencyKey],
      ExistingMessageRowSchema,
    );

    if (preExisting !== null) {
      return {
        messageId: preExisting.id,
        streamSeq: preExisting.stream_seq,
        idempotent: true,
      };
    }

    const denied = yield* checkPreAppendCapabilities(deps, {
      principal,
      input,
      streamType,
      parts,
      commands,
    });

    if (denied !== null) {
      return denied;
    }

    const outcome = yield* deps.db.tx((tx) =>
      insertMessageInTx(deps, tx, {
        principal,
        input,
        streamType,
        parts,
        mentions,
        commands,
      }),
    );

    yield* deps.bus.publishAll(outcome.events);

    return outcome.result;
  });

const redactMessageOp = (deps: MessageDeps) =>
  Effect.fn("messages.redact")(function* (
    principal: Principal,
    messageId: string,
    reason?: string,
  ) {
    yield* deps.privacy.assertOrgActor(principal);

    const resolvedReason = reason ?? "";

    const row = yield* deps.db.queryRowOne(
      "SELECT id,stream_id,stream_type,actor_id,redacted FROM messages WHERE id=? AND org_id=?",
      [messageId, principal.orgId],
      RedactRowSchema,
    );

    if (row === null) {
      return yield* ResourceNotFoundError.make({ message: `message not found: ${messageId}` });
    }

    if (row.redacted === 1) {
      return;
    }

    const isAuthor = row.actor_id === principal.actorId;

    if (!isAuthor) {
      const canRedact = yield* deps.grants.hasGrant({
        principal,
        capability: "message:redact",
        resourceType: row.stream_type,
        resourceId: row.stream_id,
      });

      if (!canRedact) {
        return yield* PermissionDeniedError.make({
          message: "missing message:redact",
          capability: "message:redact",
          resourceType: row.stream_type,
          resourceId: row.stream_id,
        });
      }
    }

    const redactedAt = yield* deps.clockId.nowIso;

    const events = yield* deps.db.tx((tx) =>
      Effect.gen(function* () {
        const extra: DomainEvent[] = [];

        if (!isAuthor) {
          const consume = yield* deps.grants.consumeGrantInTx(tx, {
            principal,
            capability: "message:redact",
            resourceType: row.stream_type,
            resourceId: row.stream_id,
          });

          if (!consume.consumed) {
            return yield* PermissionDeniedError.make({
              message: "missing message:redact",
              capability: "message:redact",
              resourceType: row.stream_type,
              resourceId: row.stream_id,
            });
          }

          extra.push(...consume.events);
        }

        yield* tx.query(
          "UPDATE messages SET redacted=1, redacted_at=?, redacted_by_actor_id=?, redaction_reason=? WHERE id=?",
          [redactedAt, principal.actorId, resolvedReason, messageId],
        );
        yield* tx.query("DELETE FROM message_parts WHERE message_id=?", [messageId]);
        yield* tx.query("DELETE FROM message_targets WHERE message_id=?", [messageId]);

        const redacted = yield* deps.emitter.emit(tx, {
          orgId: principal.orgId,
          streamId: row.stream_id,
          eventType: "message.redacted",
          payload: {
            orgId: principal.orgId,
            messageId,
            streamId: row.stream_id,
            redactedAt,
            redactedByActorId: principal.actorId,
            reason: resolvedReason,
          },
        });

        return [...extra, redacted];
      }),
    );

    yield* deps.bus.publishAll(events);
  });

export type MessageApi = {
  readonly appendMessage: (
    principal: Principal,
    input: AppendMessageInput,
  ) => Effect.Effect<
    AppendMessageResult,
    PermissionDeniedError | ResourceNotFoundError | ValidationFailedError | DatabaseError
  >;
  readonly redactMessage: (
    principal: Principal,
    messageId: string,
    reason?: string,
  ) => Effect.Effect<
    void,
    PermissionDeniedError | ResourceNotFoundError | ValidationFailedError | DatabaseError
  >;
  readonly listMessages: (
    principal: Principal,
    streamId: string,
    options?: {
      readonly streamType?: StreamType;
      readonly afterSeq?: number;
      readonly limit?: number;
    },
  ) => Effect.Effect<
    MessageRecord[],
    PermissionDeniedError | ResourceNotFoundError | ValidationFailedError | DatabaseError
  >;
  readonly subscribe: (
    principal: Principal,
    streamId: string,
    options?: {
      readonly streamType?: StreamType;
      readonly fromSeq?: number;
      readonly limit?: number;
    },
  ) => Effect.Effect<
    DomainEvent[],
    PermissionDeniedError | ResourceNotFoundError | ValidationFailedError | DatabaseError
  >;
  readonly updateCursor: (
    principal: Principal,
    streamId: string,
    lastSeenSeq: number,
    lastAckSeq: number,
  ) => Effect.Effect<
    void,
    PermissionDeniedError | ResourceNotFoundError | ValidationFailedError | DatabaseError
  >;
  readonly getCursor: (
    principal: Principal,
    streamId: string,
  ) => Effect.Effect<
    CursorRecord | null,
    PermissionDeniedError | ResourceNotFoundError | ValidationFailedError | DatabaseError
  >;
  readonly queryMessages: (
    principal: Principal,
    options?: QueryMessagesOptions,
  ) => Effect.Effect<
    QueryMessagesResult,
    PermissionDeniedError | ResourceNotFoundError | ValidationFailedError | DatabaseError
  >;
  readonly getUnreadSummary: (
    principal: Principal,
    options?: UnreadSummaryOptions,
  ) => Effect.Effect<
    UnreadSummaryResult,
    PermissionDeniedError | ResourceNotFoundError | ValidationFailedError | DatabaseError
  >;
};

export class MessageService extends Context.Service<MessageService, MessageApi>()(
  "message-layer/core/messages/MessageService",
) {
  static readonly make = Effect.gen(function* () {
    const db = yield* DatabaseService;
    const clockId = yield* RuntimeClockId;
    const bus = yield* EventBusService;
    const emitter = yield* EventEmitterService;
    const privacy = yield* PrivacyService;
    const grants = yield* GrantService;
    const requests = yield* PermissionRequestService;
    const deps = { db, clockId, bus, emitter, privacy, grants, requests };

    return {
      appendMessage: appendMessageOp(deps),
      redactMessage: redactMessageOp(deps),
      listMessages: listMessagesOp(deps),
      subscribe: subscribeOp(deps),
      updateCursor: updateCursorOp(deps),
      getCursor: getCursorOp(deps),
      queryMessages: queryMessagesOp(deps),
      getUnreadSummary: getUnreadSummaryOp(deps),
    };
  });

  static readonly layer: Layer.Layer<
    MessageService,
    never,
    | DatabaseService
    | RuntimeClockId
    | EventBusService
    | EventEmitterService
    | PrivacyService
    | GrantService
    | PermissionRequestService
  > = Layer.effect(this, this.make);
}
