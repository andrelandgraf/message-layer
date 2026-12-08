import { Effect, Schema } from "effect";
import type { SqlTransaction } from "./db.js";
import { PermissionDeniedError } from "./errors.js";
import type { CommandPartInput, MentionPartInput } from "./messages-parts.js";
import { canonicalCommandName } from "./messages-query-validation.js";
import type { MessageDeps } from "./messages-read.js";
import type { MessagePart, Principal, StreamType } from "./schemas.js";
import type { AppendMessageInput, AppendMessageSuccess, DomainEvent } from "./types.js";
import { stableJson } from "./utils.js";

export const ExistingMessageRowSchema = Schema.Struct({
  id: Schema.String,
  stream_seq: Schema.Finite,
});

const NextSeqRowSchema = Schema.Struct({
  next_seq: Schema.Finite,
});

const nextSeqTx = (tx: SqlTransaction, streamId: string) =>
  Effect.gen(function* () {
    const row = yield* tx.queryRowOne(
      "SELECT next_seq FROM stream_counters WHERE stream_id=?",
      [streamId],
      NextSeqRowSchema,
    );

    if (row === null) {
      yield* tx.query("INSERT INTO stream_counters(stream_id,next_seq) VALUES (?,?)", [streamId, 2]);

      return 1;
    }

    const seq = row.next_seq;

    yield* tx.query("UPDATE stream_counters SET next_seq=? WHERE stream_id=?", [seq + 1, streamId]);

    return seq;
  });

const emitAppendEventsInTx = (
  deps: MessageDeps,
  tx: SqlTransaction,
  params: {
    readonly principal: Principal;
    readonly streamId: string;
    readonly streamType: StreamType;
    readonly messageId: string;
    readonly streamSeq: number;
    readonly createdAt: string;
    readonly partCount: number;
    readonly mentions: readonly MentionPartInput[];
    readonly commands: readonly CommandPartInput[];
  },
) =>
  Effect.gen(function* () {
    const appended = yield* deps.emitter.emit(tx, {
      orgId: params.principal.orgId,
      streamId: params.streamId,
      streamSeq: params.streamSeq,
      eventType: "message.appended",
      payload: {
        orgId: params.principal.orgId,
        streamId: params.streamId,
        streamType: params.streamType,
        messageId: params.messageId,
        streamSeq: params.streamSeq,
        actorId: params.principal.actorId,
        partCount: params.partCount,
        createdAt: params.createdAt,
      },
    });

    const mentionEvents = yield* Effect.forEach(
      params.mentions,
      (mention) =>
        deps.emitter.emit(tx, {
          orgId: params.principal.orgId,
          streamId: params.streamId,
          streamSeq: params.streamSeq,
          eventType: "mention.recorded",
          payload: {
            orgId: params.principal.orgId,
            streamId: params.streamId,
            streamType: params.streamType,
            messageId: params.messageId,
            streamSeq: params.streamSeq,
            mentionedActorId: mention.actorId,
            partIndex: mention.partIndex,
            label: mention.label ?? null,
            start: mention.start ?? null,
            end: mention.end ?? null,
            actorId: params.principal.actorId,
          },
        }),
      { concurrency: 1 },
    );

    const commandEvents = yield* Effect.forEach(
      params.commands,
      (command) =>
        deps.emitter.emit(tx, {
          orgId: params.principal.orgId,
          streamId: params.streamId,
          streamSeq: params.streamSeq,
          eventType: "command.invoked",
          payload: {
            orgId: params.principal.orgId,
            streamId: params.streamId,
            streamType: params.streamType,
            messageId: params.messageId,
            streamSeq: params.streamSeq,
            command: command.command,
            commandId: command.commandId,
            ownerActorId: command.ownerActorId,
            invocationId: command.invocationId,
            partIndex: command.partIndex,
            argKeys: Object.keys(command.args),
            actorId: params.principal.actorId,
          },
        }),
      { concurrency: 1 },
    );

    const allEvents: readonly DomainEvent[] = [appended, ...mentionEvents, ...commandEvents];

    return allEvents;
  });

const consumeAppendGrantsInTx = (
  deps: MessageDeps,
  tx: SqlTransaction,
  params: {
    readonly principal: Principal;
    readonly streamId: string;
    readonly streamType: StreamType;
    readonly hasCommands: boolean;
  },
) =>
  Effect.gen(function* () {
    const consume = yield* deps.grants.consumeGrantInTx(tx, {
      principal: params.principal,
      capability: "message:append",
      resourceType: params.streamType,
      resourceId: params.streamId,
    });

    if (!consume.consumed) {
      return yield* PermissionDeniedError.make({
        message: "missing message:append",
        capability: "message:append",
        resourceType: params.streamType,
        resourceId: params.streamId,
      });
    }

    const extraEvents: DomainEvent[] = [...consume.events];

    if (params.hasCommands) {
      const cmdConsume = yield* deps.grants.consumeGrantInTx(tx, {
        principal: params.principal,
        capability: "command:invoke",
        resourceType: params.streamType,
        resourceId: params.streamId,
      });

      if (!cmdConsume.consumed) {
        return yield* PermissionDeniedError.make({
          message: "missing command:invoke",
          capability: "command:invoke",
          resourceType: params.streamType,
          resourceId: params.streamId,
        });
      }

      extraEvents.push(...cmdConsume.events);
    }

    return extraEvents;
  });

const insertMessagePartsInTx = (
  deps: MessageDeps,
  tx: SqlTransaction,
  messageId: string,
  parts: readonly MessagePart[],
) =>
  Effect.forEach(
    parts.entries(),
    ([idx, part]) =>
      Effect.gen(function* () {
        const partId = yield* deps.clockId.nextId;

        yield* tx.query(
          "INSERT INTO message_parts(id,message_id,part_index,part_type,payload_json) VALUES (?,?,?,?,?)",
          [partId, messageId, idx, part.type, stableJson(part.payload)],
        );
      }),
    { concurrency: 1 },
  );

const insertMessageTargetsInTx = (
  deps: MessageDeps,
  tx: SqlTransaction,
  params: {
    readonly orgId: string;
    readonly streamId: string;
    readonly messageId: string;
    readonly mentions: readonly MentionPartInput[];
    readonly commands: readonly CommandPartInput[];
  },
) =>
  Effect.gen(function* () {
    yield* Effect.forEach(
      params.mentions,
      (mention) =>
        Effect.gen(function* () {
          const targetId = yield* deps.clockId.nextId;

          yield* tx.query(
            "INSERT INTO message_targets(id,org_id,message_id,stream_id,part_index,target_kind,target_actor_id,command_id,command_name) VALUES (?,?,?,?,?,'mention',?,NULL,NULL)",
            [
              targetId,
              params.orgId,
              params.messageId,
              params.streamId,
              mention.partIndex,
              mention.actorId,
            ],
          );
        }),
      { concurrency: 1 },
    );

    yield* Effect.forEach(
      params.commands,
      (command) =>
        Effect.gen(function* () {
          const targetId = yield* deps.clockId.nextId;

          yield* tx.query(
            "INSERT INTO message_targets(id,org_id,message_id,stream_id,part_index,target_kind,target_actor_id,command_id,command_name) VALUES (?,?,?,?,?,'command',?,?,?)",
            [
              targetId,
              params.orgId,
              params.messageId,
              params.streamId,
              command.partIndex,
              command.ownerActorId,
              command.commandId,
              canonicalCommandName(command.command),
            ],
          );
        }),
      { concurrency: 1 },
    );
  });

export const insertMessageInTx = (
  deps: MessageDeps,
  tx: SqlTransaction,
  params: {
    readonly principal: Principal;
    readonly input: AppendMessageInput;
    readonly streamType: StreamType;
    readonly parts: readonly MessagePart[];
    readonly mentions: readonly MentionPartInput[];
    readonly commands: readonly CommandPartInput[];
  },
) =>
  Effect.gen(function* () {
    const existing = yield* tx.queryRowOne(
      "SELECT id,stream_seq FROM messages WHERE org_id=? AND stream_id=? AND actor_id=? AND idempotency_key=?",
      [
        params.principal.orgId,
        params.input.streamId,
        params.principal.actorId,
        params.input.idempotencyKey,
      ],
      ExistingMessageRowSchema,
    );

    if (existing !== null) {
      const emptyEvents: readonly DomainEvent[] = [];

      return {
        result: {
          messageId: existing.id,
          streamSeq: existing.stream_seq,
          idempotent: true,
        } satisfies AppendMessageSuccess,
        events: emptyEvents,
      };
    }

    const extraEvents = yield* consumeAppendGrantsInTx(deps, tx, {
      principal: params.principal,
      streamId: params.input.streamId,
      streamType: params.streamType,
      hasCommands: params.commands.length > 0,
    });

    const messageId = yield* deps.clockId.nextId;
    const streamSeq = yield* nextSeqTx(tx, params.input.streamId);
    const createdAt = yield* deps.clockId.nowIso;

    yield* tx.query(
      "INSERT INTO messages(id,org_id,stream_id,stream_type,actor_id,stream_seq,idempotency_key,created_at,redacted) VALUES (?,?,?,?,?,?,?,?,0)",
      [
        messageId,
        params.principal.orgId,
        params.input.streamId,
        params.streamType,
        params.principal.actorId,
        streamSeq,
        params.input.idempotencyKey,
        createdAt,
      ],
    );

    yield* insertMessagePartsInTx(deps, tx, messageId, params.parts);

    yield* insertMessageTargetsInTx(deps, tx, {
      orgId: params.principal.orgId,
      streamId: params.input.streamId,
      messageId,
      mentions: params.mentions,
      commands: params.commands,
    });

    const emitted = yield* emitAppendEventsInTx(deps, tx, {
      principal: params.principal,
      streamId: params.input.streamId,
      streamType: params.streamType,
      messageId,
      streamSeq,
      createdAt,
      partCount: params.parts.length,
      mentions: params.mentions,
      commands: params.commands,
    });

    const allEvents: readonly DomainEvent[] = [...emitted, ...extraEvents];

    return {
      result: { messageId, streamSeq, idempotent: false } satisfies AppendMessageSuccess,
      events: allEvents,
    };
  });
