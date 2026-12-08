import { Effect, Predicate, Schema } from "effect";
import type { DatabaseApi } from "./db.js";
import { ValidationFailedError } from "./errors.js";
import type { PrivacyApi } from "./privacy.js";
import { JsonRecordSchema } from "./schemas.js";
import type { JsonObject, MessagePart, Principal, Visibility } from "./schemas.js";
import type { AppendMessageInput, PermissionRequestContext } from "./types.js";

const IdRowSchema = Schema.Struct({ id: Schema.String });
const ActorOrgRowSchema = Schema.Struct({ id: Schema.String, org_id: Schema.String });
const OwnerDisplayRowSchema = Schema.Struct({ id: Schema.String, display_name: Schema.String });

const LongFormCommandRowSchema = Schema.Struct({
  id: Schema.String,
  owner_actor_id: Schema.String,
});

const ShortFormCommandRowSchema = Schema.Struct({
  id: Schema.String,
  owner_actor_id: Schema.String,
  channel_id: Schema.NullOr(Schema.String),
});

export type MentionPartInput = {
  readonly actorId: string;
  readonly label?: string;
  readonly start?: number;
  readonly end?: number;
  readonly partIndex: number;
};

export type CommandPartInput = {
  readonly command: string;
  readonly commandName: string;
  readonly args: JsonObject;
  readonly invocationId: string | null;
  readonly partIndex: number;
  readonly commandId: string | null;
  readonly ownerActorId: string | null;
};

export const buildAppendRequestContext = (
  input: AppendMessageInput,
  parts: readonly MessagePart[],
): PermissionRequestContext => {
  const preview: JsonObject[] = parts.map((part, idx): JsonObject => {
    if (part.type === "text") {
      const text = Predicate.isString(part.payload.text) ? part.payload.text : "";

      return {
        index: idx,
        type: part.type,
        text: text.length > 500 ? `${text.slice(0, 500)}…` : text,
      };
    }

    return {
      index: idx,
      type: part.type,
      keys: Object.keys(part.payload).slice(0, 8),
    };
  });

  return {
    kind: "message.append",
    streamType: input.streamType,
    streamId: input.streamId,
    idempotencyKey: input.idempotencyKey,
    partCount: parts.length,
    parts: preview,
  };
};

export const buildCommandInvokeRequestContext = (
  input: AppendMessageInput,
  commands: readonly CommandPartInput[],
): PermissionRequestContext => ({
  kind: "command.invoke",
  streamType: input.streamType,
  streamId: input.streamId,
  idempotencyKey: input.idempotencyKey,
  commands: commands.map((command) => ({
    command: command.command,
    invocationId: command.invocationId,
    partIndex: command.partIndex,
    argKeys: Object.keys(command.args).slice(0, 12),
  })),
});

const resolveLongFormCommand = (
  db: DatabaseApi,
  input: {
    readonly orgId: string;
    readonly channelId: string;
    readonly rawCommand: string;
    readonly colonIdx: number;
  },
) =>
  Effect.gen(function* () {
    const ownerName = input.rawCommand.slice(0, input.colonIdx).trim();
    const cmdName = input.rawCommand.slice(input.colonIdx + 1).trim();

    if (ownerName.length === 0 || cmdName.length === 0) {
      return yield* ValidationFailedError.make({
        message: `invalid long-form command syntax: ${input.rawCommand}`,
      });
    }

    const ownerRow = yield* db.queryRowOne(
      "SELECT id FROM actors WHERE org_id=? AND display_name=? LIMIT 1",
      [input.orgId, ownerName],
      IdRowSchema,
    );

    if (ownerRow === null) {
      return { commandId: null, ownerActorId: null, commandName: cmdName };
    }

    const cmdRow = yield* db.queryRowOne(
      `SELECT id, owner_actor_id FROM registered_commands
        WHERE org_id=? AND owner_actor_id=? AND name=? AND status='active'
        ORDER BY CASE WHEN channel_id=? THEN 0 ELSE 1 END ASC
        LIMIT 1`,
      [input.orgId, ownerRow.id, cmdName, input.channelId],
      LongFormCommandRowSchema,
    );

    return cmdRow === null
      ? { commandId: null, ownerActorId: null, commandName: cmdName }
      : { commandId: cmdRow.id, ownerActorId: cmdRow.owner_actor_id, commandName: cmdName };
  });

const resolveSingleCommand = (
  db: DatabaseApi,
  orgId: string,
  channelId: string,
  rawCommand: string,
) =>
  Effect.gen(function* () {
    const colonIdx = rawCommand.indexOf(":");

    if (colonIdx > 0) {
      return yield* resolveLongFormCommand(db, { orgId, channelId, rawCommand, colonIdx });
    }

    const cmdRows = yield* db.queryRows(
      `SELECT id, owner_actor_id, channel_id FROM registered_commands
        WHERE org_id=? AND name=? AND status='active'
          AND (channel_id=? OR channel_id IS NULL)`,
      [orgId, rawCommand, channelId],
      ShortFormCommandRowSchema,
    );

    const channelScoped = cmdRows.filter((row) => row.channel_id !== null);
    const orgScoped = cmdRows.filter((row) => row.channel_id === null);
    const candidates = channelScoped.length > 0 ? channelScoped : orgScoped;

    if (candidates.length > 1) {
      const ownerIds = candidates.map((row) => row.owner_actor_id);
      const placeholders = ownerIds.map(() => "?").join(",");

      const ownerRows = yield* db.queryRows(
        `SELECT id, display_name FROM actors WHERE id IN (${placeholders})`,
        ownerIds,
        OwnerDisplayRowSchema,
      );

      const names = ownerRows.map((row) => `${row.display_name}:${rawCommand}`).join(", ");

      return yield* ValidationFailedError.make({
        message: `ambiguous command '${rawCommand}'; use long form — e.g. ${names}`,
      });
    }

    const single = candidates.at(0);

    return single === undefined
      ? { commandId: null, ownerActorId: null, commandName: rawCommand }
      : { commandId: single.id, ownerActorId: single.owner_actor_id, commandName: rawCommand };
  });

export const collectCommandParts = (
  db: DatabaseApi,
  principal: Principal,
  channelId: string,
  parts: readonly MessagePart[],
) =>
  Effect.gen(function* () {
    const out: CommandPartInput[] = [];

    for (const [partIndex, part] of parts.entries()) {
      if (part.type !== "command") {
        continue;
      }

      const rawCommand = Predicate.isString(part.payload.command) ? part.payload.command.trim() : "";

      if (rawCommand.length === 0) {
        return yield* ValidationFailedError.make({
          message: "command part requires a non-empty payload.command",
        });
      }

      const argsValue = part.payload.args;

      const args: JsonObject =
        argsValue === undefined
          ? {}
          : yield* Schema.decodeUnknownEffect(JsonRecordSchema)(argsValue).pipe(
              Effect.mapError((cause) =>
                ValidationFailedError.make({
                  message: "command part payload.args must be a JSON object when present",
                  cause,
                }),
              ),
            );

      const invocationIdRaw = part.payload.invocationId;

      const invocationId =
        Predicate.isString(invocationIdRaw) && invocationIdRaw.trim().length > 0
          ? invocationIdRaw.trim()
          : null;

      const resolved = yield* resolveSingleCommand(db, principal.orgId, channelId, rawCommand);

      out.push({
        command: rawCommand,
        commandName: resolved.commandName,
        args,
        invocationId,
        partIndex,
        commandId: resolved.commandId,
        ownerActorId: resolved.ownerActorId,
      });
    }

    return out;
  });

const parseMentionSpan = (payload: JsonObject) =>
  Effect.gen(function* () {
    const start =
      Predicate.isNumber(payload.start) && Number.isInteger(payload.start)
        ? payload.start
        : undefined;

    const end =
      Predicate.isNumber(payload.end) && Number.isInteger(payload.end)
        ? payload.end
        : undefined;

    if (start !== undefined && start < 0) {
      return yield* ValidationFailedError.make({
        message: "mention part payload.start must be >= 0",
      });
    }

    if (end !== undefined && end < 0) {
      return yield* ValidationFailedError.make({
        message: "mention part payload.end must be >= 0",
      });
    }

    if (start !== undefined && end !== undefined && end < start) {
      return yield* ValidationFailedError.make({
        message: "mention part payload.end must be >= payload.start",
      });
    }

    const label =
      Predicate.isString(payload.label) && payload.label.length > 0
        ? payload.label
        : undefined;

    return { start, end, label };
  });

export type CollectMentionPartsInput = {
  readonly db: DatabaseApi;
  readonly privacy: PrivacyApi;
  readonly principal: Principal;
  readonly resolved: { readonly channelId: string; readonly visibility: Visibility };
  readonly parts: readonly MessagePart[];
};

export const collectMentionParts = (input: CollectMentionPartsInput) =>
  Effect.gen(function* () {
    const out: MentionPartInput[] = [];

    for (const [partIndex, part] of input.parts.entries()) {
      if (part.type !== "mention") {
        continue;
      }

      const actorId = Predicate.isString(part.payload.actorId) ? part.payload.actorId.trim() : "";

      if (actorId.length === 0) {
        return yield* ValidationFailedError.make({
          message: "mention part requires a non-empty payload.actorId",
        });
      }

      const actor = yield* input.db.queryRowOne(
        "SELECT id,org_id FROM actors WHERE id=?",
        [actorId],
        ActorOrgRowSchema,
      );

      if (actor === null || actor.org_id !== input.principal.orgId) {
        return yield* ValidationFailedError.make({
          message: `mentioned actor is not in principal org: ${actorId}`,
        });
      }

      if (input.resolved.visibility === "private") {
        const visible = yield* input.privacy.isChannelMember(
          input.principal.orgId,
          actorId,
          input.resolved.channelId,
        );

        if (!visible) {
          return yield* ValidationFailedError.make({
            message: `cannot mention actor without private stream access: ${actorId}`,
          });
        }
      }

      const span = yield* parseMentionSpan(part.payload);

      out.push({ actorId, label: span.label, start: span.start, end: span.end, partIndex });
    }

    return out;
  });
