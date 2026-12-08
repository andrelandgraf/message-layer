import { Context, Effect, Layer, Schema } from "effect";
import { RuntimeClockId } from "./clock-id.js";
import type { RuntimeClockIdApi } from "./clock-id.js";
import { DatabaseService } from "./db.js";
import type { DatabaseApi } from "./db.js";
import type { DatabaseError } from "./errors.js";
import { PermissionDeniedError, ResourceNotFoundError, ValidationFailedError } from "./errors.js";
import { EventBusService, EventEmitterService } from "./events.js";
import type { EventBusApi, EventEmitterApi } from "./events.js";
import { GrantService } from "./grants.js";
import type { GrantApi } from "./grants.js";
import { PrivacyService } from "./privacy.js";
import type { PrivacyApi } from "./privacy.js";
import { RegisteredCommandStatusSchema } from "./schemas.js";
import type { JsonObject, Principal } from "./schemas.js";
import type { PermissionRequestContext, RegisteredCommand } from "./types.js";
import { parseJsonRecord, stableJson } from "./utils.js";

const RegisteredCommandRowSchema = Schema.Struct({
  id: Schema.String,
  org_id: Schema.String,
  channel_id: Schema.NullOr(Schema.String),
  name: Schema.String,
  owner_actor_id: Schema.String,
  description: Schema.NullOr(Schema.String),
  args_schema_json: Schema.String,
  status: RegisteredCommandStatusSchema,
  permission_request_id: Schema.NullOr(Schema.String),
  created_at: Schema.String,
});

const DeleteCommandRowSchema = Schema.Struct({
  id: Schema.String,
  org_id: Schema.String,
  channel_id: Schema.NullOr(Schema.String),
  owner_actor_id: Schema.String,
  name: Schema.String,
});

export type RegisterCommandInput = {
  readonly name: string;
  readonly description?: string;
  readonly argsSchema?: JsonObject;
  readonly channelId?: string | null;
};

type CommandDeps = {
  readonly db: DatabaseApi;
  readonly clockId: RuntimeClockIdApi;
  readonly bus: EventBusApi;
  readonly emitter: EventEmitterApi;
  readonly privacy: PrivacyApi;
  readonly grants: GrantApi;
};

const assertUniqueCommandRegistration = (
  deps: CommandDeps,
  principal: Principal,
  name: string,
  channelId: string | null,
) =>
  Effect.gen(function* () {
    const existing =
      channelId === null
        ? yield* deps.db.queryOne(
            `SELECT id FROM registered_commands
              WHERE org_id=? AND owner_actor_id=? AND name=? AND channel_id IS NULL
                AND status IN ('pending', 'active')
              LIMIT 1`,
            [principal.orgId, principal.actorId, name],
          )
        : yield* deps.db.queryOne(
            `SELECT id FROM registered_commands
              WHERE org_id=? AND owner_actor_id=? AND name=? AND channel_id=?
                AND status IN ('pending', 'active')
              LIMIT 1`,
            [principal.orgId, principal.actorId, name, channelId],
          );

    if (existing !== null) {
      return yield* ValidationFailedError.make({
        message: `command '${name}' is already registered (pending or active) by this actor in this scope`,
      });
    }
  });

const registerCommandOp = (deps: CommandDeps) =>
  Effect.fn("commands.register")(function* (principal: Principal, input: RegisterCommandInput) {
    yield* deps.privacy.assertOrgActor(principal);

    const name = input.name.trim();

    if (name.length === 0) {
      return yield* ValidationFailedError.make({ message: "name is required" });
    }

    if (!/^[a-z0-9_-]+$/iu.test(name)) {
      return yield* ValidationFailedError.make({
        message: "command name may only contain letters, digits, hyphens, and underscores",
      });
    }

    const channelId = input.channelId ?? null;

    if (channelId !== null) {
      yield* deps.privacy.assertStreamReadable(principal, channelId, "channel");
    }

    yield* assertUniqueCommandRegistration(deps, principal, name, channelId);

    const argsSchema = input.argsSchema ?? {};
    const commandId = yield* deps.clockId.nextId;
    const requestId = yield* deps.clockId.nextId;
    const now = yield* deps.clockId.nowIso;

    const context: PermissionRequestContext = {
      kind: "command.register",
      commandId,
      name,
      description: input.description ?? null,
      channelId,
      ownerActorId: principal.actorId,
    };

    const event = yield* deps.db.tx((tx) =>
      Effect.gen(function* () {
        yield* tx.query(
          `INSERT INTO registered_commands(id,org_id,channel_id,name,owner_actor_id,description,args_schema_json,status,permission_request_id,created_at)
           VALUES (?,?,?,?,?,?,?,?,?,?)`,
          [
            commandId,
            principal.orgId,
            channelId,
            name,
            principal.actorId,
            input.description ?? null,
            stableJson(argsSchema),
            "pending",
            requestId,
            now,
          ],
        );

        yield* tx.query(
          `INSERT INTO permission_requests(id,org_id,actor_id,action,resource_type,resource_id,status,request_context_json,created_at)
           VALUES (?,?,?,?,?,?,?,?,?)`,
          [
            requestId,
            principal.orgId,
            principal.actorId,
            "command:register",
            channelId === null ? "org" : "channel",
            channelId ?? principal.orgId,
            "open",
            stableJson(context),
            now,
          ],
        );

        return yield* deps.emitter.emit(tx, {
          orgId: principal.orgId,
          eventType: "command.registration_requested",
          payload: {
            orgId: principal.orgId,
            commandId,
            requestId,
            name,
            channelId,
            ownerActorId: principal.actorId,
            description: input.description ?? null,
          },
        });
      }),
    );

    yield* deps.bus.publish(event);

    return { commandId, requestId };
  });

const listCommandsOp = (deps: CommandDeps) =>
  Effect.fn("commands.list")(function* (principal: Principal, channelId?: string | null) {
    yield* deps.privacy.assertOrgActor(principal);

    if (channelId !== undefined && channelId !== null && channelId.length > 0) {
      yield* deps.privacy.assertStreamReadable(principal, channelId, "channel");
    }

    const rows =
      channelId !== undefined && channelId !== null && channelId.length > 0
        ? yield* deps.db.queryRows(
            `SELECT id,org_id,channel_id,name,owner_actor_id,description,args_schema_json,status,permission_request_id,created_at
               FROM registered_commands
              WHERE org_id=? AND status='active' AND (channel_id=? OR channel_id IS NULL)
              ORDER BY name ASC`,
            [principal.orgId, channelId],
            RegisteredCommandRowSchema,
          )
        : yield* deps.db.queryRows(
            `SELECT id,org_id,channel_id,name,owner_actor_id,description,args_schema_json,status,permission_request_id,created_at
               FROM registered_commands
              WHERE org_id=? AND status='active' AND channel_id IS NULL
              ORDER BY name ASC`,
            [principal.orgId],
            RegisteredCommandRowSchema,
          );

    return rows.map((row): RegisteredCommand => ({
      id: row.id,
      orgId: row.org_id,
      channelId: row.channel_id,
      name: row.name,
      ownerActorId: row.owner_actor_id,
      description: row.description,
      argsSchema: parseJsonRecord(row.args_schema_json),
      status: row.status,
      permissionRequestId: row.permission_request_id,
      createdAt: row.created_at,
    }));
  });

const deleteCommandOp = (deps: CommandDeps) =>
  Effect.fn("commands.delete")(function* (principal: Principal, commandId: string) {
    yield* deps.privacy.assertOrgActor(principal);

    const row = yield* deps.db.queryRowOne(
      "SELECT id,org_id,channel_id,owner_actor_id,name FROM registered_commands WHERE id=?",
      [commandId],
      DeleteCommandRowSchema,
    );

    if (row === null) {
      return yield* ResourceNotFoundError.make({ message: `command not found: ${commandId}` });
    }

    if (row.org_id !== principal.orgId) {
      return yield* PermissionDeniedError.make({ message: "command not in principal org" });
    }

    const isOwner = row.owner_actor_id === principal.actorId;

    const hasGrantAdmin = yield* deps.grants.hasGrant({
      principal,
      capability: "grant:create",
      resourceType: "org",
      resourceId: principal.orgId,
    });

    const hasChannelAdmin =
      row.channel_id === null
        ? false
        : yield* deps.grants.hasGrant({
            principal,
            capability: "channel:admin",
            resourceType: "channel",
            resourceId: row.channel_id,
          });

    if (!isOwner && !hasGrantAdmin && !hasChannelAdmin) {
      return yield* PermissionDeniedError.make({
        message: "must be command owner or admin to delete a command",
      });
    }

    const event = yield* deps.db.tx((tx) =>
      Effect.gen(function* () {
        yield* tx.query("UPDATE registered_commands SET status='disabled' WHERE id=?", [commandId]);

        return yield* deps.emitter.emit(tx, {
          orgId: principal.orgId,
          eventType: "command.deleted",
          payload: {
            orgId: principal.orgId,
            commandId,
            name: row.name,
            channelId: row.channel_id,
            ownerActorId: row.owner_actor_id,
            deletedByActorId: principal.actorId,
          },
        });
      }),
    );

    yield* deps.bus.publish(event);
  });

export type CommandApi = {
  readonly registerCommand: (
    principal: Principal,
    input: RegisterCommandInput,
  ) => Effect.Effect<
    { readonly commandId: string; readonly requestId: string },
    PermissionDeniedError | ResourceNotFoundError | ValidationFailedError | DatabaseError
  >;
  readonly listCommands: (
    principal: Principal,
    channelId?: string | null,
  ) => Effect.Effect<
    RegisteredCommand[],
    PermissionDeniedError | ResourceNotFoundError | ValidationFailedError | DatabaseError
  >;
  readonly deleteCommand: (
    principal: Principal,
    commandId: string,
  ) => Effect.Effect<
    void,
    PermissionDeniedError | ResourceNotFoundError | ValidationFailedError | DatabaseError
  >;
};

export class CommandService extends Context.Service<CommandService, CommandApi>()(
  "message-layer/core/commands/CommandService",
) {
  static readonly make = Effect.gen(function* () {
    const db = yield* DatabaseService;
    const clockId = yield* RuntimeClockId;
    const bus = yield* EventBusService;
    const emitter = yield* EventEmitterService;
    const privacy = yield* PrivacyService;
    const grants = yield* GrantService;
    const deps = { db, clockId, bus, emitter, privacy, grants };

    return {
      registerCommand: registerCommandOp(deps),
      listCommands: listCommandsOp(deps),
      deleteCommand: deleteCommandOp(deps),
    };
  });

  static readonly layer: Layer.Layer<
    CommandService,
    never,
    | DatabaseService
    | RuntimeClockId
    | EventBusService
    | EventEmitterService
    | PrivacyService
    | GrantService
  > = Layer.effect(this, this.make);
}
