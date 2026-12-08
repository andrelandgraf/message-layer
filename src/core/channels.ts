import { Context, Effect, Layer, Schema } from "effect";
import { deleteChannelRowsInTx } from "./channels-delete.js";
import {
  createThreadOp,
  listChannelMembersOp,
  listChannelsOp,
  listThreadsOp,
} from "./channels-threads.js";
import type { ChannelDeps } from "./channels-threads.js";
import { RuntimeClockId } from "./clock-id.js";
import { DatabaseService } from "./db.js";
import type { DatabaseError } from "./errors.js";
import { PermissionDeniedError, ResourceNotFoundError, ValidationFailedError } from "./errors.js";
import { EventBusService, EventEmitterService } from "./events.js";
import { GrantService } from "./grants.js";
import { PrivacyService, decodeVisibility } from "./privacy.js";
import type { Principal, Visibility } from "./schemas.js";
import { BlobStorageService } from "./storage.js";
import type { ChannelMemberSummary, ChannelSummary, ThreadSummary } from "./types.js";

const OrgIdRowSchema = Schema.Struct({ org_id: Schema.String });

const assertChannelAdmin = (
  deps: ChannelDeps,
  principal: Principal,
  channelId: string,
  allowSelfActorId?: string,
) =>
  Effect.gen(function* () {
    const channel = yield* deps.privacy.loadChannel(channelId);

    if (channel === null) {
      return yield* ResourceNotFoundError.make({ message: `channel not found: ${channelId}` });
    }

    if (channel.orgId !== principal.orgId) {
      return yield* PermissionDeniedError.make({ message: "channel not in principal org" });
    }

    const hasAdminGrant = yield* deps.grants.hasGrant({
      principal,
      capability: "channel:admin",
      resourceType: "channel",
      resourceId: channelId,
    });

    const isSelf = allowSelfActorId !== undefined && principal.actorId === allowSelfActorId;

    if (channel.createdByActorId !== principal.actorId && !isSelf && !hasAdminGrant) {
      return yield* PermissionDeniedError.make({
        message: "missing channel:admin",
        capability: "channel:admin",
        resourceType: "channel",
        resourceId: channelId,
      });
    }

    return channel;
  });

const createChannelOp = (deps: ChannelDeps) =>
  Effect.fn("channels.create")(function* (
    principal: Principal,
    name: string,
    visibility?: Visibility,
  ) {
    yield* deps.privacy.assertOrgActor(principal);

    const validatedVis = yield* decodeVisibility(visibility ?? "private");

    if (name.length === 0) {
      return yield* ValidationFailedError.make({ message: "name is required" });
    }

    const canCreate = yield* deps.grants.hasGrant({
      principal,
      capability: "channel:create",
      resourceType: "org",
      resourceId: principal.orgId,
    });

    if (!canCreate) {
      return yield* PermissionDeniedError.make({
        message: "missing channel:create",
        capability: "channel:create",
        resourceType: "org",
        resourceId: principal.orgId,
      });
    }

    const channelId = yield* deps.clockId.nextId;
    const membershipId = yield* deps.clockId.nextId;
    const now = yield* deps.clockId.nowIso;

    const events = yield* deps.db.tx((tx) =>
      Effect.gen(function* () {
        const consume = yield* deps.grants.consumeGrantInTx(tx, {
          principal,
          capability: "channel:create",
          resourceType: "org",
          resourceId: principal.orgId,
        });

        if (!consume.consumed) {
          return yield* PermissionDeniedError.make({
            message: "missing channel:create",
            capability: "channel:create",
            resourceType: "org",
            resourceId: principal.orgId,
          });
        }

        yield* tx.query(
          "INSERT INTO channels(id,org_id,name,visibility,created_by_actor_id,created_at) VALUES (?,?,?,?,?,?)",
          [channelId, principal.orgId, name, validatedVis, principal.actorId, now],
        );
        yield* tx.query(
          "INSERT INTO memberships(id,org_id,actor_id,channel_id,role,metadata_json,created_at) VALUES (?,?,?,?,?,?,?)",
          [membershipId, principal.orgId, principal.actorId, channelId, "owner", "{}", now],
        );

        const created = yield* deps.emitter.emit(tx, {
          orgId: principal.orgId,
          streamId: channelId,
          eventType: "channel.created",
          payload: {
            orgId: principal.orgId,
            channelId,
            name,
            visibility: validatedVis,
            createdByActorId: principal.actorId,
          },
        });

        const membership = yield* deps.emitter.emit(tx, {
          orgId: principal.orgId,
          streamId: channelId,
          eventType: "membership.updated",
          payload: {
            orgId: principal.orgId,
            actorId: principal.actorId,
            role: "owner",
            scope: "channel",
            channelId,
          },
        });

        return [...consume.events, created, membership];
      }),
    );

    yield* deps.bus.publishAll(events);

    return channelId;
  });

const deleteChannelOp = (deps: ChannelDeps) =>
  Effect.fn("channels.delete")(function* (principal: Principal, channelId: string) {
    yield* deps.privacy.assertOrgActor(principal);
    yield* assertChannelAdmin(deps, principal, channelId);

    const outcome = yield* deps.db.tx((tx) =>
      deleteChannelRowsInTx(deps, tx, principal, channelId),
    );

    yield* Effect.forEach(
      outcome.artifactStorageKeys,
      (key) =>
        deps.storage.delete({ key }).pipe(
          Effect.catch((error) =>
            Effect.logWarning(`failed to delete artifact blob ${key}: ${error.message}`),
          ),
        ),
      { concurrency: 1 },
    );

    yield* deps.bus.publishAll(outcome.events);
  });

const addChannelMemberOp = (deps: ChannelDeps) =>
  Effect.fn("channels.add_member")(function* (
    principal: Principal,
    channelId: string,
    actorId: string,
    role?: string,
  ) {
    yield* deps.privacy.assertOrgActor(principal);
    yield* assertChannelAdmin(deps, principal, channelId);

    const actor = yield* deps.db.queryRowOne(
      "SELECT org_id FROM actors WHERE id=?",
      [actorId],
      OrgIdRowSchema,
    );

    if (actor === null) {
      return yield* ResourceNotFoundError.make({ message: `actor not found: ${actorId}` });
    }

    if (actor.org_id !== principal.orgId) {
      return yield* ValidationFailedError.make({ message: "actor is not in principal org" });
    }

    const memberRole = role ?? "member";
    const membershipId = yield* deps.clockId.nextId;
    const now = yield* deps.clockId.nowIso;

    const event = yield* deps.db.tx((tx) =>
      Effect.gen(function* () {
        yield* tx.query(
          `INSERT INTO memberships(id,org_id,actor_id,channel_id,role,metadata_json,created_at)
           VALUES (?,?,?,?,?,?,?)
           ON CONFLICT (org_id, actor_id, channel_id)
           DO UPDATE SET role=EXCLUDED.role`,
          [membershipId, principal.orgId, actorId, channelId, memberRole, "{}", now],
        );

        return yield* deps.emitter.emit(tx, {
          orgId: principal.orgId,
          streamId: channelId,
          eventType: "membership.updated",
          payload: {
            orgId: principal.orgId,
            actorId,
            role: memberRole,
            scope: "channel",
            channelId,
            addedByActorId: principal.actorId,
          },
        });
      }),
    );

    yield* deps.bus.publish(event);
  });

const removeChannelMemberOp = (deps: ChannelDeps) =>
  Effect.fn("channels.remove_member")(function* (
    principal: Principal,
    channelId: string,
    actorId: string,
  ) {
    yield* deps.privacy.assertOrgActor(principal);
    yield* assertChannelAdmin(deps, principal, channelId, actorId);

    const event = yield* deps.db.tx((tx) =>
      Effect.gen(function* () {
        yield* tx.query("DELETE FROM memberships WHERE org_id=? AND actor_id=? AND channel_id=?", [
          principal.orgId,
          actorId,
          channelId,
        ]);

        return yield* deps.emitter.emit(tx, {
          orgId: principal.orgId,
          streamId: channelId,
          eventType: "membership.updated",
          payload: {
            orgId: principal.orgId,
            actorId,
            role: null,
            scope: "channel",
            channelId,
            removedByActorId: principal.actorId,
          },
        });
      }),
    );

    yield* deps.bus.publish(event);
  });

export type ChannelApi = {
  readonly createChannel: (
    principal: Principal,
    name: string,
    visibility?: Visibility,
  ) => Effect.Effect<string, PermissionDeniedError | ValidationFailedError | DatabaseError>;
  readonly deleteChannel: (
    principal: Principal,
    channelId: string,
  ) => Effect.Effect<
    void,
    PermissionDeniedError | ResourceNotFoundError | ValidationFailedError | DatabaseError
  >;
  readonly addChannelMember: (
    principal: Principal,
    channelId: string,
    actorId: string,
    role?: string,
  ) => Effect.Effect<
    void,
    PermissionDeniedError | ResourceNotFoundError | ValidationFailedError | DatabaseError
  >;
  readonly removeChannelMember: (
    principal: Principal,
    channelId: string,
    actorId: string,
  ) => Effect.Effect<
    void,
    PermissionDeniedError | ResourceNotFoundError | ValidationFailedError | DatabaseError
  >;
  readonly listChannelMembers: (
    principal: Principal,
    channelId: string,
  ) => Effect.Effect<
    ChannelMemberSummary[],
    PermissionDeniedError | ResourceNotFoundError | ValidationFailedError | DatabaseError
  >;
  readonly createThread: (
    principal: Principal,
    channelId: string,
    parentMessageId: string,
    visibility?: Visibility,
  ) => Effect.Effect<
    string,
    PermissionDeniedError | ResourceNotFoundError | ValidationFailedError | DatabaseError
  >;
  readonly listChannels: (
    principal: Principal,
  ) => Effect.Effect<
    ChannelSummary[],
    PermissionDeniedError | ValidationFailedError | DatabaseError
  >;
  readonly listThreads: (
    principal: Principal,
    channelId: string,
  ) => Effect.Effect<
    ThreadSummary[],
    PermissionDeniedError | ResourceNotFoundError | ValidationFailedError | DatabaseError
  >;
};

export class ChannelService extends Context.Service<ChannelService, ChannelApi>()(
  "message-layer/core/channels/ChannelService",
) {
  static readonly make = Effect.gen(function* () {
    const db = yield* DatabaseService;
    const clockId = yield* RuntimeClockId;
    const bus = yield* EventBusService;
    const emitter = yield* EventEmitterService;
    const storage = yield* BlobStorageService;
    const privacy = yield* PrivacyService;
    const grants = yield* GrantService;
    const deps = { db, clockId, bus, emitter, storage, privacy, grants };

    return {
      createChannel: createChannelOp(deps),
      deleteChannel: deleteChannelOp(deps),
      addChannelMember: addChannelMemberOp(deps),
      removeChannelMember: removeChannelMemberOp(deps),
      listChannelMembers: listChannelMembersOp(deps),
      createThread: createThreadOp(deps),
      listChannels: listChannelsOp(deps),
      listThreads: listThreadsOp(deps),
    };
  });

  static readonly layer: Layer.Layer<
    ChannelService,
    never,
    | DatabaseService
    | RuntimeClockId
    | EventBusService
    | EventEmitterService
    | BlobStorageService
    | PrivacyService
    | GrantService
  > = Layer.effect(this, this.make);
}
