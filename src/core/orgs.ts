import { Context, Effect, Layer, Schema } from "effect";
import { RuntimeClockId } from "./clock-id.js";
import type { RuntimeClockIdApi } from "./clock-id.js";
import { DatabaseService } from "./db.js";
import type { DatabaseApi, SqlTransaction } from "./db.js";
import type { DatabaseError } from "./errors.js";
import { PermissionDeniedError, ResourceNotFoundError, ValidationFailedError } from "./errors.js";
import { EventBusService, EventEmitterService } from "./events.js";
import type { EventBusApi, EventEmitterApi } from "./events.js";
import { PrivacyService } from "./privacy.js";
import type { PrivacyApi } from "./privacy.js";
import { ActorTypeSchema } from "./schemas.js";
import type { ActorType, Principal } from "./schemas.js";
import { BlobStorageService } from "./storage.js";
import type { BlobStorageApi } from "./storage.js";
import type { ActorSummary, OrgMemberSummary } from "./types.js";

const IdRowSchema = Schema.Struct({
  id: Schema.String,
});

const StorageKeyRowSchema = Schema.Struct({
  storage_key: Schema.String,
});

const OrgMemberRowSchema = Schema.Struct({
  actor_id: Schema.String,
  actor_type: ActorTypeSchema,
  display_name: Schema.String,
  role: Schema.String,
  created_at: Schema.String,
});

const ActorSummaryRowSchema = Schema.Struct({
  id: Schema.String,
  type: ActorTypeSchema,
  display_name: Schema.String,
  created_at: Schema.String,
});

type OrgDeps = {
  readonly db: DatabaseApi;
  readonly clockId: RuntimeClockIdApi;
  readonly bus: EventBusApi;
  readonly emitter: EventEmitterApi;
  readonly storage: BlobStorageApi;
  readonly privacy: PrivacyApi;
};

const createOrgOp = (deps: OrgDeps) =>
  Effect.fn("orgs.create")(function* (name: string) {
    if (name.length === 0) {
      return yield* ValidationFailedError.make({ message: "name is required" });
    }

    const orgId = yield* deps.clockId.nextId;
    const now = yield* deps.clockId.nowIso;

    const event = yield* deps.db.tx((tx) =>
      Effect.gen(function* () {
        yield* tx.query("INSERT INTO organizations(id,name,created_at) VALUES (?,?,?)", [
          orgId,
          name,
          now,
        ]);

        return yield* deps.emitter.emit(tx, {
          orgId,
          eventType: "org.created",
          payload: { orgId, name },
        });
      }),
    );

    yield* deps.bus.publish(event);

    return orgId;
  });

const ORG_SCOPED_DELETE_STATEMENTS = [
  "DELETE FROM message_targets WHERE org_id=?",
  "DELETE FROM message_parts WHERE message_id IN (SELECT id FROM messages WHERE org_id=?)",
  "DELETE FROM messages WHERE org_id=?",
  "DELETE FROM artifacts WHERE org_id=?",
  "DELETE FROM registered_commands WHERE org_id=?",
  "DELETE FROM threads WHERE org_id=?",
  "DELETE FROM channels WHERE org_id=?",
  "DELETE FROM memberships WHERE org_id=?",
  "DELETE FROM cursors WHERE org_id=?",
  "DELETE FROM grants WHERE org_id=?",
  "DELETE FROM permission_requests WHERE org_id=?",
  "DELETE FROM clients WHERE org_id=?",
] as const;

const deleteOrgRowsInTx = (tx: SqlTransaction, orgId: string) =>
  Effect.gen(function* () {
    const channelRows = yield* tx.queryRows(
      "SELECT id FROM channels WHERE org_id=?",
      [orgId],
      IdRowSchema,
    );

    const threadRows = yield* tx.queryRows(
      "SELECT id FROM threads WHERE org_id=?",
      [orgId],
      IdRowSchema,
    );

    const artifactRows = yield* tx.queryRows(
      "SELECT storage_key FROM artifacts WHERE org_id=?",
      [orgId],
      StorageKeyRowSchema,
    );

    const streamIds = [
      ...channelRows.map((row) => row.id),
      ...threadRows.map((row) => row.id),
    ];

    yield* Effect.forEach(
      ORG_SCOPED_DELETE_STATEMENTS,
      (sql) => tx.query(sql, [orgId]),
      { concurrency: 1 },
    );

    if (streamIds.length > 0) {
      const placeholders = streamIds.map(() => "?").join(",");

      yield* tx.query(
        `DELETE FROM stream_counters WHERE stream_id IN (${placeholders})`,
        streamIds,
      );
    }

    yield* tx.query("DELETE FROM events WHERE org_id=?", [orgId]);
    yield* tx.query("DELETE FROM actors WHERE org_id=?", [orgId]);
    yield* tx.query("DELETE FROM audit_events WHERE org_id=?", [orgId]);
    yield* tx.query("DELETE FROM organizations WHERE id=?", [orgId]);

    return {
      channelCount: channelRows.length,
      threadCount: threadRows.length,
      channelIds: channelRows.map((row) => row.id),
      threadIds: threadRows.map((row) => row.id),
      storageKeys: artifactRows.map((row) => row.storage_key),
    };
  });

const deleteOrgOp = (deps: OrgDeps) =>
  Effect.fn("orgs.delete")(function* (principal: Principal, orgId: string) {
    yield* deps.privacy.assertOrgActor(principal);

    if (principal.orgId !== orgId) {
      return yield* PermissionDeniedError.make({
        message: "can only delete the principal's own org",
      });
    }

    if (!principal.scopes.includes("org:admin")) {
      return yield* PermissionDeniedError.make({
        message: "missing org:admin",
        capability: "org:admin",
        resourceType: "org",
        resourceId: orgId,
      });
    }

    const deletedAt = yield* deps.clockId.nowIso;
    const deletedCounts = yield* deps.db.tx((tx) => deleteOrgRowsInTx(tx, orgId));

    // Delete blobs only after the SQL transaction commits so a rolled-back
    // org deletion never leaves live artifact rows pointing at missing blobs.
    yield* Effect.forEach(
      deletedCounts.storageKeys,
      (key) =>
        deps.storage
          .delete({ key })
          .pipe(
            Effect.catch((error) =>
              Effect.logWarning(`failed to delete artifact blob ${key}`, error.message),
            ),
          ),
      { concurrency: 1 },
    );

    yield* deps.bus.publish({
      type: "audit.logged",
      payload: {
        kind: "org.deleted",
        orgId,
        deletedByActorId: principal.actorId,
        deletedAt,
        channelCount: deletedCounts.channelCount,
        threadCount: deletedCounts.threadCount,
        channelIds: deletedCounts.channelIds,
        threadIds: deletedCounts.threadIds,
        artifactCount: deletedCounts.storageKeys.length,
      },
      orgId,
      streamId: null,
      streamSeq: null,
      createdAt: deletedAt,
    });
  });

const createActorOp = (deps: OrgDeps) =>
  Effect.fn("orgs.create_actor")(function* (
    orgId: string,
    actorType: ActorType,
    displayName: string,
  ) {
    if (orgId.length === 0) {
      return yield* ValidationFailedError.make({ message: "orgId is required" });
    }

    const decodedType = yield* Schema.decodeEffect(ActorTypeSchema)(actorType).pipe(
      Effect.mapError((cause) =>
        ValidationFailedError.make({ message: "invalid actorType", cause }),
      ),
    );

    if (displayName.length === 0) {
      return yield* ValidationFailedError.make({ message: "displayName is required" });
    }

    const orgRow = yield* deps.db.queryOne("SELECT 1 FROM organizations WHERE id=?", [orgId]);

    if (orgRow === null) {
      return yield* ResourceNotFoundError.make({ message: `org not found: ${orgId}` });
    }

    const actorId = yield* deps.clockId.nextId;
    const membershipId = yield* deps.clockId.nextId;
    const now = yield* deps.clockId.nowIso;

    const event = yield* deps.db.tx((tx) =>
      Effect.gen(function* () {
        yield* tx.query(
          "INSERT INTO actors(id,org_id,type,display_name,created_at) VALUES (?,?,?,?,?)",
          [actorId, orgId, decodedType, displayName, now],
        );
        yield* tx.query(
          "INSERT INTO memberships(id,org_id,actor_id,channel_id,role,metadata_json,created_at) VALUES (?,?,?,?,?,?,?)",
          [membershipId, orgId, actorId, null, "member", "{}", now],
        );

        return yield* deps.emitter.emit(tx, {
          orgId,
          eventType: "membership.updated",
          payload: { orgId, actorId, role: "member", scope: "org" },
        });
      }),
    );

    yield* deps.bus.publish(event);

    return actorId;
  });

const listMembersOp = (deps: OrgDeps) =>
  Effect.fn("orgs.list_members")(function* (principal: Principal) {
    yield* deps.privacy.assertOrgActor(principal);

    const rows = yield* deps.db.queryRows(
      `SELECT m.actor_id,a.type AS actor_type,a.display_name,m.role,m.created_at
       FROM memberships m
       INNER JOIN actors a ON a.id=m.actor_id
       WHERE m.org_id=? AND m.channel_id IS NULL
       ORDER BY m.created_at ASC`,
      [principal.orgId],
      OrgMemberRowSchema,
    );

    return rows.map((row): OrgMemberSummary => ({
      actorId: row.actor_id,
      actorType: row.actor_type,
      displayName: row.display_name,
      role: row.role,
      createdAt: row.created_at,
    }));
  });

const listActorSummariesOp = (deps: OrgDeps) =>
  Effect.fn("orgs.list_actor_summaries")(function* (principal: Principal) {
    yield* deps.privacy.assertOrgActor(principal);

    const rows = yield* deps.db.queryRows(
      "SELECT id,type,display_name,created_at FROM actors WHERE org_id=? ORDER BY created_at ASC",
      [principal.orgId],
      ActorSummaryRowSchema,
    );

    return rows.map((row): ActorSummary => ({
      actorId: row.id,
      actorType: row.type,
      displayName: row.display_name,
      createdAt: row.created_at,
    }));
  });

export type OrgApi = {
  readonly createOrg: (
    name: string,
  ) => Effect.Effect<string, ValidationFailedError | DatabaseError>;
  readonly deleteOrg: (
    principal: Principal,
    orgId: string,
  ) => Effect.Effect<
    void,
    PermissionDeniedError | ResourceNotFoundError | ValidationFailedError | DatabaseError
  >;
  readonly createActor: (
    orgId: string,
    actorType: ActorType,
    displayName: string,
  ) => Effect.Effect<string, ResourceNotFoundError | ValidationFailedError | DatabaseError>;
  readonly listMembers: (
    principal: Principal,
  ) => Effect.Effect<
    OrgMemberSummary[],
    PermissionDeniedError | ValidationFailedError | DatabaseError
  >;
  readonly listActorSummaries: (
    principal: Principal,
  ) => Effect.Effect<
    ActorSummary[],
    PermissionDeniedError | ValidationFailedError | DatabaseError
  >;
};

export class OrgService extends Context.Service<OrgService, OrgApi>()(
  "message-layer/core/orgs/OrgService",
) {
  static readonly make = Effect.gen(function* () {
    const db = yield* DatabaseService;
    const clockId = yield* RuntimeClockId;
    const bus = yield* EventBusService;
    const emitter = yield* EventEmitterService;
    const storage = yield* BlobStorageService;
    const privacy = yield* PrivacyService;
    const deps = { db, clockId, bus, emitter, storage, privacy };

    return {
      createOrg: createOrgOp(deps),
      deleteOrg: deleteOrgOp(deps),
      createActor: createActorOp(deps),
      listMembers: listMembersOp(deps),
      listActorSummaries: listActorSummariesOp(deps),
    };
  });

  static readonly layer: Layer.Layer<
    OrgService,
    never,
    | DatabaseService
    | RuntimeClockId
    | EventBusService
    | EventEmitterService
    | BlobStorageService
    | PrivacyService
  > = Layer.effect(this, this.make);
}
