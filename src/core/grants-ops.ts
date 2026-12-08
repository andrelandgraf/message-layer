import { Effect, Schema } from "effect";
import type { RuntimeClockIdApi } from "./clock-id.js";
import type { DatabaseApi, SqlTransaction } from "./db.js";
import { PermissionDeniedError, ResourceNotFoundError, ValidationFailedError } from "./errors.js";
import type { EventBusApi, EventEmitterApi } from "./events.js";
import type { PrivacyApi } from "./privacy.js";
import type { JsonObject, Principal } from "./schemas.js";
import type { DomainEvent, EffectiveGrantRecord } from "./types.js";
import { normalizeGrantLimits, parseJsonRecord, stableJson } from "./utils.js";

const ConsumedGrantRowSchema = Schema.Struct({
  id: Schema.String,
  max_uses: Schema.NullOr(Schema.Finite),
  uses_count: Schema.Finite,
});

const IdRowSchema = Schema.Struct({
  id: Schema.String,
});

const OrgIdRowSchema = Schema.Struct({
  org_id: Schema.String,
});

const EffectiveGrantRowSchema = Schema.Struct({
  id: Schema.String,
  actor_id: Schema.String,
  resource_type: Schema.String,
  resource_id: Schema.NullOr(Schema.String),
  capability: Schema.String,
  expires_at: Schema.NullOr(Schema.String),
  constraints_json: Schema.String,
  max_uses: Schema.NullOr(Schema.Finite),
  uses_count: Schema.Finite,
  created_at: Schema.String,
  created_by_actor_id: Schema.String,
});

export type GrantDeps = {
  readonly db: DatabaseApi;
  readonly clockId: RuntimeClockIdApi;
  readonly bus: EventBusApi;
  readonly emitter: EventEmitterApi;
  readonly privacy: PrivacyApi;
};

export type GrantLookupInput = {
  readonly principal: Principal;
  readonly capability: string;
  readonly resourceType: string;
  readonly resourceId: string | null;
};

export type ConsumeGrantResult = {
  readonly consumed: boolean;
  readonly grantId: string | null;
  readonly viaScope: boolean;
  readonly events: readonly DomainEvent[];
};

export type InsertGrantTxInput = {
  readonly grantId: string;
  readonly orgId: string;
  readonly actorId: string;
  readonly resourceType: string;
  readonly resourceId: string | null;
  readonly capability: string;
  readonly expiresAt: string | null;
  readonly constraints: JsonObject;
  readonly maxUses: number | null;
  readonly createdByActorId: string;
  readonly createdAt: string;
};

export type CreateGrantInput = {
  readonly principal: Principal;
  readonly actorId: string;
  readonly resourceType: string;
  readonly resourceId: string | null;
  readonly capability: string;
  readonly expiresAt?: string | null;
  readonly constraints?: JsonObject;
  readonly maxUses?: number | null;
};

export const insertGrantInTxOp = (emitter: EventEmitterApi) =>
  Effect.fn("grants.insert_in_tx")(function* (tx: SqlTransaction, params: InsertGrantTxInput) {
    yield* tx.query(
      "INSERT INTO grants(id,org_id,actor_id,resource_type,resource_id,capability,expires_at,constraints_json,max_uses,uses_count,active,created_by_actor_id,created_at) VALUES (?,?,?,?,?,?,?,?,?,0,1,?,?)",
      [
        params.grantId,
        params.orgId,
        params.actorId,
        params.resourceType,
        params.resourceId,
        params.capability,
        params.expiresAt,
        stableJson(params.constraints),
        params.maxUses,
        params.createdByActorId,
        params.createdAt,
      ],
    );

    return yield* emitter.emit(tx, {
      orgId: params.orgId,
      eventType: "grant.created",
      payload: {
        orgId: params.orgId,
        grantId: params.grantId,
        actorId: params.actorId,
        resourceType: params.resourceType,
        resourceId: params.resourceId,
        capability: params.capability,
        expiresAt: params.expiresAt,
        maxUses: params.maxUses,
        createdByActorId: params.createdByActorId,
      },
    });
  });

export const hasGrantOp = (deps: GrantDeps) =>
  Effect.fn("grants.has_grant")(function* (input: GrantLookupInput) {
    if (input.principal.scopes.includes(input.capability)) {
      return true;
    }

    const now = yield* deps.clockId.nowIso;

    const row = yield* deps.db.queryOne(
      `SELECT 1 FROM grants
       WHERE org_id=? AND actor_id=? AND capability=? AND resource_type=? AND active=1
         AND (resource_id IS NULL OR resource_id=?)
         AND (expires_at IS NULL OR expires_at>?)
         AND (max_uses IS NULL OR uses_count < max_uses)
       LIMIT 1`,
      [
        input.principal.orgId,
        input.principal.actorId,
        input.capability,
        input.resourceType,
        input.resourceId,
        now,
      ],
    );

    return row !== null;
  });

export const consumeGrantInTxOp = (deps: GrantDeps) =>
  Effect.fn("grants.consume_in_tx")(function* (tx: SqlTransaction, input: GrantLookupInput) {
    if (input.principal.scopes.includes(input.capability)) {
      return { consumed: true, grantId: null, viaScope: true, events: [] } satisfies ConsumeGrantResult;
    }

    const now = yield* deps.clockId.nowIso;

    const updated = yield* tx.queryRows(
      `UPDATE grants
         SET uses_count = uses_count + 1
       WHERE id = (
         SELECT id FROM grants
          WHERE org_id=? AND actor_id=? AND capability=? AND resource_type=? AND active=1
            AND (resource_id IS NULL OR resource_id=?)
            AND (expires_at IS NULL OR expires_at>?)
            AND (max_uses IS NULL OR uses_count < max_uses)
          ORDER BY created_at ASC
          LIMIT 1
       )
       RETURNING id, max_uses, uses_count`,
      [
        input.principal.orgId,
        input.principal.actorId,
        input.capability,
        input.resourceType,
        input.resourceId,
        now,
      ],
      ConsumedGrantRowSchema,
    );

    const row = updated.at(0);

    if (row === undefined) {
      return { consumed: false, grantId: null, viaScope: false, events: [] } satisfies ConsumeGrantResult;
    }

    const events: DomainEvent[] = [];

    if (row.max_uses !== null && row.uses_count >= row.max_uses) {
      yield* tx.query("UPDATE grants SET active=0, revoked_at=?, revocation_reason=? WHERE id=?", [
        now,
        "max_uses exhausted",
        row.id,
      ]);

      const revokedEvent = yield* deps.emitter.emit(tx, {
        orgId: input.principal.orgId,
        eventType: "grant.revoked",
        payload: {
          orgId: input.principal.orgId,
          grantId: row.id,
          reason: "max_uses exhausted",
          autoRevoked: true,
        },
      });

      events.push(revokedEvent);
    }

    return { consumed: true, grantId: row.id, viaScope: false, events } satisfies ConsumeGrantResult;
  });

export const requireGrantCreateOp = (deps: GrantDeps) => {
  const hasGrant = hasGrantOp(deps);

  return Effect.fn("grants.require_grant_create")(function* (principal: Principal) {
    const allowed = yield* hasGrant({
      principal,
      capability: "grant:create",
      resourceType: "org",
      resourceId: principal.orgId,
    });

    if (!allowed) {
      return yield* PermissionDeniedError.make({
        message: "missing grant:create",
        capability: "grant:create",
        resourceType: "org",
        resourceId: principal.orgId,
      });
    }
  });
};

export const createGrantOp = (deps: GrantDeps) => {
  const requireGrantCreate = requireGrantCreateOp(deps);
  const insertGrant = insertGrantInTxOp(deps.emitter);

  return Effect.fn("grants.create")(function* (input: CreateGrantInput) {
    yield* deps.privacy.assertOrgActor(input.principal);
    yield* requireGrantCreate(input.principal);

    if (
      input.actorId.length === 0 ||
      input.resourceType.length === 0 ||
      input.capability.length === 0
    ) {
      return yield* ValidationFailedError.make({
        message: "actorId, resourceType, capability required",
      });
    }

    const grantee = yield* deps.db.queryOne("SELECT 1 FROM actors WHERE id=? AND org_id=?", [
      input.actorId,
      input.principal.orgId,
    ]);

    if (grantee === null) {
      return yield* PermissionDeniedError.make({
        message: "grantee actor is not in principal org",
      });
    }

    const limits = yield* normalizeGrantLimits({
      expiresAt: input.expiresAt ?? null,
      maxUses: input.maxUses ?? null,
    });

    const grantId = yield* deps.clockId.nextId;
    const createdAt = yield* deps.clockId.nowIso;

    const event = yield* deps.db.tx((tx) =>
      insertGrant(tx, {
        grantId,
        orgId: input.principal.orgId,
        actorId: input.actorId,
        resourceType: input.resourceType,
        resourceId: input.resourceId,
        capability: input.capability,
        expiresAt: limits.normalizedExpiresAt,
        constraints: input.constraints ?? {},
        maxUses: limits.maxUses,
        createdByActorId: input.principal.actorId,
        createdAt,
      }),
    );

    yield* deps.bus.publish(event);

    return grantId;
  });
};

const assertActorInPrincipalOrg = (deps: GrantDeps, principal: Principal, actorId: string) =>
  Effect.gen(function* () {
    if (actorId.length === 0) {
      return yield* ValidationFailedError.make({ message: "actorId is required" });
    }

    const targetActor = yield* deps.db.queryRowOne(
      "SELECT org_id FROM actors WHERE id=?",
      [actorId],
      OrgIdRowSchema,
    );

    if (targetActor === null) {
      return yield* ResourceNotFoundError.make({ message: `actor not found: ${actorId}` });
    }

    if (targetActor.org_id !== principal.orgId) {
      return yield* PermissionDeniedError.make({ message: "actor is not in principal org" });
    }
  });

export const revokeGrantOp = (deps: GrantDeps) => {
  const requireGrantCreate = requireGrantCreateOp(deps);

  return Effect.fn("grants.revoke")(function* (
    principal: Principal,
    grantId: string,
    reason?: string,
  ) {
    yield* deps.privacy.assertOrgActor(principal);
    yield* requireGrantCreate(principal);

    const existing = yield* deps.db.queryRowOne(
      "SELECT id FROM grants WHERE id=? AND org_id=?",
      [grantId, principal.orgId],
      IdRowSchema,
    );

    if (existing === null) {
      return yield* ResourceNotFoundError.make({ message: `grant not found: ${grantId}` });
    }

    const now = yield* deps.clockId.nowIso;

    const event = yield* deps.db.tx((tx) =>
      Effect.gen(function* () {
        yield* tx.query(
          "UPDATE grants SET active=0, revoked_at=?, revoked_by_actor_id=?, revocation_reason=? WHERE id=? AND org_id=?",
          [now, principal.actorId, reason ?? "", grantId, principal.orgId],
        );

        return yield* deps.emitter.emit(tx, {
          orgId: principal.orgId,
          eventType: "grant.revoked",
          payload: {
            orgId: principal.orgId,
            grantId,
            revokedByActorId: principal.actorId,
            reason: reason ?? "",
          },
        });
      }),
    );

    yield* deps.bus.publish(event);
  });
};

export const revokeAllGrantsForActorOp = (deps: GrantDeps) => {
  const requireGrantCreate = requireGrantCreateOp(deps);

  return Effect.fn("grants.revoke_all_for_actor")(function* (
    principal: Principal,
    actorId: string,
    reason?: string,
  ) {
    yield* deps.privacy.assertOrgActor(principal);
    yield* requireGrantCreate(principal);
    yield* assertActorInPrincipalOrg(deps, principal, actorId);

    const activeRows = yield* deps.db.queryRows(
      "SELECT id FROM grants WHERE org_id=? AND actor_id=? AND active=1",
      [principal.orgId, actorId],
      IdRowSchema,
    );

    const ids = activeRows.map((row) => row.id);

    if (ids.length === 0) {
      return { revokedGrantIds: [] };
    }

    const now = yield* deps.clockId.nowIso;

    const events = yield* deps.db.tx((tx) =>
      Effect.forEach(
        ids,
        (id) =>
          Effect.gen(function* () {
            yield* tx.query(
              "UPDATE grants SET active=0, revoked_at=?, revoked_by_actor_id=?, revocation_reason=? WHERE id=? AND org_id=?",
              [now, principal.actorId, reason ?? "", id, principal.orgId],
            );

            return yield* deps.emitter.emit(tx, {
              orgId: principal.orgId,
              eventType: "grant.revoked",
              payload: {
                orgId: principal.orgId,
                grantId: id,
                actorId,
                revokedByActorId: principal.actorId,
                reason: reason ?? "",
                bulk: true,
              },
            });
          }),
        { concurrency: 1 },
      ),
    );

    yield* deps.bus.publishAll(events);

    return { revokedGrantIds: ids };
  });
};

export const listActorEffectiveGrantsOp = (deps: GrantDeps) => {
  const requireGrantCreate = requireGrantCreateOp(deps);

  return Effect.fn("grants.list_effective")(function* (principal: Principal, actorId: string) {
    yield* deps.privacy.assertOrgActor(principal);
    yield* requireGrantCreate(principal);
    yield* assertActorInPrincipalOrg(deps, principal, actorId);

    const now = yield* deps.clockId.nowIso;

    const rows = yield* deps.db.queryRows(
      `SELECT id,actor_id,resource_type,resource_id,capability,expires_at,constraints_json,max_uses,uses_count,created_at,created_by_actor_id
         FROM grants
        WHERE org_id=? AND actor_id=? AND active=1
          AND (expires_at IS NULL OR expires_at>?)
          AND (max_uses IS NULL OR uses_count < max_uses)
        ORDER BY capability ASC, created_at DESC`,
      [principal.orgId, actorId, now],
      EffectiveGrantRowSchema,
    );

    return rows.map((row): EffectiveGrantRecord => ({
      grantId: row.id,
      actorId: row.actor_id,
      resourceType: row.resource_type,
      resourceId: row.resource_id,
      capability: row.capability,
      expiresAt: row.expires_at,
      maxUses: row.max_uses,
      usesCount: row.uses_count,
      remainingUses: row.max_uses === null ? null : Math.max(0, row.max_uses - row.uses_count),
      constraints: parseJsonRecord(row.constraints_json),
      createdAt: row.created_at,
      createdByActorId: row.created_by_actor_id,
    }));
  });
};
