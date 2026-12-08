import { Context, Effect, Layer } from "effect";
import { RuntimeClockId } from "./clock-id.js";
import { DatabaseService } from "./db.js";
import type { SqlTransaction } from "./db.js";
import type {
  DatabaseError,
  PermissionDeniedError,
  ResourceNotFoundError,
  ValidationFailedError,
} from "./errors.js";
import { EventBusService, EventEmitterService } from "./events.js";
import {
  consumeGrantInTxOp,
  createGrantOp,
  hasGrantOp,
  insertGrantInTxOp,
  listActorEffectiveGrantsOp,
  requireGrantCreateOp,
  revokeAllGrantsForActorOp,
  revokeGrantOp,
} from "./grants-ops.js";
import type {
  ConsumeGrantResult,
  CreateGrantInput,
  GrantLookupInput,
  InsertGrantTxInput,
} from "./grants-ops.js";
import { PrivacyService } from "./privacy.js";
import type { Principal } from "./schemas.js";
import type { DomainEvent, EffectiveGrantRecord } from "./types.js";

export type {
  ConsumeGrantResult,
  CreateGrantInput,
  GrantLookupInput,
  InsertGrantTxInput,
} from "./grants-ops.js";

export type GrantApi = {
  readonly hasGrant: (input: GrantLookupInput) => Effect.Effect<boolean, DatabaseError>;
  readonly requireGrantCreate: (
    principal: Principal,
  ) => Effect.Effect<void, PermissionDeniedError | DatabaseError>;
  readonly insertGrantInTx: (
    tx: SqlTransaction,
    params: InsertGrantTxInput,
  ) => Effect.Effect<DomainEvent, DatabaseError | ValidationFailedError>;
  readonly consumeGrantInTx: (
    tx: SqlTransaction,
    input: GrantLookupInput,
  ) => Effect.Effect<ConsumeGrantResult, DatabaseError | ValidationFailedError>;
  readonly createGrant: (
    input: CreateGrantInput,
  ) => Effect.Effect<string, PermissionDeniedError | ValidationFailedError | DatabaseError>;
  readonly revokeGrant: (
    principal: Principal,
    grantId: string,
    reason?: string,
  ) => Effect.Effect<
    void,
    PermissionDeniedError | ResourceNotFoundError | ValidationFailedError | DatabaseError
  >;
  readonly revokeAllGrantsForActor: (
    principal: Principal,
    actorId: string,
    reason?: string,
  ) => Effect.Effect<
    { readonly revokedGrantIds: string[] },
    PermissionDeniedError | ResourceNotFoundError | ValidationFailedError | DatabaseError
  >;
  readonly checkGrant: (
    orgId: string,
    actorId: string,
    capability: string,
  ) => Effect.Effect<boolean, DatabaseError>;
  readonly checkGrantForPrincipal: (
    principal: Principal,
    actorId: string,
    capability: string,
  ) => Effect.Effect<boolean, PermissionDeniedError | ValidationFailedError | DatabaseError>;
  readonly listActorEffectiveGrants: (
    principal: Principal,
    actorId: string,
  ) => Effect.Effect<
    EffectiveGrantRecord[],
    PermissionDeniedError | ResourceNotFoundError | ValidationFailedError | DatabaseError
  >;
};

export class GrantService extends Context.Service<GrantService, GrantApi>()(
  "message-layer/core/grants/GrantService",
) {
  static readonly make = Effect.gen(function* () {
    const db = yield* DatabaseService;
    const clockId = yield* RuntimeClockId;
    const bus = yield* EventBusService;
    const emitter = yield* EventEmitterService;
    const privacy = yield* PrivacyService;
    const deps = { db, clockId, bus, emitter, privacy };

    const requireGrantCreate = requireGrantCreateOp(deps);

    const checkGrant = Effect.fn("grants.check")(function* (
      orgId: string,
      actorId: string,
      capability: string,
    ) {
      const now = yield* clockId.nowIso;

      const row = yield* db.queryOne(
        `SELECT 1 FROM grants
         WHERE org_id=? AND actor_id=? AND capability=? AND active=1
           AND (expires_at IS NULL OR expires_at>?)
           AND (max_uses IS NULL OR uses_count < max_uses)
         LIMIT 1`,
        [orgId, actorId, capability, now],
      );

      return row !== null;
    });

    const checkGrantForPrincipal = Effect.fn("grants.check_for_principal")(function* (
      principal: Principal,
      actorId: string,
      capability: string,
    ) {
      yield* privacy.assertOrgActor(principal);

      if (actorId !== principal.actorId) {
        yield* requireGrantCreate(principal);
      }

      return yield* checkGrant(principal.orgId, actorId, capability);
    });

    return {
      hasGrant: hasGrantOp(deps),
      requireGrantCreate,
      insertGrantInTx: insertGrantInTxOp(emitter),
      consumeGrantInTx: consumeGrantInTxOp(deps),
      createGrant: createGrantOp(deps),
      revokeGrant: revokeGrantOp(deps),
      revokeAllGrantsForActor: revokeAllGrantsForActorOp(deps),
      checkGrant,
      checkGrantForPrincipal,
      listActorEffectiveGrants: listActorEffectiveGrantsOp(deps),
    };
  });

  static readonly layer: Layer.Layer<
    GrantService,
    never,
    DatabaseService | RuntimeClockId | EventBusService | EventEmitterService | PrivacyService
  > = Layer.effect(this, this.make);
}
