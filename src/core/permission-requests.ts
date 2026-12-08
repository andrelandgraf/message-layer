import { Context, Effect, Layer, Schema } from "effect";
import { RuntimeClockId } from "./clock-id.js";
import { DatabaseService } from "./db.js";
import type { DatabaseError } from "./errors.js";
import { PermissionDeniedError, ResourceNotFoundError, ValidationFailedError } from "./errors.js";
import { EventBusService, EventEmitterService } from "./events.js";
import { GrantService } from "./grants.js";
import {
  FullRequestRowSchema,
  resolveCommandRegisterRequest,
  resolveStandardRequest,
} from "./permission-requests-resolve.js";
import type { RequestDeps, ResolvePermissionRequestResult } from "./permission-requests-resolve.js";
import { PrivacyService } from "./privacy.js";
import type { Principal } from "./schemas.js";
import type {
  ApprovalOptions,
  OpenPermissionRequestRecord,
  PermissionRequestContext,
  PermissionRequestRecord,
} from "./types.js";
import { parseJsonRecord, stableJson } from "./utils.js";

export type { ResolvePermissionRequestResult } from "./permission-requests-resolve.js";

const OpenRequestRowSchema = Schema.Struct({
  id: Schema.String,
  actor_id: Schema.String,
  action: Schema.String,
  resource_type: Schema.String,
  resource_id: Schema.NullOr(Schema.String),
  request_context_json: Schema.String,
  created_at: Schema.String,
});

export type CreatePermissionRequestInput = {
  readonly principal: Principal;
  readonly action: string;
  readonly resourceType: string;
  readonly resourceId: string | null;
  readonly context?: PermissionRequestContext;
};

export type ResolvePermissionRequestInput = {
  readonly principal: Principal;
  readonly requestId: string;
  readonly approve: boolean;
  readonly options?: ApprovalOptions;
};

const createRequestOp = (deps: RequestDeps) =>
  Effect.fn("permission_requests.create")(function* (input: CreatePermissionRequestInput) {
    yield* deps.privacy.assertOrgActor(input.principal);

    if (input.action.length === 0 || input.resourceType.length === 0) {
      return yield* ValidationFailedError.make({
        message: "action and resourceType required",
      });
    }

    const requestId = yield* deps.clockId.nextId;
    const now = yield* deps.clockId.nowIso;
    const context = input.context ?? {};

    const event = yield* deps.db.tx((tx) =>
      Effect.gen(function* () {
        yield* tx.query(
          "INSERT INTO permission_requests(id,org_id,actor_id,action,resource_type,resource_id,status,request_context_json,created_at) VALUES (?,?,?,?,?,?,?,?,?)",
          [
            requestId,
            input.principal.orgId,
            input.principal.actorId,
            input.action,
            input.resourceType,
            input.resourceId,
            "open",
            stableJson(context),
            now,
          ],
        );

        return yield* deps.emitter.emit(tx, {
          orgId: input.principal.orgId,
          eventType: "permission_request.created",
          payload: {
            orgId: input.principal.orgId,
            requestId,
            actorId: input.principal.actorId,
            action: input.action,
            resourceType: input.resourceType,
            resourceId: input.resourceId,
            context,
          },
        });
      }),
    );

    yield* deps.bus.publish(event);

    return requestId;
  });

const resolveRequestOp = (deps: RequestDeps) =>
  Effect.fn("permission_requests.resolve")(function* (input: ResolvePermissionRequestInput) {
    yield* deps.privacy.assertOrgActor(input.principal);
    yield* deps.grants.requireGrantCreate(input.principal);

    const req = yield* deps.db.queryRowOne(
      "SELECT id,actor_id,action,resource_type,resource_id,status,request_context_json,created_at,resolved_at,grant_id FROM permission_requests WHERE id=? AND org_id=?",
      [input.requestId, input.principal.orgId],
      FullRequestRowSchema,
    );

    if (req === null) {
      return yield* ResourceNotFoundError.make({
        message: `permission request not found: ${input.requestId}`,
      });
    }

    if (req.status !== "open") {
      return yield* ValidationFailedError.make({ message: "request not open" });
    }

    const options = input.options ?? {};
    const notes = options.notes ?? "";

    if (req.action === "command:register") {
      return yield* resolveCommandRegisterRequest(deps, {
        principal: input.principal,
        requestId: input.requestId,
        approve: input.approve,
        notes,
        context: parseJsonRecord(req.request_context_json),
      });
    }

    return yield* resolveStandardRequest(deps, {
      principal: input.principal,
      requestId: input.requestId,
      approve: input.approve,
      notes,
      options,
      req,
    });
  });

const listOpenRequestsOp = (deps: RequestDeps) =>
  Effect.fn("permission_requests.list_open")(function* (principal: Principal, actorId?: string) {
    yield* deps.privacy.assertOrgActor(principal);

    const canInspectAll = yield* deps.grants.hasGrant({
      principal,
      capability: "grant:create",
      resourceType: "org",
      resourceId: principal.orgId,
    });

    if (!canInspectAll && actorId !== undefined && actorId.length > 0 && actorId !== principal.actorId) {
      return yield* PermissionDeniedError.make({
        message: "cannot list permission requests for another actor",
        capability: "grant:create",
        resourceType: "org",
        resourceId: principal.orgId,
      });
    }

    const targetActorId = canInspectAll ? actorId : principal.actorId;

    const rows =
      targetActorId !== undefined && targetActorId.length > 0
        ? yield* deps.db.queryRows(
            "SELECT id,actor_id,action,resource_type,resource_id,request_context_json,created_at FROM permission_requests WHERE org_id=? AND actor_id=? AND status='open' ORDER BY created_at ASC",
            [principal.orgId, targetActorId],
            OpenRequestRowSchema,
          )
        : yield* deps.db.queryRows(
            "SELECT id,actor_id,action,resource_type,resource_id,request_context_json,created_at FROM permission_requests WHERE org_id=? AND status='open' ORDER BY created_at ASC",
            [principal.orgId],
            OpenRequestRowSchema,
          );

    return rows.map((row): OpenPermissionRequestRecord => ({
      requestId: row.id,
      actorId: row.actor_id,
      action: row.action,
      resourceType: row.resource_type,
      resourceId: row.resource_id,
      context: parseJsonRecord(row.request_context_json),
      createdAt: row.created_at,
    }));
  });

const getRequestOp = (deps: RequestDeps) =>
  Effect.fn("permission_requests.get")(function* (principal: Principal, requestId: string) {
    yield* deps.privacy.assertOrgActor(principal);

    const row = yield* deps.db.queryRowOne(
      `SELECT id,actor_id,action,resource_type,resource_id,status,request_context_json,created_at,resolved_at,grant_id
       FROM permission_requests
       WHERE org_id=? AND id=?`,
      [principal.orgId, requestId],
      FullRequestRowSchema,
    );

    if (row === null) {
      return null;
    }

    if (row.actor_id !== principal.actorId) {
      const canInspectAll = yield* deps.grants.hasGrant({
        principal,
        capability: "grant:create",
        resourceType: "org",
        resourceId: principal.orgId,
      });

      if (!canInspectAll) {
        return yield* PermissionDeniedError.make({
          message: "cannot read another actor's permission request",
          capability: "grant:create",
          resourceType: "org",
          resourceId: principal.orgId,
        });
      }
    }

    return {
      requestId: row.id,
      actorId: row.actor_id,
      action: row.action,
      resourceType: row.resource_type,
      resourceId: row.resource_id,
      status: row.status,
      context: parseJsonRecord(row.request_context_json),
      createdAt: row.created_at,
      resolvedAt: row.resolved_at,
      grantId: row.grant_id,
    } satisfies PermissionRequestRecord;
  });

export type PermissionRequestApi = {
  readonly createPermissionRequest: (
    input: CreatePermissionRequestInput,
  ) => Effect.Effect<string, PermissionDeniedError | ValidationFailedError | DatabaseError>;
  readonly resolvePermissionRequest: (
    input: ResolvePermissionRequestInput,
  ) => Effect.Effect<
    ResolvePermissionRequestResult,
    PermissionDeniedError | ResourceNotFoundError | ValidationFailedError | DatabaseError
  >;
  readonly listOpenPermissionRequests: (
    principal: Principal,
    actorId?: string,
  ) => Effect.Effect<
    OpenPermissionRequestRecord[],
    PermissionDeniedError | ValidationFailedError | DatabaseError
  >;
  readonly getPermissionRequest: (
    principal: Principal,
    requestId: string,
  ) => Effect.Effect<
    PermissionRequestRecord | null,
    PermissionDeniedError | ValidationFailedError | DatabaseError
  >;
};

export class PermissionRequestService extends Context.Service<
  PermissionRequestService,
  PermissionRequestApi
>()("message-layer/core/permission-requests/PermissionRequestService") {
  static readonly make = Effect.gen(function* () {
    const db = yield* DatabaseService;
    const clockId = yield* RuntimeClockId;
    const bus = yield* EventBusService;
    const emitter = yield* EventEmitterService;
    const privacy = yield* PrivacyService;
    const grants = yield* GrantService;
    const deps = { db, clockId, bus, emitter, privacy, grants };

    return {
      createPermissionRequest: createRequestOp(deps),
      resolvePermissionRequest: resolveRequestOp(deps),
      listOpenPermissionRequests: listOpenRequestsOp(deps),
      getPermissionRequest: getRequestOp(deps),
    };
  });

  static readonly layer: Layer.Layer<
    PermissionRequestService,
    never,
    | DatabaseService
    | RuntimeClockId
    | EventBusService
    | EventEmitterService
    | PrivacyService
    | GrantService
  > = Layer.effect(this, this.make);
}
