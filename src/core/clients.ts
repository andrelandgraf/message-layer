import { Context, Effect, Layer } from "effect";
import { RuntimeClockId } from "./clock-id.js";
import type { RuntimeClockIdApi } from "./clock-id.js";
import { DatabaseService } from "./db.js";
import type { DatabaseApi } from "./db.js";
import type { DatabaseError, ResourceNotFoundError } from "./errors.js";
import { PermissionDeniedError, ValidationFailedError } from "./errors.js";
import { EventBusService, EventEmitterService } from "./events.js";
import type { EventBusApi, EventEmitterApi } from "./events.js";
import { GrantService } from "./grants.js";
import type { GrantApi } from "./grants.js";
import { PrivacyService, decodeStreamType } from "./privacy.js";
import type { PrivacyApi } from "./privacy.js";
import type { JsonObject, Principal, StreamType } from "./schemas.js";
import type { DomainEvent } from "./types.js";
import { stableJson } from "./utils.js";

export type RecordMemoryPromotionInput = {
  readonly memoryId: string;
  readonly sourceStreamId: string;
  readonly sourceStreamType: StreamType;
  readonly summary?: string;
};

type ClientDeps = {
  readonly db: DatabaseApi;
  readonly clockId: RuntimeClockIdApi;
  readonly bus: EventBusApi;
  readonly emitter: EventEmitterApi;
  readonly privacy: PrivacyApi;
  readonly grants: GrantApi;
};

const registerClientOp = (deps: ClientDeps) =>
  Effect.fn("clients.register")(function* (
    principal: Principal,
    endpoint: string,
    metadata?: JsonObject,
  ) {
    yield* deps.privacy.assertOrgActor(principal);

    if (endpoint.length === 0) {
      return yield* ValidationFailedError.make({ message: "endpoint is required" });
    }

    const clientId = yield* deps.clockId.nextId;
    const now = yield* deps.clockId.nowIso;

    const event = yield* deps.db.tx((tx) =>
      Effect.gen(function* () {
        yield* tx.query(
          "INSERT INTO clients(id,org_id,actor_id,endpoint,metadata_json,created_at) VALUES (?,?,?,?,?,?)",
          [clientId, principal.orgId, principal.actorId, endpoint, stableJson(metadata ?? {}), now],
        );

        return yield* deps.emitter.emit(tx, {
          orgId: principal.orgId,
          eventType: "client.registered",
          payload: {
            orgId: principal.orgId,
            clientId,
            actorId: principal.actorId,
            endpoint,
          },
        });
      }),
    );

    yield* deps.bus.publish(event);

    return clientId;
  });

const recordMemoryPromotionOp = (deps: ClientDeps) =>
  Effect.fn("clients.record_memory_promotion")(function* (
    principal: Principal,
    input: RecordMemoryPromotionInput,
  ) {
    yield* deps.privacy.assertOrgActor(principal);

    if (input.memoryId.length === 0) {
      return yield* ValidationFailedError.make({ message: "memoryId is required" });
    }

    if (input.sourceStreamId.length === 0) {
      return yield* ValidationFailedError.make({ message: "sourceStreamId is required" });
    }

    const streamType = yield* decodeStreamType(input.sourceStreamType);

    yield* deps.privacy.assertStreamReadable(principal, input.sourceStreamId, streamType);

    const canPromote = yield* deps.grants.hasGrant({
      principal,
      capability: "memory:promote",
      resourceType: "org",
      resourceId: principal.orgId,
    });

    if (!canPromote) {
      return yield* PermissionDeniedError.make({
        message: "missing memory:promote",
        capability: "memory:promote",
        resourceType: "org",
        resourceId: principal.orgId,
      });
    }

    const promotedAt = yield* deps.clockId.nowIso;

    const event = yield* deps.db.tx((tx) =>
      deps.emitter.emit(tx, {
        orgId: principal.orgId,
        streamId: input.sourceStreamId,
        eventType: "memory.promoted",
        payload: {
          orgId: principal.orgId,
          memoryId: input.memoryId,
          sourceStreamId: input.sourceStreamId,
          sourceStreamType: streamType,
          promotedByActorId: principal.actorId,
          summary: input.summary ?? null,
          promotedAt,
        },
      }),
    );

    yield* deps.bus.publish(event);

    return event;
  });

export type ClientApi = {
  readonly registerClient: (
    principal: Principal,
    endpoint: string,
    metadata?: JsonObject,
  ) => Effect.Effect<string, PermissionDeniedError | ValidationFailedError | DatabaseError>;
  readonly recordMemoryPromotion: (
    principal: Principal,
    input: RecordMemoryPromotionInput,
  ) => Effect.Effect<
    DomainEvent,
    PermissionDeniedError | ResourceNotFoundError | ValidationFailedError | DatabaseError
  >;
};

export class ClientService extends Context.Service<ClientService, ClientApi>()(
  "message-layer/core/clients/ClientService",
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
      registerClient: registerClientOp(deps),
      recordMemoryPromotion: recordMemoryPromotionOp(deps),
    };
  });

  static readonly layer: Layer.Layer<
    ClientService,
    never,
    | DatabaseService
    | RuntimeClockId
    | EventBusService
    | EventEmitterService
    | PrivacyService
    | GrantService
  > = Layer.effect(this, this.make);
}
