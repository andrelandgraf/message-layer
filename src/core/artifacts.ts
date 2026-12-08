import { Context, Effect, Layer } from "effect";
import { deriveStorageKey } from "../storage.js";
import {
  ArtifactRowSchema,
  loadArtifactRow,
  mapArtifactRow,
  validateRegisterInput,
} from "./artifacts-helpers.js";
import { RuntimeClockId } from "./clock-id.js";
import type { RuntimeClockIdApi } from "./clock-id.js";
import { DatabaseService } from "./db.js";
import type { DatabaseApi } from "./db.js";
import type { DatabaseError, StorageError, ValidationFailedError } from "./errors.js";
import { PermissionDeniedError, ResourceNotFoundError } from "./errors.js";
import { EventBusService, EventEmitterService } from "./events.js";
import type { EventBusApi, EventEmitterApi } from "./events.js";
import { GrantService } from "./grants.js";
import type { GrantApi } from "./grants.js";
import { PrivacyService, decodeStreamType } from "./privacy.js";
import type { PrivacyApi } from "./privacy.js";
import type { Principal, StreamType } from "./schemas.js";
import { BlobStorageService } from "./storage.js";
import type { BlobStorageApi } from "./storage.js";
import type { ArtifactContent, ArtifactRecord, RegisterArtifactInput } from "./types.js";

type ArtifactDeps = {
  readonly db: DatabaseApi;
  readonly clockId: RuntimeClockIdApi;
  readonly bus: EventBusApi;
  readonly emitter: EventEmitterApi;
  readonly storage: BlobStorageApi;
  readonly privacy: PrivacyApi;
  readonly grants: GrantApi;
};

const persistArtifactInTx = (
  deps: ArtifactDeps,
  params: {
    readonly principal: Principal;
    readonly input: RegisterArtifactInput;
    readonly streamType: StreamType;
    readonly computedSha: string;
    readonly artifactId: string;
    readonly storageKey: string;
    readonly createdAt: string;
    readonly size: number;
  },
) =>
  deps.db.tx((tx) =>
    Effect.gen(function* () {
      const first = yield* deps.grants.consumeGrantInTx(tx, {
        principal: params.principal,
        capability: "artifact:register",
        resourceType: params.streamType,
        resourceId: params.input.streamId,
      });

      const consume = first.consumed
        ? first
        : yield* deps.grants.consumeGrantInTx(tx, {
            principal: params.principal,
            capability: "message:append",
            resourceType: params.streamType,
            resourceId: params.input.streamId,
          });

      if (!consume.consumed) {
        return yield* PermissionDeniedError.make({
          message: "missing artifact:register",
          capability: "artifact:register",
          resourceType: params.streamType,
          resourceId: params.input.streamId,
        });
      }

      yield* tx.query(
        `INSERT INTO artifacts(
           id,org_id,stream_id,stream_type,storage_kind,storage_key,
           filename,content_type,size,sha256,created_by_actor_id,created_at,deleted
         ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,0)`,
        [
          params.artifactId,
          params.principal.orgId,
          params.input.streamId,
          params.streamType,
          deps.storage.kind,
          params.storageKey,
          params.input.filename,
          params.input.contentType,
          params.size,
          params.computedSha,
          params.principal.actorId,
          params.createdAt,
        ],
      );

      const registered = yield* deps.emitter.emit(tx, {
        orgId: params.principal.orgId,
        streamId: params.input.streamId,
        eventType: "artifact.registered",
        payload: {
          orgId: params.principal.orgId,
          artifactId: params.artifactId,
          streamId: params.input.streamId,
          streamType: params.streamType,
          filename: params.input.filename,
          contentType: params.input.contentType,
          size: params.size,
          sha256: params.computedSha,
          createdByActorId: params.principal.actorId,
        },
      });

      return [...consume.events, registered];
    }),
  );

const registerArtifactOp = (deps: ArtifactDeps) =>
  Effect.fn("artifacts.register")(function* (principal: Principal, input: RegisterArtifactInput) {
    yield* deps.privacy.assertOrgActor(principal);

    const validated = yield* validateRegisterInput(input, deps.storage.maxArtifactBytes);

    yield* deps.privacy.assertStreamReadable(principal, input.streamId, validated.streamType);

    const hasRegister = yield* deps.grants.hasGrant({
      principal,
      capability: "artifact:register",
      resourceType: validated.streamType,
      resourceId: input.streamId,
    });

    const hasAppend = yield* deps.grants.hasGrant({
      principal,
      capability: "message:append",
      resourceType: validated.streamType,
      resourceId: input.streamId,
    });

    if (!hasRegister && !hasAppend) {
      return yield* PermissionDeniedError.make({
        message: "missing artifact:register",
        capability: "artifact:register",
        resourceType: validated.streamType,
        resourceId: input.streamId,
      });
    }

    const artifactId = yield* deps.clockId.nextId;
    const storageKey = deriveStorageKey(principal.orgId, artifactId);
    const createdAt = yield* deps.clockId.nowIso;
    const size = input.content.byteLength;

    yield* deps.storage.put({
      key: storageKey,
      content: input.content,
      contentType: input.contentType,
    });

    const events = yield* persistArtifactInTx(deps, {
      principal,
      input,
      streamType: validated.streamType,
      computedSha: validated.computedSha,
      artifactId,
      storageKey,
      createdAt,
      size,
    }).pipe(
      Effect.onError(() =>
        deps.storage
          .delete({ key: storageKey })
          .pipe(
            Effect.catch((error) =>
              Effect.logWarning(
                `failed to clean up artifact blob ${storageKey}`,
                error.message,
              ),
            ),
          ),
      ),
    );

    yield* deps.bus.publishAll(events);

    return {
      id: artifactId,
      orgId: principal.orgId,
      streamId: input.streamId,
      streamType: validated.streamType,
      filename: input.filename,
      contentType: input.contentType,
      size,
      sha256: validated.computedSha,
      storageKind: deps.storage.kind,
      createdByActorId: principal.actorId,
      createdAt,
      deleted: false,
      deletedAt: null,
      deletedByActorId: null,
    } satisfies ArtifactRecord;
  });

const getArtifactMetadataOp = (deps: ArtifactDeps) =>
  Effect.fn("artifacts.get_metadata")(function* (principal: Principal, artifactId: string) {
    yield* deps.privacy.assertOrgActor(principal);

    const row = yield* loadArtifactRow(deps.db, principal.orgId, artifactId);

    yield* deps.privacy.assertStreamReadable(principal, row.streamId, row.streamType);

    return row;
  });

const downloadArtifactOp = (deps: ArtifactDeps) =>
  Effect.fn("artifacts.download")(function* (principal: Principal, artifactId: string) {
    yield* deps.privacy.assertOrgActor(principal);

    const row = yield* loadArtifactRow(deps.db, principal.orgId, artifactId);

    yield* deps.privacy.assertStreamReadable(principal, row.streamId, row.streamType);

    if (row.deleted) {
      return yield* ResourceNotFoundError.make({ message: `artifact deleted: ${artifactId}` });
    }

    const blob = yield* deps.storage.get({ key: deriveStorageKey(row.orgId, row.id) });

    if (blob === null) {
      return yield* ResourceNotFoundError.make({
        message: `artifact content missing: ${artifactId}`,
      });
    }

    return { metadata: row, content: blob.content } satisfies ArtifactContent;
  });

const listArtifactsOp = (deps: ArtifactDeps) =>
  Effect.fn("artifacts.list")(function* (
    principal: Principal,
    streamId: string,
    options: { readonly streamType?: StreamType; readonly includeDeleted?: boolean } = {},
  ) {
    yield* deps.privacy.assertOrgActor(principal);

    const streamType =
      options.streamType === undefined
        ? yield* deps.privacy.inferStreamType(streamId)
        : yield* decodeStreamType(options.streamType);

    yield* deps.privacy.assertStreamReadable(principal, streamId, streamType);

    const includeDeleted = options.includeDeleted === true;

    const rows = yield* deps.db.queryRows(
      `SELECT id,org_id,stream_id,stream_type,storage_kind,storage_key,filename,content_type,size,sha256,
              created_by_actor_id,created_at,deleted,deleted_at,deleted_by_actor_id
       FROM artifacts WHERE org_id=? AND stream_id=? ${includeDeleted ? "" : "AND deleted=0"}
       ORDER BY created_at ASC`,
      [principal.orgId, streamId],
      ArtifactRowSchema,
    );

    return rows.map((row) => mapArtifactRow(row));
  });

const deleteArtifactOp = (deps: ArtifactDeps) =>
  Effect.fn("artifacts.delete")(function* (
    principal: Principal,
    artifactId: string,
    reason?: string,
  ) {
    yield* deps.privacy.assertOrgActor(principal);

    const resolvedReason = reason ?? "";
    const row = yield* loadArtifactRow(deps.db, principal.orgId, artifactId);

    if (row.deleted) {
      return;
    }

    const hasAdmin = yield* deps.grants.hasGrant({
      principal,
      capability: "artifact:admin",
      resourceType: row.streamType,
      resourceId: row.streamId,
    });

    if (row.createdByActorId !== principal.actorId && !hasAdmin) {
      return yield* PermissionDeniedError.make({
        message: "missing artifact:admin",
        capability: "artifact:admin",
        resourceType: row.streamType,
        resourceId: row.streamId,
      });
    }

    const deletedAt = yield* deps.clockId.nowIso;

    const event = yield* deps.db.tx((tx) =>
      Effect.gen(function* () {
        yield* tx.query(
          "UPDATE artifacts SET deleted=1, deleted_at=?, deleted_by_actor_id=? WHERE id=? AND org_id=?",
          [deletedAt, principal.actorId, artifactId, principal.orgId],
        );

        return yield* deps.emitter.emit(tx, {
          orgId: principal.orgId,
          streamId: row.streamId,
          eventType: "artifact.deleted",
          payload: {
            orgId: principal.orgId,
            artifactId,
            streamId: row.streamId,
            streamType: row.streamType,
            deletedAt,
            deletedByActorId: principal.actorId,
            reason: resolvedReason,
          },
        });
      }),
    );

    yield* deps.bus.publish(event);
  });

export type ArtifactApi = {
  readonly registerArtifact: (
    principal: Principal,
    input: RegisterArtifactInput,
  ) => Effect.Effect<
    ArtifactRecord,
    PermissionDeniedError | ResourceNotFoundError | ValidationFailedError | DatabaseError | StorageError
  >;
  readonly getArtifactMetadata: (
    principal: Principal,
    artifactId: string,
  ) => Effect.Effect<
    ArtifactRecord,
    PermissionDeniedError | ResourceNotFoundError | ValidationFailedError | DatabaseError
  >;
  readonly downloadArtifact: (
    principal: Principal,
    artifactId: string,
  ) => Effect.Effect<
    ArtifactContent,
    PermissionDeniedError | ResourceNotFoundError | ValidationFailedError | DatabaseError | StorageError
  >;
  readonly listArtifacts: (
    principal: Principal,
    streamId: string,
    options?: { readonly streamType?: StreamType; readonly includeDeleted?: boolean },
  ) => Effect.Effect<
    ArtifactRecord[],
    PermissionDeniedError | ResourceNotFoundError | ValidationFailedError | DatabaseError
  >;
  readonly deleteArtifact: (
    principal: Principal,
    artifactId: string,
    reason?: string,
  ) => Effect.Effect<
    void,
    PermissionDeniedError | ResourceNotFoundError | ValidationFailedError | DatabaseError
  >;
};

export class ArtifactService extends Context.Service<ArtifactService, ArtifactApi>()(
  "message-layer/core/artifacts/ArtifactService",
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
      registerArtifact: registerArtifactOp(deps),
      getArtifactMetadata: getArtifactMetadataOp(deps),
      downloadArtifact: downloadArtifactOp(deps),
      listArtifacts: listArtifactsOp(deps),
      deleteArtifact: deleteArtifactOp(deps),
    };
  });

  static readonly layer: Layer.Layer<
    ArtifactService,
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
