import { Context, Effect, Layer, Schema } from "effect";
import { DatabaseService } from "./db.js";
import type { DatabaseApi } from "./db.js";
import type { DatabaseError } from "./errors.js";
import { PermissionDeniedError, ResourceNotFoundError, ValidationFailedError } from "./errors.js";
import { PrincipalSchema, StreamTypeSchema, VisibilitySchema } from "./schemas.js";
import type { Principal, StreamType, Visibility } from "./schemas.js";
import type { StreamDescription } from "./types.js";

const ChannelRowSchema = Schema.Struct({
  id: Schema.String,
  org_id: Schema.String,
  visibility: VisibilitySchema,
  created_by_actor_id: Schema.String,
});

const ThreadRowSchema = Schema.Struct({
  id: Schema.String,
  org_id: Schema.String,
  channel_id: Schema.String,
  visibility: VisibilitySchema,
  parent_message_id: Schema.String,
  created_by_actor_id: Schema.String,
});

export type LoadedChannel = {
  readonly id: string;
  readonly orgId: string;
  readonly visibility: Visibility;
  readonly createdByActorId: string;
};

export type LoadedThread = {
  readonly id: string;
  readonly orgId: string;
  readonly channelId: string;
  readonly visibility: Visibility;
  readonly parentMessageId: string;
  readonly createdByActorId: string;
};

export type ResolvedStreamChannel = {
  readonly orgId: string;
  readonly channelId: string;
  readonly visibility: Visibility;
  readonly parentVisibility?: Visibility;
};

const parsePrincipal = (principal: Principal): Effect.Effect<Principal, ValidationFailedError> =>
  Schema.decodeEffect(PrincipalSchema)(principal).pipe(
    Effect.mapBoth({
      onSuccess: (decoded) => ({
        actorId: decoded.actorId,
        orgId: decoded.orgId,
        scopes: [...decoded.scopes],
        provider: decoded.provider,
      }),
      onFailure: (cause) =>
        ValidationFailedError.make({ message: `invalid principal: ${String(cause)}`, cause }),
    }),
  );

export const decodeStreamType = (
  streamType: StreamType,
): Effect.Effect<StreamType, ValidationFailedError> =>
  Schema.decodeEffect(StreamTypeSchema)(streamType).pipe(
    Effect.mapError((cause) =>
      ValidationFailedError.make({ message: `invalid streamType: ${String(cause)}`, cause }),
    ),
  );

export const decodeVisibility = (
  visibility: Visibility,
): Effect.Effect<Visibility, ValidationFailedError> =>
  Schema.decodeEffect(VisibilitySchema)(visibility).pipe(
    Effect.mapError((cause) =>
      ValidationFailedError.make({ message: `invalid visibility: ${String(cause)}`, cause }),
    ),
  );

const loadChannelQuery = (db: DatabaseApi, channelId: string) =>
  db
    .queryRowOne(
      "SELECT id,org_id,visibility,created_by_actor_id FROM channels WHERE id=?",
      [channelId],
      ChannelRowSchema,
    )
    .pipe(
      Effect.map((row): LoadedChannel | null =>
        row === null
          ? null
          : {
              id: row.id,
              orgId: row.org_id,
              visibility: row.visibility,
              createdByActorId: row.created_by_actor_id,
            },
      ),
      Effect.withSpan("privacy.load_channel"),
    );

const loadThreadQuery = (db: DatabaseApi, threadId: string) =>
  db
    .queryRowOne(
      "SELECT id,org_id,channel_id,visibility,parent_message_id,created_by_actor_id FROM threads WHERE id=?",
      [threadId],
      ThreadRowSchema,
    )
    .pipe(
      Effect.map((row): LoadedThread | null =>
        row === null
          ? null
          : {
              id: row.id,
              orgId: row.org_id,
              channelId: row.channel_id,
              visibility: row.visibility,
              parentMessageId: row.parent_message_id,
              createdByActorId: row.created_by_actor_id,
            },
      ),
      Effect.withSpan("privacy.load_thread"),
    );

const inferStreamTypeQuery = (db: DatabaseApi, streamId: string) =>
  Effect.gen(function* () {
    const channel = yield* db.queryOne("SELECT 1 FROM channels WHERE id=?", [streamId]);

    if (channel !== null) {
      return "channel" as const;
    }

    const thread = yield* db.queryOne("SELECT 1 FROM threads WHERE id=?", [streamId]);

    if (thread !== null) {
      return "thread" as const;
    }

    return yield* ResourceNotFoundError.make({ message: `stream not found: ${streamId}` });
  }).pipe(Effect.withSpan("privacy.infer_stream_type"));

const isChannelMemberQuery = (db: DatabaseApi, orgId: string, actorId: string, channelId: string) =>
  db
    .queryOne(
      "SELECT 1 FROM memberships WHERE org_id=? AND actor_id=? AND channel_id=? LIMIT 1",
      [orgId, actorId, channelId],
    )
    .pipe(
      Effect.map((row) => row !== null),
      Effect.withSpan("privacy.is_channel_member"),
    );

const resolveStreamChannelQuery = (
  db: DatabaseApi,
  streamId: string,
  streamType: StreamType,
): Effect.Effect<ResolvedStreamChannel | null, DatabaseError> =>
  Effect.gen(function* () {
    if (streamType === "channel") {
      const channel = yield* loadChannelQuery(db, streamId);

      return channel === null
        ? null
        : { orgId: channel.orgId, channelId: channel.id, visibility: channel.visibility };
    }

    const thread = yield* loadThreadQuery(db, streamId);

    if (thread === null) {
      return null;
    }

    const parent = yield* loadChannelQuery(db, thread.channelId);

    return {
      orgId: thread.orgId,
      channelId: thread.channelId,
      visibility: thread.visibility,
      parentVisibility: parent?.visibility,
    };
  }).pipe(Effect.withSpan("privacy.resolve_stream_channel"));

const assertOrgActorQuery = (db: DatabaseApi, principal: Principal) =>
  Effect.gen(function* () {
    const validated = yield* parsePrincipal(principal);

    const row = yield* db.queryOne("SELECT 1 FROM actors WHERE id=? AND org_id=?", [
      validated.actorId,
      validated.orgId,
    ]);

    if (row === null) {
      return yield* PermissionDeniedError.make({ message: "actor is not in org" });
    }

    return validated;
  }).pipe(Effect.withSpan("privacy.assert_org_actor"));

const assertStreamReadableQuery = (
  db: DatabaseApi,
  principal: Principal,
  streamId: string,
  streamType: StreamType,
) =>
  Effect.gen(function* () {
    const resolved = yield* resolveStreamChannelQuery(db, streamId, streamType);

    if (resolved === null) {
      return yield* ResourceNotFoundError.make({ message: `${streamType} not found: ${streamId}` });
    }

    if (resolved.orgId !== principal.orgId) {
      return yield* PermissionDeniedError.make({ message: "stream not in principal org" });
    }

    if (resolved.visibility === "public" && resolved.parentVisibility !== "private") {
      return resolved;
    }

    const isMember = yield* isChannelMemberQuery(
      db,
      principal.orgId,
      principal.actorId,
      resolved.channelId,
    );

    if (!isMember) {
      return yield* PermissionDeniedError.make({
        message: "stream is private and principal is not a member of the owning channel",
      });
    }

    return resolved;
  }).pipe(Effect.withSpan("privacy.assert_stream_readable"));

export type PrivacyApi = {
  readonly assertOrgActor: (
    principal: Principal,
  ) => Effect.Effect<Principal, PermissionDeniedError | ValidationFailedError | DatabaseError>;
  readonly loadChannel: (channelId: string) => Effect.Effect<LoadedChannel | null, DatabaseError>;
  readonly loadThread: (threadId: string) => Effect.Effect<LoadedThread | null, DatabaseError>;
  readonly isChannelMember: (
    orgId: string,
    actorId: string,
    channelId: string,
  ) => Effect.Effect<boolean, DatabaseError>;
  readonly inferStreamType: (
    streamId: string,
  ) => Effect.Effect<StreamType, ResourceNotFoundError | DatabaseError>;
  readonly resolveStreamChannel: (
    streamId: string,
    streamType: StreamType,
  ) => Effect.Effect<ResolvedStreamChannel | null, DatabaseError>;
  readonly assertStreamReadable: (
    principal: Principal,
    streamId: string,
    streamType: StreamType,
  ) => Effect.Effect<
    ResolvedStreamChannel,
    PermissionDeniedError | ResourceNotFoundError | DatabaseError
  >;
  readonly assertCanReadStream: (
    principal: Principal,
    streamId: string,
    streamType?: StreamType,
  ) => Effect.Effect<
    void,
    PermissionDeniedError | ResourceNotFoundError | ValidationFailedError | DatabaseError
  >;
  readonly describeStream: (
    principal: Principal,
    streamId: string,
    streamType?: StreamType,
  ) => Effect.Effect<
    StreamDescription,
    PermissionDeniedError | ResourceNotFoundError | ValidationFailedError | DatabaseError
  >;
};

export class PrivacyService extends Context.Service<PrivacyService, PrivacyApi>()(
  "message-layer/core/privacy/PrivacyService",
) {
  static readonly make = Effect.gen(function* () {
    const db = yield* DatabaseService;

    const resolveType = (streamId: string, streamType?: StreamType) =>
      streamType === undefined ? inferStreamTypeQuery(db, streamId) : decodeStreamType(streamType);

    return {
      assertOrgActor: (principal: Principal) => assertOrgActorQuery(db, principal),
      loadChannel: (channelId: string) => loadChannelQuery(db, channelId),
      loadThread: (threadId: string) => loadThreadQuery(db, threadId),
      isChannelMember: (orgId: string, actorId: string, channelId: string) =>
        isChannelMemberQuery(db, orgId, actorId, channelId),
      inferStreamType: (streamId: string) => inferStreamTypeQuery(db, streamId),
      resolveStreamChannel: (streamId: string, streamType: StreamType) =>
        resolveStreamChannelQuery(db, streamId, streamType),
      assertStreamReadable: (principal: Principal, streamId: string, streamType: StreamType) =>
        assertStreamReadableQuery(db, principal, streamId, streamType),
      assertCanReadStream: (principal: Principal, streamId: string, streamType?: StreamType) =>
        Effect.gen(function* () {
          yield* assertOrgActorQuery(db, principal);

          const resolved = yield* resolveType(streamId, streamType);

          yield* assertStreamReadableQuery(db, principal, streamId, resolved);
        }).pipe(Effect.withSpan("privacy.assert_can_read_stream")),
      describeStream: (principal: Principal, streamId: string, streamType?: StreamType) =>
        Effect.gen(function* () {
          yield* assertOrgActorQuery(db, principal);

          const resolvedType = yield* resolveType(streamId, streamType);
          const info = yield* assertStreamReadableQuery(db, principal, streamId, resolvedType);

          return {
            orgId: info.orgId,
            streamType: resolvedType,
            visibility: info.visibility,
            channelId: info.channelId,
          };
        }).pipe(Effect.withSpan("privacy.describe_stream")),
    };
  });

  static readonly layer: Layer.Layer<PrivacyService, never, DatabaseService> = Layer.effect(
    this,
    this.make,
  );
}
