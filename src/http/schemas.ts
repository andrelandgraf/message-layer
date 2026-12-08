import { Schema } from "effect";
import {
  ActorTypeSchema,
  JsonRecordSchema,
  MessagePartSchema,
  NonNegativeIntSchema,
  PositiveIntSchema,
  StreamTypeSchema,
  VisibilitySchema,
} from "../core/schemas.js";

const OptionalNullableString = Schema.String.pipe(Schema.NullOr, Schema.optional);

export const CreateOrgBodySchema = Schema.Struct({
  name: Schema.NonEmptyString,
});

export const CreateActorBodySchema = Schema.Struct({
  orgId: Schema.NonEmptyString,
  actorType: ActorTypeSchema,
  displayName: Schema.NonEmptyString,
});

export const CreateChannelBodySchema = Schema.Struct({
  name: Schema.NonEmptyString,
  visibility: Schema.optional(VisibilitySchema),
});

export const CreateThreadBodySchema = Schema.Struct({
  channelId: Schema.NonEmptyString,
  parentMessageId: Schema.NonEmptyString,
  visibility: Schema.optional(VisibilitySchema),
});

export const AppendMessageBodySchema = Schema.Struct({
  streamId: Schema.NonEmptyString,
  streamType: StreamTypeSchema,
  parts: Schema.Array(MessagePartSchema).check(Schema.isMinLength(1)),
  idempotencyKey: Schema.NonEmptyString,
  autoRequestOnDeny: Schema.optional(Schema.Boolean),
});

export const RedactMessageBodySchema = Schema.Struct({
  reason: Schema.optional(Schema.String),
});

export const UpdateCursorBodySchema = Schema.Struct({
  streamId: Schema.NonEmptyString,
  lastSeenSeq: NonNegativeIntSchema,
  lastAckSeq: NonNegativeIntSchema,
});

export const CreatePermissionRequestBodySchema = Schema.Struct({
  action: Schema.NonEmptyString,
  resourceType: Schema.NonEmptyString,
  resourceId: OptionalNullableString,
  context: Schema.optional(JsonRecordSchema),
});

export const ResolvePermissionRequestBodySchema = Schema.Struct({
  approve: Schema.Boolean,
  notes: Schema.optional(Schema.String),
  expiresAt: OptionalNullableString,
  maxUses: PositiveIntSchema.pipe(Schema.NullOr, Schema.optional),
});

export const RevokeAllGrantsBodySchema = Schema.Struct({
  reason: Schema.optional(Schema.String),
});

export const CreateGrantBodySchema = Schema.Struct({
  actorId: Schema.NonEmptyString,
  resourceType: Schema.NonEmptyString,
  resourceId: OptionalNullableString,
  capability: Schema.NonEmptyString,
  expiresAt: OptionalNullableString,
  constraints: Schema.optional(JsonRecordSchema),
  maxUses: PositiveIntSchema.pipe(Schema.NullOr, Schema.optional),
});

export const ChannelMemberBodySchema = Schema.Struct({
  actorId: Schema.NonEmptyString,
  role: Schema.optional(Schema.String),
});

export const ClientBodySchema = Schema.Struct({
  endpoint: Schema.NonEmptyString,
  metadata: Schema.optional(JsonRecordSchema),
});

export const RegisterCommandBodySchema = Schema.Struct({
  name: Schema.NonEmptyString,
  description: Schema.optional(Schema.String),
  argsSchema: Schema.optional(JsonRecordSchema),
  channelId: OptionalNullableString,
});

export const RegisterArtifactBodySchema = Schema.Struct({
  streamId: Schema.NonEmptyString,
  streamType: StreamTypeSchema,
  filename: Schema.NonEmptyString,
  contentType: Schema.NonEmptyString,
  contentBase64: Schema.NonEmptyString,
  sha256: Schema.optional(Schema.String),
});
