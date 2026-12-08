import { Schema } from "effect";
import {
  ActorTypeSchema,
  EventTypeSchema,
  JsonRecordSchema,
  MessagePartTypeSchema,
  StreamTypeSchema,
  UnreadWatermarkSchema,
  VisibilitySchema,
} from "../core/schemas.js";

const NullableString = Schema.NullOr(Schema.String);
const NullableFinite = Schema.NullOr(Schema.Finite);
const NullableActorType = Schema.NullOr(ActorTypeSchema);
const NullableStreamType = Schema.NullOr(StreamTypeSchema);
const NullableVisibility = Schema.NullOr(VisibilitySchema);

export const ActorSchema = Schema.Struct({
  actorId: Schema.String,
  displayName: Schema.String,
  actorType: ActorTypeSchema,
  createdAt: Schema.String,
});

export const OrgMemberSchema = Schema.Struct({
  actorId: Schema.String,
  displayName: Schema.String,
  actorType: Schema.String,
  role: Schema.String,
});

export const ChannelSchema = Schema.Struct({
  id: Schema.String,
  name: Schema.String,
  visibility: VisibilitySchema,
});

export const ChannelMemberSchema = Schema.Struct({
  actorId: Schema.String,
  role: Schema.String,
  createdAt: Schema.String,
});

export const ThreadSchema = Schema.Struct({
  id: Schema.String,
  parentMessageId: Schema.String,
  visibility: VisibilitySchema,
});

export const GrantRecordSchema = Schema.Struct({
  grantId: Schema.String,
  actorId: Schema.String,
  resourceType: Schema.String,
  resourceId: NullableString,
  capability: Schema.String,
  expiresAt: NullableString,
  maxUses: NullableFinite,
  usesCount: Schema.Finite,
  remainingUses: NullableFinite,
  constraints: JsonRecordSchema,
  createdAt: Schema.String,
  createdByActorId: Schema.String,
});

const PermissionStatusSchema = Schema.Literals(["open", "approved", "denied"]);

export const PermissionRequestSchema = Schema.Struct({
  requestId: Schema.String,
  actorId: Schema.String,
  action: Schema.String,
  resourceType: Schema.String,
  resourceId: NullableString,
  context: JsonRecordSchema,
  createdAt: Schema.String,
  status: Schema.optional(PermissionStatusSchema),
  resolvedAt: Schema.optional(NullableString),
  grantId: Schema.optional(NullableString),
});

export const PermissionRequestRecordSchema = Schema.Struct({
  requestId: Schema.String,
  actorId: Schema.String,
  action: Schema.String,
  resourceType: Schema.String,
  resourceId: NullableString,
  status: PermissionStatusSchema,
  context: JsonRecordSchema,
  createdAt: Schema.String,
  resolvedAt: NullableString,
  grantId: NullableString,
});

export const RegisteredCommandSchema = Schema.Struct({
  id: Schema.String,
  orgId: Schema.String,
  channelId: NullableString,
  name: Schema.String,
  ownerActorId: Schema.String,
  description: NullableString,
  argsSchema: JsonRecordSchema,
  status: Schema.Literals(["pending", "active", "disabled"]),
  permissionRequestId: NullableString,
  createdAt: Schema.String,
});

export const ArtifactRecordSchema = Schema.Struct({
  id: Schema.String,
  orgId: Schema.String,
  streamId: Schema.String,
  streamType: StreamTypeSchema,
  filename: Schema.String,
  contentType: Schema.String,
  size: Schema.Finite,
  sha256: Schema.String,
  storageKind: Schema.String,
  createdByActorId: Schema.String,
  createdAt: Schema.String,
  deleted: Schema.Boolean,
});

export const MessageRecordPartSchema = Schema.Struct({
  index: Schema.Finite,
  type: MessagePartTypeSchema,
  payload: JsonRecordSchema,
});

export const MessageRecordSchema = Schema.Struct({
  id: Schema.String,
  streamSeq: Schema.Finite,
  actorId: Schema.String,
  createdAt: Schema.String,
  redacted: Schema.Boolean,
  redactedAt: NullableString,
  parts: Schema.Array(MessageRecordPartSchema).pipe(Schema.mutable),
});

export const QueriedMessageRecordSchema = Schema.Struct({
  id: Schema.String,
  streamId: Schema.String,
  streamType: StreamTypeSchema,
  channelId: Schema.String,
  streamSeq: Schema.Finite,
  actorId: Schema.String,
  createdAt: Schema.String,
  redacted: Schema.Boolean,
  redactedAt: NullableString,
  parts: Schema.Array(MessageRecordPartSchema).pipe(Schema.mutable),
});

export const QueryMessagesResponseSchema = Schema.Struct({
  messages: Schema.Array(QueriedMessageRecordSchema),
  nextCursor: NullableString,
  hasMore: Schema.Boolean,
});

export const UnreadStreamSummarySchema = Schema.Struct({
  streamId: Schema.String,
  streamType: StreamTypeSchema,
  channelId: Schema.String,
  unreadCount: Schema.Finite,
  cursorSeq: Schema.Finite,
  latestSeq: Schema.Finite,
  latestCreatedAt: Schema.String,
});

export const UnreadSummaryResponseSchema = Schema.Struct({
  unread: UnreadWatermarkSchema,
  totalUnread: Schema.Finite,
  totalStreams: Schema.Finite,
  streams: Schema.Array(UnreadStreamSummarySchema),
});

export const StreamEventSchema = Schema.Struct({
  type: Schema.String,
  streamSeq: NullableFinite,
  createdAt: Schema.String,
  payload: JsonRecordSchema,
});

export const CursorSchema = Schema.Struct({
  lastSeenSeq: Schema.Finite,
  lastAckSeq: Schema.Finite,
  updatedAt: Schema.String,
});

export const AuditRowSchema = Schema.Struct({
  id: Schema.String,
  eventType: EventTypeSchema,
  payload: JsonRecordSchema,
  prevHash: NullableString,
  eventHash: Schema.String,
  createdAt: Schema.String,
});

export const MemoryUnitSchema = Schema.Struct({
  id: Schema.String,
  orgId: Schema.String,
  sourceStreamId: Schema.String,
  sourceStreamType: StreamTypeSchema,
  sourceVisibility: VisibilitySchema,
  canonicalText: Schema.String,
  summary: Schema.String,
  keywords: Schema.Array(Schema.String),
  createdByActorId: Schema.String,
  sourceMessageIds: Schema.Array(Schema.String),
  promoted: Schema.Boolean,
  promotedAt: NullableString,
  promotedByActorId: NullableString,
  promotionSummary: NullableString,
  createdAt: Schema.String,
  updatedAt: Schema.String,
});

export const MemoryHitSchema = Schema.Struct({
  unit: MemoryUnitSchema,
  score: Schema.Finite,
  highlights: Schema.Array(Schema.String),
});

export const SearchEntityTypeSchema = Schema.Literals([
  "actor",
  "channel",
  "thread",
  "message",
  "memory",
]);

export const SearchHitSchema = Schema.Struct({
  documentId: Schema.String,
  entityType: SearchEntityTypeSchema,
  entityId: Schema.String,
  score: Schema.Finite,
  title: Schema.String,
  snippet: Schema.String,
  highlights: Schema.Array(Schema.String),
  sourceStreamId: NullableString,
  sourceStreamType: NullableStreamType,
  sourceVisibility: NullableVisibility,
  promoted: Schema.Boolean,
  actorType: NullableActorType,
  metadata: JsonRecordSchema,
  updatedAt: Schema.String,
});

export const SearchSuggestionSchema = Schema.Struct({
  entityType: SearchEntityTypeSchema,
  entityId: Schema.String,
  label: Schema.String,
  actorType: NullableActorType,
});

export const WebhookSubscriptionSchema = Schema.Struct({
  id: Schema.String,
  orgId: Schema.String,
  actorId: Schema.String,
  endpoint: Schema.String,
  eventTypes: Schema.Array(Schema.String),
  streamId: NullableString,
  enabled: Schema.Boolean,
  createdAt: Schema.String,
});

export const ResolvePermissionRequestResultSchema = Schema.Struct({
  ok: Schema.Literal(true),
  status: PermissionStatusSchema,
  grantId: NullableString,
  commandId: NullableString,
});

export const AppendMessageWireResponseSchema = Schema.Struct({
  ok: Schema.optional(Schema.Boolean),
  messageId: Schema.optional(Schema.String),
  streamSeq: Schema.optional(Schema.Finite),
  denied: Schema.optional(Schema.Boolean),
  requestId: Schema.optional(Schema.String),
  permissionRequestId: Schema.optional(Schema.String),
  capability: Schema.optional(Schema.String),
});

export const WebSocketEventSchema = Schema.Struct({
  type: Schema.String,
  payload: JsonRecordSchema,
  streamSeq: NullableFinite,
  createdAt: Schema.String,
});

export const WebSocketFrameSchema = Schema.Struct({
  type: Schema.String,
  event: Schema.optional(WebSocketEventSchema),
  error: Schema.optional(Schema.String),
});

export const DomainEventWireSchema = Schema.Struct({
  orgId: Schema.String,
  streamId: NullableString,
  streamSeq: NullableFinite,
  type: EventTypeSchema,
  payload: JsonRecordSchema,
  createdAt: Schema.optional(Schema.String),
});

export const WebhookDeliveryEnvelopeSchema = Schema.Struct({
  deliveryId: Schema.String,
  subscriptionId: Schema.String,
  event: DomainEventWireSchema,
});
