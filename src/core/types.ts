import type { EventBus } from "../event-bus.js";
import type { StorageAdapter } from "../storage.js";
import type {
  ActorType,
  EventType,
  JsonObject,
  MessagePart,
  MessagePartType,
  MessageQueryScope,
  PermissionRequestStatus,
  QueryMessagesOrder,
  RegisteredCommandStatus,
  StreamType,
  UnreadWatermark,
  Visibility,
} from "./schemas.js";

export type MessageRecordPart = {
  index: number;
  type: MessagePartType;
  payload: JsonObject;
};

export type MessageRecord = {
  id: string;
  streamSeq: number;
  actorId: string;
  createdAt: string;
  redacted: boolean;
  redactedAt: string | null;
  parts: MessageRecordPart[];
};

export type QueriedMessageRecord = MessageRecord & {
  streamId: string;
  streamType: StreamType;
  channelId: string;
};

export type MessageQueryFilter = {
  readonly scope?: MessageQueryScope;
  readonly streamIds?: readonly string[];
  readonly channelId?: string;
  readonly streamTypes?: readonly StreamType[];
  readonly authorActorId?: string;
  readonly excludeActorId?: string;
  readonly excludeSelf?: boolean;
  readonly partTypes?: readonly MessagePartType[];
  readonly mentionedActorId?: string;
  readonly commandOwnerActorId?: string;
  readonly commandName?: string;
  readonly targetActorId?: string;
  readonly since?: string;
  readonly until?: string;
  readonly includeRedacted?: boolean;
};

export type QueryMessagesOptions = MessageQueryFilter & {
  readonly unread?: UnreadWatermark;
  readonly order?: QueryMessagesOrder;
  readonly cursor?: string;
  readonly limit?: number;
};

export type QueryMessagesResult = {
  readonly messages: QueriedMessageRecord[];
  readonly nextCursor: string | null;
  readonly hasMore: boolean;
};

export type UnreadSummaryOptions = MessageQueryFilter & {
  readonly unread?: UnreadWatermark;
  readonly limit?: number;
};

export type UnreadStreamSummary = {
  readonly streamId: string;
  readonly streamType: StreamType;
  readonly channelId: string;
  readonly unreadCount: number;
  readonly cursorSeq: number;
  readonly latestSeq: number;
  readonly latestCreatedAt: string;
};

export type UnreadSummaryResult = {
  readonly unread: UnreadWatermark;
  readonly totalUnread: number;
  readonly totalStreams: number;
  readonly streams: UnreadStreamSummary[];
};

export type PermissionRequestContext = JsonObject;

export type ApprovalOptions = {
  expiresAt?: string | null;
  maxUses?: number | null;
  notes?: string;
};

export type DomainEvent = {
  type: EventType;
  payload: JsonObject;
  orgId: string;
  streamId: string | null;
  streamSeq: number | null;
  createdAt: string;
};

export type AuditRow = {
  id: string;
  eventType: EventType;
  payload: JsonObject;
  prevHash: string | null;
  eventHash: string;
  createdAt: string;
};

export type RegisteredCommand = {
  id: string;
  orgId: string;
  channelId: string | null;
  name: string;
  ownerActorId: string;
  description: string | null;
  argsSchema: JsonObject;
  status: RegisteredCommandStatus;
  permissionRequestId: string | null;
  createdAt: string;
};

export type MessageLayerOptions = {
  bus?: EventBus;
  now?: () => Date;
  id?: () => string;
  storage?: StorageAdapter;
  maxArtifactBytes?: number;
};

export type RegisterArtifactInput = {
  streamId: string;
  streamType: StreamType;
  filename: string;
  contentType: string;
  content: Buffer;
  sha256?: string;
};

export type ArtifactRecord = {
  id: string;
  orgId: string;
  streamId: string;
  streamType: StreamType;
  filename: string;
  contentType: string;
  size: number;
  sha256: string;
  storageKind: string;
  createdByActorId: string;
  createdAt: string;
  deleted: boolean;
  deletedAt: string | null;
  deletedByActorId: string | null;
};

export type ArtifactContent = {
  metadata: ArtifactRecord;
  content: Buffer;
};

export type AppendMessageInput = {
  streamId: string;
  streamType: StreamType;
  parts: MessagePart[];
  idempotencyKey: string;
  autoRequestOnDeny?: boolean;
};

export type AppendMessageSuccess = {
  messageId: string;
  streamSeq: number;
  idempotent: boolean;
  denied?: false;
};

export type AppendMessageDenied = {
  denied: true;
  requestId: string;
  capability: string;
  resourceType: StreamType;
  resourceId: string;
};

export type AppendMessageResult = AppendMessageSuccess | AppendMessageDenied;

export type ChannelSummary = {
  id: string;
  name: string;
  visibility: Visibility;
  createdByActorId: string;
  createdAt: string;
};

export type ThreadSummary = {
  id: string;
  parentMessageId: string;
  visibility: Visibility;
  createdByActorId: string;
  createdAt: string;
};

export type ChannelMemberSummary = {
  actorId: string;
  role: string;
  createdAt: string;
};

export type OrgMemberSummary = {
  actorId: string;
  actorType: ActorType;
  displayName: string;
  role: string;
  createdAt: string;
};

export type ActorSummary = {
  actorId: string;
  actorType: ActorType;
  displayName: string;
  createdAt: string;
};

export type CursorRecord = {
  lastSeenSeq: number;
  lastAckSeq: number;
  updatedAt: string;
};

export type EffectiveGrantRecord = {
  grantId: string;
  actorId: string;
  resourceType: string;
  resourceId: string | null;
  capability: string;
  expiresAt: string | null;
  maxUses: number | null;
  usesCount: number;
  remainingUses: number | null;
  constraints: JsonObject;
  createdAt: string;
  createdByActorId: string;
};

export type OpenPermissionRequestRecord = {
  requestId: string;
  actorId: string;
  action: string;
  resourceType: string;
  resourceId: string | null;
  context: PermissionRequestContext;
  createdAt: string;
};

export type PermissionRequestRecord = OpenPermissionRequestRecord & {
  status: PermissionRequestStatus;
  resolvedAt: string | null;
  grantId: string | null;
};

export type StreamDescription = {
  orgId: string;
  streamType: StreamType;
  visibility: Visibility;
  channelId: string;
};

export type AuditVerificationResult = {
  valid: boolean;
  firstBadIndex: number | null;
  total: number;
};
