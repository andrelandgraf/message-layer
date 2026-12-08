import type { JsonObject } from "../core/schemas.js";
import type { DomainEvent, MessagePart, Principal } from "../types.js";

export type { JsonObject } from "../core/schemas.js";

export type {
  AuditRow,
  DomainEvent,
  MessagePart,
  MessageQueryFilter,
  MessageQueryScope,
  MessageRecord,
  Principal,
  QueriedMessageRecord,
  QueryMessagesOptions,
  QueryMessagesOrder,
  QueryMessagesResult,
  UnreadStreamSummary,
  UnreadSummaryOptions,
  UnreadSummaryResult,
  UnreadWatermark,
} from "../types.js";

export type Actor = {
  readonly actorId: string;
  readonly displayName: string;
  readonly actorType: "human" | "agent" | "app";
  readonly createdAt: string;
};

export type OrgMember = {
  readonly actorId: string;
  readonly displayName: string;
  readonly actorType: string;
  readonly role: string;
};

export type Channel = {
  readonly id: string;
  readonly name: string;
  readonly visibility: "public" | "private";
};

export type ChannelMember = {
  readonly actorId: string;
  readonly role: string;
  readonly createdAt: string;
};

export type Thread = {
  readonly id: string;
  readonly parentMessageId: string;
  readonly visibility: "public" | "private";
};

export type GrantRecord = {
  readonly grantId: string;
  readonly actorId: string;
  readonly resourceType: string;
  readonly resourceId: string | null;
  readonly capability: string;
  readonly expiresAt: string | null;
  readonly maxUses: number | null;
  readonly usesCount: number;
  readonly remainingUses: number | null;
  readonly constraints: JsonObject;
  readonly createdAt: string;
  readonly createdByActorId: string;
};

export type PermissionRequest = {
  readonly requestId: string;
  readonly actorId: string;
  readonly action: string;
  readonly resourceType: string;
  readonly resourceId: string | null;
  readonly context: JsonObject;
  readonly createdAt: string;
  readonly status?: "open" | "approved" | "denied";
  readonly resolvedAt?: string | null;
  readonly grantId?: string | null;
};

export type PermissionRequestRecord = {
  readonly requestId: string;
  readonly actorId: string;
  readonly action: string;
  readonly resourceType: string;
  readonly resourceId: string | null;
  readonly status: "open" | "approved" | "denied";
  readonly context: JsonObject;
  readonly createdAt: string;
  readonly resolvedAt: string | null;
  readonly grantId: string | null;
};

export type RegisteredCommand = {
  readonly id: string;
  readonly orgId: string;
  readonly channelId: string | null;
  readonly name: string;
  readonly ownerActorId: string;
  readonly description: string | null;
  readonly argsSchema: JsonObject;
  readonly status: "pending" | "active" | "disabled";
  readonly permissionRequestId: string | null;
  readonly createdAt: string;
};

export type RegisterCommandInput = {
  readonly name: string;
  readonly description?: string;
  readonly argsSchema?: JsonObject;
  readonly channelId?: string | null;
};

export type ArtifactRecord = {
  readonly id: string;
  readonly orgId: string;
  readonly streamId: string;
  readonly streamType: "channel" | "thread";
  readonly filename: string;
  readonly contentType: string;
  readonly size: number;
  readonly sha256: string;
  readonly storageKind: string;
  readonly createdByActorId: string;
  readonly createdAt: string;
  readonly deleted: boolean;
};

export type MemoryUnit = {
  readonly id: string;
  readonly orgId: string;
  readonly sourceStreamId: string;
  readonly sourceStreamType: "channel" | "thread";
  readonly sourceVisibility: "private" | "public";
  readonly canonicalText: string;
  readonly summary: string;
  readonly keywords: readonly string[];
  readonly createdByActorId: string;
  readonly sourceMessageIds: readonly string[];
  readonly promoted: boolean;
  readonly promotedAt: string | null;
  readonly promotedByActorId: string | null;
  readonly promotionSummary: string | null;
  readonly createdAt: string;
  readonly updatedAt: string;
};

export type MemoryHit = {
  readonly unit: MemoryUnit;
  readonly score: number;
  readonly highlights: readonly string[];
};

export type SearchEntityType = "actor" | "channel" | "thread" | "message" | "memory";

export type SearchHit = {
  readonly documentId: string;
  readonly entityType: SearchEntityType;
  readonly entityId: string;
  readonly score: number;
  readonly title: string;
  readonly snippet: string;
  readonly highlights: readonly string[];
  readonly sourceStreamId: string | null;
  readonly sourceStreamType: "channel" | "thread" | null;
  readonly sourceVisibility: "private" | "public" | null;
  readonly promoted: boolean;
  readonly actorType: "human" | "agent" | "app" | null;
  readonly metadata: JsonObject;
  readonly updatedAt: string;
};

export type SearchSuggestion = {
  readonly entityType: SearchEntityType;
  readonly entityId: string;
  readonly label: string;
  readonly actorType: "human" | "agent" | "app" | null;
};

export type WebhookSubscription = {
  readonly id: string;
  readonly orgId: string;
  readonly actorId: string;
  readonly endpoint: string;
  readonly eventTypes: readonly string[];
  readonly streamId: string | null;
  readonly enabled: boolean;
  readonly createdAt: string;
};

export type WebhookSubscriptionInput = {
  readonly endpoint: string;
  readonly eventTypes: readonly string[];
  readonly streamId?: string | null;
  readonly secret?: string;
};

export type StreamEvent = {
  readonly type: string;
  readonly streamSeq: number | null;
  readonly createdAt: string;
  readonly payload: JsonObject;
};

export type ResolvePermissionRequestResult = {
  readonly ok: true;
  readonly status: "open" | "approved" | "denied";
  readonly grantId: string | null;
  readonly commandId: string | null;
};

export type WaitForPermissionResolutionOptions = {
  readonly timeoutMs?: number;
  readonly pollIntervalMs?: number;
  readonly signal?: AbortSignal;
};

export type WebhookDeliveryEnvelope = {
  readonly deliveryId: string;
  readonly subscriptionId: string;
  readonly event: DomainEvent;
};

export type AppendMessageInput = {
  readonly streamId: string;
  readonly streamType: "channel" | "thread";
  readonly parts: readonly MessagePart[];
  readonly idempotencyKey?: string;
  readonly autoRequestOnDeny?: boolean;
};

export type AppendMessageResult =
  | { readonly ok: true; readonly messageId: string; readonly denied?: false }
  | {
      readonly ok: false;
      readonly denied: true;
      readonly permissionRequestId: string;
      readonly capability: string;
    };

export type CreateGrantInput = {
  readonly actorId: string;
  readonly resourceType: "org" | "channel" | "thread";
  readonly resourceId: string | null;
  readonly capability: string;
  readonly expiresAt?: string | null;
  readonly maxUses?: number | null;
};

export type CreatePermissionRequestInput = {
  readonly action: string;
  readonly resourceType: string;
  readonly resourceId: string | null;
  readonly context?: JsonObject;
};

export type ResolveOptions = {
  readonly notes?: string;
  readonly expiresAt?: string | null;
  readonly maxUses?: number | null;
};

export type RegisterArtifactInput = {
  readonly streamId: string;
  readonly streamType: "channel" | "thread";
  readonly filename: string;
  readonly contentType: string;
  /** Raw bytes or a base64-encoded string. */
  readonly content: Uint8Array | string;
  readonly sha256?: string;
};

export type WebSocketEvent = {
  readonly type: string;
  readonly payload: JsonObject;
  readonly streamSeq: number | null;
  readonly createdAt: string;
};

export type WebSocketHandle = {
  readonly close: () => void;
};

export type MessageLayerClientOptions = {
  /** Base URL of the message-layer HTTP server (e.g. `"http://localhost:3000"`). */
  readonly baseUrl: string;
  /** Default principal sent in the `x-principal` header for authenticated requests. */
  readonly principal?: Principal;
  /** Optional API key sent in `apiKeyHeader` (default `"x-api-key"`). */
  readonly apiKey?: string;
  readonly apiKeyHeader?: string;
  readonly fetch?: typeof globalThis.fetch;
};
