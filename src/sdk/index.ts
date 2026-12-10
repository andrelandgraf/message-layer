import {
  checkCapabilityOp,
  createGrantOp,
  createPermissionRequestOp,
  deleteCommandOp,
  fetchAuditRowsOp,
  getPermissionRequestOp,
  listCommandsOp,
  listPermissionRequestsOp,
  listStreamArtifactsOp,
  registerArtifactOp,
  registerCommandOp,
  resolvePermissionRequestOp,
  revokeGrantOp,
  waitForPermissionResolutionOp,
} from "./client-governance.js";
import {
  createWebhookSubscriptionOp,
  getMemoryUnit,
  listMemoryUnits,
  listPromotedMemoryUnits,
  listWebhookSubscriptionsOp,
  promoteMemoryUnit,
  searchEntities,
  searchMemoryUnits,
  setWebhookSubscriptionEnabledOp,
  suggestEntities,
} from "./client-plugins.js";
import { getUnreadSummaryOp, queryMessagesOp } from "./client-query.js";
import {
  addChannelMemberOp,
  appendMessageOp,
  createActorOp,
  createChannelOp,
  createOrgOp,
  createThreadOp,
  deleteChannelOp,
  deleteOrgOp,
  getCursorOp,
  listActorGrantsOp,
  listActorsOp,
  listChannelMembersOp,
  listChannelsOp,
  listMembersOp,
  listMessagesOp,
  listStreamEventsOp,
  listThreadsOp,
  redactMessageOp,
  removeChannelMemberOp,
  revokeAllGrantsForActorOp,
  updateCursorOp,
} from "./client-streams.js";
import { SdkTransport } from "./transport.js";
import type { SubscribeOptions } from "./transport.js";
import type {
  Actor,
  AppendMessageInput,
  AppendMessageResult,
  ArtifactRecord,
  AuditRow,
  Channel,
  ChannelMember,
  CreateGrantInput,
  CreatePermissionRequestInput,
  GrantRecord,
  MemoryHit,
  MemoryUnit,
  MessageLayerClientOptions,
  MessageRecord,
  OrgMember,
  PermissionRequest,
  PermissionRequestRecord,
  QueryMessagesOptions,
  QueryMessagesResult,
  RegisterArtifactInput,
  RegisterCommandInput,
  RegisteredCommand,
  ResolveOptions,
  ResolvePermissionRequestResult,
  SearchEntityType,
  SearchHit,
  SearchSuggestion,
  StreamEvent,
  Thread,
  UnreadSummaryOptions,
  UnreadSummaryResult,
  WaitForPermissionResolutionOptions,
  WebSocketHandle,
  WebhookSubscription,
  WebhookSubscriptionInput,
} from "./types.js";

export type {
  Actor,
  AppendMessageInput,
  AppendMessageResult,
  ArtifactRecord,
  AuditRow,
  Channel,
  ChannelMember,
  CreateGrantInput,
  CreatePermissionRequestInput,
  DomainEvent,
  GrantRecord,
  JsonObject,
  MemoryHit,
  MemoryUnit,
  MessageLayerClientOptions,
  MessagePart,
  MessageQueryFilter,
  MessageQueryScope,
  MessageRecord,
  OrgMember,
  PermissionRequest,
  PermissionRequestRecord,
  Principal,
  QueriedMessageRecord,
  QueryMessagesOptions,
  QueryMessagesOrder,
  QueryMessagesResult,
  RegisterArtifactInput,
  RegisterCommandInput,
  RegisteredCommand,
  ResolveOptions,
  ResolvePermissionRequestResult,
  SearchEntityType,
  SearchHit,
  SearchSuggestion,
  StreamEvent,
  Thread,
  UnreadStreamSummary,
  UnreadSummaryOptions,
  UnreadSummaryResult,
  UnreadWatermark,
  WaitForPermissionResolutionOptions,
  WebSocketEvent,
  WebSocketHandle,
  WebhookDeliveryEnvelope,
  WebhookSubscription,
  WebhookSubscriptionInput,
} from "./types.js";

export { MessageLayerHttpError } from "./transport.js";

export { parseWebhookDeliveryEnvelope, verifyWebhookSignature } from "./webhooks.js";

export class MessageLayerClient {
  private readonly transport: SdkTransport;

  constructor(options: MessageLayerClientOptions) {
    this.transport = new SdkTransport(options);
  }

  /** Unauthenticated — no principal required. */
  async createOrg(name: string): Promise<{ orgId: string }> {
    return createOrgOp(this.transport, name);
  }

  /** Requires `org:admin`. */
  async deleteOrg(orgId: string): Promise<void> {
    await deleteOrgOp(this.transport, orgId);
  }

  /** Unauthenticated — no principal required. */
  async createActor(input: {
    readonly orgId: string;
    readonly displayName: string;
    readonly actorType: "human" | "agent" | "app";
  }): Promise<{ actorId: string }> {
    return createActorOp(this.transport, input);
  }

  async listActors(): Promise<Actor[]> {
    return listActorsOp(this.transport);
  }

  async revokeAllGrantsForActor(
    actorId: string,
    reason?: string,
  ): Promise<{ revokedGrantIds: string[] }> {
    return revokeAllGrantsForActorOp(this.transport, actorId, reason);
  }

  async listActorGrants(actorId: string): Promise<GrantRecord[]> {
    return listActorGrantsOp(this.transport, actorId);
  }

  async listMembers(): Promise<OrgMember[]> {
    return listMembersOp(this.transport);
  }

  async listChannels(): Promise<Channel[]> {
    return listChannelsOp(this.transport);
  }

  async createChannel(
    name: string,
    visibility: "public" | "private" = "public",
  ): Promise<{ channelId: string }> {
    return createChannelOp(this.transport, name, visibility);
  }

  async deleteChannel(channelId: string): Promise<void> {
    await deleteChannelOp(this.transport, channelId);
  }

  async addChannelMember(channelId: string, actorId: string, role = "member"): Promise<void> {
    await addChannelMemberOp(this.transport, channelId, actorId, role);
  }

  async removeChannelMember(channelId: string, actorId: string): Promise<void> {
    await removeChannelMemberOp(this.transport, channelId, actorId);
  }

  async listChannelMembers(channelId: string): Promise<ChannelMember[]> {
    return listChannelMembersOp(this.transport, channelId);
  }

  async listThreads(channelId: string): Promise<Thread[]> {
    return listThreadsOp(this.transport, channelId);
  }

  async createThread(
    channelId: string,
    parentMessageId: string,
    visibility: "public" | "private" = "public",
  ): Promise<{ threadId: string }> {
    return createThreadOp(this.transport, channelId, parentMessageId, visibility);
  }

  async appendMessage(input: AppendMessageInput): Promise<AppendMessageResult> {
    return appendMessageOp(this.transport, input);
  }

  async listMessages(
    streamId: string,
    options?: { readonly afterSeq?: number; readonly limit?: number },
  ): Promise<MessageRecord[]> {
    return listMessagesOp(this.transport, streamId, options);
  }

  async queryMessages(options?: QueryMessagesOptions): Promise<QueryMessagesResult> {
    return queryMessagesOp(this.transport, options);
  }

  async getUnreadSummary(options?: UnreadSummaryOptions): Promise<UnreadSummaryResult> {
    return getUnreadSummaryOp(this.transport, options);
  }

  async listStreamEvents(
    streamId: string,
    options?: { readonly fromSeq?: number },
  ): Promise<StreamEvent[]> {
    return listStreamEventsOp(this.transport, streamId, options);
  }

  async redactMessage(messageId: string, reason?: string): Promise<void> {
    await redactMessageOp(this.transport, messageId, reason);
  }

  async updateCursor(
    streamId: string,
    lastSeenSeq: number,
    lastAckSeq = lastSeenSeq,
  ): Promise<void> {
    await updateCursorOp(this.transport, streamId, lastSeenSeq, lastAckSeq);
  }

  async getCursor(
    streamId: string,
  ): Promise<{ lastSeenSeq: number; lastAckSeq: number; updatedAt: string } | null> {
    return getCursorOp(this.transport, streamId);
  }

  async createGrant(input: CreateGrantInput): Promise<{ grantId: string }> {
    return createGrantOp(this.transport, input);
  }

  async revokeGrant(grantId: string): Promise<void> {
    await revokeGrantOp(this.transport, grantId);
  }

  async checkCapability(actorId: string, capability: string): Promise<boolean> {
    return checkCapabilityOp(this.transport, actorId, capability);
  }

  async createPermissionRequest(
    input: CreatePermissionRequestInput,
  ): Promise<{ requestId: string }> {
    return createPermissionRequestOp(this.transport, input);
  }

  async listPermissionRequests(actorId?: string): Promise<PermissionRequest[]> {
    return listPermissionRequestsOp(this.transport, actorId);
  }

  async getPermissionRequest(requestId: string): Promise<PermissionRequestRecord | null> {
    return getPermissionRequestOp(this.transport, requestId);
  }

  async resolvePermissionRequest(
    requestId: string,
    approve: boolean,
    options?: ResolveOptions,
  ): Promise<ResolvePermissionRequestResult> {
    return resolvePermissionRequestOp(this.transport, requestId, approve, options);
  }

  async waitForPermissionResolution(
    requestId: string,
    options?: WaitForPermissionResolutionOptions,
  ): Promise<"open" | "approved" | "denied"> {
    return waitForPermissionResolutionOp(this.transport, requestId, options);
  }

  async registerCommand(
    input: RegisterCommandInput,
  ): Promise<{ commandId: string; requestId: string }> {
    return registerCommandOp(this.transport, input);
  }

  async listCommands(channelId?: string | null): Promise<RegisteredCommand[]> {
    return listCommandsOp(this.transport, channelId);
  }

  async deleteCommand(commandId: string): Promise<void> {
    await deleteCommandOp(this.transport, commandId);
  }

  async registerArtifact(input: RegisterArtifactInput): Promise<ArtifactRecord> {
    return registerArtifactOp(this.transport, input);
  }

  async listStreamArtifacts(streamId: string): Promise<ArtifactRecord[]> {
    return listStreamArtifactsOp(this.transport, streamId);
  }

  async fetchAuditRows(options?: {
    readonly actorId?: string;
    readonly limit?: number;
  }): Promise<AuditRow[]> {
    return fetchAuditRowsOp(this.transport, options);
  }

  async listMemory(streamId: string): Promise<MemoryUnit[]> {
    return listMemoryUnits(this.transport, streamId);
  }

  async listPromotedMemory(): Promise<MemoryUnit[]> {
    return listPromotedMemoryUnits(this.transport);
  }

  async searchMemory(
    query: string,
    options?: { readonly streamId?: string; readonly limit?: number },
  ): Promise<{ query: string; hits: MemoryHit[] }> {
    return searchMemoryUnits(this.transport, query, options);
  }

  async getMemory(memoryId: string): Promise<MemoryUnit> {
    return getMemoryUnit(this.transport, memoryId);
  }

  async promoteMemory(memoryId: string, summary?: string): Promise<MemoryUnit> {
    return promoteMemoryUnit(this.transport, memoryId, summary);
  }

  async search(
    query: string,
    options?: {
      readonly entityTypes?: readonly SearchEntityType[];
      readonly streamId?: string;
      readonly actorType?: "human" | "agent" | "app";
      readonly limit?: number;
    },
  ): Promise<{ query: string; hits: SearchHit[] }> {
    return searchEntities(this.transport, query, options);
  }

  async searchSuggest(
    query: string,
    options?: { readonly limit?: number },
  ): Promise<{ query: string; suggestions: SearchSuggestion[] }> {
    return suggestEntities(this.transport, query, options);
  }

  async listWebhookSubscriptions(): Promise<WebhookSubscription[]> {
    return listWebhookSubscriptionsOp(this.transport);
  }

  async createWebhookSubscription(
    input: WebhookSubscriptionInput,
  ): Promise<{ subscriptionId: string }> {
    return createWebhookSubscriptionOp(this.transport, input);
  }

  async setWebhookSubscriptionEnabled(subscriptionId: string, enabled: boolean): Promise<void> {
    await setWebhookSubscriptionEnabledOp(this.transport, subscriptionId, enabled);
  }

  subscribe(streamId: string, options: SubscribeOptions): WebSocketHandle {
    return this.transport.subscribe(streamId, options);
  }
}
