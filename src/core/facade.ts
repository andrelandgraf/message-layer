import { Cause, Effect, Exit, ManagedRuntime, Option } from "effect";
import type { Layer } from "effect";
import type { SqlDatabase } from "../db.js";
import { InProcessEventBus } from "../event-bus.js";
import type { EventBus } from "../event-bus.js";
import { DEFAULT_ARTIFACT_MAX_BYTES, InMemoryStorageAdapter } from "../storage.js";
import type { StorageAdapter } from "../storage.js";
import { ArtifactService } from "./artifacts.js";
import { AuditService } from "./audit.js";
import { ChannelService } from "./channels.js";
import { ClientService } from "./clients.js";
import { CommandService } from "./commands.js";
import { toBoundaryError } from "./errors.js";
import type { MessageLayerDomainError } from "./errors.js";
import { GrantService } from "./grants.js";
import { buildMessageLayerLive } from "./layer.js";
import type { MessageLayerServices } from "./layer.js";
import { MessageService } from "./messages.js";
import { OrgService } from "./orgs.js";
import { PermissionRequestService } from "./permission-requests.js";
import { PrivacyService } from "./privacy.js";
import type { ActorType, JsonObject, Principal, StreamType, Visibility } from "./schemas.js";
import type {
  AppendMessageInput,
  AppendMessageResult,
  AppendMessageSuccess,
  ApprovalOptions,
  MessageLayerOptions,
  PermissionRequestContext,
  QueryMessagesOptions,
  RegisterArtifactInput,
  UnreadSummaryOptions,
} from "./types.js";

export class MessageLayer {
  public readonly db: SqlDatabase;

  public readonly bus: EventBus;

  public readonly storage: StorageAdapter;

  public readonly maxArtifactBytes: number;

  public readonly layer: Layer.Layer<MessageLayerServices>;

  public readonly runtime: ManagedRuntime.ManagedRuntime<MessageLayerServices, never>;

  constructor(db: SqlDatabase, options: MessageLayerOptions = {}) {
    this.db = db;
    this.bus = options.bus ?? new InProcessEventBus();
    this.storage = options.storage ?? new InMemoryStorageAdapter();
    this.maxArtifactBytes = options.maxArtifactBytes ?? DEFAULT_ARTIFACT_MAX_BYTES;
    this.layer = buildMessageLayerLive(db, {
      bus: this.bus,
      storage: this.storage,
      maxArtifactBytes: this.maxArtifactBytes,
      now: options.now,
      id: options.id,
    });
    this.runtime = ManagedRuntime.make(this.layer);
  }

  public async dispose(): Promise<void> {
    await this.runtime.dispose();
  }

  public async runEffect<A>(
    effect: Effect.Effect<A, MessageLayerDomainError, MessageLayerServices>,
  ): Promise<A> {
    const exit = await this.runtime.runPromiseExit(effect);

    if (Exit.isSuccess(exit)) {
      return exit.value;
    }

    const typed = Cause.findErrorOption(exit.cause);

    if (Option.isSome(typed)) {
      throw toBoundaryError(typed.value);
    }

    const defect = Cause.squash(exit.cause);

    throw defect instanceof Error ? defect : new Error(String(defect));
  }

  public async assertCanReadStream(
    principal: Principal,
    streamId: string,
    streamType?: StreamType,
  ) {
    return this.runEffect(
      Effect.flatMap(PrivacyService, (svc) =>
        svc.assertCanReadStream(principal, streamId, streamType),
      ),
    );
  }

  public async describeStream(principal: Principal, streamId: string, streamType?: StreamType) {
    return this.runEffect(
      Effect.flatMap(PrivacyService, (svc) => svc.describeStream(principal, streamId, streamType)),
    );
  }

  public async createOrg(name: string) {
    return this.runEffect(Effect.flatMap(OrgService, (svc) => svc.createOrg(name)));
  }

  public async deleteOrg(principal: Principal, orgId: string) {
    return this.runEffect(Effect.flatMap(OrgService, (svc) => svc.deleteOrg(principal, orgId)));
  }

  public async createActor(orgId: string, actorType: ActorType, displayName: string) {
    return this.runEffect(
      Effect.flatMap(OrgService, (svc) => svc.createActor(orgId, actorType, displayName)),
    );
  }

  public async listMembers(principal: Principal) {
    return this.runEffect(Effect.flatMap(OrgService, (svc) => svc.listMembers(principal)));
  }

  public async listActorSummaries(principal: Principal) {
    return this.runEffect(Effect.flatMap(OrgService, (svc) => svc.listActorSummaries(principal)));
  }

  public async createChannel(
    principal: Principal,
    name: string,
    visibility: Visibility = "private",
  ) {
    return this.runEffect(
      Effect.flatMap(ChannelService, (svc) => svc.createChannel(principal, name, visibility)),
    );
  }

  public async deleteChannel(principal: Principal, channelId: string) {
    return this.runEffect(
      Effect.flatMap(ChannelService, (svc) => svc.deleteChannel(principal, channelId)),
    );
  }

  public async addChannelMember(
    principal: Principal,
    channelId: string,
    actorId: string,
    role = "member",
  ) {
    return this.runEffect(
      Effect.flatMap(ChannelService, (svc) =>
        svc.addChannelMember(principal, channelId, actorId, role),
      ),
    );
  }

  public async removeChannelMember(principal: Principal, channelId: string, actorId: string) {
    return this.runEffect(
      Effect.flatMap(ChannelService, (svc) =>
        svc.removeChannelMember(principal, channelId, actorId),
      ),
    );
  }

  public async listChannelMembers(principal: Principal, channelId: string) {
    return this.runEffect(
      Effect.flatMap(ChannelService, (svc) => svc.listChannelMembers(principal, channelId)),
    );
  }

  public async createThread(
    principal: Principal,
    channelId: string,
    parentMessageId: string,
    visibility: Visibility = "private",
  ) {
    return this.runEffect(
      Effect.flatMap(ChannelService, (svc) =>
        svc.createThread(principal, channelId, parentMessageId, visibility),
      ),
    );
  }

  public async listChannels(principal: Principal) {
    return this.runEffect(Effect.flatMap(ChannelService, (svc) => svc.listChannels(principal)));
  }

  public async listThreads(principal: Principal, channelId: string) {
    return this.runEffect(
      Effect.flatMap(ChannelService, (svc) => svc.listThreads(principal, channelId)),
    );
  }

  public async appendMessage(
    principal: Principal,
    input: AppendMessageInput & { readonly autoRequestOnDeny?: false | undefined },
  ): Promise<AppendMessageSuccess>;
  public async appendMessage(
    principal: Principal,
    input: AppendMessageInput,
  ): Promise<AppendMessageResult>;
  public async appendMessage(
    principal: Principal,
    input: AppendMessageInput,
  ): Promise<AppendMessageResult> {
    return this.runEffect(
      Effect.flatMap(MessageService, (svc) => svc.appendMessage(principal, input)),
    );
  }

  public async redactMessage(principal: Principal, messageId: string, reason = "") {
    return this.runEffect(
      Effect.flatMap(MessageService, (svc) => svc.redactMessage(principal, messageId, reason)),
    );
  }

  public async listMessages(
    principal: Principal,
    streamId: string,
    options?: { readonly streamType?: StreamType; readonly afterSeq?: number; readonly limit?: number },
  ) {
    return this.runEffect(
      Effect.flatMap(MessageService, (svc) => svc.listMessages(principal, streamId, options)),
    );
  }

  public async subscribe(
    principal: Principal,
    streamId: string,
    options?: { readonly streamType?: StreamType; readonly fromSeq?: number; readonly limit?: number },
  ) {
    return this.runEffect(
      Effect.flatMap(MessageService, (svc) => svc.subscribe(principal, streamId, options)),
    );
  }

  public async updateCursor(
    principal: Principal,
    streamId: string,
    lastSeenSeq: number,
    lastAckSeq: number,
  ) {
    return this.runEffect(
      Effect.flatMap(MessageService, (svc) =>
        svc.updateCursor(principal, streamId, lastSeenSeq, lastAckSeq),
      ),
    );
  }

  public async getCursor(principal: Principal, streamId: string) {
    return this.runEffect(Effect.flatMap(MessageService, (svc) => svc.getCursor(principal, streamId)));
  }

  public async queryMessages(principal: Principal, options?: QueryMessagesOptions) {
    return this.runEffect(Effect.flatMap(MessageService, (svc) => svc.queryMessages(principal, options)));
  }

  public async getUnreadSummary(principal: Principal, options?: UnreadSummaryOptions) {
    return this.runEffect(Effect.flatMap(MessageService, (svc) => svc.getUnreadSummary(principal, options)));
  }

  public async registerClient(principal: Principal, endpoint: string, metadata?: JsonObject) {
    return this.runEffect(Effect.flatMap(ClientService, (svc) => svc.registerClient(principal, endpoint, metadata)));
  }

  public async createGrant(
    principal: Principal,
    actorId: string,
    resourceType: string,
    resourceId: string | null,
    capability: string,
    expiresAt: string | null = null,
    constraints: JsonObject = {},
    maxUses: number | null = null,
  ) {
    return this.runEffect(
      Effect.flatMap(GrantService, (svc) =>
        svc.createGrant({
          principal,
          actorId,
          resourceType,
          resourceId,
          capability,
          expiresAt,
          constraints,
          maxUses,
        }),
      ),
    );
  }

  public async revokeGrant(principal: Principal, grantId: string, reason = "") {
    return this.runEffect(
      Effect.flatMap(GrantService, (svc) => svc.revokeGrant(principal, grantId, reason)),
    );
  }

  public async revokeAllGrantsForActor(principal: Principal, actorId: string, reason = "") {
    return this.runEffect(
      Effect.flatMap(GrantService, (svc) =>
        svc.revokeAllGrantsForActor(principal, actorId, reason),
      ),
    );
  }

  public async createPermissionRequest(
    principal: Principal,
    action: string,
    resourceType: string,
    resourceId: string | null,
    context: PermissionRequestContext = {},
  ) {
    return this.runEffect(
      Effect.flatMap(PermissionRequestService, (svc) =>
        svc.createPermissionRequest({ principal, action, resourceType, resourceId, context }),
      ),
    );
  }

  public async resolvePermissionRequest(
    principal: Principal,
    requestId: string,
    approve: boolean,
    options: ApprovalOptions = {},
  ) {
    return this.runEffect(
      Effect.flatMap(PermissionRequestService, (svc) =>
        svc.resolvePermissionRequest({ principal, requestId, approve, options }),
      ),
    );
  }

  public async checkGrant(orgId: string, actorId: string, capability: string) {
    return this.runEffect(
      Effect.flatMap(GrantService, (svc) => svc.checkGrant(orgId, actorId, capability)),
    );
  }

  public async checkGrantForPrincipal(principal: Principal, actorId: string, capability: string) {
    return this.runEffect(
      Effect.flatMap(GrantService, (svc) =>
        svc.checkGrantForPrincipal(principal, actorId, capability),
      ),
    );
  }

  public async listActorEffectiveGrants(principal: Principal, actorId: string) {
    return this.runEffect(
      Effect.flatMap(GrantService, (svc) => svc.listActorEffectiveGrants(principal, actorId)),
    );
  }

  public async listOpenPermissionRequests(principal: Principal, actorId?: string) {
    return this.runEffect(
      Effect.flatMap(PermissionRequestService, (svc) =>
        svc.listOpenPermissionRequests(principal, actorId),
      ),
    );
  }

  public async getPermissionRequest(principal: Principal, requestId: string) {
    return this.runEffect(
      Effect.flatMap(PermissionRequestService, (svc) =>
        svc.getPermissionRequest(principal, requestId),
      ),
    );
  }

  public async registerArtifact(principal: Principal, input: RegisterArtifactInput) {
    return this.runEffect(
      Effect.flatMap(ArtifactService, (svc) => svc.registerArtifact(principal, input)),
    );
  }

  public async getArtifactMetadata(principal: Principal, artifactId: string) {
    return this.runEffect(
      Effect.flatMap(ArtifactService, (svc) => svc.getArtifactMetadata(principal, artifactId)),
    );
  }

  public async downloadArtifact(principal: Principal, artifactId: string) {
    return this.runEffect(
      Effect.flatMap(ArtifactService, (svc) => svc.downloadArtifact(principal, artifactId)),
    );
  }

  public async listArtifacts(
    principal: Principal,
    streamId: string,
    options?: { readonly streamType?: StreamType; readonly includeDeleted?: boolean },
  ) {
    return this.runEffect(
      Effect.flatMap(ArtifactService, (svc) => svc.listArtifacts(principal, streamId, options)),
    );
  }

  public async deleteArtifact(principal: Principal, artifactId: string, reason = "") {
    return this.runEffect(
      Effect.flatMap(ArtifactService, (svc) => svc.deleteArtifact(principal, artifactId, reason)),
    );
  }

  public async recordMemoryPromotion(
    principal: Principal,
    input: {
      readonly memoryId: string;
      readonly sourceStreamId: string;
      readonly sourceStreamType: StreamType;
      readonly summary?: string;
    },
  ) {
    return this.runEffect(
      Effect.flatMap(ClientService, (svc) => svc.recordMemoryPromotion(principal, input)),
    );
  }

  public async registerCommand(
    principal: Principal,
    input: {
      readonly name: string;
      readonly description?: string;
      readonly argsSchema?: JsonObject;
      readonly channelId?: string | null;
    },
  ) {
    return this.runEffect(
      Effect.flatMap(CommandService, (svc) => svc.registerCommand(principal, input)),
    );
  }

  public async listCommands(principal: Principal, channelId?: string | null) {
    return this.runEffect(
      Effect.flatMap(CommandService, (svc) => svc.listCommands(principal, channelId)),
    );
  }

  public async deleteCommand(principal: Principal, commandId: string) {
    return this.runEffect(
      Effect.flatMap(CommandService, (svc) => svc.deleteCommand(principal, commandId)),
    );
  }

  public async auditRows(
    orgId: string,
    options?: { readonly actorId?: string; readonly limit?: number },
  ) {
    return this.runEffect(Effect.flatMap(AuditService, (svc) => svc.auditRows(orgId, options)));
  }

  public async verifyAuditChain(orgId: string) {
    return this.runEffect(Effect.flatMap(AuditService, (svc) => svc.verifyAuditChain(orgId)));
  }
}
