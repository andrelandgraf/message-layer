import { Effect, Match } from "effect";
import { ChannelService } from "../core/channels.js";
import type { ChannelApi } from "../core/channels.js";
import type { MessageLayerDomainError } from "../core/errors.js";
import { MessageService } from "../core/messages.js";
import type { MessageApi } from "../core/messages.js";
import { OrgService } from "../core/orgs.js";
import type { OrgApi } from "../core/orgs.js";
import { PermissionRequestService } from "../core/permission-requests.js";
import type { PermissionRequestApi } from "../core/permission-requests.js";
import type { JsonObject, StreamType, Visibility } from "../core/schemas.js";
import { CurrentPrincipal, mapDomainErrorToMcpToolError } from "./principal.js";
import type { McpToolError } from "./principal.js";
import { MessageLayerMcpToolkit } from "./tools.js";

const logInternalToolError = (error: MessageLayerDomainError): Effect.Effect<void> =>
  Match.value(error).pipe(
    Match.tag("DatabaseError", "StorageError", "TransportError", (err) =>
      Effect.logError("MCP tool failed", {
        operation: err.operation,
        message: err.message,
      }),
    ),
    Match.orElse(() => Effect.void),
  );

// Match the HTTP transport's uninterruptible boundary so a client cancellation mid-commit
// cannot commit a row to Postgres while dropping its post-commit EventBus publish.
const mapToolFailure = <A, R>(
  effect: Effect.Effect<A, MessageLayerDomainError, R>,
): Effect.Effect<A, McpToolError, R> =>
  effect.pipe(
    Effect.tapError(logInternalToolError),
    Effect.mapError(mapDomainErrorToMcpToolError),
    Effect.uninterruptible,
  );

const buildTextPartPayload = (text: string, metadata: JsonObject | undefined): JsonObject =>
  metadata === undefined ? { text } : { text, metadata };

const makeChannelHandlers = (channelService: ChannelApi) => ({
  list_channels: Effect.fnUntraced(
    function* () {
      const principal = yield* CurrentPrincipal;
      const channels = yield* channelService.listChannels(principal);

      return { channels };
    },
    mapToolFailure,
  ),

  create_channel: Effect.fnUntraced(
    function* (params: { readonly name: string; readonly visibility?: Visibility | undefined }) {
      const principal = yield* CurrentPrincipal;

      const channelId = yield* channelService.createChannel(
        principal,
        params.name,
        params.visibility ?? "private",
      );

      return { channelId };
    },
    mapToolFailure,
  ),

  list_threads: Effect.fnUntraced(
    function* (params: { readonly channelId: string }) {
      const principal = yield* CurrentPrincipal;
      const threads = yield* channelService.listThreads(principal, params.channelId);

      return { threads };
    },
    mapToolFailure,
  ),

  create_thread: Effect.fnUntraced(
    function* (params: {
      readonly channelId: string;
      readonly parentMessageId: string;
      readonly visibility?: Visibility | undefined;
    }) {
      const principal = yield* CurrentPrincipal;

      const threadId = yield* channelService.createThread(
        principal,
        params.channelId,
        params.parentMessageId,
        params.visibility ?? "private",
      );

      return { threadId };
    },
    mapToolFailure,
  ),
});

const makeMessageHandlers = (messageService: MessageApi) => ({
  list_messages: Effect.fnUntraced(
    function* (params: {
      readonly streamId: string;
      readonly streamType?: StreamType | undefined;
      readonly afterSeq?: number | undefined;
      readonly limit?: number | undefined;
    }) {
      const principal = yield* CurrentPrincipal;

      const messages = yield* messageService.listMessages(principal, params.streamId, {
        streamType: params.streamType,
        afterSeq: params.afterSeq,
        limit: params.limit,
      });

      return { messages };
    },
    mapToolFailure,
  ),

  post_message: Effect.fnUntraced(
    function* (params: {
      readonly streamId: string;
      readonly streamType?: StreamType | undefined;
      readonly text: string;
      readonly metadata?: JsonObject | undefined;
      readonly idempotencyKey: string;
      readonly autoRequestOnDeny?: boolean | undefined;
    }) {
      const principal = yield* CurrentPrincipal;

      const result = yield* messageService.appendMessage(principal, {
        streamId: params.streamId,
        streamType: params.streamType ?? "channel",
        parts: [{ type: "text", payload: buildTextPartPayload(params.text, params.metadata) }],
        idempotencyKey: params.idempotencyKey,
        autoRequestOnDeny: params.autoRequestOnDeny,
      });

      if (result.denied === true) {
        return {
          status: "pending_approval" as const,
          requestId: result.requestId,
          capability: result.capability,
          resourceType: result.resourceType,
          resourceId: result.resourceId,
        };
      }

      return {
        status: "appended" as const,
        messageId: result.messageId,
        streamSeq: result.streamSeq,
        idempotent: result.idempotent,
      };
    },
    mapToolFailure,
  ),

  update_cursor: Effect.fnUntraced(
    function* (params: {
      readonly streamId: string;
      readonly lastSeenSeq: number;
      readonly lastAckSeq: number;
    }) {
      const principal = yield* CurrentPrincipal;

      yield* messageService.updateCursor(
        principal,
        params.streamId,
        params.lastSeenSeq,
        params.lastAckSeq,
      );

      return { ok: true as const };
    },
    mapToolFailure,
  ),

  get_cursor: Effect.fnUntraced(
    function* (params: { readonly streamId: string }) {
      const principal = yield* CurrentPrincipal;
      const cursor = yield* messageService.getCursor(principal, params.streamId);

      return { cursor };
    },
    mapToolFailure,
  ),
});

const makeOrgAndPermissionHandlers = (
  orgService: OrgApi,
  permissionService: PermissionRequestApi,
) => ({
  whoami: Effect.fnUntraced(function* () {
    const principal = yield* CurrentPrincipal;

    return {
      actorId: principal.actorId,
      orgId: principal.orgId,
      scopes: [...principal.scopes],
      provider: principal.provider,
    };
  }),

  list_members: Effect.fnUntraced(
    function* () {
      const principal = yield* CurrentPrincipal;
      const members = yield* orgService.listActorSummaries(principal);

      return { members };
    },
    mapToolFailure,
  ),

  list_permission_requests: Effect.fnUntraced(
    function* (params: { readonly actorId?: string | undefined }) {
      const principal = yield* CurrentPrincipal;

      const requests = yield* permissionService.listOpenPermissionRequests(
        principal,
        params.actorId,
      );

      return { requests };
    },
    mapToolFailure,
  ),

  resolve_permission_request: Effect.fnUntraced(
    function* (params: {
      readonly requestId: string;
      readonly approve: boolean;
      readonly expiresAt?: string | null | undefined;
      readonly maxUses?: number | null | undefined;
      readonly notes?: string | undefined;
    }) {
      const principal = yield* CurrentPrincipal;

      const result = yield* permissionService.resolvePermissionRequest({
        principal,
        requestId: params.requestId,
        approve: params.approve,
        options: {
          expiresAt: params.expiresAt,
          maxUses: params.maxUses,
          notes: params.notes,
        },
      });

      return { result };
    },
    mapToolFailure,
  ),
});

export const MessageLayerMcpHandlersLayer = MessageLayerMcpToolkit.toLayer(
  Effect.gen(function* () {
    const channelService = yield* ChannelService;
    const messageService = yield* MessageService;
    const orgService = yield* OrgService;
    const permissionService = yield* PermissionRequestService;

    return {
      ...makeOrgAndPermissionHandlers(orgService, permissionService),
      ...makeChannelHandlers(channelService),
      ...makeMessageHandlers(messageService),
    };
  }),
);
