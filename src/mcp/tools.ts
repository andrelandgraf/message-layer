import { Schema } from "effect";
import { Tool, Toolkit } from "effect/ai";
import {
  ActorTypeSchema,
  JsonRecordSchema,
  MessagePartTypeSchema,
  NonNegativeIntSchema,
  PermissionRequestStatusSchema,
  PositiveIntSchema,
  StreamTypeSchema,
  VisibilitySchema,
} from "../core/schemas.js";
import { CurrentPrincipal, McpToolError } from "./principal.js";

const NullableString = Schema.NullOr(Schema.String);

const ChannelSummarySchema = Schema.Struct({
  id: Schema.String,
  name: Schema.String,
  visibility: VisibilitySchema,
  createdByActorId: Schema.String,
  createdAt: Schema.String,
});

const ThreadSummarySchema = Schema.Struct({
  id: Schema.String,
  parentMessageId: Schema.String,
  visibility: VisibilitySchema,
  createdByActorId: Schema.String,
  createdAt: Schema.String,
});

const MessagePartRecordSchema = Schema.Struct({
  index: Schema.Finite,
  type: MessagePartTypeSchema,
  payload: JsonRecordSchema,
});

const MessageRecordSchema = Schema.Struct({
  id: Schema.String,
  streamSeq: Schema.Finite,
  actorId: Schema.String,
  createdAt: Schema.String,
  redacted: Schema.Boolean,
  redactedAt: NullableString,
  parts: Schema.Array(MessagePartRecordSchema),
});

const CursorRecordSchema = Schema.Struct({
  lastSeenSeq: Schema.Finite,
  lastAckSeq: Schema.Finite,
  updatedAt: Schema.String,
});

const ActorSummarySchema = Schema.Struct({
  actorId: Schema.String,
  actorType: ActorTypeSchema,
  displayName: Schema.String,
  createdAt: Schema.String,
});

const OpenPermissionRequestSchema = Schema.Struct({
  requestId: Schema.String,
  actorId: Schema.String,
  action: Schema.String,
  resourceType: Schema.String,
  resourceId: NullableString,
  context: JsonRecordSchema,
  createdAt: Schema.String,
});

const ResolvePermissionRequestResultSchema = Schema.Struct({
  status: PermissionRequestStatusSchema,
  grantId: NullableString,
  commandId: NullableString,
});

export const WhoAmITool = Tool.make("whoami", {
  description: "Return the authenticated caller principal (actorId, orgId, scopes, provider).",
  parameters: Tool.EmptyParams,
  success: Schema.Struct({
    actorId: Schema.String,
    orgId: Schema.String,
    scopes: Schema.Array(Schema.String),
    provider: Schema.String,
  }),
  failure: McpToolError,
  dependencies: [CurrentPrincipal],
}).annotate(Tool.Readonly, true);

export const ListChannelsTool = Tool.make("list_channels", {
  description: "List channels visible to the authenticated caller in their organization.",
  parameters: Tool.EmptyParams,
  success: Schema.Struct({
    channels: Schema.Array(ChannelSummarySchema),
  }),
  failure: McpToolError,
  dependencies: [CurrentPrincipal],
}).annotate(Tool.Readonly, true);

export const CreateChannelTool = Tool.make("create_channel", {
  description: "Create a new channel in the organization.",
  parameters: Schema.Struct({
    name: Schema.NonEmptyString,
    visibility: Schema.optional(VisibilitySchema),
  }),
  success: Schema.Struct({
    channelId: Schema.String,
  }),
  failure: McpToolError,
  dependencies: [CurrentPrincipal],
}).annotate(Tool.Destructive, false);

export const ListThreadsTool = Tool.make("list_threads", {
  description: "List visible threads inside a channel.",
  parameters: Schema.Struct({
    channelId: Schema.NonEmptyString,
  }),
  success: Schema.Struct({
    threads: Schema.Array(ThreadSummarySchema),
  }),
  failure: McpToolError,
  dependencies: [CurrentPrincipal],
}).annotate(Tool.Readonly, true);

export const CreateThreadTool = Tool.make("create_thread", {
  description: "Create a thread anchored on an existing message in a channel.",
  parameters: Schema.Struct({
    channelId: Schema.NonEmptyString,
    parentMessageId: Schema.NonEmptyString,
    visibility: Schema.optional(VisibilitySchema),
  }),
  success: Schema.Struct({
    threadId: Schema.String,
  }),
  failure: McpToolError,
  dependencies: [CurrentPrincipal],
}).annotate(Tool.Destructive, false);

export const ListMessagesTool = Tool.make("list_messages", {
  description: "Read messages from a channel or thread stream, optionally after a sequence number.",
  parameters: Schema.Struct({
    streamId: Schema.NonEmptyString,
    streamType: Schema.optional(StreamTypeSchema),
    afterSeq: Schema.optional(NonNegativeIntSchema),
    limit: Schema.optional(PositiveIntSchema),
  }),
  success: Schema.Struct({
    messages: Schema.Array(MessageRecordSchema),
  }),
  failure: McpToolError,
  dependencies: [CurrentPrincipal],
}).annotate(Tool.Readonly, true);

export const PostMessageTool = Tool.make("post_message", {
  description:
    "Append a message to a channel or thread stream. Reuse the same idempotencyKey when retrying to avoid duplicate messages. If the caller lacks permission and autoRequestOnDeny is enabled, creates a permission request instead.",
  parameters: Schema.Struct({
    streamId: Schema.NonEmptyString,
    streamType: Schema.optional(StreamTypeSchema),
    text: Schema.NonEmptyString,
    metadata: Schema.optional(JsonRecordSchema),
    idempotencyKey: Schema.NonEmptyString,
    autoRequestOnDeny: Schema.optional(Schema.Boolean),
  }),
  success: Schema.Struct({
    status: Schema.Literals(["appended", "pending_approval"]),
    messageId: Schema.optional(Schema.String),
    streamSeq: Schema.optional(Schema.Finite),
    idempotent: Schema.optional(Schema.Boolean),
    requestId: Schema.optional(Schema.String),
    capability: Schema.optional(Schema.String),
    resourceType: Schema.optional(StreamTypeSchema),
    resourceId: Schema.optional(Schema.String),
  }),
  failure: McpToolError,
  dependencies: [CurrentPrincipal],
}).annotate(Tool.Destructive, false);

export const UpdateCursorTool = Tool.make("update_cursor", {
  description: "Update the caller's read and acknowledgment cursor on a stream.",
  parameters: Schema.Struct({
    streamId: Schema.NonEmptyString,
    lastSeenSeq: NonNegativeIntSchema,
    lastAckSeq: NonNegativeIntSchema,
  }),
  success: Schema.Struct({
    ok: Schema.Literal(true),
  }),
  failure: McpToolError,
  dependencies: [CurrentPrincipal],
})
  .annotate(Tool.Destructive, false)
  .annotate(Tool.Idempotent, true);

export const GetCursorTool = Tool.make("get_cursor", {
  description: "Read the caller's current cursor position on a stream.",
  parameters: Schema.Struct({
    streamId: Schema.NonEmptyString,
  }),
  success: Schema.Struct({
    cursor: Schema.NullOr(CursorRecordSchema),
  }),
  failure: McpToolError,
  dependencies: [CurrentPrincipal],
}).annotate(Tool.Readonly, true);

export const ListMembersTool = Tool.make("list_members", {
  description: "List actors (humans, agents, apps) in the caller's organization.",
  parameters: Tool.EmptyParams,
  success: Schema.Struct({
    members: Schema.Array(ActorSummarySchema),
  }),
  failure: McpToolError,
  dependencies: [CurrentPrincipal],
}).annotate(Tool.Readonly, true);

export const ListPermissionRequestsTool = Tool.make("list_permission_requests", {
  description: "List open permission requests visible to the caller.",
  parameters: Schema.Struct({
    actorId: Schema.optional(Schema.NonEmptyString),
  }),
  success: Schema.Struct({
    requests: Schema.Array(OpenPermissionRequestSchema),
  }),
  failure: McpToolError,
  dependencies: [CurrentPrincipal],
}).annotate(Tool.Readonly, true);

export const ResolvePermissionRequestTool = Tool.make("resolve_permission_request", {
  description: "Approve or deny an open permission request.",
  parameters: Schema.Struct({
    requestId: Schema.NonEmptyString,
    approve: Schema.Boolean,
    expiresAt: Schema.optional(NullableString),
    maxUses: PositiveIntSchema.pipe(Schema.NullOr, Schema.optional),
    notes: Schema.optional(Schema.String),
  }),
  success: Schema.Struct({
    result: ResolvePermissionRequestResultSchema,
  }),
  failure: McpToolError,
  dependencies: [CurrentPrincipal],
});

export const MessageLayerMcpToolkit = Toolkit.make(
  WhoAmITool,
  ListChannelsTool,
  CreateChannelTool,
  ListThreadsTool,
  CreateThreadTool,
  ListMessagesTool,
  PostMessageTool,
  UpdateCursorTool,
  GetCursorTool,
  ListMembersTool,
  ListPermissionRequestsTool,
  ResolvePermissionRequestTool,
);
