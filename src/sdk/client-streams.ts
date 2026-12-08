import { Schema } from "effect";
import {
  ActorSchema,
  AppendMessageWireResponseSchema,
  ChannelMemberSchema,
  ChannelSchema,
  CursorSchema,
  GrantRecordSchema,
  MessageRecordSchema,
  OrgMemberSchema,
  StreamEventSchema,
  ThreadSchema,
} from "./schemas.js";
import type { SdkTransport } from "./transport.js";
import type {
  Actor,
  AppendMessageInput,
  AppendMessageResult,
  Channel,
  ChannelMember,
  GrantRecord,
  MessageRecord,
  OrgMember,
  StreamEvent,
  Thread,
} from "./types.js";

const OrgIdResponseSchema = Schema.Struct({ orgId: Schema.String });
const ActorIdResponseSchema = Schema.Struct({ actorId: Schema.String });
const ActorsResponseSchema = Schema.Struct({ actors: Schema.Array(ActorSchema) });
const RevokeAllResponseSchema = Schema.Struct({ revokedGrantIds: Schema.Array(Schema.String) });
const GrantsResponseSchema = Schema.Struct({ grants: Schema.Array(GrantRecordSchema) });
const MembersResponseSchema = Schema.Struct({ members: Schema.Array(OrgMemberSchema) });
const ChannelsResponseSchema = Schema.Struct({ channels: Schema.Array(ChannelSchema) });
const ChannelIdResponseSchema = Schema.Struct({ channelId: Schema.String });
const ChannelMembersResponseSchema = Schema.Struct({ members: Schema.Array(ChannelMemberSchema) });
const ThreadsResponseSchema = Schema.Struct({ threads: Schema.Array(ThreadSchema) });
const ThreadIdResponseSchema = Schema.Struct({ threadId: Schema.String });
const MessagesResponseSchema = Schema.Struct({ messages: Schema.Array(MessageRecordSchema) });
const StreamEventsResponseSchema = Schema.Struct({ events: Schema.Array(StreamEventSchema) });
const CursorResponseSchema = Schema.Struct({ cursor: Schema.NullOr(CursorSchema) });

export const createOrgOp = async (
  transport: SdkTransport,
  name: string,
): Promise<{ orgId: string }> =>
  transport.requestJson("/v1/orgs", OrgIdResponseSchema, {
    method: "POST",
    body: { name },
    noAuth: true,
  });

export const deleteOrgOp = async (transport: SdkTransport, orgId: string): Promise<void> =>
  transport.requestVoid(`/v1/orgs/${orgId}`, { method: "DELETE" });

export const createActorOp = async (
  transport: SdkTransport,
  input: {
    readonly orgId: string;
    readonly displayName: string;
    readonly actorType: "human" | "agent" | "app";
  },
): Promise<{ actorId: string }> =>
  transport.requestJson("/v1/actors", ActorIdResponseSchema, {
    method: "POST",
    body: input,
    noAuth: true,
  });

export const listActorsOp = async (transport: SdkTransport): Promise<Actor[]> => {
  const result = await transport.requestJson("/v1/actors", ActorsResponseSchema);

  return [...result.actors];
};

export const revokeAllGrantsForActorOp = async (
  transport: SdkTransport,
  actorId: string,
  reason?: string,
): Promise<{ revokedGrantIds: string[] }> => {
  const result = await transport.requestJson(
    `/v1/actors/${actorId}/revoke-grants`,
    RevokeAllResponseSchema,
    { method: "POST", body: { reason: reason ?? "" } },
  );

  return { revokedGrantIds: [...result.revokedGrantIds] };
};

export const listActorGrantsOp = async (
  transport: SdkTransport,
  actorId: string,
): Promise<GrantRecord[]> => {
  const result = await transport.requestJson(
    `/v1/actors/${actorId}/grants`,
    GrantsResponseSchema,
  );

  return [...result.grants];
};

export const listMembersOp = async (transport: SdkTransport): Promise<OrgMember[]> => {
  const result = await transport.requestJson("/v1/members", MembersResponseSchema);

  return [...result.members];
};

export const listChannelsOp = async (transport: SdkTransport): Promise<Channel[]> => {
  const result = await transport.requestJson("/v1/channels", ChannelsResponseSchema);

  return [...result.channels];
};

export const createChannelOp = async (
  transport: SdkTransport,
  name: string,
  visibility: "public" | "private",
): Promise<{ channelId: string }> =>
  transport.requestJson("/v1/channels", ChannelIdResponseSchema, {
    method: "POST",
    body: { name, visibility },
  });

export const deleteChannelOp = async (transport: SdkTransport, channelId: string): Promise<void> =>
  transport.requestVoid(`/v1/channels/${channelId}`, { method: "DELETE" });

export const addChannelMemberOp = async (
  transport: SdkTransport,
  channelId: string,
  actorId: string,
  role: string,
): Promise<void> =>
  transport.requestVoid(`/v1/channels/${channelId}/members`, {
    method: "POST",
    body: { actorId, role },
  });

export const removeChannelMemberOp = async (
  transport: SdkTransport,
  channelId: string,
  actorId: string,
): Promise<void> =>
  transport.requestVoid(`/v1/channels/${channelId}/members/${actorId}`, { method: "DELETE" });

export const listChannelMembersOp = async (
  transport: SdkTransport,
  channelId: string,
): Promise<ChannelMember[]> => {
  const result = await transport.requestJson(
    `/v1/channels/${channelId}/members`,
    ChannelMembersResponseSchema,
  );

  return [...result.members];
};

export const listThreadsOp = async (
  transport: SdkTransport,
  channelId: string,
): Promise<Thread[]> => {
  const result = await transport.requestJson(
    `/v1/channels/${channelId}/threads`,
    ThreadsResponseSchema,
  );

  return [...result.threads];
};

export const createThreadOp = async (
  transport: SdkTransport,
  channelId: string,
  parentMessageId: string,
  visibility: "public" | "private",
): Promise<{ threadId: string }> =>
  transport.requestJson("/v1/threads", ThreadIdResponseSchema, {
    method: "POST",
    body: { channelId, parentMessageId, visibility },
  });

export const appendMessageOp = async (
  transport: SdkTransport,
  input: AppendMessageInput,
): Promise<AppendMessageResult> => {
  const result = await transport.requestJson("/v1/messages", AppendMessageWireResponseSchema, {
    method: "POST",
    body: {
      streamId: input.streamId,
      streamType: input.streamType,
      parts: input.parts,
      idempotencyKey: input.idempotencyKey,
      autoRequestOnDeny: input.autoRequestOnDeny,
    },
  });

  if (result.denied === true) {
    return {
      ok: false,
      denied: true,
      permissionRequestId: result.requestId ?? result.permissionRequestId ?? "",
      capability: result.capability ?? "message:append",
    };
  }

  return {
    ok: true,
    messageId: result.messageId ?? "",
    denied: false,
  };
};

export const listMessagesOp = async (
  transport: SdkTransport,
  streamId: string,
  options?: { readonly afterSeq?: number; readonly limit?: number },
): Promise<MessageRecord[]> => {
  const params = new URLSearchParams();

  if (options?.afterSeq !== undefined) {
    params.set("afterSeq", String(options.afterSeq));
  }

  if (options?.limit !== undefined) {
    params.set("limit", String(options.limit));
  }

  const qs = params.toString();

  const result = await transport.requestJson(
    `/v1/streams/${streamId}/messages${qs.length > 0 ? `?${qs}` : ""}`,
    MessagesResponseSchema,
  );

  return [...result.messages];
};

export const listStreamEventsOp = async (
  transport: SdkTransport,
  streamId: string,
  options?: { readonly fromSeq?: number },
): Promise<StreamEvent[]> => {
  const fromSeq = options?.fromSeq ?? 0;

  const result = await transport.requestJson(
    `/v1/streams/${streamId}/subscribe?fromSeq=${fromSeq}`,
    StreamEventsResponseSchema,
  );

  return [...result.events];
};

export const redactMessageOp = async (
  transport: SdkTransport,
  messageId: string,
  reason?: string,
): Promise<void> =>
  transport.requestVoid(`/v1/messages/${messageId}/redact`, {
    method: "POST",
    body: { reason: reason ?? "" },
  });

export const updateCursorOp = async (
  transport: SdkTransport,
  streamId: string,
  lastSeenSeq: number,
  lastAckSeq: number,
): Promise<void> =>
  transport.requestVoid("/v1/cursors", {
    method: "POST",
    body: { streamId, lastSeenSeq, lastAckSeq },
  });

export const getCursorOp = async (
  transport: SdkTransport,
  streamId: string,
): Promise<{ lastSeenSeq: number; lastAckSeq: number; updatedAt: string } | null> => {
  const res = await transport.requestJson(
    `/v1/streams/${streamId}/cursor`,
    CursorResponseSchema,
  );

  return res.cursor;
};
