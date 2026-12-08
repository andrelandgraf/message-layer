import { setTimeout as delay } from "node:timers/promises";
import { Predicate, Schema } from "effect";
import {
  ArtifactRecordSchema,
  AuditRowSchema,
  PermissionRequestRecordSchema,
  PermissionRequestSchema,
  RegisteredCommandSchema,
  ResolvePermissionRequestResultSchema,
} from "./schemas.js";
import { MessageLayerHttpError } from "./transport.js";
import type { SdkTransport } from "./transport.js";
import type {
  ArtifactRecord,
  AuditRow,
  CreateGrantInput,
  CreatePermissionRequestInput,
  PermissionRequest,
  PermissionRequestRecord,
  RegisterArtifactInput,
  RegisterCommandInput,
  RegisteredCommand,
  ResolveOptions,
  ResolvePermissionRequestResult,
  WaitForPermissionResolutionOptions,
} from "./types.js";

const GrantIdResponseSchema = Schema.Struct({ grantId: Schema.String });
const HasGrantResponseSchema = Schema.Struct({ hasGrant: Schema.Boolean });
const RequestIdResponseSchema = Schema.Struct({ requestId: Schema.String });
const RequestsResponseSchema = Schema.Struct({ requests: Schema.Array(PermissionRequestSchema) });
const RequestRecordResponseSchema = Schema.Struct({ request: PermissionRequestRecordSchema });

const RegisterCommandResponseSchema = Schema.Struct({
  commandId: Schema.String,
  requestId: Schema.String,
});

const CommandsResponseSchema = Schema.Struct({ commands: Schema.Array(RegisteredCommandSchema) });
const ArtifactResponseSchema = Schema.Struct({ artifact: ArtifactRecordSchema });
const ArtifactsResponseSchema = Schema.Struct({ artifacts: Schema.Array(ArtifactRecordSchema) });
const AuditRowsResponseSchema = Schema.Struct({ rows: Schema.Array(AuditRowSchema) });

export const createGrantOp = async (
  transport: SdkTransport,
  input: CreateGrantInput,
): Promise<{ grantId: string }> =>
  transport.requestJson("/v1/grants", GrantIdResponseSchema, {
    method: "POST",
    body: input,
  });

export const revokeGrantOp = async (transport: SdkTransport, grantId: string): Promise<void> =>
  transport.requestVoid(`/v1/grants/${grantId}/revoke`, { method: "POST" });

export const checkCapabilityOp = async (
  transport: SdkTransport,
  actorId: string,
  capability: string,
): Promise<boolean> => {
  const result = await transport.requestJson(
    `/v1/grants/check?actorId=${encodeURIComponent(actorId)}&capability=${encodeURIComponent(capability)}`,
    HasGrantResponseSchema,
  );

  return result.hasGrant;
};

export const createPermissionRequestOp = async (
  transport: SdkTransport,
  input: CreatePermissionRequestInput,
): Promise<{ requestId: string }> =>
  transport.requestJson("/v1/permission-requests", RequestIdResponseSchema, {
    method: "POST",
    body: {
      action: input.action,
      resourceType: input.resourceType,
      resourceId: input.resourceId,
      context: input.context ?? {},
    },
  });

export const listPermissionRequestsOp = async (
  transport: SdkTransport,
  actorId?: string,
): Promise<PermissionRequest[]> => {
  const query =
    actorId !== undefined && actorId.length > 0 ? `?actorId=${encodeURIComponent(actorId)}` : "";

  const result = await transport.requestJson(
    `/v1/permission-requests${query}`,
    RequestsResponseSchema,
  );

  return [...result.requests];
};

export const getPermissionRequestOp = async (
  transport: SdkTransport,
  requestId: string,
): Promise<PermissionRequestRecord | null> => {
  try {
    const result = await transport.requestJson(
      `/v1/permission-requests/${requestId}`,
      RequestRecordResponseSchema,
    );

    return result.request;
  } catch (error) {
    if (error instanceof MessageLayerHttpError && error.status === 404) {
      return null;
    }

    throw error;
  }
};

export const resolvePermissionRequestOp = async (
  transport: SdkTransport,
  requestId: string,
  approve: boolean,
  options?: ResolveOptions,
): Promise<ResolvePermissionRequestResult> =>
  transport.requestJson(
    `/v1/permission-requests/${requestId}/resolve`,
    ResolvePermissionRequestResultSchema,
    {
      method: "POST",
      body: {
        approve,
        notes: options?.notes ?? (approve ? "approved" : "denied"),
        expiresAt: options?.expiresAt ?? null,
        maxUses: options?.maxUses ?? null,
      },
    },
  );

export const waitForPermissionResolutionOp = async (
  transport: SdkTransport,
  requestId: string,
  options?: WaitForPermissionResolutionOptions,
): Promise<"open" | "approved" | "denied"> => {
  const timeoutMs = options?.timeoutMs ?? 300_000;
  const pollIntervalMs = options?.pollIntervalMs ?? 2000;
  const deadline = Date.now() + timeoutMs;

  const poll = async (): Promise<"open" | "approved" | "denied"> => {
    if (options?.signal?.aborted === true) {
      throw new Error("waitForPermissionResolution aborted");
    }

    const request = await getPermissionRequestOp(transport, requestId);

    if (request === null) {
      return "denied";
    }

    if (request.status === "approved" || request.status === "denied") {
      return request.status;
    }

    if (Date.now() >= deadline) {
      return "open";
    }

    try {
      await delay(pollIntervalMs, undefined, { signal: options?.signal });
    } catch {
      throw new Error("waitForPermissionResolution aborted");
    }

    return poll();
  };

  return poll();
};

export const registerCommandOp = async (
  transport: SdkTransport,
  input: RegisterCommandInput,
): Promise<{ commandId: string; requestId: string }> =>
  transport.requestJson("/v1/commands", RegisterCommandResponseSchema, {
    method: "POST",
    body: {
      name: input.name,
      description: input.description ?? null,
      argsSchema: input.argsSchema ?? {},
      channelId: input.channelId ?? null,
    },
  });

export const listCommandsOp = async (
  transport: SdkTransport,
  channelId?: string | null,
): Promise<RegisteredCommand[]> => {
  const query =
    channelId !== undefined && channelId !== null && channelId.length > 0
      ? `?channelId=${encodeURIComponent(channelId)}`
      : "";

  const result = await transport.requestJson(`/v1/commands${query}`, CommandsResponseSchema);

  return [...result.commands];
};

export const deleteCommandOp = async (transport: SdkTransport, commandId: string): Promise<void> =>
  transport.requestVoid(`/v1/commands/${commandId}`, { method: "DELETE" });

export const registerArtifactOp = async (
  transport: SdkTransport,
  input: RegisterArtifactInput,
): Promise<ArtifactRecord> => {
  const contentBase64 = Predicate.isString(input.content)
    ? input.content
    : Buffer.from(input.content).toString("base64");

  const result = await transport.requestJson("/v1/artifacts", ArtifactResponseSchema, {
    method: "POST",
    body: {
      streamId: input.streamId,
      streamType: input.streamType,
      filename: input.filename,
      contentType: input.contentType,
      contentBase64,
      sha256: input.sha256,
    },
  });

  return result.artifact;
};

export const listStreamArtifactsOp = async (
  transport: SdkTransport,
  streamId: string,
): Promise<ArtifactRecord[]> => {
  const result = await transport.requestJson(
    `/v1/streams/${streamId}/artifacts`,
    ArtifactsResponseSchema,
  );

  return [...result.artifacts];
};

export const fetchAuditRowsOp = async (
  transport: SdkTransport,
  options?: { readonly actorId?: string; readonly limit?: number },
): Promise<AuditRow[]> => {
  const params = new URLSearchParams();

  if (options?.actorId !== undefined && options.actorId.length > 0) {
    params.set("actorId", options.actorId);
  }

  if (options?.limit !== undefined && options.limit > 0) {
    params.set("limit", String(options.limit));
  }

  const qs = params.toString();

  const result = await transport.requestJson(
    `/v1/audit/rows${qs.length > 0 ? `?${qs}` : ""}`,
    AuditRowsResponseSchema,
  );

  return [...result.rows];
};
