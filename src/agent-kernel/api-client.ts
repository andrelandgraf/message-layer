import { Result, Schema } from "effect";
import { formatSchemaError } from "../core/schemas.js";
import type { JsonObject } from "../core/schemas.js";
import type { KernelPrincipal } from "./types.js";

export type MessagePart =
  | { readonly type: "text"; readonly payload: { readonly text: string } }
  | {
      readonly type: "tool_call";
      readonly payload: {
        readonly toolCallId: string;
        readonly toolName: string;
        readonly args: unknown;
      };
    }
  | {
      readonly type: "tool_result";
      readonly payload: {
        readonly toolCallId: string;
        readonly toolName: string;
        readonly content: string;
        readonly isError: boolean;
      };
    }
  | {
      readonly type: "approval_request";
      readonly payload: {
        readonly requestId: string;
        readonly toolName: string;
        readonly toolCallId: string;
        readonly args: unknown;
      };
    }
  | {
      readonly type: "approval_response";
      readonly payload: {
        readonly requestId: string;
        readonly approved: boolean;
        readonly notes?: string;
      };
    }
  | { readonly type: "artifact"; readonly payload: JsonObject };

export type AppendMessageInput = {
  readonly streamId: string;
  readonly streamType: "channel" | "thread";
  readonly parts: readonly MessagePart[];
  readonly idempotencyKey: string;
};

export type PermissionRequestInput = {
  readonly action: string;
  readonly resourceType: string;
  readonly resourceId: string | null;
};

type PostBody =
  | AppendMessageInput
  | PermissionRequestInput
  | { readonly approve: boolean; readonly notes: string };

const AppendMessageResponseSchema = Schema.Struct({
  messageId: Schema.String,
  streamSeq: Schema.Finite,
  idempotent: Schema.Boolean,
});

const PermissionRequestResponseSchema = Schema.Struct({
  requestId: Schema.String,
});

const HasGrantResponseSchema = Schema.Struct({
  hasGrant: Schema.Boolean,
});

const formatErrorPayload = (text: string): string => {
  if (text.length === 0) {
    return "{}";
  }

  try {
    return JSON.stringify(JSON.parse(text));
  } catch {
    return JSON.stringify(text);
  }
};

const decodeJsonResponse = <A, I>(path: string, text: string, schema: Schema.Codec<A, I>): A => {
  const raw = text.length === 0 ? "{}" : text;
  const decoded = Schema.decodeResult(Schema.fromJsonString(schema))(raw);

  if (Result.isFailure(decoded)) {
    throw new Error(`Invalid response from ${path}: ${formatSchemaError(decoded.failure)}`);
  }

  return decoded.success;
};

export class MessageLayerApiClient {
  private readonly baseUrl: string;
  private readonly principal: KernelPrincipal;

  constructor(baseUrl: string, principal: KernelPrincipal) {
    this.baseUrl = baseUrl;
    this.principal = principal;
  }

  private headers(): Headers {
    return new Headers({
      "content-type": "application/json",
      "x-principal": JSON.stringify(this.principal),
    });
  }

  private async getJson<A, I>(path: string, schema: Schema.Codec<A, I>): Promise<A> {
    const res = await fetch(`${this.baseUrl}${path}`, {
      method: "GET",
      headers: this.headers(),
    });

    const text = await res.text();

    if (!res.ok) {
      throw new Error(`HTTP ${res.status}: ${formatErrorPayload(text)}`);
    }

    return decodeJsonResponse(path, text, schema);
  }

  private async postJson<A, I>(
    path: string,
    schema: Schema.Codec<A, I>,
    body: PostBody,
  ): Promise<A> {
    const res = await fetch(`${this.baseUrl}${path}`, {
      method: "POST",
      headers: this.headers(),
      body: JSON.stringify(body),
    });

    const text = await res.text();

    if (!res.ok) {
      throw new Error(`HTTP ${res.status}: ${formatErrorPayload(text)}`);
    }

    return decodeJsonResponse(path, text, schema);
  }

  private async postVoid(path: string, body: PostBody): Promise<void> {
    const res = await fetch(`${this.baseUrl}${path}`, {
      method: "POST",
      headers: this.headers(),
      body: JSON.stringify(body),
    });

    if (!res.ok) {
      const text = await res.text();

      throw new Error(`HTTP ${res.status}: ${formatErrorPayload(text)}`);
    }
  }

  async appendMessage(
    input: AppendMessageInput,
  ): Promise<{ messageId: string; streamSeq: number; idempotent: boolean }> {
    return this.postJson("/v1/messages", AppendMessageResponseSchema, input);
  }

  async createPermissionRequest(input: PermissionRequestInput): Promise<{ requestId: string }> {
    return this.postJson("/v1/permission-requests", PermissionRequestResponseSchema, input);
  }

  async resolvePermissionRequest(requestId: string, approve: boolean, notes = ""): Promise<void> {
    await this.postVoid(`/v1/permission-requests/${requestId}/resolve`, { approve, notes });
  }

  async hasGrant(actorId: string, capability: string): Promise<boolean> {
    try {
      const qs = new URLSearchParams({ actorId, capability }).toString();

      const result = await this.getJson(`/v1/grants/check?${qs}`, HasGrantResponseSchema);

      return result.hasGrant;
    } catch {
      return false;
    }
  }
}
