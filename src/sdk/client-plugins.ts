import { Schema } from "effect";
import {
  MemoryHitSchema,
  MemoryUnitSchema,
  SearchHitSchema,
  SearchSuggestionSchema,
  WebhookSubscriptionSchema,
} from "./schemas.js";
import type { SdkTransport } from "./transport.js";
import type {
  MemoryHit,
  MemoryUnit,
  SearchEntityType,
  SearchHit,
  SearchSuggestion,
  WebhookSubscription,
  WebhookSubscriptionInput,
} from "./types.js";

const MemoryUnitsResponseSchema = Schema.Struct({
  units: Schema.Array(MemoryUnitSchema),
});

const MemoryUnitResponseSchema = Schema.Struct({
  unit: MemoryUnitSchema,
});

const MemorySearchResponseSchema = Schema.Struct({
  query: Schema.String,
  hits: Schema.Array(MemoryHitSchema),
});

const SearchResponseSchema = Schema.Struct({
  query: Schema.String,
  hits: Schema.Array(SearchHitSchema),
});

const SearchSuggestResponseSchema = Schema.Struct({
  query: Schema.String,
  suggestions: Schema.Array(SearchSuggestionSchema),
});

const WebhookSubscriptionsResponseSchema = Schema.Struct({
  subscriptions: Schema.Array(WebhookSubscriptionSchema),
});

const CreateWebhookSubscriptionResponseSchema = Schema.Struct({
  subscriptionId: Schema.String,
});

export const listMemoryUnits = async (
  transport: SdkTransport,
  streamId: string,
): Promise<MemoryUnit[]> => {
  const result = await transport.requestJson(
    `/v1/memory?streamId=${encodeURIComponent(streamId)}`,
    MemoryUnitsResponseSchema,
  );

  return [...result.units];
};

export const listPromotedMemoryUnits = async (transport: SdkTransport): Promise<MemoryUnit[]> => {
  const result = await transport.requestJson(
    "/v1/memory?promoted=true",
    MemoryUnitsResponseSchema,
  );

  return [...result.units];
};

export const searchMemoryUnits = async (
  transport: SdkTransport,
  query: string,
  options?: { readonly streamId?: string; readonly limit?: number },
): Promise<{ query: string; hits: MemoryHit[] }> => {
  const params = new URLSearchParams({ q: query });

  if (options?.streamId !== undefined && options.streamId.length > 0) {
    params.set("streamId", options.streamId);
  }

  if (options?.limit !== undefined) {
    params.set("limit", String(options.limit));
  }

  const result = await transport.requestJson(
    `/v1/memory/search?${params.toString()}`,
    MemorySearchResponseSchema,
  );

  return { query: result.query, hits: [...result.hits] };
};

export const getMemoryUnit = async (
  transport: SdkTransport,
  memoryId: string,
): Promise<MemoryUnit> => {
  const result = await transport.requestJson(`/v1/memory/${memoryId}`, MemoryUnitResponseSchema);

  return result.unit;
};

export const promoteMemoryUnit = async (
  transport: SdkTransport,
  memoryId: string,
  summary?: string,
): Promise<MemoryUnit> => {
  const result = await transport.requestJson(
    `/v1/memory/${memoryId}/promote`,
    MemoryUnitResponseSchema,
    {
      method: "POST",
      body: { summary },
    },
  );

  return result.unit;
};

export const searchEntities = async (
  transport: SdkTransport,
  query: string,
  options?: {
    readonly entityTypes?: readonly SearchEntityType[];
    readonly streamId?: string;
    readonly actorType?: "human" | "agent" | "app";
    readonly limit?: number;
  },
): Promise<{ query: string; hits: SearchHit[] }> => {
  const params = new URLSearchParams({ q: query });

  if (options?.entityTypes !== undefined && options.entityTypes.length > 0) {
    params.set("entityTypes", options.entityTypes.join(","));
  }

  if (options?.streamId !== undefined && options.streamId.length > 0) {
    params.set("streamId", options.streamId);
  }

  if (options?.actorType !== undefined) {
    params.set("actorType", options.actorType);
  }

  if (options?.limit !== undefined) {
    params.set("limit", String(options.limit));
  }

  const result = await transport.requestJson(
    `/v1/search?${params.toString()}`,
    SearchResponseSchema,
  );

  return { query: result.query, hits: [...result.hits] };
};

export const suggestEntities = async (
  transport: SdkTransport,
  query: string,
  options?: { readonly limit?: number },
): Promise<{ query: string; suggestions: SearchSuggestion[] }> => {
  const params = new URLSearchParams({ q: query });

  if (options?.limit !== undefined) {
    params.set("limit", String(options.limit));
  }

  const result = await transport.requestJson(
    `/v1/search/suggest?${params.toString()}`,
    SearchSuggestResponseSchema,
  );

  return { query: result.query, suggestions: [...result.suggestions] };
};

export const listWebhookSubscriptionsOp = async (
  transport: SdkTransport,
): Promise<WebhookSubscription[]> => {
  const result = await transport.requestJson(
    "/v1/webhooks/subscriptions?includeDisabled=true",
    WebhookSubscriptionsResponseSchema,
  );

  return [...result.subscriptions];
};

export const createWebhookSubscriptionOp = async (
  transport: SdkTransport,
  input: WebhookSubscriptionInput,
): Promise<{ subscriptionId: string }> =>
  transport.requestJson("/v1/webhooks/subscriptions", CreateWebhookSubscriptionResponseSchema, {
    method: "POST",
    body: {
      endpoint: input.endpoint,
      eventTypes: input.eventTypes,
      streamId: input.streamId ?? null,
      secret: input.secret,
    },
  });

export const setWebhookSubscriptionEnabledOp = async (
  transport: SdkTransport,
  subscriptionId: string,
  enabled: boolean,
): Promise<void> => {
  await transport.requestVoid(`/v1/webhooks/subscriptions/${subscriptionId}`, {
    method: "PATCH",
    body: { enabled },
  });
};
