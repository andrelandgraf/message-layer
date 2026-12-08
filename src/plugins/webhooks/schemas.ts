import { Result, Schema } from "effect";
import { JsonRecordSchema, formatSchemaError } from "../../core/schemas.js";
import { isWebhookSupportedEventType } from "../../event-support.js";
import { EventTypeSchema, ValidationError } from "../../types.js";
import type { DomainEvent, EventType } from "../../types.js";

const NullableString = Schema.NullOr(Schema.String);

export const WEBHOOK_SCHEMA_SQL: readonly string[] = [
  `CREATE TABLE IF NOT EXISTS webhook_subscriptions (
    id TEXT PRIMARY KEY,
    org_id TEXT NOT NULL,
    actor_id TEXT NOT NULL,
    endpoint TEXT NOT NULL,
    event_types_json TEXT NOT NULL,
    stream_id TEXT,
    secret TEXT,
    enabled INTEGER NOT NULL DEFAULT 1,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    FOREIGN KEY (org_id) REFERENCES organizations(id) ON DELETE CASCADE,
    FOREIGN KEY (actor_id) REFERENCES actors(id) ON DELETE CASCADE
  )`,
  "CREATE INDEX IF NOT EXISTS idx_webhook_subscriptions_org ON webhook_subscriptions(org_id, created_at)",
  "CREATE INDEX IF NOT EXISTS idx_webhook_subscriptions_stream ON webhook_subscriptions(org_id, stream_id)",
  `CREATE TABLE IF NOT EXISTS webhook_deliveries (
    id TEXT PRIMARY KEY,
    subscription_id TEXT NOT NULL,
    org_id TEXT NOT NULL,
    event_type TEXT NOT NULL,
    stream_id TEXT,
    status_code INTEGER,
    success INTEGER NOT NULL,
    response_body TEXT,
    error_message TEXT,
    created_at TEXT NOT NULL,
    FOREIGN KEY (subscription_id) REFERENCES webhook_subscriptions(id) ON DELETE CASCADE
  )`,
  "CREATE INDEX IF NOT EXISTS idx_webhook_deliveries_subscription ON webhook_deliveries(subscription_id, created_at)",
];

const UrlStringSchema = Schema.String.check(
  Schema.makeFilter((value) => {
    try {
      const parsed = new URL(value);

      return parsed.protocol === "http:" || parsed.protocol === "https:";
    } catch {
      return false;
    }
  }),
);

const WebhookEventTypeSchema = EventTypeSchema.check(
  Schema.makeFilter((eventType) => isWebhookSupportedEventType(eventType)),
);

export const CreateSubscriptionBodySchema = Schema.Struct({
  endpoint: UrlStringSchema,
  eventTypes: Schema.Array(WebhookEventTypeSchema).check(Schema.isMinLength(1)),
  streamId: Schema.String.check(Schema.isMinLength(1)).pipe(Schema.NullOr, Schema.optional),
  secret: Schema.optional(Schema.String.check(Schema.isMinLength(8), Schema.isMaxLength(256))),
});

export const UpdateSubscriptionBodySchema = Schema.Struct({
  enabled: Schema.Boolean,
});

export const BoolQuerySchema = Schema.optional(Schema.Literals(["true", "false"]));

export const WebhookSubscriptionListRowSchema = Schema.Struct({
  id: Schema.String,
  org_id: Schema.String,
  actor_id: Schema.String,
  endpoint: Schema.String,
  event_types_json: Schema.String,
  stream_id: NullableString,
  enabled: Schema.Finite,
  created_at: Schema.String,
});

export const WebhookSubscriptionRowSchema = Schema.Struct({
  id: Schema.String,
  org_id: Schema.String,
  actor_id: Schema.String,
  endpoint: Schema.String,
  event_types_json: Schema.String,
  stream_id: NullableString,
  secret: NullableString,
  enabled: Schema.Finite,
  created_at: Schema.String,
});

export type WebhookSubscriptionRow = typeof WebhookSubscriptionRowSchema.Type;

export const WebhookOwnerRowSchema = Schema.Struct({
  org_id: Schema.String,
  actor_id: Schema.String,
});

const DomainEventSchema = Schema.Struct({
  orgId: Schema.String,
  streamId: NullableString,
  streamSeq: Schema.NullOr(Schema.Finite),
  type: EventTypeSchema,
  payload: JsonRecordSchema,
  createdAt: Schema.String,
});

const WebhookBodySchema = Schema.Struct({
  event: DomainEventSchema,
});

export const decodeJsonStringOrThrow = <A, I>(schema: Schema.Codec<A, I>, raw: string): A => {
  const result = Schema.decodeResult(Schema.fromJsonString(schema))(raw);

  if (Result.isFailure(result)) {
    throw new ValidationError(formatSchemaError(result.failure));
  }

  return result.success;
};

export const decodeQueryOrThrow = <A, I>(
  schema: Schema.Codec<A, I>,
  value: string | undefined,
): A => {
  const result = Schema.decodeUnknownResult(schema)(value);

  if (Result.isFailure(result)) {
    throw new ValidationError(formatSchemaError(result.failure));
  }

  return result.success;
};

export const parseEventTypes = (raw: string): EventType[] => {
  const decoded = Schema.decodeResult(Schema.Unknown.pipe(Schema.Array, Schema.fromJsonString))(
    raw,
  );

  if (Result.isFailure(decoded)) {
    return [];
  }

  return decoded.success.flatMap((value) => {
    const item = Schema.decodeUnknownResult(EventTypeSchema)(value);

    return Result.isSuccess(item) ? [item.success] : [];
  });
};

export const webhookPayloadFromBody = (raw: string): { readonly event: DomainEvent | null } => {
  const decoded = Schema.decodeResult(Schema.fromJsonString(WebhookBodySchema))(raw);

  return Result.isSuccess(decoded) ? { event: decoded.success.event } : { event: null };
};
