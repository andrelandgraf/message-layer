import { Predicate, Result, Schema } from "effect";
import { JsonRecordSchema, formatSchemaError } from "../../core/schemas.js";
import type { JsonObject } from "../../core/schemas.js";
import { ValidationError } from "../../types.js";

const NullableString = Schema.NullOr(Schema.String);
const StringOrFiniteIdSchema = Schema.Union([Schema.Finite, Schema.String]);

export const TELEGRAM_BRIDGE_SCHEMA_SQL: readonly string[] = [
  `CREATE TABLE IF NOT EXISTS telegram_bridge_setups (
    id TEXT PRIMARY KEY,
    org_id TEXT NOT NULL,
    human_actor_id TEXT NOT NULL,
    channel_id TEXT NOT NULL,
    bot_token_encrypted TEXT NOT NULL,
    bot_id TEXT NOT NULL,
    bot_username TEXT,
    status TEXT NOT NULL CHECK (status IN ('pending_bind','active','disabled','error')),
    bound_chat_id TEXT,
    bound_chat_type TEXT,
    auto_bind_on_first_message INTEGER NOT NULL DEFAULT 1,
    webhook_secret_salt TEXT NOT NULL,
    last_error TEXT,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    disabled_at TEXT,
    FOREIGN KEY (org_id) REFERENCES organizations(id) ON DELETE CASCADE,
    FOREIGN KEY (human_actor_id) REFERENCES actors(id) ON DELETE CASCADE,
    FOREIGN KEY (channel_id) REFERENCES channels(id) ON DELETE CASCADE
  )`,
  "CREATE INDEX IF NOT EXISTS idx_telegram_bridge_setups_org ON telegram_bridge_setups(org_id, created_at)",
  "CREATE INDEX IF NOT EXISTS idx_telegram_bridge_setups_channel ON telegram_bridge_setups(org_id, channel_id)",
  "CREATE INDEX IF NOT EXISTS idx_telegram_bridge_setups_human ON telegram_bridge_setups(org_id, human_actor_id)",
  "CREATE INDEX IF NOT EXISTS idx_telegram_bridge_setups_bot_chat ON telegram_bridge_setups(bot_id, bound_chat_id, status)",
  `CREATE TABLE IF NOT EXISTS telegram_bridge_inbound_updates (
    id TEXT PRIMARY KEY,
    setup_id TEXT NOT NULL,
    telegram_update_id BIGINT NOT NULL,
    telegram_message_id BIGINT,
    status TEXT NOT NULL CHECK (status IN ('accepted','ignored','denied','error')),
    message_id TEXT,
    error_message TEXT,
    received_at TEXT NOT NULL,
    UNIQUE (setup_id, telegram_update_id),
    FOREIGN KEY (setup_id) REFERENCES telegram_bridge_setups(id) ON DELETE CASCADE
  )`,
  "CREATE INDEX IF NOT EXISTS idx_telegram_bridge_inbound_setup ON telegram_bridge_inbound_updates(setup_id, received_at)",
  `CREATE TABLE IF NOT EXISTS telegram_bridge_outbound_deliveries (
    id TEXT PRIMARY KEY,
    setup_id TEXT NOT NULL,
    source_message_id TEXT NOT NULL,
    telegram_chat_id TEXT NOT NULL,
    telegram_message_id TEXT,
    attempt_count INTEGER NOT NULL DEFAULT 0,
    last_error TEXT,
    status TEXT NOT NULL CHECK (status IN ('sent','failed')),
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    UNIQUE (setup_id, source_message_id),
    FOREIGN KEY (setup_id) REFERENCES telegram_bridge_setups(id) ON DELETE CASCADE
  )`,
  "CREATE INDEX IF NOT EXISTS idx_telegram_bridge_outbound_setup ON telegram_bridge_outbound_deliveries(setup_id, created_at)",
];

export const TelegramBridgeSetupRowSchema = Schema.Struct({
  id: Schema.String,
  org_id: Schema.String,
  human_actor_id: Schema.String,
  channel_id: Schema.String,
  bot_token_encrypted: Schema.String,
  bot_id: Schema.String,
  bot_username: NullableString,
  status: Schema.Literals(["pending_bind", "active", "disabled", "error"]),
  bound_chat_id: NullableString,
  bound_chat_type: NullableString,
  auto_bind_on_first_message: Schema.Finite,
  webhook_secret_salt: Schema.String,
  last_error: NullableString,
  created_at: Schema.String,
  updated_at: Schema.String,
  disabled_at: NullableString,
});

export type TelegramBridgeSetupRow = typeof TelegramBridgeSetupRowSchema.Type;

export const ActiveTelegramSetupRowSchema = Schema.Struct({
  ...TelegramBridgeSetupRowSchema.fields,
  bound_chat_id: Schema.String,
});

export type ActiveTelegramSetupRow = typeof ActiveTelegramSetupRowSchema.Type;

export const MessagePartRowSchema = Schema.Struct({
  part_type: Schema.String,
  payload_json: Schema.Union([Schema.String, JsonRecordSchema, Schema.Null]),
});

export type MessagePartRow = typeof MessagePartRowSchema.Type;

export const CreateSetupBodySchema = Schema.Struct({
  humanActorId: Schema.String.check(Schema.isMinLength(1)),
  channelId: Schema.String.check(Schema.isMinLength(1)),
  botToken: Schema.String.check(Schema.isMinLength(8)),
  autoBindOnFirstMessage: Schema.optional(Schema.Boolean),
});

export const SetupIdParamSchema = Schema.Struct({
  setupId: Schema.String.check(Schema.isMinLength(1)),
});

export const TelegramGetMeResultSchema = Schema.Struct({
  id: StringOrFiniteIdSchema,
  username: Schema.NullOr(Schema.String).pipe(Schema.optional),
});

export const TelegramSendMessageResultSchema = Schema.Struct({
  message_id: StringOrFiniteIdSchema,
});

export const TelegramUpdateSchema = Schema.Struct({
  update_id: Schema.Int,
  message: Schema.optional(
    Schema.Struct({
      message_id: Schema.Int,
      text: Schema.optional(Schema.String),
      caption: Schema.optional(Schema.String),
      chat: Schema.Struct({
        id: StringOrFiniteIdSchema,
        type: Schema.String,
      }),
    }),
  ),
});

export type TelegramUpdate = typeof TelegramUpdateSchema.Type;

export const decodeJsonString = <A, I>(schema: Schema.Codec<A, I>, raw: string): A => {
  const result = Schema.decodeResult(Schema.fromJsonString(schema))(raw);

  if (Result.isFailure(result)) {
    throw new ValidationError(formatSchemaError(result.failure));
  }

  return result.success;
};

export const decodeParams = <A, I>(
  schema: Schema.Codec<A, I>,
  params: Readonly<Record<string, string>>,
): A => {
  const result = Schema.decodeUnknownResult(schema)(params);

  if (Result.isFailure(result)) {
    throw new ValidationError(formatSchemaError(result.failure));
  }

  return result.success;
};

export const buildWebhookUrl = (
  publicBaseUrl: string,
  mountPath: string,
  setupId: string,
): string => `${publicBaseUrl.replace(/\/+$/u, "")}${mountPath}/webhook/${setupId}`;

export const setupView = (
  row: TelegramBridgeSetupRow,
  publicBaseUrl: string,
  mountPath: string,
) => ({
  setupId: row.id,
  orgId: row.org_id,
  humanActorId: row.human_actor_id,
  channelId: row.channel_id,
  bot: {
    id: row.bot_id,
    username: row.bot_username,
  },
  status: row.status,
  boundChatId: row.bound_chat_id,
  boundChatType: row.bound_chat_type,
  autoBindOnFirstMessage: row.auto_bind_on_first_message === 1,
  lastError: row.last_error,
  createdAt: row.created_at,
  updatedAt: row.updated_at,
  disabledAt: row.disabled_at,
  webhookUrl: buildWebhookUrl(publicBaseUrl, mountPath, row.id),
});

const extractPartText = (raw: string | JsonObject | null): string => {
  if (raw === null) {
    return "";
  }

  const decoded = Predicate.isString(raw)
    ? Schema.decodeResult(Schema.fromJsonString(JsonRecordSchema))(raw)
    : Result.succeed(raw);

  if (Result.isFailure(decoded)) {
    return "";
  }

  const { text } = decoded.success;

  return Predicate.isString(text) ? text.trim() : "";
};

export const composeTelegramText = (rows: readonly MessagePartRow[]): string => {
  const textParts = rows.flatMap((row) => {
    if (row.part_type !== "text") {
      return [];
    }

    const text = extractPartText(row.payload_json);

    return text.length > 0 ? [text] : [];
  });

  const merged =
    textParts.length > 0
      ? textParts.join("\n\n")
      : "[message contains non-text parts; view in message-layer]";

  return merged.length <= 4096 ? merged : `${merged.slice(0, 4093)}...`;
};
