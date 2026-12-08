import { randomUUID } from "node:crypto";
import { Result, Schema } from "effect";
import type { DbClient } from "../../db.js";
import type { HttpRouteContext } from "../../http/app.js";
import type { PluginRuntimeContext } from "../../plugins.js";
import type { Principal } from "../../types.js";
import { decodeFirstSqlRow } from "../sql-decode.js";
import { computeWebhookSecret, secureEquals } from "./crypto-api.js";
import {
  SetupIdParamSchema,
  TelegramBridgeSetupRowSchema,
  TelegramUpdateSchema,
} from "./schemas.js";
import type { TelegramBridgeSetupRow, TelegramUpdate } from "./schemas.js";

export type TelegramRuntimeConfig = {
  readonly mountPath: string;
  readonly telegramApiBaseUrl: string;
  readonly requestTimeoutMs: number;
  readonly publicBaseUrl: string;
  readonly webhookSecretSigningKey: string;
  readonly encryptionKey: Buffer;
};

export const loadSetupById = async (
  db: DbClient,
  setupId: string,
): Promise<TelegramBridgeSetupRow | null> => {
  const res = await db.query(
    `SELECT id,org_id,human_actor_id,channel_id,bot_token_encrypted,bot_id,bot_username,status,bound_chat_id,
            bound_chat_type,auto_bind_on_first_message,webhook_secret_salt,last_error,created_at,updated_at,disabled_at
       FROM telegram_bridge_setups
      WHERE id=?`,
    [setupId],
  );

  return decodeFirstSqlRow(TelegramBridgeSetupRowSchema, res.rows, "telegram_bridge_setups");
};

const updateInboundStatus = async (
  db: DbClient,
  input: {
    readonly setupId: string;
    readonly updateId: number;
    readonly status: "accepted" | "ignored" | "denied" | "error";
    readonly messageId?: string;
    readonly error?: string;
  },
): Promise<void> => {
  await db.query(
    `UPDATE telegram_bridge_inbound_updates
       SET status=?, message_id=?, error_message=?
     WHERE setup_id=? AND telegram_update_id=?`,
    [
      input.status,
      input.messageId ?? null,
      input.error ?? null,
      input.setupId,
      input.updateId,
    ],
  );
};

type InboundBindOutcome =
  | { readonly kind: "ok"; readonly chatId: string }
  | { readonly kind: "ignored"; readonly reason: string }
  | { readonly kind: "denied"; readonly reason: string };

const resolveBoundChat = async (
  db: DbClient,
  setup: TelegramBridgeSetupRow,
  chatId: string,
): Promise<InboundBindOutcome> => {
  if (setup.bound_chat_id !== null && setup.bound_chat_id.length > 0) {
    return setup.bound_chat_id === chatId
      ? { kind: "ok", chatId }
      : { kind: "ignored", reason: "chat-mismatch" };
  }

  if (setup.auto_bind_on_first_message !== 1) {
    return { kind: "denied", reason: "auto-bind-disabled" };
  }

  const conflict = await db.query(
    `SELECT id FROM telegram_bridge_setups
      WHERE bot_id=? AND bound_chat_id=? AND status='active' AND id<>?
      LIMIT 1`,
    [setup.bot_id, chatId, setup.id],
  );

  if (conflict.rows.length > 0) {
    return { kind: "ignored", reason: "chat-already-bound" };
  }

  await db.query(
    "UPDATE telegram_bridge_setups SET bound_chat_id=?, bound_chat_type='private', status='active', updated_at=?, last_error=NULL WHERE id=?",
    [chatId, new Date().toISOString(), setup.id],
  );

  return { kind: "ok", chatId };
};

type FinishInboundFn = (
  status: "accepted" | "ignored" | "denied" | "error",
  opts?: { readonly messageId?: string; readonly error?: string },
) => Promise<void>;

const validateInboundMessage = (
  parsedUpdate: TelegramUpdate,
):
  | { readonly ok: true; readonly messageId: number; readonly chatId: string; readonly text: string }
  | { readonly ok: false; readonly reason: string } => {
  const inboundMessage = parsedUpdate.message;

  if (inboundMessage === undefined) {
    return { ok: false, reason: "missing-message" };
  }

  if (inboundMessage.chat.type !== "private") {
    return { ok: false, reason: "unsupported-chat-type" };
  }

  const text = (inboundMessage.text ?? inboundMessage.caption ?? "").trim();

  if (text.length === 0) {
    return { ok: false, reason: "missing-text" };
  }

  return {
    ok: true,
    messageId: inboundMessage.message_id,
    chatId: String(inboundMessage.chat.id),
    text,
  };
};

const appendInboundTelegramMessage = async (
  c: HttpRouteContext,
  ctx: PluginRuntimeContext,
  input: {
    readonly setup: TelegramBridgeSetupRow;
    readonly updateId: number;
    readonly messageId: number;
    readonly chatId: string;
    readonly text: string;
    readonly finish: FinishInboundFn;
  },
): Promise<Response> => {
  const { setup } = input;

  const principal: Principal = {
    actorId: setup.human_actor_id,
    orgId: setup.org_id,
    scopes: [],
    provider: "bridge:telegram",
  };

  const append = await ctx.service.appendMessage(principal, {
    streamId: setup.channel_id,
    streamType: "channel",
    parts: [
      {
        type: "text",
        payload: {
          text: input.text,
          transport: "telegram",
          telegram: {
            setupId: setup.id,
            updateId: input.updateId,
            messageId: input.messageId,
            chatId: input.chatId,
          },
        },
      },
    ],
    idempotencyKey: `tg:${setup.id}:${input.updateId}:${input.messageId}`,
    autoRequestOnDeny: true,
  });

  if ("denied" in append && append.denied === true) {
    await input.finish("denied", { error: "message-append-denied" });

    return c.json({
      ok: true,
      denied: true,
      reason: "message-append-denied",
      requestId: append.requestId,
    });
  }

  await input.finish("accepted", { messageId: append.messageId });

  return c.json({ ok: true, messageId: append.messageId });
};

const processInboundUpdate = async (
  c: HttpRouteContext,
  ctx: PluginRuntimeContext,
  setup: TelegramBridgeSetupRow,
  parsedUpdate: TelegramUpdate,
): Promise<Response> => {
  const finish: FinishInboundFn = async (status, opts = {}) => {
    await updateInboundStatus(ctx.db, {
      setupId: setup.id,
      updateId: parsedUpdate.update_id,
      status,
      messageId: opts.messageId,
      error: opts.error,
    });
  };

  try {
    const validated = validateInboundMessage(parsedUpdate);

    if (!validated.ok) {
      await finish("ignored", { error: validated.reason });

      return c.json({ ok: true, ignored: true, reason: validated.reason });
    }

    const bind = await resolveBoundChat(ctx.db, setup, validated.chatId);

    if (bind.kind !== "ok") {
      await finish(bind.kind, { error: bind.reason });

      return bind.kind === "denied"
        ? c.json({ ok: true, denied: true, reason: bind.reason })
        : c.json({ ok: true, ignored: true, reason: bind.reason });
    }

    return await appendInboundTelegramMessage(c, ctx, {
      setup,
      updateId: parsedUpdate.update_id,
      messageId: validated.messageId,
      chatId: bind.chatId,
      text: validated.text,
      finish,
    });
  } catch (error) {
    const reason = error instanceof Error ? error.message : String(error);

    await finish("error", { error: reason });

    return c.json({ ok: true, error: "internal-error" }, 200);
  }
};

export const handleInboundWebhook = async (
  c: HttpRouteContext,
  ctx: PluginRuntimeContext,
  cfg: TelegramRuntimeConfig,
): Promise<Response> => {
  const params = Schema.decodeUnknownResult(SetupIdParamSchema)(c.req.param());

  if (Result.isFailure(params)) {
    return c.json({ error: "invalid setup id", code: "VALIDATION" }, 400);
  }

  const setup = await loadSetupById(ctx.db, params.success.setupId);

  if (setup === null) {
    return c.json({ error: "setup not found", code: "NOT_FOUND" }, 404);
  }

  if (setup.status === "disabled") {
    return c.json({ ok: true, ignored: true, reason: "setup-disabled" }, 200);
  }

  const suppliedSecret = c.req.header("x-telegram-bot-api-secret-token") ?? "";

  const expectedSecret = computeWebhookSecret(
    cfg.webhookSecretSigningKey,
    setup.id,
    setup.webhook_secret_salt,
  );

  if (!secureEquals(suppliedSecret, expectedSecret)) {
    return c.json({ error: "invalid webhook secret", code: "UNAUTHORIZED" }, 401);
  }

  const decodedUpdate = Schema.decodeResult(Schema.fromJsonString(TelegramUpdateSchema))(
    await c.req.text(),
  );

  if (Result.isFailure(decodedUpdate)) {
    return c.json({ ok: true, ignored: true, reason: "invalid-update-shape" }, 200);
  }

  const parsedUpdate = decodedUpdate.success;

  const reserve = await ctx.db.query(
    `INSERT INTO telegram_bridge_inbound_updates(
       id,setup_id,telegram_update_id,telegram_message_id,status,message_id,error_message,received_at
     ) VALUES (?,?,?,?,?,?,?,?)
     ON CONFLICT (setup_id, telegram_update_id) DO NOTHING
     RETURNING id`,
    [
      randomUUID().replaceAll("-", ""),
      setup.id,
      parsedUpdate.update_id,
      parsedUpdate.message?.message_id ?? null,
      "ignored",
      null,
      null,
      new Date().toISOString(),
    ],
  );

  if (reserve.rows.length === 0) {
    return c.json({ ok: true, duplicate: true });
  }

  return processInboundUpdate(c, ctx, setup, parsedUpdate);
};
