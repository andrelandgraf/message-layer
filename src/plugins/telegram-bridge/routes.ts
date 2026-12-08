import { randomBytes, randomUUID } from "node:crypto";
import { Result } from "effect";
import { SqlDecodeError } from "../../db.js";
import type { HttpRouteContext } from "../../http/app.js";
import { parsePrincipalHeader } from "../../http/helpers.js";
import type { PluginRuntimeContext } from "../../plugins.js";
import { PermissionError, ValidationError } from "../../types.js";
import type { Principal } from "../../types.js";
import { decodeSqlRows } from "../sql-decode.js";
import {
  computeWebhookSecret,
  decryptToken,
  encryptToken,
  extractTelegramResult,
  runTelegramStep,
  telegramCall,
} from "./crypto-api.js";
import { handleInboundWebhook, loadSetupById } from "./inbound.js";
import type { TelegramRuntimeConfig } from "./inbound.js";
import {
  CreateSetupBodySchema,
  SetupIdParamSchema,
  TelegramBridgeSetupRowSchema,
  TelegramGetMeResultSchema,
  buildWebhookUrl,
  decodeJsonString,
  decodeParams,
  setupView,
} from "./schemas.js";

const errorResponse = (error: Error): Response => {
  if (error instanceof PermissionError) {
    return Response.json({ error: error.message, code: "PERMISSION_DENIED" }, { status: 403 });
  }

  if (error instanceof ValidationError) {
    return Response.json({ error: error.message, code: "VALIDATION" }, { status: 400 });
  }

  if (error instanceof SqlDecodeError) {
    return Response.json({ error: "internal error", code: "ERROR" }, { status: 500 });
  }

  return Response.json({ error: error.message, code: "ERROR" }, { status: 400 });
};

const assertPrincipalInOrg = async (
  principal: Principal,
  ctx: PluginRuntimeContext,
): Promise<void> => {
  const row = await ctx.db.query("SELECT 1 AS ok FROM actors WHERE id=? AND org_id=? LIMIT 1", [
    principal.actorId,
    principal.orgId,
  ]);

  if (row.rows.length === 0) {
    throw new PermissionError("actor is not in org");
  }
};

const withTelegramPrincipal = async (
  c: HttpRouteContext,
  ctx: PluginRuntimeContext,
  fn: (principal: Principal) => Promise<Response>,
): Promise<Response> => {
  const principal = parsePrincipalHeader(c.req.header("x-principal"));

  if (principal === null) {
    return c.json({ error: "missing or invalid principal", code: "UNAUTHORIZED" }, 401);
  }

  try {
    await assertPrincipalInOrg(principal, ctx);

    return await fn(principal);
  } catch (error) {
    return error instanceof Error
      ? errorResponse(error)
      : Response.json({ error: "unexpected error", code: "ERROR" }, { status: 500 });
  }
};

const hasManageCapability = async (
  principal: Principal,
  ctx: PluginRuntimeContext,
): Promise<boolean> => {
  if (principal.scopes.includes("bridge:telegram:manage")) {
    return true;
  }

  return ctx.service.checkGrant(principal.orgId, principal.actorId, "bridge:telegram:manage");
};

const assertCanManageSetup = async (
  principal: Principal,
  humanActorId: string,
  ctx: PluginRuntimeContext,
): Promise<void> => {
  if (principal.actorId === humanActorId || (await hasManageCapability(principal, ctx))) {
    return;
  }

  throw new PermissionError("missing bridge:telegram:manage");
};

const createSetupRecord = async (
  ctx: PluginRuntimeContext,
  cfg: TelegramRuntimeConfig,
  principal: Principal,
  body: typeof CreateSetupBodySchema.Type,
) => {
  const getMePayload = await telegramCall({
    apiBaseUrl: cfg.telegramApiBaseUrl,
    token: body.botToken,
    method: "getMe",
    payload: {},
    timeoutMs: cfg.requestTimeoutMs,
  });

  const bot = extractTelegramResult(getMePayload, TelegramGetMeResultSchema, "getMe");
  const setupId = randomUUID().replaceAll("-", "");
  const now = new Date().toISOString();
  const secretSalt = randomBytes(16).toString("hex");

  await ctx.db.query(
    `INSERT INTO telegram_bridge_setups(
       id,org_id,human_actor_id,channel_id,bot_token_encrypted,bot_id,bot_username,status,bound_chat_id,bound_chat_type,
       auto_bind_on_first_message,webhook_secret_salt,last_error,created_at,updated_at,disabled_at
     ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)`,
    [
      setupId,
      principal.orgId,
      body.humanActorId,
      body.channelId,
      encryptToken(body.botToken, cfg.encryptionKey),
      String(bot.id),
      bot.username ?? null,
      "pending_bind",
      null,
      null,
      body.autoBindOnFirstMessage === false ? 0 : 1,
      secretSalt,
      null,
      now,
      now,
      null,
    ],
  );

  const webhookUrl = buildWebhookUrl(cfg.publicBaseUrl, cfg.mountPath, setupId);
  const secretToken = computeWebhookSecret(cfg.webhookSecretSigningKey, setupId, secretSalt);

  const webhookOutcome = await runTelegramStep(async () =>
    telegramCall({
      apiBaseUrl: cfg.telegramApiBaseUrl,
      token: body.botToken,
      method: "setWebhook",
      payload: { url: webhookUrl, secret_token: secretToken, allowed_updates: ["message"] },
      timeoutMs: cfg.requestTimeoutMs,
    }),
  );

  if (Result.isFailure(webhookOutcome)) {
    await ctx.db.query(
      "UPDATE telegram_bridge_setups SET status='error', last_error=?, updated_at=? WHERE id=?",
      [webhookOutcome.failure, new Date().toISOString(), setupId],
    );
    throw new ValidationError(webhookOutcome.failure);
  }

  return {
    setupId,
    status: "pending_bind",
    webhookUrl,
    bot: { id: String(bot.id), username: bot.username ?? null },
  };
};

const handleCreateSetup = async (
  c: HttpRouteContext,
  ctx: PluginRuntimeContext,
  cfg: TelegramRuntimeConfig,
): Promise<Response> =>
  withTelegramPrincipal(c, ctx, async (principal) => {
    const body = decodeJsonString(CreateSetupBodySchema, await c.req.text());

    await assertCanManageSetup(principal, body.humanActorId, ctx);

    const human = await ctx.db.query(
      "SELECT id FROM actors WHERE id=? AND org_id=? AND type='human' LIMIT 1",
      [body.humanActorId, principal.orgId],
    );

    if (human.rows.length === 0) {
      throw new ValidationError("humanActorId must reference a human actor in principal org");
    }

    await ctx.service.assertCanReadStream(
      {
        actorId: body.humanActorId,
        orgId: principal.orgId,
        scopes: [],
        provider: "bridge:telegram",
      },
      body.channelId,
      "channel",
    );

    const existing = await ctx.db.query(
      `SELECT id FROM telegram_bridge_setups
        WHERE org_id=? AND human_actor_id=? AND channel_id=? AND status IN ('pending_bind','active')
        LIMIT 1`,
      [principal.orgId, body.humanActorId, body.channelId],
    );

    if (existing.rows.length > 0) {
      return c.json(
        {
          error: "an active or pending setup already exists for this human/channel pair",
          code: "CONFLICT",
        },
        409,
      );
    }

    return c.json(await createSetupRecord(ctx, cfg, principal, body));
  });

const handleListSetups = async (
  c: HttpRouteContext,
  ctx: PluginRuntimeContext,
  cfg: TelegramRuntimeConfig,
): Promise<Response> =>
  withTelegramPrincipal(c, ctx, async (principal) => {
    const canManageAll = await hasManageCapability(principal, ctx);

    const res = canManageAll
      ? await ctx.db.query(
          `SELECT id,org_id,human_actor_id,channel_id,bot_token_encrypted,bot_id,bot_username,status,bound_chat_id,
                  bound_chat_type,auto_bind_on_first_message,webhook_secret_salt,last_error,created_at,updated_at,disabled_at
             FROM telegram_bridge_setups
            WHERE org_id=?
            ORDER BY created_at DESC`,
          [principal.orgId],
        )
      : await ctx.db.query(
          `SELECT id,org_id,human_actor_id,channel_id,bot_token_encrypted,bot_id,bot_username,status,bound_chat_id,
                  bound_chat_type,auto_bind_on_first_message,webhook_secret_salt,last_error,created_at,updated_at,disabled_at
             FROM telegram_bridge_setups
            WHERE org_id=? AND human_actor_id=?
            ORDER BY created_at DESC`,
          [principal.orgId, principal.actorId],
        );

    const rows = decodeSqlRows(TelegramBridgeSetupRowSchema, res.rows, "telegram_bridge_setups");

    return c.json({
      setups: rows.map((row) => setupView(row, cfg.publicBaseUrl, cfg.mountPath)),
    });
  });

const loadAuthorizedSetup = async (
  c: HttpRouteContext,
  ctx: PluginRuntimeContext,
  principal: Principal,
) => {
  const params = decodeParams(SetupIdParamSchema, c.req.param());
  const setup = await loadSetupById(ctx.db, params.setupId);

  if (setup === null || setup.org_id !== principal.orgId) {
    return null;
  }

  await assertCanManageSetup(principal, setup.human_actor_id, ctx);

  return setup;
};

const handleGetSetup = async (
  c: HttpRouteContext,
  ctx: PluginRuntimeContext,
  cfg: TelegramRuntimeConfig,
): Promise<Response> =>
  withTelegramPrincipal(c, ctx, async (principal) => {
    const setup = await loadAuthorizedSetup(c, ctx, principal);

    if (setup === null) {
      return c.json({ error: "setup not found", code: "NOT_FOUND" }, 404);
    }

    return c.json({ setup: setupView(setup, cfg.publicBaseUrl, cfg.mountPath) });
  });

const handleDisableSetup = async (
  c: HttpRouteContext,
  ctx: PluginRuntimeContext,
  cfg: TelegramRuntimeConfig,
): Promise<Response> =>
  withTelegramPrincipal(c, ctx, async (principal) => {
    const setup = await loadAuthorizedSetup(c, ctx, principal);

    if (setup === null) {
      return c.json({ error: "setup not found", code: "NOT_FOUND" }, 404);
    }

    if (setup.status === "disabled") {
      return c.json({ ok: true, setup: setupView(setup, cfg.publicBaseUrl, cfg.mountPath) });
    }

    const deleteOutcome = await runTelegramStep(async () => {
      const token = decryptToken(setup.bot_token_encrypted, cfg.encryptionKey);

      await telegramCall({
        apiBaseUrl: cfg.telegramApiBaseUrl,
        token,
        method: "deleteWebhook",
        payload: { drop_pending_updates: false },
        timeoutMs: cfg.requestTimeoutMs,
      });
    });

    if (Result.isFailure(deleteOutcome)) {
      ctx.logger(`[telegram-bridge] deleteWebhook failed for ${setup.id}: ${deleteOutcome.failure}`);
    }

    const now = new Date().toISOString();

    await ctx.db.query(
      "UPDATE telegram_bridge_setups SET status='disabled', disabled_at=?, updated_at=?, last_error=NULL WHERE id=?",
      [now, now, setup.id],
    );

    const updated = {
      ...setup,
      status: "disabled" as const,
      disabled_at: now,
      updated_at: now,
      last_error: null,
    };

    return c.json({ ok: true, setup: setupView(updated, cfg.publicBaseUrl, cfg.mountPath) });
  });

const handleRotateSecret = async (
  c: HttpRouteContext,
  ctx: PluginRuntimeContext,
  cfg: TelegramRuntimeConfig,
): Promise<Response> =>
  withTelegramPrincipal(c, ctx, async (principal) => {
    const setup = await loadAuthorizedSetup(c, ctx, principal);

    if (setup === null) {
      return c.json({ error: "setup not found", code: "NOT_FOUND" }, 404);
    }

    if (setup.status === "disabled") {
      return c.json({ error: "setup is disabled", code: "VALIDATION" }, 400);
    }

    const token = decryptToken(setup.bot_token_encrypted, cfg.encryptionKey);
    const nextSalt = randomBytes(16).toString("hex");
    const webhookUrl = buildWebhookUrl(cfg.publicBaseUrl, cfg.mountPath, setup.id);
    const secretToken = computeWebhookSecret(cfg.webhookSecretSigningKey, setup.id, nextSalt);

    await telegramCall({
      apiBaseUrl: cfg.telegramApiBaseUrl,
      token,
      method: "setWebhook",
      payload: { url: webhookUrl, secret_token: secretToken, allowed_updates: ["message"] },
      timeoutMs: cfg.requestTimeoutMs,
    });

    const now = new Date().toISOString();

    await ctx.db.query(
      "UPDATE telegram_bridge_setups SET webhook_secret_salt=?, updated_at=?, last_error=NULL WHERE id=?",
      [nextSalt, now, setup.id],
    );

    const updated = {
      ...setup,
      webhook_secret_salt: nextSalt,
      updated_at: now,
      last_error: null,
    };

    return c.json({ ok: true, setup: setupView(updated, cfg.publicBaseUrl, cfg.mountPath) });
  });

export const registerTelegramBridgeRoutes = (
  ctx: PluginRuntimeContext,
  cfg: TelegramRuntimeConfig,
): void => {
  ctx.app.post(`${cfg.mountPath}/setups`, async (c) => handleCreateSetup(c, ctx, cfg));
  ctx.app.get(`${cfg.mountPath}/setups`, async (c) => handleListSetups(c, ctx, cfg));
  ctx.app.get(`${cfg.mountPath}/setups/:setupId`, async (c) => handleGetSetup(c, ctx, cfg));
  ctx.app.post(`${cfg.mountPath}/setups/:setupId/disable`, async (c) =>
    handleDisableSetup(c, ctx, cfg),
  );
  ctx.app.post(`${cfg.mountPath}/setups/:setupId/rotate-webhook-secret`, async (c) =>
    handleRotateSecret(c, ctx, cfg),
  );
  ctx.app.post(`${cfg.mountPath}/webhook/:setupId`, async (c) =>
    handleInboundWebhook(c, ctx, cfg),
  );
};
