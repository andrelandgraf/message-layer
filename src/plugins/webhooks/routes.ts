import { randomUUID } from "node:crypto";
import { SqlDecodeError } from "../../db.js";
import type { SqlValue } from "../../db.js";
import type { HttpRouteContext } from "../../http/app.js";
import { parsePrincipalHeader } from "../../http/helpers.js";
import type { PluginRuntimeContext } from "../../plugins.js";
import { PermissionError, ValidationError } from "../../types.js";
import type { Principal } from "../../types.js";
import { decodeFirstSqlRow, decodeSqlRows } from "../sql-decode.js";
import { BlockedEndpointError, assertWebhookEndpointSafe } from "../webhook-ssrf-guard.js";
import type { WebhookEndpointCheckOptions } from "../webhook-ssrf-guard.js";
import {
  BoolQuerySchema,
  CreateSubscriptionBodySchema,
  UpdateSubscriptionBodySchema,
  WebhookOwnerRowSchema,
  WebhookSubscriptionListRowSchema,
  decodeJsonStringOrThrow,
  decodeQueryOrThrow,
  parseEventTypes,
} from "./schemas.js";

const hasCapability = async (
  principal: Principal,
  capability: "webhook:subscribe" | "webhook:read",
  ctx: PluginRuntimeContext,
): Promise<boolean> => {
  if (principal.scopes.includes(capability)) {
    return true;
  }

  return ctx.service.checkGrant(principal.orgId, principal.actorId, capability);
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

const errorResponse = (error: Error): Response => {
  if (error instanceof PermissionError) {
    return Response.json({ error: error.message, code: "PERMISSION_DENIED" }, { status: 403 });
  }

  if (error instanceof BlockedEndpointError) {
    return Response.json(
      { error: error.message, code: error.code, reason: error.reason },
      { status: 400 },
    );
  }

  if (error instanceof ValidationError) {
    return Response.json({ error: error.message, code: "VALIDATION" }, { status: 400 });
  }

  if (error instanceof SqlDecodeError) {
    return Response.json({ error: "internal error", code: "ERROR" }, { status: 500 });
  }

  return Response.json({ error: error.message, code: "ERROR" }, { status: 400 });
};

type WebhookRouteConfig = {
  readonly mountPath: string;
  readonly defaultSecret: string | null;
  readonly endpointCheckOptions: WebhookEndpointCheckOptions;
};

const handleCreateSubscription = async (
  c: HttpRouteContext,
  ctx: PluginRuntimeContext,
  cfg: WebhookRouteConfig,
): Promise<Response> => {
  const principal = parsePrincipalHeader(c.req.header("x-principal"));

  if (principal === null) {
    return c.json({ error: "missing or invalid principal", code: "UNAUTHORIZED" }, 401);
  }

  try {
    await assertPrincipalInOrg(principal, ctx);

    if (!(await hasCapability(principal, "webhook:subscribe", ctx))) {
      throw new PermissionError("missing webhook:subscribe");
    }

    const body = decodeJsonStringOrThrow(CreateSubscriptionBodySchema, await c.req.text());

    // Validate endpoint safety before storing so blocked URLs cannot pollute subscriptions.
    await assertWebhookEndpointSafe(body.endpoint, cfg.endpointCheckOptions);

    if (body.streamId !== undefined && body.streamId !== null && body.streamId.length > 0) {
      await ctx.service.assertCanReadStream(principal, body.streamId);
    }

    const id = randomUUID().replaceAll("-", "");
    const createdAt = new Date().toISOString();

    await ctx.db.query(
      `INSERT INTO webhook_subscriptions(
         id,org_id,actor_id,endpoint,event_types_json,stream_id,secret,enabled,created_at,updated_at
       ) VALUES (?,?,?,?,?,?,?,?,?,?)`,
      [
        id,
        principal.orgId,
        principal.actorId,
        body.endpoint,
        JSON.stringify(body.eventTypes),
        body.streamId ?? null,
        body.secret ?? cfg.defaultSecret,
        1,
        createdAt,
        createdAt,
      ],
    );

    return c.json({ subscriptionId: id });
  } catch (error) {
    return error instanceof Error
      ? errorResponse(error)
      : Response.json({ error: "unexpected error", code: "ERROR" }, { status: 500 });
  }
};

const handleListSubscriptions = async (
  c: HttpRouteContext,
  ctx: PluginRuntimeContext,
): Promise<Response> => {
  const principal = parsePrincipalHeader(c.req.header("x-principal"));

  if (principal === null) {
    return c.json({ error: "missing or invalid principal", code: "UNAUTHORIZED" }, 401);
  }

  try {
    await assertPrincipalInOrg(principal, ctx);

    const includeDisabled =
      decodeQueryOrThrow(BoolQuerySchema, c.req.query("includeDisabled")) === "true";

    const canReadAll = await hasCapability(principal, "webhook:read", ctx);
    const params: SqlValue[] = [principal.orgId];

    let sql = `SELECT id,org_id,actor_id,endpoint,event_types_json,stream_id,enabled,created_at
               FROM webhook_subscriptions
               WHERE org_id=?`;

    if (!canReadAll) {
      sql += " AND actor_id=?";
      params.push(principal.actorId);
    }

    if (!includeDisabled) {
      sql += " AND enabled=1";
    }

    sql += " ORDER BY created_at DESC";

    const res = await ctx.db.query(sql, params);
    const rows = decodeSqlRows(WebhookSubscriptionListRowSchema, res.rows, "webhook_subscriptions");

    return c.json({
      subscriptions: rows.map((row) => ({
        id: row.id,
        orgId: row.org_id,
        actorId: row.actor_id,
        endpoint: row.endpoint,
        eventTypes: parseEventTypes(row.event_types_json),
        streamId: row.stream_id,
        enabled: row.enabled === 1,
        createdAt: row.created_at,
      })),
    });
  } catch (error) {
    return error instanceof Error
      ? errorResponse(error)
      : Response.json({ error: "unexpected error", code: "ERROR" }, { status: 500 });
  }
};

const handlePatchSubscription = async (
  c: HttpRouteContext,
  ctx: PluginRuntimeContext,
): Promise<Response> => {
  const principal = parsePrincipalHeader(c.req.header("x-principal"));

  if (principal === null) {
    return c.json({ error: "missing or invalid principal", code: "UNAUTHORIZED" }, 401);
  }

  try {
    await assertPrincipalInOrg(principal, ctx);

    const body = decodeJsonStringOrThrow(UpdateSubscriptionBodySchema, await c.req.text());
    const canReadAll = await hasCapability(principal, "webhook:read", ctx);
    const subscriptionId = c.req.param("subscriptionId");

    const existing = await ctx.db.query(
      "SELECT org_id,actor_id FROM webhook_subscriptions WHERE id=?",
      [subscriptionId],
    );

    const row = decodeFirstSqlRow(WebhookOwnerRowSchema, existing.rows, "webhook_subscriptions");

    if (row === null || row.org_id !== principal.orgId) {
      return c.json({ error: "subscription not found", code: "NOT_FOUND" }, 404);
    }

    if (!canReadAll && row.actor_id !== principal.actorId) {
      throw new PermissionError("missing webhook:read");
    }

    await ctx.db.query("UPDATE webhook_subscriptions SET enabled=?, updated_at=? WHERE id=?", [
      body.enabled ? 1 : 0,
      new Date().toISOString(),
      subscriptionId,
    ]);

    return c.json({ ok: true });
  } catch (error) {
    return error instanceof Error
      ? errorResponse(error)
      : Response.json({ error: "unexpected error", code: "ERROR" }, { status: 500 });
  }
};

export const registerWebhookRoutes = (
  ctx: PluginRuntimeContext,
  cfg: WebhookRouteConfig,
): void => {
  ctx.app.post(`${cfg.mountPath}/subscriptions`, async (c) =>
    handleCreateSubscription(c, ctx, cfg),
  );
  ctx.app.get(`${cfg.mountPath}/subscriptions`, async (c) => handleListSubscriptions(c, ctx));
  ctx.app.patch(`${cfg.mountPath}/subscriptions/:subscriptionId`, async (c) =>
    handlePatchSubscription(c, ctx),
  );
};
