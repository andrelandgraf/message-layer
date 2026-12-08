import { createHmac, randomUUID } from "node:crypto";
import { request as httpRequest } from "node:http";
import { request as httpsRequest } from "node:https";
import { Result, Schema, SchemaIssue } from "effect";
import { parsePrincipalHeader } from "../http/helpers.js";
import {
  EventTypeSchema,
  PermissionError,
  ValidationError,
  type DomainEvent,
  type EventType,
  type Principal,
} from "../types.js";
import { isWebhookSupportedEventType } from "../event-support.js";
import type { ServerPlugin } from "../plugins.js";
import {
  assertWebhookEndpointSafe,
  BlockedEndpointError,
  resolveSafeWebhookEndpoint,
  type ResolvedWebhookEndpoint,
  type WebhookEndpointCheckOptions,
} from "./webhook-ssrf-guard.js";

type WebhookSubscriptionRow = {
  id: string;
  org_id: string;
  actor_id: string;
  endpoint: string;
  event_types_json: string;
  stream_id: string | null;
  secret: string | null;
  enabled: number;
  created_at: string;
};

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

const CreateSubscriptionBodySchema = Schema.Struct({
  endpoint: UrlStringSchema,
  eventTypes: Schema.Array(WebhookEventTypeSchema).check(Schema.isMinLength(1)),
  streamId: Schema.optional(Schema.NullOr(Schema.String.check(Schema.isMinLength(1)))),
  secret: Schema.optional(Schema.String.check(Schema.isMinLength(8), Schema.isMaxLength(256))),
});

const UpdateSubscriptionBodySchema = Schema.Struct({
  enabled: Schema.Boolean,
});

const BoolQuerySchema = Schema.optional(Schema.Literals(["true", "false"]));

function decodeOrThrow<A>(schema: Schema.Decoder<A>, input: unknown): A {
  const result = Schema.decodeUnknownResult(schema)(input);
  if (Result.isFailure(result)) {
    const msg = SchemaIssue.makeFormatterStandardSchemaV1()(result.failure.issue)
      .issues.map((i) => i.message)
      .join("; ");
    throw new ValidationError(msg || "invalid request");
  }
  return result.success;
}

function parsePrincipal(headerValue: string | undefined): Principal | null {
  return parsePrincipalHeader(headerValue);
}

function parseEventTypes(raw: string): EventType[] {
  const parsed = JSON.parse(raw) as unknown;
  if (!Array.isArray(parsed)) return [];
  const out: EventType[] = [];
  for (const value of parsed) {
    const item = Schema.decodeUnknownResult(EventTypeSchema)(value);
    if (Result.isSuccess(item)) out.push(item.success);
  }
  return out;
}

function safeJsonParse(raw: string): Record<string, unknown> {
  try {
    const parsed = JSON.parse(raw) as unknown;
    return parsed && typeof parsed === "object" ? (parsed as Record<string, unknown>) : {};
  } catch {
    return {};
  }
}

export function dispatchPinnedWebhookRequest(
  resolved: ResolvedWebhookEndpoint,
  headers: Record<string, string>,
  body: string,
  timeoutMs: number,
): Promise<{ statusCode: number; body: string; ok: boolean }> {
  return new Promise((resolve, reject) => {
    const requester = resolved.url.protocol === "https:" ? httpsRequest : httpRequest;
    const pinnedLookup = (
      _hostname: string,
      opts: unknown,
      cb?: unknown,
    ): void => {
      const callback = (typeof opts === "function" ? opts : cb) as
        | ((err: NodeJS.ErrnoException | null, address: string | Array<{ address: string; family: number }>, family?: number) => void)
        | undefined;
      if (!callback) return;
      const wantsAll = typeof opts === "object" && opts !== null && (opts as { all?: boolean }).all === true;
      if (wantsAll) {
        callback(
          null,
          resolved.addresses.map((addr) => ({ address: addr.address, family: addr.family })),
        );
        return;
      }
      const first = resolved.addresses[0];
      if (!first) {
        callback(new Error("no pinned address available") as NodeJS.ErrnoException, "", 4);
        return;
      }
      callback(null, first.address, first.family);
    };

    const req = requester(
      resolved.url,
      {
        method: "POST",
        headers: {
          ...headers,
          "content-length": String(Buffer.byteLength(body, "utf8")),
        },
        lookup: pinnedLookup as never,
        signal: AbortSignal.timeout(timeoutMs),
      },
      (res) => {
        const statusCode = res.statusCode ?? 0;
        if (statusCode >= 300 && statusCode < 400) {
          res.resume();
          reject(new BlockedEndpointError("redirect", "webhook endpoint attempted redirect"));
          return;
        }
        const chunks: Buffer[] = [];
        res.on("data", (chunk: Buffer | string) => {
          chunks.push(typeof chunk === "string" ? Buffer.from(chunk, "utf8") : chunk);
        });
        res.on("end", () => {
          resolve({
            statusCode,
            body: Buffer.concat(chunks).toString("utf8"),
            ok: statusCode >= 200 && statusCode < 300,
          });
        });
        res.on("error", reject);
      },
    );
    req.on("error", reject);
    req.end(body);
  });
}

async function hasCapability(
  principal: Principal,
  capability: "webhook:subscribe" | "webhook:read",
  serviceHasGrant: (orgId: string, actorId: string, capability: string) => Promise<boolean>,
): Promise<boolean> {
  if (principal.scopes.includes(capability)) return true;
  return serviceHasGrant(principal.orgId, principal.actorId, capability);
}

async function assertPrincipalInOrg(
  principal: Principal,
  query: (sql: string, params?: Array<string | number | null>) => Promise<{ rows: Array<{ ok: number }> }>,
): Promise<void> {
  const row = await query(
    "SELECT 1 AS ok FROM actors WHERE id=? AND org_id=? LIMIT 1",
    [principal.actorId, principal.orgId],
  );
  if (!row.rows[0]) {
    throw new PermissionError("actor is not in org");
  }
}

function errorResponse(error: unknown): Response {
  if (error instanceof PermissionError) {
    return new Response(JSON.stringify({ error: error.message, code: "PERMISSION_DENIED" }), {
      status: 403,
      headers: { "content-type": "application/json" },
    });
  }
  if (error instanceof BlockedEndpointError) {
    return new Response(
      JSON.stringify({ error: error.message, code: error.code, reason: error.reason }),
      { status: 400, headers: { "content-type": "application/json" } },
    );
  }
  if (error instanceof ValidationError) {
    return new Response(JSON.stringify({ error: "invalid request", code: "VALIDATION" }), {
      status: 400,
      headers: { "content-type": "application/json" },
    });
  }
  if (error instanceof Error) {
    return new Response(JSON.stringify({ error: error.message, code: "ERROR" }), {
      status: 400,
      headers: { "content-type": "application/json" },
    });
  }
  return new Response(JSON.stringify({ error: "unexpected error", code: "ERROR" }), {
    status: 500,
    headers: { "content-type": "application/json" },
  });
}

export function webhookPlugin(options?: Record<string, unknown>): ServerPlugin {
  const mountPath = typeof options?.mountPath === "string" ? options.mountPath : "/v1/webhooks";
  const timeoutMs = Number(options?.timeoutMs ?? 5000);
  const defaultSecret = typeof options?.defaultSecret === "string" ? options.defaultSecret : null;
  // SSRF guard: by default we refuse to dispatch to loopback / RFC1918 /
  // link-local / cloud-metadata addresses so that a stolen `webhook:subscribe`
  // scope cannot be turned into "read arbitrary internal HTTP". Deployments
  // that really need in-cluster hooks opt in explicitly.
  const allowPrivateNetworks = options?.allowPrivateNetworks === true;
  // Tests override the resolver via `options.lookup`; production always uses
  // the system resolver so `/etc/hosts`, split-horizon DNS, etc. apply.
  const lookup = typeof options?.lookup === "function"
    ? (options.lookup as WebhookEndpointCheckOptions["lookup"])
    : undefined;
  const endpointCheckOptions: WebhookEndpointCheckOptions = {
    allowPrivateNetworks,
    lookup,
  };

  return {
    name: "webhooks",
    schemaSql: {
      name: "webhooks",
      sql: [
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
      ],
    },
    registerRoutes(ctx) {
      ctx.app.post(`${mountPath}/subscriptions`, async (c) => {
        const principal = parsePrincipal(c.req.header("x-principal"));
        if (!principal) {
          return c.json({ error: "missing or invalid principal", code: "UNAUTHORIZED" }, 401);
        }
        try {
          await assertPrincipalInOrg(principal, ctx.db.query.bind(ctx.db));
          const allowed = await hasCapability(principal, "webhook:subscribe", ctx.service.checkGrant.bind(ctx.service));
          if (!allowed) {
            throw new PermissionError("missing webhook:subscribe");
          }
          const body = decodeOrThrow(CreateSubscriptionBodySchema, await c.req.json());
          // Fail fast with a clear 400 before the row is even inserted —
          // an attacker that probes many endpoints shouldn't be able to
          // pollute `webhook_subscriptions` with blocked URLs.
          await assertWebhookEndpointSafe(body.endpoint, endpointCheckOptions);
          if (body.streamId) {
            await ctx.service.assertCanReadStream(principal, body.streamId);
          }
          const id = randomUUID().replaceAll("-", "");
          const createdAt = new Date().toISOString();
          const secret = body.secret ?? defaultSecret;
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
              secret,
              1,
              createdAt,
              createdAt,
            ],
          );
          return c.json({ subscriptionId: id });
        } catch (error) {
          return errorResponse(error);
        }
      });

      ctx.app.get(`${mountPath}/subscriptions`, async (c) => {
        const principal = parsePrincipal(c.req.header("x-principal"));
        if (!principal) {
          return c.json({ error: "missing or invalid principal", code: "UNAUTHORIZED" }, 401);
        }
        try {
          await assertPrincipalInOrg(principal, ctx.db.query.bind(ctx.db));
          const includeDisabled = decodeOrThrow(BoolQuerySchema, c.req.query("includeDisabled")) === "true";
          const canReadAll = await hasCapability(principal, "webhook:read", ctx.service.checkGrant.bind(ctx.service));
          const params: Array<string | number | null> = [principal.orgId];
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
          const rows = await ctx.db.query<WebhookSubscriptionRow>(sql, params);
          return c.json({
            subscriptions: rows.rows.map((row) => ({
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
          return errorResponse(error);
        }
      });

      ctx.app.patch(`${mountPath}/subscriptions/:subscriptionId`, async (c) => {
        const principal = parsePrincipal(c.req.header("x-principal"));
        if (!principal) {
          return c.json({ error: "missing or invalid principal", code: "UNAUTHORIZED" }, 401);
        }
        try {
          await assertPrincipalInOrg(principal, ctx.db.query.bind(ctx.db));
          const body = decodeOrThrow(UpdateSubscriptionBodySchema, await c.req.json());
          const canReadAll = await hasCapability(principal, "webhook:read", ctx.service.checkGrant.bind(ctx.service));
          const existing = await ctx.db.query<{ org_id: string; actor_id: string }>(
            "SELECT org_id,actor_id FROM webhook_subscriptions WHERE id=?",
            [c.req.param("subscriptionId")],
          );
          const row = existing.rows[0];
          if (!row || row.org_id !== principal.orgId) {
            return c.json({ error: "subscription not found", code: "NOT_FOUND" }, 404);
          }
          if (!canReadAll && row.actor_id !== principal.actorId) {
            throw new PermissionError("missing webhook:read");
          }
          await ctx.db.query(
            "UPDATE webhook_subscriptions SET enabled=?, updated_at=? WHERE id=?",
            [body.enabled ? 1 : 0, new Date().toISOString(), c.req.param("subscriptionId")],
          );
          return c.json({ ok: true });
        } catch (error) {
          return errorResponse(error);
        }
      });
    },
    async onEvent(event, ctx) {
      if (!isWebhookSupportedEventType(event.type)) return;
      const rows = await ctx.db.query<WebhookSubscriptionRow>(
        `SELECT id,org_id,actor_id,endpoint,event_types_json,stream_id,secret,enabled,created_at
         FROM webhook_subscriptions
         WHERE org_id=? AND enabled=1`,
        [event.orgId],
      );
      const matching = rows.rows.filter((row) => {
        if (row.stream_id !== null && row.stream_id !== event.streamId) return false;
        const types = parseEventTypes(row.event_types_json);
        return types.includes(event.type);
      });
      if (matching.length === 0) return;

      const deliveries = matching.map(async (sub) => {
        const deliveryId = randomUUID().replaceAll("-", "");
        const createdAt = new Date().toISOString();
        let statusCode: number | null = null;
        let success = false;
        let responseBody: string | null = null;
        let errorMessage: string | null = null;
        if (event.streamId) {
          try {
            await ctx.service.assertCanReadStream(
              { actorId: sub.actor_id, orgId: sub.org_id, scopes: [], provider: "webhook" },
              event.streamId,
            );
          } catch (error) {
            errorMessage = error instanceof Error ? `PERMISSION_DENIED: ${error.message}` : "PERMISSION_DENIED";
            await ctx.db.query(
              `INSERT INTO webhook_deliveries(
                 id,subscription_id,org_id,event_type,stream_id,status_code,success,response_body,error_message,created_at
               ) VALUES (?,?,?,?,?,?,?,?,?,?)`,
              [
                deliveryId,
                sub.id,
                sub.org_id,
                event.type,
                event.streamId,
                null,
                0,
                null,
                errorMessage,
                createdAt,
              ],
            );
            return;
          }
        }
        const payload = {
          deliveryId,
          subscriptionId: sub.id,
          event,
        };
        const headers: Record<string, string> = {
          "content-type": "application/json",
          "x-message-layer-delivery-id": deliveryId,
          "x-message-layer-event-type": event.type,
        };
        const body = JSON.stringify(payload);
        if (sub.secret) {
          headers["x-message-layer-signature"] = createHmac("sha256", sub.secret).update(body).digest("hex");
        }
        try {
          if (endpointCheckOptions.allowPrivateNetworks) {
            const response = await fetch(sub.endpoint, {
              method: "POST",
              headers,
              body,
              redirect: "follow",
              signal: AbortSignal.timeout(timeoutMs),
            });
            statusCode = response.status;
            responseBody = await response.text();
            success = response.ok;
          } else {
            const resolved = await resolveSafeWebhookEndpoint(sub.endpoint, endpointCheckOptions);
            const response = await dispatchPinnedWebhookRequest(resolved, headers, body, timeoutMs);
            statusCode = response.statusCode;
            responseBody = response.body;
            success = response.ok;
          }
        } catch (error) {
          if (error instanceof BlockedEndpointError) {
            errorMessage = `${error.code}: ${error.message}`;
          } else {
            errorMessage = error instanceof Error ? error.message : String(error);
          }
        }
        await ctx.db.query(
          `INSERT INTO webhook_deliveries(
             id,subscription_id,org_id,event_type,stream_id,status_code,success,response_body,error_message,created_at
           ) VALUES (?,?,?,?,?,?,?,?,?,?)`,
          [
            deliveryId,
            sub.id,
            sub.org_id,
            event.type,
            event.streamId,
            statusCode,
            success ? 1 : 0,
            responseBody,
            errorMessage,
            createdAt,
          ],
        );
      });
      await Promise.allSettled(deliveries);
    },
  };
}

export function webhookPayloadFromBody(raw: string): { event: DomainEvent | null } {
  const parsed = safeJsonParse(raw);
  const event = parsed.event;
  if (!event || typeof event !== "object") return { event: null };
  return { event: event as DomainEvent };
}
