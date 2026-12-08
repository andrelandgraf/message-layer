import { createHmac, randomUUID } from "node:crypto";
import type { LookupAddress } from "node:dns";
import { request as httpRequest } from "node:http";
import { request as httpsRequest } from "node:https";
import type { LookupFunction } from "node:net";
import { Predicate } from "effect";
import { isWebhookSupportedEventType } from "../../event-support.js";
import type { PluginRuntimeContext } from "../../plugins.js";
import type { DomainEvent } from "../../types.js";
import { decodeSqlRows } from "../sql-decode.js";
import { BlockedEndpointError, resolveSafeWebhookEndpoint } from "../webhook-ssrf-guard.js";
import type {
  ResolvedWebhookEndpoint,
  WebhookEndpointCheckOptions,
} from "../webhook-ssrf-guard.js";
import { WebhookSubscriptionRowSchema, parseEventTypes } from "./schemas.js";
import type { WebhookSubscriptionRow } from "./schemas.js";

const buildPinnedLookup = (resolved: ResolvedWebhookEndpoint): LookupFunction => {
  const lookup: LookupFunction = (_hostname, options, callback) => {
    const wantsAll = Predicate.isObject(options) && options.all === true;

    if (wantsAll) {
      const addresses: LookupAddress[] = resolved.addresses.map((addr) => ({
        address: addr.address,
        family: addr.family,
      }));

      callback(null, addresses);

      return;
    }

    const [first] = resolved.addresses;

    if (first === undefined) {
      callback(new Error("no pinned address available"), "", 4);

      return;
    }

    callback(null, first.address, first.family);
  };

  return lookup;
};

export const dispatchPinnedWebhookRequest = async (
  resolved: ResolvedWebhookEndpoint,
  headers: Readonly<Record<string, string>>,
  body: string,
  timeoutMs: number,
): Promise<{ readonly statusCode: number; readonly body: string; readonly ok: boolean }> => {
  const { promise, resolve, reject } = Promise.withResolvers<{
    readonly statusCode: number;
    readonly body: string;
    readonly ok: boolean;
  }>();

  const requester = resolved.url.protocol === "https:" ? httpsRequest : httpRequest;

  const req = requester(
    resolved.url,
    {
      method: "POST",
      headers: {
        ...headers,
        "content-length": String(Buffer.byteLength(body, "utf8")),
      },
      lookup: buildPinnedLookup(resolved),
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
        chunks.push(Predicate.isString(chunk) ? Buffer.from(chunk, "utf8") : chunk);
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

  return promise;
};

type DeliveryOutcome = {
  readonly statusCode: number | null;
  readonly success: boolean;
  readonly responseBody: string | null;
  readonly errorMessage: string | null;
};

type DeliveryRecordInput = {
  readonly deliveryId: string;
  readonly sub: WebhookSubscriptionRow;
  readonly event: DomainEvent;
  readonly outcome: DeliveryOutcome;
  readonly createdAt: string;
};

const recordDelivery = async (
  ctx: PluginRuntimeContext,
  input: DeliveryRecordInput,
): Promise<void> => {
  await ctx.db.query(
    `INSERT INTO webhook_deliveries(
       id,subscription_id,org_id,event_type,stream_id,status_code,success,response_body,error_message,created_at
     ) VALUES (?,?,?,?,?,?,?,?,?,?)`,
    [
      input.deliveryId,
      input.sub.id,
      input.sub.org_id,
      input.event.type,
      input.event.streamId,
      input.outcome.statusCode,
      input.outcome.success ? 1 : 0,
      input.outcome.responseBody,
      input.outcome.errorMessage,
      input.createdAt,
    ],
  );
};

const formatDeliveryError = (error: Error): string => {
  if (error instanceof BlockedEndpointError) {
    return `${error.code}: ${error.message}`;
  }

  return error.message;
};

type WebhookDispatchParams = {
  readonly sub: WebhookSubscriptionRow;
  readonly headers: Readonly<Record<string, string>>;
  readonly body: string;
  readonly timeoutMs: number;
  readonly endpointCheckOptions: WebhookEndpointCheckOptions;
};

const executeWebhookHttpCall = async (params: WebhookDispatchParams): Promise<DeliveryOutcome> => {
  try {
    if (params.endpointCheckOptions.allowPrivateNetworks === true) {
      const response = await fetch(params.sub.endpoint, {
        method: "POST",
        headers: params.headers,
        body: params.body,
        redirect: "follow",
        signal: AbortSignal.timeout(params.timeoutMs),
      });

      return {
        statusCode: response.status,
        responseBody: await response.text(),
        success: response.ok,
        errorMessage: null,
      };
    }

    const resolved = await resolveSafeWebhookEndpoint(
      params.sub.endpoint,
      params.endpointCheckOptions,
    );

    const response = await dispatchPinnedWebhookRequest(
      resolved,
      params.headers,
      params.body,
      params.timeoutMs,
    );

    return {
      statusCode: response.statusCode,
      responseBody: response.body,
      success: response.ok,
      errorMessage: null,
    };
  } catch (error) {
    return {
      statusCode: null,
      responseBody: null,
      success: false,
      errorMessage: error instanceof Error ? formatDeliveryError(error) : String(error),
    };
  }
};

type DeliveryConfig = {
  readonly timeoutMs: number;
  readonly endpointCheckOptions: WebhookEndpointCheckOptions;
};

const deliverToSubscription = async (
  sub: WebhookSubscriptionRow,
  event: DomainEvent,
  ctx: PluginRuntimeContext,
  config: DeliveryConfig,
): Promise<void> => {
  const deliveryId = randomUUID().replaceAll("-", "");
  const createdAt = new Date().toISOString();

  if (event.streamId !== null && event.streamId.length > 0) {
    try {
      await ctx.service.assertCanReadStream(
        { actorId: sub.actor_id, orgId: sub.org_id, scopes: [], provider: "webhook" },
        event.streamId,
      );
    } catch (error) {
      const errorMessage =
        error instanceof Error ? `PERMISSION_DENIED: ${error.message}` : "PERMISSION_DENIED";

      await recordDelivery(ctx, {
        deliveryId,
        sub,
        event,
        outcome: { statusCode: null, success: false, responseBody: null, errorMessage },
        createdAt,
      });

      return;
    }
  }

  const body = JSON.stringify({ deliveryId, subscriptionId: sub.id, event });

  const signature =
    sub.secret !== undefined && sub.secret !== null && sub.secret.length > 0
      ? createHmac("sha256", sub.secret).update(body).digest("hex")
      : undefined;

  const baseHeaders = {
    "content-type": "application/json",
    "x-message-layer-delivery-id": deliveryId,
    "x-message-layer-event-type": event.type,
  };

  const headers =
    signature === undefined
      ? baseHeaders
      : { ...baseHeaders, "x-message-layer-signature": signature };

  const outcome = await executeWebhookHttpCall({
    sub,
    headers,
    body,
    timeoutMs: config.timeoutMs,
    endpointCheckOptions: config.endpointCheckOptions,
  });

  await recordDelivery(ctx, { deliveryId, sub, event, outcome, createdAt });
};

export const deliverWebhookEvent = async (
  event: DomainEvent,
  ctx: PluginRuntimeContext,
  config: DeliveryConfig,
): Promise<void> => {
  if (!isWebhookSupportedEventType(event.type)) {
    return;
  }

  const result = await ctx.db.query(
    `SELECT id,org_id,actor_id,endpoint,event_types_json,stream_id,secret,enabled,created_at
     FROM webhook_subscriptions
     WHERE org_id=? AND enabled=1`,
    [event.orgId],
  );

  const subscriptions = decodeSqlRows(
    WebhookSubscriptionRowSchema,
    result.rows,
    "webhook_subscriptions",
  );

  const matching = subscriptions.filter((row) => {
    if (row.stream_id !== null && row.stream_id !== event.streamId) {
      return false;
    }

    return parseEventTypes(row.event_types_json).includes(event.type);
  });

  if (matching.length === 0) {
    return;
  }

  await Promise.allSettled(
    matching.map(async (sub) => deliverToSubscription(sub, event, ctx, config)),
  );
};
