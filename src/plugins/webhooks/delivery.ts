import { createHmac, randomUUID } from "node:crypto";
import type { LookupAddress } from "node:dns";
import { request as httpRequest } from "node:http";
import { request as httpsRequest } from "node:https";
import type { LookupFunction } from "node:net";
import { Predicate, Result } from "effect";
import { isWebhookSupportedEventType } from "../../event-support.js";
import type { PluginRuntimeContext } from "../../plugins.js";
import { PermissionError } from "../../types.js";
import type { DomainEvent } from "../../types.js";
import { decodeSqlRows } from "../sql-decode.js";
import {
  BlockedEndpointError,
  resolveSafeWebhookEndpointResult,
} from "../webhook-ssrf-guard.js";
import type {
  ResolvedWebhookEndpoint,
  WebhookEndpointCheckOptions,
} from "../webhook-ssrf-guard.js";
import { WebhookSubscriptionRowSchema, parseEventTypes } from "./schemas.js";
import type { WebhookSubscriptionRow } from "./schemas.js";

export const buildPinnedLookup = (resolved: ResolvedWebhookEndpoint): LookupFunction => {
  const lookup: LookupFunction = (_hostname, options, callback) => {
    const [first] = resolved.addresses;

    if (first === undefined) {
      callback(new Error("no pinned address available"), "", 4);

      return;
    }

    const wantsAll = Predicate.isObject(options) && options.all === true;

    if (wantsAll) {
      const addresses: LookupAddress[] = resolved.addresses.map((addr) => ({
        address: addr.address,
        family: addr.family,
      }));

      callback(null, addresses);

      return;
    }

    callback(null, first.address, first.family);
  };

  return lookup;
};

type WebhookHttpResult = {
  readonly statusCode: number;
  readonly body: string;
  readonly ok: boolean;
};

type WebhookHttpRequestInput = {
  readonly url: URL;
  readonly headers: Readonly<Record<string, string>>;
  readonly body: string;
  readonly timeoutMs: number;
  readonly lookup: LookupFunction | undefined;
};

const sendWebhookHttpRequest = async (
  input: WebhookHttpRequestInput,
): Promise<Result.Result<WebhookHttpResult, Error>> => {
  const { promise, resolve } = Promise.withResolvers<Result.Result<WebhookHttpResult, Error>>();
  const requester = input.url.protocol === "https:" ? httpsRequest : httpRequest;

  const req = requester(
    input.url,
    {
      method: "POST",
      headers: {
        ...input.headers,
        "content-length": String(Buffer.byteLength(input.body, "utf8")),
      },
      lookup: input.lookup,
      signal: AbortSignal.timeout(input.timeoutMs),
    },
    (res) => {
      const statusCode = Number(res.statusCode);

      if (statusCode >= 300 && statusCode < 400) {
        res.resume();
        resolve(
          Result.fail(new BlockedEndpointError("redirect", "webhook endpoint attempted redirect")),
        );

        return;
      }

      const chunks: Buffer[] = [];

      res.on("data", (chunk: Buffer | string) => {
        chunks.push(Buffer.from(chunk));
      });
      res.on("end", () => {
        resolve(
          Result.succeed({
            statusCode,
            body: Buffer.concat(chunks).toString("utf8"),
            ok: statusCode >= 200 && statusCode < 300,
          }),
        );
      });
      res.on("error", (err) => {
        resolve(Result.fail(err));
      });
    },
  );

  req.on("error", (err) => {
    resolve(Result.fail(err));
  });
  req.end(input.body);

  return promise;
};

export const dispatchPinnedWebhookRequest = async (
  resolved: ResolvedWebhookEndpoint,
  headers: Readonly<Record<string, string>>,
  body: string,
  timeoutMs: number,
): Promise<WebhookHttpResult> => {
  const result = await sendWebhookHttpRequest({
    url: resolved.url,
    headers,
    body,
    timeoutMs,
    lookup: buildPinnedLookup(resolved),
  });

  if (Result.isFailure(result)) {
    throw result.failure;
  }

  return result.success;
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

const sendUnpinnedWebhookRequest = async (
  url: URL,
  headers: Readonly<Record<string, string>>,
  body: string,
  timeoutMs: number,
): Promise<Result.Result<WebhookHttpResult, Error>> => {
  try {
    const res = await fetch(url, {
      method: "POST",
      headers,
      body,
      redirect: "follow",
      signal: AbortSignal.timeout(timeoutMs),
    });

    return Result.succeed({
      statusCode: res.status,
      body: await res.text(),
      ok: res.ok,
    });
  } catch (error) {
    const message = String(error).replace(/^[A-Za-z]*Error:\s*/u, "");

    return Result.fail(new Error(message, { cause: error }));
  }
};

const dispatchWebhookRequest = async (
  params: WebhookDispatchParams,
  resolved: ResolvedWebhookEndpoint,
): Promise<Result.Result<WebhookHttpResult, Error>> => {
  if (params.endpointCheckOptions.allowPrivateNetworks === true) {
    return sendUnpinnedWebhookRequest(
      resolved.url,
      params.headers,
      params.body,
      params.timeoutMs,
    );
  }

  return sendWebhookHttpRequest({
    url: resolved.url,
    headers: params.headers,
    body: params.body,
    timeoutMs: params.timeoutMs,
    lookup: buildPinnedLookup(resolved),
  });
};

const executeWebhookHttpCall = async (params: WebhookDispatchParams): Promise<DeliveryOutcome> => {
  const resolved = await resolveSafeWebhookEndpointResult(
    params.sub.endpoint,
    params.endpointCheckOptions,
  );

  if (Result.isFailure(resolved)) {
    return {
      statusCode: null,
      responseBody: null,
      success: false,
      errorMessage: formatDeliveryError(resolved.failure),
    };
  }

  const response = await dispatchWebhookRequest(params, resolved.success);

  if (Result.isFailure(response)) {
    return {
      statusCode: null,
      responseBody: null,
      success: false,
      errorMessage: formatDeliveryError(response.failure),
    };
  }

  return {
    statusCode: response.success.statusCode,
    responseBody: response.success.body,
    success: response.success.ok,
    errorMessage: null,
  };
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

  const { streamId } = event;

  if (streamId !== null && streamId.length > 0) {
    try {
      await ctx.service.assertCanReadStream(
        { actorId: sub.actor_id, orgId: sub.org_id, scopes: [], provider: "webhook" },
        streamId,
      );
    } catch (error) {
      const reason = error instanceof PermissionError ? error.message : "access check failed";

      await recordDelivery(ctx, {
        deliveryId,
        sub,
        event,
        outcome: {
          statusCode: null,
          success: false,
          responseBody: null,
          errorMessage: `PERMISSION_DENIED: ${reason}`,
        },
        createdAt,
      });

      return;
    }
  }

  const body = JSON.stringify({ deliveryId, subscriptionId: sub.id, event });

  const signature =
    sub.secret !== null && sub.secret.length > 0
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
