import { Predicate } from "effect";
import type { JsonObject } from "../core/schemas.js";
import type { ServerPlugin } from "../plugins.js";
import type { WebhookEndpointCheckOptions } from "./webhook-ssrf-guard.js";
import { deliverWebhookEvent } from "./webhooks/delivery.js";
import { registerWebhookRoutes } from "./webhooks/routes.js";
import { WEBHOOK_SCHEMA_SQL } from "./webhooks/schemas.js";

export { dispatchPinnedWebhookRequest } from "./webhooks/delivery.js";

export { webhookPayloadFromBody } from "./webhooks/schemas.js";

export type WebhookPluginOptions = {
  readonly mountPath?: string;
  readonly timeoutMs?: number;
  readonly defaultSecret?: string;
  readonly allowPrivateNetworks?: boolean;
  readonly lookup?: WebhookEndpointCheckOptions["lookup"];
};

const isLookupFn = (
  value: unknown,
): value is NonNullable<WebhookEndpointCheckOptions["lookup"]> => Predicate.isFunction(value);

export const webhookPlugin = (options?: WebhookPluginOptions | JsonObject): ServerPlugin => {
  const mountPath =
    options !== undefined && Predicate.isString(options.mountPath)
      ? options.mountPath
      : "/v1/webhooks";

  const timeoutMs =
    options !== undefined && Predicate.isNumber(options.timeoutMs) ? options.timeoutMs : 5000;

  const defaultSecret =
    options !== undefined && Predicate.isString(options.defaultSecret)
      ? options.defaultSecret
      : null;

  // SSRF guard defaults to blocking private/loopback/metadata networks so a compromised
  // webhook:subscribe scope cannot probe internal HTTP services unless opted in explicitly.
  const allowPrivateNetworks = options?.allowPrivateNetworks === true;
  const lookup = options !== undefined && isLookupFn(options.lookup) ? options.lookup : undefined;

  const endpointCheckOptions: WebhookEndpointCheckOptions = {
    allowPrivateNetworks,
    lookup,
  };

  return {
    name: "webhooks",
    schemaSql: {
      name: "webhooks",
      sql: WEBHOOK_SCHEMA_SQL,
    },
    registerRoutes: (ctx) => {
      registerWebhookRoutes(ctx, { mountPath, defaultSecret, endpointCheckOptions });
    },
    onEvent: async (event, ctx) => {
      await deliverWebhookEvent(event, ctx, { timeoutMs, endpointCheckOptions });
    },
  };
};
