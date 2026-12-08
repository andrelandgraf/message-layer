import { Predicate } from "effect";
import type { JsonObject } from "../core/schemas.js";
import type { ServerPlugin } from "../plugins.js";
import { deriveEncryptionKey } from "./telegram-bridge/crypto-api.js";
import { deliverOutboundTelegramEvent } from "./telegram-bridge/outbound.js";
import { registerTelegramBridgeRoutes } from "./telegram-bridge/routes.js";
import { TELEGRAM_BRIDGE_SCHEMA_SQL } from "./telegram-bridge/schemas.js";

export type TelegramBridgePluginOptions = {
  readonly mountPath?: string;
  readonly telegramApiBaseUrl?: string;
  readonly requestTimeoutMs?: number;
  readonly publicBaseUrl?: string;
  readonly webhookSecretSigningKey?: string;
};

export const telegramBridgePlugin = (
  options?: TelegramBridgePluginOptions | JsonObject,
): ServerPlugin => {
  const mountPath =
    options !== undefined && Predicate.isString(options.mountPath)
      ? options.mountPath
      : "/v1/bridges/telegram";

  const telegramApiBaseUrl =
    options !== undefined && Predicate.isString(options.telegramApiBaseUrl)
      ? options.telegramApiBaseUrl
      : "https://api.telegram.org";

  const requestTimeoutMs =
    options !== undefined && Predicate.isNumber(options.requestTimeoutMs)
      ? options.requestTimeoutMs
      : 5000;

  const optPublicBaseUrl =
    options !== undefined && Predicate.isString(options.publicBaseUrl)
      ? options.publicBaseUrl
      : undefined;

  const optSigningKey =
    options !== undefined && Predicate.isString(options.webhookSecretSigningKey)
      ? options.webhookSecretSigningKey
      : undefined;

  return {
    name: "telegram-bridge",
    schemaSql: {
      name: "telegram-bridge",
      sql: TELEGRAM_BRIDGE_SCHEMA_SQL,
    },
    registerRoutes: (ctx) => {
      const publicBaseUrl = optPublicBaseUrl ?? ctx.env.PUBLIC_BASE_URL;
      const webhookSecretSigningKey = optSigningKey ?? ctx.env.TELEGRAM_WEBHOOK_SECRET_KEY;

      if (publicBaseUrl === undefined || publicBaseUrl.length === 0) {
        throw new Error("telegram-bridge requires publicBaseUrl (or PUBLIC_BASE_URL)");
      }

      if (webhookSecretSigningKey === undefined || webhookSecretSigningKey.length === 0) {
        throw new Error(
          "telegram-bridge requires webhookSecretSigningKey (or TELEGRAM_WEBHOOK_SECRET_KEY)",
        );
      }

      registerTelegramBridgeRoutes(ctx, {
        mountPath,
        telegramApiBaseUrl,
        requestTimeoutMs,
        publicBaseUrl,
        webhookSecretSigningKey,
        encryptionKey: deriveEncryptionKey(webhookSecretSigningKey),
      });
    },
    onEvent: async (event, ctx) => {
      await deliverOutboundTelegramEvent(event, ctx, {
        webhookSecretSigningKey: optSigningKey,
        telegramApiBaseUrl,
        requestTimeoutMs,
      });
    },
  };
};
