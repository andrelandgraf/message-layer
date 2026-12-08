import { Predicate } from "effect";
import type { JsonObject } from "../core/schemas.js";
import type { ServerPlugin } from "../plugins.js";
import { registerDssRoutes } from "./durable-streams-storage/routes.js";
import { DSS_SCHEMA_SQL } from "./durable-streams-storage/store.js";
import { StreamWaiterRegistry } from "./durable-streams/shared.js";

export type DurableStreamsStoragePluginOptions = {
  readonly mountPath?: string;
  readonly longPollTimeoutMs?: number;
};

export const durableStreamsStoragePlugin = (
  options?: DurableStreamsStoragePluginOptions | JsonObject,
): ServerPlugin => {
  const mountPath =
    options !== undefined && Predicate.isString(options.mountPath)
      ? options.mountPath
      : "/v1/durable-streams-storage";

  const longPollTimeoutMs =
    options !== undefined && Predicate.isNumber(options.longPollTimeoutMs)
      ? options.longPollTimeoutMs
      : 30_000;

  const waiters = new StreamWaiterRegistry();

  return {
    name: "durable-streams-storage",
    schemaSql: {
      name: "durable-streams-storage",
      sql: DSS_SCHEMA_SQL,
    },
    registerRoutes: (ctx) => {
      registerDssRoutes(mountPath, { ctx, waiters, longPollTimeoutMs });
    },
  };
};
