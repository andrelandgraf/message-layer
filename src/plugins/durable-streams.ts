import { Predicate } from "effect";
import type { JsonObject } from "../core/schemas.js";
import type { ServerPlugin } from "../plugins.js";
import { registerDurableStreamRoutes } from "./durable-streams/routes.js";
import { StreamWaiterRegistry } from "./durable-streams/shared.js";
import { DURABLE_STREAMS_SCHEMA_SQL } from "./durable-streams/store.js";

export type DurableStreamsPluginOptions = {
  readonly mountPath?: string;
  readonly longPollTimeoutMs?: number;
};

export const durableStreamsPlugin = (
  options?: DurableStreamsPluginOptions | JsonObject,
): ServerPlugin => {
  const mountPath =
    options !== undefined && Predicate.isString(options.mountPath)
      ? options.mountPath
      : "/v1/durable-streams";

  const longPollTimeoutMs =
    options !== undefined && Predicate.isNumber(options.longPollTimeoutMs)
      ? options.longPollTimeoutMs
      : 30_000;

  const waiters = new StreamWaiterRegistry();

  return {
    name: "durable-streams",
    schemaSql: {
      name: "durable-streams",
      sql: DURABLE_STREAMS_SCHEMA_SQL,
    },
    registerRoutes: (ctx) => {
      registerDurableStreamRoutes(mountPath, { ctx, waiters, longPollTimeoutMs });
    },
  };
};
