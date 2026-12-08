import type { Server as HttpServer } from "node:http";
import type { ServerConfig } from "./config.js";
import type { SqlDatabase } from "./db.js";
import type { EventBus } from "./event-bus.js";
import type { MessageLayerHttpApp } from "./http/app.js";
import { apiKeyAuthPlugin } from "./plugins/api-key-auth.js";
import { durableStreamsStoragePlugin } from "./plugins/durable-streams-storage.js";
import { durableStreamsPlugin } from "./plugins/durable-streams.js";
import { eventLoggerPlugin } from "./plugins/event-logger.js";
import { healthMetaPlugin } from "./plugins/health-meta.js";
import { memoryPlugin } from "./plugins/memory.js";
import { principalTokenAuthPlugin } from "./plugins/principal-token-auth.js";
import { requestLoggingPlugin } from "./plugins/request-logging.js";
import { searchPlugin } from "./plugins/search.js";
import { telegramBridgePlugin } from "./plugins/telegram-bridge.js";
import { webhookPlugin } from "./plugins/webhooks.js";
import { websocketPlugin } from "./plugins/websocket.js";
import type { MessageLayerService } from "./service.js";
import type { DomainEvent } from "./types.js";

export type PluginLogger = (message: string) => unknown;

export type FetchHandler = (request: Request, ...args: unknown[]) => Promise<Response> | Response;

export type FetchWrapper = (next: FetchHandler) => FetchHandler;

export type PluginRuntimeContext = {
  app: MessageLayerHttpApp;
  db: SqlDatabase;
  service: MessageLayerService;
  bus: EventBus;
  config: ServerConfig;
  logger: PluginLogger;
  env: NodeJS.ProcessEnv;
  wrapFetch: (wrapper: FetchWrapper) => void;
};

export type PluginSchemaDef = {
  name: string;
  sql: string[];
};

export type ServerPlugin = {
  name: string;
  schemaSql?: PluginSchemaDef | PluginSchemaDef[];
  setup?: (ctx: PluginRuntimeContext) => void | Promise<void>;
  registerRoutes?: (ctx: PluginRuntimeContext) => void | Promise<void>;
  onEvent?: (event: DomainEvent, ctx: PluginRuntimeContext) => void | Promise<void>;
  onServerBound?: (server: HttpServer) => void | Promise<void>;
  dispose?: () => void | Promise<void>;
};

export type PluginFactory = (options?: Record<string, unknown>) => ServerPlugin;

export const builtInPluginFactories: Record<string, PluginFactory> = {
  "request-logging": requestLoggingPlugin,
  "health-meta": healthMetaPlugin,
  "api-key-header-auth": apiKeyAuthPlugin,
  "principal-token-auth": principalTokenAuthPlugin,
  "event-logger": eventLoggerPlugin,
  memory: memoryPlugin,
  search: searchPlugin,
  webhooks: webhookPlugin,
  "durable-streams": durableStreamsPlugin,
  "durable-streams-storage": durableStreamsStoragePlugin,
  websocket: websocketPlugin,
  "telegram-bridge": telegramBridgePlugin,
};

export type PluginSpec =
  | string
  | { name: string; options?: Record<string, unknown> }
  | ServerPlugin;

const isPluginInstance = (spec: PluginSpec): spec is ServerPlugin => {
  if (typeof spec === "string") {
    return false;
  }

  return (
    "setup" in spec ||
    "registerRoutes" in spec ||
    "onEvent" in spec ||
    "onServerBound" in spec ||
    "dispose" in spec ||
    "schemaSql" in spec
  );
};

export const instantiatePlugins = (specs: PluginSpec[]): ServerPlugin[] =>
  specs.map((spec) => {
    if (isPluginInstance(spec)) {
      return spec;
    }

    const name = typeof spec === "string" ? spec : spec.name;
    const options = typeof spec === "string" ? undefined : spec.options;
    const factory = builtInPluginFactories[name];

    if (factory === undefined) {
      throw new Error(`unknown plugin: ${name}`);
    }

    return factory(options);
  });

export const resolvePlugins = (specs: PluginSpec[]): ServerPlugin[] => instantiatePlugins(specs);

export const applyPluginsToApp = async (
  ctx: Omit<PluginRuntimeContext, "wrapFetch">,
  plugins: ServerPlugin[],
): Promise<() => Promise<void>> => {
  let currentFetch: FetchHandler = ctx.app.fetch.bind(ctx.app);

  const runtimeCtx: PluginRuntimeContext = {
    ...ctx,
    wrapFetch: (wrapper) => {
      currentFetch = wrapper(currentFetch);
      ctx.app.fetch = currentFetch;
    },
  };

  const unsubs: (() => void)[] = [];

  for (const plugin of plugins) {
    if (plugin.onEvent !== undefined) {
      const handler = plugin.onEvent.bind(plugin);

      unsubs.push(ctx.bus.subscribe((event) => handler(event, runtimeCtx)));
    }
  }

  for (const plugin of plugins) {
    await plugin.setup?.(runtimeCtx);
  }

  for (const plugin of plugins) {
    await plugin.registerRoutes?.(runtimeCtx);
  }

  return async () => {
    for (const unsub of unsubs) {
      unsub();
    }

    for (const plugin of plugins) {
      await plugin.dispose?.();
    }
  };
};

export const notifyPluginsServerBound = async (
  plugins: ServerPlugin[],
  server: HttpServer,
): Promise<void> => {
  for (const plugin of plugins) {
    await plugin.onServerBound?.(server);
  }
};

export const applyPluginSchemas = async (
  db: SqlDatabase,
  plugins: ServerPlugin[],
  logger: PluginLogger = () => undefined,
): Promise<void> => {
  for (const plugin of plugins) {
    const defs =
      plugin.schemaSql === undefined
        ? []
        : Array.isArray(plugin.schemaSql)
          ? plugin.schemaSql
          : [plugin.schemaSql];

    for (const def of defs) {
      for (const statement of def.sql) {
        const sql = statement.trim();

        if (sql.length === 0) {
          continue;
        }

        await db.query(sql);
      }

      logger(`[plugin-schema] ${plugin.name}/${def.name} applied`);
    }
  }
};

export const createPlugins = resolvePlugins;
