import type { Server as HttpServer } from "node:http";
import { Predicate, Result, Schema } from "effect";
import type { ServerConfig } from "./config.js";
import { formatSchemaError } from "./core/schemas.js";
import type { JsonObject } from "./core/schemas.js";
import type { SqlDatabase } from "./db.js";
import type { EventBus } from "./event-bus.js";
import type { MessageLayerHttpApp } from "./http/app.js";
import { apiKeyAuthPlugin } from "./plugins/api-key-auth.js";
import { durableStreamsStoragePlugin } from "./plugins/durable-streams-storage.js";
import { durableStreamsPlugin } from "./plugins/durable-streams.js";
import { eventLoggerPlugin } from "./plugins/event-logger.js";
import { healthMetaPlugin } from "./plugins/health-meta.js";
import { memoryPlugin } from "./plugins/memory.js";
import { neonDurableStreamsPlugin } from "./plugins/neon-durable-streams.js";
import { principalTokenAuthPlugin } from "./plugins/principal-token-auth.js";
import { requestLoggingPlugin } from "./plugins/request-logging.js";
import { searchPlugin } from "./plugins/search.js";
import { telegramBridgePlugin } from "./plugins/telegram-bridge.js";
import { webhookPlugin } from "./plugins/webhooks.js";
import { websocketPlugin } from "./plugins/websocket.js";
import type { MessageLayerService } from "./service.js";
import type { DomainEvent } from "./types.js";

export type PluginLogger = (message: string) => void;

export type FetchHandler = (request: Request, ...args: unknown[]) => Promise<Response> | Response;

export type FetchWrapper = (next: FetchHandler) => FetchHandler;

export type PluginRuntimeContext = {
  readonly app: MessageLayerHttpApp;
  readonly db: SqlDatabase;
  readonly service: MessageLayerService;
  readonly bus: EventBus;
  readonly config: ServerConfig;
  readonly logger: PluginLogger;
  readonly env: NodeJS.ProcessEnv;
  readonly wrapFetch: (wrapper: FetchWrapper) => void;
};

export type PluginSchemaDef = {
  readonly name: string;
  readonly sql: readonly string[];
};

export type ServerPlugin = {
  readonly name: string;
  readonly schemaSql?: PluginSchemaDef | readonly PluginSchemaDef[];
  readonly setup?: (ctx: PluginRuntimeContext) => void | Promise<void>;
  readonly registerRoutes?: (ctx: PluginRuntimeContext) => void | Promise<void>;
  readonly onEvent?: (event: DomainEvent, ctx: PluginRuntimeContext) => void | Promise<void>;
  readonly onServerBound?: (server: HttpServer) => void | Promise<void>;
  readonly dispose?: () => void | Promise<void>;
};

export type PluginFactory = (options?: JsonObject) => ServerPlugin;

const RequestLoggingOptionsSchema = Schema.Struct({
  prefix: Schema.optional(Schema.String),
});

const HealthMetaOptionsSchema = Schema.Struct({
  version: Schema.optional(Schema.String),
  includeAdapter: Schema.optional(Schema.Boolean),
});

const ApiKeyOptionsSchema = Schema.Struct({
  headerName: Schema.optional(Schema.String),
  envKey: Schema.optional(Schema.String),
  protectedPrefixes: Schema.Array(Schema.String).pipe(Schema.optional),
  strict: Schema.optional(Schema.Boolean),
});

const WebSocketOptionsSchema = Schema.Struct({
  path: Schema.optional(Schema.String),
});

const NeonDurableStreamsOptionsSchema = Schema.Struct({
  connectionString: Schema.optional(Schema.String),
  schema: Schema.optional(Schema.String),
  environmentId: Schema.optional(Schema.String),
  basePath: Schema.optional(Schema.String),
  publicBaseUrl: Schema.optional(Schema.String),
  allowedOrigins: Schema.Array(Schema.String).pipe(Schema.optional),
  allowExternalWrites: Schema.optional(Schema.Boolean),
  mirrorEvents: Schema.optional(Schema.Boolean),
  autoMigrate: Schema.optional(Schema.Boolean),
});

const EventLoggerOptionsSchema = Schema.Struct({
  prefix: Schema.optional(Schema.String),
});

const PrincipalTokenAuthOptionsSchema = Schema.Struct({
  envKey: Schema.optional(Schema.String),
  queryName: Schema.optional(Schema.String),
  injectApiKey: Schema.optional(Schema.Boolean),
  apiKeyEnvKey: Schema.optional(Schema.String),
  apiKeyHeader: Schema.optional(Schema.String),
  protectedPrefixes: Schema.Array(Schema.String).pipe(Schema.optional),
  replayWindowSeconds: Schema.optional(Schema.Finite),
});

const decodeOptional = <A, I>(
  pluginName: string,
  schema: Schema.Codec<A, I>,
  raw: JsonObject | undefined,
): A | undefined => {
  if (raw === undefined) {
    return undefined;
  }

  const decoded = Schema.decodeUnknownResult(schema)(raw);

  if (Result.isFailure(decoded)) {
    throw new Error(
      `invalid options for plugin "${pluginName}": ${formatSchemaError(decoded.failure)}`,
    );
  }

  return decoded.success;
};

const runSequentially = async <T>(
  items: readonly T[],
  fn: (item: T) => Promise<void> | void,
): Promise<void> => {
  await items.reduce<Promise<void>>(
    async (prev, item) => {
      await prev;
      await fn(item);
    },
    Promise.resolve(),
  );
};

export const builtInPluginFactories = {
  "request-logging": (options?: JsonObject) =>
    requestLoggingPlugin(decodeOptional("request-logging", RequestLoggingOptionsSchema, options)),
  "health-meta": (options?: JsonObject) =>
    healthMetaPlugin(decodeOptional("health-meta", HealthMetaOptionsSchema, options)),
  "api-key-header-auth": (options?: JsonObject) => {
    const opts = decodeOptional("api-key-header-auth", ApiKeyOptionsSchema, options);

    return apiKeyAuthPlugin(
      opts === undefined
        ? undefined
        : {
            headerName: opts.headerName,
            envKey: opts.envKey,
            protectedPrefixes:
              opts.protectedPrefixes === undefined ? undefined : [...opts.protectedPrefixes],
            strict: opts.strict,
          },
    );
  },
  "principal-token-auth": (options?: JsonObject) => {
    const opts = decodeOptional("principal-token-auth", PrincipalTokenAuthOptionsSchema, options);

    return principalTokenAuthPlugin(
      opts === undefined
        ? undefined
        : {
            envKey: opts.envKey,
            queryName: opts.queryName,
            injectApiKey: opts.injectApiKey,
            apiKeyEnvKey: opts.apiKeyEnvKey,
            apiKeyHeader: opts.apiKeyHeader,
            protectedPrefixes:
              opts.protectedPrefixes === undefined ? undefined : [...opts.protectedPrefixes],
            replayWindowSeconds: opts.replayWindowSeconds,
          },
    );
  },
  "event-logger": (options?: JsonObject) =>
    eventLoggerPlugin(decodeOptional("event-logger", EventLoggerOptionsSchema, options)),
  memory: (options?: JsonObject) => memoryPlugin(options),
  search: (options?: JsonObject) => searchPlugin(options),
  webhooks: (options?: JsonObject) => webhookPlugin(options),
  "durable-streams": (options?: JsonObject) => durableStreamsPlugin(options),
  "durable-streams-storage": (options?: JsonObject) => durableStreamsStoragePlugin(options),
  "neon-durable-streams": (options?: JsonObject) =>
    neonDurableStreamsPlugin(
      decodeOptional("neon-durable-streams", NeonDurableStreamsOptionsSchema, options),
    ),
  websocket: (options?: JsonObject) =>
    websocketPlugin(decodeOptional("websocket", WebSocketOptionsSchema, options)),
  "telegram-bridge": (options?: JsonObject) => telegramBridgePlugin(options),
} satisfies Record<string, PluginFactory>;

const builtInFactoryMap: ReadonlyMap<string, PluginFactory> = new Map(
  Object.entries(builtInPluginFactories),
);

export type PluginSpec =
  | string
  | { readonly name: string; readonly options?: JsonObject }
  | ServerPlugin;

const isPluginInstance = (spec: PluginSpec): spec is ServerPlugin => {
  if (Predicate.isString(spec)) {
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

const lookupBuiltInFactory = (name: string): PluginFactory | undefined =>
  builtInFactoryMap.get(name);

export const instantiatePlugins = (specs: readonly PluginSpec[]): ServerPlugin[] =>
  specs.map((spec) => {
    if (isPluginInstance(spec)) {
      return spec;
    }

    const name = Predicate.isString(spec) ? spec : spec.name;
    const options = Predicate.isString(spec) ? undefined : spec.options;
    const factory = lookupBuiltInFactory(name);

    if (factory === undefined) {
      throw new Error(`unknown plugin: ${name}`);
    }

    return factory(options);
  });

export const resolvePlugins = (specs: readonly PluginSpec[]): ServerPlugin[] =>
  instantiatePlugins(specs);

export const applyPluginsToApp = async (
  ctx: Omit<PluginRuntimeContext, "wrapFetch">,
  plugins: readonly ServerPlugin[],
): Promise<() => Promise<void>> => {
  let currentFetch: FetchHandler = ctx.app.fetch.bind(ctx.app);

  const runtimeCtx: PluginRuntimeContext = {
    ...ctx,
    wrapFetch: (wrapper) => {
      currentFetch = wrapper(currentFetch);
      ctx.app.fetch = currentFetch;
    },
  };

  const unsubs = plugins.flatMap((plugin) => {
    if (plugin.onEvent === undefined) {
      return [];
    }

    const handler = plugin.onEvent.bind(plugin);

    return [
      ctx.bus.subscribe(async (event) => {
        await handler(event, runtimeCtx);
      }),
    ];
  });

  await runSequentially(plugins, async (plugin) => {
    await plugin.setup?.(runtimeCtx);
  });

  await runSequentially(plugins, async (plugin) => {
    await plugin.registerRoutes?.(runtimeCtx);
  });

  return async () => {
    for (const unsub of unsubs) {
      unsub();
    }

    await runSequentially(plugins, async (plugin) => {
      await plugin.dispose?.();
    });
  };
};

export const notifyPluginsServerBound = async (
  plugins: readonly ServerPlugin[],
  server: HttpServer,
): Promise<void> => {
  await runSequentially(plugins, async (plugin) => {
    await plugin.onServerBound?.(server);
  });
};

const isSchemaDefList = (
  value: PluginSchemaDef | readonly PluginSchemaDef[],
): value is readonly PluginSchemaDef[] => Array.isArray(value);

const normalizeSchemaDefs = (
  schemaSql: PluginSchemaDef | readonly PluginSchemaDef[] | undefined,
): readonly PluginSchemaDef[] => {
  if (schemaSql === undefined) {
    return [];
  }

  return isSchemaDefList(schemaSql) ? schemaSql : [schemaSql];
};

export const applyPluginSchemas = async (
  db: SqlDatabase,
  plugins: readonly ServerPlugin[],
  logger: PluginLogger = () => undefined,
): Promise<void> => {
  await runSequentially(plugins, async (plugin) => {
    const defs = normalizeSchemaDefs(plugin.schemaSql);

    await runSequentially(defs, async (def) => {
      await runSequentially(def.sql, async (statement) => {
        const sql = statement.trim();

        if (sql.length > 0) {
          await db.query(sql);
        }
      });

      logger(`[plugin-schema] ${plugin.name}/${def.name} applied`);
    });
  });
};
