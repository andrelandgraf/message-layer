import { Result, Schema } from "effect";
import { JsonRecordSchema, formatSchemaError } from "./core/schemas.js";
import type { JsonObject } from "./core/schemas.js";
import type { SqlAdapter } from "./db.js";
import { DEFAULT_ARTIFACT_MAX_BYTES } from "./storage.js";
import type { StorageConfig, StorageKind } from "./storage.js";

export type PluginConfigEntry =
  | string
  | {
      readonly name: string;
      readonly options?: JsonObject;
    };

export type ServerConfig = {
  readonly port: number;
  readonly storage: {
    readonly adapter: SqlAdapter;
    readonly path: string;
  };
  readonly artifacts: StorageConfig;
  readonly plugins: readonly PluginConfigEntry[];
};

const PluginConfigEntrySchema = Schema.Union([
  Schema.String,
  Schema.Struct({
    name: Schema.String,
    options: Schema.optional(JsonRecordSchema),
  }),
]);

const S3OptionsConfigSchema = Schema.Struct({
  bucket: Schema.String,
  region: Schema.optional(Schema.String),
  endpoint: Schema.optional(Schema.String),
  forcePathStyle: Schema.optional(Schema.Boolean),
  credentials: Schema.optional(
    Schema.Struct({
      accessKeyId: Schema.String,
      secretAccessKey: Schema.String,
      sessionToken: Schema.optional(Schema.String),
    }),
  ),
  maxBytes: Schema.optional(Schema.Finite),
});

const RawServerConfigSchema = Schema.Struct({
  port: Schema.optional(Schema.Finite),
  storage: Schema.optional(
    Schema.Struct({
      adapter: Schema.optional(Schema.String),
      path: Schema.optional(Schema.String),
    }),
  ),
  artifacts: Schema.optional(
    Schema.Struct({
      kind: Schema.optional(Schema.String),
      basePath: Schema.optional(Schema.String),
      s3Options: Schema.optional(S3OptionsConfigSchema),
      maxBytes: Schema.optional(Schema.Finite),
    }),
  ),
  plugins: Schema.Array(PluginConfigEntrySchema).pipe(Schema.optional),
});

const parseStorageAdapter = (value: string | undefined, label: string): SqlAdapter => {
  if (value === undefined || value.length === 0 || value === "pglite") {
    return "pglite";
  }

  if (value === "postgres") {
    return "postgres";
  }

  throw new Error(`unsupported ${label}: ${value}. Supported: pglite, postgres`);
};

const assertStoragePath = (adapter: SqlAdapter, path: string): void => {
  if (path.trim().length === 0) {
    throw new Error("storage.path must be non-empty");
  }

  if (adapter === "postgres" && path.startsWith("memory://")) {
    throw new Error("postgres adapter requires storage.path to be a Postgres connection string");
  }
};

const parsePluginsFromEnv = (value: string | undefined): PluginConfigEntry[] => {
  if (value === undefined || value.length === 0) {
    return [];
  }

  return value
    .split(",")
    .map((name) => name.trim())
    .filter((name) => name.length > 0)
    .map((name) => ({ name }));
};

const parseArtifactsStorageKind = (value: string | undefined): StorageKind => {
  if (value === undefined || value.length === 0) {
    return "local-fs";
  }

  if (value === "memory" || value === "local-fs" || value === "s3") {
    return value;
  }

  throw new Error(`unsupported ARTIFACTS_STORAGE: ${value}. Supported: memory, local-fs, s3`);
};

const buildS3ArtifactsConfig = (env: NodeJS.ProcessEnv, maxBytes: number): StorageConfig => {
  const bucket = env.ARTIFACTS_S3_BUCKET;

  if (bucket === undefined || bucket.length === 0) {
    throw new Error("ARTIFACTS_S3_BUCKET is required when ARTIFACTS_STORAGE=s3");
  }

  const endpoint = env.ARTIFACTS_S3_ENDPOINT ?? env.S3_ENDPOINT;
  const accessKeyId = env.ARTIFACTS_S3_ACCESS_KEY_ID;
  const secretAccessKey = env.ARTIFACTS_S3_SECRET_ACCESS_KEY;

  const credentials =
    accessKeyId !== undefined &&
    accessKeyId.length > 0 &&
    secretAccessKey !== undefined &&
    secretAccessKey.length > 0
      ? {
          accessKeyId,
          secretAccessKey,
          sessionToken: env.ARTIFACTS_S3_SESSION_TOKEN,
        }
      : undefined;

  return {
    kind: "s3",
    maxBytes,
    s3Options: {
      bucket,
      region: env.ARTIFACTS_S3_REGION ?? env.AWS_REGION ?? "us-east-1",
      endpoint,
      forcePathStyle:
        env.ARTIFACTS_S3_FORCE_PATH_STYLE === "true" ||
        (env.ARTIFACTS_S3_ENDPOINT !== undefined && env.ARTIFACTS_S3_ENDPOINT.length > 0),
      credentials,
    },
  };
};

const defaultArtifactsConfig = (env: NodeJS.ProcessEnv): StorageConfig => {
  const kind = parseArtifactsStorageKind(env.ARTIFACTS_STORAGE);

  const maxBytes =
    env.ARTIFACTS_MAX_BYTES !== undefined && env.ARTIFACTS_MAX_BYTES.length > 0
      ? Number(env.ARTIFACTS_MAX_BYTES)
      : DEFAULT_ARTIFACT_MAX_BYTES;

  if (kind === "memory") {
    return { kind, maxBytes };
  }

  if (kind === "s3") {
    return buildS3ArtifactsConfig(env, maxBytes);
  }

  return {
    kind: "local-fs",
    basePath: env.ARTIFACTS_PATH ?? "./.data/artifacts",
    maxBytes,
  };
};

export const defaultServerConfig = (env: NodeJS.ProcessEnv = process.env): ServerConfig => {
  const adapter = parseStorageAdapter(env.STORAGE_ADAPTER, "STORAGE_ADAPTER");
  const path = env.STORAGE_PATH ?? "memory://server";

  assertStoragePath(adapter, path);

  return {
    port: Number(env.PORT ?? "3000"),
    storage: { adapter, path },
    artifacts: defaultArtifactsConfig(env),
    plugins: parsePluginsFromEnv(env.PLUGINS),
  };
};

const decodeRawServerConfig = (raw: string): typeof RawServerConfigSchema.Type => {
  let rawJson: unknown = undefined;

  try {
    rawJson = JSON.parse(raw);
  } catch {
    throw new Error("MESSAGE_LAYER_CONFIG is not valid JSON");
  }

  const decoded = Schema.decodeUnknownResult(RawServerConfigSchema)(rawJson);

  if (Result.isFailure(decoded)) {
    throw new Error(`MESSAGE_LAYER_CONFIG is invalid: ${formatSchemaError(decoded.failure)}`);
  }

  return decoded.success;
};

export const parseServerConfig = (env: NodeJS.ProcessEnv = process.env): ServerConfig => {
  const raw = env.MESSAGE_LAYER_CONFIG;

  if (raw === undefined || raw.length === 0) {
    return defaultServerConfig(env);
  }

  const parsed = decodeRawServerConfig(raw);
  const defaults = defaultServerConfig(env);

  const adapter = parseStorageAdapter(
    parsed.storage?.adapter ?? defaults.storage.adapter,
    "storage.adapter",
  );

  const artifacts: StorageConfig =
    parsed.artifacts === undefined
      ? defaults.artifacts
      : {
          kind: parseArtifactsStorageKind(parsed.artifacts.kind),
          basePath: parsed.artifacts.basePath ?? defaults.artifacts.basePath,
          s3Options: parsed.artifacts.s3Options ?? defaults.artifacts.s3Options,
          maxBytes: parsed.artifacts.maxBytes ?? defaults.artifacts.maxBytes,
        };

  const storagePath = parsed.storage?.path ?? defaults.storage.path;

  assertStoragePath(adapter, storagePath);

  return {
    port: parsed.port ?? defaults.port,
    storage: { adapter, path: storagePath },
    artifacts,
    plugins: parsed.plugins ?? defaults.plugins,
  };
};

export const loadServerConfig = (env: NodeJS.ProcessEnv = process.env): ServerConfig =>
  parseServerConfig(env);
