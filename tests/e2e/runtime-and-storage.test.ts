import { createServer } from "node:http";
import type { AddressInfo } from "node:net";
import { mkdtemp, mkdir, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { Deferred, Effect, Fiber, Logger, Schema } from "effect";
import { afterEach, describe, expect, it } from "vitest";
import { WebSocket } from "ws";
import { defaultServerConfig, loadServerConfig, parseServerConfig } from "../../src/config.js";
import {
  SqlDecodeError,
  connect,
  createPgliteDatabase,
  createPostgresDatabase,
  decodeFirstSqlRow,
  decodeSqlRow,
  decodeSqlRows,
} from "../../src/db.js";
import { InProcessEventBus } from "../../src/event-bus.js";
import { isWebhookSupportedEventType } from "../../src/event-support.js";
import {
  applyPluginSchemas,
  builtInPluginFactories,
  instantiatePlugins,
} from "../../src/plugins.js";
import {
  createServerMainProgram,
  isUnclaimedUpgradeSocket,
  resolveBoundPort,
  startServer,
} from "../../src/server-runtime.js";
import {
  InMemoryStorageAdapter,
  LocalFileSystemStorageAdapter,
  createStorageAdapter,
  deriveStorageKey,
} from "../../src/storage.js";
import { pglite } from "../../src/storage/pglite.js";
import { postgres } from "../../src/storage/postgres.js";
import { S3StorageAdapter, s3 } from "../../src/storage/s3.js";
import type { DomainEvent, Principal } from "../../src/types.js";
import {
  attachWebSocketServer,
  extractPrincipal,
  rawDataToString,
  sendFrameSafe,
} from "../../src/ws.js";
import { startLocalPostgresServer } from "../helpers/pg-wire-pglite.js";

const cleanups: Array<() => Promise<void>> = [];

afterEach(async () => {
  while (cleanups.length > 0) {
    const fn = cleanups.pop();
    if (fn) {
      await fn();
    }
  }
});

const startMockS3HttpServer = async () => {
  const objects = new Map<string, { body: Buffer; contentType?: string }>();
  let failNextGet = false;

  const server = createServer((req, res) => {
    const url = new URL(req.url ?? "/", "http://127.0.0.1");
    const key = url.pathname;

    if (req.method === "PUT") {
      const chunks: Buffer[] = [];
      req.on("data", (chunk: Buffer) => chunks.push(chunk));
      req.on("end", () => {
        const ct = req.headers["content-type"];
        objects.set(key, {
          body: Buffer.concat(chunks),
          contentType: typeof ct === "string" ? ct : undefined,
        });
        res.statusCode = 200;
        res.end();
      });
      return;
    }

    if (req.method === "GET") {
      if (failNextGet) {
        failNextGet = false;
        res.statusCode = 403;
        res.setHeader("content-type", "application/xml");
        res.end("<Error><Code>AccessDenied</Code><Message>denied</Message></Error>");
        return;
      }

      const hit = objects.get(key);
      if (hit === undefined) {
        res.statusCode = 404;
        res.setHeader("content-type", "application/xml");
        res.end("<Error><Code>NoSuchKey</Code><Message>missing</Message></Error>");
        return;
      }

      res.statusCode = 200;
      if (hit.contentType !== undefined) {
        res.setHeader("content-type", hit.contentType);
      }
      res.end(hit.body);
      return;
    }

    if (req.method === "DELETE") {
      objects.delete(key);
      res.statusCode = 204;
      res.end();
      return;
    }

    res.statusCode = 405;
    res.end();
  });

  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", () => resolve()));
  const { port } = server.address() as AddressInfo;

  return {
    endpoint: `http://127.0.0.1:${port}`,
    setRawObject: (bucket: string, key: string, body: Buffer, contentType?: string) => {
      objects.set(`/${bucket}/${key}`, { body, contentType });
    },
    setFailNextGet: () => {
      failNextGet = true;
    },
    close: () => new Promise<void>((resolve) => server.close(() => resolve())),
  };
};

describe("db adapters and SQL row decoders", () => {
  it("exercises PGlite and PostgresClient over real TCP wire protocol", async () => {
    const pgServer = await startLocalPostgresServer();
    cleanups.push(() => pgServer.close());

    await expect(createPostgresDatabase("   ")).rejects.toThrow("non-empty connection string");

    const pgDb = await connect(pgServer.connectionString, "postgres");
    expect(pgDb.adapter).toBe("postgres");

    const res1 = await pgDb.query("SELECT 1 AS n");
    expect(res1.rows[0]?.n).toBe(1);

    // Parameterized query and committed transaction.
    const txOut = await pgDb.tx(async (tx) => {
      const r = await tx.query("SELECT ?::int AS val", [42]);
      return r.rows[0]?.val;
    });
    expect(txOut).toBe(42);

    // Rolled-back transaction.
    await expect(
      pgDb.tx(async (tx) => {
        await tx.query("SELECT 1");
        throw new Error("force rollback");
      }),
    ).rejects.toThrow("force rollback");

    // Default connect() creates pglite.
    const pgliteDb = await connect();
    expect(pgliteDb.adapter).toBe("pglite");
    await expect(
      pgliteDb.tx(async (tx) => {
        await tx.query("SELECT 1");
        // Close underlying DB mid-tx so ROLLBACK also fails and original error is preserved.
        await pgliteDb.close?.();
        throw new Error("tx failure during closed db");
      }),
    ).rejects.toThrow("tx failure during closed db");

    await pgDb.close?.();

    const pglite2 = await createPgliteDatabase();
    await pglite2.close?.();
  });

  it("decodes SQL rows strictly and throws SqlDecodeError on mismatch", () => {
    const RowSchema = Schema.Struct({ id: Schema.String, count: Schema.Finite });
    expect(decodeSqlRow(RowSchema, { id: "a", count: 1 }, "row")).toEqual({ id: "a", count: 1 });
    expect(decodeSqlRows(RowSchema, [{ id: "a", count: 1 }], "rows")).toEqual([
      { id: "a", count: 1 },
    ]);
    expect(decodeFirstSqlRow(RowSchema, [], "first")).toBeNull();
    expect(decodeFirstSqlRow(RowSchema, [{ id: "b", count: 2 }], "first")).toEqual({
      id: "b",
      count: 2,
    });

    expect(() => decodeSqlRow(RowSchema, { id: 123, count: "bad" }, "broken")).toThrow(
      SqlDecodeError,
    );

    // Storage descriptor helpers.
    expect(pglite()).toEqual({ adapter: "pglite", path: "memory://default" });
    expect(pglite("./data")).toEqual({ adapter: "pglite", path: "./data" });
    expect(postgres("postgres://example.com/db")).toEqual({
      adapter: "postgres",
      path: "postgres://example.com/db",
    });
    expect(() => postgres("   ")).toThrow("non-empty");
    expect(isWebhookSupportedEventType("message.appended")).toBe(true);
  });
});

describe("storage adapters (memory, local-fs, s3)", () => {
  it("covers InMemoryStorageAdapter, LocalFileSystemStorageAdapter, createStorageAdapter, and deriveStorageKey", async () => {
    expect(deriveStorageKey("org_1", "ab1234")).toBe("org_1/ab/ab1234");

    const mem = createStorageAdapter({ kind: "memory" });
    expect(mem).toBeInstanceOf(InMemoryStorageAdapter);
    expect(await mem.get("missing")).toBeNull();
    await mem.put("k1", Buffer.from("hello"), { contentType: "text/plain" });
    expect((await mem.get("k1"))?.content.toString("utf8")).toBe("hello");
    await mem.delete("k1");
    expect(await mem.get("k1")).toBeNull();

    expect(() => createStorageAdapter({ kind: "local-fs" })).toThrow("artifacts.basePath");
    expect(() => createStorageAdapter({ kind: "s3" })).toThrow("S3StorageAdapter");
    expect(() => createStorageAdapter({ kind: "unknown" as never })).toThrow(
      "unsupported storage kind",
    );

    const dir = await mkdtemp(join(tmpdir(), "ml-storage-"));
    cleanups.push(() => rm(dir, { recursive: true, force: true }));

    const fsAdapter = createStorageAdapter({ kind: "local-fs", basePath: dir });
    expect(fsAdapter).toBeInstanceOf(LocalFileSystemStorageAdapter);

    // Invalid keys and path escape attempts.
    await expect(fsAdapter.get("")).rejects.toThrow("invalid storage key");
    await expect(fsAdapter.get("../secret")).rejects.toThrow("invalid storage key");
    await expect(fsAdapter.get("/etc/passwd")).rejects.toThrow("invalid storage key");
    await expect(fsAdapter.get("\\windows")).rejects.toThrow("invalid storage key");
    await expect(fsAdapter.get(".")).rejects.toThrow("escape attempt");

    expect(await fsAdapter.get("missing/key")).toBeNull();
    await fsAdapter.put("sub/file.txt", Buffer.from("data"), { contentType: "text/plain" });
    const loaded = await fsAdapter.get("sub/file.txt");
    expect(loaded).toEqual({ content: Buffer.from("data"), contentType: "text/plain", size: 4 });

    // Sidecar metadata without explicit size falls back to content.byteLength.
    await writeFile(
      join(dir, "sub/file.txt.meta.json"),
      JSON.stringify({ contentType: "text/markdown" }),
    );
    const loadedNoSize = await fsAdapter.get("sub/file.txt");
    expect(loadedNoSize?.size).toBe(4);
    expect(loadedNoSize?.contentType).toBe("text/markdown");

    // Corrupt metadata throws.
    await writeFile(join(dir, "sub/file.txt.meta.json"), "{invalid");
    await expect(fsAdapter.get("sub/file.txt")).rejects.toThrow("corrupt storage metadata");

    // Non-ENOENT filesystem error (EISDIR) is rethrown.
    await mkdir(join(dir, "adir"), { recursive: true });
    await writeFile(
      join(dir, "adir.meta.json"),
      JSON.stringify({ contentType: "application/octet-stream" }),
    );
    await expect(fsAdapter.get("adir")).rejects.toThrow();

    await fsAdapter.delete("sub/file.txt");
    expect(await fsAdapter.get("sub/file.txt")).toBeNull();
  });

  it("covers S3StorageAdapter against a real localhost S3-compatible HTTP server", async () => {
    const s3Server = await startMockS3HttpServer();
    cleanups.push(() => s3Server.close());

    const cfg = s3({
      bucket: "test-bucket",
      endpoint: s3Server.endpoint,
      region: "us-west-2",
      credentials: {
        accessKeyId: "test-key",
        secretAccessKey: "test-secret",
        sessionToken: "test-token",
      },
      maxBytes: 1024,
    });
    expect(cfg.kind).toBe("s3");
    expect(cfg.maxBytes).toBe(1024);

    const adapter = new S3StorageAdapter(cfg.s3Options);
    expect(await adapter.get("missing")).toBeNull();

    await adapter.put("a/b", Buffer.from("payload"), { contentType: "text/plain" });
    const got = await adapter.get("a/b");
    expect(got).toEqual({ content: Buffer.from("payload"), contentType: "text/plain", size: 7 });

    // Object with no Content-Type header defaults to application/octet-stream.
    s3Server.setRawObject("test-bucket", "raw/bin", Buffer.from([1, 2, 3]), undefined);
    const rawGot = await adapter.get("raw/bin");
    expect(rawGot?.contentType).toBe("application/octet-stream");

    // Non-NoSuchKey error rethrows.
    s3Server.setFailNextGet();
    await expect(adapter.get("a/b")).rejects.toThrow();

    await adapter.delete("a/b");
    expect(await adapter.get("a/b")).toBeNull();

    // Constructor branches: no endpoint with explicit forcePathStyle & default credentials/region.
    const defaultClient = new S3StorageAdapter({
      bucket: "default-bucket",
      forcePathStyle: true,
    });
    expect(defaultClient.kind).toBe("s3");

    // Constructor without endpoint and without forcePathStyle.
    const plainClient = new S3StorageAdapter({ bucket: "plain-bucket" });
    expect(plainClient.kind).toBe("s3");

    // Cover res.Body === undefined and Code-only NoSuchKey branch via direct client swap on test instance.
    const internal = plainClient as unknown as {
      client: { send: (cmd: unknown) => Promise<unknown> };
    };
    internal.client = {
      send: async () => ({ Body: undefined }),
    };
    expect(await plainClient.get("empty-body")).toBeNull();

    internal.client = {
      send: async () => {
        throw { Code: "NoSuchKey" };
      },
    };
    expect(await plainClient.get("code-only-missing")).toBeNull();
  });
});

describe("config, event-bus, plugins, server-runtime, and server CLI", () => {
  it("covers all env and JSON config branches in config.ts", () => {
    const def = defaultServerConfig({});
    expect(def.storage.adapter).toBe("pglite");
    expect(def.artifacts.kind).toBe("local-fs");

    expect(() => defaultServerConfig({ STORAGE_ADAPTER: "sqlite" })).toThrow("unsupported");
    expect(() => defaultServerConfig({ STORAGE_PATH: "   " })).toThrow("non-empty");
    expect(() =>
      defaultServerConfig({ STORAGE_ADAPTER: "postgres", STORAGE_PATH: "memory://x" }),
    ).toThrow("Postgres connection string");

    const pgCfg = defaultServerConfig({
      STORAGE_ADAPTER: "postgres",
      STORAGE_PATH: "postgres://example.com/db",
      PLUGINS: "health-meta, , request-logging",
      ARTIFACTS_STORAGE: "memory",
      ARTIFACTS_MAX_BYTES: "2048",
    });
    expect(pgCfg.storage.adapter).toBe("postgres");
    expect(pgCfg.plugins).toEqual([{ name: "health-meta" }, { name: "request-logging" }]);
    expect(pgCfg.artifacts).toEqual({ kind: "memory", maxBytes: 2048 });

    expect(() => defaultServerConfig({ ARTIFACTS_STORAGE: "gcs" })).toThrow(
      "unsupported ARTIFACTS_STORAGE",
    );
    expect(() => defaultServerConfig({ ARTIFACTS_STORAGE: "s3" })).toThrow(
      "ARTIFACTS_S3_BUCKET is required",
    );

    const s3Cfg = defaultServerConfig({
      ARTIFACTS_STORAGE: "s3",
      ARTIFACTS_S3_BUCKET: "b1",
      ARTIFACTS_S3_ENDPOINT: "http://127.0.0.1:9000",
      ARTIFACTS_S3_ACCESS_KEY_ID: "ak",
      ARTIFACTS_S3_SECRET_ACCESS_KEY: "sk",
      ARTIFACTS_S3_SESSION_TOKEN: "st",
      ARTIFACTS_S3_REGION: "eu-west-1",
    });
    expect(s3Cfg.artifacts.kind).toBe("s3");
    expect(s3Cfg.artifacts.s3Options?.forcePathStyle).toBe(true);
    expect(s3Cfg.artifacts.s3Options?.credentials?.accessKeyId).toBe("ak");

    const s3NoCreds = defaultServerConfig({
      ARTIFACTS_STORAGE: "s3",
      ARTIFACTS_S3_BUCKET: "b2",
      S3_ENDPOINT: "http://127.0.0.1:9001",
      AWS_REGION: "ap-south-1",
    });
    expect(s3NoCreds.artifacts.s3Options?.credentials).toBeUndefined();
    expect(s3NoCreds.artifacts.s3Options?.region).toBe("ap-south-1");

    const s3DefaultRegion = defaultServerConfig({
      ARTIFACTS_STORAGE: "s3",
      ARTIFACTS_S3_BUCKET: "b3",
      ARTIFACTS_S3_FORCE_PATH_STYLE: "true",
    });
    expect(s3DefaultRegion.artifacts.s3Options?.region).toBe("us-east-1");
    expect(s3DefaultRegion.artifacts.s3Options?.forcePathStyle).toBe(true);

    expect(() => parseServerConfig({ MESSAGE_LAYER_CONFIG: "{" })).toThrow("not valid JSON");
    expect(() =>
      parseServerConfig({ MESSAGE_LAYER_CONFIG: JSON.stringify({ port: "nope" }) }),
    ).toThrow("MESSAGE_LAYER_CONFIG is invalid");

    // Empty JSON config falls back to all defaults.
    const emptyJsonCfg = loadServerConfig({ MESSAGE_LAYER_CONFIG: "{}" });
    expect(emptyJsonCfg.port).toBe(3000);
    expect(emptyJsonCfg.storage.adapter).toBe("pglite");

    // Partial artifacts override inherits default basePath/s3Options/maxBytes.
    const partialArtifactsCfg = loadServerConfig({
      MESSAGE_LAYER_CONFIG: JSON.stringify({
        artifacts: {},
      }),
    });
    expect(partialArtifactsCfg.artifacts.kind).toBe("local-fs");

    const overridden = loadServerConfig({
      MESSAGE_LAYER_CONFIG: JSON.stringify({
        port: 4321,
        storage: { adapter: "pglite", path: "memory://cfg" },
        artifacts: { kind: "memory", maxBytes: 512 },
        plugins: ["health-meta"],
      }),
    });
    expect(overridden.port).toBe(4321);
    expect(overridden.artifacts.kind).toBe("memory");
    expect(overridden.plugins).toEqual(["health-meta"]);

    // Default process.env call path.
    expect(loadServerConfig().port).toBeGreaterThanOrEqual(0);
    expect(defaultServerConfig().storage.adapter).toBe("pglite");
    expect(parseServerConfig().storage.adapter).toBe("pglite");
  });

  it("covers InProcessEventBus filters, async/sync errors, and listenerCount", async () => {
    const defaultBus = new InProcessEventBus();
    const logs: string[] = [];
    const bus = new InProcessEventBus((m) => logs.push(m));

    const sampleEvent: DomainEvent = {
      id: "ev_1",
      orgId: "org_1",
      streamId: "ch_1",
      streamSeq: 1,
      type: "message.appended",
      actorId: "u1",
      actorType: "human",
      payload: {},
      createdAt: new Date().toISOString(),
    };

    defaultBus.subscribe(() => {
      throw new Error("default logger error");
    });
    defaultBus.publish(sampleEvent);

    const seen: string[] = [];
    const unsub1 = bus.subscribe((e) => {
      seen.push(e.id);
    });
    const unsub2 = bus.subscribe(() => undefined, { orgId: "other" });
    const unsub3 = bus.subscribe(() => undefined, { streamId: "other_stream" });
    const unsub4 = bus.subscribe(() => undefined, { types: ["channel.created"] });
    const unsub5 = bus.subscribe(() => {
      throw new Error("sync boom");
    });
    const unsub6 = bus.subscribe(() => {
      throw "sync non-error";
    });
    const unsub7 = bus.subscribe(async () => {
      throw new Error("async boom");
    });
    const unsub8 = bus.subscribe(async () => {
      throw "async non-error";
    });

    expect(bus.listenerCount()).toBe(8);
    bus.publish(sampleEvent);
    await new Promise((r) => setTimeout(r, 25));

    expect(seen).toEqual(["ev_1"]);
    expect(logs.some((l) => l.includes("sync boom"))).toBe(true);
    expect(logs.some((l) => l.includes("sync non-error"))).toBe(true);
    expect(logs.some((l) => l.includes("async boom"))).toBe(true);
    expect(logs.some((l) => l.includes("async non-error"))).toBe(true);

    for (const u of [unsub1, unsub2, unsub3, unsub4, unsub5, unsub6, unsub7, unsub8]) {
      u();
    }
    expect(bus.listenerCount()).toBe(0);
  });

  it("covers plugins.ts factory options, instance passthrough, and schema application", async () => {
    const db = await createPgliteDatabase();
    cleanups.push(() => db.close?.() ?? Promise.resolve());

    const customPlugin = {
      name: "custom-schema-test",
      schemaSql: [
        { name: "s1", sql: ["CREATE TABLE IF NOT EXISTS _t_cov (id TEXT)", "   "] },
        { name: "s2", sql: ["CREATE TABLE IF NOT EXISTS _t_cov2 (id TEXT)"] },
      ],
    };

    const singleSchemaPlugin = {
      name: "single-schema",
      schemaSql: { name: "s0", sql: ["CREATE TABLE IF NOT EXISTS _t_cov0 (id TEXT)"] },
    };

    const resolved = instantiatePlugins([
      customPlugin,
      singleSchemaPlugin,
      "health-meta",
      { name: "api-key-header-auth" },
      {
        name: "api-key-header-auth",
        options: { headerName: "x-api-key", protectedPrefixes: ["/v1/"] },
      },
      { name: "api-key-header-auth", options: { strict: false } },
      { name: "principal-token-auth" },
      {
        name: "principal-token-auth",
        options: { protectedPrefixes: ["/v1/"], replayWindowSeconds: 60 },
      },
      { name: "principal-token-auth", options: { queryName: "tok" } },
      { name: "event-logger", options: { prefix: "[e]" } },
      { name: "request-logging", options: { prefix: "[r]" } },
      { name: "websocket", options: { path: "/v1/ws" } },
      "memory",
      "search",
      "webhooks",
      "durable-streams",
      "durable-streams-storage",
      "telegram-bridge",
    ]);
    expect(resolved.length).toBe(18);

    expect(() =>
      builtInPluginFactories["request-logging"]({ prefix: 123 as never }),
    ).toThrow("invalid options for plugin");
    expect(() => instantiatePlugins(["nonexistent-plugin"])).toThrow("unknown plugin");

    // Apply schemas with default logger and custom logger.
    await applyPluginSchemas(db, [customPlugin, singleSchemaPlugin, { name: "no-schema" }]);
  });

  it("covers server-runtime.ts (S3 adapter, port errors, close errors, upgrade fallback, main program) and server.ts CLI guard", async () => {
    const s3Server = await startMockS3HttpServer();
    cleanups.push(() => s3Server.close());

    // Start with S3 storage, default console logger, and websocket plugin.
    const srv = await startServer({
      port: 0,
      config: {
        port: 0,
        storage: { adapter: "pglite", path: "memory://" },
        artifacts: {
          kind: "s3",
          s3Options: {
            bucket: "srv-bucket",
            endpoint: s3Server.endpoint,
            credentials: { accessKeyId: "k", secretAccessKey: "s" },
          },
        },
        plugins: ["websocket"],
      },
    });
    cleanups.push(() => srv.close());

    // Trigger event-bus error logger callback on srv.bus.
    srv.bus.subscribe(() => {
      throw new Error("srv bus err");
    });
    srv.bus.publish({
      id: "e",
      orgId: "o",
      streamId: null,
      streamSeq: null,
      type: "org.created",
      actorId: "a",
      actorType: "system",
      payload: {},
      createdAt: new Date().toISOString(),
    });

    // Listen conflict triggers listenServer error path.
    await expect(
      startServer({
        port: srv.port,
        config: {
          port: srv.port,
          storage: { adapter: "pglite", path: "memory://" },
          artifacts: { kind: "memory" },
          plugins: [],
        },
        logger: () => undefined,
      }),
    ).rejects.toThrow();

    // Unclaimed upgrade hits 404 fallback; claimed upgrade does not.
    const res404 = await new Promise<string>((resolve) => {
      const ws = new WebSocket(`ws://127.0.0.1:${srv.port}/not-ws`);
      ws.on("unexpected-response", (_req, res) => {
        resolve(String(res.statusCode));
      });
    });
    expect(res404).toBe("404");

    // Client disconnect mid-request exercises abortOnDisconnect via a slow plugin route.
    let sawAbort = false;
    let routeEntered: (() => void) | undefined;
    const enteredPromise = new Promise<void>((r) => {
      routeEntered = r;
    });
    let wrappedHit = false;
    let onEventHit = false;
    let disposeHit = false;
    const slowSrv = await startServer({
      port: 0,
      config: {
        port: 0,
        storage: { adapter: "pglite", path: "memory://" },
        artifacts: { kind: "memory" },
        plugins: [],
      },
      logger: () => undefined,
    });
    const slowPlugin = {
      name: "slow-disconnect",
      setup: (ctx: { wrapFetch: (w: (next: (r: Request) => Promise<Response> | Response) => (r: Request) => Promise<Response> | Response) => void }) => {
        ctx.wrapFetch((next) => async (req) => {
          wrappedHit = true;
          if (new URL(req.url).pathname === "/slow-disconnect") {
            routeEntered?.();
            await new Promise<void>((resolve) => {
              req.signal.addEventListener("abort", () => {
                sawAbort = true;
                resolve();
              });
              setTimeout(resolve, 1000);
            });
            return new Response("done");
          }
          return next(req);
        });
      },
      onEvent: () => {
        onEventHit = true;
      },
      dispose: () => {
        disposeHit = true;
      },
    };
    // Start a dedicated server with the slow plugin via instantiatePlugins + startServer.
    await slowSrv.close();
    const srvWithPlugin = await startServer({
      port: 0,
      config: {
        port: 0,
        storage: { adapter: "pglite", path: "memory://" },
        artifacts: { kind: "memory" },
        plugins: [slowPlugin as never],
      },
      logger: () => undefined,
    });
    const ac = new AbortController();
    const slowReq = fetch(`${srvWithPlugin.address}/slow-disconnect`, { signal: ac.signal }).catch(
      () => undefined,
    );
    await enteredPromise;
    ac.abort();
    await slowReq;
    await new Promise((r) => setTimeout(r, 30));
    expect(wrappedHit).toBe(true);
    expect(sawAbort).toBe(true);
    srvWithPlugin.bus.publish({
      id: "e_p",
      orgId: "o",
      streamId: null,
      streamSeq: null,
      type: "org.created",
      actorId: "a",
      actorType: "system",
      payload: {},
      createdAt: new Date().toISOString(),
    });
    expect(onEventHit).toBe(true);
    await srvWithPlugin.close();
    expect(disposeHit).toBe(true);

    // isUnclaimedUpgradeSocket helper covers numeric and missing bytesWritten.
    expect(
      isUnclaimedUpgradeSocket({
        destroyed: false,
        writable: true,
        bytesWritten: 0,
        listenerCount: () => 0,
      }),
    ).toBe(true);
    expect(
      isUnclaimedUpgradeSocket({
        destroyed: false,
        writable: true,
        listenerCount: () => 0,
      }),
    ).toBe(true);
    expect(
      isUnclaimedUpgradeSocket({
        destroyed: false,
        writable: true,
        bytesWritten: 10,
        listenerCount: () => 0,
      }),
    ).toBe(false);

    // resolveBoundPort fallback when server is not listening.
    const unbound = createServer();
    expect(resolveBoundPort(unbound, 9999)).toBe(9999);

    // Start server using env (no config, no port) and externally supplied db + storage.
    const extDb = await createPgliteDatabase();
    const extStorage = new InMemoryStorageAdapter();
    const envSrv = await startServer({
      env: { PORT: "0", ARTIFACTS_STORAGE: "memory" },
      db: extDb,
      storage: extStorage,
      logger: () => undefined,
    });
    await envSrv.close();
    // External db must still be usable because startServer did not close it.
    expect((await extDb.query("SELECT 1 AS ok")).rows[0]?.ok).toBe(1);
    await extDb.close?.();

    // Double close exercises closeServer error rejection.
    const srv2 = await startServer({
      port: 0,
      config: {
        port: 0,
        storage: { adapter: "pglite", path: "memory://" },
        artifacts: { kind: "memory" },
        plugins: [],
      },
      logger: () => undefined,
    });
    await srv2.close();
    await expect(srv2.close()).rejects.toThrow();

    // createServerMainProgram with ws string plugin and ws object plugin + clean fiber interrupt.
    const runAndShutdown = async (plugins: Array<string | { readonly name: string }>) => {
      const listeningAddress = Effect.runSync(Deferred.make<string>());
      const captureLogger = Logger.make(({ message }) => {
        const text = Array.isArray(message) ? message.map(String).join(" ") : String(message);
        const match = /message-layer listening on (http:\/\/[^\s]+)/u.exec(text);
        if (match?.[1] !== undefined) {
          Deferred.doneUnsafe(listeningAddress, Effect.succeed(match[1]));
        }
      });

      const fiber = Effect.runFork(
        createServerMainProgram({
          port: 0,
          config: {
            port: 0,
            storage: { adapter: "pglite", path: "memory://" },
            artifacts: { kind: "memory" },
            plugins,
          },
          logger: () => undefined,
        }).pipe(Effect.provide(Logger.layer([captureLogger]))),
      );

      const address = await Effect.runPromise(Deferred.await(listeningAddress));
      const healthBefore = await fetch(`${address}/health`);
      expect(healthBefore.status).toBe(200);

      await Effect.runPromise(Fiber.interrupt(fiber));
      await expect(fetch(`${address}/health`)).rejects.toThrow();
    };

    await runAndShutdown(["websocket"]);
    await runAndShutdown([{ name: "health-meta" }]);
  });
});

describe("ws.ts complete protocol and edge-case coverage", () => {
  it("covers header/query auth, replay, inference, live delivery, revocation, frame errors, and close", async () => {
    const srv = await startServer({
      port: 0,
      config: {
        port: 0,
        storage: { adapter: "pglite", path: "memory://" },
        artifacts: { kind: "memory" },
        plugins: ["websocket"],
      },
      logger: () => undefined,
    });
    cleanups.push(() => srv.close());

    const orgId = await srv.service.createOrg("WS Org");
    const adminId = await srv.service.createActor(orgId, "human", "Admin");
    const memberId = await srv.service.createActor(orgId, "human", "Member");
    const outsiderId = await srv.service.createActor(orgId, "human", "Outsider");
    const admin: Principal = {
      actorId: adminId,
      actorType: "human",
      orgId,
      scopes: ["org:admin", "channel:create", "channel:admin", "thread:create", "message:append"],
      provider: "test",
    };
    const member: Principal = { actorId: memberId, actorType: "human", orgId, scopes: [], provider: "test" };
    const outsider: Principal = { actorId: outsiderId, actorType: "human", orgId, scopes: [], provider: "test" };

    const privChannelId = await srv.service.createChannel(admin, "priv", "private");
    await srv.service.addChannelMember(admin, privChannelId, member.actorId);
    const msg1 = await srv.service.appendMessage(admin, {
      streamId: privChannelId,
      streamType: "channel",
      kind: "message",
      idempotencyKey: "k-1",
      parts: [{ type: "text", payload: { text: "hello replay" } }],
    });
    const threadId = await srv.service.createThread(admin, privChannelId, msg1.messageId, "private");

    // 1. Missing principal -> 401.
    const status401 = await new Promise<number>((resolve) => {
      const ws = new WebSocket(`ws://127.0.0.1:${srv.port}/v1/ws`);
      ws.on("unexpected-response", (_req, res) => resolve(res.statusCode ?? 0));
    });
    expect(status401).toBe(401);

    // 2. Connect via query param ?principal=...
    const connectWs = (url: string, headers?: Record<string, string>) =>
      new Promise<{ ws: WebSocket; frames: Array<Record<string, unknown>> }>((resolve, reject) => {
        const frames: Array<Record<string, unknown>> = [];
        const ws = new WebSocket(url, { headers });
        ws.on("message", (d) => frames.push(JSON.parse(String(d)) as Record<string, unknown>));
        ws.once("open", () => setTimeout(() => resolve({ ws, frames }), 30));
        ws.once("error", reject);
      });

    const waitFrames = async (
      frames: Array<Record<string, unknown>>,
      pred: (f: Record<string, unknown>) => boolean,
    ) => {
      const deadline = Date.now() + 2000;
      while (Date.now() < deadline) {
        const hit = frames.find(pred);
        if (hit !== undefined) {
          return hit;
        }
        await new Promise((r) => setTimeout(r, 15));
      }
      throw new Error(`timed out waiting for frame; got ${JSON.stringify(frames)}`);
    };

    const qConn = await connectWs(
      `ws://127.0.0.1:${srv.port}/v1/ws?principal=${encodeURIComponent(JSON.stringify(member))}`,
    );
    expect(qConn.frames[0]?.type).toBe("welcome");

    // Invalid JSON, invalid schema, ping/pong, unsubscribe unknown.
    qConn.ws.send("{bad-json");
    await waitFrames(qConn.frames, (f) => f.error === "invalid json");

    qConn.ws.send(JSON.stringify({ type: "bogus" }));
    await waitFrames(
      qConn.frames,
      (f) => typeof f.error === "string" && f.error.startsWith("invalid frame:"),
    );

    qConn.ws.send(JSON.stringify({ type: "ping" }));
    await waitFrames(qConn.frames, (f) => f.type === "pong");

    qConn.ws.send(JSON.stringify({ type: "unsubscribe", streamId: "not-subscribed" }));
    await waitFrames(
      qConn.frames,
      (f) => f.type === "unsubscribed" && f.streamId === "not-subscribed",
    );

    // Subscribe without streamType (infers channel) -> replay + subscribed.
    qConn.ws.send(JSON.stringify({ type: "subscribe", streamId: privChannelId }));
    await waitFrames(qConn.frames, (f) => f.type === "subscribed" && f.streamId === privChannelId);

    // Duplicate subscribe -> already subscribed error.
    qConn.ws.send(JSON.stringify({ type: "subscribe", streamId: privChannelId }));
    await waitFrames(qConn.frames, (f) => f.error === "already subscribed");

    // Subscribe to thread without streamType (infers thread).
    qConn.ws.send(JSON.stringify({ type: "subscribe", streamId: threadId }));
    await waitFrames(qConn.frames, (f) => f.type === "subscribed" && f.streamId === threadId);

    // Non-deliverable event on bus is ignored; stale streamSeq <= lastSeq is ignored; live event delivered.
    srv.bus.publish({
      id: "ev_ignore",
      orgId: orgId,
      streamId: privChannelId,
      streamSeq: 99,
      type: "grant.created",
      actorId: "admin",
      actorType: "human",
      payload: {},
      createdAt: new Date().toISOString(),
    });
    srv.bus.publish({
      id: "ev_stale",
      orgId: orgId,
      streamId: privChannelId,
      streamSeq: 1,
      type: "message.appended",
      actorId: "admin",
      actorType: "human",
      payload: {},
      createdAt: new Date().toISOString(),
    });
    await srv.service.appendMessage(admin, {
      streamId: privChannelId,
      streamType: "channel",
      kind: "message",
      idempotencyKey: "k-2",
      parts: [{ type: "text", payload: { text: "live message" } }],
    });
    await waitFrames(
      qConn.frames,
      (f) =>
        f.type === "event" &&
        typeof f.event === "object" &&
        f.event !== null &&
        (f.event as { type?: string }).type === "message.appended" &&
        (f.event as { streamSeq?: number }).streamSeq === 2,
    );

    // Revoke membership mid-subscription -> next event revokes with PERMISSION_DENIED + unsubscribed.
    await srv.service.removeChannelMember(admin, privChannelId, member.actorId);
    await srv.service.appendMessage(admin, {
      streamId: privChannelId,
      streamType: "channel",
      kind: "message",
      idempotencyKey: "k-3",
      parts: [{ type: "text", payload: { text: "after revoke" } }],
    });
    await waitFrames(
      qConn.frames,
      (f) => f.type === "error" && f.code === "PERMISSION_DENIED" && f.streamId === privChannelId,
    );

    // Subscribe to nonexistent stream -> NOT_FOUND error.
    qConn.ws.send(JSON.stringify({ type: "subscribe", streamId: "missing_stream" }));
    await waitFrames(qConn.frames, (f) => f.type === "error" && f.code === "NOT_FOUND");

    // Unsubscribe existing thread subscription.
    qConn.ws.send(JSON.stringify({ type: "unsubscribe", streamId: threadId }));
    await waitFrames(qConn.frames, (f) => f.type === "unsubscribed" && f.streamId === threadId);

    // Outsider subscribe to private channel -> PERMISSION_DENIED.
    const outConn = await connectWs(`ws://127.0.0.1:${srv.port}/v1/ws`, {
      "x-principal": JSON.stringify(outsider),
    });
    outConn.ws.send(JSON.stringify({ type: "subscribe", streamId: privChannelId }));
    await waitFrames(outConn.frames, (f) => f.type === "error" && f.code === "PERMISSION_DENIED");

    // Generic subscribe error (non-PermissionError/non-NotFoundError) + non-PermissionError revocation.
    // Real server backed by an externally owned PGlite DB to exercise replay filtering, null streamSeq, and real closed-DB errors without mocks.
    const errDb = await createPgliteDatabase();
    const errSrv = await startServer({
      port: 0,
      db: errDb,
      config: {
        port: 0,
        storage: { adapter: "pglite", path: "memory://" },
        artifacts: { kind: "memory" },
        plugins: ["websocket"],
      },
      logger: () => {},
    });
    cleanups.push(async () => errSrv.close());
    const errOrg = await errSrv.service.createOrg("ws-err-org");
    const errAdminId = await errSrv.service.createActor(errOrg, "human", "err-admin");
    const errAdmin: Principal = {
      orgId: errOrg,
      actorId: errAdminId,
      actorType: "human",
      provider: "test",
      scopes: ["channel:create", "stream:read"],
    };
    const errCh = await errSrv.service.createChannel(errAdmin, "err-ch", "public");

    // Real DB rows for a non-deliverable event (grant.created) and a deliverable event with null stream_seq
    const nowIso = new Date().toISOString();
    await errSrv.db.query(
      `INSERT INTO events(id, org_id, stream_id, event_type, payload_json, stream_seq, created_at)
       VALUES (?,?,?,?,?,?,?)`,
      ["ev_nd", errOrg, errCh, "grant.created", '{"tag":"nd"}', 1, nowIso],
    );
    await errSrv.db.query(
      `INSERT INTO events(id, org_id, stream_id, event_type, payload_json, stream_seq, created_at)
       VALUES (?,?,?,?,?,?,?)`,
      ["ev_deliv", errOrg, errCh, "message.appended", '{"tag":"deliv"}', 2, nowIso],
    );

    const errPort = errSrv.port;
    const cConn = await connectWs(`ws://127.0.0.1:${errPort}/v1/ws`, {
      "x-principal": JSON.stringify(errAdmin),
    });
    cConn.ws.send(JSON.stringify({ type: "subscribe", streamId: errCh, streamType: "channel", fromSeq: 0 }));
    await waitFrames(cConn.frames, (f) => f.type === "subscribed" && f.streamId === errCh);
    expect(cConn.frames.some((f) => f.type === "event" && (f.event as { payload?: { tag?: string } }).payload?.tag === "deliv")).toBe(true);
    expect(cConn.frames.some((f) => f.type === "event" && (f.event as { payload?: { tag?: string } }).payload?.tag === "nd")).toBe(false);

    // Send binary Buffer frame to cover Buffer path of rawDataToString.
    cConn.ws.send(Buffer.from(JSON.stringify({ type: "ping" })));
    await waitFrames(cConn.frames, (f) => f.type === "pong");

    // Closing the real DB triggers non-PermissionError revocation on live delivery and generic internal error on subscribe.
    await errDb.close?.();
    errSrv.bus.publish({
      id: "ev_rev",
      orgId: errOrg,
      streamId: errCh,
      streamSeq: null,
      type: "message.appended",
      actorId: errAdminId,
      actorType: "human",
      payload: {},
      createdAt: nowIso,
    });
    await waitFrames(cConn.frames, (f) => f.error === "subscription revoked");

    cConn.ws.send(JSON.stringify({ type: "subscribe", streamId: errCh, streamType: "channel" }));
    await waitFrames(cConn.frames, (f) => f.error === "internal error");
    cConn.ws.close();

    // Standalone HTTP server for undefined req.url upgrade path
    const httpSrv = createServer();
    await new Promise<void>((r) => httpSrv.listen(0, "127.0.0.1", () => r()));
    const wsHandle = attachWebSocketServer(httpSrv, srv.service, srv.bus);
    cleanups.push(async () => {
      await wsHandle.close();
      await new Promise<void>((r) => httpSrv.close(() => r()));
    });
    httpSrv.emit("upgrade", { url: undefined, headers: {} }, {}, Buffer.alloc(0));

    // Unit checks on exported ws helpers for all RawData, header array, and send error branches.
    expect(rawDataToString("hello" as unknown as Parameters<typeof rawDataToString>[0])).toBe("hello");
    expect(rawDataToString(Buffer.from("buf"))).toBe("buf");
    expect(rawDataToString([Buffer.from("a"), Buffer.from("b")])).toBe("ab");
    expect(rawDataToString(new TextEncoder().encode("abuf").buffer)).toBe("abuf");

    const hdrVal = JSON.stringify(admin);
    expect(
      extractPrincipal(
        { headers: { "x-principal": [hdrVal] } } as Parameters<typeof extractPrincipal>[0],
        new URL("http://localhost/v1/ws"),
      )?.actorId,
    ).toBe(admin.actorId);

    // sendFrameSafe skips when socket is not OPEN, and cleans up + closes when ws.send throws.
    let cleaned = false;
    let closed = false;
    const closedSocket: Parameters<typeof sendFrameSafe>[0] = {
      readyState: 3,
      OPEN: 1,
      send: () => {
        throw new Error("should not send");
      },
      close: () => {
        closed = true;
      },
    };
    sendFrameSafe(closedSocket, { type: "pong" }, () => {
      cleaned = true;
    });
    expect(cleaned).toBe(false);
    expect(closed).toBe(false);

    const throwingSocket: Parameters<typeof sendFrameSafe>[0] = {
      readyState: 1,
      OPEN: 1,
      send: () => {
        throw new Error("socket send failed");
      },
      close: () => {
        closed = true;
      },
    };
    sendFrameSafe(throwingSocket, { type: "pong" }, () => {
      cleaned = true;
    });
    expect(cleaned).toBe(true);
    expect(closed).toBe(true);

    qConn.ws.close();
    outConn.ws.close();
  });
});
