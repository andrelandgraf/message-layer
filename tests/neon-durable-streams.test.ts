import { createServer as createHttpServer } from "node:http";
import type { AddressInfo } from "node:net";
import { Effect, Exit } from "effect";
import { Pool } from "pg";
import { afterEach, describe, expect, it } from "vitest";
import { InProcessEventBus } from "../src/event-bus.js";
import { createApp } from "../src/http.js";
import { applyPluginsToApp, resolvePlugins } from "../src/plugins.js";
import { neonDurableStreamsPlugin } from "../src/plugins/neon-durable-streams.js";
import { MessageLayer } from "../src/service.js";
import { createPostgresDatabaseFromPool } from "../src/storage/postgres.js";
import {
  DEFAULT_NEON_DURABLE_STREAMS_BASE_PATH,
  DurableStreamTransportError,
  NeonDurableStreamsTransportLive,
  NeonDurableStreamsTransportService,
  createNeonDurableStreamsClient,
  createNeonDurableStreamsTransport,
  createNeonDurableStreamsTransportEffect,
  decodeDomainEventFrames,
  isValidStreamId,
  matchesBasePath,
  migrateNeonDurableStreams,
  normalizeBasePath,
  parseDurableStreamPath,
  resolveMirrorAction,
  toDurableStreamPath,
} from "../src/transports/neon-durable-streams.js";
import type { DomainEvent, Principal } from "../src/types.js";
import { startLocalPostgresServer } from "./helpers/pg-wire-pglite.js";
import type { LocalPostgresServer } from "./helpers/pg-wire-pglite.js";

const ALL_SCOPES = [
  "org:admin",
  "channel:create",
  "channel:admin",
  "thread:create",
  "message:append",
  "stream:read",
  "stream:write",
];

const makePrincipal = (orgId: string, actorId: string): Principal => ({
  orgId,
  actorId,
  scopes: ALL_SCOPES,
  provider: "test",
});

const principalHeaders = (principal: Principal): Readonly<Record<string, string>> => ({
  "x-principal": JSON.stringify(principal),
});

describe("neon-durable-streams protocol helpers", () => {
  it("normalizes and validates basePath and stream paths", () => {
    expect(normalizeBasePath()).toBe(DEFAULT_NEON_DURABLE_STREAMS_BASE_PATH);
    expect(normalizeBasePath(" /v1/custom ")).toBe("/v1/custom");
    expect(() => normalizeBasePath("")).toThrow(/invalid durable-streams basePath/u);
    expect(() => normalizeBasePath("v1/stream")).toThrow(/invalid durable-streams basePath/u);
    expect(() => normalizeBasePath("/v1/stream/")).toThrow(/invalid durable-streams basePath/u);
    expect(() => normalizeBasePath("/v1/../stream")).toThrow(/invalid durable-streams basePath/u);

    expect(isValidStreamId("ch_123.abc-1")).toBe(true);
    expect(isValidStreamId("")).toBe(false);
    expect(isValidStreamId(".")).toBe(false);
    expect(isValidStreamId("..")).toBe(false);
    expect(isValidStreamId("ch/1")).toBe(false);

    expect(toDurableStreamPath("ch_1")).toBe("streams/ch_1");
    expect(() => toDurableStreamPath("../escape")).toThrow(/invalid streamId/u);

    expect(parseDurableStreamPath("streams/ch_1")).toEqual({ streamId: "ch_1" });
    expect(parseDurableStreamPath("/streams/ch_1")).toEqual({ streamId: "ch_1" });
    expect(parseDurableStreamPath("other/ch_1")).toBeNull();
    expect(parseDurableStreamPath("streams/..")).toBeNull();
    expect(parseDurableStreamPath("streams/a/b")).toBeNull();

    expect(matchesBasePath("/v1/stream", "/v1/stream")).toBe(true);
    expect(matchesBasePath("/v1/stream/streams/ch_1", "/v1/stream")).toBe(true);
    expect(matchesBasePath("/v1/streams", "/v1/stream")).toBe(false);
  });

  it("resolves mirror actions and decodes domain event frames", () => {
    const appendEvent: DomainEvent = {
      type: "message.appended",
      payload: { messageId: "m1" },
      orgId: "org_1",
      streamId: "ch_1",
      streamSeq: 1,
      createdAt: "2026-12-07T00:00:00.000Z",
    };

    const deleteEvent: DomainEvent = {
      type: "audit.logged",
      payload: { kind: "channel.deleted", channelId: "ch_1" },
      orgId: "org_1",
      streamId: null,
      streamSeq: null,
      createdAt: "2026-12-07T00:00:00.000Z",
    };

    const invalidDeleteEvent: DomainEvent = {
      type: "audit.logged",
      payload: { kind: "channel.deleted", channelId: "../bad" },
      orgId: "org_1",
      streamId: null,
      streamSeq: null,
      createdAt: "2026-12-07T00:00:00.000Z",
    };

    const orgEvent: DomainEvent = {
      type: "org.created",
      payload: { name: "Acme" },
      orgId: "org_1",
      streamId: null,
      streamSeq: null,
      createdAt: "2026-12-07T00:00:00.000Z",
    };

    expect(resolveMirrorAction(appendEvent)).toEqual({ kind: "append", streamId: "ch_1" });
    expect(resolveMirrorAction(deleteEvent)).toEqual({ kind: "delete", streamId: "ch_1" });
    expect(resolveMirrorAction(invalidDeleteEvent)).toBeNull();
    expect(resolveMirrorAction(orgEvent)).toBeNull();

    expect(decodeDomainEventFrames("   ")).toEqual({ ok: true, events: [] });
    expect(decodeDomainEventFrames(JSON.stringify([appendEvent]))).toEqual({
      ok: true,
      events: [appendEvent],
    });

    const bad = decodeDomainEventFrames("{\"not\":\"array\"}");

    expect(bad.ok).toBe(false);
  });
});

describe("neon-durable-streams transport adapter and plugin", () => {
  const servers: LocalPostgresServer[] = [];
  const pools: Pool[] = [];

  const createPostgresFixture = async () => {
    const pgServer = await startLocalPostgresServer();

    servers.push(pgServer);
    // PGlite is single-session; max: 1 serializes concurrent pg.Pool transactions cleanly.
    const pool = new Pool({ connectionString: pgServer.connectionString, max: 1 });

    pools.push(pool);

    return { pgServer, pool };
  };

  afterEach(async () => {
    while (pools.length > 0) {
      const pool = pools.pop();

      if (pool !== undefined) {
        await pool.end().catch(() => undefined);
      }
    }

    while (servers.length > 0) {
      const srv = servers.pop();

      if (srv !== undefined) {
        await srv.close();
      }
    }
  });

  it("supports createPostgresDatabaseFromPool with external and owned pool lifecycles", async () => {
    const { pgServer } = await createPostgresFixture();
    const sharedPool = new Pool({ connectionString: pgServer.connectionString, max: 1 });

    pools.push(sharedPool);

    const dbShared = await createPostgresDatabaseFromPool(sharedPool, {
      closePool: false,
      initializeSchema: true,
    });

    await dbShared.close?.();

    const checkAfterSharedClose = await sharedPool.query("SELECT 1 AS ok");

    expect(checkAfterSharedClose.rows[0]?.ok).toBe(1);

    const dbSkipInit = await createPostgresDatabaseFromPool(sharedPool, {
      initializeSchema: false,
    });

    const res = await dbSkipInit.query("SELECT 1 AS ok");

    expect(res.rows[0]?.ok).toBe(1);
    await dbSkipInit.close?.();

    const ownedPool = new Pool({ connectionString: pgServer.connectionString, max: 1 });
    const dbOwned = await createPostgresDatabaseFromPool(ownedPool, { closePool: true });

    await dbOwned.close?.();
    expect(ownedPool.ended).toBe(true);
  });

  it("mirrors domain events, enforces privacy, blocks spoofed mirror headers, and supports resumable replay", async () => {
    const { pool } = await createPostgresFixture();
    const db = await createPostgresDatabaseFromPool(pool, { closePool: false });
    const bus = new InProcessEventBus();
    const service = new MessageLayer(db, { bus });
    const logs: string[] = [];

    const applied = await Effect.runPromise(
      migrateNeonDurableStreams(pool, { schema: "durable_streams", environmentId: "env-1" }),
    );

    expect(applied.length).toBeGreaterThan(0);

    const transport = createNeonDurableStreamsTransport({
      pool,
      service,
      bus,
      schema: "durable_streams",
      environmentId: "env-1",
      logger: (msg) => logs.push(msg),
    });

    try {
      const org1 = await service.createOrg("Org 1");
      const org2 = await service.createOrg("Org 2");
      const alice = await service.createActor(org1, "human", "Alice");
      const bob = await service.createActor(org1, "human", "Bob");
      const outsider = await service.createActor(org2, "human", "Outsider");

      const aliceP = makePrincipal(org1, alice);
      const bobP = makePrincipal(org1, bob);
      const outsiderP = makePrincipal(org2, outsider);

      const pubCh = await service.createChannel(aliceP, "general", "public");
      const privCh = await service.createChannel(aliceP, "secret", "private");

      await service.appendMessage(aliceP, {
        streamType: "channel",
        streamId: pubCh,
        idempotencyKey: "k-1",
        parts: [{ type: "text", payload: { text: "msg-1" } }],
      });
      await service.appendMessage(aliceP, {
        streamType: "channel",
        streamId: pubCh,
        idempotencyKey: "k-2",
        parts: [{ type: "text", payload: { text: "msg-2" } }],
      });
      await service.appendMessage(aliceP, {
        streamType: "channel",
        streamId: privCh,
        idempotencyKey: "k-3",
        parts: [{ type: "text", payload: { text: "top-secret" } }],
      });

      await transport.flush();

      const aliceClient = createNeonDurableStreamsClient({
        baseUrl: "http://localhost/",
        fetch: transport.fetch,
        headers: principalHeaders(aliceP),
      });

      const head = await Effect.runPromise(aliceClient.head(pubCh));

      expect(head.exists).toBe(true);
      expect(head.nextOffset).toBeTruthy();
      expect(head.contentType).toContain("application/json");

      // Nonexistent stream IDs return 403 (preventing private-channel enumeration).
      const missingHeadExit = await Effect.runPromiseExit(aliceClient.head("ch_missing"));

      expect(Exit.isFailure(missingHeadExit)).toBe(true);

      const replay = await Effect.runPromise(aliceClient.readEvents(pubCh));

      expect(replay.upToDate).toBe(true);
      expect(replay.events.filter((e) => e.type === "message.appended")).toHaveLength(2);
      expect(replay.events[0]?.type).toBe("channel.created");

      // Resuming from saved offset returns no duplicate frames.
      const tail = await Effect.runPromise(
        aliceClient.readEvents(pubCh, { offset: replay.nextOffset ?? undefined }),
      );

      expect(tail.events).toEqual([]);
      expect(tail.upToDate).toBe(true);

      // Private channel isolation: Bob (same org, not member) and Outsider (other org) get 403.
      const bobClient = createNeonDurableStreamsClient({
        baseUrl: "http://localhost",
        fetch: transport.fetch,
        headers: principalHeaders(bobP),
      });

      const bobExit = await Effect.runPromiseExit(bobClient.readEvents(privCh));

      expect(Exit.isFailure(bobExit)).toBe(true);

      const outsiderClient = createNeonDurableStreamsClient({
        baseUrl: "http://localhost",
        fetch: transport.fetch,
        headers: principalHeaders(outsiderP),
      });

      const outsiderExit = await Effect.runPromiseExit(outsiderClient.readEvents(pubCh));

      expect(Exit.isFailure(outsiderExit)).toBe(true);

      // External writes are rejected by default even for authorized channel members.
      const extWriteExit = await Effect.runPromiseExit(aliceClient.createStream(pubCh));

      expect(Exit.isFailure(extWriteExit)).toBe(true);

      // Spoofing internal mirror headers from outside is stripped -> 401.
      const spoofedRes = await transport.fetch(
        new Request(`http://localhost/v1/stream/streams/${pubCh}`, {
          method: "PUT",
          headers: {
            "content-type": "application/json",
            "x-message-layer-internal-mirror": "forged-token",
            "x-message-layer-internal-org": org1,
          },
        }),
      );

      expect(spoofedRes.status).toBe(401);

      // Invalid path outside streams/<id> is rejected -> 403.
      const badPathRes = await transport.fetch(
        new Request("http://localhost/v1/stream/other/path", {
          method: "GET",
          headers: principalHeaders(aliceP),
        }),
      );

      expect(badPathRes.status).toBe(403);

      // Channel deletion propagates and deletes the durable stream (subsequent reads are 403).
      await service.deleteChannel(aliceP, pubCh);
      await transport.flush();

      const deletedHeadExit = await Effect.runPromiseExit(aliceClient.head(pubCh));

      expect(Exit.isFailure(deletedHeadExit)).toBe(true);

      // Health and maintenance succeed cleanly.
      const health = await transport.inspectHealth();

      expect(health.ready).toBe(true);
      expect(health.mode).toBe("hot-log");

      const maintained = await transport.maintain({ maxChunks: 4 });

      expect(maintained.sealed).toBe(0);

      // Ignoring non-stream events and closed transport calls is safe.
      await transport.mirrorEvent({
        type: "org.created",
        payload: { name: "x" },
        orgId: org1,
        streamId: null,
        streamSeq: null,
        createdAt: new Date().toISOString(),
      });

      await transport.close();
      await transport.close(); // idempotent close

      await transport.mirrorEvent({
        type: "message.appended",
        payload: {},
        orgId: org1,
        streamId: privCh,
        streamSeq: 99,
        createdAt: new Date().toISOString(),
      });

      expect(logs).toEqual([]);
    } finally {
      await transport.close();
      await service.dispose();
    }
  });

  it("supports external writes when enabled, idempotent producers, custom auth, Effect layer, and client error paths", async () => {
    const { pool } = await createPostgresFixture();
    const db = await createPostgresDatabaseFromPool(pool, { closePool: false });
    const service = new MessageLayer(db);
    const errors: unknown[] = [];

    await Effect.runPromise(
      migrateNeonDurableStreams(pool, { schema: "ds_ext", environmentId: "env-ext" }),
    );

    const orgId = await service.createOrg("Ext Org");
    const actorId = await service.createActor(orgId, "human", "Writer");
    const writer = makePrincipal(orgId, actorId);
    const channelId = await service.createChannel(writer, "ext", "public");

    await Effect.runPromise(
      Effect.scoped(
        Effect.gen(function* () {
          const transport = yield* NeonDurableStreamsTransportService;

          const client = createNeonDurableStreamsClient({
            baseUrl: "http://localhost",
            basePath: "/streams-api",
            fetch: transport.fetch,
            headers: { authorization: "Bearer writer-token" },
          });

          yield* client.createStream(channelId);

          const evt: DomainEvent = {
            type: "message.appended",
            payload: { text: "hello" },
            orgId,
            streamId: channelId,
            streamSeq: 1,
            createdAt: "2026-12-07T00:00:00.000Z",
          };

          const first = yield* client.appendEvent(channelId, evt, { id: "p1", epoch: 0, seq: 0 });
          const dup = yield* client.appendEvent(channelId, evt, { id: "p1", epoch: 0, seq: 0 });

          expect(first.deduplicated).toBe(false);
          expect(dup.deduplicated).toBe(true);

          const deleted = yield* client.deleteStream(channelId);
          const deletedAgain = yield* client.deleteStream(channelId);
          const headAfterDelete = yield* client.head(channelId);

          expect(deleted).toBe(true);
          expect(deletedAgain).toBe(false);
          expect(headAfterDelete).toEqual({ exists: false, nextOffset: null, contentType: null });
        }).pipe(
          Effect.provide(
            NeonDurableStreamsTransportLive({
              pool,
              service,
              schema: "ds_ext",
              environmentId: "env-ext",
              basePath: "/streams-api",
              allowExternalWrites: true,
              mirrorEvents: false,
              authenticatePrincipal: (req) =>
                req.headers.get("authorization") === "Bearer writer-token" ? writer : null,
              onError: (err) => errors.push(err),
            }),
          ),
        ),
      ),
    );

    expect(errors).toEqual([]);

    // Exercise client validation and failure branches with synthetic HTTP responses.
    expect(() => createNeonDurableStreamsClient({ baseUrl: "   " })).toThrow(/non-empty baseUrl/u);

    const errorClient = createNeonDurableStreamsClient({
      baseUrl: "http://localhost",
      fetch: async (req) => {
        if (req.url.includes("throw-net")) {
          throw new Error("network down");
        }

        if (req.url.includes("throw-str")) {
          throw "raw-net-error";
        }

        if (req.url.includes("bad-json")) {
          return new Response("not-json", { status: 200 });
        }

        if (req.url.includes("bad-text")) {
          return {
            status: 500,
            headers: new Headers(),
            text: async () => {
              throw new Error("stream broken");
            },
          } as unknown as Response;
        }

        if (req.url.includes("bad-text-str")) {
          return {
            status: 500,
            headers: new Headers(),
            text: async () => {
              throw "raw-text-fail";
            },
          } as unknown as Response;
        }

        return new Response("boom", { status: 500 });
      },
    });

    const sampleEvent: DomainEvent = {
      type: "message.appended",
      payload: {},
      orgId,
      streamId: "s1",
      streamSeq: 1,
      createdAt: "2026-12-07T00:00:00.000Z",
    };

    for (const eff of [
      errorClient.createStream("s1"),
      errorClient.appendEvent("s1", sampleEvent),
      errorClient.readEvents("s1"),
      errorClient.head("s1"),
      errorClient.deleteStream("s1"),
      errorClient.readEvents("bad-json"),
      errorClient.readEvents("throw-net"),
      errorClient.readEvents("throw-str"),
      errorClient.createStream("bad-text"),
      errorClient.createStream("bad-text-str"),
    ]) {
      const exit = await Effect.runPromiseExit(eff);

      expect(Exit.isFailure(exit)).toBe(true);
    }

    // Exercise createNeonDurableStreamsTransportEffect & migrateNeonDurableStreams failure paths.
    const badTransportExit = await Effect.runPromiseExit(
      createNeonDurableStreamsTransportEffect({
        pool,
        service,
        basePath: "no-leading-slash",
      }),
    );

    expect(Exit.isFailure(badTransportExit)).toBe(true);

    const badMigrateExit = await Effect.runPromiseExit(
      migrateNeonDurableStreams(pool, { schema: "invalid schema!" }),
    );

    expect(Exit.isFailure(badMigrateExit)).toBe(true);

    // Exercise mirror failure logging when durable-streams schema is unmigrated or closed.
    const brokenLogs: string[] = [];

    const brokenTransport = createNeonDurableStreamsTransport({
      pool,
      service,
      schema: "unmigrated_schema",
      environmentId: "env-broken",
      logger: (msg) => brokenLogs.push(msg),
      onError: (err) => errors.push(err),
    });

    await brokenTransport.mirrorEvent({
      type: "message.appended",
      payload: {},
      orgId,
      streamId: channelId,
      streamSeq: 1,
      createdAt: "2026-12-07T00:00:00.000Z",
    });
    await brokenTransport.mirrorEvent({
      type: "audit.logged",
      payload: { kind: "channel.deleted", channelId },
      orgId,
      streamId: null,
      streamSeq: null,
      createdAt: "2026-12-07T00:00:00.000Z",
    });
    await brokenTransport.close();

    expect(brokenLogs.length).toBeGreaterThanOrEqual(2);
    expect(new DurableStreamTransportError({ operation: "test", message: "m" })._tag).toBe(
      "DurableStreamTransportError",
    );

    await service.dispose();
  });

  it("mounts cleanly as a built-in server plugin via pool and connectionString", async () => {
    const { pgServer, pool } = await createPostgresFixture();
    const db = await createPostgresDatabaseFromPool(pool, { closePool: false });
    const bus = new InProcessEventBus();
    const service = new MessageLayer(db, { bus });
    const app = createApp(service);

    const plugin = neonDurableStreamsPlugin({
      pool,
      schema: "ds_plugin",
      environmentId: "env-plugin",
      basePath: "/v1/stream",
    });

    const cleanup = await applyPluginsToApp(
      {
        app,
        db,
        service,
        bus,
        config: {
          port: 0,
          storage: { adapter: "postgres", path: pgServer.connectionString },
          artifacts: { kind: "memory" },
          plugins: [],
        },
        logger: () => undefined,
        env: {},
      },
      [plugin],
    );

    const healthRes = await app.fetch(new Request("http://localhost/v1/stream/_health"));

    expect(healthRes.status).toBe(200);
    expect(await healthRes.json()).toMatchObject({ ready: true, mode: "hot-log" });

    // Non-stream routes fall through to the underlying message-layer HTTP app.
    const rootRes = await app.fetch(new Request("http://localhost/health"));

    expect(rootRes.status).toBe(200);

    // Stream routes reach @neon/durable-streams.
    const unauthRes = await app.fetch(new Request("http://localhost/v1/stream/streams/ch_1"));

    expect(unauthRes.status).toBe(401);

    await cleanup();

    // Test built-in plugin registry instantiation with connectionString + autoMigrate: false.
    const resolvedPlugins = resolvePlugins([
      {
        name: "neon-durable-streams",
        options: {
          connectionString: pgServer.connectionString,
          schema: "ds_plugin",
          environmentId: "env-plugin",
          autoMigrate: false,
        },
      },
    ]);

    const app2 = createApp(service);

    const cleanup2 = await applyPluginsToApp(
      {
        app: app2,
        db,
        service,
        bus,
        config: {
          port: 0,
          storage: { adapter: "pglite", path: "memory://" },
          artifacts: { kind: "memory" },
          plugins: [],
        },
        logger: () => undefined,
        env: {},
      },
      resolvedPlugins,
    );

    const h2 = await app2.fetch(new Request("http://localhost/v1/stream/_health"));

    expect(h2.status).toBe(200);
    await cleanup2();

    // Missing connectionString throws clearly.
    const missingPlugin = neonDurableStreamsPlugin();

    await expect(
      applyPluginsToApp(
        {
          app: createApp(service),
          db,
          service,
          bus,
          config: {
            port: 0,
            storage: { adapter: "pglite", path: "memory://" },
            artifacts: { kind: "memory" },
            plugins: [],
          },
          logger: () => undefined,
          env: {},
        },
        [missingPlugin],
      ),
    ).rejects.toThrow(/requires a Postgres pool/u);

    // Also verify fallback to ctx.config.storage.path when adapter is postgres.
    const fromConfigPlugin = neonDurableStreamsPlugin({
      schema: "ds_plugin",
      environmentId: "env-plugin",
      autoMigrate: false,
    });

    const cleanup3 = await applyPluginsToApp(
      {
        app: createApp(service),
        db,
        service,
        bus,
        config: {
          port: 0,
          storage: { adapter: "postgres", path: pgServer.connectionString },
          artifacts: { kind: "memory" },
          plugins: [],
        },
        logger: () => undefined,
        env: {},
      },
      [fromConfigPlugin],
    );

    await cleanup3();

    // Unmigrated schema makes /_health return 503; dispose before setup is also safe.
    const unmigratedPlugin = neonDurableStreamsPlugin({
      pool,
      schema: "never_migrated_schema",
      autoMigrate: false,
    });

    await unmigratedPlugin.dispose?.();

    const appUnmigrated = createApp(service);

    const cleanupUnmigrated = await applyPluginsToApp(
      {
        app: appUnmigrated,
        db,
        service,
        bus,
        config: {
          port: 0,
          storage: { adapter: "postgres", path: pgServer.connectionString },
          artifacts: { kind: "memory" },
          plugins: [],
        },
        logger: () => undefined,
        env: {},
      },
      [unmigratedPlugin],
    );

    const unhealthyRes = await appUnmigrated.fetch(
      new Request("http://localhost/v1/stream/_health"),
    );

    expect(unhealthyRes.status).toBe(503);
    await cleanupUnmigrated();
    await appUnmigrated.dispose();

    await app.dispose();
    await app2.dispose();
    await service.dispose();
  });

  it("recovers when an ensured stream is deleted externally and works over real HTTP fetch", async () => {
    const { pool } = await createPostgresFixture();
    const db = await createPostgresDatabaseFromPool(pool, { closePool: false });
    const service = new MessageLayer(db);
    const logs: string[] = [];

    await Effect.runPromise(
      migrateNeonDurableStreams(pool, { schema: "ds_http_rec", environmentId: "env-http" }),
    );

    const orgId = await service.createOrg("HTTP Org");
    const actorId = await service.createActor(orgId, "human", "Alice");
    const alice = makePrincipal(orgId, actorId);
    const channelId = await service.createChannel(alice, "live", "public");

    const transport = createNeonDurableStreamsTransport({
      pool,
      service,
      schema: "ds_http_rec",
      environmentId: "env-http",
      allowExternalWrites: true,
      logger: (msg) => logs.push(msg),
    });

    const httpServer = createHttpServer((req, res) => {
      const url = `http://127.0.0.1${req.url ?? "/"}`;
      const headers = new Headers();

      for (const [key, val] of Object.entries(req.headers)) {
        if (typeof val === "string") {
          headers.set(key, val);
        }
      }

      const chunks: Buffer[] = [];

      req.on("data", (chunk: Buffer) => chunks.push(chunk));
      req.on("end", () => {
        const body = chunks.length > 0 ? Buffer.concat(chunks) : undefined;
        const webReq = new Request(url, { method: req.method, headers, body });

        void transport.fetch(webReq).then(async (webRes) => {
          res.statusCode = webRes.status;
          webRes.headers.forEach((v, k) => res.setHeader(k, v));
          res.end(Buffer.from(await webRes.arrayBuffer()));
        });
      });
    });

    await new Promise<void>((resolve) => httpServer.listen(0, "127.0.0.1", () => resolve()));
    const { port } = httpServer.address() as AddressInfo;

    try {
      const event1: DomainEvent = {
        type: "message.appended",
        payload: { n: 1 },
        orgId,
        streamId: channelId,
        streamSeq: 1,
        createdAt: "2026-12-07T00:00:00.000Z",
      };

      const event2: DomainEvent = { ...event1, payload: { n: 2 }, streamSeq: 2 };
      const event3: DomainEvent = { ...event1, payload: { n: 3 }, streamSeq: 3 };

      // Mirror 1st event (creates stream + caches in ensuredStreams).
      await transport.mirrorEvent(event1);

      // Use real globalThis.fetch over loopback HTTP to read and then delete the stream out-of-band.
      const httpClient = createNeonDurableStreamsClient({
        baseUrl: `http://127.0.0.1:${port}`,
        headers: principalHeaders(alice),
      });

      const beforeDelete = await Effect.runPromise(httpClient.readEvents(channelId));

      expect(beforeDelete.events).toHaveLength(1);
      expect(await Effect.runPromise(httpClient.deleteStream(channelId))).toBe(true);

      // 2nd mirror hits 404 (evicts cache & logs), 3rd mirror re-creates the stream cleanly.
      await transport.mirrorEvent(event2);
      await transport.mirrorEvent(event3);

      const afterRecovery = await Effect.runPromise(httpClient.readEvents(channelId));

      expect(afterRecovery.events).toHaveLength(1);
      expect(logs.some((line) => line.includes("append streams/"))).toBe(true);
    } finally {
      await new Promise<void>((resolve) => httpServer.close(() => resolve()));
      await transport.close();
      await service.dispose();
    }
  });
});
