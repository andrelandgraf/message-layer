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
  createNeonDurableStreamsClient,
  createNeonDurableStreamsTransport,
  decodeDomainEventFrames,
  isValidStreamId,
  matchesBasePath,
  migrateNeonDurableStreams,
  normalizeBasePath,
  parseDurableStreamPath,
  resolveMirrorActions,
  toDurableStreamPath,
  toTransportErrorMessage,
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

    expect(toTransportErrorMessage(new Error("boom"))).toBe("boom");
    expect(toTransportErrorMessage("raw-cause")).toBe("raw-cause");
  });

  it("resolves mirror actions (including thread deletions) and decodes domain event frames", () => {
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
      payload: { kind: "channel.deleted", channelId: "ch_1", threadIds: ["th_1", "../skip", "th_2"] },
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

    expect(resolveMirrorActions(appendEvent)).toEqual([{ kind: "append", streamId: "ch_1" }]);
    expect(resolveMirrorActions(deleteEvent)).toEqual([
      { kind: "delete", streamId: "ch_1" },
      { kind: "delete", streamId: "th_1" },
      { kind: "delete", streamId: "th_2" },
    ]);
    expect(resolveMirrorActions(invalidDeleteEvent)).toEqual([]);
    expect(resolveMirrorActions(orgEvent)).toEqual([]);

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

  it("mirrors channel and thread events, enforces privacy, blocks spoofed mirror subject, and deletes thread streams on channel deletion", async () => {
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

      const rootMsg = await service.appendMessage(aliceP, {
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

      const threadId = await service.createThread(aliceP, pubCh, rootMsg.messageId, "public");

      await service.appendMessage(aliceP, {
        streamType: "thread",
        streamId: threadId,
        idempotencyKey: "k-thread-1",
        parts: [{ type: "text", payload: { text: "thread-reply" } }],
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

      const threadHead = await Effect.runPromise(aliceClient.head(threadId));

      expect(threadHead.exists).toBe(true);

      // Nonexistent stream IDs return 403 (preventing private-channel enumeration).
      const missingHeadExit = await Effect.runPromiseExit(aliceClient.head("ch_missing"));

      expect(Exit.isFailure(missingHeadExit)).toBe(true);

      const replay = await Effect.runPromise(aliceClient.readEvents(pubCh));

      expect(replay.upToDate).toBe(true);
      expect(replay.events.filter((e) => e.type === "message.appended")).toHaveLength(2);
      expect(replay.events[0]?.type).toBe("channel.created");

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

      expect(Exit.isFailure(await Effect.runPromiseExit(bobClient.readEvents(privCh)))).toBe(true);

      const outsiderClient = createNeonDurableStreamsClient({
        baseUrl: "http://localhost",
        fetch: transport.fetch,
        headers: principalHeaders(outsiderP),
      });

      expect(Exit.isFailure(await Effect.runPromiseExit(outsiderClient.readEvents(pubCh)))).toBe(
        true,
      );

      // External writes are rejected by default even for authorized channel members.
      expect(Exit.isFailure(await Effect.runPromiseExit(aliceClient.createStream(pubCh)))).toBe(
        true,
      );

      // External principal attempting to impersonate the internal mirror subject is denied (403).
      const spoofedSubjectRes = await transport.fetch(
        new Request(`http://localhost/v1/stream/streams/${pubCh}`, {
          method: "PUT",
          headers: {
            "content-type": "application/json",
            ...principalHeaders(makePrincipal(org1, "__message_layer_internal_mirror__")),
          },
        }),
      );

      expect(spoofedSubjectRes.status).toBe(403);

      // Invalid path outside streams/<id> is rejected -> 403.
      const badPathRes = await transport.fetch(
        new Request("http://localhost/v1/stream/other/path", {
          method: "GET",
          headers: principalHeaders(aliceP),
        }),
      );

      expect(badPathRes.status).toBe(403);

      // Channel deletion deletes BOTH the channel stream AND its child thread streams in durable_streams.
      await service.deleteChannel(aliceP, pubCh);
      await transport.flush();

      const activePaths = await pool.query<{ path: string }>(
        "SELECT path FROM durable_streams.paths WHERE tenant_id = $1 AND active_stream_id IS NOT NULL",
        [org1],
      );

      expect(activePaths.rows.map((row) => row.path)).toEqual([`streams/${privCh}`]);

      const health = await transport.inspectHealth();

      expect(health.ready).toBe(true);
      expect(health.mode).toBe("hot-log");

      const maintained = await transport.maintain({ maxChunks: 4 });

      expect(maintained.sealed).toBe(0);

      // Non-stream events and closed-transport mirror calls are no-ops.
      await transport.mirrorEvent({
        type: "org.created",
        payload: { name: "x" },
        orgId: org1,
        streamId: null,
        streamSeq: null,
        createdAt: new Date().toISOString(),
      });

      await transport.close();
      await transport.close();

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

  it("supports external writes, idempotent producers, custom auth, real HTTP error paths, and authorization error propagation", async () => {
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

    const transport = createNeonDurableStreamsTransport({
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
    });

    try {
      const client = createNeonDurableStreamsClient({
        baseUrl: "http://localhost",
        basePath: "/streams-api",
        fetch: transport.fetch,
        headers: { authorization: "Bearer writer-token" },
      });

      await Effect.runPromise(client.createStream(channelId));

      const evt: DomainEvent = {
        type: "message.appended",
        payload: { text: "hello" },
        orgId,
        streamId: channelId,
        streamSeq: 1,
        createdAt: "2026-12-07T00:00:00.000Z",
      };

      const first = await Effect.runPromise(
        client.appendEvent(channelId, evt, { id: "p1", epoch: 0, seq: 0 }),
      );
      const dup = await Effect.runPromise(
        client.appendEvent(channelId, evt, { id: "p1", epoch: 0, seq: 0 }),
      );

      expect(first.deduplicated).toBe(false);
      expect(dup.deduplicated).toBe(true);

      expect(await Effect.runPromise(client.deleteStream(channelId))).toBe(true);
      expect(await Effect.runPromise(client.deleteStream(channelId))).toBe(false);
      expect(await Effect.runPromise(client.head(channelId))).toEqual({
        exists: false,
        nextOffset: null,
        contentType: null,
      });

      expect(errors).toEqual([]);
    } finally {
      await transport.close();
    }

    // Real loopback HTTP server exercising client error paths (500, invalid JSON, aborted response body, unreachable port).
    expect(() => createNeonDurableStreamsClient({ baseUrl: "   " })).toThrow(/non-empty baseUrl/u);

    const faultServer = createHttpServer((req, res) => {
      if (req.url?.includes("bad-json")) {
        res.statusCode = 200;
        res.setHeader("content-type", "application/json");
        res.end("not-json");

        return;
      }

      if (req.url?.includes("aborted-body")) {
        res.writeHead(500, { "content-length": "100" });
        res.flushHeaders();
        res.write("partial");
        setTimeout(() => res.destroy(), 15);

        return;
      }

      res.statusCode = 500;
      res.end("boom");
    });

    await new Promise<void>((resolve) => faultServer.listen(0, "127.0.0.1", () => resolve()));
    const { port: faultPort } = faultServer.address() as AddressInfo;

    // Acquire and immediately release an ephemeral port to trigger a real ECONNREFUSED transport error.
    const closedServer = createHttpServer();

    await new Promise<void>((resolve) => closedServer.listen(0, "127.0.0.1", () => resolve()));
    const { port: closedPort } = closedServer.address() as AddressInfo;

    await new Promise<void>((resolve) => closedServer.close(() => resolve()));

    try {
      const faultClient = createNeonDurableStreamsClient({
        baseUrl: `http://127.0.0.1:${faultPort}`,
      });

      const unreachableClient = createNeonDurableStreamsClient({
        baseUrl: `http://127.0.0.1:${closedPort}`,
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
        faultClient.createStream("s1"),
        faultClient.appendEvent("s1", sampleEvent),
        faultClient.readEvents("s1"),
        faultClient.head("s1"),
        faultClient.deleteStream("s1"),
        faultClient.readEvents("bad-json"),
        faultClient.createStream("aborted-body"),
        unreachableClient.readEvents("s1"),
      ]) {
        expect(Exit.isFailure(await Effect.runPromiseExit(eff))).toBe(true);
      }
    } finally {
      await new Promise<void>((resolve) => faultServer.close(() => resolve()));
    }

    // migrateNeonDurableStreams failure path.
    expect(
      Exit.isFailure(
        await Effect.runPromiseExit(
          migrateNeonDurableStreams(pool, { schema: "invalid schema!" }),
        ),
      ),
    ).toBe(true);

    // Unmigrated schema logs errors via default onError + mirror logging, and non-permission errors propagate as 500.
    const brokenLogs: string[] = [];

    const brokenTransport = createNeonDurableStreamsTransport({
      pool,
      service,
      schema: "unmigrated_schema",
      environmentId: "env-broken",
      logger: (msg) => brokenLogs.push(msg),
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

    // Unexpected DB error inside authorize (after disposing service runtime) propagates as 500 (not 403) and reports via onError.
    const authErrorLogs: string[] = [];
    const authErrTransport = createNeonDurableStreamsTransport({
      pool,
      service,
      schema: "ds_ext",
      environmentId: "env-ext",
      logger: (msg) => authErrorLogs.push(msg),
    });

    await service.dispose();

    const auth500Res = await authErrTransport.fetch(
      new Request(`http://localhost/v1/stream/streams/${channelId}?offset=-1`, {
        headers: principalHeaders(writer),
      }),
    );

    expect(auth500Res.status).toBe(500);
    expect(authErrorLogs.length).toBeGreaterThan(0);

    // Mirror queue remains isolated if an underlying call throws (e.g. after pool is closed).
    await pool.end();
    await authErrTransport.mirrorEvent({
      type: "message.appended",
      payload: {},
      orgId,
      streamId: channelId,
      streamSeq: 2,
      createdAt: "2026-12-07T00:00:00.000Z",
    });
    await authErrTransport.close();
  });

  it("mounts cleanly as a built-in server plugin, cleans up managed pool on setup failure, and reports 503 on health failure", async () => {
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

    expect((await app.fetch(new Request("http://localhost/health"))).status).toBe(200);
    expect((await app.fetch(new Request("http://localhost/v1/stream/streams/ch_1"))).status).toBe(
      401,
    );

    await cleanup();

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

    expect((await app2.fetch(new Request("http://localhost/v1/stream/_health"))).status).toBe(200);
    await cleanup2();

    // Missing connectionString throws clearly.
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
        [neonDurableStreamsPlugin()],
      ),
    ).rejects.toThrow(/requires a Postgres pool/u);

    // Setup failure with managed pool closes the pool cleanly before rethrowing.
    await expect(
      applyPluginsToApp(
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
        [neonDurableStreamsPlugin({ schema: "invalid schema!" })],
      ),
    ).rejects.toThrow();

    // Setup failure with externally supplied pool also propagates cleanly without closing caller's pool.
    await expect(
      applyPluginsToApp(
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
        [neonDurableStreamsPlugin({ pool, schema: "invalid schema!" })],
      ),
    ).rejects.toThrow();

    // Unmigrated schema makes /_health log and return 503; dispose before setup is safe.
    const healthLogs: string[] = [];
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
        logger: (msg) => healthLogs.push(msg),
        env: {},
      },
      [unmigratedPlugin],
    );

    const unhealthyRes = await appUnmigrated.fetch(
      new Request("http://localhost/v1/stream/_health"),
    );

    expect(unhealthyRes.status).toBe(503);
    expect(healthLogs.some((line) => line.includes("health check failed"))).toBe(true);

    await cleanupUnmigrated();
    await appUnmigrated.dispose();
    await app.dispose();
    await app2.dispose();
    await service.dispose();
  });

  it("recreates and retries once when an ensured stream is deleted externally so no event is dropped", async () => {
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

      await transport.mirrorEvent(event1);

      const httpClient = createNeonDurableStreamsClient({
        baseUrl: `http://127.0.0.1:${port}`,
        headers: principalHeaders(alice),
      });

      expect((await Effect.runPromise(httpClient.readEvents(channelId))).events).toHaveLength(1);
      expect(await Effect.runPromise(httpClient.deleteStream(channelId))).toBe(true);

      // 2nd mirror detects 404, recreates stream, and retries so BOTH event2 and event3 are preserved.
      await transport.mirrorEvent(event2);
      await transport.mirrorEvent(event3);

      const afterRecovery = await Effect.runPromise(httpClient.readEvents(channelId));

      expect(afterRecovery.events.map((e) => e.streamSeq)).toEqual([2, 3]);

      // Recreate failure after 404: delete externally, block new stream inserts in Postgres, then mirror.
      expect(await Effect.runPromise(httpClient.deleteStream(channelId))).toBe(true);
      await pool.query(
        "ALTER TABLE ds_http_rec.streams ADD CONSTRAINT block_recreate CHECK (false) NOT VALID",
      );
      await transport.mirrorEvent({ ...event1, streamSeq: 4 });
      expect(logs.some((line) => line.includes("create streams/"))).toBe(true);

      // Queue error isolation when an event payload cannot be serialized (e.g. BigInt): logs and does not poison subsequent events.
      await pool.query("ALTER TABLE ds_http_rec.streams DROP CONSTRAINT block_recreate");
      await transport.mirrorEvent({
        ...event1,
        payload: { nonSerializable: BigInt(1) },
        streamSeq: 5,
      });
      expect(logs.some((line) => line.includes("mirror failed for"))).toBe(true);

      // Post-cache unexpected append failure after schema drop.
      await transport.mirrorEvent({ ...event1, streamSeq: 6 });
      await pool.query("DROP SCHEMA ds_http_rec CASCADE");
      await transport.mirrorEvent({ ...event1, streamSeq: 7 });
      expect(logs.some((line) => line.includes("append streams/"))).toBe(true);
    } finally {
      await new Promise<void>((resolve) => httpServer.close(() => resolve()));
      await transport.close();
      await service.dispose();
    }
  });
});
