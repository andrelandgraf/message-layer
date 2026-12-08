import { createServer as createHttpServer } from "node:http";
import type { AddressInfo } from "node:net";
import type { StreamNotifier } from "@neon/durable-streams/neon";
import { Cause, Effect, Exit, Fiber, Tracer } from "effect";
import { Pool } from "pg";
import { afterEach, describe, expect, it } from "vitest";
import { InProcessEventBus } from "../src/event-bus.js";
import { createApp } from "../src/http.js";
import { neonDurableStreamsPlugin } from "../src/plugins/neon-durable-streams.js";
import { applyPluginsToApp, resolvePlugins } from "../src/plugins.js";
import { MessageLayer } from "../src/service.js";
import { createPostgresDatabaseFromPool } from "../src/storage/postgres.js";
import {
  DurableStreamAccessDeniedError,
  DurableStreamNotFoundError,
  DurableStreamTransportError,
  InvalidDurableStreamIdError,
  InvalidDurableStreamOffsetError,
  createNeonDurableStreamsClient,
  createNeonDurableStreamsTransport,
  migrateNeonDurableStreams,
} from "../src/transports/neon-durable-streams.js";
import {
  formatErrorDetail,
  toTransportErrorMessage,
} from "../src/transports/neon-durable-streams/errors.js";
import { createStreamMirrorer } from "../src/transports/neon-durable-streams/mirror.js";
import {
  DEFAULT_NEON_DURABLE_STREAMS_BASE_PATH,
  decodeDomainEventFrames,
  isValidStreamId,
  normalizeBasePath,
  parseDurableStreamPath,
  resolveMirrorActions,
  toDurableStreamPath,
} from "../src/transports/neon-durable-streams/protocol.js";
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

const expectTransportFailure = <A, E>(
  exit: Exit.Exit<A, E>,
  expectedStatus?: number,
): DurableStreamTransportError => {
  expect(Exit.isFailure(exit)).toBe(true);

  if (Exit.isSuccess(exit)) {
    throw new Error("Expected failure exit");
  }

  const err = Cause.squash(exit.cause);

  expect(err).toBeInstanceOf(DurableStreamTransportError);

  if (!(err instanceof DurableStreamTransportError)) {
    throw new Error("Expected DurableStreamTransportError");
  }

  expect(err.status).toBe(expectedStatus);

  return err;
};

const expectAccessDenied = <A, E>(
  exit: Exit.Exit<A, E>,
  expectedStatus: number,
): DurableStreamAccessDeniedError => {
  expect(Exit.isFailure(exit)).toBe(true);

  if (Exit.isSuccess(exit)) {
    throw new Error("Expected failure exit");
  }

  const err = Cause.squash(exit.cause);

  expect(err).toBeInstanceOf(DurableStreamAccessDeniedError);

  if (!(err instanceof DurableStreamAccessDeniedError)) {
    throw new Error("Expected DurableStreamAccessDeniedError");
  }

  expect(err.status).toBe(expectedStatus);

  return err;
};

const expectInvalidStreamId = <A, E>(
  exit: Exit.Exit<A, E>,
  expectedOperation: string,
): InvalidDurableStreamIdError => {
  expect(Exit.isFailure(exit)).toBe(true);

  if (Exit.isSuccess(exit)) {
    throw new Error("Expected failure exit");
  }

  const err = Cause.squash(exit.cause);

  expect(err).toBeInstanceOf(InvalidDurableStreamIdError);

  if (!(err instanceof InvalidDurableStreamIdError)) {
    throw new Error("Expected InvalidDurableStreamIdError");
  }

  expect(err.operation).toBe(expectedOperation);

  return err;
};

const createInProcessNotifier = (): {
  readonly notifier: StreamNotifier;
  readonly enteredLiveWait: Promise<void>;
} => {
  const { promise: enteredLiveWait, resolve: resolveEntered } = Promise.withResolvers<void>();

  return {
    enteredLiveWait,
    notifier: {
      watch: () => {
        resolveEntered();

        return {
          ready: Promise.resolve(),
          close: () => undefined,
        };
      },
      close: () => undefined,
    },
  };
};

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

    expect(toTransportErrorMessage(new Error("boom"))).toBe("boom");
    expect(toTransportErrorMessage("raw-cause")).toBe("raw-cause");

    const pgLikeErr = Object.assign(new Error("relation missing"), { code: "42P01" });
    const noStackErr = Object.assign(new Error("no stack"), { stack: undefined, code: "57P01" });
    const wrappedErr = new Error("mirror failed", { cause: pgLikeErr });

    expect(formatErrorDetail("raw-cause")).toBe("raw-cause");
    expect(formatErrorDetail(pgLikeErr)).toContain("code=42P01");
    expect(formatErrorDetail(noStackErr)).toContain("no stack (code=57P01)");
    expect(formatErrorDetail(wrappedErr)).toContain("Caused by:");
    expect(formatErrorDetail(wrappedErr)).toContain("42P01");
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

    const orgDeletedEvent: DomainEvent = {
      type: "audit.logged",
      payload: {
        kind: "org.deleted",
        orgId: "org_1",
        channelIds: ["ch_1", "../bad"],
        threadIds: ["th_1"],
      },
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
    expect(resolveMirrorActions(orgDeletedEvent)).toEqual([
      { kind: "delete", streamId: "ch_1" },
      { kind: "delete", streamId: "th_1" },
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

  it("mirrors channel and thread events, enforces privacy with 403, blocks external writes and spoofed subjects, and deletes thread streams on channel deletion", async () => {
    const { pool } = await createPostgresFixture();
    const db = await createPostgresDatabaseFromPool(pool, { closePool: false });
    const bus = new InProcessEventBus();
    const service = new MessageLayer(db, { bus });
    const logs: string[] = [];

    const applied = await Effect.runPromise(
      migrateNeonDurableStreams(pool, { environmentId: "env-1" }),
    );

    expect(applied.length).toBeGreaterThan(0);

    expect(() =>
      createNeonDurableStreamsTransport({
        pool,
        service,
        maxLiveSessionMs: 0,
      }),
    ).toThrow(/positive finite number/u);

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
      expectAccessDenied(await Effect.runPromiseExit(aliceClient.head("ch_missing")), 403);

      const replay = await Effect.runPromise(aliceClient.readEvents(pubCh));

      expect(replay.upToDate).toBe(true);
      expect(replay.events.filter((e) => e.type === "message.appended")).toHaveLength(2);
      expect(replay.events[0]?.type).toBe("channel.created");

      const tail = await Effect.runPromise(
        aliceClient.readEvents(pubCh, { offset: replay.nextOffset ?? undefined }),
      );

      expect(tail.events).toEqual([]);
      expect(tail.upToDate).toBe(true);

      // Malformed offset from caller fails with InvalidDurableStreamOffsetError (not a transport fault).
      const badOffsetExit = await Effect.runPromiseExit(
        aliceClient.readEvents(pubCh, { offset: "garbage" }),
      );

      expect(Exit.isFailure(badOffsetExit)).toBe(true);

      if (Exit.isFailure(badOffsetExit)) {
        const err = Cause.squash(badOffsetExit.cause);

        expect(err).toBeInstanceOf(InvalidDurableStreamOffsetError);

        if (err instanceof InvalidDurableStreamOffsetError) {
          expect(err.streamId).toBe(pubCh);
          expect(err.offset).toBe("garbage");
        }
      }

      // Private channel isolation: Bob (same org, not member) and Outsider (other org) get 403.
      const bobClient = createNeonDurableStreamsClient({
        baseUrl: "http://localhost",
        fetch: transport.fetch,
        headers: principalHeaders(bobP),
      });

      expectAccessDenied(await Effect.runPromiseExit(bobClient.readEvents(privCh)), 403);

      const outsiderClient = createNeonDurableStreamsClient({
        baseUrl: "http://localhost",
        fetch: transport.fetch,
        headers: principalHeaders(outsiderP),
      });

      expectAccessDenied(await Effect.runPromiseExit(outsiderClient.readEvents(pubCh)), 403);

      // External writes are always denied (403) even for authorized channel members.
      for (const method of ["PUT", "POST", "DELETE"] as const) {
        const writeRes = await transport.fetch(
          new Request(`http://localhost/v1/stream/streams/${pubCh}`, {
            method,
            headers: {
              "content-type": "application/json",
              ...principalHeaders(aliceP),
            },
            body: method === "POST" ? JSON.stringify({ test: true }) : undefined,
          }),
        );

        expect(writeRes.status).toBe(403);
      }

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

      const remainingStreams = await pool.query<{ path: string }>(
        "SELECT path FROM durable_streams.paths WHERE active_stream_id IS NOT NULL AND path IN ($1, $2)",
        [`streams/${pubCh}`, `streams/${threadId}`],
      );

      expect(remainingStreams.rows).toEqual([]);

      // Org deletion also cleans up every remaining mirrored stream in the org.
      await service.deleteOrg(aliceP, org1);
      await transport.flush();

      const remainingAfterOrgDelete = await pool.query<{ path: string }>(
        "SELECT path FROM durable_streams.paths WHERE active_stream_id IS NOT NULL AND tenant_id = $1",
        [org1],
      );

      expect(remainingAfterOrgDelete.rows).toEqual([]);

      const unauth = await transport.fetch(
        new Request(`http://localhost/v1/stream/streams/${privCh}?offset=-1`),
      );

      expect(unauth.status).toBe(401);

      const health = await transport.inspectHealth();

      expect(health.ready).toBe(true);
      expect(health.mode).toBe("hot-log");

      const maint = await transport.maintain({ maxChunks: 4, timeBudgetMs: 1000 });

      expect(maint.sealed).toBeGreaterThanOrEqual(0);

      await transport.close();
      await transport.close();
      await bus.publish({
        type: "message.appended",
        payload: {},
        orgId: org1,
        streamId: privCh,
        streamSeq: 99,
        createdAt: "2026-12-07T00:00:00.000Z",
      });

      expect(logs).toEqual([]);
    } finally {
      await transport.close();
      await service.dispose();
    }
  });

  it("terminates live reads when session expires and blocks removed private-channel members on reconnect", async () => {
    const { pool } = await createPostgresFixture();
    const db = await createPostgresDatabaseFromPool(pool, { closePool: false });
    const bus = new InProcessEventBus();
    const service = new MessageLayer(db, { bus });
    const { notifier, enteredLiveWait } = createInProcessNotifier();

    await Effect.runPromise(
      migrateNeonDurableStreams(pool, { schema: "ds_live", environmentId: "env-live" }),
    );

    const orgId = await service.createOrg("Live Org");
    const aliceId = await service.createActor(orgId, "human", "Alice");
    const bobId = await service.createActor(orgId, "human", "Bob");
    const alice = makePrincipal(orgId, aliceId);
    const bob = makePrincipal(orgId, bobId);
    const privCh = await service.createChannel(alice, "private-live", "private");

    await service.addChannelMember(alice, privCh, bobId);

    const liveLogs: string[] = [];

    const transport = createNeonDurableStreamsTransport({
      pool,
      service,
      bus,
      schema: "ds_live",
      environmentId: "env-live",
      maxLiveSessionMs: 2_000,
      live: {
        notifier,
        longPollTimeoutMs: 10_000,
        fallbackIntervalMs: 100,
      },
      logger: (msg) => liveLogs.push(msg),
      authenticatePrincipal: (req) => {
        if (req.headers.get("authorization") === "Bearer bob-token") {
          return { principal: bob, expiresAt: Date.now() + 10_000 };
        }

        if (req.headers.get("authorization") === "Bearer alice-token") {
          return alice;
        }

        return null;
      },
    });

    try {
      await service.appendMessage(alice, {
        streamType: "channel",
        streamId: privCh,
        idempotencyKey: "live-1",
        parts: [{ type: "text", payload: { text: "initial" } }],
      });
      await transport.flush();

      const bobClient = createNeonDurableStreamsClient({
        baseUrl: "http://localhost",
        fetch: transport.fetch,
        headers: { authorization: "Bearer bob-token" },
      });

      const initial = await Effect.runPromise(bobClient.readEvents(privCh));

      expect(initial.nextOffset).toBeTruthy();

      // Live long-poll delivers a newly appended event while Bob is a member.
      const deliveryPromise = transport.fetch(
        new Request(
          `http://localhost/v1/stream/streams/${privCh}?offset=${encodeURIComponent(initial.nextOffset)}&live=long-poll`,
          { headers: { authorization: "Bearer bob-token" } },
        ),
      );

      await enteredLiveWait;
      await service.appendMessage(alice, {
        streamType: "channel",
        streamId: privCh,
        idempotencyKey: "live-2",
        parts: [{ type: "text", payload: { text: "pushed-live" } }],
      });
      await transport.flush();

      const deliveredRes = await deliveryPromise;

      expect(deliveredRes.status).toBe(200);
      const deliveredFrames = (await deliveredRes.json()) as DomainEvent[];

      expect(deliveredFrames.some((evt) => evt.type === "message.appended")).toBe(true);
      const afterLiveOffset = deliveredRes.headers.get("stream-next-offset") ?? "";

      expect(afterLiveOffset.length).toBeGreaterThan(0);

      // Open a second live long-poll on the quiet stream and verify expiresAt terminates it at maxLiveSessionMs (~2s) instead of hanging for 10s.
      const expiryPromise = transport.fetch(
        new Request(
          `http://localhost/v1/stream/streams/${privCh}?offset=${encodeURIComponent(afterLiveOffset)}&live=long-poll`,
          { headers: { authorization: "Bearer bob-token" } },
        ),
      );

      const liveRes = await expiryPromise;

      expect(liveRes.status).toBe(401);

      // Once Bob is removed from the private channel, his reconnect is immediately rejected with 403.
      await service.removeChannelMember(alice, privCh, bobId);
      expectAccessDenied(
        await Effect.runPromiseExit(
          bobClient.readEvents(privCh, { offset: afterLiveOffset ?? undefined }),
        ),
        403,
      );

      expect(
        (await transport.fetch(new Request(`http://localhost/v1/stream/streams/${privCh}?offset=-1`)))
          .status,
      ).toBe(401);

      const aliceClient = createNeonDurableStreamsClient({
        baseUrl: "http://localhost",
        fetch: transport.fetch,
        headers: { authorization: "Bearer alice-token" },
      });

      expect((await Effect.runPromise(aliceClient.head(privCh))).exists).toBe(true);
      expect(liveLogs).toEqual([]);
    } finally {
      notifier.close();
      await transport.close();
      await service.dispose();
    }
  });

  it("handles real HTTP client faults, head 404, migration errors, and 500 auth error propagation", async () => {
    const { pool } = await createPostgresFixture();
    const db = await createPostgresDatabaseFromPool(pool, { closePool: false });
    const bus = new InProcessEventBus();
    const service = new MessageLayer(db, { bus });

    await Effect.runPromise(
      migrateNeonDurableStreams(pool, { schema: "ds_ext", environmentId: "env-ext" }),
    );

    const orgId = await service.createOrg("Ext Org");
    const actorId = await service.createActor(orgId, "human", "Reader");
    const reader = makePrincipal(orgId, actorId);
    const channelId = await service.createChannel(reader, "ext", "public");

    // Reject plugin basePaths outside /v1/ so stream routes cannot bypass message-layer auth plugins.
    expect(() => neonDurableStreamsPlugin({ basePath: "/streams" })).toThrow(
      /must start with "\/v1\/"/u,
    );
    expect(() => neonDurableStreamsPlugin({ basePath: "/v1" })).toThrow(
      /must start with "\/v1\/"/u,
    );

    // Transport created WITHOUT subscribing to bus before channel creation so stream does not yet exist in ds_ext -> head returns 404 -> { exists: false }.
    const transport = createNeonDurableStreamsTransport({
      pool,
      service,
      schema: "ds_ext",
      environmentId: "env-ext",
      basePath: "/streams-api",
    });

    try {
      const client = createNeonDurableStreamsClient({
        baseUrl: "http://localhost",
        basePath: "/streams-api",
        fetch: transport.fetch,
        headers: principalHeaders(reader),
      });

      expect(await Effect.runPromise(client.head(channelId))).toEqual({
        exists: false,
        nextOffset: null,
        contentType: null,
      });
    } finally {
      await transport.close();
    }

    // Real loopback HTTP server exercising client error paths (500, 404, invalid JSON, aborted response body, timeout cancellation, unreachable port).
    expect(() => createNeonDurableStreamsClient({ baseUrl: "   " })).toThrow(
      /valid absolute baseUrl/u,
    );
    expect(() => createNeonDurableStreamsClient({ baseUrl: "not-a-url" })).toThrow(
      /valid absolute baseUrl/u,
    );

    const { promise: slowBodyStarted, resolve: resolveSlowBodyStarted } =
      Promise.withResolvers<void>();

    const { promise: slowBodyClosed, resolve: resolveSlowBodyClosed } =
      Promise.withResolvers<void>();

    const faultServer = createHttpServer((req, res) => {
      if (req.url?.includes("missing-with-body")) {
        res.statusCode = 404;
        res.end("no such stream");

        return;
      }

      if (req.url?.includes("denied-401")) {
        res.statusCode = 401;
        res.end("session expired");

        return;
      }

      if (req.url?.includes("denied-403-empty")) {
        res.statusCode = 403;
        res.end();

        return;
      }

      if (req.url?.includes("bad-offset-empty")) {
        res.statusCode = 400;
        res.end();

        return;
      }

      if (req.url?.includes("missing-empty")) {
        res.statusCode = 404;
        res.end();

        return;
      }

      if (req.url?.includes("slow-headers")) {
        const timer = setTimeout(() => {
          res.statusCode = 200;
          res.end("[]");
        }, 5_000);

        req.on("close", () => clearTimeout(timer));

        return;
      }

      if (req.url?.includes("slow-body")) {
        res.writeHead(200, { "content-type": "application/json" });
        res.flushHeaders();
        res.write("[");
        resolveSlowBodyStarted();

        const timer = setTimeout(() => {
          res.end("]");
        }, 5_000);

        req.on("close", () => {
          clearTimeout(timer);
          resolveSlowBodyClosed();
        });

        return;
      }

      if (req.url?.includes("bad-json")) {
        res.statusCode = 200;
        res.setHeader("content-type", "application/json");
        res.setHeader("stream-next-offset", "0_0");
        res.end("not-json");

        return;
      }

      if (req.url?.includes("missing-offset")) {
        res.statusCode = 200;
        res.setHeader("content-type", "application/json");
        res.end("[]");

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

      expectInvalidStreamId(
        await Effect.runPromiseExit(faultClient.readEvents("bad/id")),
        "readEvents",
      );
      expectInvalidStreamId(await Effect.runPromiseExit(faultClient.head("bad/id")), "head");

      const denied401 = expectAccessDenied(
        await Effect.runPromiseExit(faultClient.readEvents("denied-401")),
        401,
      );

      expect(denied401.message).toContain("session expired");

      const denied403Empty = expectAccessDenied(
        await Effect.runPromiseExit(faultClient.head("denied-403-empty")),
        403,
      );

      expect(denied403Empty.message).toBe("head denied (403)");

      const caughtBadOffsetEmpty = await Effect.runPromise(
        faultClient.readEvents("bad-offset-empty", { offset: "bogus" }).pipe(
          Effect.catchTag("InvalidDurableStreamOffsetError", (err) => Effect.succeed(err)),
        ),
      );

      expect(caughtBadOffsetEmpty).toBeInstanceOf(InvalidDurableStreamOffsetError);
      expect((caughtBadOffsetEmpty as InvalidDurableStreamOffsetError).message).toContain("bogus");

      const caughtMissingBody = await Effect.runPromise(
        faultClient.readEvents("missing-with-body").pipe(
          Effect.catchTag("DurableStreamNotFoundError", (err) => Effect.succeed(err)),
        ),
      );

      expect(caughtMissingBody).toBeInstanceOf(DurableStreamNotFoundError);
      expect((caughtMissingBody as DurableStreamNotFoundError).message).toBe("no such stream");

      const caughtMissingEmpty = await Effect.runPromise(
        faultClient.readEvents("missing-empty").pipe(
          Effect.catchTag("DurableStreamNotFoundError", (err) => Effect.succeed(err)),
        ),
      );

      expect(caughtMissingEmpty).toBeInstanceOf(DurableStreamNotFoundError);
      expect((caughtMissingEmpty as DurableStreamNotFoundError).message).toContain("missing-empty");

      const timedOutHeaders = await Effect.runPromiseExit(
        faultClient.head("slow-headers").pipe(Effect.timeout("30 millis")),
      );

      expect(Exit.isFailure(timedOutHeaders)).toBe(true);

      const timedOutBody = await Effect.runPromise(
        Effect.gen(function* () {
          const fiber = yield* Effect.forkChild(faultClient.readEvents("slow-body"));

          yield* Effect.promise(() => slowBodyStarted);
          yield* Fiber.interrupt(fiber);

          return yield* Fiber.await(fiber);
        }),
      );

      expect(Exit.isFailure(timedOutBody)).toBe(true);

      const serverObservedClose = await Promise.race([
        slowBodyClosed.then(() => true),
        new Promise<boolean>((resolve) => {
          setTimeout(() => resolve(false), 2000);
        }),
      ]);

      expect(serverObservedClose).toBe(true);

      expectTransportFailure(await Effect.runPromiseExit(faultClient.readEvents("s1")), 500);
      expectTransportFailure(await Effect.runPromiseExit(faultClient.head("s1")), 500);
      const badJsonErr = expectTransportFailure(
        await Effect.runPromiseExit(faultClient.readEvents("bad-json")),
        200,
      );

      expect(badJsonErr.cause).toBeDefined();

      const missingReadOffset = expectTransportFailure(
        await Effect.runPromiseExit(faultClient.readEvents("missing-offset")),
        200,
      );

      expect(missingReadOffset.message).toContain("missing stream-next-offset");

      const missingHeadOffset = expectTransportFailure(
        await Effect.runPromiseExit(faultClient.head("missing-offset")),
        200,
      );

      expect(missingHeadOffset.message).toContain("missing stream-next-offset");
      expectTransportFailure(
        await Effect.runPromiseExit(faultClient.readEvents("aborted-body")),
        500,
      );
      expectTransportFailure(
        await Effect.runPromiseExit(unreachableClient.readEvents("s1")),
        undefined,
      );
    } finally {
      await new Promise<void>((resolve) => faultServer.close(() => resolve()));
    }

    expectTransportFailure(
      await Effect.runPromiseExit(
        migrateNeonDurableStreams(pool, { schema: "invalid schema!" }),
      ),
      undefined,
    );

    // Unmigrated schema logs errors via default onError + mirror logging.
    const brokenLogs: string[] = [];

    const brokenTransport = createNeonDurableStreamsTransport({
      pool,
      service,
      bus,
      schema: "unmigrated_schema",
      environmentId: "env-broken",
      logger: (msg) => brokenLogs.push(msg),
    });

    await bus.publish({
      type: "message.appended",
      payload: {},
      orgId,
      streamId: channelId,
      streamSeq: 1,
      createdAt: "2026-12-07T00:00:00.000Z",
    });
    await bus.publish({
      type: "audit.logged",
      payload: { kind: "channel.deleted", channelId },
      orgId,
      streamId: null,
      streamSeq: null,
      createdAt: "2026-12-07T00:00:00.000Z",
    });
    await brokenTransport.close({ deadlineMs: 150 });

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
        headers: principalHeaders(reader),
      }),
    );

    expect(auth500Res.status).toBe(500);
    expect(authErrorLogs.length).toBeGreaterThan(0);
    await authErrTransport.close();
  });

  it("mounts in registerRoutes behind auth wrappers regardless of plugin order, cleans up managed pool on failure, and returns 503 on health errors", async () => {
    const { pgServer, pool } = await createPostgresFixture();
    const db = await createPostgresDatabaseFromPool(pool, { closePool: false });
    const bus = new InProcessEventBus();
    const service = new MessageLayer(db, { bus });
    const orgId = await service.createOrg("Plugin Org");
    const actorId = await service.createActor(orgId, "human", "Alice");
    const alice = makePrincipal(orgId, actorId);
    const channelId = await service.createChannel(alice, "secured", "public");

    // Register api-key-header-auth BEFORE neon-durable-streams: stream routes must STILL require the API key.
    const app = createApp(service);
    const secret = "plugin-order-secret";

    const dsPlugin = neonDurableStreamsPlugin({
      pool,
      schema: "ds_plugin",
      environmentId: "env-plugin",
      basePath: "/v1/stream",
      autoMigrate: true,
    });

    expect(dsPlugin.getTransport()).toBeNull();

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
        env: { TEST_STREAM_API_KEY: secret },
      },
      [
        ...resolvePlugins([
          {
            name: "api-key-header-auth",
            options: { envKey: "TEST_STREAM_API_KEY", strict: true },
          },
        ]),
        dsPlugin,
      ],
    );

    await service.appendMessage(alice, {
      streamType: "channel",
      streamId: channelId,
      idempotencyKey: "plugin-msg-1",
      parts: [{ type: "text", payload: { text: "behind api key" } }],
    });

    await dsPlugin.getTransport()?.flush();
    const pluginMaint = await dsPlugin.getTransport()?.maintain({ maxChunks: 4, timeBudgetMs: 1000 });

    expect(pluginMaint?.sealed).toBeGreaterThanOrEqual(0);

    expect(
      (
        await app.fetch(
          new Request(`http://localhost/v1/stream/streams/${channelId}?offset=-1`, {
            headers: principalHeaders(alice),
          }),
        )
      ).status,
    ).toBe(401);

    const healthRes = await app.fetch(
      new Request("http://localhost/v1/stream/_health", {
        headers: { "x-api-key": secret },
      }),
    );

    expect(healthRes.status).toBe(200);
    expect(await healthRes.json()).toMatchObject({ ready: true, mode: "hot-log" });

    expect(
      (
        await app.fetch(
          new Request("http://localhost/v1/stream", {
            headers: { "x-api-key": secret },
          }),
        )
      ).status,
    ).toBe(404);

    const authedRead = await app.fetch(
      new Request(`http://localhost/v1/stream/streams/${channelId}?offset=-1`, {
        headers: { "x-api-key": secret, ...principalHeaders(alice) },
      }),
    );

    expect(authedRead.status).toBe(200);
    expect((await app.fetch(new Request("http://localhost/health"))).status).toBe(200);

    await cleanup();

    // After plugin disposal, inspectHealth reports ready: false and /_health returns 503.
    const closedReadyRes = await app.fetch(
      new Request("http://localhost/v1/stream/_health", {
        headers: { "x-api-key": secret },
      }),
    );

    expect(closedReadyRes.status).toBe(503);
    expect(await closedReadyRes.json()).toMatchObject({ ready: false });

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
        [neonDurableStreamsPlugin({ schema: "invalid schema!", autoMigrate: true })],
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
        [neonDurableStreamsPlugin({ pool, schema: "invalid schema!", autoMigrate: true })],
      ),
    ).rejects.toThrow();

    // Unmigrated schema makes /_health log and return 503; registerRoutes & dispose before setup are safe.
    const healthLogs: string[] = [];
    const unmigratedPlugin = neonDurableStreamsPlugin({
      pool,
      schema: "never_migrated_schema",
      autoMigrate: false,
    });

    await unmigratedPlugin.dispose?.();
    await unmigratedPlugin.registerRoutes?.({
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
      wrapFetch: () => undefined,
    });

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
    const closedHealthRes = await appUnmigrated.fetch(
      new Request("http://localhost/v1/stream/_health"),
    );

    expect(closedHealthRes.status).toBe(503);

    await appUnmigrated.dispose();
    await app.dispose();
    await app2.dispose();
    await service.dispose();
  });

  it("recreates and retries once when an ensured stream is removed out-of-band so no event is dropped", async () => {
    const { pool } = await createPostgresFixture();
    const db = await createPostgresDatabaseFromPool(pool, { closePool: false });
    const bus = new InProcessEventBus();
    const service = new MessageLayer(db, { bus });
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
      bus,
      schema: "ds_http_rec",
      environmentId: "env-http",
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

      await bus.publish(event1);
      await transport.flush();

      const httpClient = createNeonDurableStreamsClient({
        baseUrl: `http://127.0.0.1:${port}`,
        headers: principalHeaders(alice),
      });

      expect((await Effect.runPromise(httpClient.readEvents(channelId))).events).toHaveLength(1);

      // Simulate out-of-band stream removal (e.g. TTL expiration) in Postgres while cached.
      await pool.query("UPDATE ds_http_rec.paths SET active_stream_id = NULL WHERE path = $1", [
        `streams/${channelId}`,
      ]);

      // Next mirror detects 404, recreates stream, and retries so BOTH event2 and event3 are preserved.
      await bus.publish(event2);
      await bus.publish(event3);
      await transport.flush();

      const afterRecovery = await Effect.runPromise(httpClient.readEvents(channelId));

      expect(afterRecovery.events.map((e) => e.streamSeq)).toEqual([2, 3]);

      // Queue error isolation when an event payload cannot be serialized (e.g. BigInt): logs and does not poison subsequent events.
      await bus.publish({
        ...event1,
        payload: { nonSerializable: BigInt(1) },
        streamSeq: 5,
      });
      await transport.flush();
      expect(logs.some((line) => line.includes("mirror failed for"))).toBe(true);

      await bus.publish({ ...event1, streamSeq: 6 });
      await transport.flush();
    } finally {
      await new Promise<void>((resolve) => httpServer.close(() => resolve()));
      await transport.close();
      await service.dispose();
    }
  });

  it("retries transient 5xx/thrown mirror failures idempotently, reports permanent errors, and bounds close flush by deadlineMs", async () => {
    const { pool } = await createPostgresFixture();
    const db = await createPostgresDatabaseFromPool(pool, { closePool: false });
    const bus = new InProcessEventBus();
    const service = new MessageLayer(db, { bus });
    const reportedErrors: Error[] = [];
    const recordedSpans: Tracer.NativeSpan[] = [];

    const recordingTracer = Tracer.make({
      span: (options) => {
        const span = new Tracer.NativeSpan(options);

        recordedSpans.push(span);

        return span;
      },
    });

    const transportWithOnError = createNeonDurableStreamsTransport({
      pool,
      service,
      bus,
      schema: "ds_unmigrated_onerror",
      environmentId: "env-onerror",
      tracer: recordingTracer,
      onError: (err) => {
        reportedErrors.push(err instanceof Error ? err : new Error(String(err)));
      },
    });

    try {
      const orgId = await service.createOrg("Retry Org");
      const aliceId = await service.createActor(orgId, "human", "Alice");
      const alice = makePrincipal(orgId, aliceId);
      await service.createChannel(alice, "retry-ch", "public");

      await expect(transportWithOnError.close({ deadlineMs: -1 })).rejects.toThrow(RangeError);
      await expect(transportWithOnError.close({ deadlineMs: 400_000 })).rejects.toThrow(RangeError);
      await transportWithOnError.close({ deadlineMs: 150 });
      expect(reportedErrors.length).toBeGreaterThan(0);

      let postAttempts = 0;
      let deleteAttempts = 0;
      let always503Hits = 0;
      let skippedAfterTimeoutHits = 0;
      const seenProducerIds = new Set<string>();
      const permanentReports: Error[] = [];
      const { promise: slowDeleteGate, resolve: releaseSlowDelete } = Promise.withResolvers<void>();

      const mirrorFaultServer = createHttpServer((req, res) => {
        if (req.url?.includes("always-503")) {
          always503Hits += 1;
          res.statusCode = 503;
          res.end("compute restarting");

          return;
        }

        if (req.url?.includes("skipped-after-timeout")) {
          skippedAfterTimeoutHits += 1;
          res.statusCode = 204;
          res.end();

          return;
        }

        if (req.method === "DELETE" && req.url?.includes("slow-stream")) {
          void slowDeleteGate.then(() => {
            res.statusCode = 204;
            res.end();
          });

          return;
        }

        if (req.method === "DELETE" && req.url?.includes("delete-transient-5xx")) {
          deleteAttempts += 1;

          if (deleteAttempts === 1) {
            req.socket.destroy();

            return;
          }

          if (deleteAttempts === 2) {
            res.statusCode = 503;
            res.end("delete pool busy");

            return;
          }

          res.statusCode = 204;
          res.end();

          return;
        }

        if (req.method === "DELETE" && req.url?.includes("delete-always-drops")) {
          req.socket.destroy();

          return;
        }

        if (req.method === "DELETE" && req.url?.includes("delete-perm-400")) {
          res.statusCode = 400;
          res.end();

          return;
        }

        if (req.url?.includes("recreate-fails-400")) {
          if (req.method === "POST") {
            res.statusCode = 404;
            res.end();

            return;
          }

          res.statusCode = 400;
          res.end("recreate denied");

          return;
        }

        if (req.method === "POST" && req.url?.includes("transient-5xx")) {
          postAttempts += 1;
          const pid = req.headers["producer-id"];

          if (typeof pid === "string") {
            seenProducerIds.add(pid);
          }

          if (postAttempts === 1) {
            req.socket.destroy();

            return;
          }

          if (postAttempts === 2) {
            res.statusCode = 503;
            res.end("pool busy");

            return;
          }

          res.statusCode = 204;
          res.end();

          return;
        }

        if (req.method === "POST" && req.url?.includes("always-drops")) {
          req.socket.destroy();

          return;
        }

        if (req.method === "POST" && req.url?.includes("perm-400")) {
          res.statusCode = 400;
          res.end(`bad payload ${"x".repeat(300)}`);

          return;
        }

        res.statusCode = 204;
        res.end();
      });

      await new Promise<void>((resolve) =>
        mirrorFaultServer.listen(0, "127.0.0.1", () => resolve()),
      );
      const { port: mirrorPort } = mirrorFaultServer.address() as AddressInfo;

      const forwardedPaths: string[] = [];

      const forwardServer = {
        fetch: async (request: Request): Promise<Response> => {
          const parsed = new URL(request.url);

          forwardedPaths.push(parsed.pathname);

          const forwarded = new Request(
            `http://127.0.0.1:${mirrorPort}${parsed.pathname}${parsed.search}`,
            {
              method: request.method,
              headers: request.headers,
              body: request.method === "POST" ? await request.text() : undefined,
              signal: request.signal,
            },
          );

          return globalThis.fetch(forwarded);
        },
      };

      const mirrorer = createStreamMirrorer({
        server: forwardServer,
        internalRequests: new WeakMap(),
        basePath: "/v1/stream",
        onFailure: (err) => {
          permanentReports.push(err);
        },
        maxRetries: 2,
        retryBaseDelayMs: 5,
        retryMaxDelayMs: 10,
        retryWindowMs: 500,
        maxProducerCursors: 2,
        tracer: recordingTracer,
      });

      try {
        await mirrorer.enqueueMirror({
          type: "message.appended",
          payload: { n: 1 },
          orgId,
          streamId: "transient-5xx",
          streamSeq: 1,
          createdAt: "2026-12-07T00:00:00.000Z",
        });

        expect(postAttempts).toBe(3);
        expect(seenProducerIds.size).toBe(1);

        const transientSpan = recordedSpans.find(
          (span) =>
            span.name === "neon_durable_streams.mirror_append" &&
            span.attributes.get("stream_id") === "transient-5xx",
        );

        expect(transientSpan?.attributes.get("failed_attempts")).toBe(2);
        expect(String(transientSpan?.attributes.get("last_error"))).toContain("503");

        await mirrorer.enqueueMirror({
          type: "message.appended",
          payload: { n: 2 },
          orgId,
          streamId: "perm-400",
          streamSeq: 2,
          createdAt: "2026-12-07T00:00:00.000Z",
        });

        const perm400Report = permanentReports.find((err) =>
          err.message.includes("unexpected status 400"),
        );

        expect(perm400Report?.message).toContain("bad payload");
        expect(perm400Report?.message.endsWith("...")).toBe(true);

        const perm400Span = recordedSpans.find(
          (span) =>
            span.name === "neon_durable_streams.mirror_append" &&
            span.attributes.get("stream_id") === "perm-400",
        );

        expect(perm400Span?.status._tag).toBe("Ended");

        if (perm400Span?.status._tag === "Ended") {
          expect(Exit.isFailure(perm400Span.status.exit)).toBe(true);
        }

        await mirrorer.enqueueMirror({
          type: "message.appended",
          payload: { n: 3 },
          orgId,
          streamId: "recreate-fails-400",
          streamSeq: 3,
          createdAt: "2026-12-07T00:00:00.000Z",
        });

        expect(
          permanentReports.some((err) => err.message.includes("recreate denied")),
        ).toBe(true);

        await mirrorer.enqueueMirror({
          type: "message.appended",
          payload: { n: 4 },
          orgId,
          streamId: "always-drops",
          streamSeq: 4,
          createdAt: "2026-12-07T00:00:00.000Z",
        });

        expect(permanentReports.some((err) => err.cause !== undefined)).toBe(true);

        await mirrorer.enqueueMirror({
          type: "audit.logged",
          payload: {
            kind: "channel.deleted",
            channelId: "delete-transient-5xx",
            threadIds: ["delete-perm-400", "delete-always-drops"],
          },
          orgId,
          streamId: null,
          streamSeq: null,
          createdAt: "2026-12-07T00:00:00.000Z",
        });

        expect(deleteAttempts).toBe(3);
        expect(
          permanentReports.some((err) =>
            err.message.endsWith("delete streams/delete-perm-400 returned unexpected status 400"),
          ),
        ).toBe(true);

        const pendingDelete = mirrorer.enqueueMirror({
          type: "audit.logged",
          payload: {
            kind: "channel.deleted",
            channelId: "slow-stream",
            threadIds: ["skipped-after-timeout"],
          },
          orgId,
          streamId: null,
          streamSeq: null,
          createdAt: "2026-12-07T00:00:00.000Z",
        });

        const queuedBehindSlow = mirrorer.enqueueMirror({
          type: "message.appended",
          payload: { n: 99 },
          orgId,
          streamId: "slow-stream",
          streamSeq: 99,
          createdAt: "2026-12-07T00:00:00.000Z",
        });

        const drainedInTime = await mirrorer.flush(15);

        expect(drainedInTime).toBe(false);
        expect(
          permanentReports.some((err) =>
            err.message.includes("mirror flush exceeded 15ms deadline"),
          ),
        ).toBe(true);

        releaseSlowDelete();
        await Promise.all([pendingDelete, queuedBehindSlow]);
        expect(skippedAfterTimeoutHits).toBe(0);
        expect(await mirrorer.flush(500)).toBe(true);

        // Verify bounded backlog under persistent 503 burst + deadline flush/dispose interrupting mid-retry.
        const retryingMirrorer = createStreamMirrorer({
          server: forwardServer,
          internalRequests: new WeakMap(),
          basePath: "/v1/stream",
          onFailure: (err) => {
            permanentReports.push(err);
          },
          retryBaseDelayMs: 25,
          retryMaxDelayMs: 50,
          retryWindowMs: 10_000,
          maxPendingActions: 2,
          maxConcurrency: 1,
        });

        const burstWork = [100, 101, 102, 103, 104].map((seq) =>
          retryingMirrorer.enqueueMirror({
            type: "message.appended",
            payload: { n: seq },
            orgId,
            streamId: `always-503-${seq}`,
            streamSeq: seq,
            createdAt: "2026-12-07T00:00:00.000Z",
          }),
        );

        const retryDrained = await retryingMirrorer.flush(35);

        expect(retryDrained).toBe(false);

        const queueFullDrops = permanentReports.filter((err) =>
          err.message.includes("mirror queue full (2 pending)"),
        );

        expect(queueFullDrops).toHaveLength(3);

        await retryingMirrorer.dispose();
        await Promise.all(burstWork);

        const countAlways503Attempts = (): number =>
          forwardedPaths.filter((path) => path.includes("always-503")).length;

        const attemptsAtDispose = countAlways503Attempts();

        expect(attemptsAtDispose).toBeGreaterThanOrEqual(1);
        expect(always503Hits).toBeGreaterThanOrEqual(1);
        await new Promise((resolve) => {
          setTimeout(resolve, 100);
        });
        expect(countAlways503Attempts()).toBe(attemptsAtDispose);

        // Verify uncancellable slow writes (like @neon/durable-streams POST/PUT ignoring signal) never duplicate appends.
        const slowFrames: string[] = [];

        const slowMirrorer = createStreamMirrorer({
          server: {
            fetch: async (request: Request): Promise<Response> => {
              await new Promise((resolve) => {
                setTimeout(resolve, 40);
              });

              if (request.method === "POST") {
                slowFrames.push(await request.text());
              }

              return new Response(null, { status: 204 });
            },
          },
          internalRequests: new WeakMap(),
          basePath: "/v1/stream",
          onFailure: (err) => {
            permanentReports.push(err);
          },
          maxConcurrency: 1,
        });

        try {
          await Promise.all([
            slowMirrorer.enqueueMirror({
              type: "message.appended",
              payload: { n: 1 },
              orgId,
              streamId: "slow-uncancellable",
              streamSeq: 1,
              createdAt: "2026-12-07T00:00:00.000Z",
            }),
            slowMirrorer.enqueueMirror({
              type: "message.appended",
              payload: { n: 2 },
              orgId,
              streamId: "slow-uncancellable",
              streamSeq: 2,
              createdAt: "2026-12-07T00:00:00.000Z",
            }),
          ]);

          expect(slowFrames).toHaveLength(2);
        } finally {
          await slowMirrorer.dispose();
        }

        // Verify per-stream and per-org queue caps prevent one noisy org from starving another org's streams.
        const perStreamReports: Error[] = [];
        const quietStreamHits: string[] = [];
        let releaseNoisy!: () => void;

        const noisyGate = new Promise<void>((resolve) => {
          releaseNoisy = resolve;
        });

        const perStreamMirrorer = createStreamMirrorer({
          server: {
            fetch: async (request: Request): Promise<Response> => {
              if (request.url.includes("noisy-")) {
                await noisyGate;
              } else {
                quietStreamHits.push(request.url);
              }

              return new Response(null, { status: 204 });
            },
          },
          internalRequests: new WeakMap(),
          basePath: "/v1/stream",
          onFailure: (err) => {
            perStreamReports.push(err);
          },
          maxPendingActions: 6,
          maxPendingActionsPerOrg: 3,
          maxPendingActionsPerStream: 2,
          maxConcurrency: 4,
        });

        try {
          const noisyBurst = [
            perStreamMirrorer.enqueueMirror({
              type: "message.appended",
              payload: { n: 1 },
              orgId,
              streamId: "noisy-stream-a",
              streamSeq: 1,
              createdAt: "2026-12-07T00:00:00.000Z",
            }),
            perStreamMirrorer.enqueueMirror({
              type: "message.appended",
              payload: { n: 2 },
              orgId,
              streamId: "noisy-stream-a",
              streamSeq: 2,
              createdAt: "2026-12-07T00:00:00.000Z",
            }),
            perStreamMirrorer.enqueueMirror({
              type: "message.appended",
              payload: { n: 3 },
              orgId,
              streamId: "noisy-stream-a",
              streamSeq: 3,
              createdAt: "2026-12-07T00:00:00.000Z",
            }),
            perStreamMirrorer.enqueueMirror({
              type: "message.appended",
              payload: { n: 1 },
              orgId,
              streamId: "noisy-stream-b",
              streamSeq: 1,
              createdAt: "2026-12-07T00:00:00.000Z",
            }),
            perStreamMirrorer.enqueueMirror({
              type: "message.appended",
              payload: { n: 1 },
              orgId,
              streamId: "noisy-stream-c",
              streamSeq: 1,
              createdAt: "2026-12-07T00:00:00.000Z",
            }),
          ];

          await perStreamMirrorer.enqueueMirror({
            type: "message.appended",
            payload: { n: 1 },
            orgId: "other-org",
            streamId: "quiet-stream",
            streamSeq: 1,
            createdAt: "2026-12-07T00:00:00.000Z",
          });

          expect(quietStreamHits).toHaveLength(1);
          expect(
            perStreamReports.filter((err) =>
              err.message.includes("stream mirror queue full (2 pending)"),
            ),
          ).toHaveLength(1);
          expect(
            perStreamReports.filter((err) =>
              err.message.includes("org mirror queue full (3 pending)"),
            ),
          ).toHaveLength(1);

          releaseNoisy();
          await Promise.all(noisyBurst);
        } finally {
          await perStreamMirrorer.dispose();
        }

        // Verify client spans record Success on caller 403 and Failure on server 500.
        const clientSpans: Tracer.NativeSpan[] = [];

        const clientTracer = Tracer.make({
          span: (options) => {
            const span = new Tracer.NativeSpan(options);

            clientSpans.push(span);

            return span;
          },
        });

        const tracedClient = createNeonDurableStreamsClient({
          baseUrl: "http://localhost",
          fetch: async (request: Request): Promise<Response> =>
            request.url.includes("denied-stream")
              ? new Response("denied", { status: 403 })
              : new Response("server down", { status: 500 }),
        });

        expectAccessDenied(
          await Effect.runPromiseExit(
            Effect.provideService(
              tracedClient.readEvents("denied-stream"),
              Tracer.Tracer,
              clientTracer,
            ),
          ),
          403,
        );

        expectTransportFailure(
          await Effect.runPromiseExit(
            Effect.provideService(
              tracedClient.readEvents("server-500-stream"),
              Tracer.Tracer,
              clientTracer,
            ),
          ),
          500,
        );

        const deniedSpan = clientSpans.find(
          (span) => span.attributes.get("stream_id") === "denied-stream",
        );

        const error500Span = clientSpans.find(
          (span) => span.attributes.get("stream_id") === "server-500-stream",
        );

        expect(deniedSpan?.status._tag).toBe("Ended");
        expect(error500Span?.status._tag).toBe("Ended");

        if (deniedSpan?.status._tag === "Ended") {
          expect(Exit.isSuccess(deniedSpan.status.exit)).toBe(true);
        }

        if (error500Span?.status._tag === "Ended") {
          expect(Exit.isFailure(error500Span.status.exit)).toBe(true);
        }
      } finally {
        await mirrorer.dispose();
        await new Promise<void>((resolve) => mirrorFaultServer.close(() => resolve()));
      }
    } finally {
      await transportWithOnError.close();
      await service.dispose();
    }
  });
});
