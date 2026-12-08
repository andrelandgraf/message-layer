import { createServer as createHttpServer, request as httpRequest } from "node:http";
import type { AddressInfo } from "node:net";
import { describe, expect, test } from "vitest";
import { createPgliteDatabase, type SqlDatabase } from "../../src/db.js";
import { createApp } from "../../src/http.js";
import { InMemoryStorageAdapter } from "../../src/storage.js";
import { MessageLayer } from "../../src/service.js";
import { startServer } from "../../src/server-runtime.js";
import { apiKeyAuthPlugin } from "../../src/plugins/api-key-auth.js";
import { durableStreamsPlugin } from "../../src/plugins/durable-streams.js";
import { durableStreamsStoragePlugin } from "../../src/plugins/durable-streams-storage.js";
import { memoryPlugin } from "../../src/plugins/memory.js";
import { searchPlugin } from "../../src/plugins/search.js";
import { dispatchPinnedWebhookRequest } from "../../src/plugins/webhooks.js";
import { BlockedEndpointError } from "../../src/plugins/webhook-ssrf-guard.js";
import type { Principal } from "../../src/types.js";

describe("Effect v4 migration regressions and security fixes", () => {
  test("listThreads and memory plugin hide private threads inside public channels from non-members", async () => {
    const server = await startServer({
      port: 0,
      config: {
        port: 0,
        storage: { adapter: "pglite", path: "memory://" },
        artifacts: { kind: "memory", maxBytes: 1024 * 1024 },
        plugins: [memoryPlugin()],
        auth: { provider: "none" },
      },
    });

    try {
      const orgId = await server.service.createOrg("pub-ch-priv-thread");
      const ownerId = await server.service.createActor(orgId, "human", "Owner");
      const outsiderId = await server.service.createActor(orgId, "human", "Outsider");

      const ownerPrincipal: Principal = {
        actorId: ownerId,
        orgId,
        scopes: ["channel:create", "thread:create", "message:append", "memory:read"],
        provider: "test",
      };
      const outsiderPrincipal: Principal = {
        actorId: outsiderId,
        orgId,
        scopes: ["memory:read"],
        provider: "test",
      };

      const channelId = await server.service.createChannel(ownerPrincipal, "public-lobby", "public");

      const parentMsg = await server.service.appendMessage(ownerPrincipal, {
        streamId: channelId,
        streamType: "channel",
        parts: [{ type: "text", payload: { text: "Root thread starter" } }],
        idempotencyKey: "root-msg-1",
      });
      if (!("messageId" in parentMsg)) {
        throw new Error(`expected parent message append to succeed: ${JSON.stringify(parentMsg)}`);
      }

      const publicThreadId = await server.service.createThread(
        ownerPrincipal,
        channelId,
        parentMsg.messageId,
        "public",
      );
      const privateThreadId = await server.service.createThread(
        ownerPrincipal,
        channelId,
        parentMsg.messageId,
        "private",
      );

      // Channel member sees both threads; org non-member sees only the public thread.
      const ownerThreads = await server.service.listThreads(ownerPrincipal, channelId);
      expect(ownerThreads.map((t) => t.id).sort()).toEqual(
        [publicThreadId, privateThreadId].sort(),
      );

      const outsiderThreads = await server.service.listThreads(outsiderPrincipal, channelId);
      expect(outsiderThreads.map((t) => t.id)).toEqual([publicThreadId]);

      // Post memory-worthy messages into both threads.
      await server.service.appendMessage(ownerPrincipal, {
        streamId: publicThreadId,
        streamType: "thread",
        parts: [{ type: "text", payload: { text: "Decision: public launch is Friday" } }],
        idempotencyKey: "pub-decision-1",
      });
      await server.service.appendMessage(ownerPrincipal, {
        streamId: privateThreadId,
        streamType: "thread",
        parts: [
          { type: "text", payload: { text: "Decision: secret internal acquisition code ALPHA" } },
        ],
        idempotencyKey: "priv-decision-1",
      });

      // Wait briefly for in-process event bus subscribers to index both messages.
      await new Promise((resolve) => setTimeout(resolve, 40));

      const outsiderMemRes = await fetch(`${server.address}/v1/memory/search?q=Decision`, {
        headers: { "x-principal": JSON.stringify(outsiderPrincipal) },
      });
      expect(outsiderMemRes.status).toBe(200);
      const outsiderMem = (await outsiderMemRes.json()) as {
        hits: Array<{ unit: { sourceStreamId: string; summary: string } }>;
      };
      expect(outsiderMem.hits.some((h) => h.unit.sourceStreamId === privateThreadId)).toBe(false);
      expect(outsiderMem.hits.some((h) => h.unit.sourceStreamId === publicThreadId)).toBe(true);

      const ownerMemRes = await fetch(`${server.address}/v1/memory/search?q=Decision`, {
        headers: { "x-principal": JSON.stringify(ownerPrincipal) },
      });
      expect(ownerMemRes.status).toBe(200);
      const ownerMem = (await ownerMemRes.json()) as {
        hits: Array<{ unit: { sourceStreamId: string; summary: string } }>;
      };
      expect(ownerMem.hits.some((h) => h.unit.sourceStreamId === privateThreadId)).toBe(true);
    } finally {
      await server.close();
    }
  });

  test("dispatchPinnedWebhookRequest connects to pinned IP and rejects 3xx redirects", async () => {
    const received: Array<{ host: string | undefined; body: string }> = [];
    const sink = createHttpServer((req, res) => {
      if (req.url === "/redirect") {
        res.statusCode = 302;
        res.setHeader("location", "http://169.254.169.254/latest/meta-data/");
        res.end();
        return;
      }

      const chunks: Buffer[] = [];
      req.on("data", (chunk: Buffer) => chunks.push(chunk));
      req.on("end", () => {
        received.push({
          host: req.headers.host,
          body: Buffer.concat(chunks).toString("utf8"),
        });
        res.statusCode = 200;
        res.end("delivered");
      });
    });

    await new Promise<void>((resolve) => sink.listen(0, "127.0.0.1", resolve));
    const port = (sink.address() as AddressInfo).port;

    try {
      // Unresolvable external hostname works because lookup is pinned to 127.0.0.1.
      const ok = await dispatchPinnedWebhookRequest(
        {
          url: new URL(`http://pinned-example.invalid:${port}/hook`),
          addresses: [{ address: "127.0.0.1", family: 4 }],
        },
        { "content-type": "application/json" },
        JSON.stringify({ hello: "pinned" }),
        2000,
      );
      expect(ok.ok).toBe(true);
      expect(ok.statusCode).toBe(200);
      expect(ok.body).toBe("delivered");
      expect(received).toHaveLength(1);
      expect(received[0]?.host).toBe(`pinned-example.invalid:${port}`);
      expect(received[0]?.body).toBe(JSON.stringify({ hello: "pinned" }));

      // 3xx redirect must fail with BlockedEndpointError("redirect") without following.
      await expect(
        dispatchPinnedWebhookRequest(
          {
            url: new URL(`http://pinned-example.invalid:${port}/redirect`),
            addresses: [{ address: "127.0.0.1", family: 4 }],
          },
          { "content-type": "application/json" },
          "{}",
          2000,
        ),
      ).rejects.toMatchObject({
        name: "BlockedEndpointError",
        code: "WEBHOOK_ENDPOINT_BLOCKED",
        reason: "redirect",
      });
      await expect(
        dispatchPinnedWebhookRequest(
          {
            url: new URL(`http://pinned-example.invalid:${port}/redirect`),
            addresses: [{ address: "127.0.0.1", family: 4 }],
          },
          { "content-type": "application/json" },
          "{}",
          2000,
        ),
      ).rejects.toBeInstanceOf(BlockedEndpointError);
    } finally {
      await new Promise<void>((resolve) => sink.close(() => resolve()));
    }
  });

  test("concurrent chunk appends on durable-streams and durable-streams-storage produce contiguous offsets (PGlite contiguity; Postgres pool race is in postgres-neon.test.ts)", async () => {
    const server = await startServer({
      port: 0,
      config: {
        port: 0,
        storage: { adapter: "pglite", path: "memory://" },
        artifacts: { kind: "memory", maxBytes: 1024 * 1024 },
        plugins: [durableStreamsPlugin(), durableStreamsStoragePlugin()],
        auth: { provider: "none" },
      },
    });

    try {
      const orgId = await server.service.createOrg("concurrency-org");
      const actorId = await server.service.createActor(orgId, "agent", "Streamer");
      const principal: Principal = {
        actorId,
        orgId,
        scopes: ["channel:create", "message:append", "stream:write", "stream:read"],
        provider: "test",
      };
      const channelId = await server.service.createChannel(principal, "stream-ch");

      // 1. SQL-backed durable-streams
      const dsCreate = await fetch(`${server.address}/v1/durable-streams`, {
        method: "POST",
        headers: {
          "content-type": "application/json",
          "x-principal": JSON.stringify(principal),
        },
        body: JSON.stringify({ targetStreamId: channelId, targetStreamType: "channel" }),
      });
      expect(dsCreate.status).toBe(200);
      const { durableStreamId: dsId } = (await dsCreate.json()) as { durableStreamId: string };

      const dsAppends = await Promise.all(
        Array.from({ length: 10 }, (_, idx) =>
          fetch(`${server.address}/v1/durable-streams/${dsId}/chunks`, {
            method: "POST",
            headers: {
              "content-type": "application/json",
              "x-principal": JSON.stringify(principal),
            },
            body: JSON.stringify({ chunks: [{ text: `chunk-${idx}` }] }),
          }),
        ),
      );
      expect(dsAppends.every((res) => res.status === 200)).toBe(true);
      const dsOffsets = (
        await Promise.all(dsAppends.map((r) => r.json() as Promise<{ offset: number }>))
      )
        .map((r) => r.offset)
        .sort((a, b) => a - b);
      expect(dsOffsets).toEqual([1, 2, 3, 4, 5, 6, 7, 8, 9, 10]);

      // 2. Storage-backed durable-streams-storage
      const dssCreate = await fetch(`${server.address}/v1/durable-streams-storage`, {
        method: "POST",
        headers: {
          "content-type": "application/json",
          "x-principal": JSON.stringify(principal),
        },
        body: JSON.stringify({ targetStreamId: channelId, targetStreamType: "channel" }),
      });
      expect(dssCreate.status).toBe(200);
      const { durableStreamId: dssId } = (await dssCreate.json()) as { durableStreamId: string };

      const dssAppends = await Promise.all(
        Array.from({ length: 10 }, (_, idx) =>
          fetch(`${server.address}/v1/durable-streams-storage/${dssId}/chunks`, {
            method: "POST",
            headers: {
              "content-type": "application/json",
              "x-principal": JSON.stringify(principal),
            },
            body: JSON.stringify({ chunks: [{ text: `blob-${idx}` }] }),
          }),
        ),
      );
      expect(dssAppends.every((res) => res.status === 200)).toBe(true);
      const dssOffsets = (
        await Promise.all(dssAppends.map((r) => r.json() as Promise<{ offset: number }>))
      )
        .map((r) => r.offset)
        .sort((a, b) => a - b);
      expect(dssOffsets).toEqual([1, 2, 3, 4, 5, 6, 7, 8, 9, 10]);
    } finally {
      await server.close();
    }
  });

  test("OrgService.deleteOrg deletes storage blobs strictly after transaction commit", async () => {
    const realDb = await createPgliteDatabase("memory://");
    const storage = new InMemoryStorageAdapter();
    let failNextOrgDelete = false;
    const deletedKeys: string[] = [];
    const originalDelete = storage.delete.bind(storage);
    storage.delete = async (key: string) => {
      deletedKeys.push(key);
      return originalDelete(key);
    };

    const observedTxCalls: string[] = [];
    const customDb: SqlDatabase = {
      adapter: realDb.adapter,
      query: (sql, params) => realDb.query(sql, params),
      tx: (fn) => realDb.tx(fn),
      acquireTxClient: async () => {
        observedTxCalls.push("acquireTxClient");
        const acquired = await realDb.acquireTxClient();
        return {
          client: {
            query: async <T extends Record<string, unknown>>(
              sql: string,
              params?: readonly (string | number | null)[],
            ) => {
              if (failNextOrgDelete && sql.includes("DELETE FROM organizations")) {
                throw new Error("simulated db failure during org delete");
              }
              return acquired.client.query<T>(sql, params);
            },
          },
          release: acquired.release,
        };
      },
      close: () => realDb.close?.() ?? Promise.resolve(),
    };

    const service = new MessageLayer(customDb, { storage });

    try {
      const orgId = await service.createOrg("blob-order-org");
      const adminId = await service.createActor(orgId, "human", "Admin");
      const principal: Principal = {
        actorId: adminId,
        orgId,
        scopes: ["channel:create", "artifact:register", "org:admin"],
        provider: "test",
      };
      const channelId = await service.createChannel(principal, "files");
      const artifact = await service.registerArtifact(principal, {
        streamId: channelId,
        streamType: "channel",
        filename: "report.txt",
        contentType: "text/plain",
        content: Buffer.from("important data", "utf8"),
      });

      expect(observedTxCalls.length).toBeGreaterThan(0);

      // 1. Failing DB delete rolls back AND must NOT delete blobs from storage.
      failNextOrgDelete = true;
      await expect(service.deleteOrg(principal, orgId)).rejects.toThrow(
        "simulated db failure during org delete",
      );
      expect(deletedKeys).toEqual([]);
      const stillPresent = await service.downloadArtifact(principal, artifact.id);
      expect(stillPresent.content.toString("utf8")).toBe("important data");

      // 2. Successful delete commits AND removes the blob afterwards.
      failNextOrgDelete = false;
      await service.deleteOrg(principal, orgId);
      expect(deletedKeys.length).toBe(1);
      expect(await storage.get(deletedKeys[0]!)).toBeNull();
    } finally {
      await service.dispose();
      await realDb.close?.();
    }
  });

  test("client disconnect aborts c.req.raw.signal in live startServer for long-poll and SSE /tail", async () => {
    let longPollAborted = false;
    let resolveHandlerEntered!: () => void;
    const handlerEntered = new Promise<void>((resolve) => {
      resolveHandlerEntered = resolve;
    });

    const server = await startServer({
      port: 0,
      config: {
        port: 0,
        storage: { adapter: "pglite", path: "memory://" },
        artifacts: { kind: "memory", maxBytes: 1024 * 1024 },
        plugins: [
          durableStreamsPlugin({ longPollTimeoutMs: 10_000 }),
          searchPlugin(),
          {
            name: "abort-probe",
            registerRoutes(ctx) {
              ctx.app.get("/probe/wait", async (c) => {
                resolveHandlerEntered();
                await new Promise<void>((resolve) => {
                  if (c.req.raw.signal.aborted) {
                    longPollAborted = true;
                    resolve();
                    return;
                  }
                  const timer = setTimeout(resolve, 3000);
                  c.req.raw.signal.addEventListener(
                    "abort",
                    () => {
                      longPollAborted = true;
                      clearTimeout(timer);
                      resolve();
                    },
                    { once: true },
                  );
                });
                return c.json({ aborted: longPollAborted });
              });
            },
          },
        ],
        auth: { provider: "none" },
      },
    });

    try {
      const port = server.port;

      // 1. Long-poll disconnect immediately aborts c.req.raw.signal.
      const req = httpRequest({ host: "127.0.0.1", port, path: "/probe/wait", method: "GET" });
      req.on("error", () => undefined);
      req.end();
      await handlerEntered;
      req.destroy();

      const deadline = Date.now() + 1000;
      while (!longPollAborted && Date.now() < deadline) {
        await new Promise((resolve) => setTimeout(resolve, 20));
      }
      expect(longPollAborted).toBe(true);

      // 2. SSE /tail disconnect cleanly terminates without hanging server.close().
      const orgId = await server.service.createOrg("sse-abort-org");
      const actorId = await server.service.createActor(orgId, "human", "Reader");
      const principal: Principal = {
        actorId,
        orgId,
        scopes: ["stream:write", "stream:read"],
        provider: "test",
      };
      const createRes = await fetch(`${server.address}/v1/durable-streams`, {
        method: "POST",
        headers: {
          "content-type": "application/json",
          "x-principal": JSON.stringify(principal),
        },
        body: JSON.stringify({}),
      });
      const { durableStreamId } = (await createRes.json()) as { durableStreamId: string };

      await new Promise<void>((resolve, reject) => {
        const sseReq = httpRequest(
          {
            host: "127.0.0.1",
            port,
            path: `/v1/durable-streams/${durableStreamId}/tail`,
            method: "GET",
            headers: { "x-principal": JSON.stringify(principal) },
          },
          (res) => {
            res.once("data", () => {
              sseReq.destroy();
              resolve();
            });
          },
        );
        sseReq.on("error", (err) => {
          if ((err as NodeJS.ErrnoException).code === "ECONNRESET") {
            resolve();
          } else {
            reject(err);
          }
        });
        sseReq.end();
      });

      // 3. Search empty q restores "q is required" validation error message.
      const badSearch = await fetch(`${server.address}/v1/search?q=`, {
        headers: { "x-principal": JSON.stringify(principal) },
      });
      expect(badSearch.status).toBe(400);
      const badSearchBody = (await badSearch.json()) as { error: string };
      expect(badSearchBody.error).toBe("q: is required");
    } finally {
      await server.close();
    }
  });

  test("DatabaseError maps to fixed unexpected error HTTP 500 without leaking raw SQL text", async () => {
    const realDb = await createPgliteDatabase("memory://");
    const failingDb: SqlDatabase = {
      adapter: realDb.adapter,
      query: async () => {
        throw new Error("ERROR: relation secret_internal_table does not exist at character 42");
      },
      tx: async () => {
        throw new Error("ERROR: duplicate key value violates unique constraint secret_idx");
      },
      acquireTxClient: async () => {
        throw new Error("ERROR: duplicate key value violates unique constraint secret_idx");
      },
      close: () => realDb.close?.() ?? Promise.resolve(),
    };
    const service = new MessageLayer(failingDb);
    const app = createApp(service);

    try {
      const res = await app.fetch(
        new Request("http://localhost/v1/orgs", {
          method: "POST",
          headers: { "content-type": "application/json" },
          body: JSON.stringify({ name: "boom" }),
        }),
      );
      expect(res.status).toBe(500);
      const body = (await res.json()) as { error: string; code: string };
      expect(body).toEqual({ error: "unexpected error", code: "ERROR" });
    } finally {
      await app.dispose();
      await service.dispose();
      await realDb.close?.();
    }
  });

  test("client disconnect mid-write does not drop post-commit domain events", async () => {
    const realDb = await createPgliteDatabase("memory://");
    let delayNextCommit = false;
    let resolveCommitReached!: () => void;
    const commitReached = new Promise<void>((resolve) => {
      resolveCommitReached = resolve;
    });
    let releaseCommit!: () => void;
    const commitReleased = new Promise<void>((resolve) => {
      releaseCommit = resolve;
    });

    const delayedDb: SqlDatabase = {
      adapter: realDb.adapter,
      query: (sql, params) => realDb.query(sql, params),
      tx: (fn) => realDb.tx(fn),
      acquireTxClient: async () => {
        const acquired = await realDb.acquireTxClient!();
        return {
          client: {
            query: async <T extends Record<string, unknown>>(
              sql: string,
              params?: Array<string | number | null>,
            ) => {
              if (delayNextCommit && sql === "COMMIT") {
                delayNextCommit = false;
                resolveCommitReached();
                await commitReleased;
              }
              return acquired.client.query<T>(sql, params);
            },
          },
          release: acquired.release,
        };
      },
      close: () => realDb.close?.() ?? Promise.resolve(),
    };

    const server = await startServer({
      port: 0,
      db: delayedDb,
      config: {
        port: 0,
        storage: { adapter: "pglite", path: "memory://" },
        artifacts: { kind: "memory", maxBytes: 1024 * 1024 },
        plugins: [],
        auth: { provider: "none" },
      },
    });

    try {
      const orgId = await server.service.createOrg("disconnect-event-org");
      const actorId = await server.service.createActor(orgId, "human", "Poster");
      const principal: Principal = {
        actorId,
        orgId,
        scopes: ["channel:create", "message:append"],
        provider: "test",
      };
      const channelId = await server.service.createChannel(principal, "events");

      const published: string[] = [];
      server.bus.subscribe((event) => {
        published.push(event.type);
      });

      delayNextCommit = true;
      const body = JSON.stringify({
        streamId: channelId,
        streamType: "channel",
        parts: [{ type: "text", payload: { text: "must publish even on disconnect" } }],
        idempotencyKey: "disconnect-publish-1",
      });

      const req = httpRequest({
        host: "127.0.0.1",
        port: server.port,
        path: "/v1/messages",
        method: "POST",
        headers: {
          "content-type": "application/json",
          "content-length": String(Buffer.byteLength(body)),
          "x-principal": JSON.stringify(principal),
        },
      });
      req.on("error", () => undefined);
      req.end(body);

      await commitReached;
      // Client disconnects while COMMIT is in flight, before bus.publish runs.
      req.destroy();
      await new Promise((resolve) => setTimeout(resolve, 40));
      releaseCommit();

      const deadline = Date.now() + 2000;
      while (!published.includes("message.appended") && Date.now() < deadline) {
        await new Promise((resolve) => setTimeout(resolve, 20));
      }

      const messages = await server.service.listMessages(principal, channelId, {
        streamType: "channel",
      });
      expect(messages).toHaveLength(1);
      expect(published).toContain("message.appended");
    } finally {
      await server.close();
      await realDb.close?.();
    }
  });

  test("malformed numeric query params return HTTP 400 validation errors instead of 500", async () => {
    const db = await createPgliteDatabase("memory://");
    const service = new MessageLayer(db);
    const app = createApp(service);

    try {
      const orgId = await service.createOrg("query-validation-org");
      const actorId = await service.createActor(orgId, "human", "Alice");
      const principal: Principal = {
        actorId,
        orgId,
        scopes: ["channel:create", "audit:read"],
        provider: "test",
      };
      const channelId = await service.createChannel(principal, "general", "public");

      const badUrls = [
        `/v1/streams/${channelId}/messages?afterSeq=abc`,
        `/v1/streams/${channelId}/messages?limit=abc`,
        `/v1/streams/${channelId}/messages?afterSeq=1.5`,
        `/v1/streams/${channelId}/subscribe?fromSeq=x`,
        `/v1/audit/rows?limit=abc`,
      ];

      for (const path of badUrls) {
        const res = await app.fetch(
          new Request(`http://localhost${path}`, {
            headers: { "x-principal": JSON.stringify(principal) },
          }),
        );
        expect(res.status, path).toBe(400);
        const body = (await res.json()) as { code: string; error: string };
        expect(body.code).toBe("VALIDATION");
      }

      // Also verify body schema errors include the field path without SchemaError(...) wrapper.
      const badOrg = await app.fetch(
        new Request("http://localhost/v1/orgs", {
          method: "POST",
          headers: { "content-type": "application/json" },
          body: JSON.stringify({ name: 123 }),
        }),
      );
      expect(badOrg.status).toBe(400);
      const badOrgBody = (await badOrg.json()) as { error: string; code: string };
      expect(badOrgBody.code).toBe("VALIDATION");
      expect(badOrgBody.error).toContain("name:");
      expect(badOrgBody.error).not.toContain("SchemaError(");
    } finally {
      await app.dispose();
      await service.dispose();
      await db.close?.();
    }
  });

  test("api-key-header-auth cannot be bypassed with case variants, duplicate slashes, percent-encoded static segments, or semicolons", async () => {
    const server = await startServer({
      port: 0,
      env: { MESSAGE_LAYER_API_KEY: "super-secret-key" },
      config: {
        port: 0,
        storage: { adapter: "pglite", path: "memory://" },
        artifacts: { kind: "memory", maxBytes: 1024 * 1024 },
        plugins: [apiKeyAuthPlugin({ strict: true })],
        auth: { provider: "none" },
      },
    });

    try {
      const forgedPrincipal = JSON.stringify({
        actorId: "attacker",
        orgId: "org_1",
        scopes: ["org:admin", "channel:create"],
        provider: "forged",
      });

      const bypassAttempts: Array<{ method: string; path: string; body?: string }> = [
        { method: "POST", path: "/V1/orgs", body: JSON.stringify({ name: "pwned" }) },
        { method: "GET", path: "//v1/channels" },
        { method: "POST", path: "/%761/orgs", body: JSON.stringify({ name: "pwned" }) },
      ];

      const baseUrl = `http://127.0.0.1:${server.port}`;

      for (const attempt of bypassAttempts) {
        const res = await fetch(`${baseUrl}${attempt.path}`, {
          method: attempt.method,
          headers: {
            "content-type": "application/json",
            "x-principal": forgedPrincipal,
          },
          body: attempt.body,
        });
        expect(res.status, `${attempt.method} ${attempt.path}`).toBe(404);
      }

      // Semicolon path parameter is not stripped into /v1/orgs.
      const semicolonRes = await fetch(`${baseUrl}/v1/orgs;bypass`, {
        method: "POST",
        headers: {
          "content-type": "application/json",
          "x-api-key": "super-secret-key",
        },
        body: JSON.stringify({ name: "pwned" }),
      });
      expect(semicolonRes.status).toBe(404);

      // Canonical /v1/ path still requires the API key.
      const unauth = await fetch(`${baseUrl}/v1/orgs`, {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ name: "no-key" }),
      });
      expect(unauth.status).toBe(401);

      // Valid API key succeeds.
      const authed = await fetch(`${baseUrl}/v1/orgs`, {
        method: "POST",
        headers: {
          "content-type": "application/json",
          "x-api-key": "super-secret-key",
        },
        body: JSON.stringify({ name: "valid-org" }),
      });
      expect(authed.status).toBe(200);
    } finally {
      await server.close();
    }
  });
});
