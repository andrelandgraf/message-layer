import { createConnection } from "node:net";
import { describe, expect, test } from "vitest";
import WebSocket, { WebSocketServer } from "ws";
import { parseServerConfig } from "../../src/config.js";
import { instantiatePlugins } from "../../src/plugins.js";
import type { ServerPlugin } from "../../src/plugins.js";
import { websocketPlugin } from "../../src/plugins/websocket.js";
import { MessageLayerClient, MessageLayerHttpError } from "../../src/sdk/index.js";
import type { WebSocketEvent } from "../../src/sdk/index.js";
import { startServer } from "../../src/server-runtime.js";
import type { Principal } from "../../src/types.js";

describe("SDK decomposition, plugin validation, and WebSocket hardening", () => {
  test("getPermissionRequest returns null on 404, non-404 throws MessageLayerHttpError with status and body, and waitForPermissionResolution honors AbortSignal", async () => {
    const server = await startServer({
      port: 0,
      config: {
        port: 0,
        storage: { adapter: "pglite", path: "memory://" },
        artifacts: { kind: "memory", maxBytes: 1024 * 1024 },
        plugins: [],
      },
    });

    try {
      const orgId = await server.service.createOrg("sdk-hardening");
      const actorId = await server.service.createActor(orgId, "human", "Alice");
      const principal: Principal = {
        actorId,
        orgId,
        scopes: ["channel:create", "permission:request", "permission:read"],
        provider: "test",
      };
      const channelId = await server.service.createChannel(principal, "general", "public");

      const client = new MessageLayerClient({
        baseUrl: server.address,
        principal,
      });

      expect(await client.getPermissionRequest("req_missing")).toBeNull();

      let caught: unknown;
      try {
        await client.listMessages("ch_does_not_exist");
      } catch (err) {
        caught = err;
      }

      expect(caught).toBeInstanceOf(MessageLayerHttpError);
      if (caught instanceof MessageLayerHttpError) {
        expect(caught.status).toBe(404);
        expect(caught.body.length).toBeGreaterThan(0);
      }

      const { requestId } = await client.createPermissionRequest({
        action: "message:append",
        resourceType: "channel",
        resourceId: channelId,
        context: { reason: "abort test" },
      });

      const ac = new AbortController();
      const start = Date.now();
      setTimeout(() => ac.abort(), 50);

      await expect(
        client.waitForPermissionResolution(requestId, {
          timeoutMs: 60_000,
          pollIntervalMs: 30_000,
          signal: ac.signal,
        }),
      ).rejects.toThrow("waitForPermissionResolution aborted");

      expect(Date.now() - start).toBeLessThan(2000);
    } finally {
      await server.close();
    }
  });

  test("SDK subscribe delivers events with null streamSeq (e.g. membership.updated) as well as message.appended", async () => {
    const server = await startServer({
      port: 0,
      config: {
        port: 0,
        storage: { adapter: "pglite", path: "memory://" },
        artifacts: { kind: "memory", maxBytes: 1024 * 1024 },
        plugins: [websocketPlugin()],
      },
    });

    try {
      const orgId = await server.service.createOrg("ws-null-seq");
      const aliceId = await server.service.createActor(orgId, "human", "Alice");
      const bobId = await server.service.createActor(orgId, "human", "Bob");
      const alice: Principal = {
        actorId: aliceId,
        orgId,
        scopes: ["channel:create", "channel:manage", "message:append"],
        provider: "test",
      };

      const channelId = await server.service.createChannel(alice, "updates", "public");
      const client = new MessageLayerClient({ baseUrl: server.address, principal: alice });

      const received: WebSocketEvent[] = [];
      const errors: Error[] = [];

      const { promise: gotMessage, resolve: resolveMessage } = Promise.withResolvers<void>();
      const { promise: gotMembership, resolve: resolveMembership } = Promise.withResolvers<void>();

      await client.appendMessage({
        streamId: channelId,
        streamType: "channel",
        parts: [{ type: "text", payload: { text: "hello" } }],
        idempotencyKey: "k1",
      });

      const sub = client.subscribe(channelId, {
        fromSeq: 0,
        onEvent: (event) => {
          received.push(event);
          if (event.type === "message.appended") {
            resolveMessage();
          }
          if (event.type === "membership.updated") {
            resolveMembership();
          }
        },
        onError: (err) => {
          errors.push(err);
        },
      });

      // Wait until the replayed message arrives so the live bus subscription is registered.
      await Promise.race([
        gotMessage,
        new Promise<void>((_, reject) =>
          setTimeout(() => reject(new Error("timed out waiting for message.appended")), 3000),
        ),
      ]);

      await client.addChannelMember(channelId, bobId, "member");

      await Promise.race([
        gotMembership,
        new Promise<void>((_, reject) =>
          setTimeout(() => reject(new Error("timed out waiting for membership.updated")), 3000),
        ),
      ]);

      sub.close();

      expect(errors).toEqual([]);
      expect(received.some((e) => e.type === "message.appended" && e.streamSeq === 1)).toBe(true);
      expect(received.some((e) => e.type === "membership.updated" && e.streamSeq === null)).toBe(
        true,
      );
    } finally {
      await server.close();
    }
  });

  test("invalid plugin options and invalid MESSAGE_LAYER_CONFIG shape fail fast", () => {
    expect(() =>
      instantiatePlugins([
        {
          name: "api-key-header-auth",
          options: { envKey: "ML_KEY", strict: "true" },
        },
      ]),
    ).toThrow(/invalid options for plugin "api-key-header-auth"/u);

    expect(() =>
      parseServerConfig({
        MESSAGE_LAYER_CONFIG: JSON.stringify({ port: "not-a-number" }),
      }),
    ).toThrow(/MESSAGE_LAYER_CONFIG is invalid/u);

    expect(() =>
      parseServerConfig({
        MESSAGE_LAYER_CONFIG: "{not json",
      }),
    ).toThrow("MESSAGE_LAYER_CONFIG is not valid JSON");
  });

  test("health-meta plugin forwards includeAdapter option from plugin config", async () => {
    const server = await startServer({
      port: 0,
      config: {
        port: 0,
        storage: { adapter: "pglite", path: "memory://" },
        artifacts: { kind: "memory", maxBytes: 1024 * 1024 },
        plugins: [{ name: "health-meta", options: { version: "1.2.3", includeAdapter: false } }],
      },
    });

    try {
      const res = await fetch(`${server.address}/health/meta`);
      expect(res.status).toBe(200);
      const body = (await res.json()) as Record<string, unknown>;
      expect(body.ok).toBe(true);
      expect(body.version).toBe("1.2.3");
      expect("adapter" in body).toBe(false);

      // Without an upgrade plugin, requests carrying Upgrade: h2c stay normal HTTP requests.
      const h2cResponse = await new Promise<string>((resolve, reject) => {
        const sock = createConnection({ host: "127.0.0.1", port: server.port }, () => {
          sock.write(
            "GET /health/meta HTTP/1.1\r\n" +
              "Host: 127.0.0.1\r\n" +
              "Connection: Upgrade, close\r\n" +
              "Upgrade: h2c\r\n\r\n",
          );
        });
        let data = "";
        sock.on("data", (chunk) => {
          data += chunk.toString("utf8");
        });
        sock.on("end", () => resolve(data));
        sock.on("error", reject);
      });
      expect(h2cResponse).toMatch(/^HTTP\/1\.1 200\b/u);
      expect(h2cResponse).toContain('"ok":true');
    } finally {
      await server.close();
    }
  });

  test("WebSocket allows custom plugin upgrade paths, returns 404 for unclaimed paths, and validates frames", async () => {
    let customWss: WebSocketServer | undefined;
    const customUpgradePlugin: ServerPlugin = {
      name: "custom-ws",
      onServerBound: (httpServer) => {
        const wss = new WebSocketServer({ noServer: true });
        customWss = wss;
        httpServer.on("upgrade", (req, socket, head) => {
          const url = new URL(req.url ?? "/", "http://localhost");
          if (url.pathname !== "/custom") {
            return;
          }
          wss.handleUpgrade(req, socket, head, (ws) => {
            ws.send("hello-from-custom");
          });
        });
      },
      dispose: async () => {
        if (customWss !== undefined) {
          for (const client of customWss.clients) {
            client.close();
          }
          await new Promise<void>((resolve) => customWss?.close(() => resolve()));
        }
      },
    };

    const server = await startServer({
      port: 0,
      config: {
        port: 0,
        storage: { adapter: "pglite", path: "memory://" },
        artifacts: { kind: "memory", maxBytes: 1024 * 1024 },
        plugins: [websocketPlugin(), customUpgradePlugin],
      },
    });

    try {
      // Custom plugin registered AFTER websocketPlugin still works.
      const customMessage = await new Promise<string>((resolve, reject) => {
        const ws = new WebSocket(`ws://127.0.0.1:${server.port}/custom`);
        ws.on("error", reject);
        ws.on("message", (data) => {
          ws.close();
          resolve(data.toString("utf8"));
        });
      });
      expect(customMessage).toBe("hello-from-custom");

      // Unclaimed upgrade path gets 404 and closes cleanly.
      const rawResponse = await new Promise<string>((resolve, reject) => {
        const sock = createConnection({ host: "127.0.0.1", port: server.port }, () => {
          sock.write(
            "GET /wrong/ws HTTP/1.1\r\n" +
              "Host: 127.0.0.1\r\n" +
              "Upgrade: websocket\r\n" +
              "Connection: Upgrade\r\n" +
              "Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n" +
              "Sec-WebSocket-Version: 13\r\n\r\n",
          );
        });
        let data = "";
        sock.on("data", (chunk) => {
          data += chunk.toString("utf8");
        });
        sock.on("end", () => resolve(data));
        sock.on("error", reject);
      });
      expect(rawResponse).toContain("HTTP/1.1 404 Not Found");

      // Frame validation: invalid json, negative/fractional fromSeq, duplicate subscribe.
      const orgId = await server.service.createOrg("ws-frames");
      const actorId = await server.service.createActor(orgId, "human", "Alice");
      const principal: Principal = {
        actorId,
        orgId,
        scopes: ["channel:create"],
        provider: "test",
      };
      const channelId = await server.service.createChannel(principal, "general", "public");

      const ws = new WebSocket(
        `ws://127.0.0.1:${server.port}/v1/ws?principal=${encodeURIComponent(JSON.stringify(principal))}`,
      );

      const frames: Array<{ type: string; error?: string }> = [];
      await new Promise<void>((resolve, reject) => {
        ws.on("error", reject);
        ws.on("message", (raw) => {
          const parsed = JSON.parse(raw.toString("utf8")) as { type: string; error?: string };
          frames.push(parsed);
          if (parsed.type === "welcome") {
            ws.send("{bad json");
            ws.send(JSON.stringify({ type: "subscribe", streamId: channelId, fromSeq: -1 }));
            ws.send(JSON.stringify({ type: "subscribe", streamId: channelId, fromSeq: 1.5 }));
            ws.send(JSON.stringify({ type: "subscribe", streamId: channelId, fromSeq: 0 }));
          }
          if (parsed.type === "subscribed") {
            ws.send(JSON.stringify({ type: "subscribe", streamId: channelId, fromSeq: 0 }));
          }
          if (frames.length === 6) {
            resolve();
          }
        });
      });

      ws.close();
      expect(frames[1]).toEqual({ type: "error", error: "invalid json" });
      expect(frames[2]?.type).toBe("error");
      expect(frames[2]?.error).toMatch(/^invalid frame:/u);
      expect(frames[3]?.type).toBe("error");
      expect(frames[3]?.error).toMatch(/^invalid frame:/u);
      expect(frames[4]?.type).toBe("subscribed");
      expect(frames[5]).toEqual({
        type: "error",
        error: "already subscribed",
        streamId: channelId,
      });
    } finally {
      await server.close();
    }
  });
});
