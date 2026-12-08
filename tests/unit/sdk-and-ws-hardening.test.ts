import { createConnection } from "node:net";
import { describe, expect, test } from "vitest";
import WebSocket from "ws";
import { MessageLayerClient, MessageLayerHttpError } from "../../src/sdk/index.js";
import { startServer } from "../../src/server-runtime.js";
import { websocketPlugin } from "../../src/plugins/websocket.js";
import type { Principal } from "../../src/types.js";

describe("SDK decomposition and WebSocket hardening", () => {
  test("getPermissionRequest returns null only on HTTP 404 and throws MessageLayerHttpError on 500 containing '404'", async () => {
    const client500 = new MessageLayerClient({
      baseUrl: "http://localhost:9999",
      fetch: async () =>
        new Response(JSON.stringify({ error: "db error for req_404123" }), {
          status: 500,
          headers: { "content-type": "application/json" },
        }),
    });

    await expect(client500.getPermissionRequest("req_404123")).rejects.toMatchObject({
      name: "MessageLayerHttpError",
      status: 500,
    });

    const client404 = new MessageLayerClient({
      baseUrl: "http://localhost:9999",
      fetch: async () =>
        new Response(JSON.stringify({ error: "not found" }), {
          status: 404,
          headers: { "content-type": "application/json" },
        }),
    });

    expect(await client404.getPermissionRequest("req_missing")).toBeNull();
    expect(new MessageLayerHttpError(404, "{}").status).toBe(404);
  });

  test("waitForPermissionResolution aborts promptly when AbortSignal fires during poll delay", async () => {
    let calls = 0;
    const client = new MessageLayerClient({
      baseUrl: "http://localhost:9999",
      fetch: async () => {
        calls += 1;
        return new Response(
          JSON.stringify({
            request: {
              requestId: "req_1",
              actorId: "a_1",
              action: "message:append",
              resourceType: "channel",
              resourceId: "ch_1",
              status: "open",
              context: {},
              createdAt: "2026-01-01T00:00:00.000Z",
              resolvedAt: null,
              grantId: null,
            },
          }),
          { status: 200, headers: { "content-type": "application/json" } },
        );
      },
    });

    const ac = new AbortController();
    const start = Date.now();
    setTimeout(() => ac.abort(), 30);

    await expect(
      client.waitForPermissionResolution("req_1", {
        timeoutMs: 60_000,
        pollIntervalMs: 30_000,
        signal: ac.signal,
      }),
    ).rejects.toThrow("waitForPermissionResolution aborted");

    expect(calls).toBe(1);
    expect(Date.now() - start).toBeLessThan(2000);
  });

  test("WebSocket rejects unmatched upgrade paths with 404 and rejects invalid fromSeq values", async () => {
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

      const orgId = await server.service.createOrg("ws-hardening");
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
            ws.send(JSON.stringify({ type: "subscribe", streamId: channelId, fromSeq: -1 }));
            ws.send(JSON.stringify({ type: "subscribe", streamId: channelId, fromSeq: 1.5 }));
          }
          if (frames.length === 3) {
            resolve();
          }
        });
      });

      ws.close();
      expect(frames[1]).toEqual({ type: "error", error: "invalid frame" });
      expect(frames[2]).toEqual({ type: "error", error: "invalid frame" });
    } finally {
      await server.close();
    }
  });
});
