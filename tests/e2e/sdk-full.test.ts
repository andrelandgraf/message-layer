import { createHmac } from "node:crypto";
import { createServer } from "node:http";
import type { AddressInfo } from "node:net";
import { afterEach, describe, expect, test } from "vitest";
import { WebSocket as WsClient } from "ws";
import { defaultServerConfig } from "../../src/config.js";
import {
  MessageLayerClient,
  MessageLayerHttpError,
  parseWebhookDeliveryEnvelope,
  verifyWebhookSignature,
  type WebSocketEvent,
} from "../../src/sdk/index.js";
import { startServer, type RunningServer } from "../../src/server-runtime.js";
import type { Principal } from "../../src/types.js";

const waitFor = async (predicate: () => boolean, timeoutMs = 4000): Promise<void> => {
  const deadline = Date.now() + timeoutMs;

  while (Date.now() < deadline) {
    if (predicate()) {
      return;
    }

    await new Promise((r) => setTimeout(r, 20));
  }

  throw new Error("timed out waiting for condition");
};

describe("MessageLayerClient full SDK coverage", () => {
  let server: RunningServer | undefined;

  afterEach(async () => {
    await server?.close();
    server = undefined;
  });

  test("exercises every core, governance, memory, search, webhook, and WebSocket SDK method", async () => {
    server = await startServer({
      port: 0,
      logger: () => {},
      config: {
        ...defaultServerConfig({}),
        port: 0,
        plugins: [
          "websocket",
          "memory",
          "search",
          { name: "webhooks", options: { allowPrivateNetworks: true } },
        ],
      },
    });

    const unauthClient = new MessageLayerClient({ baseUrl: `${server.address}/` });

    const { orgId } = await unauthClient.createOrg("sdk-full-org");
    const { actorId: adminId } = await unauthClient.createActor({
      orgId,
      displayName: "Admin",
      actorType: "human",
    });
    const { actorId: agentId } = await unauthClient.createActor({
      orgId,
      displayName: "AgentAlpha",
      actorType: "agent",
    });

    const adminPrincipal: Principal = {
      actorId: adminId,
      orgId,
      scopes: [
        "org:admin",
        "channel:create",
        "channel:admin",
        "thread:create",
        "message:append",
        "message:redact",
        "grant:create",
        "grant:revoke",
        "permission:resolve",
        "command:register",
        "command:delete",
        "artifact:register",
        "audit:read",
        "memory:promote",
        "webhook:subscribe",
        "webhook:read",
      ],
      provider: "test",
    };

    const agentPrincipal: Principal = {
      actorId: agentId,
      orgId,
      scopes: [],
      provider: "test",
    };

    const admin = new MessageLayerClient({ baseUrl: server.address, principal: adminPrincipal });
    const agent = new MessageLayerClient({ baseUrl: server.address, principal: agentPrincipal });

    // Actors & members
    const actors = await admin.listActors();
    expect(actors).toHaveLength(2);
    const members = await admin.listMembers();
    expect(members).toHaveLength(2);

    // Channels & channel membership
    const { channelId } = await admin.createChannel("sdk-ch", "private");
    const { channelId: tempChannelId } = await admin.createChannel("temp-ch");
    expect((await admin.listChannels()).map((c) => c.id)).toContain(channelId);
    await admin.addChannelMember(channelId, agentId);
    expect((await admin.listChannelMembers(channelId)).map((m) => m.actorId)).toContain(agentId);
    await admin.removeChannelMember(channelId, agentId);
    await admin.addChannelMember(channelId, agentId, "member");
    await admin.deleteChannel(tempChannelId);

    // Append message (allowed & denied with autoRequestOnDeny)
    const msg1 = await admin.appendMessage({
      streamId: channelId,
      streamType: "channel",
      parts: [{ type: "text", payload: { text: "Quarterly architecture review for distributed indexing." } }],
      idempotencyKey: "sdk-msg-1",
    });
    expect(msg1.ok).toBe(true);
    if (!msg1.ok) throw new Error("expected ok");

    const denied = await agent.appendMessage({
      streamId: channelId,
      streamType: "channel",
      parts: [{ type: "text", payload: { text: "should be denied" } }],
      idempotencyKey: "sdk-denied-1",
      autoRequestOnDeny: true,
    });
    expect(denied.ok).toBe(false);
    if (denied.ok) throw new Error("expected denied");
    expect(denied.permissionRequestId.length).toBeGreaterThan(0);

    // Threads
    const { threadId } = await admin.createThread(channelId, msg1.messageId, "private");
    expect((await admin.listThreads(channelId)).map((t) => t.id)).toContain(threadId);

    // Messages, events, cursors, redaction
    expect(await admin.listMessages(channelId)).toHaveLength(1);
    expect(await admin.listMessages(channelId, { afterSeq: 0, limit: 10 })).toHaveLength(1);
    expect(await admin.listStreamEvents(channelId)).toHaveLength(1);
    expect(await admin.listStreamEvents(channelId, { fromSeq: 0 })).toHaveLength(1);

    expect(await admin.getCursor(channelId)).toBeNull();
    await admin.updateCursor(channelId, 1);
    expect((await admin.getCursor(channelId))?.lastAckSeq).toBe(1);

    const msg2 = await admin.appendMessage({
      streamId: channelId,
      streamType: "channel",
      parts: [{ type: "text", payload: { text: "temporary message to redact" } }],
      idempotencyKey: "sdk-msg-2",
    });
    if (!msg2.ok) throw new Error("expected ok");
    await admin.redactMessage(msg2.messageId, "cleanup");
    await admin.redactMessage(msg2.messageId);

    // Grants & capabilities
    const { grantId } = await admin.createGrant({
      actorId: agentId,
      resourceType: "channel",
      resourceId: channelId,
      capability: "message:append",
    });
    expect(await admin.checkCapability(agentId, "message:append")).toBe(true);
    expect((await admin.listActorGrants(agentId)).map((g) => g.grantId)).toContain(grantId);
    await admin.revokeGrant(grantId);

    const { grantId: grant2 } = await admin.createGrant({
      actorId: agentId,
      resourceType: "channel",
      resourceId: channelId,
      capability: "message:append",
    });
    const revoked = await admin.revokeAllGrantsForActor(agentId, "reset");
    expect(revoked.revokedGrantIds).toContain(grant2);
    await admin.revokeAllGrantsForActor(agentId);

    // Permission requests & waitForPermissionResolution
    const { requestId: req1 } = await agent.createPermissionRequest({
      action: "message:append",
      resourceType: "channel",
      resourceId: channelId,
    });
    expect((await admin.listPermissionRequests()).length).toBeGreaterThanOrEqual(1);
    expect((await admin.listPermissionRequests(agentId)).length).toBeGreaterThanOrEqual(1);
    expect((await admin.getPermissionRequest(req1))?.requestId).toBe(req1);
    expect(await admin.getPermissionRequest("missing-req-id")).toBeNull();

    // Non-404 error in getPermissionRequest rethrows.
    const badClient = new MessageLayerClient({ baseUrl: server.address });
    await expect(badClient.getPermissionRequest(req1)).rejects.toBeInstanceOf(
      MessageLayerHttpError,
    );

    // Resolve denied, then create another and resolve approved while waiting.
    await admin.resolvePermissionRequest(req1, false);
    const { requestId: req2 } = await agent.createPermissionRequest({
      action: "message:append",
      resourceType: "channel",
      resourceId: channelId,
      context: { reason: "need access" },
    });

    const waitPromise = admin.waitForPermissionResolution(req2, {
      timeoutMs: 5000,
      pollIntervalMs: 30,
    });
    setTimeout(() => {
      void admin.resolvePermissionRequest(req2, true, { notes: "ok", maxUses: 2 });
    }, 50);
    expect(await waitPromise).toBe("approved");

    // waitForPermissionResolution: missing request -> "denied", timeout -> "open", pre-aborted & mid-wait abort.
    expect(await admin.waitForPermissionResolution("does-not-exist")).toBe("denied");

    const { requestId: req3 } = await agent.createPermissionRequest({
      action: "message:append",
      resourceType: "channel",
      resourceId: channelId,
    });
    expect(
      await admin.waitForPermissionResolution(req3, { timeoutMs: 1, pollIntervalMs: 10 }),
    ).toBe("open");

    const preAborted = new AbortController();
    preAborted.abort();
    await expect(
      admin.waitForPermissionResolution(req3, { signal: preAborted.signal }),
    ).rejects.toThrow(/aborted/);

    const midAbort = new AbortController();
    const midWait = admin.waitForPermissionResolution(req3, {
      timeoutMs: 5000,
      pollIntervalMs: 500,
      signal: midAbort.signal,
    });
    setTimeout(() => midAbort.abort(), 30);
    await expect(midWait).rejects.toThrow(/aborted/);

    // Commands (org-wide and channel-scoped)
    const { commandId: orgCmdId, requestId: orgCmdReqId } = await admin.registerCommand({
      name: "status",
    });
    await admin.resolvePermissionRequest(orgCmdReqId, true);
    expect((await admin.listCommands()).map((c) => c.id)).toContain(orgCmdId);

    const { commandId, requestId: cmdReqId } = await admin.registerCommand({
      name: "deploy",
      description: "Deploy service",
      argsSchema: { env: "string" },
      channelId,
    });
    await admin.resolvePermissionRequest(cmdReqId, true);
    expect((await admin.listCommands(channelId)).map((c) => c.id)).toContain(commandId);
    await admin.deleteCommand(commandId);
    await admin.deleteCommand(orgCmdId);

    // Artifacts (string base64 & Uint8Array)
    const art1 = await admin.registerArtifact({
      streamId: channelId,
      streamType: "channel",
      filename: "notes.txt",
      contentType: "text/plain",
      content: Buffer.from("hello artifact").toString("base64"),
    });
    const art2 = await admin.registerArtifact({
      streamId: channelId,
      streamType: "channel",
      filename: "bin.dat",
      contentType: "application/octet-stream",
      content: new Uint8Array([1, 2, 3, 4]),
    });
    expect((await admin.listStreamArtifacts(channelId)).map((a) => a.id)).toEqual(
      expect.arrayContaining([art1.id, art2.id]),
    );

    // Audit rows
    expect((await admin.fetchAuditRows()).length).toBeGreaterThan(0);
    expect(
      (await admin.fetchAuditRows({ actorId: adminId, limit: 5 })).length,
    ).toBeLessThanOrEqual(5);

    // Memory & Search plugins via SDK
    await waitFor(() => true);
    let memUnits = await admin.listMemory(channelId);
    for (let i = 0; i < 30 && memUnits.length === 0; i += 1) {
      await new Promise((r) => setTimeout(r, 25));
      memUnits = await admin.listMemory(channelId);
    }
    expect(memUnits.length).toBeGreaterThan(0);
    const memId = memUnits[0]!.id;
    expect((await admin.getMemory(memId)).id).toBe(memId);
    const promoted = await admin.promoteMemory(memId, "org decision");
    expect(promoted.promoted).toBe(true);
    expect((await admin.listPromotedMemory()).map((u) => u.id)).toContain(memId);

    const memSearch = await admin.searchMemory("architecture", { streamId: channelId, limit: 5 });
    expect(memSearch.hits.length).toBeGreaterThan(0);
    await admin.searchMemory("architecture");

    const searchRes = await admin.search("architecture", {
      entityTypes: ["message", "memory"],
      streamId: channelId,
      actorType: "human",
      limit: 5,
    });
    expect(searchRes.query).toBe("architecture");
    await admin.search("AgentAlpha");

    const suggestRes = await admin.searchSuggest("Agent", { limit: 3 });
    expect(suggestRes.suggestions.length).toBeGreaterThan(0);
    await admin.searchSuggest("sdk");

    // Webhooks via SDK (stream-scoped and org-wide)
    const { subscriptionId } = await admin.createWebhookSubscription({
      endpoint: "http://127.0.0.1:9999/hook",
      eventTypes: ["message.appended"],
      streamId: channelId,
      secret: "super-secret-token-123",
    });
    const { subscriptionId: orgSubId } = await admin.createWebhookSubscription({
      endpoint: "http://127.0.0.1:9999/hook-org",
      eventTypes: ["channel.created"],
    });
    expect((await admin.listWebhookSubscriptions()).map((s) => s.id)).toEqual(
      expect.arrayContaining([subscriptionId, orgSubId]),
    );
    await admin.setWebhookSubscriptionEnabled(subscriptionId, false);

    // WebSocket subscribe via SDK (default options & explicit streamType)
    const wsEvents: WebSocketEvent[] = [];
    let closed = false;
    const handle = admin.subscribe(channelId, {
      WebSocket: WsClient as unknown as typeof globalThis.WebSocket,
      onEvent: (evt) => wsEvents.push(evt),
      onClose: () => {
        closed = true;
      },
    });
    await waitFor(() => wsEvents.length >= 1);
    handle.close();
    await waitFor(() => closed);

    const threadHandle = admin.subscribe(threadId, {
      streamType: "thread",
      fromSeq: 0,
      WebSocket: WsClient as unknown as typeof globalThis.WebSocket,
      onEvent: () => {},
    });
    threadHandle.close();

    // Delete org at the end.
    await admin.deleteOrg(orgId);
  });

  test("SdkTransport handles https/ws URLs, non-JSON/empty/malformed responses, and WS error frames", async () => {
    const stubServer = createServer((req, res) => {
      if (req.url === "/v1/actors") {
        res.writeHead(200, { "content-type": "text/plain" });
        res.end("not-json");

        return;
      }

      if (req.url === "/v1/members") {
        res.writeHead(200, { "content-type": "application/json" });
        res.end(JSON.stringify({ wrong: true }));

        return;
      }

      if (req.url === "/v1/channels") {
        res.writeHead(502, { "content-type": "text/plain" });
        res.end("bad gateway");

        return;
      }

      if (req.url === "/v1/audit/rows") {
        res.writeHead(500, { "content-type": "application/json" });
        res.end("");

        return;
      }

      if (req.url === "/v1/messages") {
        let body = "";
        req.on("data", (chunk: Buffer) => {
          body += chunk.toString();
        });
        req.on("end", () => {
          const parsed = JSON.parse(body) as { idempotencyKey?: string };
          res.writeHead(200, { "content-type": "application/json" });
          if (parsed.idempotencyKey === "denied-fallback-1") {
            res.end(JSON.stringify({ denied: true, permissionRequestId: "pr-legacy" }));
          } else if (parsed.idempotencyKey === "denied-fallback-2") {
            res.end(JSON.stringify({ denied: true }));
          } else {
            res.end(JSON.stringify({}));
          }
        });

        return;
      }

      res.writeHead(404);
      res.end();
    });

    await new Promise<void>((resolve) => stubServer.listen(0, "127.0.0.1", resolve));
    const { port } = stubServer.address() as AddressInfo;

    try {
      const client = new MessageLayerClient({
        baseUrl: `http://127.0.0.1:${port}`,
        apiKey: "my-key",
        apiKeyHeader: "x-custom-key",
      });

      await expect(client.listActors()).rejects.toThrow(/invalid JSON response/);
      await expect(client.listMembers()).rejects.toThrow(/unexpected response shape/);
      await expect(client.listChannels()).rejects.toMatchObject({
        status: 502,
        body: JSON.stringify({ raw: "bad gateway" }),
      });
      await expect(client.fetchAuditRows()).rejects.toMatchObject({
        status: 500,
        body: "{}",
      });

      expect(
        await client.appendMessage({
          streamId: "s",
          streamType: "channel",
          parts: [],
          idempotencyKey: "denied-fallback-1",
        }),
      ).toEqual({
        ok: false,
        denied: true,
        permissionRequestId: "pr-legacy",
        capability: "message:append",
      });
      expect(
        await client.appendMessage({
          streamId: "s",
          streamType: "channel",
          parts: [],
          idempotencyKey: "denied-fallback-2",
        }),
      ).toEqual({
        ok: false,
        denied: true,
        permissionRequestId: "",
        capability: "message:append",
      });
      expect(
        await client.appendMessage({
          streamId: "s",
          streamType: "channel",
          parts: [],
          idempotencyKey: "ok-empty",
        }),
      ).toEqual({
        ok: true,
        messageId: "",
        denied: false,
      });
    } finally {
      await new Promise<void>((resolve) => stubServer.close(() => resolve()));
    }

    // Exercise toWebSocketBaseUrl for https:// and custom ws:// plus WS frame error paths.
    const capturedUrls: string[] = [];
    const listeners: Record<string, ((ev: unknown) => void)[]> = {};

    class FakeWs {
      constructor(url: string) {
        capturedUrls.push(url);
      }
      addEventListener(type: string, fn: (ev: unknown) => void) {
        listeners[type] = [...(listeners[type] ?? []), fn];
      }
      send(_data: string) {}
      close() {}
    }

    const errors: string[] = [];
    const httpsClient = new MessageLayerClient({
      baseUrl: "https://example.test",
      apiKey: "k1",
      principal: { actorId: "a", orgId: "o", scopes: [], provider: "test" },
    });
    httpsClient.subscribe("ch-1", {
      WebSocket: FakeWs as unknown as typeof globalThis.WebSocket,
      onEvent: () => {},
      onError: (e) => errors.push(e.message),
    });
    expect(capturedUrls[0]).toMatch(/^wss:\/\/example\.test\/v1\/ws\?/);

    const wsClient = new MessageLayerClient({ baseUrl: "ws://already-ws.test" });
    wsClient.subscribe("ch-2", {
      WebSocket: FakeWs as unknown as typeof globalThis.WebSocket,
      onEvent: () => {},
    });
    expect(capturedUrls[1]).toBe("ws://already-ws.test/v1/ws");

    // Emit invalid JSON, invalid schema frame, server error frame (with and without message), and connection error.
    for (const fn of listeners.message ?? []) {
      fn({ data: "{bad-json" });
      fn({ data: JSON.stringify({ type: 123 }) });
      fn({ data: JSON.stringify({ type: "error", error: "denied by server" }) });
      fn({ data: JSON.stringify({ type: "error" }) });
    }
    for (const fn of listeners.error ?? []) {
      fn({});
    }

    expect(errors).toEqual(
      expect.arrayContaining([
        "WebSocket received invalid JSON frame",
        expect.stringContaining("WebSocket received unexpected frame"),
        "denied by server",
        "WebSocket error",
        "WebSocket connection error",
      ]),
    );
  });

  test("webhook signature verification and envelope parsing edge cases", () => {
    const rawBody = JSON.stringify({
      deliveryId: "d1",
      subscriptionId: "s1",
      event: { type: "message.appended", orgId: "o1", streamId: "ch1", streamSeq: 1, payload: {} },
    });
    const secret = "test-secret";
    const validSig = createHmac("sha256", secret).update(rawBody).digest("hex");

    expect(verifyWebhookSignature({ rawBody, signature: validSig, secret })).toBe(true);
    expect(verifyWebhookSignature({ rawBody, signature: null, secret })).toBe(false);
    expect(verifyWebhookSignature({ rawBody, signature: "", secret })).toBe(false);
    expect(verifyWebhookSignature({ rawBody, signature: validSig, secret: "" })).toBe(false);
    expect(verifyWebhookSignature({ rawBody, signature: "abcd", secret })).toBe(false);

    const parsed = parseWebhookDeliveryEnvelope(rawBody);
    expect(parsed?.deliveryId).toBe("d1");
    expect(parsed?.event.createdAt).toBe("");
    expect(parseWebhookDeliveryEnvelope("not-json")).toBeNull();
    expect(parseWebhookDeliveryEnvelope(JSON.stringify({ wrong: true }))).toBeNull();
  });
});
