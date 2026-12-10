import { describe, expect, it } from "vitest";
import { defaultServerConfig } from "../../src/config.js";
import { MessageLayerClient, MessageLayerHttpError } from "../../src/sdk/index.js";
import { startServer } from "../../src/server-runtime.js";

const ADMIN_SCOPES = [
  "org:admin",
  "grant:create",
  "channel:create",
  "channel:admin",
  "thread:create",
  "message:append",
  "command:invoke",
];

describe("GET /v1/messages, GET /v1/unread, and SDK query methods", () => {
  it("runs the full agent/factory unread poll, filter, paginate, and ack workflow over HTTP + SDK", async () => {
    const server = await startServer({
      port: 0,
      logger: () => {},
      config: {
        ...defaultServerConfig({}),
        port: 0,
      },
    });

    try {
      const anon = new MessageLayerClient({ baseUrl: server.address });
      const { orgId } = await anon.createOrg("factory-http-org");
      const { actorId: humanId } = await anon.createActor({
        orgId,
        displayName: "human",
        actorType: "human",
      });
      const { actorId: factoryId } = await anon.createActor({
        orgId,
        displayName: "factory",
        actorType: "agent",
      });

      const human = new MessageLayerClient({
        baseUrl: server.address,
        principal: { orgId, actorId: humanId, scopes: ADMIN_SCOPES, provider: "test" },
      });
      const factory = new MessageLayerClient({
        baseUrl: server.address,
        principal: { orgId, actorId: factoryId, scopes: [], provider: "test" },
      });

      const { channelId: pubCh } = await human.createChannel("tasks", "public");
      const { channelId: privCh } = await human.createChannel("secret", "private");

      await human.createGrant({
        actorId: humanId,
        resourceType: "channel",
        resourceId: pubCh,
        capability: "message:append",
      });
      await human.createGrant({
        actorId: humanId,
        resourceType: "channel",
        resourceId: pubCh,
        capability: "command:invoke",
      });
      await human.createGrant({
        actorId: humanId,
        resourceType: "channel",
        resourceId: privCh,
        capability: "message:append",
      });
      await human.createGrant({
        actorId: factoryId,
        resourceType: "org",
        resourceId: null,
        capability: "command:register",
      });
      await human.createGrant({
        actorId: factoryId,
        resourceType: "channel",
        resourceId: pubCh,
        capability: "message:append",
      });

      const registered = await factory.registerCommand({ name: "build" });
      await human.resolvePermissionRequest(registered.requestId, true);

      const m1 = await human.appendMessage({
        streamId: pubCh,
        streamType: "channel",
        parts: [{ type: "mention", payload: { actorId: factoryId, label: "@factory" } }],
        idempotencyKey: "http-m1",
      });
      expect(m1.ok).toBe(true);
      const m1Id = m1.ok ? m1.messageId : "";

      const { threadId } = await human.createThread(pubCh, m1Id, "public");
      await human.createGrant({
        actorId: humanId,
        resourceType: "thread",
        resourceId: threadId,
        capability: "message:append",
      });
      await human.createGrant({
        actorId: humanId,
        resourceType: "thread",
        resourceId: threadId,
        capability: "command:invoke",
      });

      await human.appendMessage({
        streamId: threadId,
        streamType: "thread",
        parts: [{ type: "command", payload: { command: "build", args: { target: "prod" } } }],
        idempotencyKey: "http-m2",
      });
      await human.appendMessage({
        streamId: privCh,
        streamType: "channel",
        parts: [{ type: "text", payload: { text: "private only" } }],
        idempotencyKey: "http-m3",
      });
      await factory.appendMessage({
        streamId: pubCh,
        streamType: "channel",
        parts: [{ type: "mention", payload: { actorId: factoryId } }],
        idempotencyKey: "http-m4",
      });

      // Default calls with no options work cleanly
      const allVisible = await factory.queryMessages();
      expect(allVisible.messages).toHaveLength(3);
      const defaultSummary = await factory.getUnreadSummary();
      expect(defaultSummary.unread).toBe("seen");
      expect(defaultSummary.totalUnread).toBe(3);

      // Factory polls unread summary targeted at itself, excluding self
      const summary = await factory.getUnreadSummary({
        unread: "ack",
        targetActorId: factoryId,
        excludeSelf: true,
        scope: "readable",
        limit: 1,
      });
      expect(summary.unread).toBe("ack");
      expect(summary.totalUnread).toBe(2);
      expect(summary.totalStreams).toBe(2);
      expect(summary.streams).toHaveLength(1);

      // Pull page 1 (limit 1) and page 2 via cursor
      const page1 = await factory.queryMessages({
        unread: "ack",
        targetActorId: factoryId,
        excludeSelf: true,
        order: "asc",
        limit: 1,
      });
      expect(page1.messages).toHaveLength(1);
      expect(page1.hasMore).toBe(true);
      expect(page1.nextCursor).not.toBeNull();

      const page2 = await factory.queryMessages({
        unread: "ack",
        targetActorId: factoryId,
        excludeSelf: true,
        order: "asc",
        limit: 1,
        cursor: page1.nextCursor ?? undefined,
      });
      expect(page2.messages).toHaveLength(1);
      expect(page2.hasMore).toBe(false);
      expect(page2.nextCursor).toBeNull();

      const pulled = [...page1.messages, ...page2.messages];
      expect(pulled.map((m) => m.streamType)).toEqual(["channel", "thread"]);

      // Exercise remaining SDK filter options
      const filtered = await factory.queryMessages({
        channelId: pubCh,
        streamIds: [pubCh, threadId],
        streamTypes: ["channel", "thread"],
        authorActorId: humanId,
        excludeActorId: factoryId,
        partTypes: ["mention", "command"],
        mentionedActorId: factoryId,
        since: "2020-01-01T00:00:00.000Z",
        until: "2099-01-01T00:00:00.000Z",
        includeRedacted: false,
      });
      expect(filtered.messages).toHaveLength(1);

      const byCommand = await factory.queryMessages({
        commandOwnerActorId: factoryId,
        commandName: "build",
      });
      expect(byCommand.messages).toHaveLength(1);
      expect(byCommand.messages[0]?.streamId).toBe(threadId);

      // Empty array shortcuts on SDK avoid fetching all streams
      expect((await factory.queryMessages({ streamIds: [] })).messages).toEqual([]);
      expect((await factory.queryMessages({ streamTypes: [] })).messages).toEqual([]);
      expect((await factory.queryMessages({ partTypes: [] })).messages).toEqual([]);
      expect((await factory.getUnreadSummary({ partTypes: [] })).totalUnread).toBe(0);
      expect(
        (await factory.getUnreadSummary({ streamIds: [], unread: "ack" })).unread,
      ).toBe("ack");

      // Advance cursors for each processed stream -> 0 unread remaining
      for (const msg of pulled) {
        await factory.updateCursor(msg.streamId, msg.streamSeq, msg.streamSeq);
      }

      const afterAck = await factory.getUnreadSummary({
        unread: "ack",
        targetActorId: factoryId,
        excludeSelf: true,
      });
      expect(afterAck.totalUnread).toBe(0);
      expect(afterAck.totalStreams).toBe(0);
      expect(afterAck.streams).toEqual([]);

      // Verify HTTP 400 validation errors & 401 unauthorized
      const principalHeader = JSON.stringify({
        orgId,
        actorId: factoryId,
        scopes: [],
        provider: "test",
      });

      const unauthRes = await fetch(`${server.address}/v1/messages`);
      expect(unauthRes.status).toBe(401);

      const badQueries = [
        "/v1/messages?excludeSelf=yes",
        "/v1/messages?includeRedacted=1",
        "/v1/messages?scope=all",
        "/v1/messages?unread=read",
        "/v1/messages?order=newest",
        "/v1/messages?streamType=dm",
        "/v1/messages?partType=bogus",
        "/v1/messages?limit=0",
        "/v1/messages?limit=abc",
        "/v1/messages?cursor=bad",
        "/v1/messages?since=not-a-date",
        "/v1/unread?unread=bogus",
        "/v1/unread?limit=501",
      ];

      for (const path of badQueries) {
        const res = await fetch(`${server.address}${path}`, {
          headers: { "x-principal": principalHeader },
        });
        expect(res.status, `expected 400 for ${path}`).toBe(400);
      }

      await expect(factory.queryMessages({ limit: 0 })).rejects.toBeInstanceOf(
        MessageLayerHttpError,
      );
    } finally {
      await server.close();
    }
  });
});
