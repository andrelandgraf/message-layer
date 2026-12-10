import { afterEach, describe, expect, it } from "vitest";
import {
  DatabaseError,
  MessageLayer,
  PermissionDeniedError,
  ResourceNotFoundError,
  StorageError,
  TransportError,
  ValidationFailedError,
  createPgliteDatabase,
} from "../src/index.js";
import type { Principal, SqlDatabase } from "../src/index.js";
import { createMessageLayerMcpHandler } from "../src/mcp/index.js";
import { mapDomainErrorToMcpToolError } from "../src/mcp/principal.js";

const parseJsonRpcPayload = async (response: Response): Promise<Record<string, unknown>> => {
  const contentType = response.headers.get("content-type") ?? "";
  const text = await response.text();

  if (contentType.includes("text/event-stream")) {
    const dataLine = text
      .split("\n")
      .map((line) => line.trim())
      .find((line) => line.startsWith("data:"));

    if (dataLine === undefined) {
      throw new Error(`No SSE data frame in response: ${text}`);
    }

    return JSON.parse(dataLine.slice("data:".length).trim()) as Record<string, unknown>;
  }

  return JSON.parse(text) as Record<string, unknown>;
};

const mcpPost = async (
  fetchFn: (request: Request) => Promise<Response>,
  url: string,
  body: Record<string, unknown>,
  extraHeaders: Record<string, string> = {},
): Promise<Response> =>
  fetchFn(
    new Request(url, {
      method: "POST",
      headers: {
        "content-type": "application/json",
        accept: "application/json, text/event-stream",
        ...extraHeaders,
      },
      body: JSON.stringify({ jsonrpc: "2.0", ...body }),
    }),
  );

describe("message-layer/mcp", () => {
  const cleanups: Array<() => Promise<void>> = [];

  afterEach(async () => {
    while (cleanups.length > 0) {
      const fn = cleanups.pop();

      if (fn !== undefined) {
        await fn();
      }
    }
  });

  const setup = async () => {
    const db: SqlDatabase = await createPgliteDatabase("memory://");
    const service = new MessageLayer(db);
    const orgId = await service.createOrg("Acme");
    const ownerId = await service.createActor(orgId, "human", "Alice");
    const agentId = await service.createActor(orgId, "agent", "External Agent");

    const owner: Principal = {
      actorId: ownerId,
      orgId,
      scopes: [
        "org:admin",
        "channel:create",
        "thread:create",
        "message:append",
        "grant:create",
        "permission:resolve",
      ],
      provider: "test",
    };

    const agent: Principal = {
      actorId: agentId,
      orgId,
      scopes: [],
      provider: "test-jwt",
    };

    const tokens = new Map<string, Principal>([
      ["owner-token", owner],
      ["agent-token", agent],
    ]);

    const mcp = createMessageLayerMcpHandler(service, {
      name: "example-messages",
      version: "0.2.0",
      instructions: "Example MCP server.",
      wwwAuthenticate: 'Bearer realm="example-messages"',
      resolvePrincipal: (request) => {
        const auth = request.headers.get("authorization");

        if (auth === null || !auth.startsWith("Bearer ")) {
          return null;
        }

        return tokens.get(auth.slice("Bearer ".length)) ?? null;
      },
    });

    cleanups.push(async () => {
      await mcp.dispose();
      await service.dispose();
      await db.close?.();
    });

    return { service, orgId, owner, agent, mcp };
  };

  it("rejects unauthenticated requests and ignores forged x-principal headers", async () => {
    const { mcp, owner, agent } = await setup();

    const noAuth = await mcpPost(mcp.fetch, "http://localhost/mcp", {
      id: 1,
      method: "tools/list",
      params: {},
    });

    expect(noAuth.status).toBe(401);
    expect(noAuth.headers.get("www-authenticate")).toBe('Bearer realm="example-messages"');

    const initRes = await mcpPost(
      mcp.fetch,
      "http://localhost/mcp",
      {
        id: 2,
        method: "initialize",
        params: {
          protocolVersion: "2025-11-25",
          capabilities: {},
          clientInfo: { name: "impersonator", version: "1.0.0" },
        },
      },
      {
        authorization: "Bearer agent-token",
        "x-principal": JSON.stringify(owner),
      },
    );

    expect(initRes.status).toBe(200);
    const sessionId = initRes.headers.get("mcp-session-id") ?? "";

    const whoamiRes = await mcpPost(
      mcp.fetch,
      "http://localhost/mcp",
      {
        id: 3,
        method: "tools/call",
        params: { name: "whoami", arguments: {} },
      },
      {
        authorization: "Bearer agent-token",
        "x-principal": JSON.stringify(owner),
        "mcp-session-id": sessionId,
        "mcp-protocol-version": "2025-11-25",
      },
    );

    const payload = await parseJsonRpcPayload(whoamiRes);

    expect(
      (payload.result as { structuredContent: Principal }).structuredContent.actorId,
    ).toBe(agent.actorId);
  });

  it("omits www-authenticate when not configured", async () => {
    const db = await createPgliteDatabase("memory://");
    const service = new MessageLayer(db);
    const mcp = createMessageLayerMcpHandler(service, {
      resolvePrincipal: () => null,
    });

    cleanups.push(async () => {
      await mcp.dispose();
      await service.dispose();
      await db.close?.();
    });

    const res = await mcpPost(mcp.fetch, "http://localhost/mcp", {
      id: 1,
      method: "tools/list",
      params: {},
    });

    expect(res.status).toBe(401);
    expect(res.headers.get("www-authenticate")).toBeNull();
  });

  it("serves full stateful MCP lifecycle and all message-layer tools", async () => {
    const { service, mcp, owner, agent } = await setup();
    const ownerHeaders = { authorization: "Bearer owner-token" };
    const agentHeaders = { authorization: "Bearer agent-token" };

    const initRes = await mcpPost(
      mcp.fetch,
      "http://localhost/mcp",
      {
        id: 1,
        method: "initialize",
        params: {
          protocolVersion: "2025-11-25",
          capabilities: {},
          clientInfo: { name: "test-client", version: "1.0.0" },
        },
      },
      ownerHeaders,
    );

    expect(initRes.status).toBe(200);
    const sessionId = initRes.headers.get("mcp-session-id");

    expect(sessionId).toBeTruthy();

    const sessionHeaders = {
      ...ownerHeaders,
      "mcp-session-id": sessionId ?? "",
      "mcp-protocol-version": "2025-11-25",
    };

    const callOwner = async (id: number, name: string, args: Record<string, unknown> = {}) => {
      const res = await mcpPost(
        mcp.fetch,
        "http://localhost/mcp",
        { id, method: "tools/call", params: { name, arguments: args } },
        sessionHeaders,
      );

      expect(res.status).toBe(200);

      return parseJsonRpcPayload(res);
    };

    const listToolsRes = await mcpPost(
      mcp.fetch,
      "http://localhost/mcp",
      { id: 2, method: "tools/list", params: {} },
      sessionHeaders,
    );
    const listToolsPayload = await parseJsonRpcPayload(listToolsRes);
    const listedTools = (
      listToolsPayload.result as {
        tools: Array<{ name: string; annotations?: { destructiveHint?: boolean } }>;
      }
    ).tools;

    expect(listedTools.map((t) => t.name)).toEqual(
      expect.arrayContaining([
        "whoami",
        "list_channels",
        "create_channel",
        "list_threads",
        "create_thread",
        "list_messages",
        "post_message",
        "update_cursor",
        "get_cursor",
        "list_members",
        "list_permission_requests",
        "resolve_permission_request",
      ]),
    );
    const resolveTool = listedTools.find((t) => t.name === "resolve_permission_request");

    expect(resolveTool?.annotations?.destructiveHint).toBe(true);

    const whoamiPayload = await callOwner(3, "whoami");
    const whoamiResult = (whoamiPayload.result as { structuredContent: Principal })
      .structuredContent;

    expect(whoamiResult.actorId).toBe(owner.actorId);
    expect(whoamiResult.orgId).toBe(owner.orgId);

    const membersPayload = await callOwner(4, "list_members");
    const membersResult = (
      membersPayload.result as { structuredContent: { members: Array<{ actorId: string }> } }
    ).structuredContent;

    expect(membersResult.members).toHaveLength(2);

    const createChannelPayload = await callOwner(5, "create_channel", {
      name: "general",
      visibility: "private",
    });
    const channelId = (
      createChannelPayload.result as { structuredContent: { channelId: string } }
    ).structuredContent.channelId;

    expect(channelId).toBeTruthy();

    const defaultVisibilityChannel = await callOwner(6, "create_channel", {
      name: "alerts",
    });

    expect(
      (defaultVisibilityChannel.result as { structuredContent: { channelId: string } })
        .structuredContent.channelId,
    ).toBeTruthy();

    const listChannelsPayload = await callOwner(7, "list_channels");
    const channels = (
      listChannelsPayload.result as { structuredContent: { channels: Array<{ name: string }> } }
    ).structuredContent.channels;

    expect(channels.map((ch) => ch.name)).toEqual(
      expect.arrayContaining(["general", "alerts"]),
    );

    const postPayload = await callOwner(8, "post_message", {
      streamId: channelId,
      text: "Check open items",
      metadata: { source: "cli" },
      idempotencyKey: "msg-1",
    });
    const posted = (
      postPayload.result as {
        structuredContent: { status: string; messageId: string; streamSeq: number };
      }
    ).structuredContent;

    expect(posted.status).toBe("appended");
    expect(posted.streamSeq).toBe(1);

    const postNoMeta = await callOwner(9, "post_message", {
      streamId: channelId,
      text: "Second message without metadata",
      idempotencyKey: "msg-2",
    });

    expect(
      (postNoMeta.result as { structuredContent: { status: string } }).structuredContent.status,
    ).toBe("appended");

    const listMsgsPayload = await callOwner(10, "list_messages", {
      streamId: channelId,
      streamType: "channel",
      afterSeq: 0,
      limit: 10,
    });
    const messages = (
      listMsgsPayload.result as { structuredContent: { messages: Array<{ id: string }> } }
    ).structuredContent.messages;

    expect(messages).toHaveLength(2);

    const threadPayload = await callOwner(11, "create_thread", {
      channelId,
      parentMessageId: posted.messageId,
      visibility: "private",
    });
    const threadId = (threadPayload.result as { structuredContent: { threadId: string } })
      .structuredContent.threadId;

    const defaultVisThreadPayload = await callOwner(12, "create_thread", {
      channelId,
      parentMessageId: posted.messageId,
    });

    expect(
      (defaultVisThreadPayload.result as { structuredContent: { threadId: string } })
        .structuredContent.threadId,
    ).toBeTruthy();

    const listThreadsPayload = await callOwner(13, "list_threads", { channelId });
    const threads = (
      listThreadsPayload.result as { structuredContent: { threads: Array<{ id: string }> } }
    ).structuredContent.threads;

    expect(threads.map((t) => t.id)).toContain(threadId);

    const updateCursorPayload = await callOwner(14, "update_cursor", {
      streamId: channelId,
      lastSeenSeq: 2,
      lastAckSeq: 2,
    });

    expect(
      (updateCursorPayload.result as { structuredContent: { ok: boolean } }).structuredContent.ok,
    ).toBe(true);

    const getCursorPayload = await callOwner(15, "get_cursor", { streamId: channelId });
    const cursor = (
      getCursorPayload.result as {
        structuredContent: { cursor: { lastSeenSeq: number; lastAckSeq: number } };
      }
    ).structuredContent.cursor;

    expect(cursor.lastSeenSeq).toBe(2);
    expect(cursor.lastAckSeq).toBe(2);

    const agentInit = await mcpPost(
      mcp.fetch,
      "http://localhost/mcp",
      {
        id: 1,
        method: "initialize",
        params: {
          protocolVersion: "2025-11-25",
          capabilities: {},
          clientInfo: { name: "agent-client", version: "1.0.0" },
        },
      },
      agentHeaders,
    );
    const agentSessionHeaders = {
      ...agentHeaders,
      "mcp-session-id": agentInit.headers.get("mcp-session-id") ?? "",
      "mcp-protocol-version": "2025-11-25",
    };

    const deniedRead = await parseJsonRpcPayload(
      await mcpPost(
        mcp.fetch,
        "http://localhost/mcp",
        {
          id: 2,
          method: "tools/call",
          params: { name: "list_messages", arguments: { streamId: channelId } },
        },
        agentSessionHeaders,
      ),
    );
    const deniedResult = deniedRead.result as {
      isError: boolean;
      content: Array<{ type: string; text: string }>;
    };

    expect(deniedResult.isError).toBe(true);
    const deniedError = JSON.parse(deniedResult.content[0]?.text ?? "{}") as {
      code?: string;
      detail?: string;
      capability?: string;
      resourceType?: string;
      resourceId?: string;
    };

    expect(deniedError.code).toBe("PERMISSION_DENIED");
    expect(deniedError.detail).toContain("private");

    await service.addChannelMember(owner, channelId, agent.actorId, "member");

    const deniedPost = await parseJsonRpcPayload(
      await mcpPost(
        mcp.fetch,
        "http://localhost/mcp",
        {
          id: 30,
          method: "tools/call",
          params: {
            name: "post_message",
            arguments: {
              streamId: channelId,
              text: "Denied without grant",
              idempotencyKey: "agent-denied-1",
            },
          },
        },
        agentSessionHeaders,
      ),
    );
    const deniedPostResult = deniedPost.result as {
      isError: boolean;
      content: Array<{ type: string; text: string }>;
    };

    expect(deniedPostResult.isError).toBe(true);
    const deniedPostError = JSON.parse(deniedPostResult.content[0]?.text ?? "{}") as {
      code?: string;
      capability?: string;
      resourceType?: string;
      resourceId?: string;
    };

    expect(deniedPostError.code).toBe("PERMISSION_DENIED");
    expect(deniedPostError.capability).toBe("message:append");
    expect(deniedPostError.resourceType).toBe("channel");
    expect(deniedPostError.resourceId).toBe(channelId);

    const pendingPost = await parseJsonRpcPayload(
      await mcpPost(
        mcp.fetch,
        "http://localhost/mcp",
        {
          id: 3,
          method: "tools/call",
          params: {
            name: "post_message",
            arguments: {
              streamId: channelId,
              text: "Requesting permission to post",
              idempotencyKey: "agent-pending-1",
              autoRequestOnDeny: true,
            },
          },
        },
        agentSessionHeaders,
      ),
    );
    const pendingContent = (
      pendingPost.result as { structuredContent: { status: string; requestId: string } }
    ).structuredContent;

    expect(pendingContent.status).toBe("pending_approval");
    expect(pendingContent.requestId).toBeTruthy();

    const openRequestsPayload = await callOwner(16, "list_permission_requests", {
      actorId: agent.actorId,
    });
    const openRequests = (
      openRequestsPayload.result as {
        structuredContent: { requests: Array<{ requestId: string }> };
      }
    ).structuredContent.requests;

    expect(openRequests.map((r) => r.requestId)).toContain(pendingContent.requestId);

    const resolvePayload = await callOwner(17, "resolve_permission_request", {
      requestId: pendingContent.requestId,
      approve: true,
      notes: "approved via MCP",
    });
    const resolved = (
      resolvePayload.result as {
        structuredContent: { result: { status: string; grantId: string | null } };
      }
    ).structuredContent.result;

    expect(resolved.status).toBe("approved");
    expect(resolved.grantId).toBeTruthy();

    const approvedPost = await parseJsonRpcPayload(
      await mcpPost(
        mcp.fetch,
        "http://localhost/mcp",
        {
          id: 4,
          method: "tools/call",
          params: {
            name: "post_message",
            arguments: {
              streamId: channelId,
              text: "Now authorized to post!",
              idempotencyKey: "agent-approved-1",
            },
          },
        },
        agentSessionHeaders,
      ),
    );

    expect(
      (approvedPost.result as { structuredContent: { status: string } }).structuredContent.status,
    ).toBe("appended");
  });

  it("supports request-scoped stateless MCP 2026-07-28 mode", async () => {
    const db = await createPgliteDatabase("memory://");
    const service = new MessageLayer(db);
    const orgId = await service.createOrg("StatelessOrg");
    const actorId = await service.createActor(orgId, "human", "Alice");
    const principal: Principal = { actorId, orgId, scopes: ["org:admin"], provider: "test" };

    const mcp = createMessageLayerMcpHandler(service, {
      path: "/custom-mcp",
      requestScoped: true,
      resolvePrincipal: () => principal,
    });

    cleanups.push(async () => {
      await mcp.dispose();
      await service.dispose();
      await db.close?.();
    });

    expect(mcp.path).toBe("/custom-mcp");

    const res = await mcpPost(
      mcp.fetch,
      "http://localhost/custom-mcp",
      {
        id: 1,
        method: "tools/call",
        params: {
          name: "whoami",
          arguments: {},
          _meta: {
            "io.modelcontextprotocol/protocolVersion": "2026-07-28",
            "io.modelcontextprotocol/clientCapabilities": {},
          },
        },
      },
      {
        "mcp-protocol-version": "2026-07-28",
        "mcp-method": "tools/call",
        "mcp-name": "whoami",
      },
    );

    expect(res.status).toBe(200);
    const payload = await parseJsonRpcPayload(res);

    expect(
      (payload.result as { structuredContent: Principal }).structuredContent.actorId,
    ).toBe(actorId);
  });

  it("maps every domain error variant cleanly without leaking internal errors", () => {
    expect(
      mapDomainErrorToMcpToolError(
        PermissionDeniedError.make({
          message: "forbidden",
          capability: "message:append",
          resourceType: "channel",
          resourceId: "ch_1",
        }),
      ),
    ).toMatchObject({
      code: "PERMISSION_DENIED",
      detail: "forbidden",
      capability: "message:append",
      resourceType: "channel",
      resourceId: "ch_1",
    });

    expect(
      mapDomainErrorToMcpToolError(PermissionDeniedError.make({ message: "forbidden" })),
    ).toMatchObject({
      code: "PERMISSION_DENIED",
      detail: "forbidden",
    });

    expect(
      mapDomainErrorToMcpToolError(ResourceNotFoundError.make({ message: "missing" })),
    ).toMatchObject({ code: "NOT_FOUND", detail: "missing" });

    expect(
      mapDomainErrorToMcpToolError(ValidationFailedError.make({ message: "bad input" })),
    ).toMatchObject({ code: "VALIDATION", detail: "bad input" });

    expect(
      mapDomainErrorToMcpToolError(
        DatabaseError.make({ operation: "query", message: "secret pg detail" }),
      ),
    ).toMatchObject({ code: "INTERNAL", detail: "unexpected error" });

    expect(
      mapDomainErrorToMcpToolError(
        StorageError.make({ operation: "put", key: "k", message: "s3 secret" }),
      ),
    ).toMatchObject({ code: "INTERNAL", detail: "unexpected error" });

    expect(
      mapDomainErrorToMcpToolError(
        TransportError.make({ operation: "send", message: "socket detail" }),
      ),
    ).toMatchObject({ code: "INTERNAL", detail: "unexpected error" });
  });

  it("returns INTERNAL without leaking details when the database fails", async () => {
    const db = await createPgliteDatabase("memory://");
    const service = new MessageLayer(db);
    const orgId = await service.createOrg("BrokenDbOrg");
    const actorId = await service.createActor(orgId, "human", "Alice");
    const principal: Principal = { actorId, orgId, scopes: ["org:admin"], provider: "test" };
    const mcp = createMessageLayerMcpHandler(service, {
      requestScoped: true,
      resolvePrincipal: () => principal,
    });

    cleanups.push(async () => {
      await mcp.dispose();
      await service.dispose();
    });

    await db.close?.();

    const failedRes = await mcpPost(
      mcp.fetch,
      "http://localhost/mcp",
      {
        id: 1,
        method: "tools/call",
        params: {
          name: "list_channels",
          arguments: {},
          _meta: {
            "io.modelcontextprotocol/protocolVersion": "2026-07-28",
            "io.modelcontextprotocol/clientCapabilities": {},
          },
        },
      },
      {
        "mcp-protocol-version": "2026-07-28",
        "mcp-method": "tools/call",
        "mcp-name": "list_channels",
      },
    );

    const payload = await parseJsonRpcPayload(failedRes);
    const result = payload.result as {
      isError: boolean;
      content: Array<{ type: string; text: string }>;
    };

    expect(result.isError).toBe(true);
    const errorPayload = JSON.parse(result.content[0]?.text ?? "{}") as {
      code?: string;
      detail?: string;
    };

    expect(errorPayload.code).toBe("INTERNAL");
    expect(errorPayload.detail).toBe("unexpected error");
    expect(result.content[0]?.text).not.toContain("PGlite");
  });

  it("publishes message.appended even when the client cancels mid-commit", async () => {
    const baseDb = await createPgliteDatabase("memory://");
    let releaseCommit: (() => void) | null = null;
    let delayNextCommit = false;
    let commitStartedResolve: (() => void) | null = null;
    const commitStarted = new Promise<void>((resolve) => {
      commitStartedResolve = resolve;
    });

    const wrappedDb: SqlDatabase = {
      query: (sql, params) => baseDb.query(sql, params),
      tx: (fn) => baseDb.tx(fn),
      acquireTxClient: async () => {
        const acquired = await baseDb.acquireTxClient();

        return {
          client: {
            query: async (sql, params) => {
              const result = await acquired.client.query(sql, params);

              if (delayNextCommit && sql.trim().toUpperCase() === "COMMIT") {
                delayNextCommit = false;
                commitStartedResolve?.();
                await new Promise<void>((resolve) => {
                  releaseCommit = resolve;
                });
              }

              return result;
            },
          },
          release: () => acquired.release(),
        };
      },
      close: () => baseDb.close?.() ?? Promise.resolve(),
    };

    const service = new MessageLayer(wrappedDb);
    const orgId = await service.createOrg("CancelTestOrg");
    const actorId = await service.createActor(orgId, "human", "Alice");
    const principal: Principal = {
      actorId,
      orgId,
      scopes: ["org:admin", "channel:create", "message:append"],
      provider: "test",
    };
    const channelId = await service.createChannel(principal, "cancel-chan", "private");

    const publishedEvents: string[] = [];
    const unsubscribe = service.bus.subscribe((event) => {
      publishedEvents.push(event.type);
    });

    const mcp = createMessageLayerMcpHandler(service, {
      resolvePrincipal: () => principal,
    });

    cleanups.push(async () => {
      unsubscribe();
      await mcp.dispose();
      await service.dispose();
      await baseDb.close?.();
    });

    const initRes = await mcpPost(mcp.fetch, "http://localhost/mcp", {
      id: 1,
      method: "initialize",
      params: {
        protocolVersion: "2025-11-25",
        capabilities: {},
        clientInfo: { name: "cancel-client", version: "1.0.0" },
      },
    });
    const sessionHeaders = {
      "mcp-session-id": initRes.headers.get("mcp-session-id") ?? "",
      "mcp-protocol-version": "2025-11-25",
    };

    delayNextCommit = true;
    const postPromise = mcpPost(
      mcp.fetch,
      "http://localhost/mcp",
      {
        id: 42,
        method: "tools/call",
        params: {
          name: "post_message",
          arguments: {
            streamId: channelId,
            text: "Must still publish on cancel",
            idempotencyKey: "cancel-key-1",
          },
        },
      },
      sessionHeaders,
    );

    await commitStarted;

    await mcpPost(
      mcp.fetch,
      "http://localhost/mcp",
      {
        method: "notifications/cancelled",
        params: { requestId: 42, reason: "client cancelled" },
      },
      sessionHeaders,
    );

    releaseCommit?.();
    await postPromise;

    const messages = await service.listMessages(principal, channelId);

    expect(messages).toHaveLength(1);
    expect(publishedEvents).toContain("message.appended");
  });
});
