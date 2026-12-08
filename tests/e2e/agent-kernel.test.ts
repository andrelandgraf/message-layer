import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { createServer } from "node:http";
import type { AddressInfo } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterEach, describe, expect, test } from "vitest";
import {
  AgentKernel,
  MessageLayerApiClient,
  type AgentSessionDriver,
  type AgentSessionHandle,
  type KernelSessionEvent,
  type ToolCallGateEvent,
  type ToolCallGateResult,
} from "../../src/agent-kernel/index.js";
import {
  buildSessionHandle,
  createPiSessionDriver,
  createToolCallExtension,
  mapPiToolCallEvent,
  toKernelSessionEvent,
} from "../../src/agent-kernel/pi-driver.js";
import { defaultServerConfig } from "../../src/config.js";
import { startServer, type RunningServer } from "../../src/server-runtime.js";
import type { Principal } from "../../src/types.js";

const waitFor = async (predicate: () => boolean, timeoutMs = 3000): Promise<void> => {
  const deadline = Date.now() + timeoutMs;

  while (Date.now() < deadline) {
    if (predicate()) {
      return;
    }

    await new Promise((r) => setTimeout(r, 15));
  }

  throw new Error("timed out waiting for condition");
};

const createInProcessDriver = () => {
  const listeners = new Set<(event: KernelSessionEvent) => void>();
  let gate: ((event: ToolCallGateEvent) => Promise<ToolCallGateResult>) | undefined;
  const calls: string[] = [];
  let currentModel: { provider: string; id: string; name: string } | undefined = {
    provider: "anthropic",
    id: "claude-opus-5-5",
    name: "Claude Opus",
  };

  const driver: AgentSessionDriver = {
    async createSession({ onToolCall }): Promise<AgentSessionHandle> {
      gate = onToolCall;

      return {
        sessionId: "sess-inproc-1",
        get model() {
          return currentModel;
        },
        subscribe(fn) {
          listeners.add(fn);

          return () => {
            listeners.delete(fn);
          };
        },
        async prompt(text) {
          calls.push(`prompt:${text}`);
        },
        async steer(text) {
          calls.push(`steer:${text}`);
        },
        async followUp(text) {
          calls.push(`followUp:${text}`);
        },
        async abort() {
          calls.push("abort");
        },
        async setModelById(pattern) {
          calls.push(`setModel:${pattern}`);

          if (pattern === "unknown") {
            return false;
          }

          currentModel = { provider: "openai", id: pattern, name: pattern };

          return true;
        },
        async cycleModel() {
          calls.push("cycleModel");

          return "anthropic/claude-opus-5-5";
        },
        async availableModels() {
          return [{ provider: "anthropic", id: "claude-opus-5-5", name: "Claude Opus" }];
        },
        dispose() {
          calls.push("dispose");
        },
      };
    },
  };

  return {
    driver,
    calls,
    emit: (event: KernelSessionEvent) => {
      for (const fn of listeners) {
        fn(event);
      }
    },
    triggerToolCall: (event: ToolCallGateEvent) => {
      if (!gate) {
        throw new Error("driver not initialized");
      }

      return gate(event);
    },
  };
};

describe("agent-kernel end-to-end", () => {
  let server: RunningServer | undefined;

  afterEach(async () => {
    await server?.close();
    server = undefined;
  });

  test("AgentKernel full lifecycle against real message-layer server (prompt, streaming, tool approval/denial, grants, abort, dispose)", async () => {
    server = await startServer({
      port: 0,
      logger: () => {},
      config: { ...defaultServerConfig({}), port: 0 },
    });

    const orgId = await server.service.createOrg("kernel-org");
    const adminId = await server.service.createActor(orgId, "human", "Admin");
    const agentId = await server.service.createActor(orgId, "agent", "Bot");

    const adminPrincipal: Principal = {
      actorId: adminId,
      orgId,
      scopes: [
        "channel:create",
        "channel:admin",
        "message:append",
        "grant:create",
        "permission:resolve",
      ],
      provider: "test",
    };

    const agentPrincipal: Principal = {
      actorId: agentId,
      orgId,
      scopes: ["message:append", "tool:execute:read_file"],
      provider: "test",
    };

    const channelId = await server.service.createChannel(adminPrincipal, "kernel-ch", "public");

    const harness = createInProcessDriver();
    const kernel = new AgentKernel({
      baseUrl: server.address,
      agentPrincipal,
      adminPrincipal,
      streamId: channelId,
      streamType: "channel",
      sessionDriver: harness.driver,
    });

    // Uninitialized calls fail loudly.
    await expect(kernel.prompt("hi")).rejects.toThrow(/kernel not initialised/);
    await expect(kernel.steer("s")).rejects.toThrow(/kernel not initialised/);
    await expect(kernel.followUp("f")).rejects.toThrow(/kernel not initialised/);
    await expect(kernel.setModel("m")).rejects.toThrow(/kernel not initialised/);
    await expect(kernel.cycleModel()).rejects.toThrow(/kernel not initialised/);
    await expect(kernel.availableModels()).rejects.toThrow(/kernel not initialised/);
    expect(() => kernel.onOutput(() => {})).toThrow(/kernel not initialised/);
    expect(kernel.state.status).toBe("idle");
    expect(kernel.state.sessionId).toBeUndefined();

    // Initialize and exercise session controls.
    await kernel.init();
    expect(kernel.state.sessionId).toBe("sess-inproc-1");
    expect(kernel.state.model?.id).toBe("claude-opus-5-5");

    const outputs: string[] = [];
    const unsubOutput = kernel.onOutput((text) => outputs.push(text));

    await kernel.prompt("hello world");
    await kernel.steer("stay concise");
    await kernel.followUp("also summarize");
    expect(await kernel.setModel("gpt-5")).toBe(true);
    expect(await kernel.setModel("unknown")).toBe(false);
    expect(await kernel.cycleModel()).toBe("anthropic/claude-opus-5-5");
    expect(await kernel.availableModels()).toHaveLength(1);

    // Emit lifecycle + streaming events.
    harness.emit({ type: "agent_start" });
    expect(kernel.state.status).toBe("running");

    harness.emit({ type: "turn_start" });
    harness.emit({
      type: "message_update",
      message: { timestamp: 1001 },
      assistantMessageEvent: { type: "text_delta", delta: "Hello " },
    });
    harness.emit({
      type: "message_update",
      message: { timestamp: 1001 },
      assistantMessageEvent: { type: "text_delta", delta: "human!" },
    });
    harness.emit({
      type: "message_update",
      message: {
        timestamp: 1001,
        content: [
          { type: "text", text: "ignored non-toolCall" },
          { type: "toolCall", toolCallId: "tc-1", toolName: "bash", input: { cmd: "ls" } },
        ],
      },
      assistantMessageEvent: { type: "done" },
    });

    // Message update with no timestamp & no content (empty parts skipped).
    harness.emit({
      type: "message_update",
      message: {},
      assistantMessageEvent: { type: "error" },
    });
    // Non-delta/non-done assistant event is ignored.
    harness.emit({
      type: "message_update",
      message: { timestamp: 1002 },
      assistantMessageEvent: { type: "thinking" },
    });

    // Tool execution end variants: string, array (text + binary), and object.
    harness.emit({
      type: "tool_execution_end",
      toolCallId: "tc-str",
      toolName: "read_file",
      result: "file-contents",
      isError: false,
    });
    harness.emit({
      type: "tool_execution_end",
      toolCallId: "tc-arr",
      toolName: "read_file",
      result: [{ text: "line 1" }, { blob: 123 }],
      isError: false,
    });
    harness.emit({
      type: "tool_execution_end",
      toolCallId: "tc-obj",
      toolName: "bash",
      result: { exitCode: 1 },
      isError: true,
    });

    harness.emit({ type: "turn_end" });
    expect(kernel.state.status).toBe("idle");
    harness.emit({ type: "agent_end" });
    expect(outputs).toEqual(["Hello ", "human!"]);
    unsubOutput();

    // Tool call gate: scoped capability allowed immediately.
    const scopedResult = await harness.triggerToolCall({
      toolName: "read_file",
      toolCallId: "tc-scoped",
      args: { path: "README.md" },
    });
    expect(scopedResult).toBeUndefined();

    // Tool call gate: granted capability allowed immediately via server check.
    await server.service.createGrant(
      adminPrincipal,
      agentId,
      "tool",
      "grep",
      "tool:execute:grep",
    );
    const grantedResult = await harness.triggerToolCall({
      toolName: "grep",
      toolCallId: "tc-grant",
      args: {},
    });
    expect(grantedResult).toBeUndefined();

    // Tool call gate: ungranted tool requires approval -> approve.
    const pendingApprove = harness.triggerToolCall({
      toolName: "bash",
      toolCallId: "tc-approve",
      args: { cmd: "pwd" },
    });
    await waitFor(() => kernel.state.pendingApprovals.length === 1);
    expect(kernel.state.status).toBe("waiting_approval");
    // turn_end while waiting_approval keeps status waiting_approval.
    harness.emit({ type: "turn_end" });
    expect(kernel.state.status).toBe("waiting_approval");

    const req1 = kernel.state.pendingApprovals[0]!.requestId;
    await expect(kernel.approve("nonexistent-req")).rejects.toThrow(/no pending approval/);
    await kernel.approve(req1);
    expect(await pendingApprove).toBeUndefined();
    expect(kernel.state.status).toBe("running");

    // Tool call gate: ungranted tool -> deny.
    const pendingDeny = harness.triggerToolCall({
      toolName: "rm_rf",
      toolCallId: "tc-deny",
      args: { path: "/" },
    });
    await waitFor(() => kernel.state.pendingApprovals.length === 1);
    const req2 = kernel.state.pendingApprovals[0]!.requestId;
    await kernel.deny(req2);
    expect(await pendingDeny).toEqual({
      block: true,
      reason: "Tool 'rm_rf' was denied by user",
    });

    // Abort & dispose with a pending approval resolves it as denied.
    await kernel.abort();
    expect(kernel.state.status).toBe("idle");

    const pendingOnDispose = harness.triggerToolCall({
      toolName: "deploy",
      toolCallId: "tc-dispose",
      args: {},
    });
    await waitFor(() => kernel.state.pendingApprovals.length === 1);
    kernel.dispose();
    expect(kernel.state.status).toBe("disposed");
    expect(await pendingOnDispose).toEqual({
      block: true,
      reason: "Tool 'deploy' was denied by user",
    });

    // Wait briefly for async appendParts to flush and verify messages were persisted.
    await waitFor(() => harness.calls.includes("dispose"));
    const messages = await server.service.listMessages(adminPrincipal, channelId);
    expect(messages.length).toBeGreaterThanOrEqual(6);
  });

  test("MessageLayerApiClient handles non-OK JSON/text/empty errors, decode errors, and hasGrant fallback", async () => {
    const stubServer = createServer((req, res) => {
      if (req.url?.startsWith("/v1/grants/check")) {
        res.writeHead(500, { "content-type": "text/plain" });
        res.end("boom");

        return;
      }

      if (req.url === "/v1/messages") {
        res.writeHead(200, { "content-type": "application/json" });
        res.end(JSON.stringify({ wrong: "shape" }));

        return;
      }

      if (req.url === "/v1/permission-requests") {
        res.writeHead(400, { "content-type": "application/json" });
        res.end("");

        return;
      }

      if (req.url?.includes("/resolve")) {
        res.writeHead(403, { "content-type": "application/json" });
        res.end(JSON.stringify({ error: "forbidden" }));

        return;
      }

      res.writeHead(404);
      res.end("not found");
    });

    await new Promise<void>((resolve) => stubServer.listen(0, "127.0.0.1", resolve));
    const { port } = stubServer.address() as AddressInfo;
    const baseUrl = `http://127.0.0.1:${port}`;

    try {
      const client = new MessageLayerApiClient(baseUrl, {
        actorId: "a1",
        orgId: "o1",
        scopes: [],
        provider: "test",
      });

      // hasGrant swallows HTTP errors and returns false.
      expect(await client.hasGrant("a1", "tool:execute:x")).toBe(false);

      // Invalid response shape throws descriptive schema error.
      await expect(
        client.appendMessage({
          streamId: "ch1",
          streamType: "channel",
          parts: [{ type: "text", payload: { text: "hi" } }],
          idempotencyKey: "k1",
        }),
      ).rejects.toThrow(/Invalid response from \/v1\/messages/);

      // Empty error payload formats as {}.
      await expect(
        client.createPermissionRequest({
          action: "tool:execute:x",
          resourceType: "tool",
          resourceId: "x",
        }),
      ).rejects.toThrow("HTTP 400: {}");

      // postVoid non-OK error with JSON payload.
      await expect(client.resolvePermissionRequest("req-1", true)).rejects.toThrow(
        'HTTP 403: {"error":"forbidden"}',
      );

      // Empty 200 body on decode triggers schema validation failure cleanly.
      const emptyServer = createServer((_req, res) => {
        res.writeHead(200, { "content-type": "application/json" });
        res.end("");
      });
      await new Promise<void>((resolve) => emptyServer.listen(0, "127.0.0.1", resolve));
      const emptyPort = (emptyServer.address() as AddressInfo).port;

      try {
        const emptyClient = new MessageLayerApiClient(`http://127.0.0.1:${emptyPort}`, {
          actorId: "a1",
          orgId: "o1",
          scopes: [],
          provider: "test",
        });

        await expect(
          emptyClient.createPermissionRequest({
            action: "a",
            resourceType: "tool",
            resourceId: "x",
          }),
        ).rejects.toThrow(/Invalid response from \/v1\/permission-requests/);

        // AgentKernel appendParts error path logs and does not reject.
        const errDriver = createInProcessDriver();
        const errKernel = new AgentKernel({
          baseUrl: `http://127.0.0.1:${emptyPort}`,
          agentPrincipal: { actorId: "a1", orgId: "o1", scopes: [], provider: "test" },
          adminPrincipal: { actorId: "a2", orgId: "o1", scopes: [], provider: "test" },
          streamId: "s1",
          streamType: "channel",
          sessionDriver: errDriver.driver,
        });
        await errKernel.init();
        await errKernel.prompt("fails append silently");
        errKernel.dispose();
      } finally {
        await new Promise<void>((resolve) => emptyServer.close(() => resolve()));
      }
    } finally {
      await new Promise<void>((resolve) => stubServer.close(() => resolve()));
    }
  });

  test("createPiSessionDriver creates a real in-memory Pi session, validates models, and handles lifecycle", async () => {
    const piDriver = createPiSessionDriver();

    // Unknown explicit model rejects loudly.
    await expect(
      piDriver.createSession({
        cwd: process.cwd(),
        model: { provider: "nonexistent-provider", id: "nonexistent-model" },
        onToolCall: async () => undefined,
      }),
    ).rejects.toThrow(/Unknown model: nonexistent-provider\/nonexistent-model/);

    // Isolated agent dir with a local custom model so model resolution never depends on host ~/.pi/agent.
    const piAgentDir = await mkdtemp(join(tmpdir(), "ml-pi-agent-"));
    const prevPiAgentDir = process.env.PI_CODING_AGENT_DIR;
    await writeFile(
      join(piAgentDir, "models.json"),
      JSON.stringify({
        providers: {
          "test-local": {
            baseUrl: "http://127.0.0.1:1/v1",
            api: "openai-completions",
            apiKey: "test",
            models: [{ id: "test-model" }],
          },
        },
      }),
    );
    process.env.PI_CODING_AGENT_DIR = piAgentDir;

    try {
      const session = await piDriver.createSession({
        cwd: process.cwd(),
        onToolCall: async () => undefined,
      });

      try {
        expect(typeof session.sessionId).toBe("string");
        expect(session.sessionId.length).toBeGreaterThan(0);

        const unsub = session.subscribe(() => {});
        const models = await session.availableModels();
        expect(Array.isArray(models)).toBe(true);

        expect(await session.setModelById("no-such-provider/no-such-id")).toBe(false);
        expect(await session.setModelById("/missing-provider")).toBe(false);
        expect(await session.setModelById("definitely-not-a-real-model-id-xyz")).toBe(false);

        expect(await session.setModelById("test-local/test-model")).toBe(true);
        expect(session.model).toMatchObject({ provider: "test-local", id: "test-model" });
        expect(await session.setModelById("test-model")).toBe(true);

        const explicitSession = await piDriver.createSession({
          cwd: process.cwd(),
          model: { provider: "test-local", id: "test-model" },
          onToolCall: async () => undefined,
        });
        explicitSession.dispose();

        await session.cycleModel();
        await session.abort();
        unsub();
      } finally {
        session.dispose();
      }
    } finally {
      if (prevPiAgentDir === undefined) {
        delete process.env.PI_CODING_AGENT_DIR;
      } else {
        process.env.PI_CODING_AGENT_DIR = prevPiAgentDir;
      }
      await rm(piAgentDir, { recursive: true, force: true });
    }

    // Default sessionDriver in AgentKernel uses createPiSessionDriver().
    const defaultKernel = new AgentKernel({
      baseUrl: "http://127.0.0.1:1",
      agentPrincipal: { actorId: "a1", orgId: "o1", scopes: [], provider: "test" },
      adminPrincipal: { actorId: "a2", orgId: "o1", scopes: [], provider: "test" },
      streamId: "ch1",
      streamType: "channel",
    });
    await defaultKernel.init();
    defaultKernel.dispose();

    // Verify all Pi AgentSessionEvent mappings and tool call mapping.
    expect(toKernelSessionEvent({ type: "agent_start" } as never)).toEqual({ type: "agent_start" });
    expect(toKernelSessionEvent({ type: "turn_start" } as never)).toEqual({ type: "turn_start" });
    expect(toKernelSessionEvent({ type: "agent_end", messages: [] } as never)).toEqual({
      type: "agent_end",
    });
    expect(toKernelSessionEvent({ type: "turn_end", message: {} as never, toolResults: [] } as never)).toEqual({
      type: "turn_end",
    });
    expect(
      toKernelSessionEvent({
        type: "message_update",
        message: { role: "assistant" } as never,
        assistantMessageEvent: { type: "done" } as never,
      } as never),
    ).toMatchObject({ type: "message_update" });
    expect(
      toKernelSessionEvent({
        type: "tool_execution_end",
        toolCallId: "t1",
        toolName: "bash",
        result: "ok",
        isError: false,
      } as never),
    ).toEqual({
      type: "tool_execution_end",
      toolCallId: "t1",
      toolName: "bash",
      result: "ok",
      isError: false,
    });
    for (const ignored of [
      "auto_retry_end",
      "auto_retry_start",
      "compaction_end",
      "compaction_start",
      "message_end",
      "message_start",
      "queue_update",
      "tool_execution_start",
      "tool_execution_update",
    ]) {
      expect(toKernelSessionEvent({ type: ignored } as never)).toBeNull();
    }

    expect(
      mapPiToolCallEvent({ toolName: "bash", toolCallId: "tc1", input: { cmd: "ls" } }),
    ).toEqual({ toolName: "bash", toolCallId: "tc1", args: { cmd: "ls" } });
    expect(mapPiToolCallEvent({ toolName: "bash", toolCallId: "tc2" })).toEqual({
      toolName: "bash",
      toolCallId: "tc2",
      args: undefined,
    });

    // Exercise buildSessionHandle delegation for prompt/steer/followUp/subscribe/model=undefined/cycleModel=undefined.
    const piMod = await import("@mariozechner/pi-coding-agent");
    const piSessionListeners: Array<(e: unknown) => void> = [];
    const delegatedCalls: string[] = [];
    const fakePiSession = {
      sessionId: "pi-wrap-1",
      model: undefined,
      subscribe(fn: (e: unknown) => void) {
        piSessionListeners.push(fn);

        return () => {};
      },
      async prompt(t: string) {
        delegatedCalls.push(`prompt:${t}`);
      },
      async steer(t: string) {
        delegatedCalls.push(`steer:${t}`);
      },
      async followUp(t: string) {
        delegatedCalls.push(`followUp:${t}`);
      },
      async abort() {
        delegatedCalls.push("abort");
      },
      async setModel() {},
      async cycleModel() {
        return undefined;
      },
      dispose() {
        delegatedCalls.push("dispose");
      },
    };
    const wrapped = buildSessionHandle(piMod, fakePiSession as never);
    expect(wrapped.sessionId).toBe("pi-wrap-1");
    expect(wrapped.model).toBeUndefined();
    const received: KernelSessionEvent[] = [];
    wrapped.subscribe((e) => received.push(e));
    for (const fn of piSessionListeners) {
      fn({ type: "agent_start" });
      fn({ type: "queue_update" });
    }
    expect(received).toEqual([{ type: "agent_start" }]);
    await wrapped.prompt("p");
    await wrapped.steer("s");
    await wrapped.followUp("f");
    expect(await wrapped.cycleModel()).toBeUndefined();
    wrapped.dispose();
    expect(delegatedCalls).toEqual(["prompt:p", "steer:s", "followUp:f", "dispose"]);

    // Exercise cycleModel returning a model and availableModels falling back to m.id when name is missing.
    const fakePiMod = {
      AuthStorage: { create: () => ({}) },
      ModelRegistry: {
        create: () => ({
          getAll: () => [],
          getAvailable: () => [{ provider: "p1", id: "m1", name: undefined }],
        }),
      },
    };
    const wrappedWithModel = buildSessionHandle(fakePiMod as never, {
      ...fakePiSession,
      cycleModel: async () => ({ model: { provider: "p1", id: "m1" } }),
    } as never);
    expect(await wrappedWithModel.cycleModel()).toBe("p1/m1");
    expect(await wrappedWithModel.availableModels()).toEqual([
      { provider: "p1", id: "m1", name: "m1" },
    ]);

    // Exercise createToolCallExtension handler invocation directly.
    let registeredHandler: ((e: { toolName: string; toolCallId: string; input?: unknown }) => Promise<unknown>) | undefined;
    const ext = createToolCallExtension(async (ev) => ({ block: true, reason: ev.toolName }));
    ext({
      on: (_event, handler) => {
        registeredHandler = handler;
      },
    });
    expect(
      await registeredHandler?.({ toolName: "bash", toolCallId: "tc-ext", input: { a: 1 } }),
    ).toEqual({ block: true, reason: "bash" });
  });
});
