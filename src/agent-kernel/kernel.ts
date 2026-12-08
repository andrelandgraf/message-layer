import { randomUUID } from "node:crypto";
import { Predicate, Result, Schema } from "effect";
import { MessageLayerApiClient } from "./api-client.js";
import type { MessagePart } from "./api-client.js";
import { createPiSessionDriver } from "./pi-driver.js";
import type {
  AgentSessionHandle,
  AvailableModelInfo,
  KernelConfig,
  KernelSessionEvent,
  KernelState,
  KernelStatus,
  PendingApproval,
  ToolCallGateEvent,
  ToolCallGateResult,
} from "./types.js";

const ToolCallBlockSchema = Schema.Struct({
  type: Schema.Literal("toolCall"),
  toolCallId: Schema.NonEmptyString,
  toolName: Schema.NonEmptyString,
  input: Schema.optional(Schema.Unknown),
});

const AssistantMessageSchema = Schema.Struct({
  timestamp: Schema.optional(Schema.Finite),
  content: Schema.Array(Schema.Unknown).pipe(Schema.optional),
});

type MessageUpdateEvent = Extract<KernelSessionEvent, { type: "message_update" }>;

type ToolExecutionEndEvent = Extract<KernelSessionEvent, { type: "tool_execution_end" }>;

const formatToolResultContent = (event: ToolExecutionEndEvent): string => {
  const { result } = event;

  if (Predicate.isString(result)) {
    return result;
  }

  if (Array.isArray(result)) {
    return result
      .map((item) => (Predicate.isObject(item) && "text" in item ? String(item.text) : "[binary]"))
      .join("\n");
  }

  return JSON.stringify(result);
};

const extractMessageToolCalls = (event: MessageUpdateEvent): MessagePart[] => {
  const decodedMsg = Schema.decodeUnknownResult(AssistantMessageSchema)(event.message);

  if (Result.isFailure(decodedMsg) || decodedMsg.success.content === undefined) {
    return [];
  }

  return decodedMsg.success.content.flatMap((item): MessagePart[] => {
    const block = Schema.decodeUnknownResult(ToolCallBlockSchema)(item);

    if (Result.isFailure(block)) {
      return [];
    }

    return [
      {
        type: "tool_call",
        payload: {
          toolCallId: block.success.toolCallId,
          toolName: block.success.toolName,
          args: block.success.input,
        },
      },
    ];
  });
};

const MessageTimestampSchema = Schema.Struct({
  timestamp: Schema.Finite,
});

const extractMessageKey = (event: MessageUpdateEvent): string => {
  const decoded = Schema.decodeUnknownResult(MessageTimestampSchema)(event.message);
  const timestamp = Result.isSuccess(decoded) ? decoded.success.timestamp : undefined;

  return String(timestamp ?? randomUUID());
};

export class AgentKernel {
  private readonly config: KernelConfig;
  private session: AgentSessionHandle | undefined;
  private readonly client: MessageLayerApiClient;
  private readonly adminClient: MessageLayerApiClient;

  private currentStatus: KernelStatus = "idle";
  private pendingApprovalsList: PendingApproval[] = [];
  private unsubscribeSession: (() => void) | undefined;
  private readonly textAccumulator = new Map<string, string>();

  constructor(config: KernelConfig) {
    this.config = config;
    this.client = new MessageLayerApiClient(config.baseUrl, config.agentPrincipal);
    this.adminClient = new MessageLayerApiClient(config.baseUrl, config.adminPrincipal);
  }

  get state(): KernelState {
    return {
      status: this.currentStatus,
      model: this.session?.model,
      pendingApprovals: [...this.pendingApprovalsList],
      sessionId: this.session?.sessionId,
    };
  }

  async init(): Promise<void> {
    const driver = this.config.sessionDriver ?? createPiSessionDriver();
    const cwd = this.config.cwd ?? process.cwd();

    const session = await driver.createSession({
      cwd,
      model: this.config.model,
      onToolCall: async (event) => this.gateToolCall(event),
    });

    this.session = session;
    this.unsubscribeSession = session.subscribe((event) => {
      void this.handleSessionEvent(event);
    });
    this.currentStatus = "idle";
  }

  private async gateToolCall(event: ToolCallGateEvent): Promise<ToolCallGateResult> {
    const { toolName, toolCallId, args } = event;
    const capability = `tool:execute:${toolName}`;

    if (await this.checkToolGrant(capability)) {
      return undefined;
    }

    const requestId = await this.requestToolPermission(toolName);

    await this.appendParts(
      [{ type: "approval_request", payload: { requestId, toolName, toolCallId, args } }],
      `approval-req-${requestId}`,
    );

    const approved = await this.waitForApproval(requestId, event);

    await this.appendParts(
      [{ type: "approval_response", payload: { requestId, approved } }],
      `approval-resp-${requestId}`,
    );

    if (!approved) {
      return { block: true, reason: `Tool '${toolName}' was denied by user` };
    }

    return undefined;
  }

  private async handleSessionEvent(event: KernelSessionEvent): Promise<void> {
    switch (event.type) {
      case "agent_start":
      case "turn_start": {
        this.currentStatus = "running";
        break;
      }

      case "agent_end":
      case "turn_end": {
        if (this.pendingApprovalsList.length === 0) {
          this.currentStatus = "idle";
        }

        break;
      }

      case "message_update": {
        await this.onMessageUpdate(event);
        break;
      }

      case "tool_execution_end": {
        await this.onToolExecutionEnd(event);
        break;
      }
    }
  }

  private async onMessageUpdate(event: MessageUpdateEvent): Promise<void> {
    const assistantEvent = event.assistantMessageEvent;

    if (assistantEvent.type === "text_delta" && "delta" in assistantEvent) {
      const key = extractMessageKey(event);

      this.textAccumulator.set(key, (this.textAccumulator.get(key) ?? "") + assistantEvent.delta);

      return;
    }

    if (assistantEvent.type === "done" || assistantEvent.type === "error") {
      const key = extractMessageKey(event);
      const accumulatedText = this.textAccumulator.get(key) ?? "";

      this.textAccumulator.delete(key);

      const textParts: MessagePart[] =
        accumulatedText.length > 0 ? [{ type: "text", payload: { text: accumulatedText } }] : [];

      const parts: MessagePart[] = [...textParts, ...extractMessageToolCalls(event)];

      if (parts.length > 0) {
        await this.appendParts(parts, `msg-${key}`);
      }
    }
  }

  private async onToolExecutionEnd(event: ToolExecutionEndEvent): Promise<void> {
    const content = formatToolResultContent(event);

    await this.appendParts(
      [
        {
          type: "tool_result",
          payload: {
            toolCallId: event.toolCallId,
            toolName: event.toolName,
            content,
            isError: event.isError,
          },
        },
      ],
      `tool-result-${event.toolCallId}`,
    );
  }

  private async appendParts(parts: MessagePart[], idempotencyKeySuffix: string): Promise<void> {
    try {
      await this.client.appendMessage({
        streamId: this.config.streamId,
        streamType: this.config.streamType,
        parts,
        idempotencyKey: `kernel-${this.config.agentPrincipal.actorId}-${idempotencyKeySuffix}`,
      });
    } catch (error) {
      console.error("[AgentKernel] appendParts error:", error);
    }
  }

  private async checkToolGrant(capability: string): Promise<boolean> {
    if (this.config.agentPrincipal.scopes.includes(capability)) {
      return true;
    }

    return this.adminClient.hasGrant(this.config.agentPrincipal.actorId, capability);
  }

  private async requestToolPermission(toolName: string): Promise<string> {
    const result = await this.client.createPermissionRequest({
      action: `tool:execute:${toolName}`,
      resourceType: "tool",
      resourceId: toolName,
    });

    return result.requestId;
  }

  private async waitForApproval(requestId: string, event: ToolCallGateEvent): Promise<boolean> {
    this.currentStatus = "waiting_approval";

    const { promise, resolve } = Promise.withResolvers<boolean>();

    this.pendingApprovalsList.push({
      requestId,
      toolName: event.toolName,
      toolCallId: event.toolCallId,
      args: event.args,
      requestedAt: new Date().toISOString(),
      resolve,
    });

    return promise;
  }

  private requireSession(): AgentSessionHandle {
    if (this.session === undefined) {
      throw new Error("kernel not initialised; call init() first");
    }

    return this.session;
  }

  async prompt(text: string): Promise<void> {
    const session = this.requireSession();

    await this.appendParts([{ type: "text", payload: { text } }], `human-${Date.now()}`);
    await session.prompt(text);
  }

  async steer(text: string): Promise<void> {
    await this.requireSession().steer(text);
  }

  async followUp(text: string): Promise<void> {
    await this.requireSession().followUp(text);
  }

  async abort(): Promise<void> {
    await this.session?.abort();
    this.currentStatus = "idle";
  }

  async approve(requestId: string, notes = ""): Promise<void> {
    await this.resolvePendingApproval(requestId, true, notes);
  }

  async deny(requestId: string, notes = "denied by user"): Promise<void> {
    await this.resolvePendingApproval(requestId, false, notes);
  }

  private async resolvePendingApproval(
    requestId: string,
    approved: boolean,
    notes: string,
  ): Promise<void> {
    const idx = this.pendingApprovalsList.findIndex((a) => a.requestId === requestId);

    if (idx === -1) {
      throw new Error(`no pending approval for requestId=${requestId}`);
    }

    const [approval] = this.pendingApprovalsList.splice(idx, 1);

    await this.adminClient.resolvePermissionRequest(requestId, approved, notes);
    approval?.resolve(approved);

    if (this.pendingApprovalsList.length === 0 && this.currentStatus === "waiting_approval") {
      this.currentStatus = "running";
    }
  }

  async setModel(modelIdOrPattern: string): Promise<boolean> {
    return this.requireSession().setModelById(modelIdOrPattern);
  }

  async cycleModel(): Promise<string | undefined> {
    return this.requireSession().cycleModel();
  }

  async availableModels(): Promise<AvailableModelInfo[]> {
    return this.requireSession().availableModels();
  }

  onOutput(listener: (text: string) => void): () => void {
    return this.requireSession().subscribe((event) => {
      if (
        event.type === "message_update" &&
        event.assistantMessageEvent.type === "text_delta" &&
        "delta" in event.assistantMessageEvent
      ) {
        listener(event.assistantMessageEvent.delta);
      }
    });
  }

  dispose(): void {
    this.unsubscribeSession?.();
    this.session?.dispose();
    this.currentStatus = "disposed";

    for (const approval of this.pendingApprovalsList) {
      approval.resolve(false);
    }

    this.pendingApprovalsList = [];
  }
}
