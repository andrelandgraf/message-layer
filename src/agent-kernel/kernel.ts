import { randomUUID } from "node:crypto";
import { MessageLayerApiClient, type MessagePart } from "./api-client.js";
import { createPiSessionDriver } from "./pi-driver.js";
import type {
  AgentSessionHandle,
  KernelConfig,
  KernelSessionEvent,
  KernelState,
  KernelStatus,
  PendingApproval,
  ToolCallGateEvent,
  ToolCallGateResult,
} from "./types.js";

function formatToolResultContent(result: unknown): string {
  if (typeof result === "string") return result;
  if (Array.isArray(result)) {
    return result
      .map((item: unknown) =>
        typeof item === "object" && item !== null && "text" in item
          ? String((item as { text: unknown }).text)
          : "[binary]",
      )
      .join("\n");
  }
  return JSON.stringify(result);
}

function extractMessageToolCalls(message: unknown): MessagePart[] {
  const parts: MessagePart[] = [];
  const content =
    typeof message === "object" && message !== null && "content" in message
      ? (message as { content?: unknown[] }).content ?? []
      : [];
  for (const item of content) {
    const block = item as { type?: string; toolCallId?: string; toolName?: string; input?: unknown };
    if (block.type === "toolCall" && block.toolCallId && block.toolName) {
      parts.push({
        type: "tool_call",
        payload: { toolCallId: block.toolCallId, toolName: block.toolName, args: block.input },
      });
    }
  }
  return parts;
}

export class AgentKernel {
  private session: AgentSessionHandle | undefined;
  private readonly client: MessageLayerApiClient;
  private readonly adminClient: MessageLayerApiClient;

  private _status: KernelStatus = "idle";
  private _pendingApprovals: PendingApproval[] = [];
  private _unsubscribe: (() => void) | undefined;
  private readonly _textAccumulator = new Map<string, string>();

  constructor(private readonly config: KernelConfig) {
    this.client = new MessageLayerApiClient(config.baseUrl, config.agentPrincipal);
    this.adminClient = new MessageLayerApiClient(config.baseUrl, config.adminPrincipal);
  }

  get state(): KernelState {
    return {
      status: this._status,
      model: this.session?.model,
      pendingApprovals: [...this._pendingApprovals],
      sessionId: this.session?.sessionId,
    };
  }

  async init(): Promise<void> {
    const driver = this.config.sessionDriver ?? createPiSessionDriver();
    const cwd = this.config.cwd ?? process.cwd();
    const session = await driver.createSession({
      cwd,
      model: this.config.model,
      onToolCall: (event) => this.gateToolCall(event),
    });
    this.session = session;
    this._unsubscribe = session.subscribe((event) => {
      void this.handleSessionEvent(event);
    });
    this._status = "idle";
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

    const approved = await this.waitForApproval(requestId, toolName, toolCallId, args);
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
      case "turn_start":
        this._status = "running";
        break;
      case "agent_end":
      case "turn_end":
        if (this._pendingApprovals.length === 0) {
          this._status = "idle";
        }
        break;
      case "message_update":
        await this.onMessageUpdate(event);
        break;
      case "tool_execution_end":
        await this.onToolExecutionEnd(event);
        break;
    }
  }

  private messageKey(message: unknown): string {
    const timestamp =
      typeof message === "object" && message !== null && "timestamp" in message
        ? (message as { timestamp?: number }).timestamp
        : undefined;
    return String(timestamp ?? randomUUID());
  }

  private async onMessageUpdate(
    event: Extract<KernelSessionEvent, { type: "message_update" }>,
  ): Promise<void> {
    const assistantEvent = event.assistantMessageEvent;
    if (assistantEvent.type === "text_delta" && "delta" in assistantEvent) {
      const key = this.messageKey(event.message);
      this._textAccumulator.set(key, (this._textAccumulator.get(key) ?? "") + assistantEvent.delta);
      return;
    }

    if (assistantEvent.type === "done" || assistantEvent.type === "error") {
      const key = this.messageKey(event.message);
      const accumulatedText = this._textAccumulator.get(key) ?? "";
      this._textAccumulator.delete(key);

      const parts: MessagePart[] = [];
      if (accumulatedText) {
        parts.push({ type: "text", payload: { text: accumulatedText } });
      }
      parts.push(...extractMessageToolCalls(event.message));

      if (parts.length > 0) {
        await this.appendParts(parts, `msg-${key}`);
      }
    }
  }

  private async onToolExecutionEnd(
    event: Extract<KernelSessionEvent, { type: "tool_execution_end" }>,
  ): Promise<void> {
    const content = formatToolResultContent(event.result);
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

  private waitForApproval(
    requestId: string,
    toolName: string,
    toolCallId: string,
    args: unknown,
  ): Promise<boolean> {
    this._status = "waiting_approval";
    return new Promise<boolean>((resolve) => {
      this._pendingApprovals.push({
        requestId,
        toolName,
        toolCallId,
        args,
        requestedAt: new Date().toISOString(),
        resolve,
      });
    });
  }

  private requireSession(): AgentSessionHandle {
    if (!this.session) throw new Error("kernel not initialised; call init() first");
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
    this._status = "idle";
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
    const idx = this._pendingApprovals.findIndex((a) => a.requestId === requestId);
    if (idx === -1) throw new Error(`no pending approval for requestId=${requestId}`);
    const [approval] = this._pendingApprovals.splice(idx, 1);
    await this.adminClient.resolvePermissionRequest(requestId, approved, notes);
    approval?.resolve(approved);
    if (this._pendingApprovals.length === 0 && this._status === "waiting_approval") {
      this._status = "running";
    }
  }

  async setModel(modelIdOrPattern: string): Promise<boolean> {
    return this.requireSession().setModelById(modelIdOrPattern);
  }

  async cycleModel(): Promise<string | undefined> {
    return this.requireSession().cycleModel();
  }

  async availableModels(): Promise<Array<{ provider: string; id: string; name: string }>> {
    return this.requireSession().availableModels();
  }

  onOutput(cb: (text: string) => void): () => void {
    return this.requireSession().subscribe((event) => {
      if (
        event.type === "message_update" &&
        event.assistantMessageEvent.type === "text_delta" &&
        "delta" in event.assistantMessageEvent
      ) {
        cb(event.assistantMessageEvent.delta);
      }
    });
  }

  dispose(): void {
    this._unsubscribe?.();
    this.session?.dispose();
    this._status = "disposed";
    for (const approval of this._pendingApprovals) {
      approval.resolve(false);
    }
    this._pendingApprovals = [];
  }
}
