export interface KernelModelInfo {
  readonly provider: string;
  readonly id: string;
  readonly name?: string;
}

export interface KernelPrincipal {
  actorId: string;
  orgId: string;
  scopes: string[];
  provider: string;
}

export interface ToolCallGateEvent {
  readonly toolName: string;
  readonly toolCallId: string;
  readonly args: unknown;
}

export type ToolCallGateResult = { readonly block: true; readonly reason: string } | undefined;

export type KernelSessionEvent =
  | { readonly type: "agent_start" | "turn_start" | "agent_end" | "turn_end" }
  | {
      readonly type: "message_update";
      readonly message: unknown;
      readonly assistantMessageEvent:
        | { readonly type: "text_delta"; readonly delta: string }
        | { readonly type: "done" | "error" }
        | { readonly type: string };
    }
  | {
      readonly type: "tool_execution_end";
      readonly toolCallId: string;
      readonly toolName: string;
      readonly result: unknown;
      readonly isError: boolean;
    };

export interface AgentSessionHandle {
  readonly sessionId: string | undefined;
  readonly model: KernelModelInfo | undefined;
  subscribe(listener: (event: KernelSessionEvent) => void): () => void;
  prompt(text: string): Promise<void>;
  steer(text: string): Promise<void>;
  followUp(text: string): Promise<void>;
  abort(): Promise<void>;
  setModelById(modelIdOrPattern: string): Promise<boolean>;
  cycleModel(): Promise<string | undefined>;
  availableModels(): Promise<Array<{ provider: string; id: string; name: string }>>;
  dispose(): void;
}

export interface AgentSessionDriver {
  createSession(options: {
    readonly cwd: string;
    readonly model?: KernelModelInfo;
    readonly onToolCall: (event: ToolCallGateEvent) => Promise<ToolCallGateResult>;
  }): Promise<AgentSessionHandle>;
}

export interface KernelConfig {
  /** Base URL of the message-layer HTTP server */
  baseUrl: string;
  /** Principal for the agent actor */
  agentPrincipal: KernelPrincipal;
  /** Principal with grant:create scope used to resolve permission requests */
  adminPrincipal: KernelPrincipal;
  /** The message-layer stream (channel or thread) the agent writes into */
  streamId: string;
  streamType: "channel" | "thread";
  /** Model to start with; undefined lets the driver pick from available models */
  model?: KernelModelInfo;
  /** Working directory for coding tools (defaults to process.cwd()) */
  cwd?: string;
  /** Optional custom session driver (defaults to lazy-loaded `@mariozechner/pi-coding-agent`) */
  sessionDriver?: AgentSessionDriver;
}

export interface PendingApproval {
  requestId: string;
  toolName: string;
  toolCallId: string;
  args: unknown;
  requestedAt: string;
  /** Resolve/reject the suspended tool execution */
  resolve: (approved: boolean) => void;
}

export type KernelStatus = "idle" | "running" | "waiting_approval" | "disposed";

export interface KernelState {
  status: KernelStatus;
  model: KernelModelInfo | undefined;
  pendingApprovals: PendingApproval[];
  sessionId: string | undefined;
}
