export type KernelModelInfo = {
  readonly provider: string;
  readonly id: string;
  readonly name?: string;
};

export type KernelPrincipal = {
  readonly actorId: string;
  readonly orgId: string;
  readonly scopes: readonly string[];
  readonly provider: string;
};

export type ToolCallGateEvent = {
  readonly toolName: string;
  readonly toolCallId: string;
  readonly args: unknown;
};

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

export type AvailableModelInfo = {
  readonly provider: string;
  readonly id: string;
  readonly name: string;
};

export type AgentSessionHandle = {
  readonly sessionId: string | undefined;
  readonly model: KernelModelInfo | undefined;
  readonly subscribe: (listener: (event: KernelSessionEvent) => void) => () => void;
  readonly prompt: (text: string) => Promise<void>;
  readonly steer: (text: string) => Promise<void>;
  readonly followUp: (text: string) => Promise<void>;
  readonly abort: () => Promise<void>;
  readonly setModelById: (modelIdOrPattern: string) => Promise<boolean>;
  readonly cycleModel: () => Promise<string | undefined>;
  readonly availableModels: () => Promise<AvailableModelInfo[]>;
  readonly dispose: () => void;
};

export type AgentSessionDriver = {
  readonly createSession: (options: {
    readonly cwd: string;
    readonly model?: KernelModelInfo;
    readonly onToolCall: (event: ToolCallGateEvent) => Promise<ToolCallGateResult>;
  }) => Promise<AgentSessionHandle>;
};

export type KernelConfig = {
  readonly baseUrl: string;
  readonly agentPrincipal: KernelPrincipal;
  /** Admin principal used to approve tool-call requests (must hold `grant:create`). */
  readonly adminPrincipal: KernelPrincipal;
  readonly streamId: string;
  readonly streamType: "channel" | "thread";
  readonly model?: KernelModelInfo;
  readonly cwd?: string;
  readonly sessionDriver?: AgentSessionDriver;
};

export type PendingApproval = {
  readonly requestId: string;
  readonly toolName: string;
  readonly toolCallId: string;
  readonly args: unknown;
  readonly requestedAt: string;
  readonly resolve: (approved: boolean) => void;
};

export type KernelStatus = "idle" | "running" | "waiting_approval" | "disposed";

export type KernelState = {
  readonly status: KernelStatus;
  readonly model: KernelModelInfo | undefined;
  readonly pendingApprovals: PendingApproval[];
  readonly sessionId: string | undefined;
};
