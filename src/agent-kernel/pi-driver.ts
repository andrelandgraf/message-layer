import type {
  AgentSession,
  AgentSessionEvent,
  AuthStorage,
  ModelRegistry,
} from "@mariozechner/pi-coding-agent";
import type {
  AgentSessionDriver,
  AgentSessionHandle,
  KernelSessionEvent,
  ToolCallGateEvent,
  ToolCallGateResult,
} from "./types.js";

type PiRegistryFactories = {
  readonly AuthStorage: typeof AuthStorage;
  readonly ModelRegistry: typeof ModelRegistry;
};

export const toKernelSessionEvent = (event: AgentSessionEvent): KernelSessionEvent | null => {
  switch (event.type) {
    case "agent_start":
    case "turn_start":
    case "agent_end":
    case "turn_end": {
      return { type: event.type };
    }

    case "message_update": {
      return {
        type: "message_update",
        message: event.message,
        assistantMessageEvent: event.assistantMessageEvent,
      };
    }

    case "tool_execution_end": {
      return {
        type: "tool_execution_end",
        toolCallId: event.toolCallId,
        toolName: event.toolName,
        result: event.result,
        isError: event.isError,
      };
    }

    case "auto_retry_end":
    case "auto_retry_start":
    case "compaction_end":
    case "compaction_start":
    case "message_end":
    case "message_start":
    case "queue_update":
    case "tool_execution_start":
    case "tool_execution_update": {
      return null;
    }
  }
};

export const buildSessionHandle = (
  piMod: PiRegistryFactories,
  session: AgentSession,
): AgentSessionHandle => ({
  get sessionId() {
    return session.sessionId;
  },
  get model() {
    return session.model
      ? { provider: session.model.provider, id: session.model.id, name: session.model.name }
      : undefined;
  },
  subscribe: (listener) =>
    session.subscribe((event) => {
      const mapped = toKernelSessionEvent(event);

      if (mapped !== null) {
        listener(mapped);
      }
    }),
  prompt: async (text) => session.prompt(text),
  steer: async (text) => session.steer(text),
  followUp: async (text) => session.followUp(text),
  abort: async () => session.abort(),
  async setModelById(modelIdOrPattern: string): Promise<boolean> {
    const freshAuth = piMod.AuthStorage.create();
    const freshRegistry = piMod.ModelRegistry.create(freshAuth);

    const resolved = modelIdOrPattern.includes("/")
      ? (() => {
          const [provider, id] = modelIdOrPattern.split("/", 2);

          return provider && id
            ? freshRegistry.getAll().find((m) => m.provider === provider && m.id === id)
            : undefined;
        })()
      : freshRegistry
          .getAll()
          .find((m) => m.id === modelIdOrPattern || m.id.includes(modelIdOrPattern));

    if (!resolved) {
      return false;
    }

    await session.setModel(resolved);

    return true;
  },
  async cycleModel(): Promise<string | undefined> {
    const result = await session.cycleModel();

    return result?.model ? `${result.model.provider}/${result.model.id}` : undefined;
  },
  async availableModels(): Promise<{ provider: string; id: string; name: string }[]> {
    const freshAuth = piMod.AuthStorage.create();
    const freshRegistry = piMod.ModelRegistry.create(freshAuth);
    const models = freshRegistry.getAvailable();

    return models.map((m) => ({ provider: m.provider, id: m.id, name: m.name ?? m.id }));
  },
  dispose: () => {
    session.dispose();
  },
});

export const mapPiToolCallEvent = (event: {
  readonly toolName: string;
  readonly toolCallId: string;
  readonly input?: unknown;
}): ToolCallGateEvent => ({
  toolName: event.toolName,
  toolCallId: event.toolCallId,
  args: "input" in event ? event.input : undefined,
});

export const createToolCallExtension =
  (onToolCall: Parameters<AgentSessionDriver["createSession"]>[0]["onToolCall"]) =>
  (pi: {
    readonly on: (
      event: "tool_call",
      handler: (event: {
        readonly toolName: string;
        readonly toolCallId: string;
        readonly input?: unknown;
      }) => Promise<ToolCallGateResult>,
    ) => void;
  }): void => {
    pi.on("tool_call", async (event) => onToolCall(mapPiToolCallEvent(event)));
  };

/**
 * Lazy-loaded driver for `@mariozechner/pi-coding-agent` so the core
 * `message-layer` package carries no hard runtime dependency on Pi packages.
 */
export const createPiSessionDriver = (): AgentSessionDriver => ({
  async createSession({ cwd, model, onToolCall }): Promise<AgentSessionHandle> {
    const piMod = await import("@mariozechner/pi-coding-agent");
    const authStorage = piMod.AuthStorage.create();
    const modelRegistry = piMod.ModelRegistry.create(authStorage);

    const resourceLoader = new piMod.DefaultResourceLoader({
      cwd,
      extensionFactories: [createToolCallExtension(onToolCall)],
    });

    await resourceLoader.reload();

    const resolvedModel = model
      ? modelRegistry.getAll().find((m) => m.provider === model.provider && m.id === model.id)
      : undefined;

    if (model && !resolvedModel) {
      throw new Error(`Unknown model: ${model.provider}/${model.id}`);
    }

    const { session } = await piMod.createAgentSession({
      model: resolvedModel,
      tools: piMod.createCodingTools(cwd),
      cwd,
      sessionManager: piMod.SessionManager.inMemory(),
      authStorage,
      modelRegistry,
      resourceLoader,
    });

    return buildSessionHandle(piMod, session);
  },
});
