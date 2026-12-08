import type { AgentSessionDriver, AgentSessionHandle, KernelSessionEvent } from "./types.js";

/**
 * Lazy-loaded driver for `@mariozechner/pi-coding-agent` so the core
 * `message-layer` package carries no hard runtime dependency on Pi packages.
 */
export function createPiSessionDriver(): AgentSessionDriver {
  return {
    async createSession({ cwd, model, onToolCall }): Promise<AgentSessionHandle> {
      const piMod = await import("@mariozechner/pi-coding-agent");
      const authStorage = piMod.AuthStorage.create();
      const modelRegistry = piMod.ModelRegistry.create(authStorage);

      const resourceLoader = new piMod.DefaultResourceLoader({
        cwd,
        extensionFactories: [
          (pi) => {
            pi.on("tool_call", async (event) => {
              const args = "args" in event ? (event as { args: unknown }).args : undefined;
              return onToolCall({
                toolName: event.toolName,
                toolCallId: event.toolCallId,
                args,
              });
            });
          },
        ],
      });
      await resourceLoader.reload();

      const resolvedModel = model
        ? modelRegistry.find(model.provider, model.id)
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

      return {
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
            listener(event as unknown as KernelSessionEvent);
          }),
        prompt: (text) => session.prompt(text),
        steer: (text) => session.steer(text),
        followUp: (text) => session.followUp(text),
        abort: () => session.abort(),
        async setModelById(modelIdOrPattern: string): Promise<boolean> {
          const freshAuth = piMod.AuthStorage.create();
          const freshRegistry = piMod.ModelRegistry.create(freshAuth);
          let resolved;
          if (modelIdOrPattern.includes("/")) {
            const [provider, id] = modelIdOrPattern.split("/", 2);
            resolved = provider && id ? freshRegistry.find(provider, id) : undefined;
          } else {
            resolved = freshRegistry
              .getAll()
              .find((m) => m.id === modelIdOrPattern || m.id.includes(modelIdOrPattern));
          }
          if (!resolved) return false;
          await session.setModel(resolved);
          return true;
        },
        async cycleModel(): Promise<string | undefined> {
          const result = await session.cycleModel();
          return result?.model ? `${result.model.provider}/${result.model.id}` : undefined;
        },
        async availableModels(): Promise<Array<{ provider: string; id: string; name: string }>> {
          const freshAuth = piMod.AuthStorage.create();
          const freshRegistry = piMod.ModelRegistry.create(freshAuth);
          const models = await freshRegistry.getAvailable();
          return models.map((m) => ({ provider: m.provider, id: m.id, name: m.name ?? m.id }));
        },
        dispose: () => session.dispose(),
      };
    },
  };
}
