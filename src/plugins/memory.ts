import type { JsonValue } from "../core/schemas.js";
import type { ServerPlugin } from "../plugins.js";
import {
  applyMessageRedaction,
  applyPromotion,
  ingestMessageAppended,
} from "./memory/indexer.js";
import { registerMemoryRoutes } from "./memory/routes.js";
import {
  MEMORY_SCHEMA,
  chunkIntoCandidates,
  contentHash,
  extractKeywords,
  isFiller,
  normalizeText,
  scoreUnit,
} from "./memory/schemas.js";

export { registerMemoryIndexProvider } from "./memory/schemas.js";

export type {
  MemoryIndexEvent,
  MemoryIndexProvider,
  MemoryUnit,
} from "./memory/schemas.js";

export type { StreamType } from "../types.js";

export const memoryPlugin = (_options?: Record<string, JsonValue>): ServerPlugin => {
  let unsubscribe: (() => void) | undefined = undefined;
  let queue: Promise<void> = Promise.resolve();

  return {
    name: "memory",
    schemaSql: { name: "memory", sql: MEMORY_SCHEMA },

    async setup(ctx) {
      unsubscribe = ctx.bus.subscribe(async (event) => {
        const handleEvent = async (): Promise<void> => {
          if (event.type === "message.appended") {
            await ingestMessageAppended(ctx, event);

            return;
          }

          if (event.type === "memory.promoted") {
            await applyPromotion(ctx, event);

            return;
          }

          if (event.type === "message.redacted") {
            await applyMessageRedaction(ctx, event);
          }
        };

        const next = queue.then(handleEvent);

        // Keep the chain advancing even if a previous handler rejected.
        queue = next.catch(() => undefined);

        await next;
      });
    },

    registerRoutes(ctx) {
      registerMemoryRoutes(ctx);
    },

    dispose() {
      unsubscribe?.();
    },
  };
};

export const _internals = {
  normalizeText,
  chunkIntoCandidates,
  extractKeywords,
  isFiller,
  contentHash,
  scoreUnit,
};
