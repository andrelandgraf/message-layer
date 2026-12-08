import { randomUUID } from "node:crypto";
import type { JsonValue } from "../core/schemas.js";
import type { ServerPlugin } from "../plugins.js";
import { registerMemoryIndexProvider } from "./memory.js";
import type { MemoryIndexEvent } from "./memory.js";
import {
  backfillExisting,
  deleteDocument,
  handleSearchBusEvent,
  upsertDocument,
} from "./search/indexer.js";
import { registerSearchRoutes } from "./search/routes.js";
import {
  SEARCH_SCHEMA,
  deterministicDocId,
  memoryUnitToDoc,
  scoreDoc,
  tokenize,
} from "./search/schemas.js";

export type { SearchEntityType, SearchHit, SearchSuggestion } from "./search/schemas.js";

export type { Principal } from "../types.js";

export const searchPlugin = (_options?: Record<string, JsonValue>): ServerPlugin => {
  let unsubscribeBus: (() => void) | undefined = undefined;
  let unregisterMemory: (() => void) | undefined = undefined;

  return {
    name: "search",
    schemaSql: { name: "search", sql: SEARCH_SCHEMA },

    async setup(ctx) {
      await backfillExisting(ctx);

      unsubscribeBus = ctx.bus.subscribe(async (event) => {
        try {
          await handleSearchBusEvent(ctx, event);
        } catch {
          // Derived index updates must never fail the core event bus.
        }
      });

      unregisterMemory = registerMemoryIndexProvider(async (event: MemoryIndexEvent) => {
        if (event.kind === "delete") {
          await deleteDocument(ctx, event.orgId, "memory", event.memoryId);

          return;
        }

        await upsertDocument(ctx, memoryUnitToDoc(event.unit));
      });
    },

    registerRoutes(ctx) {
      registerSearchRoutes(ctx);
    },

    dispose() {
      unsubscribeBus?.();
      unregisterMemory?.();
    },
  };
};

export const _internals = {
  tokenize,
  scoreDoc,
  deterministicDocId,
  randomId: () => randomUUID().replaceAll("-", ""),
};
