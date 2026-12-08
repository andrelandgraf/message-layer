import type { DomainEvent, EventType } from "./types.js";

export type EventListener = (event: DomainEvent) => void | Promise<void>;

export type EventBusFilter = {
  readonly orgId?: string;
  readonly streamId?: string | null;
  readonly types?: readonly EventType[];
};

export type EventBus = {
  readonly publish: (event: DomainEvent) => void;
  readonly subscribe: (listener: EventListener, filter?: EventBusFilter) => () => void;
};

const matchesFilter = (filter: EventBusFilter | undefined, event: DomainEvent): boolean => {
  if (filter === undefined) {
    return true;
  }

  if (filter.orgId !== undefined && filter.orgId.length > 0 && filter.orgId !== event.orgId) {
    return false;
  }

  if (filter.streamId !== undefined && filter.streamId !== event.streamId) {
    return false;
  }

  if (filter.types !== undefined && !filter.types.includes(event.type)) {
    return false;
  }

  return true;
};

/**
 * In-process pub/sub bus. Listener errors are isolated and logged so a misbehaving
 * subscriber (e.g. a plugin hook) never disrupts domain mutations or other listeners.
 */
export class InProcessEventBus implements EventBus {
  private readonly listeners = new Set<{
    readonly fn: EventListener;
    readonly filter: EventBusFilter | undefined;
  }>();
  private readonly logger: (message: string) => void;

  constructor(logger: (message: string) => void = () => undefined) {
    this.logger = logger;
  }

  private async runAsyncListener(promise: Promise<void>): Promise<void> {
    try {
      await promise;
    } catch (error) {
      const msg = error instanceof Error ? error.message : String(error);

      this.logger(`[event-bus] listener error: ${msg}`);
    }
  }

  publish(event: DomainEvent): void {
    for (const entry of this.listeners) {
      if (!matchesFilter(entry.filter, event)) {
        continue;
      }

      try {
        const out = entry.fn(event);

        if (out instanceof Promise) {
          void this.runAsyncListener(out);
        }
      } catch (error) {
        const msg = error instanceof Error ? error.message : String(error);

        this.logger(`[event-bus] listener error: ${msg}`);
      }
    }
  }

  subscribe(listener: EventListener, filter?: EventBusFilter): () => void {
    const entry = { fn: listener, filter };

    this.listeners.add(entry);

    return () => {
      this.listeners.delete(entry);
    };
  }

  listenerCount(): number {
    return this.listeners.size;
  }
}
