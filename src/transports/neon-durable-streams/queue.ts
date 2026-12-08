export type BoundedKeyedQueueOptions = {
  readonly maxTotal: number;
  readonly maxPerKey: number;
  readonly onRejected: (message: string) => void;
};

export type BoundedKeyedQueue = {
  readonly enqueue: (
    key: string,
    label: string,
    run: () => Promise<void>,
  ) => Promise<void>;
  readonly getActivePromises: () => readonly Promise<void>[];
  readonly getPendingKeyCount: () => number;
  readonly abandon: () => void;
};

export const createBoundedKeyedQueue = (
  options: BoundedKeyedQueueOptions,
): BoundedKeyedQueue => {
  const queues = new Map<string, Promise<void>>();
  const perKeyCounts = new Map<string, { count: number }>();
  let totalPending = 0;
  let abandoned = false;

  return {
    enqueue: async (key, label, run) => {
      if (abandoned) {
        return;
      }

      const existing = perKeyCounts.get(key);
      const counter = existing ?? { count: 0 };

      if (counter.count >= options.maxPerKey) {
        options.onRejected(
          `[neon-durable-streams] stream mirror queue full (${options.maxPerKey} pending); dropping ${label}`,
        );

        return;
      }

      if (totalPending >= options.maxTotal) {
        options.onRejected(
          `[neon-durable-streams] mirror queue full (${options.maxTotal} pending); dropping ${label}`,
        );

        return;
      }

      totalPending += 1;

      if (existing === undefined) {
        perKeyCounts.set(key, counter);
      }

      counter.count += 1;
      const previous = queues.get(key) ?? Promise.resolve();

      const next = previous.then(async () => {
        if (!abandoned) {
          await run();
        }

        return undefined;
      });

      const tracked = next.finally(() => {
        totalPending -= 1;
        counter.count -= 1;

        if (counter.count === 0) {
          perKeyCounts.delete(key);
        }

        if (queues.get(key) === tracked) {
          queues.delete(key);
        }
      });

      queues.set(key, tracked);

      await tracked;
    },
    getActivePromises: () => [...queues.values()],
    getPendingKeyCount: () => queues.size,
    abandon: () => {
      abandoned = true;
    },
  };
};
