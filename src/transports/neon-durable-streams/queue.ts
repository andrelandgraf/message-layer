export type BoundedKeyedQueueOptions = {
  readonly maxTotal: number;
  readonly maxPerGroup: number;
  readonly maxPerKey: number;
  readonly onRejected: (message: string) => void;
};

export type BoundedKeyedQueue = {
  readonly enqueue: (
    key: string,
    groupKey: string,
    label: string,
    run: () => Promise<void>,
  ) => Promise<void>;
  readonly getActivePromises: () => readonly Promise<void>[];
  readonly getPendingKeyCount: () => number;
  readonly abandon: () => void;
};

const incrementCounter = (
  counters: Map<string, { count: number }>,
  key: string,
): { count: number } => {
  const existing = counters.get(key);
  const counter = existing ?? { count: 0 };

  if (existing === undefined) {
    counters.set(key, counter);
  }

  counter.count += 1;

  return counter;
};

const decrementCounter = (
  counters: Map<string, { count: number }>,
  key: string,
  counter: { count: number },
): void => {
  counter.count -= 1;

  if (counter.count === 0) {
    counters.delete(key);
  }
};

export const createBoundedKeyedQueue = (
  options: BoundedKeyedQueueOptions,
): BoundedKeyedQueue => {
  const queues = new Map<string, Promise<void>>();
  const perKeyCounts = new Map<string, { count: number }>();
  const perGroupCounts = new Map<string, { count: number }>();
  let totalPending = 0;
  let abandoned = false;

  return {
    enqueue: async (key, groupKey, label, run) => {
      if (abandoned) {
        return;
      }

      if ((perKeyCounts.get(key)?.count ?? 0) >= options.maxPerKey) {
        options.onRejected(
          `[neon-durable-streams] stream mirror queue full (${options.maxPerKey} pending); dropping ${label}`,
        );

        return;
      }

      if ((perGroupCounts.get(groupKey)?.count ?? 0) >= options.maxPerGroup) {
        options.onRejected(
          `[neon-durable-streams] org mirror queue full (${options.maxPerGroup} pending); dropping ${label}`,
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
      const keyCounter = incrementCounter(perKeyCounts, key);
      const groupCounter = incrementCounter(perGroupCounts, groupKey);
      const previous = queues.get(key) ?? Promise.resolve();

      const next = previous.then(async () => {
        if (!abandoned) {
          await run();
        }

        return undefined;
      });

      const tracked = next.finally(() => {
        totalPending -= 1;
        decrementCounter(perKeyCounts, key, keyCounter);
        decrementCounter(perGroupCounts, groupKey, groupCounter);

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
