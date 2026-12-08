import { randomUUID } from "node:crypto";

export type ProducerCursor = {
  epoch: number;
  seq: number;
};

export type ProducerContext = {
  readonly producerId: string;
  readonly cursor: ProducerCursor;
  readonly advanceEpoch: () => void;
};

export type ProducerRegistry = {
  readonly get: (queueKey: string) => ProducerContext;
  readonly delete: (queueKey: string) => void;
};

export const createProducerRegistry = (maxEntries: number): ProducerRegistry => {
  // One stable Producer-Id per mirrorer keeps Postgres producer rows bounded to one per (stream, process).
  const producerId = `ml-mirror-${randomUUID()}`;
  const cursors = new Map<string, ProducerCursor>();
  let nextEpoch = 1;

  return {
    get: (queueKey: string): ProducerContext => {
      let cursor = cursors.get(queueKey);

      if (cursor === undefined) {
        if (cursors.size >= maxEntries) {
          for (const oldestKey of cursors.keys()) {
            cursors.delete(oldestKey);
            break;
          }
        }

        cursor = { epoch: nextEpoch, seq: 0 };
        nextEpoch += 1;
        cursors.set(queueKey, cursor);
      }

      const activeCursor = cursor;

      return {
        producerId,
        cursor: activeCursor,
        advanceEpoch: () => {
          activeCursor.epoch = nextEpoch;
          activeCursor.seq = 0;
          nextEpoch += 1;
        },
      };
    },
    delete: (queueKey: string): void => {
      cursors.delete(queueKey);
    },
  };
};
