import { randomUUID } from "node:crypto";
import type { DurableStreamsServer } from "@neon/durable-streams";
import { Duration, Effect, Layer, ManagedRuntime, Option, Predicate, Schedule, Schema } from "effect";
import type { DomainEvent } from "../../core/types.js";
import { toTransportErrorMessage } from "./errors.js";
import { resolveMirrorActions, toDurableStreamPath } from "./protocol.js";
import type { MirrorAction } from "./protocol.js";

export const INTERNAL_MIRROR_SUBJECT = "__message_layer_internal_mirror__";

const INTERNAL_ORIGIN = "http://message-layer.internal";
const DEFAULT_MAX_RETRIES = 2;
const DEFAULT_RETRY_BASE_DELAY_MS = 25;
const DEFAULT_MAX_PRODUCER_CURSORS = 4096;

class RetryableMirrorError extends Schema.TaggedError<
  RetryableMirrorError,
  { readonly brand: unique symbol }
>()("RetryableMirrorError", {
  message: Schema.String,
  cause: Schema.optional(Schema.Unknown),
}) {}

class PermanentMirrorError extends Schema.TaggedError<
  PermanentMirrorError,
  { readonly brand: unique symbol }
>()("PermanentMirrorError", {
  message: Schema.String,
}) {}

export type StreamMirrorer = {
  readonly enqueueMirror: (event: DomainEvent) => Promise<void>;
  readonly flush: (deadlineMs?: number) => Promise<boolean>;
  readonly markClosed: () => boolean;
  readonly dispose: () => Promise<void>;
};

type MirrorDependencies = {
  readonly server: DurableStreamsServer;
  readonly internalRequests: WeakMap<Request, string>;
  readonly basePath: string;
  readonly logger?: (message: string) => void;
  readonly reportError?: (error: Error) => void;
  readonly maxRetries?: number;
  readonly retryBaseDelayMs?: number;
  readonly maxProducerCursors?: number;
};

type MirrorRequestTarget = {
  readonly queueKey: string;
  readonly streamPath: string;
  readonly url: string;
  readonly orgId: string;
};

type ProducerCursor = {
  epoch: number;
  seq: number;
};

type ProducerContext = {
  readonly producerId: string;
  readonly cursor: ProducerCursor;
  readonly advanceEpoch: () => void;
};

const reportFailure = (deps: MirrorDependencies, message: string, cause?: unknown): void => {
  if (deps.logger !== undefined) {
    deps.logger(message);
  }

  if (deps.reportError !== undefined) {
    deps.reportError(new Error(message, cause === undefined ? undefined : { cause }));
  }

  if (deps.logger === undefined && deps.reportError === undefined) {
    console.error(message);
  }
};

const createInternalRequest = (
  deps: MirrorDependencies,
  orgId: string,
  url: string,
  init: RequestInit,
): Request => {
  const request = new Request(url, init);

  deps.internalRequests.set(request, orgId);

  return request;
};

const mirrorDeleteStream = async (
  deps: MirrorDependencies,
  target: MirrorRequestTarget,
): Promise<void> => {
  const request = createInternalRequest(deps, target.orgId, target.url, { method: "DELETE" });
  const response = await deps.server.fetch(request);

  if (response.status !== 204 && response.status !== 404) {
    reportFailure(
      deps,
      `[neon-durable-streams] delete ${target.streamPath} returned unexpected status ${response.status}`,
    );
  }
};

const createDurableStream = async (
  deps: MirrorDependencies,
  target: MirrorRequestTarget,
): Promise<Response> => {
  const request = createInternalRequest(deps, target.orgId, target.url, {
    method: "PUT",
    headers: { "content-type": "application/json" },
  });

  return deps.server.fetch(request);
};

const postEventFrame = async (
  deps: MirrorDependencies,
  target: MirrorRequestTarget,
  body: string,
  producer: ProducerContext,
): Promise<Response> => {
  const request = createInternalRequest(deps, target.orgId, target.url, {
    method: "POST",
    headers: {
      "content-type": "application/json",
      "producer-id": producer.producerId,
      "producer-epoch": String(producer.cursor.epoch),
      "producer-seq": String(producer.cursor.seq),
    },
    body,
  });

  return deps.server.fetch(request);
};

const appendOnce = async (
  deps: MirrorDependencies,
  target: MirrorRequestTarget,
  body: string,
  producer: ProducerContext,
): Promise<Response> => {
  const first = await postEventFrame(deps, target, body, producer);

  if (first.status !== 404) {
    return first;
  }

  const created = await createDurableStream(deps, target);

  if (created.status !== 200 && created.status !== 201) {
    return created;
  }

  // Fresh stream has no producer state; start a clean epoch at seq 0 so the first append is accepted.
  producer.advanceEpoch();

  return postEventFrame(deps, target, body, producer);
};

const attemptAppendEffect = (
  deps: MirrorDependencies,
  target: MirrorRequestTarget,
  body: string,
  producer: ProducerContext,
): Effect.Effect<void, RetryableMirrorError | PermanentMirrorError> =>
  Effect.gen(function* () {
    const response = yield* Effect.tryPromise({
      try: async () => appendOnce(deps, target, body, producer),
      catch: (cause) =>
        RetryableMirrorError.make({
          message: toTransportErrorMessage(cause),
          cause,
        }),
    });

    if (response.status === 200 || response.status === 204) {
      producer.cursor.seq += 1;

      return;
    }

    const message = `[neon-durable-streams] append ${target.streamPath} returned unexpected status ${response.status}`;

    if (response.status >= 500) {
      return yield* RetryableMirrorError.make({ message });
    }

    return yield* PermanentMirrorError.make({ message });
  });

const mirrorAppendEffect = (
  deps: MirrorDependencies,
  target: MirrorRequestTarget,
  event: DomainEvent,
  producer: ProducerContext,
): Effect.Effect<void> => {
  const body = JSON.stringify(event);
  const maxRetries = deps.maxRetries ?? DEFAULT_MAX_RETRIES;
  const baseDelayMs = deps.retryBaseDelayMs ?? DEFAULT_RETRY_BASE_DELAY_MS;

  return attemptAppendEffect(deps, target, body, producer).pipe(
    Effect.retry({
      times: maxRetries,
      schedule: Schedule.exponential(Duration.millis(baseDelayMs)),
      while: Predicate.isTagged("RetryableMirrorError"),
    }),
    Effect.catchTags({
      PermanentMirrorError: (err) =>
        Effect.sync(() => {
          producer.advanceEpoch();
          reportFailure(deps, err.message);
        }),
      RetryableMirrorError: (err) =>
        Effect.sync(() => {
          // Outcome of the exhausted attempt is unknown; bump epoch so the next event cannot collide.
          producer.advanceEpoch();
          reportFailure(deps, err.message, err.cause);
        }),
    }),
  );
};

const runActionSafely = async (
  streamId: string,
  deps: MirrorDependencies,
  work: () => Promise<void>,
): Promise<void> => {
  try {
    await work();
  } catch (error) {
    reportFailure(
      deps,
      `[neon-durable-streams] mirror failed for ${streamId}: ${toTransportErrorMessage(error)}`,
      error,
    );
  }
};

const createProducerRegistry = (maxEntries: number) => {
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

const awaitDrain = (
  inFlightMirrors: ReadonlySet<Promise<void>>,
  streamQueues: ReadonlyMap<string, Promise<void>>,
  deadlineMs: number | undefined,
): Effect.Effect<boolean> => {
  const drain = Effect.promise(async () => {
    await Promise.all([...inFlightMirrors, ...streamQueues.values()]);
  });

  if (deadlineMs === undefined) {
    return drain.pipe(Effect.as(true));
  }

  return drain.pipe(
    Effect.timeoutOption(Duration.millis(deadlineMs)),
    Effect.map((result) => Option.isSome(result)),
  );
};

export const createStreamMirrorer = (deps: MirrorDependencies): StreamMirrorer => {
  const runtime = ManagedRuntime.make(Layer.empty);
  const producers = createProducerRegistry(deps.maxProducerCursors ?? DEFAULT_MAX_PRODUCER_CURSORS);
  const streamQueues = new Map<string, Promise<void>>();
  const inFlightMirrors = new Set<Promise<void>>();
  let closed = false;
  let abandoned = false;

  const executeMirrorAction = async (action: MirrorAction, event: DomainEvent): Promise<void> => {
    if (abandoned) {
      return;
    }

    const streamPath = toDurableStreamPath(action.streamId);
    const queueKey = `${event.orgId}:${action.streamId}`;

    const target: MirrorRequestTarget = {
      queueKey,
      streamPath,
      url: `${INTERNAL_ORIGIN}${deps.basePath}/${streamPath}`,
      orgId: event.orgId,
    };

    if (action.kind === "delete") {
      producers.delete(queueKey);
      await mirrorDeleteStream(deps, target);

      return;
    }

    await runtime.runPromise(mirrorAppendEffect(deps, target, event, producers.get(queueKey)));
  };

  const enqueueAction = async (action: MirrorAction, event: DomainEvent): Promise<void> => {
    if (abandoned) {
      return;
    }

    const queueKey = `${event.orgId}:${action.streamId}`;
    const previous = streamQueues.get(queueKey) ?? Promise.resolve();

    const next = previous.then(async () =>
      runActionSafely(action.streamId, deps, async () => executeMirrorAction(action, event)),
    );

    const tracked = next.finally(() => {
      if (streamQueues.get(queueKey) === tracked) {
        streamQueues.delete(queueKey);
      }
    });

    streamQueues.set(queueKey, tracked);

    await tracked;
  };

  const enqueueMirror = async (event: DomainEvent): Promise<void> => {
    const actions = resolveMirrorActions(event);

    // Run multi-stream delete fan-out (e.g. org.deleted) sequentially so it cannot exhaust the shared pg pool.
    const work = runtime.runPromise(
      Effect.forEach(actions, (action) => Effect.promise(async () => enqueueAction(action, event)), {
        concurrency: 1,
        discard: true,
      }),
    );

    inFlightMirrors.add(work);

    try {
      await work;
    } finally {
      inFlightMirrors.delete(work);
    }
  };

  return {
    enqueueMirror,
    flush: async (deadlineMs?: number) => {
      const drained = await runtime.runPromise(
        awaitDrain(inFlightMirrors, streamQueues, deadlineMs),
      );

      if (!drained) {
        abandoned = true;
        reportFailure(
          deps,
          `[neon-durable-streams] mirror flush exceeded ${deadlineMs}ms deadline; abandoning ${streamQueues.size} pending stream(s)`,
        );
      }

      return drained;
    },
    markClosed: () => {
      const alreadyClosed = closed;

      closed = true;

      return alreadyClosed;
    },
    dispose: async () => {
      abandoned = true;
      await runtime.dispose();
    },
  };
};
