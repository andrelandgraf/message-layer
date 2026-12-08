import { randomUUID } from "node:crypto";
import type { DurableStreamsServer } from "@neon/durable-streams";
import { Duration, Effect, Layer, ManagedRuntime, Option, Predicate, Schedule, Schema } from "effect";
import type { DomainEvent } from "../../core/types.js";
import { toTransportErrorMessage } from "./errors.js";
import { resolveMirrorActions, toDurableStreamPath } from "./protocol.js";
import type { MirrorAction } from "./protocol.js";

export const INTERNAL_MIRROR_SUBJECT = "__message_layer_internal_mirror__";

const INTERNAL_ORIGIN = "http://message-layer.internal";
const DEFAULT_RETRY_BASE_DELAY_MS = 100;
const DEFAULT_RETRY_MAX_DELAY_MS = 5000;
const DEFAULT_RETRY_WINDOW_MS = 30_000;
const DEFAULT_MAX_PRODUCER_CURSORS = 4096;
const MAX_ERROR_BODY_LENGTH = 256;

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
  readonly logger: (message: string) => void;
  readonly reportError?: (error: Error) => void;
  readonly maxRetries?: number;
  readonly retryBaseDelayMs?: number;
  readonly retryMaxDelayMs?: number;
  readonly retryWindowMs?: number;
  readonly maxProducerCursors?: number;
};

type MirrorRequestTarget = {
  readonly streamId: string;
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

type MirrorResponseSummary = {
  readonly status: number;
  readonly body: string;
};

const reportFailure = (deps: MirrorDependencies, message: string, cause?: unknown): void => {
  deps.logger(message);

  if (deps.reportError !== undefined) {
    deps.reportError(new Error(message, cause === undefined ? undefined : { cause }));
  }
};

const formatUnexpectedStatus = (
  operation: "append" | "delete",
  streamPath: string,
  status: number,
  body: string,
): string => {
  const trimmed = body.trim();

  const detail =
    trimmed.length <= MAX_ERROR_BODY_LENGTH
      ? trimmed
      : `${trimmed.slice(0, MAX_ERROR_BODY_LENGTH)}...`;

  return detail.length > 0
    ? `[neon-durable-streams] ${operation} ${streamPath} returned unexpected status ${status}: ${detail}`
    : `[neon-durable-streams] ${operation} ${streamPath} returned unexpected status ${status}`;
};

const buildRetrySchedule = (deps: MirrorDependencies) => {
  const baseDelayMs = deps.retryBaseDelayMs ?? DEFAULT_RETRY_BASE_DELAY_MS;
  const maxDelayMs = deps.retryMaxDelayMs ?? DEFAULT_RETRY_MAX_DELAY_MS;
  const maxWindowMs = deps.retryWindowMs ?? DEFAULT_RETRY_WINDOW_MS;

  return Schedule.min([
    Schedule.exponential(Duration.millis(baseDelayMs)),
    Schedule.spaced(Duration.millis(maxDelayMs)),
  ]).pipe(
    Schedule.jittered,
    Schedule.upTo({
      duration: Duration.millis(maxWindowMs),
      times: deps.maxRetries,
    }),
  );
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

const deleteOnce = async (
  deps: MirrorDependencies,
  target: MirrorRequestTarget,
): Promise<MirrorResponseSummary> => {
  const request = createInternalRequest(deps, target.orgId, target.url, { method: "DELETE" });
  const response = await deps.server.fetch(request);

  return response.status === 204 || response.status === 404
    ? { status: response.status, body: "" }
    : { status: response.status, body: await response.text() };
};

const postEventFrame = async (
  deps: MirrorDependencies,
  target: MirrorRequestTarget,
  body: string,
  producer: ProducerContext,
): Promise<Response> =>
  deps.server.fetch(
    createInternalRequest(deps, target.orgId, target.url, {
      method: "POST",
      headers: {
        "content-type": "application/json",
        "producer-id": producer.producerId,
        "producer-epoch": String(producer.cursor.epoch),
        "producer-seq": String(producer.cursor.seq),
      },
      body,
    }),
  );

const appendOnce = async (
  deps: MirrorDependencies,
  target: MirrorRequestTarget,
  body: string,
  producer: ProducerContext,
): Promise<MirrorResponseSummary> => {
  let finalResponse = await postEventFrame(deps, target, body, producer);

  if (finalResponse.status === 404) {
    const created = await deps.server.fetch(
      createInternalRequest(deps, target.orgId, target.url, {
        method: "PUT",
        headers: { "content-type": "application/json" },
      }),
    );

    if (created.status === 200 || created.status === 201) {
      // Fresh stream has no producer state; start a clean epoch at seq 0 so the first append is accepted.
      producer.advanceEpoch();
      finalResponse = await postEventFrame(deps, target, body, producer);
    } else {
      finalResponse = created;
    }
  }

  return finalResponse.status === 200 || finalResponse.status === 204
    ? { status: finalResponse.status, body: "" }
    : { status: finalResponse.status, body: await finalResponse.text() };
};

type MirrorOperationInput = {
  readonly deps: MirrorDependencies;
  readonly operation: "append" | "delete";
  readonly target: MirrorRequestTarget;
  readonly event: DomainEvent;
  readonly execute: () => Promise<MirrorResponseSummary>;
  readonly isSuccessStatus: (status: number) => boolean;
  readonly onSuccess?: () => void;
  readonly onFailure?: () => void;
};

const runMirrorOperationEffect = (input: MirrorOperationInput): Effect.Effect<void> =>
  Effect.gen(function* () {
    const response = yield* Effect.tryPromise({
      try: input.execute,
      catch: (cause) =>
        RetryableMirrorError.make({
          message: toTransportErrorMessage(cause),
          cause,
        }),
    });

    if (input.isSuccessStatus(response.status)) {
      input.onSuccess?.();

      return;
    }

    const message = formatUnexpectedStatus(
      input.operation,
      input.target.streamPath,
      response.status,
      response.body,
    );

    if (response.status >= 500) {
      return yield* RetryableMirrorError.make({ message });
    }

    return yield* PermanentMirrorError.make({ message });
  }).pipe(
    Effect.retry({
      schedule: buildRetrySchedule(input.deps),
      while: Predicate.isTagged("RetryableMirrorError"),
    }),
    Effect.catchTags({
      PermanentMirrorError: (err) =>
        Effect.sync(() => {
          input.onFailure?.();
          reportFailure(input.deps, err.message);
        }),
      RetryableMirrorError: (err) =>
        Effect.sync(() => {
          input.onFailure?.();
          reportFailure(input.deps, err.message, err.cause);
        }),
    }),
    Effect.withSpan(`neon_durable_streams.mirror_${input.operation}`, {
      attributes: {
        stream_id: input.target.streamId,
        event_type: input.event.type,
      },
    }),
  );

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

const buildActionEffect = (
  deps: MirrorDependencies,
  producers: ReturnType<typeof createProducerRegistry>,
  action: MirrorAction,
  event: DomainEvent,
): Effect.Effect<void> => {
  const streamPath = toDurableStreamPath(action.streamId);
  const queueKey = `${event.orgId}:${action.streamId}`;

  const target: MirrorRequestTarget = {
    streamId: action.streamId,
    streamPath,
    url: `${INTERNAL_ORIGIN}${deps.basePath}/${streamPath}`,
    orgId: event.orgId,
  };

  if (action.kind === "delete") {
    producers.delete(queueKey);

    return runMirrorOperationEffect({
      deps,
      operation: "delete",
      target,
      event,
      execute: async () => deleteOnce(deps, target),
      isSuccessStatus: (status) => status === 204 || status === 404,
    });
  }

  const body = JSON.stringify(event);
  const producer = producers.get(queueKey);

  return runMirrorOperationEffect({
    deps,
    operation: "append",
    target,
    event,
    execute: async () => appendOnce(deps, target, body, producer),
    isSuccessStatus: (status) => status === 200 || status === 204,
    onSuccess: () => {
      producer.cursor.seq += 1;
    },
    onFailure: () => {
      // Outcome of the failed/exhausted attempt is unknown; bump epoch so the next event cannot collide.
      producer.advanceEpoch();
    },
  });
};

export const createStreamMirrorer = (deps: MirrorDependencies): StreamMirrorer => {
  const runtime = ManagedRuntime.make(Layer.empty);
  const producers = createProducerRegistry(deps.maxProducerCursors ?? DEFAULT_MAX_PRODUCER_CURSORS);
  const streamQueues = new Map<string, Promise<void>>();
  const inFlightMirrors = new Set<Promise<void>>();
  let closed = false;
  let abandoned = false;

  const enqueueAction = async (action: MirrorAction, event: DomainEvent): Promise<void> => {
    if (abandoned) {
      return;
    }

    const queueKey = `${event.orgId}:${action.streamId}`;
    const previous = streamQueues.get(queueKey) ?? Promise.resolve();

    const next = previous.then(async () =>
      runActionSafely(action.streamId, deps, async () => {
        if (abandoned) {
          return;
        }

        await runtime.runPromise(buildActionEffect(deps, producers, action, event));
      }),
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
    const work = actions.reduce<Promise<void>>(
      async (previous, action) => {
        await previous;
        await enqueueAction(action, event);
      },
      Promise.resolve(),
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
