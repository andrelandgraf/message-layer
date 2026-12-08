import type { DurableStreamsServer } from "@neon/durable-streams";
import {
  Duration,
  Effect,
  Layer,
  ManagedRuntime,
  Option,
  Predicate,
  Schedule,
  Schema,
  Semaphore,
} from "effect";
import type { DomainEvent } from "../../core/types.js";
import { toTransportErrorMessage, truncateErrorBody } from "./errors.js";
import { createProducerRegistry } from "./producer.js";
import type { ProducerContext, ProducerRegistry } from "./producer.js";
import { resolveMirrorActions, toDurableStreamPath } from "./protocol.js";
import type { MirrorAction } from "./protocol.js";

export const INTERNAL_MIRROR_SUBJECT = "__message_layer_internal_mirror__";

const INTERNAL_ORIGIN = "http://message-layer.internal";
const DEFAULT_RETRY_BASE_DELAY_MS = 100;
const DEFAULT_RETRY_MAX_DELAY_MS = 5000;
const DEFAULT_RETRY_WINDOW_MS = 30_000;
const DEFAULT_ATTEMPT_TIMEOUT_MS = 10_000;
const DEFAULT_MAX_PRODUCER_CURSORS = 4096;
const DEFAULT_MAX_PENDING_ACTIONS = 1024;
const DEFAULT_MIRROR_CONCURRENCY = 2;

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
  readonly dispose: () => Promise<void>;
};

type MirrorDependencies = {
  readonly server: Pick<DurableStreamsServer, "fetch">;
  readonly internalRequests: WeakMap<Request, string>;
  readonly basePath: string;
  readonly onFailure: (error: Error) => void;
  readonly maxRetries?: number;
  readonly retryBaseDelayMs?: number;
  readonly retryMaxDelayMs?: number;
  readonly retryWindowMs?: number;
  readonly attemptTimeoutMs?: number;
  readonly maxProducerCursors?: number;
  readonly maxPendingActions?: number;
  readonly maxConcurrency?: number;
  readonly runtimeLayer?: Layer.Layer<never>;
};

type MirrorRequestTarget = {
  readonly streamId: string;
  readonly streamPath: string;
  readonly url: string;
  readonly orgId: string;
};

type MirrorResponseSummary = {
  readonly status: number;
  readonly body: string;
};

type MirrorOperationInput = {
  readonly deps: MirrorDependencies;
  readonly semaphore: Semaphore.Semaphore;
  readonly operation: "append" | "delete";
  readonly target: MirrorRequestTarget;
  readonly event: DomainEvent;
  readonly execute: (signal: AbortSignal) => Promise<MirrorResponseSummary>;
  readonly isSuccessStatus: (status: number) => boolean;
  readonly onSuccess?: () => void;
  readonly onFailure?: () => void;
};

const reportFailure = (deps: MirrorDependencies, message: string, cause?: unknown): void => {
  deps.onFailure(new Error(message, cause === undefined ? undefined : { cause }));
};

const formatUnexpectedStatus = (
  operation: "append" | "delete",
  streamPath: string,
  status: number,
  body: string,
): string => {
  const detail = truncateErrorBody(body);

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
  signal: AbortSignal,
): Promise<MirrorResponseSummary> => {
  const request = createInternalRequest(deps, target.orgId, target.url, {
    method: "DELETE",
    signal,
  });

  const response = await deps.server.fetch(request);

  return response.status === 204 || response.status === 404
    ? { status: response.status, body: "" }
    : { status: response.status, body: await response.text() };
};

type AppendAttempt = {
  readonly deps: MirrorDependencies;
  readonly target: MirrorRequestTarget;
  readonly body: string;
  readonly producer: ProducerContext;
  readonly signal: AbortSignal;
};

const postEventFrame = async (attempt: AppendAttempt): Promise<Response> =>
  attempt.deps.server.fetch(
    createInternalRequest(attempt.deps, attempt.target.orgId, attempt.target.url, {
      method: "POST",
      headers: {
        "content-type": "application/json",
        "producer-id": attempt.producer.producerId,
        "producer-epoch": String(attempt.producer.cursor.epoch),
        "producer-seq": String(attempt.producer.cursor.seq),
      },
      body: attempt.body,
      signal: attempt.signal,
    }),
  );

const appendOnce = async (attempt: AppendAttempt): Promise<MirrorResponseSummary> => {
  let finalResponse = await postEventFrame(attempt);

  if (finalResponse.status === 404) {
    // Advance epoch before PUT so retries cannot collide with a newly created stream if PUT's response is lost.
    attempt.producer.advanceEpoch();

    const created = await attempt.deps.server.fetch(
      createInternalRequest(attempt.deps, attempt.target.orgId, attempt.target.url, {
        method: "PUT",
        headers: { "content-type": "application/json" },
        signal: attempt.signal,
      }),
    );

    finalResponse =
      created.status === 200 || created.status === 201 ? await postEventFrame(attempt) : created;
  }

  return finalResponse.status === 200 || finalResponse.status === 204
    ? { status: finalResponse.status, body: "" }
    : { status: finalResponse.status, body: await finalResponse.text() };
};

const runMirrorOperationEffect = (input: MirrorOperationInput): Effect.Effect<void> =>
  Effect.gen(function* () {
    const attemptTimeoutMs = input.deps.attemptTimeoutMs ?? DEFAULT_ATTEMPT_TIMEOUT_MS;

    // Acquire a pool-concurrency permit per timed attempt so hung or sleeping retries never block healthy streams.
    const response = yield* input.semaphore.withPermits(1)(
      Effect.tryPromise({
        try: async (signal) => input.execute(signal),
        catch: (cause) =>
          RetryableMirrorError.make({
            message: toTransportErrorMessage(cause),
            cause,
          }),
      }).pipe(
        Effect.timeoutOrElse({
          duration: Duration.millis(attemptTimeoutMs),
          orElse: () =>
            Effect.fail(
              RetryableMirrorError.make({
                message: `[neon-durable-streams] ${input.operation} ${input.target.streamPath} timed out after ${attemptTimeoutMs}ms`,
              }),
            ),
        }),
      ),
    );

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
    // Close the span before swallowing the error so permanently dropped events record a failed span.
    Effect.withSpan(`neon_durable_streams.mirror_${input.operation}`, {
      attributes: {
        stream_id: input.target.streamId,
        event_type: input.event.type,
      },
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

type MirrorActionContext = {
  readonly deps: MirrorDependencies;
  readonly producers: ProducerRegistry;
  readonly semaphore: Semaphore.Semaphore;
};

const buildActionEffect = (
  ctx: MirrorActionContext,
  action: MirrorAction,
  event: DomainEvent,
): Effect.Effect<void> => {
  const streamPath = toDurableStreamPath(action.streamId);
  const queueKey = `${event.orgId}:${action.streamId}`;

  const target: MirrorRequestTarget = {
    streamId: action.streamId,
    streamPath,
    url: `${INTERNAL_ORIGIN}${ctx.deps.basePath}/${streamPath}`,
    orgId: event.orgId,
  };

  if (action.kind === "delete") {
    ctx.producers.delete(queueKey);

    return runMirrorOperationEffect({
      deps: ctx.deps,
      semaphore: ctx.semaphore,
      operation: "delete",
      target,
      event,
      execute: async (signal) => deleteOnce(ctx.deps, target, signal),
      isSuccessStatus: (status) => status === 204 || status === 404,
    });
  }

  const body = JSON.stringify(event);
  const producer = ctx.producers.get(queueKey);

  return runMirrorOperationEffect({
    deps: ctx.deps,
    semaphore: ctx.semaphore,
    operation: "append",
    target,
    event,
    execute: async (signal) => appendOnce({ deps: ctx.deps, target, body, producer, signal }),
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
  const runtime = ManagedRuntime.make(deps.runtimeLayer ?? Layer.empty);
  const producers = createProducerRegistry(deps.maxProducerCursors ?? DEFAULT_MAX_PRODUCER_CURSORS);
  const maxPendingActions = deps.maxPendingActions ?? DEFAULT_MAX_PENDING_ACTIONS;
  const semaphore = Semaphore.makeUnsafe(deps.maxConcurrency ?? DEFAULT_MIRROR_CONCURRENCY);
  const actionCtx: MirrorActionContext = { deps, producers, semaphore };
  const streamQueues = new Map<string, Promise<void>>();
  const inFlightMirrors = new Set<Promise<void>>();
  let pendingActions = 0;
  let abandoned = false;

  const enqueueAction = async (action: MirrorAction, event: DomainEvent): Promise<void> => {
    if (abandoned) {
      return;
    }

    if (pendingActions >= maxPendingActions) {
      reportFailure(
        deps,
        `[neon-durable-streams] mirror queue full (${maxPendingActions} pending); dropping ${action.kind} for ${action.streamId}`,
      );

      return;
    }

    pendingActions += 1;
    const queueKey = `${event.orgId}:${action.streamId}`;
    const previous = streamQueues.get(queueKey) ?? Promise.resolve();

    const next = previous.then(async () =>
      runActionSafely(action.streamId, deps, async () => {
        if (abandoned) {
          return;
        }

        await runtime.runPromise(buildActionEffect(actionCtx, action, event));
      }),
    );

    const tracked = next.finally(() => {
      pendingActions -= 1;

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
    dispose: async () => {
      abandoned = true;
      await runtime.dispose();
    },
  };
};
