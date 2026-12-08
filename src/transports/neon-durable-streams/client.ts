import { Effect } from "effect";
import type { DomainEvent } from "../../core/types.js";
import {
  DurableStreamAccessDeniedError,
  DurableStreamNotFoundError,
  DurableStreamTransportError,
  InvalidDurableStreamIdError,
  InvalidDurableStreamOffsetError,
  toTransportErrorMessage,
  truncateErrorBody,
} from "./errors.js";
import {
  decodeDomainEventFrames,
  isValidStreamId,
  normalizeBasePath,
  toDurableStreamPath,
} from "./protocol.js";

export type NeonDurableStreamsClientOptions = {
  readonly baseUrl: string;
  readonly basePath?: string;
  readonly headers?: Record<string, string>;
  readonly fetch?: (request: Request) => Promise<Response>;
};

export type DurableStreamReadResult = {
  readonly events: readonly DomainEvent[];
  readonly nextOffset: string;
  readonly upToDate: boolean;
};

export type DurableStreamHeadResult =
  | {
      readonly exists: true;
      readonly nextOffset: string;
      readonly contentType: string | null;
    }
  | {
      readonly exists: false;
      readonly nextOffset: null;
      readonly contentType: null;
    };

export type DurableStreamReadError =
  | InvalidDurableStreamIdError
  | InvalidDurableStreamOffsetError
  | DurableStreamAccessDeniedError
  | DurableStreamNotFoundError
  | DurableStreamTransportError;

export type DurableStreamHeadError =
  | InvalidDurableStreamIdError
  | DurableStreamAccessDeniedError
  | DurableStreamTransportError;

export type NeonDurableStreamsClient = {
  readonly readEvents: (
    streamId: string,
    options?: { readonly offset?: string },
  ) => Effect.Effect<DurableStreamReadResult, DurableStreamReadError>;
  readonly head: (
    streamId: string,
  ) => Effect.Effect<DurableStreamHeadResult, DurableStreamHeadError>;
};

type ClientRuntime = {
  readonly fetchFn: (request: Request) => Promise<Response>;
  readonly baseHeaders?: Record<string, string>;
  readonly streamUrl: (streamId: string, query?: string) => string;
};

type ResponseWithBody = {
  readonly status: number;
  readonly headers: Headers;
  readonly body: string;
};

type ReadTransportOutcome =
  | { readonly kind: "ok"; readonly result: DurableStreamReadResult }
  | { readonly kind: "invalid_offset"; readonly offset: string; readonly body: string }
  | { readonly kind: "denied"; readonly status: number; readonly body: string }
  | { readonly kind: "not_found"; readonly body: string };

type HeadTransportOutcome =
  | { readonly kind: "ok"; readonly result: DurableStreamHeadResult }
  | { readonly kind: "denied"; readonly status: number; readonly body: string };

const stripTrailingSlash = (value: string): string =>
  value.endsWith("/") ? stripTrailingSlash(value.slice(0, -1)) : value;

const buildHeaders = (baseHeaders?: Record<string, string>): Headers =>
  baseHeaders === undefined ? new Headers() : new Headers(baseHeaders);

// Fetch and body read share one AbortSignal so Effect interruption closes the HTTP socket immediately.
const sendRequest = (
  fetchFn: (request: Request) => Promise<Response>,
  operation: string,
  request: Request,
): Effect.Effect<ResponseWithBody, DurableStreamTransportError> =>
  Effect.suspend(() => {
    let status: number | undefined = undefined;

    return Effect.tryPromise({
      try: async (signal) => {
        const response = await fetchFn(new Request(request, { signal }));

        ({ status } = response);
        const body = await response.text();

        return { status, headers: response.headers, body };
      },
      catch: (cause) =>
        DurableStreamTransportError.make({
          operation,
          status,
          message: toTransportErrorMessage(cause),
          cause,
        }),
    });
  });

const dispatchStatus = <A, E>(
  status: number,
  handlers: {
    readonly onOk: () => Effect.Effect<A, E>;
    readonly onAccessDenied: () => Effect.Effect<A, E>;
    readonly onNotFound: () => Effect.Effect<A, E>;
    readonly onError: () => Effect.Effect<A, E>;
  },
): Effect.Effect<A, E> => {
  if (status === 200) {
    return handlers.onOk();
  }

  if (status === 401 || status === 403) {
    return handlers.onAccessDenied();
  }

  return status === 404 ? handlers.onNotFound() : handlers.onError();
};

const formatAccessDeniedMessage = (operation: string, status: number, body: string): string => {
  const detail = truncateErrorBody(body);

  return detail.length > 0
    ? `${operation} denied (${status}): ${detail}`
    : `${operation} denied (${status})`;
};

const requireNextOffset = (
  operation: string,
  headers: Headers,
): Effect.Effect<string, DurableStreamTransportError> => {
  const nextOffset = headers.get("stream-next-offset")?.trim();

  if (nextOffset === undefined || nextOffset.length === 0) {
    return Effect.fail(
      DurableStreamTransportError.make({
        operation,
        status: 200,
        message: `${operation} missing stream-next-offset header on 200 response`,
      }),
    );
  }

  return Effect.succeed(nextOffset);
};

// Keep 400/401/403/404 as non-error outcomes inside the span so caller mistakes do not fail traces.
const fetchReadOutcome = Effect.fn("neon_durable_streams.read_events")(function* (
  runtime: ClientRuntime,
  streamId: string,
  readOptions?: { readonly offset?: string },
) {
  yield* Effect.annotateCurrentSpan("stream_id", streamId);

  const offset = readOptions?.offset ?? "-1";

  const request = new Request(
    runtime.streamUrl(streamId, `offset=${encodeURIComponent(offset)}`),
    {
      method: "GET",
      headers: buildHeaders(runtime.baseHeaders),
    },
  );

  const response = yield* sendRequest(runtime.fetchFn, "readEvents", request);

  if (response.status === 400) {
    return {
      kind: "invalid_offset" as const,
      offset,
      body: response.body,
    };
  }

  return yield* dispatchStatus<ReadTransportOutcome, DurableStreamTransportError>(response.status, {
    onOk: () =>
      Effect.gen(function* () {
        const nextOffset = yield* requireNextOffset("readEvents", response.headers);
        const decoded = decodeDomainEventFrames(response.body);

        if (!decoded.ok) {
          return yield* DurableStreamTransportError.make({
            operation: "readEvents",
            status: response.status,
            message: `invalid durable stream payload: ${decoded.message}`,
            cause: decoded.failure,
          });
        }

        return {
          kind: "ok" as const,
          result: {
            events: decoded.events,
            nextOffset,
            upToDate: response.headers.get("stream-up-to-date") === "true",
          },
        };
      }),
    onAccessDenied: () =>
      Effect.succeed({
        kind: "denied" as const,
        status: response.status,
        body: response.body,
      }),
    onNotFound: () =>
      Effect.succeed({
        kind: "not_found" as const,
        body: response.body,
      }),
    onError: () =>
      Effect.fail(
        DurableStreamTransportError.make({
          operation: "readEvents",
          status: response.status,
          message: `readEvents failed (${response.status}): ${truncateErrorBody(response.body)}`,
        }),
      ),
  });
});

const runReadEvents = (
  runtime: ClientRuntime,
  streamId: string,
  readOptions?: { readonly offset?: string },
): Effect.Effect<DurableStreamReadResult, DurableStreamReadError> =>
  fetchReadOutcome(runtime, streamId, readOptions).pipe(
    Effect.flatMap((outcome): Effect.Effect<DurableStreamReadResult, DurableStreamReadError> => {
      if (outcome.kind === "ok") {
        return Effect.succeed(outcome.result);
      }

      if (outcome.kind === "invalid_offset") {
        const detail = truncateErrorBody(outcome.body);

        return Effect.fail(
          InvalidDurableStreamOffsetError.make({
            streamId,
            offset: outcome.offset,
            message: detail.length > 0 ? detail : `invalid durable stream offset: "${outcome.offset}"`,
          }),
        );
      }

      if (outcome.kind === "denied") {
        return Effect.fail(
          DurableStreamAccessDeniedError.make({
            operation: "readEvents",
            streamId,
            status: outcome.status,
            message: formatAccessDeniedMessage("readEvents", outcome.status, outcome.body),
          }),
        );
      }

      const detail = truncateErrorBody(outcome.body);

      return Effect.fail(
        DurableStreamNotFoundError.make({
          streamId,
          message: detail.length > 0 ? detail : `stream "${streamId}" not found`,
        }),
      );
    }),
  );

const fetchHeadOutcome = Effect.fn("neon_durable_streams.head")(function* (
  runtime: ClientRuntime,
  streamId: string,
) {
  yield* Effect.annotateCurrentSpan("stream_id", streamId);

  const request = new Request(runtime.streamUrl(streamId), {
    method: "HEAD",
    headers: buildHeaders(runtime.baseHeaders),
  });

  const response = yield* sendRequest(runtime.fetchFn, "head", request);

  return yield* dispatchStatus<HeadTransportOutcome, DurableStreamTransportError>(response.status, {
    onOk: () =>
      requireNextOffset("head", response.headers).pipe(
        Effect.map((nextOffset) => ({
          kind: "ok" as const,
          result: {
            exists: true as const,
            nextOffset,
            contentType: response.headers.get("content-type"),
          },
        })),
      ),
    onAccessDenied: () =>
      Effect.succeed({
        kind: "denied" as const,
        status: response.status,
        body: response.body,
      }),
    onNotFound: () =>
      Effect.succeed({
        kind: "ok" as const,
        result: {
          exists: false as const,
          nextOffset: null,
          contentType: null,
        },
      }),
    onError: () =>
      Effect.fail(
        DurableStreamTransportError.make({
          operation: "head",
          status: response.status,
          message: `head failed (${response.status})`,
        }),
      ),
  });
});

const runHead = (
  runtime: ClientRuntime,
  streamId: string,
): Effect.Effect<DurableStreamHeadResult, DurableStreamHeadError> =>
  fetchHeadOutcome(runtime, streamId).pipe(
    Effect.flatMap((outcome): Effect.Effect<DurableStreamHeadResult, DurableStreamHeadError> => {
      if (outcome.kind === "ok") {
        return Effect.succeed(outcome.result);
      }

      return Effect.fail(
        DurableStreamAccessDeniedError.make({
          operation: "head",
          streamId,
          status: outcome.status,
          message: formatAccessDeniedMessage("head", outcome.status, outcome.body),
        }),
      );
    }),
  );

export const createNeonDurableStreamsClient = (
  options: NeonDurableStreamsClientOptions,
): NeonDurableStreamsClient => {
  const baseUrl = stripTrailingSlash(options.baseUrl.trim());

  if (baseUrl.length === 0 || !URL.canParse(baseUrl)) {
    throw new Error("neon-durable-streams client requires a valid absolute baseUrl");
  }

  const basePath = normalizeBasePath(options.basePath);
  const fetchFn = options.fetch ?? (async (request: Request) => globalThis.fetch(request));

  const runtime: ClientRuntime = {
    fetchFn,
    baseHeaders: options.headers,
    streamUrl: (streamId: string, query?: string): string => {
      const path = toDurableStreamPath(streamId);
      const suffix = query === undefined ? "" : `?${query}`;

      return `${baseUrl}${basePath}/${path}${suffix}`;
    },
  };

  return {
    readEvents: (streamId, readOptions) =>
      isValidStreamId(streamId)
        ? runReadEvents(runtime, streamId, readOptions)
        : Effect.fail(
            InvalidDurableStreamIdError.make({
              operation: "readEvents",
              streamId,
              message: `invalid durable stream id: "${streamId}"`,
            }),
          ),
    head: (streamId) =>
      isValidStreamId(streamId)
        ? runHead(runtime, streamId)
        : Effect.fail(
            InvalidDurableStreamIdError.make({
              operation: "head",
              streamId,
              message: `invalid durable stream id: "${streamId}"`,
            }),
          ),
  };
};
