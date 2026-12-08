import { Effect } from "effect";
import type { DomainEvent } from "../../core/types.js";
import {
  DurableStreamAccessDeniedError,
  DurableStreamNotFoundError,
  DurableStreamTransportError,
  InvalidDurableStreamIdError,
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

const runReadEvents = Effect.fn("neon_durable_streams.read_events")(function* (
  runtime: ClientRuntime,
  streamId: string,
  readOptions?: { readonly offset?: string },
) {
  const offset = readOptions?.offset ?? "-1";

  const request = new Request(
    runtime.streamUrl(streamId, `offset=${encodeURIComponent(offset)}`),
    {
      method: "GET",
      headers: buildHeaders(runtime.baseHeaders),
    },
  );

  const response = yield* sendRequest(runtime.fetchFn, "readEvents", request);

  return yield* dispatchStatus<DurableStreamReadResult, DurableStreamReadError>(response.status, {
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
          events: decoded.events,
          nextOffset,
          upToDate: response.headers.get("stream-up-to-date") === "true",
        };
      }),
    onAccessDenied: () =>
      Effect.fail(
        DurableStreamAccessDeniedError.make({
          operation: "readEvents",
          streamId,
          status: response.status,
          message: formatAccessDeniedMessage("readEvents", response.status, response.body),
        }),
      ),
    onNotFound: () => {
      const detail = truncateErrorBody(response.body);

      return Effect.fail(
        DurableStreamNotFoundError.make({
          streamId,
          message: detail.length > 0 ? detail : `stream "${streamId}" not found`,
        }),
      );
    },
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

const runHead = Effect.fn("neon_durable_streams.head")(function* (
  runtime: ClientRuntime,
  streamId: string,
) {
  const request = new Request(runtime.streamUrl(streamId), {
    method: "HEAD",
    headers: buildHeaders(runtime.baseHeaders),
  });

  const response = yield* sendRequest(runtime.fetchFn, "head", request);

  return yield* dispatchStatus<DurableStreamHeadResult, DurableStreamHeadError>(response.status, {
    onOk: () =>
      requireNextOffset("head", response.headers).pipe(
        Effect.map((nextOffset) => ({
          exists: true as const,
          nextOffset,
          contentType: response.headers.get("content-type"),
        })),
      ),
    onAccessDenied: () =>
      Effect.fail(
        DurableStreamAccessDeniedError.make({
          operation: "head",
          streamId,
          status: response.status,
          message: formatAccessDeniedMessage("head", response.status, response.body),
        }),
      ),
    onNotFound: () =>
      Effect.succeed({
        exists: false,
        nextOffset: null,
        contentType: null,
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
