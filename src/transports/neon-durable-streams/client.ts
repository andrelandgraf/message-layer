import { Effect } from "effect";
import type { DomainEvent } from "../../core/types.js";
import {
  DurableStreamNotFoundError,
  DurableStreamTransportError,
  toTransportErrorMessage,
} from "./errors.js";
import {
  decodeDomainEventFrames,
  isValidStreamId,
  normalizeBasePath,
  toDurableStreamPath,
} from "./protocol.js";

export type DurableStreamReadResult = {
  readonly events: readonly DomainEvent[];
  readonly nextOffset: string | null;
  readonly upToDate: boolean;
};

export type DurableStreamHeadResult = {
  readonly exists: boolean;
  readonly nextOffset: string | null;
  readonly contentType: string | null;
};

export type NeonDurableStreamsClientOptions = {
  readonly baseUrl: string;
  readonly basePath?: string;
  readonly fetch?: (request: Request) => Promise<Response>;
  readonly headers?: Readonly<Record<string, string>>;
};

export type NeonDurableStreamsClient = {
  readonly readEvents: (
    streamId: string,
    options?: { readonly offset?: string },
  ) => Effect.Effect<
    DurableStreamReadResult,
    DurableStreamTransportError | DurableStreamNotFoundError
  >;
  readonly head: (
    streamId: string,
  ) => Effect.Effect<DurableStreamHeadResult, DurableStreamTransportError>;
};

type ClientRuntime = {
  readonly fetchFn: (request: Request) => Promise<Response>;
  readonly baseHeaders: Readonly<Record<string, string>> | undefined;
  readonly streamUrl: (streamId: string, query?: string) => string;
};

type ResponseWithBody = {
  readonly status: number;
  readonly headers: Headers;
  readonly body: string;
};

const stripTrailingSlash = (url: string): string => (url.endsWith("/") ? url.slice(0, -1) : url);

const buildHeaders = (baseHeaders: Readonly<Record<string, string>> | undefined): Headers =>
  new Headers(baseHeaders);

const validateStreamId = (
  operation: string,
  streamId: string,
): Effect.Effect<void, DurableStreamTransportError> =>
  isValidStreamId(streamId)
    ? Effect.void
    : Effect.fail(
        DurableStreamTransportError.make({
          operation,
          message: `invalid durable stream id: "${streamId}"`,
        }),
      );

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
    readonly onNotFound: () => Effect.Effect<A, E>;
    readonly onError: () => Effect.Effect<A, E>;
  },
): Effect.Effect<A, E> => {
  if (status === 200) {
    return handlers.onOk();
  }

  return status === 404 ? handlers.onNotFound() : handlers.onError();
};

const buildReadEvents = (runtime: ClientRuntime) =>
  Effect.fn("NeonDurableStreamsClient.readEvents")(function* (
    streamId: string,
    readOptions?: { readonly offset?: string },
  ) {
    yield* validateStreamId("readEvents", streamId);

    const offset = readOptions?.offset ?? "-1";

    const request = new Request(
      runtime.streamUrl(streamId, `offset=${encodeURIComponent(offset)}`),
      {
        method: "GET",
        headers: buildHeaders(runtime.baseHeaders),
      },
    );

    const response = yield* sendRequest(runtime.fetchFn, "readEvents", request);

    return yield* dispatchStatus<
      DurableStreamReadResult,
      DurableStreamTransportError | DurableStreamNotFoundError
    >(response.status, {
      onOk: () =>
        Effect.gen(function* () {
          const decoded = decodeDomainEventFrames(response.body);

          if (!decoded.ok) {
            return yield* DurableStreamTransportError.make({
              operation: "readEvents",
              status: response.status,
              message: `invalid durable stream payload: ${decoded.message}`,
            });
          }

          return {
            events: decoded.events,
            nextOffset: response.headers.get("stream-next-offset"),
            upToDate: response.headers.get("stream-up-to-date") === "true",
          };
        }),
      onNotFound: () =>
        Effect.fail(
          DurableStreamNotFoundError.make({
            streamId,
            message: response.body.length > 0 ? response.body : `stream "${streamId}" not found`,
          }),
        ),
      onError: () =>
        Effect.fail(
          DurableStreamTransportError.make({
            operation: "readEvents",
            status: response.status,
            message: `readEvents failed (${response.status}): ${response.body}`,
          }),
        ),
    });
  });

const buildHead = (runtime: ClientRuntime) =>
  Effect.fn("NeonDurableStreamsClient.head")(function* (streamId: string) {
    yield* validateStreamId("head", streamId);

    const request = new Request(runtime.streamUrl(streamId), {
      method: "HEAD",
      headers: buildHeaders(runtime.baseHeaders),
    });

    const response = yield* sendRequest(runtime.fetchFn, "head", request);

    return yield* dispatchStatus<DurableStreamHeadResult, DurableStreamTransportError>(
      response.status,
      {
        onOk: () =>
          Effect.succeed({
            exists: true,
            nextOffset: response.headers.get("stream-next-offset"),
            contentType: response.headers.get("content-type"),
          }),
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
      },
    );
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
    readEvents: buildReadEvents(runtime),
    head: buildHead(runtime),
  };
};
