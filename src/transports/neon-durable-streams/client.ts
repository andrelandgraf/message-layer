import { Effect } from "effect";
import type { DomainEvent } from "../../core/types.js";
import { DurableStreamTransportError, toTransportErrorMessage } from "./errors.js";
import {
  decodeDomainEventFrames,
  normalizeBasePath,
  toDurableStreamPath,
} from "./protocol.js";

export type DurableStreamProducer = {
  readonly id: string;
  readonly epoch: number;
  readonly seq: number;
};

export type DurableStreamAppendResult = {
  readonly nextOffset: string | null;
  readonly deduplicated: boolean;
};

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
  readonly createStream: (streamId: string) => Effect.Effect<void, DurableStreamTransportError>;
  readonly appendEvent: (
    streamId: string,
    event: DomainEvent,
    producer?: DurableStreamProducer,
  ) => Effect.Effect<DurableStreamAppendResult, DurableStreamTransportError>;
  readonly readEvents: (
    streamId: string,
    options?: { readonly offset?: string },
  ) => Effect.Effect<DurableStreamReadResult, DurableStreamTransportError>;
  readonly head: (
    streamId: string,
  ) => Effect.Effect<DurableStreamHeadResult, DurableStreamTransportError>;
  readonly deleteStream: (streamId: string) => Effect.Effect<boolean, DurableStreamTransportError>;
};

type ClientRuntime = {
  readonly fetchFn: (request: Request) => Promise<Response>;
  readonly baseHeaders: Readonly<Record<string, string>> | undefined;
  readonly streamUrl: (streamId: string, query?: string) => string;
};

const stripTrailingSlash = (url: string): string => (url.endsWith("/") ? url.slice(0, -1) : url);

const buildHeaders = (
  baseHeaders: Readonly<Record<string, string>> | undefined,
  extra?: Readonly<Record<string, string>>,
): Headers => new Headers({ ...baseHeaders, ...extra });

const sendRequest = (
  fetchFn: (request: Request) => Promise<Response>,
  operation: string,
  request: Request,
): Effect.Effect<Response, DurableStreamTransportError> =>
  Effect.tryPromise({
    try: async () => fetchFn(request),
    catch: (cause) =>
      DurableStreamTransportError.make({
        operation,
        message: toTransportErrorMessage(cause),
        cause,
      }),
  });

const readResponseText = (
  operation: string,
  response: Response,
): Effect.Effect<string, DurableStreamTransportError> =>
  Effect.tryPromise({
    try: async () => response.text(),
    catch: (cause) =>
      DurableStreamTransportError.make({
        operation,
        message: toTransportErrorMessage(cause),
        status: response.status,
        cause,
      }),
  });

const buildCreateStream = (runtime: ClientRuntime) =>
  Effect.fn("NeonDurableStreamsClient.createStream")(function* (streamId: string) {
    const request = new Request(runtime.streamUrl(streamId), {
      method: "PUT",
      headers: buildHeaders(runtime.baseHeaders, { "content-type": "application/json" }),
    });

    const response = yield* sendRequest(runtime.fetchFn, "createStream", request);

    if (response.status !== 200 && response.status !== 201) {
      const body = yield* readResponseText("createStream", response);

      return yield* DurableStreamTransportError.make({
        operation: "createStream",
        status: response.status,
        message: `createStream failed (${response.status}): ${body}`,
      });
    }
  });

const buildAppendHeaders = (
  producer?: DurableStreamProducer,
): Readonly<Record<string, string>> =>
  producer === undefined
    ? { "content-type": "application/json" }
    : {
        "content-type": "application/json",
        "producer-id": producer.id,
        "producer-epoch": String(producer.epoch),
        "producer-seq": String(producer.seq),
      };

const buildAppendEvent = (runtime: ClientRuntime) =>
  Effect.fn("NeonDurableStreamsClient.appendEvent")(function* (
    streamId: string,
    event: DomainEvent,
    producer?: DurableStreamProducer,
  ) {
    const request = new Request(runtime.streamUrl(streamId), {
      method: "POST",
      headers: buildHeaders(runtime.baseHeaders, buildAppendHeaders(producer)),
      body: JSON.stringify(event),
    });

    const response = yield* sendRequest(runtime.fetchFn, "appendEvent", request);

    if (response.status !== 200 && response.status !== 204) {
      const body = yield* readResponseText("appendEvent", response);

      return yield* DurableStreamTransportError.make({
        operation: "appendEvent",
        status: response.status,
        message: `appendEvent failed (${response.status}): ${body}`,
      });
    }

    return {
      nextOffset: response.headers.get("stream-next-offset"),
      deduplicated: producer !== undefined && response.status === 204,
    };
  });

const buildReadEvents = (runtime: ClientRuntime) =>
  Effect.fn("NeonDurableStreamsClient.readEvents")(function* (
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

    if (response.status !== 200) {
      const body = yield* readResponseText("readEvents", response);

      return yield* DurableStreamTransportError.make({
        operation: "readEvents",
        status: response.status,
        message: `readEvents failed (${response.status}): ${body}`,
      });
    }

    const body = yield* readResponseText("readEvents", response);
    const decoded = decodeDomainEventFrames(body);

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
  });

const buildHead = (runtime: ClientRuntime) =>
  Effect.fn("NeonDurableStreamsClient.head")(function* (streamId: string) {
    const request = new Request(runtime.streamUrl(streamId), {
      method: "HEAD",
      headers: buildHeaders(runtime.baseHeaders),
    });

    const response = yield* sendRequest(runtime.fetchFn, "head", request);

    if (response.status === 404) {
      return { exists: false, nextOffset: null, contentType: null };
    }

    if (response.status !== 200) {
      return yield* DurableStreamTransportError.make({
        operation: "head",
        status: response.status,
        message: `head failed (${response.status})`,
      });
    }

    return {
      exists: true,
      nextOffset: response.headers.get("stream-next-offset"),
      contentType: response.headers.get("content-type"),
    };
  });

const buildDeleteStream = (runtime: ClientRuntime) =>
  Effect.fn("NeonDurableStreamsClient.deleteStream")(function* (streamId: string) {
    const request = new Request(runtime.streamUrl(streamId), {
      method: "DELETE",
      headers: buildHeaders(runtime.baseHeaders),
    });

    const response = yield* sendRequest(runtime.fetchFn, "deleteStream", request);

    if (response.status === 404) {
      return false;
    }

    if (response.status !== 204) {
      const body = yield* readResponseText("deleteStream", response);

      return yield* DurableStreamTransportError.make({
        operation: "deleteStream",
        status: response.status,
        message: `deleteStream failed (${response.status}): ${body}`,
      });
    }

    return true;
  });

export const createNeonDurableStreamsClient = (
  options: NeonDurableStreamsClientOptions,
): NeonDurableStreamsClient => {
  const baseUrl = stripTrailingSlash(options.baseUrl.trim());

  if (baseUrl.length === 0) {
    throw new Error("neon-durable-streams client requires a non-empty baseUrl");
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
    createStream: buildCreateStream(runtime),
    appendEvent: buildAppendEvent(runtime),
    readEvents: buildReadEvents(runtime),
    head: buildHead(runtime),
    deleteStream: buildDeleteStream(runtime),
  };
};
