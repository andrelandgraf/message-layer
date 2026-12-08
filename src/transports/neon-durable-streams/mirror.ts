import type { DurableStreamsServer } from "@neon/durable-streams";
import type { DomainEvent } from "../../core/types.js";
import { toTransportErrorMessage } from "./errors.js";
import { resolveMirrorActions, toDurableStreamPath } from "./protocol.js";
import type { MirrorAction } from "./protocol.js";

export const INTERNAL_MIRROR_SUBJECT = "__message_layer_internal_mirror__";

const INTERNAL_ORIGIN = "http://message-layer.internal";

export type StreamMirrorer = {
  readonly enqueueMirror: (event: DomainEvent) => Promise<void>;
  readonly flush: () => Promise<void>;
  readonly markClosed: () => boolean;
};

type MirrorDependencies = {
  readonly server: DurableStreamsServer;
  readonly internalRequests: WeakMap<Request, string>;
  readonly basePath: string;
  readonly logger?: (message: string) => void;
};

type MirrorRequestTarget = {
  readonly cacheKey: string;
  readonly streamPath: string;
  readonly url: string;
  readonly orgId: string;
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
    deps.logger?.(
      `[neon-durable-streams] delete ${target.streamPath} returned unexpected status ${response.status}`,
    );
  }
};

const ensureDurableStream = async (
  deps: MirrorDependencies,
  ensuredStreams: Set<string>,
  target: MirrorRequestTarget,
): Promise<boolean> => {
  if (ensuredStreams.has(target.cacheKey)) {
    return true;
  }

  const request = createInternalRequest(deps, target.orgId, target.url, {
    method: "PUT",
    headers: { "content-type": "application/json" },
  });

  const createResponse = await deps.server.fetch(request);

  if (createResponse.status !== 200 && createResponse.status !== 201) {
    deps.logger?.(
      `[neon-durable-streams] create ${target.streamPath} returned unexpected status ${createResponse.status}`,
    );

    return false;
  }

  ensuredStreams.add(target.cacheKey);

  return true;
};

const postEventFrame = async (
  deps: MirrorDependencies,
  target: MirrorRequestTarget,
  body: string,
): Promise<Response> => {
  const request = createInternalRequest(deps, target.orgId, target.url, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body,
  });

  return deps.server.fetch(request);
};

const mirrorAppendEvent = async (
  deps: MirrorDependencies,
  ensuredStreams: Set<string>,
  target: MirrorRequestTarget,
  event: DomainEvent,
): Promise<void> => {
  const ready = await ensureDurableStream(deps, ensuredStreams, target);

  if (!ready) {
    return;
  }

  const body = JSON.stringify(event);
  let appendResponse = await postEventFrame(deps, target, body);

  if (appendResponse.status === 404) {
    // Stream was removed out-of-band while cached; recreate and retry once so the event is not dropped.
    ensuredStreams.delete(target.cacheKey);

    if (!(await ensureDurableStream(deps, ensuredStreams, target))) {
      return;
    }

    appendResponse = await postEventFrame(deps, target, body);
  }

  if (appendResponse.status !== 200 && appendResponse.status !== 204) {
    ensuredStreams.delete(target.cacheKey);
    deps.logger?.(
      `[neon-durable-streams] append ${target.streamPath} returned unexpected status ${appendResponse.status}`,
    );
  }
};

const runActionSafely = async (
  streamId: string,
  logger: ((message: string) => void) | undefined,
  work: () => Promise<void>,
): Promise<void> => {
  try {
    await work();
  } catch (error) {
    logger?.(
      `[neon-durable-streams] mirror failed for ${streamId}: ${toTransportErrorMessage(error)}`,
    );
  }
};

export const createStreamMirrorer = (deps: MirrorDependencies): StreamMirrorer => {
  const ensuredStreams = new Set<string>();
  const streamQueues = new Map<string, Promise<void>>();
  let closed = false;

  const executeMirrorAction = async (action: MirrorAction, event: DomainEvent): Promise<void> => {
    const streamPath = toDurableStreamPath(action.streamId);

    const target: MirrorRequestTarget = {
      cacheKey: `${event.orgId}:${action.streamId}`,
      streamPath,
      url: `${INTERNAL_ORIGIN}${deps.basePath}/${streamPath}`,
      orgId: event.orgId,
    };

    if (action.kind === "delete") {
      ensuredStreams.delete(target.cacheKey);
      await mirrorDeleteStream(deps, target);

      return;
    }

    await mirrorAppendEvent(deps, ensuredStreams, target, event);
  };

  const enqueueAction = async (action: MirrorAction, event: DomainEvent): Promise<void> => {
    const queueKey = `${event.orgId}:${action.streamId}`;
    const previous = streamQueues.get(queueKey) ?? Promise.resolve();

    const next = previous.then(async () =>
      runActionSafely(action.streamId, deps.logger, async () => executeMirrorAction(action, event)),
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
    if (closed) {
      return;
    }

    const actions = resolveMirrorActions(event);

    if (actions.length === 0) {
      return;
    }

    await Promise.all(actions.map(async (action) => enqueueAction(action, event)));
  };

  return {
    enqueueMirror,
    flush: async () => {
      await Promise.all(streamQueues.values());
    },
    markClosed: () => {
      const alreadyClosed = closed;

      closed = true;

      return alreadyClosed;
    },
  };
};
