import { Result, Schema } from "effect";
import { JsonRecordSchema, formatSchemaError } from "../../core/schemas.js";
import type { JsonObject } from "../../core/schemas.js";
import { SqlDecodeError } from "../../db.js";
import type { HttpRouteContext } from "../../http/app.js";
import { parsePrincipalHeader } from "../../http/helpers.js";
import type { PluginRuntimeContext } from "../../plugins.js";
import { PermissionError, StreamTypeSchema, ValidationError } from "../../types.js";
import type { Principal } from "../../types.js";

export const CreateStreamBodySchema = Schema.Struct({
  targetStreamId: Schema.optional(Schema.String.check(Schema.isMinLength(1))),
  targetStreamType: Schema.optional(StreamTypeSchema),
  contentType: Schema.optional(Schema.String.check(Schema.isMinLength(1), Schema.isMaxLength(120))),
  metadata: Schema.optional(JsonRecordSchema),
});

export const AppendChunksBodySchema = Schema.Struct({
  chunks: Schema.Array(Schema.Struct({ text: Schema.String })).check(Schema.isMinLength(1)),
});

export const CloseBodySchema = Schema.Struct({
  reason: Schema.optional(Schema.String.check(Schema.isMaxLength(500))),
});

export const CommitBodySchema = Schema.Struct({
  idempotencyKey: Schema.optional(
    Schema.String.check(Schema.isMinLength(1), Schema.isMaxLength(120)),
  ),
});

export const StreamStatusSchema = Schema.Literals(["open", "closed", "committed"]);

export const decodeOptionalBody = <A, I>(schema: Schema.Codec<A, I>, rawText: string): A => {
  const effective = rawText.trim().length === 0 ? "{}" : rawText;
  const decoded = Schema.decodeResult(Schema.fromJsonString(schema))(effective);

  if (Result.isFailure(decoded)) {
    throw new ValidationError(formatSchemaError(decoded.failure));
  }

  return decoded.success;
};

export const decodeRequiredBody = <A, I>(schema: Schema.Codec<A, I>, rawText: string): A => {
  const decoded = Schema.decodeResult(Schema.fromJsonString(schema))(rawText);

  if (Result.isFailure(decoded)) {
    throw new ValidationError(formatSchemaError(decoded.failure));
  }

  return decoded.success;
};

export const safeJsonObject = (raw: string): JsonObject => {
  const decoded = Schema.decodeResult(Schema.fromJsonString(JsonRecordSchema))(raw);

  return Result.isSuccess(decoded) ? decoded.success : {};
};

export const parseBoundedInt = (
  raw: string | undefined,
  fallback: number,
  bounds: { readonly min: number; readonly max: number },
): number => {
  if (raw === undefined) {
    return fallback;
  }

  const parsed = Number(raw);

  if (!Number.isFinite(parsed)) {
    return fallback;
  }

  return Math.max(bounds.min, Math.min(bounds.max, Math.floor(parsed)));
};

export const assertPrincipalInOrg = async (
  principal: Principal,
  ctx: PluginRuntimeContext,
): Promise<void> => {
  const res = await ctx.db.query("SELECT 1 AS ok FROM actors WHERE id=? AND org_id=? LIMIT 1", [
    principal.actorId,
    principal.orgId,
  ]);

  if (res.rows.length === 0) {
    throw new PermissionError("actor is not in org");
  }
};

export const hasDurableStreamCapability = async (
  principal: Principal,
  capability: "durable_stream:read" | "durable_stream:write",
  ctx: PluginRuntimeContext,
): Promise<boolean> => {
  if (principal.scopes.includes(capability)) {
    return true;
  }

  return ctx.service.checkGrant(principal.orgId, principal.actorId, capability);
};

export type ReadStreamQuery = {
  readonly offset: number;
  readonly limit: number;
  readonly live: boolean;
  readonly timeoutMs: number;
};

export const parseReadStreamQuery = (
  query: (name: string) => string | undefined,
  defaultTimeoutMs: number,
): ReadStreamQuery => ({
  offset: parseBoundedInt(query("offset"), 0, { min: 0, max: Number.MAX_SAFE_INTEGER }),
  limit: parseBoundedInt(query("limit"), 200, { min: 1, max: 2000 }),
  live: query("live") === "true",
  timeoutMs: parseBoundedInt(query("timeoutMs"), defaultTimeoutMs, { min: 50, max: 120_000 }),
});

export const durableStreamErrorResponse = (error: Error): Response => {
  if (error instanceof PermissionError) {
    return Response.json({ error: error.message, code: "PERMISSION_DENIED" }, { status: 403 });
  }

  if (error instanceof ValidationError) {
    return Response.json({ error: error.message, code: "VALIDATION" }, { status: 400 });
  }

  if (error instanceof SqlDecodeError) {
    return Response.json({ error: "internal error", code: "ERROR" }, { status: 500 });
  }

  return Response.json({ error: error.message, code: "ERROR" }, { status: 400 });
};

export const withDurablePrincipal = async (
  c: HttpRouteContext,
  ctx: PluginRuntimeContext,
  fn: (principal: Principal) => Promise<Response>,
): Promise<Response> => {
  const principal = parsePrincipalHeader(c.req.header("x-principal"));

  if (principal === null) {
    return c.json({ error: "missing or invalid principal", code: "UNAUTHORIZED" }, 401);
  }

  try {
    await assertPrincipalInOrg(principal, ctx);

    return await fn(principal);
  } catch (error) {
    if (error instanceof PermissionError) {
      return Response.json({ error: error.message, code: "PERMISSION_DENIED" }, { status: 403 });
    }

    if (error instanceof ValidationError) {
      return Response.json({ error: error.message, code: "VALIDATION" }, { status: 400 });
    }

    return Response.json({ error: "internal error", code: "ERROR" }, { status: 500 });
  }
};

export class StreamWaiterRegistry {
  private readonly waiters = new Map<string, Set<() => void>>();

  notify(streamId: string): void {
    const bucket = this.waiters.get(streamId);

    if (bucket === undefined) {
      return;
    }

    for (const wake of bucket) {
      wake();
    }

    this.waiters.delete(streamId);
  }

  async wait(streamId: string, timeoutMs: number, signal?: AbortSignal): Promise<void> {
    const { promise, resolve } = Promise.withResolvers<undefined>();

    const cleanup = () => {
      clearTimeout(timer);
      const current = this.waiters.get(streamId);

      current?.delete(onWake);

      if (current !== undefined && current.size === 0) {
        this.waiters.delete(streamId);
      }

      signal?.removeEventListener("abort", onWake);
    };

    const onWake = () => {
      cleanup();
      resolve(undefined);
    };

    const timer = setTimeout(onWake, timeoutMs);
    const bucket = this.waiters.get(streamId) ?? new Set<() => void>();

    this.waiters.set(streamId, bucket);
    bucket.add(onWake);
    signal?.addEventListener("abort", onWake, { once: true });

    await promise;
  }
}

export type SseEmitter = (event: string, payload: JsonObject) => void;

export const createSseTailResponse = (
  reqSignal: AbortSignal,
  run: (emit: SseEmitter, signal: AbortSignal) => Promise<void>,
): Response => {
  const encoder = new TextEncoder();
  const streamAbort = new AbortController();

  const forwardAbort = () => {
    streamAbort.abort();
  };

  if (reqSignal.aborted) {
    streamAbort.abort();
  } else {
    reqSignal.addEventListener("abort", forwardAbort, { once: true });
  }

  const body = new ReadableStream<Uint8Array>({
    start: async (controller) => {
      const { signal } = streamAbort;

      const emit: SseEmitter = (event, payload) => {
        if (signal.aborted) {
          return;
        }

        controller.enqueue(encoder.encode(`event: ${event}\ndata: ${JSON.stringify(payload)}\n\n`));
      };

      try {
        await run(emit, signal);
      } catch (error) {
        emit("error", {
          message: error instanceof Error ? error.message : "tail stream failed",
        });
      } finally {
        reqSignal.removeEventListener("abort", forwardAbort);

        try {
          controller.close();
        } catch {
          // Stream may already be cancelled or closed.
        }
      }
    },
    cancel: () => {
      streamAbort.abort();
    },
  });

  return new Response(body, {
    status: 200,
    headers: {
      "content-type": "text/event-stream",
      "cache-control": "no-cache",
      connection: "keep-alive",
    },
  });
};
