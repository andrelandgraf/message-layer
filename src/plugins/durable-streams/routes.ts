import { randomUUID } from "node:crypto";
import type { HttpRouteContext } from "../../http/app.js";
import { parsePrincipalHeader } from "../../http/helpers.js";
import type { PluginRuntimeContext } from "../../plugins.js";
import { ValidationError } from "../../types.js";
import {
  AppendChunksBodySchema,
  CloseBodySchema,
  CommitBodySchema,
  CreateStreamBodySchema,
  assertPrincipalInOrg,
  createSseTailResponse,
  decodeOptionalBody,
  decodeRequiredBody,
  durableStreamErrorResponse,
  parseBoundedInt,
  parseReadStreamQuery,
} from "./shared.js";
import type { StreamWaiterRegistry } from "./shared.js";
import {
  appendDurableChunksTx,
  assertDurableReadAccess,
  assertDurableWriteAccess,
  backupDurableStream,
  loadDurableStream,
  readAllDurableChunks,
  readDurableChunks,
} from "./store.js";

type RouteDeps = {
  readonly ctx: PluginRuntimeContext;
  readonly waiters: StreamWaiterRegistry;
  readonly longPollTimeoutMs: number;
};

const unauthorizedResponse = (c: HttpRouteContext): Response =>
  c.json({ error: "missing or invalid principal", code: "UNAUTHORIZED" }, 401);

const handleCreate = async (c: HttpRouteContext, deps: RouteDeps): Promise<Response> => {
  const principal = parsePrincipalHeader(c.req.header("x-principal"));

  if (principal === null) {
    return unauthorizedResponse(c);
  }

  try {
    await assertPrincipalInOrg(principal, deps.ctx);

    const body = decodeOptionalBody(CreateStreamBodySchema, await c.req.text());
    const hasTargetId = body.targetStreamId !== undefined;
    const hasTargetType = body.targetStreamType !== undefined;

    if (hasTargetId !== hasTargetType) {
      throw new ValidationError("targetStreamId and targetStreamType must be provided together");
    }

    if (body.targetStreamId !== undefined) {
      await deps.ctx.service.assertCanReadStream(principal, body.targetStreamId);
    }

    const streamId = randomUUID().replaceAll("-", "");
    const now = new Date().toISOString();

    await deps.ctx.db.query(
      `INSERT INTO durable_streams(id,org_id,actor_id,target_stream_id,target_stream_type,content_type,latest_offset,status,metadata_json,created_at,updated_at)
       VALUES (?,?,?,?,?,?,?,?,?,?,?)`,
      [
        streamId,
        principal.orgId,
        principal.actorId,
        body.targetStreamId ?? null,
        body.targetStreamType ?? null,
        body.contentType ?? "text/plain; charset=utf-8",
        0,
        "open",
        JSON.stringify(body.metadata ?? {}),
        now,
        now,
      ],
    );

    return c.json({ durableStreamId: streamId, status: "open", offset: 0 });
  } catch (error) {
    return error instanceof Error
      ? durableStreamErrorResponse(error)
      : Response.json({ error: "unexpected error", code: "ERROR" }, { status: 500 });
  }
};

const handleHead = async (c: HttpRouteContext, deps: RouteDeps): Promise<Response> => {
  const principal = parsePrincipalHeader(c.req.header("x-principal"));

  if (principal === null) {
    return unauthorizedResponse(c);
  }

  try {
    await assertPrincipalInOrg(principal, deps.ctx);

    const row = await loadDurableStream(deps.ctx.db, c.req.param("streamId"));

    if (row === null) {
      return c.json({ error: "stream not found", code: "NOT_FOUND" }, 404);
    }

    await assertDurableReadAccess(principal, row, deps.ctx);

    return c.json({
      durableStreamId: row.id,
      status: row.status,
      offset: row.latest_offset,
      targetStreamId: row.target_stream_id,
      targetStreamType: row.target_stream_type,
      backupKey: row.backup_key ?? null,
      committedMessageId: row.committed_message_id,
      createdAt: row.created_at,
      updatedAt: row.updated_at,
      closedAt: row.closed_at,
    });
  } catch (error) {
    return error instanceof Error
      ? durableStreamErrorResponse(error)
      : Response.json({ error: "unexpected error", code: "ERROR" }, { status: 500 });
  }
};

const handleAppend = async (c: HttpRouteContext, deps: RouteDeps): Promise<Response> => {
  const principal = parsePrincipalHeader(c.req.header("x-principal"));

  if (principal === null) {
    return unauthorizedResponse(c);
  }

  try {
    await assertPrincipalInOrg(principal, deps.ctx);

    const streamId = c.req.param("streamId");
    const row = await loadDurableStream(deps.ctx.db, streamId);

    if (row === null) {
      return c.json({ error: "stream not found", code: "NOT_FOUND" }, 404);
    }

    await assertDurableWriteAccess(principal, row, deps.ctx);

    if (row.status !== "open") {
      throw new ValidationError("stream is closed");
    }

    const body = decodeRequiredBody(AppendChunksBodySchema, await c.req.text());

    const nextOffset = await appendDurableChunksTx(deps.ctx, {
      streamId,
      orgId: principal.orgId,
      chunks: body.chunks,
      now: new Date().toISOString(),
    });

    deps.waiters.notify(streamId);

    return c.json({ durableStreamId: streamId, appended: body.chunks.length, offset: nextOffset });
  } catch (error) {
    return error instanceof Error
      ? durableStreamErrorResponse(error)
      : Response.json({ error: "unexpected error", code: "ERROR" }, { status: 500 });
  }
};

const readStreamWithLiveWait = async (
  deps: RouteDeps,
  row: NonNullable<Awaited<ReturnType<typeof loadDurableStream>>>,
  query: ReturnType<typeof parseReadStreamQuery>,
  signal: AbortSignal,
) => {
  const initial = await readDurableChunks(deps.ctx.db, row.id, query.offset, query.limit);

  if (initial.length === 0 && query.live && row.status === "open") {
    await deps.waiters.wait(row.id, query.timeoutMs, signal);

    return readDurableChunks(deps.ctx.db, row.id, query.offset, query.limit);
  }

  return initial;
};

const handleRead = async (c: HttpRouteContext, deps: RouteDeps): Promise<Response> => {
  const principal = parsePrincipalHeader(c.req.header("x-principal"));

  if (principal === null) {
    return unauthorizedResponse(c);
  }

  try {
    await assertPrincipalInOrg(principal, deps.ctx);

    const streamId = c.req.param("streamId");
    const row = await loadDurableStream(deps.ctx.db, streamId);

    if (row === null) {
      return c.json({ error: "stream not found", code: "NOT_FOUND" }, 404);
    }

    await assertDurableReadAccess(principal, row, deps.ctx);

    const query = parseReadStreamQuery((name) => c.req.query(name), deps.longPollTimeoutMs);
    const chunks = await readStreamWithLiveWait(deps, row, query, c.req.raw.signal);
    const nextOffset = chunks.at(-1)?.chunk_offset ?? query.offset;
    const reloaded = await loadDurableStream(deps.ctx.db, streamId);

    return c.json({
      durableStreamId: streamId,
      status: reloaded?.status ?? row.status,
      fromOffset: query.offset,
      nextOffset,
      upToDate: nextOffset >= (reloaded?.latest_offset ?? row.latest_offset),
      chunks: chunks.map((chunk) => ({
        offset: chunk.chunk_offset,
        text: chunk.chunk_text,
        createdAt: chunk.created_at,
      })),
    });
  } catch (error) {
    return error instanceof Error
      ? durableStreamErrorResponse(error)
      : Response.json({ error: "unexpected error", code: "ERROR" }, { status: 500 });
  }
};

const handleTail = async (c: HttpRouteContext, deps: RouteDeps): Promise<Response> => {
  const principal = parsePrincipalHeader(c.req.header("x-principal"));

  if (principal === null) {
    return unauthorizedResponse(c);
  }

  try {
    await assertPrincipalInOrg(principal, deps.ctx);

    const streamId = c.req.param("streamId");
    const row = await loadDurableStream(deps.ctx.db, streamId);

    if (row === null) {
      return c.json({ error: "stream not found", code: "NOT_FOUND" }, 404);
    }

    await assertDurableReadAccess(principal, row, deps.ctx);

    const startOffset = parseBoundedInt(c.req.query("offset"), 0, {
      min: 0,
      max: Number.MAX_SAFE_INTEGER,
    });

    return createSseTailResponse(c.req.raw.signal, async (emit, signal) => {
      emit("ready", { durableStreamId: streamId, offset: startOffset });
      let offset = startOffset;

      while (!signal.aborted) {
        // oxlint-disable-next-line no-await-in-loop -- SSE tail polls sequentially in a bounded long-lived loop
        const chunks = await readDurableChunks(deps.ctx.db, streamId, offset, 200);
        const lastChunk = chunks.at(-1);

        if (lastChunk !== undefined) {
          offset = lastChunk.chunk_offset;
          emit("chunks", {
            offset,
            items: chunks.map((chunk) => ({
              offset: chunk.chunk_offset,
              text: chunk.chunk_text,
              createdAt: chunk.created_at,
            })),
          });
          continue;
        }

        // oxlint-disable-next-line no-await-in-loop -- SSE tail checks stream close state sequentially
        const current = await loadDurableStream(deps.ctx.db, streamId);

        if (current === null || current.status !== "open") {
          emit("eof", { durableStreamId: streamId, offset });
          break;
        }

        // oxlint-disable-next-line no-await-in-loop -- SSE tail waits for new chunks without unbounded recursion
        await deps.waiters.wait(streamId, deps.longPollTimeoutMs, signal);
      }
    });
  } catch (error) {
    return error instanceof Error
      ? durableStreamErrorResponse(error)
      : Response.json({ error: "unexpected error", code: "ERROR" }, { status: 500 });
  }
};

const handleClose = async (c: HttpRouteContext, deps: RouteDeps): Promise<Response> => {
  const principal = parsePrincipalHeader(c.req.header("x-principal"));

  if (principal === null) {
    return unauthorizedResponse(c);
  }

  try {
    await assertPrincipalInOrg(principal, deps.ctx);

    const streamId = c.req.param("streamId");
    const row = await loadDurableStream(deps.ctx.db, streamId);

    if (row === null) {
      return c.json({ error: "stream not found", code: "NOT_FOUND" }, 404);
    }

    await assertDurableWriteAccess(principal, row, deps.ctx);
    decodeOptionalBody(CloseBodySchema, await c.req.text());

    if (row.status === "closed" || row.status === "committed") {
      return c.json({
        durableStreamId: streamId,
        status: row.status,
        backupKey: row.backup_key,
        offset: row.latest_offset,
      });
    }

    const backupKey = await backupDurableStream(row, deps.ctx);
    const now = new Date().toISOString();

    await deps.ctx.db.query(
      "UPDATE durable_streams SET status='closed', backup_key=?, updated_at=?, closed_at=? WHERE id=?",
      [backupKey, now, now, streamId],
    );

    deps.waiters.notify(streamId);

    return c.json({
      durableStreamId: streamId,
      status: "closed",
      backupKey,
      offset: row.latest_offset,
    });
  } catch (error) {
    return error instanceof Error
      ? durableStreamErrorResponse(error)
      : Response.json({ error: "unexpected error", code: "ERROR" }, { status: 500 });
  }
};

const finalizeStreamCommit = async (
  c: HttpRouteContext,
  deps: RouteDeps,
  input: {
    readonly streamId: string;
    readonly row: NonNullable<Awaited<ReturnType<typeof loadDurableStream>>>;
    readonly principal: NonNullable<ReturnType<typeof parsePrincipalHeader>>;
    readonly idempotencyKey: string | undefined;
  },
): Promise<Response> => {
  const { row, streamId, principal } = input;

  if (row.target_stream_id === null || row.target_stream_type === null) {
    throw new ValidationError("stream has no target stream for commit");
  }

  const chunks = await readAllDurableChunks(deps.ctx.db, streamId);
  const text = chunks.map((chunk) => chunk.chunk_text).join("");

  const append = await deps.ctx.service.appendMessage(principal, {
    streamId: row.target_stream_id,
    streamType: row.target_stream_type,
    parts: [{ type: "text", payload: { text } }],
    idempotencyKey:
      input.idempotencyKey ?? `durable-stream-commit-${streamId}-${principal.actorId}`,
  });

  if ("denied" in append && append.denied === true) {
    return c.json(
      { denied: true, requestId: append.requestId, capability: append.capability },
      403,
    );
  }

  const now = new Date().toISOString();
  const currentForBackup = (await loadDurableStream(deps.ctx.db, streamId)) ?? row;

  const backupKey =
    currentForBackup.backup_key ?? (await backupDurableStream(currentForBackup, deps.ctx));

  await deps.ctx.db.query(
    "UPDATE durable_streams SET status='committed', committed_message_id=?, backup_key=?, updated_at=?, closed_at=? WHERE id=?",
    [append.messageId, backupKey, now, now, streamId],
  );

  deps.waiters.notify(streamId);

  return c.json({
    durableStreamId: streamId,
    status: "committed",
    committedMessageId: append.messageId,
    backupKey,
    streamSeq: append.streamSeq,
  });
};

const handleCommit = async (c: HttpRouteContext, deps: RouteDeps): Promise<Response> => {
  const principal = parsePrincipalHeader(c.req.header("x-principal"));

  if (principal === null) {
    return unauthorizedResponse(c);
  }

  try {
    await assertPrincipalInOrg(principal, deps.ctx);

    const streamId = c.req.param("streamId");
    const row = await loadDurableStream(deps.ctx.db, streamId);

    if (row === null) {
      return c.json({ error: "stream not found", code: "NOT_FOUND" }, 404);
    }

    await assertDurableWriteAccess(principal, row, deps.ctx);

    const body = decodeOptionalBody(CommitBodySchema, await c.req.text());

    if (row.committed_message_id !== null) {
      return c.json({
        durableStreamId: streamId,
        status: row.status,
        committedMessageId: row.committed_message_id,
      });
    }

    return await finalizeStreamCommit(c, deps, {
      streamId,
      row,
      principal,
      idempotencyKey: body.idempotencyKey,
    });
  } catch (error) {
    return error instanceof Error
      ? durableStreamErrorResponse(error)
      : Response.json({ error: "unexpected error", code: "ERROR" }, { status: 500 });
  }
};

export const registerDurableStreamRoutes = (
  mountPath: string,
  deps: RouteDeps,
): void => {
  deps.ctx.app.post(mountPath, async (c) => handleCreate(c, deps));
  deps.ctx.app.get(`${mountPath}/:streamId/head`, async (c) => handleHead(c, deps));
  deps.ctx.app.post(`${mountPath}/:streamId/chunks`, async (c) => handleAppend(c, deps));
  deps.ctx.app.get(`${mountPath}/:streamId/read`, async (c) => handleRead(c, deps));
  deps.ctx.app.get(`${mountPath}/:streamId/tail`, async (c) => handleTail(c, deps));
  deps.ctx.app.post(`${mountPath}/:streamId/close`, async (c) => handleClose(c, deps));
  deps.ctx.app.post(`${mountPath}/:streamId/commit`, async (c) => handleCommit(c, deps));
};
