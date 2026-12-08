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
  safeJsonObject,
} from "../durable-streams/shared.js";
import type { StreamWaiterRegistry } from "../durable-streams/shared.js";
import {
  appendDssChunksTx,
  assertDssReadAccess,
  assertDssWriteAccess,
  dssManifestKey,
  loadDssStream,
  readDssChunkRange,
} from "./store.js";

type DssRouteDeps = {
  readonly ctx: PluginRuntimeContext;
  readonly waiters: StreamWaiterRegistry;
  readonly longPollTimeoutMs: number;
};

const unauthorizedResponse = (c: HttpRouteContext): Response =>
  c.json({ error: "missing or invalid principal", code: "UNAUTHORIZED" }, 401);

const handleCreate = async (c: HttpRouteContext, deps: DssRouteDeps): Promise<Response> => {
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

    const id = randomUUID().replaceAll("-", "");
    const now = new Date().toISOString();

    await deps.ctx.db.query(
      `INSERT INTO dss_streams(
         id,org_id,actor_id,target_stream_id,target_stream_type,
         content_type,chunk_count,byte_count,status,metadata_json,created_at,updated_at
       ) VALUES (?,?,?,?,?,?,0,0,'open',?,?,?)`,
      [
        id,
        principal.orgId,
        principal.actorId,
        body.targetStreamId ?? null,
        body.targetStreamType ?? null,
        body.contentType ?? "text/plain; charset=utf-8",
        JSON.stringify(body.metadata ?? {}),
        now,
        now,
      ],
    );

    return c.json({ durableStreamId: id, status: "open", chunkCount: 0 });
  } catch (error) {
    return error instanceof Error
      ? durableStreamErrorResponse(error)
      : Response.json({ error: "unexpected error", code: "ERROR" }, { status: 500 });
  }
};

const handleHead = async (c: HttpRouteContext, deps: DssRouteDeps): Promise<Response> => {
  const principal = parsePrincipalHeader(c.req.header("x-principal"));

  if (principal === null) {
    return unauthorizedResponse(c);
  }

  try {
    await assertPrincipalInOrg(principal, deps.ctx);

    const row = await loadDssStream(deps.ctx.db, c.req.param("id"));

    if (row === null) {
      return c.json({ error: "stream not found", code: "NOT_FOUND" }, 404);
    }

    await assertDssReadAccess(row, principal, deps.ctx);

    return c.json({
      durableStreamId: row.id,
      status: row.status,
      chunkCount: row.chunk_count,
      byteCount: row.byte_count,
      contentType: row.content_type,
      targetStreamId: row.target_stream_id,
      targetStreamType: row.target_stream_type,
      committedMessageId: row.committed_message_id,
      metadata: safeJsonObject(row.metadata_json),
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

const handleAppend = async (c: HttpRouteContext, deps: DssRouteDeps): Promise<Response> => {
  const principal = parsePrincipalHeader(c.req.header("x-principal"));

  if (principal === null) {
    return unauthorizedResponse(c);
  }

  try {
    await assertPrincipalInOrg(principal, deps.ctx);

    const streamId = c.req.param("id");
    const row = await loadDssStream(deps.ctx.db, streamId);

    if (row === null) {
      return c.json({ error: "stream not found", code: "NOT_FOUND" }, 404);
    }

    await assertDssWriteAccess(row, principal, deps.ctx);

    if (row.status !== "open") {
      throw new ValidationError("stream is closed");
    }

    const body = decodeRequiredBody(AppendChunksBodySchema, await c.req.text());

    const result = await appendDssChunksTx(deps.ctx, {
      streamId,
      orgId: principal.orgId,
      chunks: body.chunks,
      now: new Date().toISOString(),
    });

    deps.waiters.notify(streamId);

    return c.json({
      durableStreamId: streamId,
      appended: body.chunks.length,
      offset: result.offset,
      byteCount: result.totalBytes,
    });
  } catch (error) {
    return error instanceof Error
      ? durableStreamErrorResponse(error)
      : Response.json({ error: "unexpected error", code: "ERROR" }, { status: 500 });
  }
};

const readDssWithLiveWait = async (
  deps: DssRouteDeps,
  row: NonNullable<Awaited<ReturnType<typeof loadDssStream>>>,
  query: ReturnType<typeof parseReadStreamQuery>,
  signal: AbortSignal,
) => {
  const readBatch = async (totalChunks: number) =>
    readDssChunkRange(deps.ctx.service.storage, {
      orgId: row.org_id,
      streamId: row.id,
      startOffset: query.offset + 1,
      endOffset: Math.min(query.offset + query.limit, totalChunks),
    });

  const initial = await readBatch(row.chunk_count);

  if (initial.length === 0 && query.live && row.status === "open") {
    await deps.waiters.wait(row.id, query.timeoutMs, signal);
    const afterWait = await loadDssStream(deps.ctx.db, row.id);

    return readBatch(afterWait?.chunk_count ?? row.chunk_count);
  }

  return initial;
};

const handleRead = async (c: HttpRouteContext, deps: DssRouteDeps): Promise<Response> => {
  const principal = parsePrincipalHeader(c.req.header("x-principal"));

  if (principal === null) {
    return unauthorizedResponse(c);
  }

  try {
    await assertPrincipalInOrg(principal, deps.ctx);

    const streamId = c.req.param("id");
    const row = await loadDssStream(deps.ctx.db, streamId);

    if (row === null) {
      return c.json({ error: "stream not found", code: "NOT_FOUND" }, 404);
    }

    await assertDssReadAccess(row, principal, deps.ctx);

    const query = parseReadStreamQuery((name) => c.req.query(name), deps.longPollTimeoutMs);
    const chunks = await readDssWithLiveWait(deps, row, query, c.req.raw.signal);
    const nextOffset = chunks.at(-1)?.offset ?? query.offset;
    const reloaded = await loadDssStream(deps.ctx.db, streamId);

    return c.json({
      durableStreamId: streamId,
      status: reloaded?.status ?? row.status,
      fromOffset: query.offset,
      nextOffset,
      upToDate: nextOffset >= (reloaded?.chunk_count ?? row.chunk_count),
      chunks,
    });
  } catch (error) {
    return error instanceof Error
      ? durableStreamErrorResponse(error)
      : Response.json({ error: "unexpected error", code: "ERROR" }, { status: 500 });
  }
};

const handleTail = async (c: HttpRouteContext, deps: DssRouteDeps): Promise<Response> => {
  const principal = parsePrincipalHeader(c.req.header("x-principal"));

  if (principal === null) {
    return unauthorizedResponse(c);
  }

  try {
    await assertPrincipalInOrg(principal, deps.ctx);

    const streamId = c.req.param("id");
    const row = await loadDssStream(deps.ctx.db, streamId);

    if (row === null) {
      return c.json({ error: "stream not found", code: "NOT_FOUND" }, 404);
    }

    await assertDssReadAccess(row, principal, deps.ctx);

    const startOffset = parseBoundedInt(c.req.query("offset"), 0, {
      min: 0,
      max: Number.MAX_SAFE_INTEGER,
    });

    return createSseTailResponse(c.req.raw.signal, async (emit, signal) => {
      emit("ready", { durableStreamId: streamId, offset: startOffset });
      let offset = startOffset;

      while (!signal.aborted) {
        // oxlint-disable-next-line no-await-in-loop -- SSE tail polls stream metadata sequentially
        const current = await loadDssStream(deps.ctx.db, streamId);

        if (current === null) {
          break;
        }

        if (offset < current.chunk_count) {
          // oxlint-disable-next-line no-await-in-loop -- SSE tail reads storage chunks sequentially per batch
          const batch = await readDssChunkRange(deps.ctx.service.storage, {
            orgId: principal.orgId,
            streamId,
            startOffset: offset + 1,
            endOffset: current.chunk_count,
          });

          const lastChunk = batch.at(-1);

          if (lastChunk !== undefined) {
            ({ offset } = lastChunk);
            emit("chunks", { offset, items: batch });
            continue;
          }
        }

        if (current.status !== "open") {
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

const handleClose = async (c: HttpRouteContext, deps: DssRouteDeps): Promise<Response> => {
  const principal = parsePrincipalHeader(c.req.header("x-principal"));

  if (principal === null) {
    return unauthorizedResponse(c);
  }

  try {
    await assertPrincipalInOrg(principal, deps.ctx);

    const streamId = c.req.param("id");
    const row = await loadDssStream(deps.ctx.db, streamId);

    if (row === null) {
      return c.json({ error: "stream not found", code: "NOT_FOUND" }, 404);
    }

    await assertDssWriteAccess(row, principal, deps.ctx);
    decodeOptionalBody(CloseBodySchema, await c.req.text());

    if (row.status !== "open") {
      return c.json({
        durableStreamId: streamId,
        status: row.status,
        chunkCount: row.chunk_count,
      });
    }

    const now = new Date().toISOString();

    const manifest = {
      streamId,
      orgId: principal.orgId,
      actorId: principal.actorId,
      contentType: row.content_type,
      chunkCount: row.chunk_count,
      byteCount: row.byte_count,
      targetStreamId: row.target_stream_id,
      targetStreamType: row.target_stream_type,
      metadata: safeJsonObject(row.metadata_json),
      closedAt: now,
    };

    await deps.ctx.service.storage.put(
      dssManifestKey(principal.orgId, streamId),
      Buffer.from(JSON.stringify(manifest), "utf8"),
      { contentType: "application/json" },
    );

    await deps.ctx.db.query(
      "UPDATE dss_streams SET status='closed', updated_at=?, closed_at=? WHERE id=?",
      [now, now, streamId],
    );

    deps.waiters.notify(streamId);

    return c.json({ durableStreamId: streamId, status: "closed", chunkCount: row.chunk_count });
  } catch (error) {
    return error instanceof Error
      ? durableStreamErrorResponse(error)
      : Response.json({ error: "unexpected error", code: "ERROR" }, { status: 500 });
  }
};

const finalizeDssCommit = async (
  c: HttpRouteContext,
  deps: DssRouteDeps,
  input: {
    readonly streamId: string;
    readonly row: NonNullable<Awaited<ReturnType<typeof loadDssStream>>>;
    readonly principal: NonNullable<ReturnType<typeof parsePrincipalHeader>>;
    readonly idempotencyKey: string | undefined;
  },
): Promise<Response> => {
  const { row, streamId, principal } = input;

  if (row.target_stream_id === null || row.target_stream_type === null) {
    throw new ValidationError("stream has no target stream for commit");
  }

  const chunks = await readDssChunkRange(deps.ctx.service.storage, {
    orgId: principal.orgId,
    streamId,
    startOffset: 1,
    endOffset: row.chunk_count,
  });

  const fullText = chunks.map((chunk) => chunk.text).join("");

  const appendResult = await deps.ctx.service.appendMessage(principal, {
    streamId: row.target_stream_id,
    streamType: row.target_stream_type,
    parts: [{ type: "text", payload: { text: fullText } }],
    idempotencyKey: input.idempotencyKey ?? `dss-commit-${streamId}-${principal.actorId}`,
  });

  if ("denied" in appendResult && appendResult.denied === true) {
    return c.json(
      {
        denied: true,
        requestId: appendResult.requestId,
        capability: appendResult.capability,
      },
      403,
    );
  }

  const now = new Date().toISOString();

  await deps.ctx.db.query(
    "UPDATE dss_streams SET status='committed', committed_message_id=?, updated_at=?, closed_at=? WHERE id=?",
    [appendResult.messageId, now, now, streamId],
  );

  deps.waiters.notify(streamId);

  return c.json({
    durableStreamId: streamId,
    status: "committed",
    committedMessageId: appendResult.messageId,
    streamSeq: appendResult.streamSeq,
    chunkCount: row.chunk_count,
    byteCount: row.byte_count,
  });
};

const handleCommit = async (c: HttpRouteContext, deps: DssRouteDeps): Promise<Response> => {
  const principal = parsePrincipalHeader(c.req.header("x-principal"));

  if (principal === null) {
    return unauthorizedResponse(c);
  }

  try {
    await assertPrincipalInOrg(principal, deps.ctx);

    const streamId = c.req.param("id");
    const row = await loadDssStream(deps.ctx.db, streamId);

    if (row === null) {
      return c.json({ error: "stream not found", code: "NOT_FOUND" }, 404);
    }

    await assertDssWriteAccess(row, principal, deps.ctx);

    const body = decodeOptionalBody(CommitBodySchema, await c.req.text());

    if (row.committed_message_id !== null) {
      return c.json({
        durableStreamId: streamId,
        status: row.status,
        committedMessageId: row.committed_message_id,
      });
    }

    return await finalizeDssCommit(c, deps, {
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

export const registerDssRoutes = (mountPath: string, deps: DssRouteDeps): void => {
  deps.ctx.app.post(mountPath, async (c) => handleCreate(c, deps));
  deps.ctx.app.get(`${mountPath}/:id/head`, async (c) => handleHead(c, deps));
  deps.ctx.app.post(`${mountPath}/:id/chunks`, async (c) => handleAppend(c, deps));
  deps.ctx.app.get(`${mountPath}/:id/read`, async (c) => handleRead(c, deps));
  deps.ctx.app.get(`${mountPath}/:id/tail`, async (c) => handleTail(c, deps));
  deps.ctx.app.post(`${mountPath}/:id/close`, async (c) => handleClose(c, deps));
  deps.ctx.app.post(`${mountPath}/:id/commit`, async (c) => handleCommit(c, deps));
};
