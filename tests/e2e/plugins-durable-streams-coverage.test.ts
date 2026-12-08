import { afterEach, describe, expect, it } from "vitest";
import { SqlDecodeError, createPgliteDatabase } from "../../src/db.js";
import { durableStreamsPlugin } from "../../src/plugins/durable-streams.js";
import { durableStreamsStoragePlugin } from "../../src/plugins/durable-streams-storage.js";
import {
  appendDssChunksTx,
  assertDssReadAccess,
  assertDssWriteAccess,
  readDssChunkRange,
  type DssStreamRow,
} from "../../src/plugins/durable-streams-storage/store.js";
import {
  CloseBodySchema,
  StreamWaiterRegistry,
  createSseTailResponse,
  decodeOptionalBody,
  decodeRequiredBody,
  durableStreamErrorResponse,
  parseBoundedInt,
  safeJsonObject,
} from "../../src/plugins/durable-streams/shared.js";
import {
  appendDurableChunksTx,
  assertDurableReadAccess,
  assertDurableWriteAccess,
  type DurableStreamRow,
} from "../../src/plugins/durable-streams/store.js";
import { startServer } from "../../src/server-runtime.js";
import { PermissionError, ValidationError, type Principal } from "../../src/types.js";

const cleanups: Array<() => Promise<void>> = [];

afterEach(async () => {
  while (cleanups.length > 0) {
    const fn = cleanups.pop();
    if (fn) {
      await fn();
    }
  }
});

describe("Wave 4C-1: durable-streams & durable-streams-storage 100% coverage", () => {
  it("covers shared helpers, StreamWaiterRegistry, and createSseTailResponse", async () => {
    // decodeOptionalBody & decodeRequiredBody
    expect(decodeOptionalBody(CloseBodySchema, "   ")).toEqual({});
    expect(() => decodeOptionalBody(CloseBodySchema, "{bad")).toThrow(ValidationError);
    expect(() => decodeRequiredBody(CloseBodySchema, "{bad")).toThrow(ValidationError);

    // safeJsonObject & parseBoundedInt
    expect(safeJsonObject("{bad")).toEqual({});
    expect(safeJsonObject('{"a":1}')).toEqual({ a: 1 });
    expect(parseBoundedInt(undefined, 10, { min: 1, max: 20 })).toBe(10);
    expect(parseBoundedInt("not-a-num", 10, { min: 1, max: 20 })).toBe(10);
    expect(parseBoundedInt("999", 10, { min: 1, max: 20 })).toBe(20);
    expect(parseBoundedInt("-5", 10, { min: 1, max: 20 })).toBe(1);

    // durableStreamErrorResponse
    expect(durableStreamErrorResponse(new PermissionError("p")).status).toBe(403);
    expect(durableStreamErrorResponse(new ValidationError("v")).status).toBe(400);
    expect(durableStreamErrorResponse(new SqlDecodeError("tbl", "bad")).status).toBe(500);
    expect(durableStreamErrorResponse(new Error("generic")).status).toBe(400);

    // StreamWaiterRegistry: notify with no waiters, multiple waiters (cleanup when size > 0 vs size === 0), abort
    const reg = new StreamWaiterRegistry();
    reg.notify("empty-stream");
    const ac = new AbortController();
    const w1 = reg.wait("s1", 5000, ac.signal);
    const w2 = reg.wait("s1", 5000);
    ac.abort();
    await w1;
    reg.notify("s1");
    await w2;

    // createSseTailResponse: pre-aborted signal, error throw (Error & non-Error), cancel callback, emit after abort
    const preAborted = new AbortController();
    preAborted.abort();
    const resPre = createSseTailResponse(preAborted.signal, async (emit) => {
      emit("ignored", { a: 1 });
    });
    expect(await resPre.text()).toBe("");

    const errAc = new AbortController();
    const resErr = createSseTailResponse(errAc.signal, async () => {
      throw new Error("boom-tail");
    });
    expect(await resErr.text()).toContain("boom-tail");

    const nonErrAc = new AbortController();
    const resNonErr = createSseTailResponse(nonErrAc.signal, async () => {
      throw "raw-tail-err";
    });
    expect(await resNonErr.text()).toContain("tail stream failed");

    // Cancel stream explicitly + forwardAbort listener
    const liveAc = new AbortController();
    const resCancel = createSseTailResponse(liveAc.signal, async (_emit, signal) => {
      await new Promise<void>((resolve) => {
        signal.addEventListener("abort", () => resolve(), { once: true });
      });
    });
    const reader = resCancel.body!.getReader();
    liveAc.abort();
    await reader.cancel();

    // Cancel without reqSignal abort (triggers ReadableStream cancel() callback directly)
    const liveAc2 = new AbortController();
    const resCancel2 = createSseTailResponse(liveAc2.signal, async (emit, signal) => {
      emit("ready", { ok: true });
      await new Promise<void>((resolve) => {
        signal.addEventListener("abort", () => resolve(), { once: true });
      });
    });
    const r2 = resCancel2.body!.getReader();
    await r2.read();
    await r2.cancel();
  });

  it("covers durable-streams plugin routes, store, access control, live wait, tail, close, and commit", async () => {
    const srv = await startServer({
      port: 0,
      config: {
        port: 0,
        storage: { adapter: "pglite", path: "memory://" },
        artifacts: { kind: "memory" },
        plugins: [
          durableStreamsPlugin({ mountPath: "/v1/ds-custom", longPollTimeoutMs: 120 }) as never,
          durableStreamsPlugin() as never,
        ],
      },
      logger: () => undefined,
    });
    cleanups.push(() => srv.close());

    const orgId = await srv.service.createOrg("DS Org");
    const otherOrgId = await srv.service.createOrg("DS Other Org");
    const ownerId = await srv.service.createActor(orgId, "human", "Owner");
    const readerId = await srv.service.createActor(orgId, "human", "Reader");
    const writerId = await srv.service.createActor(orgId, "human", "Writer");
    const plainId = await srv.service.createActor(orgId, "human", "Plain");
    const outsiderId = await srv.service.createActor(otherOrgId, "human", "Outsider");

    const owner: Principal = {
      actorId: ownerId,
      orgId,
      scopes: ["org:admin", "channel:create", "channel:admin", "message:append"],
      provider: "test",
    };
    const reader: Principal = {
      actorId: readerId,
      orgId,
      scopes: ["durable_stream:read"],
      provider: "test",
    };
    const writer: Principal = {
      actorId: writerId,
      orgId,
      scopes: ["durable_stream:write"],
      provider: "test",
    };
    const plain: Principal = { actorId: plainId, orgId, scopes: [], provider: "test" };
    const outsider: Principal = { actorId: outsiderId, orgId, scopes: [], provider: "test" };
    const otherOrgPrincipal: Principal = {
      actorId: outsiderId,
      orgId: otherOrgId,
      scopes: ["durable_stream:read", "durable_stream:write"],
      provider: "test",
    };

    const pubCh = await srv.service.createChannel(owner, "ds-pub", "public");
    const base = `${srv.address}/v1/ds-custom`;

    // 401 unauthorized + 403 actor not in org
    expect((await fetch(base, { method: "POST" })).status).toBe(401);
    expect(
      (await fetch(base, { method: "POST", headers: { "x-principal": JSON.stringify(outsider) } }))
        .status,
    ).toBe(403);

    // 400 mismatched targetStreamId/targetStreamType
    expect(
      (
        await fetch(base, {
          method: "POST",
          headers: { "x-principal": JSON.stringify(owner) },
          body: JSON.stringify({ targetStreamId: pubCh }),
        })
      ).status,
    ).toBe(400);

    // 404 on missing stream across all routes
    for (const [method, path] of [
      ["GET", "/missing/head"],
      ["POST", "/missing/chunks"],
      ["GET", "/missing/read"],
      ["GET", "/missing/tail"],
      ["POST", "/missing/close"],
      ["POST", "/missing/commit"],
    ] as const) {
      expect(
        (
          await fetch(`${base}${path}`, {
            method,
            headers: { "x-principal": JSON.stringify(owner) },
          })
        ).status,
      ).toBe(404);
    }

    // Create unlinked stream (exercises empty targetStreamId, capability-based read/write, commit error)
    const unlinkedRes = await fetch(base, {
      method: "POST",
      headers: { "x-principal": JSON.stringify(owner) },
      body: JSON.stringify({ contentType: "text/markdown", metadata: { tag: "u1" } }),
    });
    expect(unlinkedRes.status).toBe(200);
    const unlinkedId = ((await unlinkedRes.json()) as { durableStreamId: string }).durableStreamId;

    // Access checks: reader allowed via scope, plain denied, writer allowed via scope, plain denied write
    expect(
      (await fetch(`${base}/${unlinkedId}/head`, { headers: { "x-principal": JSON.stringify(reader) } }))
        .status,
    ).toBe(200);
    expect(
      (await fetch(`${base}/${unlinkedId}/head`, { headers: { "x-principal": JSON.stringify(plain) } }))
        .status,
    ).toBe(403);
    expect(
      (
        await fetch(`${base}/${unlinkedId}/chunks`, {
          method: "POST",
          headers: { "x-principal": JSON.stringify(writer) },
          body: JSON.stringify({ chunks: [{ text: "hello " }] }),
        })
      ).status,
    ).toBe(200);
    expect(
      (
        await fetch(`${base}/${unlinkedId}/chunks`, {
          method: "POST",
          headers: { "x-principal": JSON.stringify(plain) },
          body: JSON.stringify({ chunks: [{ text: "nope" }] }),
        })
      ).status,
    ).toBe(403);

    // Commit on unlinked stream -> 400 validation error
    expect(
      (
        await fetch(`${base}/${unlinkedId}/commit`, {
          method: "POST",
          headers: { "x-principal": JSON.stringify(owner) },
        })
      ).status,
    ).toBe(400);

    // Live read that times out / wakes on append, then close + idempotent close + append after close
    const liveReadPromise = fetch(`${base}/${unlinkedId}/read?offset=1&live=true&timeoutMs=500`, {
      headers: { "x-principal": JSON.stringify(owner) },
    });
    await new Promise((r) => setTimeout(r, 20));
    await fetch(`${base}/${unlinkedId}/chunks`, {
      method: "POST",
      headers: { "x-principal": JSON.stringify(owner) },
      body: JSON.stringify({ chunks: [{ text: "world" }] }),
    });
    const liveReadRes = await liveReadPromise;
    expect(liveReadRes.status).toBe(200);
    expect(((await liveReadRes.json()) as { chunks: unknown[] }).chunks).toHaveLength(1);

    // SSE tail: receives initial chunks, waits, then receives eof on close!
    const tailPromise = fetch(`${base}/${unlinkedId}/tail?offset=0`, {
      headers: { "x-principal": JSON.stringify(owner) },
    });
    await new Promise((r) => setTimeout(r, 25));
    expect(
      (
        await fetch(`${base}/${unlinkedId}/close`, {
          method: "POST",
          headers: { "x-principal": JSON.stringify(owner) },
          body: JSON.stringify({ reason: "done" }),
        })
      ).status,
    ).toBe(200);
    const tailText = await (await tailPromise).text();
    expect(tailText).toContain("event: ready");
    expect(tailText).toContain("event: chunks");
    expect(tailText).toContain("event: eof");

    // Idempotent close on closed stream + append rejected on closed stream
    expect(
      (
        await fetch(`${base}/${unlinkedId}/close`, {
          method: "POST",
          headers: { "x-principal": JSON.stringify(owner) },
        })
      ).status,
    ).toBe(200);
    expect(
      (
        await fetch(`${base}/${unlinkedId}/chunks`, {
          method: "POST",
          headers: { "x-principal": JSON.stringify(owner) },
          body: JSON.stringify({ chunks: [{ text: "late" }] }),
        })
      ).status,
    ).toBe(400);

    // Linked stream: commit denied when principal lacks message:append (no scopes), then commit succeeds, then idempotent commit & close!
    const linkedRes = await fetch(base, {
      method: "POST",
      headers: { "x-principal": JSON.stringify(plain) },
      body: JSON.stringify({ targetStreamId: pubCh, targetStreamType: "channel" }),
    });
    expect(linkedRes.status).toBe(200);
    const linkedId = ((await linkedRes.json()) as { durableStreamId: string }).durableStreamId;

    await fetch(`${base}/${linkedId}/chunks`, {
      method: "POST",
      headers: { "x-principal": JSON.stringify(plain) },
      body: JSON.stringify({ chunks: [{ text: "committed payload" }] }),
    });

    // Non-owner reading linked stream exercises target_stream_id access delegation
    expect(
      (await fetch(`${base}/${linkedId}/head`, { headers: { "x-principal": JSON.stringify(reader) } }))
        .status,
    ).toBe(200);

    // Plain lacks message:append -> commit returns 403
    const deniedCommit = await fetch(`${base}/${linkedId}/commit`, {
      method: "POST",
      headers: { "x-principal": JSON.stringify(plain) },
    });
    expect(deniedCommit.status).toBe(403);

    // Live read when stream is deleted during wait exercises `latest ?? row` fallback
    const ephemeralRes = await fetch(base, {
      method: "POST",
      headers: { "x-principal": JSON.stringify(owner) },
    });
    const ephemeralId = ((await ephemeralRes.json()) as { durableStreamId: string }).durableStreamId;
    const ephemeralLive = fetch(`${base}/${ephemeralId}/read?offset=0&live=true&timeoutMs=80`, {
      headers: { "x-principal": JSON.stringify(owner) },
    });
    await new Promise((r) => setTimeout(r, 15));
    await srv.db.query("DELETE FROM durable_streams WHERE id=?", [ephemeralId]);
    expect((await ephemeralLive).status).toBe(200);

    // Owner (with durable_stream:write via scope or grant) commits linked stream (first close to exercise existing backup_key branch!)
    const ownerWithWrite: Principal = { ...owner, scopes: [...owner.scopes, "durable_stream:write"] };
    expect(
      (
        await fetch(`${base}/${linkedId}/close`, {
          method: "POST",
          headers: { "x-principal": JSON.stringify(ownerWithWrite) },
        })
      ).status,
    ).toBe(200);
    const okCommit = await fetch(`${base}/${linkedId}/commit`, {
      method: "POST",
      headers: { "x-principal": JSON.stringify(ownerWithWrite) },
      body: JSON.stringify({ idempotencyKey: "custom-ds-commit" }),
    });
    expect(okCommit.status).toBe(200);
    // Idempotent re-commit + close on committed stream
    expect(
      (
        await fetch(`${base}/${linkedId}/commit`, {
          method: "POST",
          headers: { "x-principal": JSON.stringify(ownerWithWrite) },
        })
      ).status,
    ).toBe(200);
    expect(
      (
        await fetch(`${base}/${linkedId}/close`, {
          method: "POST",
          headers: { "x-principal": JSON.stringify(ownerWithWrite) },
        })
      ).status,
    ).toBe(200);

    // Commit on an OPEN stream (no pre-existing backup_key -> creates backup_key during commit)
    const openCommitRes = await fetch(base, {
      method: "POST",
      headers: { "x-principal": JSON.stringify(owner) },
      body: JSON.stringify({ targetStreamId: pubCh, targetStreamType: "channel" }),
    });
    const openCommitId = ((await openCommitRes.json()) as { durableStreamId: string }).durableStreamId;
    await fetch(`${base}/${openCommitId}/chunks`, {
      method: "POST",
      headers: { "x-principal": JSON.stringify(owner) },
      body: JSON.stringify({ chunks: [{ text: "direct commit" }] }),
    });
    expect(
      (
        await fetch(`${base}/${openCommitId}/commit`, {
          method: "POST",
          headers: { "x-principal": JSON.stringify(owner) },
        })
      ).status,
    ).toBe(200);

    // Direct store edge cases: cross-org read/write, appendDurableChunksTx missing & closed stream
    const ctx = { service: srv.service, db: srv.db } as never;
    const sampleRow: DurableStreamRow = {
      id: unlinkedId,
      org_id: orgId,
      actor_id: ownerId,
      target_stream_id: null,
      target_stream_type: null,
      content_type: "text/plain",
      latest_offset: 0,
      status: "open",
      metadata_json: "{}",
      backup_key: null,
      committed_message_id: null,
      created_at: new Date().toISOString(),
      updated_at: new Date().toISOString(),
      closed_at: null,
    };
    await expect(assertDurableReadAccess(otherOrgPrincipal, sampleRow, ctx)).rejects.toThrow(
      PermissionError,
    );
    await expect(assertDurableWriteAccess(otherOrgPrincipal, sampleRow, ctx)).rejects.toThrow(
      PermissionError,
    );
    await expect(
      appendDurableChunksTx(ctx, {
        streamId: "missing-tx-stream",
        orgId,
        chunks: [{ text: "x" }],
        now: new Date().toISOString(),
      }),
    ).rejects.toThrow("stream not found");
    await expect(
      appendDurableChunksTx(ctx, {
        streamId: unlinkedId,
        orgId,
        chunks: [{ text: "x" }],
        now: new Date().toISOString(),
      }),
    ).rejects.toThrow("stream is closed");

    // Concurrent deletion during commit reloads stream and returns 404 instead of writing a stale backup
    const vanishRes = await fetch(base, {
      method: "POST",
      headers: { "x-principal": JSON.stringify(owner) },
      body: JSON.stringify({ targetStreamId: pubCh, targetStreamType: "channel" }),
    });
    const vanishId = ((await vanishRes.json()) as { durableStreamId: string }).durableStreamId;
    const unsubVanish = srv.bus.subscribe(async (ev) => {
      if (ev.type === "message.appended") {
        await srv.db.query("DELETE FROM durable_streams WHERE id=?", [vanishId]);
      }
    });
    expect(
      (
        await fetch(`${base}/${vanishId}/commit`, {
          method: "POST",
          headers: { "x-principal": JSON.stringify(owner) },
        })
      ).status,
    ).toBe(404);
    unsubVanish();

    // Closed database triggers 500 with sanitized message
    const closedDb = await createPgliteDatabase();
    const closedSrv = await startServer({
      port: 0,
      db: closedDb,
      config: {
        port: 0,
        storage: { adapter: "pglite", path: "memory://" },
        artifacts: { kind: "memory" },
        plugins: ["durable-streams"],
      },
      logger: () => undefined,
    });
    cleanups.push(() => closedSrv.close());
    await closedDb.close?.();
    expect(
      (
        await fetch(`${closedSrv.address}/v1/durable-streams/any/head`, {
          headers: { "x-principal": JSON.stringify(owner) },
        })
      ).status,
    ).toBe(500);
  });

  it("covers durable-streams-storage plugin routes, store, access control, live wait, tail, close, and commit", async () => {
    const srv = await startServer({
      port: 0,
      config: {
        port: 0,
        storage: { adapter: "pglite", path: "memory://" },
        artifacts: { kind: "memory" },
        plugins: [
          durableStreamsStoragePlugin({ mountPath: "/v1/dss-custom", longPollTimeoutMs: 120 }) as never,
          durableStreamsStoragePlugin() as never,
        ],
      },
      logger: () => undefined,
    });
    cleanups.push(() => srv.close());

    const orgId = await srv.service.createOrg("DSS Org");
    const otherOrgId = await srv.service.createOrg("DSS Other Org");
    const ownerId = await srv.service.createActor(orgId, "human", "Owner");
    const readerId = await srv.service.createActor(orgId, "human", "Reader");
    const writerId = await srv.service.createActor(orgId, "human", "Writer");
    const plainId = await srv.service.createActor(orgId, "human", "Plain");
    const outsiderId = await srv.service.createActor(otherOrgId, "human", "Outsider");

    const owner: Principal = {
      actorId: ownerId,
      orgId,
      scopes: ["org:admin", "channel:create", "channel:admin", "message:append", "grant:create"],
      provider: "test",
    };
    const reader: Principal = { actorId: readerId, orgId, scopes: ["durable_stream:read"], provider: "test" };
    const writer: Principal = { actorId: writerId, orgId, scopes: ["durable_stream:write"], provider: "test" };
    const plain: Principal = { actorId: plainId, orgId, scopes: [], provider: "test" };
    const otherOrgPrincipal: Principal = {
      actorId: outsiderId,
      orgId: otherOrgId,
      scopes: ["durable_stream:read", "durable_stream:write"],
      provider: "test",
    };

    const pubCh = await srv.service.createChannel(owner, "dss-pub", "public");
    await srv.service.createGrant(owner, readerId, "org", orgId, "durable_stream:read");
    await srv.service.createGrant(owner, writerId, "org", orgId, "durable_stream:write");
    const base = `${srv.address}/v1/dss-custom`;

    // 400 mismatched targetStreamId/targetStreamType
    expect(
      (
        await fetch(base, {
          method: "POST",
          headers: { "x-principal": JSON.stringify(owner) },
          body: JSON.stringify({ targetStreamType: "channel" }),
        })
      ).status,
    ).toBe(400);

    // 404 on missing stream across all routes
    for (const [method, path] of [
      ["GET", "/missing/head"],
      ["POST", "/missing/chunks"],
      ["GET", "/missing/read"],
      ["GET", "/missing/tail"],
      ["POST", "/missing/close"],
      ["POST", "/missing/commit"],
    ] as const) {
      expect(
        (
          await fetch(`${base}${path}`, {
            method,
            headers: { "x-principal": JSON.stringify(owner) },
          })
        ).status,
      ).toBe(404);
    }

    // Create unlinked stream
    const unlinkedRes = await fetch(base, {
      method: "POST",
      headers: { "x-principal": JSON.stringify(owner) },
      body: JSON.stringify({ contentType: "text/plain", metadata: { k: "v" } }),
    });
    expect(unlinkedRes.status).toBe(200);
    const unlinkedId = ((await unlinkedRes.json()) as { durableStreamId: string }).durableStreamId;

    // Access checks
    expect(
      (await fetch(`${base}/${unlinkedId}/head`, { headers: { "x-principal": JSON.stringify(reader) } }))
        .status,
    ).toBe(200);
    expect(
      (await fetch(`${base}/${unlinkedId}/head`, { headers: { "x-principal": JSON.stringify(plain) } }))
        .status,
    ).toBe(403);
    expect(
      (
        await fetch(`${base}/${unlinkedId}/chunks`, {
          method: "POST",
          headers: { "x-principal": JSON.stringify(writer) },
          body: JSON.stringify({ chunks: [{ text: "part1 " }] }),
        })
      ).status,
    ).toBe(200);
    expect(
      (
        await fetch(`${base}/${unlinkedId}/chunks`, {
          method: "POST",
          headers: { "x-principal": JSON.stringify(plain) },
          body: JSON.stringify({ chunks: [{ text: "nope" }] }),
        })
      ).status,
    ).toBe(403);

    // Commit on unlinked stream -> 400
    expect(
      (
        await fetch(`${base}/${unlinkedId}/commit`, {
          method: "POST",
          headers: { "x-principal": JSON.stringify(owner) },
        })
      ).status,
    ).toBe(400);

    // Live read wakes on append
    const liveRead = fetch(`${base}/${unlinkedId}/read?offset=1&live=true&timeoutMs=500`, {
      headers: { "x-principal": JSON.stringify(owner) },
    });
    await new Promise((r) => setTimeout(r, 20));
    await fetch(`${base}/${unlinkedId}/chunks`, {
      method: "POST",
      headers: { "x-principal": JSON.stringify(owner) },
      body: JSON.stringify({ chunks: [{ text: "part2" }] }),
    });
    const liveRes = await liveRead;
    expect(liveRes.status).toBe(200);
    expect(((await liveRes.json()) as { chunks: unknown[] }).chunks).toHaveLength(1);

    // SSE tail receives chunks then eof on close
    const tailPromise = fetch(`${base}/${unlinkedId}/tail?offset=0`, {
      headers: { "x-principal": JSON.stringify(owner) },
    });
    await new Promise((r) => setTimeout(r, 25));
    expect(
      (
        await fetch(`${base}/${unlinkedId}/close`, {
          method: "POST",
          headers: { "x-principal": JSON.stringify(owner) },
        })
      ).status,
    ).toBe(200);
    const tailText = await (await tailPromise).text();
    expect(tailText).toContain("event: ready");
    expect(tailText).toContain("event: chunks");
    expect(tailText).toContain("event: eof");

    // Idempotent close + append rejected on closed stream
    expect(
      (
        await fetch(`${base}/${unlinkedId}/close`, {
          method: "POST",
          headers: { "x-principal": JSON.stringify(owner) },
        })
      ).status,
    ).toBe(200);
    expect(
      (
        await fetch(`${base}/${unlinkedId}/chunks`, {
          method: "POST",
          headers: { "x-principal": JSON.stringify(owner) },
          body: JSON.stringify({ chunks: [{ text: "late" }] }),
        })
      ).status,
    ).toBe(400);

    // Tail on stream deleted mid-tail exercises `if (current === null) break` + missing storage chunk in readDssChunkRange
    const delRes = await fetch(base, {
      method: "POST",
      headers: { "x-principal": JSON.stringify(owner) },
    });
    const delId = ((await delRes.json()) as { durableStreamId: string }).durableStreamId;
    const delTail = fetch(`${base}/${delId}/tail?offset=0`, {
      headers: { "x-principal": JSON.stringify(owner) },
    });
    await new Promise((r) => setTimeout(r, 20));
    await srv.db.query("DELETE FROM dss_streams WHERE id=?", [delId]);
    // Wake or wait 120ms longPollTimeoutMs
    const delTailText = await (await delTail).text();
    expect(delTailText).toContain("event: ready");

    // Linked stream: commit denied when lacking message:append, then commit succeeds, then idempotent commit
    const linkedRes = await fetch(base, {
      method: "POST",
      headers: { "x-principal": JSON.stringify(plain) },
      body: JSON.stringify({ targetStreamId: pubCh, targetStreamType: "channel" }),
    });
    const linkedId = ((await linkedRes.json()) as { durableStreamId: string }).durableStreamId;
    await fetch(`${base}/${linkedId}/chunks`, {
      method: "POST",
      headers: { "x-principal": JSON.stringify(plain) },
      body: JSON.stringify({ chunks: [{ text: "dss commit body" }] }),
    });
    // Non-owner reading linked DSS stream exercises target_stream_id access delegation
    expect(
      (await fetch(`${base}/${linkedId}/head`, { headers: { "x-principal": JSON.stringify(reader) } }))
        .status,
    ).toBe(200);

    const dssDeniedCommit = await fetch(`${base}/${linkedId}/commit`, {
      method: "POST",
      headers: { "x-principal": JSON.stringify(plain) },
    });
    expect(dssDeniedCommit.status).toBe(403);

    // Live read when DSS stream is deleted during wait exercises `latest ?? row` fallback
    const dssEphRes = await fetch(base, {
      method: "POST",
      headers: { "x-principal": JSON.stringify(owner) },
    });
    const dssEphId = ((await dssEphRes.json()) as { durableStreamId: string }).durableStreamId;
    const dssEphLive = fetch(`${base}/${dssEphId}/read?offset=0&live=true&timeoutMs=80`, {
      headers: { "x-principal": JSON.stringify(owner) },
    });
    await new Promise((r) => setTimeout(r, 15));
    await srv.db.query("DELETE FROM dss_streams WHERE id=?", [dssEphId]);
    expect((await dssEphLive).status).toBe(200);

    // Tail on closed DSS stream whose chunk_count > 0 but storage object is missing exercises `lastChunk === undefined` branch
    const ghostRes = await fetch(base, {
      method: "POST",
      headers: { "x-principal": JSON.stringify(owner) },
    });
    const ghostId = ((await ghostRes.json()) as { durableStreamId: string }).durableStreamId;
    await srv.db.query("UPDATE dss_streams SET chunk_count=1, status='closed' WHERE id=?", [ghostId]);
    const ghostTailText = await (
      await fetch(`${base}/${ghostId}/tail?offset=0`, {
        headers: { "x-principal": JSON.stringify(owner) },
      })
    ).text();
    expect(ghostTailText).toContain("event: eof");

    await srv.service.createGrant(owner, ownerId, "org", orgId, "durable_stream:write");
    expect(
      (
        await fetch(`${base}/${linkedId}/commit`, {
          method: "POST",
          headers: { "x-principal": JSON.stringify(owner) },
          body: JSON.stringify({ idempotencyKey: "dss-custom-key" }),
        })
      ).status,
    ).toBe(200);
    expect(
      (
        await fetch(`${base}/${linkedId}/commit`, {
          method: "POST",
          headers: { "x-principal": JSON.stringify(owner) },
        })
      ).status,
    ).toBe(200);

    // Direct store edge cases: cross-org read/write, readDssChunkRange missing object & empty range, appendDssChunksTx missing/closed
    const ctx = { service: srv.service, db: srv.db } as never;
    const dssRow: DssStreamRow = {
      id: unlinkedId,
      org_id: orgId,
      actor_id: ownerId,
      target_stream_id: null,
      target_stream_type: null,
      content_type: "text/plain",
      chunk_count: 1,
      byte_count: 1,
      status: "open",
      committed_message_id: null,
      metadata_json: "{}",
      created_at: new Date().toISOString(),
      updated_at: new Date().toISOString(),
      closed_at: null,
    };
    await expect(assertDssReadAccess(dssRow, otherOrgPrincipal, ctx)).rejects.toThrow(PermissionError);
    await expect(assertDssWriteAccess(dssRow, otherOrgPrincipal, ctx)).rejects.toThrow(PermissionError);
    expect(
      await readDssChunkRange(srv.service.storage, {
        orgId,
        streamId: unlinkedId,
        startOffset: 99,
        endOffset: 99,
      }),
    ).toEqual([]);
    await expect(
      appendDssChunksTx(ctx, {
        streamId: "missing-dss-tx",
        orgId,
        chunks: [{ text: "x" }],
        now: new Date().toISOString(),
      }),
    ).rejects.toThrow("stream not found");
    await expect(
      appendDssChunksTx(ctx, {
        streamId: unlinkedId,
        orgId,
        chunks: [{ text: "x" }],
        now: new Date().toISOString(),
      }),
    ).rejects.toThrow("stream is closed");
  });
});
