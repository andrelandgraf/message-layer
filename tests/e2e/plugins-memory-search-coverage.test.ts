import { afterEach, describe, expect, it } from "vitest";
import { applyMessageRedaction, applyPromotion, ingestMessageAppended } from "../../src/plugins/memory/indexer.js";
import {
  chunkIntoCandidates,
  clampLimit,
  extractKeywords,
  extractTextFromPayload,
  highlightMatches,
  mapRow,
  scoreUnit,
  summarize,
  type MemoryRow,
  type MemoryUnit,
} from "../../src/plugins/memory/schemas.js";
import {
  hydrateTextParts,
  listMemoryRowsForStream,
  listPromotedMemoryRows,
  loadSourceMessageIds,
  resolveSourceStream,
  visibleStreamIdsFor,
} from "../../src/plugins/memory/store.js";
import { _internals as searchInternals } from "../../src/plugins/search.js";
import {
  backfillExisting,
  handleSearchBusEvent,
  indexActor,
  indexChannelById,
  indexMessage,
  indexThreadById,
  upsertDocument,
} from "../../src/plugins/search/indexer.js";
import { isVisibleToPrincipal } from "../../src/plugins/search/routes.js";
import {
  extractTextPayload,
  parseCsv,
  rowToHit,
  scoreDoc,
  tokenize,
  type SearchDocumentRow,
} from "../../src/plugins/search/schemas.js";
import { startServer } from "../../src/server-runtime.js";
import { NotFoundError, PermissionError, ValidationError, type Principal } from "../../src/types.js";

const cleanups: Array<() => Promise<void>> = [];

afterEach(async () => {
  while (cleanups.length > 0) {
    const fn = cleanups.pop();
    if (fn) {
      await fn();
    }
  }
});

describe("Wave 4B: memory & search full branch coverage", () => {
  it("covers memory schemas, store, indexer, and routes edge cases", async () => {
    // Pure schema helpers
    expect(chunkIntoCandidates("short text")).toEqual(["short text"]);
    const longMultiSentence = Array.from(
      { length: 10 },
      (_, i) => `Sentence number ${i} is sufficiently long to exceed two hundred eighty chars easily.`,
    ).join(" ");
    expect(chunkIntoCandidates(longMultiSentence)).toHaveLength(8);
    expect(summarize("short")).toBe("short");
    expect(summarize("a".repeat(200)).endsWith("…")).toBe(true);
    expect(
      extractKeywords(
        "alpha beta gamma delta epsilon zeta eta theta iota kappa lambda omicron rho sigma tau upsilon phi chi psi omega",
      ),
    ).toHaveLength(16);

    const badKeywordsRow: MemoryRow = {
      id: "m1",
      org_id: "o1",
      source_stream_id: "s1",
      source_stream_type: "channel",
      source_visibility: "public",
      content_hash: "h1",
      canonical_text: "Prefix match zebra-token and second match foo bar baz qux quux",
      summary: "sum",
      keywords_json: "not-json",
      created_by_actor_id: "a1",
      promoted: 0,
      promoted_at: null,
      promoted_by_actor_id: null,
      promotion_summary: null,
      created_at: new Date().toISOString(),
      updated_at: new Date().toISOString(),
    };
    const mapped = mapRow(badKeywordsRow, []);
    expect(mapped.keywords).toEqual([]);
    expect(scoreUnit(mapped, [])).toBe(0);

    const richUnit: MemoryUnit = {
      ...mapped,
      keywords: ["deploy", "rollout-plan", "short"],
      canonicalText: `${"x".repeat(40)} deploy alpha beta gamma delta rollout-plan`,
    };
    // exact keyword (+5), prefix kw.startsWith(token) (+2), token.startsWith(kw) (+2), word boundary (+3), non-match
    expect(scoreUnit(richUnit, ["deploy", "rollout", "shortened", "alpha", "nomatch"])).toBeGreaterThan(10);
    expect(scoreUnit(richUnit, ["zzznone"])).toBe(0);

    expect(highlightMatches(richUnit.canonicalText, [])).toEqual([]);
    const hl = highlightMatches(richUnit.canonicalText, [
      "missing",
      "deploy",
      "alpha",
      "beta",
      "gamma",
    ]);
    expect(hl).toHaveLength(3);
    expect(hl[0]?.startsWith("…")).toBe(true);
    expect(highlightMatches("deploy starts at index zero", ["deploy"])[0]?.startsWith("…")).toBe(false);

    expect(clampLimit(undefined)).toBe(20);
    expect(clampLimit("abc")).toBe(20);
    expect(clampLimit("-5")).toBe(20);
    expect(clampLimit("500")).toBe(100);
    expect(clampLimit("5")).toBe(5);

    expect(extractTextFromPayload(null)).toBeNull();
    expect(extractTextFromPayload("")).toBeNull();
    expect(extractTextFromPayload("{invalid")).toBeNull();
    expect(extractTextFromPayload(JSON.stringify({ text: "   " }))).toBeNull();
    expect(extractTextFromPayload(JSON.stringify({ text: "valid" }))).toBe("valid");

    // Full server for store, indexer, routes
    const srv = await startServer({
      port: 0,
      config: {
        port: 0,
        storage: { adapter: "pglite", path: "memory://" },
        artifacts: { kind: "memory" },
        plugins: ["memory"],
      },
      logger: () => undefined,
    });
    cleanups.push(() => srv.close());

    const orgId = await srv.service.createOrg("Mem Org");
    const emptyOrgId = await srv.service.createOrg("Empty Mem Org");
    const adminId = await srv.service.createActor(orgId, "human", "Admin");
    const emptyOrgActorId = await srv.service.createActor(emptyOrgId, "human", "Solo");
    const outsiderId = await srv.service.createActor(emptyOrgId, "human", "Outsider");
    const nonMemberId = await srv.service.createActor(orgId, "human", "NonMember");

    const admin: Principal = {
      actorId: adminId,
      orgId,
      scopes: [
        "org:admin",
        "channel:create",
        "channel:admin",
        "thread:create",
        "message:append",
        "message:redact",
        "memory:promote",
      ],
      provider: "test",
    };
    const nonMember: Principal = {
      actorId: nonMemberId,
      orgId,
      scopes: [],
      provider: "test",
    };
    const emptyActor: Principal = {
      actorId: emptyOrgActorId,
      orgId: emptyOrgId,
      scopes: [],
      provider: "test",
    };
    const forgedOutsider: Principal = {
      actorId: outsiderId,
      orgId,
      scopes: ["org:admin"],
      provider: "test",
    };

    const pubCh = await srv.service.createChannel(admin, "general", "public");
    const privCh = await srv.service.createChannel(admin, "secret", "private");

    // Non-text part + text part; thread memory indexed; duplicate canonical text links two messages
    const m1 = await srv.service.appendMessage(admin, {
      streamId: privCh,
      streamType: "channel",
      idempotencyKey: "mem-m1",
      parts: [
        { type: "mention", payload: { actorId: adminId } },
        { type: "text", payload: { text: "Shared decision about database partitioning." } },
      ],
    });
    const m2 = await srv.service.appendMessage(admin, {
      streamId: privCh,
      streamType: "channel",
      idempotencyKey: "mem-m2",
      parts: [{ type: "text", payload: { text: "Shared decision about database partitioning." } }],
    });
    const th = await srv.service.createThread(admin, privCh, m1.messageId, "private");
    await srv.service.appendMessage(admin, {
      streamId: th,
      streamType: "thread",
      idempotencyKey: "mem-m3",
      parts: [{ type: "text", payload: { text: "Thread follow-up decision regarding backups." } }],
    });
    await srv.service.appendMessage(admin, {
      streamId: pubCh,
      streamType: "channel",
      idempotencyKey: "mem-m4",
      parts: [{ type: "text", payload: { text: "Public memory entry for search listing." } }],
    });

    // Direct store & indexer edge branches
    const fakeCtx = { service: srv.service, db: srv.db } as never;
    await srv.db.query(
      "INSERT INTO message_parts(id,message_id,part_index,part_type,payload_json) VALUES (?,?,?,?,?)",
      ["mem_blank_text_part", m1.messageId, 99, "text", "{}"],
    );
    expect((await hydrateTextParts(fakeCtx, m1.messageId)).length).toBeGreaterThan(0);
    expect((await loadSourceMessageIds(fakeCtx, [])).size).toBe(0);
    expect(await resolveSourceStream(fakeCtx, "nonexistent-stream")).toBeNull();
    expect(await resolveSourceStream(fakeCtx, th)).toEqual({
      visibility: "private",
      streamType: "thread",
    });

    // visibleStreamIdsFor: streamIdFilter denied -> [], non-PermissionError rethrows, org with 0 channels -> []
    expect(await visibleStreamIdsFor(fakeCtx, nonMember, privCh)).toEqual([]);
    expect(await visibleStreamIdsFor(fakeCtx, emptyActor, null)).toEqual([]);
    await expect(
      visibleStreamIdsFor(
        {
          service: {
            assertCanReadStream: async () => {
              throw new Error("boom-db");
            },
          },
        } as never,
        admin,
        privCh,
      ),
    ).rejects.toThrow("boom-db");

    // Memory unit with no source_messages rows exercises `sources.get(id) ?? []` fallback
    await srv.db.query(
      `INSERT INTO memory_units(
         id,org_id,source_stream_id,source_stream_type,source_visibility,
         content_hash,canonical_text,summary,keywords_json,
         created_by_actor_id,promoted,promoted_at,created_at,updated_at
       ) VALUES (?,?,?,?,?,?,?,?,?,?,1,?,?,?)`,
      [
        "orphan_mem",
        orgId,
        pubCh,
        "channel",
        "public",
        "hash-orphan",
        "Orphan memory without source links",
        "Orphan memory",
        '["orphan"]',
        adminId,
        new Date().toISOString(),
        new Date().toISOString(),
        new Date().toISOString(),
      ],
    );
    expect((await listMemoryRowsForStream(fakeCtx, orgId, pubCh)).some((u) => u.id === "orphan_mem")).toBe(true);
    expect((await listPromotedMemoryRows(fakeCtx, orgId)).some((u) => u.id === "orphan_mem")).toBe(true);

    // Indexer malformed/missing events
    await ingestMessageAppended(fakeCtx, {
      orgId,
      streamId: null,
      streamSeq: null,
      type: "message.appended",
      payload: {},
      createdAt: new Date().toISOString(),
    });
    await ingestMessageAppended(fakeCtx, {
      orgId,
      streamId: privCh,
      streamSeq: 99,
      type: "message.appended",
      payload: { messageId: "no-parts-msg", actorId: adminId },
      createdAt: new Date().toISOString(),
    });
    // message with text parts but unknown streamId
    await ingestMessageAppended(fakeCtx, {
      orgId,
      streamId: "missing-stream",
      streamSeq: 99,
      type: "message.appended",
      payload: { messageId: m1.messageId, actorId: adminId },
      createdAt: new Date().toISOString(),
    });
    // Duplicate upsert when source_messages missing (exercises `sources.get(existing.id) ?? []`)
    await srv.db.query("DELETE FROM memory_source_messages WHERE memory_id=?", ["orphan_mem"]);

    // applyPromotion missing memoryId, missing optional fields, and non-existent memoryId
    await applyPromotion(fakeCtx, {
      orgId,
      streamId: null,
      streamSeq: null,
      type: "memory.promoted",
      payload: {},
      createdAt: new Date().toISOString(),
    });
    await applyPromotion(fakeCtx, {
      orgId,
      streamId: null,
      streamSeq: null,
      type: "memory.promoted",
      payload: { memoryId: "nonexistent-mem" },
      createdAt: new Date().toISOString(),
    });

    // applyMessageRedaction: missing messageId, unlinked messageId, and partial redaction (2 -> 1 remaining source!)
    await applyMessageRedaction(fakeCtx, {
      orgId,
      streamId: null,
      streamSeq: null,
      type: "message.redacted",
      payload: {},
      createdAt: new Date().toISOString(),
    });
    await applyMessageRedaction(fakeCtx, {
      orgId,
      streamId: null,
      streamSeq: null,
      type: "message.redacted",
      payload: { messageId: "unlinked-msg" },
      createdAt: new Date().toISOString(),
    });
    // Redact m1 (leaves m2 linked -> exercises reconcileUnitAfterRedaction count > 0 + loadMemoryById !== null)
    await srv.service.redactMessage(admin, m1.messageId, "partial");
    // Redact m2 (now count === 0 -> deletes unit)
    await srv.service.redactMessage(admin, m2.messageId, "full");

    // Count row missing (empty rows from COUNT query) + unit missing after partial redaction
    await applyMessageRedaction(
      {
        service: {
          db: {
            query: async (sql: string) => {
              if (sql.includes("SELECT memory_id FROM memory_source_messages")) {
                return { rows: [{ memory_id: "ghost1" }, { memory_id: "ghost2" }] };
              }
              if (sql.includes("SELECT COUNT(*)")) {
                return { rows: [] }; // remRow === null -> count = 0
              }
              return { rows: [] };
            },
          },
        },
      } as never,
      {
        orgId,
        streamId: null,
        streamSeq: null,
        type: "message.redacted",
        payload: { messageId: "m-ghost" },
        createdAt: new Date().toISOString(),
      },
    );
    await applyMessageRedaction(
      {
        service: {
          db: {
            query: async (sql: string) => {
              if (sql.includes("SELECT memory_id FROM memory_source_messages")) {
                return { rows: [{ memory_id: "ghost-partial" }] };
              }
              if (sql.includes("SELECT COUNT(*)")) {
                return { rows: [{ n: 1 }] };
              }
              return { rows: [] }; // loadMemoryById returns null
            },
          },
        },
      } as never,
      {
        orgId,
        streamId: null,
        streamSeq: null,
        type: "message.redacted",
        payload: { messageId: "m-ghost-2" },
        createdAt: new Date().toISOString(),
      },
    );

    // HTTP routes edge cases: 401s on all 4 routes
    expect((await fetch(`${srv.address}/v1/memory`)).status).toBe(401);
    expect((await fetch(`${srv.address}/v1/memory/search?q=test`)).status).toBe(401);
    expect((await fetch(`${srv.address}/v1/memory/m1`)).status).toBe(401);
    expect((await fetch(`${srv.address}/v1/memory/m1/promote`, { method: "POST" })).status).toBe(401);

    // GET /v1/memory: 400 missing streamId & promoted, 403 streamId denied, 403 promoted as outsider, streamId + promoted=true filter
    expect(
      (await fetch(`${srv.address}/v1/memory`, { headers: { "x-principal": JSON.stringify(admin) } }))
        .status,
    ).toBe(400);
    expect(
      (
        await fetch(`${srv.address}/v1/memory?streamId=${privCh}`, {
          headers: { "x-principal": JSON.stringify(nonMember) },
        })
      ).status,
    ).toBe(403);
    expect(
      (
        await fetch(`${srv.address}/v1/memory?streamId=${pubCh}&promoted=true`, {
          headers: { "x-principal": JSON.stringify(admin) },
        })
      ).status,
    ).toBe(200);
    expect(
      (
        await fetch(`${srv.address}/v1/memory?promoted=true`, {
          headers: { "x-principal": JSON.stringify(admin) },
        })
      ).status,
    ).toBe(200);
    expect(
      (
        await fetch(`${srv.address}/v1/memory?promoted=true`, {
          headers: { "x-principal": JSON.stringify(forgedOutsider) },
        })
      ).status,
    ).toBe(403);
    expect(
      (
        await fetch(`${srv.address}/v1/memory/search?q=memory&streamId=${pubCh}`, {
          headers: { "x-principal": JSON.stringify(admin) },
        })
      ).status,
    ).toBe(200);

    // GET /v1/memory/search: 400 empty q, 403 outsider, 200 with multiple ranked hits & sort
    expect(
      (
        await fetch(`${srv.address}/v1/memory/search`, {
          headers: { "x-principal": JSON.stringify(admin) },
        })
      ).status,
    ).toBe(400);
    const searchMulti = await fetch(`${srv.address}/v1/memory/search?q=memory`, {
      headers: { "x-principal": JSON.stringify(admin) },
    });
    expect(searchMulti.status).toBe(200);
    expect(((await searchMulti.json()) as { hits: unknown[] }).hits.length).toBeGreaterThanOrEqual(2);

    // GET /v1/memory/:id: 404, 200 promoted, 403 promoted outsider, 403 unpromoted private nonMember
    expect(
      (
        await fetch(`${srv.address}/v1/memory/missing-id`, {
          headers: { "x-principal": JSON.stringify(admin) },
        })
      ).status,
    ).toBe(404);
    expect(
      (
        await fetch(`${srv.address}/v1/memory/orphan_mem`, {
          headers: { "x-principal": JSON.stringify(admin) },
        })
      ).status,
    ).toBe(200);
    expect(
      (
        await fetch(`${srv.address}/v1/memory/orphan_mem`, {
          headers: { "x-principal": JSON.stringify(forgedOutsider) },
        })
      ).status,
    ).toBe(403);

    const thUnitsRes = await fetch(`${srv.address}/v1/memory?streamId=${th}`, {
      headers: { "x-principal": JSON.stringify(admin) },
    });
    const thUnitId = ((await thUnitsRes.json()) as { units: { id: string }[] }).units[0]!.id;
    expect(
      (
        await fetch(`${srv.address}/v1/memory/${thUnitId}`, {
          headers: { "x-principal": JSON.stringify(nonMember) },
        })
      ).status,
    ).toBe(403);

    // POST /v1/memory/:id/promote: 404, 400 invalid JSON, 200 empty body, 200 idempotent already-promoted, 403 non-admin
    expect(
      (
        await fetch(`${srv.address}/v1/memory/missing-id/promote`, {
          method: "POST",
          headers: { "x-principal": JSON.stringify(admin) },
        })
      ).status,
    ).toBe(404);
    expect(
      (
        await fetch(`${srv.address}/v1/memory/${thUnitId}/promote`, {
          method: "POST",
          headers: { "x-principal": JSON.stringify(admin) },
          body: "{bad-json",
        })
      ).status,
    ).toBe(400);
    expect(
      (
        await fetch(`${srv.address}/v1/memory/${thUnitId}/promote`, {
          method: "POST",
          headers: { "x-principal": JSON.stringify(nonMember) },
        })
      ).status,
    ).toBe(403);
    // Empty body promotion succeeds
    expect(
      (
        await fetch(`${srv.address}/v1/memory/${thUnitId}/promote`, {
          method: "POST",
          headers: { "x-principal": JSON.stringify(admin) },
        })
      ).status,
    ).toBe(200);
    // Already-promoted returns 200 idempotently
    expect(
      (
        await fetch(`${srv.address}/v1/memory/${thUnitId}/promote`, {
          method: "POST",
          headers: { "x-principal": JSON.stringify(admin) },
        })
      ).status,
    ).toBe(200);

    // Error mapping branches in memory routes: NotFoundError (404), ValidationError (400), generic Error (500), non-Error (500), updated ?? unit fallback
    let errorMode: "notfound" | "validation" | "generic" | "nonerror" | "updated-null" = "notfound";
    const errSrv = await startServer({
      port: 0,
      config: {
        port: 0,
        storage: { adapter: "pglite", path: "memory://" },
        artifacts: { kind: "memory" },
        plugins: ["memory"],
      },
      logger: () => undefined,
    });
    cleanups.push(() => errSrv.close());

    const origAssert = errSrv.service.assertCanReadStream.bind(errSrv.service);
    errSrv.service.assertCanReadStream = async () => {
      if (errorMode === "notfound") throw new NotFoundError("nf");
      if (errorMode === "validation") throw new ValidationError("val");
      if (errorMode === "generic") throw new Error("gen");
      throw "raw-str-err";
    };
    for (const [mode, expectedStatus] of [
      ["notfound", 404],
      ["validation", 400],
      ["generic", 500],
      ["nonerror", 500],
    ] as const) {
      errorMode = mode;
      const r = await fetch(`${errSrv.address}/v1/memory?streamId=s1`, {
        headers: { "x-principal": JSON.stringify(admin) },
      });
      expect(r.status).toBe(expectedStatus);
    }
    errSrv.service.assertCanReadStream = origAssert;

    // Promote where post-promote loadMemoryById returns null -> exercises `updated ?? unit`
    const eOrg = await errSrv.service.createOrg("EOrg");
    const eAdmId = await errSrv.service.createActor(eOrg, "human", "EAdm");
    const eAdm: Principal = {
      actorId: eAdmId,
      orgId: eOrg,
      scopes: ["org:admin", "channel:create", "message:append", "memory:promote"],
      provider: "test",
    };
    const eCh = await errSrv.service.createChannel(eAdm, "ec", "public");
    await errSrv.service.appendMessage(eAdm, {
      streamId: eCh,
      streamType: "channel",
      idempotencyKey: "mem-e1",
      parts: [{ type: "text", payload: { text: "Memory unit deleted right after promote" } }],
    });
    const eUnits = (
      (await (
        await fetch(`${errSrv.address}/v1/memory?streamId=${eCh}`, {
          headers: { "x-principal": JSON.stringify(eAdm) },
        })
      ).json()) as { units: { id: string }[] }
    ).units;
    const origPromote = errSrv.service.recordMemoryPromotion.bind(errSrv.service);
    errSrv.service.recordMemoryPromotion = async (p, input) => {
      await origPromote(p, input);
      await errSrv.db.query("DELETE FROM memory_units WHERE id=?", [input.memoryId]);
    };
    const promNullRes = await fetch(`${errSrv.address}/v1/memory/${eUnits[0]!.id}/promote`, {
      method: "POST",
      headers: { "x-principal": JSON.stringify(eAdm) },
    });
    expect(promNullRes.status).toBe(200);
  });

  it("covers search plugin, schemas, indexer, backfill, and routes edge cases", async () => {
    // _internals & pure schema helpers
    expect(searchInternals.randomId()).toHaveLength(32);
    expect(
      tokenize(
        Array.from({ length: 40 }, (_, i) => `word${i}`).join(" "),
      ),
    ).toHaveLength(32);

    expect(parseCsv(undefined)).toBeUndefined();
    expect(parseCsv("")).toBeUndefined();
    expect(parseCsv("actor, , channel")).toEqual(["actor", "channel"]);

    expect(extractTextPayload(null)).toBeNull();
    expect(extractTextPayload("")).toBeNull();
    expect(extractTextPayload("{invalid")).toBeNull();
    expect(extractTextPayload(JSON.stringify({ n: 1 }))).toBeNull();
    expect(extractTextPayload(JSON.stringify({ text: "hello" }))).toBe("hello");

    const nowIso = new Date().toISOString();
    const row: SearchDocumentRow = {
      id: "doc1",
      org_id: "o1",
      entity_type: "message",
      entity_id: "e1",
      source_stream_id: "s1",
      source_stream_type: "channel",
      source_visibility: "public",
      promoted: 0,
      title: "exact",
      body: `${"b".repeat(40)} exact alpha beta gamma delta ${"c".repeat(160)}`,
      keywords_json: "invalid-json",
      actor_type: null,
      metadata_json: "invalid-json",
      created_at: nowIso,
      updated_at: nowIso,
    };
    const scored = scoreDoc(row, ["exact", "ex", "act", "alpha", "beta", "gamma", "nomatch"]);
    expect(scored.score).toBeGreaterThan(0);
    expect(scored.highlights).toHaveLength(3);
    expect(scored.highlights[0]?.startsWith("…")).toBe(true);
    const hit = rowToHit(scored);
    expect(hit.metadata).toEqual({});
    expect(hit.snippet.endsWith("…")).toBe(true);

    // Prefix keyword match (kw.startsWith & token.startsWith) + highlight at index 0
    const row2: SearchDocumentRow = {
      ...row,
      title: "different",
      body: "rollout-plan begins here",
      keywords_json: JSON.stringify(["rollout-plan", "short"]),
      metadata_json: JSON.stringify({ ok: true }),
    };
    const scored2 = scoreDoc(row2, ["rollout", "shortened"]);
    expect(scored2.score).toBeGreaterThan(0);
    expect(scored2.highlights[0]?.startsWith("…")).toBe(false);

    // Pre-populate a DB BEFORE starting searchPlugin so backfillExisting runs across actors, channels, threads, messages (incl redacted)
    const preSrv = await startServer({
      port: 0,
      config: {
        port: 0,
        storage: { adapter: "pglite", path: "memory://" },
        artifacts: { kind: "memory" },
        plugins: [],
      },
      logger: () => undefined,
    });
    const orgId = await preSrv.service.createOrg("Search Org");
    const otherOrgId = await preSrv.service.createOrg("Other Search Org");
    const adminId = await preSrv.service.createActor(orgId, "human", "Alice");
    const agentId = await preSrv.service.createActor(orgId, "agent", "BotAlpha");
    const outsiderId = await preSrv.service.createActor(otherOrgId, "human", "Outsider");
    const admin: Principal = {
      actorId: adminId,
      orgId,
      scopes: [
        "org:admin",
        "channel:create",
        "channel:admin",
        "thread:create",
        "message:append",
        "message:redact",
        "memory:promote",
      ],
      provider: "test",
    };
    const outsider: Principal = {
      actorId: outsiderId,
      orgId,
      scopes: [],
      provider: "test",
    };

    const pubCh = await preSrv.service.createChannel(admin, "general", "public");
    // Message with non-text part first, then long text (>80 chars)
    const longMsg = await preSrv.service.appendMessage(admin, {
      streamId: pubCh,
      streamType: "channel",
      idempotencyKey: "srch-m1",
      parts: [
        { type: "mention", payload: { actorId: adminId } },
        { type: "text", payload: { text: "A".repeat(90) + " searchable-long-token" } },
      ],
    });
    // Message with ONLY non-text part -> parent of a thread exercises fallback `thread <id>` title!
    const fileOnlyMsg = await preSrv.service.appendMessage(admin, {
      streamId: pubCh,
      streamType: "channel",
      idempotencyKey: "srch-m2",
      parts: [{ type: "mention", payload: { actorId: adminId } }],
    });
    const thNoText = await preSrv.service.createThread(admin, pubCh, fileOnlyMsg.messageId, "public");
    await preSrv.service.appendMessage(admin, {
      streamId: thNoText,
      streamType: "thread",
      idempotencyKey: "srch-m3",
      parts: [{ type: "text", payload: { text: "Thread message for backfill" } }],
    });
    // Redacted message skipped during backfill
    const redactedMsg = await preSrv.service.appendMessage(admin, {
      streamId: pubCh,
      streamType: "channel",
      idempotencyKey: "srch-m4",
      parts: [{ type: "text", payload: { text: "Secret redacted before backfill" } }],
    });
    await preSrv.service.redactMessage(admin, redactedMsg.messageId, "hide");

    // Start a second server sharing the SAME pre-populated DB with memory + search plugins!
    const srv = await startServer({
      port: 0,
      db: preSrv.db,
      config: {
        port: 0,
        storage: { adapter: "pglite", path: "memory://" },
        artifacts: { kind: "memory" },
        plugins: ["memory", "search"],
      },
      logger: () => undefined,
    });
    cleanups.push(async () => {
      await srv.close();
      await preSrv.close();
    });

    const ctx = { service: srv.service, db: srv.db } as never;

    // Re-running backfill exercises upsertDocument UPDATE branch (existing.rows.length > 0)
    await backfillExisting(ctx);
    // Missing entity lookups in indexer
    await indexActor(ctx, orgId, "missing-actor");
    await indexChannelById(ctx, orgId, "missing-channel");
    await indexThreadById(ctx, orgId, "missing-thread");
    // indexMessage edge cases: null streamId, missing payload fields, non-text message, unknown stream fallback visibility
    await indexMessage(ctx, {
      orgId,
      streamId: null,
      streamSeq: null,
      type: "message.appended",
      payload: {},
      createdAt: nowIso,
    });
    await indexMessage(ctx, {
      orgId,
      streamId: pubCh,
      streamSeq: 1,
      type: "message.appended",
      payload: {},
      createdAt: nowIso,
    });
    await indexMessage(ctx, {
      orgId,
      streamId: pubCh,
      streamSeq: 1,
      type: "message.appended",
      payload: { messageId: longMsg.messageId, actorId: adminId, streamType: "invalid" },
      createdAt: nowIso,
    });
    // Text part whose payload_json has no `text` field exercises `if (text !== null)` false branch
    await srv.db.query(
      "INSERT INTO message_parts(id,message_id,part_index,part_type,payload_json) VALUES (?,?,?,?,?)",
      ["empty_text_part", fileOnlyMsg.messageId, 99, "text", "{}"],
    );
    await indexMessage(ctx, {
      orgId,
      streamId: pubCh,
      streamSeq: 1,
      type: "message.appended",
      payload: { messageId: fileOnlyMsg.messageId, actorId: adminId, streamType: "channel" },
      createdAt: nowIso,
    });
    await indexMessage(ctx, {
      orgId,
      streamId: "deleted-stream-id",
      streamSeq: 1,
      type: "message.appended",
      payload: { messageId: longMsg.messageId, actorId: adminId, streamType: "channel" },
      createdAt: nowIso,
    });
    // Upsert INSERT + UPDATE with undefined optional metadata/actorType AND promoted=true
    const syntheticDoc = {
      orgId,
      entityType: "channel" as const,
      entityId: "synthetic-ch",
      sourceStreamId: null,
      sourceStreamType: null,
      sourceVisibility: null,
      promoted: true,
      title: "Synthetic",
      body: "Synthetic body",
    };
    await upsertDocument(ctx, syntheticDoc);
    await upsertDocument(ctx, syntheticDoc);
    await upsertDocument(ctx, { ...syntheticDoc, entityId: "synthetic-ch-2", promoted: false, actorType: "human", metadata: { k: 1 } });
    await upsertDocument(ctx, { ...syntheticDoc, entityId: "synthetic-ch-2", promoted: false, actorType: "human", metadata: { k: 2 } });
    // handleSearchBusEvent unknown event type
    await handleSearchBusEvent(ctx, {
      orgId,
      streamId: null,
      streamSeq: null,
      type: "org.created",
      payload: {},
      createdAt: nowIso,
    });

    // isVisibleToPrincipal direct defense-in-depth branches
    expect(
      await isVisibleToPrincipal(ctx, admin, { ...row, org_id: "different-org" }),
    ).toBe(false);
    expect(
      await isVisibleToPrincipal(ctx, admin, {
        ...row,
        org_id: orgId,
        source_stream_id: null,
        source_stream_type: null,
      }),
    ).toBe(false);
    expect(
      await isVisibleToPrincipal(ctx, admin, {
        ...row,
        org_id: orgId,
        source_stream_id: "nonexistent-stream",
        source_stream_type: "channel",
      }),
    ).toBe(false);
    await expect(
      isVisibleToPrincipal(
        {
          service: {
            assertCanReadStream: async () => {
              throw new Error("unexpected-search-err");
            },
          },
        } as never,
        admin,
        { ...row, org_id: orgId },
      ),
    ).rejects.toThrow("unexpected-search-err");

    // Memory redaction deletes memory doc in search via registerMemoryIndexProvider("delete")
    const memMsg = await srv.service.appendMessage(admin, {
      streamId: pubCh,
      streamType: "channel",
      idempotencyKey: "srch-m5",
      parts: [{ type: "text", payload: { text: "Temporary search-indexed memory item." } }],
    });
    // Wait briefly for async bus indexing before redacting so memory unit exists and triggers provider delete
    for (let i = 0; i < 20; i += 1) {
      const check = await srv.db.query("SELECT 1 FROM memory_source_messages WHERE message_id=?", [
        memMsg.messageId,
      ]);
      if (check.rows.length > 0) break;
      await new Promise((r) => setTimeout(r, 10));
    }
    await srv.service.redactMessage(admin, memMsg.messageId, "cleanup");
    for (let i = 0; i < 20; i += 1) {
      const check = await srv.db.query("SELECT 1 FROM memory_source_messages WHERE message_id=?", [
        memMsg.messageId,
      ]);
      if (check.rows.length === 0) break;
      await new Promise((r) => setTimeout(r, 10));
    }

    // HTTP /v1/search & /v1/search/suggest edge cases
    expect((await fetch(`${srv.address}/v1/search?q=Alice`)).status).toBe(401);
    expect((await fetch(`${srv.address}/v1/search/suggest?q=Alice`)).status).toBe(401);
    expect(
      (await fetch(`${srv.address}/v1/search`, { headers: { "x-principal": JSON.stringify(admin) } }))
        .status,
    ).toBe(400);
    expect(
      (
        await fetch(`${srv.address}/v1/search/suggest`, {
          headers: { "x-principal": JSON.stringify(admin) },
        })
      ).status,
    ).toBe(400);
    expect(
      (
        await fetch(`${srv.address}/v1/search?q=Alice`, {
          headers: { "x-principal": JSON.stringify(outsider) },
        })
      ).status,
    ).toBe(403);
    expect(
      (
        await fetch(`${srv.address}/v1/search/suggest?q=Alice`, {
          headers: { "x-principal": JSON.stringify(outsider) },
        })
      ).status,
    ).toBe(403);

    // Search with entityTypes, actorType (valid & invalid), streamId, limit
    const filteredRes = await fetch(
      `${srv.address}/v1/search?q=BotAlpha&entityTypes=actor&actorType=agent&limit=5`,
      { headers: { "x-principal": JSON.stringify(admin) } },
    );
    expect(filteredRes.status).toBe(200);
    const filteredBody = (await filteredRes.json()) as { hits: { entityId: string }[] };
    expect(filteredBody.hits.some((h) => h.entityId === agentId)).toBe(true);

    const invalidActorTypeRes = await fetch(
      `${srv.address}/v1/search?q=general&actorType=invalid&streamId=${pubCh}`,
      { headers: { "x-principal": JSON.stringify(admin) } },
    );
    expect(invalidActorTypeRes.status).toBe(200);

    // Suggest with limit=1 exercises early stop (`visible.length >= options.maxResults`)
    const suggestRes = await fetch(`${srv.address}/v1/search/suggest?q=a&limit=1`, {
      headers: { "x-principal": JSON.stringify(admin) },
    });
    expect(suggestRes.status).toBe(200);
    // Suggest with explicit matching query and limit=1
    const suggestHitRes = await fetch(`${srv.address}/v1/search/suggest?q=al&limit=1`, {
      headers: { "x-principal": JSON.stringify(admin) },
    });
    expect(suggestHitRes.status).toBe(200);
    expect(((await suggestHitRes.json()) as { suggestions: unknown[] }).suggestions).toHaveLength(1);
  });
});
