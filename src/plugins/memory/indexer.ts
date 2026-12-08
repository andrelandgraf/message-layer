import { randomUUID } from "node:crypto";
import { Predicate } from "effect";
import type { PluginRuntimeContext } from "../../plugins.js";
import type { DomainEvent } from "../../types.js";
import { decodeFirstSqlRow, decodeSqlRows } from "../sql-decode.js";
import {
  CountRowSchema,
  MemoryIdRowSchema,
  MemoryRowSchema,
  chunkIntoCandidates,
  contentHash,
  extractKeywords,
  isFiller,
  mapRow,
  normalizeText,
  notifyProviders,
  summarize,
} from "./schemas.js";
import type { MemoryUnit } from "./schemas.js";
import {
  hydrateTextParts,
  loadMemoryById,
  loadSourceMessageIds,
  resolveSourceStream,
} from "./store.js";
import type { ResolvedStream } from "./store.js";

type UpsertCandidateInput = {
  readonly orgId: string;
  readonly streamId: string;
  readonly resolved: ResolvedStream;
  readonly messageId: string;
  readonly actorId: string;
  readonly canonical: string;
  readonly now: string;
};

const insertCandidateUnit = async (
  ctx: PluginRuntimeContext,
  input: UpsertCandidateInput,
  hash: string,
): Promise<MemoryUnit> => {
  const id = randomUUID().replaceAll("-", "");
  const summary = summarize(input.canonical);
  const keywords = extractKeywords(input.canonical);

  await ctx.service.db.query(
    `INSERT INTO memory_units(
        id,org_id,source_stream_id,source_stream_type,source_visibility,
        content_hash,canonical_text,summary,keywords_json,
        created_by_actor_id,promoted,created_at,updated_at
     ) VALUES (?,?,?,?,?,?,?,?,?,?,0,?,?)`,
    [
      id,
      input.orgId,
      input.streamId,
      input.resolved.streamType,
      input.resolved.visibility,
      hash,
      input.canonical,
      summary,
      JSON.stringify(keywords),
      input.actorId,
      input.now,
      input.now,
    ],
  );
  await ctx.service.db.query(
    `INSERT INTO memory_source_messages(memory_id,org_id,message_id,actor_id,created_at)
     VALUES (?,?,?,?,?)
     ON CONFLICT (memory_id, message_id) DO NOTHING`,
    [id, input.orgId, input.messageId, input.actorId, input.now],
  );

  return {
    id,
    orgId: input.orgId,
    sourceStreamId: input.streamId,
    sourceStreamType: input.resolved.streamType,
    sourceVisibility: input.resolved.visibility,
    canonicalText: input.canonical,
    summary,
    keywords,
    createdByActorId: input.actorId,
    sourceMessageIds: [input.messageId],
    promoted: false,
    promotedAt: null,
    promotedByActorId: null,
    promotionSummary: null,
    createdAt: input.now,
    updatedAt: input.now,
  };
};

const upsertCandidateUnit = async (
  ctx: PluginRuntimeContext,
  input: UpsertCandidateInput,
): Promise<MemoryUnit> => {
  const hash = contentHash(input.orgId, input.streamId, input.canonical);

  const existingRes = await ctx.service.db.query(
    "SELECT * FROM memory_units WHERE org_id=? AND source_stream_id=? AND content_hash=?",
    [input.orgId, input.streamId, hash],
  );

  const existing = decodeFirstSqlRow(MemoryRowSchema, existingRes.rows, "memory_units");

  if (existing === null) {
    return insertCandidateUnit(ctx, input, hash);
  }

  await ctx.service.db.query(
    `INSERT INTO memory_source_messages(memory_id,org_id,message_id,actor_id,created_at)
     VALUES (?,?,?,?,?)
     ON CONFLICT (memory_id, message_id) DO NOTHING`,
    [existing.id, input.orgId, input.messageId, input.actorId, input.now],
  );
  await ctx.service.db.query("UPDATE memory_units SET updated_at=? WHERE id=?", [
    input.now,
    existing.id,
  ]);

  const sources = await loadSourceMessageIds(ctx, [existing.id]);

  return mapRow({ ...existing, updated_at: input.now }, sources.get(existing.id) ?? []);
};

export const ingestMessageAppended = async (
  ctx: PluginRuntimeContext,
  event: DomainEvent,
): Promise<void> => {
  const { streamId } = event;
  const messageId = Predicate.isString(event.payload.messageId) ? event.payload.messageId : null;
  const actorId = Predicate.isString(event.payload.actorId) ? event.payload.actorId : null;

  if (streamId === null || messageId === null || actorId === null) {
    return;
  }

  const texts = await hydrateTextParts(ctx, messageId);

  if (texts.length === 0) {
    return;
  }

  const resolved = await resolveSourceStream(ctx, streamId);

  if (resolved === null) {
    return;
  }

  const now = new Date().toISOString();

  const candidates = texts
    .flatMap((rawText) => chunkIntoCandidates(normalizeText(rawText)))
    .filter((candidate) => !isFiller(candidate));

  const newOrUpdated: MemoryUnit[] = [];

  // oxlint-disable-next-line anti-slop-martinfowler/loops -- candidates can share content_hash and must upsert sequentially
  for (const canonical of candidates) {
    // oxlint-disable-next-line no-await-in-loop -- candidates in one message can hash identically and must upsert sequentially
    const unit = await upsertCandidateUnit(ctx, {
      orgId: event.orgId,
      streamId,
      resolved,
      messageId,
      actorId,
      canonical,
      now,
    });

    newOrUpdated.push(unit);
  }

  for (const unit of newOrUpdated) {
    // oxlint-disable-next-line no-await-in-loop -- preserve deterministic provider notification ordering
    await notifyProviders({ kind: "upsert", unit });
  }
};

export const applyPromotion = async (
  ctx: PluginRuntimeContext,
  event: DomainEvent,
): Promise<void> => {
  const memoryId = Predicate.isString(event.payload.memoryId) ? event.payload.memoryId : null;

  if (memoryId === null) {
    return;
  }

  const promotedAt = Predicate.isString(event.payload.promotedAt)
    ? event.payload.promotedAt
    : new Date().toISOString();

  const promotedBy = Predicate.isString(event.payload.promotedByActorId)
    ? event.payload.promotedByActorId
    : null;

  const summary = Predicate.isString(event.payload.summary) ? event.payload.summary : null;

  await ctx.service.db.query(
    `UPDATE memory_units
        SET promoted=1, promoted_at=?, promoted_by_actor_id=?, promotion_summary=?, updated_at=?
      WHERE id=? AND org_id=?`,
    [promotedAt, promotedBy, summary, promotedAt, memoryId, event.orgId],
  );

  const unit = await loadMemoryById(ctx, event.orgId, memoryId);

  if (unit !== null) {
    await notifyProviders({ kind: "upsert", unit });
  }
};

const reconcileUnitAfterRedaction = async (
  ctx: PluginRuntimeContext,
  orgId: string,
  memoryId: string,
): Promise<void> => {
  const remRes = await ctx.service.db.query(
    "SELECT COUNT(*) AS n FROM memory_source_messages WHERE memory_id=?",
    [memoryId],
  );

  const remRow = decodeFirstSqlRow(CountRowSchema, remRes.rows, "memory_source_messages");
  const count = remRow === null ? 0 : Number(remRow.n);

  if (count === 0) {
    await ctx.service.db.query("DELETE FROM memory_units WHERE id=? AND org_id=?", [
      memoryId,
      orgId,
    ]);
    await notifyProviders({ kind: "delete", orgId, memoryId });

    return;
  }

  const unit = await loadMemoryById(ctx, orgId, memoryId);

  if (unit !== null) {
    await notifyProviders({ kind: "upsert", unit });
  }
};

export const applyMessageRedaction = async (
  ctx: PluginRuntimeContext,
  event: DomainEvent,
): Promise<void> => {
  const messageId = Predicate.isString(event.payload.messageId) ? event.payload.messageId : null;

  if (messageId === null) {
    return;
  }

  const linkedRes = await ctx.service.db.query(
    "SELECT memory_id FROM memory_source_messages WHERE message_id=? AND org_id=?",
    [messageId, event.orgId],
  );

  const linked = decodeSqlRows(MemoryIdRowSchema, linkedRes.rows, "memory_source_messages");

  if (linked.length === 0) {
    return;
  }

  await ctx.service.db.query(
    "DELETE FROM memory_source_messages WHERE message_id=? AND org_id=?",
    [messageId, event.orgId],
  );

  await Promise.all(
    linked.map(async (row) => reconcileUnitAfterRedaction(ctx, event.orgId, row.memory_id)),
  );
};
