import type { PluginRuntimeContext } from "../../plugins.js";
import { PermissionError } from "../../types.js";
import type { Principal } from "../../types.js";
import { decodeFirstSqlRow, decodeSqlRows } from "../sql-decode.js";
import {
  IdRowSchema,
  MemoryRowSchema,
  MessagePartRowSchema,
  SourceMessageRowSchema,
  VisibilityRowSchema,
  extractTextFromPayload,
  mapRow,
} from "./schemas.js";
import type { MemoryUnit } from "./schemas.js";

export type ResolvedStream = {
  readonly visibility: "private" | "public";
  readonly streamType: "channel" | "thread";
};

export const loadSourceMessageIds = async (
  ctx: PluginRuntimeContext,
  memoryIds: readonly string[],
): Promise<Map<string, string[]>> => {
  const out = new Map<string, string[]>();

  if (memoryIds.length === 0) {
    return out;
  }

  const placeholders = memoryIds.map(() => "?").join(",");

  const res = await ctx.service.db.query(
    `SELECT memory_id, message_id FROM memory_source_messages WHERE memory_id IN (${placeholders}) ORDER BY created_at ASC`,
    [...memoryIds],
  );

  const rows = decodeSqlRows(SourceMessageRowSchema, res.rows, "memory_source_messages");
  const grouped = Map.groupBy(rows, (row) => row.memory_id);

  return new Map(
    [...grouped.entries()].map(([memoryId, items]) => [
      memoryId,
      items.map((item) => item.message_id),
    ]),
  );
};

export const listMemoryRowsForStream = async (
  ctx: PluginRuntimeContext,
  orgId: string,
  streamId: string,
): Promise<MemoryUnit[]> => {
  const res = await ctx.service.db.query(
    "SELECT * FROM memory_units WHERE org_id=? AND source_stream_id=? ORDER BY created_at ASC",
    [orgId, streamId],
  );

  const rows = decodeSqlRows(MemoryRowSchema, res.rows, "memory_units");

  const sources = await loadSourceMessageIds(
    ctx,
    rows.map((r) => r.id),
  );

  return rows.map((row) => mapRow(row, sources.get(row.id) ?? []));
};

export const listPromotedMemoryRows = async (
  ctx: PluginRuntimeContext,
  orgId: string,
): Promise<MemoryUnit[]> => {
  const res = await ctx.service.db.query(
    "SELECT * FROM memory_units WHERE org_id=? AND promoted=1 ORDER BY promoted_at ASC",
    [orgId],
  );

  const rows = decodeSqlRows(MemoryRowSchema, res.rows, "memory_units");

  const sources = await loadSourceMessageIds(
    ctx,
    rows.map((r) => r.id),
  );

  return rows.map((row) => mapRow(row, sources.get(row.id) ?? []));
};

export const loadSourceMessageIdsForOne = async (
  ctx: PluginRuntimeContext,
  memoryId: string,
): Promise<string[]> => {
  const res = await ctx.service.db.query(
    "SELECT memory_id, message_id FROM memory_source_messages WHERE memory_id=? ORDER BY created_at ASC",
    [memoryId],
  );

  return decodeSqlRows(SourceMessageRowSchema, res.rows, "memory_source_messages").map(
    (row) => row.message_id,
  );
};

export const loadMemoryById = async (
  ctx: PluginRuntimeContext,
  orgId: string,
  memoryId: string,
): Promise<MemoryUnit | null> => {
  const res = await ctx.service.db.query("SELECT * FROM memory_units WHERE id=? AND org_id=?", [
    memoryId,
    orgId,
  ]);

  const row = decodeFirstSqlRow(MemoryRowSchema, res.rows, "memory_units");

  if (row === null) {
    return null;
  }

  return mapRow(row, await loadSourceMessageIdsForOne(ctx, memoryId));
};

export const resolveSourceStream = async (
  ctx: PluginRuntimeContext,
  streamId: string,
): Promise<ResolvedStream | null> => {
  const chRes = await ctx.service.db.query("SELECT visibility FROM channels WHERE id=?", [
    streamId,
  ]);

  const chRow = decodeFirstSqlRow(VisibilityRowSchema, chRes.rows, "channels");

  if (chRow !== null) {
    return { visibility: chRow.visibility, streamType: "channel" };
  }

  const thRes = await ctx.service.db.query("SELECT visibility FROM threads WHERE id=?", [streamId]);
  const thRow = decodeFirstSqlRow(VisibilityRowSchema, thRes.rows, "threads");

  return thRow === null ? null : { visibility: thRow.visibility, streamType: "thread" };
};

export const hydrateTextParts = async (
  ctx: PluginRuntimeContext,
  messageId: string,
): Promise<string[]> => {
  const res = await ctx.service.db.query(
    "SELECT part_type, payload_json FROM message_parts WHERE message_id=? ORDER BY part_index ASC",
    [messageId],
  );

  const rows = decodeSqlRows(MessagePartRowSchema, res.rows, "message_parts");

  return rows.flatMap((r) => {
    if (r.part_type !== "text") {
      return [];
    }

    const text = extractTextFromPayload(r.payload_json);

    return text === null ? [] : [text];
  });
};

export const assertActorInOrg = async (
  ctx: PluginRuntimeContext,
  principal: Principal,
): Promise<void> => {
  const row = await ctx.service.db.query("SELECT 1 FROM actors WHERE id=? AND org_id=?", [
    principal.actorId,
    principal.orgId,
  ]);

  if (row.rows.length === 0) {
    throw new PermissionError("actor is not in org");
  }
};

export const visibleStreamIdsFor = async (
  ctx: PluginRuntimeContext,
  principal: Principal,
  streamIdFilter: string | null,
): Promise<string[]> => {
  if (streamIdFilter !== null) {
    try {
      await ctx.service.assertCanReadStream(principal, streamIdFilter);

      return [streamIdFilter];
    } catch (error) {
      if (error instanceof PermissionError) {
        return [];
      }

      throw error;
    }
  }

  const chRes = await ctx.service.db.query(
    `SELECT c.id
       FROM channels c
      WHERE c.org_id=?
        AND (
          c.visibility='public'
          OR EXISTS(SELECT 1 FROM memberships m WHERE m.channel_id=c.id AND m.actor_id=?)
        )`,
    [principal.orgId, principal.actorId],
  );

  const channelIds = decodeSqlRows(IdRowSchema, chRes.rows, "channels").map((r) => r.id);

  if (channelIds.length === 0) {
    return [];
  }

  const placeholders = channelIds.map(() => "?").join(",");

  const thRes = await ctx.service.db.query(
    `SELECT t.id
       FROM threads t
      WHERE t.org_id=?
        AND t.channel_id IN (${placeholders})
        AND (
          t.visibility='public'
          OR EXISTS(SELECT 1 FROM memberships m WHERE m.channel_id=t.channel_id AND m.actor_id=?)
        )`,
    [principal.orgId, ...channelIds, principal.actorId],
  );

  const threadIds = decodeSqlRows(IdRowSchema, thRes.rows, "threads").map((r) => r.id);

  return [...channelIds, ...threadIds];
};
