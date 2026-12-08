import { Predicate } from "effect";
import type { PluginRuntimeContext } from "../../plugins.js";
import type { DomainEvent } from "../../types.js";
import { decodeFirstSqlRow, decodeSqlRows } from "../sql-decode.js";
import {
  ActorRowSchema,
  BackfillMessageRowSchema,
  ChannelRowSchema,
  MessagePartRowSchema,
  OrgEntityRefRowSchema,
  ThreadRowSchema,
  VisibilityRowSchema,
  deterministicDocId,
  extractTextPayload,
  tokenize,
} from "./schemas.js";
import type { SearchEntityType, UpsertInput } from "./schemas.js";

export const upsertDocument = async (
  ctx: PluginRuntimeContext,
  input: UpsertInput,
): Promise<void> => {
  const id = deterministicDocId(input.orgId, input.entityType, input.entityId);
  const now = new Date().toISOString();
  const keywords = JSON.stringify(tokenize(`${input.title} ${input.body}`));

  const existing = await ctx.service.db.query("SELECT 1 FROM search_documents WHERE id=?", [id]);

  if (existing.rows.length > 0) {
    await ctx.service.db.query(
      `UPDATE search_documents
          SET source_stream_id=?, source_stream_type=?, source_visibility=?, promoted=?,
              title=?, body=?, keywords_json=?, actor_type=?, metadata_json=?, updated_at=?
        WHERE id=?`,
      [
        input.sourceStreamId,
        input.sourceStreamType,
        input.sourceVisibility,
        input.promoted ? 1 : 0,
        input.title,
        input.body,
        keywords,
        input.actorType ?? null,
        JSON.stringify(input.metadata ?? {}),
        now,
        id,
      ],
    );

    return;
  }

  await ctx.service.db.query(
    `INSERT INTO search_documents(
        id, org_id, entity_type, entity_id,
        source_stream_id, source_stream_type, source_visibility, promoted,
        title, body, keywords_json, actor_type, metadata_json,
        created_at, updated_at
     ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)`,
    [
      id,
      input.orgId,
      input.entityType,
      input.entityId,
      input.sourceStreamId,
      input.sourceStreamType,
      input.sourceVisibility,
      input.promoted ? 1 : 0,
      input.title,
      input.body,
      keywords,
      input.actorType ?? null,
      JSON.stringify(input.metadata ?? {}),
      now,
      now,
    ],
  );
};

export const deleteDocument = async (
  ctx: PluginRuntimeContext,
  orgId: string,
  entityType: SearchEntityType,
  entityId: string,
): Promise<void> => {
  const id = deterministicDocId(orgId, entityType, entityId);

  await ctx.service.db.query("DELETE FROM search_documents WHERE id=?", [id]);
};

export const indexActor = async (
  ctx: PluginRuntimeContext,
  orgId: string,
  actorId: string,
): Promise<void> => {
  const res = await ctx.service.db.query(
    "SELECT id, type, display_name, created_at FROM actors WHERE id=? AND org_id=?",
    [actorId, orgId],
  );

  const row = decodeFirstSqlRow(ActorRowSchema, res.rows, "actors");

  if (row === null) {
    return;
  }

  await upsertDocument(ctx, {
    orgId,
    entityType: "actor",
    entityId: row.id,
    sourceStreamId: null,
    sourceStreamType: null,
    sourceVisibility: null,
    promoted: false,
    title: row.display_name,
    body: `${row.display_name} (${row.type})`,
    actorType: row.type,
    metadata: { displayName: row.display_name, actorType: row.type, createdAt: row.created_at },
  });
};

export const indexChannelById = async (
  ctx: PluginRuntimeContext,
  orgId: string,
  channelId: string,
): Promise<void> => {
  const res = await ctx.service.db.query(
    "SELECT id, name, visibility, created_at FROM channels WHERE id=? AND org_id=?",
    [channelId, orgId],
  );

  const row = decodeFirstSqlRow(ChannelRowSchema, res.rows, "channels");

  if (row === null) {
    return;
  }

  await upsertDocument(ctx, {
    orgId,
    entityType: "channel",
    entityId: row.id,
    sourceStreamId: row.id,
    sourceStreamType: "channel",
    sourceVisibility: row.visibility,
    promoted: false,
    title: row.name,
    body: `#${row.name}`,
    metadata: { name: row.name, visibility: row.visibility, createdAt: row.created_at },
  });
};

const firstTextOfMessage = async (
  ctx: PluginRuntimeContext,
  messageId: string,
): Promise<string | null> => {
  const res = await ctx.service.db.query(
    "SELECT part_type, payload_json FROM message_parts WHERE message_id=? ORDER BY part_index ASC",
    [messageId],
  );

  const rows = decodeSqlRows(MessagePartRowSchema, res.rows, "message_parts");

  for (const r of rows) {
    if (r.part_type !== "text") {
      continue;
    }

    const text = extractTextPayload(r.payload_json);

    if (text !== null) {
      return text;
    }
  }

  return null;
};

export const indexThreadById = async (
  ctx: PluginRuntimeContext,
  orgId: string,
  threadId: string,
): Promise<void> => {
  const res = await ctx.service.db.query(
    "SELECT id, channel_id, parent_message_id, visibility, created_at FROM threads WHERE id=? AND org_id=?",
    [threadId, orgId],
  );

  const row = decodeFirstSqlRow(ThreadRowSchema, res.rows, "threads");

  if (row === null) {
    return;
  }

  const parentText = await firstTextOfMessage(ctx, row.parent_message_id);

  const title =
    parentText !== null && parentText.length > 0
      ? `re: ${parentText.slice(0, 80)}`
      : `thread ${row.id.slice(0, 6)}`;

  await upsertDocument(ctx, {
    orgId,
    entityType: "thread",
    entityId: row.id,
    sourceStreamId: row.id,
    sourceStreamType: "thread",
    sourceVisibility: row.visibility,
    promoted: false,
    title,
    body: title,
    metadata: {
      channelId: row.channel_id,
      parentMessageId: row.parent_message_id,
      visibility: row.visibility,
      createdAt: row.created_at,
    },
  });
};

export const indexMessage = async (
  ctx: PluginRuntimeContext,
  event: DomainEvent,
): Promise<void> => {
  const { streamId } = event;

  if (streamId === null) {
    return;
  }

  const messageId = Predicate.isString(event.payload.messageId) ? event.payload.messageId : null;
  const actorId = Predicate.isString(event.payload.actorId) ? event.payload.actorId : null;

  const streamType =
    event.payload.streamType === "channel" || event.payload.streamType === "thread"
      ? event.payload.streamType
      : null;

  if (messageId === null || actorId === null || streamType === null) {
    return;
  }

  const text = await firstTextOfMessage(ctx, messageId);

  if (text === null || text.length === 0) {
    return;
  }

  const visRes = await ctx.service.db.query(
    streamType === "channel"
      ? "SELECT visibility FROM channels WHERE id=?"
      : "SELECT visibility FROM threads WHERE id=?",
    [streamId],
  );

  const visRow = decodeFirstSqlRow(VisibilityRowSchema, visRes.rows, streamType);
  const visibility = visRow?.visibility ?? "private";

  await upsertDocument(ctx, {
    orgId: event.orgId,
    entityType: "message",
    entityId: messageId,
    sourceStreamId: streamId,
    sourceStreamType: streamType,
    sourceVisibility: visibility,
    promoted: false,
    title: text.length > 80 ? `${text.slice(0, 77)}…` : text,
    body: text,
    metadata: {
      messageId,
      actorId,
      streamId,
      streamType,
      streamSeq: event.streamSeq,
      createdAt: event.createdAt,
    },
  });
};

export const handleSearchBusEvent = async (
  ctx: PluginRuntimeContext,
  event: DomainEvent,
): Promise<void> => {
  if (event.type === "channel.created" && Predicate.isString(event.payload.channelId)) {
    await indexChannelById(ctx, event.orgId, event.payload.channelId);

    return;
  }

  if (event.type === "thread.created" && Predicate.isString(event.payload.threadId)) {
    await indexThreadById(ctx, event.orgId, event.payload.threadId);

    return;
  }

  if (
    event.type === "membership.updated" &&
    event.payload.scope === "org" &&
    Predicate.isString(event.payload.actorId)
  ) {
    await indexActor(ctx, event.orgId, event.payload.actorId);

    return;
  }

  if (event.type === "message.appended") {
    await indexMessage(ctx, event);

    return;
  }

  if (event.type === "message.redacted" && Predicate.isString(event.payload.messageId)) {
    await deleteDocument(ctx, event.orgId, "message", event.payload.messageId);
  }
};

export const backfillExisting = async (ctx: PluginRuntimeContext): Promise<void> => {
  const actorRes = await ctx.service.db.query("SELECT id, org_id FROM actors");
  const actors = decodeSqlRows(OrgEntityRefRowSchema, actorRes.rows, "actors");

  for (const a of actors) {
    // oxlint-disable-next-line no-await-in-loop -- bound startup backfill DB fan-out on large databases
    await indexActor(ctx, a.org_id, a.id);
  }

  const channelRes = await ctx.service.db.query("SELECT id, org_id FROM channels");
  const channels = decodeSqlRows(OrgEntityRefRowSchema, channelRes.rows, "channels");

  for (const c of channels) {
    // oxlint-disable-next-line no-await-in-loop -- bound startup backfill DB fan-out on large databases
    await indexChannelById(ctx, c.org_id, c.id);
  }

  const threadRes = await ctx.service.db.query("SELECT id, org_id FROM threads");
  const threads = decodeSqlRows(OrgEntityRefRowSchema, threadRes.rows, "threads");

  for (const t of threads) {
    // oxlint-disable-next-line no-await-in-loop -- bound startup backfill DB fan-out on large databases
    await indexThreadById(ctx, t.org_id, t.id);
  }

  const msgRes = await ctx.service.db.query(
    "SELECT id, org_id, stream_id, stream_type, actor_id, stream_seq, created_at, redacted FROM messages",
  );

  const messages = decodeSqlRows(BackfillMessageRowSchema, msgRes.rows, "messages");

  for (const m of messages) {
    if (m.redacted === 1) {
      continue;
    }

    // oxlint-disable-next-line no-await-in-loop -- bound startup backfill DB fan-out on large databases
    await indexMessage(ctx, {
      type: "message.appended",
      orgId: m.org_id,
      streamId: m.stream_id,
      streamSeq: m.stream_seq,
      createdAt: m.created_at,
      payload: {
        messageId: m.id,
        actorId: m.actor_id,
        streamType: m.stream_type,
      },
    });
  }
};
