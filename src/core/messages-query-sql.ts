import type { SqlValue } from "../db.js";
import type {
  ValidatedMessageQueryFilter,
  ValidatedQueryMessagesOptions,
  ValidatedUnreadSummaryOptions,
} from "./messages-query-validation.js";
import type { MessageQueryScope, Principal, UnreadWatermark } from "./schemas.js";

export type SqlQuery = {
  readonly sql: string;
  readonly params: SqlValue[];
};

type WhereBuild = {
  readonly clauses: string[];
  readonly params: SqlValue[];
};

const buildReadableStreamsCte = (principal: Principal, scope: MessageQueryScope): SqlQuery => {
  const channelAccess =
    scope === "member"
      ? "EXISTS (SELECT 1 FROM memberships mem WHERE mem.org_id = c.org_id AND mem.actor_id = ? AND mem.channel_id = c.id)"
      : "(c.visibility = 'public' OR EXISTS (SELECT 1 FROM memberships mem WHERE mem.org_id = c.org_id AND mem.actor_id = ? AND mem.channel_id = c.id))";

  const threadAccess =
    scope === "member"
      ? "EXISTS (SELECT 1 FROM memberships mem WHERE mem.org_id = t.org_id AND mem.actor_id = ? AND mem.channel_id = t.channel_id)"
      : "((t.visibility = 'public' AND c.visibility = 'public') OR EXISTS (SELECT 1 FROM memberships mem WHERE mem.org_id = t.org_id AND mem.actor_id = ? AND mem.channel_id = t.channel_id))";

  const sql = `readable_streams AS (
  SELECT c.id AS stream_id, 'channel'::text AS stream_type, c.id AS channel_id
  FROM channels c
  WHERE c.org_id = ? AND ${channelAccess}
  UNION ALL
  SELECT t.id AS stream_id, 'thread'::text AS stream_type, t.channel_id AS channel_id
  FROM threads t
  INNER JOIN channels c ON c.id = t.channel_id AND c.org_id = t.org_id
  WHERE t.org_id = ? AND ${threadAccess}
)`;

  return {
    sql,
    params: [principal.orgId, principal.actorId, principal.orgId, principal.actorId],
  };
};

const watermarkColumn = (unread: UnreadWatermark): string =>
  unread === "ack" ? "cur.last_ack_seq" : "cur.last_seen_seq";

const pushStreamAndAuthorPredicates = (
  principal: Principal,
  filter: ValidatedMessageQueryFilter,
  clauses: string[],
  params: SqlValue[],
): void => {
  if (filter.streamIds !== undefined) {
    clauses.push(`rs.stream_id IN (${filter.streamIds.map(() => "?").join(",")})`);
    params.push(...filter.streamIds);
  }

  if (filter.channelId !== undefined) {
    clauses.push("rs.channel_id = ?");
    params.push(filter.channelId);
  }

  if (filter.streamTypes !== undefined) {
    clauses.push(`rs.stream_type IN (${filter.streamTypes.map(() => "?").join(",")})`);
    params.push(...filter.streamTypes);
  }

  if (filter.authorActorId !== undefined) {
    clauses.push("m.actor_id = ?");
    params.push(filter.authorActorId);
  }

  if (filter.excludeActorId !== undefined) {
    clauses.push("m.actor_id <> ?");
    params.push(filter.excludeActorId);
  }

  if (filter.excludeSelf) {
    clauses.push("m.actor_id <> ?");
    params.push(principal.actorId);
  }
};

const pushTimePredicates = (
  filter: ValidatedMessageQueryFilter,
  clauses: string[],
  params: SqlValue[],
): void => {
  if (filter.since !== undefined) {
    clauses.push("m.created_at >= ?");
    params.push(filter.since);
  }

  if (filter.until !== undefined) {
    clauses.push("m.created_at <= ?");
    params.push(filter.until);
  }
};

const pushTargetPredicates = (
  filter: ValidatedMessageQueryFilter,
  clauses: string[],
  params: SqlValue[],
): void => {
  if (filter.partTypes !== undefined) {
    const placeholders = filter.partTypes.map(() => "?").join(",");

    clauses.push(
      `EXISTS (SELECT 1 FROM message_parts mp WHERE mp.message_id = m.id AND mp.part_type IN (${placeholders}))`,
    );
    params.push(...filter.partTypes);
  }

  if (filter.mentionedActorId !== undefined) {
    clauses.push(
      "EXISTS (SELECT 1 FROM message_targets mt WHERE mt.org_id = m.org_id AND mt.message_id = m.id AND mt.target_kind = 'mention' AND mt.target_actor_id = ?)",
    );
    params.push(filter.mentionedActorId);
  }

  if (filter.commandOwnerActorId !== undefined || filter.commandName !== undefined) {
    const subClauses = [
      "mt.org_id = m.org_id",
      "mt.message_id = m.id",
      "mt.target_kind = 'command'",
    ];

    if (filter.commandOwnerActorId !== undefined) {
      subClauses.push("mt.target_actor_id = ?");
      params.push(filter.commandOwnerActorId);
    }

    if (filter.commandName !== undefined) {
      subClauses.push("mt.command_name = ?");
      params.push(filter.commandName);
    }

    clauses.push(`EXISTS (SELECT 1 FROM message_targets mt WHERE ${subClauses.join(" AND ")})`);
  }

  if (filter.targetActorId !== undefined) {
    clauses.push(
      "EXISTS (SELECT 1 FROM message_targets mt WHERE mt.org_id = m.org_id AND mt.message_id = m.id AND mt.target_kind IN ('mention', 'command') AND mt.target_actor_id = ?)",
    );
    params.push(filter.targetActorId);
  }
};

const buildWhereClauses = (
  principal: Principal,
  filter: ValidatedMessageQueryFilter,
  unread: UnreadWatermark | undefined,
): WhereBuild => {
  const clauses: string[] = ["m.org_id = ?"];
  const params: SqlValue[] = [principal.orgId];

  if (!filter.includeRedacted) {
    clauses.push("m.redacted = 0");
  }

  if (unread !== undefined) {
    clauses.push(`m.stream_seq > COALESCE(${watermarkColumn(unread)}, 0)`);
  }

  pushStreamAndAuthorPredicates(principal, filter, clauses, params);
  pushTimePredicates(filter, clauses, params);
  pushTargetPredicates(filter, clauses, params);

  return { clauses, params };
};

export const buildQueryMessagesSql = (
  principal: Principal,
  options: ValidatedQueryMessagesOptions,
): SqlQuery => {
  const cte = buildReadableStreamsCte(principal, options.scope);
  const where = buildWhereClauses(principal, options, options.unread);
  const params: SqlValue[] = [...cte.params];

  const cursorJoin =
    options.unread === undefined
      ? ""
      : "\nLEFT JOIN cursors cur ON cur.org_id = m.org_id AND cur.actor_id = ? AND cur.stream_id = m.stream_id";

  if (options.unread !== undefined) {
    params.push(principal.actorId);
  }

  params.push(...where.params);

  const allClauses = [...where.clauses];

  if (options.cursor !== undefined) {
    const op = options.order === "asc" ? ">" : "<";

    allClauses.push(`(m.created_at ${op} ? OR (m.created_at = ? AND m.id ${op} ?))`);
    params.push(options.cursor.createdAt, options.cursor.createdAt, options.cursor.id);
  }

  const direction = options.order === "asc" ? "ASC" : "DESC";

  params.push(options.limit + 1);

  const sql = `WITH ${cte.sql}
SELECT m.id, m.stream_id, rs.stream_type, rs.channel_id, m.stream_seq, m.actor_id, m.created_at, m.redacted, m.redacted_at
FROM messages m
INNER JOIN readable_streams rs ON rs.stream_id = m.stream_id${cursorJoin}
WHERE ${allClauses.join(" AND ")}
ORDER BY m.created_at ${direction}, m.id ${direction}
LIMIT ?`;

  return { sql, params };
};

export const buildUnreadSummarySql = (
  principal: Principal,
  options: ValidatedUnreadSummaryOptions,
): SqlQuery => {
  const cte = buildReadableStreamsCte(principal, options.scope);
  const where = buildWhereClauses(principal, options, options.unread);
  const col = watermarkColumn(options.unread);

  const params: SqlValue[] = [...cte.params, principal.actorId, ...where.params, options.limit];

  const sql = `WITH ${cte.sql},
per_stream AS (
  SELECT rs.stream_id,
         rs.stream_type,
         rs.channel_id,
         COALESCE(${col}, 0)::int AS cursor_seq,
         COUNT(*)::int AS unread_count,
         MAX(m.stream_seq)::int AS latest_seq,
         MAX(m.created_at) AS latest_created_at
  FROM messages m
  INNER JOIN readable_streams rs ON rs.stream_id = m.stream_id
  LEFT JOIN cursors cur ON cur.org_id = m.org_id AND cur.actor_id = ? AND cur.stream_id = m.stream_id
  WHERE ${where.clauses.join(" AND ")}
  GROUP BY rs.stream_id, rs.stream_type, rs.channel_id, COALESCE(${col}, 0)
)
SELECT stream_id,
       stream_type,
       channel_id,
       cursor_seq,
       unread_count,
       latest_seq,
       latest_created_at,
       SUM(unread_count) OVER ()::int AS total_unread,
       COUNT(*) OVER ()::int AS total_streams
FROM per_stream
ORDER BY latest_created_at DESC, stream_id ASC
LIMIT ?`;

  return { sql, params };
};
