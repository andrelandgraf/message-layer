import { Result, Schema } from "effect";
import { formatSchemaError } from "../../core/schemas.js";
import type { HttpRouteContext } from "../../http/app.js";
import { parsePrincipalHeader } from "../../http/helpers.js";
import type { PluginRuntimeContext } from "../../plugins.js";
import { NotFoundError, PermissionError } from "../../types.js";
import type { Principal } from "../../types.js";
import { decodeSqlRows } from "../sql-decode.js";
import {
  SearchDocumentRowSchema,
  SearchQuerySchema,
  SuggestQuerySchema,
  isSearchEntityType,
  parseCsv,
  rowToHit,
  scoreDoc,
  tokenize,
} from "./schemas.js";
import type { ScoredDoc, SearchDocumentRow, SearchSuggestion } from "./schemas.js";

const assertActorInOrg = async (
  ctx: PluginRuntimeContext,
  principal: Principal,
): Promise<boolean> => {
  const row = await ctx.service.db.query(
    "SELECT 1 FROM actors WHERE id=? AND org_id=? LIMIT 1",
    [principal.actorId, principal.orgId],
  );

  return row.rows.length > 0;
};

export const isVisibleToPrincipal = async (
  ctx: PluginRuntimeContext,
  principal: Principal,
  row: SearchDocumentRow,
): Promise<boolean> => {
  if (row.org_id !== principal.orgId) {
    return false;
  }

  if (row.entity_type === "actor" || (row.entity_type === "memory" && row.promoted === 1)) {
    return assertActorInOrg(ctx, principal);
  }

  if (row.source_stream_id === null || row.source_stream_type === null) {
    return false;
  }

  try {
    await ctx.service.assertCanReadStream(principal, row.source_stream_id, row.source_stream_type);

    return true;
  } catch (error) {
    if (error instanceof PermissionError || error instanceof NotFoundError) {
      return false;
    }

    throw error;
  }
};

const parseActorTypeParam = (
  raw: string | undefined,
): "human" | "agent" | "app" | undefined =>
  raw === "human" || raw === "agent" || raw === "app" ? raw : undefined;

const querySearchCandidates = async (
  ctx: PluginRuntimeContext,
  orgId: string,
  parsed: typeof SearchQuerySchema.Type,
): Promise<SearchDocumentRow[]> => {
  const params: (string | number | null)[] = [orgId];
  let sql = "SELECT * FROM search_documents WHERE org_id=?";

  if (parsed.entityTypes !== undefined && parsed.entityTypes.length > 0) {
    sql += ` AND entity_type IN (${parsed.entityTypes.map(() => "?").join(",")})`;
    params.push(...parsed.entityTypes);
  }

  if (parsed.streamId !== undefined) {
    sql += " AND source_stream_id=?";
    params.push(parsed.streamId);
  }

  if (parsed.actorType !== undefined) {
    sql += " AND (actor_type=? OR entity_type<>'actor')";
    params.push(parsed.actorType);
  }

  sql += " ORDER BY updated_at DESC LIMIT 500";
  const res = await ctx.service.db.query(sql, params);

  return decodeSqlRows(SearchDocumentRowSchema, res.rows, "search_documents");
};

const filterVisibleScored = async (
  ctx: PluginRuntimeContext,
  principal: Principal,
  rows: readonly SearchDocumentRow[],
  options: { readonly tokens: readonly string[]; readonly maxResults?: number },
): Promise<ScoredDoc[]> => {
  const visible: ScoredDoc[] = [];

  for (const row of rows) {
    const ranked = scoreDoc(row, options.tokens);

    if (ranked.score <= 0) {
      continue;
    }

    // oxlint-disable-next-line no-await-in-loop -- bound per-request authz queries and support early stop
    if (await isVisibleToPrincipal(ctx, principal, row)) {
      visible.push(ranked);

      if (options.maxResults !== undefined && visible.length >= options.maxResults) {
        break;
      }
    }
  }

  return visible;
};

const handleSearchRoute = async (
  c: HttpRouteContext,
  ctx: PluginRuntimeContext,
): Promise<Response> => {
  const principal = parsePrincipalHeader(c.req.header("x-principal"));

  if (principal === null) {
    return c.json({ error: "missing or invalid principal" }, 401);
  }

  const limitRaw = c.req.query("limit");
  const streamIdRaw = c.req.query("streamId");

  const decoded = Schema.decodeResult(SearchQuerySchema)({
    q: c.req.query("q") ?? "",
    entityTypes: parseCsv(c.req.query("entityTypes"))?.filter((v) => isSearchEntityType(v)),
    streamId: streamIdRaw !== undefined && streamIdRaw.length > 0 ? streamIdRaw : undefined,
    actorType: parseActorTypeParam(c.req.query("actorType")),
    limit: limitRaw !== undefined && limitRaw.length > 0 ? Number(limitRaw) : undefined,
  });

  if (Result.isFailure(decoded)) {
    return c.json({ error: formatSchemaError(decoded.failure), code: "VALIDATION" }, 400);
  }

  if (!(await assertActorInOrg(ctx, principal))) {
    return c.json({ error: "actor is not in org", code: "PERMISSION_DENIED" }, 403);
  }

  const parsed = decoded.success;
  const rows = await querySearchCandidates(ctx, principal.orgId, parsed);

  const scored = await filterVisibleScored(ctx, principal, rows, {
    tokens: tokenize(parsed.q),
  });

  scored.sort((a, b) => b.score - a.score);

  const hits = scored.slice(0, parsed.limit ?? 20).map((doc) => rowToHit(doc));

  return c.json({ query: parsed.q, hits });
};

const handleSuggestRoute = async (
  c: HttpRouteContext,
  ctx: PluginRuntimeContext,
): Promise<Response> => {
  const principal = parsePrincipalHeader(c.req.header("x-principal"));

  if (principal === null) {
    return c.json({ error: "missing or invalid principal" }, 401);
  }

  const limitRaw = c.req.query("limit");

  const decoded = Schema.decodeResult(SuggestQuerySchema)({
    q: c.req.query("q") ?? "",
    limit: limitRaw !== undefined && limitRaw.length > 0 ? Number(limitRaw) : undefined,
  });

  if (Result.isFailure(decoded)) {
    return c.json({ error: formatSchemaError(decoded.failure), code: "VALIDATION" }, 400);
  }

  if (!(await assertActorInOrg(ctx, principal))) {
    return c.json({ error: "actor is not in org", code: "PERMISSION_DENIED" }, 403);
  }

  const parsed = decoded.success;

  const res = await ctx.service.db.query(
    `SELECT * FROM search_documents
      WHERE org_id=? AND entity_type IN ('actor','channel','thread')
      ORDER BY updated_at DESC LIMIT 500`,
    [principal.orgId],
  );

  const limit = parsed.limit ?? 8;
  const rows = decodeSqlRows(SearchDocumentRowSchema, res.rows, "search_documents");

  const visible = await filterVisibleScored(ctx, principal, rows, {
    tokens: tokenize(parsed.q),
    maxResults: limit,
  });

  const suggestions: SearchSuggestion[] = visible.map(({ row }) => ({
    entityType: row.entity_type,
    entityId: row.entity_id,
    label: row.title,
    actorType: row.actor_type,
  }));

  return c.json({ query: parsed.q, suggestions });
};

export const registerSearchRoutes = (ctx: PluginRuntimeContext): void => {
  ctx.app.get("/v1/search", async (c) => handleSearchRoute(c, ctx));
  ctx.app.get("/v1/search/suggest", async (c) => handleSuggestRoute(c, ctx));
};
