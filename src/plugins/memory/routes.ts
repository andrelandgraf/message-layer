import { Result, Schema } from "effect";
import { formatSchemaError } from "../../core/schemas.js";
import type { HttpRouteContext } from "../../http/app.js";
import { parsePrincipalHeader } from "../../http/helpers.js";
import type { PluginRuntimeContext } from "../../plugins.js";
import { NotFoundError, PermissionError, ValidationError } from "../../types.js";
import type { Principal } from "../../types.js";
import {
  PromoteBodySchema,
  clampLimit,
  highlightMatches,
  scoreUnit,
  tokenize,
} from "./schemas.js";
import type { MemoryUnit } from "./schemas.js";
import {
  assertActorInOrg,
  listMemoryRowsForStream,
  listPromotedMemoryRows,
  loadMemoryById,
  visibleStreamIdsFor,
} from "./store.js";

const toErrorResponse = (c: HttpRouteContext, error: Error): Response => {
  if (error instanceof PermissionError) {
    return c.json({ error: error.message, code: "PERMISSION_DENIED" }, 403);
  }

  if (error instanceof NotFoundError) {
    return c.json({ error: error.message, code: "NOT_FOUND" }, 404);
  }

  if (error instanceof ValidationError) {
    return c.json({ error: error.message, code: "VALIDATION" }, 400);
  }

  return c.json({ error: error.message, code: "ERROR" }, 500);
};

const handleCaughtError = (c: HttpRouteContext, error: Error | string): Response =>
  error instanceof Error ? toErrorResponse(c, error) : c.json({ error, code: "ERROR" }, 500);

const collectSearchCandidates = async (
  ctx: PluginRuntimeContext,
  principal: Principal,
  streamIdFilter: string | undefined,
): Promise<MemoryUnit[]> => {
  const normalizedFilter =
    streamIdFilter !== undefined && streamIdFilter.length > 0 ? streamIdFilter : null;

  const visibleStreamIds = await visibleStreamIdsFor(ctx, principal, normalizedFilter);
  const perStream: MemoryUnit[] = [];

  // oxlint-disable-next-line anti-slop-martinfowler/loops -- sequential stream fetches bound per-request DB fan-out
  for (const sid of visibleStreamIds) {
    // oxlint-disable-next-line no-await-in-loop -- bound per-request DB fan-out across visible streams
    const units = await listMemoryRowsForStream(ctx, principal.orgId, sid);

    perStream.push(...units);
  }

  const promoted =
    normalizedFilter === null ? await listPromotedMemoryRows(ctx, principal.orgId) : [];

  const deduped = new Map(
    [...perStream, ...promoted].map((unit) => [unit.id, unit] as const),
  );

  return [...deduped.values()];
};

const handleListMemory = async (
  c: HttpRouteContext,
  ctx: PluginRuntimeContext,
): Promise<Response> => {
  const principal = parsePrincipalHeader(c.req.header("x-principal"));

  if (principal === null) {
    return c.json({ error: "missing or invalid principal" }, 401);
  }

  const streamId = c.req.query("streamId");
  const promotedOnly = c.req.query("promoted") === "true";

  if (streamId !== undefined && streamId.length > 0) {
    try {
      await ctx.service.assertCanReadStream(principal, streamId);
    } catch (error) {
      return handleCaughtError(c, error instanceof Error ? error : String(error));
    }

    const allUnits = await listMemoryRowsForStream(ctx, principal.orgId, streamId);
    const units = promotedOnly ? allUnits.filter((u) => u.promoted) : allUnits;

    return c.json({ units });
  }

  if (!promotedOnly) {
    return c.json({ error: "either streamId or promoted=true is required", code: "VALIDATION" }, 400);
  }

  try {
    await assertActorInOrg(ctx, principal);
  } catch (error) {
    return handleCaughtError(c, error instanceof Error ? error : String(error));
  }

  const units = await listPromotedMemoryRows(ctx, principal.orgId);

  return c.json({ units });
};

const handleSearchMemory = async (
  c: HttpRouteContext,
  ctx: PluginRuntimeContext,
): Promise<Response> => {
  const principal = parsePrincipalHeader(c.req.header("x-principal"));

  if (principal === null) {
    return c.json({ error: "missing or invalid principal" }, 401);
  }

  const q = (c.req.query("q") ?? "").trim();

  if (q.length === 0) {
    return c.json({ error: "q is required", code: "VALIDATION" }, 400);
  }

  const limit = clampLimit(c.req.query("limit"));

  try {
    await assertActorInOrg(ctx, principal);
  } catch (error) {
    return handleCaughtError(c, error instanceof Error ? error : String(error));
  }

  const candidates = await collectSearchCandidates(ctx, principal, c.req.query("streamId"));
  const queryTokens = tokenize(q);

  const ranked = candidates
    .flatMap((unit) => {
      const score = scoreUnit(unit, queryTokens);

      return score > 0 ? [{ unit, score }] : [];
    })
    .toSorted((a, b) => b.score - a.score)
    .slice(0, limit)
    .map(({ unit, score }) => ({
      unit,
      score: Number(score.toFixed(3)),
      highlights: highlightMatches(unit.canonicalText, queryTokens),
    }));

  return c.json({ query: q, hits: ranked });
};

const handleGetMemory = async (
  c: HttpRouteContext,
  ctx: PluginRuntimeContext,
): Promise<Response> => {
  const principal = parsePrincipalHeader(c.req.header("x-principal"));

  if (principal === null) {
    return c.json({ error: "missing or invalid principal" }, 401);
  }

  const memoryId = c.req.param("memoryId");
  const unit = await loadMemoryById(ctx, principal.orgId, memoryId);

  if (unit === null) {
    return c.json({ error: "not found", code: "NOT_FOUND" }, 404);
  }

  try {
    await (unit.promoted
      ? assertActorInOrg(ctx, principal)
      : ctx.service.assertCanReadStream(principal, unit.sourceStreamId, unit.sourceStreamType));
  } catch (error) {
    return handleCaughtError(c, error instanceof Error ? error : String(error));
  }

  return c.json({ unit });
};

const handlePromoteMemory = async (
  c: HttpRouteContext,
  ctx: PluginRuntimeContext,
): Promise<Response> => {
  const principal = parsePrincipalHeader(c.req.header("x-principal"));

  if (principal === null) {
    return c.json({ error: "missing or invalid principal" }, 401);
  }

  const memoryId = c.req.param("memoryId");
  const unit = await loadMemoryById(ctx, principal.orgId, memoryId);

  if (unit === null) {
    return c.json({ error: "not found", code: "NOT_FOUND" }, 404);
  }

  if (unit.promoted) {
    return c.json({ unit });
  }

  const rawBodyText = await c.req.text();
  const bodyText = rawBodyText.trim();

  const decoded =
    bodyText.length === 0
      ? Result.succeed({ summary: undefined })
      : Schema.decodeResult(Schema.fromJsonString(PromoteBodySchema))(bodyText);

  if (Result.isFailure(decoded)) {
    return c.json({ error: formatSchemaError(decoded.failure), code: "VALIDATION" }, 400);
  }

  try {
    await ctx.service.recordMemoryPromotion(principal, {
      memoryId,
      sourceStreamId: unit.sourceStreamId,
      sourceStreamType: unit.sourceStreamType,
      summary: decoded.success.summary,
    });
  } catch (error) {
    return handleCaughtError(c, error instanceof Error ? error : String(error));
  }

  const updated = await loadMemoryById(ctx, principal.orgId, memoryId);

  return c.json({ unit: updated ?? unit });
};

export const registerMemoryRoutes = (ctx: PluginRuntimeContext): void => {
  ctx.app.get("/v1/memory", async (c) => handleListMemory(c, ctx));
  ctx.app.get("/v1/memory/search", async (c) => handleSearchMemory(c, ctx));
  ctx.app.get("/v1/memory/:memoryId", async (c) => handleGetMemory(c, ctx));
  ctx.app.post("/v1/memory/:memoryId/promote", async (c) => handlePromoteMemory(c, ctx));
};
