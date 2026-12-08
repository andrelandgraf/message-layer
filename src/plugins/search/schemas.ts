import { createHash } from "node:crypto";
import { Predicate, Result, Schema } from "effect";
import { JsonRecordSchema } from "../../core/schemas.js";
import type { JsonObject } from "../../core/schemas.js";
import type { MemoryUnit } from "../memory.js";

export type SearchEntityType = "actor" | "channel" | "thread" | "message" | "memory";

export const SEARCH_ENTITY_VALUES = [
  "actor",
  "channel",
  "thread",
  "message",
  "memory",
] as const;

const SearchEntityTypeSchema = Schema.Literals(SEARCH_ENTITY_VALUES);
const ActorTypeSchema = Schema.Literals(["human", "agent", "app"]);
const StreamTypeSchema = Schema.Literals(["channel", "thread"]);
const VisibilitySchema = Schema.Literals(["private", "public"]);

export const SearchQuerySchema = Schema.Struct({
  q: Schema.Trim.check(Schema.isMinLength(1, { message: "is required" })),
  entityTypes: SearchEntityTypeSchema.pipe(Schema.Array, Schema.optional),
  streamId: Schema.optional(Schema.String),
  actorType: Schema.optional(ActorTypeSchema),
  limit: Schema.optional(
    Schema.Int.check(Schema.isGreaterThan(0), Schema.isLessThanOrEqualTo(100)),
  ),
});

export const SuggestQuerySchema = Schema.Struct({
  q: Schema.Trim.check(Schema.isMinLength(1, { message: "is required" })),
  limit: Schema.optional(
    Schema.Int.check(Schema.isGreaterThan(0), Schema.isLessThanOrEqualTo(20)),
  ),
});

export const SEARCH_SCHEMA = [
  `CREATE TABLE IF NOT EXISTS search_documents (
    id TEXT PRIMARY KEY,
    org_id TEXT NOT NULL,
    entity_type TEXT NOT NULL CHECK (entity_type IN ('actor','channel','thread','message','memory')),
    entity_id TEXT NOT NULL,
    source_stream_id TEXT,
    source_stream_type TEXT CHECK (source_stream_type IS NULL OR source_stream_type IN ('channel','thread')),
    source_visibility TEXT CHECK (source_visibility IS NULL OR source_visibility IN ('private','public')),
    promoted INTEGER NOT NULL DEFAULT 0,
    title TEXT NOT NULL DEFAULT '',
    body TEXT NOT NULL DEFAULT '',
    keywords_json TEXT NOT NULL DEFAULT '[]',
    actor_type TEXT,
    metadata_json TEXT NOT NULL DEFAULT '{}',
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    UNIQUE (org_id, entity_type, entity_id),
    FOREIGN KEY (org_id) REFERENCES organizations(id) ON DELETE CASCADE
  )`,
  `CREATE INDEX IF NOT EXISTS idx_search_documents_org ON search_documents(org_id, entity_type)`,
  `CREATE INDEX IF NOT EXISTS idx_search_documents_stream ON search_documents(org_id, source_stream_id)`,
  `CREATE INDEX IF NOT EXISTS idx_search_documents_promoted ON search_documents(org_id, promoted)`,
];

export const SearchDocumentRowSchema = Schema.Struct({
  id: Schema.String,
  org_id: Schema.String,
  entity_type: SearchEntityTypeSchema,
  entity_id: Schema.String,
  source_stream_id: Schema.NullOr(Schema.String),
  source_stream_type: Schema.NullOr(StreamTypeSchema),
  source_visibility: Schema.NullOr(VisibilitySchema),
  promoted: Schema.Finite,
  title: Schema.String,
  body: Schema.String,
  keywords_json: Schema.String,
  actor_type: Schema.NullOr(ActorTypeSchema),
  metadata_json: Schema.String,
  created_at: Schema.String,
  updated_at: Schema.String,
});

export type SearchDocumentRow = typeof SearchDocumentRowSchema.Type;

export const ActorRowSchema = Schema.Struct({
  id: Schema.String,
  type: ActorTypeSchema,
  display_name: Schema.String,
  created_at: Schema.String,
});

export const ChannelRowSchema = Schema.Struct({
  id: Schema.String,
  name: Schema.String,
  visibility: VisibilitySchema,
  created_at: Schema.String,
});

export const ThreadRowSchema = Schema.Struct({
  id: Schema.String,
  channel_id: Schema.String,
  parent_message_id: Schema.String,
  visibility: VisibilitySchema,
  created_at: Schema.String,
});

export const VisibilityRowSchema = Schema.Struct({
  visibility: VisibilitySchema,
});

export const MessagePartRowSchema = Schema.Struct({
  part_type: Schema.String,
  payload_json: Schema.NullOr(Schema.String),
});

export const OrgEntityRefRowSchema = Schema.Struct({
  id: Schema.String,
  org_id: Schema.String,
});

export const BackfillMessageRowSchema = Schema.Struct({
  id: Schema.String,
  org_id: Schema.String,
  stream_id: Schema.String,
  stream_type: StreamTypeSchema,
  actor_id: Schema.String,
  stream_seq: Schema.Finite,
  created_at: Schema.String,
  redacted: Schema.Finite,
});

export type SearchHit = {
  readonly documentId: string;
  readonly entityType: SearchEntityType;
  readonly entityId: string;
  readonly score: number;
  readonly title: string;
  readonly snippet: string;
  readonly highlights: string[];
  readonly sourceStreamId: string | null;
  readonly sourceStreamType: "channel" | "thread" | null;
  readonly sourceVisibility: "private" | "public" | null;
  readonly promoted: boolean;
  readonly actorType: "human" | "agent" | "app" | null;
  readonly metadata: JsonObject;
  readonly updatedAt: string;
};

export type SearchSuggestion = {
  readonly entityType: SearchEntityType;
  readonly entityId: string;
  readonly label: string;
  readonly actorType: "human" | "agent" | "app" | null;
};

export type UpsertInput = {
  readonly orgId: string;
  readonly entityType: SearchEntityType;
  readonly entityId: string;
  readonly sourceStreamId: string | null;
  readonly sourceStreamType: "channel" | "thread" | null;
  readonly sourceVisibility: "private" | "public" | null;
  readonly promoted: boolean;
  readonly title: string;
  readonly body: string;
  readonly actorType?: "human" | "agent" | "app" | null;
  readonly metadata?: JsonObject;
};

export type ScoredDoc = {
  readonly row: SearchDocumentRow;
  readonly score: number;
  readonly highlights: string[];
};

const STOPWORDS = new Set([
  "a", "an", "and", "are", "as", "at", "be", "but", "by", "for", "from", "has",
  "have", "i", "in", "is", "it", "its", "of", "on", "or", "so", "than", "that",
  "the", "their", "them", "then", "there", "this", "to", "was", "we", "were",
  "with", "you", "your", "our", "us", "if",
]);

export const tokenize = (text: string): string[] => {
  const seen = new Set<string>();
  const out: string[] = [];

  for (const tok of text.toLowerCase().split(/[^a-z0-9_-]+/gu)) {
    if (tok.length < 2 || STOPWORDS.has(tok) || seen.has(tok)) {
      continue;
    }

    seen.add(tok);
    out.push(tok);

    if (out.length >= 32) {
      break;
    }
  }

  return out;
};

const escapeRegExp = (s: string): string =>
  s.replaceAll(/[.*+?^${}()|[\]\\]/gu, String.raw`\$&`);

const StringArraySchema = Schema.Array(Schema.String);

const safeParseJson = (raw: string): JsonObject => {
  const decoded = Schema.decodeResult(Schema.fromJsonString(JsonRecordSchema))(raw);

  return Result.isSuccess(decoded) ? decoded.success : {};
};

const safeParseStringArray = (raw: string): readonly string[] => {
  const decoded = Schema.decodeResult(Schema.fromJsonString(StringArraySchema))(raw);

  return Result.isSuccess(decoded) ? decoded.success : [];
};

const snippetFor = (body: string): string =>
  body.length <= 160 ? body : `${body.slice(0, 157)}…`;

export const deterministicDocId = (
  orgId: string,
  entityType: string,
  entityId: string,
): string =>
  createHash("sha256").update(`${orgId}|${entityType}|${entityId}`).digest("hex").slice(0, 32);

export const memoryUnitToDoc = (unit: MemoryUnit): UpsertInput => ({
  orgId: unit.orgId,
  entityType: "memory",
  entityId: unit.id,
  sourceStreamId: unit.sourceStreamId,
  sourceStreamType: unit.sourceStreamType,
  sourceVisibility: unit.sourceVisibility,
  promoted: unit.promoted,
  title: unit.summary,
  body: unit.canonicalText,
  metadata: {
    memoryId: unit.id,
    sourceMessageIds: [...unit.sourceMessageIds],
    keywords: [...unit.keywords],
    promoted: unit.promoted,
    promotionSummary: unit.promotionSummary,
    createdAt: unit.createdAt,
  },
});

const ENTITY_BOOST: Record<SearchEntityType, number> = {
  actor: 3,
  channel: 2,
  thread: 1,
  message: 0,
  memory: 1,
};

type TokenMatchContext = {
  readonly titleLower: string;
  readonly bodyLower: string;
  readonly keywords: readonly string[];
  readonly keywordSet: ReadonlySet<string>;
};

const scoreTokenAgainstDoc = (token: string, doc: TokenMatchContext): number => {
  if (doc.titleLower === token) {
    return 12;
  }

  let delta = 0;

  if (doc.titleLower.startsWith(token)) {
    delta += 8;
  }

  if (doc.titleLower.includes(token)) {
    delta += 5;
  }

  if (doc.keywordSet.has(token)) {
    return delta + 4;
  }

  if (new RegExp(`\\b${escapeRegExp(token)}\\b`, "u").test(doc.bodyLower)) {
    delta += 2;
  }

  if (doc.keywords.some((kw) => kw.startsWith(token) || token.startsWith(kw))) {
    delta += 1;
  }

  return delta;
};

const collectHighlights = (
  body: string,
  bodyLower: string,
  queryTokens: readonly string[],
): string[] => {
  const highlights: string[] = [];

  for (const token of queryTokens) {
    const idx = bodyLower.indexOf(token);

    if (idx === -1) {
      continue;
    }

    const start = Math.max(0, idx - 24);
    const end = Math.min(body.length, idx + token.length + 24);

    highlights.push((start > 0 ? "…" : "") + body.slice(start, end));

    if (highlights.length >= 3) {
      break;
    }
  }

  return highlights;
};

export const scoreDoc = (row: SearchDocumentRow, queryTokens: readonly string[]): ScoredDoc => {
  const titleLower = row.title.toLowerCase();
  const bodyLower = row.body.toLowerCase();
  const keywords = safeParseStringArray(row.keywords_json);

  const matchCtx: TokenMatchContext = {
    titleLower,
    bodyLower,
    keywords,
    keywordSet: new Set(keywords),
  };

  let score = 0;

  for (const token of queryTokens) {
    score += scoreTokenAgainstDoc(token, matchCtx);
  }

  if (score > 0) {
    score += ENTITY_BOOST[row.entity_type];
    const ageMs = Date.now() - new Date(row.updated_at).getTime();
    const days = Math.max(0, ageMs / (1000 * 60 * 60 * 24));

    score += Math.max(0, 1 - days / 30);
  }

  return { row, score, highlights: collectHighlights(row.body, bodyLower, queryTokens) };
};

export const rowToHit = (scored: ScoredDoc): SearchHit => {
  const { row, score, highlights } = scored;

  return {
    documentId: row.id,
    entityType: row.entity_type,
    entityId: row.entity_id,
    score: Number(score.toFixed(3)),
    title: row.title,
    snippet: snippetFor(row.body),
    highlights,
    sourceStreamId: row.source_stream_id,
    sourceStreamType: row.source_stream_type,
    sourceVisibility: row.source_visibility,
    promoted: row.promoted === 1,
    actorType: row.actor_type,
    metadata: safeParseJson(row.metadata_json),
    updatedAt: row.updated_at,
  };
};

export const parseCsv = (value: string | undefined): string[] | undefined => {
  if (value === undefined || value.length === 0) {
    return undefined;
  }

  return value
    .split(",")
    .map((s) => s.trim())
    .filter((s) => s.length > 0);
};

export const isSearchEntityType = Schema.is(SearchEntityTypeSchema);

export const extractTextPayload = (raw: string | null): string | null => {
  if (raw === null || raw.length === 0) {
    return null;
  }

  const decoded = Schema.decodeResult(Schema.fromJsonString(JsonRecordSchema))(raw);

  if (Result.isFailure(decoded)) {
    return null;
  }

  return Predicate.isString(decoded.success.text) ? decoded.success.text : null;
};
