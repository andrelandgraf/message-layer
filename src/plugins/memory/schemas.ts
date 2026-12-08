import { createHash } from "node:crypto";
import { Predicate, Result, Schema } from "effect";
import { JsonRecordSchema } from "../../core/schemas.js";

const StreamTypeSchema = Schema.Literals(["channel", "thread"]);
const VisibilitySchema = Schema.Literals(["private", "public"]);

export const MEMORY_SCHEMA = [
  `CREATE TABLE IF NOT EXISTS memory_units (
    id TEXT PRIMARY KEY,
    org_id TEXT NOT NULL,
    source_stream_id TEXT NOT NULL,
    source_stream_type TEXT NOT NULL CHECK (source_stream_type IN ('channel','thread')),
    source_visibility TEXT NOT NULL CHECK (source_visibility IN ('private','public')),
    content_hash TEXT NOT NULL,
    canonical_text TEXT NOT NULL,
    summary TEXT NOT NULL,
    keywords_json TEXT NOT NULL DEFAULT '[]',
    created_by_actor_id TEXT NOT NULL,
    promoted INTEGER NOT NULL DEFAULT 0,
    promoted_at TEXT,
    promoted_by_actor_id TEXT,
    promotion_summary TEXT,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    UNIQUE (org_id, source_stream_id, content_hash),
    FOREIGN KEY (org_id) REFERENCES organizations(id) ON DELETE CASCADE
  )`,
  `CREATE TABLE IF NOT EXISTS memory_source_messages (
    memory_id TEXT NOT NULL,
    org_id TEXT NOT NULL,
    message_id TEXT NOT NULL,
    actor_id TEXT NOT NULL,
    created_at TEXT NOT NULL,
    PRIMARY KEY (memory_id, message_id),
    FOREIGN KEY (memory_id) REFERENCES memory_units(id) ON DELETE CASCADE
  )`,
  `CREATE INDEX IF NOT EXISTS idx_memory_units_stream ON memory_units(org_id, source_stream_id, created_at)`,
  `CREATE INDEX IF NOT EXISTS idx_memory_units_promoted ON memory_units(org_id, promoted, promoted_at)`,
  `CREATE INDEX IF NOT EXISTS idx_memory_source_message ON memory_source_messages(message_id)`,
];

export const MemoryRowSchema = Schema.Struct({
  id: Schema.String,
  org_id: Schema.String,
  source_stream_id: Schema.String,
  source_stream_type: StreamTypeSchema,
  source_visibility: VisibilitySchema,
  content_hash: Schema.String,
  canonical_text: Schema.String,
  summary: Schema.String,
  keywords_json: Schema.String,
  created_by_actor_id: Schema.String,
  promoted: Schema.Finite,
  promoted_at: Schema.NullOr(Schema.String),
  promoted_by_actor_id: Schema.NullOr(Schema.String),
  promotion_summary: Schema.NullOr(Schema.String),
  created_at: Schema.String,
  updated_at: Schema.String,
});

export type MemoryRow = typeof MemoryRowSchema.Type;

export const SourceMessageRowSchema = Schema.Struct({
  memory_id: Schema.String,
  message_id: Schema.String,
});

export const VisibilityRowSchema = Schema.Struct({
  visibility: VisibilitySchema,
});

export const MessagePartRowSchema = Schema.Struct({
  part_type: Schema.String,
  payload_json: Schema.NullOr(Schema.String),
});

export const MemoryIdRowSchema = Schema.Struct({
  memory_id: Schema.String,
});

export const CountRowSchema = Schema.Struct({
  n: Schema.Union([Schema.Finite, Schema.String]),
});

export const IdRowSchema = Schema.Struct({
  id: Schema.String,
});

export const PromoteBodySchema = Schema.Struct({
  summary: Schema.optional(Schema.String.check(Schema.isMaxLength(500))),
});

export type MemoryUnit = {
  readonly id: string;
  readonly orgId: string;
  readonly sourceStreamId: string;
  readonly sourceStreamType: "channel" | "thread";
  readonly sourceVisibility: "private" | "public";
  readonly canonicalText: string;
  readonly summary: string;
  readonly keywords: string[];
  readonly createdByActorId: string;
  readonly sourceMessageIds: string[];
  readonly promoted: boolean;
  readonly promotedAt: string | null;
  readonly promotedByActorId: string | null;
  readonly promotionSummary: string | null;
  readonly createdAt: string;
  readonly updatedAt: string;
};

export type MemoryIndexEvent =
  | { readonly kind: "upsert"; readonly unit: MemoryUnit }
  | { readonly kind: "delete"; readonly orgId: string; readonly memoryId: string };

export type MemoryIndexProvider = (event: MemoryIndexEvent) => void | Promise<void>;

const providers = new Set<MemoryIndexProvider>();

export const registerMemoryIndexProvider = (provider: MemoryIndexProvider): (() => void) => {
  providers.add(provider);

  return () => {
    providers.delete(provider);
  };
};

export const notifyProviders = async (event: MemoryIndexEvent): Promise<void> => {
  await Promise.allSettled(
    [...providers].map(async (provider) => {
      await provider(event);
    }),
  );
};

const STOPWORDS = new Set([
  "a", "an", "and", "are", "as", "at", "be", "but", "by", "for", "from", "has",
  "have", "i", "in", "is", "it", "its", "of", "on", "or", "so", "than", "that",
  "the", "their", "them", "then", "there", "this", "to", "was", "we", "were",
  "with", "you", "your", "our", "us", "if", "do", "does", "did", "not", "no",
  "yes", "ok", "ya", "yeah", "uh", "um", "hmm", "lol",
]);

const FILLER_PHRASES = new Set([
  "ok", "okay", "thanks", "thank you", "ty", "lol", "haha", "hey", "hi",
  "hello", "yes", "no", "yeah", "yep", "nope", "got it", "cool", "+1", "lgtm",
]);

export const normalizeText = (raw: string): string => raw.replaceAll(/\s+/gu, " ").trim();

export const isFiller = (text: string): boolean => {
  const lower = text.toLowerCase();

  return lower.length <= 2 || FILLER_PHRASES.has(lower);
};

export const chunkIntoCandidates = (normalized: string): string[] => {
  if (normalized.length <= 280) {
    return [normalized];
  }

  const sentences = normalized
    .split(/(?<=[.!?])\s+/gu)
    .map((s) => s.trim())
    .filter((s) => s.length > 0);

  return sentences.length === 0 ? [normalized] : sentences.slice(0, 8);
};

export const summarize = (canonical: string): string =>
  canonical.length <= 140 ? canonical : `${canonical.slice(0, 137)}…`;

export const extractKeywords = (canonical: string): string[] => {
  const seen = new Set<string>();
  const out: string[] = [];

  for (const rawToken of canonical.toLowerCase().split(/[^a-z0-9_-]+/gu)) {
    if (rawToken.length < 3 || STOPWORDS.has(rawToken) || seen.has(rawToken)) {
      continue;
    }

    seen.add(rawToken);
    out.push(rawToken);

    if (out.length >= 16) {
      break;
    }
  }

  return out;
};

export const contentHash = (orgId: string, streamId: string, canonical: string): string =>
  createHash("sha256").update(`${orgId}|${streamId}|${canonical.toLowerCase()}`).digest("hex");

const StringArraySchema = Schema.Array(Schema.String);

const parseKeywords = (raw: string): string[] => {
  const decoded = Schema.decodeResult(Schema.fromJsonString(StringArraySchema))(raw);

  return Result.isSuccess(decoded) ? [...decoded.success] : [];
};

export const mapRow = (row: MemoryRow, sourceMessageIds: string[]): MemoryUnit => ({
  id: row.id,
  orgId: row.org_id,
  sourceStreamId: row.source_stream_id,
  sourceStreamType: row.source_stream_type,
  sourceVisibility: row.source_visibility,
  canonicalText: row.canonical_text,
  summary: row.summary,
  keywords: parseKeywords(row.keywords_json),
  createdByActorId: row.created_by_actor_id,
  sourceMessageIds,
  promoted: row.promoted === 1,
  promotedAt: row.promoted_at,
  promotedByActorId: row.promoted_by_actor_id,
  promotionSummary: row.promotion_summary,
  createdAt: row.created_at,
  updatedAt: row.updated_at,
});

export const tokenize = (query: string): string[] =>
  query
    .toLowerCase()
    .split(/[^a-z0-9_-]+/gu)
    .filter((tok) => tok.length >= 2);

const escapeRegExp = (s: string): string =>
  s.replaceAll(/[.*+?^${}()|[\]\\]/gu, String.raw`\$&`);

export const scoreUnit = (unit: MemoryUnit, queryTokens: readonly string[]): number => {
  if (queryTokens.length === 0) {
    return 0;
  }

  const keywordSet = new Set(unit.keywords);
  const lower = unit.canonicalText.toLowerCase();
  let score = 0;

  for (const token of queryTokens) {
    if (keywordSet.has(token)) {
      score += 5;
      continue;
    }

    if (unit.keywords.some((kw) => kw.startsWith(token) || token.startsWith(kw))) {
      score += 2;
    }

    if (new RegExp(`\\b${escapeRegExp(token)}\\b`, "u").test(lower)) {
      score += 3;
    }
  }

  const ageMs = Date.now() - new Date(unit.updatedAt).getTime();
  const days = Math.max(0, ageMs / (1000 * 60 * 60 * 24));

  return score + Math.max(0, 1 - days / 30);
};

export const highlightMatches = (canonical: string, queryTokens: readonly string[]): string[] => {
  if (queryTokens.length === 0) {
    return [];
  }

  const out: string[] = [];
  const lower = canonical.toLowerCase();

  for (const token of queryTokens) {
    const idx = lower.indexOf(token);

    if (idx === -1) {
      continue;
    }

    const start = Math.max(0, idx - 24);
    const end = Math.min(canonical.length, idx + token.length + 24);
    const slice = canonical.slice(start, end);

    out.push(start > 0 ? `…${slice}` : slice);

    if (out.length >= 3) {
      break;
    }
  }

  return out;
};

export const clampLimit = (raw: string | undefined): number => {
  const n = Number(raw ?? "20");

  return !Number.isFinite(n) || n <= 0 ? 20 : Math.min(100, Math.floor(n));
};

export const extractTextFromPayload = (raw: string | null): string | null => {
  if (raw === null || raw.length === 0) {
    return null;
  }

  const decoded = Schema.decodeResult(Schema.fromJsonString(JsonRecordSchema))(raw);

  if (Result.isFailure(decoded)) {
    return null;
  }

  const { text } = decoded.success;

  return Predicate.isString(text) && text.trim().length > 0 ? text : null;
};
