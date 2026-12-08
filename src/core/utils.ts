import { createHash } from "node:crypto";
import { Effect, Predicate, Result, Schema } from "effect";
import { ValidationFailedError } from "./errors.js";
import { JsonRecordSchema } from "./schemas.js";
import type { JsonObject, JsonValue } from "./schemas.js";

export type SerializableValue =
  | JsonValue
  | undefined
  | readonly SerializableValue[]
  | { readonly [key: string]: SerializableValue };

export const stableJson = (input: SerializableValue): string => {
  if (input === null || input === undefined) {
    return JSON.stringify(null);
  }

  if (!Predicate.isObject(input)) {
    return JSON.stringify(input);
  }

  if (Array.isArray(input)) {
    const items: readonly SerializableValue[] = input;

    return `[${items.map((v) => stableJson(v)).join(",")}]`;
  }

  const recordEntries: readonly [string, SerializableValue][] = Object.entries(input);
  const sorted = recordEntries.toSorted(([a], [b]) => a.localeCompare(b));

  return `{${sorted.map(([k, v]) => `${JSON.stringify(k)}:${stableJson(v)}`).join(",")}}`;
};

export const parseJsonRecord = (value: string | JsonObject | null | undefined): JsonObject => {
  if (Predicate.isString(value)) {
    if (value.length === 0) {
      return {};
    }

    const decoded = Schema.decodeResult(Schema.fromJsonString(JsonRecordSchema))(value);

    return Result.isSuccess(decoded) ? decoded.success : {};
  }

  if (value === null || value === undefined) {
    return {};
  }

  return value;
};

export const sha256Hex = (input: string | Buffer): string =>
  createHash("sha256").update(input).digest("hex");

export const computeAuditEventHash = (params: {
  readonly prevHash: string;
  readonly eventType: string;
  readonly payloadJson: string;
  readonly createdAt: string;
}): string =>
  sha256Hex(`${params.prevHash}|${params.eventType}|${params.payloadJson}|${params.createdAt}`);

export const normalizeGrantLimits = (params: {
  readonly expiresAt: string | null;
  readonly maxUses: number | null;
}): Effect.Effect<
  { readonly normalizedExpiresAt: string | null; readonly maxUses: number | null },
  ValidationFailedError
> => {
  if (params.maxUses !== null && (!Number.isInteger(params.maxUses) || params.maxUses < 1)) {
    return Effect.fail(
      ValidationFailedError.make({ message: "maxUses must be a positive integer or null" }),
    );
  }

  if (params.expiresAt === null) {
    return Effect.succeed({ normalizedExpiresAt: null, maxUses: params.maxUses });
  }

  const parsedMs = Date.parse(params.expiresAt);

  if (Number.isNaN(parsedMs)) {
    return Effect.fail(
      ValidationFailedError.make({ message: "expiresAt must be an ISO-8601 timestamp or null" }),
    );
  }

  return Effect.succeed({
    normalizedExpiresAt: new Date(parsedMs).toISOString(),
    maxUses: params.maxUses,
  });
};

export const decodeStrictBase64 = (
  raw: string,
): Effect.Effect<Buffer, ValidationFailedError> => {
  const cleaned = raw.replaceAll(/\s+/gu, "");

  if (
    cleaned.length === 0 ||
    cleaned.length % 4 !== 0 ||
    !/^[A-Za-z0-9+/]*={0,2}$/u.test(cleaned)
  ) {
    return Effect.fail(
      ValidationFailedError.make({ message: "contentBase64 is not valid base64" }),
    );
  }

  return Effect.succeed(Buffer.from(cleaned, "base64"));
};

export const sanitizeDispositionFilename = (name: string): string => {
  let out = "";

  for (const ch of name) {
    const code = ch.codePointAt(0) ?? 0;

    out += code < 0x20 || ch === '"' || ch === "\\" ? "_" : ch;
  }

  return out;
};
