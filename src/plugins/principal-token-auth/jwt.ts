import { createHmac, timingSafeEqual } from "node:crypto";
import { Predicate, Result, Schema } from "effect";
import { PrincipalSchema } from "../../types.js";
import type { Principal } from "../../types.js";

export type DecodedClaims = {
  readonly sub: string;
  readonly oid: string;
  readonly scp: readonly string[];
  readonly pvd: string;
  readonly iat: number;
  readonly exp: number;
  readonly jti: string;
};

const JwtHeaderSchema = Schema.Struct({
  alg: Schema.Literal("HS256"),
  typ: Schema.optional(Schema.Literal("JWT")),
});

const JwtPayloadSchema = Schema.Struct({
  sub: Schema.String,
  oid: Schema.String,
  exp: Schema.Finite,
  iat: Schema.Finite,
  jti: Schema.String,
  scp: Schema.Unknown.pipe(Schema.Array, Schema.optional),
  pvd: Schema.optional(Schema.String),
});

const base64UrlEncode = (value: Buffer | string): string => {
  const buf = Predicate.isString(value) ? Buffer.from(value, "utf8") : value;

  return buf
    .toString("base64")
    .replace(/[=]+$/u, "")
    .replaceAll("+", "-")
    .replaceAll("/", "_");
};

const base64UrlDecode = (input: string): Buffer => {
  const normalized = input.replaceAll("-", "+").replaceAll("_", "/");
  const padLen = (4 - (normalized.length % 4)) % 4;

  return Buffer.from(`${normalized}${"=".repeat(padLen)}`, "base64");
};

const safeEqualsBuffer = (a: Buffer, b: Buffer): boolean => {
  if (a.length !== b.length) {
    const filler = Buffer.alloc(a.length);

    timingSafeEqual(a, filler);

    return false;
  }

  return timingSafeEqual(a, b);
};

const decodeJsonBase64Url = <A, I>(segment: string, schema: Schema.Codec<A, I>): A | null => {
  const raw = base64UrlDecode(segment).toString("utf8");
  const decoded = Schema.decodeResult(Schema.fromJsonString(schema))(raw);

  return Result.isSuccess(decoded) ? decoded.success : null;
};

const splitJwtParts = (
  token: string,
): readonly [string, string, string] | null => {
  const parts = token.split(".");

  if (parts.length !== 3) {
    return null;
  }

  const [encodedHeader, encodedPayload, encodedSig] = parts;

  if (
    encodedHeader === undefined ||
    encodedHeader.length === 0 ||
    encodedPayload === undefined ||
    encodedPayload.length === 0 ||
    encodedSig === undefined ||
    encodedSig.length === 0
  ) {
    return null;
  }

  return [encodedHeader, encodedPayload, encodedSig];
};

export const verifyJwt = (token: string, secret: string): DecodedClaims | null => {
  const parts = splitJwtParts(token);

  if (parts === null) {
    return null;
  }

  const [encodedHeader, encodedPayload, encodedSig] = parts;

  if (decodeJsonBase64Url(encodedHeader, JwtHeaderSchema) === null) {
    return null;
  }

  const signingInput = `${encodedHeader}.${encodedPayload}`;
  const expected = createHmac("sha256", secret).update(signingInput).digest();

  if (!safeEqualsBuffer(base64UrlDecode(encodedSig), expected)) {
    return null;
  }

  const payload = decodeJsonBase64Url(encodedPayload, JwtPayloadSchema);

  if (payload === null) {
    return null;
  }

  const now = Math.floor(Date.now() / 1000);

  if (payload.exp <= now || payload.iat > now + 60) {
    return null;
  }

  const scopes =
    payload.scp === undefined ? [] : payload.scp.filter((s): s is string => Predicate.isString(s));

  return {
    sub: payload.sub,
    oid: payload.oid,
    scp: scopes,
    pvd: payload.pvd ?? "principal-token-auth",
    iat: payload.iat,
    exp: payload.exp,
    jti: payload.jti,
  };
};

export const claimsToPrincipal = (claims: DecodedClaims): Principal | null => {
  const result = Schema.decodeResult(PrincipalSchema)({
    actorId: claims.sub,
    orgId: claims.oid,
    scopes: claims.scp,
    provider: claims.pvd,
  });

  if (Result.isFailure(result)) {
    return null;
  }

  return {
    actorId: result.success.actorId,
    orgId: result.success.orgId,
    scopes: [...result.success.scopes],
    provider: result.success.provider,
  };
};

/**
 * Process-local replay window keyed on `jti` with lazy expiry eviction.
 */
export class ReplayWindow {
  private readonly seen = new Map<string, number>();
  private readonly windowSeconds: number;

  constructor(windowSeconds: number) {
    this.windowSeconds = windowSeconds;
  }

  check(jti: string, exp: number): boolean {
    if (this.windowSeconds <= 0) {
      return true;
    }

    const now = Math.floor(Date.now() / 1000);

    if (this.seen.size > 0 && this.seen.size % 64 === 0) {
      for (const [key, value] of this.seen) {
        if (value <= now) {
          this.seen.delete(key);
        }
      }
    }

    const existing = this.seen.get(jti);

    if (existing !== undefined && existing > now) {
      return false;
    }

    this.seen.set(jti, exp);

    return true;
  }
}

export type MintPrincipalTokenInput = {
  readonly secret: string;
  readonly actorId: string;
  readonly orgId: string;
  readonly scopes?: readonly string[];
  readonly provider?: string;
  readonly ttlSeconds: number;
  readonly jti: string;
  readonly now?: () => Date;
};

export const mintPrincipalToken = (input: MintPrincipalTokenInput): string => {
  const now = Math.floor((input.now ?? (() => new Date()))().getTime() / 1000);
  const header = { alg: "HS256", typ: "JWT" };

  const payload: DecodedClaims = {
    sub: input.actorId,
    oid: input.orgId,
    scp: input.scopes ?? [],
    pvd: input.provider ?? "principal-token-auth",
    iat: now,
    exp: now + input.ttlSeconds,
    jti: input.jti,
  };

  const signingInput = `${base64UrlEncode(JSON.stringify(header))}.${base64UrlEncode(
    JSON.stringify(payload),
  )}`;

  const signature = base64UrlEncode(
    createHmac("sha256", input.secret).update(signingInput).digest(),
  );

  return `${signingInput}.${signature}`;
};
