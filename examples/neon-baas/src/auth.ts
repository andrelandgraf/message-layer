import { createPublicKey, verify } from "node:crypto";
import type { JsonWebKey, KeyObject } from "node:crypto";
import { Result, Schema } from "effect";

const DEFAULT_USER_SCOPES: readonly string[] = [
  "channel:create",
  "thread:create",
  "message:append",
  "stream:read",
];

const JwtHeaderSchema = Schema.Struct({
  alg: Schema.String,
  kid: Schema.optional(Schema.String),
});

const JwtPayloadSchema = Schema.Struct({
  sub: Schema.String,
  iss: Schema.optional(Schema.String),
  aud: Schema.optional(Schema.Union([Schema.String, Schema.Array(Schema.String)])),
  exp: Schema.optional(Schema.Finite),
  nbf: Schema.optional(Schema.Finite),
  org_id: Schema.optional(Schema.String),
  name: Schema.optional(Schema.String),
  email: Schema.optional(Schema.String),
  scopes: Schema.optional(Schema.Array(Schema.String)),
});

const JwkKeySchema = Schema.Struct({
  kty: Schema.String,
  kid: Schema.optional(Schema.String),
  alg: Schema.optional(Schema.String),
  use: Schema.optional(Schema.String),
  crv: Schema.optional(Schema.String),
  x: Schema.optional(Schema.String),
  y: Schema.optional(Schema.String),
  n: Schema.optional(Schema.String),
  e: Schema.optional(Schema.String),
});

const JwksDocumentSchema = Schema.Struct({
  keys: Schema.Array(JwkKeySchema),
});

type JwkEntry = Schema.Schema.Type<typeof JwkKeySchema>;

export type VerifiedNeonAuthIdentity = {
  readonly subject: string;
  readonly orgId: string;
  readonly displayName: string;
  readonly scopes: readonly string[];
};

export type NeonAuthVerifierOptions = {
  readonly jwksUrl: string;
  readonly issuer?: string;
  readonly audience?: string;
  readonly defaultOrgId?: string;
  readonly cacheTtlMs?: number;
  readonly refreshCooldownMs?: number;
  readonly fetch?: (url: string) => Promise<Response>;
};

export type NeonAuthVerifier = {
  readonly verifyRequest: (request: Request) => Promise<VerifiedNeonAuthIdentity | null>;
};

const decodeBase64UrlText = (segment: string): string =>
  Buffer.from(segment, "base64url").toString("utf8");

const verifyJwtSignature = (
  alg: string,
  signingInput: Buffer,
  signature: Buffer,
  publicKey: KeyObject,
): boolean => {
  if (alg === "EdDSA") {
    return verify(null, signingInput, publicKey, signature);
  }

  if (alg === "RS256") {
    return verify("sha256", signingInput, publicKey, signature);
  }

  if (alg === "ES256") {
    return verify("sha256", signingInput, { key: publicKey, dsaEncoding: "ieee-p1363" }, signature);
  }

  return false;
};

const toCryptoJwk = (entry: JwkEntry): JsonWebKey => ({
  kty: entry.kty,
  crv: entry.crv,
  x: entry.x,
  y: entry.y,
  n: entry.n,
  e: entry.e,
});

const parseBearerToken = (request: Request): string | null => {
  const header = request.headers.get("authorization");

  if (header === null) {
    return null;
  }

  const [scheme, token, ...rest] = header.trim().split(/\s+/u);

  if (
    scheme?.toLowerCase() !== "bearer" ||
    token === undefined ||
    token.length === 0 ||
    rest.length > 0
  ) {
    return null;
  }

  return token;
};

const matchesAudience = (
  expected: string | undefined,
  actual: string | readonly string[] | undefined,
): boolean => {
  if (expected === undefined) {
    return true;
  }

  if (typeof actual === "string") {
    return actual === expected;
  }

  if (Array.isArray(actual)) {
    return actual.includes(expected);
  }

  return false;
};

export const createNeonAuthVerifier = (options: NeonAuthVerifierOptions): NeonAuthVerifier => {
  const fetchFn = options.fetch ?? (async (url: string) => globalThis.fetch(url));
  const cacheTtlMs = options.cacheTtlMs ?? 300_000;
  const refreshCooldownMs = options.refreshCooldownMs ?? 30_000;

  let cachedKeys: readonly JwkEntry[] = [];
  let cacheExpiresAt = 0;
  let lastForceRefreshAt = 0;

  const loadJwks = async (forceRefresh: boolean): Promise<readonly JwkEntry[]> => {
    const now = Date.now();

    if (!forceRefresh && cachedKeys.length > 0 && now < cacheExpiresAt) {
      return cachedKeys;
    }

    if (forceRefresh && now - lastForceRefreshAt < refreshCooldownMs) {
      return cachedKeys;
    }

    if (forceRefresh) {
      lastForceRefreshAt = now;
    }

    const response = await fetchFn(options.jwksUrl);

    if (!response.ok) {
      throw new Error(`JWKS fetch failed (${response.status}) from ${options.jwksUrl}`);
    }

    const body = await response.text();
    const decoded = Schema.decodeResult(Schema.fromJsonString(JwksDocumentSchema))(body);

    if (Result.isFailure(decoded)) {
      throw new Error(`Invalid JWKS document from ${options.jwksUrl}`);
    }

    cachedKeys = decoded.success.keys;
    cacheExpiresAt = now + cacheTtlMs;

    return cachedKeys;
  };

  const selectCandidateKeys = async (kid: string | undefined): Promise<readonly JwkEntry[]> => {
    const keys = await loadJwks(false);
    const matching = kid === undefined ? keys : keys.filter((key) => key.kid === kid);

    if (matching.length > 0) {
      return matching;
    }

    const refreshed = await loadJwks(true);

    return kid === undefined ? refreshed : refreshed.filter((key) => key.kid === kid);
  };

  return {
    verifyRequest: async (request: Request): Promise<VerifiedNeonAuthIdentity | null> => {
      const token = parseBearerToken(request);

      if (token === null) {
        return null;
      }

      const parts = token.split(".");

      if (parts.length !== 3) {
        return null;
      }

      const [headerPart, payloadPart, signaturePart] = parts;

      if (headerPart === undefined || payloadPart === undefined || signaturePart === undefined) {
        return null;
      }

      const headerDecoded = Schema.decodeResult(Schema.fromJsonString(JwtHeaderSchema))(
        decodeBase64UrlText(headerPart),
      );

      if (Result.isFailure(headerDecoded)) {
        return null;
      }

      const payloadDecoded = Schema.decodeResult(Schema.fromJsonString(JwtPayloadSchema))(
        decodeBase64UrlText(payloadPart),
      );

      if (Result.isFailure(payloadDecoded)) {
        return null;
      }

      const header = headerDecoded.success;
      const payload = payloadDecoded.success;
      const nowSeconds = Math.floor(Date.now() / 1000);

      if (payload.exp !== undefined && payload.exp <= nowSeconds) {
        return null;
      }

      if (payload.nbf !== undefined && payload.nbf > nowSeconds) {
        return null;
      }

      if (options.issuer !== undefined && payload.iss !== options.issuer) {
        return null;
      }

      if (!matchesAudience(options.audience, payload.aud)) {
        return null;
      }

      const orgId = payload.org_id ?? options.defaultOrgId;

      if (orgId === undefined || orgId.trim().length === 0) {
        return null;
      }

      const candidates = await selectCandidateKeys(header.kid);
      const signingInput = Buffer.from(`${headerPart}.${payloadPart}`, "utf8");
      const signature = Buffer.from(signaturePart, "base64url");

      const verified = candidates.some((entry) => {
        try {
          const publicKey = createPublicKey({ key: toCryptoJwk(entry), format: "jwk" });

          return verifyJwtSignature(header.alg, signingInput, signature, publicKey);
        } catch {
          return false;
        }
      });

      if (!verified) {
        return null;
      }

      return {
        subject: payload.sub,
        orgId,
        displayName: payload.name ?? payload.email ?? payload.sub,
        scopes:
          payload.scopes === undefined ? [...DEFAULT_USER_SCOPES] : [...payload.scopes],
      };
    },
  };
};
