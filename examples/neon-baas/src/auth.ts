import { createRemoteJWKSet, customFetch, errors, jwtVerify } from "jose";

const DEFAULT_USER_SCOPES: readonly string[] = [
  "channel:create",
  "thread:create",
  "message:append",
  "stream:read",
  "cursor:write",
  "artifact:create",
  "artifact:read",
];

const ALLOWED_ALGORITHMS = ["EdDSA", "RS256", "ES256"] as const;

export type NeonAuthVerifierOptions = {
  readonly jwksUrl: string;
  readonly issuer?: string;
  readonly audience?: string;
  readonly defaultOrgId?: string;
  readonly refreshCooldownMs?: number;
  readonly fetch?: (url: string) => Promise<Response>;
};

export type VerifiedNeonIdentity = {
  readonly subject: string;
  readonly orgId: string;
  readonly displayName: string;
  readonly scopes: readonly string[];
  readonly expiresAtMs: number;
};

export type NeonAuthVerifier = {
  readonly verifyRequest: (request: Request) => Promise<VerifiedNeonIdentity | null>;
};

export class AuthBackendUnavailableError extends Error {
  public readonly cause: unknown;

  constructor(message: string, cause?: unknown) {
    super(message);
    this.name = "AuthBackendUnavailableError";
    this.cause = cause;
  }
}

const extractBearerToken = (request: Request): string | null => {
  const header = request.headers.get("authorization");

  if (header === null) {
    return null;
  }

  const [scheme, token, ...rest] = header.trim().split(/\s+/u);

  if (scheme?.toLowerCase() !== "bearer" || token === undefined || rest.length > 0) {
    return null;
  }

  return token;
};

const extractScopes = (payload: Record<string, unknown>): readonly string[] => {
  if (Array.isArray(payload.scopes)) {
    const valid = payload.scopes.filter(
      (item): item is string => typeof item === "string" && item.trim().length > 0,
    );

    if (valid.length > 0) {
      return valid;
    }
  }

  if (typeof payload.scope === "string" && payload.scope.trim().length > 0) {
    return payload.scope.trim().split(/\s+/u);
  }

  return DEFAULT_USER_SCOPES;
};

const isInvalidTokenError = (error: unknown): boolean =>
  error instanceof errors.JWKSNoMatchingKey ||
  error instanceof errors.JWKSMultipleMatchingKeys ||
  error instanceof errors.JWSInvalid ||
  error instanceof errors.JWSSignatureVerificationFailed ||
  error instanceof errors.JWTExpired ||
  error instanceof errors.JWTClaimValidationFailed ||
  error instanceof errors.JWTInvalid ||
  error instanceof errors.JOSEAlgNotAllowed ||
  error instanceof errors.JOSENotSupported;

export const createNeonAuthVerifier = (options: NeonAuthVerifierOptions): NeonAuthVerifier => {
  const customFetcher = options.fetch;

  const jwks = createRemoteJWKSet(new URL(options.jwksUrl), {
    cooldownDuration: options.refreshCooldownMs ?? 30_000,
    ...(customFetcher === undefined
      ? {}
      : {
          [customFetch]: async (url: string) => customFetcher(url),
        }),
  });

  const verifyRequest = async (request: Request): Promise<VerifiedNeonIdentity | null> => {
    const token = extractBearerToken(request);

    if (token === null) {
      return null;
    }

    let payload: Record<string, unknown>;

    try {
      const verified = await jwtVerify(token, jwks, {
        algorithms: [...ALLOWED_ALGORITHMS],
        issuer: options.issuer,
        audience: options.audience,
        requiredClaims: ["exp"],
        clockTolerance: 5,
      });

      payload = verified.payload;
    } catch (error) {
      if (isInvalidTokenError(error)) {
        return null;
      }

      throw new AuthBackendUnavailableError(
        error instanceof Error ? error.message : String(error),
        error,
      );
    }

    if (typeof payload.sub !== "string" || payload.sub.length === 0) {
      return null;
    }

    if (typeof payload.exp !== "number" || !Number.isFinite(payload.exp)) {
      return null;
    }

    const orgId =
      typeof payload.org_id === "string" && payload.org_id.length > 0
        ? payload.org_id
        : options.defaultOrgId;

    if (orgId === undefined || orgId.length === 0) {
      return null;
    }

    const displayName =
      typeof payload.name === "string" && payload.name.trim().length > 0
        ? payload.name.trim()
        : typeof payload.email === "string" && payload.email.trim().length > 0
          ? payload.email.trim()
          : payload.sub;

    return {
      subject: payload.sub,
      orgId,
      displayName,
      scopes: extractScopes(payload),
      expiresAtMs: payload.exp * 1000,
    };
  };

  return { verifyRequest };
};
