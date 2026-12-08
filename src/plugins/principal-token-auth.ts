import type { IncomingMessage, Server as HttpServer } from "node:http";
import type { ServerPlugin } from "../plugins.js";
import { ReplayWindow, claimsToPrincipal, verifyJwt } from "./principal-token-auth/jwt.js";

export { mintPrincipalToken } from "./principal-token-auth/jwt.js";

export type PrincipalTokenAuthOptions = {
  /** Env var holding the HS256 signing secret. Default `MESSAGE_LAYER_TOKEN_SECRET`. */
  readonly envKey?: string;
  /** Query parameter to read the token from. Default `token`. */
  readonly queryName?: string;
  /**
   * When true (default), validated requests also receive an injected API key header
   * so a coexisting `api-key-header-auth` plugin accepts them.
   */
  readonly injectApiKey?: boolean;
  /** Env var of the API key to inject when `injectApiKey` is true. */
  readonly apiKeyEnvKey?: string;
  /** Header name to set the API key under. Defaults to `x-api-key`. */
  readonly apiKeyHeader?: string;
  /** URL path prefixes the plugin acts on. Defaults to `["/v1/"]`. */
  readonly protectedPrefixes?: readonly string[];
  /** Reject replayed `jti` values when > 0. Defaults to `0` (disabled). */
  readonly replayWindowSeconds?: number;
};

type ResolvedTokenAuthConfig = {
  readonly envKey: string;
  readonly queryName: string;
  readonly apiKeyHeader: string;
  readonly apiKeyEnvKey: string;
  readonly protectedPrefixes: readonly string[];
  readonly injectApiKey: boolean;
  readonly replay: ReplayWindow;
};

const readBearerToken = (request: Request): string | null => {
  const auth = request.headers.get("authorization");

  if (auth === null) {
    return null;
  }

  const match = /^Bearer\s+(?<token>.+)$/iu.exec(auth);
  const token = match?.groups?.token?.trim();

  return token !== undefined && token.length > 0 ? token : null;
};

const pathInScope = (prefixes: readonly string[], pathname: string): boolean =>
  prefixes.some((prefix) => pathname.startsWith(prefix));

const rewriteAuthorizedRequest = async (
  request: Request,
  principalHeader: string,
  cfg: ResolvedTokenAuthConfig,
  env: NodeJS.ProcessEnv,
): Promise<Request> => {
  const rewritten = new Headers(request.headers);

  rewritten.set("x-principal", principalHeader);

  if (cfg.injectApiKey) {
    const apiKey = env[cfg.apiKeyEnvKey];

    if (apiKey !== undefined && apiKey.length > 0) {
      rewritten.set(cfg.apiKeyHeader, apiKey);
    }
  }

  return new Request(request.url, {
    method: request.method,
    headers: rewritten,
    body:
      request.method === "GET" || request.method === "HEAD"
        ? null
        : await request.clone().arrayBuffer(),
    redirect: request.redirect,
    integrity: request.integrity,
  });
};

const handleHttpAuth = async (
  request: Request,
  cfg: ResolvedTokenAuthConfig,
  env: NodeJS.ProcessEnv,
): Promise<{ readonly kind: "pass" } | { readonly kind: "reject"; readonly response: Response } | { readonly kind: "rewrite"; readonly request: Request }> => {
  const url = new URL(request.url);

  if (!pathInScope(cfg.protectedPrefixes, url.pathname)) {
    return { kind: "pass" };
  }

  const secret = env[cfg.envKey];

  if (secret === undefined || secret.length === 0) {
    return { kind: "pass" };
  }

  const token = readBearerToken(request) ?? url.searchParams.get(cfg.queryName);

  if (token === null || token.length === 0) {
    return { kind: "pass" };
  }

  const claims = verifyJwt(token, secret);

  if (claims === null) {
    return { kind: "pass" };
  }

  if (!cfg.replay.check(claims.jti, claims.exp)) {
    return {
      kind: "reject",
      response: Response.json({ error: "token already used" }, { status: 401 }),
    };
  }

  const principal = claimsToPrincipal(claims);

  if (principal === null) {
    return { kind: "pass" };
  }

  return {
    kind: "rewrite",
    request: await rewriteAuthorizedRequest(request, JSON.stringify(principal), cfg, env),
  };
};

const handleUpgradeAuth = (
  req: IncomingMessage,
  cfg: ResolvedTokenAuthConfig,
  env: NodeJS.ProcessEnv,
): void => {
  const url = new URL(req.url ?? "/", "http://localhost");

  if (!pathInScope(cfg.protectedPrefixes, url.pathname)) {
    return;
  }

  const secret = env[cfg.envKey];

  if (secret === undefined || secret.length === 0) {
    return;
  }

  const token = url.searchParams.get(cfg.queryName);

  if (token === null || token.length === 0) {
    return;
  }

  const claims = verifyJwt(token, secret);

  if (claims === null || !cfg.replay.check(claims.jti, claims.exp)) {
    return;
  }

  const principal = claimsToPrincipal(claims);

  if (principal === null) {
    return;
  }

  req.headers["x-principal"] = JSON.stringify(principal);

  if (cfg.injectApiKey) {
    const apiKey = env[cfg.apiKeyEnvKey];

    if (apiKey !== undefined && apiKey.length > 0) {
      req.headers[cfg.apiKeyHeader.toLowerCase()] = apiKey;
    }
  }
};

export const principalTokenAuthPlugin = (
  options: PrincipalTokenAuthOptions = {},
): ServerPlugin => {
  const cfg: ResolvedTokenAuthConfig = {
    envKey: options.envKey ?? "MESSAGE_LAYER_TOKEN_SECRET",
    queryName: options.queryName ?? "token",
    apiKeyHeader: options.apiKeyHeader ?? "x-api-key",
    apiKeyEnvKey: options.apiKeyEnvKey ?? "MESSAGE_LAYER_API_KEY",
    protectedPrefixes: options.protectedPrefixes ?? ["/v1/"],
    injectApiKey: options.injectApiKey !== false,
    replay: new ReplayWindow(options.replayWindowSeconds ?? 0),
  };

  let capturedEnv: NodeJS.ProcessEnv | null = null;

  return {
    name: "principal-token-auth",
    setup: (ctx) => {
      capturedEnv = ctx.env;

      ctx.wrapFetch((handler) => async (request, ...args) => {
        if (!(request instanceof Request)) {
          return handler(request, ...args);
        }

        const outcome = await handleHttpAuth(request, cfg, ctx.env);

        if (outcome.kind === "reject") {
          return outcome.response;
        }

        if (outcome.kind === "rewrite") {
          return handler(outcome.request, ...args);
        }

        return handler(request, ...args);
      });
    },

    // Both this plugin and `api-key-header-auth` prepend upgrade listeners; register this
    // plugin after `api-key-header-auth` so it rewrites headers before the key check runs.
    onServerBound: (server: HttpServer) => {
      server.prependListener("upgrade", (req: IncomingMessage) => {
        handleUpgradeAuth(req, cfg, capturedEnv ?? process.env);
      });
    },
  };
};
