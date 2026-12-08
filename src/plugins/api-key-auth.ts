import { timingSafeEqual } from "node:crypto";
import type { IncomingMessage, Server as HttpServer } from "node:http";
import type { Socket } from "node:net";
import type { ServerPlugin } from "../plugins.js";

export type ApiKeyAuthOptions = {
  /** Request header the client sends the key in. Defaults to `"x-api-key"`. */
  readonly headerName?: string;
  /** Environment variable holding the expected secret. Defaults to `"MESSAGE_LAYER_API_KEY"`. */
  readonly envKey?: string;
  /** URL path prefixes that require authentication. Defaults to `["/v1/"]`. */
  readonly protectedPrefixes?: readonly string[];
  /**
   * When `true`, return `503 Service Unavailable` if the env variable is not set
   * instead of letting requests through.
   */
  readonly strict?: boolean;
};

/**
 * Constant-time string comparison. Runs `timingSafeEqual` on equal-length byte
 * buffers even when lengths differ so timing does not leak the expected secret length.
 */
const safeEquals = (a: string, b: string): boolean => {
  const ab = Buffer.from(a, "utf8");
  const bb = Buffer.from(b, "utf8");

  if (ab.length !== bb.length) {
    const filler = Buffer.alloc(ab.length);

    timingSafeEqual(ab, filler);

    return false;
  }

  return timingSafeEqual(ab, bb);
};

const jsonErrorResponse = (status: number, error: string): Response =>
  Response.json({ error }, { status });

const writeSocketError = (socket: Socket, statusLine: string): void => {
  socket.write(`${statusLine}\r\nConnection: close\r\nContent-Length: 0\r\n\r\n`);
  socket.destroy();
};

const readHeaderValue = (req: IncomingMessage, lowerHeaderName: string): string | undefined => {
  const raw = req.headers[lowerHeaderName];

  return Array.isArray(raw) ? raw[0] : raw;
};

export const apiKeyAuthPlugin = (options: ApiKeyAuthOptions = {}): ServerPlugin => {
  const headerName = options.headerName ?? "x-api-key";
  const lowerHeaderName = headerName.toLowerCase();
  const envKey = options.envKey ?? "MESSAGE_LAYER_API_KEY";
  const protectedPrefixes = options.protectedPrefixes ?? ["/v1/"];
  const strict = options.strict === true;

  let capturedEnv: NodeJS.ProcessEnv | null = null;

  const pathNeedsAuth = (pathname: string): boolean =>
    protectedPrefixes.some((prefix) => pathname.startsWith(prefix));

  return {
    name: "api-key-header-auth",
    setup: (ctx) => {
      capturedEnv = ctx.env;
      ctx.wrapFetch((next) => async (request, ...args) => {
        const path = new URL(request.url).pathname;

        if (!pathNeedsAuth(path)) {
          return next(request, ...args);
        }

        const configuredKey = ctx.env[envKey];

        if (configuredKey === undefined || configuredKey.length === 0) {
          return strict
            ? jsonErrorResponse(503, "api key not configured")
            : next(request, ...args);
        }

        const sent = request.headers.get(headerName);

        if (sent === null || !safeEquals(sent, configuredKey)) {
          return jsonErrorResponse(401, "invalid api key");
        }

        return next(request, ...args);
      });
    },

    // WebSocket upgrades bypass the HTTP fetch wrapper, so prepend an upgrade listener
    // before the websocket plugin to enforce the same API key gate.
    onServerBound: (server: HttpServer) => {
      server.prependListener("upgrade", (req: IncomingMessage, socket: Socket) => {
        const { pathname } = new URL(req.url ?? "/", "http://localhost");

        if (!pathNeedsAuth(pathname)) {
          return;
        }

        const env = capturedEnv ?? process.env;
        const configuredKey = env[envKey];

        if (configuredKey === undefined || configuredKey.length === 0) {
          if (strict) {
            writeSocketError(socket, "HTTP/1.1 503 Service Unavailable");
          }

          return;
        }

        const sent = readHeaderValue(req, lowerHeaderName);

        if (sent === undefined || sent.length === 0 || !safeEquals(sent, configuredKey)) {
          writeSocketError(socket, "HTTP/1.1 401 Unauthorized");
        }
      });
    },
  };
};
