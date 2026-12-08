import type { ServerPlugin } from "../plugins.js";

export type RequestLoggingOptions = {
  /** Prefix prepended to every log line. Defaults to `"[ml]"`. */
  readonly prefix?: string;
};

export const requestLoggingPlugin = (options: RequestLoggingOptions = {}): ServerPlugin => {
  const prefix = options.prefix ?? "[ml]";

  return {
    name: "request-logging",
    setup: (ctx) => {
      ctx.wrapFetch((handler) => async (request, ...args) => {
        const start = Date.now();
        const response = await handler(request, ...args);
        const durationMs = Date.now() - start;
        const { pathname } = new URL(request.url);

        ctx.logger(
          `${prefix} ${request.method} ${pathname} -> ${response.status} (${durationMs}ms)`,
        );

        return response;
      });
    },
  };
};
