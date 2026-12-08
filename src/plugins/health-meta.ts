import { Predicate } from "effect";
import type { ServerPlugin } from "../plugins.js";

export type HealthMetaOptions = {
  /** Include the storage adapter name in the response. Defaults to `true`. */
  readonly includeAdapter?: boolean;
  /** Optional version string to expose in `/health/meta`. */
  readonly version?: string;
};

export const healthMetaPlugin = (options: HealthMetaOptions = {}): ServerPlugin => {
  const includeAdapter = options.includeAdapter !== false;
  const { version } = options;

  return {
    name: "health-meta",
    registerRoutes: (ctx) => {
      ctx.app.get("/health/meta", (c) =>
        c.json({
          ok: true,
          adapter: includeAdapter ? ctx.config.storage.adapter : undefined,
          version,
          plugins: ctx.config.plugins.map((p) => (Predicate.isString(p) ? p : p.name)),
        }),
      );
    },
  };
};
