import { resolve } from "node:path";
import { defineConfig } from "vitest/config";

export default defineConfig({
  resolve: {
    alias: [
      {
        find: "message-layer/transports/neon-durable-streams",
        replacement: resolve(import.meta.dirname, "src/transports/neon-durable-streams.ts"),
      },
      {
        find: "message-layer/plugins/neon-durable-streams",
        replacement: resolve(import.meta.dirname, "src/plugins/neon-durable-streams.ts"),
      },
      {
        find: "message-layer/storage/s3",
        replacement: resolve(import.meta.dirname, "src/storage/s3.ts"),
      },
      {
        find: "message-layer/mcp",
        replacement: resolve(import.meta.dirname, "src/mcp/index.ts"),
      },
      {
        find: /^message-layer$/u,
        replacement: resolve(import.meta.dirname, "src/index.ts"),
      },
    ],
  },
  test: {
    include: ["tests/**/*.test.ts"],
    exclude: ["tests/live/**"],
    testTimeout: 30_000,
    coverage: {
      provider: "v8",
      reporter: ["text", "json-summary", "lcov"],
      include: ["src/**/*.ts"],
      exclude: ["src/**/*.d.ts", "src/server.ts"],
      thresholds: {
        statements: 100,
        branches: 100,
        functions: 100,
        lines: 100,
      },
    },
  },
});
