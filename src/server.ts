import { NodeRuntime } from "@effect/platform-node";
import { Effect, Predicate } from "effect";
import { startServer } from "./server-runtime.js";

const program = Effect.scoped(
  Effect.gen(function* () {
    const server = yield* Effect.acquireRelease(
      Effect.promise(async () => startServer()),
      (running) => Effect.promise(async () => running.close()),
    );

    const wsEnabled = server.config.plugins.some((plugin) =>
      Predicate.isString(plugin) ? plugin === "websocket" : plugin.name === "websocket",
    );

    yield* Effect.logInfo(
      `message-layer listening on ${server.address} adapter=${server.config.storage.adapter} ws=${wsEnabled ? "on" : "off"}`,
    );

    return yield* Effect.never;
  }),
);

NodeRuntime.runMain(program);
