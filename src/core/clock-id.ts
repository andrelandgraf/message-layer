import { randomUUID } from "node:crypto";
import { Clock, Context, Effect, Layer } from "effect";

export type RuntimeClockIdOptions = {
  readonly now?: () => Date;
  readonly id?: () => string;
};

export type RuntimeClockIdApi = {
  readonly nowIso: Effect.Effect<string>;
  readonly nextId: Effect.Effect<string>;
};

export class RuntimeClockId extends Context.Service<RuntimeClockId, RuntimeClockIdApi>()(
  "message-layer/core/clock-id/RuntimeClockId",
) {
  static readonly make = (options: RuntimeClockIdOptions = {}) =>
    Effect.sync(() => {
      const nowFn = options.now;
      const idFn = options.id;

      return {
        nowIso:
          nowFn === undefined
            ? Clock.currentTimeMillis.pipe(Effect.map((ms) => new Date(ms).toISOString()))
            : Effect.sync(() => nowFn().toISOString()),
        nextId:
          idFn === undefined
            ? Effect.sync(() => randomUUID().replaceAll("-", ""))
            : Effect.sync(() => idFn()),
      };
    });

  static readonly layer = (options: RuntimeClockIdOptions = {}): Layer.Layer<RuntimeClockId> =>
    Layer.effect(this, this.make(options));
}
