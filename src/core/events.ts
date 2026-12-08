import { Context, Effect, Layer, Result, Schema } from "effect";
import { InProcessEventBus } from "../event-bus.js";
import type { EventBus } from "../event-bus.js";
import { RuntimeClockId } from "./clock-id.js";
import type { SqlTransaction } from "./db.js";
import type { DatabaseError } from "./errors.js";
import { ValidationFailedError } from "./errors.js";
import { EventTypeSchema } from "./schemas.js";
import type { EventType, JsonObject } from "./schemas.js";
import type { DomainEvent } from "./types.js";
import { computeAuditEventHash, stableJson } from "./utils.js";

const PrevHashRowSchema = Schema.Struct({
  event_hash: Schema.NullOr(Schema.String),
});

export type EmitEventInput = {
  readonly orgId: string;
  readonly eventType: EventType;
  readonly payload: JsonObject;
  readonly streamId?: string | null;
  readonly streamSeq?: number | null;
};

type AppendAuditInput = {
  readonly tx: SqlTransaction;
  readonly orgId: string;
  readonly eventType: EventType;
  readonly payload: JsonObject;
  readonly createdAt: string;
  readonly auditId: string;
};

const validateEventType = (eventType: string): Effect.Effect<EventType, ValidationFailedError> => {
  const decoded = Schema.decodeUnknownResult(EventTypeSchema)(eventType);

  if (Result.isSuccess(decoded)) {
    return Effect.succeed(decoded.success);
  }

  return Effect.fail(
    ValidationFailedError.make({ message: `unsupported event type: ${eventType}` }),
  );
};

const appendAuditRow = Effect.fn("audit.append")(function* (input: AppendAuditInput) {
  const prev = yield* input.tx.queryRowOne(
    "SELECT event_hash FROM audit_events WHERE org_id=? ORDER BY audit_seq DESC LIMIT 1",
    [input.orgId],
    PrevHashRowSchema,
  );

  const prevHash = prev?.event_hash ?? "";
  const payloadJson = stableJson(input.payload);

  const eventHash = computeAuditEventHash({
    prevHash,
    eventType: input.eventType,
    payloadJson,
    createdAt: input.createdAt,
  });

  yield* input.tx.query(
    "INSERT INTO audit_events(id,org_id,event_type,payload_json,prev_hash,event_hash,created_at) VALUES (?,?,?,?,?,?,?)",
    [
      input.auditId,
      input.orgId,
      input.eventType,
      payloadJson,
      prevHash.length > 0 ? prevHash : null,
      eventHash,
      input.createdAt,
    ],
  );
});

export type EventBusApi = {
  readonly raw: EventBus;
  readonly publish: (event: DomainEvent) => Effect.Effect<void>;
  readonly publishAll: (events: readonly DomainEvent[]) => Effect.Effect<void>;
};

export class EventBusService extends Context.Service<EventBusService, EventBusApi>()(
  "message-layer/core/events/EventBusService",
) {
  static readonly make = (bus?: EventBus) =>
    Effect.sync(() => {
      const instance = bus ?? new InProcessEventBus();

      return {
        raw: instance,
        publish: (event: DomainEvent) =>
          Effect.sync(() => {
            instance.publish(event);
          }).pipe(Effect.withSpan("event_bus.publish", { attributes: { eventType: event.type } })),
        publishAll: (events: readonly DomainEvent[]) =>
          Effect.sync(() => {
            for (const event of events) {
              instance.publish(event);
            }
          }).pipe(
            Effect.withSpan("event_bus.publish_all", { attributes: { count: events.length } }),
          ),
      };
    });

  static readonly layer = (bus?: EventBus): Layer.Layer<EventBusService> =>
    Layer.effect(this, this.make(bus));
}

export type EventEmitterApi = {
  readonly emit: (
    tx: SqlTransaction,
    input: EmitEventInput,
  ) => Effect.Effect<DomainEvent, DatabaseError | ValidationFailedError>;
};

export class EventEmitterService extends Context.Service<EventEmitterService, EventEmitterApi>()(
  "message-layer/core/events/EventEmitterService",
) {
  static readonly make = Effect.gen(function* () {
    const clockId = yield* RuntimeClockId;

    const emit = Effect.fn("events.emit")(function* (tx: SqlTransaction, input: EmitEventInput) {
      const eventType = yield* validateEventType(input.eventType);
      const createdAt = yield* clockId.nowIso;
      const eventId = yield* clockId.nextId;
      const auditId = yield* clockId.nextId;
      const streamId = input.streamId ?? null;
      const streamSeq = input.streamSeq ?? null;

      yield* tx.query(
        "INSERT INTO events(id,org_id,stream_id,event_type,payload_json,stream_seq,created_at) VALUES (?,?,?,?,?,?,?)",
        [eventId, input.orgId, streamId, eventType, stableJson(input.payload), streamSeq, createdAt],
      );

      yield* appendAuditRow({
        tx,
        orgId: input.orgId,
        eventType,
        payload: input.payload,
        createdAt,
        auditId,
      });

      return {
        type: eventType,
        payload: input.payload,
        orgId: input.orgId,
        streamId,
        streamSeq,
        createdAt,
      };
    });

    return { emit };
  });

  static readonly layer: Layer.Layer<EventEmitterService, never, RuntimeClockId> = Layer.effect(
    this,
    this.make,
  );
}
