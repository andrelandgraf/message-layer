import { Context, Effect, Layer, Predicate, Schema } from "effect";
import { DatabaseService } from "./db.js";
import type { DatabaseError } from "./errors.js";
import { EventTypeSchema } from "./schemas.js";
import type { AuditRow, AuditVerificationResult } from "./types.js";
import { computeAuditEventHash, parseJsonRecord } from "./utils.js";

const AuditEventRowSchema = Schema.Struct({
  id: Schema.String,
  event_type: EventTypeSchema,
  payload_json: Schema.String,
  prev_hash: Schema.NullOr(Schema.String),
  event_hash: Schema.String,
  created_at: Schema.String,
});

const ACTOR_ATTRIBUTION_FIELDS = [
  "actorId",
  "createdByActorId",
  "resolverActorId",
  "revokedByActorId",
  "redactedByActorId",
  "promotedByActorId",
  "deletedByActorId",
  "addedByActorId",
  "removedByActorId",
  "indexedByActorId",
] as const;

const actorAppearsIn = (row: AuditRow, target: string): boolean => {
  for (const field of ACTOR_ATTRIBUTION_FIELDS) {
    const candidate = row.payload[field];

    if (Predicate.isString(candidate) && candidate === target) {
      return true;
    }
  }

  return false;
};

type RawAuditRow = typeof AuditEventRowSchema.Type;

const verifyRawHashChain = (rows: readonly RawAuditRow[]): AuditVerificationResult => {
  let prev = "";

  for (const [index, row] of rows.entries()) {
    const expectedPrev = prev.length === 0 ? null : prev;

    if (row.prev_hash !== expectedPrev) {
      return { valid: false, firstBadIndex: index, total: rows.length };
    }

    const expectedHash = computeAuditEventHash({
      prevHash: prev,
      eventType: row.event_type,
      payloadJson: row.payload_json,
      createdAt: row.created_at,
    });

    if (row.event_hash !== expectedHash) {
      return { valid: false, firstBadIndex: index, total: rows.length };
    }

    prev = row.event_hash;
  }

  return { valid: true, firstBadIndex: null, total: rows.length };
};

export type AuditRowsOptions = {
  readonly actorId?: string;
  readonly limit?: number;
};

export class AuditService extends Context.Service<
  AuditService,
  {
    readonly auditRows: (
      orgId: string,
      options?: AuditRowsOptions,
    ) => Effect.Effect<AuditRow[], DatabaseError>;
    readonly verifyAuditChain: (
      orgId: string,
    ) => Effect.Effect<AuditVerificationResult, DatabaseError>;
  }
>()("message-layer/core/audit/AuditService") {
  static readonly make = Effect.gen(function* () {
    const db = yield* DatabaseService;

    const auditRows = Effect.fn("audit.rows")(function* (
      orgId: string,
      options: AuditRowsOptions = {},
    ) {
      const rows = yield* db.queryRows(
        "SELECT id,event_type,payload_json,prev_hash,event_hash,created_at FROM audit_events WHERE org_id=? ORDER BY audit_seq ASC",
        [orgId],
        AuditEventRowSchema,
      );

      const all: AuditRow[] = rows.map((row) => ({
        id: row.id,
        eventType: row.event_type,
        payload: parseJsonRecord(row.payload_json),
        prevHash: row.prev_hash,
        eventHash: row.event_hash,
        createdAt: row.created_at,
      }));

      const filterActorId = options.actorId;

      const filtered =
        filterActorId === undefined || filterActorId.length === 0
          ? all
          : all.filter((row) => actorAppearsIn(row, filterActorId));

      if (options.limit !== undefined && options.limit > 0 && filtered.length > options.limit) {
        return filtered.slice(-options.limit);
      }

      return filtered;
    });

    const verifyAuditChain = Effect.fn("audit.verify_chain")(function* (orgId: string) {
      const rows = yield* db.queryRows(
        "SELECT id,event_type,payload_json,prev_hash,event_hash,created_at FROM audit_events WHERE org_id=? ORDER BY audit_seq ASC",
        [orgId],
        AuditEventRowSchema,
      );

      return verifyRawHashChain(rows);
    });

    return { auditRows, verifyAuditChain };
  });

  static readonly layer: Layer.Layer<AuditService, never, DatabaseService> = Layer.effect(
    this,
    this.make,
  );
}
