import { Effect, Schema } from "effect";
import type { ChannelDeps } from "./channels-threads.js";
import type { SqlTransaction } from "./db.js";
import type { Principal } from "./schemas.js";

const IdRowSchema = Schema.Struct({ id: Schema.String });
const StorageKeyRowSchema = Schema.Struct({ storage_key: Schema.String });

const purgeChannelStreamTables = (
  tx: SqlTransaction,
  placeholders: string,
  streamArgs: readonly string[],
  streamIds: readonly string[],
) =>
  Effect.gen(function* () {
    yield* tx.query(
      `DELETE FROM message_targets WHERE org_id=? AND stream_id IN (${placeholders})`,
      streamArgs,
    );
    yield* tx.query(
      `DELETE FROM message_parts WHERE message_id IN (SELECT id FROM messages WHERE org_id=? AND stream_id IN (${placeholders}))`,
      streamArgs,
    );
    yield* tx.query(
      `DELETE FROM messages WHERE org_id=? AND stream_id IN (${placeholders})`,
      streamArgs,
    );
    yield* tx.query(
      `DELETE FROM events WHERE org_id=? AND stream_id IN (${placeholders})`,
      streamArgs,
    );
    yield* tx.query(
      `DELETE FROM cursors WHERE org_id=? AND stream_id IN (${placeholders})`,
      streamArgs,
    );
    yield* tx.query(
      `DELETE FROM stream_counters WHERE stream_id IN (${placeholders})`,
      streamIds,
    );
    yield* tx.query(
      `DELETE FROM artifacts WHERE org_id=? AND stream_id IN (${placeholders})`,
      streamArgs,
    );
    yield* tx.query(
      `DELETE FROM grants WHERE org_id=? AND resource_type IN ('channel','thread') AND resource_id IN (${placeholders})`,
      streamArgs,
    );
    yield* tx.query(
      `DELETE FROM permission_requests WHERE org_id=? AND resource_type IN ('channel','thread') AND resource_id IN (${placeholders})`,
      streamArgs,
    );
  });

export const deleteChannelRowsInTx = (
  deps: ChannelDeps,
  tx: SqlTransaction,
  principal: Principal,
  channelId: string,
) =>
  Effect.gen(function* () {
    const threadRows = yield* tx.queryRows(
      "SELECT id FROM threads WHERE org_id=? AND channel_id=?",
      [principal.orgId, channelId],
      IdRowSchema,
    );

    const threadIds = threadRows.map((row) => row.id);
    const streamIds = [channelId, ...threadIds];
    const placeholders = streamIds.map(() => "?").join(",");
    const streamArgs = [principal.orgId, ...streamIds];

    const artifactRows = yield* tx.queryRows(
      `SELECT storage_key FROM artifacts WHERE org_id=? AND stream_id IN (${placeholders})`,
      streamArgs,
      StorageKeyRowSchema,
    );

    yield* purgeChannelStreamTables(tx, placeholders, streamArgs, streamIds);

    yield* tx.query("DELETE FROM memberships WHERE org_id=? AND channel_id=?", [
      principal.orgId,
      channelId,
    ]);
    yield* tx.query(
      "UPDATE registered_commands SET status='disabled' WHERE org_id=? AND channel_id=?",
      [principal.orgId, channelId],
    );
    yield* tx.query("DELETE FROM threads WHERE org_id=? AND channel_id=?", [
      principal.orgId,
      channelId,
    ]);
    yield* tx.query("DELETE FROM channels WHERE org_id=? AND id=?", [principal.orgId, channelId]);

    const auditEvent = yield* deps.emitter.emit(tx, {
      orgId: principal.orgId,
      eventType: "audit.logged",
      payload: {
        kind: "channel.deleted",
        orgId: principal.orgId,
        channelId,
        deletedByActorId: principal.actorId,
        threadCount: threadIds.length,
        threadIds,
      },
    });

    return {
      artifactStorageKeys: artifactRows.map((row) => row.storage_key),
      events: [auditEvent],
    };
  });
