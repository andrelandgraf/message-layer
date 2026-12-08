import { Cause, Effect, Exit } from "effect";
import fc from "fast-check";
import { Pool } from "pg";
import { describe, expect, it } from "vitest";
import { InProcessEventBus } from "../../src/event-bus.js";
import { MessageLayer } from "../../src/service.js";
import { createPostgresDatabaseFromPool } from "../../src/storage/postgres.js";
import {
  DurableStreamTransportError,
  createNeonDurableStreamsClient,
  createNeonDurableStreamsTransport,
  migrateNeonDurableStreams,
} from "../../src/transports/neon-durable-streams.js";
import type { Principal } from "../../src/types.js";
import { startLocalPostgresServer } from "../helpers/pg-wire-pglite.js";

type Op =
  | { readonly kind: "appendBatch"; readonly channel: "pub" | "priv"; readonly texts: readonly string[] }
  | { readonly kind: "read"; readonly actor: "alice" | "bob" | "outsider"; readonly channel: "pub" | "priv" }
  | { readonly kind: "addBobToPriv" }
  | { readonly kind: "removeBobFromPriv" };

describe("Oracle: neon-durable-streams ordering, resumability, and privacy invariants", () => {
  it("preserves exact per-stream event order under concurrent appends, offset resumability, and dynamic privacy", async () => {
    const pgServer = await startLocalPostgresServer();
    // PGlite is single-session; max: 1 serializes concurrent pg.Pool transactions cleanly.
    const pool = new Pool({ connectionString: pgServer.connectionString, max: 1 });

    try {
      await Effect.runPromise(
        migrateNeonDurableStreams(pool, { schema: "ds_oracle", environmentId: "oracle-env" }),
      );

      await fc.assert(
        fc.asyncProperty(
          fc.array(
            fc.oneof(
              fc.record({
                kind: fc.constant("appendBatch" as const),
                channel: fc.constantFrom("pub" as const, "priv" as const),
                texts: fc.array(fc.string({ minLength: 1, maxLength: 16 }), {
                  minLength: 1,
                  maxLength: 3,
                }),
              }),
              fc.record({
                kind: fc.constant("read" as const),
                actor: fc.constantFrom("alice" as const, "bob" as const, "outsider" as const),
                channel: fc.constantFrom("pub" as const, "priv" as const),
              }),
              fc.constant({ kind: "addBobToPriv" as const }),
              fc.constant({ kind: "removeBobFromPriv" as const }),
            ),
            { minLength: 4, maxLength: 12 },
          ),
          async (ops: readonly Op[]) => {
            const db = await createPostgresDatabaseFromPool(pool, {
              closePool: false,
              initializeSchema: true,
            });

            const bus = new InProcessEventBus();
            const service = new MessageLayer(db, { bus });

            const transport = createNeonDurableStreamsTransport({
              pool,
              service,
              bus,
              schema: "ds_oracle",
              environmentId: "oracle-env",
            });

            try {
              const org1 = await service.createOrg("Oracle Org 1");
              const org2 = await service.createOrg("Oracle Org 2");
              const aliceId = await service.createActor(org1, "human", "Alice");
              const bobId = await service.createActor(org1, "human", "Bob");
              const outsiderId = await service.createActor(org2, "human", "Outsider");

              const scopes = [
                "org:admin",
                "channel:create",
                "channel:admin",
                "message:append",
                "stream:read",
              ];

              const principals: Record<"alice" | "bob" | "outsider", Principal> = {
                alice: { orgId: org1, actorId: aliceId, scopes, provider: "oracle" },
                bob: { orgId: org1, actorId: bobId, scopes, provider: "oracle" },
                outsider: { orgId: org2, actorId: outsiderId, scopes, provider: "oracle" },
              };

              const channels = {
                pub: await service.createChannel(principals.alice, "pub", "public"),
                priv: await service.createChannel(principals.alice, "priv", "private"),
              };

              const clients = {
                alice: createNeonDurableStreamsClient({
                  baseUrl: "http://oracle.local",
                  fetch: transport.fetch,
                  headers: { "x-principal": JSON.stringify(principals.alice) },
                }),
                bob: createNeonDurableStreamsClient({
                  baseUrl: "http://oracle.local",
                  fetch: transport.fetch,
                  headers: { "x-principal": JSON.stringify(principals.bob) },
                }),
                outsider: createNeonDurableStreamsClient({
                  baseUrl: "http://oracle.local",
                  fetch: transport.fetch,
                  headers: { "x-principal": JSON.stringify(principals.outsider) },
                }),
              };

              const expectedCounts = { pub: 0, priv: 0 };
              const savedOffsets: Record<"pub" | "priv", string | undefined> = {
                pub: undefined,
                priv: undefined,
              };
              const seenSeqs: Record<"pub" | "priv", number[]> = { pub: [], priv: [] };
              let bobInPriv = false;
              let opIndex = 0;

              for (const op of ops) {
                opIndex += 1;

                if (op.kind === "appendBatch") {
                  // Append batch without flushing between calls so the per-stream mirror queue accumulates concurrent work.
                  const results = await Promise.all(
                    op.texts.map((text, idx) =>
                      service.appendMessage(principals.alice, {
                        streamType: "channel",
                        streamId: channels[op.channel],
                        idempotencyKey: `oracle-${opIndex}-${idx}`,
                        parts: [{ type: "text", payload: { text } }],
                      }),
                    ),
                  );

                  for (const res of results) {
                    expect(res.messageId).toBeTruthy();
                  }

                  expectedCounts[op.channel] += op.texts.length;
                } else if (op.kind === "addBobToPriv") {
                  await service.addChannelMember(principals.alice, channels.priv, bobId);
                  bobInPriv = true;
                } else if (op.kind === "removeBobFromPriv") {
                  await service.removeChannelMember(principals.alice, channels.priv, bobId);
                  bobInPriv = false;
                } else {
                  await transport.flush();

                  const streamId = channels[op.channel];
                  const canRead =
                    op.actor === "alice" ||
                    (op.actor === "bob" && (op.channel === "pub" || bobInPriv));

                  const exit = await Effect.runPromiseExit(
                    clients[op.actor].readEvents(
                      streamId,
                      op.actor === "alice" && savedOffsets[op.channel] !== undefined
                        ? { offset: savedOffsets[op.channel] }
                        : undefined,
                    ),
                  );

                  if (!canRead) {
                    expect(Exit.isFailure(exit)).toBe(true);

                    if (Exit.isFailure(exit)) {
                      const err = Cause.squash(exit.cause);

                      expect(err).toBeInstanceOf(DurableStreamTransportError);

                      if (err instanceof DurableStreamTransportError) {
                        expect(err.status).toBe(403);
                      }
                    }
                  } else {
                    expect(Exit.isSuccess(exit)).toBe(true);

                    if (Exit.isSuccess(exit)) {
                      expect(exit.value.upToDate).toBe(true);

                      const appendedEvents = exit.value.events.filter(
                        (evt) => evt.type === "message.appended",
                      );

                      if (op.actor === "alice") {
                        for (const evt of appendedEvents) {
                          if (evt.streamSeq !== null) {
                            seenSeqs[op.channel].push(evt.streamSeq);
                          }
                        }

                        if (exit.value.nextOffset !== null) {
                          savedOffsets[op.channel] = exit.value.nextOffset;
                        }

                        expect(seenSeqs[op.channel]).toEqual(
                          Array.from({ length: expectedCounts[op.channel] }, (_, i) => i + 1),
                        );
                      } else {
                        expect(appendedEvents.length).toBe(expectedCounts[op.channel]);
                      }
                    }
                  }
                }
              }
            } finally {
              await transport.close();
              await service.dispose();
            }
          },
        ),
        { numRuns: 10 },
      );
    } finally {
      await pool.end();
      await pgServer.close();
    }
  });
});
