import { Effect, Exit } from "effect";
import fc from "fast-check";
import { Pool } from "pg";
import { describe, expect, it } from "vitest";
import { InProcessEventBus } from "../../src/event-bus.js";
import { MessageLayer } from "../../src/service.js";
import { createPostgresDatabaseFromPool } from "../../src/storage/postgres.js";
import {
  createNeonDurableStreamsClient,
  createNeonDurableStreamsTransport,
  migrateNeonDurableStreams,
} from "../../src/transports/neon-durable-streams.js";
import type { Principal } from "../../src/types.js";
import { startLocalPostgresServer } from "../helpers/pg-wire-pglite.js";

type Op =
  | { readonly kind: "append"; readonly channel: "pub" | "priv"; readonly text: string }
  | { readonly kind: "read"; readonly actor: "alice" | "bob" | "outsider"; readonly channel: "pub" | "priv" }
  | { readonly kind: "addBobToPriv" }
  | { readonly kind: "removeBobFromPriv" };

describe("Oracle: neon-durable-streams ordering, resumability, and privacy invariants", () => {
  it("preserves exact per-stream event order, offset resumability, and dynamic privacy across randomized sequences", async () => {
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
                kind: fc.constant("append" as const),
                channel: fc.constantFrom("pub" as const, "priv" as const),
                text: fc.string({ minLength: 1, maxLength: 24 }),
              }),
              fc.record({
                kind: fc.constant("read" as const),
                actor: fc.constantFrom("alice" as const, "bob" as const, "outsider" as const),
                channel: fc.constantFrom("pub" as const, "priv" as const),
              }),
              fc.constant({ kind: "addBobToPriv" as const }),
              fc.constant({ kind: "removeBobFromPriv" as const }),
            ),
            { minLength: 4, maxLength: 14 },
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

              await transport.flush();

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

              // Reference model state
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

                if (op.kind === "append") {
                  const res = await service.appendMessage(principals.alice, {
                    streamType: "channel",
                    streamId: channels[op.channel],
                    idempotencyKey: `oracle-${opIndex}`,
                    parts: [{ type: "text", payload: { text: op.text } }],
                  });

                  expect(res.messageId).toBeTruthy();
                  expectedCounts[op.channel] += 1;
                  await transport.flush();
                } else if (op.kind === "addBobToPriv") {
                  await service.addChannelMember(principals.alice, channels.priv, bobId);
                  bobInPriv = true;
                } else if (op.kind === "removeBobFromPriv") {
                  await service.removeChannelMember(principals.alice, channels.priv, bobId);
                  bobInPriv = false;
                } else {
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
