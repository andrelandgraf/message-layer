import { array, constant, constantFrom, oneof, record, string } from "fast-check";
import { differs, oracleProperty, pass } from "@tanstack/oracles";
import type { Observation } from "@tanstack/oracles";
import { Cause, Effect, Exit } from "effect";
import { Pool } from "pg";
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

type StreamOp =
  | { readonly kind: "appendBatch"; readonly channel: "pub" | "priv"; readonly texts: readonly string[] }
  | { readonly kind: "read"; readonly actor: "alice" | "bob" | "outsider"; readonly channel: "pub" | "priv" }
  | { readonly kind: "addBobToPriv" }
  | { readonly kind: "removeBobFromPriv" }
  | { readonly kind: "deletePubChannel" };

type MirrorReport = {
  readonly orderViolation: boolean;
  readonly privacyViolation: boolean;
  readonly unauthorizedNon403: boolean;
  readonly deletedStreamRemained: boolean;
};

const EXPECTED_REPORT: MirrorReport = {
  orderViolation: false,
  privacyViolation: false,
  unauthorizedNon403: false,
  deletedStreamRemained: false,
};

const corruptPrivacyTrace = (observations: readonly Observation[]): readonly Observation[] =>
  observations.map((obs) =>
    obs.checkpoint === "mirror"
      ? { ...obs, value: { ...EXPECTED_REPORT, privacyViolation: true } }
      : obs,
  );

const corruptOrderTrace = (observations: readonly Observation[]): readonly Observation[] =>
  observations.map((obs) =>
    obs.checkpoint === "mirror"
      ? { ...obs, value: { ...EXPECTED_REPORT, orderViolation: true } }
      : obs,
  );

const corruptDeleteTrace = (observations: readonly Observation[]): readonly Observation[] =>
  observations.map((obs) =>
    obs.checkpoint === "mirror"
      ? { ...obs, value: { ...EXPECTED_REPORT, deletedStreamRemained: true } }
      : obs,
  );

const opArb = oneof<StreamOp[]>(
  record({
    kind: constant("appendBatch" as const),
    channel: constantFrom("pub" as const, "priv" as const),
    texts: array(string({ minLength: 1, maxLength: 12 }), { minLength: 1, maxLength: 3 }),
  }),
  record({
    kind: constant("read" as const),
    actor: constantFrom("alice" as const, "bob" as const, "outsider" as const),
    channel: constantFrom("pub" as const, "priv" as const),
  }),
  record({ kind: constant("addBobToPriv" as const) }),
  record({ kind: constant("removeBobFromPriv" as const) }),
  record({ kind: constant("deletePubChannel" as const) }),
);

oracleProperty({
  id: "ml-neon-durable-streams",
  law: {
    statement:
      "Mirrored durable streams preserve strict per-stream FIFO event order across offset-resumed reads, " +
      "enforce dynamic private-channel membership and cross-org isolation with HTTP 403, and delete mirrored streams on channel deletion.",
    authority:
      "src/transports/neon-durable-streams/adapter.ts, src/transports/neon-durable-streams/mirror.ts, src/transports/neon-durable-streams/protocol.ts",
    limits: "Single-session PGlite over pg-wire (max: 1); tests mirror queue FIFO ordering, offset resumability, privacy, and deletion cleanup.",
  },
  owns: [
    "src/transports/neon-durable-streams/adapter.ts",
    "src/transports/neon-durable-streams/mirror.ts",
    "src/transports/neon-durable-streams/protocol.ts",
  ],
  histories: {
    arbitrary: array(opArb, { minLength: 3, maxLength: 12 }),
    runs: 4,
    fixedSeeds: [2026],
    states: [
      "resumed-offset-read",
      "private-denied-403",
      "outsider-denied-403",
      "bob-granted-and-revoked",
      "deleted-channel-cleaned",
    ],
    constructed: [
      {
        name: "fifo append batch, offset resumption, dynamic private membership grant/revoke, and outsider 403",
        enters: [
          "resumed-offset-read",
          "private-denied-403",
          "outsider-denied-403",
          "bob-granted-and-revoked",
        ],
        build: (): StreamOp[] => [
          { kind: "appendBatch", channel: "priv", texts: ["s1", "s2"] },
          { kind: "read", actor: "bob", channel: "priv" },
          { kind: "read", actor: "outsider", channel: "priv" },
          { kind: "read", actor: "alice", channel: "priv" },
          { kind: "addBobToPriv" },
          { kind: "appendBatch", channel: "priv", texts: ["s3"] },
          { kind: "read", actor: "bob", channel: "priv" },
          { kind: "read", actor: "alice", channel: "priv" },
          { kind: "removeBobFromPriv" },
          { kind: "read", actor: "bob", channel: "priv" },
        ],
      },
      {
        name: "channel deletion removes mirrored stream",
        enters: ["deleted-channel-cleaned"],
        build: (): StreamOp[] => [
          { kind: "appendBatch", channel: "pub", texts: ["hello"] },
          { kind: "read", actor: "alice", channel: "pub" },
          { kind: "deletePubChannel" },
        ],
      },
    ],
    bases: 1,
  },
  model: () => EXPECTED_REPORT,
  driver: async (ops, observe) => {
    const pgServer = await startLocalPostgresServer();
    const pool = new Pool({ connectionString: pgServer.connectionString, max: 1 });

    let orderViolation = false;
    let privacyViolation = false;
    let unauthorizedNon403 = false;
    let deletedStreamRemained = false;

    try {
      await Effect.runPromise(
        migrateNeonDurableStreams(pool, { schema: "ds_oracle", environmentId: "oracle-env" }),
      );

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
        let bobWasGranted = false;
        let pubDeleted = false;
        let opIndex = 0;

        for (const op of ops) {
          opIndex += 1;

          if (op.kind === "appendBatch") {
            if (op.channel === "pub" && pubDeleted) {
              continue;
            }

            await Promise.all(
              op.texts.map((text, idx) =>
                service.appendMessage(principals.alice, {
                  streamType: "channel",
                  streamId: channels[op.channel],
                  idempotencyKey: `oracle-${opIndex}-${idx}`,
                  parts: [{ type: "text", payload: { text } }],
                }),
              ),
            );

            expectedCounts[op.channel] += op.texts.length;
          } else if (op.kind === "addBobToPriv") {
            await service.addChannelMember(principals.alice, channels.priv, bobId);
            bobInPriv = true;
            bobWasGranted = true;
          } else if (op.kind === "removeBobFromPriv") {
            await service.removeChannelMember(principals.alice, channels.priv, bobId);
            bobInPriv = false;

            if (bobWasGranted) {
              observe("reach", "bob-granted-and-revoked");
            }
          } else if (op.kind === "deletePubChannel") {
            if (!pubDeleted) {
              await service.deleteChannel(principals.alice, channels.pub);
              await transport.flush();
              pubDeleted = true;

              const remaining = await pool.query<{ path: string }>(
                "SELECT path FROM ds_oracle.paths WHERE active_stream_id IS NOT NULL AND path = $1",
                [`streams/${channels.pub}`],
              );

              if (remaining.rows.length > 0) {
                deletedStreamRemained = true;
              }

              observe("reach", "deleted-channel-cleaned");
            }
          } else {
            if (op.channel === "pub" && pubDeleted) {
              continue;
            }

            await transport.flush();

            const streamId = channels[op.channel];
            const canRead =
              op.actor === "alice" ||
              (op.actor === "bob" && (op.channel === "pub" || bobInPriv));

            const resumed = op.actor === "alice" && savedOffsets[op.channel] !== undefined;

            const exit = await Effect.runPromiseExit(
              clients[op.actor].readEvents(
                streamId,
                resumed ? { offset: savedOffsets[op.channel] } : undefined,
              ),
            );

            if (!canRead) {
              if (Exit.isSuccess(exit)) {
                privacyViolation = true;
              } else {
                const err = Cause.squash(exit.cause);

                if (!(err instanceof DurableStreamTransportError) || err.status !== 403) {
                  unauthorizedNon403 = true;
                }
              }

              if (op.actor === "outsider") {
                observe("reach", "outsider-denied-403");
              } else {
                observe("reach", "private-denied-403");
              }
            } else if (Exit.isFailure(exit)) {
              orderViolation = true;
            } else {
              if (resumed) {
                observe("reach", "resumed-offset-read");
              }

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

                const expected = Array.from(
                  { length: expectedCounts[op.channel] },
                  (_, i) => i + 1,
                );

                if (
                  seenSeqs[op.channel].length !== expected.length ||
                  seenSeqs[op.channel].some((seq, i) => seq !== expected[i])
                ) {
                  orderViolation = true;
                }
              } else if (appendedEvents.length !== expectedCounts[op.channel]) {
                orderViolation = true;
              }
            }
          }
        }

        observe("mirror", {
          orderViolation,
          privacyViolation,
          unauthorizedNon403,
          deletedStreamRemained,
        } satisfies MirrorReport);
      } finally {
        await transport.close();
        await service.dispose();
      }
    } finally {
      await pool.end();
      await pgServer.close();
    }
  },
  check: (_plan, observations, expected) => {
    const actual = observations.find((o) => o.checkpoint === "mirror")?.value;

    return differs("mirror", "ml-neon-durable-streams", actual, expected) ?? pass;
  },
  calibrations: [
    {
      name: "catches unauthorized private-channel read allowed",
      law: "ml-neon-durable-streams",
      history: {
        constructed:
          "fifo append batch, offset resumption, dynamic private membership grant/revoke, and outsider 403",
      },
      corrupt: corruptPrivacyTrace,
    },
    {
      name: "catches reordered or missing mirrored events",
      law: "ml-neon-durable-streams",
      history: {
        constructed:
          "fifo append batch, offset resumption, dynamic private membership grant/revoke, and outsider 403",
      },
      corrupt: corruptOrderTrace,
    },
    {
      name: "catches deleted channel stream left behind in Postgres",
      law: "ml-neon-durable-streams",
      history: {
        constructed: "channel deletion removes mirrored stream",
      },
      corrupt: corruptDeleteTrace,
    },
  ],
});
