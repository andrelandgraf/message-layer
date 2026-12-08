import { array, constant, constantFrom, oneof, record, string } from "fast-check";
import { differs, oracleProperty, pass } from "@tanstack/oracles";
import type { Observation } from "@tanstack/oracles";
import { Cause, Effect, Exit } from "effect";
import { Pool } from "pg";
import { InProcessEventBus } from "../../src/event-bus.js";
import { MessageLayer } from "../../src/service.js";
import { createPostgresDatabaseFromPool } from "../../src/storage/postgres.js";
import {
  DurableStreamAccessDeniedError,
  DurableStreamTransportError,
  createNeonDurableStreamsClient,
  createNeonDurableStreamsTransport,
  migrateNeonDurableStreams,
} from "../../src/transports/neon-durable-streams.js";
import type { Principal } from "../../src/types.js";
import { startLocalPostgresServer } from "../helpers/pg-wire-pglite.js";

type StreamOp =
  | {
      readonly kind: "appendBatch";
      readonly channel: "pub" | "priv";
      readonly texts: readonly string[];
    }
  | {
      readonly kind: "read";
      readonly actor: "alice" | "bob" | "outsider";
      readonly channel: "pub" | "priv";
    }
  | { readonly kind: "addBobToPriv" }
  | { readonly kind: "removeBobFromPriv" }
  | { readonly kind: "deletePubChannel" };

type ReadStepOutcome = {
  readonly kind: "read";
  readonly opIndex: number;
  readonly actor: "alice" | "bob" | "outsider";
  readonly channel: "pub" | "priv";
  readonly status: number;
  readonly seqs: readonly number[];
};

type DeleteStepOutcome = {
  readonly kind: "delete";
  readonly opIndex: number;
  readonly remainingPaths: readonly string[];
};

type StepOutcome = ReadStepOutcome | DeleteStepOutcome;

const simulateModel = (ops: readonly StreamOp[]): readonly StepOutcome[] => {
  const counts: Record<"pub" | "priv", number> = { pub: 0, priv: 0 };
  const aliceReadUpTo: Record<"pub" | "priv", number> = { pub: 0, priv: 0 };
  let bobInPriv = false;
  let pubDeleted = false;
  const outcomes: StepOutcome[] = [];

  for (let i = 0; i < ops.length; i += 1) {
    const op = ops[i];
    const opIndex = i + 1;

    if (op === undefined) {
      continue;
    }

    if (op.kind === "appendBatch") {
      if (op.channel === "pub" && pubDeleted) {
        continue;
      }

      counts[op.channel] += op.texts.length;
    } else if (op.kind === "addBobToPriv") {
      bobInPriv = true;
    } else if (op.kind === "removeBobFromPriv") {
      bobInPriv = false;
    } else if (op.kind === "deletePubChannel") {
      if (!pubDeleted) {
        pubDeleted = true;
        outcomes.push({
          kind: "delete",
          opIndex,
          remainingPaths: [],
        });
      }
    } else {
      if (op.channel === "pub" && pubDeleted) {
        continue;
      }

      const canRead =
        op.actor === "alice" || (op.actor === "bob" && (op.channel === "pub" || bobInPriv));

      if (!canRead) {
        outcomes.push({
          kind: "read",
          opIndex,
          actor: op.actor,
          channel: op.channel,
          status: 403,
          seqs: [],
        });
      } else if (op.actor === "alice") {
        const start = aliceReadUpTo[op.channel] + 1;
        const end = counts[op.channel];
        const seqs: number[] = [];

        for (let seq = start; seq <= end; seq += 1) {
          seqs.push(seq);
        }

        aliceReadUpTo[op.channel] = end;
        outcomes.push({
          kind: "read",
          opIndex,
          actor: op.actor,
          channel: op.channel,
          status: 200,
          seqs,
        });
      } else {
        const seqs = Array.from({ length: counts[op.channel] }, (_, idx) => idx + 1);

        outcomes.push({
          kind: "read",
          opIndex,
          actor: op.actor,
          channel: op.channel,
          status: 200,
          seqs,
        });
      }
    }
  }

  return outcomes;
};

const isStepOutcome = (value: unknown): value is StepOutcome =>
  typeof value === "object" &&
  value !== null &&
  "kind" in value &&
  (value.kind === "read" || value.kind === "delete");

const corruptPrivacyTrace = (observations: readonly Observation[]): readonly Observation[] => {
  let mutated = false;

  return observations.map((obs) => {
    if (
      !mutated &&
      obs.checkpoint === "step" &&
      isStepOutcome(obs.value) &&
      obs.value.kind === "read" &&
      obs.value.status === 403
    ) {
      mutated = true;

      return { ...obs, value: { ...obs.value, status: 200, seqs: [1] } };
    }

    return obs;
  });
};

const corruptOrderTrace = (observations: readonly Observation[]): readonly Observation[] => {
  let mutated = false;

  return observations.map((obs) => {
    if (
      !mutated &&
      obs.checkpoint === "step" &&
      isStepOutcome(obs.value) &&
      obs.value.kind === "read" &&
      obs.value.status === 200 &&
      obs.value.seqs.length > 0
    ) {
      mutated = true;

      const mutatedSeqs =
        obs.value.seqs.length > 1
          ? [...obs.value.seqs].reverse()
          : obs.value.seqs.slice(0, obs.value.seqs.length - 1);

      return { ...obs, value: { ...obs.value, seqs: mutatedSeqs } };
    }

    return obs;
  });
};

const corruptDeleteTrace = (observations: readonly Observation[]): readonly Observation[] => {
  let mutated = false;

  return observations.map((obs) => {
    if (
      !mutated &&
      obs.checkpoint === "step" &&
      isStepOutcome(obs.value) &&
      obs.value.kind === "delete"
    ) {
      mutated = true;

      return { ...obs, value: { ...obs.value, remainingPaths: ["streams/pub"] } };
    }

    return obs;
  });
};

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
    limits:
      "Single-session PGlite over pg-wire (max: 1); tests mirror queue FIFO ordering, offset resumability, privacy, and deletion cleanup.",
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
  model: simulateModel,
  driver: async (ops, observe) => {
    const pgServer = await startLocalPostgresServer();
    const pool = new Pool({ connectionString: pgServer.connectionString, max: 1 });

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

        const savedOffsets: Record<"pub" | "priv", string | undefined> = {
          pub: undefined,
          priv: undefined,
        };
        let bobWasGranted = false;
        let pubDeleted = false;

        for (let i = 0; i < ops.length; i += 1) {
          const op = ops[i];
          const opIndex = i + 1;

          if (op === undefined) {
            continue;
          }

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
          } else if (op.kind === "addBobToPriv") {
            await service.addChannelMember(principals.alice, channels.priv, bobId);
            bobWasGranted = true;
          } else if (op.kind === "removeBobFromPriv") {
            await service.removeChannelMember(principals.alice, channels.priv, bobId);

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

              observe("step", {
                kind: "delete",
                opIndex,
                remainingPaths: remaining.rows.map((row) => row.path),
              } satisfies DeleteStepOutcome);

              observe("reach", "deleted-channel-cleaned");
            }
          } else {
            if (op.channel === "pub" && pubDeleted) {
              continue;
            }

            await transport.flush();

            const streamId = channels[op.channel];
            const resumed = op.actor === "alice" && savedOffsets[op.channel] !== undefined;

            const exit = await Effect.runPromiseExit(
              clients[op.actor].readEvents(
                streamId,
                resumed ? { offset: savedOffsets[op.channel] } : undefined,
              ),
            );

            if (Exit.isFailure(exit)) {
              const err = Cause.squash(exit.cause);
              const status =
                err instanceof DurableStreamAccessDeniedError
                  ? err.status
                  : err instanceof DurableStreamTransportError && err.status !== undefined
                    ? err.status
                    : -1;

              observe("step", {
                kind: "read",
                opIndex,
                actor: op.actor,
                channel: op.channel,
                status,
                seqs: [],
              } satisfies ReadStepOutcome);

              if (status === 403) {
                observe(
                  "reach",
                  op.actor === "outsider" ? "outsider-denied-403" : "private-denied-403",
                );
              }
            } else {
              if (resumed) {
                observe("reach", "resumed-offset-read");
              }

              const seqs = exit.value.events
                .filter((evt) => evt.type === "message.appended" && evt.streamSeq !== null)
                .map((evt) => evt.streamSeq as number);

              if (op.actor === "alice" && exit.value.nextOffset !== null) {
                savedOffsets[op.channel] = exit.value.nextOffset;
              }

              observe("step", {
                kind: "read",
                opIndex,
                actor: op.actor,
                channel: op.channel,
                status: 200,
                seqs,
              } satisfies ReadStepOutcome);
            }
          }
        }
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
    const actual = observations
      .filter((obs) => obs.checkpoint === "step")
      .map((obs) => obs.value);

    return differs("steps", "ml-neon-durable-streams", actual, expected) ?? pass;
  },
  calibrations: [
    {
      name: "catches unauthorized private-channel read returning 200",
      law: "ml-neon-durable-streams",
      history: {
        constructed:
          "fifo append batch, offset resumption, dynamic private membership grant/revoke, and outsider 403",
      },
      corrupt: corruptPrivacyTrace,
    },
    {
      name: "catches reordered or dropped mirrored events",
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
