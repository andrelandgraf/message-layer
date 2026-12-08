import { array, constant, constantFrom, oneof, record } from "fast-check";
import type { Arbitrary } from "fast-check";
import { differs, oracleProperty, pass } from "@tanstack/oracles";
import type { Observation } from "@tanstack/oracles";
import { Result, Schema } from "effect";
import { createServiceHarness } from "../helpers/harness.js";
import { PermissionError } from "../../src/index.js";
import type { MessageLayer, Principal } from "../../src/index.js";

type AuthStep =
  | {
      kind: "grant";
      grantee: "agentA" | "agentB";
      maxUses: number | null;
      expiryOffsetSec: number | null;
      tzFormat: "Z" | "+02:00";
    }
  | { kind: "append"; key: string }
  | { kind: "checkGrant" }
  | { kind: "revokeAll" }
  | { kind: "openAndConcurrentResolve" };

type AuthHistory = {
  steps: readonly AuthStep[];
};

type AuthStepObs =
  | { step: number; kind: "grant"; outcome: "ok" | "denied" }
  | { step: number; kind: "append"; outcome: "ok" | "idempotent" | "denied"; seq?: number }
  | { step: number; kind: "checkGrant"; hasGrant: boolean }
  | { step: number; kind: "revokeAll"; count: number }
  | { step: number; kind: "openAndConcurrentResolve"; successes: number; grantsCreated: number };

const AuthStepObsArraySchema = Schema.Array(
  Schema.Union([
    Schema.Struct({ step: Schema.Finite, kind: Schema.Literal("grant"), outcome: Schema.Literals(["ok", "denied"]) }),
    Schema.Struct({
      step: Schema.Finite,
      kind: Schema.Literal("append"),
      outcome: Schema.Literals(["ok", "idempotent", "denied"]),
      seq: Schema.optional(Schema.Finite),
    }),
    Schema.Struct({ step: Schema.Finite, kind: Schema.Literal("checkGrant"), hasGrant: Schema.Boolean }),
    Schema.Struct({ step: Schema.Finite, kind: Schema.Literal("revokeAll"), count: Schema.Finite }),
    Schema.Struct({
      step: Schema.Finite,
      kind: Schema.Literal("openAndConcurrentResolve"),
      successes: Schema.Finite,
      grantsCreated: Schema.Finite,
    }),
  ]),
);

const authStepArb: Arbitrary<AuthStep> = oneof(
  {
    weight: 3,
    arbitrary: record({
      kind: constant("grant" as const),
      grantee: constantFrom("agentA" as const, "agentB" as const),
      maxUses: constantFrom(null, 1, 2),
      expiryOffsetSec: constantFrom(null, -60, 3600),
      tzFormat: constantFrom("Z" as const, "+02:00" as const),
    }),
  },
  {
    weight: 4,
    arbitrary: record({
      kind: constant("append" as const),
      key: constantFrom("k1", "k2"),
    }),
  },
  { weight: 2, arbitrary: record({ kind: constant("checkGrant" as const) }) },
  { weight: 1, arbitrary: record({ kind: constant("revokeAll" as const) }) },
  { weight: 1, arbitrary: record({ kind: constant("openAndConcurrentResolve" as const) }) },
);

const authHistoryArb: Arbitrary<AuthHistory> = record({
  steps: array(authStepArb, { minLength: 1, maxLength: 10 }),
});

type ModelGrant = {
  active: boolean;
  maxUses: number | null;
  usesCount: number;
  expired: boolean;
};

const isUsable = (grant: ModelGrant): boolean => {
  if (!grant.active) {
    return false;
  }

  if (grant.expired) {
    return false;
  }

  if (grant.maxUses !== null && grant.usesCount >= grant.maxUses) {
    return false;
  }

  return true;
};

const runAuthModel = (plan: AuthHistory): readonly AuthStepObs[] => {
  const grants: ModelGrant[] = [];
  const appendedKeys = new Map<string, number>();
  let nextSeq = 0;
  const out: AuthStepObs[] = [];

  for (let i = 0; i < plan.steps.length; i += 1) {
    const step = plan.steps.at(i);

    if (step === undefined) {
      continue;
    }

    switch (step.kind) {
      case "grant": {
        if (step.grantee === "agentB") {
          out.push({ step: i, kind: "grant", outcome: "denied" });
        } else {
          grants.push({
            active: true,
            maxUses: step.maxUses,
            usesCount: 0,
            expired: step.expiryOffsetSec !== null && step.expiryOffsetSec <= 0,
          });
          out.push({ step: i, kind: "grant", outcome: "ok" });
        }

        break;
      }

      case "append": {
        const existingSeq = appendedKeys.get(step.key);

        if (existingSeq !== undefined) {
          out.push({ step: i, kind: "append", outcome: "idempotent", seq: existingSeq });
          break;
        }

        const live = grants.find((grant) => isUsable(grant));

        if (live === undefined) {
          out.push({ step: i, kind: "append", outcome: "denied" });
          break;
        }

        live.usesCount += 1;

        if (live.maxUses !== null && live.usesCount >= live.maxUses) {
          live.active = false;
        }

        nextSeq += 1;
        appendedKeys.set(step.key, nextSeq);
        out.push({ step: i, kind: "append", outcome: "ok", seq: nextSeq });
        break;
      }

      case "checkGrant": {
        out.push({ step: i, kind: "checkGrant", hasGrant: grants.some((grant) => isUsable(grant)) });
        break;
      }

      case "revokeAll": {
        let count = 0;

        for (const g of grants) {
          if (g.active) {
            g.active = false;
            count += 1;
          }
        }

        out.push({ step: i, kind: "revokeAll", count });
        break;
      }

      case "openAndConcurrentResolve": {
        grants.push({ active: true, maxUses: 1, usesCount: 0, expired: false });
        out.push({ step: i, kind: "openAndConcurrentResolve", successes: 1, grantsCreated: 1 });
        break;
      }
    }
  }

  return out;
};

const formatExpiry = (offsetSec: number, tzFormat: "Z" | "+02:00"): string => {
  const targetMs = Date.now() + offsetSec * 1000;

  if (tzFormat === "Z") {
    return new Date(targetMs).toISOString();
  }

  // Format the exact same instant with a +02:00 offset so lexical UTC string comparison diverges.
  return new Date(targetMs + 2 * 60 * 60 * 1000).toISOString().replace("Z", "+02:00");
};

type AuthDriverContext = {
  service: MessageLayer;
  orgA: string;
  adminA: Principal;
  agentA: Principal;
  agentAId: string;
  agentBId: string;
  channelId: string;
  markReach: (state: string) => void;
  singleUseSpent: boolean;
};

const executeGrantStep = async (
  ctx: AuthDriverContext,
  step: Extract<AuthStep, { kind: "grant" }>,
  stepIndex: number,
): Promise<AuthStepObs> => {
  const targetActorId = step.grantee === "agentA" ? ctx.agentAId : ctx.agentBId;

  if (step.grantee === "agentB") {
    ctx.markReach("cross-org-grantee");
  }

  if (step.expiryOffsetSec !== null && step.expiryOffsetSec < 0 && step.tzFormat === "+02:00") {
    ctx.markReach("timezone-offset-expiry");
  }

  try {
    await ctx.service.createGrant(
      ctx.adminA,
      targetActorId,
      "channel",
      ctx.channelId,
      "message:append",
      step.expiryOffsetSec === null ? null : formatExpiry(step.expiryOffsetSec, step.tzFormat),
      {},
      step.maxUses,
    );

    return { step: stepIndex, kind: "grant", outcome: "ok" };
  } catch (error) {
    if (error instanceof PermissionError) {
      return { step: stepIndex, kind: "grant", outcome: "denied" };
    }

    throw error;
  }
};

const executeAppendStep = async (
  ctx: AuthDriverContext,
  step: Extract<AuthStep, { kind: "append" }>,
  stepIndex: number,
): Promise<AuthStepObs> => {
  try {
    const res = await ctx.service.appendMessage(ctx.agentA, {
      streamId: ctx.channelId,
      streamType: "channel",
      parts: [{ type: "text", payload: { text: `msg-${step.key}` } }],
      idempotencyKey: step.key,
    });

    if (!("streamSeq" in res)) {
      return { step: stepIndex, kind: "append", outcome: "denied" };
    }

    if (res.idempotent && ctx.singleUseSpent) {
      ctx.markReach("idempotent-replay-after-single-use-grant");
    }

    if (!res.idempotent) {
      ctx.singleUseSpent = true;
    }

    return {
      step: stepIndex,
      kind: "append",
      outcome: res.idempotent ? "idempotent" : "ok",
      seq: res.streamSeq,
    };
  } catch (error) {
    if (error instanceof PermissionError) {
      return { step: stepIndex, kind: "append", outcome: "denied" };
    }

    throw error;
  }
};

const executeConcurrentResolveStep = async (
  ctx: AuthDriverContext,
  stepIndex: number,
): Promise<AuthStepObs> => {
  ctx.markReach("concurrent-permission-resolution");

  const beforeRows = await ctx.service.db.query<{ cnt: string }>(
    "SELECT COUNT(*)::text AS cnt FROM grants WHERE org_id=?",
    [ctx.orgA],
  );

  const requestId = await ctx.service.createPermissionRequest(
    ctx.agentA,
    "message:append",
    "channel",
    ctx.channelId,
  );

  const results = await Promise.allSettled([
    ctx.service.resolvePermissionRequest(ctx.adminA, requestId, true, { maxUses: 1 }),
    ctx.service.resolvePermissionRequest(ctx.adminA, requestId, true, { maxUses: 1 }),
  ]);

  const successes = results.filter((r) => r.status === "fulfilled").length;

  const afterRows = await ctx.service.db.query<{ cnt: string }>(
    "SELECT COUNT(*)::text AS cnt FROM grants WHERE org_id=?",
    [ctx.orgA],
  );

  const beforeCount = Number(beforeRows.rows.at(0)?.cnt ?? 0);
  const afterCount = Number(afterRows.rows.at(0)?.cnt ?? 0);

  return {
    step: stepIndex,
    kind: "openAndConcurrentResolve",
    successes,
    grantsCreated: afterCount - beforeCount,
  };
};

const executeAuthStep = async (
  ctx: AuthDriverContext,
  step: AuthStep,
  stepIndex: number,
): Promise<AuthStepObs> => {
  switch (step.kind) {
    case "grant": {
      return executeGrantStep(ctx, step, stepIndex);
    }

    case "append": {
      return executeAppendStep(ctx, step, stepIndex);
    }

    case "checkGrant": {
      const hasGrant = await ctx.service.checkGrant(ctx.orgA, ctx.agentAId, "message:append");

      if (!hasGrant && ctx.singleUseSpent) {
        ctx.markReach("check-grant-after-exhaustion");
      }

      return { step: stepIndex, kind: "checkGrant", hasGrant };
    }

    case "revokeAll": {
      const res = await ctx.service.revokeAllGrantsForActor(ctx.adminA, ctx.agentAId, "oracle");

      return { step: stepIndex, kind: "revokeAll", count: res.revokedGrantIds.length };
    }

    case "openAndConcurrentResolve": {
      return executeConcurrentResolveStep(ctx, stepIndex);
    }
  }
};

const corruptAuthOutcomes = (trace: readonly Observation[]): Observation[] =>
  trace.map((obs) => {
    if (obs.checkpoint !== "outcomes") {
      return obs;
    }

    const parsed = Schema.decodeUnknownResult(AuthStepObsArraySchema)(obs.value);

    if (Result.isFailure(parsed)) {
      return obs;
    }

    const updated = parsed.success.map((row) =>
      row.kind === "checkGrant"
        ? { step: row.step, kind: row.kind, hasGrant: true }
        : row,
    );

    return { ...obs, value: updated };
  });

oracleProperty({
  id: "ml-grants-and-permissions",
  law: {
    statement:
      "For every grant, message append, idempotent retry, checkGrant, revokeAll, and concurrent permission resolution sequence: cross-org grantees are rejected; expiresAt honors timezone offsets; idempotent retries succeed without consuming a grant even after a maxUses=1 grant is exhausted; checkGrant returns false once exhausted; and concurrent permission request resolution succeeds at most once and mints at most one grant.",
    authority: "docs/spec/authorization.md, docs/spec/errors.md",
    limits: "In-process PGlite driver; covers core grant lifecycle, expiry, exhaustion, idempotency, and concurrent resolution.",
  },
  owns: ["src/service.ts"],
  histories: {
    arbitrary: authHistoryArb,
    runs: 12,
    fixedSeeds: [42, 99],
    states: [
      "idempotent-replay-after-single-use-grant",
      "check-grant-after-exhaustion",
      "timezone-offset-expiry",
      "cross-org-grantee",
      "concurrent-permission-resolution",
    ],
    constructed: [
      {
        name: "idempotent replay succeeds after single-use grant is exhausted",
        enters: ["idempotent-replay-after-single-use-grant", "check-grant-after-exhaustion"],
        build: () => ({
          steps: [
            { kind: "grant", grantee: "agentA", maxUses: 1, expiryOffsetSec: null, tzFormat: "Z" },
            { kind: "append", key: "k1" },
            { kind: "checkGrant" },
            { kind: "append", key: "k1" },
            { kind: "append", key: "k2" },
          ],
        }),
      },
      {
        name: "expired grant with +02:00 timezone offset is treated as expired",
        enters: ["timezone-offset-expiry"],
        build: () => ({
          steps: [
            { kind: "grant", grantee: "agentA", maxUses: null, expiryOffsetSec: -60, tzFormat: "+02:00" },
            { kind: "checkGrant" },
            { kind: "append", key: "k1" },
          ],
        }),
      },
      {
        name: "cross-org grantee is rejected",
        enters: ["cross-org-grantee"],
        build: () => ({
          steps: [{ kind: "grant", grantee: "agentB", maxUses: 1, expiryOffsetSec: null, tzFormat: "Z" }],
        }),
      },
      {
        name: "concurrent permission resolution mints exactly one grant",
        enters: ["concurrent-permission-resolution"],
        build: () => ({
          steps: [{ kind: "openAndConcurrentResolve" }],
        }),
      },
    ],
    bases: 1,
  },
  model: (plan) => runAuthModel(plan),
  driver: async (plan, observe) => {
    const { service, close } = await createServiceHarness();

    try {
      const orgA = await service.createOrg("OrgA");
      const orgB = await service.createOrg("OrgB");
      const adminAId = await service.createActor(orgA, "human", "adminA");
      const agentAId = await service.createActor(orgA, "agent", "agentA");
      const agentBId = await service.createActor(orgB, "agent", "agentB");

      const adminA: Principal = {
        actorId: adminAId,
        orgId: orgA,
        scopes: ["grant:create", "channel:create", "channel:admin", "message:append"],
        provider: "oracle",
      };

      const agentA: Principal = {
        actorId: agentAId,
        orgId: orgA,
        scopes: [],
        provider: "oracle",
      };

      const channelId = await service.createChannel(adminA, "work", "public");

      const ctx: AuthDriverContext = {
        service,
        orgA,
        adminA,
        agentA,
        agentAId,
        agentBId,
        channelId,
        markReach: (state) => {
          observe("reach", state);
        },
        singleUseSpent: false,
      };

      const observed: AuthStepObs[] = [];

      for (let i = 0; i < plan.steps.length; i += 1) {
        const step = plan.steps.at(i);

        if (step !== undefined) {
          observed.push(await executeAuthStep(ctx, step, i));
        }
      }

      observe("outcomes", observed);
    } finally {
      await close();
    }
  },
  check: (_plan, observations, expected) => {
    const actual = observations.find((o) => o.checkpoint === "outcomes")?.value;

    return differs("outcomes", "ml-grants-and-permissions", actual, expected) ?? pass;
  },
  calibrations: [
    {
      name: "rejects exhausted grant still reporting hasGrant=true",
      law: "ml-grants-and-permissions",
      history: { constructed: "idempotent replay succeeds after single-use grant is exhausted" },
      corrupt: corruptAuthOutcomes,
    },
  ],
});
