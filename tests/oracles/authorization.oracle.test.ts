import fc from "fast-check";
import { differs, oracleProperty, pass } from "@tanstack/oracles";
import { createServiceHarness } from "../helpers/harness.js";
import type { Principal } from "../../src/types.js";

type AuthStep =
  | { kind: "grant"; grantee: "agentA" | "agentB"; maxUses: number | null; expiryOffsetSec: number | null; tzFormat: "Z" | "+02:00" }
  | { kind: "append"; key: string }
  | { kind: "checkGrant" }
  | { kind: "revokeAll" }
  | { kind: "openAndConcurrentResolve" };

type AuthHistory = {
  steps: ReadonlyArray<AuthStep>;
};

type AuthStepObs =
  | { step: number; kind: "grant"; outcome: "ok" | "denied" }
  | { step: number; kind: "append"; outcome: "ok" | "idempotent" | "denied"; seq?: number }
  | { step: number; kind: "checkGrant"; hasGrant: boolean }
  | { step: number; kind: "revokeAll"; count: number }
  | { step: number; kind: "openAndConcurrentResolve"; successes: number; grantsCreated: number };

const authStepArb: fc.Arbitrary<AuthStep> = fc.oneof(
  {
    weight: 3,
    arbitrary: fc.record({
      kind: fc.constant("grant" as const),
      grantee: fc.constantFrom("agentA" as const, "agentB" as const),
      maxUses: fc.constantFrom(null, 1, 2),
      expiryOffsetSec: fc.constantFrom(null, -60, 3600),
      tzFormat: fc.constantFrom("Z" as const, "+02:00" as const),
    }),
  },
  {
    weight: 4,
    arbitrary: fc.record({
      kind: fc.constant("append" as const),
      key: fc.constantFrom("k1", "k2"),
    }),
  },
  { weight: 2, arbitrary: fc.record({ kind: fc.constant("checkGrant" as const) }) },
  { weight: 1, arbitrary: fc.record({ kind: fc.constant("revokeAll" as const) }) },
  { weight: 1, arbitrary: fc.record({ kind: fc.constant("openAndConcurrentResolve" as const) }) },
);

const authHistoryArb: fc.Arbitrary<AuthHistory> = fc.record({
  steps: fc.array(authStepArb, { minLength: 1, maxLength: 10 }),
});

type ModelGrant = {
  active: boolean;
  maxUses: number | null;
  usesCount: number;
  expired: boolean;
};

function isUsable(grant: ModelGrant): boolean {
  if (!grant.active) return false;
  if (grant.expired) return false;
  if (grant.maxUses !== null && grant.usesCount >= grant.maxUses) return false;
  return true;
}

function runAuthModel(plan: AuthHistory): ReadonlyArray<AuthStepObs> {
  const grants: ModelGrant[] = [];
  const appendedKeys = new Map<string, number>();
  let nextSeq = 0;
  const out: AuthStepObs[] = [];

  for (let i = 0; i < plan.steps.length; i += 1) {
    const step = plan.steps[i]!;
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
        const live = grants.find(isUsable);
        if (!live) {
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
        out.push({ step: i, kind: "checkGrant", hasGrant: grants.some(isUsable) });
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
}

function formatExpiry(offsetSec: number, tzFormat: "Z" | "+02:00"): string {
  const targetMs = Date.now() + offsetSec * 1000;
  if (tzFormat === "Z") return new Date(targetMs).toISOString();
  // Format the exact same instant with a +02:00 offset so lexical string comparison against UTC diverges!
  const shifted = new Date(targetMs + 2 * 60 * 60 * 1000).toISOString().replace("Z", "+02:00");
  return shifted;
}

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

      const observed: AuthStepObs[] = [];
      let singleUseSpent = false;

      for (let i = 0; i < plan.steps.length; i += 1) {
        const step = plan.steps[i]!;
        switch (step.kind) {
          case "grant": {
            const targetActorId = step.grantee === "agentA" ? agentAId : agentBId;
            if (step.grantee === "agentB") observe("reach", "cross-org-grantee");
            if (step.expiryOffsetSec !== null && step.expiryOffsetSec < 0 && step.tzFormat === "+02:00") {
              observe("reach", "timezone-offset-expiry");
            }
            try {
              await service.createGrant(
                adminA,
                targetActorId,
                "channel",
                channelId,
                "message:append",
                step.expiryOffsetSec !== null ? formatExpiry(step.expiryOffsetSec, step.tzFormat) : null,
                {},
                step.maxUses,
              );
              observed.push({ step: i, kind: "grant", outcome: "ok" });
            } catch (error) {
              const code = (error as { code?: string }).code;
              if (code === "PERMISSION_DENIED") {
                observed.push({ step: i, kind: "grant", outcome: "denied" });
              } else {
                throw error;
              }
            }
            break;
          }
          case "append": {
            try {
              const res = await service.appendMessage(agentA, {
                streamId: channelId,
                streamType: "channel",
                parts: [{ type: "text", payload: { text: `msg-${step.key}` } }],
                idempotencyKey: step.key,
              });
              if (res.idempotent && singleUseSpent) {
                observe("reach", "idempotent-replay-after-single-use-grant");
              }
              if (!res.idempotent) singleUseSpent = true;
              observed.push({
                step: i,
                kind: "append",
                outcome: res.idempotent ? "idempotent" : "ok",
                seq: res.streamSeq,
              });
            } catch (error) {
              const code = (error as { code?: string }).code;
              if (code === "PERMISSION_DENIED") {
                observed.push({ step: i, kind: "append", outcome: "denied" });
              } else {
                throw error;
              }
            }
            break;
          }
          case "checkGrant": {
            const hasGrant = await service.checkGrant(orgA, agentAId, "message:append");
            if (!hasGrant && singleUseSpent) observe("reach", "check-grant-after-exhaustion");
            observed.push({ step: i, kind: "checkGrant", hasGrant });
            break;
          }
          case "revokeAll": {
            const res = await service.revokeAllGrantsForActor(adminA, agentAId, "oracle");
            observed.push({ step: i, kind: "revokeAll", count: res.revokedGrantIds.length });
            break;
          }
          case "openAndConcurrentResolve": {
            observe("reach", "concurrent-permission-resolution");
            const beforeCount = (
              await service.db.query<{ cnt: string }>("SELECT COUNT(*)::text AS cnt FROM grants WHERE org_id=?", [orgA])
            ).rows[0]?.cnt;
            const requestId = await service.createPermissionRequest(
              agentA,
              "message:append",
              "channel",
              channelId,
            );
            const results = await Promise.allSettled([
              service.resolvePermissionRequest(adminA, requestId, true, { maxUses: 1 }),
              service.resolvePermissionRequest(adminA, requestId, true, { maxUses: 1 }),
            ]);
            const successes = results.filter((r) => r.status === "fulfilled").length;
            const afterCount = (
              await service.db.query<{ cnt: string }>("SELECT COUNT(*)::text AS cnt FROM grants WHERE org_id=?", [orgA])
            ).rows[0]?.cnt;
            observed.push({
              step: i,
              kind: "openAndConcurrentResolve",
              successes,
              grantsCreated: Number(afterCount ?? 0) - Number(beforeCount ?? 0),
            });
            break;
          }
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
      corrupt: (trace) =>
        trace.map((obs) =>
          obs.checkpoint === "outcomes" && Array.isArray(obs.value)
            ? {
                ...obs,
                value: obs.value.map((row) =>
                  (row as AuthStepObs).kind === "checkGrant"
                    ? { ...(row as AuthStepObs), hasGrant: true }
                    : row,
                ),
              }
            : obs,
        ),
    },
  ],
});
