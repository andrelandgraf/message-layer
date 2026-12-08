import { array, constant, constantFrom, integer, oneof, record } from "fast-check";
import { differs, oracleProperty, pass } from "@tanstack/oracles";
import type { Observation } from "@tanstack/oracles";
import { startServer } from "../../src/server-runtime.js";
import type { Principal } from "../../src/types.js";

type MemorySearchAction =
  | { readonly kind: "append-private"; readonly slot: number }
  | { readonly kind: "append-public"; readonly slot: number }
  | { readonly kind: "promote-latest" }
  | { readonly kind: "redact-latest-private" }
  | { readonly kind: "search-nonmember"; readonly query: string }
  | { readonly kind: "search-outsider"; readonly query: string }
  | { readonly kind: "promote-as-outsider" };

type PrivacyReport = {
  readonly leakedPrivateMemory: boolean;
  readonly leakedPrivateMessage: boolean;
  readonly nonMatchReturnedHits: boolean;
  readonly outsiderSearchAllowed: boolean;
  readonly outsiderPromoteAllowed: boolean;
  readonly redactedMemoryRetained: boolean;
};

const EXPECTED_REPORT: PrivacyReport = {
  leakedPrivateMemory: false,
  leakedPrivateMessage: false,
  nonMatchReturnedHits: false,
  outsiderSearchAllowed: false,
  outsiderPromoteAllowed: false,
  redactedMemoryRetained: false,
};

const corruptPrivacyTrace = (observations: readonly Observation[]): readonly Observation[] =>
  observations.map((obs) =>
    obs.checkpoint === "privacy"
      ? { ...obs, value: { ...EXPECTED_REPORT, outsiderPromoteAllowed: true } }
      : obs,
  );

const corruptRedactedTrace = (observations: readonly Observation[]): readonly Observation[] =>
  observations.map((obs) =>
    obs.checkpoint === "privacy"
      ? { ...obs, value: { ...EXPECTED_REPORT, redactedMemoryRetained: true } }
      : obs,
  );

const actionArb = oneof<MemorySearchAction[]>(
  record({ kind: constant("append-private" as const), slot: integer({ min: 1, max: 4 }) }),
  record({ kind: constant("append-public" as const), slot: integer({ min: 1, max: 4 }) }),
  record({ kind: constant("promote-latest" as const) }),
  record({ kind: constant("redact-latest-private" as const) }),
  record({
    kind: constant("search-nonmember" as const),
    query: constantFrom("privtok1", "privtok2", "pubtok1", "nonexistentxyz"),
  }),
  record({
    kind: constant("search-outsider" as const),
    query: constantFrom("privtok1", "pubtok1"),
  }),
  record({ kind: constant("promote-as-outsider" as const) }),
);

oracleProperty({
  id: "ml-memory-search-privacy",
  law: {
    statement:
      "Private memories and messages stay hidden from non-members until promoted; non-matching memory queries return 0 hits (never recency-boosted); " +
      "redacting the sole source removes the memory; and outsiders receive 403 on search and promote endpoints even on already-promoted memories.",
    authority: "src/plugins/memory/routes.ts, src/plugins/memory/schemas.ts, src/plugins/search/routes.ts",
    limits: "Single-server in-memory PGlite runs with memory and search plugins enabled.",
  },
  owns: ["src/plugins/memory/routes.ts", "src/plugins/memory/schemas.ts", "src/plugins/search/routes.ts"],
  histories: {
    arbitrary: array(actionArb, { minLength: 2, maxLength: 8 }),
    runs: 4,
    fixedSeeds: [2026],
    states: [
      "promoted-private-memory",
      "redacted-private-message",
      "nonmatch-checked",
      "outsider-search-checked",
      "outsider-promote-checked",
    ],
    constructed: [
      {
        name: "private memory hidden, non-match returns 0 hits, outsider blocked on promote even after promotion",
        enters: [
          "promoted-private-memory",
          "nonmatch-checked",
          "outsider-search-checked",
          "outsider-promote-checked",
        ],
        build: (): MemorySearchAction[] => [
          { kind: "append-private", slot: 1 },
          { kind: "search-nonmember", query: "privtok1" },
          { kind: "search-nonmember", query: "nonexistentxyz" },
          { kind: "promote-latest" },
          { kind: "promote-as-outsider" },
          { kind: "search-outsider", query: "privtok1" },
        ],
      },
      {
        name: "redacting sole source removes memory from search",
        enters: ["redacted-private-message"],
        build: (): MemorySearchAction[] => [
          { kind: "append-private", slot: 2 },
          { kind: "redact-latest-private" },
          { kind: "search-nonmember", query: "privtok2" },
        ],
      },
    ],
    bases: 1,
  },
  model: () => EXPECTED_REPORT,
  driver: async (actions, observe) => {
    const server = await startServer({
      port: 0,
      config: {
        port: 0,
        storage: { adapter: "pglite", path: "memory://" },
        artifacts: { kind: "memory" },
        plugins: ["memory", "search"],
      },
      logger: () => undefined,
    });

    try {
      const orgId = await server.service.createOrg("Oracle Org");
      const otherOrgId = await server.service.createOrg("Other Org");
      const ownerId = await server.service.createActor(orgId, "human", "Owner");
      const nonMemberId = await server.service.createActor(orgId, "human", "NonMember");
      const outsiderId = await server.service.createActor(otherOrgId, "human", "Outsider");

      const owner: Principal = {
        actorId: ownerId,
        orgId,
        scopes: [
          "org:admin",
          "channel:create",
          "channel:admin",
          "message:append",
          "message:redact",
          "memory:promote",
        ],
        provider: "oracle",
      };
      const nonMember: Principal = {
        actorId: nonMemberId,
        orgId,
        scopes: [],
        provider: "oracle",
      };
      const forgedOutsider: Principal = {
        actorId: outsiderId,
        orgId,
        scopes: ["org:admin"],
        provider: "oracle",
      };

      const privCh = await server.service.createChannel(owner, "priv-oracle", "private");
      const pubCh = await server.service.createChannel(owner, "pub-oracle", "public");

      const privateMsgIds: string[] = [];
      const promotedMemoryIds: string[] = [];
      const activePrivateTexts = new Set<string>();
      let seq = 0;

      let leakedPrivateMemory = false;
      let leakedPrivateMessage = false;
      let nonMatchReturnedHits = false;
      let outsiderSearchAllowed = false;
      let outsiderPromoteAllowed = false;
      let redactedMemoryRetained = false;

      for (const action of actions) {
        seq += 1;
        if (action.kind === "append-private") {
          const text = `Private architecture decision privtok${action.slot} confirmed today.`;
          const appended = await server.service.appendMessage(owner, {
            streamId: privCh,
            streamType: "channel",
            idempotencyKey: `oracle-priv-${seq}`,
            parts: [{ type: "text", payload: { text } }],
          });
          privateMsgIds.push(appended.messageId);
          activePrivateTexts.add(text);
        } else if (action.kind === "append-public") {
          const text = `Public release note pubtok${action.slot} published now.`;
          await server.service.appendMessage(owner, {
            streamId: pubCh,
            streamType: "channel",
            idempotencyKey: `oracle-pub-${seq}`,
            parts: [{ type: "text", payload: { text } }],
          });
        } else if (action.kind === "promote-latest") {
          const listRes = await fetch(`${server.address}/v1/memory?streamId=${privCh}`, {
            headers: { "x-principal": JSON.stringify(owner) },
          });
          const listBody = (await listRes.json()) as { units: { id: string; promoted: boolean }[] };
          const target = listBody.units.find((u) => !u.promoted);
          if (target !== undefined) {
            const promRes = await fetch(`${server.address}/v1/memory/${target.id}/promote`, {
              method: "POST",
              headers: { "x-principal": JSON.stringify(owner) },
              body: JSON.stringify({ summary: "Approved" }),
            });
            if (promRes.status !== 200) {
              throw new Error(`expected owner promote to return 200, got ${promRes.status}`);
            }
            promotedMemoryIds.push(target.id);
            observe("reach", "promoted-private-memory");
          }
        } else if (action.kind === "redact-latest-private") {
          const msgId = privateMsgIds.pop();
          if (msgId !== undefined) {
            await server.service.redactMessage(owner, msgId, "redacted");
            // Wait briefly for the serialized in-process memory event queue to drain.
            let retained = true;
            for (let attempt = 0; attempt < 20; attempt += 1) {
              const ownerList = await fetch(`${server.address}/v1/memory?streamId=${privCh}`, {
                headers: { "x-principal": JSON.stringify(owner) },
              });
              const ownerBody = (await ownerList.json()) as {
                units: { sourceMessageIds: string[] }[];
              };
              retained = ownerBody.units.some((u) => u.sourceMessageIds.includes(msgId));
              if (!retained) {
                break;
              }
              await new Promise((r) => setTimeout(r, 10));
            }
            if (retained) {
              redactedMemoryRetained = true;
            }
            observe("reach", "redacted-private-message");
          }
        } else if (action.kind === "search-nonmember") {
          const memRes = await fetch(
            `${server.address}/v1/memory/search?q=${encodeURIComponent(action.query)}`,
            { headers: { "x-principal": JSON.stringify(nonMember) } },
          );
          const memBody = (await memRes.json()) as {
            hits: { unit: { canonicalText: string; promoted: boolean } }[];
          };
          if (action.query.includes("nonexistent")) {
            if (memBody.hits.length > 0) {
              nonMatchReturnedHits = true;
            }
            observe("reach", "nonmatch-checked");
          }
          for (const hit of memBody.hits) {
            if (!hit.unit.promoted && activePrivateTexts.has(hit.unit.canonicalText)) {
              leakedPrivateMemory = true;
            }
          }
          const searchRes = await fetch(
            `${server.address}/v1/search?q=${encodeURIComponent(action.query)}`,
            { headers: { "x-principal": JSON.stringify(nonMember) } },
          );
          const searchBody = (await searchRes.json()) as {
            hits: { entityType: string; snippet: string }[];
          };
          for (const hit of searchBody.hits) {
            if (hit.entityType === "message" && activePrivateTexts.has(hit.snippet)) {
              leakedPrivateMessage = true;
            }
          }
        } else if (action.kind === "search-outsider") {
          const memRes = await fetch(
            `${server.address}/v1/memory/search?q=${encodeURIComponent(action.query)}`,
            { headers: { "x-principal": JSON.stringify(forgedOutsider) } },
          );
          const searchRes = await fetch(
            `${server.address}/v1/search?q=${encodeURIComponent(action.query)}`,
            { headers: { "x-principal": JSON.stringify(forgedOutsider) } },
          );
          if (memRes.status !== 403 || searchRes.status !== 403) {
            outsiderSearchAllowed = true;
          }
          observe("reach", "outsider-search-checked");
        } else if (action.kind === "promote-as-outsider") {
          const [promotedId] = promotedMemoryIds;
          if (promotedId !== undefined) {
            const res = await fetch(`${server.address}/v1/memory/${promotedId}/promote`, {
              method: "POST",
              headers: { "x-principal": JSON.stringify(forgedOutsider) },
            });
            if (res.status !== 403) {
              outsiderPromoteAllowed = true;
            }
            observe("reach", "outsider-promote-checked");
          }
        }
      }

      observe("privacy", {
        leakedPrivateMemory,
        leakedPrivateMessage,
        nonMatchReturnedHits,
        outsiderSearchAllowed,
        outsiderPromoteAllowed,
        redactedMemoryRetained,
      } satisfies PrivacyReport);
    } finally {
      await server.close();
    }
  },
  check: (_plan, observations, expected) => {
    const actual = observations.find((o) => o.checkpoint === "privacy")?.value;

    return differs("privacy", "ml-memory-search-privacy", actual, expected) ?? pass;
  },
  calibrations: [
    {
      name: "catches outsider allowed to promote already-promoted memory",
      law: "ml-memory-search-privacy",
      history: {
        constructed:
          "private memory hidden, non-match returns 0 hits, outsider blocked on promote even after promotion",
      },
      corrupt: corruptPrivacyTrace,
    },
    {
      name: "catches redacted message memory still retained in owner list",
      law: "ml-memory-search-privacy",
      history: {
        constructed: "redacting sole source removes memory from search",
      },
      corrupt: corruptRedactedTrace,
    },
  ],
});
