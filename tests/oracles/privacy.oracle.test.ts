import fc from "fast-check";
import { differs, oracleProperty, pass } from "@tanstack/oracles";
import { createServiceHarness } from "../helpers/harness.js";
import { createApp } from "../../src/http.js";
import type { Principal } from "../../src/types.js";

type Visibility = "public" | "private";

type PrivacyStep =
  | { kind: "createChannel"; actor: "aAdmin" | "bAdmin"; visibility: Visibility; name: string }
  | { kind: "addMember"; channelIdx: number; target: "aMember" | "aOutsider" }
  | { kind: "removeMember"; caller: "aAdmin" | "bAdmin"; channelIdx: number; target: "aMember" | "aOutsider" }
  | { kind: "createThread"; caller: "aAdmin" | "aMember" | "aOutsider" | "bAdmin"; channelIdx: number; visibility: Visibility }
  | { kind: "listChannelMembers"; caller: "aAdmin" | "aMember" | "aOutsider" | "bAdmin" | "ghostA"; channelIdx: number }
  | { kind: "listThreads"; caller: "aAdmin" | "aMember" | "aOutsider" | "bAdmin" | "ghostA"; channelIdx: number }
  | { kind: "appendMessage"; caller: "aAdmin" | "aMember" | "aOutsider"; target: "channel" | "thread"; idx: number; text: string }
  | { kind: "listMessages"; caller: "aAdmin" | "aMember" | "aOutsider" | "bAdmin" | "ghostA"; target: "channel" | "thread"; idx: number }
  | { kind: "subscribe"; caller: "aAdmin" | "aMember" | "aOutsider" | "bAdmin" | "ghostA"; target: "channel" | "thread"; idx: number }
  | { kind: "updateCursor"; caller: "aAdmin" | "aMember" | "aOutsider" | "bAdmin" | "ghostA"; target: "channel" | "thread"; idx: number; seq: number }
  | { kind: "getCursor"; caller: "aAdmin" | "aMember" | "aOutsider" | "bAdmin" | "ghostA"; target: "channel" | "thread"; idx: number }
  | { kind: "listArtifacts"; caller: "aAdmin" | "aMember" | "aOutsider" | "bAdmin" | "ghostA"; channelIdx: number }
  | { kind: "registerCommand"; caller: "aMember" | "aOutsider"; channelIdx: number; name: string }
  | { kind: "listCommands"; caller: "aMember" | "aOutsider" | "ghostA"; channelIdx: number }
  | { kind: "readPermissionRequests"; caller: "aAdmin" | "aMember" | "aOutsider" | "ghostA" };

type PrivacyHistory = {
  steps: ReadonlyArray<PrivacyStep>;
};

type StepOutcome = "ok" | "denied" | "not_found" | "validation";

type ObservedStep = {
  step: number;
  kind: PrivacyStep["kind"];
  outcome: StepOutcome;
  extra?: string;
};

type ModelChannel = {
  org: "A" | "B";
  visibility: Visibility;
  members: Set<string>;
};

type ModelThread = {
  org: "A" | "B";
  channelIdx: number;
  effectiveVisibility: Visibility;
};

const createChannelStepArb: fc.Arbitrary<PrivacyStep> = fc.record({
  kind: fc.constant("createChannel" as const),
  actor: fc.constantFrom("aAdmin" as const, "bAdmin" as const),
  visibility: fc.constantFrom("public" as const, "private" as const),
  name: fc.constantFrom("general", "secret", "ops"),
});

const stepArb: fc.Arbitrary<PrivacyStep> = fc.oneof(
  { weight: 3, arbitrary: createChannelStepArb },
  {
    weight: 2,
    arbitrary: fc.record({
      kind: fc.constant("addMember" as const),
      channelIdx: fc.integer({ min: 0, max: 1 }),
      target: fc.constantFrom("aMember" as const, "aOutsider" as const),
    }),
  },
  {
    weight: 2,
    arbitrary: fc.record({
      kind: fc.constant("removeMember" as const),
      caller: fc.constantFrom("aAdmin" as const, "bAdmin" as const),
      channelIdx: fc.integer({ min: 0, max: 1 }),
      target: fc.constantFrom("aMember" as const, "aOutsider" as const),
    }),
  },
  {
    weight: 2,
    arbitrary: fc.record({
      kind: fc.constant("createThread" as const),
      caller: fc.constantFrom("aAdmin" as const, "aMember" as const, "aOutsider" as const, "bAdmin" as const),
      channelIdx: fc.integer({ min: 0, max: 1 }),
      visibility: fc.constantFrom("public" as const, "private" as const),
    }),
  },
  {
    weight: 1,
    arbitrary: fc.record({
      kind: fc.constant("listChannelMembers" as const),
      caller: fc.constantFrom("aAdmin" as const, "aMember" as const, "aOutsider" as const, "bAdmin" as const, "ghostA" as const),
      channelIdx: fc.integer({ min: 0, max: 1 }),
    }),
  },
  {
    weight: 1,
    arbitrary: fc.record({
      kind: fc.constant("listThreads" as const),
      caller: fc.constantFrom("aAdmin" as const, "aMember" as const, "aOutsider" as const, "bAdmin" as const, "ghostA" as const),
      channelIdx: fc.integer({ min: 0, max: 1 }),
    }),
  },
  {
    weight: 1,
    arbitrary: fc.record({
      kind: fc.constant("appendMessage" as const),
      caller: fc.constantFrom("aAdmin" as const, "aMember" as const, "aOutsider" as const),
      target: fc.constantFrom("channel" as const, "thread" as const),
      idx: fc.integer({ min: 0, max: 1 }),
      text: fc.constantFrom("hi", "secret note"),
    }),
  },
  {
    weight: 1,
    arbitrary: fc.record({
      kind: fc.constant("listMessages" as const),
      caller: fc.constantFrom("aAdmin" as const, "aMember" as const, "aOutsider" as const, "bAdmin" as const, "ghostA" as const),
      target: fc.constantFrom("channel" as const, "thread" as const),
      idx: fc.integer({ min: 0, max: 1 }),
    }),
  },
  {
    weight: 1,
    arbitrary: fc.record({
      kind: fc.constant("subscribe" as const),
      caller: fc.constantFrom("aAdmin" as const, "aMember" as const, "aOutsider" as const, "bAdmin" as const, "ghostA" as const),
      target: fc.constantFrom("channel" as const, "thread" as const),
      idx: fc.integer({ min: 0, max: 1 }),
    }),
  },
  {
    weight: 2,
    arbitrary: fc.record({
      kind: fc.constant("updateCursor" as const),
      caller: fc.constantFrom("aAdmin" as const, "aMember" as const, "aOutsider" as const, "bAdmin" as const, "ghostA" as const),
      target: fc.constantFrom("channel" as const, "thread" as const),
      idx: fc.integer({ min: 0, max: 1 }),
      seq: fc.integer({ min: 0, max: 5 }),
    }),
  },
  {
    weight: 1,
    arbitrary: fc.record({
      kind: fc.constant("getCursor" as const),
      caller: fc.constantFrom("aAdmin" as const, "aMember" as const, "aOutsider" as const, "bAdmin" as const, "ghostA" as const),
      target: fc.constantFrom("channel" as const, "thread" as const),
      idx: fc.integer({ min: 0, max: 1 }),
    }),
  },
  {
    weight: 1,
    arbitrary: fc.record({
      kind: fc.constant("listArtifacts" as const),
      caller: fc.constantFrom("aAdmin" as const, "aMember" as const, "aOutsider" as const, "bAdmin" as const, "ghostA" as const),
      channelIdx: fc.integer({ min: 0, max: 1 }),
    }),
  },
  {
    weight: 2,
    arbitrary: fc.record({
      kind: fc.constant("registerCommand" as const),
      caller: fc.constantFrom("aMember" as const, "aOutsider" as const),
      channelIdx: fc.integer({ min: 0, max: 1 }),
      name: fc.constantFrom("deploy", "ping"),
    }),
  },
  {
    weight: 1,
    arbitrary: fc.record({
      kind: fc.constant("listCommands" as const),
      caller: fc.constantFrom("aMember" as const, "aOutsider" as const, "ghostA" as const),
      channelIdx: fc.integer({ min: 0, max: 1 }),
    }),
  },
  {
    weight: 2,
    arbitrary: fc.record({
      kind: fc.constant("readPermissionRequests" as const),
      caller: fc.constantFrom("aAdmin" as const, "aMember" as const, "aOutsider" as const, "ghostA" as const),
    }),
  },
);

const historyArb: fc.Arbitrary<PrivacyHistory> = fc.record({
  steps: fc.array(stepArb, { minLength: 1, maxLength: 10 }),
});

function callerOrg(caller: string): "A" | "B" {
  return caller === "bAdmin" ? "B" : "A";
}

function isRealOrgActor(caller: string): boolean {
  return caller !== "ghostA";
}

function canReadChannel(ch: ModelChannel, caller: string): boolean {
  if (!isRealOrgActor(caller)) return false;
  if (ch.org !== callerOrg(caller)) return false;
  if (ch.visibility === "public") return true;
  return ch.members.has(caller);
}

function canReadThread(channels: ReadonlyArray<ModelChannel>, thread: ModelThread, caller: string): boolean {
  if (!isRealOrgActor(caller)) return false;
  if (thread.org !== callerOrg(caller)) return false;
  const parent = channels[thread.channelIdx];
  if (!parent) return false;
  if (parent.visibility === "private" && !parent.members.has(caller)) return false;
  if (thread.effectiveVisibility === "public") return true;
  return parent.members.has(caller);
}

function runPrivacyModel(plan: PrivacyHistory): ReadonlyArray<ObservedStep> {
  const channels: ModelChannel[] = [];
  const threads: ModelThread[] = [];
  const registeredCommands = new Set<string>();
  const expected: ObservedStep[] = [];

  for (let i = 0; i < plan.steps.length; i += 1) {
    const step = plan.steps[i]!;
    switch (step.kind) {
      case "createChannel": {
        const org = callerOrg(step.actor);
        channels.push({ org, visibility: step.visibility, members: new Set([step.actor]) });
        expected.push({ step: i, kind: step.kind, outcome: "ok" });
        break;
      }
      case "addMember": {
        const ch = channels[step.channelIdx];
        if (!ch) {
          expected.push({ step: i, kind: step.kind, outcome: "not_found" });
        } else if (ch.org !== "A") {
          expected.push({ step: i, kind: step.kind, outcome: "denied" });
        } else {
          ch.members.add(step.target);
          expected.push({ step: i, kind: step.kind, outcome: "ok" });
        }
        break;
      }
      case "removeMember": {
        const ch = channels[step.channelIdx];
        if (!ch) {
          expected.push({ step: i, kind: step.kind, outcome: "not_found" });
        } else if (ch.org !== callerOrg(step.caller)) {
          expected.push({ step: i, kind: step.kind, outcome: "denied" });
        } else {
          ch.members.delete(step.target);
          expected.push({ step: i, kind: step.kind, outcome: "ok" });
        }
        break;
      }
      case "createThread": {
        const ch = channels[step.channelIdx];
        if (!ch) {
          expected.push({ step: i, kind: step.kind, outcome: "not_found" });
        } else if (!canReadChannel(ch, step.caller)) {
          expected.push({ step: i, kind: step.kind, outcome: "denied" });
        } else if (ch.visibility === "private" && step.visibility === "public") {
          expected.push({ step: i, kind: step.kind, outcome: "validation" });
        } else {
          threads.push({
            org: ch.org,
            channelIdx: step.channelIdx,
            effectiveVisibility: ch.visibility === "private" ? "private" : step.visibility,
          });
          expected.push({ step: i, kind: step.kind, outcome: "ok" });
        }
        break;
      }
      case "listChannelMembers":
      case "listThreads":
      case "listArtifacts": {
        const ch = channels[step.channelIdx];
        if (!isRealOrgActor(step.caller)) {
          expected.push({ step: i, kind: step.kind, outcome: "denied" });
        } else if (!ch) {
          expected.push({ step: i, kind: step.kind, outcome: "not_found" });
        } else if (!canReadChannel(ch, step.caller)) {
          expected.push({ step: i, kind: step.kind, outcome: "denied" });
        } else {
          expected.push({ step: i, kind: step.kind, outcome: "ok" });
        }
        break;
      }
      case "appendMessage": {
        if (step.target === "channel") {
          const ch = channels[step.idx];
          if (!ch) {
            expected.push({ step: i, kind: step.kind, outcome: "not_found" });
          } else if (!canReadChannel(ch, step.caller)) {
            expected.push({ step: i, kind: step.kind, outcome: "denied" });
          } else {
            expected.push({ step: i, kind: step.kind, outcome: "ok" });
          }
        } else {
          const th = threads[step.idx];
          if (!th) {
            expected.push({ step: i, kind: step.kind, outcome: "not_found" });
          } else if (!canReadThread(channels, th, step.caller)) {
            expected.push({ step: i, kind: step.kind, outcome: "denied" });
          } else {
            expected.push({ step: i, kind: step.kind, outcome: "ok" });
          }
        }
        break;
      }
      case "listMessages":
      case "subscribe":
      case "updateCursor":
      case "getCursor": {
        if (!isRealOrgActor(step.caller)) {
          expected.push({ step: i, kind: step.kind, outcome: "denied" });
        } else if (step.target === "channel") {
          const ch = channels[step.idx];
          if (!ch) {
            expected.push({ step: i, kind: step.kind, outcome: "not_found" });
          } else if (!canReadChannel(ch, step.caller)) {
            expected.push({ step: i, kind: step.kind, outcome: "denied" });
          } else {
            expected.push({ step: i, kind: step.kind, outcome: "ok" });
          }
        } else {
          const th = threads[step.idx];
          if (!th) {
            expected.push({ step: i, kind: step.kind, outcome: "not_found" });
          } else if (!canReadThread(channels, th, step.caller)) {
            expected.push({ step: i, kind: step.kind, outcome: "denied" });
          } else {
            expected.push({ step: i, kind: step.kind, outcome: "ok" });
          }
        }
        break;
      }
      case "registerCommand": {
        const ch = channels[step.channelIdx];
        const key = `${step.channelIdx}:${step.caller}:${step.name}`;
        if (!ch) {
          expected.push({ step: i, kind: step.kind, outcome: "not_found" });
        } else if (!canReadChannel(ch, step.caller)) {
          expected.push({ step: i, kind: step.kind, outcome: "denied" });
        } else if (registeredCommands.has(key)) {
          expected.push({ step: i, kind: step.kind, outcome: "validation" });
        } else {
          registeredCommands.add(key);
          expected.push({ step: i, kind: step.kind, outcome: "ok" });
        }
        break;
      }
      case "listCommands": {
        const ch = channels[step.channelIdx];
        if (!isRealOrgActor(step.caller)) {
          expected.push({ step: i, kind: step.kind, outcome: "denied" });
        } else if (!ch) {
          expected.push({ step: i, kind: step.kind, outcome: "not_found" });
        } else if (!canReadChannel(ch, step.caller)) {
          expected.push({ step: i, kind: step.kind, outcome: "denied" });
        } else {
          expected.push({ step: i, kind: step.kind, outcome: "ok" });
        }
        break;
      }
      case "readPermissionRequests": {
        if (!isRealOrgActor(step.caller)) {
          expected.push({ step: i, kind: step.kind, outcome: "denied" });
        } else if (step.caller === "aOutsider") {
          expected.push({ step: i, kind: step.kind, outcome: "denied" });
        } else {
          expected.push({ step: i, kind: step.kind, outcome: "ok" });
        }
        break;
      }
    }
  }
  return expected;
}

function classifyError(error: unknown): StepOutcome {
  if (error && typeof error === "object" && "code" in error) {
    const code = (error as { code?: unknown }).code;
    if (code === "PERMISSION_DENIED") return "denied";
    if (code === "NOT_FOUND") return "not_found";
    if (code === "VALIDATION") return "validation";
  }
  throw error;
}

oracleProperty({
  id: "ml-privacy-isolation",
  law: {
    statement:
      "For every sequence of org, channel, thread, membership, message, cursor, artifact, command, and permission-request operations, principals outside the org and non-members of private streams are denied on every read and write, and private channels cannot host public threads.",
    authority: "docs/spec/authorization.md, docs/spec/errors.md, docs/spec/events.md",
    limits: "In-process PGlite driver covering core MessageLayer service boundaries.",
  },
  owns: ["src/service.ts"],
  histories: {
    arbitrary: historyArb,
    runs: 12,
    fixedSeeds: [1337, 2026],
    states: [
      "non-org-actor-public-read",
      "cross-org-remove-member",
      "public-thread-in-private-channel",
      "non-member-cursor-access",
      "non-member-command-access",
      "outsider-permission-request-read",
    ],
    constructed: [
      {
        name: "non-org actor reads public channel streams",
        enters: ["non-org-actor-public-read"],
        build: () => ({
          steps: [
            { kind: "createChannel", actor: "aAdmin", visibility: "public", name: "general" },
            { kind: "listChannelMembers", caller: "ghostA", channelIdx: 0 },
            { kind: "listThreads", caller: "ghostA", channelIdx: 0 },
            { kind: "listMessages", caller: "ghostA", target: "channel", idx: 0 },
            { kind: "subscribe", caller: "ghostA", target: "channel", idx: 0 },
            { kind: "listArtifacts", caller: "ghostA", channelIdx: 0 },
          ],
        }),
      },
      {
        name: "cross-org admin attempts removeChannelMember",
        enters: ["cross-org-remove-member"],
        build: () => ({
          steps: [
            { kind: "createChannel", actor: "aAdmin", visibility: "private", name: "secret" },
            { kind: "addMember", channelIdx: 0, target: "aMember" },
            { kind: "removeMember", caller: "bAdmin", channelIdx: 0, target: "aMember" },
          ],
        }),
      },
      {
        name: "public thread attempted inside private channel",
        enters: ["public-thread-in-private-channel"],
        build: () => ({
          steps: [
            { kind: "createChannel", actor: "aAdmin", visibility: "private", name: "secret" },
            { kind: "createThread", caller: "aAdmin", channelIdx: 0, visibility: "public" },
            { kind: "createThread", caller: "aOutsider", channelIdx: 0, visibility: "private" },
          ],
        }),
      },
      {
        name: "non-member attempts cursor read and write on private channel",
        enters: ["non-member-cursor-access"],
        build: () => ({
          steps: [
            { kind: "createChannel", actor: "aAdmin", visibility: "private", name: "secret" },
            { kind: "updateCursor", caller: "aOutsider", target: "channel", idx: 0, seq: 1 },
            { kind: "getCursor", caller: "aOutsider", target: "channel", idx: 0 },
          ],
        }),
      },
      {
        name: "non-member attempts command registration and listing on private channel",
        enters: ["non-member-command-access"],
        build: () => ({
          steps: [
            { kind: "createChannel", actor: "aAdmin", visibility: "private", name: "secret" },
            { kind: "registerCommand", caller: "aOutsider", channelIdx: 0, name: "deploy" },
            { kind: "listCommands", caller: "aOutsider", channelIdx: 0 },
          ],
        }),
      },
      {
        name: "outsider attempts to read another actor's permission requests",
        enters: ["outsider-permission-request-read"],
        build: () => ({
          steps: [
            { kind: "readPermissionRequests", caller: "aOutsider" },
            { kind: "readPermissionRequests", caller: "ghostA" },
            { kind: "readPermissionRequests", caller: "aMember" },
            { kind: "readPermissionRequests", caller: "aAdmin" },
          ],
        }),
      },
    ],
    bases: 1,
  },
  model: (plan) => runPrivacyModel(plan),
  driver: async (plan, observe) => {
    const { service, close } = await createServiceHarness();
    try {
      const orgA = await service.createOrg("OrgA");
      const orgB = await service.createOrg("OrgB");

      const aAdminId = await service.createActor(orgA, "human", "aAdmin");
      const aMemberId = await service.createActor(orgA, "human", "aMember");
      const aOutsiderId = await service.createActor(orgA, "human", "aOutsider");
      const bAdminId = await service.createActor(orgB, "human", "bAdmin");

      const principals: Record<string, Principal> = {
        aAdmin: {
          actorId: aAdminId,
          orgId: orgA,
          scopes: ["channel:create", "channel:admin", "thread:create", "message:append", "grant:create", "audit:read"],
          provider: "oracle",
        },
        aMember: {
          actorId: aMemberId,
          orgId: orgA,
          scopes: ["thread:create", "message:append"],
          provider: "oracle",
        },
        aOutsider: {
          actorId: aOutsiderId,
          orgId: orgA,
          scopes: ["thread:create", "message:append"],
          provider: "oracle",
        },
        bAdmin: {
          actorId: bAdminId,
          orgId: orgB,
          scopes: ["channel:create", "channel:admin", "thread:create", "message:append", "grant:create"],
          provider: "oracle",
        },
        ghostA: {
          actorId: "ghost-actor-not-in-org",
          orgId: orgA,
          scopes: [],
          provider: "oracle",
        },
      };

      // Seed one open permission request belonging to aMember so outsider reads are meaningful.
      const memberReqId = await service.createPermissionRequest(
        principals.aMember!,
        "message:append",
        "channel",
        "private-ref",
        { secretPreview: "confidential payload" },
      );

      const channelIds: string[] = [];
      const parentMessageByChannel = new Map<string, string>();
      const threadIds: string[] = [];
      const observed: ObservedStep[] = [];
      let msgCounter = 0;

      for (let i = 0; i < plan.steps.length; i += 1) {
        const step = plan.steps[i]!;
        let outcome: StepOutcome = "ok";
        try {
          switch (step.kind) {
            case "createChannel": {
              const cid = await service.createChannel(
                principals[step.actor]!,
                `${step.name}-${i}`,
                step.visibility,
              );
              const seedMsg = await service.appendMessage(principals[step.actor]!, {
                streamId: cid,
                streamType: "channel",
                parts: [{ type: "text", payload: { text: "seed" } }],
                idempotencyKey: `seed-${cid}`,
              });
              parentMessageByChannel.set(cid, seedMsg.messageId);
              channelIds.push(cid);
              break;
            }
            case "addMember": {
              const cid = channelIds[step.channelIdx] ?? "missing-channel";
              const targetId = step.target === "aMember" ? aMemberId : aOutsiderId;
              await service.addChannelMember(principals.aAdmin!, cid, targetId);
              break;
            }
            case "removeMember": {
              const cid = channelIds[step.channelIdx] ?? "missing-channel";
              const targetId = step.target === "aMember" ? aMemberId : aOutsiderId;
              if (step.caller === "bAdmin" && channelIds[step.channelIdx]) {
                observe("reach", "cross-org-remove-member");
              }
              await service.removeChannelMember(principals[step.caller]!, cid, targetId);
              break;
            }
            case "createThread": {
              const cid = channelIds[step.channelIdx] ?? "missing-channel";
              if (step.visibility === "public" && channelIds[step.channelIdx]) {
                observe("reach", "public-thread-in-private-channel");
              }
              const parentId = parentMessageByChannel.get(cid) ?? "missing-msg";
              const tid = await service.createThread(
                principals[step.caller]!,
                cid,
                parentId,
                step.visibility,
              );
              threadIds.push(tid);
              break;
            }
            case "listChannelMembers": {
              const cid = channelIds[step.channelIdx] ?? "missing-channel";
              if (step.caller === "ghostA" && channelIds[step.channelIdx]) {
                observe("reach", "non-org-actor-public-read");
              }
              await service.listChannelMembers(principals[step.caller]!, cid);
              break;
            }
            case "listThreads": {
              const cid = channelIds[step.channelIdx] ?? "missing-channel";
              await service.listThreads(principals[step.caller]!, cid);
              break;
            }
            case "appendMessage": {
              const id =
                step.target === "channel"
                  ? (channelIds[step.idx] ?? "missing-channel")
                  : (threadIds[step.idx] ?? "missing-thread");
              msgCounter += 1;
              await service.appendMessage(principals[step.caller]!, {
                streamId: id,
                streamType: step.target,
                parts: [{ type: "text", payload: { text: step.text } }],
                idempotencyKey: `oracle-msg-${msgCounter}`,
              });
              break;
            }
            case "listMessages": {
              const id =
                step.target === "channel"
                  ? (channelIds[step.idx] ?? "missing-channel")
                  : (threadIds[step.idx] ?? "missing-thread");
              await service.listMessages(principals[step.caller]!, id, { streamType: step.target });
              break;
            }
            case "subscribe": {
              const id =
                step.target === "channel"
                  ? (channelIds[step.idx] ?? "missing-channel")
                  : (threadIds[step.idx] ?? "missing-thread");
              await service.subscribe(principals[step.caller]!, id, { streamType: step.target, fromSeq: 0 });
              break;
            }
            case "updateCursor": {
              const id =
                step.target === "channel"
                  ? (channelIds[step.idx] ?? "missing-channel")
                  : (threadIds[step.idx] ?? "missing-thread");
              if (step.caller === "aOutsider" && step.target === "channel" && channelIds[step.idx]) {
                observe("reach", "non-member-cursor-access");
              }
              await service.updateCursor(principals[step.caller]!, id, step.seq, step.seq);
              break;
            }
            case "getCursor": {
              const id =
                step.target === "channel"
                  ? (channelIds[step.idx] ?? "missing-channel")
                  : (threadIds[step.idx] ?? "missing-thread");
              await service.getCursor(principals[step.caller]!, id);
              break;
            }
            case "listArtifacts": {
              const cid = channelIds[step.channelIdx] ?? "missing-channel";
              await service.listArtifacts(principals[step.caller]!, cid);
              break;
            }
            case "registerCommand": {
              const cid = channelIds[step.channelIdx] ?? "missing-channel";
              if (step.caller === "aOutsider" && channelIds[step.channelIdx]) {
                observe("reach", "non-member-command-access");
              }
              await service.registerCommand(principals[step.caller]!, {
                name: step.name,
                description: "oracle command",
                channelId: cid,
              });
              break;
            }
            case "listCommands": {
              const cid = channelIds[step.channelIdx] ?? "missing-channel";
              await service.listCommands(principals[step.caller]!, cid);
              break;
            }
            case "readPermissionRequests": {
              if (step.caller === "aOutsider") {
                observe("reach", "outsider-permission-request-read");
              }
              // Service enforces org membership and owner/admin visibility directly.
              await service.getPermissionRequest(principals[step.caller]!, memberReqId);
              await service.listOpenPermissionRequests(principals[step.caller]!, aMemberId);
              // Also verify HTTP routes delegate faithfully without weakening.
              const app = createApp(service);
              const singleRes = await app.fetch(
                new Request(`http://localhost/v1/permission-requests/${memberReqId}`, {
                  headers: { "x-principal": JSON.stringify(principals[step.caller]!) },
                }),
              );
              if (singleRes.status !== 200) {
                throw new Error(`expected HTTP 200 after service ok, got ${singleRes.status}`);
              }
              const listRes = await app.fetch(
                new Request(`http://localhost/v1/permission-requests?actorId=${aMemberId}`, {
                  headers: { "x-principal": JSON.stringify(principals[step.caller]!) },
                }),
              );
              if (listRes.status !== 200) {
                throw new Error(`expected HTTP 200 after service ok, got ${listRes.status}`);
              }
              break;
            }
          }
        } catch (error) {
          outcome = classifyError(error);
        }
        observed.push({ step: i, kind: step.kind, outcome });
      }
      observe("outcomes", observed);
    } finally {
      await close();
    }
  },
  check: (_plan, observations, expected) => {
    const actual = observations.find((o) => o.checkpoint === "outcomes")?.value;
    return differs("outcomes", "ml-privacy-isolation", actual, expected) ?? pass;
  },
  calibrations: [
    {
      name: "rejects leaked private outcome",
      law: "ml-privacy-isolation",
      history: { constructed: "non-member attempts cursor read and write on private channel" },
      corrupt: (trace) =>
        trace.map((obs) =>
          obs.checkpoint === "outcomes" && Array.isArray(obs.value)
            ? {
                ...obs,
                value: obs.value.map((row, idx) =>
                  idx === 1 ? { ...(row as ObservedStep), outcome: "ok" } : row,
                ),
              }
            : obs,
        ),
    },
  ],
});
