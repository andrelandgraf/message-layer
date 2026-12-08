import { array, constant, constantFrom, integer, oneof, record } from "fast-check";
import type { Arbitrary } from "fast-check";
import { differs, oracleProperty, pass } from "@tanstack/oracles";
import type { Observation } from "@tanstack/oracles";
import { Result, Schema } from "effect";
import { createServiceHarness } from "../helpers/harness.js";
import { createApp, NotFoundError, PermissionError, ValidationError } from "../../src/index.js";
import type { MessageLayer, Principal } from "../../src/index.js";

type Visibility = "public" | "private";

type CallerKey = "aAdmin" | "aMember" | "aOutsider" | "bAdmin" | "ghostA";

type PrivacyStep =
  | { kind: "createChannel"; actor: "aAdmin" | "bAdmin"; visibility: Visibility; name: string }
  | { kind: "addMember"; channelIdx: number; target: "aMember" | "aOutsider" }
  | { kind: "removeMember"; caller: "aAdmin" | "bAdmin"; channelIdx: number; target: "aMember" | "aOutsider" }
  | { kind: "createThread"; caller: "aAdmin" | "aMember" | "aOutsider" | "bAdmin"; channelIdx: number; visibility: Visibility }
  | { kind: "listChannelMembers"; caller: CallerKey; channelIdx: number }
  | { kind: "listThreads"; caller: CallerKey; channelIdx: number }
  | { kind: "appendMessage"; caller: "aAdmin" | "aMember" | "aOutsider"; target: "channel" | "thread"; idx: number; text: string }
  | { kind: "listMessages"; caller: CallerKey; target: "channel" | "thread"; idx: number }
  | { kind: "subscribe"; caller: CallerKey; target: "channel" | "thread"; idx: number }
  | { kind: "updateCursor"; caller: CallerKey; target: "channel" | "thread"; idx: number; seq: number }
  | { kind: "getCursor"; caller: CallerKey; target: "channel" | "thread"; idx: number }
  | { kind: "listArtifacts"; caller: CallerKey; channelIdx: number }
  | { kind: "registerCommand"; caller: "aMember" | "aOutsider"; channelIdx: number; name: string }
  | { kind: "listCommands"; caller: "aMember" | "aOutsider" | "ghostA"; channelIdx: number }
  | { kind: "readPermissionRequests"; caller: "aAdmin" | "aMember" | "aOutsider" | "ghostA" };

type PrivacyHistory = {
  steps: readonly PrivacyStep[];
};

type StepOutcome = "ok" | "denied" | "not_found" | "validation";

type ObservedStep = {
  step: number;
  kind: PrivacyStep["kind"];
  outcome: StepOutcome;
};

const ObservedStepSchema = Schema.Struct({
  step: Schema.Finite,
  kind: Schema.String,
  outcome: Schema.Literals(["ok", "denied", "not_found", "validation"]),
});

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

const createChannelStepArb: Arbitrary<PrivacyStep> = record({
  kind: constant("createChannel" as const),
  actor: constantFrom("aAdmin" as const, "bAdmin" as const),
  visibility: constantFrom("public" as const, "private" as const),
  name: constantFrom("general", "secret", "ops"),
});

const stepArb: Arbitrary<PrivacyStep> = oneof(
  { weight: 3, arbitrary: createChannelStepArb },
  {
    weight: 2,
    arbitrary: record({
      kind: constant("addMember" as const),
      channelIdx: integer({ min: 0, max: 1 }),
      target: constantFrom("aMember" as const, "aOutsider" as const),
    }),
  },
  {
    weight: 2,
    arbitrary: record({
      kind: constant("removeMember" as const),
      caller: constantFrom("aAdmin" as const, "bAdmin" as const),
      channelIdx: integer({ min: 0, max: 1 }),
      target: constantFrom("aMember" as const, "aOutsider" as const),
    }),
  },
  {
    weight: 2,
    arbitrary: record({
      kind: constant("createThread" as const),
      caller: constantFrom("aAdmin" as const, "aMember" as const, "aOutsider" as const, "bAdmin" as const),
      channelIdx: integer({ min: 0, max: 1 }),
      visibility: constantFrom("public" as const, "private" as const),
    }),
  },
  {
    weight: 1,
    arbitrary: record({
      kind: constant("listChannelMembers" as const),
      caller: constantFrom("aAdmin" as const, "aMember" as const, "aOutsider" as const, "bAdmin" as const, "ghostA" as const),
      channelIdx: integer({ min: 0, max: 1 }),
    }),
  },
  {
    weight: 1,
    arbitrary: record({
      kind: constant("listThreads" as const),
      caller: constantFrom("aAdmin" as const, "aMember" as const, "aOutsider" as const, "bAdmin" as const, "ghostA" as const),
      channelIdx: integer({ min: 0, max: 1 }),
    }),
  },
  {
    weight: 1,
    arbitrary: record({
      kind: constant("appendMessage" as const),
      caller: constantFrom("aAdmin" as const, "aMember" as const, "aOutsider" as const),
      target: constantFrom("channel" as const, "thread" as const),
      idx: integer({ min: 0, max: 1 }),
      text: constantFrom("hi", "secret note"),
    }),
  },
  {
    weight: 1,
    arbitrary: record({
      kind: constant("listMessages" as const),
      caller: constantFrom("aAdmin" as const, "aMember" as const, "aOutsider" as const, "bAdmin" as const, "ghostA" as const),
      target: constantFrom("channel" as const, "thread" as const),
      idx: integer({ min: 0, max: 1 }),
    }),
  },
  {
    weight: 1,
    arbitrary: record({
      kind: constant("subscribe" as const),
      caller: constantFrom("aAdmin" as const, "aMember" as const, "aOutsider" as const, "bAdmin" as const, "ghostA" as const),
      target: constantFrom("channel" as const, "thread" as const),
      idx: integer({ min: 0, max: 1 }),
    }),
  },
  {
    weight: 2,
    arbitrary: record({
      kind: constant("updateCursor" as const),
      caller: constantFrom("aAdmin" as const, "aMember" as const, "aOutsider" as const, "bAdmin" as const, "ghostA" as const),
      target: constantFrom("channel" as const, "thread" as const),
      idx: integer({ min: 0, max: 1 }),
      seq: integer({ min: 0, max: 5 }),
    }),
  },
  {
    weight: 1,
    arbitrary: record({
      kind: constant("getCursor" as const),
      caller: constantFrom("aAdmin" as const, "aMember" as const, "aOutsider" as const, "bAdmin" as const, "ghostA" as const),
      target: constantFrom("channel" as const, "thread" as const),
      idx: integer({ min: 0, max: 1 }),
    }),
  },
  {
    weight: 1,
    arbitrary: record({
      kind: constant("listArtifacts" as const),
      caller: constantFrom("aAdmin" as const, "aMember" as const, "aOutsider" as const, "bAdmin" as const, "ghostA" as const),
      channelIdx: integer({ min: 0, max: 1 }),
    }),
  },
  {
    weight: 2,
    arbitrary: record({
      kind: constant("registerCommand" as const),
      caller: constantFrom("aMember" as const, "aOutsider" as const),
      channelIdx: integer({ min: 0, max: 1 }),
      name: constantFrom("deploy", "ping"),
    }),
  },
  {
    weight: 1,
    arbitrary: record({
      kind: constant("listCommands" as const),
      caller: constantFrom("aMember" as const, "aOutsider" as const, "ghostA" as const),
      channelIdx: integer({ min: 0, max: 1 }),
    }),
  },
  {
    weight: 2,
    arbitrary: record({
      kind: constant("readPermissionRequests" as const),
      caller: constantFrom("aAdmin" as const, "aMember" as const, "aOutsider" as const, "ghostA" as const),
    }),
  },
);

const historyArb: Arbitrary<PrivacyHistory> = record({
  steps: array(stepArb, { minLength: 1, maxLength: 10 }),
});

const callerOrg = (caller: string): "A" | "B" => (caller === "bAdmin" ? "B" : "A");

const isRealOrgActor = (caller: string): boolean => caller !== "ghostA";

const canReadChannel = (ch: ModelChannel, caller: string): boolean => {
  if (!isRealOrgActor(caller)) {
    return false;
  }

  if (ch.org !== callerOrg(caller)) {
    return false;
  }

  if (ch.visibility === "public") {
    return true;
  }

  return ch.members.has(caller);
};

const canReadThread = (
  channels: readonly ModelChannel[],
  thread: ModelThread,
  caller: string,
): boolean => {
  if (!isRealOrgActor(caller)) {
    return false;
  }

  if (thread.org !== callerOrg(caller)) {
    return false;
  }

  const parent = channels.at(thread.channelIdx);

  if (parent === undefined) {
    return false;
  }

  if (parent.visibility === "private" && !parent.members.has(caller)) {
    return false;
  }

  if (thread.effectiveVisibility === "public") {
    return true;
  }

  return parent.members.has(caller);
};

type ModelState = {
  channels: ModelChannel[];
  threads: ModelThread[];
  registeredCommands: Set<string>;
};

type StreamReadTarget = {
  caller: string;
  target: "channel" | "thread";
  idx: number;
};

const evaluateStreamRead = (state: ModelState, req: StreamReadTarget): StepOutcome => {
  if (!isRealOrgActor(req.caller)) {
    return "denied";
  }

  if (req.target === "channel") {
    const ch = state.channels.at(req.idx);

    if (ch === undefined) {
      return "not_found";
    }

    return canReadChannel(ch, req.caller) ? "ok" : "denied";
  }

  const th = state.threads.at(req.idx);

  if (th === undefined) {
    return "not_found";
  }

  return canReadThread(state.channels, th, req.caller) ? "ok" : "denied";
};

const evaluateChannelRead = (state: ModelState, caller: string, channelIdx: number): StepOutcome => {
  if (!isRealOrgActor(caller)) {
    return "denied";
  }

  const ch = state.channels.at(channelIdx);

  if (ch === undefined) {
    return "not_found";
  }

  return canReadChannel(ch, caller) ? "ok" : "denied";
};

const evaluateCreateThread = (
  state: ModelState,
  step: Extract<PrivacyStep, { kind: "createThread" }>,
): StepOutcome => {
  const ch = state.channels.at(step.channelIdx);

  if (ch === undefined) {
    return "not_found";
  }

  if (!canReadChannel(ch, step.caller)) {
    return "denied";
  }

  if (ch.visibility === "private" && step.visibility === "public") {
    return "validation";
  }

  state.threads.push({
    org: ch.org,
    channelIdx: step.channelIdx,
    effectiveVisibility: ch.visibility === "private" ? "private" : step.visibility,
  });

  return "ok";
};

const evaluateRegisterCommand = (
  state: ModelState,
  step: Extract<PrivacyStep, { kind: "registerCommand" }>,
): StepOutcome => {
  const ch = state.channels.at(step.channelIdx);

  if (ch === undefined) {
    return "not_found";
  }

  if (!canReadChannel(ch, step.caller)) {
    return "denied";
  }

  const key = `${step.channelIdx}:${step.caller}:${step.name}`;

  if (state.registeredCommands.has(key)) {
    return "validation";
  }

  state.registeredCommands.add(key);

  return "ok";
};

const evaluateMemberMutation = (
  state: ModelState,
  step: Extract<PrivacyStep, { kind: "addMember" | "removeMember" }>,
): StepOutcome => {
  const ch = state.channels.at(step.channelIdx);

  if (ch === undefined) {
    return "not_found";
  }

  const requiredOrg = step.kind === "addMember" ? "A" : callerOrg(step.caller);

  if (ch.org !== requiredOrg) {
    return "denied";
  }

  if (step.kind === "addMember") {
    ch.members.add(step.target);
  } else {
    ch.members.delete(step.target);
  }

  return "ok";
};

const evaluatePrivacyStep = (state: ModelState, step: PrivacyStep): StepOutcome => {
  switch (step.kind) {
    case "createChannel": {
      state.channels.push({
        org: callerOrg(step.actor),
        visibility: step.visibility,
        members: new Set([step.actor]),
      });

      return "ok";
    }

    case "addMember":
    case "removeMember": {
      return evaluateMemberMutation(state, step);
    }

    case "createThread": {
      return evaluateCreateThread(state, step);
    }

    case "listChannelMembers":
    case "listThreads":
    case "listArtifacts":
    case "listCommands": {
      return evaluateChannelRead(state, step.caller, step.channelIdx);
    }

    case "appendMessage":
    case "listMessages":
    case "subscribe":
    case "updateCursor":
    case "getCursor": {
      return evaluateStreamRead(state, step);
    }

    case "registerCommand": {
      return evaluateRegisterCommand(state, step);
    }

    case "readPermissionRequests": {
      if (!isRealOrgActor(step.caller) || step.caller === "aOutsider") {
        return "denied";
      }

      return "ok";
    }
  }
};

const runPrivacyModel = (plan: PrivacyHistory): readonly ObservedStep[] => {
  const state: ModelState = {
    channels: [],
    threads: [],
    registeredCommands: new Set<string>(),
  };

  const expected: ObservedStep[] = [];

  for (let i = 0; i < plan.steps.length; i += 1) {
    const step = plan.steps.at(i);

    if (step !== undefined) {
      expected.push({ step: i, kind: step.kind, outcome: evaluatePrivacyStep(state, step) });
    }
  }

  return expected;
};

type PrincipalMap = {
  readonly aAdmin: Principal;
  readonly aMember: Principal;
  readonly aOutsider: Principal;
  readonly bAdmin: Principal;
  readonly ghostA: Principal;
};

type PrivacyDriverState = {
  service: MessageLayer;
  principals: PrincipalMap;
  aMemberId: string;
  aOutsiderId: string;
  memberReqId: string;
  channelIds: string[];
  parentMessageByChannel: Map<string, string>;
  threadIds: string[];
  msgCounter: number;
  markReach: (state: string) => void;
};

const streamIdFor = (
  state: PrivacyDriverState,
  target: "channel" | "thread",
  idx: number,
): string =>
  target === "channel"
    ? (state.channelIds.at(idx) ?? "missing-channel")
    : (state.threadIds.at(idx) ?? "missing-thread");

const executeReadPermissionRequests = async (
  state: PrivacyDriverState,
  caller: "aAdmin" | "aMember" | "aOutsider" | "ghostA",
): Promise<void> => {
  if (caller === "aOutsider") {
    state.markReach("outsider-permission-request-read");
  }

  const principal = state.principals[caller];
  await state.service.getPermissionRequest(principal, state.memberReqId);
  await state.service.listOpenPermissionRequests(principal, state.aMemberId);

  const app = createApp(state.service);

  const singleRes = await app.fetch(
    new Request(`http://localhost/v1/permission-requests/${state.memberReqId}`, {
      headers: { "x-principal": JSON.stringify(principal) },
    }),
  );

  if (singleRes.status !== 200) {
    throw new Error(`expected HTTP 200 after service ok, got ${singleRes.status}`);
  }

  const listRes = await app.fetch(
    new Request(`http://localhost/v1/permission-requests?actorId=${state.aMemberId}`, {
      headers: { "x-principal": JSON.stringify(principal) },
    }),
  );

  if (listRes.status !== 200) {
    throw new Error(`expected HTTP 200 after service ok, got ${listRes.status}`);
  }
};

const executeCreateChannelStep = async (
  state: PrivacyDriverState,
  step: Extract<PrivacyStep, { kind: "createChannel" }>,
  stepIndex: number,
): Promise<void> => {
  const cid = await state.service.createChannel(
    state.principals[step.actor],
    `${step.name}-${stepIndex}`,
    step.visibility,
  );

  const seedMsg = await state.service.appendMessage(state.principals[step.actor], {
    streamId: cid,
    streamType: "channel",
    parts: [{ type: "text", payload: { text: "seed" } }],
    idempotencyKey: `seed-${cid}`,
  });

  if (!("messageId" in seedMsg)) {
    throw new Error("expected seed message append to succeed");
  }

  state.parentMessageByChannel.set(cid, seedMsg.messageId);
  state.channelIds.push(cid);
};

const executeChannelMutationStep = async (
  state: PrivacyDriverState,
  step: Extract<PrivacyStep, { kind: "createChannel" | "addMember" | "removeMember" | "createThread" }>,
  stepIndex: number,
): Promise<void> => {
  if (step.kind === "createChannel") {
    await executeCreateChannelStep(state, step, stepIndex);

    return;
  }

  if (step.kind === "addMember") {
    const cid = state.channelIds.at(step.channelIdx) ?? "missing-channel";
    const targetId = step.target === "aMember" ? state.aMemberId : state.aOutsiderId;
    await state.service.addChannelMember(state.principals.aAdmin, cid, targetId);

    return;
  }

  if (step.kind === "removeMember") {
    const existing = state.channelIds.at(step.channelIdx);

    if (step.caller === "bAdmin" && existing !== undefined) {
      state.markReach("cross-org-remove-member");
    }

    const targetId = step.target === "aMember" ? state.aMemberId : state.aOutsiderId;
    await state.service.removeChannelMember(
      state.principals[step.caller],
      existing ?? "missing-channel",
      targetId,
    );

    return;
  }

  const existing = state.channelIds.at(step.channelIdx);

  if (step.visibility === "public" && existing !== undefined) {
    state.markReach("public-thread-in-private-channel");
  }

  const cid = existing ?? "missing-channel";
  const parentId = state.parentMessageByChannel.get(cid) ?? "missing-msg";

  const tid = await state.service.createThread(
    state.principals[step.caller],
    cid,
    parentId,
    step.visibility,
  );

  state.threadIds.push(tid);
};

const executeChannelQueryStep = async (
  state: PrivacyDriverState,
  step: Extract<
    PrivacyStep,
    { kind: "listChannelMembers" | "listThreads" | "listArtifacts" | "registerCommand" | "listCommands" }
  >,
): Promise<void> => {
  const existing = state.channelIds.at(step.channelIdx);
  const cid = existing ?? "missing-channel";

  if (step.kind === "listChannelMembers") {
    if (step.caller === "ghostA" && existing !== undefined) {
      state.markReach("non-org-actor-public-read");
    }

    await state.service.listChannelMembers(state.principals[step.caller], cid);

    return;
  }

  if (step.kind === "listThreads") {
    await state.service.listThreads(state.principals[step.caller], cid);

    return;
  }

  if (step.kind === "listArtifacts") {
    await state.service.listArtifacts(state.principals[step.caller], cid);

    return;
  }

  if (step.kind === "registerCommand") {
    if (step.caller === "aOutsider" && existing !== undefined) {
      state.markReach("non-member-command-access");
    }

    await state.service.registerCommand(state.principals[step.caller], {
      name: step.name,
      description: "oracle command",
      channelId: cid,
    });

    return;
  }

  await state.service.listCommands(state.principals[step.caller], cid);
};

const executePrivacyStep = async (
  state: PrivacyDriverState,
  step: PrivacyStep,
  stepIndex: number,
): Promise<void> => {
  switch (step.kind) {
    case "createChannel":
    case "addMember":
    case "removeMember":
    case "createThread": {
      await executeChannelMutationStep(state, step, stepIndex);

      return;
    }

    case "listChannelMembers":
    case "listThreads":
    case "listArtifacts":
    case "registerCommand":
    case "listCommands": {
      await executeChannelQueryStep(state, step);

      return;
    }

    case "appendMessage": {
      state.msgCounter += 1;
      await state.service.appendMessage(state.principals[step.caller], {
        streamId: streamIdFor(state, step.target, step.idx),
        streamType: step.target,
        parts: [{ type: "text", payload: { text: step.text } }],
        idempotencyKey: `oracle-msg-${state.msgCounter}`,
      });

      return;
    }

    case "listMessages": {
      await state.service.listMessages(
        state.principals[step.caller],
        streamIdFor(state, step.target, step.idx),
        { streamType: step.target },
      );

      return;
    }

    case "subscribe": {
      await state.service.subscribe(
        state.principals[step.caller],
        streamIdFor(state, step.target, step.idx),
        { streamType: step.target, fromSeq: 0 },
      );

      return;
    }

    case "updateCursor": {
      if (
        step.caller === "aOutsider" &&
        step.target === "channel" &&
        state.channelIds.at(step.idx) !== undefined
      ) {
        state.markReach("non-member-cursor-access");
      }

      await state.service.updateCursor(
        state.principals[step.caller],
        streamIdFor(state, step.target, step.idx),
        step.seq,
        step.seq,
      );

      return;
    }

    case "getCursor": {
      await state.service.getCursor(
        state.principals[step.caller],
        streamIdFor(state, step.target, step.idx),
      );

      return;
    }

    case "readPermissionRequests": {
      await executeReadPermissionRequests(state, step.caller);
    }
  }
};

const corruptPrivacyOutcomes = (trace: readonly Observation[]): Observation[] =>
  trace.map((obs) => {
    if (obs.checkpoint !== "outcomes") {
      return obs;
    }

    const parsed = Schema.decodeUnknownResult(Schema.Array(ObservedStepSchema))(obs.value);

    if (Result.isFailure(parsed)) {
      return obs;
    }

    const updated = parsed.success.map((row, idx) =>
      idx === 1 ? { step: row.step, kind: row.kind, outcome: "ok" as const } : row,
    );

    return { ...obs, value: updated };
  });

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

      const principals: PrincipalMap = {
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

      const memberReqId = await service.createPermissionRequest(
        principals.aMember,
        "message:append",
        "channel",
        "private-ref",
        { secretPreview: "confidential payload" },
      );

      const state: PrivacyDriverState = {
        service,
        principals,
        aMemberId,
        aOutsiderId,
        memberReqId,
        channelIds: [],
        parentMessageByChannel: new Map<string, string>(),
        threadIds: [],
        msgCounter: 0,
        markReach: (name) => {
          observe("reach", name);
        },
      };

      const observed: ObservedStep[] = [];

      for (let i = 0; i < plan.steps.length; i += 1) {
        const step = plan.steps.at(i);

        if (step === undefined) {
          continue;
        }

        let outcome: StepOutcome = "ok";

        try {
          await executePrivacyStep(state, step, i);
        } catch (error) {
          if (error instanceof PermissionError) {
            outcome = "denied";
          } else if (error instanceof NotFoundError) {
            outcome = "not_found";
          } else if (error instanceof ValidationError) {
            outcome = "validation";
          } else {
            throw error;
          }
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
      corrupt: corruptPrivacyOutcomes,
    },
  ],
});
