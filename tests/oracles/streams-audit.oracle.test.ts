import fc from "fast-check";
import { differs, oracleProperty, pass } from "@tanstack/oracles";
import { createServiceHarness } from "../helpers/harness.js";
import { createApp } from "../../src/http.js";
import { applyPluginSchemas, applyPluginsToApp } from "../../src/plugins.js";
import { defaultServerConfig } from "../../src/config.js";
import { webhookPlugin } from "../../src/plugins/webhooks.js";
import { durableStreamsPlugin } from "../../src/plugins/durable-streams.js";
import type { Principal } from "../../src/types.js";

type IntegrityScenario = {
  messageCount: number;
  redactIndex: number | null;
  tamperPrevHash: boolean;
  reRegisterDisabledCommand: boolean;
  deleteChannelCleanup: boolean;
  deleteOrgWithPluginRows: boolean;
};

const scenarioArb: fc.Arbitrary<IntegrityScenario> = fc.record({
  messageCount: fc.integer({ min: 1, max: 5 }),
  redactIndex: fc.option(fc.integer({ min: 0, max: 4 }), { nil: null }),
  tamperPrevHash: fc.boolean(),
  reRegisterDisabledCommand: fc.boolean(),
  deleteChannelCleanup: fc.boolean(),
  deleteOrgWithPluginRows: fc.boolean(),
});

type IntegrityObservation = {
  streamSeqs: ReadonlyArray<number>;
  redactedSlotPreserved: boolean;
  auditValidBeforeTamper: boolean;
  auditValidAfterTamper: boolean;
  reRegisterCommandSucceeded: boolean;
  orphanedChannelRows: number;
  deleteOrgSucceeded: boolean;
};

oracleProperty({
  id: "ml-streams-audit-integrity",
  law: {
    statement:
      "Stream sequences are gap-free starting at 1; redaction preserves sequence slots and clears parts; audit verification detects prevHash tampering; disabled channel-scoped commands can be re-registered; deleteChannel removes cursors/grants/permission_requests/artifacts; and deleteOrg succeeds cleanly even when plugin tables reference the org.",
    authority: "docs/spec/events.md, docs/spec/concepts.md",
    limits: "In-process PGlite driver with webhooks and durable-streams plugins registered.",
  },
  owns: ["src/service.ts"],
  histories: {
    arbitrary: scenarioArb,
    runs: 10,
    fixedSeeds: [7, 2026],
    states: [
      "tampered-prev-hash",
      "reregister-disabled-command",
      "delete-channel-cleanup",
      "delete-org-with-plugins",
    ],
    constructed: [
      {
        name: "all integrity invariants exercised together",
        enters: [
          "tampered-prev-hash",
          "reregister-disabled-command",
          "delete-channel-cleanup",
          "delete-org-with-plugins",
        ],
        build: () => ({
          messageCount: 3,
          redactIndex: 1,
          tamperPrevHash: true,
          reRegisterDisabledCommand: true,
          deleteChannelCleanup: true,
          deleteOrgWithPluginRows: true,
        }),
      },
    ],
    bases: 1,
  },
  model: (plan): IntegrityObservation => ({
    streamSeqs: Array.from({ length: plan.messageCount }, (_, idx) => idx + 1),
    redactedSlotPreserved: true,
    auditValidBeforeTamper: true,
    auditValidAfterTamper: !plan.tamperPrevHash,
    reRegisterCommandSucceeded: true,
    orphanedChannelRows: 0,
    deleteOrgSucceeded: true,
  }),
  driver: async (plan, observe) => {
    const { db, bus, service, close } = await createServiceHarness();
    const plugins = [
      webhookPlugin({ allowPrivateNetworks: true }),
      durableStreamsPlugin(),
    ];
    const app = createApp(service);
    await applyPluginSchemas(db, plugins);
    const disposePlugins = await applyPluginsToApp(
      { app, db, service, bus, logger: () => {}, env: {}, config: defaultServerConfig({}) },
      plugins,
    );
    try {
      const orgId = await service.createOrg("IntegrityOrg");
      const actorId = await service.createActor(orgId, "human", "admin");
      const admin: Principal = {
        actorId,
        orgId,
        scopes: [
          "channel:create",
          "channel:admin",
          "message:append",
          "grant:create",
          "audit:read",
          "org:admin",
          "webhook:subscribe",
          "webhook:read",
        ],
        provider: "oracle",
      };

      const channelId = await service.createChannel(admin, "main", "public");
      const messageIds: string[] = [];
      for (let i = 0; i < plan.messageCount; i += 1) {
        const res = await service.appendMessage(admin, {
          streamId: channelId,
          streamType: "channel",
          parts: [{ type: "text", payload: { text: `msg-${i}` } }],
          idempotencyKey: `int-${i}`,
        });
        messageIds.push(res.messageId);
      }

      let redactedSlotPreserved = true;
      if (plan.redactIndex !== null && plan.redactIndex < messageIds.length) {
        const targetId = messageIds[plan.redactIndex]!;
        await service.redactMessage(admin, targetId, "oracle redact");
        const listed = await service.listMessages(admin, channelId, { streamType: "channel" });
        const row = listed.find((m) => m.id === targetId);
        redactedSlotPreserved = Boolean(
          row && row.redacted && row.parts.length === 0 && row.streamSeq === plan.redactIndex + 1,
        );
      }

      const listed = await service.listMessages(admin, channelId, { streamType: "channel" });
      const streamSeqs = listed.map((m) => m.streamSeq);

      const auditValidBeforeTamper = (await service.verifyAuditChain(orgId)).valid;

      let reRegisterCommandSucceeded = true;
      if (plan.reRegisterDisabledCommand) {
        observe("reach", "reregister-disabled-command");
        const firstReg = await service.registerCommand(admin, {
          name: "ship",
          description: "ship v1",
          channelId,
        });
        await service.resolvePermissionRequest(admin, firstReg.requestId, true);
        await service.deleteCommand(admin, firstReg.commandId);
        try {
          await service.registerCommand(admin, {
            name: "ship",
            description: "ship v2",
            channelId,
          });
        } catch {
          reRegisterCommandSucceeded = false;
        }
      }

      let orphanedChannelRows = 0;
      if (plan.deleteChannelCleanup) {
        observe("reach", "delete-channel-cleanup");
        const tempCh = await service.createChannel(admin, "ephemeral", "public");
        await service.updateCursor(admin, tempCh, 1, 1);
        await service.createGrant(admin, actorId, "channel", tempCh, "message:append");
        await service.createPermissionRequest(admin, "message:append", "channel", tempCh);
        await service.registerArtifact(admin, {
          streamId: tempCh,
          streamType: "channel",
          filename: "note.txt",
          contentType: "text/plain",
          content: Buffer.from("hello"),
        });
        await service.deleteChannel(admin, tempCh);
        const cur = await service.db.query<{ cnt: string }>(
          "SELECT COUNT(*)::text AS cnt FROM cursors WHERE stream_id=?",
          [tempCh],
        );
        const grants = await service.db.query<{ cnt: string }>(
          "SELECT COUNT(*)::text AS cnt FROM grants WHERE resource_type='channel' AND resource_id=?",
          [tempCh],
        );
        const reqs = await service.db.query<{ cnt: string }>(
          "SELECT COUNT(*)::text AS cnt FROM permission_requests WHERE resource_type='channel' AND resource_id=?",
          [tempCh],
        );
        const arts = await service.db.query<{ cnt: string }>(
          "SELECT COUNT(*)::text AS cnt FROM artifacts WHERE stream_id=?",
          [tempCh],
        );
        orphanedChannelRows =
          Number(cur.rows[0]?.cnt ?? 0) +
          Number(grants.rows[0]?.cnt ?? 0) +
          Number(reqs.rows[0]?.cnt ?? 0) +
          Number(arts.rows[0]?.cnt ?? 0);
      }

      let auditValidAfterTamper = auditValidBeforeTamper;
      if (plan.tamperPrevHash) {
        observe("reach", "tampered-prev-hash");
        // Tamper only prev_hash of the second audit row while keeping its event_hash column intact.
        const rows = await service.db.query<{ id: string }>(
          "SELECT id FROM audit_events WHERE org_id=? ORDER BY audit_seq ASC LIMIT 2",
          [orgId],
        );
        if (rows.rows[1]) {
          await service.db.query("UPDATE audit_events SET prev_hash='tampered-link' WHERE id=?", [rows.rows[1].id]);
        }
        auditValidAfterTamper = (await service.verifyAuditChain(orgId)).valid;
      }

      let deleteOrgSucceeded = true;
      if (plan.deleteOrgWithPluginRows) {
        observe("reach", "delete-org-with-plugins");
        await app.fetch(
          new Request("http://localhost/v1/webhooks/subscriptions", {
            method: "POST",
            headers: {
              "content-type": "application/json",
              "x-principal": JSON.stringify(admin),
            },
            body: JSON.stringify({
              endpoint: "http://127.0.0.1:9/hook",
              eventTypes: ["message.appended"],
            }),
          }),
        );
        await app.fetch(
          new Request("http://localhost/v1/durable-streams", {
            method: "POST",
            headers: {
              "content-type": "application/json",
              "x-principal": JSON.stringify(admin),
            },
            body: JSON.stringify({ streamId: channelId, streamType: "channel" }),
          }),
        );
        try {
          await service.deleteOrg(admin, orgId);
        } catch {
          deleteOrgSucceeded = false;
        }
      }

      observe("integrity", {
        streamSeqs,
        redactedSlotPreserved,
        auditValidBeforeTamper,
        auditValidAfterTamper,
        reRegisterCommandSucceeded,
        orphanedChannelRows,
        deleteOrgSucceeded,
      });
    } finally {
      await disposePlugins();
      await close();
    }
  },
  check: (_plan, observations, expected) => {
    const actual = observations.find((o) => o.checkpoint === "integrity")?.value;
    return differs("integrity", "ml-streams-audit-integrity", actual, expected) ?? pass;
  },
  calibrations: [
    {
      name: "rejects undetected prevHash tampering",
      law: "ml-streams-audit-integrity",
      history: { constructed: "all integrity invariants exercised together" },
      corrupt: (trace) =>
        trace.map((obs) =>
          obs.checkpoint === "integrity"
            ? { ...obs, value: { ...(obs.value as IntegrityObservation), auditValidAfterTamper: true } }
            : obs,
        ),
    },
  ],
});
