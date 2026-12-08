import fc from "fast-check";
import { differs, oracleProperty, pass } from "@tanstack/oracles";
import { assertWebhookEndpointSafe, BlockedEndpointError, classifyBlockedIp } from "../../src/plugins/webhook-ssrf-guard.js";
import { createServiceHarness } from "../helpers/harness.js";
import { createApp } from "../../src/http.js";
import { applyPluginSchemas, applyPluginsToApp } from "../../src/plugins.js";
import { defaultServerConfig } from "../../src/config.js";
import { memoryPlugin } from "../../src/plugins/memory.js";
import { searchPlugin } from "../../src/plugins/search.js";
import { MessageLayerClient } from "../../src/sdk/index.js";
import type { Principal } from "../../src/types.js";

// Independent 32-bit IPv4 / 128-bit IPv6 IANA special-purpose reference model.
function ipv4ToInt(a: number, b: number, c: number, d: number): number {
  return (((a << 24) | (b << 16) | (c << 8) | d) >>> 0);
}

function isBlockedIpv4Int(n: number): boolean {
  const a = (n >>> 24) & 0xff;
  const b = (n >>> 16) & 0xff;
  const c = (n >>> 8) & 0xff;
  if (a === 0) return true; // 0.0.0.0/8
  if (a === 10) return true; // 10.0.0.0/8
  if (a === 100 && b >= 64 && b <= 127) return true; // 100.64.0.0/10
  if (a === 127) return true; // 127.0.0.0/8
  if (a === 169 && b === 254) return true; // 169.254.0.0/16
  if (a === 172 && b >= 16 && b <= 31) return true; // 172.16.0.0/12
  if (a === 192 && b === 0 && c === 0) return true; // 192.0.0.0/24
  if (a === 192 && b === 0 && c === 2) return true; // 192.0.2.0/24
  if (a === 192 && b === 168) return true; // 192.168.0.0/16
  if (a === 198 && (b === 18 || b === 19)) return true; // 198.18.0.0/15
  if (a === 198 && b === 51 && c === 100) return true; // 198.51.100.0/24
  if (a === 203 && b === 0 && c === 113) return true; // 203.0.113.0/24
  if (a >= 224) return true; // multicast + reserved + broadcast
  return false;
}

type IpProbe =
  | { kind: "v4"; octets: [number, number, number, number] }
  | { kind: "v4MappedUrl"; octets: [number, number, number, number] }
  | { kind: "v6ExpandedLoopback" }
  | { kind: "v6ExpandedUnspecified" }
  | { kind: "v6To4"; octets: [number, number, number, number] }
  | { kind: "nat64"; octets: [number, number, number, number] }
  | { kind: "teredo" }
  | { kind: "publicV6" };

const octetArb = fc.oneof(
  fc.constantFrom(0, 1, 8, 10, 64, 100, 127, 169, 172, 192, 198, 203, 224, 240, 254, 255),
  fc.integer({ min: 0, max: 255 }),
);

const octetsArb = fc.tuple(octetArb, octetArb, octetArb, octetArb);

const ipProbeArb: fc.Arbitrary<IpProbe> = fc.oneof(
  fc.record({ kind: fc.constant("v4" as const), octets: octetsArb }),
  fc.record({ kind: fc.constant("v4MappedUrl" as const), octets: octetsArb }),
  fc.record({ kind: fc.constant("v6ExpandedLoopback" as const) }),
  fc.record({ kind: fc.constant("v6ExpandedUnspecified" as const) }),
  fc.record({ kind: fc.constant("v6To4" as const), octets: octetsArb }),
  fc.record({ kind: fc.constant("nat64" as const), octets: octetsArb }),
  fc.record({ kind: fc.constant("teredo" as const) }),
  fc.record({ kind: fc.constant("publicV6" as const) }),
);

function probeModelBlocked(probe: IpProbe): boolean {
  switch (probe.kind) {
    case "v4":
    case "v4MappedUrl":
    case "v6To4":
    case "nat64": {
      const [a, b, c, d] = probe.octets;
      return isBlockedIpv4Int(ipv4ToInt(a, b, c, d));
    }
    case "v6ExpandedLoopback":
    case "v6ExpandedUnspecified":
    case "teredo":
      return true;
    case "publicV6":
      return false;
  }
}

function probeToUrl(probe: IpProbe): string {
  switch (probe.kind) {
    case "v4":
      return `http://${probe.octets.join(".")}/hook`;
    case "v4MappedUrl":
      return `http://[::ffff:${probe.octets.join(".")}]/hook`;
    case "v6ExpandedLoopback":
      return "http://[0:0:0:0:0:0:0:1]/hook";
    case "v6ExpandedUnspecified":
      return "http://[0:0:0:0:0:0:0:0]/hook";
    case "v6To4": {
      const [a, b, c, d] = probe.octets;
      const hi = ((a << 8) | b).toString(16);
      const lo = ((c << 8) | d).toString(16);
      return `http://[2002:${hi}:${lo}::1]/hook`;
    }
    case "nat64":
      return `http://[64:ff9b::${probe.octets.join(".")}]/hook`;
    case "teredo":
      return "http://[2001:0:4136:e378:8000:63bf:3fff:fdd2]/hook";
    case "publicV6":
      return "http://[2606:4700:4700::1111]/hook";
  }
}

oracleProperty({
  id: "ml-ssrf-ip-classification",
  law: {
    statement:
      "For every IPv4 and IPv6 endpoint representation (including WHATWG URL hex-normalized IPv4-mapped IPv6, expanded loopback/unspecified, 6to4, NAT64, and Teredo), assertWebhookEndpointSafe and classifyBlockedIp block every non-globally-routable address and allow globally routable addresses.",
    authority: "src/plugins/webhook-ssrf-guard.ts, IANA Special-Purpose IPv4/IPv6 Address Registries",
    limits: "Covers IP literal classification and WHATWG URL normalization without live network calls.",
  },
  owns: ["src/plugins/webhook-ssrf-guard.ts"],
  histories: {
    arbitrary: ipProbeArb,
    runs: 80,
    fixedSeeds: [101, 2026],
    states: ["v4-mapped-metadata-url", "expanded-v6-loopback", "v6to4-loopback", "nat64-metadata", "teredo", "public-v6"],
    constructed: [
      {
        name: "IPv4-mapped cloud metadata URL normalized to hex by WHATWG URL",
        enters: ["v4-mapped-metadata-url"],
        build: () => ({ kind: "v4MappedUrl", octets: [169, 254, 169, 254] }),
      },
      {
        name: "expanded IPv6 loopback",
        enters: ["expanded-v6-loopback"],
        build: () => ({ kind: "v6ExpandedLoopback" }),
      },
      {
        name: "6to4 embedding 127.0.0.1",
        enters: ["v6to4-loopback"],
        build: () => ({ kind: "v6To4", octets: [127, 0, 0, 1] }),
      },
      {
        name: "NAT64 embedding 169.254.169.254",
        enters: ["nat64-metadata"],
        build: () => ({ kind: "nat64", octets: [169, 254, 169, 254] }),
      },
      {
        name: "Teredo prefix",
        enters: ["teredo"],
        build: () => ({ kind: "teredo" }),
      },
      {
        name: "public IPv6 allowed",
        enters: ["public-v6"],
        build: () => ({ kind: "publicV6" }),
      },
    ],
    bases: 1,
  },
  model: (plan) => probeModelBlocked(plan),
  driver: async (plan, observe) => {
    if (plan.kind === "v4MappedUrl" && plan.octets[0] === 169 && plan.octets[1] === 254) {
      observe("reach", "v4-mapped-metadata-url");
    }
    if (plan.kind === "v6ExpandedLoopback") observe("reach", "expanded-v6-loopback");
    if (plan.kind === "v6To4" && plan.octets[0] === 127) observe("reach", "v6to4-loopback");
    if (plan.kind === "nat64" && plan.octets[0] === 169) observe("reach", "nat64-metadata");
    if (plan.kind === "teredo") observe("reach", "teredo");
    if (plan.kind === "publicV6") observe("reach", "public-v6");

    const url = probeToUrl(plan);
    let blocked = false;
    try {
      await assertWebhookEndpointSafe(url);
    } catch (error) {
      if (!(error instanceof BlockedEndpointError)) {
        throw error;
      }
      blocked = true;
    }
    // Also verify classifyBlockedIp directly on the URL hostname (stripped of brackets).
    const parsed = new URL(url);
    const host = parsed.hostname.startsWith("[") && parsed.hostname.endsWith("]")
      ? parsed.hostname.slice(1, -1)
      : parsed.hostname;
    const directBlocked = classifyBlockedIp(host) !== null;
    observe("blocked", { endpointBlocked: blocked, directBlocked });
  },
  check: (_plan, observations, expected) => {
    const actual = observations.find((o) => o.checkpoint === "blocked")?.value;
    return differs("blocked", "ml-ssrf-ip-classification", actual, {
      endpointBlocked: expected,
      directBlocked: expected,
    }) ?? pass;
  },
  calibrations: [
    {
      name: "rejects bypassed IPv4-mapped metadata URL",
      law: "ml-ssrf-ip-classification",
      history: { constructed: "IPv4-mapped cloud metadata URL normalized to hex by WHATWG URL" },
      corrupt: (trace) =>
        trace.map((obs) =>
          obs.checkpoint === "blocked"
            ? { ...obs, value: { endpointBlocked: false, directBlocked: false } }
            : obs,
        ),
    },
  ],
});

type ContractObservation = {
  sdkCursorRoundTripSeq: number | null;
  invalidBase64Status: number;
  memoryStreamFilterLeakedOtherStream: boolean;
  searchStreamFilterLeakedActor: boolean;
};

oracleProperty({
  id: "ml-http-sdk-contracts",
  law: {
    statement:
      "SDK updateCursor matches HTTP /v1/cursors; HTTP /v1/artifacts rejects invalid base64 with 400; /v1/memory/search?streamId=X only returns units from stream X; and /v1/search?streamId=X only returns entities belonging to stream X.",
    authority: "docs/spec/errors.md, src/http.ts, src/sdk/index.ts, src/plugins/memory.ts, src/plugins/search.ts",
    limits: "In-process HTTP app + SDK client using custom fetch bridge against PGlite.",
  },
  owns: ["src/http.ts", "src/sdk/index.ts", "src/plugins/memory.ts", "src/plugins/search.ts"],
  histories: {
    enumerated: [{ cursorSeq: 3, invalidB64: "%%%not-base64%%%" }],
    states: ["contract-parity"],
  },
  model: (plan): ContractObservation => ({
    sdkCursorRoundTripSeq: plan.cursorSeq,
    invalidBase64Status: 400,
    memoryStreamFilterLeakedOtherStream: false,
    searchStreamFilterLeakedActor: false,
  }),
  driver: async (plan, observe) => {
    observe("reach", "contract-parity");
    const { db, bus, service, close } = await createServiceHarness();
    const plugins = [memoryPlugin(), searchPlugin()];
    const app = createApp(service);
    await applyPluginSchemas(db, plugins);
    const disposePlugins = await applyPluginsToApp(
      { app, db, service, bus, logger: () => {}, env: {}, config: defaultServerConfig({}) },
      plugins,
    );
    try {
      const orgId = await service.createOrg("ContractOrg");
      const actorId = await service.createActor(orgId, "human", "searchable-alice");
      const admin: Principal = {
        actorId,
        orgId,
        scopes: [
          "channel:create",
          "channel:admin",
          "message:append",
          "grant:create",
          "memory:promote",
        ],
        provider: "oracle",
      };
      const ch1 = await service.createChannel(admin, "ch1", "public");
      const ch2 = await service.createChannel(admin, "ch2", "public");

      // 1. SDK updateCursor -> getCursor round-trip via real HTTP app.
      const sdk = new MessageLayerClient({
        baseUrl: "http://localhost",
        principal: admin,
        fetch: (input, init) => {
          const req = input instanceof Request ? input : new Request(String(input), init);
          return Promise.resolve(app.fetch(req));
        },
      });
      await sdk.updateCursor(ch1, plan.cursorSeq);
      const cur = await sdk.getCursor(ch1);
      const sdkCursorRoundTripSeq = cur?.lastSeenSeq ?? null;

      // 2. Invalid base64 to /v1/artifacts must be 400.
      const badArtifactRes = await app.fetch(
        new Request("http://localhost/v1/artifacts", {
          method: "POST",
          headers: {
            "content-type": "application/json",
            "x-principal": JSON.stringify(admin),
          },
          body: JSON.stringify({
            streamId: ch1,
            streamType: "channel",
            filename: "bad.bin",
            contentType: "application/octet-stream",
            contentBase64: plan.invalidB64,
          }),
        }),
      );

      // 3. Memory search with streamId=ch1 must not return promoted memory from ch2.
      await service.appendMessage(admin, {
        streamId: ch2,
        streamType: "channel",
        parts: [{ type: "text", payload: { text: "Decision: zephyr-token lives only in ch2" } }],
        idempotencyKey: "mem-ch2",
      });
      let ch2Units: Array<{ id: string }> = [];
      for (let attempt = 0; attempt < 40; attempt += 1) {
        const res = await app.fetch(
          new Request(`http://localhost/v1/memory?streamId=${ch2}`, {
            headers: { "x-principal": JSON.stringify(admin) },
          }),
        );
        const json = (await res.json()) as { units: Array<{ id: string }> };
        if (json.units.length > 0) {
          ch2Units = json.units;
          break;
        }
        await new Promise((r) => setTimeout(r, 15));
      }
      if (!ch2Units[0]) {
        throw new Error("memory plugin never indexed ch2 message");
      }
      const promoteRes = await app.fetch(
        new Request(`http://localhost/v1/memory/${ch2Units[0].id}/promote`, {
          method: "POST",
          headers: { "x-principal": JSON.stringify(admin) },
        }),
      );
      if (!promoteRes.ok) {
        throw new Error(`memory promote failed with ${promoteRes.status}`);
      }
      const memSearchRes = await app.fetch(
        new Request(`http://localhost/v1/memory/search?q=zephyr-token&streamId=${ch1}`, {
          headers: { "x-principal": JSON.stringify(admin) },
        }),
      );
      const memSearchJson = (await memSearchRes.json()) as {
        hits: Array<{ unit: { sourceStreamId: string } }>;
      };
      const memoryStreamFilterLeakedOtherStream = memSearchJson.hits.some(
        (h) => h.unit.sourceStreamId !== ch1,
      );

      // 4. Unfiltered search must find the actor, while streamId=ch1 must exclude it.
      const unfilteredSearchRes = await app.fetch(
        new Request("http://localhost/v1/search?q=searchable-alice", {
          headers: { "x-principal": JSON.stringify(admin) },
        }),
      );
      const unfilteredSearchJson = (await unfilteredSearchRes.json()) as {
        hits: Array<{ entityType: string }>;
      };
      if (!unfilteredSearchJson.hits.some((h) => h.entityType === "actor")) {
        throw new Error("unfiltered search did not index actor searchable-alice");
      }
      const searchRes = await app.fetch(
        new Request(`http://localhost/v1/search?q=searchable-alice&streamId=${ch1}`, {
          headers: { "x-principal": JSON.stringify(admin) },
        }),
      );
      const searchJson = (await searchRes.json()) as {
        hits: Array<{ entityType: string }>;
      };
      const searchStreamFilterLeakedActor = searchJson.hits.some(
        (h) => h.entityType === "actor",
      );

      observe("contracts", {
        sdkCursorRoundTripSeq,
        invalidBase64Status: badArtifactRes.status,
        memoryStreamFilterLeakedOtherStream,
        searchStreamFilterLeakedActor,
      });
    } finally {
      await disposePlugins();
      await close();
    }
  },
  check: (_plan, observations, expected) => {
    const actual = observations.find((o) => o.checkpoint === "contracts")?.value;
    return differs("contracts", "ml-http-sdk-contracts", actual, expected) ?? pass;
  },
  calibrations: [
    {
      name: "rejects bad base64 returning 200",
      law: "ml-http-sdk-contracts",
      history: { enumerated: 0 },
      corrupt: (trace) =>
        trace.map((obs) =>
          obs.checkpoint === "contracts"
            ? { ...obs, value: { ...(obs.value as ContractObservation), invalidBase64Status: 200 } }
            : obs,
        ),
    },
  ],
});
