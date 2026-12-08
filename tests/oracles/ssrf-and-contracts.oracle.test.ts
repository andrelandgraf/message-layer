import { setTimeout as delay } from "node:timers/promises";
import { constant, constantFrom, integer, oneof, record, tuple } from "fast-check";
import type { Arbitrary } from "fast-check";
import { differs, oracleProperty, pass } from "@tanstack/oracles";
import type { Observation } from "@tanstack/oracles";
import { Result, Schema } from "effect";
import {
  assertWebhookEndpointSafe,
  BlockedEndpointError,
  classifyBlockedIp,
} from "../../src/plugins/webhook-ssrf-guard.js";
import { createServiceHarness } from "../helpers/harness.js";
import {
  applyPluginSchemas,
  applyPluginsToApp,
  createApp,
  defaultServerConfig,
} from "../../src/index.js";
import type { Principal } from "../../src/index.js";
import { memoryPlugin } from "../../src/plugins/memory.js";
import { searchPlugin } from "../../src/plugins/search.js";
import { MessageLayerClient } from "../../src/sdk/index.js";

type Ipv4Octets = readonly [number, number, number, number];

type Ipv4Range = readonly [start: number, end: number];

const toIpv4Number = (octets: Ipv4Octets): number =>
  octets[0] * 16_777_216 + octets[1] * 65_536 + octets[2] * 256 + octets[3];

// Independent IANA Special-Purpose IPv4 ranges as inclusive 32-bit integer intervals.
const BLOCKED_IPV4_RANGES: readonly Ipv4Range[] = [
  [toIpv4Number([0, 0, 0, 0]), toIpv4Number([0, 255, 255, 255])],
  [toIpv4Number([10, 0, 0, 0]), toIpv4Number([10, 255, 255, 255])],
  [toIpv4Number([100, 64, 0, 0]), toIpv4Number([100, 127, 255, 255])],
  [toIpv4Number([127, 0, 0, 0]), toIpv4Number([127, 255, 255, 255])],
  [toIpv4Number([169, 254, 0, 0]), toIpv4Number([169, 254, 255, 255])],
  [toIpv4Number([172, 16, 0, 0]), toIpv4Number([172, 31, 255, 255])],
  [toIpv4Number([192, 0, 0, 0]), toIpv4Number([192, 0, 0, 255])],
  [toIpv4Number([192, 0, 2, 0]), toIpv4Number([192, 0, 2, 255])],
  [toIpv4Number([192, 168, 0, 0]), toIpv4Number([192, 168, 255, 255])],
  [toIpv4Number([198, 18, 0, 0]), toIpv4Number([198, 19, 255, 255])],
  [toIpv4Number([198, 51, 100, 0]), toIpv4Number([198, 51, 100, 255])],
  [toIpv4Number([203, 0, 113, 0]), toIpv4Number([203, 0, 113, 255])],
  [toIpv4Number([224, 0, 0, 0]), toIpv4Number([255, 255, 255, 255])],
];

const isBlockedIpv4Octets = (octets: Ipv4Octets): boolean => {
  const n = toIpv4Number(octets);

  return BLOCKED_IPV4_RANGES.some(([start, end]) => n >= start && n <= end);
};

type IpProbe =
  | { kind: "v4"; octets: Ipv4Octets }
  | { kind: "v4MappedUrl"; octets: Ipv4Octets }
  | { kind: "v6ExpandedLoopback" }
  | { kind: "v6ExpandedUnspecified" }
  | { kind: "v6To4"; octets: Ipv4Octets }
  | { kind: "nat64"; octets: Ipv4Octets }
  | { kind: "teredo" }
  | { kind: "publicV6" };

const octetArb = oneof(
  constantFrom(0, 1, 8, 10, 64, 100, 127, 169, 172, 192, 198, 203, 224, 240, 254, 255),
  integer({ min: 0, max: 255 }),
);

const octetsArb: Arbitrary<Ipv4Octets> = tuple(octetArb, octetArb, octetArb, octetArb);

const ipProbeArb: Arbitrary<IpProbe> = oneof(
  record({ kind: constant("v4" as const), octets: octetsArb }),
  record({ kind: constant("v4MappedUrl" as const), octets: octetsArb }),
  record({ kind: constant("v6ExpandedLoopback" as const) }),
  record({ kind: constant("v6ExpandedUnspecified" as const) }),
  record({ kind: constant("v6To4" as const), octets: octetsArb }),
  record({ kind: constant("nat64" as const), octets: octetsArb }),
  record({ kind: constant("teredo" as const) }),
  record({ kind: constant("publicV6" as const) }),
);

const probeModelBlocked = (probe: IpProbe): boolean => {
  switch (probe.kind) {
    case "v4":
    case "v4MappedUrl":
    case "v6To4":
    case "nat64": {
      return isBlockedIpv4Octets(probe.octets);
    }

    case "v6ExpandedLoopback":
    case "v6ExpandedUnspecified":
    case "teredo": {
      return true;
    }

    case "publicV6": {
      return false;
    }
  }
};

const probeToUrl = (probe: IpProbe): string => {
  switch (probe.kind) {
    case "v4": {
      return `http://${probe.octets.join(".")}/hook`;
    }

    case "v4MappedUrl": {
      return `http://[::ffff:${probe.octets.join(".")}]/hook`;
    }

    case "v6ExpandedLoopback": {
      return "http://[0:0:0:0:0:0:0:1]/hook";
    }

    case "v6ExpandedUnspecified": {
      return "http://[0:0:0:0:0:0:0:0]/hook";
    }

    case "v6To4": {
      const [a, b, c, d] = probe.octets;
      const hi = (a * 256 + b).toString(16);
      const lo = (c * 256 + d).toString(16);

      return `http://[2002:${hi}:${lo}::1]/hook`;
    }

    case "nat64": {
      return `http://[64:ff9b::${probe.octets.join(".")}]/hook`;
    }

    case "teredo": {
      return "http://[2001:0:4136:e378:8000:63bf:3fff:fdd2]/hook";
    }

    case "publicV6": {
      return "http://[2606:4700:4700::1111]/hook";
    }
  }
};

const recordProbeReach = (plan: IpProbe, markReach: (state: string) => void): void => {
  if (plan.kind === "v4MappedUrl" && plan.octets[0] === 169 && plan.octets[1] === 254) {
    markReach("v4-mapped-metadata-url");
  }

  if (plan.kind === "v6ExpandedLoopback") {
    markReach("expanded-v6-loopback");
  }

  if (plan.kind === "v6To4" && plan.octets[0] === 127) {
    markReach("v6to4-loopback");
  }

  if (plan.kind === "nat64" && plan.octets[0] === 169) {
    markReach("nat64-metadata");
  }

  if (plan.kind === "teredo") {
    markReach("teredo");
  }

  if (plan.kind === "publicV6") {
    markReach("public-v6");
  }
};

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
    states: [
      "v4-mapped-metadata-url",
      "expanded-v6-loopback",
      "v6to4-loopback",
      "nat64-metadata",
      "teredo",
      "public-v6",
    ],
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
    recordProbeReach(plan, (state) => {
      observe("reach", state);
    });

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

    const parsed = new URL(url);

    const host =
      parsed.hostname.startsWith("[") && parsed.hostname.endsWith("]")
        ? parsed.hostname.slice(1, -1)
        : parsed.hostname;

    const directBlocked = classifyBlockedIp(host) !== null;
    observe("blocked", { endpointBlocked: blocked, directBlocked });
  },
  check: (_plan, observations, expected) => {
    const actual = observations.find((o) => o.checkpoint === "blocked")?.value;

    return (
      differs("blocked", "ml-ssrf-ip-classification", actual, {
        endpointBlocked: expected,
        directBlocked: expected,
      }) ?? pass
    );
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

const ContractObservationSchema = Schema.Struct({
  sdkCursorRoundTripSeq: Schema.NullOr(Schema.Finite),
  invalidBase64Status: Schema.Finite,
  memoryStreamFilterLeakedOtherStream: Schema.Boolean,
  searchStreamFilterLeakedActor: Schema.Boolean,
});

const MemoryListSchema = Schema.Struct({
  units: Schema.Array(Schema.Struct({ id: Schema.String })),
});

const MemorySearchSchema = Schema.Struct({
  hits: Schema.Array(Schema.Struct({ unit: Schema.Struct({ sourceStreamId: Schema.String }) })),
});

const SearchResponseSchema = Schema.Struct({
  hits: Schema.Array(Schema.Struct({ entityType: Schema.String })),
});

const noopLogger = (): void => undefined;

const corruptContractsTrace = (trace: readonly Observation[]): Observation[] =>
  trace.map((obs) => {
    if (obs.checkpoint !== "contracts") {
      return obs;
    }

    const parsed = Schema.decodeUnknownResult(ContractObservationSchema)(obs.value);

    if (Result.isFailure(parsed)) {
      return obs;
    }

    return {
      ...obs,
      value: { ...parsed.success, invalidBase64Status: 200 },
    };
  });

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
      { app, db, service, bus, logger: noopLogger, env: {}, config: defaultServerConfig({}) },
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

      const sdk = new MessageLayerClient({
        baseUrl: "http://localhost",
        principal: admin,
        fetch: async (input, init) => {
          const req = input instanceof Request ? input : new Request(String(input), init);

          return app.fetch(req);
        },
      });

      await sdk.updateCursor(ch1, plan.cursorSeq);
      const cur = await sdk.getCursor(ch1);
      const sdkCursorRoundTripSeq = cur?.lastSeenSeq ?? null;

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

      await service.appendMessage(admin, {
        streamId: ch2,
        streamType: "channel",
        parts: [{ type: "text", payload: { text: "Decision: zephyr-token lives only in ch2" } }],
        idempotencyKey: "mem-ch2",
      });

      let firstUnitId: string | undefined = undefined;

      for (let attempt = 0; attempt < 40; attempt += 1) {
        const res = await app.fetch(
          new Request(`http://localhost/v1/memory?streamId=${ch2}`, {
            headers: { "x-principal": JSON.stringify(admin) },
          }),
        );

        const parsed = Schema.decodeUnknownSync(MemoryListSchema)(await res.json());
        const candidate = parsed.units.at(0)?.id;

        if (candidate !== undefined) {
          firstUnitId = candidate;
          break;
        }

        await delay(15);
      }

      if (firstUnitId === undefined) {
        throw new Error("memory plugin never indexed ch2 message");
      }

      const promoteRes = await app.fetch(
        new Request(`http://localhost/v1/memory/${firstUnitId}/promote`, {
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

      const memSearch = Schema.decodeUnknownSync(MemorySearchSchema)(await memSearchRes.json());

      const memoryStreamFilterLeakedOtherStream = memSearch.hits.some(
        (hit) => hit.unit.sourceStreamId !== ch1,
      );

      const unfilteredSearchRes = await app.fetch(
        new Request("http://localhost/v1/search?q=searchable-alice", {
          headers: { "x-principal": JSON.stringify(admin) },
        }),
      );

      const unfilteredSearch = Schema.decodeUnknownSync(SearchResponseSchema)(await unfilteredSearchRes.json());

      if (!unfilteredSearch.hits.some((hit) => hit.entityType === "actor")) {
        throw new Error("unfiltered search did not index actor searchable-alice");
      }

      const searchRes = await app.fetch(
        new Request(`http://localhost/v1/search?q=searchable-alice&streamId=${ch1}`, {
          headers: { "x-principal": JSON.stringify(admin) },
        }),
      );

      const filteredSearch = Schema.decodeUnknownSync(SearchResponseSchema)(await searchRes.json());

      const searchStreamFilterLeakedActor = filteredSearch.hits.some(
        (hit) => hit.entityType === "actor",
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
      corrupt: corruptContractsTrace,
    },
  ],
});
