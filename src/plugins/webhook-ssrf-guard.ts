import { Result } from "effect";
import type { LookupAddress } from "node:dns";
import { lookup as dnsLookup } from "node:dns/promises";
import { isIP, isIPv4, isIPv6 } from "node:net";

/**
 * SSRF guard for outbound webhook deliveries.
 *
 * The webhook plugin fetches user-configurable URLs on matching domain events
 * and stores `response_body` on each delivery. Without a guard, `webhook:subscribe`
 * would allow reading cloud-metadata (`169.254.169.254`), RFC1918, or loopback
 * services. This module checks URLs and IPs against the IANA special-purpose
 * IPv4/IPv6 registries by parsing IPv6 into eight 16-bit words so compressed,
 * expanded, WHATWG hex-normalized IPv4-mapped, IPv4-compatible, 6to4, NAT64,
 * and Teredo forms are classified deterministically.
 */

export type { LookupAddress } from "node:dns";

export type WebhookEndpointCheckOptions = {
  /** When true, disables the SSRF guard for in-cluster hooks. Default: false. */
  allowPrivateNetworks?: boolean;
  /** Test override for DNS resolution; production uses the system resolver. */
  lookup?: (hostname: string) => Promise<LookupAddress[]>;
};

export class BlockedEndpointError extends Error {
  public readonly code = "WEBHOOK_ENDPOINT_BLOCKED";
  public readonly reason: string;

  constructor(reason: string, message: string) {
    super(message);
    this.name = "BlockedEndpointError";
    this.reason = reason;
  }
}

const ALLOWED_PROTOCOLS = new Set(["http:", "https:"]);

/** Hostnames refused regardless of DNS (catches `/etc/hosts` or local DNS overrides). */
const BLOCKED_HOSTNAMES = new Set(["localhost", "ip6-localhost", "ip6-loopback"]);

type Ipv4Octets = readonly [number, number, number, number];

type Ipv6Words = readonly [number, number, number, number, number, number, number, number];

type Ipv4Rule = { reason: string; matches: (o: Ipv4Octets) => boolean };

const IPV4_RULES: readonly Ipv4Rule[] = [
  { reason: "unspecified", matches: ([a]) => a === 0 },
  { reason: "private-use", matches: ([a]) => a === 10 },
  { reason: "loopback", matches: ([a]) => a === 127 },
  { reason: "link-local", matches: ([a, b]) => a === 169 && b === 254 },
  { reason: "private-use", matches: ([a, b]) => a === 172 && b >= 16 && b <= 31 },
  { reason: "ietf-protocol", matches: ([a, b, c]) => a === 192 && b === 0 && c === 0 },
  { reason: "documentation", matches: ([a, b, c]) => a === 192 && b === 0 && c === 2 },
  { reason: "private-use", matches: ([a, b]) => a === 192 && b === 168 },
  { reason: "shared-address", matches: ([a, b]) => a === 100 && b >= 64 && b <= 127 },
  { reason: "benchmarking", matches: ([a, b]) => a === 198 && (b === 18 || b === 19) },
  { reason: "documentation", matches: ([a, b, c]) => a === 198 && b === 51 && c === 100 },
  { reason: "documentation", matches: ([a, b, c]) => a === 203 && b === 0 && c === 113 },
  { reason: "multicast", matches: ([a]) => a >= 224 && a <= 239 },
  { reason: "broadcast", matches: ([a, b, c, d]) => a === 255 && b === 255 && c === 255 && d === 255 },
  { reason: "reserved", matches: ([a]) => a >= 240 },
];

const parseValidIpv4 = (address: string): Ipv4Octets => {
  const parts = address.split(".").map(Number);

  return [parts[0], parts[1], parts[2], parts[3]];
};

const classifyIpv4Octets = (octets: Ipv4Octets): string | null =>
  IPV4_RULES.find((rule) => rule.matches(octets))?.reason ?? null;

const classifyEmbeddedIpv4 = (hi: number, lo: number): string | null =>
  classifyIpv4Octets([Math.floor(hi / 256), hi % 256, Math.floor(lo / 256), lo % 256]);

const parseHexGroups = (part: string): number[] =>
  part === "" ? [] : part.split(":").map((group) => Number.parseInt(group, 16));

const replaceTrailingIpv4 = (address: string): string => {
  const lastColon = address.lastIndexOf(":");

  if (lastColon === -1 || !address.slice(lastColon + 1).includes(".")) {
    return address;
  }

  const [a, b, c, d] = parseValidIpv4(address.slice(lastColon + 1));
  const hi = (a * 256 + b).toString(16);
  const lo = (c * 256 + d).toString(16);

  return `${address.slice(0, lastColon + 1)}${hi}:${lo}`;
};

const parseValidIpv6Words = (raw: string): Ipv6Words => {
  const zoneIdx = raw.indexOf("%");
  const stripped = (zoneIdx === -1 ? raw : raw.slice(0, zoneIdx)).toLowerCase();
  const expanded = replaceTrailingIpv4(stripped);
  const halves = expanded.split("::");
  const left = parseHexGroups(halves[0]);
  const right = halves.length === 2 ? parseHexGroups(halves[1]) : [];

  const words =
    halves.length === 1
      ? left
      : [...left, ...Array.from<number>({ length: 8 - (left.length + right.length) }).fill(0), ...right];

  return [words[0], words[1], words[2], words[3], words[4], words[5], words[6], words[7]];
};

const hasZeroPrefix = (words: Ipv6Words, count: number): boolean =>
  words.slice(0, count).every((w) => w === 0);

type Ipv6Rule = (w: Ipv6Words) => string | null;

const IPV6_RULES: readonly Ipv6Rule[] = [
  (w) => (hasZeroPrefix(w, 8) ? "unspecified" : null),
  (w) => (hasZeroPrefix(w, 7) && w[7] === 1 ? "loopback" : null),
  (w) => (hasZeroPrefix(w, 5) && w[5] === 0xff_ff ? classifyEmbeddedIpv4(w[6], w[7]) : null),
  (w) => (hasZeroPrefix(w, 6) ? classifyEmbeddedIpv4(w[6], w[7]) ?? "ipv4-compatible" : null),
  (w) =>
    w[0] === 0x64 && w[1] === 0xff_9b && w[2] === 0 && w[3] === 0 && w[4] === 0 && w[5] === 0
      ? classifyEmbeddedIpv4(w[6], w[7])
      : null,
  (w) => (w[0] === 0x64 && w[1] === 0xff_9b && w[2] === 1 ? "nat64-local" : null),
  (w) => (w[0] === 0x20_02 ? classifyEmbeddedIpv4(w[1], w[2]) : null),
  (w) => (w[0] === 0x20_01 && w[1] === 0 ? "teredo" : null),
  (w) => (w[0] === 0x1_00 && w[1] === 0 && w[2] === 0 && w[3] === 0 ? "discard" : null),
  (w) => (w[0] >= 0xfe_80 && w[0] <= 0xfe_bf ? "link-local" : null),
  (w) => (w[0] >= 0xfe_c0 && w[0] <= 0xfe_ff ? "site-local" : null),
  (w) => (w[0] >= 0xfc_00 && w[0] <= 0xfd_ff ? "unique-local" : null),
  (w) => (w[0] >= 0xff_00 && w[0] <= 0xff_ff ? "multicast" : null),
  (w) => (w[0] === 0x20_01 && w[1] === 0xd_b8 ? "documentation" : null),
  (w) => (w[0] === 0x20_01 && w[1] === 2 && w[2] === 0 ? "benchmarking" : null),
  (w) => (w[0] === 0x20_01 && w[1] >= 0x10 && w[1] <= 0x2f ? "reserved" : null),
];

const classifyIpv6Words = (words: Ipv6Words): string | null => {
  for (const rule of IPV6_RULES) {
    const reason = rule(words);

    if (reason !== null) {
      return reason;
    }
  }

  return null;
};

/** Returns a reason string if `address` is in a blocked range, or `null` if globally routable. */
export const classifyBlockedIp = (address: string): string | null => {
  if (isIPv4(address)) {
    return classifyIpv4Octets(parseValidIpv4(address));
  }

  const zoneIdx = address.indexOf("%");
  const stripped = zoneIdx === -1 ? address : address.slice(0, zoneIdx);

  if (isIPv6(stripped)) {
    return classifyIpv6Words(parseValidIpv6Words(address));
  }

  return "invalid-ip";
};

const defaultLookup = async (hostname: string): Promise<LookupAddress[]> =>
  dnsLookup(hostname, { all: true, order: "verbatim" });

const extractEndpointHostname = (endpoint: string): Result.Result<string, BlockedEndpointError> => {
  let url: URL | null = null;

  try {
    url = new URL(endpoint);
  } catch {
    return Result.fail(
      new BlockedEndpointError("invalid-url", `endpoint is not a valid URL: ${endpoint}`),
    );
  }

  if (!ALLOWED_PROTOCOLS.has(url.protocol)) {
    return Result.fail(
      new BlockedEndpointError(
        "protocol",
        `endpoint protocol ${url.protocol} is not allowed (only http, https)`,
      ),
    );
  }

  return Result.succeed(
    url.hostname.startsWith("[") && url.hostname.endsWith("]")
      ? url.hostname.slice(1, -1)
      : url.hostname,
  );
};

const verifyResolvedAddresses = async (
  hostname: string,
  lookup: (host: string) => Promise<LookupAddress[]>,
): Promise<Result.Result<readonly LookupAddress[], BlockedEndpointError>> => {
  let addresses: LookupAddress[] = [];

  try {
    addresses = await lookup(hostname);
  } catch (error) {
    // Fail closed: refuse dispatch when destination cannot be verified.
    const message = error instanceof Error ? error.message : String(error);

    return Result.fail(
      new BlockedEndpointError(
        "unresolvable",
        `failed to resolve endpoint hostname ${hostname}: ${message}`,
      ),
    );
  }

  if (addresses.length === 0) {
    return Result.fail(
      new BlockedEndpointError("unresolvable", `hostname ${hostname} has no DNS records`),
    );
  }

  for (const addr of addresses) {
    const reason = classifyBlockedIp(addr.address);

    if (reason !== null) {
      return Result.fail(
        new BlockedEndpointError(
          reason,
          `endpoint ${hostname} resolves to ${addr.address} which is in a blocked range (${reason})`,
        ),
      );
    }
  }

  return Result.succeed(addresses);
};

export type ResolvedWebhookEndpoint = {
  readonly url: URL;
  readonly addresses: readonly LookupAddress[];
};

/** Validates a webhook endpoint and returns a typed Result for callers that record failures. */
export const resolveSafeWebhookEndpointResult = async (
  endpoint: string,
  options: WebhookEndpointCheckOptions = {},
): Promise<Result.Result<ResolvedWebhookEndpoint, BlockedEndpointError>> => {
  const hostnameResult = extractEndpointHostname(endpoint);

  if (Result.isFailure(hostnameResult)) {
    return Result.fail(hostnameResult.failure);
  }

  const hostname = hostnameResult.success;
  const url = new URL(endpoint);

  if (options.allowPrivateNetworks === true) {
    return Result.succeed({ url, addresses: [] });
  }

  const lowerHost = hostname.toLowerCase();

  if (BLOCKED_HOSTNAMES.has(lowerHost) || lowerHost.endsWith(".localhost")) {
    return Result.fail(
      new BlockedEndpointError(
        "blocked-hostname",
        `endpoint hostname ${hostname} resolves to loopback`,
      ),
    );
  }

  const ipVersion = isIP(hostname);

  if (ipVersion !== 0) {
    const reason = classifyBlockedIp(hostname);

    if (reason !== null) {
      return Result.fail(
        new BlockedEndpointError(
          reason,
          `endpoint IP ${hostname} is in a blocked range (${reason})`,
        ),
      );
    }

    return Result.succeed({
      url,
      addresses: [{ address: hostname, family: ipVersion === 6 ? 6 : 4 }],
    });
  }

  const addressesResult = await verifyResolvedAddresses(hostname, options.lookup ?? defaultLookup);

  if (Result.isFailure(addressesResult)) {
    return Result.fail(addressesResult.failure);
  }

  return Result.succeed({ url, addresses: addressesResult.success });
};

/** Validates a webhook endpoint and returns the resolved addresses for IP-pinned dispatch. */
export const resolveSafeWebhookEndpoint = async (
  endpoint: string,
  options: WebhookEndpointCheckOptions = {},
): Promise<ResolvedWebhookEndpoint> => {
  const result = await resolveSafeWebhookEndpointResult(endpoint, options);

  if (Result.isFailure(result)) {
    throw result.failure;
  }

  return result.success;
};

/** Validates a webhook endpoint against SSRF ranges; no-op when `allowPrivateNetworks` is true. */
export const assertWebhookEndpointSafe = async (
  endpoint: string,
  options: WebhookEndpointCheckOptions = {},
): Promise<void> => {
  if (options.allowPrivateNetworks === true) {
    return;
  }

  await resolveSafeWebhookEndpoint(endpoint, options);
};
