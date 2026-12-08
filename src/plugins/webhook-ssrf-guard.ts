import { lookup as dnsLookup } from "node:dns/promises";
import { isIP, isIPv4, isIPv6 } from "node:net";

/**
 * SSRF guard for outbound webhook deliveries.
 *
 * Classifies URLs and IPs as globally routable vs. blocked using the IANA
 * special-purpose IPv4 and IPv6 registries. IPv6 addresses are parsed into
 * their canonical eight 16-bit words so every shorthand, expanded, hex-mapped
 * (WHATWG URL normalization), IPv4-compatible, 6to4, NAT64, and Teredo form
 * is checked deterministically.
 */

export type WebhookEndpointCheckOptions = {
  /** When true, disables the SSRF guard entirely. Default: false. */
  allowPrivateNetworks?: boolean;
  /** Injection point for tests: override the DNS resolver. */
  lookup?: (hostname: string) => Promise<Array<{ address: string; family: 4 | 6 }>>;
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

const BLOCKED_HOSTNAMES = new Set([
  "localhost",
  "ip6-localhost",
  "ip6-loopback",
]);

function parseIpv4(address: string): [number, number, number, number] | null {
  if (!isIPv4(address)) return null;
  const parts = address.split(".").map((p) => Number(p));
  if (parts.length !== 4 || parts.some((n) => !Number.isInteger(n) || n < 0 || n > 255)) {
    return null;
  }
  return parts as [number, number, number, number];
}

function classifyIpv4Octets(a: number, b: number, c: number, d: number): string | null {
  if (a === 0) return "unspecified";
  if (a === 10) return "private-use";
  if (a === 127) return "loopback";
  if (a === 169 && b === 254) return "link-local";
  if (a === 172 && b >= 16 && b <= 31) return "private-use";
  if (a === 192 && b === 0 && c === 0) return "ietf-protocol";
  if (a === 192 && b === 0 && c === 2) return "documentation";
  if (a === 192 && b === 168) return "private-use";
  if (a === 100 && b >= 64 && b <= 127) return "shared-address";
  if (a === 198 && (b === 18 || b === 19)) return "benchmarking";
  if (a === 198 && b === 51 && c === 100) return "documentation";
  if (a === 203 && b === 0 && c === 113) return "documentation";
  if (a >= 224 && a <= 239) return "multicast";
  if (a === 255 && b === 255 && c === 255 && d === 255) return "broadcast";
  if (a >= 240) return "reserved";
  return null;
}

/**
 * Parses any valid IPv6 literal (compressed, expanded, or with trailing dotted
 * IPv4 octets) into its eight 16-bit big-endian words.
 */
function parseIpv6Words(raw: string): Uint16Array | null {
  const zoneIdx = raw.indexOf("%");
  const address = (zoneIdx === -1 ? raw : raw.slice(0, zoneIdx)).toLowerCase();
  if (!isIPv6(address)) return null;

  let expanded = address;
  const lastColon = expanded.lastIndexOf(":");
  if (lastColon !== -1 && expanded.slice(lastColon + 1).includes(".")) {
    const v4 = parseIpv4(expanded.slice(lastColon + 1));
    if (!v4) return null;
    const hi = ((v4[0] << 8) | v4[1]).toString(16);
    const lo = ((v4[2] << 8) | v4[3]).toString(16);
    expanded = `${expanded.slice(0, lastColon + 1)}${hi}:${lo}`;
  }

  const halves = expanded.split("::");
  if (halves.length > 2) return null;

  const parseGroups = (part: string): number[] | null => {
    if (part === "") return [];
    const groups = part.split(":");
    const nums: number[] = [];
    for (const g of groups) {
      if (!/^[0-9a-f]{1,4}$/.test(g)) return null;
      nums.push(Number.parseInt(g, 16));
    }
    return nums;
  };

  const left = parseGroups(halves[0] ?? "");
  if (!left) return null;
  const right = halves.length === 2 ? parseGroups(halves[1] ?? "") : [];
  if (!right) return null;

  if (halves.length === 1) {
    if (left.length !== 8) return null;
    return Uint16Array.from(left);
  }

  const missing = 8 - (left.length + right.length);
  if (missing < 1) return null;
  const words = new Uint16Array(8);
  for (let i = 0; i < left.length; i += 1) words[i] = left[i]!;
  for (let i = 0; i < right.length; i += 1) words[left.length + missing + i] = right[i]!;
  return words;
}

function classifyEmbeddedIpv4Words(hi: number, lo: number): string | null {
  return classifyIpv4Octets((hi >>> 8) & 0xff, hi & 0xff, (lo >>> 8) & 0xff, lo & 0xff);
}

/**
 * Returns a human-readable reason string if `address` is in any blocked
 * range, or `null` when the address is globally routable.
 */
export function classifyBlockedIp(address: string): string | null {
  if (isIPv4(address)) {
    const parts = parseIpv4(address);
    if (!parts) return "invalid-ip";
    return classifyIpv4Octets(parts[0], parts[1], parts[2], parts[3]);
  }

  if (isIPv6(address)) {
    const w = parseIpv6Words(address);
    if (!w) return "invalid-ip";

    const w0 = w[0]!;
    const w1 = w[1]!;
    const w2 = w[2]!;
    const w3 = w[3]!;
    const w4 = w[4]!;
    const w5 = w[5]!;
    const w6 = w[6]!;
    const w7 = w[7]!;

    // ::/128 (unspecified)
    if (w0 === 0 && w1 === 0 && w2 === 0 && w3 === 0 && w4 === 0 && w5 === 0 && w6 === 0 && w7 === 0) {
      return "unspecified";
    }
    // ::1/128 (loopback)
    if (w0 === 0 && w1 === 0 && w2 === 0 && w3 === 0 && w4 === 0 && w5 === 0 && w6 === 0 && w7 === 1) {
      return "loopback";
    }
    // ::ffff:0:0/96 (IPv4-mapped IPv6, both dotted and WHATWG-normalized hex)
    if (w0 === 0 && w1 === 0 && w2 === 0 && w3 === 0 && w4 === 0 && w5 === 0xffff) {
      return classifyEmbeddedIpv4Words(w6, w7);
    }
    // ::/96 (deprecated IPv4-compatible IPv6)
    if (w0 === 0 && w1 === 0 && w2 === 0 && w3 === 0 && w4 === 0 && w5 === 0) {
      return classifyEmbeddedIpv4Words(w6, w7) ?? "ipv4-compatible";
    }
    // 64:ff9b::/96 (NAT64 well-known prefix) and 64:ff9b:1::/48 (NAT64 local-use)
    if (w0 === 0x0064 && w1 === 0xff9b && w2 === 0 && w3 === 0 && w4 === 0 && w5 === 0) {
      return classifyEmbeddedIpv4Words(w6, w7);
    }
    if (w0 === 0x0064 && w1 === 0xff9b && w2 === 0x0001) {
      return "nat64-local";
    }
    // 2002::/16 (6to4 embeds IPv4 in words[1] and words[2])
    if (w0 === 0x2002) {
      return classifyEmbeddedIpv4Words(w1, w2);
    }
    // 2001:0::/32 (Teredo tunneling)
    if (w0 === 0x2001 && w1 === 0x0000) {
      return "teredo";
    }
    // 100::/64 (discard-only)
    if (w0 === 0x0100 && w1 === 0 && w2 === 0 && w3 === 0) {
      return "discard";
    }
    // fe80::/10 (link-local)
    if ((w0 & 0xffc0) === 0xfe80) {
      return "link-local";
    }
    // fec0::/10 (deprecated site-local)
    if ((w0 & 0xffc0) === 0xfec0) {
      return "site-local";
    }
    // fc00::/7 (unique-local)
    if ((w0 & 0xfe00) === 0xfc00) {
      return "unique-local";
    }
    // ff00::/8 (multicast)
    if ((w0 & 0xff00) === 0xff00) {
      return "multicast";
    }
    // 2001:db8::/32 (documentation)
    if (w0 === 0x2001 && w1 === 0x0db8) {
      return "documentation";
    }
    // 2001:2::/48 (benchmarking)
    if (w0 === 0x2001 && w1 === 0x0002 && w2 === 0x0000) {
      return "benchmarking";
    }
    // 2001:10::/28 and 2001:20::/28 (ORCHID / ORCHIDv2)
    if (w0 === 0x2001 && ((w1 & 0xfff0) === 0x0010 || (w1 & 0xfff0) === 0x0020)) {
      return "reserved";
    }
    return null;
  }

  return "invalid-ip";
}

export async function assertWebhookEndpointSafe(
  endpoint: string,
  options: WebhookEndpointCheckOptions = {},
): Promise<void> {
  if (options.allowPrivateNetworks) return;

  let url: URL;
  try {
    url = new URL(endpoint);
  } catch {
    throw new BlockedEndpointError("invalid-url", `endpoint is not a valid URL: ${endpoint}`);
  }

  if (!ALLOWED_PROTOCOLS.has(url.protocol)) {
    throw new BlockedEndpointError(
      "protocol",
      `endpoint protocol ${url.protocol} is not allowed (only http, https)`,
    );
  }

  const hostname = url.hostname.startsWith("[") && url.hostname.endsWith("]")
    ? url.hostname.slice(1, -1)
    : url.hostname;

  if (!hostname) {
    throw new BlockedEndpointError("invalid-url", "endpoint has no host");
  }

  const lowerHost = hostname.toLowerCase();
  if (BLOCKED_HOSTNAMES.has(lowerHost) || lowerHost.endsWith(".localhost")) {
    throw new BlockedEndpointError(
      "blocked-hostname",
      `endpoint hostname ${hostname} resolves to loopback`,
    );
  }

  if (isIP(hostname)) {
    const reason = classifyBlockedIp(hostname);
    if (reason) {
      throw new BlockedEndpointError(
        reason,
        `endpoint IP ${hostname} is in a blocked range (${reason})`,
      );
    }
    return;
  }

  const lookup = options.lookup ?? defaultLookup;
  let addresses: Array<{ address: string; family: 4 | 6 }>;
  try {
    addresses = await lookup(hostname);
  } catch (error) {
    throw new BlockedEndpointError(
      "unresolvable",
      `failed to resolve endpoint hostname ${hostname}: ${(error as Error).message}`,
    );
  }

  if (addresses.length === 0) {
    throw new BlockedEndpointError(
      "unresolvable",
      `hostname ${hostname} has no DNS records`,
    );
  }

  for (const addr of addresses) {
    const reason = classifyBlockedIp(addr.address);
    if (reason) {
      throw new BlockedEndpointError(
        reason,
        `endpoint ${hostname} resolves to ${addr.address} which is in a blocked range (${reason})`,
      );
    }
  }
}

async function defaultLookup(
  hostname: string,
): Promise<Array<{ address: string; family: 4 | 6 }>> {
  const results = await dnsLookup(hostname, { all: true, verbatim: true });
  return results.map((r) => ({ address: r.address, family: r.family as 4 | 6 }));
}
