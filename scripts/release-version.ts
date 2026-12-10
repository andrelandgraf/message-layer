import { execFileSync } from "node:child_process";
import { appendFileSync, readFileSync } from "node:fs";
import { resolve } from "node:path";
import { pathToFileURL } from "node:url";

export interface Semver {
  readonly major: number;
  readonly minor: number;
  readonly patch: number;
}

export interface NpmPackument {
  readonly versions?: Readonly<Record<string, { readonly gitHead?: string } | undefined>>;
  readonly time?: Readonly<Record<string, string | undefined>>;
}

export interface ReleasePlanInput {
  readonly packageVersion: string;
  readonly headSha: string;
  readonly originMainSha: string;
  readonly packument: NpmPackument | null;
  readonly gitTags: readonly string[];
  readonly headTags: readonly string[];
}

export interface ReleasePlan {
  readonly action: "publish" | "ensure-release";
  readonly version: string;
  readonly tag: string;
}

const STRICT_SEMVER_RE = /^(0|[1-9]\d*)\.(0|[1-9]\d*)\.(0|[1-9]\d*)$/u;

export function parseSemver(input: string): Semver | null {
  const normalized = input.startsWith("v") ? input.slice(1) : input;
  const match = STRICT_SEMVER_RE.exec(normalized);
  if (!match) {
    return null;
  }
  return {
    major: Number(match[1]),
    minor: Number(match[2]),
    patch: Number(match[3]),
  };
}

export function formatSemver(version: Semver): string {
  return `${version.major}.${version.minor}.${version.patch}`;
}

export function compareSemver(a: Semver, b: Semver): number {
  if (a.major !== b.major) {
    return a.major - b.major;
  }
  if (a.minor !== b.minor) {
    return a.minor - b.minor;
  }
  return a.patch - b.patch;
}

export function highestSemver(candidates: readonly string[]): Semver | null {
  let highest: Semver | null = null;
  for (const candidate of candidates) {
    const parsed = parseSemver(candidate);
    if (!parsed) {
      continue;
    }
    if (highest === null || compareSemver(parsed, highest) > 0) {
      highest = parsed;
    }
  }
  return highest;
}

export function extractKnownVersions(
  packument: NpmPackument | null,
  gitTags: readonly string[],
): string[] {
  const candidates: string[] = [];
  if (packument?.versions) {
    candidates.push(...Object.keys(packument.versions));
  }
  // Packument `time` retains unpublished versions so burned numbers are not reused.
  if (packument?.time) {
    candidates.push(...Object.keys(packument.time));
  }
  candidates.push(...gitTags);
  return candidates;
}

export function findPublishedVersionForCommit(
  packument: NpmPackument | null,
  headSha: string,
  headTags: readonly string[],
): string | null {
  const versions = packument?.versions;
  if (!versions) {
    return null;
  }

  const matches: string[] = [];
  for (const [version, metadata] of Object.entries(versions)) {
    if (metadata?.gitHead === headSha && parseSemver(version) !== null) {
      matches.push(version);
    }
  }

  for (const tag of headTags) {
    const parsed = parseSemver(tag);
    if (!parsed) {
      continue;
    }
    const normalized = formatSemver(parsed);
    if (Object.hasOwn(versions, normalized)) {
      matches.push(normalized);
    }
  }

  const highest = highestSemver(matches);
  return highest ? formatSemver(highest) : null;
}

export function computeNextVersion(
  packageVersion: string,
  packument: NpmPackument | null,
  gitTags: readonly string[],
): string {
  const parsedPackage = parseSemver(packageVersion);
  if (!parsedPackage || packageVersion.startsWith("v")) {
    throw new Error(`Invalid package.json version "${packageVersion}": expected strict X.Y.Z semver`);
  }

  const highestKnown = highestSemver(extractKnownVersions(packument, gitTags));
  if (highestKnown === null || compareSemver(parsedPackage, highestKnown) > 0) {
    return formatSemver(parsedPackage);
  }

  return formatSemver({
    major: highestKnown.major,
    minor: highestKnown.minor,
    patch: highestKnown.patch + 1,
  });
}

export function resolveReleasePlan(input: ReleasePlanInput): ReleasePlan {
  if (!input.headSha || !input.originMainSha) {
    throw new Error("Both headSha and originMainSha are required");
  }
  if (input.headSha !== input.originMainSha) {
    throw new Error(
      `Refusing to release stale commit ${input.headSha}; origin/main is at ${input.originMainSha}. Re-run on the latest main commit instead.`,
    );
  }

  const existingVersion = findPublishedVersionForCommit(
    input.packument,
    input.headSha,
    input.headTags,
  );
  if (existingVersion !== null) {
    return {
      action: "ensure-release",
      version: existingVersion,
      tag: `v${existingVersion}`,
    };
  }

  const nextVersion = computeNextVersion(input.packageVersion, input.packument, input.gitTags);
  return {
    action: "publish",
    version: nextVersion,
    tag: `v${nextVersion}`,
  };
}

function runGit(args: readonly string[]): string {
  return execFileSync("git", args, { encoding: "utf8" }).trim();
}

async function fetchPackument(packageName: string, registryUrl: string): Promise<NpmPackument | null> {
  const baseUrl = registryUrl.endsWith("/") ? registryUrl : `${registryUrl}/`;
  const url = `${baseUrl}${encodeURIComponent(packageName)}`;
  const response = await fetch(url, {
    headers: {
      accept: "application/json",
      "cache-control": "no-cache",
    },
  });

  if (response.status === 404) {
    return null;
  }
  if (!response.ok) {
    throw new Error(`Failed to fetch npm metadata from ${url}: HTTP ${response.status} ${response.statusText}`);
  }

  const data: unknown = await response.json();
  if (typeof data !== "object" || data === null) {
    throw new Error(`Invalid npm metadata payload from ${url}`);
  }
  return data as NpmPackument;
}

async function main(): Promise<void> {
  const args = new Set(process.argv.slice(2));
  const allowNonMain = args.has("--allow-non-main");

  const pkgPath = resolve(process.cwd(), "package.json");
  const pkg = JSON.parse(readFileSync(pkgPath, "utf8")) as { name?: string; version?: string };
  if (typeof pkg.name !== "string" || pkg.name.length === 0) {
    throw new Error("package.json is missing a valid name");
  }
  if (typeof pkg.version !== "string" || pkg.version.length === 0) {
    throw new Error("package.json is missing a valid version");
  }

  const headSha = runGit(["rev-parse", "HEAD"]);
  const originMainSha = allowNonMain ? headSha : runGit(["rev-parse", "refs/remotes/origin/main"]);
  const gitTags = runGit(["tag", "-l", "v*"])
    .split("\n")
    .filter((tag) => tag.length > 0);
  const headTags = runGit(["tag", "--points-at", "HEAD", "v*"])
    .split("\n")
    .filter((tag) => tag.length > 0);

  const registryUrl = process.env.NPM_CONFIG_REGISTRY || "https://registry.npmjs.org";
  const packument = await fetchPackument(pkg.name, registryUrl);

  const plan = resolveReleasePlan({
    packageVersion: pkg.version,
    headSha,
    originMainSha,
    packument,
    gitTags,
    headTags,
  });

  const githubOutput = process.env.GITHUB_OUTPUT;
  if (githubOutput) {
    appendFileSync(
      githubOutput,
      `action=${plan.action}\nversion=${plan.version}\ntag=${plan.tag}\n`,
      "utf8",
    );
  }

  process.stdout.write(`${JSON.stringify(plan)}\n`);
}

if (process.argv[1] && import.meta.url === pathToFileURL(resolve(process.argv[1])).href) {
  await main();
}
