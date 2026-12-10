import { execFileSync } from "node:child_process";
import { appendFileSync, readFileSync, realpathSync } from "node:fs";
import { resolve } from "node:path";
import { pathToFileURL } from "node:url";

interface Semver {
  readonly major: number;
  readonly minor: number;
  readonly patch: number;
}

export interface NpmPackument {
  readonly versions?: Readonly<Record<string, { readonly gitHead?: string } | undefined>>;
  readonly time?: Readonly<Record<string, string | undefined>>;
}

interface ReleasePlanInput {
  readonly packageVersion: string;
  readonly headSha: string;
  readonly originMainSha: string;
  readonly packument: NpmPackument | null;
  readonly gitTags: readonly string[];
}

type ReleasePlan =
  | {
      readonly action: "publish" | "ensure-release";
      readonly version: string;
      readonly tag: string;
    }
  | {
      readonly action: "skip";
      readonly reason: string;
    };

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

function formatSemver(version: Semver): string {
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

function highestSemver(candidates: readonly string[]): Semver | null {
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

function extractKnownVersions(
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
  if (input.headSha !== input.originMainSha) {
    return {
      action: "skip",
      reason: `Skipping superseded commit ${input.headSha}; origin/main is at ${input.originMainSha}.`,
    };
  }

  const existingVersion = findPublishedVersionForCommit(input.packument, input.headSha);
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

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

function parsePackument(value: unknown, url: string): NpmPackument {
  if (!isRecord(value)) {
    throw new Error(`Invalid npm metadata payload from ${url}`);
  }

  let versions: Record<string, { readonly gitHead?: string }> | undefined;
  if (isRecord(value["versions"])) {
    versions = {};
    for (const [version, entry] of Object.entries(value["versions"])) {
      if (isRecord(entry)) {
        const gitHead = entry["gitHead"];
        versions[version] = typeof gitHead === "string" ? { gitHead } : {};
      }
    }
  }

  let time: Record<string, string> | undefined;
  if (isRecord(value["time"])) {
    time = {};
    for (const [key, entry] of Object.entries(value["time"])) {
      if (typeof entry === "string") {
        time[key] = entry;
      }
    }
  }

  return { versions, time };
}

function readPackageManifest(pkgPath: string): { readonly name: string; readonly version: string } {
  const parsed: unknown = JSON.parse(readFileSync(pkgPath, "utf8"));
  if (!isRecord(parsed)) {
    throw new Error("package.json must be a JSON object");
  }
  const name = parsed["name"];
  const version = parsed["version"];
  if (typeof name !== "string" || name.length === 0) {
    throw new Error("package.json is missing a valid name");
  }
  if (typeof version !== "string" || version.length === 0) {
    throw new Error("package.json is missing a valid version");
  }
  return { name, version };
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

  return parsePackument(await response.json(), url);
}

async function main(): Promise<void> {
  const pkg = readPackageManifest(resolve(process.cwd(), "package.json"));
  const headSha = runGit(["rev-parse", "HEAD"]);
  const originMainSha = runGit(["rev-parse", "refs/remotes/origin/main"]);
  const gitTags = runGit(["tag", "-l", "v*"])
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
  });

  if (plan.action === "skip") {
    process.stdout.write(`::notice::${plan.reason}\n`);
  }

  const githubOutput = process.env.GITHUB_OUTPUT;
  if (githubOutput) {
    const lines =
      plan.action === "skip"
        ? "action=skip\n"
        : `action=${plan.action}\nversion=${plan.version}\ntag=${plan.tag}\n`;
    appendFileSync(githubOutput, lines, "utf8");
  }

  process.stdout.write(`${JSON.stringify(plan)}\n`);
}

if (process.argv[1] && import.meta.url === pathToFileURL(realpathSync(process.argv[1])).href) {
  await main();
}
