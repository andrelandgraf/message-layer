import { describe, expect, it } from "vitest";
import {
  compareSemver,
  computeNextVersion,
  findPublishedVersionForCommit,
  parseSemver,
  resolveReleasePlan,
  type NpmPackument,
} from "../../scripts/release-version.js";

describe("release-version", () => {
  describe("parseSemver and compareSemver", () => {
    it("parses strict X.Y.Z versions with or without a leading v", () => {
      expect(parseSemver("0.1.0")).toEqual({ major: 0, minor: 1, patch: 0 });
      expect(parseSemver("v2.10.3")).toEqual({ major: 2, minor: 10, patch: 3 });
      expect(parseSemver("1.0.0-alpha.1")).toBeNull();
      expect(parseSemver("01.0.0")).toBeNull();
      expect(parseSemver("created")).toBeNull();
      expect(parseSemver("")).toBeNull();
    });

    it("orders semver tuples by major, minor, then patch", () => {
      expect(compareSemver({ major: 0, minor: 2, patch: 0 }, { major: 0, minor: 1, patch: 9 })).toBeGreaterThan(0);
      expect(compareSemver({ major: 1, minor: 0, patch: 0 }, { major: 0, minor: 9, patch: 9 })).toBeGreaterThan(0);
      expect(compareSemver({ major: 0, minor: 2, patch: 1 }, { major: 0, minor: 2, patch: 1 })).toBe(0);
      expect(compareSemver({ major: 0, minor: 2, patch: 1 }, { major: 0, minor: 2, patch: 2 })).toBeLessThan(0);
    });
  });

  describe("computeNextVersion", () => {
    it("uses package.json version on the first release when npm and git have no releases", () => {
      expect(computeNextVersion("0.1.0", null, [])).toBe("0.1.0");
    });

    it("honors an intentional minor or major bump in package.json", () => {
      const packument: NpmPackument = {
        versions: { "0.1.0": { gitHead: "aaa" } },
        time: { created: "2026-05-16T00:00:00Z", modified: "2026-05-16T00:00:00Z", "0.1.0": "2026-05-16T00:00:00Z" },
      };
      expect(computeNextVersion("0.2.0", packument, ["v0.1.0"])).toBe("0.2.0");
      expect(computeNextVersion("1.0.0", packument, ["v0.1.0"])).toBe("1.0.0");
    });

    it("increments patch above the highest published npm version when package.json is not higher", () => {
      const packument: NpmPackument = {
        versions: {
          "0.1.0": { gitHead: "aaa" },
          "0.2.0": { gitHead: "bbb" },
          "0.2.3": { gitHead: "ccc" },
        },
      };
      expect(computeNextVersion("0.2.0", packument, ["v0.2.0", "v0.2.1"])).toBe("0.2.4");
    });

    it("increments patch above the highest git tag when git tags are ahead of npm", () => {
      const packument: NpmPackument = {
        versions: { "0.2.0": { gitHead: "bbb" } },
      };
      expect(computeNextVersion("0.2.0", packument, ["v0.2.0", "v0.2.4"])).toBe("0.2.5");
    });

    it("skips unpublished burned versions recorded only in packument.time", () => {
      const packument: NpmPackument = {
        versions: { "0.2.0": { gitHead: "bbb" } },
        time: {
          created: "2026-05-16T00:00:00Z",
          modified: "2026-12-10T00:00:00Z",
          "0.2.0": "2026-12-10T00:00:00Z",
          "0.2.1": "2026-12-10T01:00:00Z",
        },
      };
      expect(computeNextVersion("0.2.0", packument, ["v0.2.0"])).toBe("0.2.2");
    });

    it("ignores prerelease tags and non-semver strings when computing the next stable patch", () => {
      const packument: NpmPackument = {
        versions: {
          "0.2.0": { gitHead: "bbb" },
          "0.3.0-beta.1": { gitHead: "ccc" },
        },
      };
      expect(computeNextVersion("0.2.0", packument, ["v0.2.0", "v0.3.0-rc.1", "latest"])).toBe("0.2.1");
    });

    it("throws on invalid package.json versions", () => {
      expect(() => computeNextVersion("v0.2.0", null, [])).toThrow("Invalid package.json version");
      expect(() => computeNextVersion("0.2.0-alpha.1", null, [])).toThrow("Invalid package.json version");
    });
  });

  describe("findPublishedVersionForCommit", () => {
    it("matches an already-published version by gitHead", () => {
      const packument: NpmPackument = {
        versions: {
          "0.1.0": { gitHead: "aaa" },
          "0.2.0": { gitHead: "bbb" },
        },
      };
      expect(findPublishedVersionForCommit(packument, "bbb", [])).toBe("0.2.0");
      expect(findPublishedVersionForCommit(packument, "ccc", [])).toBeNull();
    });

    it("falls back to matching a tag pointing at HEAD when that version exists on npm", () => {
      const packument: NpmPackument = {
        versions: {
          "0.2.0": {},
        },
      };
      expect(findPublishedVersionForCommit(packument, "bbb", ["v0.2.0"])).toBe("0.2.0");
      expect(findPublishedVersionForCommit(packument, "bbb", ["v0.2.1"])).toBeNull();
    });
  });

  describe("resolveReleasePlan", () => {
    it("refuses to publish a stale commit when HEAD does not match origin/main", () => {
      expect(() =>
        resolveReleasePlan({
          packageVersion: "0.2.0",
          headSha: "old-sha",
          originMainSha: "new-sha",
          packument: { versions: { "0.2.0": { gitHead: "new-sha" } } },
          gitTags: ["v0.2.0"],
          headTags: [],
        }),
      ).toThrow("Refusing to release stale commit old-sha; origin/main is at new-sha");
    });

    it("returns ensure-release when HEAD is already published on npm", () => {
      expect(
        resolveReleasePlan({
          packageVersion: "0.2.0",
          headSha: "sha-2",
          originMainSha: "sha-2",
          packument: {
            versions: {
              "0.1.0": { gitHead: "sha-1" },
              "0.2.0": { gitHead: "sha-2" },
            },
          },
          gitTags: [],
          headTags: [],
        }),
      ).toEqual({
        action: "ensure-release",
        version: "0.2.0",
        tag: "v0.2.0",
      });
    });

    it("returns publish with the computed version for a new main commit", () => {
      expect(
        resolveReleasePlan({
          packageVersion: "0.2.0",
          headSha: "sha-3",
          originMainSha: "sha-3",
          packument: {
            versions: {
              "0.1.0": { gitHead: "sha-1" },
              "0.2.0": { gitHead: "sha-2" },
            },
          },
          gitTags: ["v0.2.0"],
          headTags: [],
        }),
      ).toEqual({
        action: "publish",
        version: "0.2.1",
        tag: "v0.2.1",
      });
    });
  });
});
