import { Array as Arr, Option } from "effect";
import type { DependencyUpdateFields } from "./task";

/** Parsed semantic version components (`major.minor.patch` with optional prerelease tag). */
export interface ParsedSemver {
  readonly major: number;
  readonly minor: number;
  readonly patch: number;
  readonly maybePrerelease: Option.Option<string>;
}

const SEMVER_PATTERN = /^[~^=v\s]*(\d+)\.(\d+)\.(\d+)(?:-([0-9A-Za-z.-]+))?(?:\+[0-9A-Za-z.-]+)?$/;

/** Parses a leading semver string or simple range prefix (`^`, `~`, `v`). */
export const parseSemver = (raw: string): Option.Option<ParsedSemver> =>
  Option.flatMap(Option.fromNullOr(SEMVER_PATTERN.exec(raw.trim())), (match) =>
    Option.map(
      Option.all({
        majorText: Arr.get(match, 1),
        minorText: Arr.get(match, 2),
        patchText: Arr.get(match, 3),
      }),
      ({ majorText, minorText, patchText }) => ({
        major: Number(majorText),
        minor: Number(minorText),
        patch: Number(patchText),
        maybePrerelease: Option.filter(
          Option.flatMap(Arr.get(match, 4), (rawTag) => Option.fromUndefinedOr(rawTag)),
          (tag) => tag.length > 0,
        ),
      }),
    ),
  );

/** Compares two parsed semver triples (`-1` if `a < b`, `0` if equal, `1` if `a > b`). */
export const compareSemver = (a: ParsedSemver, b: ParsedSemver): -1 | 0 | 1 => {
  if (a.major !== b.major) return a.major < b.major ? -1 : 1;
  if (a.minor !== b.minor) return a.minor < b.minor ? -1 : 1;
  if (a.patch !== b.patch) return a.patch < b.patch ? -1 : 1;
  if (Option.isSome(a.maybePrerelease) && Option.isNone(b.maybePrerelease)) return -1;
  if (Option.isNone(a.maybePrerelease) && Option.isSome(b.maybePrerelease)) return 1;
  if (Option.isSome(a.maybePrerelease) && Option.isSome(b.maybePrerelease)) {
    if (a.maybePrerelease.value === b.maybePrerelease.value) return 0;
    return a.maybePrerelease.value < b.maybePrerelease.value ? -1 : 1;
  }
  return 0;
};

/** Checks whether a changed file path in an incoming Renovate PR is an expected dependency manifest or lockfile. */
export const isAllowedDependencyFile = (path: string, allowedDependencyFiles: ReadonlyArray<string>): boolean => {
  const normalized = path.replaceAll("\\", "/").replace(/^\.\//, "");
  if (normalized.length === 0 || normalized.startsWith("/") || normalized.split("/").includes("..")) return false;
  const maybeBaseName = Arr.last(normalized.split("/"));
  return Option.exists(maybeBaseName, (baseName) => allowedDependencyFiles.includes(normalized) || allowedDependencyFiles.includes(baseName));
};

const normalizeRegistryUrl = (url: string): string => url.trim().replace(/\/+$/, "").toLowerCase();

export interface InvariantEvaluation {
  readonly violatesInvariant: boolean;
  readonly violations: ReadonlyArray<string>;
}

/**
 * Evaluates repository invariants for a Renovate dependency update PR. Pure and deterministic so every rule can be
 * audited and unit-tested independently of external services.
 *
 * Major version updates are intentionally NOT treated as invariant violations: automated consumer migration on major
 * bumps is the core purpose of `migrateConsumer`. Invariants catch genuinely suspicious, off, or policy-violating
 * signals before running CI:
 * - Blocked / quarantined packages (`policy.blockedPackages`)
 * - Explicitly pinned packages (`policy.pinnedPackages`)
 * - Unexpected non-dependency files modified in the incoming Renovate PR (`changedFiles`)
 * - Suspicious package rename / replacement (`targetPackageName !== dependencyName`)
 * - Unexpected PR author (`prAuthor` outside `policy.allowedPrAuthors`)
 * - Untrusted / mismatched package registry (`sourceRegistry` outside `policy.allowedRegistries`)
 * - Unexpected semver downgrade or no-op version bump
 * - Prerelease target when `policy.allowPrerelease` is false
 * - Intake anomaly flags (`anomalies`)
 */
export const evaluateInvariants = (
  input: Pick<
    DependencyUpdateFields,
    | "dependencyName"
    | "targetPackageName"
    | "fromVersion"
    | "toVersion"
    | "updateType"
    | "changedFiles"
    | "prAuthor"
    | "prLabels"
    | "sourceRegistry"
    | "anomalies"
    | "policy"
  >,
): InvariantEvaluation => {
  const violations: Array<string> = [];
  const { dependencyName, targetPackageName, fromVersion, toVersion, updateType, changedFiles, prAuthor, prLabels, sourceRegistry, anomalies, policy } = input;

  if (policy.blockedPackages.includes(dependencyName)) {
    violations.push(`dependency ${dependencyName} is listed in policy.blockedPackages (blocked/quarantined)`);
  }

  if (policy.pinnedPackages.includes(dependencyName)) {
    violations.push(`dependency ${dependencyName} is pinned by policy.pinnedPackages and cannot be upgraded automatically`);
  }

  const blockedNormalized = new Set(policy.blockedLabels.map((label) => label.toLowerCase()));
  const matchedBlockedLabels = prLabels.filter((label) => blockedNormalized.has(label.toLowerCase()));
  if (matchedBlockedLabels.length > 0) {
    violations.push(`pull request carries blocked label(s): ${matchedBlockedLabels.join(", ")}`);
  }

  if (Option.exists(targetPackageName, (target) => target !== dependencyName)) {
    violations.push(`suspicious package rename/replacement detected: ${dependencyName} -> ${Option.getOrElse(targetPackageName, () => "")}`);
  }

  if (Option.isSome(prAuthor) && policy.allowedPrAuthors.length > 0 && !policy.allowedPrAuthors.includes(prAuthor.value)) {
    violations.push(`unexpected PR author "${prAuthor.value}" (allowed: ${policy.allowedPrAuthors.join(", ")})`);
  }

  if (Option.isSome(sourceRegistry) && policy.allowedRegistries.length > 0) {
    const normalized = normalizeRegistryUrl(sourceRegistry.value);
    const allowedNormalized = policy.allowedRegistries.map(normalizeRegistryUrl);
    if (!allowedNormalized.includes(normalized)) {
      violations.push(`untrusted package source registry "${sourceRegistry.value}" for ${dependencyName}`);
    }
  }

  const unexpectedFiles = changedFiles.filter((file) => !isAllowedDependencyFile(file, policy.allowedDependencyFiles));
  if (unexpectedFiles.length > 0) {
    violations.push(`unexpected non-dependency file(s) touched in Renovate PR: ${unexpectedFiles.join(", ")}`);
  }

  const maybeFrom = parseSemver(fromVersion);
  const maybeTo = parseSemver(toVersion);

  if (!policy.allowPrerelease && Option.exists(maybeTo, (parsed) => Option.isSome(parsed.maybePrerelease))) {
    violations.push(`prerelease target ${dependencyName}@${toVersion} is disallowed by policy.allowPrerelease`);
  }

  if (Option.isSome(maybeFrom) && Option.isSome(maybeTo)) {
    const order = compareSemver(maybeTo.value, maybeFrom.value);
    if (order < 0) {
      violations.push(`unexpected version downgrade detected for ${dependencyName}: ${fromVersion} -> ${toVersion}`);
    } else if (order === 0 && updateType !== "digest" && updateType !== "lockfileMaintenance" && updateType !== "pin") {
      violations.push(`no-op version change for ${dependencyName}: ${fromVersion} -> ${toVersion}`);
    }
  }

  for (const anomaly of anomalies) {
    violations.push(`flagged anomaly: ${anomaly}`);
  }

  return { violatesInvariant: violations.length > 0, violations };
};
