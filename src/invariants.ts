import { Array as Arr, Option } from "effect";
import { bounded, changeLabel, describeSource, type PackageChange, PackageSource, type PackageVersion, versionsOf } from "./dependency-files";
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

/** Whether `url` is the registry `registry` or an address under it, as Bun reads a package's registry. Pure. */
const isUnderRegistry = (url: string, registry: string): boolean => {
  const normalizedUrl = normalizeRegistryUrl(url);
  const normalizedRegistry = normalizeRegistryUrl(registry);
  return normalizedUrl === normalizedRegistry || normalizedUrl.startsWith(`${normalizedRegistry}/`);
};

/** The version a package's order is read from, when it has one that is semver. */
const semverOf = (version: PackageVersion): Option.Option<ParsedSemver> => Option.flatMap(version.maybeVersion, parseSemver);

/**
 * Why the policy refuses one package the pull request changes; none when it refuses nothing. Every rule reads the files,
 * never the title: a package named by no title, one only the lockfile installs, one the pull request removes. A new
 * package in a lockfile is what an update does, and only the rules on what it is and where it comes from apply to it. Pure.
 */
export const packageChangeViolations = (input: {
  readonly change: PackageChange;
  readonly policy: DependencyUpdateFields["policy"];
}): ReadonlyArray<string> => {
  const { change, policy } = input;
  const label = changeLabel(change);
  const versions = versionsOf(change);
  const names = Arr.dedupe([change.key, ...versions.map((version) => version.name)]);
  const violations: Array<string> = [];

  const blocked = names.filter((name) => policy.blockedPackages.includes(name));
  if (blocked.length > 0) violations.push(`${label}: ${blocked.map(bounded).join(", ")} is blocked by policy.blockedPackages`);
  const pinned = names.filter((name) => policy.pinnedPackages.includes(name));
  if (pinned.length > 0) violations.push(`${label}: ${pinned.map(bounded).join(", ")} is pinned by policy.pinnedPackages and can't change automatically`);

  if (change.kind === "direct" && Option.isNone(change.maybeBefore)) violations.push(`${label} is a new direct dependency, which an update never adds`);
  if (change.kind === "direct" && Option.isNone(change.maybeAfter)) violations.push(`${label} is a direct dependency removed, which an update never does`);

  if (Option.isSome(change.maybeBefore) && Option.isSome(change.maybeAfter)) {
    const before = change.maybeBefore.value;
    const after = change.maybeAfter.value;
    if (before.name !== after.name) violations.push(`${label} now resolves to package ${bounded(after.name)} instead of ${bounded(before.name)}`);
    const maybeOrder = Option.map(Option.all([semverOf(after), semverOf(before)]), ([to, from]) => compareSemver(to, from));
    if (Option.contains(maybeOrder, -1)) violations.push(`${label} goes down from ${bounded(before.reference)} to ${bounded(after.reference)}`);
    const sameDownload = before.reference === after.reference && describeSource(before.source) === describeSource(after.source);
    const integrityOf = (version: PackageVersion) => Option.getOrElse(version.maybeIntegrity, () => "");
    if (sameDownload && integrityOf(before) !== integrityOf(after)) {
      violations.push(`${label} keeps ${bounded(after.reference)} but its integrity hash changed, so it downloads something else`);
    } else if (sameDownload && change.kind === "lockfile") {
      violations.push(`${label} keeps ${bounded(after.reference)} but the lockfile describes it differently, which an update never does`);
    }
  }

  if (Option.isSome(change.maybeAfter)) {
    const after = change.maybeAfter.value;
    const reference = `${bounded(after.name)}@${bounded(after.reference)}`;
    const elsewhere = () => Option.some(`${label} takes ${reference} from ${describeSource(after.source)}, not from a registry`);
    const maybeSourceViolation = PackageSource.$match(after.source, {
      Registry: ({ url }) => {
        const allowed = policy.allowedRegistries.length === 0 || policy.allowedRegistries.some((registry) => isUnderRegistry(url, registry));
        return allowed ? Option.none() : Option.some(`${label} downloads ${reference} from ${bounded(url)}, which policy.allowedRegistries doesn't list`);
      },
      AnyRegistry: () => Option.none(),
      Git: elsewhere,
      Tarball: elsewhere,
      LocalPath: elsewhere,
      Workspace: () => Option.none(),
      Unrecognized: () => Option.some(`${label} names ${reference}, a reference the workflow can't read`),
    });
    violations.push(...Option.toArray(maybeSourceViolation));
    if (!policy.allowPrerelease && Option.exists(semverOf(after), (parsed) => Option.isSome(parsed.maybePrerelease))) {
      violations.push(`${label} takes prerelease ${reference}, which policy.allowPrerelease disallows`);
    }
  }
  return violations;
};

/** The fields a pull request's title gave the task at intake: what it says the update is. */
type TitleClaim = Pick<DependencyUpdateFields, "dependencyName" | "fromVersion" | "toVersion" | "updateType">;

/** The words intake writes when a title names no version at that end. */
const UNNAMED_VERSIONS: ReadonlyArray<string> = ["unknown", "latest", "unpinned", "pinned", "current"];

const withoutRangePrefix = (text: string): string => text.trim().replace(/^[~^=v\s]+/, "");

/**
 * Whether a version the title names (`5`, `v5.x`, `5.1`, `5.1.2`, a digest) agrees with `text`, a file's version or
 * reference: equal, the same leading numbers, or, for a title that names no numbers, a part of it. Pure.
 */
export const versionAgrees = (claim: string, text: string): boolean => {
  const claimed = withoutRangePrefix(claim);
  if (claimed === withoutRangePrefix(text)) return true;
  const parts = claimed.replace(/\.x$/i, "").split(".");
  if (parts.length > 3 || !parts.every((part) => /^\d+$/.test(part))) return claimed.length > 0 && text.includes(claimed);
  return Option.exists(parseSemver(text), (parsed) => {
    const numbers = [parsed.major, parsed.minor, parsed.patch];
    return parts.every((part, index) => Option.contains(Arr.get(numbers, index), Number(part)));
  });
};

/**
 * Where the title and the files disagree on what the update is, each as an anomaly a person reads: the files win, and a
 * disagreement is never passed. A title that names no package (a group, lockfile maintenance) claims nothing. Pure.
 */
export const titleDisagreements = (input: { readonly title: TitleClaim; readonly changes: ReadonlyArray<PackageChange> }): ReadonlyArray<string> => {
  const { dependencyName, fromVersion, toVersion, updateType } = input.title;
  const namesNoPackage = updateType === "lockfileMaintenance" || (fromVersion === "unknown" && toVersion === "latest") || toVersion === "pinned";
  if (namesNoPackage) return [];
  const name = bounded(dependencyName);
  const named = input.changes.filter((change) => change.key === dependencyName || versionsOf(change).some((version) => version.name === dependencyName));
  if (named.length === 0) return [`the title names ${name}, but the pull request's dependency files don't change it`];
  const texts = (maybeVersion: Option.Option<PackageVersion>): ReadonlyArray<string> =>
    Option.match(maybeVersion, { onNone: () => [], onSome: (version) => [version.reference, ...Option.toArray(version.maybeVersion)] });
  const disagreements: Array<string> = [];
  const ends = [
    { claim: toVersion, end: "to", found: named.flatMap((change) => texts(change.maybeAfter)) },
    { claim: fromVersion, end: "from", found: named.flatMap((change) => texts(change.maybeBefore)) },
  ];
  for (const { claim, end, found } of ends) {
    if (UNNAMED_VERSIONS.includes(claim) || found.some((text) => versionAgrees(claim, text))) continue;
    const foundText = found.length === 0 ? "nothing" : Arr.dedupe(found).map(bounded).join(", ");
    disagreements.push(`the title says ${name} goes ${end} ${bounded(claim)}, but the files say ${foundText}`);
  }
  return disagreements;
};

export interface InvariantEvaluation {
  readonly violatesInvariant: boolean;
  readonly violations: ReadonlyArray<string>;
}

/**
 * Evaluates repository invariants for a Renovate dependency update PR. Pure and deterministic so every rule can be
 * audited and unit-tested independently of external services.
 *
 * Major version updates are intentionally NOT treated as invariant violations: automated consumer migration on major
 * bumps is the core purpose of `migrateConsumer`. What the update changes comes from its files (`changes`), never its
 * title. Invariants catch genuinely suspicious, off, or policy-violating signals before running CI:
 * - Blocked labels on the pull request (`policy.blockedLabels`) and an unexpected author (`policy.allowedPrAuthors`)
 * - Unexpected non-dependency files modified in the pull request (`changedFiles`)
 * - Dependency files whose change can't be read (`unreadable`): never passed
 * - Every changed package, direct or only in the lockfile, against `packageChangeViolations`
 * - Anomalies (`anomalies`), such as a title that disagrees with the files
 */
export const evaluateInvariants = (
  input: Pick<DependencyUpdateFields, "changedFiles" | "prAuthor" | "prLabels" | "anomalies" | "policy"> & {
    readonly changes: ReadonlyArray<PackageChange>;
    readonly unreadable: ReadonlyArray<string>;
  },
): InvariantEvaluation => {
  const violations: Array<string> = [];
  const { changedFiles, prAuthor, prLabels, anomalies, policy, changes, unreadable } = input;

  const blockedNormalized = new Set(policy.blockedLabels.map((label) => label.toLowerCase()));
  const matchedBlockedLabels = prLabels.filter((label) => blockedNormalized.has(label.toLowerCase()));
  if (matchedBlockedLabels.length > 0) {
    violations.push(`pull request carries blocked label(s): ${matchedBlockedLabels.join(", ")}`);
  }

  if (Option.isSome(prAuthor) && policy.allowedPrAuthors.length > 0 && !policy.allowedPrAuthors.includes(prAuthor.value)) {
    violations.push(`unexpected PR author "${prAuthor.value}" (allowed: ${policy.allowedPrAuthors.join(", ")})`);
  }

  const unexpectedFiles = changedFiles.filter((file) => !isAllowedDependencyFile(file, policy.allowedDependencyFiles));
  if (unexpectedFiles.length > 0) {
    violations.push(`unexpected non-dependency file(s) touched in Renovate PR: ${unexpectedFiles.map(bounded).join(", ")}`);
  }

  for (const reason of unreadable) {
    violations.push(reason);
  }

  for (const change of changes) {
    violations.push(...packageChangeViolations({ change, policy }));
  }

  for (const anomaly of anomalies) {
    violations.push(`flagged anomaly: ${anomaly}`);
  }

  return { violatesInvariant: violations.length > 0, violations };
};
