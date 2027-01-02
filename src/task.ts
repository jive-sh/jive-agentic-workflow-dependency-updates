import { TaskSchema } from "@jive-sh/workflow-platform";
import { Effect, Schema } from "effect";

/** Default maximum number of automated migration + CI retry cycles before escalating to Alex. */
export const DEFAULT_RETRY_BUDGET = 3;

export const UpdateType = Schema.Literals(["major", "minor", "patch", "digest", "pin", "lockfileMaintenance"]);
export type UpdateType = typeof UpdateType.Type;

export const MergeMethod = Schema.Literals(["squash", "merge", "rebase"]);
export type MergeMethod = typeof MergeMethod.Type;

/** Default dependency manifest/lockfile basenames expected in an unmigrated Renovate PR. */
export const DEFAULT_ALLOWED_DEPENDENCY_FILES: ReadonlyArray<string> = [
  "package.json",
  "bun.lock",
  "bun.lockb",
  "package-lock.json",
  "pnpm-lock.yaml",
  "pnpm-workspace.yaml",
  "yarn.lock",
  "npm-shrinkwrap.json",
  "Cargo.toml",
  "Cargo.lock",
  "go.mod",
  "go.sum",
  "pyproject.toml",
  "uv.lock",
  "poetry.lock",
  "Dockerfile",
  ".nvmrc",
  ".node-version",
  ".tool-versions",
];

/** Default git-host PR author logins trusted for Renovate updates. Organizations using a custom bot identity should supply it in `policy.allowedPrAuthors` at runtime. */
export const DEFAULT_ALLOWED_PR_AUTHORS: ReadonlyArray<string> = ["renovate[bot]", "renovate"];
export const DEFAULT_ALLOWED_REGISTRIES: ReadonlyArray<string> = ["https://registry.npmjs.org"];
export const DEFAULT_BLOCKED_LABELS: ReadonlyArray<string> = ["do-not-merge", "hold"];

/**
 * Repository-level invariant and merge policy applied to a dependency update PR.
 * Note: major version bumps are intentionally allowed to flow into CI and `migrateConsumer` — automated major
 * consumer migration is a primary purpose of this workflow.
 */
export const RepositoryPolicy = Schema.Struct({
  mergeMethod: MergeMethod,
  requireCleanChecks: Schema.Boolean,
  allowPrerelease: Schema.Boolean,
  blockedPackages: Schema.Array(Schema.NonEmptyString),
  pinnedPackages: Schema.Array(Schema.NonEmptyString),
  blockedLabels: Schema.Array(Schema.NonEmptyString),
  allowedDependencyFiles: Schema.Array(Schema.NonEmptyString),
  allowedPrAuthors: Schema.Array(Schema.NonEmptyString),
  allowedRegistries: Schema.Array(Schema.NonEmptyString),
  requiredChecks: Schema.Array(Schema.NonEmptyString),
  publishToRegistry: Schema.Boolean,
});
export type RepositoryPolicy = typeof RepositoryPolicy.Type;

export const DEFAULT_REPOSITORY_POLICY: RepositoryPolicy = {
  mergeMethod: "squash",
  requireCleanChecks: true,
  allowPrerelease: false,
  blockedPackages: [],
  pinnedPackages: [],
  blockedLabels: [...DEFAULT_BLOCKED_LABELS],
  allowedDependencyFiles: [...DEFAULT_ALLOWED_DEPENDENCY_FILES],
  allowedPrAuthors: [...DEFAULT_ALLOWED_PR_AUTHORS],
  allowedRegistries: [...DEFAULT_ALLOWED_REGISTRIES],
  requiredChecks: [],
  publishToRegistry: false,
};

const NonNegativeInt = Schema.Int.check(Schema.isGreaterThanOrEqualTo(0));
const PositiveInt = Schema.Int.check(Schema.isGreaterThanOrEqualTo(1));

/**
 * What `verifyRelease` found out about the release:
 * - `notChecked`: the step hasn't run.
 * - `proven`: the exact version is published by the repository's validated publisher.
 * - `unknown`: nothing proves the release; today the package registry reports no versions, so every release ends here.
 * - `nothingToRelease`: the repository publishes no package (`policy.publishToRegistry` is false).
 */
export const ReleaseCheck = Schema.Literals(["notChecked", "proven", "unknown", "nothingToRelease"]);
export type ReleaseCheck = typeof ReleaseCheck.Type;

/**
 * What `trackDownstreamAdoption` found out about the consumers:
 * - `notChecked`: the step hasn't run.
 * - `proven`: every listed consumer is proven to use the release, or the list is empty.
 * - `pending`: some consumers have an open update pull request for exactly this package and none is unknown.
 * - `unknown`: no list of consumers was given, or some consumer can't be reached or shows no evidence either way.
 */
export const AdoptionCheck = Schema.Literals(["notChecked", "proven", "pending", "unknown"]);
export type AdoptionCheck = typeof AdoptionCheck.Type;

const PositiveNumber = Schema.Finite.check(Schema.isGreaterThan(0));

/** How often pending consumers are checked again, and after how long the wait ends with them still pending. */
export const AdoptionWait = Schema.Struct({ checkEveryHours: PositiveNumber, giveUpAfterDays: PositiveNumber });
export type AdoptionWait = typeof AdoptionWait.Type;

/** Check every 6 hours, for at most 7 days. An organization sets its own through the event mapper's `adoptionWait`. */
export const DEFAULT_ADOPTION_WAIT: AdoptionWait = { checkEveryHours: 6, giveUpAfterDays: 7 };

/** A commit `migrateConsumer` made on the pull request's branch: the head it was made on, and when it was recorded, in unix milliseconds. */
export const RepairCommit = Schema.Struct({ commit: Schema.NonEmptyString, onHead: Schema.NonEmptyString, recordedAt: NonNegativeInt });
export type RepairCommit = typeof RepairCommit.Type;

/**
 * What the task's own repair commits left at one path that is no dependency file: the SHA-256 of the bytes they wrote, in
 * hex, or none where they deleted it.
 */
export const RepairedSourceFile = Schema.Struct({ path: Schema.NonEmptyString, sha256: Schema.OptionFromOptionalKey(Schema.NonEmptyString) });
export type RepairedSourceFile = typeof RepairedSourceFile.Type;

/**
 * One Renovate dependency update pull request tracked from evaluation through either escalation or release + downstream
 * adoption. Retry tracking (`migrationAttempts`, `ciRuns`, `retryBudget`) lives explicitly on the task so the BPMN
 * `Check retry budget` step and `Retry budget available?` decision own the retry loop without platform limits.
 */
export const dependencyUpdateTask = TaskSchema.makeWithFiles({
  fields: Schema.Struct({
    /** Repository slug (`owner/name`) where Renovate opened the PR. */
    repository: Schema.NonEmptyString,
    /** Pull request number on the git host. */
    pullRequestNumber: PositiveInt,
    /** Branch created by Renovate (and updated by consumer migrations). */
    headBranch: Schema.NonEmptyString,
    /** Full commit SHA at the PR head; updated whenever the migration agent commits. */
    headCommit: Schema.NonEmptyString,
    /** Target branch the PR merges into (for example, `main`). */
    baseBranch: Schema.NonEmptyString,
    /** Package name the pull request's title names (for example, `effect`); what the update changes comes from its files. */
    dependencyName: Schema.NonEmptyString,
    /** Current version or range before the update. */
    fromVersion: Schema.NonEmptyString,
    /** Proposed version or range opened by Renovate. */
    toVersion: Schema.NonEmptyString,
    /** Semantic category of the Renovate update (including `major`, which flows cleanly into CI + consumer migration). */
    updateType: UpdateType,
    /** Files touched by the Renovate PR prior to CI/migration; non-dependency files are flagged before CI runs. */
    changedFiles: Schema.Array(Schema.NonEmptyString).pipe(Schema.withDecodingDefaultKey(Effect.succeed([]))),
    /** Git-host author login that opened the PR (checked against `policy.allowedPrAuthors` when present). */
    prAuthor: Schema.OptionFromOptionalKey(Schema.NonEmptyString),
    /** Labels attached to the pull request on the git host (checked against `policy.blockedLabels`). */
    prLabels: Schema.Array(Schema.NonEmptyString).pipe(Schema.withDecodingDefaultKey(Effect.succeed([]))),
    /** Suspicious signals, such as a title that disagrees with the dependency files (`evaluateDependencyChange` adds those it finds). */
    anomalies: Schema.Array(Schema.NonEmptyString).pipe(Schema.withDecodingDefaultKey(Effect.succeed([]))),
    /** Explicit count of consumer migration commits applied so far by `migrateConsumer`. */
    migrationAttempts: NonNegativeInt.pipe(Schema.withDecodingDefaultKey(Effect.succeed(0))),
    /** The commits `migrateConsumer` made on the pull request's branch for this task, oldest first: only these heads are its own. */
    repairCommits: Schema.Array(RepairCommit).pipe(Schema.withDecodingDefaultKey(Effect.succeed([]))),
    /** What those commits left at each path that is no dependency file: the only such changes `evaluateDependencyChange` allows. */
    repairedSourceFiles: Schema.Array(RepairedSourceFile).pipe(Schema.withDecodingDefaultKey(Effect.succeed([]))),
    /** Explicit count of CI evaluations performed so far by `runCi`. */
    ciRuns: NonNegativeInt.pipe(Schema.withDecodingDefaultKey(Effect.succeed(0))),
    /** Explicit maximum number of migration + CI retry cycles allowed before escalating. */
    retryBudget: NonNegativeInt.pipe(Schema.withDecodingDefaultKey(Effect.succeed(DEFAULT_RETRY_BUDGET))),
    /** Repository invariant and merge policy governing this PR. */
    policy: RepositoryPolicy.pipe(Schema.withDecodingDefaultKey(Effect.succeed(DEFAULT_REPOSITORY_POLICY))),
    /** Package name published to the package registry by this repository, when applicable. */
    releasePackage: Schema.OptionFromOptionalKey(Schema.NonEmptyString),
    /** Expected or verified release version published after merge, when applicable. */
    releaseVersion: Schema.OptionFromOptionalKey(Schema.NonEmptyString),
    /**
     * Downstream repositories (`owner/name`) expected to adopt the released update. Absent means nobody gave the list, so
     * adoption can't be known; an empty list says the release has no consumers.
     */
    downstreamRepos: Schema.OptionFromOptionalKey(Schema.Array(Schema.NonEmptyString)),
    /** How often `trackDownstreamAdoption` checks pending consumers again, and for how long at most. */
    adoptionWait: AdoptionWait.pipe(Schema.withDecodingDefaultKey(Effect.succeed(DEFAULT_ADOPTION_WAIT))),
    /** Invariant violations recorded by `evaluateDependencyChange`. */
    invariantViolations: Schema.Array(Schema.NonEmptyString).pipe(Schema.withDecodingDefaultKey(Effect.succeed([]))),
    /** Summary of the most recent CI failure recorded by `runCi`. */
    ciFailureSummary: Schema.OptionFromOptionalKey(Schema.NonEmptyString),
    /** Reason recorded when routing to `explainAndEscalate`. */
    escalationReason: Schema.OptionFromOptionalKey(Schema.NonEmptyString),
    /** External reference (for example, PR comment URL or ID) for the escalation posted for Alex. */
    escalationReference: Schema.OptionFromOptionalKey(Schema.NonEmptyString),
    /** Commit SHA produced when `mergeUnderPolicy` merges the PR. */
    mergeCommit: Schema.OptionFromOptionalKey(Schema.NonEmptyString),
    /** What `verifyRelease` found out about the release (`ReleaseCheck`). */
    releaseCheck: ReleaseCheck.pipe(Schema.withDecodingDefaultKey(Effect.succeed("notChecked" as const))),
    /** What `trackDownstreamAdoption` found out about the consumers (`AdoptionCheck`). */
    adoptionCheck: AdoptionCheck.pipe(Schema.withDecodingDefaultKey(Effect.succeed("notChecked" as const))),
    /** Downstream repositories proven to have adopted the update. */
    adoptedDownstreamRepos: Schema.Array(Schema.NonEmptyString).pipe(Schema.withDecodingDefaultKey(Effect.succeed([]))),
    /** Downstream repositories with an open pull request updating exactly this package: not yet adopted. */
    pendingDownstreamRepos: Schema.Array(Schema.NonEmptyString).pipe(Schema.withDecodingDefaultKey(Effect.succeed([]))),
    /** Downstream repositories whose adoption can't be known: unreachable, or with no evidence either way. */
    unknownDownstreamRepos: Schema.Array(Schema.NonEmptyString).pipe(Schema.withDecodingDefaultKey(Effect.succeed([]))),
    /** When `trackDownstreamAdoption` first checked the consumers, in unix milliseconds: the start of its wait. */
    adoptionFirstCheckedAt: Schema.OptionFromOptionalKey(NonNegativeInt),
    /** When `trackDownstreamAdoption` last checked the consumers, in unix milliseconds. */
    adoptionLastCheckedAt: Schema.OptionFromOptionalKey(NonNegativeInt),
  }),
  files: ["evaluation.json", "ci-report.json", "migration.json", "escalation.json", "release.json", "adoption.json"],
});

export type DependencyUpdateFields = typeof dependencyUpdateTask.fields.Type;
export type DependencyUpdateEncoded = typeof dependencyUpdateTask.fields.Encoded;
