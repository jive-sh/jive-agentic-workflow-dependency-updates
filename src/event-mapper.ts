import { type ResourceEventEnvelope, type ResourceEventMapper, withEventMapper, type Workflow } from "@jive-sh/workflow-platform";
import { Array as Arr, Option, Schema } from "effect";
import { gitHost, type PullRequestEventPayload } from "jive-resource-provider-git-host";
import { parseSemver } from "./invariants";
import {
  type AdoptionWait,
  DEFAULT_ADOPTION_WAIT,
  DEFAULT_REPOSITORY_POLICY,
  DEFAULT_RETRY_BUDGET,
  dependencyUpdateTask,
  type RepositoryPolicy,
  type UpdateType,
} from "./task";

/** Compiled start event ID corresponding to the BPMN `renovateOpensPr` task start event. */
export const DEPENDENCY_UPDATES_START_EVENT_ID = "task" as const;

/** Resource provider kind bound to the `renovateOpensPr` start event (`git-host`). */
export const DEPENDENCY_UPDATES_PROVIDER = gitHost.kind;

/** Resource type on `git-host` whose lifecycle events trigger this workflow (`repository`). */
export const DEPENDENCY_UPDATES_RESOURCE_TYPE = "repository" as const satisfies keyof typeof gitHost.resourceTypes;

/** Typed `git-host.repository` event names accepted by the `renovateOpensPr` start event. */
export const DEPENDENCY_UPDATES_EVENT_TYPES = ["pull_request.opened", "pull_request.synchronize"] as const satisfies ReadonlyArray<
  keyof typeof gitHost.resourceTypes.repository.events
>;

/** Default head branch prefixes identifying automated Renovate dependency update PRs. */
export const DEFAULT_DEPENDENCY_BRANCH_PREFIXES: ReadonlyArray<string> = ["renovate/"];

/**
 * Configuration for mapping `git-host.repository` pull request events into `dependencyUpdateTask` fields.
 * Organizations running a custom Renovate bot login or branch prefix spread `DEFAULT_PULL_REQUEST_EVENT_MAPPER_CONFIG`
 * and override `policy` / `branchPrefixes` when binding the workflow.
 */
export interface PullRequestEventMapperConfig {
  /** Repository invariant and merge policy embedded on created tasks. */
  readonly policy: RepositoryPolicy;
  /** Head branch prefixes that identify dependency update PRs. An empty array accepts any branch name. */
  readonly branchPrefixes: ReadonlyArray<string>;
  /**
   * When true, PRs whose author is outside `policy.allowedPrAuthors` (when non-empty) are ignored at intake.
   * When false, branch-matching PRs from any author start a task so `evaluateDependencyChange` can audit and escalate.
   */
  readonly filterByAllowedAuthors: boolean;
  /** Maximum number of automated consumer migration + CI retry cycles allowed per task. */
  readonly retryBudget: number;
  /** How often pending consumers are checked again after a release, and for how long at most (default: every 6 hours, for 7 days). */
  readonly adoptionWait: AdoptionWait;
}

export const DEFAULT_PULL_REQUEST_EVENT_MAPPER_CONFIG: PullRequestEventMapperConfig = {
  policy: DEFAULT_REPOSITORY_POLICY,
  branchPrefixes: DEFAULT_DEPENDENCY_BRANCH_PREFIXES,
  filterByAllowedAuthors: true,
  retryBudget: DEFAULT_RETRY_BUDGET,
  adoptionWait: DEFAULT_ADOPTION_WAIT,
};

/** Dependency update metadata extracted from a pull request's title, head branch, and labels. */
export interface ParsedDependencyUpdateMetadata {
  readonly dependencyName: string;
  readonly fromVersion: string;
  readonly toVersion: string;
  readonly updateType: UpdateType;
}

const NonBlankString = Schema.Trim.check(Schema.isMinLength(1));
const RepositorySlug = NonBlankString.check(Schema.isPattern(/^[^/\s]+\/[^/\s]+$/));
const PositiveInt = Schema.Int.check(Schema.isGreaterThanOrEqualTo(1));

const PullRequestEventPayloadSchema = Schema.Struct({
  repository: RepositorySlug,
  prNumber: PositiveInt,
  title: NonBlankString,
  author: NonBlankString,
  baseBranch: NonBlankString,
  headBranch: NonBlankString,
  headSha: NonBlankString,
  url: NonBlankString,
  labels: Schema.Array(Schema.String),
  draft: Schema.Boolean,
});

const decodePullRequestPayload = Schema.decodeUnknownOption(PullRequestEventPayloadSchema);
const decodeTaskFields = Schema.decodeUnknownOption(dependencyUpdateTask.fields);

const CONVENTIONAL_PREFIX = /^[a-z][a-z0-9-]*(?:\([^)]*\))?!?:\s*/i;
const MAJOR_TITLE_SUFFIX = /\s*\(\s*major\s*\)\s*$/i;
const DIGEST_PATTERN =
  /^update\s+(?:(?:dependency|devdependency|action|docker\s+tag|docker\s+image|package|module|crate)\s+)?([^\s]+)(?:\s+(?:docker|action|container|image))?\s+digest\s+to\s+([^\s]+)$/i;
const PIN_SINGLE_PATTERN = /^pin\s+(?:(?:dependency|devdependency|dependencies|action|docker\s+tag|package|module|crate)\s+)?([^\s]+)\s+to\s+([^\s]+)$/i;
const FROM_TO_PATTERN =
  /^(?:update|bump)\s+(?:(?:dependency|devdependency|package|module|crate)\s+)?([^\s]+)(?:\s+(?:action|docker\s+tag|monorepo|package))?\s+from\s+([^\s]+)\s+to\s+([^\s]+)$/i;
const TO_VERSION_PATTERN =
  /^(?:update|bump)\s+(?:(?:dependency|devdependency|package|module|crate)\s+)?([^\s]+)(?:\s+(?:action|docker\s+tag|monorepo|package))?\s+to\s+([^\s]+)$/i;
const MAJOR_ONLY_VERSION_PATTERN = /^v?\d+(?:\.x)?$/i;

const normalizeVersionToken = (raw: string): string => {
  const trimmed = raw.trim();
  return /^v\d/i.test(trimmed) ? trimmed.slice(1) : trimmed;
};

const matchGroup = (match: RegExpExecArray, index: number): Option.Option<string> =>
  Option.filter(
    Option.flatMap(Arr.get(match, index), (value) => Option.fromUndefinedOr(value)),
    (value) => value.trim().length > 0,
  );

const inferSemverUpdateType = (
  fromVersion: string,
  toVersion: string,
  hints: { readonly hasMajorHint: boolean; readonly hasPatchHint: boolean },
): UpdateType => {
  const maybeFrom = parseSemver(fromVersion);
  const maybeTo = parseSemver(toVersion);
  if (Option.isSome(maybeFrom) && Option.isSome(maybeTo)) {
    if (maybeTo.value.major > maybeFrom.value.major) return "major";
    if (maybeTo.value.major === maybeFrom.value.major && maybeTo.value.minor > maybeFrom.value.minor) return "minor";
    if (maybeTo.value.major === maybeFrom.value.major && maybeTo.value.minor === maybeFrom.value.minor && maybeTo.value.patch > maybeFrom.value.patch) {
      return "patch";
    }
  }
  if (hints.hasMajorHint) return "major";
  if (hints.hasPatchHint) return "patch";
  return "minor";
};

const fallbackDependencyName = (headBranch: string, cleanSubject: string): string => {
  const strippedBranch = headBranch.replace(/^[^/]+\//, "").trim();
  if (strippedBranch.length > 0) return strippedBranch;
  return cleanSubject.length > 0 ? cleanSubject : "dependencies";
};

/**
 * Pure parser deriving `dependencyName`, `fromVersion`, `toVersion`, and `updateType` from a Renovate PR's title,
 * head branch, and labels.
 */
export const parsePullRequestDependencyMetadata = (input: {
  readonly title: string;
  readonly headBranch: string;
  readonly labels: ReadonlyArray<string>;
}): ParsedDependencyUpdateMetadata => {
  const subject = input.title.trim().replace(CONVENTIONAL_PREFIX, "").trim();
  const hasMajorTitleHint = MAJOR_TITLE_SUFFIX.test(subject);
  const cleanSubject = subject.replace(MAJOR_TITLE_SUFFIX, "").trim();
  const branchLower = input.headBranch.trim().toLowerCase();
  const labelsLower = input.labels.map((label) => label.trim().toLowerCase());

  const hasMajorHint = hasMajorTitleHint || /(?:^|\/)major(?:-|\/|$)/.test(branchLower) || labelsLower.some((label) => /^(?:type:|update:)?major$/.test(label));
  const hasMinorHint = /(?:^|\/|-)minor(?:-|\/|$)/.test(branchLower) || labelsLower.some((label) => /^(?:type:|update:)?minor$/.test(label));
  const hasPatchHint = !hasMinorHint && (/(?:^|\/|-)patch(?:-|\/|$)/.test(branchLower) || labelsLower.some((label) => /^(?:type:|update:)?patch$/.test(label)));

  if (/^lock\s*file\s+maintenance$/i.test(cleanSubject) || branchLower.endsWith("/lockfile-maintenance") || branchLower === "lockfile-maintenance") {
    return {
      dependencyName: "lockfile-maintenance",
      fromVersion: "current",
      toVersion: "latest",
      updateType: "lockfileMaintenance",
    };
  }

  const maybeDigest = Option.flatMap(Option.fromNullOr(DIGEST_PATTERN.exec(cleanSubject)), (match) =>
    Option.all({ dependencyName: matchGroup(match, 1), toVersion: matchGroup(match, 2) }),
  );
  if (Option.isSome(maybeDigest)) {
    return {
      dependencyName: maybeDigest.value.dependencyName.trim(),
      fromVersion: "unknown",
      toVersion: maybeDigest.value.toVersion.trim(),
      updateType: "digest",
    };
  }

  const maybeSinglePin = Option.flatMap(Option.fromNullOr(PIN_SINGLE_PATTERN.exec(cleanSubject)), (match) =>
    Option.all({ dependencyName: matchGroup(match, 1), toVersion: matchGroup(match, 2) }),
  );
  if (Option.isSome(maybeSinglePin)) {
    return {
      dependencyName: maybeSinglePin.value.dependencyName.trim(),
      fromVersion: "unpinned",
      toVersion: normalizeVersionToken(maybeSinglePin.value.toVersion),
      updateType: "pin",
    };
  }

  if (/^pin\s+dependencies\b/i.test(cleanSubject) || /(?:^|\/)pin-dependencies\b/.test(branchLower)) {
    return {
      dependencyName: "dependencies",
      fromVersion: "unpinned",
      toVersion: "pinned",
      updateType: "pin",
    };
  }

  const maybeFromTo = Option.flatMap(Option.fromNullOr(FROM_TO_PATTERN.exec(cleanSubject)), (match) =>
    Option.all({
      dependencyName: matchGroup(match, 1),
      fromVersion: matchGroup(match, 2),
      toVersion: matchGroup(match, 3),
    }),
  );
  if (Option.isSome(maybeFromTo)) {
    const fromVersion = normalizeVersionToken(maybeFromTo.value.fromVersion);
    const toVersion = normalizeVersionToken(maybeFromTo.value.toVersion);
    return {
      dependencyName: maybeFromTo.value.dependencyName.trim(),
      fromVersion,
      toVersion,
      updateType: inferSemverUpdateType(fromVersion, toVersion, { hasMajorHint, hasPatchHint }),
    };
  }

  const maybeToVersion = Option.flatMap(Option.fromNullOr(TO_VERSION_PATTERN.exec(cleanSubject)), (match) =>
    Option.all({
      dependencyName: matchGroup(match, 1),
      toVersion: matchGroup(match, 2),
    }),
  );
  if (Option.isSome(maybeToVersion)) {
    const rawToVersion = maybeToVersion.value.toVersion.trim();
    const toVersion = normalizeVersionToken(rawToVersion);
    const isMajorOnlyTarget = MAJOR_ONLY_VERSION_PATTERN.test(rawToVersion);
    return {
      dependencyName: maybeToVersion.value.dependencyName.trim(),
      fromVersion: "unknown",
      toVersion,
      updateType: hasMajorHint || isMajorOnlyTarget ? "major" : hasPatchHint ? "patch" : "minor",
    };
  }

  return {
    dependencyName: fallbackDependencyName(input.headBranch, cleanSubject),
    fromVersion: "unknown",
    toVersion: "latest",
    updateType: hasMajorHint ? "major" : hasPatchHint ? "patch" : "minor",
  };
};

const isSupportedEventType = (eventType: string): boolean => DEPENDENCY_UPDATES_EVENT_TYPES.some((allowed) => allowed === eventType);

const matchesBranchPrefixes = (headBranch: string, branchPrefixes: ReadonlyArray<string>): boolean => {
  if (branchPrefixes.length === 0) return true;
  const normalizedBranch = headBranch.toLowerCase();
  return branchPrefixes.some((prefix) => normalizedBranch.startsWith(prefix.toLowerCase()));
};

const matchesAllowedAuthor = (author: string, config: PullRequestEventMapperConfig): boolean => {
  if (!config.filterByAllowedAuthors) return true;
  if (config.policy.allowedPrAuthors.length === 0) return true;
  return config.policy.allowedPrAuthors.includes(author);
};

/**
 * Builds a pure `@jive-sh/workflow-platform` `ResourceEventMapper` binding `git-host.repository`
 * `pull_request.opened` and `pull_request.synchronize` envelopes to `dependencyUpdateTask` fields.
 *
 * Returns `Option.none()` to cleanly ignore:
 * - Events from other providers, resource types, or unsupported event types
 * - Malformed payloads failing `PullRequestEventPayload` validation
 * - Draft pull requests (`draft === true`)
 * - Pull requests outside the configured `branchPrefixes` or `policy.allowedPrAuthors`
 */
export const makePullRequestEventMapper =
  (config: PullRequestEventMapperConfig = DEFAULT_PULL_REQUEST_EVENT_MAPPER_CONFIG): ResourceEventMapper =>
  (event: ResourceEventEnvelope): Option.Option<Readonly<Record<string, unknown>>> => {
    if (event.provider !== DEPENDENCY_UPDATES_PROVIDER) return Option.none();
    if (event.resourceType !== DEPENDENCY_UPDATES_RESOURCE_TYPE) return Option.none();
    if (!isSupportedEventType(event.eventType)) return Option.none();

    const maybePayload = decodePullRequestPayload(event.payload);
    if (Option.isNone(maybePayload)) return Option.none();

    const payload: PullRequestEventPayload = {
      ...maybePayload.value,
      labels: [...maybePayload.value.labels],
    };
    if (payload.draft) return Option.none();
    if (!matchesBranchPrefixes(payload.headBranch, config.branchPrefixes)) return Option.none();
    if (!matchesAllowedAuthor(payload.author, config)) return Option.none();

    const prLabels = payload.labels.map((label) => label.trim()).filter((label) => label.length > 0);
    const metadata = parsePullRequestDependencyMetadata({
      title: payload.title,
      headBranch: payload.headBranch,
      labels: prLabels,
    });

    const rawFields: Readonly<Record<string, unknown>> = {
      repository: payload.repository,
      pullRequestNumber: payload.prNumber,
      headBranch: payload.headBranch,
      headCommit: payload.headSha,
      baseBranch: payload.baseBranch,
      dependencyName: metadata.dependencyName,
      fromVersion: metadata.fromVersion,
      toVersion: metadata.toVersion,
      updateType: metadata.updateType,
      prAuthor: payload.author,
      prLabels,
      policy: config.policy,
      retryBudget: Math.max(0, Math.trunc(config.retryBudget)),
      adoptionWait: config.adoptionWait,
    };

    return Option.isSome(decodeTaskFields(rawFields)) ? Option.some(rawFields) : Option.none();
  };

/** Default generic `ResourceEventMapper` for `git-host.repository` Renovate pull request events. */
export const mapPullRequestEvent: ResourceEventMapper = makePullRequestEventMapper(DEFAULT_PULL_REQUEST_EVENT_MAPPER_CONFIG);

/**
 * Attaches the `git-host.repository` pull request event mapper onto a compiled `dependencyUpdates` workflow's
 * `renovateOpensPr` (`task`) start event via `@jive-sh/workflow-platform`'s `withEventMapper`, preserving the
 * workflow's serialized graph unchanged.
 */
export const withDependencyUpdatesEventMapper = <W extends Pick<Workflow.WorkflowDefinition, "name" | "graph" | "eventMappers">>(
  workflow: W,
  config: PullRequestEventMapperConfig = DEFAULT_PULL_REQUEST_EVENT_MAPPER_CONFIG,
): W => withEventMapper(workflow, DEPENDENCY_UPDATES_START_EVENT_ID, makePullRequestEventMapper(config));
