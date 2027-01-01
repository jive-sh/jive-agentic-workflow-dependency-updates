import { OutsideServiceUnavailable, Resources, type StepInput, Workflow } from "@jive-sh/workflow-platform";
import { Clock, Effect, Option, pipe } from "effect";
import { parsePullRequestDependencyMetadata } from "../event-mapper";
import { makeGitHostOperations, PULL_REQUESTS_RESOURCE, type PullRequestSummary } from "../git-host-operations";
import { CallRefused, endingUnlessOutage, refusedOutcome } from "../organization-calls";
import type { DependencyUpdateFields } from "../task";
import { ADOPTION_FILE, jsonFile, splitRepositorySlug, step } from "./shared";

/** The service a wait between two adoption checks names (`OutsideServiceUnavailable.service`). */
export const DOWNSTREAM_REPOSITORIES_SERVICE = "downstream repositories";

const HOUR_MS = 60 * 60 * 1000;
const DAY_MS = 24 * HOUR_MS;

/**
 * What is known of one consumer. None is ever proven to use the release yet: the git host's answers show no version on a
 * consumer's default branch, and how that proof is read is still to be decided.
 * - `pending`: it has an open pull request updating exactly this package.
 * - `unreachable`: the git host has no such repository for this workflow.
 * - `noEvidence`: it has no open update pull request, and nothing shows which version it uses. A merged update pull request
 *   is listed, but shows no version on its default branch; one closed without a merge is not evidence.
 */
interface DownstreamStatus {
  readonly repository: string;
  readonly status: "pending" | "unreachable" | "noEvidence";
  readonly openPullRequests: ReadonlyArray<number>;
  readonly mergedPullRequests: ReadonlyArray<number>;
}

/**
 * Step 8 — Track downstream adoption: checks each repository in `downstreamRepos` through `pullRequests.list` and says
 * what is known, never more. A pull request counts only when its title names exactly this package
 * (`parsePullRequestDependencyMetadata`, the parser intake uses).
 * - `adopted`: every listed consumer is proven to use the release, or the list is empty.
 * - `pending`: some consumers have an open update pull request and none is unknown; the task comes back here and is
 *   checked again every `adoptionWait.checkEveryHours`, waiting in between as an outside service that is not ready.
 * - `stillPending`: the same, once `adoptionWait.giveUpAfterDays` have passed since the first check.
 * - `unknown`: no list of consumers was given, or some consumer can't be reached or shows no evidence either way.
 */
export const trackDownstreamAdoption = step.code({
  ...Workflow.STEP_DEFAULTS,
  maybeActivity: Option.some({
    ...Workflow.ACTIVITY_DEFAULTS,
    title: "Track downstream adoption",
    description: "Say which downstream repositories are proven to use the release, which are still updating, and which can't be known.",
  }),
  endStates: ["adopted", "pending", "stillPending", "unknown", "refused"],
  access: {
    ...Workflow.NO_ACCESS,
    resources: [PULL_REQUESTS_RESOURCE],
    services: [Resources.Resources],
  },
  run: function* (input) {
    return yield* pipe(
      Effect.gen(() => trackDownstreamAdoptionRun(input)),
      endingUnlessOutage(refusedOutcome),
    );
  },
});

/** Whether a pull request updates exactly `trackedPackage`, read as intake reads a Renovate pull request. */
const isUpdateOf = (trackedPackage: string) => (pullRequest: PullRequestSummary) => {
  const { dependencyName } = parsePullRequestDependencyMetadata({ title: pullRequest.title, headBranch: pullRequest.head, labels: pullRequest.labels });
  return dependencyName === trackedPackage;
};

/** The consumer's open and merged pull requests updating exactly `trackedPackage`; any other is not about this release. */
const updatesOf = (pullRequests: ReadonlyArray<PullRequestSummary>, trackedPackage: string) => {
  const updates = pullRequests.filter(isUpdateOf(trackedPackage));
  return {
    open: updates.filter((pullRequest) => pullRequest.state === "open").map((pullRequest) => pullRequest.number),
    merged: updates.filter((pullRequest) => pullRequest.state === "merged").map((pullRequest) => pullRequest.number),
  };
};

const list = (repositories: ReadonlyArray<string>) => repositories.join(", ");

/** What each end of the step writes to `adoptionCheck`. */
const ADOPTION_CHECK_OF = { adopted: "proven", pending: "pending", stillPending: "pending", unknown: "unknown" } as const;

/** What `trackDownstreamAdoption` does; anything but an outage that stops it ends it as `refused` (`endingUnlessOutage`). */
const trackDownstreamAdoptionRun = function* ({ fields }: StepInput<DependencyUpdateFields>) {
  const trackedPackage = Option.getOrElse(fields.releasePackage, () => fields.dependencyName);
  const version = Option.getOrElse(fields.releaseVersion, () => fields.toVersion);
  const now = yield* Clock.currentTimeMillis;

  if (Option.isSome(fields.adoptionLastCheckedAt)) {
    const dueAt = fields.adoptionLastCheckedAt.value + fields.adoptionWait.checkEveryHours * HOUR_MS;
    if (now < dueAt) {
      return yield* Effect.fail(
        new OutsideServiceUnavailable({
          service: DOWNSTREAM_REPOSITORIES_SERVICE,
          reason: `${list(fields.pendingDownstreamRepos)} still had an open update of ${trackedPackage}; the next check is due at ${new Date(dueAt).toISOString()}`,
          retryAt: Option.some(dueAt),
        }),
      );
    }
  }

  if (Option.isNone(fields.downstreamRepos)) {
    const reason = `no list of consumers was given for ${fields.repository}, so no consumer of ${trackedPackage} ${version} can be checked.`;
    return pipe(
      Workflow.outcome("unknown"),
      Workflow.withFields({ adoptionCheck: "unknown" as const, adoptedDownstreamRepos: [], pendingDownstreamRepos: [], unknownDownstreamRepos: [] }),
      Workflow.withFiles([jsonFile(ADOPTION_FILE, { status: "unknown", repository: fields.repository, trackedPackage, releaseVersion: version, reason })]),
      Workflow.withNote(`Adoption unknown: ${reason}`),
    );
  }
  const consumers = fields.downstreamRepos.value;

  const resources = yield* Resources.Resources;
  const gitHost = makeGitHostOperations(resources);
  const statuses: Array<DownstreamStatus> = [];
  for (const downstream of consumers) {
    const maybeParts = splitRepositorySlug(downstream);
    if (Option.isNone(maybeParts)) {
      return yield* Effect.fail(new Error(`invalid downstream repository slug "${downstream}"; expected owner/name`));
    }
    const listAnswer = yield* gitHost.listPullRequests({
      organization: maybeParts.value.organization,
      repository: maybeParts.value.repository,
      maybeHead: Option.none(),
    });
    if (listAnswer.status === "refused") {
      return yield* Effect.fail(new CallRefused({ call: `pullRequests.list for ${downstream}`, reason: listAnswer.reason }));
    }
    if (listAnswer.status === "missing") {
      statuses.push({ repository: downstream, status: "unreachable", openPullRequests: [], mergedPullRequests: [] });
      continue;
    }
    const updates = updatesOf(listAnswer.resources, trackedPackage);
    statuses.push({
      repository: downstream,
      status: updates.open.length > 0 ? "pending" : "noEvidence",
      openPullRequests: updates.open,
      mergedPullRequests: updates.merged,
    });
  }

  const repositoriesWith = (...wanted: ReadonlyArray<DownstreamStatus["status"]>) =>
    statuses.filter((status) => wanted.includes(status.status)).map((status) => status.repository);
  const pending = repositoriesWith("pending");
  const unknown = repositoriesWith("unreachable", "noEvidence");
  const firstCheckedAt = Option.getOrElse(fields.adoptionFirstCheckedAt, () => now);
  const waitEndsAt = firstCheckedAt + fields.adoptionWait.giveUpAfterDays * DAY_MS;

  // Every consumer is pending or unknown, so only an empty list of consumers ends adopted.
  const endState = unknown.length > 0 ? "unknown" : pending.length === 0 ? "adopted" : now >= waitEndsAt ? "stillPending" : "pending";
  const counts = `${consumers.length} consumer(s) of ${trackedPackage} ${version}: 0 proven, ${pending.length} not yet, ${unknown.length} can't be known`;
  const note = {
    adopted: `Adopted: the list of consumers of ${trackedPackage} is empty, so no consumer has to take ${version}.`,
    pending: `Adoption pending: ${counts}; ${list(pending)} still have an open update, checked again every ${fields.adoptionWait.checkEveryHours} hours until ${new Date(waitEndsAt).toISOString()}.`,
    stillPending: `Adoption pending: ${counts}; ${list(pending)} still had an open update after ${fields.adoptionWait.giveUpAfterDays} days of checks, so the wait ended.`,
    unknown: `Adoption unknown: ${counts}; nothing shows which version ${list(unknown)} use${unknown.length === 1 ? "s" : ""}.`,
  }[endState];
  const report = {
    status: endState,
    repository: fields.repository,
    trackedPackage,
    releaseVersion: version,
    downstreamCount: consumers.length,
    adoptedCount: 0,
    pendingCount: pending.length,
    unknownCount: unknown.length,
    firstCheckedAt: new Date(firstCheckedAt).toISOString(),
    checkedAt: new Date(now).toISOString(),
    statuses,
  };

  return pipe(
    Workflow.outcome(endState),
    Workflow.withFields({
      adoptionCheck: ADOPTION_CHECK_OF[endState],
      adoptedDownstreamRepos: [],
      pendingDownstreamRepos: pending,
      unknownDownstreamRepos: unknown,
      adoptionFirstCheckedAt: Option.some(firstCheckedAt),
      adoptionLastCheckedAt: Option.some(now),
    }),
    Workflow.withFiles([jsonFile(ADOPTION_FILE, report)]),
    Workflow.withNote(note),
  );
};
