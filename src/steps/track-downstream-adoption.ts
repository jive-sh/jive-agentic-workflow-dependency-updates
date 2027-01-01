import { Resources, type StepInput, Workflow } from "@jive-sh/workflow-platform";
import { Effect, Option, pipe } from "effect";
import { makeGitHostOperations, PULL_REQUESTS_RESOURCE } from "../git-host-operations";
import { CallRefused, endingUnlessOutage, refusedOutcome } from "../organization-calls";
import type { DependencyUpdateFields } from "../task";
import { ADOPTION_FILE, jsonFile, splitRepositorySlug, step } from "./shared";

interface DownstreamStatus {
  readonly repository: string;
  readonly status: "adopted" | "pending-pr" | "unreachable";
  readonly openPullRequests: ReadonlyArray<number>;
}

/**
 * Step 8 — Track downstream adoption: inspects each repository listed in `downstreamRepos` via `pullRequests.list` to
 * see whether an update PR for this package is still open, records the adoption report in `adoption.json`, updates
 * `adoptedDownstreamRepos`, and ends `adopted`.
 */
export const trackDownstreamAdoption = step.code({
  ...Workflow.STEP_DEFAULTS,
  maybeActivity: Option.some({
    ...Workflow.ACTIVITY_DEFAULTS,
    title: "Track downstream adoption",
    description: "Check downstream repositories for pending or completed adoption of the released dependency update.",
  }),
  endStates: ["adopted", "refused"],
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

/** What `trackDownstreamAdoption` does; anything but an outage that stops it ends it as `refused` (`endingUnlessOutage`). */
const trackDownstreamAdoptionRun = function* ({ fields }: StepInput<DependencyUpdateFields>) {
  const trackedPackage = Option.getOrElse(fields.releasePackage, () => fields.dependencyName);
  const resources = yield* Resources.Resources;
  const gitHost = makeGitHostOperations(resources);
  const statuses: Array<DownstreamStatus> = [];
  const adoptedRepos: Array<string> = [];

  for (const downstream of fields.downstreamRepos) {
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
      statuses.push({ repository: downstream, status: "unreachable", openPullRequests: [] });
      continue;
    }

    const pendingPrs = listAnswer.resources
      .filter((pr) => pr.state === "open" && (pr.title.includes(trackedPackage) || pr.head.includes(trackedPackage)))
      .map((pr) => pr.number);

    if (pendingPrs.length > 0) {
      statuses.push({ repository: downstream, status: "pending-pr", openPullRequests: pendingPrs });
    } else {
      statuses.push({ repository: downstream, status: "adopted", openPullRequests: [] });
      adoptedRepos.push(downstream);
    }
  }

  const report = {
    repository: fields.repository,
    trackedPackage,
    releaseVersion: Option.getOrElse(fields.releaseVersion, () => fields.toVersion),
    downstreamCount: fields.downstreamRepos.length,
    adoptedCount: adoptedRepos.length,
    statuses,
  };

  const note =
    fields.downstreamRepos.length === 0
      ? `no downstream repositories configured for ${fields.repository}`
      : `tracked ${fields.downstreamRepos.length} downstream repo(s): ${adoptedRepos.length} adopted, ${fields.downstreamRepos.length - adoptedRepos.length} pending`;

  return pipe(
    Workflow.outcome("adopted"),
    Workflow.withFields({ adoptedDownstreamRepos: adoptedRepos }),
    Workflow.withFiles([jsonFile(ADOPTION_FILE, report)]),
    Workflow.withNote(note),
  );
};
