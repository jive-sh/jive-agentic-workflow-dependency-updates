import { Resources, type StepInput, Workflow } from "@jive-sh/workflow-platform";
import { Effect, Option, pipe } from "effect";
import { CallRefused, endingUnlessOutage, refusedOutcome } from "../organization-calls";
import { makePackageRegistryClient, PACKAGE_REGISTRY_RESOURCE } from "../package-registry-client";
import type { DependencyUpdateFields } from "../task";
import { jsonFile, RELEASE_FILE, splitRepositorySlug, step } from "./shared";

/**
 * Step 7 — Verify release: says what is known about the release the merge made, and never more.
 * - `nothingToRelease`: the repository publishes no package (`policy.publishToRegistry` is false).
 * - `unknown`: the package is the one asked for and has a validated trusted publisher in this repository, but the package
 *   registry (`packages.get`) reports no versions, so nothing shows that the new version is out. Every publishing
 *   repository ends here until the registry can show versions, on purpose.
 * - `verified`: the exact version is proven published. No answer the registry gives today can prove it, so the step
 *   never ends here yet; the line exists for the proof to come.
 * - `refused`: the registry refused, holds no such package, answers for another package, or has no validated publisher
 *   for this repository.
 */
export const verifyRelease = step.code({
  ...Workflow.STEP_DEFAULTS,
  maybeActivity: Option.some({
    ...Workflow.ACTIVITY_DEFAULTS,
    title: "Verify release",
    description: "Say what is known about the merged repository's release: proven, unknown, or nothing to release.",
  }),
  endStates: ["verified", "nothingToRelease", "unknown", "refused"],
  access: {
    ...Workflow.NO_ACCESS,
    resources: [PACKAGE_REGISTRY_RESOURCE],
    services: [Resources.Resources],
  },
  run: function* (input) {
    return yield* pipe(
      Effect.gen(() => verifyReleaseRun(input)),
      endingUnlessOutage(refusedOutcome),
    );
  },
});

/** What `verifyRelease` does; anything but an outage that stops it ends it as `refused` (`endingUnlessOutage`). */
const verifyReleaseRun = function* ({ fields }: StepInput<DependencyUpdateFields>) {
  if (!fields.policy.publishToRegistry) {
    const reason = `${fields.repository} publishes no package, so the merge made no release to check.`;
    return pipe(
      Workflow.outcome("nothingToRelease"),
      Workflow.withFields({ releaseCheck: "nothingToRelease" as const }),
      Workflow.withFiles([jsonFile(RELEASE_FILE, { status: "nothingToRelease", repository: fields.repository, reason })]),
      Workflow.withNote(`Nothing to release: ${reason}`),
    );
  }

  const packageName = yield* Effect.fromOption(
    fields.releasePackage,
    () => new Error(`policy.publishToRegistry is true for ${fields.repository}, but task.fields.releasePackage is not set`),
  );
  const repoParts = yield* Effect.fromOption(
    splitRepositorySlug(fields.repository),
    () => new Error(`invalid repository slug "${fields.repository}"; expected owner/name`),
  );

  const resources = yield* Resources.Resources;
  const registry = makePackageRegistryClient(resources);
  const answer = yield* registry.getPackage(packageName);

  if (answer.status === "refused") {
    return yield* Effect.fail(new CallRefused({ call: `packages.get for ${packageName}`, reason: answer.reason }));
  }
  if (answer.status === "missing") {
    return yield* Effect.fail(new Error(`package ${packageName} was not found on package-registry`));
  }
  if (answer.resource.id !== packageName || answer.resource.name !== packageName) {
    return yield* Effect.fail(new Error(`the package registry answered for a different package (${answer.resource.name}) when asked for ${packageName}`));
  }

  const validatedPublishers = answer.resource.publishers.filter((publisher) => publisher.status === "validated");
  const hasPublisherInRepository = validatedPublishers.some(
    (publisher) =>
      publisher.repository.owner.toLowerCase() === repoParts.organization.toLowerCase() &&
      publisher.repository.name.toLowerCase() === repoParts.repository.toLowerCase(),
  );
  if (!hasPublisherInRepository) {
    return yield* Effect.fail(new Error(`package ${packageName} has no validated trusted publisher for ${fields.repository}`));
  }

  const version = Option.match(fields.releaseVersion, {
    onNone: () => "the new version",
    onSome: (releaseVersion) => `version ${releaseVersion}`,
  });
  const reason = `${packageName} is published from ${fields.repository} by a validated trusted publisher, but the package registry doesn't report which versions are published, so nothing shows that ${version} is out.`;
  const report = {
    status: "unknown",
    repository: fields.repository,
    packageName,
    access: answer.resource.access,
    ...Option.match(fields.releaseVersion, { onNone: () => ({}), onSome: (releaseVersion) => ({ releaseVersion }) }),
    ...Option.match(fields.mergeCommit, { onNone: () => ({}), onSome: (mergeCommit) => ({ mergeCommit }) }),
    validatedPublishers: validatedPublishers.length,
    reason,
  };

  return pipe(
    Workflow.outcome("unknown"),
    Workflow.withFields({ releaseCheck: "unknown" as const }),
    Workflow.withFiles([jsonFile(RELEASE_FILE, report)]),
    Workflow.withNote(`Release unknown: ${reason}`),
  );
};
