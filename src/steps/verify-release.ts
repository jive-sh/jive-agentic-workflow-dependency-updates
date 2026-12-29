import { Resources, Workflow } from "@jive-sh/workflow-platform";
import { Effect, Option, pipe } from "effect";
import { makePackageRegistryClient, PACKAGE_REGISTRY_RESOURCE } from "../package-registry-client";
import { jsonFile, RELEASE_FILE, splitRepositorySlug, step } from "./shared";

/**
 * Step 7 — Verify release: for repositories that publish to the package registry (`policy.publishToRegistry`), verifies
 * the package record and validated trusted publisher via `package-registry` (`packages.get`). For non-publishing
 * repositories, records a skipped verification report and advances cleanly.
 */
export const verifyRelease = step.code({
  ...Workflow.STEP_DEFAULTS,
  maybeActivity: Option.some({
    ...Workflow.ACTIVITY_DEFAULTS,
    title: "Verify release",
    description: "Confirm that the merged repository release is published and backed by a validated package-registry publisher.",
  }),
  endStates: ["verified"],
  access: {
    ...Workflow.NO_ACCESS,
    resources: [PACKAGE_REGISTRY_RESOURCE],
    services: [Resources.Resources],
  },
  run: function* ({ fields }) {
    if (!fields.policy.publishToRegistry) {
      const report = {
        status: "skipped",
        repository: fields.repository,
        reason: "policy.publishToRegistry is false; no package registry release to verify",
      };
      return pipe(
        Workflow.outcome("verified"),
        Workflow.withFields({ releaseVerified: true }),
        Workflow.withFiles([jsonFile(RELEASE_FILE, report)]),
        Workflow.withNote(`release verification skipped for non-publishing repository ${fields.repository}`),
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

    if (answer.status !== "found") {
      return yield* Effect.fail(
        new Error(
          answer.status === "refused"
            ? `package-registry refused packages.get for ${packageName}: ${answer.reason}`
            : `package ${packageName} was not found on package-registry`,
        ),
      );
    }

    const maybeMatchingPublisher = Option.fromUndefinedOr(
      answer.resource.publishers.find(
        (publisher) =>
          publisher.repository.owner.toLowerCase() === repoParts.organization.toLowerCase() &&
          publisher.repository.name.toLowerCase() === repoParts.repository.toLowerCase() &&
          publisher.status === "validated",
      ),
    );

    if (Option.isNone(maybeMatchingPublisher)) {
      return yield* Effect.fail(new Error(`package ${packageName} has no validated trusted publisher for ${fields.repository}`));
    }

    const versionLabel = Option.getOrElse(fields.releaseVersion, () => "latest");
    const report = {
      status: "verified",
      repository: fields.repository,
      packageName: answer.resource.name,
      access: answer.resource.access,
      releaseVersion: versionLabel,
      mergeCommit: Option.getOrElse(fields.mergeCommit, () => "unknown"),
      validatedPublishers: answer.resource.publishers.filter((publisher) => publisher.status === "validated").length,
    };

    return pipe(
      Workflow.outcome("verified"),
      Workflow.withFields({ releaseVerified: true }),
      Workflow.withFiles([jsonFile(RELEASE_FILE, report)]),
      Workflow.withNote(`verified release for ${answer.resource.name}@${versionLabel} (${fields.repository})`),
    );
  },
});
