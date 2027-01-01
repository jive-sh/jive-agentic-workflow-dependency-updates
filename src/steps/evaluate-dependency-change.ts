import { Resources, type StepInput, Workflow } from "@jive-sh/workflow-platform";
import { Array as Arr, Effect, Option, pipe } from "effect";
import { makeGitHostOperations, PULL_REQUESTS_RESOURCE } from "../git-host-operations";
import { CallRefused, endingUnlessOutage, refusedOutcome } from "../organization-calls";
import { evaluateInvariants } from "../invariants";
import type { DependencyUpdateFields } from "../task";
import { EVALUATION_FILE, jsonFile, step } from "./shared";

/**
 * Step 1 — Evaluate dependency change: reads live pull request metadata (`author`, `labels`, `headCommit`) and changed
 * files (`pullRequests.files`) from `git-host`, checks for genuinely suspicious, off, or policy-violating signals
 * before running CI, and routes to `violatesInvariant` ("Yes") or `invariantSatisfied` ("No"). Major version bumps are
 * intentionally allowed so they flow cleanly into CI and `migrateConsumer`.
 */
export const evaluateDependencyChange = step.code({
  ...Workflow.STEP_DEFAULTS,
  maybeActivity: Option.some({
    ...Workflow.ACTIVITY_DEFAULTS,
    title: "Evaluate dependency change",
    description: "Inspect the pull request metadata and changed files for suspicious signals or policy violations before running CI.",
    maybeQuestion: Option.some("Violates invariant?"),
  }),
  endStates: ["violatesInvariant", "invariantSatisfied", "refused"],
  access: {
    ...Workflow.NO_ACCESS,
    resources: [PULL_REQUESTS_RESOURCE],
    services: [Resources.Resources],
  },
  run: function* (input) {
    return yield* pipe(
      Effect.gen(() => evaluateDependencyChangeRun(input)),
      endingUnlessOutage(refusedOutcome),
    );
  },
});

/** What `evaluateDependencyChange` does; anything but an outage that stops it ends it as `refused` (`endingUnlessOutage`). */
const evaluateDependencyChangeRun = function* ({ fields }: StepInput<DependencyUpdateFields>) {
  const resources = yield* Resources.Resources;
  const gitHost = makeGitHostOperations(resources);

  const prAnswer = yield* gitHost.pullRequest.get();
  if (prAnswer.status === "refused") {
    return yield* Effect.fail(new CallRefused({ call: "pullRequests.get", reason: prAnswer.reason }));
  }
  if (prAnswer.status === "missing") {
    return yield* Effect.fail(new Error(`git-host could not find PR #${fields.pullRequestNumber}`));
  }

  const filesAnswer = yield* gitHost.pullRequest.files();
  if (filesAnswer.status === "refused") {
    return yield* Effect.fail(new CallRefused({ call: "pullRequests.files", reason: filesAnswer.reason }));
  }
  if (filesAnswer.status === "missing") {
    return yield* Effect.fail(new Error(`git-host could not list files for PR #${fields.pullRequestNumber}`));
  }

  const livePaths = filesAnswer.files.flatMap((file) => [file.path, ...Option.toArray(file.maybePreviousPath)]);
  const changedFiles = Arr.dedupe([...fields.changedFiles, ...livePaths]);
  const maybePrAuthor = Option.orElse(prAnswer.resource.maybeAuthor, () => fields.prAuthor);
  const prLabels = Arr.dedupe([...fields.prLabels, ...prAnswer.resource.labels]);
  const headCommit = filesAnswer.headCommit;

  const evaluation = evaluateInvariants({
    dependencyName: fields.dependencyName,
    targetPackageName: fields.targetPackageName,
    fromVersion: fields.fromVersion,
    toVersion: fields.toVersion,
    updateType: fields.updateType,
    changedFiles,
    prAuthor: maybePrAuthor,
    prLabels,
    sourceRegistry: fields.sourceRegistry,
    anomalies: fields.anomalies,
    policy: fields.policy,
  });

  const report = {
    repository: fields.repository,
    pullRequestNumber: fields.pullRequestNumber,
    headCommit,
    dependencyName: fields.dependencyName,
    targetPackageName: Option.getOrElse(fields.targetPackageName, () => fields.dependencyName),
    fromVersion: fields.fromVersion,
    toVersion: fields.toVersion,
    updateType: fields.updateType,
    author: Option.getOrElse(maybePrAuthor, () => "unknown"),
    labels: prLabels,
    changedFiles,
    violatesInvariant: evaluation.violatesInvariant,
    violations: evaluation.violations,
  };

  if (evaluation.violatesInvariant) {
    const summary = evaluation.violations.join("; ");
    return pipe(
      Workflow.outcome("violatesInvariant"),
      Workflow.withFields({
        headCommit,
        changedFiles,
        prAuthor: maybePrAuthor,
        prLabels,
        invariantViolations: [...evaluation.violations],
        escalationReason: Option.some(`Invariant violation: ${summary}`),
      }),
      Workflow.withFiles([jsonFile(EVALUATION_FILE, report)]),
      Workflow.withNote(`violates invariant: ${summary}`),
    );
  }

  return pipe(
    Workflow.outcome("invariantSatisfied"),
    Workflow.withFields({
      headCommit,
      changedFiles,
      prAuthor: maybePrAuthor,
      prLabels,
      invariantViolations: [],
    }),
    Workflow.withFiles([jsonFile(EVALUATION_FILE, report)]),
    Workflow.withNote(`invariants satisfied for ${fields.dependencyName} ${fields.fromVersion} -> ${fields.toVersion}`),
  );
};
