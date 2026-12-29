import { Resources, Workflow } from "@jive-sh/workflow-platform";
import { Effect, Option, pipe } from "effect";
import { makeGitHostOperations, PULL_REQUESTS_RESOURCE } from "../git-host-operations";
import { step } from "./shared";

/**
 * Step 6 — Merge under repository policy: verifies clean CI and zero invariant violations, then merges the PR at the
 * exact tested `headCommit` using `policy.mergeMethod` via `gitHostPullRequestClient.merge`.
 * - `merged`: advances to `verifyRelease`
 * - `conflict`: head moved mid-flight or base branch diverged — records clear reason and routes to `explainAndEscalate`
 * - `notMergeable`: repository branch protection / merge policy refused — records clear reason and routes to `explainAndEscalate`
 */
export const mergeUnderPolicy = step.code({
  ...Workflow.STEP_DEFAULTS,
  maybeActivity: Option.some({
    ...Workflow.ACTIVITY_DEFAULTS,
    title: "Merge under repository policy",
    description: "Verify repository merge policy requirements and merge the tested pull request commit.",
    maybeQuestion: Option.some("Merged under policy?"),
    effects: [{ op: "action", resource: PULL_REQUESTS_RESOURCE, name: "merge" }],
  }),
  endStates: ["merged", "conflict", "notMergeable"],
  access: {
    ...Workflow.NO_ACCESS,
    resources: [PULL_REQUESTS_RESOURCE],
    services: [Resources.Resources],
  },
  run: function* ({ fields }) {
    if (fields.invariantViolations.length > 0) {
      return yield* Effect.fail(new Error(`Refusing to merge PR #${fields.pullRequestNumber} with unresolved invariant violations`));
    }
    if (fields.policy.requireCleanChecks && (fields.ciRuns < 1 || Option.isSome(fields.ciFailureSummary))) {
      return yield* Effect.fail(new Error(`Refusing to merge PR #${fields.pullRequestNumber} without a passing CI run`));
    }

    const resources = yield* Resources.Resources;
    const gitHost = makeGitHostOperations(resources);
    const mergeAnswer = yield* gitHost.pullRequest.merge({
      expectedHeadCommit: fields.headCommit,
      maybeMethod: Option.some(fields.policy.mergeMethod),
      maybeCommitTitle: Option.some(`chore(deps): update ${fields.dependencyName} to ${fields.toVersion} (#${fields.pullRequestNumber})`),
      maybeCommitMessage: Option.none(),
    });

    switch (mergeAnswer.status) {
      case "merged":
        return pipe(
          Workflow.outcome("merged"),
          Workflow.withFields({ mergeCommit: Option.some(mergeAnswer.commit) }),
          Workflow.withNote(`merged PR #${fields.pullRequestNumber} via ${fields.policy.mergeMethod} into ${fields.baseBranch} (${mergeAnswer.commit})`),
        );
      case "conflict": {
        const reason = `Merge conflict or head commit moved mid-flight for PR #${fields.pullRequestNumber} at ${fields.headCommit}: ${mergeAnswer.reason}`;
        return pipe(Workflow.outcome("conflict"), Workflow.withFields({ escalationReason: Option.some(reason) }), Workflow.withNote(reason));
      }
      case "notMergeable": {
        const reason = `Repository policy refused merge of PR #${fields.pullRequestNumber}: ${mergeAnswer.reason}`;
        return pipe(Workflow.outcome("notMergeable"), Workflow.withFields({ escalationReason: Option.some(reason) }), Workflow.withNote(reason));
      }
      case "refused":
        return yield* Effect.fail(new Error(`git-host refused pullRequests.merge: ${mergeAnswer.reason}`));
      case "missing":
        return yield* Effect.fail(new Error(`PR #${fields.pullRequestNumber} was missing`));
    }
  },
});
