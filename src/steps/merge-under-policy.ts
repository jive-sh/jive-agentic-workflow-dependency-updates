import { Resources, type StepInput, Workflow } from "@jive-sh/workflow-platform";
import { Effect, Option, pipe, Result } from "effect";
import { type GitHostOperations, makeGitHostOperations, PULL_REQUESTS_RESOURCE } from "../git-host-operations";
import { CallRefused, endingUnlessOutage, refusedOutcome } from "../organization-calls";
import type { DependencyUpdateFields } from "../task";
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
  endStates: ["merged", "conflict", "notMergeable", "refused"],
  access: {
    ...Workflow.NO_ACCESS,
    resources: [PULL_REQUESTS_RESOURCE],
    services: [Resources.Resources],
  },
  run: function* (input) {
    return yield* pipe(
      Effect.gen(() => mergeUnderPolicyRun(input)),
      endingUnlessOutage(refusedOutcome),
    );
  },
});

/** What `mergeUnderPolicy` does; anything but an outage that stops it ends it as `refused` (`endingUnlessOutage`). */
const mergeUnderPolicyRun = function* ({ fields }: StepInput<DependencyUpdateFields>) {
  if (fields.invariantViolations.length > 0) {
    return yield* Effect.fail(new Error(`Refusing to merge PR #${fields.pullRequestNumber} with unresolved invariant violations`));
  }
  if (fields.policy.requireCleanChecks && (fields.ciRuns < 1 || Option.isSome(fields.ciFailureSummary))) {
    return yield* Effect.fail(new Error(`Refusing to merge PR #${fields.pullRequestNumber} without a passing CI run`));
  }

  const resources = yield* Resources.Resources;
  const gitHost = makeGitHostOperations(resources);
  // A merge whose answer was lost shows on the next run as the pull request already merged.
  const maybeMergedBefore = yield* mergedHead(gitHost);
  if (Option.isSome(maybeMergedBefore)) return mergedEarlier({ fields, head: maybeMergedBefore.value });

  const sent = yield* Effect.result(
    Effect.gen(() =>
      gitHost.pullRequest.merge({
        expectedHeadCommit: fields.headCommit,
        maybeMethod: Option.some(fields.policy.mergeMethod),
        maybeCommitTitle: Option.some(`chore(deps): update ${fields.dependencyName} to ${fields.toVersion} (#${fields.pullRequestNumber})`),
        maybeCommitMessage: Option.none(),
      }),
    ),
  );
  if (Result.isFailure(sent)) {
    if (sent.failure._tag !== "OutsideServiceUnavailable") return yield* Effect.fail(sent.failure);
    // No answer came back: the merge may have happened all the same.
    const maybeMergedNow = yield* mergedHead(gitHost);
    if (Option.isNone(maybeMergedNow)) return yield* Effect.fail(sent.failure);
    return mergedEarlier({ fields, head: maybeMergedNow.value });
  }
  const mergeAnswer = sent.success;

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
      return yield* Effect.fail(new CallRefused({ call: "pullRequests.merge", reason: mergeAnswer.reason }));
    case "missing":
      return yield* Effect.fail(new Error(`PR #${fields.pullRequestNumber} was missing`));
  }
};

/** The head the pull request was merged at, when it is merged; none while it is open or closed unmerged. */
const mergedHead = function* (gitHost: GitHostOperations) {
  const prAnswer = yield* gitHost.pullRequest.get();
  if (prAnswer.status === "refused") return yield* Effect.fail(new CallRefused({ call: "pullRequests.get", reason: prAnswer.reason }));
  if (prAnswer.status === "missing") return yield* Effect.fail(new Error("the pull request is missing"));
  return prAnswer.resource.state === "merged" ? Option.some(prAnswer.resource.headCommit) : Option.none<string>();
};

/**
 * The end for a pull request found merged without this run's merge answering, as after a lost answer: merged, when it was
 * merged at the head CI tested (the host gives no merge commit then); otherwise a conflict, since something else merged.
 */
const mergedEarlier = (input: { readonly fields: DependencyUpdateFields; readonly head: string }) => {
  const { fields, head } = input;
  if (head === fields.headCommit) {
    return pipe(
      Workflow.outcome("merged"),
      Workflow.withFields({ mergeCommit: Option.none() }),
      Workflow.withNote(`PR #${fields.pullRequestNumber} is already merged at the tested head ${head}; the answer to its merge was lost`),
    );
  }
  const reason = `PR #${fields.pullRequestNumber} was merged at ${head}, not at the head CI tested (${fields.headCommit})`;
  return pipe(Workflow.outcome("conflict"), Workflow.withFields({ escalationReason: Option.some(reason) }), Workflow.withNote(reason));
};
