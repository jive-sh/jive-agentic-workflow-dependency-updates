import { FileStore, Resources, type StepInput, Workflow } from "@jive-sh/workflow-platform";
import { Effect, Option, pipe } from "effect";
import { makeGitHostOperations, PULL_REQUESTS_RESOURCE } from "../git-host-operations";
import { CallRefused, endingUnlessOutage } from "../organization-calls";
import type { DependencyUpdateFields } from "../task";
import { ESCALATION_FILE, jsonFile, MIGRATION_FILE, readOptionalTaskFile, step } from "./shared";

/** Formats the escalation explanation posted for Alex. Pure for deterministic testing. */
export const formatEscalationBody = (input: { readonly fields: DependencyUpdateFields; readonly maybeMigrationReport: Option.Option<string> }): string => {
  const { fields, maybeMigrationReport } = input;
  const headline = Option.getOrElse(fields.escalationReason, () => "Automated dependency update requires manual review");
  const lines: Array<string> = [
    `### Escalation for Alex: \`${fields.dependencyName}\` (${fields.fromVersion} -> ${fields.toVersion})`,
    "",
    `- **Repository**: \`${fields.repository}\` (PR #${fields.pullRequestNumber}, head \`${fields.headCommit}\`)`,
    `- **Update type**: \`${fields.updateType}\``,
    `- **Reason**: ${headline}`,
    `- **CI runs / migration attempts**: ${fields.ciRuns} CI run(s), ${fields.migrationAttempts}/${fields.retryBudget} migration attempt(s)`,
  ];

  if (fields.invariantViolations.length > 0) {
    lines.push("", "#### Invariant violations");
    for (const violation of fields.invariantViolations) {
      lines.push(`- ${violation}`);
    }
  }

  if (Option.isSome(fields.ciFailureSummary)) {
    lines.push("", "#### Latest CI failure", fields.ciFailureSummary.value);
  }

  if (Option.isSome(maybeMigrationReport)) {
    lines.push("", "#### Latest migration report", "```json", maybeMigrationReport.value.trim(), "```");
  }

  return lines.join("\n");
};

/**
 * Step 5 — Explain and escalate to Alex: synthesizes invariant violations, CI failure context, merge refusal/conflict,
 * and migration history, writes `escalation.json`, posts the explanation on the pull request via
 * `gitHostPullRequestClient.comment`, and ends `escalated`. Anything but an outage that stops it (the comment refused, the
 * pull request missing) still ends the task `escalated`, with a note saying the explanation was never posted and why.
 */
export const explainAndEscalate = step.code({
  ...Workflow.STEP_DEFAULTS,
  maybeActivity: Option.some({
    ...Workflow.ACTIVITY_DEFAULTS,
    title: "Explain and escalate to Alex",
    description: "Summarize invariant violations, merge blocks, or exhausted migration retries and post an escalation explanation for Alex.",
    effects: [{ op: "action", resource: PULL_REQUESTS_RESOURCE, name: "comment" }],
  }),
  endStates: ["escalated"],
  access: {
    ...Workflow.NO_ACCESS,
    resources: [PULL_REQUESTS_RESOURCE],
    services: [FileStore.FileStore, Resources.Resources],
  },
  run: function* (input) {
    return yield* pipe(
      Effect.gen(() => explainAndEscalateRun(input)),
      endingUnlessOutage((why) => unpostedEscalation({ fields: input.fields, why })),
    );
  },
});

/** The task ends escalated without the explanation posted: the note says so and why. */
const unpostedEscalation = (input: { readonly fields: DependencyUpdateFields; readonly why: string }) => {
  const { fields, why } = input;
  const reason = Option.getOrElse(fields.escalationReason, () => "Escalated to Alex");
  const note = `escalated PR #${fields.pullRequestNumber} without posting the explanation (${why}): ${reason}`;
  return pipe(
    Workflow.outcome("escalated"),
    Workflow.withFields({ escalationReason: Option.some(reason) }),
    Workflow.withFiles([jsonFile(ESCALATION_FILE, { repository: fields.repository, pullRequestNumber: fields.pullRequestNumber, reason, notPosted: why })]),
    Workflow.withNote(note),
  );
};

/** What `explainAndEscalate` does when nothing stops it. */
const explainAndEscalateRun = function* ({ fields, files }: StepInput<DependencyUpdateFields>) {
  const maybeMigrationReport = yield* readOptionalTaskFile({ files, name: MIGRATION_FILE });
  const body = formatEscalationBody({ fields, maybeMigrationReport });

  const resources = yield* Resources.Resources;
  const gitHost = makeGitHostOperations(resources);
  const commentAnswer = yield* gitHost.pullRequest.comment(body);
  if (commentAnswer.status === "refused") {
    return yield* Effect.fail(new CallRefused({ call: "pullRequests.comment", reason: commentAnswer.reason }));
  }
  if (commentAnswer.status === "missing") {
    return yield* Effect.fail(new Error(`git-host could not find PR #${fields.pullRequestNumber} to post escalation`));
  }

  const reason = Option.getOrElse(fields.escalationReason, () => "Escalated to Alex");
  const report = {
    repository: fields.repository,
    pullRequestNumber: fields.pullRequestNumber,
    headCommit: fields.headCommit,
    reason,
    invariantViolations: fields.invariantViolations,
    ciRuns: fields.ciRuns,
    migrationAttempts: fields.migrationAttempts,
    retryBudget: fields.retryBudget,
    commentId: commentAnswer.commentId,
    reference: commentAnswer.url,
    body,
  };

  return pipe(
    Workflow.outcome("escalated"),
    Workflow.withFields({
      escalationReason: Option.some(reason),
      escalationReference: Option.some(commentAnswer.url),
    }),
    Workflow.withFiles([jsonFile(ESCALATION_FILE, report)]),
    Workflow.withNote(`escalated PR #${fields.pullRequestNumber} to Alex (${commentAnswer.url}): ${reason}`),
  );
};
