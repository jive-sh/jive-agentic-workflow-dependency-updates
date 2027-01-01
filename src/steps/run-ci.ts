import { Resources, type StepInput, Workflow } from "@jive-sh/workflow-platform";
import { Effect, Option, pipe } from "effect";
import { type CheckRun, makeGitHostOperations, REPOSITORY_RESOURCE } from "../git-host-operations";
import { CallRefused, endingUnlessOutage, refusedOutcome } from "../organization-calls";
import type { DependencyUpdateFields } from "../task";
import { CI_REPORT_FILE, ciMachine, jsonFile, MACHINES_RESOURCE, step } from "./shared";

const PASSING_CONCLUSIONS = new Set(["success", "neutral", "skipped"]);

/** Default interval between `repositories.checkRuns` polls while CI is still running. */
export const DEFAULT_CI_POLL_INTERVAL_MS = 15_000;
/** Default maximum number of `repositories.checkRuns` polls before treating unsettled checks as timed out. */
export const DEFAULT_CI_MAX_POLLS = 40;

/**
 * Polling configuration and sleep hook used by `runCi` while waiting for newly pushed or in-progress CI checks to
 * settle. Tests can spy on these hooks to exercise multi-poll and timeout paths instantaneously.
 */
export const ciPolling = {
  maxPolls: (): number => DEFAULT_CI_MAX_POLLS,
  intervalMs: (): number => DEFAULT_CI_POLL_INTERVAL_MS,
  sleep: (ms: number): Effect.Effect<void> => Effect.sleep(ms),
};

/** Summarizes check runs against required check policy. Pure for direct unit testing. */
export const summarizeCheckRuns = (input: {
  readonly runs: ReadonlyArray<CheckRun>;
  readonly requiredChecks: ReadonlyArray<string>;
  readonly requireCleanChecks: boolean;
}) => {
  const failing: Array<string> = [];
  const pending: Array<string> = [];
  const passing: Array<string> = [];

  for (const run of input.runs) {
    if (run.status !== "completed") {
      pending.push(`${run.name} (${run.status})`);
      continue;
    }
    const conclusion = Option.getOrElse(run.maybeConclusion, () => "unknown");
    if (PASSING_CONCLUSIONS.has(conclusion)) {
      passing.push(run.name);
    } else {
      const detail = Option.match(run.maybeTitle, {
        onNone: () => conclusion,
        onSome: (title) => `${conclusion}: ${title}`,
      });
      failing.push(`${run.name} (${detail})`);
    }
  }

  const seenNames = new Set(input.runs.map((run) => run.name));
  const missingRequired = input.requiredChecks.filter((name) => !seenNames.has(name));
  const waitingForRegistration = input.requireCleanChecks && input.runs.length === 0;
  const settled = pending.length === 0 && !waitingForRegistration && missingRequired.length === 0;

  const reasons: Array<string> = [];
  if (waitingForRegistration) {
    reasons.push("no CI check runs reported for head commit");
  }
  if (missingRequired.length > 0) {
    reasons.push(`missing required checks: ${missingRequired.join(", ")}`);
  }
  if (pending.length > 0) {
    reasons.push(`incomplete checks: ${pending.join(", ")}`);
  }
  if (failing.length > 0) {
    reasons.push(`failing checks: ${failing.join(", ")}`);
  }

  return {
    passed: reasons.length === 0,
    settled,
    passing,
    failing,
    pending,
    missingRequired,
    reasons,
  };
};

/**
 * Step 2 — Run CI: executes on the declared compute worker pool, polls `git-host` (`repositories.checkRuns`) on a
 * bounded schedule while checks are registering or in progress so pending builds do not prematurely trigger
 * `migrateConsumer`, increments explicit `ciRuns` on the task, and routes to `passed` ("Yes") or `failed` ("No") once
 * checks settle or the poll budget expires.
 */
export const runCi = step.code({
  ...Workflow.STEP_DEFAULTS,
  maybeActivity: Option.some({
    ...Workflow.ACTIVITY_DEFAULTS,
    title: "Run CI",
    description: "Poll CI check runs for the current PR head commit on a compute worker until settled and record results.",
    maybeQuestion: Option.some("Passed?"),
  }),
  endStates: ["passed", "failed", "refused"],
  maybeMachine: Option.some(ciMachine),
  access: { ...Workflow.NO_ACCESS, resources: [REPOSITORY_RESOURCE, MACHINES_RESOURCE], services: [Resources.Resources] },
  run: function* (input) {
    return yield* pipe(
      Effect.gen(() => runCiRun(input)),
      endingUnlessOutage(refusedOutcome),
    );
  },
});

/** What `runCi` does; anything but an outage that stops it ends it as `refused` (`endingUnlessOutage`). */
const runCiRun = function* ({ fields }: StepInput<DependencyUpdateFields>) {
  const resources = yield* Resources.Resources;
  const gitHost = makeGitHostOperations(resources);
  const repoAnswer = yield* gitHost.repository.get();
  const maybePin =
    repoAnswer.status === "found"
      ? Option.some({
          repositoryImmutableId: repoAnswer.resource.immutableId,
          ownerImmutableId: repoAnswer.resource.ownerImmutableId,
        })
      : Option.none();

  const maxPolls = Math.max(1, ciPolling.maxPolls());
  const intervalMs = Math.max(0, ciPolling.intervalMs());

  let pollsUsed = 0;
  let checkStatus: "found" | "missing" = "missing";
  let summary = summarizeCheckRuns({
    runs: [],
    requiredChecks: fields.policy.requiredChecks,
    requireCleanChecks: fields.policy.requireCleanChecks,
  });

  for (let poll = 1; poll <= maxPolls; poll += 1) {
    pollsUsed = poll;
    const answer = yield* gitHost.repository.checkRuns(fields.headCommit, maybePin);
    if (answer.status === "refused") {
      return yield* Effect.fail(new CallRefused({ call: "repositories.checkRuns", reason: answer.reason }));
    }
    checkStatus = answer.status;
    const runs = answer.status === "found" ? answer.runs : [];
    summary = summarizeCheckRuns({
      runs,
      requiredChecks: fields.policy.requiredChecks,
      requireCleanChecks: fields.policy.requireCleanChecks,
    });

    if (summary.settled) break;
    if (poll < maxPolls) {
      yield* ciPolling.sleep(intervalMs);
    }
  }

  const timedOut = !summary.settled;
  const nextCiRuns = fields.ciRuns + 1;
  const reasons = timedOut ? [`CI checks did not settle after ${pollsUsed} poll(s)`, ...summary.reasons] : summary.reasons;
  const report = {
    ciRunNumber: nextCiRuns,
    headCommit: fields.headCommit,
    checkStatus,
    pollsUsed,
    timedOut,
    passed: !timedOut && summary.passed,
    passing: summary.passing,
    failing: summary.failing,
    pending: summary.pending,
    missingRequired: summary.missingRequired,
    reasons,
  };

  if (!timedOut && summary.passed) {
    return pipe(
      Workflow.outcome("passed"),
      Workflow.withFields({
        ciRuns: nextCiRuns,
        ciFailureSummary: Option.none(),
      }),
      Workflow.withFiles([jsonFile(CI_REPORT_FILE, report)]),
      Workflow.withNote(`CI run #${nextCiRuns} passed on ${fields.headCommit} (${summary.passing.length} check(s), ${pollsUsed} poll(s))`),
    );
  }

  const failureSummary = reasons.join("; ");
  return pipe(
    Workflow.outcome("failed"),
    Workflow.withFields({
      ciRuns: nextCiRuns,
      ciFailureSummary: Option.some(failureSummary),
    }),
    Workflow.withFiles([jsonFile(CI_REPORT_FILE, report)]),
    Workflow.withNote(`CI run #${nextCiRuns} failed on ${fields.headCommit}: ${failureSummary}`),
  );
};
