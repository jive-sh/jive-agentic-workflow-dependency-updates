import { Resources, type StepInput, Workflow } from "@jive-sh/workflow-platform";
import { Effect, Option, pipe } from "effect";
import { type CheckRun, makeGitHostOperations, REPOSITORY_RESOURCE } from "../git-host-operations";
import { CallRefused, endingUnlessOutage, refusedOutcome } from "../organization-calls";
import type { DependencyUpdateFields } from "../task";
import { CI_REPORT_FILE, ciMachine, jsonFile, MACHINES_RESOURCE, step } from "./shared";

/** The one conclusion that proves a check ran and passed. */
const SUCCESS = "success";
/** Conclusions that neither pass nor fail: a check that ran nothing, which proves nothing of the head. */
const NOT_PROVING_CONCLUSIONS = new Set(["neutral", "skipped"]);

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

/** The most characters of CI's summary the task's fields keep; `ci-report.json` lists every check. */
export const MAX_CI_SUMMARY_LENGTH = 4000;

const boundedSummary = (text: string): string => (text.length > MAX_CI_SUMMARY_LENGTH ? `${text.slice(0, MAX_CI_SUMMARY_LENGTH - 1)}…` : text);

/**
 * What a head's check runs say, against the required checks. Pure for direct unit testing.
 * - `passed`: every check settled, at least one succeeded, none failed, and every required check succeeded.
 * - `untested`: nothing failed and nothing is running, but nothing proves the head works: no check succeeded, or a
 *   required check was skipped, neutral or never reported. A migration can't fix that, so a person looks.
 * - Otherwise a check failed, or checks are still running.
 * Skipped and neutral checks are listed in `notProving`, and never count as passing.
 */
export const summarizeCheckRuns = (input: {
  readonly runs: ReadonlyArray<CheckRun>;
  readonly requiredChecks: ReadonlyArray<string>;
  readonly requireCleanChecks: boolean;
}) => {
  const failing: Array<string> = [];
  const pending: Array<string> = [];
  const passing: Array<string> = [];
  const notProving: Array<string> = [];

  for (const run of input.runs) {
    if (run.status !== "completed") {
      pending.push(`${run.name} (${run.status})`);
      continue;
    }
    const conclusion = Option.getOrElse(run.maybeConclusion, () => "unknown");
    if (conclusion === SUCCESS) {
      passing.push(run.name);
    } else if (NOT_PROVING_CONCLUSIONS.has(conclusion)) {
      notProving.push(`${run.name} (${conclusion})`);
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
  const succeeded = (run: CheckRun) => run.status === "completed" && Option.contains(run.maybeConclusion, SUCCESS);
  const requiredUnproven = input.requiredChecks.filter((name) => input.runs.some((run) => run.name === name && run.status === "completed" && !succeeded(run)));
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
  if (pending.length === 0 && failing.length === 0 && passing.length === 0 && !waitingForRegistration) {
    reasons.push(input.runs.length === 0 ? "no check ran, so nothing proves the head works" : `no check succeeded: ${notProving.join(", ")} prove nothing`);
  }
  if (requiredUnproven.length > 0 && failing.length === 0) {
    reasons.push(`required checks did not succeed: ${requiredUnproven.join(", ")}`);
  }

  const passed = reasons.length === 0;
  return {
    passed,
    untested: !passed && pending.length === 0 && failing.length === 0,
    settled,
    passing,
    notProving,
    failing,
    pending,
    missingRequired,
    requiredUnproven,
    reasons,
  };
};

/**
 * Step 2 — Run CI: executes on the declared compute worker pool, polls `git-host` (`repositories.checkRuns`) on a
 * bounded schedule while checks are registering or in progress so pending builds do not prematurely trigger
 * `migrateConsumer`, increments explicit `ciRuns` on the task, and routes once checks settle or the poll budget expires:
 * `passed` ("Yes") when a check succeeded and every required one did; `failed` ("No") when a check failed or checks never
 * finished, for the migration agent; `untested` when nothing failed but nothing proved the head works (skipped, neutral or
 * missing checks), for a person (`summarizeCheckRuns`).
 */
export const runCi = step.code({
  ...Workflow.STEP_DEFAULTS,
  maybeActivity: Option.some({
    ...Workflow.ACTIVITY_DEFAULTS,
    title: "Run CI",
    description: "Poll CI check runs for the current PR head commit on a compute worker until settled and record results.",
    maybeQuestion: Option.some("Passed?"),
  }),
  endStates: ["passed", "failed", "untested", "refused"],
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
    notProving: summary.notProving,
    failing: summary.failing,
    pending: summary.pending,
    missingRequired: summary.missingRequired,
    requiredUnproven: summary.requiredUnproven,
    untested: summary.untested,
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

  const failureSummary = boundedSummary(reasons.join("; "));
  if (summary.untested) {
    // Nothing failed, so a migration has nothing to fix; nothing proved the head works, so it is never merged.
    const reason = `Nothing proves PR #${fields.pullRequestNumber} works at ${fields.headCommit}: ${failureSummary}`;
    return pipe(
      Workflow.outcome("untested"),
      Workflow.withFields({
        ciRuns: nextCiRuns,
        ciFailureSummary: Option.some(failureSummary),
        escalationReason: Option.some(reason),
      }),
      Workflow.withFiles([jsonFile(CI_REPORT_FILE, report)]),
      Workflow.withNote(`CI run #${nextCiRuns} proved nothing on ${fields.headCommit}: ${failureSummary}`),
    );
  }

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
