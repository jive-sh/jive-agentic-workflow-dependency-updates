import { OutsideServiceUnavailable, Resources, type StepInput, Tasks, Workflow } from "@jive-sh/workflow-platform";
import { Array as Arr, Clock, Effect, Option, pipe, Schema } from "effect";
import { compareDependencyFiles, describeChange, fileVersionsOf, headPathsOf, selectDependencyFiles } from "../dependency-files";
import { DEPENDENCY_UPDATES_WORKFLOW } from "../dependency-updates";
import { type GitHostOperations, makeGitHostOperations, PULL_REQUESTS_RESOURCE, REPOSITORY_RESOURCE } from "../git-host-operations";
import { evaluateInvariants, isAllowedDependencyFile, titleDisagreements } from "../invariants";
import { CallRefused, endingUnlessOutage, ORGANIZATION_SERVICE, refusedOutcome } from "../organization-calls";
import {
  headOwnerOf,
  mayHoldUnrecordedRepair,
  type OtherTask,
  OTHER_REPAIR_WAIT_SECONDS,
  REPAIR_HEAD_WAIT,
  REPAIRING_PLACES,
  repairedPathsAtHead,
  repairedPathsOf,
} from "../repairs";
import { GIT_HOST_SERVICE, type RepositoryTree, treeAt, TreeReading } from "../repository-source";
import { type DependencyUpdateFields, dependencyUpdateTask } from "../task";
import { EVALUATION_FILE, jsonFile, keptOf, step } from "./shared";

/** The largest archive of the repository the step downloads to read the dependency files at the pull request's head. */
export const MAX_EVALUATED_ARCHIVE_BYTES = 256 * 1024 * 1024;

/** How much of each list the step keeps: in the task's fields, and in `evaluation.json`. */
export const EVALUATION_LIMITS = { violationsInFields: 50, changedFilesInFields: 200, listedInFile: 1000 } as const;

/** The most of the pull request's tasks one search reads at one place: a handful are ever there at once. */
export const MAX_TASKS_READ = 50;

/** The service a wait for another task's repair names (`OutsideServiceUnavailable.service`). */
export const OTHER_TASK_SERVICE = "another dependency updates task";

const decodeOtherFields = Schema.decodeUnknownOption(dependencyUpdateTask.fields);

/**
 * Step 1 — Evaluate dependency change: reads live pull request metadata (`author`, `labels`, `headCommit`) and changed
 * files (`pullRequests.files`) from `git-host`, then what the pull request changes in its dependency files: each
 * package.json and bun.lock at its head (`repositories.archiveLink`, only those files) and at its base (the head's text with
 * the pull request's own diff undone). Every package added, removed or changed, direct or only in the lockfile, is checked
 * against the policy; the title decides nothing, and a title that disagrees with the files is an anomaly. A change it
 * can't read is a violation, never passed. Routes to `violatesInvariant` ("Yes") or `invariantSatisfied` ("No"). Major
 * version bumps are intentionally allowed so they flow cleanly into CI and `migrateConsumer`.
 *
 * It runs again after each repair commit, on the whole pull request, by the same rules. Then a file that is no dependency
 * file passes only where the head holds exactly what the task's own repair commits wrote (`repairedPathsOf`), and the head
 * must be the task's last repair commit: any other head escalates. A task whose head is another task's repair commit ends
 * `anotherTasksRepair`, with no check and no comment, since that task checks it (`headOwnerOf`).
 */
export const evaluateDependencyChange = step.code({
  ...Workflow.STEP_DEFAULTS,
  maybeActivity: Option.some({
    ...Workflow.ACTIVITY_DEFAULTS,
    title: "Evaluate dependency change",
    description: "Read what the pull request changes in its dependency files, and check every changed package and the pull request before running CI.",
    maybeQuestion: Option.some("Violates invariant?"),
  }),
  endStates: ["violatesInvariant", "invariantSatisfied", "anotherTasksRepair", "refused"],
  access: {
    ...Workflow.NO_ACCESS,
    tasks: { read: [DEPENDENCY_UPDATES_WORKFLOW], write: [] },
    resources: [PULL_REQUESTS_RESOURCE, REPOSITORY_RESOURCE],
    services: [Resources.Resources],
  },
  run: function* (input) {
    return yield* pipe(
      Effect.gen(() => evaluateDependencyChangeRun(input)),
      endingUnlessOutage(refusedOutcome),
    );
  },
});

/**
 * Whose the task's head is, as the pull request's tasks where a repairing task can be say (`headOwnerOf`). Each place of
 * `REPAIRING_PLACES` is searched on its own and in its order, so a search reads only the tasks there now, never every task
 * the workflow had. A search that fails is an outage of the organization.
 */
const ownerOfHead = function* (input: { readonly taskId: string; readonly fields: DependencyUpdateFields }) {
  const { taskId, fields } = input;
  const tasks = yield* Tasks.Tasks;
  const maybeWhere = Option.some({ repository: fields.repository, pullRequestNumber: fields.pullRequestNumber });
  const others: Array<OtherTask> = [];
  for (const at of REPAIRING_PLACES) {
    const found = yield* Effect.mapError(
      Effect.gen(() => tasks.find({ ...Tasks.FIND_DEFAULTS, maybeWhere, maybeAt: Option.some(at), limit: MAX_TASKS_READ })),
      (failed) => new OutsideServiceUnavailable({ service: ORGANIZATION_SERVICE, reason: failed.message, retryAt: Option.none() }),
    );
    for (const task of found) {
      for (const other of Option.toArray(decodeOtherFields(task.fields))) {
        others.push({
          taskId: task.taskId,
          repairCommits: other.repairCommits.map((repair) => repair.commit),
          mayHoldUnrecordedRepair: mayHoldUnrecordedRepair(at),
        });
      }
    }
  }
  return headOwnerOf({ head: fields.headCommit, taskId, others });
};

/**
 * The dependency files at `paths` in the tree at `headCommit`, and why none can be read when the git host holds no such
 * tree. Downloads nothing when no file is to be read.
 */
const headFilesOf = function* (input: {
  readonly gitHost: GitHostOperations;
  readonly fields: DependencyUpdateFields;
  readonly headCommit: string;
  readonly paths: ReadonlySet<string>;
}) {
  const { gitHost, fields, headCommit, paths } = input;
  const nothing: RepositoryTree = { commit: headCommit, files: new Map<string, Uint8Array>() };
  if (paths.size === 0) return { tree: nothing, problems: [] };
  const repoAnswer = yield* gitHost.repository.get();
  if (repoAnswer.status === "refused") return yield* Effect.fail(new CallRefused({ call: "repositories.get", reason: repoAnswer.reason }));
  if (repoAnswer.status === "missing") return yield* Effect.fail(new Error(`git-host could not find repository ${fields.repository}`));
  const pin = { repositoryImmutableId: repoAnswer.resource.immutableId, ownerImmutableId: repoAnswer.resource.ownerImmutableId };
  const reading = TreeReading.Only({ paths, maxArchiveBytes: MAX_EVALUATED_ARCHIVE_BYTES });
  const maybeTree = yield* treeAt({ gitHost, pin, commit: headCommit, reading });
  return Option.match(maybeTree, {
    onNone: () => ({ tree: nothing, problems: [`git-host holds no tree of ${fields.repository} at ${headCommit}, so its dependency files can't be read`] }),
    onSome: (tree) => ({ tree, problems: [] }),
  });
};

/** What `evaluateDependencyChange` does; anything but an outage that stops it ends it as `refused` (`endingUnlessOutage`). */
const evaluateDependencyChangeRun = function* ({ taskId, fields }: StepInput<DependencyUpdateFields>) {
  // A head the task didn't commit may be another task's repair commit, which that task checks.
  if (fields.repairCommits.length === 0) {
    const owner = yield* ownerOfHead({ taskId, fields });
    if (owner._tag === "AnotherTasksRepair") {
      return pipe(
        Workflow.outcome("anotherTasksRepair"),
        Workflow.withNote(
          `${fields.headCommit} is a repair commit task ${owner.taskId} made on PR #${fields.pullRequestNumber}; that task checks it, so this one ends with no check and no comment`,
        ),
      );
    }
    if (owner._tag === "MaybeBeingCommitted") {
      const now = yield* Clock.currentTimeMillis;
      return yield* Effect.fail(
        new OutsideServiceUnavailable({
          service: OTHER_TASK_SERVICE,
          reason: `task ${owner.taskId} of PR #${fields.pullRequestNumber} may have just committed ${fields.headCommit} as a repair, and hasn't recorded it yet`,
          retryAt: Option.some(now + OTHER_REPAIR_WAIT_SECONDS * 1000),
        }),
      );
    }
  }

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
  // Only what the pull request changes now: a path an earlier evaluation listed that a repair put back no longer counts.
  const changedFiles = Arr.dedupe(livePaths);
  const maybePrAuthor = Option.orElse(prAnswer.resource.maybeAuthor, () => fields.prAuthor);
  const prLabels = Arr.dedupe([...fields.prLabels, ...prAnswer.resource.labels]);
  const headCommit = filesAnswer.headCommit;
  const keptFields = {
    headCommit,
    changedFiles: changedFiles.slice(0, EVALUATION_LIMITS.changedFilesInFields),
    prAuthor: maybePrAuthor,
    prLabels,
  };

  // After a repair, only the task's own last repair commit is checked and merged by it: any other head escalates.
  const maybeLastRepair = Arr.last(fields.repairCommits);
  if (Option.isSome(maybeLastRepair) && headCommit !== maybeLastRepair.value.commit) {
    const repair = maybeLastRepair.value;
    const now = yield* Clock.currentTimeMillis;
    const waitEndsAt = repair.recordedAt + REPAIR_HEAD_WAIT.giveUpAfterMinutes * 60_000;
    if (headCommit === repair.onHead && now < waitEndsAt) {
      return yield* Effect.fail(
        new OutsideServiceUnavailable({
          service: GIT_HOST_SERVICE,
          reason: `PR #${fields.pullRequestNumber} still shows ${headCommit}, the head before repair commit ${repair.commit}`,
          retryAt: Option.some(now + REPAIR_HEAD_WAIT.checkEverySeconds * 1000),
        }),
      );
    }
    const violation = `the pull request's head is ${headCommit}, which this task didn't commit: the branch moved after repair commit ${repair.commit}`;
    const report = {
      repository: fields.repository,
      pullRequestNumber: fields.pullRequestNumber,
      headCommit,
      repairCommits: fields.repairCommits.map(({ commit }) => commit),
      headIsRepairCommit: false,
      violatesInvariant: true,
      violations: [violation],
    };
    return pipe(
      Workflow.outcome("violatesInvariant"),
      Workflow.withFields({ ...keptFields, invariantViolations: [violation], escalationReason: Option.some(`Invariant violation: ${violation}`) }),
      Workflow.withFiles([jsonFile(EVALUATION_FILE, report)]),
      Workflow.withNote(`violates invariant: ${violation}`),
    );
  }

  // What the pull request changes is read from its files at the head CI will test, never from its title.
  const isDependencyFile = (path: string) => isAllowedDependencyFile(path, fields.policy.allowedDependencyFiles);
  const selection = selectDependencyFiles({ files: filesAnswer.files, isDependencyFile });
  const repairedAtHead = repairedPathsAtHead({ files: filesAnswer.files, repairedSourceFiles: fields.repairedSourceFiles });
  const headPaths = new Set([...headPathsOf(selection.readable), ...repairedAtHead]);
  const head = yield* headFilesOf({ gitHost, fields, headCommit, paths: headPaths });
  const read = fileVersionsOf({ readable: selection.readable, headFiles: head.tree.files });
  const comparison = compareDependencyFiles(read.versions);
  const unreadable = [...selection.problems, ...head.problems, ...read.problems, ...comparison.problems];
  const anomalies = Arr.dedupe([...fields.anomalies, ...titleDisagreements({ title: fields, changes: comparison.changes })]);
  // A file that is no dependency file passes only as the task's own repair left it.
  const repaired = repairedPathsOf({ files: filesAnswer.files, headFiles: head.tree.files, repairedSourceFiles: fields.repairedSourceFiles });

  const evaluation = evaluateInvariants({
    changedFiles: changedFiles.filter((path) => !repaired.has(path)),
    prAuthor: maybePrAuthor,
    prLabels,
    anomalies,
    policy: fields.policy,
    changes: comparison.changes,
    unreadable,
  });

  const { listedInFile } = EVALUATION_LIMITS;
  const report = {
    repository: fields.repository,
    pullRequestNumber: fields.pullRequestNumber,
    headCommit,
    title: { dependencyName: fields.dependencyName, fromVersion: fields.fromVersion, toVersion: fields.toVersion, updateType: fields.updateType },
    author: Option.getOrElse(maybePrAuthor, () => "unknown"),
    labels: prLabels,
    changedFiles,
    repairCommits: fields.repairCommits.map(({ commit }) => commit),
    headIsRepairCommit: Option.isSome(maybeLastRepair),
    repairedFiles: [...repaired],
    dependencyFiles: read.versions.map((file) => ({ path: file.path, atBase: Option.isSome(file.maybeBefore), atHead: Option.isSome(file.maybeAfter) })),
    changes: comparison.changes.slice(0, listedInFile).map(describeChange),
    changesNotListed: Math.max(0, comparison.changes.length - listedInFile),
    violatesInvariant: evaluation.violatesInvariant,
    violations: evaluation.violations.slice(0, listedInFile),
    violationsNotListed: Math.max(0, evaluation.violations.length - listedInFile),
  };
  const withAnomalies = { ...keptFields, anomalies: [...keptOf(anomalies, EVALUATION_LIMITS.violationsInFields, "anomalies", EVALUATION_FILE)] };

  if (evaluation.violatesInvariant) {
    const violations = keptOf(evaluation.violations, EVALUATION_LIMITS.violationsInFields, "violations", EVALUATION_FILE);
    const summary = violations.join("; ");
    return pipe(
      Workflow.outcome("violatesInvariant"),
      Workflow.withFields({
        ...withAnomalies,
        invariantViolations: [...violations],
        escalationReason: Option.some(`Invariant violation: ${summary}`),
      }),
      Workflow.withFiles([jsonFile(EVALUATION_FILE, report)]),
      Workflow.withNote(`violates invariant: ${summary}`),
    );
  }

  return pipe(
    Workflow.outcome("invariantSatisfied"),
    Workflow.withFields({ ...withAnomalies, invariantViolations: [] }),
    Workflow.withFiles([jsonFile(EVALUATION_FILE, report)]),
    Workflow.withNote(`invariants satisfied: ${comparison.changes.length} package change(s) read from ${read.versions.length} dependency file(s)`),
  );
};
