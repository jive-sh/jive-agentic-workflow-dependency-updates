/**
 * THE TASK'S OWN REPAIRS: the commits the migration agent's attempts made on the pull request's branch for one task, and
 * what they left at each path that is no dependency file. `migrateConsumer` records a commit once the git host shows it;
 * `evaluateDependencyChange` then allows such a path only where the head still holds exactly what a repair wrote there,
 * and ends quietly a task whose head is another task's repair commit. Pure.
 */
import type { Tasks } from "@jive-sh/workflow-platform";
import { Array as Arr, Data, Option, Schema } from "effect";
import { createHash } from "node:crypto";
import type { PullRequestFile } from "./git-host-operations";
import { RepairCommit, RepairedSourceFile } from "./task";

/** The most bytes of JSON the task's repair record (`repairCommits` and `repairedSourceFiles`) may hold: a commit past it is never made. */
export const MAX_REPAIR_RECORD_BYTES = 32 * 1024;

/** How often `evaluateDependencyChange` looks again for the git host to show a repair commit, and for how long at most. */
export const REPAIR_HEAD_WAIT = { checkEverySeconds: 15, giveUpAfterMinutes: 10 } as const;

/** How often a task whose head another task may be committing right now looks again: the agent may take many minutes. */
export const OTHER_REPAIR_WAIT_SECONDS = 60;

/** The step that commits repairs, by its id in the diagram. */
export const MIGRATE_CONSUMER_STEP = "migrateConsumer";

/** The steps a repairing task goes through, in order, until it merges. */
const REPAIRING_STEPS = [MIGRATE_CONSUMER_STEP, "checkRetryBudget", "evaluateDependencyChange", "runCi"];

/**
 * Every place a task that made or is making a repair commit is while that commit can be the pull request's head and before
 * the task merges it: in front of `migrateConsumer` and in it, then of `checkRetryBudget`, `evaluateDependencyChange` and
 * `runCi`, each in front of the step and in it, in the order a task travels through them. The places are searched one at a
 * time, in this order, so each search reads only the few tasks there now, and a task that moves on between two searches
 * moves to a place searched later and is still seen. Only a task that leaves `runCi` between the last two searches is
 * missed. A task past these places is not looked for: an event of its commit that comes after it left them gets a full
 * check, as any push does.
 */
export const REPAIRING_PLACES: ReadonlyArray<Tasks.TasksAt> = REPAIRING_STEPS.flatMap((step): ReadonlyArray<Tasks.TasksAt> => [{ inFrontOf: step }, { step }]);

/**
 * Whether a task found at `at` may hold a repair commit it made and has not recorded: it is in `migrateConsumer`, or back
 * in front of it after a run that failed for an outage, the commit's answer maybe lost.
 */
export const mayHoldUnrecordedRepair = (at: Tasks.TasksAt): boolean =>
  ("step" in at && at.step === MIGRATE_CONSUMER_STEP) || ("inFrontOf" in at && at.inFrontOf === MIGRATE_CONSUMER_STEP);

/** The SHA-256 of `bytes`, in hex. */
export const sha256Of = (bytes: Uint8Array): string => createHash("sha256").update(bytes).digest("hex");

/** A task's repair record: its repair commits, and what they left at each path that is no dependency file. */
export interface RepairRecord {
  readonly repairCommits: ReadonlyArray<RepairCommit>;
  readonly repairedSourceFiles: ReadonlyArray<RepairedSourceFile>;
}

/** What one repair commit changes: each file it writes, with its bytes, and each it deletes. */
export interface RepairChanges {
  readonly writes: ReadonlyArray<{ readonly path: string; readonly bytes: Uint8Array }>;
  readonly deletions: ReadonlyArray<{ readonly path: string }>;
}

/**
 * The record after one more repair commit: the commit last, and each path it writes or deletes that is no dependency file
 * (`isDependencyFile`) at what it leaves there, in place of what an earlier repair left. Dependency files are left out:
 * the package rules read them whoever wrote them.
 */
export const withRepair = (input: {
  readonly record: RepairRecord;
  readonly commit: RepairCommit;
  readonly changes: RepairChanges;
  readonly isDependencyFile: (path: string) => boolean;
}): RepairRecord => {
  const byPath = new Map(input.record.repairedSourceFiles.map((file) => [file.path, file] as const));
  for (const { path, bytes } of input.changes.writes) {
    if (!input.isDependencyFile(path)) byPath.set(path, { path, sha256: Option.some(sha256Of(bytes)) });
  }
  for (const { path } of input.changes.deletions) {
    if (!input.isDependencyFile(path)) byPath.set(path, { path, sha256: Option.none() });
  }
  return { repairCommits: [...input.record.repairCommits, input.commit], repairedSourceFiles: [...byPath.values()] };
};

const encodeRecord = Schema.encodeSync(Schema.Struct({ repairCommits: Schema.Array(RepairCommit), repairedSourceFiles: Schema.Array(RepairedSourceFile) }));

/** The bytes of JSON a repair record takes in the task's fields. */
export const repairRecordBytes = (record: RepairRecord): number => new TextEncoder().encode(JSON.stringify(encodeRecord(record))).byteLength;

/**
 * The paths among the pull request's changed files whose change is the task's own repair: one its repairs wrote whose
 * bytes at the head are exactly what they wrote there last, and one they deleted that the pull request removes or renames
 * away. Any other change, a push on top of a repair included, is not the task's, whoever made it.
 */
export const repairedPathsOf = (input: {
  readonly files: ReadonlyArray<PullRequestFile>;
  readonly headFiles: ReadonlyMap<string, Uint8Array>;
  readonly repairedSourceFiles: ReadonlyArray<RepairedSourceFile>;
}): ReadonlySet<string> => {
  const claims = new Map(input.repairedSourceFiles.map((file) => [file.path, file.sha256] as const));
  const claimOf = (path: string) => Option.fromUndefinedOr(claims.get(path));
  const deletedByRepair = (path: string) => Option.exists(claimOf(path), (maybeClaim) => Option.isNone(maybeClaim));
  const proven = new Set<string>();
  for (const file of input.files) {
    if (file.status === "removed") {
      if (deletedByRepair(file.path)) proven.add(file.path);
    } else {
      const maybeWritten = Option.flatten(claimOf(file.path));
      const maybeHeld = Option.map(Option.fromUndefinedOr(input.headFiles.get(file.path)), sha256Of);
      if (Option.isSome(maybeWritten) && Option.contains(maybeHeld, maybeWritten.value)) proven.add(file.path);
    }
    for (const previous of Option.toArray(file.maybePreviousPath)) {
      if (deletedByRepair(previous)) proven.add(previous);
    }
  }
  return proven;
};

/** Every path of `files` a repair wrote that is still at the head: the files whose bytes `repairedPathsOf` reads. */
export const repairedPathsAtHead = (input: {
  readonly files: ReadonlyArray<PullRequestFile>;
  readonly repairedSourceFiles: ReadonlyArray<RepairedSourceFile>;
}): ReadonlyArray<string> => {
  const written = new Set(input.repairedSourceFiles.filter((file) => Option.isSome(file.sha256)).map((file) => file.path));
  return input.files.filter((file) => file.status !== "removed" && written.has(file.path)).map((file) => file.path);
};

/** Another task of the same pull request, as `Tasks.find` found it: its id, its repair commits, and whether it may hold one unrecorded. */
export interface OtherTask {
  readonly taskId: string;
  readonly repairCommits: ReadonlyArray<string>;
  readonly mayHoldUnrecordedRepair: boolean;
}

/** Whose a head is that a task didn't commit itself, as the pull request's other tasks say. */
export type HeadOwner = Data.TaggedEnum<{
  /** Another task's repair commit: that task checks it. */
  AnotherTasksRepair: { readonly taskId: string };
  /** Another task may have committed it without its record being written yet: not known until that task leaves the step. */
  MaybeBeingCommitted: { readonly taskId: string };
  /** No task made it: a push by a person or by Renovate, or the pull request's first head. */
  NoTask: {};
}>;
export const HeadOwner = Data.taggedEnum<HeadOwner>();

/**
 * Whose `head` is, of `others`, the tasks the searches of `REPAIRING_PLACES` found (this task, `taskId`, left out): the task
 * whose repair commits include it; otherwise one that may still record it, whose record is waited for; otherwise no task's.
 */
export const headOwnerOf = (input: { readonly head: string; readonly taskId: string; readonly others: ReadonlyArray<OtherTask> }): HeadOwner => {
  const others = input.others.filter((other) => other.taskId !== input.taskId);
  const maybeMaker = Arr.findFirst(others, (other) => other.repairCommits.includes(input.head));
  if (Option.isSome(maybeMaker)) return HeadOwner.AnotherTasksRepair({ taskId: maybeMaker.value.taskId });
  const maybeCommitting = Arr.findFirst(others, (other) => other.mayHoldUnrecordedRepair);
  if (Option.isSome(maybeCommitting)) return HeadOwner.MaybeBeingCommitted({ taskId: maybeCommitting.value.taskId });
  return HeadOwner.NoTask();
};
