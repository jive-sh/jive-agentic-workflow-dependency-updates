import { isAllowedDependencyFile } from "./invariants";

/** The folder of a repository's GitHub Actions workflows, which no migration may write or delete under, whatever it is asked. */
export const CI_WORKFLOWS_FOLDER = ".github/workflows";

/** What a migration asks to change: each file it writes, and each it deletes, by its path in the repository. */
export interface MigrationChanges {
  readonly writes: ReadonlyArray<string>;
  readonly deletions: ReadonlyArray<string>;
}

/**
 * Whether `path` is a plain path inside a repository: relative, with `/` between segments, and no empty, `.` or `..`
 * segment, so it names one place under the repository's root and no other. Pure.
 */
export const isPlainRepositoryPath = (path: string): boolean =>
  path.length > 0 &&
  !path.startsWith("/") &&
  !path.includes("\\") &&
  !path.includes("\u0000") &&
  path.split("/").every((segment) => segment.length > 0 && segment !== "." && segment !== "..");

/** Whether `path` is git's own (a `.git` segment anywhere), never part of a commit's files. Pure. */
export const isGitInternal = (path: string): boolean => path.split("/").some((segment) => segment.toLowerCase() === ".git");

/** Whether `path` is under `.github/workflows`, compared without case, as a host on a case-insensitive disk reads it. Pure. */
const isCiWorkflowPath = (path: string): boolean => {
  const lower = path.toLowerCase();
  return lower === CI_WORKFLOWS_FOLDER || lower.startsWith(`${CI_WORKFLOWS_FOLDER}/`);
};

/**
 * Why a migration may not make `changes`, one reason per path it may not change; none when it may make them all. A
 * migration changes only what the dependency update needs: a dependency file (`allowedDependencyFiles`, read as
 * `isAllowedDependencyFile` reads it), which it may also create, or a file of the consumer's source, one the repository
 * held at the commit the agent read (`sourcePaths`). It never changes a path outside the repository, git's own files, or
 * anything under `.github/workflows`, and never writes and deletes one path, or writes it twice. This is the step's code,
 * so no text in the repository the agent read can widen it. Pure.
 */
export const findMigrationRefusals = (input: {
  readonly changes: MigrationChanges;
  readonly sourcePaths: ReadonlySet<string>;
  readonly allowedDependencyFiles: ReadonlyArray<string>;
}): ReadonlyArray<string> => {
  const { changes, sourcePaths, allowedDependencyFiles } = input;
  const named = [...changes.writes.map((path) => ({ path, change: "write" })), ...changes.deletions.map((path) => ({ path, change: "delete" }))];
  const refusals: Array<string> = [];
  const seen = new Set<string>();
  for (const { path, change } of named) {
    if (seen.has(path)) {
      refusals.push(`${path} is named more than once among the files the migration writes and deletes`);
      continue;
    }
    seen.add(path);
    if (!isPlainRepositoryPath(path)) {
      refusals.push(`${path} is not a plain path inside the repository`);
    } else if (isGitInternal(path)) {
      refusals.push(`${path} is one of git's own files`);
    } else if (isCiWorkflowPath(path)) {
      refusals.push(`${path} is under ${CI_WORKFLOWS_FOLDER}, which a migration never changes`);
    } else if (!isAllowedDependencyFile(path, allowedDependencyFiles) && !sourcePaths.has(path)) {
      refusals.push(
        `${path} is neither a dependency file (policy.allowedDependencyFiles) nor a file the repository holds at the commit read, so the migration may not ${change} it`,
      );
    }
  }
  return refusals;
};
