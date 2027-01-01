/**
 * THE CONSUMER'S SOURCE AT ONE COMMIT, as the migration agent reads it. The git-host provider issues a short-lived address
 * of the repository's tree at the exact commit (`repositories.archiveLink`, pinned to the repository's immutable ids); the
 * step downloads it, keeps its regular files in memory, and writes them into a new folder of its own for the agent to read.
 * The address lets anyone download the tree until it expires, so it is a credential: no failure, note, file or folder ever
 * holds it. Nothing of the repository runs: the agent only reads the folder, and a symbolic link in the tree is never made.
 */
import { OutsideServiceUnavailable } from "@jive-sh/workflow-platform";
import { Data, Effect, Option } from "effect";
import { HttpClient, HttpClientRequest } from "effect/http";
import { mkdir, mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { isGitInternal, isPlainRepositoryPath } from "./migration-paths";

/** The service a failed download of a repository's tree names (`OutsideServiceUnavailable.service`). */
export const GIT_HOST_SERVICE = "git-host";

/** One commit's tree: every regular file's bytes by its path in the repository. */
export interface RepositoryTree {
  readonly commit: string;
  readonly files: ReadonlyMap<string, Uint8Array>;
}

/** A tree that was downloaded but can't be read, or written out for the agent: the same tree fails the same way again. */
export class RepositoryTreeUnreadable extends Data.TaggedError("RepositoryTreeUnreadable")<{ readonly reason: string }> {
  override get message() {
    return this.reason;
  }
}

const unavailable = (reason: string) => new OutsideServiceUnavailable({ service: GIT_HOST_SERVICE, reason, retryAt: Option.none() });
const describe = (cause: unknown) => (cause instanceof Error ? cause.message : String(cause));

/**
 * Every regular file of a downloaded tarball by its path in the repository. The archive's top folder is dropped, and an entry
 * whose path is not a plain path inside the repository, or is git's own, is left out, so no entry names a place outside the
 * folder it is written into. Bun's `files()` answers regular files only, so a symbolic link never reaches the folder.
 */
const filesOfArchive = (bytes: ArrayBuffer) =>
  Effect.tryPromise({
    try: async () => {
      const files = new Map<string, Uint8Array>();
      for (const [name, file] of await new Bun.Archive(bytes).files()) {
        const path = name.split("/").slice(1).join("/");
        if (!isPlainRepositoryPath(path) || isGitInternal(path)) continue;
        files.set(path, new Uint8Array(await file.arrayBuffer()));
      }
      return files;
    },
    catch: (cause) => new RepositoryTreeUnreadable({ reason: `the repository's archive could not be read: ${describe(cause)}` }),
  });

/**
 * The tree at `commit`, downloaded from `url`, the address `repositories.archiveLink` issued for it. A download that fails,
 * or is answered with anything but 200, is an outage of the git host, which is no try: the next run asks for a new
 * address. Each failure names only its kind, never the address.
 */
export const downloadTree = function* (input: {
  readonly url: string;
  readonly commit: string;
}): Effect.fn.Return<RepositoryTree, OutsideServiceUnavailable | RepositoryTreeUnreadable, HttpClient.HttpClient> {
  const http = yield* HttpClient.HttpClient;
  const what = `the tree at ${input.commit} could not be downloaded`;
  const response = yield* Effect.mapError(http.execute(HttpClientRequest.get(input.url)), (failed) => unavailable(`${what}: ${failed.reason._tag}`));
  if (response.status !== 200) return yield* Effect.fail(unavailable(`${what}: HTTP ${response.status}`));
  const bytes = yield* Effect.mapError(response.arrayBuffer, (failed) => unavailable(`${what}: ${failed.reason._tag}`));
  return { commit: input.commit, files: yield* filesOfArchive(bytes) };
};

/** Writes every file of `tree` into `folder`, at its path in the repository. */
const writeTree = (input: { readonly tree: RepositoryTree; readonly folder: string }) =>
  Effect.tryPromise({
    try: async () => {
      for (const [path, bytes] of input.tree.files) {
        const target = join(input.folder, path);
        await mkdir(dirname(target), { recursive: true });
        await writeFile(target, bytes);
      }
    },
    catch: (cause) => new RepositoryTreeUnreadable({ reason: `the tree at ${input.tree.commit} could not be written: ${describe(cause)}` }),
  });

/**
 * Runs `use` with a new folder that holds `tree` and nothing else, made so only this process's user may read it
 * (`mkdtemp`), and removes the folder once `use` ends, however it ends. The folder is the agent's to read.
 */
export const withTreeFolder = <A, E, R>(tree: RepositoryTree, use: (folder: string) => Effect.Effect<A, E, R>) =>
  Effect.acquireUseRelease(
    Effect.tryPromise({
      try: () => mkdtemp(join(tmpdir(), "jive-migration-")),
      catch: (cause) => new RepositoryTreeUnreadable({ reason: `no folder could be made for the tree at ${tree.commit}: ${describe(cause)}` }),
    }),
    (folder) => Effect.flatMap(writeTree({ tree, folder }), () => use(folder)),
    (folder) => Effect.ignore(Effect.tryPromise(() => rm(folder, { recursive: true, force: true }))),
  );

/**
 * Whether `after` is exactly `before` with `writes` and `deletions` applied: every file of `after` is one `before` held
 * unchanged, or one the changes write with these bytes, and nothing else is there. Pure.
 */
export const isTreeAfterChanges = (input: {
  readonly before: RepositoryTree;
  readonly writes: ReadonlyArray<{ readonly path: string; readonly bytes: Uint8Array }>;
  readonly deletions: ReadonlyArray<{ readonly path: string }>;
  readonly after: RepositoryTree;
}): boolean => {
  const expected = new Map(input.before.files);
  for (const { path, bytes } of input.writes) expected.set(path, bytes);
  for (const { path } of input.deletions) expected.delete(path);
  if (expected.size !== input.after.files.size) return false;
  for (const [path, bytes] of expected) {
    const maybeFound = Option.fromUndefinedOr(input.after.files.get(path));
    if (!Option.exists(maybeFound, (found) => Buffer.from(found).equals(bytes))) return false;
  }
  return true;
};
