/**
 * A REPOSITORY'S SOURCE AT ONE COMMIT, as the migration agent and the evaluation of a pull request read it. The git-host
 * provider issues a short-lived address of the repository's tree at the exact commit (`repositories.archiveLink`, pinned to
 * the repository's immutable ids); the step downloads it and keeps its regular files in memory: all of them for the
 * migration agent, which reads them in a new folder of its own, or only the few files the evaluation reads. The address
 * lets anyone download the tree until it expires, so it is a credential: no failure, note, file or folder ever holds it.
 * Nothing of the repository runs: the agent only reads the folder, and a symbolic link in the tree is never made.
 */
import { OutsideServiceUnavailable } from "@jive-sh/workflow-platform";
import { Data, Effect, Option, pipe, Stream } from "effect";
import { FetchHttpClient, HttpClient, HttpClientRequest, type HttpClientResponse } from "effect/http";
import type { RepositoryPin } from "jive-resource-provider-git-host";
import { mkdir, mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import type { GitHostOperations } from "./git-host-operations";
import { isGitInternal, isPlainRepositoryPath } from "./migration-paths";
import { CallRefused } from "./organization-calls";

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
 * How much of a tree a download keeps: every file (`Whole`), or only the files at `paths`, from an archive of at most
 * `maxArchiveBytes` (`Only`), so a step that reads a few files never holds a whole large repository.
 */
export type TreeReading = Data.TaggedEnum<{
  Whole: {};
  Only: { readonly paths: ReadonlySet<string>; readonly maxArchiveBytes: number };
}>;
export const TreeReading = Data.taggedEnum<TreeReading>();

/**
 * Every regular file of a downloaded tarball by its path in the repository that `reading` keeps. The archive's top folder
 * is dropped, and an entry whose path is not a plain path inside the repository, or is git's own, is left out, so no entry
 * names a place outside the folder it is written into. Bun's `files()` answers regular files only, so a symbolic link
 * never reaches the folder.
 */
const filesOfArchive = (bytes: ArrayBuffer, reading: TreeReading) =>
  Effect.tryPromise({
    try: async () => {
      const files = new Map<string, Uint8Array>();
      const keeps = (path: string) => (reading._tag === "Whole" ? true : reading.paths.has(path));
      for (const [name, file] of await new Bun.Archive(bytes).files()) {
        const path = name.split("/").slice(1).join("/");
        if (!isPlainRepositoryPath(path) || isGitInternal(path) || !keeps(path)) continue;
        files.set(path, new Uint8Array(await file.arrayBuffer()));
      }
      return files;
    },
    catch: (cause) => new RepositoryTreeUnreadable({ reason: `the repository's archive could not be read: ${describe(cause)}` }),
  });

/** What a download has received so far: its chunks, and their bytes in all. */
interface Received {
  readonly chunks: Array<Uint8Array>;
  readonly bytes: number;
}

/**
 * The archive's bytes, read to its end, or only while they stay within `maxBytes`: past it, the tree can't be read, since
 * the same archive is as large on every run.
 */
const archiveBytes = function* (input: {
  readonly response: HttpClientResponse.HttpClientResponse;
  readonly reading: TreeReading;
  readonly what: string;
}): Effect.fn.Return<ArrayBuffer, OutsideServiceUnavailable | RepositoryTreeUnreadable> {
  const { response, reading, what } = input;
  if (reading._tag === "Whole") return yield* Effect.mapError(response.arrayBuffer, (failed) => unavailable(`${what}: ${failed.reason._tag}`));
  const { maxArchiveBytes } = reading;
  const tooLarge = new RepositoryTreeUnreadable({ reason: `the repository's archive is over ${maxArchiveBytes} bytes, more than is read of it` });
  const received = yield* pipe(
    response.stream,
    Stream.mapError((failed) => unavailable(`${what}: ${failed.reason._tag}`)),
    Stream.runFoldEffect(
      (): Received => ({ chunks: [], bytes: 0 }),
      (sofar, chunk): Effect.Effect<Received, RepositoryTreeUnreadable> => {
        const bytes = sofar.bytes + chunk.byteLength;
        if (bytes > maxArchiveBytes) return Effect.fail(tooLarge);
        sofar.chunks.push(chunk);
        return Effect.succeed({ chunks: sofar.chunks, bytes });
      },
    ),
  );
  const whole = new Uint8Array(received.bytes);
  let offset = 0;
  for (const chunk of received.chunks) {
    whole.set(chunk, offset);
    offset += chunk.byteLength;
  }
  return whole.buffer;
};

/**
 * The tree at `commit`, downloaded from `url`, the address `repositories.archiveLink` issued for it, with the files
 * `reading` keeps. A download that fails, or is answered with anything but 200, is an outage of the git host, which is no
 * try: the next run asks for a new address. Each failure names only its kind, never the address.
 */
export const downloadTree = function* (input: {
  readonly url: string;
  readonly commit: string;
  readonly reading: TreeReading;
}): Effect.fn.Return<RepositoryTree, OutsideServiceUnavailable | RepositoryTreeUnreadable, HttpClient.HttpClient> {
  const http = yield* HttpClient.HttpClient;
  const what = `the tree at ${input.commit} could not be downloaded`;
  const response = yield* Effect.mapError(http.execute(HttpClientRequest.get(input.url)), (failed) => unavailable(`${what}: ${failed.reason._tag}`));
  if (response.status !== 200) return yield* Effect.fail(unavailable(`${what}: HTTP ${response.status}`));
  const bytes = yield* archiveBytes({ response, reading: input.reading, what });
  return { commit: input.commit, files: yield* filesOfArchive(bytes, input.reading) };
};

/**
 * The repository's tree at `commit`, with the files `reading` keeps, through the address `repositories.archiveLink`
 * issues for it (pinned to the repository's immutable ids); none when the host holds no such commit.
 */
export const treeAt = function* (input: {
  readonly gitHost: GitHostOperations;
  readonly pin: RepositoryPin;
  readonly commit: string;
  readonly reading: TreeReading;
}) {
  const linkAnswer = yield* input.gitHost.repository.archiveLink(input.commit, Option.some(input.pin));
  if (linkAnswer.status === "refused") {
    return yield* Effect.fail(new CallRefused({ call: `repositories.archiveLink at ${input.commit}`, reason: linkAnswer.reason }));
  }
  if (linkAnswer.status === "missing") return Option.none<RepositoryTree>();
  const tree = yield* pipe(
    Effect.gen(() => downloadTree({ url: linkAnswer.url, commit: input.commit, reading: input.reading })),
    Effect.provide(FetchHttpClient.layer),
  );
  return Option.some(tree);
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
