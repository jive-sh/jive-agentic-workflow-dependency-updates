/**
 * WHAT A PULL REQUEST CHANGES IN ITS DEPENDENCY FILES, read from the files themselves and never from its title. Each
 * package.json and bun.lock the pull request changes is read at its head, and at its base by undoing the pull request's
 * own diff of that file on the head's text. The git host's diff of a pull request is measured from the merge base, so
 * what landed on the base branch after the pull request was opened never counts as its change. A file the git host gives
 * no diff for, a diff that doesn't fit the head's text, and a kind of file this module can't read each give a reason a
 * person reads, and an update with any such reason is never passed. Pure.
 */
import { Array as Arr, Data, Option, Record, Result, Schema, String as Str } from "effect";
import type { PullRequestFile } from "./git-host-operations";

/** The registry bun.lock means by an empty registry: Bun writes none for a package from the default npm registry. */
export const DEFAULT_NPM_REGISTRY = "https://registry.npmjs.org";

/** How much of a pull request's dependency files is read and kept. */
export const DEPENDENCY_FILE_LIMITS = {
  /** The largest package.json or bun.lock read, at either end, in UTF-8 bytes. */
  fileBytes: 16 * 1024 * 1024,
  /** The most characters of any one reference, name or path kept in a change or a reason. */
  textLength: 200,
} as const;

/** Where one version of a package comes from. */
export type PackageSource = Data.TaggedEnum<{
  /** A registry, by the address bun.lock names: the default npm registry, or the address the package downloads from. */
  Registry: { readonly url: string };
  /** A range in a manifest, which resolves from whichever registry the install uses: the lockfile says which. */
  AnyRegistry: {};
  /** A git repository (`github:owner/repo`, `git+https://…`, `owner/repo`). */
  Git: { readonly reference: string };
  /** A tarball's address (`https://…/package.tgz`). */
  Tarball: { readonly url: string };
  /** A folder or file on the disk the install runs on (`file:`, `link:`, `./`). */
  LocalPath: { readonly path: string };
  /** Another package of the same repository (`workspace:*`). */
  Workspace: { readonly path: string };
  /** A reference this module can't read, such as a `catalog:` one. */
  Unrecognized: { readonly reference: string };
}>;
export const PackageSource = Data.taggedEnum<PackageSource>();

/** One package at one end of the pull request. */
export interface PackageVersion {
  /** The package's own name: an alias (`npm:other@1`) names another package than the key it is under. */
  readonly name: string;
  /** The version or range as the file writes it. */
  readonly reference: string;
  /** The text its order is read from: the exact version in a lockfile, the range in a manifest; none from elsewhere. */
  readonly maybeVersion: Option.Option<string>;
  readonly source: PackageSource;
  /** The hash bun.lock holds of what the package downloads; none in a manifest. */
  readonly maybeIntegrity: Option.Option<string>;
}

/**
 * One package the pull request adds, removes or changes in one file. `direct` is a manifest's entry, which a person
 * wrote; `lockfile` is what bun.lock installs, the packages it resolves for those entries and all they depend on.
 */
export interface PackageChange {
  readonly file: string;
  readonly kind: "direct" | "lockfile";
  /** Where in the file: a manifest's field (`devDependencies`), or the path bun.lock installs it at (`foo/bar`). */
  readonly place: string;
  /** The name the file keys it under: an alias's own name, or the package's. */
  readonly key: string;
  readonly maybeBefore: Option.Option<PackageVersion>;
  readonly maybeAfter: Option.Option<PackageVersion>;
}

/** What the comparison found: every package changed, and why some of what changed can't be known or is not a dependency's. */
export interface DependencyComparison {
  readonly changes: ReadonlyArray<PackageChange>;
  readonly problems: ReadonlyArray<string>;
}

/** A dependency file's text at the pull request's base and at its head; none at an end where the file doesn't exist. */
export interface DependencyFileVersions {
  readonly path: string;
  readonly maybeBefore: Option.Option<string>;
  readonly maybeAfter: Option.Option<string>;
}

/** The kinds of dependency file this module reads, by the name of the file. */
type ReadableKind = "manifest" | "bunLock";
const READABLE_KINDS: Record.ReadonlyRecord<string, ReadableKind> = { "package.json": "manifest", "bun.lock": "bunLock" };

/** `text`, cut to `DEPENDENCY_FILE_LIMITS.textLength` characters, with an ellipsis where it was cut. Pure. */
export const bounded = (text: string): string =>
  text.length > DEPENDENCY_FILE_LIMITS.textLength ? `${text.slice(0, DEPENDENCY_FILE_LIMITS.textLength - 1)}…` : text;

const baseNameOf = (path: string): string => Option.getOrElse(Arr.last(path.split("/")), () => path);

const kindOf = (path: string): Option.Option<ReadableKind> => Record.get(READABLE_KINDS, baseNameOf(path));

/** A file's lines, without the empty one after a final newline. */
const linesOf = (text: string): ReadonlyArray<string> => {
  if (text.length === 0) return [];
  const lines = text.split("\n");
  return text.endsWith("\n") ? lines.slice(0, -1) : lines;
};

interface Hunk {
  readonly oldStart: number;
  readonly oldCount: number;
  readonly newStart: number;
  readonly newCount: number;
  readonly oldLines: Array<string>;
  readonly newLines: Array<string>;
  /** Whether the old side's last line has no newline (`\ No newline at end of file` after one of its lines). */
  oldEndsWithoutNewline: boolean;
}

const HUNK_HEADER = /^@@ -(\d+)(?:,(\d+))? \+(\d+)(?:,(\d+))? @@/;

const groupOf = (match: RegExpExecArray, index: number): Option.Option<string> =>
  Option.flatMap(Arr.get(match, index), (value) => Option.fromUndefinedOr(value));

/** The hunks of a unified diff, each checked to hold the lines its header counts. */
const hunksOf = (patch: string): Result.Result<ReadonlyArray<Hunk>, string> => {
  const hunks: Array<Hunk> = [];
  let lastSide: "none" | "old" | "new" | "both" = "none";
  for (const line of linesOf(patch)) {
    const maybeHeader = Option.fromNullOr(HUNK_HEADER.exec(line));
    if (Option.isSome(maybeHeader)) {
      const headerNumber = (index: number, otherwise: string) => Number(Option.getOrElse(groupOf(maybeHeader.value, index), () => otherwise));
      hunks.push({
        oldStart: headerNumber(1, "0"),
        oldCount: headerNumber(2, "1"),
        newStart: headerNumber(3, "0"),
        newCount: headerNumber(4, "1"),
        oldLines: [],
        newLines: [],
        oldEndsWithoutNewline: false,
      });
      lastSide = "none";
      continue;
    }
    const maybeHunk = Arr.last(hunks);
    if (Option.isNone(maybeHunk)) return Result.fail("its diff has text before its first hunk");
    const hunk = maybeHunk.value;
    const marker = line.slice(0, 1);
    const text = line.slice(1);
    if (marker === " " || line.length === 0) {
      hunk.oldLines.push(text);
      hunk.newLines.push(text);
      lastSide = "both";
    } else if (marker === "-") {
      hunk.oldLines.push(text);
      lastSide = "old";
    } else if (marker === "+") {
      hunk.newLines.push(text);
      lastSide = "new";
    } else if (marker === "\\") {
      if (lastSide === "old" || lastSide === "both") hunk.oldEndsWithoutNewline = true;
    } else {
      return Result.fail(`its diff has a line that is no part of a hunk: ${bounded(line)}`);
    }
  }
  if (hunks.some((hunk) => hunk.oldLines.length !== hunk.oldCount || hunk.newLines.length !== hunk.newCount)) {
    return Result.fail("its diff has a hunk that doesn't hold the lines its header counts");
  }
  return Result.succeed(hunks);
};

/**
 * The text a file had before `patch`, a unified diff whose result is `after`, or why it can't be known: the diff must fit
 * `after` line for line, in order, where its headers say. The text is exact but for a final newline, which no JSON reads.
 * Pure.
 */
export const textBeforePatch = (input: { readonly after: string; readonly patch: string }): Result.Result<string, string> => {
  const parsed = hunksOf(input.patch);
  if (Result.isFailure(parsed)) return Result.fail(parsed.failure);
  const afterLines = linesOf(input.after);
  const before: Array<string> = [];
  let cursor = 0;
  let oldEndsWithoutNewline = false;
  for (const hunk of parsed.success) {
    const start = hunk.newCount === 0 ? hunk.newStart : hunk.newStart - 1;
    if (start < cursor || start + hunk.newCount > afterLines.length) return Result.fail("its diff doesn't fit the file at the pull request's head");
    before.push(...afterLines.slice(cursor, start));
    const expectedOldStart = hunk.oldCount === 0 ? before.length : before.length + 1;
    const found = afterLines.slice(start, start + hunk.newCount);
    if (hunk.oldStart !== expectedOldStart || found.join("\n") !== hunk.newLines.join("\n")) {
      return Result.fail("its diff doesn't fit the file at the pull request's head");
    }
    before.push(...hunk.oldLines);
    cursor = start + hunk.newCount;
    oldEndsWithoutNewline = hunk.oldEndsWithoutNewline;
  }
  before.push(...afterLines.slice(cursor));
  return Result.succeed(before.length === 0 ? "" : `${before.join("\n")}${oldEndsWithoutNewline ? "" : "\n"}`);
};

/** What a pull request's list of files says of its dependency files: those this module reads, and why the others can't be. */
export interface DependencyFileSelection {
  readonly readable: ReadonlyArray<PullRequestFile>;
  readonly problems: ReadonlyArray<string>;
}

/**
 * The pull request's changed files this module reads (package.json and bun.lock), and a reason for each other dependency
 * file it changes (`isDependencyFile`), whose change can't be known. Files that are no dependency file are left to
 * the check of the pull request's files. Pure.
 */
export const selectDependencyFiles = (input: {
  readonly files: ReadonlyArray<PullRequestFile>;
  readonly isDependencyFile: (path: string) => boolean;
}): DependencyFileSelection => {
  const readable: Array<PullRequestFile> = [];
  const problems: Array<string> = [];
  for (const file of input.files) {
    const paths = [file.path, ...Option.toArray(file.maybePreviousPath)];
    const kinds = paths.map(kindOf);
    if (kinds.every(Option.isSome) && Arr.dedupe(Arr.getSomes(kinds)).length === 1) {
      readable.push(file);
    } else if (kinds.some(Option.isSome)) {
      problems.push(`${bounded(file.path)} was renamed from or to another kind of file, so what it changes can't be read`);
    } else if (paths.some(input.isDependencyFile)) {
      problems.push(`${bounded(file.path)} changed, and the workflow reads only package.json and bun.lock, so what it changes isn't known`);
    }
  }
  return { readable, problems };
};

/** Every path of `readable` whose text the head holds: all but those the pull request removes. Pure. */
export const headPathsOf = (readable: ReadonlyArray<PullRequestFile>): ReadonlySet<string> =>
  new Set(readable.filter((file) => file.status !== "removed").map((file) => file.path));

const bytesOf = (text: string): number => new TextEncoder().encode(text).byteLength;

/**
 * Each readable file's text at both ends: the head's from `headFiles`, the base's from undoing the file's diff on it. A
 * file the git host gives no diff for (binary, or too large to show) can be known only when it changed nothing. Pure.
 */
export const fileVersionsOf = (input: {
  readonly readable: ReadonlyArray<PullRequestFile>;
  readonly headFiles: ReadonlyMap<string, Uint8Array>;
}): { readonly versions: ReadonlyArray<DependencyFileVersions>; readonly problems: ReadonlyArray<string> } => {
  const versions: Array<DependencyFileVersions> = [];
  const problems: Array<string> = [];
  const decoder = new TextDecoder();
  for (const file of input.readable) {
    const path = bounded(file.path);
    const maybeHeadBytes = Option.fromUndefinedOr(input.headFiles.get(file.path));
    if (file.status !== "removed" && Option.isNone(maybeHeadBytes)) {
      problems.push(`${path} is listed as changed, but the pull request's head holds no such file`);
      continue;
    }
    const after = Option.match(maybeHeadBytes, { onNone: () => "", onSome: (bytes) => decoder.decode(bytes) });
    const maybeAfter = file.status === "removed" ? Option.none<string>() : Option.some(after);
    if (Option.isNone(file.maybePatch) && file.changes > 0) {
      problems.push(`the git host gives no diff of ${path} (it is binary or too large to show), so what the pull request changes in it can't be read`);
      continue;
    }
    const patch = Option.getOrElse(file.maybePatch, () => "");
    const before = patch.length === 0 ? Result.succeed(after) : textBeforePatch({ after, patch });
    if (Result.isFailure(before)) {
      problems.push(`what the pull request changes in ${path} can't be read: ${before.failure}`);
      continue;
    }
    // A copy is a new file, whose diff is measured from the file it copies.
    const maybeBefore = file.status === "added" || file.status === "copied" ? Option.none<string>() : Option.some(before.success);
    const tooLarge = [...Option.toArray(maybeBefore), ...Option.toArray(maybeAfter)].some((text) => bytesOf(text) > DEPENDENCY_FILE_LIMITS.fileBytes);
    if (tooLarge) {
      problems.push(`${path} is over ${DEPENDENCY_FILE_LIMITS.fileBytes} bytes, more than the workflow reads`);
      continue;
    }
    versions.push({ path: file.path, maybeBefore, maybeAfter });
  }
  return { versions, problems };
};

/**
 * Each dependency file's text at the pull request's base and after a migration not yet committed on the head whose tree is
 * `headFiles`: the readable files the pull request already changes (`selection`), read as `fileVersionsOf` reads them, with
 * the migration's text at the head end where it writes or deletes one, and each other package.json or bun.lock it writes
 * or deletes, whose base is its text at the head. Another dependency file it changes (`isDependencyFile`) can't be read,
 * so what it changes isn't known. Pure.
 */
export const fileVersionsAfterChanges = (input: {
  readonly selection: DependencyFileSelection;
  readonly headFiles: ReadonlyMap<string, Uint8Array>;
  readonly writes: ReadonlyArray<{ readonly path: string; readonly bytes: Uint8Array }>;
  readonly deletions: ReadonlyArray<{ readonly path: string }>;
  readonly isDependencyFile: (path: string) => boolean;
}): { readonly versions: ReadonlyArray<DependencyFileVersions>; readonly problems: ReadonlyArray<string> } => {
  const decoder = new TextDecoder();
  const changed = new Map<string, Option.Option<string>>([
    ...input.writes.map(({ path, bytes }) => [path, Option.some(decoder.decode(bytes))] as const),
    ...input.deletions.map(({ path }) => [path, Option.none<string>()] as const),
  ]);
  const atHead = fileVersionsOf({ readable: input.selection.readable, headFiles: input.headFiles });
  const listed = new Set(input.selection.readable.map((file) => file.path));
  const versions = atHead.versions.map((file) =>
    Option.match(Option.fromUndefinedOr(changed.get(file.path)), { onNone: () => file, onSome: (maybeAfter) => ({ ...file, maybeAfter }) }),
  );
  const problems = [...atHead.problems];
  for (const [path, maybeAfter] of changed) {
    if (listed.has(path)) continue;
    if (Option.isSome(kindOf(path))) {
      const maybeBefore = Option.map(Option.fromUndefinedOr(input.headFiles.get(path)), (bytes) => decoder.decode(bytes));
      versions.push({ path, maybeBefore, maybeAfter });
    } else if (input.isDependencyFile(path)) {
      problems.push(`${bounded(path)} changed, and the workflow reads only package.json and bun.lock, so what it changes isn't known`);
    }
  }
  return { versions, problems };
};

/** How a manifest's reference resolves: the package it names, where it comes from, and the version its order is read from. */
interface ResolvedReference {
  readonly maybeName: Option.Option<string>;
  readonly source: PackageSource;
  readonly maybeVersion: Option.Option<string>;
}

const startsWithAny = (text: string, prefixes: ReadonlyArray<string>): boolean => prefixes.some((prefix) => text.startsWith(prefix));

const GIT_PREFIXES = ["git+", "git:", "github:", "gitlab:", "bitbucket:", "gist:"];
const TARBALL_PREFIXES = ["http://", "https://"];
const LOCAL_PREFIXES = ["file:", "link:", "portal:", "./", "../", "/", "~/"];
const GITHUB_SHORTHAND = /^[A-Za-z0-9][\w.-]*\/[\w.-]+(?:#.*)?$/;

/** The name and range of an `npm:` alias's target (`npm:@scope/name@^1`), or none when it names no package. */
const aliasTarget = (target: string): Option.Option<{ readonly name: string; readonly range: string }> => {
  const at = target.indexOf("@", 1);
  const name = at === -1 ? target : target.slice(0, at);
  const range = at === -1 ? "" : target.slice(at + 1);
  return Str.isNonEmpty(name) ? Option.some({ name, range }) : Option.none();
};

/**
 * Where a manifest's reference resolves from. An alias (`npm:other@1`) resolves to the package it names; a version or a
 * range resolves from a registry the lockfile names; git, tarball, path, workspace and other references say so. Pure.
 */
export const resolveManifestReference = (reference: string): ResolvedReference => {
  const anyRegistry = (range: string, maybeName: Option.Option<string>): ResolvedReference => ({
    maybeName,
    source: PackageSource.AnyRegistry(),
    maybeVersion: Str.isNonEmpty(range) ? Option.some(range) : Option.none(),
  });
  const none = { maybeName: Option.none<string>(), maybeVersion: Option.none<string>() };
  if (reference.startsWith("npm:")) {
    return Option.match(aliasTarget(reference.slice("npm:".length)), {
      onNone: () => ({ ...none, source: PackageSource.Unrecognized({ reference }) }),
      onSome: ({ name, range }) => anyRegistry(range, Option.some(name)),
    });
  }
  if (reference.startsWith("workspace:")) return { ...none, source: PackageSource.Workspace({ path: reference.slice("workspace:".length) }) };
  if (startsWithAny(reference, GIT_PREFIXES) || GITHUB_SHORTHAND.test(reference)) return { ...none, source: PackageSource.Git({ reference }) };
  if (startsWithAny(reference, TARBALL_PREFIXES)) return { ...none, source: PackageSource.Tarball({ url: reference }) };
  if (startsWithAny(reference, LOCAL_PREFIXES)) return { ...none, source: PackageSource.LocalPath({ path: reference }) };
  if (reference.includes(":")) return { ...none, source: PackageSource.Unrecognized({ reference }) };
  return anyRegistry(reference, Option.none());
};

/** A manifest's fields that name packages, each a map of names to references. */
const PACKAGE_FIELDS = ["dependencies", "devDependencies", "optionalDependencies", "peerDependencies", "overrides", "resolutions"] as const;
/** A manifest's other fields a dependency update changes: the ranges of the engines it runs on. */
const VERSION_FIELDS = ["engines"] as const;

const JsonObject = Schema.Record(Schema.String, Schema.Unknown);
/** A JSON object's fields, as `JsonObject` decodes them. */
type JsonFields = typeof JsonObject.Type;
const decodeJsonObject = Schema.decodeUnknownResult(Schema.fromJsonString(JsonObject));
const decodeReferences = Schema.decodeUnknownResult(Schema.Record(Schema.String, Schema.String));
const decodeString = Schema.decodeUnknownOption(Schema.String);
const decodeNumber = Schema.decodeUnknownOption(Schema.Number);
const decodeLockPackages = Schema.decodeUnknownResult(Schema.Record(Schema.String, Schema.Array(Schema.Unknown)));

/** One entry of a file, keyed for comparison, with the version it holds. */
interface Entry {
  readonly place: string;
  readonly key: string;
  readonly version: PackageVersion;
  /** What must be equal at both ends for the entry to be unchanged. */
  readonly identity: string;
}

/** A file's entries and the rest of it, whose every field must be equal at both ends. */
interface ParsedFile {
  readonly entries: ReadonlyArray<Entry>;
  readonly rest: JsonFields;
}

const withoutFields = (object: JsonFields, fields: ReadonlyArray<string>): JsonFields => Record.filter(object, (_value, field) => !fields.includes(field));

/** A package.json's entries: every package it names in `PACKAGE_FIELDS`, and the package manager it names. */
const parseManifest = (text: string): Result.Result<ParsedFile, string> => {
  const decoded = decodeJsonObject(text);
  if (Result.isFailure(decoded)) return Result.fail("it is not a JSON object");
  const manifest = decoded.success;
  const entries: Array<Entry> = [];
  for (const field of PACKAGE_FIELDS) {
    const maybeValue = Record.get(manifest, field);
    if (Option.isNone(maybeValue)) continue;
    const references = decodeReferences(maybeValue.value);
    if (Result.isFailure(references)) return Result.fail(`its ${field} holds something other than names and references, which the workflow doesn't read`);
    for (const [key, reference] of Record.toEntries(references.success)) {
      const resolved = resolveManifestReference(reference);
      const name = Option.getOrElse(resolved.maybeName, () => key);
      const version = { name, reference, maybeVersion: resolved.maybeVersion, source: resolved.source, maybeIntegrity: Option.none<string>() };
      entries.push({ place: field, key, version, identity: reference });
    }
  }
  const maybePackageManager = Record.get(manifest, "packageManager");
  if (Option.isSome(maybePackageManager)) {
    const maybeText = decodeString(maybePackageManager.value);
    const maybeTarget = Option.flatMap(maybeText, aliasTarget);
    if (Option.isNone(maybeTarget)) return Result.fail("its packageManager is not a name and a version, which the workflow doesn't read");
    const { name, range } = maybeTarget.value;
    const resolved = resolveManifestReference(range);
    const version = { name, reference: range, maybeVersion: resolved.maybeVersion, source: resolved.source, maybeIntegrity: Option.none<string>() };
    entries.push({ place: "packageManager", key: name, version, identity: range });
  }
  return Result.succeed({ entries, rest: withoutFields(manifest, [...PACKAGE_FIELDS, ...VERSION_FIELDS, "packageManager"]) });
};

/** bun.lock's versions whose `packages` this module reads. */
const READABLE_LOCKFILE_VERSIONS: ReadonlyArray<number> = [1, 2];
const INTEGRITY = /^sha(?:1|256|384|512)-/;
/** A version as a registry publishes it, as bun.lock records one: `1.2.3`, `1.2.3-rc.1+build`. */
const EXACT_VERSION = /^\d+\.\d+\.\d+(?:[-+][0-9A-Za-z.+-]*)?$/;

/** bun.lock's text as JSON: Bun writes a comma after each last member, which JSON refuses, and no comments. */
const withoutTrailingCommas = (text: string): string => {
  let json = "";
  let inString = false;
  let escaped = false;
  let maybePendingComma: Option.Option<string> = Option.none();
  for (const character of text) {
    if (inString) {
      json += character;
      if (escaped) escaped = false;
      else if (character === "\\") escaped = true;
      else if (character === '"') inString = false;
      continue;
    }
    if (Option.isSome(maybePendingComma)) {
      if (/\s/.test(character)) {
        maybePendingComma = Option.some(`${maybePendingComma.value}${character}`);
        continue;
      }
      json += character === "}" || character === "]" ? maybePendingComma.value.slice(1) : maybePendingComma.value;
      maybePendingComma = Option.none();
    }
    if (character === ",") {
      maybePendingComma = Option.some(",");
      continue;
    }
    if (character === '"') inString = true;
    json += character;
  }
  return `${json}${Option.getOrElse(maybePendingComma, () => "")}`;
};

/** The name a bun.lock path installs its package under: its last package name (`foo/@scope/bar` installs `@scope/bar`). */
const installNameOf = (path: string): string => {
  const segments = path.split("/");
  const last = Option.getOrElse(Arr.last(segments), () => path);
  const maybeScope = Arr.get(segments, segments.length - 2);
  const maybeScoped = Option.filter(maybeScope, (scope) => scope.startsWith("@"));
  return Option.match(maybeScoped, { onNone: () => last, onSome: (scope) => `${scope}/${last}` });
};

/** One bun.lock `packages` entry as a version: `["name@1.2.3", "registry", {…}, "sha512-…"]` and its git, tarball and other forms. */
const lockVersionOf = (path: string, tuple: ReadonlyArray<unknown>): Result.Result<{ readonly version: PackageVersion; readonly identity: string }, string> => {
  const maybeIdent = Option.flatMap(Arr.get(tuple, 0), decodeString);
  const at = Option.match(maybeIdent, { onNone: () => -1, onSome: (ident) => ident.indexOf("@", 1) });
  if (Option.isNone(maybeIdent) || at < 1) return Result.fail(`its entry ${bounded(path)} names no package and version`);
  const ident = maybeIdent.value;
  const name = ident.slice(0, at);
  const resolution = ident.slice(at + 1);
  const strings = Arr.getSomes(tuple.map((element) => decodeString(element)));
  const maybeIntegrity = Arr.last(strings.filter((text) => INTEGRITY.test(text)));
  // The whole entry, so what it says of its dependencies and commands counts too.
  const identity = JSON.stringify(tuple);
  const other = (source: PackageSource) =>
    Result.succeed({ version: { name, reference: resolution, maybeVersion: Option.none<string>(), source, maybeIntegrity }, identity });
  if (resolution.startsWith("workspace:")) return other(PackageSource.Workspace({ path: resolution.slice("workspace:".length) }));
  if (resolution.startsWith("root:")) return other(PackageSource.Workspace({ path: "." }));
  if (startsWithAny(resolution, ["file:", "link:"])) return other(PackageSource.LocalPath({ path: resolution }));
  if (startsWithAny(resolution, ["git+", "github:"])) return other(PackageSource.Git({ reference: resolution }));
  if (startsWithAny(resolution, TARBALL_PREFIXES)) return other(PackageSource.Tarball({ url: resolution }));
  const maybeVersion = EXACT_VERSION.test(resolution) ? Option.some(resolution) : Option.none<string>();
  const maybeRegistry = Option.flatMap(Arr.get(tuple, 1), decodeString);
  if (Option.isNone(maybeVersion) || Option.isNone(maybeRegistry)) return other(PackageSource.Unrecognized({ reference: resolution }));
  const url = Str.isEmpty(maybeRegistry.value) ? DEFAULT_NPM_REGISTRY : maybeRegistry.value;
  return Result.succeed({ version: { name, reference: resolution, maybeVersion, source: PackageSource.Registry({ url }), maybeIntegrity }, identity });
};

/** A bun.lock's entries: every package its `packages` installs, by the path it installs it at. */
const parseBunLock = (text: string): Result.Result<ParsedFile, string> => {
  const decoded = decodeJsonObject(withoutTrailingCommas(text));
  if (Result.isFailure(decoded)) return Result.fail("it is not a JSON object");
  const lock = decoded.success;
  const maybeLockVersion = Option.flatMap(Record.get(lock, "lockfileVersion"), decodeNumber);
  if (!Option.exists(maybeLockVersion, (version) => READABLE_LOCKFILE_VERSIONS.includes(version))) {
    const found = Option.match(maybeLockVersion, { onNone: () => "missing", onSome: String });
    return Result.fail(`its lockfileVersion is ${found}, and the workflow reads versions ${READABLE_LOCKFILE_VERSIONS.join(" and ")}`);
  }
  const packages = decodeLockPackages(Option.getOrElse(Record.get(lock, "packages"), () => ({})));
  if (Result.isFailure(packages)) return Result.fail("its packages are not lists, which the workflow doesn't read");
  const entries: Array<Entry> = [];
  for (const [path, tuple] of Record.toEntries(packages.success)) {
    const read = lockVersionOf(path, tuple);
    if (Result.isFailure(read)) return Result.fail(read.failure);
    entries.push({ place: path, key: installNameOf(path), version: read.success.version, identity: read.success.identity });
  }
  // A workspace's entries repeat its package.json, which is read on its own.
  return Result.succeed({ entries, rest: withoutFields(lock, ["packages", "workspaces"]) });
};

const parseFile = (kind: ReadableKind, text: string) => (kind === "manifest" ? parseManifest(text) : parseBunLock(text));

const EMPTY_FILE: ParsedFile = { entries: [], rest: {} };

/**
 * Every package the pull request adds, removes or changes in `versions`, and a reason for each file it can't read and
 * each field it changes outside the file's packages (a manifest's scripts, a lockfile's trusted packages). Pure.
 */
export const compareDependencyFiles = (versions: ReadonlyArray<DependencyFileVersions>): DependencyComparison => {
  const changes: Array<PackageChange> = [];
  const problems: Array<string> = [];
  for (const file of versions) {
    const path = bounded(file.path);
    const maybeKind = kindOf(file.path);
    if (Option.isNone(maybeKind)) {
      problems.push(`${path} is not a package.json or a bun.lock, which are all the workflow reads`);
      continue;
    }
    const kind = maybeKind.value;
    const read = (maybeText: Option.Option<string>, end: string) =>
      Option.match(maybeText, {
        onNone: () => Result.succeed(EMPTY_FILE),
        onSome: (text) => Result.mapError(parseFile(kind, text), (why) => `${path} at the pull request's ${end} can't be read: ${why}`),
      });
    const before = read(file.maybeBefore, "base");
    const after = read(file.maybeAfter, "head");
    if (Result.isFailure(before)) problems.push(before.failure);
    if (Result.isFailure(after)) problems.push(after.failure);
    if (Result.isFailure(before) || Result.isFailure(after)) continue;
    const fieldText = (parsed: ParsedFile, field: string) => JSON.stringify(Option.getOrElse(Record.get(parsed.rest, field), () => ""));
    const fields = Arr.dedupe([...Record.keys(before.success.rest), ...Record.keys(after.success.rest)]);
    const changedFields = fields.filter((field) => fieldText(before.success, field) !== fieldText(after.success, field));
    if (Option.isSome(file.maybeBefore) && Option.isSome(file.maybeAfter) && changedFields.length > 0) {
      problems.push(`${path} changes ${changedFields.map(bounded).join(", ")}, which are not its packages and which a dependency update never changes`);
    }
    const identify = (entry: Entry) => `${entry.place}\u0000${entry.key}`;
    const beforeEntries = new Map(before.success.entries.map((entry) => [identify(entry), entry] as const));
    const afterEntries = new Map(after.success.entries.map((entry) => [identify(entry), entry] as const));
    for (const id of Arr.dedupe([...beforeEntries.keys(), ...afterEntries.keys()])) {
      const maybeOld = Option.fromUndefinedOr(beforeEntries.get(id));
      const maybeNew = Option.fromUndefinedOr(afterEntries.get(id));
      const unchanged = Option.isSome(maybeOld) && Option.isSome(maybeNew) && maybeOld.value.identity === maybeNew.value.identity;
      const maybeEntry = Option.orElse(maybeNew, () => maybeOld);
      if (unchanged || Option.isNone(maybeEntry)) continue;
      changes.push({
        file: file.path,
        kind: kind === "manifest" ? "direct" : "lockfile",
        place: maybeEntry.value.place,
        key: maybeEntry.value.key,
        maybeBefore: Option.map(maybeOld, (entry) => entry.version),
        maybeAfter: Option.map(maybeNew, (entry) => entry.version),
      });
    }
  }
  return { changes, problems };
};

/** Where a version comes from, in words a person reads. Pure. */
export const describeSource = (source: PackageSource): string =>
  PackageSource.$match(source, {
    Registry: ({ url }) => `registry ${bounded(url)}`,
    AnyRegistry: () => "the registry the install uses",
    Git: ({ reference }) => `git ${bounded(reference)}`,
    Tarball: ({ url }) => `tarball ${bounded(url)}`,
    LocalPath: ({ path }) => `path ${bounded(path)}`,
    Workspace: ({ path }) => `workspace ${bounded(path)}`,
    Unrecognized: ({ reference }) => `unread reference ${bounded(reference)}`,
  });

/** A change as a task file lists it: each end's package, reference, source and hash in words, or `absent` at an end without one. */
export const describeChange = (change: PackageChange) => {
  const end = (maybeEnd: Option.Option<PackageVersion>) =>
    Option.getOrElse(
      Option.map(maybeEnd, (version) => ({
        name: bounded(version.name),
        reference: bounded(version.reference),
        source: describeSource(version.source),
        integrity: Option.getOrElse(Option.map(version.maybeIntegrity, bounded), () => "none"),
      })),
      () => "absent",
    );
  return {
    file: bounded(change.file),
    kind: change.kind,
    place: bounded(change.place),
    key: bounded(change.key),
    before: end(change.maybeBefore),
    after: end(change.maybeAfter),
  };
};

/** The package at each end of a change that has one: the base's first. Pure. */
export const versionsOf = (change: PackageChange): ReadonlyArray<PackageVersion> => [
  ...Option.toArray(change.maybeBefore),
  ...Option.toArray(change.maybeAfter),
];

/** A change's place in words: `effect in package.json (dependencies)`. Pure. */
export const changeLabel = (change: PackageChange): string => `${bounded(change.key)} in ${bounded(change.file)} (${bounded(change.place)})`;
