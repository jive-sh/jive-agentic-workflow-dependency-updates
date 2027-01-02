import { FileStore, machineCommand, OutsideServiceUnavailable, type TaskFile, Workflow } from "@jive-sh/workflow-platform";
import { Array as Arr, Effect, Formatter, Option, pipe, Schema, String as Str } from "effect";
import manifest from "../../package.json";
import { dependencyUpdates } from "../dependency-updates";

/** Step builder typed by the workflow's task schema and declared model groups. */
export const step = Workflow.stepsWithModelsOf(dependencyUpdates.task, dependencyUpdates.modelGroups);

export const MACHINES_RESOURCE = "machines";

export const EVALUATION_FILE = "evaluation.json";
export const CI_REPORT_FILE = "ci-report.json";
export const MIGRATION_FILE = "migration.json";
export const ESCALATION_FILE = "escalation.json";
export const RELEASE_FILE = "release.json";
export const ADOPTION_FILE = "adoption.json";

/** The service a task file that could not be read names (`OutsideServiceUnavailable.service`). */
export const FILE_STORE_SERVICE = "organization file store";

const unavailableFileStore = (reason: string) => new OutsideServiceUnavailable({ service: FILE_STORE_SERVICE, reason, retryAt: Option.none() });

/**
 * Machine specification for running CI verification on a dedicated Jive compute worker. Its command names no platform
 * version: `machineCommand` installs the one its organization's server runs (`JIVE_PLATFORM_VERSION`).
 */
export const ciMachine = {
  most: 1,
  image: "oven/bun:1",
  command: machineCommand([
    "convex@1.51.0",
    "effect@4.1.7",
    `jive-resource-provider-git-host@${manifest.dependencies["jive-resource-provider-git-host"]}`,
    `${manifest.name}@${manifest.version}`,
  ]),
  cpus: 2,
  memoryGib: 4,
  timeoutSeconds: 900,
  network: { kind: "internet" },
  filesystems: [],
} as const;

/** Encodes a JSON value into UTF-8 bytes for `Workflow.withFiles`. */
export const jsonFile = (name: string, value: unknown) => ({
  name,
  bytes: new TextEncoder().encode(`${Formatter.formatJson(value, { space: 2 })}\n`),
});

/**
 * Reads an optional task file from `FileStore`, returning `Option.none()` when the task has no file with that name. A store
 * that can't give the file back is an outage of the organization's file store, no try.
 */
export const readOptionalTaskFile = function* (input: { readonly files: ReadonlyArray<TaskFile>; readonly name: string }) {
  const maybeFile = Arr.findFirst(input.files, (file) => file.name === input.name);
  if (Option.isNone(maybeFile)) return Option.none<string>();
  const store = yield* FileStore.FileStore;
  const bytes = yield* Effect.mapError(
    Effect.gen(() => store.read(maybeFile.value)),
    (failed) => unavailableFileStore(failed.message),
  );
  return Option.some(new TextDecoder().decode(bytes));
};

/** The first `most` of `items`, the last of them saying how many more `file` lists. Pure. */
export const keptOf = (items: ReadonlyArray<string>, most: number, what: string, file: string): ReadonlyArray<string> =>
  items.length <= most ? items : [...items.slice(0, most - 1), `and ${items.length - most + 1} more ${what}, listed in ${file}`];

/** Parses a `owner/name` repository slug into its two non-empty segments. */
export const splitRepositorySlug = (slug: string): Option.Option<{ readonly organization: string; readonly repository: string }> => {
  const parts = slug.split("/");
  if (parts.length !== 2) return Option.none();
  return Option.filter(
    Option.all({ organization: Arr.get(parts, 0), repository: Arr.get(parts, 1) }),
    ({ organization, repository }) => Str.isNonEmpty(organization) && Str.isNonEmpty(repository),
  );
};

/** Extracts the first JSON object from model output (tolerating surrounding prose or markdown fences). */
export const decodeJsonObjectFromText =
  <A>({ schema, problem }: { readonly schema: Schema.Codec<A, string>; readonly problem: string }) =>
  (text: string) =>
    pipe(
      Option.all({ start: Str.indexOf("{")(text), end: Str.lastIndexOf("}")(text) }),
      Option.filter(({ start, end }) => end >= start),
      Option.map(({ start, end }) => text.slice(start, end + 1)),
      Effect.fromOption,
      Effect.flatMap(Schema.decodeEffect(schema)),
      Effect.mapError(() => problem),
    );
