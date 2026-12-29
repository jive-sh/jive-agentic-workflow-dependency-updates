import { afterEach, describe, expect, mock, spyOn, test } from "bun:test";
import {
  activityOfGraph,
  actsOutsidePlatform,
  AgentRunner,
  FileStore,
  lineOutOfStep,
  problemsOf,
  Resources,
  type TaskFile,
  type TaskNote,
} from "@jive-sh/workflow-platform";
import { Array as Arr, Effect, Exit, Option, pipe, Schema } from "effect";
import manifest from "../package.json";
import * as packageWorkflows from "./generated/workflows";
import {
  checkRetryBudget,
  ciPolling,
  compareSemver,
  DEFAULT_ALLOWED_PR_AUTHORS,
  DEFAULT_REPOSITORY_POLICY,
  DEFAULT_RETRY_BUDGET,
  dependencyUpdates,
  dependencyUpdateTask,
  evaluateDependencyChange,
  evaluateInvariants,
  evaluateRetryBudget,
  explainAndEscalate,
  isAllowedDependencyFile,
  mergeUnderPolicy,
  migrateConsumer,
  parseSemver,
  runCi,
  summarizeCheckRuns,
  trackDownstreamAdoption,
  verifyRelease,
  type DependencyUpdateFields,
} from "./index";

afterEach(() => mock.restore());

const decodeJson = Schema.decodeUnknownSync(Schema.fromJsonString(Schema.Unknown));
const decodeTaskFields = Schema.decodeUnknownSync(dependencyUpdateTask.fields);

const baseInput = (overrides: Readonly<Record<string, unknown>> = {}): DependencyUpdateFields =>
  decodeTaskFields({
    repository: "jive-sh/example-consumer",
    pullRequestNumber: 42,
    headBranch: "renovate/effect-4.x",
    headCommit: "1111111111111111111111111111111111111111",
    baseBranch: "main",
    dependencyName: "effect",
    fromVersion: "4.1.7",
    toVersion: "4.2.0",
    updateType: "minor",
    ...overrides,
  });

const makeMemoryFileStore = (initial: ReadonlyMap<string, Uint8Array> = new Map()) => {
  const store = new Map(initial);
  let counter = 0;
  const service: FileStore.IFileStore = {
    write: function* (file) {
      const ref = `mem/${++counter}/${file.name}`;
      store.set(ref, file.bytes);
      return { name: file.name, ref };
    },
    read: function* (file) {
      return yield* Option.match(Option.fromUndefinedOr(store.get(file.ref)), {
        onNone: () => Effect.fail(new FileStore.FileStoreError({ file: file.name, cause: `missing file ${file.ref}` })),
        onSome: (bytes) => Effect.succeed(bytes),
      });
    },
  };
  return { service, store };
};

interface RecordedResourceCall {
  readonly resource: string;
  readonly module: string;
  readonly function: string;
  readonly args: Readonly<Record<string, unknown>>;
}

const makeFakeResources = (
  handler: (call: RecordedResourceCall) => unknown,
): { readonly service: Resources.IResources; readonly calls: Array<RecordedResourceCall> } => {
  const calls: Array<RecordedResourceCall> = [];
  const service: Resources.IResources = {
    call: function* (input) {
      calls.push(input);
      return handler(input);
    },
  };
  return { service, calls };
};

const makeFakeAgentRunner = (outputs: ReadonlyArray<string>): { readonly service: AgentRunner.IAgentRunner; readonly prompts: Array<string> } => {
  const prompts: Array<string> = [];
  let index = 0;
  const service: AgentRunner.IAgentRunner = {
    maybeForResource: Option.none(),
    run: function* (input) {
      prompts.push(input.prompt);
      const output = Option.getOrElse(Option.fromUndefinedOr(outputs[index++]), () => "{}");
      return {
        maybeUsage: Option.none(),
        output,
        agent: "claude-opus-5-5",
        stoppedAtTurnLimit: false,
        transcript: { name: "transcript.json", ref: `mem/transcript-${index}.json` },
        spend: { fresh: 100, cacheWrite: 0, cacheRead: 0, output: 50, requests: 1, costUsd: 0.01 },
      };
    },
  };
  return { service, prompts };
};

/** Executes a single compiled step in-memory and applies its returned field/file updates to a simulated task state. */
const runStep = async <S extends keyof typeof packageWorkflows.dependencyUpdates.runnableSteps>(input: {
  readonly stepName: S;
  readonly fields: DependencyUpdateFields;
  readonly files: Array<TaskFile>;
  readonly notes: Array<TaskNote>;
  readonly resources: Resources.IResources;
  readonly fileStore: FileStore.IFileStore;
  readonly fileMap: Map<string, Uint8Array>;
  readonly agentRunner: AgentRunner.IAgentRunner;
}) => {
  const runnable = Option.getOrThrow(Option.fromUndefinedOr(packageWorkflows.dependencyUpdates.runnableSteps[input.stepName]));
  const outcome = await Effect.runPromise(
    pipe(
      Effect.gen(() =>
        runnable.run({
          taskId: "task-42",
          maybeModelChoice: Option.none(),
          fields: input.fields,
          files: input.files,
          notes: input.notes,
          lastFingerprint: Option.none(),
          resources: {},
          maybeAffinityBranch: Option.none(),
          maybeGitCheckout: Option.none(),
        }),
      ),
      Effect.provideService(Resources.Resources, input.resources),
      Effect.provideService(FileStore.FileStore, input.fileStore),
      Effect.provideService(AgentRunner.AgentRunner, input.agentRunner),
    ),
  );

  const nextFields: DependencyUpdateFields = Option.match(outcome.maybeFields, {
    onNone: () => input.fields,
    onSome: (patch) => ({ ...input.fields, ...patch }),
  });

  const nextFiles = [...input.files];
  for (const written of outcome.files) {
    const ref = `written/${nextFiles.length + 1}/${written.name}`;
    input.fileMap.set(ref, written.bytes);
    const existingIndex = nextFiles.findIndex((file) => file.name === written.name);
    const record: TaskFile = { name: written.name, ref };
    if (existingIndex >= 0) nextFiles[existingIndex] = record;
    else nextFiles.push(record);
  }

  const nextNotes = Option.match(outcome.maybeNote, {
    onNone: () => input.notes,
    onSome: (note) => [...input.notes, { workflow: "dependencyUpdates", step: input.stepName, note, at: Date.now() }],
  });

  return { outcome, fields: nextFields, files: nextFiles, notes: nextNotes };
};

/** Executes the compiled BPMN graph from its `task` start event until a terminal end state (`adopted` or `escalated`). */
const simulateWorkflow = async (input: {
  readonly initialFields: DependencyUpdateFields;
  readonly resourcesHandler: (call: RecordedResourceCall) => unknown;
  readonly agentOutputs: ReadonlyArray<string>;
}) => {
  const graph = packageWorkflows.dependencyUpdates.graph;
  const { service: fileStore, store: fileMap } = makeMemoryFileStore();
  const { service: resources, calls: resourceCalls } = makeFakeResources(input.resourcesHandler);
  const { service: agentRunner, prompts: agentPrompts } = makeFakeAgentRunner(input.agentOutputs);

  let fields = input.initialFields;
  let files: Array<TaskFile> = [];
  let notes: Array<TaskNote> = [];
  const visitedSteps: Array<string> = [];

  const startLine = Option.getOrThrow(Option.fromUndefinedOr(graph.lines.find((line) => "event" in line.from && line.from.event === "task")));
  let currentTarget = startLine.to;

  let guardCounter = 0;
  while ("step" in currentTarget) {
    guardCounter += 1;
    if (guardCounter > 50) throw new Error("workflow simulation exceeded 50 step transitions");
    const stepName = currentTarget.step;
    visitedSteps.push(stepName);
    const stepResult = await runStep({
      stepName,
      fields,
      files,
      notes,
      resources,
      fileStore,
      fileMap,
      agentRunner,
    });
    fields = stepResult.fields;
    files = stepResult.files;
    notes = stepResult.notes;

    const nextTransition = Option.getOrThrow(
      lineOutOfStep({
        graph,
        step: stepName,
        endState: stepResult.outcome.endState,
        travelled: [],
      }),
    );
    currentTarget = nextTransition.line.to;
  }

  return {
    endState: currentTarget.end,
    fields,
    files,
    notes,
    visitedSteps,
    resourceCalls,
    agentPrompts,
    fileMap,
  };
};

describe("compiled dependencyUpdates BPMN graph", () => {
  test("passes platform validation with zero problems and matches Alex's diagram", () => {
    const graph = packageWorkflows.dependencyUpdates.graph;
    expect(graph.name).toBe("dependencyUpdates");
    expect(Option.fromUndefinedOr(graph.title)).toEqual(Option.some("Dependency updates"));
    expect(problemsOf(graph)).toEqual([]);
    expect(graph.endStates).toEqual(["adopted", "escalated"]);
    expect(graph.budgets).toEqual({ agents: 1, cpu: 1 });
    expect(graph.events).toEqual([
      {
        id: "task",
        kind: "task",
        source: { resource: "repository", eventTypes: ["pull_request.opened", "pull_request.synchronize"] },
      },
    ]);
    expect(graph.steps.map((step) => step.id)).toEqual([
      "evaluateDependencyChange",
      "runCi",
      "migrateConsumer",
      "checkRetryBudget",
      "explainAndEscalate",
      "mergeUnderPolicy",
      "verifyRelease",
      "trackDownstreamAdoption",
    ]);

    const edges = graph.lines.map((line) => ({ id: line.id, guard: Option.fromUndefinedOr(line.guard) }));
    expect(edges).toStrictEqual([
      { id: "event.task>step.evaluateDependencyChange", guard: Option.some("Renovate opens PR") },
      { id: "step.evaluateDependencyChange.violatesInvariant>step.explainAndEscalate", guard: Option.some("Yes") },
      { id: "step.evaluateDependencyChange.invariantSatisfied>step.runCi", guard: Option.some("No") },
      { id: "step.runCi.passed>step.mergeUnderPolicy", guard: Option.some("Yes") },
      { id: "step.runCi.failed>step.migrateConsumer", guard: Option.some("No") },
      { id: "step.migrateConsumer.migrated>step.checkRetryBudget", guard: Option.some("Migration attempt recorded") },
      { id: "step.checkRetryBudget.available>step.runCi", guard: Option.some("Yes") },
      { id: "step.checkRetryBudget.exhausted>step.explainAndEscalate", guard: Option.some("No") },
      { id: "step.explainAndEscalate.escalated>end.escalated", guard: Option.some("Escalated to Alex") },
      { id: "step.mergeUnderPolicy.merged>step.verifyRelease", guard: Option.some("Merged under policy") },
      { id: "step.mergeUnderPolicy.conflict>step.explainAndEscalate", guard: Option.some("Merge conflict or head moved") },
      { id: "step.mergeUnderPolicy.notMergeable>step.explainAndEscalate", guard: Option.some("Not mergeable under policy") },
      { id: "step.verifyRelease.verified>step.trackDownstreamAdoption", guard: Option.some("Release verified") },
      { id: "step.trackDownstreamAdoption.adopted>end.adopted", guard: Option.some("Downstream adoption tracked") },
    ]);

    expect(graph).toHaveProperty("resources.pullRequests", {
      provider: "git-host",
      type: "pullRequest",
      permissions: ["read", "write-source", "comment", "merge"],
    });

    const activity = activityOfGraph(graph);
    expect(activity.title).toBe("Dependency updates");
    expect(activity.steps).toHaveLength(8);
  });

  test("enforces explicit task-data retry budget with ZERO platform line limits or step retries", () => {
    const graph = packageWorkflows.dependencyUpdates.graph;
    for (const line of graph.lines) {
      expect(Option.isNone(Option.fromUndefinedOr(line.limit))).toBe(true);
    }
    for (const step of graph.steps) {
      expect(Option.isNone(Option.fromUndefinedOr(step.retries))).toBe(true);
    }
  });

  test("pins runCi compute machine to the compiled platform and workflow versions", () => {
    const runCiStep = Option.getOrThrow(Option.fromUndefinedOr(packageWorkflows.dependencyUpdates.graph.steps.find((s) => s.id === "runCi")));
    const machine = Option.getOrThrow(Option.fromUndefinedOr(runCiStep.machine));
    const command = machine.command.join(" ");
    expect(command).toContain(`@jive-sh/workflow-platform@${manifest.devDependencies["@jive-sh/workflow-platform"]}`);
    expect(command).toContain(`jive-resource-provider-git-host@${manifest.dependencies["jive-resource-provider-git-host"]}`);
    expect(command).toContain(`${manifest.name}@${manifest.version}`);
  });

  test("declares op: action only on mutating steps so read-only steps remain withdrawable", () => {
    const graph = packageWorkflows.dependencyUpdates.graph;
    const mutatingSteps = graph.steps.filter((step) => actsOutsidePlatform(step)).map((step) => step.id);
    expect(mutatingSteps).toEqual(["migrateConsumer", "explainAndEscalate", "mergeUnderPolicy"]);
  });

  test("exports all steps and workflow settings cleanly", () => {
    expect(dependencyUpdates.endStates).toEqual(["adopted", "escalated"]);
    expect(evaluateDependencyChange.kind).toBe("code");
    expect(runCi.kind).toBe("code");
    expect(migrateConsumer.kind).toBe("agent");
    expect(checkRetryBudget.kind).toBe("code");
    expect(explainAndEscalate.kind).toBe("code");
    expect(mergeUnderPolicy.kind).toBe("code");
    expect(verifyRelease.kind).toBe("code");
    expect(trackDownstreamAdoption.kind).toBe("code");
  });
});

describe("task schema defaults and pure domain logic", () => {
  test("decodes task defaults cleanly", () => {
    const decoded = baseInput();
    expect(decoded.migrationAttempts).toBe(0);
    expect(decoded.ciRuns).toBe(0);
    expect(decoded.retryBudget).toBe(DEFAULT_RETRY_BUDGET);
    expect(decoded.policy).toEqual(DEFAULT_REPOSITORY_POLICY);
    expect(decoded.invariantViolations).toEqual([]);
    expect(decoded.downstreamRepos).toEqual([]);
    expect(decoded.adoptedDownstreamRepos).toEqual([]);
    expect(decoded.releaseVerified).toBe(false);
    expect(Option.isNone(decoded.releasePackage)).toBe(true);
    expect(Option.isNone(decoded.mergeCommit)).toBe(true);
  });

  test("parses and compares semantic versions", () => {
    const a = Option.getOrThrow(parseSemver("^4.1.7"));
    const b = Option.getOrThrow(parseSemver("4.2.0"));
    const pre = Option.getOrThrow(parseSemver("4.2.0-rc.1"));
    expect(compareSemver(a, b)).toBe(-1);
    expect(compareSemver(b, a)).toBe(1);
    expect(compareSemver(pre, b)).toBe(-1);
    expect(Option.isNone(parseSemver("not-a-semver"))).toBe(true);
  });

  test("evaluates repository invariants (allowing major bumps, blocking suspicious signals)", () => {
    expect(evaluateInvariants(baseInput()).violatesInvariant).toBe(false);

    // Major version bumps MUST pass invariants so they flow into CI and migrateConsumer.
    const majorUpdate = evaluateInvariants(
      baseInput({
        fromVersion: "4.1.7",
        toVersion: "5.0.0",
        updateType: "major",
        changedFiles: ["package.json", "packages/app/package.json", "bun.lock"],
        prAuthor: "renovate[bot]",
        sourceRegistry: "https://registry.npmjs.org/",
      }),
    );
    expect(majorUpdate.violatesInvariant).toBe(false);

    expect(isAllowedDependencyFile("packages/web/package.json", DEFAULT_REPOSITORY_POLICY.allowedDependencyFiles)).toBe(true);
    expect(isAllowedDependencyFile("src/index.ts", DEFAULT_REPOSITORY_POLICY.allowedDependencyFiles)).toBe(false);
    expect(isAllowedDependencyFile("../package.json", DEFAULT_REPOSITORY_POLICY.allowedDependencyFiles)).toBe(false);

    const unexpectedFiles = evaluateInvariants(baseInput({ changedFiles: ["package.json", "src/auth.ts", ".github/workflows/release.yml"] }));
    expect(unexpectedFiles.violatesInvariant).toBe(true);
    expect(Option.getOrThrow(Arr.head(unexpectedFiles.violations))).toContain("unexpected non-dependency file(s)");

    const suspiciousRename = evaluateInvariants(baseInput({ targetPackageName: "evil-effect" }));
    expect(suspiciousRename.violatesInvariant).toBe(true);
    expect(Option.getOrThrow(Arr.head(suspiciousRename.violations))).toContain("suspicious package rename/replacement");

    const unexpectedAuthor = evaluateInvariants(baseInput({ prAuthor: "unknown-user" }));
    expect(unexpectedAuthor.violatesInvariant).toBe(true);
    expect(Option.getOrThrow(Arr.head(unexpectedAuthor.violations))).toContain("unexpected PR author");

    const untrustedAuthor = evaluateInvariants(baseInput({ prAuthor: "random-user" }));
    expect(untrustedAuthor.violatesInvariant).toBe(true);
    expect(Option.getOrThrow(Arr.head(untrustedAuthor.violations))).toContain('unexpected PR author "random-user"');

    const untrustedRegistry = evaluateInvariants(baseInput({ sourceRegistry: "https://untrusted.registry.example" }));
    expect(untrustedRegistry.violatesInvariant).toBe(true);
    expect(Option.getOrThrow(Arr.head(untrustedRegistry.violations))).toContain("untrusted package source registry");

    const blockedLabel = evaluateInvariants(baseInput({ prLabels: ["dependencies", "do-not-merge"] }));
    expect(blockedLabel.violatesInvariant).toBe(true);
    expect(Option.getOrThrow(Arr.head(blockedLabel.violations))).toContain("blocked label(s)");

    const flaggedAnomaly = evaluateInvariants(baseInput({ anomalies: ["lockfile integrity hash mismatch"] }));
    expect(flaggedAnomaly.violatesInvariant).toBe(true);
    expect(Option.getOrThrow(Arr.head(flaggedAnomaly.violations))).toContain("lockfile integrity hash mismatch");

    const blocked = evaluateInvariants(
      baseInput({
        policy: { ...DEFAULT_REPOSITORY_POLICY, blockedPackages: ["effect"] },
      }),
    );
    expect(blocked.violatesInvariant).toBe(true);

    const pinned = evaluateInvariants(
      baseInput({
        policy: { ...DEFAULT_REPOSITORY_POLICY, pinnedPackages: ["effect"] },
      }),
    );
    expect(pinned.violatesInvariant).toBe(true);

    const prerelease = evaluateInvariants(baseInput({ toVersion: "4.2.0-beta.1" }));
    expect(prerelease.violatesInvariant).toBe(true);

    const downgrade = evaluateInvariants(baseInput({ fromVersion: "4.2.0", toVersion: "4.1.0", updateType: "minor" }));
    expect(downgrade.violatesInvariant).toBe(true);

    const digestSameVersion = evaluateInvariants(baseInput({ fromVersion: "4.1.7", toVersion: "4.1.7", updateType: "digest" }));
    expect(digestSameVersion.violatesInvariant).toBe(false);
  });

  test("uses strictly generic Renovate PR authors by default and honors caller-supplied bot authors in policy.allowedPrAuthors", () => {
    expect(DEFAULT_ALLOWED_PR_AUTHORS).toEqual(["renovate[bot]", "renovate"]);
    expect(DEFAULT_REPOSITORY_POLICY.allowedPrAuthors).toEqual(["renovate[bot]", "renovate"]);
    expect(DEFAULT_ALLOWED_PR_AUTHORS).not.toContain("jive-sh[bot]");

    for (const trustedAuthor of ["renovate[bot]", "renovate"]) {
      const evaluation = evaluateInvariants(baseInput({ prAuthor: trustedAuthor }));
      expect(evaluation.violatesInvariant).toBe(false);
      expect(evaluation.violations).toEqual([]);
    }

    for (const unlistedAuthor of ["random-user", "custom-org[bot]", "jive-sh[bot]"]) {
      const defaultEvaluation = evaluateInvariants(baseInput({ prAuthor: unlistedAuthor }));
      expect(defaultEvaluation.violatesInvariant).toBe(true);
      expect(defaultEvaluation.violations).toEqual([`unexpected PR author "${unlistedAuthor}" (allowed: renovate[bot], renovate)`]);
    }

    const callerSuppliedEvaluation = evaluateInvariants(
      baseInput({
        prAuthor: "custom-org[bot]",
        policy: {
          ...DEFAULT_REPOSITORY_POLICY,
          allowedPrAuthors: [...DEFAULT_ALLOWED_PR_AUTHORS, "custom-org[bot]"],
        },
      }),
    );
    expect(callerSuppliedEvaluation.violatesInvariant).toBe(false);
    expect(callerSuppliedEvaluation.violations).toEqual([]);
  });

  test("evaluates explicit retry budget from task fields", () => {
    expect(evaluateRetryBudget({ ciRuns: 1, migrationAttempts: 0, retryBudget: 0 }).decision).toBe("exhausted");
    expect(evaluateRetryBudget({ ciRuns: 1, migrationAttempts: 1, retryBudget: 3 }).decision).toBe("available");
    expect(evaluateRetryBudget({ ciRuns: 2, migrationAttempts: 2, retryBudget: 3 }).decision).toBe("available");
    expect(evaluateRetryBudget({ ciRuns: 3, migrationAttempts: 3, retryBudget: 3 }).decision).toBe("available");
    expect(evaluateRetryBudget({ ciRuns: 4, migrationAttempts: 3, retryBudget: 3 }).decision).toBe("exhausted");
    expect(evaluateRetryBudget({ ciRuns: 1, migrationAttempts: 0, retryBudget: 3 }).decision).toBe("exhausted");
  });

  test("summarizes check runs against required checks", () => {
    const ok = summarizeCheckRuns({
      runs: [{ name: "audit", status: "completed", maybeConclusion: Option.some("success"), maybeTitle: Option.none(), maybeSummary: Option.none() }],
      requiredChecks: ["audit"],
      requireCleanChecks: true,
    });
    expect(ok.passed).toBe(true);
    expect(ok.settled).toBe(true);

    const pending = summarizeCheckRuns({
      runs: [{ name: "audit", status: "in_progress", maybeConclusion: Option.none(), maybeTitle: Option.none(), maybeSummary: Option.none() }],
      requiredChecks: ["audit"],
      requireCleanChecks: true,
    });
    expect(pending.passed).toBe(false);
    expect(pending.settled).toBe(false);

    const missing = summarizeCheckRuns({
      runs: [{ name: "lint", status: "completed", maybeConclusion: Option.some("success"), maybeTitle: Option.none(), maybeSummary: Option.none() }],
      requiredChecks: ["audit"],
      requireCleanChecks: true,
    });
    expect(missing.passed).toBe(false);
    expect(missing.settled).toBe(false);
    expect(missing.missingRequired).toEqual(["audit"]);
  });
});

describe("end-to-end dependencyUpdates workflow paths", () => {
  const foundRepo = {
    status: "found",
    resource: {
      id: "jive-sh/example-consumer",
      immutableId: "repo-1",
      ownerImmutableId: "owner-1",
      organization: "jive-sh",
      name: "example-consumer",
      visibility: "public",
      defaultBranch: "main",
      protected: true,
      url: "https://github.com/jive-sh/example-consumer",
    },
  } as const;

  const foundPr = (overrides: Readonly<{ readonly headCommit: string; readonly author: string; readonly labels: ReadonlyArray<string> }>) =>
    decodeJson(
      JSON.stringify({
        status: "found",
        resource: {
          id: "jive-sh/example-consumer/42",
          organization: "jive-sh",
          repository: "example-consumer",
          number: 42,
          title: "chore(deps): update dependency effect",
          body: "Renovate update",
          state: "open",
          draft: false,
          head: "renovate/effect-4.x",
          headCommit: overrides.headCommit,
          base: "main",
          author: overrides.author,
          labels: overrides.labels,
          url: "https://github.com/jive-sh/example-consumer/pull/42",
        },
      }),
    );

  const foundPrFiles = (headCommit: string, paths: ReadonlyArray<string>) =>
    decodeJson(
      `{"status":"found","headCommit":${JSON.stringify(headCommit)},"files":[${paths
        .map((path) => `{"path":${JSON.stringify(path)},"status":"modified","additions":2,"deletions":2,"changes":4,"patch":"@@ -1 +1 @@","previousPath":null}`)
        .join(",")}]}`,
    );

  test("Path A: suspicious Renovate PR (live files + blocked label) routes straight to explainAndEscalate and ends escalated", async () => {
    const head = "1111111111111111111111111111111111111111";
    const result = await simulateWorkflow({
      initialFields: baseInput({
        sourceRegistry: "https://untrusted.registry.example",
      }),
      agentOutputs: [],
      resourcesHandler: (call) => {
        if (call.module === "pullRequests" && call.function === "get") {
          return foundPr({ headCommit: head, author: "renovate[bot]", labels: ["dependencies", "do-not-merge"] });
        }
        if (call.module === "pullRequests" && call.function === "files") {
          return foundPrFiles(head, ["package.json", "src/secrets.ts"]);
        }
        if (call.module === "pullRequests" && call.function === "comment") {
          return { status: "commented", commentId: "c-101", url: "https://github.com/jive-sh/example-consumer/pull/42#issuecomment-101" };
        }
        throw new Error(`unexpected call ${call.module}.${call.function}`);
      },
    });

    expect(result.endState).toBe("escalated");
    expect(result.visitedSteps).toEqual(["evaluateDependencyChange", "explainAndEscalate"]);
    expect(result.fields.invariantViolations).toHaveLength(3);
    expect(result.fields.changedFiles).toEqual(["package.json", "src/secrets.ts"]);
    expect(result.fields.prLabels).toEqual(["dependencies", "do-not-merge"]);
    expect(result.fields.ciRuns).toBe(0);
    expect(result.fields.migrationAttempts).toBe(0);
    expect(result.fields.escalationReference).toEqual(Option.some("https://github.com/jive-sh/example-consumer/pull/42#issuecomment-101"));
    expect(result.agentPrompts).toHaveLength(0);
  });

  test("Path B: clean CI merges under policy, verifies published release, and tracks downstream adoption", async () => {
    const head = "1111111111111111111111111111111111111111";
    const result = await simulateWorkflow({
      initialFields: baseInput({
        policy: { ...DEFAULT_REPOSITORY_POLICY, publishToRegistry: true, requiredChecks: ["jive:cicd:audit"] },
        releasePackage: "@jive-sh/example-consumer",
        releaseVersion: "1.4.0",
        downstreamRepos: ["jive-sh/app-a", "jive-sh/app-b"],
      }),
      agentOutputs: [],
      resourcesHandler: (call) => {
        if (call.module === "pullRequests" && call.function === "get") {
          return foundPr({ headCommit: head, author: "renovate[bot]", labels: ["dependencies"] });
        }
        if (call.module === "pullRequests" && call.function === "files") {
          return foundPrFiles(head, ["package.json", "bun.lock"]);
        }
        if (call.module === "repositories" && call.function === "get") return foundRepo;
        if (call.module === "repositories" && call.function === "checkRuns") {
          return {
            status: "found",
            runs: [{ name: "jive:cicd:audit", status: "completed", conclusion: "success", title: "All checks passed", summary: "ok" }],
          };
        }
        if (call.module === "pullRequests" && call.function === "merge") {
          return { status: "merged", commit: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa" };
        }
        if (call.module === "packages" && call.function === "get") {
          return {
            status: "found",
            resource: {
              id: "@jive-sh/example-consumer",
              name: "@jive-sh/example-consumer",
              access: "public",
              publishers: [
                {
                  repository: { owner: "jive-sh", name: "example-consumer" },
                  workflowFile: "release.yml",
                  environment: "npm",
                  status: "validated",
                },
              ],
            },
          };
        }
        if (call.module === "pullRequests" && call.function === "list") {
          if (call.args["repository"] === "app-a") {
            return { status: "found", resources: [] };
          }
          return {
            status: "found",
            resources: [
              {
                id: "jive-sh/app-b/7",
                organization: "jive-sh",
                repository: "app-b",
                number: 7,
                title: "chore(deps): update @jive-sh/example-consumer to 1.4.0",
                body: "",
                state: "open",
                draft: false,
                head: "renovate/example-consumer",
                headCommit: "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
                base: "main",
                author: "renovate[bot]",
                labels: ["dependencies"],
                url: "https://github.com/jive-sh/app-b/pull/7",
              },
            ],
          };
        }
        throw new Error(`unexpected call ${call.module}.${call.function}`);
      },
    });

    expect(result.endState).toBe("adopted");
    expect(result.visitedSteps).toEqual(["evaluateDependencyChange", "runCi", "mergeUnderPolicy", "verifyRelease", "trackDownstreamAdoption"]);
    expect(result.fields.ciRuns).toBe(1);
    expect(result.fields.migrationAttempts).toBe(0);
    expect(result.fields.mergeCommit).toEqual(Option.some("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"));
    expect(result.fields.releaseVerified).toBe(true);
    expect(result.fields.adoptedDownstreamRepos).toEqual(["jive-sh/app-a"]);
  });

  test("Path C: major version bump passes invariants -> CI failure -> agent migrates -> checkRetryBudget routes back to runCi -> passes and adopts", async () => {
    const initialSha = "1111111111111111111111111111111111111111";
    const migratedSha = "2222222222222222222222222222222222222222";
    const result = await simulateWorkflow({
      initialFields: baseInput({
        fromVersion: "4.1.7",
        toVersion: "5.0.0",
        updateType: "major",
        retryBudget: 2,
      }),
      agentOutputs: [
        JSON.stringify({
          status: "applied",
          summary: "Migrated consumer to Effect 5.0.0 Schema API",
          files: [{ path: "src/schema.ts", contents: "export const updated = true;\n" }],
          deletions: [],
        }),
      ],
      resourcesHandler: (call) => {
        if (call.module === "pullRequests" && call.function === "get") {
          return foundPr({ headCommit: initialSha, author: "renovate[bot]", labels: ["dependencies"] });
        }
        if (call.module === "pullRequests" && call.function === "files") {
          return foundPrFiles(initialSha, ["package.json", "bun.lock"]);
        }
        if (call.module === "repositories" && call.function === "get") return foundRepo;
        if (call.module === "repositories" && call.function === "checkRuns") {
          const passed = call.args["ref"] === migratedSha;
          return {
            status: "found",
            runs: [
              {
                name: "audit",
                status: "completed",
                conclusion: passed ? "success" : "failure",
                title: passed ? "Passed" : "Typecheck failed in src/schema.ts",
                summary: passed ? "ok" : "TS2345",
              },
            ],
          };
        }
        if (call.module === "repositories" && call.function === "commitSource") {
          return { status: "committed", commit: migratedSha };
        }
        if (call.module === "pullRequests" && call.function === "merge") {
          return { status: "merged", commit: "3333333333333333333333333333333333333333" };
        }
        throw new Error(`unexpected call ${call.module}.${call.function}`);
      },
    });

    expect(result.endState).toBe("adopted");
    expect(result.visitedSteps).toEqual([
      "evaluateDependencyChange",
      "runCi",
      "migrateConsumer",
      "checkRetryBudget",
      "runCi",
      "mergeUnderPolicy",
      "verifyRelease",
      "trackDownstreamAdoption",
    ]);
    expect(result.fields.ciRuns).toBe(2);
    expect(result.fields.migrationAttempts).toBe(1);
    expect(result.fields.headCommit).toBe(migratedSha);
    expect(result.fields.releaseVerified).toBe(true);
    expect(result.agentPrompts).toHaveLength(1);
  });

  test("Path D: exhausting explicit retryBudget (2) runs 2 migrations and 3 CI runs, then escalates without wasting a 3rd LLM call", async () => {
    const initialSha = "1111111111111111111111111111111111111111";
    let commitIndex = 0;
    const result = await simulateWorkflow({
      initialFields: baseInput({ retryBudget: 2 }),
      agentOutputs: [
        JSON.stringify({
          status: "applied",
          summary: "Attempt 1 fix",
          files: [{ path: "src/a.ts", contents: "export const a = 1;\n" }],
          deletions: [],
        }),
        JSON.stringify({
          status: "applied",
          summary: "Attempt 2 fix",
          files: [{ path: "src/a.ts", contents: "export const a = 2;\n" }],
          deletions: [],
        }),
      ],
      resourcesHandler: (call) => {
        if (call.module === "pullRequests" && call.function === "get") {
          return foundPr({ headCommit: initialSha, author: "renovate[bot]", labels: [] });
        }
        if (call.module === "pullRequests" && call.function === "files") {
          return foundPrFiles(initialSha, ["package.json", "bun.lock"]);
        }
        if (call.module === "repositories" && call.function === "get") return foundRepo;
        if (call.module === "repositories" && call.function === "checkRuns") {
          return {
            status: "found",
            runs: [{ name: "audit", status: "completed", conclusion: "failure", title: "Tests failed", summary: "assertion error" }],
          };
        }
        if (call.module === "repositories" && call.function === "commitSource") {
          commitIndex += 1;
          return { status: "committed", commit: `${commitIndex}`.repeat(40) };
        }
        if (call.module === "pullRequests" && call.function === "comment") {
          return { status: "commented", commentId: "c-202", url: "https://github.com/jive-sh/example-consumer/pull/42#issuecomment-202" };
        }
        throw new Error(`unexpected call ${call.module}.${call.function}`);
      },
    });

    expect(result.endState).toBe("escalated");
    expect(result.visitedSteps).toEqual([
      "evaluateDependencyChange",
      "runCi",
      "migrateConsumer",
      "checkRetryBudget",
      "runCi",
      "migrateConsumer",
      "checkRetryBudget",
      "runCi",
      "migrateConsumer",
      "checkRetryBudget",
      "explainAndEscalate",
    ]);
    expect(result.fields.ciRuns).toBe(3);
    expect(result.fields.migrationAttempts).toBe(2);
    expect(result.agentPrompts).toHaveLength(2);
    expect(result.fields.escalationReference).toEqual(Option.some("https://github.com/jive-sh/example-consumer/pull/42#issuecomment-202"));
  });

  test("Path E: agent reporting unfixable escalates immediately via checkRetryBudget without re-running CI", async () => {
    const initialSha = "1111111111111111111111111111111111111111";
    const result = await simulateWorkflow({
      initialFields: baseInput({ retryBudget: 3 }),
      agentOutputs: [
        JSON.stringify({
          status: "unfixable",
          summary: "Requires upstream API redesign beyond automated consumer migration",
          files: [],
          deletions: [],
        }),
      ],
      resourcesHandler: (call) => {
        if (call.module === "pullRequests" && call.function === "get") {
          return foundPr({ headCommit: initialSha, author: "renovate[bot]", labels: [] });
        }
        if (call.module === "pullRequests" && call.function === "files") {
          return foundPrFiles(initialSha, ["package.json", "bun.lock"]);
        }
        if (call.module === "repositories" && call.function === "get") return foundRepo;
        if (call.module === "repositories" && call.function === "checkRuns") {
          return {
            status: "found",
            runs: [{ name: "audit", status: "completed", conclusion: "failure", title: "Build failed", summary: "removed API" }],
          };
        }
        if (call.module === "pullRequests" && call.function === "comment") {
          return { status: "commented", commentId: "c-303", url: "https://github.com/jive-sh/example-consumer/pull/42#issuecomment-303" };
        }
        throw new Error(`unexpected call ${call.module}.${call.function}`);
      },
    });

    expect(result.endState).toBe("escalated");
    expect(result.visitedSteps).toEqual(["evaluateDependencyChange", "runCi", "migrateConsumer", "checkRetryBudget", "explainAndEscalate"]);
    expect(result.fields.ciRuns).toBe(1);
    expect(result.fields.migrationAttempts).toBe(0);
    expect(result.fields.escalationReference).toEqual(Option.some("https://github.com/jive-sh/example-consumer/pull/42#issuecomment-303"));
  });

  test.each([
    {
      name: "conflict (head moved mid-flight)",
      mergeAnswer: { status: "conflict", reason: "head SHA changed before merge" },
      expectedText: "Merge conflict or head commit moved mid-flight",
    },
    {
      name: "notMergeable (policy refusal)",
      mergeAnswer: { status: "notMergeable", reason: "required CODEOWNERS approval missing" },
      expectedText: "Repository policy refused merge",
    },
  ])("mergeUnderPolicy handles $name cleanly by escalating to Alex", async ({ mergeAnswer, expectedText }) => {
    const initialSha = "1111111111111111111111111111111111111111";
    const result = await simulateWorkflow({
      initialFields: baseInput(),
      agentOutputs: [],
      resourcesHandler: (call) => {
        if (call.module === "pullRequests" && call.function === "get") {
          return foundPr({ headCommit: initialSha, author: "renovate[bot]", labels: [] });
        }
        if (call.module === "pullRequests" && call.function === "files") {
          return foundPrFiles(initialSha, ["package.json", "bun.lock"]);
        }
        if (call.module === "repositories" && call.function === "get") return foundRepo;
        if (call.module === "repositories" && call.function === "checkRuns") {
          return {
            status: "found",
            runs: [{ name: "audit", status: "completed", conclusion: "success", title: "Passed", summary: "ok" }],
          };
        }
        if (call.module === "pullRequests" && call.function === "merge") {
          return mergeAnswer;
        }
        if (call.module === "pullRequests" && call.function === "comment") {
          return { status: "commented", commentId: "c-404", url: "https://github.com/jive-sh/example-consumer/pull/42#issuecomment-404" };
        }
        throw new Error(`unexpected call ${call.module}.${call.function}`);
      },
    });

    expect(result.endState).toBe("escalated");
    expect(result.visitedSteps).toEqual(["evaluateDependencyChange", "runCi", "mergeUnderPolicy", "explainAndEscalate"]);
    expect(Option.getOrElse(result.fields.escalationReason, () => "")).toContain(expectedText);
    expect(result.fields.escalationReference).toEqual(Option.some("https://github.com/jive-sh/example-consumer/pull/42#issuecomment-404"));
  });

  test("runCi polls through empty and in_progress check runs until settled instead of prematurely invoking migrateConsumer", async () => {
    const initialSha = "1111111111111111111111111111111111111111";
    const sleepSpy = spyOn(ciPolling, "sleep").mockImplementation(() => Effect.void);
    spyOn(ciPolling, "maxPolls").mockReturnValue(5);
    spyOn(ciPolling, "intervalMs").mockReturnValue(10);

    let checkCall = 0;
    const result = await simulateWorkflow({
      initialFields: baseInput({
        policy: { ...DEFAULT_REPOSITORY_POLICY, requiredChecks: ["audit"] },
      }),
      agentOutputs: [],
      resourcesHandler: (call) => {
        if (call.module === "pullRequests" && call.function === "get") {
          return foundPr({ headCommit: initialSha, author: "renovate[bot]", labels: [] });
        }
        if (call.module === "pullRequests" && call.function === "files") {
          return foundPrFiles(initialSha, ["package.json", "bun.lock"]);
        }
        if (call.module === "repositories" && call.function === "get") return foundRepo;
        if (call.module === "repositories" && call.function === "checkRuns") {
          checkCall += 1;
          if (checkCall === 1) {
            return { status: "found", runs: [] };
          }
          if (checkCall === 2) {
            return decodeJson('{"status":"found","runs":[{"name":"audit","status":"in_progress","conclusion":null,"title":null,"summary":null}]}');
          }
          return {
            status: "found",
            runs: [{ name: "audit", status: "completed", conclusion: "success", title: "Passed", summary: "ok" }],
          };
        }
        if (call.module === "pullRequests" && call.function === "merge") {
          return { status: "merged", commit: "4444444444444444444444444444444444444444" };
        }
        throw new Error(`unexpected call ${call.module}.${call.function}`);
      },
    });

    expect(result.endState).toBe("adopted");
    expect(result.visitedSteps).toEqual(["evaluateDependencyChange", "runCi", "mergeUnderPolicy", "verifyRelease", "trackDownstreamAdoption"]);
    expect(result.agentPrompts).toHaveLength(0);
    expect(checkCall).toBe(3);
    expect(sleepSpy).toHaveBeenCalledTimes(2);
    expect(result.fields.ciRuns).toBe(1);
  });

  test("runCi fails cleanly once bounded poll budget expires on permanently pending checks", async () => {
    const sleepSpy = spyOn(ciPolling, "sleep").mockImplementation(() => Effect.void);
    spyOn(ciPolling, "maxPolls").mockReturnValue(3);
    spyOn(ciPolling, "intervalMs").mockReturnValue(5);

    const { service: resources, calls } = makeFakeResources((call) => {
      if (call.module === "repositories" && call.function === "get") return foundRepo;
      if (call.module === "repositories" && call.function === "checkRuns") {
        return decodeJson('{"status":"found","runs":[{"name":"audit","status":"queued","conclusion":null,"title":null,"summary":null}]}');
      }
      throw new Error(`unexpected call ${call.module}.${call.function}`);
    });

    const outcome = await Effect.runPromise(
      pipe(
        Effect.gen(() =>
          runCi.run({
            taskId: "task-timeout",
            maybeModelChoice: Option.none(),
            fields: baseInput(),
            files: [],
            notes: [],
            lastFingerprint: Option.none(),
            resources: {},
            maybeAffinityBranch: Option.none(),
            maybeGitCheckout: Option.none(),
          }),
        ),
        Effect.provideService(Resources.Resources, resources),
      ),
    );

    expect(outcome.endState).toBe("failed");
    expect(sleepSpy).toHaveBeenCalledTimes(2);
    expect(calls.filter((call) => call.function === "checkRuns")).toHaveLength(3);
    expect(outcome.maybeFields).toEqual(
      Option.some({
        ciRuns: 1,
        ciFailureSummary: Option.some(expect.stringContaining("CI checks did not settle after 3 poll(s)")),
      }),
    );
    const reportFile = Option.getOrThrow(Arr.findFirst(outcome.files, (file) => file.name === "ci-report.json"));
    expect(decodeJson(new TextDecoder().decode(reportFile.bytes))).toMatchObject({
      pollsUsed: 3,
      timedOut: true,
      passed: false,
    });
  });

  test("verifyRelease fails when package-registry has no validated publisher for the repository", async () => {
    const { service: resources } = makeFakeResources(() => ({
      status: "found",
      resource: {
        id: "@jive-sh/example-consumer",
        name: "@jive-sh/example-consumer",
        access: "public",
        publishers: [
          {
            repository: { owner: "jive-sh", name: "example-consumer" },
            workflowFile: "release.yml",
            environment: "npm",
            status: "unvalidated",
          },
        ],
      },
    }));

    const exit = await Effect.runPromiseExit(
      pipe(
        Effect.gen(() =>
          verifyRelease.run({
            taskId: "task-1",
            maybeModelChoice: Option.none(),
            fields: baseInput({
              policy: { ...DEFAULT_REPOSITORY_POLICY, publishToRegistry: true },
              releasePackage: "@jive-sh/example-consumer",
            }),
            files: [],
            notes: [],
            lastFingerprint: Option.none(),
            resources: {},
            maybeAffinityBranch: Option.none(),
            maybeGitCheckout: Option.none(),
          }),
        ),
        Effect.provideService(Resources.Resources, resources),
      ),
    );

    expect(Exit.isFailure(exit)).toBe(true);
  });
});
