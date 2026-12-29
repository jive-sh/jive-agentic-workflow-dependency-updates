import { AgentRunner, FileStore, Resources, Workflow } from "@jive-sh/workflow-platform";
import { Effect, Option, pipe, Schema } from "effect";
import { makeGitHostOperations, REPOSITORY_RESOURCE } from "../git-host-operations";
import { CI_REPORT_FILE, decodeJsonObjectFromText, jsonFile, MIGRATION_FILE, readOptionalTaskFile, step } from "./shared";

export const MIGRATION_INSTRUCTIONS = `You are a consumer migration engineer updating a repository so it passes CI after a Renovate dependency update.

Inspect the dependency change, CI failure summary, and repository context. Produce minimal, idiomatic consumer migration edits that fix breaking changes without weakening tests, disabling lint rules, or bypassing invariants.

Respond with a single JSON object and nothing else:
{
  "status": "applied" | "unfixable",
  "summary": "concise explanation of the migration or why manual intervention is required",
  "files": [{ "path": "relative/path.ts", "contents": "full updated file contents" }],
  "deletions": [{ "path": "relative/obsolete.ts" }]
}`;

const MigrationPlan = Schema.Struct({
  status: Schema.Literals(["applied", "unfixable"]),
  summary: Schema.NonEmptyString,
  files: Schema.Array(Schema.Struct({ path: Schema.NonEmptyString, contents: Schema.String })),
  deletions: Schema.Array(Schema.Struct({ path: Schema.NonEmptyString })),
});

const decodeMigrationPlan = decodeJsonObjectFromText({
  schema: Schema.fromJsonString(MigrationPlan),
  problem: 'the migration agent did not return a valid JSON object {"status": "applied" | "unfixable", "summary": "...", "files": [...], "deletions": [...]}',
});

/**
 * Step 3 — Agent migrates consumer: invoked after CI fails. Checks whether the task still has budget for another
 * migration attempt (`migrationAttempts < retryBudget`) before spending inference tokens; when budget remains, runs
 * the `migrating` agent model group, commits the resulting migration to the PR branch via `repositories.commitSource`,
 * updates `headCommit`, and explicitly increments `migrationAttempts`. Always routes to `checkRetryBudget`, which owns
 * the explicit BPMN `Retry budget available?` decision.
 */
export const migrateConsumer = step.agent({
  ...Workflow.STEP_DEFAULTS,
  modelGroup: "migrating",
  maybeActivity: Option.some({
    ...Workflow.ACTIVITY_DEFAULTS,
    title: "Agent migrates consumer",
    description: "Generate and commit consumer code migrations to adapt to the dependency update, recording the explicit attempt count on the task.",
    effects: [{ op: "action", resource: REPOSITORY_RESOURCE, name: "commitSource" }],
  }),
  endStates: ["migrated"],
  access: {
    ...Workflow.NO_ACCESS,
    resources: [REPOSITORY_RESOURCE],
    services: [AgentRunner.AgentRunner, FileStore.FileStore, Resources.Resources],
  },
  run: function* ({ fields, files }) {
    if (fields.migrationAttempts >= fields.retryBudget) {
      const report = {
        status: "budgetAlreadyReached",
        attempt: fields.migrationAttempts,
        retryBudget: fields.retryBudget,
        summary: `Skipped agent invocation because migrationAttempts (${fields.migrationAttempts}) already reached retryBudget (${fields.retryBudget}).`,
      };
      return pipe(
        Workflow.outcome("migrated"),
        Workflow.withFiles([jsonFile(MIGRATION_FILE, report)]),
        Workflow.withNote(`skipped migration agent: ${fields.migrationAttempts}/${fields.retryBudget} attempts already used`),
      );
    }

    const resources = yield* Resources.Resources;
    const gitHost = makeGitHostOperations(resources);
    const repoAnswer = yield* gitHost.repository.get();
    if (repoAnswer.status !== "found") {
      return yield* Effect.fail(
        new Error(
          repoAnswer.status === "refused"
            ? `git-host refused repositories.get: ${repoAnswer.reason}`
            : `git-host could not find repository ${fields.repository}`,
        ),
      );
    }

    const maybeCiReport = yield* readOptionalTaskFile({ files, name: CI_REPORT_FILE });
    const nextAttempt = fields.migrationAttempts + 1;
    const prompt = [
      `Repository: ${fields.repository} (PR #${fields.pullRequestNumber}, branch ${fields.headBranch} at ${fields.headCommit})`,
      `Dependency update: ${fields.dependencyName} ${fields.fromVersion} -> ${fields.toVersion} (${fields.updateType})`,
      `Migration attempt: ${nextAttempt} of ${fields.retryBudget}`,
      `CI failure summary: ${Option.getOrElse(fields.ciFailureSummary, () => "none recorded")}`,
      ...Option.toArray(Option.map(maybeCiReport, (ciReport) => `Latest CI report:\n${ciReport}`)),
    ].join("\n\n");

    const runner = yield* AgentRunner.AgentRunner;
    const agentResult = yield* runner.run({
      ...AgentRunner.RUN_DEFAULTS,
      maybeInstructions: Option.some(MIGRATION_INSTRUCTIONS),
      prompt,
      files: [],
      tools: { kind: "none" },
    });

    const plan = yield* decodeMigrationPlan(agentResult.output);

    if (plan.status === "unfixable" || (plan.files.length === 0 && plan.deletions.length === 0)) {
      const reason = `Agent could not automatically migrate consumer on attempt ${nextAttempt}: ${plan.summary}`;
      const report = {
        status: "unfixable",
        attempt: nextAttempt,
        agent: agentResult.agent,
        summary: plan.summary,
        filesChanged: 0,
        deletions: 0,
      };
      return pipe(
        Workflow.outcome("migrated"),
        Workflow.withFields({ escalationReason: Option.some(reason) }),
        Workflow.withFiles([jsonFile(MIGRATION_FILE, report)]),
        Workflow.withNote(reason),
      );
    }

    const commitAnswer = yield* gitHost.repository.commitSource({
      pin: {
        repositoryImmutableId: repoAnswer.resource.immutableId,
        ownerImmutableId: repoAnswer.resource.ownerImmutableId,
      },
      branch: fields.headBranch,
      expectedHead: fields.headCommit,
      title: `chore(deps): migrate ${fields.dependencyName} to ${fields.toVersion} (attempt ${nextAttempt})`,
      files: plan.files.map((file) => ({ path: file.path, bytes: new TextEncoder().encode(file.contents) })),
      deletions: plan.deletions,
    });

    if (commitAnswer.status !== "committed") {
      const reason =
        commitAnswer.status === "conflict"
          ? `Branch ${fields.headBranch} moved away from ${fields.headCommit} before migration commit could land`
          : commitAnswer.status === "refused"
            ? `git-host refused migration commit: ${commitAnswer.reason}`
            : `git-host reported repository missing while committing migration`;
      const report = {
        status: "commitFailed",
        attempt: nextAttempt,
        agent: agentResult.agent,
        summary: reason,
      };
      return pipe(
        Workflow.outcome("migrated"),
        Workflow.withFields({ escalationReason: Option.some(reason) }),
        Workflow.withFiles([jsonFile(MIGRATION_FILE, report)]),
        Workflow.withNote(reason),
      );
    }

    const report = {
      status: "applied",
      attempt: nextAttempt,
      agent: agentResult.agent,
      summary: plan.summary,
      commit: commitAnswer.commit,
      filesChanged: plan.files.map((file) => file.path),
      deletions: plan.deletions.map((deletion) => deletion.path),
    };

    return pipe(
      Workflow.outcome("migrated"),
      Workflow.withFields({
        headCommit: commitAnswer.commit,
        migrationAttempts: nextAttempt,
        escalationReason: Option.none(),
      }),
      Workflow.withFiles([jsonFile(MIGRATION_FILE, report)]),
      Workflow.withNote(`applied migration attempt ${nextAttempt}/${fields.retryBudget} in ${commitAnswer.commit}: ${plan.summary}`),
    );
  },
});
