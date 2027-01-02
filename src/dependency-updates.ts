import type { ModelGroups, ResourceDeclaration } from "@jive-sh/workflow-platform";
import { dependencyUpdateTask } from "./task";

/** The workflow's name, as its diagram exports it: the workflow whose tasks `evaluateDependencyChange` reads. */
export const DEPENDENCY_UPDATES_WORKFLOW = "dependencyUpdates";

const inference = { provider: "agentic", type: "generative-inference", permissions: ["generate"] } as const satisfies ResourceDeclaration;

/**
 * Resources declared by the dependency updates workflow. An organization binds each to its installed connectors:
 * - `repository`: git-host repository (read source/checks, commit consumer migrations)
 * - `pullRequests`: git-host pull requests (read PR metadata, post escalation comments, merge under policy)
 * - `packageRegistry`: package registry entry for release verification
 * - `machines`: compute worker pool for running CI steps
 * - `migrator1` / `migrator2`: generative inference subscriptions for the consumer migration agent
 */
export const resources = {
  repository: { provider: "git-host", type: "repository", permissions: ["read", "write-source"] },
  pullRequests: { provider: "git-host", type: "pullRequest", permissions: ["read", "write-source", "comment", "merge"] },
  packageRegistry: { provider: "package-registry", type: "package", permissions: ["publish"] },
  machines: { provider: "compute", type: "worker", permissions: ["run"] },
  migrator1: inference,
  migrator2: inference,
} as const satisfies Readonly<Record<string, ResourceDeclaration>>;

export const modelGroups = {
  migrating: {
    kind: "agent",
    title: "Consumer migration agent",
    choices: [
      { resource: "migrator1", model: "claude-opus-5-5" },
      { resource: "migrator2", model: "gpt-6.2-sol" },
    ],
  },
} as const satisfies ModelGroups<typeof resources>;

/**
 * Workflow settings; the BPMN flow lives in `workflows/dependency-updates.bpmn`.
 * Terminal end states, each shown in words on the workflow's page ("Release unknown"):
 * - `adopted`: merged, the release proven published, and every listed consumer proven to use it (or none listed).
 * - `nothingToRelease`: merged; the repository publishes no package, so there is no release or adoption to check.
 * - `releaseUnknown`: merged, but nothing proves the release is published. Until the package registry reports versions,
 *   every release of a publishing repository ends here, on purpose.
 * - `adoptionPending`: the release is proven, but consumers still had open update pull requests when the wait ended.
 * - `adoptionUnknown`: the release is proven, but whether consumers took it can't be known.
 * - `escalated`: PR violated an invariant, exhausted its explicit task retry budget, or a step was refused, and was explained to Alex.
 * - `anotherTasksRepair`: the head that started the task is a repair commit another task of this workflow made on the pull
 *   request, which that task checks; this one ends with no check and no comment.
 */
export const dependencyUpdates = {
  task: dependencyUpdateTask,
  endStates: ["adopted", "nothingToRelease", "releaseUnknown", "adoptionPending", "adoptionUnknown", "escalated", "anotherTasksRepair"],
  budgets: { agents: 1, cpu: 1 },
  resources,
  modelGroups,
} as const;
