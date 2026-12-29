import type { ModelGroups, ResourceDeclaration } from "@jive-sh/workflow-platform";
import { dependencyUpdateTask } from "./task";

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
 * Terminal end states:
 * - `adopted`: PR passed invariants and CI, merged under policy, release verified, and downstream adoption tracked.
 * - `escalated`: PR violated an invariant or exhausted its explicit task retry budget and was explained to Alex.
 */
export const dependencyUpdates = {
  task: dependencyUpdateTask,
  endStates: ["adopted", "escalated"],
  budgets: { agents: 1, cpu: 1 },
  resources,
  modelGroups,
} as const;
