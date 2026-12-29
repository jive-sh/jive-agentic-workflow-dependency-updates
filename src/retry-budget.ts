import type { DependencyUpdateFields } from "./task";

export type RetryBudgetDecision = "available" | "exhausted";

export interface RetryBudgetEvaluation {
  readonly decision: RetryBudgetDecision;
  readonly retriesUsed: number;
  readonly remainingRetries: number;
  readonly reason: string;
}

/**
 * Pure task-data retry-budget evaluation backing the BPMN `Check retry budget` step and `Retry budget available?`
 * decision. Uses only explicit task fields (`migrationAttempts`, `ciRuns`, `retryBudget`) — never platform `maybeLimit`
 * or `maybeRetries`.
 *
 * Semantics:
 * - Initial `runCi` sets `ciRuns = 1` (`retriesUsed = 0`).
 * - Each `migrateConsumer` attempt that applies a fix increments `migrationAttempts`.
 * - A CI retry is available iff `retriesUsed < retryBudget` AND `migrationAttempts > retriesUsed` (confirming a fresh
 *   migration attempt exists to test) AND `migrationAttempts <= retryBudget`.
 */
export const evaluateRetryBudget = (input: Pick<DependencyUpdateFields, "migrationAttempts" | "ciRuns" | "retryBudget">): RetryBudgetEvaluation => {
  const retriesUsed = Math.max(0, input.ciRuns - 1);
  const remainingRetries = Math.max(0, input.retryBudget - retriesUsed);

  if (input.retryBudget === 0) {
    return {
      decision: "exhausted",
      retriesUsed,
      remainingRetries: 0,
      reason: "retryBudget is 0; automated CI retries are disabled for this task",
    };
  }

  if (retriesUsed >= input.retryBudget) {
    return {
      decision: "exhausted",
      retriesUsed,
      remainingRetries: 0,
      reason: `retry budget exhausted: ${retriesUsed}/${input.retryBudget} CI retries used across ${input.migrationAttempts} migration attempt(s)`,
    };
  }

  if (input.migrationAttempts <= retriesUsed) {
    return {
      decision: "exhausted",
      retriesUsed,
      remainingRetries,
      reason: `no new migration changes applied (${input.migrationAttempts} migration attempt(s) for ${retriesUsed} CI retries used); escalating`,
    };
  }

  if (input.migrationAttempts > input.retryBudget) {
    return {
      decision: "exhausted",
      retriesUsed,
      remainingRetries: 0,
      reason: `migration attempts (${input.migrationAttempts}) exceeded retryBudget (${input.retryBudget})`,
    };
  }

  return {
    decision: "available",
    retriesUsed,
    remainingRetries,
    reason: `retry budget available: running CI retry ${retriesUsed + 1}/${input.retryBudget} for migration attempt ${input.migrationAttempts}`,
  };
};
