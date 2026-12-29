import { Workflow } from "@jive-sh/workflow-platform";
import { Option, pipe } from "effect";
import { evaluateRetryBudget } from "../retry-budget";
import { step } from "./shared";

/**
 * Step 4 — Check retry budget: explicit BPMN decision step reading the task's `migrationAttempts`, `ciRuns`, and
 * `retryBudget` fields directly (never platform `maybeLimit` or `maybeRetries`). Routes to `available` ("Yes" -> Run CI)
 * or `exhausted` ("No" -> Explain and escalate to Alex).
 */
export const checkRetryBudget = step.code({
  ...Workflow.STEP_DEFAULTS,
  maybeActivity: Option.some({
    ...Workflow.ACTIVITY_DEFAULTS,
    title: "Check retry budget",
    description: "Evaluate explicit task fields (migrationAttempts, ciRuns, retryBudget) to decide whether another CI retry is allowed.",
    maybeQuestion: Option.some("Retry budget available?"),
  }),
  endStates: ["available", "exhausted"],
  run: function* ({ fields }) {
    const evaluation = evaluateRetryBudget(fields);
    if (evaluation.decision === "available") {
      return pipe(Workflow.outcome("available"), Workflow.withNote(evaluation.reason));
    }

    const maybeEscalationReason = Option.orElse(fields.escalationReason, () => Option.some(evaluation.reason));
    return pipe(Workflow.outcome("exhausted"), Workflow.withFields({ escalationReason: maybeEscalationReason }), Workflow.withNote(evaluation.reason));
  },
});
