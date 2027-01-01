import { OutsideServiceUnavailable, type Resources, Workflow } from "@jive-sh/workflow-platform";
import { Data, Effect, Option, pipe, Predicate, Result } from "effect";
import type { ResourceCalls } from "jive-resource-provider-git-host";

/** The service an outage of the organization's server, or of a connector behind it, names (`OutsideServiceUnavailable.service`). */
export const ORGANIZATION_SERVICE = "organization";

/**
 * A call the organization or a connector refused for what it asks: the organization's refusal (`ResourceCallRefused`) or a
 * connector's answer `{ status: "refused", reason }`. The same call is refused again, so no step sends it again: the step
 * ends as `refused`, and the workflow takes the task to `explainAndEscalate` (`endingUnlessOutage`).
 */
export class CallRefused extends Data.TaggedError("CallRefused")<{ readonly call: string; readonly reason: string }> {
  override get message() {
    return `${this.call} was refused: ${this.reason}`;
  }
}

/** What a step's resource call fails with through `callsWithOutages`: an outage, which is no try, or a refusal. */
export type OrganizationCallFailure = OutsideServiceUnavailable | CallRefused;

/**
 * The organization's resource calls as every step of this workflow makes them. A call that got no answer
 * (`ResourceCallFailed`: the organization, or the connector behind it, could not be reached or failed) fails as
 * `OutsideServiceUnavailable`: its run is no try, and its task goes back to the place it held in its queue, where it waits
 * and can still be withdrawn. The steps set no `retries`, and the explicit retry budget (`checkRetryBudget`) counts only
 * migrations and CI runs that finished, so an outage never spends it. A refused call (`ResourceCallRefused`) fails as
 * `CallRefused`, which `endingUnlessOutage` turns into the step's `refused` end.
 */
export const callsWithOutages = (resources: Resources.IResources): ResourceCalls<OrganizationCallFailure> => ({
  *call(input) {
    return yield* pipe(
      Effect.gen(() => resources.call(input)),
      Effect.catchTag("ResourceCallFailed", (failed) =>
        Effect.fail(new OutsideServiceUnavailable({ service: ORGANIZATION_SERVICE, reason: failed.message, retryAt: Option.none() })),
      ),
      Effect.catchTag("ResourceCallRefused", (refused) => Effect.fail(new CallRefused({ call: refused.call, reason: refused.refusal.message }))),
    );
  },
});

/** A step's end when it can't go on for a reason that won't change by itself: `refused`, with why in `escalationReason`. */
export const refusedOutcome = (reason: string) =>
  pipe(Workflow.outcome("refused"), Workflow.withFields({ escalationReason: Option.some(reason) }), Workflow.withNote(reason));

/** Whether a run failed for an outage: `OutsideServiceUnavailable`, matched by its tag, since an agent runner may bring its own copy of the class. */
const isOutage = (error: unknown) => Predicate.isTagged(error, "OutsideServiceUnavailable");

/**
 * A step's run in which only an outage fails the run, as `pipe(run, endingUnlessOutage(stopped))`. Anything else a run can
 * fail with (a refused call, a missing pull request or repository, a tree that can't be read, an answer the git host got
 * wrong, a merge asked for without a passing CI run) fails the same way when it is taken again, and the steps set no
 * `retries`, so it would be taken again without end: it ends the step as `stopped` says, with the failure's message.
 */
export const endingUnlessOutage =
  <B>(stopped: (reason: string) => B) =>
  <A, E, R>(run: Effect.Effect<A, E, R>) =>
    Effect.gen(function* () {
      const result = yield* Effect.result(run);
      if (Result.isSuccess(result)) return result.success;
      if (isOutage(result.failure)) return yield* Effect.fail(result.failure);
      return stopped(result.failure instanceof Error ? result.failure.message : String(result.failure));
    });
