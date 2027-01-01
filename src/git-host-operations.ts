import type { Resources } from "@jive-sh/workflow-platform";
import { Data, Effect, Option, Record, Schema } from "effect";
import { gitHost, gitHostClient, gitHostPullRequestClient, type CheckRun, type PullRequestFile } from "jive-resource-provider-git-host";
import { callsWithOutages } from "./organization-calls";

export type { CheckRun, PullRequestFile };

/** Declared resource names used by steps in this workflow. */
export const REPOSITORY_RESOURCE = "repository";
export const PULL_REQUESTS_RESOURCE = "pullRequests";

export class GitHostOperationError extends Data.TaggedError("GitHostOperationError")<{
  readonly resource: string;
  readonly operation: string;
  readonly detail: string;
}> {}

const Refused = Schema.Struct({ status: Schema.Literal("refused"), reason: Schema.String });
const Missing = Schema.Struct({ status: Schema.Literal("missing") });

const PullRequestSummary = Schema.Struct({
  id: Schema.String,
  organization: Schema.String,
  repository: Schema.String,
  number: Schema.Number,
  title: Schema.String,
  maybeBody: Schema.OptionFromNullOr(Schema.String),
  state: Schema.Literals(["open", "closed", "merged"]),
  draft: Schema.Boolean,
  head: Schema.String,
  headCommit: Schema.String,
  base: Schema.String,
  maybeAuthor: Schema.OptionFromNullOr(Schema.String),
  labels: Schema.Array(Schema.String),
  url: Schema.String,
}).pipe(Schema.encodeKeys({ maybeBody: "body", maybeAuthor: "author" }));
export type PullRequestSummary = typeof PullRequestSummary.Type;

const ListPullRequestsAnswer = Schema.Union([
  Schema.Struct({ status: Schema.Literal("found"), resources: Schema.Array(PullRequestSummary) }),
  Missing,
  Refused,
]);
export type ListPullRequestsAnswer = typeof ListPullRequestsAnswer.Type;

/**
 * Typed git-host operations built directly on `gitHostClient` and `gitHostPullRequestClient` from
 * `jive-resource-provider-git-host@0.6.0`. Every call goes through `callsWithOutages`, so one that got no answer fails as
 * `OutsideServiceUnavailable` and one the organization refused fails as `ResourceCallRefused`.
 */
export const makeGitHostOperations = (resources: Resources.IResources) => {
  const calls = callsWithOutages(resources);
  const repository = gitHostClient(calls, REPOSITORY_RESOURCE);
  const pullRequest = gitHostPullRequestClient(calls, PULL_REQUESTS_RESOURCE);
  const pullRequestModule = gitHost.resourceTypes.pullRequest.module;

  return {
    /** Bound repository client (`get`, `defaultBranchHead`, `archiveLink`, `checkRuns`, `commitSource`). */
    repository,
    /** Bound pull request client (`get`, `files`, `comment`, `merge`). */
    pullRequest,
    /** Lists open PRs for a downstream repository via `pullRequests.list`. */
    listPullRequests: (input: { readonly organization: string; readonly repository: string; readonly maybeHead: Option.Option<string> }) =>
      Effect.flatMap(
        Effect.gen(() =>
          calls.call({
            resource: PULL_REQUESTS_RESOURCE,
            module: pullRequestModule,
            function: "list",
            args: {
              organization: input.organization,
              repository: input.repository,
              ...Record.getSomes({ head: input.maybeHead }),
            },
          }),
        ),
        (raw) =>
          Schema.decodeUnknownEffect(ListPullRequestsAnswer)(raw).pipe(
            Effect.mapError(
              (cause) =>
                new GitHostOperationError({
                  resource: PULL_REQUESTS_RESOURCE,
                  operation: `${pullRequestModule}.list`,
                  detail: `invalid connector answer: ${cause.message}`,
                }),
            ),
          ),
      ),
  };
};

/** The git-host operations a step makes through `makeGitHostOperations`. */
export type GitHostOperations = ReturnType<typeof makeGitHostOperations>;
