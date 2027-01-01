# jive-agentic-workflow-dependency-updates

Jive agentic workflow package implementing automated Renovate dependency update handling on `jive-abstract-agentic-workflow@0.15.0`, `jive-resource-provider-git-host@0.6.0`, and `@jive-sh/workflow-platform@8.6.0` (peer `^7.3.0 || ^8.6.0`). CI runs the whole suite on 8.6.0 and on 7.3.0; nothing in the workflow had to change to move from 7.1.0, since no interface it uses changed between those versions.

## Workflow Graph (`workflows/dependency-updates.bpmn`)

1. **Trigger**: `Renovate opens PR` (`task` event on `repository`: `pull_request.opened`, `pull_request.synchronize`), bound via `withDependencyUpdatesEventMapper` / `withEventMapper` using `mapPullRequestEvent` or `makePullRequestEventMapper` (ignores draft PRs, malformed payloads, non-matching events, and non-matching branches/authors; organizations supply custom bot identities via `policy.allowedPrAuthors`).
2. **Evaluate dependency change** (`code`): checks for genuinely suspicious / off / policy-violating signals (unexpected non-dependency files touched in a Renovate PR, blocked/quarantined or pinned packages, package rename or untrusted registry source mismatch, unexpected PR author — default allowed authors: `renovate[bot]`, `renovate`; organizations running a custom bot supply its login via `policy.allowedPrAuthors`, unexpected downgrade, disallowed prerelease, or flagged intake anomalies). Major version bumps are intentionally allowed to flow into CI and `migrateConsumer`.
   - **Violates invariant? -> Yes** -> **Explain and escalate to Alex** -> `escalated`
   - **Violates invariant? -> No** -> **Run CI**
3. **Run CI** (`code` on `machines` compute worker): polls `repositories.checkRuns` on a bounded schedule until newly pushed or in-progress checks settle, increments explicit `ciRuns`, and routes `passed` or `failed`.
   - **Passed? -> Yes** -> **Merge under repository policy** -> **Verify release** -> **Track downstream adoption**, each ending only where it has proof ([Release and adoption](#release-and-adoption))
   - **Passed? -> No** -> **Agent migrates consumer**
4. **Agent migrates consumer** (`agent`, model group `migrating`): when `migrationAttempts < retryBudget`, downloads the repository's tree at the exact `headCommit` CI failed on, runs the consumer migration agent on it, and commits its fixes via `repositories.commitSource`, updating `headCommit` and incrementing `migrationAttempts` ([The consumer's source](#the-consumers-source)).
5. **Check retry budget** (`code`): explicit BPMN step/decision (`Retry budget available?`) reading task fields `migrationAttempts`, `ciRuns`, and `retryBudget` — **no platform `maybeLimit` on lines and no `maybeRetries` on steps**.
   - **Yes** -> loops back to **Run CI**
   - **No** -> **Explain and escalate to Alex** -> `escalated`

## Release and adoption

After the merge, the workflow says only what it can prove. Each check keeps three answers apart: proven, not yet, and
can't be known. It records which one in its task fields, its note and the task's end state, each in plain words on the
workflow's page.

**Until the package registry can show which versions are published, every release of a publishing repository ends
"Release unknown". This is on purpose.** The registry (`packages.get`, `jive-resource-provider-package-registry@0.3.0`)
reports a package's trusted publishers but none of its versions. A validated publisher shows who may publish, not
that the new version is out, so it never counts as a verified release.

**Verify release** ends in one of these ways:

| End of the step | When | Task ends | `releaseCheck` |
| --- | --- | --- | --- |
| `nothingToRelease` | `policy.publishToRegistry` is false: the repository publishes nothing | "Nothing to release" | `nothingToRelease` |
| `unknown` | The package is the one asked for and has a validated publisher in this repository, but nothing proves the version is out | "Release unknown" | `unknown` |
| `verified` | The exact version is proven published. Nothing reaches it yet: the line is there for the proof still to be decided | goes on to **Track downstream adoption** | `proven` |
| `refused` | The registry refused, holds no such package, answered for another package, or has no validated publisher for this repository | "Escalated" | unchanged |

**Track downstream adoption** reads each repository in `downstreamRepos` through `pullRequests.list`. A pull request
counts only when its title names exactly this package, read by the parser intake uses: an update of
`@scope/name-tools` is not an update of `@scope/name`. An open one means not yet. A merged one shows no version on
the consumer's default branch, so it proves nothing, and one closed without a merge is no evidence at all.

| End of the step | When | Task ends | `adoptionCheck` |
| --- | --- | --- | --- |
| `adopted` | Every listed consumer is proven to use the release, or the list is empty. No consumer can be proven yet, so only an empty list ends here | "Adopted" | `proven` |
| `pending` | Some consumers have an open update and none is unknown | back into the same step, after the wait | `pending` |
| `stillPending` | The same, once the wait is over | "Adoption pending" | `pending` |
| `unknown` | No list of consumers was given (a missing list is not an empty one), or a consumer can't be reached or shows no evidence | "Adoption unknown" | `unknown` |
| `refused` | The git host refused the call | "Escalated" | unchanged |

`adoptedDownstreamRepos`, `pendingDownstreamRepos` and `unknownDownstreamRepos` list the consumers in each case.

**The wait.** Consumers still updating are checked again every `adoptionWait.checkEveryHours` (6 by default), for at
most `adoptionWait.giveUpAfterDays` (7 by default) from the first check. An organization sets its own in the event
mapper's config (`makePullRequestEventMapper({ ...DEFAULT_PULL_REQUEST_EVENT_MAPPER_CONFIG, adoptionWait })`).
Between checks, a run that comes too soon fails as `OutsideServiceUnavailable` from "downstream repositories", with
`retryAt` set to when the next check is due. That uses no try, and the task waits in its queue until then. The task
keeps `adoptionFirstCheckedAt` and `adoptionLastCheckedAt`, so the wait's end is counted in task data, with no
platform line limit or step retries.

## Declared Resources & Connector Dependencies

| Resource | Provider | Type | Permissions | Notes |
| --- | --- | --- | --- | --- |
| `repository` | `git-host` | `repository` | `read`, `write-source` | Uses `gitHostClient`: `get`, `checkRuns`, `archiveLink`, `commitSource` and typed events `pull_request.opened`, `pull_request.synchronize` (`jive-resource-provider-git-host@0.6.0`) |
| `pullRequests` | `git-host` | `pullRequest` | `read`, `write-source`, `comment`, `merge` | Uses `gitHostPullRequestClient`: `get`, `files`, `comment`, `merge`, plus `pullRequests.list` (`jive-resource-provider-git-host@0.6.0`) |
| `packageRegistry` | `package-registry` | `package` | `publish` | Uses `packages.get` (`jive-resource-provider-package-registry@0.3.0`) |
| `machines` | `compute` | `worker` | `run` | Dedicated worker pool for `runCi` |
| `migrator1`, `migrator2` | `agentic` | `generative-inference` | `generate` | Bound via `modelGroups.migrating` |

`runCi`'s machine command names no platform version: `machineCommand` installs the one the organization's server runs
(`JIVE_PLATFORM_VERSION`), beside this package's own pinned packages.

## The consumer's source

`migrateConsumer` reads the repository at the pull request's head through the git-host provider, not a checkout:

1. `repositories.archiveLink(headCommit, pin)` issues a short-lived address of the tree at that exact commit, pinned to the
   repository's immutable ids. It works for a private repository (the connector signs it), and it needs no storage volume.
2. The step downloads the tarball on the worker that runs it and keeps its regular files. Symbolic links, `.git` entries and
   any path outside the repository are left out.
3. It writes those files into a new folder of its own (`mkdtemp`) and gives the agent only `reading` tools on it: read,
   search and list, never run. Nothing of the repository runs, so no credential is in reach of its code. The folder is
   removed when the agent ends.
4. The address lets anyone download the tree until it expires, so no failure, note, task file or prompt names it.
5. Every path the agent's answer writes or deletes is checked in code (`findMigrationRefusals`). A migration may change a
   dependency file (`policy.allowedDependencyFiles`, which it may also create) or a file the repository held at that commit.
   It may never change anything under `.github/workflows` or `.git`, or a path outside the repository, whatever the
   repository's text asks. A migration with any such path is refused whole: nothing is committed, `migrationAttempts`
   stays, and the task escalates.
6. The commit goes through `repositories.commitSource` with `expectedHead: headCommit`, so a push to the branch since the
   agent read it is refused (`conflict`) rather than overwritten. A commit whose arguments are over the organization's
   `MAX_FIELDS_BYTES` is never sent.

## Outages and refusals

Every resource call goes through `callsWithOutages` (`src/organization-calls.ts`). A call that got no answer
(`ResourceCallFailed`) fails its run as `OutsideServiceUnavailable`, as does a failed download of a tree. That is no try:
the task goes back to the place it held in its queue, where it can still be withdrawn, and neither `ciRuns` nor
`migrationAttempts` moves, so the retry budget is never spent on an outage.

Only an outage fails a run: a failed run of the migration agent and a task file the organization's store can't give back
are outages too. Anything else that stops a step fails the same way when it is taken again, so it ends the step instead
(`endingUnlessOutage`): the organization's refusal (`ResourceCallRefused`), a connector's answer `{ status: "refused", reason }`,
a pull request or repository that is missing, an answer in a shape the provider doesn't declare, a tree that can't be read,
a merge asked for with unresolved violations or without a passing CI run. Each ends as `refused`, with its reason in
`escalationReason`, and every step that calls a resource has a `refused` line to **Explain and escalate to Alex**. When
the escalation itself can't be posted, the task ends `escalated` with a note saying the explanation was never posted and
why. No step sets platform retries.

An agent answer that isn't a migration plan counts as one migration attempt that committed nothing, as a commit CI then
fails does, so the explicit retry budget ends a run of them.

## Answers lost to an outage

A call can land even though its answer never came back, so the steps that change something check before counting it lost:

- **A migration commit.** After an outage on `repositories.commitSource`, or a `conflict` answer, the step reads the pull
  request's head. A head whose whole tree is the tree this run read with exactly this commit's changes is this commit: the
  step goes on as committed and counts the attempt once. A head still at the tested commit after an outage means nothing
  landed (the outage stands, no try). Any other head escalates. The git host's answers give no commit's parent or message,
  so the tree is what is compared, and only within the run that knows what it meant to write.
- **A merge.** The pull request already merged at the head CI tested counts as merged, both before merging and after an
  outage on `pullRequests.merge`. Merged at another head, it escalates as a conflict.
- **Known: a duplicate escalation comment.** An outage on `pullRequests.comment` whose comment did post is sent again, so
  the pull request can show the explanation twice. A comment the git host posts once per key
  (`jive-resource-provider-git-host`, branch `verify/comment-sources`) fixes it.

## Commands

```bash
bun install
bun run compile
bun run jive:cicd:build
bun run jive:cicd:audit
```
