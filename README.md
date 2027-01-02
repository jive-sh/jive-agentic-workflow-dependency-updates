# jive-agentic-workflow-dependency-updates

Jive agentic workflow package implementing automated Renovate dependency update handling on `jive-abstract-agentic-workflow@0.15.0`, `jive-resource-provider-git-host@0.6.0`, and `@jive-sh/workflow-platform@8.6.0` (peer `^7.3.0 || ^8.6.0`). CI runs the whole suite on 8.6.0 and on 7.3.0; nothing in the workflow had to change to move from 7.1.0, since no interface it uses changed between those versions.

## Workflow Graph (`workflows/dependency-updates.bpmn`)

1. **Trigger**: `Renovate opens PR` (`task` event on `repository`: `pull_request.opened`, `pull_request.synchronize`), bound via `withDependencyUpdatesEventMapper` / `withEventMapper` using `mapPullRequestEvent` or `makePullRequestEventMapper` (ignores draft PRs, malformed payloads, non-matching events, and non-matching branches/authors; organizations supply custom bot identities via `policy.allowedPrAuthors`).
2. **Evaluate dependency change** (`code`): reads what the pull request really changes in its dependency files, then checks every changed package and the pull request itself ([What an update changes](#what-an-update-changes)). The title decides nothing. Major version bumps are intentionally allowed to flow into CI and `migrateConsumer`.
   - **Violates invariant? -> Yes** -> **Explain and escalate to Alex** -> `escalated`
   - **Violates invariant? -> No** -> **Run CI**
   - **Violates invariant? -> Another task's repair commit** -> `anotherTasksRepair`, with no check and no comment ([After a repair](#after-a-repair))
3. **Run CI** (`code` on `machines` compute worker): polls `repositories.checkRuns` on a bounded schedule until newly pushed or in-progress checks settle, increments explicit `ciRuns`, and routes `passed`, `failed` or `untested` ([What counts as tested](#what-counts-as-tested)).
   - **Passed? -> Yes** -> **Merge under repository policy** -> **Verify release** -> **Track downstream adoption**, each ending only where it has proof ([Release and adoption](#release-and-adoption))
   - **Passed? -> No** -> **Agent migrates consumer**
   - **Passed? -> Nothing proved it works** -> **Explain and escalate to Alex** -> `escalated`
4. **Agent migrates consumer** (`agent`, model group `migrating`): when `migrationAttempts < retryBudget`, downloads the repository's tree at the exact `headCommit` CI failed on, runs the consumer migration agent on it, and commits its fixes via `repositories.commitSource`, updating `headCommit` and incrementing `migrationAttempts` ([The consumer's source](#the-consumers-source)).
5. **Check retry budget** (`code`): explicit BPMN step/decision (`Retry budget available?`) reading task fields `migrationAttempts`, `ciRuns`, and `retryBudget` — **no platform `maybeLimit` on lines and no `maybeRetries` on steps**.
   - **Yes** -> loops back to **Evaluate dependency change**, which checks the whole pull request again before CI runs again ([After a repair](#after-a-repair))
   - **No** -> **Explain and escalate to Alex** -> `escalated`

## What an update changes

The workflow merges updates by itself, so **Evaluate dependency change** reads what an update really changes from its
files. The pull request's title is only a label. When the title disagrees with the files, the files win, and the
disagreement is an anomaly that escalates.

**Which files.** The step reads every `package.json` and `bun.lock` the pull request changes. Any other dependency file
it changes (`policy.allowedDependencyFiles`: `package-lock.json`, `yarn.lock`, `pnpm-lock.yaml`, the binary `bun.lockb`,
`Cargo.lock`, `go.sum`, a `Dockerfile` and the rest) can't be read, so the update escalates and says which file. A file
that is no dependency file escalates as before.

**Head and base.** The files at the head are downloaded through `repositories.archiveLink` at the exact commit the
pull request lists. Only those files are kept. An archive over 256 MiB is not read, and neither is a file over 16 MiB; either escalates. The git-host contract
(`jive-resource-provider-git-host@0.6.0`) gives no merge-base commit. So the files at the base are rebuilt from the head:
the step undoes the pull request's own diff of each file (`pullRequests.files` gives it). GitHub measures that diff from
the merge base, so a change that landed on the base branch after the pull request was opened never counts as the pull
request's. If a diff doesn't fit the head's file line for line, the update escalates. It also escalates when the git host
gives no diff for a file that changed, which happens to a binary file or one too large to show.

**What counts as a change.** Every package the pull request adds, removes or changes, in either kind of file:

- In `package.json`: each entry of `dependencies`, `devDependencies`, `optionalDependencies`, `peerDependencies`,
  `overrides` and `resolutions`, and `packageManager`. A change to any other field, such as `scripts`, escalates.
  `engines` may change.
- In `bun.lock`: each entry of `packages`, whether a direct dependency or only something one depends on. A change
  outside `packages` and `workspaces` (`trustedDependencies`, `patchedDependencies`, `overrides`, `lockfileVersion`)
  escalates. Versions 1 and 2 of the format are read; any other escalates.

Each change records the package's name, its version or reference before and after, and where it comes from.

| A reference like | Comes from | Outcome |
| --- | --- | --- |
| `^4.2.0`, `4.2.0`, `latest` | the registry the install uses; `bun.lock` names which | Checked by the rules below |
| `npm:other@^1` (an alias) | the package `other` | A name that differs from before is a rename, which escalates |
| `github:owner/repo`, `git+https://…`, `owner/repo` | git | Escalates: not a registry |
| `https://…/package.tgz` | a tarball's address | Escalates: not a registry |
| `file:../x`, `link:../x`, `./x` | a path on the disk | Escalates: not a registry |
| `workspace:*` | another package of the repository | Allowed |
| `catalog:` and any other | unknown | Escalates: the workflow can't read it |

In `bun.lock`, a package from the default npm registry has an empty registry, which means `https://registry.npmjs.org`.
A package from any other registry names the address it downloads from. That address must be under one of
`policy.allowedRegistries`.

**The rules**, run over every changed package, direct or only in the lockfile:

- A package in `policy.blockedPackages` or `policy.pinnedPackages` escalates wherever it is, a grouped update and a
  lockfile included.
- A direct dependency added or removed escalates, since an update only changes versions. A new package in the
  lockfile is normal and is not a violation by itself, but every other rule applies to it.
- A package whose name changes at the same place (an alias that points elsewhere) is a rename and escalates.
- It must come from an allowed registry, as the table says.
- A lower version than before escalates (a downgrade), and so does a prerelease unless `policy.allowPrerelease` is set.
- The same version with a different integrity hash in `bun.lock` escalates: it downloads something else. So does the same
  version and hash with other dependencies or commands recorded for it.

The pull request's labels, its author and its non-dependency files are checked as before. `evaluation.json` lists
every change (up to 1,000) and every violation. The task's fields keep up to 50 violations and 200 changed files.

## After a repair

When CI fails, the migration agent may commit a fix to the pull request, and that fix may change dependency files too.
So the pull request is checked twice more, by the same rules as above:

1. **Before the commit is made.** `migrateConsumer` reads the pull request's files and checks the whole pull request as
   the fix would leave it, from its base to the result. A fix that breaks a rule is never committed, so a package the
   rules refuse never reaches the branch or its CI. The task escalates with the reasons, and `migration.json` lists them.
2. **After the commit lands.** **Check retry budget** sends the task back to **Evaluate dependency change**, not straight to
   **Run CI**. It reads the pull request again at its head and checks every package change of the whole pull request.

The rules don't bend for a fix. A direct dependency added or removed, a change to `scripts` or to any other field of
`package.json`, a blocked package or another registry all escalate, whatever the reason: a person decides.

**What counts as the workflow's own.** The only files that may change besides dependency files are the ones the task's
own commits wrote. The task records each commit it made (`repairCommits`, with the head it was made on) and the SHA-256
of what it wrote at each path (`repairedSourceFiles`, or that it deleted the path). A path passes only while the head
holds exactly those bytes. After a repair, the task goes on only from its own last commit: any other head escalates,
because someone else pushed. So a push on top of a repair, or one that landed in between, never passes as the workflow's
own. A commit whose answer was lost counts as the task's own only when the head's whole tree is exactly the tree it read
plus its changes (see [Answers lost to an outage](#answers-lost-to-an-outage)). The record stays under 32 KiB. A fix that
would go past it is never committed.

**The git host is slow to show a commit.** Just after a commit, the host may still show the head before it. The check
then waits: it fails as `OutsideServiceUnavailable` from "git-host" and looks again every 15 seconds. That uses no try.
After 10 minutes, the head counts as moved, and the task escalates.

**The commit's own event.** The fix's commit makes the git host send `pull_request.synchronize`, and the platform starts
a task for every such event. That task first looks for the pull request's tasks where a repairing task can be: in front
of and in **Agent migrates consumer**, **Check retry budget**, **Evaluate dependency change** and **Run CI**. It searches
each place on its own (`Tasks.find` by repository, pull request number and place), so it reads only the few tasks there,
never every task the workflow had. It searches them in the order a task travels, so a task that moves on between two
searches is still found at the next place. If another task's `repairCommits` holds its head, it ends
`anotherTasksRepair` at once, with no check and no comment: the task that made the commit checks it, runs CI on it and
merges it. The event can come before the repairing task has recorded its commit. So while another task of the pull
request is in **Agent migrates consumer**, or waits in front of it after an outage, the new task waits: it fails as
`OutsideServiceUnavailable` and looks again every 60 seconds, since the agent can take many minutes. An event that comes
after the repairing task has left those places gets a full check, as any push does.

**Pushes by anyone else.** A push by a person or by Renovate starts a task that no other task made, so it gets the full
check. It doesn't allow the files of another task's fix: only a task's own commits count as its own. The older task
never merges a head it didn't check: it merges only at the head its CI run tested, and escalates otherwise, as before.

## What counts as tested

**Run CI** merges only what a check proved:

- `passed`: every check has finished, none failed, at least one **succeeded**, and every check in
  `policy.requiredChecks` succeeded.
- `failed`: a check failed, or checks were still running when the wait ended. The migration agent takes it.
- `untested`: nothing failed, but nothing proved the update works. Every check was skipped or neutral, a required check
  was skipped, neutral or never reported, or no check ran at all. A migration can't fix that, so the task goes to
  **Explain and escalate to Alex**, not to the migration agent.

Skipped and neutral checks are listed in `ci-report.json` (`notProving`), and they never count as passing.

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
| `repository` | `git-host` | `repository` | `read`, `write-source` | Uses `gitHostClient`: `get`, `checkRuns`, `archiveLink` (the consumer's tree for the migration agent, and the dependency files for **Evaluate dependency change**), `commitSource` and typed events `pull_request.opened`, `pull_request.synchronize` (`jive-resource-provider-git-host@0.6.0`) |
| `pullRequests` | `git-host` | `pullRequest` | `read`, `write-source`, `comment`, `merge` | Uses `gitHostPullRequestClient`: `get`, `files` (also before each migration commit), `comment`, `merge`, plus `pullRequests.list` (`jive-resource-provider-git-host@0.6.0`) |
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
  step goes on as committed, records it as the task's own, and counts the attempt once. When an earlier run's commit landed
  and its answer was lost with the run, the next run finds that head the same way. A head still at the tested commit after an outage means nothing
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
