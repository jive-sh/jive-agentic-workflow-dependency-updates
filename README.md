# jive-agentic-workflow-dependency-updates

Jive agentic workflow package implementing automated Renovate dependency update handling on `jive-abstract-agentic-workflow@0.15.0`, `jive-resource-provider-git-host@0.6.0`, and `@jive-sh/workflow-platform@6.1.0`.

## Workflow Graph (`workflows/dependency-updates.bpmn`)

1. **Trigger**: `Renovate opens PR` (`task` event on `repository`: `pull_request.opened`, `pull_request.synchronize`), bound via `withDependencyUpdatesEventMapper` / `withEventMapper` using `mapPullRequestEvent` or `makePullRequestEventMapper` (ignores draft PRs, malformed payloads, non-matching events, and non-matching branches/authors; organizations supply custom bot identities via `policy.allowedPrAuthors`).
2. **Evaluate dependency change** (`code`): checks for genuinely suspicious / off / policy-violating signals (unexpected non-dependency files touched in a Renovate PR, blocked/quarantined or pinned packages, package rename or untrusted registry source mismatch, unexpected PR author — default allowed authors: `renovate[bot]`, `renovate`; organizations running a custom bot supply its login via `policy.allowedPrAuthors`, unexpected downgrade, disallowed prerelease, or flagged intake anomalies). Major version bumps are intentionally allowed to flow into CI and `migrateConsumer`.
   - **Violates invariant? -> Yes** -> **Explain and escalate to Alex** -> `escalated`
   - **Violates invariant? -> No** -> **Run CI**
3. **Run CI** (`code` on `machines` compute worker): polls `repositories.checkRuns` on a bounded schedule until newly pushed or in-progress checks settle, increments explicit `ciRuns`, and routes `passed` or `failed`.
   - **Passed? -> Yes** -> **Merge under repository policy** -> **Verify release** -> **Track downstream adoption** -> `adopted`
   - **Passed? -> No** -> **Agent migrates consumer**
4. **Agent migrates consumer** (`agent`, model group `migrating`): when `migrationAttempts < retryBudget`, runs the consumer migration agent and commits fixes via `repositories.commitSource`, updating `headCommit` and incrementing `migrationAttempts`.
5. **Check retry budget** (`code`): explicit BPMN step/decision (`Retry budget available?`) reading task fields `migrationAttempts`, `ciRuns`, and `retryBudget` — **no platform `maybeLimit` on lines and no `maybeRetries` on steps**.
   - **Yes** -> loops back to **Run CI**
   - **No** -> **Explain and escalate to Alex** -> `escalated`

## Declared Resources & Connector Dependencies

| Resource | Provider | Type | Permissions | Notes |
| --- | --- | --- | --- | --- |
| `repository` | `git-host` | `repository` | `read`, `write-source` | Uses `gitHostClient`: `get`, `checkRuns`, `commitSource` and typed events `pull_request.opened`, `pull_request.synchronize` (`jive-resource-provider-git-host@0.6.0`) |
| `pullRequests` | `git-host` | `pullRequest` | `read`, `write-source`, `comment`, `merge` | Uses `gitHostPullRequestClient`: `get`, `files`, `comment`, `merge`, plus `pullRequests.list` (`jive-resource-provider-git-host@0.6.0`) |
| `packageRegistry` | `package-registry` | `package` | `publish` | Uses `packages.get` (`jive-resource-provider-package-registry@0.3.0`) |
| `machines` | `compute` | `worker` | `run` | Dedicated worker pool for `runCi` |
| `migrator1`, `migrator2` | `agentic` | `generative-inference` | `generate` | Bound via `modelGroups.migrating` |

## Commands

```bash
bun install
bun run compile
bun run jive:cicd:build
bun run jive:cicd:audit
```
