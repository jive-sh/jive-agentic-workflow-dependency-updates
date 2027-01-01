import { describe, expect, test } from "bun:test";
import {
  type DeliverResourceEventResult,
  encodedTaskFields,
  eventMapperOf,
  matchingResourceStartEvents,
  problemsOf,
  type ResourceEventEnvelope,
  withEventMapper,
  type Workflow,
} from "@jive-sh/workflow-platform";
import { Array as Arr, Option, Result, Schema } from "effect";
import { gitHost, type PullRequestEventPayload } from "jive-resource-provider-git-host";
import * as packageWorkflows from "./generated/workflows";
import {
  DEFAULT_ALLOWED_PR_AUTHORS,
  DEFAULT_PULL_REQUEST_EVENT_MAPPER_CONFIG,
  DEFAULT_REPOSITORY_POLICY,
  DEPENDENCY_UPDATES_EVENT_TYPES,
  DEPENDENCY_UPDATES_PROVIDER,
  DEPENDENCY_UPDATES_RESOURCE_TYPE,
  DEPENDENCY_UPDATES_START_EVENT_ID,
  dependencyUpdateTask,
  evaluateInvariants,
  makePullRequestEventMapper,
  mapPullRequestEvent,
  parsePullRequestDependencyMetadata,
  withDependencyUpdatesEventMapper,
} from "./index";

const decodeTaskFields = Schema.decodeUnknownSync(dependencyUpdateTask.fields);

const makePullRequestPayload = (overrides: Readonly<Record<string, unknown>> = {}): Readonly<Record<string, unknown>> => {
  const base: PullRequestEventPayload = {
    repository: "acme/consumer-app",
    prNumber: 42,
    title: "chore(deps): update dependency effect to v4.2.0",
    author: "renovate[bot]",
    baseBranch: "main",
    headBranch: "renovate/effect-4.x",
    headSha: "1111111111111111111111111111111111111111",
    url: "https://github.com/acme/consumer-app/pull/42",
    labels: ["dependencies"],
    draft: false,
  };
  return { ...base, ...overrides };
};

const makeEnvelope = (overrides: {
  readonly provider: string;
  readonly resourceType: string;
  readonly instance: string;
  readonly eventType: string;
  readonly eventId: string;
  readonly occurredAt: number;
  readonly payload: Readonly<Record<string, unknown>>;
}): ResourceEventEnvelope => overrides;

const defaultEnvelope = (
  payloadOverrides: Readonly<Record<string, unknown>> = {},
  envelopeOverrides: Readonly<{
    readonly provider: string;
    readonly resourceType: string;
    readonly eventType: string;
    readonly eventId: string;
  }> = {
    provider: DEPENDENCY_UPDATES_PROVIDER,
    resourceType: DEPENDENCY_UPDATES_RESOURCE_TYPE,
    eventType: "pull_request.opened",
    eventId: "delivery-001",
  },
): ResourceEventEnvelope =>
  makeEnvelope({
    provider: envelopeOverrides.provider,
    resourceType: envelopeOverrides.resourceType,
    instance: "acme/consumer-app",
    eventType: envelopeOverrides.eventType,
    eventId: envelopeOverrides.eventId,
    occurredAt: 1_767_120_000_000,
    payload: makePullRequestPayload(payloadOverrides),
  });

/**
 * In-memory harness mirroring `@jive-sh/workflow-platform`'s `workflowFunctions.deliverResourceEvent` contract:
 * validates start event matching, runs `eventMapperOf`, encodes via `encodedTaskFields`, and deduplicates by
 * `(workflow, event, eventId)`.
 */
const makeResourceEventDeliveryHarness = (workflow: Pick<Workflow.WorkflowDefinition, "name" | "graph" | "task" | "eventMappers">) => {
  const receipts = new Map<string, string>();
  const createdTasks: Array<{ readonly taskId: string; readonly eventId: string; readonly encodedFields: object }> = [];

  const deliver = (input: { readonly event: string; readonly resourceEvent: ResourceEventEnvelope }): DeliverResourceEventResult => {
    const matches = matchingResourceStartEvents([{ name: workflow.name, graph: workflow.graph }], {
      provider: input.resourceEvent.provider,
      resourceType: input.resourceEvent.resourceType,
      eventType: input.resourceEvent.eventType,
    });
    const maybeMatched = Arr.findFirst(matches, (match) => match.event === input.event);
    if (Option.isNone(maybeMatched)) {
      return {
        status: "refused",
        reason: `event ${input.event} of ${workflow.name} does not accept ${input.resourceEvent.provider}.${input.resourceEvent.resourceType}:${input.resourceEvent.eventType}`,
      };
    }

    const maybeMapper = eventMapperOf(workflow, input.event);
    const maybeRawFields = Option.match(maybeMapper, {
      onNone: () => Option.some(input.resourceEvent.payload),
      onSome: (mapper) => mapper(input.resourceEvent),
    });
    if (Option.isNone(maybeRawFields)) {
      return { status: "ignored" };
    }

    const encoded = encodedTaskFields({ workflow, fields: maybeRawFields.value });
    if (Result.isFailure(encoded)) {
      return { status: "refused", reason: encoded.failure };
    }

    const receiptKey = `${workflow.name}:${input.event}:${input.resourceEvent.eventId}`;
    const maybeExisting = Option.fromUndefinedOr(receipts.get(receiptKey));
    if (Option.isSome(maybeExisting)) {
      return { status: "duplicate", taskId: maybeExisting.value };
    }

    const taskId = `task-${createdTasks.length + 1}`;
    receipts.set(receiptKey, taskId);
    createdTasks.push({ taskId, eventId: input.resourceEvent.eventId, encodedFields: encoded.success });
    return { status: "started", taskId };
  };

  return { deliver, createdTasks };
};

describe("withEventMapper and matchingResourceStartEvents integration", () => {
  test("matches git-host.repository pull_request.opened and pull_request.synchronize on dependencyUpdates", () => {
    const bound = withDependencyUpdatesEventMapper(packageWorkflows.dependencyUpdates);
    expect(problemsOf(bound.graph)).toEqual([]);
    expect(bound.graph).toEqual(packageWorkflows.dependencyUpdates.graph);
    expect(Option.isNone(eventMapperOf(packageWorkflows.dependencyUpdates, DEPENDENCY_UPDATES_START_EVENT_ID))).toBe(true);
    expect(Option.isSome(eventMapperOf(bound, DEPENDENCY_UPDATES_START_EVENT_ID))).toBe(true);

    for (const eventType of DEPENDENCY_UPDATES_EVENT_TYPES) {
      const matches = matchingResourceStartEvents([{ name: bound.name, graph: bound.graph }], {
        provider: gitHost.kind,
        resourceType: DEPENDENCY_UPDATES_RESOURCE_TYPE,
        eventType,
      });
      expect(matches).toHaveLength(1);
      expect(Option.getOrThrow(Arr.head(matches))).toEqual({
        workflow: "dependencyUpdates",
        event: DEPENDENCY_UPDATES_START_EVENT_ID,
        resource: "repository",
        maybeDeclaredResource: Option.some({
          provider: "git-host",
          type: "repository",
          permissions: ["read", "write-source"],
        }),
      });
    }

    expect(
      matchingResourceStartEvents([{ name: bound.name, graph: bound.graph }], {
        provider: gitHost.kind,
        resourceType: DEPENDENCY_UPDATES_RESOURCE_TYPE,
        eventType: "pull_request.closed",
      }),
    ).toEqual([]);

    expect(
      matchingResourceStartEvents([{ name: bound.name, graph: bound.graph }], {
        provider: "package-registry",
        resourceType: DEPENDENCY_UPDATES_RESOURCE_TYPE,
        eventType: "pull_request.opened",
      }),
    ).toEqual([]);

    expect(
      matchingResourceStartEvents([{ name: bound.name, graph: bound.graph }], {
        provider: gitHost.kind,
        resourceType: "pullRequest",
        eventType: "pull_request.opened",
      }),
    ).toEqual([]);
  });

  test("withEventMapper rejects unknown start event IDs", () => {
    expect(() => withEventMapper(packageWorkflows.dependencyUpdates, "unknownEvent", mapPullRequestEvent)).toThrow(TypeError);
  });
});

describe("parsePullRequestDependencyMetadata", () => {
  test("parses standard Renovate single-dependency, scoped, major, patch, from-to, digest, pin, lockfile, and grouped titles", () => {
    expect(
      parsePullRequestDependencyMetadata({
        title: "chore(deps): update dependency effect to v4.2.0",
        headBranch: "renovate/effect-4.x",
        labels: ["dependencies"],
      }),
    ).toEqual({
      dependencyName: "effect",
      fromVersion: "unknown",
      toVersion: "4.2.0",
      updateType: "minor",
    });

    expect(
      parsePullRequestDependencyMetadata({
        title: "chore(deps): update dependency @acme/platform from 5.8.0 to 6.1.0",
        headBranch: "renovate/major-acme-platform-6.x",
        labels: ["dependencies"],
      }),
    ).toEqual({
      dependencyName: "@acme/platform",
      fromVersion: "5.8.0",
      toVersion: "6.1.0",
      updateType: "major",
    });

    expect(
      parsePullRequestDependencyMetadata({
        title: "fix(deps): update dependency effect from ^4.1.7 to ^4.1.8",
        headBranch: "renovate/effect-4.x",
        labels: [],
      }),
    ).toEqual({
      dependencyName: "effect",
      fromVersion: "^4.1.7",
      toVersion: "^4.1.8",
      updateType: "patch",
    });

    expect(
      parsePullRequestDependencyMetadata({
        title: "chore(deps): update dependency effect to v5 (major)",
        headBranch: "renovate/major-effect-5.x",
        labels: ["dependencies"],
      }),
    ).toEqual({
      dependencyName: "effect",
      fromVersion: "unknown",
      toVersion: "5",
      updateType: "major",
    });

    expect(
      parsePullRequestDependencyMetadata({
        title: "chore(deps): update oven/bun docker digest to 1a2b3c4",
        headBranch: "renovate/oven-bun-digest",
        labels: [],
      }),
    ).toEqual({
      dependencyName: "oven/bun",
      fromVersion: "unknown",
      toVersion: "1a2b3c4",
      updateType: "digest",
    });

    expect(
      parsePullRequestDependencyMetadata({
        title: "chore(deps): pin dependency typescript to 5.9.3",
        headBranch: "renovate/pin-dependencies",
        labels: [],
      }),
    ).toEqual({
      dependencyName: "typescript",
      fromVersion: "unpinned",
      toVersion: "5.9.3",
      updateType: "pin",
    });

    expect(
      parsePullRequestDependencyMetadata({
        title: "chore(deps): pin dependencies",
        headBranch: "renovate/pin-dependencies",
        labels: [],
      }),
    ).toEqual({
      dependencyName: "dependencies",
      fromVersion: "unpinned",
      toVersion: "pinned",
      updateType: "pin",
    });

    expect(
      parsePullRequestDependencyMetadata({
        title: "chore(deps): lock file maintenance",
        headBranch: "renovate/lockfile-maintenance",
        labels: [],
      }),
    ).toEqual({
      dependencyName: "lockfile-maintenance",
      fromVersion: "current",
      toVersion: "latest",
      updateType: "lockfileMaintenance",
    });

    expect(
      parsePullRequestDependencyMetadata({
        title: "chore(deps): update all non-major dependencies",
        headBranch: "renovate/all-minor-patch",
        labels: ["dependencies"],
      }),
    ).toEqual({
      dependencyName: "all-minor-patch",
      fromVersion: "unknown",
      toVersion: "latest",
      updateType: "minor",
    });
  });
});

describe("mapPullRequestEvent and makePullRequestEventMapper", () => {
  test("maps pull_request.opened and pull_request.synchronize envelopes into valid dependencyUpdateTask fields", () => {
    const maybeOpened = mapPullRequestEvent(
      defaultEnvelope(
        {
          labels: [" dependencies ", "", "  automated  "],
        },
        {
          provider: "git-host",
          resourceType: "repository",
          eventType: "pull_request.opened",
          eventId: "evt-opened-1",
        },
      ),
    );
    expect(Option.isSome(maybeOpened)).toBe(true);

    const decodedOpened = decodeTaskFields(Option.getOrThrow(maybeOpened));
    expect(decodedOpened.repository).toBe("acme/consumer-app");
    expect(decodedOpened.pullRequestNumber).toBe(42);
    expect(decodedOpened.headBranch).toBe("renovate/effect-4.x");
    expect(decodedOpened.headCommit).toBe("1111111111111111111111111111111111111111");
    expect(decodedOpened.baseBranch).toBe("main");
    expect(decodedOpened.dependencyName).toBe("effect");
    expect(decodedOpened.fromVersion).toBe("unknown");
    expect(decodedOpened.toVersion).toBe("4.2.0");
    expect(decodedOpened.updateType).toBe("minor");
    expect(decodedOpened.prAuthor).toEqual(Option.some("renovate[bot]"));
    expect(decodedOpened.prLabels).toEqual(["dependencies", "automated"]);
    expect(decodedOpened.policy).toEqual(DEFAULT_REPOSITORY_POLICY);
    // A pull request event names no consumers, so the task has no list of them, which is not an empty list.
    expect(decodedOpened.downstreamRepos).toEqual(Option.none());
    expect(decodedOpened.adoptionWait).toEqual({ checkEveryHours: 6, giveUpAfterDays: 7 });
    expect(evaluateInvariants({ ...decodedOpened, changes: [], unreadable: [] }).violatesInvariant).toBe(false);

    const maybeSynchronized = mapPullRequestEvent(
      defaultEnvelope(
        {
          headSha: "2222222222222222222222222222222222222222",
          title: "chore(deps): update dependency effect to v5.0.0 (major)",
          headBranch: "renovate/major-effect-5.x",
        },
        {
          provider: "git-host",
          resourceType: "repository",
          eventType: "pull_request.synchronize",
          eventId: "evt-sync-1",
        },
      ),
    );
    expect(Option.isSome(maybeSynchronized)).toBe(true);

    const decodedSync = decodeTaskFields(Option.getOrThrow(maybeSynchronized));
    expect(decodedSync.headCommit).toBe("2222222222222222222222222222222222222222");
    expect(decodedSync.toVersion).toBe("5.0.0");
    expect(decodedSync.updateType).toBe("major");
    expect(evaluateInvariants({ ...decodedSync, changes: [], unreadable: [] }).violatesInvariant).toBe(false);
  });

  test("cleanly ignores draft PRs, non-matching events, non-Renovate PRs, and malformed payloads", () => {
    expect(Option.isNone(mapPullRequestEvent(defaultEnvelope({ draft: true })))).toBe(true);

    expect(
      Option.isNone(
        mapPullRequestEvent(
          defaultEnvelope(
            {},
            {
              provider: "git-host",
              resourceType: "repository",
              eventType: "pull_request.closed",
              eventId: "evt-closed",
            },
          ),
        ),
      ),
    ).toBe(true);

    expect(
      Option.isNone(
        mapPullRequestEvent(
          defaultEnvelope(
            {},
            {
              provider: "package-registry",
              resourceType: "repository",
              eventType: "pull_request.opened",
              eventId: "evt-wrong-provider",
            },
          ),
        ),
      ),
    ).toBe(true);

    expect(
      Option.isNone(
        mapPullRequestEvent(
          defaultEnvelope(
            {},
            {
              provider: "git-host",
              resourceType: "pullRequest",
              eventType: "pull_request.opened",
              eventId: "evt-wrong-resource",
            },
          ),
        ),
      ),
    ).toBe(true);

    expect(
      Option.isNone(
        mapPullRequestEvent(
          defaultEnvelope({
            author: "alice",
            headBranch: "feat/new-dashboard",
            title: "feat: add new dashboard",
          }),
        ),
      ),
    ).toBe(true);

    expect(
      Option.isNone(
        mapPullRequestEvent(
          defaultEnvelope({
            author: "renovate[bot]",
            headBranch: "release/1.2.0",
            title: "chore: release 1.2.0",
          }),
        ),
      ),
    ).toBe(true);

    expect(
      Option.isNone(
        mapPullRequestEvent(
          defaultEnvelope({
            author: "custom-org[bot]",
            headBranch: "renovate/effect-4.x",
          }),
        ),
      ),
    ).toBe(true);

    const malformedPayloads: ReadonlyArray<Readonly<Record<string, unknown>>> = [
      {},
      makePullRequestPayload({ repository: "" }),
      makePullRequestPayload({ repository: "missing-owner-slash" }),
      makePullRequestPayload({ prNumber: 0 }),
      makePullRequestPayload({ prNumber: 1.5 }),
      makePullRequestPayload({ headSha: "   " }),
      makePullRequestPayload({ draft: "false" }),
      makePullRequestPayload({ labels: "dependencies" }),
    ];

    for (const payload of malformedPayloads) {
      const maybeResult = mapPullRequestEvent(
        makeEnvelope({
          provider: "git-host",
          resourceType: "repository",
          instance: "acme/consumer-app",
          eventType: "pull_request.opened",
          eventId: "evt-malformed",
          occurredAt: 1_767_120_000_000,
          payload,
        }),
      );
      expect(Option.isNone(maybeResult)).toBe(true);
    }
  });

  test("supports org-supplied custom bot authors, retryBudget, branchPrefixes, and audit-mode author intake", () => {
    const customPolicy = {
      ...DEFAULT_REPOSITORY_POLICY,
      allowedPrAuthors: [...DEFAULT_ALLOWED_PR_AUTHORS, "custom-org[bot]"],
    };
    const customMapper = makePullRequestEventMapper({
      ...DEFAULT_PULL_REQUEST_EVENT_MAPPER_CONFIG,
      policy: customPolicy,
      branchPrefixes: ["deps/"],
      retryBudget: 5,
      adoptionWait: { checkEveryHours: 12, giveUpAfterDays: 3 },
    });

    const maybeMapped = customMapper(
      defaultEnvelope({
        author: "custom-org[bot]",
        headBranch: "deps/effect-4.x",
      }),
    );
    expect(Option.isSome(maybeMapped)).toBe(true);
    const decoded = decodeTaskFields(Option.getOrThrow(maybeMapped));
    expect(decoded.prAuthor).toEqual(Option.some("custom-org[bot]"));
    expect(decoded.retryBudget).toBe(5);
    expect(decoded.adoptionWait).toEqual({ checkEveryHours: 12, giveUpAfterDays: 3 });
    expect(decoded.policy.allowedPrAuthors).toEqual(["renovate[bot]", "renovate", "custom-org[bot]"]);
    expect(evaluateInvariants({ ...decoded, changes: [], unreadable: [] }).violatesInvariant).toBe(false);

    const auditModeMapper = makePullRequestEventMapper({
      ...DEFAULT_PULL_REQUEST_EVENT_MAPPER_CONFIG,
      filterByAllowedAuthors: false,
    });
    const maybeUnexpectedAuthorMapped = auditModeMapper(
      defaultEnvelope({
        author: "untrusted-actor",
        headBranch: "renovate/effect-4.x",
      }),
    );
    expect(Option.isSome(maybeUnexpectedAuthorMapped)).toBe(true);
    const auditEvaluation = evaluateInvariants({ ...decodeTaskFields(Option.getOrThrow(maybeUnexpectedAuthorMapped)), changes: [], unreadable: [] });
    expect(auditEvaluation.violatesInvariant).toBe(true);
    expect(Option.getOrThrow(Arr.head(auditEvaluation.violations))).toContain('unexpected PR author "untrusted-actor"');
  });
});

describe("end-to-end resource event delivery and deduplication", () => {
  test("delivers opened/synchronize events, deduplicates by eventId, ignores drafts, and refuses unsupported events", () => {
    const boundWorkflow = withDependencyUpdatesEventMapper(packageWorkflows.dependencyUpdates);
    const harness = makeResourceEventDeliveryHarness(boundWorkflow);

    const openedEvent = defaultEnvelope(
      {},
      {
        provider: "git-host",
        resourceType: "repository",
        eventType: "pull_request.opened",
        eventId: "gh-delivery-100",
      },
    );

    expect(harness.deliver({ event: DEPENDENCY_UPDATES_START_EVENT_ID, resourceEvent: openedEvent })).toEqual({
      status: "started",
      taskId: "task-1",
    });

    // Redelivering the same eventId deduplicates cleanly without creating a second task.
    expect(harness.deliver({ event: DEPENDENCY_UPDATES_START_EVENT_ID, resourceEvent: openedEvent })).toEqual({
      status: "duplicate",
      taskId: "task-1",
    });
    expect(harness.createdTasks).toHaveLength(1);

    // A follow-up synchronize event with a new eventId starts a new task for the updated head SHA.
    const syncEvent = defaultEnvelope(
      { headSha: "9999999999999999999999999999999999999999" },
      {
        provider: "git-host",
        resourceType: "repository",
        eventType: "pull_request.synchronize",
        eventId: "gh-delivery-101",
      },
    );
    expect(harness.deliver({ event: DEPENDENCY_UPDATES_START_EVENT_ID, resourceEvent: syncEvent })).toEqual({
      status: "started",
      taskId: "task-2",
    });
    expect(harness.createdTasks).toHaveLength(2);

    const secondTaskFields = decodeTaskFields(Option.getOrThrow(Arr.get(harness.createdTasks, 1)).encodedFields);
    expect(secondTaskFields.headCommit).toBe("9999999999999999999999999999999999999999");

    // Draft PR is ignored cleanly without creating a task or consuming a delivery receipt.
    const draftEvent = defaultEnvelope(
      { draft: true },
      {
        provider: "git-host",
        resourceType: "repository",
        eventType: "pull_request.opened",
        eventId: "gh-delivery-102",
      },
    );
    expect(harness.deliver({ event: DEPENDENCY_UPDATES_START_EVENT_ID, resourceEvent: draftEvent })).toEqual({
      status: "ignored",
    });
    expect(harness.createdTasks).toHaveLength(2);

    // Unsupported event type is refused by start-event matching before invoking the mapper.
    const closedEvent = defaultEnvelope(
      {},
      {
        provider: "git-host",
        resourceType: "repository",
        eventType: "pull_request.closed",
        eventId: "gh-delivery-103",
      },
    );
    const refused = harness.deliver({ event: DEPENDENCY_UPDATES_START_EVENT_ID, resourceEvent: closedEvent });
    expect(refused.status).toBe("refused");
  });
});
