import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import { assert, describe, it } from "@effect/vitest";
import {
  EventId,
  ProjectId,
  ProviderThreadId,
  RunId,
  ThreadId,
} from "@t3tools/contracts/baseSchemas";
import { ProviderDriverKind, ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import { DEFAULT_SERVER_SETTINGS, type ServerSettings } from "@t3tools/contracts/settings";
import * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";
import * as ProviderContinuationRequests from "@t3tools/provider-core/server/ProviderContinuationRequests";
import * as DateTime from "effect/DateTime";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Layer from "effect/Layer";
import * as TestClock from "effect/testing/TestClock";

import type {
  AntigravityCortexStep,
  AntigravityDaemonEndpoint,
  AntigravityTrajectorySummary,
} from "../provider/antigravityDaemonClient.ts";
import * as SqlitePersistence from "../persistence/Sqlite.ts";
import * as ServerSettingsService from "../serverSettings.ts";
import * as AntigravityCliLiveSync from "./AntigravityCliLiveSync.ts";
import * as EventSink from "./EventSink.ts";
import * as Orchestrator from "./Orchestrator.ts";
import * as ProjectStore from "./ProjectStore.ts";
import * as ProviderAdapterRegistry from "./ProviderAdapterRegistry.ts";
import * as ThreadCommandExecutor from "./ThreadCommandExecutor.ts";
import {
  makeProviderThread,
  makeRun,
  makeThread,
  providerThreadUpdatedEvent,
  runEvent,
  threadCreatedEvent,
} from "../../testkit/PersistenceFixtures.ts";
import * as ProviderReplayHarness from "../../testkit/ProviderReplayHarness.ts";

const ANTIGRAVITY_INSTANCE_ID = ProviderInstanceId.make("antigravity");
const ANTIGRAVITY_DRIVER = ProviderDriverKind.make("antigravity");

const SAMPLE_DAEMON: AntigravityDaemonEndpoint = {
  pid: 4242,
  httpPort: 51234,
  csrfToken: "csrf-token-1",
  lsVersion: "1.9.0",
  subclientType: "cli",
  sourceFile: "/tmp/agycli/daemon/ls_4242.json",
  isSharedServer: true,
};

const makeSummary = (
  overrides: Partial<AntigravityTrajectorySummary> = {},
): AntigravityTrajectorySummary => ({
  cascadeId: "cascade-1",
  summary: "Investigate live sync",
  title: "Investigate live sync",
  status: "CASCADE_RUN_STATUS_IDLE",
  stepCount: 2,
  createdTime: "2026-12-30T01:00:00.000Z",
  lastModifiedTime: "2026-12-30T01:05:00.000Z",
  workspaceUris: ["file:///workspace/t3code"],
  hasWaitingSteps: false,
  daemon: SAMPLE_DAEMON,
  ...overrides,
});

const createProject = (projectId: ProjectId, workspaceRoot: string, now: DateTime.Utc) =>
  Effect.flatMap(ProjectStore.ProjectStoreV2, (projects) =>
    projects.apply({
      sequence: 0,
      eventId: EventId.make(`project-created:${projectId}`),
      aggregateKind: "project",
      aggregateId: projectId,
      occurredAt: DateTime.formatIso(now),
      commandId: null,
      causationEventId: null,
      correlationId: null,
      metadata: {},
      type: "project.created",
      payload: {
        projectId,
        title: projectId,
        workspaceRoot,
        defaultModelSelection: null,
        scripts: [],
        createdAt: DateTime.formatIso(now),
        updatedAt: DateTime.formatIso(now),
      },
    }),
  );

const makeHarnessLayer = (input: {
  readonly name: string;
  readonly providerInstances?: ServerSettings["providerInstances"];
  readonly offered: Array<ProviderContinuationRequests.ProviderContinuationRequest>;
  readonly onOffer?: (request: ProviderContinuationRequests.ProviderContinuationRequest) => void;
}) => {
  const databaseLayer = SqlitePersistence.layerMemory;
  const settingsOverrides =
    input.providerInstances === undefined ? {} : { providerInstances: input.providerInstances };
  const baseRuntime = ProviderReplayHarness.layerWithRegistry(
    { name: input.name },
    ProviderAdapterRegistry.layerFromAdapters([]),
    {
      databaseLayer,
      runEffectWorker: false,
      settings: settingsOverrides,
    },
  );
  const continuationLayer = Layer.succeed(
    ProviderContinuationRequests.ProviderContinuationRequests,
    {
      offer: (request) =>
        Effect.sync(() => {
          input.offered.push(request);
          input.onOffer?.(request);
        }),
      take: Effect.never,
    },
  );
  const extraServices = Layer.mergeAll(
    ProjectStore.layer,
    IdAllocator.layer.pipe(Layer.provide(NodeCrypto.layer)),
    ThreadCommandExecutor.layer,
    ServerSettingsService.layerTest(settingsOverrides),
    continuationLayer,
  ).pipe(Layer.provideMerge(databaseLayer));
  return Layer.mergeAll(baseRuntime, extraServices);
};

describe("AntigravityCliLiveSync pure helpers", () => {
  it("finds enabled oauth-personal Antigravity instance and respects opt-out flags", () => {
    assert.equal(
      AntigravityCliLiveSync.findEnabledAntigravityInstance(DEFAULT_SERVER_SETTINGS),
      null,
    );

    assert.equal(
      AntigravityCliLiveSync.findEnabledAntigravityInstance({
        providerInstances: {
          [ANTIGRAVITY_INSTANCE_ID]: {
            driver: ANTIGRAVITY_DRIVER,
            enabled: false,
            config: { authMethod: "oauth-personal" },
          },
        },
      }),
      null,
    );

    assert.equal(
      AntigravityCliLiveSync.findEnabledAntigravityInstance({
        providerInstances: {
          [ANTIGRAVITY_INSTANCE_ID]: {
            driver: ANTIGRAVITY_DRIVER,
            enabled: true,
            config: { authMethod: "gemini-api-key" },
          },
        },
      }),
      null,
    );

    assert.equal(
      AntigravityCliLiveSync.findEnabledAntigravityInstance({
        providerInstances: {
          [ANTIGRAVITY_INSTANCE_ID]: {
            driver: ANTIGRAVITY_DRIVER,
            enabled: true,
            config: { authMethod: "oauth-personal", liveCliSync: false },
          },
        },
      }),
      null,
    );

    const customId = ProviderInstanceId.make("antigravity-custom");
    const preferred = AntigravityCliLiveSync.findEnabledAntigravityInstance({
      providerInstances: {
        [customId]: {
          driver: ANTIGRAVITY_DRIVER,
          enabled: true,
          config: { authMethod: "oauth-personal" },
        },
        [ANTIGRAVITY_INSTANCE_ID]: {
          driver: ANTIGRAVITY_DRIVER,
          enabled: true,
          config: {},
        },
      },
    });
    assert.equal(preferred?.instanceId, ANTIGRAVITY_INSTANCE_ID);

    const fallback = AntigravityCliLiveSync.findEnabledAntigravityInstance({
      providerInstances: {
        [customId]: {
          driver: ANTIGRAVITY_DRIVER,
          enabled: true,
          config: { authMethod: "oauth-personal", liveCliSync: true },
        },
      },
    });
    assert.equal(fallback?.instanceId, customId);
  });

  it("matches file:// workspace URIs to the most specific active project root", () => {
    const projects = [
      {
        projectId: ProjectId.make("p-parent"),
        workspaceRoot: "/Users/sam/repos",
        deletedAt: null,
      },
      {
        projectId: ProjectId.make("p-child"),
        workspaceRoot: "/Users/sam/repos/t3code",
        deletedAt: null,
      },
      {
        projectId: ProjectId.make("p-deleted"),
        workspaceRoot: "/Users/sam/repos/t3code/apps/server",
        deletedAt: "2026-12-30T00:00:00.000Z",
      },
      {
        projectId: ProjectId.make("p-spaces"),
        workspaceRoot: "/Users/sam/my repo",
        deletedAt: null,
      },
    ];

    const exact = AntigravityCliLiveSync.matchAntigravityWorkspaceToProject(
      ["file:///Users/sam/repos/t3code"],
      projects,
    );
    assert.equal(exact?.project.projectId, ProjectId.make("p-child"));
    assert.equal(exact?.workspacePath, "/Users/sam/repos/t3code");

    const nested = AntigravityCliLiveSync.matchAntigravityWorkspaceToProject(
      ["file:///Users/sam/repos/t3code/apps/server/src"],
      projects,
    );
    assert.equal(nested?.project.projectId, ProjectId.make("p-child"));

    const encoded = AntigravityCliLiveSync.matchAntigravityWorkspaceToProject(
      ["not-a-valid-uri", "file:///Users/sam/my%20repo/subdir"],
      projects,
    );
    assert.equal(encoded?.project.projectId, ProjectId.make("p-spaces"));
    assert.equal(encoded?.workspacePath, "/Users/sam/my repo/subdir");

    const sibling = AntigravityCliLiveSync.matchAntigravityWorkspaceToProject(
      ["file:///Users/sam/repos/t3code-other"],
      [
        {
          projectId: ProjectId.make("p-only"),
          workspaceRoot: "/Users/sam/repos/t3code",
          deletedAt: null,
        },
      ],
    );
    assert.equal(sibling, null);
  });

  it("classifies active Antigravity sessions accurately", () => {
    const { daemon: _removed, ...withoutDaemon } = makeSummary({
      status: "CASCADE_RUN_STATUS_RUNNING",
    });
    assert.equal(AntigravityCliLiveSync.isAntigravitySessionActive(withoutDaemon), false);
    assert.equal(
      AntigravityCliLiveSync.isAntigravitySessionActive(
        makeSummary({ status: "CASCADE_RUN_STATUS_RUNNING" }),
      ),
      true,
    );
    assert.equal(
      AntigravityCliLiveSync.isAntigravitySessionActive(
        makeSummary({ status: "CASCADE_RUN_STATUS_BUSY" }),
      ),
      true,
    );
    assert.equal(
      AntigravityCliLiveSync.isAntigravitySessionActive(
        makeSummary({ status: "CASCADE_RUN_STATUS_IDLE", hasWaitingSteps: true }),
      ),
      true,
    );
    assert.equal(
      AntigravityCliLiveSync.isAntigravitySessionActive(
        makeSummary({ status: "CASCADE_RUN_STATUS_IDLE", hasWaitingSteps: false }),
      ),
      false,
    );
  });
});

describe("AntigravityCliLiveSync service integration", () => {
  it.effect("no-ops without touching sessions when Antigravity live sync is not enabled", () =>
    Effect.gen(function* () {
      const offered: Array<ProviderContinuationRequests.ProviderContinuationRequest> = [];
      let listCalls = 0;

      const layer = makeHarnessLayer({
        name: "antigravity-sync-disabled",
        providerInstances: {
          [ANTIGRAVITY_INSTANCE_ID]: {
            driver: ANTIGRAVITY_DRIVER,
            enabled: true,
            config: { authMethod: "oauth-personal", liveCliSync: false },
          },
        },
        offered,
      });

      yield* Effect.gen(function* () {
        const service = yield* AntigravityCliLiveSync.makeAntigravityCliLiveSyncService({
          cliDataDir: "/tmp/nonexistent-agycli-dir",
          listSessions: async () => {
            listCalls += 1;
            return [makeSummary()];
          },
        });
        const result = yield* service.syncOnce;
        assert.equal(result.skippedReason, "no-enabled-instance");
        assert.equal(listCalls, 0);
        assert.equal(offered.length, 0);
      }).pipe(Effect.provide(layer));
    }),
  );

  it.effect("materializes threads with initial history idempotently and updates stale titles", () =>
    Effect.gen(function* () {
      const offered: Array<ProviderContinuationRequests.ProviderContinuationRequest> = [];
      const now = yield* DateTime.now;
      let fetchCalls = 0;
      let currentSessions: ReadonlyArray<AntigravityTrajectorySummary> = [
        makeSummary({
          cascadeId: "cascade-history-1",
          title: "",
          summary: "",
          status: "CASCADE_RUN_STATUS_IDLE",
          workspaceUris: ["file:///workspace/t3code/apps/server"],
        }),
      ];

      const layer = makeHarnessLayer({
        name: "antigravity-sync-materialize",
        providerInstances: {
          [ANTIGRAVITY_INSTANCE_ID]: {
            driver: ANTIGRAVITY_DRIVER,
            enabled: true,
            config: { authMethod: "oauth-personal" },
          },
        },
        offered,
      });

      yield* Effect.gen(function* () {
        const projectId = ProjectId.make("proj-t3code");
        yield* createProject(projectId, "/workspace/t3code", now);

        const service = yield* AntigravityCliLiveSync.makeAntigravityCliLiveSyncService({
          cliDataDir: "/tmp/nonexistent-agycli-dir",
          listSessions: async () => currentSessions,
          fetchSteps: async () => {
            fetchCalls += 1;
            return [
              { type: "CORTEX_STEP_TYPE_USER_INPUT", status: "DONE" } as AntigravityCortexStep,
            ];
          },
          extractHistory: () => [
            {
              role: "user",
              text: "Hello from agy CLI",
              createdAt: "2026-12-30T01:00:01.000Z",
            },
            {
              role: "reasoning",
              text: "Thinking through the request",
              createdAt: "2026-12-30T01:00:02.000Z",
            },
            {
              role: "assistant",
              text: "Hi! Ready to help.",
              createdAt: "2026-12-30T01:00:03.000Z",
            },
          ],
        });

        const firstTick = yield* service.syncOnce;
        assert.equal(firstTick.materializedThreads, 1);
        assert.equal(firstTick.offeredContinuations, 0);
        assert.equal(fetchCalls, 1);

        const threadId = AntigravityCliLiveSync.antigravitySyncThreadId({
          instanceId: ANTIGRAVITY_INSTANCE_ID,
          cascadeId: "cascade-history-1",
        });
        const orchestrator = yield* Orchestrator.OrchestratorV2;
        const records = yield* orchestrator.getThreadRecords(threadId, [
          "messages",
          "turnItems",
          "providerThreads",
        ]);
        assert.equal(records.thread.projectId, projectId);
        assert.equal(records.thread.title, AntigravityCliLiveSync.DEFAULT_ANTIGRAVITY_CLI_TITLE);
        assert.equal(records.thread.historyOrigin, "v1_import");
        assert.equal(records.thread.settledOverride, "settled");
        assert.equal(records.providerThreads.length, 1);
        assert.equal(records.providerThreads[0]?.nativeThreadRef?.nativeId, "cascade-history-1");
        assert.equal(records.messages.length, 2);
        assert.equal(records.messages[0]?.text, "Hello from agy CLI");
        assert.equal(records.messages[1]?.text, "Hi! Ready to help.");
        assert.equal(
          records.turnItems.some((item) => item.type === "reasoning"),
          true,
        );

        // Second tick is completely idempotent and does not re-fetch steps.
        const secondTick = yield* service.syncOnce;
        assert.equal(secondTick.materializedThreads, 0);
        assert.equal(secondTick.updatedTitles, 0);
        assert.equal(fetchCalls, 1);

        // When Antigravity generates a title, default title gets updated.
        currentSessions = [
          makeSummary({
            cascadeId: "cascade-history-1",
            title: "Build Antigravity Live Sync",
            summary: "Build Antigravity Live Sync",
            status: "CASCADE_RUN_STATUS_IDLE",
            workspaceUris: ["file:///workspace/t3code/apps/server"],
          }),
        ];
        const thirdTick = yield* service.syncOnce;
        assert.equal(thirdTick.updatedTitles, 1);
        const afterRename = yield* orchestrator.getThreadRecords(threadId, []);
        assert.equal(afterRename.thread.title, "Build Antigravity Live Sync");

        // Manual user rename (`titleRenamed: true`) is never overwritten by subsequent syncs.
        const eventSink = yield* EventSink.EventSinkV2;
        yield* eventSink.write({
          events: [
            {
              id: EventId.make("manual-rename-1"),
              type: "thread.metadata-updated",
              threadId,
              providerInstanceId: ANTIGRAVITY_INSTANCE_ID,
              occurredAt: now,
              payload: {
                ...afterRename.thread,
                title: "My Custom User Title",
                titleRenamed: true,
              },
            },
          ],
        });
        currentSessions = [
          makeSummary({
            cascadeId: "cascade-history-1",
            title: "Another Daemon Summary",
            summary: "Another Daemon Summary",
            status: "CASCADE_RUN_STATUS_IDLE",
            workspaceUris: ["file:///workspace/t3code/apps/server"],
          }),
        ];
        const fourthTick = yield* service.syncOnce;
        assert.equal(fourthTick.updatedTitles, 0);
        const afterCustom = yield* orchestrator.getThreadRecords(threadId, []);
        assert.equal(afterCustom.thread.title, "My Custom User Title");
      }).pipe(Effect.provide(layer));
    }),
  );

  it.effect(
    "auto-attaches live turns via continuationRequests without spamming duplicate offers",
    () =>
      Effect.gen(function* () {
        const offered: Array<ProviderContinuationRequests.ProviderContinuationRequest> = [];
        const now = yield* DateTime.now;
        let currentSessions: ReadonlyArray<AntigravityTrajectorySummary> = [
          makeSummary({
            cascadeId: "cascade-live-1",
            title: "Live CLI Turn",
            status: "CASCADE_RUN_STATUS_RUNNING",
            stepCount: 4,
            workspaceUris: ["file:///workspace/t3code"],
          }),
        ];

        const layer = makeHarnessLayer({
          name: "antigravity-sync-live-attach",
          providerInstances: {
            [ANTIGRAVITY_INSTANCE_ID]: {
              driver: ANTIGRAVITY_DRIVER,
              enabled: true,
              config: { authMethod: "oauth-personal" },
            },
          },
          offered,
        });

        yield* Effect.gen(function* () {
          yield* createProject(ProjectId.make("proj-live"), "/workspace/t3code", now);
          const service = yield* AntigravityCliLiveSync.makeAntigravityCliLiveSyncService({
            cliDataDir: "/tmp/nonexistent-agycli-dir",
            listSessions: async () => currentSessions,
            fetchSteps: async () => [],
            extractHistory: () => [],
          });

          const threadId = AntigravityCliLiveSync.antigravitySyncThreadId({
            instanceId: ANTIGRAVITY_INSTANCE_ID,
            cascadeId: "cascade-live-1",
          });

          // Tick 1: materializes live thread (unsettled) and offers 1 continuation.
          const tick1 = yield* service.syncOnce;
          assert.equal(tick1.materializedThreads, 1);
          assert.equal(tick1.offeredContinuations, 1);
          assert.equal(offered.length, 1);
          assert.equal(offered[0]?.threadId, threadId);
          assert.equal(offered[0]?.driver, ANTIGRAVITY_DRIVER);
          assert.equal(offered[0]?.delivery, "adapter_buffered");
          assert.equal(offered[0]?.detail, "Live Antigravity CLI turn");
          assert.equal(offered[0]?.notification?.source.kind, "background_task");

          const orchestrator = yield* Orchestrator.OrchestratorV2;
          const afterTick1 = yield* orchestrator.getThreadRecords(threadId, []);
          assert.equal(afterTick1.thread.settledOverride, null);

          // Tick 2 while still running and offer is in-flight: must NOT spam another offer.
          const tick2 = yield* service.syncOnce;
          assert.equal(tick2.offeredContinuations, 0);
          assert.equal(offered.length, 1);

          // Active non-terminal run appears on thread: must NOT offer another continuation.
          const eventSink = yield* EventSink.EventSinkV2;
          const run1 = makeRun(threadId, RunId.make("run-1"), now, {
            status: "running",
            providerInstanceId: ANTIGRAVITY_INSTANCE_ID,
            modelSelection: { instanceId: ANTIGRAVITY_INSTANCE_ID, model: "antigravity-default" },
          });
          yield* eventSink.write({
            events: [runEvent("evt-run-1-created", "run.created", run1, now)],
          });
          const tick3 = yield* service.syncOnce;
          assert.equal(tick3.offeredContinuations, 0);
          assert.equal(offered.length, 1);

          // Run completes and session goes idle: clears tracking without offering.
          yield* eventSink.write({
            events: [
              runEvent(
                "evt-run-1-completed",
                "run.updated",
                { ...run1, status: "completed", completedAt: now },
                now,
              ),
            ],
          });
          currentSessions = [
            makeSummary({
              cascadeId: "cascade-live-1",
              title: "Live CLI Turn",
              status: "CASCADE_RUN_STATUS_IDLE",
              stepCount: 6,
              workspaceUris: ["file:///workspace/t3code"],
            }),
          ];
          const tick4 = yield* service.syncOnce;
          assert.equal(tick4.offeredContinuations, 0);
          assert.equal(offered.length, 1);

          // New turn starts in CLI (waiting steps or running): offers fresh continuation!
          currentSessions = [
            makeSummary({
              cascadeId: "cascade-live-1",
              title: "Live CLI Turn",
              status: "CASCADE_RUN_STATUS_IDLE",
              hasWaitingSteps: true,
              stepCount: 8,
              workspaceUris: ["file:///workspace/t3code"],
            }),
          ];
          const tick5 = yield* service.syncOnce;
          assert.equal(tick5.offeredContinuations, 1);
          assert.equal(offered.length, 2);
        }).pipe(Effect.provide(layer));
      }),
  );

  it.effect(
    "reuses an existing T3-owned thread with matching cascadeId and skips deleted threads",
    () =>
      Effect.gen(function* () {
        const offered: Array<ProviderContinuationRequests.ProviderContinuationRequest> = [];
        const now = yield* DateTime.now;
        const existingThreadId = ThreadId.make("t3-ui-created-thread");
        const existingProviderThreadId = ProviderThreadId.make("t3-ui-provider-thread");
        const deletedThreadId = ThreadId.make("t3-deleted-thread");
        const deletedProviderThreadId = ProviderThreadId.make("t3-deleted-provider-thread");

        const layer = makeHarnessLayer({
          name: "antigravity-sync-existing-and-deleted",
          providerInstances: {
            [ANTIGRAVITY_INSTANCE_ID]: {
              driver: ANTIGRAVITY_DRIVER,
              enabled: true,
              config: { authMethod: "oauth-personal" },
            },
          },
          offered,
        });

        yield* Effect.gen(function* () {
          const projectId = ProjectId.make("proj-existing");
          yield* createProject(projectId, "/workspace/t3code", now);

          const eventSink = yield* EventSink.EventSinkV2;
          const existingThread = makeThread(existingThreadId, now, {
            projectId,
            title: "Started in T3",
            providerInstanceId: ANTIGRAVITY_INSTANCE_ID,
            modelSelection: { instanceId: ANTIGRAVITY_INSTANCE_ID, model: "antigravity-default" },
            activeProviderThreadId: existingProviderThreadId,
          });
          const existingProviderThread = makeProviderThread(
            existingThreadId,
            existingProviderThreadId,
            now,
            {
              driver: ANTIGRAVITY_DRIVER,
              providerInstanceId: ANTIGRAVITY_INSTANCE_ID,
              nativeThreadRef: {
                driver: ANTIGRAVITY_DRIVER,
                nativeId: "cascade-existing",
                strength: "strong",
              },
            },
          );
          const deletedThread = makeThread(deletedThreadId, now, {
            projectId,
            title: "Deleted Thread",
            providerInstanceId: ANTIGRAVITY_INSTANCE_ID,
            modelSelection: { instanceId: ANTIGRAVITY_INSTANCE_ID, model: "antigravity-default" },
            activeProviderThreadId: deletedProviderThreadId,
            deletedAt: now,
          });
          const deletedProviderThread = makeProviderThread(
            deletedThreadId,
            deletedProviderThreadId,
            now,
            {
              driver: ANTIGRAVITY_DRIVER,
              providerInstanceId: ANTIGRAVITY_INSTANCE_ID,
              nativeThreadRef: {
                driver: ANTIGRAVITY_DRIVER,
                nativeId: "cascade-deleted",
                strength: "strong",
              },
            },
          );

          yield* eventSink.write({
            events: [
              threadCreatedEvent("seed-existing-thread", existingThread, now),
              providerThreadUpdatedEvent("seed-existing-pt", existingProviderThread, now),
              threadCreatedEvent("seed-deleted-thread", deletedThread, now),
              providerThreadUpdatedEvent("seed-deleted-pt", deletedProviderThread, now),
            ],
          });

          const service = yield* AntigravityCliLiveSync.makeAntigravityCliLiveSyncService({
            cliDataDir: "/tmp/nonexistent-agycli-dir",
            listSessions: async () => [
              makeSummary({
                cascadeId: "cascade-existing",
                status: "CASCADE_RUN_STATUS_BUSY",
                workspaceUris: ["file:///workspace/t3code"],
              }),
              makeSummary({
                cascadeId: "cascade-deleted",
                status: "CASCADE_RUN_STATUS_RUNNING",
                workspaceUris: ["file:///workspace/t3code"],
              }),
            ],
            fetchSteps: async () => [],
            extractHistory: () => [],
          });

          const tick = yield* service.syncOnce;
          assert.equal(tick.materializedThreads, 0);
          assert.equal(tick.offeredContinuations, 1);
          assert.equal(offered.length, 1);
          assert.equal(offered[0]?.threadId, existingThreadId);
          assert.equal(offered[0]?.providerThreadId, existingProviderThreadId);
        }).pipe(Effect.provide(layer));
      }),
  );

  it.effect("swallows transient listSessions and fetchSteps errors without crashing", () =>
    Effect.gen(function* () {
      const offered: Array<ProviderContinuationRequests.ProviderContinuationRequest> = [];
      const now = yield* DateTime.now;
      let shouldThrowList = true;

      const layer = makeHarnessLayer({
        name: "antigravity-sync-errors",
        providerInstances: {
          [ANTIGRAVITY_INSTANCE_ID]: {
            driver: ANTIGRAVITY_DRIVER,
            enabled: true,
            config: { authMethod: "oauth-personal" },
          },
        },
        offered,
      });

      yield* Effect.gen(function* () {
        yield* createProject(ProjectId.make("proj-errors"), "/workspace/t3code", now);
        const service = yield* AntigravityCliLiveSync.makeAntigravityCliLiveSyncService({
          cliDataDir: "/tmp/nonexistent-agycli-dir",
          listSessions: async () => {
            if (shouldThrowList) throw new Error("transient daemon socket ECONNREFUSED");
            return [
              makeSummary({
                cascadeId: "cascade-step-err",
                title: "Recovered Session",
                status: "CASCADE_RUN_STATUS_IDLE",
              }),
            ];
          },
          fetchSteps: async () => {
            throw new Error("step fetch timed out");
          },
          extractHistory: () => [],
        });

        const errTick = yield* service.syncOnce;
        assert.equal(errTick.syncedSessions, 0);
        assert.equal(errTick.materializedThreads, 0);

        shouldThrowList = false;
        const okTick = yield* service.syncOnce;
        assert.equal(okTick.syncedSessions, 1);
        assert.equal(okTick.materializedThreads, 1);
      }).pipe(Effect.provide(layer));
    }),
  );

  it.effect("runs initial background sync via layerWith and shuts down cleanly on scope exit", () =>
    Effect.gen(function* () {
      const offered: Array<ProviderContinuationRequests.ProviderContinuationRequest> = [];
      const offeredOnce = yield* Deferred.make<void>();
      const now = yield* DateTime.now;

      const layer = makeHarnessLayer({
        name: "antigravity-sync-layer-loop",
        providerInstances: {
          [ANTIGRAVITY_INSTANCE_ID]: {
            driver: ANTIGRAVITY_DRIVER,
            enabled: true,
            config: { authMethod: "oauth-personal" },
          },
        },
        offered,
        onOffer: () => {
          Deferred.doneUnsafe(offeredOnce, Exit.void);
        },
      });

      yield* Effect.gen(function* () {
        yield* createProject(ProjectId.make("proj-loop"), "/workspace/t3code", now);
        yield* Layer.build(
          AntigravityCliLiveSync.layerWith({
            cliDataDir: "/tmp/nonexistent-agycli-dir",
            initialDelay: "10 millis",
            pollInterval: "10 seconds",
            enableFsWatch: false,
            listSessions: async () => [
              makeSummary({
                cascadeId: "cascade-loop-1",
                title: "Background Synced Session",
                status: "CASCADE_RUN_STATUS_RUNNING",
              }),
            ],
            fetchSteps: async () => [],
            extractHistory: () => [],
          }),
        );
        yield* TestClock.adjust("10 millis");
        yield* Deferred.await(offeredOnce);

        const threadId = AntigravityCliLiveSync.antigravitySyncThreadId({
          instanceId: ANTIGRAVITY_INSTANCE_ID,
          cascadeId: "cascade-loop-1",
        });
        const orchestrator = yield* Orchestrator.OrchestratorV2;
        const records = yield* orchestrator.getThreadRecords(threadId, []);
        assert.equal(records.thread.title, "Background Synced Session");
        assert.equal(offered.length, 1);
        assert.equal(offered[0]?.threadId, threadId);
      }).pipe(Effect.provide(layer));
    }),
  );
});
