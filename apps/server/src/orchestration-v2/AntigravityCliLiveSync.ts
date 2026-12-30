// oxlint-disable effecttsgo/node-builtin-import -- daemon directory watching and file:// URI decoding use Node builtins.
import * as NodeFS from "node:fs";
import * as NodePath from "node:path";
import * as NodeURL from "node:url";

import { EventId, ProviderThreadId, ThreadId } from "@t3tools/contracts/baseSchemas";
import { DEFAULT_MODEL, DEFAULT_MODEL_BY_PROVIDER } from "@t3tools/contracts/model";
import type {
  OrchestrationV2AppThread,
  OrchestrationV2DomainEvent,
  OrchestrationV2ProviderThread,
} from "@t3tools/contracts/orchestrationV2";
import {
  defaultInstanceIdForDriver,
  ProviderDriverKind,
  ProviderInstanceId,
  type ProviderInstanceConfig,
} from "@t3tools/contracts/providerInstance";
import {
  DEFAULT_PROVIDER_INTERACTION_MODE,
  DEFAULT_RUNTIME_MODE,
  isRuntimeModeAbove,
  type RuntimeMode,
} from "@t3tools/contracts/providerPolicy";
import {
  resolveProjectProviderInstanceEnabled,
  resolveProviderInstanceEnabled,
  type ServerSettings,
} from "@t3tools/contracts/settings";
import * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";
import * as ProviderContinuationRequests from "@t3tools/provider-core/server/ProviderContinuationRequests";
import * as NodeSqliteClient from "@t3tools/shared/nodeSqliteClient";
import {
  isAbsolutePath,
  isSameOrInsideProjectPath,
  normalizeProjectPathForComparison,
  normalizeProjectPathForDispatch,
} from "@t3tools/shared/path";
import { resolveProjectSettings } from "@t3tools/shared/projectSettings";
import * as DateTime from "effect/DateTime";
import type * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Predicate from "effect/Predicate";
import * as Queue from "effect/Queue";
import * as Schedule from "effect/Schedule";
import * as Schema from "effect/Schema";
import * as Scope from "effect/Scope";
import * as Semaphore from "effect/Semaphore";
import * as Stream from "effect/Stream";
import * as SqlClient from "effect/sql/SqlClient";

import {
  extractHistoryMessagesFromSteps,
  getCascadeTrajectorySteps,
  listLiveAndRecentAntigravitySessions,
  resolveAntigravityCliDataDir,
  type AntigravityCortexStep,
  type AntigravityDaemonEndpoint,
  type AntigravityTrajectorySummary,
} from "../provider/antigravityDaemonClient.ts";
import { forkParked } from "../serverActivation.ts";
import * as ServerSettingsService from "../serverSettings.ts";
import * as EventSink from "./EventSink.ts";
import * as ImportedHistory from "./importedHistory.ts";
import * as Orchestrator from "./Orchestrator.ts";
import * as ProjectStore from "./ProjectStore.ts";
import * as ThreadCommandExecutor from "./ThreadCommandExecutor.ts";
import * as ThreadManagementService from "./ThreadManagementService.ts";

const ANTIGRAVITY_DRIVER = ProviderDriverKind.make("antigravity");
const ANTIGRAVITY_CLI_SYNC_EVENT_PREFIX = "antigravity-cli-sync:v1";
export const DEFAULT_ANTIGRAVITY_CLI_TITLE = "Antigravity CLI session";

const INITIAL_HISTORY_STEP_LIMIT = 500;
const MAX_TITLE_LENGTH = 140;
const DEFAULT_POLL_INTERVAL: Duration.Input = "2 seconds";
const DEFAULT_INITIAL_DELAY: Duration.Input = "250 millis";
const DEFAULT_WATCH_DEBOUNCE: Duration.Input = "150 millis";

class AntigravityCliLiveSyncError extends Schema.TaggedError<AntigravityCliLiveSyncError>()(
  "AntigravityCliLiveSyncError",
  {
    operation: Schema.String,
    cause: Schema.optional(Schema.Defect()),
  },
) {
  override get message(): string {
    return `Antigravity CLI live sync '${this.operation}' failed.`;
  }
}

const DEFAULT_OR_PLACEHOLDER_TITLES: ReadonlySet<string> = new Set([
  "antigravity cli session",
  "untitled thread",
  "new thread",
  "imported acp session",
]);

const ACTIVE_CASCADE_STATUSES: ReadonlySet<string> = new Set([
  "CASCADE_RUN_STATUS_RUNNING",
  "CASCADE_RUN_STATUS_BUSY",
]);

export interface EnabledAntigravityInstance {
  readonly instanceId: ProviderInstanceId;
  readonly config: ProviderInstanceConfig;
}

export interface AntigravityWorkspaceProjectMatch<
  P extends Pick<ProjectStore.ProjectRow, "projectId" | "workspaceRoot"> = ProjectStore.ProjectRow,
> {
  readonly project: P;
  readonly workspacePath: string;
}

export interface AntigravityCliLiveSyncOptions {
  readonly cliDataDir?: string;
  readonly listSessions?: (options?: {
    readonly cliDataDir?: string;
    readonly limit?: number;
    readonly maxAgeMs?: number;
  }) => Promise<ReadonlyArray<AntigravityTrajectorySummary>>;
  readonly fetchSteps?: (
    daemon: AntigravityDaemonEndpoint,
    cascadeId: string,
    startIndex?: number,
    endIndex?: number,
    signal?: AbortSignal,
  ) => Promise<ReadonlyArray<AntigravityCortexStep>>;
  readonly extractHistory?: (steps: ReadonlyArray<AntigravityCortexStep>) => ReadonlyArray<{
    readonly role: "user" | "assistant" | "reasoning";
    readonly text: string;
    readonly createdAt: string;
  }>;
  readonly pollInterval?: Duration.Input;
  readonly initialDelay?: Duration.Input;
  readonly watchDebounce?: Duration.Input;
  readonly enableFsWatch?: boolean;
  readonly maxAgeMs?: number;
  readonly limit?: number;
}

export interface AntigravityCliLiveSyncTickResult {
  readonly skippedReason?: "no-enabled-instance" | "no-projects";
  readonly syncedSessions: number;
  readonly materializedThreads: number;
  readonly updatedTitles: number;
  readonly offeredContinuations: number;
}

interface InFlightContinuationOffer {
  readonly offeredAtRunCount: number;
  readonly stepCount: number;
  readonly lastUserInputStepIndex: number | undefined;
  observedActiveRun: boolean;
}

const isPlainRecord = (value: unknown): value is Record<string, unknown> =>
  Predicate.isObject(value) && !Array.isArray(value);

/**
 * Finds an enabled Antigravity provider instance configured for `oauth-personal`
 * with `liveCliSync !== false`. Prefers the default `antigravity` instance id.
 */
export function findEnabledAntigravityInstance(
  settings: Pick<ServerSettings, "providerInstances">,
): EnabledAntigravityInstance | null {
  const defaultId = defaultInstanceIdForDriver(ANTIGRAVITY_DRIVER);
  const candidates: Array<EnabledAntigravityInstance> = [];
  for (const [rawInstanceId, config] of Object.entries(settings.providerInstances)) {
    if (config.driver !== ANTIGRAVITY_DRIVER) continue;
    if (!resolveProviderInstanceEnabled(config)) continue;
    const rawConfig = isPlainRecord(config.config) ? config.config : undefined;
    const authMethod = rawConfig?.authMethod;
    if (typeof authMethod === "string" && authMethod !== "oauth-personal") continue;
    if (rawConfig?.liveCliSync === false) continue;
    candidates.push({
      instanceId: ProviderInstanceId.make(rawInstanceId),
      config,
    });
  }
  if (candidates.length === 0) return null;
  const preferred = candidates.find((candidate) => candidate.instanceId === defaultId);
  if (preferred !== undefined) return preferred;
  candidates.sort((left, right) =>
    left.instanceId < right.instanceId ? -1 : left.instanceId > right.instanceId ? 1 : 0,
  );
  return candidates[0] ?? null;
}

/**
 * Converts an Antigravity workspace URI (`file://...`) or absolute path to a normalized
 * local filesystem path, or `null` if the URI cannot be decoded to a local path.
 */
function resolveAntigravityWorkspacePath(uri: string): string | null {
  const trimmed = uri.trim();
  if (trimmed.length === 0) return null;
  if (trimmed.startsWith("file://")) {
    try {
      return normalizeProjectPathForDispatch(NodeURL.fileURLToPath(trimmed));
    } catch {
      return null;
    }
  }
  if (isAbsolutePath(trimmed)) {
    return normalizeProjectPathForDispatch(trimmed);
  }
  return null;
}

/**
 * Matches Antigravity workspace URIs against registered T3 projects, picking the
 * longest (most specific) project root that equals or contains a workspace path.
 */
export function matchAntigravityWorkspaceToProject<
  P extends Pick<ProjectStore.ProjectRow, "projectId" | "workspaceRoot"> & {
    readonly deletedAt?: string | null;
  },
>(
  workspaceUris: ReadonlyArray<string>,
  projects: ReadonlyArray<P>,
): AntigravityWorkspaceProjectMatch<P> | null {
  const activeProjects = projects.filter((project) => project.deletedAt == null);
  if (activeProjects.length === 0 || workspaceUris.length === 0) return null;

  let best: {
    readonly project: P;
    readonly workspacePath: string;
    readonly rootLength: number;
  } | null = null;

  for (const uri of workspaceUris) {
    const workspacePath = resolveAntigravityWorkspacePath(uri);
    if (workspacePath === null) continue;
    for (const project of activeProjects) {
      if (!isSameOrInsideProjectPath(project.workspaceRoot, workspacePath)) continue;
      const rootLength = normalizeProjectPathForComparison(project.workspaceRoot).length;
      if (
        best === null ||
        rootLength > best.rootLength ||
        (rootLength === best.rootLength && project.projectId < best.project.projectId)
      ) {
        best = { project, workspacePath, rootLength };
      }
    }
  }

  return best === null ? null : { project: best.project, workspacePath: best.workspacePath };
}

export function isAntigravitySessionActive(
  summary: Pick<AntigravityTrajectorySummary, "daemon" | "status" | "hasWaitingSteps">,
): boolean {
  return (
    summary.daemon !== undefined &&
    (ACTIVE_CASCADE_STATUSES.has(summary.status) || summary.hasWaitingSteps)
  );
}

function resolveAntigravitySessionTitle(
  summary: Pick<AntigravityTrajectorySummary, "title" | "summary">,
): string {
  const raw = (summary.title || summary.summary || "").replace(/\s+/g, " ").trim();
  if (raw.length === 0) return DEFAULT_ANTIGRAVITY_CLI_TITLE;
  if (raw.length <= MAX_TITLE_LENGTH) return raw;
  return `${raw.slice(0, MAX_TITLE_LENGTH - 1).trimEnd()}…`;
}

function isDefaultOrStaleAntigravityTitle(
  currentTitle: string,
  lastSyncedTitle: string | undefined,
): boolean {
  const normalized = currentTitle.trim().toLowerCase();
  return (
    normalized.length === 0 ||
    DEFAULT_OR_PLACEHOLDER_TITLES.has(normalized) ||
    (lastSyncedTitle !== undefined && currentTitle === lastSyncedTitle)
  );
}

export function antigravitySyncThreadId(input: {
  readonly instanceId: ProviderInstanceId;
  readonly cascadeId: string;
}): ThreadId {
  return IdAllocator.deriveThreadFromProviderThread({
    driver: ANTIGRAVITY_DRIVER,
    providerInstanceId: input.instanceId,
    nativeThreadId: input.cascadeId,
  });
}

function safeDateTime(value: string | undefined, fallback: DateTime.Utc): DateTime.Utc {
  if (value === undefined || value.trim().length === 0) return fallback;
  try {
    return DateTime.makeUnsafe(value);
  } catch {
    return fallback;
  }
}

function resolveModelForProject(
  settings: ServerSettings,
  project: ProjectStore.ProjectRow,
  instanceId: ProviderInstanceId,
): string {
  if (project.defaultModelSelection?.instanceId === instanceId) {
    return project.defaultModelSelection.model;
  }
  if (settings.defaultModelSelection?.instanceId === instanceId) {
    return settings.defaultModelSelection.model;
  }
  return DEFAULT_MODEL_BY_PROVIDER[ANTIGRAVITY_DRIVER] ?? DEFAULT_MODEL;
}

function resolveRuntimeModeForProject(
  settings: ServerSettings,
  project: ProjectStore.ProjectRow,
  ceiling: RuntimeMode | undefined,
): RuntimeMode {
  if (ceiling === undefined) return DEFAULT_RUNTIME_MODE;
  const mode = resolveProjectSettings(settings, project.projectId, project).settings
    .defaultRuntimeMode;
  return isRuntimeModeAbove(mode, ceiling) ? ceiling : mode;
}

export const makeAntigravityCliLiveSyncService = Effect.fn(
  "AntigravityCliLiveSync.makeAntigravityCliLiveSyncService",
)(function* (options: AntigravityCliLiveSyncOptions = {}) {
  const settingsService = yield* ServerSettingsService.ServerSettingsService;
  const projectStore = yield* ProjectStore.ProjectStoreV2;
  const orchestrator = yield* Orchestrator.OrchestratorV2;
  const eventSink = yield* EventSink.EventSinkV2;
  const idAllocator = yield* IdAllocator.IdAllocatorV2;
  const threadCommands = yield* ThreadCommandExecutor.ThreadCommandExecutor;
  const continuationRequests = yield* ProviderContinuationRequests.ProviderContinuationRequests;
  const sql = yield* SqlClient.SqlClient;

  const listSessions = options.listSessions ?? listLiveAndRecentAntigravitySessions;
  const fetchSteps = options.fetchSteps ?? getCascadeTrajectorySteps;
  const extractHistory = options.extractHistory ?? extractHistoryMessagesFromSteps;
  const cliDataDir = options.cliDataDir ?? resolveAntigravityCliDataDir();
  const ceiling = settingsService.managedPolicy?.limits?.maxRuntimeMode;

  const syncLock = yield* Semaphore.make(1);
  const inFlightContinuations = new Map<ThreadId, InFlightContinuationOffer>();
  const lastSyncedTitleByThread = new Map<ThreadId, string>();

  const findNativeOwner = Effect.fn("AntigravityCliLiveSync.findNativeOwner")(function* (input: {
    readonly instanceId: ProviderInstanceId;
    readonly cascadeId: string;
  }) {
    const rows = yield* sql<{
      readonly thread_id: string;
      readonly provider_thread_id: string;
      readonly deleted_at: string | null;
    }>`
      SELECT provider.thread_id, provider.provider_thread_id, thread.deleted_at
      FROM orchestration_v2_projection_provider_threads AS provider
      JOIN orchestration_v2_projection_threads AS thread ON thread.thread_id = provider.thread_id
      WHERE provider.driver = ${ANTIGRAVITY_DRIVER}
        AND provider.provider_instance_id = ${input.instanceId}
        -- Must match Migration 164's index expression or SQLite scans every provider thread.
        AND (
          CASE
            WHEN json_valid(provider.payload_json)
              THEN json_extract(provider.payload_json, '$.nativeThreadRef.nativeId')
          END
        ) = ${input.cascadeId}
      ORDER BY (thread.deleted_at IS NOT NULL) ASC, thread.updated_at DESC
      LIMIT 1
    `.pipe(NodeSqliteClient.readOnly);
    const row = rows[0];
    if (row === undefined) return null;
    return {
      threadId: ThreadId.make(row.thread_id),
      providerThreadId: ProviderThreadId.make(row.provider_thread_id),
      deleted: row.deleted_at !== null,
    };
  });

  const maybeUpdateThreadTitle = Effect.fn("AntigravityCliLiveSync.maybeUpdateThreadTitle")(
    function* (threadId: ThreadId, summary: AntigravityTrajectorySummary) {
      const nextTitle = resolveAntigravitySessionTitle(summary);
      if (nextTitle === DEFAULT_ANTIGRAVITY_CLI_TITLE) return false;
      return yield* threadCommands.withLock(
        threadId,
        Effect.gen(function* () {
          const existing = yield* Effect.option(orchestrator.getThreadRecords(threadId, []));
          if (Option.isNone(existing)) return false;
          const thread = existing.value.thread;
          if (thread.deletedAt !== null) return false;
          if (thread.title === nextTitle) {
            lastSyncedTitleByThread.set(threadId, nextTitle);
            return false;
          }
          if (thread.titleRenamed === true) return false;
          if (
            !isDefaultOrStaleAntigravityTitle(thread.title, lastSyncedTitleByThread.get(threadId))
          ) {
            return false;
          }
          const now = yield* DateTime.now;
          const eventId = yield* idAllocator.allocate.event({ threadId });
          yield* eventSink.write({
            events: [
              {
                id: eventId,
                type: "thread.metadata-updated",
                threadId,
                providerInstanceId: thread.providerInstanceId,
                occurredAt: now,
                payload: {
                  ...thread,
                  title: nextTitle,
                  updatedAt: now,
                },
              },
            ],
          });
          lastSyncedTitleByThread.set(threadId, nextTitle);
          return true;
        }),
      );
    },
  );

  const maybeAttachLiveTurn = Effect.fn("AntigravityCliLiveSync.maybeAttachLiveTurn")(
    function* (input: {
      readonly threadId: ThreadId;
      readonly fallbackProviderThreadId: ProviderThreadId;
      readonly instanceId: ProviderInstanceId;
      readonly summary: AntigravityTrajectorySummary;
    }) {
      const { threadId, fallbackProviderThreadId, instanceId, summary } = input;
      if (!isAntigravitySessionActive(summary)) {
        inFlightContinuations.delete(threadId);
        return false;
      }

      const recordsOption = yield* Effect.option(
        orchestrator.getThreadRecords(threadId, ["runs", "providerThreads"]),
      );
      if (Option.isNone(recordsOption)) return false;
      const { thread, runs, providerThreads } = recordsOption.value;
      if (thread.deletedAt !== null || thread.archivedAt !== null) {
        inFlightContinuations.delete(threadId);
        return false;
      }

      const hasActiveRun = runs.some(
        (run) => !ThreadManagementService.isTerminalRunStatus(run.status),
      );
      if (hasActiveRun) {
        const existing = inFlightContinuations.get(threadId);
        if (existing !== undefined) {
          existing.observedActiveRun = true;
        }
        return false;
      }

      const existingOffer = inFlightContinuations.get(threadId);
      if (existingOffer !== undefined) {
        const priorRunEnded =
          existingOffer.observedActiveRun || runs.length > existingOffer.offeredAtRunCount;
        const sessionAdvanced =
          summary.stepCount > existingOffer.stepCount ||
          (summary.lastUserInputStepIndex !== undefined &&
            summary.lastUserInputStepIndex !== existingOffer.lastUserInputStepIndex);
        if (!priorRunEnded || !sessionAdvanced) {
          return false;
        }
      }

      const matchedProviderThread = providerThreads.find(
        (candidate) =>
          candidate.driver === ANTIGRAVITY_DRIVER &&
          candidate.providerInstanceId === instanceId &&
          candidate.nativeThreadRef?.nativeId === summary.cascadeId,
      );
      const providerThreadId =
        matchedProviderThread?.id ?? thread.activeProviderThreadId ?? fallbackProviderThreadId;

      const offerToken: InFlightContinuationOffer = {
        offeredAtRunCount: runs.length,
        stepCount: summary.stepCount,
        lastUserInputStepIndex: summary.lastUserInputStepIndex,
        observedActiveRun: false,
      };
      inFlightContinuations.set(threadId, offerToken);

      const clearIfCurrent = () =>
        Effect.sync(() => {
          if (inFlightContinuations.get(threadId) === offerToken) {
            inFlightContinuations.delete(threadId);
          }
        });

      yield* continuationRequests.offer({
        threadId,
        providerThreadId,
        driver: ANTIGRAVITY_DRIVER,
        detail: "Live Antigravity CLI turn",
        delivery: "adapter_buffered",
        notification: {
          source: { kind: "background_task" },
          outcome: "updated",
          summary: "Live Antigravity CLI session active",
        },
        clearIfCurrent,
        onRunEndedWithoutStarting: clearIfCurrent,
      });
      return true;
    },
  );

  const syncAntigravitySession = Effect.fn("AntigravityCliLiveSync.syncAntigravitySession")(
    function* (input: {
      readonly summary: AntigravityTrajectorySummary;
      readonly instanceId: ProviderInstanceId;
      readonly settings: ServerSettings;
      readonly projects: ReadonlyArray<ProjectStore.ProjectRow>;
      readonly activeThreadIdsThisTick: Set<ThreadId>;
    }) {
      const { summary, instanceId, settings, projects, activeThreadIdsThisTick } = input;
      const active = isAntigravitySessionActive(summary);
      let materialized = false;
      let titleUpdated = false;
      let continuationOffered = false;

      let owner = yield* findNativeOwner({ instanceId, cascadeId: summary.cascadeId });
      if (owner?.deleted) {
        return { materialized, titleUpdated, continuationOffered };
      }

      let threadId: ThreadId;
      let providerThreadId: ProviderThreadId;

      if (owner !== null) {
        threadId = owner.threadId;
        providerThreadId = owner.providerThreadId;
        titleUpdated = yield* maybeUpdateThreadTitle(threadId, summary);
      } else {
        const matched = matchAntigravityWorkspaceToProject(summary.workspaceUris, projects);
        if (matched === null) {
          return { materialized, titleUpdated, continuationOffered };
        }
        if (
          !resolveProjectProviderInstanceEnabled(settings, matched.project.projectId, instanceId)
        ) {
          return { materialized, titleUpdated, continuationOffered };
        }

        threadId = antigravitySyncThreadId({ instanceId, cascadeId: summary.cascadeId });
        providerThreadId = idAllocator.derive.providerThread({
          driver: ANTIGRAVITY_DRIVER,
          providerInstanceId: instanceId,
          nativeThreadId: summary.cascadeId,
        });

        const existingDerived = yield* Effect.option(orchestrator.getThreadRecords(threadId, []));
        if (Option.isSome(existingDerived)) {
          if (existingDerived.value.thread.deletedAt !== null) {
            return { materialized, titleUpdated, continuationOffered };
          }
          titleUpdated = yield* maybeUpdateThreadTitle(threadId, summary);
        } else {
          const now = yield* DateTime.now;
          const createdAt = safeDateTime(summary.createdTime, now);
          const updatedAt = safeDateTime(
            summary.lastModifiedTime ?? summary.lastUserInputTime ?? summary.createdTime,
            createdAt,
          );
          const title = resolveAntigravitySessionTitle(summary);
          const model = resolveModelForProject(settings, matched.project, instanceId);
          const runtimeMode = resolveRuntimeModeForProject(settings, matched.project, ceiling);

          let historyMessages: ReadonlyArray<ImportedHistory.ImportedHistoryMessage> = [];
          if (summary.daemon !== undefined) {
            const daemon = summary.daemon;
            const steps = yield* Effect.tryPromise({
              try: (signal) =>
                fetchSteps(daemon, summary.cascadeId, 0, INITIAL_HISTORY_STEP_LIMIT, signal),
              catch: (cause) =>
                new AntigravityCliLiveSyncError({ operation: "fetch-initial-steps", cause }),
            }).pipe(
              Effect.catch((cause) =>
                Effect.logWarning(
                  "orchestration-v2.antigravity-cli-sync.fetch-initial-steps-failed",
                  {
                    cascadeId: summary.cascadeId,
                    cause,
                  },
                ).pipe(Effect.as([] as ReadonlyArray<AntigravityCortexStep>)),
              ),
            );
            historyMessages = extractHistory(steps)
              .filter((message) => message.text.trim().length > 0)
              .map((message) => ({
                role: message.role,
                text: message.text,
                createdAt: DateTime.formatIso(safeDateTime(message.createdAt, createdAt)),
              }));
          }

          const appThread: OrchestrationV2AppThread = {
            createdBy: "system",
            creationSource: "server",
            id: threadId,
            projectId: matched.project.projectId,
            title,
            providerInstanceId: instanceId,
            modelSelection: { instanceId, model },
            runtimeMode,
            interactionMode: DEFAULT_PROVIDER_INTERACTION_MODE,
            branch: null,
            worktreePath: null,
            linkedPullRequest: null,
            branchPullRequest: null,
            activeProviderThreadId: providerThreadId,
            historyOrigin: "v1_import",
            lineage: {
              parentThreadId: null,
              relationshipToParent: null,
              rootThreadId: threadId,
            },
            forkedFrom: null,
            createdAt,
            updatedAt,
            archivedAt: null,
            settledOverride: active ? null : "settled",
            settledAt: active ? null : updatedAt,
            unsettledAt: null,
            snoozedUntil: null,
            snoozedAt: null,
            pinnedAt: null,
            pinOrderKey: null,
            activeOrderKey: null,
            lastVisitedAt: null,
            deletedAt: null,
          };

          const providerThread: OrchestrationV2ProviderThread = {
            id: providerThreadId,
            driver: ANTIGRAVITY_DRIVER,
            providerInstanceId: instanceId,
            providerSessionId: null,
            appThreadId: threadId,
            ownerNodeId: null,
            nativeThreadRef: {
              driver: ANTIGRAVITY_DRIVER,
              nativeId: summary.cascadeId,
              strength: "strong",
            },
            nativeConversationHeadRef: null,
            status: "idle",
            firstRunOrdinal: null,
            lastRunOrdinal: null,
            handoffIds: [],
            forkedFrom: null,
            contextUsage: null,
            pendingBackgroundTasks: [],
            createdAt,
            updatedAt,
          };

          const events: ReadonlyArray<OrchestrationV2DomainEvent> = [
            {
              id: EventId.make(`${ANTIGRAVITY_CLI_SYNC_EVENT_PREFIX}:thread:${threadId}:created`),
              type: "thread.created",
              threadId,
              providerInstanceId: instanceId,
              occurredAt: createdAt,
              payload: appThread,
            },
            ...historyMessages.flatMap((message, index) =>
              ImportedHistory.importedMessageEvents({
                prefix: ANTIGRAVITY_CLI_SYNC_EVENT_PREFIX,
                threadId,
                index,
                message,
              }),
            ),
            {
              id: EventId.make(
                `${ANTIGRAVITY_CLI_SYNC_EVENT_PREFIX}:provider-thread:${providerThreadId}`,
              ),
              type: "provider-thread.updated",
              threadId,
              driver: ANTIGRAVITY_DRIVER,
              providerInstanceId: instanceId,
              occurredAt: updatedAt,
              payload: providerThread,
            },
          ];

          const committed = yield* eventSink.write({
            unlessNativeThreadOwned: providerThread,
            events,
          });
          if (committed.length > 0) {
            materialized = true;
            lastSyncedTitleByThread.set(threadId, title);
          } else {
            owner = yield* findNativeOwner({ instanceId, cascadeId: summary.cascadeId });
            if (owner === null || owner.deleted) {
              return { materialized, titleUpdated, continuationOffered };
            }
            threadId = owner.threadId;
            providerThreadId = owner.providerThreadId;
            titleUpdated = yield* maybeUpdateThreadTitle(threadId, summary);
          }
        }
      }

      if (active) {
        activeThreadIdsThisTick.add(threadId);
        continuationOffered = yield* maybeAttachLiveTurn({
          threadId,
          fallbackProviderThreadId: providerThreadId,
          instanceId,
          summary,
        });
      } else {
        inFlightContinuations.delete(threadId);
      }

      return { materialized, titleUpdated, continuationOffered };
    },
  );

  const syncOnce: Effect.Effect<AntigravityCliLiveSyncTickResult> = syncLock.withPermits(1)(
    Effect.gen(function* () {
      const settings = yield* settingsService.getSettings;
      const enabled = findEnabledAntigravityInstance(settings);
      if (enabled === null) {
        inFlightContinuations.clear();
        return {
          skippedReason: "no-enabled-instance" as const,
          syncedSessions: 0,
          materializedThreads: 0,
          updatedTitles: 0,
          offeredContinuations: 0,
        };
      }

      const projects = yield* projectStore.list();
      if (projects.length === 0) {
        inFlightContinuations.clear();
        return {
          skippedReason: "no-projects" as const,
          syncedSessions: 0,
          materializedThreads: 0,
          updatedTitles: 0,
          offeredContinuations: 0,
        };
      }

      const sessions = yield* Effect.tryPromise({
        try: () =>
          listSessions({
            cliDataDir,
            ...(options.limit === undefined ? {} : { limit: options.limit }),
            ...(options.maxAgeMs === undefined ? {} : { maxAgeMs: options.maxAgeMs }),
          }),
        catch: (cause) => new AntigravityCliLiveSyncError({ operation: "list-sessions", cause }),
      });

      const activeThreadIdsThisTick = new Set<ThreadId>();
      let materializedThreads = 0;
      let updatedTitles = 0;
      let offeredContinuations = 0;

      for (const summary of sessions) {
        const result = yield* syncAntigravitySession({
          summary,
          instanceId: enabled.instanceId,
          settings,
          projects,
          activeThreadIdsThisTick,
        }).pipe(
          Effect.catchCause((cause) =>
            Effect.logWarning("orchestration-v2.antigravity-cli-sync.session-sync-failed", {
              cascadeId: summary.cascadeId,
              cause,
            }).pipe(
              Effect.as({
                materialized: false,
                titleUpdated: false,
                continuationOffered: false,
              }),
            ),
          ),
        );
        if (result.materialized) materializedThreads += 1;
        if (result.titleUpdated) updatedTitles += 1;
        if (result.continuationOffered) offeredContinuations += 1;
      }

      for (const trackedThreadId of inFlightContinuations.keys()) {
        if (!activeThreadIdsThisTick.has(trackedThreadId)) {
          inFlightContinuations.delete(trackedThreadId);
        }
      }

      return {
        syncedSessions: sessions.length,
        materializedThreads,
        updatedTitles,
        offeredContinuations,
      };
    }).pipe(
      Effect.catchCause((cause) =>
        Effect.logWarning("orchestration-v2.antigravity-cli-sync.tick-failed", { cause }).pipe(
          Effect.as({
            syncedSessions: 0,
            materializedThreads: 0,
            updatedTitles: 0,
            offeredContinuations: 0,
          }),
        ),
      ),
    ),
  );

  return {
    cliDataDir,
    syncOnce,
    syncAntigravitySession,
  };
});

function startDaemonDirectoryWatcher(input: {
  readonly cliDataDir: string;
  readonly onChange: () => void;
}): Effect.Effect<boolean, never, Scope.Scope> {
  return Effect.acquireRelease(
    Effect.sync(() => {
      const daemonDir = NodePath.join(input.cliDataDir, "daemon");
      let watcher: NodeFS.FSWatcher | undefined;

      const tryWatch = (directory: string): NodeFS.FSWatcher | undefined => {
        try {
          if (!NodeFS.existsSync(directory)) return undefined;
          const handle = NodeFS.watch(directory, () => {
            input.onChange();
          });
          handle.on("error", () => {
            try {
              handle.close();
            } catch {
              // Ignore best-effort close failures.
            }
          });
          return handle;
        } catch {
          return undefined;
        }
      };

      watcher = tryWatch(daemonDir) ?? tryWatch(input.cliDataDir);
      return {
        attached: watcher !== undefined,
        close: () => {
          if (watcher !== undefined) {
            try {
              watcher.close();
            } catch {
              // Ignore best-effort close failures.
            }
            watcher = undefined;
          }
        },
      };
    }),
    (handle) => Effect.sync(() => handle.close()),
  ).pipe(Effect.map((handle) => handle.attached));
}

export const layerWith = (options: AntigravityCliLiveSyncOptions = {}) =>
  Layer.effectDiscard(
    Effect.gen(function* () {
      const scope = yield* Scope.Scope;
      const service = yield* makeAntigravityCliLiveSyncService(options);
      const triggers = yield* Queue.sliding<void>(1);
      const watchEvents = yield* Queue.sliding<void>(1);
      const requestTick = Queue.offer(triggers, undefined).pipe(Effect.asVoid);
      const pollInterval = options.pollInterval ?? DEFAULT_POLL_INTERVAL;
      const initialDelay = options.initialDelay ?? DEFAULT_INITIAL_DELAY;
      const watchDebounce = options.watchDebounce ?? DEFAULT_WATCH_DEBOUNCE;
      const enableFsWatch = options.enableFsWatch ?? true;

      let watcherStarted = false;
      const maybeStartWatcher = (tickResult: AntigravityCliLiveSyncTickResult) => {
        if (
          !enableFsWatch ||
          watcherStarted ||
          tickResult.skippedReason === "no-enabled-instance"
        ) {
          return Effect.void;
        }
        return startDaemonDirectoryWatcher({
          cliDataDir: service.cliDataDir,
          onChange: () => {
            Queue.offerUnsafe(watchEvents, undefined);
          },
        }).pipe(
          Effect.provideService(Scope.Scope, scope),
          Effect.tap((attached) =>
            Effect.sync(() => {
              if (attached) watcherStarted = true;
            }),
          ),
          Effect.asVoid,
        );
      };

      if (enableFsWatch) {
        yield* forkParked(
          Stream.fromQueue(watchEvents).pipe(
            Stream.debounce(watchDebounce),
            Stream.runForEach(() => requestTick),
          ),
        );
      }

      yield* forkParked(
        Queue.take(triggers).pipe(
          Effect.flatMap(() => service.syncOnce),
          Effect.flatMap(maybeStartWatcher),
          Effect.catchCause((cause) =>
            Effect.logWarning("orchestration-v2.antigravity-cli-sync.loop-failed", { cause }),
          ),
          Effect.forever,
        ),
      );

      yield* forkParked(
        Effect.sleep(initialDelay).pipe(
          Effect.andThen(requestTick),
          Effect.andThen(Effect.repeat(requestTick, Schedule.spaced(pollInterval))),
          Effect.asVoid,
        ),
      );
    }),
  );

export const layer = layerWith();
