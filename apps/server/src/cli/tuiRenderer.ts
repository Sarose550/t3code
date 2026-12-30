import type {
  MessageId,
  PlanId,
  ProjectId,
  ThreadId,
  TurnItemId,
} from "@t3tools/contracts/baseSchemas";
import type { ModelSelection } from "@t3tools/contracts/modelSelection";
import type { OrchestrationProjectShell } from "@t3tools/contracts/orchestrationProject";
import {
  applyOrchestrationV2ThreadVisit,
  isListedThreadLineage,
  isQueuedProviderThreadPlaceholder,
  type OrchestrationV2AppThread,
  type OrchestrationV2DomainEvent,
  type OrchestrationV2Run,
  type OrchestrationV2RuntimeRequest,
  type OrchestrationV2ShellStreamItem,
  type OrchestrationV2ThreadProjection,
  type OrchestrationV2ThreadShell,
  type OrchestrationV2ThreadShellPatch,
  type OrchestrationV2ThreadStreamItem,
  type OrchestrationV2ThreadTextDelta,
  type OrchestrationV2TurnItem,
  type OrchestrationV2UserInputQuestion,
} from "@t3tools/contracts/orchestrationV2";
import type {
  ProviderApprovalOption,
  ProviderInteractionMode,
  ProviderRequestKind,
  ProviderUserInputAnswers,
  RuntimeMode,
} from "@t3tools/contracts/providerPolicy";
import type { ServerProvider } from "@t3tools/contracts/server";
import {
  restoreSnapshotBodies,
  restoreSubagentBodies,
  restoreTurnItemBodies,
  type DedupedBodySource,
} from "@t3tools/shared/orchestrationV2DedupedBodies";
import {
  createOrchestrationV2TurnItemVisibility,
  isOrchestrationV2TurnItemVisible,
  withPreviousProviderTurnUsage,
} from "@t3tools/shared/orchestrationV2Timeline";
import * as DateTime from "effect/DateTime";

export const ANSI = {
  reset: "\x1b[0m",
  bold: "\x1b[1m",
  dim: "\x1b[2m",
  italic: "\x1b[3m",
  underline: "\x1b[4m",
  red: "\x1b[31m",
  green: "\x1b[32m",
  yellow: "\x1b[33m",
  blue: "\x1b[34m",
  magenta: "\x1b[35m",
  cyan: "\x1b[36m",
  white: "\x1b[37m",
  gray: "\x1b[90m",
  brightRed: "\x1b[91m",
  brightGreen: "\x1b[92m",
  brightYellow: "\x1b[93m",
  brightMagenta: "\x1b[95m",
  brightCyan: "\x1b[96m",
} as const;

const ANSI_ESCAPE_PATTERN = /\x1b\[[0-9;]*m/g;

export function stripAnsi(text: string): string {
  return text.replaceAll(ANSI_ESCAPE_PATTERN, "");
}

const ACTIVE_RUN_STATUSES: ReadonlySet<OrchestrationV2Run["status"]> = new Set([
  "preparing",
  "starting",
  "running",
  "waiting",
]);

const BUSY_SHELL_STATUSES: ReadonlySet<OrchestrationV2ThreadShell["status"]> = new Set([
  "preparing",
  "queued",
  "starting",
  "running",
  "waiting",
]);

export interface TuiShellState {
  readonly snapshotSequence: number;
  readonly projects: ReadonlyArray<OrchestrationProjectShell>;
  readonly threads: ReadonlyArray<OrchestrationV2ThreadShell>;
  readonly synchronized: boolean;
}

export function emptyShellState(): TuiShellState {
  return {
    snapshotSequence: 0,
    projects: [],
    threads: [],
    synchronized: false,
  };
}

function upsertById<T extends { readonly id: unknown }>(
  items: ReadonlyArray<T>,
  item: T,
): ReadonlyArray<T> {
  const index = items.findIndex((existing) => existing.id === item.id);
  if (index === -1) return [...items, item];
  const next = items.slice();
  next[index] = item;
  return next;
}

function removeById<T extends { readonly id: unknown }>(
  items: ReadonlyArray<T>,
  id: unknown,
): ReadonlyArray<T> {
  const index = items.findIndex((existing) => existing.id === id);
  if (index === -1) return items;
  return [...items.slice(0, index), ...items.slice(index + 1)];
}

function applyThreadShellPatch(
  existing: OrchestrationV2ThreadShell,
  patch: OrchestrationV2ThreadShellPatch,
): OrchestrationV2ThreadShell {
  const next: Record<string, unknown> = { ...existing };
  const patchRecord = patch as Readonly<Record<string, unknown>>;
  for (const key in patchRecord) {
    if (!Object.hasOwn(patchRecord, key)) continue;
    const value = patchRecord[key];
    if (value !== undefined) {
      next[key] = value;
    }
  }
  return next as OrchestrationV2ThreadShell;
}

export function applyShellStreamItem(
  state: TuiShellState,
  item: OrchestrationV2ShellStreamItem,
): TuiShellState {
  switch (item.kind) {
    case "snapshot":
      return {
        snapshotSequence: item.snapshot.snapshotSequence,
        projects: item.snapshot.projects,
        threads: item.snapshot.threads,
        synchronized: state.synchronized,
      };
    case "synchronized":
      return {
        ...state,
        synchronized: true,
        ...(item.throughSequence === undefined
          ? {}
          : { snapshotSequence: Math.max(state.snapshotSequence, item.throughSequence) }),
      };
    case "snapshot-required":
      return state;
    case "cursor":
      if (item.sequence <= state.snapshotSequence) return state;
      return { ...state, snapshotSequence: item.sequence };
    case "project.updated":
      if (item.sequence <= state.snapshotSequence) return state;
      return {
        ...state,
        snapshotSequence: item.sequence,
        projects: upsertById(state.projects, item.project),
      };
    case "project.removed":
      if (item.sequence <= state.snapshotSequence) return state;
      return {
        ...state,
        snapshotSequence: item.sequence,
        projects: removeById(state.projects, item.projectId),
      };
    case "thread.updated":
      if (item.sequence <= state.snapshotSequence) return state;
      return {
        ...state,
        snapshotSequence: item.sequence,
        threads:
          item.location === "active"
            ? upsertById(state.threads, item.thread)
            : removeById(state.threads, item.thread.id),
      };
    case "thread.patched": {
      if (item.sequence <= state.snapshotSequence) return state;
      if (item.location !== "active") {
        return {
          ...state,
          snapshotSequence: item.sequence,
          threads: removeById(state.threads, item.threadId),
        };
      }
      const existingIndex = state.threads.findIndex((thread) => thread.id === item.threadId);
      if (existingIndex === -1) {
        return { ...state, snapshotSequence: item.sequence };
      }
      const nextThreads = state.threads.slice();
      nextThreads[existingIndex] = applyThreadShellPatch(state.threads[existingIndex]!, item.patch);
      return {
        ...state,
        snapshotSequence: item.sequence,
        threads: nextThreads,
      };
    }
    case "thread.removed":
      if (item.sequence <= state.snapshotSequence) return state;
      return {
        ...state,
        snapshotSequence: item.sequence,
        threads: removeById(state.threads, item.threadId),
      };
  }
}

export interface SelectPickerThreadsOptions {
  readonly projectId?: ProjectId;
  readonly query?: string;
  readonly includeSubagents?: boolean;
}

export function selectPickerThreads(
  shell: TuiShellState,
  options: SelectPickerThreadsOptions = {},
): ReadonlyArray<OrchestrationV2ThreadShell> {
  const projectById = new Map(shell.projects.map((project) => [project.id, project] as const));
  const query = options.query?.trim().toLowerCase() ?? "";
  return shell.threads
    .filter((thread) => {
      if (thread.deletedAt !== null || thread.archivedAt !== null) return false;
      if (options.includeSubagents !== true && !isListedThreadLineage(thread.lineage)) {
        return false;
      }
      if (options.projectId !== undefined && thread.projectId !== options.projectId) {
        return false;
      }
      if (query.length === 0) return true;
      const projectTitle = projectById.get(thread.projectId)?.title ?? "";
      const haystack = [
        thread.title,
        thread.id,
        thread.providerInstanceId,
        thread.modelSelection.model,
        thread.branch ?? "",
        projectTitle,
      ]
        .join(" ")
        .toLowerCase();
      return haystack.includes(query);
    })
    .toSorted(
      (left, right) =>
        DateTime.toEpochMillis(right.updatedAt) - DateTime.toEpochMillis(left.updatedAt) ||
        left.id.localeCompare(right.id),
    );
}

export interface TuiThreadState {
  readonly projection: OrchestrationV2ThreadProjection | null;
  readonly lastSequence: number;
  readonly synchronized: boolean;
  readonly needsResync: boolean;
}

export function emptyThreadState(): TuiThreadState {
  return {
    projection: null,
    lastSequence: 0,
    synchronized: false,
    needsResync: false,
  };
}

function latestBodies(projection: OrchestrationV2ThreadProjection): DedupedBodySource {
  return {
    messageText: (id) => projection.messages.findLast((message) => message.id === id)?.text,
    checkpointFiles: (id) =>
      projection.checkpoints.findLast((checkpoint) => checkpoint.id === id)?.files,
    subagent: (id) => projection.subagents.findLast((subagent) => subagent.id === id),
  };
}

function renumberVisibleItems(
  rows: OrchestrationV2ThreadProjection["visibleTurnItems"],
): OrchestrationV2ThreadProjection["visibleTurnItems"] {
  return rows.map((row, position) => (row.position === position ? row : { ...row, position }));
}

function removeVisibleItem(
  rows: OrchestrationV2ThreadProjection["visibleTurnItems"],
  sourceItemId: TurnItemId,
): OrchestrationV2ThreadProjection["visibleTurnItems"] {
  const index = rows.findIndex((row) => row.sourceItemId === sourceItemId);
  if (index === -1) return rows;
  return renumberVisibleItems([...rows.slice(0, index), ...rows.slice(index + 1)]);
}

function upsertVisibleTurnItem(
  projection: OrchestrationV2ThreadProjection,
  item: OrchestrationV2TurnItem,
): OrchestrationV2ThreadProjection["visibleTurnItems"] {
  const rows = projection.visibleTurnItems;
  const existingIndex = rows.findIndex((row) => row.sourceItemId === item.id);
  const nextRow = {
    position: 0,
    visibility: "local" as const,
    sourceThreadId: item.threadId,
    sourceItemId: item.id,
    item,
  };
  if (existingIndex !== -1) {
    const existing = rows[existingIndex]!;
    if (
      existing.visibility === "local" &&
      existing.sourceThreadId === item.threadId &&
      existing.item.ordinal === item.ordinal
    ) {
      const next = rows.slice();
      next[existingIndex] = { ...nextRow, position: existing.position };
      return next;
    }
  }
  const withoutExisting =
    existingIndex === -1
      ? rows
      : [...rows.slice(0, existingIndex), ...rows.slice(existingIndex + 1)];
  let insertion = withoutExisting.length;
  for (let index = 0; index < withoutExisting.length; index += 1) {
    const row = withoutExisting[index]!;
    if (
      row.visibility === "local" &&
      (row.item.ordinal > item.ordinal ||
        (row.item.ordinal === item.ordinal &&
          String(row.item.id).localeCompare(String(item.id)) > 0))
    ) {
      insertion = index;
      break;
    }
  }
  return renumberVisibleItems([
    ...withoutExisting.slice(0, insertion),
    nextRow,
    ...withoutExisting.slice(insertion),
  ]);
}

function recomputeVisibleTurnItems(
  projection: OrchestrationV2ThreadProjection,
): OrchestrationV2ThreadProjection["visibleTurnItems"] {
  const isVisible = createOrchestrationV2TurnItemVisibility({
    runs: projection.runs,
    attempts: projection.attempts,
    items: projection.turnItems,
  });
  let rows = renumberVisibleItems(
    projection.visibleTurnItems.filter((row) => row.visibility !== "local" || isVisible(row.item)),
  );
  for (const item of projection.turnItems) {
    if (
      item.type === "user_message" &&
      item.inputIntent === "queued_turn" &&
      isVisible(item) &&
      !rows.some((row) => row.sourceItemId === item.id)
    ) {
      rows = upsertVisibleTurnItem({ ...projection, visibleTurnItems: rows }, item);
    }
  }
  return rows;
}

function applyDomainEvent(
  projection: OrchestrationV2ThreadProjection,
  event: OrchestrationV2DomainEvent,
): OrchestrationV2ThreadProjection {
  if (event.threadId !== projection.thread.id) return projection;
  const base = event.cleanup === true ? projection : { ...projection, updatedAt: event.occurredAt };
  switch (event.type) {
    case "thread.created":
    case "thread.archived":
    case "thread.unarchived":
    case "thread.deleted":
    case "thread.settled":
    case "thread.unsettled":
    case "thread.snoozed":
    case "thread.unsnoozed":
    case "thread.auto-settle-set":
    case "thread.pinned":
    case "thread.unpinned":
    case "thread.pin-reordered":
    case "thread.metadata-updated":
    case "thread.runtime-mode-updated":
    case "thread.interaction-mode-updated":
    case "thread.model-selection-updated":
    case "thread.provider-switched":
    case "thread.guest-share-updated":
      return { ...base, thread: event.payload };
    case "thread.active-reordered":
    case "thread.pull-request-synced":
    case "thread.issue-synced":
      return { ...base, thread: event.payload, updatedAt: event.payload.updatedAt };
    case "thread.visited":
    case "thread.tags-updated":
    case "thread.tool-overrides-updated":
    case "thread.marked-unread":
      return { ...projection, thread: event.payload };
    case "thread.visit-recorded":
      return {
        ...projection,
        thread: applyOrchestrationV2ThreadVisit(projection.thread, event.payload),
      };
    case "thread.pull-request-link-updated":
      return projection;
    case "run.created":
    case "run.updated": {
      const known = base.runs.find((run) => run.id === event.payload.id);
      const run =
        event.payload.output === undefined && known?.output !== undefined
          ? { ...event.payload, output: known.output }
          : event.payload;
      const next = { ...base, runs: upsertById(base.runs, run) };
      return { ...next, visibleTurnItems: recomputeVisibleTurnItems(next) };
    }
    case "run.background-work-cancelled":
      return {
        ...base,
        runs: base.runs.map((run) =>
          run.id === event.payload.runId
            ? {
                ...run,
                restartCancelledBackgroundWork: event.payload.restartCancelledBackgroundWork,
              }
            : run,
        ),
      };
    case "run.output-submitted":
      return {
        ...base,
        runs: base.runs.map((run) =>
          run.id === event.payload.runId ? { ...run, output: event.payload.output } : run,
        ),
      };
    case "run-attempt.created":
    case "run-attempt.updated": {
      const next = { ...base, attempts: upsertById(base.attempts, event.payload) };
      return { ...next, visibleTurnItems: recomputeVisibleTurnItems(next) };
    }
    case "node.updated":
      return { ...base, nodes: upsertById(base.nodes, event.payload) };
    case "subagent.updated": {
      const previous = base.subagents.find((subagent) => subagent.id === event.payload.id);
      return {
        ...base,
        subagents: upsertById(base.subagents, restoreSubagentBodies(event.payload, previous)),
      };
    }
    case "provider-session.attached":
    case "provider-session.updated":
      return {
        ...projection,
        providerSessions: upsertById(projection.providerSessions, event.payload),
      };
    case "provider-session.detached":
      return {
        ...projection,
        providerSessions: projection.providerSessions.filter(
          (session) => session.id !== event.payload.providerSessionId,
        ),
      };
    case "provider-thread.updated":
      return {
        ...base,
        thread:
          event.payload.appThreadId === base.thread.id &&
          !isQueuedProviderThreadPlaceholder(event.payload)
            ? { ...base.thread, activeProviderThreadId: event.payload.id }
            : base.thread,
        providerThreads: upsertById(base.providerThreads, event.payload),
      };
    case "provider-turn.updated":
      return {
        ...base,
        providerTurns: upsertById(
          base.providerTurns,
          withPreviousProviderTurnUsage(base.providerTurns, event.payload),
        ),
      };
    case "runtime-request.updated":
      return {
        ...base,
        runtimeRequests: upsertById(base.runtimeRequests, event.payload),
      };
    case "message.updated":
      return { ...base, messages: upsertById(base.messages, event.payload) };
    case "plan.updated":
      return { ...base, plans: upsertById(base.plans, event.payload) };
    case "turn-item.updated": {
      const payload = restoreTurnItemBodies(event.payload, latestBodies(projection));
      const turnItems = upsertById(projection.turnItems, payload);
      const next = { ...base, turnItems };
      const visible = isOrchestrationV2TurnItemVisible({
        item: payload,
        runs: next.runs,
        attempts: next.attempts,
        items: next.turnItems,
      });
      return {
        ...next,
        visibleTurnItems: visible
          ? upsertVisibleTurnItem(next, payload)
          : removeVisibleItem(next.visibleTurnItems, payload.id),
      };
    }
    case "checkpoint-scope.created":
      return { ...base, checkpointScopes: upsertById(base.checkpointScopes, event.payload) };
    case "checkpoint.captured":
      return { ...base, checkpoints: upsertById(base.checkpoints, event.payload) };
    case "checkpoint.rollback-requested":
      return base;
    case "context-handoff.updated":
      return { ...base, contextHandoffs: upsertById(base.contextHandoffs, event.payload) };
    case "context-transfer.created":
    case "context-transfer.updated":
      return { ...base, contextTransfers: upsertById(base.contextTransfers, event.payload) };
  }
}

function applyTurnItemDelta(
  projection: OrchestrationV2ThreadProjection,
  input: {
    readonly id: TurnItemId;
    readonly expectedType: "any" | "assistant_message" | "proposed_plan";
    readonly expectedRecordId?: MessageId | PlanId;
    readonly offset: number;
    readonly chunk: string;
    readonly occurredAt: DateTime.Utc;
    readonly updatedAt: DateTime.Utc;
    readonly done?: true;
  },
): OrchestrationV2ThreadProjection | null {
  const index = projection.turnItems.findLastIndex((item) => item.id === input.id);
  if (index === -1) return null;
  const existing = projection.turnItems[index]!;
  if (
    existing.type !== "assistant_message" &&
    existing.type !== "reasoning" &&
    existing.type !== "proposed_plan"
  ) {
    return null;
  }
  if (input.expectedType !== "any" && existing.type !== input.expectedType) {
    return null;
  }
  if (
    input.expectedType === "assistant_message" &&
    existing.type === "assistant_message" &&
    existing.messageId !== input.expectedRecordId
  ) {
    return null;
  }
  if (
    input.expectedType === "proposed_plan" &&
    existing.type === "proposed_plan" &&
    existing.planId !== input.expectedRecordId
  ) {
    return null;
  }
  if (!existing.streaming || existing.status !== "running") return null;

  const previousText = existing.type === "proposed_plan" ? existing.markdown : existing.text;
  if (previousText.length !== input.offset) return null;

  const nextText = `${previousText}${input.chunk}`;
  const nextStatus = input.done === true ? ("completed" as const) : existing.status;
  const nextStreaming = input.done === true ? false : existing.streaming;
  const nextCompletedAt = input.done === true ? input.updatedAt : existing.completedAt;
  const nextItem: OrchestrationV2TurnItem =
    existing.type === "proposed_plan"
      ? {
          ...existing,
          status: nextStatus,
          streaming: nextStreaming,
          completedAt: nextCompletedAt,
          markdown: nextText,
          updatedAt: input.updatedAt,
        }
      : {
          ...existing,
          status: nextStatus,
          streaming: nextStreaming,
          completedAt: nextCompletedAt,
          text: nextText,
          updatedAt: input.updatedAt,
        };
  const turnItems = projection.turnItems.slice();
  turnItems[index] = nextItem;
  const next = { ...projection, updatedAt: input.occurredAt, turnItems };
  return {
    ...next,
    visibleTurnItems: upsertVisibleTurnItem(next, nextItem),
  };
}

function applyTextDelta(
  projection: OrchestrationV2ThreadProjection,
  delta: OrchestrationV2ThreadTextDelta,
): OrchestrationV2ThreadProjection | null {
  switch (delta.target) {
    case "message": {
      const index = projection.messages.findLastIndex((message) => message.id === delta.id);
      if (index === -1) return null;
      const existing = projection.messages[index]!;
      if (!existing.streaming || existing.text.length !== delta.offset) return null;
      const updatedAt = delta.updatedAt ?? delta.occurredAt;
      const messages = projection.messages.slice();
      messages[index] = {
        ...existing,
        text: `${existing.text}${delta.chunk}`,
        updatedAt,
        streaming: delta.done === true ? false : existing.streaming,
      };
      const nextProjection: OrchestrationV2ThreadProjection = {
        ...projection,
        updatedAt: delta.occurredAt,
        messages,
      };
      if (delta.mirrorItemId === undefined) return nextProjection;
      return applyTurnItemDelta(nextProjection, {
        id: delta.mirrorItemId,
        expectedType: "assistant_message",
        expectedRecordId: delta.id,
        offset: delta.offset,
        chunk: delta.chunk,
        occurredAt: delta.occurredAt,
        updatedAt: delta.mirrorUpdatedAt ?? updatedAt,
        ...(delta.done === true ? { done: true as const } : {}),
      });
    }
    case "turn-item":
      return applyTurnItemDelta(projection, {
        id: delta.id,
        expectedType: "any",
        offset: delta.offset,
        chunk: delta.chunk,
        occurredAt: delta.occurredAt,
        updatedAt: delta.updatedAt ?? delta.occurredAt,
        ...(delta.done === true ? { done: true as const } : {}),
      });
    case "plan": {
      const index = projection.plans.findLastIndex((plan) => plan.id === delta.id);
      if (index === -1) return null;
      const existing = projection.plans[index]!;
      if (
        existing.kind !== "proposed_plan" ||
        (existing.status !== "draft" && existing.status !== "active") ||
        existing.markdown.length !== delta.offset
      ) {
        return null;
      }
      const plans = projection.plans.slice();
      plans[index] = {
        ...existing,
        markdown: `${existing.markdown}${delta.chunk}`,
      };
      const nextProjection: OrchestrationV2ThreadProjection = {
        ...projection,
        updatedAt: delta.occurredAt,
        plans,
      };
      if (delta.mirrorItemId === undefined) return nextProjection;
      return applyTurnItemDelta(nextProjection, {
        id: delta.mirrorItemId,
        expectedType: "proposed_plan",
        expectedRecordId: delta.id,
        offset: delta.offset,
        chunk: delta.chunk,
        occurredAt: delta.occurredAt,
        updatedAt: delta.mirrorUpdatedAt ?? delta.occurredAt,
      });
    }
  }
}

export function applyThreadStreamItem(
  state: TuiThreadState,
  item: OrchestrationV2ThreadStreamItem,
): TuiThreadState {
  switch (item.kind) {
    case "synchronized":
      return { ...state, synchronized: true };
    case "snapshot": {
      let projection = item.projection;
      if (item.turnItemsOmitLocalVisible === true) {
        const localVisible = projection.visibleTurnItems
          .filter((row) => row.visibility === "local")
          .map((row) => row.item);
        projection = {
          ...projection,
          turnItems: [...localVisible, ...projection.turnItems],
        };
      }
      return {
        projection: restoreSnapshotBodies(projection),
        lastSequence: item.snapshotSequence,
        synchronized: state.synchronized,
        needsResync: false,
      };
    }
    case "unknown-event":
      return {
        ...state,
        lastSequence: Math.max(state.lastSequence, item.sequence),
      };
    case "event": {
      if (state.projection === null || item.sequence <= state.lastSequence) {
        return state;
      }
      return {
        ...state,
        projection: applyDomainEvent(state.projection, item.event),
        lastSequence: item.sequence,
      };
    }
    case "text-delta": {
      if (state.projection === null || item.sequence <= state.lastSequence) {
        return state;
      }
      const updated = applyTextDelta(state.projection, item);
      if (updated === null) {
        return {
          ...state,
          lastSequence: item.sequence,
          needsResync: true,
        };
      }
      return {
        ...state,
        projection: updated,
        lastSequence: item.sequence,
      };
    }
  }
}

export interface TuiPendingInteraction {
  readonly request: OrchestrationV2RuntimeRequest;
  readonly kind: "approval" | "user_input" | "other";
  readonly turnItemId?: TurnItemId;
  readonly requestKind?: ProviderRequestKind;
  readonly prompt?: string;
  readonly reason?: string;
  readonly appName?: string;
  readonly options?: ReadonlyArray<ProviderApprovalOption>;
  readonly questions?: ReadonlyArray<OrchestrationV2UserInputQuestion>;
  readonly responseMode?: "message";
}

export function getPendingRuntimeRequests(
  state: TuiThreadState,
): ReadonlyArray<TuiPendingInteraction> {
  const projection = state.projection;
  if (projection === null) return [];
  const allItems =
    projection.turnItems.length > 0
      ? projection.turnItems
      : projection.visibleTurnItems.map((row) => row.item);
  const interactions: Array<TuiPendingInteraction> = [];
  for (const request of projection.runtimeRequests) {
    if (request.status !== "pending") continue;
    const matchedItem = allItems.findLast(
      (item) =>
        (item.type === "approval_request" || item.type === "user_input_request") &&
        item.requestId === request.id,
    );
    if (matchedItem?.type === "approval_request") {
      interactions.push({
        request,
        kind: "approval",
        turnItemId: matchedItem.id,
        requestKind: matchedItem.requestKind,
        ...(matchedItem.prompt === undefined ? {} : { prompt: matchedItem.prompt }),
        ...(matchedItem.reason === undefined ? {} : { reason: matchedItem.reason }),
        ...(matchedItem.appName === undefined ? {} : { appName: matchedItem.appName }),
        ...(matchedItem.options === undefined ? {} : { options: matchedItem.options }),
      });
      continue;
    }
    if (matchedItem?.type === "user_input_request") {
      interactions.push({
        request,
        kind: "user_input",
        turnItemId: matchedItem.id,
        questions: matchedItem.questions,
        ...(matchedItem.responseMode === undefined
          ? {}
          : { responseMode: matchedItem.responseMode }),
      });
      continue;
    }
    const kind =
      request.kind === "user_input"
        ? "user_input"
        : request.kind === "dynamic_tool_call" || request.kind === "auth_refresh"
          ? "other"
          : "approval";
    interactions.push({
      request,
      kind,
      ...(kind === "approval" ? { requestKind: request.kind as ProviderRequestKind } : {}),
    });
  }
  return interactions;
}

export function getActiveRun(
  projection: OrchestrationV2ThreadProjection | null,
): OrchestrationV2Run | null {
  if (projection === null) return null;
  for (let index = projection.runs.length - 1; index >= 0; index -= 1) {
    const run = projection.runs[index]!;
    if (ACTIVE_RUN_STATUSES.has(run.status)) {
      return run;
    }
  }
  return null;
}

export function formatRelativeTime(timestamp: DateTime.Utc | string, nowMs?: number): string {
  const targetMs =
    typeof timestamp === "string" ? Date.parse(timestamp) : DateTime.toEpochMillis(timestamp);
  if (!Number.isFinite(targetMs) || nowMs === undefined) {
    return typeof timestamp === "string"
      ? timestamp.slice(0, 16).replace("T", " ")
      : DateTime.formatIso(timestamp).slice(0, 16).replace("T", " ");
  }
  const deltaSeconds = Math.max(0, Math.floor((nowMs - targetMs) / 1000));
  if (deltaSeconds < 10) return "just now";
  if (deltaSeconds < 60) return `${String(deltaSeconds)}s ago`;
  const deltaMinutes = Math.floor(deltaSeconds / 60);
  if (deltaMinutes < 60) return `${String(deltaMinutes)}m ago`;
  const deltaHours = Math.floor(deltaMinutes / 60);
  if (deltaHours < 24) return `${String(deltaHours)}h ago`;
  const deltaDays = Math.floor(deltaHours / 24);
  return `${String(deltaDays)}d ago`;
}

function truncateText(value: string, maxLength: number): string {
  const singleLine = value.replaceAll(/\s+/g, " ").trim();
  if (singleLine.length <= maxLength) return singleLine;
  return `${singleLine.slice(0, Math.max(1, maxLength - 1))}…`;
}

function providerBadge(providerInstanceId: string): string {
  const normalized = providerInstanceId.toLowerCase();
  const color = normalized.includes("antigravity")
    ? ANSI.brightCyan
    : normalized.includes("claude")
      ? ANSI.magenta
      : normalized.includes("codex")
        ? ANSI.green
        : ANSI.blue;
  return `${color}[${providerInstanceId}]${ANSI.reset}`;
}

function shellStatusIndicator(thread: OrchestrationV2ThreadShell): string {
  if (thread.pendingRuntimeRequest !== null) {
    return `${ANSI.bold}${ANSI.brightMagenta}?${ANSI.reset}`;
  }
  if (BUSY_SHELL_STATUSES.has(thread.status)) {
    const color = thread.status === "waiting" ? ANSI.brightYellow : ANSI.brightGreen;
    return `${color}●${ANSI.reset}`;
  }
  if (thread.status === "failed") {
    return `${ANSI.brightRed}✕${ANSI.reset}`;
  }
  return `${ANSI.dim}○${ANSI.reset}`;
}

export interface RenderThreadPickerOptions extends SelectPickerThreadsOptions {
  readonly nowMs?: number;
  readonly limit?: number;
}

export function renderThreadPicker(
  shell: TuiShellState,
  options: RenderThreadPickerOptions = {},
): string {
  const projectById = new Map(shell.projects.map((project) => [project.id, project] as const));
  const threads = selectPickerThreads(shell, options);
  const limit = options.limit ?? 25;
  const visible = threads.slice(0, limit);
  const lines: Array<string> = [];

  const scopeParts: Array<string> = [];
  if (options.projectId !== undefined) {
    const project = projectById.get(options.projectId);
    scopeParts.push(`project: ${project?.title ?? options.projectId}`);
  }
  if (options.query !== undefined && options.query.trim().length > 0) {
    scopeParts.push(`filter: "${options.query.trim()}"`);
  }
  const scopeSuffix =
    scopeParts.length === 0 ? "" : `  ${ANSI.dim}(${scopeParts.join(" · ")})${ANSI.reset}`;

  lines.push(
    `${ANSI.bold}${ANSI.cyan}T3 Threads${ANSI.reset} ${ANSI.dim}(${String(threads.length)} active · ${String(shell.projects.length)} projects)${ANSI.reset}${scopeSuffix}`,
  );
  lines.push(`${ANSI.dim}${"─".repeat(78)}${ANSI.reset}`);

  if (visible.length === 0) {
    lines.push(
      `${ANSI.dim}No matching threads. Press 'n' to start a new thread or '/' to clear filters.${ANSI.reset}`,
    );
  } else {
    for (let index = 0; index < visible.length; index += 1) {
      const thread = visible[index]!;
      const num = String(index + 1).padStart(2, " ");
      const dot = shellStatusIndicator(thread);
      const badge = providerBadge(thread.providerInstanceId);
      const model = `${ANSI.dim}${thread.modelSelection.model}${ANSI.reset}`;
      const projectTitle = projectById.get(thread.projectId)?.title ?? thread.projectId;
      const projectLabel = `${ANSI.gray}${truncateText(projectTitle, 18)}${ANSI.reset}`;
      const when = `${ANSI.dim}${formatRelativeTime(thread.updatedAt, options.nowMs)}${ANSI.reset}`;
      const title = `${ANSI.bold}${truncateText(thread.title, 48)}${ANSI.reset}`;
      const pendingTag =
        thread.pendingRuntimeRequest === null
          ? ""
          : ` ${ANSI.bold}${ANSI.brightRed}[NEEDS INPUT]${ANSI.reset}`;
      const subagentTag =
        (thread.runningSubagentCount ?? 0) > 0
          ? ` ${ANSI.cyan}[${String(thread.runningSubagentCount)} sub]${ANSI.reset}`
          : "";
      lines.push(
        ` ${ANSI.dim}${num}.${ANSI.reset} ${dot} ${title}${pendingTag}${subagentTag}  ${badge} ${model}  ${projectLabel}  ${when}`,
      );
    }
    if (threads.length > visible.length) {
      lines.push(
        `${ANSI.dim}  ... and ${String(threads.length - visible.length)} more (use /<query> to filter)${ANSI.reset}`,
      );
    }
  }

  lines.push(`${ANSI.dim}${"─".repeat(78)}${ANSI.reset}`);
  lines.push(
    `${ANSI.dim}[Enter/1-${String(Math.max(1, visible.length))}] attach · [n] new · [/<query>] filter · [r] refresh · [q] quit${ANSI.reset}`,
  );
  return lines.join("\n");
}

export function renderThreadHeader(
  thread: Pick<
    OrchestrationV2AppThread | OrchestrationV2ThreadShell,
    "id" | "title" | "providerInstanceId" | "modelSelection" | "runtimeMode" | "interactionMode"
  >,
  projectTitle: string,
  subagentCount: number,
  pendingCount: number,
  status?: string,
): string {
  const statusDot =
    pendingCount > 0
      ? `${ANSI.bold}${ANSI.brightMagenta}?${ANSI.reset}`
      : status === "running" || status === "starting" || status === "preparing"
        ? `${ANSI.brightGreen}●${ANSI.reset}`
        : status === "waiting"
          ? `${ANSI.brightYellow}●${ANSI.reset}`
          : status === "failed"
            ? `${ANSI.brightRed}✕${ANSI.reset}`
            : `${ANSI.dim}○${ANSI.reset}`;
  const parts = [
    `${statusDot} ${ANSI.bold}${truncateText(thread.title, 44)}${ANSI.reset}`,
    `${ANSI.gray}${truncateText(projectTitle, 20)}${ANSI.reset}`,
    `${providerBadge(thread.providerInstanceId)} ${ANSI.cyan}${thread.modelSelection.model}${ANSI.reset}`,
    `${ANSI.dim}${thread.runtimeMode}/${thread.interactionMode}${ANSI.reset}`,
  ];
  if (subagentCount > 0) {
    parts.push(`${ANSI.cyan}${String(subagentCount)} subagent(s)${ANSI.reset}`);
  }
  if (pendingCount > 0) {
    parts.push(`${ANSI.bold}${ANSI.brightRed}${String(pendingCount)} PENDING${ANSI.reset}`);
  }
  return parts.join(` ${ANSI.dim}|${ANSI.reset} `);
}

function itemStatusIcon(status: OrchestrationV2TurnItem["status"]): string {
  switch (status) {
    case "running":
    case "pending":
      return `${ANSI.brightYellow}◐${ANSI.reset}`;
    case "waiting":
      return `${ANSI.brightMagenta}?${ANSI.reset}`;
    case "completed":
      return `${ANSI.green}✓${ANSI.reset}`;
    case "failed":
      return `${ANSI.brightRed}✕${ANSI.reset}`;
    case "cancelled":
    case "interrupted":
      return `${ANSI.gray}⊘${ANSI.reset}`;
    case "idle":
      return `${ANSI.dim}○${ANSI.reset}`;
  }
}

export function renderPendingInteractionBox(
  interaction: TuiPendingInteraction,
  index?: number,
): string {
  const border = `${ANSI.brightMagenta}${"═".repeat(74)}${ANSI.reset}`;
  const tag = index === undefined ? "" : ` #${String(index + 1)}`;
  const lines: Array<string> = [border];

  if (interaction.kind === "approval") {
    const reqKind = interaction.requestKind ?? interaction.request.kind;
    lines.push(
      `${ANSI.bold}${ANSI.brightMagenta}PENDING APPROVAL${tag}${ANSI.reset} ${ANSI.yellow}[${reqKind}]${ANSI.reset}${interaction.appName ? ` ${ANSI.dim}(${interaction.appName})${ANSI.reset}` : ""}`,
    );
    if (interaction.prompt) {
      lines.push(`  ${ANSI.bold}${interaction.prompt}${ANSI.reset}`);
    }
    if (interaction.reason) {
      lines.push(`  ${ANSI.dim}Reason: ${interaction.reason}${ANSI.reset}`);
    }
    if (interaction.options && interaction.options.length > 0) {
      const optionLabels = interaction.options
        .map((option) => `${option.label} (${option.decision})`)
        .join(" · ");
      lines.push(`  ${ANSI.dim}Options: ${optionLabels}${ANSI.reset}`);
    }
    lines.push(
      `  ${ANSI.brightGreen}y${ANSI.reset} approve · ${ANSI.cyan}a${ANSI.reset} approve session · ${ANSI.brightRed}n${ANSI.reset} deny · ${ANSI.dim}/approve [note] · /deny [reason]${ANSI.reset}`,
    );
  } else if (interaction.kind === "user_input") {
    lines.push(`${ANSI.bold}${ANSI.brightMagenta}PENDING QUESTION${tag}${ANSI.reset}`);
    const questions = interaction.questions ?? [];
    if (questions.length === 0) {
      lines.push(`  ${ANSI.bold}The agent is waiting for your input.${ANSI.reset}`);
    } else {
      for (const question of questions) {
        lines.push(`  ${ANSI.bold}${question.header}:${ANSI.reset} ${question.question}`);
        for (let optIndex = 0; optIndex < question.options.length; optIndex += 1) {
          const option = question.options[optIndex]!;
          const desc = option.description ? ` ${ANSI.dim}(${option.description})${ANSI.reset}` : "";
          lines.push(
            `    ${ANSI.cyan}[${String(optIndex + 1)}]${ANSI.reset} ${option.label}${desc}`,
          );
        }
      }
    }
    lines.push(
      `  ${ANSI.dim}Reply with ${ANSI.reset}${ANSI.bold}/answer <text or option #>${ANSI.reset}`,
    );
  } else {
    lines.push(
      `${ANSI.bold}${ANSI.brightMagenta}PENDING REQUEST${tag}${ANSI.reset} ${ANSI.yellow}[${interaction.request.kind}]${ANSI.reset}`,
    );
    lines.push(`  ${ANSI.dim}Respond with /approve, /deny, or /answer <text>${ANSI.reset}`);
  }

  lines.push(border);
  return lines.join("\n");
}

export function renderTurnItem(item: OrchestrationV2TurnItem): string | null {
  switch (item.type) {
    case "user_message": {
      const label = item.createdBy === "system" ? "system" : "you";
      const color = item.createdBy === "system" ? ANSI.gray : ANSI.brightCyan;
      return `${ANSI.bold}${color}[${label}]${ANSI.reset} ${item.text}`;
    }
    case "assistant_message": {
      if (item.status === "cancelled" && item.text.length === 0) return null;
      const streamingTag = item.streaming ? ` ${ANSI.dim}(streaming...)${ANSI.reset}` : "";
      return `${ANSI.bold}${ANSI.brightGreen}[assistant]${ANSI.reset}${streamingTag}\n${item.text}`;
    }
    case "reasoning": {
      const preview = truncateText(item.text, 120);
      if (preview.length === 0) return null;
      return `${ANSI.dim}${ANSI.italic}  thinking: ${preview}${ANSI.reset}`;
    }
    case "command_execution": {
      const icon = itemStatusIcon(item.status);
      const exitSuffix =
        item.exitCode === undefined
          ? ""
          : ` ${ANSI.dim}(exit ${String(item.exitCode)})${ANSI.reset}`;
      return `  ${icon} ${ANSI.yellow}cmd${ANSI.reset} ${truncateText(item.input, 90)}${exitSuffix}`;
    }
    case "file_change": {
      const icon = itemStatusIcon(item.status);
      const stats: Array<string> = [];
      if (item.additions !== undefined && item.additions > 0) {
        stats.push(`${ANSI.green}+${String(item.additions)}${ANSI.reset}`);
      }
      if (item.deletions !== undefined && item.deletions > 0) {
        stats.push(`${ANSI.red}-${String(item.deletions)}${ANSI.reset}`);
      }
      const op = item.operation ? `${item.operation} ` : "";
      const statSuffix = stats.length === 0 ? "" : ` ${stats.join(" ")}`;
      return `  ${icon} ${ANSI.blue}file${ANSI.reset} ${op}${item.fileName}${statSuffix}`;
    }
    case "file_search": {
      const icon = itemStatusIcon(item.status);
      const pattern = item.pattern ? truncateText(item.pattern, 60) : "(search)";
      const count =
        item.results === undefined
          ? ""
          : ` ${ANSI.dim}(${String(item.results.length)} hits)${ANSI.reset}`;
      return `  ${icon} ${ANSI.cyan}find${ANSI.reset} ${pattern}${count}`;
    }
    case "web_search": {
      const icon = itemStatusIcon(item.status);
      const query = item.patterns?.join(", ") ?? "(web)";
      const count =
        item.results === undefined
          ? ""
          : ` ${ANSI.dim}(${String(item.results.length)} results)${ANSI.reset}`;
      return `  ${icon} ${ANSI.cyan}web${ANSI.reset} ${truncateText(query, 70)}${count}`;
    }
    case "subagent": {
      const icon = itemStatusIcon(item.status);
      const childTag = item.childThreadId ? ` ${ANSI.dim}(${item.childThreadId})${ANSI.reset}` : "";
      const detail = item.progress ?? item.result ?? item.prompt;
      return `  ${icon} ${ANSI.magenta}subagent[${item.providerInstanceId}]${ANSI.reset}${childTag} ${truncateText(detail, 80)}`;
    }
    case "dynamic_tool": {
      const icon = itemStatusIcon(item.status);
      const toolName = item.toolName ?? "tool";
      return `  ${icon} ${ANSI.cyan}${toolName}${ANSI.reset}${item.title ? ` ${truncateText(item.title, 70)}` : ""}`;
    }
    case "todo_list": {
      const done = item.steps.filter((step) => step.status === "completed").length;
      return `  ${ANSI.blue}plan${ANSI.reset} ${String(done)}/${String(item.steps.length)} steps completed`;
    }
    case "proposed_plan": {
      const preview = truncateText(item.markdown, 140);
      return `${ANSI.bold}${ANSI.blue}[proposed plan]${ANSI.reset} ${preview}`;
    }
    case "approval_request": {
      if (item.status === "pending" || item.status === "waiting") return null;
      return `  ${itemStatusIcon(item.status)} ${ANSI.magenta}approval[${item.requestKind}]${ANSI.reset} ${truncateText(item.prompt ?? item.reason ?? item.status, 80)}`;
    }
    case "user_input_request": {
      if (item.status === "pending" || item.status === "waiting") return null;
      const firstQ = item.questions[0]?.question ?? "question";
      return `  ${itemStatusIcon(item.status)} ${ANSI.magenta}question${ANSI.reset} ${truncateText(firstQ, 80)}`;
    }
    case "run_interrupt_request":
      return `  ${ANSI.yellow}interrupt requested:${ANSI.reset} ${item.message}`;
    case "run_interrupt_result":
      return `  ${ANSI.gray}interrupted:${ANSI.reset} ${item.message}`;
    case "system_notice":
      return `  ${ANSI.yellow}[notice]${ANSI.reset} ${item.message}`;
    case "error":
      return `  ${ANSI.bold}${ANSI.brightRed}[error]${ANSI.reset} ${item.failure.message}`;
    default:
      return null;
  }
}

export function renderThreadTimeline(state: TuiThreadState, maxItems = 40): string {
  const projection = state.projection;
  if (projection === null) {
    return `${ANSI.dim}Loading thread...${ANSI.reset}`;
  }
  const sourceItems =
    projection.visibleTurnItems.length > 0
      ? projection.visibleTurnItems.map((row) => row.item)
      : projection.turnItems;
  const slice = sourceItems.slice(Math.max(0, sourceItems.length - maxItems));
  const lines: Array<string> = [];
  if (sourceItems.length > slice.length) {
    lines.push(
      `${ANSI.dim}... ${String(sourceItems.length - slice.length)} earlier items omitted ...${ANSI.reset}`,
    );
  }
  for (const item of slice) {
    const rendered = renderTurnItem(item);
    if (rendered !== null) {
      lines.push(rendered);
    }
  }
  const pending = getPendingRuntimeRequests(state);
  for (let index = 0; index < pending.length; index += 1) {
    lines.push(
      renderPendingInteractionBox(pending[index]!, pending.length > 1 ? index : undefined),
    );
  }
  if (lines.length === 0) {
    lines.push(`${ANSI.dim}(No messages yet. Type a message to start.)${ANSI.reset}`);
  }
  return lines.join("\n");
}

export function renderModelsList(
  providers: ReadonlyArray<ServerProvider>,
  current?: ModelSelection,
): string {
  const lines: Array<string> = [`${ANSI.bold}${ANSI.cyan}Available Models${ANSI.reset}`];
  for (const provider of providers) {
    if (!provider.enabled) continue;
    const statusColor = provider.status === "ready" ? ANSI.green : ANSI.yellow;
    lines.push(
      `  ${providerBadge(provider.instanceId)} ${statusColor}(${provider.status})${ANSI.reset}`,
    );
    for (const model of provider.models) {
      const active =
        current !== undefined &&
        current.instanceId === provider.instanceId &&
        current.model === model.slug;
      const marker = active ? `${ANSI.brightGreen}*${ANSI.reset}` : " ";
      lines.push(
        `    ${marker} ${ANSI.bold}${provider.instanceId}/${model.slug}${ANSI.reset} ${ANSI.dim}(${model.name})${ANSI.reset}`,
      );
    }
  }
  return lines.join("\n");
}

export function renderAgentsList(
  familyThreads: ReadonlyArray<OrchestrationV2ThreadShell>,
  currentThreadId: ThreadId,
): string {
  const lines: Array<string> = [`${ANSI.bold}${ANSI.cyan}Thread Family & Subagents${ANSI.reset}`];
  if (familyThreads.length === 0) {
    lines.push(`  ${ANSI.dim}(No threads in family)${ANSI.reset}`);
    return lines.join("\n");
  }
  for (let index = 0; index < familyThreads.length; index += 1) {
    const member = familyThreads[index]!;
    const currentMark = member.id === currentThreadId ? `${ANSI.brightGreen}*${ANSI.reset}` : " ";
    const relation = member.lineage.relationshipToParent ?? "root";
    const dot = shellStatusIndicator(member);
    lines.push(
      `  ${currentMark} [${String(index + 1)}] ${dot} ${ANSI.bold}${truncateText(member.title, 44)}${ANSI.reset} ${ANSI.dim}(${relation} · ${member.id})${ANSI.reset}`,
    );
  }
  lines.push(`${ANSI.dim}Use /subagent <number or id> to switch, /back to return.${ANSI.reset}`);
  return lines.join("\n");
}

export function renderHelpText(): string {
  return [
    `${ANSI.bold}${ANSI.cyan}T3 TUI Commands${ANSI.reset}`,
    `  ${ANSI.bold}/stop${ANSI.reset}                    Interrupt active run or stop thread`,
    `  ${ANSI.bold}/approve [note]${ANSI.reset} (or ${ANSI.bold}y${ANSI.reset})   Approve pending request`,
    `  ${ANSI.bold}/allow${ANSI.reset}          (or ${ANSI.bold}a${ANSI.reset})   Approve pending request for session`,
    `  ${ANSI.bold}/deny [reason]${ANSI.reset}  (or ${ANSI.bold}n${ANSI.reset})   Deny pending request`,
    `  ${ANSI.bold}/answer <text>${ANSI.reset}           Answer pending question (text or option number)`,
    `  ${ANSI.bold}/models${ANSI.reset}                  List available providers and models`,
    `  ${ANSI.bold}/model <spec>${ANSI.reset}            Switch model (<provider/model> or <model>)`,
    `  ${ANSI.bold}/mode <mode>${ANSI.reset}             Set runtime mode or interaction mode (default|plan)`,
    `  ${ANSI.bold}/agents${ANSI.reset}                  List parent/fork/subagent threads in this family`,
    `  ${ANSI.bold}/subagent <num|id>${ANSI.reset}       Attach to a subagent or family thread`,
    `  ${ANSI.bold}/back${ANSI.reset}                    Return to previous thread or picker`,
    `  ${ANSI.bold}/threads${ANSI.reset}                 Open the thread picker`,
    `  ${ANSI.bold}/new [prompt]${ANSI.reset}            Create and attach to a new thread`,
    `  ${ANSI.bold}/help${ANSI.reset}                    Show this help`,
    `  ${ANSI.bold}/quit${ANSI.reset}                    Exit T3 TUI`,
  ].join("\n");
}

export type TuiParsedCommand =
  | { readonly kind: "empty" }
  | { readonly kind: "stop" }
  | {
      readonly kind: "approve";
      readonly decision: "accept" | "acceptForSession";
      readonly feedback?: string;
    }
  | { readonly kind: "deny"; readonly feedback?: string }
  | { readonly kind: "answer"; readonly text: string }
  | { readonly kind: "models" }
  | { readonly kind: "model"; readonly spec: string }
  | { readonly kind: "mode"; readonly mode: string }
  | { readonly kind: "agents" }
  | { readonly kind: "subagent"; readonly target: string }
  | { readonly kind: "back" }
  | { readonly kind: "threads" }
  | { readonly kind: "new"; readonly prompt?: string }
  | { readonly kind: "help" }
  | { readonly kind: "quit" }
  | { readonly kind: "unknown"; readonly command: string }
  | { readonly kind: "message"; readonly text: string };

export interface ParseTuiCommandOptions {
  readonly hasPendingApproval?: boolean;
}

export function parseTuiCommand(
  line: string,
  options: ParseTuiCommandOptions = {},
): TuiParsedCommand {
  const trimmed = line.trim();
  if (trimmed.length === 0) return { kind: "empty" };

  if (options.hasPendingApproval === true) {
    const lower = trimmed.toLowerCase();
    if (lower === "y") return { kind: "approve", decision: "accept" };
    if (lower === "a") return { kind: "approve", decision: "acceptForSession" };
    if (lower === "n") return { kind: "deny" };
  }

  if (!trimmed.startsWith("/")) {
    return { kind: "message", text: trimmed };
  }

  const spaceIndex = trimmed.search(/\s/);
  const command = (spaceIndex === -1 ? trimmed : trimmed.slice(0, spaceIndex)).toLowerCase();
  const rest = spaceIndex === -1 ? "" : trimmed.slice(spaceIndex + 1).trim();

  switch (command) {
    case "/stop":
      return { kind: "stop" };
    case "/approve":
      return rest.length > 0
        ? { kind: "approve", decision: "accept", feedback: rest }
        : { kind: "approve", decision: "accept" };
    case "/allow":
      return rest.length > 0
        ? { kind: "approve", decision: "acceptForSession", feedback: rest }
        : { kind: "approve", decision: "acceptForSession" };
    case "/deny":
      return rest.length > 0 ? { kind: "deny", feedback: rest } : { kind: "deny" };
    case "/answer":
      return { kind: "answer", text: rest };
    case "/models":
      return { kind: "models" };
    case "/model":
      return { kind: "model", spec: rest };
    case "/mode":
      return { kind: "mode", mode: rest };
    case "/agents":
      return { kind: "agents" };
    case "/subagent":
      return { kind: "subagent", target: rest };
    case "/back":
      return { kind: "back" };
    case "/threads":
      return { kind: "threads" };
    case "/new":
      return rest.length > 0 ? { kind: "new", prompt: rest } : { kind: "new" };
    case "/help":
    case "/?":
      return { kind: "help" };
    case "/quit":
    case "/exit":
      return { kind: "quit" };
    default:
      return { kind: "unknown", command };
  }
}

export function resolveModelSelectionSpec(
  spec: string,
  providers: ReadonlyArray<ServerProvider>,
  current: ModelSelection,
): ModelSelection | null {
  const trimmed = spec.trim();
  if (trimmed.length === 0) return null;
  const slashIndex = trimmed.indexOf("/");
  if (slashIndex > 0) {
    const providerQuery = trimmed.slice(0, slashIndex).trim();
    const modelQuery = trimmed.slice(slashIndex + 1).trim();
    if (providerQuery.length === 0 || modelQuery.length === 0) return null;
    const provider = providers.find(
      (candidate) =>
        candidate.instanceId === providerQuery ||
        candidate.instanceId.toLowerCase() === providerQuery.toLowerCase() ||
        candidate.driver.toLowerCase() === providerQuery.toLowerCase(),
    );
    if (provider === undefined) return null;
    const model = provider.models.find(
      (candidate) =>
        candidate.slug === modelQuery ||
        candidate.slug.toLowerCase() === modelQuery.toLowerCase() ||
        candidate.aliases?.some((alias) => alias.toLowerCase() === modelQuery.toLowerCase()) ===
          true,
    );
    return {
      instanceId: provider.instanceId,
      model: model?.slug ?? modelQuery,
    };
  }

  const currentProvider = providers.find((provider) => provider.instanceId === current.instanceId);
  const inCurrent = currentProvider?.models.find(
    (candidate) =>
      candidate.slug === trimmed ||
      candidate.slug.toLowerCase() === trimmed.toLowerCase() ||
      candidate.aliases?.some((alias) => alias.toLowerCase() === trimmed.toLowerCase()) === true,
  );
  if (currentProvider !== undefined && inCurrent !== undefined) {
    return { instanceId: currentProvider.instanceId, model: inCurrent.slug };
  }

  for (const provider of providers) {
    const match = provider.models.find(
      (candidate) =>
        candidate.slug === trimmed ||
        candidate.slug.toLowerCase() === trimmed.toLowerCase() ||
        candidate.aliases?.some((alias) => alias.toLowerCase() === trimmed.toLowerCase()) === true,
    );
    if (match !== undefined) {
      return { instanceId: provider.instanceId, model: match.slug };
    }
  }

  return { instanceId: current.instanceId, model: trimmed };
}

const RUNTIME_MODES: ReadonlySet<string> = new Set<RuntimeMode>([
  "approval-required",
  "auto-accept-edits",
  "auto",
  "full-access",
]);

const INTERACTION_MODES: ReadonlySet<string> = new Set<ProviderInteractionMode>([
  "default",
  "plan",
]);

export function parseModeUpdate(
  rawMode: string,
):
  | { readonly kind: "runtime"; readonly mode: RuntimeMode }
  | { readonly kind: "interaction"; readonly mode: ProviderInteractionMode }
  | null {
  const normalized = rawMode.trim().toLowerCase();
  if (RUNTIME_MODES.has(normalized)) {
    return { kind: "runtime", mode: normalized as RuntimeMode };
  }
  if (INTERACTION_MODES.has(normalized)) {
    return { kind: "interaction", mode: normalized as ProviderInteractionMode };
  }
  return null;
}

export function buildUserInputAnswers(
  questions: ReadonlyArray<OrchestrationV2UserInputQuestion>,
  rawAnswer: string,
): ProviderUserInputAnswers | null {
  const trimmed = rawAnswer.trim();
  if (trimmed.length === 0 || questions.length === 0) return null;
  const first = questions[0]!;
  const numericIndex = /^\d+$/.test(trimmed) ? Number.parseInt(trimmed, 10) : Number.NaN;
  let resolvedValue: unknown = trimmed;
  if (Number.isInteger(numericIndex) && numericIndex >= 1 && numericIndex <= first.options.length) {
    const option = first.options[numericIndex - 1]!;
    const value = option.value ?? option.label;
    resolvedValue = first.multiSelect === true ? [value] : value;
  } else if (first.options.length > 0) {
    const matched = first.options.find(
      (option) =>
        option.label.toLowerCase() === trimmed.toLowerCase() ||
        option.value?.toLowerCase() === trimmed.toLowerCase(),
    );
    if (matched !== undefined) {
      const value = matched.value ?? matched.label;
      resolvedValue = first.multiSelect === true ? [value] : value;
    } else if (first.allowCustomAnswer === false) {
      return null;
    }
  }
  return { [first.id]: resolvedValue };
}
