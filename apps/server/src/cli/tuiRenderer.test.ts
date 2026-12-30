import { assert, describe, it } from "@effect/vitest";
import {
  EventId,
  MessageId,
  NodeId,
  PlanId,
  ProjectId,
  ProviderSessionId,
  ProviderThreadId,
  ProviderTurnId,
  RunId,
  RuntimeRequestId,
  ThreadId,
  TurnItemId,
} from "@t3tools/contracts/baseSchemas";
import type { OrchestrationProjectShell } from "@t3tools/contracts/orchestrationProject";
import type {
  OrchestrationV2AppThread,
  OrchestrationV2ThreadProjection,
  OrchestrationV2ThreadShell,
  OrchestrationV2TurnItem,
} from "@t3tools/contracts/orchestrationV2";
import { ProviderDriverKind, ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import type { ServerProvider } from "@t3tools/contracts/server";
import * as DateTime from "effect/DateTime";

import {
  applyShellStreamItem,
  applyThreadStreamItem,
  buildUserInputAnswers,
  emptyShellState,
  emptyThreadState,
  formatRelativeTime,
  getActiveRun,
  getPendingRuntimeRequests,
  parseModeUpdate,
  parseTuiCommand,
  renderAgentsList,
  renderHelpText,
  renderModelsList,
  renderPendingInteractionBox,
  renderThreadHeader,
  renderThreadPicker,
  renderThreadTimeline,
  resolveModelSelectionSpec,
  selectPickerThreads,
  stripAnsi,
} from "./tuiRenderer.ts";

const T0_ISO = "2026-10-27T12:00:00.000Z";
const T1_ISO = "2026-10-27T12:05:00.000Z";
const T2_ISO = "2026-10-27T12:10:00.000Z";
const T0 = DateTime.makeUnsafe(T0_ISO);
const T1 = DateTime.makeUnsafe(T1_ISO);
const T2 = DateTime.makeUnsafe(T2_ISO);

const PROJECT_A = ProjectId.make("project:alpha");
const PROJECT_B = ProjectId.make("project:beta");
const THREAD_1 = ThreadId.make("thread:one");
const THREAD_2 = ThreadId.make("thread:two");
const THREAD_SUB = ThreadId.make("thread:subagent-1");
const RUN_1 = RunId.make("run:1");
const NODE_1 = NodeId.make("node:1");
const MSG_1 = MessageId.make("msg:1");
const PLAN_1 = PlanId.make("plan:1");
const ITEM_MSG_1 = TurnItemId.make("item:msg:1");
const ITEM_REASON_1 = TurnItemId.make("item:reason:1");
const ITEM_PLAN_1 = TurnItemId.make("item:plan:1");
const ITEM_CMD_1 = TurnItemId.make("item:cmd:1");
const ITEM_APPROVAL_1 = TurnItemId.make("item:approval:1");
const ITEM_QUESTION_1 = TurnItemId.make("item:question:1");
const REQ_APPROVAL_1 = RuntimeRequestId.make("req:approval:1");
const REQ_QUESTION_1 = RuntimeRequestId.make("req:question:1");

const makeProject = (
  id: ProjectId,
  title: string,
  workspaceRoot: string,
): OrchestrationProjectShell => ({
  id,
  title,
  workspaceRoot,
  defaultModelSelection: null,
  scripts: [],
  createdAt: T0_ISO,
  updatedAt: T0_ISO,
});

const makeThreadShell = (
  overrides: Partial<OrchestrationV2ThreadShell> & { readonly id: ThreadId },
): OrchestrationV2ThreadShell => {
  const instanceId = overrides.providerInstanceId ?? ProviderInstanceId.make("antigravity");
  return {
    createdBy: "user",
    creationSource: "web",
    projectId: PROJECT_A,
    title: "Test Thread",
    providerInstanceId: instanceId,
    modelSelection: { instanceId, model: "gemini-3-pro" },
    runtimeMode: "approval-required",
    interactionMode: "default",
    branch: "main",
    worktreePath: null,
    lineage: {
      parentThreadId: null,
      relationshipToParent: null,
      rootThreadId: overrides.id,
    },
    forkedFrom: null,
    activeProviderThreadId: null,
    latestRunId: null,
    activeRunId: null,
    status: "idle",
    pendingRuntimeRequest: null,
    latestVisibleMessage: null,
    latestUserMessageAt: null,
    hasActionableProposedPlan: false,
    pendingBackgroundTasks: [],
    providerInstanceHistory: [],
    itemCount: 0,
    visibleItemCount: 0,
    createdAt: T0,
    updatedAt: T0,
    archivedAt: null,
    settledOverride: null,
    settledAt: null,
    deletedAt: null,
    ...overrides,
  };
};

const makeAppThread = (
  overrides: Partial<OrchestrationV2AppThread> = {},
): OrchestrationV2AppThread => {
  const instanceId = overrides.providerInstanceId ?? ProviderInstanceId.make("antigravity");
  return {
    createdBy: "user",
    creationSource: "web",
    id: THREAD_1,
    projectId: PROJECT_A,
    title: "Antigravity live sync",
    providerInstanceId: instanceId,
    modelSelection: { instanceId, model: "gemini-3-pro" },
    runtimeMode: "approval-required",
    interactionMode: "default",
    branch: "feat/sync",
    worktreePath: null,
    activeProviderThreadId: null,
    lineage: {
      parentThreadId: null,
      relationshipToParent: null,
      rootThreadId: THREAD_1,
    },
    forkedFrom: null,
    createdAt: T0,
    updatedAt: T0,
    archivedAt: null,
    settledOverride: null,
    settledAt: null,
    lastVisitedAt: null,
    deletedAt: null,
    ...overrides,
  };
};

const makeEmptyProjection = (
  overrides: Partial<OrchestrationV2ThreadProjection> = {},
): OrchestrationV2ThreadProjection => ({
  thread: makeAppThread(),
  runs: [],
  attempts: [],
  nodes: [],
  subagents: [],
  providerSessions: [],
  providerThreads: [],
  providerTurns: [],
  runtimeRequests: [],
  messages: [],
  plans: [],
  turnItems: [],
  checkpointScopes: [],
  checkpoints: [],
  contextHandoffs: [],
  contextTransfers: [],
  visibleTurnItems: [],
  updatedAt: T0,
  ...overrides,
});

const makeProvider = (
  instanceId: string,
  driver: "antigravity" | "claude" | "codex",
  models: ReadonlyArray<{
    readonly slug: string;
    readonly name: string;
    readonly aliases?: ReadonlyArray<string>;
  }>,
): ServerProvider => ({
  instanceId: ProviderInstanceId.make(instanceId),
  driver: ProviderDriverKind.make(driver),
  enabled: true,
  installed: true,
  version: "1.0.0",
  status: "ready",
  auth: { status: "authenticated" },
  checkedAt: T0_ISO,
  models: models.map((model) => ({
    slug: model.slug,
    name: model.name,
    ...(model.aliases ? { aliases: model.aliases } : {}),
    isCustom: false,
    capabilities: null,
  })),
  slashCommands: [],
  skills: [],
});

describe("tuiRenderer shell state & thread picker", () => {
  it("applies snapshot, project/thread updates, patches, and removals in sequence order", () => {
    let state = emptyShellState();
    state = applyShellStreamItem(state, {
      kind: "snapshot",
      snapshot: {
        schemaVersion: 1,
        snapshotSequence: 10,
        projects: [makeProject(PROJECT_A, "Alpha", "/repo/alpha")],
        threads: [
          makeThreadShell({ id: THREAD_1, title: "Older thread", updatedAt: T0 }),
          makeThreadShell({ id: THREAD_2, title: "Newer thread", updatedAt: T1 }),
        ],
        archivedThreads: [],
      },
    });
    assert.strictEqual(state.projects.length, 1);
    assert.strictEqual(state.threads.length, 2);

    // Stale event below snapshot sequence is ignored.
    state = applyShellStreamItem(state, {
      kind: "thread.removed",
      sequence: 9,
      location: "active",
      threadId: THREAD_1,
    });
    assert.strictEqual(state.threads.length, 2);

    // Patch updates title and status.
    state = applyShellStreamItem(state, {
      kind: "thread.patched",
      sequence: 11,
      location: "active",
      threadId: THREAD_1,
      patch: { title: "Patched thread", status: "running", updatedAt: T2 },
    });
    const sorted = selectPickerThreads(state);
    assert.strictEqual(sorted[0]?.id, THREAD_1);
    assert.strictEqual(sorted[0]?.title, "Patched thread");
    assert.strictEqual(sorted[0]?.status, "running");

    // Project updated + thread removed.
    state = applyShellStreamItem(state, {
      kind: "project.updated",
      sequence: 12,
      project: makeProject(PROJECT_B, "Beta", "/repo/beta"),
    });
    assert.strictEqual(state.projects.length, 2);

    state = applyShellStreamItem(state, {
      kind: "thread.removed",
      sequence: 13,
      location: "active",
      threadId: THREAD_2,
    });
    assert.strictEqual(state.threads.length, 1);

    state = applyShellStreamItem(state, {
      kind: "project.removed",
      sequence: 14,
      projectId: PROJECT_B,
    });
    assert.strictEqual(state.projects.length, 1);
  });

  it("filters by project, search query, and excludes subagents by default", () => {
    let state = emptyShellState();
    state = applyShellStreamItem(state, {
      kind: "snapshot",
      snapshot: {
        schemaVersion: 1,
        snapshotSequence: 5,
        projects: [
          makeProject(PROJECT_A, "Alpha", "/repo/alpha"),
          makeProject(PROJECT_B, "Beta", "/repo/beta"),
        ],
        threads: [
          makeThreadShell({
            id: THREAD_1,
            projectId: PROJECT_A,
            title: "Fix WebSocket auth",
            providerInstanceId: ProviderInstanceId.make("antigravity"),
            updatedAt: T1,
          }),
          makeThreadShell({
            id: THREAD_2,
            projectId: PROJECT_B,
            title: "Add billing metrics",
            providerInstanceId: ProviderInstanceId.make("claude"),
            modelSelection: {
              instanceId: ProviderInstanceId.make("claude"),
              model: "claude-sonnet-4-6",
            },
            updatedAt: T2,
          }),
          makeThreadShell({
            id: THREAD_SUB,
            projectId: PROJECT_A,
            title: "Subagent worker",
            lineage: {
              parentThreadId: THREAD_1,
              relationshipToParent: "subagent",
              rootThreadId: THREAD_1,
            },
            updatedAt: T2,
          }),
        ],
        archivedThreads: [],
      },
    });

    assert.strictEqual(selectPickerThreads(state).length, 2);
    assert.strictEqual(selectPickerThreads(state, { projectId: PROJECT_A }).length, 1);
    assert.strictEqual(selectPickerThreads(state, { query: "claude" })[0]?.id, THREAD_2);
    assert.strictEqual(selectPickerThreads(state, { query: "websocket" })[0]?.id, THREAD_1);

    const rendered = stripAnsi(
      renderThreadPicker(state, { nowMs: DateTime.toEpochMillis(T2) + 60_000 }),
    );
    assert.isTrue(rendered.includes("T3 Threads"));
    assert.isTrue(rendered.includes("[antigravity]"));
    assert.isTrue(rendered.includes("[claude]"));
    assert.isTrue(rendered.includes("Add billing metrics"));
    assert.isTrue(rendered.includes("1m ago"));
  });
});

describe("tuiRenderer thread state & text deltas", () => {
  it("applies message, turn-item, and plan text-deltas cleanly", () => {
    const assistantMessageItem: OrchestrationV2TurnItem = {
      id: ITEM_MSG_1,
      threadId: THREAD_1,
      runId: RUN_1,
      nodeId: NODE_1,
      providerThreadId: ProviderThreadId.make("pt:1"),
      providerTurnId: ProviderTurnId.make("turn:1"),
      nativeItemRef: null,
      parentItemId: null,
      ordinal: 1,
      status: "running",
      title: null,
      startedAt: T0,
      completedAt: null,
      updatedAt: T0,
      type: "assistant_message",
      messageId: MSG_1,
      text: "Hello",
      streaming: true,
    };
    const reasoningItem: OrchestrationV2TurnItem = {
      id: ITEM_REASON_1,
      threadId: THREAD_1,
      runId: RUN_1,
      nodeId: NODE_1,
      providerThreadId: null,
      providerTurnId: null,
      nativeItemRef: null,
      parentItemId: null,
      ordinal: 0,
      status: "running",
      title: null,
      startedAt: T0,
      completedAt: null,
      updatedAt: T0,
      type: "reasoning",
      text: "Step 1",
      streaming: true,
    };
    const proposedPlanItem: OrchestrationV2TurnItem = {
      id: ITEM_PLAN_1,
      threadId: THREAD_1,
      runId: RUN_1,
      nodeId: NODE_1,
      providerThreadId: null,
      providerTurnId: null,
      nativeItemRef: null,
      parentItemId: null,
      ordinal: 2,
      status: "running",
      title: null,
      startedAt: T0,
      completedAt: null,
      updatedAt: T0,
      type: "proposed_plan",
      planId: PLAN_1,
      markdown: "# Plan",
      streaming: true,
    };

    let state = emptyThreadState();
    state = applyThreadStreamItem(state, {
      kind: "snapshot",
      snapshotSequence: 1,
      projection: makeEmptyProjection({
        messages: [
          {
            id: MSG_1,
            threadId: THREAD_1,
            runId: RUN_1,
            nodeId: NODE_1,
            role: "assistant",
            text: "Hello",
            attachments: [],
            streaming: true,
            createdBy: "agent",
            creationSource: "provider",
            createdAt: T0,
            updatedAt: T0,
          },
        ],
        plans: [
          {
            id: PLAN_1,
            threadId: THREAD_1,
            runId: RUN_1,
            nodeId: NODE_1,
            status: "draft",
            kind: "proposed_plan",
            markdown: "# Plan",
          },
        ],
        turnItems: [reasoningItem, assistantMessageItem, proposedPlanItem],
        visibleTurnItems: [
          {
            position: 0,
            visibility: "local",
            sourceThreadId: THREAD_1,
            sourceItemId: ITEM_REASON_1,
            item: reasoningItem,
          },
          {
            position: 1,
            visibility: "local",
            sourceThreadId: THREAD_1,
            sourceItemId: ITEM_MSG_1,
            item: assistantMessageItem,
          },
          {
            position: 2,
            visibility: "local",
            sourceThreadId: THREAD_1,
            sourceItemId: ITEM_PLAN_1,
            item: proposedPlanItem,
          },
        ],
      }),
    });

    // Message delta with mirrorItemId updates both messages[] and turnItems[].
    state = applyThreadStreamItem(state, {
      kind: "text-delta",
      sequence: 2,
      target: "message",
      id: MSG_1,
      mirrorItemId: ITEM_MSG_1,
      offset: 5,
      chunk: ", world!",
      occurredAt: T1,
      done: true,
    });
    assert.isFalse(state.needsResync);
    assert.strictEqual(state.projection?.messages[0]?.text, "Hello, world!");
    assert.strictEqual(state.projection?.messages[0]?.streaming, false);
    const updatedMsgItem = state.projection?.turnItems.find((i) => i.id === ITEM_MSG_1);
    assert.strictEqual(
      updatedMsgItem?.type === "assistant_message" ? updatedMsgItem.text : "",
      "Hello, world!",
    );
    assert.strictEqual(updatedMsgItem?.status, "completed");

    // Turn-item delta on reasoning.
    state = applyThreadStreamItem(state, {
      kind: "text-delta",
      sequence: 3,
      target: "turn-item",
      id: ITEM_REASON_1,
      offset: 6,
      chunk: " -> Step 2",
      occurredAt: T1,
      done: true,
    });
    const updatedReason = state.projection?.turnItems.find((i) => i.id === ITEM_REASON_1);
    assert.strictEqual(
      updatedReason?.type === "reasoning" ? updatedReason.text : "",
      "Step 1 -> Step 2",
    );

    // Plan delta with mirrorItemId.
    state = applyThreadStreamItem(state, {
      kind: "text-delta",
      sequence: 4,
      target: "plan",
      id: PLAN_1,
      mirrorItemId: ITEM_PLAN_1,
      offset: 6,
      chunk: "\n- Ship TUI",
      occurredAt: T1,
    });
    assert.strictEqual(
      state.projection?.plans[0]?.kind === "proposed_plan"
        ? state.projection.plans[0].markdown
        : "",
      "# Plan\n- Ship TUI",
    );

    // Offset mismatch flags needsResync without crashing.
    state = applyThreadStreamItem(state, {
      kind: "text-delta",
      sequence: 5,
      target: "plan",
      id: PLAN_1,
      offset: 999,
      chunk: "bad",
      occurredAt: T2,
    });
    assert.isTrue(state.needsResync);
  });

  it("extracts pending approvals and questions joined with turn items and renders timeline", () => {
    const cmdItem: OrchestrationV2TurnItem = {
      id: ITEM_CMD_1,
      threadId: THREAD_1,
      runId: RUN_1,
      nodeId: NODE_1,
      providerThreadId: null,
      providerTurnId: null,
      nativeItemRef: null,
      parentItemId: null,
      ordinal: 1,
      status: "completed",
      title: null,
      startedAt: T0,
      completedAt: T1,
      updatedAt: T1,
      type: "command_execution",
      input: "vp test run",
      exitCode: 0,
    };
    const approvalItem: OrchestrationV2TurnItem = {
      id: ITEM_APPROVAL_1,
      threadId: THREAD_1,
      runId: RUN_1,
      nodeId: NODE_1,
      providerThreadId: null,
      providerTurnId: null,
      nativeItemRef: null,
      parentItemId: null,
      ordinal: 2,
      status: "pending",
      title: null,
      startedAt: T1,
      completedAt: null,
      updatedAt: T1,
      type: "approval_request",
      requestId: REQ_APPROVAL_1,
      requestKind: "command",
      prompt: "Run rm -rf dist?",
      reason: "Clean build directory",
      options: [
        { decision: "accept", label: "Allow once" },
        { decision: "decline", label: "Deny" },
      ],
    };
    const questionItem: OrchestrationV2TurnItem = {
      id: ITEM_QUESTION_1,
      threadId: THREAD_1,
      runId: RUN_1,
      nodeId: NODE_1,
      providerThreadId: null,
      providerTurnId: null,
      nativeItemRef: null,
      parentItemId: null,
      ordinal: 3,
      status: "pending",
      title: null,
      startedAt: T1,
      completedAt: null,
      updatedAt: T1,
      type: "user_input_request",
      requestId: REQ_QUESTION_1,
      questions: [
        {
          id: "env",
          header: "Environment",
          question: "Which target should we deploy to?",
          options: [
            { label: "Staging", description: "Safe staging cluster", value: "staging" },
            { label: "Production", description: "Live cluster", value: "prod" },
          ],
        },
      ],
    };

    let state = emptyThreadState();
    state = applyThreadStreamItem(state, {
      kind: "snapshot",
      snapshotSequence: 10,
      projection: makeEmptyProjection({
        runtimeRequests: [
          {
            id: REQ_APPROVAL_1,
            nodeId: NODE_1,
            providerTurnId: null,
            nativeRequestRef: null,
            kind: "command",
            status: "pending",
            responseCapability: {
              type: "live",
              providerSessionId: ProviderSessionId.make("ps:1"),
            },
            createdAt: T1,
            resolvedAt: null,
          },
          {
            id: REQ_QUESTION_1,
            nodeId: NODE_1,
            providerTurnId: null,
            nativeRequestRef: null,
            kind: "user_input",
            status: "pending",
            responseCapability: {
              type: "live",
              providerSessionId: ProviderSessionId.make("ps:1"),
            },
            createdAt: T1,
            resolvedAt: null,
          },
        ],
        turnItems: [cmdItem, approvalItem, questionItem],
        visibleTurnItems: [
          {
            position: 0,
            visibility: "local",
            sourceThreadId: THREAD_1,
            sourceItemId: ITEM_CMD_1,
            item: cmdItem,
          },
          {
            position: 1,
            visibility: "local",
            sourceThreadId: THREAD_1,
            sourceItemId: ITEM_APPROVAL_1,
            item: approvalItem,
          },
          {
            position: 2,
            visibility: "local",
            sourceThreadId: THREAD_1,
            sourceItemId: ITEM_QUESTION_1,
            item: questionItem,
          },
        ],
      }),
    });

    const pending = getPendingRuntimeRequests(state);
    assert.strictEqual(pending.length, 2);
    assert.strictEqual(pending[0]?.kind, "approval");
    assert.strictEqual(pending[0]?.prompt, "Run rm -rf dist?");
    assert.strictEqual(pending[1]?.kind, "user_input");
    assert.strictEqual(pending[1]?.questions?.[0]?.id, "env");

    const timeline = stripAnsi(renderThreadTimeline(state));
    assert.isTrue(timeline.includes("vp test run"));
    assert.isTrue(timeline.includes("PENDING APPROVAL"));
    assert.isTrue(timeline.includes("Run rm -rf dist?"));
    assert.isTrue(timeline.includes("PENDING QUESTION"));
    assert.isTrue(timeline.includes("Which target should we deploy to?"));

    // Resolving the approval via domain event removes it from pending.
    state = applyThreadStreamItem(state, {
      kind: "event",
      sequence: 11,
      event: {
        id: EventId.make("evt:1"),
        threadId: THREAD_1,
        occurredAt: T2,
        type: "runtime-request.updated",
        payload: {
          ...state.projection!.runtimeRequests[0]!,
          status: "resolved",
          decision: "accept",
          resolvedAt: T2,
        },
      },
    });
    assert.strictEqual(getPendingRuntimeRequests(state).length, 1);
    assert.strictEqual(getPendingRuntimeRequests(state)[0]?.request.id, REQ_QUESTION_1);

    // Also verify active run detection and header rendering.
    assert.strictEqual(getActiveRun(state.projection), null);
    const header = stripAnsi(
      renderThreadHeader(state.projection!.thread, "Alpha", 2, 1, "running"),
    );
    assert.isTrue(header.includes("Antigravity live sync"));
    assert.isTrue(header.includes("[antigravity]"));
    assert.isTrue(header.includes("2 subagent(s)"));
    assert.isTrue(header.includes("1 PENDING"));

    const box = stripAnsi(renderPendingInteractionBox(pending[0]!));
    assert.isTrue(box.includes("y approve"));
  });

  it("applies turn-item.updated events and renders file, search, subagent, and dynamic tools", () => {
    let state = applyThreadStreamItem(emptyThreadState(), {
      kind: "snapshot",
      snapshotSequence: 1,
      projection: makeEmptyProjection(),
    });

    const items: ReadonlyArray<OrchestrationV2TurnItem> = [
      {
        id: TurnItemId.make("item:file:1"),
        threadId: THREAD_1,
        runId: RUN_1,
        nodeId: NODE_1,
        providerThreadId: null,
        providerTurnId: null,
        nativeItemRef: null,
        parentItemId: null,
        ordinal: 1,
        status: "completed",
        title: null,
        startedAt: T0,
        completedAt: T1,
        updatedAt: T1,
        type: "file_change",
        fileName: "src/cli/tui.ts",
        operation: "edit",
        additions: 42,
        deletions: 3,
      },
      {
        id: TurnItemId.make("item:find:1"),
        threadId: THREAD_1,
        runId: RUN_1,
        nodeId: NODE_1,
        providerThreadId: null,
        providerTurnId: null,
        nativeItemRef: null,
        parentItemId: null,
        ordinal: 2,
        status: "completed",
        title: null,
        startedAt: T0,
        completedAt: T1,
        updatedAt: T1,
        type: "file_search",
        pattern: "tuiClient",
        results: [{ fileName: "src/cli/tuiClient.ts", line: 1 }],
      },
      {
        id: TurnItemId.make("item:web:1"),
        threadId: THREAD_1,
        runId: RUN_1,
        nodeId: NODE_1,
        providerThreadId: null,
        providerTurnId: null,
        nativeItemRef: null,
        parentItemId: null,
        ordinal: 3,
        status: "completed",
        title: null,
        startedAt: T0,
        completedAt: T1,
        updatedAt: T1,
        type: "web_search",
        patterns: ["effect rpc client"],
        results: [{ title: "Effect RPC" }],
      },
      {
        id: TurnItemId.make("item:sub:1"),
        threadId: THREAD_1,
        runId: RUN_1,
        nodeId: NODE_1,
        providerThreadId: null,
        providerTurnId: null,
        nativeItemRef: null,
        parentItemId: null,
        ordinal: 4,
        status: "running",
        title: null,
        startedAt: T0,
        completedAt: null,
        updatedAt: T1,
        type: "subagent",
        subagentId: NodeId.make("sub:1"),
        origin: "app_owned",
        driver: ProviderDriverKind.make("antigravity"),
        providerInstanceId: ProviderInstanceId.make("antigravity"),
        childThreadId: THREAD_SUB,
        prompt: "Audit TUI renderer",
        progress: "Running tests",
        result: null,
      },
      {
        id: TurnItemId.make("item:dyn:1"),
        threadId: THREAD_1,
        runId: RUN_1,
        nodeId: NODE_1,
        providerThreadId: null,
        providerTurnId: null,
        nativeItemRef: null,
        parentItemId: null,
        ordinal: 5,
        status: "completed",
        title: "Read issue",
        startedAt: T0,
        completedAt: T1,
        updatedAt: T1,
        type: "dynamic_tool",
        toolName: "linear_get_issue",
        input: {},
      },
    ];

    items.forEach((payload, index) => {
      state = applyThreadStreamItem(state, {
        kind: "event",
        sequence: index + 2,
        event: {
          id: EventId.make(`evt:tool:${String(index)}`),
          threadId: THREAD_1,
          occurredAt: T1,
          type: "turn-item.updated",
          payload,
        },
      });
    });

    const timeline = stripAnsi(renderThreadTimeline(state));
    assert.isTrue(timeline.includes("edit src/cli/tui.ts +42 -3"));
    assert.isTrue(timeline.includes("find tuiClient (1 hits)"));
    assert.isTrue(timeline.includes("web effect rpc client (1 results)"));
    assert.isTrue(timeline.includes("subagent[antigravity]"));
    assert.isTrue(timeline.includes("linear_get_issue Read issue"));
  });
});

describe("tuiRenderer slash commands, model resolution, and answers", () => {
  it("parses all slash commands and single-key approval shortcuts", () => {
    assert.deepStrictEqual(parseTuiCommand(""), { kind: "empty" });
    assert.deepStrictEqual(parseTuiCommand("/stop"), { kind: "stop" });
    assert.deepStrictEqual(parseTuiCommand("/approve"), { kind: "approve", decision: "accept" });
    assert.deepStrictEqual(parseTuiCommand("/approve looks safe"), {
      kind: "approve",
      decision: "accept",
      feedback: "looks safe",
    });
    assert.deepStrictEqual(parseTuiCommand("/allow"), {
      kind: "approve",
      decision: "acceptForSession",
    });
    assert.deepStrictEqual(parseTuiCommand("/deny too risky"), {
      kind: "deny",
      feedback: "too risky",
    });
    assert.deepStrictEqual(parseTuiCommand("/answer staging"), {
      kind: "answer",
      text: "staging",
    });
    assert.deepStrictEqual(parseTuiCommand("/models"), { kind: "models" });
    assert.deepStrictEqual(parseTuiCommand("/model claude/claude-opus-4-6"), {
      kind: "model",
      spec: "claude/claude-opus-4-6",
    });
    assert.deepStrictEqual(parseTuiCommand("/mode plan"), { kind: "mode", mode: "plan" });
    assert.deepStrictEqual(parseTuiCommand("/agents"), { kind: "agents" });
    assert.deepStrictEqual(parseTuiCommand("/subagent 2"), { kind: "subagent", target: "2" });
    assert.deepStrictEqual(parseTuiCommand("/back"), { kind: "back" });
    assert.deepStrictEqual(parseTuiCommand("/threads"), { kind: "threads" });
    assert.deepStrictEqual(parseTuiCommand("/new Fix tests"), {
      kind: "new",
      prompt: "Fix tests",
    });
    assert.deepStrictEqual(parseTuiCommand("/help"), { kind: "help" });
    assert.deepStrictEqual(parseTuiCommand("/quit"), { kind: "quit" });
    assert.deepStrictEqual(parseTuiCommand("/bogus"), { kind: "unknown", command: "/bogus" });

    // Single-key shortcuts activate ONLY when a pending approval is active.
    assert.deepStrictEqual(parseTuiCommand("y", { hasPendingApproval: true }), {
      kind: "approve",
      decision: "accept",
    });
    assert.deepStrictEqual(parseTuiCommand("a", { hasPendingApproval: true }), {
      kind: "approve",
      decision: "acceptForSession",
    });
    assert.deepStrictEqual(parseTuiCommand("n", { hasPendingApproval: true }), { kind: "deny" });
    assert.deepStrictEqual(parseTuiCommand("y", { hasPendingApproval: false }), {
      kind: "message",
      text: "y",
    });
  });

  it("resolves model specs, modes, user-input answers, and renders helpers", () => {
    const providers = [
      makeProvider("antigravity", "antigravity", [
        { slug: "gemini-3-pro", name: "Gemini 3 Pro", aliases: ["pro"] },
      ]),
      makeProvider("claude", "claude", [
        { slug: "claude-sonnet-4-6", name: "Claude Sonnet 4.6", aliases: ["sonnet"] },
      ]),
    ];
    const current = {
      instanceId: ProviderInstanceId.make("antigravity"),
      model: "gemini-3-pro",
    };

    assert.deepStrictEqual(resolveModelSelectionSpec("claude/sonnet", providers, current), {
      instanceId: ProviderInstanceId.make("claude"),
      model: "claude-sonnet-4-6",
    });
    assert.deepStrictEqual(resolveModelSelectionSpec("pro", providers, current), {
      instanceId: ProviderInstanceId.make("antigravity"),
      model: "gemini-3-pro",
    });
    assert.strictEqual(resolveModelSelectionSpec("unknown-provider/foo", providers, current), null);

    assert.deepStrictEqual(parseModeUpdate("full-access"), {
      kind: "runtime",
      mode: "full-access",
    });
    assert.deepStrictEqual(parseModeUpdate("plan"), { kind: "interaction", mode: "plan" });
    assert.strictEqual(parseModeUpdate("invalid"), null);

    const questions = [
      {
        id: "target",
        header: "Target",
        question: "Pick target",
        options: [
          { label: "Staging", description: "Staging env", value: "staging" },
          { label: "Prod", description: "Prod env", value: "prod" },
        ],
      },
    ];
    assert.deepStrictEqual(buildUserInputAnswers(questions, "1"), { target: "staging" });
    assert.deepStrictEqual(buildUserInputAnswers(questions, "Prod"), { target: "prod" });
    assert.deepStrictEqual(buildUserInputAnswers(questions, "custom-env"), {
      target: "custom-env",
    });

    assert.strictEqual(formatRelativeTime(T0, DateTime.toEpochMillis(T0) + 5_000), "just now");
    assert.strictEqual(formatRelativeTime(T0, DateTime.toEpochMillis(T0) + 120_000), "2m ago");
    assert.isTrue(
      stripAnsi(renderModelsList(providers, current)).includes("antigravity/gemini-3-pro"),
    );
    assert.isTrue(
      stripAnsi(renderAgentsList([makeThreadShell({ id: THREAD_1 })], THREAD_1)).includes("root"),
    );
    assert.isTrue(stripAnsi(renderHelpText()).includes("/approve"));
  });
});
