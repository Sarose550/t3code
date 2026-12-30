// oxlint-disable effecttsgo/node-builtin-import, effecttsgo/global-timers -- Integration tests run a real loopback Connect HTTP server against AntigravityDaemonAdapter.
import * as NodeFSP from "node:fs/promises";
import * as NodeHttp from "node:http";
import * as NodeOS from "node:os";
import * as NodePath from "node:path";

import { describe, expect, it } from "@effect/vitest";
import { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";
import * as AdapterHarness from "@t3tools/provider-testing/adapterHarness";
import * as Effect from "effect/Effect";

import type {
  AntigravityAgentStateUpdate,
  AntigravityCortexStep,
} from "../../provider/antigravityDaemonClient.ts";
import {
  makeAntigravityDaemonAdapter,
  makeHybridAntigravityAdapter,
} from "./AntigravityDaemonAdapter.ts";

const layerSession = AdapterHarness.testLayer();

function encodeConnectFrame(payload: unknown, flags = 0): Buffer {
  const body = Buffer.from(JSON.stringify(payload), "utf8");
  const header = Buffer.alloc(5);
  header[0] = flags;
  header.writeUInt32BE(body.length, 1);
  return Buffer.concat([header, body]);
}

function readRequestBody(req: NodeHttp.IncomingMessage): Promise<Buffer> {
  return new Promise((resolve, reject) => {
    const chunks: Array<Buffer> = [];
    req.on("data", (chunk: Buffer) => chunks.push(chunk));
    req.on("end", () => resolve(Buffer.concat(chunks)));
    req.on("error", reject);
  });
}

interface FakeDaemonState {
  readonly cliDataDir: string;
  readonly port: number;
  readonly startedCascades: Array<Record<string, unknown>>;
  readonly sentMessages: Array<Record<string, unknown>>;
  readonly cancellations: Array<string>;
  readonly interactions: Array<Record<string, unknown>>;
  stepsByCascade: Map<string, Array<AntigravityCortexStep>>;
  statusByCascade: Map<string, string>;
  readonly pushUpdate: (cascadeId: string, update: AntigravityAgentStateUpdate) => void;
  readonly endStreams: (cascadeId: string) => void;
  readonly close: () => Promise<void>;
}

async function createFakeDaemonServer(options?: {
  readonly initialCascades?: Record<
    string,
    { readonly status: string; readonly steps: ReadonlyArray<AntigravityCortexStep> }
  >;
  readonly onSendMessage?: (state: FakeDaemonState, body: Record<string, unknown>) => void;
  readonly onInteraction?: (state: FakeDaemonState, body: Record<string, unknown>) => void;
  readonly onCancel?: (state: FakeDaemonState, cascadeId: string) => void;
}): Promise<FakeDaemonState> {
  const cliDataDir = await NodeFSP.mkdtemp(NodePath.join(NodeOS.tmpdir(), "t3-agy-adapter-"));
  const daemonDir = NodePath.join(cliDataDir, "daemon");
  await NodeFSP.mkdir(daemonDir, { recursive: true });

  const startedCascades: Array<Record<string, unknown>> = [];
  const sentMessages: Array<Record<string, unknown>> = [];
  const cancellations: Array<string> = [];
  const interactions: Array<Record<string, unknown>> = [];
  const stepsByCascade = new Map<string, Array<AntigravityCortexStep>>();
  const statusByCascade = new Map<string, string>();
  const streamsByCascade = new Map<string, Set<NodeHttp.ServerResponse>>();
  const queuedUpdatesByCascade = new Map<string, Array<AntigravityAgentStateUpdate>>();

  if (options?.initialCascades !== undefined) {
    for (const [cid, entry] of Object.entries(options.initialCascades)) {
      stepsByCascade.set(cid, [...entry.steps]);
      statusByCascade.set(cid, entry.status);
    }
  }

  let nextCascadeCounter = 1;

  const pushUpdate = (cascadeId: string, update: AntigravityAgentStateUpdate) => {
    const streams = streamsByCascade.get(cascadeId);
    if (streams === undefined || streams.size === 0) {
      const queued = queuedUpdatesByCascade.get(cascadeId) ?? [];
      queued.push(update);
      queuedUpdatesByCascade.set(cascadeId, queued);
      return;
    }
    const frame = encodeConnectFrame({ update }, 0);
    for (const res of streams) {
      if (!res.writableEnded) res.write(frame);
    }
  };

  const endStreams = (cascadeId: string) => {
    const streams = streamsByCascade.get(cascadeId);
    if (streams === undefined) return;
    const eos = encodeConnectFrame({}, 2);
    for (const res of streams) {
      if (!res.writableEnded) res.end(eos);
    }
    streams.clear();
  };

  const server = NodeHttp.createServer(async (req, res) => {
    const rawBody = await readRequestBody(req);
    const rpcMethod = (req.url ?? "").split("/").at(-1) ?? "";

    if (rpcMethod === "StreamAgentStateUpdates") {
      const len = rawBody.readUInt32BE(1);
      const parsed = JSON.parse(rawBody.subarray(5, 5 + len).toString("utf8")) as {
        readonly conversationId: string;
      };
      const cid = parsed.conversationId;
      res.writeHead(200, { "Content-Type": "application/connect+json" });
      let set = streamsByCascade.get(cid);
      if (set === undefined) {
        set = new Set();
        streamsByCascade.set(cid, set);
      }
      set.add(res);
      res.on("close", () => {
        set?.delete(res);
      });

      const queued = queuedUpdatesByCascade.get(cid);
      if (queued !== undefined && queued.length > 0) {
        queuedUpdatesByCascade.delete(cid);
        for (const u of queued) {
          res.write(encodeConnectFrame({ update: u }, 0));
        }
      }
      return;
    }

    const body = JSON.parse(rawBody.toString("utf8") || "{}") as Record<string, unknown>;
    res.setHeader("Content-Type", "application/json");

    if (rpcMethod === "GetAllCascadeTrajectories") {
      const trajectorySummaries: Record<string, unknown> = {};
      for (const [cid, steps] of stepsByCascade) {
        trajectorySummaries[cid] = {
          trajectoryId: `traj-${cid}`,
          summary: `Session ${cid}`,
          status: statusByCascade.get(cid) ?? "CASCADE_RUN_STATUS_IDLE",
          stepCount: steps.length,
          lastModifiedTime: "2026-12-30T01:55:00.000Z",
        };
      }
      res.end(JSON.stringify({ trajectorySummaries }));
      return;
    }

    if (rpcMethod === "StartCascade") {
      startedCascades.push(body);
      const cascadeId =
        typeof body.cascadeId === "string" && body.cascadeId.length > 0
          ? body.cascadeId
          : `cascade-${nextCascadeCounter++}`;
      stepsByCascade.set(cascadeId, []);
      statusByCascade.set(cascadeId, "CASCADE_RUN_STATUS_IDLE");
      res.end(JSON.stringify({ cascadeId }));
      return;
    }

    if (rpcMethod === "GetCascadeTrajectorySteps") {
      const cid = String(body.cascadeId ?? "");
      res.end(JSON.stringify({ steps: stepsByCascade.get(cid) ?? [] }));
      return;
    }

    if (rpcMethod === "SendUserCascadeMessage") {
      sentMessages.push(body);
      res.end(JSON.stringify({}));
      options?.onSendMessage?.(state, body);
      return;
    }

    if (rpcMethod === "CancelCascadeInvocation") {
      const cid = String(body.cascadeId ?? "");
      cancellations.push(cid);
      res.end(JSON.stringify({}));
      options?.onCancel?.(state, cid);
      return;
    }

    if (rpcMethod === "HandleCascadeUserInteraction") {
      interactions.push(body);
      res.end(JSON.stringify({}));
      options?.onInteraction?.(state, body);
      return;
    }

    res.end(JSON.stringify({}));
  });

  await new Promise<void>((resolve) => {
    server.listen(0, "127.0.0.1", () => resolve());
  });
  const addr = server.address();
  if (addr === null || typeof addr === "string") {
    throw new Error("Expected TCP address");
  }

  await NodeFSP.writeFile(
    NodePath.join(daemonDir, "cli-server.json"),
    JSON.stringify({
      pid: process.pid,
      httpPort: addr.port,
      csrfToken: "csrf-adapter-test",
      lsVersion: "1.6.5",
      subclientType: "cli-server",
    }),
  );

  const state: FakeDaemonState = {
    cliDataDir,
    port: addr.port,
    startedCascades,
    sentMessages,
    cancellations,
    interactions,
    stepsByCascade,
    statusByCascade,
    pushUpdate,
    endStreams,
    close: async () => {
      for (const set of streamsByCascade.values()) {
        for (const res of set) {
          if (!res.writableEnded) res.end();
        }
      }
      await new Promise<void>((resolve) => server.close(() => resolve()));
      await NodeFSP.rm(cliDataDir, { recursive: true, force: true });
    },
  };

  return state;
}

const acquireFakeDaemon = (options?: Parameters<typeof createFakeDaemonServer>[0]) =>
  Effect.acquireRelease(
    Effect.promise(() => createFakeDaemonServer(options)),
    (state) => Effect.promise(() => state.close()),
  );

describe("AntigravityDaemonAdapter", () => {
  it.live("starts a shared-server cascade, streams step types, and completes cleanly", () =>
    Effect.gen(function* () {
      const daemon = yield* acquireFakeDaemon({
        onSendMessage: (state, body) => {
          const cid = String(body.cascadeId);
          setTimeout(() => {
            state.pushUpdate(cid, {
              conversationId: cid,
              trajectoryId: `traj-${cid}`,
              status: "CASCADE_RUN_STATUS_RUNNING",
              mainTrajectoryUpdate: {
                stepsUpdate: {
                  indices: [0, 1, 2, 3, 4, 5, 6, 7],
                  steps: [
                    {
                      type: "CORTEX_STEP_TYPE_USER_INPUT",
                      status: "CORTEX_STEP_STATUS_DONE",
                      userInput: { items: [{ text: "Build feature" }] },
                    },
                    {
                      type: "CORTEX_STEP_TYPE_PLANNER_RESPONSE",
                      status: "CORTEX_STEP_STATUS_RUNNING",
                      plannerResponse: {
                        thinking: "Planning the edits...",
                        response: "Working on it",
                      },
                    },
                    {
                      type: "CORTEX_STEP_TYPE_RUN_COMMAND",
                      status: "CORTEX_STEP_STATUS_DONE",
                      runCommand: {
                        commandLine: "pnpm test",
                        exitCode: 0,
                        combinedOutput: { full: "all tests passed" },
                      },
                    },
                    {
                      type: "CORTEX_STEP_TYPE_CODE_ACTION",
                      status: "CORTEX_STEP_STATUS_DONE",
                      codeAction: {
                        actionSpec: {
                          command: {
                            file: { absoluteUri: "file:///tmp/project/src/app.ts" },
                          },
                        },
                        actionResult: {
                          edit: {
                            diff: {
                              unifiedDiff: {
                                lines: [
                                  { text: "const x = 1;", type: "UNIFIED_DIFF_LINE_TYPE_DELETE" },
                                  { text: "const x = 2;", type: "UNIFIED_DIFF_LINE_TYPE_INSERT" },
                                ],
                              },
                            },
                          },
                        },
                      },
                    },
                    {
                      type: "CORTEX_STEP_TYPE_VIEW_FILE",
                      status: "CORTEX_STEP_STATUS_DONE",
                      viewFile: { absolutePathUri: "file:///tmp/project/README.md" },
                    },
                    {
                      type: "CORTEX_STEP_TYPE_SEARCH_WEB",
                      status: "CORTEX_STEP_STATUS_DONE",
                      searchWeb: { query: "connect protocol framing" },
                    },
                    {
                      type: "CORTEX_STEP_TYPE_INVOKE_SUBAGENT",
                      status: "CORTEX_STEP_STATUS_DONE",
                      invokeSubagent: {
                        subagents: [{ role: "Code Reviewer", initialPrompt: "Check edge cases" }],
                        result: "Looks good",
                      },
                    },
                    {
                      type: "CORTEX_STEP_TYPE_MCP_TOOL",
                      status: "CORTEX_STEP_STATUS_DONE",
                      mcpTool: {
                        toolName: "github_list_prs",
                        arguments: { repo: "t3code" },
                        result: { count: 2 },
                      },
                    },
                  ],
                },
              },
            });

            state.pushUpdate(cid, {
              conversationId: cid,
              trajectoryId: `traj-${cid}`,
              status: "CASCADE_RUN_STATUS_IDLE",
              mainTrajectoryUpdate: {
                stepsUpdate: {
                  indices: [1],
                  steps: [
                    {
                      type: "CORTEX_STEP_TYPE_PLANNER_RESPONSE",
                      status: "CORTEX_STEP_STATUS_DONE",
                      plannerResponse: {
                        thinking: "Planning the edits...",
                        response: "Working on it",
                        modifiedResponse: "Done building feature!",
                      },
                    },
                  ],
                },
              },
            });
          }, 25);
        },
      });

      const instanceId = ProviderInstanceId.make("antigravity-daemon-test");
      const adapter = yield* makeAntigravityDaemonAdapter({
        instanceId,
        cliDataDir: daemon.cliDataDir,
      });

      const harness = yield* AdapterHarness.open(adapter, {
        cwd: "/tmp/project",
        modelSelection: { instanceId, model: "gemini-4-neon" },
      });

      const thread = yield* harness.ensureThread();
      expect(daemon.startedCascades).toHaveLength(1);
      expect(daemon.startedCascades[0]?.workspaceUris).toEqual(["file:///tmp/project"]);
      expect(thread.currentProviderThread().nativeThreadRef?.nativeId).toBe("cascade-1");

      const { terminal } = yield* thread.turn("Build feature");
      expect(terminal.status).toBe("completed");
      expect(harness.assistantText()).toContain("Done building feature!");

      const items = harness.turnItems();
      expect(
        items.some((item) => item.type === "reasoning" && item.text === "Planning the edits..."),
      ).toBe(true);
      expect(
        items.some(
          (item) =>
            item.type === "command_execution" &&
            item.input === "pnpm test" &&
            item.output === "all tests passed" &&
            item.exitCode === 0,
        ),
      ).toBe(true);
      expect(
        items.some(
          (item) =>
            item.type === "file_change" &&
            item.fileName === "/tmp/project/src/app.ts" &&
            item.additions === 1 &&
            item.deletions === 1,
        ),
      ).toBe(true);
      expect(items.some((item) => item.type === "file_search")).toBe(true);
      expect(items.some((item) => item.type === "web_search")).toBe(true);
      expect(items.some((item) => item.type === "subagent")).toBe(true);
      expect(
        items.some((item) => item.type === "dynamic_tool" && item.toolName === "github_list_prs"),
      ).toBe(true);
      expect(harness.subagents()).toHaveLength(1);

      yield* harness.assertCanonicalInvariants();
    }).pipe(Effect.provide(layerSession)),
  );

  it.live("observes an existing CLI turn without calling SendUserCascadeMessage", () =>
    Effect.gen(function* () {
      const cid = "existing-cli-cascade";
      const daemon = yield* acquireFakeDaemon({
        initialCascades: {
          [cid]: {
            status: "CASCADE_RUN_STATUS_RUNNING",
            steps: [
              {
                type: "CORTEX_STEP_TYPE_USER_INPUT",
                status: "CORTEX_STEP_STATUS_DONE",
                userInput: { items: [{ text: "Old turn prompt" }] },
              },
              {
                type: "CORTEX_STEP_TYPE_PLANNER_RESPONSE",
                status: "CORTEX_STEP_STATUS_DONE",
                plannerResponse: { response: "Old turn reply" },
              },
              {
                type: "CORTEX_STEP_TYPE_USER_INPUT",
                status: "CORTEX_STEP_STATUS_DONE",
                userInput: { items: [{ text: "Current CLI turn" }] },
              },
            ],
          },
        },
      });

      const instanceId = ProviderInstanceId.make("antigravity-observe-test");
      const adapter = yield* makeAntigravityDaemonAdapter({
        instanceId,
        cliDataDir: daemon.cliDataDir,
      });

      const harness = yield* AdapterHarness.open(adapter, {
        initialNativeThreadId: cid,
        modelSelection: { instanceId, model: "gemini-4-neon" },
      });

      const thread = yield* harness.ensureThread();
      const turn = yield* thread.startTurn("Current CLI turn", {
        creationSource: "provider",
      });

      daemon.pushUpdate(cid, {
        conversationId: cid,
        status: "CASCADE_RUN_STATUS_IDLE",
        mainTrajectoryUpdate: {
          stepsUpdate: {
            indices: [3],
            steps: [
              {
                type: "CORTEX_STEP_TYPE_PLANNER_RESPONSE",
                status: "CORTEX_STEP_STATUS_DONE",
                plannerResponse: { response: "Live CLI response" },
              },
            ],
          },
        },
      });

      const terminal = yield* turn.awaitTerminal();
      expect(terminal.status).toBe("completed");
      expect(daemon.sentMessages).toHaveLength(0);
      expect(harness.assistantText()).toBe("Live CLI response");
      expect(harness.assistantText()).not.toContain("Old turn reply");

      yield* harness.assertCanonicalInvariants();
    }).pipe(Effect.provide(layerSession)),
  );

  it.live(
    "projects waiting interactions, forwards responses, and clears terminal-approved cards",
    () =>
      Effect.gen(function* () {
        const cid = "cascade-approval";
        const daemon = yield* acquireFakeDaemon({
          initialCascades: {
            [cid]: { status: "CASCADE_RUN_STATUS_IDLE", steps: [] },
          },
          onSendMessage: (state) => {
            setTimeout(() => {
              state.pushUpdate(cid, {
                conversationId: cid,
                trajectoryId: "traj-approval",
                status: "CASCADE_RUN_STATUS_WAITING",
                mainTrajectoryUpdate: {
                  stepsUpdate: {
                    indices: [0],
                    steps: [
                      {
                        type: "CORTEX_STEP_TYPE_RUN_COMMAND",
                        status: "CORTEX_STEP_STATUS_WAITING",
                        runCommand: { proposedCommandLine: "rm -rf build" },
                        requestedInteraction: {
                          runCommand: { proposedCommandLine: "rm -rf build" },
                        },
                      },
                    ],
                  },
                },
              });
            }, 20);
          },
          onInteraction: (state) => {
            setTimeout(() => {
              // Next step waits for permission, then gets resolved externally (e.g. from user's terminal).
              state.pushUpdate(cid, {
                conversationId: cid,
                trajectoryId: "traj-approval",
                status: "CASCADE_RUN_STATUS_WAITING",
                mainTrajectoryUpdate: {
                  stepsUpdate: {
                    indices: [0, 1],
                    steps: [
                      {
                        type: "CORTEX_STEP_TYPE_RUN_COMMAND",
                        status: "CORTEX_STEP_STATUS_DONE",
                        runCommand: { commandLine: "rm -rf build", exitCode: 0 },
                      },
                      {
                        type: "CORTEX_STEP_TYPE_GENERIC",
                        status: "CORTEX_STEP_STATUS_WAITING",
                        requestedInteraction: {
                          permission: { description: "Access workspace files" },
                        },
                      },
                    ],
                  },
                },
              });

              setTimeout(() => {
                state.pushUpdate(cid, {
                  conversationId: cid,
                  trajectoryId: "traj-approval",
                  status: "CASCADE_RUN_STATUS_IDLE",
                  mainTrajectoryUpdate: {
                    stepsUpdate: {
                      indices: [1, 2],
                      steps: [
                        {
                          type: "CORTEX_STEP_TYPE_GENERIC",
                          status: "CORTEX_STEP_STATUS_DONE",
                        },
                        {
                          type: "CORTEX_STEP_TYPE_PLANNER_RESPONSE",
                          status: "CORTEX_STEP_STATUS_DONE",
                          plannerResponse: { response: "All approved." },
                        },
                      ],
                    },
                  },
                });
              }, 30);
            }, 20);
          },
        });

        const instanceId = ProviderInstanceId.make("antigravity-approval-test");
        const adapter = yield* makeAntigravityDaemonAdapter({
          instanceId,
          cliDataDir: daemon.cliDataDir,
        });

        const harness = yield* AdapterHarness.open(adapter, {
          initialNativeThreadId: cid,
          modelSelection: { instanceId, model: "gemini-4-neon" },
        });

        const thread = yield* harness.ensureThread();
        const turn = yield* thread.startTurn("Clean build");

        const cmdReq = yield* turn.awaitRequest((r) => r.kind === "command");
        expect(cmdReq.responseCapability.type).toBe("live");
        expect(
          harness
            .turnItems()
            .some((item) => item.type === "approval_request" && item.requestId === cmdReq.id),
        ).toBe(true);

        yield* turn.respond({ requestId: cmdReq.id, decision: "accept" });
        expect(daemon.interactions).toEqual([
          {
            cascadeId: cid,
            interaction: {
              trajectoryId: "traj-approval",
              stepIndex: 0,
              runCommand: {
                confirm: true,
                proposedCommandLine: "rm -rf build",
                submittedCommandLine: "rm -rf build",
              },
            },
          },
        ]);

        const permReq = yield* turn.awaitRequest((r) => r.kind === "permission");
        const terminal = yield* turn.awaitTerminal();
        expect(terminal.status).toBe("completed");

        const finalPerm = harness.requests().find((r) => r.id === permReq.id);
        expect(finalPerm?.status).toBe("resolved");
        yield* harness.assertCanonicalInvariants();
      }).pipe(Effect.provide(layerSession)),
  );

  it.live("supports active steering, interrupt cancellation, and thread snapshot reading", () =>
    Effect.gen(function* () {
      const cid = "cascade-steer-cancel";
      const daemon = yield* acquireFakeDaemon({
        initialCascades: {
          [cid]: {
            status: "CASCADE_RUN_STATUS_IDLE",
            steps: [
              {
                type: "CORTEX_STEP_TYPE_USER_INPUT",
                status: "CORTEX_STEP_STATUS_DONE",
                metadata: { createdAt: "2026-12-30T01:00:00Z" },
                userInput: { items: [{ text: "Initial question" }] },
              },
              {
                type: "CORTEX_STEP_TYPE_PLANNER_RESPONSE",
                status: "CORTEX_STEP_STATUS_DONE",
                metadata: { createdAt: "2026-12-30T01:00:05Z" },
                plannerResponse: {
                  thinking: "Initial thought",
                  response: "Initial answer",
                },
              },
            ],
          },
        },
        onSendMessage: (state, body) => {
          if (body.continueExecution === true) return;
          setTimeout(() => {
            state.pushUpdate(cid, {
              conversationId: cid,
              status: "CASCADE_RUN_STATUS_RUNNING",
              mainTrajectoryUpdate: {
                stepsUpdate: {
                  indices: [2],
                  steps: [
                    {
                      type: "CORTEX_STEP_TYPE_PLANNER_RESPONSE",
                      status: "CORTEX_STEP_STATUS_RUNNING",
                      plannerResponse: { response: "Long task..." },
                    },
                  ],
                },
              },
            });
          }, 15);
        },
        onCancel: (state, canceledId) => {
          setTimeout(() => {
            state.pushUpdate(canceledId, {
              conversationId: canceledId,
              status: "CASCADE_RUN_STATUS_IDLE",
            });
          }, 15);
        },
      });

      const instanceId = ProviderInstanceId.make("antigravity-steer-test");
      const adapter = yield* makeAntigravityDaemonAdapter({
        instanceId,
        cliDataDir: daemon.cliDataDir,
      });

      const harness = yield* AdapterHarness.open(adapter, {
        initialNativeThreadId: cid,
        modelSelection: { instanceId, model: "gemini-4-neon" },
      });

      const thread = yield* harness.ensureThread();
      const snapshot = yield* thread.readSnapshot();
      expect(snapshot.messages.map((m) => ({ role: m.role, text: m.text }))).toEqual([
        { role: "user", text: "Initial question" },
        { role: "assistant", text: "Initial thought" },
        { role: "assistant", text: "Initial answer" },
      ]);
      expect(snapshot.reasoningMessageIds).toHaveLength(1);

      const turn = yield* thread.startTurn("Start long task");
      yield* turn.awaitStarted();
      yield* turn.steer("Actually focus on tests");
      expect(daemon.sentMessages.some((m) => m.continueExecution === true)).toBe(true);

      yield* turn.interrupt();
      const terminal = yield* turn.awaitTerminal();
      expect(daemon.cancellations).toEqual([cid]);
      expect(terminal.status).toBe("interrupted");
      yield* harness.assertCanonicalInvariants();
    }).pipe(Effect.provide(layerSession)),
  );

  it.live("makeHybridAntigravityAdapter routes between daemon and ACP adapters", () =>
    Effect.gen(function* () {
      const daemon = yield* acquireFakeDaemon();
      const instanceId = ProviderInstanceId.make("antigravity-hybrid-test");
      let acpOpenedCount = 0;

      const fakeAcpAdapter = ProviderAdapter.ProviderAdapter.of({
        instanceId,
        driver: "antigravity" as ProviderAdapter.ProviderAdapter["Service"]["driver"],
        getCapabilities: () => Effect.die("unused"),
        planSelectionTransition: () => Effect.succeed({ type: "apply_on_next_turn" }),
        openSession: () =>
          Effect.sync(() => {
            acpOpenedCount += 1;
          }).pipe(
            Effect.andThen(
              Effect.fail(
                new ProviderAdapter.ProviderAdapterOpenSessionError({
                  driver: "antigravity" as ProviderAdapter.ProviderAdapter["Service"]["driver"],
                  providerSessionId:
                    "acp-marker" as ProviderAdapter.ProviderAdapterOpenSessionInput["providerSessionId"],
                }),
              ),
            ),
          ),
      });

      const disabledHybrid = yield* makeHybridAntigravityAdapter({
        instanceId,
        useLiveCliDaemon: false,
        acpAdapter: fakeAcpAdapter,
        daemonOptions: { cliDataDir: daemon.cliDataDir },
      });

      const err = yield* AdapterHarness.open(disabledHybrid).pipe(Effect.flip);
      expect(err._tag).toBe("ProviderAdapterOpenSessionError");
      expect(acpOpenedCount).toBe(1);

      const enabledHybrid = yield* makeHybridAntigravityAdapter({
        instanceId,
        useLiveCliDaemon: true,
        acpAdapter: fakeAcpAdapter,
        daemonOptions: { cliDataDir: daemon.cliDataDir },
      });

      const harness = yield* AdapterHarness.open(enabledHybrid);
      expect(harness.capabilities.threads.canReadThreadSnapshot).toBe(true);
      expect(harness.capabilities.turns.supportsActiveSteering).toBe(true);
      expect(acpOpenedCount).toBe(1);
    }).pipe(Effect.provide(layerSession)),
  );

  it.live("maps permission scope/feedback and askQuestion user input answers accurately", () =>
    Effect.gen(function* () {
      const cid = "cascade-question-perm";
      const daemon = yield* acquireFakeDaemon({
        initialCascades: {
          [cid]: { status: "CASCADE_RUN_STATUS_IDLE", steps: [] },
        },
        onSendMessage: (state) => {
          setTimeout(() => {
            state.pushUpdate(cid, {
              conversationId: cid,
              trajectoryId: "traj-qp",
              status: "CASCADE_RUN_STATUS_WAITING",
              mainTrajectoryUpdate: {
                stepsUpdate: {
                  indices: [0],
                  steps: [
                    {
                      type: "CORTEX_STEP_TYPE_ASK_QUESTION",
                      status: "CORTEX_STEP_STATUS_WAITING",
                      requestedInteraction: {
                        askQuestion: {
                          questions: [
                            {
                              id: "env",
                              header: "Target",
                              question: "Which environment?",
                              options: [
                                { label: "Staging", value: "staging" },
                                { label: "Prod", value: "prod" },
                              ],
                            },
                          ],
                        },
                      },
                    },
                  ],
                },
              },
            });
          }, 15);
        },
        onInteraction: (state, body) => {
          const interaction = body.interaction as Record<string, unknown>;
          if ("askQuestion" in interaction) {
            setTimeout(() => {
              state.pushUpdate(cid, {
                conversationId: cid,
                trajectoryId: "traj-qp",
                status: "CASCADE_RUN_STATUS_WAITING",
                mainTrajectoryUpdate: {
                  stepsUpdate: {
                    indices: [0, 1],
                    steps: [
                      {
                        type: "CORTEX_STEP_TYPE_ASK_QUESTION",
                        status: "CORTEX_STEP_STATUS_DONE",
                      },
                      {
                        type: "CORTEX_STEP_TYPE_GENERIC",
                        status: "CORTEX_STEP_STATUS_WAITING",
                        requestedInteraction: {
                          permission: { description: "Run workspace deploy" },
                        },
                      },
                    ],
                  },
                },
              });
            }, 15);
          } else if ("permission" in interaction) {
            setTimeout(() => {
              state.pushUpdate(cid, {
                conversationId: cid,
                trajectoryId: "traj-qp",
                status: "CASCADE_RUN_STATUS_IDLE",
                mainTrajectoryUpdate: {
                  stepsUpdate: {
                    indices: [1, 2],
                    steps: [
                      {
                        type: "CORTEX_STEP_TYPE_GENERIC",
                        status: "CORTEX_STEP_STATUS_DONE",
                      },
                      {
                        type: "CORTEX_STEP_TYPE_PLANNER_RESPONSE",
                        status: "CORTEX_STEP_STATUS_DONE",
                        plannerResponse: { response: "Deployed to staging." },
                      },
                    ],
                  },
                },
              });
            }, 15);
          }
        },
      });

      const instanceId = ProviderInstanceId.make("antigravity-qp-test");
      const adapter = yield* makeAntigravityDaemonAdapter({
        instanceId,
        cliDataDir: daemon.cliDataDir,
      });

      const harness = yield* AdapterHarness.open(adapter, {
        initialNativeThreadId: cid,
        modelSelection: { instanceId, model: "gemini-4-neon" },
      });

      const thread = yield* harness.ensureThread();
      const turn = yield* thread.startTurn("Deploy");

      const qReq = yield* turn.awaitRequest((r) => r.kind === "user_input");
      expect(
        harness
          .turnItems()
          .some((item) => item.type === "user_input_request" && item.requestId === qReq.id),
      ).toBe(true);

      yield* turn.respond({
        requestId: qReq.id,
        decision: "accept",
        answers: { env: "staging" },
      });

      const pReq = yield* turn.awaitRequest((r) => r.kind === "permission");
      yield* turn.respond({
        requestId: pReq.id,
        decision: "acceptForSession",
        feedback: "ok for this workspace",
      });

      const terminal = yield* turn.awaitTerminal();
      expect(terminal.status).toBe("completed");
      expect(daemon.interactions).toEqual([
        {
          cascadeId: cid,
          interaction: {
            trajectoryId: "traj-qp",
            stepIndex: 0,
            askQuestion: {
              responses: [{ questionId: "env", selectedValues: ["staging"], freeText: "staging" }],
              cancelled: false,
            },
          },
        },
        {
          cascadeId: cid,
          interaction: {
            trajectoryId: "traj-qp",
            stepIndex: 1,
            permission: {
              allow: true,
              scope: "PERMISSION_SCOPE_WORKSPACE",
              userDenyInstruction: "ok for this workspace",
            },
          },
        },
      ]);

      yield* harness.assertCanonicalInvariants();
    }).pipe(Effect.provide(layerSession)),
  );
});
