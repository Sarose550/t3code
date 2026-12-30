import * as NodeReadline from "node:readline";

import {
  NonBlankString,
  ThreadId,
  type ProjectId,
  type RuntimeRequestId,
  type TurnItemId,
} from "@t3tools/contracts/baseSchemas";
import type { ModelSelection } from "@t3tools/contracts/modelSelection";
import type { OrchestrationProjectShell } from "@t3tools/contracts/orchestrationProject";
import type {
  OrchestrationV2ThreadProjection,
  OrchestrationV2ThreadShell,
  OrchestrationV2ThreadStreamItem,
  OrchestrationV2TurnItem,
} from "@t3tools/contracts/orchestrationV2";
import {
  DEFAULT_PROVIDER_INTERACTION_MODE,
  DEFAULT_RUNTIME_MODE,
} from "@t3tools/contracts/providerPolicy";
import type { ServerConfig as ClientServerConfig } from "@t3tools/contracts/server";
import * as HostProcess from "@t3tools/shared/HostProcess";
import * as Clock from "effect/Clock";
import * as Console from "effect/Console";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Option from "effect/Option";
import * as Path from "effect/Path";
import * as Queue from "effect/Queue";
import * as Ref from "effect/Ref";
import * as Schema from "effect/Schema";
import * as Stream from "effect/Stream";
import * as Command from "effect/cli/Command";
import * as FetchHttpClient from "effect/http/FetchHttpClient";
import * as Flag from "effect/cli/Flag";

import { expandHomePath } from "../os-jank.ts";
import { baseDirFlag, type CliAuthLocationFlags } from "./config.ts";
import {
  TuiClientError,
  TuiServerNotRunningError,
  withTuiClient,
  type TuiClient,
} from "./tuiClient.ts";
import {
  ANSI,
  applyShellStreamItem,
  applyThreadStreamItem,
  buildUserInputAnswers,
  emptyShellState,
  emptyThreadState,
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
  renderTurnItem,
  resolveModelSelectionSpec,
  selectPickerThreads,
  type TuiShellState,
  type TuiThreadState,
} from "./tuiRenderer.ts";

const decodeThreadIdValue = Schema.decodeUnknownEffect(ThreadId);
const isTuiServerNotRunningError = Schema.is(TuiServerNotRunningError);
const isTuiClientError = Schema.is(TuiClientError);

type TerminalInputEvent =
  | { readonly _tag: "line"; readonly line: string }
  | { readonly _tag: "sigint" }
  | { readonly _tag: "close" };

interface TerminalUi {
  readonly nextEvent: Effect.Effect<TerminalInputEvent>;
  readonly setPrompt: (prompt: string) => Effect.Effect<void>;
  readonly writeBlock: (text: string) => Effect.Effect<void>;
  readonly writeStreamDelta: (chunk: string) => Effect.Effect<void>;
  readonly endStream: () => Effect.Effect<void>;
  readonly ringBell: () => Effect.Effect<void>;
}

const makeTerminalUi = Effect.fn("cli.tui.makeTerminalUi")(function* () {
  const inputQueue = yield* Queue.unbounded<TerminalInputEvent>();
  const isTty = Boolean(process.stdin.isTTY && process.stdout.isTTY);
  const rl = yield* Effect.acquireRelease(
    Effect.sync(() => {
      const iface = NodeReadline.createInterface({
        input: process.stdin,
        output: process.stdout,
        terminal: isTty,
        prompt: "> ",
      });
      iface.on("line", (line) => {
        Queue.offerUnsafe(inputQueue, { _tag: "line", line });
      });
      iface.on("SIGINT", () => {
        Queue.offerUnsafe(inputQueue, { _tag: "sigint" });
      });
      iface.on("close", () => {
        Queue.offerUnsafe(inputQueue, { _tag: "close" });
      });
      return iface;
    }),
    (iface) =>
      Effect.sync(() => {
        iface.close();
      }),
  );

  let streamingOpen = false;
  let pendingStreamText = "";
  let currentPrompt = "> ";

  const clearPromptLine = () => {
    if (!isTty) return;
    NodeReadline.clearLine(process.stdout, 0);
    NodeReadline.cursorTo(process.stdout, 0);
  };

  const restorePrompt = () => {
    if (!isTty) return;
    rl.setPrompt(currentPrompt);
    rl.prompt(true);
  };

  const flushBufferedStream = () => {
    if (pendingStreamText.length === 0) return;
    if (!streamingOpen) {
      process.stdout.write(`${ANSI.bold}${ANSI.brightGreen}[assistant]${ANSI.reset}\n`);
      streamingOpen = true;
    }
    process.stdout.write(pendingStreamText);
    pendingStreamText = "";
  };

  const ui: TerminalUi = {
    nextEvent: Queue.take(inputQueue),
    setPrompt: (prompt) =>
      Effect.sync(() => {
        currentPrompt = prompt;
        rl.setPrompt(prompt);
        if (!streamingOpen && isTty) {
          rl.prompt(true);
        }
      }),
    writeBlock: (text) =>
      Effect.sync(() => {
        clearPromptLine();
        flushBufferedStream();
        if (streamingOpen) {
          process.stdout.write("\n");
          streamingOpen = false;
        }
        process.stdout.write(`${text}\n`);
        restorePrompt();
      }),
    writeStreamDelta: (chunk) =>
      Effect.sync(() => {
        if (chunk.length === 0) return;
        if (rl.line.length > 0) {
          pendingStreamText += chunk;
          return;
        }
        if (!streamingOpen) {
          clearPromptLine();
          process.stdout.write(`${ANSI.bold}${ANSI.brightGreen}[assistant]${ANSI.reset}\n`);
          streamingOpen = true;
        }
        if (pendingStreamText.length > 0) {
          process.stdout.write(pendingStreamText);
          pendingStreamText = "";
        }
        process.stdout.write(chunk);
      }),
    endStream: () =>
      Effect.sync(() => {
        if (!streamingOpen && pendingStreamText.length === 0) return;
        clearPromptLine();
        flushBufferedStream();
        if (streamingOpen) {
          process.stdout.write("\n");
          streamingOpen = false;
        }
        restorePrompt();
      }),
    ringBell: () =>
      Effect.sync(() => {
        if (isTty) {
          process.stdout.write("\x07");
        }
      }),
  };

  return ui;
});

const resolveProjectSelection = Effect.fn("cli.tui.resolveProjectSelection")(function* (
  projects: ReadonlyArray<OrchestrationProjectShell>,
  identifier: string,
) {
  const trimmed = identifier.trim();
  const byId = projects.find((project) => project.id === trimmed);
  if (byId !== undefined) return byId;

  const path = yield* Path.Path;
  const cwd = yield* HostProcess.WorkingDirectory;
  const expanded = yield* expandHomePath(trimmed);
  const resolved = path.resolve(cwd, expanded);

  const contains = (root: string, candidate: string) => {
    const relative = path.relative(root, candidate);
    return (
      relative === "" ||
      (relative !== ".." && !relative.startsWith(`..${path.sep}`) && !path.isAbsolute(relative))
    );
  };

  const pathMatch = projects
    .filter((project) => contains(project.workspaceRoot, resolved))
    .toSorted((left, right) => right.workspaceRoot.length - left.workspaceRoot.length)[0];
  if (pathMatch !== undefined) return pathMatch;

  const lower = trimmed.toLowerCase();
  return projects.find((project) => project.title.toLowerCase() === lower);
});

function pickDefaultModelSelection(
  serverConfig: ClientServerConfig,
  project?: OrchestrationProjectShell,
): ModelSelection | null {
  if (project?.defaultModelSelection !== null && project?.defaultModelSelection !== undefined) {
    return project.defaultModelSelection;
  }
  const preferred =
    serverConfig.providers.find(
      (provider) => provider.enabled && provider.status === "ready" && provider.models.length > 0,
    ) ?? serverConfig.providers.find((provider) => provider.enabled && provider.models.length > 0);
  if (preferred === undefined) return null;
  const defaultModel = preferred.models.find((model) => model.isDefault) ?? preferred.models[0];
  if (defaultModel === undefined) return null;
  return { instanceId: preferred.instanceId, model: defaultModel.slug };
}

function titleFromPrompt(prompt: string | undefined): string {
  if (prompt === undefined) return "New TUI thread";
  const firstLine =
    prompt
      .trim()
      .split(/[\r\n]/, 1)[0]
      ?.trim() ?? "";
  if (firstLine.length === 0) return "New TUI thread";
  return firstLine.length <= 72 ? firstLine : `${firstLine.slice(0, 71)}…`;
}

function supportsActiveSteering(projection: OrchestrationV2ThreadProjection): boolean {
  const activeSession = projection.providerSessions.findLast(
    (session) => session.status === "ready",
  );
  return activeSession?.capabilities?.turns.supportsActiveSteering === true;
}

function computeThreadPrompt(state: TuiThreadState): string {
  const pending = getPendingRuntimeRequests(state);
  if (pending.some((item) => item.kind === "approval")) {
    return `${ANSI.bold}${ANSI.brightMagenta}[approval y/a/n]${ANSI.reset} > `;
  }
  if (pending.length > 0) {
    return `${ANSI.bold}${ANSI.brightMagenta}[question /answer]${ANSI.reset} > `;
  }
  const activeRun = getActiveRun(state.projection);
  if (activeRun !== null) {
    return `${ANSI.brightGreen}[${activeRun.status}]${ANSI.reset} > `;
  }
  return `${ANSI.cyan}>${ANSI.reset} `;
}

type ThreadViewExit =
  | { readonly kind: "quit" }
  | { readonly kind: "picker" }
  | { readonly kind: "switch"; readonly threadId: ThreadId; readonly pushBack: boolean }
  | { readonly kind: "back" };

const runLiveThreadView = Effect.fn("cli.tui.runLiveThreadView")(function* (input: {
  readonly client: TuiClient;
  readonly ui: TerminalUi;
  readonly serverConfig: ClientServerConfig;
  readonly shellRef: Ref.Ref<TuiShellState>;
  readonly threadId: ThreadId;
}) {
  const { client, ui, serverConfig, shellRef, threadId } = input;
  const threadStateRef = yield* Ref.make<TuiThreadState>(emptyThreadState());
  const announcedRequestIds = new Set<RuntimeRequestId>();
  const renderedItemKeys = new Map<TurnItemId, string>();
  const streamedMessageIds = new Set<string>();
  let announcedActiveRunId: string | null = null;
  let interruptRequestedForRunId: string | null = null;

  const projectTitleFor = Effect.fn("cli.tui.projectTitleFor")(function* (projectId: ProjectId) {
    const shell = yield* Ref.get(shellRef);
    return shell.projects.find((project) => project.id === projectId)?.title ?? projectId;
  });

  const announcePendingInteractions = Effect.fn("cli.tui.announcePendingInteractions")(function* (
    state: TuiThreadState,
  ) {
    const pending = getPendingRuntimeRequests(state);
    for (const interaction of pending) {
      if (announcedRequestIds.has(interaction.request.id)) continue;
      // Wait until the matching turn item has arrived if this is an approval/user_input,
      // unless only the runtime request exists in the initial snapshot.
      const hasDetail =
        interaction.turnItemId !== undefined ||
        (interaction.kind !== "approval" && interaction.kind !== "user_input");
      if (!hasDetail && state.synchronized) {
        continue;
      }
      announcedRequestIds.add(interaction.request.id);
      yield* ui.ringBell();
      yield* ui.writeBlock(renderPendingInteractionBox(interaction));
    }
  });

  const handleStreamItem = Effect.fn("cli.tui.handleStreamItem")(function* (
    item: OrchestrationV2ThreadStreamItem,
  ) {
    const previous = yield* Ref.get(threadStateRef);
    const next = applyThreadStreamItem(previous, item);
    yield* Ref.set(threadStateRef, next);

    if (item.kind === "snapshot" && next.projection !== null) {
      const projection = next.projection;
      for (const turnItem of projection.turnItems) {
        renderedItemKeys.set(turnItem.id, `${turnItem.status}:${turnItem.type}`);
      }
      for (const interaction of getPendingRuntimeRequests(next)) {
        announcedRequestIds.add(interaction.request.id);
      }
      const activeRun = getActiveRun(projection);
      announcedActiveRunId = activeRun?.id ?? null;
      const projectTitle = yield* projectTitleFor(projection.thread.projectId);
      const subagentCount = projection.subagents.filter(
        (subagent) => subagent.status === "running" || subagent.status === "waiting",
      ).length;
      const pendingCount = getPendingRuntimeRequests(next).length;
      const header = renderThreadHeader(
        projection.thread,
        projectTitle,
        subagentCount,
        pendingCount,
        activeRun?.status ?? "idle",
      );
      const timeline = renderThreadTimeline(next, 30);
      yield* ui.writeBlock(
        [
          `${ANSI.dim}${"─".repeat(78)}${ANSI.reset}`,
          header,
          `${ANSI.dim}${"─".repeat(78)}${ANSI.reset}`,
          timeline,
          `${ANSI.dim}Type a message, or /help for commands.${ANSI.reset}`,
        ].join("\n"),
      );
      yield* ui.setPrompt(computeThreadPrompt(next));
      return;
    }

    if (item.kind === "text-delta") {
      if (item.target === "message") {
        streamedMessageIds.add(item.id);
        yield* ui.writeStreamDelta(item.chunk);
        if (item.done === true) {
          yield* ui.endStream();
        }
      } else if (item.target === "turn-item") {
        const turnItem = next.projection?.turnItems.findLast((entry) => entry.id === item.id);
        if (turnItem?.type === "assistant_message") {
          streamedMessageIds.add(turnItem.messageId);
          yield* ui.writeStreamDelta(item.chunk);
          if (item.done === true) {
            yield* ui.endStream();
          }
        }
      }
      return;
    }

    if (item.kind !== "event" || next.projection === null) return;
    const event = item.event;

    switch (event.type) {
      case "turn-item.updated": {
        const turnItem: OrchestrationV2TurnItem = event.payload;
        if (turnItem.type === "approval_request" || turnItem.type === "user_input_request") {
          yield* ui.endStream();
          yield* announcePendingInteractions(next);
          yield* ui.setPrompt(computeThreadPrompt(next));
          return;
        }
        if (turnItem.type === "assistant_message") {
          if (streamedMessageIds.has(turnItem.messageId)) {
            if (!turnItem.streaming) {
              yield* ui.endStream();
            }
            return;
          }
          if (turnItem.streaming) {
            if (turnItem.text.length > 0) {
              streamedMessageIds.add(turnItem.messageId);
              yield* ui.writeStreamDelta(turnItem.text);
            }
            return;
          }
          const rendered = renderTurnItem(turnItem);
          if (rendered !== null) {
            yield* ui.writeBlock(rendered);
          }
          return;
        }
        if (turnItem.type === "reasoning") {
          return;
        }
        const renderKey = `${turnItem.status}:${turnItem.type}`;
        if (renderedItemKeys.get(turnItem.id) === renderKey) {
          return;
        }
        renderedItemKeys.set(turnItem.id, renderKey);
        const rendered = renderTurnItem(turnItem);
        if (rendered !== null) {
          yield* ui.writeBlock(rendered);
        }
        return;
      }
      case "runtime-request.updated": {
        if (event.payload.status === "pending") {
          yield* ui.endStream();
          yield* announcePendingInteractions(next);
        } else {
          announcedRequestIds.delete(event.payload.id);
          yield* ui.writeBlock(
            `${ANSI.dim}Request ${event.payload.id} -> ${event.payload.status}${event.payload.decision ? ` (${event.payload.decision})` : ""}${ANSI.reset}`,
          );
        }
        yield* ui.setPrompt(computeThreadPrompt(next));
        return;
      }
      case "run.created":
      case "run.updated": {
        const activeRun = getActiveRun(next.projection);
        const nextActiveId = activeRun?.id ?? null;
        if (nextActiveId !== announcedActiveRunId) {
          if (nextActiveId === null && announcedActiveRunId !== null) {
            yield* ui.endStream();
            const finished = next.projection.runs.find((run) => run.id === announcedActiveRunId);
            if (finished !== undefined) {
              const color =
                finished.status === "completed"
                  ? ANSI.green
                  : finished.status === "failed"
                    ? ANSI.brightRed
                    : ANSI.yellow;
              yield* ui.writeBlock(`${color}Run ${finished.status}.${ANSI.reset}`);
            }
            interruptRequestedForRunId = null;
          }
          announcedActiveRunId = nextActiveId;
        }
        yield* ui.setPrompt(computeThreadPrompt(next));
        return;
      }
      case "thread.model-selection-updated":
      case "thread.provider-switched":
      case "thread.runtime-mode-updated":
      case "thread.interaction-mode-updated": {
        const projectTitle = yield* projectTitleFor(event.payload.projectId);
        const activeRun = getActiveRun(next.projection);
        const subagentCount = next.projection.subagents.filter(
          (subagent) => subagent.status === "running" || subagent.status === "waiting",
        ).length;
        const pendingCount = getPendingRuntimeRequests(next).length;
        yield* ui.writeBlock(
          renderThreadHeader(
            event.payload,
            projectTitle,
            subagentCount,
            pendingCount,
            activeRun?.status ?? "idle",
          ),
        );
        return;
      }
      default:
        return;
    }
  });

  const streamFiber = yield* client.subscribeThread(threadId).pipe(
    Stream.runForEach(handleStreamItem),
    Effect.catch((error) =>
      ui.writeBlock(`${ANSI.brightRed}Thread stream error: ${error.message}${ANSI.reset}`),
    ),
    Effect.forkScoped,
  );

  try {
    while (true) {
      const event = yield* ui.nextEvent;
      if (event._tag === "close") {
        return { kind: "quit" } satisfies ThreadViewExit;
      }
      if (event._tag === "sigint") {
        const current = yield* Ref.get(threadStateRef);
        const activeRun = getActiveRun(current.projection);
        if (activeRun !== null && interruptRequestedForRunId !== activeRun.id) {
          interruptRequestedForRunId = activeRun.id;
          yield* client.interruptRun({ threadId, runId: activeRun.id }).pipe(
            Effect.catch(() => client.stopThread({ threadId })),
            Effect.catch((error) =>
              ui.writeBlock(`${ANSI.brightRed}Could not interrupt: ${error.message}${ANSI.reset}`),
            ),
          );
          yield* ui.writeBlock(
            `${ANSI.yellow}Interrupt requested. Press Ctrl+C again to exit.${ANSI.reset}`,
          );
          continue;
        }
        return { kind: "quit" } satisfies ThreadViewExit;
      }

      const currentState = yield* Ref.get(threadStateRef);
      const pending = getPendingRuntimeRequests(currentState);
      const hasPendingApproval = pending.some((entry) => entry.kind === "approval");
      const parsed = parseTuiCommand(event.line, { hasPendingApproval });

      switch (parsed.kind) {
        case "empty":
          continue;
        case "quit":
          return { kind: "quit" } satisfies ThreadViewExit;
        case "back":
          return { kind: "back" } satisfies ThreadViewExit;
        case "threads":
          return { kind: "picker" } satisfies ThreadViewExit;
        case "help":
          yield* ui.writeBlock(renderHelpText());
          continue;
        case "stop": {
          const activeRun = getActiveRun(currentState.projection);
          const stopEffect =
            activeRun !== null
              ? client.interruptRun({ threadId, runId: activeRun.id })
              : client.stopThread({ threadId });
          yield* stopEffect.pipe(
            Effect.andThen(ui.writeBlock(`${ANSI.yellow}Stop requested.${ANSI.reset}`)),
            Effect.catch((error) =>
              ui.writeBlock(`${ANSI.brightRed}${error.message}${ANSI.reset}`),
            ),
          );
          continue;
        }
        case "approve": {
          const target = pending.find((entry) => entry.kind === "approval") ?? pending[0];
          if (target === undefined) {
            yield* ui.writeBlock(`${ANSI.dim}No pending approval request.${ANSI.reset}`);
            continue;
          }
          yield* client
            .respondToRuntimeRequest({
              threadId,
              requestId: target.request.id,
              decision: parsed.decision,
              ...(parsed.feedback === undefined ? {} : { feedback: parsed.feedback }),
            })
            .pipe(
              Effect.andThen(
                ui.writeBlock(
                  `${ANSI.green}Sent ${parsed.decision} for ${target.request.id}.${ANSI.reset}`,
                ),
              ),
              Effect.catch((error) =>
                ui.writeBlock(`${ANSI.brightRed}${error.message}${ANSI.reset}`),
              ),
            );
          continue;
        }
        case "deny": {
          const target = pending.find((entry) => entry.kind === "approval") ?? pending[0];
          if (target === undefined) {
            yield* ui.writeBlock(`${ANSI.dim}No pending approval request.${ANSI.reset}`);
            continue;
          }
          yield* client
            .respondToRuntimeRequest({
              threadId,
              requestId: target.request.id,
              decision: "decline",
              ...(parsed.feedback === undefined ? {} : { feedback: parsed.feedback }),
            })
            .pipe(
              Effect.andThen(
                ui.writeBlock(`${ANSI.yellow}Denied request ${target.request.id}.${ANSI.reset}`),
              ),
              Effect.catch((error) =>
                ui.writeBlock(`${ANSI.brightRed}${error.message}${ANSI.reset}`),
              ),
            );
          continue;
        }
        case "answer": {
          const target = pending.find((entry) => entry.kind === "user_input") ?? pending[0];
          if (target === undefined) {
            yield* ui.writeBlock(`${ANSI.dim}No pending question to answer.${ANSI.reset}`);
            continue;
          }
          if (parsed.text.length === 0) {
            yield* ui.writeBlock(`${ANSI.yellow}Usage: /answer <text or option #>${ANSI.reset}`);
            continue;
          }
          const questions = target.questions ?? [];
          const answers =
            questions.length > 0
              ? buildUserInputAnswers(questions, parsed.text)
              : { answer: parsed.text };
          if (answers === null) {
            yield* ui.writeBlock(
              `${ANSI.yellow}Could not match '${parsed.text}' to an allowed option.${ANSI.reset}`,
            );
            continue;
          }
          yield* client
            .respondToRuntimeRequest({
              threadId,
              requestId: target.request.id,
              answers,
            })
            .pipe(
              Effect.andThen(
                ui.writeBlock(`${ANSI.green}Answered request ${target.request.id}.${ANSI.reset}`),
              ),
              Effect.catch((error) =>
                ui.writeBlock(`${ANSI.brightRed}${error.message}${ANSI.reset}`),
              ),
            );
          continue;
        }
        case "models": {
          yield* ui.writeBlock(
            renderModelsList(
              serverConfig.providers,
              currentState.projection?.thread.modelSelection,
            ),
          );
          continue;
        }
        case "model": {
          if (currentState.projection === null) {
            yield* ui.writeBlock(`${ANSI.dim}Thread is still loading...${ANSI.reset}`);
            continue;
          }
          if (parsed.spec.length === 0) {
            yield* ui.writeBlock(
              `${ANSI.yellow}Usage: /model <provider/model> or /model <model>${ANSI.reset}`,
            );
            continue;
          }
          const currentSelection = currentState.projection.thread.modelSelection;
          const resolved = resolveModelSelectionSpec(
            parsed.spec,
            serverConfig.providers,
            currentSelection,
          );
          if (resolved === null) {
            yield* ui.writeBlock(
              `${ANSI.yellow}Unknown provider or model '${parsed.spec}'. Use /models to list options.${ANSI.reset}`,
            );
            continue;
          }
          const updateEffect =
            resolved.instanceId !== currentSelection.instanceId
              ? client.switchProvider({ threadId, modelSelection: resolved })
              : client.setModelSelection({ threadId, modelSelection: resolved });
          yield* updateEffect.pipe(
            Effect.andThen(
              ui.writeBlock(
                `${ANSI.green}Model set to ${resolved.instanceId}/${resolved.model}.${ANSI.reset}`,
              ),
            ),
            Effect.catch((error) =>
              ui.writeBlock(`${ANSI.brightRed}${error.message}${ANSI.reset}`),
            ),
          );
          continue;
        }
        case "mode": {
          const parsedMode = parseModeUpdate(parsed.mode);
          if (parsedMode === null) {
            yield* ui.writeBlock(
              `${ANSI.yellow}Usage: /mode <approval-required|auto-accept-edits|auto|full-access|default|plan>${ANSI.reset}`,
            );
            continue;
          }
          const modeEffect =
            parsedMode.kind === "runtime"
              ? client.setRuntimeMode({ threadId, runtimeMode: parsedMode.mode })
              : client.setInteractionMode({ threadId, interactionMode: parsedMode.mode });
          yield* modeEffect.pipe(
            Effect.andThen(
              ui.writeBlock(`${ANSI.green}Mode updated to ${parsedMode.mode}.${ANSI.reset}`),
            ),
            Effect.catch((error) =>
              ui.writeBlock(`${ANSI.brightRed}${error.message}${ANSI.reset}`),
            ),
          );
          continue;
        }
        case "agents": {
          yield* client.getThreadFamily(threadId).pipe(
            Effect.flatMap((family) => ui.writeBlock(renderAgentsList(family.threads, threadId))),
            Effect.catch((error) =>
              ui.writeBlock(`${ANSI.brightRed}${error.message}${ANSI.reset}`),
            ),
          );
          continue;
        }
        case "subagent": {
          if (parsed.target.length === 0) {
            yield* ui.writeBlock(`${ANSI.yellow}Usage: /subagent <index or threadId>${ANSI.reset}`);
            continue;
          }
          const familyResult = yield* client.getThreadFamily(threadId).pipe(Effect.option);
          if (Option.isNone(familyResult)) {
            yield* ui.writeBlock(`${ANSI.brightRed}Could not load thread family.${ANSI.reset}`);
            continue;
          }
          const family = familyResult.value.threads;
          const numericIndex = /^\d+$/.test(parsed.target)
            ? Number.parseInt(parsed.target, 10)
            : Number.NaN;
          const targetThread: OrchestrationV2ThreadShell | undefined =
            Number.isInteger(numericIndex) && numericIndex >= 1 && numericIndex <= family.length
              ? family[numericIndex - 1]
              : family.find((member) => member.id === parsed.target);
          if (targetThread === undefined) {
            yield* ui.writeBlock(
              `${ANSI.yellow}No family thread matches '${parsed.target}'. Run /agents to list them.${ANSI.reset}`,
            );
            continue;
          }
          return {
            kind: "switch",
            threadId: targetThread.id,
            pushBack: true,
          } satisfies ThreadViewExit;
        }
        case "new": {
          const shell = yield* Ref.get(shellRef);
          const currentProjectId =
            currentState.projection?.thread.projectId ?? shell.projects[0]?.id;
          const project = shell.projects.find((candidate) => candidate.id === currentProjectId);
          if (project === undefined) {
            yield* ui.writeBlock(
              `${ANSI.yellow}No project available to launch a thread.${ANSI.reset}`,
            );
            continue;
          }
          const modelSelection =
            currentState.projection?.thread.modelSelection ??
            pickDefaultModelSelection(serverConfig, project);
          if (modelSelection === null) {
            yield* ui.writeBlock(`${ANSI.yellow}No enabled provider/model available.${ANSI.reset}`);
            continue;
          }
          const launched = yield* client
            .launchThread({
              projectId: project.id,
              title: titleFromPrompt(parsed.prompt),
              modelSelection,
              runtimeMode: currentState.projection?.thread.runtimeMode ?? DEFAULT_RUNTIME_MODE,
              interactionMode:
                currentState.projection?.thread.interactionMode ??
                DEFAULT_PROVIDER_INTERACTION_MODE,
              ...(parsed.prompt === undefined ? {} : { initialText: parsed.prompt }),
            })
            .pipe(
              Effect.tapError((error) =>
                ui.writeBlock(`${ANSI.brightRed}${error.message}${ANSI.reset}`),
              ),
              Effect.option,
            );
          if (Option.isSome(launched)) {
            return {
              kind: "switch",
              threadId: launched.value.threadId,
              pushBack: true,
            } satisfies ThreadViewExit;
          }
          continue;
        }
        case "unknown": {
          yield* ui.writeBlock(
            `${ANSI.yellow}Unknown command '${parsed.command}'. Type /help for available commands.${ANSI.reset}`,
          );
          continue;
        }
        case "message": {
          const projection = currentState.projection;
          const activeRun = getActiveRun(projection);
          const dispatchMode =
            activeRun === null
              ? ({ type: "start_immediately" } as const)
              : projection !== null && supportsActiveSteering(projection)
                ? ({ type: "steer_active", targetRunId: activeRun.id } as const)
                : ({ type: "queue_after_active" } as const);
          yield* client
            .sendMessage({
              threadId,
              text: parsed.text,
              dispatchMode,
            })
            .pipe(
              Effect.andThen(
                activeRun !== null
                  ? ui.writeBlock(
                      `${ANSI.dim}${dispatchMode.type === "steer_active" ? "Steered active run." : "Queued for next turn."}${ANSI.reset}`,
                    )
                  : Effect.void,
              ),
              Effect.catch((error) =>
                ui.writeBlock(`${ANSI.brightRed}${error.message}${ANSI.reset}`),
              ),
            );
          continue;
        }
      }
    }
  } finally {
    yield* Fiber.interrupt(streamFiber);
  }
});

type PickerOutcome =
  | { readonly kind: "quit" }
  | { readonly kind: "attach"; readonly threadId: ThreadId };

const runThreadPickerLoop = Effect.fn("cli.tui.runThreadPickerLoop")(function* (input: {
  readonly client: TuiClient;
  readonly ui: TerminalUi;
  readonly serverConfig: ClientServerConfig;
  readonly shellRef: Ref.Ref<TuiShellState>;
  readonly projectId?: ProjectId;
}) {
  const { client, ui, serverConfig, shellRef } = input;
  let query = "";
  const projectId = input.projectId;

  const renderPicker = Effect.fn("cli.tui.renderPicker")(function* () {
    const shell = yield* Ref.get(shellRef);
    const nowMs = yield* Clock.currentTimeMillis;
    yield* ui.writeBlock(
      renderThreadPicker(shell, {
        ...(projectId === undefined ? {} : { projectId }),
        ...(query.length === 0 ? {} : { query }),
        nowMs,
      }),
    );
    yield* ui.setPrompt(`${ANSI.cyan}picker>${ANSI.reset} `);
  });

  yield* renderPicker();

  while (true) {
    const event = yield* ui.nextEvent;
    if (event._tag === "close" || event._tag === "sigint") {
      return { kind: "quit" } satisfies PickerOutcome;
    }
    const raw = event.line.trim();
    const shell = yield* Ref.get(shellRef);
    const visible = selectPickerThreads(shell, {
      ...(projectId === undefined ? {} : { projectId }),
      ...(query.length === 0 ? {} : { query }),
    });

    if (raw.length === 0) {
      const first = visible[0];
      if (first !== undefined) {
        return { kind: "attach", threadId: first.id } satisfies PickerOutcome;
      }
      yield* renderPicker();
      continue;
    }

    const lower = raw.toLowerCase();
    if (lower === "q" || lower === "/quit" || lower === "/exit") {
      return { kind: "quit" } satisfies PickerOutcome;
    }
    if (lower === "r") {
      yield* renderPicker();
      continue;
    }
    if (lower === "n" || lower.startsWith("/new")) {
      const promptText = lower.startsWith("/new") ? raw.slice(4).trim() : "";
      const project =
        (projectId === undefined
          ? undefined
          : shell.projects.find((candidate) => candidate.id === projectId)) ?? shell.projects[0];
      if (project === undefined) {
        yield* ui.writeBlock(
          `${ANSI.yellow}No projects found on the server. Add a project first.${ANSI.reset}`,
        );
        continue;
      }
      const modelSelection = pickDefaultModelSelection(serverConfig, project);
      if (modelSelection === null) {
        yield* ui.writeBlock(
          `${ANSI.yellow}No enabled provider/model found on the server.${ANSI.reset}`,
        );
        continue;
      }
      const launched = yield* client
        .launchThread({
          projectId: project.id,
          title: titleFromPrompt(promptText.length > 0 ? promptText : undefined),
          modelSelection,
          runtimeMode: DEFAULT_RUNTIME_MODE,
          interactionMode: DEFAULT_PROVIDER_INTERACTION_MODE,
          ...(promptText.length > 0 ? { initialText: promptText } : {}),
        })
        .pipe(
          Effect.tapError((error) =>
            ui.writeBlock(`${ANSI.brightRed}${error.message}${ANSI.reset}`),
          ),
          Effect.option,
        );
      if (Option.isSome(launched)) {
        return { kind: "attach", threadId: launched.value.threadId } satisfies PickerOutcome;
      }
      continue;
    }
    if (raw.startsWith("/")) {
      query = raw.slice(1).trim();
      yield* renderPicker();
      continue;
    }
    if (/^\d+$/.test(raw)) {
      const index = Number.parseInt(raw, 10);
      const picked = index >= 1 ? visible[index - 1] : undefined;
      if (picked !== undefined) {
        return { kind: "attach", threadId: picked.id } satisfies PickerOutcome;
      }
      yield* ui.writeBlock(
        `${ANSI.yellow}No thread at index ${String(index)}. Choose 1-${String(visible.length)}.${ANSI.reset}`,
      );
      continue;
    }

    const byId = shell.threads.find((thread) => thread.id === raw);
    if (byId !== undefined) {
      return { kind: "attach", threadId: byId.id } satisfies PickerOutcome;
    }

    query = raw;
    yield* renderPicker();
  }
});

const runInteractiveLoop = Effect.fn("cli.tui.runInteractiveLoop")(function* (input: {
  readonly client: TuiClient;
  readonly initialThreadId?: ThreadId;
  readonly projectIdentifier?: string;
}) {
  const { client } = input;
  const serverConfig = yield* client.getServerConfig();
  const shellRef = yield* Ref.make<TuiShellState>(emptyShellState());
  const firstShellSnapshot = yield* Deferred.make<void>();

  const shellFiber = yield* client.subscribeShell().pipe(
    Stream.runForEach((item) =>
      Effect.gen(function* () {
        yield* Ref.update(shellRef, (state) => applyShellStreamItem(state, item));
        if (item.kind === "snapshot") {
          yield* Deferred.succeed(firstShellSnapshot, undefined);
        }
      }),
    ),
    Effect.catch(() => Deferred.succeed(firstShellSnapshot, undefined).pipe(Effect.asVoid)),
    Effect.forkScoped,
  );

  yield* Deferred.await(firstShellSnapshot).pipe(Effect.timeout("10 seconds"), Effect.ignore);

  let projectId: ProjectId | undefined;
  if (input.projectIdentifier !== undefined) {
    const shell = yield* Ref.get(shellRef);
    const matched = yield* resolveProjectSelection(shell.projects, input.projectIdentifier);
    if (matched === undefined) {
      yield* Fiber.interrupt(shellFiber);
      return yield* new TuiClientError({
        message: `No project matches '${input.projectIdentifier}'.`,
      });
    }
    projectId = matched.id;
  }

  const ui = yield* makeTerminalUi();
  const historyStack: Array<ThreadId> = [];
  let activeThreadId: ThreadId | undefined = input.initialThreadId;

  try {
    while (true) {
      if (activeThreadId === undefined) {
        const picked = yield* runThreadPickerLoop({
          client,
          ui,
          serverConfig,
          shellRef,
          ...(projectId === undefined ? {} : { projectId }),
        });
        if (picked.kind === "quit") return;
        activeThreadId = picked.threadId;
        continue;
      }

      const outcome = yield* runLiveThreadView({
        client,
        ui,
        serverConfig,
        shellRef,
        threadId: activeThreadId,
      });

      switch (outcome.kind) {
        case "quit":
          return;
        case "picker":
          historyStack.length = 0;
          activeThreadId = undefined;
          continue;
        case "switch":
          if (outcome.pushBack) {
            historyStack.push(activeThreadId);
          }
          activeThreadId = outcome.threadId;
          continue;
        case "back":
          activeThreadId = historyStack.pop();
          continue;
      }
    }
  } finally {
    yield* Fiber.interrupt(shellFiber);
  }
});

const reportTuiErrors = <A, E, R>(effect: Effect.Effect<A, E, R>) =>
  effect.pipe(
    Effect.tapError((error) =>
      isTuiServerNotRunningError(error) || isTuiClientError(error)
        ? Console.error(error.message)
        : Effect.void,
    ),
  );

export const runTui = Effect.fn("cli.tui.runTui")(function* (
  flags: CliAuthLocationFlags & {
    readonly project: Option.Option<string>;
  },
) {
  return yield* withTuiClient(flags, (client) =>
    runInteractiveLoop({
      client,
      ...(Option.isSome(flags.project) ? { projectIdentifier: flags.project.value } : {}),
    }),
  ).pipe(reportTuiErrors, Effect.provide(FetchHttpClient.layer));
});

export const runThreadAttach = Effect.fn("cli.tui.runThreadAttach")(function* (
  flags: CliAuthLocationFlags & {
    readonly thread: string;
  },
) {
  const threadId = yield* decodeThreadIdValue(flags.thread.trim()).pipe(
    Effect.mapError(
      (cause) =>
        new TuiClientError({
          message: `'${flags.thread}' is not a valid thread id.`,
          cause,
        }),
    ),
  );
  return yield* withTuiClient(flags, (client) =>
    runInteractiveLoop({
      client,
      initialThreadId: threadId,
    }),
  ).pipe(reportTuiErrors, Effect.provide(FetchHttpClient.layer));
});

const tuiProjectFlag = Flag.String("project").pipe(
  Flag.withSchema(NonBlankString),
  Flag.withDescription("Filter threads by project id, title, or path inside a project."),
  Flag.optional,
);

export const tuiCommand = Command.make("tui", {
  baseDir: baseDirFlag,
  project: tuiProjectFlag,
}).pipe(
  Command.withDescription("Interactive terminal UI to pick and attach to live T3 threads."),
  Command.withHandler((flags) => runTui(flags)),
);
