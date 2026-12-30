// oxlint-disable effecttsgo/node-builtin-import -- Uses node:url for file:// workspace URI conversion and node:fs/node:path for ACP conversation detection.
import * as NodeFS from "node:fs";
import * as NodePath from "node:path";
import * as NodeURL from "node:url";

import { ANTIGRAVITY_DEFAULT_MODEL } from "@t3tools/contracts/model";
import {
  MessageId,
  NodeId,
  ProviderThreadId,
  ProviderTurnId,
  RuntimeRequestId,
  TurnItemId,
} from "@t3tools/contracts/baseSchemas";
import type {
  OrchestrationV2ConversationMessage,
  OrchestrationV2ProviderCapabilities,
  OrchestrationV2ProviderFailure,
  OrchestrationV2ProviderSession,
  OrchestrationV2ProviderThread,
  OrchestrationV2ProviderTurn,
  OrchestrationV2RuntimeRequest,
  OrchestrationV2Subagent,
  OrchestrationV2TurnItem,
  OrchestrationV2TurnItemStatus,
  OrchestrationV2UserInputQuestion,
} from "@t3tools/contracts/orchestrationV2";
import { ProviderDriverKind, type ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import type {
  ProviderApprovalDecision,
  ProviderApprovalOption,
  ProviderRequestKind,
  ProviderUserInputAnswers,
} from "@t3tools/contracts/providerPolicy";
import * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";
import * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";
import { acpSelectionTransition } from "@t3tools/provider-core/server/selectionTransition";
import * as Cause from "effect/Cause";
import * as SecureRandom from "effect/crypto/SecureRandom";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Option from "effect/Option";
import * as Queue from "effect/Queue";
import * as Result from "effect/Result";
import * as Schema from "effect/Schema";
import type * as Scope from "effect/Scope";
import * as Stream from "effect/Stream";

import { AntigravityProviderCapabilities } from "../../provider/acp/AntigravityConfig.ts";
import {
  cancelCascadeInvocation,
  ensureSharedAntigravityServer,
  extractHistoryMessagesFromSteps,
  findDaemonForCascade,
  getCascadeTrajectorySteps,
  handleCascadeUserInteraction,
  readAntigravityCliSummaries,
  resolveAntigravityCliDataDir,
  sendUserCascadeMessage,
  startCascade,
  streamAgentStateUpdates,
  type AntigravityAgentStateUpdate,
  type AntigravityCortexStep,
  type AntigravityDaemonEndpoint,
} from "../../provider/antigravityDaemonClient.ts";

const ANTIGRAVITY_DRIVER = ProviderDriverKind.make("antigravity");
const encodeJson = Schema.encodeSync(Schema.fromJsonString(Schema.Unknown));

class AntigravityDaemonRpcError extends Schema.TaggedError<AntigravityDaemonRpcError>()(
  "AntigravityDaemonRpcError",
  { cause: Schema.Defect() },
) {}

function openDaemonStreamSubscription(
  client: AntigravityDaemonClientApi,
  daemon: AntigravityDaemonEndpoint,
  conversationId: string,
  subscriberId: string,
): {
  readonly iterator: AsyncGenerator<AntigravityAgentStateUpdate, void, void>;
  readonly abort: () => void;
  readonly isAborted: () => boolean;
} {
  const controller = new AbortController();
  return {
    iterator: client.streamAgentStateUpdates(daemon, {
      conversationId,
      subscriberId,
      signal: controller.signal,
    }),
    abort: () => controller.abort(),
    isAborted: () => controller.signal.aborted,
  };
}

export const AntigravityDaemonProviderCapabilities: OrchestrationV2ProviderCapabilities = {
  ...AntigravityProviderCapabilities,
  threads: {
    ...AntigravityProviderCapabilities.threads,
    canReadThreadSnapshot: true,
  },
  turns: {
    ...AntigravityProviderCapabilities.turns,
    supportsActiveSteering: true,
  },
  checkpointing: {
    ...AntigravityProviderCapabilities.checkpointing,
    providerCanReadConversationSnapshot: true,
  },
};

export interface AntigravityDaemonClientApi {
  readonly findDaemonForCascade: typeof findDaemonForCascade;
  readonly ensureSharedAntigravityServer: typeof ensureSharedAntigravityServer;
  readonly getCascadeTrajectorySteps: typeof getCascadeTrajectorySteps;
  readonly startCascade: typeof startCascade;
  readonly sendUserCascadeMessage: typeof sendUserCascadeMessage;
  readonly cancelCascadeInvocation: typeof cancelCascadeInvocation;
  readonly handleCascadeUserInteraction: typeof handleCascadeUserInteraction;
  readonly streamAgentStateUpdates: typeof streamAgentStateUpdates;
  readonly readAntigravityCliSummaries: typeof readAntigravityCliSummaries;
}

const DEFAULT_DAEMON_CLIENT: AntigravityDaemonClientApi = {
  findDaemonForCascade,
  ensureSharedAntigravityServer,
  getCascadeTrajectorySteps,
  startCascade,
  sendUserCascadeMessage,
  cancelCascadeInvocation,
  handleCascadeUserInteraction,
  streamAgentStateUpdates,
  readAntigravityCliSummaries,
};

export interface AntigravityDaemonAdapterOptions {
  readonly instanceId: ProviderInstanceId;
  readonly cliDataDir?: string;
  readonly binaryPath?: string;
  readonly defaultModel?: Effect.Effect<string | undefined>;
  readonly supportsNativeGoals?: Effect.Effect<boolean>;
  readonly daemonClient?: Partial<AntigravityDaemonClientApi>;
}

export interface HybridAntigravityAdapterOptions {
  readonly instanceId: ProviderInstanceId;
  readonly useLiveCliDaemon:
    | boolean
    | ((
        input: ProviderAdapter.ProviderAdapterOpenSessionInput,
      ) => boolean | Effect.Effect<boolean>);
  readonly daemonOptions?: Omit<AntigravityDaemonAdapterOptions, "instanceId">;
  readonly acpAdapter: ProviderAdapter.ProviderAdapter["Service"];
  readonly profileDirectory?: string;
}

type WaitingInteractionSpec =
  | {
      readonly interactionType: "runCommand";
      readonly proposedCommandLine: string;
      readonly prompt: string;
    }
  | {
      readonly interactionType: "permission";
      readonly prompt: string;
      readonly reason?: string;
    }
  | {
      readonly interactionType: "filePermission";
      readonly absolutePathUri: string;
      readonly prompt: string;
      readonly readOnly: boolean;
    }
  | {
      readonly interactionType: "askQuestion";
      readonly questions: ReadonlyArray<OrchestrationV2UserInputQuestion>;
    }
  | {
      readonly interactionType: "elicitation";
      readonly prompt: string;
    };

interface PendingInteraction {
  readonly requestId: RuntimeRequestId;
  readonly nodeId: NodeId;
  readonly turnItemId: TurnItemId;
  readonly daemon: AntigravityDaemonEndpoint;
  readonly cascadeId: string;
  readonly trajectoryId: string | undefined;
  readonly stepIndex: number;
  readonly spec: WaitingInteractionSpec;
  readonly runtimeRequest: OrchestrationV2RuntimeRequest;
  readonly turnItem: OrchestrationV2TurnItem;
}

interface ActiveDaemonTurn {
  readonly input: ProviderAdapter.ProviderAdapterTurnInput;
  readonly cascadeId: string;
  readonly providerTurnId: ProviderTurnId;
  readonly daemon: AntigravityDaemonEndpoint;
  readonly abort: () => void;
  readonly pendingStepRequests: Map<number, PendingInteraction>;
  interruptRequested: boolean;
  fiber: Fiber.Fiber<void, never> | undefined;
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

function asString(value: unknown): string | undefined {
  return typeof value === "string" ? value : undefined;
}

function asNonEmptyString(value: unknown): string | undefined {
  if (typeof value !== "string") return undefined;
  const trimmed = value.trim();
  return trimmed.length > 0 ? trimmed : undefined;
}

function asInt(value: unknown): number | undefined {
  if (typeof value === "number" && Number.isInteger(value)) return value;
  if (typeof value === "string" && /^-?\d+$/.test(value.trim())) {
    const parsed = Number.parseInt(value.trim(), 10);
    if (Number.isInteger(parsed)) return parsed;
  }
  return undefined;
}

function fileUriToDisplayPath(uriOrPath: string): string {
  const trimmed = uriOrPath.trim();
  if (trimmed.startsWith("file://")) {
    try {
      return NodeURL.fileURLToPath(trimmed);
    } catch {
      return trimmed.slice("file://".length) || trimmed;
    }
  }
  return trimmed;
}

function parseStepDateTime(value: unknown, fallback: DateTime.Utc): DateTime.Utc {
  const raw = asNonEmptyString(value);
  if (raw === undefined) return fallback;
  return Option.getOrElse(DateTime.make(raw), () => fallback);
}

function mapStepStatus(status: string | undefined): OrchestrationV2TurnItemStatus {
  switch (status) {
    case "CORTEX_STEP_STATUS_DONE":
    case "CORTEX_STEP_STATUS_COMPLETED":
      return "completed";
    case "CORTEX_STEP_STATUS_WAITING":
      return "waiting";
    case "CORTEX_STEP_STATUS_ERROR":
    case "CORTEX_STEP_STATUS_FAILED":
      return "failed";
    case "CORTEX_STEP_STATUS_CANCELED":
    case "CORTEX_STEP_STATUS_CANCELLED":
      return "cancelled";
    case "CORTEX_STEP_STATUS_PENDING":
    case "CORTEX_STEP_STATUS_QUEUED":
      return "pending";
    default:
      return "running";
  }
}

function isTerminalStepStatus(status: string | undefined): boolean {
  return (
    status === "CORTEX_STEP_STATUS_DONE" ||
    status === "CORTEX_STEP_STATUS_COMPLETED" ||
    status === "CORTEX_STEP_STATUS_ERROR" ||
    status === "CORTEX_STEP_STATUS_FAILED" ||
    status === "CORTEX_STEP_STATUS_CANCELED" ||
    status === "CORTEX_STEP_STATUS_CANCELLED"
  );
}

function isActiveCascadeStatus(status: string | undefined): boolean {
  return (
    status === "CASCADE_RUN_STATUS_RUNNING" ||
    status === "CASCADE_RUN_STATUS_BUSY" ||
    status === "CASCADE_RUN_STATUS_WAITING" ||
    status === "CASCADE_RUN_STATUS_CANCELING"
  );
}

function extractCommandOutput(runCommand: Record<string, unknown> | undefined): string | undefined {
  if (runCommand === undefined) return undefined;
  const combined = runCommand.combinedOutput;
  if (typeof combined === "string") return combined;
  if (isRecord(combined)) {
    const full = asString(combined.full);
    if (full !== undefined) return full;
    const delta = asString(combined.delta);
    if (delta !== undefined) return delta;
  }
  const output = asString(runCommand.output) ?? asString(runCommand.stdout);
  return output;
}

function extractUnifiedDiff(codeAction: Record<string, unknown> | undefined): {
  readonly diffStr?: string;
  readonly additions?: number;
  readonly deletions?: number;
} {
  if (codeAction === undefined) return {};
  const actionResult = isRecord(codeAction.actionResult) ? codeAction.actionResult : undefined;
  const edit = isRecord(actionResult?.edit) ? actionResult.edit : undefined;
  const diff = isRecord(edit?.diff) ? edit.diff : undefined;
  const unifiedDiff = isRecord(diff?.unifiedDiff) ? diff.unifiedDiff : undefined;
  const lines = Array.isArray(unifiedDiff?.lines) ? unifiedDiff.lines : undefined;
  if (lines === undefined || lines.length === 0) return {};

  let additions = 0;
  let deletions = 0;
  const rendered: Array<string> = [];
  for (const rawLine of lines) {
    if (!isRecord(rawLine)) continue;
    const text = asString(rawLine.text) ?? "";
    const lineType = asString(rawLine.type) ?? "";
    if (lineType.includes("INSERT")) {
      additions += 1;
      rendered.push(`+${text}`);
    } else if (lineType.includes("DELETE")) {
      deletions += 1;
      rendered.push(`-${text}`);
    } else {
      rendered.push(` ${text}`);
    }
  }
  return {
    diffStr: rendered.join("\n"),
    additions,
    deletions,
  };
}

function extractCodeActionFileInfo(step: AntigravityCortexStep): {
  readonly fileName: string;
  readonly operation: "create" | "edit" | "delete";
} {
  const codeAction = isRecord(step.codeAction) ? step.codeAction : undefined;
  const actionSpec = isRecord(codeAction?.actionSpec) ? codeAction.actionSpec : undefined;
  const command = isRecord(actionSpec?.command) ? actionSpec.command : undefined;
  const commandFile = isRecord(command?.file) ? command.file : undefined;
  const createFile = isRecord(actionSpec?.createFile) ? actionSpec.createFile : undefined;
  const createPath = isRecord(createFile?.path) ? createFile.path : undefined;
  const deleteFile = isRecord(actionSpec?.deleteFile) ? actionSpec.deleteFile : undefined;
  const deletePath = isRecord(deleteFile?.path) ? deleteFile.path : undefined;
  const fileChange = isRecord(step.fileChange) ? step.fileChange : undefined;
  const proposeCode = isRecord(step.proposeCode) ? step.proposeCode : undefined;

  const rawUri =
    asNonEmptyString(commandFile?.absoluteUri) ??
    asNonEmptyString(createPath?.absoluteUri) ??
    asNonEmptyString(deletePath?.absoluteUri) ??
    asNonEmptyString(fileChange?.absolutePathUri) ??
    asNonEmptyString(fileChange?.path) ??
    asNonEmptyString(proposeCode?.absolutePathUri) ??
    asNonEmptyString(proposeCode?.path) ??
    "file";

  const operation: "create" | "edit" | "delete" =
    createFile !== undefined ? "create" : deleteFile !== undefined ? "delete" : "edit";

  return {
    fileName: fileUriToDisplayPath(rawUri) || "file",
    operation,
  };
}

function parseAskQuestionSpecs(
  raw: Record<string, unknown>,
  stepIndex: number,
): ReadonlyArray<OrchestrationV2UserInputQuestion> {
  const rawQuestions = Array.isArray(raw.questions)
    ? raw.questions
    : isRecord(raw.question)
      ? [raw.question]
      : [];

  const parsed: Array<OrchestrationV2UserInputQuestion> = [];
  for (const [idx, entry] of rawQuestions.entries()) {
    if (!isRecord(entry)) continue;
    const id = asNonEmptyString(entry.id) ?? `question_${stepIndex}_${idx}`;
    const questionText =
      asNonEmptyString(entry.question) ??
      asNonEmptyString(entry.prompt) ??
      asNonEmptyString(entry.text) ??
      "Please respond";
    const header = asNonEmptyString(entry.header) ?? asNonEmptyString(entry.title) ?? "Question";
    const rawOptions = Array.isArray(entry.options) ? entry.options : [];
    const options = rawOptions
      .map((opt, optIdx) => {
        if (typeof opt === "string" && opt.trim().length > 0) {
          return { label: opt.trim(), description: opt.trim(), value: opt.trim() };
        }
        if (!isRecord(opt)) return undefined;
        const label =
          asNonEmptyString(opt.label) ??
          asNonEmptyString(opt.text) ??
          asNonEmptyString(opt.value) ??
          `Option ${optIdx + 1}`;
        const description = asNonEmptyString(opt.description) ?? label;
        const value = asNonEmptyString(opt.value);
        return {
          label,
          description,
          ...(value === undefined ? {} : { value }),
        };
      })
      .filter((opt): opt is NonNullable<typeof opt> => opt !== undefined);

    parsed.push({
      id,
      header,
      question: questionText,
      options,
      ...(typeof entry.multiSelect === "boolean" ? { multiSelect: entry.multiSelect } : {}),
      ...(typeof entry.allowCustomAnswer === "boolean"
        ? { allowCustomAnswer: entry.allowCustomAnswer }
        : { allowCustomAnswer: true }),
    });
  }

  if (parsed.length === 0) {
    const fallbackPrompt =
      asNonEmptyString(raw.prompt) ?? asNonEmptyString(raw.question) ?? "Input requested";
    parsed.push({
      id: `question_${stepIndex}_0`,
      header: "Question",
      question: fallbackPrompt,
      options: [],
      allowCustomAnswer: true,
    });
  }

  return parsed;
}

function extractWaitingInteractionSpec(
  step: AntigravityCortexStep,
  stepIndex: number,
): WaitingInteractionSpec | undefined {
  const isWaiting = step.status === "CORTEX_STEP_STATUS_WAITING";
  const req = isRecord(step.requestedInteraction) ? step.requestedInteraction : undefined;

  if (!isWaiting && (req === undefined || isTerminalStepStatus(step.status))) {
    return undefined;
  }

  if (req !== undefined) {
    if (isRecord(req.runCommand)) {
      const cmd =
        asNonEmptyString(req.runCommand.proposedCommandLine) ??
        asNonEmptyString(req.runCommand.commandLine) ??
        asNonEmptyString(step.runCommand?.proposedCommandLine) ??
        asNonEmptyString(step.runCommand?.commandLine) ??
        "";
      return {
        interactionType: "runCommand",
        proposedCommandLine: cmd,
        prompt: cmd ? `Run command: ${cmd}` : "Approve command execution",
      };
    }

    if (isRecord(req.filePermission)) {
      const uri =
        asNonEmptyString(req.filePermission.absolutePathUri) ??
        asNonEmptyString(req.filePermission.path) ??
        "";
      const displayPath = uri ? fileUriToDisplayPath(uri) : "file";
      const readOnly =
        req.filePermission.readOnly === true || req.filePermission.accessType === "READ";
      return {
        interactionType: "filePermission",
        absolutePathUri: uri,
        readOnly,
        prompt:
          asNonEmptyString(req.filePermission.description) ??
          (readOnly ? `Read ${displayPath}` : `Modify ${displayPath}`),
      };
    }

    if (isRecord(req.permission)) {
      const prompt =
        asNonEmptyString(req.permission.description) ??
        asNonEmptyString(req.permission.prompt) ??
        asNonEmptyString(req.permission.title) ??
        "Permission requested";
      const reason = asNonEmptyString(req.permission.reason);
      return {
        interactionType: "permission",
        prompt,
        ...(reason === undefined ? {} : { reason }),
      };
    }

    if (isRecord(req.askQuestion)) {
      return {
        interactionType: "askQuestion",
        questions: parseAskQuestionSpecs(req.askQuestion, stepIndex),
      };
    }

    if (isRecord(req.elicitation)) {
      return {
        interactionType: "elicitation",
        prompt:
          asNonEmptyString(req.elicitation.message) ??
          asNonEmptyString(req.elicitation.prompt) ??
          "Additional input requested",
      };
    }
  }

  if (!isWaiting) return undefined;

  if (step.type === "CORTEX_STEP_TYPE_RUN_COMMAND" || step.type === "CORTEX_STEP_TYPE_SHELL_EXEC") {
    const cmd =
      asNonEmptyString(step.runCommand?.proposedCommandLine) ??
      asNonEmptyString(step.runCommand?.commandLine) ??
      "";
    return {
      interactionType: "runCommand",
      proposedCommandLine: cmd,
      prompt: cmd ? `Run command: ${cmd}` : "Approve command execution",
    };
  }

  if (step.type === "CORTEX_STEP_TYPE_ASK_QUESTION" || isRecord(step.askQuestion)) {
    return {
      interactionType: "askQuestion",
      questions: parseAskQuestionSpecs(
        isRecord(step.askQuestion) ? step.askQuestion : {},
        stepIndex,
      ),
    };
  }

  return {
    interactionType: "permission",
    prompt: asNonEmptyString(step.permissions?.description) ?? `Approval required for ${step.type}`,
  };
}

function defaultApprovalOptions(
  spec: WaitingInteractionSpec,
): ReadonlyArray<ProviderApprovalOption> {
  if (spec.interactionType === "askQuestion") return [];
  if (spec.interactionType === "runCommand" || spec.interactionType === "elicitation") {
    return [
      { decision: "accept", label: "Allow once" },
      { decision: "decline", label: "Deny" },
      { decision: "cancel", label: "Cancel" },
    ];
  }
  return [
    { decision: "accept", label: "Allow once" },
    { decision: "acceptForSession", label: "Allow for workspace", scope: "project" },
    { decision: "acceptAlways", label: "Allow always" },
    { decision: "decline", label: "Deny" },
    { decision: "cancel", label: "Cancel" },
  ];
}

function formatAskQuestionResponses(
  questions: ReadonlyArray<OrchestrationV2UserInputQuestion>,
  answers: ProviderUserInputAnswers | undefined,
): ReadonlyArray<Record<string, unknown>> {
  if (answers === undefined) return [];
  return questions.map((question) => {
    const value = answers[question.id];
    const selectedValues = Array.isArray(value)
      ? value.map((item) => String(item))
      : value === undefined || value === null
        ? []
        : [String(value)];
    return {
      questionId: question.id,
      selectedValues,
      ...(selectedValues.length === 1 ? { freeText: selectedValues[0] } : {}),
    };
  });
}

function mapDecisionToPermissionScope(decision: ProviderApprovalDecision): string {
  switch (decision) {
    case "acceptForSession":
      return "PERMISSION_SCOPE_WORKSPACE";
    case "acceptAlways":
      return "PERMISSION_SCOPE_GLOBAL";
    default:
      return "PERMISSION_SCOPE_ONCE";
  }
}

function buildInteractionResponsePayload(
  spec: WaitingInteractionSpec,
  input: ProviderAdapter.ProviderAdapterRuntimeRequestResponseInput,
): Record<string, unknown> {
  const decision: ProviderApprovalDecision = input.decision ?? "accept";
  const accept =
    decision === "accept" || decision === "acceptForSession" || decision === "acceptAlways";
  const scope = mapDecisionToPermissionScope(decision);

  switch (spec.interactionType) {
    case "runCommand":
      return {
        runCommand: {
          confirm: accept,
          proposedCommandLine: spec.proposedCommandLine,
          submittedCommandLine: spec.proposedCommandLine,
        },
      };
    case "permission":
      return {
        permission: {
          allow: accept,
          scope,
          ...(input.feedback ? { userDenyInstruction: input.feedback } : {}),
        },
      };
    case "filePermission":
      return {
        filePermission: {
          allow: accept,
          scope,
          absolutePathUri: spec.absolutePathUri,
        },
      };
    case "askQuestion":
      return {
        askQuestion: {
          responses: formatAskQuestionResponses(spec.questions, input.answers),
          cancelled: decision === "cancel" || decision === "decline",
        },
      };
    case "elicitation": {
      const contentPayload =
        input.answers !== undefined
          ? JSON.stringify(input.answers)
          : input.feedback !== undefined
            ? JSON.stringify({ feedback: input.feedback })
            : undefined;
      return {
        elicitation: {
          action: accept ? "accept" : "decline",
          ...(contentPayload === undefined ? {} : { contentJson: contentPayload }),
        },
      };
    }
  }
}

function extractStepErrorMessage(step: AntigravityCortexStep): string {
  const err = isRecord(step.errorMessage) ? step.errorMessage : undefined;
  return (
    asNonEmptyString(err?.message) ??
    asNonEmptyString(err?.userErrorMessage) ??
    asNonEmptyString(err?.shortError) ??
    asNonEmptyString(err?.error) ??
    "Antigravity execution failed."
  );
}

function extractTrajectoryId(
  update: AntigravityAgentStateUpdate,
  step?: AntigravityCortexStep,
): string | undefined {
  if (asNonEmptyString(update.trajectoryId) !== undefined) {
    return update.trajectoryId;
  }
  const sourceInfo = isRecord(step?.metadata?.sourceTrajectoryStepInfo)
    ? step.metadata.sourceTrajectoryStepInfo
    : undefined;
  return asNonEmptyString(sourceInfo?.trajectoryId);
}

export const makeAntigravityDaemonAdapter = Effect.fn("makeAntigravityDaemonAdapter")(function* (
  options: AntigravityDaemonAdapterOptions,
) {
  const idAllocator = yield* IdAllocator.IdAllocatorV2;
  const random = yield* SecureRandom.SecureRandom;
  const client: AntigravityDaemonClientApi = {
    ...DEFAULT_DAEMON_CLIENT,
    ...options.daemonClient,
  };
  const cliDataDir = options.cliDataDir ?? resolveAntigravityCliDataDir();

  const resolveCapabilities = Effect.fn("AntigravityDaemonAdapter.getCapabilities")(function* () {
    const nativeGoals = yield* options.supportsNativeGoals ?? Effect.succeed(false);
    return {
      ...AntigravityDaemonProviderCapabilities,
      turns: {
        ...AntigravityDaemonProviderCapabilities.turns,
        supportsNativeGoals: nativeGoals,
      },
    } satisfies OrchestrationV2ProviderCapabilities;
  });

  const resolveDaemonForCascade = (cascadeId: string) =>
    Effect.tryPromise({
      try: async () => {
        const found = await client.findDaemonForCascade(cascadeId, cliDataDir);
        if (found !== undefined) return found;
        return await client.ensureSharedAntigravityServer({
          cliDataDir,
          ...(options.binaryPath === undefined ? {} : { binaryPath: options.binaryPath }),
        });
      },
      catch: (cause) => new AntigravityDaemonRpcError({ cause }),
    });

  return ProviderAdapter.ProviderAdapter.of({
    instanceId: options.instanceId,
    driver: ANTIGRAVITY_DRIVER,
    getCapabilities: resolveCapabilities,
    planSelectionTransition: Effect.fn("AntigravityDaemonAdapter.planSelectionTransition")(
      (transition) => Effect.succeed(acpSelectionTransition(transition)),
    ),
    openSession: Effect.fn("AntigravityDaemonAdapter.openSession")(function* (
      input: ProviderAdapter.ProviderAdapterOpenSessionInput,
    ): Effect.fn.Return<
      ProviderAdapter.ProviderAdapterSessionRuntime,
      ProviderAdapter.ProviderAdapterError,
      Scope.Scope
    > {
      const sessionScope = yield* Effect.scope;
      const openedAt = yield* DateTime.now;
      const capabilities = yield* resolveCapabilities();
      const events = yield* Queue.unbounded<ProviderAdapter.ProviderAdapterEvent, Cause.Done>();

      let nativeThreadId: string | null = input.initialNativeThreadId ?? null;
      const boundThreads = new Map<ProviderThreadId, OrchestrationV2ProviderThread>();
      const activeTurns = new Map<ProviderThreadId, ActiveDaemonTurn>();
      const pendingInteractions = new Map<RuntimeRequestId, PendingInteraction>();
      const sessionAbortHandlers = new Set<() => void>();

      let providerSession: OrchestrationV2ProviderSession = {
        id: input.providerSessionId,
        driver: ANTIGRAVITY_DRIVER,
        providerInstanceId: options.instanceId,
        status: "ready",
        cwd: input.runtimePolicy.cwd ?? process.cwd(),
        model: input.modelSelection.model,
        capabilities,
        extensionStatuses: [],
        createdAt: openedAt,
        updatedAt: openedAt,
        lastError: null,
      };

      const emit = (event: ProviderAdapter.ProviderAdapterEvent) =>
        Queue.offer(events, event).pipe(Effect.asVoid);

      yield* Effect.addFinalizer(() =>
        Effect.gen(function* () {
          for (const abort of sessionAbortHandlers) {
            abort();
          }
          sessionAbortHandlers.clear();
          const fibers = [...activeTurns.values()]
            .map((turn) => turn.fiber)
            .filter((fiber): fiber is Fiber.Fiber<void, never> => fiber !== undefined);
          for (const fiber of fibers) {
            yield* Fiber.interrupt(fiber);
          }
          activeTurns.clear();
          pendingInteractions.clear();
          yield* Queue.end(events).pipe(Effect.ignore);
        }),
      );

      const updateSessionStatus = (
        status: OrchestrationV2ProviderSession["status"],
        lastError: string | null = null,
      ) =>
        DateTime.now.pipe(
          Effect.flatMap((now) => {
            providerSession = {
              ...providerSession,
              status,
              updatedAt: now,
              lastError,
            };
            return emit({
              type: "provider_session.updated",
              driver: ANTIGRAVITY_DRIVER,
              providerSession,
            });
          }),
        );

      const ensureThread: ProviderAdapter.ProviderAdapterSessionRuntime["ensureThread"] = Effect.fn(
        "AntigravityDaemonAdapter.ensureThread",
      )(function* (threadInput) {
        const now = yield* DateTime.now;
        const cwd = threadInput.runtimePolicy.cwd ?? providerSession.cwd;
        let cascadeId = threadInput.forceNewNativeThread
          ? null
          : (threadInput.existingProviderThread?.nativeThreadRef?.nativeId ?? nativeThreadId);

        if (cascadeId === null || cascadeId.trim().length === 0) {
          const started = yield* Effect.tryPromise({
            try: async () => {
              const daemon = await client.ensureSharedAntigravityServer({
                cliDataDir,
                ...(options.binaryPath === undefined ? {} : { binaryPath: options.binaryPath }),
              });
              return await client.startCascade(daemon, {
                workspaceUris: [NodeURL.pathToFileURL(cwd).href],
                ...(threadInput.modelSelection.model &&
                threadInput.modelSelection.model !== ANTIGRAVITY_DEFAULT_MODEL
                  ? { requestedModel: threadInput.modelSelection.model }
                  : {}),
              });
            },
            catch: (cause) =>
              new ProviderAdapter.ProviderAdapterEnsureThreadError({
                driver: ANTIGRAVITY_DRIVER,
                threadId: threadInput.threadId,
                cause,
              }),
          });
          cascadeId = started.cascadeId;
        }

        nativeThreadId = cascadeId;
        const existing = threadInput.existingProviderThread;
        const providerThreadId =
          existing !== undefined && existing.nativeThreadRef?.nativeId === cascadeId
            ? existing.id
            : idAllocator.derive.providerThread({
                driver: ANTIGRAVITY_DRIVER,
                providerInstanceId: options.instanceId,
                nativeThreadId: cascadeId,
              });

        const providerThread: OrchestrationV2ProviderThread = {
          id: providerThreadId,
          driver: ANTIGRAVITY_DRIVER,
          providerInstanceId: options.instanceId,
          providerSessionId: input.providerSessionId,
          appThreadId: threadInput.threadId,
          ownerNodeId: existing?.ownerNodeId ?? null,
          nativeThreadRef: {
            driver: ANTIGRAVITY_DRIVER,
            nativeId: cascadeId,
            strength: "strong",
          },
          nativeConversationHeadRef: existing?.nativeConversationHeadRef ?? null,
          status: "idle",
          firstRunOrdinal: existing?.firstRunOrdinal ?? null,
          lastRunOrdinal: existing?.lastRunOrdinal ?? null,
          handoffIds: existing?.handoffIds ?? [],
          forkedFrom: existing?.forkedFrom ?? null,
          pendingBackgroundTasks: existing?.pendingBackgroundTasks ?? [],
          contextUsage: existing?.contextUsage ?? null,
          nativeMetadata: {
            ...existing?.nativeMetadata,
            modelSelection: threadInput.modelSelection,
            ...(threadInput.title ? { title: threadInput.title } : {}),
          },
          goal: existing?.goal ?? null,
          createdAt: existing?.createdAt ?? now,
          updatedAt: now,
        };

        boundThreads.set(providerThread.id, providerThread);
        yield* emit({
          type: "provider_thread.updated",
          driver: ANTIGRAVITY_DRIVER,
          providerThread,
        });
        return providerThread;
      });

      const resumeThread: ProviderAdapter.ProviderAdapterSessionRuntime["resumeThread"] = Effect.fn(
        "AntigravityDaemonAdapter.resumeThread",
      )(function* (resumeInput) {
        const now = yield* DateTime.now;
        const cascadeId = resumeInput.providerThread.nativeThreadRef?.nativeId ?? nativeThreadId;
        if (cascadeId === null || cascadeId.trim().length === 0) {
          return yield* new ProviderAdapter.ProviderAdapterResumeThreadError({
            driver: ANTIGRAVITY_DRIVER,
            providerSessionId: input.providerSessionId,
            providerThreadId: resumeInput.providerThread.id,
            cause: new Error("Provider thread has no native Antigravity cascadeId to resume."),
          });
        }
        nativeThreadId = cascadeId;
        const resumed: OrchestrationV2ProviderThread = {
          ...resumeInput.providerThread,
          providerSessionId: input.providerSessionId,
          ...(resumeInput.threadId === undefined ? {} : { appThreadId: resumeInput.threadId }),
          nativeThreadRef: {
            driver: ANTIGRAVITY_DRIVER,
            nativeId: cascadeId,
            strength: "strong",
          },
          status: "idle",
          updatedAt: now,
        };
        boundThreads.set(resumed.id, resumed);
        yield* emit({
          type: "provider_thread.updated",
          driver: ANTIGRAVITY_DRIVER,
          providerThread: resumed,
        });
        return resumed;
      });

      const startTurn: ProviderAdapter.ProviderAdapterSessionRuntime["startTurn"] = Effect.fn(
        "AntigravityDaemonAdapter.startTurn",
      )(function* (turnInput) {
        const cascadeId = turnInput.providerThread.nativeThreadRef?.nativeId ?? nativeThreadId;
        if (cascadeId === null || cascadeId.trim().length === 0) {
          return yield* new ProviderAdapter.ProviderAdapterTurnStartError({
            driver: ANTIGRAVITY_DRIVER,
            threadId: turnInput.threadId,
            providerThreadId: turnInput.providerThread.id,
            runId: turnInput.runId,
            refusedBeforePrompt: true,
            cause: new Error("Missing native cascadeId for Antigravity daemon turn."),
          });
        }

        const daemon = yield* resolveDaemonForCascade(cascadeId).pipe(
          Effect.mapError(
            (cause) =>
              new ProviderAdapter.ProviderAdapterTurnStartError({
                driver: ANTIGRAVITY_DRIVER,
                threadId: turnInput.threadId,
                providerThreadId: turnInput.providerThread.id,
                runId: turnInput.runId,
                refusedBeforePrompt: true,
                cause,
              }),
          ),
        );

        const observeOnly = turnInput.message.creationSource === "provider";
        const startedAt = yield* DateTime.now;
        const providerTurnId = idAllocator.derive.providerTurn({
          driver: ANTIGRAVITY_DRIVER,
          nativeTurnId: `${cascadeId}:turn:${turnInput.providerTurnOrdinal}:${turnInput.runId}`,
        });

        const initialStepsSnapshot = yield* Effect.tryPromise({
          try: () => client.getCascadeTrajectorySteps(daemon, cascadeId),
          catch: (cause) => new AntigravityDaemonRpcError({ cause }),
        }).pipe(Effect.orElseSucceed((): ReadonlyArray<AntigravityCortexStep> => []));
        const baselineStepCount = initialStepsSnapshot.length;

        if (!observeOnly && turnInput.onPromptOffer !== undefined) {
          yield* turnInput.onPromptOffer;
        }

        const activeProviderThread: OrchestrationV2ProviderThread = {
          ...turnInput.providerThread,
          providerSessionId: input.providerSessionId,
          status: "active",
          firstRunOrdinal: turnInput.providerThread.firstRunOrdinal ?? turnInput.runOrdinal,
          lastRunOrdinal: turnInput.runOrdinal,
          updatedAt: startedAt,
        };
        boundThreads.set(activeProviderThread.id, activeProviderThread);

        const providerTurn: OrchestrationV2ProviderTurn = {
          id: providerTurnId,
          providerThreadId: activeProviderThread.id,
          nodeId: turnInput.rootNodeId,
          runAttemptId: turnInput.attemptId,
          nativeTurnRef: {
            driver: ANTIGRAVITY_DRIVER,
            nativeId: `${cascadeId}:turn:${turnInput.providerTurnOrdinal}`,
            strength: "weak",
            ordinal: turnInput.providerTurnOrdinal,
          },
          ordinal: turnInput.providerTurnOrdinal,
          status: "running",
          startedAt,
          completedAt: null,
        };

        yield* updateSessionStatus("running");
        yield* emit({
          type: "provider_thread.updated",
          driver: ANTIGRAVITY_DRIVER,
          providerThread: activeProviderThread,
        });
        yield* emit({
          type: "provider_turn.updated",
          driver: ANTIGRAVITY_DRIVER,
          threadId: turnInput.threadId,
          providerTurn,
        });

        const subscriberId = `t3-${turnInput.runId}-${yield* random.uuidV4()}`;
        const subscription = openDaemonStreamSubscription(client, daemon, cascadeId, subscriberId);
        sessionAbortHandlers.add(subscription.abort);

        const activeTurn: ActiveDaemonTurn = {
          input: turnInput,
          cascadeId,
          providerTurnId,
          daemon,
          abort: subscription.abort,
          pendingStepRequests: new Map(),
          interruptRequested: false,
          fiber: undefined,
        };
        activeTurns.set(activeProviderThread.id, activeTurn);

        const resolvedModel =
          turnInput.modelSelection.model &&
          turnInput.modelSelection.model !== ANTIGRAVITY_DEFAULT_MODEL
            ? turnInput.modelSelection.model
            : options.defaultModel === undefined
              ? undefined
              : yield* options.defaultModel;

        let promptSent = observeOnly;
        let sawIdleWhileWaitingForSend = false;
        let onPromptSentFinalize: (() => Effect.Effect<void>) | undefined;

        const runStreamLoop = Effect.gen(function* () {
          const stepsByIndex = new Map<number, AntigravityCortexStep>();
          for (const [idx, step] of initialStepsSnapshot.entries()) {
            stepsByIndex.set(idx, step);
          }

          let startStepIndex = baselineStepCount;
          if (observeOnly) {
            let latestUserIdx = -1;
            for (const [idx, step] of stepsByIndex) {
              if (step.type === "CORTEX_STEP_TYPE_USER_INPUT" && idx > latestUserIdx) {
                latestUserIdx = idx;
              }
            }
            startStepIndex = latestUserIdx >= 0 ? latestUserIdx + 1 : 0;
          }

          let observeStartResolved = !observeOnly || initialStepsSnapshot.length > 0;
          let sawTurnActive = observeOnly;
          let nextOrdinal = 1;
          const ordinalByKey = new Map<string, number>();
          const lastFingerprintByKey = new Map<string, string>();
          let latestAssistantMessage: OrchestrationV2ConversationMessage | undefined;
          let latestAssistantTurnItem:
            | Extract<OrchestrationV2TurnItem, { readonly type: "assistant_message" }>
            | undefined;
          let lastErrorStepMessage: string | undefined;
          let latestTrajectoryId: string | undefined;
          let finalized = false;

          const getOrdinal = (key: string): number => {
            const existing = ordinalByKey.get(key);
            if (existing !== undefined) return existing;
            const allocated = nextOrdinal++;
            ordinalByKey.set(key, allocated);
            return allocated;
          };

          const emitIfChanged = (
            key: string,
            payload: unknown,
            event: ProviderAdapter.ProviderAdapterEvent,
          ) => {
            const fingerprint = encodeJson(payload);
            if (lastFingerprintByKey.get(key) === fingerprint) {
              return Effect.void;
            }
            lastFingerprintByKey.set(key, fingerprint);
            return emit(event);
          };

          const resolveStepInteraction = Effect.fn(
            "AntigravityDaemonAdapter.resolveStepInteraction",
          )(function* (stepIndex: number, resolutionStatus: "resolved" | "cancelled") {
            const pending = activeTurn.pendingStepRequests.get(stepIndex);
            if (pending === undefined) return;
            activeTurn.pendingStepRequests.delete(stepIndex);
            pendingInteractions.delete(pending.requestId);
            const now = yield* DateTime.now;
            const resolvedRequest: OrchestrationV2RuntimeRequest = {
              ...pending.runtimeRequest,
              status: resolutionStatus,
              resolvedAt: now,
            };
            const resolvedItem: OrchestrationV2TurnItem = {
              ...pending.turnItem,
              status: resolutionStatus === "resolved" ? "completed" : "cancelled",
              completedAt: now,
              updatedAt: now,
            };
            yield* emit({
              type: "runtime_request.updated",
              driver: ANTIGRAVITY_DRIVER,
              threadId: turnInput.threadId,
              runtimeRequest: resolvedRequest,
            });
            yield* emit({
              type: "turn_item.updated",
              driver: ANTIGRAVITY_DRIVER,
              turnItem: resolvedItem,
            });
          });

          const projectStepDelta = Effect.fn("AntigravityDaemonAdapter.projectStepDelta")(
            function* (
              stepIndex: number,
              step: AntigravityCortexStep,
              update: AntigravityAgentStateUpdate,
            ) {
              const now = yield* DateTime.now;
              const createdAt = parseStepDateTime(step.metadata?.createdAt, now);
              const itemStatus = mapStepStatus(step.status);
              const completedAt = isTerminalStepStatus(step.status)
                ? parseStepDateTime(step.metadata?.completedAt, now)
                : null;
              const nativeItemKey = `${cascadeId}:step:${stepIndex}`;
              const nativeItemRef = {
                driver: ANTIGRAVITY_DRIVER,
                nativeId: nativeItemKey,
                strength: "strong" as const,
                ordinal: stepIndex,
              };
              const itemNodeId = idAllocator.derive.nodeFromProviderItem({
                driver: ANTIGRAVITY_DRIVER,
                nativeItemId: nativeItemKey,
              });
              const turnItemId = idAllocator.derive.turnItemFromProviderItem({
                driver: ANTIGRAVITY_DRIVER,
                nativeItemId: nativeItemKey,
              });

              const baseFields = {
                id: turnItemId,
                threadId: turnInput.threadId,
                runId: turnInput.runId,
                nodeId: itemNodeId,
                providerThreadId: activeProviderThread.id,
                providerTurnId,
                nativeItemRef,
                parentItemId: null,
                status: itemStatus,
                startedAt: createdAt,
                completedAt,
                updatedAt: now,
              } as const;

              const trajectoryId = extractTrajectoryId(update, step) ?? latestTrajectoryId;
              if (trajectoryId !== undefined) latestTrajectoryId = trajectoryId;

              const waitingSpec = extractWaitingInteractionSpec(step, stepIndex);
              if (waitingSpec !== undefined) {
                if (!activeTurn.pendingStepRequests.has(stepIndex)) {
                  const requestId = yield* idAllocator.allocate
                    .runtimeRequest({
                      driver: ANTIGRAVITY_DRIVER,
                      providerTurnId,
                      nativeRequestId: nativeItemKey,
                    })
                    .pipe(
                      Effect.orElseSucceed(() =>
                        RuntimeRequestId.make(
                          `runtime-request:antigravity:${cascadeId}:step:${stepIndex}`,
                        ),
                      ),
                    );
                  const approvalNodeId = idAllocator.derive.approvalNode({ requestId });
                  const approvalTurnItemId = idAllocator.derive.approvalTurnItem({ requestId });
                  const kind: OrchestrationV2RuntimeRequest["kind"] =
                    waitingSpec.interactionType === "askQuestion"
                      ? "user_input"
                      : waitingSpec.interactionType === "runCommand"
                        ? "command"
                        : waitingSpec.interactionType === "filePermission"
                          ? waitingSpec.readOnly
                            ? "file-read"
                            : "file-change"
                          : waitingSpec.interactionType === "elicitation"
                            ? "mcp-elicitation"
                            : "permission";

                  const runtimeRequest: OrchestrationV2RuntimeRequest = {
                    id: requestId,
                    nodeId: approvalNodeId,
                    providerTurnId,
                    nativeRequestRef: nativeItemRef,
                    kind,
                    status: "pending",
                    responseCapability: {
                      type: "live",
                      providerSessionId: input.providerSessionId,
                      supportsFeedback: true,
                    },
                    createdAt: now,
                    resolvedAt: null,
                  };

                  const requestOrdinal = getOrdinal(`${nativeItemKey}:interaction`);
                  const requestTurnItem: OrchestrationV2TurnItem =
                    waitingSpec.interactionType === "askQuestion"
                      ? {
                          ...baseFields,
                          id: approvalTurnItemId,
                          nodeId: approvalNodeId,
                          ordinal: requestOrdinal,
                          status: "waiting",
                          title: waitingSpec.questions[0]?.header ?? "Question",
                          completedAt: null,
                          type: "user_input_request",
                          requestId,
                          questions: [...waitingSpec.questions],
                        }
                      : {
                          ...baseFields,
                          id: approvalTurnItemId,
                          nodeId: approvalNodeId,
                          ordinal: requestOrdinal,
                          status: "waiting",
                          title: waitingSpec.prompt,
                          completedAt: null,
                          type: "approval_request",
                          requestId,
                          requestKind: kind as ProviderRequestKind,
                          prompt: waitingSpec.prompt,
                          ...(waitingSpec.interactionType === "permission" &&
                          waitingSpec.reason !== undefined
                            ? { reason: waitingSpec.reason }
                            : {}),
                          options: [...defaultApprovalOptions(waitingSpec)],
                        };

                  const pending: PendingInteraction = {
                    requestId,
                    nodeId: approvalNodeId,
                    turnItemId: approvalTurnItemId,
                    daemon,
                    cascadeId,
                    trajectoryId,
                    stepIndex,
                    spec: waitingSpec,
                    runtimeRequest,
                    turnItem: requestTurnItem,
                  };
                  activeTurn.pendingStepRequests.set(stepIndex, pending);
                  pendingInteractions.set(requestId, pending);

                  yield* updateSessionStatus("waiting");
                  yield* emit({
                    type: "turn_item.updated",
                    driver: ANTIGRAVITY_DRIVER,
                    turnItem: requestTurnItem,
                  });
                  yield* emit({
                    type: "runtime_request.updated",
                    driver: ANTIGRAVITY_DRIVER,
                    threadId: turnInput.threadId,
                    runtimeRequest,
                  });
                }
              } else if (activeTurn.pendingStepRequests.has(stepIndex)) {
                yield* resolveStepInteraction(
                  stepIndex,
                  itemStatus === "cancelled" ? "cancelled" : "resolved",
                );
                if (activeTurn.pendingStepRequests.size === 0) {
                  yield* updateSessionStatus("running");
                }
              }

              switch (step.type) {
                case "CORTEX_STEP_TYPE_USER_INPUT":
                case "CORTEX_STEP_TYPE_SYSTEM_MESSAGE":
                case "CORTEX_STEP_TYPE_CHECKPOINT":
                  return;

                case "CORTEX_STEP_TYPE_ERROR_MESSAGE": {
                  const message = extractStepErrorMessage(step);
                  lastErrorStepMessage = message;
                  const failure: OrchestrationV2ProviderFailure = {
                    class: "provider_error",
                    message,
                    code: null,
                    retryable: false,
                  };
                  const errorItem: OrchestrationV2TurnItem = {
                    ...baseFields,
                    ordinal: getOrdinal(nativeItemKey),
                    status: "failed",
                    title: message,
                    type: "error",
                    failure,
                  };
                  yield* emitIfChanged(
                    nativeItemKey,
                    { message },
                    {
                      type: "turn_item.updated",
                      driver: ANTIGRAVITY_DRIVER,
                      turnItem: errorItem,
                    },
                  );
                  return;
                }

                case "CORTEX_STEP_TYPE_PLANNER_RESPONSE": {
                  const planner = isRecord(step.plannerResponse) ? step.plannerResponse : undefined;
                  if (planner === undefined) return;

                  const thinking = asNonEmptyString(planner.thinking);
                  if (thinking !== undefined) {
                    const reasoningKey = `${nativeItemKey}:reasoning`;
                    const reasoningItemId = idAllocator.derive.turnItemFromProviderItem({
                      driver: ANTIGRAVITY_DRIVER,
                      nativeItemId: reasoningKey,
                    });
                    const reasoningStreaming = !isTerminalStepStatus(step.status);
                    const reasoningItem: OrchestrationV2TurnItem = {
                      ...baseFields,
                      id: reasoningItemId,
                      ordinal: getOrdinal(reasoningKey),
                      title: "Reasoning",
                      type: "reasoning",
                      text: thinking,
                      streaming: reasoningStreaming,
                    };
                    yield* emitIfChanged(
                      reasoningKey,
                      { thinking, status: itemStatus, streaming: reasoningStreaming },
                      {
                        type: "turn_item.updated",
                        driver: ANTIGRAVITY_DRIVER,
                        turnItem: reasoningItem,
                      },
                    );
                  }

                  const responseText =
                    asNonEmptyString(planner.modifiedResponse) ??
                    asNonEmptyString(planner.response);
                  if (responseText !== undefined) {
                    const messageId = idAllocator.derive.messageFromProviderItem({
                      driver: ANTIGRAVITY_DRIVER,
                      nativeItemId: nativeItemKey,
                    });
                    const streaming = !isTerminalStepStatus(step.status);
                    const message: OrchestrationV2ConversationMessage = {
                      id: messageId,
                      threadId: turnInput.threadId,
                      runId: turnInput.runId,
                      nodeId: itemNodeId,
                      role: "assistant",
                      text: responseText,
                      attachments: [],
                      streaming,
                      createdBy: "agent",
                      creationSource: "provider",
                      createdAt,
                      updatedAt: now,
                    };
                    const assistantItem: Extract<
                      OrchestrationV2TurnItem,
                      { readonly type: "assistant_message" }
                    > = {
                      ...baseFields,
                      ordinal: getOrdinal(nativeItemKey),
                      title: null,
                      type: "assistant_message",
                      messageId,
                      text: responseText,
                      streaming,
                    };
                    latestAssistantMessage = message;
                    latestAssistantTurnItem = assistantItem;
                    const fingerprintPayload = {
                      text: responseText,
                      streaming,
                      status: itemStatus,
                    };
                    const msgKey = `${nativeItemKey}:message`;
                    const fp = encodeJson(fingerprintPayload);
                    if (lastFingerprintByKey.get(msgKey) !== fp) {
                      lastFingerprintByKey.set(msgKey, fp);
                      yield* emit({
                        type: "message.updated",
                        driver: ANTIGRAVITY_DRIVER,
                        message,
                      });
                      yield* emit({
                        type: "turn_item.updated",
                        driver: ANTIGRAVITY_DRIVER,
                        turnItem: assistantItem,
                      });
                    }
                  }
                  return;
                }

                case "CORTEX_STEP_TYPE_RUN_COMMAND":
                case "CORTEX_STEP_TYPE_SHELL_EXEC": {
                  const rc = isRecord(step.runCommand)
                    ? step.runCommand
                    : isRecord(step.shellExec)
                      ? step.shellExec
                      : undefined;
                  const commandLine =
                    asNonEmptyString(rc?.commandLine) ??
                    asNonEmptyString(rc?.proposedCommandLine) ??
                    asNonEmptyString(rc?.command) ??
                    "";
                  const output = extractCommandOutput(rc);
                  const exitCode = asInt(rc?.exitCode);
                  const cmdItem: OrchestrationV2TurnItem = {
                    ...baseFields,
                    ordinal: getOrdinal(nativeItemKey),
                    title: commandLine || "Run command",
                    type: "command_execution",
                    input: commandLine,
                    ...(output === undefined ? {} : { output }),
                    ...(exitCode === undefined ? {} : { exitCode }),
                  };
                  yield* emitIfChanged(
                    nativeItemKey,
                    { commandLine, output, exitCode, status: itemStatus },
                    {
                      type: "turn_item.updated",
                      driver: ANTIGRAVITY_DRIVER,
                      turnItem: cmdItem,
                    },
                  );
                  return;
                }

                case "CORTEX_STEP_TYPE_CODE_ACTION":
                case "CORTEX_STEP_TYPE_FILE_CHANGE":
                case "CORTEX_STEP_TYPE_PROPOSE_CODE": {
                  const { fileName, operation } = extractCodeActionFileInfo(step);
                  const diff = extractUnifiedDiff(
                    isRecord(step.codeAction) ? step.codeAction : undefined,
                  );
                  const fileItem: OrchestrationV2TurnItem = {
                    ...baseFields,
                    ordinal: getOrdinal(nativeItemKey),
                    title: fileName,
                    type: "file_change",
                    fileName,
                    operation,
                    ...(diff.additions === undefined ? {} : { additions: diff.additions }),
                    ...(diff.deletions === undefined ? {} : { deletions: diff.deletions }),
                    ...(diff.diffStr === undefined ? {} : { diffStr: diff.diffStr }),
                  };
                  yield* emitIfChanged(
                    nativeItemKey,
                    { fileName, operation, diff, status: itemStatus },
                    {
                      type: "turn_item.updated",
                      driver: ANTIGRAVITY_DRIVER,
                      turnItem: fileItem,
                    },
                  );
                  return;
                }

                case "CORTEX_STEP_TYPE_VIEW_FILE":
                case "CORTEX_STEP_TYPE_GREP_SEARCH":
                case "CORTEX_STEP_TYPE_FIND":
                case "CORTEX_STEP_TYPE_LIST_DIRECTORY": {
                  const viewFile = isRecord(step.viewFile) ? step.viewFile : undefined;
                  const grepSearch = isRecord(step.grepSearch) ? step.grepSearch : undefined;
                  const find = isRecord(step.find) ? step.find : undefined;
                  const listDir = isRecord(step.listDirectory) ? step.listDirectory : undefined;
                  const rawTarget =
                    asNonEmptyString(grepSearch?.query) ??
                    asNonEmptyString(find?.pattern) ??
                    asNonEmptyString(viewFile?.absolutePathUri) ??
                    asNonEmptyString(listDir?.directoryPathUri) ??
                    asNonEmptyString(listDir?.path) ??
                    step.type;
                  const displayTarget = fileUriToDisplayPath(rawTarget);
                  const searchItem: OrchestrationV2TurnItem = {
                    ...baseFields,
                    ordinal: getOrdinal(nativeItemKey),
                    title: displayTarget,
                    type: "file_search",
                    pattern: displayTarget,
                  };
                  yield* emitIfChanged(
                    nativeItemKey,
                    { displayTarget, status: itemStatus },
                    {
                      type: "turn_item.updated",
                      driver: ANTIGRAVITY_DRIVER,
                      turnItem: searchItem,
                    },
                  );
                  return;
                }

                case "CORTEX_STEP_TYPE_SEARCH_WEB":
                case "CORTEX_STEP_TYPE_READ_URL_CONTENT": {
                  const searchWeb = isRecord(step.searchWeb) ? step.searchWeb : undefined;
                  const readUrl = isRecord(step.readUrlContent) ? step.readUrlContent : undefined;
                  const query =
                    asNonEmptyString(searchWeb?.query) ??
                    asNonEmptyString(readUrl?.url) ??
                    step.type;
                  const webItem: OrchestrationV2TurnItem = {
                    ...baseFields,
                    ordinal: getOrdinal(nativeItemKey),
                    title: query,
                    type: "web_search",
                    patterns: [query],
                  };
                  yield* emitIfChanged(
                    nativeItemKey,
                    { query, status: itemStatus },
                    {
                      type: "turn_item.updated",
                      driver: ANTIGRAVITY_DRIVER,
                      turnItem: webItem,
                    },
                  );
                  return;
                }

                case "CORTEX_STEP_TYPE_INVOKE_SUBAGENT": {
                  const inv = isRecord(step.invokeSubagent) ? step.invokeSubagent : undefined;
                  const firstChild =
                    Array.isArray(inv?.subagents) && isRecord(inv.subagents[0])
                      ? inv.subagents[0]
                      : inv;
                  const role =
                    asNonEmptyString(firstChild?.role) ??
                    asNonEmptyString(firstChild?.typeName) ??
                    "Subagent";
                  const prompt =
                    asNonEmptyString(firstChild?.initialPrompt) ??
                    asNonEmptyString(firstChild?.prompt) ??
                    role;
                  const result =
                    asNonEmptyString(inv?.result) ?? asNonEmptyString(firstChild?.result) ?? null;
                  const model = asNonEmptyString(firstChild?.model) ?? null;

                  const subagentRecord: OrchestrationV2Subagent = {
                    id: itemNodeId,
                    threadId: turnInput.threadId,
                    runId: turnInput.runId,
                    parentNodeId: turnInput.rootNodeId,
                    origin: "provider_native",
                    createdBy: "agent",
                    driver: ANTIGRAVITY_DRIVER,
                    providerInstanceId: options.instanceId,
                    providerThreadId: activeProviderThread.id,
                    childThreadId: null,
                    nativeTaskRef: nativeItemRef,
                    prompt,
                    title: role,
                    model,
                    status: itemStatus,
                    result,
                    startedAt: createdAt,
                    completedAt,
                    updatedAt: now,
                  };
                  const subagentItem: OrchestrationV2TurnItem = {
                    ...baseFields,
                    ordinal: getOrdinal(nativeItemKey),
                    title: role,
                    type: "subagent",
                    subagentId: itemNodeId,
                    origin: "provider_native",
                    driver: ANTIGRAVITY_DRIVER,
                    providerInstanceId: options.instanceId,
                    childThreadId: null,
                    prompt,
                    result,
                  };
                  const fpKey = `${nativeItemKey}:subagent`;
                  const fp = encodeJson({ role, prompt, result, status: itemStatus });
                  if (lastFingerprintByKey.get(fpKey) !== fp) {
                    lastFingerprintByKey.set(fpKey, fp);
                    yield* emit({
                      type: "subagent.updated",
                      driver: ANTIGRAVITY_DRIVER,
                      subagent: subagentRecord,
                    });
                    yield* emit({
                      type: "turn_item.updated",
                      driver: ANTIGRAVITY_DRIVER,
                      turnItem: subagentItem,
                    });
                  }
                  return;
                }

                default: {
                  const mcp = isRecord(step.mcpTool) ? step.mcpTool : undefined;
                  const generic = isRecord(step.generic) ? step.generic : undefined;
                  const toolName =
                    asNonEmptyString(mcp?.toolName) ??
                    asNonEmptyString(mcp?.name) ??
                    asNonEmptyString(generic?.toolName) ??
                    asNonEmptyString(generic?.name) ??
                    step.type;
                  const toolInput = mcp?.arguments ?? generic?.args ?? {};
                  const toolOutput = mcp?.result ?? generic?.result;
                  const dynamicItem: OrchestrationV2TurnItem = {
                    ...baseFields,
                    ordinal: getOrdinal(nativeItemKey),
                    title: toolName,
                    type: "dynamic_tool",
                    toolName,
                    input: toolInput,
                    ...(toolOutput === undefined ? {} : { output: toolOutput }),
                  };
                  yield* emitIfChanged(
                    nativeItemKey,
                    { toolName, toolInput, toolOutput, status: itemStatus },
                    {
                      type: "turn_item.updated",
                      driver: ANTIGRAVITY_DRIVER,
                      turnItem: dynamicItem,
                    },
                  );
                }
              }
            },
          );

          const finalizeTurn = Effect.fn("AntigravityDaemonAdapter.finalizeTurn")(function* (
            outcome: "completed" | "interrupted" | "failed",
            failureMessage?: string,
          ) {
            if (finalized) return;
            finalized = true;
            const now = yield* DateTime.now;

            // Resolve/cancel any lingering pending requests so canonical invariants always hold.
            for (const stepIndex of activeTurn.pendingStepRequests.keys()) {
              yield* resolveStepInteraction(
                stepIndex,
                outcome === "completed" ? "resolved" : "cancelled",
              );
            }

            if (latestAssistantMessage !== undefined && latestAssistantMessage.streaming) {
              const finalMessage: OrchestrationV2ConversationMessage = {
                ...latestAssistantMessage,
                streaming: false,
                updatedAt: now,
              };
              latestAssistantMessage = finalMessage;
              yield* emit({
                type: "message.updated",
                driver: ANTIGRAVITY_DRIVER,
                message: finalMessage,
              });
              if (latestAssistantTurnItem !== undefined) {
                yield* emit({
                  type: "turn_item.updated",
                  driver: ANTIGRAVITY_DRIVER,
                  turnItem: {
                    ...latestAssistantTurnItem,
                    streaming: false,
                    status:
                      outcome === "failed"
                        ? "failed"
                        : outcome === "interrupted"
                          ? "interrupted"
                          : "completed",
                    completedAt: now,
                    updatedAt: now,
                  },
                });
              }
            }

            const idleThread: OrchestrationV2ProviderThread = {
              ...activeProviderThread,
              status: "idle",
              updatedAt: now,
            };
            boundThreads.set(idleThread.id, idleThread);
            yield* emit({
              type: "provider_thread.updated",
              driver: ANTIGRAVITY_DRIVER,
              providerThread: idleThread,
            });
            yield* updateSessionStatus("ready");

            if (outcome === "failed") {
              const failure: OrchestrationV2ProviderFailure = {
                class: "provider_error",
                message: failureMessage ?? lastErrorStepMessage ?? "Antigravity turn failed.",
                code: null,
                retryable: false,
              };
              yield* emit({
                type: "turn.terminal",
                driver: ANTIGRAVITY_DRIVER,
                providerThreadId: activeProviderThread.id,
                providerTurnId,
                runOrdinal: turnInput.runOrdinal,
                failureItemOrdinal: nextOrdinal++,
                status: "failed",
                failure,
                threadDisposition: "reusable",
              });
            } else {
              yield* emit({
                type: "turn.terminal",
                driver: ANTIGRAVITY_DRIVER,
                providerThreadId: activeProviderThread.id,
                providerTurnId,
                runOrdinal: turnInput.runOrdinal,
                status: outcome,
                failure: null,
                threadDisposition: "reusable",
              });
            }
          });

          onPromptSentFinalize = () =>
            sawIdleWhileWaitingForSend && sawTurnActive && activeTurn.pendingStepRequests.size === 0
              ? activeTurn.interruptRequested
                ? finalizeTurn("interrupted")
                : lastErrorStepMessage !== undefined
                  ? finalizeTurn("failed", lastErrorStepMessage)
                  : finalizeTurn("completed")
              : Effect.void;

          try {
            while (!finalized) {
              const nextResult = yield* Effect.tryPromise({
                try: () => subscription.iterator.next(),
                catch: (cause) => new AntigravityDaemonRpcError({ cause }),
              }).pipe(Effect.result);

              if (Result.isFailure(nextResult)) {
                if (subscription.isAborted()) {
                  yield* finalizeTurn(activeTurn.interruptRequested ? "interrupted" : "completed");
                } else {
                  const err = nextResult.failure.cause;
                  const message = err instanceof Error ? err.message : String(err);
                  yield* finalizeTurn("failed", message);
                }
                break;
              }

              if (nextResult.success.done) {
                if (activeTurn.interruptRequested) {
                  yield* finalizeTurn("interrupted");
                } else if (lastErrorStepMessage !== undefined) {
                  yield* finalizeTurn("failed", lastErrorStepMessage);
                } else {
                  yield* finalizeTurn("completed");
                }
                break;
              }

              const update = nextResult.success.value;
              if (asNonEmptyString(update.trajectoryId) !== undefined) {
                latestTrajectoryId = update.trajectoryId;
              }

              const stepsUpdate = update.mainTrajectoryUpdate?.stepsUpdate;
              const updatedIndices: Array<number> = [];
              if (stepsUpdate !== undefined && Array.isArray(stepsUpdate.steps)) {
                const indices = stepsUpdate.indices;
                const hasExplicitIndices =
                  Array.isArray(indices) && indices.length === stepsUpdate.steps.length;
                for (let i = 0; i < stepsUpdate.steps.length; i += 1) {
                  const step = stepsUpdate.steps[i]!;
                  const idx = hasExplicitIndices ? indices[i]! : i;
                  stepsByIndex.set(idx, step);
                  updatedIndices.push(idx);
                }
              }

              if (observeOnly && !observeStartResolved && stepsByIndex.size > 0) {
                let latestUserIdx = -1;
                for (const [idx, step] of stepsByIndex) {
                  if (step.type === "CORTEX_STEP_TYPE_USER_INPUT" && idx > latestUserIdx) {
                    latestUserIdx = idx;
                  }
                }
                startStepIndex = latestUserIdx >= 0 ? latestUserIdx + 1 : 0;
                observeStartResolved = true;
              }

              if (isActiveCascadeStatus(update.status)) {
                sawTurnActive = true;
              }

              const indicesToProject =
                observeOnly && updatedIndices.length === 0 && stepsByIndex.size > 0
                  ? [...stepsByIndex.keys()].sort((a, b) => a - b)
                  : updatedIndices.sort((a, b) => a - b);

              for (const idx of indicesToProject) {
                if (idx < startStepIndex) continue;
                const step = stepsByIndex.get(idx);
                if (step === undefined) continue;
                sawTurnActive = true;
                yield* projectStepDelta(idx, step, update);
              }

              if (
                update.status === "CASCADE_RUN_STATUS_IDLE" &&
                sawTurnActive &&
                activeTurn.pendingStepRequests.size === 0
              ) {
                if (!promptSent) {
                  sawIdleWhileWaitingForSend = true;
                  continue;
                }
                if (activeTurn.interruptRequested) {
                  yield* finalizeTurn("interrupted");
                } else if (lastErrorStepMessage !== undefined) {
                  yield* finalizeTurn("failed", lastErrorStepMessage);
                } else {
                  yield* finalizeTurn("completed");
                }
                break;
              }
            }
          } finally {
            subscription.abort();
            sessionAbortHandlers.delete(subscription.abort);
            if (activeTurns.get(activeProviderThread.id) === activeTurn) {
              activeTurns.delete(activeProviderThread.id);
            }
          }
        });

        activeTurn.fiber = yield* Effect.forkIn(runStreamLoop, sessionScope, {
          startImmediately: true,
        });

        if (!observeOnly) {
          yield* Effect.tryPromise({
            try: () =>
              client.sendUserCascadeMessage(daemon, {
                cascadeId,
                text: turnInput.message.text,
                ...(resolvedModel === undefined ? {} : { model: resolvedModel }),
              }),
            catch: (cause) =>
              new ProviderAdapter.ProviderAdapterTurnStartError({
                driver: ANTIGRAVITY_DRIVER,
                threadId: turnInput.threadId,
                providerThreadId: activeProviderThread.id,
                runId: turnInput.runId,
                cause,
              }),
          }).pipe(
            Effect.tapError(() =>
              Effect.gen(function* () {
                subscription.abort();
                sessionAbortHandlers.delete(subscription.abort);
                activeTurns.delete(activeProviderThread.id);
                if (activeTurn.fiber !== undefined) {
                  yield* Fiber.interrupt(activeTurn.fiber);
                }
              }),
            ),
          );
          promptSent = true;
          if (onPromptSentFinalize !== undefined) {
            yield* onPromptSentFinalize();
          }
        }
      });

      const steerTurn: ProviderAdapter.ProviderAdapterSessionRuntime["steerTurn"] = Effect.fn(
        "AntigravityDaemonAdapter.steerTurn",
      )(function* (steerInput) {
        const cascadeId = steerInput.providerThread.nativeThreadRef?.nativeId ?? nativeThreadId;
        if (cascadeId === null || cascadeId.trim().length === 0) {
          return yield* new ProviderAdapter.ProviderAdapterSteerRunError({
            driver: ANTIGRAVITY_DRIVER,
            providerThreadId: steerInput.providerThread.id,
            providerTurnId: steerInput.providerTurnId,
            cause: new Error("Missing native cascadeId for steer."),
          });
        }

        const active = activeTurns.get(steerInput.providerThread.id);
        const daemon =
          active?.daemon ??
          (yield* resolveDaemonForCascade(cascadeId).pipe(
            Effect.mapError(
              (cause) =>
                new ProviderAdapter.ProviderAdapterSteerRunError({
                  driver: ANTIGRAVITY_DRIVER,
                  providerThreadId: steerInput.providerThread.id,
                  providerTurnId: steerInput.providerTurnId,
                  cause,
                }),
            ),
          ));

        yield* emit({
          type: "steer.updated",
          driver: ANTIGRAVITY_DRIVER,
          threadId: steerInput.threadId,
          runId: steerInput.runId,
          messageId: steerInput.message.messageId,
          status: "pending",
        });

        const steerModel =
          steerInput.modelSelection?.model &&
          steerInput.modelSelection.model !== ANTIGRAVITY_DEFAULT_MODEL
            ? steerInput.modelSelection.model
            : undefined;

        yield* Effect.tryPromise({
          try: () =>
            client.sendUserCascadeMessage(daemon, {
              cascadeId,
              text: steerInput.message.text,
              ...(steerModel === undefined ? {} : { model: steerModel }),
              continueExecution: true,
            }),
          catch: (cause) =>
            new ProviderAdapter.ProviderAdapterSteerRunError({
              driver: ANTIGRAVITY_DRIVER,
              providerThreadId: steerInput.providerThread.id,
              providerTurnId: steerInput.providerTurnId,
              cause,
            }),
        }).pipe(
          Effect.tapError(() =>
            emit({
              type: "steer.updated",
              driver: ANTIGRAVITY_DRIVER,
              threadId: steerInput.threadId,
              runId: steerInput.runId,
              messageId: steerInput.message.messageId,
              status: "cancelled",
            }),
          ),
        );

        yield* emit({
          type: "steer.updated",
          driver: ANTIGRAVITY_DRIVER,
          threadId: steerInput.threadId,
          runId: steerInput.runId,
          messageId: steerInput.message.messageId,
          status: "completed",
        });
      });

      const interruptTurn: ProviderAdapter.ProviderAdapterSessionRuntime["interruptTurn"] =
        Effect.fn("AntigravityDaemonAdapter.interruptTurn")(function* (interruptInput) {
          const active = activeTurns.get(interruptInput.providerThread.id);
          const cascadeId =
            active?.cascadeId ??
            interruptInput.providerThread.nativeThreadRef?.nativeId ??
            nativeThreadId;
          if (cascadeId === null || cascadeId.trim().length === 0) {
            return yield* new ProviderAdapter.ProviderAdapterInterruptError({
              driver: ANTIGRAVITY_DRIVER,
              providerThreadId: interruptInput.providerThread.id,
              providerTurnId: interruptInput.providerTurnId,
              cause: new Error("Missing native cascadeId for interrupt."),
            });
          }

          if (active !== undefined) {
            active.interruptRequested = true;
          }

          const daemon =
            active?.daemon ??
            (yield* resolveDaemonForCascade(cascadeId).pipe(
              Effect.mapError(
                (cause) =>
                  new ProviderAdapter.ProviderAdapterInterruptError({
                    driver: ANTIGRAVITY_DRIVER,
                    providerThreadId: interruptInput.providerThread.id,
                    providerTurnId: interruptInput.providerTurnId,
                    cause,
                  }),
              ),
            ));

          yield* Effect.tryPromise({
            try: () => client.cancelCascadeInvocation(daemon, cascadeId),
            catch: (cause) =>
              new ProviderAdapter.ProviderAdapterInterruptError({
                driver: ANTIGRAVITY_DRIVER,
                providerThreadId: interruptInput.providerThread.id,
                providerTurnId: interruptInput.providerTurnId,
                cause,
              }),
          });
        });

      const respondToRuntimeRequest: ProviderAdapter.ProviderAdapterSessionRuntime["respondToRuntimeRequest"] =
        Effect.fn("AntigravityDaemonAdapter.respondToRuntimeRequest")(function* (responseInput) {
          const pending = pendingInteractions.get(responseInput.requestId);
          if (pending === undefined) {
            return yield* new ProviderAdapter.ProviderAdapterRuntimeRequestResponseError({
              driver: ANTIGRAVITY_DRIVER,
              requestId: responseInput.requestId,
              cause: new Error(
                `Unknown or already resolved runtime request ${responseInput.requestId}.`,
              ),
            });
          }

          const interaction = buildInteractionResponsePayload(pending.spec, responseInput);
          yield* Effect.tryPromise({
            try: () =>
              client.handleCascadeUserInteraction(pending.daemon, {
                cascadeId: pending.cascadeId,
                ...(pending.trajectoryId === undefined
                  ? {}
                  : { trajectoryId: pending.trajectoryId }),
                stepIndex: pending.stepIndex,
                interaction,
              }),
            catch: (cause) =>
              new ProviderAdapter.ProviderAdapterRuntimeRequestResponseError({
                driver: ANTIGRAVITY_DRIVER,
                requestId: responseInput.requestId,
                cause,
              }),
          });

          pendingInteractions.delete(responseInput.requestId);
          for (const turn of activeTurns.values()) {
            if (turn.pendingStepRequests.get(pending.stepIndex)?.requestId === pending.requestId) {
              turn.pendingStepRequests.delete(pending.stepIndex);
            }
          }

          const now = yield* DateTime.now;
          const decision = responseInput.decision ?? "accept";
          const accepted =
            decision === "accept" || decision === "acceptForSession" || decision === "acceptAlways";
          const resolvedRequest: OrchestrationV2RuntimeRequest = {
            ...pending.runtimeRequest,
            status: "resolved",
            resolvedAt: now,
            ...(responseInput.decision === undefined ? {} : { decision: responseInput.decision }),
            ...(responseInput.feedback === undefined ? {} : { feedback: responseInput.feedback }),
            ...(responseInput.answers === undefined ? {} : { answers: responseInput.answers }),
          };
          const resolvedItem: OrchestrationV2TurnItem = {
            ...pending.turnItem,
            status: accepted ? "completed" : "cancelled",
            completedAt: now,
            updatedAt: now,
          };

          yield* emit({
            type: "runtime_request.updated",
            driver: ANTIGRAVITY_DRIVER,
            threadId: pending.turnItem.threadId,
            runtimeRequest: resolvedRequest,
          });
          yield* emit({
            type: "turn_item.updated",
            driver: ANTIGRAVITY_DRIVER,
            turnItem: resolvedItem,
          });
          if (pendingInteractions.size === 0 && activeTurns.size > 0) {
            yield* updateSessionStatus("running");
          }
        });

      const readThreadSnapshot: ProviderAdapter.ProviderAdapterSessionRuntime["readThreadSnapshot"] =
        Effect.fn("AntigravityDaemonAdapter.readThreadSnapshot")(function* (snapshotInput) {
          const cascadeId =
            snapshotInput.providerThread.nativeThreadRef?.nativeId ?? nativeThreadId;
          if (cascadeId === null || cascadeId.trim().length === 0) {
            return yield* new ProviderAdapter.ProviderAdapterReadThreadSnapshotError({
              driver: ANTIGRAVITY_DRIVER,
              providerThreadId: snapshotInput.providerThread.id,
              cause: new Error("Missing native cascadeId for thread snapshot."),
            });
          }

          const daemon = yield* resolveDaemonForCascade(cascadeId).pipe(
            Effect.mapError(
              (cause) =>
                new ProviderAdapter.ProviderAdapterReadThreadSnapshotError({
                  driver: ANTIGRAVITY_DRIVER,
                  providerThreadId: snapshotInput.providerThread.id,
                  cause,
                }),
            ),
          );

          const steps = yield* Effect.tryPromise({
            try: () => client.getCascadeTrajectorySteps(daemon, cascadeId),
            catch: (cause) =>
              new ProviderAdapter.ProviderAdapterReadThreadSnapshotError({
                driver: ANTIGRAVITY_DRIVER,
                providerThreadId: snapshotInput.providerThread.id,
                cause,
              }),
          });

          const now = yield* DateTime.now;
          const extracted = extractHistoryMessagesFromSteps(steps);
          const threadId = snapshotInput.providerThread.appThreadId ?? input.threadId;
          const messages: Array<OrchestrationV2ConversationMessage> = [];
          const reasoningMessageIds: Array<MessageId> = [];

          for (const [index, entry] of extracted.entries()) {
            const messageId = idAllocator.derive.messageFromProviderItem({
              driver: ANTIGRAVITY_DRIVER,
              nativeItemId: `${cascadeId}:snapshot:${index}:${entry.role}`,
            });
            const timestamp = parseStepDateTime(entry.createdAt, now);
            if (entry.role === "reasoning") {
              reasoningMessageIds.push(messageId);
            }
            messages.push({
              id: messageId,
              threadId,
              runId: null,
              nodeId: null,
              role: entry.role === "user" ? "user" : "assistant",
              text: entry.text,
              attachments: [],
              streaming: false,
              createdBy: entry.role === "user" ? "user" : "agent",
              creationSource: "provider",
              createdAt: timestamp,
              updatedAt: timestamp,
            });
          }

          return {
            providerThread: snapshotInput.providerThread,
            messages,
            ...(reasoningMessageIds.length > 0 ? { reasoningMessageIds } : {}),
            runtimeRequests: [...pendingInteractions.values()].map((entry) => entry.runtimeRequest),
          } satisfies ProviderAdapter.ProviderAdapterThreadSnapshot;
        });

      const rollbackThread: ProviderAdapter.ProviderAdapterSessionRuntime["rollbackThread"] =
        Effect.fn("AntigravityDaemonAdapter.rollbackThread")(function* (rollbackInput) {
          return yield* readThreadSnapshot({ providerThread: rollbackInput.providerThread }).pipe(
            Effect.mapError(
              (cause) =>
                new ProviderAdapter.ProviderAdapterRollbackThreadError({
                  driver: ANTIGRAVITY_DRIVER,
                  providerThreadId: rollbackInput.providerThread.id,
                  checkpointId: rollbackInput.target.checkpointId,
                  cause,
                }),
            ),
          );
        });

      const forkThread: ProviderAdapter.ProviderAdapterSessionRuntime["forkThread"] = (forkInput) =>
        Effect.fail(
          new ProviderAdapter.ProviderAdapterForkThreadError({
            driver: ANTIGRAVITY_DRIVER,
            providerThreadId: forkInput.sourceProviderThread.id,
            cause: new Error("Antigravity daemon adapter does not support native thread forking."),
          }),
        );

      return {
        instanceId: options.instanceId,
        driver: ANTIGRAVITY_DRIVER,
        providerSessionId: input.providerSessionId,
        get providerSession() {
          return providerSession;
        },
        canResumeAfterRestart: true,
        events: Stream.fromQueue(events),
        ensureThread,
        resumeThread,
        startTurn,
        steerTurn,
        interruptTurn,
        respondToRuntimeRequest,
        readThreadSnapshot,
        rollbackThread,
        forkThread,
      } satisfies ProviderAdapter.ProviderAdapterSessionRuntime;
    }),
  });
});

function isLegacyAcpOnlySession(
  cascadeId: string,
  profileDirectory: string | undefined,
  cliDataDir: string,
  client: AntigravityDaemonClientApi,
): Effect.Effect<boolean> {
  if (profileDirectory === undefined) return Effect.succeed(false);
  return Effect.tryPromise({
    try: async () => {
      const acpDbPath = NodePath.join(
        profileDirectory,
        "antigravity-acp",
        "conversations",
        `${cascadeId}.db`,
      );
      if (!NodeFS.existsSync(acpDbPath)) return false;

      const cliDaemon = await client.findDaemonForCascade(cascadeId, cliDataDir);
      if (cliDaemon !== undefined) {
        // Check if this daemon actually owns the cascade (not just shared server fallback).
        const summaries = client.readAntigravityCliSummaries(cliDataDir);
        if (summaries.some((entry) => entry.cascadeId === cascadeId)) return false;
      }
      return true;
    },
    catch: () => false,
  }).pipe(Effect.orElseSucceed(() => false));
}

export const makeHybridAntigravityAdapter = Effect.fn("makeHybridAntigravityAdapter")(function* (
  options: HybridAntigravityAdapterOptions,
) {
  const daemonAdapter = yield* makeAntigravityDaemonAdapter({
    instanceId: options.instanceId,
    ...options.daemonOptions,
  });
  const cliDataDir = options.daemonOptions?.cliDataDir ?? resolveAntigravityCliDataDir();
  const client: AntigravityDaemonClientApi = {
    ...DEFAULT_DAEMON_CLIENT,
    ...options.daemonOptions?.daemonClient,
  };

  const shouldUseDaemon = Effect.fn("HybridAntigravityAdapter.shouldUseDaemon")(function* (
    input: ProviderAdapter.ProviderAdapterOpenSessionInput,
  ) {
    const configured =
      typeof options.useLiveCliDaemon === "function"
        ? options.useLiveCliDaemon(input)
        : options.useLiveCliDaemon;
    const enabled = Effect.isEffect(configured) ? yield* configured : configured;
    if (!enabled) return false;
    if (input.initialNativeThreadId !== undefined) {
      const legacyAcp = yield* isLegacyAcpOnlySession(
        input.initialNativeThreadId,
        options.profileDirectory,
        cliDataDir,
        client,
      );
      if (legacyAcp) return false;
    }
    return true;
  });

  return ProviderAdapter.ProviderAdapter.of({
    instanceId: options.instanceId,
    driver: ANTIGRAVITY_DRIVER,
    ...(options.acpAdapter.checksVersionAtHandshake === undefined
      ? {}
      : { checksVersionAtHandshake: options.acpAdapter.checksVersionAtHandshake }),
    getCapabilities: Effect.fn("HybridAntigravityAdapter.getCapabilities")(function* () {
      return yield* options.useLiveCliDaemon === false
        ? options.acpAdapter.getCapabilities()
        : daemonAdapter.getCapabilities();
    }),
    planSelectionTransition: Effect.fn("HybridAntigravityAdapter.planSelectionTransition")(
      function* (transition) {
        return yield* options.useLiveCliDaemon === false
          ? options.acpAdapter.planSelectionTransition(transition)
          : daemonAdapter.planSelectionTransition(transition);
      },
    ),
    ...(options.acpAdapter.needsOwnTurn === undefined
      ? {}
      : { needsOwnTurn: options.acpAdapter.needsOwnTurn }),
    ...(options.acpAdapter.readSteers === undefined
      ? {}
      : { readSteers: options.acpAdapter.readSteers }),
    openSession: Effect.fn("HybridAntigravityAdapter.openSession")(function* (input) {
      const useDaemon = yield* shouldUseDaemon(input);
      return yield* useDaemon
        ? daemonAdapter.openSession(input)
        : options.acpAdapter.openSession(input);
    }),
  });
});
