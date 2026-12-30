import * as NodeWS from "@effect/platform-node/NodeWS";
import { AuthStandardClientScopes } from "@t3tools/contracts/auth";
import {
  CommandId,
  MessageId,
  type ProjectId,
  type RunId,
  type RuntimeRequestId,
  type ThreadId,
} from "@t3tools/contracts/baseSchemas";
import {
  ORCHESTRATION_PROTOCOL_HEADER,
  ORCHESTRATION_PROTOCOL_QUERY_PARAM,
  ORCHESTRATION_PROTOCOL_VERSION_TEXT,
} from "@t3tools/contracts/environment";
import { EnvironmentHttpApi } from "@t3tools/contracts/environmentHttp";
import type { ModelSelection } from "@t3tools/contracts/modelSelection";
import {
  ORCHESTRATION_V2_WS_METHODS,
  type OrchestrationV2Command,
  type OrchestrationV2DispatchCommandResult,
  type OrchestrationV2ShellStreamItem,
  type OrchestrationV2ThreadFamily,
  type OrchestrationV2ThreadLaunchInput,
  type OrchestrationV2ThreadLaunchResult,
  type OrchestrationV2ThreadStreamItem,
} from "@t3tools/contracts/orchestrationV2";
import type {
  ProviderApprovalDecision,
  ProviderInteractionMode,
  ProviderUserInputAnswers,
  RuntimeMode,
} from "@t3tools/contracts/providerPolicy";
import { WS_METHODS, WsRpcGroup } from "@t3tools/contracts/rpc";
import type { ServerConfig as ClientServerConfig } from "@t3tools/contracts/server";
import { randomUuidV4 } from "@t3tools/provider-core/server/randomUuid";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Redacted from "effect/Redacted";
import * as References from "effect/References";
import * as Runtime from "effect/Runtime";
import * as Schema from "effect/Schema";
import * as Stream from "effect/Stream";
import * as GlobalFlag from "effect/cli/GlobalFlag";
import * as FetchHttpClient from "effect/http/FetchHttpClient";
import * as HttpClient from "effect/http/HttpClient";
import * as HttpClientRequest from "effect/http/HttpClientRequest";
import * as HttpApiClient from "effect/http-api/HttpApiClient";
import * as RpcClient from "effect/rpc/RpcClient";
import * as RpcSerialization from "effect/rpc/RpcSerialization";
import * as Socket from "effect/socket/Socket";

import * as ServerConfig from "../config.ts";
import { readLiveServerRuntimeState } from "../serverRuntimeState.ts";
import { resolveCliAuthConfig, type CliAuthLocationFlags } from "./config.ts";

export class TuiServerNotRunningError extends Schema.TaggedError<TuiServerNotRunningError>()(
  "TuiServerNotRunningError",
  { baseDir: Schema.String },
) {
  override readonly [Runtime.errorReported] = false;
  override get message(): string {
    return "No running T3 server found. Start one with 't3 serve' or 't3 up'.";
  }
}

export class TuiClientError extends Schema.TaggedError<TuiClientError>()("TuiClientError", {
  message: Schema.String,
  cause: Schema.optional(Schema.Defect()),
}) {
  override readonly [Runtime.errorReported] = false;
}

const errorDetail = (cause: unknown): string => {
  if (cause instanceof Error && cause.message.trim().length > 0) {
    return cause.message;
  }
  if (
    typeof cause === "object" &&
    cause !== null &&
    "message" in cause &&
    typeof cause.message === "string" &&
    cause.message.trim().length > 0
  ) {
    return cause.message;
  }
  return String(cause);
};

const toTuiClientError = (context: string) => (cause: unknown) =>
  new TuiClientError({
    message: `${context}: ${errorDetail(cause)}`,
    cause,
  });

export type TuiMessageDispatchMode = Extract<
  OrchestrationV2Command,
  { readonly type: "message.dispatch" }
>["dispatchMode"];

export interface TuiLaunchThreadInput {
  readonly projectId: ProjectId;
  readonly title: string;
  readonly modelSelection: ModelSelection;
  readonly runtimeMode: RuntimeMode;
  readonly interactionMode: ProviderInteractionMode;
  readonly workspaceStrategy?: OrchestrationV2ThreadLaunchInput["workspaceStrategy"];
  readonly initialText?: string;
}

export interface TuiSendMessageInput {
  readonly threadId: ThreadId;
  readonly text: string;
  readonly dispatchMode: TuiMessageDispatchMode;
  readonly modelSelection?: ModelSelection;
}

export interface TuiRespondRuntimeRequestInput {
  readonly threadId: ThreadId;
  readonly requestId: RuntimeRequestId;
  readonly decision?: ProviderApprovalDecision;
  readonly feedback?: string;
  readonly answers?: ProviderUserInputAnswers;
}

export interface TuiClient {
  readonly origin: string;
  readonly getServerConfig: () => Effect.Effect<ClientServerConfig, TuiClientError>;
  readonly subscribeShell: () => Stream.Stream<OrchestrationV2ShellStreamItem, TuiClientError>;
  readonly subscribeThread: (
    threadId: ThreadId,
  ) => Stream.Stream<OrchestrationV2ThreadStreamItem, TuiClientError>;
  readonly getThreadFamily: (
    threadId: ThreadId,
  ) => Effect.Effect<OrchestrationV2ThreadFamily, TuiClientError>;
  readonly launchThread: (
    input: TuiLaunchThreadInput,
  ) => Effect.Effect<OrchestrationV2ThreadLaunchResult, TuiClientError>;
  readonly sendMessage: (
    input: TuiSendMessageInput,
  ) => Effect.Effect<OrchestrationV2DispatchCommandResult, TuiClientError>;
  readonly interruptRun: (input: {
    readonly threadId: ThreadId;
    readonly runId: RunId;
    readonly reason?: string;
  }) => Effect.Effect<OrchestrationV2DispatchCommandResult, TuiClientError>;
  readonly stopThread: (input: {
    readonly threadId: ThreadId;
    readonly reason?: string;
  }) => Effect.Effect<OrchestrationV2DispatchCommandResult, TuiClientError>;
  readonly respondToRuntimeRequest: (
    input: TuiRespondRuntimeRequestInput,
  ) => Effect.Effect<OrchestrationV2DispatchCommandResult, TuiClientError>;
  readonly setModelSelection: (input: {
    readonly threadId: ThreadId;
    readonly modelSelection: ModelSelection;
  }) => Effect.Effect<OrchestrationV2DispatchCommandResult, TuiClientError>;
  readonly switchProvider: (input: {
    readonly threadId: ThreadId;
    readonly modelSelection: ModelSelection;
  }) => Effect.Effect<OrchestrationV2DispatchCommandResult, TuiClientError>;
  readonly setRuntimeMode: (input: {
    readonly threadId: ThreadId;
    readonly runtimeMode: RuntimeMode;
  }) => Effect.Effect<OrchestrationV2DispatchCommandResult, TuiClientError>;
  readonly setInteractionMode: (input: {
    readonly threadId: ThreadId;
    readonly interactionMode: ProviderInteractionMode;
  }) => Effect.Effect<OrchestrationV2DispatchCommandResult, TuiClientError>;
}

const mintRpcWebSocketTicket = Effect.fn("cli.tui.mintRpcWebSocketTicket")(function* (
  origin: string,
  bearerToken: string,
) {
  const apiClient = yield* HttpApiClient.make(EnvironmentHttpApi, {
    baseUrl: origin,
    transformClient: HttpClient.mapRequest((request) =>
      request.pipe(
        HttpClientRequest.bearerToken(bearerToken),
        HttpClientRequest.setHeader(
          ORCHESTRATION_PROTOCOL_HEADER,
          ORCHESTRATION_PROTOCOL_VERSION_TEXT,
        ),
      ),
    ),
  });
  const issued = yield* apiClient.auth
    .webSocketTicketFor({
      params: { use: "rpc" },
      headers: { authorization: `Bearer ${bearerToken}` },
    })
    .pipe(Effect.mapError(toTuiClientError("Could not mint a WebSocket ticket")));
  return Redacted.value(issued.ticket);
});

const buildWsRpcUrl = (origin: string, wsTicket: string): string => {
  const url = new URL("/ws", origin);
  url.protocol = url.protocol === "https:" ? "wss:" : "ws:";
  url.searchParams.set(ORCHESTRATION_PROTOCOL_QUERY_PARAM, ORCHESTRATION_PROTOCOL_VERSION_TEXT);
  url.searchParams.set("wsTicket", wsTicket);
  return url.toString();
};

const nextCommandId = () => Effect.map(randomUuidV4, (id) => CommandId.make(id));
const nextMessageId = () => Effect.map(randomUuidV4, (id) => MessageId.make(id));

/**
 * Discovers the running local T3 server, issues a scoped CLI bearer session
 * (revoked cleanly on scope exit), mints a WebSocket RPC ticket, and runs
 * `run` against a typed Effect `RpcClient` for `WsRpcGroup`.
 */
export const withTuiClient = Effect.fn("cli.tui.withTuiClient")(function* <A, E, R>(
  flags: CliAuthLocationFlags,
  run: (client: TuiClient) => Effect.Effect<A, E, R>,
) {
  const logLevel = yield* GlobalFlag.LogLevel;
  const config = yield* resolveCliAuthConfig(flags, logLevel, {
    quietLogs: true,
    prepareDirectories: false,
  });
  const runtimeState = yield* readLiveServerRuntimeState(config.serverRuntimeStatePath).pipe(
    Effect.provideService(References.MinimumLogLevel, "Error"),
  );
  if (Option.isNone(runtimeState)) {
    return yield* new TuiServerNotRunningError({ baseDir: config.baseDir });
  }
  const origin = runtimeState.value.origin;
  const EnvironmentAuth = yield* Effect.promise(() => import("../auth/EnvironmentAuth.ts"));

  return yield* Effect.gen(function* () {
    const environmentAuth = yield* EnvironmentAuth.EnvironmentAuth;
    const session = yield* Effect.acquireRelease(
      environmentAuth.issueSession({
        scopes: AuthStandardClientScopes,
        subject: "cli",
        label: "t3 tui",
      }),
      (issued) =>
        environmentAuth.revokeSession(issued.sessionId).pipe(Effect.ignore({ log: true })),
    );
    const wsTicket = yield* mintRpcWebSocketTicket(origin, session.token);
    const wsUrl = buildWsRpcUrl(origin, wsTicket);

    const protocolLayer = RpcClient.layerProtocolSocket().pipe(
      Layer.provide(
        Socket.layerWebSocket(wsUrl).pipe(Layer.provide(NodeWS.layerWebSocketConstructor)),
      ),
      Layer.provide(RpcSerialization.layerJson),
    );

    return yield* Effect.gen(function* () {
      const rpc = yield* RpcClient.make(WsRpcGroup);
      const dispatchCommand = Effect.fn("cli.tui.dispatchCommand")(function* (
        command: OrchestrationV2Command,
      ) {
        return yield* rpc[ORCHESTRATION_V2_WS_METHODS.dispatchCommand](command).pipe(
          Effect.mapError(toTuiClientError(`Command '${command.type}' failed`)),
        );
      });

      const client: TuiClient = {
        origin,
        getServerConfig: () =>
          rpc[WS_METHODS.serverGetConfig]({}).pipe(
            Effect.mapError(toTuiClientError("Could not read server config")),
          ),
        subscribeShell: () =>
          rpc[ORCHESTRATION_V2_WS_METHODS.subscribeShell]({
            acceptShellDeltas: true,
          }).pipe(Stream.mapError(toTuiClientError("Shell subscription failed"))),
        subscribeThread: (threadId) =>
          rpc[ORCHESTRATION_V2_WS_METHODS.subscribeThread]({
            threadId,
            acceptTextDeltas: true,
            acceptDedupedBodies: true,
          }).pipe(Stream.mapError(toTuiClientError(`Thread subscription failed for ${threadId}`))),
        getThreadFamily: (threadId) =>
          rpc[ORCHESTRATION_V2_WS_METHODS.getThreadFamily]({ threadId }).pipe(
            Effect.mapError(toTuiClientError(`Could not read thread family for ${threadId}`)),
          ),
        launchThread: Effect.fn("cli.tui.launchThread")(function* (input: TuiLaunchThreadInput) {
          const commandId = yield* nextCommandId();
          const trimmedText = input.initialText?.trim();
          const initialMessage =
            trimmedText !== undefined && trimmedText.length > 0
              ? {
                  messageId: yield* nextMessageId(),
                  text: trimmedText,
                  attachments: [],
                }
              : undefined;
          return yield* rpc[ORCHESTRATION_V2_WS_METHODS.launchThread]({
            commandId,
            creationSource: "web",
            projectId: input.projectId,
            title: input.title,
            modelSelection: input.modelSelection,
            runtimeMode: input.runtimeMode,
            interactionMode: input.interactionMode,
            workspaceStrategy: input.workspaceStrategy ?? { type: "root" },
            ...(initialMessage === undefined ? {} : { initialMessage }),
          }).pipe(Effect.mapError(toTuiClientError("Could not launch thread")));
        }),
        sendMessage: Effect.fn("cli.tui.sendMessage")(function* (input: TuiSendMessageInput) {
          const commandId = yield* nextCommandId();
          const messageId = yield* nextMessageId();
          return yield* dispatchCommand({
            type: "message.dispatch",
            commandId,
            threadId: input.threadId,
            messageId,
            createdBy: "user",
            creationSource: "web",
            text: input.text,
            attachments: [],
            dispatchMode: input.dispatchMode,
            ...(input.modelSelection === undefined ? {} : { modelSelection: input.modelSelection }),
          });
        }),
        interruptRun: Effect.fn("cli.tui.interruptRun")(function* (input: {
          readonly threadId: ThreadId;
          readonly runId: RunId;
          readonly reason?: string;
        }) {
          const commandId = yield* nextCommandId();
          return yield* dispatchCommand({
            type: "run.interrupt",
            commandId,
            threadId: input.threadId,
            runId: input.runId,
            ...(input.reason === undefined ? {} : { reason: input.reason }),
          });
        }),
        stopThread: Effect.fn("cli.tui.stopThread")(function* (input: {
          readonly threadId: ThreadId;
          readonly reason?: string;
        }) {
          const commandId = yield* nextCommandId();
          return yield* dispatchCommand({
            type: "thread.stop",
            commandId,
            threadId: input.threadId,
            ...(input.reason === undefined ? {} : { reason: input.reason }),
          });
        }),
        respondToRuntimeRequest: Effect.fn("cli.tui.respondToRuntimeRequest")(function* (
          input: TuiRespondRuntimeRequestInput,
        ) {
          const commandId = yield* nextCommandId();
          return yield* dispatchCommand({
            type: "runtime-request.respond",
            commandId,
            threadId: input.threadId,
            requestId: input.requestId,
            createdBy: "user",
            creationSource: "web",
            ...(input.decision === undefined ? {} : { decision: input.decision }),
            ...(input.feedback === undefined ? {} : { feedback: input.feedback }),
            ...(input.answers === undefined ? {} : { answers: input.answers }),
          });
        }),
        setModelSelection: Effect.fn("cli.tui.setModelSelection")(function* (input: {
          readonly threadId: ThreadId;
          readonly modelSelection: ModelSelection;
        }) {
          const commandId = yield* nextCommandId();
          return yield* dispatchCommand({
            type: "thread.model-selection.set",
            commandId,
            threadId: input.threadId,
            modelSelection: input.modelSelection,
          });
        }),
        switchProvider: Effect.fn("cli.tui.switchProvider")(function* (input: {
          readonly threadId: ThreadId;
          readonly modelSelection: ModelSelection;
        }) {
          const commandId = yield* nextCommandId();
          return yield* dispatchCommand({
            type: "provider.switch",
            commandId,
            threadId: input.threadId,
            modelSelection: input.modelSelection,
          });
        }),
        setRuntimeMode: Effect.fn("cli.tui.setRuntimeMode")(function* (input: {
          readonly threadId: ThreadId;
          readonly runtimeMode: RuntimeMode;
        }) {
          const commandId = yield* nextCommandId();
          return yield* dispatchCommand({
            type: "thread.runtime-mode.set",
            commandId,
            threadId: input.threadId,
            runtimeMode: input.runtimeMode,
          });
        }),
        setInteractionMode: Effect.fn("cli.tui.setInteractionMode")(function* (input: {
          readonly threadId: ThreadId;
          readonly interactionMode: ProviderInteractionMode;
        }) {
          const commandId = yield* nextCommandId();
          return yield* dispatchCommand({
            type: "thread.interaction-mode.set",
            commandId,
            threadId: input.threadId,
            interactionMode: input.interactionMode,
          });
        }),
      };

      return yield* run(client);
    }).pipe(Effect.scoped, Effect.provide(protocolLayer));
  }).pipe(
    Effect.scoped,
    Effect.provideService(References.MinimumLogLevel, "Error"),
    Effect.provide(
      EnvironmentAuth.layerRuntime.pipe(
        Layer.provide(FetchHttpClient.layer),
        Layer.provide(ServerConfig.layer(config)),
        Layer.provide(Layer.succeed(References.MinimumLogLevel, "Error")),
      ),
    ),
  );
});
