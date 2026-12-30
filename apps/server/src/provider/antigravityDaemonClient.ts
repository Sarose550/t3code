// oxlint-disable effecttsgo/node-builtin-import, effecttsgo/global-fetch, effecttsgo/global-date, effecttsgo/global-timers -- Pure Promise/AsyncGenerator Connect HTTP+JSON client for local Antigravity CLI daemons shared across server and CLI callers.
import * as NodeChildProcess from "node:child_process";
import * as NodeFS from "node:fs";
import * as NodeFSP from "node:fs/promises";
import * as NodeOS from "node:os";
import * as NodePath from "node:path";
import * as NodeSqlite from "node:sqlite";
import * as NodeZlib from "node:zlib";

export interface AntigravityDaemonEndpoint {
  readonly pid: number;
  readonly httpPort: number;
  readonly csrfToken: string;
  readonly lsVersion: string;
  readonly subclientType: string;
  readonly sourceFile: string;
  readonly isSharedServer: boolean;
}

export interface AntigravityTrajectorySummary {
  readonly cascadeId: string;
  readonly trajectoryId?: string;
  readonly summary: string;
  readonly title: string;
  readonly status: string;
  readonly stepCount: number;
  readonly createdTime?: string;
  readonly lastModifiedTime?: string;
  readonly lastUserInputTime?: string;
  readonly lastUserInputStepIndex?: number;
  readonly workspaceUris: ReadonlyArray<string>;
  readonly hasWaitingSteps: boolean;
  readonly daemon?: AntigravityDaemonEndpoint;
}

export interface AntigravityCortexStep {
  readonly type: string;
  readonly status: string;
  readonly metadata?: Record<string, unknown>;
  readonly userInput?: Record<string, unknown>;
  readonly plannerResponse?: Record<string, unknown>;
  readonly runCommand?: Record<string, unknown>;
  readonly viewFile?: Record<string, unknown>;
  readonly codeAction?: Record<string, unknown>;
  readonly grepSearch?: Record<string, unknown>;
  readonly searchWeb?: Record<string, unknown>;
  readonly mcpTool?: Record<string, unknown>;
  readonly invokeSubagent?: Record<string, unknown>;
  readonly askQuestion?: Record<string, unknown>;
  readonly errorMessage?: Record<string, unknown>;
  readonly requestedInteraction?: Record<string, unknown>;
  readonly permissions?: Record<string, unknown>;
  readonly [key: string]: unknown;
}

export interface AntigravityAgentStateUpdate {
  readonly conversationId: string;
  readonly trajectoryId?: string;
  readonly status?: string;
  readonly executableStatus?: string;
  readonly executorLoopStatus?: string;
  readonly contextWindowUsage?: Record<string, unknown>;
  readonly mainTrajectoryUpdate?: {
    readonly stepsUpdate?: {
      readonly indices?: ReadonlyArray<number>;
      readonly steps?: ReadonlyArray<AntigravityCortexStep>;
      readonly totalLength?: number;
    };
  };
  readonly turnsUpdate?: {
    readonly turns?: ReadonlyArray<Record<string, unknown>>;
    readonly totalLength?: number;
  };
  readonly backgroundTasksUpdate?: Record<string, unknown>;
}

const SERVICE_PATH = "/exa.language_server_pb.LanguageServerService";
const CONNECT_FLAG_COMPRESSED = 1;
const CONNECT_FLAG_END_STREAM = 2;
const DEFAULT_SERVER_START_TIMEOUT_MS = 15_000;
const PROBE_TIMEOUT_MS = 2_000;
const POLL_INTERVAL_MS = 150;

const ACTIVE_CASCADE_STATUSES: ReadonlySet<string> = new Set([
  "CASCADE_RUN_STATUS_RUNNING",
  "CASCADE_RUN_STATUS_BUSY",
  "CASCADE_RUN_STATUS_WAITING",
  "CASCADE_RUN_STATUS_CANCELING",
]);

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

function asNonEmptyString(value: unknown): string | undefined {
  if (typeof value !== "string") return undefined;
  const trimmed = value.trim();
  return trimmed.length > 0 ? trimmed : undefined;
}

function asFiniteNumber(value: unknown): number | undefined {
  if (typeof value === "number" && Number.isFinite(value)) return value;
  if (typeof value === "string" && value.trim().length > 0) {
    const parsed = Number(value);
    if (Number.isFinite(parsed)) return parsed;
  }
  return undefined;
}

function normalizeTimestamp(value: unknown): string | undefined {
  const raw = asNonEmptyString(value);
  if (raw === undefined) return undefined;
  // SQLite stores Go timestamps like "2026-12-30 01:50:32.563977+00:00" and zero values "0001-01-01 00:00:00+00:00".
  const isoCandidate = /^\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}/.test(raw)
    ? raw.replace(" ", "T")
    : raw;
  const ms = Date.parse(isoCandidate);
  if (!Number.isFinite(ms) || ms <= 0) return undefined;
  return new Date(ms).toISOString();
}

function parseTimestampMs(value: string | undefined): number {
  if (value === undefined) return 0;
  const ms = Date.parse(value);
  return Number.isFinite(ms) ? ms : 0;
}

function isProcessAlive(pid: number): boolean {
  try {
    process.kill(pid, 0);
    return true;
  } catch (error) {
    const code = isRecord(error) ? error.code : undefined;
    // EPERM means the process exists but belongs to another user/privilege level.
    return code === "EPERM";
  }
}

function isActiveCascadeSummary(summary: {
  readonly status: string;
  readonly hasWaitingSteps: boolean;
}): boolean {
  return summary.hasWaitingSteps || ACTIVE_CASCADE_STATUSES.has(summary.status);
}

function parseWorkspaceUrisFromColumn(raw: unknown): ReadonlyArray<string> {
  if (Array.isArray(raw)) {
    return raw.filter((item): item is string => typeof item === "string" && item.trim().length > 0);
  }
  const text = asNonEmptyString(raw);
  if (text === undefined) return [];
  if (text.startsWith("[")) {
    try {
      const parsed: unknown = JSON.parse(text);
      if (Array.isArray(parsed)) {
        return parsed
          .map((item) => asNonEmptyString(item))
          .filter((item): item is string => item !== undefined);
      }
    } catch {
      // Fall through to delimiter split.
    }
  }
  return text
    .split(/[\r\n,]+/)
    .map((entry) => entry.trim())
    .filter((entry) => entry.length > 0);
}

function extractWorkspaceUrisFromSummary(raw: Record<string, unknown>): ReadonlyArray<string> {
  const uris = new Set<string>();
  const addFromList = (list: unknown) => {
    if (!Array.isArray(list)) return;
    for (const item of list) {
      if (typeof item === "string" && item.trim().length > 0) {
        uris.add(item.trim());
        continue;
      }
      if (!isRecord(item)) continue;
      const folder = asNonEmptyString(item.workspaceFolderAbsoluteUri);
      const gitRoot = asNonEmptyString(item.gitRootAbsoluteUri);
      if (folder !== undefined) uris.add(folder);
      else if (gitRoot !== undefined) uris.add(gitRoot);
    }
  };
  addFromList(raw.workspaceUris);
  addFromList(raw.workspaces);
  if (isRecord(raw.trajectoryMetadata)) {
    addFromList(raw.trajectoryMetadata.workspaces);
  }
  return [...uris];
}

function connectEndpointUrl(daemon: AntigravityDaemonEndpoint, method: string): string {
  return `http://127.0.0.1:${daemon.httpPort}${SERVICE_PATH}/${method}`;
}

function connectHeaders(
  daemon: AntigravityDaemonEndpoint,
  contentType: string,
): Record<string, string> {
  return {
    "Content-Type": contentType,
    "Connect-Protocol-Version": "1",
    "x-antigravity-csrf-token": daemon.csrfToken,
  };
}

async function postConnectJson<ResponseShape>(
  daemon: AntigravityDaemonEndpoint,
  method: string,
  payload: Record<string, unknown>,
  signal?: AbortSignal,
): Promise<ResponseShape> {
  const response = await fetch(connectEndpointUrl(daemon, method), {
    method: "POST",
    headers: connectHeaders(daemon, "application/json"),
    body: JSON.stringify(payload),
    ...(signal === undefined ? {} : { signal }),
  });
  const bodyText = await response.text();
  if (!response.ok) {
    let detail = bodyText.trim();
    try {
      const parsed: unknown = JSON.parse(bodyText);
      if (isRecord(parsed)) {
        const message = asNonEmptyString(parsed.message);
        const code = asNonEmptyString(parsed.code);
        if (message !== undefined) {
          detail = code !== undefined ? `${code}: ${message}` : message;
        }
      }
    } catch {
      // Keep raw response text.
    }
    throw new Error(
      `Antigravity daemon RPC ${method} failed (HTTP ${response.status})${detail ? `: ${detail}` : ""}`,
    );
  }
  if (bodyText.trim().length === 0) {
    return {} as ResponseShape;
  }
  return JSON.parse(bodyText) as ResponseShape;
}

export function resolveAntigravityCliDataDir(homeDir?: string): string {
  return NodePath.join(homeDir ?? NodeOS.homedir(), ".gemini", "antigravity-cli");
}

export async function discoverAntigravityDaemons(
  cliDataDir?: string,
): Promise<ReadonlyArray<AntigravityDaemonEndpoint>> {
  const dataDir = cliDataDir ?? resolveAntigravityCliDataDir();
  const daemonDir = NodePath.join(dataDir, "daemon");
  let entries: ReadonlyArray<string>;
  try {
    entries = await NodeFSP.readdir(daemonDir);
  } catch (error) {
    const code = isRecord(error) ? error.code : undefined;
    if (code === "ENOENT" || code === "ENOTDIR") return [];
    throw error;
  }

  const candidates = entries.filter(
    (name) => name === "cli-server.json" || (name.startsWith("cli_") && name.endsWith(".json")),
  );

  const discovered: Array<{
    readonly endpoint: AntigravityDaemonEndpoint;
    readonly mtimeMs: number;
  }> = [];

  await Promise.all(
    candidates.map(async (fileName) => {
      const sourceFile = NodePath.join(daemonDir, fileName);
      try {
        const [stat, rawText] = await Promise.all([
          NodeFSP.stat(sourceFile),
          NodeFSP.readFile(sourceFile, "utf8"),
        ]);
        const parsed: unknown = JSON.parse(rawText);
        if (!isRecord(parsed)) return;
        const pid = asFiniteNumber(parsed.pid);
        // Standalone `cli_<port>.json` uses `httpPort`/`lsVersion`; shared `cli-server.json` uses `port`/`version`.
        const httpPort = asFiniteNumber(parsed.httpPort) ?? asFiniteNumber(parsed.port);
        const csrfToken = asNonEmptyString(parsed.csrfToken);
        if (
          pid === undefined ||
          !Number.isInteger(pid) ||
          pid <= 0 ||
          httpPort === undefined ||
          !Number.isInteger(httpPort) ||
          httpPort <= 0 ||
          csrfToken === undefined
        ) {
          return;
        }
        if (!isProcessAlive(pid)) return;
        discovered.push({
          endpoint: {
            pid,
            httpPort,
            csrfToken,
            lsVersion: asNonEmptyString(parsed.lsVersion) ?? asNonEmptyString(parsed.version) ?? "",
            subclientType: asNonEmptyString(parsed.subclientType) ?? "cli",
            sourceFile,
            isSharedServer: fileName === "cli-server.json",
          },
          mtimeMs: stat.mtimeMs,
        });
      } catch {
        // Ignore unreadable, transient, or malformed daemon descriptor files.
      }
    }),
  );

  discovered.sort((left, right) => {
    if (left.endpoint.isSharedServer !== right.endpoint.isSharedServer) {
      return left.endpoint.isSharedServer ? -1 : 1;
    }
    return right.mtimeMs - left.mtimeMs;
  });

  // `agy server` writes both `cli-server.json` and `cli_<port>.json` for the same PID/port.
  // Keep one entry per `(pid, httpPort)`, preferring the shared-server descriptor sorted first.
  const deduped: Array<AntigravityDaemonEndpoint> = [];
  const seen = new Set<string>();
  for (const entry of discovered) {
    const key = `${entry.endpoint.pid}:${entry.endpoint.httpPort}`;
    if (seen.has(key)) continue;
    seen.add(key);
    deduped.push(entry.endpoint);
  }
  return deduped;
}

async function probeDaemonResponsive(daemon: AntigravityDaemonEndpoint): Promise<boolean> {
  const controller = new AbortController();
  const timer = setTimeout(() => controller.abort(), PROBE_TIMEOUT_MS);
  try {
    await getAllCascadeTrajectories(daemon, controller.signal);
    return true;
  } catch {
    return false;
  } finally {
    clearTimeout(timer);
  }
}

function delay(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

export async function ensureSharedAntigravityServer(options?: {
  readonly binaryPath?: string;
  readonly cliDataDir?: string;
  readonly timeoutMs?: number;
}): Promise<AntigravityDaemonEndpoint> {
  const cliDataDir = options?.cliDataDir ?? resolveAntigravityCliDataDir();
  const timeoutMs = options?.timeoutMs ?? DEFAULT_SERVER_START_TIMEOUT_MS;
  const binaryPath = options?.binaryPath ?? "agy";

  const findResponsiveShared = async (): Promise<AntigravityDaemonEndpoint | undefined> => {
    const daemons = await discoverAntigravityDaemons(cliDataDir);
    const shared = daemons.find((daemon) => daemon.isSharedServer);
    if (shared === undefined) return undefined;
    return (await probeDaemonResponsive(shared)) ? shared : undefined;
  };

  const existing = await findResponsiveShared();
  if (existing !== undefined) return existing;

  const child = NodeChildProcess.spawn(binaryPath, ["server", "start"], {
    detached: true,
    stdio: "ignore",
  });
  let spawnError: Error | undefined;
  let earlyExitDetail: string | undefined;
  child.on("error", (error) => {
    spawnError = error;
  });
  child.on("exit", (code, signal) => {
    if (code !== 0) {
      earlyExitDetail =
        signal !== null
          ? `terminated by signal ${signal}`
          : `exited with code ${code ?? "unknown"}`;
    }
  });
  child.unref();

  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (spawnError !== undefined) {
      throw new Error(
        `Failed to spawn shared Antigravity server (${binaryPath} server start): ${spawnError.message}`,
      );
    }
    const ready = await findResponsiveShared();
    if (ready !== undefined) return ready;
    if (earlyExitDetail !== undefined) {
      throw new Error(
        `Shared Antigravity server command failed (${binaryPath} server start ${earlyExitDetail})`,
      );
    }
    await delay(Math.min(POLL_INTERVAL_MS, Math.max(10, deadline - Date.now())));
  }

  if (spawnError !== undefined) {
    throw new Error(
      `Failed to spawn shared Antigravity server (${binaryPath} server start): ${spawnError.message}`,
    );
  }
  throw new Error(
    `Timed out after ${timeoutMs}ms waiting for shared Antigravity server (${NodePath.join(cliDataDir, "daemon", "cli-server.json")})`,
  );
}

interface SqliteSummaryRow {
  readonly conversation_id: unknown;
  readonly title: unknown;
  readonly preview: unknown;
  readonly step_count: unknown;
  readonly last_modified_time: unknown;
  readonly workspace_uris: unknown;
  readonly status: unknown;
  readonly last_user_input_time: unknown;
  readonly last_user_input_step_index: unknown;
  readonly has_waiting_steps: unknown;
  readonly non_top_level: unknown;
  readonly killed: unknown;
}

export function readAntigravityCliSummaries(
  cliDataDir?: string,
  options?: { readonly limit?: number; readonly maxAgeMs?: number },
): ReadonlyArray<AntigravityTrajectorySummary> {
  const dataDir = cliDataDir ?? resolveAntigravityCliDataDir();
  const dbPath = NodePath.join(dataDir, "conversation_summaries.db");
  if (!NodeFS.existsSync(dbPath)) return [];

  const db = new NodeSqlite.DatabaseSync(dbPath, { readOnly: true });
  try {
    db.exec("PRAGMA busy_timeout = 100");
    const rows = db
      .prepare(
        `SELECT
           conversation_id,
           title,
           preview,
           step_count,
           last_modified_time,
           workspace_uris,
           status,
           last_user_input_time,
           last_user_input_step_index,
           has_waiting_steps,
           non_top_level,
           killed
         FROM conversation_summaries
         WHERE non_top_level = 0
         ORDER BY last_modified_time DESC`,
      )
      .all() as unknown as ReadonlyArray<SqliteSummaryRow>;

    const nowMs = Date.now();
    const maxAgeMs = options?.maxAgeMs;
    const limit = options?.limit;
    const results: Array<AntigravityTrajectorySummary> = [];

    for (const row of rows) {
      const cascadeId = asNonEmptyString(row.conversation_id);
      if (cascadeId === undefined) continue;

      const lastModifiedTime = normalizeTimestamp(row.last_modified_time);
      if (maxAgeMs !== undefined && lastModifiedTime !== undefined) {
        const ageMs = nowMs - parseTimestampMs(lastModifiedTime);
        if (ageMs > maxAgeMs) continue;
      }

      const rawTitle = asNonEmptyString(row.title);
      const rawPreview = asNonEmptyString(row.preview);
      const summaryText = rawTitle ?? rawPreview ?? "";
      const titleText = rawTitle ?? rawPreview ?? cascadeId;
      const lastUserInputTime = normalizeTimestamp(row.last_user_input_time);
      const rawLastUserInputStepIndex = asFiniteNumber(row.last_user_input_step_index);
      const lastUserInputStepIndex =
        rawLastUserInputStepIndex !== undefined && rawLastUserInputStepIndex >= 0
          ? Math.trunc(rawLastUserInputStepIndex)
          : undefined;
      const stepCount = Math.max(0, Math.trunc(asFiniteNumber(row.step_count) ?? 0));
      const status = asNonEmptyString(row.status) ?? "CASCADE_RUN_STATUS_IDLE";
      const hasWaitingSteps = Boolean(row.has_waiting_steps);

      results.push({
        cascadeId,
        summary: summaryText,
        title: titleText,
        status,
        stepCount,
        ...(lastModifiedTime === undefined ? {} : { lastModifiedTime }),
        ...(lastUserInputTime === undefined ? {} : { lastUserInputTime }),
        ...(lastUserInputStepIndex === undefined ? {} : { lastUserInputStepIndex }),
        workspaceUris: parseWorkspaceUrisFromColumn(row.workspace_uris),
        hasWaitingSteps,
      });

      if (limit !== undefined && results.length >= limit) break;
    }

    return results;
  } finally {
    db.close();
  }
}

export async function getAllCascadeTrajectories(
  daemon: AntigravityDaemonEndpoint,
  signal?: AbortSignal,
): Promise<ReadonlyArray<AntigravityTrajectorySummary>> {
  const response = await postConnectJson<Record<string, unknown>>(
    daemon,
    "GetAllCascadeTrajectories",
    {},
    signal,
  );
  const summariesMap = response.trajectorySummaries;
  if (!isRecord(summariesMap)) return [];

  const results: Array<AntigravityTrajectorySummary> = [];
  for (const [cascadeId, rawEntry] of Object.entries(summariesMap)) {
    if (!isRecord(rawEntry)) continue;
    const rawSummary = asNonEmptyString(rawEntry.summary);
    const rawTitle = asNonEmptyString(rawEntry.title);
    const summaryText = rawSummary ?? rawTitle ?? "";
    const titleText = rawTitle ?? rawSummary ?? cascadeId;
    const trajectoryId = asNonEmptyString(rawEntry.trajectoryId);
    const createdTime = normalizeTimestamp(rawEntry.createdTime);
    const lastModifiedTime = normalizeTimestamp(rawEntry.lastModifiedTime);
    const lastUserInputTime = normalizeTimestamp(rawEntry.lastUserInputTime);
    const rawLastUserInputStepIndex = asFiniteNumber(rawEntry.lastUserInputStepIndex);
    const lastUserInputStepIndex =
      rawLastUserInputStepIndex !== undefined && rawLastUserInputStepIndex >= 0
        ? Math.trunc(rawLastUserInputStepIndex)
        : undefined;
    const stepCount = Math.max(0, Math.trunc(asFiniteNumber(rawEntry.stepCount) ?? 0));
    const status = asNonEmptyString(rawEntry.status) ?? "CASCADE_RUN_STATUS_IDLE";
    const hasWaitingSteps = Boolean(rawEntry.hasWaitingSteps);

    results.push({
      cascadeId,
      ...(trajectoryId === undefined ? {} : { trajectoryId }),
      summary: summaryText,
      title: titleText,
      status,
      stepCount,
      ...(createdTime === undefined ? {} : { createdTime }),
      ...(lastModifiedTime === undefined ? {} : { lastModifiedTime }),
      ...(lastUserInputTime === undefined ? {} : { lastUserInputTime }),
      ...(lastUserInputStepIndex === undefined ? {} : { lastUserInputStepIndex }),
      workspaceUris: extractWorkspaceUrisFromSummary(rawEntry),
      hasWaitingSteps,
      daemon,
    });
  }

  return results;
}

export async function getCascadeTrajectorySteps(
  daemon: AntigravityDaemonEndpoint,
  cascadeId: string,
  startIndex?: number,
  endIndex?: number,
  signal?: AbortSignal,
): Promise<ReadonlyArray<AntigravityCortexStep>> {
  const payload: Record<string, unknown> = {
    cascadeId,
    ...(startIndex === undefined ? {} : { startIndex }),
    ...(endIndex === undefined ? {} : { endIndex }),
  };
  const response = await postConnectJson<{ readonly steps?: ReadonlyArray<AntigravityCortexStep> }>(
    daemon,
    "GetCascadeTrajectorySteps",
    payload,
    signal,
  );
  return Array.isArray(response.steps) ? response.steps : [];
}

export async function startCascade(
  daemon: AntigravityDaemonEndpoint,
  input: {
    readonly workspaceUris: ReadonlyArray<string>;
    readonly requestedModel?: string;
    readonly cascadeId?: string;
  },
  signal?: AbortSignal,
): Promise<{ readonly cascadeId: string }> {
  const payload: Record<string, unknown> = {
    workspaceUris: [...input.workspaceUris],
    ...(input.requestedModel === undefined ? {} : { requestedModel: input.requestedModel }),
    ...(input.cascadeId === undefined ? {} : { cascadeId: input.cascadeId }),
  };
  const response = await postConnectJson<Record<string, unknown>>(
    daemon,
    "StartCascade",
    payload,
    signal,
  );
  const cascadeId = asNonEmptyString(response.cascadeId);
  if (cascadeId === undefined) {
    throw new Error("Antigravity daemon StartCascade did not return a cascadeId");
  }
  return { cascadeId };
}

export async function sendUserCascadeMessage(
  daemon: AntigravityDaemonEndpoint,
  input: {
    readonly cascadeId: string;
    readonly text: string;
    readonly model?: string;
    readonly continueExecution?: boolean;
  },
  signal?: AbortSignal,
): Promise<void> {
  const payload: Record<string, unknown> = {
    cascadeId: input.cascadeId,
    items: [{ text: input.text }],
    ...(input.model === undefined
      ? {}
      : {
          cascadeConfig: {
            plannerConfig: {
              requestedModel: { model: input.model },
            },
          },
        }),
    ...(input.continueExecution === undefined
      ? {}
      : { continueExecution: input.continueExecution }),
  };
  await postConnectJson<Record<string, unknown>>(daemon, "SendUserCascadeMessage", payload, signal);
}

export async function cancelCascadeInvocation(
  daemon: AntigravityDaemonEndpoint,
  cascadeId: string,
  signal?: AbortSignal,
): Promise<void> {
  await postConnectJson<Record<string, unknown>>(
    daemon,
    "CancelCascadeInvocation",
    { cascadeId },
    signal,
  );
}

export async function handleCascadeUserInteraction(
  daemon: AntigravityDaemonEndpoint,
  input: {
    readonly cascadeId: string;
    readonly trajectoryId?: string;
    readonly stepIndex: number;
    readonly interaction: Record<string, unknown>;
  },
  signal?: AbortSignal,
): Promise<void> {
  const payload: Record<string, unknown> = {
    cascadeId: input.cascadeId,
    interaction: {
      ...(input.trajectoryId === undefined ? {} : { trajectoryId: input.trajectoryId }),
      stepIndex: input.stepIndex,
      ...input.interaction,
    },
  };
  await postConnectJson<Record<string, unknown>>(
    daemon,
    "HandleCascadeUserInteraction",
    payload,
    signal,
  );
}

function encodeConnectEnvelope(payload: unknown): Uint8Array<ArrayBuffer> {
  const jsonBytes = Buffer.from(JSON.stringify(payload), "utf8");
  const buffer = new ArrayBuffer(5 + jsonBytes.length);
  const frame = new Uint8Array(buffer);
  const view = new DataView(buffer);
  frame[0] = 0;
  view.setUint32(1, jsonBytes.length, false);
  frame.set(jsonBytes, 5);
  return frame;
}

export async function* streamAgentStateUpdates(
  daemon: AntigravityDaemonEndpoint,
  input: {
    readonly conversationId: string;
    readonly subscriberId: string;
    readonly signal?: AbortSignal;
  },
): AsyncGenerator<AntigravityAgentStateUpdate, void, void> {
  const response = await fetch(connectEndpointUrl(daemon, "StreamAgentStateUpdates"), {
    method: "POST",
    headers: connectHeaders(daemon, "application/connect+json"),
    body: encodeConnectEnvelope({
      conversationId: input.conversationId,
      subscriberId: input.subscriberId,
    }),
    ...(input.signal === undefined ? {} : { signal: input.signal }),
  });

  if (!response.ok) {
    const bodyText = await response.text().catch(() => "");
    throw new Error(
      `Antigravity daemon StreamAgentStateUpdates failed (HTTP ${response.status})${bodyText.trim() ? `: ${bodyText.trim()}` : ""}`,
    );
  }
  if (response.body === null) return;

  const reader = response.body.getReader();
  let buffered: Buffer = Buffer.alloc(0);

  try {
    while (true) {
      const { value, done } = await reader.read();
      if (value !== undefined && value.byteLength > 0) {
        buffered =
          buffered.length === 0
            ? Buffer.from(value)
            : Buffer.concat([buffered, Buffer.from(value)]);
      }

      while (buffered.length >= 5) {
        const flags = buffered[0]!;
        const frameLength = buffered.readUInt32BE(1);
        if (buffered.length < 5 + frameLength) break;

        const rawPayload = buffered.subarray(5, 5 + frameLength);
        buffered = buffered.subarray(5 + frameLength);

        const decodedPayload =
          (flags & CONNECT_FLAG_COMPRESSED) !== 0 ? NodeZlib.gunzipSync(rawPayload) : rawPayload;
        const jsonText = decodedPayload.toString("utf8").trim();

        if ((flags & CONNECT_FLAG_END_STREAM) !== 0) {
          if (jsonText.length > 0) {
            const parsed: unknown = JSON.parse(jsonText);
            if (isRecord(parsed) && isRecord(parsed.error)) {
              const code = asNonEmptyString(parsed.error.code);
              const message = asNonEmptyString(parsed.error.message) ?? "Stream ended with error";
              throw new Error(
                `Antigravity StreamAgentStateUpdates error${code ? ` (${code})` : ""}: ${message}`,
              );
            }
          }
          return;
        }

        if (jsonText.length === 0) continue;
        const parsed: unknown = JSON.parse(jsonText);
        if (!isRecord(parsed)) continue;
        if (isRecord(parsed.update)) {
          yield parsed.update as unknown as AntigravityAgentStateUpdate;
        } else if (typeof parsed.conversationId === "string") {
          yield parsed as unknown as AntigravityAgentStateUpdate;
        }
      }

      if (done) return;
    }
  } finally {
    try {
      await reader.cancel();
    } catch {
      // Ignore cancellation errors on already-closed streams.
    }
    reader.releaseLock();
  }
}

function preferLiveSummary(
  current: AntigravityTrajectorySummary,
  candidate: AntigravityTrajectorySummary,
): boolean {
  const currentActive = isActiveCascadeSummary(current);
  const candidateActive = isActiveCascadeSummary(candidate);
  if (candidateActive !== currentActive) return candidateActive;

  const currentShared = current.daemon?.isSharedServer === true;
  const candidateShared = candidate.daemon?.isSharedServer === true;
  if (candidateShared !== currentShared) return candidateShared;

  if (candidate.stepCount !== current.stepCount) {
    return candidate.stepCount > current.stepCount;
  }
  return parseTimestampMs(candidate.lastModifiedTime) > parseTimestampMs(current.lastModifiedTime);
}

export async function listLiveAndRecentAntigravitySessions(options?: {
  readonly cliDataDir?: string;
  readonly limit?: number;
  readonly maxAgeMs?: number;
}): Promise<ReadonlyArray<AntigravityTrajectorySummary>> {
  const cliDataDir = options?.cliDataDir ?? resolveAntigravityCliDataDir();
  const daemons = await discoverAntigravityDaemons(cliDataDir);

  const liveBatches = await Promise.all(
    daemons.map(async (daemon) => {
      const controller = new AbortController();
      const timer = setTimeout(() => controller.abort(), PROBE_TIMEOUT_MS);
      try {
        return await getAllCascadeTrajectories(daemon, controller.signal);
      } catch {
        return [] as ReadonlyArray<AntigravityTrajectorySummary>;
      } finally {
        clearTimeout(timer);
      }
    }),
  );

  let sqliteSummaries: ReadonlyArray<AntigravityTrajectorySummary> = [];
  try {
    sqliteSummaries = readAntigravityCliSummaries(
      cliDataDir,
      options?.maxAgeMs === undefined ? undefined : { maxAgeMs: options.maxAgeMs },
    );
  } catch {
    sqliteSummaries = [];
  }

  const byCascadeId = new Map<string, AntigravityTrajectorySummary>();
  for (const sqliteEntry of sqliteSummaries) {
    byCascadeId.set(sqliteEntry.cascadeId, sqliteEntry);
  }

  const liveEntries = new Map<string, AntigravityTrajectorySummary>();
  for (const batch of liveBatches) {
    for (const live of batch) {
      const existing = liveEntries.get(live.cascadeId);
      if (existing === undefined || preferLiveSummary(existing, live)) {
        liveEntries.set(live.cascadeId, live);
      }
    }
  }

  const nowMs = Date.now();
  for (const [cascadeId, live] of liveEntries) {
    const sqliteFallback = byCascadeId.get(cascadeId);
    const mergedTitle =
      live.title !== cascadeId
        ? live.title
        : sqliteFallback !== undefined && sqliteFallback.title !== cascadeId
          ? sqliteFallback.title
          : live.title;
    const mergedSummary = live.summary || sqliteFallback?.summary || "";
    const mergedWorkspaceUris =
      live.workspaceUris.length > 0 ? live.workspaceUris : (sqliteFallback?.workspaceUris ?? []);

    const merged: AntigravityTrajectorySummary = {
      ...sqliteFallback,
      ...live,
      title: mergedTitle,
      summary: mergedSummary,
      workspaceUris: mergedWorkspaceUris,
    };

    if (
      options?.maxAgeMs !== undefined &&
      !isActiveCascadeSummary(merged) &&
      merged.lastModifiedTime !== undefined &&
      nowMs - parseTimestampMs(merged.lastModifiedTime) > options.maxAgeMs
    ) {
      byCascadeId.delete(cascadeId);
      continue;
    }

    byCascadeId.set(cascadeId, merged);
  }

  const sorted = [...byCascadeId.values()].sort(
    (left, right) =>
      parseTimestampMs(right.lastModifiedTime) - parseTimestampMs(left.lastModifiedTime),
  );

  return options?.limit === undefined ? sorted : sorted.slice(0, options.limit);
}

export async function findDaemonForCascade(
  cascadeId: string,
  cliDataDir?: string,
): Promise<AntigravityDaemonEndpoint | undefined> {
  const dataDir = cliDataDir ?? resolveAntigravityCliDataDir();
  const daemons = await discoverAntigravityDaemons(dataDir);
  if (daemons.length === 0) return undefined;

  const matches = await Promise.all(
    daemons.map(async (daemon) => {
      const controller = new AbortController();
      const timer = setTimeout(() => controller.abort(), PROBE_TIMEOUT_MS);
      try {
        const trajectories = await getAllCascadeTrajectories(daemon, controller.signal);
        const match = trajectories.find((entry) => entry.cascadeId === cascadeId);
        return match === undefined ? undefined : { daemon, summary: match };
      } catch {
        return undefined;
      } finally {
        clearTimeout(timer);
      }
    }),
  );

  let best:
    | {
        readonly daemon: AntigravityDaemonEndpoint;
        readonly summary: AntigravityTrajectorySummary;
      }
    | undefined;

  for (const candidate of matches) {
    if (candidate === undefined) continue;
    if (best === undefined || preferLiveSummary(best.summary, candidate.summary)) {
      best = candidate;
    }
  }

  if (best !== undefined) return best.daemon;
  return daemons.find((daemon) => daemon.isSharedServer);
}

function extractUserInputText(userInput: Record<string, unknown> | undefined): string {
  if (userInput === undefined) return "";
  if (Array.isArray(userInput.items)) {
    const parts: Array<string> = [];
    for (const item of userInput.items) {
      if (typeof item === "string") {
        if (item.trim().length > 0) parts.push(item);
        continue;
      }
      if (!isRecord(item)) continue;
      const text = asNonEmptyString(item.text) ?? asNonEmptyString(item.userResponse);
      if (text !== undefined) parts.push(text);
    }
    if (parts.length > 0) return parts.join("\n");
  }
  return asNonEmptyString(userInput.userResponse) ?? asNonEmptyString(userInput.text) ?? "";
}

export function extractHistoryMessagesFromSteps(
  steps: ReadonlyArray<AntigravityCortexStep>,
): ReadonlyArray<{
  readonly role: "user" | "assistant" | "reasoning";
  readonly text: string;
  readonly createdAt: string;
}> {
  const messages: Array<{
    readonly role: "user" | "assistant" | "reasoning";
    readonly text: string;
    readonly createdAt: string;
  }> = [];

  for (const step of steps) {
    const createdAt =
      normalizeTimestamp(step.metadata?.createdAt) ??
      normalizeTimestamp(step.metadata?.completedAt) ??
      new Date(0).toISOString();

    if (step.type === "CORTEX_STEP_TYPE_USER_INPUT") {
      const text = extractUserInputText(step.userInput);
      if (text.trim().length > 0) {
        messages.push({ role: "user", text, createdAt });
      }
      continue;
    }

    if (step.type === "CORTEX_STEP_TYPE_PLANNER_RESPONSE" && isRecord(step.plannerResponse)) {
      const thinking = asNonEmptyString(step.plannerResponse.thinking);
      if (thinking !== undefined) {
        messages.push({ role: "reasoning", text: thinking, createdAt });
      }
      const response =
        asNonEmptyString(step.plannerResponse.modifiedResponse) ??
        asNonEmptyString(step.plannerResponse.response);
      if (response !== undefined) {
        messages.push({ role: "assistant", text: response, createdAt });
      }
    }
  }

  return messages;
}
