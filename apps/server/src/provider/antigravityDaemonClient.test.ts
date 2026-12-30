// oxlint-disable effecttsgo/node-builtin-import, effecttsgo/global-date -- Tests exercise real loopback HTTP servers, node:sqlite, and daemon descriptor files.
import * as NodeFS from "node:fs";
import * as NodeFSP from "node:fs/promises";
import * as NodeHttp from "node:http";
import * as NodeOS from "node:os";
import * as NodePath from "node:path";
import * as NodeSqlite from "node:sqlite";
import * as NodeZlib from "node:zlib";

import { afterEach, describe, expect, it } from "@effect/vitest";

import {
  cancelCascadeInvocation,
  discoverAntigravityDaemons,
  ensureSharedAntigravityServer,
  extractHistoryMessagesFromSteps,
  findDaemonForCascade,
  getAllCascadeTrajectories,
  getCascadeTrajectorySteps,
  handleCascadeUserInteraction,
  listLiveAndRecentAntigravitySessions,
  readAntigravityCliSummaries,
  resolveAntigravityCliDataDir,
  sendUserCascadeMessage,
  startCascade,
  streamAgentStateUpdates,
  type AntigravityAgentStateUpdate,
  type AntigravityCortexStep,
  type AntigravityDaemonEndpoint,
} from "./antigravityDaemonClient.ts";

const tempDirs: Array<string> = [];
const openServers: Array<NodeHttp.Server> = [];

async function makeTempDir(prefix = "t3-agy-daemon-client-"): Promise<string> {
  const dir = await NodeFSP.mkdtemp(NodePath.join(NodeOS.tmpdir(), prefix));
  tempDirs.push(dir);
  return dir;
}

function encodeConnectFrame(payload: unknown, flags = 0): Buffer {
  const raw = Buffer.from(JSON.stringify(payload), "utf8");
  const body = (flags & 1) !== 0 ? NodeZlib.gzipSync(raw) : raw;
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

async function startMockDaemonServer(
  handler: (req: {
    readonly method: string;
    readonly headers: NodeHttp.IncomingHttpHeaders;
    readonly rawBody: Buffer;
    readonly res: NodeHttp.ServerResponse;
  }) => Promise<void> | void,
): Promise<{ readonly port: number; readonly server: NodeHttp.Server }> {
  const server = NodeHttp.createServer(async (req, res) => {
    const rawBody = await readRequestBody(req);
    const urlPath = req.url ?? "";
    const rpcMethod = urlPath.split("/").at(-1) ?? "";
    await handler({ method: rpcMethod, headers: req.headers, rawBody, res });
  });
  openServers.push(server);
  await new Promise<void>((resolve) => {
    server.listen(0, "127.0.0.1", () => resolve());
  });
  const addr = server.address();
  if (addr === null || typeof addr === "string") {
    throw new Error("Expected TCP server address");
  }
  return { port: addr.port, server };
}

function makeEndpoint(
  port: number,
  overrides: Partial<AntigravityDaemonEndpoint> = {},
): AntigravityDaemonEndpoint {
  return {
    pid: process.pid,
    httpPort: port,
    csrfToken: "test-csrf-token",
    lsVersion: "1.6.5",
    subclientType: "cli",
    sourceFile: "/tmp/cli-server.json",
    isSharedServer: true,
    ...overrides,
  };
}

function createSummaryDb(
  cliDataDir: string,
  rows: ReadonlyArray<{
    readonly conversation_id: string;
    readonly title?: string;
    readonly preview?: string;
    readonly step_count?: number;
    readonly last_modified_time: string;
    readonly workspace_uris?: string;
    readonly status?: string;
    readonly last_user_input_time?: string;
    readonly last_user_input_step_index?: number;
    readonly has_waiting_steps?: number;
    readonly non_top_level?: number;
    readonly killed?: number;
  }>,
): void {
  const dbPath = NodePath.join(cliDataDir, "conversation_summaries.db");
  const db = new NodeSqlite.DatabaseSync(dbPath);
  try {
    db.exec(`
      CREATE TABLE conversation_summaries (
        conversation_id TEXT PRIMARY KEY,
        title TEXT NOT NULL DEFAULT "",
        preview TEXT NOT NULL DEFAULT "",
        step_count INTEGER NOT NULL DEFAULT 0,
        last_modified_time DATETIME NOT NULL,
        workspace_uris TEXT NOT NULL DEFAULT "",
        status TEXT NOT NULL DEFAULT "",
        last_user_input_time DATETIME NOT NULL DEFAULT "0001-01-01 00:00:00+00:00",
        last_user_input_step_index INTEGER NOT NULL DEFAULT -1,
        has_waiting_steps NUMERIC NOT NULL DEFAULT 0,
        non_top_level NUMERIC NOT NULL DEFAULT 0,
        killed NUMERIC NOT NULL DEFAULT 0
      );
    `);
    const insert = db.prepare(`
      INSERT INTO conversation_summaries (
        conversation_id, title, preview, step_count, last_modified_time,
        workspace_uris, status, last_user_input_time, last_user_input_step_index,
        has_waiting_steps, non_top_level, killed
      ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
    `);
    for (const row of rows) {
      insert.run(
        row.conversation_id,
        row.title ?? "",
        row.preview ?? "",
        row.step_count ?? 0,
        row.last_modified_time,
        row.workspace_uris ?? "[]",
        row.status ?? "CASCADE_RUN_STATUS_IDLE",
        row.last_user_input_time ?? "0001-01-01 00:00:00+00:00",
        row.last_user_input_step_index ?? -1,
        row.has_waiting_steps ?? 0,
        row.non_top_level ?? 0,
        row.killed ?? 0,
      );
    }
  } finally {
    db.close();
  }
}

afterEach(async () => {
  for (const server of openServers.splice(0, openServers.length)) {
    await new Promise<void>((resolve) => server.close(() => resolve()));
  }
  for (const dir of tempDirs.splice(0, tempDirs.length)) {
    await NodeFSP.rm(dir, { recursive: true, force: true });
  }
});

describe("antigravityDaemonClient", () => {
  it("resolves CLI data directory from homeDir", () => {
    expect(resolveAntigravityCliDataDir("/tmp/custom-home")).toBe(
      NodePath.join("/tmp/custom-home", ".gemini", "antigravity-cli"),
    );
  });

  it("discovers live daemons, skips dead/malformed descriptors, and sorts shared server first", async () => {
    const cliDir = await makeTempDir();
    const daemonDir = NodePath.join(cliDir, "daemon");
    await NodeFSP.mkdir(daemonDir, { recursive: true });

    const olderCli = NodePath.join(daemonDir, "cli_40001.json");
    const newerCli = NodePath.join(daemonDir, "cli_40002.json");
    const sharedFile = NodePath.join(daemonDir, "cli-server.json");
    const deadCli = NodePath.join(daemonDir, "cli_40003.json");
    const badJson = NodePath.join(daemonDir, "cli_bad.json");
    const ignoredFile = NodePath.join(daemonDir, "other.json");

    await NodeFSP.writeFile(
      olderCli,
      JSON.stringify({
        pid: process.pid,
        httpPort: 40001,
        csrfToken: "tok-old",
        lsVersion: "1.6.5",
        subclientType: "cli",
      }),
    );
    await NodeFSP.writeFile(
      newerCli,
      JSON.stringify({
        pid: process.pid,
        httpPort: 40002,
        csrfToken: "tok-new",
        lsVersion: "1.6.5",
        subclientType: "cli",
      }),
    );
    await NodeFSP.writeFile(
      sharedFile,
      JSON.stringify({
        schemaVersion: 1,
        protocolVersion: 1,
        pid: process.pid,
        port: 40000,
        csrfToken: "tok-shared",
        version: "1.6.5",
        mode: "local",
      }),
    );
    // `agy server` also writes a sibling `cli_<port>.json` for the same PID/port; it must dedupe to the shared entry.
    await NodeFSP.writeFile(
      NodePath.join(daemonDir, "cli_40000.json"),
      JSON.stringify({
        pid: process.pid,
        httpPort: 40000,
        csrfToken: "tok-shared",
        lsVersion: "1.6.5",
        subclientType: "cli",
      }),
    );
    await NodeFSP.writeFile(
      deadCli,
      JSON.stringify({
        pid: 999_999_999,
        httpPort: 40003,
        csrfToken: "tok-dead",
      }),
    );
    await NodeFSP.writeFile(badJson, "{not json");
    await NodeFSP.writeFile(
      ignoredFile,
      JSON.stringify({ pid: process.pid, httpPort: 40004, csrfToken: "tok-ignored" }),
    );

    const tOld = new Date("2026-01-01T00:00:00Z");
    const tNew = new Date("2026-01-02T00:00:00Z");
    await NodeFSP.utimes(olderCli, tOld, tOld);
    await NodeFSP.utimes(newerCli, tNew, tNew);

    const daemons = await discoverAntigravityDaemons(cliDir);
    expect(daemons.map((d) => ({ port: d.httpPort, shared: d.isSharedServer }))).toEqual([
      { port: 40000, shared: true },
      { port: 40002, shared: false },
      { port: 40001, shared: false },
    ]);
  });

  it("reads SQLite conversation_summaries filtering non_top_level, maxAgeMs, and Go zero timestamps", async () => {
    const cliDir = await makeTempDir();
    const recentIso = "2099-01-01 00:00:00.000000+00:00";
    const oldIso = "2020-01-01 00:00:00.000000+00:00";

    createSummaryDb(cliDir, [
      {
        conversation_id: "conv-recent",
        title: "Recent session",
        step_count: 42,
        last_modified_time: recentIso,
        workspace_uris: JSON.stringify(["file:///tmp/repo-a"]),
        status: "CASCADE_RUN_STATUS_IDLE",
        last_user_input_time: recentIso,
        last_user_input_step_index: 30,
        has_waiting_steps: 1,
        non_top_level: 0,
      },
      {
        conversation_id: "conv-subagent",
        title: "Subagent child",
        step_count: 10,
        last_modified_time: recentIso,
        non_top_level: 1,
      },
      {
        conversation_id: "conv-old",
        title: "",
        preview: "Old preview title",
        step_count: 5,
        last_modified_time: oldIso,
        workspace_uris: "file:///tmp/repo-b,file:///tmp/repo-c",
        last_user_input_time: "0001-01-01 00:00:00+00:00",
        last_user_input_step_index: -1,
        non_top_level: 0,
      },
    ]);

    const all = readAntigravityCliSummaries(cliDir);
    expect(all.map((s) => s.cascadeId)).toEqual(["conv-recent", "conv-old"]);
    expect(all[0]).toMatchObject({
      cascadeId: "conv-recent",
      title: "Recent session",
      stepCount: 42,
      workspaceUris: ["file:///tmp/repo-a"],
      lastUserInputStepIndex: 30,
      hasWaitingSteps: true,
    });
    expect(all[1]).toMatchObject({
      cascadeId: "conv-old",
      title: "Old preview title",
      workspaceUris: ["file:///tmp/repo-b", "file:///tmp/repo-c"],
      hasWaitingSteps: false,
    });
    expect(all[1]?.lastUserInputTime).toBeUndefined();
    expect(all[1]?.lastUserInputStepIndex).toBeUndefined();

    const recentOnly = readAntigravityCliSummaries(cliDir, { maxAgeMs: 3_600_000 });
    expect(recentOnly.map((s) => s.cascadeId)).toEqual(["conv-recent"]);

    const limited = readAntigravityCliSummaries(cliDir, { limit: 1 });
    expect(limited).toHaveLength(1);
  });

  it("performs Connect HTTP+JSON unary RPCs with protocol and CSRF headers", async () => {
    const received: Array<{
      readonly method: string;
      readonly protocol: string | undefined;
      readonly csrf: string | undefined;
      readonly body: unknown;
    }> = [];

    const { port } = await startMockDaemonServer(({ method, headers, rawBody, res }) => {
      received.push({
        method,
        protocol: headers["connect-protocol-version"] as string | undefined,
        csrf: headers["x-antigravity-csrf-token"] as string | undefined,
        body: JSON.parse(rawBody.toString("utf8")),
      });
      res.setHeader("Content-Type", "application/json");
      if (method === "GetAllCascadeTrajectories") {
        res.end(
          JSON.stringify({
            trajectorySummaries: {
              "cid-1": {
                trajectoryId: "traj-1",
                summary: "Live session",
                status: "CASCADE_RUN_STATUS_RUNNING",
                stepCount: 12,
                lastModifiedTime: "2026-12-30T01:50:00.000Z",
                workspaces: [{ workspaceFolderAbsoluteUri: "file:///tmp/project" }],
              },
            },
          }),
        );
        return;
      }
      if (method === "GetCascadeTrajectorySteps") {
        res.end(
          JSON.stringify({
            steps: [
              {
                type: "CORTEX_STEP_TYPE_USER_INPUT",
                status: "CORTEX_STEP_STATUS_DONE",
                userInput: { items: [{ text: "hello" }] },
              },
            ],
          }),
        );
        return;
      }
      if (method === "StartCascade") {
        res.end(JSON.stringify({ cascadeId: "cid-new" }));
        return;
      }
      res.end(JSON.stringify({}));
    });

    const daemon = makeEndpoint(port);
    const trajectories = await getAllCascadeTrajectories(daemon);
    expect(trajectories).toHaveLength(1);
    expect(trajectories[0]).toMatchObject({
      cascadeId: "cid-1",
      trajectoryId: "traj-1",
      title: "Live session",
      status: "CASCADE_RUN_STATUS_RUNNING",
      workspaceUris: ["file:///tmp/project"],
      daemon,
    });

    const steps = await getCascadeTrajectorySteps(daemon, "cid-1", 0, 10);
    expect(steps).toHaveLength(1);

    const started = await startCascade(daemon, {
      workspaceUris: ["file:///tmp/project"],
      requestedModel: "gemini-4-neon",
    });
    expect(started).toEqual({ cascadeId: "cid-new" });

    await sendUserCascadeMessage(daemon, {
      cascadeId: "cid-new",
      text: "Fix tests",
      model: "gemini-4-neon",
      continueExecution: true,
    });

    await cancelCascadeInvocation(daemon, "cid-new");

    await handleCascadeUserInteraction(daemon, {
      cascadeId: "cid-new",
      trajectoryId: "traj-1",
      stepIndex: 4,
      interaction: { runCommand: { confirm: true } },
    });

    for (const call of received) {
      expect(call.protocol).toBe("1");
      expect(call.csrf).toBe("test-csrf-token");
    }
    expect(received.find((c) => c.method === "SendUserCascadeMessage")?.body).toEqual({
      cascadeId: "cid-new",
      items: [{ text: "Fix tests" }],
      cascadeConfig: { plannerConfig: { requestedModel: { model: "gemini-4-neon" } } },
      continueExecution: true,
    });
    expect(received.find((c) => c.method === "HandleCascadeUserInteraction")?.body).toEqual({
      cascadeId: "cid-new",
      interaction: {
        trajectoryId: "traj-1",
        stepIndex: 4,
        runCommand: { confirm: true },
      },
    });
  });

  it("streams Connect 5-byte envelopes including uncompressed, gzip-compressed, and EOS error frames", async () => {
    let streamMode: "ok" | "error" = "ok";
    let receivedRequestEnvelope: unknown;

    const { port } = await startMockDaemonServer(({ headers, rawBody, res }) => {
      expect(headers["content-type"]).toBe("application/connect+json");
      expect(headers["connect-protocol-version"]).toBe("1");
      expect(headers["x-antigravity-csrf-token"]).toBe("test-csrf-token");
      const reqLen = rawBody.readUInt32BE(1);
      receivedRequestEnvelope = JSON.parse(rawBody.subarray(5, 5 + reqLen).toString("utf8"));

      res.setHeader("Content-Type", "application/connect+json");
      if (streamMode === "ok") {
        const f1 = encodeConnectFrame(
          {
            update: {
              conversationId: "cid-stream",
              status: "CASCADE_RUN_STATUS_RUNNING",
              mainTrajectoryUpdate: {
                stepsUpdate: {
                  indices: [0],
                  steps: [
                    {
                      type: "CORTEX_STEP_TYPE_PLANNER_RESPONSE",
                      status: "CORTEX_STEP_STATUS_RUNNING",
                      plannerResponse: { response: "Hello " },
                    },
                  ],
                },
              },
            },
          },
          0,
        );
        const f2 = encodeConnectFrame(
          {
            update: {
              conversationId: "cid-stream",
              status: "CASCADE_RUN_STATUS_IDLE",
              mainTrajectoryUpdate: {
                stepsUpdate: {
                  indices: [0],
                  steps: [
                    {
                      type: "CORTEX_STEP_TYPE_PLANNER_RESPONSE",
                      status: "CORTEX_STEP_STATUS_DONE",
                      plannerResponse: { response: "Hello world!" },
                    },
                  ],
                },
              },
            },
          },
          1, // gzip compressed
        );
        const eos = encodeConnectFrame({}, 2);
        const combined = Buffer.concat([f1, f2, eos]);
        // Split across odd chunk boundaries to test frame reassembly.
        res.write(combined.subarray(0, 7));
        res.write(combined.subarray(7, 41));
        res.end(combined.subarray(41));
        return;
      }

      const errorEos = encodeConnectFrame(
        { error: { code: "not_found", message: "cascade missing" } },
        2,
      );
      res.end(errorEos);
    });

    const daemon = makeEndpoint(port);
    const updates: Array<AntigravityAgentStateUpdate> = [];
    for await (const update of streamAgentStateUpdates(daemon, {
      conversationId: "cid-stream",
      subscriberId: "sub-1",
    })) {
      updates.push(update);
    }

    expect(receivedRequestEnvelope).toEqual({
      conversationId: "cid-stream",
      subscriberId: "sub-1",
    });
    expect(updates).toHaveLength(2);
    expect(updates[0]?.status).toBe("CASCADE_RUN_STATUS_RUNNING");
    expect(updates[1]?.status).toBe("CASCADE_RUN_STATUS_IDLE");
    expect(updates[1]?.mainTrajectoryUpdate?.stepsUpdate?.steps?.[0]?.plannerResponse).toEqual({
      response: "Hello world!",
    });

    streamMode = "error";
    await expect(async () => {
      for await (const _ of streamAgentStateUpdates(daemon, {
        conversationId: "cid-missing",
        subscriberId: "sub-2",
      })) {
        // consume
      }
    }).rejects.toThrow("cascade missing");
  });

  it("merges live daemons with SQLite summaries and locates the owning daemon", async () => {
    const cliDir = await makeTempDir();
    const daemonDir = NodePath.join(cliDir, "daemon");
    await NodeFSP.mkdir(daemonDir, { recursive: true });

    const idleServer = await startMockDaemonServer(({ res }) => {
      res.setHeader("Content-Type", "application/json");
      res.end(
        JSON.stringify({
          trajectorySummaries: {
            "cid-shared": {
              status: "CASCADE_RUN_STATUS_IDLE",
              stepCount: 5,
              lastModifiedTime: "2026-12-30T01:00:00.000Z",
            },
          },
        }),
      );
    });

    const runningServer = await startMockDaemonServer(({ res }) => {
      res.setHeader("Content-Type", "application/json");
      res.end(
        JSON.stringify({
          trajectorySummaries: {
            "cid-shared": {
              status: "CASCADE_RUN_STATUS_RUNNING",
              stepCount: 9,
              lastModifiedTime: "2026-12-30T02:00:00.000Z",
            },
          },
        }),
      );
    });

    await NodeFSP.writeFile(
      NodePath.join(daemonDir, "cli-server.json"),
      JSON.stringify({
        pid: process.pid,
        httpPort: idleServer.port,
        csrfToken: "tok-shared",
        lsVersion: "1.6.5",
        subclientType: "cli-server",
      }),
    );
    await NodeFSP.writeFile(
      NodePath.join(daemonDir, `cli_${runningServer.port}.json`),
      JSON.stringify({
        pid: process.pid,
        httpPort: runningServer.port,
        csrfToken: "tok-run",
        lsVersion: "1.6.5",
        subclientType: "cli",
      }),
    );

    createSummaryDb(cliDir, [
      {
        conversation_id: "cid-shared",
        title: "Persisted title from SQLite",
        step_count: 4,
        last_modified_time: "2026-12-30 00:30:00+00:00",
        workspace_uris: JSON.stringify(["file:///tmp/workspace"]),
      },
      {
        conversation_id: "cid-db-only",
        title: "Archived DB session",
        step_count: 20,
        last_modified_time: "2026-12-29 12:00:00+00:00",
      },
    ]);

    const merged = await listLiveAndRecentAntigravitySessions({ cliDataDir: cliDir });
    expect(merged.map((s) => s.cascadeId)).toEqual(["cid-shared", "cid-db-only"]);
    expect(merged[0]).toMatchObject({
      cascadeId: "cid-shared",
      title: "Persisted title from SQLite",
      status: "CASCADE_RUN_STATUS_RUNNING",
      stepCount: 9,
      workspaceUris: ["file:///tmp/workspace"],
    });
    expect(merged[0]?.daemon?.httpPort).toBe(runningServer.port);

    const owner = await findDaemonForCascade("cid-shared", cliDir);
    expect(owner?.httpPort).toBe(runningServer.port);

    // Unknown cascade falls back to shared server.
    const fallbackOwner = await findDaemonForCascade("cid-unknown", cliDir);
    expect(fallbackOwner?.httpPort).toBe(idleServer.port);
    expect(fallbackOwner?.isSharedServer).toBe(true);
  });

  it("ensureSharedAntigravityServer spawns binary when missing and waits until responsive", async () => {
    const cliDir = await makeTempDir();
    const daemonDir = NodePath.join(cliDir, "daemon");
    await NodeFSP.mkdir(daemonDir, { recursive: true });

    const server = await startMockDaemonServer(({ res }) => {
      res.setHeader("Content-Type", "application/json");
      res.end(JSON.stringify({ trajectorySummaries: {} }));
    });

    const fakeAgy = NodePath.join(cliDir, "fake-agy.sh");
    const descriptorPath = NodePath.join(daemonDir, "cli-server.json");
    const descriptorJson = JSON.stringify({
      pid: process.pid,
      httpPort: server.port,
      csrfToken: "tok-spawned",
      lsVersion: "1.6.5",
      subclientType: "cli-server",
    });
    await NodeFSP.writeFile(
      fakeAgy,
      `#!/bin/sh\nif [ "$1" = "server" ] && [ "$2" = "start" ]; then\n  printf '%s' '${descriptorJson}' > '${descriptorPath}'\nfi\n`,
    );
    NodeFS.chmodSync(fakeAgy, 0o755);

    const endpoint = await ensureSharedAntigravityServer({
      binaryPath: fakeAgy,
      cliDataDir: cliDir,
      timeoutMs: 5_000,
    });
    expect(endpoint.httpPort).toBe(server.port);
    expect(endpoint.isSharedServer).toBe(true);
    expect(endpoint.csrfToken).toBe("tok-spawned");
  });

  it("extracts user, reasoning, and assistant messages from Cortex steps", () => {
    const steps: ReadonlyArray<AntigravityCortexStep> = [
      {
        type: "CORTEX_STEP_TYPE_SYSTEM_MESSAGE",
        status: "CORTEX_STEP_STATUS_DONE",
      },
      {
        type: "CORTEX_STEP_TYPE_USER_INPUT",
        status: "CORTEX_STEP_STATUS_DONE",
        metadata: { createdAt: "2026-12-30T01:00:00Z" },
        userInput: { items: [{ text: "Explain the bug" }] },
      },
      {
        type: "CORTEX_STEP_TYPE_PLANNER_RESPONSE",
        status: "CORTEX_STEP_STATUS_DONE",
        metadata: { createdAt: "2026-12-30T01:00:05Z" },
        plannerResponse: {
          thinking: "Checking the stack trace...",
          response: "Raw answer",
          modifiedResponse: "Polished answer",
        },
      },
    ];

    expect(extractHistoryMessagesFromSteps(steps)).toEqual([
      {
        role: "user",
        text: "Explain the bug",
        createdAt: "2026-12-30T01:00:00.000Z",
      },
      {
        role: "reasoning",
        text: "Checking the stack trace...",
        createdAt: "2026-12-30T01:00:05.000Z",
      },
      {
        role: "assistant",
        text: "Polished answer",
        createdAt: "2026-12-30T01:00:05.000Z",
      },
    ]);
  });
});
