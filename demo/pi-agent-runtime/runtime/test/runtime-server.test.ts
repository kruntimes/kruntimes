import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import test from "node:test";
import { fileURLToPath } from "node:url";

import grpc from "@grpc/grpc-js";
import protoLoader from "@grpc/proto-loader";

import { AgentRuntimeServer, DEFAULT_SYSTEM_PROMPT, type Engine } from "../src/runtime-server.js";
import type { EngineInput } from "../src/pi-agent-engine.js";

const PROMPT_ANNOTATION = "kruntimes.io/system-prompt";
const MAX_SYSTEM_PROMPT_BYTES = 64 * 1024;

interface CallbackResult {
  error: Error | null;
  response?: Record<string, unknown>;
}

interface FakeEngine extends Engine {
  calls: EngineInput[];
}

interface Fixture {
  server: AgentRuntimeServer;
  engine: FakeEngine;
  workspace: string;
  identity: { runUid: string; assignedPodUid: string };
  workingDir: string;
  transport: grpc.Server;
  client: SessionClient;
}

type WireInput = Record<string, unknown>;
interface WireEvent {
  operationId: string;
  opened?: { lastLeaseHeartbeatUnixNano: string };
  progress?: { kind: string; data: Buffer };
  completed?: { command: { exitCode: number; stdout: Buffer; stderr: Buffer; timedOut: boolean } };
  failed?: { code: number; message: string };
}

interface SessionClient extends grpc.Client {
  streamSessionOperation(options: grpc.CallOptions): grpc.ClientDuplexStream<WireInput, WireEvent>;
}

const protoPath = fileURLToPath(new URL("../../../../../api/runtime/v1/runtime.proto", import.meta.url));
const proto = protoLoader.loadSync(protoPath, { keepCase: false, longs: String, enums: String, defaults: true, oneofs: true });
const { executor: { v1: { SessionRuntime } } } = grpc.loadPackageDefinition(proto) as unknown as {
  executor: { v1: { SessionRuntime: grpc.ServiceClientConstructor } };
};

function fakeEngine(): FakeEngine {
  const calls: EngineInput[] = [];
  return {
    calls,
    send: async (input) => {
      calls.push(input);
      const text = `reply to ${input.message}`;
      input.onText(text);
      return { text, events: [] };
    },
    close: async () => {},
  };
}

async function fixture({ defaultSystemPrompt }: { defaultSystemPrompt?: string } = {}): Promise<Fixture> {
  const workspace = await mkdtemp(path.join(os.tmpdir(), "kruntime-pi-agent-"));
  const engine = fakeEngine();
  const server = new AgentRuntimeServer({ workspaceRoot: workspace, engine, defaultSystemPrompt });
  const transport = new grpc.Server();
  transport.addService(SessionRuntime.service, server.sessionService());
  const port = await new Promise<number>((resolve, reject) => {
    transport.bindAsync("127.0.0.1:0", grpc.ServerCredentials.createInsecure(), (error, port) => {
      if (error) reject(error);
      else resolve(port);
    });
  });
  const client = new SessionRuntime(`127.0.0.1:${port}`, grpc.credentials.createInsecure()) as unknown as SessionClient;
  return { server, engine, workspace, transport, client, identity: { runUid: "run-uid", assignedPodUid: "pod-uid" }, workingDir: path.join(workspace, "run-uid") };
}

async function removeFixture(current: Fixture): Promise<void> {
  current.client.close();
  current.transport.forceShutdown();
  await rm(current.workspace, { recursive: true, force: true });
}

function unary(server: AgentRuntimeServer, name: string, request: Record<string, unknown>): Promise<CallbackResult> {
  const handler = server.sessionService()[name] as unknown as (call: { request: Record<string, unknown> }, callback: (error: Error | null, response?: Record<string, unknown>) => void) => void;
  return new Promise((resolve) => {
    handler({ request }, (error, response) => resolve({ error, response }));
  });
}

function register(current: Fixture, metadata?: Record<string, string>): Promise<CallbackResult> {
  return unary(current.server, "RegisterSession", { identity: current.identity, workingDir: current.workingDir, ...(metadata === undefined ? {} : { metadata }) });
}

function command(overrides: Record<string, unknown> = {}): Record<string, unknown> {
  return {
    argv: ["kruntime-agent", "message"],
    stdin: Buffer.from("label the open issues"),
    shell: "",
    workingDirectory: "",
    env: {},
    ...overrides,
  };
}

async function openStream(current: Fixture) {
  const stream = current.client.streamSessionOperation({ deadline: Date.now() + 5_000 });
  const events: AsyncIterator<WireEvent> = stream[Symbol.asyncIterator]();
  const next = async () => {
    const event = await events.next();
    assert.equal(event.done, false, "stream closed before its next event");
    return event.value as WireEvent;
  };
  stream.write({ open: { identity: current.identity } });
  const opened = await next();
  assert.ok(opened.opened);
  assert.equal(opened.operationId, "");
  return { stream, next, opened: opened.opened };
}

async function streamOperation(current: Fixture, request: WireInput): Promise<WireEvent[]> {
  const { stream, next } = await openStream(current);
  const events: WireEvent[] = [];
  try {
    stream.write({ submit: { idempotencyKey: "operation-1", ...request } });
    while (true) {
      const event = await next();
      assert.equal(event.operationId, "operation-1");
      events.push(event);
      if (event.completed || event.failed) return events;
    }
  } finally {
    stream.end();
  }
}

function statusCode(error: Error | null | undefined): number | undefined {
  return error === undefined || error === null ? undefined : (error as Error & { code?: number }).code;
}

test("pins the trimmed system-prompt annotation and streams the completed turn", async () => {
  const current = await fixture({ defaultSystemPrompt: "fallback prompt" });
  try {
    const registered = await register(current, { [PROMPT_ANNOTATION]: "  You triage issues.  " });
    assert.equal(registered.error, null);
    assert.equal(registered.response?.state, "SESSION_STATE_READY");

    const streamed = await streamOperation(current, { identity: current.identity, command: command() });
    assert.equal(streamed.length, 3);
    assert.equal(streamed[0].progress?.kind, "SESSION_OPERATION_PROGRESS_KIND_STATUS");
    assert.equal(streamed[1].progress?.data.toString(), "reply to label the open issues");
    assert.equal(current.engine.calls.length, 1);
    assert.equal(current.engine.calls[0].systemPrompt, "You triage issues.");
    assert.equal(current.engine.calls[0].runUID, "run-uid");

    const completed = streamed[2].completed;
    assert.ok(completed);
    assert.equal(completed.command.exitCode, 0);
    assert.equal(completed.command.timedOut, false);
    assert.equal(completed.command.stderr.length, 0);
    assert.deepEqual(JSON.parse(Buffer.from(completed.command.stdout).toString("utf8")), {
      operationID: "operation-1",
      text: "reply to label the open issues",
      events: [],
    });
  } finally {
    await removeFixture(current);
  }
});

test("falls back to the default prompt when the annotation is absent or blank", async () => {
  const expectedDefault = process.env.KRUNTIME_DEFAULT_SYSTEM_PROMPT?.trim() || DEFAULT_SYSTEM_PROMPT;
  const current = await fixture();
  try {
    assert.equal((await register(current)).error, null);
    const streamed = await streamOperation(current, { command: command() });
    assert.ok(streamed.at(-1)?.completed);
    assert.equal(current.engine.calls[0].systemPrompt, expectedDefault);

    const again = await register(current, { [PROMPT_ANNOTATION]: "   \n\t " });
    assert.equal(again.error, null);
    assert.equal(again.response?.state, "SESSION_STATE_READY");
  } finally {
    await removeFixture(current);
  }
});

test("rejects an oversized system-prompt annotation", async () => {
  const current = await fixture();
  try {
    const oversized = "x".repeat(MAX_SYSTEM_PROMPT_BYTES + 1);
    const registered = await register(current, { [PROMPT_ANNOTATION]: oversized });
    assert.equal(statusCode(registered.error), grpc.status.INVALID_ARGUMENT);
    assert.match(registered.error?.message ?? "", /65536 bytes/);

    const status = await unary(current.server, "GetSessionStatus", { identity: current.identity });
    assert.equal(statusCode(status.error), grpc.status.NOT_FOUND);
    assert.equal(current.engine.calls.length, 0);

    const boundary = await register(current, { [PROMPT_ANNOTATION]: `${"y".repeat(MAX_SYSTEM_PROMPT_BYTES)}\n` });
    assert.equal(boundary.error, null);
    assert.equal(boundary.response?.state, "SESSION_STATE_READY");
  } finally {
    await removeFixture(current);
  }
});

test("rejects re-registration with a different pinned system prompt", async () => {
  const current = await fixture({ defaultSystemPrompt: "fallback prompt" });
  try {
    assert.equal((await register(current, { [PROMPT_ANNOTATION]: "first prompt" })).error, null);
    assert.equal((await register(current, { [PROMPT_ANNOTATION]: "first prompt" })).error, null);

    const different = await register(current, { [PROMPT_ANNOTATION]: "second prompt" });
    assert.equal(statusCode(different.error), grpc.status.FAILED_PRECONDITION);
    assert.match(different.error?.message ?? "", /pinned/);
  } finally {
    await removeFixture(current);
  }
});

test("never echoes the pinned system prompt in Session status", async () => {
  const current = await fixture({ defaultSystemPrompt: "fallback prompt" });
  try {
    assert.equal((await register(current, { [PROMPT_ANNOTATION]: "secret prompt text" })).error, null);

    const status = await unary(current.server, "GetSessionStatus", { identity: current.identity });
    assert.equal(status.error, null);
    assert.deepEqual(Object.keys(status.response ?? {}).sort(), ["identity", "lastActivityUnixNano", "lastLeaseHeartbeatUnixNano", "state"]);
    assert.equal(JSON.stringify(status.response).includes("secret prompt text"), false);

  } finally {
    await removeFixture(current);
  }
});

test("rejects shell commands before the engine runs", async () => {
  const current = await fixture();
  try {
    assert.equal((await register(current)).error, null);
    const streamed = await streamOperation(current, { command: { shell: "id" } });
    assert.equal(streamed.length, 1);
    assert.equal(streamed[0].failed?.code, grpc.status.INVALID_ARGUMENT);
    assert.match(streamed[0].failed?.message ?? "", /shell commands are not supported/);
    assert.equal(current.engine.calls.length, 0);
  } finally {
    await removeFixture(current);
  }
});

test("rejects unknown argv before the engine runs", async () => {
  const current = await fixture();
  try {
    assert.equal((await register(current)).error, null);
    const streamed = await streamOperation(current, { command: command({ argv: ["bash", "-c", "id"] }) });
    assert.equal(streamed.length, 1);
    assert.equal(streamed[0].failed?.code, grpc.status.INVALID_ARGUMENT);
    assert.equal(current.engine.calls.length, 0);
  } finally {
    await removeFixture(current);
  }
});

test("delivers a live delta, handles heartbeat and cancellation, and accepts another turn", async () => {
  const current = await fixture();
  const respond = current.engine.send;
  current.engine.send = async (input) => {
    if (input.message !== "label the open issues") return respond(input);
    input.onText("first piece");
    await new Promise<void>((resolve) => input.signal.addEventListener("abort", () => resolve(), { once: true }));
    throw input.signal.reason;
  };
  try {
    assert.equal((await register(current)).error, null);
    const { stream, next, opened } = await openStream(current);
    stream.write({ submit: { idempotencyKey: "cancel-me", command: command() } });
    assert.equal((await next()).progress?.kind, "SESSION_OPERATION_PROGRESS_KIND_STATUS");
    assert.equal((await next()).progress?.data.toString(), "first piece");
    const before = (await unary(current.server, "GetSessionStatus", { identity: current.identity })).response;
    await new Promise((resolve) => setTimeout(resolve, 5));
    stream.write({ heartbeat: {} });
    stream.write({ cancel: { operationId: "cancel-me" } });
    const cancelled = await next();
    assert.equal(cancelled.operationId, "cancel-me");
    assert.equal(cancelled.failed?.code, grpc.status.CANCELLED);
    const after = (await unary(current.server, "GetSessionStatus", { identity: current.identity })).response;
    assert.ok(BigInt(String(after?.lastLeaseHeartbeatUnixNano)) > BigInt(opened.lastLeaseHeartbeatUnixNano));
    assert.equal(after?.lastActivityUnixNano, before?.lastActivityUnixNano);

    const nextCommand = command({ stdin: Buffer.from("继续") });
    stream.write({ submit: { idempotencyKey: "next-turn", command: nextCommand } });
    assert.equal((await next()).progress?.kind, "SESSION_OPERATION_PROGRESS_KIND_STATUS");
    assert.equal((await next()).progress?.data.toString(), "reply to 继续");
    const completed = await next();
    assert.equal(completed.operationId, "next-turn");
    assert.equal(completed.completed?.command.exitCode, 0);
    stream.end();
  } finally {
    await removeFixture(current);
  }
});

test("bounds Unicode deltas and terminal JSON for the operation journal", async () => {
  const current = await fixture();
  current.engine.send = async (input) => {
    const fragment = "界🙂\n";
    for (let index = 0; index < 5_000; index++) input.onText(fragment);
    return { text: fragment.repeat(5_000), events: [] };
  };
  try {
    assert.equal((await register(current)).error, null);
    const events = await streamOperation(current, { command: command() });
    const chunks = events
      .filter((event) => event.progress?.kind === "SESSION_OPERATION_PROGRESS_KIND_TEXT_DELTA")
      .flatMap((event) => event.progress ? [event.progress.data] : []);
    const text = Buffer.concat(chunks);
    assert.ok(chunks.length < 128);
    assert.ok(chunks.every((chunk) => chunk.length <= 4 * 1024 && !chunk.toString().includes("�")));
    assert.ok(text.length > 30 * 1024 && text.length <= 32 * 1024);
    const result = events.at(-1)?.completed?.command.stdout;
    assert.ok(result && result.length <= 6 * 1024);
    assert.equal(JSON.parse(result.toString()).truncated, true);
  } finally {
    await removeFixture(current);
  }
});
