import { mkdir, realpath } from "node:fs/promises";
import path from "node:path";

import grpc from "@grpc/grpc-js";

import { PiAgentEngine, type AgentTurn, type EngineInput } from "./pi-agent-engine.js";
import { parseAgentCommand, ValidationError } from "./protocol.js";
import type { SessionCommand } from "./protocol.js";
import { encodeTurn, TurnOutput } from "./turn-output.js";

const READY = "SESSION_STATE_READY";
const SYSTEM_PROMPT_ANNOTATION = "kruntimes.io/system-prompt";
const MAX_SYSTEM_PROMPT_BYTES = 64 * 1024;
const COMPONENT = "pi-agent-runtime";

/**
 * Built-in system prompt used when the caller supplies neither the
 * kruntimes.io/system-prompt Run annotation nor KRUNTIME_DEFAULT_SYSTEM_PROMPT.
 * The Runtime exposes no tools, so the prompt must not imply any capability
 * beyond a plain model turn.
 */
export const DEFAULT_SYSTEM_PROMPT =
  "You are a helpful assistant running in a kruntimes Session. You have no tools: you cannot run commands, read or write files, or access the network. Never claim to have used a tool or performed those actions. Answer the user's message directly, accurately, and concisely.";

interface SessionIdentity {
  runUid: string;
  assignedPodUid: string;
}

interface SessionEntry {
  identity: SessionIdentity;
  workingDirectory: string;
  systemPrompt: string;
  lastActivityUnixNano: string;
  lastLeaseHeartbeatUnixNano: string;
  streams: Set<() => void>;
  active?: ActiveOperation;
  closing?: Promise<void>;
}

export interface Engine {
  send(input: EngineInput): Promise<AgentTurn>;
  close(runUID: string): Promise<void>;
}

type UnaryCall = { request: Record<string, any> };
type Callback = (error: Error | null, response?: Record<string, unknown>) => void;
type UnaryHandler = (call: UnaryCall, callback: Callback) => void;

interface OperationRequest {
  identity?: SessionIdentity;
  idempotencyKey?: string;
  afterSequence?: string;
  command?: SessionCommand;
}

interface StreamInput {
  open?: { identity?: SessionIdentity };
  submit?: OperationRequest;
  cancel?: { operationId?: string };
  heartbeat?: object;
}

interface ActiveOperation {
  id: string;
  controller: AbortController;
  finished?: Promise<void>;
}

type StreamCall = grpc.ServerDuplexStream<StreamInput, Record<string, unknown>>;
type StreamHandler = (call: StreamCall) => void;
export type SessionService = Record<string, UnaryHandler | StreamHandler>;

export class AgentRuntimeServer {
  private readonly workspaceRoot: string;
  private readonly engine: Engine;
  private readonly defaultSystemPrompt: string;
  private readonly sessions = new Map<string, SessionEntry>();

  constructor({
    workspaceRoot = process.env.KRUNTIME_WORKSPACE_ROOT || "/workspace",
    engine = new PiAgentEngine(),
    defaultSystemPrompt = systemPromptFromEnvironment(),
  }: { workspaceRoot?: string; engine?: Engine; defaultSystemPrompt?: string } = {}) {
    this.workspaceRoot = workspaceRoot;
    this.engine = engine;
    this.defaultSystemPrompt = defaultSystemPrompt;
  }

  runtimeService(): Record<string, UnaryHandler> {
    return {
      Execute: (_call, callback) => callback(grpcError(grpc.status.FAILED_PRECONDITION, "agent Runtime supports Session Runs only")),
      Status: (_call, callback) => callback(grpcError(grpc.status.NOT_FOUND, "execution not found")),
      List: (_call, callback) => callback(null, { entries: [] }),
      Cancel: (_call, callback) => callback(grpcError(grpc.status.FAILED_PRECONDITION, "agent Runtime supports Session Runs only")),
      Forget: (_call, callback) => callback(grpcError(grpc.status.FAILED_PRECONDITION, "agent Runtime supports Session Runs only")),
      Health: (_call, callback) => callback(null, { healthy: true }),
    };
  }

  sessionService(): SessionService {
    return {
      RegisterSession: (call: UnaryCall, callback: Callback) => void this.registerSession(call, callback),
      GetSessionStatus: (call: UnaryCall, callback: Callback) => this.getSessionStatus(call, callback),
      StreamSessionOperation: (call: StreamCall) => this.streamSessionOperation(call),
      ReadSessionFile: (_call, callback) => callback(grpcError(grpc.status.PERMISSION_DENIED, "agent Runtime does not expose Session files")),
      ListSessionFiles: (_call, callback) => callback(grpcError(grpc.status.PERMISSION_DENIED, "agent Runtime does not expose Session files")),
      CloseSession: (call: UnaryCall, callback: Callback) => void this.closeSession(call, callback),
    };
  }

  private async registerSession(call: UnaryCall, callback: Callback): Promise<void> {
    try {
      const identity = identityFor(call.request.identity);
      const workingDirectory = await this.sessionDirectory(call.request.workingDir);
      const metadata = metadataFor(call.request.metadata);
      const systemPrompt = extractSystemPrompt(metadata, this.defaultSystemPrompt);
      const current = this.sessions.get(identity.runUid);
      if (current) {
        if (current.closing || !sameIdentity(current.identity, identity)) {
          throw grpcError(grpc.status.FAILED_PRECONDITION, "session assignment is stale or closing");
        }
        if (current.systemPrompt !== systemPrompt) {
          throw grpcError(grpc.status.FAILED_PRECONDITION, "session system prompt is already pinned");
        }
        callback(null, statusFor(current));
        return;
      }
      const session: SessionEntry = {
        identity,
        workingDirectory,
        systemPrompt,
        lastActivityUnixNano: nowNano(),
        lastLeaseHeartbeatUnixNano: nowNano(),
        streams: new Set(),
      };
      this.sessions.set(identity.runUid, session);
      callback(null, statusFor(session));
    } catch (error) {
      callback(asGrpcError(error));
    }
  }

  private getSessionStatus(call: UnaryCall, callback: Callback): void {
    try {
      callback(null, statusFor(this.sessionFor(call.request.identity)));
    } catch (error) {
      callback(asGrpcError(error));
    }
  }

  private streamSessionOperation(call: StreamCall): void {
    let session: SessionEntry | undefined;
    let active: ActiveOperation | undefined;
    let stopped = false;
    const stop = () => {
      if (stopped) return;
      stopped = true;
      session?.streams.delete(end);
      active?.controller.abort();
    };
    const end = () => {
      stop();
      call.end();
    };
    call.on("cancelled", stop);
    call.on("error", stop);
    call.on("close", stop);
    call.on("end", end);
    call.on("data", (input: StreamInput) => {
      if (stopped) return;
      try {
        const frameCount = [input.open, input.submit, input.cancel, input.heartbeat].filter(Boolean).length;
        if (frameCount !== 1) {
          throw grpcError(grpc.status.INVALID_ARGUMENT, "exactly one session operation input is required");
        }
        if (!session) {
          if (!input.open) {
            throw grpcError(grpc.status.INVALID_ARGUMENT, "session operation stream must start with open");
          }
          session = this.sessionFor(input.open.identity);
          session.streams.add(end);
          session.lastLeaseHeartbeatUnixNano = nowNano();
          call.write({ opened: { lastLeaseHeartbeatUnixNano: session.lastLeaseHeartbeatUnixNano } });
        } else if (input.open) {
          throw grpcError(grpc.status.INVALID_ARGUMENT, "session operation stream is already open");
        } else if (input.heartbeat) {
          session.lastLeaseHeartbeatUnixNano = nowNano();
        } else if (input.cancel) {
          if (active && active.id === input.cancel.operationId) active.controller.abort();
        } else if (input.submit) {
          const request = input.submit;
          const id = request.idempotencyKey;
          if (!id || Buffer.byteLength(id, "utf8") > 128) {
            throw grpcError(grpc.status.INVALID_ARGUMENT, "session operation idempotency key must be 1–128 bytes");
          }
          if (active) {
            throw grpcError(grpc.status.FAILED_PRECONDITION, "session operation is already active on this stream");
          }
          if (session.active) {
            call.write({ operationId: id, failed: { code: grpc.status.FAILED_PRECONDITION, message: "session operation is already active" } });
            return;
          }
          const operation: ActiveOperation = { id, controller: new AbortController() };
          active = operation;
          session.active = operation;
          const entry = session;
          operation.finished = this.runOperation(entry, request, operation, (event) => {
            if (!stopped) call.write({ operationId: id, ...event });
          }, () => {
            active = undefined;
            entry.active = undefined;
          });
        }
      } catch (error) {
        call.emit("error", asGrpcError(error));
      }
    });
  }

  private async runOperation(
    session: SessionEntry,
    request: OperationRequest,
    operation: ActiveOperation,
    emit: (event: Record<string, unknown>) => void,
    finish: () => void,
  ): Promise<void> {
    const { signal } = operation.controller;
    const output = new TurnOutput((data) => {
      if (!signal.aborted) emit({ progress: { kind: "SESSION_OPERATION_PROGRESS_KIND_TEXT_DELTA", data, contentType: "text/plain; charset=utf-8" } });
    });
    let terminal: Record<string, unknown>;
    try {
      if (request.identity && !sameIdentity(session.identity, identityFor(request.identity))) {
        throw grpcError(grpc.status.FAILED_PRECONDITION, "session operation assignment does not match the open stream");
      }
      if (Number(request.afterSequence ?? 0) !== 0) {
        throw grpcError(grpc.status.INVALID_ARGUMENT, "agent Runtime does not resume Session operations");
      }
      if (!request.command) {
        throw grpcError(grpc.status.INVALID_ARGUMENT, "agent Runtime accepts exactly one command operation");
      }
      const message = parseAgentCommand(request.command);
      session.lastActivityUnixNano = nowNano();
      emit({ progress: { kind: "SESSION_OPERATION_PROGRESS_KIND_STATUS", message: "Generating response" } });
      const result = await this.engine.send({
        runUID: session.identity.runUid,
        workingDirectory: session.workingDirectory,
        message,
        systemPrompt: session.systemPrompt,
        signal,
        onText: (text) => {
          if (!signal.aborted) output.append(text);
        },
      });
      signal.throwIfAborted();
      output.flush();
      if (output.truncated || result.truncated) {
        emit({ progress: { kind: "SESSION_OPERATION_PROGRESS_KIND_STATUS", message: "Streamed response truncated at 32 KiB" } });
      }
      terminal = { completed: { command: { exitCode: 0, stdout: encodeTurn(operation.id, result) } } };
    } catch (error) {
      const failure = signal.aborted
        ? grpcError(grpc.status.CANCELLED, "agent operation cancelled")
        : asGrpcError(error);
      terminal = { failed: { code: failure.code, message: failure.message } };
    } finally {
      output.stop();
      finish();
    }
    writeAudit(session.identity.runUid, operation.id, signal.aborted ? "cancelled" : terminal.failed ? "failed" : "completed");
    emit(terminal);
  }

  private async closeSession(call: UnaryCall, callback: Callback): Promise<void> {
    try {
      const identity = identityFor(call.request.identity);
      const current = this.sessions.get(identity.runUid);
      if (current && !sameIdentity(current.identity, identity)) throw grpcError(grpc.status.FAILED_PRECONDITION, "session assignment is stale");
      if (current) {
        current.closing ??= this.disposeSession(current);
        await current.closing;
        if (this.sessions.get(identity.runUid) === current) this.sessions.delete(identity.runUid);
      }
      callback(null, { identity });
    } catch (error) {
      callback(asGrpcError(error));
    }
  }

  private async disposeSession(session: SessionEntry): Promise<void> {
    const operation = session.active;
    for (const end of session.streams) end();
    await operation?.finished;
    await this.engine.close(session.identity.runUid);
  }

  private sessionFor(value: unknown): SessionEntry {
    const identity = identityFor(value);
    const session = this.sessions.get(identity.runUid);
    if (!session) throw grpcError(grpc.status.NOT_FOUND, "session not found");
    if (session.closing || !sameIdentity(session.identity, identity)) {
      throw grpcError(grpc.status.FAILED_PRECONDITION, "session assignment is stale or closing");
    }
    return session;
  }

  private async sessionDirectory(directory: unknown): Promise<string> {
    if (typeof directory !== "string" || !path.isAbsolute(directory)) throw grpcError(grpc.status.INVALID_ARGUMENT, "session working directory is required");
    await mkdir(this.workspaceRoot, { recursive: true });
    const root = await realpath(this.workspaceRoot);
    await mkdir(directory, { recursive: true });
    const candidate = await realpath(directory);
    if (candidate !== root && !candidate.startsWith(`${root}${path.sep}`)) {
      throw grpcError(grpc.status.INVALID_ARGUMENT, "session working directory must be within the runtime workspace");
    }
    return candidate;
  }
}

function identityFor(value: unknown): SessionIdentity {
  if (!isRecord(value) || typeof value.runUid !== "string" || value.runUid === "" || typeof value.assignedPodUid !== "string" || value.assignedPodUid === "") {
    throw grpcError(grpc.status.INVALID_ARGUMENT, "session run uid and assigned pod uid are required");
  }
  return { runUid: value.runUid, assignedPodUid: value.assignedPodUid };
}

function metadataFor(value: unknown): Record<string, string> {
  if (value === undefined || value === null) return {};
  if (!isRecord(value) || Object.values(value).some((entry) => typeof entry !== "string")) {
    throw grpcError(grpc.status.INVALID_ARGUMENT, "session metadata must contain string values");
  }
  return { ...value } as Record<string, string>;
}

/** Extracts the pinned system prompt from Session registration metadata. */
function extractSystemPrompt(metadata: Record<string, string>, fallback: string): string {
  const value = metadata[SYSTEM_PROMPT_ANNOTATION];
  if (value === undefined) return fallback;
  const trimmed = value.trim();
  if (trimmed === "") return fallback;
  if (Buffer.byteLength(trimmed, "utf8") > MAX_SYSTEM_PROMPT_BYTES) {
    throw grpcError(grpc.status.INVALID_ARGUMENT, `annotation ${SYSTEM_PROMPT_ANNOTATION} must not exceed ${MAX_SYSTEM_PROMPT_BYTES} bytes`);
  }
  return trimmed;
}

function systemPromptFromEnvironment(): string {
  const configured = process.env.KRUNTIME_DEFAULT_SYSTEM_PROMPT?.trim();
  return configured ? configured : DEFAULT_SYSTEM_PROMPT;
}

function statusFor(session: SessionEntry): Record<string, unknown> {
  return {
    identity: session.identity,
    state: READY,
    lastActivityUnixNano: session.lastActivityUnixNano,
    lastLeaseHeartbeatUnixNano: session.lastLeaseHeartbeatUnixNano,
  };
}

function nowNano(): string { return (BigInt(Date.now()) * 1_000_000n).toString(); }
function sameIdentity(left: SessionIdentity, right: SessionIdentity): boolean { return left.runUid === right.runUid && left.assignedPodUid === right.assignedPodUid; }

class GrpcError extends Error {
  constructor(readonly code: number, message: string) {
    super(message);
  }
}

function grpcError(code: number, message: string): GrpcError {
  return new GrpcError(code, message);
}

function asGrpcError(error: unknown): GrpcError {
  if (error instanceof GrpcError) return error;
  if (error instanceof ValidationError) return grpcError(grpc.status.INVALID_ARGUMENT, error.message);
  return grpcError(grpc.status.INTERNAL, "agent Runtime failed to process the message");
}

function writeAudit(runUID: string, operationID: string, outcome: string): void {
  process.stdout.write(`${JSON.stringify({ component: COMPONENT, run_uid: runUID, operation_id: operationID, outcome })}\n`);
}

function isRecord(value: unknown): value is Record<string, unknown> { return typeof value === "object" && value !== null && !Array.isArray(value); }
