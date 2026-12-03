import { builtinModels } from "@earendil-works/pi-ai/providers/all";
import {
  createAgentSession,
  DefaultResourceLoader,
  ModelRuntime,
  SessionManager,
  SettingsManager,
  type AgentSession,
} from "@earendil-works/pi-coding-agent";

import { MAX_STREAMED_TEXT_BYTES, utf8Prefix } from "./turn-output.js";

const AGENT_DIRECTORY = "/app/agent";
const MAX_EVENT_SUMMARIES = 32;

export interface AgentTurn {
  text: string;
  events: Array<{ type: string; timestamp: string }>;
  truncated?: boolean;
}

export interface EngineInput {
  runUID: string;
  workingDirectory: string;
  message: string;
  systemPrompt: string;
  signal: AbortSignal;
  onText: (text: string) => void;
}

export class PiAgentEngine {
  readonly modelName: string;
  private readonly sessions = new Map<string, AgentSession>();
  private readonly settingsManager = SettingsManager.inMemory({
    compaction: { enabled: false },
    // A retry could replace text already delivered to the caller.
    retry: { enabled: false },
  });
  private modelRuntime: Promise<ModelRuntime> | undefined;

  constructor({ model = process.env.KRUNTIME_PI_MODEL || process.env.PI_MODEL } = {}) {
    this.modelName = model ?? "";
  }

  async send({ runUID, workingDirectory, message, systemPrompt, signal, onText }: EngineInput): Promise<AgentTurn> {
    signal.throwIfAborted();
    const session = await this.sessionFor(runUID, workingDirectory, systemPrompt);
    signal.throwIfAborted();
    const messageCount = session.agent.state.messages.length;
    const events: AgentTurn["events"] = [];
    let hasDelta = false;
    const unsubscribe = session.subscribe((event) => {
      if (events.length < MAX_EVENT_SUMMARIES && event.type !== "message_update") {
        events.push({ type: event.type, timestamp: new Date().toISOString() });
      }
      if (event.type !== "message_update" || signal.aborted) return;
      const delta = event.assistantMessageEvent;
      if (delta.type === "text_delta" && delta.delta) {
        hasDelta = true;
        onText(delta.delta);
      }
    });
    const abort = () => { void session.abort().catch(() => {}); };
    signal.addEventListener("abort", abort, { once: true });
    try {
      await session.prompt(message, {
        expandPromptTemplates: false,
        preflightResult: (ready) => {
          if (ready) signal.throwIfAborted();
        },
      });
      signal.throwIfAborted();
      const reply = session.agent.state.messages.slice(messageCount).findLast((entry) => entry.role === "assistant");
      if (!reply || reply.stopReason === "error" || reply.stopReason === "aborted") {
        throw new Error("model did not complete the turn");
      }
      const text = reply.content.map((part) => part.type === "text" ? part.text : "").join("");
      if (!hasDelta) onText(text);
      const boundedText = utf8Prefix(text, MAX_STREAMED_TEXT_BYTES);
      const result: AgentTurn = { text: boundedText, events };
      if (boundedText.length < text.length) result.truncated = true;
      return result;
    } finally {
      signal.removeEventListener("abort", abort);
      unsubscribe();
    }
  }

  async close(runUID: string): Promise<void> {
    const session = this.sessions.get(runUID);
    this.sessions.delete(runUID);
    session?.dispose();
  }

  private async sessionFor(runUID: string, workingDirectory: string, systemPrompt: string): Promise<AgentSession> {
    const current = this.sessions.get(runUID);
    if (current) return current;

    const loader = new DefaultResourceLoader({
      cwd: AGENT_DIRECTORY,
      agentDir: AGENT_DIRECTORY,
      settingsManager: this.settingsManager,
      noExtensions: true,
      noSkills: true,
      noPromptTemplates: true,
      noThemes: true,
      noContextFiles: true,
      systemPromptOverride: () => systemPrompt,
    });
    await loader.reload();
    const created = await createAgentSession({
      cwd: workingDirectory,
      agentDir: AGENT_DIRECTORY,
      model: this.resolveModel(),
      modelRuntime: await this.modelRuntimeFor(),
      sessionManager: SessionManager.inMemory(),
      settingsManager: this.settingsManager,
      resourceLoader: loader,
      tools: [],
    });
    const session = created.session;
    this.sessions.set(runUID, session);
    return session;
  }

  private resolveModel() {
    if (!this.modelName.includes("/")) {
      throw new Error("KRUNTIME_PI_MODEL must be provider/model");
    }
    const [provider, modelName] = this.modelName.split("/", 2);
    const model = builtinModels().getModel(provider, modelName);
    if (!model) throw new Error(`Pi model ${this.modelName} is not available`);
    return model;
  }

  private modelRuntimeFor(): Promise<ModelRuntime> {
    this.modelRuntime ??= ModelRuntime.create();
    return this.modelRuntime;
  }
}
