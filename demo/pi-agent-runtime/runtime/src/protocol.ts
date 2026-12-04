const MAX_MESSAGE_BYTES = 32 * 1024;
const decoder = new TextDecoder("utf-8", { fatal: true, ignoreBOM: true });

export interface SessionCommand {
  argv?: string[];
  shell?: string;
  workingDirectory?: string;
  env?: Record<string, string>;
  stdin?: Buffer | Uint8Array;
}

export function parseAgentCommand(command: SessionCommand | undefined): string {
  if (!command || !Array.isArray(command.argv)) {
    throw new ValidationError("agent message command is required");
  }
  if (command.shell) {
    throw new ValidationError("shell commands are not supported by the agent Runtime");
  }
  if (command.argv.length !== 2 || command.argv[0] !== "kruntime-agent" || command.argv[1] !== "message") {
    throw new ValidationError("only kruntime-agent message is supported");
  }
  if (command.workingDirectory) {
    throw new ValidationError("agent messages must use the session workspace root");
  }
  if (command.env && Object.keys(command.env).length > 0) {
    throw new ValidationError("agent messages do not accept per-command environment overrides");
  }

  const stdin = command.stdin;
  if (!stdin?.length || stdin.length > MAX_MESSAGE_BYTES) {
    throw new ValidationError(`agent message stdin must be between 1 and ${MAX_MESSAGE_BYTES} bytes`);
  }

  let text: string;
  try {
    text = decoder.decode(stdin);
  } catch {
    throw new ValidationError("agent message stdin must be valid UTF-8 text");
  }
  if (text.trim() === "") {
    throw new ValidationError("agent message text must be non-empty");
  }
  return text;
}

export class ValidationError extends Error {}
