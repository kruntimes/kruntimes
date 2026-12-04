import type { AgentTurn } from "./pi-agent-engine.js";

const MAX_LIVE_DELTAS = 112;
const MAX_DELTA_BYTES = 4 * 1024;
export const MAX_STREAMED_TEXT_BYTES = 32 * 1024;
const MAX_RESULT_BYTES = 6 * 1024;

// Runtimed journals each operation event before delivery. Batching keeps both
// the number and size of events below its 128-event and 8 KiB per-event limits.
export class TurnOutput {
  private pending = "";
  private timer?: ReturnType<typeof setTimeout>;
  private bytes = 0;
  private frames = 0;
  truncated = false;

  constructor(private readonly emit: (data: Buffer) => void) {}

  append(text: string): void {
    if (this.truncated) return;
    const accepted = utf8Prefix(text, MAX_STREAMED_TEXT_BYTES - this.bytes);
    this.truncated = accepted.length < text.length;
    this.bytes += Buffer.byteLength(accepted);
    this.pending += accepted;
    if (!accepted || this.frames >= MAX_LIVE_DELTAS || this.timer) return;

    if (this.frames === 0) this.flush(MAX_LIVE_DELTAS);
    // Keep the first few updates responsive and spend the remaining event
    // budget more slowly on long replies.
    const delay = this.frames < 10 ? 150 : this.frames < 80 ? 1_000 : 5_000;
    this.timer = setTimeout(() => {
      this.timer = undefined;
      this.flush(MAX_LIVE_DELTAS);
    }, delay);
  }

  flush(frameLimit = Infinity): void {
    while (this.pending && this.frames < frameLimit) {
      const chunk = utf8Prefix(this.pending, MAX_DELTA_BYTES);
      this.pending = this.pending.slice(chunk.length);
      this.frames++;
      this.emit(Buffer.from(chunk));
    }
  }

  stop(): void {
    clearTimeout(this.timer);
  }
}

export function encodeTurn(operationID: string, result: AgentTurn): Buffer {
  const full = Buffer.from(JSON.stringify({ operationID, ...result }));
  if (full.length <= MAX_RESULT_BYTES) return full;

  const bounded = { operationID, text: "", events: [], truncated: true };
  let remaining = MAX_RESULT_BYTES - Buffer.byteLength(JSON.stringify(bounded));
  for (const character of result.text) {
    remaining -= Buffer.byteLength(JSON.stringify(character)) - 2;
    if (remaining < 0) break;
    bounded.text += character;
  }
  return Buffer.from(JSON.stringify(bounded));
}

export function utf8Prefix(text: string, limit: number): string {
  if (Buffer.byteLength(text) <= limit) return text;
  let end = 0;
  for (const character of text) {
    limit -= Buffer.byteLength(character);
    if (limit < 0) break;
    end += character.length;
  }
  return text.slice(0, end);
}
