import assert from "node:assert/strict";
import test from "node:test";

import { parseAgentCommand, ValidationError } from "../src/protocol.js";
import type { SessionCommand } from "../src/protocol.js";

function command(text: string, overrides: Partial<SessionCommand> = {}): SessionCommand {
  return { argv: ["kruntime-agent", "message"], stdin: Buffer.from(text), ...overrides };
}

test("accepts plain UTF-8 text and preserves whitespace and embedded line breaks", () => {
  const text = "  你好，能帮忙吗？\n请解释一下。  ";
  assert.equal(parseAgentCommand(command(text)), text);
});

test("accepts JSON-shaped text literally", () => {
  const text = '{"text":"explain this JSON"}';
  assert.equal(parseAgentCommand(command(text)), text);
});

for (const [name, value] of [
  ["shell", command("x", { shell: "id" })],
  ["wrong argv", command("x", { argv: ["bash", "-c", "id"] })],
  ["working directory", command("x", { workingDirectory: "other" })],
  ["environment", command("x", { env: { HOME: "/tmp" } })],
  ["invalid UTF-8", command("", { stdin: Buffer.from([0xff]) })],
  ["empty text", command("")],
  ["whitespace-only text", command(" \n\t ")],
  ["oversized UTF-8 text", command("界".repeat(11_000))],
] as const) {
  test(`rejects ${name}`, () => assert.throws(() => parseAgentCommand(value), ValidationError));
}
