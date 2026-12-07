import { readFileSync, writeFileSync } from "node:fs";

export default function (cmd) {
  const request = JSON.parse(readFileSync(process.env.OMNIFLOW_CHAT_REQUEST_PATH, "utf8"));
  const messages = request.messages.map(({ role, content }) => ({
    role,
    content: [{ type: "text", text: content }],
  }));
  // Register the synthetic search tool so the host's name filter can disable it.
  cmd.addTool({
    schema: {
      name: "search_tools",
      description: "Disabled in chat sessions.",
      input_schema: { type: "object", properties: {} },
    },
    readOnly: true,
    run() {
      return { ok: false, error: "Tools are disabled in chat sessions." };
    },
  });
  cmd.hooks({
    beforeModelRequest() {
      cmd.setActiveTools([]);
      if (!cmd.getAllTools().includes("search_tools") || cmd.getActiveTools().length !== 0) {
        process.exit(1);
      }
    },
    transformSystemPrompt() {
      return request.system;
    },
    transformContext() {
      return messages;
    },
    beforeToolCall() {
      return { block: true, terminate: true };
    },
  });
  writeFileSync(process.env.OMNIFLOW_CHAT_READY_PATH, "", { mode: 0o600 });
}
