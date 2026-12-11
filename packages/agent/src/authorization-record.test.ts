// The path from `env.authorize` through the authz extension to the cycle
// record that a real IsogitStore commits in `cycle.json`.

import { afterEach, beforeEach, describe, expect, test } from "bun:test";
import * as fs from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { type } from "arktype";
import git from "isomorphic-git";

import type { AuthzCallResult } from "@intx/inference";
import { createInboundMessage } from "@intx/mime";
import { createIsogitStore } from "@intx/storage-isogit/node";
import { CycleRecord } from "@intx/types/cycle-record";
import { hasCode } from "@intx/types/has-code";
import type { InferenceSource } from "@intx/types/inference-config";
import type {
  ReactorCapabilities,
  ReactorDirector,
  ReactorInboundEvent,
} from "@intx/types/reactor";
import type { ToolCall, ToolResult } from "@intx/types/tool-execution";

import { createAgent } from "./agent";
import { defineAgent } from "./definition";
import { defineDirector } from "./director";
import { createDirectorRegistry } from "./director-registry";
import type { BaseEnv } from "./env";
import { defineTool } from "./tool";
import { waitForReactorDone } from "./testing";

const SOURCE: InferenceSource = {
  id: "anthropic:cycle-test",
  provider: "anthropic",
  baseURL: "http://localhost:1",
  credentialId: "test-key",
  model: "claude-test",
};

const tool = defineTool<BaseEnv>({
  id: "@intx-test/cycle/test_tool",
  definitions: [{ name: "test_tool" }],
  factory: () => ({
    definitions: [
      {
        name: "test_tool",
        description: "test tool",
        inputSchema: { type: "object", properties: {} },
      },
    ],
    async run(call: ToolCall): Promise<ToolResult> {
      return { callId: call.id, content: "ok", isError: false };
    },
  }),
});

const director: ReactorDirector = {
  async decide(event: ReactorInboundEvent, _s, caps: ReactorCapabilities) {
    if (event.type === "message.received") {
      return caps.executeTools([
        { id: "call-test_tool", name: "test_tool", arguments: {} },
      ]);
    }
    return caps.done();
  },
};

function registry(): BaseEnv["directors"] {
  const d = defineDirector({
    id: "@intx-test/cycle/probe",
    configSchema: type({}),
    factory: () => director,
  });
  return createDirectorRegistry({
    factories: [d.factory],
    defaultId: d.factory.id,
  });
}

async function run(
  workdir: string,
  authorize: BaseEnv["authorize"],
): Promise<CycleRecord["decisions"]> {
  const storage = await createIsogitStore(workdir);
  const env: BaseEnv = {
    sources: [SOURCE],
    defaultSource: SOURCE.id,
    readCurrentMaterial: (credentialId) => ({ secret: credentialId }),
    storage,
    workdir,
    authorize,
    directors: registry(),
  };
  const def = defineAgent({
    id: "cycle-authz",
    systemPrompt: "test",
    tools: [tool],
    capabilities: [],
    inference: {
      sources: [{ provider: SOURCE.provider, model: SOURCE.model }],
    },
  });
  const agent = await createAgent(def, env);
  const stream = agent.stream();
  try {
    agent.deliver(
      createInboundMessage({
        from: "user@local",
        to: "agent@local",
        content: "trigger",
        interchangeType: "conversation.message",
      }),
    );
    await waitForReactorDone(stream);
  } finally {
    await agent.close();
  }
  const log = await git.log({ fs, dir: workdir });
  const decisions: CycleRecord["decisions"] = [];
  for (const entry of log.reverse()) {
    try {
      const { blob } = await git.readBlob({
        fs,
        dir: workdir,
        oid: entry.oid,
        filepath: "cycle.json",
      });
      decisions.push(
        ...CycleRecord.assert(JSON.parse(new TextDecoder().decode(blob)))
          .decisions,
      );
    } catch (cause) {
      if (!hasCode(cause) || cause.code !== "NotFoundError") throw cause;
    }
  }
  return decisions;
}

describe("a tool call's authorization reaches the committed cycle record", () => {
  let workdir: string;
  beforeEach(() => {
    workdir = fs.mkdtempSync(join(tmpdir(), "agent-cycle-authz-"));
  });
  afterEach(() => fs.rmSync(workdir, { recursive: true, force: true }));

  test("an allowed call records its authorization", async () => {
    const decisions = await run(
      workdir,
      async (): Promise<AuthzCallResult> => ({
        effect: "allow",
        matchingGrants: [],
        resolvedBy: null,
      }),
    );
    expect(decisions).toHaveLength(1);
    expect(decisions[0]).toMatchObject({
      callId: "call-test_tool",
      outcome: "allow",
      authorization: {
        resource: "tool:test_tool",
        action: "invoke",
        effect: "allow",
      },
    });
  });

  test("a denied call records a block with its authorization", async () => {
    const decisions = await run(
      workdir,
      async (): Promise<AuthzCallResult> => ({
        effect: "deny",
        matchingGrants: [],
        resolvedBy: null,
      }),
    );
    expect(decisions).toHaveLength(1);
    expect(decisions[0]).toMatchObject({
      callId: "call-test_tool",
      outcome: "block",
      authorization: { resource: "tool:test_tool", effect: "deny" },
    });
  });

  test("an authorize that throws records a block that names the throw", async () => {
    const decisions = await run(workdir, async () => {
      throw new Error("policy store down");
    });
    expect(decisions).toHaveLength(1);
    expect(decisions[0]).toMatchObject({
      callId: "call-test_tool",
      outcome: "block",
    });
    expect(decisions[0]?.reason).toContain("policy store down");
  });
});
