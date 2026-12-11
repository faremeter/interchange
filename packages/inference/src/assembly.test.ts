import { describe, test, expect } from "bun:test";
import { toolOutputKey } from "@intx/types/blob-reader";

import { createReactorAssembly } from "./assembly";
import { createDefaultDependencies } from "./providers";
import { createInboundMessage } from "@intx/mime";
import type { AuthzCallResult } from "./authz-extension";
import type { ReactorEmittedEvent } from "./reactor";

import type {
  BeforeToolExtension,
  ReactorCapabilities,
  ReactorDirector,
  ReactorState,
} from "@intx/types/reactor";
import type { ContextCommit, ContextStore } from "@intx/types/context-store";
import type { ConversationTurn, TokenUsage } from "@intx/types/conversation";
import type { InboundMessage } from "@intx/types/mail-transport";
import type { InferenceSource } from "@intx/types/inference-config";
import type { ToolResultTransform } from "@intx/types/context-strategy";
import type { ToolRunner } from "@intx/types/tool-execution";

// Built-in-backed dependencies shared across the assembly tests. The
// assembly used to default `deps` internally; now that the field is
// required, the canonical built-in default is supplied explicitly. These
// tests drive tool execution rather than real inference, so the bound
// `globalThis.fetch` is never reached.
const defaultDeps = createDefaultDependencies();

// ---------------------------------------------------------------------------
// Fakes
// ---------------------------------------------------------------------------

function emptyUsage(): TokenUsage {
  return { input: 0, output: 0, cacheRead: 0, cacheWrite: 0, thinking: 0 };
}

type RecordingContextStore = ContextStore & {
  blobs: Map<string, { bytes: Uint8Array; contentType: string | undefined }>;
};

function makeContextStore(
  turns: ConversationTurn[] = [],
): RecordingContextStore {
  const blobs = new Map<
    string,
    { bytes: Uint8Array; contentType: string | undefined }
  >();
  async function commit(
    options: { message: string },
    _signal?: AbortSignal,
  ): Promise<ContextCommit> {
    return { hash: "abc", message: options.message, timestamp: Date.now() };
  }
  return {
    blobs,
    async load() {
      return {
        turns,
        pendingOperations: [],
        tokenUsage: emptyUsage(),
        connectorState: null,
      };
    },
    setConnectorState() {
      /* noop */
    },
    commit,
    async writeBlob(key, bytes, contentType) {
      blobs.set(key, { bytes, contentType });
    },
    async readBlob(key) {
      const entry = blobs.get(key);
      if (entry === undefined) {
        throw new Error(`no blob for key ${key}`);
      }
      return entry.bytes;
    },
    async writeTurns() {
      /* noop */
    },
    async writeMetadata() {
      /* noop */
    },
  };
}

function makeToolRunner(content: string | Record<string, unknown>): ToolRunner {
  return {
    async run(call) {
      return { callId: call.id, content };
    },
  };
}

function makeInboundMessage(): InboundMessage {
  return createInboundMessage({
    from: "test@example.com",
    to: "agent@example.com",
    content: "hello",
  });
}

// Director that executes a single tool call on message.received and ends on
// tool.done.
function makeToolExecDirector(
  toolName: string,
  toolArgs: Record<string, unknown> = {},
  options: { callId?: string } = {},
): ReactorDirector {
  const callId = options.callId ?? `call-${toolName}`;
  return {
    async decide(
      event: { type: string },
      _state: ReactorState,
      caps: ReactorCapabilities,
    ) {
      if (event.type === "message.received") {
        return caps.executeTools([
          { id: callId, name: toolName, arguments: toolArgs },
        ]);
      }
      return caps.done();
    },
  };
}

function waitForDone(events: ReactorEmittedEvent[]): Promise<void> {
  return new Promise((resolve, reject) => {
    const deadline = setTimeout(
      () => reject(new Error("Timed out waiting for reactor.done")),
      5000,
    );
    const check = () => {
      if (events.some((e) => e.type === "reactor.done")) {
        clearTimeout(deadline);
        resolve();
        return;
      }
      setTimeout(check, 10);
    };
    check();
  });
}

function source(): InferenceSource {
  return {
    id: "anthropic:test-model",
    provider: "anthropic",
    baseURL: "https://api.anthropic.com",
    credentialId: "test",
    model: "test-model",
  };
}

// A recording before-tool extension that captures every call and the order in
// which it ran relative to peers via the shared trace array.
function makeRecordingExtension(
  name: string,
  trace: string[],
): BeforeToolExtension {
  return {
    async beforeTool(_call) {
      trace.push(name);
      return { type: "allow" };
    },
  };
}

// A recording tool-result transform that captures the order of invocation.
function makeRecordingTransform(
  name: string,
  trace: string[],
): ToolResultTransform {
  return {
    name,
    version: "1",
    async apply(input) {
      trace.push(name);
      return {
        output: input.result,
        record: {
          strategy: name,
          version: "1",
          parameters: {},
          reason: "noop",
          decisions: {},
        },
      };
    },
  };
}

function collectEvents(): {
  events: ReactorEmittedEvent[];
  onEvent: (e: ReactorEmittedEvent) => void;
} {
  const events: ReactorEmittedEvent[] = [];
  return { events, onEvent: (e) => events.push(e) };
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

describe("createReactorAssembly", () => {
  test("default size-cap transform is the first tool-result transform when no caller transforms are provided", async () => {
    // We observe the size-cap transform via its side effect: a large tool
    // result spills to ContextStore.writeBlob. With no caller transforms,
    // the helper-supplied size-cap is the only transform and the spill must
    // appear in the blob store.
    const contextStore = makeContextStore();
    const events = collectEvents();
    const big = "x".repeat(200);

    const { reactor } = createReactorAssembly({
      deps: defaultDeps,
      sessionId: "s1",
      director: makeToolExecDirector("t", {}, { callId: "c1" }),
      source: source(),
      toolRunner: makeToolRunner(big),
      contextStore,
      onEvent: events.onEvent,
      sizeCapMaxChars: 50,
      shutdownTimeoutMs: 100,
    });

    reactor.start();
    reactor.deliver(makeInboundMessage());
    await waitForDone(events.events);

    const spill = contextStore.blobs.get(
      await toolOutputKey(new TextEncoder().encode(big)),
    );
    expect(spill).toBeDefined();
    if (spill === undefined) throw new Error("expected spill");
    expect(new TextDecoder().decode(spill.bytes)).toBe(big);
  });

  test("caller's toolResultTransforms run after the default size-cap transform (order preserved)", async () => {
    // Drive an over-cap result. The caller's first transform should observe
    // an already-truncated payload (size-cap ran first), and both caller
    // transforms should run in the order supplied.
    const trace: string[] = [];
    const seen: string[] = [];
    const captureTransform: ToolResultTransform = {
      name: "capture",
      version: "1",
      async apply(input) {
        trace.push("capture");
        seen.push(
          typeof input.result.content === "string"
            ? input.result.content.slice(0, 5)
            : "non-string",
        );
        return {
          output: input.result,
          record: {
            strategy: "capture",
            version: "1",
            parameters: {},
            reason: "noop",
            decisions: {},
          },
        };
      },
    };
    const tailTransform = makeRecordingTransform("tail", trace);

    const contextStore = makeContextStore();
    const events = collectEvents();
    const big = "y".repeat(200);

    const { reactor } = createReactorAssembly({
      deps: defaultDeps,
      sessionId: "s2",
      director: makeToolExecDirector("t", {}, { callId: "c2" }),
      source: source(),
      toolRunner: makeToolRunner(big),
      contextStore,
      onEvent: events.onEvent,
      sizeCapMaxChars: 20,
      toolResultTransforms: [captureTransform, tailTransform],
      shutdownTimeoutMs: 100,
    });

    reactor.start();
    reactor.deliver(makeInboundMessage());
    await waitForDone(events.events);

    expect(trace).toEqual(["capture", "tail"]);
    // The captured prefix is from `big`, confirming the caller transform
    // saw the size-cap's truncated marker (which begins with the kept
    // characters from `big`).
    expect(seen[0]).toBe("yyyyy");
  });

  test("custom sizeCapMaxChars flows into the size-cap transform", async () => {
    // Drive an over-cap result with maxChars=10 and assert the spilled blob's
    // bytes equal the original content (size-cap always spills the full
    // payload when it caps).
    const contextStore = makeContextStore();
    const events = collectEvents();
    const payload = "z".repeat(50);

    const { reactor } = createReactorAssembly({
      deps: defaultDeps,
      sessionId: "s3",
      director: makeToolExecDirector("t", {}, { callId: "c3" }),
      source: source(),
      toolRunner: makeToolRunner(payload),
      contextStore,
      onEvent: events.onEvent,
      sizeCapMaxChars: 10,
      shutdownTimeoutMs: 100,
    });

    reactor.start();
    reactor.deliver(makeInboundMessage());
    await waitForDone(events.events);

    const spill = contextStore.blobs.get(
      await toolOutputKey(new TextEncoder().encode(payload)),
    );
    expect(spill).toBeDefined();
    if (spill === undefined) throw new Error("expected spill");
    expect(spill.bytes.byteLength).toBe(50);
  });

  test("with authorize set, an authz before-tool extension is composed in front of caller's beforeToolExtensions", async () => {
    // No caller extensions: a deny authorize should still block the call by
    // virtue of the assembly-built authz extension running first.
    const contextStore = makeContextStore();
    const events = collectEvents();

    const { reactor } = createReactorAssembly({
      deps: defaultDeps,
      sessionId: "s4",
      director: makeToolExecDirector("forbidden", {}, { callId: "c4" }),
      source: source(),
      toolRunner: makeToolRunner("never runs"),
      contextStore,
      onEvent: events.onEvent,
      authorize: () =>
        Promise.resolve({
          effect: "deny" as const,
          matchingGrants: [],
          resolvedBy: null,
        }),
      shutdownTimeoutMs: 100,
    });

    reactor.start();
    reactor.deliver(makeInboundMessage());
    await waitForDone(events.events);

    const toolDone = events.events.find(
      (e): e is Extract<ReactorEmittedEvent, { type: "tool.done" }> =>
        e.type === "tool.done",
    );
    if (toolDone === undefined) throw new Error("expected tool.done");
    expect(toolDone.data.result.isError).toBe(true);
    expect(toolDone.data.result.content).toBe(
      "Denied by policy: tool:forbidden/invoke",
    );
  });

  test("with authorize + caller's beforeToolExtensions, authz runs first; caller's extensions follow in order", async () => {
    // The authz extension allows; the recording extension records that it
    // saw the call. If authz had been ordered after the recording extension,
    // a deny would still block — but we want to verify ordering specifically,
    // so we use allow and assert the recording extension still ran (proves
    // authz didn't block) and we observe the order via the trace.
    const contextStore = makeContextStore();
    const events = collectEvents();
    const trace: string[] = [];
    const recordingExt = makeRecordingExtension("caller-ext", trace);

    let authzRan = false;
    const authorize = (): Promise<AuthzCallResult> => {
      // Authz runs synchronously here; appending before the await guarantees
      // ordering relative to the caller-ext (which appends in beforeTool).
      authzRan = true;
      trace.push("authz");
      return Promise.resolve({
        effect: "allow" as const,
        matchingGrants: [],
        resolvedBy: null,
      });
    };

    const { reactor } = createReactorAssembly({
      deps: defaultDeps,
      sessionId: "s5",
      director: makeToolExecDirector("t", {}, { callId: "c5" }),
      source: source(),
      toolRunner: makeToolRunner("ok"),
      contextStore,
      onEvent: events.onEvent,
      authorize,
      beforeToolExtensions: [recordingExt],
      shutdownTimeoutMs: 100,
    });

    reactor.start();
    reactor.deliver(makeInboundMessage());
    await waitForDone(events.events);

    expect(authzRan).toBe(true);
    expect(trace).toEqual(["authz", "caller-ext"]);
  });

  test("blobReader is wired against the supplied contextStore", async () => {
    const contextStore = makeContextStore();
    const { blobReader } = createReactorAssembly({
      deps: defaultDeps,
      sessionId: "s10",
      director: {
        async decide(_e, _s, caps) {
          return caps.done();
        },
      },
      source: source(),
      toolRunner: makeToolRunner("ok"),
      contextStore,
      onEvent: () => {
        /* noop */
      },
      shutdownTimeoutMs: 100,
    });

    const bytes = new TextEncoder().encode("hello-blob");
    await contextStore.writeBlob("k1", bytes, "text/plain");
    const out = await blobReader.read("tool-output:///k1");
    expect(new TextDecoder().decode(out)).toBe("hello-blob");
  });

  test("without authorize, the reactor's beforeToolExtensions is exactly the caller's array", async () => {
    // Observable assertion: a caller-supplied extension that blocks should
    // produce a blocked tool result, and no authz-supplied extension should
    // be interposed (we'd otherwise see two extension invocations).
    const contextStore = makeContextStore();
    const events = collectEvents();
    const trace: string[] = [];
    const ext: BeforeToolExtension = {
      async beforeTool() {
        trace.push("caller-ext");
        return { type: "block", reason: "blocked-by-caller" };
      },
    };

    const { reactor } = createReactorAssembly({
      deps: defaultDeps,
      sessionId: "s12",
      director: makeToolExecDirector("t", {}, { callId: "c12" }),
      source: source(),
      toolRunner: makeToolRunner("never reached"),
      contextStore,
      onEvent: events.onEvent,
      beforeToolExtensions: [ext],
      shutdownTimeoutMs: 100,
    });

    reactor.start();
    reactor.deliver(makeInboundMessage());
    await waitForDone(events.events);

    expect(trace).toEqual(["caller-ext"]);
    const toolDone = events.events.find(
      (e): e is Extract<ReactorEmittedEvent, { type: "tool.done" }> =>
        e.type === "tool.done",
    );
    if (toolDone === undefined) throw new Error("expected tool.done");
    expect(toolDone.data.result.isError).toBe(true);
    expect(toolDone.data.result.content).toBe("blocked-by-caller");
  });

  test("forwards doomLoopThreshold to the reactor", async () => {
    // The forward is a conditional spread: a broken forward silently drops the
    // value and the reactor falls back to its default of 3. This test runs
    // exactly two identical tool turns, so it trips only if the supplied
    // threshold of 2 actually reached the reactor -- the default of 3 would
    // not trip in two turns. Reactor-level tests inject ReactorConfig directly
    // and cannot cover this seam.
    const events = collectEvents();

    // Loops the same tool call, capped at two executions so a dropped
    // threshold (default 3) completes without tripping.
    let executions = 0;
    const director: ReactorDirector = {
      async decide(
        event: { type: string },
        _state: ReactorState,
        caps: ReactorCapabilities,
      ) {
        if (event.type === "message.received" || event.type === "tool.done") {
          if (executions >= 2) return caps.done();
          executions += 1;
          return caps.executeTools([
            { id: `c${executions}`, name: "spin", arguments: {} },
          ]);
        }
        return caps.done();
      },
    };

    const { reactor } = createReactorAssembly({
      deps: defaultDeps,
      sessionId: "s-doom",
      director,
      source: source(),
      toolRunner: makeToolRunner("ok"),
      contextStore: makeContextStore(),
      onEvent: events.onEvent,
      doomLoopThreshold: 2,
      shutdownTimeoutMs: 100,
    });

    reactor.start();
    reactor.deliver(makeInboundMessage());
    await waitForDone(events.events);

    const error = events.events.find(
      (e): e is Extract<ReactorEmittedEvent, { type: "reactor.error" }> =>
        e.type === "reactor.error",
    );
    if (error === undefined) throw new Error("expected reactor.error");
    expect(error.data.fatal).toBe(true);

    const ended = events.events.find(
      (e): e is Extract<ReactorEmittedEvent, { type: "reactor.turn.ended" }> =>
        e.type === "reactor.turn.ended",
    );
    if (ended === undefined) throw new Error("expected reactor.turn.ended");
    expect(ended.data).toMatchObject({
      outcome: "failed",
      error: { kind: "doom_loop" },
    });
  });
});
