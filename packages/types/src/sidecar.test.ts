import { describe, test, expect } from "bun:test";
import { type } from "arktype";
import { APPROVAL_SNAPSHOT_MAX_BYTES } from "./tool-execution";
import {
  AgentDeployAckFrame,
  AgentDeployFrame,
  fitDeploymentError,
  CredentialsUpdateFrame,
  FrozenApprovalBundle,
  HubFrame,
  MAX_DEPLOYMENT_ADDRESS_LENGTH,
  MAX_DEPLOYMENT_ERROR_LENGTH,
  MAX_REF_TIP_ENTRY_LENGTH,
  MAX_REF_TIPS_FRAME,
  MAX_SIDECAR_INCARNATIONS,
  DEFAULT_SIDECAR_ACTIVE_DEPLOYMENTS,
  DEFAULT_SIDECAR_CAPACITY,
  DEFAULT_SIDECAR_RETAINED_DEPLOYMENTS,
  MAX_CACHED_SENDER_ADDRESSES_FRAME,
  MAX_CREDENTIAL_REVOCATIONS_FRAME,
  MAX_MAIL_ADDRESSES_FRAME,
  MAX_MAIL_OUTBOUND_BODY_BYTES,
  MAX_PROBE_GRANTS_FRAME,
  MAX_SIDECAR_FRAME_BYTES,
  MailInboundFrame,
  MailOutboundFrame,
  PackRejectFrame,
  PackRejectReason,
  HelloFrame,
  RunGrantsFrame,
  SenderKeyEvictFrame,
  SidecarFrame,
  SignalCorrelationRegisterFrame,
  WorkflowProbeResultFrame,
} from "./sidecar";

describe("MailOutboundFrame sender ownership claim", () => {
  const frame = {
    type: "mail.outbound",
    senderAddress: "run_sender@example.test",
    generation: 1,
    rawMessage: "bWFpbA==",
    recipients: ["recipient@example.test"],
  };

  test("accepts a frame with a sender address", () => {
    expect(MailOutboundFrame(frame) instanceof type.errors).toBe(false);
    expect(SidecarFrame(frame) instanceof type.errors).toBe(false);
  });

  test("rejects a frame with no sender address", () => {
    const { senderAddress: _, ...missingSender } = frame;
    expect(MailOutboundFrame(missingSender) instanceof type.errors).toBe(true);
    expect(SidecarFrame(missingSender) instanceof type.errors).toBe(true);
  });
});

describe("MailInboundFrame authenticated sender", () => {
  const frame = (authenticatedSender: string) => ({
    type: "mail.inbound",
    agentAddress: "run_a@example.test",
    generation: 1,
    rawMessage: "bWFpbA==",
    authenticatedSender,
  });

  test("accepts a sender", () => {
    expect(
      MailInboundFrame(frame("User@Example.test")) instanceof type.errors,
    ).toBe(false);
  });

  test("refuses an empty sender and a sender that holds NUL", () => {
    expect(MailInboundFrame(frame("")) instanceof type.errors).toBe(true);
    expect(MailInboundFrame(frame("a\u0000b")) instanceof type.errors).toBe(
      true,
    );
  });
});

describe("AgentDeployAckFrame public key", () => {
  // The hub records the key as the run principal's key, which must be the
  // 32-byte key the sidecar minted, in the lowercase hex it encodes.
  const ack = {
    type: "agent.deploy.ack",
    requestId: "req-1",
    agentAddress: "run_deploy@tenant.example",
    generation: 1,
    publicKey: "ab".repeat(32),
  };

  test("accepts 32 bytes of lowercase hex", () => {
    expect(AgentDeployAckFrame(ack) instanceof type.errors).toBe(false);
  });

  test.each([
    ["uppercase hex", "AB".repeat(32)],
    ["a 16-byte key", "ab".repeat(16)],
    ["non-hex characters", "zz".repeat(32)],
  ])("rejects %s", (_label, publicKey) => {
    expect(
      AgentDeployAckFrame({ ...ack, publicKey }) instanceof type.errors,
    ).toBe(true);
  });
});

describe("PackRejectFrame reason forward-compat", () => {
  const base = {
    type: "repo.pack.reject" as const,
    agentAddress: "agt_1@example.test",
    repoId: { kind: "workflow-run", id: "dep-1" },
    transferId: "xfer_1",
  };

  test("accepts a known reason", () => {
    const result = PackRejectFrame({ ...base, reason: "path_violation" });
    expect(result instanceof type.errors).toBe(false);
  });

  test("accepts an unknown reason a newer peer may add", () => {
    // The whole point of the widening: a reject carrying a reason this build
    // does not know still validates, so it reaches the reject handler (which
    // latches the transfer) instead of failing HubFrame validation and being
    // dropped -- a dropped reject stalls the transfer until the next disconnect.
    const result = PackRejectFrame({ ...base, reason: "some_future_reason" });
    expect(result instanceof type.errors).toBe(false);
  });

  test("still requires the structural fields (transferId)", () => {
    const result = PackRejectFrame({
      type: "repo.pack.reject",
      agentAddress: "agt_1@example.test",
      repoId: { kind: "workflow-run", id: "dep-1" },
      reason: "corrupt",
    });
    expect(result instanceof type.errors).toBe(true);
  });

  test("PackRejectReason stays strict for producers", () => {
    // Producers classify and construct through the enum, which is unchanged, so
    // a typo'd reason is still caught at the producer, not on the wire.
    expect(PackRejectReason("path_violation") instanceof type.errors).toBe(
      false,
    );
    expect(PackRejectReason("some_future_reason") instanceof type.errors).toBe(
      true,
    );
  });

  test("PackRejectReason names a receiver fault apart from a bad pack", () => {
    expect(PackRejectReason("unavailable") instanceof type.errors).toBe(false);
  });

  test("PackRejectReason names a pack that does not build on the tip", () => {
    expect(PackRejectReason("non_fast_forward") instanceof type.errors).toBe(
      false,
    );
  });

  test("PackRejectReason names an old tip the receiver does not hold", () => {
    expect(PackRejectReason("bad_ref") instanceof type.errors).toBe(false);
  });

  test("PackRejectReason names a new tip that is not a commit", () => {
    expect(PackRejectReason("invalid_new_value") instanceof type.errors).toBe(
      false,
    );
  });

  test.each([
    "incorrect_old_value",
    "reference_already_exists",
    "reference_does_not_exist",
  ])("PackRejectReason names the ref-transaction failure %s", (reason) => {
    expect(PackRejectReason(reason) instanceof type.errors).toBe(false);
  });

  test.each([
    ["absent", {}, undefined],
    ["null", { refTip: null }, null],
    ["a tip", { refTip: "a".repeat(40) }, "a".repeat(40)],
  ])("accepts a reject whose refTip is %s", (_label, refTip, expected) => {
    const result = PackRejectFrame({
      ...base,
      reason: "incorrect_old_value",
      ...refTip,
    });
    if (result instanceof type.errors) throw new Error(result.summary);
    expect(result.refTip).toBe(expected);
  });

  test("rejects a reject whose refTip is not a string or null", () => {
    const result = PackRejectFrame({
      ...base,
      reason: "incorrect_old_value",
      refTip: 7,
    });
    expect(result instanceof type.errors).toBe(true);
  });
});

describe("repo.pack.done old tip", () => {
  const done = {
    type: "repo.pack.done",
    agentAddress: "run_a@example.test",
    generation: 1,
    repoId: { kind: "workflow-run", id: "dep-1" },
    transferId: "xfer_1",
    ref: "refs/heads/main",
    commitSha: "a".repeat(40),
  };

  test("a sidecar done frame carries the old tip it saw, or null", () => {
    expect(
      SidecarFrame({ ...done, oldSha: "b".repeat(40) }) instanceof type.errors,
    ).toBe(false);
    expect(SidecarFrame({ ...done, oldSha: null }) instanceof type.errors).toBe(
      false,
    );
  });

  test("a sidecar done frame whose tip or old tip is not an object id is invalid", () => {
    const path = "../../../../dev/zero";
    expect(SidecarFrame({ ...done, oldSha: path }) instanceof type.errors).toBe(
      true,
    );
    expect(
      SidecarFrame({ ...done, commitSha: path, oldSha: null }) instanceof
        type.errors,
    ).toBe(true);
  });

  test("a sidecar done frame without an old tip is invalid", () => {
    expect(SidecarFrame(done) instanceof type.errors).toBe(true);
  });

  test("a Hub restore done frame needs no old tip", () => {
    expect(HubFrame(done) instanceof type.errors).toBe(false);
  });
});

describe("AgentDeployFrame", () => {
  const baseConfig = {
    sessionId: "ses_1",
    agentAddress: "agt_1@example.test",
    sources: [
      {
        id: "src_default",
        provider: "openai",
        baseURL: "https://api.openai.test",
        credentialId: "sk-test",
        model: "gpt-test",
      },
    ],
    defaultSource: "src_default",
  };

  const frameWithoutWorkflow = {
    type: "agent.deploy" as const,
    requestId: "req_1",
    agentAddress: "agt_1@example.test",
    generation: 1,
    config: baseConfig,
  };

  const stepSource = {
    id: "src_step",
    provider: "openai",
    baseURL: "https://api.openai.test",
    credentialId: "sk-step",
    model: "gpt-step",
  };

  // The source-ref pin every workflow frame carries: where the definition's
  // bytes come from plus the frozen dependency closure (empty here -- a
  // workflow with no dependencies).
  const validSourceRef = {
    source: { kind: "registry", registry: "npmjs" },
    closure: { schemaVersion: "1", topLevel: [], entries: [] },
  };

  test("rejects a frame with no workflow", () => {
    const result = AgentDeployFrame(frameWithoutWorkflow);
    expect(result instanceof type.errors).toBe(true);
  });

  test("accepts a workflow frame with per-step sources and a source-ref pin", () => {
    const result = AgentDeployFrame({
      ...frameWithoutWorkflow,
      workflow: {
        sources: { plan: [stepSource], act: [stepSource] },
        sourceRef: validSourceRef,
      },
    });
    expect(result instanceof type.errors).toBe(false);
  });

  test("rejects a workflow frame with no source-ref pin", () => {
    // Source-ref is the only deploy lineage; without the pin the sidecar has
    // no closure to evaluate the definition from, so the frame is rejected.
    const result = AgentDeployFrame({
      ...frameWithoutWorkflow,
      workflow: {
        sources: { plan: [stepSource] },
      },
    });
    expect(result instanceof type.errors).toBe(true);
  });

  test("rejects a workflow frame with no per-step sources", () => {
    const result = AgentDeployFrame({
      ...frameWithoutWorkflow,
      workflow: {
        sourceRef: validSourceRef,
      },
    });
    expect(result instanceof type.errors).toBe(true);
  });

  test("rejects a workflow frame whose step source chain is empty", () => {
    // Every step's failover chain must carry at least one source.
    const result = AgentDeployFrame({
      ...frameWithoutWorkflow,
      workflow: {
        sources: { plan: [] },
        sourceRef: validSourceRef,
      },
    });
    expect(result instanceof type.errors).toBe(true);
  });
});

describe("CredentialsUpdateFrame", () => {
  const material = {
    credentialId: "cred_a",
    providerKey: "http",
    origin: "https://api.example.test",
    secret: "sk-real",
  };
  const binding = {
    handle: "gh",
    credentialId: "cred_a",
    consumer: "tool:@intx/tools-example",
  };
  const base = {
    type: "credentials.update" as const,
    requestId: "req_1",
    agentAddress: "agt_1@example.test",
    generation: 1,
  };

  test("accepts a well-formed delivery", () => {
    const result = CredentialsUpdateFrame({
      ...base,
      delivery: { bindings: [binding], materials: [material] },
    });
    expect(result instanceof type.errors).toBe(false);
  });

  test("accepts an empty delivery (a revocation that evicts every credential)", () => {
    const result = CredentialsUpdateFrame({
      ...base,
      delivery: { bindings: [], materials: [] },
    });
    expect(result instanceof type.errors).toBe(false);
  });

  test("rejects a material entry missing its secret", () => {
    const result = CredentialsUpdateFrame({
      ...base,
      delivery: {
        bindings: [binding],
        materials: [
          {
            credentialId: "cred_a",
            providerKey: "http",
            origin: "https://api.example.test",
          },
        ],
      },
    });
    expect(result instanceof type.errors).toBe(true);
  });
});

describe("SignalCorrelationRegisterFrame snapshot requirement", () => {
  const base = {
    type: "signal.correlation.register",
    correlationId: "corr-1",
    runId: "run-1",
    anchorRunId: "dep-1",
    agentAddress: "run_dep@integration.interchange",
    generation: 1,
    kind: "approval",
  };
  const snapshot = {
    name: "charge_card",
    description: "Charge the customer's card",
    inputSchema: { type: "object" },
    arguments: { amount: 100 },
  };

  test("accepts a register frame carrying a snapshot", () => {
    const frame = { ...base, snapshot };
    expect(SignalCorrelationRegisterFrame(frame) instanceof type.errors).toBe(
      false,
    );
    expect(SidecarFrame(frame) instanceof type.errors).toBe(false);
  });

  test("rejects a register frame with no snapshot", () => {
    // The ask rail is the only producer and always carries a snapshot, so a
    // snapshot-absent frame is malformed at the receive boundary -- it fails
    // the union parse and is logged and dropped, never co-written as null.
    expect(SignalCorrelationRegisterFrame(base) instanceof type.errors).toBe(
      true,
    );
    expect(SidecarFrame(base) instanceof type.errors).toBe(true);
  });

  test("rejects a register frame whose snapshot exceeds the size cap", () => {
    // The snapshot crosses the sidecar->hub boundary as a
    // `BoundedApprovalSnapshot`, so an oversized one -- here an inputSchema
    // padded past the byte cap -- fails the frame parse and is dropped rather
    // than co-written onto an approval row. Only the pad pushes it over; every
    // other field is the valid baseline, so the cap is the sole reason for
    // rejection.
    const frame = {
      ...base,
      snapshot: {
        ...snapshot,
        inputSchema: { pad: "a".repeat(APPROVAL_SNAPSHOT_MAX_BYTES) },
      },
    };
    expect(SignalCorrelationRegisterFrame(frame) instanceof type.errors).toBe(
      true,
    );
    expect(SidecarFrame(frame) instanceof type.errors).toBe(true);
  });
});

describe("CredentialsUpdateFrame revoke", () => {
  // `revoke` is the whole point of removal-capable rotation. It must survive
  // the wire-frame validation the hub applies on send (the HubFrame union) and
  // the sidecar applies on receive (CredentialsUpdateFrame). An arktype narrow
  // that dropped it would silently defeat every revoke while every unit test
  // above the wire still passed.
  const pureRevoke = {
    type: "credentials.update",
    requestId: "req_1",
    agentAddress: "dep@integration.interchange",
    generation: 1,
    delivery: { bindings: [], materials: [] },
    revoke: ["cred_x"],
  };

  test("the HubFrame union preserves a pure-revoke frame's revoke list", () => {
    const out = HubFrame(pureRevoke);
    if (out instanceof type.errors) {
      throw new Error(`expected a valid HubFrame: ${out.summary}`);
    }
    if (out.type !== "credentials.update") {
      throw new Error(`expected a credentials.update frame, got ${out.type}`);
    }
    expect(out.revoke).toEqual(["cred_x"]);
  });

  test("CredentialsUpdateFrame accepts an empty delivery paired with revoke", () => {
    const out = CredentialsUpdateFrame(pureRevoke);
    if (out instanceof type.errors) {
      throw new Error(`expected a valid frame: ${out.summary}`);
    }
    expect(out.revoke).toEqual(["cred_x"]);
  });

  test("a frame with no revoke validates and omits the key", () => {
    const out = CredentialsUpdateFrame({
      type: "credentials.update",
      requestId: "req_1",
      agentAddress: "dep@integration.interchange",
      generation: 1,
      delivery: { bindings: [], materials: [] },
    });
    if (out instanceof type.errors) {
      throw new Error(`expected a valid frame: ${out.summary}`);
    }
    expect("revoke" in out).toBe(false);
  });

  test("a non-string revoke entry is rejected", () => {
    const bad = { ...pureRevoke, revoke: [123] };
    expect(CredentialsUpdateFrame(bad) instanceof type.errors).toBe(true);
  });
});

describe("RunGrantsFrame senderIdentities co-delivery", () => {
  const base = {
    type: "run.grants" as const,
    agentAddress: "dep@integration.interchange",
    runId: "run_1",
    stepGrants: [],
  };
  const identities = [
    {
      address: "run_sender@integration.interchange",
      publicKey: "aa".repeat(32),
    },
  ];

  test("the HubFrame union admits a run.grants frame carrying identities", () => {
    // The sidecar parses inbound frames through the HubFrame union, so the
    // co-delivered keys must reach the run.grants member and round-trip.
    const out = HubFrame({
      ...base,
      generation: 1,
      senderIdentities: identities,
    });
    if (out instanceof type.errors) {
      throw new Error(`expected a valid HubFrame: ${out.summary}`);
    }
    if (out.type !== "run.grants") {
      throw new Error(`expected a run.grants frame, got ${out.type}`);
    }
    expect(out.senderIdentities).toEqual(identities);
  });

  test("the HubFrame union requires the incarnation a run.grants names", () => {
    // The payload schema also validates grants away from the wire, where no
    // generation applies, so only the union requires it.
    expect(RunGrantsFrame(base) instanceof type.errors).toBe(false);
    expect(HubFrame(base) instanceof type.errors).toBe(true);
  });

  test("the HubFrame union rejects a malformed identity entry", () => {
    // arktype passes undeclared keys through unchanged, so a valid-input
    // round-trip alone cannot prove the field is declared on the wire path:
    // it would survive even if senderIdentities were dropped from the schema.
    // A malformed entry rejected THROUGH the union is the real guard -- were
    // the field undeclared, the bad entry would ride the union as a harmless
    // passthrough key and this parse would succeed, silently starving the
    // recipient's key cache.
    const bad = {
      ...base,
      senderIdentities: [{ address: "run_sender@integration.interchange" }],
    };
    expect(HubFrame(bad) instanceof type.errors).toBe(true);
  });

  test("a frame with no senderIdentities validates and omits the key", () => {
    const out = RunGrantsFrame(base);
    if (out instanceof type.errors) {
      throw new Error(`expected a valid frame: ${out.summary}`);
    }
    expect("senderIdentities" in out).toBe(false);
  });

  test("an identity entry missing its public key is rejected", () => {
    const bad = {
      ...base,
      senderIdentities: [{ address: "run_sender@integration.interchange" }],
    };
    expect(RunGrantsFrame(bad) instanceof type.errors).toBe(true);
  });

  test("an identity entry with a non-string public key is rejected", () => {
    const bad = {
      ...base,
      senderIdentities: [
        { address: "run_sender@integration.interchange", publicKey: 123 },
      ],
    };
    expect(RunGrantsFrame(bad) instanceof type.errors).toBe(true);
  });

  test("an identity entry missing its address is rejected", () => {
    const bad = { ...base, senderIdentities: [{ publicKey: "aa".repeat(32) }] };
    expect(RunGrantsFrame(bad) instanceof type.errors).toBe(true);
  });
});

describe("frame array-length ceilings", () => {
  const addresses = (n: number) =>
    Array.from({ length: n }, (_, i) => `addr-${String(i)}@example.test`);

  const incarnations = (n: number) =>
    addresses(n).map((address) => ({
      address,
      generation: 1,
      state: "live",
    }));

  describe("HelloFrame incarnations", () => {
    const base = {
      type: "hello",
      sidecarId: "sc-1",
      token: "tok",
      capacity: DEFAULT_SIDECAR_CAPACITY,
    };

    test("accepts a frame at the ceiling", () => {
      const frame = {
        ...base,
        capacity: {
          maxActiveDeployments: DEFAULT_SIDECAR_ACTIVE_DEPLOYMENTS,
          maxRetainedDeployments:
            MAX_SIDECAR_INCARNATIONS - DEFAULT_SIDECAR_ACTIVE_DEPLOYMENTS,
        },
        incarnations: incarnations(MAX_SIDECAR_INCARNATIONS).map(
          (entry, index) =>
            index < DEFAULT_SIDECAR_ACTIVE_DEPLOYMENTS
              ? entry
              : { ...entry, state: "stopped", retention: "kept" },
        ),
      };
      expect(HelloFrame(frame) instanceof type.errors).toBe(false);
      expect(SidecarFrame(frame) instanceof type.errors).toBe(false);
    });

    test("requires the sidecar to advertise its capacity", () => {
      const { capacity: _capacity, ...withoutCapacity } = base;
      expect(
        HelloFrame({ ...withoutCapacity, incarnations: [] }) instanceof
          type.errors,
      ).toBe(true);
    });

    test("validates inventory against the advertised capacity", () => {
      const capacity = { maxActiveDeployments: 2, maxRetainedDeployments: 0 };
      expect(
        HelloFrame({
          ...base,
          capacity,
          incarnations: incarnations(2),
        }) instanceof type.errors,
      ).toBe(false);
      expect(
        HelloFrame({
          ...base,
          capacity,
          incarnations: incarnations(3),
        }) instanceof type.errors,
      ).toBe(true);
      expect(
        HelloFrame({
          ...base,
          capacity,
          incarnations: [
            {
              address: "kept@example.test",
              generation: 1,
              state: "stopped",
              retention: "kept",
            },
          ],
        }) instanceof type.errors,
      ).toBe(true);
    });

    test("accepts active inventory above the default and rejects impossible capacities", () => {
      const count = DEFAULT_SIDECAR_ACTIVE_DEPLOYMENTS + 1;
      const capacity = {
        maxActiveDeployments: count,
        maxRetainedDeployments: 0,
      };
      expect(
        HelloFrame({
          ...base,
          capacity,
          incarnations: incarnations(count),
        }) instanceof type.errors,
      ).toBe(false);
      expect(
        HelloFrame({
          ...base,
          capacity: { ...capacity, maxActiveDeployments: 0 },
          incarnations: [],
        }) instanceof type.errors,
      ).toBe(true);
      expect(
        HelloFrame({
          ...base,
          capacity: {
            ...capacity,
            maxRetainedDeployments: MAX_SIDECAR_INCARNATIONS,
          },
          incarnations: [],
        }) instanceof type.errors,
      ).toBe(true);
      expect(
        HubFrame({
          type: "welcome",
          routed: incarnations(count).map(({ address, generation }) => ({
            address,
            generation,
          })),
        }) instanceof type.errors,
      ).toBe(false);
    });

    test("rejects a frame past the ceiling through the union", () => {
      const frame = {
        ...base,
        incarnations: incarnations(MAX_SIDECAR_INCARNATIONS + 1),
      };
      expect(HelloFrame(frame) instanceof type.errors).toBe(true);
      expect(SidecarFrame(frame) instanceof type.errors).toBe(true);
    });

    test("bounds the history tips a welcome reports like the incarnations", () => {
      const tips = {
        "refs/heads/main": "a".repeat(40),
        "refs/heads/events": null,
      };
      const welcome = (refTips: Record<string, typeof tips>) =>
        HubFrame({ type: "welcome", routed: [], refTips }) instanceof
        type.errors;
      const tipsOf = (n: number) =>
        Object.fromEntries(addresses(n).map((address) => [address, tips]));
      expect(welcome(tipsOf(MAX_SIDECAR_INCARNATIONS))).toBe(false);
      expect(welcome(tipsOf(MAX_SIDECAR_INCARNATIONS + 1))).toBe(true);
      expect(
        welcome({ ["a".repeat(MAX_DEPLOYMENT_ADDRESS_LENGTH + 1)]: tips }),
      ).toBe(true);
    });

    // A sidecar starts its pushes from these tips, and one that names no
    // object would make each push carry the whole history.
    test.each(["hub-tip", "a".repeat(39), "A".repeat(40), "a".repeat(41)])(
      "rejects a welcome whose tip %s is not a 40-hex object id",
      (tip) => {
        expect(
          HubFrame({
            type: "welcome",
            routed: [],
            refTips: { "wf@example.test": { "refs/heads/main": tip } },
          }) instanceof type.errors,
        ).toBe(true);
      },
    );

    test("enforces the active and kept limits independently", () => {
      expect(
        HelloFrame({
          ...base,
          incarnations: incarnations(DEFAULT_SIDECAR_ACTIVE_DEPLOYMENTS + 1),
        }) instanceof type.errors,
      ).toBe(true);
      expect(
        HelloFrame({
          ...base,
          incarnations: incarnations(
            DEFAULT_SIDECAR_RETAINED_DEPLOYMENTS + 1,
          ).map((entry) => ({ ...entry, state: "stopped", retention: "kept" })),
        }) instanceof type.errors,
      ).toBe(true);
      expect(
        HelloFrame({
          ...base,
          incarnations: [
            {
              address: "wf@example.test",
              generation: 1,
              state: "live",
              retention: "kept",
            },
          ],
        }) instanceof type.errors,
      ).toBe(true);
    });

    test("rejects an incarnation without a whole, non-negative generation", () => {
      for (const generation of [-1, 1.5, "1"]) {
        const frame = {
          ...base,
          incarnations: [
            { address: "wf@example.test", generation, state: "live" },
          ],
        };
        expect(HelloFrame(frame) instanceof type.errors).toBe(true);
      }
    });

    test("rejects a frame that names an address twice", () => {
      const frame = {
        ...base,
        incarnations: [
          { address: "wf@example.test", generation: 1, state: "live" },
          { address: "wf@example.test", generation: 2, state: "deploying" },
        ],
      };
      expect(HelloFrame(frame) instanceof type.errors).toBe(true);
      expect(SidecarFrame(frame) instanceof type.errors).toBe(true);
    });

    test("rejects an incarnation in an unknown state", () => {
      const frame = {
        ...base,
        incarnations: [
          { address: "wf@example.test", generation: 1, state: "paused" },
        ],
      };
      expect(HelloFrame(frame) instanceof type.errors).toBe(true);
    });

    test("carries why a stopped incarnation stopped, when it says", () => {
      const stopped = (error?: string) => ({
        ...base,
        incarnations: [
          {
            address: "wf@example.test",
            generation: 1,
            state: "stopped",
            ...(error !== undefined ? { error } : {}),
          },
        ],
      });
      expect(HelloFrame(stopped()) instanceof type.errors).toBe(false);
      expect(
        HelloFrame(stopped("The child ended itself")) instanceof type.errors,
      ).toBe(false);
      expect(HelloFrame(stopped("")) instanceof type.errors).toBe(true);
    });
  });

  describe("what a sidecar reports about a deployment", () => {
    const address = (length: number) =>
      `run_${"a".repeat(length - "run_@example.test".length)}@example.test`;
    const hello = (incarnation: Record<string, unknown>) => ({
      type: "hello",
      sidecarId: "sc-1",
      token: "tok",
      capacity: DEFAULT_SIDECAR_CAPACITY,
      incarnations: [
        { address: "wf@example.test", generation: 1, state: "stopped" },
      ].map((base) => ({ ...base, ...incarnation })),
    });
    const stopped = (fields: Record<string, unknown>) => ({
      type: "deployment.stopped",
      agentAddress: "wf@example.test",
      generation: 1,
      error: "The child ended itself",
      ...fields,
    });
    const tips = (refs: number, nameLength = 20) =>
      Object.fromEntries(
        Array.from({ length: refs }, (_, i) => [
          `refs/heads/${String(i)}`.padEnd(nameLength, "x"),
          "a".repeat(40),
        ]),
      );

    test("bounds an incarnation's address and error", () => {
      const rejects = (fields: Record<string, unknown>) =>
        SidecarFrame(hello(fields)) instanceof type.errors;
      expect(rejects({ address: address(MAX_DEPLOYMENT_ADDRESS_LENGTH) })).toBe(
        false,
      );
      expect(
        rejects({ address: address(MAX_DEPLOYMENT_ADDRESS_LENGTH + 1) }),
      ).toBe(true);
      expect(rejects({ error: "x".repeat(MAX_DEPLOYMENT_ERROR_LENGTH) })).toBe(
        false,
      );
      expect(
        rejects({ error: "x".repeat(MAX_DEPLOYMENT_ERROR_LENGTH + 1) }),
      ).toBe(true);
    });

    test("bounds a stop report's address, error and ref tips", () => {
      const rejects = (fields: Record<string, unknown>) =>
        SidecarFrame(stopped(fields)) instanceof type.errors;
      expect(rejects({ refTips: tips(MAX_REF_TIPS_FRAME) })).toBe(false);
      expect(
        rejects({ agentAddress: address(MAX_DEPLOYMENT_ADDRESS_LENGTH + 1) }),
      ).toBe(true);
      expect(
        rejects({ error: "x".repeat(MAX_DEPLOYMENT_ERROR_LENGTH + 1) }),
      ).toBe(true);
      expect(rejects({ refTips: tips(MAX_REF_TIPS_FRAME + 1) })).toBe(true);
      expect(rejects({ refTips: tips(1, MAX_REF_TIP_ENTRY_LENGTH + 1) })).toBe(
        true,
      );
      expect(
        rejects({
          refTips: {
            "refs/heads/events": "a".repeat(MAX_REF_TIP_ENTRY_LENGTH + 1),
          },
        }),
      ).toBe(true);
    });

    test.each(["agent.deploy.error", "agent.undeploy.error"])(
      "bounds an %s's error",
      (frameType) => {
        const rejects = (error: string) =>
          SidecarFrame({
            type: frameType,
            requestId: "req-1",
            agentAddress: "wf@example.test",
            generation: 1,
            error:
              frameType === "agent.deploy.error"
                ? { code: "deployment_failed", message: error }
                : error,
          }) instanceof type.errors;
        expect(rejects("x".repeat(MAX_DEPLOYMENT_ERROR_LENGTH))).toBe(false);
        expect(rejects("x".repeat(MAX_DEPLOYMENT_ERROR_LENGTH + 1))).toBe(true);
      },
    );

    test("fits a long error without splitting a surrogate pair", () => {
      expect(fitDeploymentError("")).toBe(
        "Deployment failed without an error message",
      );
      expect(fitDeploymentError("short")).toBe("short");
      const fitted = fitDeploymentError(
        "x".repeat(MAX_DEPLOYMENT_ERROR_LENGTH + 100),
      );
      expect(fitted).toHaveLength(MAX_DEPLOYMENT_ERROR_LENGTH);
      expect(fitted.endsWith("...")).toBe(true);
      const split = fitDeploymentError(
        `${"x".repeat(MAX_DEPLOYMENT_ERROR_LENGTH - 4)}\u{1F600}${"y".repeat(10)}`,
      );
      expect(split).toBe(`${"x".repeat(MAX_DEPLOYMENT_ERROR_LENGTH - 4)}...`);
    });
  });

  describe("HelloFrame cachedSenderAddresses", () => {
    const base = {
      type: "hello",
      sidecarId: "sc-1",
      token: "tok",
      capacity: DEFAULT_SIDECAR_CAPACITY,
      incarnations: incarnations(1),
    };

    test("accepts a count above the resync handler cap but within the ceiling", () => {
      // The ceiling sits far above the hub-sessions `MAX_RESYNC_SENDER_ADDRESSES`
      // handler cap (2048) so a report over that cap still parses and reaches the
      // handler's graceful "resync the first N, log the overflow" degrade rather
      // than dropping the whole hello and stalling the reconnect.
      const frame = { ...base, cachedSenderAddresses: addresses(2049) };
      expect(HelloFrame(frame) instanceof type.errors).toBe(false);
      expect(SidecarFrame(frame) instanceof type.errors).toBe(false);
    });

    test("rejects a report past the ceiling through the union", () => {
      const frame = {
        ...base,
        cachedSenderAddresses: addresses(MAX_CACHED_SENDER_ADDRESSES_FRAME + 1),
      };
      expect(HelloFrame(frame) instanceof type.errors).toBe(true);
      expect(SidecarFrame(frame) instanceof type.errors).toBe(true);
    });
  });

  describe("MailOutboundFrame recipients", () => {
    const base = {
      type: "mail.outbound",
      senderAddress: "sender@example.test",
      generation: 1,
      rawMessage: "bWFpbA==",
    };

    test("accepts a frame at the ceiling", () => {
      const frame = {
        ...base,
        recipients: addresses(MAX_MAIL_ADDRESSES_FRAME),
      };
      expect(MailOutboundFrame(frame) instanceof type.errors).toBe(false);
    });

    test("rejects recipients past the ceiling through the union", () => {
      const frame = {
        ...base,
        recipients: addresses(MAX_MAIL_ADDRESSES_FRAME + 1),
      };
      expect(MailOutboundFrame(frame) instanceof type.errors).toBe(true);
      expect(SidecarFrame(frame) instanceof type.errors).toBe(true);
    });

    test("rejects a cc list past the ceiling", () => {
      const frame = {
        ...base,
        recipients: ["recipient@example.test"],
        cc: addresses(MAX_MAIL_ADDRESSES_FRAME + 1),
      };
      expect(MailOutboundFrame(frame) instanceof type.errors).toBe(true);
    });
  });

  describe("WorkflowProbeResultFrame grants", () => {
    const projection = {
      id: "wf-probe",
      triggers: [],
      stepOrder: ["s1"],
      steps: { s1: { kind: "step", id: "s1" } },
    };
    const grantWalkSnapshot = {
      perStep: [{ stepId: "s1", grants: [], grantEffects: {} }],
      grantRequirements: [],
    };
    const base = {
      type: "workflow.probe.result",
      requestId: "req_1",
      projection,
      grantWalkSnapshot,
      wireHash: "abc123",
    };

    test("accepts a frame at the ceiling", () => {
      const frame = {
        ...base,
        grants: Array.from(
          { length: MAX_PROBE_GRANTS_FRAME },
          (_, i) => `grant-${String(i)}`,
        ),
      };
      expect(WorkflowProbeResultFrame(frame) instanceof type.errors).toBe(
        false,
      );
    });

    test("rejects grants past the ceiling through the union", () => {
      const frame = {
        ...base,
        grants: Array.from(
          { length: MAX_PROBE_GRANTS_FRAME + 1 },
          (_, i) => `grant-${String(i)}`,
        ),
      };
      expect(WorkflowProbeResultFrame(frame) instanceof type.errors).toBe(true);
      expect(SidecarFrame(frame) instanceof type.errors).toBe(true);
    });
  });

  // The bounded optional fields moved from the `"string[]"` DSL to a chained
  // `type("string").array().atMostLength(n)` value under a `"key?"` key. The
  // regression that mechanical change risks is losing optionality (the key
  // becomes required) or gaining a lower bound (an empty array is rejected).
  describe("bounded optional fields stay optional", () => {
    test("HelloFrame validates with cachedSenderAddresses omitted or empty", () => {
      const base = {
        type: "hello",
        sidecarId: "sc-1",
        token: "tok",
        capacity: DEFAULT_SIDECAR_CAPACITY,
        incarnations: [],
      };
      expect(HelloFrame(base) instanceof type.errors).toBe(false);
      expect(
        HelloFrame({ ...base, cachedSenderAddresses: [] }) instanceof
          type.errors,
      ).toBe(false);
    });

    test("MailOutboundFrame validates with empty to and cc lists", () => {
      const frame = {
        type: "mail.outbound",
        senderAddress: "sender@example.test",
        generation: 1,
        rawMessage: "bWFpbA==",
        recipients: ["recipient@example.test"],
        to: [],
        cc: [],
      };
      expect(MailOutboundFrame(frame) instanceof type.errors).toBe(false);
    });

    test("CredentialsUpdateFrame validates with an empty revoke list", () => {
      const frame = {
        type: "credentials.update",
        requestId: "req_1",
        agentAddress: "dep@example.test",
        generation: 1,
        delivery: { bindings: [], materials: [] },
        revoke: [],
      };
      expect(CredentialsUpdateFrame(frame) instanceof type.errors).toBe(false);
    });
  });

  describe("CredentialsUpdateFrame revoke", () => {
    const base = {
      type: "credentials.update",
      requestId: "req_1",
      agentAddress: "dep@example.test",
      generation: 1,
      delivery: { bindings: [], materials: [] },
    };

    test("accepts a revoke list at the ceiling", () => {
      const frame = {
        ...base,
        revoke: Array.from(
          { length: MAX_CREDENTIAL_REVOCATIONS_FRAME },
          (_, i) => `cred-${String(i)}`,
        ),
      };
      expect(CredentialsUpdateFrame(frame) instanceof type.errors).toBe(false);
    });

    test("rejects a revoke list past the ceiling through the union", () => {
      const frame = {
        ...base,
        revoke: Array.from(
          { length: MAX_CREDENTIAL_REVOCATIONS_FRAME + 1 },
          (_, i) => `cred-${String(i)}`,
        ),
      };
      expect(CredentialsUpdateFrame(frame) instanceof type.errors).toBe(true);
      expect(HubFrame(frame) instanceof type.errors).toBe(true);
    });
  });
});

describe("frame payload byte limits", () => {
  test("the sidecar frame ceiling stays above the mail body cap", () => {
    // maxPayloadLength must clear the largest legit received frame -- a
    // mail.outbound whose rawMessage sits at the body cap, plus framing
    // overhead -- or Bun would close the sidecar's control socket on a
    // legitimate max-size mail. This pins that ordering, which the whole
    // payload-limit design depends on.
    expect(MAX_SIDECAR_FRAME_BYTES).toBeGreaterThan(
      MAX_MAIL_OUTBOUND_BODY_BYTES,
    );
  });
});

describe("DeploymentStoppedFrame", () => {
  const frame = {
    type: "deployment.stopped" as const,
    agentAddress: "wf@example.test",
    generation: 1,
    error: "Its workflow child ended itself",
    refTips: { "refs/heads/main": "c".repeat(40), "refs/heads/events": null },
  };

  test("the SidecarFrame union admits a stop report with its history tips", () => {
    const out = SidecarFrame(frame);
    if (out instanceof type.errors) {
      throw new Error(`expected a valid SidecarFrame: ${out.summary}`);
    }
    expect(out).toEqual(frame);
  });

  test("admits a report whose tips could not be read", () => {
    const { refTips: _refTips, ...withoutTips } = frame;
    expect(SidecarFrame(withoutTips) instanceof type.errors).toBe(false);
  });

  test("refuses a report without why", () => {
    expect(SidecarFrame({ ...frame, error: "" }) instanceof type.errors).toBe(
      true,
    );
  });
});

describe("deployments in standby", () => {
  test("a hello marks only a live incarnation in standby", () => {
    const hello = (state: string) => ({
      type: "hello",
      sidecarId: "sc-1",
      token: "token",
      capacity: { maxActiveDeployments: 1, maxRetainedDeployments: 0 },
      incarnations: [
        { address: "wf@example.test", generation: 1, state, inStandby: true },
      ],
    });
    expect(SidecarFrame(hello("live")) instanceof type.errors).toBe(false);
    expect(SidecarFrame(hello("stopped")) instanceof type.errors).toBe(true);
  });

  test("a control answer's error fits the bound on sidecar text", () => {
    const ack = (error: string) => ({
      type: "workflow.control.ack",
      requestId: "control-1",
      error,
    });
    expect(
      SidecarFrame(ack("x".repeat(MAX_DEPLOYMENT_ERROR_LENGTH))) instanceof
        type.errors,
    ).toBe(false);
    expect(
      SidecarFrame(ack("x".repeat(MAX_DEPLOYMENT_ERROR_LENGTH + 1))) instanceof
        type.errors,
    ).toBe(true);
  });

  test("a standby request's answer names its earliest timer as an ISO time", () => {
    const ack = (wakeAt: string) => ({
      type: "workflow.control.ack",
      requestId: "control-1",
      wakeAt,
    });
    expect(
      SidecarFrame(ack("2026-10-02T00:00:00.000Z")) instanceof type.errors,
    ).toBe(false);
    expect(SidecarFrame(ack("tomorrow")) instanceof type.errors).toBe(true);
    // ISO 8601, but not a time the Hub's `Date` can read.
    expect(SidecarFrame(ack("2026-W05")) instanceof type.errors).toBe(true);
  });

  test("the SidecarFrame union admits a wake report with why", () => {
    const frame = {
      type: "deployment.woken" as const,
      agentAddress: "wf@example.test",
      generation: 1,
      reason: "Woken by mail",
    };
    expect(SidecarFrame(frame)).toEqual(frame);
    expect(SidecarFrame({ ...frame, reason: "" }) instanceof type.errors).toBe(
      true,
    );
  });

  test("a workflow control command requires minQuietMs on standby-if-idle and idle-check and rejects it on every other action", () => {
    const control = (action: string, minQuietMs?: number) => ({
      type: "workflow.control",
      requestId: "control-1",
      agentAddress: "wf@example.test",
      generation: 1,
      runId: "run_1",
      action,
      reason: "test",
      ...(minQuietMs !== undefined ? { minQuietMs } : {}),
    });
    expect(
      HubFrame(control("standby-if-idle", 1_000)) instanceof type.errors,
    ).toBe(false);
    expect(HubFrame(control("standby-if-idle")) instanceof type.errors).toBe(
      true,
    );
    expect(HubFrame(control("standby-if-idle", 0)) instanceof type.errors).toBe(
      true,
    );
    expect(
      HubFrame(control("standby-if-idle", 1.5)) instanceof type.errors,
    ).toBe(true);
    expect(HubFrame(control("idle-check", 1_000)) instanceof type.errors).toBe(
      false,
    );
    expect(HubFrame(control("idle-check")) instanceof type.errors).toBe(true);
    expect(HubFrame(control("standby")) instanceof type.errors).toBe(false);
    for (const action of ["standby", "cancel", "stop", "retain", "wake"])
      expect(HubFrame(control(action, 1_000)) instanceof type.errors).toBe(
        true,
      );
  });

  test("a workflow control ack carries quietForMs only with an error", () => {
    expect(
      SidecarFrame({
        type: "workflow.control.ack",
        requestId: "control-1",
        error: "not idle long enough",
        quietForMs: 500,
      }) instanceof type.errors,
    ).toBe(false);
    expect(
      SidecarFrame({
        type: "workflow.control.ack",
        requestId: "control-1",
        quietForMs: 500,
      }) instanceof type.errors,
    ).toBe(true);
    expect(
      SidecarFrame({
        type: "workflow.control.ack",
        requestId: "control-1",
        error: "not idle long enough",
        quietForMs: -1,
      }) instanceof type.errors,
    ).toBe(true);
    expect(
      SidecarFrame({
        type: "workflow.control.ack",
        requestId: "control-1",
        error: "not idle long enough",
        quietForMs: 1.5,
      }) instanceof type.errors,
    ).toBe(true);
  });
});

describe("SenderKeyEvictFrame", () => {
  const frame = {
    type: "sender.key.evict",
    address: "usr_deleted@tenant.test",
  };

  test("the HubFrame union admits an evict frame and round-trips it", () => {
    // The sidecar parses inbound frames through the HubFrame union, so the
    // evict must reach its member and keep its address.
    const out = HubFrame(frame);
    if (out instanceof type.errors) {
      throw new Error(`expected a valid HubFrame: ${out.summary}`);
    }
    if (out.type !== "sender.key.evict") {
      throw new Error(`expected a sender.key.evict frame, got ${out.type}`);
    }
    expect(out.address).toBe("usr_deleted@tenant.test");
  });

  test("carries no publicKey (it is not a refresh)", () => {
    // The evict frame is deliberately keyless; a stray publicKey is an
    // undeclared key arktype passes through, so assert the parsed frame's shape
    // holds only the address.
    const out = SenderKeyEvictFrame(frame);
    if (out instanceof type.errors) {
      throw new Error(`expected a valid frame: ${out.summary}`);
    }
    expect("publicKey" in out).toBe(false);
  });

  test("rejects a frame with no address", () => {
    const out = SenderKeyEvictFrame({ type: "sender.key.evict" });
    expect(out instanceof type.errors).toBe(true);
  });
});

// `FrozenApprovalBundle` is asserted against a persisted jsonb column
// (`parseWorkflowRunLaunchSpecRow`, packages/db/src/parse-row.ts), so a row
// written by an older build must keep parsing. `approvedGrants` widened from
// `string[]` to `ApprovalItem[]`; nothing else in the suite holds a row from
// before that widening, so this block is the only place the compatibility
// claim is checked.
describe("FrozenApprovalBundle approvedGrants", () => {
  const bundle = {
    source: {
      kind: "registry",
      registry: "npm",
      package: { packageName: "p", version: "1.0.0" },
    },
    entry: "./src/workflow.ts",
    projection: {
      id: "w",
      stepOrder: ["a"],
      steps: { a: { kind: "step", id: "a" } },
      triggers: [],
    },
    closure: { schemaVersion: "1", topLevel: [], entries: [] },
    approvedWireHash: "deadbeef",
  };

  test("a row written before the requirement kind existed still parses", () => {
    const parsed = FrozenApprovalBundle({
      ...bundle,
      approvedGrants: ["tool:x", "inference.source:anthropic:m"],
    });
    if (parsed instanceof type.errors) {
      throw new Error(`legacy row rejected: ${parsed.summary}`);
    }
    expect(parsed.approvedGrants).toEqual([
      "tool:x",
      "inference.source:anthropic:m",
    ]);
  });

  test("a row mixing grant strings and requirement records parses", () => {
    const requirement = {
      resource: "tool:*",
      action: "invoke",
      source: "creator",
    } as const;
    const parsed = FrozenApprovalBundle({
      ...bundle,
      approvedGrants: ["tool:x", requirement],
    });
    if (parsed instanceof type.errors) {
      throw new Error(`mixed row rejected: ${parsed.summary}`);
    }
    expect(parsed.approvedGrants).toEqual(["tool:x", requirement]);
  });

  test("an entry that is neither a grant string nor a requirement is refused", () => {
    const parsed = FrozenApprovalBundle({
      ...bundle,
      approvedGrants: [{ resource: "tool:*" }],
    });
    expect(parsed instanceof type.errors).toBe(true);
  });
});
