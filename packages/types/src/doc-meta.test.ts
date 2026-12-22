import { describe, expect, test } from "bun:test";
import { type } from "arktype";

import { ApproveAction } from "./approvals";
import { Capability } from "./capabilities";
import { CreateModelProvider, CreatePricingRow } from "./catalog";
import { UpdateCredential } from "./credentials";
import { CreateGrant, EvaluateRequest } from "./grants";
import { CreateOAuthClient } from "./oauth-clients";
import { UpdatePrincipal } from "./principals";
import { CreateProvider } from "./providers";
import { SignedSendMessage } from "./sessions";
import { RegisterSidecarRequest } from "./sidecar-registration";
import { StepStateSnapshot } from "./step-state-snapshot";
import { CreateWallet } from "./wallets";
import { RecoverWorkflowCapacityRequest } from "./workflow-lifecycle";
import { DeployWorkflowRequest, ProbeWorkflowRequest } from "./workflows";

const deployBody = {
  source: { kind: "registry", registry: "npm" },
  entry: "index.ts",
  sourceOfferingIds: ["offering"],
  defaultSourceOfferingId: "offering",
};

function errorSummary(result: unknown): string {
  if (!(result instanceof type.errors)) {
    throw new Error("expected a validation error");
  }
  return result.summary;
}

describe("doc meta", () => {
  test("is emitted into the JSON schema", () => {
    const schema = JSON.stringify(ApproveAction.toJsonSchema());
    expect(schema).toContain('"doc":"`once` allows only the suspended call.');
  });

  test("ApproveAction.scope errors name the allowed values", () => {
    const summary = errorSummary(ApproveAction({ scope: "x" }));
    expect(summary).toContain('"always" or "once"');
    expect(summary).not.toContain("allows only the suspended call");
  });

  test("RecoverWorkflowCapacityRequest.generation errors name the constraint", () => {
    const summary = errorSummary(
      RecoverWorkflowCapacityRequest({ generation: -1 }),
    );
    expect(summary).toContain("non-negative");
    expect(summary).not.toContain("allocation.generation");
  });

  // Each case names the constraint text the error must contain and a phrase
  // of the field's doc text that it must not.
  const requestFieldCases: {
    name: string;
    result: unknown;
    constraint: string;
    doc: string;
  }[] = [
    {
      name: "CreateOAuthClient.redirectUris",
      result: CreateOAuthClient({
        providerId: "p",
        name: "n",
        clientId: "c",
        clientSecret: "s",
        redirectUris: "https://example.com",
      }),
      constraint: "redirectUris must be an array",
      doc: "Allowed OAuth redirect URIs",
    },
    {
      name: "CreateProvider.plugin",
      result: CreateProvider({ name: "n", plugin: 1 }),
      constraint: "plugin must be a string",
      doc: "credential provider",
    },
    {
      name: "CreateGrant.effect",
      result: CreateGrant({
        principalId: "p",
        resource: "r",
        action: "a",
        effect: "x",
        origin: "system",
      }),
      constraint: '"allow", "ask" or "deny"',
      doc: "Outcome when this grant",
    },
    {
      name: "EvaluateRequest.consumer",
      result: EvaluateRequest({ resource: "r", action: "a", consumer: "" }),
      constraint: "consumer must be non-empty",
      doc: "The workflow consumer",
    },
    {
      name: "UpdatePrincipal.status",
      result: UpdatePrincipal({ status: "invited" }),
      constraint: '"active", "deactivated" or "suspended"',
      doc: "New account state",
    },
    {
      name: "CreateWallet.backendType",
      result: CreateWallet({ name: "n", backendType: "x", currency: "USD" }),
      constraint: '"credits", "crypto" or "fiat"',
      doc: "Settlement backend",
    },
    {
      name: "UpdateCredential.status",
      result: UpdateCredential({ status: "x" }),
      constraint: '"active", "error", "expired" or "revoked"',
      doc: "Usability state",
    },
    {
      name: "CreateModelProvider.plugin",
      result: CreateModelProvider({ name: "n", plugin: "A:b", baseURL: "u" }),
      constraint: "plugin must be matched by",
      doc: "The inference adapter",
    },
    {
      name: "CreatePricingRow.currency",
      result: CreatePricingRow({ currency: 1 }),
      constraint: "currency must be a string",
      doc: "Fiat currency code",
    },
    {
      name: "Capability",
      result: Capability("x"),
      constraint: '"long-context"',
      doc: "A capability a provider advertises",
    },
    {
      name: "SignedSendMessage.rawMessage",
      result: SignedSendMessage({ rawMessage: "" }),
      constraint: "rawMessage must be non-empty",
      doc: "RFC 2822",
    },
    {
      name: "StepStateSnapshot.version",
      result: StepStateSnapshot({
        version: 2,
        turns: [],
        tokenUsage: {
          input: 0,
          output: 0,
          cacheRead: 0,
          cacheWrite: 0,
          thinking: 0,
        },
        connectorState: null,
      }),
      constraint: "version must be 1",
      doc: "Snapshot format version",
    },
    {
      name: "DeployWorkflowRequest.placementHint",
      result: DeployWorkflowRequest({
        ...deployBody,
        placementHint: "x".repeat(257),
      }),
      constraint: "placementHint must be at most length 256",
      doc: "Where the deployer",
    },
    {
      name: "RegisterSidecarRequest.custodian",
      result: RegisterSidecarRequest({ custodian: "x" }),
      constraint: '"principal" or "tenant"',
      doc: "Who controls the machine",
    },
    {
      name: "RegisterSidecarRequest.labels",
      result: RegisterSidecarRequest({
        custodian: "tenant",
        labels: Array.from({ length: 17 }, (_, i) => `l${String(i)}`),
      }),
      constraint: "labels must be at most length 16",
      doc: "Labels a placement hint",
    },
    {
      name: "DeployWorkflowRequest.definitionVersionId",
      result: DeployWorkflowRequest({
        ...deployBody,
        definitionVersionId: "",
      }),
      constraint: "definitionVersionId must be non-empty",
      doc: "A definition version a probe",
    },
    {
      name: "ProbeWorkflowRequest.placementHint",
      result: ProbeWorkflowRequest({
        source: deployBody.source,
        entry: deployBody.entry,
        placementHint: "",
      }),
      constraint: "placementHint must be non-empty",
      doc: "Where the probe should run",
    },
  ];

  for (const { name, result, constraint, doc } of requestFieldCases) {
    test(`${name} errors name the constraint`, () => {
      const summary = errorSummary(result);
      expect(summary).toContain(constraint);
      expect(summary).not.toContain(doc);
    });
  }
});
