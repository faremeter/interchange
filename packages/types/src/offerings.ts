import { type } from "arktype";

import "./doc-meta";

// The field keeps its older name for API compatibility.
const offeringAgentIdDescription =
  "Id of the workflow definition the offering publishes. The definition must belong to the same tenant.";

export const CreateOffering = type({
  agentId: type("string").configure({ doc: offeringAgentIdDescription }),
  name: "string",
  "description?": "string",
  "pricing?": {
    "base?": {
      amount: "string",
      currency: "string",
    },
    "methods?": "string[]",
    "negotiable?": "boolean",
    "bounds?": {
      "min?": "string",
      "max?": "string",
    },
  },
  "schema?": "Record<string, unknown>",
});

export const UpdateOffering = type({
  "name?": "string",
  "description?": "string",
  "pricing?": {
    "base?": {
      amount: "string",
      currency: "string",
    },
    "methods?": "string[]",
    "negotiable?": "boolean",
    "bounds?": {
      "min?": "string",
      "max?": "string",
    },
  },
  "schema?": "Record<string, unknown>",
});

export const OfferingSearch = type({
  "name?": "string",
  "minPrice?": "string",
  "maxPrice?": "string",
  "paymentMethod?": "string",
});

export const OfferingDetail = type({
  id: "string",
  agentId: type("string").describe(offeringAgentIdDescription),
  agentName: type("string").describe(
    "Name of the workflow definition that `agentId` names.",
  ),
  tenantId: "string",
  name: "string",
  "description?": "string | null",
  "pricing?": {
    "base?": {
      amount: "string",
      currency: "string",
    },
    "methods?": "string[]",
    "negotiable?": "boolean",
    "bounds?": {
      "min?": "string",
      "max?": "string",
    },
  },
  "schema?": "Record<string, unknown> | null",
});
