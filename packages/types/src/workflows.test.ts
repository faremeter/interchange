import { describe, expect, test } from "bun:test";
import { type } from "arktype";

import { DeployWorkflowRequest } from "./workflows";

const deploy = (placementHint: string) =>
  DeployWorkflowRequest({
    source: { kind: "registry", registry: "npm" },
    entry: "index.ts",
    sourceOfferingIds: ["offering"],
    defaultSourceOfferingId: "offering",
    placementHint,
  });

describe("DeployWorkflowRequest placementHint", () => {
  test.each(["registered", "registered:gpu", "spot", "registered-ish"])(
    "accepts %s",
    (hint) => {
      expect(deploy(hint)).not.toBeInstanceOf(type.errors);
    },
  );

  test.each(["registered:", "registered:GPU", "registered:a b"])(
    "refuses %s, which no registered sidecar can carry",
    (hint) => {
      const result = deploy(hint);
      expect(result).toBeInstanceOf(type.errors);
      expect(String(result)).toContain(
        "'registered:' followed by a sidecar label",
      );
    },
  );
});
