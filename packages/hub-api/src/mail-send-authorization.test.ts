import { describe, test, expect } from "bun:test";

import {
  CREDENTIAL_USE_CONDITIONS_CHECK,
  HUB_CONDITION_REGISTRY,
  RUN_CHILD_CONDITIONS_CHECK,
  validateGrantConditions,
} from "@intx/authz";

import { MAIL_SEND_CONDITIONS_CHECK } from "./mail-send-authorization";

const WINDOW = {
  time_window: { after: "09:00", before: "17:00", timezone: "UTC" },
};
const TOOL = { tool: "tool:pkg" };

function problems(
  resource: string,
  action: string,
  conditions: Record<string, unknown> | null,
  onRunPrincipal: boolean,
) {
  return validateGrantConditions(
    { resource, action, conditions, onRunPrincipal },
    HUB_CONDITION_REGISTRY,
    [
      MAIL_SEND_CONDITIONS_CHECK,
      RUN_CHILD_CONDITIONS_CHECK,
      CREDENTIAL_USE_CONDITIONS_CHECK,
    ],
  );
}

// The mail send check has no consumer, so a `tool` condition never holds
// there, and a deny that carries one would refuse nothing.
describe("a mail.send grant on any holder", () => {
  test("refuses a tool condition", () => {
    expect(problems("mail.send:domain:evil.com", "send", TOOL, false)).toEqual([
      'a mail send cannot evaluate this grant: Unknown condition: "tool"',
    ]);
    expect(problems("mail.send:*", "*", TOOL, false)).toEqual([
      'a mail send cannot evaluate this grant: Unknown condition: "tool"',
    ]);
  });

  test("accepts a time window", () => {
    expect(
      problems("mail.send:domain:evil.com", "send", WINDOW, false),
    ).toEqual([]);
  });
});
