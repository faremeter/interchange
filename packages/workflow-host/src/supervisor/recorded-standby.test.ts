import { expect, test } from "bun:test";

import { TEST_DEFINITION } from "@intx/workflow-host/testing";

import {
  standbyHistoryMatches,
  type RecordedStandby,
} from "./recorded-standby";

const record: RecordedStandby = {
  parked: [],
  tip: "at-stop",
  definition: TEST_DEFINITION,
  deferMail: true,
};

function root(runs: string, mailbox: string) {
  return [
    { name: "mailbox", type: "tree" as const, oid: mailbox },
    { name: "runs", type: "tree" as const, oid: runs },
  ];
}

test("a new tip with the same tree keeps a standby that defers mail", async () => {
  expect(
    await standbyHistoryMatches(record, "now", async () =>
      root("parked", "same"),
    ),
  ).toBe(true);
});

test("an unchanged tree needs no mailbox to keep a standby that defers mail", async () => {
  expect(
    await standbyHistoryMatches(record, "now", async () => [
      { name: "runs", type: "tree", oid: "parked" },
    ]),
  ).toBe(true);
});

test("a delivery cannot hide a cancellation from standby recovery", async () => {
  const before = root("parked", "original");
  const after = root("cancelled", "with-mail");
  expect(
    await standbyHistoryMatches(record, "now", async (tip) =>
      tip === "at-stop" ? before : after,
    ),
  ).toBe(false);
});

test("a missing old commit cannot prove that only the mailbox changed", async () => {
  expect(
    await standbyHistoryMatches(record, "now", async (tip) =>
      tip === "at-stop" ? null : root("parked", "with-mail"),
    ),
  ).toBe(false);
});
