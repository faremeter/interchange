import { describe, expect, test } from "bun:test";

import {
  eventFileName,
  MAILBOX_EML_FILENAME_RE,
  mailboxEmlFileName,
  parseEventSeq,
  requireEventSeq,
  workflowRunGrantsPath,
} from "./workflow-run-layout";

describe("parseEventSeq", () => {
  test("accepts canonical <seq>.json names", () => {
    expect(parseEventSeq("0.json")).toBe(0);
    expect(parseEventSeq("1.json")).toBe(1);
    expect(parseEventSeq("42.json")).toBe(42);
    expect(parseEventSeq("1000000.json")).toBe(1_000_000);
  });

  test("rejects leading zeros, wrong case, whitespace, and near-misses", () => {
    // Every reader of the event log narrows filenames through this one
    // function; these are the boundaries a naive `\d+` rewrite would
    // silently break, so they are pinned by example.
    for (const bad of [
      "00.json",
      "01.json",
      "1.JSON",
      " 1.json",
      "1.json\n",
      "-1.json",
      "+1.json",
      "1.5.json",
      "1e3.json",
      "0x1.json",
      "1..json",
      "1.json.bak",
      "events.jsonl",
      "1",
      ".json",
      "",
    ]) {
      expect(parseEventSeq(bad)).toBeNull();
    }
  });
});

describe("requireEventSeq", () => {
  test("returns the seq of a canonical name", () => {
    expect(requireEventSeq("7.json", "runs/r/events/7.json")).toBe(7);
  });

  test("throws with the path when the name is not an event file name", () => {
    expect(() =>
      requireEventSeq("notes.txt", "runs/r/events/notes.txt"),
    ).toThrow("event_filename_invalid: runs/r/events/notes.txt");
  });
});

describe("eventFileName", () => {
  test("builds the <seq>.json name that parseEventSeq reads back", () => {
    expect(eventFileName(0)).toBe("0.json");
    expect(eventFileName(42)).toBe("42.json");
    for (const seq of [0, 1, 42, 1_000_000]) {
      expect(parseEventSeq(eventFileName(seq))).toBe(seq);
    }
  });
});

describe("mailboxEmlFileName", () => {
  test("builds the <uid>.eml name that the push validator accepts", () => {
    expect(mailboxEmlFileName(1)).toBe("1.eml");
    expect(mailboxEmlFileName(305)).toBe("305.eml");
    expect(MAILBOX_EML_FILENAME_RE.test(mailboxEmlFileName(305))).toBe(true);
  });
});

describe("workflowRunGrantsPath", () => {
  test("names the grants file of one run", () => {
    expect(workflowRunGrantsPath("run-a")).toBe("runs/run-a/grants.json");
  });
});
