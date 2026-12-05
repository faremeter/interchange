import { describe, expect, test } from "bun:test";
import { type } from "arktype";

import type { SearchQuery } from "@intx/types/mail-transport";

import { parseControlPayload } from "./control-payloads";
import { reviveSearchDates, searchQueryToWire } from "./search-query-wire";

const date = new Date("2030-01-02T03:04:05.000Z");
const iso = date.toISOString();

const everyField: SearchQuery = {
  from: "alice",
  to: "bob",
  cc: "carol",
  bcc: "dave",
  header: { field: "X-Tag", contains: "blue" },
  before: date,
  after: date,
  on: date,
  sentBefore: date,
  sentAfter: date,
  sentOn: date,
  hasFlags: ["\\Seen"],
  missingFlags: ["\\Deleted"],
  body: "hello",
  text: "world",
  largerThan: 10,
  smallerThan: 20,
  and: [{ on: date }],
  or: [{ from: "erin" }],
  not: { sentOn: date },
};

describe("search query wire form", () => {
  test("converts the date fields and copies every other field", () => {
    const wire = searchQueryToWire(everyField);
    expect(wire).toEqual({
      from: "alice",
      to: "bob",
      cc: "carol",
      bcc: "dave",
      header: { field: "X-Tag", contains: "blue" },
      before: iso,
      after: iso,
      on: iso,
      sentBefore: iso,
      sentAfter: iso,
      sentOn: iso,
      hasFlags: ["\\Seen"],
      missingFlags: ["\\Deleted"],
      body: "hello",
      text: "world",
      largerThan: 10,
      smallerThan: 20,
      and: [{ on: iso }],
      or: [{ from: "erin" }],
      not: { sentOn: iso },
    });
    const validated = parseControlPayload({
      type: "mailbox.call.request",
      data: {
        requestId: "rid-1",
        runId: "run-1",
        op: "search",
        mailbox: "INBOX",
        query: wire,
      },
    });
    expect(validated instanceof type.errors).toBe(false);
    expect(reviveSearchDates(wire)).toEqual(everyField);
  });

  test("passes a field the converters do not name through both ways", () => {
    // `newField` stands in for a field that a later SearchQuery adds.
    const query: SearchQuery = Object.assign(
      { from: "alice", on: date },
      { newField: 7 },
    );
    const wire = searchQueryToWire(query);
    expect(wire).toEqual(
      Object.assign({ from: "alice", on: iso }, { newField: 7 }),
    );
    expect(reviveSearchDates(wire)).toEqual(query);
  });

  test("drops a key the schema does not declare at the control channel", () => {
    const validated = parseControlPayload({
      type: "mailbox.call.request",
      data: {
        requestId: "rid-1",
        runId: "run-1",
        op: "search",
        mailbox: "INBOX",
        query: Object.assign(
          {
            from: "alice",
            header: Object.assign(
              { field: "X-Tag", contains: "blue" },
              { extra: 1 },
            ),
            not: Object.assign({ on: iso }, { extra: 2 }),
          },
          { newField: 7 },
        ),
      },
    });
    expect(validated).toEqual({
      type: "mailbox.call.request",
      data: {
        requestId: "rid-1",
        runId: "run-1",
        op: "search",
        mailbox: "INBOX",
        query: {
          from: "alice",
          header: { field: "X-Tag", contains: "blue" },
          not: { on: iso },
        },
      },
    });
  });

  test("refuses an invalid date in either direction", () => {
    expect(() => searchQueryToWire({ on: new Date(Number.NaN) })).toThrow();
    expect(() => reviveSearchDates({ on: "not-a-date" })).toThrow(
      'Invalid search date "not-a-date"',
    );
  });
});
