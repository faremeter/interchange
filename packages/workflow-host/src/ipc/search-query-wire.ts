import type { SearchQuery } from "@intx/types/mail-transport";
import type { AssertEqual } from "@intx/types/type-equality";

type SearchDateField =
  | "before"
  | "after"
  | "on"
  | "sentBefore"
  | "sentAfter"
  | "sentOn";

type SearchSubqueryField = "and" | "or" | "not";

/**
 * A `SearchQuery` as a `mailbox.call` frame carries it: the date fields are
 * ISO strings, and each subquery is a `WireSearchQuery`.
 */
export type WireSearchQuery = {
  [K in keyof SearchQuery]: K extends SearchDateField
    ? string
    : K extends "and" | "or"
      ? WireSearchQuery[]
      : K extends "not"
        ? WireSearchQuery
        : SearchQuery[K];
};

type SearchQueryFields = Omit<
  SearchQuery,
  SearchDateField | SearchSubqueryField
>;

// The converters copy these fields unchanged, and JSON turns a `Date` into a
// string. A new `Date` field fails the build here until it joins
// `SearchDateField`.
const _copiedFieldsHoldNoDate: AssertEqual<
  Extract<SearchQueryFields[keyof SearchQueryFields], Date>,
  never
> = true;

/**
 * Search dates are `Date` on the transport and strings on the frame. Convert
 * the tree here. `toISOString` throws on an invalid date, so a bad one fails
 * the call instead of becoming JSON `null` and crashing the control channel.
 */
export function searchQueryToWire(query: SearchQuery): WireSearchQuery {
  const {
    before,
    after,
    on,
    sentBefore,
    sentAfter,
    sentOn,
    and,
    or,
    not,
    ...fields
  } = query;
  const wire: WireSearchQuery = { ...fields };
  if (before !== undefined) wire.before = before.toISOString();
  if (after !== undefined) wire.after = after.toISOString();
  if (on !== undefined) wire.on = on.toISOString();
  if (sentBefore !== undefined) wire.sentBefore = sentBefore.toISOString();
  if (sentAfter !== undefined) wire.sentAfter = sentAfter.toISOString();
  if (sentOn !== undefined) wire.sentOn = sentOn.toISOString();
  if (and !== undefined) wire.and = and.map(searchQueryToWire);
  if (or !== undefined) wire.or = or.map(searchQueryToWire);
  if (not !== undefined) wire.not = searchQueryToWire(not);
  return wire;
}

/**
 * Search dates arrive as strings. A bad one is a failed call, reported by the
 * handler, rather than a schema rejection of the control frame.
 */
export function reviveSearchDates(query: WireSearchQuery): SearchQuery {
  const {
    before,
    after,
    on,
    sentBefore,
    sentAfter,
    sentOn,
    and,
    or,
    not,
    ...fields
  } = query;
  const revived: SearchQuery = { ...fields };
  if (before !== undefined) revived.before = reviveSearchDate(before);
  if (after !== undefined) revived.after = reviveSearchDate(after);
  if (on !== undefined) revived.on = reviveSearchDate(on);
  if (sentBefore !== undefined) {
    revived.sentBefore = reviveSearchDate(sentBefore);
  }
  if (sentAfter !== undefined) revived.sentAfter = reviveSearchDate(sentAfter);
  if (sentOn !== undefined) revived.sentOn = reviveSearchDate(sentOn);
  if (and !== undefined) revived.and = and.map(reviveSearchDates);
  if (or !== undefined) revived.or = or.map(reviveSearchDates);
  if (not !== undefined) revived.not = reviveSearchDates(not);
  return revived;
}

function reviveSearchDate(value: string): Date {
  const date = new Date(value);
  if (Number.isNaN(date.getTime())) {
    throw new Error(`Invalid search date ${JSON.stringify(value)}`);
  }
  return date;
}
