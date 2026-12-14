// @intx/types/testing -- helpers for tests.
//
// Nothing here belongs in production. `waitUntil` exists so a test can wait
// for a condition without choosing an interval to wait for it in: a
// production caller that needs to know when something happened should be
// given the event, not a loop that re-reads until it sees it.
// `emptyCycleRecord` exists so a test can commit without a real inference
// cycle: every production commit records the facts of the cycle that made it.
export { emptyCycleRecord } from "./cycle-record";
export { waitUntil } from "./wait-until";
