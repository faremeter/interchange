import { describe, expect, test } from "bun:test";

import {
  createMailLedger,
  MailLedgerError,
  type LedgerMail,
  type OwedMail,
} from "./mail-ledger";

function mail(n: number): LedgerMail {
  return {
    messageId: `<m${String(n)}@x>`,
    identity: `id-${String(n)}`,
    runId: "run",
  };
}

function nextOwed(ledger: ReturnType<typeof createMailLedger>): OwedMail {
  const owed = ledger.nextOwed();
  if (owed === undefined) throw new Error("no owed mail");
  return owed;
}

describe("mail ledger", () => {
  test("a consumed mail leaves no record", () => {
    const ledger = createMailLedger();
    const owner = {};
    ledger.dequeued(mail(1), owner);
    expect(ledger.holdsUntaken(owner)).toBe(true);
    ledger.dispatchConsumed(owner);
    expect(ledger.stageOf("id-1")).toBeUndefined();
    expect(ledger.holdsUntaken(owner)).toBe(false);
  });

  test("mail that failed before it was sent is owed back in order, and keeps its failures", () => {
    const ledger = createMailLedger();
    const owner = {};
    ledger.dequeued(mail(1), owner);
    expect(ledger.dispatchFailed(owner, true)?.kind).toBe("owed");
    ledger.dequeued(mail(2), owner);
    ledger.gaveWay(owner);
    const first = nextOwed(ledger);
    expect(first).toMatchObject({ mail: mail(1), failures: 1, counts: true });
    expect(ledger.hasFailedMail()).toBe(true);

    ledger.putBack(first.mail.identity);
    const second = nextOwed(ledger);
    expect(second).toMatchObject({ mail: mail(2), failures: 0, counts: false });
    ledger.putBack(second.mail.identity);
    expect(ledger.hasOwed()).toBe(false);

    ledger.dequeued(mail(1), owner);
    ledger.dispatchFailed(owner, true);
    expect(ledger.nextOwed()?.failures).toBe(2);
  });

  test("a wait that ran out does not count against the mail", () => {
    const ledger = createMailLedger();
    const owner = {};
    ledger.dequeued(mail(1), owner);
    ledger.dispatchFailed(owner, false);
    expect(ledger.nextOwed()).toMatchObject({
      mail: mail(1),
      failures: 0,
      counts: false,
    });
  });

  test("the child's answer settles the dispatch that sent the mail", () => {
    const ledger = createMailLedger();
    const owner = {};
    const answers: boolean[] = [];
    ledger.dequeued(mail(1), owner);
    ledger.sent(owner, "r1", (committed) => answers.push(committed));
    const outcome = ledger.answered("r1", true);
    expect(outcome?.kind).toBe("dispatch");
    if (outcome?.kind === "dispatch") outcome.answer?.(true);
    expect(answers).toEqual([true]);
    expect(ledger.holdsUntaken(owner)).toBe(false);
    expect(ledger.answered("r1", true)).toBeNull();
  });

  test("a declined input leaves the mail untaken", () => {
    const ledger = createMailLedger();
    const owner = {};
    ledger.dequeued(mail(1), owner);
    ledger.sent(owner, "r1", null);
    ledger.answered("r1", false);
    expect(ledger.holdsUntaken(owner)).toBe(true);
    expect(ledger.dispatchFailed(owner, true)?.kind).toBe("owed");
  });

  test("mail sent before its dispatch failed waits for the child's answer", () => {
    const ledger = createMailLedger();
    const owner = {};
    ledger.dequeued(mail(1), owner);
    ledger.sent(owner, "r1", null);
    expect(ledger.dispatchFailed(owner, true)?.kind).toBe("unanswered");
    expect(ledger.hasFailedMail()).toBe(true);
    expect(ledger.hasOwed()).toBe(false);
    expect(ledger.answered("r1", true)).toEqual({ kind: "taken" });
    expect(ledger.takeOwned()).toEqual(["id-1"]);
    expect(ledger.stageOf("id-1")).toBeUndefined();

    ledger.dequeued(mail(2), owner);
    ledger.sent(owner, "r2", null);
    ledger.dispatchFailed(owner, true);
    expect(ledger.answered("r2", false)).toEqual({
      kind: "declined",
      mail: mail(2),
    });
    expect(ledger.nextOwed()).toMatchObject({
      mail: mail(2),
      failures: 1,
      counts: true,
    });
  });

  test("mail the child took stays the run's when its dispatch fails", () => {
    const ledger = createMailLedger();
    const owner = {};
    ledger.dequeued(mail(1), owner);
    ledger.sent(owner, "r1", null);
    ledger.answered("r1", true);
    expect(ledger.dispatchFailed(owner, true)?.kind).toBe("owned");
    expect(ledger.hasFailedMail()).toBe(false);
    expect(ledger.takeOwned()).toEqual(["id-1"]);
  });

  test("a gone child's mail is left to the replay, and only its failures are kept", () => {
    const ledger = createMailLedger();
    const owner = {};
    ledger.dequeued(mail(1), owner);
    ledger.dispatchFailed(owner, true);
    ledger.dequeued(mail(2), owner);
    ledger.sent(owner, "r2", null);
    ledger.dispatchFailed(owner, true);
    ledger.dequeued(mail(3), owner);
    ledger.sent(owner, "r3", null);

    ledger.childGone();
    ledger.replayOwned(["id-4"]);
    expect(ledger.stageOf("id-1")?.kind).toBe("queued");
    expect(ledger.stageOf("id-2")).toBeUndefined();
    expect(ledger.stageOf("id-3")).toBeUndefined();
    expect(ledger.stageOf("id-4")?.kind).toBe("owned");
    expect(ledger.hasFailedMail()).toBe(false);
    expect(ledger.answered("r2", true)).toBeNull();
    expect(ledger.answered("r3", true)).toBeNull();
  });

  test("a gone child keeps the failures of mail it was retrying, and the run's mail", () => {
    const ledger = createMailLedger();
    const owner = {};
    ledger.dequeued(mail(1), owner);
    ledger.dispatchFailed(owner, true);
    ledger.putBack(nextOwed(ledger).mail.identity);
    ledger.dequeued(mail(1), owner);
    const other = {};
    ledger.dequeued(mail(2), other);
    ledger.sent(other, "r2", null);
    ledger.answered("r2", true);
    ledger.dispatchFailed(other, true);

    ledger.childGone();
    expect(ledger.stageOf("id-1")?.kind).toBe("queued");
    expect(ledger.stageOf("id-2")?.kind).toBe("owned");
    const next = {};
    ledger.dequeued(mail(1), next);
    ledger.dispatchFailed(next, true);
    expect(ledger.nextOwed()?.failures).toBe(2);
  });

  test("a gone child's late answer leaves its mail to the replay", () => {
    const ledger = createMailLedger();
    const old = {};
    ledger.dequeued(mail(1), old);
    ledger.sent(old, "r1", null);
    expect(ledger.dispatchFailed(old, false)?.kind).toBe("unanswered");

    ledger.childGone();
    ledger.replayOwned([]);
    expect(ledger.answered("r1", true)).toBeNull();
    expect(ledger.takeOwned()).toEqual([]);
    ledger.dequeued(mail(1), {});
    expect(ledger.stageOf("id-1")?.kind).toBe("dispatching");
  });

  test("a replay's scan makes mail the run's while it is being dispatched", () => {
    const ledger = createMailLedger();
    const owner = {};
    ledger.dequeued(mail(1), owner);
    ledger.sent(owner, "r1", null);
    ledger.replayOwned(["id-1"]);
    expect(ledger.stageOf("id-1")?.kind).toBe("owned");
    expect(ledger.holdsUntaken(owner)).toBe(false);
    expect(ledger.answered("r1", true)).toBeNull();
  });

  test("a replay's scan drops owned mail it did not find", () => {
    const ledger = createMailLedger();
    const owner = {};
    ledger.dequeued(mail(1), owner);
    ledger.sent(owner, "r1", null);
    ledger.answered("r1", true);
    ledger.dispatchFailed(owner, true);
    ledger.replayOwned(["id-2"]);
    expect(ledger.stageOf("id-1")).toBeUndefined();
    expect(ledger.takeOwned()).toEqual(["id-2"]);
  });

  test("a failed consume leaves mail the run took with the run", () => {
    const ledger = createMailLedger();
    const owner = {};
    ledger.dequeued(mail(1), owner);
    ledger.sent(owner, "r1", null);
    ledger.answered("r1", true);
    expect(ledger.consumeFailed(owner)).toBe(true);
    expect(ledger.holdsUntaken(owner)).toBe(false);
    expect(ledger.dispatchFailed(owner, true)).toBeNull();
    expect(ledger.takeOwned()).toEqual(["id-1"]);
  });

  test("a failed consume leaves mail the run never took with its dispatch", () => {
    const ledger = createMailLedger();
    const owner = {};
    ledger.dequeued(mail(1), owner);
    expect(ledger.consumeFailed(owner)).toBe(false);
    expect(ledger.dispatchFailed(owner, true)?.kind).toBe("owed");
  });

  test("one dispatch holds one mail at a time", () => {
    const ledger = createMailLedger();
    const owner = {};
    ledger.dequeued(mail(1), owner);
    expect(() => ledger.dequeued(mail(2), owner)).toThrow(MailLedgerError);
  });

  test("mail held in any stage but queued cannot be dequeued again", () => {
    const ledger = createMailLedger();
    const dispatchingOwner = {};
    ledger.dequeued(mail(1), dispatchingOwner);
    const owedOwner = {};
    ledger.dequeued(mail(2), owedOwner);
    ledger.dispatchFailed(owedOwner, true);
    const unansweredOwner = {};
    ledger.dequeued(mail(3), unansweredOwner);
    ledger.sent(unansweredOwner, "r3", null);
    ledger.dispatchFailed(unansweredOwner, true);
    ledger.replayOwned(["id-4"]);

    for (const n of [1, 2, 3, 4])
      expect(() => ledger.dequeued(mail(n), {})).toThrow(MailLedgerError);

    ledger.putBack(nextOwed(ledger).mail.identity);
    ledger.dequeued(mail(2), {});
  });

  test("a mail is sent at most once per dispatch and cannot give way once sent", () => {
    const ledger = createMailLedger();
    const owner = {};
    ledger.dequeued(mail(1), owner);
    ledger.sent(owner, "r1", null);
    expect(() => ledger.sent(owner, "r2", null)).toThrow(MailLedgerError);
    ledger.sendFailed(owner, "r1");
    ledger.sent(owner, "r2", null);
    ledger.answered("r2", true);
    expect(() => ledger.gaveWay(owner)).toThrow(MailLedgerError);
  });

  test("an event the mail's stage does not allow throws and changes nothing", () => {
    const ledger = createMailLedger();
    const owner = {};
    expect(() => ledger.consumeFailed(owner)).toThrow(MailLedgerError);
    expect(() => ledger.dispatchConsumed(owner)).toThrow(MailLedgerError);
    expect(() => ledger.sendFailed(owner, "r1")).toThrow(MailLedgerError);
    ledger.dequeued(mail(1), owner);
    ledger.sent(owner, "r1", null);
    expect(() => ledger.sendFailed(owner, "r0")).toThrow(MailLedgerError);
    expect(() => ledger.putBack("id-1")).toThrow(MailLedgerError);
    expect(() => ledger.owedSettled("id-1")).toThrow(MailLedgerError);
    expect(ledger.stageOf("id-1")).toMatchObject({
      kind: "dispatching",
      requestId: "r1",
    });
    expect(ledger.answered("r1", true)?.kind).toBe("dispatch");
  });
});

// Whatever order the pump and the dispatch loop send events in, an event is
// either applied or refused with a MailLedgerError that changes nothing, and
// the owed queue agrees with the records.
test("the ledger applies or refuses each event whole, in any order", () => {
  let seed = 12345;
  const next = (n: number) => {
    seed = (seed * 1103515245 + 12345) & 0x7fffffff;
    return seed % n;
  };
  const ids = [0, 1, 2, 3].map((n) => mail(n).identity);
  for (let round = 0; round < 2000; round += 1) {
    const ledger = createMailLedger();
    const snapshot = () =>
      JSON.stringify({
        stages: ids.map((id) => ledger.stageOf(id) ?? null),
        owed: ledger.nextOwed() ?? null,
        failed: ledger.hasFailedMail(),
      });
    const apply = (event: () => unknown) => {
      const before = snapshot();
      try {
        event();
      } catch (cause) {
        if (!(cause instanceof MailLedgerError)) throw cause;
        expect(snapshot()).toBe(before);
      }
    };
    const owners = [{}, {}, {}];
    const requests: string[] = [];
    for (let step = 0; step < 60; step += 1) {
      const owner = owners[next(owners.length)] ?? {};
      const m = mail(next(4));
      const request = requests[next(requests.length + 1)] ?? "none";
      switch (next(15)) {
        case 0:
          apply(() => ledger.dequeued(m, owner));
          break;
        case 1: {
          const requestId = `r${String(requests.length)}`;
          requests.push(requestId);
          apply(() => ledger.sent(owner, requestId, null));
          break;
        }
        case 2:
          apply(() => ledger.sendFailed(owner, request));
          break;
        case 3:
          apply(() => ledger.answered(request, next(2) === 0));
          break;
        case 4:
          apply(() => ledger.dispatchFailed(owner, next(2) === 0));
          break;
        case 5:
          apply(() => ledger.gaveWay(owner));
          break;
        case 6:
          apply(() => ledger.dispatchConsumed(owner));
          break;
        case 7:
          apply(() => ledger.putBack(m.identity));
          break;
        case 8:
          apply(() => ledger.owedSettled(m.identity));
          break;
        case 9:
          apply(() => ledger.replayOwned(next(2) === 0 ? [m.identity] : []));
          break;
        case 10:
          apply(() => ledger.takeOwned());
          break;
        case 11:
          apply(() => ledger.childGone());
          break;
        case 12:
          apply(() => ledger.consumeFailed(owner));
          break;
        default:
          expect(ledger.hasOwed()).toBe(ledger.nextOwed() !== undefined);
          if (ledger.hasOwed()) expect(ledger.hasFailedMail()).toBe(true);
      }
    }
  }
});
