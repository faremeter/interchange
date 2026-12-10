/**
 * Requests the supervisor sent one child, waiting for that child's reply, by
 * request id. A waiter settles with a value, never a rejection: a child that
 * goes away before it answers is an ordinary outcome, settled with `Gone`.
 */
export interface PendingTable<Answer, Gone = Answer> {
  /**
   * Register a waiter. `settle` ends it without an answer, as a failed send
   * does. `onAnswer` runs in the turn the answer lands, before the waiter
   * settles.
   */
  open(
    requestId: string,
    onAnswer?: (answer: Answer) => void,
  ): {
    promise: Promise<Answer | Gone>;
    settle: (value: Answer | Gone) => void;
  };
  has(requestId: string): boolean;
  /** Settle the waiter for `requestId`; `false` when nobody waits for it. */
  answer(requestId: string, answer: Answer): boolean;
  /** Forget the waiter; `false` when it was already gone. */
  drop(requestId: string): boolean;
  /** The child will never answer: settle every waiter and forget them. */
  settleAll(value: Gone): void;
  readonly size: number;
}

export type PendingTableOpts = {
  /**
   * Keep an answered waiter until its requester drops it, so `size` counts
   * the request until the requester is done with the answer.
   */
  keepAnswered: boolean;
};

export function createPendingTable<Answer, Gone = Answer>(
  opts: PendingTableOpts,
): PendingTable<Answer, Gone> {
  const waiters = new Map<
    string,
    {
      settle: (value: Answer | Gone) => void;
      onAnswer: ((answer: Answer) => void) | undefined;
    }
  >();
  return {
    open(requestId, onAnswer) {
      const { promise, resolve } = Promise.withResolvers<Answer | Gone>();
      waiters.set(requestId, { settle: resolve, onAnswer });
      return { promise, settle: resolve };
    },
    has(requestId) {
      return waiters.has(requestId);
    },
    answer(requestId, answer) {
      const waiter = waiters.get(requestId);
      if (waiter === undefined) return false;
      if (!opts.keepAnswered) waiters.delete(requestId);
      waiter.onAnswer?.(answer);
      waiter.settle(answer);
      return true;
    },
    drop(requestId) {
      return waiters.delete(requestId);
    },
    settleAll(value) {
      for (const waiter of waiters.values()) waiter.settle(value);
      waiters.clear();
    },
    get size() {
      return waiters.size;
    },
  };
}
