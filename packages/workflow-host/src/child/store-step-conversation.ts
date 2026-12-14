// The connector conversation of one step, bound to the durable conversation
// store its env is built over (design §3c).

import type { OutboundMessage, SendReceipt } from "@intx/types/mail-transport";

import type { StepConversation } from "../adapters/step-conversation";
import type { DurableConversationStore } from "../conversation-state";

/**
 * Bind a step conversation to `store`. `send` sends one composed connector
 * reply and returns its receipt; `settle` settles the store and returns its
 * state change. The store refuses its own operations after the settle, and
 * the conversation refuses a send, whose reply no change would record.
 */
export function createStoreStepConversation(
  store: DurableConversationStore,
  send: (message: OutboundMessage) => Promise<SendReceipt>,
): StepConversation {
  let settled = false;
  return {
    beginTurn: async (turn) => store.beginTurn(turn),
    seedInbound: async (message) => store.seedInbound(message),
    parkTurn: async (correlationId) => store.parkTurn(correlationId),
    turnAnswersMail: () => store.turnAnswersMail(),
    composeReply: () => store.composeReply(),
    onReplySent: async (receipt, references) =>
      store.onReplySent(receipt, references),
    send: async (message) => {
      if (settled) {
        throw new Error(
          "step conversation: the conversation settled, so it refuses to send a reply",
        );
      }
      return send(message);
    },
    settle: async () => {
      settled = true;
      return store.settle();
    },
  };
}
