// Adapter that surfaces an existing `HubTransport` instance as the
// supervisor-facing `MailBusBindings` shape. Hosts that already own
// a hub-mail transport (the sidecar, the integration test harness,
// any future alternative-sidecar implementation) wire the supervisor
// through this adapter instead of standing up a second bus.
//
// Per-address subscriber maps live inside the adapter: the
// supervisor's `subscribeMailForAddress` registers a handler here;
// the host's transport delivers messages via `routeInbound` and the
// adapter fans each delivery (the message bytes and the sender the hub
// authenticated) out to every subscribed handler. The
// transport itself is treated as a sink the host already owns -- the
// adapter does not register addresses on the transport on the
// supervisor's behalf (production sidecars register the head's address
// through the deploy router before the supervisor spawns) and does not
// double-deliver messages the transport itself routes.

import type { InboundDelivery } from "@intx/types/message-id";
import type { OutboundMessage, SendReceipt } from "@intx/types/mail-transport";

import type { HubTransport, SignedMessageBytes } from "@intx/mail-memory";

import type { MailBusBindings } from "../supervisor/types";

/**
 * Returned shape: the `MailBusBindings` surface the supervisor
 * consumes, plus a `routeInbound` method the host calls to deliver
 * an inbound message to every handler subscribed at the named
 * address. The split keeps the supervisor's subscription contract
 * narrow while letting the host drive delivery through its existing
 * transport plumbing.
 */
export interface HubTransportMailBusAdapter extends MailBusBindings {
  /**
   * Fan a delivery out to every handler subscribed at `address` and
   * return the combined durable settlement: the promise resolves once every
   * subscribed handler has durably accepted the message and rejects if any
   * handler rejected. The host propagates that settlement to the wire, so
   * resolution is the durable-receipt ACK signal and rejection is WITHHOLD.
   *
   * An address with NO active subscriber rejects rather than resolving. The
   * supervisor's lifecycle (`subscribeMailForAddress` returns a disposer it
   * calls on teardown) is the authoritative source of which addresses are
   * live; a message routed to an address with no live handler was not
   * durably accepted, so it must withhold-and-be-redelivered, never ack.
   */
  routeInbound(address: string, delivery: InboundDelivery): Promise<void>;
}

/**
 * Wrap an existing `HubTransport` instance as the supervisor-facing
 * `MailBusBindings` shape. The `transport` argument is held only as
 * a sink-side reference the adapter does not actively reach into
 * today -- the sidecar's deploy router registers the head's address
 * on the transport, and the adapter delivers inbound mail through
 * `routeInbound` directly into the per-address subscriber map below.
 */
export function wrapHubTransportAsMailBus(
  transport: HubTransport,
): HubTransportMailBusAdapter {
  const subscribers = new Map<
    string,
    Set<(delivery: InboundDelivery) => Promise<void>>
  >();
  return {
    registerAddress(address: string) {
      // The supervisor's address registration is the seam where the
      // workflow-process child owns its own mailbox; production
      // sidecars register the head's address through the deploy router
      // before the supervisor spawns, so this method is intentionally
      // inert. The `transport` reference is retained so a future
      // routing change that wants the bus to own registration has
      // the handle in scope.
      void address;
      void transport;
    },
    unregisterAddress(address: string) {
      subscribers.delete(address);
    },
    subscribeMailForAddress(
      address: string,
      handler: (delivery: InboundDelivery) => Promise<void>,
    ) {
      let set = subscribers.get(address);
      if (set === undefined) {
        set = new Set();
        subscribers.set(address, set);
      }
      set.add(handler);
      return () => {
        const current = subscribers.get(address);
        current?.delete(handler);
      };
    },
    async routeInbound(
      address: string,
      delivery: InboundDelivery,
    ): Promise<void> {
      const set = subscribers.get(address);
      if (set === undefined || set.size === 0) {
        // No live handler accepted the message, so it was not durably
        // received. Reject so the caller withholds the ack and the hub
        // redelivers, rather than silently dropping (which under the ack
        // model would be an acked loss).
        throw new Error(
          `no active mail subscriber for ${address}; message not durably accepted`,
        );
      }
      await Promise.all([...set].map((handler) => handler(delivery)));
    },
    async sendOutbound(
      senderAddress: string,
      message: OutboundMessage,
    ): Promise<SendReceipt> {
      // OUTBOUND half of mailbox ownership (§3a): route the agent's
      // reply / mail-tool send through the host transport's signed-send
      // path. `getTransportFor(senderAddress).send(message)` is the
      // exact path the in-process agent uses today -- it signs with the
      // `CryptoProvider` the host registered for `senderAddress` via
      // `register(address, crypto)`, so the outbound mail carries the
      // AGENT's signature and fires the same `addMessageSentHandler`
      // audit hook the in-process path relies on. The supervisor never
      // holds the agent's key; the host transport does. An unregistered
      // sender throws inside `getTransportFor` rather than emitting
      // unsigned mail.
      const scoped = transport.getTransportFor(senderAddress);
      return scoped.send(message);
    },
    composeSigned(
      senderAddress: string,
      message: OutboundMessage,
    ): Promise<SignedMessageBytes> {
      return transport.composeSigned(senderAddress, message);
    },
  };
}
