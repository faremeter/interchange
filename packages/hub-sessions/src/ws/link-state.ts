import type {
  DeploymentRetention,
  HubFrame,
  SidecarCapacity,
} from "@intx/types/sidecar";
import type { SidecarCredentialIdentity } from "../sidecar-allocation/contracts";
import type { WsHandle } from "./pending-tracker";

export type AllocatedIdentity = Extract<
  SidecarCredentialIdentity,
  { kind: "allocated" }
>;

export type UndeployInFlight = {
  /** The latest undeploy of the address sent on the connection. */
  requestId: string;
  answered: Promise<void>;
  settle(): void;
};

export type RetainedCopy = {
  generation: number;
  retention: DeploymentRetention;
};

/** A socket a sidecar registered on, and everything hosted through it. */
export type Connection = {
  readonly ws: WsHandle;
  readonly sidecarId: string;
  capacity: SidecarCapacity;
  /** The probe and allocation generations this socket hosts, by allocation. */
  readonly attachments: Map<string, Attachment>;
  // Unanswered deploys, request id → address, kept past the Hub's deploy
  // timeout. The worker handles an address's frames in order, so a control
  // frame sent behind one cannot start until the worker answers it.
  readonly unansweredDeploys: Map<string, string>;
  /**
   * Unanswered undeploys by address. The removed copy can still send under the
   * address until then, so a deploy of the address waits for the answer.
   */
  readonly undeploying: Map<string, UndeployInFlight>;
  /** Retention the sidecar reported or confirmed, by deployment address. */
  retention: Map<string, RetainedCopy>;
  send(frame: HubFrame): void;
};

/**
 * One probe or allocation generation hosted on a connection. An attachment is
 * never reused: a changed binding gets a new one and the old one ends, so code
 * that awaited can hold the attachment it started with and ask `isCurrent`
 * instead of re-reading every routing map.
 */
export type Attachment = {
  readonly connection: Connection;
  readonly identity: SidecarCredentialIdentity;
  /** Workflow addresses the Hub routes through this attachment. */
  readonly routes: Set<string>;
  ended: boolean;
};

export type AllocatedAttachment = Attachment & {
  readonly identity: AllocatedIdentity;
};

export function isAllocatedAttachment(
  attachment: Attachment,
): attachment is AllocatedAttachment {
  return attachment.identity.kind === "allocated";
}

/** What ending an attachment released. */
export type Released = {
  /** Every address the attachment routed. */
  addresses: string[];
  /** Whether it was its allocation's current attachment. */
  wasCurrent: boolean;
};

export function allocatedIdentity(
  attachment: Attachment | undefined,
): AllocatedIdentity | undefined {
  return attachment?.identity.kind === "allocated"
    ? attachment.identity
    : undefined;
}

/**
 * The allocation this connection hosts whose deployment address is
 * `address`, whether or not the address is routed.
 */
export function deploymentBinding(
  conn: Connection,
  address: string,
): AllocatedIdentity | undefined {
  return allocationBindings(conn).find(
    (binding) => binding.workflowRunAddress === address,
  );
}

export function allocationBindings(conn: Connection): AllocatedIdentity[] {
  return [...conn.attachments.values()].flatMap((attachment) => {
    const identity = allocatedIdentity(attachment);
    return identity === undefined ? [] : [identity];
  });
}

/**
 * The Hub's routing tables for sidecar links: which socket each sidecar is on,
 * which attachment is current for each allocation, and which attachment each
 * address routes to. Mutations are synchronous, so a caller that awaited
 * checks its attachment once and applies its change without yielding.
 *
 * Invariants: a current attachment is attached to an open connection, an
 * ended attachment routes nothing, and an address routes to an attachment
 * exactly when that attachment's `routes` holds it. Breaking one is a router
 * bug, so the mutations throw instead of skipping the change.
 */
export function createLinkState() {
  const connections = new Map<WsHandle, Connection>();
  const sidecars = new Map<string, Connection>();
  const current = new Map<string, Attachment>();
  const routes = new Map<string, Attachment>();

  function open(conn: Connection): void {
    connections.set(conn.ws, conn);
    sidecars.set(conn.sidecarId, conn);
  }

  function isOpen(conn: Connection): boolean {
    return connections.get(conn.ws) === conn;
  }

  function isCurrent(attachment: Attachment): boolean {
    return current.get(attachment.identity.allocationId) === attachment;
  }

  // Replaces a held attachment only while it routes nothing, as a probe its
  // allocation adopts does. One that routes is detached first, so its routes
  // end together with the pending work released for them.
  function attach(
    conn: Connection,
    identity: SidecarCredentialIdentity,
  ): Attachment {
    if (!isOpen(conn)) {
      throw new Error(
        `Cannot attach ${identity.kind} ${identity.allocationId} to a closed connection of sidecar ${conn.sidecarId}`,
      );
    }
    const held = conn.attachments.get(identity.allocationId);
    if (held !== undefined && held.routes.size > 0) {
      throw new Error(
        `Cannot replace ${held.identity.kind} ${identity.allocationId} generation ${String(held.identity.generation)} while it routes ${String(held.routes.size)} address(es)`,
      );
    }
    if (held !== undefined) held.ended = true;
    const attachment: Attachment = {
      connection: conn,
      identity,
      routes: new Set(),
      ended: false,
    };
    conn.attachments.set(identity.allocationId, attachment);
    current.set(identity.allocationId, attachment);
    return attachment;
  }

  // A sidecar reconnecting on a new socket takes the allocation along, so the
  // old socket's close does not report it lost.
  function release(attachment: Attachment): void {
    if (isCurrent(attachment)) current.delete(attachment.identity.allocationId);
  }

  function detach(attachment: Attachment): Released {
    const { connection, identity } = attachment;
    if (connection.attachments.get(identity.allocationId) === attachment)
      connection.attachments.delete(identity.allocationId);
    attachment.ended = true;
    const wasCurrent = isCurrent(attachment);
    if (wasCurrent) current.delete(identity.allocationId);
    const addresses = [...attachment.routes];
    for (const address of addresses) routes.delete(address);
    attachment.routes.clear();
    return { addresses, wasCurrent };
  }

  function route(attachment: Attachment, address: string): void {
    if (attachment.ended) {
      throw new Error(
        `Cannot route ${address} to an ended attachment of ${attachment.identity.allocationId}`,
      );
    }
    routes.get(address)?.routes.delete(address);
    routes.set(address, attachment);
    attachment.routes.add(address);
  }

  // Removes the route only while it is still on `conn`, so an older socket's
  // cleanup cannot take a route a newer one holds.
  function unroute(conn: Connection, address: string): boolean {
    const owner = routes.get(address);
    if (owner?.connection !== conn) return false;
    routes.delete(address);
    owner.routes.delete(address);
    return true;
  }

  function routingAttachment(
    conn: Connection,
    address: string,
  ): Attachment | undefined {
    const attachment = routes.get(address);
    return attachment?.connection === conn ? attachment : undefined;
  }

  /** The allocation that owns a workflow address routed on this connection. */
  function owningAllocation(
    conn: Connection,
    address: string,
  ): AllocatedIdentity | undefined {
    return allocatedIdentity(routingAttachment(conn, address));
  }

  /**
   * A sidecar can still be draining a generation the Hub has fenced, so a
   * frame naming any generation but the routed one is never credited to it.
   */
  function namesRoutedIncarnation(
    conn: Connection,
    frame: { agentAddress: string; generation: number },
  ): boolean {
    return (
      owningAllocation(conn, frame.agentAddress)?.generation ===
      frame.generation
    );
  }

  function close(conn: Connection): void {
    for (const attachment of [...conn.attachments.values()]) detach(attachment);
    if (sidecars.get(conn.sidecarId) === conn) sidecars.delete(conn.sidecarId);
    connections.delete(conn.ws);
  }

  return {
    open,
    close,
    attach,
    release,
    detach,
    route,
    unroute,
    isOpen,
    isCurrent,
    routingAttachment,
    owningAllocation,
    namesRoutedIncarnation,
    connection: (ws: WsHandle) => connections.get(ws),
    sidecar: (sidecarId: string) => sidecars.get(sidecarId),
    connections: () => connections.values(),
    current: (allocationId: string) => current.get(allocationId),
    currents: () => current.values(),
    routeOf: (address: string) => routes.get(address),
    routedAddresses: () => routes.keys(),
  };
}

export type LinkState = ReturnType<typeof createLinkState>;
