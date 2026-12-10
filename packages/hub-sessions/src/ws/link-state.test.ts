import { describe, expect, test } from "bun:test";
import { DEFAULT_SIDECAR_CAPACITY } from "@intx/types/sidecar";

import type { SidecarCredentialIdentity } from "../sidecar-allocation/contracts";
import { createLinkState, type Connection } from "./link-state";

const identity: SidecarCredentialIdentity = {
  kind: "probe",
  sidecarId: "sidecar-1",
  allocationId: "probe-1",
  tenantId: "tenant-1",
  generation: 1,
};

function connection(): Connection {
  return {
    ws: { send: () => undefined, close: () => undefined },
    sidecarId: "sidecar-1",
    capacity: DEFAULT_SIDECAR_CAPACITY,
    attachments: new Map(),
    unansweredDeploys: new Map(),
    undeploying: new Map(),
    retention: new Map(),
    send: () => undefined,
  };
}

describe("createLinkState", () => {
  test("refuses to attach to a closed connection", () => {
    const link = createLinkState();
    const conn = connection();
    link.open(conn);
    link.close(conn);

    expect(() => link.attach(conn, identity)).toThrow(/closed connection/);
    expect(link.current(identity.allocationId)).toBeUndefined();
  });

  test("refuses to route to an ended attachment", () => {
    const link = createLinkState();
    const conn = connection();
    link.open(conn);
    const attachment = link.attach(conn, identity);
    link.detach(attachment);

    expect(() => link.route(attachment, "run@tenant.example")).toThrow(
      /ended attachment/,
    );
    expect(link.routeOf("run@tenant.example")).toBeUndefined();
  });

  test("refuses to replace an attachment that still routes", () => {
    const link = createLinkState();
    const conn = connection();
    link.open(conn);
    const attachment = link.attach(conn, identity);
    link.route(attachment, "run@tenant.example");

    expect(() => link.attach(conn, { ...identity, generation: 2 })).toThrow(
      /while it routes/,
    );
    expect(link.current(identity.allocationId)).toBe(attachment);
    expect(link.routeOf("run@tenant.example")).toBe(attachment);
  });

  test("routing an address elsewhere takes it off the previous attachment", () => {
    const link = createLinkState();
    const conn = connection();
    link.open(conn);
    const first = link.attach(conn, identity);
    const second = link.attach(conn, { ...identity, allocationId: "probe-2" });
    link.route(first, "run@tenant.example");
    link.route(second, "run@tenant.example");

    expect(first.routes.has("run@tenant.example")).toBe(false);
    expect(link.routeOf("run@tenant.example")).toBe(second);
    expect(link.detach(first).addresses).toEqual([]);
    expect(link.routeOf("run@tenant.example")).toBe(second);
  });

  test("an older connection cannot unroute an address a newer one holds", () => {
    const link = createLinkState();
    const oldConn = connection();
    const newConn = connection();
    link.open(oldConn);
    link.open(newConn);
    const attachment = link.attach(newConn, identity);
    link.route(attachment, "run@tenant.example");

    expect(link.unroute(oldConn, "run@tenant.example")).toBe(false);
    expect(link.routeOf("run@tenant.example")).toBe(attachment);
    expect(attachment.routes.has("run@tenant.example")).toBe(true);

    expect(link.unroute(newConn, "run@tenant.example")).toBe(true);
    expect(link.routeOf("run@tenant.example")).toBeUndefined();
    expect(attachment.routes.size).toBe(0);
  });
});
