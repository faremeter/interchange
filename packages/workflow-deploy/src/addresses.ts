// The deployment address model is a pure function of `(runId, domain)`, so the
// supervisor reconstructs the same address at spawn time without any per-deploy
// state.

import { formatRunAddress } from "@intx/types/agent-address";

/**
 * Derive the deployment-level mail address the supervisor registers on
 * the bus. It is the run id `@` the domain; pure function of `(runId, domain)`.
 *
 * The supervisor uses this address as the inbound mail address for the
 * deployment as a whole.
 */
export function deriveRunAddress(args: {
  runId: string;
  domain: string;
}): string {
  return formatRunAddress(args.runId, args.domain);
}
