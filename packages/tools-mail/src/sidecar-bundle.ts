// Sidecar-bundle entry for `@intx/tools-mail` — the convention-compliant
// factory a workflow agent lists in its `toolFactories`.
//
// The bundle consumes the host-assembled runtime capabilities rather than
// building its own. The host (the sidecar's step-env builder) owns the
// `RuntimeCapabilities` and puts it on `env.capabilities`; this factory
// resolves `mail.transport` from it through `createMailTools` instead of
// re-wrapping a raw transport it was handed separately. The env keys it
// touches (`capabilities`, `address`) are declared in `requires`.

import { defineTool } from "@intx/agent/authoring";

import { createMailTools, type MailToolEnv } from "./index";
import { TOOL_DEFINITIONS } from "./definitions";

/**
 * The id is package-namespaced per the convention.
 */
export const mail = defineTool<MailToolEnv>({
  id: "@intx/tools-mail/sidecar-bundle",
  requires: ["capabilities", "address"],
  definitions: TOOL_DEFINITIONS.map((def) => ({ name: def.name })),
  factory: (env) => {
    const tools = createMailTools({ capabilities: env.capabilities });
    return {
      definitions: tools.definitions,
      run: (call, signal) => tools.run(call, signal),
      dispose: () => tools.dispose(),
    };
  },
});
