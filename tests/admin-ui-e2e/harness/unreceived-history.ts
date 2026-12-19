// Print how a deployment's history on a sidecar differs from the Hub's, or
// nothing when the Hub holds all of it. Each entry of the sidecars directory
// is one sidecar's data directory, and the Hub keeps its own repositories at
// the top of its data directory.
//
// Usage: bun --conditions=intx-src unreceived-history.ts <hub-data-dir> <sidecars-dir> <address>

import fs from "node:fs";
import path from "node:path";

import {
  describeUnreceivedWorkflowHistory,
  readWorkflowRunRefTips,
} from "@intx/hub-sessions";
import { createWorkflowRunLocalRepoStore } from "@intx/hub-sessions/substrate";
import { createNodeStorageRuntime } from "@intx/storage-isogit/node";

async function unreceivedHistory(
  hubDataDir: string,
  sidecarsDir: string,
  address: string,
): Promise<string | null> {
  // The stores only read, so they never sign with this key.
  const signingKey = {
    privateKey: new Uint8Array(32),
    publicKey: new Uint8Array(32),
  };
  const storeAt = (dataDir: string) =>
    createWorkflowRunLocalRepoStore({
      runtime: createNodeStorageRuntime(),
      dataDir,
      signingKey,
    });
  const hubTips = await readWorkflowRunRefTips(storeAt(hubDataDir), address, {
    durable: true,
  });
  let held = false;
  for (const entry of fs.readdirSync(sidecarsDir)) {
    const workerTips = await readWorkflowRunRefTips(
      storeAt(path.join(sidecarsDir, entry)),
      address,
      { durable: false },
    );
    if (Object.values(workerTips).every((tip) => tip === null)) continue;
    held = true;
    const unreceived = describeUnreceivedWorkflowHistory(hubTips, workerTips);
    if (unreceived !== null) return unreceived;
  }
  return held ? null : "no sidecar holds the deployment's history";
}

const [hubDataDir, sidecarsDir, address] = process.argv.slice(2);
if (
  hubDataDir === undefined ||
  sidecarsDir === undefined ||
  address === undefined
) {
  throw new Error(
    "usage: unreceived-history.ts <hub-data-dir> <sidecars-dir> <address>",
  );
}
process.stdout.write(
  (await unreceivedHistory(hubDataDir, sidecarsDir, address)) ?? "",
);
