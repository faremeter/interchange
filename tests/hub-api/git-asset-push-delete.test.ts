// A stock `git push` that deletes a branch reaches the Hub, which refuses
// it as git's receive-pack with `receive.denyDeletes` does, and the
// branch stays.

import { describe, test, expect, afterEach } from "bun:test";
import fs from "node:fs/promises";
import os from "node:os";
import path from "node:path";

import {
  harnessHubEnvAvailable,
  runGit,
  startHub,
  type HubHandle,
} from "./lib/git-harness";
import {
  assetSmartHttpUrl,
  createAsset,
  createTenant,
  mintTenantGitToken,
  signUpUser,
  tokenEnv,
} from "./lib/git-asset-fixtures";

const stops: (() => Promise<void>)[] = [];
const tempDirs: string[] = [];

afterEach(async () => {
  for (const stop of stops.splice(0)) await stop();
  await Promise.all(
    tempDirs.splice(0).map((d) => fs.rm(d, { recursive: true, force: true })),
  );
});

async function mkTemp(prefix: string): Promise<string> {
  const d = await fs.mkdtemp(path.join(os.tmpdir(), prefix));
  tempDirs.push(d);
  return d;
}

async function startHubTracked(): Promise<HubHandle> {
  const hub = await startHub();
  stops.push(hub.stop);
  return hub;
}

describe.skipIf(!harnessHubEnvAvailable())("push of a branch delete", () => {
  test("a stock git delete of a branch is refused as deletion prohibited", async () => {
    const hub = await startHubTracked();
    const user = await signUpUser(hub.url);
    const tenant = await createTenant(hub.url, user);
    const asset = await createAsset(hub.url, user, tenant);
    const token = await mintTenantGitToken(hub.url, user, tenant, {
      refPattern: "**",
      actions: ["can_read", "can_push"],
    });
    const remote = assetSmartHttpUrl(hub.url, asset);
    const env = await tokenEnv(token.secret);

    const cwd = await mkTemp("tp-delete-");
    const repoDir = path.join(cwd, "repo");
    const clone = await runGit(
      ["-c", "credential.helper=", "clone", remote, repoDir],
      { cwd, env },
    );
    if (clone.status !== 0) throw new Error(`clone: ${clone.stderr}`);
    const tip = await runGit(["rev-parse", "refs/remotes/origin/main"], {
      cwd: repoDir,
    });

    const push = await runGit(
      ["-c", "credential.helper=", "push", "origin", ":refs/heads/main"],
      { cwd: repoDir, env },
    );
    expect(push.status).not.toBe(0);
    expect(push.stderr).toContain(
      "[remote rejected] main (deletion prohibited)",
    );

    const remoteRefs = await runGit(
      ["-c", "credential.helper=", "ls-remote", remote, "refs/heads/main"],
      { cwd: repoDir, env },
    );
    expect(remoteRefs.stdout.trim()).toBe(
      `${tip.stdout.trim()}\trefs/heads/main`,
    );
  }, 120_000);
});
