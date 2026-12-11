// Walk an agent's contextDir as a git repository and report what is
// in each commit. `isomorphic-git` is the same library the agent's
// isogit store uses, so the audit data the agent wrote is readable
// with no extra format-translation step.

import * as fs from "node:fs";

import { type } from "arktype";
import git from "isomorphic-git";

import { CycleRecord } from "@intx/types/cycle-record";

const NotFoundError = type({
  code: "'NotFoundError'",
  "+": "delete",
});

export type AuditCommitSummary = {
  hash: string;
  message: string;
  /** Commit time as ms-since-epoch (matches `ContextCommit.timestamp`). */
  timestamp: number;
  /** File names at the commit's tree root. */
  files: string[];
  /** Transform strategy names in the commit's cycle record, in order. */
  transformStrategies: string[];
};

/**
 * Read up to `depth` commits from `contextDir` (newest first) and
 * return a structured summary per commit. Throws if the directory
 * is not a git repository.
 */
export async function summarizeAuditLog(
  contextDir: string,
  depth = 10,
): Promise<AuditCommitSummary[]> {
  const commits = await git.log({ fs, dir: contextDir, depth });
  const summaries: AuditCommitSummary[] = [];
  for (const entry of commits) {
    const tree = await git.readTree({ fs, dir: contextDir, oid: entry.oid });
    const files = tree.tree.map((t) => t.path);
    const transformStrategies = await readTransformStrategies(
      contextDir,
      entry.oid,
    );
    summaries.push({
      hash: entry.oid,
      message: entry.commit.message.trim(),
      timestamp: entry.commit.author.timestamp * 1000,
      files,
      transformStrategies,
    });
  }
  return summaries;
}

async function readTransformStrategies(
  contextDir: string,
  commitOid: string,
): Promise<string[]> {
  // Narrow the try/catch to git.readBlob — that is the only call
  // whose absence we want to translate into "no strategies". A bad
  // cycle.json (parse failure, schema drift) is a real audit
  // corruption signal and must surface, not get swallowed alongside
  // the missing-file case.
  let blob: Uint8Array;
  try {
    const result = await git.readBlob({
      fs,
      dir: contextDir,
      oid: commitOid,
      filepath: "cycle.json",
    });
    blob = result.blob;
  } catch (err) {
    // The very first commit (init) does not carry cycle.json;
    // isomorphic-git tags that with `code: "NotFoundError"`. Anything
    // else propagates.
    if (isNotFoundError(err)) return [];
    throw err;
  }

  const raw: unknown = JSON.parse(new TextDecoder().decode(blob));
  const validated = CycleRecord(raw);
  if (validated instanceof type.errors) {
    throw new Error(
      `cycle.json in commit ${commitOid} is not a cycle record: ${validated.summary}`,
    );
  }
  return validated.transforms.map((record) => record.strategy);
}

function isNotFoundError(err: unknown): boolean {
  return !(NotFoundError(err) instanceof type.errors);
}
