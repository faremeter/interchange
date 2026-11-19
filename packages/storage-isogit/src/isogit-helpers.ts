import git from "isomorphic-git";
import { type } from "arktype";
import type { NormalizedStorageRuntime } from "./runtime";

const CommitObject = type({ tree: "string" });
const TreeEntry = type({ oid: "string", type: "string" });

export async function readCommitObject(
  runtime: NormalizedStorageRuntime,
  dir: string,
  oid: string,
) {
  const { object } = await git.readObject({
    fs: runtime.fs.git,
    dir,
    oid,
    format: "parsed",
  });
  return CommitObject.assert(object);
}

export async function readTreeEntries(
  runtime: NormalizedStorageRuntime,
  dir: string,
  oid: string,
) {
  const { object } = await git.readObject({
    fs: runtime.fs.git,
    dir,
    oid,
    format: "parsed",
  });
  return TreeEntry.array().assert(object);
}
