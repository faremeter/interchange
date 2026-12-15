/**
 * Smart-HTTP `git-receive-pack` request handler. Parses the client's
 * ref-update commands followed by a packfile, drives the substrate's
 * `receivePack` primitive for each command, and emits a
 * `report-status` pkt-line stream as the response body.
 *
 * Request body shape (see `Documentation/technical/pack-protocol.txt`
 * in the git source tree):
 *
 *   <pkt><old-sha> <new-sha> <ref>\0<caps>\n</pkt>   // first command
 *   <pkt><old-sha> <new-sha> <ref>\n</pkt>           // subsequent commands
 *   ...
 *   0000
 *   <raw packfile bytes>
 *
 * Response body shape (`report-status`):
 *
 *   <pkt>unpack ok\n</pkt>
 *   <pkt>ok <ref>\n</pkt>      // per-ref success
 *   <pkt>ng <ref> <reason>\n</pkt>  // per-ref failure
 *   ...
 *   0000
 *
 * Substrate errors are translated to the report-status
 * `ng <ref> <reason>` vocabulary. A ref-update failure uses the string
 * git's own receive-pack reports: `reference already exists`,
 * `reference does not exist` and `incorrect old value provided` for a
 * failed compare-and-set on the ref, `invalid new value provided` for a
 * new tip that is not a commit, and `missing necessary objects` for a
 * pack that does not complete the new tip's history. The store refuses a
 * non-fast-forward, and answers `bad ref`, only for a workflow-run
 * repository, which git-http does not serve. Here a new tip that does not
 * build on the ref's tip is accepted, as git accepts it by default, and an
 * old tip the store does not hold as a commit fails the compare-and-set
 * as `incorrect old value provided`.
 *
 * As in git's receive-pack, a command whose ref name is not a valid ref
 * under `refs/` gets `funny refname` before the store sees it. The store
 * reads a ref by its name as a path on disk, so a name such as
 * `refs/heads/../x` must not reach it.
 *
 * The Hub deletes no ref. git's receive-pack with `receive.denyDeletes`
 * refuses a delete under `refs/heads/` as `deletion prohibited`; the Hub
 * refuses every delete that way, a delete of any other ref included. A
 * delete whose old id is zero is the exception: git answers it `ok` for a
 * ref that does not exist, and so does the Hub, which reads the ref to
 * know. It reads the ref only for a name that passed the `funny refname`
 * check. A delete stages no pack, so a request that only deletes, which
 * sends no pack, reads none.
 *
 * A pack that cannot be read is reported as git's receive-pack reports
 * it: `unpack <error>`, with `ng <ref> unpacker error` for every command.
 */

import {
  IncorrectOldValueError,
  InvalidNewValueError,
  type Principal,
  type RepoId,
  type RepoStore,
} from "@intx/hub-sessions";
import {
  isValidRefName,
  packHeaderStatus,
  UnreadablePackError,
} from "@intx/storage-isogit";

import { writePktLine, writeFlush } from "./pkt-line";

const RECEIVE_PACK_CONTENT_TYPE = "application/x-git-receive-pack-result";
const ZERO_OID = "0".repeat(40);

type RefCommand = {
  readonly oldSha: string;
  readonly newSha: string;
  readonly ref: string;
};

type ParsedRequest = {
  readonly commands: readonly RefCommand[];
  readonly pack: Uint8Array;
};

function parseHex4(buf: Uint8Array, off: number): number {
  let v = 0;
  for (let i = 0; i < 4; i++) {
    const c = buf[off + i];
    if (c === undefined) {
      throw new Error("truncated pkt-line: short header");
    }
    let d: number;
    if (c >= 0x30 && c <= 0x39) {
      d = c - 0x30;
    } else if (c >= 0x61 && c <= 0x66) {
      d = c - 0x61 + 10;
    } else if (c >= 0x41 && c <= 0x46) {
      d = c - 0x41 + 10;
    } else {
      throw new Error("malformed pkt-line length");
    }
    v = (v << 4) | d;
  }
  return v;
}

const OBJECT_ID = /^[0-9a-f]{40}$/;

function parseCommandLine(line: string): RefCommand {
  // A command line is `<old-sha> <new-sha> <ref>`. The first command
  // may carry capabilities after a NUL byte; the trailing `\n` is
  // optional in some clients but is present in all stock git versions.
  // Strip the trailer and the capabilities tail before parsing.
  const nulIdx = line.indexOf("\0");
  const head = nulIdx === -1 ? line : line.substring(0, nulIdx);
  const trimmed = head.endsWith("\n") ? head.slice(0, -1) : head;
  const parts = trimmed.split(" ");
  if (parts.length < 3) {
    throw new Error(`malformed receive-pack command: ${JSON.stringify(line)}`);
  }
  const oldSha = parts[0];
  const newSha = parts[1];
  // The ref may not contain a space, but split() guarantees it does
  // not; everything after the second space is the ref.
  const ref = parts.slice(2).join(" ");
  // As in git, each id must be a full object id. The store reads an id
  // as a path on disk, so any other value must not reach it.
  if (
    oldSha === undefined ||
    newSha === undefined ||
    !OBJECT_ID.test(oldSha) ||
    !OBJECT_ID.test(newSha) ||
    ref.length === 0
  ) {
    throw new Error(`malformed receive-pack command: ${JSON.stringify(line)}`);
  }
  return { oldSha, newSha, ref };
}

function parseRequestBody(body: Uint8Array): ParsedRequest {
  const decoder = new TextDecoder();
  const commands: RefCommand[] = [];
  let off = 0;
  for (;;) {
    if (off + 4 > body.length) {
      throw new Error("truncated receive-pack request: incomplete header");
    }
    const length = parseHex4(body, off);
    off += 4;
    if (length === 0) {
      // Flush packet marks end of command list; rest of body is the
      // packfile (or empty when the client only deleted refs).
      break;
    }
    if (length === 1) {
      throw new Error("unexpected delim pkt-line in receive-pack commands");
    }
    if (length < 4) {
      throw new Error(`reserved pkt-line length: ${length}`);
    }
    const bodyLen = length - 4;
    if (off + bodyLen > body.length) {
      throw new Error(
        "truncated receive-pack request: incomplete pkt-line body",
      );
    }
    const line = decoder.decode(body.subarray(off, off + bodyLen));
    off += bodyLen;
    commands.push(parseCommandLine(line));
  }
  const pack = body.subarray(off);
  return { commands, pack };
}

type RefStatus =
  | { readonly kind: "ok"; readonly ref: string }
  | { readonly kind: "ng"; readonly ref: string; readonly reason: string };

const ERROR_PREFIXES = [
  "path_violation:",
  "authorize_denied:",
  "missing_objects:",
] as const;

type SubstrateErrorPrefix = (typeof ERROR_PREFIXES)[number];

function classifyError(err: unknown): {
  prefix: SubstrateErrorPrefix;
  detail: string;
} | null {
  if (!(err instanceof Error)) return null;
  for (const prefix of ERROR_PREFIXES) {
    if (err.message.startsWith(prefix)) {
      const detail = err.message.substring(prefix.length).trimStart();
      return { prefix, detail };
    }
  }
  return null;
}

function translateError(err: unknown, ref: string): RefStatus {
  if (err instanceof IncorrectOldValueError) {
    if (err.expected === null) {
      return { kind: "ng", ref, reason: "reference already exists" };
    }
    if (err.observed === null) {
      return { kind: "ng", ref, reason: "reference does not exist" };
    }
    return { kind: "ng", ref, reason: "incorrect old value provided" };
  }
  if (err instanceof InvalidNewValueError) {
    return { kind: "ng", ref, reason: "invalid new value provided" };
  }
  const classified = classifyError(err);
  if (classified === null) {
    throw err;
  }
  switch (classified.prefix) {
    case "path_violation:":
      return {
        kind: "ng",
        ref,
        reason: `path-violation: ${classified.detail}`,
      };
    case "authorize_denied:":
      return { kind: "ng", ref, reason: "forbidden" };
    case "missing_objects:":
      return { kind: "ng", ref, reason: "missing necessary objects" };
  }
}

// git's receive-pack checks `name + 5` after `refs/` with
// check_refname_format and no flags, so it also refuses a single component
// such as `refs/main`. isValidRefName also refuses a component that ends
// in `.`, such as `refs/heads/a./b`, which git accepts. The store cannot
// write such a ref, so the Hub refuses it here.
function isFunnyRefName(ref: string): boolean {
  return (
    !ref.startsWith("refs/") ||
    !ref.slice("refs/".length).includes("/") ||
    !isValidRefName(ref)
  );
}

function isDelete(command: RefCommand): boolean {
  return command.newSha === ZERO_OID;
}

async function runCommand(
  repoStore: RepoStore,
  principal: Principal,
  repoId: RepoId,
  command: RefCommand,
  pack: Uint8Array,
): Promise<RefStatus> {
  if (isFunnyRefName(command.ref)) {
    return { kind: "ng", ref: command.ref, reason: "funny refname" };
  }
  const expectedOldSha = command.oldSha === ZERO_OID ? null : command.oldSha;
  try {
    if (isDelete(command)) {
      // git deletes a ref whose delete names no old tip without the
      // denyDeletes check, and answers one for a ref that does not exist
      // as done. The name check above runs first, so this read stays
      // under the repository's `refs/`.
      if (
        expectedOldSha === null &&
        (await repoStore.resolveRef(principal, repoId, command.ref)) === null
      ) {
        return { kind: "ok", ref: command.ref };
      }
      return { kind: "ng", ref: command.ref, reason: "deletion prohibited" };
    }
    await repoStore.receivePack(
      principal,
      repoId,
      command.ref,
      pack,
      command.newSha,
      expectedOldSha,
    );
    return { kind: "ok", ref: command.ref };
  } catch (err) {
    return translateError(err, command.ref);
  }
}

// Run each command in order. As in git, a request that only deletes reads
// no pack, and a pack that cannot be read fails every command. The store
// reads the pack for each command it does not refuse first, such as one
// the principal may not push. Such a refusal moves no ref, so a later
// command that finds the pack unreadable still fails every command as in
// git. The header check here answers a request whose every command the
// store refuses before it reads the pack.
async function runCommands(
  repoStore: RepoStore,
  principal: Principal,
  repoId: RepoId,
  parsed: ParsedRequest,
): Promise<{ statuses: RefStatus[]; unpackStatus: string }> {
  const unreadable = (status: string) => ({
    statuses: parsed.commands.map(
      (command): RefStatus => ({
        kind: "ng",
        ref: command.ref,
        reason: "unpacker error",
      }),
    ),
    unpackStatus: status,
  });
  if (!parsed.commands.every(isDelete)) {
    const headerStatus = packHeaderStatus(parsed.pack);
    if (headerStatus !== null) return unreadable(headerStatus);
  }
  const statuses: RefStatus[] = [];
  for (const command of parsed.commands) {
    try {
      statuses.push(
        await runCommand(repoStore, principal, repoId, command, parsed.pack),
      );
    } catch (err) {
      if (err instanceof UnreadablePackError) return unreadable(err.status);
      throw err;
    }
  }
  return { statuses, unpackStatus: "ok" };
}

async function writeReport(
  writer: WritableStreamDefaultWriter<Uint8Array>,
  unpackStatus: string,
  statuses: readonly RefStatus[],
): Promise<void> {
  await writePktLine(writer, `unpack ${unpackStatus}\n`);
  for (const status of statuses) {
    if (status.kind === "ok") {
      await writePktLine(writer, `ok ${status.ref}\n`);
    } else {
      await writePktLine(writer, `ng ${status.ref} ${status.reason}\n`);
    }
  }
  await writeFlush(writer);
}

export async function handleReceivePack(
  repoStore: RepoStore,
  principal: Principal,
  repoId: RepoId,
  request: Request,
): Promise<Response> {
  const body = new Uint8Array(await request.arrayBuffer());
  const parsed = parseRequestBody(body);
  const { statuses, unpackStatus } = await runCommands(
    repoStore,
    principal,
    repoId,
    parsed,
  );

  const stream = new ReadableStream<Uint8Array>({
    async start(controller) {
      const sink = new WritableStream<Uint8Array>({
        write(chunk) {
          controller.enqueue(chunk);
        },
      });
      const writer = sink.getWriter();
      try {
        await writeReport(writer, unpackStatus, statuses);
        await writer.close();
        controller.close();
      } catch (cause) {
        await writer.abort(cause).catch(() => undefined);
        controller.error(cause);
      }
    },
  });

  return new Response(stream, {
    status: 200,
    headers: { "content-type": RECEIVE_PACK_CONTENT_TYPE },
  });
}
