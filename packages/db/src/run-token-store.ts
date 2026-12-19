import {
  and,
  asc,
  eq,
  inArray,
  isNotNull,
  isNull,
  notInArray,
  or,
} from "drizzle-orm";

import { sha256 } from "@intx/crypto";
import { actionConsumer, toolConsumer } from "@intx/authz";
import { runTokenAad, type CredentialCipher } from "@intx/types";
import {
  generateBearerSecret,
  generateId,
  RUN_TOKEN_PREFIX,
} from "@intx/hub-common";

import type { DB, DBExecutor } from "./client";
import { principal } from "./schema/principals";
import { runToken } from "./schema/run-tokens";
import { sidecar } from "./schema/sidecar";
import { sidecarAllocation } from "./schema/sidecar-allocation";
import { workflowRun } from "./schema/workflow-run";

type DBHandle = DB["db"];

const SEALED_TOKEN_COLUMN = "sealed_token";

/**
 * Whether `value` names a workflow consumer that can hold a run token: a tool
 * package or an action handler, in the identity form the credential-use gate
 * and the `{tool}` grant condition use.
 */
function isRunTokenConsumer(value: string): boolean {
  return [toolConsumer(""), actionConsumer("")].some(
    (prefix) => value.startsWith(prefix) && value.length > prefix.length,
  );
}

/** A run token as the authentication lookup sees it; never the secret. */
export type RunTokenRow = {
  id: string;
  principalId: string;
  /** The tenant of the token's principal, the tenant the token belongs to. */
  tenantId: string;
  consumer: string;
};

/** A run token unsealed for delivery to the run's sidecar. */
export type RunTokenDelivery = {
  id: string;
  consumer: string;
  token: string;
};

/**
 * Delete every token the principals hold, so no sealed secret outlives the
 * run that could use it. Needs no cipher, so a path that deactivates run
 * principals calls it in the same transaction.
 */
export async function deleteRunTokensForPrincipals(
  tx: DBExecutor,
  principalIds: readonly string[],
): Promise<void> {
  if (principalIds.length === 0) return;
  await tx
    .delete(runToken)
    .where(inArray(runToken.principalId, [...principalIds]));
}

async function dropRunTokenSecretsOfDeployments(
  tx: DBExecutor,
  anchorRunIds: readonly string[],
): Promise<void> {
  await tx
    .update(runToken)
    .set({ tokenHashSha256: null, sealedToken: null })
    .where(
      inArray(
        runToken.principalId,
        tx
          .select({ id: principal.id })
          .from(principal)
          .innerJoin(
            workflowRun,
            and(
              eq(workflowRun.id, principal.refId),
              eq(workflowRun.tenantId, principal.tenantId),
            ),
          )
          .where(
            and(
              eq(principal.kind, "workflow"),
              inArray(workflowRun.anchorRunId, [...anchorRunIds]),
            ),
          ),
      ),
    );
}

/**
 * Drop the secret of every token the deployment's runs hold, so a copy that
 * was sent them can no longer use them. Each token gets a new secret when it
 * is next delivered. Needs no cipher, so the transaction that moves the
 * deployment calls it.
 */
export async function dropDeploymentRunTokenSecrets(
  tx: DBExecutor,
  anchorRunId: string,
): Promise<void> {
  await dropRunTokenSecretsOfDeployments(tx, [anchorRunId]);
}

/**
 * Drop the token secrets of every deployment on a registered sidecar that is
 * being revoked or unregistered, as `dropDeploymentRunTokenSecrets` does for
 * one that moves. The caller must have recorded that first, under the
 * sidecar's row lock. Locking the work here waits for any delivery minting
 * under `readRunPlacement`'s lock, and a later one sees the record.
 */
export async function dropSidecarRunTokenSecrets(
  tx: DBExecutor,
  sidecarId: string,
): Promise<void> {
  const work = await tx
    .select({ anchorRunId: sidecarAllocation.anchorRunId })
    .from(sidecarAllocation)
    .where(
      and(
        eq(sidecarAllocation.sidecarId, sidecarId),
        notInArray(sidecarAllocation.status, ["released", "failed"]),
      ),
    )
    .for("update");
  if (work.length === 0) return;
  await dropRunTokenSecretsOfDeployments(
    tx,
    work.map(({ anchorRunId }) => anchorRunId),
  );
}

/**
 * The tenant of `runId` and the sidecar it runs on, while its deployment is
 * allocated at `placement`; null when the run is not placed there. With
 * `lock`, for a delivery that mints a new secret, the allocation stays
 * locked for share until the transaction ends, and a registered sidecar that
 * was revoked or unregistered does not count. A move or revocation that drops
 * the run's secrets locks that row first, so a secret minted under the lock
 * lands wholly before the drop or sees that the run left or its sidecar may
 * not have it.
 */
export async function readRunPlacement(
  executor: DBExecutor,
  runId: string,
  placement: { readonly allocationId: string; readonly generation: number },
  { lock = false }: { readonly lock?: boolean } = {},
): Promise<{
  readonly tenantId: string;
  readonly sidecarId: string | null;
} | null> {
  const query = executor
    .select({
      tenantId: workflowRun.tenantId,
      sidecarId: sidecarAllocation.sidecarId,
    })
    .from(sidecarAllocation)
    .innerJoin(
      workflowRun,
      eq(workflowRun.anchorRunId, sidecarAllocation.anchorRunId),
    )
    .where(
      and(
        eq(workflowRun.id, runId),
        eq(sidecarAllocation.id, placement.allocationId),
        eq(sidecarAllocation.generation, placement.generation),
        eq(sidecarAllocation.status, "allocated"),
      ),
    );
  if (!lock) return (await query)[0] ?? null;
  const [row] = await query.for("share", { of: sidecarAllocation });
  if (row === undefined) return null;
  if (row.sidecarId === null) return row;
  // Its own statement, so it sees a revocation that committed while the lock
  // was awaited: revoking only locks the allocation, which the read above
  // then returns as it was.
  const [revoked] = await executor
    .select({ id: sidecar.id })
    .from(sidecar)
    .where(
      and(
        eq(sidecar.id, row.sidecarId),
        isNotNull(sidecar.custodianTenantId),
        or(
          isNotNull(sidecar.retiredAt),
          isNotNull(sidecar.reconnectWindowEndedAt),
        ),
      ),
    );
  return revoked === undefined ? row : null;
}

export type CreateRunTokenStoreDeps = {
  db: DBHandle;
  /**
   * Seals each token's plaintext at rest. Production supplies the credential
   * cipher under `CREDENTIAL_ENCRYPTION_KEY`; tests and local dev may supply
   * the noop cipher.
   */
  cipher: CredentialCipher;
};

/**
 * Store for the `run_token` table -- the bearers a workflow run's consumers
 * present to the hub REST API as the run principal.
 *
 * The store owns the token's whole secret lifecycle: it mints the plaintext,
 * stores its hash for lookup and a sealed copy for delivery, and unseals only
 * for delivery. No method other than `loadDelivery` returns a secret.
 */
export function createRunTokenStore({ db, cipher }: CreateRunTokenStoreDeps) {
  async function mintSecret(id: string) {
    const token = generateBearerSecret(RUN_TOKEN_PREFIX);
    return {
      token,
      tokenHashSha256: await sha256(token),
      sealedToken: await cipher.encrypt(
        token,
        runTokenAad(id, SEALED_TOKEN_COLUMN),
      ),
    };
  }

  function unseal(id: string, sealedToken: string): Promise<string> {
    return cipher.decrypt(sealedToken, runTokenAad(id, SEALED_TOKEN_COLUMN));
  }

  // Concurrent deliveries all deliver the secret the first of them minted.
  // Null once the token is gone with its principal.
  async function mintDroppedSecret(
    executor: DBExecutor,
    id: string,
  ): Promise<string | null> {
    const { token, ...secret } = await mintSecret(id);
    const [minted] = await executor
      .update(runToken)
      .set(secret)
      .where(and(eq(runToken.id, id), isNull(runToken.sealedToken)))
      .returning({ id: runToken.id });
    if (minted !== undefined) return token;
    const [current] = await executor
      .select({ sealedToken: runToken.sealedToken })
      .from(runToken)
      .where(eq(runToken.id, id));
    if (current === undefined) return null;
    if (current.sealedToken === null)
      throw new Error(
        `Run token ${id} lost its secret again while it was being delivered`,
      );
    return unseal(id, current.sealedToken);
  }

  return {
    /**
     * Mint a token for each consumer the principal does not hold one for yet.
     * A consumer that already has a token keeps it, so a retry or a race on
     * the same principal never replaces a token already delivered.
     */
    async mintIfAbsent(
      args: { principalId: string; consumers: readonly string[] },
      tx: DBExecutor,
    ): Promise<void> {
      for (const consumer of args.consumers) {
        if (!isRunTokenConsumer(consumer)) {
          throw new Error(
            `runTokenStore.mintIfAbsent: ${JSON.stringify(consumer)} is not a tool or action consumer`,
          );
        }
        const id = generateId("runToken");
        const { tokenHashSha256, sealedToken } = await mintSecret(id);
        await tx
          .insert(runToken)
          .values({
            id,
            principalId: args.principalId,
            consumer,
            tokenHashSha256,
            sealedToken,
          })
          .onConflictDoNothing({
            target: [runToken.principalId, runToken.consumer],
          });
      }
    },

    /** Find the token whose plaintext hashes to `tokenHash`. */
    async findByHash(tokenHash: Uint8Array): Promise<RunTokenRow | undefined> {
      const [row] = await db
        .select({
          id: runToken.id,
          principalId: runToken.principalId,
          tenantId: principal.tenantId,
          consumer: runToken.consumer,
        })
        .from(runToken)
        .innerJoin(principal, eq(principal.id, runToken.principalId))
        .where(eq(runToken.tokenHashSha256, tokenHash))
        .limit(1);
      return row;
    },

    /**
     * Unseal every token the principal holds, ordered by consumer, while
     * `placed` agrees the run is still where the delivery goes. A token whose
     * secret was dropped gets a new one first; `placed` is told so, since it
     * must then hold the placement until commit. See `readRunPlacement`.
     */
    async loadDelivery(
      principalId: string,
      executor: DBExecutor,
      placed: (forNewSecret: boolean) => Promise<boolean>,
    ): Promise<RunTokenDelivery[]> {
      const rows = await executor
        .select()
        .from(runToken)
        .where(eq(runToken.principalId, principalId))
        .orderBy(asc(runToken.consumer));
      if (rows.length === 0) return [];
      // Asked after the rows are read: a secret among them minted after the
      // run moved committed after the move, so this read sees the move.
      if (!(await placed(rows.some((row) => row.sealedToken === null))))
        return [];
      const delivery: RunTokenDelivery[] = [];
      for (const row of rows) {
        const token =
          row.sealedToken === null
            ? await mintDroppedSecret(executor, row.id)
            : await unseal(row.id, row.sealedToken);
        if (token !== null)
          delivery.push({ id: row.id, consumer: row.consumer, token });
      }
      return delivery;
    },
  };
}

export type RunTokenStore = ReturnType<typeof createRunTokenStore>;
