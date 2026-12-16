// DB-side test harness primitives shared across the `tests/` tree.
//
// This module resolves the postgres connection a test should use by
// reading the repo's `.env` + `.env.migrate` directly (the migration
// role, which owns DDL and can create/drop schemas), and provides the
// per-test schema-name generator. Higher-level harness lifecycle
// helpers build on these.

import { existsSync } from "node:fs";
import path from "node:path";

import { createDB, type DBConfig } from "@intx/db/postgres";
import { dropSchema, runMigrations } from "@intx/db/migrate";
import { sql } from "drizzle-orm";

import { REPO_ROOT, optionalKey, parseEnvFileSync, requireKey } from "./env";
import { quoteIdent } from "./grants";

/**
 * Returns true when the repo has the `.env` files this harness reads:
 * `.env` (connection host/port/database) and `.env.migrate` (the
 * migration role). A suite uses this so a fresh checkout without a
 * configured database can still run `make all`: the DB-dependent tests
 * skip instead of failing.
 *
 * Apply it in one of two shapes. A skip must gate every place that
 * reaches the database, and the two shapes cover the two places a hook
 * can live:
 *
 *   1. Wrap the suite in `describe.skipIf(!harnessDbEnvAvailable())(...)`
 *      and keep the DB-touching `beforeAll`/`beforeEach` inside that
 *      `describe`. `skipIf` skips the hooks together with the bodies.
 *
 *   2. For a setup hook at file scope (column 0, outside any
 *      `describe`), open the hook with
 *      `if (!harnessDbEnvAvailable()) return;`. A file-scope `beforeAll`
 *      runs even when `describe.skipIf` skips the bodies, so the
 *      `describe` guard alone does not cover it; the early return does.
 *
 * Absence-only: a file that exists but lacks a required key still
 * surfaces a loud error from `loadHarnessDbConfig`. The gate is
 * specifically for the "no database env at all" case.
 */
export function harnessDbEnvAvailable(): boolean {
  return (
    existsSync(path.join(REPO_ROOT, ".env")) &&
    existsSync(path.join(REPO_ROOT, ".env.migrate"))
  );
}

/**
 * Returns true when the repo additionally has `.env.hub`, the file carrying
 * the hub role. Anything that reads that role gates on this rather than on
 * `harnessDbEnvAvailable`, which knows only about the connection settings and
 * the migration role.
 *
 * The distinction matters in a fresh worktree, where the env files are absent
 * because they are gitignored: gating on the narrower predicate lets a suite
 * run and then fail on a missing key, which is the loud-error case this gate
 * exists to avoid.
 */
export function harnessHubEnvAvailable(): boolean {
  return (
    harnessDbEnvAvailable() && existsSync(path.join(REPO_ROOT, ".env.hub"))
  );
}

/**
 * Read the repo's `.env` + `.env.migrate` and surface the migration
 * user's credentials. The migration user is what the harnesses use to
 * create schemas and apply DDL; a spawned hub still runs as the hub
 * user (loaded separately).
 */
export function loadHarnessDbConfig(): DBConfig {
  // Synchronous reader for the test bootstrap; the synchronous I/O is
  // tolerable because this runs once per test file.
  const shared = parseEnvFileSync(path.join(REPO_ROOT, ".env"));
  const migrate = parseEnvFileSync(path.join(REPO_ROOT, ".env.migrate"));
  const merged = { ...shared, ...migrate };
  return {
    host: requireKey(merged, "DB_HOST", ".env"),
    port: Number(requireKey(merged, "DB_PORT", ".env")),
    user: requireKey(merged, "DB_USER", ".env.migrate"),
    password: optionalKey(merged, "DB_PASSWORD"),
    database: requireKey(merged, "DB_NAME", ".env"),
  };
}

export function randomSchemaName(): string {
  // Postgres schema names allowed by our identifier quoter are
  // permissive, but we keep this conservative for diagnostics.
  const rand = Math.random().toString(36).slice(2, 10);
  return `t_${Date.now().toString(36)}_${rand}`;
}

/**
 * A migrated, isolated postgres schema with a drizzle client bound to
 * it, for tests that exercise real query behaviour instead of mocking
 * the drizzle client.
 *
 * Lifecycle: `createTestDb` migrates a fresh schema once; `reset`
 * truncates every table between cases so each test starts empty;
 * `close` drops the schema and ends the connection. The client
 * connects as the migration role (which owns the schema), so no
 * grants are needed and no hub subprocess is involved.
 */
export type TestDb = {
  // The harness always builds a postgres-js database, so pin `db` to the
  // concrete type `createDB` returns rather than the driver-agnostic `DB["db"]`.
  // That keeps raw `db.execute` results typed for the postgres-only tests that
  // read rows off `pg_*` queries.
  db: ReturnType<typeof createDB>["db"];
  schema: string;
  reset: () => Promise<void>;
  close: () => Promise<void>;
};

const RESET_DEADLOCK_ATTEMPTS = 5;

// Postgres reports a deadlock with SQLSTATE 40P01. The driver error is the
// cause of the query error drizzle throws.
function isDeadlock(err: unknown): boolean {
  for (let e: unknown = err; e instanceof Error; e = e.cause)
    if ("code" in e && e.code === "40P01") return true;
  return false;
}

export async function createTestDb(): Promise<TestDb> {
  const config = loadHarnessDbConfig();
  const schema = randomSchemaName();
  await runMigrations(config, { schema });
  const handle = createDB({ ...config, schema });
  const db = handle.db;

  const reset = async (): Promise<void> => {
    const rows = await db.execute(
      sql`SELECT tablename FROM pg_tables WHERE schemaname = ${schema}`,
    );
    const targets: string[] = [];
    for (const row of rows) {
      const name = row["tablename"];
      if (typeof name !== "string") {
        throw new Error(
          `createTestDb.reset: unexpected pg_tables row: ${JSON.stringify(row)}`,
        );
      }
      targets.push(`${quoteIdent(schema)}.${quoteIdent(name)}`);
    }
    if (targets.length === 0) return;
    const truncate = sql.raw(
      `TRUNCATE ${targets.join(", ")} RESTART IDENTITY CASCADE`,
    );
    // A test resets while the services it started still read these tables,
    // and the TRUNCATE can deadlock with one of those reads. Postgres rolls
    // the TRUNCATE back whole, so it is retried.
    for (let attempt = 1; ; attempt += 1) {
      try {
        await db.execute(truncate);
        return;
      } catch (err) {
        if (attempt >= RESET_DEADLOCK_ATTEMPTS || !isDeadlock(err)) throw err;
      }
    }
  };

  const close = async (): Promise<void> => {
    await handle.close();
    await dropSchema(config, { schema });
  };

  return { db, schema, reset, close };
}
