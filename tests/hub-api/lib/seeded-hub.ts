import { createDB, type DB } from "@intx/db/postgres";
import { dropSchema, runMigrations } from "@intx/db/migrate";
import {
  loadHarnessDbConfig,
  randomSchemaName,
} from "@intx/test-harness/db-harness";

import { startHub } from "./git-harness";

export type SeededHub<T> = {
  readonly db: DB["db"];
  readonly seeded: T;
  /** Stops the hub and drops its schema. */
  readonly stop: () => Promise<void>;
};

/**
 * Starts the production hub on a schema that `seed` filled first, for a test
 * of what the hub does with rows it finds when it starts.
 */
export async function startSeededHub<T>(
  seed: (db: DB["db"]) => Promise<T>,
): Promise<SeededHub<T>> {
  const config = loadHarnessDbConfig();
  const schema = randomSchemaName();
  await runMigrations(config, { schema });
  const { db, close } = createDB({ ...config, schema });
  let seeded: T;
  try {
    seeded = await seed(db);
  } catch (error) {
    await close();
    await dropSchema(config, { schema });
    throw error;
  }
  const hub = await startHub({ dbSchemaName: schema, migrated: true });
  return {
    db,
    seeded,
    stop: async () => {
      await hub.stop();
      await close();
    },
  };
}

/** Waits for a sweep the hub runs when it starts. */
export async function waitForSweep(
  done: () => Promise<boolean>,
  failure: string,
): Promise<void> {
  const deadline = Date.now() + 20_000;
  while (!(await done())) {
    if (Date.now() > deadline) throw new Error(failure);
    await new Promise((resolve) => setTimeout(resolve, 100));
  }
}
