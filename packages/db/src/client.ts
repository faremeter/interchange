import { type } from "arktype";
import { drizzle } from "drizzle-orm/postgres-js";

import { DBConfig } from "./config";
import { createConnection } from "./connection";
import * as schema from "./schema";
import type { AnyPgDatabase, DB, DBExecutor } from "./types";

export type { AnyPgDatabase, DB, DBExecutor };

export function createDB(raw: unknown) {
  const config = DBConfig(raw);
  if (config instanceof type.errors) {
    throw new Error(`Invalid database config: ${config.summary}`);
  }

  const sql = createConnection(config);
  const db = drizzle(sql, { schema });

  return {
    db,
    transaction: db.transaction.bind(db),
    close: () => sql.end(),
  };
}

// `createDB` returns the concrete postgres-js handle so its own callers keep
// the driver's precise result types (e.g. a typed `db.execute`). This assures
// at the definition site that the concrete handle still satisfies `DB`, the
// driver-agnostic contract the stores consume.
const _createDBReturnsDB: (raw: unknown) => DB = createDB;
void _createDBReturnsDB;
