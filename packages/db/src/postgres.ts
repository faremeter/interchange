// @intx/db/postgres -- the postgres-js database client factory. Kept off the
// package root so hosts using another Postgres driver (e.g. pglite or a
// Workers binding) can import the stores and schema without loading `postgres`.

export {
  createDB,
  type AnyPgDatabase,
  type DB,
  type DBExecutor,
} from "./client";
export type { DBConfig } from "./config";
