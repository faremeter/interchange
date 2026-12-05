import { betterAuth } from "better-auth";
import { drizzleAdapter } from "better-auth/adapters/drizzle";

import type { DB } from "@intx/db";

export interface CreateAuthOpts {
  readonly secret?: string;
  readonly google?: {
    readonly clientId?: string;
    readonly clientSecret?: string;
  };
}

export function createAuth(
  db: DB["db"],
  baseURL: string,
  opts: CreateAuthOpts = {},
) {
  return betterAuth({
    ...(opts.secret !== undefined ? { secret: opts.secret } : {}),
    baseURL,
    database: drizzleAdapter(db, { provider: "pg" }),
    emailAndPassword: {
      enabled: true,
    },
    socialProviders: {
      google: {
        clientId: opts.google?.clientId ?? "",
        clientSecret: opts.google?.clientSecret ?? "",
      },
    },
  });
}

export type Auth = ReturnType<typeof createAuth>;
