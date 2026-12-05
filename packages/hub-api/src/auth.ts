import { betterAuth } from "better-auth";
import { drizzleAdapter } from "better-auth/adapters/drizzle";

import type { DB } from "@intx/db";

export interface CreateAuthOpts {
  readonly secret: string;
  readonly google?: {
    readonly clientId: string;
    readonly clientSecret: string;
  };
}

export function createAuth(
  db: DB["db"],
  baseURL: string,
  opts: CreateAuthOpts,
) {
  if (opts.secret.trim() === "") {
    throw new Error("createAuth: secret must be a non-empty string");
  }
  if (
    opts.google !== undefined &&
    (opts.google.clientId.trim() === "" ||
      opts.google.clientSecret.trim() === "")
  ) {
    throw new Error(
      "createAuth: google.clientId and google.clientSecret must both be non-empty strings",
    );
  }
  return betterAuth({
    secret: opts.secret,
    baseURL,
    database: drizzleAdapter(db, { provider: "pg" }),
    emailAndPassword: {
      enabled: true,
    },
    ...(opts.google !== undefined
      ? {
          socialProviders: {
            google: {
              clientId: opts.google.clientId,
              clientSecret: opts.google.clientSecret,
            },
          },
        }
      : {}),
  });
}

export type Auth = ReturnType<typeof createAuth>;
