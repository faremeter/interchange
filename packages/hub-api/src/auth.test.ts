import { describe, expect, test } from "bun:test";

import type { DB } from "@intx/db";

import { createAuth } from "./auth";

// eslint-disable-next-line @typescript-eslint/no-unsafe-type-assertion -- createAuth validates opts before touching db
const stubDb = {} as DB["db"];

describe("createAuth", () => {
  test("rejects an empty or whitespace secret", () => {
    expect(() =>
      createAuth(stubDb, "http://localhost:3000", { secret: "" }),
    ).toThrow(/secret must be a non-empty string/);
    expect(() =>
      createAuth(stubDb, "http://localhost:3000", { secret: "   " }),
    ).toThrow(/secret must be a non-empty string/);
  });

  test("rejects partial Google OAuth credentials", () => {
    expect(() =>
      createAuth(stubDb, "http://localhost:3000", {
        secret: "0".repeat(64),
        google: { clientId: "id", clientSecret: "" },
      }),
    ).toThrow(/google\.clientId and google\.clientSecret/);
    expect(() =>
      createAuth(stubDb, "http://localhost:3000", {
        secret: "0".repeat(64),
        google: { clientId: "   ", clientSecret: "sec" },
      }),
    ).toThrow(/google\.clientId and google\.clientSecret/);
  });
});
