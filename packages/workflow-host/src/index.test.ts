import { describe, expect, test } from "bun:test";

import { StandbyNotIdleError, StandbyRefusedError } from "./index";

describe("package entry", () => {
  test("exports StandbyNotIdleError as a standby refusal that keeps quietForMs", () => {
    const err = new StandbyNotIdleError(1500);
    expect(err).toBeInstanceOf(StandbyRefusedError);
    expect(err).toBeInstanceOf(StandbyNotIdleError);
    expect(err.name).toBe("StandbyNotIdleError");
    expect(err.quietForMs).toBe(1500);
  });
});
