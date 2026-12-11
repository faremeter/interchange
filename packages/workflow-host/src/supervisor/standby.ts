import type { ControlPayload } from "../ipc/control-payloads";

export type ParkedCorrelations = Extract<
  ControlPayload,
  { type: "parked-correlations.response" }
>["data"]["parked"];

// A child's quiet answer, with how many writes it had asked for when the
// answer arrived: a later write means it is working again.
export type QuietAnswer = Extract<
  ControlPayload,
  { type: "quiet.response" }
>["data"] & { writes: number };
