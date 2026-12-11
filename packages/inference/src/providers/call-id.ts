/**
 * A tool call id for a call whose wire format carries none. Stored turns
 * keep the id, and later requests of the same conversation look calls up by
 * it, so it must not repeat across requests the way a block index does. The
 * form, `call_` and 32 hex digits, fits every provider's id rules.
 */
export function synthesizeCallId(): string {
  return `call_${crypto.randomUUID().replaceAll("-", "")}`;
}
