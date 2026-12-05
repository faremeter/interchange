/**
 * `true` when `A` and `B` are the same type. Mutual assignability is not
 * enough: it accepts a type with an extra optional field, so a field added
 * to one side only would pass. One difference is not seen: `a?: T` and
 * `a?: T | undefined` count as the same type, although they differ under
 * `exactOptionalPropertyTypes`.
 */
export type AssertEqual<A, B> =
  (<T>() => T extends A ? 1 : 2) extends <T>() => T extends B ? 1 : 2
    ? true
    : false;

/**
 * `true` when every `Source` value passes as `Read` and `Read` names no field
 * that `Source` lacks. Assignability alone accepts a source without an
 * optional field, so a renamed optional field would pass: the source keeps
 * the old name, and the reader looks for the new one and always finds it
 * absent.
 */
export type AssertReadsSource<Source, Read> = [Source] extends [Read]
  ? [Exclude<keyof Read, keyof Source>] extends [never]
    ? true
    : false
  : false;
