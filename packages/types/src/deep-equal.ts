// Portable structural equality for grant records and similar JS values:
// compares primitives (via Object.is), prototypes, arrays (including sparse
// slots), plain and boxed objects, Date, RegExp (including lastIndex), Error
// (name, message, cause), ArrayBuffer/ArrayBufferView, Map, Set, own
// enumerable string and symbol properties, and cyclic graphs. Does not aim
// for full `node:util` `isDeepStrictEqual` parity on types callers do not
// compare (such as WeakMap, URL, or AggregateError.errors).

function isIndexKey(key: string | symbol, length: number): boolean {
  if (typeof key !== "string" || key.length === 0) return false;
  const idx = Number(key);
  return (
    Number.isInteger(idx) && idx >= 0 && idx < length && String(idx) === key
  );
}

function ownEnumerableKeys(
  obj: object,
  skipIndexLength?: number,
): (string | symbol)[] {
  const keys: (string | symbol)[] = [];
  for (const key of Object.keys(obj)) {
    if (skipIndexLength !== undefined && isIndexKey(key, skipIndexLength)) {
      continue;
    }
    keys.push(key);
  }
  for (const sym of Object.getOwnPropertySymbols(obj)) {
    if (Object.prototype.propertyIsEnumerable.call(obj, sym)) {
      keys.push(sym);
    }
  }
  return keys;
}

// Probe internal slots via each prototype's `valueOf` so a plain object with
// `[Symbol.toStringTag]` cannot spoof a boxed primitive.
function boxedPrimitiveValue(
  value: object,
): { readonly ok: true; readonly value: unknown } | { readonly ok: false } {
  try {
    return { ok: true, value: Number.prototype.valueOf.call(value) };
  } catch {
    // not a boxed Number
  }
  try {
    return { ok: true, value: String.prototype.valueOf.call(value) };
  } catch {
    // not a boxed String
  }
  try {
    return { ok: true, value: Boolean.prototype.valueOf.call(value) };
  } catch {
    // not a boxed Boolean
  }
  try {
    return { ok: true, value: BigInt.prototype.valueOf.call(value) };
  } catch {
    // not a boxed BigInt
  }
  try {
    return { ok: true, value: Symbol.prototype.valueOf.call(value) };
  } catch {
    // not a boxed Symbol
  }
  return { ok: false };
}

function equalBytes(left: Uint8Array, right: Uint8Array): boolean {
  if (left.byteLength !== right.byteLength) return false;
  for (let i = 0; i < left.byteLength; i += 1) {
    if (left[i] !== right[i]) return false;
  }
  return true;
}

function deepStrictEqualInner(
  left: unknown,
  right: unknown,
  leftToRight: Map<object, object>,
  rightToLeft: Map<object, object>,
): boolean {
  if (Object.is(left, right)) return true;
  if (
    typeof left !== "object" ||
    left === null ||
    typeof right !== "object" ||
    right === null
  ) {
    return false;
  }

  const leftProto: unknown = Object.getPrototypeOf(left);
  const rightProto: unknown = Object.getPrototypeOf(right);
  if (leftProto !== rightProto) return false;

  // Enforce a 1-to-1 pairing along the active cycle stack so a 1-cycle does
  // not match a 2-cycle.
  const mappedRight = leftToRight.get(left);
  if (mappedRight !== undefined) return mappedRight === right;
  if (rightToLeft.has(right)) return false;

  leftToRight.set(left, right);
  rightToLeft.set(right, left);

  try {
    let skipIndexLength: number | undefined;
    const leftIsArray = Array.isArray(left);
    if (leftIsArray !== Array.isArray(right)) return false;
    if (leftIsArray && Array.isArray(right)) {
      if (left.length !== right.length) return false;
      for (let i = 0; i < left.length; i += 1) {
        if (Object.hasOwn(left, i) !== Object.hasOwn(right, i)) return false;
        if (
          !deepStrictEqualInner(left[i], right[i], leftToRight, rightToLeft)
        ) {
          return false;
        }
      }
      skipIndexLength = left.length;
    } else if (left instanceof Date || right instanceof Date) {
      if (!(left instanceof Date && right instanceof Date)) return false;
      if (!Object.is(left.getTime(), right.getTime())) return false;
    } else if (left instanceof RegExp || right instanceof RegExp) {
      if (!(left instanceof RegExp && right instanceof RegExp)) return false;
      if (
        left.source !== right.source ||
        left.flags !== right.flags ||
        left.lastIndex !== right.lastIndex
      ) {
        return false;
      }
    } else if (left instanceof ArrayBuffer || right instanceof ArrayBuffer) {
      if (!(left instanceof ArrayBuffer && right instanceof ArrayBuffer)) {
        return false;
      }
      if (!equalBytes(new Uint8Array(left), new Uint8Array(right))) {
        return false;
      }
    } else if (
      typeof SharedArrayBuffer !== "undefined" &&
      (left instanceof SharedArrayBuffer || right instanceof SharedArrayBuffer)
    ) {
      if (
        !(
          left instanceof SharedArrayBuffer &&
          right instanceof SharedArrayBuffer
        )
      ) {
        return false;
      }
      if (!equalBytes(new Uint8Array(left), new Uint8Array(right))) {
        return false;
      }
    } else if (ArrayBuffer.isView(left) || ArrayBuffer.isView(right)) {
      if (!(ArrayBuffer.isView(left) && ArrayBuffer.isView(right))) {
        return false;
      }
      const leftBytes = new Uint8Array(
        left.buffer,
        left.byteOffset,
        left.byteLength,
      );
      const rightBytes = new Uint8Array(
        right.buffer,
        right.byteOffset,
        right.byteLength,
      );
      if (!equalBytes(leftBytes, rightBytes)) return false;
      if ("length" in left && typeof left.length === "number") {
        skipIndexLength = left.length;
      }
    } else if (left instanceof Error || right instanceof Error) {
      if (!(left instanceof Error && right instanceof Error)) return false;
      if (left.name !== right.name || left.message !== right.message) {
        return false;
      }
      const leftHasCause = Object.hasOwn(left, "cause");
      const rightHasCause = Object.hasOwn(right, "cause");
      if (leftHasCause !== rightHasCause) return false;
      if (
        leftHasCause &&
        !deepStrictEqualInner(left.cause, right.cause, leftToRight, rightToLeft)
      ) {
        return false;
      }
    } else {
      const leftBoxed = boxedPrimitiveValue(left);
      const rightBoxed = boxedPrimitiveValue(right);
      if (leftBoxed.ok || rightBoxed.ok) {
        if (!(leftBoxed.ok && rightBoxed.ok)) return false;
        if (!Object.is(leftBoxed.value, rightBoxed.value)) return false;
      } else if (left instanceof Map || right instanceof Map) {
        if (!(left instanceof Map && right instanceof Map)) return false;
        if (left.size !== right.size) return false;
        const unmatchedRight: [unknown, unknown][] = [...right];
        for (const [k, v] of left) {
          const idx = unmatchedRight.findIndex(
            ([rk, rv]) =>
              deepStrictEqualInner(k, rk, leftToRight, rightToLeft) &&
              deepStrictEqualInner(v, rv, leftToRight, rightToLeft),
          );
          if (idx === -1) return false;
          unmatchedRight.splice(idx, 1);
        }
      } else if (left instanceof Set || right instanceof Set) {
        if (!(left instanceof Set && right instanceof Set)) return false;
        if (left.size !== right.size) return false;
        const unmatchedRight: unknown[] = [...right];
        for (const v of left) {
          const idx = unmatchedRight.findIndex((rv) =>
            deepStrictEqualInner(v, rv, leftToRight, rightToLeft),
          );
          if (idx === -1) return false;
          unmatchedRight.splice(idx, 1);
        }
      }
    }

    const leftKeys = ownEnumerableKeys(left, skipIndexLength);
    const rightKeys = ownEnumerableKeys(right, skipIndexLength);
    if (leftKeys.length !== rightKeys.length) return false;
    for (const key of leftKeys) {
      if (!Object.prototype.propertyIsEnumerable.call(right, key)) return false;
      if (
        !deepStrictEqualInner(
          Reflect.get(left, key),
          Reflect.get(right, key),
          leftToRight,
          rightToLeft,
        )
      ) {
        return false;
      }
    }
    return true;
  } finally {
    leftToRight.delete(left);
    rightToLeft.delete(right);
  }
}

export function deepStrictEqual(left: unknown, right: unknown): boolean {
  return deepStrictEqualInner(left, right, new Map(), new Map());
}
