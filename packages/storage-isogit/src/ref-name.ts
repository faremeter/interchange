// The ref names isomorphic-git's `writeRef` rejects: `..`, `//`, a leading
// or trailing `.` or `/`, a component that starts or ends with `.` or ends
// in `.lock`, `@{`, a bare `@`, control characters and spaces, and any of
// `~^:?*[\`. `git check-ref-format` rejects a `.` only at the end of the
// whole name, so it accepts `refs/heads/a./b`, which this rejects. A name
// without a `/` passes, so a caller that needs a ref under `refs/` checks
// that itself.
//
// Adapted from is-git-ref-name-valid, by way of isomorphic-git.
// SPDX-License-Identifier: MIT
// Copyright © Vincent Weevers
// Copyright 2017-2023 the 'isomorphic-git' authors
const BAD_REF_NAME = /(^|[/.])([/.]|$)|^@$|@\{|[~^:?*[\\]|\.lock(\/|$)/;

export function isValidRefName(ref: string): boolean {
  if (BAD_REF_NAME.test(ref)) return false;
  for (const char of ref) {
    const code = char.charCodeAt(0);
    if (code <= 0x20 || code === 0x7f) return false;
  }
  return true;
}
