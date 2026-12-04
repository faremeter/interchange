// Pure POSIX path helpers.
//
// Portable code cannot import `node:path`: a browser bundler stubs it or
// replaces it with a polyfill whose `resolve` calls `process.cwd()`
// unguarded. These helpers work on
// `/`-separated strings only and never consult a working directory: a relative
// path stays relative, and `resolve` roots it at `/`.

/**
 * Collapse `//`, drop `.` segments and resolve `..` segments. A path that
 * starts with `/` stays absolute, and `..` above the root is dropped. A
 * relative path keeps its leading `..` segments. A trailing `/` is dropped.
 * An empty relative result is `.`.
 */
export function normalize(filepath: string): string {
  const absolute = filepath.startsWith("/");
  const segments: string[] = [];
  for (const segment of filepath.split("/")) {
    if (segment === "" || segment === ".") {
      continue;
    }
    if (segment === "..") {
      if (segments.length > 0 && segments.at(-1) !== "..") {
        segments.pop();
      } else if (!absolute) {
        segments.push(segment);
      }
      continue;
    }
    segments.push(segment);
  }

  if (absolute) {
    return segments.length === 0 ? "/" : `/${segments.join("/")}`;
  }
  return segments.length === 0 ? "." : segments.join("/");
}

/** `filepath` as an absolute path, rooting a relative path at `/`. */
export function resolve(filepath: string): string {
  return normalize(filepath.startsWith("/") ? filepath : `/${filepath}`);
}

/** Join `parts` with `/` and normalize the result. */
export function join(...parts: string[]): string {
  if (parts.length === 0) {
    return ".";
  }
  return normalize(parts.join("/"));
}

/**
 * `filepath` without its last segment. Unlike `normalize`, it keeps `..` and
 * `.` segments, so a filesystem that follows a symlink before `..` finds the
 * same directory it found for `filepath`. The parent of `/` is `/`, and of a
 * single relative segment is `.`.
 */
export function dirname(filepath: string): string {
  const trimmed = filepath.replace(/\/+$/, "");
  if (trimmed === "") {
    return filepath.startsWith("/") ? "/" : ".";
  }
  const slash = trimmed.lastIndexOf("/");
  if (slash === -1) {
    return ".";
  }
  const parent = trimmed.slice(0, slash).replace(/\/+$/, "");
  return parent === "" ? "/" : parent;
}

/** The relative path from `from` to `to`, both resolved first. */
export function relative(from: string, to: string): string {
  const fromSegments = resolve(from).split("/").filter(Boolean);
  const toSegments = resolve(to).split("/").filter(Boolean);
  let shared = 0;
  while (
    shared < fromSegments.length &&
    shared < toSegments.length &&
    fromSegments[shared] === toSegments[shared]
  ) {
    shared += 1;
  }
  return [
    ...fromSegments.slice(shared).map(() => ".."),
    ...toSegments.slice(shared),
  ].join("/");
}
