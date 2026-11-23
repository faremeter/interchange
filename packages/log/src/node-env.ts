// Whether NODE_ENV names production. A host without `process`, or whose
// `process` has no `env`, has no NODE_ENV, so it counts as development. The
// read is the one expression `process.env.NODE_ENV`, so a bundler that
// defines it replaces the read, on a host without `process` too.
export function isProductionNodeEnv(): boolean {
  try {
    return process.env.NODE_ENV === "production";
  } catch {
    return false;
  }
}
