// Minimal hand-rolled declarations for npm-team packages that ship no
// @types and no first-party TypeScript definitions. We declare only the
// surface this package actually consumes; broader coverage belongs
// upstream.

declare module "npm-pick-manifest" {
  interface Packument {
    name: string;
    "dist-tags"?: Record<string, string>;
    versions: Record<string, unknown>;
  }

  interface PickManifestOptions {
    defaultTag?: string;
    before?: string | Date;
    nodeVersion?: string;
    includeStaged?: boolean;
  }

  // The version entry as the packument holds it, which a registry served.
  function pickManifest(
    packument: Packument,
    wanted: string,
    opts?: PickManifestOptions,
  ): unknown;

  export = pickManifest;
}
