// A `doc` meta value documents a type in the API reference. arktype prints a
// `description` as the expected value of a validation error, so a type that
// validates client input carries its documentation in `doc`, which errors do
// not read. The hub serves `doc` as `description` in its OpenAPI document.
// A module that sets `doc` imports this module, so that the declaration is in
// scope in every project that compiles that module from source.
declare global {
  interface ArkEnv {
    meta(): { doc?: string };
  }
}

export {};
