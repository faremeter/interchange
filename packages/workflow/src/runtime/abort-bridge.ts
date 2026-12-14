/**
 * Run `onAbort` when `outer` aborts, including when it already has.
 *
 * Detach when the guarded work ends if the outer signal can outlive it.
 * A once-only listener stays registered until the signal fires.
 */
export function bridgeAbort(
  outer: AbortSignal,
  onAbort: () => void,
): () => void {
  if (outer.aborted) {
    onAbort();
    return () => {
      /* nothing was attached */
    };
  }
  outer.addEventListener("abort", onAbort, { once: true });
  return () => {
    outer.removeEventListener("abort", onAbort);
  };
}
