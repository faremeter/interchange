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

/**
 * Run `onAbort` once when any of `sources` aborts. An absent source is
 * skipped, so an optional host stop can be passed as is.
 */
export function bridgeAborts(
  sources: readonly (AbortSignal | undefined)[],
  onAbort: () => void,
): () => void {
  let reacted = false;
  const react = (): void => {
    if (reacted) return;
    reacted = true;
    onAbort();
  };
  const detaches = sources.flatMap((source) =>
    source === undefined ? [] : [bridgeAbort(source, react)],
  );
  return () => {
    for (const detach of detaches) detach();
  };
}
