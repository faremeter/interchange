// Run `task` on each item, at most `limit` at once. A failure stops new
// tasks, and the first failure is thrown only once the tasks in flight
// settle, so a caller's cleanup does not race them.
export async function forEachConcurrently<T>(
  items: readonly T[],
  limit: number,
  task: (item: T) => Promise<void>,
): Promise<void> {
  let next = 0;
  let failure: { cause: unknown } | undefined;
  const worker = async () => {
    while (failure === undefined && next < items.length) {
      const item = items[next++];
      if (item === undefined) continue;
      try {
        await task(item);
      } catch (cause) {
        failure ??= { cause };
      }
    }
  };
  await Promise.all(
    Array.from({ length: Math.min(limit, items.length) }, worker),
  );
  if (failure !== undefined) throw failure.cause;
}
