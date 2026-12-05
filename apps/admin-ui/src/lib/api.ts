import { createBrowserTransport } from "@intx/hub-client";

const transport = createBrowserTransport();

export function api<T>(
  method: string,
  path: string,
  body?: unknown,
): Promise<T> {
  return transport.fetch<T>(method, path, body);
}

// Note: EventSource error events carry no HTTP status or message — `e` is an
// opaque Event object. Do not expect to extract error details from it.
export function openStream(
  path: string,
  onEvent: (event: unknown) => void,
  opts?: { eventName?: string; onError?: (e: Event) => void },
): () => void {
  const es = new EventSource(path);
  const handler = (e: MessageEvent) => {
    try {
      onEvent(JSON.parse(e.data));
    } catch {
      // malformed event, ignore
    }
  };
  if (opts?.eventName) {
    es.addEventListener(opts.eventName, handler);
  } else {
    es.onmessage = handler;
  }
  if (opts?.onError) es.onerror = opts.onError;
  return () => es.close();
}
