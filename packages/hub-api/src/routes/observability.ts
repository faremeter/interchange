import { Hono } from "hono";
import { describeRoute } from "hono-openapi";
import { ErrorResponse } from "@intx/types";

import type { AppEnv } from "../context";
import { errorResponse } from "../error-response";
import { jsonResponse } from "../openapi";

// Every route here is a stub, so the metadata lists only the responses the
// routes give today. The agent routes mount under the agent-data prefix and
// share its grant check; the trace routes have their own.
const notImplemented = jsonResponse("Not implemented", ErrorResponse);

const agentStubResponses = {
  403: jsonResponse(
    "The caller lacks `read` on `agent-data:*`. No grant for this resource is minted today.",
    ErrorResponse,
  ),
  501: notImplemented,
};

const traceStubResponses = {
  403: jsonResponse(
    "The caller lacks `read` on `observability:*`. No grant for this resource is minted today.",
    ErrorResponse,
  ),
  501: notImplemented,
};

export function createObservabilityRoutes(): Hono<AppEnv> {
  const app = new Hono<AppEnv>();

  app.get(
    "/agents/:agentId/logs",
    describeRoute({
      tags: ["Observability"],
      summary: "Get agent logs",
      description:
        "Not implemented. Returns `501` with the code `not_implemented`. Planned: returns structured logs for an agent, filtered by level and time range.",
      parameters: [
        {
          name: "level",
          in: "query",
          schema: { type: "string", enum: ["debug", "info", "warn", "error"] },
        },
        { name: "startTime", in: "query", schema: { type: "string" } },
        { name: "endTime", in: "query", schema: { type: "string" } },
      ],
      responses: agentStubResponses,
    }),
    (c) => errorResponse(c, "not_implemented", "Not implemented"),
  );

  app.get(
    "/agents/:agentId/metrics",
    describeRoute({
      tags: ["Observability"],
      summary: "Get agent metrics",
      description:
        "Not implemented. Returns `501` with the code `not_implemented`. Planned: returns throughput, latency, error rates, token usage, and cost metrics.",
      responses: agentStubResponses,
    }),
    (c) => errorResponse(c, "not_implemented", "Not implemented"),
  );

  app.get(
    "/traces",
    describeRoute({
      tags: ["Observability"],
      summary: "Query distributed traces",
      description:
        "Not implemented. Returns `501` with the code `not_implemented`. Planned: searches the traces in the tenant, filtered by agent, session, time range, and trace ID.",
      parameters: [
        { name: "agentId", in: "query", schema: { type: "string" } },
        { name: "sessionId", in: "query", schema: { type: "string" } },
        { name: "traceId", in: "query", schema: { type: "string" } },
        { name: "startTime", in: "query", schema: { type: "string" } },
        { name: "endTime", in: "query", schema: { type: "string" } },
      ],
      responses: traceStubResponses,
    }),
    (c) => errorResponse(c, "not_implemented", "Not implemented"),
  );

  app.get(
    "/traces/:traceId",
    describeRoute({
      tags: ["Observability"],
      summary: "Get a full trace",
      description:
        "Not implemented. Returns `501` with the code `not_implemented`. Planned: returns all spans in a trace across agent boundaries.",
      responses: traceStubResponses,
    }),
    (c) => errorResponse(c, "not_implemented", "Not implemented"),
  );

  return app;
}
