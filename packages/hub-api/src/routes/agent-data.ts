import { Hono } from "hono";
import { describeRoute } from "hono-openapi";
import { ErrorResponse } from "@intx/types";

import type { AppEnv } from "../context";
import { errorResponse } from "../error-response";
import { jsonResponse } from "../openapi";

// Every route here is a stub, so the metadata lists only the responses the
// routes give today.
const stubResponses = {
  403: jsonResponse(
    "The caller lacks `read` on `agent-data:*`. No grant for this resource is minted today.",
    ErrorResponse,
  ),
  501: jsonResponse("Not implemented", ErrorResponse),
};

export function createAgentDataRoutes(): Hono<AppEnv> {
  const app = new Hono<AppEnv>();

  app.get(
    "/data",
    describeRoute({
      tags: ["Agent Data"],
      summary: "List files in agent working directory",
      description:
        "Not implemented. Returns `501` with the code `not_implemented`. Planned: lists the files in the agent's working directory.",
      responses: stubResponses,
    }),
    (c) => errorResponse(c, "not_implemented", "Not implemented"),
  );

  app.get(
    "/data/*",
    describeRoute({
      tags: ["Agent Data"],
      summary: "Read a file from agent storage",
      description:
        "Not implemented. Returns `501` with the code `not_implemented`. Planned: reads a file by path from the agent's local storage.",
      responses: stubResponses,
    }),
    (c) => errorResponse(c, "not_implemented", "Not implemented"),
  );

  app.get(
    "/history",
    describeRoute({
      tags: ["Agent Data"],
      summary: "List commits and checkpoints",
      description:
        "Not implemented. Returns `501` with the code `not_implemented`. Planned: returns the agent's change history with commit messages and timestamps.",
      responses: stubResponses,
    }),
    (c) => errorResponse(c, "not_implemented", "Not implemented"),
  );

  app.get(
    "/history/:ref",
    describeRoute({
      tags: ["Agent Data"],
      summary: "Show changes in a commit",
      description:
        "Not implemented. Returns `501` with the code `not_implemented`. Planned: returns the files changed in a commit with addition and deletion counts.",
      responses: stubResponses,
    }),
    (c) => errorResponse(c, "not_implemented", "Not implemented"),
  );

  app.get(
    "/branches",
    describeRoute({
      tags: ["Agent Data"],
      summary: "List branches",
      description:
        "Not implemented. Returns `501` with the code `not_implemented`. Planned: lists the branches in the agent's data repository.",
      responses: stubResponses,
    }),
    (c) => errorResponse(c, "not_implemented", "Not implemented"),
  );

  app.post(
    "/history/:ref/restore",
    describeRoute({
      tags: ["Agent Data"],
      summary: "Restore agent data to a previous state",
      description:
        "Not implemented. Returns `501` with the code `not_implemented`. Planned: restores the agent's working directory to the state at the given commit.",
      responses: stubResponses,
    }),
    (c) => errorResponse(c, "not_implemented", "Not implemented"),
  );

  return app;
}
