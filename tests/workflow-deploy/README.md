# Workflow-run latency benches

Five off-by-default measurement benches live in this directory. They are
`*.bench.ts`, not `*.test.ts`, so `make test` never runs them; `make build`
type-checks them via this directory's tsconfig.

Two of them, `latency-gate.bench.ts` and `latency-d2-attribution.bench.ts`,
profile the sustained per-turn latency of the workflow-run substrate.
Both drive one interactive mail
agent back-to-back with inference mocked -- message N+1 fires only after
reply N (no pipelining). The agent is an `onTrigger({ on: mail, body })`
deployment whose body is one agent step that sets `replyByMail: true`, so
each mail is a new body run and each turn sends its reply mail. No agent
stays live between turns: every turn builds the agent, restores the
conversation, runs one turn and closes. The body step continues its
conversation at its place, so it grows by one turn per message, and a
late turn pays the restore of a long conversation. The per-turn
round-trip is what they measure. The bench agents have no tools, so the
round-trip does not include the start cost of tools or of an LSP server.

## Running

Each latency bench takes `--messages N` (default in-file) and
`--out <dir>` and prints its table to stdout.
`latency-d2-attribution.bench.ts` also takes `--repack-every M`: it sets
`SIDECAR_REPACK_EVERY_MESSAGES` on the sidecar, which forces a git
repack every M messages, and adds a `-repack` suffix to the output file
names. Both latency benches and `deploy-latency.bench.ts` need the
database env (`.env` and `.env.migrate`). Run each bench with
`--conditions=intx-src`, or the `@intx/*` imports do not resolve. Send
output to a throwaway `tmp/` dir (gitignored):

```
bun run --conditions=intx-src tests/workflow-deploy/latency-gate.bench.ts --messages 200 --out tmp/latency/gate
bun run --conditions=intx-src tests/workflow-deploy/latency-d2-attribution.bench.ts --messages 200 --out tmp/latency/d2
bun run --conditions=intx-src tests/workflow-deploy/latency-d2-attribution.bench.ts --messages 200 --out tmp/latency/d2 --repack-every 50
bun run --conditions=intx-src tests/workflow-deploy/boot-restore.bench.ts --sizes 1,5,10,20 --out tmp/latency/boot-restore
bun run --conditions=intx-src tests/workflow-deploy/deploy-latency.bench.ts --iterations 6 --out tmp/latency/deploy
bun --conditions=intx-src test ./tests/workflow-deploy/substrate-walk-microbench.bench.ts
```

A bench flushes its result JSON and prints its table before teardown,
and teardown can hang; once the table has printed (the JSON is already
written), interrupt the process.

## What each measures

- **`latency-gate.bench.ts`** -- the dispatch->reply gate. Runs a
  baseline (in-process agent) and the unified path (subprocess child +
  IPC-proxied commits); writes `raw-baseline.csv`, `raw-unified.csv`,
  and `results.json`. The baseline also builds a fresh agent each turn,
  over one persistent store. Both paths discard the first message, which
  pays one-time process costs. Read the `unified`/`baseline` percentiles,
  `trend.unified.slopeMsPerMessage` (ms added per earlier turn in the
  conversation), `conversationLength` (the first against the last
  10% of turns), and `turns`. `turns.unified` and `turns.baseline` give
  one `{ turn, sample, median }` row for each of the measured turns 1,
  50 and 200 that the run reaches; `median` covers the turn and up to
  2 samples on each side of it, clipped at the ends of the run.
- **`latency-d2-attribution.bench.ts`** -- splits the unified path's
  per-message substrate cost across the individual git-commit legs
  (dequeue, run-event, step-state WAL, ...); writes `d2-results.json`.
  Read `total.slopeMsPerMessage` and `perLeg[<leg>].slopeMsPerMessage`.
- **`boot-restore.bench.ts`** -- the sidecar's boot-time restore cost:
  the time `restoreWorkflowRuns()` takes to bring N persisted
  deployments back to ready, for each N in `--sizes`. The child spawner
  is an in-memory stand-in, so the sample excludes OS process start.
  Writes `results.json`.
- **`deploy-latency.bench.ts`** -- the wall-clock of one code-sourced
  workflow deploy against a real hub, sidecar, and Postgres schema, over
  `--iterations` deploys. The first deploy is discarded. Writes
  `results.json`.
- **`substrate-walk-microbench.bench.ts`** -- a `bun test` file that
  measures the per-commit cost of the workflow-run `validatePush` walk as
  the repo's file count grows, for the scoped handler and an un-scoped
  reference. A second block measures the claim-check walk and the
  `markConsumed` cost with and without the `consumed/` retention prune.
  It prints its report as JSON lines on stdout.

A healthy substrate holds the slopes small as `--messages` grows. Each
turn restores the whole conversation, so some growth is expected; a
steep slope is the per-turn growth these benches exist to catch.
