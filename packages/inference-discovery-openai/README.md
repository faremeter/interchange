# @intx/inference-discovery-openai

OpenAI-protocol provider plug-in for the discovery rig. The package
is organised in two layers:

- `protocol/` — the OpenAI Chat Completions wire format. Auth
  header construction, endpoint URL assembly, request-body builder,
  and the multi-step iterator. Reusable across any relay that
  speaks the OpenAI surface.
- `deployments/` — concrete deployments built on the protocol
  layer. Each deployment names a provider, lists its models,
  declares its auth and redaction policy, and (where needed)
  overrides reasoning extraction. Four deployments ship today: the
  OpenCode Zen relay, first-party OpenAI (Chat Completions), first-party
  OpenAI Responses, and first-party xAI.

See [`@intx/inference-discovery`](../inference-discovery/README.md)
for the runtime, the plug-in contract, and the `discover` CLI.

## OpenCode Zen

OpenCode Zen is an OpenAI-compatible Chat Completions relay that
fronts upstream model providers behind a single endpoint. The
`/zen/v1` tier exposes hosted GPT, Claude, and Gemini alongside the
open-weights catalog (Moonshot, Z.AI, DeepSeek, Alibaba, Xiaomi
MiMo). Earlier captures targeted the narrower `/zen/go/v1` open-
weights tier; the v1 endpoint is a superset and existing fixtures
re-run unchanged against it.

```ts
import { createOpencodeZenPlugin } from "@intx/inference-discovery-openai";

const apiKey = process.env.OPENCODE_API_KEY;
if (apiKey === undefined) {
  throw new Error("OPENCODE_API_KEY is not set");
}
const baseUrl = process.env.OPENCODE_BASE_URL;
if (baseUrl === undefined) {
  throw new Error("OPENCODE_BASE_URL is not set");
}
const plugin = createOpencodeZenPlugin({ apiKey, baseUrl });
// Hand off to runCapture from @intx/inference-discovery.
```

Models: `kimi-k2.6`, `kimi-k2.7-code`, `kimi-k3`, `glm-5.2`,
`deepseek-v4-pro`, `deepseek-v4-flash`, `qwen3.7-plus`, `mimo-v2.5`,
`gpt-5.4-mini`.

For the per-model, per-capability behaviour observed at capture
time — including the discrepancies between vendor documentation
and the actual wire bytes — see
[`docs/discovery.md`](./docs/discovery.md).
The matrix entries for this deployment live in `SUPPORT_MATRIX`.
`deepseek-v4-pro` vision-input is `http-error` and produces no
fixture; other non-vision models simply omit vision rows.

### Environment

| Variable            | Purpose                                                      |
| ------------------- | ------------------------------------------------------------ |
| `OPENCODE_API_KEY`  | Sent as `Authorization: Bearer <key>`. Redacted in fixtures. |
| `OPENCODE_BASE_URL` | Relay base URL (e.g. `https://opencode.ai/zen/v1`).          |

## OpenAI

The `openai` deployment probes first-party `api.openai.com` directly,
under provider name `openai` (distinct from `opencode-zen`, though both
write sessions into this package's `sessions/` tree). The base URL is fixed
to `https://api.openai.com/v1`; the deployment reads only `OPENAI_API_KEY`.

```ts
import { createOpenAIPlugin } from "@intx/inference-discovery-openai";

const apiKey = process.env.OPENAI_API_KEY;
if (apiKey === undefined) {
  throw new Error("OPENAI_API_KEY is not set");
}
const plugin = createOpenAIPlugin({ apiKey });
// Hand off to runCapture from @intx/inference-discovery.
```

Models: `gpt-5.5`, `gpt-5.6-sol`, `gpt-5.6-terra`, `gpt-5.6-luna`,
`gpt-5`, `gpt-5-mini`, `gpt-5-nano`, `gpt-5.1`, `gpt-5.2`, `gpt-5.4`,
`gpt-5.4-mini`, `gpt-5.4-nano`, `o1`, `o3`, `o3-mini`, `o4-mini`, `gpt-4`,
`gpt-4-turbo`, `gpt-4.1`, `gpt-4.1-mini`, `gpt-4.1-nano`, `gpt-4o`,
`gpt-4o-mini`.

Each first-party model except `gpt-4-turbo` and `gpt-4` captures
`plain-text`, `function-calling`, `function-calling-multi-turn`,
`vision-input`, `document-input`, and `structured-output` (plus the
streaming variants the OpenAI-protocol body builder emits). `gpt-4-turbo`
rejects `json_schema` structured output, so its `structured-output` rows
are `unsupported`. `gpt-4` is text-only: it captures `plain-text`,
`plain-text-streaming`, `function-calling`, and `function-calling-multi-turn`, and its
`vision-input`, `document-input`, and `structured-output` rows are
`unsupported`. `reasoning-content` is marked `unsupported` on every model:
first-party `api.openai.com` Chat Completions responses carry no reasoning
field, also for the o-series (OpenAI surfaces reasoning only via the
Responses API, which this plug-in does not probe). The `function-calling-multi-turn`,
`vision-input`, and `document-input` streaming variants carry no rows
because the body builder does not build them — a rig gap, not a provider
limitation.

### Environment

| Variable         | Purpose                                                      |
| ---------------- | ------------------------------------------------------------ |
| `OPENAI_API_KEY` | Sent as `Authorization: Bearer <key>`. Redacted in fixtures. |

## OpenAI Responses

The `openai-responses` deployment probes first-party `api.openai.com` on
the Responses wire (`/v1/responses`), under provider name
`openai-responses` (sessions land in this package's `sessions/` tree
alongside the Chat Completions deployments). The base URL is fixed to
`https://api.openai.com/v1`; the deployment reads only `OPENAI_API_KEY`.

```ts
import { createOpenAIResponsesPlugin } from "@intx/inference-discovery-openai";

const apiKey = process.env.OPENAI_API_KEY;
if (apiKey === undefined) {
  throw new Error("OPENAI_API_KEY is not set");
}
const plugin = createOpenAIResponsesPlugin({ apiKey });
// Hand off to runCapture from @intx/inference-discovery.
```

Models: the reasoning-capable first-party models (`gpt-6-astra`,
`gpt-6.1-sol`, `gpt-6.1-terra`, `gpt-6-luna`, `gpt-6-sol`, `gpt-5.6-sol`,
`gpt-5.6-terra`, `gpt-5.6-luna`, `gpt-5.5`, `gpt-5`, `gpt-5-mini`,
`gpt-5-nano`, `gpt-5.1`, `gpt-5.2`, `gpt-5.4`, `gpt-5.4-mini`,
`gpt-5.4-nano`, `o1`, `o3`, `o3-mini`, `o4-mini`). The gpt-4 family is
excluded pending verification that those models serve `/responses`.

The Responses body builder emits `plain-text`, `plain-text-streaming`,
`function-calling`, `function-calling-multi-turn`, `reasoning-content`,
`reasoning-content-streaming`, `vision-input`, `document-input`,
`code-execution`, `code-execution-streaming`, `grounding`, and
`grounding-streaming`. Structured output and URL-form file input are out of
scope until the runtime adapter supports them and discovery verifies them;
audio, video, and image-output are not built. Refresh the fixtures with a
live capture run (`bin/discover --provider openai-responses --all` against
a funded account).

### Environment

| Variable         | Purpose                                                      |
| ---------------- | ------------------------------------------------------------ |
| `OPENAI_API_KEY` | Sent as `Authorization: Bearer <key>`. Redacted in fixtures. |

## xAI

The `xai` deployment probes first-party `api.x.ai` directly, under provider
name `xai` (distinct from `openai` and `opencode-zen`, though all three write
sessions into this package's `sessions/` tree). The base URL is fixed to
`https://api.x.ai/v1`; the deployment reads only `XAI_API_KEY`.

```ts
import { createXaiPlugin } from "@intx/inference-discovery-openai";

const apiKey = process.env.XAI_API_KEY;
if (apiKey === undefined) {
  throw new Error("XAI_API_KEY is not set");
}
const plugin = createXaiPlugin({ apiKey });
// Hand off to runCapture from @intx/inference-discovery.
```

Models: `grok-4.20-0309-non-reasoning`, `grok-4.20-0309-reasoning`, `grok-4.3`,
`grok-4.5`, `grok-4.6`, `grok-build-0.1`.

Each model captures `plain-text`, `function-calling`,
`function-calling-multi-turn`, `vision-input`, and `structured-output` (plus
the streaming variants the OpenAI-protocol body builder emits).
`reasoning-content` captures on every model except
`grok-4.20-0309-non-reasoning`, xAI's explicit non-reasoning variant, which
returns text with no `reasoning_content` field and so is marked `unsupported`.
`structured-output-refusal-streaming` is `misled`: under a strict `json_schema`
plus a declining prompt, the model streams schema-conformant JSON carrying a
textual decline rather than a `delta.refusal` field. `document-input` is
`http-error`: xAI Chat Completions rejects file content parts and directs
callers to the Responses API, which this plug-in does not probe.

### Environment

| Variable      | Purpose                                                      |
| ------------- | ------------------------------------------------------------ |
| `XAI_API_KEY` | Sent as `Authorization: Bearer <key>`. Redacted in fixtures. |

## Adding a new deployment

A new OpenAI-compatible relay is a new file under `deployments/`
that imports the protocol-layer helpers, declares the provider
name + model list + redaction policy, and exports a factory that
returns a plug-in for the runtime.

Then register the new plug-in in `PLUGIN_REGISTRY` in
`bin/lib/discover-registry.ts` and add its
(model, capability) entries to `SUPPORT_MATRIX` in
`@intx/inference-discovery/catalog`. Run `bin/discover --provider
<new-name> --all` against a funded account to produce
the fixture corpus.
