# Named inference gateway

Antfly serves `/ai/v1` on database API nodes, including remote-only deployments
with `inference.api_url` and no local model files. SQL, search, enrichment and the
gateway use the existing named provider configurations, secret sources and
provider quota identities. Local execution crosses the inference boundary in
memory; it does not call the public gateway over HTTP.

Select a model explicitly. Canonical IDs include `generators/support`,
`chains/interactive`, `deciders/triage`, `embedders/dense`, `readers/ocr`,
`transcribers/speech`, `synthesizers/voice`, `predictors/risk`,
`connections/gpu-east/models/owner/model` and `local/owner/model`. Bare aliases
resolve within the endpoint's task namespace. Reading spans reader, transcriber,
and generator bindings. Collisions across these bindings or with a raw local
model return an ambiguity error; select a qualified identity to disambiguate.
Existing raw model IDs remain valid.

```yaml
public_inference:
  enabled: true
inference:
  api_url: http://inference.internal:8080
  api_key: '${secret:inference.api_key}'
generators:
  support:
    provider: openai
    model: gpt-4.1-mini
    api_key: '${secret:openai.api_key}'
  reserve:
    provider: antfly
    model: owner/chat
inference_capabilities:
  generators/support:
    streaming: supported
    tools: supported
    structured_output: supported
  generators/reserve:
    streaming: supported
    tools: supported
chains:
  interactive:
    - generator: support
      condition: on_rate_limit
    - generator: reserve
readers:
  ocr:
    provider: antfly
    model: owner/ocr
transcribers:
  speech:
    provider: antfly
    model: openai/whisper-base
text_to_speech:
  voice:
    provider: openai
    model: tts-1
    voice: alloy
    api_key: '${secret:openai.api_key}'
predictors:
  risk:
    model: risk-v2
    connection: default-inference
```

With authentication enabled, discovery requires `inference:read`; task execution
and all session operations require `inference:write`. Table permissions alone do
not authorize either surface. Named and physical connection invocation use the
same inference authority.

Capability declarations describe the selected backend, and must be accurate for
that model. Adapter support is also required. An unknown feature never qualifies
a target for tools, streaming, media or structured output. Configured aliases
stay in discovery when their upstream is offline; availability is a separate
observation, not evidence of feature support.

## Hosted image inputs and new models

Image input is independent of streaming and structured output. The OpenAI,
OpenRouter, Ollama, Antfly, Gemini, Vertex, Bedrock, and Anthropic generation adapters can
preserve image content for a model that supports it. Gemini and Vertex gateway
chat use Google’s official OpenAI-compatible endpoints, preserving streaming
chunks and opaque tool metadata such as thought signatures. Bedrock uses
Converse and incrementally translates ConverseStream events. Declare streaming,
tools, and structured output separately when the selected model supports them.
Bedrock structured output accepts `response_format.type: json_schema`. Native
Google generation options such as `top_k` retain the completed GenerateContent
path; those configurations cannot stream through Chat Completions.

Declare the selected model's capabilities explicitly. This also enables new
vision model IDs without waiting for an Antfly release or a model-name allowlist:

```yaml
generators:
  character-sheets:
    provider: vertex
    model: gemini-4-argon
    project_id: your-project
    location: us-central1
  bedrock-sheets:
    provider: bedrock
    model: your-converse-vision-model-id
    region: us-east-1
inference_capabilities:
  generators/character-sheets:
    images: supported
  generators/bedrock-sheets:
    images: supported
    tools: supported
```

Bedrock uses the model-independent [Converse API](https://docs.aws.amazon.com/bedrock/latest/APIReference/API_runtime_Converse.html),
including Claude and Nova models with image support. It reuses the service's
regional AWS credential cache, signed requests, connection pool, cancellation,
and deadline. The default AWS credential chain supplies credentials; an optional
`api_key` secret reference selects Bedrock bearer authentication. `url` can
override the regional runtime endpoint.

Send image data URIs in `image_url` parts, inline base64 `media` parts with their
actual `mime_type`, or binary attachment references. Bedrock supports PNG, JPEG,
GIF and WebP bytes through this adapter. It rejects remote image URLs rather
than fetching them implicitly or omitting their content. Direct requests,
batches, physical connections and fallback chains retain the same image data.

For a new vendor with an OpenAI-compatible API, use `provider: openai` and its
`url`, then declare `images: supported` for the target. Capability declarations
override unknown model facts; they cannot implement a missing wire format or
make a text-only model accept images. Unknown or unsupported image capabilities
fail admission before contacting the provider.

Bedrock responses retain signed and unsigned reasoning blocks in
`extra_content.bedrock.content`; preserve that array unchanged alongside the
visible assistant text and tool calls. The adapter validates the visible projection
before replay, accepting equivalent string or multipart text without copying it.
Signatures remain unchanged when present; Bedrock models that omit signatures
can still return and replay reasoning. Streaming reasoning deltas and stops retain their native event
shape in `delta.extra_content.bedrock.event`, including block indices; visible
text and tool starts identify their native position with `content_block_index`.
Clients assembling histories must preserve signatures and concatenate decoded
redacted bytes before base64-encoding the completed block. Native tool adapters
supply an empty object schema for parameterless functions and preserve explicit
strict tool enforcement.

## Source references in chat

`/ai/v1/chat/completions` accepts a `source` content part naming a source record's
`content.resource`, so an application can send an asset without handling its bytes:

```json
{"type": "source", "source": {
  "type": "source",
  "uri": "https://sources.example.com/v1/media/<id>/<signature>",
  "mime_type": "video/mp4",
  "version": "\"<strong-etag>\"",
  "version_kind": "strong_etag",
  "length": 12345
}}
```

The gateway fetches that exact version, then replaces the part with inline media
before choosing a provider. The source URL therefore never reaches a model vendor.
It accepts PNG, JPEG, WebP and GIF images, and `audio/*` and `video/*` types. Only
`http` and `https` URIs are accepted.

- A URL must match `remote_content.security.source_media_base_urls` or a nonempty
  `allowed_hosts`. Unlike template fetches, an omitted allowlist denies the request
  (403).
- A loopback or private source companion must be listed in `source_media_base_urls`,
  such as `http://127.0.0.1:8082/v1/media/`, which matches scheme, host, port and path.
  All other `source` URLs keep private-IP blocking even if `block_private_ips` is
  `false`, because host-level policy would also expose that host's other ports.
- A source whose current version differs fails with 409 rather than serving other
  bytes.
- Images are inlined, so an expanded request is limited to 16 MiB, or about 12 MiB of
  images (413). Audio and video travel to local and Antfly models as binary attachments,
  up to 256 MiB per request and `max_download_size_bytes`, which defaults to 100 MiB.
  Hosted providers receive them inline and may impose smaller request limits.
- Fetched media, native framing, and hosted base64/JSON copies share a 2 GiB
  allocation budget across the server. Metadata parsing retains its separate
  64 MiB budget. Each batch item releases its media before the next item runs.
  A server at the shared media limit
  returns 429 and the request can be retried.
  Malformed image headers in pinned resources or table source references return
  400 `InvalidInferenceMedia` before provider dispatch. Generation batches report
  the failure on the affected item.

Declare `video: supported` under `inference_capabilities` for a named target that
accepts video. Without a declaration, video requests to that target are rejected.

Local Gemma 4 generators with a projector accept one video per request, alongside
text but not image or audio parts anywhere in that request. Earlier turns can contain
text. `context_management` rejects video, because it only plans text. Generators
target one frame per second and uniformly cap the selection at 32 across the clip.
Compatible E2B, E4B, and 12B projectors can also consume audio embedded in that video.
MP4 accepts supported AAC and ALAC tracks. For WebM with Opus or Vorbis,
the first audio track must carry its codec initialization data. A silent video
and a model with a vision-only projector use the selected frames alone.
Admission estimates video tokens from the clip’s presentation timestamps and
reserves audio tokens for a selected soundtrack. Before prefill, generation
checks the text, timestamp labels, projected frames and audio tokens together
against the context limit. Both decoding routes accept up to 256 MiB of
compressed input. Portable generation can use timestamps beyond one minute when
the codec and request budgets allow. NVDEC accepts compatible progressive H.264,
HEVC and AV1 MP4 with up to 60 seconds of elapsed video, 18,000 samples and 4096
pixels per coded axis. CPU and Metal take the
[portable codecs](../../zig/lib/video/VIDEO.md).
When NVDEC is unavailable or declines the clip, CUDA tries a portable decoder
under a separate host scratch reservation. Portable decoding charges the invocation's host, combined, and scratch
budgets in both serving and the native CLI, and serving also holds shared session
admission. Explicit memory caps remain authoritative; decoder failures release
the reservations before returning.

**Video decoders by host.** Local generation decodes H.264, AV1, VP8, VP9 and MJPEG
on any host. HEVC needs hardware decoding: VideoToolbox on a Mac or NVDEC on an
NVIDIA GPU. Elsewhere, or for an HEVC clip no available decoder accepts, the request
returns 400 `VIDEO_CODEC_UNAVAILABLE`; transcode the clip to H.264 or AV1, or run on
a host with hardware HEVC decoding.

## Fixed headers for remote inference connections

Set `connections.<id>.inference.headers` to send operator-defined headers
to the configured provider endpoint. Header values can use `${secret:...}`
references that Antfly resolves at invocation time. Authentication, HTTP
protocol, and Antfly control headers are reserved. The inference transport
disables redirects.

```yaml
connections:
  private-openai:
    kind: inference
    capabilities: [models.generate, models.extract, models.embed]
    inference:
      provider: openai
      url: https://gateway.internal/openai/v1
      api_key: ${secret:gateway.openai}
      allow_private_ips: true
      headers:
        X-Billing-Team: search
  private-anthropic:
    kind: inference
    capabilities: [models.generate, models.extract]
    inference:
      provider: anthropic
      url: https://gateway.internal/anthropic/v1
      api_key: ${secret:gateway.anthropic}
      allow_private_ips: true
      headers:
        X-Billing-Team: search
```

Set each URL to the base path the gateway exposes for that provider. The
OpenAI generator appends `/chat/completions`, and the Anthropic generator
appends `/messages`. The same connection can serve streaming generation and
generated extraction. Set `tls_ca_file` when the gateway uses a private CA.

The deployment operator configures the gateway URL, credential and header
references, allowed inference tasks, network policy, and billing mappings.
Application callers select a permitted model and supply task inputs and
generation options. Antfly resolves the connection and secrets, applies the
outbound policy, and derives billing headers from authenticated identity or
the trusted workload binding. The upstream gateway owns provider selection
behind its endpoint, account budgets, and billing reconciliation.

These headers apply to model discovery and to buffered and streaming inference
invocations through the Antfly connection. OpenAI and Anthropic connections
with an explicit endpoint support the same headers for generation and model
discovery. OpenAI connections also apply them to embeddings, image
reading, transcription, and speech synthesis. A generated extraction request can select
an OpenAI or Anthropic connection through `generator.model` when that
connection grants `models.extract`. These requests are restricted to the
configured origin. OpenRouter, Ollama, Cohere, and Gemini connections also apply
this policy to model discovery and their supported generation, embedding, or
reranking operations. Vertex and Bedrock apply the connection policy to model
API calls and discovery. Their credential exchanges use their own transport.
Rewrites through a managed generator require `models.rewrite`. Each input
uses the connection's generation endpoint and attribution policy.
Typed decisions use the connection policy on their decision endpoints.
Generated decisions select an operator-managed generator through
`generator.model` and require `models.decide` on the connection. The selected
model must support the requested constrained output and probability mode. Table query
evaluations use the named decider, generator, or embedder connection and derive
attribution from the authenticated query identity. Retrieval, research, and query
builder agents can select managed generators in their generation chains. Each
fallback link resolves its own connection and attribution. A durable research
job records the submitting principal, tenant, and project. Resuming the job
requires the same authenticated scope, and Antfly resolves the current
connection policy and credentials when it calls the provider.
Managed Cohere and Vertex reranking, OpenAI and Vertex reading and
transcription, and OpenAI, Vertex, and ElevenLabs speech synthesis
also use scoped transport when the connection uses the provider's default
endpoint. Table queries can select the same reranking policy with
`reranker.model: connections/<connection>/models/<model>`. The reranker provider
must match the connection, and Antfly uses the authenticated query identity to
resolve attribution. Set `account_id` on a Cloudflare Workers AI connection and
`gateway_id` when using AI Gateway routing. An explicit `url` uses the
adapter's endpoint shape. Generation, embedding, and reading take an API
base URL. Typed decisions, native extraction, reranking, transcription, and
synthesis take a complete Workers AI invocation URL.
Pioneer native extraction takes an API base URL. Native extraction requests
with inline inputs require `models.extract` on the connection.
Cloudflare connections using the provider's default endpoint get the account
model catalog automatically. Set `discovery_url` to the complete model search
URL for a custom gateway. Discovery uses the connection credentials, fixed
headers, and network policy.
The configured endpoint uses the deployment's DNS and routing. For a gateway
with a private CA, set `tls_ca_file` to an absolute path to a PEM CA bundle on
the Antfly host. The connection uses that bundle in place of the system roots
and verifies the configured HTTPS hostname.
Set `allow_private_ips: false` for endpoints that must resolve to globally
routable addresses. Antfly vets the address it connects to. Set
`allow_private_ips: true` to authorize a configured private provider origin.
Omitting the field preserves legacy inference behavior. On supported vendor
operations, a connection with no URL can apply fixed headers, attribution, and
the private-IP policy to the provider's resolved default endpoint. A custom
CA bundle requires an explicit HTTPS URL. Content downloads continue to use
the remote-content policy.

Set `attribution.header` to the gateway's billing header. Use
`attribution.principals` to map authenticated Antfly usernames to billing
values, `attribution.tenants` to map tenant IDs, or `attribution.projects` to
map `<tenant_id>/<project_id>` pairs. All maps accept secret references.

Antfly reads `tenant_id` and optional `project_id` from the authenticated
identity's metadata. Keep those attributes under your authentication
administrator's control. When a connection has a tenant or project map and
the authenticated identity includes a tenant, Antfly selects the corresponding
tenant or project entry. An unknown project receives HTTP 403. An identity
without a tenant can use an explicit username mapping. Anonymous and unmapped
callers receive HTTP 403.

Model discovery sends fixed headers only. Durable document jobs preserve the
authenticated attribution identity at submission and look up the billing value
in current connection policy on each retry. Attempt logs include
`billing_principal_hash` for the authenticated username, `billing_scope_hash`
when a tenant or project mapping applies, and `billing_workload_hash` when
a storage workload mapping applies. The hashes are scoped to the connection.
Managed embedding HTTP calls generate a request ID for transport attempts
when an invocation ID is unavailable. Retries within one HTTP request share
that ID and increment the attempt number. Each log entry also includes a
`transport_attempt_id` that distinguishes physical attempts across durable
worker restarts. Logs omit raw scope IDs, billing values, and credentials.

Semantic search applies the authenticated attribution identity when the
index selects a connection-qualified embedding model. Storage-owned
enrichment uses `attribution.workloads` with keys
`index_embed/<physical-table>`, `index_extract/<physical-table>`,
`index_generate/<physical-table>`, `index_decide/<physical-table>`,
`index_transcribe/<physical-table>`, or `index_read/<physical-table>`.
The worker obtains the physical table
from its durable catalog binding. Managed embedding workers resolve header
secret references for each outbound request.

Managed generation and schema extraction can select an operator connection
with a model reference such as `connections/private-gateway/models/gpt-4.1`.
Set the producer's provider to match the connection. Configure the endpoint,
credentials, and provider routing fields on the connection. For custom
OpenAI, Anthropic, OpenRouter, and Gemini endpoints, set an explicit
`api_key` or secret reference so an instance-wide provider credential is
only used with the provider's default endpoint.

Native Antfly, Cloudflare, and Pioneer extraction producers use the same
connection reference in their top-level `model` field. Grant `models.extract`
and configure the endpoint and any required `api_key` on the connection. For Cloudflare, also set `account_id` and, if
needed, `gateway_id` on the connection. The producer supplies its extraction
schema and options. Inline endpoint and credential fields are rejected for
connection-qualified native extraction.

SQL decisions and decision enrichment also support operator connections.
Set `generator.model` for generated decisions and `model` for typed decisions.
The connection must grant `models.decide`. SQL uses the authenticated user's
attribution. Background decision enrichment uses the physical table's
`index_decide` workload mapping.

Reading and transcription enrichment can use a qualified `model` and a
connection that grants `models.read` or `models.transcribe`, respectively.
The connection owns the endpoint and credentials.

A named generator can set its `model` to a connection-qualified ID. The
alias keeps its generation defaults, and the connection supplies its
transport and billing policy. The same alias can serve as a chain link or
as a generator for extraction, decisions, or rewriting when the connection
grants that task. A rewriter keeps its configured instructions.
A fallback chain can also put a connection-qualified model directly in a
link's `generator` field. Each hop uses the selected connection's endpoint,
credentials, TLS policy, and attribution. Attempt numbers continue across the
chain under the original request ID.

## Direct Anthropic generation

Use `provider: anthropic` for the native Claude Messages API. Named generators,
connection-qualified calls, batches, and fallback chains share the gateway's
admission and the service's HTTP connection pool. `ANTHROPIC_API_KEY` supplies
the default credential; `api_key` can instead reference a configured secret.
For keys not scoped to one workspace, set `workspace_id` or
`ANTHROPIC_WORKSPACE_ID`. The adapter sends API version `2026-10-21`.

```yaml
generators:
  claude-vision:
    provider: anthropic
    model: claude-sonnet-5-5
inference_capabilities:
  generators/claude-vision:
    images: supported
    tools: supported
    streaming: supported
    structured_output: supported
```

The native adapter supports base64 JPEG/PNG/GIF/WebP images, provider-fetched
HTTP(S) image URLs, function tools and results, and JSON-schema structured
output. It streams text and tool argument fragments incrementally. Provider
usage includes cached input tokens; native stop reasons retain truncation and
refusal outcomes. Only documented transient errors can select a fallback, and
errors after publication terminate the current stream.

Claude models can think by default. Completed assistant messages retain signed
native blocks in `extra_content.anthropic.content`; replay that metadata unchanged
alongside the visible message and tool calls. The adapter verifies that its
visible projection matches the public turn, so metadata cannot introduce hidden
images or tools. Streaming thinking/signature events appear in
`delta.extra_content.anthropic.event`. Visible text/tool starts identify their
native position with `content_block_index`, allowing clients that assemble
streamed histories to reconstruct native content. Keep this provider metadata
separate from public answer text. The SDK schemas retain opaque message metadata.

For image calls with `rate_limit.tokens_per_minute`, configure
`max_image_input_tokens` on the generator or physical inference connection. It
sets a conservative token reservation per image independently of base64 size;
choose a ceiling valid for the selected model and image policy. Requests that
cannot fit the token bucket fail before contacting a provider. Image token bounds
apply only to images. Audio requests retain normal admission without a token
quota, including with RPM-only limits; audio under a token quota requires its
own supported token estimate and otherwise fails before contacting a provider.

Generation has an explicit response ceiling independent of the pooled embedding
client's 4 MiB default. Native stream decoders keep bounded event/frame buffers;
the total response ceiling is not a preallocated or whole-stream buffer.

## Public contracts

| Surface | Contract |
| --- | --- |
| `/ai/v1/chat/completions` | OpenAI chat subset; text/image content, tool history and calls, declared structured output, incremental SSE and actual upstream usage |
| `/ai/v1/decisions` | OpenAI Decisions common subset and Antfly typed/embedding-similarity extensions |
| `/ai/v1/embeddings`, `/embed` | Dense floats or little-endian float32 base64; sparse `{indices, values}` and ordered multimodal parts use the Antfly extensions |
| `/ai/v1/generate`, `/generate/batch` | Existing generation envelopes; native options require an Antfly executor; batches share a deadline and preserve item IDs |
| `/ai/v1/rerank`, `/chunk`, `/read`, `/extract`, `/rewrite` | Existing task envelopes, source indices, coordinates and schemas |
| `/ai/v1/read`, `/dictate`, `/transcription/sessions/...` | Unified media reading, dictation and session contracts; native dictation cleanup options require an Antfly runtime |
| `/ai/v1/synthesize` | `{model, text, voice?, format?, speed?}`; returns audio bytes |
| `/ml/v1/predict`, `/models`, `/predictors` | Existing ordered feature-vector requests and predictor schemas |

Native attachment envelopes (`application/vnd.antfly.attachments.v1`) retain their
binary payloads while the gateway resolves and adapts metadata. Generation batches
validate attachment ownership before dispatch and give each item its own rebased
envelope. Typed hosted media adapters resolve attachment references into their
existing inline media formats within the request memory budget.
Each chain attempt releases its adaptation and upstream response buffers before
retrying or falling back. Pinned source bytes remain available for reuse across
attempts, so retries do not download the source again or accumulate encoded copies.

Generated decision and extraction requests select their generator through
`generator.model`, with no top-level `model`. Native generator IDs and configured
Antfly generator aliases use the same generator resolution as generation requests;
the native runtime retains responsibility for constrained-output admission.
Configured native sampling defaults (including `max_tokens`, `temperature`,
`top_p`, and `top_k`) apply to generated tasks; explicit nested generator options
win. Transport URLs, credentials and policy stay at the gateway. Alias options
that cannot participate in native constrained generation fail explicitly. The
proxy places these requests using generator inventory and forwards the original
task URL and envelope. Route matching, rejection, rate limits, and capability-lease
authorization continue to use the logical `decide` or `extract` operation, including
on retries; generator placement does not select generation route policy.
For proxy scoped discovery of generated tasks, use
`/ai/v1/models?model=<generator-id>&task=generate&operation=decide` (or
`operation=extract`). This selects generator inventory from the logical task's
route cohort. The resulting capability lease binds both identities; ordinary
generation and typed decision/extraction leases cannot be substituted. Antfarm
places the selected model in `generator.model` for these generated envelopes.

For chunking, a top-level `model` takes precedence over `config.model`; omitting
both selects `fixed`. The proxy and gateway use the same precedence.

Invalid caller JSON, schema values, and unsupported adapter options return 400.
Malformed upstream responses remain 502 errors; request error normalization does
not change response-decoding failures.

The supported OpenAI compatibility matrix is:

| Adapter | Supported subset |
| --- | --- |
| OpenAI, OpenRouter, Ollama and Antfly generators | Chat messages, image parts, tool history/calls, structured output and genuine SSE, intersected with the model's declared capabilities |
| Other existing generator adapters | Completed text generation through their existing typed executor; rich chat features fail explicitly |
| Dense embedding adapters | Text input, float vectors and float32 base64; dimensions must match the selected target |
| Decision adapters | Typed predicates/choices and declared similarity extensions; refusal, abstention and empty selections remain distinct |

Unsupported chat fields fail before provider work. Responses API, audio chat
content and arbitrary provider-specific options are outside this subset.

Sparse named embedders declare `sparse: true` in the existing embedder config.
Sparse output cannot request dense dimensions or base64 encoding. Multimodal
requests retain ordered parts and groups; unsupported modalities fail explicitly.

Named OpenAI, Jev, Gemini and Vertex AI deciders accept the same multimodal `input` on
`POST /ai/v1/decisions`:

```json
{
  "model": "deciders/visual-triage",
  "input": [{
    "role": "user",
    "content": [
      {"type": "input_text", "text": "Inspect this returned item."},
      {"type": "input_image", "image_url": "data:image/png;base64,<image bytes>", "detail": "auto"}
    ]
  }],
  "questions": [{"name": "damaged", "type": "predicate", "instructions": "Is the item damaged?"}]
}
```

Batch the same evidence using `inputs` on a named decider or hosted connection:

```json
{
  "model": "deciders/visual-triage",
  "inputs": [
    {"id": "ticket", "input": "The parcel arrived damaged."},
    {"id": "photo", "input": [{"role": "user", "content": [{"type": "input_image", "image_url": "https://example.org/parcel.png"}]}]}
  ],
  "questions": [{"name": "damaged", "type": "predicate", "instructions": "Is the item damaged?"}]
}
```

Supply exactly one of `input` or `inputs`. Batches contain 1–128 items and return
`data` in input order, preserving each `input_index` and optional `id`. Successful
items contain `answers` and the reported `model`; provider failures contain empty
`answers` and an `error` code without dropping valid siblings. Cancellation,
deadline expiry, and request-wide resource failures end the request. Aggregate
`usage` includes reported usage from failed items. The top-level batch `model`
identifies the configured model, while successful items report resolved models.
Image-header validation failures return HTTP 400 for single-item calls; inputs
exceeding model media ceilings or constrained batch limits return HTTP 413.
Batch responses keep these preflight failures on the affected items while valid
siblings continue.

Every item is validated and the complete batch's token budget is reserved before
inference dispatch. Fan-out follows the decider's `batch_size` (at most 32 active
calls) and shared provider concurrency/rate limits. Each image in each item is
charged its configured allowance. Limits are 1 MiB of evidence per item and
16 MiB of evidence across the batch, including expanded shared contexts.

Shared text contexts use `context_version: 1`, `contexts: ["..."]`, and optional
`context_index` on each item. Text inputs become context, newline, and input;
message inputs receive a leading user message containing that context. Images
and their ordering are retained. Native trained and embedding deciders accept text
batches. Generated deciders preserve message and image evidence through constrained
generation, batching, and selective repair when the selected model supports both
images and the requested output mode. Native generated requests accept the same
evidence through `decision_method: "generated"`. Native trained runtime batches
remain text-only. Jev batches require inline PNG/JPEG images, and Gemini and
Vertex AI deciders require inline images;
HTTP(S) image URLs in the example above require an OpenAI decider.

Existing string inputs continue to work. Message order and content order are
preserved. Inputs allow only user messages, `input_text`, and `input_image`;
audio, files, tools, and other roles fail validation. Limits are 128 messages,
128 images, and 1 MiB of serialized evidence per call. Native trained and
embedding-similarity deciders reject message inputs explicitly.
`gateway_capabilities.images` reports support on named hosted deciders and
qualified hosted generators with a configured image-token bound. Native generated
deciders report unknown unless explicitly declared; execution checks the selected
native model's actual image and grammar capabilities. Text-only message arrays
remain available without that bound or when images are explicitly disabled.
Explicit `inference_capabilities` declarations intersect this adapter support;
`images: unsupported` or `unknown` rejects images in HTTP, SQL, and expressions.
For cascades, the declaration on the public decider name further narrows the
intersection of the stages' capabilities; it cannot enable images on a text-only
stage. Disabling images leaves text-only message inputs available.

For connection-qualified hosted decisions, set `max_image_input_tokens` in the
connection's `inference` configuration. The bound must cover every decision model
admitted on that connection. Declare image support for the qualified model in
`inference_capabilities`, just as for other connection capabilities.
Connection discovery applies the decision adapter and image-token bound to
models classified as deciders. Chat image declarations remain independent of
decision budgets. Antfarm offers the decision image example only for models
identified as image-capable deciders. Antfly runtime connections forward their
requests intact; the remote gateway owns its adapter and image budgets.

Configure `max_image_input_tokens` on each named typed or generated decider used
with images, including native generators. Generated OpenAI decisions retain image
URLs and detail; native, Gemini, and Vertex generators accept inline images with
`detail: "auto"`. Generated batches obey `batch.max_input_bytes` (64 KiB by
default, configurable up to 4 MiB) including encoded media, and retain successful
siblings during repair without resending their evidence. Native batches also
partition according to the selected executor's limits on media count, encoded
media bytes, and decoded pixels. Pixel counts come from the actual image headers. An item that
exceeds a ceiling fails individually while valid siblings continue. Native model
facts are captured for the request or SQL statement and reused through result
validation. Remote execution leases can renew independently: an authoritative
stale-lease response triggers one rediscovery and retry if the model revision and
capabilities still match. Changed model facts fail closed; a discovery outage
cannot restore a revoked lease. A new request resolves its own model facts.
Revocation targets the rejected attempt's token and descriptor revision. Delayed
stale responses preserve replacement leases and discovery started after revocation.
Configure the generator's `rate_limit` for generated calls; each attempt
reserves its image allowances and serialized non-image bytes against that shared
quota. Aggregate usage includes provider-reported tokens from failed attempts and
repairs, counting each attempt once.

Set the bound to the selected provider/model's upper bound on one image's input-token
contribution, including its largest supported resolution/detail. For example,
use `max_image_input_tokens: 8192` only when that bound fits the selected model.
Image calls without a configured bound fail before provider I/O. The runtime
adds that allowance per image to serialized non-image request bytes for both
request budgets and shared token quotas. This also covers opaque image URLs; Antfly
never estimates visual token usage from URL length. Provider-reported usage
adds any excess to shared quota debt before completion releases its concurrency
slot.

SQL decision functions accept the same message array as a JSONB input, and
expression decision functions accept it as a JSON input.

OpenAI receives the ordered content parts, including `detail` (`auto`, `low`,
`high`). It also accepts public HTTP(S) image URLs, WebP, and GIF images.
Jev requires inline PNG or JPEG data URLs and `detail: "auto"` (or omission).
Gemini and Vertex AI deciders require inline PNG, JPEG, WebP, or GIF data URLs
and map `detail` `low` and `high` to the media resolution.
Antfly sends Jev images as multipart binary assets with the experimental
`TypeSafe-Danger-Zone-Images: true` header, following the
[official TypeSafe SDK](https://github.com/typesafe-ai/typesafe-sdk-js#images).
Use a Jev model with image support, such as `jev-preview`. Antfly does not fetch
image URLs for these adapters. Provider credentials, cancellation, quotas, and
usage accounting follow the normal decision execution path; request media is
not included in gateway telemetry. Non-image bytes and configured image
allowances reserve request budgets before dispatch, and provider-reported usage
is charged on completion.

Native Antfly embedding aliases preserve the runtime input contract: legacy
content-part arrays produce one vector per part, while ordered `{content: [...]}`
objects produce one vector per object. They retain runtime usage, backend, and
`model_identity` metadata. A caller pin that conflicts with the configured pin
returns 409 before inference. Matching pins are enforced at the runtime, and a
successful response with a missing or different identity fails before publication.
Native remote calls use the same embedding credential source and shared quota
identity as typed embedding calls. They also share endpoint precedence:
explicit alias URL, `ANTFLY_INFERENCE_URL`, deployment `inference.api_url`, then
the process-local runtime when available. A local runtime does not override a
configured remote embedding default. Hosted adapters preserve legacy item count;
ordered native groups and native identity pins require an Antfly executor.
Embedding-space/artifact pins and decision method/calibration metadata retain
meaning. There is no cross-model embedding or decision fallback.

Named transcription defaults apply to language, timestamp-aware decoding and
diarization. Request values take precedence, including explicit `false`.
Audio reads request temporal segments with `audio_options.timestamps` or
`audio_options.diarization`; dictation keeps timestamp decoding enabled by
default. The TypeScript `readAudio` helper forwards the typed audio options. Named transcribers retain their
credentials when inheriting the runtime URL: `bearer_token` takes precedence
over `api_key`, followed by the default runtime credential. Sessions preserve
the selected alias and its credential policy for every follow-up.

Hosted OpenAI, Cloudflare, Vertex, and Apple recognizers are audio leaves in the
same document service as local ASR. Configure the named `transcribers` on the
inference host (standalone forwards these configs to its embedded runtime).
Reads accept audio document sources and `retain_artifact`, preserving source
IDs and temporal evidence. Composed readers bind `transcribers/<name>` with
`input: audio`; hosted network calls require `allow_remote: true` throughout
the composition. Provider credentials stay in deployment configuration.

Image-capable Antfly generators also serve image requests through
`/read` and appear in the reader catalog. They use the generation executor
with a default literal-transcription prompt when the request omits a prompt.
Document audio bindings use a transcriber or a generator with audio input.
Document extraction binds a structured extractor that accepts the resulting
text and schema.

The reader catalog advertises the deployed listener's JSON and framed
request-size limits under `inference_capabilities.transport_limits`. Batch
media and pixel limits also apply. A composed image reader supports framed
image attachments on `/read` and reports the outcome of each page. Native
indexing publishes accepted page text and retains available PDF text and OCR
coverage information when a page is unresolved.

Durable `/read/jobs` submissions use the same model resolution and recognition
defaults as synchronous `/read`, including `readers/`, `transcribers/`, and
`generators/` targets. Request options, including explicit `false`, override
configured defaults. Both read and extraction jobs accept typed `audio_options`.
The effective backend selector and request options are persisted before dispatch.
Hosted provider configurations stay runtime-owned, and the document executor pins
model identities for replay. Non-audio read results carry `audio: null`; audio
reads carry metadata with nullable duration and optional temporal evidence.

Hosted recognition does not currently provide token measurements. Configure
`max_total_tokens` on each hosted transcriber (or its document binding) using the
provider/deployment's hard per-call token bound. A missing or zero bound rejects
reading before provider I/O. Each call spends that full allowance against the
shared document budget, including refinement and verification. Responses report
this capacity as `usage.unmeasured_tokens`; `usage.total_tokens` includes it,
while `prompt_tokens` and `completion_tokens` contain only measurements. This is
budget accounting, not a billing estimate. Durable checkpoints preserve and
restore these charges once without invoking the provider again. Unknown duration
remains `audio.duration_ms: null`.

Synthesis uses existing `text_to_speech` configs. OpenAI supports its configured
speech formats; Vertex supports MP3, WAV and Ogg Opus; ElevenLabs currently
supports MP3 at normal speed. Unsupported formats and S3-output options fail
explicitly. Provider usage is omitted when unavailable; character counts or text
tokens are not invented as billing estimates. Provider API references:
[Google](https://docs.cloud.google.com/text-to-speech/docs/reference/rest/v1/text/synthesize)
and [ElevenLabs](https://elevenlabs.io/docs/api-reference/text-to-speech/convert).

An official OpenAI client can use the gateway directly:

```python
from openai import OpenAI

client = OpenAI(
    base_url="http://localhost:8080/ai/v1",
    api_key="your-antfly-api-key",
    max_retries=0,
)
for event in client.chat.completions.create(
    model="generators/support",
    messages=[{"role": "user", "content": "Hello"}],
    stream=True,
):
    print(event.choices)
```

The TypeScript `AntflyClient.inference` API shares database authentication.
`models()` lists canonical targets; `invoke(operation, body, signal)` returns the
live response, including SSE or audio, and issues each mutation once. The
existing typed `InferenceClient` and generated API client remain available.
Antfarm's **Inference gateway** page (`/gateway`, under Models in the sidebar) lists the same IDs and supports
cancellation, streamed output and synthesized audio. Chat samples enable streaming
only when the selected model explicitly advertises gateway streaming support.
Delayed discovery and catalog refreshes preserve edited JSON and explicit operation
choices; opening a different model deep link starts a fresh draft.

Session streams rewrite public handles after assembling complete SSE events,
including multiline `data` fields. Both the native gateway and proxy preserve
SSE metadata and limit each event to 1 MiB. Incomplete events at EOF are discarded.
Session creation rejects an upstream expiry that has already elapsed.

## Fallback, limits and telemetry

A chain validates every candidate against the full request before executing.
The failed link's `condition` explicitly controls fallback. `on_error` and
`always` permit only explicit transient upstream rate-limit/unavailable responses;
`on_rate_limit` permits rate limiting; `on_timeout` explicitly permits timeouts.
Invalid input, credentials, refusals, malformed output and cancellation do not
switch models. Headers or any emitted SSE data permanently commit the target.
Retries and fallback share at most eight attempts and one total deadline.

Batches inherit the caller's attempt cap for every item and one total deadline.
Malformed successful upstream responses become non-retryable errors for their
individual items; subsequent items still execute and retain their IDs. Validation
uses the generation response contract and preserves provider extension fields.
Generation usage is null when the provider supplies no counts; measured usage,
including the provider's total token count, is retained through batch execution.
Each item executes with a buffered response, including local and qualified
connection targets; only the completed batch envelope is sent to the client.

The proxy owns physical placement. Gateway fallback owns logical model changes.
`X-Antfly-Inference-Attempts-Remaining` and
`X-Antfly-Inference-Timeout-Ms` can reduce the server's limits. Gateway-to-runtime
calls carry a single downstream attempt; nested proxies cannot multiply retries.
Independent client retries are separate invocations; configure the SDK policy
explicitly. Disconnects cancel upstream work. Public request admission is
acquired once for local calls; gateway outbound limits and remote runtime
capacity remain independent.

`/ai/v1/models` preserves native grouped fields and the OpenAI `data` list.
Descriptors include task, executor, backend identity, limits, execution policy,
`gateway_capabilities`, availability and freshness. The legacy capability-name
array retains its existing shape. Chain execution policy reports the reachable
attempt bound, capped at eight, and whether those attempts can select a
different backend model. Native `generate` operations remain `generate` across
remote Antfly aliases and chains, including streaming calls. Vendor executors use
their chat protocol for the supported common subset.
`/db/v1/connections?include=models` uses the
same registry view and bounded connection-discovery cache. `named-inference` is
a reserved virtual connection for configured aliases. Qualified vendor
connections use their task adapters and connection-scoped credentials; a
capability denial cannot be bypassed through a model alias. Public descriptors
exclude credentials and upstream URLs.

Physical model entries retain known task roles in `tasks`. A single role also
sets `task`, allowing Antfarm to select its operation; multiple roles require an
explicit operation choice. The proxy preserves these roles in its merged list.
The `predictors` group contains native ML schemas, including ordered feature
names and input/output counts, on both AI and ML inventory routes. Incompatible
schemas across a proxy pool cannot receive a prediction capability lease.

Discovery shares the caller's deadline and cancellation through proxy route
preparation, admission, fan-out, cache waits, provider batches, and model
transports. Proxy hops forward the remaining budget. Expired callers do not
populate the provider failure cache. Native decision models retain the `deciders`
role independently of legacy `classifiers`. Out-of-range remote dimension
metadata remains unknown and cannot overflow the public dimension type.
Unclassified catalog entries cannot erase known task roles for the same model.
Remote discovery merges native task groups (including chains, synthesizers, and
predictors) with task-qualified OpenAI `data` descriptors, preserving distinct
roles and deduplicating each model/task pair.
Predictor schema discovery has an
additional five-second family ceiling and queries at most sixteen distinct
transports. Prediction-capable Antfly connections participate alongside alias
transports. Their schemas retain the same `connections/<id>/models/<model>`
identities used by general discovery and proxy capability leases.

`X-Request-Id` identifies the gateway invocation;
`X-Antfly-Upstream-Request-Id` preserves upstream correlation when supplied.
Per-attempt telemetry records the requested alias, resolved target/backend,
connection, latency, time to first streamed output, status/errors and actual
provider token usage when present. Prompts, media, tool arguments, secrets and
billing estimates are excluded. Refusals have a distinct `DecisionRefused` code;
abstention and empty selections retain their decision semantics.

Streaming telemetry shares SSE event framing with session rewriting, including
multiline data and CR/LF line endings, and reuses bounded JSON parsing storage
for each attempt. Oversized usage records are omitted from telemetry while their response bytes
continue downstream. Worker audio reads run in cancellable tasks, so deadlines,
cancellation, and response events remain active while a client is idle. Cleanup
joins the reader before releasing the request.

## Session affinity

A transcription session is bound to its authenticated credential, one gateway
owner, one connection and one proxy endpoint incarnation. Public handles replace
backend session IDs in ordinary responses and incremental session events.
Sessions never fail over, including when an endpoint is replaced at the same
address. JSON and framed audio requests use the same pinned identity; upload
metadata cannot select another endpoint or model. Framed appends retain their
attachment content type. Raw `/stream` uploads preserve `format`, `sample_rate`,
and `commit` and forward bounded audio chunks while returning events before
upload EOF, through both proxy and gateway, including the local worker boundary.
Unknown or expired handles
fail closed. Session lifetime is translated from the backend expiry when
creation completes, so upstream creation latency does not consume the new
handle’s remaining lifetime.

Session creation and JSON follow-ups validate upstream envelopes before accessing
fields or rewriting handles. Malformed successful responses return a gateway
error and cannot create an affinity handle.

With multiple gateway or proxy replicas, configure sticky routing to the owner
that created the session, using the returned
`X-Antfly-Inference-Affinity` handle or a load-balancer affinity cookie. Each
layer must preserve its own owner. Handles are process-local; there is no implied
shared session store or recovery after process restart. The bounded owner maps
hold at most 4096 sessions, including pending creations and handles held by
in-flight requests. Expiry sweeps skip in-flight handles. Successful audio
appends and raw streams renew the full idle TTL at completion; polling and
failed requests do not renew it. Deletion invalidates a handle immediately, and
stale completions cannot revive it or modify a replacement.
Creation reserves an unpublished handle before contacting the upstream. Failed
calls release their reservation; successful calls activate the reserved handle.
The native owner preallocates publication storage, so activation does not allocate. Use a single replica
when owner-affinity routing is unavailable.

The gateway and Colony proxy serve both `/ai/v1/decisions` and its imperative
alias `/ai/v1/decide`. Both use the same scoped `decide` policy operation. Operator operations also
include read, rewrite, dictate, transcription sessions, synthesis and
prediction. Capability leases remain bound to authorization, operation, route
generation and endpoint incarnation.

## Conformance

`scripts/ci/zig-inference-gateway-conformance.py` starts a remote-only Antfly node
and controlled HTTP fixtures. It exercises an official OpenAI SDK, HTTP/SQL
named decisions, fallback restrictions and budgets, task adapters, predictor
schemas, sparse vectors, synthesis and the complete session lifecycle. It does
not call paid providers. Gateway/shared-executor tests and proxy tests cover
post-commit failure, quotas, admission ownership, credential isolation and stale
endpoint/session handling.

### Public execution policy

Public inference on database API nodes is **disabled by default for this release**, in both managed Cloud and self-hosted deployments. Enable it explicitly to use the public gateway, direct connection invocation, or public inference routes:

```yaml
public_inference:
  enabled: true
```

**Upgrade migration:** deployments already using public inference or direct connection invocation must add the setting above before upgrading. Existing provider configurations and credentials alone do not enable public access. Internal indexing and query inference do not require opting in.

When disabled, the server rejects public named execution, batches, every session operation (including GET event streams), and direct connection invocation with HTTP 403. The linked local inference API also denies public writes. Administrator credentials do not bypass deployment policy. Existing inference RBAC and admission limits still apply when enabled.

Gateway model discovery remains authorized by `inference:read` and returns `public_inference_enabled: false` while disabled. It still lists the models installed on this node, each with its `compatibility` and any `error`, and marks every entry `invocable: false`. Named aliases, connection models, and predictors are omitted, so no remote upstream is probed. Calling any listed model returns HTTP 403 until public inference is enabled. Antfarm shows the installed models with an enablement message. Internal provider calls used by indexing, extraction, and SQL/query execution remain available; this is independent of inference admission and provider configuration.

Colony owns tenant enablement and provisioning this setting. The Kubernetes operator preserves it in `AntflyCluster.spec.config` for standalone and distributed deployments. Entitlements, approved targets, and billing limits remain separate control-plane responsibilities. This setting is deployment configuration and changes take effect when the deployment is restarted; it is not a tenant-writable API toggle.


## Caller deadlines and unknown outcomes

Public inference invocations, direct connection invocations, batches, and sessions
accept one `X-Antfly-Inference-Timeout-Ms` header. Configure the finite default and
maximum in the node config:

```json
{
  "public_inference": {
    "enabled": true,
    "default_timeout_ms": 120000,
    "max_timeout_ms": 600000
  }
}
```

A caller can request `300000` milliseconds for a slower model. Values must be
ASCII decimal integers between 1 and the configured maximum. Duplicate headers,
zero, signs, whitespace, overflow, and excessive values fail with HTTP 400 before
provider submission. The maximum cannot exceed one hour, and the default cannot
exceed the maximum. Omitting the header uses the configured default.

The gateway converts the budget to one monotonic deadline at admission. Body
processing, quota and queue waits, authentication to providers, retries, fallback,
and streaming all consume that deadline. Batch items inherit it. Earlier ingress
deadlines and stricter provider limits take precedence. Compatible transports
forward the remaining budget immediately before sending headers, after quota
admission, connection setup and send-lock waits; another attempt cannot restart it. Configure a downstream Antfly gateway's maximum to permit the forwarded
budget as well.

Task adapters without transport send proof report `upstream_submitted: null`
and `phase: execution` once execution has begun, with an unknown outcome and
`retryable: false`. Absence of proof must never imply that replay is safe.

A gateway timeout before response commitment returns HTTP 504 with `error.code`
`Timeout`, a `request_id` matching `X-Request-ID`, and these fields:

| Field | Before dispatch | After dispatch |
|---|---|---|
| `phase` | `admission` | `upstream` |
| `upstream_submitted` | `false` | `true` |
| `outcome` | `not_submitted` | `unknown` |
| `cancellation` | `not_required` | `requested` |
| `retryable` | `true` | `false` |

Submission means request bytes may have reached an upstream (or work was handed
to the local executor); it does not acknowledge that
the provider accepted or billed the request. After that point a timeout cannot
prove that upstream work stopped or that replay is safe. Cancellation is requested
on deadline expiry or client disconnect, and Antfly never restarts inference to
recover a disconnected response. Providers and uninterruptible native calls may
finish after cancellation. Durable result retrieval and idempotency are separate
capabilities.

Once SSE headers commit, a timeout or disconnect terminates the stream; a second
JSON response would corrupt it. Retain the initial `X-Request-ID` for correlation
and treat an incomplete stream as an unknown outcome. Stalled streams consume the
same total invocation budget as streams that keep producing output.

### Moving an existing provider API to equivalent ingress

A database operator can keep the logical provider URL in existing recipes and
configure a different HTTPS ingress for future inference. Set the following
environment variable on the API nodes that admit declarations and the workers
that execute them, then restart those processes:

```sh
ANTFLY_PROVIDER_EQUIVALENT_ROUTE="https://public.example/ai/v1 https://private.example/ai/v1"
```

Both bases must refer to the same logical deployment, including authorization
audience, tenant isolation, available model revisions, and inference behavior.
The operator attests that equivalence for **every** caller of the logical base
in the process. The transport forwards the request's provider credentials.
Keep separate deployments, mutable aliases pointing to different weights, and
credentials selecting different tenants outside this mapping. Presigned URLs
and providers that sign the original HTTP host require their own adapter support.

Use the exact logical base spelling from the existing configuration. The pair
accepts HTTPS DNS names with an optional port and an explicit API path without
a trailing slash. The client preserves the operation path and query, verifies
TLS for the destination, and disables redirects and ambient cookies for mapped
requests. The mapping applies to provider HTTP clients, including named
inference connections. It does not change endpoint selection for unrelated bases.

For an existing corpus, install the binding on each node before changing a
declaration. When the physical base is also the instance default, artifact
admission can recognize a route-only edit to a pinned Antfly model. It compares
the proposed adapter settings against the installed declaration of the same
name and kind. On a match it retains the original logical recipe, byte for
byte. Catalog identity, accepted generations and downstream consumers continue
to use that recipe. Future requests use the bound transport. Keep the binding
installed across restarts. Admission logs a successful match as
`reuse=attested_ingress` with the artifact or index name.

For example, an existing OCR reader with `provider: antfly`, a model pinned to
a commit digest, and `url: https://public.example/ai/v1` can be submitted with
the URL omitted when the instance default is `https://private.example/ai/v1`.
Embedding declarations can also pin the computation with the adapter’s 64-character
lowercase hexadecimal `model_identity` digest. Changing the prompt, auth
reference, revision or another producer setting uses
ordinary catalog admission. A mutable model alias or a different deployment
cannot establish equivalence through its model name. Use the existing logical
recipe when an adapter cannot prove that a change is confined to transport.
