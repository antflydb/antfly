# Decision API implementation

Standalone inference accepts both `POST /decisions` and `POST /decide` under
the `/ai/v1` and `/ml/v1` prefixes. The authoritative schemas live in
[`specs/openapi/ai/decision.yaml`](../specs/openapi/ai/decision.yaml), and
[`docs/reference/decisions.md`](../docs/reference/decisions.md) documents requests,
responses, provider configuration and examples.

The public contract uses `input`, named question and answer arrays,
`choice` questions with `choices`, `score` questions with ordered `levels`, and
`predicate` answers with `probability`. Choice values are strings, every
question has a unique name, and scores are expected zero-based ordinal indices.
These conventions align with OpenAI Decisions. Supported hosted providers accept
multimodal evidence under the [gateway decision contract](../docs/reference/inference-gateway.md#public-contracts).
Native trained/embedding decisions and browser execution retain their text
restrictions. Antfly also adds embedding similarity, multi-choice set selection
and text batches.

## Execution and presentation

`lib/decisions/root.zig` validates the public contract and presents public
responses. Trained adapters lower questions into the existing private extraction
representation. Laya/OpenDecider and the declared GLiNER decision head retain
complete distributions, confidence diagnostics and optional action-head
probabilities. This internal reuse does not publish a second standalone API.

GLiDE checkpoints (`pkg/inference/src/models/glide.zig`) skip the extraction
lowering. `decideJsonWithAdmission` routes them directly, as it routes
EmbeddingGemma, but through the extraction admission unit, host lease and bounded
request heap (`ExtractionV2Input.decide_glide`). `pipelines/glide_prompt.zig`
ports the reference `prompt.py`: one prompt per input and question, with predicates
as `true`-first noul options and score levels rendered as `label: description`.
`pipelines/glide.zig` tokenizes every prompt before admission. It packs
length-sorted, right-padded micro-batches under the reference 16,384
padded-token budget and halves a micro-batch that admission rejects. Each readout
forward returns `[B, 255]` logits; a temperature-scaled softmax over the question's
options produces the distribution. Presentation reuses the complete-distribution
`decisions` rows and `trainedResponse`. Warm requests clone the loaded model's
manifest instead of re-reading its sidecars. `ANTFLY_GLIDE_TRACE=1` prints a
per-phase wall-clock trace on stderr, a single-request diagnostic.
See the [GLiDE guide](../docs/guides/models/glide.mdx).

`lib/decisions/trained.zig` owns the private trained adapter. Its historical map,
`state` and `noul` vocabulary is confined to implementation details and Jev's
upstream provider format. HTTP requests, SDK results and SQL `ai_decide` use the
public named arrays and `predicate` vocabulary.

`/extract` retains entity, relation, attribute, record and ordinary
classification workflows. Decision-only Laya and EmbeddingGemma models are
excluded from extractor discovery. Public extraction rejects the removed
Boolean and ordinal decision modes and embedding decision options, and no longer exposes a
standalone `decisions` output. The unreleased contracts have no compatibility
aliases.

## Embedding decisions

EmbeddingGemma 2 advertises `embedding_similarity`, separately from trained
`typed_decisions`. Geometry defaults (`task_type`, `dimensions`) belong to the
request; acceptance and `calibration_id` belong to individual questions.

Answers expose cosine similarities, the fixed `cosine` metric, model identity
and prototype hash. Similarity values are not probabilities or confidence.
Single choice abstains on ties or failed thresholds. Multi-choice uses a manual
cosine threshold or qualified calibration for every label and distinguishes a
nonempty selection, a valid empty set and abstention. Its margin is the nearest
absolute distance to a label threshold; single choice uses the top-two gap.

Prototype caching, model identity verification, cancellation and resource
admission remain shared with managed inference. Calibration binds the model,
geometry, renderer, question prototypes and selection mode. Threshold quality
still needs application-specific held-out evaluation.

## Cascades

`lib/decisions/cascade.zig` owns the cascade contract: compilation, canonical
identity (`definition_sha256`, credentials excluded), band evaluation over
public answers and per-input trace assembly. Stage execution is injected.

The shared decision runtime (`pkg/antfly-embedded/src/functions/runtime.zig`)
is the only executor, so the gateway's `deciders/<name>`, SQL `ai_*`
functions, decision enrichments and resolver adjudication share it. The
registry stores each stage as an ordinary decider under `<cascade>#<stage>`, so
quotas, generator resolution and normalization are unchanged. Definitions and
static capabilities compile once into registry-owned plans. Native model
discovery runs only when the stage is reached, under the cascade deadline and
failure policy. Stage entries
are hidden from gateway resolution and the catalog, and configured names
cannot contain `#`. `evaluateCore` dispatches cascades before admission;
inputs sharing a cascade, routing scope and questions escalate together, and
each stage re-enters `evaluateCore` as an ordinary batch.

Cascade admission intersects the stages' configured static contracts; actual
native model capabilities are checked when a stage is reached. Questions are
limited to choice and predicate. Normalization validates each answer by its
own decision method, because typed and generated stages can answer in one
batch. Escalation reads successful answers only; whole-stage and per-input
failures follow `on_failure` and never fall through to another stage.

## Batches and limits

A single request uses `input` and returns `answers`. A batch uses
`inputs: [{id?, input}]` and returns ordered `data: [{input_index, id?, answers}]`.
Questions are shared across inputs. Token usage is aggregate and is not counted
again for every answer. Public limits are 128 inputs, 64 questions, 2–64 choices
or levels, 1 MiB per input and 16 MiB per request; model and executor limits can
narrow these ceilings. Executor admission counts inputs separately from their
expanded questions.

GLiNER Decide-1B admits one input per wire request. Decision enrichment
`batch_size` controls concurrent one-document requests; it does not combine
documents into a multi-input Decide request. The default batch size is
supported. Request sizes include the complete schema/question prompt, and
requests exceeding a qualified bound fail instead of truncating.

## SQL, providers and bindings

The shared decision provider serves `ai_decide`, `ai_choice`, `ai_score` and
`ai_probability`. `ai_decide` accepts the public question array and returns the
full public response; convenience functions return scalars. Embedding
abstention returns SQL NULL for `ai_choice`. See [FUNCTIONS.md](FUNCTIONS.md)
for query scopes, budgets, materialization and enrichment.

Antfly HTTP providers use `/decisions`; linked providers use the same direct
entry point. OpenAI uses its generated official request and response types.
Jev's upstream map format is translated privately. Gemini Decisions
(`functions/gemini.zig`) serves both `gemini` and `vertex`: questions travel
under positional keys because upstream keys are restricted, rounded
distributions are rescaled, and blocked input is a refusal. Vertex AI resolves
Google credentials through the shared credential manager. Normalization checks the
configured provider capabilities and complete distributions, preserves model
and usage metadata, and rejects malformed outputs. Score labels survive every
adapter. Multi-choice requires the embedding provider capability.

The CLI command is `antfly-inference decisions`. Existing C and language
binding method names (`decide`/`Decide`/`decideRaw`) consume the current JSON
contract. Generated OpenAPI and SDK types are refreshed together with manual
client methods and tests.

## Validation scope

Contract tests cover per-question policy isolation, duplicate names, batches,
labels, diagnostics, empty sets, abstention and rejection of removed aliases.
Provider HTTP mocks cover Antfly, Jev, OpenAI and Gemini serialization, authentication,
budgets and normalization. Managed real-model tests exercise the checkpoint,
prototype reuse, identity pins, HTTP presentation and cancellation on Metal
and CPU. A small Laya fixture checks transport and batch conformance; it is not
an accuracy evaluation. GLiDE prompt text and token ids are compared
byte for byte with reference captures (`zig build test-glide` with
`ANTFLY_GLIDE_REFERENCE` naming the capture directory), and its contract
mapping and presentation have unit tests.
`pkg/inference/scripts/glide/capture_reference.py` writes those captures from
the checkpoints' own Python reference, and `zig build bench-glide` replays them
to compare readout logits and measure throughput.

These checks qualify the API revision. Production quality and throughput claims
need current workload evidence; earlier performance artifacts retain their
original source provenance.

Post-call limits use metered failed outcomes in partial execution. Typed
windows drain and account all completed siblings before validating results or
enforcing actual token usage. An overrun clears the stage invocation's answers,
preserves per-item costs (zero for unsubmitted inputs), and prevents later
windows from being sent. Reaching the allowance exactly preserves completed
answers and rejects only unsubmitted inputs. Generated windows and repairs use
the same allowance; each physical call's usage is apportioned only among its
actual inputs, with estimates explicitly labelled. Strict callers
still receive an error; cancellation, deadlines and allocation failures remain
fatal. Direct generated enrichments also retain their physical execution report
on a post-call limit failure, and an exhausted allowance prevents another call.

### Cascade agreement

Later stages may set `require_agreement: true`. The shared cascade executor
compares the preceding and current normalized votes, scoped by `when.question`
or across all questions. Choice strings must match; predicate probabilities
must lie strictly on the same side of 0.5. Bounded stack scratch sorts at most
64 question names, without allocating per-result plans or reparsing prompts.
A disagreement stops that row; `keep_previous` on a guarded failed attempt
records unverified agreement. Both states block scalar and predicate consumers
while retaining raw answers and usage. `ai_decide` retains the complete trace.
Trace validation recomputes the gate from the frozen definition and answers.
Absent and explicit-false guards preserve existing canonical identities.
Configuration boundaries omit disabled guard fields before forwarding or
persisting definitions, preserving the epoch-30 wire shape. This normalization
runs on caller-owned trees or configuration copies, outside per-result execution.
Enabled guards require reader epoch 31 in persisted producers and resolver
policies; unguarded cascades retain epoch 30.


Confidence bands consume measured probabilities. A dynamically proxied
verdict-only answer is rejected before its producing stage commits success if a
later band needs that answer. Band validation checks every unscoped question,
including questions after an earlier in-band answer. Valid upstream or local
vetoes stop first, so terminal categorical votes remain valid evidence.

Guarded stage receipts record sorted `agreement_questions` for each comparison
that actually ran. Proxy consumers verify those selected votes without compiling
the upstream policy. Historical full traces with ambiguous omitted scope abstain;
metadata-only summaries retain their existing contract. Flat upstream dependency
projections are stage provenance and cannot override a supplied public trace.

Choice and predicate evidence validation is shared by local stages, upstream full
traces, and resolver thresholds. Complete stage dependency projections carry
`upstream_revisions_version: 2` and an explicit `upstream_revisions_complete`
boolean. Uncertainty does not consume the 32 actual dependency slots. Version-1
markers remain readable and older hashes can be recognized without authorizing
identity verdict reuse. Cascade definitions are pinned independently of model
revisions; validated historical vetoes can still abstain offline at the node limit.
