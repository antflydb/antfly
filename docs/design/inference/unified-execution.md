# Inference preparation and execution

GGUF, safetensors and imported ONNX models share preparation and execution
contracts. Architecture adapters describe model semantics and checkpoint layouts;
backends retain their tuned kernels and whole-model implementations. Deployment
uses the existing platform and driver interfaces without an external inference
framework.

## Ownership

Paths below are relative to `zig/pkg/inference/src/`.

| Owner | Responsibility |
|---|---|
| `architectures/model_definition.zig` | Backend-independent configuration and loaded weight sources |
| `models/session_contract.zig` | Resolved task, processor, padding, pooling, normalization and modality semantics |
| `backends/session.zig` | Published session contracts and typed backend acquisition across wrappers |
| `backends/compute_context.zig` | Common backend construction, exact typed imports and shared context lifetime |
| `execution/program.zig` | Optimized IR, composed node mappings and input/output/weight/state bindings |
| `execution/executable.zig` | Preparation, reusable execution, output placement and optional diagnostics |
| `execution/model_candidate.zig` | Admission and dispatch of specialized whole-model implementations |
| `execution/physical_buffers.zig` | Assigned outputs, transfers, workspace and bounded invocation frames |
| `execution/decode_state_runtime.zig` | KV/recurrent/paged state ownership and advancement |

`execution/root.zig` exposes the common `ModelProgram`, `prepare`, `Executable`
and `BackendContext` boundary. Imported, directly constructed and traced graphs
use the shared fixed-point optimizer. Public and state bindings follow composed
node mappings through rewrites. Already analyzed graphs can borrow their cached
analysis and immutable weights during shape specialization.

## Execution invariants

- Select a backend or specialized candidate using dtype, shape, layout, storage,
  semantics and required features. A model candidate may decline before
  submission; errors after submission propagate without replaying partially
  advanced state through another implementation.
- Separate legality from profitability. Placement accounts for computation,
  launches and transfers while preserving exposed outputs and stateful regions.
  Unsupported signatures fail explicitly or use an observable admitted fallback.
- Bind eligible operations to planned physical outputs and workspace. Native
  schedules and compatibility arenas remain available behind their existing
  admission rules. Logical lifetimes include reordered submissions and aliases.
- Retain storage leases for views and published results across frame reuse,
  executable eviction and producing-session teardown. External contexts must
  outlive values that do not retain their context themselves.
- CUDA capture retains stable operand, output and workspace addresses. Completion
  protects reuse and retirement; captured executables retire before their storage
  owners. Reset and cancellation preserve the existing state/capture guards.
- Resident stage contracts keep intermediates on their admitted backend. Explicit
  host export reads directly from the producer. Typed transfers preserve storage
  bytes or reject the operation; they do not silently convert through F32.
- Diagnostics record actual dispatch, allocation/reuse, transfers and bytes,
  cache behavior and fallback. Nested transfer audits cannot weaken an outer
  strict policy. Planner-only assertions do not establish execution parity.

## Model binding and retained native execution

Model configuration, checkpoint names and model layer composition belong to
architecture and backend adapters. `backends/embedding_gemma2_cuda.zig` binds EG2
configuration and statically composes existing CUDA operations. The operation
bindings in `ops/cuda/encoder_multimodal.zig` contain no model configuration or
checkpoint imports. Historical device exports remain artifact ABI compatibility
names; new host APIs use operation names.

`ops/cuda/retained_execution_cache.zig` owns reusable buffers, capture, completion
and retirement. Its compile-time recipe supplies admission geometry, complete
capture identity and compatibility checks. The model adapter compares the entire
configuration, numerical policy and resolved route before reusing a graph. This
separation introduces no runtime kernel interpreter or virtual dispatch.

Prepared media rows enter the existing `ModelRuntime` prefill request as a
borrowed `execution/resident_rows.zig` value. Geometry, physical readability and
provider identity are checked before state reset or KV mutation. Separate wrapper
objects require an explicit live operation capability proving the same provider.
The synchronous call does not retain borrowed rows. Token lookup and prepared
rows then use the same qualified Metal transformer and tail schedules, chunking,
KV ring policy and output intent. Intermediate chunks can publish KV only.
Automatic media selection is limited to the qualified F16 profile; explicit
modes and unsupported precision retain their existing selection rules.

These changes reuse `ModelProgram`, `Executable`, candidate admission and physical
buffer planning. They do not make the portable whole-model Tile prototype a
production replacement for native tuned programs. Numerical sharing and schedule
qualification remain separate from moving model ownership.

## Shared stage adapters across supported models

`architectures/frontends/` owns the semantic stage adapters for Whisper's
encoder/decoder, dense Qwen-family decoding and prefix programs, companion and
patch projectors, embedding media, structured extraction heads, and contextual
marker classification for GLiNER-DECIDE. The loaded
session publishes them through `execution/model_frontend.zig`; capture,
`ModelProgram`, `Executable`, precision and physical buffers remain shared.
`execution/capture.zig` owns common host ABI validation and single-output
publication, including failure cleanup. Architecture adapters retain vocabulary,
mask, rotary, configuration and checkpoint interpretation.

GLiNER boundary task orchestration lives in
`pipelines/gliner_boundary_program.zig`. Its DeBERTa/Ettin CUDA checkpoint-role
and qualified geometry selectors live in `backends/structured_encoder_cuda.zig`.
The reusable CUDA operation bindings are `resident_structured.zig`; numerical
programs, deterministic profiles and F32/BF16 gates remain unchanged.

LightOnOCR and Qwen hybrid execution use operation-named retained native owners:
`bounded_decode_graph.zig`, `recurrent_prefill.zig`,
`paged_prefill_attention.zig` and `recurrent_device_policy.zig`. These own their
existing graph/SDK/storage lifetimes and admitted schedules. Historical device
exports, optional-library ABI names and telemetry remain compatibility names.
The migration does not apply Gemma4's shared-KV policy to other architectures.
Whisper keeps encoder-decoder/cross-attention state; Qwen keeps its own dense or
recurrent state, rotary geometry and cache contracts.

Task CLIs for reading, transcription, extraction and decisions accept the same
explicit PJRT CPU/CUDA precision and memory policy. A task requesting XLA loads
a PJRT session and cannot silently use the native preference that compiled
partitioned generation uses for its seed. Automatic native placement retains
its existing order, and CUDA policy still requires explicit feasible device and
capacity bounds.

Direct task placement is independent for each stage: an explicitly placed
Whisper decoder receives its own manager policy, including split encoder/decoder
artifacts. Provider policy is fixed before creating a serving node. Task controls
are forwarded to execution or rejected when the selected task/provider cannot
honor them; parser acceptance alone is not support. Transcription uses the shared
request-owned PJRT encoder/decoder cache when the learned-position contract and
arithmetic policy qualify. Explicit cache enablement fails on unsupported paths.

`pipelines/pjrt_generation_request.zig` owns one stable execution request shared
by HTTP generation and direct text/media reading. Its compute provider, graph
cache and generation pipeline retire in that order's reverse, under the provider
guard. Callers retain the model handle, generation slot and prepaid media lease
through destruction. The loaded session owns compiled specializations and model
parameters; the task supplies messages and stopping/publication policy. Direct
reading cannot substitute a native compute backend for a PJRT session.

GLiNER-DECIDE's F32 schema classifier uses the same marker encoder/readout stage
as typed decisions. Its exact dense 1B artifact and actual CPU or GB10 PJRT
provider metadata and the default GEMM policy select separate bounded profiles:
one request, at most 64
prepared sequences, each at most 1024 tokens. The current classifier executes
one physical row at a time and rejects an explicit larger extraction batch.
BF16, other devices, quantized
artifacts and span-head extraction receive no qualification from this route.
The compiled executor does not acquire the eager model mutex or construct a
native backend; each session call owns its provider admission and execution lane.
Independent pinned-logit and direct/HTTP tests qualify the actual serving path. Captured symmetric-window bias uses shared integer position
algebra in `graph/attention_bias.zig`; it does not embed a dense per-head mask
for every layer. Only linear position/bound vectors and scalar values are
constants. Independent 512- and 2048-token upstream captures check this definition
without widening the serving envelope or PJRT's program-size guard.

CUDA marker classification has a separate artifact-bound full-context policy:
the exact dense Ettin 1B identity may use its 7999-token configuration. An
8192-token physical budget retains up to eight short rows, or one full-context
row. Unknown and quantized artifacts keep the conservative limit. This
does not widen span extraction's independently qualified 1024-token processor
window. Managed qualification fixtures use the real registry publication gate
and hardlink shared immutable weights, rather than inventing capability metadata
or modifying the default model directory.

CUDA singleton Q4/Q8 schedules use the same immutable recipe for ordinary and
assigned-output projection. Exact row/width/column checks bind the function, ABI,
threads and grid before submission. Upstream SM89 opt-in qualification is retained;
reusing a packaged kernel in a GB10 oracle does not widen that serving gate.
Video color conversion stays in the shared embedded-module owner; RGB rescaling,
processor options and patch interpretation stay in the model adapter. The shared
image-layout proof covers both cached and uncached resident resize paths.

## Kernel ownership and validation

`ops/kernel_descriptor.zig` describes operation semantics and requirements;
`ops/kernel_geometry.zig` shares geometry with legality checks. Backend plans
retain SIMD/BLAS, packed quantization, native GPU schedules and profitable region
fusions. Compile-time recipes share GGUF encoding mathematics without imposing
one accumulation or scheduling policy on every backend.

See [kernel authoring](kernel-authoring.md) for source ownership, typed schedules,
regeneration, source identities and hardware qualification. Portable Tile model
execution remains a prototype; its scope and commands are in
`zig/pkg/inference/src/tile/README.md`.

Preparation and lifetime regressions live with their implementation owners,
including `execution/executable.zig`, `execution/model_candidate.zig`,
`execution/transfer_audit.zig` and `backends/imported_onnx_session.zig`. Run focused
scopes from the inference package with the pinned Zig compiler, for example:

```sh
zig build test-embeddinggemma2 -Dmetal=false -Dcuda=false \
  -Dtest-filter='ModelProgram' -Dtest-filter='prepared physical'
zig build check-kernel-ownership test-tile-kernels
```

Enable the backend under test for physical device coverage. Qualify numerical
changes with independent references, retained native resource/schedule checks,
and controlled baseline/candidate timing before retiring a fast path.

## Indexed routes and resident encoder/decoder requests

Prepared route variants retain a node-to-alias table and compressed consumer
index. Refresh classifies each source once per pass, including source-wrapper
consumers, before removing unsafe aliases. Exact frame dispatch reuses the same
index; warm alias lookup does not scan the graph or alias table. The existing
monotone selection fixed point and provider validation remain authoritative.

Whisper's ordinary PJRT stages preserve portable attention through model
program capture so XLA owns its lowering. On Apple Silicon, the GoMLX
CPU PJRT plugin v0.117.2 passed both released Whisper Small fixtures:
public-loader encoder and decoder parity with Native, and full-window
resident bank and first decode parity with the full-prefix path.

The shared PJRT capture policy at `59d19fe609` applies the same portable
graph pipeline before specialization for all captured stages. The Apple
Silicon CPU cohort passed seven released-checkpoint tests. EmbeddingGemma2
passed public text parity and the vision, composition and embedding
stages in F32 and BF16. The measured final image embedding cosine was
0.99988–0.99992 across the two cases. GLiNER2.5 passed DeBERTa backbone
parity. Both Whisper Small fixtures passed again. Gemma 4 E4B QAT GGUF
passed positional-table HLO serialization, which exercises compilation
input construction but leaves numerical execution to a separate fixture.

With the same plugin, released Gemma 4 E4B passed image, audio and video
projection parity and short resident decoding against full-prefix
execution. The mixed embedding fixture supplied the model's per-layer
token IDs. F32 logit differences were below 0.0001 and BF16 passed its
F32-relative error and greedy-token checks. DECIDE-1B passed exact F32
direct and HTTP classifier parity. These tests exercise model execution
and serving correctness on CPU; they provide no latency gate.

Whisper compiled requests use the resident PJRT bank publication owner. Prefill
produces self K/V and immutable encoder cross K/V; subsequent single-token
programs consume those banks and runtime learned positions. Decode reachability
stops at cross K/V before binding encoder projection inputs, so those weights
and encoder activations are not copied, uploaded or projected again per token. Masks
remain dynamic, including fully masked rows. Two non-donated generations and
buffer headers are admitted before execution, and cancellation prevents bank
publication. The task owns transcript, timestamp, language and retry semantics.
Explicit decoder-cache controls are propagated through direct, serving and
benchmark transcription paths. Unsupported arithmetic retains ordinary execution;
explicit enablement rejects unsupported or denied state. Encoder source storage
is borrowed immutably for the request, and source or mask changes reject reuse.

Resident executable inputs and outputs have an explicit layout contract. Padded
self-attention keys are excluded by predicates, independently of score magnitude.
Single-query CUDA LayerNorm accumulates mean and variance in F64 before F32
affine operations and publication; matrix and activation precision remain
unchanged. This preserves the independent native F32 accuracy gate. Non-finite
logits reject the generation before any prior cache buffers or cursor change.

BF16 decoder branches retain their BF16 publication boundaries while CPU and
CUDA GPT residual streams accumulate in F32. Automatic reduced-precision
caching requires the qualified CPU residual policy; CUDA BF16 keeps ordinary
execution automatically. Explicit CUDA BF16 resident programs resolve the default
GEMM policy to deterministic vendor GEMM without changing the shared client's
policy or ordinary programs. Explicit GEMM overrides remain authoritative.
Compact rotary coefficients are shared across heads, preserve F32 angle order,
and use widened trigonometry before the original BF16 publication. Ordinary and
resident causal attention share exact visibility predicates instead of finite
mask sentinels. Together these repairs pass the sampled Qwen context matrix,
including the frozen error limits from the two previously failing contexts.
Accuracy qualification retains its independent F32 reference, relative-error
limit and generated-token checks. This does not establish performance across
models or qualify automatic CUDA BF16 selection.

For the default CUDA BF16 resident schedule, single-row linear projections use
F32 products and a reduction over row-major weights. Existing BF16 publication
boundaries remain intact; inputs are not rounded to obtain this schedule.
Multi-row projections and attention keep the qualified vendor GEMM path, and
explicit GEMM overrides retain their original behavior. This lowering uses the
shared HLO compiler rather than a model-specific native kernel. On shared GB10,
the qualified Qwen3-0.6B short-prompt comparison improves from 138.0 ms uncached
to 111.0 ms cached; the 1,173-token prompt improves from 1,059.0 to 169.9 ms.
A same-binary ABBA control improves the accurate cached short-prompt baseline
from 176.4 to 110.6 ms. All three pass exact-token, quality, median, p95 and
AA/BB gates. CPU/CUDA projection oracles, the continuation matrix through 2,047
initial tokens and 16 continuation steps, and three frozen failing-context
limits also pass. These are Qwen request-latency results, not broader serving
or model qualification; automatic CUDA BF16 selection remains gated.

KV capacity remains bucketed in 64-row increments. Prefill query geometry is
separate: prompts below 64 rows use power-of-two query buckets, bounding padded
work below twice the logical prompt without creating an unbounded shape cache.
F32 causal text prefill has a 512-row query policy independently of KV capacity;
explicit deterministic CUDA BF16 caching uses the same bound. F32 requests
prefer the whole-prefix matrix schedule when a shape-only speculative
lease admits its complete peak beside the charged banks. The probe creates no
provider objects, gives no future quota credit, and releases its lease before
execution. Quota or pressure retains bounded queries without publishing a
speculative failure; cancellation and unexpected errors propagate. The request
can supply a different explicit query bound through the
existing prefill-chunk setting. The physical query shape, including padding,
never exceeds that bound: non-aligned limits select an existing canonical
bucket beneath the ceiling (for example 64 rows under a limit of 65), retaining
tuned shapes and the same bounded specialization cache. Every chunk publishes its valid rows before the
next chunk. Intermediate queries produce a checked hidden row without loading
or executing the unused vocabulary head; only the final chunk's last-row logits
reach sampling. The capture identity and output admission distinguish these
variants while sharing their decoder body. Reports include the actual completed
prefill-step and skipped-head counts. Recurrent layouts retain their
separately qualified shape. Bidirectional media prefixes retain whole-prefix
execution. Their frontend publishes one checked layout for host inputs, padded
embeddings, positions, PLE, visibility and the fixed six-input packet; admission
and materialization consume that same layout. Before selecting caching, the
whole decoder prefill peak must fit beside retained KV state. Automatic quota
or pressure denial releases that reservation and reuses the prepared prefix
through ordinary execution; it never retries submitted decoder work. Explicit
cache requests retain their original admission error. A requested query ceiling
is accepted when it covers the complete padded prefix and otherwise rejected
rather than changing visibility.
CPU BF16 retains its qualified whole-prefix cached route.

The opt-in full-window test exercises Qwen3-0.6B's actual 40,960-token capacity
on CUDA F32: 40,959-token prefill, the final decode step, over-window rejection
without cursor publication, and logits/token agreement between 512- and 256-row
query schedules. This is execution and numerical coverage, not full-window task
accuracy or a claim about bidirectional media.

Automatic state admission declines
quota and transient-pressure denials before execution; explicit cache requests,
cancellation and provider failures preserve their errors. Neither path replays
submitted numerical work. An explicit query bound that requires resident state
also preserves its admission error rather than silently using a larger query.

Opaque serial native calls use the same prepared Source owner as dispatched
calls. The original scratch floor, final Tensor container, owned shape arrays
and allocator headers are declared before numerical entry. KV outputs and
foreign resource owners retain independent custody through final publication.

Whisper position metadata uses checked per-row extents for both encoder and
full-prefix decoder batches, independently of batch size. Prepared absolute
embeddings enforce their configured context before weight access and transfer
input ownership before fallible preparation.

The native CUDA automatic shared-KV policy is restricted to the qualified
SM121 device, exact dense geometry and complete unique Q4 donor inventory with
checked tensor shapes. Other devices and artifacts retain compatibility policy;
explicit experiments retain their existing overrides. Default donor mirrors are
funded during managed model load from their checked BF16 matrix extents, on top
of the original packed-weight floor. Config-backed GGUFs use the same inventory
qualification as generator-only artifacts; raw constructors retain their
caller-owned resource contract. If optional mirrors
do not fit, admission retries the mandatory artifact before construction and
passes that compatibility policy directly to the constructor. Explicit operator
requests retain their original admission errors. Projector dispatch
consults the loaded execution owner, rather than treating a process-wide policy
as proof that a particular model installed the plan. Automatic decode replay
requires that installed automatic policy, a bounded request KV reservation and
the existing greedy/capture safety gates. Shadow checkpoint queries reject
actual typed replay before reading or mutating source KV.

Reader epoch draining has distinct compatibility and retirement owners. A queued
incompatible head owns its compatibility drain; cancellation or timeout removes
that hold and wakes the next FIFO waiter. An adopted final-page resource instead
keeps the epoch in retirement until its last outstanding cleanup completes.
Cancelling a waiter cannot reopen that retirement or weaken epoch join bounds.

The server broker installs `execution/tensor_dispatch.zig` callbacks; synchronous
Source preparation, batch signature qualification, admission, lane entry and
output custody belong to execution. Tasks no longer import a server dispatch
implementation for their production stage interfaces. Direct encoder/decoder
tasks qualify resident incremental receivers through `decoder_stage`; custom
dispatchers retain their scheduling contract. Encoder placement decisions publish
exact capability/ABI fallback reasons through the uniform diagnostic report.
Full-prefix host and resident decoders share one input signature bound per
request. Token and encoder-mask slices remain borrowed. An optional all-ones
query mask grows in the request owner and is reused at later steps.

`execution/qwen_embedding_workspace.zig` owns bounded Qwen embedding workspace
geometry, declared admission, receiving banks, and retirement. The task supplies
token rows, pooling intent, and its numerical lane. Source cohort admission and
backend gates retain their order. A stale cold description can retry before
numerical execution, and a submitted operation keeps its original failure.
The EmbeddingGemma2 execution planner shares cohort limits across direct text
and prepared media. The text packet sizing and physical encoder row geometry
share one admission calculation for compact and padded schedules.

`execution/audio_schedule.zig` owns the existing audio instruction tape and its
arena layout. Alias lifetime propagation uses ML's same allocation-free liveness
implementation, preserving the tape's splitting/coalescing reuse policy and
escaping views. Instruction-capacity and checked storage-size bounds apply before
arena allocation. This does not establish complete physical ownership of every
operation executed by that tape. Prepared clipped projections declare an explicit
input-clamp workspace as well as their output. Serial projections share one
scratch tail, with its view metadata funded before replay. The tuned fused
projection remains first choice; an unfused fallback consumes the supplied span
without allocating a clamp tensor. Optional scratch pressure preserves the old
output bank. A staged, backed-off upgrade can later fund a separate scratch bank
without invalidating queued output references or resetting replay selection.
Both placements use the same checked view geometry and byte bounds. Partial
upgrades retire only their own quota and views before retry.
The merged seq2seq route accepts mixed inputs. Tokens, masks, and branch
controls use host tensors. A qualified encoder in the same provider context
passes its activation directly into the merged decoder. Self and cross K/V
feed backend tensors directly into the next invocation on imported ONNX CPU,
Metal, and CUDA. Exact cache shapes use the provider comparison before
allocating metadata for a compatibility case. The decoder
reads only the final vocabulary row. The serving broker gathers compatible
resident rows into admitted backing and keeps each request's output rows
separate. Fixed batch exports run through the serial mixed-input route. CPU
serving uses that route by default and batches when the collection window is
explicitly enabled.

Standalone self K/V can keep its allocation under an independent K/V charge.
Admitted pooled outputs retain their physical lease. An omitted cross output
can move its prior cache to independently admitted backing. Admission pressure
preserves the producer pin where a separate reservation would exceed limits.
The model loader selects the ordinary full-prefix decoder when an optional
merged export lacks a supported operator, mixed-input ABI, or compatible
geometry. Receipt and checksum failures remain errors.

Metal reports the device's instantaneous worker-process allocation gauge alongside
tracked project allocations. It includes vendor resources visible to the driver;
it is neither a per-request peak nor a second ownership ledger. No inferred
"untracked bytes" subtraction combines these separately sampled scopes.

## Remaining migration boundaries

Issue [#1166](https://github.com/antflydb/antfly/issues/1166) also requests a
complete migration of execution policy. Shared kernel ownership and the common
preparation API do not by themselves complete these remaining requirements:

- The remaining eager token-prefill route binds each admitted `ChunkCursor`
  attempt through `execution/decoder_prefill.zig`. The runtime supplies
  scheduler eligibility, direct execution exclusion, resize permission,
  output intent and the numerical inputs together. Generation coordinates
  scheduler turns and publishes progress after successful runtime completion.
  The CUDA replay-capacity and native prefill chunk-size decisions named in
  #1771 already live in `decoder_storage.zig` and `decoder_prefill.zig`,
  respectively. The Qwen3-VL projector owns the checkpoint-derived image
  limits and prompt budget clipping used by admission, image preparation,
  pinned CUDA uploads and singleton publication. The Qwen processor
  descriptor owns parsing for both projector families. The singleton
  publisher's unused batched planning branch was removed. Seven local
  checks verified processor parsing, header geometry, admission and exact
  pinned upload sizing, including text-only requests without allocation.
  The Qwen2-VL fallback also forecasts visual rows and host working
  bytes from the same encoded-image header pass. Generation sums
  those actual visual rows in prompt order and keeps the existing
  per-image allowance. Nine local checks passed, including repeated
  image references, agreement with prepared pixels, and rejection
  of out-of-range processor integers. The fallback workspace forecast
  now takes the peak of codec decode and resize with the live RGB
  input, including earlier prepared images in both phases. Codec
  allocations above the forecast still acquire credit through the
  runtime allocator. Eighteen focused checks passed, covering retained
  inputs, late growth, denial, cancellation and refunds. Generation
  transfers each prepared image to the encoder after validating the
  full prompt. Normalized pixels retire after patch-row construction
  and host patch rows retire after patch embedding. The borrowed encoder
  callers share the same short patch-row lifetime. Seven Native and
  Metal checks passed locally, and Spark passed all four CUDA and
  cleanup checks, including parity against the Native image producer.
  ColQwen document scoring uses the same consuming encoder for native
  streaming and compatibility projection. Its imported-session route
  retires each input after the session returns. A pre-submission decline
  preserves the entire input cohort for compatibility, while failure
  after consumption retires only the remaining images. Six Native and
  Metal checks and two Spark checks passed, covering held outputs,
  imported and native allocation failures, and provider parity.
  The imported vision input now adopts the normalized pixels directly
  into its host tensor. The tensor releases the pixels on session exit,
  and the prepared image keeps cleanup responsibility if shape allocation
  fails. Four focused checks passed, including pointer identity at the
  session callback, allocation failure and Native/Metal output parity.
  Qwen2-VL and the Qwen3-VL split patch projection now borrow their
  host patch rows through the shared compute input contract on Native.
  The patch row owner outlives the input handle and projection call.
  Six focused checks passed, including the Native no-copy contract,
  actual ColQwen projection parity on Native and Metal, and allocation
  failure and cancellation cleanup.

- Imported ONNX and architecture graphs share the bounded specialization owner
  in `execution/specialization_cache.zig`, with stable executable handles,
  allocation-before-eviction admission and explicit retirement. Their limits
  remain workload-specific. Traced resources are scoped to the exact backend
  context; switching contexts retires device bindings while preserving semantic
  graphs and analysis. ONNX initializers retain their shared immutable context.
- ML interval planning, interpreter/native/Metal handle retirement and the
  physical buffer plan share one dependency liveness analyzer in
  `lib/ml/graph/passes/memory.zig`. Reachability, actual submission ordinals,
  selected outputs and their lifetime bounds are explicit policy. Physical
  backing-view propagation and conservative donation groups retain their
  storage-specific rules. Allocation-failure tests cover interval growth and
  transfer of interval ownership into the reusable-slot plan. Backward runtime
  input groups share one checked remapping helper: removed nodes contribute no
  binding, surviving inputs retain their backend owners, and invalid mappings
  fail before allocation. Production and diagnostic Laya training share it.
- Assigned outputs and workspace cover admitted Native/CUDA descriptors and
  Metal's physical frame routes. Exact backend services attest each complete
  program's input, literal, alias, kernel and workspace ownership before replacing
  compatibility admission estimates. Unsupported regions and private temporary
  owners retain their existing envelopes. CUDA prepared projections declare
  supported reduced/packed conversions and vendor workspace; these declarations
  preserve their tuned launches rather than replacing them with generic math.
  Automatic F32 scalar residual fusion preserves the original product and sum
  roundings. Native, Metal and current CUDA artifacts write the assigned
  destination in one pass. Older CUDA artifacts use two launches into that
  buffer. Authored CUDA residuals retain their contracting kernel.
  Ordinary F32 matrix multiplication stages a dynamic RHS transpose in assigned
  workspace and reuses the projection family's original SIMT/vendor policy.
  The current RHS is validated on every invocation rather than treated as an
  immutable cached weight; transpose and vendor workspace remain disjoint.
  Eligible CUDA frames capture stable output, workspace, mutable-input and
  immutable-literal banks. Binding roles, exact context identity, immutable
  handle ownership and copy/launch costs gate admission. Explicit literal
  overrides use ordinary execution without mutating captured storage. Recording
  and instantiation failures fall back before compute submission; submission
  errors propagate. Captures retain address leases; published outputs and foreign
  captures prevent mutable frame reuse. Cancellation and unsupported signatures
  retain ordinary execution with explicit replay decisions in diagnostics.
  Bounded CUDA decoder and audio execution seal their stream workspace recipes
  in `execution/stream_workspace.zig`. Admission and dispatch consume the same
  size, alignment, event sequence and published span. The providers own learning,
  shape-specific backing and retirement. Legacy arenas with incomplete recipes
  retain their compatibility accounting. Physical replay, bounded decoder replay
  and EmbeddingGemma2 capture share a checked recording end before reclaiming or
  reusing addresses.
  Qualified CUDA projection and head-normalization regions attest assigned
  outputs and temporary banks through the physical coverage check. Synchronous
  Metal regions skip legacy partition graph and output banks after selection.
- `model_definition.zig` owns artifact loading. Native and PJRT sessions share
  one failure-atomic host preparation path for normalization, resident/lazy
  weights and prefetch ownership. CUDA reuses its admitted manifest snapshot
  when opening that source, retaining early device/artifact preflight. Prefetch
  guards are installed only after the final session owner is in place.
  `models/load_plan.zig` derives checked artifact/tokenizer preparation peaks,
  retained weights and run-admission geometry. PJRT host load estimates credit
  only aligned F32 tensors proved to alias an actual safetensors mapping, and
  only when captured architecture/adapter policy preserves those views. BF16,
  unaligned tensors and rewriting preparations keep their independent host
  representation charge. CPU provider operands and the bounded CUDA arena
  remain charged; aliases never enlarge an operator's memory envelope.
  `models/session_loader.zig` owns
  primary/component backend attempts, artifact selection, construction guards,
  preparation order and failure rollback. Serving supplies health, admission
  limits/leases, eviction and close protection through synchronous borrowed
  services; its callback context never becomes the loaded model owner. The
  session's resident-preparation provider retains the actual model context
  through wrappers while receiving the published admission/interruption policy.
  Construction peaks remain leased until preparation succeeds; component load
  ordering and immediate cancellation checkpoints retain their existing rules.
  `compute_context.zig`, prepared executables and model candidates separate
  further responsibilities. Optional specialized hooks use typed
  operation regions (decoder, replay, relative/window attention, encoder,
  projection, vision/audio, speculative verification and token selection).
  Historical public method names are compatibility adapters; new implementations
  extend operation descriptors/regions, preserving each admitted native schedule.
  `graph/execution.Context` declares backend, model-weight adapter, execution
  control and compiled-backend dependencies explicitly. Serving and offline
  compilation use that same typed contract instead of pipeline-shaped structs.
  Backend pointers are borrowed from their real owner; temporary context values
  never become the owner of cached executors or physical bindings. Immutable
  model configuration is borrowed, avoiding a full metadata copy per step;
  cache keys canonicalize semantic fields, ignoring struct padding and prefix
  allocation addresses while hashing prefix bytes. Native and Metal whole-model
  executors share `execution/session_decoder.zig` for immutable definition ownership.
  Definitions own configuration slices and survive executor retirement. Runtimes
  share metadata within the same allocator lifetime or clone it into their own
  allocator before request allocator retirement; failed migration preserves the
  original definition. No metadata allocation or reference counting occurs per
  decoder step. Tied heads, optional
  scales and omitted-projection aliases live in the architecture weight adapter.
  Self-contained Metal session runtimes have an explicit loaded-session/config,
  KV dtype and shared-expert-cache owner key. Transient request backend wrappers
  retire context-bound bindings while preserving that independent owner.
  Replacement is failure-atomic; borrowed CPU/PJRT runtimes retain their stricter
  backend lifetime. Repeated-request qualification forces distinct wrapper
  addresses and checks logical decoder reset and exact output parity.
  Embedding indices explicitly select host IDs or a resident tensor. Traced
  host-ID placeholders need no materialized tensor; imported integer tensors
  retain their resident fast path and exact integer fallback.
- Resident stage contracts, exact typed transfers and strict readback auditing
  are implemented. Text encoders use the session's declared resident capability
  by default, with an explicit host override. `execution/sequence_pool.zig`
  owns mean, CLS, max and last-token pooling, including flattened token rows,
  masked NaNs, empty mean rows and exact integer gather fallback. It batches
  pooling/normalization and materializes only requested final vectors. The
  existing fused masked-mean/L2 program accepts checked generic dimensions;
  historical Nomic request/method/native symbols remain compatibility bindings.
  Single-row means reuse that program to normalize other pooling results.
  No new Metal shader is needed. Prepared normalized heads skip empty batches.
  Producers that already return final normalized host rows declare that output
  contract explicitly; requested host vectors consume the original host ABI
  without uploading them solely to download them through a resident wrapper.
  Owning consumers write prefixes and normalization directly into their cold
  output bank. Compatibility row copies declare their exact packet, input and
  allocator-header overlap before execution; admission checks the complete
  request against the actual retained allocator owner after trimming.
  Before reserving a partial task floor, metadata-only preflight rejects a
  known impossible sum of that floor and the mandatory fresh output bank.
  This grants no quota; otherwise feasible requests retain ordinary contention
  and each Source still admits its complete execution geometry. Token usage
  follows successful output consumption and survives scoped wrapper teardown.
  `execution/submission.zig` owns command scopes, preserving foreign batches,
  cancelling only owned unsubmitted work and avoiding replay after submission
  errors. Nine generic command callbacks live in `CommandSubmissionRegion`;
  historical decoder methods route to the same backend implementations.
  Declared text input planning is shared by embedding and reranking. It retains
  input order and integer precision, supplies positions/additive attention bias,
  and sizes input/temporary storage before allocating bias buffers. Host token
  outputs retain pooling semantics when imported graphs flatten sequence rows.
  CUDA max reduction uses negative infinity as its identity, including fully
  masked rows. Retained native targets keep their existing launch resources.
  Migrating every remaining task to resident chaining and moving all
  KV/recurrent execution choices behind runtime owners remains incremental.
  Reranking, GLiNER, NER, classification, sparse embeddings and the explicit
  host encoder API share the tensor-stage dispatch entry. Prepaid serial stages
  retain explicitly supplied guards; custom dispatchers retain gate ownership.
  Cancellation before acquiring a guard never releases another owner's lock,
  and a failed numerical call releases its guard without replay. Wider task
  guards and stateful cache scopes keep their existing lifetimes.
  `execution/decode_batch.zig` now owns uniform, mixed prefill/decode and packed
  batch metadata assembly, including per-sequence physical KV views, recurrent
  caches and position ownership. Generation supplies typed state and geometry.
  Batch layout and its callers use the runtime owner directly.
  `execution/decoder_work.zig` owns borrowed queued prefill/decode records, resident
  prefix geometry and validation. Bounded device bursts read an immutable token
  budget rather than dereferencing task continuation state. Task publication and
  stopping/streaming policy remain in generation. The physical scheduled forward
  is owned by `execution/decoder_step_executor.zig`: it receives explicit context,
  queued work, padding, continuation control and lane access, without a task
  pipeline or tokenizer. It owns frame submission/readback cleanup, bounded
  device bursts, KV reservation rollback and CUDA epoch retirement. The reader
  epoch calls it directly; a separate task adapter publishes completed results
  while retaining the scheduler turn and lane. A shared execution-access record
  preserves FIFO/phase priority and cancellation-independent cleanup.
  `execution/decoder_forward.zig` owns logits/hidden-state and compiled token
  dispatch behind a borrowed runtime context, without task or tokenizer
  dependencies. It derives eager query geometry from live decode state and
  selects compiled token or logits execution. Ordinary speculative draft and
  verification queries also use that owner for physical windows, target
  reservation and failed-forward rollback. Host logit windows retain their
  producer allocator; proposal acceptance and prefix selection remain task
  policy. Resident token slots own handoff,
  readback and cancellation-independent retirement across ordinary and pending
  decode. A bounded acceptance cursor owns reserved-prefix accounting and KV
  advancement for published burst tokens. Ordinary and scheduled prefill share
  runtime post-chunk donor maintenance before publishing their cursor.
  Generation supplies semantic eligibility, schedules turns and publishes
  results. Positioned-prefix scheduling borrows one typed runtime request
  rather than the generation pipeline. It retains one executor through the
  queued chunks, shares the wait/claim/cancellation-drain protocol with ordinary
  decode, and merges task counters once after completion. Server batching keeps
  grouping, deadlines and publication while passing typed numerical work.
  Native whole-model execution shares the last-logits implementation;
  retained hidden outputs point to the real backend, never the temporary adapter.
  `execution/decoder_storage.zig` owns pool geometry, metadata-only CUDA request
  pools, checkpoint geometry, route capacity and lazy reservation policy. Native,
  Metal and generation reuse it while explicitly preserving architectural versus
  compact stored-layer layouts and host-mirror choices. Remaining specialized
  task transitions and compatibility arenas retain their explicit owners.
  Decoder storage installs the request-local replay bound before CUDA KV writes.
  Prepared-media and text prefill share chunk policy, and decoder prefill
  selects the prepared-media KV window before numerical submission.
  Eager and compiled prefill use the same speculative in-flight row bound.
  Decoder storage validates the opt-in sampled ring against scheduling and
  compiled routes and selects cooperative KV metadata scopes. The decoder
  runtime checks Metal driver-frame eligibility. Generation supplies the
  request's grammar, scheduling and output intent.
  The checkpoint runtime validates the loaded route and append limit before
  KV mutation. Preparation, snapshot export and restore share the donor
  geometry builder while retaining their existing serialization contracts.
  The checkpoint cohort passed 152 selected host tests with 62 skips, including
  the E4B donor geometry, conflicting requests and exact append boundary.
  The hosted-audio fixture required loopback access for the same binary.
  Incremental encoder-decoder callers supply new tokens and their absolute
  starting position. Native, compiled and merged decoders validate the position
  before submission and advance it only on success. Merged seq2seq ONNX
  decoders resolve input/cache bindings at construction, then validate outputs
  before committing them. An empty cross KV output retains the previous cross
  KV. Token history stays with the caller.
  Canonical KV owners prepare unpublished attachment, full prefill, generated-token page growth,
  shared-tail copies, window trimming, replay reservations and view metadata
  before committing either owner. The unchanged-ID path preserves the existing
  table without allocation or a history copy. At reservation/page boundaries,
  paired plans prove an unchanged combined ID prefix before copying only new
  IDs; growth, COW, window trimming and unsynchronized views use full copies.
  Grown host tables retain their allocating owner through state teardown;
  generation admission declares their
  checked host footprint and both simultaneous plans' ID-array scratch
  separately from device scratch. Serial batches take
  the peak after request-state death; coordinated participants add their live
  metadata. Metadata synchronization failures propagate before publishing a new
  view. Canonical truncation stages both owners before the final backend
  notification and paired metadata commit. Session admission combines distinct
  prepaid workspaces before applying explicit operator limits once. Independently
  declared opaque scratch remains charged even when a prepaid arena covers the
  invocation workspace. Opaque providers and incompatible state transitions
  retain compatibility ownership. Host-table
  retention alone does not certify every device cancellation/drain endpoint.
  Ordinary F32 attention reuses the existing physical producer: CUDA singleton
  batch rows write directly into their output parent, and Metal cold paged
  layers reuse their reserved page-offset storage and supplied destinations.
  Both validate the current canonical storage before using these routes and
  preserve their original launches and retirement owners. These ordinary
  optimizations grant no complete-Frame or capture credit; learned private
  decoder/audio temporary arenas retain compatibility ownership.
  Eligible Native F32 incremental audio decoders instead prepare one authored
  single-token schedule through the common physical pool. The architecture
  supplies operation order and state bindings; its existing numerical forward
  consumes the prepared views. Cross K/V projections write directly into the
  original KV slabs, and self attention receives actual live prefixes without
  allocating slice headers. Declared contiguous initial prompts use a separate
  causal/multiquery schedule with the original tiled arithmetic and explicit
  scratch. Both phase banks are funded together, with shared KV funded once;
  undeclared or mismatched initial queries retain eager execution.
  Managed decoders share immutable graph, descriptor, liveness and layout facts
  through a bounded Model cache; weights, KV, Frames and execution epochs stay
  private. Shared metadata retains its admission Domain, with final quota refunds
  deferred through the actual retirement boundary outside execution. Retained
  shared metadata and pending mandatory KV remain in the full request fit.
  Cold metadata has independently admitted storage, physical banks have exact
  additional declarations, and the old request envelope remains intact. Source
  stamps revalidate under the Model gate; construction capabilities are consumed
  before the cache owns its stable execution epoch. Teardown releases callbacks
  after leaving execution. Unknown allocator contracts, reduced formats and
  unsupported schedules retain compatibility; this migration does not certify
  every decoder or imply performance acceptance.
- Native decoder templates retain only backend-free placement, buffer layout and
  output-policy facts. Graph runtime and decoder preparation use the same layout
  builder; each decoder program creates fresh physical pools and revalidates the
  current provider policy. It does not construct unused graph executors or a
  device mesh. Escaping outputs retain their storage lease independently of the
  program, graph and template lifetime.
- `execution/speculative_activation.zig` owns predictor rounds, including draft
  chains, logits and accepted activation handoff. After a gated or BitNet
  prefix submits, a prepared vocabulary-head miss completes from its resident
  final row. Gated frame submission failures propagate before output publication.
  The physical decoder owns verification suffix geometry and pending
  tensor/scalar selection; task code
  retains acceptance, grammar, stopping and streaming. Unused private adapters
  are removed while public compatibility entries remain.
- `execution/decoder_prefill.zig` assembles plain embedding rows once and keeps
  hidden rows resident through projection. ColQwen document and query paths
  export final scoring vectors. Complete source-plane and destination-namespace
  checks precede copies; packed or opaque sources retain the host path.
  Qwen multimodal prompts replace image rows one producer at a time without
  exporting supported resident embeddings. Unsupported image storage converts
  only that source, without replaying earlier producers or assembled rows.
  Gemma prompt entrypoints share the same ordered replacement owner; nonunit
  embedding scales preserve their original CPU arithmetic. The extra resident
  prompt destination receives no admission credit or reduced memory floor.
  Native and GGUF vision weights use one patch-encoder/projector definition
  through typed format adapters. Debug captures are optional; ordinary output
  avoids the unused normalization readback and final host-vector duplicate.
  Host position addition, ordered pooling and native kernel schedules remain.
  Resident projection inputs and final dense-row materialization use the shared
  sequence-pooling owner. Tasks supply pooling, prefix width, normalization and
  finite-output requirements; the execution owner preserves full-width resident
  normalization before export and the original prefix-copy order.
  Projected image inputs own a typed host/resident row source; the model producer
  resolves placement while preserving early resident projection, later host
  preparation and video priority. Prompt tasks consume borrowed row views through
  the same numerical composer. Incremental-input cleanup qualifies actual session
  pairs and supervision in its execution owner. Florence's full-prefix and
  incremental decoder paths share architecture bindings and ordered vocabulary
  head selection; tasks retain suppression construction, EOS and publication.
  Eligible scalar Native F32 readers reuse the same immutable Definition cache
  and private physical schedule. The original full task permit moves into the
  Source owner without another KV reservation. Construction cleanup drains
  before scheduling selection; physical retirement precedes numerical unlock
  and metadata refunds. Reading telemetry copies actual decoder Frame counts
  before teardown, excluding encoder and vocabulary-head execution.
- Metal installs synchronous assigned pair/QKV regions for complete F32
  projection heads through the production partition executor. Row-one regions
  use the existing source ownership. One semantic descriptor recognizes independent
  projections, the optimizer's fused pair/second-output marker and grouped
  concat/projection/slice forms. Source preparation and assigned regions share
  those exact node identities. Region-only heads retain physical output plans
  without pretending to own individual primitive kernels. Public host-output,
  host-to-resident and resident-input entrypoints consult the same provider-owned
  preparation hint for eligible managed fixed heads. They share the existing
  Source owner, release the FIFO selection before cold funding and reselect it
  before execution; the hint grants no admission credit. Managed multirow
  no-bias heads can prepare one
  immutable packed weight/bias pair after the original compatibility call has
  established source slots. The actual Source cold phase funds both host
  metadata and backend roots outside execution gates, then creates a fresh
  request-bound profile. Publication rechecks the exact source request under
  execution and index exclusion after funding; concurrent losers refund their
  unpublished allocation. Pre-entry source checks acquire the actual index or
  validate the entered metadata owner. Its scope fields share the singleton HOST
  charge. Dispatch retains the original direct GEMM/split policy
  and waits its exact private command buffer before publishing outputs.
  Each reuse retains its actual operation ticket, independently owned metadata
  and cleanup boundary; SDK payload death and model-close cleanup both gate
  refunds. Models sharing a backend and admission Domain share the same cache
  binding, counted once by held-model conservation snapshots. Mixed graphs,
  MPS/MPP selectors, raw receivers and direct decoder APIs retain compatibility
  ownership. Canonical single-partition pair and QKV heads use complete
  payload accounting when the synchronous region owns every output and either
  imports the activation into its assigned bank or verifies the exact resident
  input. The packed multirow variant attests the live pack and uses its planned
  split workspace. The retained weight pack keeps independent cache admission.
  Attested primitive frames skip compatibility output banks and promotion caches.
  Mixed scopes and entries without an attested region keep conservative admission.
- CUDA prepared projections describe eligible BF16-rounded output separately
  from F32 publication, activation conversion and vendor workspace. Cold
  preparation loads the original widening program; dispatch retains the
  original GEMM and widening order. Capture uses assigned activation staging,
  rounded output and vendor workspace. A rounded projection with a separate
  activation mirror uses ordinary execution.
  A witnessed RMSNorm BF16 auxiliary can supply activation rows without another
  conversion. Allocator alignment is explicit metadata; SDK binding rechecks
  the actual primary and auxiliary leases against the current frame. External
  mirrors, offsets and unknown alignment retain compatibility ownership.
- `execution/testing/model_formats.zig` compares deterministic one-layer BERT
  and sliding-window decoder graphs loaded through real ONNX, safetensors and
  GGUF parsers. Deliberately lossy Q8_0 weights use an independently rounded CPU
  reference, with a `2e-4` execution tolerance. Decoder K/V stays resident across
  four transitions; held earlier outputs detect frame overwrites. Immutable
  matrix packing is warmed before strict readback checks. This matrix validates
  format equivalence; it does not benchmark packed quantized serving kernels.
- Execution diagnostics publish one owned report for actual invocation or
  pending-phase observations: transfers and bytes, accepted dispatch/submission
  and wait units, specialization decisions, selected Native bodies and workers,
  known fallback producers, and registered host/device allocation owners. Batch
  participants and pending outcomes survive model retirement. Each pending
  owner sums instrumented transfer and submission units, backend callback
  returns by backend, and callback host wall time
  through readback and cleanup. Metal serial audio reports cold selection
  decisions even before a schedule has bank gauges. A ready schedule reports
  its eager/replay choice and latest planned, bound and charged bank sizes.
  The managed stage also records funding pressure, stale funding requests,
  declined publication and published arenas at the provider handoff.
  Reports retain the initiating failure
  and count the observed callbacks. Inter-phase work and GPU completion remain
  outside the sums. Registered owner intervals can include concurrent activity,
  and lifetime peaks are labelled as such.
  Successful frames and entered Native calls copy their prepared payload admission
  coverage into the report, including the existing compatibility reason. This
  describes prepared accounting rather than a numerical fallback or quota grant.
  Assigned regions report selected regions, accepted callbacks, and covered
  nodes from the finished Frame across CUDA and Metal. A recorded callback
  is separate from a graph launch. Instrumented Metal legacy region-policy
  counters remain absent until their actual planner runs.
  Unobserved fallback reasons and opaque vendor/private allocation domains remain
  unavailable. These scoped observations do not claim a whole-backend census or
  an exclusive invocation memory peak.

### Compatibility routes still in production

| Signature | Owner and boundary | Replacement and qualification needed |
| --- | --- | --- |
| Metal graph with a deferred producer or specialized region | Product-add, dense F32 single- and dual-scaled add, eligible shared transpose-dot groups, and F32 gather-after-bias can publish through assigned regions inside the prepared frame. The scaled-add route uses the existing fused shader and shares scalar-product matching with the compatibility route. Physical Metal at `1b33d39ea0` verified both operand orders, retained outputs across reuse, and one fused dispatch for the dual-scaled case in both prepared and eligible compatibility execution. The cancellation case verified separate product rounding. At `c4ad51d61a`, baked-only constants had no live physical allocation. A scalar also published as an output retained its backing and returned the same value. A complete frame skips the compatibility region planner. At `c6489b548c`, an unplanned dense F32 dot consumed its deferred weight transpose and returned the assigned destination with exact matrix orientation on physical Metal. When the transpose itself is published, its assigned kernel writes the dense transposed matrix. Both dot results and the published transpose match the reference element for element. Unqualified representations still use their supported routes. | Map remaining deferred edges to their existing tuned regions and prove producer lifetime, command count, numerical parity and held outputs before removing the corresponding allocating branch. |
| Metal vendor projections and raw decoder entrypoints | Eligible prepared F32 MPS projections bind planned inputs and outputs and retire their matrix views with the command buffer. At `3cbdc9d93b`, the first result remained correct after a second assigned MPS submission with different input, with zero intermediate device-to-host accesses in both calls. Compatibility admission still covers opaque SDK workspace. Eligible raw decoder frames reserve one shared graph scratch bank across layers and bind direct-Q, hidden, projection, and hot FFN slots from it. Physical Metal at `60486c69ee` also verified the assigned packed pair and QKV routes against Native values, including output offsets, resident dispatch, retained outputs and allocation-failure bounds. Dense batched attention and both paged-slot routes validate assigned Metal destinations through the same physical bounds, runtime, alignment, type and write-custody checks. Paged attention returns an independently retained view and accepts disjoint spans of one allocation. Other vendor or raw decoder signatures can still retain provider-visible scratch. | Assign the remaining provider-visible inputs, destinations and scratch. Retain admission for opaque SDK storage and qualify cancellation and retirement before removing redundant envelopes. |
| Whisper with an undeclared or unsupported causal prefill shape, or with denied prefill workspace | The accepted single-token plan keeps its own bank and KV charge. When the prepared phase is unavailable, the first causal block fits the admitted workspace and subsequent tokens use cached decoding. Successful consumption retires the one-use prefill frame and its host inputs. A joint phase admission denial retires the cold attempt before retrying with the decode plan alone. Construction diagnostics record the requested phase outcome separately. At `074f568642`, physical Metal tests verified encoder publication and a foreign-provider Whisper handoff without host transport. | At `e7b4110b5a`, the Native fixture cancelled during cross-cache construction, retained prepared weight ownership and retried successfully. Spark GB10 transcribed the same English clip five times with the shared Whisper Small checkpoint, returning identical text with cached K/V. At `3f0c53809f`, Spark also cancelled during cross-cache construction with the released weights, verified that the caller retained the weights, rebuilt the cache, and transcribed the same clip five times in the same model session. At `5a45d64ec0`, eager CUDA admission used the actual retained F16 cross-cache width while keeping the F32 projection and conversion allowance. The physical masked-attention oracle verified both cache widths. Five calls each with the default and explicit reduced policies returned identical Whisper Small transcripts with cached K/V. At `7e8e97c714`, both constructors included declared prefill rows in the compatibility workspace bound. Native and Metal passed the workspace, admission and decoder tests. Spark GB10 passed the geometry test and returned ten identical cached transcripts across the default and reduced policies. Exact packed workspace ownership and complete phase coverage remain open. The physical Metal fixture at `40c1b8c072` matched ordinary logits through both prepared phases. Both the ordinary Metal compute constructor and the same-provider resident handoff already hold a managed provider operation before the decoder resolves projection slots. An attempted cold-funding insertion at that point left the pack cache empty. At `573d80fb3b`, opt-in host-input prefill released its cold provider lease for pack funding, reentered the provider, and dispatched with assigned workspace. Physical Metal Whisper Small selected packed QKV in all 12 decoder layers on three successive constructions. Four-token prefill matched the ordinary Metal route within 0.01 per logit. The failed priming probe used request-local slot declarations. The opt-in model preparation now retains admitted F32 declarations with the provider and primes their packs before the encoder enters. The resident or host-input receiver borrows those declarations while preserving its source operation. Model load fetches only self-attention Q, K and V for this preparation. Requests neither publish persistent slots nor repack weights during decoder construction. Missing packs use the existing per-slot path. The model-owned F32 slots reserve SDK backing bounds before preparation and validate the actual retained weight and bias sizes before publication. The reservation conservatively includes a bias buffer bound per slot, including shared canonical zero bias. The physical Metal Whisper Small fixture executes four-token prefill with all 12 packed regions after the same-model resident encoder handoff. The public single-window Metal benchmark used a request arena and independently admitted decoder storage. On M4 Max, Whisper Small with a fixed English clip and four-token decoder prefix returned identical text, tokens, language, and EOS across 60 warmed samples. Five warmups preceded each 12-sample phase in A–A–B–B–A order. Pooled ABBA task lifecycle median/p95 improved from 432.23/433.49 ms to 418.43/419.55 ms with packed preparation enabled. The separate diagnostic run reported prepared four-token prefill and 2,869,437 retained definition bytes. The lifecycle check subtracts those measured model-owned definition bytes and requires all request-private charges to return to baseline. This measures the combined prepared route against the same revision with the opt-in disabled. A separate frozen comparison used automatic language detection on both revisions, the same clip and shared Whisper Small checkpoint, and the same warmup/sample schedule. Relative to the issue baseline `9e4af7f847`, the packed-preparation opt-in at `9e9d40a2d7` improved pooled ABBA median/p95 from 462.15/463.70 ms to 448.85/449.80 ms. All 60 measured outcomes matched exactly and reached EOS. The diagnostic run reported one initial query row for automatic language detection, so this measures full-route parity without a multirow packed prefill. The fixed-English frozen comparison used the same schedule and added only the benchmark language option to `9e4af7f847`. Inference source at the baseline was unchanged. The four-token candidate improved median/p95 from 431.97/433.01 ms to 419.25/420.41 ms. All 60 measured outputs matched exactly and reached EOS. On the public Metal HTTP reader at `f6b0f889cb`, packed preparation was compared with the same binary with the opt-in disabled. Fixed-English requests ran at offered concurrency 1, 2, and 4, using three warmup waves and twelve measured waves per phase in A–A–B–B–A order. ABBA successful requests per second were 2.189 → 2.255, 2.188 → 2.254, and 2.180 → 2.242, respectively. Both configurations admitted exactly one request per wave and returned retryable HTTP 503 for the remaining overlapping requests. All successful responses matched exactly. The one-admission limit came from the HTTP weighted work cap, which defaulted to the 16 request slots. With the request cap held at 16 and weighted work units explicitly set to 128, all 525 HTTP requests at offered concurrency 1, 2, and 4 completed with identical responses. The run sent no application deadline, so the experimental deadline-only FIFO was bypassed and subsequently removed. Under the existing scheduler, pooled ABBA throughput was 2.218 → 2.279, 2.267 → 2.336, and 2.289 → 2.361 successful requests per second. The corresponding p95 latencies were 455.40 → 445.56 ms, 890.23 → 862.28 ms, and 1,756.09 → 1,701.64 ms. These cohorts establish shared-model HTTP behavior under overlapping requests. A separate M4 Max single-window cohort held the full encoder window fixed and varied audio duration and decoder prompt geometry. A 14.483-second repeated clip used four initial rows, the timestamped short clip used three, and the conditioned short clip used 22. All 120 warmed samples matched text, token IDs, language, timestamps where requested, and EOS within each case. The same-binary A–A–B–B–A comparison with three warmups and eight samples per phase gave ABBA median/p95 of 423.06/443.21 → 415.19/418.86 ms for repeated audio, 445.66/449.34 → 432.31/436.08 ms for timestamps, and 440.76/448.01 → 427.62/434.15 ms for conditioning. Separate diagnostics confirmed all three prepared initial shapes. The repeated clip returned one sentence in both arms. Multiple-window and quality comparisons remain outside this cohort. |
| Metal audio with a cold, disabled, or unfunded serial schedule | The frontend uses eager execution; the backend owns learned metadata and any retained bank. A managed stage funds banks across its quiescent boundary and backs off repeat funding denials. Schedule planning uses the retained cache capacity. Owned F32 output compaction can run in the final frame and publish after retirement. Eager fused and prepared audio projections share dispatch, and an unfused input clamp binds either the planned scratch view or one invocation-owned device tensor. Physical Metal at `074f568642` verified eight projections through planned scratch with no additional device tensor allocations. The eager route submitted once per projection and reused its completed scratch on the second call while preserving both held outputs. A separate test verified recovery after workspace denial. | The earlier `1b17c39854` Metal batch covered ragged compaction and stage arena funding with the official Gemma4 E4B projector. A funded schedule can also lend the same clamp scratch to eager projections in synchronous submissions and ordinary caller-owned frames with tracked resources. The physical Metal fixture queued two distinct inputs in one frame, reused the scratch for both, preserved both results and declined borrowing while the frame was submitted. Cold and unfunded schedules and concurrent planned encoders keep their existing workspace path. |
| CUDA legacy decoder workspace with an incomplete event recipe | The decoder provider keeps learned periodic scratch and replay retirement. Legacy replay inputs and outputs use shared physical leases. Replay validates the captured scratch phase and rejects borrowed slots before submission. Spark GB10 qualification at `4bab4cafc5` verified phase mismatch, transient borrows, preserved warm graphs, and refusal before device submission. Bounded production recipes use stable workspace and explicit publication spans. At `3037d7a4b7`, Glowworm verified that a recording with unpinned ordinary scratch produces its result once without publishing a persistent exec. Whole-iteration replay records the proven trace directly and reconstructs it if a later allocation changes the boundary. The fixed and observed schedules now bind views of one request-owned allocation. At `34cfdd2a5d`, equal-size temporaries could share a region only when their reused address also appeared in the idle pool at the boundary. At `b7bd93ac1e`, recording allocation and release replaced address observation. Transient outputs lease any idle region of the same width. Values held across a token boundary have dedicated regions. Capture records exactly which regions it touches. | Signatures without a declared event and state recipe still need a warm trace or ordinary decoding. Qualify the replacement on each supported signature before deleting this route. |
| Opaque or unsupported encoder-to-decoder provider pair | The resident-stage dispatcher retains the declared host route when the provider cannot accept the exact source or controlled invocation. For F32 host transfer the receiving backend can supply final storage directly. Typed and peer transfers preserve their existing representation and ownership. On Spark GB10 at `416c70fe8c`, the imported ONNX path copied independently admitted cross-cache groups with one host wait, preserved the previous cache on denied admission, and passed merged T5-small decoder parity with CUDA capture and replay. The Metal run at `be941f1990` verified one command submission and wait for a two-group copy and passed merged T5-small parity. The admission-enabled fixture at `0e133b822b` verified independent ownership of all self- and cross-cache slots after the first suffix at all tested prefixes on CPU, Metal and Spark, and zero retained charges after shutdown. At `074f568642` on Metal and CPU and `3037d7a4b7` on CUDA, the real merged decoder retained all 24 cache slots independently after the first suffix at prefixes 1, 8, 32 and 64. At `295d708326`, the real Metal merged decoder independently owned all 24 slots before the first suffix at those same prefixes. At 21c7bab6ec, exact-span pooled cross-cache adoption also gave Spark independently owned backing for all 24 slots at the end of prefill at all four prefixes, with ONNX Runtime logit parity and successful capture and replay. Native now detaches cache slots that still borrow a larger producer bank with a bounded, synchronous copy at prefill. The released T5-small fixture requires independent self- and cross-cache backing at prefill on Native, Metal and CUDA, and verifies the same logit reference across all four prefixes. The released graph also proves that encoder-payload bindings are eliminated from cached specializations after shape folding. Keeping a separate encoder upload was redundant for these suffixes and was omitted after it disturbed CUDA replay selection at prefix 64. Prepared stage dispatch now skips host ingress for any payload eliminated by the selected graph. The released fixture clears the encoder bytes after prefill and verifies ONNX Runtime parity and CUDA replay with shape metadata alone. | Qualify source custody, cancellation and final-row readback for each supported producer and consumer pair before removing intermediate host materialization. |

The imported encoder/decoder path can publish one receiver-owned F32 activation
for independent CUDA sessions sharing a primary context and device, independent
Metal sessions sharing an MTLDevice, and transfers in either direction between
Native and those GPUs. Admission covers the actual receiver backing before the
copy. The source stays live through submission and the destination stays live
across decoder steps. On M4 Max and Spark GB10, the three placements on each
machine produced the same greedy IDs as the host reference. Both rejected an
undersized destination budget and returned its charge on release. Native Whisper
can also send a published CPU activation directly to a Metal or CUDA decoder.
The Metal fixture produced identical second-step logits after releasing the
encoder result. Released Whisper-small on Spark transcribed the English
speech fixture identically with a CPU encoder and with a CUDA encoder feeding
the same CUDA decoder.

The two-page LightOnOCR 3 0.8B HTTP fixture on Spark reached declared replay
with fused input projections disabled. Its sequence was warm, record, replay.
With declared warm-up disabled, the same binary ran an additional learning
burst before recording. Both plans had zero temporary events and bytes and
both page outputs matched serial decoding. This comparison enabled fair
scheduling, two-item vision and prefill, and a zero prefill decode streak.
The default scheduling run processed the pages individually.

The issue checklist records implementation and evidence separately from remaining
migration. Compatibility paths stay until their replacements satisfy correctness,
residency, lifetime and performance checks. Physical L4/A100 qualification remains
deferred; CPU, local Metal and Glowworm GB10 provide the available hardware tests.

The released T5-small decoder also exercises the serving broker with two
independent four-token prefills and distinct suffixes. Both encoder payloads
are freed before the broker gathers the retained cache inputs into one batch.
Both complete vocabulary rows match the full-prefix references within 0.001
on Native, Metal, and Spark CUDA. Published logits readback waits for the
provider with request cancellation checks if a sibling still owns the scope.
This fixture verifies physical batching and output correctness. It does not
measure serving throughput.

An in-process serving comparison at `e2b8e9bfb5` timed the pair of cached
suffixes after independent four-token prefills, excluding prefill and
including broker collection, device gathering and final row readback. Each
phase used three warmups and 12 measurements. The serial control had 48
measured pairs. Each broker arm had 24, and all broker pairs physically fused.
All runs checked both full vocabulary rows against full-prefix decoding.

| Provider | Serial p50 / p95 (ms) | 200 µs broker | 1,000 µs broker |
| --- | ---: | ---: | ---: |
| Native | 3.36 / 3.52 | 5.84 / 5.96 | 6.87 / 7.21 |
| Metal, M4 Max | 18.61 / 31.45 | 14.43 / 16.83 | 18.72 / 21.97 |
| CUDA, shared Spark GB10 | 2.59 / 2.65 | 3.45 / 3.60 | 4.34 / 4.47 |

Native and CUDA were faster serially at this shape. On Metal, the serial
phase medians moved from 14.8–14.9 ms to 25.7–27.3 ms.
Metal throughput remains uncertain. This was a same-revision
comparison at one shape. HTTP throughput and broader shape qualification
remain open.

On the same shared Spark, grouping the cache-column copies with
`cuMemcpyBatchAsync_v2` reduced the 200 µs broker p50 from 3.45 to 3.20 ms
and the 1,000 µs broker p50 from 4.34 to 4.06 ms. The serial control stayed
at 2.59 ms. The grouped copy brings this CUDA path closer to serial and
still trails it by about 24% at the shorter collection window. Both arms
retained logit parity and fused all 24 measured pairs per window. Providers
without the grouped copy capability use their per-column path.

### Inkling 2 Mini CUDA integration

The released safetensors text and single-image routes use the shared model
session and admission controller. Request state and concurrent workspace are
admitted together. The same cold decoder layout supplies the allocation sizes
for hybrid BF16 K/V, convolution history, page tables, attention scratch and
command buffers. The existing conservative allowance remains for compatibility
and vendor workspace. Image scratch and DSpark state retain their distinct
storage classifications. The checkpoint loader uses the shared bounded pinned
upload arena. The numerical path reuses the standalone Tile CUDA catalog.

Spark GB10 tests at `89315aae16` exercised the released checkpoint, compared
physical request allocation with the declared envelope, and checked model
logits across 130 positions with capture and replay. The merged hybrid K/V
and relative-attention suites passed on the same device, including the
32,768-token, 48-visit cache rollback case. Warm native CLI generation
returned identical bytes for 64 code tokens before and after the layout
change, with observed decode intervals of 1,532.52 and 1,532.21 ms in one
run each. A production HTTP test on the
initial merge showed a different greedy continuation with batched DSpark
verification for a 26-token code prompt. Production now selects exact
row-wise verification. The batched path remains available for explicit
qualification with `ANTFLY_INFERENCE_INKLING_BATCHED_SPECULATION=1`. The
final production build matched all 96 generated tokens on that prompt with
and without forced DSpark and returned the expected text and invoice answers.
A single warm request took 2,524 ms without speculation and 2,808 ms with
exact DSpark. The earlier batched throughput applies only to that verifier.

At `465b08ea7d`, Spark GB10 passed all five tests across the CUDA
relative-attention and hybrid K/V suites. The shared staged range supplied
the physical paged GQA test with relative logits, a sink and a gate. The
32,768-token rollback test preserved BF16 payload across 48 visits using
2,048 full pages and 81 sliding pages. Local Metal passed its 63-test packed
expert suite, and the shared host KV suite passed 13 tests. Metal coverage
here reaches the resident expert stage. The Metal decoder and released
checkpoint serving path remain open.

At `27d09ee01f`, the released checkpoint passed all four CUDA decoder
suite tests on Spark GB10. The seed token 42 produced 34,851, 220 and 110,104,
with peak logits 26.41237, 27.44930 and 24.88801. The suite also checked
capture through position 130, heterogeneous batching, image prefill and
speculative rollback. The first three decode intervals were 301.52, 37.99
and 36.98 ms in this single run. The Mac GPU first exercised all 48 Metal visits with synthetic weights.

The released Metal checkpoint at Hugging Face revision
`c9d028302cd0f035fdf8e7e91f089a4ce94d2195` then passed all 80 tests in the
focused suite. Metal reproduced CUDA's first three greedy token IDs. Its
peak logits were 26.42824, 27.44696, and 24.87517. The fourth Metal step
produced token 1541 with a peak of 26.31770. The decoder reported
18,881,301,664 resident device bytes and a 55.88 s load. The four decode
intervals were 21,549.53, 564.39, 61.19, and 60.54 ms with concurrent server
compilation. These timings are from one run.

The experimental Metal chat route, enabled with
`ANTFLY_INFERENCE_INKLING_METAL_QUALIFICATION=1` and measured with Metal
required, returned `4` for a 28-token arithmetic prompt through
`/ml/v1/chat/completions`. Cold and warm HTTP requests completed in 37.24 s
and 1.78 s. The warm streaming response emitted the same answer, a stop
reason and `[DONE]` in 1.72 s. The focused Metal suite also covers the
BF16 device embedding handoff and in-frame greedy argmax on a synthetic
decoder. A released-checkpoint suite with batched text prefill passed all
80 tests. On a 16-token prefix, prefill fell from 957.19 ms serial to
521.92 ms batched, and the next-token logit vectors matched in that run.
On the M4 Max, the batched build returned `4` for the same short HTTP
request in 1.30 s median over three warm runs. llama.cpp b12706 returned
`4` in 0.339 s median using the same serialized 28-token prompt and its
NVFP4 GGUF, with all 49 layers offloaded to Metal. Both engines returned
`271` on the lookup request. Antfly used 6,397 prompt tokens and completed
in 215.74 s. llama.cpp used 6,396 and completed in 20.52 s. The reference
was configured for an 8,192-token window. Antfly needs faster prompt
execution, and full-context qualification remains open.

The Metal BF16 vision tower and spatial adapter ran the same 57 by 62
patterned RGB fixture used by the CUDA suite. Both produced four embedding
rows and selected token 12. The Metal peak logit was 19.88336 and the CUDA
peak was 19.87989. Metal encoded the image in 113.32 ms in that run. The
released-checkpoint suite, including legacy managed manifest repair,
passed all 81 tests. The opt-in Metal HTTP route correctly identified
80 by 80 red and blue PNGs in separate requests. Warm responses took
1.64–1.65 s. Streaming returned `Blue`, a stop reason, token usage, and
`[DONE]` at 1.64 s. The same 33-token color prompts and 80 by 80 PNGs
returned `Red` and `Blue` on llama.cpp b12706 using its NVFP4 GGUF and
BF16 projector. Its six warm completions took 0.405 s median with prompt
reuse disabled.

The opt-in `cache_dtype: "int4"` format stores four-bit global K/V with one
FP16 scale per 128-element head. Sliding K/V and convolution history stay
BF16. At the advertised 1,048,576 positions, the request planned and
allocated 9,035,481,352 KV bytes versus 34,536,849,672 bytes in the exact
BF16 layout. The warmed Metal process completed the first decode with that
capacity reserved. A separate GPU test read the remapped last page across
a synthetic million-token sequence. All 83 tests passed. Running the full
model through a million-token prompt and measuring accuracy and latency
at that length remain open. The HTTP option returned the expected answers
for a 28-token text prompt, a 33-token image prompt, and a mixed 6,404-token
lookup request. The last request returned `271` in 220.80 s. llama.cpp's
all-Metal full-window configuration with Q4_0 K/V ran out of GPU memory at
first decode with prompt batches of 64 and four. The four-row run reported
29,928 MiB of GPU buffers against a 28,753 MiB recommended working set.
This compares the tested memory configurations. A full-length benchmark
still needs completed prompts on both engines.

The 16-token compressed probe selected the same next token as BF16, with
a maximum logit deviation of 1.89. The experimental native BF16 matrix
projection was replaced with a shared-weight projection that retains
the scalar arithmetic order. It reused one weight read across four input
rows. All output bits matched on the three physical model-width projection
fixtures, which improved by 1.5–1.8× on the M4 Max.

The grouped routed projection builds a device-side map of tokens sharing an
expert and reuses it across the gate/up and down projections. Its precise
variant shares the decoded weight while preserving scalar accumulation
order. All 294,912 BF16 outputs matched bit for bit on the synthetic
model-width fixture, where the grouped path took 2.86 ms versus 5.51 ms for
the scalar kernel.

On the released checkpoint, the 16-token grouped prefill took 438.86 ms.
The 64-token prefill took 1,312.42 ms versus 2,089.60 ms for four ungrouped
16-token chunks. Both comparisons matched the complete next-token logit
vectors. All 84 tests passed with grouping enabled. The final two warm
decode steps took about 62 ms wall time and 59–60 ms of GPU time, so most
decode latency is on the device. The exact grouped path is enabled inside
the opt-in Metal backend and can be disabled with
`ANTFLY_METAL_GROUPED_ROUTED_PREFILL=0`. Text and device-resident image rows
now share the same prefill batch. The combined exact path passed all 84
tests and took 1.18 s for the 64-token prefill, with identical logits to
the four ungrouped chunks. Grouped-query attention also shares one K/V load
across three query heads for eligible long spans. At 32 queries across
4,096 keys, the BF16 kernel fell from 2.60 to 1.14 ms and the packed kernel
from 2.33 to 1.10 ms. All FP32 partials matched bit for bit. The released
checkpoint suite still passed all 84 tests, including three queries
reading the remapped final position of the synthetic million-token cache.

The follow-up HTTP comparison on the same M4 Max used the released
Safetensors in Antfly and the pinned NVFP4 GGUF in llama.cpp b12706. Both
answered `4`, classified the red and blue PNGs correctly, and returned
`271` for the long text lookup. Each engine received the same serialized
prompt where its chat interface allowed it. The lookup token counts differ
by one. Warm short and image figures are medians over three and six runs
respectively. Long figures are individual runs.

| HTTP workload | Antfly Metal | llama.cpp Metal |
| --- | ---: | ---: |
| Short text, 28 prompt tokens | 0.719 s | 0.339 s |
| Red and blue images, 33 prompt tokens | 0.832 s | 0.405 s |
| Text lookup, 6,397 / 6,396 prompt tokens | 127.76 s | 20.52 s |
| Packed K/V image lookup, 6,404 prompt tokens | 125.12 s | — |

The packed-cache image lookup also returned `271`. The streaming image
request returned `Blue`, a stop reason, usage and `[DONE]` in 0.833 s.
No comparable vLLM Metal run was available for this checkpoint.

The follow-up used llama.cpp `b12776` (`e38ea719b`) on the same host and
GGUF, with explicit M4 Max Metal offload. Three warm HTTP observations
per text case matched answer and token count. Antfly and llama.cpp p50
were 0.591 s and 0.292 s at 28 prompt tokens, and 80.035 s and 17.546 s
at 6,396 tokens. The image comparisons failed parity. llama.cpp emitted
`<|message_model|>` and counted 31 and 6,401 prompt tokens where Antfly
counted 33 and 6,403, so those latencies do not qualify image performance.

The patched Antfly HTTP server also accepted two ordered images in
both red-first and blue-first order. Each Metal request returned the
first image's color, 50 prompt tokens, one completion token, a stop
reason, and `[DONE]`. The shared generation media, byte, and pixel
limits still apply.

Inkling awaits a verified vLLM-Metal runner. See the
[vLLM-Metal support matrix](https://github.com/vllm-project/vllm-metal/blob/main/docs/supported_models.md).

The full-window HTTP comparison uses exactly 1,048,576 prompt tokens
and one completion token. Its image case asks for an early lookup key
for a blue image and supplies a different answer for a red image.
The comparison checks the prompt and image hashes, reported token counts,
expected answer, and cache reuse. It records the comparator's actual GPU
layer placement. Only completed requests with all layers offloaded count
toward the Metal latency target. The Antfly stream must return final usage
and `[DONE]`, and a request reserving one additional output token must
return HTTP 400 before opening the stream.

With the normal model directory and both backend override variables unset,
the optimized HTTP server selected Metal. A mixed `/ml/v1/generate/batch`
returned `4` and `Red` for valid items and an item-level error for an audio
part. The normal generate route returned `4` in 0.72 s warm. Streaming image
chat returned `Blue`, a stop reason, token usage, and `[DONE]` in 0.84 s.
After disconnecting a longer stream, the next text request returned `4`
in 0.84 s. These requests use existing model selection, memory admission
and the GPU runtime's execution gate.

On the pinned Metal HTTP build at `25ec163bbd`, the same-binary
A–B–B–A comparison measured the opt-in final-frame greedy selection.
With 12 measured requests per configuration and case, median latency
fell from 0.590 to 0.543 s for 28-token text and from 0.678 to 0.643 s
for a 33-token image. Both 257-token tail cases varied by less than 0.3%
between configurations. The before/after and repeated candidate medians
varied by less than 0.4% in each case. The requests checked answer and
token counts. The head-to-head llama.cpp comparison remains open.

A wider Metal prefill batch increased capacity from 64 to 256 rows, compacted
the final partial batch into a separately sized workspace, and gave each
query its own context-dependent attention reduction boundaries. All 84
tests passed. A 273-token released-checkpoint prefix took 4.95 s versus
5.78 s with 64-row groups and a scalar remainder, with identical next-token
logits. The warm HTTP medians were 0.716 s for short text and 0.831 s for
images. The 6,397-token text lookup returned `271` in 118.94 s, and the
6,404-token packed K/V image lookup gave the same answer in 119.12 s.
The 256-row plan allocated 9,074,803,012 bytes of packed K/V at the full
window and completed a decode with that capacity reserved. Its BF16 K/V
layout would require 34,576,171,332 bytes.

A GPU counter run of the focused test cohort attributed 51.1% of GPU
time to grouped routed expert projections and 14.2% to grouped BF16
dense projections. Fusing the routed gate improved the prefill probe
but changed released-checkpoint logits and slowed single-row decode.
Compact GPU dispatch preserved the logits and took 4.94 s on the
273-token probe, compared with 4.95 s before the change. The branch
keeps the previously qualified projection path.

The first full-window image HTTP request passed tokenization and reached
Metal admission. The request and required model residency needed
29,159,583,056 bytes against the automatically selected combined limit
of 28,991,029,248 bytes. This included 280,661,148 bytes of admitted host
residency. The runtime now tries smaller prefill workspaces before taking
a permit for the selected request geometry. This keeps the context size
and K/V format fixed and checks the same live limits at acquisition.
The optimized build passed the text/image batch and streaming smoke test
and admitted the same full-window image request under the unchanged
automatic limits. The older admission build completed that image
request on the M4 Max with packed K/V. It returned `271` at 63,517.22 s
and reported 1,048,576 prompt tokens, one completion token, and `[DONE]`.
This single instrumented run establishes completion for that build and
fixture. The matched image-dependent and text full-window comparisons
remain open. The next Metal qualification run covers short through
32K prompts before returning to the full-window comparisons.

The shared ByteLevel tokenizer now applies the checkpoint's exact
Unicode Split expression, including casing, three-digit groups, and
punctuation followed by newlines. With the released tokenizer, the
short prompt still has 28 tokens and the long text prompt now matches
the reference at 6,396 tokens. The earlier HTTP timings retain their
original measured token counts.

Metal now reuses attention reduction storage across query tiles when the
combined memory budget would otherwise shrink the projection batch. With
24 query heads and 64 key splits, a 256-row batch can use about 25.6 MB
of reduction storage with 32-row query tiles instead of about 204.5 MB.
The physical Metal suite passed 83 tests, including bitwise parity for
tiled and untiled output. The released-checkpoint test was deferred while
the full-window HTTP scan held the resident model.

The generated Metal attention program shares K/V loads across two adjacent
queries and their three query heads on eligible global spans. It reads the
page table once per visited page and preserves each query's accumulation
order. BF16 and packed K/V probes matched every FP32 partial bit. The
physical Metal test also checks that the penultimate query in a synthetic
million-token span cannot see the value at the remapped final position.
End-to-end latency for this change awaits a released-checkpoint rerun.

Paired prefill now skips relative bias on pages older than both queries'
bias range. When that page also fits both original split bounds, the
same kernel drops the per-key visibility checks. A physical M4 Max probe
with seven query rows at position 4,096 and shuffled pages matched all
FP32 partial bits against the per-key visibility version for BF16 and
packed Q4, with global and 257-token sliding attention. The Metal driver
reported SIMD width 32, a 1,024-thread limit and zero static threadgroup
bytes for all eight before and after entry points. The generated Metal
source check and production HTTP build passed. The physical packed
million-token attention test passed with 1,024 relative positions,
remapped final pages, and distinct causal limits on adjacent queries.
Serving latency and completed full-window HTTP requests remain pending.

The public Metal route now selects the resident Inkling model automatically.
It handles ordered images, sends idle SSE comments at prefill checkpoints,
and validates context and cache options before starting the stream. The
short-context decoder fixture uses six Metal state buffers after packing
history and KV planes into bounded arenas. It verifies capacity accounting,
retirement, and retry after a failed tail allocation. A separate
physical Metal fixture writes and reads packed KV through nonzero offsets
in the same backing buffer before publishing the append.

At `17d928a106`, Metal stages both KV planes in one dispatch per visit for
BF16 and Q4. Staging and attention share the request's device page table.
The previous Metal path walked host page spans and encoded copies or packing
for each span. Physical tests verified a reversed page mapping across the
append boundary, untouched BF16 rows outside the suffix, matching packed
attention output, and the complete synthetic decoder visit schedule.
At `d8758959ca`, the single-row Metal attention path also consumed
one contiguous projection slab. Physical counters measured one dispatch
for the six base projections with shared input and three with separate
KV inputs. Both produced bitwise-identical BF16 outputs to the independent
projections. The production HTTP semantic check passed. Released-checkpoint
latency for these dispatch changes remains open.

The later Metal decoder groups its prefill projections in one launch for
a shared input and three for separate K and V inputs. The focused cohort
at `00a9b69a12` passed 11 of 12 checks, with the full released decoder
deferred. The vision encoder now dispatches one Q/K/V projection per
layer and takes its intermediate views from a single arena. At
`3ca1ebbb1a`, the grouped encoder produced bitwise-identical projected
image rows to separate projections on the released checkpoint. The
workspace receipt at `86ec14fea1` checks that planned prefill storage
matches the physical binding, including a final partial batch.

On the M4 Max, the combined cohort at `f2e941c98c` passed 32 of 33 selected
tests. The released-checkpoint test was deferred while the full-window
request ran. At `ab3b1e1693`, 20 of 21 retirement and preparation checks
passed, including real Metal KV buffer aliases and shared stateful decoder
preparation from ONNX, Safetensors, GGUF, and Q8. The CUDA fixture was
skipped in that build. The production Metal HTTP executable passed semantic
checking. Live current-head HTTP latency and full-window completion remain
open.

On Spark GB10, the CUDA HTTP binary at `31623aefd4` automatically selected
CUDA and returned `4`, `Blue`, and `271` for the 28-token text, 33-token image,
and 6,403-token mixed requests, respectively. The over-limit streaming
request returned HTTP 400 before opening the stream. A separate public
batch returned red image, text, and blue image results in submission order
while rejecting the unsupported streaming item. The execution report
recorded three serial items and one rejected item. These were shared-device
correctness runs.

A subsequent Spark run at `b047fa328f` used the shared checkpoint's registered
name `thinkingmachines/Inkling-2-Mini`. Three warmed samples per case gave
267.7 ms for 28-token text, 362.7 ms for a 33-token blue image, 56.64 s
for 6,396-token text, and 56.75 s for a 6,403-token image lookup. Short image
streaming and the mixed batch passed. The long image stream returned `271`
and `[DONE]` but did not emit an idle comment before its first content at
56.86 s. That result leaves long-stream liveness unqualified at this revision.
These are shared-device correctness samples with measured wall time.

The optimized Spark HTTP server at `1cc84f1aa2` emitted SSE comments at
15.03, 30.07, and 45.13 s before the long image stream returned its first
content at 56.53 s. It returned the expected answer and final usage.
The prefill receipt recorded 6,402 committed input tokens in 402 chunks.
The 28-token text and 33-token image requests recorded 27 committed
tokens in two chunks and 32 in four chunks, respectively. One report covers
each prefill phase, so the bounded diagnostics queue can retain its counts
even when the request needs hundreds of chunks. These counts exclude the
last prompt token handled by the first decode step.

The same binary served two exact 32,768-token streams and returned `271`
in both cases. Text committed 32,767 prefill tokens in 2,048 chunks and
reached first content in 383.01 s including cold load. The warm image
request reached first content in 345.67 s and committed 32,767 tokens in
2,050 chunks, including the projected image rows. Both streams emitted
periodic keepalives before content and returned final usage and `[DONE]`.
These single requests establish correctness at this depth on Spark.

### Official Gemma 4 E2B QAT serving comparison

The decoder and projector came from Google's E2B QAT Q4_0 GGUF revision
`675cff42a74c774d6cb76f76d8eacb49b48c9b93`. The comparison against llama.cpp
`b12706` used warm loopback requests, identical media files, F16 K/V, 16
greedy output tokens and disabled prompt reuse.

| Hardware and Antfly route | Text | Image | Audio | Video |
| --- | ---: | ---: | ---: | ---: |
| M4 Max CPU, opt-in shared suffix | 7032 / 416 | 4562 / 14917 | 1003 / 1260 | 4114 / 24000 |
| M4 Max CPU, tiled prefill and grouped decode | 1606 / 416 | 2799 / 14917 | 790 / 1260 | 2118 / 24000 |
| M4 Max Metal, warm manifest | 424 / 185 | 991 / 255 | 310 / 157 | 941 / 361 |
| M4 Max Metal, resident projector | 423 / 185 | 643 / 255 | 310 / 156 | 600 / 358 |
| Spark GB10 CUDA, standard | 1169 / 168 | 4672 / 206 | 875 / 169 | 4447 / 280 |
| Spark GB10 CUDA, BF16 donors and replay | 885 / 169 | 607 / 206 | 286 / 164 | 603 / 281 |
| Spark GB10 CUDA, BF16 donors, tensor-core prefill and warp-split decode | 218 / 169 | 288 / 206 | 223 / 163 | 265 / 280 |
| Spark GB10 CUDA, same plan with persistent decode replay | 201.2 / 168.8 | 271.7 / 206.0 | 220.8 / 164.1 | 243.4 / 279.4 |

Cells report Antfly and llama.cpp p50 milliseconds. CPU used eight measured
samples per engine and modality. Metal and standard CUDA used 24. The CUDA
replay, tuned CUDA and Metal resident comparisons used 12 samples per engine in ABBA
order. The persistent decode replay comparison used 16 samples per engine in
ABBA order at `f42ac57257` and reproduced all four semantic responses exactly.
Spark had other resident CUDA contexts. Both engines used 514 text prompt tokens. Audio prompt token counts varied
with the request and serving route. The image and video serving routes produced different
projected token counts. The video fixture used a silent H.264 clip.

On Native CPU, a four-sample trial of tiled paged prefill on top of shared
suffix pruning reduced p50 from 4997 to 2299 ms for text, 3979 to 3111 ms for
image, 923 to 857 ms for audio and 3453 to 2459 ms for video. All sampled
responses matched the direct paged route. A four-sample follow-up using the
system BLAS provider and skipping masked key tiles measured 1883, 2975, 848
and 2304 ms in the same order. All four semantic response strings again
matched llama.cpp.
The subsequent grouped decode trial reused each converted F16 page row across
query heads. It used four samples per case and the earlier uncontended
llama.cpp reference. The semantic responses remained identical.

On Metal, a four-sample trial of the opt-in resident projector reduced image
p50 from 1015 to 660 ms and video from 959 to 617 ms. Text and audio were
effectively unchanged. The trial produced identical sampled output with and
without the option. In semantic checks, both engines recovered the invoice
number and amount, transcribed the audio, and named the video colors in order.
All four semantic response strings matched llama.cpp on each backend.

At `3d6872cceb`, the production Metal server admitted the prepared 35-layer
prefill plan for each of the four E2B prompts and matched the four llama.cpp
responses with a 64-token semantic allowance. A separate MP4 with an embedded
speech track failed the transcription fixture on both servers. The video
latency measurements above cover frame processing on a silent clip.

A separate four-sample CUDA trial using the explicit BF16 donor plan measured
897, 620, 300 and 624 ms in the same order. The trial kept the text, image and
video response bytes from the ordinary route. The audio response changed an
article and retained the transcript's content. Automatic placement still
requires the existing geometry and mirror inventory qualification. Required CUDA
replay completed one request per modality. The explicitly required SM89 Flash
prefill profile rejected the GB10 capability before launch. The eager gated
token-tensor variant ran correctly and was slower across all four cases.

On GB10, the generic 32-key split decode trial measured 457, 378, 251 and
362 ms across text, image, audio and video, with three samples per case. A
two-sample trial combining that decode schedule with tensor-core prefill
measured 252 ms for text and 287 ms for video, with the same sampled output.

At `c354c55ac4`, functional prefill returned all four E2B semantic answers. Its
representation declined physical replay, and the eager graph was slower in
every case. New geometries now require physical replay admission before
numerical submission. The ordinary CUDA route handles a declined graph.

At `4cc90259a9`, the official E2B checkpoint passed the four fixture fact
checks on both Spark servers with a 48-token cap. The earlier 16-token
semantic run was too short to emit the invoice total on either server. For
timing, the unchanged 16-token workloads used eight measured samples per arm
and the Antfly/llama.cpp/llama.cpp/Antfly order on the shared Spark GPU.
Values are the mean of the two arm medians, in milliseconds.

| Workload | Antfly defaults | BF16 donors and MMA prefill | Also enable F16 MQA warp split | llama.cpp with MQA comparison |
| --- | ---: | ---: | ---: | ---: |
| Text | 1168 | 679 | 201 | 170 |
| Image | 4646 | 543 | 271 | 205 |
| Audio | 880 | 281 | 220 | 165 |
| Video | 4448 | 530 | 242 | 279 |

The F16 MQA route reproduced the earlier tuned regime on the same binary.
It leads the llama.cpp reference on the silent video fixture and trails on
text, image and audio. The tuned flags are explicit, so these measurements
leave default qualification open.

The GB10 automatic policy now requires the exact MQA geometry and complete
Q4_0 donor inventory before admitting its 1,104,150,528 bytes of BF16 mirrors.
The official checkpoint selected 15 donor layers, MMA prefill and F16 MQA
warp split without tuning variables. The same 16-token serving measurement
gave Antfly 200 / 271 / 220 / 244 ms for text / image / audio / silent video.
The contemporaneous llama.cpp medians were 168 / 205 / 165 / 280 ms.
All 64 measured Antfly responses matched the explicitly tuned run's content
and finish reasons. Both engines passed all four fixture fact checks with
48 tokens. The Spark tests passed 94 cases with one Metal-only skip.

With the packed Metal gather at `d2e27a2f11`, both focused tests passed.
The synthetic 48-row gather control took 33.33 ms serial and 19.51 ms
fused. The released T5-small decoder matched greedy tokens for both
requests across all four arms with advancing cache positions 5–20.

| Metal T5 suffix arm | Pairs | p50 (ms) | Max (ms) |
| --- | ---: | ---: | ---: |
| Serial, positions 5–12 | 8 | 18.03 | 23.27 |
| Fused, positions 5–12 | 8 | 46.81 | 54.93 |
| Fused, positions 13–20 | 8 | 55.74 | 63.33 |
| Serial, positions 13–20 | 8 | 22.15 | 23.57 |

That released run used a 20 ms collection window. Four repeats at the
200 µs production window on `961bcaa6c3` verified physical coalescing
and exact greedy-token parity for every measured pair. Across the four
repeats, the direct arm medians ranged from 17.43 to 18.90 ms and the
fused arm medians ranged from 14.17 to 14.79 ms. Metal therefore uses
the production collection window by default and treats an explicit
zero window as a direct-execution control.

On Spark GB10 at `961bcaa6c3`, all 39 focused CUDA checks passed,
including released DECIDE HTTP classification. The earlier 6 GiB fixture
cap rejected construction because the 5,944,010,285-byte peak request
and 591,595,830 bytes of existing reservations shared the cap. The
passing fixture uses runtime host and unified limits.

The same revision passed four released T5-small ABBA runs with a 200 µs
collection window. All measured pairs coalesced on the fused arms and
matched direct greedy tokens. Direct arm medians ranged from 9.88 to
12.04 ms. Fused arm medians ranged from 9.85 to 14.72 ms, with the
largest costs concentrated in the early fused arm. The comparison does
not establish a consistent CUDA throughput improvement.

At `f8277f474e`, the focused Metal and CPU run passed three checks with
zero skips. At `c7ce931bae`, Spark passed all 39 selected CUDA checks.
The physical Metal and CUDA fixtures each consumed 65 cache columns
in two copy packets under the same completion boundary and verified
the combined cache and logits against their expected values.

On physical Metal at `72360bb3bb`, all four focused grouped-audio
checks passed. The mixed-length fixture read both vectors from the
shared metadata bank after releasing the upload handle. Segmented
kernel results matched isolated clips. The admitted three-clip,
1,000-frame fixture measured 108,101,632 bytes of incremental device
storage against its unchanged 134,217,728-byte ceiling.

On Spark GB10 at `779c5b983a`, all 43 focused CUDA checks passed.
The mixed-length fixture recorded exactly one metadata upload and
verified both retained vectors after the upload handle was released.
Released EmbeddingGemma 2 grouped audio recorded one graph and replayed
it twice. Its maximum planned and captured arena sizes both measured
38,017,792 bytes.

The released T5-small CPU comparison on the existing `961bcaa6c3`
binary used the same advancing positions and 200 µs collection
control. All intended pairs coalesced and greedy tokens matched.
Serial arm medians were 6.70 and 6.58 ms. Fused medians were 9.22
and 9.35 ms. CPU retains direct resident execution by default.

On Spark GB10 at `eabbcb1bb5`, all 43 focused CUDA checks passed
with the opt-in fused decoder head. Released LightOnOCR-3-0.8B
replayed a two-row HTTP decode using 15,520 bytes of shared top-1
scratch, zero standalone logits-bank bytes, and an unchanged 44-byte
pinned receipt. The earlier capture failure at `a1b392f5bf` was
caused by applying ordinary capture exclusion to the prebound launch.
A same-binary 64-page serving comparison on GB10 obtained 17.52,
20.73, 20.41 and 20.51 pages/s in dense/fused/fused/dense order.
All arms matched serial outputs. The first dense arm replayed only
two rows, while the other arms reached 64. The two fused arms each
used 496,640 bytes of declared top-1 scratch. The reverse-order
control reached 14.09 pages/s fused and 18.92 pages/s dense, both
with 64-row replay. Its next dense arm reached 14.07 pages/s with
no replay and failed the replay gate. Its graph key first changed at
word 5600 of 5618 with identical positions. For this six-attention-layer
checkpoint that word is the first K-plane pointer in the 19-word
backing suffix. The reset preserved address safety. These controls
leave throughput parity unqualified, so the captured fused head stays
opt-in.

At `a1dad54754`, Spark passed all four focused checks for shared
decoder scratch, released LightOnOCR HTTP replay, grouped audio
metadata and eager fused projection with suppression. The latter
verified that both token and suppression views borrow the same backing
at 7, 65 and 128 rows. A separate single-request 64-page control
finished with serial parity at 20.04 pages/s, but replayed only five
rows and therefore failed its fixed 64-row gate before the fused arm.

### Issue closure audit

On Spark GB10 at `68e086e4be`, all seven selected CUDA tests passed
without skips. The released LightOnOCR-3-0.8B HTTP fixture recorded one
capture and six two-row replays. The separate one-request, 64-page
dense control interleaved prefill and decode and returned exact outputs
at 18.80 pages/s. It attempted decoder graphs at widths up to 22 and
recorded zero captures and replays. The 64-row gate stopped the comparison
before the fused arms, leaving fused-head throughput unqualified.

The instrumented repeat at `c8c7788b34` passed the same seven CUDA
tests and a separate fused-head HTTP correctness run. Its 64-page dense
control matched exact outputs at 18.13 pages/s. Ten live graphs retired
in the learn phase after one two-token burst: one at a foreground step,
one at mixed prefill, and eight at foreground cleanup. The first was
22 rows. This identifies work that interrupts learning. The foreground
cleanup label covers several reader paths, so the trace does not
attribute all eight retirements to one resource.

At `15ce74a806`, after separating the page-budget refund and profiling
drain from graph retirement, all seven scoped CUDA tests passed. The
64-page dense control still matched exact outputs and measured 18.39
pages/s. The first graph learned on 21 rows. Foreground cleanup still
retired nine graphs during learning and one at the replay phase, all
after two tokens of progress, so the exact-width gate remained unmet.

At `c143fe6b85`, Spark passed all nine scoped CUDA checks without
skips, including checked sequence release, invocation telemetry, and
released fused-head HTTP parity with two-row replay. A same-binary
dense/fused/fused/dense comparison used two concurrent 32-page
requests per arm. Each timed arm replayed at 64 rows and exactly
matched the serial outputs. Dense arms measured 20.65 and 20.93
pages/s. Fused arms measured 20.55 and 20.03 pages/s and bound
496,640 bytes of fused-head scratch. The pooled fused throughput
was about 2.4% lower, so the result supports leaving fusion opt-in.
The single 64-page-request cohort remains a separate serving case.

At `4e39bbadfa`, all 12 scoped Spark CUDA tests passed without skips.
Released EmbeddingGemma 2 grouped audio repeated its vectors exactly
and replayed twice. Both planned and captured arena sizes were
38,017,792 bytes. The invocation-report test verified that the
workspace receipt preserves the submission route. At `fcdf226536`,
all 14 selected CUDA tests passed, including the audio key regression
and physical route receipts across capture, replay and held outputs.
The released model reproduced the same arena size and replay count.
At `20d6f40954`, after unifying the grouped clip limit and geometry
check, all 14 tests again passed without skips. The released checkpoint
still matched vectors exactly and replayed twice with the same arena.
At `eeab638ade`, after sharing the checked attention extent with
dispatch, all 16 Spark CUDA checks passed without skips. The released
two-clip checkpoint reproduced exact vectors, two replays, and
38,017,792 bytes of planned and captured arena capacity. The same
run covered segmented kernel parity and fused LightOnOCR HTTP replay.
The production layout still comes from an observed allocation schedule.

At `421cb0dba9`, Spark passed all 20 scoped CUDA checks without skips.
Local-relative attention produced exact expected BF16 values for both
single-block and multi-block inputs with three physical GEMM submissions
per input and one workspace binding per sequence. The released grouped
audio and fused LightOnOCR HTTP replay checks passed in the same run.

At `b50bc84355`, nine host-side bounded decoder tests passed without
skips. They covered full and tail packet scratch, shared attention and
recurrent storage, graph reuse under adaptive head admission, rejection
of scratch overlapping token metadata or using misaligned backing, and
workspace receipts after publication.

At `4fbacd1102`, all 23 scoped Spark CUDA checks passed without
skips. The 128-page recurrent fixture matched the two independent
64-page packets for both supported head geometries, including mixed
prefill and decode. This establishes correctness for scratch reuse
across the ordered packets. Serving latency was not measured.

At `15b2758bf1`, all 24 scoped Spark CUDA checks passed without skips,
including the physical scalar and batched projection argmax case.
The released two-row LightOnOCR HTTP graph replay reported a
297,216-byte shared layer workspace and a 44-byte admitted pinned
readback. The reported workspace equals the largest stage bound.

At `e208032e8d`, all 26 scoped Spark CUDA checks passed without skips.
With the declared shared logits bank enabled, released LightOnOCR
replayed two rows with exact HTTP output parity. The shared stage bank
was 1,986,560 bytes, including the logits span, with a 44-byte admitted
pinned readback. The assigned-buffer fixture also matched the separate
bank path while consuming an empty stream workspace for the head.

At `4492c73407`, all 28 scoped Spark CUDA checks passed without skips.
The declared BF16 source convolution packs produced exact border values
with and without bias in two cuDNN forwards. The released shared-head
HTTP replay and the 128-page recurrent partition fixture passed again.

A same-binary default/shared/shared/default comparison at
`4492c73407` completed 64 pages per arm with exact serial parity.
Rates were 18.6430, 19.1465, 19.6339 and 20.7716 pages/s. Timed
replay widths were 7, 3, none and 64. Only the final default arm met
the 64-row gate. In the second shared arm, page-state cleanup retired
the 64-row graph before capture finished, after two tokens of progress.
Throughput parity for the shared bank remains unqualified.

At `2c6206072a`, the scoped page retirement changes passed the host
dispatch geometry, recurrent cleanup and checked KV release tests.
The physical graph park/restore fixture compiled and skipped locally.
Its Spark run checks unrelated retirement, replay and affected-sequence
retirement before the unchanged timed cohort is retried.

At `ee3629cec0`, five scoped Metal audio tests passed without skips.
The replay fixture rejected missing and excess input bindings before
dispatch. The same run covered fresh inputs, held results, and
recovery after admission pressure.

At `194e567a75`, six scoped Metal tests passed without skips. They
covered checked attention geometry, rejection of live output aliases,
reuse of retired handles, and the existing audio replay paths.

At `ce443928a5`, all seven selected local tests passed without skips
with direct Metal access. The run covered prepared audio replay with
fresh inputs, selector eviction, held results and admission recovery,
plus pending cuDNN receipt aggregation and both CUDA workspace reports.

Spark at `bb2c665e11` passed all 31 selected CUDA checks without skips.
The source convolution fixture matched exact BF16 values and recorded
two accepted forwards, one accepted bias call and a source bank larger
than the explicit SDK workspace. The physical graph convolution and
pending receipt aggregation checks passed in the same run.

This audit reconciles the original `2f2438e67f` implementation review
against merged main `4951ca13f9` with later evidence. Each serving
measurement identifies the revision that ran.
The [decoder, audio and stage handoff results](#decoder-audio-and-stage-handoff-at-47f4704ead) cover the later projection pairs, CUDA FFN fallbacks, cross-session activation custody, Metal workspace loans and portable admission wakeups.

The seven remaining #1166 requirements map to the #1771 implementation,
deletion and qualification gates. The [decoder workspace and cache retirement results](#shared-decoder-workspace-and-cache-retirement-at-d05a0052b2) cover the later Metal slot, CUDA replay and cross-session handoff migrations. The [physical banks and stage ownership results](#physical-banks-and-stage-ownership) cover independently owned Whisper handoffs, CUDA replay and Metal output allocation.

| Requirement | State | Evidence and remaining gate |
| --- | --- | --- |
| Shared liveness and authoritative storage | Partial | Assigned execution and admitted storage share dependency analysis. Metal image and video use the admitted vision region. CUDA decoder attention, recurrent projections, norm adjustment and dense FFN share admitted layer storage. At `e32afca66d`, the released cache-disabled 0.8B reader replayed with no learned bytes and the 4B graph recorded zero allocations at 98 rows. Released BF16 and F32 grouped audio derive their lifetimes before dispatch. F32 warms vendor storage once and binds the declared schedule without learning allocation lifetimes. At `ee73544213`, the Metal planner owns the column-bias destination and the subsequent integer gather output, including immutable index validation before submission. The corresponding Spark CUDA regression cohort passed all eight checks, including early rejection of both column-bias operand orders by the flat assigned path. Dense F32 QKV can now publish into an assigned Metal region. At `59d9ae0873`, CUDA split-repeat scratch also came from the caller’s exact stream workspace. Fixed and learned CUDA decoder banks now share offsets, high-water checks, borrowing and retirement. Grouped QKV inside larger Metal decoder frames writes three independent destinations. Other decoder and audio representations and specialized Metal scopes remain open. Opaque vendor workspace retains separate accounting. |
| Stable addresses and CUDA capture | Partial | Released T5-small captured and replayed at prefixes 1, 8, 32 and 64. Released BF16 grouped audio captured and replayed within its 36,788,736-byte arena, including cancellation before staging and successful later replay. At `ec457e03ca`, declared F32 captured and replayed with exact eager parity at widths two through four, with and without RMS mirrors. The released two-page LightOnOCR reader skipped its learning burst with declared warmup. At `e32afca66d`, 4B replayed a declared zero-byte plan at 60 rows and an observed zero-byte plan at 98 rows. At `4985997ee6`, both timed 256-page 4B runs replayed declared zero-byte plans at 98 rows with exact serial parity and zero retirement-capacity retries. A failed CUDA layout replacement preserves the previous capture and parked addresses. Paired ordinary/capture throughput and other signatures remain open. |
| Runtime-owned state and physical policy | Partial | `decoder_storage.zig` owns Gemma 4 replay capacity and `decoder_prefill.zig` owns chunk selection, eager binding and scheduled cancellation. The shared frame owner controls media view retirement. Metal HTTP acquires and pins the existing per-layer input table before decoder state advances. CUDA checkpoint and repeat operations require their original physical provider, including at readout. Whisper uses one admitted frame for a one-token prompt and its suffix. Residual task-bound state and cache policy need provider-specific verification and migration. |
| Resident placement | Partial | Released T5-small retired encoder activations before fused suffix execution and kept all 24 cache slots independently owned at prefixes 1, 8, 32 and 64 on CPU, Metal and CUDA. Spark recorded 393,216 device-to-device gather bytes and zero gather downloads. Imported ONNX handoff tests exercise exact output custody and host fallback on all three providers. Metal verifies a scalar token readback and a one-row fallback. At `bd0e05a4e3`, Spark passed the device gather and consumed a retained audio output view without a device copy. At `47a2e790ed` each of the three providers gathered all 24 T5 cache columns into one physical activation lease after encoder retirement. The stage runtime selects peer, upload, download or staged transport from each provider’s storage capabilities. Strided Metal host and mapped-device views can gather into receiver-owned CPU storage. Whisper can retire a copied encoder, including between separate CUDA sessions, and Native can retain an admitted F32 download without a second host allocation. Other eligible stateful and opaque producer/consumer pairs still need qualification. |
| Task orchestration | Partial | Media tasks call shared frame and projection retirement owners. Scheduled generation routes publish independent outputs through runtime callbacks. Positioned OCR prefill checks every input owner before KV mutation and publishes each logit row through its request allocator. Some hardware-specific paths still choose or own physical transitions in model and task code. |
| Ownership and deletion | Partial | Nine execution source moves, removal of the 34-line legacy ONNX KV file and 24-line CUDA coverage wrapper, removal of direct Metal frame-view, projection-slot and vision-workspace wrappers, and deletion of the observed device-address branch for CUDA source temporary scratch at `4c91972c58`. The eight CUDA source-audio, vendor and capture checks passed on GB10 with cuDNN 9.19 at `377d39c531`. Metal now retires partially published results through their workspace owner. CUDA paged and standalone decoder attention share residual execution. Metal packed and grouped sliced projections share dispatch and have no per-operation retirement hash allocation. CUDA replay now requires the actual captured bank addresses. The three Metal compatibility pools share one physical allocator. The remaining compatibility owners retain the deletion gates in the preceding table. |
| Common telemetry | Partial | Invocation reports distinguish gather transfers and ordering, CUDA audio learning and replay outcomes, and actual workspace bindings. LightOnOCR reports warmed and learned eager bursts alongside capture and replay, distinguishes declared and bound scratch, and attributes recurrent use to the shared backing. Nested and physical fixtures verify burst accounting and pinned readback. Wide receipts identify replay width, workspace origin and learned bytes. The benchmark also preserves the capacity-retry count when a run fails. The released BF16 EmbeddingGemma 2 receipt at `a1e8a50b22` counted 132 operation scratch intervals in the declared and captured 36,788,736-byte arena and verified repeated outputs. The Metal audio selector uses completed GPU timing through existing frame retirement. Decoder batch receipts now count physical leases and their backing bytes once per cohort, alongside logical columns and bytes. Cross-provider lifetime attribution and coverage of opaque and pending routes remain open. |

At `f61c0c11f4`, a rename-aware source diff against merged main
`4951ca13f9` shows 11,153 removed and 51,938 added lines across non-renamed
inference source files. Ten rename matches contribute another 263 removed
and 473 added lines of edits. These figures cover Zig, Objective-C, Metal,
C headers and source, and CUDA source under `zig/pkg/inference/src`.
They include inline tests and exclude PTX, binary artifacts, and
`generated/` and `artifacts/` paths. PTX accounts for a separate 18,857
removed and 59,118 added lines. The match from the old CUDA coverage
wrapper to a new GLiNER test reflects shared boilerplate. The provider check
moved into `device_owned_coverage.zig`. These diff counts describe the
branch footprint. The ownership rows above identify eliminated code paths.

Current scoped serving evidence includes Spark Whisper multi-window,
EmbeddingGemma 2 text and two-clip audio, LightOnOCR, GLiNER2.5, Qwen3,
and all four official Gemma 4 E4B modalities. Local Metal Gemma 4 image and video improved in the isolated comparison.
A later mixed-model control passed all four Gemma 4 modalities and DECIDE
after prefill admission moved earlier. In the latest isolated Metal
two-clip audio comparison, deferring tuning probes preserved exact
outputs and reduced candidate p95 to 36.74 ms versus 36.23 ms on the
frozen baseline. Mixed-model performance qualification remains open.
Isolated Native text embedding and GLiNER2.5 passed. Native two-clip audio reproduced a same-binary repeatability
failure with the timing-based FFT/DFT selector. Fixing the arithmetic
route stabilized outputs across all requests in each of the FFT and DFT
control and comparison arms. The 32-sample-per-side comparison measured
224.28/227.19 ms for DFT and 223.67/227.30 ms for FFT (median/p95).
The largest coordinate difference between routes was 2.98e-7 across
the two 768-component vectors. The fixed FFT route passed the independent
log-mel reference test. This comparison used one candidate server with
the DFT override for the reference. The same 32-sample controls passed
after eliminating the intermediate mel buffer at `843757726b`. DFT
measured 225.93/228.53 ms and FFT measured 225.99/228.62 ms. Both routes
again repeated bitwise, with a maximum cross-route difference of 2.98e-7.
Final closure requires the remaining tier-one coverage, including DECIDE
on the remaining supported targets, Inkling 2 Mini, and the E2B comparative
deficits above, as well as normal PR review and CI. L4 and A100 remain user-deferred.

The original FP32 DECIDE Native HTTP comparison on Spark ARM CPU used
`9e4af7f847` and `5be5fbf2a3` with 32 samples per side in each phase.
All responses matched exactly at batches 1, 8 and 32. Batches 8 and 32
passed the latency gates. Median/p95 changed from 2676.57/2844.89 to
2672.74/2793.00 ms and from 10780.63/11300.32 to 10776.62/11076.40 ms.
Batch 1 remains unqualified for latency because candidate-only median
controls differed by 13.13%. Its measured A/B median was 339.54 to
320.10 ms.

The M4 Max Metal serving comparison at `843757726b` used the earlier
locally installed server (SHA-256 prefix `6bdc45d90ad9`). All five cases
matched outputs exactly. Two-clip EmbeddingGemma 2, Whisper, GLiNER2.5,
and DECIDE-1B passed 16-sample-per-side latency gates. Text EmbeddingGemma
2 initially had noisy baseline p95 controls and passed the isolated
48-sample-per-side rerun. Its median/p95 changed from 10.68/11.15 to
10.59/11.01 ms. This was a branch-to-branch regression check.

Subsequent scoped qualification covers these production paths:

| Revision | Backend and workload | Result | Remaining evidence |
| --- | --- | --- | --- |
| `6b41849019` | Spark GB10 CUDA HTTP vs issue baseline `9e4af7f847` | AA/AB/BB recorded 16 warm samples per side per supported workload. All ten shared workloads matched exactly. GLiNER p50 improved 13.34 → 10.88 ms and LightOnOCR 333.27 → 320.37 ms. Whisper, Qwen3 and all four E4B modalities stayed within 1.3% at p50. CUDA DECIDE passed on the candidate, while the baseline returned unsupported. EG2 text p50 rose 8.49 → 8.99 ms in the mixed matrix. The isolated 40-sample repeat matched outputs and measured p50 8.59 → 8.54 ms and p95 9.75 → 9.35 ms, with p50 control spreads of 1.7% and 4.1%. | Shared-GPU results against the issue baseline. Latest merged-main, external-engine comparisons and wide graph replay remain open. |
| `7c7c2e1a84` | Spark GB10 CUDA, full and tail packet fixture and 4B serving | All 28 focused checks passed with zero skips. The checked-in fixture captured a 64-row packet plus a three-row tail using shared attention scratch, then matched changed inputs on both replays. Released 4B served all 256 invoice pages with exact serial parity, reached 98-row pure decode, and recorded five graph replays at a maximum of 61 rows. | The wide serving gate failed. The reset trace showed no retained graph at 98-row claims. Graph lifetime attribution and comparative performance remain open. |
| `86024134de` | M4 Max Metal, released LightOnOCR 0.8B HTTP | All seven focused checks passed with zero skips. The warm singleton and the two-page HTTP batch returned identical text. The batch executed 21 batched decode steps. | Comparative performance and physical CUDA validation of the new KV preflight check. |
| `b2317f8e23` | Spark GB10 CUDA, repeated released LightOnOCR 4B wide serving run | All 28 focused checks passed. All 256 pages matched the serial reference at 7.43 pages/s. The 97-row graph requested 102,755,512 bytes of scratch with 25,718,976,604 bytes already reserved against a 25,769,803,776-byte GPU domain limit. | The largest replay was 61 rows. A shared or smaller physical workspace is required to qualify replay above 64 rows under this limit. |
| `8efe2c1cb3` | Spark GB10 CUDA, released LightOnOCR 4B with four concurrent 64-page requests | All 28 focused checks passed with zero skips. The serving run completed 256 pages with exact serial parity at 7.47 pages/s. The epoch reserved 2,815,361,024 bytes of shared decoder scratch. Graph storage for 97–98 rows hit the GPU domain scratch limit after optional cache reclamation. | Five replays completed at a maximum of 61 rows. Physical serving replay above 64 rows and comparative throughput remain open. |
| `defbd61b8f` | Spark GB10 CUDA, page-capacity bounds and assigned attention output | All 27 focused checks passed with zero skips. The 1,025-token batch matched independent paged attention and verified direct destination parity and alias rejection before KV writes. The released 0.8B HTTP fixture replayed two rows with a 44-byte pinned receipt. Direct driver validation of the checked-in PTX captured 64 rows and a three-row tail with reused scratch, then matched all outputs on two replays with changed inputs. | The direct driver result covers the CUDA packets. Actual serving replay above 64 rows, comparative performance and the complete composite declaration remain open. |
| `21c14d7bf4` | Spark GB10 CUDA, stable paged-attention backing and released LightOnOCR 0.8B | All 26 focused checks passed with zero skips. The HTTP fixture replayed two rows with 297,216 bytes of admitted attention scratch and a 44-byte pinned receipt. A separate prefill-first run admitted a 128-page window across two requests, completed all 128 pages with exact serial parity, and replayed at most three rows. | The wide replay gate failed. Physical replay above 64 rows, comparative performance and the complete composite declaration remain open. |
| `7b3f44fccc` | Spark GB10 CUDA, predeclared paged-attention geometry | All 24 checks passed with zero skips. The layout test checked full and tail packets; the released LightOnOCR HTTP fixture replayed two rows with a 44-byte admitted pinned receipt. Grouped audio and paged KV mutation checks passed in the same run. | Physical wide-cohort replay and a complete composite workspace declaration. |
| `c35ca1e482` | Spark GB10 CUDA, assigned FFN and merged ONNX token readback | All 60 checks passed with zero skips. The full and compact FFN precision schedules recorded one declared scratch interval and preserved numerical parity. GLiDE passed the tiled FFN checks. The merged decoder downloaded exactly four bytes after stage submission, preserved cache position when readback was denied, and matched the next reference row after retry. | The paired public CUDA HTTP benchmark uses this same revision. Later split audio attention publication has a separate qualification gate. |
| `58b3917a89` | M4 Max Native CPU and Metal, released Whisper Small against issue baseline `9e4af7f847` | All ABBA task outputs matched exactly and reached EOS on the selected backend. Each backend had 32 measured requests per side, with three warmups per arm. CPU task-lifecycle median/p95 was 654.25/658.25 → 654.47/656.11 ms. Metal was 461.86/462.96 → 345.08/345.92 ms. Both same-binary controls passed, with less than 0.25% drift across measured percentiles. | One fixed audio fixture and the complete task lifecycle. Updated public HTTP and Spark performance comparisons remain separate gates. |
| `29393629e3` | Spark GB10 CUDA, bounded decoder workspace and released T5-small | All 56 checks passed with zero skips. The imported CUDA decoder passed resident cache handoff. Released T5-small matched its full-prefix reference, held 12 independent self-cache and 12 cross-cache slots starting at prefill for prefixes 1, 8, 32 and 64, and fused serving suffixes after encoder retirement. Released LightOnOCR replayed a two-row decode with 44 bytes of admitted pinned readback and 2,017,280 bytes of shared layer storage. | The last warm T5 samples were 1.85, 1.88, 1.94 and 1.69 ms by prefix. These are single-cohort measurements without a paired baseline. The later exact FFN binding and scoped allocator changes are in a separate build. |
| `78da7dbf0c` | M4 Max Metal, shared audio frame ownership and merged ONNX handoff with released T5-small | All seven checks passed with zero skips. The cohort covered shared submission cancellation and foreign-frame ownership, audio scratch reuse and recovery after admission pressure, and merged decoder token selection with a denied-transfer retry. Released T5-small retained 12 independent self-cache and 12 cross-cache slots at each tested step and matched cached decoding against its full-prefix reference. The separate serving fixture fused suffixes after encoder retirement. | This cohort verified correctness and custody. Current-head comparison against the issue baseline remains open. |
| `3ab6ccb1d1` | M4 Max Metal, merged ONNX token selection and released T5-small | All four checks passed with zero skips. The synthetic merged decoder selected a token with less than one vocabulary row of download, preserved its suffix position when readback was denied, and matched the reference next row after retry. Released T5-small retained independent cache ownership at prefixes 1, 8, 32 and 64, and the separate microbatch fixture fused suffixes after encoder retirement. The Metal audio projection workspace test also passed. | The subsequent shared audio submission owner and readback preflight need physical qualification. This run did not compare latency against the issue baseline. |
| `c33d8628ee` | Spark GB10 CUDA, physical source convolution and channel RMS, released EmbeddingGemma 2 grouped audio | All 49 checks passed with zero skips. Direct convolution bound one conversion interval without application device allocation in the assigned run. Single-CTA F32 channel RMS needed no scratch interval. Grouped audio replayed twice and reported 132 operation-declared scratch intervals in the same 38,017,792-byte planned and captured arena. | The composite recipe still observes cross-operation lifetimes. This cohort measured correctness and physical ownership. |
| `c2448bed34` | Spark GB10 CUDA, physical FFN and cuDNN workspace, released LightOnOCR HTTP | All 47 checks passed with zero skips. Both direct FFN precision variants passed. LightOnOCR replayed a two-row decode with 44 admitted pinned readback bytes and 2,017,280 bytes of shared layer backing. | The separate 64-page ABBA run matched the serial reference in all four arms. Independent head storage measured 19.3975 and 20.1913 pages/s, with maximum replay widths of 0 and 64. Shared head storage measured 19.8275 and 19.3277 pages/s and reached 64 rows in both arms. The first control failed the 64-row replay gate, so the run does not establish throughput parity at matched replay widths. |
| `d239dbfdaa` | Spark GB10 CUDA, paged KV suffix validation, released LightOnOCR and grouped audio | All 22 checks passed with zero skips, including the direct paged-attention page-binding test and shared region validation. The released HTTP reader replayed with a 44-byte admitted pinned receipt. | The paged-attention scratch declaration landed after this run. The decoder still learns the composite lifetime schedule. |
| `20a5386d14` | Spark GB10 CUDA, released LightOnOCR 0.8B HTTP, assigned decoder head, and released grouped audio | The initial run passed 19 checks and missed the grouped audio fixture. That check passed on the same binary using the established fixture, for 20 verified checks with zero skips. LightOn used a 44-byte pinned receipt and the assigned head test wrote directly into its declared bank. Grouped audio again captured once and replayed twice. | Later preflight ordering changes and the complete declared scratch schedule. |
| `999368a573` | Spark GB10 CUDA, released LightOnOCR 0.8B HTTP and EmbeddingGemma 2 grouped audio | All 17 checks passed with zero skips. LightOn replayed a two-row decode with a 44-byte receipt in admitted pinned storage. Grouped audio recorded one graph and replayed twice with an identical 38,017,792-byte planned and captured arena. | The two composite scratch recipes still depend on observed allocation schedules. This run tested dispatch and ownership without a throughput comparison. |
| `b7f0ba1f9e` | M4 Max Native and Metal, Florence admission and GLiNER reduced formats | The combined regression suite passed 120 checks with 21 skips. The Native Florence public path used the planned decoder with retained preprocessing, unwound cancellation and allocation failures, and preserved compatibility at the exact base admission floor. The Metal Florence frame and reduced-format GLiNER numerical checks passed. | Released-model throughput on this revision. The CUDA checks in this local run covered metadata and geometry only. |
| `676b75ffb9` | Spark GB10 CUDA, released merged T5-small | Batched suffix decoding completed after encoder retirement. The grouped CUDA suite passed 16 of 16 checks with no skips. | A current-head throughput comparison against merged main. |
| `ae601982e2` | Spark GB10 CUDA, audio input contract and cache fixtures | All six checks passed, including physical audio capture and replay. | The composite scratch recipe still comes from an observed allocation schedule. Released-model performance remains unqualified. |
| `a4d50e41a0` | M4 Max Metal, released LightOnOCR-3-0.8B and audio cohorts | Both HTTP pages matched the single-image OCR output. Five four-token bursts completed with zero frame topology mismatches. The three-clip audio test used 108,101,632 incremental device bytes within its 134,217,728-byte ceiling. Managed audio prepared two arenas in one pause. | Frozen-main latency and throughput comparisons. These tests establish parity, submission topology, and the measured memory bound. |
| `17a365c92d` | Spark GB10 CUDA, released LightOnOCR-3-0.8B and EmbeddingGemma2 | Ten checks passed with zero skips. The decoder reused the admitted input buffer for both steps, and the warm-up head fixture wrote to the assigned logits buffer. The released two-row LightOnOCR graph replay used 44 bytes of admitted pinned readback. Released EmbeddingGemma2 flat audio and mixed-input admission checks also passed. | Current-head performance and measured peak scratch. Legacy decoder and composite audio still obtain their full workspace layouts from observed lifetimes. |
| `00609abb56` | M4 Max Metal, released Gemma 4 E2B QAT audio projector and segmented EmbeddingGemma2 audio | Three checks passed with zero skips. The Gemma 4 projector differed from the host reference by at most 0.000354 with all device operations enabled. Resident one- and two-clip prompt output matched the device reference exactly. | Peak scratch and latency on the final head. |
| `00609abb56` | Spark GB10 CUDA, original FP32 GLiNER2.5-Decide | The hash-pinned original checkpoint passed the distinct-input HTTP fixture, including four physical forwards for 32 items. A queued disconnect drained, restored leases, launched no queued GPU work and preserved retry results. | The GLiNER fast projection and Decide BF16 release fixtures require the eligible L4 configuration. GB10 evidence covers FP32 serving and the separately tested FP32 attention routes. |
| `918e1c597c` | Spark GB10 CUDA, released EmbeddingGemma2 audio and assigned-input fixture | Four checks passed with zero skips. Released flat audio, mixed-input admission and segmented audio passed. The source-linear fixture completed learning, actual graph capture and replay with refreshed device inputs. Borrowed outputs were rejected by the custody fixture. | CUDA memory and latency comparisons at the final head. |
| `3dcb19fb77` | Spark GB10 CUDA, released EmbeddingGemma2 grouped media and workspace fixtures | Six checks passed with zero skips, including physical warm-up, learning, capture, replay and assigned execution diagnostics. The two-clip cohort learned one workspace, captured one graph and replayed twice. Planned and bound arena capacity both measured 38,017,792 bytes, with zero capacity saved by external scratch repacking at this shape. The fixture also checked mixed text, image and audio, plus video. | Released HTTP latency and peak scratch comparisons, and replacement of the observed composite workspace with a declared layout. |
| `4e7d8cbc46` | Spark GB10 CUDA, original FP32 DECIDE, grouped EmbeddingGemma 2 and bounded decoder receipts | Ten checks passed with zero skips. DECIDE preserved exact outputs and restored leases for distinct-input batches up to 32 in both orders. Grouped audio replayed twice and the decoder drained a failed receipt transfer. | Frozen-baseline DECIDE throughput and declaration of the learned composite workspaces. |

At `6cf0c97584`, a controlled Whisper-small run used the released
checkpoint and the checked-in audio fixture against issue #1771's pinned
baseline `9e4af7f847`. Every run reached EOS on its selected backend, and
the output payloads matched byte for byte. Baseline and candidate
same-binary controls were within 0.9% in both directions at p50 and p95.
CPU lifecycle p50/p95 changed from 661.44/664.68 ms to 661.23/663.56 ms.
Metal changed from 460.49/462.25 ms to 344.22/345.35 ms. This comparison
covers the single fixture on CPU and Metal. CUDA qualification remains
open.

At `918e1c597c`, the public HTTP route compared the same pinned baseline
against a 71.49-second Whisper-small recording containing three speech
windows. On both backends the exact transcript and segment timestamps
matched across all arms. Baseline and candidate same-binary controls
were within 0.4% at p50 and p95 in both directions. CPU HTTP p50/p95
changed from 2049.20/2057.71 ms to 2049.89/2055.17 ms. Metal changed from
1410.80/1422.07 ms to 1065.45/1075.19 ms. These are whole-request timings
with the selected backend confirmed in each server log.

On Spark GB10 at `5be5fbf2a3`, the same 71.49-second Whisper-small
HTTP fixture matched the frozen `9e4af7f847` transcript and all three
segment timestamps exactly. All 12 arms verified CUDA selection.
Baseline/candidate p50 was 1370.54/1370.02 ms and p95 was
1372.55/1375.61 ms. Baseline-only and candidate-only controls differed
by at most 0.11% at p50 or p95. The run shared Spark with a separate
184 MiB CUDA context.

The same Spark revisions also passed the exact-output EmbeddingGemma 2
HTTP comparison with 16 measured requests per side in AA, ABBA and BB.
Text p50/p95 changed from 7.91/8.24 to 7.98/8.58 ms. Two distinct
equal-length audio clips in one request changed from 49.90/50.45 to
48.56/49.51 ms. All arms confirmed CUDA selection. The experimental
CUDA audio graph flag was enabled for both binaries.

Seven additional Spark HTTP cases passed exact output, backend selection
and latency gates against the same frozen baseline, with 16 measured
requests per side per phase. The separate 184 MiB context remained
resident at the start and end.

| Workload | Baseline p50/p95 (ms) | Candidate p50/p95 (ms) |
| --- | ---: | ---: |
| LightOnOCR | 326.07/328.31 | 322.63/325.79 |
| GLiNER2.5 | 12.64/13.53 | 10.43/11.37 |
| Qwen3 | 85.90/87.14 | 86.45/87.49 |
| Gemma 4 E4B text | 222.17/224.15 | 222.82/225.88 |
| Gemma 4 E4B image | 279.29/282.30 | 279.80/281.77 |
| Gemma 4 E4B audio | 217.47/221.51 | 215.84/222.66 |
| Gemma 4 E4B video | 253.30/256.94 | 252.78/255.20 |

Original FP32 DECIDE on the same Spark revisions passed all timing controls
with 32 measured requests per side per phase. Singleton payloads matched
exactly. Eight- and 32-item payloads matched in every field other than
classification scores, whose maximum absolute difference was 6.56e-7,
within the existing FP32 fixture tolerance. The strict bitwise failure is
retained in the qualification receipt.

| DECIDE batch | Baseline p50/p95 (ms) | Candidate p50/p95 (ms) |
| --- | ---: | ---: |
| 1 | 23.25/24.17 | 22.27/23.09 |
| 8 | 67.14/68.61 | 61.69/62.78 |
| 32 | 259.78/262.53 | 240.71/242.81 |

A separate local DECIDE-1B singleton case at `da4dea80de` passed
exact outputs and all timing controls with 32 samples per side per
phase. Native CPU p50/p95 was 123.38/127.72 ms on the baseline and
123.97/127.19 ms on the candidate. Metal was 29.86/30.46 and
29.95/30.35 ms, respectively. This used the cached DECIDE-1B checkpoint.

On M4 Max at `da4dea80de`, all ten Metal HTTP workloads matched
outputs and confirmed Metal selection against the frozen baseline.
Eight workloads passed the timing gates. Gemma 4 E4B image p50 fell
from 1085.83 to 737.17 ms and silent video from 1039.62 to 704.76 ms.
Whisper p50 fell from 488.56 to 371.62 ms. The two-clip EmbeddingGemma 2
audio p50 rose from 37.40 to 40.73 ms with valid same-binary controls.
EmbeddingGemma 2 text had unstable timing controls. Both embedding
cases require isolated repeats.

The 48-sample-per-side Metal audio repeat retained exact outputs and
confirmed the regression. Baseline p50/p95 was 35.40/36.14 ms and
candidate p50/p95 was 40.66/41.19 ms. Baseline-only and candidate-only
p50 drift stayed below 0.3%. The isolated Native CPU text embedding and
GLiNER2.5 repeats both passed exact output and timing gates with the
same sample count.

Metal audio route selection now samples completed GPU frames through
the existing retirement wait and keeps a measured slower route out of
the warm latency tail. A completed-frame trace measured roughly 4 ms
for eager frames and 6 ms for replay on the two-clip fixture. Against
the same frozen baseline, the fixed server passed with 48 measured
requests per side per phase, exact outputs, and Metal selection in
every arm. Baseline/candidate p50 was 35.30/35.52 ms and p95 was
35.62/35.97 ms. Same-binary p50 and p95 differences stayed within 1%.

At `34296ffb5a`, five Native CPU fixtures passed for resident handoff and
task output custody. The incremental decoder matched host-reference logits
after the encoder and destination session handles closed, and allocation
failure preserved the resident source for retry. The CLIP and CLAP fixtures
exercised quota lifetime and cancellation. The BERT head fixtures checked
resident input, final-logit materialization and the unknown-dtype fallback.
A separate seven-test CPU cohort passed for pending submission, readback,
retirement and observation. These use fixture models and do not establish
released-model or GPU coverage.

At `4e7233ca5f`, the imported ONNX reading fixture passed on Native CPU,
M4 Max Metal, and Spark CUDA. The explicit host reference kept its original
session and used admitted input storage. The resident GPU routes read back
the 12-byte vocabulary row and avoided the intermediate encoder download.
Both branches matched text, stop reason, and token count. The fixture also
checked cancellation and confirmed that separate Native contexts can
share resident storage while foreign GPU contexts take the host route.

At `60468a11d5`, the shared cache-role parser passed the focused physical
Metal and Spark CUDA checks for imported ONNX handoff and recognition of
qualified omitted cross-cache columns. Exact and omitted cache shape
validation also passed on both hosts. These checks exercise the resident
provider path and the batching contract. The declared host route remains
available for provider pairs without resident handoff support.

At `86ec14fea1`, six focused checks passed with zero skips on Spark GB10.
They covered imported ONNX cache handoff, retirement of an actual captured
KV lease outside its physical frame, BF16 projection replay against
frozen schedules, and source-audio learning, capture, and replay with
cuDNN. The same run checked publication of prefill geometry and CUDA
audio workspace provenance. The ONNX graph target and all 94 Wasm
compute tests passed locally, and the browser wasm32 build succeeded.
Released-model performance and replacement of the learned audio layout
remain open.

The Spark GB10 HTTP comparison used frozen main `20563ec50a` and candidate
`9e6097c363`, the shared cached models, and Google's official E4B QAT
Q4_0 GGUF with its projector. Each AA, AB, and BB phase used four arms,
two warmups per arm, and six retained measurements per engine and case.
All compared outputs matched exactly. The server logs verified CUDA
selection for every model in every arm. Another CUDA context remained
resident on the device.

| Workload | Main p50 (ms) | Candidate p50 (ms) | Change | Largest same-binary median difference |
| --- | ---: | ---: | ---: | ---: |
| Whisper | 382.46 | 382.73 | +0.07% | 0.24% |
| EmbeddingGemma2 | 9.07 | 9.01 | −0.68% | 4.39% |
| LightOnOCR | 320.18 | 321.08 | +0.28% | 0.73% |
| GLiNER2.5 | 12.83 | 13.32 | +3.87% | 1.63% |
| DECIDE | 40.75 | 40.16 | −1.43% | 1.94% |
| Qwen3 | 84.99 | 84.54 | −0.53% | 0.92% |
| Gemma 4 E4B text | 221.81 | 224.57 | +1.24% | 0.70% |
| Gemma 4 E4B image | 279.65 | 280.63 | +0.35% | 0.56% |
| Gemma 4 E4B audio | 216.67 | 219.62 | +1.36% | 0.35% |
| Gemma 4 E4B video | 254.58 | 256.78 | +0.87% | 0.42% |

The GLiNER2.5 and Gemma 4 text, audio, and video increases exceed the
observed controls in this cohort. Their higher-sample repeat is pending.

At `3e6bcf05c5`, both physical GPU fixtures passed the incremental
ONNX cache handoff and output-retirement regression. The shared role
parser now drives declared geometry and retained quota for self and cross
cache. The admission fixture rejects malformed merged-cache names while
decoder-only artifact outputs retain their compact self-cache spelling.

The same source revision passed three Spark workspace checks. The
legacy decoder recording with unpinned scratch executed the ordinary
result once and published no reusable graph. The audio metadata owner
retained custody when cleanup authority was missing. With the existing
cuDNN library explicitly selected, the BF16 source-audio fixture passed
learning, cancellation, recording, replay, and held-output checks.
These fixtures exercise the compatibility paths. They do not remove the
remaining declarative workspace migration.

At `61adc44649`, the M4 Max retirement cohort passed 129 of 142
selected tests in each run with the released T5-small merged decoder
enabled on Native CPU and Metal. On both providers, the released decoder
processed fused suffixes after encoder retirement. The physical KV
reservation followed actual Metal buffer aliases until the SDK retired
their backing. The remaining skips comprise 12 CUDA fixtures and the
opt-in Metal pipelined-runtime fixture. These runs cover retirement and
quota lifetimes alongside released T5-small correctness.

On Spark GB10 at `41465abfe9`, the CUDA retirement cohort passed 124 of
140 selected tests. The released merged T5-small decoder processed fused
suffixes after encoder retirement using the same ONNX artifact as the
local runs. Physical CUDA checks also covered bank-free failure, audio
arena output custody and detached NVDEC retirement. The 16 skips were
15 Metal cases and the CUDA-disabled video fixture. The separate Spark
capture cohort at the same revision passed 122 of 173 selected tests.
The packed-row and dequantized vendor recipes passed physical capture,
held output and eviction checks. The public BF16 audio fixture skipped in
the default-library run. It passed on the same Spark executable with the
existing cuDNN 9.19 CUDA 13 runtime, covering learning, cancelled capture,
recapture and replay. The full cuDNN capture rerun passed 123 of 173
selected tests. A subsequent opt-in CUDA check used the pinned LightOn/Qwen
reader packet fixture and verified exact two-page token streams across
capture and replay. With the same fixture and the pinned recurrent
prefill library, standalone CUDA generation matched unmanaged raw control
logits bitwise and verified that admission callbacks ran outside request
gates. The source still learns its audio workspace layout.
Replacing that learned layout and qualifying released-model performance
remain open.

At `552aba3e45`, the focused Spark GB10 cohort passed all 15 capture and
workspace tests with zero skips. The physical tests covered immutable
integer gather, F32 vendor GEMM capture, held outputs across eviction,
and address-bank retirement after a launch error. Capture-initialization
failure and vendor-cache invalidation exercised fallback before submission.
The ingress fixture recorded one capture and three replays, with one
32-byte upload and zero downloads on each replay. Pending scalar observation
covered submit, await and cancel on the physical provider. The workspace
tests covered sealed event drift, publication and disjoint output storage.
The legacy decoder and audio recipe gates remain open.

At `41237da4cc`, both the BERT and stateful decoder fixtures passed shared
preparation and output parity on Native CPU and physical Metal using ONNX,
Safetensors, GGUF and Q8 artifacts. The two CUDA fixtures also passed on
Spark GB10 at `35c208ee25`, completing this cross-provider fixture cohort.

A Spark GB10 loopback HTTP run at the same revision selected CUDA using
the default Inkling checkpoint directory. With execution diagnostics
enabled, the 28-token text prompt returned `4` and the 33-token image
prompt returned `Blue`. The common exporter emitted encoder, prefill
and decode-step reports. This run covers serial HTTP requests.

The Metal integer-gather compatibility guard now applies to the actual
axis-zero column-bias fusion. An axis-one I32 gather after a live F32 add
uses two assigned dispatches and retains both results independently across
later requests. The fixture also covers negative and invalid indices,
zero intermediate downloads, and ownership after session shutdown. The
initial mismatch came from the shutdown probe reusing the second request's
host index buffer. Restoring the first index before the final dispatch
makes that probe compare the intended result.

The same graph with a resident I32 index tensor and a host F32 add operand
now uses two assigned dispatches and issues zero downloads. The selected
Metal frame binds the host operand through its admitted ingress plan and
keeps the resident index on the device path. The stage adapter skips the
temporary import only for inputs named by the selected host plan. A live
Metal cache-branch operand uses the same ingress when the specialized
frame owns it. The boolean selector is validated before dispatch and the
fixture verifies that specialization eliminates its device binding.

At `644591f1b8`, asynchronous scalar readback requires a backend to
provide both finish and checked drain before submission. CUDA was the
only production provider and already supplied both. The unchecked
cancellation callback and its dispatch wrapper were removed. A failed
CUDA event submission settles the compute stream and, for staged
copies, the auxiliary copy stream before returning the error. The
worker restarts if retirement itself fails. The successful path adds
no synchronization.

Three focused Native tests passed, covering reservation rollback,
retirement and observation across an await failure. A simulated backend
without checked drain declined before submission. On Spark GB10, both
focused CUDA tests ran on the device. The ordinary test observed one
event wait for readback and one for draining an abandoned handle, each
on its own invocation. The failure fixture injected an event-record
error after a real direct or staged copy, checked the required
stream waits, and returned the original scalar on retry.

The public Spark HTTP matrix compared `644591f1b8` with frozen main
`20563ec50a`. It used the shared default checkpoints, the official E4B QAT
GGUF and projector, identical request and media hashes, and two warmups
and ten measurements per arm. Each engine contributed 20 crossover
measurements per workload. All ten output digests matched the frozen
reference and all 120 model-and-arm receipts selected CUDA. The same
184 MiB external GPU context was present before and after the run.

| Workload | Main p50 / p95 (ms) | Candidate p50 / p95 (ms) | Largest same-binary p50 difference |
| --- | ---: | ---: | ---: |
| Whisper | 382.73 / 384.00 | 383.51 / 384.63 | 0.20% |
| EmbeddingGemma2 | 8.42 / 8.52 | 8.70 / 9.22 | 3.27% |
| LightOnOCR | 322.24 / 324.56 | 319.37 / 321.03 | 0.76% |
| GLiNER2.5 | 12.94 / 13.85 | 12.73 / 13.48 | 2.24% |
| DECIDE | 39.98 / 40.85 | 40.06 / 41.26 | 0.46% |
| Qwen3 | 86.59 / 87.59 | 85.90 / 86.71 | 0.89% |
| Gemma 4 E4B text | 222.56 / 223.56 | 223.72 / 225.17 | 0.32% |
| Gemma 4 E4B image | 279.79 / 281.56 | 280.68 / 282.02 | 0.36% |
| Gemma 4 E4B audio | 218.01 / 220.85 | 216.88 / 218.88 | 0.99% |
| Gemma 4 E4B video | 253.81 / 255.73 | 254.42 / 257.67 | 1.34% |

All cases passed the 1.05 p50 and 1.10 p95 ratios, including both
same-binary controls. EmbeddingGemma2 increased 3.36% at p50 and 8.17%
at p95. The observed p50 increase was close to the 3.27% control
difference. Whisper and Gemma 4 text also had small p50 increases.
The cohort establishes output parity and the specified latency gates
on a shared Spark GPU.

The focused repeat used the same binaries, three warmups and 20
measurements per arm. It matched all three prior output digests and
verified all 36 CUDA model-and-arm receipts. EmbeddingGemma2 measured
+1.75% p50 and +2.67% p95, with a 4.60% same-binary p50 difference.
Whisper measured +0.26% p50 and +0.70% p95, with a 0.29% control
difference. Gemma 4 text measured +0.89% p50 and +1.30% p95, with
a 0.07% control difference. All three passed the latency gates. The
Gemma 4 text increase repeated above the measured control variation.

An instrumented Spark crossover used streaming for both revisions so
each emitted paired prefill and decode event reports. All four arms
produced 11 complete reports per phase with no collection failures.
After excluding three warmups per arm, the profiled HTTP p50 was
225.67 ms on main and 227.75 ms on the candidate, with exact stream
output parity. The candidate adds timing scopes for 24 assigned
attention operations per prefill, so the new attention time is a
coverage change and cannot be compared with the baseline's zero.
Other common prefill categories moved by at most 29 µs at their
medians. Learned arena high-water was 11,703,744 bytes on both
revisions, with 1,100 slots on main and 1,099 on the candidate.
These instrumented scopes do not account for the full HTTP increase.
A separate host-stage crossover used uninstrumented CUDA kernels and
the existing generation wall timers. The 24 warm responses per engine
again matched exactly. Median prefill stayed at 92 ms. Median decode
went from 123.0 to 124.5 ms, while total generation went from 215 to
217 ms and HTTP p50 went from 224.30 to 225.83 ms. The whole-millisecond
timers localize the observed difference to the decode interval.

A separate graph trace reproduced exact outputs and the same direction
of latency change. Each main arm began and instantiated 11 decode
graphs across 11 requests, followed by 43 persistent replays. Each
candidate arm began and instantiated 22 graphs and recorded 32
persistent replays. The total number of graph executions stayed at 54
per arm. In the trace, the candidate captured a second slot on the
next token, then alternated persistent replays between the two slots.
This identifies an extra capture per request as a candidate cause
of the small decode increase. The source of the extra slot selection
still needs qualification before changing the replay custody checks.

Two follow-up probes preserved the outputs and still captured 22 graphs
with 32 persistent replays in each arm. One released the owned token
after its embedding gathers. The other preferred a ready graph over an
unused compatible bank and ran with another CUDA context present. The
trace showed that a matching graph had both input banks available and
its output bank held by tensor-only lookahead. The lookahead now releases
its owned CUDA token after both embedding gathers enqueue on the decode
stream. If the tensor route declines after consuming the input, the
already resolved scalar seeds continuation before the step commits.

Across 11 requests per traced arm, the fix restored 11 captures and
43 persistent replays from 22 and 32, with the same 54 graph executions
and exact output parity. The uninstrumented comparison to frozen main
`20563ec50a` used 40 warm samples per engine with same-binary controls.
HTTP p50 was 223.14 → 223.59 ms (+0.20%) and p95 was 225.20 → 224.64 ms
(−0.25%). Outputs matched exactly. All 16 trace and timing arms selected
CUDA. Both control and latency gates passed. The median difference
exceeded the observed 0.11% same-binary spread.

A ten-workload rerun of `4c4c7493bb` against the same frozen main used the
default library path. All 120 model-and-arm receipts selected CUDA.
Outputs matched between the two binaries in every arm and every
crossover case passed both latency ratios. The GLiNER same-binary
median spread was 5.53%, above the 5% control limit. With 40 warm samples
per engine, its isolated repeat measured 12.68 → 12.58 ms at p50 and
13.51 → 13.62 ms at p95, with 1.91% same-binary median spread. Both
control and crossover thresholds passed on the repeat.

The Spark CPU crossover used the same two source revisions with 20
warm observations per binary and mode. Every response matched the
frozen Native output and all 120 model-and-arm receipts selected Native.
Only Gemma 4 audio and video passed both the control and latency gates.
The other crossover results remain provisional because their
same-binary controls exceeded the allowed drift.

| Workload | Candidate p50 change | Candidate p95 change | Controls within limits |
| --- | ---: | ---: | --- |
| Whisper | −1.9% | −36.0% | No |
| EmbeddingGemma2 | −6.5% | −5.6% | No |
| LightOnOCR | −0.3% | +33.6% | No |
| GLiNER2.5 | +14.4% | +17.9% | No |
| DECIDE | +2.7% | +5.4% | No |
| Qwen3 | −4.4% | −6.0% | No |
| Gemma 4 text | −46.6% | −61.9% | No |
| Gemma 4 image | −25.7% | −18.4% | No |
| Gemma 4 audio | −15.3% | −12.5% | Yes |
| Gemma 4 video | −25.5% | −11.1% | Yes |

The isolated GLiNER2.5 and DECIDE repeat used 40 warm observations per
binary and mode. All outputs matched and all 24 receipts selected
Native. DECIDE passed, with p50 594.79 → 610.92 ms and p95
611.90 → 628.19 ms. GLiNER2.5 measured p50 81.84 → 72.35 ms and p95
86.16 → 87.09 ms. Its main control drifted 7.98% at p50, so the
reversal of the initial median increase remains inconclusive.

The isolated LightOnOCR repeat also matched all frozen outputs and all
12 Native backend receipts. Its 40 warm samples per binary and mode
gave p50 11,389.27 → 11,339.78 ms and p95 12,208.70 → 11,876.24 ms.
The main control drifted 25.03% at p50, leaving the latency gate
inconclusive despite the lower candidate medians.

On Spark GB10 at `1a509ebfa1`, seven focused CUDA and workspace
fixtures passed on the default loader path. The BF16 source-audio
fixture skipped there. A repeat with the identical compiled test
binary and pinned cuDNN 9.19 CUDA 13 library passed it without skips,
including learning, cancellation, capture, replay, and held-output
checks. This establishes the observed recipe path's correctness
at that revision. Declared production recipe coverage remains open.

The default library path selected EmbeddingGemma2's F32 audio fallback.
The previous reference used the source BF16 recipe with cuDNN 9.19.
On frozen main, the same text request returned all 768 coordinates
identically under both policies. Its public model identity accounts for
the different digest, and the cuDNN run reproduced the historical digest.
The default-path focused comparison matched the earlier fallback digest
and passed all control and crossover gates for both models. With the
same installed cuDNN 9.19 runtime as the reference, the 40-sample focused
repeat matched both historical output digests and all 24 provider receipts
selected CUDA. EmbeddingGemma2 p50 was 9.00 → 8.88 ms and p95 was
10.18 → 9.56 ms. Its control and crossover gates passed. GLiNER's
crossover passed, while its repeated-main p50 spread was 5.22%, above
the 5% control limit.

The complete matched-cuDNN run of the same binary reproduced all ten
historical output digests. All 120 model-and-arm receipts selected CUDA,
and all crossover latency ratios passed. The initial repeated-main
controls exceeded the limits for GLiNER p50 (6.71%), DECIDE p95
(16.06%), and Qwen3 p95 (11.27%). Each isolated 96-sample-per-engine
repeat matched the historical output, passed the unchanged 1.05 p50
and 1.10 p95 control and crossover ratios, and recorded 12 CUDA
backend receipts. A separate 184 MiB CUDA context was present during
the matrix and repeats.

| Isolated workload | Main p50 / p95 (ms) | Candidate p50 / p95 (ms) | Largest same-binary p50 difference |
| --- | ---: | ---: | ---: |
| GLiNER2.5 | 12.66 / 13.71 | 12.89 / 14.02 | 2.61% |
| DECIDE | 40.04 / 40.85 | 40.13 / 40.96 | 0.41% |
| Qwen3 | 85.69 / 86.70 | 85.23 / 86.45 | 0.56% |

The same Spark binaries also served grouped EmbeddingGemma2 image, audio,
and video requests through the public embedding endpoint. Each crossover
engine contributed 16 measurements per modality, with two warmups per
arm. All embedding output digests matched and all 36 model-and-arm
receipts selected CUDA. Image p50/p95 went from 125.07/125.72 to
124.42/125.73 ms, audio from 26.49/27.76 to 26.40/28.13 ms, and video
from 159.60/160.83 to 158.91/161.36 ms. The three same-binary control
pairs and crossover cases passed the latency ratios. The data cover
these grouped inputs with one item per request on shared Spark GB10.

### Whisper Small multi-window Metal serving

The default enables packed Metal prefill for the 12-layer, 768-wide,
80-mel Whisper Small geometry. The existing environment override and the
provider’s admission and per-request fallback checks remain available.

The public reader decoded a 71.489-second input containing three separated
copies of the same English clip with timestamps enabled. The five phases
used one warmup and five measured requests in A–A–B–B–A order. A explicitly
disabled packed preparation and B used the default with no override. All 30
publications matched exactly, including three phrase segments and timestamp
offsets. The pooled warm p50 was 1413.81 ms with the override and 1374.38 ms
with the default on M4 Max, a 2.8% reduction.

The 71.49-second Whisper Small fixture also ran against whisper.cpp
`v1.9.6` on M4 Max Metal. Both warm HTTP servers used fixed English,
greedy decoding and phrase timestamps. With ten measured requests per
engine in ABBA order, Antfly measured 1378.43 ms p50 and whisper.cpp
measured 321.47 ms p50. Both returned the same three sentences after
trimming whitespace. The first phrase bounds matched. The two later
starts differed by 10 and 20 ms, and the last phrase end differed by
2.98 s. Antfly's CPU, Metal and Spark CUDA segment text and bounds
matched one another exactly on this fixture.

Whisper Small's owned encoder frames now prefer the existing Metal MPS
dense matrix-multiply path. The preference is scoped to encoder execution
and respects `TERMITE_METAL_ENABLE_DENSE_MPS_LINEAR`. With packed decoder
prefill enabled on both arms and the same five-phase schedule, the
disabled/default warm p50 was 1378.75/1132.22 ms. All 30 publications
matched the previous route exactly, including phrase boundaries.

Whisper Small now stores eligible immutable encoder matrices as F16 after
checking the full F32 round trip. A failed check leaves that matrix in F32.
Using the same five-phase protocol, warm p50 moved from 1134.25 to
1070.42 ms, with the same text and timestamps in every request. English
and Spanish MP4 fixtures also produced identical publications with fixed
and automatic language selection. Provider traces confirmed F16 slot use.

### Gemma 4 resident Metal projection

The qualified Gemma 4 E2B and E4B channel geometries use the verified
model-owned projector inventory by default on Metal. The existing
`ANTFLY_INFERENCE_METAL_RESIDENT_PROJECTOR=0` override disables this policy.

A same-binary M4 Max comparison used the official Google QAT Q4_0 GGUF
checkpoints and projectors, with 12 warm requests per case with the policy
disabled and eight with the default. All responses matched exactly within
each case. Warm p50 latency in milliseconds:

| Checkpoint | Image disabled → default | Silent video disabled → default |
| --- | ---: | ---: |
| E2B | 1084.52 → 740.02 | 933.40 → 601.07 |
| E4B | 1333.56 → 983.89 | 1149.18 → 819.58 |

A separate warm loopback comparison used llama.cpp `b12706`, F16 K/V,
no prompt reuse and a 48-token output cap. Both engines passed the four
short semantic fixtures. Cells are Antfly / llama.cpp p50 milliseconds,
with eight measured requests per engine and case. The Spark GPU had other
resident CUDA contexts during the comparison.

| Checkpoint and device | Text | Image | Audio | Silent video |
| --- | ---: | ---: | ---: | ---: |
| E2B M4 Max Metal | 472 / 223 | 740 / 314 | 251 / 121 | 600 / 363 |
| E4B M4 Max Metal | 567 / 436 | 987 / 517 | 332 / 211 | 818 / 620 |
| E2B Spark GB10 CUDA | 248 / 214 | 348 / 275 | 161 / 126 | 246 / 280 |
| E4B Spark GB10 CUDA | 352 / 324 | 540 / 462 | 260 / 215 | 386 / 464 |

On Spark GB10, both official QAT GGUFs served 131,060 text prompt
tokens with a 12-token output reservation using the default memory limits
and F16 K/V. Both retrieved the code placed at the beginning of the prompt
and returned HTTP 400 when the prompt plus the requested output exceeded
131,072 tokens. The single successful near-limit request per model took
570.17 s for E2B and 54.98 s for E4B with other GPU contexts present. The
E2B prefill used the single-K/V-head MMA schedule. The expanded generated
Flash schedule on GB10 covers the two-K/V-head geometry used by E4B.

The sequential llama.cpp `b12706` comparison used the same model,
131,060-token prompt and four-token response on the same shared Spark.
It took 16.19 s for E2B and 29.85 s for E4B.

On M4 Max CPU, the qualified Gemma 4 shared-KV route skips suffix rows
that cannot affect the published token and reuses decoded K/V across the
query tiles. A same-binary comparison used two warm control requests and
four warm default requests per model and modality. Every response matched
exactly within its case. Cells report disabled / default warm p50 ms.

| Checkpoint | Text | Image | Audio | Silent video |
| --- | ---: | ---: | ---: | ---: |
| E2B | 10301 / 1829 | 6444 / 3242 | 1066 / 639 | 5735 / 2229 |
| E4B | 20078 / 3619 | 10788 / 4758 | 1926 / 1174 | 10173 / 3573 |

The short warm CPU llama.cpp reference measured 467 / 15027 / 1224 /
24059 ms for E2B (four samples per modality) and 1126 / 15437 / 1405 /
24679 ms for E4B (one sample per modality), in the same modality order.

Both checkpoints also retrieved the same code on M4 Max Metal at 16,384
and 131,060 prompt tokens and rejected overflow with the 12-token output
reservation. These Metal runs qualified context admission and retrieval.

On GB10, the generated 64-row CUDA Flash kernel now also handles one
physical K/V head. It is selected for the qualified single-head decoder
beyond 8,192 live keys, and the short MMA route and explicit profiles
keep their existing contracts. With the regenerated CUDA 13.2 fatbin,
E2B returned the same code at 16,384 and 131,060 prompt tokens. The
near-limit request took 33.87 s versus 568.55 s with the original MMA
route on the same shared Spark. E4B returned the same answer in 55.48 s
at 131,060 prompt tokens. Both models retained the overflow rejection.

The shared-GPU Spark GB10 HTTP comparison against merged main
`4951ca13f9` used candidate `6b41849019` and completed 16 samples per
side per A/A, A/B and B/B phase for each of 11 workloads. Outputs matched
throughout. A separate 184 MiB CUDA context was present at both endpoint
snapshots. The receipt SHA-256 is
`84ffc004fb80ff2f3ba8a8f2f376a5c05e677b9cdc6ccafdb165a00837467a89`.

| Workload | Main p50 / p95 (ms) | Candidate p50 / p95 (ms) |
| --- | ---: | ---: |
| Whisper | 383.37 / 384.57 | 383.21 / 386.51 |
| EmbeddingGemma 2 text | 8.37 / 8.87 | 8.75 / 9.32 |
| EmbeddingGemma 2 grouped audio | 48.92 / 50.89 | 47.81 / 48.58 |
| LightOnOCR | 318.85 / 320.80 | 320.44 / 324.68 |
| GLiNER2.5 | 12.73 / 13.54 | 10.50 / 11.30 |
| DECIDE | 39.59 / 40.92 | 40.04 / 41.17 |
| Qwen3 | 86.63 / 88.71 | 86.36 / 86.71 |
| Gemma 4 E4B text | 221.38 / 223.10 | 220.85 / 222.60 |
| Gemma 4 E4B image | 278.52 / 281.65 | 278.44 / 281.05 |
| Gemma 4 E4B audio | 215.79 / 218.76 | 213.64 / 217.05 |
| Gemma 4 E4B video | 254.08 / 255.16 | 252.89 / 254.48 |

Text embedding p50 rose 4.62% in A/B. The magnitude of the A/A and B/B
p50 differences was 0.49% and 1.38%, respectively. An isolated repeat
with the same binaries matched exactly at 40 warm samples per side per
phase. A/B p50/p95 moved from 8.75/9.41 to 8.45/9.46 ms. With stage
timing enabled in a separate matched run, the encoder through final host
vector measured 5.874/5.901 ms (main/candidate p50) and pipeline p50 was
6.589/6.640 ms. The mixed-workload p50 slowdown did not reproduce in
isolation. These receipts qualify only the specified revisions.

Local CPU and isolated Metal HTTP comparisons used issue baseline
`9e4af7f847` and candidate `1e3d12f1f7`. The CPU comparison matched 10
workloads in all sampled arms. The grouped-audio workload failed exact
comparison between repeats of the frozen baseline. Candidate witnesses
agreed across inspected processes and differed from the baseline reference
by at most 1.79e-7 per coordinate. The isolated pinned-DFT and candidate
FFT controls distinguish baseline drift from cross-route differences.
CPU receipt SHA-256 is
`c1e5372762655973cdbfb6d3da119856295038219474792e82c96b1bb31cc840`.

The isolated E4B Metal comparison matched all four modality outputs
with no failures. The mixed-model Metal capacity failure remains a
separate gate. The isolated Metal receipt SHA-256 is
`3380cf834c05b327b0002cfb16be68c6b4c4a6ea47a628d04c98b3936407222d`.

| E4B workload | CPU baseline → candidate p50 (ms) | Metal baseline → candidate p50 (ms) |
| --- | ---: | ---: |
| Text | 7,955.46 → 3,058.61 | 448.94 → 452.40 |
| Image | 5,515.11 → 3,661.21 | 1,093.06 → 740.56 |
| Audio | 1,274.82 → 959.71 | 290.87 → 288.99 |
| Video | 5,163.63 → 3,026.77 | 1,042.13 → 706.56 |

The local CPU audio controls completed with exact equality throughout.
With both revisions pinned to DFT, the 16-sample-per-side A/B p50/p95
moved from 225.34/227.82 ms to 226.35/229.47 ms, with no same-binary
failures. The candidate-only default FFT also matched every response
across both arms. The DFT and FFT receipt hashes are
`ec2bfdf7ea8f04f00b5f394f622ef315b7e399438aadb3aeefb8935527000d20`
and `60516667126f9bacb91b88eb4f1f187485a42d7b58b041dcfbb27cfef6374965`.

The isolated two-clip Metal audio case also matched exactly. A/B
p50/p95 moved from 37.67/42.89 ms to 40.66/43.49 ms. Same-binary median
differences were below 1%; the p50 increase remains under investigation.
The Metal audio receipt SHA-256 is
`1835c78059945da6a58029628da300633053c41efd12ae095638adc988e7cda1`.

Mixed-model Metal HTTP at `f61c0c11f4` recovered two-clip
EmbeddingGemma 2 audio after the unchanged unified-memory limit denied
the first execution permit. Each of the six candidate processes logged
the denial and reclaimed an idle Metal peer before retry. All grouped
audio outputs matched across 16 warm samples per side per A/B and B/B
phase. A/B p50/p95 moved from 37.87/43.81 to 40.96/63.24 ms. The
candidate B/B p95s were 62.33 and 43.58 ms, so tail latency remains
unqualified. Gemma 4 text, image, and audio each returned 503 in all
eight arms. Video and the other workloads completed. The mixed receipt
SHA-256 is
`5f564a0ea554a5c3081f282ee5a2a2397dd75a3bacaa8dc2dcbe99fd9ae889d8`.

An isolated two-clip Metal audio repeat at `f61c0c11f4` used 48 warm
samples per side in each A/A, A/B and B/B phase. Every output matched.
A/B p50/p95 moved from 35.33/36.73 to 35.94/40.95 ms. The A/A p95s were
36.25 and 36.23 ms and the B/B p95s were 40.80 and 40.86 ms. The repeat
narrows the outstanding latency regression to the isolated tail on this
host. In a separate instrumented comparison, completed eager audio
frames took about 4.1 ms and completed replay frames took about 6.0 ms
in each candidate arm. These frame measurements are a diagnostic
separate from whole-request latency. The uninstrumented and instrumented
receipt hashes are
`b48f0385285a894d52382cc799396eb94d3c94d620a3101711c31134bd061c47`
and `f765e4b0b89afebe5585810db61c9afc742bcba696365cb0c1f39ca2cdfe82ce`.

The Metal mixed-model failure reproduced on the compiled E4B runtime
with text, image and audio prefill chunks of 512, 286 and 79 rows.
Execution scope and KV preparation succeeded. The provider entered
the per-layer input scope and returned a capacity error before
entering the decoder layer frame. The official E4B QAT checkpoint
contains a 2,312,110,080-byte Q6_K per-layer embedding table.
This is the source tensor size; the trace does not yet measure its
incremental charge or identify the denied reservation.

A candidate-only order control kept the same request bodies and
memory limits and ran video first. All four Gemma 4 modalities
completed with matching outputs in all four arms. DECIDE returned a
capacity error in every arm. The log also records E4B eviction
between video and the later Gemma requests, so this order control
does not establish persistent Gemma weight-cache reuse. The control
receipt SHA-256 is
`70e569973895877fbd754684cb213afde969f25f9011c688bbb22c6fa2ddf929`.

The compiled Metal trace subsequently identified the capacity denial
at acquisition of the per-layer embedding weight for all three
failing modalities. The request reached neither table lookup nor
projection. This identifies the operation returning the error;
it does not measure the charge or establish that it is redundant.

Spark GB10 CUDA qualification on `97ddc913be` passed all 29 focused
tests, including a short final projection packet writing into its
assigned span. In the same-binary LightOnOCR-3-4B comparison, both
arms completed 256 pages with exact reference parity. Full-width
and packet arms measured 7.4628 and 7.4588 pages/s respectively;
both replayed at most 60 rows. At 98 rows, the packet path reduced
the requested backend storage from 103,630,848 to 38,074,368 bytes,
but the same 24 GiB scratch domain still denied the reservation.
Park also declined independently. The packet arm failed the required
wide-replay gate and remains opt-in. Full-width and packet receipt
SHA-256 hashes are
`21b38922dda57caf49cb5876049a1e06c51fb76e5e0155c3be9cc00614d18f09`
and `8c3ae649f0b1f97017c87b7552384fe975214a35e885269b72d5d3e9c75b159b`.

The three-pair Metal audio selector rejected replay after exactly
three completed pairs for each of the three sampled geometries.
The subsequent steady-state log shows eager execution while keeping
its prepared arena. All isolated A/A, A/B and B/B responses matched,
but the A/B p50/p95 changed from 35.36/36.23 to 35.98/40.57 ms.
B/B p95s were 40.56 and 40.16 ms. The tail regression persists after
the shorter replay trial. The isolated and instrumented receipts are
`e9a92dcbc09d4e57462e6cc0aa6be465e0593861ad841adb703915906de09c7e`
and `d8832063947beef6731cd738b1892bb68b9c6f4e6f7259f29b71f65370ec3935`.

A separate Spark headroom diagnostic used the same binary and workload
with a 25 GiB scratch cap. Both arms again completed all 256 pages with
exact reference parity. Full-width and packet arms measured 7.3623 and
7.0856 pages/s, with maximum replay widths of 38 and zero. At the packet
arm's 109-row denial, existing host and backend scratch left 7,434,236
bytes before the cap, while storage requested 38,326,008 bytes across
both tiers. A larger cap let the serving workload admit more rows and
did not establish wide replay. The full-width and packet receipts are
`09c3bfec79832465d4baedc49c1adbfdc0245db5ec42c224342cd6fcb333b852`
and `46975f03aacb65d34bb9c7561007bd9fb0456858d31cffa2ddbe4955164c083d`.

Moving acquisition of the existing lazy per-layer embedding weight
before decoder execution recovered mixed-model Metal HTTP at the
unchanged memory limits. A retryable denial can now reclaim an idle
peer before prefill advances any state. The request keeps a pin on
the acquired weight through execution. In four same-binary arms at
the original workload order, all 11 workloads matched their first
observed response, including all four Gemma 4 modalities and DECIDE.
This was a capacity and repeatability control with one warmup and one
measured request per arm. Its receipt is
`4e1770f3a6a5e41102e35a0685936fd4ca447bf0dbc713bfef1cd8ce8b1cb14d`.

A same-binary Metal audio control disabled the optional prepared audio
plan in the B arms. All outputs matched across A/A, A/B and B/B, with
48 measured samples per side per phase. Enabled versus disabled A/B
p50 was 35.96 versus 35.87 ms and p95 was 40.55 versus 36.45 ms.
Enabled A/A p95 was 40.58/40.48 ms; disabled B/B p95 was
36.50/38.20 ms. This isolates the tail difference to the optional
plan path on this binary. It leaves the cause within the plan path
and its storage lifetime unqualified. The receipt is
`64b4ee11047e3bb0293d2bf5e1e8a80abe080c0e408d1c3bf8047b9caeb66fe8`.

Two further same-binary audio controls preserved exact outputs in every
arm. Restricting the prepared arena to linear outputs kept p95 at
40.43/40.22 ms in A/B. Keeping the prepared plan enabled and disabling
only its separate Metal storage scope moved A/B p95 from 40.52 to
37.27 ms, with p50 from 35.96 to 36.20 ms. The enabled A/A p95s were
40.30/40.74 ms; disabled B/B p95s were 36.84/36.94 ms. The scope also
affects linear tuning, so this comparison is evidence about the
scope as a whole. The linear-only and storage-scope receipts are
`bba80c62489419b3dced779a19eadb94da222b48d9ef6e3af23ed98890d7a3ff`
and `99a9b8d2c24b0d943308d3d3bd2e09bdea715bc87c2d57205f06319508050124`.

A separate 88-page reader-window diagnostic kept the original
24 GiB scratch cap and the 128-row physical limit. The packet arm
captured once and replayed twice at 82 rows, matching all 256
reference outputs. Full-width replay did not occur. Full-width and
packet throughput was 7.5119 and 7.4513 pages/s, so this pair
establishes wide execution and exact parity with room for graph
storage. The original 128-page window remains unqualified. The
full-width and packet receipts are
`f9070a2c64bb72c158cb5009d757860571ffdd9b674b1c50e68177ca89969554`
and `ce8de02f16825b182086fd0832722f300eef97002bb5f54c7a54f5e29f592ff4`.

Reusing pending quota for replacement audio buffers preserved exact
outputs but left the isolated A/B p95 at 40.25 ms against 36.64 ms on
the frozen baseline. Caching retained buffer sizes and filtering before
fence polling also preserved exact outputs; A/B p95 was 40.19 versus
36.32 ms. Neither candidate resolved the regression. The two comparison
receipts are
`cf6ba6c36cf25688a69887e2a25a0866242f1ad7118bbb07b6745482557e0c64`
and `b8d45d3d564e0fad167087efb88b9bcab144c49b42feb0e6665e1d84382403a8`.

The quota and fence experiment passed both focused Metal tests,
including rejection preserving pending credit and replacement
reusing it without another charge. The source experiment was
removed after the latency comparison showed no resolution.
Forcing all clipped-linear sites to use the fused route with
storage still enabled changed the two-clip output at the first
warmup in every forced arm. The forced route fails exact parity;
its receipt is
`fa1de179cd234d41b583d04351276e4c98b72d21ec14d61581da873377ffdd5f`.

Deferring new clipped-linear tuning probes until the Metal provider
has no active or submitted frame preserved exact output parity and
reduced the candidate tail in the 48-sample-per-side isolated
comparison. A/B p50/p95 was 35.41/36.23 ms on the frozen baseline
and 36.02/36.74 ms on the candidate. A/A p95 was 36.38/36.30 ms
and B/B p95 was 36.89/36.81 ms. The prepared plan, retained buffer
scope and previously qualified kernel choices remain available.
The latest comparison receipt is
`58620249381e551723dd5a3bfc41a270718de93097de621427e704af7db50866`.

The post-tuning Metal candidate matched all 11 responses against the
prior Metal admission repair in the original mixed-model request order.
Both configurations completed every sampled request at the original
memory limits. This A/B capacity and parity control used two measured
responses per side per workload. It has insufficient samples to
qualify mixed-model tail latency. The receipt is
`bf161bc8e8cdc6f4960c5326f5f92cf4d968d75b46ab26e5fda19d056a614a77`.

On `65328dbc10`, all 29 focused Spark CUDA tests passed. The
adaptive-packet candidate completed the original 128-page window,
128-row physical limit and 24 GiB scratch comparison. All 256
outputs matched the serial reference in both arms. Full-width and
packet throughput was 7.3816 and 7.3767 pages/s. The packet arm
replayed eight times, including three wide replays and a 97-row
maximum; the control reached 62 rows. The focused tests exercise
contraction after scratch denial. The successful physical packet
arm did not log a storage denial, so it does not demonstrate
contraction under pressure. The paired receipts are
`d6499b99a4687a1dcade013e47e8f639f1df2b9ed10c7a5d61264199addc4c82`
and `9f1b5d07ee8a38b918b46c2d97e64667e04ac416b7cc14b6336ee7d5bfb6fd8c`.

The same Metal server used for the tuning-boundary comparison also
passed the short Inkling 2 Mini ordered-image streaming smoke test
using the default checkpoint. The provider selected Metal
automatically. The two 50-token requests returned the expected
`red` and `blue` in order, each with stop, final usage and
`[DONE]`. Cold and warm wall times were 41.28 and 1.016 seconds.
This is a correctness smoke test with one request per order.
The JSONL receipt is
`b1021d98df97b87d1c624ec85a33aafca6b19a8b7384cfe554897ba8231cce0c`.

The Metal tuning candidate also passed the short and 6.4K Inkling
HTTP correctness cases using the shared checkpoint. The 6,396-token
text and 6,403-token image prompts both returned `271`, taking
80.03 and 80.18 seconds respectively. A separate INT4 image stream
sent five idle comments before first content at 80.24 seconds, then
returned the expected answer, final usage and `[DONE]`. The
unsupported INT8 streaming request returned HTTP 400 before opening
a stream. These are single-request correctness witnesses. The
current-head long-prompt speed gap remains open. The JSONL receipt is
`3f5a0d3a8c077a49b495e9063c8d6d2e234449d31d2fd82c7dcf004a86d2867c`.

The repeat on `36543cc485` passed all 29 focused CUDA tests and
matched every output in both full-window serving arms. It physically
exercised contraction at 98 rows. Scratch admission denied the
38,074,368-byte and 22,181,888-byte backend banks. The smaller
bank advanced to the arena phase, where the separate 20,808,192-byte
reservation was denied under the unchanged 24 GiB cap. The packet
arm therefore failed the required wide-replay gate in this repeat.
Full-width and packet throughput was 7.3997 and 7.1971 pages/s.
This witnesses precommit pressure and recovery to ordinary
execution. Sustained wide replay requires admission for the capture
arena alongside the available graph storage. The receipts are
`0d1ba7c3a48ab289777ba7fcf95f1f689b60c069d355feb4689f6f407e5e1bf8`
and `5c00f2d9967ee6b4f6ba142ab9938f54d3979f0c435fabdeefe3fb19b94cc7f8`.

A 6,396-token catalog prompt recreated for the released Inkling 2 Mini
decoder on M4 Max at `7bd68d399b` returned the lookup value `271`. Three
sampled chunks at positions 768, 3,072 and 6,144 attributed 78.7% of GPU
time to routed experts, 17.4% to attention and 3.4% to cross-pass
controllers. One full run measured 86.51 s with separate global queries
and 89.84 s with paired-query reuse. Both produced the same greedy tokens.

A compact expert projection prototype bounded the 2,048-route launch grid
to 643 entries while preserving the route arithmetic. A physical Metal
test matched all output bits for both GPU schedules against the ungrouped
projection and verified the compact list with invalid IDs and partial groups.
The released-checkpoint baseline/compact/compact/baseline runs produced
identical greedy tokens. Median wall time was 87.14 s for the baseline and
86.70 s for the prototype. Median command-buffer GPU time was 85.72 s and
86.33 s, respectively. The paired wall-time differences changed sign.

A second capture of the same catalog split the routed expert phases across
the three chunks. Gate-up accounted for 56.0% of GPU time and down for
22.1%. NVFP4 gate-up alone accounted for 51.5%. All three sampled command
buffers resolved completely, and the released decoder produced the same
eight greedy tokens as the earlier runs.

An isolated M4 Max test compared the generic NVFP4 gate-up projection with
a two-step unroll and a specialization for eight routes per input row.
The specialized kernel retained the original per-lane accumulation order
and matched the ungrouped BF16 output bit for bit across balanced and
skewed synthetic routing at 2,016 and 2,048 routes. The three median GPU
times moved from 35.01, 47.59 and 47.72 ms to 22.44, 34.02 and 34.95 ms.

The released checkpoint dispatched the specialized kernel 44 times in a
256-token chunk. In the baseline/specialized/specialized/baseline sequence,
prefill wall times were 83.56, 82.18, 85.49 and 95.72 s. Median wall time
fell from 89.64 to 83.83 s and median command-buffer GPU time fell from
89.39 to 83.64 s. The paired wall-time savings were 1.7% and 10.7%. The checked
full-vocabulary continuation logits and all eight greedy tokens matched
exactly across the four runs.

`ANTFLY_METAL_NVFP4_GROUPED_GATE_UP=1` opts into the specialization for
2,016 to 2,048 routes with a 2,304-wide NVFP4 projection, 128 experts and
eight routes per token. The flag defaults to off.

The follow-up compared the exact same 6,396 input token IDs on the same
M4 Max. llama.cpp b12776 (`e38ea719b`) with the NVFP4 GGUF and a 512-token
microbatch took 18.48 s median prefill over three uncached requests. A
single run at the same 256-token microbatch as Antfly took 20.28 s. Both
engines returned the expected lookup value. The GGUF uses Q8_0 for the
embedding, output head, and eight expert tensors. The released safetensors
use BF16 for the embedding and head and MXFP8 for those expert tensors.
Antfly used the released sharded safetensors for this comparison.

Antfly's same-binary Metal A/B on the released checkpoint compared the
specialized scalar groups with a BF16 16-route matrix tile. Each arm built
and checked its own 256-token prefill and 252-token tail layouts. With one
warm timed request per arm, prefill fell from 68.68 to 55.46 s and summed
command-buffer GPU time fell from 68.21 to 52.93 s. The eight greedy IDs
matched. The checked continuation logit row differed by 3.12 at most and
0.59 RMS. `ANTFLY_METAL_ROUTED_EXPERT_MMA=1` selects the experimental
matrix schedule. The flag defaults to off.

Independent synthetic NVFP4 gate-up measurements compared the 16-route
matrix schedule with the generic grouped scalar kernel across three
2,016- to 2,048-route cases. Median GPU time changed from 35.39, 40.66
and 40.09 ms to 11.47, 18.45 and 17.97 ms. The matrix results differed
from the scalar BF16 results by a relative RMS of about 0.00003. A
compact matrix launch preserved all outputs and moved the two skewed
cases from 18.29 and 17.77 ms to 16.29 and 16.17 ms. The wider
64-column tile failed to improve those results.

Three stage-timing samples of the matrix schedule at positions 768,
3,072 and 6,144 all resolved completely. Routed expert work accounted
for 63.5% of sampled GPU time, including 37.8% in NVFP4 gate-up and
19.2% in NVFP4 down. The earlier three samples of the scalar path
attributed 78.7% of GPU time to the routed experts.

A follow-up NVFP4 schedule loads four packed 16-bit values per lane
and shares the E4M3 scale across the 16 decoded weights. Against the
same matrix schedule compiled with Metal safe math, the three GPU
medians moved from 11.27, 18.40 and 17.88 ms to 4.84, 7.66 and
7.44 ms. Every BF16 output matched. The compiler's fast-math mode
introduced differences in the isolated vectorized projection. The
opt-in dispatch therefore selects the vector schedule only with a
safe-math library and aligned packed weights.

The released-checkpoint vector A/B dispatched 88 NVFP4 and eight
MXFP8 matrix projections in a 256-token chunk. Scalar versus vector
prefill took 74.51 versus 39.70 s, with 72.20 versus 39.59 s summed
command-buffer GPU time. Both returned `271` and matched eight greedy
tokens. The maximum and RMS continuation logit differences were 3.12
and 0.59. The vector result remains 2.15 times the llama.cpp 512-token
microbatch prefill latency and 1.96 times its 256-token result.

Three resolved samples with the vector schedule attributed 46.5% of
GPU time to experts, 43.8% to attention and 8.8% to cross-pass
controllers. The separately instrumented run took 34.45 s, including the
sampled frames, and returned the expected answer.

A separate synthetic BF16 attention projection probe compared four-row
scalar reuse with a 16-by-32 matrix tile. At 256 rows, the three medians
moved from 0.82, 2.17 and 1.48 ms to 0.64, 1.38 and 1.19 ms. The checked
relative RMS differences were at most 0.00037. This probe measured the
projection in isolation.

A context sweep on the M4 Max generated exact, shared token ID arrays
with an uncached lookup prompt. llama.cpp b12776 used a 512-token
microbatch and a 32,768-token slot. Antfly used the opt-in matrix
expert path with 256-token chunks and the source checkpoint. The
following table records time through the first token. Antfly's short
result is the median of three samples. Each other entry is one sample.
All responses returned `271`.

| Prompt tokens | Antfly prefill | llama.cpp prefill |
| --- | ---: | ---: |
| 256 | 1.234 s | 0.657 s |
| 8,192 | 41.350 s | 25.362 s |
| 32,760 | 232.542 s | 185.434 s |

The 32,760-token case leaves eight output slots in the 32,768-token
run. The released model declares 1,048,576 total tokens. Antfly's
maximum-context request plan requires 34,652,848,940 device bytes with
BF16 or 9,151,480,620 device bytes with a packed INT4 global cache,
before model weights. The BF16 plan cannot fit with the checkpoint on
the 36 GiB host. The 32K result measures a complete prompt. The
million-token figures measure capacity planning.

The physical Metal INT4 attention fixture passed on a synthetic
million-token cache. It checks the final queries across remapped
pages with and without relative bias.

In the isolated paged attention bench, a conditional single-exponential
schedule and a four-query-row version both matched the current
two-row schedule bitwise. At 32K, the three GPU times were 50.25,
55.77 and 127.56 ms. A branchless single-exponential schedule remained
bitwise equal and saved up to 3.9% in the tested cases. Separate QK
matrix and QK-plus-value matrix prototypes took 91.45 and 110.57 ms
at 32K. The released model comparisons retain the existing attention
schedule.

The compact expert route experiment reduced the 256-token prefill
median from 1.234 to 1.150 s. The 8K sample was 41.771 s and the 32K
sample rose to 267.436 s. The 512-row variant took 46.319 s at 8K on
the same compact-routing build. The benchmark branch returned to
the existing sparse expert dispatch and 256-row batch after these
trials.

A safe-math NVFP4 decode shader gives each SIMD lane 16 adjacent
weights to decode with one E4M3 scale. The isolated eight-route
projection took 0.251 ms versus 0.837 ms for the scalar kernel.
The trial at 32K returned the same three greedy token IDs. Its next
two decode steps took 100.65 ms versus 168.06 ms for the earlier
Antfly run and 93.78 ms for llama.cpp. The vector schedule is
available for small aligned NVFP4 projections through
`ANTFLY_METAL_NVFP4_VECTOR_DECODE=1`.

In a same-process 256-token repeat with sparse routing, three scalar
and three vector samples were interleaved. Median two-step decode time
fell from 117.99 to 85.45 ms. Prefill was about 1.222 s for both arms
and all six results matched the same token IDs. At 8K, a vector
sample took 93.10 ms for the same two decode steps.

A 16-split global BF16 attention experiment reduced isolated 32K
partial-kernel time from 53.83 to 47.99 ms. The released 32K run
took 229.418 s for prefill and 117.86 ms for two vectorized decode
steps. Its three greedy IDs matched the earlier runs. The roughly
1.3% difference from the original 32K prefill sample did not
establish a serving win, so the existing split schedule was retained.

A follow-up Metal stage profile separated dense attention projections,
the causal K/V and attention calculation, expert gate-up, expert down,
and controllers. The short chunk spent 456 ms in dense projections,
634 ms in expert projections, and 21 ms in the attention calculation
and its K/V stencils. Four complete samples at 8K attributed 35.35% to
dense attention projections, 31.20% to expert gate-up, 15.36% to expert
down, 8.42% to the attention path, and 8.84% to controllers. The
Command Line Tools installation did not provide Instruments GPU
timing for the matching llama.cpp kernels.

An M16 by N32 dense BF16 matrix schedule tiles K16 for the relative
projection and K64 for larger input widths. The 256-token same-binary
A/B medians moved from 1.238 to 0.794 s with two measurements per
arm. At 8K, one timed request per arm took 46.087 and 30.227 s. The
three greedy tokens matched in every arm. On the same prompts
llama.cpp took 0.657 and 25.362 s. The dense matrix schedule is
available through `ANTFLY_METAL_DENSE_BF16_MATRIX=1`.

The release GGUF audit sampled 153,600 decoded NVFP4 weights across
all 40 eligible expert tensors and checked the per-expert scales.
A Metal benchmark repacked all 40 GGUF tensors into adjacent
nibbles and interleaved gate/up rows without expanding the packed
weights. The 8K sample returned the same greedy IDs with native
safetensors and with the GGUF expert overlay. Wall time was 29.296
versus 32.577 s and command-buffer GPU time was 28.322 versus 27.174 s.
The overlay kept the other checkpoint tensors from safetensors.
A separate test exercised three real packed Q8_0 dense GGUF tensors
in a Metal matrix kernel and matched the independent BF16 expansion
bitwise. The full same-artifact load is measured below.

The `Inkling Metal catalog prefill benchmark` test reads comma-separated
JSON token arrays through `ANTFLY_INKLING2_BENCHMARK_PROMPTS` and loads the
released directory from `ANTFLY_INKLING2_METAL_MODEL_DIR`. The optional
`ANTFLY_INKLING2_BENCHMARK_GGUF_NVFP4` path enables the expert overlay.
Set `ANTFLY_INKLING2_BENCHMARK_GGUF` to load the entire text GGUF.
The benchmark reports prefill and greedy IDs after warming each prompt
geometry.

The grouped NVFP4 matrix schedule now uses an eight-route tile for
groups of eight or fewer rows. The 16-route grouping also keeps
two- and three-route tails together. The isolated skewed shapes moved
from 9.29 to 7.50 ms and from 11.88 to 9.92 ms. The balanced shape
moved from 4.84 to 4.94 ms. All isolated BF16 outputs matched bitwise.
The decode lookup-table alternative also matched bitwise and ran
slower across the isolated shapes.

The combined dense matrix and adaptive expert schedules produced
the following source-checkpoint times. The short row is a three-sample
median. The larger rows are single full requests. Each returned
the same three greedy IDs as the pinned llama.cpp NVFP4 GGUF.

| Prompt tokens | Antfly Metal | llama.cpp reference |
| --- | ---: | ---: |
| 256 | 0.700 s | 0.657 s |
| 8,192 | 25.185 s | 25.362 s |
| 32,760 | 138.264 s | 185.434 s |

A fresh llama.cpp repeat returned the same IDs and took 0.717 and
0.925 s at 256 tokens and 28.910 and 26.980 s at 8K. The range
includes run-to-run host and device variation.

Use `ANTFLY_METAL_DENSE_BF16_MATRIX=1` and
`ANTFLY_METAL_ROUTED_EXPERT_MMA=1` for the combined prefill schedule.
The benchmark also enabled `ANTFLY_METAL_NVFP4_VECTOR_DECODE=1`
for the continuation.

### Inkling 2 Mini GGUF text and image generation on Metal

The native session discovers `Inkling-2-Mini-NVFP4.gguf` and its optional
`mmproj-Inkling-2-Mini-BF16.gguf` from the same directory. The text file
provides the model geometry, loop schedule and tokenizer. The session uses
the resident Metal decoder for both text and image tokens. The projector
adapts GGUF patch filters from CHW to the HWC layout of the resident vision
encoder. NVFP4 and Q8_0 experts stay packed, with block scales in separate
planes. Dense Q8_0 text weights are expanded to BF16 while loading, and
model admission includes that expansion and the resident projector.
The loader sizes host staging from the tensors it converts together.
The released pair had a 21.25 GB combined admission estimate, including
1.51 GB for staging. The production server admitted and warmed the model
with the default memory policy during startup.

On the M4 Max, Antfly and llama.cpp b12776 used the same released GGUF
pair, PNG bytes, message framing, and greedy one-token output. Both
returned the expected colors and identical prompt token counts in all
15 requests. The table reports the median of three warm requests per
case. Antfly timings are in-process generation latency and llama.cpp
timings are loopback HTTP latency.

| Image | Prompt tokens | Antfly before threshold change | Antfly with 192-route threshold | llama.cpp |
| --- | ---: | ---: | ---: | ---: |
| 40 × 40 blue | 30 | 594 ms | 208 ms | 346 ms |
| 40 × 40 red | 30 | 586 ms | 209 ms | 341 ms |
| 80 × 80 blue | 33 | 634 ms | 219 ms | 374 ms |
| 320 × 320 blue | 93 | 1,589 ms | 449 ms | 548 ms |
| 640 × 640 blue | 285 | 1,405 ms | 1,032 ms | 1,010 ms |

The matrix schedule was enabled in both Antfly runs. The comparison
changes its minimum from 1,024 routed rows to 192 using
`ANTFLY_METAL_ROUTED_EXPERT_MMA_MIN_ROUTES`. All three Metal optimization
flags above were enabled. Standalone warm image encoding took 4–8 ms
at 40 × 40, 7 ms at 80 × 80, 32 ms at 320 × 320 and 173 ms at 640 × 640.
The full GGUF pair used 19,645,215,904 resident Metal bytes. A warm-cache
model load took roughly 32 seconds.

The preloaded Antfly HTTP server returned the same answers and prompt
counts through `/ml/v1/chat/completions`. Its median loopback latencies
in the table's order were 215, 216, 223, 454 and 1,039 ms. That binary
used a local architecture hint for discovery. A separate physical
regression passed cold discovery and generation with only the two
GGUF artifacts present.

Using the whole GGUF without a projector, the same-token text sweep
matched llama.cpp's three greedy tokens at all three lengths. Each
Antfly time is one warmed prefill measurement.

| Prompt tokens | Antfly Metal GGUF | llama.cpp |
| ---: | ---: | ---: |
| 256 | 0.683 s | 0.657 s |
| 8,192 | 25.292 s | 25.362 s |
| 32,760 | 209.260 s | 185.434 s |

The 32,760-token run spent 205.432 s on the GPU. It was 13% slower than
the pinned llama.cpp sample. The earlier 138.264 s Antfly result used the
safetensors checkpoint.

#### Tuned same-file GGUF prefill sweep

The opt-in dense matrix path uses a 32-by-32 output tile with K32 for
wide aligned projections and K16 for relative projections. The smaller
matrix tile remains available as a fallback. On seven isolated shapes,
the chosen tile matched the earlier matrix tile bitwise. Wide projection
medians improved by about 10–14% on the tested shapes. A 16-by-64
alternative was slower. The aligned Q8_0 expert matrix path reuses the
half scale across 16 weights and converts four signed weights at once.
The isolated Q8_0 matrix runs preserved all BF16 output bits and moved
from 12.79–17.46 ms to 4.74–6.46 ms across the three measured cases.

The 512-token batch uses 128-query global reduction tiles. With the new
dense matrix tile and the earlier Q8_0 expert kernel, the 8,192-token
request took 22.656 s. A 32,760-token request with the same 512-token
batch took 212.886 s. The earlier 256-token batch repeated the 32,760
case in 153.840 s, so the long-prompt path retains 256-token batches.
With routed matrix prefill enabled, production chooses 512-token batches
for prefill lengths from 512 through 16,384 and retains the existing
smaller batch outside that range.

The tuned sweep ran the engines sequentially on the M4 Max with the
same released NVFP4 GGUF and identical uncached token arrays. The
llama.cpp b12776 run used a 65,536-token slot, a 512-token microbatch
and F16 KV. Antfly used BF16 KV and the production batch selector.
The 128-, 256- and 512-token entries are medians of three warmed
samples. Each longer entry is one complete request. Both engines
returned greedy token IDs `82049, 200010, 200006` for all 14 requests.

| Prompt tokens | Antfly Metal | llama.cpp | Antfly latency reduction |
| ---: | ---: | ---: | ---: |
| 128 | 0.364 s | 0.418 s | 12.9% |
| 256 | 0.618 s | 0.636 s | 2.8% |
| 512 | 1.153 s | 1.185 s | 2.7% |
| 2,048 | 5.040 s | 5.305 s | 5.0% |
| 8,192 | 23.153 s | 24.421 s | 5.2% |
| 16,384 | 50.814 s | 59.510 s | 14.6% |
| 32,760 | 157.943 s | 258.749 s | 39.0% |
| 65,528 | 390.118 s | 609.713 s | 36.0% |

The 32,760-token Antfly result also beat the earlier 185.434 s
llama.cpp sample that used a 32,768-token slot. The final sweep used
`ANTFLY_METAL_DENSE_BF16_MATRIX=1`, `ANTFLY_METAL_ROUTED_EXPERT_MMA=1`,
`ANTFLY_METAL_ROUTED_EXPERT_MMA_MIN_ROUTES=192` and
`ANTFLY_METAL_NVFP4_VECTOR_DECODE=1`.

On the Metal HTTP build for `ad8622b63f`, Inkling 2 Mini selected Metal
automatically with the greedy-prefill override unset. The warmed 28-token
text and 33-token blue-image requests returned `4` and `Blue`, each
with one completion token, in 545 and 673 ms respectively. An unsupported
INT8 cache request returned HTTP 400 before streaming. The short-case
assertions passed. The wrapper then incorrectly started its optional
deep comparison, which was stopped. The receipt
`c7bba56cd68a9265359cdef735961a84ed9862e54fe9927ae5fa2d04befdcf60`
covers the completed short requests only.

On Spark at `cf1373be37`, all 29 focused CUDA checks passed. A
same-binary LightOnOCR 4B run compared adaptive standalone logits packets
with 16-row logits packets allocated through the existing stream arena.
Both arms matched the serial output on all 256 pages under the unchanged
128-page window and 24 GiB scratch cap. Each arm replayed above 64 rows
three times without admission denials. The standalone arm reached 97
rows with a 31,784,960-byte logits bank and 7.2579 pages/s. The arena arm
reached 98 rows with zero separate logits-bank bytes and 7.3020 pages/s.
This first pair establishes successful wide replay with shared backing.
The order-reversed comparison is pending. The two receipts are
`2396762cc6393a5db9357cc672d44ec99cc94371ca918cb48cc01d256f63318a`
and `9472fbacb69c92dcdd5db7d60d3969bc373e3024ad04c120ea873459c9620de1`.

The reverse-order run reused that binary and workload. The shared arena
again matched all 256 outputs and passed the wide gate, reaching 97 rows
with three wide replays at 7.3087 pages/s. The standalone arm also matched
all outputs and measured 7.4274 pages/s, but replayed at most 61 rows and
failed the wide gate. Neither arm reported admission denials in that run.
The results establish reproducible wide replay with shared backing in
this workload. The rates do not establish a throughput win or justify
changing the default across supported signatures. The reverse receipts
are `5b8c2570ce03df9e56c453193c1c4338b224c4d4b4e9e1beb890dc468dd1cfdc`
and `3bba08b192be4f5d33502f4b5b1fb2c62dd3f96910c0a94c2079228fe91fc93f`.

On Spark at `32d9d1b082`, the released LightOnOCR 0.8B two-page HTTP
test verified exact output parity and reported completed CUDA replay.
The invocation report attributed two logits rows to the stream arena,
zero bytes to a separate logits bank, 297,216 bytes to declared
attention scratch, and 44 bytes to the admitted pinned readback.
The focused cohort passed 28 of 29 selected tests. The remaining
EmbeddingGemma 2 test failed during fixture loading because the
launcher lacked the image and audio links. The next run reuses those
fixtures from the successful earlier cohort. The receipt is
`abb67ac065507756723c05d2b474d2b6f73dd6ed9f6cc87e4148ce0f3a60b018`.

The typed storage-layout revision `e535ad9229` passed all 29
focused CUDA tests on Spark with both media fixtures present.
In the subsequent same-binary full-window pair, both arms matched all
256 outputs. The arena arm reached 97 rows with 16-row logits packets,
zero separate bank bytes, and 7.3876 pages/s. The standalone arm reached
61 rows and 7.4161 pages/s, missing the wide-replay gate. Neither
arm reported an admission denial. The focused test log hash is
`d46028559514a8cb03c0f36c7b95a0bda0cfec483810d9b4b0dd4720290acb5f`.

A same-binary ABBA run at `e535ad9229` compared the full-width
default with the shared arena for LightOnOCR 4B. All four arms matched
all 256 outputs. The full-width control measured 7.3536 and 7.3555
pages/s with no wide replay. The arena measured 7.2213 and 7.2596
pages/s, reached 98 rows in both arms, and recorded three and four
wide replays. Its mean throughput was 1.55% below the control in this
pair. The shared arena remains opt-in while the latency cost is open.

At `264a27fffd`, the released DECIDE-1B checkpoint passed the
required-Metal HTTP classification and admission-release fixture.
The same fixture requested Native CPU and hit retryable model-load
admission under its explicit 6 GiB host budget. The earlier timed
Native serving comparison used the runtime's automatic host budget.
The Metal and restricted Native test log hashes are respectively
`2700b8422b66c14cbf0d416d6d3cd2da6a46a590b12004b0e44d87a40c471c95`
and `05ca4aa530c437663ddd83d0a04acbb3d40564986e92aa00d57ac839a690b77d`.

The released DECIDE-1B checkpoint passed the required-Native HTTP
fixture with automatic host budgeting. The expected labels were
returned and all request admission units were released. This check
uses the same host budget policy as the earlier timing comparison.
The log hash is `8261b1bf7b8525a785fbcf07316d1e1d01cccd1371b112604cf242f91ada2490`.

At `426ced9422`, single-request and batched model admission share the
retry, eviction and terminal diagnostics path. The change deletes 45
authored lines and adds 14. Six focused tests passed, covering the
released Native DECIDE HTTP fixture, idle VAD reclamation, required
residency, optional staging, permanent failure accounting and
failure propagation to load waiters. The log hash is
`e923c9835550d7c67a8641261dfeebaddcf041426ee9ae06211981c867c40abb`.

The borrowed logits-row revision `af26d3f4b6` passed all 30 focused
CUDA checks, including the retained-view regression. Both full-window
serving arms matched all 256 pages. The shared arena reached 97 rows
and delivered 7.3831 pages/s. The standalone packet arm delivered
7.3691 pages/s and missed the replay gate. The arms use the same
binary, so this pair verifies each storage route and does not
isolate the impact of removing the host view allocations. The
receipts are `81dc942657692251dc137447d5bf1c6151a422ce974b6e8d1174816b184415a7`
and `e00230dabf8ce8f2fab7ea26460d02b3461579b7fd61267a8da429ea9fc5d57e`.

A same-settings ABBA run compared `e535ad9229` with `af26d3f4b6`
using the arena in every arm. The first retained-view arm exhausted
GPU-domain scratch during page admission and did not finish. The
second retained-view arm matched all 256 pages at 7.2330 pages/s,
with three wide replays at up to 97 rows. Both borrowed-view arms
matched all 256 pages at 7.2765 and 7.2790 pages/s. The first had no
replay and the second reached 97 rows once. The incomplete control
and differing replay counts leave the throughput effect unresolved.

At `cf1a159b0c`, the released T5-small merged decoder passed the
suffix microbatch test after encoder retirement on Native and Metal.
Both runs used the shared ONNX artifact with SHA-256
`f6d2874dafd291458e59f3762915e7111cc66caaffedbffb78d2d5fa42f6cdce`.
The same focused cohort also passed the Native Node handoff fixture
that retains encoder output through Node and session close.

The diagnostic baseline at `25f946f673` passed 30 focused CUDA tests.
Its full-window LightOnOCR run matched all 256 pages at 7.2885
pages/s, with one two-row replay. One page admission requested
93,676,716 bytes in the GPU scratch domain. The post-denial sample
observed 25,768,492,592 admitted bytes against the 25,769,803,776-byte
cap. This is a domain-local snapshot and does not attribute the
admitted bytes to individual owners.

The reader publication repair at `0af60f7b4d` passed all 31 focused
CUDA tests. The physical warm-follower fixture verified that a page
using existing workspace enters the admitted cohort and that
unregistering it restores the prior count. The local rollback test
also verified that denied batch growth preserves existing metadata.
The initial full-window serving run matched all 256 pages at 7.1570
pages/s and reached 97-row replay. GPU-domain scratch pressure still
occurred under the unchanged cap. The test and serving receipts are
`52d4ce2752af428fca04d736afee3462b2ac223ac34608b2d70fb7daef5eb73d`
and `eeac946d572505a2902d3cb7c2bd5398aa9e25f87005cce8d6ac87c557053561`.

The order-controlled repeat compared `25f946f673` with `0af60f7b4d`
using the same shared-arena configuration and 24 GiB scratch cap.
All four runs matched all 256 pages and reached 97-row replay. In
ABBA order, the rates were 7.2905, 7.3832, 7.1901 and 7.2756 pages/s.
Mean rates differed by 0.05%. The pair supports throughput parity
for this reader repair. The number of wide replays varied from two
to six per arm, and sustained wide replay remains a separate gate.

At `3e037a3f45`, five focused ONNX tests passed. The resident fixture
verified that the decoder materializes only the final vocabulary row.
Three Native opaque-affine fixtures verified alias liveness through
intervening allocations and exact branch outputs. The declared host
workspace fixture rejected an inconsistent target before opaque decoder
access. The log hash is
`83d2519787a1c43f729a283f8e2f8c4a0f882907642f0eed3ee3ba78bdeb61a6`.

On Spark GB10 at `a72bfddb4a`, all 34 selected CUDA checks passed with
zero skips. The imported resident decoder fixture selected the expected
token on device and checked that rejecting the candidate reads the same
resident final row without redispatching the decoder. The released
T5-small suffix test separately checked fused decoder state after encoder
retirement. The CUDA log hash is
`890f6da3bad5a3f177cac02ff0c5cf2ab3310dbf3622d876123fe19e2d80dc16`.
On local Metal at `0649355f5d`, all three selected checks passed with
zero skips. The normal reader entrypoint matched the host reference and
recorded a four-byte token download. These fixtures establish correctness
and transfer behavior. Reader latency and throughput require timed serving
comparisons.

At `5bba7cd4c4` on Spark GB10, 33 of 34 CUDA checks passed on the
first run. The packeted head rejected a full-width write into a
smaller admitted bank before processing the correctly sized packets.
The released LightOnOCR HTTP test replayed two rows with a 44-byte
pinned receipt and 297,216 bytes of declared attention scratch. The
first run skipped T5-small because its fixture variable was unset.
The single skipped test passed on the same binary with the merged
decoder from the shared model directory. The two log hashes are
`fddd106a76d18bd4260797c29fa5f3199875dac2d322da52e0dd43384a8ba8ad`
and `84f6f35907e6ca826ce5dc74297f2371fc4e38293e2227951dc18ff8779c5677`.

At `d5df0de679` on Spark GB10, 34 CUDA checks passed with zero skips.
The report fixture retained the eager-burst count through publication
while preserving the latest capture or replay receipt. The LightOnOCR
HTTP fixture still reported replay, a 44-byte pinned receipt, and
297,216 bytes of declared attention scratch. The log hash is
`671077be8048373c648d1906f565bf4c99ef60f6139c6e57ee93a149868917d1`.

On local Metal, the focused cohort through `da2ac4959c` passed all
three checks. With device selection unavailable, the physical fallback
selected token 1 and recorded 12 bytes of host access for one F32 row
of a two-row tensor. The normal reader entrypoint also matched the
host reference. The log hash is
`e825cef836db554e08dbdcd2b83c3a3d4895d0aba84d7ea5487ce2dca4cce4bf`.

At `4da5997db2`, Spark GB10 passed all 35 selected CUDA checks.
The same binary passed the released LightOnOCR HTTP check with
recurrent fusion disabled. Both runs replayed two rows and returned a
44-byte pinned receipt. The fused run bound no recurrent scratch, and
the unfused run bound 65,536 bytes within the same 297,216-byte bank
used by attention. The standard and unfused log hashes are
`1ec1af4fe0d5fcdee84debf1f02e9b0c10be685a4fbf7f64f35e3ef70a944caa`
and `29e3adaf879a69739870abca1f03ce6882699d38aae2886d4d4eae6a394c12ce`.

At `7250827ac1`, Spark GB10 passed 36 CUDA checks with zero skips.
The invalid audio input was rejected before CUDA allocation. The
unpublished-output test verified that a borrowed destination did not
advance the owning scope and that retiring the actual allocation
completed the declared event sequence. The released LightOnOCR HTTP
fixture still replayed with a 44-byte pinned receipt. The log hash is
`a60570abdc1ddfa254285f5f92c5d67bd32983d9bfc5937b78d7ab3aaabc2971`.

At `62444a7607`, the released GLiNER2.5 Decide 1B checkpoint passed
the HTTP classification fixture on Native and Metal using the same
local test binary and shared model directory. The same build passed
Metal Whisper initial/decode parity, Native Whisper cross-cache
cancellation, and the physical Metal final-row fallback. The four-test
cohort and the separate Metal DECIDE run had zero skips. The log hashes
are `74585bc7af2b4e285d343d27adc82ccf447220a953f0fd2fccf0e732afd6b84f`
and `01f5dbce8f54d7d75e684a28218bd97bae85e5ba7faa9e7f0c6ba1ffefedddbc`.

At `bd0e05a4e3`, Spark GB10 passed all 38 selected CUDA checks with
zero skips. The captured audio fixture reshaped a held output into a
retained device view, consumed it through eager execution, and wrote
an independent result with zero device copies. The ONNX cache-input
gather fixture also passed using the shared CUDA batch-copy submission.
Its synthetic 48-row fixture accumulated 1.92 ms serial and 0.97 ms
fused across 12 interleaved samples per route. Controlled serving comparisons are still required. The log hash
is `372d4c9b65963e47f58e9a587255cae2990fd169ac2cf4c424587c78c8d7d12d`.

A same-binary Metal ABBA test on top of `7fac50bbb4` compared a
shared-input vision gate/up projection pair with the existing scalar
clamp path. The official E2B projector declared matching input bounds
for gate and up in all 16 layers. With eight measured samples per arm,
mean arm-median latency was 643.89 versus 643.86 ms for image and
600.77 versus 600.91 ms for silent video. All measured responses matched
across arms. The toggle did not yield a measurable serving improvement,
so the experimental source was removed. The receipt hash is
`d5f38ffee83de0327e1fb51684e3001629da39d85e6ae2d32126d18f5a0bb2a0`.

On Spark GB10 at `2c6206072a`, 34 CUDA checks passed without skips.
The parked decoder graph survived unrelated sequence and recurrent
retirement, replayed with exact outputs, and retired when a captured
binding was released. Released grouped audio matched its repeated
vectors exactly using a 38,017,792-byte arena and two graph replays.
The test log hash is
`239004836385b43638fbca95668a45fbb6aadb6f44de877c01d89fc4fe926ef1`.

All four arms of the same-binary default/shared/shared/default
LightOnOCR 2×32-page comparison matched the serial outputs exactly.
Throughputs were 19.9178, 20.1425, 19.6868 and 20.9036 pages/s. Maximum
timed replay widths were 2, 0, 64 and 64 rows. A1 retired its 64-row
capture after two tokens during page cleanup. B1 recorded no replay.
Both final arms replayed at 64 rows and retired the captured binding
after ten tokens. The measured throughputs do not establish a reliable
default/shared difference because replay eligibility differed across arms.

At `6d4977de07` on Spark, all 34 selected CUDA checks passed without
skips. Source local-relative attention wrote into assigned output rows
with exact single- and multi-block outputs, unchanged sentinel rows,
and zero device-to-device copy bytes. The released grouped checkpoint
still matched repeated vectors exactly and replayed twice with
38,017,792 planned and captured arena bytes. The test log hash is
`a079da40a732781946571f5ce5979d3d17c8b8bd6ada5284597e43c116f94616`.

On Spark GB10 at `386a7ba09e`, 37 CUDA checks passed without skips.
The grouped local-relative attention fixture verified exact independent
clip outputs and one workspace allocation interval. Released grouped
audio still recorded two replays and 38,017,792 planned and captured
arena bytes. The log hash is
`e6c5014329628389a1178a560f0466dafc03682df7c19428e0b69006851f6c12`.

The same-binary LightOnOCR 2×32-page ABBA comparison matched the
serial output in all four arms. Rates were 8.5401, 7.0469, 13.3180
and 9.3791 pages/s. Maximum replay widths were 19, 3, 8 and 0.
The last arm retired a 64-row graph while it was still learning.
All four arms failed the exact 64-row replay gate. A separate process
held a GPU context when inspected after the run. These receipts
establish output parity for this comparison, with throughput and
consistent 64-row replay still unqualified.

On Spark GB10 at `211c80a1f9`, all 39 selected CUDA checks passed
without skips. The released LightOnOCR HTTP fixture replayed two rows
and matched the serial text exactly. It reported 44 pinned readback
bytes, 297,216 attention scratch bytes, 16,384 attention output bytes,
16,384 recurrent output bytes, and 2,002,944 bytes in the shared layer
bank. Separate physical fixtures passed for both F32 and compact BF16
FFN arithmetic against independent references. Released grouped audio
matched exactly across repeats and recorded two replays with
38,017,792 planned and captured arena bytes. The test log hash is
`313a207f8120d6a30c4210c55ecd4d1b52bc74c5ed6ec31b9e52d9456dd58b66`.

The following same-binary LightOnOCR default/shared/shared/default
comparison at `211c80a1f9` again matched serial text in every arm. Rates
were 19.8708, 19.5106, 18.6225 and 8.3353 pages/s. Maximum timed replay
widths were 64, 3, 8 and 0 rows. Foreground steps retired learning
graphs at widths 61 and 56, and retired a 63-row graph in the capture
phase. Since only the first arm passed the exact 64-row gate, this
comparison leaves throughput parity open.

### Spark HTTP regression comparison at `c35ca1e482`

The native CUDA HTTP server on the GB10 compared the candidate against the
frozen `9e4af7f847` baseline. AA, ABBA and BB used three warmups per arm,
then 16 measured requests per side per workload. The receipt pinned both
binaries, fixture and request hashes. Another process held a 184 MiB GPU
context at startup, so these are shared-GPU timings. Exact outputs matched
on all nine workloads supported by both builds in all sampled arms.
DECIDE returned the expected unsupported response on the baseline and
passed all candidate arms. These six baseline responses were the only
failures reported by the harness.

| Workload | Baseline p50 / p95 (ms) | Candidate p50 / p95 (ms) |
| --- | ---: | ---: |
| Whisper Small | 383.71 / 385.55 | 383.22 / 383.99 |
| EmbeddingGemma 2 text | 8.73 / 9.23 | 8.85 / 9.76 |
| LightOnOCR 3 | 325.02 / 326.99 | 323.12 / 325.64 |
| GLiNER 2.5 | 13.03 / 13.97 | 10.57 / 11.76 |
| DECIDE | Unsupported | 40.10 / 41.54 |
| Qwen 3 | 85.46 / 86.75 | 85.77 / 87.21 |
| Gemma 4 E4B text | 221.34 / 223.16 | 221.16 / 224.87 |
| Gemma 4 E4B image | 279.51 / 299.54 | 277.94 / 279.14 |
| Gemma 4 E4B audio | 215.95 / 223.94 | 212.64 / 218.29 |
| Gemma 4 E4B video | 254.30 / 256.27 | 251.48 / 253.30 |

EmbeddingGemma 2 text p95 rose in the mixed comparison. The p95 controls
span 9.00–9.27 ms on baseline and 9.10–9.38 ms on candidate. An isolated
repeat is required to resolve the mixed-load tail. The test covered
EmbeddingGemma 2 text and Gemma 4 audio. Grouped EmbeddingGemma 2 audio
needs its own comparison, including the workspace changes after this
candidate.

### Spark grouped audio and decoder qualification at `109f9b5c9e`

The GB10 focused run passed 71 selected checks with zero skips. It covered
grouped audio attention against isolated clips, flat and mixed serving
admission, renewed input staging, and the released EmbeddingGemma 2
checkpoint. The original grouped Stage fixture captured and replayed
twice. Its planned and captured arenas were both 38,017,792 bytes and
included 132 operation scratch intervals. The composite still uses
observed tensor lifetimes. Grouped HTTP latency and throughput are a
separate comparison.

The same build passed Florence batched prefix storage and admission
retry, bounded decoder FFN and recurrent workspace fixtures, and merged
T5-small decoder capture and replay at prefixes 1, 8, 32, and 64.

### CPU HTTP regression comparison at `58b3917a89`

The local M4 Max native CPU server compared the candidate against
`9e4af7f847` using AA, ABBA and BB controls, with 16 measured requests per
side and exact outputs on ten supported workloads. The only output
failures were grouped EmbeddingGemma 2 audio, including the baseline-only
repeat. That group requires separate qualification. The ABBA median
latencies for Gemma 4 E4B were 7,944.50 to 3,052.69 ms (text),
5,497.47 to 3,603.59 ms (image), 1,272.09 to 952.75 ms (audio), and
5,118.14 to 2,995.43 ms (video). The six other passing workloads were
within 1% at p50 except DECIDE, which improved from 126.82 to 122.46 ms.

### Paired EmbeddingGemma 2 HTTP comparisons

Against the frozen `9e4af7f847` baseline, the listed comparisons matched
outputs exactly in AA, ABBA, and BB. CUDA measured 40 requests per side.
CPU and Metal measured 16 per side. The Spark run shared the GPU with a
184 MiB context. The CPU grouped-audio run pinned the DFT implementation
on both builds after default CPU audio had baseline repeatability drift.

| Candidate | Backend and workload | Baseline p50 / p95 (ms) | Candidate p50 / p95 (ms) |
| --- | --- | ---: | ---: |
| `109f9b5c9e` | CUDA text | 8.63 / 9.15 | 8.64 / 9.48 |
| `109f9b5c9e` | CUDA grouped audio, default settings | 50.12 / 50.65 | 47.81 / 48.28 |
| `58b3917a89` | Metal grouped audio | 39.66 / 43.08 | 36.31 / 41.53 |
| `58b3917a89` | CPU grouped audio, pinned DFT | 228.44 / 230.23 | 227.45 / 229.17 |

CUDA text's ABBA p95 difference was smaller than the spread between
the two baseline-only p95 controls. Default CUDA grouped audio's
candidate-only p50 range was 48.28–48.49 ms versus 50.10–50.44 ms in
the baseline controls.

With the CUDA audio graph option enabled on both builds, the same 40-request
paired comparison also matched exactly. Baseline p50/p95 were 50.44/51.17 ms
and candidate p50/p95 were 49.06/49.43 ms. Candidate-only p50 controls were
48.59–48.95 ms. The HTTP run confirms behavior with the option enabled.
Actual capture and replay counts come from the separate released-checkpoint
fixture. The default-mode and graph-enabled runs were separate comparisons,
so their latency difference does not isolate graph replay overhead.

The subsequent Spark paired run at `24d2051504` used the same frozen
baseline, request and 40 measured requests per side. Outputs matched
exactly across AA, ABBA and BB under both policies. One other GPU context
held 184 MiB throughout. Default grouped audio improved from 50.57/51.21
to 49.01/49.95 ms p50/p95. With capture enabled on both builds, it improved
from 50.34/51.25 to 48.51/49.20 ms. The separate released-model fixture at
`a7d8bcfa6a` passed 26 focused checks with zero skips and replayed twice.
Its 36,788,736-byte captured arena includes 132 operation scratch intervals.
The encoder still observes the composite tensor lifetimes.

At `10cbd19523`, the released grouped-audio model also matched exactly on
local M4 Max Metal and CPU across AA, ABBA and BB with 16 measured requests
per side. Metal p50/p95 went from 37.74/43.60 to 36.38/41.26 ms. Native CPU
with the DFT pinned went from 227.28/233.91 to 226.39/228.98 ms. All 26 Spark
checks passed again with zero skips and the same 36,788,736-byte capture.

On Spark GB10, `a1e8a50b22` passed all 30 focused checks with zero skips.
The released EmbeddingGemma 2 BF16 two-clip cohort admitted and bound the
complete declaration on its first invocation. Across seven executions it
created one graph, replayed four times, and returned exactly repeated
embeddings. The planned and captured arena both measured 36,788,736 bytes
with 132 operation scratch intervals. Two local CPU contract checks passed
for the full-range declaration and last-use compiler.

The paired Spark HTTP comparison used one `a1e8a50b22` server binary with
CUDA media batching and audio graphs enabled on both sides. Every embedding
matched exactly across the observed-only, ABBA, and declared-only controls.
Three- and four-clip requests used unequal lengths. Each group width had
32 measured requests per side and zero failures.

| Clips | Observed p50 / p95 (ms) | Declared p50 / p95 (ms) |
| --- | ---: | ---: |
| 2 | 26.91 / 29.66 | 27.26 / 27.95 |
| 3 | 32.25 / 34.89 | 32.53 / 33.35 |
| 4 | 36.08 / 38.11 | 36.50 / 37.38 |

The paired median differences were 0.28–0.42 ms. The observed-only median
spread was 0.75–1.33 ms. Every paired p95 improved. One unrelated GPU
context held 184 MiB before and after the comparison. A separate untimed
public serving run recorded 18 arena executions and nine graph replays
across six requests at each group width.

At `e10519eb17`, all 31 Spark focused checks passed with zero skips.
The released LightOnOCR-3-0.8B public reader returned the same outputs as
the serial reference for two pages. Its bounded CUDA decoder replayed
two rows with a 44-byte admitted pinned receipt, a 2,004,992-byte shared
layer workspace and 297,216 bytes of declared attention scratch. The
fixture verified terminal logits storage reuse and the sizes of the
attention normalization, mirror and residual regions. This is a
correctness and storage receipt, with latency still to qualify.

Spark repeated the released reader and grouped audio checks at `68933620f2`.
All 33 selected checks passed with zero skips. The fused attention input
fixture verified both head geometries using prebound query, key and gate
spans, exact agreement with ordinary fused outputs, and zero device
allocations in the assigned calls. The released reader again replayed two
rows with the 44-byte pinned receipt and 2,004,992-byte shared layer
workspace. The paired serving comparison runs separately.

The Spark two-page LightOnOCR HTTP comparison used `a1e8a50b22` as
the baseline and `68933620f2` as the candidate. All 144 measured requests
matched exactly across AA, ABBA and BB. Every phase logged two-row graph
replay on each request, including warmups. One other GPU context held
184 MiB before and after the run. Paired median/p95 changed from
472.01/481.77 ms to 466.74/497.06 ms. The two baseline-only arms reached
472.97 and 478.79 ms at p95, and the two candidate-only arms reached
495.87 and 498.25 ms. The median improved 1.1% and the p95 was 3.2% higher.
The corresponding CPU image preprocessing p95 moved from 27.11 to
20.69 ms. Subtracting each request’s measured preprocessing time still
gave 455.79 versus 479.98 ms at p95, so preprocessing did not explain
the increase. This remainder also includes admission, device execution
and publication. The tail requires a repeat on the current revision
before performance qualification can close.

The consolidated Spark decoder revision `fd867e8e5a` passed all 33 checks
with zero skips. It verified the remaining normalization and output
projection reuse, physical alternating FFN slots, and rejection of a
write over a live slot. The released two-page reader again reported
exact parity and two-row replay with 44 pinned readback bytes and a
2,004,992-byte shared workspace. The paired latency run uses that
tested revision.

The merged `a081307661` tree passed nine focused checks on the local
M4 Max with hardware access and zero skips. Eight exercised the Metal
provider, including live SDK backing after owner close, audio-bank
admission and rollback, fresh arena outputs with held earlier results,
disjoint clamp scratch under fallback and pressure, and external-frame
custody. The ninth verified nested decoder timing totals. The initial
sandboxed run skipped the eight Metal cases and supplied no hardware
evidence.

The larger Spark repeat compared the same baseline with `fd867e8e5a`
in both run orders. All 320 measured requests matched exactly, with no
failures. Every phase reached two-row CUDA replay on all measured requests
and warmups.

| Order | Baseline p50 / p95 (ms) | Candidate p50 / p95 (ms) |
| --- | ---: | ---: |
| ABBA | 465.29 / 474.14 | 465.17 / 494.34 |
| BAAB | 469.31 / 481.01 | 469.68 / 482.48 |
| Pooled | 467.67 / 478.52 | 467.12 / 491.54 |

The baseline-only p95 controls were 476.99 and 498.00 ms. The
candidate-only p95 controls were 477.22 and 478.43 ms. The paired p95
difference changed from 20.20 to 1.47 ms with run order. The 21.01 ms
baseline control spread prevents isolating a revision effect from this
comparison. Decoder phase attribution remains open.

The merged `965718e7f7` tree passed all 34 selected Spark checks with
zero skips and exercised the opt-in burst profiler on the released
two-page LightOnOCR reader. Warm/learn host submission took 2.29/2.17 ms,
and the recorded burst took 3.71 ms including 1.94 ms of graph
instantiation. The six replay submissions took 2.24–10.05 microseconds
on the host. Their existing readback path took 17.19–17.34 ms per burst,
including GPU completion. This single fixture verifies the phase timing
boundaries. It does not attribute the paired HTTP tail.

### Shared grouped CUDA audio block at `b4d02a9862`

Declared and observed BF16 CUDA audio plans execute the same encoder block
program with prepared relative keys. Cold declaration metadata grows with
the emitted events, and both modes preserve the eager route when the
graph is unavailable. The released EmbeddingGemma 2 checkpoint passed
all 45 focused Spark checks in declared mode and its grouped fixture
passed again in observed mode using the same executable. Both plans used
a 36,788,736-byte arena with 132 scratch intervals. Declared mode bound the
arena on the first invocation and replayed four times in seven calls.
Observed mode warmed and learned first, then replayed twice.

The production HTTP comparison used the same binary and fixtures for both
policies. It ran 32 measured requests per side and group width in AA, ABBA
and BB. All 576 requests succeeded. The output hashes matched across
policies and matched the earlier `a1e8a50b22` comparison. A separate
untimed witness recorded 18 arena executions and nine graph replays.

| Clips | Observed p50 / p95 (ms) | Declared p50 / p95 (ms) |
| --- | ---: | ---: |
| 2 | 27.45 / 30.09 | 27.03 / 27.90 |
| 3 | 32.82 / 35.20 | 32.15 / 32.76 |
| 4 | 36.57 / 39.93 | 35.70 / 36.30 |

Spark shared the GPU with another Inkling process during this comparison.
The four-clip observed-only p95 ranged from 39.66 to 88.87 ms. The paired
measurements showed no latency regression for the declared route. The
controls limit attribution of the difference to the workspace policy.
Graph selection stays opt-in. F32 and ungrouped audio retain their existing
execution and ownership paths.

At `54b7bbb92d`, the released BF16 grouped encoder uses the shared block
in eager execution as well. An eager block resolves the same relative-key
constant before the Q/K/V projections and releases its own handle.
Captured execution borrows the admitted constants and the declaration
does not charge them as scratch. On Spark, all nine focused CUDA checks
passed. Reusing the same test binary, the released model passed again
with observed allocation and with graphs disabled from initialization.
The same-session eager comparison was bit-for-bit equal to captured
execution and did not increment the arena or replay counters. Both
capture policies retained the 36,788,736-byte arena and 132 operation
scratch intervals.

The HTTP comparison against `4b17a05de6` ran with graphs disabled on
both binaries. All 576 measured requests succeeded and the output hashes
matched across AA, ABBA, and BB for distinct unequal-length clips. Spark
shared the GPU with the same 184 MiB CUDA context throughout.

| Clips | Previous p50 / p95 (ms) | Shared eager block p50 / p95 (ms) |
| --- | ---: | ---: |
| 2 | 31.86 / 32.81 | 32.13 / 33.04 |
| 3 | 34.87 / 35.78 | 34.75 / 35.59 |
| 4 | 39.44 / 40.26 | 39.41 / 39.66 |

The largest paired median increase was 0.27 ms at width two. At that
width, the candidate-only median control varied by 0.77 ms.

### CUDA grouped audio replay inputs

The EmbeddingGemma 2 source BF16 encoder already prepares the relative
key for each layer outside the audio workspace. Its grouped CUDA plan
now stages 15 inputs. The raw relative-position tensor is consumed
during key preparation, outside the workspace. At the released
checkpoint geometry this removes 53,248 bytes from the logical replay
inputs. Cold funding, sealed-plan lookup and dispatch use the same
input count. At that revision, full-F32 CUDA and Metal used all 17
inputs for their existing callbacks.

Spark GB10 passed all ten focused checks. The released checkpoint
also passed all nine combinations of two, three and four clips with
declared, observed and eager CUDA execution. The test used unequal
clip lengths and verified exact vector equality between replay and
eager CUDA after changing the samples. Both workspace policies bound
exactly the planned arena at each width, with 132 operation scratch
intervals.
The arena sizes were 36,672,000, 38,132,736 and 39,529,472 bytes,
respectively. Three local M4 Max audio and layout checks also passed.

A separate Spark probe ran the F32 fallback by making the optional
cuDNN provider unavailable. Eager CUDA passed at width four. The
observed graph opt-in produced zero arena executions and zero replays
at width two on both the previous and current binaries, and at width
four on the current binary. F32 capture remains unqualified for this
configuration. The common report now distinguishes declaration funding
denial, learning funding denial and fallback from a disabled plan.
Four focused Spark checks passed. The same executable's F32 probe
recorded one warm execution, one unsealed learning run and five disabled
plan fallbacks. It recorded zero funding denials and zero learning host
transfers. The BF16 arm recorded one graph and replayed four times.

Spark inspection identified two live allocations at F32 sealing,
the published tensor and its BF16 RMS mirror. The audio workspace now
retires owned mirrors on the callback result before sealing or
validating the F32 publication. With cuDNN unavailable and mirrors
enabled, the released F32 checkpoint captured and replayed at widths
two, three and four. The planned and captured arenas agreed at
3,672,832, 5,369,344 and 6,991,360 bytes. Replay with changed samples
matched eager vectors exactly at each width. Five focused checks also
passed, including the released BF16 checkpoint and borrowed input
rejection. F32 still learns its workspace schedule.

The production Spark server at `fca741e4b5` compared eager CUDA and
the F32 graph policy in one binary with cuDNN unavailable and RMS
mirrors enabled. All 576 measured HTTP requests matched canonical
outputs across AA, ABBA and BB, with 32 samples per side per width
and eight warmups per arm. The two policies each reported a stable,
distinct model identity. An unrelated CUDA context held 184 MiB
throughout.

| Clips | Eager p50 / p95 (ms) | Graph policy p50 / p95 (ms) |
| --- | ---: | ---: |
| 2 | 21.54 / 22.23 | 19.56 / 19.97 |
| 3 | 24.03 / 24.75 | 22.53 / 23.33 |
| 4 | 26.77 / 27.66 | 24.74 / 26.21 |

The paired median improvements ranged from 6.2% to 9.2%. The
largest same-policy median spread was 0.39 ms. The untimed replay
witness reported 15 arena executions and six graph replays in
each of its four processes. These results cover the opt-in
policy on the tested clip cohorts.

Observed and declared grouped CUDA execution now share the same
admission policy and bind the exact prepared encoder geometry.
A mismatch in the request shape or recipe uses the eager route
before entering the workspace. Four focused Spark checks and four
local checks passed. Released CUDA BF16 and F32 each captured and
replayed at widths two, three and four, with exact eager vector
parity after changing the samples.

The Spark serving comparison used the prior grouped-audio server
from `54b7bbb92d` and the compact-input server with declared graphs on
both. All 576 measured requests completed and matched output hashes
across AA, ABBA and BB. Both servers reported source BF16 audio in
every arm. An unrelated CUDA context held 184 MiB throughout.

| Clips | Prior p50 / p95 (ms) | Compact inputs p50 / p95 (ms) |
| --- | ---: | ---: |
| 2 | 26.78 / 28.59 | 26.88 / 27.93 |
| 3 | 32.01 / 33.20 | 32.22 / 33.02 |
| 4 | 36.11 / 36.92 | 35.91 / 37.06 |

The paired medians moved by at most 0.21 ms. Baseline-only median
controls differed by 0.19–0.71 ms, depending on width.

A same-binary ABBA comparison then toggled the CUDA audio graph policy.
All 96 measured requests across the three widths returned identical
embedding vectors. Each policy reported a distinct, stable model
identity. The first full-response comparison identified that metadata
difference on all three widths.

Full-F32 CUDA now prepares the per-layer relative keys before entering
the workspace, using the same cache custody as BF16. The F32 graph
stages 16 inputs and retains its tagged validity mask for packed
attention. The raw relative-position tensor is no longer staged,
saving 53,248 logical input bytes and one device-to-device copy per
replay at the released checkpoint geometry. F32 still learns the
lifetime schedule for its packed-projection route.

Spark GB10 passed all twelve released-model cases at widths two, three
and four for declared BF16, observed BF16, and F32 with RMS mirrors
enabled and disabled. All cases matched eager CUDA exactly with changed
samples and bound the planned arena size. With F32 mirrors enabled the
arena sizes were 3,619,584, 5,316,096 and 6,938,112 bytes, a reduction of
53,248 bytes at each width from the previous measurements. The broader
Spark audio suite passed 248 checks with 37 skips. Five focused local
checks passed without skips, including Metal segmented execution and
cancellation. This qualification measured workspace size and exact
outputs. The HTTP latency tables above cover the earlier revisions.

Both CUDA precisions now borrow the twelve immutable query scales from
the model cache. Replay stages three inputs for BF16 and four for F32.
A missing cached scale selects eager execution. The same released-model
Spark matrix passed all twelve cases with exact eager parity after
changing samples, and both precisions used 6,144 fewer arena bytes at
each width. The recipe, allocation cleanup and Metal segmented execution
checks passed locally.

The F32 and source BF16 routes now share the encoder block order and
stage retirement. F32 retains its existing packed projection and
precision-specific operations. The same twelve released-model cases
passed on Spark with exact eager parity and the same arena capacities as
the preceding check. Four local Native and Metal audio checks passed.

Cold F32 audio prepares eligible packed QKV weights before binding the
workspace plan's weight generation. Admission and dispatch share the
same packed-weight identity. A Spark device check verified stable packed
addresses, no projection launch during preparation, and exact projection
output. The twelve released-model audio cases also passed with the
packing policy enabled and matched eager CUDA exactly.

The released F32 route now declares the grouped workspace, including
clamp lifetimes and optional RMS mirrors. An ordinary submission warms
vendor staging before the plan binds its addresses. The width-two Spark
receipt recorded one warm submission, zero learned plans, one capture,
and three replays. Spark passed all 21 released-model cases across
declared BF16 and declared or observed F32 at widths two through four,
with exact eager parity after changing the samples. Declared F32 also
passed with the packed projection policy enabled. Planned and captured
arena sizes matched the previous observed capacities. Three local
audio and Metal checks passed.

The Spark production HTTP server at `ec457e03ca` compared observed and
declared F32 workspaces in the same binary. All 576 measured requests
succeeded and matched output hashes across AA, ABBA and BB. Each arm
had eight warmups and 16 measured requests per width. All 12 processes
reported full F32, with cuDNN unavailable and RMS mirrors enabled. An
unrelated CUDA context held 184 MiB throughout.

| Clips | Observed p50 / p95 (ms) | Declared p50 / p95 (ms) |
| --- | ---: | ---: |
| 2 | 20.11 / 20.76 | 19.80 / 20.33 |
| 3 | 22.39 / 23.58 | 22.43 / 23.33 |
| 4 | 24.83 / 25.75 | 24.96 / 25.88 |

All three median changes and the two- and four-clip p95 changes fell
within the respective same-policy spreads. The three-clip p95 improved
by 0.25 ms. The untimed declared-policy run
recorded 15 arena executions and six graph replays. The timed arms
measure warm whole-request latency. The physical fixture above
establishes that the declared route skips allocation learning.

Convolution execution and both CUDA declarations now share one stage
body. The GGUF adapter retains its converted normalization weight
mapping. The nine released Spark cases kept exact eager parity and the
same arena capacities. Five local checks passed, including the official
E4B QAT GGUF projector on Metal. The resident single- and two-clip
outputs matched exactly, and the fully device-executed result was
within 0.00563 of the host reference.

Feed-forward execution and both declarations also share one lifetime
schedule. The provider-specific up projection and fused normalization
and residual keep their existing implementations. All nine Spark
cases again matched eager CUDA with identical arena capacities. Four
local Native and Metal checks passed, including the official E4B
projector with the same 0.00563 maximum device-versus-host difference.

Attention also shares projection order, packed-QKV splitting, output
clamping, and intermediate retirement between declaration and execution.
All nine released Spark cases kept exact eager parity and unchanged
arena capacities. Four local checks passed, including the dedicated
Metal packed attention clamp and mask check and the official E4B QAT
GGUF projector.

### Isolated Metal E4B HTTP comparison at `58b3917a89`

The local M4 Max used the same pinned binaries as the mixed serving
comparison and loaded only the official E4B QAT GGUF. All four modalities
matched outputs exactly in AA, ABBA, and BB, with 16 samples per side.
The isolated run had zero capacity errors. The mixed run had returned
retryable capacity errors in baseline controls after loading other models.

| Modality | Baseline p50 / p95 (ms) | Candidate p50 / p95 (ms) |
| --- | ---: | ---: |
| Text | 452.49 / 470.01 | 453.21 / 453.89 |
| Image | 1,088.10 / 1,089.87 | 738.62 / 740.04 |
| Audio | 291.08 / 292.63 | 290.35 / 291.27 |
| Video | 1,042.34 / 1,043.71 | 706.81 / 708.62 |

At `94962f73b5`, five focused M4 Max fixtures passed with zero skips.
Native and Metal matched the Florence full-prefix oracle with batched
strides, retained results, and cancellation. Metal segmented audio used
the production mask bank and matched isolated clips. The three-clip,
1,000-frame admission fixture measured 108,101,632 incremental device
bytes within its 134,217,728-byte ceiling. The frontend submission
fixture preserved the caller's frame ownership.

### Spark qualification of declared decoder Q/K/V storage

Spark passed all 34 focused checks at `4a5809a18b` with zero skips. The
physical fixture verified assigned Q/K/V destinations and the standalone
query/gate split. The released LightOnOCR-3-0.8B HTTP test matched serial
output for both pages and captured one two-row graph followed by six
replays. Readback used the admitted 44-byte pinned buffer, and the shared
layer workspace remained 2,004,992 bytes. The replay readback, including
GPU completion, took 17.15–17.35 ms. This fixture measured correctness
and physical ownership. It did not compare request latency distributions.

A separate four-arm same-binary control at `4a5809a18b` matched all
80 measured HTTP outputs, with six warmups per arm. Each request
completed one warm burst, one learning burst, one recorded burst and
six replays. End-to-end median/p95 was 470.43/478.83 ms. The two pooled
control sides measured 470.71/479.24 and 468.36/475.74 ms.

| Per-request phase | Median / p95 (ms) |
| --- | ---: |
| CPU preprocessing | 19.96 / 26.10 |
| Decoder host submission | 6.41 / 6.73 |
| Graph instantiation, included in submission | 0.60 / 0.72 |
| Decoder readback, including GPU completion | 156.52 / 157.85 |
| HTTP time outside the measured phases | 287.48 / 293.93 |

Readback stayed within 1.33 ms from median to p95. The remaining HTTP
interval includes vision, prefill, singleton decode, and request
overhead. The control does not identify their individual contributions
or assign the earlier paired p95 difference to a decoder revision.

At `3580d58685`, two-page released LightOnOCR HTTP again matched the
serial output and replayed on Spark. The 2,004,992-byte layer bank
held the 65,792-byte fused recurrent GEMM result, and the recorded
two-token burst applied 12 attention gates in place. The observed
workspace had zero allocations, events and bytes. The focused cohort
passed 35 of 36 checks, with no skips. The separate assigned-projection
fixture restored the generic test profile before invoking the recurrent
projection helper and failed its eligibility check.

Spark passed all 37 focused checks at `8d4b13c954` with zero skips,
including the repaired assigned-recurrent fixture. With the declared
warmup enabled, the same released HTTP case matched both serial page
outputs. It completed one warm burst, one recorded burst and seven
replays, with no separate learning burst. The serving receipt verified
the declared zero-byte plan and the same 2,004,992-byte layer workspace.
The new epoch logs measured the two scheduled prefill intervals at
41.14 and 40.95 ms and emitted both prepared vision intervals. These
are host durations and can include waits. The paired latency gate
remains independent of this correctness fixture.

The Spark comparison paired `4a5809a18b` against `8d4b13c954`
with 40 measured requests per side in AA, ABBA and BB. All 240
measured outputs matched exactly. Every paired candidate request
replaced the learning burst with a seventh replay.

| Control or comparison | First side median / p95 (ms) | Second side median / p95 (ms) |
| --- | ---: | ---: |
| AA | 466.36 / 473.84 | 469.83 / 498.12 |
| ABBA | 469.55 / 482.72 | 468.68 / 498.23 |
| BB | 465.68 / 475.88 | 464.96 / 475.80 |

Paired decoder host submission fell from 6.47/6.61 to 4.15/4.32 ms.
The 15.51 ms paired HTTP p95 increase was smaller than the 24.28 ms
AA spread. The comparison therefore leaves the HTTP tail gate open.
Candidate-only stage logging attributed 83.39/116.87 ms to scheduled
prefill and 46.46/92.65 ms to the sum of prepared vision spans in
ABBA. The vision spans can overlap; they cannot be added to a request's
critical path or compared against unavailable baseline phase timings.

The uninstrumented repeat used the same binaries, requests and
fixtures with 64 measured requests per side. All 384 outputs had
the same hash and no request failed.

| Control or comparison | First side median / p95 (ms) | Second side median / p95 (ms) |
| --- | ---: | ---: |
| AA | 469.17 / 480.15 | 469.33 / 481.81 |
| ABBA | 468.07 / 477.63 | 464.26 / 474.90 |
| BB | 463.65 / 484.28 | 465.47 / 478.98 |

The paired median and p95 improved by 3.81 and 2.73 ms. Candidate-only
p95 differed by 5.30 ms between controls. One unrelated GPU context
held 184 MiB before and after the run. The uninstrumented repeat
shows no HTTP tail increase on this workload. The controls limit
attribution of the small gain to the declaration change alone.

A same-binary Spark experiment at `8d4b13c954` raised the two-page
reader's configured vision and packed prefill limits from one to two.
All 240 outputs matched exactly. The two paired candidate arms each
ran 26 requests including warmup and executed only eight and nine
two-item vision groups. Neither arm dispatched a two-item prefill.
Paired HTTP median/p95 moved from 462.83/471.72 to 465.06/477.76 ms.
Candidate-only p95 varied by 8.08 ms. The experiment did not
demonstrate a prefill batching improvement, and serving keeps the
existing defaults for this workload.

The same binary passed exact two-page output and observed graph replay
with declared warmup disabled. With the opt-in enabled and recurrent
fusion disabled, serial output parity passed and the graph correctly
used its observed workspace. The old fixture expected a declared plan
solely from the opt-in and failed that assertion. The fixture now
expects observed learning when the fusion prerequisite is turned off.

### Metal validation of the grouped audio follow-up

The M4 Max production HTTP server built from `78a42df545` served the
released EmbeddingGemma 2 checkpoint with Metal required. Eight requests
at each width of two, three, and four unequal-length clips used the
device batch route, including funded audio arena reuse and replay. The
largest absolute difference against independent clip requests was below
`7.4e-7`, within the existing `1e-5` same-backend parity gate. A second
clip set also exercised the length-bucket split into singleton work.

The 12 focused checks passed without skips. They covered disjoint clamp
scratch after fused projection declined, audio admission and cancellation,
Florence cache reuse and token selection, and resident merged ONNX cache
handoff. The Debug executor microbatch target passed 84 of 86 checks on
the same Mac, with two skips, after updating its compiler memory bound.

### Native and Metal ownership checks at `c5eee3e0cd`

The focused M4 Max run passed 11 tests with zero skips. It covered
assigned Metal QKV and attention workspace, audio projection clamp
storage and segmented audio, the GLiNER workspace fence, resident
Whisper publication, and the synthetic Inkling decoder visit schedule.
The installed DECIDE 1B safetensors model returned the expected
classification through the HTTP handler with Metal required.

The same executable passed three Native checks with zero skips using
the shared installed models and no rebuild. On both providers, the
released T5-small merged ONNX decoder retained all 12 self-cache and
12 cross-cache slots independently at prefixes 1, 8, 32 and 64. The
released microbatch fixture fused suffixes after encoder retirement.
Native also passed the DECIDE HTTP classification fixture.

The same executable also passed the released prefill sweep at all 16
combinations of batch widths 1, 2, 4 and 8 and prefix lengths 1, 8, 32
and 64 on each provider. Each final vocabulary row matched its
provider's batch-one reference within `1e-3`. Median of the final three
calls, including the final-row readback, was 1.87 ms on Native and
9.95 ms on Metal at batch one and one token. At batch eight and
64 tokens, the corresponding medians were 166.42 and 16.06 ms.
These are within-revision shape measurements.

### Spark CUDA ownership checks at `a1a9b7b886`

The broader storage-based warmup revision passed all 40 focused
checks with zero skips. Released LightOnOCR-3-0.8B served both pages
with exact serial parity and replayed using its declared zero-byte
plan. The installed DECIDE 1B safetensors model passed the HTTP
classification fixture with CUDA required. Released T5-small passed
the ONNX Runtime reference, kept all 24 cache slots independently
owned at prefixes 1, 8, 32 and 64, and fused suffixes after encoder
retirement. CUDA captured and replayed at each of those prefixes.

The same Spark revision completed 256 LightOnOCR-3-4B pages across
four concurrent 64-page requests with a 128-row registration limit.
Every output matched the serial reference. The measured round took
41.30 seconds at 6.20 pages/second, with 16-row head packets and
separate graph replays at 60 and 98 rows. The benchmark recorded
replay width but had disabled the verbose reader profile and did
not identify the workspace origin. The first-replay receipt now
includes the workspace origin, event count, and bytes under the
existing benchmark switch.

At `78a166f417`, all 41 focused Spark checks and a separate unfused
HTTP fallback check passed. The unprofiled and profiled 4B repeats
each completed 256 pages with exact serial parity, at 6.16 and 6.25
pages/second. The profiled repeat did not exhaust retirement records.
Both repeats missed the timed replay requirement. The plain trace
recorded retirement during foreground work or page cleanup before
the next captured burst. The profiled trace learned 98 tensors at
both 56 and 60 rows, with a 10,240-byte peak. Of those allocations,
66 were 10,240 bytes and 32 were 1,024 bytes. These sizes match the
decoder's hidden-width and head-width adjusted normalization weights
with the production cache disabled. This is a targeted remaining
workspace candidate. Wide capture and replay remain unqualified.

At `e32afca66d`, all 45 focused Spark checks passed with zero skips.
The cache-disabled two-page fixture matched serial output and replayed
with a declared zero-byte plan. The separate unfused fixture matched
serial output with observed replay and zero learned bytes. On 4B,
two 98-row observed plans recorded zero allocations, events and bytes.
The profiled run completed all 256 pages with serial parity and replayed
declared zero-byte plans at 60 and 18 rows. The unprofiled run replayed
an observed zero-byte plan at 98 rows and a declared plan at 61 rows,
then returned retryable resource unavailability before finishing all
pages. The norm-weight migration removes the observed 10,240-byte
peak. Sustained wide declared replay and progress under retirement
pressure remain open.

At `a8180efde0`, all 45 focused Spark checks passed again, as did
the separate cache-disabled and unfused HTTP fixtures. Both wide
variants completed all 256 pages with exact serial parity and zero
retirement-capacity retries. The unprofiled run passed the timed
wide replay gate at 6.32 pages/second. It replayed an observed
zero-byte plan at 98 rows and declared zero-byte plans at 60 and
2 rows. The profiled variant reached 6.27 pages/second and replayed
a declared zero-byte plan at 3 rows, missing its wide replay
requirement. The enlarged retirement pool preserved progress in
this pair. Sustained wide replay and declared replay above 64 rows
remain open.

At `4985997ee6`, all 46 focused Spark checks passed without skips, as
did separate runs of the cache-disabled and unfused HTTP fixtures. The
warmup now verifies packet dispatch and in-place attention gating
independently. Attention may dispatch multiple packets per layer and
token, while gating runs once on the assembled output.

The unprofiled and profiled workloads each completed 256 released
LightOnOCR-3-4B pages with exact serial parity and zero retirement-capacity
retries. Both passed the timed declared replay gate at 65 rows or wider.
The unprofiled run replayed two declared 98-row graphs at 6.26 pages/s
overall. The profiled run replayed one at 6.36 pages/s overall. All three
98-row receipts reported zero learned events and bytes. This qualifies
declared wide replay in both configurations on Spark. The measurements
do not establish a throughput gain against a paired frozen baseline.

The paired Spark repeat froze the previously qualified `a8180efde0`
reader as A and `4985997ee6` as B, verified both binary digests, and
used the same 256-page workload in every arm. All 2,048 pages matched
the serial reference, with zero retirement-capacity retries. All four
candidate arms replayed a declared plan above 64 rows, at widths of
66 or 98. All four baseline arms replayed above 64 rows with observed
plans, at widths of 97 or 98. One unrelated GPU context held 184 MiB
throughout.

| Sequence | Pages/s in run order |
| --- | ---: |
| AA | 6.02, 6.30 |
| ABBA | 6.19, 6.32, 6.29, 6.29 |
| BB | 6.25, 6.26 |

Pooled paired throughput was 6.24 pages/s for A and 6.31 for B, a
1.1% increase within the baseline-only control spread. The comparison
establishes repeatable declared replay and no measured regression on
this workload. It does not establish a throughput gain outside the
controls or a comparison against merged main.

At `c519052760`, positioned prefill used one executor-owned chunk
limit and checked every packed prefix against it before reserving or
mutating state. All 49 Spark focused checks and the separate unfused
and cache-disabled HTTP checks passed without skips. All five M4 Max
Metal checks passed without skips. The released 0.8B Metal HTTP case
matched both serial pages, and the Metal recurrent check matched Native
continuation and reset without readbacks.

The two Spark 4B runs explicitly selected a 256-row chunk limit. Each
completed 256 pages with exact serial parity, 512 packed prefill chunks,
256 starts, 256 finishes, and zero retirement-capacity retries. The
unprofiled run reached 6.28 pages/s and replayed declared 107-row graphs
twice with zero learned events and bytes. The profiled run reached
6.33 pages/s and passed chunk coverage. Its largest declared replay was
42 rows, below the 65-row replay gate. The 107-row profiled cohort hit
scratch and park admission pressure before its captured plan retired
during page cleanup.

At `3584e01d9f`, mixed prefill charges the shared decode peers once
per cohort and retains both queued working sets. All 52 focused Spark
checks passed without skips. In the first profiled and unprofiled
256-page runs, both matched serial output at 6.28 pages/s, with 512
packed prefill chunks and zero retirement-capacity retries. Scratch
denials delayed the largest graphs and both runs replayed at only 29 rows.

The profiled repeat used `c519052760` as A and `3584e01d9f` as B, under
the same 24 GiB scratch budget and 256-row prefill limit. All eight arms
completed 256 pages and 512 packed chunks with exact serial parity and
zero retirement-capacity retries. Reserved decoder workspace fell from
1,981,939,712 to 1,405,353,984 bytes in every candidate arm, a reduction
of 550 MiB (29.1%). These numbers are the shared workspace lease sizes.

| Sequence | Pages/s in run order |
| --- | ---: |
| AA | 6.28, 6.24 |
| ABBA | 6.34, 6.31, 6.37, 6.30 |
| BB | 6.34, 6.33 |

Pooled paired throughput was 6.32 versus 6.34 pages/s. All four baseline
arms recorded declared replay at 107 rows. Two candidate arms reached
113 rows and two reached only 30 or 32 rows. The lower reservation
preserved throughput in this comparison. All eight arms reached the
128-page registration limit. In one candidate miss, a 113-row graph
hit park and scratch admission denials, then retired before a replay
during page cleanup. In the other miss, a 111-row graph recorded
successfully and foreground vision retired it before replay. That arm
had no graph scratch-funding denials. Consistent wide replay under
chunked prefill therefore also depends on graph lifetime across foreground
work and page transitions.

Dropping independent projected prompt rows no longer clears the CUDA
decode graph at `3d0ba0620a`. Actual recurrent and KV release still
invalidates dependent graphs. All 52 focused Spark checks passed.
The two 256-page runs matched serial output exactly, each with 512
packed chunks and zero retirement-capacity retries. The unprofiled
run reached 6.38 pages/s and replayed at 30 rows. The profiled run
reached 6.27 pages/s without replay. Each run recorded a 113-row graph
that retired when dependent page state was cleaned up, before the
first completed replay. The profiled run also retired a recorded
29-row graph at the same boundary. The maintenance change removes an
unrelated invalidation, while the wide replay gate remains open under
chunked prefill.

At `f2f16df5d5`, the graph planner checks whether the shortest
remaining token budget permits a completed replay after setup. A
ready graph can still run its final two-token burst. All 53 focused
Spark checks passed without skips. Both 256-page chunked runs passed
the wide declared replay gate at 113 rows and matched serial output.
The unprofiled and profiled rates were 6.29 and 6.26 pages/s,
respectively. Every recording in these runs had zero model EOS rows
and a minimum remaining budget of 109 to 118 tokens. The horizon
guard did not account for the successful 113-row replays.

The profiled paired repeat used `3584e01d9f` as A and `f2f16df5d5` as B.
All 2,048 pages matched serial output and every arm completed 512
packed chunks without retirement-capacity retries. Paired throughput
was 6.38 pages/s for A and 6.28 for B. The candidate ran about 1.6%
slower, beyond the spread between the same-binary controls in this
comparison. Baseline replay reached 113 rows in two of four arms.
Candidate replay reached 113 rows in three of four arms. The other
candidate arm replayed at only two rows.

No candidate arm declined a graph for insufficient token budget.
One recorded 30-row graph emitted EOS in 14 rows and retired during
page-state cleanup before replay. Its shortest remaining budget was
108 tokens. The 113-row recordings emitted no EOS. These results
leave both the throughput and consistent wide-replay gates open.

The reversed-order unprofiled repeat used the same two frozen binaries
and 24 GiB scratch limit. All eight arms again completed 256 pages with
exact serial parity, 512 packed chunks and zero retirement-capacity
retries. Pooled paired throughput was 6.37 pages/s for A and 6.20 for B,
a 2.6% drop. The baseline controls ranged from 6.31 to 6.43 pages/s and
the candidate controls from 6.33 to 6.40. Two baseline arms replayed at
113 rows. One candidate arm reached 113 rows and the other three reached
29 or 30 rows.

The profiled run recorded 75 mixed prefill/decode steps in the paired
baseline arms and 85 in the candidate arms. Their summed host forward
and drain spans were 44.80 and 46.62 seconds, respectively. These spans
include waits. The comparison changes both independent prompt cleanup
and the replay-horizon check.

The isolated prompt-cleanup comparison used the same baseline
`3584e01d9f` and the intermediate `3d0ba0620a` runtime. All eight
unprofiled arms completed 256 pages and 512 packed chunks with exact
serial parity and zero retirement-capacity retries. Paired throughput
was 6.31 versus 6.29 pages/s, a 0.4% drop. Both paired sides replayed
above 64 rows in both arms. In all four arms per side, each runtime
missed wide replay once. This comparison did not reproduce the
combined changes' 2.6% slowdown. Direct attribution remains open.

The next unprofiled comparison held prompt cleanup fixed, using
`3d0ba0620a` as A and `f2f16df5d5` as B. It isolated the combined
replay-horizon and recording telemetry changes using the same 24 GiB
scratch limit. All eight arms completed 256 pages with exact serial
parity and zero retirement-capacity retries. Pooled paired throughput
was 6.24 versus 6.34 pages/s. The control arms measured 6.26–6.27
pages/s for A and 6.28–6.29 for B. All four A arms replayed at 113
rows. Three B arms reached 113 rows and one reached only 30 rows.
The earlier throughput drop did not reproduce in this comparison.
In the 30-row candidate arm, dependent page cleanup retired the
113-row owner in capture phase after its first two tokens, before any
graph recording. The later 30-row recording reported zero EOS rows
and replayed. Reliable wide replay through page retirement remains
open.

At `0cd7a9e823`, all 55 focused Spark checks passed without skips.
The physical graph fixture preserved the replay after an unrelated
page moved, retired it for the referenced page, then verified that
repeated cleanup left the retired snapshot unchanged. Released Whisper
Small cancelled during cross-cache construction, retained the prepared
weights, rebuilt the cache, and produced the same English transcript
on all five calls.

Both 256-page 4B runs matched serial output with 512 packed prefill
chunks each and zero retirement-capacity retries. The unprofiled run
replayed declared graphs at 113 rows twice and reached 6.20 pages/s.
The profiled run reached 6.33 pages/s without replay. Four rows emitted
EOS in its recorded 31-row burst, and page cleanup retired the graph
before the first completed replay. The cleanup change passed the
ownership fixture, while wide replay under profiled chunking remains
unqualified.

The graph owner now applies the same dependency check to managed
cleanup and the remaining raw release callbacks. Spark passed all 13
focused checks without skips. The physical fixture kept a parked and
restored graph replayable while unrelated sequence and recurrent
addresses were released. Releasing a referenced sequence retired it.
Released LightOnOCR-3-0.8B replayed a declared two-row graph with zero
workspace events. The change was qualified for custody and released
output behavior. Wide throughput and dependent page churn remain open.

The opt-in CUDA recurrent page table places each layer's history and
state addresses in the graph metadata allocation before recording.
Both fused decode steps use the same table and choose opposite history
orders. The released 0.8B reader confirmed the exact table byte count
and replayed a declared two-row graph with zero workspace events.
All three focused Spark checks passed. Pinned SM121 assembly used 162
registers, 2,120 bytes of shared memory and zero spill bytes for the
previous kernel, the regenerated inline variant and the device-table
variant. The graph still checks the full cohort key and retires on a
referenced page release. Attention still captures its block table by
value.

The same-binary Spark 4B ABBA comparison at `8b7c115ca8` completed
1,024 pages with exact serial output and zero retirement-capacity
retries. Pooled throughput was 6.25 pages/s with the table off and
6.29 pages/s with it on. The opt-in route recorded and launched a
113-row graph with 96 recurrent packet dispatches. One row emitted
EOS, and dependent page cleanup retired that graph before its first
replay. Candidate replay reached 30 and 19 rows. Baseline replay
reached 113 and 30 rows. Wide replay remains unqualified.

The opt-in attention table holds each packet's base lengths and block
IDs in admitted CUDA graph metadata. Warmup and recording refresh the
table before dispatch, and replay reads it using the graph progress
counter. The inline route shares the same numerical kernels. With both
device tables enabled, all four focused Spark checks passed. The
released reader verified the 17,408-byte attention table and replayed a
declared two-row graph. Pinned SM121 assembly kept zero spills and the
same shared-memory usage in every attention kernel. Registers grew
from 40 to 48 for ungrouped 32-token attention and from 18 to 22 for
suffix writes. The graph still attests a single exact cohort.

The Spark same-binary 4B ABBA comparison at `8307517db4` kept
recurrent device tables enabled in every arm and toggled attention.
All four 256-page arms matched serial output, completed without
retirement-capacity retries and used 256-row prefill chunks. Paired
throughput was 6.30 pages/s with attention tables off and 6.32
pages/s with them on. Both opt-in arms replayed at 113 rows with
a declared zero-event workspace. Inline attention reached 113 rows
in one arm and 30 in the other. This comparison exercises wide replay
inside an unchanged cohort. Replay after rebinding remains open.

The opt-in guarded rebind can suspend a recorded graph when a
referenced non-leader page departs. It requires the next cohort to
retain the exact width, packet leaders, immutable weight pointers,
global KV roots and physical workspace geometry. The new tables and
positions must be staged before replay can resume. A packet leader
or incompatible binding still retires the graph. Tests check the
typed recurrent key and these rejection gates.

With both device tables enabled, the Spark 4B ABBA comparison
completed 1,024 pages with exact serial output. Paired throughput
was 6.27 pages/s with rebinding off and 6.31 with it on. All four
arms replayed at 113 rows. No arm exercised a completed rebind,
so the timing comparison does not qualify changing-cohort replay.
All four focused CUDA checks passed.

A deterministic follow-up on Spark captured a graph that reads the
recurrent and attention tables and positions. After the follower was
released, a malformed replacement left replay suspended. A valid
replacement kept the same graph executable and device-table addresses,
and replay read the new recurrent pointer, block ID, token count and
positions. All four CUDA checks passed, including the released 0.8B
model. The fixture qualifies device binding and failure handling.
Changing-cohort model inference and throughput remain unqualified.

The benchmark now requires a completed rebound replay independently of
ordinary replay. The runtime records the event only after validating the
replay readback. Spark completed the three focused CUDA checks, and the
12 benchmark parser tests passed locally. The first varied-page runs
hit the serial reference's 128-token limit. At 384 tokens, the 8- and
16-row LightOnOCR-3-0.8B runs each completed 64 pages with exact serial
output. Both missed the rebound gate despite ordinary replays at their
target widths. Their logs showed foreground vision, mixed prefill and
changed bindings repeatedly retiring the active owner.

The foreground handoff now preserves a suspended graph when both
page tables are staged, the declared arena is empty and the graph
borrows no vendor workspace. Admission reserves a bounded host key
so the replacement can change its number of attention blocks while
retaining the same captured KV roots. Four focused Spark checks
passed with zero skips. The physical fixture kept the same executable
through foreground vision and mixed prefill, rejected a malformed
replacement, then replayed with a different attention block count.

The released 0.8B runs at target widths 8 and 16 each completed 64
pages with exact serial output. Both recorded zero rebound replays
and missed the strict gate. Changed bindings remained the main
observed retirement reason. These runs establish output parity for
the exercised workloads. The throughput effect of actual model
rebinding remains unqualified.

With the same opt-in, foreground work can now suspend an eligible
recorded graph before a follower departs. A completed replay counts
toward the changing-cohort gate only if its sequence bindings
changed. All four focused Spark checks passed with zero skips.
The released 8- and 16-row runs again each completed 64 pages with
exact serial parity and zero changed-cohort replays. The logged
replay resets changed batch width, which still requires a different
executable.

The M4 Max focused cohort at `061f213135` passed all seven checks
with zero skips. It exercised the shared installed Whisper Small
checkpoint with the Metal backend required, verified assigned packed
prefill, and checked prepared initial rows and decode against ordinary
execution. Other checks verified the resident publication retirement
guard, the foreign Metal encoder handoff without host transport, and
the mixed reader workspace bounds. This cohort qualifies the listed
paths for correctness and ownership.

### Current HTTP comparison on M4 Max at `e540d5ff64`

The production Metal server was compared with the frozen issue baseline
`9e4af7f847`. The restored fixture archive and baseline binary matched
the earlier SHA-256 receipts. Each phase measured 16 requests per side
after three warmups per arm. The eight workloads below matched output
hashes across all AA, ABBA and BB controls.

| Workload | Baseline p50 / p95 (ms) | Candidate p50 / p95 (ms) |
| --- | ---: | ---: |
| Whisper Small | 492.37 / 494.56 | 373.47 / 377.57 |
| EmbeddingGemma 2 text | 10.99 / 11.23 | 11.15 / 11.39 |
| EmbeddingGemma 2 grouped audio | 39.77 / 43.26 | 36.67 / 41.38 |
| LightOnOCR-3-0.8B | 353.50 / 358.92 | 353.60 / 355.93 |
| GLiNER 2.5 | 9.79 / 10.08 | 9.73 / 10.33 |
| DECIDE | 30.37 / 30.91 | 30.76 / 31.39 |
| Qwen3 | 864.00 / 872.56 | 852.99 / 865.12 |
| Gemma 4 E4B video | 1,049.55 / 1,051.21 | 709.04 / 711.68 |

The frozen baseline returned retryable capacity errors for Gemma 4 E4B
text, image and audio in all six baseline arms of the mixed workload.
The candidate completed those cases. The mixed run provides no paired
latency for those three modalities.

The isolated Metal E4B comparison used the same two binaries, checkpoint,
request bytes, scratch limit and sample schedule. The server held only
E4B during these runs. All four modalities matched across the three
controls and all requests completed.

| Workload | Baseline p50 / p95 (ms) | Candidate p50 / p95 (ms) |
| --- | ---: | ---: |
| Gemma 4 E4B text | 452.87 / 454.63 | 453.35 / 454.52 |
| Gemma 4 E4B image | 1,087.63 / 1,088.65 | 738.61 / 740.50 |
| Gemma 4 E4B audio | 290.58 / 292.68 | 290.32 / 291.71 |
| Gemma 4 E4B video | 1,042.02 / 1,062.67 | 706.72 / 707.68 |

Native CPU used the same `e540d5ff64` server and baseline, with the DFT
audio frontend pinned on both sides for grouped EmbeddingGemma 2 audio.
All eleven workloads had 16 measured requests per side per phase and
matched across all three controls. No request failed.

| Workload | Baseline p50 / p95 (ms) | Candidate p50 / p95 (ms) |
| --- | ---: | ---: |
| Whisper Small | 674.70 / 676.87 | 674.24 / 678.57 |
| EmbeddingGemma 2 text | 17.63 / 17.90 | 17.64 / 17.99 |
| EmbeddingGemma 2 grouped audio | 242.51 / 265.02 | 241.22 / 247.97 |
| LightOnOCR-3-0.8B | 6,849.41 / 6,874.63 | 6,830.11 / 6,858.09 |
| GLiNER 2.5 | 15.49 / 15.77 | 15.59 / 16.07 |
| DECIDE | 126.76 / 128.54 | 125.06 / 127.84 |
| Qwen3 | 1,461.09 / 1,467.60 | 1,461.99 / 1,467.42 |
| Gemma 4 E4B text | 7,916.96 / 7,946.63 | 3,065.42 / 3,099.42 |
| Gemma 4 E4B image | 5,489.50 / 5,637.09 | 3,695.49 / 3,714.06 |
| Gemma 4 E4B audio | 1,275.33 / 1,283.04 | 956.91 / 965.35 |
| Gemma 4 E4B video | 5,103.07 / 5,124.95 | 3,088.03 / 3,105.37 |

The grouped-audio candidate-only p95 controls spread from 242.89 to
510.30 ms. The paired tail improvement is weak evidence under that
variation. Native Gemma 4 has complete controls in the mixed run,
so the subsequent isolated comparison targets the missing Metal cases.

### Current tier-one CUDA HTTP comparison on Spark at `4b17a05de6`

The production CUDA server ran against frozen issue baseline `9e4af7f847`
with 16 measured requests per side in AA, ABBA and BB. All ten shared
workloads matched across all controls, with no failures. An unrelated
GPU context held 184 MiB before and after the run.

| Workload | Baseline p50 / p95 (ms) | Candidate p50 / p95 (ms) |
| --- | ---: | ---: |
| Whisper Small | 383.75 / 385.09 | 384.56 / 385.24 |
| EmbeddingGemma 2 text | 8.78 / 9.39 | 8.74 / 9.47 |
| EmbeddingGemma 2 grouped audio | 51.05 / 52.40 | 48.51 / 49.45 |
| LightOnOCR-3-0.8B | 321.26 / 323.54 | 319.35 / 321.42 |
| GLiNER 2.5 | 12.99 / 14.22 | 10.45 / 11.24 |
| Qwen3 | 86.40 / 87.75 | 85.92 / 87.95 |
| Gemma 4 E4B text | 223.06 / 224.95 | 222.01 / 223.95 |
| Gemma 4 E4B image | 279.78 / 280.90 | 279.77 / 281.60 |
| Gemma 4 E4B audio | 216.55 / 219.93 | 215.23 / 220.69 |
| Gemma 4 E4B video | 255.27 / 257.92 | 252.37 / 255.76 |

The separate candidate-only DECIDE CUDA controls also matched outputs
with no failures. Their p50/p95 were 40.03/41.54 and 40.30/40.78 ms.
The frozen baseline lacks that route. The LightOnOCR HTTP case uses
the 0.8B model and a single page. The chunked 4B replay and throughput
gates remain separate.

### Released Inkling Metal checkpoint at `7f0ff56ff8`

Five focused checks passed on M4 Max with zero skips. The released
Inkling-2-Mini decoder matched the known greedy sequence for four
tokens. At 16 prefill rows, grouped execution matched serial logits
exactly and took 310.25 ms compared with 855.51 ms. The separate
273-row fixture matched the next token and took 3,398.91 ms with
grouped execution compared with 5,087.47 ms. These are single-fixture
timings. The 57-by-62 image produced four projected rows, and the
33-token image-chat prompt returned the expected answer, “Red.”
The released grouped vision projections matched the separate
projections. The same run verified Whisper’s resident publication
guard and both assigned Metal audio paths. Full-context runtime and
external-engine comparisons were outside this cohort.

### Tier-one Metal HTTP comparison at `dc5b5f8072`

The optimized Metal server ran against the frozen issue baseline
`9e4af7f847` with 16 measured requests per side per workload in AA, ABBA,
and BB. All nine shared workloads matched across the three comparisons
with no request failures. These are loopback HTTP timings for the fixed
fixtures, including the official Google Gemma 4 E4B QAT checkpoint.

| Workload | Baseline p50 / p95 (ms) | Candidate p50 / p95 (ms) |
| --- | ---: | ---: |
| Whisper Small | 488.61 / 493.78 | 373.52 / 377.22 |
| EmbeddingGemma 2 text | 10.90 / 11.46 | 10.89 / 11.09 |
| LightOnOCR-3-0.8B | 356.02 / 365.89 | 354.23 / 363.83 |
| GLiNER 2.5 | 9.78 / 10.37 | 9.79 / 9.96 |
| Qwen3 | 804.06 / 873.47 | 832.10 / 871.34 |
| Gemma 4 E4B text | 451.84 / 463.71 | 450.53 / 458.56 |
| Gemma 4 E4B image | 1093.57 / 1113.05 | 739.30 / 765.09 |
| Gemma 4 E4B audio | 285.70 / 292.83 | 286.03 / 291.17 |
| Gemma 4 E4B video | 1050.30 / 1060.21 | 708.99 / 724.84 |

The GLiNER AA median spread was 8.28% and the EmbeddingGemma 2 AA p95
spread was 10.06%. The isolated GLiNER repeat matched outputs with 48
measured requests per side per comparison. Its ABBA median/p95 was
9.64/9.87 ms versus 9.66/10.01 ms. The isolated baseline p95 was still
unstable at 12.30/10.02 ms, so tail latency remains unqualified. The
candidate-only DECIDE controls gave 30.20/30.80 ms and 30.05/30.37 ms
at p50/p95, with identical responses and no failures.

The mixed, isolated GLiNER, and DECIDE receipts are
`cee5dafa46cddf282fd38ddd656f3573d3ccba5af7512d3f51ce3617deb8aae6`,
`c22c8677d3f933a00e4b2b5d048b39eda0546a84f36e5a72e04160a600fa8f8e`, and
`9d6f8c0f9eb16b6046a3571084f49e7138828a5e2ce2038bcaaf8dfb4639fcdc`.

The isolated EmbeddingGemma 2 repeat matched all responses with 48
measured requests per side per comparison. ABBA p50/p95 was 10.78/11.17
ms versus 10.76/11.06 ms. Both same-binary controls stayed within 1.2%
at p50 and p95. The receipt is
`f941748ac40c0c122339d9b56727437937c82454f636c48933481228cc4073af`.

A longer GLiNER repeat at 80 measured requests per side matched every
response. ABBA p50/p95 moved from 9.62/11.92 to 9.89/12.35 ms.
Candidate-only p95 was 9.92/9.90 ms and baseline-only p95 was
10.01/12.50 ms. Baseline timing remains too variable for a qualified
latency claim. The receipt is
`7f3145d83769e09c85d8119ec008ee7cd7d5e09b533b8482297ab05308774fa8`.

### Tier-one Native CPU HTTP comparison at `dc5b5f8072`

The Native CPU run used the same optimized baseline and candidate server
binaries as the Metal comparison above. The frozen baseline was
`9e4af7f847`. AA, ABBA, and BB each used 16 measured requests per side
per workload. All nine workloads matched responses, with zero request
failures. The official Google Gemma 4 E4B QAT checkpoint was shared.

| Workload | Baseline p50 / p95 (ms) | Candidate p50 / p95 (ms) |
| --- | ---: | ---: |
| Whisper Small | 672.76 / 682.34 | 672.00 / 726.95 |
| EmbeddingGemma 2 text | 17.60 / 17.75 | 17.58 / 17.83 |
| LightOnOCR-3-0.8B | 6931.17 / 6985.12 | 6865.42 / 6973.89 |
| GLiNER 2.5 | 15.51 / 15.72 | 15.51 / 23.83 |
| Qwen3 | 1479.85 / 1495.88 | 1468.12 / 1475.97 |
| Gemma 4 E4B text | 7958.33 / 8133.16 | 3046.08 / 3089.79 |
| Gemma 4 E4B image | 5498.84 / 5541.51 | 3606.50 / 3626.45 |
| Gemma 4 E4B audio | 1282.23 / 1312.87 | 954.06 / 982.12 |
| Gemma 4 E4B video | 5123.91 / 5177.11 | 2978.31 / 2987.67 |

Whisper and GLiNER missed tail parity in ABBA, even though their
candidate-only p95 measurements were 676.94/677.83 ms and 15.72/15.73
ms respectively. Baseline-only Gemma 4 image p95 varied from 5545.26 ms
to 6022.20 ms. The affected tail gates remain open. This receipt covers
the named revision and fixtures. Its SHA-256 is
`2998d99cfe960faa031a02178c22e9aca9c8be3e5a063c095b0f20f95a4437e2`.

The isolated repeat used the same binaries, fixture archive, and request
hashes. Both cases matched every response with 48 measurements per
side in each phase. Whisper ABBA p50/p95 was 673.43/675.93 ms versus
673.69/680.34 ms. GLiNER was 15.38/15.67 ms versus 15.41/15.67 ms.
The largest AA or BB p95 spread was 1.53% (GLiNER BB). This rerun
isolates the two tail gaps in the mixed cohort. Its receipt is
`779d4853162c596dfe54a5f9a66a2222fd7068ffb60d03e8d44772eaa6d65a32`.

### Spark reduced Whisper HTTP comparison at `77dae93978`

Whisper Small used CUDA on GB10 with
`ANTFLY_INFERENCE_CUDA_SEQ2SEQ_F16=1` in both binaries. The frozen issue
baseline `9e4af7f847` ran the identical request and model files. AA, ABBA,
and BB each included 32 measured requests per side after six warmups
per arm. Responses matched across all comparisons with zero failures.
ABBA median/p95 was 119.56/120.31 ms versus 118.36/119.12 ms. The largest
same-binary spread across both statistics was 0.80%. A separate 184 MiB
CUDA context was present at both occupancy checks.

This covers the reduced serving route and its cache lifetime for this
HTTP request. The receipt SHA-256 is
`3afd8a281289591ae63f062dba3a70af77431775bd897dfaab10499ec1659c50`.

### Spark default CUDA HTTP comparison at `77dae93978`

All ten default-policy workloads matched outputs against the frozen
`9e4af7f847` baseline, with zero request failures. AA, ABBA, and BB used
16 measured requests per side per workload. A separate 184 MiB CUDA
context was present at both occupancy checks.

| Workload | Baseline p50 / p95 (ms) | Candidate p50 / p95 (ms) |
| --- | ---: | ---: |
| Whisper Small | 383.22 / 385.71 | 384.16 / 385.56 |
| EmbeddingGemma 2 text | 7.94 / 8.60 | 7.94 / 8.55 |
| EmbeddingGemma 2 two-clip audio | 31.74 / 32.07 | 31.18 / 31.88 |
| LightOnOCR-3-0.8B | 315.23 / 317.21 | 316.79 / 319.08 |
| GLiNER 2.5 | 12.95 / 13.48 | 10.36 / 12.04 |
| Qwen3 | 82.97 / 85.36 | 83.09 / 84.32 |
| Gemma 4 E4B text | 215.67 / 218.30 | 215.83 / 217.96 |
| Gemma 4 E4B image | 273.73 / 275.32 | 273.27 / 274.63 |
| Gemma 4 E4B audio | 210.36 / 213.57 | 207.82 / 213.61 |
| Gemma 4 E4B video | 248.13 / 250.28 | 243.82 / 247.14 |

The baseline-only tails varied for EmbeddingGemma 2 text, LightOnOCR,
Qwen3 and Gemma 4 text. Candidate-only EmbeddingGemma 2 text and
GLiNER tails also varied. Those mixed-cohort tail gates remain open.
Candidate-only DECIDE also matched outputs, with p50/p95 at
40.03/41.58 ms and 40.09/40.79 ms on its two sides.

The default and DECIDE receipts are
`2dc35dc70b2fc08aa4ae59bf0be311a112f1d0cf2b15bce496bc50469b241819`
and `d53c87998f9d10bf382eb8ff077b2b96a625c60e3bc2dbaf723366c226524573`.

The mixed Metal run at the same source revision returned five retryable
inference-capacity responses each for Gemma 4 E4B image and audio. Its
receipt is `de3c14c40fb8afc4e879bf8f7e1f08cc696ca18f52568e0a0316eac04b9a2405`.

### Decoder storage checks at `e02257ce51`

On M4 Max, the framed decoder reserved its mixed-width layer scratch and
logits in one provider transaction. The focused Debug build passed all 74
selected entries with zero skips. It checked storage reuse, failed-growth
rollback, sampled-tail scratch, two-frame audio cancellation and ownership,
and Whisper resident publication and prepared decoding.

On Spark GB10, all three focused CUDA tests passed. The reduced Whisper
cross-cache admission matched the actual shared allocation behind its K
and V views. The tests exercised source retirement, the masked attention
reference, and capture with an assigned split workspace.

A separate Metal HTTP retry still reproduced Gemma 4 E4B image and audio
capacity denials. Stage tracing placed the 60 MiB request after media
collection and before decoder prefill, while a roughly 2 GiB generation
reservation remained pending. Re-sampling capacity after reclamation did
not address this path. The decoder storage tests do not qualify the
projector's mixed-model serving admission.

### Metal projector and framed decoder storage at `b875ebd2c7`

The combined Debug cohort passed 73 selected entries with zero skips.
Greedy and nucleus-sampled decoder frames each published one scratch
plan. Repeating the same request reused the original allocations. The
cohort also exercised failed-growth rollback, two-frame audio ownership
and cancellation, and exact parity between full and compact projector
position tables on Native and Metal.

The optimized HTTP candidate at `4a3c65c0aa` used the official Gemma 4
E4B QAT checkpoint. The compact image path bypassed the 60 MiB lazy
position-table reservation. The four-arm candidate smoke and a separate
11-workload pressure repeat both completed with matching outputs and no
request failures.

The original nine-workload comparison against `9e4af7f847` used 16
measured requests per side in AA, ABBA and BB. All nine matched outputs
in ABBA. Image median/p95 was 1152.78/1166.50 ms versus
757.45/785.56 ms, and audio was 290.16/295.44 ms versus
288.44/293.72 ms. One candidate-only arm returned retryable capacity
errors for image and video. The image denial occurred at a remaining
4.5 MiB nested request during the larger generation reservation. Video
failed the outer live-memory admission. Several same-binary tails
varied, including the baseline Qwen3 p95. Mixed-model capacity and
tail qualification remain open.

The earlier 11-workload comparison included DECIDE and the grouped EG2
audio case. The baseline Gemma 4 text/image/audio arms returned capacity
errors, so that comparison cannot qualify latency. Its candidate
completed six of six audio arms and five of six image arms.

The nine-workload, 11-workload and pressure-repeat receipts are
`ffd678bde71d184115cb1b13e973a69f9f1a866715dd69702f3f7945030445c3`,
`a00e761f4b51864254f7006e4ed348007c73e927675d5bee2094bc7b3616472e`, and
`9a8669bb47fdf2413d3e40fd413216be59caf97ecead8313226de37e8a6f2fa8`.

An isolated Metal comparison of indexed GGUF F32 borrowing matched all
image, audio, and video responses with no HTTP failures. ABBA median/p95
in milliseconds was 730.25/740.13 → 730.24/740.57 for image,
283.56/288.95 → 286.75/288.05 for audio, and 696.92/699.21 →
697.40/698.86 for video. Each side had 16 measurements. Audio and video
baseline-only tails varied, so the result covers observed parity for
this isolated cohort. The receipt SHA-256 is
`ba259dbebad8fe8670d970c419421529ff30b4c07fb2ff53207b675c9a3e6048`.

With the Metal generation embedding pin acquired before the request
peak, the original nine-workload HTTP comparison matched outputs and
completed every arm without capacity errors. Gemma 4 audio ABBA
median/p95 against the frozen issue baseline was 282.76/284.87 ms
versus 313.00/316.03 ms. The isolated audio comparison against the
immediate pre-reorder executable gave 285.02/289.85 ms versus
287.53/289.69 ms with 24 measurements per side and no failures. That
isolated result did not reproduce the mixed-model audio slowdown.
The mixed-model latency gate remains open.

The mixed-model and isolated-audio receipt hashes are
`ea80837bef2123cac5f5c4d496a8cf1235a21bb5f7f2dbe114775306ce6207d1`
and `747b7828fe2662689ffcf7d4df5ec46a15462943989d3234be0e047aaef781ed`.

The direct nine-workload comparison against the immediate pre-reorder
Metal executable matched all outputs and had zero HTTP failures. Its
two reordered ABBA arms measured image medians of 753.75 and 1083.02 ms
and audio medians of 287.75 and 501.11 ms. The slower arm logged a nested
4.5 MiB live-memory denial while the generation peak was held. The
same-binary candidate controls stayed near 738 ms for image and 314 ms
for audio. This identifies a pressure-sensitive arm for further
investigation. It does not establish mixed-model performance parity.
The receipt SHA-256 is
`fe88c65980699b89a7b30f99af887fcf0e71f3d9428d34663e98f1cc9da315dc`.

Spark GB10 passed all three focused CUDA checks at `50dab79666`.
The tests covered missing and mismatched pinned scratch release
registrations, replay without periodic allocations, and ordinary
scratch execution that does not publish a persistent graph.

### Paired Whisper cache, grouped audio and Metal decoder qualification

Whisper self and prepared cross K/V each occupy two independently retained
views of a single allocation on CUDA and Metal. Metal validates an interior
view against its root extent before using the prepared decoder. At
`57b77feee5`, 13 focused Native and M4 Max checks passed, including
short and 128-token prepared prompts, a foreign encoder handoff, bounded
writes, mapped projector identity and failed LightOnOCR admission rollback.

After merging main at `eb6eeea787`, Spark passed all 21 selected CUDA
checks and both released ONNX T5-small tests with zero skips. The
decoder matched full-prefix results at 1, 8, 32 and 64 tokens, captured
and replayed at each size, and batched suffixes after encoder retirement.
The focused cohort exercised masked cross-attention with an independently
retained V plane, grouped-audio declaration invalidation and admitted
decoder scratch. The released T5 tests also passed on Native and Metal.

Default-policy Spark HTTP comparisons used issue baseline `9e4af7f847`
and candidate `e385555e0c`. All three workloads matched outputs. The first
ABBA run had 12 warm samples per side. The alternating run kept both
servers resident and timed 20 pairs after three warmup pairs.

| Spark workload | ABBA median / p95, baseline → candidate (ms) | Alternating medians (ms) | Median paired change |
| --- | ---: | ---: | ---: |
| Whisper Small | 384.67 / 386.92 → 385.44 / 387.74 | 383.68 → 383.24 | −0.15% |
| EmbeddingGemma 2 two-clip audio | 32.49 / 39.56 → 31.74 / 41.57 | 31.72 → 31.69 | −0.17% |
| Gemma 4 E4B text | 222.70 / 231.48 → 221.55 / 249.66 | 221.82 → 218.83 | −1.38% |

Spark was shared. During a separate repeat another inference process ran.
The three baseline → candidate medians in table order were 587 → 746,
33 → 73 and 332 → 461 ms. Even the same baseline moved from 48 to 84 ms
for EG2 and from 225 to 456 ms for Gemma 4. Reduced F16 Whisper initially
measured 117.74 → 121.16 ms median. Repeating with 32 samples per side
gave 119.22 / 119.99 → 119.56 / 121.03 ms median / p95 with matching
transcripts. Exclusive-GPU tail latency remains unqualified.

The M4 Max comparison used the executable immediately preceding the
embedding admission reorder and the candidate with bounded K/V views.
All nine workloads matched across all arms with 16 measurements per side
and zero HTTP errors. ABBA medians (ms) were Whisper 383.74 → 377.60,
Gemma 4 E4B image 737.62 → 738.68, audio 312.71 → 284.68 and video
706.71 → 704.01. Baseline-only audio medians varied from 300.36 to
373.58 ms. EG2 text measured 11.28 → 11.79 ms in ABBA and 10.82 and
11.03 ms in the two candidate controls.

Separate M4 Max public serving checks repeated each input three times.
Inkling 2 Mini safetensors returned the expected arithmetic answer and
blue and red image labels. Warm text took 571–572 ms and images took
668–669 ms. Google's official Gemma 4 E2B QAT Q4_0 GGUF returned stable
text, image, audio and video answers with 514, 292, 79 and 305 input
tokens respectively. Warm times were 342–343, 509–511, 211–212 and
512–514 ms. These measurements cover short inputs.

| Receipt | SHA-256 |
| --- | --- |
| CUDA ABBA | `fa38ac040458b6a0f742327f15c4c8089aff819be25b470e1112fa3928b0d656` |
| CUDA shared repeat | `d5f52fe10e455c2e39751dc7027bae381b67ee1fc3805ff5983744f42ae79f55` |
| CUDA alternating | `fe6dea07893f46fa78e7165edf2047b948d888da0eaa4ddade1dbdb5b108e7c3` |
| CUDA reduced F16 repeat | `8a6d089739a46886bb8b136df7bcffdbf5e0438df7cfb5699433d83354e0f872` |
| Metal ABBA | `50b390ac1c8993803ff98e37d007bf860116adf500c205970e009600bf1cf485` |
| Metal short HTTP | `b032578e6473c3093c88bd4d2c6963b8d8abd34bd4b9ea713e6eae64685efa0a` |

### Shared decoder workspace and cache retirement at `d05a0052b2`

Metal publishes dense F16 attention K/V through graph slots 46 and 47.
The projection, rotary, routing and hidden-state paths reserve related slots
as a group. If only one attention plane grows, its peer keeps its original
buffer and charge. Audio and reader activation storage share fenced checkout
and retirement. Audio keeps its admission callback and reader prefill keeps
its exact-size checkout rule.

CUDA decoder replay validates the retained lease and exact input span at
capture and replay. The output lease owns the address and the graph records
the published length. In-process and cross-session handoffs apply the same
physical overlap check to cached, pinned and replay storage. Sampled Q6_K
logits use the declared packing workspace. The restricted speculative
projection uses one scratch allocation, and rejects a device-only scope
before launching work that must return a host token. The ten edited source
files have 101 fewer lines outside inline Zig test blocks and 61 more lines
when those regression tests are included.

Spark passed 40 focused checks with zero skips. They included five released
Whisper transcriptions, checked Q6_K logits, capture rejection, stage
handoff, failed copies and retirement after the receiver's last use. On the
M4 Max, 29 of 32 checks passed. Three require a separate hash-pinned dense
Qwen fixture. Released T5-small passed both tests on Native, Metal and CUDA.
At prefixes of 1, 8, 32 and 64, each backend reported 12 independent self
and 12 independent cross K/V entries. CUDA captured and replayed at each
length. The cache ownership assertion and encoder retirement now inspect the
same published bindings, excluding the next step's staging bank.

M4 Max HTTP comparisons against the preceding PR executable matched outputs
on all 12 workloads, including both Qwen3 generation and Qwen3 embedding.
Eight warm measurements per side in ABBA put the four Gemma 4 E4B modality
medians within 0.2% of the baseline. GLiNER's mixed-run p95 rose from 9.74
to 11.09 ms. An isolated repeat with 64 measurements per side measured
9.89 to 9.83 ms p95 with the same output. The mixed, additional-model and
GLiNER repeat receipt hashes are
`c874f4f55d51001eba0099ed2c5212a590c2aaa9f4d7355f73ccc309ae8bc0b1`,
`ad5b70b307d33a9c2fac65f1792eadefd48b34bfc81795ae84a8c5190057c1ee`
and `af26cba4a6c21dad40865cd8674e251447430cecba8e04ef1d54c470ce6af735`.

On the shared Spark GB10, all eight mixed-workload outputs matched the
frozen issue baseline `9e4af7f847` in AA, ABBA and BB. With eight
measurements per side, Whisper median increased from 382.46 to 384.27 ms,
two-clip EG2 audio decreased from 32.22 to 31.31 ms and LightOnOCR
decreased from 318.19 to 314.86 ms. Qwen3 measured 83.36 to 83.38 ms.
Gemma 4 E4B text, image, audio and video medians respectively measured
216.95 to 216.57, 275.04 to 274.02, 212.97 to 210.06 and 248.88 to
246.37 ms. The receipt SHA-256 is
`614c8dad1cf92e40638e2310ab4ef99fa0b2fa6dd52503ac14339a22ed0bd979`.

In a separate shared-Spark cohort with 24 measurements per side, text EG2
measured 7.91 to 8.05 ms median and GLiNER 2.5 measured 12.55 to 10.43 ms
with matching outputs. The frozen baseline returned HTTP 400 for every
DECIDE arm. The candidate completed every DECIDE request. A direct rerun
using the earlier PR executable from the clean `b047fa328f` checkout
measured 39.30 to 39.10 ms median and 40.62 to 40.12 ms p95, with 32
measurements per side. The frozen-baseline receipt is
`a80ec6e656f8cd4f4203f3765f6a6adf80b2ab1359e944f0e9317b7c1fa31086`
and the supported DECIDE comparison is
`906d117a43399f820f3a832e9a0af73c78d10d472c8fcc9b1aaef85088823140`.
Fixed and learned CUDA allocation ordinals remain
in use by decoder operations without a complete declared workspace.

### Decoder and projection workspace qualification

At `00d96d6965`, CUDA row selection, speculative verification and replayable single-row Q8 projections use operation-owned scratch. Weights, model storage and stage snapshots have independent backing. Failed output publication returns the allocation to its original owner. The GLiNER BF16 FFN uses two stream-ordered spans. At 4,096 rows, hidden width 1,024 and intermediate width 4,096 this reduced scratch from 88 to 64 MiB for a BF16 dot and from 120 to 96 MiB for an F32 dot. Whisper partials, suppression IDs and the 64-byte row-statistics readback share one transfer allocation.

At `34cfdd2a5d`, configured and observed CUDA decoder schedules bind a single aligned allocation. Equal-size temporaries can share a region when the complete eager iteration reused the address and returned it to the idle pool at the boundary. Live leases prevent conflicting dispatch and replay. A reset clears the views before parking or freeing the allocation. This retires the per-slot driver allocations, individual eviction and the reverse-address registry. The logical schedule still validates phase and shape.

The Spark GB10 fixture used Google's E4B QAT model, a 20-token prompt and 64 greedy output tokens. Both optimized ordinary requests and both required-replay requests matched the pre-migration choices, finish reason and usage. Required mode logged 119 persistent replays. A 381,696-byte prototype incorrectly shared a live value across iterations and failed this fixture.

| E4B required replay on GB10 | Before migration | Packed workspace |
|---|---:|---:|
| Logical allocation events per iteration | 810 | 810 |
| Device allocations for replay scratch | 810 | 1, with 80 disjoint regions |
| Admitted replay workspace | 7,833,600 B | 893,696 B (−88.6%) |
| 2 MiB arena cap, 1,537,088 B available after reservations | HTTP 500, admission denied | HTTP 200, exact output and replay |
| Median latency, 24 timed requests per side | 1,073.81 ms | 1,073.24 ms |
| P95 latency | 1,078.18 ms | 1,082.40 ms |

The packed-binary control p95s were 1,074.53 and 1,083.43 ms. The ten-workload GB10 comparison against the frozen issue baseline matched all outputs. GLiNER median was 12.52 → 10.78 ms, Qwen3 85.75 → 85.84 ms, Whisper 384.19 → 385.18 ms and LightOnOCR 317.60 → 314.03 ms. The four E4B modalities were within 0.7%. On M4 Max, Native Qwen3 measured 1,531.80 → 1,499.47 ms and Whisper 691.46 → 687.77 ms. At the earlier workspace checkpoint all ten Metal outputs matched, with E4B image 1,095.41 → 733.18 ms, video 1,055.71 → 702.21 ms and Whisper 496.82 → 374.13 ms. These figures include the whole PR.

Peer transfers check the source provider before accessing its handle. CUDA orders dense logical-byte copies across both streams. Metal copies across queues wait for the producer and publish an independent result. Spark passed 72 of 75 selected Debug tests. The three skips require SM89. The M4 Max peer-copy cohort passed 27 of 29 with two missing small GLiNER fixtures. The released T5-small decoder verified 12 self- and 12 cross-cache outputs at prefixes 1, 8, 32 and 64 on Native, Metal and Spark CUDA.

### Metal primitive destinations

At `23b1a11efa`, unary activation, last-dimension and strided reduction, broadcast, gather, transpose, 2D dot, scalar-broadcast subtraction and division, and typed slices share output binding. Each keeps its existing kernel. Contiguous unassigned slice results remain views. Declines preserve caller-owned buffers. Successful assigned writes advance the backing generation so aliases refresh their host mirrors. A dense unplanned projection can consume a deferred weight transpose and write directly to its assigned result. At `c6489b548c`, the M4 Max passed all 19 selected Debug tests, including destination identity, matrix orientation, decline ownership, mirror refresh and released T5-small decoding.

After merging main at `405b8296ea`, the Spark cohort passed 74 of 77 tests. Three SM89 cases skipped. Required E4B replay returned the exact 64 tokens and logged 119 replays. The M4 Max suite passed 29 Metal/Native checks, including exact I32/I64 slices, and skipped 13 CUDA-only cases. The LightOnOCR fixture verified the new ordered-table HTTP response. Compared to the old wire contract, the title-image workload gained paragraph blocks and empty findings and tables, with unchanged OCR text.

### Routed Metal projection specialization at `65d67e83eb`

The three scalar/grouped projection layouts specialize their existing Metal entrypoint once per weight format. A function constant resolves the NVFP4, MXFP8 or Q8_0 weight decoder before dispatch. The dynamic pipeline remains available if the compiler declines specialization. This preserves the reduction order, launch geometry and symbol count. The physical tests covered split weights in all three formats, grouped and scalar tails, invalid experts, the complete fused expert stage and the released Inkling checkpoint.

The short safetensors Inkling HTTP comparison with eight greedy output tokens initially ran slower than the earlier working PR executable (`58b3917a89`). Both sides of an initial trial encountered the Mac's host-memory admission limit. With sufficient headroom, text measured 948.25 → 984.84 ms and image 4,786.67 → 5,080.15 ms. After specialization, paired measurements against the same reference (10 per side) were 945.72 → 881.11 ms for text and 4,783.37 → 4,538.80 ms for image, with identical outputs. P95s were 948.73 → 886.38 and 4,818.13 → 4,716.25 ms respectively. This comparison covers short requests on M4 Max.

### Same-revision main comparison

The M4 Max and Spark GB10 ran binaries built from main `405b8296ea` against the merged workspace changes. The Metal candidate included routed projection specialization at `65d67e83eb`. The Spark candidate was `caef32d772`. The later numerical changes affected Metal. Each host used the same fixtures and full HTTP response check for both executables. All ten outputs matched, including the structured LightOnOCR result. Times are warm end-to-end medians in milliseconds, with 20 measurements per side on Metal and 24 on CUDA in the mixed arm.

| Workload | M4 Max Metal main → PR | GB10 CUDA main → PR |
|---|---:|---:|
| GLiNER 2.5 | 11.01 → 11.29 | 10.28 → 10.20 |
| Qwen3 | 837.46 → 835.25 | 86.21 → 85.52 |
| Gemma 4 E4B text | 446.69 → 446.38 | 218.29 → 217.94 |
| Gemma 4 E4B image | 739.87 → 734.95 | 275.55 → 274.69 |
| Gemma 4 E4B audio | 283.18 → 282.44 | 212.73 → 210.22 |
| Gemma 4 E4B video | 709.13 → 704.20 | 249.58 → 247.12 |
| Whisper | 403.29 → 383.40 | 383.53 → 385.57 |
| EmbeddingGemma2 text | 10.73 → 10.67 | 7.80 → 7.82 |
| EmbeddingGemma2 two-clip audio | 36.32 → 36.04 | 30.89 → 30.70 |
| LightOnOCR | 363.38 → 361.14 | 316.07 → 318.51 |

The isolated Metal audio repeat had 72 measurements per side. EG2 text measured 10.92 → 11.02 ms, two-clip EG2 measured 35.99 → 36.23 ms and E4B audio measured 282.86 → 283.04 ms. On the shared Spark, candidate-only Whisper medians ranged from 386.42 to 592.61 ms and LightOnOCR from 313.33 to 505.62 ms. The small differences in the mixed CUDA medians do not establish a speed change for either workload.

Against the same main revision, the M4 short Inkling run matched all text and image outputs (eight generated tokens, ten timings per side). Text median/p95 was 984.27/997.09 → 881.33/885.20 ms. Image was 5,140.69/5,353.57 → 4,544.09/4,739.52 ms.

At `4caf2c5c96`, all 13 selected physical Metal attention and Native parity tests passed with zero skips. The frame-bound paged decoder consumed Q and wrote the output in adjacent spans of the same allocation. A primed host mirror of the destination observed the new value. The fixture also rejected a query whose shape exceeded its logical view, an I32 destination with the correct byte length, and a destination overlapping Q. The donated-K/V and mixed-batch cases retained their existing completion and output behavior.

Two additional shared-Spark comparisons of Whisper, LightOnOCR and DECIDE matched every response (48 and 24 measurements per side). Competing vLLM and CUDA test processes were observed. In the monitored repeat, main-only Whisper medians changed from 593.84 to 384.93 ms, while the mixed arm measured 575.20 → 747.14 ms. These cohorts qualify task output; latency under an exclusive GPU reservation remains unverified. The ten-workload receipts have SHA-256s `92f93c93d798427aa29f66ec7bfed3df2fe8d4ffc24ad43c5c42488ef07ccfba` on Metal and `f6ea0e169a4eb888be8d1be3b216c54f0037d4dcf776f052fc6190fb2613b07d` on CUDA.

### CUDA decoder region ownership at `b7bd93ac1e`

Main through `fc3660d2bd` is merged. The physical comparison used main `405b8296ea` and candidate `b7bd93ac1e`, both built in ReleaseFast. The intervening main change touched storage. The paired HTTP runs reused the same model and request on each device. All six CUDA and all four Metal responses matched, including token usage, the two distinct audio embedding vectors and structured OCR output.

| Warm HTTP median, ms | Spark GB10 CUDA main → PR | M4 Max Metal main → PR |
|---|---:|---:|
| Gemma 4 E4B text, 8 generated tokens | 220.16 → 220.18 | |
| Gemma 4 E4B image | 277.49 → 276.33 | |
| Gemma 4 E4B audio | 212.92 → 215.72 | 283.14 → 283.34 |
| Gemma 4 E4B video | 251.80 → 248.89 | |
| Whisper Small | 382.68 → 385.51 | 404.00 → 381.53 |
| EmbeddingGemma2 two-clip audio | | 37.22 → 37.01 |
| LightOnOCR | 312.29 → 311.81 | 357.42 → 355.85 |

The mixed runs timed 10 requests per side on CUDA and 12 on Metal, in main/PR/PR/main order. A separate Metal OCR repeat timed 40 per side in each phase. Its main/PR median was 356.64 → 360.27 ms and p95 was 367.76 → 370.49 ms. The main-only medians were 358.45 and 360.72 ms, and the PR-only medians were 358.78 and 359.39 ms.

For the same released Gemma 4 E4B text call, the periodic arena's reported physical high-water mark dropped from 11,703,744 to 375,808 bytes. The PR used 29 physical regions for 761 logical requests. Of these, 759 requests could take an idle region of the correct byte width and two retained a binding across the token boundary. This measures the periodic arena alone. The separately charged operation banks, weights, KV cache and provider workspace also consume device memory.

Under a configured 2 MiB temporary-arena cap, required replay and ordinary decoding returned identical messages and usage for all three 64-token bridge prompts. The CUDA log recorded 179 persistent replays on the required route and zero on the ordinary route. The Spark Debug cohort passed all 42 selected tests. The M4 Max passed 58 of 59, with one CUDA-only skip. The separate released T5-small suites passed 4/4 on CUDA and 2/2 on Metal, including independently owned self- and cross-cache slots at prefixes 1, 8, 32 and 64 and batched suffixes after encoder retirement.

With the normal CUDA serving policy and 64 generated tokens, 12 timings per side gave a main/PR median of 1,118.46 → 1,117.41 ms and p95 of 1,141.71 → 1,141.24 ms. Main-only medians were 1,117.73 and 1,118.06 ms. PR-only medians were 1,118.16 and 1,116.86 ms. All responses matched. The memory reduction preserved measured end-to-end latency for this request on the shared GB10.

The isolated CUDA audio repeat timed 24 requests per side in each phase. Gemma 4 audio main/PR median and p95 were 215.33/220.62 → 214.18/216.46 ms. Whisper was 382.60/385.50 → 383.72/385.54 ms. Its PR-only medians were 384.21 and 385.32 ms. The mixed audio increase did not recur, and Whisper's 1.12 ms median difference was comparable to its PR-only variation. No exclusive-GPU performance claim follows from this run.

### Decoder, audio and stage handoff at `47f4704ead`

The architecture supplies projection, attention, norm and residual semantics to an optional decoder workspace service. CUDA binds those operations to the active decode phase. The phase also declares the scratch and output for independent BF16, joined BF16 and joined F32 gate/up projections when the corresponding implementation is available. Input, temporary and published down-projection spans must be disjoint. Bounded decode now tests the declared schedule on the first warm burst and retains the learning path when the observed schedule differs.

Metal can claim two parameter-weight transposes and their dense projections as one region, including independent column biases and pairs consumed inside a larger graph. The planner checks actual graph uses and output ownership before eliding the component operations. Audio clamp storage charges the physical allocation bound before retaining the buffer. Unordered audio scopes use fresh scratch unless the caller supplies an assigned range.

Imported stages share one F32 transfer owner. Same-device peers copy directly. Native and GPU stages can upload or download into receiver-owned storage. A strided Native source gathers once into admitted host memory. Incompatible device contexts with the required transfer services can use host staging. The placement report records the transport, logical bytes, receiver backing and temporary host bytes. Independent Whisper decoders on Native, Metal and CUDA can retain the encoder activation under the decoder's own admission after the source model lane is released.

On M4 Max at `11dd3bb642`, 35 of 37 focused tests passed, including admission wakeups, retained audio buffers, segmented audio attention and grouped projection outputs. The two skips require CUDA. On GB10, 76 of 78 passed in the final combined run at `139d165000`. The two skips covered the Metal Whisper fixture and the separately enabled released invoice. The GLiNER CUDA matrix and Multi-Decide tests ran with their real backend selector and checkpoint. Batched and serial labels and scores agreed at 0, 2, 8 and 32 windows under the original score tolerance. Each cancellation test recovered on the same CUDA session after releasing the cancelled request’s operation guard. Both GPUs ran merged T5-small at prefix lengths 1, 8, 32 and 64. The imported stage test checked a strided Native upload and copied values in logical order on both GPUs. Released Whisper-small produced “The quick brown fox jumps over the lazy dog.” on Spark in both CPU/GPU handoff directions.

At `7cc73eec1a`, FFN block selection and attention projection selection are independent. The bounded graph accepts the installed fallback FFN during capture under the same owner that warmed it. On GB10, the released LightOnOCR 3 0.8B two-page invoice matched serial HTTP output for the fused FFN block, independent BF16 gate/up, joined BF16 gate/up and joined F32 gate/up. Every route reached declared replay with zero temporary events and bytes. Each fallback reported 48 actual gate/up bindings and an 8,192-byte down-projection destination. Independent and joined BF16 used 71,680 bytes of scratch, while joined F32 used 86,016 bytes. The fused block used its separate block workspace. The vendor workspace and admitted phase backing remain necessary.

The initial Native CPU sweep measured DECIDE at 105.06 → 116.63 ms against merged main. An isolated run used four warmups and twelve measured calls per arm. Across 24 samples per side, main → PR median was 116.21 → 115.26 ms and p95 was 127.34 → 127.82 ms. The main-only medians were 114.20 and 116.61 ms. Candidate-only medians were 115.11 and 101.50 ms. Every response matched.

Request admission now broadcasts capacity changes through each waiting caller’s I/O domain. The refund path makes no OS call when nobody is waiting. Three waiters sharing two distinct domains verified broadcast and deregistration. The portable check at `11dd3bb642` passed all 38 build steps and 133 tests, including emission of the wasm32 browser module.

At `f468894112`, general Metal session execution and Qwen embedding use the same receiver to borrow an existing workspace. Before dispatch it checks the receiving operation, workspace identity and root census. On close it drains and reconciles the provider before returning any recoverable quota denial. Qwen retains its pre-dispatch retry when its receiver is reconstructed on a different endpoint. A physical Metal test rejected a foreign loan, attached a valid loan, and verified that closing it twice released the binding once. Nine selected tests passed. Four tests required pinned synthetic Qwen checkpoints that were unavailable on this host. A resident encoder that has to publish an admitted host activation now records the published bytes after the transfer succeeds.

At `8004f0354a`, the released Inkling 2 Mini safetensors loader on Metal uploads sequential mapped tensor spans into shared weight buffers. Load admission now budgets the largest span together with live parser metadata, the measured parser high-water mark and the runtime metadata allowance. Preparation and construction validate the same single-shard index. If preparing the metadata estimate would exceed its budget, the loader retains its conservative estimate. The released-checkpoint test measured 993,616,802 bytes of staging in place of 4,881,504,792. Resident weight admission stayed at 19,526,019,168 bytes. Total planned construction fell from 24,407,523,960 to 20,519,635,970 bytes.

With the combined budget set to 21 GiB, the previous Metal server at `f468894112` returned HTTP 400 (`MODEL_RESOURCE_LIMIT`) before the arithmetic request could run. With the same checkpoint, prompt, and budget, `8004f0354a` returned HTTP 200 for the arithmetic and both image requests. Its answers were “4”, “Red”, and “Blue”. The system’s dynamic memory headroom policy was enabled in both processes. At the new source, the wasm32 build and browser compute suite also passed all 27 build steps and 96 tests.

Main through `79e8f2e73f` is merged. The paired HTTP runs below used the preceding main `7cc954afd8`. The intervening main change touched ruled-table PDF extraction. The workloads exercised text, images, audio and video.

Each cell gives main → PR. The mixed cohorts used two timed calls after one warmup in each arm, in main/PR/PR/main order, plus main-only and PR-only controls. The Mac mixed sweep used `11dd3bb642`. The Spark sweep included the production receiver changes in `f468894112`. Output and usage checks passed for every CPU and Spark workload. All 168 CPU and all 204 CUDA backend selections matched. The Spark was shared.

| Warm HTTP median, ms | M4 Max CPU | M4 Max Metal | Spark GB10 CUDA |
|---|---:|---:|---:|
| Whisper Small | 677.09 → 677.12 | 384.95 → 383.97 | 381.49 → 384.02 |
| EmbeddingGemma 2 text | 18.32 → 18.26 | 11.45 → 11.07 | 7.89 → 7.70 |
| LightOnOCR 3 0.8B | 6,945.87 → 7,032.05 | 365.33 → 365.29 | 324.89 → 328.39 |
| GLiNER 2.5 | 15.78 → 15.93 | 12.07 → 12.18 | 10.48 → 10.58 |
| GLiNER 2.5 DECIDE | 116.57 → 115.60 | 29.57 → 29.55 | 40.54 → 40.40 |
| Qwen3 0.6B | 1,492.14 → 1,508.20 | 950.00 → 884.95 | 90.42 → 89.66 |
| Gemma 4 E4B text | 3,180.51 → 3,077.87 | 447.33 → 447.59 | 230.21 → 230.87 |
| Gemma 4 E4B image | 3,613.14 → 3,621.48 | 753.69 → 749.35 | 280.40 → 280.14 |
| Gemma 4 E4B audio | 945.08 → 941.18 | 287.15 → 287.01 | 208.37 → 209.51 |
| Gemma 4 E4B video | 3,010.35 → 3,029.78 | 718.69 → 718.63 | 249.71 → 248.81 |
| Gemma 4 E2B text | 1,291.64 → 1,296.02 | 343.33 → 342.64 | 131.25 → 131.92 |
| Gemma 4 E2B image | 2,534.02 → 2,554.69 | 581.81 → 568.92 | 196.43 → 192.73 |
| Gemma 4 E2B audio | 519.84 → 521.03 | 216.81 → 216.29 | 127.68 → 129.22 |
| Gemma 4 E2B video | 1,831.69 → 1,849.00 | 538.85 → 533.61 | 164.48 → 164.20 |
| Inkling 2 Mini short text | Unsupported | 675.08 → 593.99 | 276.17 → 276.23 |
| Inkling 2 Mini red image | Unsupported | 761.59 → 668.12 | 367.43 → 367.49 |
| Inkling 2 Mini blue image | Unsupported | 760.17 → 667.09 | 366.56 → 368.38 |

The Metal mixed run recorded seven retryable admission denials under memory pressure. Six affected Inkling in two main arms. One affected DECIDE in a PR arm. The table uses separate successful Metal runs for those workloads and for Whisper and EG2. DECIDE had eight timings per side. Whisper and EG2 had sixteen. The final Inkling comparison at `8004f0354a` admitted the first request in every arm, then matched the arithmetic and both image answers with eight timings per side. The safetensors Inkling CPU route returned the same unsupported-backend result on main and PR. The Qwen3 generation row varied with host load. Its earlier isolated Metal repeat measured 840.74 → 851.68 ms. Released Qwen3 Q8 embedding at `f468894112` matched every vector and all 24 Metal selections. Twelve timings per side gave 11.74 → 11.63 ms for one input and 12.91 → 12.71 ms for three.

A later isolated CPU DECIDE run with 24 timings per side measured 97.26 → 113.10 ms, while p95 moved from 118.50 to 117.68 ms. To test sensitivity to host drift, two resident servers alternated the order of individual requests and repeated the comparison with the two binaries swapped. All 400 pairs including controls matched. The table pools the two mixed server orders, 200 requests per binary. The median within-pair changes were −0.78% and −0.37%. Same-binary controls were +0.65% and −0.45%.

On Spark an isolated repeat with 60 samples per side measured EG2 at 7.89 → 7.70 ms and GLiNER at 10.18 → 10.39 ms. The table uses the EG2 repeat and 200 timings per binary from the interleaved GLiNER comparison. Both GLiNER server orders reproduced a small increase, with individual-arm medians 10.56 → 10.65 and 10.47 → 10.54 ms. Same-binary median within-pair changes were +1.03% and −1.12%. These are shared-device measurements. The Inkling cases use short prompts. The data above compare native serving against main. Earlier external-engine and long-window results retain their original revisions.

After merging main through `79e8f2e73f`, the ReleaseFast server at `bfcd90bcd4` built in all 18 steps. Under the same 21 GiB combined budget, the merged binary returned HTTP 200 and the answers 4, Red and Blue. The requests used 28, 33 and 33 prompt tokens respectively and one completion token each. The intervening main change affected PDF table extraction.

At `20a19fff3e`, the standalone Metal query projection can publish to the
assigned output when it uses the existing direct dense slot. The graph proof
checks both operands and the projection geometry. The provider checks the
immutable weight, pinned declaration, destination and ordinary slot selection.
At `8ab9b6274c` it also requires the same reusable source versions as ordinary
cross-request preparation. The M4 Max fixture ran query projection and causal
attention in two assigned dispatches, rejected a different weight with identical
values, and retained the first output across the second invocation. Five related
physical/graph checks passed, including the MPS and gather-bias controls. The
version guard passed in a separate physical run. Quantized projections and
specialized QKV, attention and FFN regions retain their individual admission gates.

At `6919d6f369`, a host-dispatched encoder reports the actual payload length
at publication. Borrowed outputs can leave backing extent unknown. Opaque
dispatcher staging is also reported as unknown. A real imported ONNX fixture
checked the host and resident paths end to end on native CPU, Metal and CUDA.
The same revision passed 13 selected Spark checks, including bounded decoder
storage, KV rebinding and learned workspace reuse, with zero skips. The Zig
build also passed all 37 tests counted by its auxiliary test steps. The wasm32
module built and all 96 browser compute tests passed.

The final ReleaseFast HTTP server at `8ab9b6274c` matched the saved main
response hashes for all 14 supported CPU and all 17 Metal requests. Each request
returned HTTP 200 on its first attempt. Server logs confirmed the requested
backend in each model group. This pass checked the released Whisper, EG2,
LightOnOCR, GLiNER, DECIDE, Qwen3, and all four Gemma 4 E4B and E2B modalities.
Metal also covered Inkling short text and both images. The release binary SHA-256
was `4bfdc5d257df0de8415ed92533409d5053e4fe80d3aed77836985f50366632c5`.
These single requests verify output parity. Warm latency comparisons are in the
table above.

### Assigned Metal QKV and mapped CPU handoff at `a2621684c5`

A Metal frame can now publish three ordered dense F32 query, key and value
projections through one assigned region, including when later operations consume
the projections. Selection checks the ordinary projection slots and immutable
weight identities. Multirow execution also needs the existing packed schedule
and an operation with a live cleanup epoch. Cold preparation funds missing
packs outside the numerical lane. A denied pack leaves its bytes available
for ordinary execution. A caller reusing an explicitly prepared route without
the required epoch receives an error before acquiring a frame.

On M4 Max, the one-row and 128-row fixtures verified all three projections
and a downstream sum across two different inputs while retaining the first
result. The 128-row case also exhausted the shared admission budget, verified
rollback, and reused the subsequently funded pack. A strided Native encoder
activation now gathers directly into newly allocated Metal shared storage.
The real ONNX stage fixture preserved the transposed values with a one-byte
encoder staging budget and reported zero temporary host bytes. Independent
Native receivers can borrow the canonical Native tensor representation.
A foreign callback table reporting the same backend kind requires an explicit
transfer. All ten selected CPU/Metal checks passed, including the independent
Whisper stages. The wasm32 build and all 96 browser compute tests passed.
On Spark GB10 all seven selected CUDA/Native tests passed, including the real
ONNX handoff, bounded decoder drain, and declared projection scratch.

An optimized M4 Max microbenchmark compared the ordinary partition route with
the assigned region in the same binary. Both arms consumed the same host input,
retained an earlier result, and read and checked all four outputs. Four runs
used AA, AB, BA and BB order with four warmups and twelve observations per arm.
The pooled mixed-order sample has 96 observations per route and shape.

| Dense F32 input | Ordinary median / p95 | Assigned median / p95 |
| --- | ---: | ---: |
| 1 row × 64 | 725.5 / 830 µs | 737 / 854 µs |
| 128 rows × 128 | 1,034.5 / 1,363 µs | 690 / 904 µs |

For 128 rows, the assigned route reduced median time by 33.3% in this fixture.
Its same-route control medians were 688.5 and 693 µs. The one-row mixed orders
disagreed on direction, and its assigned-only medians were 679.5 and 631.5 µs.
These measurements include graph execution and output readback for the fixture.

The follow-up fault-injection test changed a concrete weight after route
selection and queued real work in the same Metal frame. It exercised both
cancellation of a recording command and retirement of a submitted command.
After each error the provider had no active or submitted frame. The same
executable then served its next input and preserved the earlier held outputs.
Eight focused checks passed on M4 Max. The cleanup applies when the complete
frame has one attested Metal receiver, including with an idle CPU fallback.

### Decoder cache gathering and Metal result ownership

At `47a2e790ed`, Native CPU, Metal and Spark CUDA each passed the four
selected decoder checks, including the released merged T5-small fixture.
Two independent suffixes ran after releasing the encoder. The gather receipt
reported 24 columns, 393,216 logical bytes, one physical activation lease
and zero gather downloads. A separate 65-column fixture crossed the copy
packet boundary. At `bf15eb2eb9`, mixed-width Native and CUDA columns
can place a short final span after aligned columns without padding or a
higher admission floor. Native gathers transposed and broadcast cache inputs
directly into the selected range. The allocation-failure test checks
that the prefix remains intact and the held source retains its layout.

At `59d9ae0873`, CUDA split decoder attention rejects a mis-sized scratch
loan before activation and reuses an exactly sized loan. On GB10, 29 of 33
focused tests passed. The remaining tests required other hardware or
providers. At `6d389829b2`, 69 of 86 selected checks passed on M4 Max,
including physical QKV fallback and five-output failure injection. The 17
skips required CUDA, PJRT or opt-in models. Failed Metal result publication
retires both earlier wrappers and remaining raw outputs. Dense QKV also
keeps the computed query when its paired K/V projection declines.
The transpose cache retains its own reference across publication failure.

The shared Tile affine copy used by Native and Metal at `2a9cd074f2`
reduced a padded-view microbenchmark from 18.93 to 3.19 µs. The transpose
case measured 45.50 to 39.66 µs. An earlier candidate regressed the
transpose from 40.58 to 74.52 µs and was replaced.

The ReleaseFast server at `47a2e790ed` reproduced all 14 supported CPU
and 17 Metal HTTP goldens from recent main. At `055f431b68`, the original
GB10 runtime configuration reproduced all 17 CUDA goldens. Separately
enabling cuDNN changed the EmbeddingGemma 2 model identity. Five requests
in each configuration produced identical results in all 768 coordinates.

The following warmed HTTP comparison uses the issue baseline `9e4af7f847`
and candidate `47a2e790ed` on M4 Max. AA, ABBA and BB each used four
server processes, two warmups and four samples per process and workload.
Each mixed-order side has eight measurements. Times include preprocessing,
inference and the response. The last column is the largest within-binary
median difference across the two controls.

| Backend | Workload | Baseline median / p95, ms | Candidate median / p95, ms | Control spread |
| --- | --- | ---: | ---: | ---: |
| CPU | DECIDE | 122.84 / 128.16 | 123.64 / 128.14 | 17.8% |
| CPU | Gemma 4 image | 5,489.68 / 5,539.46 | 3,581.12 / 3,592.94 | 1.1% |
| CPU | Gemma 4 audio | 1,270.81 / 1,358.94 | 950.78 / 957.85 | 0.9% |
| Metal | DECIDE | 29.63 / 30.53 | 30.28 / 30.77 | 2.3% |
| Metal | Gemma 4 image | 1,095.77 / 1,116.98 | 729.75 / 731.55 | 0.4% |
| Metal | Gemma 4 audio | 286.09 / 289.87 | 287.01 / 288.99 | 0.4% |

The strict Whisper response comparison across these revisions failed.
The returned transcript, language, duration, model identity, and events
matched. Comparing the saved responses showed three differences introduced
on main at `405b8296ea`: the document adapter changed from v15 to v16,
its run hash changed, and the response includes an empty blocks array.
The strict results exclude Whisper latency from this table.

### Assigned decoder projections, capture storage and audio recording

Metal can execute a dense, grouped QKV projection inside a larger decoder
frame. The planner follows the scheduled Q, K and V outputs back to their
common linear operation and confirms the frozen weight bindings and all
consumers before replacing the three slices with independent destinations.
The M4 Max passed 18 focused checks at `5000f8a268`. These included one
and 128 rows, a downstream consumer of Q and V, simultaneously held outputs,
pack denial, retry and an externally consumed intermediate. The grouped
region retains ordinary execution for unsupported layouts and unfunded packs.

The CUDA paged and output-only decoder attention entrypoints now share their
residual implementation. On GB10, five checks at `1e96fdc491` included
declining each of three prepared slots through both entrypoints, preserving
caller-owned inputs, and successfully retrying. The common periodic decoder
layout now constructs both fixed and learned physical banks, checks their
high-water mark, and owns slot borrowing and retirement. The provider still
validates actual CUDA graph capture. On GB10 at `05a71cbd57`, 18 focused
tests passed, including released merged T5-small and wide decoder schedules.
The unified execution benchmark also built against the new storage owner.
At `c6b6711578` an allocation failure during layout replacement preserves the
previous capture and parked buffer. This was verified with injected failure
in the 23-test local metadata cohort.

Metal audio records on the second occurrence of a supported shape. Its
selector compares completed GPU timings for ordinary and replay execution.
The extra eager warm pass and its cached timing state were removed.
An indexed or strided host-backed Metal F32 result can also publish into the
receiving Native decoder's final storage. The physical handoff test read the
values after producer retirement and measured zero temporary host bytes.
At the merged revision `54739e2ea4`, all 14 supported Native CPU and 17
Metal HTTP responses matched recent-main goldens. These are correctness
checks. Whole-request latency against the original issue baseline has a
separate qualification gate.

Whisper can use the admitted single-token decode frame for position zero
when the initial causal phase is missing or its declared row count differs.
The first K/V row is written into the owned slabs and attention consumes a
prefix of length one. A matching initial phase still uses its tuned causal
program. Five CPU/Metal tests passed on M4 Max. The Native fixture compared
the first and subsequent logits exactly against eager decoding. The Metal
fixture checked actual assigned dispatches and matched the ordinary route
within 0.0001 per logit. The Spark release at `05a71cbd57` also matched all
17 recent-main HTTP goldens before this Whisper change.

Packed-biased and grouped Metal QKV slices now share dispatch and retirement.
The selector verifies the full row extent of each slice and preserves an
externally published full-width linear or normalized activation. Expired
operands are deduplicated in the node's four inline slots. The former hash
allocation per retiring operation is gone. The normalized projection keeps
its intermediate private through a backend decline. On M4 Max, 53 of 62
selected tests passed and nine required CUDA. Ten additional device-view,
host-transfer and independent parameter-retirement checks passed with no
skips. A shared Metal F32 view can gather from a synchronized mapping into
the receiver's final buffer, including from a nonzero device offset. Reading
an indexed private view through ordinary output readback preserves its GPU
storage and logical layout.

On GB10, the model-isolated HTTP comparison below used the original
`9e4af7f847` server and the `05a71cbd57` server, the same saved requests,
and 24 measured responses per arm in the mixed order. Each family had
separate AA and BB controls. All four workloads matched their frozen
responses. Six further CUDA/Native tests at `a2f7cd9bca` passed, including
capture retention across a failed replacement.

| CUDA workload | Baseline median / p95, ms | Candidate median / p95, ms |
| --- | ---: | ---: |
| Gemma 4 E4B audio | 217.69 / 219.23 | 215.41 / 219.01 |
| Gemma 4 E4B video | 253.34 / 254.33 | 253.24 / 254.78 |
| GLiNER | 13.15 / 13.93 | 10.56 / 11.05 |
| Qwen3 | 85.99 / 87.10 | 86.30 / 87.08 |

These runs resolve the large median swings in the earlier mixed-model
shared-GPU sweep. E2B audio still differs by one generated word from the
issue baseline. Its current result agrees with recent main.

A declared one-row Whisper prompt now uses the same decode definition,
admission and frame at position zero and on continuation. The constructor
reports the reused decode phase and zero additional initial-definition
bytes. Multirow causal prefill retains its separate frame and packed QKV
schedule. Five synthetic CPU/Metal checks passed, followed by two physical
M4 Max checks using a resident provider and the released Whisper Small
checkpoint. The released test compared both single-token steps to ordinary
logits within 0.01 and exercised the twelve-layer packed prefill.

## Physical banks and stage ownership

At `451456a525` and `4723100ebc`, Whisper can retire the encoder after
a receiver-owned transfer. Native can reuse the immutable host allocation
and its admission charge through the last alias. The copy route reports
logical, backing and temporary host bytes separately. Eight GB10 tests
passed, including real Whisper Small transcription with two independent
CUDA sessions and both CPU/CUDA directions. The M4 Max held a Native
view through decoder teardown and verified the remaining admission charge.

At `67397e48eb`, the Metal executor selects the packed biased projection
from the graph shape, slices and liveness. At `772aabc5fd`, attention,
FFN and PLE finish the Metal scope before publishing their results.
All 14 Native, 17 Metal and 17 GB10 release-server response fixtures
matched recent main at that revision. The browser WASM suite passed 96
tests. These are correctness results.

The following are warmed end-to-end HTTP timings, in milliseconds. Each
adjacent-revision comparison used four warmups, eight measured requests
per server and 16 responses per revision in the mixed comparison.
The AA and BB runs used the same requests. All outputs matched.

| Workload | Baseline median / p95 | Candidate median / p95 |
| --- | ---: | ---: |
| Whisper Small, Native | 665.16 / 677.96 | 663.79 / 667.21 |
| Whisper Small, Metal | 369.31 / 372.20 | 368.30 / 370.10 |
| GLiNER, Metal | 9.58 / 9.85 | 9.72 / 9.95 |
| DECIDE, Metal | 29.94 / 30.87 | 30.18 / 30.50 |

Whisper compared `9e3d48245e` with `d3e59988ca`. GLiNER and DECIDE
compared `451456a525` with `67397e48eb`. GLiNER's baseline control
medians were 9.68 and 9.21 ms. These runs establish no projection
speedup.

At `57d606ee68`, CUDA replay requires the physical bank set recorded
during capture. A graph that used ordinary scratch can run once. A
missing or invalid set cannot qualify it for persistent replay. One
phase check covers fixed and learned layouts. A borrowed captured bank
temporarily declines replay and a disjoint live bank can coexist. All
nine GB10 checks passed, including lifetime reuse, OOM during replacement
and failure before an invalid graph could submit.

At `ce907fc341` and `fd691a9433`, persistent, eager and chunked Metal
outputs share allocation, resizing, release, budget checks and shape
validation. A surviving view retains the backing through replacement.
The compatibility allocator accepts dense F32 destinations within the
device ABI. Retirement telemetry uses the graph value's actual dtype
width. At `7278ceab79`, positioned prefill validates the whole cohort
before its first KV reservation, forwards cleanup authority and gives
each request ownership of its logits. A singleton directly receives the
original readback. Six Mac checks passed in each of the final prefill
and Metal destination cohorts, including allocation failure and alias
rejection. The physical decoder event recipe and vendor compatibility
rows above retain their individual qualification boundaries.

At `28869ba800`, positioned prefill and scheduled decode use one head-row
selector. It borrows an entire result, slices a contiguous interval or
gathers disjoint rows once per packet. The released serving matrix matched
all 14 CPU, 17 Metal and 17 GB10 reference responses. The Spark packet
fixture compared logits bit for bit between unmanaged and admitted CUDA
execution with the optional attention library loaded.

| Two-page LightOnOCR HTTP | Previous median / p95, ms | Shared selection median / p95, ms |
| --- | ---: | ---: |
| M4 Max Metal | 547.45 / 560.11 | 549.24 / 562.23 |
| GB10 CUDA | 608.23 / 612.08 | 610.50 / 612.87 |

All two-page outputs matched. The mixed comparison had 16 measured
requests per revision. The two baseline control medians were 546.04 and
552.92 ms on Metal and 612.88 and 607.50 ms on CUDA.

At `4da92ae896`, Metal decoder operations request the intermediate buffers
used by their schedule. Cold quantized PLE claimed four graph slots.
Ternary attention without pre/post normalization claimed one and reused
it on its second call. Q8_0 and Q4 PLE share the launch path and preserve
their tuned kernels. Encoding and submission errors propagate to the
caller. The M4 Max cohort passed 21 of 22 checks. The optional staged
Q4_K/Q6_K attention-FFN case skipped. The full serving results above
precede this Metal-only change.

The M4 Max follow-up exercised TL1 and TL2 with a pending GPU copy into the
host input. Both host entrypoints drain pending work before acquiring the
input or reserving shared scratch. The caller retains its frame and the
next call reuses the projection slot. TL1 and TL2 span attention now both
use the graph bank for the span result. With Q8 staging enabled and the
Q4_K/Q6_K fixture reserving its workspace before opening the frame, all
22 focused Metal checks passed.

The warmed M4 Max serving comparison for operation-sized hot scratch used
four warmups and eight measured requests per process, with 16 observations
per revision in the mixed run. All outputs matched in the AA, ABBA and BB
orders. The candidate also matched all 17 recent-main Metal HTTP goldens.

| Workload | Before median / p95, ms | After median / p95, ms |
| --- | ---: | ---: |
| Gemma 4 E2B image | 555.51 / 567.40 | 555.71 / 566.38 |
| Gemma 4 E4B audio | 286.39 / 288.92 | 281.93 / 282.99 |
| LightOnOCR | 356.34 / 387.53 | 353.51 / 366.36 |

Eight raw Metal decoder entrypoints and the prefill planner now share the
same direct-block scratch widths. The attention result uses its projection
width. The residual and feed-forward input use the model's hidden width.
The optional block output is reserved by raw kernels only when consumed.
Dense prepared frames retain the fourth slot for live outputs. Physical
checks cover unequal widths, allocation reuse and rejection of inconsistent
head geometry before allocation.

Whisper encoder, cross-cache preparation and decoder steps use the shared
submission owner for their planned Metal encoder. Florence uses it for
single-step decode. The owner closes the encoder on submission, cancellation
or transfer of a pipelined frame. A provider failure while opening an encoder
aborts the owned frame. The M4 Max cohort passed all 36 checks, including
released Whisper Small prefill, initial and cached decoder parity, and
Florence cross-cache reuse.

At `fa13a8b93a`, all 17 Metal HTTP responses matched recent main. With
four warmups per process and 16 observations per revision in mixed order,
the M4 Max median/p95 timings were:

| Workload | Before median / p95, ms | After median / p95, ms |
| --- | ---: | ---: |
| Whisper Small | 386.10 / 389.94 | 384.67 / 388.10 |
| Gemma 4 E4B audio | 284.37 / 288.80 | 284.31 / 287.20 |
| LightOnOCR | 370.36 / 390.07 | 365.54 / 377.22 |

On Spark CUDA, E2B audio was replayed against the frozen `9e4af7f847`
and `28869ba800` servers in ABBA order. Six samples per revision and
prompt reproduced the article difference on the capped description
(“over a lazy” versus “over the lazy”). Allowing generation to reach
EOS preserved the same difference. Asking for an exact transcription
returned “The quick brown fox jumps over the lazy dog.” on both servers
for all 12 samples, matching the reference for this clip. The original
description therefore still differs byte for byte.

Whisper now releases its encoder activation once construction has projected
all cross-attention keys and values. Host and resident publications can retire
after prefill. A receiver with independent compute can release its source pin
through the cleanup boundary after projection. A shared provider or outstanding
submission still holds the authority it needs. The foreign Metal fixture
retires the producer, executes both initial and cached decoding, and reenters
both providers after their gates reopen. On M4 Max the pipelined Whisper
fixture also passed; the broader 36-test run skipped the optional PJRT fixture.

## Decoder scratch, encoder workspaces and stage handoff

The shared decoder owns CUDA scratch loans, captured addresses and replay
eligibility. A live loan blocks only a graph that captured that bank. The
ordinary and captured paths use the same allocation ceiling. Independent K/V,
exported tensors and opaque SDK storage retain separate lifetimes and charges.

| Serving path | Ownership change | Physical evidence |
| --- | --- | --- |
| Gemma 4 A4B routed experts | Six allocations became one phase-reused bank, with the original routing and projection kernels | 250,281,984 → 197,656,576 bytes at the qualified geometry |
| Inkling decoder and vision | One decoder bank replaces up to 21 temporaries. Metal and CUDA share image-plane offsets. CUDA uses one allocation for 14 image scratch roles | 1024 × 768 image plan fell from 77,798,400 to 42,975,232 bytes. Greedy publication waited once per batch across 24 mixed positions and replayed through position 130 |
| EmbeddingGemma 2 CUDA vision | Projection, vendor GEMM scratch and attention share one admitted backing in eager execution and capture | At 2,520 rows, 346,526,464 → 282,006,272 bytes. At 192 rows, 88,397,824 → 41,867,264 bytes |
| EmbeddingGemma 2 encoder | One aligned backing replaces 11 private allocations. Eager execution, capture and replay consume the same invocation. Pooled singletons can adopt their readback and batched rows are allocated by the requesting caller | GB10 passed 35 focused tests at `363e3df495`, including failed capture, refreshed graph input, admission and imported T5 |
| Whisper, seq2seq and ONNX | The decoding stage owns its four cache banks per layer. An independent receiver can retire its encoder after cross-K/V projection. Mapped Metal or bounded CUDA pinned storage accepts a strided F32 source | Released T5-small exercised prefixes 1, 8, 32 and 64. The cancellation fixture drains submitted DMA before refunding pinned staging |
| Metal graph partitions | Both chunk triggers use the same submit and retirement boundary. Exported and foreign handles survive. Owned buffers and physical leases can cross the boundary directly. Recyclable views require an independent copy | The first export test misidentified an independently owned buffer as recyclable. The revised fixture exercises both ownership classes |
| CPU and WASM embedding head | The provider pools directly from its tensor view into a compact owned result. Both use the same strided tile reduction. Reduced-precision projection stays ahead of pooling | The former model-local host activation copy, scalar mean, per-row centroid allocation and result re-upload are removed |

Generation calls the physical decoder for compiled setup, speculative
verification and KV advancement. The activation owner seeds the draft from
the final prefill row when available and recomputes the prompt for another
hidden representation. The deletion at `26c7e9f789` removed 417 lines and
added 36 across nine files. Those edits also retired unreachable vision,
Metal release, admission and timing adapters. This count excludes generated
device code, artifacts and file moves.

### Serving comparisons

The frozen #1771 baseline was `9e4af7f847`. On M4 Max native CPU against
`0980b2185d`, mixed-arm p50 for Gemma 4 text/image/audio/video moved from
8,172/5,701/1,276/5,207 ms to 3,093/3,637/950/3,036 ms. Responses matched
on those four cases and on EG2, GLiNER, DECIDE and Qwen3. Qwen3 moved
from 1,499 to 1,511 ms inside same-version variation. Whisper and LightOnOCR
changed their versioned response envelopes. The raw comparisons are distinct
from task-content checks across versions.

On Spark GB10, the release server at `363e3df495` matched all 17 recent-main
HTTP references. In the mixed arm against `abc3d529d8`, EG2 p50 in ms was
8.04 → 8.16 for text, 125.14 → 125.50 for image, 16.88 → 17.20 for audio and
160.55 → 161.72 for video. All returned vectors matched. The separate vision
comparison at `3024fd194b` measured 125.26 → 124.63 ms for image and
160.15 → 160.47 ms for video. The measured benefit is lower workspace use.
Isolated Spark Whisper p50/p95 was 385.88/388.01 → 384.81/386.28 ms across
32 samples per revision. Two- and four-lane Inkling returned the scalar
tokens at 28.11 → 28.13 and 30.02 → 30.03 tokens/s respectively.

Google E2B Q4_0 and the matching projector were compared with llama.cpp
b12706 at 16 generated tokens with prompt caching disabled. The GB10 text,
image and audio medians were 240.72/324.79/274.27 ms for Antfly and
195.18/237.46/193.08 ms for llama.cpp. The image routes processed different
prompt lengths. On M4 Max the corrected silent-video comparison measured
Antfly at 596 and 603 ms across two arms, and llama.cpp at 350 and 353 ms.
Gemma 4 now probes MP4 sample descriptions and routes supported AAC/ALAC
tracks through the audio projector alongside the timestamped frame rows.

The [closure audit](#issue-closure-audit) still applies to undeclared
decoder layouts, specialized Metal outputs lacking assigned custody, and
opaque stage imports. Each requires a physical replacement, a verified
fallback reason or a documented provider boundary before its compatibility
owner can retire.
