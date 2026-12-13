# Plan execution

Plan execution turns an eager model forward into a graph that an executor can
rewrite and replay, without changing the forward. It follows ggml and
llama.cpp: the model code rebuilds its graph on every call, each backend call
is one node, and the backend keeps its own kernels. Tracking issue: #2106.

Paths below are relative to `zig/pkg/inference/src/`.

| Owner | Responsibility |
|---|---|
| `plan/compute.zig` | `PlanCompute`: the recording `ComputeBackend`, segments, the guide cache and the generic executor |
| `plan/traits.zig` | Operator purity, operators that borrow their operands, shared fusion rules |
| `plan/memory.zig` | Activation lifetimes and arena placement |
| `plan/layout.zig` | `Planner`: records a forward's allocations and replays them at planned offsets, for host and device arenas |
| `plan/arena.zig` | `Arena`: the host allocator built on a `Planner` |
| `ops/cuda/plan_frame.zig`, `ops/cuda/plan_arena.zig` | CUDA graphs for segments and the CUDA device arena |
| `plan/root.zig` | Exports, `key(tag, dims)`, tests |

## Recording

`PlanCompute.create(allocator, inner, options)` wraps a backend;
`plan.backend()` is a `ComputeBackend` that architecture code uses unchanged.
The wrapper vtable is generated at comptime from `ComputeBackend.VTable`, so a
new backend entry is covered without editing the plan layer. Each entry is
classified by its signature:

| Class | Signature | Behavior |
|---|---|---|
| lazy | tensors, plain values, slices and request structs in; `!CT` or `!?CT` out | Becomes a node; slices and requests are copied |
| eager | anything the host reads (readbacks, shapes, non-tensor results) | Ends the segment, runs, wraps result tensors |
| free | `freeTensor` | Records the end of a lifetime |
| weight | `getWeight` | One shared handle per name; not a node, never ends a segment |
| query | `traits.isQuery` (`backendKind`) | Answered by the wrapped backend at once; never ends a segment |
| unsupported | mutable or nested pointers, execution control | Optional entries are absent; required ones return `error.PlanUnsupportedOp` |

A request struct is a `*const` struct whose fields are tensors, plain values or
slices of plain values. The plan keeps its own copy, so a request built in a
temporary can be deferred. Of the 326 top-level entries, 202 are deferred, 83
run at once and 41 are unsupported (`compute.coverage`,
`compute.unsupported_entries`): training entries, paged KV caches, whole
decoder blocks and a few entries with nested requests. Entries inside
`VTable.regions` are not wrapped; architecture code sees them as absent.

Entries in `traits.borrowsOperands` run eagerly, because their result aliases
host memory the plan cannot keep alive.

A *segment* is the run of nodes between two host decisions. Fused backend
operators stay single nodes.

## Guide cache

`plan.begin(key)` names a forward by model and input shape
(`plan.key("transnetv2", &.{frames})`); `plan.end()` closes it. The first
forward under a key records its call signatures. Later forwards are compared
call by call.

Optional operators (`!?CT`) are the reason for the guide. Unguided, the caller
needs the null/non-null answer now, so the call ends the segment. Guided, the
recorded answer is returned and the call stays deferred. If execution later
disagrees, the forward fails with `error.PlanDiverged`, the plan is dropped,
and the caller reruns. A call sequence that differs from the record only turns
the guide off for that forward.

## Executor

`flush` runs a segment in four passes:

1. Dead nodes. A pure operator whose result was freed unread is dropped, in
   reverse order so its producers go with it. Writes into an operand
   (`traits.writesOperand`, such as `cacheWrite`) are never dead.
2. Backend rewrites (`Options.rewrites`, from `rewrites.forBackend`). Each
   rule is a small pattern, fan-in allowed, plus an `apply` function that
   runs the backend's fused entry. Every result inside the pattern except the
   output's must be read only along the pattern's edges.
   - Output nodes are matched from the end of the segment, so a larger
     pattern claims its nodes before a smaller one ending inside it.
   - A matched subgraph runs where its output node would, when every free
     operand exists.
   - `Match.args` hands `apply` each node's operands as backend tensors, with
     `chain_value` for results that are never materialized.
   - `apply` returning null declines, and the nodes run as recorded.
3. Fusion. `traits.fusion_rules` pairs (`linear`+`relu`, `linear`+`gelu`,
   `linear`+`quickGelu`, `linear`+`silu`, `add`+`layerNorm`) run as the fused
   entry when the first result feeds only the second, the backend has the
   entry, and it does not return null.
4. Replay. Nodes run in order; a tensor is freed after its last consumer.

A backend's fast path belongs in a rewrite rule, not in a `kind()` branch of
model code. The model writes plain operators, and the backend picks.

Backends take part in three ways:

| Mechanism | Use |
|---|---|
| `Options.frames` | Each segment of two or more live nodes is one frame of the wrapped backend: begin, replay, submit; cancel on failure. A backend's `regions.plan_segment` takes precedence over its `regions.commands`. `plan.optionsFor(backend)` turns frames on where the backend has `plan_segment` (CUDA) or where its traits say a frame only marks where to submit (WebGPU, WASM). On Metal, whose frames hold buffers until submission, a segment is one command frame; an entry a frame refuses fails the segment, which reruns unframed. `ANTFLY_INFERENCE_PLAN_METAL_FRAMES=0` runs Metal segments unframed. |
| `Options.executor` | `begin_segment`/`end_segment` bracket a segment with something else; `allow_fusion` vetoes a shared rule. |
| Fused entries | A backend opts into a fusion rule by implementing the fused entry and may decline operands by returning null. |

Frames belong to the executor: the plan backend's `regions.commands` is empty,
so frame calls in architecture code do nothing under a plan. Only keyed
forwards open frames.

### CUDA graphs

On CUDA a frame is a stream capture (`ops/cuda/plan_frame.zig`). Submitting it
ends the capture and launches the graph. A graph with as many nodes as a
cached one updates that executable in place (`cuGraphExecUpdate`); otherwise
it is instantiated into a 32-entry LRU. While capturing, the backend refuses
work a graph cannot hold (host copies, `cuMemAlloc` on an allocation-cache
miss, synchronization).

Upload nodes (`fromFloat32Shape`, `fromInt32Shape`, `fromFloat32`) run before
the frame opens, since their host copies cannot be captured. A segment whose
frame fails is cancelled. Nothing in it has run, so the forward fails with
`PlanDiverged` and `Session` reruns it. After three failures under one key and
segment ordinal, that segment runs unframed for good. `Stats.declined_frames`
counts the failures. `ANTFLY_INFERENCE_PLAN_CUDA_GRAPHS=0` turns graphs off.

### WebGPU

A WebGPU frame batches a segment into one command encoder and one submission.
There is nothing further to replay. WebGPU cannot resubmit a command buffer,
and compute passes have no bundles. Host-side encoding is also not where the
time goes. On the Parakeet test clip in Chrome on Apple silicon,
`createBindGroup` costs 2–4 ms over two transcriptions, 1–2% of the run. A
bind group cache keyed by buffer identity hit only 2–6% of dispatches,
because uniform slots move with batch boundaries, so it was not kept.

### Backend traits

Architecture code asks `cb.traits()` (`ops.BackendTraits`) for what it used
to infer from `cb.kind()`: whether the backend prefers resident inputs, has
command frames, holds buffers in frames, runs batched relative attention,
warms cache rows, and their row alignment. A backend answers through its
`backendTraits` vtable entry, otherwise `BackendTraits.forKind` applies.

## Plans as data

- `Options.capture_listing` keeps a text listing of the last forward.
- `Options.profile` times each node; `plan.profile()` returns totals per entry.
- `exportPlan(key)` / `importPlan(key, bytes)` move a recorded plan between
  instances, so a cold start is guided from its first forward. The bytes carry
  a hash of the backend interface and are rejected when it changed. A plan
  that does not match the forward only turns the guide off.

## Memory planning

The first forward under a key records when each activation is produced and
released, with sizes from `tensorShape`. `memory.place` assigns arena offsets
by best fit with coalescing. `Stats` reports `total_bytes`, `peak_live_bytes`
and `arena_bytes`.

`plan/layout.zig` applies the same placement to real allocations. A
`Planner` is bookkeeping over addresses; its owner allocates the buffer. On
the first guided forward under a key it records every allocation and
release, places them, and from then on serves the n-th allocation of a
forward from its planned offset in one buffer. An allocation whose size or
alignment differs from the record, or whose slot overlaps a live block, is
allocated as usual by the owner, so a wrong layout costs speed and never
correctness. Allocations that outlive the forward are not planned.

- **Host.** `plan/arena.zig`'s `Arena` is an allocator built on a `Planner`.
  `Session.init` takes it; models pass one only for the native CPU backend.
- **CUDA.** `ops/cuda/plan_arena.zig` routes tensor and operation-scratch
  allocations of a planned forward through a `Planner` over one device
  buffer. The buffer grows only while nothing in it is live. A released
  place is reusable at once, because the backend runs on one stream. The
  executor brackets guided forwards with `regions.plan_segment.begin_forward`
  and `end_forward`. `begin_forward` returns false while the arena records,
  and a backend with these hooks frames only forwards that replay their
  allocations, so captures do not decline on a cold allocation cache.
  `ANTFLY_INFERENCE_PLAN_CUDA_ARENA=0` turns the arena off.

## Entry rules added for the converted encoders

- An entry returning a struct of tensors (`addLayerNormSum`) is one lazy node
  with extra outputs.
- A recorded null from any optional eager entry is returned without flushing
  when the forward is guided.
- Unguided forwards remember what each optional entry answered, by operator
  and plain operands. An entry that declined is expected to decline again,
  and one that answered is deferred as a node, so neither ends the segment.
  A wrong "declined" only sends the caller down its fallback. A wrong
  "answered" surfaces as `PlanDiverged` when the node runs; the entry is then
  asked directly from that point on and `Session` reruns the forward.
- `toFloat32` on a weight handle reads the backend directly and does not end
  the segment.
- `adopt` gives caller-owned tensors a stable identity outside the forward's
  numbering, so forwards that take adopted inputs stay guidable.

## Log-mel on the backend

`pipelines/log_mel_graph.zig` builds log-mel features from PCM with backend
entries: framing, pre-emphasis, the window and the DFT are one strided
`conv1d` whose kernels are the windowed cosine and sine rows; `multiply`
squares; a pointwise `conv1d` applies the mel filters with the log guard as
bias; then `primLog`, a transpose to `[frames, mels]` and optional per-feature
normalization. Against the host front end the largest difference is 5e-5.

## Caches and device decisions

- **Caches.** `cacheWrite(cache, values, row, rows, cols)` writes rows into a
  long-lived cache in place. The plan defers it as a node with no result and
  keeps it in order. `cacheAttention(q, k_cache, v_cache, length, ...)`
  attends over the first `length` rows; without a backend entry,
  `ComputeBackend.cacheAttention` slices the live rows and runs cross or
  causal attention. A cache comes into a plan through `adopt`, so the plan
  never owns or frees it. Native, Metal, CUDA and WASM implement
  `cacheWrite` over `copyRows2D`. A decode step of writes and attention is
  then one segment up to its readback.
- **GPT.** `gpt.PlainKvCache` keeps one sequence's per-layer key and value
  rows in plain tensors for batch-1 decode without sinks, sliding windows or
  masks. Attention writes them with `cacheWrite` and reads them with
  `cacheAttention`, which takes grouped key heads (`kv_heads`; native
  kernel). On the one-layer Llama fixture, cached steps match full
  recomputation eagerly and through a plan, with 6 of 9 steps guided. The
  generation pipeline uses it with `ANTFLY_GPT_PLAIN_KV=1` (eager) or `plan`
  (keyed steps, dynamic position). SmolLM2-135M on native CPU generates the
  same 32 greedy tokens as the paged default, at 53.0 tok/s paged, 49.2
  eager plain and 54.2 planned plain. Paged KV through a `KvManager` is
  unchanged and still not plannable.
- **Greedy TDT.** A blank leaves Parakeet's prediction network unchanged,
  so `tdtGreedyWindowed` evaluates the joint network of a window of frames
  (default 8) in one call with one readback. It then walks the window with
  the step loop's rules until a token is emitted. The tokens equal the step
  loop's exactly; dictionary biasing keeps the step loop. On half a minute
  of speech (48 tokens, 94 steps), decode goes from 31.3 ms to 29.4–31.0 ms
  on CUDA and from 97.9 ms to 66–82 ms on the GB10 CPU. Where the backend
  prefers resident inputs, `tdtGreedyDevice` also keeps the LSTM prediction
  network and the joint input on the device. Each window's joint input is
  `e + p` as the bias of an identity linear, exact per element, and a window
  costs one readback. Its tokens equal the step loop's on native and CUDA;
  CUDA decode drops to 28.8 ms.
- **Greedy CTC.** `parakeet.rowArgmax` takes each frame's argmax with the
  backend's `argmaxOp` (native, Metal) inside the plan and reads back T
  indices instead of T x V logits. Collapsing repeats and blanks stays a
  host pass over T integers. CUDA has no `argmaxOp` and keeps the host
  argmax.

## Users

Plans are on by default for the models below; `ANTFLY_INFERENCE_PLAN=0` runs
them eagerly. In the browser, `loadDiarizationBundle` and `loadParakeetBundle`
take `{ plans: false }`.

`plan.Session` holds a model's plan and its rules:

- rerun once after `PlanDiverged`;
- rerun a forward whose frame failed, up to `max_frame_retries`;
- turn the plan off for good after `PlanUnsupportedOp`;
- run one forward through the plan at a time. A forward that finds the plan
  busy runs on the wrapped backend instead of waiting, so a shared model
  (the server's TransNet V2) still serves concurrent requests. Model code
  asks `Session.planned(cb)` which backend its forward got, and touches
  plan-only state only under the plan.

On the shared execution path (`execution/architecture_session.zig`), native
and Metal backends are made per request, so a long-lived `Session` cannot
hold the plan.
- `plan.runOnce` runs one forward through a plan made for it.
- The plans of one model share their recorded call sequences through
  `plan.Guides`, so a model's requests are guided from its second one.
- An architecture runs this way once it is declared plan-safe
  (`plan_safe_architectures`): it keeps no tensor of a request past it, and
  takes its fast paths through rewrites rather than regions.
- `ANTFLY_INFERENCE_PLAN_ARCHITECTURES` adds architectures for trials.
- A forward that needs an entry plans cannot represent runs eagerly, and the
  model's later requests skip the plan.
- **Regions** (`Options.regions`). Converted models see none (`hidden`) and
  take their generic fallbacks. The shared path uses `fallback`: the
  regions the backend has are visible, and calling one marks the forward
  unsupported, so it reruns eagerly with its fast path. An unconverted
  architecture therefore never silently loses a region fast path under a
  plan.

Decisions by region:

| Region | Decision |
|---|---|
| `sequence_encoder.poolNormalize` | Now the top-level `maskedMeanNormalize`; a plan defers it. |
| `vision.unmasked*` | Now the top-level `unmaskedAttention*` entries; a plan defers them. |
| `decoder` slot family (`ensure/applyLinear`, layer norms) | Stays a fallback region. With plan segment frames, planned BERT on Metal without slots is already even with the eager frame-and-slots path, so a rewrite gains nothing measured. |
| `decoder` runtime, `replay`, `speculative`, `audio_execution`, `relative_boundary` | Stay fallback regions: stateful runtimes, host callbacks, or host scalars that drive a loop. |
| `commands`, `plan_segment` | Frame control; the plan executor owns it. |
| `token_selection.encodeLogitsStats`, `sequence_projection.prepareCrossKv`, `window_attention`, `action_scoring`, `audio_attention` | Plan-representable signatures; candidates for the same promotion as their models move onto plans. |
- The resident encoder paths (BERT, ModernBERT, NomicBERT, EmbeddingGemma 2)
  run through `plan.runDetached`. The encoder output is detached back to the
  request's own backend (`PlanCompute.detach`), so the resident handoff to
  projection sessions is unchanged.
- `ANTFLY_INFERENCE_PLAN_STATS=1` logs each per-request plan's counts, and
  the entry a fallback could not represent.

all-MiniLM-L6-v2 run planned (`ANTFLY_INFERENCE_PLAN_ARCHITECTURES=bert`, 32
sentences, release build):

| Backend | Eager | Planned | Embeddings |
|---|---|---|---|
| native | 40–42 ms | 40–41 ms | bit-identical |
| Metal | 80–82 ms | 126–133 ms | within 1e-4 |

On Metal the eager encoder runs in one frame with resident slots. Unframed
plan segments were 55% slower. With plan segment frames, single-request CLI
runs were even with eager (96 ms eager, 97–118 ms planned, warm), within
the noise of a cold process.

Whisper's decoder writes its self cache through `cacheWrite`.
`WhisperNativeDecoder` runs host-read steps as keyed plan forwards over the
preallocated cache, taking it as foreign tensors (`Options.adopt_foreign`),
wherever no dense decoder schedule drives the step: CUDA and WASM. On native
and Metal the dense schedule is already a recorded single-token replay. On
the synthetic decoder, planned steps match eager logits on native and
Metal, and Whisper tiny transcribes identically.

A decode step is one keyed forward per step width, with the KV length as an
input (`PlanCompute.beginDynamic`). The cache position and live length are
dynamic scalars: an operand equal to one enters call signatures as its
slot, and host slices (token and position ids) by length. So a step
follows the plan an earlier step recorded, and a step where an unrelated
operand equals a dynamic value only runs unguided.

Token and position ids are uploaded as an i32 tensor and gathered with
`embeddingLookupTensor` where the backend has it. The upload runs ahead of
the segment, so the step holds no host copy and can be captured. On CUDA,
Whisper tiny guides 8 of its 14 steps and runs 11 segments as graphs with
none declined. Decode takes 49.1–49.8 ms planned against 51.2–51.7 ms eager,
with the same transcript.

| Model | Forwards | Switch |
|---|---|---|
| TransNet V2 (`native_transnetv2.zig`) | one per window length; weights adopted from the backend | `ANTFLY_INFERENCE_PLAN`, `ModelOptions.plan` |
| Nemotron 3 and Sortformer diarization (`native_nemotron3_diarization.zig`, `web/diarization_api.zig`) | `embedPcm` (raw audio) or `embed` per frame count, `stepLogits` per row count | `ANTFLY_INFERENCE_PLAN`, `ANTFLY_DIARIZATION_DEVICE_FRONTEND` |
| Parakeet (`native_parakeet.zig`, `web/parakeet_api.zig`) | `encodePcm`: front end, subsampling and encoder to host hidden states; decoding stays eager | `ANTFLY_INFERENCE_PLAN`, `ANTFLY_PARAKEET_DEVICE_FRONTEND` |

The device front end exists only when plans are on. It then defaults on for
Metal, CUDA and WebGPU and off for the native CPU backend, where the host
front end is faster. If the device front end fails, the forward falls back
to host features with a warning. Parakeet plans are off when section
profiling is on.

On the native CPU backend the Nemotron 3 embedding and step forwards for 96
feature frames are 900 nodes in 4 segments; 15.9 MB of activations fit a
270 KB arena, and the arena serves all 1,509 allocations (19.0 MB) with no
misses. Parakeet 0.6B on a 3 s clip: the arena serves 8,037 allocations
(885 MB) from a 26.9 MB buffer with no misses. `warmCaches` fills its position and convolution caches before a
key's first forward, so that forward records the steady-state calls and the
second is guided. Six test forwards over two keys run in 13 segments.

## Verification

`zig build test-plan` in `zig/pkg/inference`, with `ANTFLY_TRANSNETV2_MODEL`,
`ANTFLY_NEMOTRON3_DIARIZATION_MODEL_DIR` and `ANTFLY_PARAKEET_MODEL_DIR` set
for the model tests. Add `-Dcuda=true` on a CUDA host. `ANTFLY_PLAN_BENCH=1`
adds a timing of the diarization forwards. The browser tests are
`web/test-diarization-webgpu.mjs` and `web/test-parakeet-webgpu.mjs`.

The unit tests cover:

- dead-node removal and fusion (accepted, declined and vetoed);
- recorded optional outcomes and request structs;
- command frames and frame retry, and frames waiting for allocation replay;
- segment hooks, profiling, and plan export and import;
- unsupported entries, and host and device layout placement.

On the native CPU backend, plan output matches eager bit for bit. From
host features the planned Parakeet encoder is bit-identical to eager. From
raw audio its hidden states differ by at most 4.9e-6 and the transcript is
the same. Raw-audio diarization embeddings differ by at most 1.4e-4, with no
change in thresholded speaker activity.

On devices, against native eager:

| Backend | Nemotron 3 | Sortformer | Parakeet | TransNet V2 |
|---|---|---|---|---|
| Metal (Apple silicon) | 0/6400 decisions differ | 0/3200 | same transcript | max diff ≤ 4e-7 |
| CUDA (GB10) | 0/6400 | 0/3200 | same transcript, hidden max diff 4.8e-6 | max diff 4.2e-7 |
| WebGPU (Chrome, Apple silicon) | 100% of frames agree | — | same transcript | — |

On CUDA, once a forward replays its allocations (Nemotron 3 from the 800-frame
bench, the others from the parity tests):

| Model | Segments as CUDA graphs | Declined |
|---|---|---|
| Nemotron 3 | 20 of 24 | none |
| Sortformer | 19 of 63 | none |
| Parakeet | 75 of 156 | none |

The Nemotron 3 embed and step forwards over 800 frames, best of 8, release
builds:

| Backend | Eager | Plan |
|---|---|---|
| Metal | 103–105 ms | 13.5–13.7 ms with segment frames; 105 ms unframed |
| CUDA | 41.7 ms | 41.8 ms with graphs, 42.0 ms without |

Frames don't raise peak memory. The process peak footprint with frames on
and off: Nemotron 3 bench, 687–693 MB either way; Parakeet encoder, 2.82 GB
either way.

On Metal, keyed forwards are framed whether or not they are guided. A
backend with forward hooks (CUDA) frames only forwards that replay their
device allocations. Unkeyed plans are never framed, since a refused frame
could not be rerun.

On Metal, eager execution pays a command buffer per operation; a framed
segment encodes all of its operations into one, which is where the 7.6x
comes from. On CUDA these forwards are large enough that kernel launches
don't dominate, so graphs gain little.

Parakeet on WebGPU, on a warm second request: rtf 0.046 eager and 0.045–0.046
planned. A first request is faster planned: rtf 0.070–0.083 against
0.12–0.17.

On host backends the gain is memory:

- Nemotron 3: 15.9 MB of activations fit a 270 KB arena.
- Parakeet: 885 MB of allocations are served from a 26.9 MB buffer.

## Not done

- **Decoders.** GPT and the Gemma family don't run through plans yet.
  Whisper's decoder does where no dense schedule drives it. The pieces are
  in place: cache writes, attention over a cache, device argmax, implicit
  adoption, and per-request plans with shared guides. Each decoder still has
  to be rewritten onto them, its region and `kind()` paths replaced by
  rewrite rules, with the decode step as one keyed forward
  (`beginDynamic`). That replaces `regions.replay` and `regions.decoder`.
- **Graph replay without capture.** Each framed segment is captured again
  and then updates its cached executable. Replaying an executable directly,
  with only the step's inputs changed, would skip the capture.
- **TDT.** With `tdtGreedyDevice` the prediction network and joint input
  stay on the device, and a window of frames costs one readback. What
  remains per emitted token is the prediction network's ~25 small kernels,
  which a captured step graph would collapse.
- **Plan-safe architectures.** None yet on the shared path; each needs its
  region fast paths moved into rewrite rules and its speed checked.
- **Regions.** Entries inside `VTable.regions` are not deferred.
