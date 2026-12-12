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

`flush` runs a segment in three passes:

1. Dead nodes. A pure operator whose result was freed unread is dropped, in
   reverse order so its producers go with it.
2. Fusion. `traits.fusion_rules` pairs (`linear`+`relu`, `linear`+`gelu`,
   `linear`+`quickGelu`, `add`+`layerNorm`) run as the fused entry when the
   first result feeds only the second, the backend has the entry, and it does
   not return null.
3. Replay. Nodes run in order; a tensor is freed after its last consumer.

The fusion rules also cover `linear`+`silu`.

Backends take part in three ways:

| Mechanism | Use |
|---|---|
| `Options.frames` | Each segment of two or more live nodes is one command frame of the wrapped backend (`regions.commands`): begin, replay, submit and wait; cancel on failure. `plan.optionsFor(backend)` turns it on for WebGPU and WASM, where a frame only marks where to submit. Metal frames restrict which entries may run inside them, so a Metal model opts in itself. |
| `Options.executor` | `begin_segment`/`end_segment` bracket a segment with something else (a CUDA graph capture); `allow_fusion` vetoes a shared rule. |
| Fused entries | A backend opts into a fusion rule by implementing the fused entry and may decline operands by returning null. |

Frames belong to the executor: the plan backend's `regions.commands` is empty,
so frame calls in architecture code do nothing under a plan.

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

`plan/arena.zig` applies the same placement to host memory. `Arena` is an
allocator that a host backend is built on. On the first guided forward under
a key it records every allocation and free, places them, and from then on
serves the n-th allocation of a forward from its planned offset in one
buffer. An allocation whose size or alignment differs from the record, or
whose slot overlaps a live block, goes to the parent allocator, so a wrong
layout costs speed and never correctness. Allocations that outlive the
forward are not planned. `Session.init` takes the arena; models pass one only
for the native CPU backend.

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

## Users

Plans are opt-in until they pass parity on Metal, CUDA and WebGPU hardware.

`plan.Session` holds a model's plan and its retry rules: rerun once after
`PlanDiverged`, turn the plan off for good after `PlanUnsupportedOp`.

| Model | Forwards | Switch |
|---|---|---|
| TransNet V2 (`native_transnetv2.zig`) | one per window length | `ModelOptions.plan`, `shots --plan` |
| Nemotron 3 and Sortformer diarization (`native_nemotron3_diarization.zig`) | `embedPcm` (raw audio) or `embed` per frame count, `stepLogits` per row count | `ANTFLY_INFERENCE_PLAN=1`, `ANTFLY_DIARIZATION_DEVICE_FRONTEND` |
| Parakeet (`native_parakeet.zig`) | `encodePcm`: front end, subsampling and encoder to host hidden states; decoding stays eager | `ANTFLY_INFERENCE_PLAN=1`, `ANTFLY_PARAKEET_DEVICE_FRONTEND` |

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
for the model tests. The tests
compare plan output with eager output bit for bit on the native CPU backend
for both models, and cover dead-node removal, fusion (accepted, declined and
vetoed), recorded optional outcomes, request structs, command frames, segment
hooks, profiling, plan export and import, unsupported entries and arena
placement. From host features the planned Parakeet encoder is bit-identical
to eager; from raw audio its hidden states differ by at most 4.9e-6 and the
transcript is the same. Raw-audio diarization embeddings differ by at most
1.4e-4 with no change in thresholded speaker activity. Command frames are
tested against a test double, not a device.

## Not done

- No run on Metal, CUDA or WebGPU. Frames on WebGPU and WASM are on by
  default for plan users but have only been exercised through the test double.
  The device log-mel front ends default on for those backends and are
  likewise untested there.
- CUDA replay. CUDA has no command frames; a CUDA graph capture needs stable
  device pointers across forwards. `Options.executor` is the attachment
  point.
- The arena covers host memory only. Device buffers still come from each
  backend's own pools.
- Parakeet decoding (CTC and TDT) is eager: it makes a host decision per
  token.
- Whisper and the other architectures are not converted, and the
  `cb.kind()` checks in the converted encoders remain.
- Entries inside `VTable.regions` are not deferred.
