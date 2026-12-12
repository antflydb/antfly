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
| lazy | tensors, plain values and slices in; `!CT` or `!?CT` out | Becomes a node; slices are copied |
| eager | anything the host reads (readbacks, shapes, non-tensor results) | Ends the segment, runs, wraps result tensors |
| free | `freeTensor` | Records the end of a lifetime |
| unsupported | hidden pointers (request structs, execution control) | Optional entries are absent; required ones return `error.PlanUnsupportedOp` |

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

`Options.executor` is the backend's part:

| Hook | Use |
|---|---|
| `begin_segment(ctx, live_nodes)` / `end_segment(ctx)` | Bracket a segment with a CUDA graph capture, a Metal frame or a WebGPU command batch |
| `allow_fusion(ctx, first, second)` | Veto a shared fusion rule |

## Memory planning

The first forward under a key records when each activation is produced and
released, with sizes from `tensorShape`. `memory.place` assigns arena offsets
by best fit with coalescing. `Stats` reports `total_bytes`, `peak_live_bytes`
and `arena_bytes`. The placement is not yet handed to a backend allocator.

## Users

`native_transnetv2.zig` runs every window through a plan
(`ModelOptions.plan`, default on; `antfly-inference shots --no-plan` turns it
off and the JSON output carries the plan statistics). The model falls back to
eager calls on `error.PlanUnsupportedOp`.

## Verification

`zig build test-plan` in `zig/pkg/inference`. The tests compare plan output
with eager output bit for bit on the native CPU backend, and cover dead-node
removal, fusion (accepted, declined and vetoed), recorded optional outcomes,
segment hooks, unsupported entries and arena placement.

## Not done

- No backend installs `Options.executor`. CUDA graph capture
  (`ops/cuda/graph.zig`), Metal frames (`backends/metal_runtime.zig`) and the
  WebGPU command list (`ops/wasm_compute.zig`) are the intended adapters. Plans
  have only been run on the native CPU backend.
- Arena placement is reported, not applied.
- Backend-specific fusion beyond the veto (new node-sequence rewrites per
  backend).
- Entries that take request structs are unsupported, which covers most
  attention entries. They need a deep-copy rule per request type.
- The Parakeet, Sortformer and Nemotron encoders still call the backend
  directly and branch on `cb.kind()`.
- Plans are not serialized; `Options.capture_listing` gives a text listing.
