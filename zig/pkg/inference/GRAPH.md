# Graph IR

Antfly inference's graph IR is an XLA-inspired trace-once/cache/replay system for ML inference and training. Models are traced into a DAG of operations, optimized through compiler passes, and executed through backend-agnostic interpreters.

## Related Docs

These docs describe one runtime architecture from different layers:

- this file: generic graph IR, graph runtime, partitioning,
  compiled backend attachment, and memory planning.
- [GGML.md](GGML.md): GGUF/GGML format compatibility and the ggml execution
  shape Antfly inference uses as a reference for packed quantized kernels.
- [METAL.md](METAL.md): the concrete pure-Metal backend plan, including
  backend-owned KV, quantized matmul, command planning, and scratch/frame
  lifetime.

## Architecture

```
trace → Pipeline.default(fold, fuse, cse) → cache → interpreter.execute()
```

1. **Tracing**: Model forward pass runs against `TracingCompute`, recording ops into a DAG (`lib/ml/src/graph/graph.zig`). Each node stores an `OpCode` (primitive or fused), input edges, output shape, and optional attributes.
2. **Optimization**: Compiler passes transform the graph before execution.
3. **Caching**: `src/graph/cache.zig` stores optimized graphs in an LRU cache (32 entries) keyed by `(config_hash, batch, seq_len, attention_mode)`. Weight tensors and reachability analysis are materialized on first execution and cached alongside the graph.
4. **Execution**: `src/graph/interpreter.zig` walks the DAG in topological order, dispatching each node to a `ComputeBackend` (BLAS, Metal, etc.). Intermediate tensors are freed based on precomputed last-use analysis.

## Generic Static Graph Runtime

The long-term execution model is a generic static graph runtime. ONNX is only
one frontend that can produce `ml.graph.Graph`; it should not own a separate
runtime architecture.

The intended flow is:

```
frontend/importer → ml.graph.Graph → graph.Runtime → backend executors
```

Examples:

```
ONNX file     → ml.graph.Graph → graph.Runtime → native / Metal / PJRT executors
traced model  → ml.graph.Graph → graph.Runtime → native / Metal / PJRT executors
debug capture → ml.graph.Graph → graph.Runtime → selected backend policy
```

The generic runtime should own:

- execution strategy selection
- shape and liveness analysis
- backend capability selection
- graph partitioning
- compiled executor attachment
- persistent constant/weight residency
- memory planning for intermediate tensors
- request input import and final output export

The runtime should support these strategies:

- `interpreter`: execute the whole graph through `interpreter.zig` and one `ComputeBackend`.
- `partitioned`: execute a capability-partitioned graph through `multi_executor.zig`, using eager backend ops unless a partition has an attached executor.
- `compiled_preferred`: attach compiled executors where possible and fall back to host partitions for unsupported islands.
- `compiled_required`: require one backend to own all compute partitions, otherwise fail instead of silently falling back.

CLI commands that run imported static graphs should expose this with
`--graph-runtime interpreter|partitioned|compiled|compiled-required`. The
environment variables `ANTFLY_INFERENCE_GRAPH_RUNTIME` and `ANTFLY_INFERENCE_ONNX_GRAPH_RUNTIME`
are compatibility/default fallbacks, not the primary user control surface.

This makes the layering:

- frontend/importer layer: ONNX import, traced generation graphs, debug captures
- graph runtime layer: planning, partitioning, liveness, memory, execution policy
- backend graph executor layer: native interpreter, Metal partition executor, PJRT partition executor
- backend kernel/runtime layer: raw Metal kernels, native kernels, CUDA kernels, PJRT

`ModelRuntime` remains a higher-level model/session runtime. It is still needed
for decoder state, KV cache ownership, sampling, and phase-aware prefill/decode
packages. It should use the generic graph runtime when a model phase is best
represented as a static graph, but it should not be the only compiled graph
execution path.

For decoder serving, the intended layering is:

- graph IR expresses reusable structural operations and static phase graphs
- `ModelRuntime` owns stateful generation policy, KV mutation, token IO, and
  phase selection
- backend runtimes such as Metal own native buffers, packed weights, command
  submission, scratch lifetime, and device-specific kernels

This keeps backend-specific optimizations below the runtime boundary without
turning a backend helper into a second model executor.

The generic runtime seam lives in `src/execution/graph_runtime.zig`.
`ImportedOnnxSession` is one caller of that runtime, not the owner of a separate
ONNX-specific execution architecture.

`.onnx` loads always go through Antfly inference's imported graph runtime; there
is no external ONNX Runtime binding. When a CLI/API path sets `--graph-runtime`,
`ModelManager` preserves that strategy through per-backend session-manager
clones, so sidecar phases use the same runtime selection as the main model.

The stable public API remains `Session.run`, which returns host `Tensor` values.
Imported graph sessions now also expose an internal resident extension:
`runResident` returns backend-owned `CT` outputs, and `runResidentInputs` accepts
compatible backend-owned `CT` inputs. The embedding pipeline uses this for
ClipClap-style encoder/projection sidecars: text keeps encoder output resident
through masked mean pooling and projection, while image/audio keep encoder
outputs resident through CLS selection and projection. The encoder output no
longer needs to be exported to host and re-imported for projection on the native
graph path. The response boundary still exports the final embedding.

Imported ONNX sessions now use a ref-counted backend context. When a loaded
model opens sidecar sessions for compatible ONNX phases, those sidecars retain
the main session's context. This makes resident value passing safe for GPU
backends too: `runResidentInputs` still requires exact backend identity, but
Metal sidecars can satisfy that requirement by sharing the same backend
context instead of constructing independent contexts. Long term, broader
multimodal fusion should build on this shared-context model rather than
weakening resident tensor validation.

Backend-neutral model-serving contracts live in
`src/graph/backend_contracts.zig`. That file is the landing zone for request
shapes such as decoder layers, attention contexts, KV views, and decode batch
metadata. Concrete backend objects, device buffers, kernels, command buffers,
and API bridges stay in backend-specific modules.

### Metal-Resident Graph Execution

For Metal, the target is not "the eager interpreter using a Metal
`ComputeBackend`". The target is a compiled/static graph executor that can keep
the graph resident on Metal:

- upload constants and weights once when the runtime is created
- upload request inputs once per call
- execute supported graph partitions as Metal kernels
- represent reshape/transpose/view-compatible ops as metadata when possible
- keep intermediates in planned Metal buffers
- reuse scratch buffers from a liveness-based memory plan
- batch command submission per partition or whole run
- download only requested graph outputs

Unsupported ops should become explicit fallback islands:

```
Metal partition → transfer to native → native fallback partition → transfer back to Metal
```

That fallback is acceptable as an incremental path, but the goal for models like
CLIPCLAP is to shrink fallback islands to zero. The minimum useful Metal graph
coverage for that path is:

- dense `MatMul` / `Gemm` / linear without host materialization
- elementwise arithmetic
- metadata/view shape ops
- `LayerNorm`
- `Softmax`
- attention fusion after primitive correctness is proven
- CLAP audio frontend ops, including convolution/FFT-related paths

The current eager `MetalCompute` backend still preserves host-backed behavior
by default because existing unit tests and decoder fallbacks depend on it.
`ANTFLY_INFERENCE_METAL_UPLOAD_FLOAT32_INPUTS=1` is an explicit experiment knob for
runtime-input upload at `fromFloat32Shape`; it should eventually move behind a
graph-runtime policy rather than remaining a backend-wide environment flag.

For coverage diagnostics, the partition reporter can plan for one backend while
the process executes with another. This is the safe way to inspect Metal graph
coverage on machines or shells where constructing a Metal backend is unavailable
or risky:

```sh
ANTFLY_INFERENCE_GRAPH_PARTITION_REPORT=1 \
ANTFLY_INFERENCE_GRAPH_PARTITION_REPORT_TARGET=metal \
antfly inference embed ~/.antfly/inference/models/antflydb/clipclap \
  --backend native --graph-runtime partitioned --text "hello world"
```

The report includes target/fallback node totals plus aggregated
`fallback_ops` and `metal_host_assisted_ops`. Missing-op work should be driven
from those aggregates, not from one failing runtime trace. Set
`ANTFLY_INFERENCE_GRAPH_PARTITION_REPORT_PARTS=1` only when the per-partition rows are
needed.

Benchmark and CI runs that validate resident graph paths should fail closed
instead of silently accepting slow partitions. Use
`ANTFLY_INFERENCE_GRAPH_RUNTIME_FAIL_CLOSED=1` to reject both native compute fallback
partitions and Metal host-assisted target ops. The narrower gates are
`ANTFLY_INFERENCE_GRAPH_RUNTIME_REQUIRE_NO_FALLBACK=1` and
`ANTFLY_INFERENCE_GRAPH_RUNTIME_REQUIRE_NO_HOST_ASSISTED=1`; compatibility aliases
`ANTFLY_INFERENCE_GRAPH_PARTITION_FAIL_CLOSED=1`,
`ANTFLY_INFERENCE_GRAPH_PARTITION_TARGET_REQUIRED=1`, and
`ANTFLY_INFERENCE_GRAPH_RUNTIME_FAIL_ON_FALLBACK=1` are also accepted. Parameter- and
constant-only host partitions are allowed by the fallback gate because they do
not represent compute fallback.

For CLIPCLAP-style imported graphs, Metal planning now treats parameters,
constants, and runtime inputs as uploadable static/runtime residency sources.
That keeps text, image, audio, and projection sidecars as single Metal
partitions in the planner. Remaining `metal_host_assisted_ops` are real kernel
residency gaps: the graph no longer has native fallback islands, but several
accepted ops still execute through host-assisted Metal backend implementations
until their native Metal kernels are completed.

Native CLIP/CLAP CPU model comparisons use the checked-in synthetic end-to-end
benchmark. The matrix mode follows the embedding measurement contract batches:
text runs `1/4/16/32`, image and audio run `1/4/16`. `--compare-quant` emits a
dense baseline row and a quantized candidate row for each target/batch pair.

```sh
zig build bench-clipclap-native -Dmetal=false -- \
  --matrix --compare-quant --quant q5_k --warmup-iters 3 --measure-iters 15 \
  --format csv
```

CSV rows include `warmup_ms`, `avg_ms`, `p50_ms`, `p95_ms`, `min_ms`,
`max_ms`, `throughput_embeddings_s`, and native quant dispatch counters when
the build is run with `-Denable-native-quant-dispatch-stats=true`. The same
stats build also emits phase timing for native quant diagnosis:
`q8k_alloc_ms`, `q8k_quant_ms`, `q4q5_compute_ms`,
`q4q5_pair_compute_ms`, `q4q5_triple_compute_ms`, `dequant_fetch_ms`, and
`dequant_sgemm_compute_ms`. Use small layer counts such as
`--clip-text-layers 1 --clip-vision-layers 1 --clap-layers 1` only for smoke
checks; promotion gates should use representative model dimensions.

```sh
zig build bench-clipclap-native -Denable-native-quant-dispatch-stats=true \
  -Dmetal=false -- \
  --target clip_text --batch 1 --clip-text-layers 1 --quant q5_k \
  --warmup-iters 1 --measure-iters 5 --format csv
```

For direct-quant-vs-cached-dequant diagnosis without shelling out twice, use
`--compare-dispatch`. It forces the CLIP/CLAP quant dispatch policy first to
direct quant and then to cached dequant-SGEMM in the same benchmark process, so
the rows share the same synthetic model dimensions and random seed.

```sh
zig build bench-clipclap-native -Denable-native-quant-dispatch-stats=true \
  -Dmetal=false -- \
  --target clip_text --batch 1 --clip-text-layers 1 --quant q5_k \
  --compare-dispatch --warmup-iters 1 --measure-iters 5 --format csv
```

The lower-level exact-shape probe covers CLIP text, CLAP text, CLIP vision, and
CLAP audio-stage matrix sizes. It prints direct quant and cached
dense-dequant-plus-SGEMM timings for each supported quant/shape pair and skips
K-block formats whose block width does not divide the candidate input width.

```sh
zig build bench-clipclap-kernels -Dmetal=false -- \
  --only-clipclap-quant-policy --warmup-iters 1 --measure-iters 5
```

Native graph/runtime execution now covers the measured GLiNER2 and CLIP/CLAP
encoder paths through planned native operator dispatch, including the GLiNER2
DeBERTa encoder plus head and CLIP/CLAP text, image, and audio graph paths.
Strict no-interpreter-fallback runs are the validation gate for covered encoder
paths. Native quant production policy lives in [NATIVE.md](NATIVE.md); GGUF
format and prepared-layout coverage lives in [GGML.md](GGML.md).

`bench-clipclap-kernels --only-clipclap-quant-policy` also prints
`clipclapDirectVariants` rows for supported Q4_K/Q5_K single-projection shapes.
These compare default direct against panel8 MR4, panel16 MR4/MR2, and cached
dequant-SGEMM. Q/K/V-specific sweeps stay isolated behind
`--only-packed-qkv`, `--only-clipclap-audio-quant`, or
`--include-direct-variants` so default benchmark modes remain comparable.

## Op System

Defined in `lib/ml/src/graph/node.zig`:

- **Primitive ops** (~30): elementwise unary/binary (add, mul, exp, sqrt, ...), reductions, reshape, transpose, gather, scatter, dot_general, conv, dtype conversion. These are the atoms that autodiff operates on.
- **Fused ops** (~40): linear variants, activations (gelu, silu, relu), rms_norm, attention, RoPE, MoE routing, softmax, argmax. Each fused op carries a `vjp_alternate` pointer to its primitive decomposition for gradient computation.

The builder API (`lib/ml/src/graph/builder.zig`) provides both levels. Fused ops are what model architectures emit; primitives are what autodiff and lowering produce.

## Compiler Passes

All in `lib/ml/src/graph/passes/`:

| Pass | File | What it does |
|------|------|-------------|
| Constant Folding | `const_fold.zig` | Evaluates pure-constant subexpressions on CPU at compile time |
| Fusion | `fuse.zig` | Pattern rewrites (identity elim, double-negation, inverse transpose) and multi-node fusion (QKV linear pair fusion) |
| CSE | `cse.zig` | Hashes `(opcode, attributes, resolved_inputs)`, deduplicates identical nodes |
| DCE | `dce.zig` | Backward walk from outputs, removes unreachable nodes, renumbers IDs |
| Memory Planning | `memory.zig` | Liveness intervals + greedy interval-coloring for buffer slot reuse |
| Pipeline | `pipeline.zig` | Composable pass sequences. `default` = fold → fuse → cse. `cleanup` = dce only |

## Execution Backends

Antfly inference now treats graph execution as two layers:

- **Host backends**: own the baseline tensor runtime and can execute the whole graph through the interpreter.
- **Compiled graph backends**: optionally compile all or part of the graph into backend-specific artifacts/executors.

### Host backends

The `ComputeBackend` vtable (`src/ops/ops.zig`) abstracts tensor operations. Host backends implement fused ops for inference and optional primitive ops for training:

- **BLAS / native** (`src/ops/native_compute.zig`, `src/ops/native_compute.zig`): CPU backend using Accelerate/OpenBLAS and native helpers. Supports quantized weight formats (Q2_K through Q8_K, Q4_0, Q5_0).
- **Metal** (`src/ops/metal_compute.zig`): Apple GPU backend via Metal C API. Fused ops only (training primitives not yet implemented).

### Compiled graph backends

Compiled backends are registered under `src/graph/` and selected through the graph layer rather than generation-specific special cases:

- **PJRT / XLA** (`src/graph/compiled_pjrt.zig`)
- **Metal** whole-model executor (`src/graph/compiled_metal.zig`)
- **WebGPU** partitions in WASM builds (`src/graph/compiled_webgpu.zig`)

The shared interface lives in:

- `src/graph/compiled_backend.zig`
- `src/graph/compiled_registry.zig`
- `src/graph/execution.zig`

## Backend Partitioning

`src/graph/partition.zig` splits graphs across backends via capability declarations. Each compiled backend advertises:

- capability filter
- attach policy
- profitability / compile policy

The partitioner assigns maximal subgraphs to the highest-priority capable backend, with the selected host backend as the universal fallback.

Partitions track cross-partition edges (`external_inputs`) so the executor can transfer tensors between backends at partition boundaries.

This is useful for:

- experimental partitioned execution
- multi-device placement
- bounded compiled artifacts

It is not the intended final serving architecture for single-device decoder inference when it produces many small backend islands.

## Graph Cache Integration

The generation pipeline (`src/pipelines/generation.zig:graphForward`) uses caching to eliminate tracing overhead in autoregressive decode loops:

1. Build cache key from `(config_hash, batch=1, seq_len=1, mode=paged_decode)`
2. On miss: trace, optimize, cache
3. On hit: reuse graph, skip tracing and optimization entirely
4. Weight tensors and reachability analysis are computed once on first execution

This means the decode loop (which runs hundreds of times per generation) only pays tracing + optimization cost once.

Whole-model compiled execution has two lifetime layers in the same cache:

- `CacheEntry` owns shape-specific compiled executors for the traced graph shape.
- `GraphCache` can own a session-level `ModelRuntime`, so prefill and decode can share cache/KV state when the backend runtime is not just host-assisted input materialization.

## Offline Artifact Workflow

Compiled graph backends can now be materialized as offline artifacts rather than only through inline compilation.

CLI surface (`compile-artifact` and `run-artifact` are development commands in
an all-architecture `antfly-inference-dev` build, not the shipped `antfly` CLI):

- `antfly-inference-dev compile-artifact <model-dir> <prompt> ...`
- `antfly-inference-dev run-artifact <artifact> <prompt> ...`
- `antfly-inference-dev run-artifact <artifact> --validate`
- `antfly inference generate ... --artifact-dir <path>`

Core files:

- `src/compiled_artifact.zig`: sidecar manifest format and lookup
- `src/native_compile.zig`: graph tracing + artifact export
- `src/native_run_artifact.zig`: validation and exact-shape execution

Artifact sidecars (`*.antfly.json`) are termite-specific metadata. They record:

- backend
- artifact kind
- source model directory
- traced `seq_len`
- traced `query_seq_len`
- attention mode
- backend-specific metadata needed to run the artifact safely

This sidecar is required because the artifact file itself (`.hlo`, `.pjrt_exec`) does not carry enough information for antfly inference to know whether it matches a particular generation request.

Offline artifacts are currently exact shape buckets. A different prompt can use an existing artifact only when the rendered/tokenized prompt matches the artifact's recorded `seq_len`, `query_seq_len`, attention mode, and ABI. A prompt with a different token count needs a separate artifact or future dynamic/bucketed-shape support.

For PJRT whole-graph artifacts, `run-artifact --compare-host` compares artifact outputs against traced native graph captures for the same rendered prompt shape. The compare summary includes top-1 agreement plus last-logit and graph-output diffs, so a "sensible output" smoke test can be upgraded into an exact-shape correctness check.

### Artifact memory admission

Offline generation, draft models, tokenizer assets, and artifact execution share
one invocation ledger. Explicit host, backend, combined, KV, and scratch caps
apply across its CPU and GPU work. A request exceeding a cap rejects before
provider construction; temporary occupancy remains retryable.

PJRT execution requires a load-only executable exported with a versioned
`pjrt_memory_plan`. Export records compiler residency/workspace statistics and
SHA-256 identities for both executable bytes and the provider library. Re-export
legacy executables after upgrading, and re-export when changing the provider.
HLO export and `--validate` inspection remain available; managed execution of
HLO or unprofiled executables returns `UnsupportedPjrtFeature` because compiling
unknown native code cannot be admitted from encoded file size.

The loader admits host serialized staging, host upload/download conversions,
and the compiler footprint before initializing PJRT or creating a client. It reads
executable bytes once, verifies
both identities, deserializes the same buffer, and checks loaded statistics
against the profile without increasing its lease. Staging allows an input copy
and a provider copy; the input is freed after load, and the provider copy stays
charged until client destruction. Profiles describe provider-reported compiled
memory, not an OS isolation boundary for arbitrary third-party plugin code.

This loader supports CPU and CUDA profiles. CUDA uses the first visible device, checks
its physical capacity before client creation, and configures a bounded BFC pool
with default-pool preallocation and extra transfer staging disabled. A separate
2 MiB collective pool is explicitly charged; zero would select OpenXLA's
unbounded automatic collective capacity. Code residency remains outside the
allocator capacity. Both pools' alignment/fragmentation headroom is charged.
Unified CUDA devices
share the host envelope. Other providers must supply an admission contract before
this loader can execute their artifacts.

CLI generation uses one artifact execution path for both single-token and
multi-token requests. It encodes the prompt once, preserving BOS and thinking
options, and uses the same admission layer for prefill and every loaded decode
variant. Resident code is summed, while arguments and KV/scratch
share their largest phase envelope. Inputs load one at a time, each verified
before deserialization; serialized staging is bounded by retained provider
copies plus the largest input. The executor owns the client and leases until
all runtimes and executable handles close. Cached runtimes retain their executor,
client, graph metadata, and accounting domain across graph-cache eviction.
Unsupported HLO or unprofiled caches
are skipped during automatic lookup so they cannot mask a profiled executable.

Managed CLI generation loads only the contiguous decode variants needed by the
requested token count. Its prefill keeps the exact prompt shape, including under
memory pressure; admission does not reduce it to a different artifact bucket.
The native graph keeps KV page geometry without allocating duplicate CPU KV
storage: the managed executable owns and admits that storage.

Managed requests select complete contiguous prefill/decode chains before
constructing the provider. Mode preference applies only among compatible chains
that cover the requested token count, so incomplete embedded packages cannot
hide complete input-parameter packages or standalone chains. Selection caches
request-relevant sidecar metadata, checks executable availability without reading
its bytes, and passes the parsed manifests directly to the admitted loader.
Raw package/sidecar reads, parser arenas, catalog indexes, and selected manifest
copies acquire host admission before allocating and remain charged until freed.
File reads use the opened descriptor's exact size, avoiding geometric growth
peaks; file growth or truncation during the read is rejected. Temporary metadata
uses a reclaiming allocator even when the request allocator is an arena. Explicit
path-based loaders and `run-artifact` use the same accounting, sharing the
invocation domain with tokenizer and executable residency.
Executor-owned graph copies, shapes, binding names, and variant structures use
an admission allocator retained through the last runtime's destruction. Package
bookkeeping is admitted before allocation. Every metadata allocation consumes
physical headroom, including small parser allocations: a bounded pending-credit
batch amortizes OS probes, with an exact-size fallback under pressure. Unused
headroom is returned before handing off construction and after loading; frees
return only residency credit from their own pressure epoch.
Construction admission uses the manager's pressure/reclamation path, including
optional host caches, while retaining batched OS probes. Escaped metadata owners
detach the borrowed manager and derive accounting lifetimes from retained owners.
Loading admits and preallocates each runtime slot for the largest phase's
semantic KV set. Slots borrow immutable executor binding names and identify entries by
(layer, kind), so phase-specific aliases do not copy names or grow the cache on
every token. Runtime creation remains valid after manager shutdown.

Standalone selection streams a compact request header for large sidecars,
skipping shape/binding arrays and unknown fields without retaining their values.
Unrelated artifacts cannot exhaust the request's metadata budget. Matching files
still undergo full admitted parsing, compatibility checks, and identity checks;
inspection is only a filter and does not authorize execution.
The loader still verifies executable/provider identity and loaded statistics;
identity or deserialization failures do not trigger another candidate.

A prefill-only executable never doubles as a decode executable,
even for a one-token prompt. Standalone lookup prefers profiled embedded
parameters, then profiled external inputs, and rejects duplicate matches within
the selected mode.

Managed packages reserve `Context.runtime_capacity` independent execution slots
(default one) before client construction. Each slot includes its own arguments,
KV, scratch, and host transfer envelope; code, graph metadata, and serialized
provider copies are charged once. Runtime creation borrows a slot atomically and
returns temporary-unavailability when all slots are occupied. Destruction frees
retained KV before returning the slot; failed runtime allocation returns it too.
PJRT prefill starts a fresh sequence and releases prior retained KV inside the
runtime before allocating replacement outputs. This bound holds for direct
runtime reuse, including an allocation failure followed by retry. Host output
bookkeeping is allocated before native execution; execution errors destroy all
returned native outputs and completion events before an execution slot can be
returned.
Capacity cannot grow beyond CUDA's already admitted fixed pool. Callers needing
concurrent runtimes set the capacity when loading the executor, allowing full
workspace concurrency without duplicating immutable executable residency.

Managed CLI XLA generation defaults to whole-model load-only execution. Inline
compilation, explicit partitioned generation, and speculative/multimodal XLA
routes have no bounded compiler contract and return an unsupported-feature error;
compile executable artifacts explicitly first. The `run-artifact` command still
supports profiled partition executables. A missing matching executable reports
`PjrtLoadOnlyArtifactsRequired` instead of falling back to unadmitted compilation.

Bounded CUDA clients reject nonempty `XLA_FLAGS`, enabled
`XLA_PJRT_GPU_HOST_MEMORY_PREALLOCATE`, and enabled `TF_FORCE_UNIFIED_MEMORY`
before provider initialization. These process-wide policies can override the
allocator capacity or preallocate host memory independently of Client_Create.
CPU profiles are unaffected by these CUDA restrictions.

Full recomputation reserves no host KV. Native paged partition materialization
owns one host cache. Whole-model tracing retains page geometry without CPU KV
storage; `--compare-host` acquires one reference cache and frees it before PJRT
execution.

### Debug Artifacts

Node-level artifacts are now part of the correctness workflow:

- `--node-index N --node-closure` exports the dependency cone for one traced node.

Closure artifacts must preserve the same runtime ABI as the full graph for stateful attention. In particular, skip-KV/shared-KV `fused_gqa_causal_attention` K/V inputs are runtime cache inputs, not compile-time constants. Walking through those placeholder nodes creates false diffs in dependency-closed artifacts, so closure selection leaves them as external inputs and export keeps them materialized through the artifact input ABI.

## Key Files

| File | Purpose |
|------|---------|
| `lib/ml/src/graph/graph.zig` | Core DAG: nodes, outputs, parameters, constant pool, string table |
| `lib/ml/src/graph/node.zig` | OpCode definitions, PrimitiveOp, FusedOp, attribute structs |
| `lib/ml/src/graph/builder.zig` | High-level graph construction (fused + primitive ops) |
| `lib/ml/src/graph/shape.zig` | Shape, DType, ShapeConstraint (fixed/bounded/enumerated) |
| `lib/ml/src/graph/lower.zig` | Lowers fused ops to primitives via vjp_alternate |
| `lib/ml/src/graph/autodiff.zig` | Reverse-mode AD with ~25 VJP rules |
| `lib/ml/src/graph/passes/` | Compiler passes (see table above) |
| `src/graph/interpreter.zig` | Eager DAG executor, dispatches to ComputeBackend |
| `src/graph/cache.zig` | LRU graph compilation cache |
| `src/graph/partition.zig` | Capability-based backend partitioning |
| `src/graph/compiled_backend.zig` | Shared compiled-backend interface |
| `src/graph/compiled_registry.zig` | Compiled-backend registration |
| `src/graph/execution.zig` | Graph execution orchestration |
| `src/compiled_artifact.zig` | Offline artifact manifest and lookup |
| `src/native_compile.zig` | Offline artifact compiler CLI |
| `src/native_run_artifact.zig` | Offline artifact runner / validator CLI |
| `src/ops/ops.zig` | ComputeBackend vtable definition |
| `src/ops/native_compute.zig` | Native CPU backend implementation |
| `src/pipelines/generation.zig` | Generation pipeline with graph caching |

## Decisions

These are the current graph/backend architecture decisions:

1. Host backends and compiled backends are different layers.
   - `native` / `metal` are host execution backends.
   - `pjrt` is a compiled graph backend.

2. Compiled backends should move toward offline compile + load-only runtime.
   - Request-path inline compilation is acceptable for experimentation and bounded partition artifacts.
   - It is not the target architecture for large decoder-serving backends.

3. Single-device decoder inference should prefer coarse ownership.
   - Many small compiled islands create boundary overhead and duplicate residency.
   - Reusable bounded artifacts are a stepping stone, not the destination.
   - The target architecture is whole-model compiled execution or very coarse block ownership.

4. Whole-model compiled backends need backend-native residency.
   - Keeping both full host weights and full compiled-backend weights live is the wrong steady-state architecture.

5. Shape-specific artifacts and manifests are first-class.
   - Compiled execution is shape-bucketed, not arbitrary per-request compilation.
   - Whole-model compiled execution is phase-aware: a model package can contain distinct prefill and decode entrypoints instead of forcing one graph artifact ABI to serve both phases.
   - The package manifest is the primary whole-model artifact surface; raw per-artifact sidecars are an implementation detail and fallback path.
   - Prefill artifacts stay bucketed by prompt/query shape; decode artifacts should use the stable `query_seq_len=1` decoder ABI with `input_ids` plus past/present state.

6. Whole-model vs partitioned attachment is an explicit runtime choice.
   - Compiled backends should be able to distinguish `partitioned` from `whole-model` attachment.
   - This belongs in shared graph/backend orchestration, not backend-specific env flags.

7. Export must not be built on execution tensors long term.
   - The correct export seam is a dedicated weight-export source with shape/dtype metadata and streaming access.
   - `ComputeBackend.getWeight(...)` remains an execution API, not the target architecture for large offline artifact export.
   - Exporters should be able to open a named weight as a stream in a requested target dtype and write it directly into an artifact sink.
   - Quantized sources should stay quantized until the final streaming conversion step instead of being widened into one large dense buffer first.

8. `ModelExecutor` / `ModelRuntime` is the shared, type-erased whole-model runtime surface, distinct from `PartitionExecutor`.
   - Whole-model backends (PJRT) attach a prefill artifact plus an optional decode artifact as one phase-aware executor through this surface.
   - Partitioned execution keeps its own, stricter per-op eligibility rules and remains a separate path from whole-model attachment.

## Plan

Near-term graph/backend work:

1. Make package manifests the default compiled-backend surface.
   - `compile-artifact` should refresh one package index per backend/model/kind family.
   - `generate` and `run-artifact` should prefer package attach/lookup over raw manifest scanning.
   - Backend docs and user-facing examples should point at package manifests first.

2. Keep converging whole-model backends on shared `ModelExecutor` / `ModelRuntime`.
   - PJRT/XLA already attaches whole-model packages through that surface.
   - Compiled backend definitions declare their whole-model runtime strategy explicitly.
   - Partitioned execution remains useful for experimentation, bounded artifacts, and stepping-stone adoption.

3. Keep moving runtime state ownership into the backend.
   - PJRT whole-model packages still need more of the decode path to stop being host-assisted.
   - Long-term whole-model backends should not require steady-state duplicate full-model residency.

4. Finish moving large-model export onto the exporter-facing weight source.
   - Dense native weights should stream at native width when the artifact dtype matches.
   - Quantized GGUF weights should dequantize row-by-row into the artifact sink.
   - Large export estimates and profiling should measure this path directly instead of inferring from execution tensors.

## Current Progress

> **Relocated:** The item-by-item graph/backend progress narrative that previously lived here (56 lines) is preserved verbatim in [docs/design/inference/history/graph-current-progress-history.md](../../../docs/design/inference/history/graph-current-progress-history.md). The durable ModelExecutor/ModelRuntime/PartitionExecutor split it described is decision 8 above.

See also: [MULTIDEVICE.md](MULTIDEVICE.md) for multi-device inference, [FINETUNING.md](finetuning/FINETUNING.md) for training support.

Compiled HLO and serialized PJRT executables are checked against the provider's
native output count before use. Executor loading also verifies native F32 output
types and exact dimensions against the supplied shapes, before publishing a runtime.
A sidecar with a mismatched count, out-of-range input graph reference,
or duplicate semantic ownership of a native output is rejected during loading.
KV identity is `(layer_index, kind)` when a layer is supplied and `(name, kind)`
otherwise. Admitted runtime slots preallocate a semantic hash index alongside
retained entries; KV lookup and replacement require no per-step allocation and
have expected constant cost per binding. Reset clears both entries and the index.

The PJRT wrapper's function slots and executable argument layouts are checked
against an independently vendored upstream C header by `zig/lib/pjrt`'s
`zig build test`. The provider fixture must use the upstream table order; matching
hand-written wrapper and fixture numbers alone do not establish ABI compatibility.

KV selection, shape compatibility, cache capacity, and runtime lookup share the
same identity implementation. Layerless names must match across phases; layered
names may differ. A phase cannot give two outputs ownership of one logical KV
state. Semantic input bindings are canonicalized by input position when cloned.
Execution validates this ordering and traverses sparse bindings alongside inputs
in linear time, without creating an index or copying names on each step.

Logits output positions are resolved once for each phase before publication;
decode phase selection uses binary search over the sorted sequence lengths.
F32 readback queries the provider's host-transfer size rather than physical device
storage, validates element type, logical dimensions, and checked byte count before
allocation, and releases completion events on failures. Whole-model readback also
checks runtime dimensions against the admitted logits shape before slicing.

Each admitted runtime slot also owns its graph-indexed value table and a bounded
bookkeeping arena sized for the largest phase. Argument/output handle lists,
ownership flags, upload shapes, and readback layout metadata use that arena;
only the admitted transfer buffers and returned logits use the request allocator.
Per-token cleanup visits bound inputs rather than scanning the whole graph.
Readback requests explicit untiled row-major host layout for both size discovery
and transfer. Native device padding is charged to device execution memory and
never determines logical host size or retained-KV compatibility. KV matching
checks native F32 type and logical dimensions (with dynamic input dimensions
acting as wildcards). New KV is published only after logits allocation succeeds,
so failed decode readback can retry against the previous cache generation.

Before native execution, an admitted runtime keeps only KV consumed by the
selected phase and rebuilds its semantic index using slot-owned liveness marks.
After successful logits readback/allocation it replaces that input generation
with the new outputs. Historical phase identities cannot accumulate beyond the
admitted per-phase input/output peak. All native Execute inputs are explicitly
non-donatable, including duplicate references to one retained buffer; may-alias
executables cannot consume the old generation needed by a failed decode retry.
The enclosing resource envelope configures unified-device ceilings. Metadata
suballocations reuse that stable policy and retain batched physical-pressure
checks, avoiding a fresh OS limit probe for each parser allocation.

Standalone discovery evaluates parameter modes in priority order. It streams a
compact header before parsing a candidate's shapes or bindings at every file
size, and releases an incomplete mode's catalog before considering fallback.
Lower-priority large sidecars and small JSON files with large metadata expansion
cannot force full parsing while a complete preferred mode is selected. Package
and standalone lookup still share parsed metadata within the active mode;
ambiguity and selected-chain identity/deserialization errors remain errors.
Native upload helpers share one ownership guard for returned buffers and
completion events. Completion failure destroys the buffer that cannot be handed
to the caller. The standalone upload regression checks successful and failed
ownership transfers without suppressing production native-error diagnostics.
