# Shared graph execution for fine-tuning

[Issue #2128](https://github.com/antflydb/antfly/issues/2128) connects
[plan execution](plan-execution.md) with graph training. Start with an
existing operator in `ml.graph` whenever it can express the computation.
Keep model dimensions, state and optimizer policy in the trainer. Device
owners implement kernels and provide typed views of resident buffers.

## Planning low-rank adapters across encoder and decoder boundaries

[`ml.graph.training.adapters`](../../../zig/lib/ml/src/graph/adapter_plan.zig)
uses the same `ml.graph.calls.compile` scheduler as inference segments.
A model adapter supplies a list of named matrix bindings, their input and
output widths, their roles and the kind of input available at execution.
The graph contains a vision encoder, a causal decoder, a supervised
readout and the two reverse calls. The requested parameter gradients
are graph roots. Reachability decides which calls survive, including
reverse calls through frozen modules. The compiled program stores compact
source indices and the last consumer of each saved value. Inputs, device
pointers, gradients and optimizer slots belong to the invocation.

| Requested gradients | Input | Calls after pruning |
| --- | --- | --- |
| Head | Frozen features | Readout and head gradients |
| Decoder | Tokens | Decoder, readout supplying a seed, decoder backward |
| Vision | Image and tokens | Vision, decoder, readout, decoder backward, vision backward |
| Decoder and vision | Image and tokens | Same path, with both sets of factor gradients |

The native CUDA head trainer lowers the selected readout mode into
`training.regions.readout`. The frozen projection cache is only legal
at a frozen input boundary. For live inputs, the readout supplies a
cotangent through both the frozen projection and any low-rank residual.
The uncapped FP32 path retains FP32 for that contraction. The existing
softcapped path rounds the seed for the BF16 weight operand.

Inkling 2 CUDA records a decoder tape during prefill. Its all-target trainer
passes the compiled joint plan to `SupervisedSuffix.backward`. That method
runs the reverse part of the plan, zeroes the unsupervised prefix and
publishes the suffix gradient at the selected precision. A missing vision
adjoint fails before the executor touches any gradients.

The [native Qwen4 executor](../../../zig/pkg/inference/src/finetune/qwen4_live.zig)
binds the checkpoint, tokenizer, image layout and model topology. It
follows the compiled region order for both forward and reverse calls.
The Decider CUDA vision trainer also consumes this region plan. Even a
vision-only update needs the decoder input gradient. The decoder can
discard its saved states after transferring that gradient.

Several lowerings share this contract.

* Static graph training and seeded differentiation use
  [ReversePlan](../../../zig/lib/ml/src/graph/reverse_plan.zig). A single
  topological order supports dependency propagation, detached-seed
  validation and reverse traversal. GLiNER and the generic autodiff
  trainers enter through these graph APIs.
* For linear stacks, `training.LayerVjp` specifies where to stop,
  which layers update parameters and which visits own saved states.
  Decider and the BERT and DeBERTa rerankers use this path.
* Dynamic regions record invocation-local adjoints on
  `training.ReverseTape`. The native CUDA tape and the typed Metal
  sequence tape share reverse dispatch. A backend still owns the
  derivative of each operation and the lifetime of its operands.
  For pure, shape-preserving regions, `training.ActivationPolicy`
  selects recording, checkpoint replay or evaluation without recording.
  The CUDA lowering retains the input and one owned output per checkpoint.
  Reverse reuses the same layer function, binds the output cotangent and
  runs a private tape. Boundary gradients are allocated before the local
  workspace mark. Local gradient buffers cannot escape through the parent
  free list when the region rewinds.
* `training.LowRank` schedules both forward products and the four
  adjoint products. The CUDA tape shares an immutable FP32 input
  across projections on the same tape. Each projection saves its
  own rank values. Frozen projections round the operand to BF16 on
  the CUDA stream. Both branches accumulate into device gradient rows.
* `training.Attention.Grouped` binds token-major queries and grouped
  keys and values. The CUDA tape evaluates scores, softmax and context,
  then follows `Attention.backward(.saved)`. The two transposed
  contractions own the complete KV group reduction. P stays live across
  both passes. The softmax VJP overwrites dP only after dV consumes P.
  The same plan handles masked decoder and unmasked vision attention.
  In the ordered FP32 schedule, scores use a chain of fused multiply-adds.
  The softmax scales before subtracting the maximum and sums in key order.
  Value contractions round products before adding. The softmax adjoint
  uses the dot product of the saved context and its incoming gradient.
* `training.RoutedFeedForward` groups active experts and orders
  gather, expansion, activation, projection and reduction in both
  directions. The planner validates the grouping before a device
  kernel indexes it. The backend owns the buffers and contraction
  precision. The device schedule computes a bound on the number of
  eight-route groups. On SM120/121, CUDA sorts selected routes by
  expert and preserves token order within each expert. A device count
  masks unused groups. Forward and backward reuse the order, inverse
  reduction slots and packed weight addresses. Other CUDA targets
  publish selected IDs for host grouping and use the cuBLAS schedule.
  Neither path transfers the expert activations or their adjoints.
* `training.regions.deltaCore` splits the recurrent region at the
  raw scan output. Backward reads the saved convolution, gates and
  innovation residual. A caller with fused output normalization can
  use `training.regions.delta` instead. The frozen vocabulary region
  supplies a mean loss seed without a trainable head.
* Qwen4 binds these programs to the live decoder and vision graph.
  `training.Update` orders the loss, gradient norm, clipping and
  optimizer step. For a single resident batch, `executeResident` passes a
  device validation result from reduction to publication. CUDA reduces
  contiguous factor pairs in 65,536-element chunks, combines the rounded
  factor norms in FP64 and counts active factors on device. A negative
  scale rejects the entire update on nonfinite loss or gradient. The
  slot lowering fuses clipping with AdamW after checking the gradient's
  last use. The only training read is a 32-byte report after publication
  on SM120/121. Gemma vocabulary training uses the readout lowering.

The CUDA tape borrows projection outputs, saved intermediates and
adjoints from invocation-scoped device storage. A slice aliases both
the value and gradient at the same offset. Every adjoint accumulates
into the destination so a sibling path can contribute independently.
The first contribution allocates and clears the entire gradient,
including any prefix or suffix outside the contributing view.
`ReverseTape.saveResult` retires that gradient after the producer's
reverse operation consumes it. Views and in-place operations use
`save` to leave retirement to the owner. CUDA reuses the smallest
available buffer that fits, with all reads and clears on one stream.
Scratch is ordered on the same stream. The executor drains outstanding
copies on success and error before rewinding storage and releasing the
input arena. Host reads within the tape are counted, including scoring.

There is no Python execution dependency in these paths. See the
[Qwen4 qualification](../../../zig/pkg/inference/scripts/qwen4/training.md#decoder-and-multimodal-lora-qualification)
for coverage, host/device boundaries and differences after merging.

## Recording a differentiable forward

Use a fresh `TracingCompute` with a weight manifest or resolver. Bind runtime
inputs by name and shape, keeping each returned node ID. Implement
`forwardLoss(self, cb: *const ComputeBackend) !CT` with a scalar result.
Obtain runtime inputs with `TracingCompute.namedRuntimeInput` and release
intermediates using the supplied backend. Pass the tracer, shape key,
optional model-owned guides, forward and trainable parameter names to
`CompiledTrainSession.initRecorded`. Use explicit trainable names to exclude
inputs from differentiation. See the two-binding regression in
`src/graph/training.zig`.

Three entry points use the same recorder.

* A scalar model supplies `forwardLoss` to `CompiledTrainSession.initRecorded`.
* A model with an external objective calls
  `TracingCompute.captureTraining(..., .forward)`. GLiDE records the residual,
  MLP, normalization and readout, injects LoRA by weight name and supplies
  the decision cotangent through the resident seeded session.
* A model with an explicit ML graph calls `TracingCompute.appendTraining`
  with producer IDs and a region implementing `forward(cb, operands)`.
  The region borrows those operands. Its result is an ordinary node in
  the original graph. This preserves outer outputs, tied parameters and
  differentiation through earlier layers. Discard a partially constructed
  graph on error as with a builder. The Qwen2 and Qwen3.5 graph builders
  and the GLiDE decoder share `training.GatedMlp`. The GLiDE encoder
  selects its packed GEGLU layout.

Declare each graph callback and any effect override together in
`src/plan/traits.zig`. The shared vtable generator checks the callback
signature and rejects a graph lowering that the wrapper cannot record.
Local relative audio attention uses the generated six-input wrapper.
Every deferred segment uses
[ML call scheduling](plan-execution.md#segment-ir) for reachability and
execution order. Embedding lookup, projection, rotary positions, attention,
normalization, dtype conversion and elementwise instructions share dispatch
with the ML interpreter. Paged and segmented attention run as synchronous segments
so the executor can borrow request metadata for just that call. Opaque calls retain their backend
bindings. Keep this distinction when assessing coverage for #2128.
A scheduled call can still need a semantic lowering for differentiation
or partitioning.

During semantic capture the generated plan vtable lowers operations through
the trace backend into the differentiable ML graph. Capture consumes host
slices and requests before their storage identity can change. Otherwise an embedding ID or
runtime input could become a constant. Keep plan fusion off during capture.
Differentiate before applying device-specific rewrites. Capture owns temporary
plan handles and the tracer owns its IR. The session owns the differentiated
graph, input mapping, liveness and cached execution plans. Release the tracer
after compilation. Rebind inputs by their original IDs on each execution.
Reuse the session for its model and input shape. Scope guides to the same
semantics, shape and backend capabilities. Inference model and GPT captures
use this same recorder on cache misses.

Scalar compiled sessions and seeded sessions share repeated pure adjoint
expressions after reverse mode. The pass redirects uses of arithmetic,
shape operations, reductions and contractions inside the backward graph.
It leaves forward IDs, gradient output IDs and device operations intact.
The scalar compiler skips this pass for checkpointed graphs to preserve
intentional recomputation. Reachability and liveness run after rewriting.

The Metal graph executor uses its planned primitive command frames when
explicitly enabled. Existing CUDA resident and partition executors continue
to own CUDA dispatch. Guide reuse can avoid repeated optional decisions.
A guide hit alone does not establish CUDA graph replay.

## Resident custom adjoints

Some operators need a saved activation layout, precision boundary or
collective that a scalar-loss primitive trace cannot yet express. These
regions use typed executors specialized by Zig. They share graph scheduling
and leave device buffer ownership and kernel selection with the lowering.

| Path | Shared work | Device-specific work retained |
| --- | --- | --- |
| EmbeddingGemma2 | Encoder, packed attention and retrieval programs, `ml.graph.checkpoint.Segments` and `Tape`, `training.RowSchedule`, `training.jointVjp`, `Linear`, `LowRank`, `Attention` and `PackedAdam` | BF16 conversion, F32 softmax VJP, fused retrieval loss and buffer bindings |
| Inkling 2 | CUDA and Metal forward visits, CUDA adjoint programs, checkpoint visit order, `training.ResidualPlan`, `training.TiedVjp`, `training.Update`, CUDA gradient accumulation, clipping and AdamW slot programs, residual controller forward and reverse programs on CUDA, grouped attention products, route grouping, packed expert and streaming attention graphs | Expansion kernels, router derivatives, streaming kernel geometry, residual adjoints, Metal tape and CUDA replay buffers |
| Frozen vocabulary heads for Inkling 2, Qwen4 and Gemma 4 | Shared readout programs, Inkling Metal paired contractions, CUDA `training.Update.single`, `LowRank`, gradient norm reduction and AdamW slot programs | Feature staging, projection arithmetic and optimizer kernels |
| GLiDE decision adapters | PlanCompute forward, seeded ML graph, resident program and seeded trainer | CUDA projection and reduction policies |
| GLiDE vision | Image block and patch merger, pre-norm decoder block, rotary attention and recurrent graphs, `FeedForward`, dense weight gradients and resident optimizer transaction | Rotary and striped scan kernels, activation and norm primitives, frame ownership |
| GLiNER 2.5 boundary | Immutable graph, seeded, staged or recomputed training in `gliner/boundary_train_step.zig` | Backend setup, bounded cache and resident weights |
| Laya | Explicit ML graph and seeded trainer in `laya/training.zig` | Frozen weight binding and Metal buffer residency |
| Real-autodiff trainers including GLiNER and Gemma | ML builder, autodiff, interpreter or compiled session | Architecture binders and separately selected optimized routes |

### Device training boundaries

* EmbeddingGemma2 compiles one retrieval program before the batch loop.
  Each prefix normalizes rows, creates two borrowed views and contracts
  queries with candidates. The loss publishes a coefficient matrix shared
  by both gradients. Logits can donate storage after their last read.
  The normalization adjoint adds the two adjacent row ranges into the
  full-width gradient. Forward and replay use identical microbatch ranges.
  Remote rows contribute zero during capture and skip local replay.
  The same checkpoint schedule now drives encoder replay and the
  `ml.graph.checkpoint.Tape` layout. The planner sizes and aligns BF16
  and FP32 slots, checks boundary compatibility and aliases each layer's
  output with the next input. The CUDA binding supplies the layer
  geometry and creates borrowed views of the resident allocation.
  `finetune/packed_adam.zig` owns the packed master weights, both moments,
  gradient storage and low-precision mirror. The same owner publishes a
  prepared optimizer step or restores a complete generation. The CUDA
  binding supplies allocation, conversion, stream synchronization and
  tensor ownership transfer. The model adapter supplies LoRA layout,
  initialization and the names, shapes and validation of checkpoint data.
  `finetune/checkpoint_publication.zig` provides exclusive staging and
  no-overwrite publication. Retrieval checkpoints, merged exports and the
  Qwen4 feature cache sync their payload files before calling
  `publishSynced`. It syncs the staging directory, checks cancellation
  when supplied, renames it and syncs the parent. A parent sync error
  after rename leaves the published checkpoint in place.
* Inkling's Metal sequence trainer uses the CUDA forward visit program
  for both capture and rematerialization. The Metal tape still records
  primitive operations and reverses them in their original rounding order.
  The vocabulary trainer lowers the shared score and weight graphs to
  paired Metal LoRA operations. It rejects cached projections and feature
  gradients. Those modes need different lowering support.
* The remaining direct device calls under `src/finetune` include CUDA
  encoder and attention bindings, GLiDE adapter and vision dispatch,
  frozen-head products, Inkling expert and tape operations, and device
  transactions. Feature stores, checkpoint I/O, merge utilities and
  validation tools also touch device buffers. These calls do not all
  represent separate training loops. Keep the device implementations
  until their replacements pass the same workload on that backend.

### Resident gradient and optimizer programs

`ml.graph.training.regions.slotProgram` compiles separate entry points for
the first, intermediate and final microbatch and for plain and clipped
updates. The compiler removes unused operations and checks last reads
before the CUDA binding can reuse the final sum or the clipped gradient.
The logical AdamW output contains the next weights and both moments.
The policy binds the iteration, rate and optimizer settings.

`finetune/cuda_gradient_window.zig` binds the rank-local sum and current
gradient. The first microbatch copies into the sum. The last adds the
sum into the fresh gradient and divides by the microbatch count. A
single microbatch bypasses the fold. The trainer reduces once and then
measures the norm. `finetune/cuda_adam_slots.zig` checks every slot for
shape and storage overlap before mutation. A clipped step scales all
gradients before updating any weight. The same binding serves a pair of
vocabulary factors or the attention slot followed by both factors.
The resident CUDA kernels retain their FP32 arithmetic. The trainer
still owns the collective, clipping policy and final synchronization.

### Optimization of resident training operations

`ml.graph.training.regions.append` adds a typed `fused_training` node to
an ordinary ML graph. Use it after differentiation. An attempt to take
another derivative through such a node returns `NoVjpRule`. The generic
interpreter rejects unbound resident instructions. A device owner supplies
the actual kernels, immutable descriptors and workspace for each region.

The resident compiler runs the general dead code elimination and common
subexpression elimination passes, maps optimized IDs back to named
registers, then checks last use on the optimized graph. The compiled
program contains no device addresses. An expert workspace, attention
module or vision device reuses it across executions. Only the first
streaming fallback compiles its program lazily.

* A frozen pre-norm decoder block records the mixer, residual connections,
  both normalizations and the full gated MLP with their input adjoints.
  Choosing the input adjoint drops the final product, down projection
  and output residual. Choosing the forward drops the reverse path.
  The mixer dispatches a nested rotary or recurrent region.
  The block and rotary lowerings retire temporaries at their last read.
  Borrowed parameters and saved outputs stay live. Destructive operations
  transfer ownership to the result. Both halves of the gate derivative
  remain live until the last projection reads them.
* A packed expert binding identifies a bank slice with its format, scales,
  pair layout and expert index. Record the forward and input adjoint
  independently with the same binding. The optimizer merges four expansion
  requests into two. A forward-only request leaves five operations. The
  routed adjoint retains eight, including the forward output for the router.
* Streaming relative attention publishes the row centers and gated
  cotangents with the query gradients. The key/value adjoint reads that
  result. The CUDA trainer requests both stages.
* Rotary attention takes separate layout bindings for Q, K, V and the
  context. The saved probabilities are an input to the reverse region.
  In-place softmax and its derivative require the final use of the
  overwritten score or probability-gradient buffer.
* The recurrent graph separates convolution, gates, scan and gated RMS.
  The scan adjoint returns a bundle including the saved residual. The
  gate derivative consumes the bundle before the convolution derivative
  can overwrite its QKV gradient. Value and key adjoints stay paired
  within a stripe so the state scratch remains bounded.

The result type, dimensions, bounds, operation and resolved operands
participate in training node identity. Distinct binding IDs prevent reuse
across layouts or packed banks. Dynamic dimensions resolve at dispatch.
A fused bundle has a single lifetime. Allocation of its individual fields,
precision boundaries and kernel internals remain local to the device.
The optimizer sees the operations inside each recorded graph. It cannot
rewrite through a nested mixer's private workspace or differentiate a
post-autodiff region again.

### Resident CUDA programs

These trainers build small programs once at initialization. The same
program runs with different layer weights, token counts and tape views.
The training loop still owns minibatches, communication and checkpoints.
The ML graph optimizer works inside each region. CUDA Graph replay is a
separate mechanism for reducing launch overhead.

* `regions.vision` compiles the image transformer block and patch merger
  separately. The forward exports a residual or a projected embedding.
  The reverse keeps the operands needed for all trainable projections
  and drops the final forward projection. The packed attention value owns
  the saved heads and probabilities until their last read.
* `regions.routedVisit` specializes Inkling's visit by requested outputs.
  The first weight layer needs adapter partials only. Later layers also
  propagate into the residual stack, and revisits propagate into the
  controller bank. The tape's versioned stack and tied-gradient schedule
  supply the bindings. Grouped attention and packed expert kernels still
  run inside those operations.
* `regions.controller` compiles the residual pair, down projection,
  gain and forget projections and blend once for a decoder. Single-token
  grouped attention binds three lanes to the same four stages. A backend
  can still batch the projections. The reverse programs recompute the
  gates, reduce the two projection gradients in order, narrow the sum to
  BF16 and propagate it to the two sources. The separate path also emits
  the message gradient to the bank. The grouped path leaves that last
  operation to the shared bank update. The tape owns the two programs and
  the device scratch reused between projections.
* `regions.encoder` compiles a replay program and a reverse program for
  EmbeddingGemma2. The tape bridges them across two-layer checkpoint
  segments. Each projection has a distinct binding. The reverse program
  preserves the two BF16 rounding boundaries in `Q + (K + V)`. Workspace
  order checks protect input gradients that share scratch with later
  projections.
* `regions.readout` covers scoring, head gradients, feature gradients and
  joint training. The same LowRank rule records the contractions and
  resolves dimensions at execution. Qwen4 uses uncapped F32 logits.
  Gemma 4 supplies cached logits so the optimizer removes the frozen
  projection. Inkling can additionally seed the decoder through the
  frozen BF16 and F32 adapter branches. The loss consumes the additive
  logits in place. The optimizer checks last use before that transfer.

### Tied residuals and device replay

CUDA and Metal use the same logical residual plan for Inkling 2 Mini.
Each visit records its stack inputs, the source of the previous pass's
two messages and the version of the prefix before and after publication.
CUDA checks actual stack depths against this plan. Its reference VJP
allocates one gradient plane per version and slot. Metal uses the plan
to retain and split published gradients during rematerialization. Device
storage and precision policies remain specific to each backend.

Set `ANTFLY_CUDA_TRAIN_NORM_REPLAY=1` to capture just the vocabulary
head gradient norm reductions, including the attention gradient when
present. This is an opt-in experiment. Each trainer owns one executable.
Changing a gradient address, length, count or workspace rebuilds it.
Gradient values can change between launches. Collectives, loss readback,
gradient clipping and parameter updates stay outside this CUDA Graph.
Run `test-cuda-frozen-head-training` on a CUDA device to check changed
values, changed views and a switch between two and three inputs.

Independent conversations use a local mean followed by rank averaging,
norm, optional clipping and update. The joint retrieval objective first
sums disjoint embedding rows, then computes its loss and seeds. Workers
replay their own rows and sum the gradients. Averaging again would divide
the update by world size. Keep state agreement, pause, resume and export
outside those regions.

The ML graph and partition executor both reserve whole buffers through
`ml.graph.passes.memory.Allocation`. Last reads count as live. Slots must
match allocation kind, backend, storage, capacity, alignment and ownership.
Host and CUDA plan arenas consume the same module's `Arena.place` with
ordered lifetime events. An arena can split and coalesce free byte ranges.
Whole allocations cannot. Both policies choose the smallest sufficient
capacity and retain the first equal fit. Device admission still needs to
account for packed storage, checkpoint views and kernel workspaces.

### Linear products and temporary storage

`ml.graph.training.Linear` derives matrix dimensions and transposition for
both gradients of a row-major linear projection. Metal's sequence tape and
the CUDA retrieval similarity operation consume these descriptors directly.
`LowRank.backward` composes two such projections. The F32 lowering computes
the rank gradient first and can omit either input or parameter gradients.
The BF16 lowering computes the outer weight gradient first, rounds the
intermediate products and accumulates weight gradients in F32. The two
orders preserve existing workspace lifetimes.

During encoder replay only the intermediate `X Aᵀ` is needed. Replaying the
frozen projection and the second LoRA projection would discard both outputs.
For 24 layers with seven targets each, this saves 336 matrix products per
encoder backward pass, plus the associated residual work.

Use `cuda.WorkspaceLayout` to place non-overlapping tensor views. The owner
releases the backing buffer after stream use. The default alignment is 256
bytes. Use smaller alignments only for products that admit them. The
following reuse depends on stream order.

- EmbeddingGemma2 lookup, layer execution and final projection can share
  scratch. The output projection VJP finishes before layer recomputation.
  Logits become available for normalized gradients after the contrastive
  coefficients have been written. The encoder keeps four private workspaces
  for checkpoint storage, forward, backward and BLAS. Each grows only when
  the requested layout exceeds its capacity. Bind fresh views on every
  invocation. Synchronize before returning to the caller, including on
  failures after any work has been queued. Views expire on the next bind.
- Each vocabulary parameter owns one allocation for values, gradient and
  two AdamW moments. The norm reduction borrows idle BLAS workspace.
  The frozen projection consumes the rounded logits before the adapter
  input gradient can reuse that memory.
- Inkling's supervised suffix borrows the decoder output. Widened features
  and target IDs occupy two decoder gradient planes until the head seeds
  the feature gradient. Head-only batches still own their features because
  they survive multiple decoder requests.

### Attention and expert replay

`ml.graph.training.Attention` describes the products for a square attention
head in terms of named inputs, outputs, dimensions and transpose flags.
Each backend binds device views to these names. GLiDE uses an optimized
program with the same product descriptors. The other two schedules expand
at compile time. None of the three copies tensor data to the host.

| Schedule | Execution order | Storage constraint |
| --- | --- | --- |
| `saved` | dV, dP, dS, dQ, dK | GLiDE overwrites dP with the scaled softmax derivative and applies inverse rotary layout after the products. |
| `reuse_query` | dV, dP, dS, dK, dQ | EmbeddingGemma2 publishes each repeated-head result before reusing scratch. The final product can overwrite Q. |
| `replay_scores` | S, dP, (P and dS), dQ, dK, dV | Inkling's grouped K8 program reconstructs the score matrix, then fuses probability and score-gradient production. The streaming fallback keeps its own geometry and kernels. |

`FeedForward.run` composes two linear operations and their activation.
The vision MLP and merger replay the first linear operation and activation
for weight gradients. The routed path also replays the second linear
operation for the router gradient. The lowering retains both expanded
weight banks through the reverse pass. Router widening can reuse the
gate expansion region before and after the expert loop on the same stream.
`groupRoutes` validates top-k IDs, constructs stable expert groups and
the inverse permutation, and preserves empty groups. Both arrays share
one host-to-device transfer. Route selection still synchronizes with
the host. This migration leaves the CUDA kernel sources unchanged.

## Qualification

Run from `zig/pkg/inference` with worktree-local caches.

```bash
export ZIG_GLOBAL_CACHE_DIR="$PWD/.zig-cache/global"
zig test -lc --dep antfly_platform -Mroot=../../lib/ml/src/graph/root.zig \
  -Mantfly_platform=../../lib/platform/src/root.zig
zig build test-training-graph -Dcuda=false -Dmetal=false -Doptimize=Debug
ANTFLY_REQUIRE_CUDA_TESTS=1 zig build test-training-graph -Dcuda=true -Dmetal=false -Doptimize=Debug
# Set ANTFLY_INKLING2_MODEL_DIR to the original packed checkpoint directory.
zig build test-cuda-inkling2-backward-readout test-cuda-frozen-head-training \
  -Dcuda=true -Dmetal=false -Doptimize=ReleaseFast
```

For a CUDA comparison, build both revisions with the same pinned compiler
and flags. Keep the binaries in separate locations. Use an isolated device,
the same model and prepared data, and a fresh results directory. The
EmbeddingGemma2 job needs at least 16 updates. The Inkling runner sets
rank four and seed seven. Use identical paths to all immutable inputs.

```bash
scripts/compare_training_graph.sh embeddinggemma2 "$BASE_EG" "$NEW_EG" "$JOB" .zig-cache/eg-pair
scripts/compare_training_graph.sh inkling2 "$BASE_INK" "$NEW_INK" "$CHATS" .zig-cache/ink-pair
scripts/compare_training_graph.sh inkling2-head "$BASE_INK" "$NEW_INK" "$CHATS" .zig-cache/head-pair
ANTFLY_QWEN4_MODEL_DIR="$QWEN4" scripts/compare_frozen_heads.sh qwen4 "$BASE_QWEN" "$NEW_QWEN" "$CHATS" .zig-cache/qwen-head
scripts/compare_frozen_heads.sh gemma4 "$BASE_GEMMA" "$NEW_GEMMA" "$GEMMA_JOB" .zig-cache/gemma-head
```

For retrieval rank coverage, use a prepared dataset with at least three
distinct pairs and no explicit negatives. The two native launchers share
one CUDA device on Linux. The test requires CUDA headers, a C compiler
and jq. Set `CUDA_HOME` if the toolkit is outside `/usr/local/cuda`.

```bash
zig build cuda-train-launch -Dcuda=true -Dmetal=false -Doptimize=ReleaseFast
scripts/test_retrieval_graph_ranks.sh "$BASE_EG" "$NEW_EG" "$JOB" .zig-cache/eg-ranks
```

Use an image-only vision LoRA job with at least eight equal-work updates.
Enable the last vision block and merger targets for coverage of the two
GELU variants. The script enables trajectory capture in both runs. Budget
for two copies of the dense gradients for every step. A last-block job on
GLiDE-27B can require about 231 MiB per snapshot. The script compares the
initial factors, every gradient snapshot, final adapter and entire report.
Its timing diagnostic includes host copies and file writes. It cannot
isolate the optimizer or establish steady-state throughput.

```bash
scripts/compare_vision_graph.sh "$BASE_GLIDE" "$NEW_GLIDE" "$VISION_JOB" .zig-cache/vision-pair
zig build test-glide-cuda -Doptimize=ReleaseFast -Dcuda=true -Dmetal=false
```

For the independent attention and expert fixtures described in
[CUDA.md](../../../zig/pkg/inference/CUDA.md), set
`ANTFLY_INKLING2_ATTENTION_BACKWARD_FIXTURES` to the directory containing
the prefix and model cases. Set `ANTFLY_INKLING2_EXPERT_ADJOINT_INPUT`
to a captured layer input directory containing `input.bf16` and
`upstream.f32`, and `ANTFLY_INKLING2_EXPERT_ADJOINT_OUTPUT` to a fresh,
existing directory. Use the matching `ANTFLY_INKLING2_EXPERT_ADJOINT_LAYER`
(default 23) and packed model directory. Run the two benchmarks serially
on an idle device. The grouped K8 and expert timers report the median of
15 CUDA event intervals after the first invocation. Use identical test
sources when measuring a frozen implementation.

```bash
ANTFLY_INKLING2_ATTENTION_BACKWARD_BENCHMARK=1 zig build test-cuda-causal-relative-gqa-training -Doptimize=ReleaseFast -Dcuda=true -Dmetal=false
ANTFLY_INKLING2_EXPERT_ADJOINT_BENCHMARK=1 zig build test-cuda-inkling2-moe -Doptimize=ReleaseFast -Dcuda=true -Dmetal=false
```

Test checkpoint compatibility separately. The fixture must permit four
updates. The old binary runs four uninterrupted updates and also saves a
second run at step two. The new binary restores that checkpoint and runs
two more updates. Compare all four losses, tensors and optimizer state.
For retrieval also compare the peak of two restores from the same file.
Inkling uses rank eight, two microbatches per update and norm clipping.
Only request reference arithmetic on GB10.

```bash
scripts/test_training_graph_resume.sh embeddinggemma2 "$BASE_EG" "$NEW_EG" "$JOB" .zig-cache/eg-restore
scripts/test_training_graph_resume.sh inkling2 "$BASE_INK" "$NEW_INK" "$CHATS" .zig-cache/ink-restore
scripts/test_training_graph_resume.sh inkling2-reference "$BASE_INK" "$NEW_INK" "$CHATS" .zig-cache/ref-restore
```

`compare_training_graph.sh` runs baseline, candidate, candidate, baseline. It checks every
loss and exported state against the first run, excludes the first three of
16 step times (256 for the frozen head) in each run and compares the mean of the two run medians.
A larger tracked device peak or a slower result fails the comparison.
The check is sensitive to system load. Preserve raw timings and investigate
variation. Never remove a device path based on this short fixture alone.
Require a representative workload per model and backend, including memory,
distributed parity and exact resume. Physical multi-GPU and multi-host
qualification use the [distributed runbook](../../../zig/pkg/inference/finetuning/distributed-cuda.md).

### Initial schedule migration on 2026-12-14

One NVIDIA GB10, pinned Nix Zig 0.17.0, ReleaseFast, CUDA enabled,
Metal disabled. Baseline commit `cae0cb96f6` includes PR #2105 and the
distributed controls. All four launches for each path matched the
baseline losses and exported tensors exactly. The full-target jobs also
matched the complete saved training state. The head-only CLI exports an
adapter, reports step loss to six decimals and times to 0.1 ms. The times below use the alternating comparison above.

| Model | Baseline ms/update | Shared schedule ms/update | Tracked peak bytes on either path |
| --- | ---: | ---: | ---: |
| EmbeddingGemma2 | 249.82 | 247.74 | 687,276,781 |
| Inkling 2 Mini, all targets | 767.70 | 756.98 | 19,106,682,728 |
| Inkling 2 Mini, frozen head | 7.3 | 7.3 | 20,682,817,148 |

EmbeddingGemma2 used the local prepared text fixture, logical batch 3,
microbatch 1, rank 8, alpha 16, query and document caps 32, no explicit
negatives and eight epochs. Inkling used the two short training chats in
`scripts/test_inkling2_controls.sh`, fast arithmetic and the original packed
shard. A read-only file mapping kept the Inkling shard in the host cache
across the paired runs. No Python model runtime was involved.

All three short runs passed the local guard. The timing differences are small.
They do not establish speedups, long-context capacity or cluster scaling.
The two-worker Inkling control test also reproduced local accumulation
and exact resume with simulated transport on the GB10. Metal hardware,
Qwen4 and other models, and real NCCL workers still need independent
measurements. Keep the existing specialized device
implementations until that evidence exists.

### Linear adjoints and workspace migration on 2026-12-14

The second comparison uses the first migration's ReleaseFast candidates
as the baseline. Their SHA-256 prefixes are `99cec6d9abf69086` for retrieval
and `53b66aa506dfe0a8` for Inkling. Both used the same GB10, compiler,
model weights, inputs and alternating procedure as above. Tracked peak
bytes refer to allocations recorded by the native trainer.

| Workload | Old ms/update | New ms/update | Old peak bytes | New peak bytes |
| --- | ---: | ---: | ---: | ---: |
| EmbeddingGemma2, rank 8 | 248.62 | 232.23 | 687,276,781 | 680,338,261 |
| Inkling 2 Mini, all targets | 785.53 | 765.11 | 19,106,682,728 | 19,106,627,248 |
| Inkling 2 Mini, frozen head | 7.35 | 7.35 | 20,682,817,148 | 20,682,817,088 |

Both Inkling comparisons matched the logged losses and exported tensors.
The first version with packed optimizer state alone missed the timing
gate at 777.23 versus 764.27 ms. After reusing the decoder planes the two
candidate medians ranged from 742.82 to 787.41 ms. Treat the result as
parity on this fixture. The small drop in peak bytes reflects a short
four-token answer. Peak memory is dominated by model and activation storage.

Inkling also passed the four-update cross-version test in both fast and
GB10 reference arithmetic. Both runs used rank eight, accumulation two,
a 0.2 norm limit, and a step-two checkpoint. All losses and both final
SafeTensors files matched byte for byte.

Qwen4-35B-A3B-NVFP4 used two local chats and eight supervised tokens.
At rank four and batch four the four-update run reproduced the archived
single-GPU adapter. Restoring step three hit the feature cache and produced
byte-identical adapter and training state files. This qualifies the
vocabulary head and cache only. No Qwen4 timing comparison was made.

EmbeddingGemma2 matched all 16 logged losses and the saved state in each
rank-eight run. An earlier run sharing the device with Qwen4 missed the
timing guard at 271.73 versus 255.16 ms. The table uses a separate run
of the final implementation with only the four benchmark processes seen
in the GPU samples. These short timings are regression checks.

The first packed layout replicated the 32 MiB BLAS scratch across shapes
in the exact-size allocation cache. Moving scratch out still left the
rank-16 restore peak above baseline at 807,778,441 bytes. Keeping one
growable allocation per workspace for the session passed both restore
checks. The table compares the old and new binaries resuming the same
step-two checkpoint with microbatch size two.

| Rank | Alpha | Query / document caps | Explicit negatives | Old peak bytes | New peak bytes |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 16 | 13 | 32 / 32 | 0 | 805,688,449 | 784,519,081 |
| 32 | 15 | 64 / 96 | 1 | 1,118,412,582 | 1,013,191,994 |

Rank 32 used six synthetic pairs with mixed lengths. At both ranks the
combined losses matched the original uninterrupted four updates exactly.
The step-four `training.safetensors` and `state.json` matched byte for byte.

### Attention, routed experts and vision on 2026-12-15

One GB10, pinned Nix Zig 0.17.0 ReleaseFast. The baselines are the
previous workspace migration binaries for EmbeddingGemma2
(`3332a3d692355167`) and Inkling (`a304017b0486e991`), and a fresh
GLiDE build before the vision changes (`a5c61c4d6ea19cf9`). All model
execution and training used native Zig and CUDA. The CPU comparisons
below were offline checks of saved snapshots.

The graph tests checked each Q, K and V derivative against centered
differences in all three schedules and checked the two projection
derivatives and stable expert permutations. The native attention oracle
covered global and sliding prefixes, no relative positions and 128, 512
and 2,048 rows. The grouped K8 path at 512 and 2,048 rows had dQ relative
L2 errors of 0.0000322 and 0.0000399 against the saved SDPA reference
after BF16 publication. The limit is 0.0002. Output and other derivatives
matched at the reported precision. The separate streaming operation
remains in use for unsupported geometries.

#### GLiDE-27B vision

The last block and merger used rank 4, alpha 8, learning rate 0.001,
batch one, ten epochs and one image per split. Targets were attention
QKV and output, both MLP projections and both merger projections. The
CUDA suite also checked the recurrent stencil, repeated heads, and
directional derivatives of the input and both effective weights under
GELU and tanh GELU.

The baseline and shared path (`2abc533f9f651469`) produced identical
initial factors, ten complete snapshots, final adapter and report. Each
snapshot had 12 factors, 12 factor gradients and six dense gradients.
Using the preceding factors and each step's dense gradient, an independent
FP64 calculation of `(alpha/rank) Bᵀ dW` and `(alpha/rank) dW Aᵀ` gave a
maximum relative L2 error of 7.47e-7. All six initial dA tensors were zero
as expected for zero B. The offline CPU AdamW check in
`scripts/glide/check_vision_training.py updates` reported maximum absolute
gradient and weight differences of 1.22e-6 and 5.22e-8.

| Measurement | Baseline | Shared |
| --- | ---: | ---: |
| Training NLL, initial → final | 0.781956 → 0.357461 | 0.781956 → 0.357461 |
| Eval NLL, initial → final | 0.858980 → 0.478926 | 0.858980 → 0.478926 |
| Median snapshot interval, steps 4–10 | 3.303 s | 3.263 s |
| Model load | 82.450 s | 83.218 s |
| Sampled peak memory | 51,869 MiB | 51,869 MiB |

These are two launches with 500 ms device sampling. Each step writes
241,385,944 bytes of trajectory data. The result establishes equivalence
for this fixture. It gives little information about production throughput
or model quality.

#### Grouped attention and packed expert measurements

For isolated timings the test sources were identical on both sides. The
baseline restored the two original operation owners from `cae0cb96f6`.
The shared path used the same compiler, CUDA programs, inputs and event
boundaries. Each cell reports two run medians, in microseconds, in the
alternating procedure above. Each run measured 15 warmed invocations.

| Backward pass | Baseline µs | Shared µs | Baseline scratch bytes | Shared scratch bytes |
| --- | ---: | ---: | ---: | ---: |
| Grouped attention, 512 tokens | 2,472 / 2,466 | 2,470 / 2,462 | 97,517,568 | 97,517,568 |
| Grouped attention, 2,048 tokens | 31,638 / 31,544 | 31,442 / 32,011 | 162,004,992 | 162,004,992 |
| NVFP4 experts, 85 tokens | 14,481 / 13,978 | 13,980 / 14,537 | 52,228,864 | 51,049,216 |

The mean of the run medians changed by −0.12%, +0.43% and +0.20%,
respectively. The grouped measurements cover only the contraction
backward path. The expert measurement includes routing, replay and
input gradients. The GB10 reference replay used layer 23 at visit 47.
All 15 captured buffers, including route IDs, permutation, expert
activations and the final input gradient, matched byte for byte between
the frozen and shared paths and against the archived full-adjoint
reference. The older partial-adjoint capture differed on six derivative
buffers and is a separate arithmetic profile.

#### Trainer comparisons

EmbeddingGemma2 rank eight (`d3a29c2e539bf9bf`) matched all 16 losses
and every checkpoint in the alternating comparison. The mean of the
update medians was 231.86 ms before and 231.64 ms after, with a peak of
680,338,261 bytes on both paths. Restoring old checkpoints at rank 16
and rank 32 reproduced uninterrupted losses and final state. The matched
restore peaks stayed at 784,519,081 and 1,013,191,994 bytes, respectively.

Inkling 2 Mini used all targets and the same two chats as the previous
migration. A first graph-only candidate took 778.81 ms per update against
758.82 ms for the baseline. After coalescing route transfers and reusing
router scratch, the final candidate (`b81a33b088697b95`) took 773.91 ms
against 769.97 ms on 16 updates. Both failed the strict timing check.
In the second comparison the baseline medians were 774.12 and 765.82 ms,
and the candidate medians were 772.90 and 774.91 ms. The final comparison
held a read-only mapping of the checkpoint across launches. Peak bytes
fell from 19,106,627,248 to 19,105,447,600. All logged losses, adapter
factors and optimizer states matched on every run. Both fast and GB10
reference arithmetic also reproduced four updates with a cross-version
restore at step two, rank eight, two microbatches and clipping at 0.2.

To check whether the 0.51% difference persisted with more samples, one
additional comparison used the same final binaries, inputs and mapping
with `INKLING_STEPS=64 scripts/compare_training_graph.sh inkling2 ...`.
It used the same timing rule and retained 61 updates per launch.

| All targets, 64 updates | First median | Second median | Mean of medians |
| --- | ---: | ---: | ---: |
| Baseline | 743.81 ms | 744.13 ms | 743.97 ms |
| Shared graph | 739.85 ms | 739.31 ms | 739.58 ms |

The longer comparison passed both checks. All 64 losses, both exports and
the 16-step loss prefix matched exactly. The change in timing switched
direction between the two lengths. Treat this as comparable single-device
performance on short inputs. The two chats do not measure generalization,
long-context throughput or distributed scaling. Physical multi-GPU runs
and Metal hardware qualification remain separate.

### General optimizer qualification on 2026-12-15

The next comparison used the preceding shared schedules as controls. All
runs were native on one GB10 with pinned Nix Zig 0.17.0 ReleaseFast and
CUDA 13.0. SHA-256 prefixes identify the binaries. No CUDA kernel source
or collective changed in this comparison.

The ML tests exercise the default optimizer with duplicate and distinct
layout bindings, bounded shapes and dead outputs. They also check that
a requested score output prevents destructive softmax reuse. CUDA tests
passed for GLiDE (57), relative attention (1), Inkling MoE (5) and
Inkling backward readout (5). The 85-token expert replay matched all
15 tensors in the prior trace byte for byte, with the same 51,049,216
scratch bytes. Its median was 14,335 µs for 15 warmed invocations.
That single measurement serves as a check against the previous range.

#### Inkling 2 Mini

The control was `b81a33b088697b95` and the optimized binary was
`d0e850f5a0c25bad`. The same two chats, rank four, seed seven and 97
targets ran for 64 updates per launch. The original packed checkpoint
stayed mapped read-only across the four launches. The comparison script
excludes the first three updates of each launch from its median.

| Execution order | Update median | Tracked peak bytes |
| --- | ---: | ---: |
| Control 1 | 742.23 ms | 19,105,447,600 |
| Optimized 1 | 744.13 ms | 19,105,447,600 |
| Optimized 2 | 745.83 ms | 19,105,447,600 |
| Control 2 | 751.82 ms | 19,105,447,600 |

Every step loss matched across all four launches. Each adapter and
training state was byte-identical, and reload was exact. The existing
timing rule passed at 744.98 ms versus 747.02 ms for the mean of the
run medians. The difference falls within the variation between control
runs. This supports comparable performance on this workload.

Device sampling every 500 ms recorded one additional process using
203 MiB in a single sample during the second control. The samples do
not identify its work. Avoid treating the small timing difference as
an isolated speedup.

#### GLiDE-27B vision

The control (`2abc533f9f651469`) and optimized binary (`d178a7b433c9057e`)
used the same ten-update last-block and merger fixture as above. Initial
factors, all ten snapshots with dense and factor gradients, the final
adapter and the full report matched byte for byte. Both processes peaked
at 51,812 MiB sampled. The median of seven intervals between completed
snapshots was 3.285 s for the control and 3.244 s for the optimized
program. These intervals include copies and filesystem writes.

The respective model loads took 134.985 s and 154.037 s. Other GPU
processes appeared during the second load, outside the measured snapshot
window. The measurements cover a single pair on a shared host. They do
not establish a change in load time or sustained throughput. This run
covers single-device CUDA only. It leaves Metal and distributed execution
of these programs unqualified.

### Plan capture and residual scheduling on 2026-12-15

The local controls were the previous single-device GB10 executables
(`d178a7b433c9057e` for GLiDE and `d0e850f5a0c25bad` for Inkling).
The candidates used Nix Zig 0.17.0 ReleaseFast and CUDA 13.0. Binary
identifiers are SHA-256 prefixes. The physical two-A6000 results at
`701697c54b` predate these changes.

The GLiDE-27B last-block and merger experiment used all six projections.
All ten snapshots with dense and factor gradients, initial weights,
exported adapter and report matched exactly. With the decoder block and
rotary liveness changes (`7164357fa14c1554`), the median of seven
intervals between snapshots was 3.219 s against 3.262 s for the control.
These intervals include copies and filesystem writes. Sampled peaks were
51,044 and 51,869 MiB respectively. A separate CUDA test ran during the
control's model load. This single pair cannot establish a speedup.

The GLiDE-27B decision comparison used four training and two evaluation
rows, global batch two, rank four and two updates. The final build
(`21d9076d9c719653`) matched feature storage, initial factors, both
gradient snapshots, adapter and report byte for byte. The comparison
covered the recorded decoder, adapter injection and seeded training.
Host graph tests cover the packed encoder layout.

The Inkling 2 Mini comparison used all 97 targets, rank four, seed
seven and the same two short chats as the previous comparison. With
`ANTFLY_CUDA_TRAIN_NORM_REPLAY=1` on the candidate
(`6843f22faee7d1b2`), the 16-update comparison failed the strict
timing check. The mean of the two warmed medians was 774.44 ms against
763.57 ms for the control. Every loss matched, both exports were
byte-identical and tracked peak memory stayed at 19,105,447,600 bytes.
The short comparison overlapped host compilation and did not isolate
the effect of replay.

The 64-update comparison used the default settings with norm replay
disabled. A read-only mapping held the original packed checkpoint across
the four launches in each order. Each number below averages the two run
medians after excluding three warm-up updates per launch. The reversed
comparison swapped executable arguments to `compare_training_graph.sh`.
The table always identifies the binaries by their actual roles.

| Launch order | Control ms | Updated ms |
| --- | ---: | ---: |
| Control, updated, updated, control | 732.90 | 742.28 |
| Updated, control, control, updated | 739.36 | 736.61 |
| Both orders | 736.13 | 739.44 |

All eight trajectories, adapter files and optimizer states matched
exactly. All reload checks passed and the tracked peak stayed at
19,105,447,600 bytes. The first order missed the timing gate. Across
both orders the updated executable was 0.45% slower. The direction changed
with order. This leaves strict performance parity open. The different
run lengths and mapping policies also preclude attributing a speed
difference to CUDA Graph replay.

With replay enabled on the updated executable, both fast and GB10
reference arithmetic restored the control's step-two state and reproduced
all four losses and both files exactly at rank eight, two microbatches
and a clipping threshold of 0.2. A final GLiDE vision rerun using
`21d9076d9c719653` also matched all ten snapshots and both endpoints,
including the report.

The ML graph suite passed 286 tests and the host training suite passed
123. The CUDA suites passed 57 GLiDE and nine vocabulary-head tests.
The Metal trainer passed Zig semantic analysis for arm64 macOS with
the Objective-C sources and framework linking excluded. Apple hardware
execution and distributed testing of this revision remain outstanding.

### Resident program comparisons on 2026-12-15

These are local comparisons on a single GB10 using the original device
kernels, the Nix Zig 0.17.0 toolchain and CUDA 13.0. The controls are
previous native executables. The comparisons check changes in execution
order, lifetime, precision and state. A match against the previous CUDA
executable cannot independently verify a derivative common to both.

* GLiDE-27B ran the last vision block and patch merger on one image per
  split. Rank four, alpha eight, learning rate 0.001 and ten updates
  exercised QKV, attention output, both MLP projections and both merger
  projections. The initial factors, all ten gradient snapshots, final
  adapter and full report matched byte for byte. Median snapshot intervals
  were 3.369 s and 3.220 s. These include host transfers and writes.
* Qwen4-35B-A3B-NVFP4 used two chats, six supervised tokens and a batch
  of three tokens. The control created the feature cache. The new trainer
  read that cache, trained from initialization and separately continued
  the control's step-16 checkpoint to 32. Every printed update, feature
  digest, final NLL, adapter and state file matched. Train NLL changed
  from 0.515415 to 0.000975.
* Gemma 4 E4B used Q4_0 GGUF weights and two supervised token positions.
  The two runs matched all 32 printed losses and norms, both final scores
  and the adapter file. This tests the cached-logit projection route.
  The Gemma qualification CLI exports an adapter only. These head tests
  make no timing or full decoder training claim.

The alternating comparisons ran control, candidate, candidate and control.
For each launch, exclude three updates and take the median of the rest.
The table averages the two medians for each binary. The peak column gives the highest tracked device bytes for the candidate.

| Workload | Updates per launch | Control ms | Candidate ms | Peak bytes |
| --- | ---: | ---: | ---: | ---: |
| Inkling 2 Mini, 97 targets | 64 | 747.858 | 736.136 | 19,105,447,600 |
| Inkling 2 Mini, head | 256 | 7.400 | 7.400 | 20,682,817,088 |
| EmbeddingGemma2, rank eight | 16 | 232.761 | 231.855 | 680,309,589 |

The all-target run matched every loss and both SafeTensors files. Head
training matched every printed loss, both endpoint NLLs and the adapter.
Its step timer prints to 0.1 ms. The first all-target control failed
during CUDA context initialization. A separate preliminary head series
shared the device with another process. The reported Inkling timings
come from fresh series with only the compared trainers visible in the
GPU samples. Host compilation overlapped parts of the comparisons.
These short measurements check regressions on the fixtures.

Inkling also continued a step-two control checkpoint through step four
in both fast and GB10 reference arithmetic. Both used rank eight, two
microbatches, clipping at 0.2 and opt-in norm replay on the candidate.
The loss sequence and final adapter and optimizer files matched exactly.

The first EmbeddingGemma2 graph implementation kept a redundant device
copy of every layer input. Across both launch orders it took 232.600 ms
per update against 232.049 ms for the control. The final implementation
borrows each segment's initial checkpoint and preceding layer output,
reducing the maximum two-layer arena from 78 to 76 MiB at batch two and
sequence length 512. At the shorter test lengths, training peak fell from
680,338,261 to 680,309,589 bytes. Restore peak fell from 784,519,081 to
784,461,737 bytes.

The final encoder row averages **both** launch orders. Control and
candidate took 233.455 and 231.914 ms when the control launched first,
then 232.067 and 231.797 ms when the candidate launched first. The
reversed run swapped the two executable arguments, so its raw script
verdict compares the old executable against the new one. Both orders
matched all 16 losses, checkpoint tensors and metadata. Continuing from
step two to step four also reproduced the uninterrupted result.

| Program | Control SHA-256 prefix | Candidate SHA-256 prefix |
| --- | --- | --- |
| GLiDE vision | `21d9076d9c719653` | `dca13bc3d549723d` |
| Inkling | `6843f22faee7d1b2` | `99b6cb38675784db` |
| EmbeddingGemma2 | `d3a29c2e539bf9bf` | `0429735141c5e215` |
| Qwen4 | `996a5302536a9796` | `b294d28a162740ba` |
| Gemma 4 | `cdc5d00f512edd09` | `a98a3796fa1bb96c` |

The final heads also matched their intermediate builds after the
workspace-order checks were added. The ML suite passed 290 tests and the
host training suite passed 125. Focused CUDA suites passed 57 GLiDE,
five Inkling backward and nine vocabulary-head tests. The earlier two-GPU
qualification predates this migration. Multi-rank execution of these
programs and Apple hardware qualification remain open.

### Shared planning and retrieval on 2026-12-15

The control was the submitted branch at `8c1d4e88e6`. These checks ran
on one GB10 with the pinned Zig 0.17.0 ReleaseFast CUDA build. The control
and candidate retrieval binaries had SHA-256 prefixes `0429735141c5e215`
and `ec609be598bff60a`.

EmbeddingGemma2 used rank eight, alpha 16, global batch three, microbatch
one and 32-token limits. Four 16-update launches ran in control, candidate,
candidate, control order. After three warm-up steps per launch, the mean
of each pair of medians was 229.839 ms for the control and 229.487 ms
for the candidate. All losses and checkpoint hashes matched. Both tracked
peaks were 680,309,589 device bytes. This passes the comparison gate.
The small difference does not establish a throughput improvement.

A separate rank-16 job used microbatch two and alpha 13. Resuming a
control checkpoint at step two reproduced the uninterrupted four-step
losses, optimizer tensors and metadata exactly. Both restores peaked at
784,461,737 tracked device bytes. Two-process comparisons at global
batches two and three also reproduced the control losses and checkpoint
files exactly. With microbatch two these exercise an idle worker and an
uneven split. The native launchers ran over loopback with the repository's
simulated collective library. Physical NCCL and multi-host validation
remain open for these changes.

Inkling 2 Mini used fast arithmetic with 97 targets, 48 decoder visits,
rank eight, two local accumulation steps and a clipping limit of 0.2.
The PR build ran four updates and a separate two-step prefix. Continuing
that prefix for two steps with the new CUDA trainer reproduced all four
losses and both the adapter and optimizer files byte for byte. The
binary SHA-256 prefixes were `99b6cb38675784db` and `100c125e4764d664`.

The graph suite passed 294 tests, the host integration suite passed 125,
and the CUDA frozen-head and Inkling backward suites passed nine and five
respectively. The Inkling Metal trainer and its test target passed arm64
macOS Zig semantic checks on Linux. Apple framework linking, execution,
numerical comparisons and performance measurements require a Mac. Keep
the Metal tape and device kernels until that evidence is available.

### Shared checkpoint layout on 2026-12-15

The same GB10 comparison used the PR control `0429735141c5e215` and
the tape migration build `aebf32f89687d521`. The mean of the warmed
rank-eight medians across both orders was 227.753 ms for the control
and 227.530 ms for the candidate. Both peaked at 680,309,589 tracked
device bytes. All 16 losses and final checkpoint hashes matched for
each pair. The small timing difference is consistent with parity.

The rank-16 step-two restore reproduced the uninterrupted losses and
state exactly at 784,461,737 tracked bytes on both binaries. Two workers
using simulated transport on the same device also matched the control
at global batches two and three. These measurements cover the retrieval
tape change. They do not measure inference or physical multi-GPU scaling.

### Deferred inference segments on 2026-12-15

The ML suite passed 296 tests. The focused integration suite passed 131
checks in each of the host and CUDA Debug builds. The CUDA build required
a working device. Three successive projections with different inputs
matched eager CUDA exactly with one compilation and two schedule hits.
Host cases cover changing roots, weights, row counts and normalization
epsilon. They also check that a change in arithmetic mode invalidates
the cached instructions and that dropping a 513-call chain releases
the graph construction arena.

### Reproducing the CUDA inference comparison

Build `build-plan-inference-bench` in both worktrees with the same pinned
compiler. For the older revision, copy only the benchmark root and its
build wiring from this branch. No model download is needed.

```bash
export ZIG_GLOBAL_CACHE_DIR="$PWD/.zig-cache/global"
zig build build-plan-inference-bench -Dcuda=true -Dmetal=false -Doptimize=ReleaseFast
scripts/compare_plan_inference.sh "$BASE_BENCH" zig-out/bin/bench-plan-inference .zig-cache/plan-pairs
ANTFLY_PLAN_LISTING=1 zig-out/bin/bench-plan-inference
```

The executable runs production BERT and Qwen2 forwards over deterministic
FP32 weights with four layers, width 384, six heads, Qwen2 KV heads two,
intermediate width 1536, batch one and sequences of 16 and 128 tokens.
It alternates two token arrays, tests every output against eager execution,
and hashes all planned outputs. Each launch alternates the order of eager
and planned execution. Five of 56 calls per mode warm up the device.
The first planned call includes segment construction and excludes
model setup, weight upload and the eager reference calls. Timed forwards
include final readback. Command frames are disabled to isolate scheduling.
Peak device bytes cover both modes and are cumulative within a model.
The script runs four launches per binary in balanced order, verifies
hashes, and reports medians of per-launch measurements. A separate
candidate launch saves the warmed operation lists in `listing.log`.
The script checks the node counts, embedding and residual instructions,
four typed attention operations per case, Qwen2 rotary positions and
zero opaque operations in those lists. See `coverage.txt` for counts.
The script does not impose a speedup threshold.

### Single-device CUDA measurements on 2026-12-15

The control for both comparisons was `8c1d4e88e6`. The runs used one GB10,
Zig 0.17.0 from the pinned Nix package and ReleaseFast. The inference
binary SHA-256 prefixes were `24358136ea91b833` and `b5c34d4d7e9d9397`.
The hashes for the first eager reference and all planned outputs
matched across revisions. The largest absolute difference from eager
was about 1.19e-6. Times are microseconds. Eager uses the candidate.

| Forward | Tokens | Control plan | ML plan | p95 control / ML | Eager | Peak bytes, control / ML | Schedules compiled / reused |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| BERT | 16 | 522.6 | 512.8 | 583.5 / 648.5 | 528.1 | 30,472,576 / 30,472,576 | 5 / 53 |
| BERT | 128 | 2693.0 | 2695.3 | 3014.1 / 3059.7 | 1965.3 | 34,995,968 / 34,995,968 | 3 / 54 |
| Qwen2 | 16 | 2056.7 | 2058.1 | 2070.9 / 2070.5 | 2060.8 | 37,029,760 / 37,029,760 | 11 / 269 |
| Qwen2 | 128 | 3973.3 | 3973.0 | 4097.0 / 4026.1 | 3966.1 | 45,550,848 / 45,550,848 | 10 / 270 |

The largest change in median planned latency was a 1.9% decrease for
BERT at 16 tokens. Its p95 increased by 11.1%. Individual p95 values
ranged from 525 to 714 µs on the control and 593 to 710 µs on the
candidate. These short runs do not establish a tail latency improvement.
BERT at 128 tokens took longer under both planners than it did with
eager execution. Investigate the backend execution differences before
using these results to change dispatch policy. This comparison covers
two small FP32 workloads without CUDA frame capture.

Each warmed BERT listing had 49 calls and each Qwen2 listing had 67.
All four lists contained zero `fused_backend_call` entries. The first
passes still made opaque calls while optional operators settled. Across
56 planned forwards, BERT made 35 and 15 such calls at 16 and 128
tokens. Qwen2 made 91 and 45. These are dispatch counts. A fused
launch can serve several tensor instructions. These benchmark inputs exclude paged cache mutation,
reduced precision and backend-specific regions. See the separate
qualification below.

The EmbeddingGemma2 control was `0429735141c5e215`. An initial packed
optimizer build missed the timing gate at 229.021 ms versus 227.985 ms
while builds were running. The final build `2a0bd00ea3c83d4e` fences
mirror conversion and gradient clearing together before publication.
Two blocks in opposite orders used the same rank-eight workload as
above, with three warm-up steps and 13 measured steps per launch.

| Launch order | Control ms | Packed optimizer ms |
| --- | ---: | ---: |
| Control first | 228.195 | 227.179 |
| Candidate first | 227.229 | 227.292 |
| Mean of launch medians | 227.712 | 227.236 |

The final build met the time gate in the control-first block and
missed by 0.063 ms in the candidate-first block. Its mean across
both orders was 0.21% lower. This supports comparable performance.
The measurements cannot isolate the effect of changing the fence.

Each pair reproduced all reported losses and the checkpoint and metadata
hashes exactly. Both builds peaked at 680,309,589 tracked device bytes.
A separate rank-16 job with alpha 13 and microbatch two restored the
control's step-two checkpoint and reproduced the uninterrupted
four-step losses, optimizer state and metadata exactly. Both restores
peaked at 784,461,737 tracked device bytes.

Local tests passed 297 ML cases, 141 focused integration cases each
on host and CUDA, and 25 EmbeddingGemma2 and publication cases.
The Qwen4 trainer passed Zig semantic analysis. These checks cover
the local migration. Apple hardware, multi-GPU runs and multi-host
transport remain unqualified for this revision.

### Paged attention, precision and resident CUDA slots on 2026-12-15

The single-device runs used the same GB10. The original PR control
for Inkling 2 Mini was `99b6cb38675784db`. The optimizer comparison
used the ReleaseFast binary `d8699e47593ac607`, the original packed
checkpoint, fast arithmetic, rank eight, seed seven, two microbatches
per update and a clipping threshold of 0.2. Both four-step jobs
produced exactly the same losses, adapter and optimizer files. The
first two updates clipped and the remaining two did not. The full
jobs both peaked at 19,165,376,240 tracked device bytes. Restoring
the control's step-two checkpoint on the candidate also reproduced
the full trajectory and final files. The adapter SHA-256 begins
`ddca84323929ae26` and the training state begins `399a9c11b56fea22`.
This short fixture tests the update order and exact continuation.
It cannot establish training throughput.

The CUDA frozen-head tests compare clipped and unclipped updates to
fixed FP32 weight and moment patterns. They also exercise accumulation
with a reused window, invalid microbatch indices, overlapping or
truncated buffers, checkpoint integrity and Qwen4 cache identity.
The graph setup and validation run before weight mutation. CUDA
execution itself has no rollback after a failed kernel.

The attention tests cover two distinct cache layouts.

* Four 1,025-token sequences exceed the packet capacity. Repeated
  planned writes of different suffixes matched the fallback output
  and a uniform-attention reference. The duplicate sequence test
  rejected the request before the write counter changed.
* Two reserved FP16 cache entries hold 17 and 33 tokens. A separate
  FP64 softmax reference checked the eager read. Three planned reads
  matched eager exactly. K/V and table pointers, capacity generation
  and device write count remained unchanged.

Host tests change masks, sliding windows, donor flags and sequence
lengths on the same schedule. They exercise failure recovery, explicit
and automatic layer selection and functional grouped attention with
rectangular K/V. Native FP16 and BF16 conversion tests distinguish the
formats with the same FP32 inputs. The BF16 narrowing and widening
test also checks the original input after tracing and ML interpretation
on both native and CUDA backends. FP16 cache storage and native FP16
conversion do not qualify arbitrary CUDA FP16 arithmetic.

The ML suite passed 298 tests. The integration suite passed 150 on
CUDA and 148 on host, where the two physical cache tests skipped.
The ReleaseFast build included the Inkling 2 Mini and Qwen4 CUDA
trainers and passed all nine frozen-head tests. Only Inkling ran a
full checkpoint comparison in this round. The Qwen4 executable
SHA-256 begins `e775326c4a3fa16a`.

The final inference comparison used the same eight-launch method above
and candidate `d56a5d633a311e3f`. Times are microseconds.

| Forward | Tokens | PR median | New median | PR p95 | New p95 | New eager median |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| BERT | 16 | 514.7 | 501.1 | 592.7 | 582.3 | 516.3 |
| BERT | 128 | 2695.6 | 2694.5 | 3034.9 | 3017.5 | 1965.6 |
| Qwen2 | 16 | 2054.9 | 2057.6 | 2069.4 | 2071.0 | 2059.2 |
| Qwen2 | 128 | 3972.0 | 3974.8 | 3993.3 | 4263.3 | 3964.7 |

Output hashes and tracked peak bytes matched the PR in all four
cases. Every warmed listing contained zero opaque calls. Qwen2 at
128 tokens showed a 6.8% higher p95 on this repeat, with less than
0.1% change in the median. The earlier comparison moved in the
opposite direction for p95. Investigate tail latency and the persistent
BERT 128-token gap to eager execution before drawing performance
conclusions. These dense forwards do not measure paged decoding or
optimizer throughput. Metal and physical multi-GPU qualification
remain open for the new paths.


### Packed attention and single-device execution on 2026-12-15

The encoder compiles `training.regions.packedHeads` once for each
direction. The forward program packs Q/K/V, computes scores, widens
for masked softmax and retains FP32 probabilities. A rounded copy feeds
the context projection. The reverse program packs the context gradient,
reuses the saved probabilities and orders the four attention contractions,
softmax VJP, casts and grouped-head reductions. CUDA binds storage and
lowers the steps to the existing pack, unpack, softmax and batched
cuBLASLt operations. Both directions keep the flattened batch by head
geometry. No new numerical kernel is required.

The compiler checks the ordering required by the shared workspace
after optimization. For example, dP must finish reading dC before K
can occupy that space. The KV reductions must publish their gradients
before dQ overwrites the repeated-head scratch. The forward workspace
now reserves a BF16 matrix of exactly batch × heads × sequence² elements
for scores, P, dP and dS. It no longer reserves separate expanded K and V
banks. The admission estimate includes the packed matrix and alignment
gaps in both workspace layouts.

The ReleaseFast control `2a0bd00ea3c83d4e` and candidate
`505d2954275a0edd` used the same prepared retrieval fixture on one
GB10. In both cases the new trainer restored the control checkpoint at
step two. The two prefix and two resumed losses, step-four optimizer
state and metadata exactly matched the uninterrupted control. The
peaks below compare the same restore phase on both binaries.

| Rank | Alpha | Microbatch | Old bytes | New bytes | Final state SHA-256 prefix |
| ---: | ---: | ---: | ---: | ---: | --- |
| 8 | 16 | 1 | 680309589 | 680139349 | `4ac9e641075aa26e` |
| 16 | 13 | 2 | 784461737 | 784121001 | `57d59c74e03687f1` |

One initial timing block and an initial resume attempt stopped during
CUDA context creation with an out-of-memory error on the shared host.
The first timing pair had identical losses and checkpoints. Neither
partial experiment contributes to the timing statistics.

The complete rerun alternated control, candidate, candidate, control at
rank eight, logical batch three, microbatch one and 32-token limits.
All four runs produced the same 16 losses, training state (SHA-256
prefix `7b7cd790c40f4ad0`) and metadata (`886755f53f787946`).
After three warm-up updates, the control medians were 229.453 and
235.051 ms. The candidate medians were 229.454 and 229.992 ms.
The mean of medians met the timing check at 229.723 versus 232.252 ms.
The first pair was essentially tied. The spread between controls is
larger than the mean improvement, so this supports comparable speed
on this fixture.

The ML graph suite passed 299 tests and the CUDA integration suite
passed 152. The host build passed 150 and skipped two CUDA-only tests.
The precision cases exercise recorded FP16 and BF16 conversions, signs
and input preservation, then compare the interpreter and planner on
physical 128 × 128 diagonal weights. Each projection checks an exact
FP32 result after rounding both operands. This covers the cast and
weight contracts for these projections. It does not establish uniform
low-precision arithmetic across a model. The FP16 rounding path uses
three existing device launches and a scratch allocation. Its throughput
was not measured separately.

Run the CUDA microbenchmark from `zig/pkg/inference` with the pinned
release toolchain.

```sh
zig build build-plan-inference-bench -Doptimize=ReleaseFast -Dcuda=true -Dmetal=false
ANTFLY_PLAN_DECODE_BENCH=1 zig-out/bin/bench-plan-inference
```

Each case uses one sequence, two query heads, one KV head of width 64
and 16-token pages. A single changed value row contributes to uniform
attention over the entire prefix. Every write changes sign. Each read
supplies the opposite sign with writes disabled. The expected result
is the stored value rounded to the cache precision and divided by the
visible length. The check rejects stale results, wrong write counts,
host fallback, opaque calls and missed schedule reuse. Only the FP16
case requests advance reservation, which is an FP16 storage feature.
The first attempt also requested it on FP32 and stopped with
`DeviceWriteUnsupported` before timing that format.

All 24 cases over three launches had zero maximum absolute error,
211 schedule reuses in 212 planned calls and no host fallback. Each
interval includes synchronized output readback. The table gives the
median of three launch medians in microseconds. Each launch alternated
dispatch order, discarded five warm-ups and measured 101 pairs per
operation. A write includes the subsequent attention computation.

| Cache | Tokens | Eager write | Planned write | Eager read | Planned read |
| --- | ---: | ---: | ---: | ---: | ---: |
| FP16 | 129 | 21.727 | 21.823 | 19.567 | 19.776 |
| FP16 | 1025 | 46.510 | 46.910 | 44.095 | 44.382 |
| FP32 | 129 | 187.785 | 187.849 | 183.257 | 183.545 |
| FP32 | 1025 | 1523.065 | 1523.178 | 1518.089 | 1518.730 |

This measures a single cache boundary. Full autoregressive throughput,
driver graph replay and multi-sequence scheduler throughput require
separate tests. FP32 cache execution remains much slower in both paths.

For dense forwards, the original control was `24358136ea91b833` and
the final benchmark was `1a959497f9c0798b`. An intermediate build
(`db23b0355d0af0c0`) declined large FP32 linear plus GELU fusion on
SM121. The ordinary cuBLASLt path closed the BERT gap, but peak memory
grew by 786,432 bytes at 128 tokens. The final version retains the
vendor projection and applies GELU to its private output in place.
A separate comparison to that intermediate build reproduced all four
output digests exactly. Final peak bytes matched the original control
for every fixture.

Reproduce the original-to-final comparison with the original benchmark
in `BASE_BENCH`. The default script requires identical output digests.
For this deliberate change of reduction order, the opt-in check accepts
a changed digest only if the eager reference hash is unchanged, each
revision's digest is stable, all old launches have measurable error
within tolerance and every candidate element matches eager exactly.

```sh
ANTFLY_PLAN_ALLOW_EXACT_EAGER=1 bash scripts/compare_plan_inference.sh \
  "$BASE_BENCH" zig-out/bin/bench-plan-inference .zig-cache/plan-vendor-check
```

Times are in microseconds, using the eight-launch method above.

| Model | Tokens | Old plan | New plan | Eager | Old p95 | New p95 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| BERT | 16 | 508.6 | 509.9 | 526.1 | 605.2 | 668.0 |
| BERT | 128 | 2698.8 | 1959.7 | 1969.3 | 3119.5 | 2388.6 |
| Qwen2 | 16 | 2061.9 | 2059.3 | 2064.6 | 2138.7 | 2318.7 |
| Qwen2 | 128 | 3976.8 | 3974.9 | 3960.1 | 4227.5 | 4338.5 |

The BERT 128-token maximum error fell from 1.1921e-6 to zero. The
other three output digests were unchanged. All warmed listings had
zero opaque calls. The measured FP32 projection was 384 to 1536
features. Other shapes may have different crossovers.

An initial final-build run overlapped another inference workload and
showed multi-millisecond stalls even on short inputs. These tables use
a separate rerun after four idle GPU samples. Another process remained
resident and its device memory changed during this run. Qwen2 at 128
tokens had a stable median but per-launch p95 ranged from 4.04 to
6.60 ms for the control and 4.01 to 6.51 ms for the candidate. These
measurements do not establish a tail-latency improvement. Metal and
physical multi-GPU tests remain deferred.

## Residual controllers and attention dispatch on 2026-12-15

On a single GB10 the ML graph suite passed 300 tests. The Debug
`test-training-graph` suite passed all 155 cases with CUDA required.
The host build passed 153 and skipped two. The plan tests include the following checks.

* Changing visibility and nested metadata on reused schedules, including
  an optional backend that accepts, declines, fails and accepts again.
  A separate CUDA test requires the plain 64-wide and grouped 256-wide
  GLiDE entries to produce the value from the selected range. Both
  grouped heads share one KV head. Host fallback fails this check.
* Local relative audio attention compared to native execution on a
  masked sequence, including repeated calls. The semantic trace ends in
  a mask selection and contains no opaque backend instructions.
  Ordinary call scheduling still uses a backend binding for this operation.

The ReleaseFast `test-cuda-inkling2-decoder` suite passed all 16 cases
with the released packed model. The grouped controller path matched
the separate-controller logits exactly at the sampled positions in a
130-token replay with 127 CUDA Graph submissions. Batched image prefill
matched serial greedy tokens with maximum logit difference 0.78294.
That last check covers inference only.

### Cross-version controller checks

The old trainer was `99b6cb38675784db` and the candidate was
`9d24d006e7eca747` (SHA-256 prefixes). The two-chat fixture was
`94c64ec017dce5bd` and the base checkpoint BLAKE3 prefix was
`20b6d48daa04b984`. Both trainers used all targets, LoRA rank eight,
seed seven, learning rate 0.001, two microbatches per update and a clipping threshold of
0.2. Each arithmetic mode has its own control. Compare a fresh
four-update run and a continuation from the old step-two checkpoint
to the old uninterrupted job. The commands under checkpoint compatibility
above exercise the continuation. For the fresh comparison, repeat the
four-update command with the candidate and a fresh output directory.

In both modes, the candidate reproduced all four losses in both
the uninterrupted and split comparisons. The adapter and complete
optimizer state matched the control byte for byte. Each reload was
exact. The table reports SHA-256 prefixes and the tracked peak bytes
for the uninterrupted job, which also matched the control.

| Arithmetic | Final step loss | Adapter | Training state | Peak bytes |
| --- | ---: | --- | --- | ---: |
| Fast | 0.00006163485545 | `ddca84323929ae26` | `399a9c11b56fea22` | 19165376240 |
| GB10 reference | 0.00013137869325 | `27bb8d58fd2b00fd` | `e44c4a2b0412093f` | 19202250736 |

### Timing and coverage

The new inference benchmark `83dd28489d701b4d` matched the previous
`1a959497f9c0798b` on all four output digests and tracked memory peaks.
All outputs matched eager execution exactly. The warmed listings had
49 nodes for BERT and 67 for Qwen2, with four attention instructions
and zero opaque calls per listing at both lengths.

Run on a dedicated host with a fresh results directory. The optional
idle check uses `nvidia-smi` across all visible devices before and after
each timed launch. It can miss work that starts and finishes during
a launch. Leave it off on a shared host for correctness checks.

```sh
ANTFLY_PLAN_REQUIRE_IDLE=1 ANTFLY_PLAN_TAIL_BENCH=1 \
  bash scripts/compare_plan_inference.sh "$BASE_BENCH" \
  zig-out/bin/bench-plan-inference .zig-cache/plan-tail-check
```

The tail mode preserves the short cross-version comparison and adds
four launches of the candidate. Each discards 20 pairs and measures
400 eager and planned pairs per case. Each input runs equally often
in each order. The nearest-rank p95 and p99 include output readback.
Paired deltas subtract eager duration from planned duration before
sorting. `tail.json` summarizes each metric by its median over launches.
`tail-runs.json` retains the individual launch summaries.

The shared-host run passed the numerical and dispatch checks. A second
compute client was present before all four extended launches. Its
reported memory varied from 11,647 to 20,952 MiB. Planned Qwen2 p95
at 128 tokens ranged from 4.38 to 8.85 ms. Planned BERT p95 at 16
tokens ranged from 0.56 to 7.60 ms. These measurements leave the
latency comparison inconclusive. The dedicated-host check separately
rejected a busy host before the first launch.

For cluster requalification, rebuild the exact candidate on the target
host. Repeat the physical NCCL probes, the unequal-length Inkling
comparison at fixed global batch, clipping and exact two-rank resume,
and the GLiDE text comparison. Use fast arithmetic on SM86. Test
multi-rank vision training separately. The earlier two-A6000 results
predate these controller and attention changes.

### Dispatch audit and isolated CUDA comparisons on 2026-12-15

This round used one NVIDIA GB10, Nix Zig 0.17.0, ReleaseFast, CUDA
enabled and Metal disabled. SHA-256 prefixes identify the binaries.
All comparisons are local. No multi-rank or Apple result transfers to
these changes. All 302 ML graph tests passed. The CUDA-required
integration suite passed 162 of 162 tests. The host suite passed 157
and skipped five CUDA cases.

**Which execution decisions moved into the graph?**

* The ordinary plan and interpreter share 13 more arithmetic operations.
  On known shapes the native and CUDA tests executed 39 tensor calls
  across three forwards, reused the schedule and recorded no opaque calls.
  A separate test covers the initial dispatch with missing dimensions.
* The causal readout uses `ml.graph.training.SupervisedSuffix`. It validates
  the row range and element count, selects matching BF16 feature and FP32
  gradient views, zeros the unsupervised prefix and runs the readout
  before decoder backward. Reference arithmetic rounds the complete seed
  once. Inkling still binds its packed decoder tape and attention kernels.
* GLiDE vision compiles a two-instruction effective weight calculation
  and a four-instruction factor backward program per device. The graph
  checks that the product can be overwritten and releases each temporary
  contraction after scaling. CUDA keeps the optimizer-owned allocations
  and performs BF16 rounding in FP32 storage. The CUDA test compares both
  factor gradients with the original contractions, submits an optimizer
  update and checks the resulting weights. Separate directional tests
  cover the shared vision block and the recurrent attention adjoints.

**Single-device training**

Set `ANTFLY_PLAN_REQUIRE_IDLE=1` on a dedicated machine. The comparison
scripts sample compute clients on every GPU before and after the job and
roughly every 500 ms during training. The trainer must be observed. A
single direct child running the same executable is accepted for supervised
workers. Another client, an unverified PID or a failed query rejects the
launch. The sampling interval can miss very short overlaps. Host builds
can still affect timing. One comparison rejected a concurrent CUDA test.
Only complete, isolated training comparisons enter the table.

The two-chat fixture was `94c64ec017dce5bd` and the retrieval job was
`d77452997a5e2150`. The packed Inkling checkpoint stayed mapped across
launches. Control and candidate prefixes were `9d24d006e7eca747` and
`d8c4031f0209c076` for Inkling, `505d2954275a0edd` and
`53a5aa0c4f846023` for EmbeddingGemma2. The table uses the mean of
individual warmed medians in milliseconds. A slower candidate or a larger
maximum tracked device peak fails the gate. The peaks matched in every
comparison.

| Trainer | Updates per job | Launches | Control ms | Candidate ms | Peak bytes | Gate |
| --- | ---: | ---: | ---: | ---: | ---: | --- |
| EmbeddingGemma2 | 16 | 8 | 232.779 | 232.464 | 680139349 | Pass |
| Inkling head | 256 | 4 | 7.450 | 7.450 | 20682817088 | Pass |
| Inkling all, fast | 16 | 8 | 763.251 | 771.963 | 19105447600 | Fail |
| Inkling all, fast | 64 | 4 | 746.771 | 748.951 | 19105447600 | Fail |

For the all-target comparison, the control-first block measured 760.192
versus 765.382 ms. The candidate-first block measured 766.311 versus
778.544 ms in the same column order. The combined slowdown was 1.14%.
The data do not isolate a cause. Retain the tuned device path.

The 64-update follow-up ran after compilation and CUDA tests finished.
Set `INKLING_STEPS=64` for the all-target comparison. In launch order the
medians were 751.825 ms (control), 743.115 ms and 754.787 ms (candidate),
and 741.718 ms (control). The candidate was 0.29% slower overall.
Each binary won one pair. At sampled GPU utilization of at least 80%,
SM clocks ranged from 2398 to 2405 MHz. The final adapter and training
state SHA-256 prefixes were `8b678968fb642fa1` and `231159ff134e1f53` on all four jobs.

All loss and state checks passed. The head comparison uses printed
losses, full endpoint scores and adapter bytes. The all-target comparison
checks the complete optimizer state too. Both fast and GB10 reference
arithmetic resumed the earlier step-two rank-eight checkpoint with two
microbatches and clipping at 0.2. Each matched the uninterrupted four-step
losses, adapter, optimizer state and tracked device peak listed under
cross-version controller checks.

**Synchronized training windows**

For GLiDE decision or vision and Qwen4 or Gemma4 head training, build
both executables with identical window instrumentation. Run the existing
trajectory and resume checks separately. These examples use the paths
from the comparison commands above.

```bash
export ANTFLY_PLAN_REQUIRE_IDLE=1 ANTFLY_TRAIN_BOTH_ORDERS=1
ANTFLY_TRAIN_WINDOW=1 bash scripts/compare_vision_graph.sh \
  "$BASE_GLIDE" "$NEW_GLIDE" "$VISION_JOB" .zig-cache/vision-window
ANTFLY_TRAIN_WINDOW=1 ANTFLY_QWEN4_MODEL_DIR="$QWEN4" \
  bash scripts/compare_frozen_heads.sh qwen4 "$BASE_QWEN" "$NEW_QWEN" \
  "$CHATS" .zig-cache/qwen-window
ANTFLY_TRAIN_WINDOW=1 bash scripts/compare_frozen_heads.sh gemma4 \
  "$BASE_GEMMA" "$NEW_GEMMA" "$GEMMA_JOB" .zig-cache/gemma-window
```

The timing option drains the stream at both loop boundaries. Its mean
includes the first update, host work and in-loop logging. The reported
peak is the CUDA allocator's lifetime physical peak through the end of
the loop, including setup. GLiDE disables trajectory writes for timing
and requires eight or more updates. Frozen heads take 32 updates.
Qwen4 prepares the feature cache and verifies continuation before timing
cache hits. The default four launches run in ABBA order. The second
order adds BAAB. The scripts check identical outputs, then compare the
mean of per-launch update times and the largest peak. Missing or duplicate
markers, invalid durations, zero peaks and inconsistent counts fail.

Run `bash scripts/test_training_sample.sh` for the host parser, ordering
and regression checks. The three CLI entry points passed Zig semantic checks. The window ran
on CUDA. Script fixtures exercised both orders and a deliberately slower
candidate. Matched instrumented binaries and end-to-end model runs are
still required for performance qualification of these paths.

**Inference timing and remaining dispatch**

The plan benchmark compared control `83dd28489d701b4d` to candidate
`3758ed9436a8a540`. The outputs matched eager and the control exactly.
Peaks matched in all four cases. The table gives planned medians in
microseconds for two eight-launch comparisons. Each measured launch
passed the idle checks before and after execution. The first run also
measured the candidate's tail latencies in four separate launches of
400 pairs per case.

| Model | Tokens | Control 1 | Candidate 1 | Control 2 | Candidate 2 | Eager p95 | Planned p95 | Eager p99 | Planned p99 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| BERT | 16 | 516.32 | 528.01 | 518.96 | 516.16 | 539.37 | 520.92 | 720.39 | 681.40 |
| BERT | 128 | 1957.49 | 1955.05 | 1956.55 | 1957.25 | 1976.61 | 1968.28 | 2174.53 | 1990.11 |
| Qwen2 | 16 | 2059.18 | 2059.79 | 2059.57 | 2057.63 | 2071.54 | 2068.59 | 2112.20 | 2075.26 |
| Qwen2 | 128 | 3969.45 | 3972.24 | 3972.01 | 3970.68 | 3964.40 | 3984.70 | 4185.54 | 4279.56 |

Each median difference changed sign between the two comparisons.
`ANTFLY_PLAN_REQUIRE_PERFORMANCE=1` makes any increase in planned
median latency or maximum tracked peak fail the script. The second
comparison used this gate and failed on BERT at 128 tokens. Qwen2 at
128 tokens also deserves investigation against eager execution.
These results do not establish universal speed parity.

The final warmed listings still had 49 BERT or 67 Qwen2 nodes, four
attention instructions and zero opaque instructions. The new per-op
audit in `opaque-dispatch.tsv` counts actual opaque dispatches over the
whole case including startup. BERT had 35 and 15 calls at 16 and 128
tokens. These included linear projections, grouped projections, full
attention, embedding lookup and residual addition. Qwen2 had 91 and
45 calls, including projections, RMS normalization, rotary embedding,
grouped causal attention, embedding lookup and addition. The script
cross-checks the sum against each runtime counter. These are synthetic
inference workloads. They do not establish full capture of production
decoders or removal of model-specific device kernels.

### Single-GB10 training comparisons on 2026-12-16

The control was `701697c54b`, the last physically qualified revision
before the unified graph work. The candidate was `95f247563c`. Both
used the repository's Nix Zig 0.17.0, ReleaseFast, CUDA 13.0 and driver
580.178.04 on the same GB10. Metal was disabled. Only measurement code
was backported to the detached control worktree. The Qwen4 and Gemma4
head programs and GLiDE vision trainer use the same
`cuda_training_window.zig` and the same calls immediately before and
after their update loops on both revisions. Inkling already reported
individual step times.

The head comparisons used both launch orders (ABBA then BAAB, A is the
control). GLiDE and Inkling used ABBA. Each measured launch required
an idle host and an observed trainer PID via
`ANTFLY_PLAN_REQUIRE_IDLE=1`. The client sampler cannot detect every
short overlap. Qwen4 ran while other trainers compiled on the host.
Each revision used its own executable built once per model.

The table shows milliseconds per update. For heads and vision, each
launch contributes one synchronized loop mean, including the first
update. Inkling contributes the median after three warm-up updates.
The comparison averages those per-launch values, with equal weight for
both orders. Delta is candidate time divided by control time minus one.
A positive delta or an increase in maximum tracked device bytes fails
the strict gate. This measures update time. Setup, full-model loading,
initial and final scoring, checkpoints and export are outside the timed
comparison.

| Workload | Updates | Launches | Control ms | Candidate ms | Delta | Control peak bytes | Candidate peak bytes | Gate |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| Qwen4 head | 32 | 8 | 13.2964 | 13.4210 | +0.936% | 2064633976 | 2064633976 | Fail |
| Qwen4 head | 256 | 8 | 12.8973 | 12.8785 | -0.145% | 2064633976 | 2064633976 | Pass |
| Gemma 4 head | 32 | 8 | 1.3277 | 1.3143 | -1.014% | 11956134340 | 11956134340 | Pass |
| Gemma 4 head | 256 | 8 | 0.8989 | 0.8983 | -0.064% | 11956134340 | 11956134340 | Pass |
| GLiDE vision | 10 | 4 | 1758.8846 | 1729.3502 | -1.679% | 54166252776 | 53275819880 | Pass |
| Inkling all targets | 64 | 4 | 751.1105 | 751.2051 | +0.013% | 19105447600 | 19105447600 | Fail |

**Inputs and correctness checks**

* Qwen4-35B-A3B-NVFP4 used RadixArk revision
  `b5e5f103d0413640b83981af5b9cb932fd0e6d53`. Two questions about
  a blue square both had the answer "Cobalt". The eight supervised
  tokens used batches of three with a short tail. The control built
  the shared feature cache. Both revisions used cache hits for timing.
  All printed losses and gradient norms, feature and head digests,
  final NLLs, adapters and optimizer states matched. Restoring the
  control's step 16 or 128 on the candidate reproduced the corresponding
  uninterrupted 32- or 256-step result. The 256-step train NLL went
  from 3.358641 to 0.000073.
* Gemma 4 E4B used the Q4_0 GGUF checkpoint, two distinct next-token
  examples (Paris and Tokyo) and cached logits. Both heads used rank
  four and seed seven. Every printed update, final score and adapter file
  matched. The head CLI does not export the AdamW state.
* GLiDE-27B used a training image and a separate evaluation image, batch
  one, the last vision block and merger, rank four, alpha eight, and
  learning rate 0.001 for ten epochs. The targets were QKV, attention
  output, both MLP projections and both merger projections. Trajectory
  writes were disabled. The ten step losses, full report and adapter matched byte
  for byte across all four runs. Load times ranged from 62.2 to 127.6 s,
  compared with 17.3 to 17.7 s per update loop. Both candidate launches
  saved 849.18 MiB of tracked device memory.
* Inkling 2 Mini used the packed release, fast arithmetic, all 97 targets,
  rank four, seed seven and the two-chat fixture `94c64ec017dce5bd`.
  A read-only mapping retained the packed checkpoint across launches.
  All 64 losses, the adapter and the complete optimizer state
  matched the control.

The short Qwen4 window was about 0.43 seconds. Its timing miss did
not persist at 256 updates. The longer Gemma 4 pairs varied from 4.90%
faster to 6.02% slower. Inkling was 0.461% slower in the first pair and
0.431% faster in the second. The pooled 0.095 ms increase misses the
strict threshold. These small samples cannot establish a repeatable
slowdown or a speed advantage for either head or Inkling. GLiDE vision
used less memory and ran faster in both pairs. This result covers one
device with one image per split. Distributed vision training and
generalization remain untested.

**Reproduction**

Use the comparison commands above with the same inputs and fresh
output paths. Set `ANTFLY_HEAD_STEPS=256` to extend the 32-step head
check. The script validates the count and resumes Qwen4 at half the
requested budget. Set `INKLING_STEPS=64` for the all-target comparison.
Use `ANTFLY_TRAIN_BOTH_ORDERS=1` for the heads and omit it for vision
and Inkling. Enable `ANTFLY_TRAIN_WINDOW=1` for heads and vision only.

| Program | Control SHA-256 prefix | Candidate SHA-256 prefix |
| --- | --- | --- |
| Qwen4 | `bbb22b5851a642d1` | `c424a795aff44810` |
| Gemma 4 | `a3b6472f7f2e9b54` | `241a91a02440a386` |
| GLiDE | `18f6dc6a8da19ffd` | `c585c7340194452b` |
| Inkling 2 | `23eff2db81ebf4c8` | `7813d1fc6551c53c` |
