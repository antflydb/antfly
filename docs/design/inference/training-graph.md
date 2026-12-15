# Shared graph execution for fine-tuning

[Issue #2128](https://github.com/antflydb/antfly/issues/2128) connects
[plan execution](plan-execution.md) with graph training. Start with an
existing operator in `ml.graph` whenever it can express the computation.
Keep model dimensions, state and optimizer policy in the trainer. Device
owners implement kernels and provide typed views of resident buffers.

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

The generated plan vtable records operations and lowers each segment through
the trace backend into the ML graph. Host slices and requests are consumed
before their storage identity can change. Otherwise an embedding ID or
runtime input could become a constant. Keep plan fusion off during capture.
Differentiate before applying device-specific rewrites. Capture owns temporary
plan handles and the tracer owns its IR. The session owns the differentiated
graph, input mapping, liveness and cached execution plans. Release the tracer
after compilation. Rebind inputs by their original IDs on each execution.
Reuse the session for its model and input shape. Scope guides to the same
semantics, shape and backend capabilities. Inference model and GPT captures
use this same recorder on cache misses.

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
| EmbeddingGemma2 | `ml.graph.checkpoint.Segments`, `training.jointVjp`, `Linear`, `LowRank` and `Attention` | BF16 packing, F32 softmax VJP, fused retrieval loss and transactional state |
| Inkling 2 | Checkpoint visit order, `training.TiedVjp`, `training.Update`, CUDA grouped attention products, route grouping, packed expert and streaming attention graphs | Expansion kernels, router derivatives, streaming kernel geometry, residual adjoints, Metal tape and CUDA replay buffers |
| Frozen vocabulary heads for Inkling 2, Qwen4 and Gemma 4 | `training.Update.single`, `LowRank` and gradient norm reduction | Feature staging, projection arithmetic and optimizer kernels |
| GLiDE decision adapters | Seeded ML graph, resident program and seeded trainer | CUDA projection and reduction policies |
| GLiDE vision | Rotary attention and recurrent graphs, `FeedForward`, dense weight gradients and resident optimizer transaction | Rotary and striped scan kernels, activation and norm primitives, frame ownership |
| GLiNER 2.5 boundary | Immutable graph, seeded, staged or recomputed training in `gliner/boundary_train_step.zig` | Backend setup, bounded cache and resident weights |
| Laya | Explicit ML graph and seeded trainer in `laya/training.zig` | Frozen weight binding and Metal buffer residency |
| Real-autodiff trainers including GLiNER and Gemma | ML builder, autodiff, interpreter or compiled session | Architecture binders and separately selected optimized routes |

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
Other typed schedules, including the retrieval tape and grouped K8
contractions, still execute directly. Cross-region optimization and
higher derivatives are outside this path.

Independent conversations use a local mean followed by rank averaging,
norm, optional clipping and update. The joint retrieval objective first
sums disjoint embedding rows, then computes its loss and seeds. Workers
replay their own rows and sum the gradients. Averaging again would divide
the update by world size. Keep state agreement, pause, resume and export
outside those regions.

The ML slot allocator, physical buffer planner and plan arena share a
stable best-fit policy. Graph slots respect last use and aliasing. The
physical planner also checks backend and storage class. Arena placement
can split and coalesce byte ranges. Typed checkpoint views and replay
arenas use checked alignment. Keep packed storage and device workspaces
in the device admission budget.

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
