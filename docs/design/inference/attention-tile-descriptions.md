# Attention tile descriptions

`zig/lib/tile/src/attention.zig` describes attention as data, and
`attention_gpu.zig` renders that description as CUDA or Metal source. This
document covers the extension that lets one description express the encoder
and unmasked attention kernels that serve the plan path today:
`unmaskedAttention*`, `scaledDotProductAttention*`, `encoderLocalAttention`
and the head-major region route. Those kernels are hand-written, or are
text moved into Tile families without a description.

The goal is the plan-parity goal. The plan path reaches attention through
backend ops, and those ops reach kernels through Tile descriptions. Each
family of hand-written attention kernels is replaced by one mechanism-named
description, emitted by tile codegen. It must give bit-identical outputs to
the frozen original for every model that uses it, agree with an independent
F64 reference, and be no slower. The original and its model-named symbol
are then deleted. Moving source text into `lib/tile` earns no credit
(`kernel-authoring.md`).

## What the description holds

Before this change, `Attention` held `head_dim`, `queries_per_block`,
`kv_group` and a runtime causal flag. Those fields and their defaults are
unchanged. An `Attention` with only them set (`isOriginal()`) keeps its
vector CPU lowering and its rendered source byte for byte, so the Whisper
tile model needs no change. The new fields:

| Field | Values | Meaning |
|---|---|---|
| `layout` | `token_major`, `head_major` | Projection rows with heads side by side (`ld_*`), or dense `[batch, heads, tokens, head_dim]` |
| `key_order` | `rows`, `columns` | Head-major K as `[keys, d]` or the transposed `[d, keys]` plane a score GEMM consumes |
| `storage` | `q`/`k`/`v`/`out`: F32/F16/BF16; `operand`; `probabilities` | Buffer element types, plus the two explicit rounding points described below |
| `mask.causal` | `none`, `runtime`, `always` | `j <= q_offset + i` |
| `mask.window` | bool | Symmetric band `abs(q_offset + i - j) <= window`. A window at least as long as the keys admits every key, matching the existing `radius >= seq` convention |
| `mask.key_padding` | `null`, I64/U32/U8 | Zero masks a key. Indexed by token row |
| `mask.query_padding` | bool | Self-attention: a masked query sees no key and writes zero |
| `mask.segments` | bool | Keys are visible only within the query's segment id |
| `mask.ragged` | bool | Packed variable-length batches (`seq_starts`). Token-major only |
| `bias` | `none`, `additive`, `relative` | `bias[b·sb + h·sh + i·sq + j·sk]` with runtime strides (covers per-head, per-batch and strided bias), or a clipped relative-distance table `[heads, 2R+1]` |
| `scale` | source `param`/`rsqrt_head_dim`/`constant`; apply `query`/`score`/`score_rn` | Where the scale comes from, and whether it multiplies Q before the dot, the finished dot, or the dot with an unfused round-to-nearest multiply |
| `dot` | accumulate `contract`/`fma`/`separate_rn`; shuffle `xor`/`down` | Per-lane dot arithmetic and the warp tree |
| `softmax` | exp `precise`/`fast`; `finite_guard`; normalize `output`/`probabilities`; final `divide`/`reciprocal`; max_init `neg_inf`/`lowest`; reduce `serial`/`warp_partials`/`tree`; combine `shuffle`/`pairwise`/`serial`; `tree_threads`; `rn` | The softmax arithmetic contract |
| `head_dim`, `max_head_dim` | `head_dim = 0` reads `Params.head_dim` at run time, up to `max_head_dim` | Lanes past the head dim are guarded (lane tails), so any head dim works on the lane schedules |
| `optional_bias` | bool | The bias applies only when `Params.bias_present` is set, like an original that tests a null bias pointer |
| `schedule` | `warp_per_query`, `thread_per_output`, `row_block` (`dot`: `warp_per_key`, `block_per_key`), `query_tile`, `matrix_tile` (`shared`, `registers`, `fragments`) | Work decomposition |
| `split` | `null` or `{ keys }` | Split-K stage plus merge |

Every policy is rendered as written. The exponential is `expf` or `__expf`
(`precise::exp` or `fast::exp` on Metal). Round-to-nearest arithmetic is
`__fadd_rn`/`__fsub_rn`/`__fmul_rn`/`__fdiv_rn` on CUDA; Metal has no such
intrinsics, so `#pragma clang fp contract(off)` covers those kernels. The
reduction trees are spelled out shuffles and shared-memory loops, never a
`simd_sum` whose order is unspecified. NVCC contracts `a * b + c` by
default, so `contract` emits exactly that shape, and the frozen originals'
expression shapes are part of the contract.

### Rounding contract

Scores, the running maximum and sum, and the output accumulator are always
F32. There are two explicit rounding points:

- `storage.operand` rounds Q, K and V where a schedule stages them. That is
  the F16/BF16 MMA operands of the matrix schedules, or every load of the
  others. F32 means no rounding. With `scale.apply = .query`, the scaled
  query is rounded, not the raw one.
- `storage.probabilities` rounds each probability before it multiplies V.
  The denominator always sums the unrounded F32 probabilities. This matches
  every existing tensor-core kernel (`sum += p` and
  `probabilities[...] = __float2half_rn(p)`).

The output is converted to `storage.out` once, at the store.

### Schedules

| Schedule | Grid | Threads | Description |
|---|---|---|---|
| `warp_per_query` | (⌈tq/qpb⌉, heads, batch·splits) | 32·qpb | The original: one SIMD group per query row, online softmax per key, lanes own `d = lane + 32t` |
| `thread_per_output` | ⌈batch·tq·heads·D / threads⌉ | `threads` | One thread per output element, scores recomputed in two passes (`antfly_attention_f32`) |
| `row_block` | (tq, heads, batch·splits) | 32·warps | One block per row. Warps score keys `warp, warp+W, ...` into dynamic shared memory with lane-split dots. The maximum and denominator use the described reduction, then threads own output elements |
| `matrix_tile.shared` | (⌈tq/M⌉, heads, batch) | 32·warps | WMMA 16×16×16 (CUDA) or `simdgroup` 8×8 (Metal). F16/BF16 operands and probabilities, F32 scores and output tile in shared memory, rescaled between N-key tiles. Dynamic shared memory laid out by `matrixShared` |
| `row_block`, `block_per_key` | same as `row_block` | 32·warps | The block scores one key at a time: each thread strides the head dim, then a shared halving tree runs over every thread (`antfly_attention_f32_block`) |
| `query_tile` | (⌈tq/Q⌉, heads, batch) | 32·Q | One warp per query row. K and then V are staged through shared memory `key_tile` rows at a time for every warp. Each warp keeps its own scores and runs its softmax with no block reduction. A `tree` over `tree_threads` is folded per lane in halving order, so it equals the single-row block tree (BERT `_q8`/`_q16`) |
| `matrix_tile.fragments` | (⌈tq/M⌉, heads, batch) | 32·warps | CUDA WMMA with the output in accumulator fragments. Each pass rescales its rows by a store, an F32 multiply and a reload through scratch that aliases the scores. Probabilities are staged in registers and published after every score read. The arithmetic is the `shared` mode's (`tc_f16_m64`) |
| `matrix_tile.registers` | same | 2·M/16 warps | CUDA only: PTX `mma.m16n8k16` with `ldmatrix`, scores and output fragments in registers, four-lane row reductions (the `antfly_gemma4_vision_attention_registers` schedule, generalized to M, N, D) |

The split-K stage writes one record of `head_dim + 2` floats per
(batch, query, head, split): the unnormalized P·V, the maximum and the
denominator. The merge (`<name>_merge`, one SIMD group per row) joins the
records in split order:

```
M = max mₛ
L = Σ lₛ·exp(mₛ − M)
O = Σ oₛ·exp(mₛ − M)
out = O / L
```

A split with no visible key contributes zero.

`Attention.withLayout` and `renderLayouts` emit one export per layout and
key order: `<name>_token_major`, `<name>_head_major` and
`<name>_head_major_key_columns`. The launcher picks the export where an
original read a runtime layout flag.

`attention.ScoreSoftmax` describes the row softmax over materialized scores
that runs between vendor score and value GEMMs. The scores are dense
`[batch, heads, rows, width]`. A key is masked by key padding, by a masked
query, or by falling outside a nonzero window (zero admits every key, as in
the original). It takes the exponential, `rn` arithmetic, the shuffle and a
thread count. With 32 threads, the warp tree's lane 0 is broadcast. Wider
blocks fold one partial per warp in warp 0. It has its own F64 oracle
(`scoreSoftmaxReference`), F32 lowering (`scoreSoftmaxRun`) and renderer
(`renderScoreSoftmax`).

`attention.launch` and `attention.mergeLaunch` return the grid, thread count
and dynamic shared bytes. `attention.Params` is the one by-value launch
record (CUDA) or `constant&` (Metal) for every rendered kernel. Buffers bind
in this order: q, k, v, then out (or partials), then mask, segments,
seq_starts and bias, each only if the description declares it. Admission
is the host's job: a row block returns when a row's visible span exceeds
`max_keys`, and the Metal matrix tile must fit 32 KiB of threadgroup memory,
which the renderer checks.

`validate` rejects descriptions a renderer cannot honor. Examples: lane
schedules need `head_dim % 32 == 0`; matrix tiles need F16/BF16 operands
with matching probabilities, `-inf` initialization and a finite guard;
split-K is not allowed with `thread_per_output`, with normalized
probabilities, or with matrix tiles; ragged batches must be token-major.

## CPU lowering and reference

`attention.reference` is the independent F64 oracle. It computes the
logical attention of the description (layout, masks, bias, scale) with no
schedule, rounding point or reduction order, and it allocates nothing.
`attention.runScalar` is the F32 CPU lowering of every description. It
follows the schedule's softmax form (online per key, online per tile, or
two-pass), the scale association, the three rounding points, the masks and
bias, and the split-K merge order. Warp trees and the target exponential
belong to the GPU. `attention.run` keeps the vector path for original
descriptions and dispatches extended ones to `runScalar`.

## Tests (phase 1, laptop)

The tests in `zig/lib/tile/src/attention_tests.zig` run under
`zig build test-tile-kernels`:

- The CPU lowering agrees with the F64 oracle within 2e-5 for the warp,
  thread and row schedules in F32. The cases cover GQA, causal with an
  offset, key padding, head-major with transposed keys and an additive bias,
  ragged batches with segments, and a window with relative bias.
- Every arithmetic contract stays within F32 rounding: `separate_rn` with
  `score_rn`, the tree reduction and `lowest`; serial reduction with
  normalized probabilities; `fma` with a fast exponential, the finite guard
  and pairwise combining; and the reciprocal store.
- The rounding points are modeled. F16 matrix tiles, with key padding and a
  window, stay within 4e-3 of the F64 oracle, and their error is more than
  8× that of the F32 row schedule. BF16 storage stays within 2e-2. The
  register tile with an F16-rounded prescaled query is also checked.
- Split-K, for the warp and row schedules, merges to the F64 result,
  including splits that see no key.
- Fully masked queries write zero, and original descriptions keep the
  original lowering.
- `validate` rejects each unsupported combination.
- The launch contracts are checked, including the matrix shared layout,
  whose tile origins are 32-byte aligned for WMMA and simdgroup loads.
- The CUDA and Metal renderers emit the described ABI, intrinsics, rounding
  points and reduction trees.

Phase 2 laptop work added more tests:

- block-per-key dots, runtime head dims (40, 72, 96, 128, 200), lane tails
  and optional bias, present and absent
- query tiles with the per-lane 128-thread tree, warp partials with masks,
  and serial with normalized probabilities
- fragment-accumulated F16 tiles, including their aliased shared layout
- the score softmax with masks and windows against its F64 oracle
- render checks for every new schedule, the per-layout exports and the 32-
  and 1024-thread softmax, plus validation of each new constraint

`zig/lib/tile/tools/attention_gpu_check/` (`run.sh`) renders every sample
description, compiles the Metal source, generates seeded inputs with the
F64 and CPU-lowering outputs, and dispatches each kernel on the Mac's GPU
under `~/laptop-gpu.lock`. It prints max |gpu − f64| against a bound set by
the description's coarsest rounding point. Its cases are the nine Attention
samples that render for Metal plus the 32- and 1024-thread score softmax.

The six Metal sample kernels (thread, warp split with its merge, two row
blocks, BF16 ragged row block, F16 matrix tile) compile with
`xcrun metal -std=metal3.2` with no errors or warnings. The CUDA source
renders, but the laptop has no CUDA toolchain, so the CUDA compile check is
the first phase 2 step on glowworm.

## Mapping the CUDA family (phase 2)

These are the descriptions that must replace each kernel with bit-identical
outputs. "Gap" marks IR work still needed before the mapping is exact.

| Kernel (symbol) | Users on the plan path | Description | Gap |
|---|---|---|---|
| `antfly_attention_f32` | `sdpaLaunch` fallback above 512 rows (diarizer `unmaskedAttention` fallback, BERT family, CLAP, Parakeet, ModernBERT), `causalSelfAttention`, `runAssignedDenseAttention` | `thread_per_output{256}`; key_padding I64; causal runtime; additive bias with strides for `bias_mode` 1/2; rsqrt_head_dim·score; `lowest`; precise | Uses `renderLayouts` (one export per layout). The original's per-term dot is `Dot.native` (`score += q·k`), which matches `contract`. Use runtime `head_dim`, so `rsqrtf` runs at run time as in the original |
| `antfly_attention_f32_block` | the ≤512-row, head_dim ≤128 fallback of `launchAttentionF32` | `row_block{4, 512, block_per_key}`; runtime head dim up to 128; tree over 128 with plain `+`; finite guard; per layout | None left (`row_block_dot` in the tests) |
| `antfly_gliner_encoder_attention_f32`, `antfly_laya_attention_warp_f32` (`antfly_small_warp_attention_impl`) | `encoderLocalAttention`, `sdpaUnmaskedAttention` F32, the diarizer query tiles `warp_f32`, Gemma 4 vision, video, the Whisper encoder | `row_block{4, 8192 or 512}`; key_padding I64; window; rsqrt_head_dim·score; dot `down`; `warp_partials` + `pairwise`; finite guard; divide | None found by reading. `head_dim` 64 and 128 become two specializations |
| `antfly_gliner_encoder_attention_tc_f16` | GLiNER2.5, Whisper F16 encoder, diarizer `tensor_core_f16`, Gemma 4 vision | `matrix_tile.shared{32, 64, 8, skew 8}`; F16; constant 0.125·score; fast exp; `down` shuffles; window; key_padding I64 | None found by reading. Tile assignment, the macro softmax order and the zero-staged masked keys match |
| `antfly_gliner_encoder_attention_tc_f16_m64` | the same, for seq ≥ 2048 unbounded | Same arithmetic at M64. Its output lives in WMMA fragments, rescaled by store/scale/reload through scratch aliased with the scores | `matrix_tile.fragments{64, 64, 8}`. None left (`matrix_fragments` in the tests) |
| `antfly_gemma4_vision_attention_registers` | Gemma 4 vision F16 (SM89, GB10) | `matrix_tile.registers{64, 64, 8}` | The admission's fixed 12 heads becomes a grid extent. Already ported |
| `antfly_attention_f32_bert_prefill_s256_hd64` (+`_q8`, `_q16`, `_mma`) | head-major BERT prefill through graph and plan tensor dispatch | `row_block{8, 256}`, head-major, `separate_rn` dot, `down`, constant 0.125·score, tree over 128 with `rn` | `_q8`/`_q16` (the default `exact` mode) map to `query_tile{8 or 16, 32, 256}` with the 128-thread tree folded per lane (`query_tile` in the tests). `_mma` is opt-in and goes if no slower path needs it |
| `antfly_head_major_attention_f32` | `AssignedHeadMajorAttention` (graph region) | `row_block{4}`, head-major, rows or columns keys, `score_rn` with param scale, additive strided bias, `serial`, normalize probabilities, `lowest` | Runtime head dim up to 256 with lane tails, optional bias, keys as rows or columns (`row_tails` in the tests). None left |
| `antfly_embedding_gemma2_training_softmax_f32` (field `row_softmax_f32_warp32`) | `tryUnmaskedTiledF32Attention` above 1,024 columns (between cuBLASLt GEMMs), primitive softmax, DiffusionGemma vision, EmbeddingGemma2 training | `ScoreSoftmax{32 or 1024 threads, key/query padding, window, rn, precise, down}` | None left. Training loads the symbol by name in `encoder_multimodal.zig` |

Phase 2 steps on glowworm, after the other CUDA attention work finishes:

1. Done on the laptop: the IR gaps above are closed, with F64-oracle tests
   and render checks.
2. Compile every rendered CUDA description with nvcc 13.2 (`--fmad=true`,
   as the inference image builds).
3. Run the bit-identity harness below.
4. Time each pair under `flock ~/gpu-timing.lock`. The generated kernel must
   be no slower at every admitted shape.
5. Register the descriptions as mechanism-named tile families
   (`attention.unmasked.*`). Switch the launchers in `kernels.zig` to
   `attention.launch` geometry, and delete the originals and their
   model-named symbols. Update the `bundledSymbol` overrides, the
   `encoder_multimodal.zig` name, `regen-cuda-artifacts.sh`
   `required_symbols`, the `native-program:entry` markers and the ownership
   inventory.
6. Regenerate PTX and images, and re-bind the Q4 receipts.

## Phase 2 status (CUDA)

Every family below is a description in
`zig/pkg/inference/src/tile/attention_unmasked.zig`, rendered by tile
codegen into `inference_cuda_kernels.cu`. Each launches through
`attention.launch` geometry from `ops/cuda/kernels.zig`. The original
kernel and its model-named symbol are deleted, and the symbol is listed in
`regen-cuda-artifacts.sh` `retired_symbols`.

| Family | Generated exports | Replaces | Bit identity vs frozen |
|---|---|---|---|
| 1 window rows | `antfly_attention_window_rows_f32` | `antfly_gliner_encoder_attention_f32`, `antfly_laya_attention_warp_f32`, the hand-written `antfly_small_warp_attention_impl` | identical at every case (79edf25 baseline) |
| 2 window tiles | `antfly_attention_window_tiles_f16_d64`, `_m64_d64` (WMMA fragments) | `antfly_gliner_encoder_attention_tc_f16`, `_tc_f16_m64` | identical (a3a8580 baseline) |
| 3 register tiles | `antfly_attention_register_tiles_f16_d64` (any head count) | `antfly_gemma4_vision_attention_registers` | identical |
| 4 dense rows / threads | `antfly_attention_dense_rows_f32_{token,head}_major`, `antfly_attention_dense_threads_f32_{token,head}_major` | `antfly_attention_f32_block`, `antfly_laya_local_attention_f32`, `antfly_attention_f32` (and `block_local_attention.cuh`) | identical with and without a bias (the first rendering blocked the original FFMA contraction; fixed) |
| 5 exact encoder rows | `antfly_attention_exact_rows_f32_d64`, `_query_tile8_`, `_query_tile16_` | `antfly_attention_f32_bert_prefill_s256_hd64`, `_q8`, `_q16`, the hand-written `antfly_bert_prefill_hd64_impl`; the opt-in `_mma` and its `tensor_core` mode are dropped | identical |
| 6 region rows | `antfly_attention_region_rows_f32_head_major{,_key_columns}` | `antfly_head_major_attention_f32` | identical |
| 7 score softmax | `antfly_attention_score_softmax_f32_t32`, `_t1024` | `antfly_embedding_gemma2_training_softmax_f32` on the inference route (`row_softmax_f32_warp32`); EmbeddingGemma2 training keeps its own symbol | identical |
| 8 flash rows | `antfly_attention_flash_rows_f16_d64_w4`, `_w8` (`MatrixAccumulate.warp_rows`) | `antfly_flash_attention_unmasked_f16_hd64_w4`, `_w8` (Whisper encoder flash) | identical |

Fast tensor-core tiles (`tiles(width, layout)`, widths 32/64/72/128, both
layouts, `warp_rows` flash schedule, F16 operands and probabilities,
optional I64 key padding) are new, reference-validated rather than
bit-identical, and the default for:

- the `bert_encoder` profile in `sdpaLaunch` (BERT-family embedders,
  rerankers);
- 16-head width-72 vision attention in `sdpaUnmaskedAttention` (the
  Gemma 4 A4B vision tower), in place of the F32 vendor products.

`ANTFLY_INFERENCE_CUDA_ATTENTION_TILES=0` restores the F32 kernels.
Against F64 they measured 1.7e-4 (width 32), 1.2e-4 (64), 2.5e-4 (128) and
7.6e-5 (72). End to end, all-MiniLM-L6-v2 at 8 × 510 on the plan path went
from 283 to 17.4 ms (PyTorch fp32 17.3), and bge-base from 633 to 87.5 ms.
The A4B image's first token went from 579 to 335 ms (llama.cpp 375).
Tables are in `plan-execution.md`, "Encoder attention as tile descriptions
on CUDA".

## Frozen-original bit-identity harness (glowworm)

The harness answers one question per kernel and shape: given the same
input bytes, does the generated kernel write the same output bits as the
original that production runs today? It also measures both against the
independent F64 oracle, their native resources, and their time.

**Frozen originals.** The reference is the shipped binary code, not a
rebuild. The harness loads the baseline commit's
`src/ops/cuda/artifacts/inference_cuda_kernels.fatbin` (and
`inference_cuda_kernels_sm89.cubin`) into a separate CUDA module with
`cuModuleLoadData`. It reads the bytes with `git show <baseline>:<path>`, so
deleting the originals from the production image later does not remove the
reference. The baseline SHA and the SHA-256 of each blob go in the receipt.
The originals are launched through their historical names with the
geometry their current launchers in `kernels.zig` use: grid, block size,
dynamic shared bytes and argument packing. That geometry is copied into the
harness as a frozen table, so a launcher change can't move the reference.

**Candidates.** The candidates are the rendered descriptions
(`attention_gpu.renderSource` / `renderScoreSoftmax`), compiled by nvcc 13.2
with the production flags from `regen-cuda-artifacts.sh`: the same `-arch`
list, `-O3`, `-std=c++17` and NVCC's default `--fmad=true`. They are loaded
as a second module and launched with `attention.launch` geometry and an
`attention.Params` record. After the tile families are registered, the
candidate is the regenerated production fatbin itself, and the run is
repeated against it.

**Driver.** The driver is a Zig test in the CUDA build
(`src/ops/cuda/attention_bit_identity_test.zig`). It runs only when
`ANTFLY_ATTENTION_FROZEN_BASELINE=<sha>` is set:
`zig build test -Dstrip=true -Dcuda=true -- --test-filter "attention bit identity"`.
It links `antfly_tile`, so the descriptions, the F64 `reference` and
`attention.launch` are the same code the renderer uses. Each case writes
one JSON line to a receipt under the worktree's `.tmp/`:

- kernel and shape
- identical: yes or no
- the mismatch count, first index and ULP histogram
- each side's maximum error against F64
- registers, local memory and shared memory
- median times

**Inputs.** Every case is generated from a fixed seed. The value classes
are:

- uniform [-1, 1]
- scaled by 30, so the exponential saturates and the running maximum moves
- rows of near ties
- -0.0 and exact zeros
- a single visible key
- fully masked rows and batches

NaN and infinity inputs are excluded: the originals do not define their
propagation.

Masks cover none, padded tails, interior holes and a fully masked batch.
Windows cover radius 0, 1, seq − 1 and ≥ seq. Causal cases (with offsets)
are for the `attention_f32` users. Every sequence is run at `tile − 1`,
`tile` and `tile + 1` around each tile and split boundary.

**Shapes per family:**

| Family | Shapes |
|---|---|
| warp F32 (`gliner_encoder_attention_f32`, `laya_attention_warp_f32`) | diarizer steps 257, 374, 513, 684, 1101; GLiNER 512, 2048, 7999; Laya ≤ 512 at head dims 64 and 128; video |
| F16 tiles (`tc_f16`, `tc_f16_m64`, `gemma4_vision_attention_registers`) | GLiNER 512–7999 at 28 heads; Whisper 1500; diarizer steps; Gemma 4 vision 512, 2048, 3136 at 12 heads, batch 1–4 |
| block and thread F32 (`attention_f32_block`, `attention_f32`) | 1–512 and 513–2048 rows, both layouts, bias modes 0/1/2, causal; head dims 32, 64, 72, 128 |
| BERT (`bert_prefill_s256_hd64`, `_q8`, `_q16`) | S256 D64, batch 1–32, 12 and 16 heads |
| head-major region (`head_major_attention_f32`) | key rows up to 1024, head dims 32–256 including tails, keys as rows and columns, with and without bias |
| row softmax (`embedding_gemma2_training_softmax_f32`) | widths 1025–8192 at 32 and 1024 threads, plus the training shapes with mask and radius |

**Verdict.** The gate is bitwise equality of every output word; +0 and −0
are distinct. Both sides must also be within the family's tolerance of the
F64 oracle. A baseline that misses the oracle is a failure, never an
excuse. A mismatch is diagnosed from SASS before the description is
changed. In this order, compare:

1. FFMA against FMUL+FADD formation (contraction shape)
2. MUFU.EX2 against the `expf` sequence
3. a constant-folded `rsqrtf`
4. the reduction partition, which follows from the block size

**Op and model level.** Kernel identity is necessary, not sufficient.

- Ops: after a launcher switches to a description, the same ComputeBackend
  op (`unmaskedAttention*`, `scaledDotProductAttention*`,
  `encoderLocalAttention`, the head-major region route,
  `tryUnmaskedTiledF32Attention`) runs on the baseline binary and the
  candidate binary with identical inputs, and its output bytes are
  compared.
- Models: `qualify_kernel_families.py` compares exact outputs per model,
  baseline revision against candidate:
  - diarizer frame probabilities
  - GLiNER2.5 logits
  - Gemma 4 vision embeddings
  - BGE-M3 / BERT embeddings
  - Whisper transcripts and logits
  - EmbeddingGemma2 video embeddings

**Resources and time.** `check_cuda_native_programs.py` records registers,
spills and shared memory for both sides. Timing runs under
`flock ~/gpu-timing.lock`:

- each admitted shape is warmed, then timed with CUDA events
- 30 or more launches per side, paired A/B/B/A order
- an A/A control sets the noise band

The candidate's median must be within that band of the baseline's or
faster. Build steps take `flock ~/zig-build.lock` and never hold the GPU
lock. They need at least 50 GB free (`free -g`) and run in a tree of this
work's own under `~`.

**Migration order.** Each step lands with its launcher switch and the
deletion of its original:

1. warp F32 → `row_block`
2. `tc_f16` → `matrix_tile.shared`
3. Gemma 4 registers → `matrix_tile.registers`
4. `tc_f16_m64` → `matrix_tile.fragments`
5. block and `attention_f32` → `row_block` `block_per_key` and `thread_per_output` per layout
6. BERT → `query_tile` and `row_block`
7. head-major region → `row_block` with tails
8. row softmax → `ScoreSoftmax`

Each step regenerates PTX and images and re-binds the Q4 receipts.

## Not done

- Paired timing against the frozen originals is in `plan-execution.md`
  ("Generated kernels against their frozen originals"). The 32-thread score
  softmax now strides by `blockDim.x` (parity). Window rows under 2,048 keys
  take the hand-written `window_rows_warp.cu`, because the description is
  3–4% behind on short unmasked rows and 2.3x ahead on long ones. Region
  rows (+1.3%) and flash rows w8 (+3.5%) stay hand-written in the route
  (`head_major_attention.cu`, `flash_attention_hd64_w8.cu`); their
  descriptions stay compiled and tested.
- The WGSL renderer: regenerating the WebGPU attention kernels from these
  descriptions and moving the hand-written web attention shaders onto them.
- The Metal encoder attention families (`ANTFLY_MSL_*` in
  `metal_kernels.m`) are a separate migration. The Metal sample kernels
  pass the laptop GPU check against F64 (`zig/lib/tile/tools/attention_gpu_check`).
- EmbeddingGemma2 training still loads its own row softmax
  (`antfly_embedding_gemma2_training_softmax_f32`), with the rest of that
  training family.
