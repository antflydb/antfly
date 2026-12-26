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
| `schedule` | `warp_per_query`, `thread_per_output`, `row_block`, `matrix_tile` | Work decomposition |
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
| `antfly_attention_f32` | `sdpaLaunch` fallback above 512 rows (diarizer `unmaskedAttention` fallback, BERT family, CLAP, Parakeet, ModernBERT), `causalSelfAttention`, `runAssignedDenseAttention` | `thread_per_output{256}`; key_padding I64; causal runtime; additive bias with strides for `bias_mode` 1/2; rsqrt_head_dim·score; `lowest`; precise | The original selects layout at run time. Emit one export per layout, or add a runtime-layout flag. The original's per-term dot is `Dot.native` (`score += q·k`), which matches `contract` |
| `antfly_attention_f32_block` | the ≤512-row, head_dim ≤128 fallback of `launchAttentionF32` | `row_block{warps 4, max_keys 512}`; tree over 128; plain `+` | It uses a block-per-key dot (each thread strides head_dim and a 128-thread tree reduces each key). That needs a `RowBlock` dot owner `block_per_key` |
| `antfly_gliner_encoder_attention_f32`, `antfly_laya_attention_warp_f32` (`antfly_small_warp_attention_impl`) | `encoderLocalAttention`, `sdpaUnmaskedAttention` F32, the diarizer query tiles `warp_f32`, Gemma 4 vision, video, the Whisper encoder | `row_block{4, 8192 or 512}`; key_padding I64; window; rsqrt_head_dim·score; dot `down`; `warp_partials` + `pairwise`; finite guard; divide | None found by reading. `head_dim` 64 and 128 become two specializations |
| `antfly_gliner_encoder_attention_tc_f16` | GLiNER2.5, Whisper F16 encoder, diarizer `tensor_core_f16`, Gemma 4 vision | `matrix_tile.shared{32, 64, 8, skew 8}`; F16; constant 0.125·score; fast exp; `down` shuffles; window; key_padding I64 | None found by reading. Tile assignment, the macro softmax order and the zero-staged masked keys match |
| `antfly_gliner_encoder_attention_tc_f16_m64` | the same, for seq ≥ 2048 unbounded | Same arithmetic at M64. Its output lives in WMMA fragments, rescaled by store/scale/reload through scratch aliased with the scores | Needs a third accumulate mode (`fragments`). The `shared` mode would need 68 KiB, and the register-resident layout is what makes it fast |
| `antfly_gemma4_vision_attention_registers` | Gemma 4 vision F16 (SM89, GB10) | `matrix_tile.registers{64, 64, 8}` | The admission's fixed 12 heads becomes a grid extent. Already ported |
| `antfly_attention_f32_bert_prefill_s256_hd64` (+`_q8`, `_q16`, `_mma`) | head-major BERT prefill through graph and plan tensor dispatch | `row_block{8, 256}`, head-major, `separate_rn` dot, `down`, constant 0.125·score, tree over 128 with `rn` | `_q8`/`_q16`, the default `exact` mode, share K across 8 or 16 query rows per block. That needs `RowBlock.queries`. `_mma` is opt-in and goes if no slower path needs it |
| `antfly_head_major_attention_f32` | `AssignedHeadMajorAttention` (graph region) | `row_block{4}`, head-major, rows or columns keys, `score_rn` with param scale, additive strided bias, `serial`, normalize probabilities, `lowest` | Runtime head_dim up to 256 with lane tails (`head_dim % 32 != 0`), and an optional bias pointer |
| `antfly_embedding_gemma2_training_softmax_f32` (field `row_softmax_f32_warp32`) | `tryUnmaskedTiledF32Attention` above 1,024 columns (between cuBLASLt GEMMs), primitive softmax, DiffusionGemma vision, EmbeddingGemma2 training | A materialized-score row softmax, outside `Attention` | Not described yet. Needs a `ScoreSoftmax` description: mask/query/window, `__fsub_rn`/`__fadd_rn`/`__fdiv_rn`, precise exp, and a warp32 or 1024-thread warp-partials schedule. Training loads it by name in `encoder_multimodal.zig` |

Phase 2 steps on glowworm, after the other CUDA attention work finishes:

1. Close the IR gaps above, with CPU tests, on the laptop.
2. Compile every rendered CUDA description with nvcc 13.2 (`--fmad=true`,
   as the inference image builds).
3. Freeze the originals. Build a bit-identity harness: the same inputs
   through the frozen symbol and the generated one, comparing output bits
   at each model's shapes, tails, masks and windows, plus the F64 oracle.
   Shapes: the diarizer step lengths 257/374/513/684/1101; GLiNER 512–7999;
   Gemma 4 vision 512–3136; BERT S256; Whisper 1500; video.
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

## Not done

- The IR gaps in the table: the block-per-key dot, multi-query row blocks,
  WMMA fragment accumulation, lane tails, a runtime layout flag and
  `ScoreSoftmax`.
- No rendered CUDA source has been compiled yet.
- Nothing is registered with tile codegen yet, so no production kernel
  changed. A description becomes a production export only together with
  its launcher switch and the deletion of the original.
- The Metal sample kernels compile, but they have not run on a GPU. A
  harness that generates inputs with the F64 and CPU-lowering outputs and
  dispatches the rendered kernels exists, but it did not run, because the
  laptop GPU lock was held by another session for the whole window. The
  Metal encoder attention families
  (`ANTFLY_MSL_*` in `metal_kernels.m`) are a separate migration.
