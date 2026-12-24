# Tile kernels

Describe each kernel once as comptime Zig data and lower it to every backend:

| Lowering | How | Output |
| --- | --- | --- |
| CPU | walks the description at comptime and emits `@Vector` code | compiled in, no text |
| Metal | renders MSL at comptime | `src/ops/metal/generated/tile_*.metal` |
| CUDA | renders CUDA C++ at comptime | `src/ops/cuda/generated/tile_*.cu` |
| OpenCL | test dialect of the GPU templates, run on the CPU with PoCL | written on demand, not checked in |
| Oracle | scalar, f64 accumulation | tests only |

The standard-library-only portable core lives in `zig/lib/tile/src/` and is
imported as `antfly_tile` by inference and vector search. Model adapters and
native schedule generators remain here. File names in this table refer to
the shared core.

Primitives:

| File | Primitive | Notes |
| --- | --- | --- |
| `tile.zig`, `cpu.zig`, `gpu.zig` | `RowReduce` | per-element masks, argmax / log-sum-exp channels (logits post-processing) |
| `gemm.zig` | `Gemm` | `x · wᵀ` with an `FExpr` epilogue: bias, GELU/SiLU, gating, residual, explicit F16/BF16 rounding fuse into the store |
| `norm.zig` | `LayerNorm`, RMSNorm | separate centered and uncentered reductions; strict fused residual schedule |
| `attention.zig` | `Attention` | flash-style online softmax; self, causal (KV cache) and cross attention |
| `layout.zig` | `Im2col`, `Embed` | typed strided copy/gather/split/packing; conv unrolling; token + position gather |
| `fexpr.zig`, `vmath.zig` | epilogues, math | `exp`/`erf`/GELU polynomials shared by all backends |
| `native_math.zig`, `native_normalization.zig` | native numerical profiles and exports | common expression trees with explicit activation association, affine order and statistics algorithms |

`gpu_model.zig` renders the model primitives and documents their GPU launch
contract (binding order, params struct, grid, threads).

## Memorilla on CUDA

`families/dense_gqa_d128.zig` defines the SM 12.1 attention schedules and
`families/lora_up_add_f32.zig` defines the encoder LoRA update. They share
the existing Memorilla image and exported symbols for compatibility.
The CUDA launcher uses the same tile sizes, rank bound and entry points as
the generator. The span head uses the F32 schedule with all keys visible.
Causal research prefill can also use BF16 tensor cores. Both schedules write
zeros for queries that precede the first key, including fully masked tiles.

From `zig/pkg/inference`, regenerate the CUDA source and embedded PTX with
`zig build tile-kernel-codegen -- --write` followed by
`python3 scripts/regen_cuda_standalone.py --family memorilla --write`.
Omit the write flags to verify both outputs.

## Shared operation contracts

CPU inference uses the shared ordered suppression, SiLU expression, RMS and
residual-RMS schedules, typed row gather/split, and masked pooling. Vector
search uses the unchanged four-accumulator dot schedule; Metal k-means embeds
the generated distance helper. Its direct squared-difference L2 and scalar
accumulation order remain distinct from the SIMD dot schedule.

Epilogues can place explicit F16/BF16 rounding between bias, activation,
gating and residual stages. Gate/up and skip residual are separate operands.
Native GEMMs can consume named operands through `FExpr.renderInputs` and
`evalVecInputs`, or the existing `renderWith`/`evalVecWith` adapters while retaining their tuned tensor-core/SIMD loops and math.
The portable GPU GEMM remains a conformance/prototype schedule; production
GEMMs are not switched to it by these contracts.

`FExpr` is also the native activation recipe representation. Its single
scalar/SIMD evaluator and source renderer preserve tree association, explicit
FMA and storage rounding. `native_math` supplies the existing target math
profiles, including the two cubic GELU orders and guarded projection GELU.
`fexpr.operand("weight")` and other operation-local names bind through
`evaluate`/`renderNative`; scalar/SIMD evaluation uses the `value` field to
establish its type. RMS binds `inverse` and `weight` directly. Native templates
also accept `fexpr.binding` for arbitrary named operands.

Typed `fexpr.Emission` template bindings insert those expressions into tuned
CUDA/Metal epilogues without moving barriers, scratch publication or rounding.

Whole-body sharing includes the native single/paired rotary program, packed
coordinate decoding, paged-key reconstruction, QK MMA, F16 page admission and
relative-attention forward/backward softmax phases. Forward activations reuse
the qualified native activation helper; CPU/CUDA/Metal standard tanh-GELU adjoints share
the ordered derivative tree while native guards and saved values remain local.
Small arithmetic expressions need not acquire a separate binding record when
the record is larger than the expression. Count every profile and replacement
owner before promoting another abstraction.

Normalization exports select their statistics algorithm explicitly: centered
two-pass, raw-moment tree, uncentered RMS and Welford are distinct contracts.
Serial and tree schedules stay separate; RMS weight/inverse association is
also a static policy. `layout.InterleavedRows` describes both CPU split views
and native split stores, while exported historical symbols retain their ABI.

`layout.Rows` specifies element offsets and strides. CPU copy/gather validates
all geometry and indices before storing; GPU callers use `prepareCopy` to validate the same
views, ids, flattened count and launch geometry before launch. Source/destination must not overlap. GPU copy
params contain eight 64-bit fields in declaration order, with an optional
u32 row-id buffer. RMS uses `antfly_tile_norm_params` with rows/dim and one
threadgroup per row; masked mean uses the same params and one thread per
column, with a positive i32 token mask. Empty masked selections return zero.

```sh
zig build test-tile-kernels test-linalg check-kernel-ownership
zig build tile-kernel-codegen -- --emit-portable /tmp/tile-contracts.metal
# From zig/pkg/inference, compile the retained hardware checker:
TMPDIR=/private/tmp clang -O3 -fobjc-arc -framework Foundation -framework Metal \
  -framework MetalPerformanceShaders scripts/check_metal_tile_programs.m -o /tmp/tile-check
/tmp/tile-check --portable /tmp/tile-contracts.metal
# .cu and .cl extensions select CUDA and OpenCL conformance programs.
```

## Qwen4 CUDA operators

The standalone CUDA images implement the Qwen4 hyper-connection mixer and
the pooled-key indexer used by its sparse attention layers. The dense and MoE
variants share these operations. Checkpoint loading and the decoder graph are
separate integration work. [Upstream graph](https://github.com/ggml-org/llama.cpp/blob/c1ba741d4b2f9f4a05b3689f21ccfd74c59e3b06/src/models/qwen4exp.cpp)

Launch each kernel with a 1D block of **128 threads** and zero dynamic shared
memory. For the single-launch operators below, pass the input pointers in table
order, the output pointer, then the Zig `extern struct` shape by value. All
shape fields and cell IDs are U32.

| CUDA symbol | Inputs | Output | Grid in blocks |
| --- | --- | --- | --- |
| `antfly_stream_gated_mean_f32` | Normalized streams and projected gate logits, both F32 `[row,stream,width]` | F32 `[row,width]` | `(rows, ceil(width/128), 1)` |
| `antfly_stream_gated_add_f32` | Residual streams, F32 update `[row,width]`, F32 injection logits `[row,stream]` | F32 `[row,stream,width]` | `(rows, ceil(width/128), streams)` |
| `antfly_stream_gated_add_strided_f32` | Residual streams, update, injection logits with an explicit row stride | F32 `[row,stream,width]` | `(rows, ceil(width/128), streams)` |
| `antfly_indexed_block_mean_f32` | Raw F32 key rows and U32 member cells `[block,member]` | F32 `[block,dim]` | `(blocks, ceil(dim/128), 1)` |
| `antfly_pooled_relu_dot_f32_warp32` | F32 queries `[query,head,dim]`, F32 pooled key rows, U32 representative cells, F16 visibility `[query,pool]` | F32 `[query,pool]` | `(ceil(queries*pools/4), 1, 1)` |
| `antfly_top_block_tail_mask_f16_block128` | Scores, U32 members `[pool,member]`, U32 tail cells `[query,members-1]` | F16 additive attention mask `[query,cell]` | `(queries, 1, 1)` |

The shape records live in
[gated_residual_streams_f32.zig](families/gated_residual_streams_f32.zig)
and [pooled_key_selection.zig](families/pooled_key_selection.zig).
The Zig standalone catalog exposes the PTX as `stream_gates` and
`pooled_selection`. Each profile supplies the image and exported entry names
for the CUDA driver. The PTX targets compute capability 7.5.

Stream count, width, head count and head dimension are positive. The injection
logits include the upstream projection scale `1/streams`. For a merged
`[down | inject]` projection, point at the first injection value and set
`StridedAddShape.inject_row_stride` to the full row width in F32 elements.
The compact add takes the original three-field `Shape`.

Raw and pooled key strides count F32 elements. Offset each input pointer to
its plane when both share a cache row. Apply learned RMS normalization and
first-member RoPE to a block mean, then store it at the **last** member's
global cache index. Mean member IDs and score representatives index the full
physical cache across streams. The mask takes stream-local member and tail
IDs, with the local cell count as padding. A padded score representative can
point at a valid dummy cell. Its query visibility must be negative infinity.
Pass normalized, rotated queries and zero visibility for eligible pools.

Use a member count greater than one and pass the token budget divided by that
count as `keep_blocks`. Eligible pools and the incomplete tail reference
disjoint cells per query. Equal scores retain lower pool IDs first. The F16
mask contains zero for retained cells and negative infinity elsewhere. With
zero pools, skip the mean and score launches and run the mask to publish the tail.

[The Zig mask dispatcher](../ops/cuda/pooled_key_mask.zig) selects the schedule
and exposes `workspaceBytes(major, minor, shape)` for caller-owned scratch.
On SM121, single-query decode uses parallel selection from 8,192 pools for a
ranked budget, from 4,096 pools for a keep-all budget, and from 262,144 mask
cells for tail-only output. Other shapes and architectures use the single-block
kernel. Keep the buffers live through stream completion.

Parallel selection uses at most 128 contiguous pool tiles. For each radix shift
(24, 16, 8, 0), enqueue histogram then cutoff on the same stream. The first
histogram also clears the mask. The last cutoff assigns ties in pool-ID order
across tiles before scatter writes the selected cells and tail. Each scratch
row holds `2 + 256 * tiles` U32 values (at most 131,080 bytes for decode).
Zero and keep-all budgets use only the first histogram to clear and the scatter
to publish, with zero scratch.

From `zig/pkg/inference`, the following commands regenerate the sources and
PTX and exercise the shipped images on the selected CUDA device. The Python
checker uses PyTorch on CPU for reference values.

```sh
zig build tile-kernel-codegen -- --write
python3 -B scripts/regen_cuda_standalone.py --write --family gated_residual_streams_f32 --family pooled_key_selection
python3 -B scripts/check_cuda_qwen4.py --benchmark-mask
```

On GB10 (SM 12.1), 121 numerical and guard checks cover both selectors, merged
projection views with nonzero offsets, and separate global and stream-local
cache indices. Memcheck reported zero errors and Racecheck reported zero
hazards. The pinned NVCC 13.0.88 reproduced both images. All nine exports
assembled without spills for SM75, SM80, SM89, SM90 and SM121.

The benchmark measures one query, four members per pool, and a budget of 128
pools. It uses resident buffers and CUDA events for 32 full selections per
sample, alternating launch order over six samples per schedule. Times are
medians in microseconds and include every selection kernel launch.

| Pools | Single block | Parallel |
| ---: | ---: | ---: |
| 1,024 | 16.6 | 54.2 |
| 4,096 | 45.2 | 56.8 |
| 8,192 | 119.3 | 65.2 |
| 16,384 | 272.2 | 69.8 |
| 65,536 | 978.4 | 92.3 |

## Whisper end to end

`whisper_model.zig` is the full Whisper encoder-decoder (conv stem,
transformer layers, cross-attention, KV-cached greedy decoding), with every
tensor op one of the tile kernels in `whisper_model.kernels`. It loads the
Hugging Face `model.safetensors` + `config.json` unchanged.

```sh
# CPU lowering; mel.f32 from scripts/tile/whisper_reference.py, or a 16 kHz WAV
zig build tile-whisper -- <hf-model-dir> <audio.wav|mel.f32> [--reference <dir>] [--profile]

# GPU templates (OpenCL dialect) on the CPU through PoCL
zig build tile-kernel-codegen -- --emit-opencl /tmp/tile_whisper_model.cl
python scripts/tile/run_whisper_opencl.py /tmp/tile_whisper_model.cl <hf-model-dir> <reference-dir>
```

The CPU lowering is `@Vector` code, so the `tile-whisper` step builds for
the host CPU unless `-Dcpu`/`-Dtarget` say otherwise; the repository's
default baseline x86-64 target (no AVX/FMA) is about 15x slower.

### The Metal hook

`whisper_logits.zig` keeps the ABI of the hand-written
`antfly_whisper_logits_partials`, so on Metal it can replace that pipeline
(`ANTFLY_TILE_WHISPER_LOGITS=1`, built as its own library, falls back on
failure). The model kernels are generated for Metal and CUDA but no runtime
launches them yet; the OpenCL harness is the host-side reference for doing so.

## Production kernel families

Generation coverage and algorithm sharing are different properties. The native
registry emits both shared programs and retained backend-specific source bodies.
`native_sources.zig` splits and packages existing source; it does not translate
that source into a shared algorithm. Do not count those regions as cross-backend
algorithm sharing merely because their output is generated.

`antfly_tile.native_layout.Program` owns dense slice, repeat, zero-filled row
gather, concatenation and first-match row selection. Native exports bind their
historical parameters to those programs. The CPU first-match lowering keeps a
token-major scan with one byte of seen-state per word; GPU lowerings keep the
existing per-coordinate scan and mask storage type. Strict CPU row gather still
rejects invalid ids; the native zero-fill program is a distinct contract.

`antfly_tile.native_statistics.Tree` owns ordered shared-memory halving stages.
CUDA interleaved planes and Metal scalar/paired planes bind the same stages,
retaining their bounded layer-norm guard. Its broadcast phase reads shared
state into every lane before a post-read barrier permits scratch reuse. Warp/SIMD,
Welford and centered-versus-raw-moment algorithms remain separate schedules.
The migration plan and qualification gates are in
[`shared-native-kernel-programs.md`](../../../../../docs/design/inference/shared-native-kernel-programs.md).

Production ownership is registered in `families/native.zig`. Its operation-named
modules preserve the qualified native schedules already shared by inference.
`native_program.zig` and the tile core’s `source_template` expand source at
comptime; names and static literals are parameters. They introduce no extra
device call, runtime branch, scratch allocation or launch.

The registry declares families with `region.metalFamily`, `cudaFamily`, or
`nativeFamily` for a custom header. `region.regions` flattens their typed source
namespaces once. Each owner exports contiguous `source_0`, `source_1`, etc.;
region names keep their existing numbered suffixes. Empty or gapped namespaces
are rejected at compile time.

Use `native_program.metal` to encode readable MSL at the Objective-C boundary;
`metalAt` retains a different native indentation where required. Keep host ABI
macro splices as raw parts of `native_program.join`, preserving their canonical
native owners instead of duplicating declarations.

The registry declares disjoint source regions. Existing `quant-kernel-codegen` regions
retain their owners; do not register a Tile region inside them. Shared arithmetic,
layout and synchronization helpers stay in their existing native program headers.
This is source specialization, distinct from the portable Tile IR above: the
portable lowerings are not substitutes for the tuned production kernels yet.
Historical device exports remain ABI adapters. New owner names describe the
operation, storage layout and schedule rather than a model.

`tile-kernel-codegen --check` also verifies the sorted `source_inputs.zig`
manifest. Both enabled backend cache identities include that manifest and every
Tile source; Metal additionally includes the opt-in generated logits header.
Disabled backends do not acquire a source identity build edge.

To add a specialization, extend the existing program family, register its exact
region once, and regenerate. Keep generated regions separate from other owners.
Validate against a frozen original and an independent reference, then compare
native resources and hardware timings. CPU emulation alone does not qualify a
GPU schedule. Use the shared model/native qualification harnesses documented
in `scripts/README.md` for additional device and performance comparisons.

Changing CUDA source means regenerating the checked-in PTX/fatbin/cubin
with the pinned toolkit (CUDA 13.2, V13.2.86). Without a local install, the
PyPI wheels reproduce the checked-in artifacts byte for byte:

```sh
pip install nvidia-cuda-nvcc==13.2.86 nvidia-nvvm==13.2.86 nvidia-cuda-runtime==13.2.86 nvidia-cuda-cccl==13.2.86
export CUDA_HOME=$(python -c 'import nvidia, os; print(os.path.join(nvidia.__path__[0], "cu13"))')
PATH=$CUDA_HOME/bin:$PATH scripts/regen-cuda-artifacts.sh --check --all   # or --write
```

## Commands

```sh
zig build check-tile-whisper                 # compile the prototype CPU CLI
zig build test-tile-kernels                  # lowerings vs. the scalar oracles
zig build tile-kernel-codegen                # checked-in sources are fresh
zig build tile-kernel-codegen -- --write     # regenerate them
```

`whisper_timestamps.zig` also checks the logits RowReduce against
`hostLogitsStats`, the existing host oracle for that kernel.

## Notes

- `@exp` on a `@Vector` lowers to one libm call per lane and Zig has no
  `erf`; `vmath.zig` has polynomial versions, and the GPU dialects emit the
  same polynomials so every backend evaluates the same GELU.
- The OpenCL dialect emulates the 32-lane warp sum through local memory
  (PoCL has no sub-groups) and runs attention one query per work-group.
  The logits RowReduce has no OpenCL dialect; the harness picks tokens on
  the host.
- `logsumexp` skips `-inf` inputs. The hand-written Metal kernel and
  `hostLogitsStats` turn a leading `-inf` into a NaN sum.
- Antfly's log-mel (`lib/audio`, used by the production Whisper pipeline)
  normalizes as `(v - (max - 4)) / 4`; the reference extractor uses
  `(v + 4) / 4`. On the JFK sample that shifts every value by `max / 4`
  (0.46) and leaves a further 0.13 RMS difference. The transcript is the
  same either way.
