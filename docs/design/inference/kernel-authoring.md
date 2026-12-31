# Authoring native kernel programs

Put reusable numerical programs under operation-based owners. Model adapters
interpret checkpoint names and configuration; native programs consume physical
layouts, numerical contracts and admitted schedules. A new model should usually
add an adapter or a catalog entry, rather than another numerical kernel body.

The agent-facing rules are in `zig/pkg/inference/src/ops/AGENTS.md`.

| Operation | Existing owner | Static choices to preserve |
|---|---|---|
| Causal depthwise stencil | `src/ops/gpu/depthwise_program.h`, `cuda/prototypes/causal_depthwise4_bf16.cu` (`cuda/kernels/causal_depthwise4_f32_train.cu` is only the ctypes shell the Inkling 2 PyTorch QLoRA reference in `scripts/inkling2/packed_experts.py` builds) | Weight order, history, dynamic taps, activation, separate product rounding, and input/tap gradient ownership |
| Masked token-major pooling | `src/ops/gpu/masked_pool_program.h` | Mask optionality, independent coordinate/address widths, count ownership and per-term versus post-sum division; callers retain row normalization |
| Prefix L2 normalization and accumulated VJP | `cuda/prefix_normalization.zig`, `kernels/prefix_normalization_program.cuh` | Explicit input stride, dense output, untouched gradient suffix, four-accumulator reduction, clamp and division boundaries; static 768-stride compatibility schedule |
| Spatial depthwise residual | `src/ops/cuda/prototypes/vision_f16_programs.cu` | Native 3x3 traversal and explicit FMA/add boundaries |
| Encoder and unmasked attention descriptions | `zig/lib/tile/src/attention.zig`, `attention_gpu.zig` ([attention tile descriptions](attention-tile-descriptions.md)) | Layout, storage and the operand/probability rounding points, masks, bias, scale association, dot and softmax arithmetic, reduction trees, thread/row/matrix schedule and split-K order are description fields rendered as written; replacements of the hand-written CUDA family must be bit-identical to the frozen originals |
| Native CUDA WMMA attention tiles | `src/ops/cuda/kernels/wmma_tile_program.cuh` | F16/BF16 score/P×V storage, layout, pitches, live accumulators, grouped rescale/publication and fixed-order online softmax |
| Paged causal prefill | `src/ops/cuda/prototypes/paged_causal_prefill_f16.py`, `kernels.zig` | SM121 D256 full prefix or positioned 256-row packets with independent query/output and logical cache extents, 4:1 query/KV grouping, 64×64 tiles, F32 query rounded to F16, F32 softmax and output, F16 probability operand, token-major dense or page-16 F16 K/V |
| Relative score softmax | `src/tile/families/native/relative_score_softmax.zig` | Head-major F32 vendor products, direct Transformer-XL diagonal, separate scaling of both products, one 32-lane subgroup per query, optional row log normalizer for online key tiling |
| Metal split paged grouped-query attention | `src/tile/families/native/metal_attention_gqa_split.zig` with `metal/paged_gqa_f16_pair_hd256.metal` and `metal/paged_gqa_f16_head_split.metal` in that directory | The HD256 two-SIMD-group stage consumes two scaled FP16 queries per KV head and publishes FP32 partial values, sums and maxima in the existing split-innermost layout. The head-split stage gives each query head and key split one SIMD group, keeps scores, the running maximum and the value accumulators in registers, and publishes the same layout with no threadgroup memory or barrier. The generated merge consumes any stage. |
| Metal one-row decode RMSNorm with residual | `src/tile/families/native/metal_rms_norm.zig` and `metal/normalization_direct.metal` in that directory | F32 sum of squares by `simd_sum` and one shared-memory hop across SIMD groups in place of a halving tree; post-norm, residual add and the next pre-norm in one dispatch, the second reduction over the sums each thread wrote. A model selects it with `MetalPolicy.parallel_row_norms`; the thread count is the rows schedule's, so a row sums in one order in prefill and decode. |
| BF16 online attention | `zig/lib/tile/src/native_attention.zig` (`OnlineBf16`), `src/tile/families/native/attention_programs.zig` | Flash versus efficient key traversal, K8/K16 accumulation, independent query/key-prefix validity, post-dot scale, unnormalized probability storage and F32 denominator/output epilogue. The HSD training adapter treats expanded heads as independent sequences. |
| Flat Q4_K/Q6_K × Q8 decode projections | `src/ops/cuda/kernels/hybrid_decode.cu` (`q4k_q8_shared_rows`, `q6k_q8_shared_rows`, scalar `flat4`/`flat6`) | Two to four independent rows reuse packed weights at widths 2,048 and 4,096. Sixteen lanes share a 256-weight block and fold the first scalar warp shuffle in registers. Each output retains eight K partials in scalar order. The compact standalone Q6 head also accepts its original 32-lane launch. |
| BF16 × F32 decode projection | Same source (`bf16_f32_shared_rows`, scalar `dense_vector`) | Two to four independent rows reuse 16-byte BF16 weight loads and read aligned F32 vectors. Widths 2,048 and 8,192 use a block reduction, width 256 a warp reduction. Each row retains its scalar FMA order. |
| Routed and shared Q4_K/Q6_K expert decode | Same source (`group_decode_routes`, `project_group`, scalar `gates`/`down_nine`) | One warp groups the eight selected experts per request into descriptors with up to four destinations. Gate/up and down reuse the same descriptors and packed dot product. Blocks stride over live groups. Down combines two K partials in a warp and writes shared results after all routed rows. |
| Routed Q4_K/Q6_K × Q8 prefill projections | `src/ops/cuda/kernels/expert_qk_tiles.cuh` | In a 256-row packet, successive CUDA blocks work on the same output tile across 128 routed groups. Each group uses the existing MMA fragments, destination slots and ordered split-K reduction. |
| Calibrated routed NVFP4 projection | `src/tile/cuda_standalone.zig` / `prototypes/routed_block_scaled_matvec.cu` | BF16 input, per-expert calibration, E4M3 scales per 16 E2M1 values, and BF16 output. The eight-row histogram and scatter entries build a device-resident route table shared by the gate, up and down Blackwell m16n8k64 projections. |
| Lossless 2,048-wide BF16 projection and batched shared expert | `src/tile/cuda_standalone.zig` / `prototypes/dense_bf16_matvec.cu` | Adaptive exponent packing preserves every BF16 bit. One through four FP32 activation rows share compact weight reads. Prefill can restore the original bits for cuBLAS. The shared BF16 expert entry handles the 2,048-to-512 and 512-to-2,048 projections with the serial SM121 cuBLAS reduction order. |
| Retain-all E4M3 grouped attention | `src/ops/cuda/kernels/retained_fp8.cuh` in the hybrid decode image | Scaled D256 KV append, pooled D128 index normalization and E4M3 scoring, stable block selection, split attention with one or eight query heads per block, four lanes per head for the prefill score reduction, and ordered FP32 softmax merge |
| Resident historical KV fitting | `src/ops/cuda/attention_match_pairs.zig`, `src/ops/cuda/kernels/attention_match_pairs.cu` | Global grouped-query F16 D256 or BF16 D128, held-out mass and attended-value error, exact protected spans, per-head fitted or FP8 storage and a shared decode workspace, or SnapKV observation votes, chronological per-head gather and direct compact decode |
| Paired value/index maximum | `antfly_tile.native_statistics.Tree` (`indexed`) | Unordered F32 comparisons, exact ties by lower U32 index, caller-owned seeds/suppression, rhs/lhs load order, halving stages and barriers; warp and top-k folds remain separate |
| Staged Q6_K × q8_1 vocabulary head | `zig/lib/tile/src/q6_q8_head.zig` (tile family `quant_cuda.q6_q8_head`: the argmax stage 1 at up to six and ten Q6_K blocks a row, and `antfly_linear_q6_k_q8_1_f32_rows_staged_rb10`, the F32 logits head the 2560-wide `antfly_linear_q6_k_q8_1_f32_tile8_e4b` launch now takes when the weight is 16-byte aligned) | One eight-column tile copied to shared memory with 16-byte loads, then the direct kernel's lane tasks, shuffle tree and warp-order fold, so every logit and every tile (value, index) is bit-identical to the direct tile8 kernels; the F32 fold starts from the first warp partial |
| Wide F32 row argmax | `ops/cuda/row_selection_stats.zig`, `kernels/scalar_argmax_fold.cuh` and the existing pair reducer | SM121, 1–32 rows of 248,320 columns, 4,096-column tiles, exact scalar sentinel/ties and suppression. The captured decoder reuses its projection staging after the head GEMM. |
| Dense attention by KV head | `src/tile/families/native/row_statistics.zig`, `src/ops/cuda/families/qwen35/decider/compute.zig` | Grouped score and value GEMMs reuse one scratch plane pair. Separate 4,096- and 8,192-column programs use the same 256-thread F32 reduction, skip padding and publish F16 probabilities with a zero tail. |
| Dense grouped SDPA | `src/ops/cuda/cudnn_sdpa.zig`, `src/ops/cuda/cuda_compute.zig` | D256 token-major unmasked F16 self-attention over one complete segment. The caller owns range validation. The graph shares the text plan cache, bounds casts and workspace together, and widens F16 output to F32. |
| Head normalization and gated output projections | `src/tile/families/native/cuda_normalization_epilogue.zig`, `cuda_reduce_rope.zig`, `src/ops/cuda/gated_projection.zig` | D256 contiguous or interleaved F32 head RMSNorm and partial rotary embedding, interleaved sigmoid or D128 RMSNorm with SiLU at the F16 operand boundary, F32 output GEMM with residual |
| Dense gated projection panels | `src/ops/cuda/gated_projection.zig`, `dense_ffn_workspace.zig`, `src/tile/families/native/cuda_projection_epilogue.zig` | Equal output-column panels share an exact cuBLASLt plan. Two F32 planes feed the shared SiLU product, with a single F16 conversion into the strided down-projection input. |
| RMSNorm to narrow projection input | `src/tile/families/native/cuda_normalization_epilogue.zig`, `src/ops/cuda/kernels/row_program.cuh` | F32 shared tree with 256 threads, optional F32 weight offset, scale then weight, one F16 or BF16 conversion at publication |
| Row statistics and normalization | `src/ops/cuda/kernels/row_program.cuh` | Warp/block, shared tree, contiguous vector/scalar four-accumulator and fixed-256 warp-finish reductions; reciprocal versus division mean, source row grouping and publication dtype |
| Resident FP32 training sums and means | `src/ops/cuda/reduction_plan.zig`, `src/ops/cuda/artifacts/gliner25_training_math.cu` | The planner can select descending warp shuffles for single-CTA vectorized rows. The separate row image keeps the GLiNER training image fingerprint stable for checkpoint resume. |
| Local relative attention | `src/ops/cuda/kernels/local_relative_attention_program.cuh` | Combined versus independent F32 dots, query-scale association, serial versus butterfly softmax, causal windows and segmented validity; BF16 projection stores belong to the callers |
| Rotary products and axes | `src/ops/cuda/kernels/rotary_program.cuh` and Metal rotary helpers | Axis-local versus head-wide halves, product rounding, frequency evaluation and upper-product order |
| MPP projection | `antfly_mpp_affine`, `antfly_mpp_split_projection`, `ANTFLY_MSL_MPP_GATE_PROGRAM` in `metal_kernels.m` | Rows/columns, SIMD groups, split-K, projection planes, F32/BF16 storage and finite-gate epilogue |
| BF16 gated MLP training | `src/tile/families/native/cuda_projection_epilogue.zig`, `src/tile/cuda_standalone.zig` | Paired BF16 storage, FP32 SiLU and derivative, explicit activation and seed rounding, packed projection plus wide or packed residual with one BF16 rounding |
| BF16 vector RMS training | `src/tile/families/native/cuda_rms_norm.zig`, `src/tile/cuda_standalone.zig` | Shared four-accumulator warp reduction for FP32 and packed BF16 inputs, optional FP32 gate on wide inputs, explicit BF16 publication |
| Stable grouped NVFP4 training | `zig/lib/tile/src/routed_block_scaled_matvec.zig`, `prototypes/routed_block_scaled_matvec.cu` | Stable eight-route runs with increasing expert reduction order. FP4 pairs use block and outer scales before BF16 rounding. Serial and ordered schedules share m16n8k16 fragments and transpose rounded weights for input gradients. The ordered schedule uses full expert counts and local tile indices for split and striped reductions, with lane reductions for singleton groups. |
| Token-major FP32 training | `src/tile/families/native/cuda_training_rows.zig`, `src/ops/cuda/prototypes/bidirectional_delta_training.cu` | Shared 16×16 attention contractions, scaled ordered softmax and ordered grouped KV reduction. Routed SiLU and softmax share the FP32 exponential from this family. The row kernels handle routing, periodic additions, broadcast products and reductions, strided slices, scaled gates, dilated stencils and precomputed rotary angles. Layer and RMS normalization use ordered FP32 statistics before BF16 projection and a second grid dimension for repeated groups. |
| D128 delta training | `src/tile/families/native/cuda_gated_delta_step.zig`, `src/tile/cuda_standalone.zig` | FP32 64-token forward chunks and SM121 eight-channel scans with paired state boundaries. The reverse pass replays 14, 10 or 7 rows per warp for one, two or three value heads per key. It sums head contributions before the fixed channel XOR tree. The generated striped schedule handles short rows and other devices. Eligible compact BF16 training on SM121 defaults to `DeltaTensor` with 64-token chunks, BF16 m16n8k16, FP32 diagonal substitution and FP32 state carries. Strongly coupled chunks use direct rank-one updates. The shared `cuda_rms_norm.zig` family produces and consumes its 16×16 fragments. |
| Gated delta recurrence | `metal_gdn_source.h`, `prototypes/gated_delta_recurrent.cu`, `kernels/hybrid_decode.cu` | Register/shared staging, history ownership, epsilon placement and state-update schedule. CUDA independent decode batches use packed activations and private recurrent matrices, convolution rings and positions. A head-wide CTA applies the four-tap SiLU stencil and the scalar Q/K L2 reduction before the warp-column state update. Temporal prefill shares query, key and gates across four value columns per warp. |
| Dense decoder tile attention | `ANTFLY_MSL_DENSE_Q16_*` and causal-score phases in `metal_kernels.m` | One/two-head ownership, direct half-device loads, staged tails and diagonal publication |
| Eight-query scalar SIMD attention | `ANTFLY_MSL_Q8_*` in `metal_kernels.m` | Fixed-256 versus tail tiles, token/head-major layout, mask and zero-denominator policies; identical staged shader phases |
| Vision tile attention | `ANTFLY_MSL_VISION64_*` phases in `metal_kernels.m` | Q16/Q32 geometry, half/full staging and Q-storage tail reuse |
| Segmented inference tile attention | `ANTFLY_MSL_SEGMENT_*` phases in `metal_kernels.m` | Wide/blocked row ownership, 8/16-key MMA and softmax schedules, explicit scales and GQA storage |
| Range/segment training attention | `range_attention_reference.zig`, `segment_training_attention.zig`, Metal segment fragments | Mask/control layout, replay/dropout, orientation, tile geometry and gradient ownership |
| Relative training attention | `kernels/relative_attention_training.cuh`, `relative_attention_tensor_*` and `zig/lib/tile/src/training_attention_replay.zig` | Relative terms, bucket layout, deterministic replay and distinct tensor-core schedules |
| Causal relative GQA with sinks | `kernels/causal_relative_gqa.cuh`, `prototypes/causal_relative_gqa_training.cu` | Window and distance semantics shared with paged inference, F32 normalizers, query/key ownership and ordered warp reduction, single-tile BF16 weight and context publication with per-query-head value gradients |
| Metal sequence training and adjoints | `zig/lib/tile/src/sequence_training.zig`, `src/finetune/sequence_metal_tape.zig` | Row-major matrices with explicit transpose flags, FP32 cotangent accumulation, BF16 stores, full-sequence causal grouped attention with sinks and relative bias, stable route IDs, and the serving NVFP4/MXFP8 weight decoder |
| Frozen residual mix and head normalization adjoints | `prototypes/residual_block_mix_bf16.cu`, `prototypes/head_norm_bf16.cu` | Scaled and normalized source values, softmax and controller-gate cotangents, interleaved RMS pairs, clipping branches, F32 gradient publication and frozen BF16 scales |
| Frozen block-scaled expert training | `kernels/block_scaled_weight_decode_bf16.cuh`, `kernels/routed_swiglu.cuh`, `prototypes/routed_block_scaled_projection.cu`, `src/tile/families/native/metal/routed_block_scaled_projection.metal` | Bounded BF16 weight expansion, NVFP4/MXFP8 scale ordering, gate/up row order, fixed top-k IDs, ordered FP32 SiLU with BF16 publication, and router and expert input adjoints. The shared `training.RoutedFeedForward` plan drives grouped training in `ops/cuda/training_tape.zig`. |
| Fused FP32 AdamW | `zig/lib/tile/src/adamw_f32.zig` → `prototypes/adamw_f32.cu` | FP32 weights, moments, bias corrections and decoupled weight decay. Optional guarded updates use 512-thread segmented norm reductions, ordered FP64 clipping and a device scale. |
| Softcapped sparse cross-entropy | `prototypes/softcapped_cross_entropy_f32.cu`, `src/tile/families/native/metal/elementwise_direct.metal` | F32 log-sum-exp, vocabulary target indexing, mean reduction and tanh VJP |
| Masked dense cross-entropy | `zig/lib/tile/src/cross_entropy.zig`, `src/ops/cuda/softcapped_cross_entropy.zig` | Packed soft targets, masked logits, optional per-row predictions and a global row count for gradients across split requests. Generated in the same CUDA image as sparse loss. |
| Dense attention physical storage | `src/ops/kernel_geometry.zig` (`DenseAttentionLayout`) | Token-major 2D and head-major 3D/4D contracts; reject mixed layouts and preserve backend compatibility defaults |
| CPU online attention rows | `linalg.attention.updateOnlineRow` | Conditional/scalar/SIMD maxima, empty-tile handling, rescale guards, vector width and statistic read/store order |
| CPU transposed matrix products | `linalg.bf16_gemm` | Shared ARM 8 × 8 tile with BF16/F32 or symmetric int8/i32 operands and accumulators, independently scaled int8 rows, parallel activation packing and output-page preparation, direct packing of stored BF16 words or streaming of F32 and GGUF weight rows, optional F32 bias and HWCAP2 dispatch |
| CPU paged F16/F32 decode | `src/ops/native_compute.zig` (`gqaPagedDecodeHeads`) | Canonical read-only host pages, eight independent width-256 query heads, F32 online softmax in chronological key order |
| CPU gated delta recurrence | `src/ops/gated_delta_recurrence.zig` | The ARM long-prefix schedule streams four channel-major taps for each 128-channel Q/K/V head. It preserves tap and key reduction order, SiLU, F32 normalization, and canonical continuation history. |
| CPU BF16 attention | `linalg.attention_bf16` | Token-major unmasked width-64 heads or full-prefix causal width-256 heads with 4:1 GQA. Both use 8 × 8 ARM matrix tiles, F32 softmax and BF16 probability panels. Causal tiles share packed K/V within each head group. Unmasked attention also supports independently scaled int8 Q/K scores. Workers claim short query ranges from the same head and pack each eight-row query tile locally. K/V panels are shared across workers. |
| CPU causal query tiles | `linalg.attention.flashCausalAttentionHostInto` | Original tile sizes, packed strides, alignment and reduction order; explicit scratch and destination; ordinary empty shapes retain compatibility |
| CPU packed quantization | `src/graph/quant_recipe.zig` (`dotBlock`, `dotKBlock`, `decode`, `unpackIntegerBlock`, `writeScaleHeader`) | Packed expressions, ordered low/high halves, centered versus affine scaling, SIMD byte bounds, subblock/offset induction, Q3 integer-header staging, Q4 paired halves, retained Q5_1 wide decode, prepared byte ABI and deferred Q6×Q8 sum correction |
| Quantized Metal matrix phases | `ANTFLY_MSL_QUANT_SWIZZLE16`, `ANTFLY_MSL_MATRIX_4X1_*`, `ANTFLY_MSL_MATRIX_4X2_*` | Swizzle groups, scalar/vector acquisition, unroll and SIMD barriers, M32/M64 right-operand advance, output pitch and scratch publication |
| Wide CPU segment GEMM | `native.WideSegmentAttentionGemm` | 512-query BLAS tile, explicit key reuse; model admission remains in adapters |
| F32 attention input normalization and partial M-RoPE | `src/ops/cuda/attention_inputs_f32.zig` | Separate Q/K norms, gate extraction, coordinate axes and partial rotary width |
| BF16 encoder block phases | `src/ops/cuda/encoder_block_bf16.zig` | BF16/F32 publication boundaries, image segmentation, normalization and rotary schedules |
| BF16 projection epilogues | `src/ops/cuda/projection_epilogues_bf16.zig`, `prototypes/projection_dot_bias_bf16.py` | SM121 tiles, explicit FP32 bias rounding, GELU versus residual epilogue and input/output precision |
| cuBLASLt tensor-core projections | `src/ops/cuda/cublaslt.zig` | Split-K compute-type reduction policy and shape, workspace, alignment and precision in plan identity |
| BF16 projection with top-1 reduction | `src/ops/cuda/projection_top1_bf16.zig` | Fixed K1024/N248320 schedule, suppression policy, two-stage reduction and 32768/16-byte shared memory |
| Embedded CUDA program ownership | `src/ops/cuda/embedded_module.zig` | Transactional entry lookup, lazy per-image ownership and direct caller-owned launches |
| Q4_0/Q8_1 singleton projections | `src/tile/families/native/cuda/projection_direct.cu`, `src/ops/cuda/kernels.zig` | Exact K/N geometry, single-row admission, column ownership, 4/5/8-warp schedules, F32 publication and immutable ordinary/prepared launch identity |
| Q4_0 × q8_1 half-block dot helpers | `zig/lib/tile/src/q4_0_q8_1_dot.zig` (centered words and centered pairs; the packed-pair helper is the tile family `quant_cuda.q4_0_q8_1_pair_dot`, the centered-words form is emitted inside the shared CUDA helper region) | Nibble unpacking per form, four `__dp4a` products in low/high order and the scale product |
| Promoted Q4_0 CUDA gated down projection | `zig/lib/tile/src/q4_0_projection_rows.zig` (tile family `quant_cuda.q4_0_projection_rows`: `antfly_q4_0_down_q8_1_mmv_v1` over the q8_1 down schedule `ffn_schedules`, which it also writes to `zig/lib/tile/src/templates/cuda_q4_q8_projection.cuh`; the quant CUDA renderer reads its format and policy) | The q8_1 down schedule with the legacy zero-sum q8_1 policy: threads, columns per block, warp sums then the shared fold |
| Runtime-wired Q4_0 CUDA candidate | `zig/lib/tile/src/q4_0_projection_rows.zig` (tile family `quant_cuda.q4_0_q8_1_candidates`: the one-row Q4_0 × q8_1 argmax stage) | Lowest-index argmax ties with suppressed tokens |
| Metal small-batch quant projections | `zig/lib/tile/src/quant_metal_small_batch.zig` (per-format lane decoders from the shared `quant_recipe` in lib/tile, decode policies, kernel bodies, the `metal_projection_native.metal` schedules it writes, the production route schedules the tile family `quant_metal.small_batch_launch` launch table and the tile family `quant_metal.q4_0_small_batch`, which holds the Q4_0 kernel with its helpers and the native schedules ahead of the quant generator's Metal region; the quant Metal renderer and the runtime JIT call it through a writer) | Recipe arithmetic per format, reduction kind (simd sum, tree, hybrid, register tile, simdgroup matrix), threads/columns/rows per threadgroup and the always-inline decode policy |
| CPU quant projection regions | `zig/lib/tile/src/quant_cpu/` (the 96 `quant_cpu.*` tile regions of `src/ops/native_compute.zig`: prepared-weight row loops, worker schedules, integer and panel dots, grouped projections and activation pipelines; formerly quant-kernel-codegen). Their text is zig fmt-formatted, so `src/tile/families/rendered.zig` renders them at run time; check, write, inventory and ownership treat them like the compile-time regions | Row tiles (MR 1/2/4), panel widths, SDOT and portable dot forms, worker partitioning and the emitted statement order |
| GPU boundary operators, training attention replay and Metal attention phase macros | `zig/lib/tile/src/boundary_operators.zig` (tile families `boundary_operators.metal`/`.cuda` in `metal_kernels.m` and `kernels/ragged_boundary_programs.cuh`), `training_attention_replay.zig` (`training_attention_replay.<backend>.<phase>`, nine phases per backend in `metal_kernels.m` and `kernels/relative_attention_training.cuh`), `metal_attention_phases.zig` (`attention.metal_phase_macros`); one Metal-dialect source lowered to CUDA by identifier and phrase spellings, rendered at generator run time through `src/tile/families/rendered.zig` (formerly quant-kernel-codegen) | CUDA `erff` versus Metal's erf approximation and the other intrinsic spellings, address spaces, atomics and barriers lowered before compilation; entry ABI, scratch and execution width stay with the backend shells |
| Shared CUDA quant helpers and Metal compatibility paged attention | `zig/lib/tile/src/quant_cuda_renderer.zig` (`SharedHelpersOwner`, tile family `quant_cuda.shared_helpers`: one definition per Q4_0/Q4_K/Q6_K/Q8 value, scale and warp-reduction helper the generated CUDA kernels share) and `quant_metal_renderer.zig` (`CompatibilityAttentionOwner`, `attention.metal_paged_compatibility`: the compact-window, KV and 1024-thread decode-1x kernels and the ordered query-pair prefill), rendered at generator run time (formerly quant-kernel-codegen) | Helper bodies and their single definition before the generated attention region; decode-1x thread counts and the threadgroup-tree reduction |
| CPU packed QKV rotation | `src/ops/native_compute.zig` | F32 packed token rows, shared height/width phase tables, two rotated 12-head planes and a direct value copy |
| Dense projection admission | `dense_projection_policy.zig` | Workload, rows, output width, quant layout and packed-expert exclusion |

Paths above are relative to `zig/pkg/inference`; Metal helpers live under
`src/backends`. CUDA encoder source owners are `encoder_multimodal_programs.cuh`
and `encoder_fused_programs.cuh`, rather than a particular model's name.

## Names and compatibility

Use `antfly_tile.fexpr` for arithmetic shared between CPU and native programs;
`native_math` defines activation and affine profiles on that same tree. Keep
target approximations in the supplied math/source policy and use an explicit
FMA or F16/BF16 node where the original schedule requires one. Native templates
accept typed `fexpr.Emission` bindings, so adopting the IR does not require
changing a tuned reduction, MMA loop, barrier or scratch lifetime.

Use `native_normalization` for compatible export adapters. Select the original
statistics algorithm and affine association explicitly; a centered variance
pass, raw-moment tree and Welford recurrence are not interchangeable. A family
may share its exports and epilogue while retaining each reduction schedule.

Use `native_statistics.Tree` for matching shared-memory halving stages and
`native_layout.Program` for dense row transforms/first-match selection. Preserve
the existing branch-versus-select schedule, index bounds, mask storage and
barriers in their bindings. These are shared algorithm owners; splitting an
unchanged native source through `native_sources.zig` is only source packaging.
See [the migration plan](shared-native-kernel-programs.md) before adding another
algorithm vocabulary or describing generated regions as shared implementations.

The shared core also owns ordered scalar/strided dots (`native_projection.Dot`),
GRU arithmetic (`native_math.Gru`), attention state/window rules
(`native_attention`), page reconstruction (`layout.PageTable`), and FFT complex
products/butterflies (`native_audio`). `native_convolution.Direct` specializes
1D as a unit-width spatial axis; preserve the caller's signedness and bias
policies. Native CUDA fixed-size FFT and sparse mel arithmetic use `native_audio` too;
vendor FFT and distinct MMA schedules remain separate choices.
Shared online expressions also supply segmented, split and cooperative-matrix
programs through `attention_shared_phases`; their native source tokens remain
unchanged. Relocating those schedule shells is not algorithm-reduction credit.
Keep BF16 softmax's shared-tree and warp-finish register allocations in separate
entrypoints. `native_statistics.Bf16ScoreSoftmax` owns geometry and qualified
dispatch admission; unqualified devices retain the baseline entrypoint.
Transpose's descriptor generates launch constants for the production host
adapters. Window packing retains distinct batched-remainder and derived-window
decompositions: substituting the latter regressed Metal timing in qualification.

Attach `region.shared` provenance to the actual consuming source indices and
compatibility exports. State whether the program owns a phase or a full body;
the inventory verifier fingerprints only owners present in the build inputs.
Missing provenance is unclassified, rather than evidence that a native body is
shared or unused. Do not relabel a raw template as a shared algorithm to raise
coverage.

Use operation, storage and schedule names for new helpers, entrypoints and source
owners. For example, `antfly_qkv_rope_two_axis_bf16` describes its contract;
a model-prefixed copy would hide that reuse opportunity. Keep shape variants
under the existing static family and catalog.

The imported SM89 small-projection symbols retain their upstream device ABI.
Their host fields and immutable recipe leaves describe Q4/Q8 operations and exact
K/N geometry; extend that family rather than adding a model-specific launcher.
Ordinary and assigned-output execution share the checked launcher and successful
launch counters. Model/device qualification remains in the calling adapter.

RGB conversion similarly exposes its BT.601 policy as an operation. The model
adapter selects processor compatibility and interprets planar patches. Residual
projector GEMMs preflight every required vendor plan before numerical submission;
a submitted error propagates and drains scratch rather than selecting another
arithmetic path after partially writing the result.

A new production export must have a production dispatch path, not just a
registry lookup or a numerical test. Trace computed field names, vtables,
precision/layout selection and offline benchmark consumers before removing or
adding adapters. Preserve independent references and explicitly owned experiments
in their test/offline owners. State the exact compatibility consumer when
retaining a historical symbol; that exception does not authorize new
model-prefixed launch APIs or exports.

Some exported CUDA symbols and graph operations retain historical names for
compatibility. They are adapters to shared programs, not naming examples for new
kernels. Renaming a private entrypoint requires updating every lookup, catalog,
artifact symbol check, source identity and validation tool that consumes it.

`RangeTrainingAttentionAttrs` owns the deterministic range-attention layout;
`ModernBertTrainingAttentionAttrs` is its compatibility alias. The pre-existing
`SegmentTrainingAttentionAttrs` includes dropout and has a different layout
contract. Preserve these differences rather than interchange types by name.

New model loaders can populate `QuantizedStorage.dense_workload` directly.
`models/projection_workload.zig` is a compatibility adapter for checkpoint naming
conventions. Explicit workload metadata is authoritative; unknown source names
leave canonical operation hints available. Promotion still uses the existing
cache budgets, ownership guards and fallback behavior. A workload hint does not
permit bypassing cache lifetime or allocation checks.

## Sharing without losing a schedule

Share matching phases, retaining the native geometry and storage that make each
schedule efficient. Prefer compile-time traits or an existing source fragment.
The MPP gate fragment emits the same native programs for two storage/publication
contracts. The segmented-attention backward score fragment retains the callers'
original barrier sites and distinct dQ versus dK/dV accumulation directions.

Use `native/cuda_phases.zig` and `native/metal_phases.zig` for exact shared
indexing, score, reduction and publication phases. Expand readable MSL before
`program.metal` encoding; existing Objective-C owners use the shared boundary
representation. Keep specialization tags in their instance context. Tags use
identifier names so native aggregate initializers stay literal. For this form of
source sharing, freeze and compare the complete native compiler inputs byte for
byte; shrinking the authored phase copies does not shrink the emitted kernels.

Paged split attention uses the static admission policies in
`native/metal_attention_gqa_split.zig`: extend those stage/merge instances for
an admitted layout instead of copying the kernels into a model owner. Dense
F32/F16/BF16 scalar/reduction exports share `metal_phases.dense_rows`; keep the
weight storage type explicit so the original precision overload is retained.
CUDA's online-softmax family retains distinct shared-half and register-F32
probability publication. Sharing a template does not permit merging those
rounding or scratch-lifetime contracts. The native WMMA owner also retains
`expf` versus `__expf` as a static policy; shared numerical code must not
substitute one for the other.

Metal Q8 small-row dispatch retains R2/R3 for two/three rows, uses R4 for
four through eight rows, and keeps R5 for larger fallback shapes. R4 was slower
than R2/R3 on some small shapes and slower than R5 on a larger fallback shape
in qualification. Check fallback coverage before retiring a row schedule.

Q4/Q8 paired-activation and fixed-row projection helper definitions belong to
their generated specialization families. Their shared dual-dot phases retain
explicit dense U32 versus routed U64 indexing and full/tail scopes. Keep these
width and schedule contracts when adding an instance. Before removing a
computed helper fragment, inspect both its generator consumers and references
in the complete native bundle plus recursively included project headers.

CUDA multi-row Q4/Q8 linear and QKV programs share `cuda_phases` row
accumulation/publication with explicit operand-array extents and warp counts.
Keep the named two-row operand schedule separate unless new qualification
supports changing its register contract. Metal Flash value/output phases retain
explicit key-tile pitch, head width, output owners and launch stride; their
score/softmax schedules remain independently admitted.

The portable causal stencil is compiled directly as CUDA and stringified as MSL.
It is not a runtime interpreter. Protect emitted source from host SDK macros and
reserved shader identifiers. Separate-product rounding has an explicit CUDA
intrinsic implementation and a Metal contraction/reassociation boundary; its
near-cancellation test runs in both fast and safe math modes.

Frequency evaluation, BF16 product rounding, finite-input policies and reduction
association are part of the numerical contract. Similar operation names do not
make different contracts interchangeable. Keep a native schedule when sharing
would alter its performance or arithmetic.

Carry source operand layout and leading dimensions into vendor GEMM selection.
Making a transposed operand contiguous, splitting a projection's output width,
or padding its row count can select a different reduction even with identical
values and accumulation dtype. Qualify these transformations on identical
inputs before treating them as interchangeable. Graph reuse must preserve the
selected numerical schedule as well as physical buffer capacity.

Inkling Mini's packed projections select a short-row reduction by expert
occupancy. Dense projections use the logical causal row count during paged
decode and checkpoint recomputation. Test both sides of a schedule boundary
with cancellation-sensitive operands. For attention-residual mixing, test the
FP32 mixed value and its normalized BF16 output. The second cast can hide a
change in source normalization, softmax or weighted accumulation.

Treat BF16 stores between operations as explicit numerical boundaries, including
preprocessing and normalization. Widening a stored BF16 value to F32 does not
undo its rounding; retaining an unrounded F32 intermediate changes the program.
Fuse a boundary into an existing producer when its arithmetic and publication
contract permit it. Keep logical source rows separate from padded physical rows
when selecting a reduction schedule, and qualify each supported width/layout.

Dense CPU decoder adapters can author a request-owned schedule through
`execution/dense_decoder_schedule.zig`. The graph describes physical liveness;
the adapter still calls its original eager operations in their original order.
Reuse the existing Native projection and prefix-attention implementations rather
than adding a second numerical forward. Prefix attention carries its actual
live row count and mask separately from the capacity-shaped KV banks.

Prepare metadata, retained weight sources and declared physical banks before
taking the Model gate. Metadata has its own admitted owner; KV payload and
physical workspace retain their original resource classes. Seal construction
capabilities after materialization and use the actual execution epoch at a stable
address. A reused Frame represents its real lifetime, not a completed invocation
on every token. Unknown allocator contracts, unsupported precision and tuned
schedules retain the original compatibility route. Validate source stamps again
under the gate before starting numerical work, and release quota callbacks only
after leaving that gate.

A region accepting dispatch does not prove GPU completion. Receive an actual
operation's terminal evidence before acquiring its banks, and publish that
evidence only after the provider finishes or drains that exact operation.
Unknown mixed work, transfers and failed drains retain quarantine. Region scratch
views bind their real allocation slot and epoch just as output views do; an
allocated buffer alone does not grant writable workspace authority.

## Qualification and accounting

Freeze the original programs before replacement. Compare original bits and
independent references across tails, layouts, masks, reset/continuation and
rounding boundaries. Check native registers, stack/local/shared storage and
retained MMA paths. Measure on actual Metal and CUDA hardware with paired orders
and controls; retain misses and distinguish shared-GPU measurements from isolated
results. Source-preserving changes can also prove emitted program identity.

New includes must enter the JIT/build identity closure. Relocated validation
sources must retain their native include closure; the CUDA oracle generators use
`lightonocr3/native_source_closure.py` for that purpose.

Report maintained device code, host policy, tests/docs, generated text and image
bytes separately. Count every shared owner once. Renaming a file or generating
several copies of one body does not itself reduce authored code. Use
`scripts/kernel_source_accounting.py --revision BASELINE --output RECEIPT`.

Use the shared `qualify_kernel_families.py` runner and native manifest executors
for model and operator comparisons. `check_cuda_native_programs.py` compares
instructions and resources across retained architectures. Their interfaces are
documented in `zig/pkg/inference/scripts/README.md`. Build-integrated checks and
regression tests remain with their current owners.

## Tile descriptions and native ownership

The portable Tile IR in `zig/lib/tile/src/` is a shared library with CPU vector lowering,
Metal/CUDA emitters and scalar references. Its model descriptions are adapters;
they do not replace the qualified native schedules by default. The optional
Whisper logits hook is qualified separately from the production library.

`families/native.zig` registers native source specializations. Extend an existing
operation-named owner, preserving its layout, precision and static schedule.
`native_program.zig` expands descriptions before native compilation. There is
one kernel generator, tile-kernel-codegen, and every native region belongs to
it. Regions whose text needs run-time formatting (zig fmt) are listed in
`families/rendered.zig` and rendered when the generator runs. Generated quant
and attention artifacts have no checked-in copies: tests, tools and the runtime
JIT render them in memory (`quant_kernel_compiler.renderArtifactSource`,
`tile-kernel-codegen --emit-cuda-attention <kind> <path>` for candidate cubins).
New Tile files must enter the generated `source_inputs.zig` manifest and the
enabled backend qualification identities.

Run `zig build tile-kernel-codegen test-tile-kernels` and
`zig build check-tile-whisper` for host checks; `zig build quant-kernel-metal-check`
compiles every generated Metal artifact offline with `xcrun metal`. The CUDA
kernel benchmark and the WebGPU quant fixtures are development commands
(`antfly-inference-dev bench-cuda`, `antfly-inference-dev wgsl-quant-fixtures`);
the production `antfly` CLI has neither. `check-tile-whisper` compiles the prototype
CLI without requiring a model. `scripts/check_metal_tile_programs.m` compiles all
prototype Metal kernels and checks the actual opt-in catalog hook against an
independent logits reference, canaries and optional AA/AB/BA timing controls.
Moving existing programs into generated regions earns no reduction credit; all
Tile renderer and native specialization sources remain authored production code.

## Native source files and offline programs

Direct Metal/CUDA exports belong to a generated region. Freshness checking
rejects new direct or ABI-macro exports outside generator ownership. Nine
legacy ABI shells contain tile-generated numerical regions: the boundary
operator and training attention replay shells.
Do not add a second generator around them.

The standalone D128 training source `bidirectional_delta_training.cu`
uses generated regions throughout. Its entry points follow the same ownership
audit as the CUDA bundle. The shared training tape and checkpointed decoder
both use `DeltaAdjoint.layout` and `DeltaScan.backward`. A scratch stripe
holds complete key groups, with boundary pairs first and packed updates
second. The short final stripe retains the same update offset. Gate
gradients stay per value head. Never reduce already rounded per-head Q/K
gradients or use atomic additions in place of the ordered channel reduction.

Generated coverage here counts the exported CUDA kernels. Their numerical
helpers can also be shared with other backends. The training image includes
the common CUDA and Metal depthwise stencil and the existing BSD-licensed
Welford reduction. The latter supplies moments only. Large matrix products
and supported convolutions can call cuBLASLt and cuDNN from the Zig plan.

New native families can keep readable `.cu` or `.metal` source under
`src/tile/families/native/`. Use `cudaSourceFamily` or `metalSourceFamily` and
`// native-program:entry SYMBOL` descriptions. Source order determines the
family's region order. The extractor validates unique names and boundaries;
Metal encoding happens once at the Objective-C boundary. Existing Objective-C
macro splices use `encodedMetalSourceFamily`. These files participate in the
checked source-input manifest and backend qualification identity.

`src/tile/cuda_standalone.zig` owns offline CUDA image identities, export names
and fixed launch resources. Tile codegen exports its JSON for the Python
producers; host launch owners consume the same typed catalog. Shared producer
support enforces pinned compiler, export and zero-scratch/resource contracts.
Normal serving does not require Python, Triton or source parsing.

On the qualified Linux toolchain, run:

```sh
python3 -B zig/pkg/inference/scripts/regen_cuda_standalone.py --report RECEIPT.json
```

The default checks every catalog image byte-for-byte. `--write` publishes images
only after every image's export contract passes. Scratch and compiler caches
stay in the worktree. This path requires NVCC 13.0.88 and Triton 3.7.1.

### CUDA toolkit policy

- Native images (the fatbin's SASS for every shipped target, sm_75 through
  sm_121, and the SM89 cubin) are built with the newest installed toolkit,
  CUDA 13.5.79 today (`NVCC_NATIVE`, default `/usr/local/cuda-13.5`).
- Every PTX we ship, bundled in the fatbin, the portable profile or a
  standalone image, is built with CUDA 13.0.88 (`NVCC_PTX`, PTX ISA 9.0), so
  it JITs on R580 and newer drivers.
- The runtime requires Driver API 13.0 for every load path.
- `regen-cuda-artifacts.sh` and `regen_cuda_standalone.py` pin both versions
  and refuse any other toolkit. The fatbin joins the native cubins and the
  13.0 PTX with the native toolkit's `fatbinary`.

## CUDA artifact size and export ownership

Source sharing and binary size are separate measurements: templates can still
instantiate every original program. Before removing an export, inspect computed
host lookups and planner/benchmark identities as well as textual call sites.
Consolidate identical programs only after checking parameter layouts, native
instructions and resources on every supported architecture. Preserve public
model adapters around operation-named launch ownership when needed.

`regen-cuda-artifacts.sh` builds the eight native targets (sm_75, sm_80, sm_89,
sm_90, sm_100, sm_110, sm_120 and sm_121) and compute75 PTX, and uses fast
compression for every fatbin image. That format requires CUDA 12.4-compatible
or newer drivers at the format level; the runtime enforces CUDA Driver API 13.0
for native images and bundled PTX alike.
See the inference README for deployment requirements. Compression trades about
1 ms of measured module
loading/first-launch time for a substantially smaller packaged image. Validate
exports through `cuobjdump` entry symbol tables; compressed blobs cannot be
checked reliably with raw byte searches. Portable PTX and standalone SM89 remain
separate profiles. Record packaged size, native code/resource identity and
startup cost separately in qualification receipts.

Model comparisons use exact output identity by default. If a model has an
explicit numerical budget, pin an independently generated F32 reference by SHA-256
and declare its absolute tolerance in the qualification case. Both revisions
must meet that reference; the baseline is never implicitly trusted as an oracle.
A baseline reference failure remains a failure, even when the candidate passes.
Export full and chunked-prefill logits to check state/position handling against
the same independent decoder reference without widening the chunk parity gate.

Standalone CUDA images share `EmbeddedModule` for fixed images and
`SelectedModule` for architecture-selected images. A dense export enum can be
used directly when its names are the device ABI. Use `initCurrent` or
`loadCurrent` when the caller has already selected the context; preserve the
qualified placement of context calls and cached returns. Keep launch geometry
and parameter packing with the tuned schedule. Retire children through checked
APIs before resetting their parent, so a failed unload remains retryable.

The standalone catalog now owns 17 PTX images, including activation, paged
attention, recurrence, vision and encoder/decoder families. Native NVCC flags
are per-family precision policies. `cuda-standalone-check -- --family <name>`
checks one exact family without requiring unrelated producer dependencies.
Historical image filenames and exported symbols are compatibility contracts;
new producer names describe operations and physical schedules.

## Consumed ownership inventory

`zig build check-kernel-ownership` runs the generator freshness check, exports
an inventory from their actual registries, and verifies every recorded region
and generated file against the shipped source. CI runs this check and its
negative controls. An absent, stale, duplicated, overlapping or unregistered
region fails the check. Native owner paths and registered families reject known
model-name tokens; use operation, dtype, layout and static schedule names when
adding an implementation. Compatibility symbols can retain their historical ABI.

For a retained report, run from the inference package:

```sh
zig build tile-kernel-codegen -- --inventory /tmp/kernel-ownership-inputs.json
python3 -B scripts/kernel_ownership_inventory.py --root ../../.. \
  --inventory /tmp/kernel-ownership-inputs.json --output /tmp/kernel-ownership.json
```

The report includes the generator's regions and files, standalone CUDA producers,
Tile source identities and the Q4/Q8 row schedule contracts. Canonical source
surrounds and recursively included native leaves are hashed and classified as
retained authored implementation. Include/template/macro references remain
consumers; a textual single-reference count never authorizes deletion.

`tile/q4_q8_schedule.zig` supplies the qualified two/four/eight-row linear and
four-row QKV extents to native emission and actual launch adapters. The native
ABI determines the named argument records. Its shared-memory sizes describe
static compiled storage, not additional dynamic launch scratch. Keep the named
two-row operands: replacing them with arrays increased registers in qualification.
New schedules require independent output/tail/replay checks and resource/performance
evidence before extending this contract.
