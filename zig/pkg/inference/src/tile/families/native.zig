// Copyright 2026 Antfly, Inc.
// SPDX-License-Identifier: Apache-2.0
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Export instances of the qualified native schedules. Existing quant-codegen
//! regions remain owned by their canonical cross-backend generators.
const r = @import("../region.zig");
const program = @import("../native_program.zig");
const convolution_bindings = @import("native/convolution_bindings.zig");
const cuda_phases = @import("native/cuda_phases.zig");
const layout_bindings = @import("native/layout_bindings.zig");
const metal_phases = @import("native/metal_phases.zig");
const row_statistics = @import("native/row_statistics.zig");
const cuda_selection_sources = @import("../native_sources.zig").sources(program.render(@embedFile("native/cuda/selection.cu"), row_statistics.cuda_selection), .cuda);
const metal_convolution_sources = @import("../native_sources.zig").sources(program.render(@embedFile("native/metal/convolution.metal"), convolution_bindings.metal), .metal);
const attention_prefix_bf16_sources = @import("../native_sources.zig").sources(@embedFile("native/cuda/attention_prefix_bf16.cu"), .cuda);

fn pairedProjectionUse(index: usize, entry: []const u8) r.ProgramUse {
    return .{
        .operation = "projection.paired_rows",
        .source = "src/tile/families/native/cuda_phases.zig",
        .scope = .phase,
        .source_index = index,
        .export_name = entry,
        .precision = "native F32 fold, activation and output index width",
        .schedule = "static paired warp publication; fixed-row L2 prefetch issue points remain explicit",
    };
}

pub const regions = r.regions(&.{
    r.shared(r.nativeFamily("../../lib/tile/src/templates/cuda_attention_scalar_phases.cuh", "", "attention.scalar_phases", struct {
        pub const source_0 = @import("antfly_tile").native_attention.CausalWindow.cudaSource() ++ @import("antfly_tile").native_attention.DecodeReplay.cudaSource();
    }), &.{.{ .operation = "attention.window_replay", .source = "../../lib/tile/src/native_attention.zig", .scope = .phase, .precision = "native wrapping U32 bounds and ordered device scalar acquisition", .schedule = "caller-owned guards; scalar and first/last-query tile bounds" }}),
    r.shared(r.metalFamily("training.adamw", metal_phases.adamw), &.{.{ .operation = "training.adamw", .source = "../../lib/tile/src/native_math.zig", .scope = .phase, .precision = "F32 ordered moments and decay", .schedule = "pointwise; preserve aliasing, gradient clear and optional flag" }}),
    r.shared(r.nativeFamily("src/ops/cuda/kernels/local_relative_attention_program.cuh", "", "statistics.relative_shuffle", row_statistics.cuda_relative_shuffle), &.{.{ .operation = "statistics.shuffle", .source = "../../lib/tile/src/native_statistics.zig", .scope = .phase, .precision = "F32 fmaxf / explicit RN addition", .schedule = "full warp XOR 16/8/4/2/1" }}),
    r.shared(r.nativeFamily("src/ops/cuda/kernels/ragged_boundary_programs.cuh", "", "statistics.ragged_shuffle", row_statistics.cuda_ragged_shuffle), &.{.{ .operation = "statistics.shuffle", .source = "../../lib/tile/src/native_statistics.zig", .scope = .phase, .precision = "F32 sum or native typed maximum", .schedule = "full warp XOR 16/8/4/2/1" }}),
    r.shared(r.nativeFamily("src/backends/metal_kernels.m", "", "attention.online_phases", @import("native/attention_shared_phases.zig").metal), &.{.{ .operation = "attention.online", .source = "../../lib/tile/src/native_attention.zig", .scope = .phase, .precision = "F32 native exp/exp2 and original product-plus-sum association; guards and publication unchanged", .schedule = "existing segmented, split, SIMD/MMA and cooperative-matrix schedules" }}),
    r.shared(r.nativeFamily("src/ops/cuda/kernels/dense_fast_attention_online.cuh", "", "attention.scalar_online", @import("native/attention_shared_phases.zig").cuda), &.{.{ .operation = "attention.online", .source = "../../lib/tile/src/native_attention.zig", .scope = .phase, .precision = "F32 expf and original product-plus-sum association", .schedule = "scalar key traversal and warp/block dot reduction; device scalars and shared publication unchanged" }}),
    r.shared(r.metalFamily("layout.paged_token", @import("native/attention_programs.zig").metal_page), &.{.{ .operation = "layout.page_table", .source = "../../lib/tile/src/layout.zig", .scope = .body, .precision = "U32 wrapping token-base entries", .schedule = "contiguous or token-base page table" }}),
    r.shared(r.cudaFamily("attention.relative_helpers", @import("native/attention_programs.zig").cuda_relative), &.{.{ .operation = "projection.ordered_products", .source = "../../lib/tile/src/native_projection.zig", .scope = .phase, .precision = "F32 combined relative products and probability VJP dot", .schedule = "ordered scalar coordinates; forward and backward share the identical score helper" }}),
    r.shared(r.nativeFamily("src/ops/cuda/kernels/relative_attention_tensor_tiles.cuh", "", "attention.relative_online.schedule0", @import("native/attention_programs.zig").cuda_tensor_online), &.{.{ .operation = "attention.online", .source = "../../lib/tile/src/native_attention.zig", .scope = .phase, .precision = "F32 finite-sentinel guards and expf; preserve F16/BF16 publication", .schedule = "native MMA/warp schedule retains maximum, probability reduction and rescale barriers" }}),
    r.shared(r.nativeFamily("src/ops/cuda/kernels/relative_attention_tensor_tiles.cuh", "", "attention.relative_online.schedule1", @import("native/attention_programs.zig").cuda_tensor_online), &.{.{ .operation = "attention.online", .source = "../../lib/tile/src/native_attention.zig", .scope = .phase, .precision = "F32 finite-sentinel guards and expf; preserve F16/BF16 publication", .schedule = "native MMA/warp schedule retains maximum, probability reduction and rescale barriers" }}),
    r.nativeFamily("src/ops/cuda/kernels/bf16_mirror_epilogues.cuh", "", "normalization.layer_norm_bf16_mirror", struct {
        pub const sources = @import("../native_sources.zig").sources(@import("antfly_tile").bf16_mirror_epilogues.layer_norm_cuda_source, .cuda);
    }),
    r.nativeFamily("src/ops/cuda/kernels/bf16_mirror_epilogues.cuh", "", "elementwise.gelu_erf_bf16_mirror", struct {
        pub const sources = @import("../native_sources.zig").sources(@import("antfly_tile").bf16_mirror_epilogues.gelu_cuda_source, .cuda);
    }),
    r.nativeFamily("src/ops/cuda/kernels/gliner25_attention_fp32.cuh", "", "attention.disentangled_rows_f32", struct {
        pub const sources = @import("../native_sources.zig").sources(@import("antfly_tile").disentangled_attention_rows.cuda_source, .cuda);
    }),
    r.nativeFamily("src/ops/cuda/compact_rows.cu", "", "rows.compact", struct {
        pub const sources = @import("../native_sources.zig").sources(@import("antfly_tile").compact_rows.cuda_source, .cuda);
    }),
    r.nativeFamily("src/ops/cuda/prototypes/unmasked_gqa_flash.cu", "", "attention.grouped_flash", struct {
        pub const sources = @import("../native_sources.zig").sources(@import("antfly_tile").grouped_flash_attention.cuda_source, .cuda);
    }),
    r.shared(r.nativeFamily("src/ops/cuda/kernels/vision_bf16_attention_m32n16.cuh", "", "attention.vision_online", @import("native/attention_programs.zig").cuda_vision_online), &.{.{ .operation = "attention.online", .source = "../../lib/tile/src/native_attention.zig", .scope = .phase, .precision = "F32 finite-sentinel guards and expf or reverse-tile exp2f before BF16 rounding", .schedule = "16 forward or 128 reverse keys per online update, with warp reduction and rescale barriers" }}),
    r.shared(r.nativeFamily("src/ops/cuda/kernels/wmma_tile_program.cuh", "", "attention.online_row64", @import("native/attention_programs.zig")), &.{.{ .operation = "attention.online", .source = "../../lib/tile/src/native_attention.zig", .scope = .phase, .precision = "F32 state; F16 or F32 probability publication", .schedule = "two scores per lane, shuffle 16/8/4/2/1" }}),
    r.shared(r.metalFamily("projection.scalar_helpers", @import("native/projection_helpers.zig").metal), &.{ .{ .operation = "projection.dot", .source = "../../lib/tile/src/native_projection.zig", .scope = .phase, .precision = "F32 inputs; F32/F16/BF16 weights; F32 accumulator", .schedule = "serial or 32-lane strided" }, .{ .operation = "statistics.tree", .source = "../../lib/tile/src/native_statistics.zig", .scope = .phase, .precision = "F32", .schedule = "32-lane shared tree" } }),
    r.shared(r.nativeFamily("src/ops/cuda/kernels/projection_rows_cols_tree.cuh", "", "projection.shared_tree", @import("native/row_statistics.zig").projection), &.{.{ .operation = "statistics.tree", .source = "../../lib/tile/src/native_statistics.zig", .scope = .body, .precision = "F32", .schedule = "256 lanes; nested row/column planes" }}),
    r.shared(r.nativeFamily("src/ops/cuda/kernels/row_program.cuh", "", "attention.online_bf16_rows", @import("native/attention_programs.zig").cuda_online_bf16_rows), &.{.{ .operation = "attention.online", .source = "../../lib/tile/src/native_attention.zig", .scope = .phase, .precision = "F32 denominator and BF16 probabilities", .schedule = "Flash scaled exponent or efficient exp2, K8 MMA" }}),
    r.shared(r.nativeFamily("src/ops/cuda/kernels/row_program.cuh", "", "statistics.shared_tree", @import("native/row_statistics.zig")), &.{.{ .operation = "statistics.tree", .source = "../../lib/tile/src/native_statistics.zig", .scope = .body, .precision = "F32", .schedule = "interleaved planes; runtime block width" }}),
    r.shared(r.nativeFamily("src/ops/cuda/kernels/q8_projection_tile4.cuh", "", "statistics.q8_columns", row_statistics.cuda_include_column4), &.{.{ .operation = "statistics.tree", .source = "../../lib/tile/src/native_statistics.zig", .scope = .phase, .precision = "F32 ordered shared tree; existing publication and nonfinite policy", .schedule = "original halving stages, column unrolling, scratch and barriers" }}),
    r.shared(r.nativeFamily("src/ops/cuda/kernels/quant_tile4_publish.cuh", "", "statistics.quant_columns", row_statistics.cuda_include_column4), &.{.{ .operation = "statistics.tree", .source = "../../lib/tile/src/native_statistics.zig", .scope = .phase, .precision = "F32 ordered shared tree; existing publication and nonfinite policy", .schedule = "original halving stages, column unrolling, scratch and barriers" }}),
    r.shared(r.nativeFamily("src/ops/cuda/kernels/quant_argmax_publish.cuh", "", "statistics.quant_argmax_columns", row_statistics.cuda_include_argmax), &.{.{ .operation = "statistics.tree", .source = "../../lib/tile/src/native_statistics.zig", .scope = .phase, .precision = "F32 ordered shared tree; existing publication and nonfinite policy", .schedule = "original halving stages, column unrolling, scratch and barriers" }}),
    r.shared(r.nativeFamily("src/ops/cuda/kernels/q4_k_tiled_dot.cuh", "", "statistics.quant_scalar", row_statistics.cuda_include_scalar256), &.{.{ .operation = "statistics.tree", .source = "../../lib/tile/src/native_statistics.zig", .scope = .phase, .precision = "F32 ordered shared tree; existing publication and nonfinite policy", .schedule = "original halving stages, column unrolling, scratch and barriers" }}),
    r.shared(r.nativeFamily("src/ops/cuda/kernels/dense_qkv_tiled.cuh", "", "statistics.dense_qkv", row_statistics.cuda_include_scalar_block), &.{.{ .operation = "statistics.tree", .source = "../../lib/tile/src/native_statistics.zig", .scope = .phase, .precision = "F32 ordered shared tree; existing publication and nonfinite policy", .schedule = "original halving stages, column unrolling, scratch and barriers" }}),
    r.shared(r.nativeFamily("src/ops/cuda/kernels/score_softmax_bf16_program.cuh", "", "statistics.score_bf16", row_statistics.cuda_include_score_softmax), &.{.{ .operation = "statistics.tree", .source = "../../lib/tile/src/native_statistics.zig", .scope = .phase, .precision = "F32 ordered shared tree; existing publication and nonfinite policy", .schedule = "original halving stages, column unrolling, scratch and barriers" }}),
    r.metalFamily("attention.relative_score_softmax", @import("native/relative_score_softmax.zig")),
    r.metalFamily("training.math", metal_phases),
    r.shared(r.metalFamily("normalization.epilogue", @import("native/metal_normalization_epilogue.zig")), &.{ .{ .operation = "statistics.tree", .source = "../../lib/tile/src/native_statistics.zig", .scope = .phase, .precision = "F32", .schedule = "raw moments, bounded shared tree", .source_index = 0 }, .{ .operation = "statistics.tree", .source = "../../lib/tile/src/native_statistics.zig", .scope = .phase, .precision = "F32; F16 widening or precomputed sumsq inputs", .schedule = "RMS shared tree", .source_index = 1 } }),
    r.metalFamily("projection.epilogue", @import("native/metal_projection_epilogue.zig")),
    r.shared(r.nativeFamily("src/ops/cuda/prototypes/bf16_activation_programs.cu", "", "normalization.heads", @import("native/cuda_normalization_epilogue.zig").heads), &.{.{ .operation = "normalization.rms", .source = "../../lib/tile/src/native_math.zig", .scope = .phase, .precision = "F32 head normalization and gate, F16 projection input", .schedule = "128-thread warp sum or 256-thread shared tree" }}),
    r.nativeFamily("src/ops/cuda/prototypes/bf16_activation_programs.cu", "", "statistics.register_softmax", @import("native/row_statistics.zig").register_softmax),
    r.shared(r.nativeFamily("src/ops/cuda/prototypes/bf16_activation_programs.cu", "", "projection.gated", @import("native/cuda_projection_epilogue.zig").gated), &.{.{ .operation = "projection.silu_product", .source = "../../lib/tile/src/fexpr.zig", .scope = .phase, .precision = "F32 SiLU and product, single F16 or BF16 rounding", .schedule = "contiguous input planes, dense or strided publication" }}),
    r.cudaFamily("projection.epilogue", @import("native/cuda_projection_epilogue.zig")),
    r.shared(r.nativeFamily("src/ops/cuda/prototypes/bf16_activation_programs.cu", "", "normalization.narrow", @import("native/cuda_normalization_epilogue.zig").narrow), &.{.{ .operation = "normalization.rms", .source = "../../lib/tile/src/native_math.zig", .scope = .phase, .precision = "F32 scale then weight, single F16 or BF16 rounding", .schedule = "256-thread shared tree, direct projection input" }}),
    r.nativeFamily("src/ops/cuda/prototypes/bf16_activation_programs.cu", "", "activation.bf16_publication", struct {
        pub const sources = @import("../native_sources.zig").sources(@import("antfly_tile").bf16_activation.cuda_source, .cuda);
    }),
    r.cudaFamily("normalization.epilogue", @import("native/cuda_normalization_epilogue.zig")),
    r.metalFamily("rms_norm", @import("native/metal_rms_norm.zig")),
    r.cudaFamily("rms_norm", @import("native/cuda_rms_norm.zig")),
    r.nativeFamily("src/ops/cuda/kernels/rms_q8_1_register_rows.cuh", "", "rms_q8_1.register_rows", @import("native/cuda_rms_q8_1_register_rows.zig")),
    r.shared(r.nativeFamily("src/ops/cuda/kernels/quant_rows_prefetch_l2.cuh", "", "quant_cuda.rows_prefetch_l2", @import("native/cuda_quant_rows_prefetch_l2.zig")), &.{pairedProjectionUse(0, "antfly_gemma4_e4b_pair_prefetch_l2")}),
    r.metalFamily("layer_norm", @import("native/metal_layer_norm.zig")),
    r.cudaFamily("layer_norm", @import("native/cuda_layer_norm.zig")),
    r.shared(r.metalFamily("selection.indexed_maximum", row_statistics.metal_indexed_maximum), &.{.{ .operation = "selection.indexed_maximum", .source = "../../lib/tile/src/native_statistics.zig", .scope = .phase, .precision = "F32 unordered comparison; exact ties choose lower U32 index; caller-owned seeds and suppression", .schedule = "halving shared tree; original rhs/lhs loads and stage barriers" }}),
    r.shared(r.nativeFamily("src/ops/cuda/kernels/scalar_argmax_fold.cuh", "", "selection.indexed_maximum", row_statistics.cuda_indexed_maximum), &.{.{ .operation = "selection.indexed_maximum", .source = "../../lib/tile/src/native_statistics.zig", .scope = .phase, .precision = "F32 unordered comparison; exact ties choose lower U32 index; caller-owned seeds and suppression", .schedule = "halving shared tree; original rhs/lhs loads and stage barriers" }}),
    r.metalFamily("argmax", @import("native/metal_argmax.zig")),
    r.cudaFamily("argmax", @import("native/cuda_argmax.zig")),
    r.metalFamily("reduce.embedding_lookup", @import("native/metal_reduce_embedding_lookup.zig")),
    r.cudaFamily("reduce.embedding_lookup", @import("native/cuda_reduce_embedding_lookup.zig")),
    r.cudaFamily("reduce.rope", @import("native/cuda_reduce_rope.zig")),
    r.metalFamily("reduce.rope", @import("native/metal_reduce_rope.zig")),
    r.shared(r.metalFamily("reduce.rows", @import("native/metal_reduce_rows.zig")), &.{.{ .operation = "statistics.tree", .source = "../../lib/tile/src/native_statistics.zig", .scope = .phase, .precision = "F32 maximum/sum; original nonfinite and empty-row policy", .schedule = "256-lane halving shared tree; native softmax/log-softmax and reduction epilogues" }}),
    r.metalFamily("reduce.scan", @import("native/metal_reduce_scan.zig")),
    r.metalFamily("reduce.gated_delta_norm", @import("native/metal_reduce_gated_delta_norm.zig")),
    r.metalFamily("recurrence.gated_delta_step", @import("native/metal_gated_delta_step.zig")),
    r.cudaFamily("recurrence.gated_delta_step", @import("native/cuda_gated_delta_step.zig")),
    r.metalFamily("recurrence.transducer_step", @import("native/metal_transducer_step.zig")),
    r.metalFamily("reduce.recurrent_norm", @import("native/metal_reduce_recurrent_norm.zig")),
    r.metalFamily("reduce.recurrent_norm_cached", @import("native/metal_reduce_recurrent_norm_cached.zig")),
    r.shared(r.metalFamily("reduce.sample", @import("native/metal_reduce_sample.zig")), &.{
        .{ .operation = "statistics.tree", .source = "../../lib/tile/src/native_statistics.zig", .scope = .phase, .source_index = 0, .precision = "F32 max/sum; disabled scratch planes untouched", .schedule = "halving threadgroup tree; conditional second maximum plane" },
        .{ .operation = "sampling.radix4", .source = "../../lib/tile/src/native_sampling.zig", .scope = .phase, .source_index = 0, .precision = "positive F32 bit keys; guarded pass-zero mask", .schedule = "retain distinct serial and SIMD histogram accumulation" },
        .{ .operation = "sampling.uniform", .source = "../../lib/tile/src/native_sampling.zig", .scope = .phase, .source_index = 1, .precision = "wrapping U32 avalanche; high-24-bit F32 uniform; preserve endpoint rounding", .schedule = "per-token counter hash; original random stream" },
        .{ .operation = "sampling.topk", .source = "../../lib/tile/src/native_sampling.zig", .scope = .phase, .source_index = 2, .precision = "F32 comparison; ordered stable insertion and original NaN admission", .schedule = "serial bounded insertion; per-block and final merge" },
    }),
    r.metalFamily("elementwise.gelu_backward", @import("native/metal_elementwise_gelu_backward.zig")),
    r.metalFamily("elementwise.apply", @import("native/metal_elementwise_apply.zig")),
    r.metalFamily("elementwise.lora", @import("native/metal_elementwise_lora.zig")),
    r.metalFamily("elementwise.gated_product", @import("native/metal_elementwise_gated_product.zig")),
    r.metalFamily("quant_metal.q4_0_mmv_pair", @import("native/metal_quant_metal_q4_0_mmv_pair.zig")),
    r.metalFamily("quant_metal.q4_0_mmv_linear", @import("native/metal_quant_metal_q4_0_mmv_linear.zig")),
    r.metalFamily("quant_metal.q8_0_linear_r_ext", @import("native/metal_quant_metal_q8_0_linear_r_ext.zig")),
    r.metalFamily("quant_metal.q4_0_linear_r_ext", @import("native/metal_quant_metal_q4_0_linear_r_ext.zig")),
    r.metalFamily("quant_metal.q4_0_linear_specialized", @import("native/metal_quant_metal_q4_0_linear_specialized.zig")),
    r.metalFamily("quant_metal.q4_0_linear_r_ext4", @import("native/metal_quant_metal_q4_0_linear_r_ext4.zig")),
    r.metalFamily("quant_metal.q4_0_pair_activation_mm_m32_n64", @import("native/metal_quant_metal_q4_0_pair_activation_mm_m32_n64.zig")),
    r.metalFamily("quant_metal.q4_0_pair_activation_mm_m32_n32", @import("native/metal_quant_metal_q4_0_pair_activation_mm_m32_n32.zig")),
    r.metalFamily("quant_metal.q8_0_linear_mm_sg_v2", @import("native/metal_quant_metal_q8_0_linear_mm_sg_v2.zig")),
    r.metalFamily("quant_metal.q8_0_linear_mm_sg_m64", @import("native/metal_quant_metal_q8_0_linear_mm_sg_m64.zig")),
    r.metalFamily("quant_metal.q8_0_linear_mm_sg_m64_f16", @import("native/metal_quant_metal_q8_0_linear_mm_sg_m64_f16.zig")),
    r.metalFamily("quant_metal.q8_0_kv_pair_mm_sg", @import("native/metal_quant_metal_q8_0_kv_pair_mm_sg.zig")),
    r.metalFamily("quant_metal.q8_0_pair_activation_mm_sg_v2", @import("native/metal_quant_metal_q8_0_pair_activation_mm_sg_v2.zig")),
    r.metalFamily("quant_metal.q8_0_pair_linear_r_ext", @import("native/metal_quant_metal_q8_0_pair_linear_r_ext.zig")),
    r.metalFamily("quant_metal.q8_0_pair_activation_multiply_r_ext", @import("native/metal_quant_metal_q8_0_pair_activation_multiply_r_ext.zig")),
    r.metalFamily("quant_metal.q8_0_pair_activation", @import("native/metal_quant_metal_q8_0_pair_activation.zig")),
    r.metalFamily("quant_metal.q8_0_activation_rhs_rows", @import("native/metal_quant_metal_q8_0_activation_rhs_rows.zig")),
    r.metalFamily("quant_metal.q6_k_nbodd", @import("native/metal_quant_metal_q6_k_nbodd.zig")),
    r.metalFamily("quant_metal.gemv_q1_0", @import("native/metal_quant_metal_gemv_q1_0.zig")),
    r.metalFamily("quant_metal.q4_0_id", @import("native/metal_quant_metal_q4_0_id.zig")),
    r.metalFamily("quant_metal.gemv_q8_0", @import("native/metal_quant_metal_gemv_q8_0.zig")),
    r.metalFamily("quant_metal.gemv_q8_1", @import("native/metal_quant_metal_gemv_q8_1.zig")),
    r.metalFamily("quant_metal.gemv_q2_k", @import("native/metal_quant_metal_gemv_q2_k.zig")),
    r.shared(r.metalFamily("quant_metal.q4_k_pair", @import("native/metal_quant_metal_q4_k_pair.zig")), &.{.{ .operation = "projection.quantized_subblocks", .source = "../../lib/tile/src/native_projection.zig", .scope = .phase, .precision = "Q4-K recipe decode; F32 accumulator; F32 or F16 publication", .schedule = "four SIMD groups; eight-value staging; two or four output columns" }}),
    r.metalFamily("quant_metal.gemv_q6_k", @import("native/metal_quant_metal_gemv_q6_k.zig")),
    r.metalFamily("quant_metal.gemv_iq4_nl", @import("native/metal_quant_metal_gemv_iq4_nl.zig")),
    r.metalFamily("quant_metal.gemv_nvfp4", @import("native/metal_quant_metal_gemv_nvfp4.zig")),
    r.metalFamily("quant_metal.gemv_iq2_xs", @import("native/metal_quant_metal_gemv_iq2_xs.zig")),
    r.metalFamily("quant_metal.dense_f32_1x", @import("native/metal_quant_metal_dense_f32_1x.zig")),
    r.metalFamily("quant_metal.dense_f16_1x", @import("native/metal_quant_metal_dense_f16_1x.zig")),
    r.metalFamily("quant_metal.dense_bf16_1x", @import("native/metal_quant_metal_dense_bf16_1x.zig")),
    r.metalFamily("quant_metal.dense_gemv", @import("native/metal_quant_metal_dense_gemv.zig")),
    r.metalFamily("quant_metal.row_gemv", @import("native/metal_quant_metal_row_gemv.zig")),
    r.metalFamily("routing.route_select", @import("native/metal_routing_route_select.zig")),
    r.metalFamily("selection.cluster_screened_argmax", @import("native/metal_selection_cluster_screened_argmax.zig")),
    r.metalFamily("quant_metal.dense_f32_multi_row", @import("native/metal_quant_metal_dense_f32_multi_row.zig")),
    r.metalFamily("quant_metal.dense_f16_multi_row", @import("native/metal_quant_metal_dense_f16_multi_row.zig")),
    r.metalFamily("quant_metal.dense_bf16_multi_row", @import("native/metal_quant_metal_dense_bf16_multi_row.zig")),
    r.metalFamily("quant_metal.q4_0_mm_sg", @import("native/metal_quant_metal_q4_0_mm_sg.zig")),
    // The launch shape of every production Metal small-batch route (formerly the quant-kernel-codegen launch-shape table).
    // The Q4_0 small-batch kernel with its helpers and the native projection schedules (formerly in the quant-kernel-codegen Metal region).
    r.metalFamily("quant_metal.q4_0_small_batch", struct {
        pub const source_0 = encodedRuntimeMetal(@import("antfly_tile").quant_metal_small_batch.q4_0_region);
    }),
    r.nativeFamily(r.metal_kernels_m, "", "quant_metal.small_batch_launch", struct {
        pub const source_0 = @import("antfly_tile").quant_metal_small_batch.launch_table;
    }),
    r.metalFamily("quant_metal.q8_0_mm_sg", @import("native/metal_quant_metal_q8_0_mm_sg.zig")),
    r.metalFamily("projection.quant_matmul", @import("native/metal_projection_quant_matmul.zig")),
    r.metalFamily("attention.prefill_sg8", @import("native/metal_attention_prefill_sg8.zig")),
    r.metalFamily("quant_metal.bf16_gate_up_mm", @import("native/metal_quant_metal_bf16_gate_up_mm.zig")),
    r.shared(r.cudaFamily("quant_cuda.dense_f32", @import("native/cuda_quant_cuda_dense_f32.zig")), &.{ .{ .operation = "projection.dot", .source = "../../lib/tile/src/native_projection.zig", .scope = .phase, .precision = "F32", .schedule = "serial and block-strided", .source_index = 0 }, .{ .operation = "statistics.tree", .source = "../../lib/tile/src/native_statistics.zig", .scope = .phase, .precision = "F32", .schedule = "256-thread shared tree", .source_index = 0 }, .{ .operation = "projection.dot", .source = "../../lib/tile/src/native_projection.zig", .scope = .phase, .precision = "F32", .schedule = "serial bias-seeded", .source_index = 3 } }),
    r.cudaFamily("quant_cuda.linear_f32_tile", @import("native/cuda_quant_cuda_linear_f32_tile.zig")),
    r.cudaFamily("quant_cuda.q8_0_tile", @import("native/cuda_quant_cuda_q8_0_tile.zig")),
    r.cudaFamily("quant_cuda.quantize_q8_1", @import("native/cuda_quant_cuda_quantize_q8_1.zig")),
    r.cudaFamily("quant_cuda.q4_q8", @import("native/cuda_quant_cuda_q4_q8.zig")),
    r.cudaFamily("quant_cuda.q6_q8_head", @import("native/cuda_quant_cuda_q6_q8_head.zig")),
    r.cudaFamily("quant_cuda.q4_0_tile", @import("native/cuda_quant_cuda_q4_0_tile.zig")),
    r.cudaFamily("quant_cuda.q4_0_q8_1_pair_dot", struct {
        pub const source_0 = @import("antfly_tile").q4_0_q8_1_dot.packed_pair_helper;
    }),
    // The promoted Q4_0 projections (formerly the quant-kernel-codegen "promoted matmul" region).
    r.cudaFamily("quant_cuda.q4_0_projection_rows", struct {
        pub const source_0 = @import("antfly_tile").q4_0_projection_rows.promoted_region;
    }),
    // The runtime-wired opt-in Q4_0 candidates and the q8_1 row quantizer (formerly in the quant-kernel-codegen dev matmul region).
    r.cudaFamily("quant_cuda.q4_0_q8_1_candidates", struct {
        pub const source_0 = @import("antfly_tile").q4_0_projection_rows.candidate_region;
    }),
    r.cudaFamily("quant_cuda.tc_hmma", @import("native/cuda_quant_cuda_tc_hmma.zig")),
    r.cudaFamily("quant_cuda.k_quant", @import("native/cuda_quant_cuda_k_quant.zig")),
    r.cudaFamily("quant_cuda.row_gemv", @import("native/cuda_quant_cuda_row_gemv.zig")),
    r.cudaFamily("quant_cuda.kquant_q8_1", @import("native/cuda_quant_cuda_kquant_q8_1.zig")),
    r.cudaFamily("routing.route_select", @import("native/cuda_routing_route_select.zig")),
    r.cudaFamily("selection.cluster_screened_argmax", @import("native/cuda_selection_cluster_screened_argmax.zig")),
    r.cudaFamily("projection.quant_matmul", @import("native/cuda_projection_quant_matmul.zig")),
    r.shared(r.cudaFamily("quant_cuda.pair_activation_q8_1", @import("native/cuda_quant_cuda_pair_activation_q8_1.zig")), &.{pairedProjectionUse(0, "antfly_linear_q4_0_pair_activation_q8_1_f32_tile4")}),
    r.cudaFamily("quant_cuda.cols4_tree", @import("native/cuda_quant_cuda_cols4_tree.zig")),
    r.cudaFamily("quant_cuda.qkv_q8_1", @import("native/cuda_quant_cuda_qkv_q8_1.zig")),
    r.shared(r.cudaFamily("quant_cuda.q4_0_projections", @import("native/cuda_quant_cuda_q4_0_projections.zig")), &.{pairedProjectionUse(2, "antfly_linear_q4_0_pair_activation_q8_1_f32_tile4_w8_e4b_ffn")}),
    r.cudaFamily("quant_cuda.embedding", @import("native/cuda_quant_cuda_embedding.zig")),
    r.shared(r.nativeFamily("src/ops/cuda/kernels/encoder_multimodal_programs.cuh", "", "convolution.stencil3_tiled", convolution_bindings.cuda_tiled), &.{.{ .operation = "convolution.stencil3_tiled", .source = "../../lib/tile/src/native_convolution.zig", .scope = .body, .precision = "F32 explicit FMA, bias before reduction, padded full K tile, widened batch/channel bases", .schedule = "16x16 output and K16 staging; 16x16 threads", .threads = @import("antfly_tile").native_convolution.Stencil3x3Stride2Tile16.threads, .static_scratch_bytes = @import("antfly_tile").native_convolution.Stencil3x3Stride2Tile16.scratch_bytes }}),
    r.shared(r.metalFamily("audio.channel_norm", @import("native/audio_bindings.zig").metal_channel), &.{.{ .operation = "audio.channel_norm", .source = "../../lib/tile/src/native_audio.zig", .scope = .body, .precision = "F32 centered two-pass; Metal native contraction and max(value, zero)", .schedule = "serial strided channels" }}),
    r.nativeFamily("src/ops/cuda/kernels/encoder_multimodal_programs.cuh", "", "statistics.score_bf16_warp256", row_statistics.bf16_narrow_exports),
    r.shared(r.nativeFamily("src/ops/cuda/kernels/encoder_multimodal_programs.cuh", "", "audio.frontend", @import("native/audio_bindings.zig").cuda_frontend), &.{.{ .operation = "audio.frontend", .source = "../../lib/tile/src/native_audio.zig", .scope = .body, .precision = "F32 explicit RN arithmetic and fmaxf(zero, value); wide batch bases", .schedule = "serial strided channels and per-element window/magnitude/log/permutation" }}),
    r.shared(r.nativeFamily("src/ops/cuda/kernels/encoder_multimodal_programs.cuh", "", "audio.fixed512", @import("native/audio_bindings.zig")), &.{ .{ .operation = "audio.fft", .source = "../../lib/tile/src/native_audio.zig", .scope = .phase, .precision = "F32 explicit __fadd_rn/__fsub_rn/__fmul_rn", .schedule = "512-point radix2; 256 threads; retain split or float2 temporaries" }, .{ .operation = "audio.mel_projection", .source = "../../lib/tile/src/native_audio.zig", .scope = .phase, .source_index = 1, .precision = "F32 sparse filter sum with explicit product/add rounding and nonfinite full-spectrum traversal", .schedule = "128 filters; fixed plan; block-wide nonfinite vote" } }),
    r.nativeFamily("src/ops/cuda/kernels/local_relative_attention_program.cuh", "", "attention.local_relative_source", @import("native/cuda_local_relative_source.zig")),
    r.metalFamily("attention.kv_seed", @import("native/metal_attention_kv_seed.zig")),
    r.metalFamily("attention.qkv_split", @import("native/metal_attention_qkv_split.zig")),
    r.metalSourceFamily("attention.sdpa_f32_hd72_q8", @import("antfly_tile").sdpa_f32_hd72.metal_source),
    r.metalSourceFamily("attention.sdpa_f32_tensor", @import("antfly_tile").sdpa_f32_tensor.metal_source),
    r.metalFamily("attention.vision_flash_q32", @import("native/metal_attention_vision_flash_q32.zig")),
    r.metalFamily("attention.shifted_window", @import("native/metal_attention_shifted_window.zig")),
    r.metalFamily("attention.dense_causal_sg", @import("native/metal_attention_dense_causal_sg.zig")),
    r.metalFamily("attention.gqa_split", @import("native/metal_attention_gqa_split.zig")),
    r.metalFamily("attention.decode_wide", @import("native/metal_attention_decode_wide.zig")),
    // Single-query decode attention as the schedule every backend shares
    // (lib/tile/src/decode_attention.zig).
    r.metalSourceFamily("attention.decode_shared", @import("antfly_tile").decode_attention.renderEntries(.{ .name = "antfly_decode_attention_f16" }, .metal)),
    r.cudaSourceFamily("attention.block", @import("../attention_unmasked.zig").dense_rows_source),
    r.cudaSourceFamily("attention.dense_threads", @import("../attention_unmasked.zig").dense_threads_source),
    r.cudaSourceFamily("attention.exact", @import("../attention_unmasked.zig").exact_source),
    r.cudaSourceFamily("attention.score_softmax", @import("../attention_unmasked.zig").score_softmax_source),
    r.cudaFamily("attention.gqa_fast", @import("native/cuda_attention_gqa_fast.zig")),
    r.cudaFamily("attention.gqa_decode", @import("native/cuda_attention_gqa_decode.zig")),
    r.cudaFamily("attention.gqa_decode_wide", @import("native/cuda_attention_decode_wide.zig")),
    r.cudaSourceFamily("attention.decode_shared_cuda", @import("antfly_tile").decode_attention.renderEntries(.{ .name = "antfly_decode_attention_f16" }, .cuda)),
    r.cudaFamily("attention.qkv_tiled", @import("native/cuda_attention_qkv_tiled.zig")),
    r.cudaSourceFamily("attention.warp", @import("../attention_unmasked.zig").window_rows_source),
    r.cudaSourceFamily("attention.tiles_f16", @import("../attention_unmasked.zig").tiles_source),
    r.cudaSourceFamily("attention.window_tiles", @import("../attention_unmasked.zig").window_tiles_source),
    r.cudaFamily("attention.ragged_tc", @import("native/cuda_attention_ragged_tc.zig")),
    r.metalFamily("projection.bf16_vec4", @import("native/metal_projection_bf16_vec4.zig")),
    r.shared(r.metalFamily("projection.matrix_rows_helper", @import("native/projection_helpers.zig").metal_matrix), &.{ .{ .operation = "projection.dot", .source = "../../lib/tile/src/native_projection.zig", .scope = .phase, .precision = "F32 ordered products and accumulation", .schedule = "static 1x8 and 4x4/8/16 register tiles; original RHS layouts and row tails" }, .{ .operation = "statistics.tree", .source = "../../lib/tile/src/native_statistics.zig", .scope = .phase, .precision = "F32 independent accumulator planes", .schedule = "lane-strided shared tree; retain native plane loop" } }),
    r.metalFamily("projection.dot_small_m", @import("native/metal_projection_dot_small_m.zig")),
    r.cudaFamily("layout.im2col", @import("native/cuda_im2col.zig")),
    r.cudaSourceFamily("projection.f16_rowpair", @embedFile("native/cuda/row_pair.cu")),
    r.cudaSourceFamily("attention.cross_split_hd64", @embedFile("native/cuda/cross_attention_split.cu")),
    r.cudaSourceFamily("attention.flash_unmasked_hd64", @import("../attention_unmasked.zig").flash_rows_source),
    r.cudaSourceFamily("attention.flash_unmasked_hd64_w8", @embedFile("native/cuda/flash_attention_hd64_w8.cu")),
    r.cudaSourceFamily("attention.head_major", @embedFile("native/cuda/head_major_attention.cu")),
    r.cudaSourceFamily("attention.window_rows_warp", @embedFile("native/cuda/window_rows_warp.cu")),
    r.shared(r.shared(r.shared(r.cudaSourceFamily("attention.direct", program.render(@embedFile("native/cuda/attention_direct.cu"), cuda_phases.attention)), &.{ .{ .operation = "statistics.tree", .source = "../../lib/tile/src/native_statistics.zig", .scope = .phase, .source_index = 2, .export_name = "antfly_cross_attention_q1_f32", .precision = "F32 existing tree association and nonfinite policy", .schedule = "native scratch publication and exact halving stages" }, .{ .operation = "statistics.tree", .source = "../../lib/tile/src/native_statistics.zig", .scope = .phase, .source_index = 3, .export_name = "antfly_channel_scores_softmax_f32", .precision = "F32 existing tree association and nonfinite policy", .schedule = "native scratch publication and exact halving stages" } }), &.{ .{ .operation = "statistics.tree", .source = "../../lib/tile/src/native_statistics.zig", .scope = .phase, .source_index = 17, .export_name = "antfly_deberta_attention_f32", .precision = "F32 fmaxf/sum with original masked and empty-row policy", .schedule = "block-shared halving trees; preserve scratch-reuse barrier" }, .{ .operation = "projection.ordered_products", .source = "../../lib/tile/src/native_projection.zig", .scope = .phase, .source_index = 18, .export_name = "antfly_deberta_attention_fused_f32", .precision = "F32 separate per-product accumulation", .schedule = "warp-striped relative scores" }, .{ .operation = "projection.ordered_products", .source = "../../lib/tile/src/native_projection.zig", .scope = .phase, .source_index = 25, .export_name = "antfly_deberta_attention_stream_f32", .precision = "F32 separate per-product accumulation", .schedule = "two head coordinates per lane" }, .{ .operation = "projection.dot", .source = "../../lib/tile/src/native_projection.zig", .scope = .phase, .precision = "F32 ordered score dot", .schedule = "native scalar score traversal", .source_index = 1, .export_name = "antfly_cross_attention_f32" }, .{ .operation = "projection.dot", .source = "../../lib/tile/src/native_projection.zig", .scope = .phase, .precision = "F32 ordered score dot", .schedule = "native scalar score traversal", .source_index = 5, .export_name = "antfly_gqa_attention_f32" }, .{ .operation = "attention.visibility", .source = "../../lib/tile/src/native_attention.zig", .scope = .phase, .precision = "U32 positions/window", .schedule = "causal window", .source_index = 5, .export_name = "antfly_gqa_attention_f32" }, .{ .operation = "attention.visibility", .source = "../../lib/tile/src/native_attention.zig", .scope = .phase, .precision = "U32 positions/window", .schedule = "causal window", .source_index = 16, .export_name = "antfly_gqa_attention_decode_turboquant_f32" } }), &.{ .{ .operation = "attention.relative_stream", .source = "../../lib/tile/src/native_attention.zig", .scope = .body, .source_index = 19, .export_name = "antfly_deberta_attention_stream_f16", .precision = "native storage conversion and score association", .schedule = "eight warp-striped queries; serial keys; fixed shuffle and online recurrence" }, .{ .operation = "attention.relative_stream", .source = "../../lib/tile/src/native_attention.zig", .scope = .body, .source_index = 25, .export_name = "antfly_deberta_attention_stream_f32", .precision = "native storage conversion and score association", .schedule = "eight warp-striped queries; serial keys; fixed shuffle and online recurrence" } }),
    r.shared(r.cudaSourceFamily("convolution.direct", program.render(@embedFile("native/cuda/convolution.cu"), convolution_bindings.cuda)), &.{.{ .operation = "convolution.direct", .source = "../../lib/tile/src/native_convolution.zig", .scope = .body, .precision = "F32", .schedule = "NCHW grouped scalar; channel/height/width traversal" }}),
    r.shared(r.cudaSourceFamily("elementwise.direct", program.render(@embedFile("native/cuda/elementwise_direct.cu"), cuda_phases.elementwise)), &.{ .{ .operation = "statistics.broadcast", .source = "../../lib/tile/src/native_statistics.zig", .scope = .phase, .source_index = 16, .export_name = "antfly_selected_token_logprobs_f32", .precision = "F32 fmaxf/sum; preserve tree association", .schedule = "halving tree; lane-local maximum and barrier before scratch reuse" }, .{ .operation = "statistics.broadcast", .source = "../../lib/tile/src/native_statistics.zig", .scope = .phase, .source_index = 17, .export_name = "antfly_deberta_scores_softmax_f32", .precision = "F32 fmaxf/sum; original mask and zero-denominator rules", .schedule = "256 lanes; read barrier before scratch reuse" } }),
    r.shared(r.cudaSourceFamily("expert.projection.direct", program.render(@embedFile("native/cuda/expert_projection.cu"), cuda_phases.projection)), &.{pairedProjectionUse(0, "antfly_gemma4_a4b_q4_0_gate_up_rows_q8_1_f32")}),
    r.cudaSourceFamily("sampling.categorical", @embedFile("native/cuda/categorical_entropy.cu")),
    r.cudaSourceFamily("kv.storage.direct", @embedFile("native/cuda/kv_storage.cu")),
    r.cudaSourceFamily("normalization.direct", @embedFile("native/cuda/normalization_direct.cu")),
    r.cudaSourceFamily("projection.q4q8.rows", program.render(@import("antfly_tile").q4_q8_projection.rows_impl_source, cuda_phases.projection)),
    r.cudaSourceFamily("residual.stream_hyperconn", @import("antfly_tile").stream_hyperconn.cuda_source),
    r.shared(r.shared(r.cudaSourceFamily("projection.direct", program.render(@embedFile("native/cuda/projection_direct.cu"), cuda_phases.projection)), &.{ .{ .operation = "statistics.tree", .source = "../../lib/tile/src/native_statistics.zig", .scope = .phase, .source_index = 21, .export_name = "antfly_linear_q4_k_qkv_nobias_f32_tiled", .precision = "F32 existing tree association and nonfinite policy", .schedule = "native scratch publication and exact halving stages" }, .{ .operation = "statistics.tree", .source = "../../lib/tile/src/native_statistics.zig", .scope = .phase, .source_index = 22, .export_name = "antfly_linear_q4_k_q4_k_f32_qkv_nobias_tiled", .precision = "F32 existing tree association and nonfinite policy", .schedule = "native scratch publication and exact halving stages" } }), &.{ pairedProjectionUse(11, "antfly_linear_q4_0_pair_activation_f32_tile4_w4"), pairedProjectionUse(12, "antfly_linear_q4_0_pair_activation_q8_1_f32_tile8") }),
    // Preserve existing source keys after retiring the unused single-block
    // selector and the restricted-head selectors (now `cluster_screened_argmax`).
    r.cudaFamily("selection.direct.0", struct {
        pub const source_0 = cuda_selection_sources[0];
    }),
    r.cudaFamily("selection.direct.8", struct {
        pub const source_0 = cuda_selection_sources[1];
    }),
    r.cudaFamily("selection.direct.9", struct {
        pub const source_0 = cuda_selection_sources[2];
    }),
    r.shared(r.cudaSourceFamily("sequence.transforms.direct", program.render(@embedFile("native/cuda/sequence_transforms.cu"), layout_bindings.cuda_sequence)), &.{ .{ .operation = "layout.first_match", .source = "../../lib/tile/src/native_layout.zig", .scope = .phase, .precision = "F32 rows; I64 or F32 word ids", .schedule = "coordinate scan; CPU token-major counterpart", .source_index = 1, .export_name = "antfly_gliner_word_embeddings_f32" }, .{ .operation = "recurrence.gru", .source = "../../lib/tile/src/native_math.zig", .scope = .phase, .precision = "F32; native exp/tanh; optional residual", .schedule = "packed reset/update/candidate planes", .source_index = 2, .export_name = "antfly_gliner_gru_combine_f32" } }),
    r.shared(r.cudaSourceFamily("tensor.layout.direct", program.render(@embedFile("native/cuda/tensor_layout.cu"), .{ .window_pack = layout_bindings.cuda.window_pack, .window_unpack = layout_bindings.cuda.window_unpack, .transpose = layout_bindings.cuda.transpose, .take_rows = layout_bindings.cuda.take_rows, .slice_rows = layout_bindings.cuda.slice_rows, .repeat_rows = layout_bindings.cuda.repeat_rows, .concat_rows = layout_bindings.cuda.concat_rows, .channel_coordinates = (@import("antfly_tile").layout.DenseIndex4{ .axes = .{ "c", "x", "y", "b" }, .extents = .{ "channels", "width", "height" } }).native("unsigned int"), .interleaved_three_stores = (@import("antfly_tile").layout.InterleavedRows{ .parts = 3 }).nativeStores(&.{ "first", "second", "third" }, "input", "idx", "src", "dim") })), &.{ .{ .operation = "layout.rows", .source = "../../lib/tile/src/native_layout.zig", .scope = .phase, .precision = "F32 bit-preserving; U32 indices", .schedule = "existing coordinate schedule", .source_index = 8, .export_name = "antfly_take_rows_f32" }, .{ .operation = "layout.rows", .source = "../../lib/tile/src/native_layout.zig", .scope = .phase, .precision = "F32 bit-preserving; U32 indices", .schedule = "existing coordinate schedule", .source_index = 9, .export_name = "antfly_slice_last_dim_f32" }, .{ .operation = "layout.rows", .source = "../../lib/tile/src/native_layout.zig", .scope = .phase, .precision = "F32 bit-preserving; U32 indices", .schedule = "existing coordinate schedule", .source_index = 10, .export_name = "antfly_repeat_first_row_f32" }, .{ .operation = "layout.rows", .source = "../../lib/tile/src/native_layout.zig", .scope = .phase, .precision = "F32 bit-preserving; U32 indices", .schedule = "existing coordinate schedule", .source_index = 11, .export_name = "antfly_concat_lastdim_f32" }, .{ .operation = "layout.transpose", .source = "../../lib/tile/src/native_layout.zig", .scope = .phase, .precision = "F32 bit-preserving; U32 indices", .schedule = "existing coordinate schedule", .source_index = 29, .export_name = "antfly_primitive_transpose_2d_f32" }, .{ .operation = "layout.rows", .source = "../../lib/tile/src/native_layout.zig", .scope = .phase, .precision = "F32 bit-preserving; U32 indices", .schedule = "existing coordinate schedule", .source_index = 14, .export_name = "antfly_pack_windows_f32" }, .{ .operation = "layout.rows", .source = "../../lib/tile/src/native_layout.zig", .scope = .phase, .precision = "F32 bit-preserving; U32 indices", .schedule = "existing coordinate schedule", .source_index = 15, .export_name = "antfly_unpad_windows_f32" } }),
    r.shared(r.shared(r.cudaSourceFamily("training.direct", program.render(@embedFile("native/cuda/training.cu"), cuda_phases.training)), &.{ .{ .operation = "training.adamw", .source = "../../lib/tile/src/native_math.zig", .scope = .phase, .source_index = 1, .export_name = "antfly_training_adamw_f32", .precision = "F32 left-associated second moment and original decay", .schedule = "pointwise in-place publication" }, .{ .operation = "statistics.tree", .source = "../../lib/tile/src/native_statistics.zig", .scope = .phase, .source_index = 2, .export_name = "antfly_training_sum_squares_f32", .precision = "F32 existing tree association and nonfinite policy", .schedule = "native scratch publication and exact halving stages" }, .{ .operation = "statistics.tree", .source = "../../lib/tile/src/native_statistics.zig", .scope = .phase, .source_index = 7, .export_name = "antfly_deberta_attention_backward_scores_f32", .precision = "F32 existing tree association and nonfinite policy", .schedule = "native scratch publication and exact halving stages" } }), &.{.{ .operation = "statistics.tree", .source = "../../lib/tile/src/native_statistics.zig", .scope = .phase, .source_index = 7, .export_name = "antfly_deberta_attention_backward_scores_f32", .precision = "F32 fmaxf/sum with original mask and zero-denominator policy", .schedule = "block-shared halving trees; retain scratch-reuse barriers" }}),
    r.encodedMetalSourceFamily("recurrence.packed_hd128", @embedFile("native/metal/packed_recurrence_hd128.m")),
    r.shared(r.shared(r.encodedMetalSourceFamily("attention.direct", program.render(@embedFile("native/metal/attention_direct.m"), metal_phases.boundary)), &.{ .{ .operation = "statistics.tree", .source = "../../lib/tile/src/native_statistics.zig", .scope = .phase, .source_index = 8, .export_name = "antfly_sdpa_f32_segments", .precision = "F32 existing tree association and nonfinite policy", .schedule = "native scratch publication and exact halving stages" }, .{ .operation = "statistics.tree", .source = "../../lib/tile/src/native_statistics.zig", .scope = .phase, .source_index = 11, .export_name = "antfly_sdpa_grouped_softmax", .precision = "F32 existing tree association and nonfinite policy", .schedule = "native scratch publication and exact halving stages" }, .{ .operation = "statistics.tree", .source = "../../lib/tile/src/native_statistics.zig", .scope = .phase, .source_index = 19, .export_name = "antfly_deberta_relative_score_softmax_pv_f32", .precision = "F32 existing tree association and nonfinite policy", .schedule = "native scratch publication and exact halving stages" } }), &.{ .{ .operation = "projection.ordered_products", .source = "../../lib/tile/src/native_projection.zig", .scope = .phase, .source_index = 18, .export_name = "antfly_disentangled_relative_attention_f32", .precision = "F32 combined three-product expression before accumulator addition", .schedule = "ordered scalar relative scores; no reassociation with CUDA termwise schedule" }, .{ .operation = "projection.dot", .source = "../../lib/tile/src/native_projection.zig", .scope = .phase, .precision = "F32 ordered score dot", .schedule = "native scalar score traversal", .source_index = 7, .export_name = "antfly_sdpa_f32" }, .{ .operation = "statistics.maximum", .source = "../../lib/tile/src/native_statistics.zig", .scope = .phase, .precision = "F32 native max", .schedule = "shared halving tree", .source_index = 12, .export_name = "antfly_sdpa_f32_tg" }, .{ .operation = "attention.visibility", .source = "../../lib/tile/src/native_attention.zig", .scope = .phase, .precision = "U32 positions/window", .schedule = "causal window", .source_index = 20, .export_name = "antfly_attention_f32" } }),
    r.shared(r.encodedMetalSourceFamily("audio.direct", program.render(@embedFile("native/metal/audio.m"), @import("native/audio_bindings.zig").metal)), &.{ .{ .operation = "audio.frontend", .source = "../../lib/tile/src/native_audio.zig", .scope = .body, .source_index = 1, .export_name = "antfly_audio_frontend", .precision = "F32 native arithmetic; U32 indexing", .schedule = "per-element window/magnitude/log/permutation and serial strided channel normalization" }, .{ .operation = "convolution.stencil3_tiled", .source = "../../lib/tile/src/native_convolution.zig", .scope = .body, .source_index = 5, .export_name = "antfly_audio_conv_tiled", .precision = "F32 native contraction; optional bias before reduction; valid K-tail traversal", .schedule = "16x16 output and K16 staging; 16x16 threads", .threads = @import("antfly_tile").native_convolution.Stencil3x3Stride2Tile16.threads, .static_scratch_bytes = @import("antfly_tile").native_convolution.Stencil3x3Stride2Tile16.scratch_bytes }, .{ .operation = "convolution.stencil3_indexing", .source = "../../lib/tile/src/native_convolution.zig", .scope = .phase, .source_index = 6, .export_name = "antfly_audio_conv_matrix", .precision = "U32 coordinates with original signed cast and padding", .schedule = "MMA 16x16 output; K32 staging; existing 8x8 fragment ownership" }, .{ .operation = "audio.fft", .source = "../../lib/tile/src/native_audio.zig", .scope = .phase, .precision = "F32 ordinary products", .schedule = "512-point radix2, 256 threads", .source_index = 2, .export_name = "antfly_audio_fft512" }, .{ .operation = "audio.fft", .source = "../../lib/tile/src/native_audio.zig", .scope = .phase, .precision = "F32 separate ADD/SUB/MUL rounding", .schedule = "512-point radix2, 256 threads", .source_index = 4, .export_name = "antfly_audio_logmel" } }),
    // Preserve existing source keys after retiring the unused F32 conversion.
    r.metalFamily("convolution.direct.0", struct {
        pub const source_0 = metal_convolution_sources[0];
    }),
    r.shared(r.metalFamily("convolution.direct.2", struct {
        pub const source_0 = metal_convolution_sources[1];
    }), &.{.{ .operation = "convolution.direct", .source = "../../lib/tile/src/native_convolution.zig", .scope = .body, .precision = "F32", .schedule = "NCHW scalar; optional bias" }}),
    r.metalFamily("convolution.direct.3", struct {
        pub const source_0 = metal_convolution_sources[2];
    }),
    r.shared(r.metalFamily("convolution.direct.4", struct {
        pub const source_0 = metal_convolution_sources[3];
    }), &.{.{ .operation = "convolution.direct", .source = "../../lib/tile/src/native_convolution.zig", .scope = .body, .precision = "F32", .schedule = "NCHW scalar; optional bias" }}),
    r.metalFamily("convolution.direct.5", struct {
        pub const source_0 = metal_convolution_sources[4];
    }),
    r.shared(r.metalSourceFamily("elementwise.direct", program.render(@embedFile("native/metal/elementwise_direct.metal"), .{ .scalar_tree = row_statistics.metal_scalar.scalar_tree, .word_copy = layout_bindings.metal.word_copy })), &.{.{ .operation = "statistics.tree", .source = "../../lib/tile/src/native_statistics.zig", .scope = .phase, .source_index = 12, .export_name = "antfly_dot_general_2d_f32_reduce", .precision = "F32; retain native max/sum, masks and nonfinite behavior", .schedule = "qualified halving shared tree and scratch publication order" }}),
    r.encodedMetalSourceFamily("expert.projection.direct", @embedFile("native/metal/expert_projection.m")),
    r.metalSourceFamily("residual.sum_bf16", @import("antfly_tile").residual.metal_sum_source),
    r.metalSourceFamily("residual.mix_bf16", @import("antfly_tile").residual.metal_mix_source),
    r.metalSourceFamily("normalization.row_rms_bf16", @import("antfly_tile").row_rms_bf16.metal_source),
    r.metalSourceFamily("decoder.block_bf16", @import("antfly_tile").block_decoder_bf16.metal_source),
    r.metalSourceFamily("residual.gated_bf16", @import("antfly_tile").residual.metal_gated_source),
    r.metalSourceFamily("normalization.head_bf16", @import("antfly_tile").head_norm.metal_source),
    r.metalSourceFamily("vision.patch_transformer_bf16", @import("antfly_tile").patch_transformer_bf16.metal_source),
    r.metalSourceFamily("projection.q4_0_tiled_f16", @import("antfly_tile").q4_0_tiled_projection.metal_source),
    r.metalSourceFamily("projection.dense_bf16", @import("antfly_tile").dense_bf16_projection.metal_source),
    r.metalSourceFamily("convolution.causal_depthwise4_bf16", @import("antfly_tile").causal_conv.metal_source),
    r.metalSourceFamily("attention.paged_relative_bf16", @import("antfly_tile").decode_attention.online.metal_source),
    r.metalSourceFamily("sequence.training", @import("antfly_tile").sequence_training.metal_source),
    r.metalSourceFamily("expert.projection.block_scaled", @import("antfly_tile").block_scaled.metal_source),
    r.shared(r.metalSourceFamily("kv.storage.direct", program.render(@embedFile("native/metal/kv_storage.metal"), row_statistics.metal_storage)), &.{.{ .operation = "statistics.tree", .source = "../../lib/tile/src/native_statistics.zig", .scope = .phase, .source_index = 3, .export_name = "antfly_encode_int8_per_head", .precision = "F32; retain native max/sum, masks and nonfinite behavior", .schedule = "qualified halving shared tree and scratch publication order" }}),
    r.shared(r.metalSourceFamily("normalization.direct", program.render(@embedFile("native/metal/normalization_direct.metal"), row_statistics.metal_direct)), &.{ .{ .operation = "statistics.tree", .source = "../../lib/tile/src/native_statistics.zig", .scope = .phase, .source_index = 2, .export_name = "antfly_nomic_pool_normalize", .precision = "F32; retain native max/sum, masks and nonfinite behavior", .schedule = "qualified halving shared tree and scratch publication order" }, .{ .operation = "statistics.tree", .source = "../../lib/tile/src/native_statistics.zig", .scope = .phase, .source_index = 4, .export_name = "antfly_normalize_embedding", .precision = "F32; retain native max/sum, masks and nonfinite behavior", .schedule = "qualified halving shared tree and scratch publication order" } }),
    r.shared(r.metalSourceFamily("projection.direct", program.render(@embedFile("native/metal/projection_direct.metal"), row_statistics.metal_pair)), &.{.{ .operation = "statistics.tree", .source = "../../lib/tile/src/native_statistics.zig", .scope = .phase, .source_index = 13, .export_name = "antfly_apply_linear_pair_1x_reduce", .precision = "F32; retain native max/sum, masks and nonfinite behavior", .schedule = "qualified halving shared tree and scratch publication order" }}),
    r.metalSourceFamily("recurrence.direct", @import("antfly_tile").gated_delta_recurrence.metal_source),
    r.shared(r.metalSourceFamily("selection.direct", program.render(@embedFile("native/metal/selection.metal"), .{ .ranked_insert = @import("antfly_tile").native_sampling.rankedInsert("antfly_lm_head_candidate_better") })), &.{ .{ .operation = "sampling.ranked_topk", .source = "../../lib/tile/src/native_sampling.zig", .scope = .phase, .precision = "F32 value descending, lowest unsigned ID; NaNs rejected", .schedule = "thread-private top8; native per-block tree and final serial merge", .source_index = 0, .export_name = "antfly_lm_head_top8_suppress_partials" }, .{ .operation = "sampling.ranked_topk", .source = "../../lib/tile/src/native_sampling.zig", .scope = .phase, .precision = "F32 value descending, lowest unsigned ID; NaNs rejected", .schedule = "thread-private top8; native per-block tree and final serial merge", .source_index = 1, .export_name = "antfly_lm_head_top8_reduce" } }),
    r.shared(r.metalSourceFamily("sequence.transforms.direct", program.render(@embedFile("native/metal/sequence_transforms.metal"), layout_bindings.metal_sequence)), &.{ .{ .operation = "statistics.tree", .source = "../../lib/tile/src/native_statistics.zig", .scope = .phase, .source_index = 0, .export_name = "antfly_deberta_embeddings_f32", .precision = "F32 raw moments; preserve variance clamp and masked publication", .schedule = "two bounded 256-element planes" }, .{ .operation = "layout.first_match", .source = "../../lib/tile/src/native_layout.zig", .scope = .phase, .precision = "F32 rows; I64 or F32 word ids", .schedule = "coordinate scan; CPU token-major counterpart", .source_index = 2, .export_name = "antfly_gliner_word_embeddings_f32" }, .{ .operation = "recurrence.gru", .source = "../../lib/tile/src/native_math.zig", .scope = .phase, .precision = "F32; native exp/tanh; optional residual", .schedule = "packed reset/update/candidate planes", .source_index = 3, .export_name = "antfly_gliner_gru_combine_f32" } }),
    r.shared(r.shared(r.metalSourceFamily("tensor.layout.direct", program.render(@embedFile("native/metal/tensor_layout.metal"), layout_bindings.metal)), &.{ .{ .operation = "layout.rows", .source = "../../lib/tile/src/native_layout.zig", .scope = .phase, .precision = "F32 bit-preserving; U32 indices", .schedule = "existing coordinate schedule", .source_index = 7, .export_name = "antfly_slice_last_dim_f32_2d" }, .{ .operation = "layout.rows", .source = "../../lib/tile/src/native_layout.zig", .scope = .phase, .precision = "F32 bit-preserving; U32 indices", .schedule = "existing coordinate schedule", .source_index = 11, .export_name = "antfly_concat_lastdim_f32_2d" } }), &.{.{ .operation = "layout.transpose", .source = "../../lib/tile/src/native_layout.zig", .scope = .body, .precision = "F32", .schedule = "32x32 tile; 32x32 threads; batch grid", .source_index = 21, .export_name = "antfly_transpose_last2_tiled_f32", .threads = @import("antfly_tile").native_layout.metal_transpose.physicalThreads(false), .static_scratch_bytes = @import("antfly_tile").native_layout.Transpose.scratch_bytes }}),
    r.shared(r.encodedMetalSourceFamily("training.direct", program.render(@embedFile("native/metal/training.m"), metal_phases.boundary)), &.{ .{ .operation = "statistics.tree", .source = "../../lib/tile/src/native_statistics.zig", .scope = .phase, .source_index = 0, .export_name = "antfly_layer_norm_bwd_dx", .precision = "F32 existing tree association and nonfinite policy", .schedule = "native scratch publication and exact halving stages" }, .{ .operation = "statistics.tree", .source = "../../lib/tile/src/native_statistics.zig", .scope = .phase, .source_index = 4, .export_name = "antfly_masked_bce_with_logits_loss", .precision = "F32 existing tree association and nonfinite policy", .schedule = "native scratch publication and exact halving stages" }, .{ .operation = "statistics.tree", .source = "../../lib/tile/src/native_statistics.zig", .scope = .phase, .source_index = 5, .export_name = "antfly_masked_bce_with_logits_backward", .precision = "F32 existing tree association and nonfinite policy", .schedule = "native scratch publication and exact halving stages" } }),
    r.shared(r.encodedMetalSourceFamily("attention.direct.abi", program.render(@embedFile("native/metal/attention_direct_abi.m"), metal_phases.boundary)), &.{ .{ .operation = "statistics.tree", .source = "../../lib/tile/src/native_statistics.zig", .scope = .phase, .source_index = 15, .export_name = "antfly_disentangled_relative_attention_f32_tg", .precision = "F32 existing tree association and nonfinite policy", .schedule = "native scratch publication and exact halving stages" }, .{ .operation = "statistics.tree", .source = "../../lib/tile/src/native_statistics.zig", .scope = .phase, .source_index = 16, .export_name = "antfly_disentangled_relative_attention_f32_flash4", .precision = "F32 existing tree association and nonfinite policy", .schedule = "native scratch publication and exact halving stages" } }),
    r.encodedMetalSourceFamily("audio.abi", @embedFile("native/metal/audio_abi.m")),
    r.encodedMetalSourceFamily("elementwise.direct.abi", @embedFile("native/metal/elementwise_direct_abi.m")),
    r.encodedMetalSourceFamily("expert.projection.abi", @embedFile("native/metal/expert_projection_abi.m")),
    r.encodedMetalSourceFamily("projection.direct.abi", program.render(@embedFile("native/metal/projection_direct_abi.m"), metal_phases.boundary)),
    r.shared(r.encodedMetalSourceFamily("tensor.layout.abi", program.render(@embedFile("native/metal/tensor_layout_abi.m"), layout_bindings.metal_abi)), &.{ .{ .operation = "layout.windows", .source = "../../lib/tile/src/native_layout.zig", .scope = .phase, .precision = "F32 bit-preserving; U32 indices", .schedule = "token-major pack/unpack; padded zero fill", .source_index = 2, .export_name = "antfly_florence_window_pack_f32" }, .{ .operation = "layout.windows", .source = "../../lib/tile/src/native_layout.zig", .scope = .phase, .precision = "F32 bit-preserving; U32 indices", .schedule = "token-major pack/unpack; padded zero fill", .source_index = 3, .export_name = "antfly_florence_window_unpack_f32" } }),
    // Append a separate family to preserve historical rotary region keys.
    r.cudaSourceFamily("reduce.rotary.axis.bf16_values_f32", @import("native/cuda_reduce_rope.zig").bf16_source),
    // Appended source policies preserve every historical family/region key.
    // Preserve the live region keys after retiring the unused F32-storage .0.
    r.cudaFamily("attention.prefix.bf16.1", struct {
        pub const source_0 = attention_prefix_bf16_sources[0];
    }),
    r.cudaFamily("attention.prefix.bf16.2", struct {
        pub const source_0 = attention_prefix_bf16_sources[1] ++ attention_prefix_bf16_sources[2];
    }),
    r.cudaSourceFamily("reduce.rotary.pair_i32.bf16_source", @embedFile("native/cuda/rotary_pair_source.cu")),
    r.cudaSourceFamily("pool.spatial.gemm.f32_bf16", @embedFile("native/cuda/spatial_pool_gemm.cu")),
    r.nativeFamily(r.cuda_training, "", "training.arithmetic_f32", @import("native/cuda_training_rows.zig").arithmetic),
    r.nativeFamily(r.cuda_training, "", "normalization.rows_f32_vjp", @import("native/cuda_rms_norm.zig").scalar_training),
    r.nativeFamily(r.cuda_training, "", "projection.product_f32_vjp", @import("native/cuda_projection_epilogue.zig").activation_training),
    r.nativeFamily(r.cuda_training, "", "projection.low_rank_bf16", @import("native/cuda_projection_epilogue.zig").low_rank),
    r.nativeFamily(r.cuda_training, "", "reduce.rotary.grouped_f32", @import("native/cuda_reduce_rope.zig").rotary_training),
    r.nativeFamily(r.cuda_training, "", "attention.scaled_rows_f32_vjp", @import("native/cuda_training_rows.zig").softmax),
    r.nativeFamily(r.cuda_training, "", "normalization.depthwise4_l2_f32_vjp", @import("native/cuda_rms_norm.zig").depthwise_training),
    r.nativeFamily(r.cuda_training, "", "recurrence.delta_striped_f32", @import("native/cuda_gated_delta_step.zig").striped),
    r.nativeFamily(r.cuda_training, "", "training.exp_rows", @import("native/cuda_training_rows.zig").exponent),
    r.nativeFamily(r.cuda_training, "", "training.token_rows_f32", @import("native/cuda_training_rows.zig")),
    r.nativeFamily(r.cuda_training, "", "projection.gated_bf16", @import("native/cuda_projection_epilogue.zig").gated_training),
    r.nativeFamily(r.cuda_training, "", "attention.hsd_bf16", @import("native/attention_programs.zig").cuda_hsd_bf16),
    r.nativeFamily(r.cuda_training, "", "attention.hsd_bf16_vjp", @import("native/attention_programs.zig").cuda_hsd_bf16_vjp),
    r.nativeFamily(r.cuda_training, "", "normalization.affine_vec4", @import("native/cuda_rms_norm.zig").affine_training),
    r.nativeFamily(r.cuda_training, "", "normalization.vec4_warp_vjp", @import("native/cuda_rms_norm.zig").training),
    r.nativeFamily(r.cuda_training, "", "recurrence.delta_chunk", @import("native/cuda_gated_delta_step.zig").chunk),
    r.nativeFamily(r.cuda_training, "", "reduce.rotary.grouped_bf16", @import("native/cuda_reduce_rope.zig").grouped_training),
});

/// Metal runtime-region encoding: one string literal a line, blank lines skipped.
fn encodedRuntimeMetal(comptime text: []const u8) []const u8 {
    comptime {
        @setEvalBranchQuota(100_000_000);
        const encoding = @import("../source_boundary.zig");
        const policy = encoding.MetalLines{ .skip_empty = true, .terminated_only = false };
        const size = encoding.metalEncodedSize(text, r.metal_indent, policy);
        var buffer: [size]u8 = undefined;
        encoding.encodeMetal(&buffer, text, r.metal_indent, policy);
        const result = buffer;
        return &result;
    }
}
