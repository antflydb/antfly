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

//! Standard-library-only Tile descriptions and lowerings shared by inference and vector search.

pub const tile = @import("tile.zig");
pub const cpu = @import("cpu.zig");
pub const gpu = @import("gpu.zig");
pub const fexpr = @import("fexpr.zig");
pub const vmath = @import("vmath.zig");
pub const parallel = @import("parallel.zig");
pub const gemm = @import("gemm.zig");
pub const norm = @import("norm.zig");
pub const layout = @import("layout.zig");
pub const attention = @import("attention.zig");
pub const attention_gpu = @import("attention_gpu.zig");
pub const gpu_model = @import("gpu_model.zig");
pub const wgsl = @import("wgsl.zig");
pub const scoring = @import("scoring.zig");
pub const rows = @import("rows.zig");
pub const conformance = @import("conformance.zig");
pub const native_math = @import("native_math.zig");
pub const native_normalization = @import("native_normalization.zig");
pub const native_layout = @import("native_layout.zig");
pub const native_statistics = @import("native_statistics.zig");

pub const source_template = @import("source_template.zig");
pub const native_convolution = @import("native_convolution.zig");
pub const native_projection = @import("native_projection.zig");
pub const native_audio = @import("native_audio.zig");
pub const native_attention = @import("native_attention.zig");
pub const decode_attention = @import("decode_attention.zig");
pub const row_gemv = @import("row_gemv.zig");
pub const kquant_q8_1_gemv = @import("kquant_q8_1_gemv.zig");
pub const route_select = @import("route_select.zig");
pub const logit_softcap = @import("logit_softcap.zig");
pub const q8_1_quantize = @import("q8_1_quantize.zig");
pub const quant_matmul = @import("quant_matmul.zig");
pub const prefill_attention = @import("prefill_attention.zig");
pub const qkv_heads = @import("qkv_heads.zig");
pub const routed_gemv = @import("routed_gemv.zig");
pub const gated_delta_step = @import("gated_delta_step.zig");
pub const transducer_step = @import("transducer_step.zig");
pub const head_norm = @import("head_norm.zig");
pub const row_rms_bf16 = @import("row_rms_bf16.zig");
pub const block_decoder_bf16 = @import("block_decoder_bf16.zig");
pub const bf16_mirror_epilogues = @import("bf16_mirror_epilogues.zig");
pub const bf16_rows_projection = @import("bf16_rows_projection.zig");
pub const q4_0_tiled_projection = @import("q4_0_tiled_projection.zig");
pub const sdpa_f32_hd72 = @import("sdpa_f32_hd72.zig");
pub const sdpa_f32_tensor = @import("sdpa_f32_tensor.zig");
pub const disentangled_attention_rows = @import("disentangled_attention_rows.zig");
pub const grouped_flash_attention = @import("grouped_flash_attention.zig");
pub const compact_rows = @import("compact_rows.zig");
pub const patch_transformer_bf16 = @import("patch_transformer_bf16.zig");
pub const gated_delta_recurrence = @import("gated_delta_recurrence.zig");
pub const grouped_q4_0_projection = @import("grouped_q4_0_projection.zig");
pub const q4_0_ordered_pair = @import("q4_0_ordered_pair.zig");
pub const q4_0_q8_1_dot = @import("q4_0_q8_1_dot.zig");
pub const q4_0_projection_rows = @import("q4_0_projection_rows.zig");
pub const quant_format = @import("quant_format.zig");
pub const quant_recipe = @import("quant_recipe.zig");
pub const quant_metal_small_batch = @import("quant_metal_small_batch.zig");
pub const quant_cpu = @import("quant_cpu.zig");
pub const boundary_operators = @import("boundary_operators.zig");
pub const quant_wgsl = @import("quant_wgsl.zig");
pub const source_boundary = @import("source_boundary.zig");
pub const metal_param_abi = @import("metal_param_abi.zig");
pub const quant_dispatch = @import("quant_dispatch.zig");
pub const quant_kernel_op = @import("quant_kernel_op.zig");
pub const quant_kernel_schedule = @import("quant_kernel_schedule.zig");
pub const kernel_reduction = @import("kernel_reduction.zig");
pub const cuda_execution_contract = @import("cuda_execution_contract.zig");
pub const quant_cuda_renderer = @import("quant_cuda_renderer.zig");
pub const quant_metal_renderer = @import("quant_metal_renderer.zig");
pub const cuda_kernel_fold = @import("cuda_kernel_fold.zig");
pub const training_attention_replay = @import("training_attention_replay.zig");
pub const metal_attention_phases = @import("metal_attention_phases.zig");
/// GPU source owners rendered at run time: each has `path`, `indent`,
/// `family` and `render(allocator) ![]u8` (formerly quant-kernel-codegen).
pub const gpu_rendered_owners = boundary_operators.owners ++ .{metal_attention_phases.Owner} ++
    training_attention_replay.metal_owners ++ training_attention_replay.cuda_owners ++
    .{ @import("quant_cuda_renderer.zig").SharedHelpersOwner, @import("quant_cuda_renderer.zig").AttentionRegionOwner, @import("quant_metal_renderer.zig").CompatibilityAttentionOwner, @import("quant_metal_renderer.zig").RuntimeQuantRegionOwner };
pub const dense_bf16_projection = @import("dense_bf16_projection.zig");
pub const dense_q4_0_i8_projection = @import("dense_q4_0_i8_projection.zig");
pub const sequence_training = @import("sequence_training.zig");
pub const causal_conv = @import("causal_conv.zig");
pub const block_scaled = @import("block_scaled.zig");
pub const residual = @import("residual.zig");
pub const cross_entropy = @import("cross_entropy.zig");
pub const rms_q8_1 = @import("rms_q8_1.zig");
pub const stream_hyperconn = @import("stream_hyperconn.zig");
pub const q4_q8_projection = @import("q4_q8_projection.zig");
pub const q6_q8_head = @import("q6_q8_head.zig");
pub const native_sampling = @import("native_sampling.zig");
pub const cluster_screened_argmax = @import("cluster_screened_argmax.zig");
pub const attention_inputs_partial_mrope = @import("attention_inputs_partial_mrope.zig");
pub const encoder_block_bf16 = @import("encoder_block_bf16.zig");
pub const vision_projection_bf16 = @import("vision_projection_bf16.zig");
pub const paged_attention_bf16 = @import("paged_attention_bf16.zig");
pub const bf16_activation = @import("bf16_activation.zig");
pub const bf16_weight_rows_mma = @import("bf16_weight_rows_mma.zig");
pub const block_scaled_weight_decode = @import("block_scaled_weight_decode.zig");
pub const causal_relative_gqa_training = @import("causal_relative_gqa_training.zig");
pub const dense_bf16_matvec = @import("dense_bf16_matvec.zig");
pub const routed_block_scaled_matvec = @import("routed_block_scaled_matvec.zig");
pub const routed_block_scaled_projection = @import("routed_block_scaled_projection.zig");
pub const encoder_decoder_f16 = @import("encoder_decoder_f16.zig");
pub const merged_lora_q8 = @import("merged_lora_q8.zig");
pub const adamw_f32 = @import("adamw_f32.zig");
pub const q6_k_q8_1_pair_head = @import("q6_k_q8_1_pair_head.zig");
pub const segment_attention = @import("segment_attention.zig");
pub const grouped_delta_chunk = @import("grouped_delta_chunk.zig");
pub const silu_product_f16 = @import("silu_product_f16.zig");
pub const precision_boundary_f32 = @import("precision_boundary_f32.zig");
