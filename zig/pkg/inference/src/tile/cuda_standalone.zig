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

//! Offline CUDA programs: operation, storage and fixed schedule are authoritative.
//! Historical exported symbols remain ABI adapters. This catalog is consumed by
//! host launch owners and exported to the offline producers by tile codegen.
const std = @import("std");
pub const Profile = struct {
    family: []const u8,
    file: []const u8,
    entry: [:0]const u8,
    producer: []const u8,
    exports: []const []const u8 = &.{},
    nvcc_flags: []const []const u8 = &.{ "--fmad=false", "-std=c++17" },
    target: u16 = 121,
    threads: u32 = 0,
    shared: u32 = 0,
    hidden: u32 = 0,
    wide: u32 = 0,
    bf16: bool = false,

    fn withThreads(self: Profile, threads: u32) Profile {
        var spec = self;
        spec.threads = threads;
        return spec;
    }
};
pub const attention: Profile = .{ .family = "attention_inputs", .file = "attention_inputs_partial_mrope_f32.ptx", .entry = "antfly_qk_head_rms_partial_mrope_sigmoid_gate_f32_d256", .producer = "attention_inputs_partial_mrope_f32.cu", .target = 75 };
pub const encoder: Profile = .{ .family = "encoder_block", .file = "encoder_block_phases_bf16.ptx", .entry = "antfly_layer_norm_welford_vec4_bf16", .producer = "encoder_block_phases_bf16.cu", .exports = &.{ encoder_entries.norm, encoder_entries.add, encoder_entries.gelu, encoder_entries.qkv_rope }, .target = 80 };
pub const encoder_entries = .{ .norm = "antfly_layer_norm_welford_vec4_bf16", .add = "antfly_add_bf16", .gelu = "antfly_gelu_tanh_bf16", .qkv_rope = "antfly_bf16_qkv_rope_two_axis_bf16" };

fn projection(comptime is_gelu: bool, comptime hidden: u32, comptime bf16: bool) Profile {
    const wide = hidden * 4;
    return .{
        .family = if (is_gelu) "projection_gelu" else "projection_residual",
        .file = if (is_gelu) std.fmt.comptimePrint("projection_gelu_sm121_k{d}_n{d}_bias_{s}.ptx", .{ hidden, wide, if (bf16) "bf16" else "f32" }) else std.fmt.comptimePrint("projection_residual_sm121_k{d}_n{d}_io_{s}.ptx", .{ wide, hidden, if (bf16) "bf16" else "f32" }),
        .entry = if (is_gelu) "lighton_vision_up" else "lighton_vision_down",
        .producer = if (is_gelu) "projection_gelu_bf16.py" else "projection_residual_bf16.py",
        .threads = 128,
        .shared = if (is_gelu) 24576 else 49152,
        .hidden = hidden,
        .wide = wide,
        .bf16 = bf16,
    };
}
fn projections(comptime is_gelu: bool) [4]Profile {
    return .{ projection(is_gelu, 768, false), projection(is_gelu, 768, true), projection(is_gelu, 1024, false), projection(is_gelu, 1024, true) };
}
pub const gelu = projections(true);
pub const residual = projections(false);
pub const paged_causal_prefill: Profile = .{
    .family = "paged_causal_prefill_f16",
    .file = "paged_causal_prefill_f16_d256.ptx",
    .entry = "antfly_paged_causal_prefill_f16_d256",
    .producer = "paged_causal_prefill_f16.py",
    .threads = 128,
    .shared = 73728,
};
pub const top1 = [_]Profile{
    .{ .family = "projection_top1_partial", .file = "projection_top1_bf16_k1024_n248320_partial.ptx", .entry = "lighton_head_top1_partial", .producer = "projection_top1_bf16.py", .hidden = 1024, .wide = 248320, .threads = 256, .shared = 32768 },
    .{ .family = "projection_top1_finish", .file = "projection_top1_bf16_k1024_n248320_finish.ptx", .entry = "lighton_head_top1_finish", .producer = "projection_top1_bf16.py", .threads = 128, .shared = 16 },
    .{ .family = "projection_top1_partial", .file = "projection_top1_bf16_runtime_k_rows128.ptx", .entry = "projection_top1_bf16_partial_runtime_k", .producer = "projection_top1_bf16.py", .wide = 248320, .threads = 256, .shared = 32768 },
};

// Historical image filenames and entry symbols preserve the qualification ABI.
// New owners, producer paths and policy names describe reusable operations.
fn nativeProfile(comptime family: []const u8, comptime file: []const u8, comptime producer: []const u8, comptime target: u16, comptime entries: anytype, comptime flags: []const []const u8) Profile {
    const fields = @typeInfo(@TypeOf(entries)).@"struct".field_names;
    const symbols = comptime blk: {
        var result: [fields.len][]const u8 = undefined;
        for (fields, 0..) |field, index| result[index] = @field(entries, field);
        break :blk result;
    };
    return .{ .family = family, .file = file, .producer = producer, .entry = @field(entries, fields[0]), .exports = &symbols, .target = target, .nvcc_flags = flags };
}
pub const activation_bf16_entries = .{
    .silu_product_strided_f16 = "antfly_silu_product_strided_f16",
    .head_rms_silu_f16 = "antfly_head_rms_silu_f16_d128",
    .head_sigmoid_product_f16 = "antfly_head_sigmoid_product_f16_d256",
    .head_rms_partial_rope = "antfly_head_rms_partial_rope_d256",
    .softmax_strided_f16 = "antfly_softmax_strided_f16_4096",
    .softmax_strided_f16_8192 = "antfly_softmax_strided_f16_8192",
    .silu_product_f32 = "antfly_silu_product_f32_bf16",
    .packed_silu_product_f32 = "antfly_packed_silu_product_f32_bf16",
    .rms_f32 = "antfly_rms_tree_bf16",
    .rms_f32_to_f16 = "antfly_rms_tree_f16",
    .silu_product_bf16 = "antfly_silu_product_bf16",
    .residual_f32 = "antfly_bf16_residual_add_f32",
};
pub const activation_bf16 = nativeProfile("activation_bf16", "bf16_activation.ptx", "bf16_activation_programs.cu", 80, activation_bf16_entries, &.{});
pub const paged_attention_bf16_entries = .{
    .chunks_d128 = "antfly_paged_attention_chunks32_d256",
    .combine_partials = "antfly_paged_attention_combine_partials_d256",
    .write_suffix = "antfly_paged_kv_write_f32_f16",
    .chunks128_d128 = "antfly_paged_attention_chunks128_d256",
    .advance_graph = "antfly_decode_graph_advance_positions",
    .grouped_chunks32_d128 = "antfly_paged_gqa4_chunks32_d256",
    .grouped_chunks128_d128 = "antfly_paged_gqa4_chunks128_d256",
    .grouped_pair_chunks32_d256 = "antfly_paged_gqa_pair_chunks32_d256",
    .write_pair_suffix = "antfly_paged_kv_write_pair_f32_f16",
};
pub const paged_attention_bf16 = nativeProfile("paged_attention_bf16", "paged_attention_bf16.ptx", "paged_attention_bf16_programs.cu", 75, paged_attention_bf16_entries, &.{ "--fmad=false", "-std=c++17" });
pub const gated_delta_entries = .{
    .causal_conv = "antfly_gdn_causal_conv",
    .normalize_qk = "antfly_gdn_normalize",
    .recurrent = "antfly_gdn_recurrent",
    .gated_norm = "antfly_gdn_gated_norm",
    .batch_causal_conv = "antfly_gdn_batch_conv",
    .batch_recurrent = "antfly_gdn_batch_recurrent",
    .batch_conv_normalize = "antfly_gdn_batch_conv_normalize",
    .batch_recurrent_norm = "antfly_gdn_batch_recurrent_norm",
    .batch_conv_normalize_cached_gates = "antfly_gdn_batch_conv_normalize_cached_gates",
    .batch_recurrent_norm_cached_gates = "antfly_gdn_batch_recurrent_norm_cached_gates",
    .conv_cached_gates = "antfly_gdn_conv_cached_gates",
    .recurrent_cached_gates = "antfly_gdn_recurrent_cached_gates",
    .split_projections = "antfly_gdn_split_projections",
    .prefix_conv_normalize_cached_gates = "antfly_gdn_prefix_conv_normalize_cached_gates",
    .prefix_batch_conv_normalize = "antfly_gdn_prefix_batch_conv_normalize",
    .prefix_batch_recurrent = "antfly_gdn_prefix_batch_recurrent",
    .prefix_batch_recurrent_shared_qk = "antfly_gdn_prefix_batch_recurrent_shared_qk",
    .ragged_conv_normalize_cached_gates = "antfly_gdn_ragged_conv_normalize_cached_gates",
    .ragged_recurrent_shared_qk = "antfly_gdn_ragged_recurrent_shared_qk",
    .ragged_prefix_conv = "antfly_gdn_ragged_prefix_conv",
    .ragged_recurrent_prefix_only = "antfly_gdn_ragged_recurrent_prefix_only",
    .ragged_prefix_gated_norm = "antfly_gdn_ragged_prefix_gated_norm",
    .decode_fused_p2 = "antfly_gdn_decode_fused_p2",
    .decode_fused_p2_device_pages = "antfly_gdn_decode_p2_device_pages",
    .verify_proposal_p2 = "antfly_gdn_verify_proposal_p2",
    .commit_matching_p2 = "antfly_gdn_commit_matching_pair_f32",
};
pub const gated_delta = nativeProfile("gated_delta", "gated_delta_recurrent.ptx", "gated_delta_recurrent.cu", 75, gated_delta_entries, &.{ "--fmad=false", "-std=c++17" });
pub const vision_projection_bf16_entries = .{
    .layer_norm_bf16 = "antfly_layer_norm_tree256_f32_bf16",
    .bias_gelu_bf16 = "antfly_bias_gelu_tanh_f32_bf16",
    .bias_residual_f32 = "antfly_bias_residual_f32",
    .split_qkv_rope_2d_bf16 = "antfly_qkv_rope_two_axis_bf16",
    .learned_positions = "antfly_learned_positions_bilinear_merge_f32",
};
pub const vision_projection_bf16 = nativeProfile("vision_projection_bf16", "vision_projection_bf16.ptx", "vision_projection_programs.cu", 80, vision_projection_bf16_entries, &.{});
pub const encoder_decoder_f16_entries = .{
    .token_depthwise_residual = "antfly_depthwise_3x3_residual_f32",
    .layer_norm_f16 = "antfly_layer_norm_warp_finish_f16",
    .exact_gelu_f16 = "antfly_exact_gelu_finite_f32_f16",
    .cross_q1_h12_d64_f32 = "antfly_cross_attention_q1_h12_d64_f32",
    .window_norm_f16 = "antfly_window_layer_norm_warp_finish_f16",
    .split_qkv_f16 = "antfly_split_qkv_f32_f16",
    .append_self_kv_f32 = "antfly_append_gather_kv_rows_f32",
};
pub const encoder_decoder_f16 = nativeProfile("encoder_decoder_f16", "encoder_decoder_f16.ptx", "vision_f16_programs.cu", 80, encoder_decoder_f16_entries, &.{});

pub const stream_gates_entries = .{ .mean = "antfly_stream_gated_mean_f32", .add = "antfly_stream_gated_add_f32", .add_strided = "antfly_stream_gated_add_strided_f32" };
pub const stream_gates = nativeProfile("gated_residual_streams_f32", "gated_residual_streams_f32.ptx", "gated_residual_streams_f32.cu", 75, stream_gates_entries, &.{ "--fmad=false", "-std=c++17" }).withThreads(128);
pub const transducer_step_entries = .{
    .step = "antfly_lstm_step_masked_f32",
    .joint = "antfly_transducer_joint_input_f32",
    .advance = "antfly_transducer_greedy_advance_f32",
    .step_f16 = "antfly_lstm_step_masked_f16w",
    .joint_f16 = "antfly_transducer_joint_input_f16w",
    .advance_f16 = "antfly_transducer_greedy_advance_f16t",
    .head_f16 = "antfly_transducer_joint_head_f16w",
    .biased = "antfly_transducer_biased_advance_f32",
    .biased_f16 = "antfly_transducer_biased_advance_f16t",
    .checkpoint = "antfly_transducer_checkpoint_rows_f32",
};
pub const transducer_step = nativeProfile("transducer_step", "transducer_step.ptx", "transducer_step.cu", 75, transducer_step_entries, &.{ "--fmad=false", "-std=c++17" }).withThreads(256);
pub const pooled_selection_entries = .{
    .mean = "antfly_indexed_block_mean_f32",
    .score = "antfly_pooled_relu_dot_f32_warp32",
    .mask = "antfly_top_block_tail_mask_f16_block128",
    .histogram = "antfly_pool_score_histogram_radix256",
    .cutoff = "antfly_pool_score_cutoff_radix256",
    .scatter = "antfly_top_block_tail_scatter_f16_block128",
};
// NVCC 13.0.88 hashes the absolute source path into CUB's internal device
// symbols. Give its device compiler the same source identity in every checkout.
pub const pooled_selection = nativeProfile("pooled_key_selection", "pooled_key_selection.ptx", "pooled_key_selection.cu", 75, pooled_selection_entries, &.{ "--fmad=false", "-std=c++17", "-Xcicc", "--orig_src_path_name,pooled_key_selection.cu" }).withThreads(128);
// Legacy exported names adapt the existing shared RowReduce source ABI.
pub const row_selection_stats_f32_entries = .{ .partials = "antfly_tile_whisper_logits_partials", .combine = "antfly_tile_whisper_logits_partials_combine", .wide_partials = "antfly_argmax_rows_f32_partials" };
pub const row_selection_stats_f32 = nativeProfile("row_selection_stats_f32", "row_selection_stats_f32.ptx", "row_selection_f32.cu", 75, row_selection_stats_f32_entries, &.{ "--fmad=false", "-std=c++17" });
pub const routed_block_scaled_projection_entries = .{
    .nvfp4 = "antfly_routed_e2m1_e4m3_projection_bf16",
    .mxfp8 = "antfly_routed_e4m3_e8m0_projection_bf16",
    .q8_0 = "antfly_routed_q8_0_projection_bf16",
    .quantize_nvfp4 = "antfly_quantize_bf16_rows_e2m1_e4m3",
    .quantize_nvfp4_calibrated = "antfly_quantize_bf16_rows_e2m1_e4m3_calibrated",
    .quantize_mxfp8 = "antfly_quantize_bf16_rows_e4m3_e8m0",
    .route = "antfly_route_biased_sigmoid_topk_f32",
    .activate = "antfly_weighted_softcapped_swiglu_interleaved_bf16",
    .activate_separate = "antfly_routed_swiglu_separate_bf16",
    .combine = "antfly_reduce_routed_rows_bf16",
    .combine_weighted = "antfly_reduce_weighted_routed_rows_bf16",
    .training_pack = "antfly_pack_routed_input_and_adjoint_bf16",
    .training_gather_f32 = "antfly_routed_gather_scaled_f32_to_bf16",
    .training_silu_ordered = "antfly_silu_product_f32_to_bf16_ordered_vjp",
    .training_mix_f32 = "antfly_routed_combine_ordered_f32",
    .training_weights_f32 = "antfly_routed_weight_adjoint_ordered_f32",
    .training_combine = "antfly_combine_weighted_routed_outputs_bf16",
    .training_activation = "antfly_softcapped_swiglu_split_bf16",
    .training_activation_vjp = "antfly_softcapped_swiglu_split_input_vjp_bf16",
    .training_activation_fused_gate_vjp = "antfly_softcapped_swiglu_split_fused_gate_input_vjp_bf16",
    .training_weight_vjp = "antfly_routed_output_weight_input_vjp_bf16_f32",
    .training_router_vjp = "antfly_normalized_sigmoid_topk_input_vjp_f32",
    .training_combine_vjp = "antfly_accumulate_routed_input_adjoints_f32",
    .training_gather_routes = "antfly_training_gather_sigmoid_top8",
    .training_combine_four_partials = "antfly_training_combine_four_partials",
    .training_combine_vjp_bf16 = "antfly_accumulate_ordered_routed_input_adjoints_bf16_f32",
    .training_weight_vjp_vec4 = "antfly_routed_weight_adjoint_vec4_f32",
    .training_router_vjp_top8 = "antfly_gather_sigmoid_top8_adjoint_f32",
};
pub const routed_block_scaled_projection = nativeProfile("routed_block_scaled_projection", "routed_block_scaled_projection.ptx", "routed_block_scaled_projection.cu", 80, routed_block_scaled_projection_entries, &.{ "--fmad=false", "-std=c++17" });
pub const paged_relative_attention_entries = .{
    .chunks = "antfly_paged_relative_gqa_d128_bf16_chunks",
    .global_rows4_chunks = "antfly_paged_relative_gqa_d128_bf16_global_rows4_chunks",
    .page16_global_rows4_chunks = "antfly_paged_relative_gqa_d128_bf16_page16_global_rows4_chunks",
    .page16_sliding_rows4_chunks = "antfly_paged_relative_gqa_d128_bf16_page16_sliding_rows4_chunks",
    .page16_m128n64_chunks = "antfly_paged_relative_gqa_d128_bf16_page16_m128n64_chunks",
    .page16_m128n64_pipeline = "antfly_paged_relative_gqa_d128_bf16_page16_m128n64_pipeline",
    .page16_m128n64_fused_relative = "antfly_paged_relative_gqa_d128_bf16_page16_m128n64_fused_relative",
    .page16_m128n64_pipeline_fused_relative = "antfly_paged_relative_gqa_d128_bf16_page16_m128n64_pipeline_fused_relative",
    .page16_m192n64_pipeline_fused_relative = "antfly_paged_relative_gqa_d128_bf16_page16_m192n64_pipeline_fused_relative",
    .parallel_chunks = "antfly_paged_relative_gqa_d128_bf16_parallel_chunks",
    .page16_global_decode_chunks = "antfly_paged_relative_gqa3_d128_bf16_page16_global_decode_chunks",
    .page16_sliding_decode_chunks = "antfly_paged_relative_gqa3_d128_bf16_page16_sliding_decode_chunks",
    .combine = "antfly_paged_relative_gqa_d128_bf16_reduce_sink_gate",
    .append = "antfly_paged_kv_append_bf16",
    .append_rows = "antfly_paged_kv_append_rows_bf16",
};
pub const paged_relative_attention = nativeProfile("paged_relative_attention_bf16", "paged_relative_attention_bf16.ptx", "paged_relative_attention_bf16.cu", 80, paged_relative_attention_entries, &.{ "--fmad=false", "-std=c++17" });
pub const causal_depthwise4_bf16_entries = .{
    .run = "antfly_causal_depthwise4_bf16_staged_history",
    .head_norm_d128 = "antfly_causal_depthwise4_head_norm_d128_bf16",
    .head_norm_d128_warp2 = "antfly_causal_depthwise4_head_norm_d128_warp2_bf16",
    .input_vjp = "antfly_causal_depthwise4_input_vjp_bf16_f32",
    .dynamic_published_input_vjp = "antfly_causal_depthwise4_dynamic_published_input_vjp_bf16_f32",
    .dynamic_published_tap_vjp = "antfly_causal_depthwise4_dynamic_published_tap_vjp_bf16_f32",
    .static_published_input_vjp = "antfly_causal_depthwise4_static_published_input_vjp_bf16_f32",
    .dynamic_vjp = "antfly_causal_depthwise4_dynamic_vjp_bf16_f32",
    .run_training = "antfly_causal_depthwise4_bf16_staged_history_training",
    .head_norm_d128_training = "antfly_causal_depthwise4_head_norm_d128_bf16_training",
    .head_norm_d128_warp2_training = "antfly_causal_depthwise4_head_norm_d128_warp2_bf16_training",
};
pub const causal_depthwise4_bf16 = nativeProfile("causal_depthwise4_bf16", "causal_depthwise4_bf16.ptx", "causal_depthwise4_bf16.cu", 80, causal_depthwise4_bf16_entries, &.{ "--fmad=false", "-std=c++17" });
pub const head_norm_bf16_entries = .{
    .run = "antfly_head_scaled_norm_bf16",
    .pair = "antfly_head_scaled_norm_pair_bf16",
    .pair_at_position = "antfly_head_scaled_norm_pair_at_position_bf16",
    .pair_warp4 = "antfly_head_scaled_norm_pair_warp4_bf16",
    .input_vjp = "antfly_head_scaled_norm_input_vjp_bf16_f32",
    .input_vjp_training = "antfly_head_scaled_norm_input_vec4_vjp_bf16_f32",
    .run_training = "antfly_head_scaled_norm_bf16_training",
    .pair_training = "antfly_head_scaled_norm_pair_bf16_training",
    .pair_warp4_training = "antfly_head_scaled_norm_pair_warp4_bf16_training",
};
pub const head_norm_bf16 = nativeProfile("head_norm_bf16", "head_norm_bf16.ptx", "head_norm_bf16.cu", 80, head_norm_bf16_entries, &.{ "--fmad=false", "-std=c++17" });
pub const residual_block_mix_entries = .{
    .mix = "antfly_mix_normalized_residual_blocks_bf16_f32",
    .mix_norm = "antfly_mix_residual_blocks_rms_bf16",
    .mix_pair = "antfly_mix_two_blocks_normalize_pair_bf16",
    .mix_three_pairs = "antfly_mix_two_blocks_normalize_three_pairs_bf16",
    .blend = "antfly_controller_blend_rms_f32_bf16",
    .blend_w2304 = "antfly_controller_blend_rms_w2304_f32_bf16",
    .blend_three = "antfly_controller_blend_three_rms_f32_bf16",
    .norm = "antfly_rms_norm_to_bf16",
    .gather_norm = "antfly_gather_rows_rms_bf16",
    .sum = "antfly_residual_sum3_bf16",
    .softcap = "antfly_softcap_logits_f32",
    .mix_input_vjp = "antfly_mix_residual_blocks_input_vjp_bf16_f32",
    .training_mix_input_vjp = "antfly_staged_residual_input_vjp",
    .row_rms_scaled_vjp = "antfly_row_rms_scaled_input_vjp_vec4_f32",
    .scaled_softmax_vjp = "antfly_scaled_softmax_input_vjp_warp8_f32",
    .three_normalized_vjp = "antfly_residual_three_normalized_vjp",
    .joint_source_vjp = "antfly_residual_joint_source_vjp",
    .weighted_source_vjp = "antfly_residual_weighted_source_vjp_vec4_f32",
    .blend_input_vjp = "antfly_controller_blend_rms_input_vjp_f32",
    .blend_input_vjp_training = "antfly_controller_blend_row_rms_input_vjp_f32",
    .pair_input_vjp = "antfly_normalized_pair_accumulate_input_vjp_f32",
    .pair_input_vjp_training = "antfly_normalized_pair_row_rms_accumulate_input_vjp_f32",
    .training_normalized_sources = "antfly_residual_training_normalized_sources",
    .training_scaled_softmax = "antfly_residual_training_scaled_softmax",
    .training_mixed_rms = "antfly_residual_training_mixed_rms",
    .training_group_rms = "antfly_residual_training_group_rms",
    .training_select_three = "antfly_residual_training_select_three",
    .training_normalize_controller_pair = "antfly_residual_training_normalize_controller_pair",
    .training_controller_value = "antfly_residual_training_controller_value",
    .training_plain_rms = "antfly_residual_training_plain_rms",
};
pub const residual_block_mix = nativeProfile("residual_block_mix_bf16", "residual_block_mix_bf16.ptx", "residual_block_mix_bf16.cu", 80, residual_block_mix_entries, &.{ "--fmad=false", "-std=c++17" });
pub const patch_transformer_entries = .{
    .patches = "antfly_rgb_patches20_bf16",
    .positions = "antfly_patch_position_bf16",
    .rotary = "antfly_apply_patch_rotary_bf16",
    .attention = "antfly_bidirectional_attention_d64_bf16",
    .residual = "antfly_layer_scale_residual_bf16",
    .gelu = "antfly_exact_gelu_bf16",
    .merge = "antfly_merge_2x2_patch_rows_bf16",
    .norm = "antfly_patch_layer_norm_bf16",
};
pub const patch_transformer = nativeProfile("patch_transformer_bf16", "patch_transformer_bf16.ptx", "patch_transformer_bf16.cu", 80, patch_transformer_entries, &.{ "--fmad=false", "-std=c++17" });
pub const routed_block_scaled_matvec_entries = .{
    .training_group_stable = "antfly_group_routes_stable8",
    .training_nvfp4_mma = "antfly_grouped_e2m1_bf16_to_f32_m16n8k16",
    .training_nvfp4_ordered = "antfly_grouped_e2m1_bf16_to_f32_m16n8k16_ordered",
    .pack_uniform_e2m1 = "antfly_quantize_bf16_e2m1_e4m3_uniform",
    .routed_nvfp4_pair = "antfly_routed_e2m1_e4m3_pair_m16n8k64_bf16",
    .nvfp4 = "antfly_routed_e2m1_e4m3_m16n8k64_bf16",
    .mxfp8 = "antfly_routed_e4m3_e8m0_m16n8k32_bf16",
    .quantize_nvfp4 = "antfly_quantize_bf16_rows_e2m1_e4m3_native",
    .quantize_nvfp4_calibrated = "antfly_quantize_bf16_routed_e2m1_e4m3_calibrated",
    .quantize_nvfp4_routes = "antfly_quantize_bf16_tokens_e2m1_e4m3_routes",
    .quantize_nvfp4_w2304_compact8 = "antfly_quantize_bf16_w2304_e2m1_e4m3_compact8",
    .quantize_nvfp4_w1152_quad = "antfly_quantize_bf16_w1152_e2m1_e4m3_quad",
    .quantize_mxfp8_routes = "antfly_quantize_bf16_tokens_e4m3_e8m0_routes",
    .activate_nvfp4_1152 = "antfly_weighted_swiglu_1152_e2m1_e4m3",
    .activate_mxfp8_1152 = "antfly_weighted_swiglu_1152_e4m3_e8m0",
    .pack = "antfly_pack_m16n8_routed_weights",
    .nvfp4_bf16 = "antfly_routed_e2m1_e4m3_bf16_input_m16n8k16",
    .mxfp8_bf16 = "antfly_routed_e4m3_e8m0_bf16_input_m16n8k16",
    .nvfp4_bf16_swiglu = "antfly_routed_e2m1_e4m3_bf16_input_swiglu_m16n8k16",
    .mxfp8_bf16_swiglu = "antfly_routed_e4m3_e8m0_bf16_input_swiglu_m16n8k16",
    .nvfp4_bf16_stream = "antfly_routed_e2m1_e4m3_bf16_input_stream_m16n8k16",
    .mxfp8_bf16_stream = "antfly_routed_e4m3_e8m0_bf16_input_stream_m16n8k16",
    .nvfp4_bf16_stream_swiglu = "antfly_routed_e2m1_e4m3_bf16_input_stream_swiglu_m16n8k16",
    .mxfp8_bf16_stream_swiglu = "antfly_routed_e4m3_e8m0_bf16_input_stream_swiglu_m16n8k16",
    .group_rows = "antfly_group_routed_rows8",
    .group_rows_512 = "antfly_group_routed_rows8_512",
    .group_rows32_4096 = "antfly_group_routed_rows32_4096",
    .group_rows8_count = "antfly_group_routed_rows8_count",
    .group_rows8_scatter = "antfly_group_routed_rows8_scatter",
    .group_rows64_count = "antfly_group_routed_rows64_count",
    .group_rows64_scatter = "antfly_group_routed_rows64_scatter",
    .nvfp4_bf16_grouped = "antfly_routed_e2m1_e4m3_bf16_input_grouped_m16n8k16",
    .mxfp8_bf16_grouped = "antfly_routed_e4m3_e8m0_bf16_input_grouped_m16n8k16",
    .nvfp4_bf16_routes32 = "antfly_routed_e2m1_e4m3_bf16_input_routes32_m16n8k16",
    .mxfp8_bf16_routes32 = "antfly_routed_e4m3_e8m0_bf16_input_routes32_m16n8k16",
    .nvfp4_routes8 = "antfly_routed_e2m1_e4m3_routes8_m16n8k64_bf16",
    .mxfp8_routes8 = "antfly_routed_e4m3_e8m0_routes8_m16n8k32_bf16",
    .nvfp4_routes32 = "antfly_routed_e2m1_e4m3_routes32_m16n8k64_bf16",
    .mxfp8_routes32 = "antfly_routed_e4m3_e8m0_routes32_m16n8k32_bf16",
    .nvfp4_bf16_routes64 = "antfly_routed_e2m1_e4m3_bf16_input_routes64_m16n8k16",
    .mxfp8_bf16_routes64 = "antfly_routed_e4m3_e8m0_bf16_input_routes64_m16n8k16",
    .nvfp4_routes64 = "antfly_routed_e2m1_e4m3_routes64_m16n8k64_bf16",
    .mxfp8_routes64 = "antfly_routed_e4m3_e8m0_routes64_m16n8k32_bf16",
    .nvfp4_routes64_cols64_pipelined = "antfly_routed_e2m1_e4m3_routes64_cols64_pipelined_bf16",
    .nvfp4_routes64_cols64_band16 = "antfly_routed_e2m1_e4m3_routes64_cols64_band16_bf16",
    .mxfp8_routes64_cols48_compact8_swiglu = "antfly_routed_e4m3_e8m0_routes64_cols48_compact8_swiglu_bf16",
    .nvfp4_routes64_cols64_compact8_swiglu = "antfly_routed_e2m1_e4m3_routes64_cols64_compact8_swiglu_bf16",
    .nvfp4_routes64_cols128_band16 = "antfly_routed_e2m1_e4m3_routes64_cols128_band16_bf16",
    .nvfp4_routes64_cols128_compact8_swiglu = "antfly_routed_e2m1_e4m3_routes64_cols128_compact8_swiglu_bf16",
    .nvfp4_routes64_cols32 = "antfly_routed_e2m1_e4m3_routes64_cols32_k64_bf16",
    .mxfp8_routes64_cols32 = "antfly_routed_e4m3_e8m0_routes64_cols32_k32_bf16",
};
pub const routed_block_scaled_matvec = nativeProfile("routed_block_scaled_matvec", "routed_block_scaled_matvec.ptx", "routed_block_scaled_matvec.cu", 120, routed_block_scaled_matvec_entries, &.{ "-arch=compute_120f", "--fmad=false", "-std=c++17" });
pub const dense_bf16_matvec_entries = .{
    .f32_2304 = "antfly_dense_bf16_matvec_f32_2304",
    .f32_64 = "antfly_dense_bf16_matvec_f32_64",
    .three_f32_64 = "antfly_dense_bf16_matvec_three_f32_64",
    .bf16_2304 = "antfly_dense_bf16_matvec_bf16_2304",
    .bf16_3072 = "antfly_dense_bf16_matvec_bf16_3072",
    .count_spills = "antfly_count_bf16_exponent_spill_tiles",
    .pack = "antfly_pack_bf16_exponent_tiles",
    .packed_f32_2304 = "antfly_dense_packed_bf16_matvec_f32_2304",
    .packed_bf16_2304 = "antfly_dense_interleaved_bf16_matvec_bf16_2304",
    .packed_bf16_3072 = "antfly_dense_interleaved_bf16_matvec_bf16_3072",
    .packed_batch_bf16_3072 = "antfly_dense_interleaved_bf16_matvec_batch_bf16_3072",
    .segmented_bf16_2304 = "antfly_dense_interleaved_bf16_segmented_matvec_bf16_2304",
    .packed_stream_bf16_2304 = "antfly_dense_interleaved_stream_matvec_bf16_2304",
    .packed_stream_bf16_3072 = "antfly_dense_interleaved_stream_matvec_bf16_3072",
    .segmented_stream_bf16_2304 = "antfly_dense_interleaved_stream_segmented_matvec_bf16_2304",
    .pack_int8 = "antfly_pack_interleaved_int8_matvec_tiles",
    .packed_int8_bf16_2304 = "antfly_dense_interleaved_int8_matvec_bf16_2304",
    .packed_int8_bf16_3072 = "antfly_dense_interleaved_int8_matvec_bf16_3072",
    .segmented_int8_bf16_2304 = "antfly_dense_interleaved_int8_segmented_matvec_bf16_2304",
    .pack_q8_blocks = "antfly_pack_interleaved_q8_block_matvec_tiles",
    .q8_blocks_dp4a_rows_f32 = "antfly_interleaved_q8_blocks_dp4a_rows_f32",
    .restore_q8_blocks = "antfly_restore_q8_block_tiles_bf16",
    .packed_q8_bf16_2304 = "antfly_dense_interleaved_q8_block_matvec_bf16_2304",
    .packed_q8_bf16_3072 = "antfly_dense_interleaved_q8_block_matvec_bf16_3072",
    .segmented_q8_bf16_2304 = "antfly_dense_interleaved_q8_block_segmented_matvec_bf16_2304",
    .packed_q8_batch_bf16_3072 = "antfly_dense_interleaved_q8_block_matvec_batch_bf16_3072",
    .pack_shortlist = "antfly_pack_q4_projection_bounds_2304",
    .quantize_shortlist = "antfly_quantize_q8_projection_bounds_2304",
    .shortlist_bounds = "antfly_q4_q8_projection_upper_bounds_2304",
    .shortlist_seed = "antfly_bf16_projection_seed_score_2304",
    .shortlist_refine = "antfly_bf16_projection_refine_candidates_2304",
    .greedy_index = "antfly_projection_greedy_index",
    .unpack_bf16_exponent_tiles = "antfly_unpack_bf16_exponent_tiles",
    .packed_bf16_f32_rows_2048 = "antfly_dense_packed_bf16_f32_rows_2048",
    .count_adaptive_spills = "antfly_count_adaptive_bf16_spill_tiles",
    .pack_adaptive = "antfly_pack_adaptive_bf16_tiles",
    .indexed_bf16_matvec_f32 = "antfly_indexed_bf16_matvec_f32",
    .shared_expert_f32 = "antfly_dense_bf16_shared_expert_f32",
};
pub const dense_bf16_matvec = nativeProfile("dense_bf16_matvec", "dense_bf16_matvec.ptx", "dense_bf16_matvec.cu", 80, dense_bf16_matvec_entries, &.{ "--fmad=false", "-std=c++17" });
pub const block_decoder_bf16_entries = .{
    .mix_rms = "antfly_weighted_four_rows_rms_bf16",
    .add_rms = "antfly_residual_add_rms_bf16",
    .rope = "antfly_head_rms_neox_rope_d128_bf16",
    .swiglu = "antfly_swiglu_separate_bf16",
    .attention = "antfly_bshd_block_gqa_d128_bf16",
    .recurrent = "antfly_low_rank_recurrent_gate_bf16",
    .gather_row = "antfly_gather_indexed_row_bf16",
    .argmax_tiles = "antfly_softcapped_sum_argmax_bf16_tiles",
    .target_argmax_tiles = "antfly_softcapped_argmax_rows_f32_tiles",
    .argmax_merge = "antfly_argmax_merge_tiles_f32",
};
pub const bf16_rows_projection_entries = .{
    .f32_split32 = "antfly_bf16_rows_projection_f32_split32",
    .bf16_split32 = "antfly_bf16_rows_projection_bf16_split32",
    .f32_split32_rows16 = "antfly_bf16_rows_projection_f32_split32_rows16",
    .f32_split32_rows24 = "antfly_bf16_rows_projection_f32_split32_rows24",
    .bf16_split32_rows16 = "antfly_bf16_rows_projection_bf16_split32_rows16",
    .bf16_split32_rows24 = "antfly_bf16_rows_projection_bf16_split32_rows24",
    .q8_f32_split32 = "antfly_q8_rows_projection_f32_split32",
    .q8_f32_split32_rows16 = "antfly_q8_rows_projection_f32_split32_rows16",
    .q8_f32_split32_rows24 = "antfly_q8_rows_projection_f32_split32_rows24",
    .q8_bf16_split32 = "antfly_q8_rows_projection_bf16_split32",
    .q8_bf16_split32_rows16 = "antfly_q8_rows_projection_bf16_split32_rows16",
    .q8_bf16_split32_rows24 = "antfly_q8_rows_projection_bf16_split32_rows24",
    .q8_restore_bf16 = "antfly_q8_rows_restore_bf16",
};
pub const bf16_rows_projection = nativeProfile("bf16_rows_projection", "bf16_rows_projection.ptx", "bf16_rows_projection.cu", 80, bf16_rows_projection_entries, &.{ "--fmad=false", "-std=c++17" });
pub const block_decoder_bf16 = nativeProfile("block_decoder_bf16", "block_decoder_bf16.ptx", "block_decoder_bf16.cu", 80, block_decoder_bf16_entries, &.{ "--fmad=false", "-std=c++17" });

/// Two-row Q6_K x Q8_1 vocabulary head (`lib/tile` `q6_k_q8_1_pair_head`),
/// compiled with the default FMA contraction it was qualified with.
pub const q6_k_pair_head_entries = .{ .pair = "antfly_q6_k_q8_1_pair_rows_k2560" };
pub const q6_k_pair_head = nativeProfile("q6_k_q8_1_pair_head", "q6_k_q8_1_pair_head.ptx", "q6_k_q8_1_pair_head.cu", 75, q6_k_pair_head_entries, &.{});

/// Segment-bounded bidirectional attention: F32 and WMMA F16 kernels, dense
/// pack/softmax/unpack for vendor GEMMs (`lib/tile` `segment_attention`).
pub const segment_attention_entries = .{
    .attention_f32 = "antfly_segment_attention_f32",
    .attention_f16 = "antfly_segment_attention_f16",
    .pack_kv = "antfly_segment_pack_kv",
    .pack_q = "antfly_segment_pack_q",
    .softmax = "antfly_segment_softmax",
    .unpack_o = "antfly_segment_unpack_o",
};
pub const segment_attention = nativeProfile("segment_attention", "segment_attention.ptx", "segment_attention.cu", 80, segment_attention_entries, &.{"-std=c++17"});
/// Chunked grouped delta rule at key width 128 (`lib/tile` `grouped_delta_chunk`),
/// two or three value heads per key head.
pub const grouped_delta_chunk_entries = .{
    .prepare_g3 = "antfly_grouped_delta_prepare_f16_k128_chunk32_g3",
    .scan_g3 = "antfly_grouped_delta_scan_f16_k128_chunk32_g3",
    .fused_g3 = "antfly_grouped_delta_fused_f16_k128_chunk16_g3",
    .prepare_g2 = "antfly_grouped_delta_prepare_f16_k128_chunk32_g2",
    .scan_g2 = "antfly_grouped_delta_scan_f16_k128_chunk32_g2",
    .fused_g2 = "antfly_grouped_delta_fused_f16_k128_chunk16_g2",
};
pub const grouped_delta_chunk = nativeProfile("grouped_delta_chunk", "grouped_delta_chunk.ptx", "grouped_delta_chunk.cu", 80, grouped_delta_chunk_entries, &.{"-std=c++17"});
/// SiLU product of F32 gate and up planes published as F16 (`lib/tile` `silu_product_f16`).
pub const silu_product_f16_entries = .{ .product = "antfly_silu_product_f32_f16" };
pub const silu_product_f16 = nativeProfile("silu_product_f16", "silu_product_f16.ptx", "silu_product_f16.cu", 80, silu_product_f16_entries, &.{"-std=c++17"});

/// Element-wise precision boundaries (`lib/tile` `precision_boundary_f32`).
pub const precision_boundary_entries = .{
    .clamp = "antfly_clamp_f32",
    .widen = "antfly_widen_16bit_f32",
    .nonfinite_f16 = "antfly_mark_nonfinite_f16",
    .split = "antfly_split_bf16_terms_toward_zero",
    .split_rounded = "antfly_split_rounded_terms",
    .finish_projection = "antfly_finish_projection_repair_nonfinite",
};
pub const precision_boundary = nativeProfile("precision_boundary_f32", "precision_boundary_f32.ptx", "precision_boundary_f32.cu", 75, precision_boundary_entries, &.{ "--fmad=false", "-std=c++17" });

/// Grouped-query flash attention at head widths 256 and 512 (`lib/tile`
/// `grouped_flash_attention`); launch geometry stays in `unmasked_gqa_flash.zig`.
pub const unmasked_gqa_flash_entries = .{ .hd256 = "antfly_unmasked_gqa_flash_hd256_f16kv_f32", .hd512 = "antfly_unmasked_gqa_flash_hd512_f16kv_f32", .convert = "antfly_head_major_f32_to_token_f16" };
pub const unmasked_gqa_flash = nativeProfile("unmasked_gqa_flash", "unmasked_gqa_flash.ptx", "unmasked_gqa_flash.cu", 80, unmasked_gqa_flash_entries, &.{});

pub const merged_lora_q8_entries = .{ .merge = "antfly_merged_lora_bf16_q8_0", .merge_q4_k = "antfly_merged_lora_bf16_q4_k" };
pub const merged_lora_q8 = nativeProfile("merged_lora_q8", "merged_lora_q8.ptx", "merged_lora_q8.cu", 80, merged_lora_q8_entries, &.{ "--fmad=false", "-std=c++17" });

pub const adamw_f32_entries = .{
    .update = "antfly_adamw_f32_fused_moments",
    .guarded = "antfly_adamw_f32_guarded_scale",
    .chunks = "antfly_segment_norm_chunks_f32_512",
    .finish = "antfly_segment_norm_finish_f32_512",
    .clip = "antfly_global_norm_clipping_pairs_f64_ordered",
};
pub const adamw_f32 = nativeProfile("adamw_f32", "adamw_f32.ptx", "adamw_f32.cu", 80, adamw_f32_entries, &.{ "--fmad=false", "-std=c++17" });

pub const softcapped_cross_entropy_entries = .{
    .convert = "antfly_convert_bf16_f32",
    .to_bf16 = "antfly_convert_f32_bf16",
    .accumulate = "antfly_accumulate_f32",
    .zero = "antfly_zero_f32",
    .loss_vjp = "antfly_softcapped_sparse_cross_entropy_f32",
    .wide_log_softmax_vjp = "antfly_softcapped_log_softmax_nll_vjp_wide_f32",
    .round_bf16 = "antfly_round_f32_through_bf16",
    .masked_vjp = "antfly_masked_dense_cross_entropy_warp_f32",
    .plain_vjp = "antfly_sparse_cross_entropy_f32",
};
pub const softcapped_cross_entropy = nativeProfile("softcapped_cross_entropy_f32", "softcapped_cross_entropy_f32.ptx", "softcapped_cross_entropy_f32.cu", 80, softcapped_cross_entropy_entries, &.{ "--fmad=false", "-std=c++17" });

pub const block_scaled_weight_decode_entries = .{
    .nvfp4 = "antfly_decode_e2m1_e4m3_bf16",
    .mxfp8 = "antfly_decode_e4m3_e8m0_bf16",
    .nf4 = "antfly_decode_nf4_block64_f16",
    .encode_nf4 = "antfly_encode_bf16_nf4_block64",
};
pub const block_scaled_weight_decode = nativeProfile("block_scaled_weight_decode_bf16", "block_scaled_weight_decode_bf16.ptx", "block_scaled_weight_decode_bf16.cu", 80, block_scaled_weight_decode_entries, &.{ "--fmad=false", "-std=c++17" });

/// Contiguous [head, row, channel] operands. Each expanded head is
/// an independent sequence in the shared online BF16 attention program.
pub const Bf16HeadMajorAttention = struct {
    pub const Flash = struct {
        entry: [:0]const u8,
        width: u32,
        keys: u32,
        split: bool = false,

        pub fn scale(self: Flash) f32 {
            return @floatCast(1.0 / @sqrt(@as(f64, @floatFromInt(self.width))));
        }

        pub fn log2Scale(self: Flash) f32 {
            return @floatCast(@import("std").math.log2e / @sqrt(@as(f64, @floatFromInt(self.width))));
        }
    };
    pub const flash_rows = 64; // Four independent 16-row warps.
    pub const flash64 = Flash{ .entry = "antfly_sdpa_hsd_bf16_d64_m64n128", .width = 64, .keys = 128 };
    pub const flash72 = Flash{ .entry = "antfly_sdpa_hsd_bf16_d72_m64n64", .width = 72, .keys = 64 };
    pub const split72 = Flash{ .entry = "antfly_sdpa_hsd_bf16_d72_m64n128_split2", .width = 72, .keys = 128, .split = true };
    pub const flash_vjp = "antfly_sdpa_hsd_bf16_flash_score_vjp";
    // On SM121, 16 heads with three 64-query tiles and two 128-key
    // partitions use split-KV normalization in the reference Flash schedule.
    pub fn splitKeys(sm121: bool, heads: usize, rows: usize, width: usize) bool {
        return sm121 and width == split72.width and heads == 16 and rows > split72.keys and rows <= 3 * flash_rows;
    }
    pub const entry = "antfly_sdpa_hsd_bf16_d256_m16n128";
    pub const score_vjp = "antfly_sdpa_hsd_bf16_d256_score_vjp";
    pub const dim = 256;
    pub const query_tile = 16;
    pub const key_tile = 128;
    pub const threads = 128;
};

/// Four independent accumulators per lane, one warp per contiguous row.
pub const VectorRowNorm = struct {
    pub const rms = "antfly_rms_bf16_vec4_warp_vjp";
    pub const rms_packed = "antfly_rms_bf16_input_vec4_warp_vjp";
    pub const depthwise = "antfly_causal_depthwise4_l2_d128_bf16_vec4_warp_vjp";
    pub const threads = 32;
    pub const elements = 4;
    pub const head_dim = threads * elements;
};

/// A bounded FP32 triangular solve per head and chunk. The state is D x D
/// and each packed input is T x D. All chunks share the same workspace.
pub const DeltaChunk = struct {
    pub const rows = 64;
    pub const dim = 128;
    pub const prefix = "antfly_delta_f32_d128_t64_prefix";
    pub const pack = "antfly_delta_f32_d128_t64_pack_pair";
    pub const decay = "antfly_delta_f32_d128_t64_decay";
    pub const innovation = "antfly_delta_f32_d128_t64_innovation";
    pub const update = "antfly_delta_f32_d128_t64_update";
};

/// Zero initial state, independent value heads, D128. Each 16x16
/// fragment consists of 32 lanes of four consecutive BF16 pairs.
/// The bounded schedule retains a single tape per head and chunk.
pub const DeltaTensor = struct {
    pub const rows = DeltaChunk.rows;
    pub const dim = DeltaChunk.dim;
    pub const warp = 32;
    pub const fragment = 16;
    pub const key_tiles = dim / fragment;
    pub const row_tiles = rows / fragment;

    const prefix = "antfly_delta_bf16_d128_t64_m16_";
    pub const system = prefix ++ "triangular";
    pub const forward = prefix ++ "state";
    pub const reverse = prefix ++ "state_vjp";
    pub const pairs = prefix ++ "pairs_vjp";
    pub const finish = prefix ++ "qk_vjp";
    pub const gates = prefix ++ "gates_vjp";
    pub const norm = prefix ++ "silu_rms_vjp";
    pub const conv = prefix ++ "depthwise_input_vjp";
    pub const depthwise = prefix ++ "depthwise_l2_vjp";

    chunks: usize,
    tiles: usize,
    plane: usize,

    // B and R together occupy one plane, innovations one, state
    // boundaries two and the unnormalized recurrent output one.
    // Each tile ends up with one additional u32 policy word.
    const tape_planes = 5;
    // Peak backward scratch in BF16 planes, rounded up. The scan holds
    // tape (5), QKV (3), seed + dz (2), dv + dh + pairs + dQK (6),
    // up to three planes for an FP32 mixed input packed on entry and
    // one for FP32 gates, prefixes, partials and the policy array.
    // The z and upstream staging copies retire before this peak.
    const workspace_per_tile = 20 * rows * dim * @sizeOf(u16);

    pub fn workspaceBytes(p: DeltaTensor) usize {
        return p.tiles * workspace_per_tile;
    }

    pub fn tapeBytes(p: DeltaTensor) usize {
        return p.plane * tape_planes * @sizeOf(u16) + p.tiles * @sizeOf(u32);
    }

    pub fn select(enabled: bool, n: usize, heads: usize, budget: usize) ?DeltaTensor {
        if (!enabled or n < rows or heads == 0) return null;
        const chunks = (n - 1) / rows + 1;
        // Bound the complete chunk workspace, including forward replay,
        // QKV, seed, state adjoints, pair matrices, gradients and gates.
        const capacity = @min(budget, @as(usize, 256 << 20)) / workspace_per_tile;
        if (chunks > capacity / heads) return null;
        const tiles = chunks * heads;
        return .{ .chunks = chunks, .tiles = tiles, .plane = tiles * rows * dim };
    }
};

/// D128 reverse scan. Each warp replays one key channel and folds the
/// contributions of *all* its value heads before the 128-channel reduction.
/// Shorten the tile for larger groups to bound per-lane state in registers.
pub const DeltaAdjoint = struct {
    pub const dim = DeltaChunk.dim;
    pub const channels = 8;
    pub const threads = 32;
    pub const matrix_bytes = dim * dim * @sizeOf(f32);
    pub const Schedule = struct {
        group: usize,
        rows: usize,
        scan: [:0]const u8,
        replay: [:0]const u8,

        fn init(comptime group: usize, comptime rows: usize) Schedule {
            const prefix = std.fmt.comptimePrint("antfly_delta_f32_d{d}_t{d}", .{ dim, rows }) ++
                if (group == 1) "" else std.fmt.comptimePrint("_g{d}", .{group});
            return .{
                .group = group,
                .rows = rows,
                .scan = prefix ++ std.fmt.comptimePrint("_c{d}_boundaries_update4", .{channels}),
                .replay = prefix ++ "_update4_warp_replay",
            };
        }
    };
    pub const single = Schedule.init(1, 14);
    pub const pair = Schedule.init(2, 10);
    pub const triple = Schedule.init(3, 7);
    pub const max_group = triple.group;

    /// A stripe owns whole keys. Its boundary pairs precede the packed
    /// innovations, including those for a short last tile. The serial
    /// schedule stores the per-token state adjoints in the same lease.
    pub const Layout = struct {
        rows: usize,
        keys: usize,
        group: usize,
        stripe: usize,
        edges: usize,
        bytes: usize,

        pub fn updateOffset(l: Layout) usize {
            return l.stripe * l.group * l.edges * 2 * matrix_bytes;
        }
    };

    pub fn layout(sm121: bool, n: usize, keys: usize, values: usize, budget: usize) !Layout {
        if (n == 0 or keys == 0 or values == 0 or values % keys != 0) return error.InvalidShape;
        const group = values / keys;
        const schedule = switch (group) {
            1 => single,
            2 => pair,
            3 => triple,
            else => return error.InvalidShape,
        };
        // Both launch schedules address QKV as a signed, flat int index.
        if (values > std.math.maxInt(i32) / dim / 3 or n > std.math.maxInt(i32) / dim / (2 * keys + values)) return error.InvalidShape;
        const edges = if (sm121 and n >= DeltaChunk.rows) (n - 1) / schedule.rows else 0;
        const per_value = if (edges != 0)
            2 * edges * matrix_bytes + n * dim * @sizeOf(f32)
        else
            n * matrix_bytes;
        const per_key = try std.math.mul(usize, group, per_value);
        const stripe = @min(keys, @max(1, budget / per_key));
        return .{ .rows = n, .keys = keys, .group = group, .stripe = stripe, .edges = edges, .bytes = stripe * per_key };
    }
};

pub const GroupedRotary = struct {
    pub const axial_theta = 10000;
    pub const entry = "antfly_rotary_grouped_heads_bf16";
    pub const threads = 256;
};

/// Two adjacent BF16 lanes per thread between the gated MLP projections.
/// All arithmetic remains FP32 with the same explicit BF16 boundaries.
pub const GatedProduct = struct {
    pub const silu = "antfly_silu_product_bf16_pair_vjp";
    pub const add = "antfly_add_round_bf16_f32";
    pub const residual = "antfly_add_bf16_pair_residual";
};

pub const bidirectional_delta_training_entries = .{
    .norm_ordered_f32 = "antfly_row_norm_ordered_f32_vjp",
    .thd_softmax_f32_ordered_vjp = "antfly_thd_softmax_f32_ordered_vjp",
    .thd_score_f32 = "antfly_thd_score_f32",
    .thd_context_f32 = "antfly_thd_context_f32",
    .thd_grouped_adjoint_f32 = "antfly_thd_grouped_adjoint_f32",
    .scaled_gate_f32_vjp = "antfly_scaled_gate_f32_vjp",
    .broadcast_product_f32_vjp = "antfly_broadcast_product_f32_vjp",
    .reduce_blocks_f32 = "antfly_reduce_blocks_f32",
    .strided_rows_f32_vjp = "antfly_strided_rows_f32_vjp",
    .rotary_angles_thd_f32_vjp = "antfly_rotary_angles_thd_f32_vjp",
    .causal_depthwise_dilated_f32_vjp = "antfly_causal_depthwise_dilated_f32_vjp",
    .add_periodic_f32 = "antfly_add_periodic_f32",
    .route_topk_rows_f32_vjp = "antfly_route_topk_rows_f32_vjp",
    .silu_pair = GatedProduct.silu,
    .add_round = GatedProduct.add,
    .add_residual = GatedProduct.residual,
    .rms_packed = VectorRowNorm.rms_packed,
    .rotary_grouped_bf16 = GroupedRotary.entry,
    .sdpa_hsd_bf16 = Bf16HeadMajorAttention.entry,
    .sdpa_hsd_bf16_d64 = Bf16HeadMajorAttention.flash64.entry,
    .sdpa_hsd_bf16_d72 = Bf16HeadMajorAttention.flash72.entry,
    .sdpa_hsd_bf16_split72 = Bf16HeadMajorAttention.split72.entry,
    .sdpa_hsd_bf16_flash_vjp = Bf16HeadMajorAttention.flash_vjp,
    .sdpa_hsd_bf16_score_vjp = Bf16HeadMajorAttention.score_vjp,
    .affine_vec4 = "antfly_affine_layer_norm_bf16_vec4_block128",
    .rms_vec4 = VectorRowNorm.rms,
    .depthwise_l2_vec4 = VectorRowNorm.depthwise,
    .row_norm_f32_vjp = "row_norm_f32_vjp",
    .activation_product_f32_vjp = "activation_product_f32_vjp",
    .add_low_rank_bf16 = "add_low_rank_bf16",
    .rotary_grouped_heads_f32 = "rotary_grouped_heads_f32",
    .softmax_rows_scaled_f32_vjp = "softmax_rows_scaled_f32_vjp",
    .causal_depthwise4_l2_f32_vjp = "causal_depthwise4_l2_f32_vjp",
    .causal_depthwise4_f32_adjoint = "causal_depthwise4_f32_adjoint",
    .delta_gates_f32 = "delta_gates_f32",
    .delta128_innovation_f32 = "delta128_innovation_f32",
    .delta128_value_adjoint_f32 = "delta128_value_adjoint_f32",
    .delta128_key_adjoint_f32 = "delta128_key_adjoint_f32",
    .delta128_gate_adjoint_f32 = "delta128_gate_adjoint_f32",
    .delta_boundaries = DeltaAdjoint.single.scan,
    .delta_replay = DeltaAdjoint.single.replay,
    .delta_boundaries_pair = DeltaAdjoint.pair.scan,
    .delta_replay_pair = DeltaAdjoint.pair.replay,
    .delta_boundaries_triple = DeltaAdjoint.triple.scan,
    .delta_replay_triple = DeltaAdjoint.triple.replay,
    .delta_tensor_system = DeltaTensor.system,
    .delta_tensor_forward = DeltaTensor.forward,
    .delta_tensor_reverse = DeltaTensor.reverse,
    .delta_tensor_pairs = DeltaTensor.pairs,
    .delta_tensor_finish = DeltaTensor.finish,
    .delta_tensor_gates = DeltaTensor.gates,
    .delta_tensor_norm = DeltaTensor.norm,
    .delta_tensor_conv = DeltaTensor.conv,
    .delta_tensor_depthwise = DeltaTensor.depthwise,
    .chunk_prefix = DeltaChunk.prefix,
    .chunk_pack = DeltaChunk.pack,
    .chunk_decay = DeltaChunk.decay,
    .chunk_innovation = DeltaChunk.innovation,
    .chunk_update = DeltaChunk.update,
};
pub const bidirectional_delta_training = nativeProfile("bidirectional_delta_training", "bidirectional_delta_training.ptx", "bidirectional_delta_training.cu", 80, bidirectional_delta_training_entries, &.{ "--fmad=false", "-std=c++17" });

pub const causal_relative_gqa_training_entries = .{
    .adjoint_prepare = "antfly_gqa_adjoint_prepare",
    .adjoint_pack = "antfly_gqa_adjoint_pack",
    .adjoint_contract_k8 = "antfly_gqa_adjoint_contract_k8",
    .adjoint_weights = "antfly_gqa_adjoint_weights",
    .adjoint_publish = "antfly_gqa_adjoint_publish",
    .forward = "antfly_causal_relative_gqa_d128_bf16_training_forward",
    .forward_single_tile = "antfly_causal_relative_gqa_d128_bf16_training_single_tile",
    .query_vjp = "antfly_causal_relative_gqa_d128_bf16_training_query_vjp",
    .kv_vjp = "antfly_causal_relative_gqa_d128_bf16_training_kv_vjp",
    .forward_tiled_bf16 = "antfly_causal_relative_gqa_d128_bf16_training_tiled",
};
pub const causal_relative_gqa_training = nativeProfile("causal_relative_gqa_training", "causal_relative_gqa_training.ptx", "causal_relative_gqa_training.cu", 80, causal_relative_gqa_training_entries, &.{ "--fmad=false", "-std=c++17" });

const relative_score_source = @import("families/native/relative_score_softmax.zig");
pub const relative_score_softmax_entries = .{ .rows = relative_score_source.cuda_export, .merge = relative_score_source.cuda_merge_export };
pub const relative_score_softmax = nativeProfile("relative_score_softmax_f32", "relative_score_softmax_f32.ptx", "relative_score_softmax_f32.cu", 75, relative_score_softmax_entries, &.{ "--fmad=false", "-std=c++17" });

pub const quant_plane_f16_entries = .{ .q4_k = "antfly_q4_k_plane_f16", .q6_k = "antfly_q6_k_plane_f16" };
pub const quant_plane_f16 = nativeProfile("quant_plane_f16", "quant_plane_f16.ptx", "quant_plane_f16.cu", 80, quant_plane_f16_entries, &.{ "--fmad=false", "-std=c++17" });

pub const grouped_bf16_matmul_entries = .{ .bf16 = "antfly_bf16_grouped_mm", .bf16_staged = "antfly_bf16_grouped_mm_staged", .gated = "antfly_bf16_grouped_gated_mm", .weighted = "antfly_bf16_grouped_weighted_mm", .route_sum = "antfly_bf16_route_sum", .bf16_paired = "antfly_bf16_grouped_mm_paired" };
/// The final-logit softcap over logits rounded to BF16 values (`lib/tile`
/// `logit_softcap`): the BF16 runtimes' published logits, read in place.
/// (BF16-valued router logits are a selector of the shared `route_select`
/// family.)
pub const bf16_logit_heads_entries = .{ .softcap = "antfly_softcap_bf16_logits_f32" };
pub const bf16_logit_heads = nativeProfile("bf16_logit_heads", "bf16_logit_heads.ptx", "bf16_logit_heads.cu", 80, bf16_logit_heads_entries, &.{ "--fmad=false", "-std=c++17" });

pub const grouped_bf16_matmul = nativeProfile("grouped_bf16_matmul", "grouped_bf16_matmul.ptx", "grouped_bf16_matmul.cu", 80, grouped_bf16_matmul_entries, &.{ "--fmad=false", "-std=c++17" });

/// Entries of the `lib/tile` causal paged prefill (`prefill_attention.PagedCausal`).
pub const paged_causal_tiles_entries = .{ .d128 = "antfly_paged_causal_prefill_f16_d128_m128n64", .d256 = "antfly_paged_causal_prefill_f16_d256_m64n64" };
pub const paged_causal_tiles_f16 = nativeProfile("paged_causal_prefill_f16_m128n64", "paged_causal_prefill_f16_m128n64.ptx", "paged_causal_prefill_f16_m128n64.cu", 80, paged_causal_tiles_entries, &.{ "--fmad=false", "-std=c++17" });

/// Entries of the `lib/tile` dense BF16 K16 tiles (`dense_bf16_projection.cuda_k16_tiles`).
pub const dense_bf16_projection_k16_entries = .{ .m16n32 = "antfly_dense_q4_0_bf16_projection_k16_m16n32", .m48n32 = "antfly_dense_q4_0_bf16_projection_k16_m48n32" };
pub const dense_bf16_projection_k16 = nativeProfile("dense_bf16_projection_k16", "dense_bf16_projection_k16.ptx", "dense_bf16_projection_k16.cu", 80, dense_bf16_projection_k16_entries, &.{ "--fmad=false", "-std=c++17" });

/// Entries of the `lib/tile` dense Q4_0 int8-tile projection (`dense_q4_0_i8_projection`).
pub const dense_q4_0_i8_projection_entries = .{
    .quantize = "antfly_quantize_f32_i8_row_tiles",
    .m16n32 = "antfly_dense_q4_0_i8_projection_m16n32",
    .m32n32 = "antfly_dense_q4_0_i8_projection_m32n32",
    .m48n64 = "antfly_dense_q4_0_i8_projection_m48n64",
    .m64n48 = "antfly_dense_q4_0_i8_projection_m64n48",
    .m80n32 = "antfly_dense_q4_0_i8_projection_m80n32",
    .gated_pair_m16 = "antfly_gated_pair_q4_0_i8_row_tiles_m16",
    .gated_pair_m64 = "antfly_gated_pair_q4_0_i8_row_tiles_m64",
    .routed_records = "antfly_routed_q8_1_records",
    .routed_m32n128 = "antfly_routed_q4_0_q8_1_records_m32n128",
};
pub const dense_q4_0_i8_projection = nativeProfile("dense_q4_0_i8_projection", "dense_q4_0_i8_projection.ptx", "dense_q4_0_i8_projection.cu", 80, dense_q4_0_i8_projection_entries, &.{ "--fmad=false", "-std=c++17" });

// Preserve the existing standalone image name and three driver symbols for
// the Memorilla runner. The attention and adapter schedules are independent.
pub const memorilla_entries = .{
    .tiled = "memorilla_gqa_prefill_tiled_f32",
    .lora = "memorilla_lora_up_add_f32",
};
pub const memorilla = nativeProfile("memorilla", "memorilla_tiled_prefill.ptx", "memorilla_tiled_prefill.cu", 121, memorilla_entries, &.{"-std=c++17"});

pub const profiles = [_]Profile{ attention, encoder } ++ gelu ++ residual ++ top1 ++ [_]Profile{ paged_causal_prefill, activation_bf16, paged_attention_bf16, gated_delta, vision_projection_bf16, encoder_decoder_f16, row_selection_stats_f32, stream_gates, pooled_selection, routed_block_scaled_projection, paged_relative_attention, causal_depthwise4_bf16, head_norm_bf16, residual_block_mix, patch_transformer, routed_block_scaled_matvec, dense_bf16_matvec, block_decoder_bf16, bf16_rows_projection, merged_lora_q8, adamw_f32, softcapped_cross_entropy, block_scaled_weight_decode, causal_relative_gqa_training, bidirectional_delta_training, relative_score_softmax, quant_plane_f16, grouped_bf16_matmul, bf16_logit_heads, paged_causal_tiles_f16, dense_bf16_projection_k16, dense_q4_0_i8_projection, memorilla, transducer_step, q6_k_pair_head, segment_attention, grouped_delta_chunk, silu_product_f16, unmasked_gqa_flash, precision_boundary };

/// Standalone images, families and exports are named for their operation,
/// never a model or a device. The legacy exports that remain are listed here
/// with their owner; the list only shrinks.
const legacy_exports = [_][]const u8{
    // Shared with the Metal Whisper logits hook (`whisper_logits.zig`).
    "antfly_tile_whisper_logits_partials",
    "antfly_tile_whisper_logits_partials_combine",
};

/// The Triton SM121 vision projection images (`gelu`, `residual`, `top1`)
/// keep their device-named files and `lighton_*` entries until the lib/tile
/// `bf16_weight_rows_mma` replacement matches them in every row band
/// (branch `plan-2106-standalonemove`); then they go, with this list.
const legacy_producers = [_][]const u8{ "projection_gelu_bf16.py", "projection_residual_bf16.py", "projection_top1_bf16.py" };

fn legacyProducer(producer: []const u8) bool {
    for (legacy_producers) |name| if (std.mem.eql(u8, name, producer)) return true;
    return false;
}

fn deviceToken(token: []const u8) bool {
    return token.len > 2 and std.ascii.eqlIgnoreCase(token[0..2], "sm") and std.ascii.isDigit(token[2]);
}

fn operationName(name: []const u8) bool {
    if (!@import("region.zig").operationFamilyName(name)) return false;
    var tokens = std.mem.tokenizeAny(u8, name, "._-/");
    while (tokens.next()) |token| if (deviceToken(token)) return false;
    return true;
}

test "standalone CUDA images and exports carry no model or device names" {
    for (profiles) |spec| {
        if (legacyProducer(spec.producer)) continue;
        try std.testing.expect(operationName(spec.family));
        try std.testing.expect(operationName(spec.file));
        try std.testing.expect(operationName(spec.producer));
        const exports = if (spec.exports.len == 0) &[_][]const u8{spec.entry} else spec.exports;
        for (exports) |name| {
            if (operationName(name)) continue;
            var legacy = false;
            for (legacy_exports) |allowed| legacy = legacy or std.mem.eql(u8, allowed, name);
            if (!legacy) std.debug.print("model- or device-named standalone export: {s}\n", .{name});
            try std.testing.expect(legacy);
        }
    }
}
