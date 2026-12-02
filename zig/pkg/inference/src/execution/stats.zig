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

//! Execution diagnostics independent of partition implementation.
pub const PhysicalReplayDecision = enum {
    not_requested,
    unsupported_backend,
    unsupported_graph,
    incomplete_bindings,
    unprofitable,
    controlled_request,
    side_channels,
    literal_override,
    foreign_inputs,
    changed_weights,
    unsupported_owner,
    unsupported_representation,
    warming,
    capture_busy,
    capture_failed,
    captured,
    replayed,
    busy_frame,
};

/// First concrete node rejected by capture admission. A missing record means
/// that no node-specific rejection was observed for this invocation.
pub const PhysicalReplayBlocker = struct {
    node: u32,
    operation: ?@import("std").meta.Tag(@import("ml").graph.OpCode) = null,
    dtype: ?@import("ml").graph.DType = null,
    reason: Reason,

    pub const Reason = enum { literal_storage, typed_input, region, view, missing_kernel, foreign_partition, kernel_route, output };
};

/// Assigned region callbacks observed in one successfully published Frame.
/// A callback may encode a CUDA recording. Graph launches count separately.
pub const AssignedRegions = struct {
    selected: usize,
    accepted_callbacks: u64,
    covered_callback_nodes: u64,
};

pub const AssignedTransferDeclines = struct {
    not_assigned: u64 = 0,
    provider_mismatch: u64 = 0,
    representation: u64 = 0,
    destination_unavailable: u64 = 0,
    destination_held: u64 = 0,

    pub fn merge(self: *@This(), other: @This()) void {
        inline for (comptime @import("std").meta.fieldNames(@This())) |name|
            @field(self.*, name) +|= @field(other, name);
    }
};

/// Output views actually passed to Metal compatibility commands in completed
/// partitions. Only a return of the offered tensor transfers its ownership.
pub const MetalOutputHintCounts = struct {
    offered: u64 = 0,
    consumed: u64 = 0,
    declined: u64 = 0,

    pub fn record(self: *@This(), consumed: bool) void {
        self.offered += 1;
        if (consumed) self.consumed += 1 else self.declined += 1;
    }

    pub fn accumulate(self: @This(), destination: *?@This()) void {
        if (destination.*) |*total| {
            total.offered += self.offered;
            total.consumed += self.consumed;
            total.declined += self.declined;
        } else destination.* = self;
    }
};

pub const MetalCommandDestinations = struct {
    /// An enabled pool with zero offers is distinct from an unobserved pool.
    chunk_local: ?MetalOutputHintCounts = null,
    eager_arena: ?MetalOutputHintCounts = null,
    slot_bound_pool: ?MetalOutputHintCounts = null,
};

pub const ExecutionStats = struct {
    metal_command_destinations: MetalCommandDestinations = .{},
    assigned_regions: ?AssignedRegions = null,
    /// Last successfully finished Frame's cold admission coverage metadata.
    /// Compatibility reasons do not mean the numerical path fell back.
    prepared_payload_coverage: ?@import("owned_coverage.zig").Coverage = null,
    /// Actual owned spans for this prepared program, including published values.
    /// Lifetime peaks are not per-request peaks or total model/device residency.
    planned_storage: ?@import("storage_accounting.zig").Snapshot = null,
    physical_replay: PhysicalReplayDecision = .not_requested,
    physical_replay_blocker: ?PhysicalReplayBlocker = null,
    physical_graph_captures: u64 = 0,
    physical_capture_failures: u64 = 0,
    physical_replay_error: ?[]const u8 = null,
    physical_graph_replays: u64 = 0,
    /// True only after the runtime receives a completed Frame receipt.
    physical_frame_observed: bool = false,
    physical_input_copies: u64 = 0,
    physical_input_copy_bytes: u64 = 0,
    physical_transfer_dispatches: u64 = 0,
    physical_transfer_bytes: u64 = 0,
    physical_transfer_declines: AssignedTransferDeclines = .{},
    assigned_kernel_dispatches: u64 = 0,
    physical_storage_allocations: u64 = 0,
    physical_storage_bytes: u64 = 0,
    physical_storage_reuses: u64 = 0,
    physical_frame_busy_fallbacks: u64 = 0,
    actual_upload_calls: u64 = 0,
    actual_upload_bytes: u64 = 0,
    actual_download_calls: u64 = 0,
    actual_download_bytes: u64 = 0,
    actual_device_copy_calls: ?u64 = null,
    actual_device_copy_bytes: ?u64 = null,
    device_host_accesses: u64 = 0,
    device_host_access_bytes: u64 = 0,
    index_metadata_host_accesses: u64 = 0,
    index_metadata_host_access_bytes: u64 = 0,
    partitions_executed: u64 = 0,
    cross_device_transfers: u64 = 0,
    runtime_input_transfers: u64 = 0,
    device_resident_transfers: u64 = 0,
    backend_command_dispatches: u64 = 0,
    planned_operator_dispatches: u64 = 0,
    quant_kernel_planned_ops: u64 = 0,
    quant_kernel_handwritten_production: u64 = 0,
    quant_kernel_generated_production: u64 = 0,
    quant_kernel_unsupported_routes: u64 = 0,
    quant_kernel_generated_candidates: u64 = 0,
    quant_kernel_fallback_generated_artifact_missing: u64 = 0,
    quant_kernel_fallback_generated_runtime_not_wired: u64 = 0,
    quant_kernel_fallback_unsupported_format: u64 = 0,
    quant_kernel_fallback_unsupported_shape: u64 = 0,
    quant_kernel_fallback_unsupported_epilogue: u64 = 0,
    quant_kernel_fallback_unsupported_backend: u64 = 0,
    quant_kernel_fallback_tensor_core_repack_required: u64 = 0,
    quant_kernel_fallback_unsupported: u64 = 0,
    metadata_aliases: u64 = 0,
    descriptor_materializations: u64 = 0,
    constant_materializations: u64 = 0,
    graph_regions: u64 = 0,
    graph_region_ops: u64 = 0,
    graph_region_fallbacks: u64 = 0,
    metal_qkv_regions: u64 = 0,
    metal_attention_regions: u64 = 0,
    metal_ffn_regions: u64 = 0,
    metal_deberta_ffn_forward_regions: u64 = 0,
    metal_deberta_encoder_lora_layer_regions: u64 = 0,
    metal_deberta_encoder_lora_residual_layernorm_regions: u64 = 0,
    metal_deberta_encoder_lora_layer_scaffold_regions: u64 = 0,
    metal_deberta_encoder_lora_layer_fallbacks: u64 = 0,
    metal_lora_linear_regions: u64 = 0,
    metal_lora_qkv_regions: u64 = 0,
    metal_lora_backward_regions: u64 = 0,
    metal_low_rank_lora_backward_regions: u64 = 0,
    metal_rank_adapter_backward_regions: u64 = 0,
    metal_ffn_gelu_backward_regions: u64 = 0,
    metal_head_mlp_forward_regions: u64 = 0,
    metal_head_mlp_backward_regions: u64 = 0,
    metal_command_dot_general_dispatches: u64 = 0,
    metal_command_head_dot_dispatches: u64 = 0,
    metal_command_transpose_dispatches: u64 = 0,
    metal_command_gather_dispatches: u64 = 0,
    metal_command_reduce_dispatches: u64 = 0,
    metal_command_elementwise_dispatches: u64 = 0,
    metal_command_activation_dispatches: u64 = 0,
    metal_command_activation_backward_dispatches: u64 = 0,
    metal_command_other_dispatches: u64 = 0,
    metal_ple_regions: u64 = 0,
    metal_tail_regions: u64 = 0,
    fused_graph_pattern_dispatches: u64 = 0,
    fused_graph_nodes_elided: u64 = 0,
    graph_output_elision_overrides: u64 = 0,
    metal_attention_output_residual_fusions: u64 = 0,
    metal_attention_output_residual_partial_fallbacks: u64 = 0,
    metal_gated_ffn_residual_fusions: u64 = 0,
    metal_linear_pair_fusions: u64 = 0,
    interpreter_fallbacks: u64 = 0,
    device_resident_outputs: u64 = 0,
    host_materialized_outputs: u64 = 0,
    host_materialized_command_outputs: u64 = 0,
    host_materialized_interpreter_outputs: u64 = 0,
    host_materialized_pre_materialized_constant_outputs: u64 = 0,
    host_materialized_runtime_region_outputs: u64 = 0,
    host_materialized_parameter_outputs: u64 = 0,
    host_materialized_unattributed_outputs: u64 = 0,
    device_resident_parameter_outputs: u64 = 0,
    boundary_output_materializations: u64 = 0,
    /// Existing total: declared literal publication copies plus actual legacy
    /// owned output clones. Neither producer implies all vendor/internal copies.
    graph_output_owned_copies: u64 = 0,
    /// Actual Frame.publishLiteralOutput copies into declared independent banks.
    planned_literal_output_copies: u64 = 0,
    /// Actual Metal legacy cloneOutputTensorOwned graph-output copies only.
    opaque_graph_output_copies: u64 = 0,
    metal_frame_chunk_boundaries: u64 = 0,
    metal_frame_chunk_promoted_values: u64 = 0,
    metal_frame_chunk_swept_values: u64 = 0,
    metal_chunk_local_output_peak_bytes: u64 = 0,
    metal_chunk_local_output_live_bytes: u64 = 0,
    metal_chunk_local_output_allocations: u64 = 0,
    metal_chunk_local_output_reuse_hits: u64 = 0,
    metal_chunk_local_output_consumed_hints: u64 = 0,
    metal_chunk_local_output_unconsumed_hints: u64 = 0,
    metal_chunk_local_output_spill_bytes: u64 = 0,
    metal_chunk_local_output_alias_conflicts: u64 = 0,
    metal_chunk_local_output_resets: u64 = 0,
    metal_chunk_local_output_reset_freed_bytes: u64 = 0,
    metal_chunk_local_output_discard_freed_bytes: u64 = 0,
    metal_chunk_local_output_reset_live_carry_values: u64 = 0,
    metal_gather_input_promotions: u64 = 0,
    metal_gather_input_promotion_bytes: u64 = 0,
    metal_gather_input_promotion_ns: u64 = 0,
    metal_gather_output_promotions: u64 = 0,
    metal_gather_output_promotion_bytes: u64 = 0,
    metal_gather_output_promotion_ns: u64 = 0,
    metal_reduce_input_promotions: u64 = 0,
    metal_reduce_input_promotion_bytes: u64 = 0,
    metal_reduce_input_promotion_ns: u64 = 0,
    metal_resident_input_cache_hits: u64 = 0,
    metal_resident_input_cache_misses: u64 = 0,
    metal_resident_input_cache_unique_promotions: u64 = 0,
    metal_resident_input_cache_retained_live_bytes: u64 = 0,
    metal_resident_input_cache_retained_peak_bytes: u64 = 0,
    metal_resident_input_cache_reused_bytes: u64 = 0,
    metal_resident_input_cache_released_bytes: u64 = 0,
    metal_eager_arena_peak_bytes: u64 = 0,
    metal_eager_arena_live_bytes: u64 = 0,
    metal_eager_arena_reuse_hits: u64 = 0,
    metal_eager_arena_allocations: u64 = 0,
    metal_eager_arena_spill_bytes: u64 = 0,
    metal_eager_arena_hazard_declines: u64 = 0,
    metal_eager_arena_alias_conflicts: u64 = 0,
    metal_eager_arena_alias_reclaims: u64 = 0,
    metal_eager_arena_alias_reclaim_bytes: u64 = 0,
    graph_plan_slots_reserved: u64 = 0,
    graph_plan_bytes_reserved: u64 = 0,
    runtime_region_plan_compiles: u64 = 0,
    runtime_region_plan_regions: u64 = 0,
    runtime_region_plan_dispatches: u64 = 0,
    runtime_region_plan_active_regions: u64 = 0,
    runtime_region_plan_covered_nodes: u64 = 0,
    runtime_region_plan_elided_nodes: u64 = 0,
    runtime_region_pre_skipped_nodes: u64 = 0,
    runtime_region_pre_skipped_transposes: u64 = 0,
    runtime_region_pre_skip_declined_external_consumers: u64 = 0,
    runtime_region_plan_reuses: u64 = 0,
    runtime_prepare_slot_calls: u64 = 0,
    runtime_prepare_slot_cache_hits: u64 = 0,
    runtime_region_fallbacks: u64 = 0,
    /// True only after the actual instrumented Metal region/frame planner
    /// produces these existing counters; false does not imply observed zero.
    metal_region_policy_observed: bool = false,
    runtime_frame_candidates: u64 = 0,
    runtime_frame_eligible: u64 = 0,
    runtime_frame_metadata_ready: u64 = 0,
    runtime_frame_ineligible_no_regions: u64 = 0,
    runtime_frame_ineligible_missing_qkv: u64 = 0,
    runtime_frame_ineligible_missing_attention: u64 = 0,
    runtime_frame_ineligible_missing_ffn: u64 = 0,
    runtime_frame_ineligible_missing_ple: u64 = 0,
    runtime_frame_ineligible_single_row: u64 = 0,
    runtime_frame_ineligible_non_layer_order: u64 = 0,
    runtime_frame_ineligible_shape_mismatch: u64 = 0,
    runtime_frame_ineligible_missing_model_metadata: u64 = 0,
    gemma_qkv_hits: u64 = 0,
    gemma_qkv_fallbacks: u64 = 0,
    gemma_o_proj_hits: u64 = 0,
    gemma_o_proj_fallbacks: u64 = 0,
    gemma_mlp_proj_hits: u64 = 0,
    gemma_mlp_proj_fallbacks: u64 = 0,
    gemma_attention_matmul_hits: u64 = 0,
    gemma_attention_matmul_fallbacks: u64 = 0,
    gemma_rms_norm_hits: u64 = 0,
    gemma_rms_norm_fallbacks: u64 = 0,
    gemma_softmax_hits: u64 = 0,
    gemma_softmax_fallbacks: u64 = 0,
    gemma_residual_add_hits: u64 = 0,
    gemma_residual_add_fallbacks: u64 = 0,
    gemma_elementwise_mul_hits: u64 = 0,
    gemma_elementwise_mul_fallbacks: u64 = 0,
};
