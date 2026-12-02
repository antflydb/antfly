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

const std = @import("std");
const platform = @import("antfly_platform");
const runtime = @import("../runtime/root.zig");
const decoder_routes = @import("../execution/decoder_routes.zig");
const gpt_model_mod = @import("../models/gpt.zig");
const qwen3vl_projector = @import("../architectures/qwen3vl_projector.zig");

/// Both allowances are owned by one admitted PAGE, including while it waits
/// for a vision batch. The full vision amount is available after resize and
/// before the first device block. Only the preprocessing portion is reusable
/// once that block starts allocating its own outputs.
pub const PatchProjectionAllowance = struct {
    working_bytes: usize,
    retained_bytes: usize,

    pub fn forPage(vision: runtime.tier.memory.AdmissionAmounts, frame: qwen3vl_projector.FrameWorkspace) PatchProjectionAllowance {
        return .{ .working_bytes = vision.host_scratch_bytes, .retained_bytes = frame.host_preprocessing_bytes };
    }

    pub fn workingLimit(self: PatchProjectionAllowance, rows: usize, width: usize) ?usize {
        if (rows == 0 or width == 0 or self.retained_bytes > self.working_bytes) return null;
        const values = std.math.mul(usize, rows, width) catch return null;
        const retained = std.math.mul(usize, values, @sizeOf(f32)) catch return null;
        if (retained > self.retained_bytes) return null;
        return self.working_bytes;
    }
};

test "Metal PAGE temporal projection retains only its own reusable preprocessing bytes" {
    const funding = PatchProjectionAllowance.forPage(.{ .host_scratch_bytes = 32_768, .backend_scratch_bytes = 65_536 }, .{ .host_preprocessing_bytes = 16_384 });
    try std.testing.expectEqual(@as(?usize, 32_768), funding.workingLimit(4, 1024));
    try std.testing.expect(funding.workingLimit(5, 1024) == null);
    try std.testing.expect(funding.workingLimit(std.math.maxInt(usize), 2) == null);
    try std.testing.expect(PatchProjectionAllowance.forPage(.{}, .{ .host_preprocessing_bytes = 64 }).workingLimit(1, 1) == null);
    try std.testing.expect(PatchProjectionAllowance.forPage(.{ .host_scratch_bytes = 64 }, .{}).workingLimit(1, 1) == null);
}

test "Metal reader packed host floor reuses only the retired input preprocessing allowance" {
    const Hooks = struct {
        fn cudaLightOnBatchProfileEnabled() bool {
            return false;
        }
    };
    const Memory = CohortMemory(Hooks);
    const cfg = try gpt_model_mod.parseConfig(std.testing.allocator, @embedFile("../models/testdata/lightonocr3/config-4b.json"));
    const decoder = runtime.tier.memory.AdmissionAmounts{ .backend_scratch_bytes = try runtime.tier.memory.gptRecurrentBackendStateBytes(.metal, cfg) };
    const packet = try @import("../execution/packed_host_loan.zig").PagePlan.init(4029, cfg.vocab_size);
    for ([_]usize{ 0, packet.bytes / 2, packet.bytes, packet.bytes + 4096 }) |reusable| {
        const vision = runtime.tier.memory.AdmissionAmounts{ .host_scratch_bytes = reusable + 993_280 };
        const frame = qwen3vl_projector.FrameWorkspace{ .host_preprocessing_bytes = reusable };
        var ordinary: Memory = .{};
        var packet_memory: Memory = .{ .packed_mixed = true };
        try ordinary.addVisionFrames(cfg, 4029, 2048, decoder, vision, frame, 1);
        try packet_memory.addVisionFrames(cfg, 4029, 2048, decoder, vision, frame, 1);
        try std.testing.expectEqual(ordinary.amounts.host_scratch_bytes + (packet.bytes -| reusable), packet_memory.amounts.host_scratch_bytes);
        try std.testing.expectEqual(packet.bytes, packet_memory.packed_host_plan.?.bytes);
        // Adding a second PAGE retains both independent working sets.
        const one = packet_memory.amounts.host_scratch_bytes;
        try packet_memory.addVisionFrames(cfg, 4029, 2048, decoder, vision, frame, 1);
        try std.testing.expectEqual(2 * one, packet_memory.amounts.host_scratch_bytes);
    }
}

/// Cohort peak and per-page accounting share the same immutable geometry.
pub fn CohortMemory(comptime Hooks: type) type {
    return struct {
        backend: runtime.kv.pool.BackendKind = .metal,
        amounts: runtime.tier.memory.AdmissionAmounts = .{},
        vision_backend_peak: usize = 0,
        vision_host_peak: usize = 0,
        share_decoder_scratch: bool = false,
        decoder_rows: usize = 1,
        max_prefill_batch_items: usize = 1,
        packed_mixed: bool = false,
        prefill_query_chunk_rows: usize = 0,
        decoder_backend_peak: usize = 0,
        packed_host_plan: ?@import("../execution/packed_host_loan.zig").PagePlan = null,
        decoder_workspace: @import("reader_workspace.zig").Decoder = .{},

        pub fn product(values: []const usize) !usize {
            var bytes: usize = 1;
            for (values) |value| bytes = std.math.mul(usize, bytes, value) catch return error.ResourceLimitExceeded;
            return bytes;
        }
        pub fn add(self: *@This(), cfg: gpt_model_mod.Config, prompt_tokens: usize, output_tokens: usize, decoder: runtime.tier.memory.AdmissionAmounts, vision: runtime.tier.memory.AdmissionAmounts) !void {
            return self.addVisionFrames(cfg, prompt_tokens, output_tokens, decoder, vision, .{}, 1);
        }
        pub fn addVisionFrames(self: *@This(), cfg: gpt_model_mod.Config, prompt_tokens: usize, output_tokens: usize, decoder: runtime.tier.memory.AdmissionAmounts, vision: runtime.tier.memory.AdmissionAmounts, frame: qwen3vl_projector.FrameWorkspace, retained_blocks: usize) !void {
            if (retained_blocks == 0 or retained_blocks > 4) return error.ResourceLimitExceeded;
            var grouped = vision;
            grouped.backend_scratch_bytes = try frame.backendPeak(vision.backend_scratch_bytes, retained_blocks);
            const repeated_host = try frame.hostBlockBytes(vision.host_scratch_bytes);
            var next = self.*;
            next.addPage(cfg, prompt_tokens, output_tokens, decoder, grouped, repeated_host) catch |err| return switch (err) {
                error.Overflow => error.ResourceLimitExceeded,
                else => err,
            };
            if (self.backend == .metal and self.packed_mixed and cfg.hasQwen35VisionArchitectureContract()) {
                const rows = if (self.prefill_query_chunk_rows == 0) prompt_tokens else @min(prompt_tokens, self.prefill_query_chunk_rows);
                const plan = @import("../execution/packed_host_loan.zig").PagePlan.init(rows, cfg.vocab_size) catch |err| return switch (err) {
                    error.Overflow => error.ResourceLimitExceeded,
                    else => err,
                };
                // The input codec, resampler and packed pixels have retired
                // before this PAGE can dispatch a decoder packet. Projected
                // outputs, positions, and other pages keep their own funding.
                next.amounts.host_scratch_bytes = std.math.add(usize, next.amounts.host_scratch_bytes, plan.bytes -| frame.host_preprocessing_bytes) catch return error.ResourceLimitExceeded;
                next.packed_host_plan = plan;
            }
            self.* = next;
        }
        fn addPage(self: *@This(), cfg: gpt_model_mod.Config, prompt_tokens: usize, output_tokens: usize, decoder: runtime.tier.memory.AdmissionAmounts, vision: runtime.tier.memory.AdmissionAmounts, repeated_host: usize) !void {
            const prefill_capacity = if (self.backend == .cuda and Hooks.cudaLightOnBatchProfileEnabled() and
                platform.env.getenvBool("ANTFLY_LIGHTONOCR3_CUDA_WIDE_MICROBATCHES"))
                decoder_routes.max_positioned_prefill_items
            else
                decoder_routes.default_positioned_prefill_items;
            if (self.share_decoder_scratch and (self.decoder_rows == 0 or self.decoder_rows > 128 or
                self.max_prefill_batch_items == 0 or self.max_prefill_batch_items > prefill_capacity)) return error.ResourceLimitExceeded;
            if (self.prefill_query_chunk_rows != 0 and
                (!self.share_decoder_scratch or !self.packed_mixed or
                    self.prefill_query_chunk_rows < 64 or self.prefill_query_chunk_rows > 1024)) return error.ResourceLimitExceeded;
            const working_rows = if (self.prefill_query_chunk_rows != 0)
                @min(prompt_tokens, self.prefill_query_chunk_rows)
            else
                prompt_tokens;
            // Only transient, gate-owned activations use the bounded query
            // shape. Full page KV, projected inputs, recurrent histories and
            // escaping outputs retain their original admission below. The
            // scratch estimate is independent of KV dtype; its KV result is
            // deliberately discarded, rather than replacing the page estimate.
            // The generic estimate includes persistent CUDA histories. Remove
            // them from shareable workspace; the per-page persistent lease below
            // charges that same history once, independently of the GPU gate.
            const recurrent_bytes = try runtime.tier.memory.gptRecurrentBackendStateBytes(self.backend, cfg);
            if (decoder.backend_scratch_bytes < recurrent_bytes) return error.ResourceLimitExceeded;
            var transient_decoder = decoder;
            transient_decoder.backend_scratch_bytes -= recurrent_bytes;
            const working_scratch = if (self.prefill_query_chunk_rows != 0)
                (try runtime.tier.memory.estimateGptGeneration(self.backend, .f16, cfg, prompt_tokens, output_tokens, working_rows)).scratch_bytes - recurrent_bytes
            else
                transient_decoder.backend_scratch_bytes;
            const verify_pair = self.backend == .cuda and self.decoder_rows >= 2 and
                @import("../ops/cuda/recurrent_device_policy.zig").VerifiedGreedyPair.enabled(cfg);
            var retained_decoder = transient_decoder;
            if (self.share_decoder_scratch) {
                // A single GPU gate owns prefill and decode. Their frame
                // resources retire after their last queued consumer. CUDA may
                // release the gate during a retained readback: all subsequent
                // scratch reuse remains ordered on that same model stream.
                // Keep a full prompt hidden tensor and logits additive in case
                // a final-row view or sampling output outlives that gate.
                const logits = try product(&.{ cfg.vocab_size, @sizeOf(f32) });
                const hidden = try product(&.{ prompt_tokens, cfg.hidden_size, @sizeOf(f32) });
                // Packed forwards publish host logits and token IDs. Their
                // device hidden, row gather and head logits retire before the
                // GPU gate returns. Full projected inputs remain charged below,
                // together with KV, recurrent history and both working sets.
                const retained = if (self.packed_mixed) logits else std.math.add(usize, logits, hidden) catch return error.ResourceLimitExceeded;
                retained_decoder.backend_scratch_bytes = @min(transient_decoder.backend_scratch_bytes, retained);
                if (!cfg.qwen35_device_only_state)
                    retained_decoder.host_scratch_bytes = std.math.add(usize, retained_decoder.host_scratch_bytes, logits) catch return error.ResourceLimitExceeded;
                // Bound both an active and submitted set, plus the complete
                // physical-batch vocabulary output. Power-of-two growth keeps
                // this monotonic lease bounded across a long mixed-page epoch.
                // Batched prefill returns only independent host logit rows;
                // all combined device intermediates drain before it returns.
                // Static cohorts retain two complete maximum-sized working
                // sets. CUDA epochs use the per-item plan below, growing for
                // admitted pages while preserving both queued working sets.
                if (self.packed_mixed and working_rows == 0) return error.ResourceLimitExceeded;
                var plan = try @import("reader_workspace.zig").Decoder.forPrefill(
                    working_scratch,
                    working_rows,
                    self.decoder_rows,
                    logits,
                    self.max_prefill_batch_items,
                    self.packed_mixed,
                    self.backend == .cuda and @import("../ops/cuda/recurrent_device_policy.zig").EagerGemmRows.enabled(),
                );
                if (verify_pair) {
                    const attention = @import("../ops/cuda/paged_attention_bf16.zig");
                    const horizon = @max(2, @min(prompt_tokens +| output_tokens, attention.max_blocks * 16));
                    plan.verified_attention_per_page = (try attention.ScratchLayout.initPair(1, cfg.num_attention_heads, cfg.effectiveKVHeads(), cfg.headDim(), horizon)).bytes;
                }
                if (self.backend == .cuda and self.packed_mixed)
                    plan.scheduled_query_rows = decoder_routes.max_positioned_prefill_rows;
                self.decoder_workspace = if (self.decoder_workspace.per_item == 0) plan else try self.decoder_workspace.merge(plan);
                const target = try self.decoder_workspace.requiredBytes(@max(self.max_prefill_batch_items, self.decoder_rows));
                const envelope = std.math.ceilPowerOfTwo(usize, @max(target, 1)) catch return error.ResourceLimitExceeded;
                self.decoder_backend_peak = @max(self.decoder_backend_peak, envelope);
            }
            self.amounts = try self.amounts.merge(retained_decoder);
            // CPU image preparation may overlap across pages. Its complete
            // host estimate remains additive. The GPU lock still reserves one
            // backend working set plus each page's retained prompt and history.
            var retained = vision;
            retained.backend_scratch_bytes = 0;
            self.amounts = try self.amounts.merge(retained);
            self.vision_backend_peak = @max(self.vision_backend_peak, vision.backend_scratch_bytes);
            self.vision_host_peak = @max(self.vision_host_peak, repeated_host);
            const key_dim = try product(&.{ cfg.qwen35_linear_num_key_heads, cfg.qwen35_linear_key_head_dim });
            const value_dim = try product(&.{ cfg.qwen35_linear_num_value_heads, cfg.qwen35_linear_value_head_dim });
            const conv_dim = std.math.add(usize, try product(&.{ key_dim, 2 }), value_dim) catch return error.ResourceLimitExceeded;
            const conv = try product(&.{ conv_dim, cfg.qwen35_linear_conv_kernel_dim, @sizeOf(f32) });
            const recurrent = try product(&.{ cfg.qwen35_linear_num_value_heads, cfg.qwen35_linear_key_head_dim, cfg.qwen35_linear_value_head_dim, @sizeOf(f32) });
            const host_state = std.math.add(usize, conv, recurrent) catch return error.ResourceLimitExceeded;
            // Two convolution histories, one recurrent matrix, and the four
            // small immutable GPU weights: conv, A_log, dt_bias, gated norm.
            const side_weights = std.math.add(usize, try product(&.{ cfg.qwen35_linear_num_value_heads, 2 }), value_dim) catch return error.ResourceLimitExceeded;
            const gpu_state = std.math.add(usize, try product(&.{ conv, 3 }), std.math.add(usize, recurrent, try product(&.{ side_weights, @sizeOf(f32) })) catch return error.ResourceLimitExceeded) catch return error.ResourceLimitExceeded;
            var persistent = runtime.tier.memory.AdmissionAmounts{};
            if (cfg.qwen35_device_only_state) {
                // The resident cache still allocates one descriptor per layer,
                // and first-token host logits can outlive the GPU gate.
                persistent.host_scratch_bytes = std.math.add(usize, try product(&.{ cfg.num_hidden_layers, @sizeOf(@import("../architectures/gpt.zig").Qwen35LinearLayerState) }), try product(&.{ cfg.vocab_size, @sizeOf(f32) })) catch return error.ResourceLimitExceeded;
            }
            for (0..cfg.num_hidden_layers) |layer| if (cfg.layerUsesQwen35LinearAttention(layer)) {
                // Each page retains its own proposal factors across an unlocked readback.
                if (verify_pair) {
                    const bytes = try @import("../ops/cuda/gated_delta.zig").verifiedRecordBytes(1, cfg.qwen35_linear_num_value_heads);
                    persistent = try persistent.merge(.{ .backend_scratch_bytes = bytes, .host_scratch_bytes = @sizeOf(usize) });
                }
                if (!cfg.qwen35_device_only_state)
                    persistent.host_scratch_bytes = std.math.add(usize, persistent.host_scratch_bytes, host_state) catch return error.ResourceLimitExceeded;
                persistent.backend_scratch_bytes = std.math.add(usize, persistent.backend_scratch_bytes, gpu_state) catch return error.ResourceLimitExceeded;
            };
            // Independently owned device projected embeddings can await prefill
            // while another page owns the runtime. Their full per-page bytes
            // remain charged until retirement; no batched parent is borrowed.
            // Token plans and output buffers also outlive vision.
            const tokens = std.math.add(usize, prompt_tokens, output_tokens) catch return error.ResourceLimitExceeded;
            persistent = try persistent.merge(.{
                .host_scratch_bytes = try product(&.{ tokens, 128 }),
                .backend_scratch_bytes = try product(&.{ prompt_tokens, cfg.hidden_size, @sizeOf(f32) }),
            });
            self.amounts = try self.amounts.merge(persistent);
        }
        /// Select the widest command buffer that admits the most decoder
        /// pages up to the real row/window bound. This is a scheduling choice;
        /// each PAGE and the epoch still acquire the complete selected plan.
        const FramePlan = struct { blocks: u8 = 1, pages: usize = 0 };

        fn metalFramePlan(self: @This(), frame: qwen3vl_projector.FrameWorkspace, preferred: u8, vision_items: usize, lanes: usize, fixed: runtime.tier.memory.AdmissionAmounts, limits: runtime.tier.memory.Limits, shared_vision: bool) !FramePlan {
            if (preferred == 0 or preferred > 4 or lanes == 0 or vision_items == 0) return error.ResourceLimitExceeded;
            var best: FramePlan = .{};
            var blocks = preferred;
            while (blocks > 0) : (blocks -= 1) {
                const peak = runtime.tier.memory.AdmissionAmounts{
                    .backend_scratch_bytes = try std.math.mul(usize, try frame.backendPeak(self.vision_backend_peak, blocks), vision_items),
                    .host_scratch_bytes = try self.visionFrameHostPeak(blocks, vision_items),
                };
                var total = if (shared_vision) try fixed.merge(peak) else fixed;
                const page = if (shared_vision) self.amounts else try self.amounts.merge(peak);
                var count: usize = 0;
                while (count < lanes) : (count += 1) {
                    total = total.merge(page) catch break;
                    if (!(total.fitsLimits(limits) catch false)) break;
                }
                if (count > best.pages) best = .{ .blocks = blocks, .pages = count };
                if (count == lanes) break;
            }
            return best;
        }

        /// Choose a smaller real decoder schedule only when even a single-page,
        /// one-block projection cannot coexist with the preferred decoder.
        /// Feature equality isolates incompatible epoch/provider configurations.
        pub fn selectMetalSchedule(self: *@This(), features: anytype, frame: qwen3vl_projector.FrameWorkspace, max_rows: usize, resident: runtime.tier.memory.AdmissionAmounts, other_weights: runtime.tier.memory.AdmissionAmounts, limits: runtime.tier.memory.Limits, shared_vision: bool) !u8 {
            if (self.backend != .metal or !self.share_decoder_scratch or features.vision_batch_items != 1 or
                self.max_prefill_batch_items != 1 or features.pipeline_vision or max_rows == 0) return error.InvalidBatchDecodeState;
            const maximum = @min(max_rows, features.scheduling_rows);
            var rows = maximum;
            while (rows > 0) : (rows -= 1) {
                const configured = try features.withMetalRows(rows);
                var decoder = self.decoder_workspace;
                decoder.max_decode_rows = rows;
                const bytes = try decoder.requiredBytes(rows);
                const peak = std.math.ceilPowerOfTwo(usize, @max(bytes, 1)) catch return error.ResourceLimitExceeded;
                const fixed = try configured.soloPagePlan(resident, peak, 0);
                const best = try self.metalFramePlan(frame, configured.vision_frame_blocks, 1, rows, fixed, limits, shared_vision);
                if (best.pages != 0 or rows == 1) {
                    // At the minimum the factory's ordinary full intrinsic
                    // validator owns the definitive fit/diagnostic, including
                    // concrete KV-bank bytes and the provider custody header.
                    features.* = configured;
                    self.decoder_rows = rows;
                    self.decoder_backend_peak = peak;
                    self.decoder_workspace = decoder;
                    // Other loaded models can constrain useful vision frame
                    // length now, but are not an intrinsic decoder row limit.
                    if (other_weights.host_weight_bytes != 0 or other_weights.backend_weight_bytes != 0)
                        return (try self.metalFramePlan(frame, configured.vision_frame_blocks, 1, rows, try fixed.merge(other_weights), limits, shared_vision)).blocks;
                    return best.blocks;
                }
            }
            return error.InvalidBatchDecodeState;
        }
        pub fn visionBatchPeak(self: @This(), max_items: usize) !usize {
            if (max_items == 0 or max_items > qwen3vl_projector.maxResidentVisionBatchItems(if (self.backend == .cuda) .cuda else .metal)) return error.ResourceLimitExceeded;
            return std.math.mul(usize, self.vision_backend_peak, max_items) catch error.ResourceLimitExceeded;
        }
        pub fn visionFrameHostPeak(self: @This(), blocks: usize, max_items: usize) !usize {
            if (blocks == 0 or blocks > 4 or max_items == 0 or max_items > qwen3vl_projector.maxResidentVisionBatchItems(if (self.backend == .cuda) .cuda else .metal)) return error.ResourceLimitExceeded;
            // Page leases already cover one complete host working set each,
            // including overlapping CPU image preparation. Only host scratch
            // that can recur within a block adds to the shared gate peak.
            return product(&.{ self.vision_host_peak, blocks - 1, max_items });
        }
        pub fn finish(self: @This()) !runtime.tier.memory.AdmissionAmounts {
            const peaks = std.math.add(usize, self.vision_backend_peak, self.decoder_backend_peak) catch return error.ResourceLimitExceeded;
            return self.amounts.merge(.{ .backend_scratch_bytes = peaks });
        }
    };
}

test "LightOnOCR3 Metal dense frames preserve eight decoder pages and small pages retain their preferred group" {
    if (comptime @bitSizeOf(usize) < 64) return error.SkipZigTest;
    const Amounts = runtime.tier.memory.AdmissionAmounts;
    // M4 Max 36 GiB, 4B 1800x2400 dense page, 16,060 patches,
    // 4,029 prompt tokens and a 3,072-token completion allowance.
    const limits = runtime.tier.memory.Limits{ .combined_limit_bytes = 28_991_029_248, .kv_limit_bytes = 3 * 1024 * 1024 * 1024 };
    const memory = CohortMemory(struct {}){ .backend = .metal, .amounts = .{ .host_scratch_bytes = 265_901_452, .backend_scratch_bytes = 102_438_912, .backend_kv_bytes = 349_175_808 }, .vision_backend_peak = 2_212_747_264, .vision_host_peak = 148_008_960 };
    const frame = qwen3vl_projector.FrameWorkspace{ .packed_qkv_bytes = 198_180_864 };
    // Subtract the one PAGE and the historical 3-block host/device vision
    // charges from the recorded occupancy to isolate the other live owners.
    const fixed = Amounts{ .host_weight_bytes = 10_138_226_426 - 265_901_452 - 527_923_200, .backend_weight_bytes = 18_413_707_640 - 451_614_720 - 6_638_241_792 };
    try std.testing.expectEqual(@as(u8, 1), (try memory.metalFramePlan(frame, 3, 1, 8, fixed, limits, true)).blocks);
    try std.testing.expectEqual(@as(u8, 3), (try memory.metalFramePlan(frame, 3, 1, 2, fixed, limits, true)).blocks);
    const eight_page_peak = fixed.hostTotalBytes() + fixed.backendTotalBytes() + 8 * (memory.amounts.hostTotalBytes() + memory.amounts.backendTotalBytes()) + memory.vision_backend_peak;
    try std.testing.expect(eight_page_peak <= limits.combined_limit_bytes);
    try std.testing.expect(eight_page_peak + memory.vision_backend_peak - frame.packed_qkv_bytes + memory.vision_host_peak > limits.combined_limit_bytes);
    // Equal achievable occupancy selects the longest configured group on
    // both towers. The same cap also preserves that group for a singleton.
    const small = CohortMemory(struct {}){ .amounts = .{ .host_scratch_bytes = 8 << 20, .backend_kv_bytes = 8 << 20 }, .vision_backend_peak = 48 << 20, .vision_host_peak = 8 << 20 };
    for ([_]u8{ 3, 4 }) |preferred| try std.testing.expectEqual(preferred, (try small.metalFramePlan(.{}, preferred, 1, 8, fixed, limits, true)).blocks);
    try std.testing.expectEqual(@as(u8, 3), (try memory.metalFramePlan(frame, 3, 1, 1, fixed, limits, true)).blocks);
}

test "Metal reader narrows real decoder schedule only for an intrinsic one-page denial" {
    if (comptime @bitSizeOf(usize) < 64) return error.SkipZigTest;
    const F = @import("reader_execution_config.zig").Features(struct {});
    const mb = 1024 * 1024;
    const original = CohortMemory(struct {}){
        .backend = .metal,
        .share_decoder_scratch = true,
        .decoder_rows = 64,
        .amounts = .{ .backend_scratch_bytes = mb },
        .vision_backend_peak = 5 * mb,
        .decoder_workspace = .{ .per_item = 4 * mb, .decode_row_bytes = mb, .max_decode_rows = 64, .head = mb, .max_items = 1, .packed_mixed = true },
    };
    const profile = F{ .prepared = true, .prepared_rows = 64, .scheduling_rows = 64, .epoch_auxiliary = true };
    var features = profile;
    var memory = original;
    const limit = runtime.tier.memory.Limits{ .backend_limit_bytes = 46 * mb };
    try std.testing.expectEqual(@as(u8, 1), try memory.selectMetalSchedule(&features, .{}, 64, .{}, .{}, limit, true));
    try std.testing.expectEqual(@as(u8, 14), features.scheduling_rows);
    try std.testing.expectEqual(@as(u8, 16), features.prepared_rows);
    try std.testing.expectEqual(@as(usize, 14), memory.decoder_workspace.max_decode_rows);
    try std.testing.expectEqual(@as(usize, 32 * mb), memory.decoder_backend_peak);
    try std.testing.expectEqualDeep(original.amounts, memory.amounts);
    // Reclaimable co-tenants only influence frame grouping. A fitting full
    // schedule retains its physical capacity even when those weights are live.
    features = profile;
    memory = original;
    _ = try memory.selectMetalSchedule(&features, .{}, 64, .{}, .{ .backend_weight_bytes = 400 * mb }, .{ .backend_limit_bytes = 400 * mb }, true);
    try std.testing.expectEqualDeep(profile, features);
    // A genuinely impossible singleton retains both the minimum provider
    // carrier and the complete activation/page estimates for final validation.
    features = profile;
    memory = original;
    _ = try memory.selectMetalSchedule(&features, .{}, 64, .{}, .{}, .{ .backend_limit_bytes = mb }, false);
    try std.testing.expectEqual(@as(u8, 1), features.scheduling_rows);
    try std.testing.expectEqual(@as(u8, 16), features.prepared_rows);
    try std.testing.expectEqual(@as(usize, 8 * mb), memory.decoder_backend_peak);
    try std.testing.expectEqualDeep(original.amounts, memory.amounts);
}
