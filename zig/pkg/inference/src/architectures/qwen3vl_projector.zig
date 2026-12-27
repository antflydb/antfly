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

//! Strict Qwen3-VL vision tower and DeepStack projector.
//!
//! The official projector is not a CLIP pooling head: it contains a temporal
//! split Conv3D patch embed, learned-position interpolation, two-axis vision
//! RoPE, a 2x2 concatenating merger, and multiple DeepStack feature heads.
//! This module keeps those outputs separate so decoder integration cannot
//! accidentally discard DeepStack or treat its concatenated payload as tokens.

const std = @import("std");
const build_options = @import("build_options");
const platform = @import("antfly_platform");
const image = @import("../pipelines/image.zig");
const image_work_control = @import("antfly_image").work_control;
const temporal_patch = @import("../ops/temporal_patch_projection.zig");
const ops = @import("../ops/ops.zig");
const metal_compute_mod = @import("../ops/metal_compute.zig");
const gguf_metadata = @import("../gguf/metadata.zig");
const gguf_format = @import("../gguf/format.zig");
const tensor_store_mod = @import("../models/tensor_store.zig");
const projector_format = @import("projector_format.zig");
const projector_common = @import("gemma4_projector.zig");
const qwen2vl_types = @import("qwen2vl_types.zig");
const qwen3vl_plan = @import("qwen3vl_plan.zig");
const gpt_arch = @import("gpt.zig");
const gpt_config = @import("../models/gpt.zig");

const ComputeBackend = ops.ComputeBackend;
const CT = ops.CT;

/// Own the frame before releasing tensors retained across vision blocks.
/// The caller keeps the current output; this group owns only predecessors.
const VisionFrameGroup = struct {
    cb: *const ComputeBackend,
    blocks: usize,
    streamed: bool = false,
    frame: submission.Scope,
    completion: submission.Pending,
    held: [6]?CT = @splat(null),
    count: usize = 0,
    pending: [6]?CT = @splat(null),
    pending_count: usize = 0,
    submits: usize = 0,
    waits: usize = 0,
    overlaps: usize = 0,

    const submission = @import("../execution/submission.zig");

    fn init(cb: *const ComputeBackend, blocks: usize, streamed: bool) VisionFrameGroup {
        return .{ .cb = cb, .blocks = blocks, .streamed = streamed, .frame = .{ .backend = cb }, .completion = .{ .backend = cb } };
    }

    fn begin(self: *@This(), enabled: bool) !void {
        if (self.frame.owns) return;
        if (self.streamed and !self.completion.active and self.cb.decoderRuntimeHasSubmittedFrame())
            return error.PreparedVisionUnavailable;
        self.frame = if (enabled and self.streamed)
            try submission.Scope.beginPipelined(self.cb)
        else
            try submission.Scope.beginIfNeeded(self.cb, enabled);
        if (self.streamed and !self.frame.owns) return error.PreparedVisionUnavailable;
        if (self.frame.owns and self.completion.active) self.overlaps += 1;
    }

    fn release(self: *@This()) void {
        for (self.held[0..self.count]) |tensor| self.cb.free(tensor.?);
        self.count = 0;
    }

    fn releasePending(self: *@This()) void {
        for (self.pending[0..self.pending_count]) |tensor| self.cb.free(tensor.?);
        self.pending_count = 0;
    }

    fn wait(self: *@This()) !void {
        if (!self.completion.active) return;
        try self.completion.wait();
        self.waits += 1;
        self.releasePending();
    }

    fn finishBlock(self: *@This(), previous: CT, last: bool) !void {
        if (!self.frame.owns) {
            self.cb.free(previous);
            return;
        }
        self.held[self.count] = previous;
        self.count += 1;
        if (self.count == self.blocks or last) {
            if (self.streamed) {
                // The active group's commands are encoded while its producer
                // executes. Drain that producer before rotating either bank.
                try self.wait();
                try self.frame.submitInto(&self.completion);
                @memcpy(self.pending[0..self.count], self.held[0..self.count]);
                self.pending_count = self.count;
                self.count = 0;
                self.submits += 1;
                if (last) try self.wait();
            } else {
                try self.frame.finish();
                self.submits += 1;
                self.release();
            }
        }
    }

    /// Whether the last block's frame stays open for the commands that follow
    /// the tower (`ANTFLY_QWEN35_VISION_DISABLE_FRAMED_TAIL=1` closes it at
    /// the block, and each later command is then submitted and awaited alone).
    fn keepsTail(self: *const @This()) bool {
        return self.frame.owns and !platform.env.getenvBool("ANTFLY_QWEN35_VISION_DISABLE_FRAMED_TAIL");
    }

    /// Keeps a tensor the open frame reads until that frame has completed.
    fn hold(self: *@This(), tensor: CT) void {
        self.held[self.count] = tensor;
        self.count += 1;
    }

    /// Submits the open frame and waits for it and for any frame before it.
    fn finishTail(self: *@This()) !void {
        if (!self.frame.owns) return;
        if (self.streamed) {
            try self.wait();
            try self.frame.submitInto(&self.completion);
            @memcpy(self.pending[0..self.count], self.held[0..self.count]);
            self.pending_count = self.count;
            self.count = 0;
            self.submits += 1;
            try self.wait();
        } else {
            try self.frame.finish();
            self.submits += 1;
            self.release();
        }
    }

    fn deinit(self: *@This()) void {
        self.frame.deinitChecked() catch platform.inference_process_supervisor.restartWorker();
        // The active group's input can be an output of the submitted group.
        // Neither set may retire before that producer completes, even on error.
        self.completion.wait() catch {
            if (self.completion.active) platform.inference_process_supervisor.restartWorker();
        };
        self.releasePending();
        self.release();
    }
};

fn qwen3VlProfileEnabled() bool {
    return platform.env.getenvBool("ANTFLY_QWEN3VL_PROFILE");
}

/// Stage wall times for one image without the profile mode's execution
/// restrictions: `ANTFLY_QWEN3VL_HOST_TIMING=1` prints one line per image.
fn qwen3VlHostTimingEnabled() bool {
    return platform.env.getenvBool("ANTFLY_QWEN3VL_HOST_TIMING");
}

fn monotonicNowNs() u64 {
    if (comptime @import("builtin").os.tag == .freestanding) return 0;
    var ts: std.posix.timespec = undefined;
    switch (std.posix.errno(std.posix.system.clock_gettime(.MONOTONIC, &ts))) {
        .SUCCESS => return @intCast(@as(i128, ts.sec) * std.time.ns_per_s + ts.nsec),
        else => return 0,
    }
}

fn profileLap(enabled: bool, started_at: *u64) u64 {
    if (!enabled) return 0;
    const now = monotonicNowNs();
    const elapsed = now -| started_at.*;
    started_at.* = now;
    return elapsed;
}

/// One source of truth for multimodal scheduler and process-wide admission.
/// Qwen3-VL probes encoded image headers and applies the exact smart-resize
/// geometry used by its projector; no image is decoded or projected here.
/// Merged vision tokens one page may encode. Metal runs the checkpoint's own
/// maximum (16,384 merged tokens, 65,536 patches) through the streaming
/// packed attention and the row-chunked MLP; other backends keep the 4,096
/// cap their vision attention is qualified for.
pub const max_page_merged_tokens: usize = 16_384;
pub const backend_page_merged_tokens_default: usize = 4096;

pub fn pageMergedTokenCap(backend: AdmissionBackend) usize {
    return switch (backend) {
        .metal => max_page_merged_tokens,
        .cuda, .generic => backend_page_merged_tokens_default,
    };
}

pub fn loadPreprocessorLimits(allocator: std.mem.Allocator, model_dir: []const u8, config: gpt_config.Config, backend: AdmissionBackend) !Limits {
    if (config.family != .qwen3_5) return .{};
    const prep = try qwen2vl_types.loadPreprocessorConfig(allocator, model_dir);
    if (prep.patch_size != config.vision_patch_size or prep.merge_size != config.vision_spatial_merge_size or
        prep.temporal_patch_size != config.vision_temporal_patch_size or
        prep.resample != .bicubic or
        !prep.do_resize or !prep.do_normalize or !prep.do_rescale or !prep.do_convert_rgb or
        !std.math.approxEqAbs(f32, prep.rescale_factor, 1.0 / 255.0, 1e-9) or
        !std.mem.eql(f32, &prep.image_mean, &.{ 0.5, 0.5, 0.5 }) or
        !std.mem.eql(f32, &prep.image_std, &.{ 0.5, 0.5, 0.5 })) return error.UnsupportedQwen2VlPreprocessorConfig;
    var cap = pageMergedTokenCap(backend);
    if (config.qwen35_vision_page_token_cap != 0) cap = @min(cap, config.qwen35_vision_page_token_cap);
    const max_tokens = @min(try qwen2vl_types.maxImageTokenCount(prep), cap);
    const factor = @as(usize, prep.patch_size) * prep.merge_size;
    const min_tokens = @max(@as(usize, 4), @as(usize, prep.min_pixels) / (factor * factor));
    return .{ .min_merged_tokens = min_tokens, .max_merged_tokens = max_tokens, .hard_max_merged_tokens = max_tokens };
}

pub const Limits = struct {
    /// Qwen rejects undersized/extreme-aspect inputs. GLiDE smart-resizes any
    /// positive dimensions within the encoded, pixel and visual token caps.
    resize_policy: enum { qwen, glide } = .qwen,
    max_encoded_image_bytes: usize = 64 * 1024 * 1024,
    max_decoded_pixels: usize = 100_000_000,
    max_images: usize = 8,
    /// Official Qwen image preprocessing uses 65,536 minimum pixels. With a
    /// 16x16 patch and 2x2 merger that is exactly 64 merged visual tokens.
    min_merged_tokens: usize = 64,
    /// 576 preserves the official 768x768 training grid with a 2x2 merger.
    max_merged_tokens: usize = 576,
    hard_max_merged_tokens: usize = 1024,
    /// Consecutive vision blocks retained by one Metal submission. Admission
    /// charges the per-block live set for each retained block.
    metal_frame_blocks: u8 = 1,
    /// One submitted plus one active group. Charge both sets of block intermediates.
    /// Restricted to one/two blocks per group; total retained blocks <= four.
    metal_frame_pipeline: bool = false,

    pub fn forPrompt(self: Limits, expanded_limit: usize, image_count: usize) !Limits {
        if (image_count == 0 or image_count > self.max_images) return error.ImageLimitExceeded;
        const per_image_budget = expanded_limit / image_count;
        if (per_image_budget < self.min_merged_tokens) return error.InputTokenLimitExceeded;
        var limited = self;
        limited.max_merged_tokens = @min(limited.max_merged_tokens, per_image_budget);
        return limited;
    }

    pub fn retainedFrameBlocks(self: Limits) usize {
        return @as(usize, self.metal_frame_blocks) * (if (self.metal_frame_pipeline) @as(usize, 2) else 1);
    }

    pub fn validate(self: Limits) !void {
        if (self.max_encoded_image_bytes == 0 or self.max_decoded_pixels == 0 or self.max_images == 0 or
            self.min_merged_tokens < 4 or self.max_merged_tokens < self.min_merged_tokens or
            self.hard_max_merged_tokens < self.min_merged_tokens or
            self.max_merged_tokens > self.hard_max_merged_tokens or
            self.max_images > 64 or self.hard_max_merged_tokens > max_page_merged_tokens or
            self.metal_frame_blocks == 0 or self.metal_frame_blocks > 4 or
            (self.metal_frame_pipeline and self.metal_frame_blocks > 2))
        {
            return error.InvalidVisionLimits;
        }
    }
};

/// Conservative process-wide reservation for one Qwen3-VL projector request.
/// The projector executes images serially, while final embeddings and
/// DeepStack features accumulate across images, so the estimate combines the
/// largest per-image working set with the aggregate retained outputs.
pub const AdmissionEstimate = struct {
    visual_tokens: usize,
    host_scratch_bytes: usize,
    backend_scratch_bytes: usize,
    frame_workspace: FrameWorkspace = .{},
};

/// The CPU decodes and packs patches once before the first resident block.
/// The Metal runtime owns at most one pair of packed QKV banks across all
/// active and submitted blocks. Each bound is still included in the full
/// image reservation, including while a completed bank is cached.
pub const FrameWorkspace = struct {
    host_preprocessing_bytes: usize = 0,
    packed_qkv_bytes: usize = 0,

    pub fn hostBlockBytes(self: FrameWorkspace, host_bytes: usize) !usize {
        return std.math.sub(usize, host_bytes, self.host_preprocessing_bytes) catch error.VisionAdmissionExceeded;
    }

    pub fn hostPeak(self: FrameWorkspace, host_bytes: usize, blocks: usize) !usize {
        return admissionAdd(self.host_preprocessing_bytes, try admissionMul(try self.hostBlockBytes(host_bytes), blocks));
    }

    pub fn backendPeak(self: FrameWorkspace, backend_bytes: usize, blocks: usize) !usize {
        const block_bytes = std.math.sub(usize, backend_bytes, self.packed_qkv_bytes) catch return error.VisionAdmissionExceeded;
        return admissionAdd(self.packed_qkv_bytes, try admissionMul(block_bytes, blocks));
    }
};

fn admissionMul(a: usize, b: usize) !usize {
    return std.math.mul(usize, a, b) catch error.VisionAdmissionExceeded;
}

fn admissionAdd(a: usize, b: usize) !usize {
    return std.math.add(usize, a, b) catch error.VisionAdmissionExceeded;
}

fn admissionF32Bytes(rows: usize, columns: usize) !usize {
    return admissionMul(try admissionMul(rows, columns), @sizeOf(f32));
}

/// Probe untrusted image headers and derive the exact geometry used by the
/// projector before scheduler or process-wide memory admission occurs.
pub const AdmissionBackend = enum {
    generic,
    cuda,
    metal,

    pub fn forBackend(backend: @import("../backends/backends.zig").BackendType) AdmissionBackend {
        return switch (backend) {
            .cuda => .cuda,
            .metal => .metal,
            else => .generic,
        };
    }

    pub fn forCompute(cb: *const ComputeBackend) AdmissionBackend {
        return switch (cb.kind()) {
            .cuda => .cuda,
            .metal => .metal,
            else => .generic,
        };
    }
};

pub fn estimateAdmission(
    images: []const []const u8,
    config: gpt_config.Config,
    limits: Limits,
) !AdmissionEstimate {
    return estimateAdmissionForBackend(images, config, limits, .generic);
}

pub fn estimateAdmissionForBackend(images: []const []const u8, config: gpt_config.Config, limits: Limits, backend: AdmissionBackend) !AdmissionEstimate {
    var dimensions: [64]image.EncodedImageInfo = undefined;
    return estimateAdmissionForImageDimensionsWithBackend(try inspectDimensions(images, limits, &dimensions), config, limits, backend);
}

fn inspectDimensions(images: []const []const u8, limits: Limits, storage: []image.EncodedImageInfo) ![]const image.EncodedImageInfo {
    try limits.validate();
    if (images.len == 0 or images.len > limits.max_images or images.len > storage.len) return error.ImageLimitExceeded;
    for (images, storage[0..images.len]) |bytes, *info| {
        if (bytes.len == 0 or bytes.len > limits.max_encoded_image_bytes) return error.VisionAdmissionExceeded;
        info.* = try image.inspectEncodedForInference(bytes, null);
    }
    return storage[0..images.len];
}

/// Request-owned header and processor snapshot used for admission and GPU workspace sizing.
pub const PromptImages = struct {
    limits: Limits,
    dimensions: [(Limits{}).max_images]image.EncodedImageInfo = undefined,
    count: usize,

    pub fn inspect(images: []const []const u8, limits: Limits) !PromptImages {
        var plan = PromptImages{ .limits = limits, .count = images.len };
        _ = try inspectDimensions(images, limits, &plan.dimensions);
        return plan;
    }

    pub fn estimate(self: *const PromptImages, config: gpt_config.Config, backend: AdmissionBackend) !AdmissionEstimate {
        return estimateAdmissionForImageDimensionsWithBackend(self.dimensions[0..self.count], config, self.limits, backend);
    }

    /// Single-page broker key under the exact same prompt budget as projection.
    pub fn batchGeometry(self: *const PromptImages, backend: ops.BackendKind, config: gpt_config.Config, expanded_limit: usize) !ResidentBatchGeometry {
        if (self.count != 1) return error.UnsupportedBatchedVision;
        return residentBatchGeometryForImage(backend, try configFromResidentModel(config), self.dimensions[0], try self.limits.forPrompt(expanded_limit, 1));
    }

    pub fn workspace(self: *const PromptImages, config: gpt_config.Config, expanded_limit: usize, want_publication: bool, upload_limit: ?usize) !ImageWorkspace {
        if (upload_limit == null and (!want_publication or self.count != 1)) return .{};
        const limits = try self.limits.forPrompt(expanded_limit, self.count);
        return planImageWorkspace(try configFromResidentModel(config), self.dimensions[0..self.count], limits, want_publication, upload_limit);
    }
};

/// A closed Metal graph with these two qualified vision geometries can use
/// the linear working bound below. Callers must enforce resident execution.
pub fn supportsResidentVisionBudget(config: gpt_config.Config) bool {
    const h = config.vision_hidden_size;
    return config.family == .qwen3_5 and (h == 768 or h == 1024) and
        config.vision_num_attention_heads == h / 64 and
        config.vision_intermediate_size == h * 4 and
        config.vision_spatial_merge_size == 2 and
        config.vision_deepstack_visual_indexes_len == 0;
}

/// Ordinary still-image serving may require the bounded resident graph on
/// these two released tower layouts. Other architectures keep their existing
/// explicit tuning and conservative host-fallback admission.
pub fn defaultResidentVisionBudget(config: gpt_config.Config) bool {
    return config.hasQwen35VisionArchitectureContract() and supportsResidentVisionBudget(config) and
        config.vision_patch_size == 16 and config.vision_temporal_patch_size == 2 and
        config.vision_embed_dim == config.vision_hidden_size and config.vision_num_position_embeddings == 2304 and config.vision_use_gelu_tanh and
        ((config.vision_hidden_size == 768 and config.vision_num_hidden_layers == 12 and config.hidden_size == 1024) or
            (config.vision_hidden_size == 1024 and config.vision_num_hidden_layers == 24 and config.hidden_size == 2560));
}

const PackedVisionQkv = @import("antfly_tile").native_attention.PackedVisionQkv;

fn estimateAdmissionForImageDimensions(
    dimensions: []const image.EncodedImageInfo,
    config: gpt_config.Config,
    limits: Limits,
) !AdmissionEstimate {
    return estimateAdmissionForImageDimensionsWithBackend(dimensions, config, limits, .generic);
}

fn estimateAdmissionForImageDimensionsWithBackend(dimensions: []const image.EncodedImageInfo, config: gpt_config.Config, limits: Limits, backend: AdmissionBackend) !AdmissionEstimate {
    try limits.validate();
    const resident_metal = backend == .metal and config.qwen35_metal_resident_vision;
    if (resident_metal and !supportsResidentVisionBudget(config)) return error.UnsupportedResidentVisionBudget;
    if (dimensions.len == 0 or dimensions.len > limits.max_images) return error.ImageLimitExceeded;
    if ((config.family != .qwen3_vl and config.family != .qwen3_5) or config.vision_patch_size == 0 or
        config.vision_spatial_merge_size == 0 or config.vision_hidden_size == 0 or
        config.vision_intermediate_size == 0 or config.hidden_size == 0 or
        config.vision_num_attention_heads == 0)
    {
        return error.InvalidModelForGeneration;
    }

    var total_visual_tokens: usize = 0;
    var max_source_pixels: usize = 0;
    var max_resized_pixels: usize = 0;
    var max_patch_tokens: usize = 0;
    var max_visual_tokens: usize = 0;
    for (dimensions) |info| {
        const source_pixels = try admissionMul(info.width, info.height);
        if (source_pixels == 0 or source_pixels > limits.max_decoded_pixels) return error.VisionAdmissionExceeded;
        const geometry = try targetGeometryForLayout(
            config.vision_patch_size,
            config.vision_spatial_merge_size,
            info.width,
            info.height,
            limits,
        );
        total_visual_tokens = try admissionAdd(total_visual_tokens, geometry.tokenCount());
        max_source_pixels = @max(max_source_pixels, source_pixels);
        max_resized_pixels = @max(max_resized_pixels, try admissionMul(geometry.width, geometry.height));
        max_patch_tokens = @max(max_patch_tokens, geometry.patchCount());
        max_visual_tokens = @max(max_visual_tokens, geometry.tokenCount());
    }

    const vision_hidden: usize = config.vision_hidden_size;
    const intermediate: usize = config.vision_intermediate_size;
    const text_hidden: usize = config.hidden_size;
    const head_count: usize = config.vision_num_attention_heads;
    const deepstack_count: usize = config.vision_deepstack_visual_indexes_len;

    // The codec's RGBA frame stays live through patch packing. Retain the
    // conservative preprocessing reserve for the patch tensor and resampler,
    // and the positioned embedding and accumulated projection output mirrors.
    const decoded_rgba = try admissionMul(max_source_pixels, 4);
    const spatial_patch_bytes = try admissionF32Bytes(max_resized_pixels, 3);
    const preprocessing = try admissionMul(spatial_patch_bytes, 2);
    const positioned_embedding = try admissionF32Bytes(max_patch_tokens, vision_hidden);
    const projected_outputs = try admissionMul(try admissionF32Bytes(total_visual_tokens, text_hidden), 2);
    const deepstack_outputs = try admissionMul(
        try admissionF32Bytes(try admissionMul(total_visual_tokens, deepstack_count), text_hidden),
        2,
    );
    const host_preprocessing = try admissionAdd(decoded_rgba, preprocessing);
    var host_scratch = try admissionAdd(host_preprocessing, positioned_embedding);
    host_scratch = try admissionAdd(host_scratch, projected_outputs);
    host_scratch = try admissionAdd(host_scratch, deepstack_outputs);

    // Backend peak: QKV/RoPE/output tensors and the larger working phase.
    // Generic estimation allows a materialized attention score matrix. CUDA
    // uses the closed streaming/vendor contract shared with its dispatcher.
    const hidden_rows = try admissionF32Bytes(max_patch_tokens, vision_hidden);
    const qkv_rows = try admissionMul(hidden_rows, 3);
    const rope_and_outputs = try admissionMul(hidden_rows, 4);
    const ffn_rows = if (resident_metal and max_patch_tokens > vision_mlp_chunk_rows) vision_mlp_chunk_rows else max_patch_tokens;
    const ffn_intermediates = try admissionMul(try admissionF32Bytes(ffn_rows, intermediate), 2);
    const merged_hidden = try admissionMul(vision_hidden, try admissionMul(config.vision_spatial_merge_size, config.vision_spatial_merge_size));
    const merge_intermediates = try admissionAdd(
        try admissionMul(try admissionF32Bytes(max_visual_tokens, merged_hidden), 3),
        try admissionF32Bytes(max_visual_tokens, text_hidden),
    );
    var backend_scratch = try admissionAdd(qkv_rows, rope_and_outputs);
    if (backend == .cuda) {
        // The upload and its two temporal copies can overlap a deferred
        // release. Projection can also stage the expanded input in BF16 and
        // produce one hidden row. The flattened reshape retains its owner.
        const patch_projection = try admissionAdd(try admissionMul(spatial_patch_bytes, 4), hidden_rows);
        backend_scratch = @max(backend_scratch, patch_projection);
    }
    // Resident blocks reject every host fallback for norm, copies, linear,
    // activation, residual and SDPA. No S-by-S score tensor can be allocated.
    // Keep a deliberately loose linear bound even without pool reuse: all
    // block intermediates <=24H, BF16 projection packs <=3.5H, initial upload
    // <=H. Existing 7H + this 20H + merge (>=3H) covers >=30H before the
    // separately charged two SDPA packing banks. Each retained block keeps
    // the complete intermediate and output allowance.
    const attention_working = if (backend == .cuda and vision_hidden / head_count == 64 and vision_hidden % head_count == 0 and intermediate <= vision_hidden * 4)
        try @import("../ops/cuda/vision_memory_contract.zig").workingBytes(max_patch_tokens, vision_hidden)
    else if (resident_metal and max_patch_tokens > vision_mlp_chunk_rows)
        // Row-chunked MLP: beside the 7H above, the block holds its input,
        // attention output, projected residual and the block output (4H),
        // one half-precision projection pack (H/2, rounded up to H), and one
        // chunk's norm, up-projection, activation, down-projection, sum and
        // half pack.
        try admissionAdd(try admissionMul(hidden_rows, 5), try visionMlpChunkBytes(vision_hidden, intermediate))
    else if (resident_metal)
        try admissionMul(hidden_rows, 20)
    else
        try admissionF32Bytes(try admissionMul(try admissionMul(max_patch_tokens, max_patch_tokens), head_count), 1);
    backend_scratch = try admissionAdd(backend_scratch, @max(attention_working, ffn_intermediates));
    backend_scratch = try admissionAdd(backend_scratch, merge_intermediates);
    // The Metal producer can retain one packed bank for each of two command
    // buffers through the FFN. Larger fallback pages can follow a supported
    // page in the same epoch; cap their retained prior bank at the true maximum.
    // Other backends retain the existing bounded compatibility allowance.
    var frame = FrameWorkspace{ .host_preprocessing_bytes = if (resident_metal) host_preprocessing else 0 };
    if (backend == .metal) {
        const pack_rows = @min(max_patch_tokens, PackedVisionQkv.max_rows);
        const bank_bytes = @import("../backends/metal_workspace_geometry.zig").visionQkvBankBytes(1, pack_rows, head_count, vision_hidden / head_count);
        frame.packed_qkv_bytes = try admissionMul(bank_bytes, PackedVisionQkv.banks);
        backend_scratch = try admissionAdd(backend_scratch, frame.packed_qkv_bytes);
    } else if (((vision_hidden == 768 and head_count == 12) or (vision_hidden == 1024 and head_count == 16)) and max_patch_tokens > 256) {
        const rows = std.mem.alignForward(usize, @min(max_patch_tokens, 4096), 128);
        backend_scratch = try admissionAdd(backend_scratch, try admissionMul(try admissionF32Bytes(rows, vision_hidden), 3));
    }

    return .{
        .visual_tokens = total_visual_tokens,
        .host_scratch_bytes = try frame.hostPeak(host_scratch, limits.retainedFrameBlocks()),
        .backend_scratch_bytes = try frame.backendPeak(backend_scratch, limits.retainedFrameBlocks()),
        .frame_workspace = frame,
    };
}

const Cleanup = @import("../execution/cleanup_context.zig").Context;
pub const FeaturePublicationAdmission = struct {
    capability: @import("../execution/storage_admission.zig").Capability,
    expected_target: @import("../backends/cold_compute_target.zig").Target,
    cleanup: Cleanup,

    fn validate(self: @This(), cb: *const ComputeBackend) !void {
        if (self.capability.services.takeBacking == null) return error.UnsupportedResidentQwenVision;
        try @import("../execution/architecture_session.zig").VisionPublicationStorage.validateTarget(cb, self.expected_target);
        const actual = self.cleanup.boundary orelse return error.MissingCurrentCleanupEpoch;
        const construction = self.capability.constructionEpoch() orelse return error.MissingCurrentCleanupEpoch;
        if (actual.record != construction.record or actual.nonce != construction.nonce) return error.BackendOperationCleanupChanged;
        if (try actual.isSealed()) return error.RetirementEpochSealed;
        const services = cb.vtable.cold_cleanup_services orelse return error.UnsupportedResidentQwenVision;
        if (!services.accepts(cb.vtable)) return error.UnsupportedResidentQwenVision;
    }
};
const FeaturePublication = union(enum) { host, device: FeaturePublicationAdmission };
const DeviceFeatureOwner = struct {
    ptr: *anyopaque,
    release_fn: *const fn (*anyopaque, CT) void,
    release_with_cleanup: ?*const fn (*anyopaque, CT, Cleanup) void = null,

    fn init(cb: *const ComputeBackend) @This() {
        const typed = if (cb.vtable.cold_cleanup_services) |services|
            (if (services.accepts(cb.vtable)) services.free else null)
        else
            null;
        return .{ .ptr = cb.ptr, .release_fn = cb.vtable.freeTensor, .release_with_cleanup = typed };
    }
    fn release(self: @This(), tensor: CT, current: Cleanup) void {
        if (self.release_with_cleanup) |free| free(self.ptr, tensor, current) else self.release_fn(self.ptr, tensor);
    }
};

pub const ProjectedImages = struct {
    allocator: std.mem.Allocator,
    embeddings: []f32,
    // A device result never also owns a host feature copy. Its caller retains
    // the model and holds its execution lane for prompt assembly and disposal.
    device_embeddings: ?CT = null,
    // Store only the model-owned release callback; no request-local execution
    // control is retained when the encoder publishes its result.
    device_backend: ?DeviceFeatureOwner = null,
    deepstack_embeddings: []f32,
    tokens_per_image: []usize,
    grids: []qwen3vl_plan.VisionGrid,
    preprocess_evidence: []PreprocessEvidence,
    preprocess_spatial_patches: []f32,
    hidden_size: usize,
    deepstack_layer_count: usize,

    pub fn deinit(self: *ProjectedImages) void {
        self.deinitWithCleanup(.{});
    }
    pub fn deinitWithCleanup(self: *ProjectedImages, current: Cleanup) void {
        if (self.device_embeddings) |tensor| {
            const owner = self.device_backend orelse unreachable;
            self.device_embeddings = null;
            self.device_backend = null;
            owner.release(tensor, current);
        }
        self.allocator.free(self.embeddings);
        self.allocator.free(self.deepstack_embeddings);
        self.allocator.free(self.tokens_per_image);
        self.allocator.free(self.grids);
        self.allocator.free(self.preprocess_evidence);
        self.allocator.free(self.preprocess_spatial_patches);
    }

    pub fn deepstackFeature(self: ProjectedImages, layer: usize, total_tokens: usize) ![]const f32 {
        if (layer >= self.deepstack_layer_count) return error.DeepstackLayerOutOfRange;
        const stride = std.math.mul(usize, total_tokens, self.hidden_size) catch return error.InvalidTensorShape;
        const expected = std.math.mul(usize, stride, self.deepstack_layer_count) catch return error.InvalidTensorShape;
        if (self.deepstack_embeddings.len != expected) return error.InvalidTensorShape;
        return self.deepstack_embeddings[layer * stride ..][0..stride];
    }
};

/// Canonical qualification evidence for the exact float input consumed by the
/// Qwen vision patch embedding. The digest is SHA-256 over little-endian f32
/// rows after resize/normalize/merge-major patchification, before any backend
/// conversion or quantized projector math.
pub const PreprocessEvidence = struct {
    source_width: usize,
    source_height: usize,
    resized_width: usize,
    resized_height: usize,
    grid: qwen3vl_plan.VisionGrid,
    patch_rows: usize,
    patch_columns: usize,
    spatial_patch_f32le_sha256: [64]u8,
    /// Digest after temporal patch projection and learned-position addition,
    /// immediately before the first vision transformer block. This reuses the
    /// host synchronization required by learned-position interpolation.
    positioned_embedding_f32le_sha256: [64]u8,
    vision_trace_layer: ?usize,
    vision_trace_f32le_sha256: ?[64]u8,
};

pub const PreparedPrompt = struct {
    allocator: std.mem.Allocator,
    token_ids: []i64,
    input_embeddings: ?CT,
    plan: qwen3vl_plan.RequestPlan,
    deepstack_embeddings: []f32,
    deepstack_layer_count: usize,

    pub fn deinit(self: *PreparedPrompt, cb: *const ComputeBackend) void {
        self.allocator.free(self.token_ids);
        if (self.input_embeddings) |embeddings| cb.free(embeddings);
        self.plan.deinit();
        self.allocator.free(self.deepstack_embeddings);
    }
};

const VisionPrecision = enum {
    standard,
    bf16_split_patch,
    bf16_fused_patch,

    fn forDecider(heads: usize, width: usize) VisionPrecision {
        if (heads != 16) return .standard;
        // The 1152-wide tower passed the joint readout, LoRA and QLoRA
        // gradient checks only with the bias inside the patch projection.
        // Keep unknown tower geometries on the original path.
        return switch (width) {
            1024 => .bf16_split_patch,
            1152 => .bf16_fused_patch,
            else => .standard,
        };
    }

    // The publisher materializes BF16 results before additions, rotary
    // attention and GELU. Casting just the next GEMM input skips these
    // roundings. Consume only new results, never a borrowed weight or view.
    fn publish(self: VisionPrecision, cb: *const ComputeBackend, value: CT) !CT {
        if (self == .standard) return value;
        errdefer cb.free(value);
        if (try cb.tryRoundOwnedBf16F32(value)) return value;
        const rounded = try cb.tryRoundBf16F32(value) orelse return error.UnsupportedResidentQwenVision;
        cb.free(value);
        return rounded;
    }

    fn patch(self: VisionPrecision, cb: *const ComputeBackend, temporal: CT, matrix: CT, bias: CT, rows: usize, depth: usize, width: usize) !CT {
        if (self != .bf16_split_patch) return self.publish(cb, try cb.linear(temporal, matrix, bias, rows, depth, width));
        // The publisher's Conv3d returns BF16 before the channel bias is
        // added. A fused linear rounds only after the bias.
        const conv = try self.publish(cb, try cb.linearNoBias(temporal, matrix, rows, depth, width));
        defer cb.free(conv);
        return self.publish(cb, try cb.add(conv, bias));
    }
};

const Config = struct {
    is_qwen35: bool = false,
    bare_visual: bool = false,
    byte_normalization: bool = false,
    precision: VisionPrecision = .standard,

    block_gelu_tanh: bool = false,
    require_metal_resident_vision: bool = false,
    text_hidden: usize,
    vision_hidden: usize,
    intermediate: usize,
    block_count: usize,
    head_count: usize,
    image_size: usize,
    patch_size: usize,
    spatial_merge: usize,
    layer_norm_eps: f32,
    rope_theta: f32 = 10_000.0,
    image_mean: [3]f32,
    image_std: [3]f32,
    deepstack_layers: [64]usize = @as([64]usize, @splat(0)),
    deepstack_len: usize = 0,

    fn headDim(self: Config) usize {
        return self.vision_hidden / self.head_count;
    }

    fn mergedHidden(self: Config) usize {
        return self.vision_hidden * self.spatial_merge * self.spatial_merge;
    }
};

/// Request-scoped projector weights with stable tensor identities. Dynamic
/// Metal slots key prepared weights by their backing tensor; freeing each
/// short-lived wrapper after an op allowed allocator address reuse to alias a
/// later vision layer onto stale weights. Retaining and reusing every named
/// tensor for the whole multi-image request makes those identities unique,
/// then retires transient slots before their wrappers die. Integrated Metal
/// slots may instead retain their provider-cache-owned backing for the epoch.
/// Immutable CPU weights owned by the loaded decoder session. Request
/// tensors borrow these buffers for the lifetime of their session lease.
pub const SharedGgufWeights = struct {
    const Native = @import("../ops/native_compute.zig");
    const QuantizedStorage = @import("../models/weight_source.zig").QuantizedStorage;
    const Metal = metal_compute_mod.MetalCompute;
    const MetalValue = if (build_options.enable_metal) union(enum) {
        dense: @import("../backends/metal_tensor.zig").MetalTensor,
        quantized: QuantizedStorage,
    } else void;
    const Entry = struct {
        allocator: std.mem.Allocator,
        storage: Native.RetainedHostF32 = undefined,
        metal: ?MetalValue = null,
        values: []f32 = &.{},
        identity: u64,
        shape: [2]i64,
        rank: usize,

        fn destroy(storage: *Native.RetainedHostF32, _: Cleanup) void {
            const entry: *Entry = @fieldParentPtr("storage", storage);
            entry.allocator.free(entry.values);
            entry.allocator.destroy(entry);
        }

        fn deinit(self: *Entry, current: Cleanup) void {
            if (comptime build_options.enable_metal) {
                if (self.metal) |*metal| {
                    switch (metal.*) {
                        .dense => |*tensor| tensor.deinitWithCleanup(current),
                        .quantized => |*quant| quant.deinit(),
                    }
                    self.allocator.destroy(self);
                    return;
                }
            }
            self.storage.release(current);
        }

        fn load(allocator: std.mem.Allocator, store: *tensor_store_mod.GgufStore, tensor: gguf_format.TensorInfo, shape: Shape, metal: ?*const ComputeBackend) !*Entry {
            const entry = try allocator.create(Entry);
            errdefer allocator.destroy(entry);
            entry.* = .{
                .allocator = allocator,
                .identity = @import("../execution/source_identity.zig").next(),
                .shape = .{ shape.rows, shape.columns },
                .rank = if (shape.columns == 0) 1 else 2,
            };
            if (comptime build_options.enable_metal) if (metal != null and useMetalQuantized(tensor, shape)) {
                var info = try store.tensorStore().describeTensor(allocator, tensor.name);
                defer info.deinit(allocator);
                var storage = (try store.tensorStore().loadQuantizedStorageRef(&info)) orelse return error.InvalidGgufProjector;
                errdefer storage.deinit();
                storage.raw_bytes = try allocator.dupe(u8, storage.raw_bytes);
                storage.raw_owned = true;
                storage.raw_mmap_backed = false;
                storage.raw_mmap_source_bytes = null;
                entry.metal = .{ .quantized = storage };
                return entry;
            };
            var loaded = try projector_common.loadTensorF32(store, tensor.name);
            defer loaded.deinit();
            const transpose = shape.linear and loaded.shape[0] != shape.rows;
            var prepared: ?[]f32 = null;
            errdefer if (prepared) |values| allocator.free(values);
            if (transpose) {
                const rows: usize = @intCast(shape.rows);
                const columns: usize = @intCast(shape.columns);
                const values = try allocator.alloc(f32, loaded.data.len);
                prepared = values;
                for (0..rows) |row| for (0..columns) |column| {
                    values[row * columns + column] = loaded.data[column * rows + row];
                };
            }
            const source = prepared orelse loaded.data;
            if (comptime build_options.enable_metal) if (metal) |cb| {
                if (usesDeviceMatrix(tensor.name, shape)) {
                    entry.metal = .{ .dense = try Metal.uploadSessionProjectorMatrix(cb, source, entry.shape) };
                    if (prepared) |values| allocator.free(values);
                    return entry;
                }
            };
            if (prepared == null) prepared = try allocator.dupe(f32, source);
            entry.values = prepared.?;
            try entry.storage.init(allocator, entry.values, entry.shape[0..entry.rank], Entry.destroy);
            return entry;
        }

        fn bind(self: *Entry, cb: *const ComputeBackend) !CT {
            const shape = self.shape[0..self.rank];
            if (comptime build_options.enable_metal) {
                if (cb.kind() == .metal) {
                    if (self.metal) |*metal| return switch (metal.*) {
                        .dense => |*tensor| Metal.bindSessionProjectorDense(cb, tensor, self.identity),
                        .quantized => |*quant| Metal.bindSessionProjectorHost(cb, &.{}, shape, quant, self.identity),
                    };
                    return Metal.bindSessionProjectorHost(cb, self.values, shape, null, self.identity);
                }
                if (self.metal != null) return error.UnsupportedBackend;
            }
            return self.storage.bind(cb, shape);
        }
    };

    allocator: std.mem.Allocator,
    config: Config,
    weights: std.StringHashMapUnmanaged(*Entry) = .empty,
    request_host_scratch: usize = 0,

    pub fn load(allocator: std.mem.Allocator, path: []const u8, decoder: *const gpt_config.Config) !SharedGgufWeights {
        return loadForBackend(allocator, path, decoder, null);
    }

    pub fn loadForBackend(allocator: std.mem.Allocator, path: []const u8, decoder: *const gpt_config.Config, metal: ?*const ComputeBackend) !SharedGgufWeights {
        const store = try tensor_store_mod.GgufStore.initAbsolute(allocator, path);
        defer store.tensorStore().deinit();
        const config = try parseClipConfig(&store.parsed, if (decoder.isQwen35()) decoder else null);
        if (config.text_hidden != decoder.hidden_size) return error.InvalidGgufProjector;
        var result = SharedGgufWeights{
            .allocator = allocator,
            .config = config,
            .request_host_scratch = if (metal != null) (try footprint(allocator, &store.parsed, true)).slot_staging else 0,
        };
        errdefer result.deinit(.{ .outside_execution = true });
        for (store.parsed.tensors) |tensor| {
            const shape = result.shapeFor(tensor.name) orelse continue;
            if (metal) |cb| try cb.checkExecutionControl();
            if (result.weights.contains(tensor.name)) return error.InvalidProjectorContract;
            const key = try allocator.dupe(u8, tensor.name);
            errdefer allocator.free(key);
            const entry = try Entry.load(allocator, store, tensor, shape, metal);
            errdefer entry.deinit(.{ .outside_execution = true });
            try result.weights.putNoClobber(allocator, key, entry);
        }
        return result;
    }

    fn useMetalQuantized(tensor: gguf_format.TensorInfo, shape: Shape) bool {
        if (comptime !build_options.enable_metal) return false;
        return shape.linear and tensor.tensor_type.isQuantized() and tensor.dimensions.len == 2 and
            tensor.dimensions[0] == @as(u64, @intCast(shape.columns)) and tensor.dimensions[1] == @as(u64, @intCast(shape.rows)) and
            @import("../backends/metal_runtime.zig").isMetalNativeSupported(tensor.tensor_type);
    }

    fn usesDeviceMatrix(name: []const u8, shape: Shape) bool {
        return shape.columns != 0 and !std.mem.eql(u8, name, "v.position_embd.weight");
    }

    pub const Footprint = struct {
        host_resident: usize = 0,
        backend_resident: usize = 0,
        host_staging: usize = 0,
        slot_staging: usize = 0,
    };

    /// The load planner calls this on metadata before the model lease exists.
    /// Metal charges its packed source and its eventual prepared device weight.
    pub fn footprint(allocator: std.mem.Allocator, file: *const gguf_format.File, metal: bool) !Footprint {
        const add = std.math.add;
        const mul = std.math.mul;
        const classifier: ?SharedGgufWeights = if (metal) .{ .allocator = allocator, .config = try parseConfig(file) } else null;
        var report: Footprint = .{};
        for (file.tensors) |tensor| {
            const elements = @import("../gguf/tensor_types.zig").elementCount(tensor.dimensions) orelse return error.ResourceLimitExceeded;
            const count = std.math.cast(usize, elements) orelse return error.ResourceLimitExceeded;
            const expanded = mul(usize, count, @sizeOf(f32)) catch return error.ResourceLimitExceeded;
            if (classifier) |adapter| {
                const shape = adapter.shapeFor(tensor.name) orelse continue;
                const bias_bytes = mul(usize, @intCast(shape.rows), @sizeOf(f32)) catch return error.ResourceLimitExceeded;
                if (useMetalQuantized(tensor, shape)) {
                    const raw_size = @import("../gguf/tensor_types.zig").byteLen(tensor.tensor_type, tensor.dimensions) orelse return error.ResourceLimitExceeded;
                    const raw = std.math.cast(usize, raw_size) orelse return error.ResourceLimitExceeded;
                    // A prepared slot may own a packed copy, a dense
                    // fallback, and its own host and device bias.
                    const host = add(usize, mul(usize, raw, 2) catch return error.ResourceLimitExceeded, bias_bytes) catch return error.ResourceLimitExceeded;
                    const device = add(usize, add(usize, raw, expanded) catch return error.ResourceLimitExceeded, bias_bytes) catch return error.ResourceLimitExceeded;
                    report.host_resident = add(usize, report.host_resident, host) catch return error.ResourceLimitExceeded;
                    report.backend_resident = add(usize, report.backend_resident, device) catch return error.ResourceLimitExceeded;
                    report.slot_staging = @max(report.slot_staging, mul(usize, expanded, 2) catch return error.ResourceLimitExceeded);
                    continue;
                }
                if (usesDeviceMatrix(tensor.name, shape)) {
                    const device = add(usize, mul(usize, expanded, 2) catch return error.ResourceLimitExceeded, bias_bytes) catch return error.ResourceLimitExceeded;
                    report.backend_resident = add(usize, report.backend_resident, device) catch return error.ResourceLimitExceeded;
                    report.host_resident = add(usize, report.host_resident, bias_bytes) catch return error.ResourceLimitExceeded;
                    report.host_staging = @max(report.host_staging, mul(usize, expanded, 2) catch return error.ResourceLimitExceeded);
                    continue;
                }
            }
            report.host_resident = add(usize, report.host_resident, expanded) catch return error.ResourceLimitExceeded;
            report.host_staging = @max(report.host_staging, expanded);
        }
        return report;
    }

    const Shape = struct { rows: i32, columns: i32 = 0, linear: bool = false };

    fn shapeFor(self: *const SharedGgufWeights, name: []const u8) ?Shape {
        const cfg = self.config;
        const hidden: i32 = @intCast(cfg.vision_hidden);
        const intermediate: i32 = @intCast(cfg.intermediate);
        const merged: i32 = @intCast(cfg.mergedHidden());
        const text: i32 = @intCast(cfg.text_hidden);
        if (std.mem.eql(u8, name, "v.patch_embd.weight") or std.mem.eql(u8, name, "v.patch_embd.weight.1"))
            return .{ .rows = hidden, .columns = @intCast(3 * cfg.patch_size * cfg.patch_size) };
        if (std.mem.eql(u8, name, "v.position_embd.weight"))
            return .{ .rows = @intCast((cfg.image_size / cfg.patch_size) * (cfg.image_size / cfg.patch_size)), .columns = hidden };
        if (std.mem.eql(u8, name, "v.patch_embd.bias") or std.mem.eql(u8, name, "v.post_ln.weight") or std.mem.eql(u8, name, "v.post_ln.bias"))
            return .{ .rows = hidden };
        if (std.mem.eql(u8, name, "mm.0.weight")) return .{ .rows = merged, .columns = merged, .linear = true };
        if (std.mem.eql(u8, name, "mm.2.weight")) return .{ .rows = text, .columns = merged, .linear = true };
        if (std.mem.eql(u8, name, "mm.0.bias")) return .{ .rows = merged };
        if (std.mem.eql(u8, name, "mm.2.bias")) return .{ .rows = text };
        const deepstack = std.mem.startsWith(u8, name, "v.deepstack.");
        const prefix: []const u8 = if (deepstack) "v.deepstack." else "v.blk.";
        if (!std.mem.startsWith(u8, name, prefix)) return null;
        const layer_name = name[prefix.len..];
        const dot = std.mem.indexOfScalar(u8, layer_name, '.') orelse return null;
        const layer = std.fmt.parseInt(usize, layer_name[0..dot], 10) catch return null;
        if (layer >= cfg.block_count) return null;
        const component = layer_name[dot + 1 ..];
        if (deepstack) {
            if (std.mem.indexOfScalar(usize, cfg.deepstack_layers[0..cfg.deepstack_len], layer) == null) return null;
            if (std.mem.eql(u8, component, "fc1.weight")) return .{ .rows = merged, .columns = merged, .linear = true };
            if (std.mem.eql(u8, component, "fc2.weight")) return .{ .rows = text, .columns = merged, .linear = true };
            if (std.mem.eql(u8, component, "fc2.bias")) return .{ .rows = text };
            if (std.mem.eql(u8, component, "norm.weight") or std.mem.eql(u8, component, "norm.bias") or std.mem.eql(u8, component, "fc1.bias"))
                return .{ .rows = merged };
            return null;
        }
        const specs = .{
            .{ "ln1.weight", Shape{ .rows = hidden } },
            .{ "ln1.bias", Shape{ .rows = hidden } },
            .{ "ln2.weight", Shape{ .rows = hidden } },
            .{ "ln2.bias", Shape{ .rows = hidden } },
            .{ "attn_qkv.weight", Shape{ .rows = 3 * hidden, .columns = hidden, .linear = true } },
            .{ "attn_qkv.bias", Shape{ .rows = 3 * hidden } },
            .{ "attn_out.weight", Shape{ .rows = hidden, .columns = hidden, .linear = true } },
            .{ "attn_out.bias", Shape{ .rows = hidden } },
            .{ "ffn_up.weight", Shape{ .rows = intermediate, .columns = hidden, .linear = true } },
            .{ "ffn_up.bias", Shape{ .rows = intermediate } },
            .{ "ffn_down.weight", Shape{ .rows = hidden, .columns = intermediate, .linear = true } },
            .{ "ffn_down.bias", Shape{ .rows = hidden } },
        };
        inline for (specs) |spec| if (std.mem.eql(u8, component, spec[0])) return spec[1];
        return null;
    }

    pub fn deinit(self: *SharedGgufWeights, current: Cleanup) void {
        var entries = self.weights.iterator();
        while (entries.next()) |entry| {
            self.allocator.free(entry.key_ptr.*);
            entry.value_ptr.*.deinit(current);
        }
        self.weights.deinit(self.allocator);
        self.* = undefined;
    }

    fn bind(self: *const SharedGgufWeights, cb: *const ComputeBackend, name: []const u8) !CT {
        const entry = self.weights.get(name) orelse return error.MissingWeight;
        return entry.bind(cb);
    }

    pub fn encode(self: *const SharedGgufWeights, cb: *const ComputeBackend, allocator: std.mem.Allocator, images: []const []const u8, limits: Limits, collect_preprocess_evidence: bool) !ProjectedImages {
        var weights = WeightCache{ .allocator = allocator, .cb = cb, .source = .{ .shared_gguf = self } };
        defer weights.deinit();
        return encodeProjectedImagesFromWeightsQualified(cb, allocator, &weights, self.config, images, limits, collect_preprocess_evidence);
    }
};

test "LightOnOCR3 shared GGUF projector reuses immutable weights and preserves vision output" {
    const dir = platform.env.getenv("ANTFLY_TEST_LIGHTONOCR3_GGUF_DIR") orelse return error.SkipZigTest;
    const a = std.testing.allocator;
    const Native = @import("../ops/native_compute.zig");
    const config = try gpt_config.parseConfig(a, @embedFile("../models/testdata/lightonocr3/config.json"));
    const path = try std.fs.path.join(a, &.{ dir, "mmproj.gguf" });
    defer a.free(path);
    var shared = try SharedGgufWeights.load(a, path, &config);
    defer shared.deinit(.{ .outside_execution = true });
    var store = Native.WeightStore{ .allocator = a, .resident_weights = .empty, .lazy_weights = .empty };
    var first_compute = Native.NativeCompute.init(a, &store, null);
    defer first_compute.deinit();
    var second_compute = Native.NativeCompute.init(a, &store, null);
    defer second_compute.deinit();
    const first = first_compute.computeBackend();
    const second = second_compute.computeBackend();
    {
        const left = try shared.bind(&first, "v.blk.0.attn_qkv.weight");
        defer first.free(left);
        const right = try shared.bind(&second, "v.blk.0.attn_qkv.weight");
        defer second.free(right);
        try std.testing.expectEqual(left, right);
        try std.testing.expect((try second.hostFloat32Write(right)) == null);
    }
    const images: []const []const u8 = &.{@embedFile("../models/testdata/lightonocr3/invoice.png")};
    const limits = Limits{ .min_merged_tokens = 4, .max_merged_tokens = 16 };
    var legacy = try encodeProjectedImagesQualified(&first, a, path, images, limits, false, &config);
    defer legacy.deinit();
    var projected = try shared.encode(&second, a, images, limits, false);
    defer projected.deinit();
    try std.testing.expectEqualSlices(usize, legacy.tokens_per_image, projected.tokens_per_image);
    try std.testing.expectEqualSlices(f32, legacy.embeddings, projected.embeddings);
}

test "Qwen3-VL external CPU projector publishes DeepStack without reopening the artifact" {
    const path = platform.env.getenv("ANTFLY_TEST_QWEN3VL_PROJECTOR_GGUF") orelse return error.SkipZigTest;
    const a = std.testing.allocator;
    const Native = @import("../ops/native_compute.zig");
    var store = Native.WeightStore{ .allocator = a, .resident_weights = .empty, .lazy_weights = .empty };
    var compute = Native.NativeCompute.init(a, &store, null);
    defer compute.deinit();
    var cb = compute.computeBackend();
    const images: []const []const u8 = &.{@embedFile("../models/testdata/lightonocr3/invoice.png")};
    const limits = Limits{ .min_merged_tokens = 4, .max_merged_tokens = 16 };
    var legacy = try encodeProjectedImages(&cb, a, path, images, limits);
    defer legacy.deinit();
    var shared = try SharedGgufWeights.load(a, path, &.{ .family = .qwen3_vl, .hidden_size = @intCast(legacy.hidden_size) });
    defer shared.deinit(.{ .outside_execution = true });
    cb.session_projector = &shared;
    var projected = try encodeProjectedImages(&cb, a, "/unavailable-projector.gguf", images, limits);
    defer projected.deinit();
    try std.testing.expect(projected.deepstack_layer_count > 0);
    try std.testing.expectEqualSlices(usize, legacy.tokens_per_image, projected.tokens_per_image);
    try std.testing.expectEqualSlices(f32, legacy.embeddings, projected.embeddings);
    try std.testing.expectEqualSlices(f32, legacy.deepstack_embeddings, projected.deepstack_embeddings);
}

test "Qwen3-VL external Metal projector reuses packed weights and dense device buffers" {
    if (comptime !build_options.enable_metal) return error.SkipZigTest;
    const path = platform.env.getenv("ANTFLY_TEST_QWEN3VL_PROJECTOR_GGUF") orelse return error.SkipZigTest;
    if (!@import("../backends/metal_runtime.zig").metalDeviceAvailable()) return error.SkipZigTest;
    const a = std.testing.allocator;
    const factory = @import("../backends/compute_factory.zig");
    var store: @import("../ops/gpu_hosted_store.zig").WeightStore = .{ .allocator = a, .prefix = "", .lazy_weights = .empty };
    defer factory.closeMetalWeights(a, &store);
    const images: []const []const u8 = &.{@embedFile("../models/testdata/lightonocr3/invoice.png")};
    const limits = Limits{ .min_merged_tokens = 4, .max_merged_tokens = 16 };
    var legacy: ProjectedImages = undefined;
    var shared: SharedGgufWeights = undefined;
    {
        var first = try factory.createMetal(a, &store, null, std.testing.io, .{}, .{});
        defer first.deinitWithCleanup(.{ .outside_execution = true });
        legacy = try encodeProjectedImages(&first, a, path, images, limits);
        errdefer legacy.deinit();
        shared = try SharedGgufWeights.loadForBackend(a, path, &.{ .family = .qwen3_vl, .hidden_size = @intCast(legacy.hidden_size) }, &first);
    }
    defer legacy.deinit();
    defer shared.deinit(.{ .outside_execution = true });
    var request = try factory.createMetal(a, &store, null, std.testing.io, .{}, .{});
    defer request.deinitWithCleanup(.{ .outside_execution = true });
    request.session_projector = &shared;
    var quantized: usize = 0;
    var device: usize = 0;
    var entries = shared.weights.valueIterator();
    while (entries.next()) |entry| {
        if (entry.*.metal) |storage| switch (storage) {
            .quantized => quantized += 1,
            .dense => device += 1,
        };
    }
    try std.testing.expect(quantized > 0 and device > 0);
    var projected = try encodeProjectedImages(&request, a, "/unavailable-projector.gguf", images, limits);
    defer projected.deinit();
    try std.testing.expectEqualSlices(usize, legacy.tokens_per_image, projected.tokens_per_image);
    try std.testing.expectEqual(legacy.deepstack_layer_count, projected.deepstack_layer_count);
    for ([_][2][]const f32{ .{ legacy.embeddings, projected.embeddings }, .{ legacy.deepstack_embeddings, projected.deepstack_embeddings } }) |pair| {
        try std.testing.expectEqual(pair[0].len, pair[1].len);
        for (pair[0], pair[1]) |expected, actual| try std.testing.expectApproxEqAbs(expected, actual, 0.005);
    }
}

/// Read-only, request-local substitutes for named resident projections.
/// The caller retains ownership throughout the complete tower forward.
pub const ProjectionWeights = std.StringHashMapUnmanaged(CT);

const WeightCache = struct {
    // Bare Qwen3_5Model checkpoints omit the generation wrapper's model prefix.
    fn residentKey(self: *const WeightCache, name: []const u8) []const u8 {
        const bare = self.source.resident.bare_visual and std.mem.startsWith(u8, name, "model.visual.");
        return if (bare) name["model.".len..] else name;
    }

    fn residentWeight(self: *WeightCache, name: []const u8) !CT {
        return self.cb.getWeight(self.residentKey(name));
    }

    const Source = union(enum) {
        gguf: *tensor_store_mod.GgufStore,
        shared_gguf: *const SharedGgufWeights,
        resident: Config,
    };

    allocator: std.mem.Allocator,
    cb: *const ComputeBackend,
    source: Source,
    projections: ?*const ProjectionWeights = null,
    substituted: std.StringHashMapUnmanaged(void) = .empty,
    tensors: std.StringHashMapUnmanaged(CT) = .empty,
    resident_patch_f32: ?[]f32 = null,
    position_f32: ?[]f32 = null,

    fn initGguf(
        allocator: std.mem.Allocator,
        cb: *const ComputeBackend,
        store: *tensor_store_mod.GgufStore,
    ) WeightCache {
        return .{ .allocator = allocator, .cb = cb, .source = .{ .gguf = store } };
    }

    fn initResident(
        allocator: std.mem.Allocator,
        cb: *const ComputeBackend,
        config: Config,
    ) WeightCache {
        return .{ .allocator = allocator, .cb = cb, .source = .{ .resident = config } };
    }

    pub fn deinit(self: *WeightCache) void {
        var value_it = self.tensors.valueIterator();
        while (value_it.next()) |tensor| {
            self.cb.freeProjectionInput(tensor.*, .provider_backing);
        }
        var key_it = self.tensors.keyIterator();
        while (key_it.next()) |key| self.allocator.free(key.*);
        self.tensors.deinit(self.allocator);
        self.substituted.deinit(self.allocator);
        if (self.resident_patch_f32) |values| self.allocator.free(values);
        if (self.position_f32) |values| self.allocator.free(values);
    }

    fn insert(self: *WeightCache, key: []const u8, tensor: CT) !CT {
        const owned_key = try self.allocator.dupe(u8, key);
        errdefer self.allocator.free(owned_key);
        try self.tensors.putNoClobber(self.allocator, owned_key, tensor);
        return tensor;
    }

    fn weight(self: *WeightCache, name: []const u8) !CT {
        try self.cb.checkExecutionControl();
        const key = try std.fmt.allocPrint(self.allocator, "weight:{s}", .{name});
        defer self.allocator.free(key);
        if (self.tensors.get(key)) |tensor| return tensor;
        const tensor = switch (self.source) {
            .gguf => |store| try projector_common.loadWeightCt(self.cb, self.allocator, store, name),
            .shared_gguf => |shared| try shared.bind(self.cb, name),
            .resident => |cfg| blk: {
                const resident_name = try residentWeightNameAlloc(self.allocator, cfg, name);
                defer self.allocator.free(resident_name);
                break :blk try self.residentWeight(resident_name);
            },
        };
        errdefer self.cb.free(tensor);
        return self.insert(key, tensor);
    }

    fn linear(self: *WeightCache, name: []const u8, in_dim: usize, out_dim: usize) !CT {
        if (self.source == .shared_gguf) return self.weight(name);
        try self.cb.checkExecutionControl();
        const key = try std.fmt.allocPrint(self.allocator, "linear:{d}:{d}:{s}", .{ in_dim, out_dim, name });
        defer self.allocator.free(key);
        if (self.tensors.get(key)) |tensor| return tensor;
        switch (self.source) {
            .resident => |cfg| {
                const resident_name = try residentWeightNameAlloc(self.allocator, cfg, name);
                defer self.allocator.free(resident_name);
                if (self.projections) |weights| {
                    if (weights.getEntry(self.residentKey(resident_name))) |entry| {
                        // A rejected fast path may ask twice. Borrow the stable
                        // key from the caller and count each substitution once.
                        try self.substituted.put(self.allocator, entry.key_ptr.*, {});
                        return entry.value_ptr.*;
                    }
                }
                const tensor = try self.residentWeight(resident_name);
                errdefer self.cb.free(tensor);
                return self.insert(key, tensor);
            },
            .gguf => {},
            .shared_gguf => unreachable,
        }
        const store = switch (self.source) {
            .gguf => |value| value,
            .resident, .shared_gguf => unreachable,
        };
        if (self.cb.kind() == .metal) {
            var tensor_ref = try store.tensorStore().describeTensor(self.allocator, name);
            defer tensor_ref.deinit(self.allocator);
            if (tensor_ref.quantized) {
                if (try store.tensorStore().loadQuantizedStorageRef(&tensor_ref)) |storage_value| {
                    var storage = storage_value;
                    const shape_matches = storage.shape.len == 2 and
                        storage.shape[0] == @as(i64, @intCast(out_dim)) and
                        storage.shape[1] == @as(i64, @intCast(in_dim));
                    if (shape_matches) {
                        // takeQuantizedStorage consumes storage on every
                        // outcome. Unsupported IQ-family formats still have a
                        // valid host-dequantized path below, so only propagate
                        // genuine upload/allocation failures.
                        const maybe_tensor: ?CT = metal_compute_mod.MetalCompute.takeQuantizedStorage(self.cb, storage) catch |err| fallback: {
                            if (@as(anyerror, err) == error.UnsupportedTensorType) break :fallback null;
                            return err;
                        };
                        if (maybe_tensor) |tensor| {
                            errdefer self.cb.free(tensor);
                            return self.insert(key, tensor);
                        }
                    }
                    if (!shape_matches) storage.deinit();
                }
            }
        }
        const tensor = try projector_common.loadLinearWeightCt(
            self.cb,
            self.allocator,
            store,
            name,
            in_dim,
            out_dim,
        );
        errdefer self.cb.free(tensor);
        return self.insert(key, tensor);
    }

    fn patch(self: *WeightCache, name: []const u8, cfg: Config) !CT {
        if (self.source == .shared_gguf) return self.weight(name);
        const key = try std.fmt.allocPrint(self.allocator, "patch:{s}", .{name});
        defer self.allocator.free(key);
        if (self.tensors.get(key)) |tensor| return tensor;
        switch (self.source) {
            .resident => {
                const full = if (self.resident_patch_f32) |values|
                    values
                else blk: {
                    const source = try self.residentWeight("model.visual.patch_embed.proj.weight");
                    defer self.cb.free(source);
                    const values = try self.cb.toFloat32(source, self.allocator);
                    self.resident_patch_f32 = values;
                    break :blk values;
                };
                const patch_area = try std.math.mul(usize, cfg.patch_size, cfg.patch_size);
                const patch_dim = try std.math.mul(usize, 3, patch_area);
                const expected = try std.math.mul(usize, try std.math.mul(usize, cfg.vision_hidden, patch_dim), 2);
                if (full.len != expected) return error.InvalidTensorShape;
                const temporal_index: usize = if (std.mem.endsWith(u8, name, ".weight.1")) 1 else 0;
                const values = try self.allocator.alloc(f32, cfg.vision_hidden * patch_dim);
                defer self.allocator.free(values);
                for (0..cfg.vision_hidden) |out| {
                    for (0..3) |channel| {
                        for (0..patch_area) |pixel| {
                            const dst = out * patch_dim + channel * patch_area + pixel;
                            const src = ((((out * 3 + channel) * 2 + temporal_index) * patch_area) + pixel);
                            values[dst] = full[src];
                        }
                    }
                }
                const shape = [_]i32{ @intCast(cfg.vision_hidden), @intCast(patch_dim) };
                const tensor = try self.cb.fromFloat32Shape(values, &shape);
                errdefer self.cb.free(tensor);
                return self.insert(key, tensor);
            },
            .gguf => {},
            .shared_gguf => unreachable,
        }
        const store = switch (self.source) {
            .gguf => |value| value,
            .resident, .shared_gguf => unreachable,
        };
        const tensor = try loadPatchWeight(self.cb, store, name, cfg);
        errdefer self.cb.free(tensor);
        return self.insert(key, tensor);
    }

    /// The integrated safetensors checkpoint stores Conv3D patch weights as
    /// native BF16 [O, C, T=2, H, W].  CUDA can consume that flattened tensor
    /// directly with cuBLASLt when the still-image patch row is duplicated in
    /// the same C,T,H,W order.  Keeping this wrapper resident avoids the old
    /// per-request BF16->host-F32 download, two F32 uploads, and two scalar
    /// dense projections.
    fn fullResidentPatch(self: *WeightCache) !?CT {
        switch (self.source) {
            .gguf, .shared_gguf => return null,
            .resident => {},
        }
        const key = "patch:resident-full-bf16";
        if (self.tensors.get(key)) |tensor| return tensor;
        const tensor = try self.residentWeight("model.visual.patch_embed.proj.weight");
        errdefer self.cb.free(tensor);
        return try self.insert(key, tensor);
    }

    fn positionValues(self: *WeightCache, cfg: Config) ![]const f32 {
        if (self.source == .shared_gguf) {
            const entry = self.source.shared_gguf.weights.get("v.position_embd.weight") orelse return error.MissingWeight;
            return entry.values;
        }
        if (self.position_f32) |values| return values;
        const values = switch (self.source) {
            .gguf => |store| blk: {
                var loaded = try projector_common.loadTensorF32(store, "v.position_embd.weight");
                defer loaded.deinit();
                break :blk try self.allocator.dupe(f32, loaded.data);
            },
            .resident => blk: {
                const tensor = try self.weight("v.position_embd.weight");
                break :blk try self.cb.toFloat32(tensor, self.allocator);
            },
            .shared_gguf => unreachable,
        };
        const side = cfg.image_size / cfg.patch_size;
        const expected = try std.math.mul(usize, try std.math.mul(usize, side, side), cfg.vision_hidden);
        if (values.len != expected) {
            self.allocator.free(values);
            return error.InvalidPositionEmbeddingShape;
        }
        self.position_f32 = values;
        return values;
    }
};

fn residentWeightNameAlloc(allocator: std.mem.Allocator, cfg: Config, name: []const u8) ![]u8 {
    if (std.mem.eql(u8, name, "v.patch_embd.bias"))
        return allocator.dupe(u8, "model.visual.patch_embed.proj.bias");
    if (std.mem.eql(u8, name, "v.position_embd.weight"))
        return allocator.dupe(u8, "model.visual.pos_embed.weight");
    if (std.mem.startsWith(u8, name, "v.post_ln."))
        return std.fmt.allocPrint(allocator, "model.visual.merger.norm.{s}", .{name["v.post_ln.".len..]});
    if (std.mem.startsWith(u8, name, "mm.0."))
        return std.fmt.allocPrint(allocator, "model.visual.merger.linear_fc1.{s}", .{name["mm.0.".len..]});
    if (std.mem.startsWith(u8, name, "mm.2."))
        return std.fmt.allocPrint(allocator, "model.visual.merger.linear_fc2.{s}", .{name["mm.2.".len..]});

    const block_prefix = "v.blk.";
    if (std.mem.startsWith(u8, name, block_prefix)) {
        const rest = name[block_prefix.len..];
        const dot = std.mem.indexOfScalar(u8, rest, '.') orelse return error.WeightNotFound;
        const layer = try std.fmt.parseInt(usize, rest[0..dot], 10);
        if (layer >= cfg.block_count) return error.WeightNotFound;
        const component = rest[dot + 1 ..];
        const mappings = [_]struct { logical: []const u8, resident: []const u8 }{
            .{ .logical = "ln1.", .resident = "norm1." },
            .{ .logical = "ln2.", .resident = "norm2." },
            .{ .logical = "attn_qkv.", .resident = "attn.qkv." },
            .{ .logical = "attn_out.", .resident = "attn.proj." },
            .{ .logical = "ffn_up.", .resident = "mlp.linear_fc1." },
            .{ .logical = "ffn_down.", .resident = "mlp.linear_fc2." },
        };
        for (mappings) |mapping| {
            if (std.mem.startsWith(u8, component, mapping.logical)) {
                return std.fmt.allocPrint(
                    allocator,
                    "model.visual.blocks.{d}.{s}{s}",
                    .{ layer, mapping.resident, component[mapping.logical.len..] },
                );
            }
        }
        return error.WeightNotFound;
    }

    const deepstack_prefix = "v.deepstack.";
    if (std.mem.startsWith(u8, name, deepstack_prefix)) {
        const rest = name[deepstack_prefix.len..];
        const dot = std.mem.indexOfScalar(u8, rest, '.') orelse return error.WeightNotFound;
        const layer = try std.fmt.parseInt(usize, rest[0..dot], 10);
        var tap: ?usize = null;
        for (cfg.deepstack_layers[0..cfg.deepstack_len], 0..) |candidate, index| {
            if (candidate == layer) {
                tap = index;
                break;
            }
        }
        const tap_index = tap orelse return error.WeightNotFound;
        const component = rest[dot + 1 ..];
        const mappings = [_]struct { logical: []const u8, resident: []const u8 }{
            .{ .logical = "norm.", .resident = "norm." },
            .{ .logical = "fc1.", .resident = "linear_fc1." },
            .{ .logical = "fc2.", .resident = "linear_fc2." },
        };
        for (mappings) |mapping| {
            if (std.mem.startsWith(u8, component, mapping.logical)) {
                return std.fmt.allocPrint(
                    allocator,
                    "model.visual.deepstack_merger_list.{d}.{s}{s}",
                    .{ tap_index, mapping.resident, component[mapping.logical.len..] },
                );
            }
        }
    }
    return error.WeightNotFound;
}

pub const Geometry = struct {
    width: usize,
    height: usize,
    grid_x: usize,
    grid_y: usize,
    merged_x: usize,
    merged_y: usize,

    pub fn patchCount(self: Geometry) usize {
        return self.grid_x * self.grid_y;
    }

    pub fn tokenCount(self: Geometry) usize {
        return self.merged_x * self.merged_y;
    }
};

pub fn encodeProjectedImages(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    projector_path: []const u8,
    images: []const []const u8,
    limits: Limits,
) !ProjectedImages {
    return encodeProjectedImagesQualified(cb, allocator, projector_path, images, limits, false, null);
}

pub fn encodeProjectedImagesForQualification(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    projector_path: []const u8,
    images: []const []const u8,
    limits: Limits,
) !ProjectedImages {
    return encodeProjectedImagesQualified(cb, allocator, projector_path, images, limits, true, null);
}

pub fn encodeProjectedImagesQualified(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    projector_path: []const u8,
    images: []const []const u8,
    limits: Limits,
    collect_preprocess_evidence: bool,
    qwen35_config: ?*const gpt_config.Config,
) !ProjectedImages {
    try cb.checkExecutionControl();
    if (cb.session_projector) |shared|
        return shared.encode(cb, allocator, images, limits, collect_preprocess_evidence);
    var store = try tensor_store_mod.GgufStore.initAbsolute(allocator, projector_path);
    defer store.tensorStore().deinit();
    return encodeProjectedImagesFromStoreQualified(cb, allocator, store, images, limits, collect_preprocess_evidence, qwen35_config);
}

pub fn encodeProjectedImagesFromStore(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    store: *tensor_store_mod.GgufStore,
    images: []const []const u8,
    limits: Limits,
) !ProjectedImages {
    return encodeProjectedImagesFromStoreQualified(cb, allocator, store, images, limits, false, null);
}

fn encodeProjectedImagesFromStoreQualified(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    store: *tensor_store_mod.GgufStore,
    images: []const []const u8,
    limits: Limits,
    collect_preprocess_evidence: bool,
    qwen35_config: ?*const gpt_config.Config,
) !ProjectedImages {
    const cfg = try parseClipConfig(&store.parsed, qwen35_config);
    var weights = WeightCache.initGguf(allocator, cb, store);
    defer weights.deinit();
    return encodeProjectedImagesFromWeightsQualified(cb, allocator, &weights, cfg, images, limits, collect_preprocess_evidence);
}

/// Run the upstream integrated safetensors vision tower whose weights already
/// reside on the model compute backend. This is the BF16 counterpart of the
/// split GGUF projector path and deliberately shares the exact preprocessing,
/// M-RoPE, DeepStack, and decoder-injection graph.
/// The still-image patch embedding as two device products over the patch
/// rows, the first with the bias, then their sum: the host projection's
/// operations in the same order, so only the products' summation order
/// differs (the last bits of each value). The host pair of SGEMMs takes
/// about 14 ms for 8,320 patches of 768; this takes the upload and about
/// 2 ms of device time. `ANTFLY_QWEN35_VISION_DISABLE_DEVICE_PATCH_EMBED=1`
/// keeps the host projection and its rounding.
pub fn deviceTemporalPatchEnabled() bool {
    return !platform.env.getenvBool("ANTFLY_QWEN35_VISION_DISABLE_DEVICE_PATCH_EMBED") and !qwen3VlProfileEnabled() and
        platform.env.getenv("ANTFLY_QWEN3VL_QUALIFICATION_TRACE_LAYER") == null;
}

fn embedTemporalPatchOnDevice(cb: *const ComputeBackend, metal: *metal_compute_mod.MetalCompute, weight: temporal_patch.Weights, patches: []const f32, rows: usize, allocator: std.mem.Allocator) !?CT {
    if (comptime !build_options.enable_metal) return null;
    const k = weight.input_dim;
    const n = weight.output_dim;
    if (rows < 8 or k < 128 or n < 128 or patches.len != try admissionMul(rows, k)) return null;
    const input = (try metal_compute_mod.MetalCompute.importProjectedPatchRows(cb, patches, rows, k)) orelse return null;
    defer cb.free(input);
    const plane_shape = [_]i32{ @intCast(n), @intCast(k) };
    const first_plane = try metal.importResidentF32(weight.first, &plane_shape);
    defer cb.free(first_plane);
    const second_plane = try metal.importResidentF32(weight.second, &plane_shape);
    defer cb.free(second_plane);
    const bias_values = try allocator.alloc(f32, n);
    defer allocator.free(bias_values);
    for (bias_values, weight.bias) |*value, bits| value.* = @bitCast(@as(u32, bits) << 16);
    const bias = try metal.importResidentF32(bias_values, &.{@intCast(n)});
    defer cb.free(bias);
    const products = (try cb.dotGeneral2DMany(&.{ .allocator = allocator, .lhs = &.{ input, input }, .rhs = &.{ first_plane, second_plane }, .m = rows, .n = n, .k = k, .rhs_contract_axis = 1 })) orelse return null;
    defer allocator.free(products.outputs);
    defer for (products.outputs) |product| cb.free(product);
    const biased = try cb.add(products.outputs[0], bias);
    defer cb.free(biased);
    return try cb.add(biased, products.outputs[1]);
}

fn embedSpatialPatchRows(cb: *const ComputeBackend, weights: *WeightCache, cfg: Config, prepared: *const PreparedImage) !CT {
    const geometry = prepared.geometry;
    if (comptime build_options.enable_metal) if (weights.source == .resident and metal_compute_mod.MetalCompute.isCanonicalVTable(cb.vtable)) {
        const metal: *metal_compute_mod.MetalCompute = @ptrCast(@alignCast(cb.ptr));
        if (metal.data.prepared_temporal_patch) |owner| {
            const weight = owner.weights;
            const rows = geometry.patchCount();
            if (weight.output_dim != cfg.vision_hidden or weight.input_dim != cfg.patch_size * cfg.patch_size * 3) return error.InvalidPreparedImage;
            if (prepared.projected == null and deviceTemporalPatchEnabled()) {
                if (try embedTemporalPatchOnDevice(cb, metal, weight, prepared.patch_rows, rows, prepared.allocator)) |embedded| return embedded;
            }
            var on_gate: ?[]f32 = null;
            defer if (on_gate) |values| prepared.allocator.free(values);
            const projected: []const f32 = if (prepared.projected) |result| prepared_rows: {
                if (result.owner != weight.first.ptr or result.values.len != try admissionMul(rows, weight.output_dim)) return error.InvalidPreparedImage;
                break :prepared_rows result.values;
            } else prepared_rows: {
                // Direct projector and diagnostic callers still retain their spatial
                // rows. They consume the same weights and unchanged CPU arithmetic.
                on_gate = try prepared.projectRows(weight, cb);
                break :prepared_rows on_gate.?;
            };
            if (try metal_compute_mod.MetalCompute.importProjectedPatchRows(cb, projected, rows, weight.output_dim)) |imported| return imported;
            return cb.fromFloat32Shape(projected, &.{ @intCast(rows), @intCast(weight.output_dim) });
        }
    };
    if (prepared.projected != null) return error.InvalidPreparedImage;
    const patches = prepared.patch_rows;
    const bias = try weights.weight("v.patch_embd.bias");
    const patch_dim = cfg.patch_size * cfg.patch_size * 3;
    const full = if (comptime build_options.enable_cuda)
        if (cb.kind() == .cuda) try weights.fullResidentPatch() else null
    else
        null;
    if (full) |weight| {
        const input = try prepared.uploadCudaPatchRows(cb);
        defer cb.free(input);
        return cb.linear(input, weight, bias, geometry.patchCount(), patch_dim * 2, cfg.vision_hidden);
    }
    const input = try cb.fromBorrowedFloat32Shape(patches, &.{ @intCast(geometry.patchCount()), @intCast(patch_dim) });
    defer cb.free(input);
    const w0 = try weights.patch("v.patch_embd.weight", cfg);
    const w1 = try weights.patch("v.patch_embd.weight.1", cfg);
    const first = try cb.linear(input, w0, bias, geometry.patchCount(), patch_dim, cfg.vision_hidden);
    defer cb.free(first);
    const second = try cb.linearNoBias(input, w1, geometry.patchCount(), patch_dim, cfg.vision_hidden);
    defer cb.free(second);
    return cb.add(first, second);
}

/// CUDA groups independently admitted pages under the same byte limits. Metal
/// retains its existing qualified four-page submission envelope.
pub const resident_vision_batch_capacity: usize = 16;
pub fn maxResidentVisionBatchItems(backend: ops.BackendKind) usize {
    if (backend != .cuda) return 4;
    return if (platform.env.getenvBool("ANTFLY_LIGHTONOCR3_CUDA_WIDE_MICROBATCHES")) resident_vision_batch_capacity else 8;
}

/// Kernel geometry bounds are independent of the admission byte budget. CUDA
/// supports full pages, but the total packed row count must still fit every
/// vision-block kernel. Metal retains its qualified per-image envelope.
pub fn residentVisionBatchItemLimit(backend: ops.BackendKind, patches: usize) usize {
    if (patches == 0) return 0;
    return switch (backend) {
        .cuda => if (patches <= 16_384) @min(maxResidentVisionBatchItems(backend), 65_536 / patches) else 0,
        .metal => if (patches <= 4096) maxResidentVisionBatchItems(backend) else 0,
        else => 0,
    };
}

pub const ResidentBatchGeometry = struct { key: u64, max_items: usize };

pub fn residentBatchGeometryForShape(backend: ops.BackendKind, geometry: Geometry) !ResidentBatchGeometry {
    const patches = std.math.mul(usize, geometry.grid_x, geometry.grid_y) catch return error.UnsupportedBatchedVision;
    const max_items = residentVisionBatchItemLimit(backend, patches);
    if (max_items == 0 or geometry.width == 0 or geometry.height == 0 or geometry.width > std.math.maxInt(u32) or geometry.height > std.math.maxInt(u32)) return error.UnsupportedBatchedVision;
    return .{ .key = (@as(u64, @intCast(geometry.width)) << 32) | @as(u64, @intCast(geometry.height)), .max_items = max_items };
}

/// Exact resized geometry and backend capacity for independent-image batching.
pub fn residentBatchGeometry(backend: ops.BackendKind, config: gpt_config.Config, bytes: []const u8, limits: Limits) !ResidentBatchGeometry {
    try limits.validate();
    if (bytes.len == 0 or bytes.len > limits.max_encoded_image_bytes) return error.VisionAdmissionExceeded;
    return residentBatchGeometryForImage(backend, try configFromResidentModel(config), try image.inspectEncodedForInference(bytes, null), limits);
}

fn residentBatchGeometryForImage(backend: ops.BackendKind, cfg: Config, info: image.EncodedImageInfo, limits: Limits) !ResidentBatchGeometry {
    if (try admissionMul(info.width, info.height) > limits.max_decoded_pixels) return error.VisionAdmissionExceeded;
    return residentBatchGeometryForShape(backend, try targetGeometry(cfg, info.width, info.height, limits));
}

/// Caller admits the sum of the per-image working sets before invoking this
/// route. Every image occupies its own attention batch lane; positions reset
/// per image. The ordinary projector remains the singleton fallback.
/// Batch independently admitted pages. Host admission must remain additive
/// for every image; a serial multi-image host estimate is insufficient.
pub fn encodeProjectedImagesResidentBatched(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    config: gpt_config.Config,
    images: []const []const u8,
    limits: Limits,
) ![]ProjectedImages {
    return encodeProjectedImagesResidentBatchedWithPublication(cb, allocator, config, images, limits, null);
}

pub fn encodeProjectedImagesResidentBatchedWithPublication(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    config: gpt_config.Config,
    images: []const []const u8,
    limits: Limits,
    admissions: ?[]const ?FeaturePublicationAdmission,
) ![]ProjectedImages {
    if (admissions) |pages| if (pages.len != images.len) return error.InvalidTensorShape;
    try limits.validate();
    if (images.len == 0 or images.len > maxResidentVisionBatchItems(cb.kind()) or images.len > limits.max_images) return error.ImageLimitExceeded;
    const cfg = try configFromResidentModel(config);
    if (!cfg.is_qwen35 or cfg.deepstack_len != 0 or (cb.kind() != .metal and cb.kind() != .cuda)) return error.UnsupportedBatchedVision;
    const geometry = try residentBatchGeometry(cb.kind(), config, images[0], limits);
    if (images.len > geometry.max_items) return error.UnsupportedBatchedVision;
    for (images[1..]) |bytes| if ((try residentBatchGeometry(cb.kind(), config, bytes, limits)).key != geometry.key) return error.VisionBatchGeometryMismatch;
    const Check = struct {
        fn check(raw: ?*const anyopaque) !void {
            const backend: *const ComputeBackend = @ptrCast(@alignCast(raw.?));
            try backend.checkExecutionControl();
        }
    };
    var prepared: [resident_vision_batch_capacity]PreparedImage = undefined;
    var initialized: usize = 0;
    defer for (prepared[0..initialized]) |*value| value.deinit();
    var views: [resident_vision_batch_capacity]*const PreparedImage = undefined;
    for (images, 0..) |bytes, index| {
        prepared[index] = try prepareImageCpu(allocator, cfg, bytes, limits, .{ .context = cb, .check_fn = Check.check }, false);
        initialized += 1;
        views[index] = &prepared[index];
    }
    if (admissions) |pages| return encodePreparedProjectedImagesDeviceBatchedWithPublication(cb, allocator, config, views[0..images.len], limits, pages);
    return encodePreparedProjectedImagesResidentBatched(cb, allocator, config, views[0..images.len], limits);
}

/// Encode borrowed patches from independently admitted pages under one GPU gate.
pub fn encodePreparedProjectedImagesResidentBatched(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    config: gpt_config.Config,
    prepared_images: []const *const PreparedImage,
    limits: Limits,
) ![]ProjectedImages {
    return encodePreparedProjectedImagesResidentBatchedPolicy(false, cb, allocator, config, prepared_images, limits, null);
}

/// Compatibility entry for the real-checkpoint device qualification. Serving
/// uses WithPublication below so each page also owns its admitted storage.
/// The caller owns the model execution lane through publication and cleanup.
pub fn encodePreparedProjectedImagesDeviceBatched(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    config: gpt_config.Config,
    prepared_images: []const *const PreparedImage,
    limits: Limits,
) ![]ProjectedImages {
    if (cb.kind() != .cuda or cb.vtable.copyRows2D == null or cb.vtable.concatRows2D == null or
        cb.vtable.takeRows == null or cb.vtable.multiplyScalar == null) return error.UnsupportedBatchedVision;
    return encodePreparedProjectedImagesResidentBatchedPolicy(true, cb, allocator, config, prepared_images, limits, null);
}

/// Publish each page through its independently funded storage owner. Bind the
/// admissions only after the batch owns its current backend operation; queued
/// work must not retain a construction-time operation or retirement epoch.
pub fn encodePreparedProjectedImagesDeviceBatchedWithPublication(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    config: gpt_config.Config,
    prepared_images: []const *const PreparedImage,
    limits: Limits,
    admissions: []const ?FeaturePublicationAdmission,
) ![]ProjectedImages {
    if (admissions.len != prepared_images.len) return error.InvalidTensorShape;
    var any_device = false;
    for (admissions) |page| if (page) |admission| {
        try admission.validate(cb);
        any_device = true;
    };
    if (!any_device) return encodePreparedProjectedImagesResidentBatched(cb, allocator, config, prepared_images, limits);
    if ((cb.kind() != .cuda and cb.kind() != .metal) or cb.vtable.copyRows2D == null or cb.vtable.concatRows2D == null or
        cb.vtable.takeRows == null or cb.vtable.multiplyScalar == null) return error.UnsupportedBatchedVision;
    return encodePreparedProjectedImagesResidentBatchedPolicy(true, cb, allocator, config, prepared_images, limits, admissions);
}

fn encodePreparedProjectedImagesResidentBatchedPolicy(
    comptime device_features: bool,
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    config: gpt_config.Config,
    prepared_images: []const *const PreparedImage,
    limits: Limits,
    admissions: ?[]const ?FeaturePublicationAdmission,
) ![]ProjectedImages {
    const phase_timer = @import("antfly_platform").document_pipeline_metrics.start(.vision);
    defer phase_timer.finish();
    try limits.validate();
    if (prepared_images.len == 0 or prepared_images.len > maxResidentVisionBatchItems(cb.kind()) or prepared_images.len > limits.max_images) return error.ImageLimitExceeded;
    const cfg = try configFromResidentModel(config);
    if (!cfg.is_qwen35 or cfg.deepstack_len != 0 or (cb.kind() != .metal and cb.kind() != .cuda)) return error.UnsupportedBatchedVision;
    for (prepared_images) |prepared| {
        try prepared.validateFor(cfg, limits);
        if (!std.meta.eql(prepared.geometry, prepared_images[0].geometry)) return error.VisionBatchGeometryMismatch;
    }
    if (prepared_images.len > 1 and prepared_images.len > residentVisionBatchItemLimit(cb.kind(), prepared_images[0].geometry.patchCount())) return error.UnsupportedBatchedVision;
    const output = try allocator.alloc(ProjectedImages, prepared_images.len);
    var completed: usize = 0;
    errdefer {
        for (output[0..completed], 0..) |*item, index| {
            const page = if (admissions) |funded| funded[index] else null;
            item.deinitWithCleanup(if (page) |admitted| admitted.cleanup else .{});
        }
        allocator.free(output);
    }
    if (prepared_images.len == 1 and cb.kind() == .metal and admissions != null and admissions.?[0] != null) {
        output[0] = try encodePreparedProjectedImageResidentWithPublication(cb, allocator, config, prepared_images[0], limits, admissions.?[0].?);
        return output;
    }
    if (!device_features and prepared_images.len == 1) {
        output[0] = try encodePreparedProjectedImageResident(cb, allocator, config, prepared_images[0], limits);
        return output;
    }
    var weights = WeightCache.initResident(allocator, cb, cfg);
    defer weights.deinit();
    const geometry = prepared_images[0].geometry;
    const per_image = geometry.patchCount();
    const rows = try admissionMul(per_image, prepared_images.len);
    var hidden: ?CT = null;
    defer if (hidden) |value| cb.free(value);
    // Append positioned pages directly into their final row ranges. Each
    // page stays live only until its copy is submitted on the provider.
    var destination = if (prepared_images.len > 1 and cb.supportsCopyRows2D())
        try cb.allocUninitF32Shape(&.{ @intCast(rows), @intCast(cfg.vision_hidden) })
    else
        null;
    defer if (destination) |value| cb.free(value);
    for (prepared_images, 0..) |prepared, index| {
        try cb.checkExecutionControl();
        const embedded = try embedSpatialPatchRows(cb, &weights, cfg, prepared);
        defer cb.free(embedded);
        const positioned = try addInterpolatedPositionsTensor(cb, allocator, &weights, embedded, cfg, geometry);
        const resident = try cb.ensureDeviceResidentOwned(positioned);
        var owns_page = true;
        defer if (owns_page) cb.free(resident);
        if (destination) |dst| {
            if (try cb.copyRows2D(allocator, dst, index * per_image, resident, 0, per_image, cfg.vision_hidden)) continue;
            // A provider can decline a particular row representation. Keep
            // any earlier pages and finish through its ordinary concat path.
            if (index > 0) hidden = try cb.sliceRows2D(allocator, dst, 0, index * per_image, cfg.vision_hidden);
            cb.free(dst);
            destination = null;
        }
        if (hidden) |old| {
            hidden = try cb.concatRows2D(allocator, old, resident, index * per_image, per_image, cfg.vision_hidden);
            cb.free(old);
        } else {
            hidden = resident;
            owns_page = false;
        }
    }
    if (destination) |dst| {
        hidden = dst;
        destination = null;
    }
    const positions_one = try visionPositions(allocator, geometry, cfg.spatial_merge);
    defer allocator.free(positions_one);
    const positions = try allocator.alloc(u32, rows * 2);
    defer allocator.free(positions);
    for (0..2) |axis| for (0..prepared_images.len) |index| {
        @memcpy(positions[axis * rows + index * per_image ..][0..per_image], positions_one[axis * per_image ..][0..per_image]);
    };
    const stream_frames = limits.metal_frame_pipeline and cfg.is_qwen35 and cfg.require_metal_resident_vision and cfg.deepstack_len == 0 and !qwen3VlProfileEnabled() and platform.env.getenv("ANTFLY_QWEN3VL_QUALIFICATION_TRACE_LAYER") == null;
    var frame_group = VisionFrameGroup.init(cb, limits.metal_frame_blocks, stream_frames);
    defer frame_group.deinit();
    const tower_scopes = VisionTowerScopes.begin(cb);
    defer tower_scopes.end();
    for (0..cfg.block_count) |layer| {
        try cb.checkExecutionControl();
        try frame_group.begin(true);
        const previous = hidden.?;
        hidden = try encoderBlock(cb, allocator, &weights, cfg, previous, positions, rows, layer, prepared_images.len);
        try frame_group.finishBlock(previous, layer + 1 == cfg.block_count);
    }
    if ((limits.metal_frame_blocks > 1 or limits.metal_frame_pipeline) and platform.env.getenvBool("ANTFLY_BENCH_LIGHTONOCR3"))
        std.debug.print("LIGHTONOCR3 vision_frame_blocks={d} vision_frame_submits={d} vision_frame_images={d}\n", .{ limits.metal_frame_blocks, frame_group.submits, prepared_images.len });
    if (stream_frames and platform.env.getenvBool("ANTFLY_BENCH_LIGHTONOCR3"))
        std.debug.print("LIGHTONOCR3 vision_pipeline_enabled=1 vision_pipeline_submits={d} vision_pipeline_waits={d} vision_pipeline_overlaps={d}\n", .{ frame_group.submits, frame_group.waits, frame_group.overlaps });
    const normalized = try layerNormNamed(cb, allocator, &weights, hidden.?, "v.post_ln", cfg.vision_hidden, cfg.layer_norm_eps);
    defer cb.free(normalized);
    const visual_rows = geometry.tokenCount();
    // Metal's qualified merger projects one page at a time. CUDA's device
    // schedule merges the packed rows once; both can publish to mixed owners.
    const grouped: ?CT = if (device_features and cb.kind() == .cuda)
        try mergeProjectedRows(cb, allocator, &weights, cfg, normalized, rows, try admissionMul(visual_rows, prepared_images.len), "mm.0", "mm.2")
    else
        null;
    defer if (grouped) |tensor| cb.free(tensor);
    var device_count: usize = 0;
    for (output, 0..) |*value, index| {
        try cb.checkExecutionControl();
        const local: ?CT = if (grouped == null) merged: {
            const slice = try cb.sliceRows2D(allocator, normalized, index * per_image, per_image, cfg.vision_hidden);
            defer cb.free(slice);
            break :merged try mergeProjectedNamed(cb, allocator, &weights, cfg, slice, geometry, "mm.0", "mm.2");
        } else null;
        defer if (local) |tensor| cb.free(tensor);
        const source = grouped orelse local.?;
        const start_row = if (grouped != null) index * visual_rows else 0;
        const page = if (admissions) |funded| funded[index] else null;
        const device: ?CT = if (page) |admitted|
            try cb.snapshotRows2DWithAdmission(allocator, source, start_row, visual_rows, cfg.text_hidden, admitted.capability, admitted.cleanup)
        else if (device_features and admissions == null) owned: {
            // Qualification compatibility for a caller holding the entire lane.
            const tensor = (try cb.allocUninitF32Shape(&.{ @intCast(visual_rows), @intCast(cfg.text_hidden) })) orelse return error.UnsupportedResidentQwenVision;
            errdefer cb.free(tensor);
            if (!try cb.copyRows2D(allocator, tensor, 0, source, start_row, visual_rows, cfg.text_hidden)) return error.UnsupportedResidentQwenVision;
            break :owned tensor;
        } else null;
        errdefer if (device) |tensor| cb.freeWithCleanup(tensor, if (page) |admitted| admitted.cleanup else .{});
        const embeddings: []f32 = if (device != null) &.{} else if (local != null) try cb.toFloat32(source, allocator) else host: {
            const slice = try cb.sliceRows2D(allocator, source, start_row, visual_rows, cfg.text_hidden);
            defer cb.free(slice);
            break :host try cb.toFloat32(slice, allocator);
        };
        errdefer allocator.free(embeddings);
        const counts = try allocator.dupe(usize, &.{geometry.tokenCount()});
        errdefer allocator.free(counts);
        const grids = try allocator.dupe(qwen3vl_plan.VisionGrid, &.{.{ .temporal = 1, .height = @intCast(geometry.grid_y), .width = @intCast(geometry.grid_x) }});
        errdefer allocator.free(grids);
        value.* = .{ .allocator = allocator, .embeddings = embeddings, .device_embeddings = device, .device_backend = if (device != null) DeviceFeatureOwner.init(cb) else null, .tokens_per_image = counts, .grids = grids, .deepstack_embeddings = &.{}, .preprocess_evidence = &.{}, .preprocess_spatial_patches = &.{}, .hidden_size = cfg.text_hidden, .deepstack_layer_count = 0 };
        if (device != null) device_count += 1;
        completed += 1;
        if (platform.env.getenvBool("ANTFLY_BENCH_LIGHTONOCR3"))
            std.debug.print("LIGHTONOCR3 feature_publication={s} batch={d} page={d} rows={d}\n", .{ if (page != null and device != null) "device_admitted" else if (device != null) "device_unbound" else "host", prepared_images.len, index, visual_rows });
        if (qwen3VlProfileEnabled()) {
            const prepared = prepared_images[index];
            std.debug.print("qwen3vl-projector-profile: producer=prepared_batch image_index={d} batch_images={d} patches={d} merged_tokens={d} feature_publication={s} grid_t=1 grid_h={d} grid_w={d} patch_size={d} spatial_merge={d} host_patch_rows={d} host_patch_columns={d} host_source_f32_values={d} host_source_f32le_sha256={s} weight_compute_dtype=unavailable\n", .{
                index,                                                                                   prepared_images.len,   geometry.patchCount(),               visual_rows,
                if (page != null) "device_admitted" else if (device != null) "device_owned" else "host", geometry.grid_y,       geometry.grid_x,                     cfg.patch_size,
                cfg.spatial_merge,                                                                       geometry.patchCount(), cfg.patch_size * cfg.patch_size * 3, prepared.patch_rows.len,
                sha256F32LeHex(prepared.patch_rows),
            });
        }
    }
    if (device_count != 0 and platform.env.getenvBool("ANTFLY_BENCH_LIGHTONOCR3"))
        std.debug.print("LIGHTONOCR3 device_vision_images={d} device_vision_feature_rows={d}\n", .{ device_count, try admissionMul(visual_rows, device_count) });
    return output;
}

pub fn encodeProjectedImagesResident(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    config: gpt_config.Config,
    images: []const []const u8,
    limits: Limits,
) !ProjectedImages {
    return encodeProjectedImagesResidentQualified(cb, allocator, config, images, limits, false, null);
}

/// A caller-owned preparation is bound to this SAME live numerical boundary.
/// Its full fresh optional quota was acquired outside the Model/provider lane.
pub fn encodeProjectedImagesResidentWithPublication(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    config: gpt_config.Config,
    images: []const []const u8,
    limits: Limits,
    admission: FeaturePublicationAdmission,
) !ProjectedImages {
    return encodeProjectedImagesResidentQualified(cb, allocator, config, images, limits, false, admission);
}

pub fn encodeProjectedImagesResidentForQualification(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    config: gpt_config.Config,
    images: []const []const u8,
    limits: Limits,
) !ProjectedImages {
    return encodeProjectedImagesResidentQualified(cb, allocator, config, images, limits, true, null);
}

fn encodeProjectedImagesResidentQualified(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    config: gpt_config.Config,
    images: []const []const u8,
    limits: Limits,
    collect_preprocess_evidence: bool,
    publication_admission: ?FeaturePublicationAdmission,
) !ProjectedImages {
    const cfg = try configFromResidentModel(config);
    var weights = WeightCache.initResident(allocator, cb, cfg);
    defer weights.deinit();
    // The ordinary singleton uses its original serial encoder and merger.
    // Only publication changes: the same Model/lane retains an independent
    // device snapshot through prompt assembly. No batching or math changes.
    if (publication_admission) |admission| {
        try admission.validate(cb);
        if (collect_preprocess_evidence or images.len != 1 or !cfg.is_qwen35 or cfg.deepstack_len != 0 or
            (cb.kind() != .cuda and cb.kind() != .metal) or cb.vtable.copyRows2D == null or cb.vtable.concatRows2D == null or cb.vtable.takeRows == null or cb.vtable.multiplyScalar == null)
            return error.UnsupportedResidentQwenVision;
        try limits.validate();
        if (images.len > limits.max_images) return error.ImageLimitExceeded;
        try cb.checkExecutionControl();
        var encoded = try encodeSingleImage(cb, allocator, &weights, cfg, images[0], limits, false, .{ .device = admission });
        defer encoded.deinitWithCleanup(allocator, admission.cleanup);
        try cb.checkExecutionControl();
        return encoded.takeProjectedImage(allocator, cfg);
    }
    return encodeProjectedImagesFromWeightsQualified(cb, allocator, &weights, cfg, images, limits, collect_preprocess_evidence);
}

fn encodeProjectedImagesFromWeightsQualified(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    weights: *WeightCache,
    cfg: Config,
    images: []const []const u8,
    limits: Limits,
    collect_preprocess_evidence: bool,
) !ProjectedImages {
    try limits.validate();
    if (images.len == 0 or images.len > limits.max_images) return error.ImageLimitExceeded;
    var embeddings = std.ArrayListUnmanaged(f32).empty;
    errdefer embeddings.deinit(allocator);
    var per_image_deepstack = std.ArrayListUnmanaged([]f32).empty;
    defer {
        for (per_image_deepstack.items) |feature| allocator.free(feature);
        per_image_deepstack.deinit(allocator);
    }
    var tokens_per_image = std.ArrayListUnmanaged(usize).empty;
    errdefer tokens_per_image.deinit(allocator);
    var grids = std.ArrayListUnmanaged(qwen3vl_plan.VisionGrid).empty;
    errdefer grids.deinit(allocator);
    var preprocess_evidence = std.ArrayListUnmanaged(PreprocessEvidence).empty;
    errdefer preprocess_evidence.deinit(allocator);
    var preprocess_spatial_patches = std.ArrayListUnmanaged(f32).empty;
    errdefer preprocess_spatial_patches.deinit(allocator);

    for (images) |bytes| {
        try cb.checkExecutionControl();
        var encoded = try encodeSingleImage(cb, allocator, weights, cfg, bytes, limits, collect_preprocess_evidence, .host);
        defer encoded.deinit(allocator);
        try cb.checkExecutionControl();
        // A single image already has the prompt's [tap][token][H] layout.
        if (images.len == 1) return encoded.takeProjectedImage(allocator, cfg);
        try embeddings.appendSlice(allocator, encoded.embeddings);
        // Reserve the list slot before duplicating the feature payload so a
        // failed list growth cannot orphan a large per-image allocation.
        try per_image_deepstack.ensureUnusedCapacity(allocator, 1);
        const deepstack_copy = try allocator.dupe(f32, encoded.deepstack);
        per_image_deepstack.appendAssumeCapacity(deepstack_copy);
        try tokens_per_image.append(allocator, encoded.tokens);
        try grids.append(allocator, encoded.grid);
        if (encoded.preprocess_evidence) |evidence| try preprocess_evidence.append(allocator, evidence);
        if (encoded.preprocess_spatial_patches) |patches| try preprocess_spatial_patches.appendSlice(allocator, patches);
    }

    // Repack image-major temporary features into [tap][all visual tokens][H],
    // matching decoder layer injection order.
    var total_tokens: usize = 0;
    for (tokens_per_image.items) |count| total_tokens = std.math.add(usize, total_tokens, count) catch return error.VisionAdmissionExceeded;
    const feature_stride = std.math.mul(usize, total_tokens, cfg.text_hidden) catch return error.VisionAdmissionExceeded;
    const deepstack_len = std.math.mul(usize, feature_stride, cfg.deepstack_len) catch return error.VisionAdmissionExceeded;
    const deepstack = try allocator.alloc(f32, deepstack_len);
    errdefer allocator.free(deepstack);
    var image_token_offset: usize = 0;
    for (per_image_deepstack.items, tokens_per_image.items) |features, token_count| {
        const image_stride = std.math.mul(usize, token_count, cfg.text_hidden) catch return error.InvalidTensorShape;
        const expected_image_features = std.math.mul(usize, image_stride, cfg.deepstack_len) catch return error.InvalidTensorShape;
        if (features.len != expected_image_features) return error.InvalidTensorShape;
        for (0..cfg.deepstack_len) |tap| {
            const dst = tap * feature_stride + image_token_offset * cfg.text_hidden;
            const src = tap * image_stride;
            @memcpy(deepstack[dst..][0..image_stride], features[src..][0..image_stride]);
        }
        image_token_offset += token_count;
    }

    const owned_embeddings = try embeddings.toOwnedSlice(allocator);
    errdefer allocator.free(owned_embeddings);
    const owned_tokens_per_image = try tokens_per_image.toOwnedSlice(allocator);
    errdefer allocator.free(owned_tokens_per_image);
    const owned_grids = try grids.toOwnedSlice(allocator);
    errdefer allocator.free(owned_grids);
    const owned_preprocess_evidence = try preprocess_evidence.toOwnedSlice(allocator);
    errdefer allocator.free(owned_preprocess_evidence);
    const owned_preprocess_spatial_patches = try preprocess_spatial_patches.toOwnedSlice(allocator);
    errdefer allocator.free(owned_preprocess_spatial_patches);

    return .{
        .allocator = allocator,
        .embeddings = owned_embeddings,
        .deepstack_embeddings = deepstack,
        .tokens_per_image = owned_tokens_per_image,
        .grids = owned_grids,
        .preprocess_evidence = owned_preprocess_evidence,
        .preprocess_spatial_patches = owned_preprocess_spatial_patches,
        .hidden_size = cfg.text_hidden,
        .deepstack_layer_count = cfg.deepstack_len,
    };
}

/// Expand one image placeholder per projected image, replace exactly those
/// token embeddings, and build the single source of truth for M-RoPE and
/// DeepStack injection.
pub fn prepareExpandedPromptEmbeddings(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    config: gpt_config.Config,
    placeholder_token_ids: []const i32,
    projected: ProjectedImages,
    max_input_tokens: usize,
) !PreparedPrompt {
    if ((config.family != .qwen3_vl and config.family != .qwen3_5) or config.image_token_index < 0 or
        projected.tokens_per_image.len == 0 or projected.tokens_per_image.len != projected.grids.len or
        projected.hidden_size != config.hidden_size)
    {
        return error.InvalidMultimodalConfig;
    }
    if (projected.device_embeddings != null) {
        const owner = projected.device_backend orelse return error.InvalidTensorShape;
        if (owner.ptr != cb.ptr or owner.release_fn != cb.vtable.freeTensor or (cb.kind() != .cuda and cb.kind() != .metal) or projected.embeddings.len != 0 or projected.deepstack_layer_count != 0)
            return error.UnsupportedResidentQwenVision;
    }
    var ids = std.ArrayListUnmanaged(i64).empty;
    errdefer ids.deinit(allocator);
    var modalities = std.ArrayListUnmanaged(u8).empty;
    defer modalities.deinit(allocator);
    var image_index: usize = 0;
    var visual_tokens: usize = 0;
    for (placeholder_token_ids) |token_id| {
        if (token_id != config.image_token_index) {
            try ids.append(allocator, token_id);
            try modalities.append(allocator, qwen3vl_plan.text_modality);
            continue;
        }
        if (image_index >= projected.tokens_per_image.len) return error.ImagePlaceholderCountMismatch;
        const count = projected.tokens_per_image[image_index];
        visual_tokens = std.math.add(usize, visual_tokens, count) catch return error.RequestTooLarge;
        for (0..count) |_| {
            try ids.append(allocator, config.image_token_index);
            try modalities.append(allocator, qwen3vl_plan.image_modality);
        }
        image_index += 1;
    }
    if (image_index != projected.tokens_per_image.len) return error.ImagePlaceholderCountMismatch;
    if (ids.items.len > max_input_tokens) return error.InputTokenLimitExceeded;
    var plan = try qwen3vl_plan.buildRequestPlan(
        allocator,
        modalities.items,
        projected.grids,
        config.vision_spatial_merge_size,
        .{
            .max_input_tokens = max_input_tokens,
            .max_images = projected.grids.len,
            .max_visual_tokens = visual_tokens,
        },
    );
    errdefer plan.deinit();

    const embedding_weight = try gpt_arch.getEmbeddingWeight(cb, config);
    defer cb.free(embedding_weight);
    const base = try cb.embeddingLookup(embedding_weight, ids.items, ids.items.len, config.hidden_size);
    var owns_base = true;
    defer if (owns_base) cb.free(base);
    const hidden_size: usize = @intCast(config.hidden_size);
    if (projected.device_embeddings == null and projected.embeddings.len != visual_tokens * hidden_size) return error.ImageTokenLengthMismatch;
    // GPU embedding lookup returns a fresh F32 destination. A unit-scale prompt can
    // receive its image spans there without staging a concatenation, uploading
    // row indices or gathering the whole prompt again.
    const fill_on_device = cb.kind() == .cuda or (cb.kind() == .metal and projected.device_embeddings != null);
    const filled_base = if (fill_on_device and config.tokenEmbeddingScale() == 1.0 and cb.supportsCopyRows2D()) filled: {
        const features = projected.device_embeddings orelse try cb.fromFloat32Shape(projected.embeddings, &.{ @intCast(visual_tokens), @intCast(hidden_size) });
        defer if (projected.device_embeddings == null) cb.free(features);
        break :filled try copyPromptVisualSpans(cb, allocator, base, features, plan.visual_spans, ids.items.len, visual_tokens, hidden_size);
    } else false;
    const input_embeddings = if (filled_base) owned: {
        owns_base = false;
        break :owned base;
    } else if (projected.device_embeddings) |images|
        try assembleVisualPromptTensorDevice(cb, allocator, base, images, visual_tokens, plan.visual_token_mask, hidden_size, config.tokenEmbeddingScale())
    else if (cb.vtable.concatRows2D != null and cb.vtable.takeRows != null and cb.vtable.multiplyScalar != null)
        try assembleVisualPromptTensor(cb, allocator, base, projected.embeddings, plan.visual_token_mask, hidden_size, config.tokenEmbeddingScale())
    else blk: {
        const host = try cb.toFloat32(base, allocator);
        defer allocator.free(host);
        const scale = config.tokenEmbeddingScale();
        if (!std.math.approxEqAbs(f32, scale, 1.0, 1e-6)) {
            for (host) |*value| value.* *= scale;
        }
        if (projected.embeddings.len != visual_tokens * hidden_size) return error.ImageTokenLengthMismatch;
        var source_row: usize = 0;
        for (plan.visual_token_mask, 0..) |is_visual, row| {
            if (!is_visual) continue;
            @memcpy(host[row * hidden_size ..][0..hidden_size], projected.embeddings[source_row * hidden_size ..][0..hidden_size]);
            source_row += 1;
        }
        if (source_row != visual_tokens) return error.ImageTokenLengthMismatch;
        const shape = [_]i32{ @intCast(ids.items.len), @intCast(hidden_size) };
        break :blk try cb.fromFloat32Shape(host, &shape);
    };
    errdefer cb.free(input_embeddings);
    const visual_feature_stride = std.math.mul(usize, visual_tokens, hidden_size) catch return error.RequestTooLarge;
    const expected_deepstack = std.math.mul(usize, visual_feature_stride, projected.deepstack_layer_count) catch return error.RequestTooLarge;
    if (projected.deepstack_embeddings.len != expected_deepstack) return error.InvalidTensorShape;
    const token_ids = try ids.toOwnedSlice(allocator);
    errdefer allocator.free(token_ids);
    const deepstack_embeddings = try allocator.dupe(f32, projected.deepstack_embeddings);
    errdefer allocator.free(deepstack_embeddings);
    return .{
        .allocator = allocator,
        .token_ids = token_ids,
        .input_embeddings = input_embeddings,
        .plan = plan,
        .deepstack_embeddings = deepstack_embeddings,
        .deepstack_layer_count = projected.deepstack_layer_count,
    };
}

const EncodedImage = struct {
    embeddings: []f32,
    device_embeddings: ?CT = null,
    device_backend: ?DeviceFeatureOwner = null,
    deepstack: []f32,
    tokens: usize,
    grid: qwen3vl_plan.VisionGrid,
    preprocess_evidence: ?PreprocessEvidence,
    preprocess_spatial_patches: ?[]f32,

    /// Move all feature ownership only after the result metadata is ready.
    /// Failure leaves this producer intact for its ordinary unwind.
    fn takeProjectedImage(self: *EncodedImage, allocator: std.mem.Allocator, cfg: Config) !ProjectedImages {
        const stride = try admissionMul(self.tokens, cfg.text_hidden);
        if (self.deepstack.len != try admissionMul(stride, cfg.deepstack_len)) return error.InvalidTensorShape;
        const counts = try allocator.dupe(usize, &.{self.tokens});
        errdefer allocator.free(counts);
        const grids = try allocator.dupe(qwen3vl_plan.VisionGrid, &.{self.grid});
        errdefer allocator.free(grids);
        const evidence: []PreprocessEvidence = if (self.preprocess_evidence) |item| try allocator.dupe(PreprocessEvidence, &.{item}) else &.{};
        const result = ProjectedImages{
            .allocator = allocator,
            .embeddings = self.embeddings,
            .device_embeddings = self.device_embeddings,
            .device_backend = self.device_backend,
            .deepstack_embeddings = self.deepstack,
            .tokens_per_image = counts,
            .grids = grids,
            .preprocess_evidence = evidence,
            .preprocess_spatial_patches = self.preprocess_spatial_patches orelse &.{},
            .hidden_size = cfg.text_hidden,
            .deepstack_layer_count = cfg.deepstack_len,
        };
        self.embeddings = &.{};
        self.deepstack = &.{};
        self.device_embeddings = null;
        self.device_backend = null;
        self.preprocess_evidence = null;
        self.preprocess_spatial_patches = null;
        return result;
    }

    pub fn deinit(self: *EncodedImage, allocator: std.mem.Allocator) void {
        self.deinitWithCleanup(allocator, .{});
    }
    fn deinitWithCleanup(self: *EncodedImage, allocator: std.mem.Allocator, current: Cleanup) void {
        if (self.device_embeddings) |tensor| {
            const owner = self.device_backend orelse unreachable;
            self.device_embeddings = null;
            self.device_backend = null;
            owner.release(tensor, current);
        }
        allocator.free(self.embeddings);
        allocator.free(self.deepstack);
        if (self.preprocess_spatial_patches) |patches| allocator.free(patches);
    }
};

pub const PreparedImage = struct {
    allocator: std.mem.Allocator,
    cfg: Config,
    geometry: Geometry,
    source_width: usize,
    source_height: usize,
    encoded_bytes: usize,
    patch_rows: []f32,
    projected: ?struct { values: []f32, owner: [*]const f32 } = null,
    decode_ns: u64,
    preprocess_ns: u64,
    patchify_ns: u64,

    /// Move the existing two F32 SGEMMs outside the shared backend gate. The
    /// caller reserves overlapping input and products against this page, and
    /// keeps the model lease alive through consumption of its immutable result.
    pub fn projectTemporalPatch(self: *PreparedImage, weights: temporal_patch.Weights, allowance: usize, control: image_work_control.Control) !bool {
        if (qwen3VlProfileEnabled() or platform.env.getenv("ANTFLY_QWEN3VL_QUALIFICATION_TRACE_LAYER") != null) return false;
        if (self.projected) |ready| {
            if (ready.owner != weights.first.ptr) return error.InvalidPreparedImage;
            try control.check();
            return true;
        }
        const elements = try admissionMul(self.geometry.patchCount(), weights.output_dim);
        if (weights.output_dim != self.cfg.vision_hidden or weights.input_dim != try admissionMul(try admissionMul(self.cfg.patch_size, self.cfg.patch_size), 3)) return error.InvalidPreparedImage;
        const required = try admissionMul(try admissionAdd(self.patch_rows.len, try admissionMul(elements, 2)), @sizeOf(f32));
        if (required > allowance) return false;
        const values = try self.projectRows(weights, control);
        self.allocator.free(self.patch_rows);
        self.patch_rows = &.{};
        self.projected = .{ .values = values, .owner = weights.first.ptr };
        return true;
    }

    fn projectRows(self: *const PreparedImage, weights: temporal_patch.Weights, control: anytype) ![]f32 {
        const rows = self.geometry.patchCount();
        const count = try admissionMul(rows, weights.output_dim);
        const values = try self.allocator.alloc(f32, count);
        errdefer self.allocator.free(values);
        const second = try self.allocator.alloc(f32, count);
        defer self.allocator.free(second);
        const Check = struct {
            parent: @TypeOf(control),
            pub fn check(context: @This()) !void {
                if (comptime @TypeOf(control) == *const ComputeBackend) return context.parent.checkExecutionControl();
                return context.parent.check();
            }
        };
        const check = Check{ .parent = control };
        try temporal_patch.project(weights, self.patch_rows, rows, values, second, check);
        try check.check();
        return values;
    }

    /// Only spatial rows cross the host boundary. The device expands the
    /// temporal dimension for the original full Conv3D weights.
    pub fn cudaPatchUploadBytes(self: *const PreparedImage, config: gpt_config.Config, limits: Limits) !usize {
        if (self.projected != null) return error.InvalidPreparedImage;
        const cfg = try configFromResidentModel(config);
        try self.validateFor(cfg, limits);
        return cudaPatchUploadBytesForGeometry(cfg, self.geometry);
    }

    pub fn uploadCudaPatchRows(self: *const PreparedImage, cb: *const ComputeBackend) !CT {
        if (self.projected != null) return error.InvalidPreparedImage;
        const count = self.geometry.patchCount();
        const area = self.cfg.patch_size * self.cfg.patch_size;
        const spatial = try cb.fromFloat32Shape(self.patch_rows, &.{ @intCast(count), 3, 1, @intCast(area) });
        defer cb.free(spatial);
        return expandStillImageTemporalPatches(cb, spatial, count, area);
    }

    pub fn deinit(self: *PreparedImage) void {
        if (self.projected) |result| self.allocator.free(result.values);
        self.allocator.free(self.patch_rows);
    }

    fn validateFor(self: *const PreparedImage, cfg: Config, limits: Limits) !void {
        try limits.validate();
        if (!std.meta.eql(self.cfg, cfg)) return error.InvalidPreparedImage;
        if (self.encoded_bytes == 0 or self.encoded_bytes > limits.max_encoded_image_bytes) return error.VisionAdmissionExceeded;
        const source_pixels = try admissionMul(self.source_width, self.source_height);
        if (source_pixels == 0 or source_pixels > limits.max_decoded_pixels) return error.VisionAdmissionExceeded;
        const expected = try targetGeometry(cfg, self.source_width, self.source_height, limits);
        const patch_dim = try admissionMul(try admissionMul(cfg.patch_size, cfg.patch_size), 3);
        if (!std.meta.eql(expected, self.geometry)) return error.InvalidPreparedImage;
        if (self.projected) |result| {
            if (self.patch_rows.len != 0 or result.values.len != try admissionMul(expected.patchCount(), cfg.vision_hidden)) return error.InvalidPreparedImage;
        } else if (self.patch_rows.len != try admissionMul(expected.patchCount(), patch_dim)) return error.InvalidPreparedImage;
    }
};

test "LightOnOCR3 CPU temporal patch releases spatial input only after exact funded projection" {
    const a = std.testing.allocator;
    var config = std.mem.zeroes(Config);
    config.vision_hidden = 1;
    config.patch_size = 1;
    var page = PreparedImage{ .allocator = a, .cfg = config, .geometry = .{ .width = 1, .height = 1, .grid_x = 1, .grid_y = 1, .merged_x = 1, .merged_y = 1 }, .source_width = 1, .source_height = 1, .encoded_bytes = 3, .patch_rows = try a.dupe(f32, &.{ 2, 3, 4 }), .decode_ns = 0, .preprocess_ns = 0, .patchify_ns = 0 };
    defer page.deinit();
    const weights = temporal_patch.Weights{ .first = &.{ 1, 1, 0 }, .second = &.{ 0, 0, -1 }, .bias = &.{0x4000}, .input_dim = 3, .output_dim = 1 };
    try std.testing.expect(!try page.projectTemporalPatch(weights, 19, .{}));
    const Reject = struct {
        fn check(_: ?*const anyopaque) !void {
            return error.Cancelled;
        }
    };
    try std.testing.expectError(error.Cancelled, page.projectTemporalPatch(weights, 20, .{ .check_fn = Reject.check }));
    try std.testing.expectEqualSlices(f32, &.{ 2, 3, 4 }, page.patch_rows);
    try std.testing.expect(page.projected == null);
    try std.testing.expect(try page.projectTemporalPatch(weights, 20, .{}));
    try std.testing.expectEqual(@as(usize, 0), page.patch_rows.len);
    try std.testing.expectEqualSlices(f32, &.{3}, page.projected.?.values);
    try std.testing.expect(try page.projectTemporalPatch(weights, 0, .{}));
    var other = weights;
    other.first = &.{ 1, 0, 1 };
    try std.testing.expectError(error.InvalidPreparedImage, page.projectTemporalPatch(other, 0, .{}));
}

fn cudaPatchUploadBytesForGeometry(cfg: Config, geometry: Geometry) !usize {
    const patch_dim = try admissionMul(try admissionMul(cfg.patch_size, cfg.patch_size), 3);
    return admissionF32Bytes(geometry.patchCount(), patch_dim);
}

/// Exact maximum SINGLE upload selected by embedSpatialPatchRows for resident
/// CUDA. Reuses the real decoder header and resize/merge geometry; no pixel
/// payload is allocated or retained and serial multi-image host peaks stay max.
pub fn planResidentCudaPatchUploadBytes(config: gpt_config.Config, images: []const []const u8, limits: Limits) !usize {
    return planResidentCudaPatchUploadBytesAtMost(config, images, limits, std.math.maxInt(usize));
}
/// Value-only maximum bounded by the actual receiving runtime's capacity.
/// Larger actual uploads are excluded, never clamped into fabricated credit.
/// Pure singleton output span from the original encoder's exact header,
/// resize and merge geometry. No SDK allocation or model gate is entered.
pub const ImageWorkspace = struct {
    publication_bytes: usize = 0,
    upload_bytes: usize = 0,
};

pub fn planResidentFeaturePublicationBytes(config: gpt_config.Config, images: []const []const u8, limits: Limits) !usize {
    return (try planResidentImageWorkspace(config, images, limits, true, null)).publication_bytes;
}

pub fn planResidentCudaPatchUploadBytesAtMost(config: gpt_config.Config, images: []const []const u8, limits: Limits, maximum_upload_bytes: usize) !usize {
    return (try planResidentImageWorkspace(config, images, limits, false, maximum_upload_bytes)).upload_bytes;
}

/// Both optional banks use the same validated header and resized geometry.
/// Publication is singleton-only. Serial patch uploads share one peak span.
pub fn planResidentImageWorkspace(config: gpt_config.Config, images: []const []const u8, limits: Limits, want_publication: bool, upload_limit: ?usize) !ImageWorkspace {
    if (upload_limit != null) {
        try limits.validate();
        if (images.len == 0 or images.len > limits.max_images) return error.ImageLimitExceeded;
    } else if (!want_publication or images.len != 1) return .{};
    const cfg = try configFromResidentModel(config);
    if (upload_limit == null and (!cfg.is_qwen35 or cfg.deepstack_len != 0)) return .{};
    var dimensions: [64]image.EncodedImageInfo = undefined;
    return planImageWorkspace(cfg, try inspectDimensions(images, limits, &dimensions), limits, want_publication, upload_limit);
}

fn planImageWorkspace(cfg: Config, dimensions: []const image.EncodedImageInfo, limits: Limits, want_publication: bool, upload_limit: ?usize) !ImageWorkspace {
    const publish = want_publication and dimensions.len == 1 and cfg.is_qwen35 and cfg.deepstack_len == 0;
    if (upload_limit == null and !publish) return .{};
    var plan: ImageWorkspace = .{};
    for (dimensions) |info| {
        if (try admissionMul(info.width, info.height) > limits.max_decoded_pixels) return error.VisionAdmissionExceeded;
        const geometry = try targetGeometry(cfg, info.width, info.height, limits);
        if (publish) plan.publication_bytes = try admissionMul(try admissionMul(geometry.tokenCount(), cfg.text_hidden), @sizeOf(f32));
        if (upload_limit) |maximum| {
            const size = try cudaPatchUploadBytesForGeometry(cfg, geometry);
            if (size <= maximum) plan.upload_bytes = @max(plan.upload_bytes, size);
        }
    }
    return plan;
}

/// Decode, resize and patchify without accessing a shared ComputeBackend.
/// The caller must acquire its page's full host admission before calling.
pub fn prepareProjectedImageResident(
    allocator: std.mem.Allocator,
    config: gpt_config.Config,
    bytes: []const u8,
    limits: Limits,
    control: image_work_control.Control,
) !PreparedImage {
    const phase_timer = @import("antfly_platform").document_pipeline_metrics.start(.vision_prepare);
    defer phase_timer.finish();
    const cfg = try configFromResidentModel(config);
    return prepareImageCpu(allocator, cfg, bytes, limits, control, true);
}

fn patchNormalization(byte_domain: bool, mean: [3]f32, std_dev: [3]f32) [3][256]f32 {
    if (!byte_domain) return image.normalizationTable(mean, std_dev, 1.0 / 255.0);
    // Decider's torchvision processor folds the rescale factor into the
    // normalization parameters. Rescaling the sample first puts byte 127
    // on a BF16 midpoint and changes the patch convolution input.
    var byte_mean = mean;
    var byte_std = std_dev;
    for (&byte_mean, &byte_std) |*m, *s| {
        m.* *= 255;
        s.* *= 255;
    }
    return image.normalizationTable(byte_mean, byte_std, 1);
}

fn prepareImageCpu(
    allocator: std.mem.Allocator,
    cfg: Config,
    bytes: []const u8,
    limits: Limits,
    control: image_work_control.Control,
    comptime install_scope: bool,
) !PreparedImage {
    try limits.validate();
    const scope: ?image_work_control.Scope = if (install_scope) image_work_control.Scope.enter(control) else null;
    defer if (scope) |active| active.deinit();
    try control.check();
    var zig017_return_error: ?anyerror = null;
    const profile = qwen3VlProfileEnabled();
    const timing = profile or qwen3VlHostTimingEnabled();
    var stage_started_at = if (timing) monotonicNowNs() else 0;
    var failed_stage: []const u8 = "admission";
    const failed_layer: ?usize = null;
    errdefer if (zig017_return_error) |err| if (profile) {
        if (failed_layer) |layer|
            std.debug.print("qwen3vl-projector-error: stage={s} layer={d} error={s}\n", .{ failed_stage, layer, @errorName(err) })
        else
            std.debug.print("qwen3vl-projector-error: stage={s} error={s}\n", .{ failed_stage, @errorName(err) });
    };
    if (bytes.len == 0 or bytes.len > limits.max_encoded_image_bytes) return zig017_failure: {
        zig017_return_error = error.VisionAdmissionExceeded;
        break :zig017_failure error.VisionAdmissionExceeded;
    };
    failed_stage = "decode";
    const decoded = (image.decodeRgba(allocator, bytes) catch |zig017_err| {
        zig017_return_error = zig017_err;
        return zig017_err;
    });
    defer decoded.deinit(allocator);
    (control.check() catch |zig017_err| {
        zig017_return_error = zig017_err;
        return zig017_err;
    });
    const decode_ns = profileLap(timing, &stage_started_at);
    const decoded_pixels = std.math.mul(usize, decoded.width, decoded.height) catch return zig017_failure: {
        zig017_return_error = error.VisionAdmissionExceeded;
        break :zig017_failure error.VisionAdmissionExceeded;
    };
    if (decoded_pixels == 0 or decoded_pixels > limits.max_decoded_pixels) return zig017_failure: {
        zig017_return_error = error.VisionAdmissionExceeded;
        break :zig017_failure error.VisionAdmissionExceeded;
    };
    failed_stage = "preprocess";
    const geometry = (targetGeometry(cfg, decoded.width, decoded.height, limits) catch |zig017_err| {
        zig017_return_error = zig017_err;
        return zig017_err;
    });
    const patch_rows = try allocator.alloc(f32, try admissionMul(try admissionMul(geometry.width, geometry.height), 3));
    errdefer allocator.free(patch_rows);
    var writer = PatchRowWriter{
        .output = patch_rows,
        .normalization = patchNormalization(cfg.byte_normalization, cfg.image_mean, cfg.image_std),
        .geometry = geometry,
        .patch = cfg.patch_size,
        .merge = cfg.spatial_merge,
        .profile = timing,
    };
    // The resize and the patch layout write disjoint rows, so bands of them
    // run on threads with the serial bytes. ANTFLY_QWEN3VL_PREPROCESS_THREADS
    // sets the band count (4; 1 keeps the request's own thread only).
    const preprocess_bands = platform.env.getenvUsize("ANTFLY_QWEN3VL_PREPROCESS_THREADS") orelse 4;
    image.resizePillowRgb8RowsBanded(allocator, decoded, geometry.width, geometry.height, &writer, preprocess_bands) catch |zig017_err| {
        zig017_return_error = zig017_err;
        return zig017_err;
    };
    const preprocess_ns = profileLap(timing, &stage_started_at) -| writer.elapsed_ns;
    try control.check();
    return .{
        .allocator = allocator,
        .cfg = cfg,
        .geometry = geometry,
        .source_width = decoded.width,
        .source_height = decoded.height,
        .encoded_bytes = bytes.len,
        .patch_rows = patch_rows,
        .decode_ns = decode_ns,
        .preprocess_ns = preprocess_ns,
        .patchify_ns = writer.elapsed_ns,
    };
}

/// Encode borrowed host patches while the caller owns the shared GPU gate.
pub fn encodePreparedProjectedImageResident(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    config: gpt_config.Config,
    prepared: *const PreparedImage,
    limits: Limits,
) !ProjectedImages {
    return encodePreparedProjectedImageResidentPolicy(cb, allocator, config, prepared, limits, .host);
}

pub fn encodePreparedProjectedImageResidentWithPublication(cb: *const ComputeBackend, allocator: std.mem.Allocator, config: gpt_config.Config, prepared: *const PreparedImage, limits: Limits, admission: FeaturePublicationAdmission) !ProjectedImages {
    try admission.validate(cb);
    return encodePreparedProjectedImageResidentPolicy(cb, allocator, config, prepared, limits, .{ .device = admission });
}

fn encodePreparedProjectedImageResidentPolicy(cb: *const ComputeBackend, allocator: std.mem.Allocator, config: gpt_config.Config, prepared: *const PreparedImage, limits: Limits, publication: FeaturePublication) !ProjectedImages {
    const cfg = try configFromResidentModel(config);
    try prepared.validateFor(cfg, limits);
    try cb.checkExecutionControl();
    var weights = WeightCache.initResident(allocator, cb, cfg);
    defer weights.deinit();
    var encoded = try encodePreparedSingleImage(cb, allocator, &weights, cfg, prepared, limits, false, publication);
    defer encoded.deinitWithCleanup(allocator, if (publication == .device) publication.device.cleanup else .{});
    return encoded.takeProjectedImage(allocator, cfg);
}

fn encodeSingleImage(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    weights: *WeightCache,
    cfg: Config,
    bytes: []const u8,
    limits: Limits,
    collect_preprocess_evidence: bool,
    publication: FeaturePublication,
) !EncodedImage {
    const Check = struct {
        fn check(raw: ?*const anyopaque) !void {
            const backend: *const ComputeBackend = @ptrCast(@alignCast(raw.?));
            try backend.checkExecutionControl();
        }
    };
    var prepared = try prepareImageCpu(allocator, cfg, bytes, limits, .{ .context = cb, .check_fn = Check.check }, false);
    defer prepared.deinit();
    return encodePreparedSingleImage(cb, allocator, weights, cfg, &prepared, limits, collect_preprocess_evidence, publication);
}

/// Validate the already selected spatial grid without resizing it again.
pub fn patchTensorGeometry(config: gpt_config.Config, grid: []const i64) !Geometry {
    return patchTensorGeometryWithLimit(config, grid, 576);
}

pub fn patchTensorGeometryWithLimit(config: gpt_config.Config, grid: []const i64, max_tokens: usize) !Geometry {
    const cfg = try configFromResidentModel(config);
    if (cfg.deepstack_len != 0) return error.UnsupportedResidentQwenVision;
    if (grid.len != 2 or grid[0] <= 0 or grid[1] <= 0) return error.InvalidInputShape;
    const y = std.math.cast(usize, grid[0]) orelse return error.InvalidInputShape;
    const x = std.math.cast(usize, grid[1]) orelse return error.InvalidInputShape;
    if (y % cfg.spatial_merge != 0 or x % cfg.spatial_merge != 0) return error.InvalidInputShape;
    const count = std.math.mul(usize, x, y) catch return error.VisionAdmissionExceeded;
    if (count / (cfg.spatial_merge * cfg.spatial_merge) > max_tokens) return error.VisionAdmissionExceeded;
    return .{ .width = try std.math.mul(usize, x, cfg.patch_size), .height = try std.math.mul(usize, y, cfg.patch_size), .grid_x = x, .grid_y = y, .merged_x = x / cfg.spatial_merge, .merged_y = y / cfg.spatial_merge };
}

/// The same tower and merger as the native producer, with named weights and
/// device-side positional interpolation. Still-frame temporal duplication is
/// a layout operation, so the original Conv3D operand remains immutable.
pub fn encodeNamedPatchTensorResident(cb: *const ComputeBackend, a: std.mem.Allocator, config: gpt_config.Config, patches: CT, geometry: Geometry) !CT {
    return encodeWithProjections(cb, a, config, patches, geometry, null);
}

pub fn deciderBf16Enabled(cb: *const ComputeBackend, config: gpt_config.Config) bool {
    return cb.kind() == .cuda and std.mem.eql(u8, config.weight_prefix, "language_model") and
        VisionPrecision.forDecider(config.vision_num_attention_heads, config.vision_hidden_size) != .standard and
        !platform.env.getenvBool("ANTFLY_GLIDE_CUDA_FP32") and platform.env.getenvBool("ANTFLY_DECIDER_CUDA_VISION_BF16");
}

pub fn encodeWithProjections(cb: *const ComputeBackend, a: std.mem.Allocator, config: gpt_config.Config, patches: CT, geometry: Geometry, projections: ?*const ProjectionWeights) !CT {
    var cfg = try configFromResidentModel(config);
    if (deciderBf16Enabled(cb, config)) cfg.precision = VisionPrecision.forDecider(cfg.head_count, cfg.vision_hidden);
    if (cfg.deepstack_len != 0) return error.UnsupportedResidentQwenVision;
    var weights = WeightCache{ .allocator = a, .cb = cb, .source = .{ .resident = cfg }, .projections = projections };
    defer weights.deinit();
    const count = geometry.patchCount();
    var hidden = try cfg.precision.publish(cb, try embedPatches(cb, a, &weights, cfg, patches, geometry, null));
    defer cb.free(hidden);
    const positions = try visionPositions(a, geometry, cfg.spatial_merge);
    defer a.free(positions);
    for (0..cfg.block_count) |layer| {
        const next = try encoderBlock(cb, a, &weights, cfg, hidden, positions, count, layer, 1);
        cb.free(hidden);
        hidden = next;
    }
    const normalized = try layerNormNamed(cb, a, &weights, hidden, "v.post_ln", cfg.vision_hidden, cfg.layer_norm_eps);
    defer cb.free(normalized);
    const result = try cfg.precision.publish(cb, try mergeProjectedNamed(cb, a, &weights, cfg, normalized, geometry, "mm.0", "mm.2"));
    errdefer cb.free(result);
    if (projections) |overrides| if (weights.substituted.count() != overrides.count()) return error.UnusedVisionProjection;
    return result;
}

/// Share the frozen patch stem and interpolated offsets with vision training.
pub fn embedTrainingPatches(cb: *const ComputeBackend, a: std.mem.Allocator, config: gpt_config.Config, patches: CT, geometry: Geometry, frame: anytype, bf16: bool) !CT {
    var cfg = try configFromResidentModel(config);
    // Conv3d publishes BF16 before the channel bias. Training follows this
    // order on both towers, independent of the inference policy.
    if (bf16) cfg.precision = .bf16_split_patch;
    var weights = WeightCache{ .allocator = a, .cb = cb, .source = .{ .resident = cfg } };
    defer weights.deinit();
    if (bf16 and !frame.d.bf16_vision) return cfg.precision.publish(cb, try embedPatches(cb, a, &weights, cfg, patches, geometry, null));
    if (bf16) return cfg.precision.publish(cb, try embedPatches(cb, a, &weights, cfg, patches, geometry, frame));
    return embedPatches(cb, a, &weights, cfg, patches, geometry, frame);
}

fn embedPatches(cb: *const ComputeBackend, a: std.mem.Allocator, weights: *WeightCache, cfg: Config, patches: CT, geometry: Geometry, frame: anytype) !CT {
    const count = geometry.patchCount();
    const area = cfg.patch_size * cfg.patch_size;
    const shaped = try cb.primReshape(patches, &.{ @intCast(count), 3, 1, @intCast(area) });
    defer cb.free(shaped);
    const temporal = try expandStillImageTemporalPatches(cb, shaped, count, area);
    defer cb.free(temporal);
    const raw = (try weights.fullResidentPatch()) orelse return error.MissingWeight;
    const matrix = try cb.primReshape(raw, &.{ @intCast(cfg.vision_hidden), @intCast(6 * area) });
    defer cb.free(matrix);
    const bias = try weights.weight("v.patch_embd.bias");
    const embedded = if (comptime @TypeOf(frame) == @TypeOf(null))
        try cfg.precision.patch(cb, temporal, matrix, bias, count, 6 * area, cfg.vision_hidden)
    else if (cfg.precision == .bf16_split_patch and frame.d.bf16_vision) blk: {
        const conv = try frame.patchConv3d(temporal, matrix, count, 3, 2, cfg.patch_size, cfg.vision_hidden);
        defer frame.release(conv);
        break :blk try cfg.precision.publish(cb, try cb.add(conv, bias));
    } else frame.take(try frame.project(temporal, matrix, bias, count, 6 * area, cfg.vision_hidden));
    defer cb.free(embedded);
    const offsets = try cfg.precision.publish(cb, try interpolatedPositionTensor(cb, a, weights, cfg, geometry));
    defer cb.free(offsets);
    return cb.add(embedded, offsets);
}

fn interpolatedPositionTensor(cb: *const ComputeBackend, a: std.mem.Allocator, weights: *WeightCache, cfg: Config, geometry: Geometry) !CT {
    const side = cfg.image_size / cfg.patch_size;
    const count = geometry.patchCount();
    const indices = try a.alloc(i64, count);
    defer a.free(indices);
    const coefficients = try a.alloc(f32, count);
    defer a.free(coefficients);
    const table = try weights.weight("v.position_embd.weight");
    var output: ?CT = null;
    errdefer if (output) |value| cb.free(value);
    for (0..4) |corner| {
        var token: usize = 0;
        for (0..geometry.merged_y) |gy| for (0..geometry.merged_x) |gx| for (0..cfg.spatial_merge) |iy| for (0..cfg.spatial_merge) |ix| {
            const fy = interpolationCoordinate(gy * cfg.spatial_merge + iy, geometry.grid_y, side);
            const fx = interpolationCoordinate(gx * cfg.spatial_merge + ix, geometry.grid_x, side);
            const y0: usize = @intFromFloat(@floor(fy));
            const x0: usize = @intFromFloat(@floor(fx));
            const wy = fy - @as(f32, @floatFromInt(y0));
            const wx = fx - @as(f32, @floatFromInt(x0));
            const right = corner % 2 != 0;
            const bottom = corner >= 2;
            indices[token] = @intCast((if (bottom) @min(y0 + 1, side - 1) else y0) * side + (if (right) @min(x0 + 1, side - 1) else x0));
            coefficients[token] = (if (right) wx else 1 - wx) * (if (bottom) wy else 1 - wy);
            token += 1;
        };
        const gathered = try cb.embeddingLookup(table, indices, count, cfg.vision_hidden);
        defer cb.free(gathered);
        const factors = try cb.fromFloat32Shape(coefficients, &.{ @intCast(count), 1 });
        defer cb.free(factors);
        const weighted = try cb.multiply(gathered, factors);
        if (output) |previous| {
            defer cb.free(weighted);
            output = try cb.add(previous, weighted);
            cb.free(previous);
        } else output = weighted;
    }
    return output orelse error.InvalidPositionEmbeddingShape;
}

fn encodePreparedSingleImage(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    weights: *WeightCache,
    cfg: Config,
    prepared: *const PreparedImage,
    limits: Limits,
    collect_preprocess_evidence: bool,
    publication: FeaturePublication,
) !EncodedImage {
    // This is a publication policy, not a different numerical program.
    if (publication == .device and (collect_preprocess_evidence or cfg.deepstack_len != 0 or weights.source != .resident or (cb.kind() != .cuda and cb.kind() != .metal)))
        return error.UnsupportedResidentQwenVision;
    const phase_timer = @import("antfly_platform").document_pipeline_metrics.start(.vision);
    defer phase_timer.finish();
    var zig017_return_error: ?anyerror = null;
    const profile = qwen3VlProfileEnabled();
    const timing = profile or qwen3VlHostTimingEnabled();
    var stage_started_at = if (timing) monotonicNowNs() else 0;
    var failed_stage: []const u8 = "admission";
    var failed_layer: ?usize = null;
    errdefer if (zig017_return_error) |err| if (profile) {
        if (failed_layer) |layer|
            std.debug.print("qwen3vl-projector-error: stage={s} layer={d} error={s}\n", .{ failed_stage, layer, @errorName(err) })
        else
            std.debug.print("qwen3vl-projector-error: stage={s} error={s}\n", .{ failed_stage, @errorName(err) });
    };
    try prepared.validateFor(cfg, limits);
    const geometry = prepared.geometry;
    const patch_rows = prepared.patch_rows;
    const decode_ns = prepared.decode_ns;
    const preprocess_ns = prepared.preprocess_ns;
    const patchify_ns = prepared.patchify_ns;
    if (collect_preprocess_evidence and prepared.projected != null) return error.InvalidPreparedImage;
    const preprocess_evidence: ?PreprocessEvidence = if (collect_preprocess_evidence) .{
        .source_width = prepared.source_width,
        .source_height = prepared.source_height,
        .resized_width = geometry.width,
        .resized_height = geometry.height,
        .grid = .{ .temporal = 1, .height = @intCast(geometry.grid_y), .width = @intCast(geometry.grid_x) },
        .patch_rows = geometry.patchCount(),
        .patch_columns = cfg.patch_size * cfg.patch_size * 3,
        .spatial_patch_f32le_sha256 = sha256F32LeHex(patch_rows),
        .positioned_embedding_f32le_sha256 = @as([64]u8, @splat(0)),
        .vision_trace_layer = null,
        .vision_trace_f32le_sha256 = null,
    } else null;
    const preprocess_spatial_patches = if (collect_preprocess_evidence)
        (allocator.dupe(f32, patch_rows) catch |zig017_err| {
            zig017_return_error = zig017_err;
            return zig017_err;
        })
    else
        null;
    errdefer if (preprocess_spatial_patches) |patches| allocator.free(patches);
    failed_stage = "patch_embedding";
    const embedded = embedSpatialPatchRows(cb, weights, cfg, prepared) catch |err| {
        zig017_return_error = err;
        return err;
    };
    defer cb.free(embedded);
    failed_stage = "position_embedding";
    var hidden = addInterpolatedPositionsTensor(cb, allocator, weights, embedded, cfg, geometry) catch |err| {
        zig017_return_error = err;
        return err;
    };
    defer cb.free(hidden);
    var completed_preprocess_evidence = preprocess_evidence;
    if (completed_preprocess_evidence) |*evidence| {
        const positioned_host = cb.toFloat32(hidden, allocator) catch |err| {
            zig017_return_error = err;
            return err;
        };
        defer allocator.free(positioned_host);
        evidence.positioned_embedding_f32le_sha256 = sha256F32LeHex(positioned_host);
    }
    // Keep exactly one owner for the current vision tensor. Every successful
    // stage replaces that owner only after freeing its predecessor, so all
    // later failures (including cancellation and backend allocation errors)
    // release the live tensor exactly once.
    if (cfg.is_qwen35 and cb.kind() == .metal) {
        if (try cb.ensureDeviceResident(hidden)) |resident| {
            cb.free(hidden);
            hidden = resident;
        }
    }
    const patch_embed_ns = profileLap(timing, &stage_started_at);

    failed_stage = "rope_positions";
    const positions = (visionPositions(allocator, geometry, cfg.spatial_merge) catch |zig017_err| {
        zig017_return_error = zig017_err;
        return zig017_err;
    });
    defer allocator.free(positions);
    const positions_ns = profileLap(timing, &stage_started_at);
    var deepstack = std.ArrayListUnmanaged(f32).empty;
    errdefer deepstack.deinit(allocator);
    const vision_trace_layer = if (collect_preprocess_evidence)
        platform.env.getenvUsize("ANTFLY_QWEN3VL_QUALIFICATION_TRACE_LAYER")
    else
        null;
    if (vision_trace_layer) |trace_layer| {
        if (trace_layer >= cfg.block_count) return zig017_failure: {
            zig017_return_error = error.InvalidQwen3VlQualificationTraceLayer;
            break :zig017_failure error.InvalidQwen3VlQualificationTraceLayer;
        };
    }
    var vision_trace_digest: ?[64]u8 = null;
    var next_tap: usize = 0;
    var blocks_ns: u64 = 0;
    var deepstack_ns: u64 = 0;
    const stream_frames = !collect_preprocess_evidence and limits.metal_frame_pipeline and cfg.is_qwen35 and cfg.require_metal_resident_vision and cfg.deepstack_len == 0 and !qwen3VlProfileEnabled() and platform.env.getenv("ANTFLY_QWEN3VL_QUALIFICATION_TRACE_LAYER") == null;
    var frame_group = VisionFrameGroup.init(cb, limits.metal_frame_blocks, stream_frames);
    defer frame_group.deinit();
    var framed_tail = false;
    const tower_scopes = VisionTowerScopes.begin(cb);
    defer tower_scopes.end();
    for (0..cfg.block_count) |layer| {
        // GGUF-backed projector weights bypass ComputeBackend.getWeight, so
        // retain explicit bounded checkpoints even when those weights cache.
        (cb.checkExecutionControl() catch |zig017_err| {
            zig017_return_error = zig017_err;
            return zig017_err;
        });
        failed_stage = "vision_block";
        failed_layer = layer;
        // Bound retained blocks by the larger admitted frame envelope.
        try frame_group.begin(cfg.is_qwen35 and cb.kind() == .metal and
            !platform.env.getenvBool("ANTFLY_METAL_DISABLE_QWEN35_VISION_FRAME"));
        const block_started_at = if (timing) monotonicNowNs() else 0;
        const next = (encoderBlock(cb, allocator, weights, cfg, hidden, positions, geometry.patchCount(), layer, 1) catch |zig017_err| {
            zig017_return_error = zig017_err;
            return zig017_err;
        });
        const previous = hidden;
        hidden = next;
        const last_block = layer + 1 == cfg.block_count;
        // The last block's frame also carries the final norm and the merge.
        if (last_block and vision_trace_layer == null and cfg.deepstack_len == 0 and frame_group.keepsTail()) {
            frame_group.hold(previous);
            framed_tail = true;
        } else try frame_group.finishBlock(previous, last_block);
        if (timing) blocks_ns +|= monotonicNowNs() -| block_started_at;
        if (vision_trace_layer != null and vision_trace_layer.? == layer) {
            const trace_host = (cb.toFloat32(hidden, allocator) catch |zig017_err| {
                zig017_return_error = zig017_err;
                return zig017_err;
            });
            defer allocator.free(trace_host);
            vision_trace_digest = sha256F32LeHex(trace_host);
        }
        if (next_tap < cfg.deepstack_len and cfg.deepstack_layers[next_tap] == layer) {
            const tap_started_at = if (timing) monotonicNowNs() else 0;
            const feature = (mergeProjected(cb, allocator, weights, cfg, hidden, geometry, layer) catch |zig017_err| {
                zig017_return_error = zig017_err;
                return zig017_err;
            });
            defer cb.free(feature);
            const host = (cb.toFloat32(feature, allocator) catch |zig017_err| {
                zig017_return_error = zig017_err;
                return zig017_err;
            });
            defer allocator.free(host);
            (deepstack.appendSlice(allocator, host) catch |zig017_err| {
                zig017_return_error = zig017_err;
                return zig017_err;
            });
            if (timing) deepstack_ns +|= monotonicNowNs() -| tap_started_at;
            next_tap += 1;
        }
    }
    stage_started_at = if (timing) monotonicNowNs() else 0;
    failed_layer = null;
    if (next_tap != cfg.deepstack_len) return zig017_failure: {
        zig017_return_error = error.InvalidGgufProjector;
        break :zig017_failure error.InvalidGgufProjector;
    };
    if (completed_preprocess_evidence) |*evidence| {
        evidence.vision_trace_layer = vision_trace_layer;
        evidence.vision_trace_f32le_sha256 = vision_trace_digest;
    }

    failed_stage = "post_norm";
    (cb.checkExecutionControl() catch |zig017_err| {
        zig017_return_error = zig017_err;
        return zig017_err;
    });
    if ((limits.metal_frame_blocks > 1 or limits.metal_frame_pipeline) and platform.env.getenvBool("ANTFLY_BENCH_LIGHTONOCR3"))
        std.debug.print("LIGHTONOCR3 vision_frame_blocks={d} vision_frame_submits={d} vision_frame_images=1\n", .{ limits.metal_frame_blocks, frame_group.submits });
    if (stream_frames and platform.env.getenvBool("ANTFLY_BENCH_LIGHTONOCR3"))
        std.debug.print("LIGHTONOCR3 vision_pipeline_enabled=1 vision_pipeline_submits={d} vision_pipeline_waits={d} vision_pipeline_overlaps={d}\n", .{ frame_group.submits, frame_group.waits, frame_group.overlaps });
    const post_norm = (layerNormNamed(cb, allocator, weights, hidden, "v.post_ln", cfg.vision_hidden, cfg.layer_norm_eps) catch |zig017_err| {
        zig017_return_error = zig017_err;
        return zig017_err;
    });
    if (framed_tail) frame_group.hold(hidden) else cb.free(hidden);
    hidden = post_norm;
    failed_stage = "final_merge";
    const projected = (mergeProjectedNamed(cb, allocator, weights, cfg, post_norm, geometry, "mm.0", "mm.2") catch |zig017_err| {
        zig017_return_error = zig017_err;
        return zig017_err;
    });
    if (framed_tail) frame_group.hold(hidden) else cb.free(hidden);
    hidden = projected;
    if (framed_tail) (frame_group.finishTail() catch |zig017_err| {
        zig017_return_error = zig017_err;
        return zig017_err;
    });
    failed_stage = if (publication == .device) "feature_publication" else "final_download";
    // A producer may be executing in an ordinal or borrowed arena. Publish
    // through the existing independent storage policy, never that raw view.
    // Optional quota denial has already selected host publication outside all
    // numerical lanes. Once this producer starts, allocation/copy/SDK errors
    // propagate through its actual cleanup owner without replaying the encoder.
    const device_output: ?CT = if (publication == .device)
        try cb.snapshotRows2DWithAdmission(allocator, projected, 0, geometry.tokenCount(), cfg.text_hidden, publication.device.capability, publication.device.cleanup)
    else
        null;
    errdefer if (device_output) |tensor| cb.freeWithCleanup(tensor, publication.device.cleanup);
    const embeddings: []f32 = if (device_output != null) &.{} else (cb.toFloat32(projected, allocator) catch |zig017_err| {
        zig017_return_error = zig017_err;
        return zig017_err;
    });
    const final_merge_ns = profileLap(timing, &stage_started_at);
    errdefer allocator.free(embeddings);
    const owned_deepstack = (deepstack.toOwnedSlice(allocator) catch |zig017_err| {
        zig017_return_error = zig017_err;
        return zig017_err;
    });
    errdefer allocator.free(owned_deepstack);
    if (platform.env.getenvBool("ANTFLY_BENCH_LIGHTONOCR3"))
        std.debug.print("LIGHTONOCR3 feature_publication={s} batch=1 rows={d}\n", .{ if (device_output != null) "device_admitted" else "host", geometry.tokenCount() });
    if (timing and !profile) std.debug.print("qwen3vl-host-timing: patches={d} decode_ms={d:.3} preprocess_ms={d:.3} patchify_ms={d:.3} patch_embed_ms={d:.3} positions_ms={d:.3} blocks_ms={d:.3} final_merge_ms={d:.3}\n", .{
        geometry.patchCount(),
        @as(f64, @floatFromInt(decode_ns)) / std.time.ns_per_ms,
        @as(f64, @floatFromInt(preprocess_ns)) / std.time.ns_per_ms,
        @as(f64, @floatFromInt(patchify_ns)) / std.time.ns_per_ms,
        @as(f64, @floatFromInt(patch_embed_ns)) / std.time.ns_per_ms,
        @as(f64, @floatFromInt(positions_ns)) / std.time.ns_per_ms,
        @as(f64, @floatFromInt(blocks_ns)) / std.time.ns_per_ms,
        @as(f64, @floatFromInt(final_merge_ns)) / std.time.ns_per_ms,
    });
    if (profile) {
        std.debug.print(
            "qwen3vl-projector-profile: patches={d} merged_tokens={d} decode_ms={d:.3} preprocess_ms={d:.3} patchify_ms={d:.3} patch_embed_ms={d:.3} positions_ms={d:.3} blocks_ms={d:.3} deepstack_ms={d:.3} final_merge_ms={d:.3} feature_publication={s} grid_t=1 grid_h={d} grid_w={d} patch_size={d} spatial_merge={d} host_patch_rows={d} host_patch_columns={d} host_source_f32_values={d} host_source_f32le_sha256={s} source_temporal_slices=1 resident_model_temporal_patch={d} pixel_source_storage=f32 resize_policy=pillow_bicubic_rgb8 source_rescale_f32_bits={x} source_mean={any} source_std={any} weight_compute_dtype=unavailable\n",
            .{
                geometry.patchCount(),
                geometry.tokenCount(),
                @as(f64, @floatFromInt(decode_ns)) / std.time.ns_per_ms,
                @as(f64, @floatFromInt(preprocess_ns)) / std.time.ns_per_ms,
                @as(f64, @floatFromInt(patchify_ns)) / std.time.ns_per_ms,
                @as(f64, @floatFromInt(patch_embed_ns)) / std.time.ns_per_ms,
                @as(f64, @floatFromInt(positions_ns)) / std.time.ns_per_ms,
                @as(f64, @floatFromInt(blocks_ns)) / std.time.ns_per_ms,
                @as(f64, @floatFromInt(deepstack_ns)) / std.time.ns_per_ms,
                @as(f64, @floatFromInt(final_merge_ns)) / std.time.ns_per_ms,
                if (device_output != null) "device_admitted" else "host",
                geometry.grid_y,
                geometry.grid_x,
                cfg.patch_size,
                cfg.spatial_merge,
                geometry.patchCount(),
                cfg.patch_size * cfg.patch_size * 3,
                patch_rows.len,
                sha256F32LeHex(patch_rows),
                @as(usize, if (weights.source == .resident) 2 else 0),
                @as(u32, @bitCast(@as(f32, 1.0 / 255.0))),
                cfg.image_mean,
                cfg.image_std,
            },
        );
    }
    return .{
        .embeddings = embeddings,
        .device_embeddings = device_output,
        .device_backend = if (device_output != null) DeviceFeatureOwner.init(cb) else null,
        .deepstack = owned_deepstack,
        .tokens = geometry.tokenCount(),
        .grid = .{ .temporal = 1, .height = @intCast(geometry.grid_y), .width = @intCast(geometry.grid_x) },
        .preprocess_evidence = completed_preprocess_evidence,
        .preprocess_spatial_patches = preprocess_spatial_patches,
    };
}

/// Stable qualification digest over the canonical little-endian f32 payload.
/// This is public so the generation acceptance lane can attest the exact
/// projector and DeepStack tensors handed to the decoder without serializing
/// multi-megabyte intermediates into JSON.
pub fn sha256F32LeHex(values: []const f32) [64]u8 {
    var hasher = std.crypto.hash.sha2.Sha256.init(.{});
    var bytes: [4]u8 = undefined;
    for (values) |value| {
        std.mem.writeInt(u32, &bytes, @bitCast(value), .little);
        hasher.update(&bytes);
    }
    var digest: [std.crypto.hash.sha2.Sha256.digest_length]u8 = undefined;
    hasher.final(&digest);
    return std.fmt.bytesToHex(digest, .lower);
}

const ResidentVisionScope = struct {
    cb: *const ComputeBackend,
    input: CT,
    owned: bool = false,
    enabled: bool = false,
    previous: bool = false,

    fn begin(cb: *const ComputeBackend, cfg: Config, input: CT) !ResidentVisionScope {
        var scope = ResidentVisionScope{ .cb = cb, .input = input };
        if (!cfg.require_metal_resident_vision) return scope;
        if (cb.kind() != .metal) return error.PreparedVisionUnavailable;
        if (comptime @import("build_options").enable_metal) {
            const M = metal_compute_mod.MetalCompute;
            if (!M.debugHasDeviceTensor(cb, input)) {
                scope.input = (try M.makeDeviceResident(cb, input)) orelse return error.PreparedVisionUnavailable;
                scope.owned = true;
            }
            scope.previous = M.requireQwenVisionResident(cb, true);
            scope.enabled = true;
            return scope;
        }
        return error.PreparedVisionUnavailable;
    }

    fn deinit(scope: *ResidentVisionScope) void {
        if (scope.enabled) _ = metal_compute_mod.MetalCompute.requireQwenVisionResident(scope.cb, scope.previous);
        if (scope.owned) scope.cb.free(scope.input);
    }
};

// Hugging Face uses config.hidden_act in vision blocks. Patch mergers
// deliberately retain their separate nn.GELU() (exact-erf) operation.
fn tryLightOnVisionNormQkv(cb: *const ComputeBackend, weights: *WeightCache, cfg: Config, input: CT, rows: usize, layer: usize) !?CT {
    if (comptime !build_options.enable_cuda) return null;
    if (!cb.isDirect(.cuda) or !cfg.is_qwen35) return null;
    const compute: *const @import("../ops/cuda/cuda_compute.zig").CudaCompute = @ptrCast(@alignCast(cb.ptr));
    if (!compute.lightOnVisionQkvEnabled()) return null;
    var name: [128]u8 = undefined;
    const norm_w = try weights.weight(try std.fmt.bufPrint(&name, "v.blk.{d}.ln1.weight", .{layer}));
    const norm_b = try weights.weight(try std.fmt.bufPrint(&name, "v.blk.{d}.ln1.bias", .{layer}));
    const qkv_w = try weights.linear(try std.fmt.bufPrint(&name, "v.blk.{d}.attn_qkv.weight", .{layer}), cfg.vision_hidden, cfg.vision_hidden * 3);
    const qkv_b = try weights.weight(try std.fmt.bufPrint(&name, "v.blk.{d}.attn_qkv.bias", .{layer}));
    return @import("../ops/cuda/cuda_compute.zig").CudaCompute.lightOnVisionNormQkv(cb, input, .{ norm_w, norm_b, qkv_w, qkv_b }, rows, cfg.vision_hidden, cfg.layer_norm_eps);
}

fn tryLightOnVisionMlp(
    cb: *const ComputeBackend,
    weights: *WeightCache,
    cfg: Config,
    input: CT,
    rows: usize,
    layer: usize,
) !?CT {
    if (comptime !@import("build_options").enable_cuda) return null;
    if (!cb.isDirect(.cuda) or !cfg.is_qwen35 or !cfg.block_gelu_tanh) return null;
    const compute: *const @import("../ops/cuda/cuda_compute.zig").CudaCompute = @ptrCast(@alignCast(cb.ptr));
    if (!compute.lightOnVisionMlpEnabled()) return null;
    var name: [128]u8 = undefined;
    const norm_w = try weights.weight(try std.fmt.bufPrint(&name, "v.blk.{d}.ln2.weight", .{layer}));
    const norm_b = try weights.weight(try std.fmt.bufPrint(&name, "v.blk.{d}.ln2.bias", .{layer}));
    const up_w = try weights.linear(try std.fmt.bufPrint(&name, "v.blk.{d}.ffn_up.weight", .{layer}), cfg.vision_hidden, cfg.intermediate);
    const up_b = try weights.weight(try std.fmt.bufPrint(&name, "v.blk.{d}.ffn_up.bias", .{layer}));
    const down_w = try weights.linear(try std.fmt.bufPrint(&name, "v.blk.{d}.ffn_down.weight", .{layer}), cfg.intermediate, cfg.vision_hidden);
    const down_b = try weights.weight(try std.fmt.bufPrint(&name, "v.blk.{d}.ffn_down.bias", .{layer}));
    return @import("../ops/cuda/cuda_compute.zig").CudaCompute.lightOnVisionMlp(cb, input, .{ norm_w, norm_b, up_w, up_b, down_w, down_b }, rows, cfg.vision_hidden, cfg.intermediate, cfg.layer_norm_eps);
}

/// Pages above this many patches run each block's MLP in row chunks of this
/// size, so the up-projection and its activation hold one chunk's rows rather
/// than the page's (a 65,536-patch page would otherwise hold two 768 MiB
/// intermediates on the 0.8B tower). Each row's arithmetic is unchanged.
pub const vision_mlp_chunk_rows: usize = 16_384;

fn visionMlpChunkBytes(hidden: usize, intermediate: usize) !usize {
    // Per row: F32 norm, down-projection and sum (3 x hidden), F32
    // up-projection and activation (2 x intermediate), and a half pack of
    // the wider input.
    const per_row = try admissionAdd(try admissionMul(hidden, 3 * @sizeOf(f32)), try admissionMul(intermediate, 2 * @sizeOf(f32) + @sizeOf(u16)));
    return admissionMul(vision_mlp_chunk_rows, per_row);
}

fn visionMlpRowChunked(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    weights: *WeightCache,
    cfg: Config,
    residual: CT,
    rows: usize,
    layer: usize,
) !?CT {
    if (rows <= vision_mlp_chunk_rows or cb.kind() != .metal or !cb.supportsCopyRows2D()) return null;
    const output = (try cb.allocUninitF32Shape(&.{ @intCast(rows), @intCast(cfg.vision_hidden) })) orelse return null;
    errdefer cb.free(output);
    var ln2_buf: [96]u8 = undefined;
    var up_buf: [96]u8 = undefined;
    var down_buf: [96]u8 = undefined;
    const ln2_prefix = try std.fmt.bufPrint(&ln2_buf, "v.blk.{d}.ln2", .{layer});
    const up_prefix = try std.fmt.bufPrint(&up_buf, "v.blk.{d}.ffn_up", .{layer});
    const down_prefix = try std.fmt.bufPrint(&down_buf, "v.blk.{d}.ffn_down", .{layer});
    var start: usize = 0;
    while (start < rows) : (start += vision_mlp_chunk_rows) {
        const count = @min(vision_mlp_chunk_rows, rows - start);
        const part = try cb.sliceRows2D(allocator, residual, start, count, cfg.vision_hidden);
        defer cb.free(part);
        const normed = try layerNormNamed(cb, allocator, weights, part, ln2_prefix, cfg.vision_hidden, cfg.layer_norm_eps);
        defer cb.free(normed);
        const up = try linearNamed(cb, allocator, weights, cfg.is_qwen35, normed, up_prefix, count, cfg.vision_hidden, cfg.intermediate);
        defer cb.free(up);
        const activated = try visionBlockActivation(cb, cfg, up);
        defer cb.free(activated);
        const down = try linearNamed(cb, allocator, weights, cfg.is_qwen35, activated, down_prefix, count, cfg.intermediate, cfg.vision_hidden);
        defer cb.free(down);
        const sum = try cb.add(part, down);
        defer cb.free(sum);
        if (!try cb.copyRows2D(allocator, output, start, sum, 0, count, cfg.vision_hidden)) return error.UnsupportedResidentQwenVision;
    }
    return output;
}

fn visionBlockActivation(cb: *const ComputeBackend, cfg: Config, input: CT) !CT {
    if (cfg.block_gelu_tanh) return cb.gelu(input);
    return (try cb.geluExact(input)) orelse try cb.gelu(input);
}

fn tryLightOnBf16VisionBlock(cb: *const ComputeBackend, weights: *WeightCache, cfg: Config, input: CT, positions: []const u32, rows: usize, layer: usize, image_batch: usize) !?CT {
    if (comptime !build_options.enable_cuda) return null;
    const Cuda = @import("../ops/cuda/cuda_compute.zig").CudaCompute;
    if (!cfg.is_qwen35 or cfg.deepstack_len != 0 or !cfg.block_gelu_tanh or !Cuda.lightOnBf16VisionEnabled(cb)) return null;
    const keys = [_][]const u8{ "ln1.weight", "ln1.bias", "attn_qkv.weight", "attn_qkv.bias", "attn_out.weight", "attn_out.bias", "ln2.weight", "ln2.bias", "ffn_up.weight", "ffn_up.bias", "ffn_down.weight", "ffn_down.bias" };
    var tensors: [12]CT = undefined;
    var name: [128]u8 = undefined;
    for (keys, 0..) |key, index| {
        const full = try std.fmt.bufPrint(&name, "v.blk.{d}.{s}", .{ layer, key });
        tensors[index] = switch (index) {
            2 => try weights.linear(full, cfg.vision_hidden, 3 * cfg.vision_hidden),
            4 => try weights.linear(full, cfg.vision_hidden, cfg.vision_hidden),
            8 => try weights.linear(full, cfg.vision_hidden, cfg.intermediate),
            10 => try weights.linear(full, cfg.intermediate, cfg.vision_hidden),
            else => try weights.weight(full),
        };
    }
    return Cuda.lightOnBf16VisionBlock(cb, input, tensors, positions, rows, cfg.vision_hidden, cfg.intermediate, image_batch, cfg.layer_norm_eps, cfg.rope_theta);
}

/// A block frame committed whole reaches the device only after the host has
/// encoded all of it and the system has made every buffer it names resident
/// (the first block of a pass allocates its scratch new: about 8 ms at 8,320
/// patches). Each part of a block now goes to the device as it is encoded, so
/// only the first part waits for either. The frame, its storage and its wait
/// are unchanged. `ANTFLY_QWEN35_VISION_DISABLE_BLOCK_STREAM=1` commits each
/// block whole again.
fn visionBlockStreamPoint(cb: *const ComputeBackend, cfg: Config) void {
    if (!cfg.is_qwen35 or cb.kind() != .metal) return;
    if (platform.env.getenvBool("ANTFLY_QWEN35_VISION_DISABLE_BLOCK_STREAM")) return;
    cb.decoderRuntimeStreamFrame();
}

fn encoderBlock(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    weights: *WeightCache,
    cfg: Config,
    input_ct: CT,
    positions: []const u32,
    token_count: usize,
    layer: usize,
    image_batch: usize,
) !CT {
    if (cfg.precision == .standard) {
        if (try tryLightOnBf16VisionBlock(cb, weights, cfg, input_ct, positions, token_count, layer, image_batch)) |compact| return compact;
    }
    // A rejected vendor plan must remain on the bounded portable path even
    // when an earlier compact block returned BF16. Widen once for both norm
    // and residual consumers rather than letting them see mixed dtypes.
    const expanded_input: ?CT = if (comptime build_options.enable_cuda)
        try @import("../ops/cuda/cuda_compute.zig").CudaCompute.lightOnVisionBf16ToF32(cb, input_ct)
    else
        null;
    defer if (expanded_input) |expanded| cb.free(expanded);
    var resident_scope = try ResidentVisionScope.begin(cb, cfg, expanded_input orelse input_ct);
    defer resident_scope.deinit();
    const input = resident_scope.input;
    const owns_encoder_scope = if (cfg.is_qwen35)
        try metal_compute_mod.MetalCompute.beginOcrEncoderScope(cb, .vision)
    else
        false;
    defer if (owns_encoder_scope) cb.decoderRuntimeEndPlannedComputeScope();
    var zig017_return_error: ?anyerror = null;
    const profile = qwen3VlProfileEnabled();
    var stage_started_at = if (profile) monotonicNowNs() else 0;
    var failed_stage: []const u8 = "ln1";
    errdefer if (zig017_return_error) |err| if (profile) std.debug.print(
        "qwen3vl-vision-block-error: layer={d} stage={s} error={s}\n",
        .{ layer, failed_stage, @errorName(err) },
    );
    var prefix_buf: [96]u8 = undefined;
    const ln1_prefix = (std.fmt.bufPrint(&prefix_buf, "v.blk.{d}.ln1", .{layer}) catch |zig017_err| {
        zig017_return_error = zig017_err;
        return zig017_err;
    });
    var projected_qkv = if (cfg.precision != .standard) null else try tryLightOnVisionNormQkv(cb, weights, cfg, input, token_count, layer);
    defer if (projected_qkv) |projected| cb.free(projected);
    const normed1: ?CT = if (projected_qkv == null) (layerNormNamed(cb, allocator, weights, input, ln1_prefix, cfg.vision_hidden, cfg.layer_norm_eps) catch |zig017_err| {
        zig017_return_error = zig017_err;
        return zig017_err;
    }) else null;
    defer if (normed1) |normalized| cb.free(normalized);
    const ln1_ns = profileLap(profile, &stage_started_at);
    failed_stage = "attention";
    var attention_has_residual = false;
    const attn = (visionAttention(cb, allocator, weights, cfg, normed1 orelse input, positions, token_count, layer, image_batch, projected_qkv, input, &attention_has_residual) catch |zig017_err| {
        zig017_return_error = zig017_err;
        return zig017_err;
    });
    defer if (!attention_has_residual) cb.free(attn);
    // Attention has submitted every QKV consumer. Release its borrowed input
    // before the MLP starts so fusion does not extend the large QKV lifetime.
    if (projected_qkv) |projected| {
        cb.free(projected);
        projected_qkv = null;
    }
    const attention_ns = profileLap(profile, &stage_started_at);
    failed_stage = "attention_residual";
    const residual1 = if (attention_has_residual) attn else try cfg.precision.publish(cb, (cb.add(input, attn) catch |zig017_err| {
        zig017_return_error = zig017_err;
        return zig017_err;
    }));
    errdefer cb.free(residual1);
    const attention_residual_ns = profileLap(profile, &stage_started_at);
    visionBlockStreamPoint(cb, cfg);

    const ln2_prefix = (std.fmt.bufPrint(&prefix_buf, "v.blk.{d}.ln2", .{layer}) catch |zig017_err| {
        zig017_return_error = zig017_err;
        return zig017_err;
    });
    if (cfg.precision == .standard) {
        if (try tryLightOnVisionMlp(cb, weights, cfg, residual1, token_count, layer)) |fused| {
            cb.free(residual1);
            return fused;
        }
    }
    if (try visionMlpRowChunked(cb, allocator, weights, cfg, residual1, token_count, layer)) |chunked| {
        cb.free(residual1);
        return chunked;
    }
    failed_stage = "ln2";
    const normed2 = (layerNormNamed(cb, allocator, weights, residual1, ln2_prefix, cfg.vision_hidden, cfg.layer_norm_eps) catch |zig017_err| {
        zig017_return_error = zig017_err;
        return zig017_err;
    });
    defer cb.free(normed2);
    const ln2_ns = profileLap(profile, &stage_started_at);
    const fc1_prefix = (std.fmt.bufPrint(&prefix_buf, "v.blk.{d}.ffn_up", .{layer}) catch |zig017_err| {
        zig017_return_error = zig017_err;
        return zig017_err;
    });
    failed_stage = "fc1";
    var fc1: ?CT = try cfg.precision.publish(cb, (linearNamed(cb, allocator, weights, cfg.is_qwen35, normed2, fc1_prefix, token_count, cfg.vision_hidden, cfg.intermediate) catch |zig017_err| {
        zig017_return_error = zig017_err;
        return zig017_err;
    }));
    defer if (fc1) |source| cb.free(source);
    const fc1_ns = profileLap(profile, &stage_started_at);
    visionBlockStreamPoint(cb, cfg);
    failed_stage = "gelu";
    const consumed = if (cfg.block_gelu_tanh and cb.kind() == .native) try cb.unaryConsume(.gelu, fc1.?) else null;
    const activated = consumed orelse (visionBlockActivation(cb, cfg, fc1.?) catch |zig017_err| {
        zig017_return_error = zig017_err;
        return zig017_err;
    });
    if (consumed == fc1 and consumed != null) fc1 = null;
    defer cb.free(activated);
    const activation_ns = profileLap(profile, &stage_started_at);
    const fc2_prefix = (std.fmt.bufPrint(&prefix_buf, "v.blk.{d}.ffn_down", .{layer}) catch |zig017_err| {
        zig017_return_error = zig017_err;
        return zig017_err;
    });
    failed_stage = "fc2";
    const fc2 = try cfg.precision.publish(cb, (linearNamed(cb, allocator, weights, cfg.is_qwen35, activated, fc2_prefix, token_count, cfg.intermediate, cfg.vision_hidden) catch |zig017_err| {
        zig017_return_error = zig017_err;
        return zig017_err;
    }));
    defer cb.free(fc2);
    const fc2_ns = profileLap(profile, &stage_started_at);
    failed_stage = "ffn_residual";
    const output = try cfg.precision.publish(cb, (cb.add(residual1, fc2) catch |zig017_err| {
        zig017_return_error = zig017_err;
        return zig017_err;
    }));
    cb.free(residual1);
    const ffn_residual_ns = profileLap(profile, &stage_started_at);
    if (profile) {
        std.debug.print(
            "qwen3vl-vision-block-profile: layer={d} ln1_ms={d:.3} attention_ms={d:.3} attn_add_ms={d:.3} ln2_ms={d:.3} fc1_ms={d:.3} activation_ms={d:.3} fc2_ms={d:.3} ffn_add_ms={d:.3}\n",
            .{
                layer,
                @as(f64, @floatFromInt(ln1_ns)) / std.time.ns_per_ms,
                @as(f64, @floatFromInt(attention_ns)) / std.time.ns_per_ms,
                @as(f64, @floatFromInt(attention_residual_ns)) / std.time.ns_per_ms,
                @as(f64, @floatFromInt(ln2_ns)) / std.time.ns_per_ms,
                @as(f64, @floatFromInt(fc1_ns)) / std.time.ns_per_ms,
                @as(f64, @floatFromInt(activation_ns)) / std.time.ns_per_ms,
                @as(f64, @floatFromInt(fc2_ns)) / std.time.ns_per_ms,
                @as(f64, @floatFromInt(ffn_residual_ns)) / std.time.ns_per_ms,
            },
        );
    }
    return output;
}

const VisionOutputWeights = struct {
    weight: CT,
    bias: CT,

    fn load(cache: *WeightCache, cfg: Config, layer: usize) !VisionOutputWeights {
        var name: [96]u8 = undefined;
        return .{
            .weight = try cache.linear(try std.fmt.bufPrint(&name, "v.blk.{d}.attn_out.weight", .{layer}), cfg.vision_hidden, cfg.vision_hidden),
            .bias = try cache.weight(try std.fmt.bufPrint(&name, "v.blk.{d}.attn_out.bias", .{layer})),
        };
    }
};

fn visionAttention(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    weights: *WeightCache,
    cfg: Config,
    input: CT,
    positions: []const u32,
    token_count: usize,
    layer: usize,
    image_batch: usize,
    projected_qkv: ?CT,
    residual: CT,
    residual_fused: *bool,
) !CT {
    var zig017_return_error: ?anyerror = null;
    const profile = qwen3VlProfileEnabled();
    var stage_started_at = if (profile) monotonicNowNs() else 0;
    var failed_stage: []const u8 = "qkv";
    errdefer if (zig017_return_error) |err| if (profile) std.debug.print(
        "qwen3vl-vision-attention-error: layer={d} stage={s} error={s}\n",
        .{ layer, failed_stage, @errorName(err) },
    );
    var buf: [96]u8 = undefined;
    const qkv_prefix = (std.fmt.bufPrint(&buf, "v.blk.{d}.attn_qkv", .{layer}) catch |zig017_err| {
        zig017_return_error = zig017_err;
        return zig017_err;
    });
    const qkv = projected_qkv orelse try cfg.precision.publish(cb, (linearNamed(cb, allocator, weights, cfg.is_qwen35, input, qkv_prefix, token_count, cfg.vision_hidden, cfg.vision_hidden * 3) catch |zig017_err| {
        zig017_return_error = zig017_err;
        return zig017_err;
    }));
    defer if (projected_qkv == null) cb.free(qkv);
    const qkv_ns = profileLap(profile, &stage_started_at);
    visionBlockStreamPoint(cb, cfg);
    var split_rope_ns: u64 = 0;
    failed_stage = "attention";
    const fused_weights = if (build_options.enable_cuda and cfg.is_qwen35 and cb.kind() == .cuda) try VisionOutputWeights.load(weights, cfg, layer) else null;
    const attended = attended: {
        if (build_options.enable_cuda and cfg.precision == .standard) {
            if (try @import("../ops/cuda/cuda_compute.zig").CudaCompute.lightOnVisionAttention(cb, qkv, positions, image_batch, token_count, cfg.head_count, cfg.headDim(), cfg.rope_theta, if (fused_weights) |w| .{ .weight = w.weight, .bias = w.bias, .residual = residual } else null, residual_fused)) |fused| {
                if (residual_fused.*) return fused;
                break :attended fused;
            }
        }
        const planes = prepare: {
            if (try cb.splitRotaryQkv(qkv, token_count, cfg.vision_hidden, cfg.headDim(), cfg.rope_theta, positions)) |rotated| {
                if (profile or (layer == 0 and platform.env.getenvBool("ANTFLY_BENCH_LIGHTONOCR3"))) std.debug.print("qwen3vl-vision-packed-rotary: layer={d} rows={d} heads={d}\n", .{ layer, token_count, cfg.head_count });
                break :prepare rotated;
            }
            const split = if (cb.kind() == .cuda and cb.vtable.splitLastDim3 != null)
                try cb.splitLastDim3(allocator, qkv, token_count, cfg.vision_hidden)
            else sliced: {
                // Preserve resident slices on providers whose generic split can
                // use host storage. CUDA's three-plane dispatch writes them once.
                const first = try cb.sliceLastDim(qkv, 0, cfg.vision_hidden);
                errdefer cb.free(first);
                const second = try cb.sliceLastDim(qkv, cfg.vision_hidden, cfg.vision_hidden * 2);
                errdefer cb.free(second);
                const third = try cb.sliceLastDim(qkv, cfg.vision_hidden * 2, cfg.vision_hidden * 3);
                break :sliced ops.SplitLastDim3Result{ .first = first, .second = second, .third = third };
            };
            defer cb.free(split.first);
            defer cb.free(split.second);
            errdefer cb.free(split.third);
            const q = (try cb.visionRope(split.first, token_count, cfg.headDim(), cfg.rope_theta, positions)) orelse return error.UnsupportedVisionRopeBackend;
            errdefer cb.free(q);
            const k = (try cb.visionRope(split.second, token_count, cfg.headDim(), cfg.rope_theta, positions)) orelse return error.UnsupportedVisionRopeBackend;
            break :prepare ops.SplitLastDim3Result{ .first = q, .second = k, .third = split.third };
        };
        defer cb.free(planes.first);
        defer cb.free(planes.second);
        defer cb.free(planes.third);
        // The split planes can share storage. Keep their ownership intact.
        const q = if (cfg.precision != .standard) try cb.tryRoundBf16F32(planes.first) orelse return error.UnsupportedResidentQwenVision else planes.first;
        defer if (cfg.precision != .standard) cb.free(q);
        const k = if (cfg.precision != .standard) try cb.tryRoundBf16F32(planes.second) orelse return error.UnsupportedResidentQwenVision else planes.second;
        defer if (cfg.precision != .standard) cb.free(k);
        split_rope_ns = profileLap(profile, &stage_started_at);
        if (cfg.is_qwen35 and cb.kind() == .native) {
            const native = @import("../ops/native_compute.zig");
            if (try cb.observeBackendEntry(.encoder_attention, &native.tryBf16UnmaskedAttention, .{ cb, planes.first, planes.second, planes.third, image_batch, token_count / image_batch, cfg.head_count, cfg.headDim() })) |result| break :attended result;
        }
        break :attended try cb.scaledDotProductAttentionQwen3VlVision(q, k, planes.third, image_batch, token_count / image_batch, cfg.head_count, cfg.headDim());
    };
    defer cb.free(attended);
    const sdpa_ns = profileLap(profile, &stage_started_at);
    failed_stage = "output_projection";
    try cb.checkExecutionControl();
    const projection = fused_weights orelse try VisionOutputWeights.load(weights, cfg, layer);
    const output = output: {
        if (comptime build_options.enable_cuda) {
            if (cfg.is_qwen35 and cfg.precision == .standard) {
                if (try @import("../ops/cuda/cuda_compute.zig").CudaCompute.lightOnVisionOutputResidual(cb, attended, projection.weight, projection.bias, residual, token_count, cfg.vision_hidden)) |fused| {
                    residual_fused.* = true;
                    break :output fused;
                }
            }
        }
        break :output try cfg.precision.publish(cb, try visionLinear(cb, cfg.is_qwen35, attended, projection.weight, projection.bias, token_count, cfg.vision_hidden, cfg.vision_hidden));
    };
    if (profile) std.debug.print("qwen3vl-vision-attention-profile: layer={d} qkv_ms={d:.3} split_rope_ms={d:.3} sdpa_ms={d:.3} out_ms={d:.3}\n", .{
        layer,
        @as(f64, @floatFromInt(qkv_ns)) / std.time.ns_per_ms,
        @as(f64, @floatFromInt(split_rope_ns)) / std.time.ns_per_ms,
        @as(f64, @floatFromInt(sdpa_ns)) / std.time.ns_per_ms,
        @as(f64, @floatFromInt(profileLap(profile, &stage_started_at))) / std.time.ns_per_ms,
    });
    return output;
}

fn mergeProjected(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    weights: *WeightCache,
    cfg: Config,
    hidden: CT,
    geometry: Geometry,
    layer: usize,
) !CT {
    var norm_buf: [96]u8 = undefined;
    var fc1_buf: [96]u8 = undefined;
    var fc2_buf: [96]u8 = undefined;
    const norm = try std.fmt.bufPrint(&norm_buf, "v.deepstack.{d}.norm", .{layer});
    const fc1 = try std.fmt.bufPrint(&fc1_buf, "v.deepstack.{d}.fc1", .{layer});
    const fc2 = try std.fmt.bufPrint(&fc2_buf, "v.deepstack.{d}.fc2", .{layer});
    const merged = try cb.reshape2D(
        allocator,
        hidden,
        geometry.patchCount(),
        cfg.vision_hidden,
        geometry.tokenCount(),
        cfg.mergedHidden(),
    );
    defer cb.free(merged);
    const normed = try layerNormNamed(cb, allocator, weights, merged, norm, cfg.mergedHidden(), cfg.layer_norm_eps);
    defer cb.free(normed);
    const first = try linearNamed(cb, allocator, weights, false, normed, fc1, geometry.tokenCount(), cfg.mergedHidden(), cfg.mergedHidden());
    defer cb.free(first);
    const activated = try cb.geluExact(first) orelse try cb.gelu(first);
    defer cb.free(activated);
    return linearNamed(cb, allocator, weights, false, activated, fc2, geometry.tokenCount(), cfg.mergedHidden(), cfg.text_hidden);
}

fn mergeProjectedNamed(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    weights: *WeightCache,
    cfg: Config,
    hidden_ct: CT,
    geometry: Geometry,
    fc1_prefix: []const u8,
    fc2_prefix: []const u8,
) !CT {
    return mergeProjectedRows(cb, allocator, weights, cfg, hidden_ct, geometry.patchCount(), geometry.tokenCount(), fc1_prefix, fc2_prefix);
}

fn mergeProjectedRows(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    weights: *WeightCache,
    cfg: Config,
    hidden_ct: CT,
    patch_rows: usize,
    visual_rows: usize,
    fc1_prefix: []const u8,
    fc2_prefix: []const u8,
) !CT {
    var resident_scope = try ResidentVisionScope.begin(cb, cfg, hidden_ct);
    defer resident_scope.deinit();
    const hidden = resident_scope.input;
    const merged = try cb.reshape2D(
        allocator,
        hidden,
        patch_rows,
        cfg.vision_hidden,
        visual_rows,
        cfg.mergedHidden(),
    );
    defer cb.free(merged);
    const fc1 = try cfg.precision.publish(cb, try linearNamed(cb, allocator, weights, false, merged, fc1_prefix, visual_rows, cfg.mergedHidden(), cfg.mergedHidden()));
    defer cb.free(fc1);
    const activated = try cb.geluExact(fc1) orelse try cb.gelu(fc1);
    defer cb.free(activated);
    return linearNamed(cb, allocator, weights, false, activated, fc2_prefix, visual_rows, cfg.mergedHidden(), cfg.text_hidden);
}

/// What every block frame of one tower pass shares on Metal.
///
/// A block's two norms each took two blits the host waited for; their scale
/// and shift now sit in host-visible storage
/// (`ANTFLY_QWEN35_VISION_DISABLE_HOST_NORM_SLOTS=1` restores the blits).
///
/// Each block is one awaited frame, and every buffer a frame allocated was
/// new memory the system zero-filled before the device could start: about
/// 12 ms a block at 8,320 patches with the device idle. The pass keeps the
/// scratch a block releases, up to `ANTFLY_QWEN35_VISION_FRAME_SCRATCH_MB`
/// (1024, 0 turns it off), for the next block and returns it when the
/// pass ends.
const VisionTowerScopes = struct {
    const MetalCompute = if (build_options.enable_metal) @import("../ops/metal_compute.zig").MetalCompute else void;
    norms: if (build_options.enable_metal) ?MetalCompute.HostVisibleLayerNormScope else void,
    scratch: if (build_options.enable_metal) ?MetalCompute.FrameScratchScope else void,

    fn begin(cb: *const ComputeBackend) VisionTowerScopes {
        if (comptime !build_options.enable_metal) return .{ .norms = {}, .scratch = {} };
        if (cb.kind() != .metal) return .{ .norms = null, .scratch = null };
        return .{
            .norms = if (platform.env.getenvBool("ANTFLY_QWEN35_VISION_DISABLE_HOST_NORM_SLOTS")) null else MetalCompute.beginHostVisibleLayerNormScope(cb),
            .scratch = MetalCompute.beginFrameScratchScope(cb, platform.env.getenvUsize("ANTFLY_QWEN35_VISION_FRAME_SCRATCH_MB") orelse 1024),
        };
    }

    fn end(self: VisionTowerScopes) void {
        if (comptime !build_options.enable_metal) return;
        if (self.scratch) |scope| scope.deinit();
        if (self.norms) |scope| scope.deinit();
    }
};

fn layerNormNamed(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    weights: *WeightCache,
    input: CT,
    prefix: []const u8,
    dim: usize,
    eps: f32,
) !CT {
    const weight_name = try std.fmt.allocPrint(allocator, "{s}.weight", .{prefix});
    defer allocator.free(weight_name);
    const bias_name = try std.fmt.allocPrint(allocator, "{s}.bias", .{prefix});
    defer allocator.free(bias_name);
    const weight = try weights.weight(weight_name);
    const bias = try weights.weight(bias_name);
    if (comptime build_options.enable_cuda) if (try @import("../ops/cuda/cuda_compute.zig").CudaCompute.lightOnVisionBf16ToF32(cb, input)) |expanded| {
        defer cb.free(expanded);
        return cb.layerNorm(expanded, weight, bias, dim, eps);
    };
    return cb.layerNorm(input, weight, bias, dim, eps);
}

fn visionLinear(cb: *const ComputeBackend, allow_reduced: bool, input: CT, weight: CT, bias: CT, rows: usize, depth: usize, columns: usize) !CT {
    // Metal's resident vision projections serve up to the qualified page's
    // 16,384 rows; a larger page projects in chunks of that many rows.
    if (cb.kind() == .metal and rows > vision_mlp_chunk_rows and cb.supportsCopyRows2D()) {
        const output = (try cb.allocUninitF32Shape(&.{ @intCast(rows), @intCast(columns) })) orelse return error.UnsupportedResidentQwenVision;
        errdefer cb.free(output);
        var start: usize = 0;
        while (start < rows) : (start += vision_mlp_chunk_rows) {
            const count = @min(vision_mlp_chunk_rows, rows - start);
            const part = try cb.sliceRows2D(std.heap.page_allocator, input, start, count, depth);
            defer cb.free(part);
            const projected = try cb.linear(part, weight, bias, count, depth, columns);
            defer cb.free(projected);
            if (!try cb.copyRows2D(std.heap.page_allocator, output, start, projected, 0, count, columns)) return error.UnsupportedResidentQwenVision;
        }
        return output;
    }
    if (allow_reduced and cb.kind() == .native) {
        if (try @import("../ops/native_compute.zig").tryBf16DenseProjection(cb, input, weight, bias, rows, depth, columns)) |result| return result;
    }
    return cb.linear(input, weight, bias, rows, depth, columns);
}

fn linearNamed(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    weights: *WeightCache,
    allow_reduced: bool,
    input: CT,
    prefix: []const u8,
    rows: usize,
    in_dim: usize,
    out_dim: usize,
) !CT {
    var zig017_return_error: ?anyerror = null;
    const profile = qwen3VlProfileEnabled();
    var failed_stage: []const u8 = "weight";
    errdefer if (zig017_return_error) |err| if (profile) std.debug.print(
        "qwen3vl-linear-error: prefix={s} stage={s} error={s}\n",
        .{ prefix, failed_stage, @errorName(err) },
    );
    const weight_name = (std.fmt.allocPrint(allocator, "{s}.weight", .{prefix}) catch |zig017_err| {
        zig017_return_error = zig017_err;
        return zig017_err;
    });
    defer allocator.free(weight_name);
    const bias_name = (std.fmt.allocPrint(allocator, "{s}.bias", .{prefix}) catch |zig017_err| {
        zig017_return_error = zig017_err;
        return zig017_err;
    });
    defer allocator.free(bias_name);
    const weight = (weights.linear(weight_name, in_dim, out_dim) catch |zig017_err| {
        zig017_return_error = zig017_err;
        return zig017_err;
    });
    failed_stage = "bias";
    const bias = (weights.weight(bias_name) catch |zig017_err| {
        zig017_return_error = zig017_err;
        return zig017_err;
    });
    failed_stage = "linear";
    return visionLinear(cb, allow_reduced, input, weight, bias, rows, in_dim, out_dim) catch |zig017_err| {
        zig017_return_error = zig017_err;
        return zig017_err;
    };
}

fn loadPatchWeight(
    cb: *const ComputeBackend,
    store: *tensor_store_mod.GgufStore,
    name: []const u8,
    cfg: Config,
) !CT {
    var loaded = try projector_common.loadTensorF32(store, name);
    defer loaded.deinit();
    if (loaded.shape.len != 4 or loaded.shape[0] != cfg.vision_hidden or loaded.shape[1] != 3 or
        loaded.shape[2] != cfg.patch_size or loaded.shape[3] != cfg.patch_size)
    {
        return error.InvalidTensorShape;
    }
    const shape = [_]i32{ @intCast(cfg.vision_hidden), @intCast(cfg.patch_size * cfg.patch_size * 3) };
    return cb.fromFloat32Shape(loaded.data, &shape);
}

/// Write one quantized RGB row straight into the model's merge-major C,H,W
/// patches. Each sample uses the same F32 normalization table as dense RGB.
const PatchRowWriter = struct {
    output: []f32,
    normalization: [3][256]f32,
    geometry: Geometry,
    patch: usize,
    merge: usize,
    profile: bool,
    elapsed_ns: u64 = 0,

    pub fn writeRow(self: *@This(), y: usize, pixels: []const u8, channels: usize) void {
        const started = if (self.profile) monotonicNowNs() else 0;
        switch (channels) {
            3 => self.writeRgb(y, pixels, 3),
            4 => self.writeRgb(y, pixels, 4),
            else => unreachable,
        }
        // Bands of rows are written from several threads at once.
        if (self.profile) _ = @atomicRmw(u64, &self.elapsed_ns, .Add, monotonicNowNs() -| started, .monotonic);
    }

    fn writeRgb(self: *@This(), y: usize, pixels: []const u8, comptime channels: usize) void {
        const patch = self.patch;
        const merge = self.merge;
        const plane = patch * patch;
        const patch_y = y / patch;
        const first = (patch_y / merge * self.geometry.merged_x * merge + patch_y % merge) * merge;
        var source: usize = 0;
        for (0..self.geometry.merged_x) |group_x| {
            for (0..merge) |inner_x| {
                const token = first + group_x * merge * merge + inner_x;
                const row = token * 3 * plane + (y % patch) * patch;
                for (0..patch) |x| {
                    inline for (0..3) |c| self.output[row + c * plane + x] = self.normalization[c][pixels[source + c]];
                    source += channels;
                }
            }
        }
    }
};

/// The Conv3D weight's flattened K dimension is C,T,H,W. Repeat each
/// channel's entire spatial plane on the receiving provider before projection.
fn expandStillImageTemporalPatches(cb: *const ComputeBackend, spatial: CT, count: usize, area: usize) !CT {
    const shape = [_]i64{ @intCast(count), 3, 1, @intCast(area) };
    const duplicate = try cb.primConcatPrim(spatial, spatial, 2, &shape, &shape);
    defer cb.free(duplicate);
    return cb.primReshape(duplicate, &.{ @intCast(count), @intCast(6 * area) });
}

pub fn visionPositions(allocator: std.mem.Allocator, geometry: Geometry, merge: usize) ![]u32 {
    const count = geometry.patchCount();
    const position_count = std.math.mul(usize, count, 2) catch return error.InvalidPositionEmbeddingShape;
    const positions = try allocator.alloc(u32, position_count);
    var token: usize = 0;
    for (0..geometry.merged_y) |group_y| {
        for (0..geometry.merged_x) |group_x| {
            for (0..merge) |inner_y| {
                for (0..merge) |inner_x| {
                    positions[token] = @intCast(group_y * merge + inner_y);
                    positions[count + token] = @intCast(group_x * merge + inner_x);
                    token += 1;
                }
            }
        }
    }
    return positions;
}

fn copyPromptVisualSpans(cb: *const ComputeBackend, allocator: std.mem.Allocator, destination: CT, images: CT, spans: []const qwen3vl_plan.VisualSpan, prompt_rows: usize, image_rows: usize, dim: usize) !bool {
    if (!(try cb.tensorShapeMatches(destination, &.{ @intCast(prompt_rows), @intCast(dim) }) orelse return false) or
        !(try cb.tensorShapeMatches(images, &.{ @intCast(image_rows), @intCast(dim) }) orelse return false)) return error.InvalidTensorShape;
    var end: usize = 0;
    var total: usize = 0;
    for (spans) |span| {
        if (span.token_offset < end or span.token_offset > prompt_rows or span.token_count == 0 or
            span.token_count > prompt_rows - span.token_offset) return error.ImageTokenLengthMismatch;
        end = span.token_offset + span.token_count;
        total += span.token_count;
    }
    if (total != image_rows) return error.ImageTokenLengthMismatch;
    var source_row: usize = 0;
    for (spans) |span| {
        if (!try cb.copyRows2D(allocator, destination, span.token_offset, images, source_row, span.token_count, dim)) return false;
        source_row += span.token_count;
    }
    return true;
}

fn assembleVisualPromptTensor(cb: *const ComputeBackend, allocator: std.mem.Allocator, base: CT, visual: []const f32, mask: []const bool, dim: usize, scale: f32) !CT {
    if (dim == 0 or visual.len % dim != 0) return error.InvalidTensorShape;
    const scaled = try cb.multiplyScalar(base, scale) orelse return error.UnsupportedResidentQwenVision;
    defer cb.free(scaled);
    const images = try cb.ensureDeviceResidentOwned(try cb.fromFloat32Shape(visual, &.{ @intCast(visual.len / dim), @intCast(dim) }));
    defer cb.free(images);
    return assembleVisualPromptTensorFromImages(cb, allocator, scaled, images, visual.len / dim, mask, dim);
}

fn assembleVisualPromptTensorDevice(cb: *const ComputeBackend, allocator: std.mem.Allocator, base: CT, images: CT, visual_rows: usize, mask: []const bool, dim: usize, scale: f32) !CT {
    if (dim == 0 or visual_rows == 0) return error.InvalidTensorShape;
    const scaled = try cb.multiplyScalar(base, scale) orelse return error.UnsupportedResidentQwenVision;
    defer cb.free(scaled);
    return assembleVisualPromptTensorFromImages(cb, allocator, scaled, images, visual_rows, mask, dim);
}

fn assembleVisualPromptTensorFromImages(cb: *const ComputeBackend, allocator: std.mem.Allocator, scaled: CT, images: CT, visual_rows: usize, mask: []const bool, dim: usize) !CT {
    const source = try cb.concatRows2D(allocator, scaled, images, mask.len, visual_rows, dim);
    defer cb.free(source);
    const ids = try allocator.alloc(u32, mask.len);
    defer allocator.free(ids);
    var visual_row: usize = 0;
    for (mask, 0..) |is_visual, row| {
        ids[row] = @intCast(if (is_visual) mask.len + visual_row else row);
        if (is_visual) visual_row += 1;
    }
    if (visual_row != visual_rows) return error.ImageTokenLengthMismatch;
    return try cb.takeRows(source, ids, mask.len, dim) orelse error.UnsupportedResidentQwenVision;
}

fn addInterpolatedPositionsTensor(cb: *const ComputeBackend, allocator: std.mem.Allocator, weights: *WeightCache, input: CT, cfg: Config, geometry: Geometry) !CT {
    if (comptime build_options.enable_cuda) {
        if (cb.kind() == .cuda and cfg.is_qwen35 and weights.source == .resident) {
            const table = try weights.weight("v.position_embd.weight");
            if (try @import("../ops/cuda/cuda_compute.zig").CudaCompute.lightOnVisionPositions(cb, input, table, geometry.grid_x, geometry.grid_y, cfg.spatial_merge, cfg.image_size / cfg.patch_size, cfg.vision_hidden)) |positioned| return positioned;
        }
    }
    if (comptime build_options.enable_metal) {
        if (cb.kind() == .metal and cfg.is_qwen35 and weights.source == .resident) {
            const table = try weights.weight("v.position_embd.weight");
            if (try metal_compute_mod.MetalCompute.addInterpolatedGrid(cb, input, table, geometry.grid_x, geometry.grid_y, cfg.spatial_merge, cfg.image_size / cfg.patch_size, cfg.vision_hidden, interpolationCoordinate)) |positioned| {
                if (qwen3VlProfileEnabled() or platform.env.getenvBool("ANTFLY_BENCH_LIGHTONOCR3")) std.debug.print("qwen3vl-vision-position: backend=metal device_interpolation=true rows={d} dim={d}\n", .{ geometry.patchCount(), cfg.vision_hidden });
                return positioned;
            }
        }
    }
    const positions = try allocator.alloc(f32, geometry.patchCount() * cfg.vision_hidden);
    defer allocator.free(positions);
    @memset(positions, 0);
    try addInterpolatedPositions(weights, positions, cfg, geometry);
    const offsets = try cb.ensureDeviceResidentOwned(try cb.fromFloat32Shape(positions, &.{ @intCast(geometry.patchCount()), @intCast(cfg.vision_hidden) }));
    defer cb.free(offsets);
    return cb.add(input, offsets);
}

fn addInterpolatedPositions(
    weights: *WeightCache,
    hidden: []f32,
    cfg: Config,
    geometry: Geometry,
) !void {
    const table = try weights.positionValues(cfg);
    const position_count = table.len / cfg.vision_hidden;
    const side = exactSquareRoot(position_count) orelse return error.InvalidPositionEmbeddingShape;
    if (hidden.len != geometry.patchCount() * cfg.vision_hidden) return error.InvalidPositionEmbeddingShape;
    var token: usize = 0;
    for (0..geometry.merged_y) |group_y| {
        for (0..geometry.merged_x) |group_x| {
            for (0..cfg.spatial_merge) |inner_y| {
                for (0..cfg.spatial_merge) |inner_x| {
                    const y = group_y * cfg.spatial_merge + inner_y;
                    const x = group_x * cfg.spatial_merge + inner_x;
                    const fy = interpolationCoordinate(y, geometry.grid_y, side);
                    const fx = interpolationCoordinate(x, geometry.grid_x, side);
                    const y0: usize = @intFromFloat(@floor(fy));
                    const x0: usize = @intFromFloat(@floor(fx));
                    const y1 = @min(y0 + 1, side - 1);
                    const x1 = @min(x0 + 1, side - 1);
                    const wy = fy - @as(f32, @floatFromInt(y0));
                    const wx = fx - @as(f32, @floatFromInt(x0));
                    const dst = token * cfg.vision_hidden;
                    for (0..cfg.vision_hidden) |h| {
                        const p00 = table[(y0 * side + x0) * cfg.vision_hidden + h];
                        const p01 = table[(y0 * side + x1) * cfg.vision_hidden + h];
                        const p10 = table[(y1 * side + x0) * cfg.vision_hidden + h];
                        const p11 = table[(y1 * side + x1) * cfg.vision_hidden + h];
                        hidden[dst + h] += (p00 * (1.0 - wx) + p01 * wx) * (1.0 - wy) +
                            (p10 * (1.0 - wx) + p11 * wx) * wy;
                    }
                    token += 1;
                }
            }
        }
    }
}

fn interpolationCoordinate(position: usize, target_side: usize, source_side: usize) f32 {
    if (target_side <= 1 or source_side <= 1) return 0;
    return @as(f32, @floatFromInt(position)) * @as(f32, @floatFromInt(source_side - 1)) /
        @as(f32, @floatFromInt(target_side - 1));
}

pub fn targetGeometry(cfg: Config, width: usize, height: usize, limits: Limits) !Geometry {
    return targetGeometryForLayout(cfg.patch_size, cfg.spatial_merge, width, height, limits);
}

pub fn targetGeometryForLayout(
    patch_size: usize,
    spatial_merge: usize,
    width: usize,
    height: usize,
    limits: Limits,
) !Geometry {
    try limits.validate();
    if (width == 0 or height == 0) return error.InvalidImageDimensions;
    const factor = std.math.mul(usize, patch_size, spatial_merge) catch return error.InvalidImageDimensions;
    if (limits.resize_policy == .qwen) {
        const max_aspect_extent = std.math.mul(usize, @min(width, height), 200) catch return error.ImageAspectRatioExceeded;
        if (@max(width, height) > max_aspect_extent) return error.ImageAspectRatioExceeded;
        if (width < factor or height < factor) return error.InvalidImageDimensions;
    }
    const original_pixels = std.math.mul(usize, width, height) catch return error.InvalidImageDimensions;
    const max_tokens = @min(limits.max_merged_tokens, limits.hard_max_merged_tokens);
    const factor_area = std.math.mul(usize, factor, factor) catch return error.InvalidVisionLimits;
    const max_pixels = std.math.mul(usize, max_tokens, factor_area) catch return error.InvalidVisionLimits;
    const min_pixels = std.math.mul(usize, factor_area, limits.min_merged_tokens) catch return error.InvalidVisionLimits;
    // Match Transformers `smart_resize` exactly: first round each original
    // dimension to the merge factor. Only if that rounded area violates a
    // pixel bound do we scale, using floor for the maximum and ceil for the
    // minimum. Scaling to the clamped area and rounding to nearest is not
    // equivalent for small/non-square inputs (227x149 must become 320x224).
    var target_w = roundIntegerToFactor(width, factor);
    var target_h = roundIntegerToFactor(height, factor);
    const rounded_pixels = std.math.mul(usize, target_w, target_h) catch return error.InvalidImageDimensions;
    if (rounded_pixels > max_pixels) {
        const scale_down = @sqrt(@as(f64, @floatFromInt(original_pixels)) / @as(f64, @floatFromInt(max_pixels)));
        target_w = floorScaledToFactor(@as(f64, @floatFromInt(width)) / scale_down, factor);
        target_h = floorScaledToFactor(@as(f64, @floatFromInt(height)) / scale_down, factor);
    } else if (rounded_pixels < min_pixels) {
        const scale_up = @sqrt(@as(f64, @floatFromInt(min_pixels)) / @as(f64, @floatFromInt(original_pixels)));
        target_w = ceilScaledToFactor(@as(f64, @floatFromInt(width)) * scale_up, factor);
        target_h = ceilScaledToFactor(@as(f64, @floatFromInt(height)) * scale_up, factor);
    }
    const grid_x = target_w / patch_size;
    const grid_y = target_h / patch_size;
    if (grid_x == 0 or grid_y == 0 or grid_x % spatial_merge != 0 or grid_y % spatial_merge != 0) {
        return error.InvalidImageDimensions;
    }
    const geometry = Geometry{
        .width = target_w,
        .height = target_h,
        .grid_x = grid_x,
        .grid_y = grid_y,
        .merged_x = grid_x / spatial_merge,
        .merged_y = grid_y / spatial_merge,
    };
    // The upstream maximum-area branch floors each dimension independently;
    // at a tight cap its final area may consequently fall below min_pixels.
    if (geometry.tokenCount() > max_tokens) return error.VisionAdmissionExceeded;
    return geometry;
}

fn roundIntegerToFactor(value: usize, factor: usize) usize {
    const quotient = value / factor;
    const remainder = value % factor;
    const doubled_remainder = remainder * 2;
    const rounded = if (doubled_remainder < factor)
        quotient
    else if (doubled_remainder > factor)
        quotient + 1
    else if (quotient % 2 == 0)
        quotient
    else
        quotient + 1;
    return @max(@as(usize, 1), rounded) * factor;
}

fn floorScaledToFactor(value: f64, factor: usize) usize {
    const units: usize = @intFromFloat(@floor(value / @as(f64, @floatFromInt(factor))));
    return @max(@as(usize, 1), units) * factor;
}

fn ceilScaledToFactor(value: f64, factor: usize) usize {
    const units: usize = @intFromFloat(@ceil(value / @as(f64, @floatFromInt(factor))));
    return @max(@as(usize, 1), units) * factor;
}

fn parseConfig(file: *const gguf_format.File) !Config {
    return parseClipConfig(file, null);
}

fn parseClipConfig(file: *const gguf_format.File, qwen35_config: ?*const gpt_config.Config) !Config {
    const qwen35 = qwen35_config != null;
    const contract = if (qwen35) try projector_format.inspectQwen35ClipContract(file, qwen35_config) else try projector_format.inspectFileContract(file);
    if (contract.kind != .clip_qwen3vl_image) return error.InvalidGgufProjector;
    const view = gguf_metadata.View.init(file);
    var cfg = Config{
        .is_qwen35 = qwen35,
        .block_gelu_tanh = qwen35,
        .text_hidden = @intCast(view.getU64("clip.vision.projection_dim") orelse return error.InvalidGgufProjector),
        .vision_hidden = @intCast(view.getU64("clip.vision.embedding_length") orelse return error.InvalidGgufProjector),
        .intermediate = @intCast(view.getU64("clip.vision.feed_forward_length") orelse return error.InvalidGgufProjector),
        .block_count = @intCast(view.getU64("clip.vision.block_count") orelse return error.InvalidGgufProjector),
        .head_count = @intCast(view.getU64("clip.vision.attention.head_count") orelse return error.InvalidGgufProjector),
        .image_size = @intCast(view.getU64("clip.vision.image_size") orelse return error.InvalidGgufProjector),
        .patch_size = @intCast(view.getU64("clip.vision.patch_size") orelse return error.InvalidGgufProjector),
        .spatial_merge = @intCast(view.getU64("clip.vision.spatial_merge_size") orelse return error.InvalidGgufProjector),
        .layer_norm_eps = view.getF32("clip.vision.attention.layer_norm_epsilon") orelse 1e-6,
        .image_mean = try metadataF32x3(view, "clip.vision.image_mean"),
        .image_std = try metadataF32x3(view, "clip.vision.image_std"),
    };
    const deepstack_entry = view.find("clip.vision.is_deepstack_layers") orelse return error.InvalidGgufProjector;
    const values = switch (deepstack_entry.value) {
        .array => |array| array.values,
        else => return error.InvalidGgufProjector,
    };
    if (values.len != cfg.block_count or cfg.block_count > cfg.deepstack_layers.len) return error.InvalidGgufProjector;
    for (values, 0..) |value, layer| {
        const enabled = switch (value) {
            .bool_ => |flag| flag,
            else => return error.InvalidGgufProjector,
        };
        if (enabled) {
            cfg.deepstack_layers[cfg.deepstack_len] = layer;
            cfg.deepstack_len += 1;
        }
    }
    if (cfg.deepstack_len != contract.deepstack_layer_count) return error.InvalidGgufProjector;
    return cfg;
}

fn configFromResidentModel(config: gpt_config.Config) !Config {
    if ((!config.hasQwen3VlArchitectureContract() and !config.hasQwen35VisionArchitectureContract()) or
        config.vision_temporal_patch_size != 2 or config.vision_num_position_embeddings == 0)
    {
        return error.InvalidMultimodalConfig;
    }
    const position_count: usize = @intCast(config.vision_num_position_embeddings);
    const position_side = exactSquareRoot(position_count) orelse
        return error.InvalidPositionEmbeddingShape;
    const patch_size: usize = @intCast(config.vision_patch_size);
    var cfg = Config{
        .is_qwen35 = config.family == .qwen3_5,
        .bare_visual = std.mem.eql(u8, config.weight_prefix, "language_model"),
        .byte_normalization = config.vision_byte_normalization,
        .block_gelu_tanh = config.vision_use_gelu_tanh,
        .require_metal_resident_vision = config.qwen35_metal_resident_vision,
        .text_hidden = @intCast(config.hidden_size),
        .vision_hidden = @intCast(config.vision_hidden_size),
        .intermediate = @intCast(config.vision_intermediate_size),
        .block_count = @intCast(config.vision_num_hidden_layers),
        .head_count = @intCast(config.vision_num_attention_heads),
        .image_size = try std.math.mul(usize, position_side, patch_size),
        .patch_size = patch_size,
        .spatial_merge = @intCast(config.vision_spatial_merge_size),
        .layer_norm_eps = 1e-6,
        // Qwen3-VL's vision tower retains the Qwen2-VL 10K rotary base; the
        // multi-million text RoPE base belongs only to the language model.
        .rope_theta = 10_000.0,
        .image_mean = .{ 0.5, 0.5, 0.5 },
        .image_std = .{ 0.5, 0.5, 0.5 },
    };
    const deepstack = config.visionDeepstackVisualIndexes();
    if (deepstack.len > cfg.deepstack_layers.len) return error.InvalidMultimodalConfig;
    for (deepstack, 0..) |layer, index| {
        const layer_index: usize = @intCast(layer);
        if (layer_index >= cfg.block_count) return error.InvalidMultimodalConfig;
        cfg.deepstack_layers[index] = layer_index;
    }
    cfg.deepstack_len = deepstack.len;
    if (cfg.text_hidden == 0 or cfg.vision_hidden == 0 or cfg.intermediate == 0 or
        cfg.block_count == 0 or cfg.head_count == 0 or cfg.vision_hidden % cfg.head_count != 0 or
        cfg.patch_size == 0 or cfg.spatial_merge == 0)
    {
        return error.InvalidMultimodalConfig;
    }
    return cfg;
}

fn metadataF32x3(view: gguf_metadata.View, key: []const u8) ![3]f32 {
    const entry = view.find(key) orelse return error.InvalidGgufProjector;
    const array = switch (entry.value) {
        .array => |value| value,
        else => return error.InvalidGgufProjector,
    };
    if (array.values.len != 3) return error.InvalidGgufProjector;
    var out: [3]f32 = undefined;
    for (array.values, 0..) |value, i| {
        out[i] = switch (value) {
            .f32 => |v| v,
            .f64 => |v| @floatCast(v),
            else => return error.InvalidGgufProjector,
        };
    }
    return out;
}

fn exactSquareRoot(value: usize) ?usize {
    const root: usize = @intFromFloat(@sqrt(@as(f64, @floatFromInt(value))));
    return if (root * root == value) root else null;
}

test "Qwen3-VL resident projector maps integrated safetensors weights" {
    var cfg = Config{
        .text_hidden = 2048,
        .vision_hidden = 1024,
        .intermediate = 4096,
        .block_count = 24,
        .head_count = 16,
        .image_size = 768,
        .patch_size = 16,
        .spatial_merge = 2,
        .layer_norm_eps = 1e-6,
        .image_mean = .{ 0.5, 0.5, 0.5 },
        .image_std = .{ 0.5, 0.5, 0.5 },
        .deepstack_len = 3,
    };
    cfg.deepstack_layers[0] = 5;
    cfg.deepstack_layers[1] = 11;
    cfg.deepstack_layers[2] = 17;

    const cases = [_]struct { logical: []const u8, resident: []const u8 }{
        .{ .logical = "v.patch_embd.bias", .resident = "model.visual.patch_embed.proj.bias" },
        .{ .logical = "v.position_embd.weight", .resident = "model.visual.pos_embed.weight" },
        .{ .logical = "v.blk.7.attn_qkv.weight", .resident = "model.visual.blocks.7.attn.qkv.weight" },
        .{ .logical = "v.blk.23.ffn_down.bias", .resident = "model.visual.blocks.23.mlp.linear_fc2.bias" },
        .{ .logical = "v.post_ln.weight", .resident = "model.visual.merger.norm.weight" },
        .{ .logical = "mm.0.bias", .resident = "model.visual.merger.linear_fc1.bias" },
        .{ .logical = "v.deepstack.11.fc2.weight", .resident = "model.visual.deepstack_merger_list.1.linear_fc2.weight" },
    };
    for (cases) |case| {
        const actual = try residentWeightNameAlloc(std.testing.allocator, cfg, case.logical);
        defer std.testing.allocator.free(actual);
        try std.testing.expectEqualStrings(case.resident, actual);
    }
    try std.testing.expectError(
        error.WeightNotFound,
        residentWeightNameAlloc(std.testing.allocator, cfg, "v.deepstack.6.fc1.weight"),
    );
}

test "Qwen3-VL resident projector derives the official BF16 vision contract" {
    var model = gpt_config.Config{
        .family = .qwen3_vl,
        .hidden_size = 2048,
        .num_attention_heads = 16,
        .image_token_index = 151655,
        .video_token_index = 151656,
        .boi_token_index = 151652,
        .eoi_token_index = 151653,
        .vision_hidden_size = 1024,
        .vision_num_hidden_layers = 24,
        .vision_num_attention_heads = 16,
        .vision_intermediate_size = 4096,
        .vision_num_position_embeddings = 2304,
        .vision_out_hidden_size = 2048,
        .vision_patch_size = 16,
        .vision_spatial_merge_size = 2,
        .vision_temporal_patch_size = 2,
        .vision_deepstack_visual_indexes_len = 3,
        .mrope_interleaved = true,
        .mrope_section = .{ 24, 20, 20 },
    };
    model.vision_deepstack_visual_indexes[0] = 5;
    model.vision_deepstack_visual_indexes[1] = 11;
    model.vision_deepstack_visual_indexes[2] = 17;

    const cfg = try configFromResidentModel(model);
    try std.testing.expectEqual(@as(usize, 768), cfg.image_size);
    try std.testing.expectEqual(@as(usize, 24), cfg.block_count);
    try std.testing.expectEqual(@as(usize, 3), cfg.deepstack_len);
    try std.testing.expectEqualSlices(usize, &.{ 5, 11, 17 }, cfg.deepstack_layers[0..cfg.deepstack_len]);
    try std.testing.expectEqual(@as(f32, 10_000.0), cfg.rope_theta);
}

test "Qwen3-VL image geometry is merge aligned and admission bounded" {
    const cfg = Config{
        .text_hidden = 2048,
        .vision_hidden = 1024,
        .intermediate = 4096,
        .block_count = 24,
        .head_count = 16,
        .image_size = 768,
        .patch_size = 16,
        .spatial_merge = 2,
        .layer_norm_eps = 1e-6,
        .image_mean = .{ 0.5, 0.5, 0.5 },
        .image_std = .{ 0.5, 0.5, 0.5 },
    };
    const geometry = try targetGeometry(cfg, 768, 768, .{});
    try std.testing.expectEqual(@as(usize, 768), geometry.width);
    try std.testing.expectEqual(@as(usize, 48 * 48), geometry.patchCount());
    try std.testing.expectEqual(@as(usize, 576), geometry.tokenCount());
    const minimum_scaled_landscape = try targetGeometry(cfg, 227, 149, .{});
    try std.testing.expectEqual(@as(usize, 320), minimum_scaled_landscape.width);
    try std.testing.expectEqual(@as(usize, 224), minimum_scaled_landscape.height);
    try std.testing.expectEqual(@as(usize, 70), minimum_scaled_landscape.tokenCount());
    const bounded = try targetGeometry(cfg, 8000, 4000, .{ .max_merged_tokens = 64 });
    try std.testing.expect(bounded.tokenCount() <= 64);
    try std.testing.expectEqual(@as(usize, 0), bounded.grid_x % 2);
    try std.testing.expectEqual(@as(usize, 0), bounded.grid_y % 2);
    try std.testing.expectError(error.ImageAspectRatioExceeded, targetGeometry(cfg, 100_000, 1, .{}));
}

test "Qwen3-VL admission uses exact projector geometry and reserves transient peaks" {
    const config = gpt_config.Config{
        .family = .qwen3_vl,
        .hidden_size = 2048,
        .vision_hidden_size = 1024,
        .vision_intermediate_size = 4096,
        .vision_num_attention_heads = 16,
        .vision_patch_size = 16,
        .vision_spatial_merge_size = 2,
        .vision_deepstack_visual_indexes_len = 3,
    };
    const estimate = try estimateAdmissionForImageDimensions(
        &.{
            .{ .width = 2048, .height = 1416 },
            .{ .width = 227, .height = 149 },
        },
        config,
        .{},
    );
    const first = try targetGeometryForLayout(16, 2, 2048, 1416, .{});
    const second = try targetGeometryForLayout(16, 2, 227, 149, .{});
    try std.testing.expectEqual(first.tokenCount() + second.tokenCount(), estimate.visual_tokens);
    try std.testing.expect(estimate.host_scratch_bytes > 0);
    try std.testing.expect(estimate.backend_scratch_bytes > estimate.host_scratch_bytes / 4);

    // A narrow tower with a large patch can peak in the temporal projection
    // before its first attention block. Each byte count is a physical plane.
    var wide_patch = config;
    wide_patch.vision_patch_size = 32;
    wide_patch.vision_hidden_size = 8;
    wide_patch.vision_num_attention_heads = 1;
    wide_patch.vision_intermediate_size = 32;
    wide_patch.hidden_size = 8;
    const limits = Limits{ .min_merged_tokens = 4, .max_merged_tokens = 4 };
    const cuda = try estimateAdmissionForImageDimensionsWithBackend(&.{.{ .width = 128, .height = 128 }}, wide_patch, limits, .cuda);
    const spatial = 128 * 128 * 3 * @sizeOf(f32);
    const projected = 16 * 8 * @sizeOf(f32);
    try std.testing.expect(cuda.backend_scratch_bytes >= spatial + spatial * 2 + spatial + projected);
}

test "LightOnOCR3 admission charges packed vision storage beyond FFN and score peaks" {
    for ([_]usize{ 768, 1024 }) |vision_hidden| {
        const text_hidden: usize = if (vision_hidden == 768) 1024 else 2560;
        const config = gpt_config.Config{
            .family = .qwen3_5,
            .hidden_size = @intCast(text_hidden),
            .vision_hidden_size = @intCast(vision_hidden),
            .vision_intermediate_size = @intCast(vision_hidden * 4),
            .vision_num_attention_heads = @intCast(vision_hidden / 64),
            .vision_patch_size = 16,
            .vision_spatial_merge_size = 2,
        };
        const limits = Limits{ .max_merged_tokens = 4096, .hard_max_merged_tokens = 4096 };
        for ([_]image.EncodedImageInfo{ .{ .width = 1000, .height = 768 }, .{ .width = 2048, .height = 2048 } }) |image_dimensions| {
            const geometry = try targetGeometryForLayout(16, 2, image_dimensions.width, image_dimensions.height, limits);
            const patches = geometry.patchCount();
            const estimate = try estimateAdmissionForImageDimensions(&.{image_dimensions}, config, limits);
            const hidden = patches * vision_hidden * @sizeOf(f32);
            const scores = patches * patches * (vision_hidden / 64) * @sizeOf(f32);
            const ffn = patches * (vision_hidden * 4) * @sizeOf(f32) * 2;
            const merge = geometry.tokenCount() * (vision_hidden * 4 * 3 + text_hidden) * @sizeOf(f32);
            const packed_pair = std.mem.alignForward(usize, @min(patches, 4096), 128) * vision_hidden * 3 * 2 * @sizeOf(u16);
            try std.testing.expectEqual(7 * hidden + @max(scores, ffn) + merge + packed_pair, estimate.backend_scratch_bytes);
            var grouped_limits = limits;
            grouped_limits.metal_frame_blocks = 4;
            const grouped = try estimateAdmissionForImageDimensions(&.{image_dimensions}, config, grouped_limits);
            try std.testing.expectEqual(estimate.visual_tokens, grouped.visual_tokens);
            try std.testing.expectEqual(estimate.host_scratch_bytes * 4, grouped.host_scratch_bytes);
            try std.testing.expectEqual(estimate.backend_scratch_bytes * 4, grouped.backend_scratch_bytes);
            grouped_limits.metal_frame_blocks = 1;
            grouped_limits.metal_frame_pipeline = true;
            const streamed_one = try estimateAdmissionForImageDimensions(&.{image_dimensions}, config, grouped_limits);
            try std.testing.expectEqual(estimate.host_scratch_bytes * 2, streamed_one.host_scratch_bytes);
            try std.testing.expectEqual(estimate.backend_scratch_bytes * 2, streamed_one.backend_scratch_bytes);
            grouped_limits.metal_frame_blocks = 2;
            const streamed_two = try estimateAdmissionForImageDimensions(&.{image_dimensions}, config, grouped_limits);
            try std.testing.expectEqual(grouped.host_scratch_bytes, streamed_two.host_scratch_bytes);
            try std.testing.expectEqual(grouped.backend_scratch_bytes, streamed_two.backend_scratch_bytes);
            grouped_limits.metal_frame_blocks = 3;
            try std.testing.expectError(error.InvalidVisionLimits, grouped_limits.validate());
            grouped_limits.metal_frame_pipeline = false;
            grouped_limits.metal_frame_blocks = 0;
            try std.testing.expectError(error.InvalidVisionLimits, grouped_limits.validate());
            grouped_limits.metal_frame_blocks = 5;
            try std.testing.expectError(error.InvalidVisionLimits, grouped_limits.validate());
        }
    }
}

test "Qwen3-VL admission rejects oversized decoded images before projector execution" {
    const config = gpt_config.Config{
        .family = .qwen3_vl,
        .hidden_size = 2048,
        .vision_hidden_size = 1024,
        .vision_intermediate_size = 4096,
        .vision_num_attention_heads = 16,
        .vision_patch_size = 16,
        .vision_spatial_merge_size = 2,
    };
    try std.testing.expectError(
        error.VisionAdmissionExceeded,
        estimateAdmissionForImageDimensions(
            &.{.{ .width = 10_001, .height = 10_000 }},
            config,
            .{ .max_decoded_pixels = 100_000_000 },
        ),
    );
}

test "Qwen3-VL qualification digest is canonical little-endian f32" {
    const digest = sha256F32LeHex(&.{ 0.0, 1.0, -2.5 });
    try std.testing.expectEqualStrings(
        "4356516ed57de986ba8080c557e8856871336d6a17b170fb946df125605466c9",
        &digest,
    );
}

test "Qwen3-VL vision positions preserve 2x2 merge-major order" {
    const positions = try visionPositions(std.testing.allocator, .{
        .width = 64,
        .height = 32,
        .grid_x = 4,
        .grid_y = 2,
        .merged_x = 2,
        .merged_y = 1,
    }, 2);
    defer std.testing.allocator.free(positions);
    try std.testing.expectEqualSlices(u32, &.{ 0, 0, 1, 1, 0, 0, 1, 1 }, positions[0..8]);
    try std.testing.expectEqualSlices(u32, &.{ 0, 1, 0, 1, 2, 3, 2, 3 }, positions[8..16]);
}

test "Qwen3-VL streamed patches exactly match normalized Pillow CHW in merge-major order" {
    const a = std.testing.allocator;
    const geometry = Geometry{ .width = 8, .height = 8, .grid_x = 4, .grid_y = 4, .merged_x = 2, .merged_y = 2 };
    const mean = [3]f32{ 0.1, 0.5, 0.9 };
    const std_dev = [3]f32{ 0.2, 0.7, 0.4 };
    for ([_][2]u32{ .{ 8, 8 }, .{ 7, 5 }, .{ 11, 9 } }) |dims| {
        for ([_]u32{ 3, 4 }) |channels| {
            var rgb: [11 * 9 * 3]u8 = undefined;
            var source: [11 * 9 * 4]u8 = undefined;
            const count = dims[0] * dims[1];
            for (0..count) |i| {
                for (0..3) |c| {
                    const sample: u8 = @truncate(i * (17 + c) + c * 61);
                    rgb[i * 3 + c] = sample;
                    source[i * channels + c] = sample;
                }
                if (channels == 4) source[i * channels + 3] = @truncate(i * 13);
            }
            const reference = try image.preprocessDecodedRectScaledWithResample(a, .{ .data = rgb[0 .. count * 3], .width = dims[0], .height = dims[1], .channels = 3 }, 8, 8, mean, std_dev, 1.0 / 255.0, .pillow_bicubic);
            defer a.free(reference);
            var actual: [8 * 8 * 3]f32 = undefined;
            var writer = PatchRowWriter{ .output = &actual, .normalization = image.normalizationTable(mean, std_dev, 1.0 / 255.0), .geometry = geometry, .patch = 2, .merge = 2, .profile = false };
            try image.resizePillowRgb8Rows(a, .{ .data = source[0 .. count * channels], .width = dims[0], .height = dims[1], .channels = channels }, geometry.width, geometry.height, &writer);
            for (actual, 0..) |value, i| {
                const token = i / 12;
                const c = i / 4 % 3;
                const y = (token / 8 * 2 + token / 2 % 2) * 2 + i / 2 % 2;
                const x = (token / 4 % 2 * 2 + token % 2) * 2 + i % 2;
                try std.testing.expectEqual(reference[(c * geometry.height + y) * geometry.width + x], value);
            }
        }
    }
}

test "Qwen3-VL still-image temporal patch expansion matches Conv3D CTHW order" {
    const native_compute = @import("../ops/native_compute.zig");
    const a = std.testing.allocator;
    var store = native_compute.WeightStore{ .allocator = a, .resident_weights = .{}, .lazy_weights = .{} };
    defer native_compute.deinitPrefetchQueue(&store);
    var compute = native_compute.NativeCompute.init(a, &store, null);
    const cb = ComputeBackend{ .ptr = &compute, .vtable = &native_compute.vtable_impl };
    const spatial = try cb.fromFloat32Shape(&.{ 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12 }, &.{ 2, 3, 1, 2 });
    defer cb.free(spatial);
    const expanded = try expandStillImageTemporalPatches(&cb, spatial, 2, 2);
    defer cb.free(expanded);
    const actual = try cb.toFloat32(expanded, a);
    defer a.free(actual);
    try std.testing.expectEqualSlices(f32, &.{ 1, 2, 1, 2, 3, 4, 3, 4, 5, 6, 5, 6, 7, 8, 7, 8, 9, 10, 9, 10, 11, 12, 11, 12 }, actual);
}

test "Qwen3-VL projector cancellation unwinds live vision intermediates with cached weights" {
    const native_compute = @import("../ops/native_compute.zig");
    const allocator = std.testing.allocator;
    var store = native_compute.WeightStore{ .allocator = allocator, .resident_weights = .{}, .lazy_weights = .{} };
    defer native_compute.deinitPrefetchQueue(&store);
    var compute = native_compute.NativeCompute.init(allocator, &store, null);
    defer compute.deinit();
    var cb = ComputeBackend{ .ptr = &compute, .vtable = &native_compute.vtable_impl };
    // The first layer norm really executes. Cancellation at its following
    // projection must release that intermediate even when weights are cached.
    var weights = WeightCache.initGguf(allocator, &cb, undefined);
    defer weights.deinit();
    _ = try weights.insert("weight:v.blk.0.ln1.weight", try cb.fromFloat32(&.{ 1, 1, 1, 1 }));
    _ = try weights.insert("weight:v.blk.0.ln1.bias", try cb.fromFloat32(&.{ 0, 0, 0, 0 }));
    const input = try cb.fromFloat32Shape(&.{ 1, 2, 3, 4 }, &.{ 1, 4 });
    defer cb.free(input);
    const Probe = struct {
        checks: usize = 0,
        fn check(raw: ?*anyopaque) !void {
            const self: *@This() = @ptrCast(@alignCast(raw.?));
            self.checks += 1;
            if (self.checks >= 3) return error.Cancelled;
        }
    };
    var probe = Probe{};
    cb.execution_control = .{ .ptr = &probe, .check_fn = Probe.check };
    try std.testing.expectError(error.Cancelled, encoderBlock(&cb, allocator, &weights, .{
        .text_hidden = 4,
        .vision_hidden = 4,
        .intermediate = 8,
        .block_count = 1,
        .head_count = 1,
        .image_size = 2,
        .patch_size = 1,
        .spatial_merge = 2,
        .layer_norm_eps = 1e-5,
        .image_mean = .{ 0, 0, 0 },
        .image_std = .{ 1, 1, 1 },
    }, input, &.{ 0, 0 }, 1, 0, 1));
    try std.testing.expectEqual(@as(usize, 3), probe.checks);
}

test "Qwen3-VL prompt preparation keeps M-RoPE mask and DeepStack aligned" {
    const native_compute = @import("../ops/native_compute.zig");
    const tensor_mod = @import("../backends/tensor.zig");
    const weight_source = @import("../models/weight_source.zig");
    const allocator = std.testing.allocator;
    var store = native_compute.WeightStore{ .allocator = allocator, .resident_weights = .{}, .lazy_weights = .{} };
    defer {
        native_compute.deinitPrefetchQueue(&store);
        var iterator = store.resident_weights.iterator();
        while (iterator.next()) |entry| {
            allocator.free(entry.key_ptr.*);
            entry.value_ptr.deinit();
        }
        store.resident_weights.deinit(allocator);
        store.lazy_weights.deinit(allocator);
    }
    const name = try allocator.dupe(u8, "model.embed_tokens.weight");
    var weight_data: [12]f32 = undefined;
    for (&weight_data, 0..) |*value, i| value.* = @floatFromInt(i);
    var tensor = try tensor_mod.Tensor.initFloat32(allocator, name, &.{ 6, 2 }, &weight_data);
    errdefer tensor.deinit();
    try store.resident_weights.put(allocator, name, weight_source.LoadedWeight{ .tensor = tensor });
    var compute = native_compute.NativeCompute.init(allocator, &store, null);
    defer compute.deinit();
    var cb = ComputeBackend{ .ptr = &compute, .vtable = &native_compute.vtable_impl };
    var projected = ProjectedImages{
        .allocator = allocator,
        .embeddings = try allocator.dupe(f32, &.{ 100, 101, 200, 201 }),
        .deepstack_embeddings = try allocator.dupe(f32, &.{ 1, 2, 3, 4 }),
        .tokens_per_image = try allocator.dupe(usize, &.{2}),
        .grids = try allocator.dupe(qwen3vl_plan.VisionGrid, &.{.{ .temporal = 1, .height = 2, .width = 4 }}),
        .preprocess_evidence = try allocator.alloc(PreprocessEvidence, 0),
        .preprocess_spatial_patches = try allocator.alloc(f32, 0),
        .hidden_size = 2,
        .deepstack_layer_count = 1,
    };
    defer projected.deinit();
    const config = gpt_config.Config{
        .family = .qwen3_vl,
        .hidden_size = 2,
        .vocab_size = 6,
        .image_token_index = 5,
        .vision_spatial_merge_size = 2,
    };
    var prepared = try prepareExpandedPromptEmbeddings(&cb, allocator, config, &.{ 1, 5, 2 }, projected, 16);
    defer prepared.deinit(&cb);
    try std.testing.expectEqualSlices(i64, &.{ 1, 5, 5, 2 }, prepared.token_ids);
    try std.testing.expectEqualSlices(bool, &.{ false, true, true, false }, prepared.plan.visual_token_mask);
    try std.testing.expectEqual(@as(usize, 1), prepared.deepstack_layer_count);
    const values = try cb.toFloat32(prepared.input_embeddings.?, allocator);
    defer allocator.free(values);
    try std.testing.expectEqualSlices(f32, &.{ 2, 3, 100, 101, 200, 201, 4, 5 }, values);
}

test "LightOnOCR3 resident vision uses learned positions without DeepStack" {
    const model = try gpt_config.parseConfig(std.testing.allocator, @embedFile("../models/testdata/lightonocr3/config.json"));
    const cfg = try configFromResidentModel(model);
    try std.testing.expectEqual(@as(usize, 768), cfg.vision_hidden);
    try std.testing.expectEqual(@as(usize, 1024), cfg.text_hidden);
    try std.testing.expectEqual(@as(usize, 12), cfg.block_count);
    try std.testing.expectEqual(@as(usize, 0), cfg.deepstack_len);
    try std.testing.expectEqual(@as(usize, 768), cfg.image_size);
    const name = try residentWeightNameAlloc(std.testing.allocator, cfg, "v.position_embd.weight");
    defer std.testing.allocator.free(name);
    try std.testing.expectEqualStrings("model.visual.pos_embed.weight", name);
}

fn checkQwen3Residency(cb: ComputeBackend, reference: ComputeBackend) !void {
    const allocator = std.testing.allocator;
    const fixture = @import("../ops/media_residency_test.zig");
    const cfg = Config{ .text_hidden = 4, .vision_hidden = 4, .intermediate = 8, .block_count = 1, .head_count = 1, .image_size = 4, .patch_size = 1, .spatial_merge = 2, .layer_norm_eps = 1e-5, .image_mean = .{ 0, 0, 0 }, .image_std = .{ 1, 1, 1 } };
    const geometry = Geometry{ .width = 6, .height = 4, .grid_x = 6, .grid_y = 4, .merged_x = 3, .merged_y = 2 };
    var weights = WeightCache.initGguf(allocator, &cb, undefined);
    defer weights.deinit();
    weights.position_f32 = try allocator.alloc(f32, 16 * 4);
    for (weights.position_f32.?, 0..) |*v, i| v.* = @as(f32, @floatFromInt(i)) * 0.01;
    var data: [24 * 4]f32 = undefined;
    for (&data, 0..) |*v, i| v.* = @as(f32, @floatFromInt(i % 23)) * 0.03;
    const input = try cb.ensureDeviceResidentOwned(try cb.fromFloat32Shape(&data, &.{ 24, 4 }));
    defer cb.free(input);
    var expected = data;
    try addInterpolatedPositions(&weights, &expected, cfg, geometry);
    const before = fixture.Transfers.snapshot(cb);
    const positioned = try addInterpolatedPositionsTensor(&cb, allocator, &weights, input, cfg, geometry);
    defer cb.free(positioned);
    try before.expectUnchanged(cb);
    const actual = try cb.toFloat32(positioned, allocator);
    defer allocator.free(actual);
    for (expected, actual) |e, a| try std.testing.expectApproxEqAbs(e, a, 1e-6);
    const base_data = [_]f32{ 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16 };
    const base = try cb.ensureDeviceResidentOwned(try cb.fromFloat32Shape(&base_data, &.{ 4, 4 }));
    defer cb.free(base);
    const visual = [_]f32{ 100, 101, 102, 103, 200, 201, 202, 203 };
    const before_prompt = fixture.Transfers.snapshot(cb);
    const prompt = try assembleVisualPromptTensor(&cb, allocator, base, &visual, &.{ false, true, true, false }, 4, 2);
    defer cb.free(prompt);
    try before_prompt.expectUnchanged(cb);
    const prompt_data = try cb.toFloat32(prompt, allocator);
    defer allocator.free(prompt_data);
    _ = reference;
    try std.testing.expectEqualSlices(f32, &.{ 2, 4, 6, 8, 100, 101, 102, 103, 200, 201, 202, 203, 26, 28, 30, 32 }, prompt_data);
}

test "media residency Qwen3 VL positions and prompt native parity" {
    const fixture = @import("../ops/media_residency_test.zig");
    try fixture.onNative(fixture.noWeights, checkQwen3Residency);
}

test "LightOnOCR3 Metal resident grid positions match the projector reference bitwise" {
    const Fixture = @import("../ops/media_residency_test.zig");
    const Case = struct {
        fn run(cb: ComputeBackend, _: ComputeBackend) !void {
            const allocator = std.testing.allocator;
            for ([_]usize{ 768, 1024 }) |dim| {
                const cfg = Config{ .is_qwen35 = true, .text_hidden = dim, .vision_hidden = dim, .intermediate = 4 * dim, .block_count = 1, .head_count = dim / 64, .image_size = 48 * 16, .patch_size = 16, .spatial_merge = 2, .layer_norm_eps = 1e-6, .image_mean = .{ 0, 0, 0 }, .image_std = .{ 1, 1, 1 } };
                var resident = WeightCache.initResident(allocator, &cb, cfg);
                defer resident.deinit();
                var oracle = WeightCache.initResident(allocator, &cb, cfg);
                defer oracle.deinit();
                const table = try allocator.alloc(f32, 48 * 48 * dim);
                oracle.position_f32 = table;
                for (table, 0..) |*value, index| value.* = @as(f32, @floatFromInt(@as(i32, @intCast(index % 127)) - 63)) * 0.061;
                const device_table = try cb.ensureDeviceResidentOwned(try cb.fromFloat32Shape(table, &.{ 48 * 48, @intCast(dim) }));
                _ = resident.insert("weight:v.position_embd.weight", device_table) catch |err| {
                    cb.free(device_table);
                    return err;
                };
                const geometry = Geometry{ .width = 12 * 16, .height = 10 * 16, .grid_x = 12, .grid_y = 10, .merged_x = 6, .merged_y = 5 };
                const values = try allocator.alloc(f32, geometry.patchCount() * dim);
                defer allocator.free(values);
                for (values, 0..) |*value, index| value.* = @as(f32, @floatFromInt(index % 33)) * -0.017;
                const input = try cb.ensureDeviceResidentOwned(try cb.fromFloat32Shape(values, &.{ @intCast(geometry.patchCount()), @intCast(dim) }));
                defer cb.free(input);
                try addInterpolatedPositions(&oracle, values, cfg, geometry);
                const before = Fixture.Transfers.snapshot(cb);
                const output = try addInterpolatedPositionsTensor(&cb, allocator, &resident, input, cfg, geometry);
                defer cb.free(output);
                try std.testing.expect(resident.position_f32 == null);
                try before.expectUnchanged(cb);
                const actual = try cb.toFloat32(output, allocator);
                defer allocator.free(actual);
                try std.testing.expectEqualSlices(f32, values, actual);
                // A host-backed checkpoint table can arrive before the
                // projection backend has installed a device alias.
                var borrowed = WeightCache.initResident(allocator, &cb, cfg);
                defer borrowed.deinit();
                const host_table = try cb.fromBorrowedFloat32Shape(table, &.{ 48 * 48, @intCast(dim) });
                _ = try borrowed.insert("weight:v.position_embd.weight", host_table);
                const first = try addInterpolatedPositionsTensor(&cb, allocator, &borrowed, input, cfg, geometry);
                defer cb.free(first);
                try std.testing.expect(borrowed.position_f32 == null);
                const copied = try cb.toFloat32(first, allocator);
                defer allocator.free(copied);
                try std.testing.expectEqualSlices(f32, actual, copied);
            }
        }
    };
    try Fixture.onMetal(Fixture.noWeights, Case.run);
}

test "media residency Qwen3 VL positions and prompt Metal parity" {
    const fixture = @import("../ops/media_residency_test.zig");
    try fixture.onMetal(fixture.noWeights, checkQwen3Residency);
}

test "media residency Qwen3 VL positions and prompt CUDA parity" {
    const fixture = @import("../ops/media_residency_test.zig");
    try fixture.onCuda(fixture.noWeights, checkQwen3Residency);
}

test "LightOnOCR3 CPU image preparation owns patches and binds model geometry" {
    const a = std.testing.allocator;
    const model = try gpt_config.parseConfig(a, @embedFile("../models/testdata/lightonocr3/config.json"));
    const bytes = @embedFile("../models/testdata/lightonocr3/invoice.png");
    var prepared = try prepareProjectedImageResident(a, model, bytes, .{}, .{});
    defer prepared.deinit();
    try prepared.validateFor(try configFromResidentModel(model), .{});
    // Check every stored patch element against the original normalized CHW
    // path, including interleaved spatial merge groups on a real page.
    const decoded = try image.decode(a, bytes);
    defer decoded.deinit(a);
    const cfg = prepared.cfg;
    const g = prepared.geometry;
    const chw = try image.preprocessDecodedRectScaledWithResample(a, decoded, @intCast(g.width), @intCast(g.height), cfg.image_mean, cfg.image_std, 1.0 / 255.0, .pillow_bicubic);
    defer a.free(chw);
    for (0..3) |c| for (0..g.height) |y| for (0..g.width) |x| {
        const py = y / cfg.patch_size;
        const px = x / cfg.patch_size;
        const group = (py / cfg.spatial_merge) * g.merged_x + px / cfg.spatial_merge;
        const token = (group * cfg.spatial_merge + py % cfg.spatial_merge) * cfg.spatial_merge + px % cfg.spatial_merge;
        const element = ((token * 3 + c) * cfg.patch_size + y % cfg.patch_size) * cfg.patch_size + x % cfg.patch_size;
        try std.testing.expectEqual(@as(u32, @bitCast(chw[(c * g.height + y) * g.width + x])), @as(u32, @bitCast(prepared.patch_rows[element])));
    };
    try std.testing.expect(prepared.patch_rows.len > 0 and prepared.geometry.tokenCount() > 0);
    const inspected = try PromptImages.inspect(&.{bytes}, .{});
    const full_geometry = try inspected.batchGeometry(.cuda, model, 4096);
    try std.testing.expectEqualDeep(try residentBatchGeometryForShape(.cuda, prepared.geometry), full_geometry);
    const bounded = try inspected.batchGeometry(.cuda, model, 128);
    try std.testing.expect(full_geometry.key != bounded.key);
    try std.testing.expectEqualDeep(try residentBatchGeometry(.cuda, model, bytes, try inspected.limits.forPrompt(128, 1)), bounded);
    const planned = try planResidentCudaPatchUploadBytes(model, &.{ bytes, bytes }, .{});
    try std.testing.expectEqual(std.mem.sliceAsBytes(prepared.patch_rows).len, planned); // max single, never image sum
    try std.testing.expectEqual(planned, try prepared.cudaPatchUploadBytes(model, .{}));
    const feature_bytes = prepared.geometry.tokenCount() * prepared.cfg.text_hidden * @sizeOf(f32);
    try std.testing.expectEqual(feature_bytes, try planResidentFeaturePublicationBytes(model, &.{bytes}, .{}));
    try std.testing.expectEqual(ImageWorkspace{ .publication_bytes = feature_bytes, .upload_bytes = planned }, try planResidentImageWorkspace(model, &.{bytes}, .{}, true, planned));
    try std.testing.expectEqual(ImageWorkspace{ .publication_bytes = feature_bytes }, try planResidentImageWorkspace(model, &.{bytes}, .{}, true, planned - 1));
    try std.testing.expectEqual(@as(usize, 0), try planResidentFeaturePublicationBytes(model, &.{ bytes, bytes }, .{}));
    try std.testing.expectError(error.VisionAdmissionExceeded, planResidentFeaturePublicationBytes(model, &.{bytes}, .{ .max_decoded_pixels = 1 }));
    var other = prepared.cfg;
    other.text_hidden += 1;
    try std.testing.expectError(error.InvalidPreparedImage, prepared.validateFor(other, .{}));
    try std.testing.expectError(error.VisionAdmissionExceeded, prepared.validateFor(prepared.cfg, .{ .max_decoded_pixels = 1 }));
    try std.testing.expectError(error.VisionAdmissionExceeded, prepared.validateFor(prepared.cfg, .{ .max_encoded_image_bytes = 1 }));
    const full = prepared.patch_rows;
    prepared.patch_rows = full[0 .. full.len - 1];
    defer prepared.patch_rows = full;
    try std.testing.expectError(error.InvalidPreparedImage, prepared.validateFor(prepared.cfg, .{}));
}

test "LightOnOCR3 CPU image preparation cancels in kernels and restores its caller scope" {
    const Counter = struct {
        calls: usize = 0,
        cancel_at: usize,
        fn check(raw: ?*const anyopaque) !void {
            const self: *@This() = @ptrCast(@alignCast(@constCast(raw.?)));
            self.calls += 1;
            if (self.calls >= self.cancel_at) return error.Cancelled;
        }
    };
    var outer = Counter{ .cancel_at = std.math.maxInt(usize) };
    const scope = image_work_control.Scope.enter(.{ .context = &outer, .check_fn = Counter.check });
    defer scope.deinit();
    var cancelled = Counter{ .cancel_at = 4 };
    const a = std.testing.allocator;
    const model = try gpt_config.parseConfig(a, @embedFile("../models/testdata/lightonocr3/config.json"));
    try std.testing.expectError(error.Cancelled, prepareProjectedImageResident(a, model, @embedFile("../models/testdata/lightonocr3/invoice.png"), .{}, .{ .context = &cancelled, .check_fn = Counter.check }));
    try std.testing.expect(cancelled.calls >= 4);
    try image_work_control.check();
    try std.testing.expectEqual(@as(usize, 1), outer.calls);
}

test "full-page HD64 packed vision charges both Metal producers at padded and maximum rows" {
    if (comptime @bitSizeOf(usize) < 64) return error.SkipZigTest;
    const cfg = try gpt_config.parseConfig(std.testing.allocator, @embedFile("../models/testdata/lightonocr3/config.json"));
    try std.testing.expect(defaultResidentVisionBudget(cfg));
    var other = cfg;
    other.vision_num_position_embeddings += 1;
    try std.testing.expect(!defaultResidentVisionBudget(other));

    var large = cfg;
    large.hidden_size = 2560;
    large.vision_out_hidden_size = 2560;
    large.vision_hidden_size = 1024;
    large.vision_embed_dim = 1024;
    large.vision_num_attention_heads = 16;
    large.vision_intermediate_size = 4096;
    large.vision_num_hidden_layers = 24;
    try std.testing.expect(defaultResidentVisionBudget(large));
    large.qwen35_metal_resident_vision = true;
    const limits = Limits{ .max_merged_tokens = 4096, .hard_max_merged_tokens = 4096 };
    for ([_][2]usize{ .{ 110, 146 }, .{ 126, 128 }, .{ 128, 128 } }, [_]usize{ 16_060, 16_128, 16_384 }, [_]usize{ 16_128, 16_128, 16_384 }) |grid, rows, padded| {
        const dimensions = image.EncodedImageInfo{ .width = @intCast(grid[0] * 16), .height = @intCast(grid[1] * 16) };
        const plan = try estimateAdmissionForImageDimensionsWithBackend(&.{dimensions}, large, limits, .metal);
        // A nonresident Metal request shares the generic score allowance,
        // with the actual packed bank span isolated from CPU/WASM admission.
        const generic = try estimateAdmissionForImageDimensionsWithBackend(&.{dimensions}, large, limits, .generic);
        var fallback = large;
        fallback.qwen35_metal_resident_vision = false;
        const fallback_metal = try estimateAdmissionForImageDimensionsWithBackend(&.{dimensions}, fallback, limits, .metal);
        const legacy_banks = 4096 * 3 * 1024 * @sizeOf(f32);
        const per_bank = padded * 3 * 1024 * @sizeOf(u16);
        try std.testing.expectEqual(generic.backend_scratch_bytes - legacy_banks + 2 * per_bank, fallback_metal.backend_scratch_bytes);
        try std.testing.expectEqual(per_bank, PackedVisionQkv.bankBytes(1, rows, 16, 64).?);
        try std.testing.expectEqual(4 * per_bank, PackedVisionQkv.bankBytes(4, rows, 16, 64).?);
        try std.testing.expectEqual(4 * per_bank, @import("../backends/metal_workspace_geometry.zig").visionQkvBankBytes(4, rows, 16, 64));
        try std.testing.expectEqual(rows / 4, plan.visual_tokens);
        const hidden = rows * 1024 * @sizeOf(f32);
        const merge = (rows / 4) * (12 * 1024 + 2560) * @sizeOf(f32);
        try std.testing.expectEqual(27 * hidden + merge + 2 * per_bank, plan.backend_scratch_bytes);
        const host_preprocessing = dimensions.width * dimensions.height * @as(usize, 4 + 2 * 3 * @sizeOf(f32));
        const host_per_block = plan.host_scratch_bytes - host_preprocessing;
        for ([_]struct { blocks: u8, pipeline: bool, retained: usize }{
            .{ .blocks = 3, .pipeline = false, .retained = 3 },
            .{ .blocks = 2, .pipeline = true, .retained = 4 },
        }) |case| {
            var grouped_limits = limits;
            grouped_limits.metal_frame_blocks = case.blocks;
            grouped_limits.metal_frame_pipeline = case.pipeline;
            const grouped = try estimateAdmissionForImageDimensionsWithBackend(&.{dimensions}, large, grouped_limits, .metal);
            try std.testing.expectEqual(case.retained * (27 * hidden + merge) + 2 * per_bank, grouped.backend_scratch_bytes);
            try std.testing.expectEqual(case.retained * host_per_block + host_preprocessing, grouped.host_scratch_bytes);
            if (rows == 16_060 and case.blocks == 3) try std.testing.expectEqual(@as(usize, 6_241_880_064), grouped.backend_scratch_bytes);
        }
    }
    try std.testing.expect(PackedVisionQkv.bankBytes(1, 65_537, 16, 64) == null);
    try std.testing.expect(PackedVisionQkv.bankBytes(5, 16_384, 16, 64) == null);
}

test "LightOnOCR3 resident vision budget preserves host banks and complete grouped working bounds" {
    for ([_]usize{ 768, 1024 }) |h| {
        var cfg = gpt_config.Config{ .family = .qwen3_5, .hidden_size = if (h == 768) 1024 else 2560, .vision_hidden_size = @intCast(h), .vision_intermediate_size = @intCast(h * 4), .vision_num_attention_heads = @intCast(h / 64), .vision_patch_size = 16, .vision_spatial_merge_size = 2 };
        const dims = image.EncodedImageInfo{ .width = 2048, .height = 2048 };
        var limits = Limits{ .max_merged_tokens = 4096, .hard_max_merged_tokens = 4096 };
        const old = try estimateAdmissionForImageDimensionsWithBackend(&.{dims}, cfg, limits, .metal);
        cfg.qwen35_metal_resident_vision = true;
        const current = try estimateAdmissionForImageDimensionsWithBackend(&.{dims}, cfg, limits, .metal);
        const geometry = try targetGeometryForLayout(16, 2, dims.width, dims.height, limits);
        const hidden = geometry.patchCount() * h * @sizeOf(f32);
        const merge = geometry.tokenCount() * (12 * h + cfg.hidden_size) * @sizeOf(f32);
        const packed_pair = std.mem.alignForward(usize, geometry.patchCount(), 128) * h * 3 * @sizeOf(f32);
        try std.testing.expectEqual(27 * hidden + merge + packed_pair, current.backend_scratch_bytes);
        try std.testing.expect(current.backend_scratch_bytes >= 30 * hidden + packed_pair);
        try std.testing.expect(current.backend_scratch_bytes < old.backend_scratch_bytes);
        try std.testing.expectEqual(old.host_scratch_bytes, current.host_scratch_bytes);
        try std.testing.expectEqual(old.visual_tokens, current.visual_tokens);
        limits.metal_frame_blocks = 4;
        const grouped = try estimateAdmissionForImageDimensionsWithBackend(&.{dims}, cfg, limits, .metal);
        try std.testing.expectEqual((current.backend_scratch_bytes - packed_pair) * 4 + packed_pair, grouped.backend_scratch_bytes);
        const preprocessing = dims.width * dims.height * @as(usize, 4 + 2 * 3 * @sizeOf(f32));
        try std.testing.expectEqual((current.host_scratch_bytes - preprocessing) * 4 + preprocessing, grouped.host_scratch_bytes);
        cfg.family = .qwen3_vl;
        try std.testing.expectError(error.UnsupportedResidentVisionBudget, estimateAdmissionForImageDimensionsWithBackend(&.{dims}, cfg, limits, .metal));
    }
}

test "LightOnOCR3 Metal pages encode up to the checkpoint's 16,384 merged tokens with a row-chunked MLP budget" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(io, .{ .sub_path = "preprocessor_config.json", .data = @embedFile("../models/testdata/lightonocr3/preprocessor_config.json") });
    const path = try tmp.dir.realPathFileAlloc(io, ".", a);
    defer a.free(path);
    var cfg = try gpt_config.parseConfig(a, @embedFile("../models/testdata/lightonocr3/config.json"));
    // The checkpoint's longest_edge (16,777,216 pixels) is 16,384 merged
    // tokens. Metal encodes all of them; other backends keep 4,096.
    const metal = try loadPreprocessorLimits(a, path, cfg, .metal);
    try std.testing.expectEqual(@as(usize, 16_384), metal.max_merged_tokens);
    try std.testing.expectEqual(@as(usize, 16_384), metal.hard_max_merged_tokens);
    try metal.validate();
    try std.testing.expectEqual(@as(usize, 4096), (try loadPreprocessorLimits(a, path, cfg, .cuda)).max_merged_tokens);
    try std.testing.expectEqual(@as(usize, 4096), (try loadPreprocessorLimits(a, path, cfg, .generic)).max_merged_tokens);
    // A page larger than its budget admits falls back to the earlier cap.
    var capped_cfg = cfg;
    capped_cfg.qwen35_vision_page_token_cap = @intCast(backend_page_merged_tokens_default);
    try std.testing.expectEqual(@as(usize, 4096), (try loadPreprocessorLimits(a, path, capped_cfg, .metal)).max_merged_tokens);
    var over = metal;
    over.hard_max_merged_tokens = 16_385;
    over.max_merged_tokens = 16_385;
    try std.testing.expectError(error.InvalidVisionLimits, over.validate());

    // A 4,096 x 4,096 page is 256 x 256 patches, encoded at full size.
    const dims = image.EncodedImageInfo{ .width = 4096, .height = 4096 };
    const geometry = try targetGeometryForLayout(16, 2, dims.width, dims.height, metal);
    try std.testing.expectEqual(@as(usize, 65_536), geometry.patchCount());
    try std.testing.expectEqual(@as(usize, 16_384), geometry.tokenCount());
    // The packed attention bank covers the whole page.
    try std.testing.expect(PackedVisionQkv.bankBytes(1, 65_536, 12, 64) != null);
    try std.testing.expect(PackedVisionQkv.bankBytes(1, 65_537, 12, 64) == null);

    cfg.qwen35_metal_resident_vision = true;
    const plan = try estimateAdmissionForImageDimensionsWithBackend(&.{dims}, cfg, metal, .metal);
    try std.testing.expectEqual(@as(usize, 16_384), plan.visual_tokens);
    const h: usize = cfg.vision_hidden_size;
    const hidden = 65_536 * h * @sizeOf(f32);
    const merge = 16_384 * (12 * h + cfg.hidden_size) * @sizeOf(f32);
    const chunk = vision_mlp_chunk_rows * (3 * h * @sizeOf(f32) + @as(usize, cfg.vision_intermediate_size) * (2 * @sizeOf(f32) + @sizeOf(u16)));
    const banks = 2 * 65_536 * h * 3 * @sizeOf(u16);
    try std.testing.expectEqual(12 * hidden + chunk + merge + banks, plan.backend_scratch_bytes);
    // The 0.8B page's vision scratch stays under 4.5 GiB, below the 27H a
    // whole-page MLP would charge (5.3 GiB before banks and merge).
    try std.testing.expect(plan.backend_scratch_bytes < 4608 * 1024 * 1024);
    try std.testing.expect(plan.backend_scratch_bytes < 27 * hidden);
}

test "Qwen3-VL vision pipeline drains both tensor banks on completion cancellation and failures" {
    const native_compute = @import("../ops/native_compute.zig");
    const Fake = struct {
        mode: usize,
        active: bool = false,
        submitted: bool = false,
        active_mask: u16 = 0,
        submitted_mask: u16 = 0,
        freed_mask: u16 = 0,
        premature_frees: u16 = 0,
        duplicate_frees: usize = 0,
        invalid_frames: usize = 0,
        submit_calls: usize = 0,
        wait_calls: usize = 0,
        failed_wait: bool = false,
        fn get(raw: *anyopaque) *@This() {
            return @ptrCast(@alignCast(raw));
        }
        fn begin(raw: *anyopaque) !bool {
            const f = get(raw);
            if (f.mode == 4) return false;
            if (f.active) f.invalid_frames += 1;
            f.active = true;
            return true;
        }
        fn hasActive(raw: *anyopaque) bool {
            return get(raw).active;
        }
        fn hasSubmitted(raw: *anyopaque) bool {
            return get(raw).submitted;
        }
        fn submit(raw: *anyopaque) !void {
            const f = get(raw);
            f.submit_calls += 1;
            if (f.mode == 2 and f.submit_calls == 2) return error.InjectedSubmitFailure;
            if (!f.active or f.submitted) f.invalid_frames += 1;
            f.submitted = true;
            f.active = false;
            f.submitted_mask = f.active_mask;
            f.active_mask = 0;
            if (f.mode == 6 and f.submit_calls == 2) return error.InjectedSubmitFailure;
        }
        fn wait(raw: *anyopaque) !void {
            const f = get(raw);
            if (!f.submitted) return;
            f.wait_calls += 1;
            if (f.mode == 3 and !f.failed_wait) {
                f.failed_wait = true;
                return error.InjectedWaitFailure;
            }
            f.submitted = false;
            f.submitted_mask = 0;
        }
        fn submitWait(raw: *anyopaque) !void {
            try submit(raw);
            try wait(raw);
        }
        fn cancel(raw: *anyopaque) !void {
            const f = get(raw);
            f.active = false;
            f.active_mask = 0;
        }
        fn free(raw: *anyopaque, tensor: CT) void {
            const f = get(raw);
            const bit = @as(u16, 1) << @as(u4, @intCast(@intFromPtr(tensor)));
            // The previous group's output is also the active group's input.
            // Cancel alone cannot make that tensor safe to free.
            if ((f.active_mask | f.submitted_mask) & bit != 0) f.premature_frees |= bit;
            if (f.freed_mask & bit != 0) f.duplicate_frees += 1;
            f.freed_mask |= bit;
        }
    };
    for (0..7) |mode| {
        var fake = Fake{ .mode = mode };
        var table = native_compute.vtable_impl;
        table.freeTensor = Fake.free;
        table.regions.commands.beginFrame = Fake.begin;
        table.regions.commands.hasActiveFrame = Fake.hasActive;
        table.regions.commands.hasSubmittedFrame = Fake.hasSubmitted;
        table.regions.commands.submitFrame = Fake.submit;
        table.regions.commands.waitSubmittedFrame = Fake.wait;
        table.regions.commands.submitAndWaitFrame = Fake.submitWait;
        table.regions.commands.cancelFrame = Fake.cancel;
        const cb = ComputeBackend{ .ptr = &fake, .vtable = &table };
        var group = VisionFrameGroup.init(&cb, 2, mode != 5);
        var encoded: usize = 0;
        var failure: ?anyerror = null;
        for (0..6) |index| {
            group.begin(true) catch |err| {
                failure = err;
                break;
            };
            // Track the producer output as well as the input; the next group
            // borrows that output while the first producer is still in flight.
            fake.active_mask |= (@as(u16, 1) << @as(u4, @intCast(index + 1))) |
                (@as(u16, 1) << @as(u4, @intCast(index + 2)));
            encoded += 1;
            group.finishBlock(@ptrFromInt(index + 1), index == 5) catch |err| {
                failure = err;
                break;
            };
            if (mode == 1 and encoded == 3) break;
        }
        group.deinit();
        try std.testing.expect(!fake.active and !fake.submitted);
        try std.testing.expectEqual(@as(u16, 0), fake.active_mask | fake.submitted_mask);
        const expected = (@as(u16, 1) << @as(u4, @intCast(encoded + 1))) - 2;
        try std.testing.expectEqual(expected, fake.freed_mask);
        // The final/current output remains the caller's property.
        Fake.free(&fake, @ptrFromInt(encoded + 1));
        try std.testing.expectEqual(@as(u16, 0), fake.premature_frees);
        try std.testing.expectEqual(@as(usize, 0), fake.duplicate_frees);
        try std.testing.expectEqual(@as(usize, 0), fake.invalid_frames);
        switch (mode) {
            0 => {
                try std.testing.expect(failure == null);
                try std.testing.expectEqual(@as(usize, 3), group.submits);
                try std.testing.expectEqual(group.submits, group.waits);
                try std.testing.expectEqual(@as(usize, 2), group.overlaps);
            },
            1 => try std.testing.expect(failure == null),
            2, 6 => try std.testing.expectEqual(error.InjectedSubmitFailure, failure.?),
            3 => try std.testing.expectEqual(error.InjectedWaitFailure, failure.?),
            4 => try std.testing.expectEqual(error.PreparedVisionUnavailable, failure.?),
            5 => {
                try std.testing.expect(failure == null);
                try std.testing.expectEqual(@as(usize, 3), group.submits);
                try std.testing.expectEqual(@as(usize, 0), group.overlaps);
            },
            else => unreachable,
        }
    }
}

test "LightOnOCR3 CUDA resident vision batch width preserves other backend ceilings" {
    try std.testing.expectEqual(@as(usize, if (platform.env.getenvBool("ANTFLY_LIGHTONOCR3_CUDA_WIDE_MICROBATCHES")) 16 else 8), maxResidentVisionBatchItems(.cuda));
    try std.testing.expectEqual(@as(usize, 4), maxResidentVisionBatchItems(.metal));
    try std.testing.expectEqual(@as(usize, 4), maxResidentVisionBatchItems(.native));
}

test "LightOnOCR3 full page vision batching fits the CUDA kernel contract and preserves Metal bounds" {
    const cuda_geometry = @import("../ops/cuda/encoder_block_bf16.zig");
    for ([_]usize{ 1, 4096, 7600, 8192, 16_384 }) |patches| {
        const count = residentVisionBatchItemLimit(.cuda, patches);
        try std.testing.expect(count >= 2);
        try std.testing.expect(cuda_geometry.validRowGeometry(patches * count, count));
    }
    try std.testing.expectEqual(@as(usize, 4), residentVisionBatchItemLimit(.cuda, 16_384));
    try std.testing.expectEqual(@as(usize, 0), residentVisionBatchItemLimit(.cuda, 16_385));
    try std.testing.expectEqual(@as(usize, 0), residentVisionBatchItemLimit(.cuda, 0));
    try std.testing.expectEqual(@as(usize, 4), residentVisionBatchItemLimit(.metal, 4096));
    try std.testing.expectEqual(@as(usize, 0), residentVisionBatchItemLimit(.metal, 4097));
    try std.testing.expectEqual(@as(usize, 0), residentVisionBatchItemLimit(.native, 1));
    const geometry = Geometry{ .width = 2048, .height = 2048, .grid_x = 128, .grid_y = 128, .merged_x = 64, .merged_y = 64 };
    const shape = try residentBatchGeometryForShape(.cuda, geometry);
    try std.testing.expectEqual((@as(u64, 2048) << 32) | 2048, shape.key);
    try std.testing.expectEqual(@as(usize, 4), shape.max_items);
    // Callers must use their existing serial encoder for this Metal shape.
    try std.testing.expectError(error.UnsupportedBatchedVision, residentBatchGeometryForShape(.metal, geometry));
    var invalid = geometry;
    invalid.grid_x = std.math.maxInt(usize);
    try std.testing.expectError(error.UnsupportedBatchedVision, residentBatchGeometryForShape(.cuda, invalid));
}

test "LightOnOCR3 CUDA vision block activation follows checkpoint tanh GELU independently of exact merger GELU" {
    const a = std.testing.allocator;
    const model_config = try gpt_config.parseConfig(a, @embedFile("../models/testdata/lightonocr3/config.json"));
    var cfg = try configFromResidentModel(model_config);
    try std.testing.expect(cfg.block_gelu_tanh);
    const Oracle = struct {
        fn check(cb: *const ComputeBackend, config: Config) !void {
            const values = [_]f32{ -4, -2.5, -1, -0.001, 0, 0.001, 1, 2.5, 4 };
            const input = try cb.fromFloat32(&values);
            defer cb.free(input);
            const output = try visionBlockActivation(cb, config, input);
            defer cb.free(output);
            const result = try cb.toFloat32(output, std.testing.allocator);
            defer std.testing.allocator.free(result);
            for (values, result) |value, actual| {
                const x: f64 = value;
                const reference: f32 = @floatCast(0.5 * x * (1 + std.math.tanh(@sqrt(@as(f64, 2.0 / std.math.pi)) * (x + 0.044715 * x * x * x))));
                try std.testing.expectApproxEqAbs(reference, actual, 2e-5);
            }
            // The exact merger operation remains available, and differs at
            // x=2.5 enough to detect accidentally routing both through it.
            const merger = (try cb.geluExact(input)).?;
            defer cb.free(merger);
            const exact = try cb.toFloat32(merger, std.testing.allocator);
            defer std.testing.allocator.free(exact);
            try std.testing.expect(@abs(result[7] - exact[7]) > 1e-4);
            const unchanged = try cb.toFloat32(input, std.testing.allocator);
            defer std.testing.allocator.free(unchanged);
            try std.testing.expectEqualSlices(f32, &values, unchanged);
        }
    };
    const native_compute = @import("../ops/native_compute.zig");
    var store = native_compute.WeightStore{ .allocator = a, .resident_weights = .{}, .lazy_weights = .{} };
    var native = native_compute.NativeCompute.init(a, &store, null);
    defer native.deinit();
    const cb = ComputeBackend{ .ptr = &native, .vtable = &native_compute.vtable_impl };
    try Oracle.check(&cb, cfg);
    if (comptime build_options.enable_cuda) {
        const CudaCompute = @import("../ops/cuda/cuda_compute.zig").CudaCompute;
        optional_cuda: {
            var cuda = CudaCompute.testing.init(a) catch |err| switch (err) {
                error.SkipZigTest => break :optional_cuda,
                else => return err,
            };
            defer cuda.deinit();
            const cuda_cb = cuda.computeBackend();
            try Oracle.check(&cuda_cb, cfg);
        }
    }
    cfg.block_gelu_tanh = false;
    const input = try cb.fromFloat32(&.{2.5});
    defer cb.free(input);
    const fallback = try visionBlockActivation(&cb, cfg, input);
    defer cb.free(fallback);
    const exact = (try cb.geluExact(input)).?;
    defer cb.free(exact);
    const result = try cb.toFloat32(fallback, a);
    defer a.free(result);
    const expected = try cb.toFloat32(exact, a);
    defer a.free(expected);
    try std.testing.expectEqualSlices(f32, expected, result);
}

test "LightOnOCR3 CUDA learned positions preserve host interpolation merge order and resident transfers" {
    if (comptime !build_options.enable_cuda) return error.SkipZigTest;
    const CudaCompute = @import("../ops/cuda/cuda_compute.zig").CudaCompute;
    const tensor_mod = @import("../backends/tensor.zig");
    const a = std.testing.allocator;
    for ([_]usize{ 768, 1024 }) |dim| for ([_]bool{ false, true }) |bf16| {
        var compute = CudaCompute.init(a) catch |err| switch (@as(anyerror, err)) {
            error.CudaUnavailable, error.NoCudaDevices => return error.SkipZigTest,
            else => return err,
        };
        defer compute.deinit();
        if (!@import("../ops/cuda/paged_attention_bf16.zig").packetSupported(compute.ctx.info.compute_major, compute.ctx.info.driver_version)) return error.SkipZigTest;
        compute.capability_profile = .lightonocr3;
        const cb = compute.computeBackend();
        const values = try a.alloc(f32, 48 * 48 * dim);
        defer a.free(values);
        for (values, 0..) |*value, i| value.* = @as(f32, @floatFromInt(@as(i32, @intCast((i * 7) % 41)) - 20)) / 32;
        const shape = [_]i64{ 48 * 48, @intCast(dim) };
        const name = "model.visual.pos_embed.weight";
        if (bf16) {
            const bits = try a.alloc(u16, values.len);
            defer a.free(bits);
            for (values, bits) |value, *b| b.* = @intCast(@as(u32, @bitCast(value)) >> 16);
            const tensor = tensor_mod.Tensor{ .data = std.mem.sliceAsBytes(bits), .dtype = .bf16, .shape = &shape, .name = name, .allocator = a, .owns_data = false, .owns_shape = false };
            try compute.insertBf16WeightFromTensor(try a.dupe(u8, name), &tensor);
        } else {
            const tensor = tensor_mod.Tensor{ .data = std.mem.sliceAsBytes(values), .dtype = .f32, .shape = &shape, .name = name, .allocator = a, .owns_data = false, .owns_shape = false };
            try compute.insertWeightFromTensor(try a.dupe(u8, name), &tensor);
        }
        const cfg = Config{ .text_hidden = 1024, .vision_hidden = dim, .intermediate = dim * 4, .block_count = 1, .head_count = dim / 64, .image_size = 48, .patch_size = 1, .spatial_merge = 2, .layer_norm_eps = 1e-5, .image_mean = .{ 0, 0, 0 }, .image_std = .{ 1, 1, 1 }, .is_qwen35 = true };
        var weights = WeightCache.initResident(a, &cb, cfg);
        defer weights.deinit();
        // Independent host reference uses exactly the existing projector.
        weights.position_f32 = try a.dupe(f32, values);
        for ([_][2]usize{ .{ 2, 2 }, .{ 34, 50 }, .{ 128, 128 } }) |grid| {
            const geometry = Geometry{ .width = grid[0], .height = grid[1], .grid_x = grid[0], .grid_y = grid[1], .merged_x = grid[0] / 2, .merged_y = grid[1] / 2 };
            const input_values = try a.alloc(f32, geometry.patchCount() * dim);
            defer a.free(input_values);
            for (input_values, 0..) |*value, i| value.* = @as(f32, @floatFromInt(@as(i32, @intCast((i * 13) % 37)) - 18)) / 128;
            const input = try cb.fromFloat32Shape(input_values, &.{ @intCast(geometry.patchCount()), @intCast(dim) });
            defer cb.free(input);
            const expected = try a.dupe(f32, input_values);
            defer a.free(expected);
            try addInterpolatedPositions(&weights, expected, cfg, geometry);
            const before = compute.stats;
            const positioned = try addInterpolatedPositionsTensor(&cb, a, &weights, input, cfg, geometry);
            defer cb.free(positioned);
            try std.testing.expectEqual(before.h2d_bytes, compute.stats.h2d_bytes);
            try std.testing.expectEqual(before.d2h_bytes, compute.stats.d2h_bytes);
            const actual = try cb.toFloat32(positioned, a);
            defer a.free(actual);
            for (expected, actual) |e, value| try std.testing.expectApproxEqAbs(e, value, 1e-6);
            const unchanged = try cb.toFloat32(input, a);
            defer a.free(unchanged);
            try std.testing.expectEqualSlices(f32, input_values, unchanged);
            const table = try weights.weight("v.position_embd.weight");
            const table_values = try cb.toFloat32(table, a);
            defer a.free(table_values);
            try std.testing.expectEqualSlices(f32, values, table_values);
            const launches = compute.ctx.stats.kernel_launches;
            try std.testing.expect(try CudaCompute.lightOnVisionPositions(&cb, input, table, 1, 2, 2, 48, dim) == null);
            compute.resident_training_cache = true;
            try std.testing.expect(try CudaCompute.lightOnVisionPositions(&cb, input, table, grid[0], grid[1], 2, 48, dim) == null);
            compute.resident_training_cache = false;
            try std.testing.expectEqual(launches, compute.ctx.stats.kernel_launches);
        }
        try std.testing.expectEqual(@as(usize, 3), compute.lighton.vision_fused.position_calls);
    };
}

test "LightOnOCR3 device feature prompt assembly preserves host bytes source tensors and backend preflight" {
    const a = std.testing.allocator;
    const native_compute = @import("../ops/native_compute.zig");
    var store = native_compute.WeightStore{ .allocator = a, .resident_weights = .{}, .lazy_weights = .{} };
    var native = native_compute.NativeCompute.init(a, &store, null);
    defer native.deinit();
    const cb = ComputeBackend{ .ptr = &native, .vtable = &native_compute.vtable_impl };
    const text = [_]f32{ -0.0, 1.5, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11 };
    const visual = [_]f32{ 17, -0.0, -19, 23, 29, 31 };
    const base = try cb.fromFloat32Shape(&text, &.{ 4, 3 });
    defer cb.free(base);
    const features = try cb.fromFloat32Shape(&visual, &.{ 2, 3 });
    defer cb.free(features);
    const mask = [_]bool{ false, true, true, false };
    for ([_]f32{ 1, 2, -1 }) |scale| {
        const expected = try assembleVisualPromptTensor(&cb, a, base, &visual, &mask, 3, scale);
        defer cb.free(expected);
        const actual = try assembleVisualPromptTensorDevice(&cb, a, base, features, 2, &mask, 3, scale);
        defer cb.free(actual);
        const left = try cb.toFloat32(expected, a);
        defer a.free(left);
        const right = try cb.toFloat32(actual, a);
        defer a.free(right);
        try std.testing.expectEqualSlices(u8, std.mem.sliceAsBytes(left), std.mem.sliceAsBytes(right));
    }
    const destination = try cb.fromFloat32Shape(&text, &.{ 4, 3 });
    defer cb.free(destination);
    const one = qwen3vl_plan.VisionGrid{ .temporal = 1, .height = 2, .width = 2 };
    const spans = [_]qwen3vl_plan.VisualSpan{
        .{ .token_offset = 0, .token_count = 1, .grid = one },
        .{ .token_offset = 2, .token_count = 1, .grid = one },
    };
    try std.testing.expectError(error.InvalidTensorShape, copyPromptVisualSpans(&cb, a, destination, features, &spans, 4, 1, 3));
    try std.testing.expectError(error.ImageTokenLengthMismatch, copyPromptVisualSpans(&cb, a, destination, features, spans[0..1], 4, 2, 3));
    try std.testing.expect(try copyPromptVisualSpans(&cb, a, destination, features, &spans, 4, 2, 3));
    const copied = try cb.toFloat32(destination, a);
    defer a.free(copied);
    const result = visual[0..3].* ++ text[3..6].* ++ visual[3..6].* ++ text[9..12].*;
    try std.testing.expectEqualSlices(u8, std.mem.sliceAsBytes(&result), std.mem.sliceAsBytes(copied));
    var counts = [_]usize{2};
    var grids = [_]qwen3vl_plan.VisionGrid{.{ .temporal = 1, .height = 2, .width = 4 }};
    // Borrowed test metadata is never consumed by the failing preflight.
    const invalid_backend = ProjectedImages{
        .allocator = a,
        .embeddings = &.{},
        .device_embeddings = features,
        .device_backend = .{ .ptr = cb.ptr, .release_fn = cb.vtable.freeTensor },
        .deepstack_embeddings = &.{},
        .tokens_per_image = &counts,
        .grids = &grids,
        .preprocess_evidence = &.{},
        .preprocess_spatial_patches = &.{},
        .hidden_size = 3,
        .deepstack_layer_count = 0,
    };
    try std.testing.expectError(error.UnsupportedResidentQwenVision, prepareExpandedPromptEmbeddings(&cb, a, .{ .family = .qwen3_5, .hidden_size = 3, .vocab_size = 8, .image_token_index = 5 }, &.{ 0, 5, 1 }, invalid_backend, 8));
    const untouched = try cb.toFloat32(features, a);
    defer a.free(untouched);
    try std.testing.expectEqualSlices(u8, std.mem.sliceAsBytes(&visual), std.mem.sliceAsBytes(untouched));
}

test "CUDA Qwen vision admission preserves tokens and host bytes without quadratic score scratch" {
    const cfg = gpt_config.Config{ .family = .qwen3_5, .hidden_size = 2560, .vision_hidden_size = 1024, .vision_intermediate_size = 4096, .vision_num_attention_heads = 16, .vision_patch_size = 16, .vision_spatial_merge_size = 2 };
    const dims = [_]image.EncodedImageInfo{.{ .width = 2048, .height = 2048 }};
    const limits = Limits{ .max_merged_tokens = 4096, .hard_max_merged_tokens = 4096 };
    const generic = try estimateAdmissionForImageDimensionsWithBackend(&dims, cfg, limits, .generic);
    const cuda = try estimateAdmissionForImageDimensionsWithBackend(&dims, cfg, limits, .cuda);
    try std.testing.expectEqual(generic.visual_tokens, cuda.visual_tokens);
    try std.testing.expectEqual(generic.host_scratch_bytes, cuda.host_scratch_bytes);
    try std.testing.expect(cuda.backend_scratch_bytes < generic.backend_scratch_bytes);
    try std.testing.expect(cuda.backend_scratch_bytes < 4 * @as(usize, 1024 * 1024 * 1024));
}

test "batched publication rejects mismatched page funding before backend or image access" {
    // Neither a provider callback nor the borrowed preparation is valid until
    // every page has a matching independently funded publication owner.
    const cb: ComputeBackend = undefined;
    const prepared: PreparedImage = undefined;
    try std.testing.expectError(error.InvalidTensorShape, encodePreparedProjectedImagesDeviceBatchedWithPublication(&cb, std.testing.allocator, .{}, &.{&prepared}, .{}, &.{}));
}

test "projected singleton publication transfers its actual feature owner only after metadata admission" {
    const Runner = struct {
        fn run(a: std.mem.Allocator) !void {
            const native_compute = @import("../ops/native_compute.zig");
            var store = native_compute.WeightStore{ .allocator = a, .resident_weights = .{}, .lazy_weights = .{} };
            var native = native_compute.NativeCompute.init(a, &store, null);
            defer native.deinit();
            const cb = ComputeBackend{ .ptr = &native, .vtable = &native_compute.vtable_impl };
            const values = [_]f32{ -0.0, 1, -2, 3, 5, 8 };
            const cfg = Config{ .text_hidden = 3, .vision_hidden = 3, .intermediate = 6, .block_count = 1, .head_count = 1, .image_size = 4, .patch_size = 1, .spatial_merge = 2, .layer_norm_eps = 1e-5, .image_mean = .{ 0, 0, 0 }, .image_std = .{ 1, 1, 1 } };
            for ([_]bool{ false, true }) |device| {
                const host: []f32 = if (device) &.{} else try a.dupe(f32, &values);
                const tensor = if (device) cb.fromFloat32Shape(&values, &.{ 2, 3 }) catch |err| {
                    a.free(host);
                    return err;
                } else null;
                var encoded = EncodedImage{
                    .embeddings = host,
                    .device_embeddings = tensor,
                    .device_backend = if (device) .{ .ptr = cb.ptr, .release_fn = cb.vtable.freeTensor } else null,
                    .deepstack = &.{},
                    .tokens = 2,
                    .grid = .{ .temporal = 1, .height = 2, .width = 4 },
                    .preprocess_evidence = null,
                    .preprocess_spatial_patches = null,
                };
                defer encoded.deinit(a);
                var publication_cfg = cfg;
                if (!device) {
                    publication_cfg.deepstack_len = 1;
                    encoded.deepstack = try a.dupe(f32, &values);
                    encoded.preprocess_spatial_patches = try a.dupe(f32, &values);
                    encoded.preprocess_evidence = std.mem.zeroes(PreprocessEvidence);
                    encoded.preprocess_evidence.?.source_width = 17;
                }
                const features_ptr = encoded.deepstack.ptr;
                const patches = encoded.preprocess_spatial_patches;
                // Any allocation failure in publication must leave the
                // actual producer ownership intact for its normal unwind.
                var projected = encoded.takeProjectedImage(a, publication_cfg) catch |err| {
                    try std.testing.expectEqual(tensor, encoded.device_embeddings);
                    try std.testing.expectEqual(host.ptr, encoded.embeddings.ptr);
                    try std.testing.expectEqual(features_ptr, encoded.deepstack.ptr);
                    if (patches) |p| try std.testing.expectEqual(p.ptr, encoded.preprocess_spatial_patches.?.ptr);
                    return err;
                };
                defer projected.deinit();
                try std.testing.expect(encoded.device_embeddings == null and encoded.device_backend == null);
                try std.testing.expectEqual(@as(usize, 0), encoded.embeddings.len);
                try std.testing.expectEqual(tensor, projected.device_embeddings);
                try std.testing.expectEqualSlices(usize, &.{2}, projected.tokens_per_image);
                try std.testing.expectEqualDeep(qwen3vl_plan.VisionGrid{ .temporal = 1, .height = 2, .width = 4 }, projected.grids[0]);
                if (patches) |p| {
                    try std.testing.expectEqual(host.ptr, projected.embeddings.ptr);
                    try std.testing.expectEqual(features_ptr, projected.deepstack_embeddings.ptr);
                    try std.testing.expectEqual(p.ptr, projected.preprocess_spatial_patches.ptr);
                    try std.testing.expectEqual(@as(usize, 17), projected.preprocess_evidence[0].source_width);
                    try std.testing.expect(encoded.preprocess_spatial_patches == null);
                }
                if (tensor) |value| {
                    const actual = try cb.toFloat32(value, a);
                    defer a.free(actual);
                    try std.testing.expectEqualSlices(u8, std.mem.sliceAsBytes(&values), std.mem.sliceAsBytes(actual));
                } else try std.testing.expectEqualSlices(u8, std.mem.sliceAsBytes(&values), std.mem.sliceAsBytes(projected.embeddings));
            }
        }
    };
    try Runner.run(std.testing.allocator);
    try std.testing.checkAllAllocationFailures(std.testing.allocator, Runner.run, .{});
}

test "GLiDE CUDA Decider pixels match byte-domain normalization before BF16" {
    const half = [3]f32{ 0.5, 0.5, 0.5 };
    const decider = patchNormalization(true, half, half);
    const standard = patchNormalization(false, half, half);
    const round = @import("antfly_tile").fexpr.roundBf16Value;
    for (0..256) |byte| {
        const x: f32 = @floatFromInt(byte);
        for (0..3) |c| {
            try std.testing.expectEqual((x - 127.5) / 127.5, decider[c][byte]);
            try std.testing.expectEqual((x * (1.0 / 255.0) - 0.5) / 0.5, standard[c][byte]);
        }
    }
    try std.testing.expectEqual(@as(f32, -0.003936767578125), round(decider[0][127]));
    try std.testing.expectEqual(@as(f32, -0.00390625), round(standard[0][127]));
}

test "GLiDE CUDA Decider patch rounds the convolution before adding channel bias" {
    if (!build_options.enable_cuda) return error.SkipZigTest;
    const a = std.testing.allocator;
    var device = try @import("../graph/resident_training_fixture.zig").CudaDevice.init(a);
    defer device.deinit();
    const cb = device.backend.computeBackend();
    // 1 + 2^-8 is exactly halfway between BF16 values at 1. The
    // convolution rounds to 1 before the bias cancels the leading term.
    const half_ulp = 1.0 / 256.0;
    const temporal = try cb.fromFloat32Shape(&.{ 1, half_ulp, 1, -half_ulp }, &.{ 2, 2 });
    defer cb.free(temporal);
    const matrix = try cb.fromFloat32Shape(&.{ 1, 1, 1, -1 }, &.{ 2, 2 });
    defer cb.free(matrix);
    const bias = try cb.fromFloat32Shape(&.{ -1, -1 }, &.{2});
    defer cb.free(bias);
    try std.testing.expectEqual(VisionPrecision.standard, VisionPrecision.forDecider(12, 1024));
    try std.testing.expectEqual(VisionPrecision.standard, VisionPrecision.forDecider(16, 1280));
    const flash = VisionPrecision.forDecider(16, 1024);
    const large = VisionPrecision.forDecider(16, 1152);
    try std.testing.expectEqual(VisionPrecision.bf16_split_patch, flash);
    try std.testing.expectEqual(VisionPrecision.bf16_fused_patch, large);
    for ([_]VisionPrecision{ flash, large, .standard }) |precision| {
        const out = try precision.patch(&cb, temporal, matrix, bias, 2, 2, 2);
        defer cb.free(out);
        const actual = try cb.toFloat32(out, a);
        defer a.free(actual);
        const up: f32 = if (precision == .bf16_split_patch) 0 else half_ulp;
        try std.testing.expectEqualSlices(f32, &.{ up, -half_ulp, -half_ulp, up }, actual);
    }
}
