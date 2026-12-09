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

//! DeBERTa paths of `CudaCompute`.
//!
//! Only DeBERTa-specific dispatch, caches and their tests live here. The
//! model-independent backend stays in `cuda_compute.zig`, which aliases the
//! entry points that the vtable and other files reach.

const buffer_mod = @import("../../buffer.zig");
const cuda_artifact = @import("../../artifact.zig");
const cuda_enabled = @import("build_options").enable_cuda;
const driver_mod = @import("../../driver.zig");
const platform = @import("antfly_platform");
const std = @import("std");
const cuda_compute = @import("../../cuda_compute.zig");
const CudaCompute = cuda_compute.CudaCompute;
const AttentionWorkspace = cuda_compute.AttentionWorkspace;
const CT = cuda_compute.CT;
const CudaTensor = cuda_compute.CudaTensor;
const OwnedF32Output = cuda_compute.OwnedF32Output;
const alignedWorkspaceSize = cuda_compute.alignedWorkspaceSize;
const allocDeviceBuffer = cuda_compute.allocDeviceBuffer;
const allocShape2 = cuda_compute.allocShape2;
const appendWorkspaceRegion = cuda_compute.appendWorkspaceRegion;
const checkedAdd = cuda_compute.checkedAdd;
const checkedMul = cuda_compute.checkedMul;
const checkedSub = cuda_compute.checkedSub;
const copyFromHostTracked = cuda_compute.copyFromHostTracked;
const copyFromPinnedUploadArena = cuda_compute.copyFromPinnedUploadArena;
const createTensor = cuda_compute.createTensor;
const cublasLtWorkspace = cuda_compute.cublasLtWorkspace;
const cudaTensorCoreArtifactSupported = cuda_compute.cudaTensorCoreArtifactSupported;
const device_workspace_alignment = cuda_compute.device_workspace_alignment;
const discardUnpublishedDeviceBuffer = cuda_compute.discardUnpublishedDeviceBuffer;
const dupeShape = cuda_compute.dupeShape;
const ensureCount = cuda_compute.ensureCount;
const ensureF32 = cuda_compute.ensureF32;
const gliner25CompactAttentionAvailable = cuda_compute.gliner25CompactAttentionAvailable;
const releaseDeviceBuffer = cuda_compute.releaseDeviceBuffer;
const synchronizeAndDrainDeferredDeviceFrees = cuda_compute.synchronizeAndDrainDeferredDeviceFrees;
const tensorFromCt = cuda_compute.tensorFromCt;
const tryGliner25Bf16Attention = cuda_compute.tryGliner25Bf16Attention;
const tryGliner25GemmAttention = cuda_compute.tryGliner25GemmAttention;
const uploadCachedAttentionMaskI64 = cuda_compute.uploadCachedAttentionMaskI64;
const uploadTempI64 = cuda_compute.uploadTempI64;

const default_deberta_materialized_workspace_limit_bytes: usize = 512 * 1024 * 1024;

const DebertaMaterializedWorkspaceLayout = struct {
    q_f16: usize,
    k_f16: usize,
    v_f16: usize,
    q_r_f16: usize,
    k_r_f16: usize,
    content_scores: usize,
    c2p_scores: usize,
    p2c_scores: usize,
    probabilities_f16: usize,
    output_packed: usize,
    total_bytes: usize,
};

fn debertaMaterializedWorkspaceLayout(
    f16_count_bytes: usize,
    f16_rel_bytes: usize,
    score_bytes: usize,
    rel_score_bytes: usize,
    probability_bytes: usize,
    output_bytes: usize,
) !DebertaMaterializedWorkspaceLayout {
    var cursor: usize = 0;
    const q_f16 = try appendWorkspaceRegion(&cursor, f16_count_bytes);
    const k_f16 = try appendWorkspaceRegion(&cursor, f16_count_bytes);
    const v_f16 = try appendWorkspaceRegion(&cursor, f16_count_bytes);
    const q_r_f16 = try appendWorkspaceRegion(&cursor, f16_rel_bytes);
    const k_r_f16 = try appendWorkspaceRegion(&cursor, f16_rel_bytes);
    const content_scores = try appendWorkspaceRegion(&cursor, score_bytes);
    const c2p_scores = try appendWorkspaceRegion(&cursor, rel_score_bytes);
    const p2c_scores = try appendWorkspaceRegion(&cursor, rel_score_bytes);
    const probabilities_f16 = try appendWorkspaceRegion(&cursor, probability_bytes);
    const output_packed = try appendWorkspaceRegion(&cursor, output_bytes);
    return .{
        .q_f16 = q_f16,
        .k_f16 = k_f16,
        .v_f16 = v_f16,
        .q_r_f16 = q_r_f16,
        .k_r_f16 = k_r_f16,
        .content_scores = content_scores,
        .c2p_scores = c2p_scores,
        .p2c_scores = p2c_scores,
        .probabilities_f16 = probabilities_f16,
        .output_packed = output_packed,
        .total_bytes = try alignedWorkspaceSize(cursor),
    };
}

fn debertaMaterializedWorkspaceLayoutForShape(batch: usize, seq_len: usize, num_heads: usize, head_dim: usize) !DebertaMaterializedWorkspaceLayout {
    if (batch == 0 or seq_len == 0 or num_heads == 0 or head_dim == 0) return error.InvalidShape;
    const hidden = try checkedMul(num_heads, head_dim);
    const count = try checkedMul(try checkedMul(batch, seq_len), hidden);
    const rel_len = try checkedSub(try checkedMul(2, seq_len), 1);
    const packed_rel_count = try checkedMul(batch, try checkedMul(rel_len, hidden));
    const score_count = try checkedMul(try checkedMul(batch, num_heads), try checkedMul(seq_len, seq_len));
    const rel_score_count = try checkedMul(try checkedMul(batch, num_heads), try checkedMul(seq_len, rel_len));
    return debertaMaterializedWorkspaceLayout(
        try checkedMul(count, @sizeOf(u16)),
        try checkedMul(packed_rel_count, @sizeOf(u16)),
        try checkedMul(score_count, @sizeOf(f32)),
        try checkedMul(rel_score_count, @sizeOf(f32)),
        try checkedMul(score_count, @sizeOf(u16)),
        try checkedMul(count, @sizeOf(f32)),
    );
}

fn cudaDebertaMaterializedWorkspaceLimitBytes() usize {
    return if (platform.env.getenvUsize("ANTFLY_INFERENCE_CUDA_DEBERTA_MATERIALIZED_WORKSPACE_MB")) |mb|
        std.math.mul(usize, mb, 1024 * 1024) catch 0
    else
        default_deberta_materialized_workspace_limit_bytes;
}

fn debertaMaterializedAutoTarget(compute_major: i32, compute_minor: i32) bool {
    // Select from compiled tensor-core capability. Per-call shape, scratch,
    // and library checks still decide whether materialized execution fits.
    return cudaTensorCoreArtifactSupported(compute_major, compute_minor);
}

/// Materialized DeBERTa attention follows the same schedule as the fast CPU
/// encoder path: QK^T, QKr^T, and KQr^T are tensor-core GEMMs; a generated
/// kernel gathers relative-position diagonals and applies softmax; P*V is the
/// fourth GEMM. The auto dispatcher selects it only within its bounded B4+
/// S128..256 envelope; explicit mode remains available for diagnostics.
fn tryDebertaMaterializedAttentionF16(
    self: *CudaCompute,
    dst: buffer_mod.DeviceBuffer,
    q: *const CudaTensor,
    k: *const CudaTensor,
    v: *const CudaTensor,
    q_r: *const CudaTensor,
    k_r: *const CudaTensor,
    mask: buffer_mod.DeviceBuffer,
    batch: usize,
    seq_len: usize,
    num_heads: usize,
    head_dim: usize,
) !bool {
    if (self.ctx.info.compute_major < 8 or self.cublaslt == null) return false;
    if (seq_len == 0 or seq_len > 256 or head_dim != 64 or q.dtype != .f32 or k.dtype != .f32 or v.dtype != .f32 or q_r.dtype != .f32 or k_r.dtype != .f32) return false;
    if (self.kernels.deberta_pack_heads_f16 == null or self.kernels.deberta_scores_softmax_f32 == null or self.kernels.deberta_unpack_heads_f32 == null) return false;
    const matrices = checkedMul(batch, num_heads) catch return false;
    const hidden = checkedMul(num_heads, head_dim) catch return false;
    const count = checkedMul(checkedMul(batch, seq_len) catch return false, hidden) catch return false;
    const rel_len = checkedSub(checkedMul(2, seq_len) catch return false, 1) catch return false;
    const rel_count = checkedMul(rel_len, hidden) catch return false;
    const packed_rel_count = checkedMul(batch, rel_count) catch return false;
    const score_count = checkedMul(matrices, checkedMul(seq_len, seq_len) catch return false) catch return false;
    const rel_score_count = checkedMul(matrices, checkedMul(seq_len, rel_len) catch return false) catch return false;
    if (q.elem_count != count or k.elem_count != count or v.elem_count != count or q_r.elem_count != rel_count or k_r.elem_count != rel_count) return false;

    const f16_count_bytes = checkedMul(count, @sizeOf(u16)) catch return false;
    const f16_rel_bytes = checkedMul(packed_rel_count, @sizeOf(u16)) catch return false;
    const score_bytes = checkedMul(score_count, @sizeOf(f32)) catch return false;
    const rel_score_bytes = checkedMul(rel_score_count, @sizeOf(f32)) catch return false;
    const probability_bytes = checkedMul(score_count, @sizeOf(u16)) catch return false;
    const output_bytes = checkedMul(count, @sizeOf(f32)) catch return false;
    const layout = debertaMaterializedWorkspaceLayout(
        f16_count_bytes,
        f16_rel_bytes,
        score_bytes,
        rel_score_bytes,
        probability_bytes,
        output_bytes,
    ) catch return false;
    if (layout.total_bytes > cudaDebertaMaterializedWorkspaceLimitBytes()) {
        self.stats.deberta_materialized_workspace_rejections += 1;
        return false;
    }
    var command = (try AttentionWorkspace.optional(self, layout.total_bytes)) orelse {
        self.stats.deberta_materialized_workspace_rejections += 1;
        return false;
    };
    defer command.deinit(self);
    const arena = command.buffer;
    self.stats.deberta_materialized_workspace_peak_bytes = @max(
        self.stats.deberta_materialized_workspace_peak_bytes,
        layout.total_bytes,
    );
    const q_f16 = try arena.borrowRange(layout.q_f16, f16_count_bytes);
    const k_f16 = try arena.borrowRange(layout.k_f16, f16_count_bytes);
    const v_f16 = try arena.borrowRange(layout.v_f16, f16_count_bytes);
    const q_r_f16 = try arena.borrowRange(layout.q_r_f16, f16_rel_bytes);
    const k_r_f16 = try arena.borrowRange(layout.k_r_f16, f16_rel_bytes);
    const content_scores = try arena.borrowRange(layout.content_scores, score_bytes);
    const c2p_scores = try arena.borrowRange(layout.c2p_scores, rel_score_bytes);
    const p2c_scores = try arena.borrowRange(layout.p2c_scores, rel_score_bytes);
    const probabilities_f16 = try arena.borrowRange(layout.probabilities_f16, probability_bytes);
    const output_packed = try arena.borrowRange(layout.output_packed, output_bytes);

    const blas = &(self.cublaslt orelse return false);
    const workspace = cublasLtWorkspace(self);
    // All four original GEMM plans precede the first pack/cast. Only a
    // metadata-only unsupported decision may select the ordinary fallback.
    var content = blas.preflightF16StridedBatched(&self.ctx, .{ .dst = content_scores, .input = q_f16, .weight = k_f16, .workspace = workspace }, matrices, seq_len, head_dim, seq_len) catch |err| switch (err) {
        error.CublasLtUnsupported => return false,
        else => return err,
    };
    defer content.deinit();
    var c2p = blas.preflightF16StridedBatched(&self.ctx, .{ .dst = c2p_scores, .input = q_f16, .weight = k_r_f16, .workspace = workspace }, matrices, seq_len, head_dim, rel_len) catch |err| switch (err) {
        error.CublasLtUnsupported => return false,
        else => return err,
    };
    defer c2p.deinit();
    var p2c = blas.preflightF16StridedBatched(&self.ctx, .{ .dst = p2c_scores, .input = k_f16, .weight = q_r_f16, .workspace = workspace }, matrices, seq_len, head_dim, rel_len) catch |err| switch (err) {
        error.CublasLtUnsupported => return false,
        else => return err,
    };
    defer p2c.deinit();
    var product = blas.preflightF16StridedBatched(&self.ctx, .{ .dst = output_packed, .input = probabilities_f16, .weight = v_f16, .workspace = workspace }, matrices, seq_len, seq_len, head_dim) catch |err| switch (err) {
        error.CublasLtUnsupported => return false,
        else => return err,
    };
    defer product.deinit();
    errdefer self.ctx.synchronize() catch platform.inference_process_supervisor.restartWorker();
    if (!try self.kernels.launchDebertaPackHeadsF16(&self.ctx, q_f16, k_f16, v_f16, q_r_f16, k_r_f16, q.buffer, k.buffer, v.buffer, q_r.buffer, k_r.buffer, batch, seq_len, num_heads, head_dim)) return error.CudaKernelUnavailable;
    try content.submit(&self.ctx);
    try c2p.submit(&self.ctx);
    try p2c.submit(&self.ctx);
    if (!try self.kernels.launchDebertaScoresSoftmaxF32(&self.ctx, content_scores, c2p_scores, p2c_scores, mask, batch, seq_len, num_heads, head_dim)) return error.CudaKernelUnavailable;
    try self.kernels.launchF32ToF16(&self.ctx, probabilities_f16, content_scores, score_count);
    try product.submit(&self.ctx);
    if (!try self.kernels.launchDebertaUnpackHeadsF32(&self.ctx, dst, output_packed, batch, seq_len, num_heads, head_dim)) return error.CudaKernelUnavailable;
    self.stats.deberta_materialized_f16_attention_calls += 1;
    return true;
}

// Retain the compiled-capability policy for general encoders. Original FP32
// specialty checkpoints also use the fused F32 kernel on qualified GB10/SM121,
// including portable PTX builds without tensor-core artifacts.
fn debertaFusedF32Default(qualified_span_fp32: bool, major: i32, minor: i32) bool {
    return cudaTensorCoreArtifactSupported(major, minor) or
        (qualified_span_fp32 and major == 12 and minor == 1);
}

fn cudaDebertaFusedAttentionEnabled(self: *const CudaCompute) bool {
    return platform.env.getenvBoolDefault(
        "ANTFLY_CUDA_DEBERTA_FUSED_ATTENTION",
        debertaFusedF32Default(self.qualified_span_fp32, self.ctx.info.compute_major, self.ctx.info.compute_minor),
    );
}

const CudaDebertaAttentionMode = enum {
    auto,
    fused_f32,
    streaming_f16,
    materialized_f16,
    generated_tc,
};

fn parseCudaDebertaAttentionMode(value: []const u8) ?CudaDebertaAttentionMode {
    if (std.ascii.eqlIgnoreCase(value, "auto")) return .auto;
    if (std.ascii.eqlIgnoreCase(value, "f32") or std.ascii.eqlIgnoreCase(value, "fused") or std.ascii.eqlIgnoreCase(value, "fused-f32")) return .fused_f32;
    if (std.ascii.eqlIgnoreCase(value, "streaming") or std.ascii.eqlIgnoreCase(value, "streaming-f16")) return .streaming_f16;
    if (std.ascii.eqlIgnoreCase(value, "materialized") or std.ascii.eqlIgnoreCase(value, "materialized-f16") or std.ascii.eqlIgnoreCase(value, "tensor-core")) return .materialized_f16;
    if (std.ascii.eqlIgnoreCase(value, "generated") or std.ascii.eqlIgnoreCase(value, "generated-tc") or std.ascii.eqlIgnoreCase(value, "tc")) return .generated_tc;
    return null;
}

const CudaDebertaInvalidModeWarning = struct {
    var emitted = std.atomic.Value(bool).init(false);
};

fn debertaAttentionExecutionMode(qualified_span_fp32: bool, qualified_decide_fp32: bool, requested: CudaDebertaAttentionMode) CudaDebertaAttentionMode {
    return if (qualified_span_fp32 or qualified_decide_fp32) .fused_f32 else requested;
}

test "qualified FP32 attention policy cannot be overridden by reduced precision diagnostics" {
    inline for (std.meta.tags(CudaDebertaAttentionMode)) |mode| {
        try std.testing.expectEqual(CudaDebertaAttentionMode.fused_f32, debertaAttentionExecutionMode(true, false, mode));
        try std.testing.expectEqual(CudaDebertaAttentionMode.fused_f32, debertaAttentionExecutionMode(false, true, mode));
        try std.testing.expectEqual(mode, debertaAttentionExecutionMode(false, false, mode));
    }
    // The generated-auto path additionally requires .auto; the qualified
    // effective mode is never .auto even if its environment flag is enabled.
    try std.testing.expect(debertaAttentionExecutionMode(true, false, .auto) != .auto);
    try std.testing.expect(debertaAttentionExecutionMode(false, true, .auto) != .auto);
    try std.testing.expect(debertaFusedF32Default(true, 12, 1));
    // General encoders keep main's compiled-artifact policy on every target;
    // specialty's GB10 exception must not depend on a BF16 tensor-core image.
    for ([_][2]i32{ .{ 8, 0 }, .{ 8, 6 }, .{ 8, 9 }, .{ 12, 1 } }) |cc| {
        const supported = cudaTensorCoreArtifactSupported(cc[0], cc[1]);
        try std.testing.expectEqual(supported, debertaFusedF32Default(false, cc[0], cc[1]));
        try std.testing.expectEqual(supported or (cc[0] == 12 and cc[1] == 1), debertaFusedF32Default(true, cc[0], cc[1]));
    }
    try std.testing.expect(!debertaFusedF32Default(true, 7, 0));
}

fn cudaDebertaAttentionMode() CudaDebertaAttentionMode {
    if (platform.env.getenv("ANTFLY_INFERENCE_CUDA_DEBERTA_ATTENTION_MODE")) |value| {
        if (parseCudaDebertaAttentionMode(value)) |mode| return mode;
        if (!CudaDebertaInvalidModeWarning.emitted.swap(true, .monotonic)) {
            std.log.warn("ignoring invalid ANTFLY_INFERENCE_CUDA_DEBERTA_ATTENTION_MODE='{s}'; using auto", .{value});
        }
    }
    return .auto;
}

/// The generated tensor-core encoder route stays opt-in until its external
/// Fastino evidence is checked in. This avoids silently trading model quality
/// for a locally faster schedule while keeping the production auto policy
/// explicit and testable.
fn cudaDebertaGeneratedTcAutoEnabled() bool {
    return platform.env.getenvBoolDefault("ANTFLY_CUDA_DEBERTA_GENERATED_TC_AUTO", false);
}

const CudaDebertaGeneratedTcVariant = enum { auto, m32, m16 };

fn parseCudaDebertaGeneratedTcVariant(value: []const u8) ?CudaDebertaGeneratedTcVariant {
    if (std.ascii.eqlIgnoreCase(value, "auto")) return .auto;
    if (std.ascii.eqlIgnoreCase(value, "m16") or std.ascii.eqlIgnoreCase(value, "m16n32")) return .m16;
    if (std.ascii.eqlIgnoreCase(value, "m32") or std.ascii.eqlIgnoreCase(value, "m32n16")) return .m32;
    return null;
}

const CudaDebertaInvalidVariantWarning = struct {
    var emitted = std.atomic.Value(bool).init(false);
};

fn cudaDebertaGeneratedTcVariant() CudaDebertaGeneratedTcVariant {
    if (platform.env.getenv("ANTFLY_INFERENCE_CUDA_DEBERTA_GENERATED_TC_VARIANT")) |value| {
        if (parseCudaDebertaGeneratedTcVariant(value)) |variant| return variant;
        if (!CudaDebertaInvalidVariantWarning.emitted.swap(true, .monotonic)) {
            std.log.warn("ignoring invalid ANTFLY_INFERENCE_CUDA_DEBERTA_GENERATED_TC_VARIANT='{s}'; using auto", .{value});
        }
    }
    return .auto;
}

pub fn debertaDisentangledAttentionCompact(ctx: *anyopaque, q_ct: CT, k_ct: CT, v_ct: CT, q_r_ct: CT, k_r_ct: CT, relative_ids: []const i64, mask: []const i64, batch: usize, sequence: usize, heads: usize, head_dim: usize) anyerror!?CT {
    const self: *CudaCompute = @ptrCast(@alignCast(ctx));
    const attention = @import("../gliner/gliner25_fp32_attention.zig");
    if ((!self.qualified_span_fp32 and !self.qualified_decide_fp32 and !self.gliner.deberta_bf16) or
        !gliner25CompactAttentionAvailable(self) or
        (self.gliner.deberta_bf16 and !self.gliner25Bf16CapabilitiesAvailable()) or
        attention.plan(batch, sequence, heads, head_dim, 1) == null) return null;
    const hidden = heads * head_dim;
    const q = tensorFromCt(q_ct);
    const k = tensorFromCt(k_ct);
    const v = tensorFromCt(v_ct);
    const qr = tensorFromCt(q_r_ct);
    const kr = tensorFromCt(k_r_ct);
    const native_bf16 = self.gliner.deberta_bf16 and q.dtype == .bf16;
    for ([_]*const CudaTensor{ q, k, v, qr, kr }) |t| {
        if (native_bf16) {
            if (t.dtype != .bf16 or t.quant_type != null) return error.UnsupportedTensorType;
        } else try ensureF32(t);
    }
    const count = batch * sequence * hidden;
    for ([_]*const CudaTensor{ q, k, v }) |t| try ensureCount(t, count);
    if (qr.elem_count % hidden != 0) return error.InvalidShape;
    const relative = qr.elem_count / hidden;
    if (attention.plan(batch, sequence, heads, head_dim, relative) == null) return null;
    try ensureCount(kr, qr.elem_count);
    if (relative_ids.len != 2 * sequence - 1 or mask.len < batch * sequence) return error.InvalidShape;
    var ids: [1023]i32 = undefined;
    for (relative_ids, ids[0..relative_ids.len]) |id, *out| {
        if (id < 0 or id >= relative) return error.InvalidShape;
        out.* = @intCast(id);
    }
    const mask_device = try uploadCachedAttentionMaskI64(self, mask);
    // Reuse the metadata scratch already needed by expanded relative gathers.
    // Pinned staging owns the copied stack bytes until the stream consumes them;
    // the pageable fallback synchronizes before this stack frame can return.
    const bytes = std.mem.sliceAsBytes(ids[0..relative_ids.len]);
    const ids_device = try self.temp_ids_masks.acquire(&self.ctx, bytes.len);
    if (!try copyFromPinnedUploadArena(self, ids_device, bytes)) {
        try copyFromHostTracked(self, ids_device, bytes);
        try synchronizeAndDrainDeferredDeviceFrees(self);
    }
    const shape = try dupeShape(self.allocator, q.shape);
    errdefer self.allocator.free(shape);
    var device = try allocDeviceBuffer(self, count * 4);
    errdefer discardUnpublishedDeviceBuffer(self, &device);
    const buffers = [7]buffer_mod.DeviceBuffer{ q.buffer, k.buffer, v.buffer, qr.buffer, kr.buffer, ids_device, mask_device };
    const launched = if (native_bf16) try tryGliner25Bf16Attention(self, device, buffers, batch, sequence, heads, relative, false, true) else try tryGliner25GemmAttention(self, device, buffers, batch, sequence, heads, relative, false);
    if (!launched) {
        if (native_bf16) return error.CudaKernelUnavailable;
        releaseDeviceBuffer(self, &device);
        self.allocator.free(shape);
        return null;
    }
    self.stats.gliner25_compact_fp32_attention_calls += 1;
    self.stats.launch_attention += 1;
    return createTensor(self, device, shape, count);
}

pub fn debertaDisentangledAttention(ctx: *anyopaque, q_ct: CT, k_ct: CT, v_ct: CT, q_r_ct: CT, k_r_ct: CT, mask: []const i64, batch: usize, seq_len: usize, num_heads: usize, head_dim: usize) anyerror!CT {
    const self: *CudaCompute = @ptrCast(@alignCast(ctx));
    const q_tensor = tensorFromCt(q_ct);
    const k_tensor = tensorFromCt(k_ct);
    const v_tensor = tensorFromCt(v_ct);
    const q_r_tensor = tensorFromCt(q_r_ct);
    const k_r_tensor = tensorFromCt(k_r_ct);
    try ensureF32(q_tensor);
    try ensureF32(k_tensor);
    try ensureF32(v_tensor);
    try ensureF32(q_r_tensor);
    try ensureF32(k_r_tensor);
    if (seq_len == 0) return error.InvalidShape;
    const hidden = try checkedMul(num_heads, head_dim);
    const count = try checkedMul(try checkedMul(batch, seq_len), hidden);
    const rel_positions = try checkedSub(try checkedMul(2, seq_len), 1);
    const rel_count = try checkedMul(rel_positions, hidden);
    try ensureCount(q_tensor, count);
    try ensureCount(k_tensor, count);
    try ensureCount(v_tensor, count);
    try ensureCount(q_r_tensor, rel_count);
    try ensureCount(k_r_tensor, rel_count);
    if (mask.len < try checkedMul(batch, seq_len)) return error.InvalidShape;

    const mask_device = try uploadCachedAttentionMaskI64(self, mask);
    var output = try OwnedF32Output.alloc(self, q_tensor.shape, count);
    defer output.deinit();
    const device = output.buffer;
    errdefer self.ctx.synchronize() catch platform.inference_process_supervisor.restartWorker();
    // Both immutable FP32 profiles must bypass automatic half-precision
    // attention: the 128-token transition can change Decide classifications.
    const attention_mode = debertaAttentionExecutionMode(self.qualified_span_fp32, self.qualified_decide_fp32 or self.qualified_decide_q8 or self.gliner.deberta_bf16, cudaDebertaAttentionMode());
    if ((self.qualified_span_fp32 or self.qualified_decide_fp32 or self.gliner.deberta_bf16) and head_dim == 64) {
        if (try tryGliner25GemmAttention(self, device, .{ q_tensor.buffer, k_tensor.buffer, v_tensor.buffer, q_r_tensor.buffer, k_r_tensor.buffer, .{}, mask_device }, batch, seq_len, num_heads, rel_positions, false)) {
            self.stats.launch_attention += 1;
            return output.intoTensor();
        }
    }
    if ((attention_mode == .generated_tc or (attention_mode == .auto and cudaDebertaGeneratedTcAutoEnabled())) and seq_len <= 256 and head_dim == 64) {
        const requested_variant = cudaDebertaGeneratedTcVariant();
        const launched_m32 = if (requested_variant != .m16)
            self.kernels.launchDebertaAttentionTcF16(
                32,
                &self.ctx,
                device,
                q_tensor.buffer,
                k_tensor.buffer,
                v_tensor.buffer,
                q_r_tensor.buffer,
                k_r_tensor.buffer,
                mask_device,
                batch,
                seq_len,
                num_heads,
                head_dim,
            ) catch |err| switch (err) {
                error.CudaKernelUnavailable => false,
                else => return err,
            }
        else
            false;
        // Keep the smaller schedule as a binary-compatibility fallback for
        // deployments whose CUDA artifact predates the preferred M32 kernel.
        var launched_m16 = false;
        if (!launched_m32 and requested_variant != .m32) {
            launched_m16 = self.kernels.launchDebertaAttentionTcF16(
                16,
                &self.ctx,
                device,
                q_tensor.buffer,
                k_tensor.buffer,
                v_tensor.buffer,
                q_r_tensor.buffer,
                k_r_tensor.buffer,
                mask_device,
                batch,
                seq_len,
                num_heads,
                head_dim,
            ) catch |err| switch (err) {
                error.CudaKernelUnavailable => false,
                else => return err,
            };
        }
        if (launched_m32 or launched_m16) {
            self.stats.deberta_generated_tc_attention_calls += 1;
            if (launched_m32) {
                self.stats.deberta_generated_tc_m32_attention_calls += 1;
            } else {
                self.stats.deberta_generated_tc_m16_attention_calls += 1;
            }
            self.stats.launch_attention += 1;
            return output.intoTensor();
        }
        self.stats.deberta_generated_tc_attention_fallbacks += 1;
    }
    // Select the bounded tensor-core schedule wherever its artifact exists.
    // Workspace admission falls through to bounded fused attention before
    // allocating; benchmark coverage does not act as a hardware allowlist.
    const auto_materialized_f16 = attention_mode == .auto and
        debertaMaterializedAutoTarget(self.ctx.info.compute_major, self.ctx.info.compute_minor) and
        batch >= 4 and seq_len >= 128 and seq_len <= 256 and head_dim == 64;
    if (attention_mode == .materialized_f16 or auto_materialized_f16) {
        if (try tryDebertaMaterializedAttentionF16(self, device, q_tensor, k_tensor, v_tensor, q_r_tensor, k_r_tensor, mask_device, batch, seq_len, num_heads, head_dim)) {
            self.stats.launch_attention += 1;
            return output.intoTensor();
        }
        self.stats.deberta_materialized_f16_attention_fallbacks += 1;
    }
    if (attention_mode == .streaming_f16 and seq_len <= 256 and head_dim == 64) {
        if (self.ctx.info.compute_major >= 8 and self.kernels.deberta_attention_stream_f16 != null) {
            const operands = [_]*const CudaTensor{ q_tensor, k_tensor, v_tensor, q_r_tensor, k_r_tensor };
            for (operands, [_]usize{ count, count, count, rel_count, rel_count }) |source, elements| {
                try ensureF32(source);
                try ensureCount(source, elements);
                if (source.buffer.len < try checkedMul(elements, @sizeOf(f32))) return error.InvalidShape;
            }
            var total: usize = 0;
            var spans: [operands.len]buffer_mod.ByteSpan = undefined;
            for (operands, &spans) |source, *span|
                span.* = try buffer_mod.ByteSpan.append(&total, try checkedMul(source.elem_count, @sizeOf(u16)), 256);
            if (try AttentionWorkspace.optional(self, total)) |lease| {
                var command = lease;
                defer command.deinit(self);
                var buffers: [operands.len]buffer_mod.DeviceBuffer = undefined;
                for (&buffers, spans) |*buffer, span| buffer.* = try command.buffer.borrowRange(span.offset, span.bytes);
                for (buffers, operands) |staged, source| {
                    try self.kernels.launchF32ToF16(&self.ctx, staged, source.buffer, source.elem_count);
                    self.stats.deberta_stream_f16_staging_calls += 1;
                }
                const launched = try self.kernels.launchDebertaAttentionStreamF16(
                    &self.ctx,
                    device,
                    buffers[0],
                    buffers[1],
                    buffers[2],
                    buffers[3],
                    buffers[4],
                    mask_device,
                    batch,
                    seq_len,
                    num_heads,
                    head_dim,
                );
                if (!launched) return error.CudaKernelUnavailable;
                {
                    self.stats.deberta_stream_f16_attention_calls += 1;
                    self.stats.launch_attention += 1;
                    return output.intoTensor();
                }
            }
        }
        self.stats.deberta_stream_f16_attention_fallbacks += 1;
    }
    // The L4-qualified original Decide route keeps attention entirely FP32.
    // Missing symbols in older CUDA images retain the existing fused fallback.
    if ((self.qualified_decide_fp32 or self.qualified_decide_q8) and self.ctx.info.compute_major == 8 and self.ctx.info.compute_minor == 9 and
        (attention_mode == .auto or attention_mode == .fused_f32) and head_dim == 64 and seq_len <= 512)
    {
        const launched = self.kernels.launchDebertaAttentionStreamF32(
            &self.ctx,
            device,
            q_tensor.buffer,
            k_tensor.buffer,
            v_tensor.buffer,
            q_r_tensor.buffer,
            k_r_tensor.buffer,
            mask_device,
            batch,
            seq_len,
            num_heads,
            head_dim,
        ) catch |err| switch (err) {
            error.CudaKernelUnavailable => false,
            else => return err,
        };
        if (launched) {
            self.stats.deberta_stream_f32_attention_calls += 1;
            self.stats.launch_attention += 1;
            return output.intoTensor();
        }
    }
    if (cudaDebertaFusedAttentionEnabled(self) and seq_len <= 512) {
        const launched = self.kernels.launchDebertaAttentionFusedF32(
            &self.ctx,
            device,
            q_tensor.buffer,
            k_tensor.buffer,
            v_tensor.buffer,
            q_r_tensor.buffer,
            k_r_tensor.buffer,
            mask_device,
            batch,
            seq_len,
            num_heads,
            head_dim,
        ) catch |err| switch (err) {
            error.CudaKernelUnavailable => false,
            else => return err,
        };
        if (launched) {
            self.stats.deberta_fused_attention_calls += 1;
            self.stats.launch_attention += 1;
            return output.intoTensor();
        }
        // Count only attempted-but-failed fused launches: disabled or
        // ineligible shapes reaching the base kernel are not fallbacks.
        self.stats.deberta_fused_attention_fallbacks += 1;
    }
    try self.kernels.launchDebertaAttentionF32(&self.ctx, device, q_tensor.buffer, k_tensor.buffer, v_tensor.buffer, q_r_tensor.buffer, k_r_tensor.buffer, mask_device, batch, seq_len, num_heads, head_dim);
    self.stats.launch_attention += 1;
    return output.intoTensor();
}

pub fn debertaDisentangledAttentionBackward(
    ctx: *anyopaque,
    q_ct: CT,
    k_ct: CT,
    v_ct: CT,
    q_r_ct: CT,
    k_r_ct: CT,
    mask: []const i64,
    d_out_ct: CT,
    batch: usize,
    seq_len: usize,
    num_heads: usize,
    head_dim: usize,
) anyerror!CT {
    const self: *CudaCompute = @ptrCast(@alignCast(ctx));
    const q_tensor = tensorFromCt(q_ct);
    const k_tensor = tensorFromCt(k_ct);
    const v_tensor = tensorFromCt(v_ct);
    const q_r_tensor = tensorFromCt(q_r_ct);
    const k_r_tensor = tensorFromCt(k_r_ct);
    const d_out_tensor = tensorFromCt(d_out_ct);
    try ensureF32(q_tensor);
    try ensureF32(k_tensor);
    try ensureF32(v_tensor);
    try ensureF32(q_r_tensor);
    try ensureF32(k_r_tensor);
    try ensureF32(d_out_tensor);
    if (seq_len == 0 or num_heads == 0 or head_dim == 0) return error.InvalidShape;
    const hidden = try checkedMul(num_heads, head_dim);
    const token_rows = try checkedMul(batch, seq_len);
    const token_count = try checkedMul(token_rows, hidden);
    const rel_rows = try checkedSub(try checkedMul(2, seq_len), 1);
    const rel_count = try checkedMul(rel_rows, hidden);
    try ensureCount(q_tensor, token_count);
    try ensureCount(k_tensor, token_count);
    try ensureCount(v_tensor, token_count);
    try ensureCount(d_out_tensor, token_count);
    try ensureCount(q_r_tensor, rel_count);
    try ensureCount(k_r_tensor, rel_count);
    if (mask.len < try checkedMul(batch, seq_len)) return error.InvalidShape;

    const packed_rows = try checkedAdd(try checkedMul(3, token_rows), try checkedMul(2, rel_rows));
    const packed_count = try checkedMul(packed_rows, hidden);
    const pair_count = try checkedMul(try checkedMul(try checkedMul(batch, num_heads), seq_len), seq_len);
    const mask_device = try uploadTempI64(self, mask);
    const shape = try allocShape2(self.allocator, packed_rows, hidden);
    errdefer self.allocator.free(shape);
    var probabilities = try allocDeviceBuffer(self, pair_count * @sizeOf(f32));
    defer releaseDeviceBuffer(self, &probabilities);
    var d_scores = try allocDeviceBuffer(self, pair_count * @sizeOf(f32));
    defer releaseDeviceBuffer(self, &d_scores);
    var device = try allocDeviceBuffer(self, packed_count * @sizeOf(f32));
    errdefer discardUnpublishedDeviceBuffer(self, &device);
    try self.kernels.launchDebertaAttentionBackwardScoresF32(
        &self.ctx,
        probabilities,
        d_scores,
        q_tensor.buffer,
        k_tensor.buffer,
        v_tensor.buffer,
        q_r_tensor.buffer,
        k_r_tensor.buffer,
        mask_device,
        d_out_tensor.buffer,
        batch,
        seq_len,
        num_heads,
        head_dim,
    );
    try self.kernels.launchDebertaAttentionBackwardF32(
        &self.ctx,
        device,
        probabilities,
        d_scores,
        q_tensor.buffer,
        k_tensor.buffer,
        q_r_tensor.buffer,
        k_r_tensor.buffer,
        mask_device,
        d_out_tensor.buffer,
        batch,
        seq_len,
        num_heads,
        head_dim,
    );
    return createTensor(self, device, shape, packed_count);
}

pub fn debertaDisentangledAttentionPacked(
    ctx: *anyopaque,
    qkv_ct: CT,
    qr_kr_ct: CT,
    attn_bias_ct: CT,
    batch: usize,
    seq_len: usize,
    num_heads: usize,
    head_dim: usize,
) anyerror!CT {
    const self: *CudaCompute = @ptrCast(@alignCast(ctx));
    const qkv = tensorFromCt(qkv_ct);
    const qr_kr = tensorFromCt(qr_kr_ct);
    const attn_bias = tensorFromCt(attn_bias_ct);
    try ensureF32(qkv);
    try ensureF32(qr_kr);
    try ensureF32(attn_bias);
    if (seq_len == 0 or num_heads == 0 or head_dim == 0) return error.InvalidShape;

    const hidden = try checkedMul(num_heads, head_dim);
    const token_rows = try checkedMul(batch, seq_len);
    const token_count = try checkedMul(token_rows, hidden);
    const rel_rows = try checkedSub(try checkedMul(2, seq_len), 1);
    const rel_count = try checkedMul(rel_rows, hidden);
    const pair_count = try checkedMul(try checkedMul(try checkedMul(batch, num_heads), seq_len), seq_len);
    try ensureCount(qkv, try checkedMul(3, token_count));
    try ensureCount(qr_kr, try checkedMul(2, rel_count));
    if (attn_bias.elem_count < pair_count) return error.InvalidShape;

    const token_bytes = try checkedMul(token_count, @sizeOf(f32));
    const rel_bytes = try checkedMul(rel_count, @sizeOf(f32));
    const q = buffer_mod.DeviceBuffer{ .ptr = qkv.buffer.ptr, .len = token_bytes };
    const k = buffer_mod.DeviceBuffer{ .ptr = qkv.buffer.ptr + token_bytes, .len = token_bytes };
    const v = buffer_mod.DeviceBuffer{ .ptr = qkv.buffer.ptr + 2 * token_bytes, .len = token_bytes };
    const q_r = buffer_mod.DeviceBuffer{ .ptr = qr_kr.buffer.ptr, .len = rel_bytes };
    const k_r = buffer_mod.DeviceBuffer{ .ptr = qr_kr.buffer.ptr + rel_bytes, .len = rel_bytes };

    const shape = try allocShape2(self.allocator, token_rows, hidden);
    errdefer self.allocator.free(shape);
    var device = try allocDeviceBuffer(self, token_bytes);
    errdefer discardUnpublishedDeviceBuffer(self, &device);
    try self.kernels.launchDebertaAttentionBiasF32(
        &self.ctx,
        device,
        q,
        k,
        v,
        q_r,
        k_r,
        attn_bias.buffer,
        batch,
        seq_len,
        num_heads,
        head_dim,
    );
    self.stats.launch_attention += 1;
    self.stats.packed_attention_forward_calls += 1;
    return createTensor(self, device, shape, token_count);
}

pub fn debertaDisentangledAttentionBackwardPacked(
    ctx: *anyopaque,
    qkv_ct: CT,
    qr_kr_ct: CT,
    attn_bias_ct: CT,
    d_out_ct: CT,
    batch: usize,
    seq_len: usize,
    num_heads: usize,
    head_dim: usize,
) anyerror!CT {
    const self: *CudaCompute = @ptrCast(@alignCast(ctx));
    const qkv = tensorFromCt(qkv_ct);
    const qr_kr = tensorFromCt(qr_kr_ct);
    const attn_bias = tensorFromCt(attn_bias_ct);
    const d_out = tensorFromCt(d_out_ct);
    try ensureF32(qkv);
    try ensureF32(qr_kr);
    try ensureF32(attn_bias);
    try ensureF32(d_out);
    if (seq_len == 0 or num_heads == 0 or head_dim == 0) return error.InvalidShape;

    const hidden = try checkedMul(num_heads, head_dim);
    const token_rows = try checkedMul(batch, seq_len);
    const token_count = try checkedMul(token_rows, hidden);
    const rel_rows = try checkedSub(try checkedMul(2, seq_len), 1);
    const rel_count = try checkedMul(rel_rows, hidden);
    const pair_count = try checkedMul(try checkedMul(try checkedMul(batch, num_heads), seq_len), seq_len);
    const packed_rows = try checkedAdd(try checkedMul(3, token_rows), try checkedMul(2, rel_rows));
    const packed_count = try checkedMul(packed_rows, hidden);
    try ensureCount(qkv, try checkedMul(3, token_count));
    try ensureCount(qr_kr, try checkedMul(2, rel_count));
    try ensureCount(d_out, token_count);
    if (attn_bias.elem_count < pair_count) return error.InvalidShape;

    const token_bytes = try checkedMul(token_count, @sizeOf(f32));
    const rel_bytes = try checkedMul(rel_count, @sizeOf(f32));
    const q = buffer_mod.DeviceBuffer{ .ptr = qkv.buffer.ptr, .len = token_bytes };
    const k = buffer_mod.DeviceBuffer{ .ptr = qkv.buffer.ptr + token_bytes, .len = token_bytes };
    const v = buffer_mod.DeviceBuffer{ .ptr = qkv.buffer.ptr + 2 * token_bytes, .len = token_bytes };
    const q_r = buffer_mod.DeviceBuffer{ .ptr = qr_kr.buffer.ptr, .len = rel_bytes };
    const k_r = buffer_mod.DeviceBuffer{ .ptr = qr_kr.buffer.ptr + rel_bytes, .len = rel_bytes };

    const shape = try allocShape2(self.allocator, packed_rows, hidden);
    errdefer self.allocator.free(shape);
    var probabilities = try allocDeviceBuffer(self, try checkedMul(pair_count, @sizeOf(f32)));
    defer releaseDeviceBuffer(self, &probabilities);
    var d_scores = try allocDeviceBuffer(self, try checkedMul(pair_count, @sizeOf(f32)));
    defer releaseDeviceBuffer(self, &d_scores);
    var device = try allocDeviceBuffer(self, try checkedMul(packed_count, @sizeOf(f32)));
    errdefer discardUnpublishedDeviceBuffer(self, &device);
    try self.kernels.launchDebertaAttentionBackwardScoresBiasF32(
        &self.ctx,
        probabilities,
        d_scores,
        q,
        k,
        v,
        q_r,
        k_r,
        attn_bias.buffer,
        d_out.buffer,
        batch,
        seq_len,
        num_heads,
        head_dim,
    );
    try self.kernels.launchDebertaAttentionBackwardBiasF32(
        &self.ctx,
        device,
        probabilities,
        d_scores,
        q,
        k,
        q_r,
        k_r,
        attn_bias.buffer,
        d_out.buffer,
        batch,
        seq_len,
        num_heads,
        head_dim,
    );
    self.stats.packed_attention_backward_calls += 1;
    return createTensor(self, device, shape, packed_count);
}

test "deberta materialized workspace is aligned bounded and scales linearly with batch" {
    const b8 = try debertaMaterializedWorkspaceLayoutForShape(8, 256, 12, 64);
    const b32 = try debertaMaterializedWorkspaceLayoutForShape(32, 256, 12, 64);
    inline for (.{
        b8.q_f16,
        b8.k_f16,
        b8.v_f16,
        b8.q_r_f16,
        b8.k_r_f16,
        b8.content_scores,
        b8.c2p_scores,
        b8.p2c_scores,
        b8.probabilities_f16,
        b8.output_packed,
        b8.total_bytes,
    }) |offset| try std.testing.expectEqual(@as(usize, 0), offset % device_workspace_alignment);
    try std.testing.expect(b8.total_bytes < default_deberta_materialized_workspace_limit_bytes);
    try std.testing.expect(b32.total_bytes > default_deberta_materialized_workspace_limit_bytes);
    try std.testing.expect(b32.total_bytes >= b8.total_bytes * 4);
}

test "deberta materialized auto selection follows compiled tensor core support" {
    try std.testing.expectEqual(cuda_artifact.hasBf16WmmaCodeFor(8, 9), debertaMaterializedAutoTarget(8, 9));
    try std.testing.expectEqual(cuda_artifact.hasBf16WmmaCodeFor(8, 0), debertaMaterializedAutoTarget(8, 0));
    try std.testing.expectEqual(cuda_artifact.hasBf16WmmaCodeFor(9, 0), debertaMaterializedAutoTarget(9, 0));
}

test "deberta attention mode aliases select the advertised routes" {
    try std.testing.expectEqual(CudaDebertaAttentionMode.auto, parseCudaDebertaAttentionMode("auto").?);
    try std.testing.expectEqual(CudaDebertaAttentionMode.generated_tc, parseCudaDebertaAttentionMode("generated").?);
    try std.testing.expectEqual(CudaDebertaAttentionMode.generated_tc, parseCudaDebertaAttentionMode("generated-tc").?);
    try std.testing.expectEqual(CudaDebertaAttentionMode.streaming_f16, parseCudaDebertaAttentionMode("streaming-f16").?);
    try std.testing.expectEqual(@as(?CudaDebertaAttentionMode, null), parseCudaDebertaAttentionMode("typo"));
}

test "deberta generated attention variants parse strictly" {
    try std.testing.expectEqual(CudaDebertaGeneratedTcVariant.auto, parseCudaDebertaGeneratedTcVariant("auto").?);
    try std.testing.expectEqual(CudaDebertaGeneratedTcVariant.m32, parseCudaDebertaGeneratedTcVariant("m32n16").?);
    try std.testing.expectEqual(CudaDebertaGeneratedTcVariant.m16, parseCudaDebertaGeneratedTcVariant("m16").?);
    try std.testing.expectEqual(@as(?CudaDebertaGeneratedTcVariant, null), parseCudaDebertaGeneratedTcVariant("m64"));
}

test "CUDA materialized relative attention preflights all four GEMMs and never retries after committed work" {
    if (comptime !cuda_enabled) return error.SkipZigTest;
    const a = std.testing.allocator;
    var compute = try CudaCompute.testing.init(a);
    defer compute.deinit();
    if (compute.ctx.info.compute_major < 8 or compute.cublaslt == null) return error.SkipZigTest;
    const cb = compute.computeBackend();
    const batch = 2;
    const seq = 8;
    const heads = 2;
    const dim = 64;
    const hidden = heads * dim;
    const count = batch * seq * hidden;
    const zeros: [count]f32 = @splat(0);
    const relatives: [(2 * seq - 1) * hidden]f32 = @splat(0);
    var values: [count]f32 = undefined;
    for (&values, 0..) |*value, index| value.* = @as(f32, @floatFromInt((index * 7 + index / hidden) % 31)) * 0.0625;
    const q = try cb.fromFloat32Shape(&zeros, &.{ batch, seq, hidden });
    defer cb.free(q);
    const v = try cb.fromFloat32Shape(&values, &.{ batch, seq, hidden });
    defer cb.free(v);
    const relative = try cb.fromFloat32Shape(&relatives, &.{ 2 * seq - 1, hidden });
    defer cb.free(relative);
    const destination = try cb.fromFloat32Shape(&zeros, &.{ batch, seq, hidden });
    defer cb.free(destination);
    const mask_values: [batch * seq]i64 = @splat(1);
    const mask = try uploadCachedAttentionMaskI64(&compute, &mask_values);
    const Invoker = struct {
        fn run(owner: *CudaCompute, dst: CT, queries: CT, value: CT, rel: CT, m: buffer_mod.DeviceBuffer) !bool {
            return tryDebertaMaterializedAttentionF16(owner, tensorFromCt(dst).buffer, tensorFromCt(queries), tensorFromCt(queries), tensorFromCt(value), tensorFromCt(rel), tensorFromCt(rel), m, batch, seq, heads, dim);
        }
    };
    const Heuristic = @TypeOf(compute.cublaslt.?.fns.cublasLtMatmulAlgoGetHeuristic);
    const H = @typeInfo(@typeInfo(Heuristic).pointer.child).@"fn".param_types;
    const Metadata = struct {
        var actual: Heuristic = undefined;
        var calls: usize = 0;
        var fail_at: usize = 0;
        var status: c_int = 15;
        fn heuristic(p0: H[0].?, p1: H[1].?, p2: H[2].?, p3: H[3].?, p4: H[4].?, p5: H[5].?, p6: H[6].?, p7: H[7].?, p8: H[8].?, p9: H[9].?) callconv(.c) c_int {
            calls += 1;
            if (calls == fail_at) return status;
            return actual(p0, p1, p2, p3, p4, p5, p6, p7, p8, p9);
        }
    };
    const Launch = @TypeOf(compute.ctx.driver.fns.cuLaunchKernel);
    const L = @typeInfo(@typeInfo(Launch).pointer.child).@"fn".param_types;
    const Probe = struct {
        var actual: Launch = undefined;
        var calls: usize = 0;
        fn launch(p0: L[0].?, p1: L[1].?, p2: L[2].?, p3: L[3].?, p4: L[4].?, p5: L[5].?, p6: L[6].?, p7: L[7].?, p8: L[8].?, p9: L[9].?, p10: L[10].?) callconv(.c) driver_mod.CUresult {
            calls += 1;
            return actual(p0, p1, p2, p3, p4, p5, p6, p7, p8, p9, p10);
        }
    };
    Metadata.actual = compute.cublaslt.?.fns.cublasLtMatmulAlgoGetHeuristic;
    Probe.actual = compute.ctx.driver.fns.cuLaunchKernel;
    compute.ctx.driver.fns.cuLaunchKernel = Probe.launch;
    defer compute.ctx.driver.fns.cuLaunchKernel = Probe.actual;
    compute.cublaslt.?.fns.cublasLtMatmulAlgoGetHeuristic = Metadata.heuristic;
    for ([_]c_int{ 15, 13 }) |status| for (1..5) |member| {
        Metadata.status = status;
        Metadata.calls = 0;
        Metadata.fail_at = member;
        Probe.calls = 0;
        const completed = compute.stats.deberta_materialized_f16_attention_calls;
        const result = Invoker.run(&compute, destination, q, v, relative, mask);
        if (status == 15) try std.testing.expect(!try result) else try std.testing.expectError(error.CublasLtError, result);
        try std.testing.expectEqual(member, Metadata.calls);
        try std.testing.expectEqual(@as(usize, 0), Probe.calls);
        try std.testing.expectEqual(completed, compute.stats.deberta_materialized_f16_attention_calls);
        try std.testing.expectEqual(@as(usize, 0), compute.cublaslt.?.tensor_core_plans.count());
    };
    compute.cublaslt.?.fns.cublasLtMatmulAlgoGetHeuristic = Metadata.actual;
    const Matmul = @TypeOf(compute.cublaslt.?.fns.cublasLtMatmul);
    const M = @typeInfo(@typeInfo(Matmul).pointer.child).@"fn".param_types;
    const Submit = struct {
        var actual: Matmul = undefined;
        var calls: usize = 0;
        var fail_at: usize = 0;
        fn matmul(p0: M[0].?, p1: M[1].?, p2: M[2].?, p3: M[3].?, p4: M[4].?, p5: M[5].?, p6: M[6].?, p7: M[7].?, p8: M[8].?, p9: M[9].?, p10: M[10].?, p11: M[11].?, p12: M[12].?, p13: M[13].?, p14: M[14].?, p15: M[15].?) callconv(.c) c_int {
            calls += 1;
            const status = actual(p0, p1, p2, p3, p4, p5, p6, p7, p8, p9, p10, p11, p12, p13, p14, p15);
            return if (status != 0) status else if (calls == fail_at) 13 else 0;
        }
    };
    Submit.actual = compute.cublaslt.?.fns.cublasLtMatmul;
    compute.cublaslt.?.fns.cublasLtMatmul = Submit.matmul;
    defer compute.cublaslt.?.fns.cublasLtMatmul = Submit.actual;
    for (1..5) |member| {
        Submit.calls = 0;
        Submit.fail_at = member;
        Probe.calls = 0;
        const waits = compute.ctx.stats.stream_syncs;
        const completed = compute.stats.deberta_materialized_f16_attention_calls;
        try std.testing.expectError(error.CublasLtError, Invoker.run(&compute, destination, q, v, relative, mask));
        try std.testing.expectEqual(member, Submit.calls);
        try std.testing.expectEqual(@as(usize, if (member == 4) 3 else 1), Probe.calls);
        try std.testing.expect(compute.ctx.stats.stream_syncs > waits);
        try std.testing.expectEqual(completed, compute.stats.deberta_materialized_f16_attention_calls);
    }
    Submit.fail_at = 0;
    try std.testing.expect(try Invoker.run(&compute, destination, q, v, relative, mask));
    const actual = try cb.toFloat32(destination, a);
    defer a.free(actual);
    for (0..batch) |b| for (0..seq) |qi| for (0..hidden) |feature| {
        var expected: f32 = 0;
        for (0..seq) |ki| expected += values[(b * seq + ki) * hidden + feature] / seq;
        try std.testing.expectApproxEqAbs(expected, actual[(b * seq + qi) * hidden + feature], 0.00001);
    };
}
