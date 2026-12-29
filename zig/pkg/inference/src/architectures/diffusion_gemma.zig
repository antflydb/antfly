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
const ops = @import("../ops/ops.zig");
const CT = ops.CT;
pub const arithmetic = @import("diffusion_gemma_arithmetic.zig");
const mps_reference = @import("diffusion_gemma_mps_reference.zig");
const Control = @import("../execution_control.zig").InferenceExecutionControl;
const stores = @import("../models/tensor_store.zig");
const weight_source = @import("../models/weight_source.zig");

/// CLOCK_MONOTONIC markers for the quiet-host loader and refinement qualification.
pub fn tracePhase(event: []const u8, name: []const u8) void {
    const platform = @import("antfly_platform");
    if (platform.env.getenvBool("ANTFLY_DIFFUSIONGEMMA_TRACE_PHASES"))
        std.log.info("diffusion_phase ns={d} event={s} name={s}", .{ platform.time.monotonicNs(), event, name });
}

pub const SelfConditioning = struct {
    pre_norm: CT,
    gate: CT,
    up: CT,
    down: CT,
    width: usize,
    intermediate: usize,
    epsilon: f32,

    /// Materialize the four shared request-independent operands once at model
    /// load. The GGUF store resolves packed Q4 matrices and dense BF16/F32
    /// tensors through the same normalized output-by-input shape convention.
    pub fn loadGguf(cb: *const ops.ComputeBackend, allocator: std.mem.Allocator, store: stores.TensorStore, width: u32, intermediate: u32, epsilon: f32) !SelfConditioning {
        const file = store.ggufFile() orelse return error.InvalidCheckpoint;
        const meta = @import("../gguf/metadata.zig").View.init(file);
        if (!std.mem.eql(u8, meta.getString("general.architecture") orelse "", "diffusion-gemma") or
            width == 0 or intermediate == 0 or !std.math.isFinite(epsilon) or epsilon <= 0) return error.InvalidCheckpoint;
        const norm = try loadDeviceWeight(cb, allocator, store, "self_cond_pre_norm.weight", &.{width});
        errdefer cb.free(norm);
        const gate = try loadDeviceWeight(cb, allocator, store, "self_cond_gate.weight", &.{ intermediate, width });
        errdefer cb.free(gate);
        const up = try loadDeviceWeight(cb, allocator, store, "self_cond_up.weight", &.{ intermediate, width });
        errdefer cb.free(up);
        const down = try loadDeviceWeight(cb, allocator, store, "self_cond_down.weight", &.{ width, intermediate });
        return .{ .pre_norm = norm, .gate = gate, .up = up, .down = down, .width = width, .intermediate = intermediate, .epsilon = epsilon };
    }

    pub fn deinit(self: SelfConditioning, cb: *const ops.ComputeBackend) void {
        cb.free(self.down);
        cb.free(self.up);
        cb.free(self.gate);
        cb.free(self.pre_norm);
    }

    // The four weights and both inputs are borrowed from the model/request.
    // The first refinement has no prior signal. With bias-free projections
    // this removes the entire MLP, but still requires the unscaled post-norm.
    pub fn forward(self: SelfConditioning, cb: *const ops.ComputeBackend, embeddings: CT, soft_embeddings: ?CT, rows: usize) !CT {
        if (rows == 0 or self.width == 0 or self.intermediate == 0) return error.InvalidShape;
        const signal = soft_embeddings orelse return self.postNorm(cb, embeddings);
        const normalized = try publishNormBf16(cb, try arithmetic.rmsNorm(cb, signal, self.pre_norm, self.width, self.epsilon));
        defer cb.free(normalized);
        const projected = try gatedGeluProjection(cb, normalized, self.gate, self.up, self.down, rows, self.width, self.intermediate);
        defer cb.free(projected);
        const combined = try publishBf16(cb, try cb.add(embeddings, projected));
        defer cb.free(combined);
        return self.postNorm(cb, combined);
    }

    fn postNorm(self: SelfConditioning, cb: *const ops.ComputeBackend, input: CT) !CT {
        return (try arithmetic.rmsNormBare(cb, input, self.width, self.epsilon)) orelse error.UnsupportedBackendOp;
    }
};

fn roundBf16(cb: *const ops.ComputeBackend, input: CT) !CT {
    return (try cb.tryRoundBf16F32(input)) orelse error.UnsupportedBackendOp;
}

fn publishBf16(cb: *const ops.ComputeBackend, owned: CT) !CT {
    defer cb.free(owned);
    return roundBf16(cb, owned);
}

/// The CUDA source RMS kernel publishes widened BF16 values in its output.
fn publishNormBf16(cb: *const ops.ComputeBackend, owned: CT) !CT {
    if (arithmetic.cudaActive(cb) and @import("antfly_platform").env.getenvBool("ANTFLY_DIFFUSIONGEMMA_CUDA_REUSE_ROUNDED_NORM")) return owned;
    return publishBf16(cb, owned);
}

fn linearPublishedBf16(cb: *const ops.ComputeBackend, input: CT, weight: CT, rows: usize, width: usize, columns: usize) !CT {
    const output = try arithmetic.linear(cb, input, weight, rows, width, columns);
    // Both source providers return widened BF16 matrix results.
    if (arithmetic.linearUsesBf16(cb)) return output;
    return publishBf16(cb, output);
}

fn gatedGeluProjection(cb: *const ops.ComputeBackend, normalized: CT, gate: CT, up: CT, down: CT, rows: usize, width: usize, intermediate: usize) !CT {
    const pair = try arithmetic.linearPair(cb, normalized, gate, up, rows, width, intermediate);
    defer cb.free(pair.first);
    defer cb.free(pair.second);
    if (arithmetic.linearUsesBf16(cb)) return gatedGeluDown(cb, pair.first, pair.second, down, rows, width, intermediate);
    const gate_bf16 = try roundBf16(cb, pair.first);
    defer cb.free(gate_bf16);
    const up_bf16 = try roundBf16(cb, pair.second);
    defer cb.free(up_bf16);
    return gatedGeluDown(cb, gate_bf16, up_bf16, down, rows, width, intermediate);
}

fn gatedGeluDown(cb: *const ops.ComputeBackend, gate: CT, up: CT, down: CT, rows: usize, width: usize, intermediate: usize) !CT {
    const product = try gatedGeluProduct(cb, gate, up);
    defer cb.free(product);
    return linearPublishedBf16(cb, product, down, rows, intermediate, width);
}

fn gatedGeluProduct(cb: *const ops.ComputeBackend, gate: CT, up: CT) !CT {
    const activated = try publishBf16(cb, try cb.geluNew(gate));
    defer cb.free(activated);
    const product = try cb.multiply(activated, up);
    // Source projection packs its input to BF16 before the GEMM.
    return if (arithmetic.linearUsesBf16(cb)) product else publishBf16(cb, product);
}

pub fn cudaFullConditioning() bool {
    return arithmetic.cudaEnabled() and arithmetic.residentOption("ANTFLY_DIFFUSIONGEMMA_CUDA_FULL_CONDITIONING");
}

/// Source GEMMs consume the checkpoint's BF16 words directly. Keep the tied
/// embedding separate since it is also used by embedding lookup and conditioning.
pub fn cudaCompactProjection(name: []const u8) bool {
    if (std.mem.eql(u8, name, "token_embd.weight")) return cudaFullConditioning();
    if (!arithmetic.cudaEnabled() or !arithmetic.residentOption("ANTFLY_DIFFUSIONGEMMA_CUDA_COMPACT_PROJECTIONS")) return false;
    if (std.mem.startsWith(u8, name, "self_cond_"))
        return std.mem.eql(u8, name, "self_cond_gate.weight") or std.mem.eql(u8, name, "self_cond_up.weight") or std.mem.eql(u8, name, "self_cond_down.weight");
    if (!std.mem.startsWith(u8, name, "blk.")) return false;
    inline for (.{ ".attn_q.weight", ".attn_k.weight", ".attn_v.weight", ".attn_output.weight", ".ffn_gate.weight", ".ffn_up.weight", ".ffn_down.weight", ".ffn_gate_inp.weight" }) |suffix| {
        if (std.mem.endsWith(u8, name, suffix)) return true;
    }
    return false;
}

fn loadDeviceWeight(cb: *const ops.ComputeBackend, allocator: std.mem.Allocator, store: stores.TensorStore, name: []const u8, shape: []const i64) !CT {
    tracePhase("begin", name);
    defer tracePhase("end", name);
    const source = (try store.weightSource()) orelse return error.InvalidCheckpoint;
    var loaded = try source.getTensor(name);
    tracePhase("read", name);
    defer loaded.deinit();
    if (!std.mem.eql(i64, shape, loaded.tensor.shape)) return error.InvalidTensorShape;
    if (@import("build_options").enable_cuda and cb.isDirect(.cuda) and shape.len == 2 and
        loaded.tensor.dtype == .bf16 and cudaCompactProjection(name))
    {
        const compute: *@import("../ops/cuda/cuda_compute.zig").CudaCompute = @ptrCast(@alignCast(cb.ptr));
        // A split or converted tensor may not borrow the primary GGUF. Only
        // use its descriptor after checking the complete source range.
        const mapping = if (arithmetic.residentOption("ANTFLY_DIFFUSIONGEMMA_CUDA_FILE_PROJECTIONS")) store.primaryGgufMapping() else null;
        const mapped = if (mapping) |primary| @import("../util/c_file.zig").mappedSliceOffset(primary.bytes, loaded.tensor.data) != null else false;
        const bank = try compute.uploadBf16Bank(loaded.tensor.data, if (mapped) mapping.?.bytes else null, if (mapped) mapping.?.fd else null, .projection);
        defer cb.free(bank);
        return compute.bf16BankSlice(bank, 0, shape, .bf16);
    }
    if (@import("build_options").enable_metal and cb.isDirect(.metal) and loaded.tensor.dtype == .bf16 and std.mem.eql(u8, name, "token_embd.weight")) {
        const compute: *@import("../ops/metal_compute.zig").MetalCompute = @ptrCast(@alignCast(cb.ptr));
        return compute.uploadBf16AsSharedF32(&loaded.tensor);
    }
    return uploadWeightF32(cb, allocator, &loaded.tensor);
}

fn uploadWeightF32(cb: *const ops.ComputeBackend, allocator: std.mem.Allocator, tensor: *const @import("../backends/tensor.zig").Tensor) !CT {
    if (tensor.shape.len > 2) return error.InvalidTensorShape;
    var dims: [2]i32 = undefined;
    for (tensor.shape, 0..) |d, i| dims[i] = std.math.cast(i32, d) orelse return error.InvalidTensorShape;
    if (@import("build_options").enable_cuda and cb.isDirect(.cuda) and tensor.dtype == .bf16) {
        const compute: *@import("../ops/cuda/cuda_compute.zig").CudaCompute = @ptrCast(@alignCast(cb.ptr));
        return compute.upload16BitAsF32(tensor);
    }
    var dense = try weight_source.denseF32View(allocator, tensor);
    defer dense.deinit();
    return cb.ensureDeviceResidentOwned(try cb.fromFloat32Shape(dense.asFloat32(), dims[0..tensor.shape.len]));
}

pub const LayerKv = struct {
    key: CT,
    value: CT,

    pub fn deinit(self: LayerKv, cb: *const ops.ComputeBackend) void {
        cb.free(self.value);
        cb.free(self.key);
    }

    fn shape(self: LayerKv, cb: *const ops.ComputeBackend) ![3]i64 {
        const k = (try cb.tensorShapeFixed(3, self.key)) orelse return error.InvalidShape;
        const v = (try cb.tensorShapeFixed(3, self.value)) orelse return error.InvalidShape;
        if (!std.mem.eql(i64, &k, &v) or k[0] <= 0 or k[1] <= 0 or k[2] <= 0) return error.InvalidShape;
        return k;
    }

    fn joined(self: LayerKv, cb: *const ops.ComputeBackend, next: LayerKv) !LayerKv {
        const previous = try self.shape(cb);
        const current = try next.shape(cb);
        if (previous[0] != current[0] or previous[2] != current[2]) return error.InvalidShape;
        const key = try cb.primConcatPrim(self.key, next.key, 1, &previous, &current);
        errdefer cb.free(key);
        return .{ .key = key, .value = try cb.primConcatPrim(self.value, next.value, 1, &previous, &current) };
    }

    fn suffix(self: LayerKv, cb: *const ops.ComputeBackend, rows: i64) !LayerKv {
        const dims = try self.shape(cb);
        if (rows <= 0 or rows > dims[1]) return error.InvalidShape;
        const start = [3]i64{ 0, dims[1] - rows, 0 };
        const stride = [3]i64{ 1, 1, 1 };
        const key = try cb.primSlice(self.key, &start, &dims, &stride, &dims);
        errdefer cb.free(key);
        return .{ .key = key, .value = try cb.primSlice(self.value, &start, &dims, &stride, &dims) };
    }
};

const GptConfig = @import("../models/gpt.zig").Config;

/// Encoder and decoder share the dense FFN and its norms. The checkpoint
/// stores a distinct output scale for each side of the layer.
/// Borrow expert slices directly from the mapped GGUF. Each reference execution
/// materializes only the matrices for the expert that is currently active.
pub fn cudaResidentBf16ExpertSources() bool {
    return @import("build_options").enable_cuda and arithmetic.residentOption("ANTFLY_DIFFUSIONGEMMA_CUDA_RESIDENT_EXPERT_SOURCE");
}

pub fn cudaGroupedExpertTransfers() bool {
    return cudaResidentBf16ExpertSources() and arithmetic.residentOption("ANTFLY_DIFFUSIONGEMMA_CUDA_GROUP_EXPERT_TRANSFERS");
}

pub fn cudaDeviceExpertMix() bool {
    return cudaGroupedExpertTransfers() and cudaReferenceExpertMixEnabled() and arithmetic.residentOption("ANTFLY_DIFFUSIONGEMMA_CUDA_DEVICE_EXPERT_MIX");
}

pub fn cudaPackExpertRows() bool {
    return cudaGroupedExpertActivation() and arithmetic.residentOption("ANTFLY_DIFFUSIONGEMMA_CUDA_PACK_EXPERT_ROWS");
}

pub fn cudaGroupedExpertActivation() bool {
    return cudaGroupedExpertTransfers() and arithmetic.cudaEnabled() and arithmetic.residentOption("ANTFLY_DIFFUSIONGEMMA_CUDA_GROUP_EXPERT_ACTIVATION");
}

pub fn cudaMappedBf16ExpertSources() bool {
    return cudaResidentBf16ExpertSources() and @import("antfly_platform").env.getenvBool("ANTFLY_DIFFUSIONGEMMA_CUDA_MAPPED_EXPERT_SOURCE");
}

/// Both passes use the same descriptor geometry. The first counts weights
/// awaiting placement. The second opens eligible mappings before admission
/// checks driver free memory for the remaining uploads.
pub fn visitMappedExpertBanks(store: stores.TensorStore, placement: ?*@import("../ops/cuda/cuda_compute.zig").CudaCompute.Bf16BankPlacement, compute: *@import("../ops/cuda/cuda_compute.zig").CudaCompute) !usize {
    const primary = store.primaryGgufMapping() orelse return 0;
    const gguf = store.ggufFile() orelse return error.InvalidCheckpoint;
    var total: usize = 0;
    for (gguf.tensors) |tensor| {
        if (tensor.tensor_type != .known or tensor.tensor_type.known != .BF16 or tensor.dimensions.len != 3) continue;
        if (!std.mem.endsWith(u8, tensor.name, ".ffn_gate_up_exps.weight") and !std.mem.endsWith(u8, tensor.name, ".ffn_down_exps.weight")) continue;
        const length = @import("../gguf/tensor_types.zig").byteLen(tensor.tensor_type, tensor.dimensions) orelse return error.InvalidTensorShape;
        const end = try std.math.add(u64, tensor.data_offset, length);
        if (end > primary.bytes.len) return error.InvalidCheckpoint;
        const source = primary.bytes[@intCast(tensor.data_offset)..@intCast(end)];
        total = try std.math.add(usize, total, source.len);
        if (placement) |slots| try slots.add(compute, source, primary.bytes, primary.fd, tensor.data_offset);
    }
    return total;
}

const ExpertMatrix = struct {
    resident: ?CT = null,
    bytes: []const u8,
    mapping: ?[]const u8,
    fd: ?std.posix.fd_t,
    file_offset: u64,
    dtype: @import("../gguf/tensor_types.zig").TensorType,
    columns: u32,
    rows: u32,

    fn init(cb: *const ops.ComputeBackend, store: stores.TensorStore, name: []const u8, columns: u32, rows: u32, experts: u32) !ExpertMatrix {
        tracePhase("begin", name);
        defer tracePhase("end", name);
        const gguf = store.ggufFile() orelse return error.InvalidCheckpoint;
        const t = @import("../gguf/tensor_catalog.zig").Catalog.init(gguf).find(name) orelse return error.TensorNotFound;
        if (!std.mem.eql(u64, t.dimensions, &.{ columns, rows, experts })) return error.InvalidTensorShape;
        const length = @import("../gguf/tensor_types.zig").byteLen(t.tensor_type, t.dimensions) orelse return error.UnsupportedTensorType;
        const bytes = store.ggufArtifactBytes() orelse return error.InvalidCheckpoint;
        const end = try std.math.add(u64, t.data_offset, length);
        if (end > bytes.len) return error.InvalidCheckpoint;
        var matrix: ExpertMatrix = .{ .bytes = bytes[@intCast(t.data_offset)..@intCast(end)], .mapping = store.ggufMappedArtifactBytes(), .fd = store.streamedGgufDescriptor(), .file_offset = t.data_offset, .dtype = t.tensor_type, .columns = columns, .rows = rows };
        if (@import("build_options").enable_cuda and cb.isDirect(.cuda) and cudaResidentBf16ExpertSources() and
            t.tensor_type == .known and t.tensor_type.known == .BF16)
        {
            const compute: *@import("../ops/cuda/cuda_compute.zig").CudaCompute = @ptrCast(@alignCast(cb.ptr));
            if (@import("antfly_platform").env.getenvBool("ANTFLY_DIFFUSIONGEMMA_CUDA_MAPPED_EXPERT_SOURCE") and matrix.mapping != null and matrix.fd != null) {
                matrix.resident = try compute.tryMapBf16Bank(matrix.bytes, matrix.mapping.?, matrix.fd.?, matrix.file_offset);
                std.log.info("diffusion CUDA BF16 expert source {s} storage={s} bytes={d}", .{ name, if (matrix.resident != null) "mapped" else "upload", matrix.bytes.len });
            }
            if (matrix.resident == null) matrix.resident = try compute.uploadBf16Bank(matrix.bytes, matrix.mapping, matrix.fd, .expert);
        }
        return matrix;
    }

    fn linear(self: ExpertMatrix, cb: *const ops.ComputeBackend, allocator: std.mem.Allocator, input: CT, expert: usize, experts: usize, rows: usize) !CT {
        if (mps_reference.active() and self.dtype == .known and self.dtype.known == .BF16) {
            if (self.fd) |fd| {
                const offset = try std.math.add(u64, self.file_offset, expert * @divExact(self.bytes.len, experts));
                if (try mps_reference.linearFile(cb, input, fd, offset, rows, self.columns, self.rows)) |y| return y;
            }
        }
        const weights = try self.projection(cb, allocator, expert, experts, 0, 1);
        defer cb.free(weights);
        return linearPublishedBf16(cb, input, weights, rows, self.columns, self.rows);
    }

    fn projection(self: ExpertMatrix, cb: *const ops.ComputeBackend, allocator: std.mem.Allocator, expert: usize, experts: usize, part: usize, parts: usize) !CT {
        const stride = @divExact(self.bytes.len, experts);
        const length = @divExact(stride, parts);
        const rows = @divExact(self.rows, @as(u32, @intCast(parts)));
        const start = expert * stride + part * length;
        const shape = [2]i64{ rows, self.columns };
        if (@import("build_options").enable_cuda) {
            if (self.resident) |bank| {
                const compute: *@import("../ops/cuda/cuda_compute.zig").CudaCompute = @ptrCast(@alignCast(cb.ptr));
                return compute.bf16BankSlice(bank, start, &shape, if (arithmetic.cudaActive(cb)) .bf16 else .f32);
            }
        }
        // A positional read keeps the much larger expert bank out of this
        // process's mapped resident set.
        const staging = if (self.fd != null) try allocator.alloc(u8, length) else null;
        defer if (staging) |owned| allocator.free(owned);
        const raw = if (staging) |owned| blk: {
            try @import("../util/c_file.zig").readRegionFromFd(self.fd.?, owned, try std.math.add(u64, self.file_offset, start));
            break :blk owned;
        } else self.bytes[start..][0..length];
        const Tensor = @import("../backends/tensor.zig").Tensor;
        const mapping = if (staging == null) self.mapping else null;
        var tensor: Tensor = if (self.dtype == .known and self.dtype.known == .BF16)
            .{ .data = @constCast(raw), .shape = &shape, .dtype = .bf16, .name = "expert", .allocator = allocator, .owns_shape = false, .owns_data = false, .mmap_source_bytes = mapping }
        else blk: {
            var scan = @import("../util/c_file.zig").MmapRegion.SequentialRead.begin(mapping, raw);
            defer scan.deinit();
            break :blk (try @import("../gguf/quant_codec.zig").materializeDense(allocator, "expert", self.dtype, &shape, raw)) orelse return error.UnsupportedTensorType;
        };
        defer tensor.deinit();
        if (@import("build_options").enable_metal and cb.kind() == .metal) {
            const metal = @import("../ops/metal_compute.zig").MetalCompute;
            const weight = if (tensor.dtype == .bf16 and mps_reference.qualifiedOption("ANTFLY_DIFFUSIONGEMMA_METAL_SHARED_EXPERT_WIDEN")) shared: {
                // Widen the checkpoint bytes into the final Metal allocation.
                // This removes the second full F32 extent from each expert read.
                const compute: *metal = @ptrCast(@alignCast(cb.ptr));
                break :shared try compute.uploadBf16AsSharedF32(&tensor);
            } else try uploadWeightF32(cb, allocator, &tensor);
            metal.markStreamedProjection(weight);
            return weight;
        }
        return uploadWeightF32(cb, allocator, &tensor);
    }
};

pub fn cudaReferenceExpertMixEnabled() bool {
    return (arithmetic.cudaEnabled() or @import("antfly_platform").env.getenvBool("ANTFLY_DIFFUSIONGEMMA_CUDA_REFERENCE_EXPERT_MIX"));
}

const expert_projection = @import("antfly_tile").native_projection;

fn sumCudaExpertRanks(contributions: []const f32, result: []f32, rows: usize, width: usize) void {
    for (0..rows) |row| {
        const lanes = contributions[row * 8 * width ..][0 .. 8 * width];
        for (result[row * width ..][0..width], 0..) |*dest, col|
            dest.* = expert_projection.sumWeightedRankPairs8(lanes, width, col);
    }
}

test "DiffusionGemma CUDA grouped expert sums against the reference capture" {
    try built_architectures.skipUnless(.diffusion_gemma);
    const dir = @import("antfly_platform").env.getenv("ANTFLY_DIFFUSIONGEMMA_EXPERT_SUMS") orelse return error.SkipZigTest;
    const a = std.testing.allocator;
    for ([_][]const u8{ "encoder", "decoder" }) |side| {
        const path = try std.fmt.allocPrint(a, "{s}/{s}.safetensors", .{ dir, side });
        defer a.free(path);
        var reader = try @import("../models/safetensors.zig").MMapReader.openFileAbsolute(a, path);
        defer reader.deinit();
        var products = try reader.readTensor("products");
        defer products.deinit();
        var sum = try reader.readTensor("sum");
        defer sum.deinit();
        try std.testing.expectEqual(3, products.shape.len);
        try std.testing.expectEqual(8, products.shape[1]);
        try std.testing.expectEqual(2, sum.shape.len);
        try std.testing.expectEqual(sum.shape[0], products.shape[0]);
        try std.testing.expectEqual(sum.shape[1], products.shape[2]);
        const expected = sum.asFloat32();
        const actual = try a.alloc(f32, expected.len);
        defer a.free(actual);
        sumCudaExpertRanks(products.asFloat32(), actual, @intCast(sum.shape[0]), @intCast(sum.shape[1]));
        try std.testing.expectEqualSlices(u8, std.mem.sliceAsBytes(expected), std.mem.sliceAsBytes(actual));
    }
}

pub const RoutedExperts = struct {
    gate_up: ExpertMatrix,
    down: ExpertMatrix,
    pre_norm: CT,
    post_norm: CT,
    experts: usize,
    epsilon: f32,

    pub fn loadGguf(cb: *const ops.ComputeBackend, allocator: std.mem.Allocator, store: stores.TensorStore, cfg: GptConfig, layer: usize) !RoutedExperts {
        const width = cfg.hidden_size;
        const inner = cfg.expertIntermediateSize();
        if (width == 0 or inner == 0 or cfg.num_local_experts == 0 or layer >= cfg.num_hidden_layers) return error.InvalidCheckpoint;
        var buf: [96]u8 = undefined;
        const pre = try loadDeviceWeight(cb, allocator, store, try std.fmt.bufPrint(&buf, "blk.{d}.pre_ffw_norm_2.weight", .{layer}), &.{width});
        errdefer cb.free(pre);
        const post = try loadDeviceWeight(cb, allocator, store, try std.fmt.bufPrint(&buf, "blk.{d}.post_ffw_norm_2.weight", .{layer}), &.{width});
        errdefer cb.free(post);
        const gate_up = try ExpertMatrix.init(cb, store, try std.fmt.bufPrint(&buf, "blk.{d}.ffn_gate_up_exps.weight", .{layer}), width, try std.math.mul(u32, inner, 2), cfg.num_local_experts);
        errdefer if (gate_up.resident) |bank| cb.free(bank);
        return .{
            .gate_up = gate_up,
            .down = try ExpertMatrix.init(cb, store, try std.fmt.bufPrint(&buf, "blk.{d}.ffn_down_exps.weight", .{layer}), inner, width, cfg.num_local_experts),
            .experts = cfg.num_local_experts,
            .pre_norm = pre,
            .post_norm = post,
            .epsilon = cfg.norm_eps,
        };
    }

    pub fn deinit(self: RoutedExperts, cb: *const ops.ComputeBackend) void {
        if (self.gate_up.resident) |bank| cb.free(bank);
        if (self.down.resident) |bank| cb.free(bank);
        cb.free(self.pre_norm);
        cb.free(self.post_norm);
    }

    fn projectExpert(self: RoutedExperts, cb: *const ops.ComputeBackend, allocator: std.mem.Allocator, input: CT, expert: usize, rows: usize) !CT {
        const width = self.down.rows;
        const inner = self.down.columns;
        if ((cb.kind() == .cuda or mps_reference.active()) and self.gate_up.dtype == .known and self.gate_up.dtype.known == .BF16) {
            // The GGUF stores one expert's gate rows immediately before its up rows.
            const pair = try self.gate_up.linear(cb, allocator, input, expert, self.experts, rows);
            defer cb.free(pair);
            const gate = try cb.sliceLastDim(pair, 0, inner);
            defer cb.free(gate);
            const up = try cb.sliceLastDim(pair, inner, self.gate_up.rows);
            defer cb.free(up);
            const product = try gatedGeluProduct(cb, gate, up);
            defer cb.free(product);
            return self.down.linear(cb, allocator, product, expert, self.experts, rows);
        }
        const down = try self.down.projection(cb, allocator, expert, self.experts, 0, 1);
        defer cb.free(down);
        const gate = try self.gate_up.projection(cb, allocator, expert, self.experts, 0, 2);
        defer cb.free(gate);
        const up = try self.gate_up.projection(cb, allocator, expert, self.experts, 1, 2);
        defer cb.free(up);
        return gatedGeluProjection(cb, input, gate, up, down, rows, width, inner);
    }

    fn projectExpertBank(self: RoutedExperts, cb: *const ops.ComputeBackend, allocator: std.mem.Allocator, bank: ExpertMatrix, input: CT, output: CT, ends: []const usize, control: ?*const Control) !void {
        if (@import("build_options").enable_cuda and bank.resident != null and cudaPackExpertRows()) {
            const compute: *@import("../ops/cuda/cuda_compute.zig").CudaCompute = @ptrCast(@alignCast(cb.ptr));
            // Pack adjacent routed activations once. Bound each submission so a
            // cancelled request can stop between groups even on a full canvas.
            const max_group_size = 32;
            const group_size: usize = if (arithmetic.residentOption("ANTFLY_DIFFUSIONGEMMA_CUDA_WIDE_EXPERT_GROUPS")) max_group_size else 8;
            const matrix_bytes = @divExact(bank.bytes.len, self.experts);
            var begin: usize = 0;
            while (begin < ends.len) : (begin += group_size) {
                if (control) |c| try c.check();
                const end = @min(begin + group_size, ends.len);
                const first_row = if (begin == 0) 0 else ends[begin - 1];
                const rows = ends[end - 1] - first_row;
                if (rows == 0) continue;
                var counts: [max_group_size]usize = undefined;
                var previous = first_row;
                for (ends[begin..end], counts[0 .. end - begin]) |limit, *count| {
                    count.* = limit - previous;
                    previous = limit;
                }
                const x = try cb.sliceRows2D(allocator, input, first_row, rows, bank.columns);
                defer cb.free(x);
                const y = try cb.sliceRows2D(allocator, output, first_row, rows, bank.rows);
                defer cb.free(y);
                const weights = try compute.bf16BankSlice(bank.resident.?, begin * matrix_bytes, &.{ @intCast(end - begin), bank.rows, bank.columns }, .bf16);
                defer cb.free(weights);
                _ = (try cb.tryBf16SourceOperation(&.{ .linear = .{
                    .input = x,
                    .cache_workspace = arithmetic.cacheCudaLinearWorkspace(),
                    .output = y,
                    .weight = weights,
                    .weight_bank_rows = counts[0 .. end - begin],
                    .rows = rows,
                    .width = bank.columns,
                    .columns = bank.rows,
                } })) orelse return error.SourceArithmeticUnavailable;
            }
            return;
        }
        if (cb.kind() == .metal and bank.fd != null and mps_reference.qualifiedOption("ANTFLY_DIFFUSIONGEMMA_METAL_BATCH_EXPERT_PROJECTIONS")) {
            if (try mps_reference.linearFileBankInto(cb, input, output, bank.fd.?, bank.file_offset, @divExact(bank.bytes.len, self.experts), ends, bank.columns, bank.rows, control)) return;
        }
        var first: usize = 0;
        for (ends, 0..) |end, expert| {
            const count = end - first;
            if (count == 0) continue;
            if (control) |c| try c.check();
            const x = try cb.sliceRows2D(allocator, input, first, count, bank.columns);
            defer cb.free(x);
            if (cb.kind() == .metal) {
                if (bank.fd) |fd| {
                    if (mps_reference.qualifiedOption("ANTFLY_DIFFUSIONGEMMA_METAL_EXPERT_PROJECTION_VIEWS")) {
                        const offset = try std.math.add(u64, bank.file_offset, expert * @divExact(bank.bytes.len, self.experts));
                        if (try mps_reference.linearFileInto(cb, x, output, first, fd, offset, count, bank.columns, bank.rows)) {
                            first = end;
                            continue;
                        }
                    }
                }
                const projected = try bank.linear(cb, allocator, x, expert, self.experts, count);
                defer cb.free(projected);
                if (!try cb.copyRows2D(allocator, output, first, projected, 0, count, bank.rows)) return error.UnsupportedBackendOp;
                first = end;
                continue;
            }
            const y = try cb.sliceRows2D(allocator, output, first, count, bank.rows);
            defer cb.free(y);
            const weight = try bank.projection(cb, allocator, expert, self.experts, 0, 1);
            defer cb.free(weight);
            _ = (try cb.tryBf16SourceOperation(&.{ .linear = .{
                .input = x,
                .cache_workspace = arithmetic.cacheCudaLinearWorkspace(),
                .weight = weight,
                .output = y,
                .rows = count,
                .width = bank.columns,
                .columns = bank.rows,
            } })) orelse return error.SourceArithmeticUnavailable;
            first = end;
        }
    }

    fn activateExpertBank(self: RoutedExperts, cb: *const ops.ComputeBackend, allocator: std.mem.Allocator, input: CT, ends: []const usize, rows: usize, control: ?*const Control) !CT {
        const inner = self.down.columns;
        const pair = (try cb.allocUninitF32Shape(&.{ @intCast(rows), @intCast(self.gate_up.rows) })) orelse return error.UnsupportedBackendOp;
        defer cb.free(pair);
        try self.projectExpertBank(cb, allocator, self.gate_up, input, pair, ends, control);
        const gate = try cb.sliceLastDim(pair, 0, inner);
        defer cb.free(gate);
        const up = try cb.sliceLastDim(pair, inner, self.gate_up.rows);
        defer cb.free(up);
        const activated = try publishBf16(cb, try cb.geluNew(gate));
        defer cb.free(activated);
        return cb.multiply(activated, up);
    }

    fn projectGroupedRows(self: RoutedExperts, cb: *const ops.ComputeBackend, allocator: std.mem.Allocator, normalized: CT, indices: []const usize, ends: []const usize, top_k: usize, control: ?*const Control) !CT {
        const width = self.down.rows;
        const rows = try allocator.alloc(i64, indices.len);
        defer allocator.free(rows);
        for (rows, indices) |*row, position| row.* = @intCast(position / top_k);
        const rounded = try roundBf16(cb, normalized);
        defer cb.free(rounded);
        const gathered = try cb.embeddingLookup(rounded, rows, rows.len, width);
        defer cb.free(gathered);
        const outputs = (try cb.allocUninitF32Shape(&.{ @intCast(rows.len), @intCast(width) })) orelse return error.UnsupportedBackendOp;
        errdefer cb.free(outputs);
        if (cb.kind() == .metal or cudaGroupedExpertActivation()) {
            // Keep the source GEMM's original row count for each expert. Only
            // the elementwise activation spans expert boundaries.
            const activated = try self.activateExpertBank(cb, allocator, gathered, ends, rows.len, control);
            defer cb.free(activated);
            try self.projectExpertBank(cb, allocator, self.down, activated, outputs, ends, control);
            return outputs;
        }
        var first: usize = 0;
        for (ends, 0..) |end, expert| {
            if (first == end) continue;
            if (control) |c| try c.check();
            const count = end - first;
            const input = try cb.sliceRows2D(allocator, gathered, first, count, width);
            defer cb.free(input);
            const output = try self.projectExpert(cb, allocator, input, expert, count);
            defer cb.free(output);
            if (!try cb.copyRows2D(allocator, outputs, first, output, 0, count, width)) return error.UnsupportedBackendOp;
            first = end;
        }
        return outputs;
    }

    fn weightedRank(cb: *const ops.ComputeBackend, allocator: std.mem.Allocator, grouped: CT, routes: ops.MoeRouteSelection, sorted_positions: []const i64, width: usize, rank: usize) !CT {
        const positions = sorted_positions[rank * routes.rows ..][0..routes.rows];
        const scores = try allocator.alloc(f32, routes.rows);
        defer allocator.free(scores);
        for (scores, 0..) |*score, row| score.* = routes.route_weights[row * routes.top_k + rank];
        const weights = try cb.fromFloat32Shape(scores, &.{@intCast(routes.rows)});
        defer cb.free(weights);
        const expanded = try cb.primBroadcastInDim(weights, &.{ @intCast(routes.rows), @intCast(width) }, &.{0}, &.{@intCast(routes.rows)});
        defer cb.free(expanded);
        const selected = try cb.embeddingLookup(grouped, positions, routes.rows, width);
        defer cb.free(selected);
        const rounded = try roundBf16(cb, selected);
        defer cb.free(rounded);
        return cb.multiply(rounded, expanded);
    }

    fn mixGroupedRanks(self: RoutedExperts, cb: *const ops.ComputeBackend, allocator: std.mem.Allocator, grouped: CT, routes: ops.MoeRouteSelection, inverse: []const usize) !CT {
        if (@import("build_options").enable_cuda and cb.kind() == .cuda and @import("antfly_platform").env.getenvBoolDefault("ANTFLY_DIFFUSIONGEMMA_CUDA_FUSED_EXPERT_MIX", arithmetic.qualifiedGroupedSource(cb))) {
            if (try @import("../ops/cuda/cuda_compute.zig").gatherWeightedPairs8(cb, grouped, inverse, routes.route_weights, routes.rows, self.down.rows)) |mixed| {
                defer cb.free(mixed);
                return self.normalizeMix(cb, mixed);
            }
        }
        if (@import("antfly_platform").env.getenvBool("ANTFLY_DIFFUSIONGEMMA_TRACE_PHASES"))
            std.log.info("diffusion_broadcast caller=weighted_rank rows={d} width={d} calls={d}", .{ routes.rows, self.down.rows, routes.top_k });
        const positions = try allocator.alloc(i64, inverse.len);
        defer allocator.free(positions);
        for (inverse, 0..) |slot, route| positions[(route % 8) * routes.rows + route / 8] = @intCast(slot);
        var sum: ?CT = null;
        defer if (sum) |tensor| cb.free(tensor);
        // Preserve sumCudaExpertRanks' four two-lane sums and left-to-right accumulation.
        for (0..4) |rank| {
            const left = try weightedRank(cb, allocator, grouped, routes, positions, self.down.rows, rank);
            defer cb.free(left);
            const right = try weightedRank(cb, allocator, grouped, routes, positions, self.down.rows, rank + 4);
            defer cb.free(right);
            const pair = try cb.add(left, right);
            if (sum) |previous| {
                defer cb.free(pair);
                const next = try cb.add(previous, pair);
                cb.free(previous);
                sum = next;
            } else sum = pair;
        }
        const rounded = try roundBf16(cb, sum.?);
        defer cb.free(rounded);
        return self.normalizeMix(cb, rounded);
    }

    fn normalizeMix(self: RoutedExperts, cb: *const ops.ComputeBackend, rounded: CT) !CT {
        return publishNormBf16(cb, try arithmetic.rmsNorm(cb, rounded, self.post_norm, self.down.rows, self.epsilon));
    }

    fn mixGroupedRanksMetal(self: RoutedExperts, cb: *const ops.ComputeBackend, allocator: std.mem.Allocator, grouped: CT, routes: ops.MoeRouteSelection, indices: []const usize, control: ?*const Control) !CT {
        const positions = try allocator.alloc(i64, indices.len);
        defer allocator.free(positions);
        for (indices, 0..) |route, slot| {
            positions[(route % routes.top_k) * routes.rows + route / routes.top_k] = @intCast(slot);
        }
        var sum = (try cb.zeroTensor(routes.rows, self.down.rows)) orelse return error.UnsupportedBackendOp;
        defer cb.free(sum);
        // Match the source Metal reduction, including its initial positive
        // zero, the separate FP32 products and the final BF16 rounding.
        for (0..routes.top_k) |rank| {
            if (control) |c| try c.check();
            const weighted = try weightedRank(cb, allocator, grouped, routes, positions, self.down.rows, rank);
            defer cb.free(weighted);
            const next = try cb.add(sum, weighted);
            cb.free(sum);
            sum = next;
        }
        const rounded = try roundBf16(cb, sum);
        defer cb.free(rounded);
        return self.normalizeMix(cb, rounded);
    }

    pub fn forward(self: RoutedExperts, cb: *const ops.ComputeBackend, allocator: std.mem.Allocator, residual: CT, routes: ops.MoeRouteSelection, control: ?*const Control) !CT {
        const width = self.down.rows;
        const shape = (try cb.tensorShapeFixed(2, residual)) orelse return error.InvalidShape;
        const count = try std.math.mul(usize, routes.rows, routes.top_k);
        if (routes.rows == 0 or routes.top_k == 0 or shape[0] != routes.rows or shape[1] != width or routes.expert_ids.len != count or routes.route_weights.len != count) return error.InvalidShape;
        const packing = expert_projection.ExpertRoutePacking.init(allocator, routes.expert_ids, self.experts) catch |err| switch (err) {
            error.InvalidExpert => return error.InvalidMoeConfig,
            else => return err,
        };
        defer packing.deinit(allocator);
        const ends = packing.ends;
        const indices = packing.forward;
        const normalized = try arithmetic.rmsNorm(cb, residual, self.pre_norm, width, self.epsilon);
        defer cb.free(normalized);
        const metal_grouped = cb.kind() == .metal and mps_reference.active() and
            self.down.dtype == .known and self.down.dtype.known == .BF16 and self.gate_up.dtype == .known and self.gate_up.dtype.known == .BF16 and
            mps_reference.qualifiedOption("ANTFLY_DIFFUSIONGEMMA_METAL_GROUP_EXPERT_ACTIVATION");
        const cuda_grouped = self.down.resident != null and self.gate_up.resident != null and cudaGroupedExpertTransfers();
        if (metal_grouped and @import("antfly_platform").env.getenvBool("ANTFLY_DIFFUSIONGEMMA_TRACE_PHASES"))
            std.log.info("diffusion Metal grouped expert activation rows={d} routed={d}", .{ routes.rows, count });
        const grouped = if (metal_grouped or cuda_grouped) readback: {
            const projected = try self.projectGroupedRows(cb, allocator, normalized, indices, ends, routes.top_k, control);
            defer cb.free(projected);
            if (cuda_grouped and routes.top_k == 8 and cudaDeviceExpertMix()) return self.mixGroupedRanks(cb, allocator, projected, routes, packing.inverse);
            if (metal_grouped and @import("antfly_platform").env.getenvBool("ANTFLY_DIFFUSIONGEMMA_METAL_DEVICE_EXPERT_MIX")) {
                if (@import("antfly_platform").env.getenvBool("ANTFLY_DIFFUSIONGEMMA_TRACE_PHASES"))
                    std.log.info("diffusion Metal device expert mix rows={d} ranks={d}", .{ routes.rows, routes.top_k });
                return self.mixGroupedRanksMetal(cb, allocator, projected, routes, indices, control);
            }
            break :readback try cb.toFloat32(projected, allocator);
        } else null;
        defer if (grouped) |values| allocator.free(values);
        const input = if (grouped == null) try cb.toFloat32(normalized, allocator) else null;
        defer if (input) |values| allocator.free(values);
        const cuda_mix = cb.kind() == .cuda and routes.top_k == 8 and cudaReferenceExpertMixEnabled();
        const ranked = if (mps_reference.active() or cuda_mix) try allocator.alloc(f32, try std.math.mul(usize, count, width)) else null;
        defer if (ranked) |buffer| allocator.free(buffer);
        const result = try allocator.alloc(f32, try std.math.mul(usize, routes.rows, width));
        defer allocator.free(result);
        @memset(result, 0);
        const round = @import("antfly_tile").fexpr.roundBf16Value;
        if (input) |values| {
            for (values) |*value| value.* = round(value.*);
        }
        var begin: usize = 0;
        for (ends, 0..) |end, expert| {
            const positions = indices[begin..end];
            begin = end;
            const selected = positions.len;
            if (selected == 0) continue;
            if (control) |c| try c.check();
            const values = if (grouped) |all| all[(end - selected) * width .. end * width] else values: {
                const batch = try allocator.alloc(f32, try std.math.mul(usize, selected, width));
                defer allocator.free(batch);
                for (positions, 0..) |r, i| {
                    @memcpy(batch[i * width ..][0..width], input.?[r / routes.top_k * width ..][0..width]);
                }
                const gathered = try cb.fromFloat32Shape(batch, &.{ @intCast(selected), @intCast(width) });
                defer cb.free(gathered);
                const output = try self.projectExpert(cb, allocator, gathered, expert, selected);
                defer cb.free(output);
                break :values try cb.toFloat32(output, allocator);
            };
            defer if (grouped == null) allocator.free(values);
            for (positions, 0..) |r, i| {
                const weight = routes.route_weights[r];
                if (ranked) |buffer| {
                    for (buffer[r * width ..][0..width], values[i * width ..][0..width]) |*dst, v| dst.* = round(v) * weight;
                } else for (result[r / routes.top_k * width ..][0..width], values[i * width ..][0..width]) |*dst, value| dst.* = round(dst.* + round(round(value) * weight));
            }
        }
        if (ranked) |buffer| {
            if (cuda_mix) sumCudaExpertRanks(buffer, result, routes.rows, width) else mps_reference.sumRanked(buffer, result, routes.rows, width, routes.top_k);
        }
        const sum = try cb.fromFloat32Shape(result, &.{ @intCast(routes.rows), @intCast(width) });
        defer cb.free(sum);
        return publishNormBf16(cb, try arithmetic.rmsNorm(cb, sum, self.post_norm, width, self.epsilon));
    }
};

// BF16 routing logits often tie at the eighth expert. The pinned reference
// partitions descending probabilities around rank seven, then sorts the first
// seven entries. A stable low-index tie break chooses different expert weights.
pub fn partitionTopEight(probabilities: *const [128]f32) [8]u32 {
    var indices: [128]u32 = undefined;
    for (&indices, 0..) |*id, i| id.* = @intCast(i);
    var begin: usize = 0;
    var end: usize = indices.len;
    while (end - begin > 3) {
        const a = begin + 1;
        const b = begin + (end - begin) / 2;
        const c = end - 1;
        const x = probabilities[indices[a]];
        const y = probabilities[indices[b]];
        const z = probabilities[indices[c]];
        const median = if (x > y)
            (if (y > z) b else if (x > z) c else a)
        else
            (if (x > z) a else if (y > z) c else b);
        std.mem.swap(u32, &indices[begin], &indices[median]);
        const pivot = probabilities[indices[begin]];
        var left = begin + 1;
        var right = end;
        while (true) {
            while (probabilities[indices[left]] > pivot) left += 1;
            right -= 1;
            while (probabilities[indices[right]] < pivot) right -= 1;
            if (left >= right) break;
            std.mem.swap(u32, &indices[left], &indices[right]);
            left += 1;
        }
        if (left <= 7) begin = left else end = left;
    }
    const Sort = struct {
        fn greater(scores: *const [128]f32, a: u32, b: u32) bool {
            return scores[a] > scores[b];
        }
    };
    std.sort.insertion(u32, indices[begin..end], probabilities, Sort.greater);
    std.sort.insertion(u32, indices[0..7], probabilities, Sort.greater);
    return indices[0..8].*;
}

test "partition top eight preserves pinned BF16 expert ties" {
    try built_architectures.skipUnless(.diffusion_gemma);
    var scores: [128]f32 = @splat(1);
    try std.testing.expectEqual([8]u32{ 84, 87, 86, 85, 82, 81, 88, 83 }, partitionTopEight(&scores));
    for (&scores, 0..) |*score, i| score.* = @floatFromInt((13 * i + 57) % 7);
    try std.testing.expectEqual([8]u32{ 107, 72, 37, 30, 23, 16, 121, 79 }, partitionTopEight(&scores));
}

test "DiffusionGemma CUDA reference router weights against captured probabilities" {
    try built_architectures.skipUnless(.diffusion_gemma);
    const env = @import("antfly_platform").env;
    const directory = env.getenv("ANTFLY_DIFFUSIONGEMMA_ROUTER_TABLES") orelse return error.SkipZigTest;
    const model = env.getenv("ANTFLY_DIFFUSIONGEMMA_TEXT_GGUF") orelse return error.MissingCheckpoint;
    const a = std.testing.allocator;
    const gguf = try stores.GgufStore.initAbsolute(a, model);
    defer gguf.tensorStore().deinit();
    gguf.tensorStore().preserveFileCacheOnDeinit();
    const source = (try gguf.tensorStore().weightSource()) orelse return error.InvalidCheckpoint;
    const cfg = try @import("model_definition.zig").diffusionGemmaBackboneFromStore(a, gguf.tensorStore());
    const router = @import("diffusion_gemma_cuda_router.zig");
    for (0..cfg.num_hidden_layers) |layer| {
        var name: [80]u8 = undefined;
        var scales = try source.getTensor(try std.fmt.bufPrint(&name, "blk.{d}.ffn_down_exps.scale", .{layer}));
        defer scales.deinit();
        var dense = try weight_source.denseF32View(a, &scales.tensor);
        defer dense.deinit();
        const scale = dense.asFloat32();
        try std.testing.expectEqual(128, scale.len);
        for ([_][]const u8{ "encoder", "decoder" }) |side| {
            const file = try std.fmt.allocPrint(a, "{s}/{s}-{d}.safetensors", .{ directory, side, layer });
            defer a.free(file);
            var reader = try @import("../models/safetensors.zig").MMapReader.openFileAbsolute(a, file);
            defer reader.deinit();
            var p = try reader.readTensor("probabilities");
            defer p.deinit();
            var ids = try reader.readTensor("ids");
            defer ids.deinit();
            var weights = try reader.readTensor("weights");
            defer weights.deinit();
            const rows = p.asFloat32();
            const expected_ids = ids.asInt64();
            const expected_weights = weights.asFloat32();
            try std.testing.expect(rows.len != 0 and rows.len % 128 == 0);
            try std.testing.expectEqual(rows.len / 128 * 8, expected_ids.len);
            try std.testing.expectEqual(expected_ids.len, expected_weights.len);
            for (0..rows.len / 128) |row| {
                const scores = rows[row * 128 ..][0..128];
                const cutoff = scores[partitionTopEight(scores)[7]];
                try std.testing.expectEqual(cutoff, router.eighthScore(scores));
                const chosen = router.ordered(scores, cutoff);
                const total = router.total(scores, chosen);
                for (chosen, 0..) |id, rank| {
                    const index = row * 8 + rank;
                    try std.testing.expectEqual(expected_ids[index], @as(i64, id));
                    try std.testing.expectEqual(expected_weights[index], scores[id] / total * scale[id]);
                }
            }
        }
    }
}

pub const LayerFeedForward = struct {
    pub const Side = enum { encoder, decoder };
    attention_norm: CT,
    pre_norm: CT,
    gate: CT,
    up: CT,
    down: CT,
    router_scale: CT,
    router_weight: CT,
    expert_scales: []f32,
    allocator: std.mem.Allocator,
    layer: usize,
    top_k: usize,
    experts: u32,
    shared_post_norm: CT,
    post_norm: CT,
    encoder_scale: CT,
    decoder_scale: CT,
    width: u32,
    intermediate: u32,
    epsilon: f32,

    pub fn loadGguf(cb: *const ops.ComputeBackend, allocator: std.mem.Allocator, store: stores.TensorStore, cfg: GptConfig, layer: usize) !LayerFeedForward {
        const file = store.ggufFile() orelse return error.InvalidCheckpoint;
        const meta = @import("../gguf/metadata.zig").View.init(file);
        if (!std.mem.eql(u8, meta.getString("general.architecture") orelse "", "diffusion-gemma") or layer >= cfg.num_hidden_layers) return error.InvalidCheckpoint;
        const source = (try store.weightSource()) orelse return error.InvalidCheckpoint;
        const width = cfg.hidden_size;
        const intermediate = cfg.intermediateSize(layer);
        if (width == 0 or intermediate == 0) return error.InvalidCheckpoint;
        var result: LayerFeedForward = undefined;
        result.width = width;
        result.intermediate = intermediate;
        result.epsilon = cfg.norm_eps;
        var buf: [96]u8 = undefined;
        result.experts = cfg.num_local_experts;
        result.allocator = allocator;
        result.layer = layer;
        result.top_k = cfg.num_experts_per_tok;
        if (result.top_k == 0 or result.top_k > 8 or result.top_k > result.experts) return error.InvalidCheckpoint;
        var loaded: [11]CT = undefined;
        var count: usize = 0;
        errdefer for (loaded[0..count]) |weight| cb.free(weight);
        inline for (.{
            .{ "attention_norm", "post_attention_norm.weight", .{width} },
            .{ "pre_norm", "ffn_norm.weight", .{width} },
            .{ "gate", "ffn_gate.weight", .{ intermediate, width } },
            .{ "up", "ffn_up.weight", .{ intermediate, width } },
            .{ "down", "ffn_down.weight", .{ width, intermediate } },
            .{ "router_scale", "ffn_gate_inp.scale", .{width} },
            .{ "router_weight", "ffn_gate_inp.weight", .{ result.experts, width } },
            .{ "shared_post_norm", "post_ffw_norm_1.weight", .{width} },
            .{ "post_norm", "post_ffw_norm.weight", .{width} },
            .{ "encoder_scale", "enc_layer_output_scale.weight", .{1} },
            .{ "decoder_scale", "layer_output_scale.weight", .{1} },
        }) |entry| {
            const dims: [entry[2].len]i64 = entry[2];
            @field(result, entry[0]) = try loadDeviceWeight(cb, allocator, store, try std.fmt.bufPrint(&buf, "blk.{d}.{s}", .{ layer, entry[1] }), &dims);
            loaded[count] = @field(result, entry[0]);
            count += 1;
        }
        var scales = try source.getTensor(try std.fmt.bufPrint(&buf, "blk.{d}.ffn_down_exps.scale", .{layer}));
        defer scales.deinit();
        if (scales.tensor.shape.len != 1 or scales.tensor.shape[0] != result.experts) return error.InvalidTensorShape;
        var dense = try weight_source.denseF32View(allocator, &scales.tensor);
        defer dense.deinit();
        result.expert_scales = try allocator.dupe(f32, dense.asFloat32());
        return result;
    }

    pub fn deinit(self: LayerFeedForward, cb: *const ops.ComputeBackend) void {
        self.allocator.free(self.expert_scales);
        inline for (.{ self.attention_norm, self.pre_norm, self.gate, self.up, self.down, self.router_scale, self.router_weight, self.shared_post_norm, self.post_norm, self.encoder_scale, self.decoder_scale }) |weight| cb.free(weight);
    }

    pub fn attentionResidual(self: LayerFeedForward, cb: *const ops.ComputeBackend, input: CT, attention: CT) !CT {
        const rounded = try publishNormBf16(cb, try arithmetic.rmsNorm(cb, attention, self.attention_norm, self.width, self.epsilon));
        defer cb.free(rounded);
        const sum = try cb.residualAdd(input, rounded);
        defer cb.free(sum);
        return roundBf16(cb, sum);
    }

    pub fn routerLogits(self: LayerFeedForward, cb: *const ops.ComputeBackend, residual: CT) !CT {
        const dims = (try cb.tensorShapeFixed(2, residual)) orelse return error.InvalidShape;
        if (dims[0] <= 0 or dims[1] != self.width) return error.InvalidShape;
        const norm_bf16 = try publishNormBf16(cb, (try arithmetic.rmsNormBare(cb, residual, self.width, self.epsilon)) orelse return error.UnsupportedBackendOp);
        defer cb.free(norm_bf16);
        const product = try cb.multiply(norm_bf16, self.router_scale);
        defer cb.free(product);
        const product_bf16 = try roundBf16(cb, product);
        defer cb.free(product_bf16);
        const factor = 1.0 / @sqrt(@as(f32, @floatFromInt(self.width)));
        const scaled = (try cb.multiplyScalar(product_bf16, factor)) orelse blk: {
            const scalar = try cb.fromFloat32Shape(&.{factor}, &.{1});
            defer cb.free(scalar);
            break :blk try cb.multiply(product_bf16, scalar);
        };
        defer cb.free(scaled);
        const scaled_bf16 = try roundBf16(cb, scaled);
        defer cb.free(scaled_bf16);
        const logits = try arithmetic.linear(cb, scaled_bf16, self.router_weight, @intCast(dims[0]), self.width, self.experts);
        defer cb.free(logits);
        return roundBf16(cb, logits);
    }

    /// The caller owns the two route slices. Apply the checkpoint scale
    /// after normalizing the selected probabilities within each row.
    pub fn selectRoutes(self: LayerFeedForward, cb: *const ops.ComputeBackend, logits: CT) !ops.MoeRouteSelection {
        const shape = (try cb.tensorShapeFixed(2, logits)) orelse return error.InvalidShape;
        if (shape[0] <= 0 or shape[1] != self.experts) return error.InvalidShape;
        const rows: usize = @intCast(shape[0]);
        const allocator = self.allocator;
        const routes = if (self.experts == 128 and self.top_k == 8) selected: {
            const cuda_router = @import("build_options").enable_cuda and cb.kind() == .cuda and
                (arithmetic.cudaEnabled() or @import("antfly_platform").env.getenvBool("ANTFLY_DIFFUSIONGEMMA_CUDA_REFERENCE_ROUTER"));
            const probs = if (cuda_router)
                try @import("../ops/cuda/cuda_compute.zig").persistentRowSoftmaxF32(cb, logits, self.experts)
            else
                try mps_reference.softmax(cb, logits, self.experts, 0, @intCast(rows));
            defer cb.free(probs);
            if (@import("build_options").enable_cuda and cuda_router and rows == 256) {
                const cuda = @import("../ops/cuda/cuda_compute.zig");
                if (@import("antfly_platform").env.getenvBoolDefault("ANTFLY_DIFFUSIONGEMMA_CUDA_DEVICE_ROUTER", cuda.prefersProbabilityTop8F32_128(cb))) {
                    break :selected (try cuda.selectProbabilityTop8F32_128(cb, probs, allocator)) orelse
                        return error.CudaKernelUnavailable;
                }
            }
            const host = try cb.toFloat32(probs, allocator);
            defer allocator.free(host);
            const count = try std.math.mul(usize, rows, self.top_k);
            const ids = try allocator.alloc(u32, count);
            errdefer allocator.free(ids);
            const weights = try allocator.alloc(f32, count);
            errdefer allocator.free(weights);
            for (0..rows) |row| {
                const scores = host[row * 128 ..][0..128];
                for (scores) |score| if (!std.math.isFinite(score)) return error.InvalidMoeConfig;
                const reference_router = @import("diffusion_gemma_cuda_router.zig");
                const chosen = if (cuda_router)
                    reference_router.ordered(scores, reference_router.eighthScore(scores))
                else if (mps_reference.active())
                    mps_reference.stableTopEight(scores)
                else
                    partitionTopEight(scores);
                @memcpy(ids[row * 8 ..][0..8], &chosen);
                var total: f32 = 0;
                if (cuda_router) {
                    total = reference_router.total(scores, chosen);
                } else if (mps_reference.active()) total = mps_reference.routeTotal(scores, chosen) else {
                    for (chosen) |id| total += scores[id];
                }
                if (total <= 0) return error.InvalidMoeConfig;
                for (chosen, weights[row * 8 ..][0..8]) |id, *weight| weight.* = scores[id] / total;
            }
            break :selected ops.MoeRouteSelection{ .expert_ids = ids, .route_weights = weights, .rows = rows, .top_k = self.top_k };
        } else (try cb.moeSelectRoutes(self.layer, logits, rows, self.experts, self.top_k, 1, allocator)) orelse fallback: {
            const data = try cb.toFloat32(logits, allocator);
            defer allocator.free(data);
            const count = try std.math.mul(usize, rows, self.top_k);
            const ids = try allocator.alloc(u32, count);
            errdefer allocator.free(ids);
            const weights = try allocator.alloc(f32, count);
            errdefer allocator.free(weights);
            for (0..rows) |row| {
                const selection = try @import("gpt.zig").selectTopExperts(allocator, data[row * self.experts ..][0..self.experts], self.top_k, 1);
                @memcpy(ids[row * self.top_k ..][0..self.top_k], selection.indices[0..self.top_k]);
                @memcpy(weights[row * self.top_k ..][0..self.top_k], selection.weights[0..self.top_k]);
            }
            break :fallback ops.MoeRouteSelection{ .expert_ids = ids, .route_weights = weights, .rows = rows, .top_k = self.top_k };
        };
        errdefer allocator.free(routes.expert_ids);
        errdefer allocator.free(routes.route_weights);
        for (routes.expert_ids, routes.route_weights) |expert, *weight| {
            if (expert >= self.experts) return error.InvalidMoeConfig;
            weight.* *= self.expert_scales[expert];
        }
        return routes;
    }

    pub fn sharedBranch(self: LayerFeedForward, cb: *const ops.ComputeBackend, residual: CT) !CT {
        const dims = (try cb.tensorShapeFixed(2, residual)) orelse return error.InvalidShape;
        if (dims[0] <= 0 or dims[1] != self.width) return error.InvalidShape;
        const normalized = try publishNormBf16(cb, try arithmetic.rmsNorm(cb, residual, self.pre_norm, self.width, self.epsilon));
        defer cb.free(normalized);
        const dense = try gatedGeluProjection(cb, normalized, self.gate, self.up, self.down, @intCast(dims[0]), self.width, self.intermediate);
        defer cb.free(dense);
        return publishNormBf16(cb, try arithmetic.rmsNorm(cb, dense, self.shared_post_norm, self.width, self.epsilon));
    }

    pub fn finish(self: LayerFeedForward, cb: *const ops.ComputeBackend, residual: CT, shared: CT, routed_post_norm: CT, side: Side) !CT {
        const branches = try publishBf16(cb, try cb.add(shared, routed_post_norm));
        defer cb.free(branches);
        const scale = if (side == .encoder) self.encoder_scale else self.decoder_scale;
        const normalized = try publishNormBf16(cb, try arithmetic.rmsNorm(cb, branches, self.post_norm, self.width, self.epsilon));
        defer cb.free(normalized);
        const sum = try publishBf16(cb, try cb.residualAdd(residual, normalized));
        defer cb.free(sum);
        return cb.residualScale(sum, scale);
    }
};

const RotaryTables = struct {
    cos: CT,
    sin: CT,

    fn deinit(self: RotaryTables, cb: *const ops.ComputeBackend) void {
        cb.free(self.sin);
        cb.free(self.cos);
    }
};

// Each cache belongs to one backend and source arithmetic policy. Sliding and full
// attention retain their own table until the position range or geometry changes.
pub const RotaryTableCache = struct {
    const Key = struct {
        rows: usize,
        offset: usize,
        dim: u32,
        rotary_dim: u32,
        frequency_dim: u32,
        theta: f32,
        original_theta: f32,
    };
    const Entry = struct { key: Key, tables: RotaryTables };
    entries: [2]?Entry = .{ null, null },

    fn get(self: *RotaryTableCache, cb: *const ops.ComputeBackend, weights: DecoderAttentionWeights, rows: usize, offset: usize) !RotaryTables {
        const key = Key{ .rows = rows, .offset = offset, .dim = weights.dim, .rotary_dim = weights.rotary_dim, .frequency_dim = weights.frequency_dim, .theta = weights.theta, .original_theta = weights.original_rope_theta };
        const entry = &self.entries[@intFromBool(weights.sliding_window == 0)];
        if (entry.*) |old| {
            if (std.meta.eql(old.key, key)) return old.tables;
        }
        const tables = try weights.makeRotaryTables(cb, rows, offset);
        if (entry.*) |old| old.tables.deinit(cb);
        entry.* = .{ .key = key, .tables = tables };
        return tables;
    }

    pub fn deinit(self: *RotaryTableCache, cb: *const ops.ComputeBackend) void {
        for (self.entries) |entry| if (entry) |e| e.tables.deinit(cb);
        self.* = .{};
    }
};

pub const DecoderAttentionWeights = struct {
    pass_rotary: ?*RotaryTableCache = null,
    allocator: std.mem.Allocator,
    q: CT,
    k: CT,
    v: ?CT,
    output: CT,
    q_norm: CT,
    k_norm: CT,
    hidden_size: u32,
    heads: u32,
    kv_heads: u32,
    dim: u32,
    rotary_dim: u32,
    original_rope_theta: f32 = 0,
    frequency_dim: u32 = 0,
    sliding_window: u32,
    theta: f32,
    epsilon: f32,

    pub fn loadGguf(cb: *const ops.ComputeBackend, allocator: std.mem.Allocator, store: stores.TensorStore, config: GptConfig, layer: usize) !DecoderAttentionWeights {
        const file = store.ggufFile() orelse return error.InvalidCheckpoint;
        const meta = @import("../gguf/metadata.zig").View.init(file);
        if (!std.mem.eql(u8, meta.getString("general.architecture") orelse "", "diffusion-gemma") or layer >= config.num_hidden_layers) return error.InvalidCheckpoint;
        const dim = config.effectiveHeadDimForLayer(layer);
        const heads = config.num_attention_heads;
        const kv_heads = config.effectiveKVHeadsForLayer(layer);
        const width = config.hidden_size;
        const rotary_dim = config.layerRopeActiveDim(layer);
        if (dim == 0 or width == 0 or kv_heads == 0 or heads == 0 or heads % kv_heads != 0 or
            rotary_dim == 0 or rotary_dim > dim or rotary_dim % 2 != 0) return error.InvalidCheckpoint;
        const qw = try std.math.mul(u32, dim, heads);
        const kw = try std.math.mul(u32, dim, kv_heads);
        var buf: [96]u8 = undefined;
        const q = try loadDeviceWeight(cb, allocator, store, try std.fmt.bufPrint(&buf, "blk.{d}.attn_q.weight", .{layer}), &.{ qw, width });
        errdefer cb.free(q);
        const k = try loadDeviceWeight(cb, allocator, store, try std.fmt.bufPrint(&buf, "blk.{d}.attn_k.weight", .{layer}), &.{ kw, width });
        errdefer cb.free(k);
        const v = if (config.layerUsesSlidingAttention(layer)) try loadDeviceWeight(cb, allocator, store, try std.fmt.bufPrint(&buf, "blk.{d}.attn_v.weight", .{layer}), &.{ kw, width }) else null;
        errdefer if (v) |weight| cb.free(weight);
        const output = try loadDeviceWeight(cb, allocator, store, try std.fmt.bufPrint(&buf, "blk.{d}.attn_output.weight", .{layer}), &.{ width, qw });
        errdefer cb.free(output);
        const q_norm = try loadDeviceWeight(cb, allocator, store, try std.fmt.bufPrint(&buf, "blk.{d}.attn_q_norm.weight", .{layer}), &.{dim});
        errdefer cb.free(q_norm);
        const k_norm = try loadDeviceWeight(cb, allocator, store, try std.fmt.bufPrint(&buf, "blk.{d}.attn_k_norm.weight", .{layer}), &.{dim});
        return .{ .allocator = allocator, .q = q, .k = k, .v = v, .q_norm = q_norm, .k_norm = k_norm, .output = output, .hidden_size = width, .heads = heads, .kv_heads = kv_heads, .dim = dim, .rotary_dim = rotary_dim, .original_rope_theta = config.layerRopeTheta(layer), .frequency_dim = config.layerRopeFrequencyDim(layer), .sliding_window = if (config.layerUsesSlidingAttention(layer)) config.sliding_window else 0, .theta = config.layerRopeEffectiveTheta(layer), .epsilon = config.norm_eps };
    }

    pub fn deinit(self: DecoderAttentionWeights, cb: *const ops.ComputeBackend) void {
        cb.free(self.k_norm);
        cb.free(self.q_norm);
        cb.free(self.output);
        if (self.v) |weight| cb.free(weight);
        cb.free(self.k);
        cb.free(self.q);
    }

    fn makeRotaryTables(self: DecoderAttentionWeights, cb: *const ops.ComputeBackend, rows: usize, offset: usize) !RotaryTables {
        // The reference stores cos/sin, each product, and the sum in BF16.
        // Global attention pairs the two physical head halves even when
        // only their leading quarter uses nonzero frequencies.
        const half = self.dim / 2;
        const table_size = try std.math.mul(usize, rows, self.dim);
        const cos = try self.allocator.alloc(f32, table_size);
        defer self.allocator.free(cos);
        const sin = try self.allocator.alloc(f32, table_size);
        defer self.allocator.free(sin);
        const round = @import("antfly_tile").fexpr.roundBf16Value;
        const cuda_source = arithmetic.cudaActive(cb);
        const source_rotary = cuda_source or mps_reference.active();
        const registered = if (source_rotary)
            @import("diffusion_gemma_rotary.zig").registeredFrequencies(self.original_rope_theta, self.frequency_dim, self.rotary_dim)
        else
            null;
        for (0..half) |lane| {
            const inv_freq: f32 = if (lane >= self.rotary_dim / 2)
                0
            else if (registered) |words|
                @bitCast(words[lane])
            else if (source_rotary)
                1 / @as(f32, @floatCast(std.math.pow(f64, self.original_rope_theta, @as(f64, @floatFromInt(2 * lane)) / @as(f64, @floatFromInt(self.frequency_dim)))))
            else
                1 / std.math.pow(f32, self.theta, @as(f32, @floatFromInt(2 * lane)) / @as(f32, @floatFromInt(self.rotary_dim)));
            for (0..rows) |row| {
                const angle = @as(f32, @floatFromInt(try std.math.add(usize, offset, row))) * inv_freq;
                const lo = row * self.dim + lane;
                cos[lo] = round(@cos(angle));
                cos[lo + half] = cos[lo];
                sin[lo + half] = round(@sin(angle));
                sin[lo] = -sin[lo + half];
            }
        }
        const shape = [_]i32{ @intCast(rows), @intCast(self.dim) };
        const cos_tensor = try cb.fromFloat32Shape(cos, &shape);
        errdefer cb.free(cos_tensor);
        return .{ .cos = cos_tensor, .sin = try cb.fromFloat32Shape(sin, &shape) };
    }

    fn normalizedRotary(self: DecoderAttentionWeights, cb: *const ops.ComputeBackend, input: CT, norm: CT, rows: usize, heads: usize, offset: usize) !CT {
        const width = heads * self.dim;
        const lanes = try cb.primReshape(input, &.{ @intCast(rows * heads), self.dim });
        defer cb.free(lanes);
        const scaled = try publishNormBf16(cb, try arithmetic.rmsNorm(cb, lanes, norm, self.dim, self.epsilon));
        defer cb.free(scaled);
        const tables = if (self.pass_rotary) |cache| try cache.get(cb, self, rows, offset) else try self.makeRotaryTables(cb, rows, offset);
        defer if (self.pass_rotary == null) tables.deinit(cb);
        if (@import("build_options").enable_cuda and arithmetic.cudaActive(cb) and arithmetic.residentOption("ANTFLY_DIFFUSIONGEMMA_CUDA_FUSED_ROTARY_PRODUCTS")) {
            if (try @import("../ops/cuda/cuda_compute.zig").rotaryTableProducts(cb, scaled, tables.cos, tables.sin, rows, heads, self.dim)) |out| return out;
        }
        const half = self.dim / 2;
        const table_shape = [_]i64{ @intCast(rows), self.dim };
        const shape = [_]i64{ @intCast(rows), @intCast(heads), self.dim };
        const lower = try cb.sliceLastDim(scaled, 0, half);
        defer cb.free(lower);
        const upper = try cb.sliceLastDim(scaled, half, self.dim);
        defer cb.free(upper);
        const swapped = try cb.concat(upper, lower, rows * heads, half, half);
        defer cb.free(swapped);
        var products: [2]CT = undefined;
        var count: usize = 0;
        defer for (products[0..count]) |t| cb.free(t);
        for ([_]CT{ tables.cos, tables.sin }, [_]CT{ scaled, swapped }) |coefficients, input_lanes| {
            const repeated = try cb.primBroadcastInDim(coefficients, &shape, &.{ 0, 2 }, &table_shape);
            defer cb.free(repeated);
            const values = try cb.primReshape(input_lanes, &shape);
            defer cb.free(values);
            products[count] = try publishBf16(cb, try cb.multiply(values, repeated));
            count += 1;
        }
        const output = try publishBf16(cb, try cb.add(products[0], products[1]));
        defer cb.free(output);
        return cb.primReshape(output, &.{ @intCast(rows), @intCast(width) });
    }

    /// Positions start at the absolute encoder length, including when a
    /// sliding cache retains fewer prefix rows than the encoder consumed.
    pub fn forward(self: DecoderAttentionWeights, cb: *const ops.ComputeBackend, hidden: CT, prefix: ?LayerKv, position_offset: usize) !CT {
        const query = try self.projectQuery(cb, hidden, position_offset);
        defer cb.free(query);
        const canvas = try self.projectKv(cb, hidden, position_offset);
        defer canvas.deinit(cb);
        return decoderAttentionProjected(cb, query, prefix, canvas, self.output);
    }

    // Exercise the checkpoint's BF16 Q/K/V source GEMM in the full native
    // refinement fixture before changing the default numerical policy.
    fn projectQkv(cb: *const ops.ComputeBackend, hidden: CT, weight: CT, rows: usize, width: usize, columns: usize) !CT {
        if (comptime @import("builtin").is_test) {
            if (cb.kind() == .cuda and @import("antfly_platform").env.getenvBoolDefault("ANTFLY_DIFFUSIONGEMMA_TEST_BF16_QKV", false)) {
                return (try cb.tryBf16SourceOperation(&.{ .linear = .{
                    .input = hidden,
                    .weight = weight,
                    .rows = rows,
                    .width = width,
                    .columns = columns,
                } })) orelse error.SourceArithmeticUnavailable;
            }
        }
        return linearPublishedBf16(cb, hidden, weight, rows, width, columns);
    }

    fn projectQuery(self: DecoderAttentionWeights, cb: *const ops.ComputeBackend, hidden: CT, position_offset: usize) !CT {
        const shape = (try cb.tensorShapeFixed(2, hidden)) orelse return error.InvalidShape;
        if (shape[0] <= 0 or shape[1] != self.hidden_size) return error.InvalidShape;
        const rows: usize = @intCast(shape[0]);
        const q_raw = try projectQkv(cb, hidden, self.q, rows, self.hidden_size, self.heads * self.dim);
        defer cb.free(q_raw);
        const q_rot = try self.normalizedRotary(cb, q_raw, self.q_norm, rows, self.heads, position_offset);
        defer cb.free(q_rot);
        return headMajor(cb, q_rot, rows, self.heads, self.dim);
    }

    /// Both encoder and decoder use the shared K/V matrices and key rotary layout.
    pub fn projectKv(self: DecoderAttentionWeights, cb: *const ops.ComputeBackend, hidden: CT, position_offset: usize) !LayerKv {
        const shape = (try cb.tensorShapeFixed(2, hidden)) orelse return error.InvalidShape;
        if (shape[0] <= 0 or shape[1] != self.hidden_size) return error.InvalidShape;
        const rows: usize = @intCast(shape[0]);
        const k_raw = try projectQkv(cb, hidden, self.k, rows, self.hidden_size, self.kv_heads * self.dim);
        defer cb.free(k_raw);
        const k_rot = try self.normalizedRotary(cb, k_raw, self.k_norm, rows, self.kv_heads, position_offset);
        defer cb.free(k_rot);
        // Global layers use the raw key projection as their value input.
        const v_raw = if (self.v) |weight| try projectQkv(cb, hidden, weight, rows, self.hidden_size, self.kv_heads * self.dim) else k_raw;
        defer if (self.v != null) cb.free(v_raw);
        const v_heads = try cb.primReshape(v_raw, &.{ @intCast(rows * self.kv_heads), self.dim });
        defer cb.free(v_heads);
        const v_norm = try publishNormBf16(cb, (try arithmetic.rmsNormBare(cb, v_heads, self.dim, self.epsilon)) orelse return error.UnsupportedBackendOp);
        defer cb.free(v_norm);
        const key = try headMajor(cb, k_rot, rows, self.kv_heads, self.dim);
        errdefer cb.free(key);
        const value = try headMajor(cb, v_norm, rows, self.kv_heads, self.dim);
        return .{ .key = key, .value = value };
    }
};

/// Project committed encoder rows at their absolute positions. Refinement only
/// borrows the retained prefix. A failed append leaves the cache untouched.
pub const EncoderLayerCache = struct {
    prefix: ?LayerKv = null,
    positions: usize = 0,

    pub fn deinit(self: *EncoderLayerCache, cb: *const ops.ComputeBackend) void {
        if (self.prefix) |prefix| prefix.deinit(cb);
        self.* = .{};
    }

    pub fn append(self: *EncoderLayerCache, cb: *const ops.ComputeBackend, weights: DecoderAttentionWeights, encoder_hidden: CT) !void {
        const rows = (try cb.tensorShapeFixed(2, encoder_hidden)) orelse return error.InvalidShape;
        const current = try weights.projectKv(cb, encoder_hidden, self.positions);
        const joined = try self.joinOwned(cb, current);
        try self.retainJoined(cb, weights.sliding_window, joined, @intCast(rows[0]));
    }

    /// Causal text prefill and finalized text blocks share the encoder weights.
    /// Commit KV only after the output projection succeeds.
    pub fn forwardText(self: *EncoderLayerCache, cb: *const ops.ComputeBackend, allocator: std.mem.Allocator, weights: DecoderAttentionWeights, hidden: CT) !CT {
        const pending = try self.prepareText(cb, allocator, weights, hidden, .{});
        errdefer cb.free(pending.output);
        try self.retainJoined(cb, weights.sliding_window, pending.joined, pending.added);
        return pending.output;
    }

    const Pending = struct { output: CT, joined: LayerKv, added: usize };

    fn prepareText(self: *const EncoderLayerCache, cb: *const ops.ComputeBackend, allocator: std.mem.Allocator, weights: DecoderAttentionWeights, hidden: CT, vision: VisionSpans) !Pending {
        const rows = (try cb.tensorShapeFixed(2, hidden)) orelse return error.InvalidShape;
        const query = try weights.projectQuery(cb, hidden, self.positions);
        defer cb.free(query);
        const current = try weights.projectKv(cb, hidden, self.positions);
        const joined = try self.joinOwned(cb, current);
        errdefer joined.deinit(cb);
        const mixed = try attendJoined(cb, query, joined.key, joined.value, .{ .allocator = allocator, .window = weights.sliding_window, .vision = vision });
        defer cb.free(mixed);
        return .{ .output = try projectAttentionOutput(cb, query, mixed, weights.output), .joined = joined, .added = @intCast(rows[0]) };
    }

    fn joinOwned(self: *const EncoderLayerCache, cb: *const ops.ComputeBackend, current: LayerKv) !LayerKv {
        const prior = self.prefix orelse return current;
        defer current.deinit(cb);
        return prior.joined(cb, current);
    }

    fn retainJoined(self: *EncoderLayerCache, cb: *const ops.ComputeBackend, window: u32, joined: LayerKv, added_rows: usize) !void {
        var next = joined;
        errdefer next.deinit(cb);
        const positions = try std.math.add(usize, self.positions, added_rows);
        if (window != 0) {
            const keep: i64 = window - 1;
            if (keep == 0) return error.InvalidCheckpoint;
            if ((try next.shape(cb))[1] > keep) {
                const trimmed = try next.suffix(cb, keep);
                next.deinit(cb);
                next = trimmed;
            }
        }
        if (self.prefix) |prior| prior.deinit(cb);
        self.prefix = next;
        self.positions = positions;
    }
};

pub const Layer = struct {
    input_norm: CT,
    attention: DecoderAttentionWeights,
    ffn: LayerFeedForward,
    moe: RoutedExperts,

    pub fn loadGguf(cb: *const ops.ComputeBackend, allocator: std.mem.Allocator, store: stores.TensorStore, cfg: GptConfig, layer: usize) !Layer {
        var name: [64]u8 = undefined;
        const norm = try loadDeviceWeight(cb, allocator, store, try std.fmt.bufPrint(&name, "blk.{d}.attn_norm.weight", .{layer}), &.{cfg.hidden_size});
        errdefer cb.free(norm);
        const attention = try DecoderAttentionWeights.loadGguf(cb, allocator, store, cfg, layer);
        errdefer attention.deinit(cb);
        const ffn = try LayerFeedForward.loadGguf(cb, allocator, store, cfg, layer);
        errdefer ffn.deinit(cb);
        return .{ .input_norm = norm, .attention = attention, .ffn = ffn, .moe = try RoutedExperts.loadGguf(cb, allocator, store, cfg, layer) };
    }

    pub fn deinit(self: Layer, cb: *const ops.ComputeBackend) void {
        self.moe.deinit(cb);
        self.ffn.deinit(cb);
        self.attention.deinit(cb);
        cb.free(self.input_norm);
    }

    fn afterAttention(self: Layer, cb: *const ops.ComputeBackend, input: CT, attention: CT, side: LayerFeedForward.Side, control: ?*const Control) !CT {
        const residual = try self.ffn.attentionResidual(cb, input, attention);
        defer cb.free(residual);
        const logits = try self.ffn.routerLogits(cb, residual);
        defer cb.free(logits);
        const routes = try self.ffn.selectRoutes(cb, logits);
        defer self.ffn.allocator.free(routes.expert_ids);
        defer self.ffn.allocator.free(routes.route_weights);
        const routed = try self.moe.forward(cb, self.ffn.allocator, residual, routes, control);
        defer cb.free(routed);
        const shared = try self.ffn.sharedBranch(cb, residual);
        defer cb.free(shared);
        if (comptime @import("builtin").is_test) {
            // Compare the first divergent layer with capture_layer_modules, using
            // the original batch geometry and the actual encoder prefix cache.
            if (@import("antfly_platform").env.getenv("ANTFLY_DIFFUSIONGEMMA_TEST_CAPTURE_LAYER")) |selected| {
                if (self.ffn.layer == try std.fmt.parseInt(usize, selected, 10)) {
                    for ([_]CT{ input, attention, residual, logits, shared, routed }, [_][]const u8{ "input", "attention", "residual", "router_logits", "shared_output", "routed_output" }) |value, name| {
                        try captureRefinementTensor(cb, value, side, self.ffn.layer, name);
                    }
                }
            }
        }
        const result = try self.ffn.finish(cb, residual, shared, routed, side);
        defer cb.free(result);
        return roundBf16(cb, result);
    }

    pub fn forward(self: Layer, cb: *const ops.ComputeBackend, input: CT, cache: *EncoderLayerCache, side: LayerFeedForward.Side, control: ?*const Control) !CT {
        return self.forwardWithVision(cb, input, cache, side, control, .{});
    }

    fn forwardWithVision(self: Layer, cb: *const ops.ComputeBackend, input: CT, cache: *EncoderLayerCache, side: LayerFeedForward.Side, control: ?*const Control, vision: VisionSpans) !CT {
        if (control) |c| try c.check();
        const hidden = try publishNormBf16(cb, try arithmetic.rmsNorm(cb, input, self.input_norm, self.ffn.width, self.ffn.epsilon));
        defer cb.free(hidden);
        if (side == .decoder) {
            const attention = try self.attention.forward(cb, hidden, cache.prefix, cache.positions);
            defer cb.free(attention);
            return self.afterAttention(cb, input, attention, side, control);
        }
        const pending = try cache.prepareText(cb, self.ffn.allocator, self.attention, hidden, vision);
        defer cb.free(pending.output);
        const output = self.afterAttention(cb, input, pending.output, side, control) catch |err| {
            pending.joined.deinit(cb);
            return err;
        };
        errdefer cb.free(output);
        try cache.retainJoined(cb, self.attention.sliding_window, pending.joined, pending.added);
        return output;
    }
};

fn headMajor(cb: *const ops.ComputeBackend, tensor: CT, rows: usize, heads: u32, dim: u32) !CT {
    const shape = [_]i64{ @intCast(rows), heads, dim };
    const view = try cb.primReshape(tensor, &shape);
    defer cb.free(view);
    return cb.primTranspose(view, &.{ 1, 0, 2 }, &shape);
}

/// A refinement reads the encoder prefix without extending it. Each decoder
/// layer appends its current canvas projections only to temporary operands.
pub fn decoderAttention(cb: *const ops.ComputeBackend, query: CT, prefix: ?LayerKv, canvas: LayerKv) !CT {
    const current = try canvas.shape(cb);
    const q = (try cb.tensorShapeFixed(3, query)) orelse return error.InvalidShape;
    if (q[1] != current[1]) return error.InvalidShape;
    if (try flashCanvasAttention(cb, query, prefix, canvas)) |mixed| return mixed;
    const cached = prefix orelse return attendJoined(cb, query, canvas.key, canvas.value, null);
    const operands = try cached.joined(cb, canvas);
    defer operands.deinit(cb);
    return attendJoined(cb, query, operands.key, operands.value, null);
}

/// A refinement's canvas rows see the whole prefix and every canvas key.
/// On CUDA they attend through the grouped flash kernels (widths 256 and
/// 512), reading the cached prefix and the canvas as two spans with no
/// concatenation, instead of materializing `rows x keys` scores per head; the scores
/// and probabilities stay F32 inside the kernel (the probabilities enter the
/// value product as F16), and the output is published at the same BF16
/// boundary as the materialized product.
/// `ANTFLY_DIFFUSIONGEMMA_CUDA_FLASH_CANVAS_ATTENTION=0` keeps the
/// materialized path.
fn flashCanvasAttention(cb: *const ops.ComputeBackend, query: CT, prefix: ?LayerKv, canvas: LayerKv) !?CT {
    if (comptime !@import("build_options").enable_cuda) return null;
    if (cb.kind() != .cuda or !@import("antfly_platform").env.getenvBoolDefault("ANTFLY_DIFFUSIONGEMMA_CUDA_FLASH_CANVAS_ATTENTION", true)) return null;
    var keys: [2]CT = undefined;
    var values: [2]CT = undefined;
    var count: usize = 0;
    if (prefix) |cached| {
        keys[0] = cached.key;
        values[0] = cached.value;
        count = 1;
    }
    keys[count] = canvas.key;
    values[count] = canvas.value;
    count += 1;
    // DiffusionGemma sets the QK scale to one for both attention types.
    const mixed = (try headMajorAttention(cb, query, keys[0..count], values[0..count], false, 0, &.{})) orelse return null;
    return try publishBf16(cb, mixed);
}

/// Return token-major hidden states ready for the decoder's post-attention norm.
pub fn decoderAttentionProjected(cb: *const ops.ComputeBackend, query: CT, prefix: ?LayerKv, canvas: LayerKv, output_weight: CT) !CT {
    const mixed = try decoderAttention(cb, query, prefix, canvas);
    defer cb.free(mixed);
    return projectAttentionOutput(cb, query, mixed, output_weight);
}

fn projectAttentionOutput(cb: *const ops.ComputeBackend, query: CT, mixed: CT, output_weight: CT) !CT {
    const query_shape = (try cb.tensorShapeFixed(3, query)) orelse return error.InvalidShape;
    const weight_shape = (try cb.tensorShapeFixed(2, output_weight)) orelse return error.InvalidShape;
    if (query_shape[0] <= 0 or query_shape[1] <= 0 or query_shape[2] <= 0 or weight_shape[0] <= 0) return error.InvalidShape;
    const width = try std.math.mul(i64, query_shape[0], query_shape[2]);
    if (width != weight_shape[1]) return error.InvalidShape;
    const flat = try cb.primReshape(mixed, &.{ query_shape[1], width });
    defer cb.free(flat);
    return linearPublishedBf16(cb, flat, output_weight, @intCast(query_shape[1]), @intCast(width), @intCast(weight_shape[0]));
}

pub const VisionPrompt = struct {
    start_id: i64,
    soft_id: i64,
    end_id: i64,
    rows: @import("../execution/decoder_prefill.zig").ProjectedInputRows,

    pub fn offsets(self: VisionPrompt, allocator: std.mem.Allocator, ids: []const i64) ![]usize {
        const starts = try allocator.alloc(usize, self.rows.rows_per_item.len);
        errdefer allocator.free(starts);
        var cursor: usize = 0;
        for (starts, self.rows.rows_per_item) |*offset, count| {
            if (count == 0) return error.ImagePlaceholderCountMismatch;
            const begin = std.mem.indexOfScalarPos(i64, ids, cursor, self.soft_id) orelse return error.ImagePlaceholderCountMismatch;
            if (begin == 0 or count >= ids.len - begin or ids[begin - 1] != self.start_id or ids[begin + count] != self.end_id) return error.ImagePlaceholderCountMismatch;
            for (ids[begin..][0..count]) |id| if (id != self.soft_id) return error.ImagePlaceholderCountMismatch;
            offset.* = begin;
            cursor = begin + count;
        }
        if (std.mem.indexOfScalarPos(i64, ids, cursor, self.soft_id) != null) return error.ImagePlaceholderCountMismatch;
        return starts;
    }
};

const VisionSpans = struct {
    starts: []const usize = &.{},
    counts: []const usize = &.{},

    fn allowImagePeers(self: VisionSpans, row: []f32, query: usize) void {
        for (self.starts, self.counts) |start, count| {
            if (query >= start and query - start < count) {
                @memset(row[start..][0..count], 0);
                return;
            }
        }
    }
};

const CausalTextMask = struct {
    vision: VisionSpans = .{},
    allocator: std.mem.Allocator,
    window: u32,

    fn apply(self: CausalTextMask, cb: *const ops.ComputeBackend, scores: CT, heads: i64, rows: i64, keys: i64) !CT {
        const shape = [_]i64{ heads, rows, keys };
        const bias = try self.allocator.alloc(f32, @intCast(try std.math.mul(i64, rows, keys)));
        defer self.allocator.free(bias);
        for (0..@intCast(rows)) |r| {
            const end = @as(usize, @intCast(keys - rows)) + r + 1;
            const start = if (self.window == 0) 0 else end -| self.window;
            const row = bias[r * @as(usize, @intCast(keys)) ..][0..@intCast(keys)];
            @memset(row[0..start], -std.math.inf(f32));
            @memset(row[start..end], 0);
            @memset(row[end..], -std.math.inf(f32));
            self.vision.allowImagePeers(row, end - 1);
        }
        const mask = try cb.ensureDeviceResidentOwned(try cb.fromFloat32Shape(bias, &.{ @intCast(rows), @intCast(keys) }));
        defer cb.free(mask);
        const expanded = try cb.primBroadcastInDim(mask, &shape, &.{ 1, 2 }, shape[1..]);
        defer cb.free(expanded);
        const view = try cb.primReshape(scores, &shape);
        defer cb.free(view);
        const masked = try cb.add(view, expanded);
        defer cb.free(masked);
        return cb.primReshape(masked, &(try cb.tensorShapeFixed(3, scores)).?);
    }
};

pub fn cudaBf16AttentionEnabled() bool {
    if (arithmetic.cudaEnabled()) return true;
    const selected = @import("antfly_platform").env.getenv("ANTFLY_DIFFUSIONGEMMA_CUDA_BF16_ATTENTION") orelse return false;
    return std.mem.eql(u8, selected, "1");
}

fn attentionProduct(cb: *const ops.ComputeBackend, lhs: CT, rhs: CT, q: [3]i64, k: [3]i64, values: bool) !CT {
    if (cb.kind() != .cuda or !cudaBf16AttentionEnabled()) return mps_reference.attentionDot(cb, lhs, rhs, q, k, values);
    // Within a KV head, query heads occupy consecutive row blocks. A grouped
    // GEMM can consume that existing layout for both QK and probability × V.
    if (@import("antfly_platform").env.getenvBoolDefault("ANTFLY_DIFFUSIONGEMMA_CUDA_GROUPED_KV_GEMM", arithmetic.qualifiedGroupedSource(cb))) {
        return (try cb.tryBf16SourceOperation(&.{ .batched_matmul = .{ .lhs = lhs, .rhs = rhs, .transpose_rhs = !values } })) orelse error.SourceArithmeticUnavailable;
    }
    const groups = @divExact(q[0], k[0]);
    const lhs_dims = [3]i64{ q[0], q[1], if (values) k[1] else k[2] };
    const heads = try cb.primReshape(lhs, &lhs_dims);
    defer cb.free(heads);
    if (@import("antfly_platform").env.getenvBool("ANTFLY_DIFFUSIONGEMMA_TRACE_PHASES"))
        std.log.info("diffusion_broadcast caller=grouped_kv heads={d} keys={d} dim={d}", .{ q[0], k[1], k[2] });
    const repeated = try cb.primBroadcastInDim(rhs, &.{ k[0], groups, k[1], k[2] }, &.{ 0, 2, 3 }, &k);
    defer cb.free(repeated);
    const rhs_dims = [3]i64{ q[0], k[1], k[2] };
    const full = try cb.primReshape(repeated, &rhs_dims);
    defer cb.free(full);
    const product = (try cb.tryBf16SourceOperation(&.{ .batched_matmul = .{ .lhs = heads, .rhs = full, .transpose_rhs = !values } })) orelse return error.SourceArithmeticUnavailable;
    defer cb.free(product);
    return cb.primReshape(product, &.{ k[0], groups * q[1], if (values) k[2] else k[1] });
}

/// Bytes the materialized attention of one query block may hold: F32
/// scores, the broadcast mask and the masked copy, the probabilities and
/// their BF16 copies, about 24 bytes a score in all.
pub const attention_block_bytes: usize = 4 << 30;
const attention_bytes_per_score: usize = 24;

/// Query rows of one materialized attention block over `keys` keys. A
/// long prompt's prefill attends block by block, so its score planes are
/// bounded by `attention_block_bytes` rather than growing with the square of
/// the prompt.
pub fn attentionBlockRows(heads: usize, rows: usize, keys: usize) usize {
    const budget = if (@import("builtin").is_test) test_attention_block_bytes orelse attention_block_bytes else attention_block_bytes;
    const per_row = @max(1, heads *| keys *| attention_bytes_per_score);
    return @max(1, @min(rows, budget / per_row));
}

threadlocal var test_attention_block_bytes: ?usize = null;

test "DiffusionGemma blocked attention matches one block bit for bit" {
    try built_architectures.skipUnless(.diffusion_gemma);
    if (comptime !@import("build_options").enable_cuda) return error.SkipZigTest;
    const a = std.testing.allocator;
    var compute = @import("../ops/cuda/cuda_compute.zig").CudaCompute.testing.init(a) catch return error.SkipZigTest;
    defer compute.deinit();
    const cb = &compute.computeBackend();
    var prng = std.Random.DefaultPrng.init(7);
    const random = prng.random();
    const heads = 4;
    const kv_heads = 2;
    const dim = 8;
    const rows = 37;
    defer test_attention_block_bytes = null;
    for ([_]bool{ false, true }) |resident| {
        const previous = arithmetic.setResidentText(resident);
        defer _ = arithmetic.setResidentText(previous);
        if (resident) try @import("../ops/cuda/cuda_compute.zig").prepareBf16SourceOperations(cb);
        // A fresh prompt, a prompt after a prefix, and canvas rows over a prefix.
        for ([_]usize{ rows, rows + 23, rows + 23 }, [_]?u32{ 0, 5, null }) |keys, window| {
            const q_values = try a.alloc(f32, heads * rows * dim);
            defer a.free(q_values);
            const k_values = try a.alloc(f32, kv_heads * keys * dim);
            defer a.free(k_values);
            const v_values = try a.alloc(f32, kv_heads * keys * dim);
            defer a.free(v_values);
            for ([_][]f32{ q_values, k_values, v_values }) |values| {
                for (values) |*x| x.* = random.floatNorm(f32);
            }
            const query = try cb.ensureDeviceResidentOwned(try cb.fromFloat32Shape(q_values, &.{ heads, rows, dim }));
            defer cb.free(query);
            const key = try cb.ensureDeviceResidentOwned(try cb.fromFloat32Shape(k_values, &.{ kv_heads, @intCast(keys), dim }));
            defer cb.free(key);
            const value = try cb.ensureDeviceResidentOwned(try cb.fromFloat32Shape(v_values, &.{ kv_heads, @intCast(keys), dim }));
            defer cb.free(value);
            const mask: ?CausalTextMask = if (window) |w| .{ .allocator = a, .window = w } else null;
            test_attention_block_bytes = std.math.maxInt(usize);
            const whole = try attendJoined(cb, query, key, value, mask);
            defer cb.free(whole);
            // Six rows a block: the last block is partial.
            test_attention_block_bytes = 6 * heads * keys * attention_bytes_per_score;
            try std.testing.expectEqual(@as(usize, 6), attentionBlockRows(heads, rows, keys));
            const blocked = try attendJoined(cb, query, key, value, mask);
            defer cb.free(blocked);
            const expected = try cb.toFloat32(whole, a);
            defer a.free(expected);
            const actual = try cb.toFloat32(blocked, a);
            defer a.free(actual);
            try std.testing.expectEqualSlices(f32, expected, actual);
        }
    }
}

/// Each query row's scores, mask, softmax and rounding are those of the
/// unblocked computation: a block takes exactly the keys its rows can see
/// (`CausalTextMask` places a row's visible end at `keys - rows + row`), so
/// it changes the extent of each GEMM and never its reduction. Image spans
/// may look ahead of a row and keep one block.
/// Prompt rows of a text prompt from which causal attention streams through
/// the CUDA flash prefill kernels rather than materializing its scores. The
/// kernels serve 512-row packets and up; shorter prompts keep the
/// materialized path, whose cost there is small.
pub const flash_text_attention_min_rows: usize = 512;

/// A text prompt's causal attention through the paged F16 flash kernels of
/// the sixteen-query-head Gemma 4 geometry (width 256 with eight KV heads and
/// a 1,024-key window, width 512 with two KV heads and none). The scores and
/// probabilities stay F32 inside the kernel, so they are not the
/// materialized path's: the output is published at the same BF16 boundary.
/// `ANTFLY_DIFFUSIONGEMMA_CUDA_FLASH_TEXT_ATTENTION=0` keeps the
/// materialized path.
fn flashTextAttention(cb: *const ops.ComputeBackend, query: CT, key: CT, value: CT, window: u32) !?CT {
    if (comptime !@import("build_options").enable_cuda) return null;
    if (cb.kind() != .cuda or !@import("antfly_platform").env.getenvBoolDefault("ANTFLY_DIFFUSIONGEMMA_CUDA_FLASH_TEXT_ATTENTION", true)) return null;
    const q = (try cb.tensorShapeFixed(3, query)) orelse return error.InvalidShape;
    if (q[1] < flash_text_attention_min_rows) return null;
    // DiffusionGemma sets the QK scale to one for both attention types.
    const mixed = (try headMajorAttention(cb, query, &.{key}, &.{value}, true, window, &.{})) orelse return null;
    return try publishBf16(cb, mixed);
}

/// A media prompt's causal attention, its image (or frame) spans seeing
/// themselves both ways, through the grouped flash kernels with visible
/// spans instead of a materialized score plane: a row inside a span sees
/// the span's later keys. Every layer takes the spans, as the materialized
/// mask does; a span longer than a sliding window keeps the materialized
/// path (the kernels keep the window below a row, the mask does not).
/// `ANTFLY_DIFFUSIONGEMMA_CUDA_FLASH_MEDIA_ATTENTION=0` keeps it always.
fn flashMediaAttention(cb: *const ops.ComputeBackend, allocator: std.mem.Allocator, query: CT, key: CT, value: CT, mask: CausalTextMask) !?CT {
    if (comptime !@import("build_options").enable_cuda) return null;
    if (cb.kind() != .cuda or !@import("antfly_platform").env.getenvBoolDefault("ANTFLY_DIFFUSIONGEMMA_CUDA_FLASH_MEDIA_ATTENTION", true)) return null;
    const spans = try allocator.alloc([2]u32, mask.vision.starts.len);
    defer allocator.free(spans);
    for (spans, mask.vision.starts, mask.vision.counts) |*span, start, count| span.* = .{ std.math.cast(u32, start) orelse return null, std.math.cast(u32, start + count) orelse return null };
    const mixed = (try headMajorAttention(cb, query, &.{key}, &.{value}, true, mask.window, spans)) orelse return null;
    return try publishBf16(cb, mixed);
}

/// Head-major attention through the backend's grouped attention op, scale
/// one (DiffusionGemma's QK scale for both attention types).
fn headMajorAttention(cb: *const ops.ComputeBackend, query: CT, keys: []const CT, values: []const CT, causal: bool, window: usize, spans: []const [2]u32) !?CT {
    const q = (try cb.tensorShapeFixed(3, query)) orelse return error.InvalidShape;
    const k = (try cb.tensorShapeFixed(3, keys[0])) orelse return error.InvalidShape;
    return cb.groupedAttention(&.{
        .query = query,
        .keys = keys,
        .values = values,
        .rows = @intCast(q[1]),
        .heads = @intCast(q[0]),
        .kv_heads = @intCast(k[0]),
        .dim = @intCast(q[2]),
        .causal = causal,
        .window = window,
        .spans = spans,
        .head_major_operands = true,
    });
}

fn attendJoined(cb: *const ops.ComputeBackend, query: CT, key: CT, value: CT, causal: ?CausalTextMask) !CT {
    const q = (try cb.tensorShapeFixed(3, query)) orelse return error.InvalidShape;
    const k = (try cb.tensorShapeFixed(3, key)) orelse return error.InvalidShape;
    const v = (try cb.tensorShapeFixed(3, value)) orelse return error.InvalidShape;
    if (!std.mem.eql(i64, &k, &v) or q[0] <= 0 or q[1] <= 0 or q[2] <= 0 or
        k[0] <= 0 or @mod(q[0], k[0]) != 0 or k[1] < q[1] or k[2] != q[2]) return error.InvalidShape;
    const rows: usize = @intCast(q[1]);
    const keys: usize = @intCast(k[1]);
    const vision = if (causal) |mask| mask.vision.starts.len != 0 else false;
    if (causal) |mask| if (!vision) if (try flashTextAttention(cb, query, key, value, mask.window)) |flash| return flash;
    if (causal) |mask| if (vision) if (try flashMediaAttention(cb, mask.allocator, query, key, value, mask)) |flash| return flash;
    const block = attentionBlockRows(@intCast(q[0]), rows, keys);
    if (block >= rows or vision or cb.vtable.copyRows2D == null) return attendRows(cb, query, key, value, causal);
    const width: usize = @intCast(q[0] * q[2]);
    const output = (try cb.allocUninitF32Shape(&.{ @intCast(rows), @intCast(width) })) orelse return error.UnsupportedBackendOp;
    errdefer cb.free(output);
    const stride = [3]i64{ 1, 1, 1 };
    var first: usize = 0;
    while (first < rows) : (first += block) {
        const count = @min(block, rows - first);
        // Causal rows see keys up to their own position; the window keeps
        // the last `window` of them. Cross attention rows see every key.
        const end = if (causal != null) keys - rows + first + count else keys;
        const start = if (causal) |mask| (if (mask.window == 0) 0 else (keys - rows + first + 1) -| mask.window) else 0;
        const q_block = try cb.primSlice(query, &.{ 0, @intCast(first), 0 }, &.{ q[0], @intCast(first + count), q[2] }, &stride, &q);
        defer cb.free(q_block);
        const k_block = try cb.primSlice(key, &.{ 0, @intCast(start), 0 }, &.{ k[0], @intCast(end), k[2] }, &stride, &k);
        defer cb.free(k_block);
        const v_block = try cb.primSlice(value, &.{ 0, @intCast(start), 0 }, &.{ v[0], @intCast(end), v[2] }, &stride, &v);
        defer cb.free(v_block);
        const part = try attendRows(cb, q_block, k_block, v_block, causal);
        defer cb.free(part);
        const flat = try cb.primReshape(part, &.{ @intCast(count), @intCast(width) });
        defer cb.free(flat);
        if (!try cb.copyRows2D(std.heap.page_allocator, output, first, flat, 0, count, width)) return error.UnsupportedBackendOp;
    }
    const shaped = try cb.primReshape(output, &.{ q[1], q[0], q[2] });
    cb.free(output);
    return shaped;
}

fn attendRows(cb: *const ops.ComputeBackend, query: CT, key: CT, value: CT, causal: ?CausalTextMask) !CT {
    const q = (try cb.tensorShapeFixed(3, query)) orelse return error.InvalidShape;
    const k = (try cb.tensorShapeFixed(3, key)) orelse return error.InvalidShape;
    const v = (try cb.tensorShapeFixed(3, value)) orelse return error.InvalidShape;
    const key_count = std.math.cast(u32, k[1]) orelse return error.InvalidShape;
    // Adjacent query heads share one KV head. Fold them into the matrix rows
    // so neither the prefix nor the canvas KV is repeated across query heads.
    const group_rows = try std.math.mul(i64, @divExact(q[0], k[0]), q[1]);
    const grouped_shape = [_]i64{ k[0], group_rows, q[2] };
    const grouped = try cb.primReshape(query, &grouped_shape);
    defer cb.free(grouped);
    // DiffusionGemma sets the QK scale to one for both attention types.
    const scores = try attentionProduct(cb, grouped, key, q, k, false);
    defer cb.free(scores);
    const masked = if (causal) |mask| try mask.apply(cb, scores, q[0], q[1], k[1]) else scores;
    defer if (causal != null) cb.free(masked);
    const weights = try attentionProbabilities(cb, masked, key_count, q[0], q[1]);
    defer cb.free(weights);
    const mixed = try attentionProduct(cb, weights, value, q, v, true);
    defer cb.free(mixed);
    const heads = try cb.primReshape(mixed, &q);
    defer cb.free(heads);
    return cb.primTranspose(heads, &.{ 1, 0, 2 }, &q);
}

fn attentionProbabilities(cb: *const ops.ComputeBackend, scores: CT, width: u32, heads: i64, rows: i64) !CT {
    const probabilities = if (@import("build_options").enable_cuda and cb.kind() == .cuda and width <= 1024 and
        (arithmetic.cudaEnabled() or @import("antfly_platform").env.getenvBool("ANTFLY_DIFFUSIONGEMMA_CUDA_WARP_ATTENTION_SOFTMAX")))
        try @import("../ops/cuda/cuda_compute.zig").persistentRowSoftmaxF32(cb, scores, width)
    else
        try mps_reference.softmax(cb, scores, width, heads, rows);
    return publishBf16(cb, probabilities);
}

fn fixtureTensor(reader: anytype, cb: *const ops.ComputeBackend, name: []const u8) !CT {
    var tensor = try reader.readTensor(name);
    defer tensor.deinit();
    if (tensor.dtype != .f32 or tensor.shape.len > 3) return error.InvalidFixture;
    var shape: [3]i32 = undefined;
    for (tensor.shape, 0..) |dim, i| shape[i] = std.math.cast(i32, dim) orelse return error.InvalidFixture;
    return cb.ensureDeviceResidentOwned(try cb.fromFloat32Shape(tensor.asFloat32(), shape[0..tensor.shape.len]));
}

fn compareCudaAttentionProducts(cb: *const ops.ComputeBackend, directory: []const u8) !void {
    if (cb.kind() != .cuda or !cudaBf16AttentionEnabled()) return error.SkipZigTest;
    const allocator = std.testing.allocator;
    for ([_][]const u8{ "encoder", "decoder" }) |side| {
        const path = try std.fmt.allocPrint(allocator, "{s}/{s}.safetensors", .{ directory, side });
        defer allocator.free(path);
        var reader = try @import("../models/safetensors.zig").MMapReader.openFileAbsolute(allocator, path);
        defer reader.deinit();
        const query = try fixtureTensor(&reader, cb, "attn_q");
        defer cb.free(query);
        const q = (try cb.tensorShapeFixed(3, query)).?;
        if ((arithmetic.cudaEnabled() or @import("antfly_platform").env.getenvBool("ANTFLY_DIFFUSIONGEMMA_CUDA_WARP_ATTENTION_SOFTMAX"))) {
            const scores = try fixtureTensor(&reader, cb, "masked_scores");
            defer cb.free(scores);
            const dims = (try cb.tensorShapeFixed(3, scores)).?;
            const probabilities = try attentionProbabilities(cb, scores, @intCast(dims[2]), dims[0], dims[1]);
            defer cb.free(probabilities);
            const observed = try cb.toFloat32(probabilities, allocator);
            defer allocator.free(observed);
            var expected = try reader.readTensor("attn_probs");
            defer expected.deinit();
            try std.testing.expectEqualSlices(f32, expected.asFloat32(), observed);
            std.debug.print("CUDA BF16 {s} probabilities exact {d}\n", .{ side, observed.len });
        }
        inline for (.{ false, true }) |values| {
            const lhs = if (values) try fixtureTensor(&reader, cb, "attn_probs") else query;
            defer if (values) cb.free(lhs);
            const rhs = try fixtureTensor(&reader, cb, if (values) "attn_v" else "attn_k");
            defer cb.free(rhs);
            const k = (try cb.tensorShapeFixed(3, rhs)).?;
            const actual = try attentionProduct(cb, lhs, rhs, q, k, values);
            defer cb.free(actual);
            const observed = try cb.toFloat32(actual, allocator);
            defer allocator.free(observed);
            var expected = try reader.readTensor(if (values) "attn_mixed" else "raw_scores");
            defer expected.deinit();
            try std.testing.expectEqualSlices(f32, expected.asFloat32(), observed);
            std.debug.print("CUDA BF16 {s} {s} exact {d}\n", .{ side, if (values) "values" else "scores", observed.len });
        }
    }
}

test "DiffusionGemma source CUDA BF16 batched attention products" {
    try built_architectures.skipUnless(.diffusion_gemma);
    const directory = @import("antfly_platform").env.getenv("ANTFLY_DIFFUSIONGEMMA_CUDA_ATTENTION_FIXTURES") orelse return error.SkipZigTest;
    try checkOnDevice(directory, compareCudaAttentionProducts);
}

fn compareFixture(cb: *const ops.ComputeBackend, path: []const u8) !void {
    const allocator = std.testing.allocator;
    var reader = try @import("../models/safetensors.zig").MMapReader.openFileAbsolute(allocator, path);
    defer reader.deinit();
    const pre_norm = try fixtureTensor(&reader, cb, "pre_norm.weight");
    defer cb.free(pre_norm);
    const gate = try fixtureTensor(&reader, cb, "gate_proj.weight");
    defer cb.free(gate);
    const up = try fixtureTensor(&reader, cb, "up_proj.weight");
    defer cb.free(up);
    const down = try fixtureTensor(&reader, cb, "down_proj.weight");
    defer cb.free(down);
    const layer = SelfConditioning{ .pre_norm = pre_norm, .gate = gate, .up = up, .down = down, .width = 2816, .intermediate = 2112, .epsilon = 1e-6 };
    try compareConditioningRows(cb, &reader, layer);
}

fn compareConditioningRows(cb: *const ops.ComputeBackend, reader: anytype, layer: SelfConditioning) !void {
    const allocator = std.testing.allocator;
    const signal = try fixtureTensor(reader, cb, "signal");
    defer cb.free(signal);
    inline for (.{ "first", "second" }, .{ false, true }) |label, conditioned| {
        const input = try fixtureTensor(reader, cb, label);
        defer cb.free(input);
        const result = try layer.forward(cb, input, if (conditioned) signal else null, 4);
        defer cb.free(result);
        const values = try cb.toFloat32(result, allocator);
        defer allocator.free(values);
        var expected = try reader.readTensor(label ++ "_expected");
        defer expected.deinit();
        try std.testing.expectEqual(expected.asFloat32().len, values.len);
        var max_error: f64 = 0;
        var err_squared: f64 = 0;
        var ref_squared: f64 = 0;
        for (values, expected.asFloat32()) |x, y| {
            const err = @as(f64, x) - y;
            try std.testing.expect(std.math.isFinite(err));
            max_error = @max(max_error, @abs(err));
            err_squared += err * err;
            ref_squared += @as(f64, y) * y;
        }
        const relative = @sqrt(err_squared / ref_squared);
        std.debug.print("DiffusionGemma {s} conditioning {s} max_abs={d:.6} relative_l2={d:.6}\n", .{ @tagName(cb.kind()), label, max_error, relative });
        try std.testing.expect(relative < 0.02);
    }
}

fn checkOnDevice(fixture: []const u8, comptime compare: anytype) !void {
    const options = @import("build_options");
    const allocator = std.testing.allocator;
    if (comptime options.enable_cuda) {
        var compute = try @import("../ops/cuda/cuda_compute.zig").CudaCompute.testing.init(allocator);
        defer compute.deinit();
        // Hold the same vendor handle in both arms of the Q/K/V fixture.
        // The ordinary test backend initializes without a source BF16 provider.
        if (@import("antfly_platform").env.getenv("ANTFLY_DIFFUSIONGEMMA_TEST_BF16_QKV") != null and compute.bf16_blas == null) {
            compute.bf16_blas = try @import("../ops/cuda/libraries.zig").Cublas.initWithLibrary(compute.ctx.stream, null);
            try compute.bf16_blas.?.requireBf16();
        }
        try compare(&compute.computeBackend(), fixture);
    } else if (comptime options.enable_metal) {
        const metal = @import("../ops/metal_compute.zig");
        var store = @import("../ops/gpu_hosted_store.zig").WeightStore{ .allocator = allocator, .prefix = "", .lazy_weights = .empty };
        defer store.lazy_weights.deinit(allocator);
        var compute = try metal.MetalCompute.init(allocator, &store, null);
        defer compute.deinit();
        var provider = if (mps_reference.configuredPath()) |path| try mps_reference.Provider.open(allocator, path) else null;
        defer if (provider) |*p| p.close();
        if (provider) |*p| try p.activate();
        try compare(&compute.computeBackend(), fixture);
    } else return error.SkipZigTest;
}

test "DiffusionGemma device self-conditioning matches real checkpoint activations" {
    try built_architectures.skipUnless(.diffusion_gemma);
    const fixture = @import("antfly_platform").env.getenv("ANTFLY_DIFFUSIONGEMMA_CONDITIONING_FIXTURE") orelse return error.SkipZigTest;
    try checkOnDevice(fixture, compareFixture);
}

fn compareAttentionFixture(cb: *const ops.ComputeBackend, path: []const u8) !void {
    const allocator = std.testing.allocator;
    var reader = try @import("../models/safetensors.zig").MMapReader.openFileAbsolute(allocator, path);
    defer reader.deinit();
    const q = try fixtureTensor(&reader, cb, "q");
    defer cb.free(q);
    const k = try fixtureTensor(&reader, cb, "k");
    defer cb.free(k);
    const v = try fixtureTensor(&reader, cb, "v");
    defer cb.free(v);
    const q_shape = (try cb.tensorShapeFixed(3, q)).?;
    const shape = (try cb.tensorShapeFixed(3, k)).?;
    const prefix_rows = shape[1] - q_shape[1];
    try std.testing.expectEqual(@as(i64, 11), prefix_rows);
    const cut = [3]i64{ shape[0], prefix_rows, shape[2] };
    const start = [3]i64{ 0, prefix_rows, 0 };
    const stride = [3]i64{ 1, 1, 1 };
    const pk = try cb.primSlice(k, &.{ 0, 0, 0 }, &cut, &stride, &shape);
    defer cb.free(pk);
    const pv = try cb.primSlice(v, &.{ 0, 0, 0 }, &cut, &stride, &shape);
    defer cb.free(pv);
    const ck = try cb.primSlice(k, &start, &shape, &stride, &shape);
    defer cb.free(ck);
    const cv = try cb.primSlice(v, &start, &shape, &stride, &shape);
    defer cb.free(cv);
    const result = try decoderAttention(cb, q, .{ .key = pk, .value = pv }, .{ .key = ck, .value = cv });
    defer cb.free(result);
    try compareAttentionOutput(cb, result, &reader, "expected", 0.02);
    const env = @import("antfly_platform").env;
    if (env.getenv("ANTFLY_DIFFUSIONGEMMA_PROJECTION_FIXTURE")) |projection_path| {
        const gguf_path = env.getenv("ANTFLY_DIFFUSIONGEMMA_TEXT_GGUF") orelse return error.MissingCheckpoint;
        const gguf = try stores.GgufStore.initAbsolute(allocator, gguf_path);
        defer gguf.tensorStore().deinit();
        gguf.tensorStore().preserveFileCacheOnDeinit();
        const name = switch (q_shape[2]) {
            256 => "blk.0.attn_output.weight",
            512 => "blk.5.attn_output.weight",
            else => return error.InvalidFixture,
        };
        const weight = try loadDeviceWeight(cb, allocator, gguf.tensorStore(), name, &.{ 2816, q_shape[0] * q_shape[2] });
        defer cb.free(weight);
        const projected = try decoderAttentionProjected(cb, q, .{ .key = pk, .value = pv }, .{ .key = ck, .value = cv }, weight);
        defer cb.free(projected);
        var projection_reader = try @import("../models/safetensors.zig").MMapReader.openFileAbsolute(allocator, projection_path);
        defer projection_reader.deinit();
        try compareAttentionOutput(cb, projected, &projection_reader, "projected", 0.02);
        if (env.getenv("ANTFLY_DIFFUSIONGEMMA_CHECK_QKV") != null) {
            const config = try @import("model_definition.zig").diffusionGemmaBackboneFromStore(allocator, gguf.tensorStore());
            try std.testing.expectEqual(@as(u32, 128), config.num_local_experts);
            try std.testing.expectEqual(@as(u32, 8), config.num_experts_per_tok);
            try std.testing.expectEqual(@as(u32, 128), config.layerRopeActiveDim(5));
            const weights = try DecoderAttentionWeights.loadGguf(cb, allocator, gguf.tensorStore(), config, if (q_shape[2] == 256) 0 else 5);
            defer weights.deinit(cb);
            const hidden = try fixtureTensor(&projection_reader, cb, "hidden");
            defer cb.free(hidden);
            const from_hidden = try weights.forward(cb, hidden, .{ .key = pk, .value = pv }, @intCast(prefix_rows));
            defer cb.free(from_hidden);
            std.debug.print("native QKV from hidden: ", .{});
            try compareAttentionOutput(cb, from_hidden, &projection_reader, "projected", 0.02);
            if (projection_reader.header.tensors.contains("encoder_hidden")) {
                const encoder_hidden = try fixtureTensor(&projection_reader, cb, "encoder_hidden");
                defer cb.free(encoder_hidden);
                const dims = (try cb.tensorShapeFixed(2, encoder_hidden)).?;
                const first = try cb.primSlice(encoder_hidden, &.{ 0, 0 }, &.{ 5, dims[1] }, &.{ 1, 1 }, &dims);
                defer cb.free(first);
                const rest = try cb.primSlice(encoder_hidden, &.{ 5, 0 }, &dims, &.{ 1, 1 }, &dims);
                defer cb.free(rest);
                var cache = EncoderLayerCache{};
                defer cache.deinit(cb);
                const first_out = try cache.forwardText(cb, allocator, weights, first);
                defer cb.free(first_out);
                const rest_out = try cache.forwardText(cb, allocator, weights, rest);
                defer cb.free(rest_out);
                if (env.getenv("ANTFLY_DIFFUSIONGEMMA_ENCODER_ATTENTION_FIXTURE")) |encoder_path| {
                    var encoder_reader = try @import("../models/safetensors.zig").MMapReader.openFileAbsolute(allocator, encoder_path);
                    defer encoder_reader.deinit();
                    const chunked = try cb.primConcatPrim(first_out, rest_out, 0, &.{ 5, dims[1] }, &.{ dims[0] - 5, dims[1] });
                    defer cb.free(chunked);
                    try compareAttentionOutput(cb, chunked, &encoder_reader, "attention", 0.02);
                    var whole = EncoderLayerCache{};
                    defer whole.deinit(cb);
                    const complete = try whole.forwardText(cb, allocator, weights, encoder_hidden);
                    defer cb.free(complete);
                    try compareAttentionOutput(cb, complete, &encoder_reader, "attention", 0.02);
                }
                try std.testing.expectEqual(@as(usize, @intCast(prefix_rows)), cache.positions);
                const prefix = cache.prefix.?;
                inline for (.{ prefix.key, prefix.value }, .{ pk, pv }, .{ "prefix key", "prefix value" }) |actual, reference, label| {
                    const reference_values = try cb.toFloat32(reference, allocator);
                    defer allocator.free(reference_values);
                    try compareAttentionValues(cb, actual, reference_values, label, 0.02);
                }
                if (weights.sliding_window != 0) {
                    // Force eviction on both appends with this 11-row reference.
                    var small_window = weights;
                    small_window.sliding_window = 4;
                    var bounded = EncoderLayerCache{};
                    defer bounded.deinit(cb);
                    try bounded.append(cb, small_window, first);
                    try bounded.append(cb, small_window, rest);
                    try std.testing.expectEqual(cache.positions, bounded.positions);
                    const tail = try prefix.suffix(cb, 3);
                    defer tail.deinit(cb);
                    const got = bounded.prefix.?;
                    try std.testing.expectEqual(try tail.shape(cb), try got.shape(cb));
                    inline for (.{ tail.key, tail.value }, .{ got.key, got.value }) |expected, actual| {
                        const a = try cb.toFloat32(expected, allocator);
                        defer allocator.free(a);
                        const b = try cb.toFloat32(actual, allocator);
                        defer allocator.free(b);
                        try std.testing.expectEqualSlices(f32, a, b);
                    }
                }
                const native = try weights.forward(cb, hidden, prefix, cache.positions);
                defer cb.free(native);
                std.debug.print("native prefix and canvas: ", .{});
                try compareAttentionOutput(cb, native, &projection_reader, "projected", 0.02);
            }
        }
    }
}

fn firstLayerBoundary(cb: *const ops.ComputeBackend, fixture: anytype, actual: CT, name: []const u8, side: []const u8, route: []const u8) !void {
    const a = std.testing.allocator;
    const values = try cb.toFloat32(actual, a);
    defer a.free(values);
    var expected = try fixture.readTensor(name);
    defer expected.deinit();
    const reference = expected.asFloat32();
    try std.testing.expectEqual(reference.len, values.len);
    var mismatches: usize = 0;
    var squared_error: f64 = 0;
    var squared_reference: f64 = 0;
    for (values, reference) |value, target| {
        if (value != target) mismatches += 1;
        const delta = @as(f64, value) - target;
        squared_error += delta * delta;
        squared_reference += @as(f64, target) * target;
    }
    const relative = @sqrt(squared_error / squared_reference);
    std.debug.print("first-layer {s} {s} {s} {s} {d}/{d} relative_l2={d:.9}\n", .{ @tagName(cb.kind()), side, route, name, mismatches, reference.len, relative });
    if (std.mem.eql(u8, name, "rows") or std.mem.eql(u8, name, "scaled")) try std.testing.expectEqual(@as(usize, 0), mismatches);
    try std.testing.expect(relative < 0.03);
}

fn checkFirstLayerBoundaries(cb: *const ops.ComputeBackend, directory: []const u8) !void {
    const a = std.testing.allocator;
    const path = @import("antfly_platform").env.getenv("ANTFLY_DIFFUSIONGEMMA_TEXT_GGUF") orelse return error.MissingCheckpoint;
    const gguf = try stores.GgufStore.initAbsolute(a, path);
    defer gguf.tensorStore().deinit();
    gguf.tensorStore().preserveFileCacheOnDeinit();
    const cfg = try @import("model_definition.zig").diffusionGemmaBackboneFromStore(a, gguf.tensorStore());
    const table = try loadDeviceWeight(cb, a, gguf.tensorStore(), "token_embd.weight", &.{ cfg.vocab_size, cfg.hidden_size });
    defer cb.free(table);
    const norm = try loadDeviceWeight(cb, a, gguf.tensorStore(), "blk.0.attn_norm.weight", &.{cfg.hidden_size});
    defer cb.free(norm);
    const weights = try DecoderAttentionWeights.loadGguf(cb, a, gguf.tensorStore(), cfg, 0);
    defer weights.deinit(cb);
    const ffn = try LayerFeedForward.loadGguf(cb, a, gguf.tensorStore(), cfg, 0);
    defer ffn.deinit(cb);
    var cache = EncoderLayerCache{};
    defer cache.deinit(cb);
    inline for (.{ "encoder", "decoder" }) |side| {
        const filename = try std.fmt.allocPrint(a, "{s}/{s}.safetensors", .{ directory, side });
        defer a.free(filename);
        var reader = try @import("../models/safetensors.zig").MMapReader.openFileAbsolute(a, filename);
        defer reader.deinit();
        var ids = try reader.readTensor("ids");
        defer ids.deinit();
        const rows = try cb.embeddingLookup(table, ids.asInt64(), ids.asInt64().len, cfg.hidden_size);
        defer cb.free(rows);
        try firstLayerBoundary(cb, &reader, rows, "rows", side, "chain");
        const shape = (try cb.tensorShapeFixed(2, rows)).?;
        const factor = @import("antfly_tile").fexpr.roundBf16Value(@sqrt(@as(f32, @floatFromInt(cfg.hidden_size))));
        const embeddings = try publishBf16(cb, try TextModel.scaled(cb, rows, factor));
        defer cb.free(embeddings);
        try firstLayerBoundary(cb, &reader, embeddings, "scaled", side, "chain");
        const input = if (comptime std.mem.eql(u8, side, "encoder")) embeddings else try publishBf16(cb, (try cb.rmsNormBare(embeddings, cfg.hidden_size, cfg.norm_eps)) orelse return error.UnsupportedBackendOp);
        defer if (input != embeddings) cb.free(input);
        try firstLayerBoundary(cb, &reader, input, "input", side, "chain");
        const hidden = try publishBf16(cb, try cb.rmsNorm(input, norm, cfg.hidden_size, cfg.norm_eps));
        defer cb.free(hidden);
        try firstLayerBoundary(cb, &reader, hidden, "hidden", side, "chain");

        const frozen = try fixtureTensor(&reader, cb, "hidden");
        defer cb.free(frozen);
        for ([_]CT{ weights.q, weights.k, weights.v.? }, [_][]const u8{ "raw_q", "raw_k", "raw_v" }) |w, label| {
            const dims = (try cb.tensorShapeFixed(2, w)).?;
            inline for (.{ "chain", "frozen" }) |route| {
                const x = if (comptime std.mem.eql(u8, route, "chain")) hidden else frozen;
                const actual = try DecoderAttentionWeights.projectQkv(cb, x, w, @intCast(shape[0]), cfg.hidden_size, @intCast(dims[0]));
                defer cb.free(actual);
                try firstLayerBoundary(cb, &reader, actual, label, side, route);
            }
            const dot = try publishBf16(cb, try cb.primDotGeneral(frozen, w, &shape, &dims, &.{1}, &.{1}, &.{}, &.{}));
            defer cb.free(dot);
            try firstLayerBoundary(cb, &reader, dot, label, side, "frozen-dot");
        }

        const attention = if (comptime std.mem.eql(u8, side, "encoder"))
            try cache.forwardText(cb, a, weights, hidden)
        else
            try weights.forward(cb, hidden, cache.prefix, cache.positions);
        defer cb.free(attention);
        try firstLayerBoundary(cb, &reader, attention, "attention", side, "chain");
        const residual = try ffn.attentionResidual(cb, input, attention);
        defer cb.free(residual);
        try firstLayerBoundary(cb, &reader, residual, "residual", side, "chain");
        const logits = try ffn.routerLogits(cb, residual);
        defer cb.free(logits);
        try firstLayerBoundary(cb, &reader, logits, "router_logits", side, "chain");
        const routes = try ffn.selectRoutes(cb, logits);
        defer a.free(routes.expert_ids);
        defer a.free(routes.route_weights);
        var top = try reader.readTensor("topk_ids");
        defer top.deinit();
        const gold = top.asInt64();
        try std.testing.expectEqual(gold.len, routes.expert_ids.len);
        var memberships: usize = 0;
        var matched_rows: usize = 0;
        for (0..routes.rows) |row| {
            const off = row * routes.top_k;
            const before = memberships;
            for (routes.expert_ids[off..][0..routes.top_k]) |id| {
                if (std.mem.indexOfScalar(i64, gold[off..][0..routes.top_k], id) != null) memberships += 1;
            }
            if (memberships - before == routes.top_k) matched_rows += 1;
        }
        std.debug.print("first-layer {s} {s} expert_memberships {d}/{d} exact_rows {d}/{d}\n", .{ @tagName(cb.kind()), side, memberships, gold.len, matched_rows, routes.rows });
    }
}

test "DiffusionGemma first layer BF16 projection boundaries against reference" {
    try built_architectures.skipUnless(.diffusion_gemma);
    const dir = @import("antfly_platform").env.getenv("ANTFLY_DIFFUSIONGEMMA_FIRST_LAYER_FIXTURES") orelse return error.SkipZigTest;
    try checkOnDevice(dir, checkFirstLayerBoundaries);
}

fn compareAttentionOutput(cb: *const ops.ComputeBackend, result: CT, reader: anytype, name: []const u8, max_relative_l2: f64) !void {
    var expected = try reader.readTensor(name);
    defer expected.deinit();
    return compareAttentionValues(cb, result, expected.asFloat32(), name, max_relative_l2);
}

fn compareAttentionValues(cb: *const ops.ComputeBackend, result: CT, reference: []const f32, name: []const u8, max_relative_l2: f64) !void {
    const allocator = std.testing.allocator;
    const data = try cb.toFloat32(result, allocator);
    defer allocator.free(data);
    return compareReferenceValues(cb, data, reference, name, max_relative_l2);
}

fn compareReferenceValues(cb: *const ops.ComputeBackend, data: []const f32, reference: []const f32, name: []const u8, max_relative_l2: f64) !void {
    try std.testing.expectEqual(reference.len, data.len);
    var delta: f64 = 0;
    var norm: f64 = 0;
    for (data, reference) |x, y| {
        const d = @as(f64, x) - y;
        delta += d * d;
        norm += @as(f64, y) * y;
    }
    const relative = @sqrt(delta / norm);
    std.debug.print("DiffusionGemma {s} {s} relative_l2={d:.6}\n", .{ @tagName(cb.kind()), name, relative });
    try std.testing.expect(relative < max_relative_l2);
}

test "DiffusionGemma bidirectional grouped decoder attention matches real checkpoint" {
    try built_architectures.skipUnless(.diffusion_gemma);
    const fixture = @import("antfly_platform").env.getenv("ANTFLY_DIFFUSIONGEMMA_ATTENTION_FIXTURE") orelse return error.SkipZigTest;
    try checkOnDevice(fixture, compareAttentionFixture);
}

fn compareCheckpointConditioning(cb: *const ops.ComputeBackend, fixture: []const u8) !void {
    const path = @import("antfly_platform").env.getenv("ANTFLY_DIFFUSIONGEMMA_TEXT_GGUF") orelse return error.SkipZigTest;
    const allocator = std.testing.allocator;
    const gguf = try stores.GgufStore.initAbsolute(allocator, path);
    defer gguf.tensorStore().deinit();
    gguf.tensorStore().preserveFileCacheOnDeinit();
    const layer = try SelfConditioning.loadGguf(cb, allocator, gguf.tensorStore(), 2816, 2112, 1e-6);
    defer layer.deinit(cb);
    var reader = try @import("../models/safetensors.zig").MMapReader.openFileAbsolute(allocator, fixture);
    defer reader.deinit();
    try compareConditioningRows(cb, &reader, layer);
}

test "DiffusionGemma GGUF conditioning weights reproduce real checkpoint activations" {
    try built_architectures.skipUnless(.diffusion_gemma);
    const fixture = @import("antfly_platform").env.getenv("ANTFLY_DIFFUSIONGEMMA_CONDITIONING_FIXTURE") orelse return error.SkipZigTest;
    try checkOnDevice(fixture, compareCheckpointConditioning);
}

// Compare membership independently of the ordering of equal top-eight scores.
fn compareTopExpertSets(cb: *const ops.ComputeBackend, logits: CT, reader: anytype, experts: usize, top_k: usize) !void {
    const allocator = std.testing.allocator;
    var expected = try reader.readTensor("topk_ids");
    defer expected.deinit();
    const scores = try cb.toFloat32(logits, allocator);
    defer allocator.free(scores);
    if (expected.dtype != .i64 or experts == 0 or top_k == 0 or scores.len % experts != 0) return error.InvalidFixture;
    const ids = expected.asInt64();
    const rows = scores.len / experts;
    if (ids.len != rows * top_k or rows == 0) return error.InvalidFixture;
    var matched: usize = 0;
    var exact_rows: usize = 0;
    var below_cutoff: usize = 0;
    for (0..rows) |row| {
        const row_scores = scores[row * experts ..][0..experts];
        const before = matched;
        for (ids[row * top_k ..][0..top_k]) |id| {
            const expert = std.math.cast(usize, id) orelse return error.InvalidFixture;
            if (expert >= experts) return error.InvalidFixture;
            var ahead: usize = 0;
            var strictly_higher: usize = 0;
            for (row_scores, 0..) |other, j| {
                if (other > row_scores[expert]) strictly_higher += 1;
                if (other > row_scores[expert] or (other == row_scores[expert] and j < expert)) ahead += 1;
            }
            if (ahead < top_k) matched += 1;
            if (strictly_higher >= top_k) below_cutoff += 1;
        }
        if (matched == before + top_k) exact_rows += 1;
    }
    std.debug.print("DiffusionGemma {s} expert membership {d}/{d}, exact rows {d}/{d}, strictly below cutoff {d}\n", .{ @tagName(cb.kind()), matched, ids.len, exact_rows, rows, below_cutoff });
    try std.testing.expectEqual(@as(usize, 0), below_cutoff);
}

fn compareRouteWeights(cb: *const ops.ComputeBackend, reader: anytype, routes: ops.MoeRouteSelection) !void {
    var ids = try reader.readTensor("topk_ids");
    defer ids.deinit();
    var weights = try reader.readTensor("topk_weights");
    defer weights.deinit();
    const expected_ids = ids.asInt64();
    const expected_weights = weights.asFloat32();
    try std.testing.expectEqual(expected_ids.len, routes.expert_ids.len);
    try std.testing.expectEqual(expected_ids.len, expected_weights.len);
    var compared: usize = 0;
    var delta: f64 = 0;
    var norm: f64 = 0;
    for (0..routes.rows) |row| {
        const start = row * routes.top_k;
        const row_ids = expected_ids[start..][0..routes.top_k];
        for (routes.expert_ids[start..][0..routes.top_k], routes.route_weights[start..][0..routes.top_k]) |expert, value| {
            const idx = std.mem.indexOfScalar(i64, row_ids, expert) orelse continue;
            const expected: f64 = expected_weights[start + idx];
            delta += (@as(f64, value) - expected) * (@as(f64, value) - expected);
            norm += expected * expected;
            compared += 1;
        }
    }
    const relative = @sqrt(delta / norm);
    std.debug.print("DiffusionGemma {s} scaled route weights aligned={d}/{d} relative_l2={d:.6}\n", .{ @tagName(cb.kind()), compared, expected_ids.len, relative });
    try std.testing.expect(compared >= routes.rows * (routes.top_k - 1));
    try std.testing.expect(relative < 0.005);
}

fn compareIsolatedExperts(cb: *const ops.ComputeBackend, fixture: []const u8) !void {
    const allocator = std.testing.allocator;
    const path = @import("antfly_platform").env.getenv("ANTFLY_DIFFUSIONGEMMA_TEXT_GGUF") orelse return error.MissingCheckpoint;
    const gguf = try stores.GgufStore.initAbsolute(allocator, path);
    defer gguf.tensorStore().deinit();
    gguf.tensorStore().preserveFileCacheOnDeinit();
    const config = try @import("model_definition.zig").diffusionGemmaBackboneFromStore(allocator, gguf.tensorStore());
    var reader = try @import("../models/safetensors.zig").MMapReader.openFileAbsolute(allocator, fixture);
    defer reader.deinit();
    const layer = try std.fmt.parseInt(usize, reader.header.metadata.get("layer") orelse return error.InvalidFixture, 10);
    const residual = try fixtureTensor(&reader, cb, "residual");
    defer cb.free(residual);
    var ids = try reader.readTensor("topk_ids");
    defer ids.deinit();
    var weights = try reader.readTensor("topk_weights");
    defer weights.deinit();
    if (ids.dtype != .i64 or weights.dtype != .f32 or ids.shape.len != 2 or !std.mem.eql(i64, ids.shape, weights.shape) or ids.shape[1] != config.num_experts_per_tok) return error.InvalidFixture;
    const native_ids = try allocator.alloc(u32, ids.asInt64().len);
    defer allocator.free(native_ids);
    for (native_ids, ids.asInt64()) |*dest, id| dest.* = std.math.cast(u32, id) orelse return error.InvalidFixture;
    const moe = try RoutedExperts.loadGguf(cb, allocator, gguf.tensorStore(), config, layer);
    defer moe.deinit(cb);
    const output = try moe.forward(cb, allocator, residual, .{
        .expert_ids = native_ids,
        .route_weights = @constCast(weights.asFloat32()),
        .rows = std.math.cast(usize, ids.shape[0]) orelse return error.InvalidFixture,
        .top_k = config.num_experts_per_tok,
    }, null);
    defer cb.free(output);
    try compareAttentionOutput(cb, output, &reader, "routed_output", 0.03);
}

test "DiffusionGemma routed experts on reference residual and routes" {
    try built_architectures.skipUnless(.diffusion_gemma);
    const fixture = @import("antfly_platform").env.getenv("ANTFLY_DIFFUSIONGEMMA_ISOLATED_EXPERT_FIXTURE") orelse return error.SkipZigTest;
    try checkOnDevice(fixture, compareIsolatedExperts);
}

fn compareLayerFixtures(cb: *const ops.ComputeBackend, directory: []const u8) !void {
    const path = @import("antfly_platform").env.getenv("ANTFLY_DIFFUSIONGEMMA_TEXT_GGUF") orelse return error.MissingCheckpoint;
    const allocator = std.testing.allocator;
    const gguf = try stores.GgufStore.initAbsolute(allocator, path);
    defer gguf.tensorStore().deinit();
    gguf.tensorStore().preserveFileCacheOnDeinit();
    const config = try @import("model_definition.zig").diffusionGemmaBackboneFromStore(allocator, gguf.tensorStore());
    inline for (.{ "encoder", "decoder" }) |side| {
        for ([_][]const u8{ "sliding_attention", "full_attention" }) |kind| {
            const filename = try std.fmt.allocPrint(allocator, "{s}/{s}_{s}.safetensors", .{ directory, side, kind });
            defer allocator.free(filename);
            var reader = try @import("../models/safetensors.zig").MMapReader.openFileAbsolute(allocator, filename);
            defer reader.deinit();
            const layer = try std.fmt.parseInt(usize, reader.header.metadata.get("layer") orelse return error.InvalidFixture, 10);
            const weights = try LayerFeedForward.loadGguf(cb, allocator, gguf.tensorStore(), config, layer);
            defer weights.deinit(cb);
            const input = try fixtureTensor(&reader, cb, "input");
            defer cb.free(input);
            const attention = try fixtureTensor(&reader, cb, "attention");
            defer cb.free(attention);

            const residual = try weights.attentionResidual(cb, input, attention);
            defer cb.free(residual);
            const logits = try weights.routerLogits(cb, residual);
            defer cb.free(logits);
            try compareAttentionOutput(cb, logits, &reader, "router_logits", 0.0005);
            try compareTopExpertSets(cb, logits, &reader, config.num_local_experts, config.num_experts_per_tok);
            const routes = try weights.selectRoutes(cb, logits);
            defer allocator.free(routes.expert_ids);
            defer allocator.free(routes.route_weights);
            try compareRouteWeights(cb, &reader, routes);
            const routed = if (@import("antfly_platform").env.getenv("ANTFLY_DIFFUSIONGEMMA_TEST_EXPERTS") != null) blk: {
                const moe = try RoutedExperts.loadGguf(cb, allocator, gguf.tensorStore(), config, layer);
                defer moe.deinit(cb);
                const value = try moe.forward(cb, allocator, residual, routes, null);
                errdefer cb.free(value);
                try compareAttentionOutput(cb, value, &reader, "routed_output", 0.12);
                break :blk value;
            } else try fixtureTensor(&reader, cb, "routed_output");
            defer cb.free(routed);
            const shared = try weights.sharedBranch(cb, residual);
            defer cb.free(shared);
            // Layer.afterAttention publishes the scaled hidden state to BF16.
            const output = try publishBf16(cb, try weights.finish(cb, residual, shared, routed, @field(LayerFeedForward.Side, side)));
            defer cb.free(output);
            std.debug.print("layer {d} {s} {s}: ", .{ layer, side, kind });
            try compareAttentionOutput(cb, residual, &reader, "residual", 0.0005);
            try compareAttentionOutput(cb, shared, &reader, "shared_output", 0.02);
            try compareAttentionOutput(cb, output, &reader, "output", 0.02);
        }
    }
}

test "DiffusionGemma shared feed-forward layers match checkpoint activations" {
    try built_architectures.skipUnless(.diffusion_gemma);
    const directory = @import("antfly_platform").env.getenv("ANTFLY_DIFFUSIONGEMMA_LAYER_FIXTURE_DIR") orelse return error.SkipZigTest;
    try checkOnDevice(directory, compareLayerFixtures);
}

fn compareCompleteLayers(cb: *const ops.ComputeBackend, directory: []const u8) !void {
    const path = @import("antfly_platform").env.getenv("ANTFLY_DIFFUSIONGEMMA_TEXT_GGUF") orelse return error.MissingCheckpoint;
    const allocator = std.testing.allocator;
    const gguf = try stores.GgufStore.initAbsolute(allocator, path);
    defer gguf.tensorStore().deinit();
    gguf.tensorStore().preserveFileCacheOnDeinit();
    const cfg = try @import("model_definition.zig").diffusionGemmaBackboneFromStore(allocator, gguf.tensorStore());
    for ([_][]const u8{ "sliding_attention", "full_attention" }, [_]usize{ 0, 5 }) |kind, index| {
        const layer = try Layer.loadGguf(cb, allocator, gguf.tensorStore(), cfg, index);
        defer layer.deinit(cb);
        var cache = EncoderLayerCache{};
        defer cache.deinit(cb);
        inline for (.{ LayerFeedForward.Side.encoder, LayerFeedForward.Side.decoder }) |side| {
            const filename = try std.fmt.allocPrint(allocator, "{s}/{s}_{s}.safetensors", .{ directory, @tagName(side), kind });
            defer allocator.free(filename);
            var reader = try @import("../models/safetensors.zig").MMapReader.openFileAbsolute(allocator, filename);
            defer reader.deinit();
            const input = try fixtureTensor(&reader, cb, "input");
            defer cb.free(input);
            if (index == 0) {
                const Probe = struct {
                    checks: usize = 0,
                    fn check(raw: ?*anyopaque) !void {
                        const probe: *@This() = @ptrCast(@alignCast(raw.?));
                        probe.checks += 1;
                        if (probe.checks == 3) return error.Cancelled;
                    }
                };
                var probe = Probe{};
                const control = Control{ .ptr = &probe, .check_fn = Probe.check };
                const committed = cache.positions;
                try std.testing.expectError(error.Cancelled, layer.forward(cb, input, &cache, side, &control));
                try std.testing.expectEqual(committed, cache.positions);
                try std.testing.expectEqual(@as(usize, 3), probe.checks);
            }
            const output = try layer.forward(cb, input, &cache, side, null);
            defer cb.free(output);
            try std.testing.expectEqual(@as(usize, 11), cache.positions);
            std.debug.print("complete layer {d} {s}: ", .{ index, @tagName(side) });
            try compareAttentionOutput(cb, output, &reader, "output", 0.03);
        }
    }
}

test "DiffusionGemma complete layer computes expert and attention contributions with committed encoder cache" {
    try built_architectures.skipUnless(.diffusion_gemma);
    const directory = @import("antfly_platform").env.getenv("ANTFLY_DIFFUSIONGEMMA_COMPLETE_LAYER_FIXTURES") orelse return error.SkipZigTest;
    try checkOnDevice(directory, compareCompleteLayers);
}

/// Shared text weights. The caller retains the mapped store and owns a separate
/// cache slice per request. Refinements read the prefix without advancing it.
pub const TextModel = struct {
    cfg: GptConfig,
    embedding: CT,
    final_norm: CT,
    conditioning: SelfConditioning,
    layers: []Layer,
    allocator: std.mem.Allocator,

    pub fn loadGguf(cb: *const ops.ComputeBackend, allocator: std.mem.Allocator, store: stores.TensorStore) !TextModel {
        if (@import("build_options").enable_cuda and arithmetic.cudaActive(cb)) {
            try @import("../ops/cuda/cuda_compute.zig").prepareBf16SourceOperations(cb);
        }
        const cfg = try @import("model_definition.zig").diffusionGemmaBackboneFromStore(allocator, store);
        const file = store.ggufFile() orelse return error.InvalidCheckpoint;
        const catalog = @import("../gguf/tensor_catalog.zig").Catalog.init(file);
        const table = catalog.find("token_embd.weight") orelse return error.InvalidCheckpoint;
        if (table.dimensions.len != 2 or table.dimensions[0] != cfg.hidden_size or table.dimensions[1] == 0) return error.InvalidTensorShape;
        var actual_cfg = cfg;
        actual_cfg.vocab_size = std.math.cast(u32, table.dimensions[1]) orelse return error.InvalidTensorShape;
        if (cfg.final_logit_softcapping <= 0 or !std.math.isFinite(cfg.final_logit_softcapping)) return error.InvalidCheckpoint;
        const cond_gate = catalog.find("self_cond_gate.weight") orelse return error.InvalidCheckpoint;
        if (cond_gate.dimensions.len != 2) return error.InvalidTensorShape;
        const inner = std.math.cast(u32, cond_gate.dimensions[1]) orelse return error.InvalidTensorShape;
        const embedding_shape = [_]i64{ actual_cfg.vocab_size, cfg.hidden_size };
        const embedding = embedding: {
            tracePhase("begin", "tied_embedding");
            defer tracePhase("end", "tied_embedding");
            if (@import("build_options").enable_cuda and cb.kind() == .cuda and cudaFullConditioning() and
                table.tensor_type == .known and table.tensor_type.known == .BF16 and
                @import("antfly_platform").env.getenvBool("ANTFLY_DIFFUSIONGEMMA_CUDA_DIRECT_EMBEDDING_READ"))
            {
                if (store.primaryGgufMapping()) |primary| {
                    const byte_count = @import("../gguf/tensor_types.zig").byteLen(table.tensor_type, table.dimensions) orelse return error.InvalidTensorShape;
                    const end = try std.math.add(u64, table.data_offset, byte_count);
                    if (end > primary.bytes.len) return error.InvalidCheckpoint;
                    const compute: *@import("../ops/cuda/cuda_compute.zig").CudaCompute = @ptrCast(@alignCast(cb.ptr));
                    if (@import("antfly_platform").env.getenvBool("ANTFLY_DIFFUSIONGEMMA_CUDA_PINNED_FILE_UPLOAD")) {
                        // Retain the same compact BF16 storage for prompt lookup and the output projection.
                        const bank = try compute.uploadBf16Bank(primary.bytes[@intCast(table.data_offset)..@intCast(end)], primary.bytes, primary.fd, .projection);
                        defer cb.free(bank);
                        break :embedding try compute.bf16BankSlice(bank, 0, &embedding_shape, .bf16);
                    }
                    if (try compute.tryReadManagedBf16Weight(primary.fd, table.data_offset, &embedding_shape)) |resident| break :embedding resident;
                }
            }
            break :embedding try loadDeviceWeight(cb, allocator, store, "token_embd.weight", &embedding_shape);
        };
        errdefer cb.free(embedding);
        const norm = try loadDeviceWeight(cb, allocator, store, "output_norm.weight", &.{cfg.hidden_size});
        errdefer cb.free(norm);
        const conditioning = try SelfConditioning.loadGguf(cb, allocator, store, cfg.hidden_size, inner, cfg.norm_eps);
        errdefer conditioning.deinit(cb);
        const layers = try allocator.alloc(Layer, cfg.num_hidden_layers);
        errdefer allocator.free(layers);
        var n: usize = 0;
        errdefer for (layers[0..n]) |layer| layer.deinit(cb);
        while (n < layers.len) : (n += 1) layers[n] = try Layer.loadGguf(cb, allocator, store, cfg, n);
        return .{ .cfg = actual_cfg, .embedding = embedding, .final_norm = norm, .conditioning = conditioning, .layers = layers, .allocator = allocator };
    }

    pub fn deinit(self: TextModel, cb: *const ops.ComputeBackend) void {
        for (self.layers) |layer| layer.deinit(cb);
        self.allocator.free(self.layers);
        self.conditioning.deinit(cb);
        cb.free(self.final_norm);
        cb.free(self.embedding);
    }

    fn scaled(cb: *const ops.ComputeBackend, x: CT, factor: f32) !CT {
        if (try cb.multiplyScalar(x, factor)) |value| return value;
        const scalar = try cb.fromFloat32Shape(&.{factor}, &.{1});
        defer cb.free(scalar);
        return cb.multiply(x, scalar);
    }

    pub fn embed(self: TextModel, cb: *const ops.ComputeBackend, ids: []const i64) !CT {
        if (ids.len == 0) return error.InvalidShape;
        for (ids) |id| if (id < 0 or id >= self.cfg.vocab_size) return error.InvalidTokenId;
        const raw = try cb.embeddingLookup(self.embedding, ids, ids.len, self.cfg.hidden_size);
        defer cb.free(raw);
        const factor = @import("antfly_tile").fexpr.roundBf16Value(@sqrt(@as(f32, @floatFromInt(self.cfg.hidden_size))));
        const product = try scaled(cb, raw, factor);
        defer cb.free(product);
        return roundBf16(cb, product);
    }

    /// Convert the BF16 processed logits from the preceding refinement into
    /// an expected embedding using the tied vocabulary table.
    pub fn projectSignal(self: TextModel, cb: *const ops.ComputeBackend, processed: []const u16) !CT {
        return self.projectSignalWithControl(cb, processed, null);
    }

    pub fn projectSignalWithControl(self: TextModel, cb: *const ops.ComputeBackend, processed: []const u16, control: ?*const Control) !CT {
        if (control) |c| try c.check();
        const vocab = self.cfg.vocab_size;
        if (processed.len == 0 or processed.len % vocab != 0) return error.InvalidShape;
        const rows = processed.len / vocab;
        if (@import("build_options").enable_cuda and cb.kind() == .cuda and cudaFullConditioning()) {
            // The host sampler already owns contiguous BF16 words. Upload them
            // once and widen on the device before the full-canvas softmax.
            const shape = [2]i64{ @intCast(rows), @intCast(vocab) };
            const tensor = @import("../backends/tensor.zig").Tensor{
                .data = @constCast(std.mem.sliceAsBytes(processed)),
                .shape = &shape,
                .dtype = .bf16,
                .name = "conditioning",
                .allocator = self.allocator,
                .owns_data = false,
                .owns_shape = false,
            };
            const compute: *@import("../ops/cuda/cuda_compute.zig").CudaCompute = @ptrCast(@alignCast(cb.ptr));
            const scores = try compute.upload16BitAsF32(&tensor);
            defer cb.free(scores);
            if (control) |c| try c.check();
            return self.projectSignalScores(cb, scores, rows);
        }
        // Each position has an independent softmax across the full vocabulary.
        // Sixteen positions bound the dense host staging buffer to 16 MiB at 262144 tokens.
        const tile_rows = 16;
        var done: usize = @min(rows, tile_rows);
        var result = try self.projectSignalRows(cb, processed[0 .. done * vocab]);
        errdefer cb.free(result);
        while (done < rows) {
            if (control) |c| try c.check();
            const count = @min(rows - done, tile_rows);
            const part = try self.projectSignalRows(cb, processed[done * vocab ..][0 .. count * vocab]);
            defer cb.free(part);
            const joined = try cb.primConcatPrim(result, part, 0, &.{ @intCast(done), self.cfg.hidden_size }, &.{ @intCast(count), self.cfg.hidden_size });
            cb.free(result);
            result = joined;
            done += count;
        }
        return result;
    }

    fn uploadSignalRows(self: TextModel, cb: *const ops.ComputeBackend, processed: []const u16) !CT {
        const vocab = self.cfg.vocab_size;
        const dense = try self.allocator.alloc(f32, processed.len);
        defer self.allocator.free(dense);
        for (processed, dense) |bits, *v| v.* = @bitCast(@as(u32, bits) << 16);
        return cb.fromFloat32Shape(dense, &.{ @intCast(processed.len / vocab), @intCast(vocab) });
    }

    fn projectSignalRows(self: TextModel, cb: *const ops.ComputeBackend, processed: []const u16) !CT {
        const scores = try self.uploadSignalRows(cb, processed);
        defer cb.free(scores);
        return self.projectSignalScores(cb, scores, processed.len / self.cfg.vocab_size);
    }

    pub fn projectDeviceSignal(self: TextModel, cb: *const ops.ComputeBackend, signal: CT, rows: usize, control: ?*const Control) !CT {
        if (rows == 0 or cb.vtable.sliceRows2D == null or cb.vtable.copyRows2D == null) return error.UnsupportedBackendOp;
        if (cb.kind() == .cuda and cudaFullConditioning()) {
            if (control) |c| try c.check();
            return self.projectSignalScores(cb, signal, rows);
        }
        const width = self.cfg.hidden_size;
        const output = (try cb.allocUninitF32Shape(&.{ @intCast(rows), @intCast(width) })) orelse return error.UnsupportedBackendOp;
        errdefer cb.free(output);
        var start: usize = 0;
        while (start < rows) : (start += 16) {
            if (control) |c| try c.check();
            const n = @min(16, rows - start);
            const scores = try cb.sliceRows2D(self.allocator, signal, start, n, self.cfg.vocab_size);
            defer cb.free(scores);
            const part = try self.projectSignalScores(cb, scores, n);
            defer cb.free(part);
            if (!try cb.copyRows2D(self.allocator, output, start, part, 0, n, width)) return error.UnsupportedBackendOp;
        }
        return output;
    }

    fn projectSignalScores(self: TextModel, cb: *const ops.ComputeBackend, scores: CT, rows: usize) !CT {
        const width = self.cfg.hidden_size;
        const vocab = self.cfg.vocab_size;
        const probs = if (@import("build_options").enable_cuda and cb.kind() == .cuda and cudaFullConditioning() and vocab % 4096 == 0)
            try @import("../ops/cuda/cuda_compute.zig").wideRowSoftmaxF32(cb, scores, vocab)
        else
            try cb.primSoftmax(scores, vocab);
        defer cb.free(probs);
        const product = product: {
            // Transformers multiplies the complete BF16 canvas by the tied
            // [vocabulary, hidden] table in its original physical layout.
            if (cb.kind() == .cuda and cudaFullConditioning()) {
                break :product (try cb.tryBf16SourceOperation(&.{ .linear = .{
                    .input = probs,
                    .weight = self.embedding,
                    .rows = rows,
                    .width = vocab,
                    .columns = width,
                    .reference_weight_layout = .column_major,
                    .cache_workspace = arithmetic.cacheCudaLinearWorkspace(),
                } })) orelse return error.SourceArithmeticUnavailable;
            }
            const rounded = try roundBf16(cb, probs);
            defer cb.free(rounded);
            const value = try cb.primDotGeneral(rounded, self.embedding, &.{ @intCast(rows), vocab }, &.{ vocab, width }, &.{1}, &.{0}, &.{}, &.{});
            defer cb.free(value);
            break :product try roundBf16(cb, value);
        };
        defer cb.free(product);
        const factor = @import("antfly_tile").fexpr.roundBf16Value(@sqrt(@as(f32, @floatFromInt(width))));
        const weighted = try scaled(cb, product, factor);
        defer cb.free(weighted);
        return roundBf16(cb, weighted);
    }

    pub fn encode(self: TextModel, cb: *const ops.ComputeBackend, ids: []const i64, cache: []EncoderLayerCache, control: ?*const Control) !void {
        return self.encodePrompt(cb, ids, cache, control, null);
    }

    /// A text prompt longer than this runs through the layers in chunks of
    /// this many rows, each extending the encoder cache, so the routed
    /// experts' activations stay bounded while each chunk still amortizes
    /// one pass over the expert banks. Media prompts run as one chunk.
    pub const prompt_chunk_rows: usize = 8192;

    pub fn encodePrompt(self: TextModel, cb: *const ops.ComputeBackend, ids: []const i64, cache: []EncoderLayerCache, control: ?*const Control, vision: ?VisionPrompt) !void {
        return self.encodePromptChunks(cb, ids, cache, control, vision, prompt_chunk_rows);
    }

    fn encodePromptChunks(self: TextModel, cb: *const ops.ComputeBackend, ids: []const i64, cache: []EncoderLayerCache, control: ?*const Control, vision: ?VisionPrompt, chunk_rows: usize) !void {
        if (vision != null or ids.len <= chunk_rows) return self.encodePromptRows(cb, ids, cache, control, vision);
        if (cache.len != self.layers.len or cache.len == 0) return error.InvalidShape;
        // Commit every chunk together, as one prompt, so a failed request
        // can retry from its old prefix.
        const next = try self.allocator.alloc(EncoderLayerCache, cache.len);
        defer self.allocator.free(next);
        @memset(next, .{});
        defer for (next) |*entry| entry.deinit(cb);
        for (cache, next) |previous, *pending| {
            pending.positions = previous.positions;
            if (previous.prefix) |p| pending.prefix = try p.suffix(cb, (try p.shape(cb))[1]);
        }
        var first: usize = 0;
        while (first < ids.len) : (first += chunk_rows)
            try self.encodePromptRows(cb, ids[first..@min(ids.len, first + chunk_rows)], next, control, null);
        if (control) |c| try c.check();
        for (cache, next) |*previous, *pending| std.mem.swap(EncoderLayerCache, previous, pending);
    }

    fn encodePromptRows(self: TextModel, cb: *const ops.ComputeBackend, ids: []const i64, cache: []EncoderLayerCache, control: ?*const Control, vision: ?VisionPrompt) !void {
        if (cache.len != self.layers.len or cache.len == 0) return error.InvalidShape;
        var hidden = try self.embed(cb, ids);
        defer cb.free(hidden);
        const starts = if (vision) |v| try v.offsets(self.allocator, ids) else null;
        defer if (starts) |owned| self.allocator.free(owned);
        const spans: VisionSpans = if (vision) |v| blk: {
            if (cache[0].positions != 0) return error.InvalidShape;
            try v.rows.validateFor(cb, self.cfg.hidden_size);
            try @import("gemma4_multimodal.zig").copyMediaPromptRows(cb, self.allocator, hidden, starts.?, v.rows);
            const rounded = try roundBf16(cb, hidden);
            cb.free(hidden);
            hidden = rounded;
            break :blk .{ .starts = starts.?, .counts = v.rows.rows_per_item };
        } else .{};
        const next = try self.allocator.alloc(EncoderLayerCache, cache.len);
        defer self.allocator.free(next);
        @memset(next, .{});
        defer for (next) |*entry| entry.deinit(cb);
        var rotary: RotaryTableCache = .{};
        defer rotary.deinit(cb);
        const reuse_rotary = cb.kind() == .cuda and @import("antfly_platform").env.getenvBool("ANTFLY_DIFFUSIONGEMMA_CUDA_REUSE_ROTARY_TABLES");
        for (self.layers, cache, next, 0..) |stored_layer, previous, *pending, i| {
            var layer = stored_layer;
            if (reuse_rotary) layer.attention.pass_rotary = &rotary;
            if (previous.positions != cache[0].positions) return error.InvalidCheckpoint;
            pending.positions = previous.positions;
            if (previous.prefix) |p| pending.prefix = try p.suffix(cb, (try p.shape(cb))[1]);
            const output = try layer.forwardWithVision(cb, hidden, pending, .encoder, control, spans);
            if (i == 0 and cache[0].positions == 0 and cb.kind() == .cuda and @import("antfly_platform").env.getenvBool("ANTFLY_DIFFUSIONGEMMA_TRACE_PHASES")) {
                errdefer cb.free(output);
                try cb.synchronize();
                tracePhase("mark", "first_prompt_gpu_layer_complete");
            }
            cb.free(hidden);
            hidden = output;
            if (comptime @import("builtin").is_test) try captureRefinementLayer(cb, hidden, .encoder, i);
        }
        // Commit all layers together so a failed request can retry from its old prefix.
        if (control) |c| try c.check();
        for (cache, next) |*previous, *pending| std.mem.swap(EncoderLayerCache, previous, pending);
    }

    pub fn refine(self: TextModel, cb: *const ops.ComputeBackend, ids: []const i64, cache: []EncoderLayerCache, soft_embeddings: ?CT, control: ?*const Control) !CT {
        var rotary: RotaryTableCache = .{};
        defer rotary.deinit(cb);
        const reuse_rotary = cb.kind() == .cuda and @import("antfly_platform").env.getenvBool("ANTFLY_DIFFUSIONGEMMA_CUDA_REUSE_ROTARY_TABLES");
        return self.refineWithRotaryTables(cb, ids, cache, soft_embeddings, control, if (reuse_rotary) &rotary else null);
    }

    pub fn refineWithRotaryTables(self: TextModel, cb: *const ops.ComputeBackend, ids: []const i64, cache: []EncoderLayerCache, soft_embeddings: ?CT, control: ?*const Control, tables: ?*RotaryTableCache) !CT {
        if (ids.len != @import("../pipelines/block_diffusion.zig").canvas_length or cache.len != self.layers.len or cache.len == 0 or cache[0].positions == 0) return error.InvalidShape;
        const embeddings = try self.embed(cb, ids);
        defer cb.free(embeddings);
        const conditioned = try self.conditioning.forward(cb, embeddings, soft_embeddings, ids.len);
        defer cb.free(conditioned);
        var hidden = try roundBf16(cb, conditioned);
        defer cb.free(hidden);
        for (self.layers, cache, 0..) |stored_layer, *entry, i| {
            var layer = stored_layer;
            layer.attention.pass_rotary = tables;
            if (entry.positions != cache[0].positions or entry.prefix == null) return error.InvalidCheckpoint;
            const output = try layer.forward(cb, hidden, entry, .decoder, control);
            cb.free(hidden);
            hidden = output;
            if (comptime @import("builtin").is_test) try captureRefinementLayer(cb, hidden, .decoder, i);
        }
        if (control) |c| try c.check();
        const rounded = try publishNormBf16(cb, try arithmetic.rmsNorm(cb, hidden, self.final_norm, self.cfg.hidden_size, self.cfg.norm_eps));
        defer cb.free(rounded);
        // Each full-canvas F32 tensor is 256 MiB. Release each intermediate
        // after its last consumer so the backend can reuse the allocation.
        const input = input: {
            const logits = try linearPublishedBf16(cb, rounded, self.embedding, ids.len, self.cfg.hidden_size, self.cfg.vocab_size);
            defer cb.free(logits);
            break :input try scaled(cb, logits, 1.0 / self.cfg.final_logit_softcapping);
        };
        const capped = capped: {
            defer cb.free(input);
            break :capped try cb.tanh_act(input);
        };
        defer cb.free(capped);
        return scaled(cb, capped, self.cfg.final_logit_softcapping);
    }
};

fn captureRefinementLayer(cb: *const ops.ComputeBackend, hidden: CT, side: LayerFeedForward.Side, index: usize) !void {
    return captureRefinementTensor(cb, hidden, side, index, "");
}

fn captureRefinementTensor(cb: *const ops.ComputeBackend, hidden: CT, side: LayerFeedForward.Side, index: usize, name: []const u8) !void {
    const directory = @import("antfly_platform").env.getenv("ANTFLY_DIFFUSIONGEMMA_TEST_LAYER_DUMP") orelse return;
    const allocator = std.testing.allocator;
    const path = try std.fmt.allocPrint(allocator, "{s}/{s}-{d:0>2}{s}{s}.f32", .{ directory, @tagName(side), index, if (name.len > 0) "-" else "", name });
    defer allocator.free(path);
    const values = try cb.toFloat32(hidden, allocator);
    defer allocator.free(values);
    try std.Io.Dir.cwd().writeFile(std.testing.io, .{ .sub_path = path, .data = std.mem.sliceAsBytes(values) });
}

fn compareFirstTextRefinement(cb: *const ops.ComputeBackend, fixture: []const u8) !void {
    try compareCheckpointRefinement(cb, fixture, null);
}

fn compareInvoiceRefinement(cb: *const ops.ComputeBackend, fixture: []const u8) !void {
    const allocator = std.testing.allocator;
    var projected = try projectFixtureImage(cb, allocator);
    defer projected.deinit();
    // Tokenizer IDs from the pinned Google checkpoint and its chat processor.
    try compareCheckpointRefinement(cb, fixture, .{ .start_id = 255999, .soft_id = 258880, .end_id = 258882, .rows = projected.promptRows() });
}

fn compareCheckpointRefinement(cb: *const ops.ComputeBackend, fixture: []const u8, vision: ?VisionPrompt) !void {
    const model_path = @import("antfly_platform").env.getenv("ANTFLY_DIFFUSIONGEMMA_TEXT_GGUF") orelse return error.MissingCheckpoint;
    const allocator = std.testing.allocator;
    const clock = @import("antfly_platform").time;
    const load_start = clock.monotonicNs();
    const gguf = try stores.GgufStore.initAbsolute(allocator, model_path);
    defer gguf.tensorStore().deinit();
    gguf.tensorStore().preserveFileCacheOnDeinit();
    // The first-pass fixture constructs the model directly. Supply the same
    // resident weight reservation that funds mapped banks in CLI generation.
    const memory = @import("../runtime/tier/memory.zig");
    var bank_budget = memory.RunBudget.init(.{});
    if (@import("build_options").enable_cuda and cb.isDirect(.cuda) and
        @import("antfly_platform").env.getenvBool("ANTFLY_DIFFUSIONGEMMA_CUDA_MAPPED_EXPERT_SOURCE"))
    {
        const compute: *@import("../ops/cuda/cuda_compute.zig").CudaCompute = @ptrCast(@alignCast(cb.ptr));
        const plan = try @import("../pipelines/block_diffusion.zig").CheckpointMemory.inspect(gguf.tensorStore(), .cuda);
        _ = try bank_budget.tryReserveWeight(.backend, plan.backend_weights);
        compute.mapped_bf16_funding = .{ .run = &bank_budget };
    }
    defer if (@import("build_options").enable_cuda and cb.isDirect(.cuda)) {
        const compute: *@import("../ops/cuda/cuda_compute.zig").CudaCompute = @ptrCast(@alignCast(cb.ptr));
        compute.mapped_bf16_funding = null;
    };
    const model = try TextModel.loadGguf(cb, allocator, gguf.tensorStore());
    defer model.deinit(cb);
    try cb.synchronize();
    const loaded = clock.monotonicNs();
    const cache = try allocator.alloc(EncoderLayerCache, model.layers.len);
    defer allocator.free(cache);
    @memset(cache, .{});
    defer for (cache) |*entry| entry.deinit(cb);
    var reader = try @import("../models/safetensors.zig").MMapReader.openFileAbsolute(allocator, fixture);
    defer reader.deinit();
    var prompt = try reader.readTensor("prompt_ids");
    defer prompt.deinit();
    var canvas = try reader.readTensor("canvas_ids");
    defer canvas.deinit();
    const prefill_start = clock.monotonicNs();
    try model.encodePrompt(cb, prompt.asInt64(), cache, null, vision);
    try cb.synchronize();
    const prompt_ready = clock.monotonicNs();
    const result = try model.refine(cb, canvas.asInt64(), cache, null, null);
    defer cb.free(result);
    try cb.synchronize();
    std.debug.print("first refinement load_ms={d} prefill_ms={d} refine_ms={d}\n", .{
        (loaded - load_start) / std.time.ns_per_ms,
        (prompt_ready - prefill_start) / std.time.ns_per_ms,
        (clock.monotonicNs() - prompt_ready) / std.time.ns_per_ms,
    });
    for (cache) |entry| try std.testing.expectEqual(prompt.asInt64().len, entry.positions);
    var expected = try reader.readTensor("first_logits");
    defer expected.deinit();
    const reference = expected.asFloat32();
    const actual = try cb.toFloat32(result, allocator);
    defer allocator.free(actual);
    try std.testing.expectEqual(reference.len, actual.len);
    const vocab = model.cfg.vocab_size;
    var matched: usize = 0;
    for (0..canvas.asInt64().len) |i| {
        if (std.mem.indexOfMax(f32, actual[i * vocab ..][0..vocab]) == std.mem.indexOfMax(f32, reference[i * vocab ..][0..vocab])) matched += 1;
    }
    std.debug.print("first native refinement argmax {d}/{d}\n", .{ matched, canvas.asInt64().len });
    var diffs: usize = 0;
    var maximum: f64 = 0;
    var squared_delta: f64 = 0;
    var squared_reference: f64 = 0;
    for (actual, reference) |observed, wanted| {
        if (@as(u32, @bitCast(observed)) != @as(u32, @bitCast(wanted))) diffs += 1;
        const delta = @as(f64, observed) - @as(f64, wanted);
        maximum = @max(maximum, @abs(delta));
        squared_delta += delta * delta;
        squared_reference += @as(f64, wanted) * @as(f64, wanted);
    }
    var actual_hash: [32]u8 = undefined;
    var expected_hash: [32]u8 = undefined;
    std.crypto.hash.sha2.Sha256.hash(std.mem.sliceAsBytes(actual), &actual_hash, .{});
    std.crypto.hash.sha2.Sha256.hash(std.mem.sliceAsBytes(reference), &expected_hash, .{});
    std.debug.print("logits elements={d} differing_elements={d} max_abs={e} relative_l2={e} actual_sha256={s} reference_sha256={s}\n", .{ actual.len, diffs, maximum, @sqrt(squared_delta / squared_reference), std.fmt.bytesToHex(actual_hash, .lower), std.fmt.bytesToHex(expected_hash, .lower) });
    const relative = @sqrt(squared_delta / squared_reference);
    std.debug.print("DiffusionGemma {s} first_logits relative_l2={d:.6}\n", .{ @tagName(cb.kind()), relative });
    try std.testing.expect(relative < 0.03);
    if (@import("antfly_platform").env.getenv("ANTFLY_DIFFUSIONGEMMA_TEST_FULL_CONDITIONING")) |path| {
        var signal_fixture = try @import("../models/safetensors.zig").MMapReader.openFileAbsolute(allocator, path);
        defer signal_fixture.deinit();
        var expected_signal = try signal_fixture.readTensor("soft_embeddings");
        defer expected_signal.deinit();
        var temperature = try signal_fixture.readTensor("temperature");
        defer temperature.deinit();
        try std.testing.expectEqual(@as(usize, 1), temperature.asFloat32().len);
        const signal = try allocator.alloc(u16, reference.len);
        defer allocator.free(signal);
        for (reference, signal) |logit, *word| {
            const rounded = @import("antfly_tile").fexpr.roundBf16Value(logit / temperature.asFloat32()[0]);
            word.* = @truncate(@as(u32, @bitCast(rounded)) >> 16);
        }
        const start = clock.monotonicNs();
        const projected = try model.projectSignal(cb, signal);
        defer cb.free(projected);
        try cb.synchronize();
        const elapsed = clock.monotonicNs() - start;
        const observed = try cb.toFloat32(projected, allocator);
        defer allocator.free(observed);
        try std.testing.expectEqual(expected_signal.asFloat32().len, observed.len);
        var changed: usize = 0;
        for (observed, expected_signal.asFloat32()) |x, y| changed += @intFromBool(@as(u32, @bitCast(x)) != @as(u32, @bitCast(y)));
        std.debug.print("full conditioning elements={d} differing_words={d} elapsed_ms={d}\n", .{ observed.len, changed, elapsed / std.time.ns_per_ms });
        if (@import("antfly_platform").env.getenvBool("ANTFLY_DIFFUSIONGEMMA_TEST_SECOND_REFINEMENT")) {
            var second_ids = try reader.readTensor("second_canvas_ids");
            defer second_ids.deinit();
            var second_source = try reader.readTensor("second_logits");
            defer second_source.deinit();
            const second = try model.refine(cb, second_ids.asInt64(), cache, projected, null);
            defer cb.free(second);
            const values = try cb.toFloat32(second, allocator);
            defer allocator.free(values);
            const want = second_source.asFloat32();
            try std.testing.expectEqual(want.len, values.len);
            var error_squared: f64 = 0;
            var norm_squared: f64 = 0;
            var different: usize = 0;
            for (values, want) |x, y| {
                different += @intFromBool(@as(u32, @bitCast(x)) != @as(u32, @bitCast(y)));
                const delta = @as(f64, x) - y;
                error_squared += delta * delta;
                norm_squared += @as(f64, y) * y;
            }
            const second_relative = @sqrt(error_squared / norm_squared);
            std.debug.print("second conditioned logits elements={d} differing_words={d} relative_l2={e}\n", .{ values.len, different, second_relative });
            try std.testing.expect(second_relative < 0.03);
        }
        try std.testing.expectEqual(@as(usize, 0), changed);
    }
    if (@import("antfly_platform").env.getenvBool("ANTFLY_DIFFUSIONGEMMA_TEST_REPEAT_REFINEMENT")) {
        const begin = clock.monotonicNs();
        const repeated = try model.refine(cb, canvas.asInt64(), cache, null, null);
        defer cb.free(repeated);
        try cb.synchronize();
        const elapsed = clock.monotonicNs() - begin;
        const repeated_values = try cb.toFloat32(repeated, allocator);
        defer allocator.free(repeated_values);
        try std.testing.expectEqualSlices(u8, std.mem.sliceAsBytes(actual), std.mem.sliceAsBytes(repeated_values));
        std.debug.print("warm identical refinement elapsed_ms={d}\n", .{elapsed / std.time.ns_per_ms});
    }
}
test "DiffusionGemma Metal reference scratch includes packed projections and ranked experts" {
    try built_architectures.skipUnless(.diffusion_gemma);
    const Estimate = @import("../runtime/tier/memory.zig").Estimate;
    var estimate = Estimate{ .prompt_tokens = 22, .retained_tokens = 278, .kv_bytes = 9, .kv_tier = .backend, .scratch_bytes = 13, .scratch_tier = .backend, .host_metadata_bytes = 17 };
    mps_reference.reserveWorkspace(&estimate, 2816, 262144, 8);
    try std.testing.expectEqual(@as(usize, 13 + 2 * (2816 * 262144 + 256 * 2816 + 256 * 262144)), estimate.scratch_bytes);
    try std.testing.expectEqual(@as(usize, 17 + 256 * 2816 * 8 * 4), estimate.host_metadata_bytes);
    try std.testing.expectEqual(@as(usize, 9), estimate.kv_bytes);
    // A long media prompt adds its packed hidden rows and ranked experts,
    // never prompt-row logits.
    var long = Estimate{ .prompt_tokens = 2370, .retained_tokens = 2626, .kv_bytes = 0, .kv_tier = .backend, .scratch_bytes = 0, .scratch_tier = .backend };
    mps_reference.reserveWorkspace(&long, 2816, 262144, 8);
    try std.testing.expectEqual(@as(usize, 2 * (2816 * 262144 + 2370 * 2816 + 256 * 262144)), long.scratch_bytes);
    try std.testing.expectEqual(@as(usize, 2370 * 2816 * 8 * 4), long.host_metadata_bytes);
}

test "DiffusionGemma whole text model first refinement from real prompt and canvas IDs" {
    try built_architectures.skipUnless(.diffusion_gemma);
    const fixture = @import("antfly_platform").env.getenv("ANTFLY_DIFFUSIONGEMMA_FIRST_REFINEMENT") orelse return error.SkipZigTest;
    try checkOnDevice(fixture, compareFirstTextRefinement);
}

fn compareSoftInput(cb: *const ops.ComputeBackend, fixture: []const u8) !void {
    const env = @import("antfly_platform").env;
    const path = env.getenv("ANTFLY_DIFFUSIONGEMMA_TEXT_GGUF") orelse return error.MissingCheckpoint;
    const target = env.getenv("ANTFLY_DIFFUSIONGEMMA_CONDITIONING_FIXTURE") orelse return error.MissingCheckpoint;
    const allocator = std.testing.allocator;
    const gguf = try stores.GgufStore.initAbsolute(allocator, path);
    defer gguf.tensorStore().deinit();
    gguf.tensorStore().preserveFileCacheOnDeinit();
    const model = try TextModel.loadGguf(cb, allocator, gguf.tensorStore());
    defer model.deinit(cb);
    var reader = try @import("../models/safetensors.zig").MMapReader.openFileAbsolute(allocator, fixture);
    defer reader.deinit();
    var first = try reader.readTensor("first_logits");
    defer first.deinit();
    const vocab = model.cfg.vocab_size;
    const signal = try allocator.alloc(u16, 4 * vocab);
    defer allocator.free(signal);
    for ([_]usize{ 0, 1, 127, 255 }, 0..) |position, row| {
        for (first.asFloat32()[position * vocab ..][0..vocab], signal[row * vocab ..][0..vocab]) |v, *bits| {
            const rounded = @import("antfly_tile").fexpr.roundBf16Value(v / 0.8);
            bits.* = @truncate(@as(u32, @bitCast(rounded)) >> 16);
        }
    }
    const value = try model.projectSignal(cb, signal);
    defer cb.free(value);
    var expected = try @import("../models/safetensors.zig").MMapReader.openFileAbsolute(allocator, target);
    defer expected.deinit();
    try compareAttentionOutput(cb, value, &expected, "signal", 0.02);

    // Cross a tile boundary with a short final tile and compare every value to
    // one untiled contraction, including positions on either side of the join.
    const tiled_input = try allocator.alloc(u16, 19 * vocab);
    defer allocator.free(tiled_input);
    for (0..19) |i| @memcpy(tiled_input[i * vocab ..][0..vocab], signal[(i % 4) * vocab ..][0..vocab]);
    const direct = try model.projectSignalRows(cb, tiled_input);
    defer cb.free(direct);
    const direct_values = try cb.toFloat32(direct, allocator);
    defer allocator.free(direct_values);
    const CancelAfterTile = struct {
        checks: usize = 0,
        fn cancelled(ptr: ?*anyopaque) bool {
            const self: *@This() = @ptrCast(@alignCast(ptr.?));
            self.checks += 1;
            return self.checks == 2;
        }
    };
    var probe = CancelAfterTile{};
    const control = Control{ .cancellation = .{ .ptr = &probe, .is_cancelled_fn = CancelAfterTile.cancelled } };
    try std.testing.expectError(error.Cancelled, model.projectSignalWithControl(cb, tiled_input, &control));
    try std.testing.expectEqual(@as(usize, 2), probe.checks);
    const tiled = try model.projectSignal(cb, tiled_input);
    defer cb.free(tiled);
    try compareAttentionValues(cb, tiled, direct_values, "tiled_soft_embeddings", 0.001);
}

test "DiffusionGemma projects previous processed logits into next canvas soft embeddings" {
    try built_architectures.skipUnless(.diffusion_gemma);
    const fixture = @import("antfly_platform").env.getenv("ANTFLY_DIFFUSIONGEMMA_SIGNAL_REFINEMENT") orelse return error.SkipZigTest;
    try checkOnDevice(fixture, compareSoftInput);
}

fn compareCommittedBlocks(cb: *const ops.ComputeBackend, fixture: []const u8) !void {
    const diffusion = @import("../pipelines/block_diffusion.zig");
    const allocator = std.testing.allocator;
    const path = @import("antfly_platform").env.getenv("ANTFLY_DIFFUSIONGEMMA_TEXT_GGUF") orelse return error.MissingCheckpoint;
    const gguf = try stores.GgufStore.initAbsolute(allocator, path);
    defer gguf.tensorStore().deinit();
    gguf.tensorStore().preserveFileCacheOnDeinit();
    const weights = try TextModel.loadGguf(cb, allocator, gguf.tensorStore());
    defer weights.deinit(cb);
    var reader = try @import("../models/safetensors.zig").MMapReader.openFileAbsolute(allocator, fixture);
    defer reader.deinit();
    var prompt = try reader.readTensor("prompt_ids");
    defer prompt.deinit();
    const Capture = struct {
        blocks: [2]diffusion.Tokens = undefined,
        written: usize = 0,
        published_at: [2]u64 = undefined,

        fn publish(context: *anyopaque, ids: []const u32) !void {
            const self: *@This() = @ptrCast(@alignCast(context));
            if (ids.len != diffusion.canvas_length or self.written == self.blocks.len) return error.InvalidShape;
            @memcpy(&self.blocks[self.written], ids);
            self.published_at[self.written] = @import("antfly_platform").time.monotonicNs();
            self.written += 1;
        }
    };
    var capture = Capture{};
    const started = @import("antfly_platform").time.monotonicNs();
    var request = try diffusion.TextRequest.init(allocator, cb, &weights, prompt.asInt64(), 17, .{ .context = &capture, .publish = Capture.publish });
    defer request.deinit();
    const result = try diffusion.generate(&request, 512, &.{}, .{ .max_steps = 2 });
    const finished = @import("antfly_platform").time.monotonicNs();
    try std.testing.expectEqual(@as(usize, 4), result.decoder_passes);
    try std.testing.expectEqual(@as(usize, 2), result.committed_blocks);
    try std.testing.expectEqual(@as(usize, 512), result.emitted_tokens);
    try std.testing.expectEqual(@as(usize, 2), capture.written);
    for (request.cache) |entry| try std.testing.expectEqual(prompt.asInt64().len + diffusion.canvas_length, entry.positions);
    std.debug.print("DiffusionGemma loaded request first commit {d} ms, total {d} ms\n", .{ (capture.published_at[0] - started) / std.time.ns_per_ms, (finished - started) / std.time.ns_per_ms });
    for (&capture.blocks, 0..) |*block, index| {
        if (@import("antfly_platform").env.getenv("ANTFLY_DIFFUSIONGEMMA_REPORT_TOKEN_IDS") != null)
            std.debug.print("DiffusionGemma block {d} token IDs {any}\n", .{ index, block.* });
        var digest: [32]u8 = undefined;
        std.crypto.hash.sha2.Sha256.hash(std.mem.sliceAsBytes(block), &digest, .{});
        std.debug.print("DiffusionGemma native committed block {d} SHA256 {x}\n", .{ index, &digest });
    }
}

test "DiffusionGemma chunked prompt prefill fills the encoder cache of one chunk" {
    try built_architectures.skipUnless(.diffusion_gemma);
    if (comptime !@import("build_options").enable_cuda) return error.SkipZigTest;
    const path = @import("antfly_platform").env.getenv("ANTFLY_DIFFUSIONGEMMA_TEXT_GGUF") orelse return error.SkipZigTest;
    const a = std.testing.allocator;
    var compute = try @import("../ops/cuda/cuda_compute.zig").CudaCompute.testing.init(a);
    defer compute.deinit();
    const cb = &compute.computeBackend();
    const gguf = try stores.GgufStore.initAbsolute(a, path);
    defer gguf.tensorStore().deinit();
    gguf.tensorStore().preserveFileCacheOnDeinit();
    const weights = try TextModel.loadGguf(cb, a, gguf.tensorStore());
    defer weights.deinit(cb);
    // Past a sliding window (1,024) so trimmed prefixes cross chunk edges.
    const ids = try a.alloc(i64, 1500);
    defer a.free(ids);
    var prng = std.Random.DefaultPrng.init(11);
    for (ids, 0..) |*id, i| id.* = if (i == 0) 2 else 1000 + @as(i64, prng.random().uintLessThan(u32, 200_000));
    var caches: [2][]EncoderLayerCache = undefined;
    for (&caches, [_]usize{ ids.len, 512 }) |*cache, chunk| {
        cache.* = try a.alloc(EncoderLayerCache, weights.layers.len);
        @memset(cache.*, .{});
        try weights.encodePromptChunks(cb, ids, cache.*, null, null, chunk);
    }
    defer for (caches) |cache| {
        for (cache) |*entry| entry.deinit(cb);
        a.free(cache);
    };
    for (caches[0], caches[1], 0..) |whole, chunked, layer| {
        try std.testing.expectEqual(whole.positions, chunked.positions);
        try std.testing.expectEqual(ids.len, chunked.positions);
        var max_error: f32 = 0;
        var sum_squares: f64 = 0;
        var reference_squares: f64 = 0;
        var count: usize = 0;
        for ([_]CT{ whole.prefix.?.key, whole.prefix.?.value }, [_]CT{ chunked.prefix.?.key, chunked.prefix.?.value }) |x, y| {
            const expected = try cb.toFloat32(x, a);
            defer a.free(expected);
            const actual = try cb.toFloat32(y, a);
            defer a.free(actual);
            try std.testing.expectEqual(expected.len, actual.len);
            for (expected, actual) |e, v| {
                max_error = @max(max_error, @abs(e - v));
                sum_squares += @as(f64, e - v) * (e - v);
                reference_squares += @as(f64, e) * e;
            }
            count += expected.len;
        }
        const relative = @sqrt(sum_squares / @max(reference_squares, 1e-30));
        std.debug.print("DiffusionGemma chunked prefill layer {d} KV max difference {d} relative rms {d}\n", .{ layer, max_error, relative });
        // Layer 0's K/V are each row's own projection at its position: a
        // wrong offset or rotary position would show here. Layer 1 attends
        // over the chunked prefix, which must agree up to GEMM rounding (a
        // chunk changes the row extent of each GEMM, never its reduction).
        // Deeper layers inherit routing flips at near-tied experts, which
        // grow on random tokens (about 0.6 relative by layer 29 at 1,500).
        if (layer == 0) try std.testing.expectEqual(@as(f32, 0), max_error);
        if (layer == 1) try std.testing.expect(relative < 1e-3);
    }
}

test "DiffusionGemma real text request refines two blocks and commits the first into every layer" {
    try built_architectures.skipUnless(.diffusion_gemma);
    const fixture = @import("antfly_platform").env.getenv("ANTFLY_DIFFUSIONGEMMA_COMMITTED_FIXTURE") orelse return error.SkipZigTest;
    try checkOnDevice(fixture, compareCommittedBlocks);
}

fn checkCancelledThenLimitedRequest(cb: *const ops.ComputeBackend, fixture: []const u8) !void {
    const diffusion = @import("../pipelines/block_diffusion.zig");
    const allocator = std.testing.allocator;
    const path = @import("antfly_platform").env.getenv("ANTFLY_DIFFUSIONGEMMA_TEXT_GGUF") orelse return error.MissingCheckpoint;
    const gguf = try stores.GgufStore.initAbsolute(allocator, path);
    defer gguf.tensorStore().deinit();
    gguf.tensorStore().preserveFileCacheOnDeinit();
    const weights = try TextModel.loadGguf(cb, allocator, gguf.tensorStore());
    defer weights.deinit(cb);
    var reader = try @import("../models/safetensors.zig").MMapReader.openFileAbsolute(allocator, fixture);
    defer reader.deinit();
    var prompt = try reader.readTensor("prompt_ids");
    defer prompt.deinit();
    const Capture = struct {
        first: ?u32 = null,
        count: usize = 0,
        callbacks: usize = 0,

        fn publish(ctx: *anyopaque, ids: []const u32) !void {
            const self: *@This() = @ptrCast(@alignCast(ctx));
            if (ids.len == 0) return error.EmptyCommit;
            if (self.first == null) self.first = ids[0];
            self.count += ids.len;
            self.callbacks += 1;
        }

        fn cancelled(ctx: ?*anyopaque) bool {
            const self: *const @This() = @ptrCast(@alignCast(ctx.?));
            return self.callbacks > 0;
        }
    };

    var cancelled = Capture{};
    const control = Control{ .cancellation = .{ .ptr = &cancelled, .is_cancelled_fn = Capture.cancelled } };
    {
        var request = try diffusion.TextRequest.init(allocator, cb, &weights, prompt.asInt64(), 17, .{ .context = &cancelled, .publish = Capture.publish, .control = &control });
        defer request.deinit();
        try std.testing.expectError(error.Cancelled, diffusion.generate(&request, 512, &.{}, .{ .max_steps = 2 }));
        try std.testing.expectEqual(@as(usize, 256), cancelled.count);
        try std.testing.expectEqual(@as(usize, 1), cancelled.callbacks);
        for (request.cache) |layer| try std.testing.expectEqual(prompt.asInt64().len, layer.positions);
    }
    var limited = Capture{};
    var retry = try diffusion.TextRequest.init(allocator, cb, &weights, prompt.asInt64(), 17, .{ .context = &limited, .publish = Capture.publish });
    defer retry.deinit();
    const result = try diffusion.generate(&retry, 1, &.{}, .{ .max_steps = 2 });
    try std.testing.expectEqual(.length, result.reason);
    try std.testing.expectEqual(@as(usize, 1), result.emitted_tokens);
    try std.testing.expectEqual(@as(usize, 1), limited.count);
    try std.testing.expectEqual(@as(usize, 1), limited.callbacks);
    try std.testing.expectEqual(cancelled.first.?, limited.first.?);
    for (retry.cache) |layer| try std.testing.expectEqual(prompt.asInt64().len, layer.positions);
}

test "DiffusionGemma real cancellation after publication and bounded retry share loaded weights" {
    try built_architectures.skipUnless(.diffusion_gemma);
    const fixture = @import("antfly_platform").env.getenv("ANTFLY_DIFFUSIONGEMMA_COMMITTED_FIXTURE") orelse return error.SkipZigTest;
    try checkOnDevice(fixture, checkCancelledThenLimitedRequest);
}

test "DiffusionGemma vision projector matches checkpoint image embeddings" {
    try built_architectures.skipUnless(.diffusion_gemma);
    const fixture = @import("antfly_platform").env.getenv("ANTFLY_DIFFUSIONGEMMA_VISION_REFERENCE") orelse return error.SkipZigTest;
    try checkOnDevice(fixture, compareVisionProjection);
}

fn compareVisionProjection(cb: *const ops.ComputeBackend, fixture: []const u8) !void {
    const allocator = std.testing.allocator;
    var projected = try projectFixtureImage(cb, allocator);
    defer projected.deinit();
    var reader = try @import("../models/safetensors.zig").MMapReader.openFileAbsolute(allocator, fixture);
    defer reader.deinit();
    var expected = try reader.readTensor("embeddings");
    defer expected.deinit();
    try std.testing.expectEqual(@as(usize, 1), projected.tokens_per_image.len);
    try std.testing.expectEqualSlices(i64, &.{ @intCast(projected.tokens_per_image[0]), @intCast(projected.hidden_size) }, expected.shape);
    try compareReferenceValues(cb, projected.embeddings, expected.asFloat32(), "image_embeddings", 0.03);
}

fn projectFixtureImage(cb: *const ops.ComputeBackend, allocator: std.mem.Allocator) !@import("gemma4_projector.zig").ProjectedImages {
    const env = @import("antfly_platform").env;
    const projector = env.getenv("ANTFLY_DIFFUSIONGEMMA_VISION_GGUF") orelse return error.MissingCheckpoint;
    const path = env.getenv("ANTFLY_DIFFUSIONGEMMA_VISION_IMAGE") orelse return error.MissingCheckpoint;
    const bytes = try std.Io.Dir.cwd().readFileAlloc(std.testing.io, path, allocator, .limited(64 << 20));
    defer allocator.free(bytes);
    const vision = @import("gemma4_projector.zig");
    const store = try vision.ProjectorStore.openDiffusion(allocator, projector);
    defer store.close();
    return vision.encodeProjectedImagesWithResample(cb, allocator, store, &.{bytes}, .torchvision_bicubic);
}

test "DiffusionGemma projects the committed invoice and counting clip on the device" {
    try built_architectures.skipUnless(.diffusion_gemma);
    const allocator = std.testing.allocator;
    const projector = (try @import("diffusion_gemma_session.zig").testProjectorPath(allocator)) orelse return error.SkipZigTest;
    defer allocator.free(projector);
    try checkOnDevice(projector, projectCommittedMedia);
}

/// Shapes and timestamps the checkpoint's processor gives these inputs: 270
/// rows for the 1,200 x 360 invoice, four 64-row frames at whole seconds for
/// the 256 x 256 clip. Values are checked finite; agreement with the
/// checkpoint is the fixture tests' job.
fn projectCommittedMedia(cb: *const ops.ComputeBackend, projector: []const u8) !void {
    const allocator = std.testing.allocator;
    const vision = @import("gemma4_projector.zig");
    const store = try vision.ProjectorStore.openDiffusion(allocator, projector);
    defer store.close();
    var image = try vision.encodeProjectedImagesWithResample(cb, allocator, store, &.{@embedFile("../models/testdata/lightonocr3/invoice.png")}, .torchvision_bicubic);
    defer image.deinit();
    try std.testing.expectEqualSlices(usize, &.{270}, image.tokens_per_image);
    try std.testing.expectEqual(@as(usize, 2816), image.hidden_size);
    try std.testing.expectEqual(@as(usize, 270 * 2816), image.embeddings.len);
    for (image.embeddings) |v| try std.testing.expect(std.math.isFinite(v));
    var video = try @import("../pipelines/gemma4_video.zig").encode(cb, .{}, allocator, store, @embedFile("../testdata/video/counting-1fps-4s.mp4"));
    defer video.deinit();
    try std.testing.expectEqualSlices(i64, &.{ 0, 1_000_000, 2_000_000, 3_000_000 }, video.timestamps_us);
    try std.testing.expectEqualSlices(usize, &.{ 64, 64, 64, 64 }, video.images.tokens_per_image);
    const data = try cb.toFloat32(video.images.embeddings, allocator);
    defer allocator.free(data);
    try std.testing.expectEqual(@as(usize, 4 * 64 * 2816), data.len);
    for (data) |v| try std.testing.expect(std.math.isFinite(v));
}

test "DiffusionGemma Metal source tower projects an image at each budget and charges a request its largest pass" {
    try built_architectures.skipUnless(.diffusion_gemma);
    if (comptime !@import("build_options").enable_metal) return error.SkipZigTest;
    if (!@import("../backends/metal_runtime.zig").metalDeviceAvailable()) return error.SkipZigTest;
    const allocator = std.testing.allocator;
    const env = @import("antfly_platform").env;
    const projector = (try @import("diffusion_gemma_session.zig").testProjectorPath(allocator)) orelse return error.SkipZigTest;
    defer allocator.free(projector);
    const vision = @import("gemma4_projector.zig");
    const media = @import("../pipelines/diffusion_media.zig");
    const store = try vision.ProjectorStore.openDiffusion(allocator, projector);
    defer store.close();
    store.gguf.tensorStore().preserveFileCacheOnDeinit();
    const image_bytes = if (env.getenv("ANTFLY_DIFFUSIONGEMMA_VISION_IMAGE")) |path|
        try std.Io.Dir.cwd().readFileAlloc(std.testing.io, path, allocator, .limited(64 << 20))
    else
        try allocator.dupe(u8, @embedFile("../models/testdata/lightonocr3/invoice.png"));
    defer allocator.free(image_bytes);

    // Accounting: equal images share one pass, so 8 charge what 1 does.
    for ([_]usize{ 280, 1120 }) |budget| {
        store.max_image_tokens = budget;
        const plan = try media.imagePlan(store, image_bytes, .metal_mps);
        const geometries: [8]vision.Geometry = @splat(plan.geometry);
        const one = try media.imagesWorkspace(store, geometries[0..1], .metal_mps);
        const eight = try media.imagesWorkspace(store, &geometries, .metal_mps);
        std.debug.print("DiffusionGemma image budget {d}: {d} rows, pass workspace {d} MiB device {d} MiB host; 8 images {d} MiB (summed per image {d} MiB)\n", .{ budget, plan.tokens, one.device >> 20, one.host >> 20, eight.device >> 20, (8 * plan.workspace) >> 20 });
        try std.testing.expectEqual(one.device, plan.workspace);
        try std.testing.expectEqual(one.device, eight.device);
        try std.testing.expectEqual(one.host, eight.host);
    }

    const budgets_text = env.getenv("ANTFLY_DIFFUSIONGEMMA_TEST_IMAGE_BUDGETS") orelse return;
    const metal = @import("../ops/metal_compute.zig");
    var weights = @import("../ops/gpu_hosted_store.zig").WeightStore{ .allocator = allocator, .prefix = "", .lazy_weights = .empty };
    defer weights.lazy_weights.deinit(allocator);
    var compute = try metal.MetalCompute.init(allocator, &weights, null);
    defer compute.deinit();
    var provider = (try mps_reference.Provider.openConfigured(allocator, .{ .path = "builtin", .use_qualified_defaults = true })) orelse return error.SkipZigTest;
    defer provider.close();
    try provider.activate();
    const cb = compute.computeBackend();
    var budgets = std.mem.tokenizeScalar(u8, budgets_text, ',');
    while (budgets.next()) |text| {
        const budget = try std.fmt.parseInt(usize, text, 10);
        store.max_image_tokens = budget;
        const start = std.Io.Clock.awake.now(std.testing.io).nanoseconds;
        var projected = try vision.encodeProjectedImagesWithResample(&cb, allocator, store, &.{image_bytes}, .torchvision_bicubic);
        defer projected.deinit();
        const elapsed = std.Io.Clock.awake.now(std.testing.io).nanoseconds - start;
        var digest: [32]u8 = undefined;
        std.crypto.hash.sha2.Sha256.hash(std.mem.sliceAsBytes(projected.embeddings), &digest, .{});
        std.debug.print("DiffusionGemma Metal source tower budget {d}: {d} rows x {d}, {d} ms, embeddings_sha256={x}\n", .{ budget, projected.tokens_per_image[0], projected.hidden_size, @divTrunc(elapsed, std.time.ns_per_ms), &digest });
        for (projected.embeddings) |v| try std.testing.expect(std.math.isFinite(v));
        if (env.getenv("ANTFLY_DIFFUSIONGEMMA_TEST_DUMP_DIR")) |dir| {
            const path = try std.fmt.allocPrint(allocator, "{s}/embeddings-{d}-{d}x{d}.f32", .{ dir, budget, projected.tokens_per_image[0], projected.hidden_size });
            defer allocator.free(path);
            try std.Io.Dir.cwd().writeFile(std.testing.io, .{ .sub_path = path, .data = std.mem.sliceAsBytes(projected.embeddings) });
        }
    }
}

test "DiffusionGemma CUDA source vision tower keeps its projected bits with resident BF16 weights, BF16 score planes and shared inputs" {
    try built_architectures.skipUnless(.diffusion_gemma);
    if (comptime !@import("build_options").enable_cuda) return error.SkipZigTest;
    const allocator = std.testing.allocator;
    const projector = (try @import("diffusion_gemma_session.zig").testProjectorPath(allocator)) orelse return error.SkipZigTest;
    defer allocator.free(projector);
    try checkOnDevice(projector, compareSourceVisionOptions);
}

extern fn setenv(name: [*:0]const u8, value: [*:0]const u8, overwrite: c_int) c_int;
extern fn unsetenv(name: [*:0]const u8) c_int;

const SourceVisionRows = struct {
    image: []f32,
    video: []f32,

    fn deinit(self: SourceVisionRows, allocator: std.mem.Allocator) void {
        allocator.free(self.image);
        allocator.free(self.video);
    }
};

/// The committed invoice and the four-second counting clip (or
/// `ANTFLY_GEMMA4_VIDEO_TEST_CLIP`) through the source-arithmetic tower.
fn projectSourceVision(cb: *const ops.ComputeBackend, allocator: std.mem.Allocator, store: *@import("gemma4_projector.zig").ProjectorStore) !SourceVisionRows {
    const vision = @import("gemma4_projector.zig");
    var image = try vision.encodeProjectedImagesWithResample(cb, allocator, store, &.{@embedFile("../models/testdata/lightonocr3/invoice.png")}, .torchvision_bicubic);
    defer image.deinit();
    const clip = if (@import("antfly_platform").env.getenv("ANTFLY_GEMMA4_VIDEO_TEST_CLIP")) |path|
        try std.Io.Dir.cwd().readFileAlloc(std.testing.io, path, allocator, .limited(16 * 1024 * 1024))
    else
        try allocator.dupe(u8, @embedFile("../testdata/video/counting-1fps-4s.mp4"));
    defer allocator.free(clip);
    var video = try @import("../pipelines/gemma4_video.zig").encode(cb, .{}, allocator, store, clip);
    defer video.deinit();
    const video_rows = try cb.toFloat32(video.images.embeddings, allocator);
    errdefer allocator.free(video_rows);
    return .{ .image = try allocator.dupe(f32, image.embeddings), .video = video_rows };
}

/// Words that differ from `expected` and the relative L2 of the difference.
fn wordDifference(actual: []const f32, expected: []const f32) struct { different: usize, relative_l2: f64 } {
    std.debug.assert(actual.len == expected.len);
    var different: usize = 0;
    var delta: f64 = 0;
    var norm: f64 = 0;
    for (actual, expected) |x, y| {
        if (@as(u32, @bitCast(x)) != @as(u32, @bitCast(y))) different += 1;
        const d = @as(f64, x) - y;
        delta += d * d;
        norm += @as(f64, y) * y;
    }
    return .{ .different = different, .relative_l2 = if (norm == 0) 0 else @sqrt(delta / norm) };
}

fn reportSourceVision(name: []const u8, actual: SourceVisionRows, baseline: SourceVisionRows) bool {
    const image = wordDifference(actual.image, baseline.image);
    const video = wordDifference(actual.video, baseline.video);
    std.debug.print("DiffusionGemma source vision {s}: invoice {d}/{d} words differ (relative L2 {d:.6}), clip {d}/{d} (relative L2 {d:.6})\n", .{ name, image.different, actual.image.len, image.relative_l2, video.different, actual.video.len, video.relative_l2 });
    if (@import("antfly_platform").env.getenv("ANTFLY_DIFFUSIONGEMMA_VISION_REFERENCE")) |path| reference: {
        var reader = @import("../models/safetensors.zig").MMapReader.openFileAbsolute(std.testing.allocator, path) catch break :reference;
        defer reader.deinit();
        var expected = reader.readTensor("embeddings") catch break :reference;
        defer expected.deinit();
        if (expected.asFloat32().len == actual.image.len)
            std.debug.print("DiffusionGemma source vision {s}: invoice against the checkpoint reference, relative L2 {d:.6}\n", .{ name, wordDifference(actual.image, expected.asFloat32()).relative_l2 });
    }
    return image.different == 0 and video.different == 0;
}

/// The source vision tower's default-on attention and projection switches.
/// The baseline turns them all off; the test turns each off alone.
const source_vision_options = [_][:0]const u8{
    "ANTFLY_DIFFUSIONGEMMA_CUDA_COMPACT_VISION_SCORES",
    "ANTFLY_DIFFUSIONGEMMA_CUDA_MASKED_VISION_SOFTMAX",
    "ANTFLY_DIFFUSIONGEMMA_CUDA_PACKED_VISION_SOFTMAX",
    "ANTFLY_DIFFUSIONGEMMA_CUDA_SHARE_VISION_QKV_INPUT",
    "ANTFLY_DIFFUSIONGEMMA_CUDA_SHARE_VISION_GATE_UP_INPUT",
};

/// The tower with resident BF16 matrices (first request uploads, second
/// borrows) must give the per-request F32 path's bits exactly. Each attention
/// switch is reported against the same baseline.
fn compareSourceVisionOptions(cb: *const ops.ComputeBackend, projector: []const u8) !void {
    const allocator = std.testing.allocator;
    const vision = @import("gemma4_projector.zig");
    const cuda = @import("../ops/cuda/cuda_compute.zig");
    const compute: *cuda.CudaCompute = @ptrCast(@alignCast(cb.ptr));
    const previous = arithmetic.setResidentText(true);
    defer _ = arithmetic.setResidentText(previous);
    var saved: [source_vision_options.len]?[:0]u8 = @splat(null);
    defer for (source_vision_options, saved) |name, value| {
        if (value) |owned| {
            _ = setenv(name.ptr, owned.ptr, 1);
            allocator.free(owned);
        }
    };
    for (source_vision_options, &saved) |name, *value| {
        if (@import("antfly_platform").env.getenv(name.ptr)) |current| value.* = try allocator.dupeSentinel(u8, current, 0);
        _ = unsetenv(name.ptr);
    }
    defer for (source_vision_options) |name| {
        _ = unsetenv(name.ptr);
    };

    // The baseline is the tower before this change: per-request F32 weights,
    // broadcast rotary planes rebuilt at every rotation and per-call linear
    // workspaces.
    const baseline = baseline: {
        _ = setenv("ANTFLY_DIFFUSIONGEMMA_VISION_ROTARY_REUSE", "0", 1);
        defer _ = unsetenv("ANTFLY_DIFFUSIONGEMMA_VISION_ROTARY_REUSE");
        _ = setenv("ANTFLY_DIFFUSIONGEMMA_CUDA_CACHE_VISION_LINEAR_WORKSPACE", "0", 1);
        defer _ = unsetenv("ANTFLY_DIFFUSIONGEMMA_CUDA_CACHE_VISION_LINEAR_WORKSPACE");
        // And the F32 score plane: padding bias rows, softmax, round, then the
        // pack in the value GEMM; each projection packs its own input.
        for (source_vision_options) |name| _ = setenv(name.ptr, "0", 1);
        defer for (source_vision_options) |name| {
            _ = unsetenv(name.ptr);
        };
        const store = try vision.ProjectorStore.openDiffusion(allocator, projector);
        defer store.close();
        try std.testing.expect(store.diffusion_source);
        break :baseline try projectSourceVision(cb, allocator, store);
    };
    defer baseline.deinit(allocator);
    _ = reportSourceVision("per-request F32 weights (baseline)", baseline, baseline);

    const store = try vision.ProjectorStore.openDiffusion(allocator, projector);
    defer store.close();
    defer store.releaseResidentWeights(cb);
    store.cuda_resident_bf16_vision = true;
    for ([_][]const u8{ "resident BF16 weights, first request", "resident BF16 weights, second request" }, 0..) |name, request| {
        const uploads = compute.stats.device_alloc_calls;
        const rows = try projectSourceVision(cb, allocator, store);
        defer rows.deinit(allocator);
        try std.testing.expect(reportSourceVision(name, rows, baseline));
        std.debug.print("DiffusionGemma source vision {s}: {d} resident tensors, {d} MiB, {d} device allocations\n", .{ name, store.resident_weights.count(), store.resident_bytes >> 20, compute.stats.device_alloc_calls - uploads });
        if (request == 0) try std.testing.expect(store.resident_bytes > 1 << 30);
    }
    const resident = store.resident_weights.count();
    // Each default turned off alone keeps the bits too.
    for (source_vision_options) |name| {
        _ = setenv(name.ptr, "0", 1);
        defer _ = unsetenv(name.ptr);
        const rows = try projectSourceVision(cb, allocator, store);
        defer rows.deinit(allocator);
        var label: [96]u8 = undefined;
        try std.testing.expect(reportSourceVision(try std.fmt.bufPrint(&label, "{s}=0", .{name}), rows, baseline));
    }
    // Later requests borrowed every weight the first one uploaded.
    try std.testing.expectEqual(resident, store.resident_weights.count());
}

test "DiffusionGemma image conditioned first refinement" {
    try built_architectures.skipUnless(.diffusion_gemma);
    const fixture = @import("antfly_platform").env.getenv("ANTFLY_DIFFUSIONGEMMA_IMAGE_FIRST_REFINEMENT") orelse return error.SkipZigTest;
    try checkOnDevice(fixture, compareInvoiceRefinement);
}

test "DiffusionGemma keeps image peers inside their own delimited span" {
    try built_architectures.skipUnless(.diffusion_gemma);
    const v: VisionPrompt = .{ .start_id = 1, .soft_id = 2, .end_id = 3, .rows = .{ .rows_per_item = &.{ 2, 3 }, .width = 1, .source = .{ .host = &.{ 0, 0, 0, 0, 0 } } } };
    const ids = [_]i64{ 0, 1, 2, 2, 3, 1, 2, 2, 2, 3 };
    const starts = try v.offsets(std.testing.allocator, &ids);
    defer std.testing.allocator.free(starts);
    try std.testing.expectEqualSlices(usize, &.{ 2, 6 }, starts);
    const spans: VisionSpans = .{ .starts = starts, .counts = v.rows.rows_per_item };
    var mask: [10]f32 = @splat(-1);
    spans.allowImagePeers(&mask, 6);
    try std.testing.expectEqualSlices(f32, &.{ -1, -1, -1, -1, -1, -1, 0, 0, 0, -1 }, &mask);
    spans.allowImagePeers(&mask, 5);
    try std.testing.expectEqual(@as(f32, -1), mask[5]);
    try std.testing.expectError(error.ImagePlaceholderCountMismatch, v.offsets(std.testing.allocator, ids[0..8]));
}

test "DiffusionGemma video projector matches ordered checkpoint frame embeddings" {
    try built_architectures.skipUnless(.diffusion_gemma);
    const fixture = @import("antfly_platform").env.getenv("ANTFLY_DIFFUSIONGEMMA_VIDEO_REFERENCE") orelse return error.SkipZigTest;
    try checkOnDevice(fixture, compareVideoProjection);
}

fn projectFixtureVideo(cb: *const ops.ComputeBackend) !@import("gemma4_projector.zig").ProjectedVideo {
    const allocator = std.testing.allocator;
    const env = @import("antfly_platform").env;
    const projector = env.getenv("ANTFLY_DIFFUSIONGEMMA_VISION_GGUF") orelse return error.MissingCheckpoint;
    const path = env.getenv("ANTFLY_DIFFUSIONGEMMA_VIDEO_CLIP") orelse return error.MissingCheckpoint;
    const bytes = try std.Io.Dir.cwd().readFileAlloc(std.testing.io, path, allocator, .limited(256 << 20));
    defer allocator.free(bytes);
    const store = try @import("gemma4_projector.zig").ProjectorStore.openDiffusion(allocator, projector);
    defer store.close();
    return @import("../pipelines/gemma4_video.zig").encode(cb, .{}, allocator, store, bytes);
}

fn compareVideoProjection(cb: *const ops.ComputeBackend, fixture: []const u8) !void {
    const allocator = std.testing.allocator;
    var video = try projectFixtureVideo(cb);
    defer video.deinit();
    var reader = try @import("../models/safetensors.zig").MMapReader.openFileAbsolute(allocator, fixture);
    defer reader.deinit();
    var expected = try reader.readTensor("embeddings");
    defer expected.deinit();
    var prompt = try reader.readTensor("prompt_ids");
    defer prompt.deinit();
    const vision: VisionPrompt = .{ .start_id = 255999, .soft_id = 258884, .end_id = 258882, .rows = video.images.promptRows() };
    const offsets = try vision.offsets(allocator, prompt.asInt64());
    defer allocator.free(offsets);
    try std.testing.expectEqualSlices(i64, &.{ 0, 1_000_000, 2_000_000, 3_000_000 }, video.timestamps_us);
    const data = try cb.toFloat32(video.images.embeddings, allocator);
    defer allocator.free(data);
    try compareReferenceValues(cb, data, expected.asFloat32(), "four_frame_video_embeddings", 0.03);
}

test "DiffusionGemma video conditioned first refinement" {
    try built_architectures.skipUnless(.diffusion_gemma);
    const fixture = @import("antfly_platform").env.getenv("ANTFLY_DIFFUSIONGEMMA_VIDEO_FIRST_REFINEMENT") orelse return error.SkipZigTest;
    try checkOnDevice(fixture, compareVideoRefinement);
}

fn compareVideoRefinement(cb: *const ops.ComputeBackend, fixture: []const u8) !void {
    var video = try projectFixtureVideo(cb);
    defer video.deinit();
    try compareCheckpointRefinement(cb, fixture, .{ .start_id = 255999, .soft_id = 258884, .end_id = 258882, .rows = video.images.promptRows() });
}

test "DiffusionGemma media refinement with source projector rows" {
    try built_architectures.skipUnless(.diffusion_gemma);
    const fixture = @import("antfly_platform").env.getenv("ANTFLY_DIFFUSIONGEMMA_MEDIA_FIRST_REFINEMENT") orelse return error.SkipZigTest;
    try checkOnDevice(fixture, compareSourceVisionRefinement);
}

fn compareSourceVisionRefinement(cb: *const ops.ComputeBackend, fixture: []const u8) !void {
    const allocator = std.testing.allocator;
    const env = @import("antfly_platform").env;
    const rows_path = env.getenv("ANTFLY_DIFFUSIONGEMMA_SOURCE_VISION_ROWS") orelse return error.MissingCheckpoint;
    const Safetensors = @import("../models/safetensors.zig").MMapReader;
    var source = try Safetensors.openFileAbsolute(allocator, rows_path);
    defer source.deinit();
    var embeddings = try source.readTensor("embeddings");
    defer embeddings.deinit();
    if (embeddings.shape.len != 2 or embeddings.shape[1] != 2816) return error.InvalidFixture;
    var reference = try Safetensors.openFileAbsolute(allocator, fixture);
    defer reference.deinit();
    var prompt = try reference.readTensor("prompt_ids");
    defer prompt.deinit();
    const ids = prompt.asInt64();
    const soft_id: i64 = if (std.mem.indexOfScalar(i64, ids, 258884) != null) 258884 else 258880;
    var spans = std.ArrayList(usize).empty;
    defer spans.deinit(allocator);
    var index: usize = 0;
    while (std.mem.indexOfScalarPos(i64, ids, index, soft_id)) |start| {
        index = start + 1;
        while (index < ids.len and ids[index] == soft_id) : (index += 1) {}
        try spans.append(allocator, index - start);
    }
    if (spans.items.len == 0 or embeddings.shape[0] != std.mem.countScalar(i64, ids, soft_id)) return error.InvalidFixture;
    try compareCheckpointRefinement(cb, fixture, .{ .start_id = 255999, .soft_id = soft_id, .end_id = 258882, .rows = .{
        .rows_per_item = spans.items,
        .width = 2816,
        .source = .{ .host = embeddings.asFloat32() },
    } });
}

const built_architectures = @import("built.zig");
