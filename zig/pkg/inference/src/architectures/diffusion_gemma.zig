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
};

fn roundBf16(cb: *const ops.ComputeBackend, input: CT) !CT {
    return (try cb.tryRoundBf16F32(input)) orelse error.UnsupportedBackendOp;
}

fn publishBf16(cb: *const ops.ComputeBackend, owned: CT) !CT {
    defer cb.free(owned);
    return roundBf16(cb, owned);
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

const GptConfig = @import("../models/gpt.zig").Config;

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
        // CUDA reads every BF16 bank on the device, on any compute
        // capability: the file's pages mapped for the device where the load
        // funded them as host pages (a coherent SM 12.1 device whose
        // admission could not fund an upload), otherwise an upload.
        if (@import("build_options").enable_cuda and cb.isDirect(.cuda) and t.tensor_type == .known and t.tensor_type.known == .BF16) {
            const compute: *@import("../ops/cuda/cuda_compute.zig").CudaCompute = @ptrCast(@alignCast(cb.ptr));
            if (matrix.mapping != null and matrix.fd != null)
                matrix.resident = try compute.tryMapBf16Bank(matrix.bytes, matrix.mapping.?, matrix.fd.?, matrix.file_offset);
            const mapped = matrix.resident != null;
            if (!mapped) matrix.resident = try compute.uploadBf16Bank(matrix.bytes, matrix.mapping, matrix.fd, .expert);
            std.log.debug("diffusion CUDA BF16 expert bank {s} storage={s} bytes={d}", .{ name, if (mapped) "mapped" else "upload", matrix.bytes.len });
        }
        return matrix;
    }
};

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
};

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
};

pub const DecoderAttentionWeights = struct {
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
};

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

    /// A text prompt longer than this runs through the layers in chunks of
    /// this many rows, each extending the encoder cache, so the routed
    /// experts' activations stay bounded while each chunk still amortizes
    /// one pass over the expert banks. Media prompts run as one chunk.
    pub const prompt_chunk_rows: usize = 8192;
};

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

/// The resident BF16 text weights a serving session loads on this device
/// (CUDA SM 12.1 with the canonical checkpoint), for checkpoint tests.
fn testResidentText(cb: *const ops.ComputeBackend, store: stores.TensorStore) !bool {
    if (comptime !@import("build_options").enable_cuda) return false;
    if (!cb.isDirect(.cuda)) return false;
    const compute: *@import("../ops/cuda/cuda_compute.zig").CudaCompute = @ptrCast(@alignCast(cb.ptr));
    const cfg = try @import("model_definition.zig").diffusionGemmaBackboneFromStore(std.testing.allocator, store);
    return arithmetic.residentTextQualified(store, cfg.num_hidden_layers, cfg.num_experts_per_tok, compute.ctx.info.compute_major, compute.ctx.info.compute_minor);
}

/// The planned forward over `weights` for a checkpoint test; skips where
/// the backend cannot hold the expert banks.
fn testPlanned(cb: *const ops.ComputeBackend, allocator: std.mem.Allocator, weights: *const TextModel) !*@import("diffusion_gemma_ops.zig").Planned {
    const planned_forward = @import("diffusion_gemma_ops.zig");
    if (!planned_forward.supported(cb, weights)) return error.SkipZigTest;
    return planned_forward.Planned.create(allocator, cb.*, weights);
}

fn compareCommittedBlocks(cb: *const ops.ComputeBackend, fixture: []const u8) !void {
    const diffusion = @import("../pipelines/block_diffusion.zig");
    const allocator = std.testing.allocator;
    const path = @import("antfly_platform").env.getenv("ANTFLY_DIFFUSIONGEMMA_TEXT_GGUF") orelse return error.MissingCheckpoint;
    const gguf = try stores.GgufStore.initAbsolute(allocator, path);
    defer gguf.tensorStore().deinit();
    gguf.tensorStore().preserveFileCacheOnDeinit();
    const previous_resident = arithmetic.setResidentText(try testResidentText(cb, gguf.tensorStore()));
    defer _ = arithmetic.setResidentText(previous_resident);
    const weights = try TextModel.loadGguf(cb, allocator, gguf.tensorStore());
    defer weights.deinit(cb);
    const planned = try testPlanned(cb, allocator, &weights);
    defer planned.destroy();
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
    var request = try diffusion.TextRequest.init(allocator, cb, planned, prompt.asInt64(), 17, .{ .context = &capture, .publish = Capture.publish });
    defer request.deinit();
    const result = try diffusion.generate(&request, 512, &.{}, .{ .max_steps = 2 });
    const finished = @import("antfly_platform").time.monotonicNs();
    try std.testing.expectEqual(@as(usize, 4), result.decoder_passes);
    try std.testing.expectEqual(@as(usize, 2), result.committed_blocks);
    try std.testing.expectEqual(@as(usize, 512), result.emitted_tokens);
    try std.testing.expectEqual(@as(usize, 2), capture.written);
    try std.testing.expectEqual(prompt.asInt64().len + diffusion.canvas_length, request.planned_cache.positions);
    std.debug.print("DiffusionGemma loaded request first commit {d} ms, total {d} ms\n", .{ (capture.published_at[0] - started) / std.time.ns_per_ms, (finished - started) / std.time.ns_per_ms });
    for (&capture.blocks, 0..) |*block, index| {
        if (@import("antfly_platform").env.getenv("ANTFLY_DIFFUSIONGEMMA_REPORT_TOKEN_IDS") != null)
            std.debug.print("DiffusionGemma block {d} token IDs {any}\n", .{ index, block.* });
        var digest: [32]u8 = undefined;
        std.crypto.hash.sha2.Sha256.hash(std.mem.sliceAsBytes(block), &digest, .{});
        std.debug.print("DiffusionGemma native committed block {d} SHA256 {x}\n", .{ index, &digest });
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
    const previous_resident = arithmetic.setResidentText(try testResidentText(cb, gguf.tensorStore()));
    defer _ = arithmetic.setResidentText(previous_resident);
    const weights = try TextModel.loadGguf(cb, allocator, gguf.tensorStore());
    defer weights.deinit(cb);
    const planned = try testPlanned(cb, allocator, &weights);
    defer planned.destroy();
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
        var request = try diffusion.TextRequest.init(allocator, cb, planned, prompt.asInt64(), 17, .{ .context = &cancelled, .publish = Capture.publish, .control = &control });
        defer request.deinit();
        try std.testing.expectError(error.Cancelled, diffusion.generate(&request, 512, &.{}, .{ .max_steps = 2 }));
        try std.testing.expectEqual(@as(usize, 256), cancelled.count);
        try std.testing.expectEqual(@as(usize, 1), cancelled.callbacks);
        try std.testing.expectEqual(prompt.asInt64().len, request.planned_cache.positions);
    }
    var limited = Capture{};
    var retry = try diffusion.TextRequest.init(allocator, cb, planned, prompt.asInt64(), 17, .{ .context = &limited, .publish = Capture.publish });
    defer retry.deinit();
    const result = try diffusion.generate(&retry, 1, &.{}, .{ .max_steps = 2 });
    try std.testing.expectEqual(.length, result.reason);
    try std.testing.expectEqual(@as(usize, 1), result.emitted_tokens);
    try std.testing.expectEqual(@as(usize, 1), limited.count);
    try std.testing.expectEqual(@as(usize, 1), limited.callbacks);
    try std.testing.expectEqual(cancelled.first.?, limited.first.?);
    try std.testing.expectEqual(prompt.asInt64().len, retry.planned_cache.positions);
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

test "DiffusionGemma finds each image span after its start marker" {
    try built_architectures.skipUnless(.diffusion_gemma);
    const v: VisionPrompt = .{ .start_id = 1, .soft_id = 2, .end_id = 3, .rows = .{ .rows_per_item = &.{ 2, 3 }, .width = 1, .source = .{ .host = &.{ 0, 0, 0, 0, 0 } } } };
    const ids = [_]i64{ 0, 1, 2, 2, 3, 1, 2, 2, 2, 3 };
    const starts = try v.offsets(std.testing.allocator, &ids);
    defer std.testing.allocator.free(starts);
    try std.testing.expectEqualSlices(usize, &.{ 2, 6 }, starts);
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

const built_architectures = @import("built.zig");
