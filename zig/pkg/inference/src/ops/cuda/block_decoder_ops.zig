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

//! The BF16 block decoder ops (`ops.WeightedRowsRmsRequest` and following)
//! on CUDA, over the standalone image `block_decoder_bf16`
//! (`prototypes/block_decoder_bf16.cu`). Its in-place entries (residual
//! add, rotary, SwiGLU, recurrence) run on a copy of their input so each op
//! returns fresh tensors like the Metal family.
const std = @import("std");
const ops = @import("../ops.zig");
const CT = ops.CT;
const compute_mod = @import("cuda_compute.zig");
const CudaCompute = compute_mod.CudaCompute;
const buffer = @import("buffer.zig");
const DeviceBuffer = buffer.DeviceBuffer;
const embedded = @import("embedded_module.zig");
const catalog = @import("../../tile/cuda_standalone.zig");
const launch_abi = @import("launch_abi.zig");

const Program = embedded.EmbeddedModule(struct {
    pub const image = embedded.profile(catalog.block_decoder_bf16).image;
}, catalog.block_decoder_bf16_entries);

const argmax_tile = 4096;

pub const State = struct {
    program: Program = .{},
    ready: bool = false,
    tiles: DeviceBuffer = .{},
    zero_id: DeviceBuffer = .{},
    /// F32 copies of BF16 biases used with F32 outputs, by source address
    /// (biases are model weights that outlive their projections).
    widened: [4]struct { source: u64 = 0, values: DeviceBuffer = .{} } = @splat(.{}),

    fn ensure(self: *State, compute: *CudaCompute) !void {
        if (self.ready) return;
        try self.program.init(&compute.ctx);
        self.zero_id = try DeviceBuffer.allocWithPurpose(&compute.ctx, 4, .model_cache);
        try self.zero_id.copyFromHost(&compute.ctx, &@as([4]u8, @splat(0)));
        self.ready = true;
    }

    fn tileScratch(self: *State, compute: *CudaCompute, bytes: usize) !DeviceBuffer {
        if (self.tiles.len < bytes) {
            self.tiles.free(&compute.ctx);
            self.tiles = try DeviceBuffer.allocWithPurpose(&compute.ctx, bytes, .command_workspace);
        }
        return self.tiles;
    }

    pub fn deinit(self: *State, ctx: anytype) void {
        if (!self.ready) return;
        self.program.deinit(ctx);
        self.tiles.free(ctx);
        self.zero_id.free(ctx);
        for (&self.widened) |*entry| entry.values.free(ctx);
        self.ready = false;
    }
};

fn launch(compute: *CudaCompute, comptime entry: Program.Entry, grid_x: u32, grid_y: u32, threads: u32, arguments: anytype) !void {
    var abi = launch_abi.addresses(arguments);
    try compute.block_decoder.program.launch(&compute.ctx, entry, grid_x, grid_y, threads, &abi);
}

fn bf16Tensor(compute: *CudaCompute, rows: usize, cols: usize) !compute_mod.OwnedF32Output {
    return compute_mod.bf16Output(compute, rows, cols, false);
}

fn publishBf16(output: *compute_mod.OwnedF32Output) CT {
    const result = output.intoTensor();
    compute_mod.tensorFromCt(result).dtype = .bf16;
    return result;
}

fn bufferOf(t: CT) DeviceBuffer {
    return compute_mod.tensorFromCt(t).buffer;
}

pub fn weightedRowsRmsOp(ctx: *anyopaque, request: *const ops.WeightedRowsRmsRequest) anyerror!?CT {
    const self: *CudaCompute = @ptrCast(@alignCast(ctx));
    if (request.width == 0 or request.width > 4096 or request.rows == 0) return null;
    try self.block_decoder.ensure(self);
    var output = try bf16Tensor(self, request.rows, request.width);
    defer output.deinit();
    var out_ptr = output.buffer.ptr;
    var inputs: [4]u64 = undefined;
    for (&inputs, [_]CT{ request.plane0, request.plane1, request.plane2, request.plane3 }) |*ptr, plane| ptr.* = bufferOf(plane).ptr;
    var alpha = request.weights;
    var gamma = bufferOf(request.gamma).ptr;
    var columns = request.width;
    var eps = request.epsilon;
    try launch(self, .mix_rms, request.rows, 1, 128, .{ &out_ptr, &inputs, &alpha, &gamma, &columns, &eps });
    return publishBf16(&output);
}

pub fn residualAddRmsOp(ctx: *anyopaque, request: *const ops.ResidualAddRmsRequest) anyerror!?ops.ResidualAddRmsResult {
    const self: *CudaCompute = @ptrCast(@alignCast(ctx));
    if (request.width == 0 or request.width > 4096 or request.rows == 0) return null;
    try self.block_decoder.ensure(self);
    const bytes = @as(usize, request.rows) * request.width * 2;
    var sum = try bf16Tensor(self, request.rows, request.width);
    defer sum.deinit();
    var normed = try bf16Tensor(self, request.rows, request.width);
    defer normed.deinit();
    try sum.buffer.copyFromDevice(&self.ctx, bufferOf(request.residual), bytes);
    var ptrs = [_]u64{ normed.buffer.ptr, sum.buffer.ptr, bufferOf(request.update).ptr, bufferOf(request.gamma).ptr };
    var columns = request.width;
    var eps = request.epsilon;
    try launch(self, .add_rms, request.rows, 1, 128, .{ &ptrs[0], &ptrs[1], &ptrs[2], &ptrs[3], &columns, &eps });
    const sum_ct = publishBf16(&sum);
    return .{ .sum = sum_ct, .normed = publishBf16(&normed) };
}

pub fn headRmsRopeOp(ctx: *anyopaque, request: *const ops.HeadRmsRopeRequest) anyerror!?CT {
    const self: *CudaCompute = @ptrCast(@alignCast(ctx));
    if (request.rows == 0 or request.heads == 0) return null;
    try self.block_decoder.ensure(self);
    var output = try bf16Tensor(self, request.rows, @as(usize, request.heads) * 128);
    defer output.deinit();
    try output.buffer.copyFromDevice(&self.ctx, bufferOf(request.input), @as(usize, request.rows) * request.heads * 128 * 2);
    var data = output.buffer.ptr;
    var gamma = bufferOf(request.gamma).ptr;
    var heads = request.heads;
    var start = request.start;
    var theta = request.theta;
    var eps = request.epsilon;
    try launch(self, .rope, request.rows, request.heads, 64, .{ &data, &gamma, &heads, &start, &theta, &eps });
    return publishBf16(&output);
}

pub fn swigluBf16Op(ctx: *anyopaque, request: *const ops.SwigluBf16Request) anyerror!?CT {
    const self: *CudaCompute = @ptrCast(@alignCast(ctx));
    if (request.values == 0) return null;
    try self.block_decoder.ensure(self);
    var output = try bf16Tensor(self, 1, request.values);
    defer output.deinit();
    try output.buffer.copyFromDevice(&self.ctx, bufferOf(request.gate), @as(usize, request.values) * 2);
    var gate = output.buffer.ptr;
    var up = bufferOf(request.up).ptr;
    var count = request.values;
    try launch(self, .swiglu, (count + 255) / 256, 1, 256, .{ &gate, &up, &count });
    return publishBf16(&output);
}

pub fn blockGqaAttentionOp(ctx: *anyopaque, request: *const ops.BlockGqaAttentionRequest) anyerror!?CT {
    const self: *CudaCompute = @ptrCast(@alignCast(ctx));
    if (request.rows == 0 or request.key_count == 0 or request.kv_heads == 0 or request.q_heads % request.kv_heads != 0) return null;
    try self.block_decoder.ensure(self);
    var output = try bf16Tensor(self, request.rows, @as(usize, request.q_heads) * 128);
    defer output.deinit();
    const kv_offset = @as(u64, request.first_key) * request.kv_heads * 128 * 2;
    var ptrs = [_]u64{ output.buffer.ptr, bufferOf(request.query).ptr, bufferOf(request.keys).ptr + kv_offset, bufferOf(request.values).ptr + kv_offset };
    var nq = request.q_heads;
    var nk = request.kv_heads;
    var keys = request.key_count;
    try launch(self, .attention, request.rows, request.q_heads, 128, .{ &ptrs[0], &ptrs[1], &ptrs[2], &ptrs[3], &nq, &nk, &keys });
    return publishBf16(&output);
}

pub fn lowRankRecurrentGateOp(ctx: *anyopaque, request: *const ops.LowRankRecurrentGateRequest) anyerror!?ops.LowRankRecurrentGateResult {
    const self: *CudaCompute = @ptrCast(@alignCast(ctx));
    if (request.rank == 0 or request.rank > 1024) return null;
    try self.block_decoder.ensure(self);
    var state = try bf16Tensor(self, 1, request.rank);
    defer state.deinit();
    var latent = try bf16Tensor(self, 1, request.rank);
    defer latent.deinit();
    try state.buffer.copyFromDevice(&self.ctx, bufferOf(request.state), @as(usize, request.rank) * 2);
    var ptrs = [_]u64{ state.buffer.ptr, latent.buffer.ptr, bufferOf(request.raw).ptr };
    var rank = request.rank;
    try launch(self, .recurrent, 1, 1, rank, .{ &ptrs[0], &ptrs[1], &ptrs[2], &rank });
    const state_ct = publishBf16(&state);
    return .{ .state = state_ct, .latent = publishBf16(&latent) };
}

pub fn indexedRowGatherOp(ctx: *anyopaque, request: *const ops.IndexedRowGatherRequest) anyerror!?CT {
    const self: *CudaCompute = @ptrCast(@alignCast(ctx));
    if (request.width == 0 or request.row_count == 0) return null;
    try self.block_decoder.ensure(self);
    var output = try bf16Tensor(self, 1, request.width);
    defer output.deinit();
    var addresses = [_]u64{ output.buffer.ptr, bufferOf(request.table).ptr, bufferOf(request.index).ptr + @as(u64, request.index_element) * 4 };
    var rows = request.row_count;
    var columns = request.width;
    try launch(self, .gather_row, (columns + 127) / 128, 1, 128, .{ &addresses[0], &addresses[1], &addresses[2], &rows, &columns });
    return publishBf16(&output);
}

pub fn softcappedSumArgmaxOp(ctx: *anyopaque, request: *const ops.SoftcappedSumArgmaxRequest) anyerror!bool {
    const self: *CudaCompute = @ptrCast(@alignCast(ctx));
    if (request.count == 0 or !(request.cap > 0)) return false;
    try self.block_decoder.ensure(self);
    var tiles = (request.count - 1) / argmax_tile + 1;
    const scratch = try self.block_decoder.tileScratch(self, @as(usize, tiles) * 8);
    var ptrs = [_]u64{ scratch.ptr, bufferOf(request.base).ptr, bufferOf(request.bias).ptr, bufferOf(request.destination).ptr + @as(u64, request.destination_index) * 4 };
    var vocab = request.count;
    var cap = request.cap;
    try launch(self, .argmax_tiles, tiles, 1, 256, .{ &ptrs[0], &ptrs[1], &ptrs[2], &vocab, &cap });
    try launch(self, .argmax_merge, 1, 1, 256, .{ &ptrs[3], &ptrs[0], &tiles });
    return true;
}

pub fn copyRowsOp(ctx: *anyopaque, request: *const ops.CopyRowsRequest) anyerror!bool {
    const self: *CudaCompute = @ptrCast(@alignCast(ctx));
    const cb = self.computeBackend();
    return cb.copyElements(&.{
        .dst = request.dst,
        .dst_first = @as(usize, request.dst_row) * request.width,
        .src = request.src,
        .src_first = @as(usize, request.src_row) * request.width,
        .count = @as(usize, request.rows) * request.width,
    });
}

/// `bf16Linear` with a BF16 bias: BF16 outputs take it directly; F32
/// outputs widen it to an F32 row first (cuBLASLt's F32-output bias).
pub fn biasedBf16Linear(self: *CudaCompute, request: *const ops.Bf16LinearRequest) !?CT {
    const blas = if (self.cublaslt) |*value| value else return null;
    if (request.softcap > 0) return null;
    try self.block_decoder.ensure(self);
    const bias = bufferOf(request.bias.?);
    var output = try compute_mod.bf16Output(self, request.rows, request.out_width, request.f32_output);
    defer output.deinit();
    const workspace = compute_mod.cublasLtWorkspace(self);
    const input = bufferOf(request.input);
    const weight = bufferOf(request.weight);
    if (request.f32_output) {
        const bytes = @as(usize, request.out_width) * 4;
        const state = &self.block_decoder;
        const slot = for (&state.widened) |*entry| {
            if (entry.source == bias.ptr and entry.values.len == bytes) break entry;
        } else blk: {
            const entry = for (&state.widened) |*entry| {
                if (entry.source == 0) break entry;
            } else &state.widened[0];
            entry.values.free(&self.ctx);
            entry.values = try DeviceBuffer.allocWithPurpose(&self.ctx, bytes, .model_cache);
            try self.kernels.launchEmbeddingLookupI32Bf16WeightF32(&self.ctx, entry.values, bias, state.zero_id, 1, request.out_width, 1);
            entry.source = bias.ptr;
            break :blk entry;
        };
        try blas.matmulBf16WeightBiasF32Out(&self.ctx, output.buffer, input, weight, slot.values, workspace, request.rows, request.in_width, request.out_width);
        return output.intoTensor();
    }
    try blas.matmulBf16WeightBiasBf16Out(&self.ctx, output.buffer, input, weight, bias, workspace, request.rows, request.in_width, request.out_width);
    return publishBf16(&output);
}
