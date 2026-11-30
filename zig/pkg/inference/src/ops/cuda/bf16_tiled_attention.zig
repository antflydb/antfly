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

//! Caller-owned tiled BF16 attention. Physical source rows remain present in
//! Q/K/V and output; only keys outside the logical prefix are masked. Every
//! workspace region belongs to the admitted invocation/arena, not a lazy pool.
const std = @import("std");
const Context = @import("context.zig").CudaContext;
const buffer = @import("buffer.zig");
const Buffer = buffer.DeviceBuffer;
const Region = buffer.ByteSpan;
const Blas = @import("cublaslt.zig").CublasLt;
const Module = @import("encoder_multimodal.zig").Module;
const SourceRows = @import("../kernel_geometry.zig").SourceGemmRows;

pub const tile_rows: usize = 1024;

// Keep every BF16 head plane 256-byte aligned, including odd key lengths.
fn queryCapacity(sequence: usize) usize {
    return std.mem.alignForward(usize, @min(sequence, tile_rows), Buffer.allocation_alignment / @sizeOf(u16));
}

pub const WorkspaceLayout = struct {
    scores: Region,
    probabilities: Region,
    library: Region,
    bytes: usize,

    pub fn resolve(sequence: usize, heads: usize, library_bytes: usize) !WorkspaceLayout {
        if (sequence == 0 or sequence > 8192 or heads == 0 or heads > 64) return error.InvalidShape;
        const scores = try std.math.mul(usize, try std.math.mul(usize, heads, queryCapacity(sequence)), sequence);
        var cursor: usize = 0;
        const score_region = try Region.append(&cursor, try std.math.mul(usize, scores, @sizeOf(f32)), 256);
        const probability_region = try Region.append(&cursor, try std.math.mul(usize, scores, @sizeOf(u16)), 256);
        const library_region = try Region.append(&cursor, library_bytes, 256);
        return .{ .scores = score_region, .probabilities = probability_region, .library = library_region, .bytes = try Region.alignedEnd(cursor, 256) };
    }
};

pub const Plan = struct {
    batch: usize,
    source: SourceRows,
    heads: usize,
    head_dim: usize,
    hidden: usize,
    image_bytes: usize,
    tensor_bytes: usize,
    score_stride: usize,
    workspace: WorkspaceLayout,

    pub fn resolve(batch: usize, source: SourceRows, heads: usize, head_dim: usize, library_bytes: usize) !Plan {
        try source.validate();
        if (batch == 0 or head_dim != 64) return error.InvalidShape;
        const workspace = try WorkspaceLayout.resolve(source.physical, heads, library_bytes);
        const hidden = try std.math.mul(usize, heads, head_dim);
        const image_bytes = try std.math.mul(usize, try std.math.mul(usize, source.physical, hidden), @sizeOf(u16));
        return .{ .batch = batch, .source = source, .heads = heads, .head_dim = head_dim, .hidden = hidden, .image_bytes = image_bytes, .tensor_bytes = try std.math.mul(usize, batch, image_bytes), .score_stride = try std.math.mul(usize, queryCapacity(source.physical), source.physical), .workspace = workspace };
    }

    fn validate(self: Plan, output: Buffer, q: Buffer, k: Buffer, v: Buffer, scratch: Buffer) !void {
        // Re-resolve public value metadata before any context/library access.
        const expected = try resolve(self.batch, self.source, self.heads, self.head_dim, self.workspace.library.bytes);
        if (!std.meta.eql(self, expected)) return error.InvalidShape;
        try buffer.validateRegions(5, .{ q, k, v, output, scratch }, .{ self.tensor_bytes, self.tensor_bytes, self.tensor_bytes, self.tensor_bytes, self.workspace.bytes }, .{ 2, 2, 2, 2, 256 }, 3);
    }

    /// Metadata-only eligibility: false means ordinary warm execution must
    /// populate the exact immutable full/tail plans before graph capture.
    pub fn captureReady(self: Plan, ctx: *Context, blas: *Blas, output: Buffer, q: Buffer, k: Buffer, v: Buffer, scratch: Buffer) !bool {
        try self.validate(output, q, k, v, scratch);
        return self.walk(true, ctx, blas, null, output, q, k, v, scratch);
    }

    /// A capture preflights all exact QK and PV descriptors before submitting
    /// the first tile. Ordinary execution can learn them in the bounded cache.
    pub fn run(self: Plan, ctx: *Context, blas: *Blas, module: *Module, output: Buffer, q: Buffer, k: Buffer, v: Buffer, scratch: Buffer) !void {
        try self.validate(output, q, k, v, scratch);
        if (try ctx.streamCaptureActive() and !try self.walk(true, ctx, blas, null, output, q, k, v, scratch)) return error.CublasLtUnsupported;
        _ = try self.walk(false, ctx, blas, module, output, q, k, v, scratch);
    }

    fn gemm(comptime preflight: bool, arguments: anytype, alpha: f32) !bool {
        if (preflight) return @call(.auto, Blas.hasBf16AttentionPlan, arguments);
        try @call(.auto, Blas.matmulEmbeddingGemma2Attention, arguments ++ .{alpha});
        return true;
    }

    fn walk(self: Plan, comptime preflight: bool, ctx: *Context, blas: *Blas, module: if (preflight) @TypeOf(null) else *Module, output: Buffer, q: Buffer, k: Buffer, v: Buffer, scratch: Buffer) !bool {
        const scores = try self.workspace.scores.view(scratch);
        const probabilities = try self.workspace.probabilities.view(scratch);
        const library = try self.workspace.library.view(scratch);
        const sequence = self.source.physical;
        for (0..self.batch) |image| {
            const base = image * self.image_bytes;
            const ki = try k.borrowRange(base, self.image_bytes);
            const vi = try v.borrowRange(base, self.image_bytes);
            var query: usize = 0;
            while (query < sequence) : (query += tile_rows) {
                const rows = @min(tile_rows, sequence - query);
                const offset = query * self.hidden * @sizeOf(u16);
                const qi = try q.borrowRange(base + offset, self.image_bytes - offset);
                const oi = try output.borrowRange(base + offset, self.image_bytes - offset);
                // The tower has scaled Q by sqrt(64). Undo that scale in QK.
                if (!try gemm(preflight, .{ blas, ctx, scores, qi, ki, library, rows, sequence, self.head_dim, self.hidden, self.hidden, sequence, self.heads, self.head_dim, self.head_dim, self.score_stride, false, true, true }, 1.0 / 8.0)) return false;
                if (!preflight) try module.launchSourceAttentionSoftmax(ctx, probabilities, scores, @intCast(sequence), @intCast(self.source.logical), @intCast(query), @intCast(rows), @intCast(self.heads), @intCast(queryCapacity(sequence)));
                if (!try gemm(preflight, .{ blas, ctx, oi, probabilities, vi, library, rows, self.head_dim, sequence, sequence, self.hidden, self.hidden, self.heads, self.score_stride, self.head_dim, self.head_dim, false, false, false }, 1.0)) return false;
            }
        }
        return true;
    }
};

test "tiled BF16 attention sizes full source rows and reuses workspace across batch" {
    const one = try Plan.resolve(1, .{ .logical = 2340, .physical = 2520 }, 12, 64, 0);
    const eight = try Plan.resolve(8, .{ .logical = 2340, .physical = 2520 }, 12, 64, 0);
    try std.testing.expectEqual(@as(usize, 185794560), one.workspace.bytes);
    try std.testing.expectEqual(one.workspace.bytes, eight.workspace.bytes);
    try std.testing.expectEqual(one.tensor_bytes * 8, eight.tensor_bytes);
    try std.testing.expectEqual(@as(usize, 3870720), one.image_bytes);
    const with_library = try Plan.resolve(1, one.source, 12, 64, 32 * 1024 * 1024);
    try std.testing.expectEqual(one.workspace.bytes + 32 * 1024 * 1024, with_library.workspace.bytes);
    try std.testing.expectEqual(@as(usize, 0), with_library.workspace.library.offset % 256);
    try std.testing.expectError(error.InvalidShape, Plan.resolve(1, .{ .logical = 2521, .physical = 2520 }, 12, 64, 0));
    try std.testing.expectError(error.InvalidShape, Plan.resolve(1, .{ .logical = 1, .physical = 8193 }, 12, 64, 0));
    try std.testing.expectError(error.InvalidShape, Plan.resolve(1, .{ .logical = 1, .physical = 1 }, 65, 64, 0));
    try std.testing.expectError(error.InvalidShape, Plan.resolve(1, .{ .logical = 1, .physical = 1 }, 12, 32, 0));
    try std.testing.expectError(error.Overflow, WorkspaceLayout.resolve(3136, 12, std.math.maxInt(usize)));
}

test "short tiled BF16 attention keeps aligned head planes and the actual key stride" {
    for ([_]usize{ 1, 127, 128, 129, 1023, 1024, 1025 }, [_]usize{ 128, 128, 128, 256, 1024, 1024, 1024 }) |sequence, capacity| {
        const plan = try Plan.resolve(2, .{ .logical = 1, .physical = sequence }, 3, 64, 0);
        try std.testing.expectEqual(capacity * sequence, plan.score_stride);
        try std.testing.expectEqual(0, plan.score_stride * 2 % 256);
        try std.testing.expectEqual(3 * plan.score_stride * 6, plan.workspace.bytes);
    }
}

test "tiled BF16 attention rejects malformed buffers before context access" {
    const plan = try Plan.resolve(1, .{ .logical = 1, .physical = 2 }, 1, 64, 0);
    const q: Buffer = .{ .ptr = 0x1000, .len = plan.tensor_bytes };
    const k: Buffer = .{ .ptr = 0x2000, .len = plan.tensor_bytes };
    const v: Buffer = .{ .ptr = 0x3000, .len = plan.tensor_bytes };
    const out: Buffer = .{ .ptr = 0x4000, .len = plan.tensor_bytes };
    const scratch: Buffer = .{ .ptr = 0x10000, .len = plan.workspace.bytes };
    try plan.validate(out, q, k, v, scratch);
    try std.testing.expectError(error.InvalidShape, plan.validate(q, q, k, v, scratch));
    var malformed = plan;
    malformed.score_stride += 1;
    try std.testing.expectError(error.InvalidShape, malformed.run(undefined, undefined, undefined, out, q, k, v, scratch));
    var short = q;
    short.len -= 1;
    try std.testing.expectError(error.InvalidShape, plan.run(undefined, undefined, undefined, out, short, k, v, scratch));
}
