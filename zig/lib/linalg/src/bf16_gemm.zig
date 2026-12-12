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
const builtin = @import("builtin");
const pool = @import("pool.zig");

pub const compiled = builtin.os.tag == .linux and builtin.cpu.arch == .aarch64;
const target_bf16 = compiled and std.Target.aarch64.featureSetHas(builtin.cpu.features, .bf16);
const bf16_asm = if (target_bf16) "" else ".arch_extension bf16\n\t";

pub fn supported() bool {
    return armFeature(target_bf16, 1 << 14);
}

pub fn supportsInt8() bool {
    return armFeature(compiled and std.Target.aarch64.featureSetHas(builtin.cpu.features, .i8mm), 1 << 13);
}

fn armFeature(comptime target_has_feature: bool, mask: usize) bool {
    if (comptime !compiled) return false;
    if (comptime target_has_feature) return true;
    if (builtin.link_libc) return std.c.getauxval(std.elf.AT.HWCAP2) & mask != 0;
    // Zig initializes auxv for libc-free executables. A library can be
    // loaded by a different runtime, in which case keep the F32 fallback.
    const auxv = std.os.linux.elf_aux_maybe orelse return false;
    var i: usize = 0;
    while (auxv[i].a_type != std.elf.AT.NULL) : (i += 1) {
        if (auxv[i].a_type == std.elf.AT.HWCAP2) return auxv[i].a_un.a_val & mask != 0;
    }
    return false;
}

const Half = @Vector(4, u16);
pub const Packed = @Vector(8, u16);
const Four = @Vector(4, f32);

inline fn narrow(x: Four) Half {
    return asm (bf16_asm ++ "bfcvtn %[out].4h, %[x].4s"
        : [out] "=w" (-> Half),
        : [x] "w" (x),
    );
}

pub inline fn pair(x: Four, y: Four) Packed {
    return @shuffle(u16, narrow(x), narrow(y), [8]i32{ 0, 1, 2, 3, -1, -2, -3, -4 });
}

// Both operands consist of four contiguous values from each of two rows.
// The four F32 accumulator lanes are the row-major 2 x 2 product.
inline fn accumulate(a: Packed, b: Packed, c: Four) Four {
    var result = c;
    asm (bf16_asm ++ "bfmmla %[c].4s, %[a].8h, %[b].8h"
        : [c] "+w" (result),
        : [a] "w" (a),
          [b] "w" (b),
    );
    return result;
}

pub fn product(comptime scale: f32, left: []const Packed, right: []const Packed, depth: usize, output: []f32, stride: usize) void {
    tileProduct(.bf16, scale, left, right, depth, output, stride, null);
}

pub const Operands = enum { bf16, symmetric_i8 };

const I32x4 = @Vector(4, i32);
const Bytes = @Vector(16, i8);

inline fn integerAccumulate(a: Packed, b: Packed, c: I32x4) I32x4 {
    var result = c;
    asm (".arch_extension i8mm\n\tsmmla %[c].4s, %[a].16b, %[b].16b"
        : [c] "+w" (result),
        : [a] "w" (@as(Bytes, @bitCast(a))),
          [b] "w" (@as(Bytes, @bitCast(b))),
    );
    return result;
}

pub fn panelSize(comptime operands: Operands, depth: usize) usize {
    // Two vectors after the integer data hold the eight row scales.
    return if (operands == .symmetric_i8) depth / 2 + 2 else depth;
}

pub fn tileProduct(comptime operands: Operands, comptime scale: f32, left: []const Packed, right: []const Packed, depth: usize, output: []f32, stride: usize, bias: ?*const [8]f32) void {
    const integer = operands == .symmetric_i8;
    const Scalar = if (integer) i32 else f32;
    const Acc = @Vector(4, Scalar);
    var sums: [4][4]Acc = @splat(@splat(@splat(0)));
    const elements = if (integer) depth / 2 else depth;
    var offset: usize = 0;
    while (offset < elements) : (offset += 4) {
        inline for (0..4) |r| {
            const a = left[offset + r];
            inline for (0..4) |c| sums[r][c] = if (integer)
                integerAccumulate(a, right[offset + c], sums[r][c])
            else
                accumulate(a, right[offset + c], sums[r][c]);
        }
    }
    inline for (0..4) |r| {
        inline for (0..2) |g| {
            const a = sums[r][2 * g];
            const b = sums[r][2 * g + 1];
            inline for (0..2) |h| {
                const values = @shuffle(Scalar, a, b, if (h == 0) [4]i32{ 0, 1, -1, -2 } else [4]i32{ 2, 3, -3, -4 });
                const row = 2 * r + h;
                const result = if (integer) rescale: {
                    const row_scales: Four = @bitCast(left[elements + row / 4]);
                    const col_scales: Four = @bitCast(right[elements + g]);
                    break :rescale @as(Four, @floatFromInt(values)) * @as(Four, @splat(row_scales[row % 4] * scale)) * col_scales;
                } else values * @as(Four, @splat(scale));
                output[row * stride + 4 * g ..][0..4].* = if (bias) |values_bias| result + @as(Four, values_bias[4 * g ..][0..4].*) else result;
            }
        }
    }
}

fn quantizeFour(x: Four, inverse: Four) @Vector(4, i8) {
    return @intCast(@as(I32x4, @intFromFloat(@round(x * inverse))));
}

/// Pack up to eight strided rows of eight-aligned depth. Each panel ends
/// with a scale per row, including repeats of the last row at a tile edge.
pub fn packInt8(input: []const f32, rows: usize, depth: usize, stride: usize, dest: []Packed) !void {
    var scales: [8]f32 = undefined;
    for (0..8) |r| {
        const row = @min(r, rows - 1) * stride;
        var max_bits: @Vector(4, u32) = @splat(0);
        var k: usize = 0;
        while (k < depth) : (k += 4) {
            const values: Four = input[row + k ..][0..4].*;
            max_bits = @max(max_bits, @as(@Vector(4, u32), @bitCast(@abs(values))));
        }
        const peak: f32 = @bitCast(@reduce(.Max, max_bits));
        // Keep both the inverse scale and the signed-i32 epilogue in F32 range.
        // The caller can recompute exceptional operands with the BF16 kernel.
        const largest = (std.math.floatMax(f32) / @as(f32, @floatFromInt(std.math.maxInt(i32)))) * 126;
        if (!std.math.isFinite(peak) or peak > largest or (peak != 0 and peak < std.math.floatMin(f32) * 128)) return error.UnrepresentableInt8Scale;
        scales[r] = if (peak == 0) 1 else peak / 127;
    }
    inline for (0..2) |g| dest[depth / 2 + g] = @bitCast(@as(Four, scales[4 * g ..][0..4].*));
    for (0..4) |r| {
        const x = @min(2 * r, rows - 1) * stride;
        const y = @min(2 * r + 1, rows - 1) * stride;
        const inv_x: Four = @splat(1 / scales[2 * r]);
        const inv_y: Four = @splat(1 / scales[2 * r + 1]);
        var k: usize = 0;
        while (k < depth) : (k += 8) {
            dest[k / 2 + r] = @bitCast([4]@Vector(4, i8){
                quantizeFour(input[x + k ..][0..4].*, inv_x), quantizeFour(input[x + k + 4 ..][0..4].*, inv_x),
                quantizeFour(input[y + k ..][0..4].*, inv_y), quantizeFour(input[y + k + 4 ..][0..4].*, inv_y),
            });
        }
    }
}

/// Pack up to eight consecutive F32 rows. Unpublished tail rows repeat the
/// last real row so full 8 × 8 tiles can be used at both boundaries.
fn packRows(comptime operands: Operands, input: []const f32, rows: usize, depth: usize, dest: []Packed) !void {
    if (operands == .symmetric_i8) return packInt8(input, rows, depth, depth, dest);
    for (0..4) |r| {
        const x = @min(2 * r, rows - 1) * depth;
        const y = @min(2 * r + 1, rows - 1) * depth;
        var k: usize = 0;
        while (k < depth) : (k += 4) {
            dest[k + r] = pair(input[x + k ..][0..4].*, input[y + k ..][0..4].*);
        }
    }
}

/// Column workers write different parts of the same output pages. Populate
/// each worker's disjoint row span first, while packing activations. Linux
/// leaves the bytes intact, including for already resident or aliased output.
fn populateOutput(io: std.Io, output: []f32) std.Io.Cancelable!void {
    if (comptime builtin.os.tag != .linux) return;
    const page = std.heap.pageSize();
    const bytes = std.mem.sliceAsBytes(output);
    var start = std.mem.alignForward(usize, @intFromPtr(bytes.ptr), page);
    const end = std.mem.alignBackward(usize, @intFromPtr(bytes.ptr) + bytes.len, page);
    while (start < end) {
        try io.checkCancel();
        const len = @min(end - start, 16 * 1024 * 1024);
        // Linux UAPI MADV_POPULATE_WRITE. Older kernels may decline the hint.
        const madv_populate_write = 23;
        if (std.os.linux.madvise(@ptrFromInt(start), len, madv_populate_write) != 0) return;
        start += len;
    }
}

fn ActivationWork(comptime operands: Operands) type {
    return struct {
        input: []const f32,
        dest: []Packed,
        output: []f32,
        depth: usize,
        io: ?std.Io,
        failure: ?anyerror = null,

        fn run(raw: *anyopaque) void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.pack() catch |err| {
                self.failure = err;
            };
        }

        fn pack(self: *@This()) !void {
            if (self.output.len != 0) try populateOutput(self.io.?, self.output);
            const rows = self.input.len / self.depth;
            const panel = panelSize(operands, self.depth);
            var row: usize = 0;
            while (row < rows) : (row += 8) {
                if (self.io) |io| try io.checkCancel();
                try packRows(operands, self.input[row * self.depth ..], @min(8, rows - row), self.depth, self.dest[row / 8 * panel ..]);
            }
        }
    };
}

/// Contiguous transposed weights stored as native-endian BF16 words. Mapping
/// a safetensors payload does not require vector alignment.
pub const Bf16WeightRows = struct {
    words: []align(1) const u16,

    fn pack(self: @This(), first: usize, depth: usize, dest: []Packed) void {
        for (0..4) |r| {
            const x = (first + 2 * r) * depth;
            const y = x + depth;
            var k: usize = 0;
            while (k < depth) : (k += 4) {
                const low: Half = self.words[x + k ..][0..4].*;
                const high: Half = self.words[y + k ..][0..4].*;
                dest[k + r] = @shuffle(u16, low, high, [8]i32{ 0, 1, 2, 3, -1, -2, -3, -4 });
            }
        }
    }
};

// Pack 64 weight rows at a time and reuse them across the whole activation
// matrix. Source.readRows decodes only the next eight rows into worker scratch.
fn ColumnWork(comptime operands: Operands, comptime Source: type) type {
    return struct {
        source: Source,
        bias: ?[]const f32,
        io: ?std.Io,
        left: []const Packed,
        right: []Packed,
        decoded: []f32,
        output: []f32,
        rows: usize,
        depth: usize,
        columns: usize,
        next: *std.atomic.Value(usize),
        blocks: usize,
        failure: ?anyerror = null,

        fn run(raw: *anyopaque) void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.compute() catch |err| {
                self.failure = err;
            };
        }

        fn compute(self: *@This()) !void {
            const panel = panelSize(operands, self.depth);
            while (true) {
                const block = self.next.fetchAdd(1, .monotonic);
                if (block >= self.blocks) return;
                const start = block * 64;
                const count = @min(64, self.columns - start);
                var col: usize = 0;
                while (col < count) : (col += 8) {
                    const dest = self.right[col / 8 * panel ..];
                    if (Source == Bf16WeightRows) {
                        self.source.pack(start + col, self.depth, dest);
                    } else {
                        try self.source.readRows(start + col, self.depth, self.decoded);
                        try packRows(operands, self.decoded, 8, self.depth, dest);
                    }
                }
                var row: usize = 0;
                while (row < self.rows) : (row += 8) {
                    if (self.io) |io| try io.checkCancel();
                    col = 0;
                    while (col < count) : (col += 8) {
                        const lhs = self.left[row / 8 * panel ..];
                        const rhs = self.right[col / 8 * panel ..];
                        const dest = self.output[row * self.columns + start + col ..];
                        const bias = if (self.bias) |b| b[start + col ..][0..8] else null;
                        if (self.rows - row >= 8) {
                            tileProduct(operands, 1, lhs, rhs, self.depth, dest, self.columns, bias);
                        } else {
                            var tail: [64]f32 = undefined;
                            tileProduct(operands, 1, lhs, rhs, self.depth, &tail, 8, bias);
                            for (0..self.rows - row) |i| @memcpy(dest[i * self.columns ..][0..8], tail[8 * i ..][0..8]);
                        }
                    }
                }
            }
        }
    };
}

/// BF16 scratch bound at the configured worker count. Admitted int8 panels
/// fit within the same bound, including their scales and a BF16 retry.
pub fn scratchBytes(rows: usize, depth: usize, columns: usize, parallel: bool) !usize {
    const row_tiles = try std.math.divCeil(usize, rows, 8);
    const blocks = try std.math.divCeil(usize, columns, 64);
    const workers: usize = if (parallel) @min(blocks, pool.cachedCpuCount(), pool.max_workers) else 1;
    const left = try std.math.mul(usize, row_tiles, @sizeOf(Packed));
    const right = workers * 8 * (@sizeOf(Packed) + @sizeOf(f32));
    return std.math.mul(usize, try std.math.add(usize, left, right), depth);
}

/// Compute input × weightᵀ into row-major F32 output. Both operands round
/// to BF16 and BFMMLA accumulates in F32. The source supplies eight weight
/// rows per read. Depth is a multiple of four and columns a multiple of eight.
pub fn transposed(a: std.mem.Allocator, io: ?std.Io, source: anytype, input: []const f32, output: []f32, rows: usize, depth: usize, columns: usize) !void {
    return transposedProjection(.bf16, a, io, source, input, output, rows, depth, columns, null);
}

/// Stream the weight source into worker-local panels and add optional F32
/// bias during publication. Symmetric int8 rounds each row independently
/// and accumulates with SMMLA. Its maximum depth keeps the sum within i32.
pub fn transposedProjection(comptime operands: Operands, a: std.mem.Allocator, io: ?std.Io, source: anytype, input: []const f32, output: []f32, rows: usize, depth: usize, columns: usize, bias: ?[]const f32) !void {
    if (comptime !compiled) return error.UnsupportedCpu;
    if (!(if (operands == .symmetric_i8) supportsInt8() else supported())) return error.UnsupportedCpu;
    if (rows == 0 or depth == 0 or depth % 4 != 0 or columns == 0 or columns % 8 != 0) return error.InvalidMatrixShape;
    if (operands == .symmetric_i8 and (depth % 8 != 0 or depth > std.math.maxInt(i32) / (127 * 127))) return error.InvalidMatrixShape;
    if (bias) |b| if (b.len < columns) return error.InvalidMatrixShape;
    const panel = panelSize(operands, depth);
    if (input.len != try std.math.mul(usize, rows, depth) or output.len != try std.math.mul(usize, rows, columns)) return error.InvalidMatrixShape;
    const stored_bf16 = @TypeOf(source) == Bf16WeightRows;
    if (stored_bf16) {
        if (operands != .bf16) @compileError("BF16 weight rows require BF16 matrix operands");
        if (source.words.len != try std.math.mul(usize, columns, depth)) return error.InvalidMatrixShape;
    }
    const row_tiles = try std.math.divCeil(usize, rows, 8);
    const column_blocks = try std.math.divCeil(usize, columns, 64);
    const workers: usize = if (io != null) @min(column_blocks, pool.cachedCpuCount(), pool.max_workers) else 1;
    const left = try a.alloc(Packed, try std.math.mul(usize, row_tiles, panel));
    defer a.free(left);
    const worker_elements = if (stored_bf16) 0 else try std.math.mul(usize, workers * 8, depth);
    const right = try a.alloc(Packed, try std.math.mul(usize, workers * 8, panel));
    defer a.free(right);
    const decoded = try a.alloc(f32, worker_elements);
    defer a.free(decoded);
    var jobs: [pool.max_workers]pool.Job = undefined;
    const pack_workers: usize = if (input.len >= 256 * 1024) @min(workers, row_tiles) else 1;
    const Pack = ActivationWork(operands);
    var packs: [pool.max_workers]Pack = undefined;
    for (0..pack_workers) |i| {
        const start = row_tiles * i / pack_workers;
        const end = row_tiles * (i + 1) / pack_workers;
        const first_row = start * 8;
        const last_row = @min(rows, end * 8);
        packs[i] = .{
            .io = io,
            .depth = depth,
            .input = input[first_row * depth .. last_row * depth],
            .dest = left[start * panel .. end * panel],
            .output = if (pack_workers > 1 and output.len >= 256 * 1024) output[first_row * columns .. last_row * columns] else &.{},
        };
        jobs[i] = .{ .ctx = &packs[i], .fn_ptr = Pack.run };
    }
    if (pack_workers == 1) Pack.run(&packs[0]) else try pool.dispatchJobsIo(io.?, jobs[0..pack_workers]);
    for (packs[0..pack_workers]) |pack| if (pack.failure) |err| return err;
    const Work = ColumnWork(operands, @TypeOf(source));
    var work: [pool.max_workers]Work = undefined;
    var next = std.atomic.Value(usize).init(0);
    for (0..workers) |i| {
        work[i] = .{
            .source = source,
            .bias = bias,
            .io = io,
            .left = left,
            .right = right[i * 8 * panel ..][0 .. 8 * panel],
            .decoded = if (stored_bf16) &.{} else decoded[i * 8 * depth ..][0 .. 8 * depth],
            .output = output,
            .rows = rows,
            .depth = depth,
            .columns = columns,
            .next = &next,
            .blocks = column_blocks,
        };
        jobs[i] = .{ .ctx = &work[i], .fn_ptr = Work.run };
    }
    if (workers == 1) Work.run(&work[0]) else try pool.dispatchJobsIo(io.?, jobs[0..workers]);
    for (work[0..workers]) |item| if (item.failure) |err| return err;
}

test "BF16 transposed product rounds operands and handles partial row and column tiles" {
    if (comptime !compiled) return error.SkipZigTest;
    if (!supported()) return error.SkipZigTest;
    const Source = struct {
        values: []const f32,
        pub fn readRows(self: @This(), first: usize, depth: usize, dest: []f32) !void {
            if ((first + 8) * depth > self.values.len) return error.ShortSource;
            @memcpy(dest, self.values[first * depth ..][0..dest.len]);
        }
    };
    const a = std.testing.allocator;
    const round = @import("antfly_tile").fexpr.roundBf16Value;
    const depth = 20;
    var rng = std.Random.DefaultPrng.init(8108);
    for ([_]usize{ 1, 7, 8, 17 }) |rows| {
        for ([_]usize{ 8, 64, 72, 136 }) |columns| {
            const x = try a.alloc(f32, rows * depth);
            defer a.free(x);
            const w = try a.alloc(f32, columns * depth);
            defer a.free(w);
            for (x) |*t| t.* = rng.random().float(f32) - 0.5;
            for (w) |*t| t.* = rng.random().float(f32) - 0.5;
            const result = try a.alloc(f32, rows * columns);
            defer a.free(result);
            const serial = try a.alloc(f32, result.len);
            defer a.free(serial);
            const source = Source{ .values = w };
            try transposed(a, null, source, x, serial, rows, depth, columns);
            try transposed(a, std.testing.io, source, x, result, rows, depth, columns);
            try std.testing.expectEqualSlices(f32, serial, result);
            // Stored weights can start at a byte-aligned address. Compare the
            // whole output with the existing F32-to-BF16 packer before the oracle.
            const bytes = try a.alloc(u8, 1 + 2 * w.len);
            defer a.free(bytes);
            const words = std.mem.bytesAsSlice(u16, bytes[1..]);
            for (w, words) |value, *bits| bits.* = @truncate(@as(u32, @bitCast(round(value))) >> 16);
            try transposed(a, std.testing.io, Bf16WeightRows{ .words = words }, x, result, rows, depth, columns);
            try std.testing.expectEqualSlices(f32, serial, result);
            try std.testing.expectError(error.InvalidMatrixShape, transposed(a, null, Bf16WeightRows{ .words = words[1..] }, x, result, rows, depth, columns));
            for (0..rows) |r| for (0..columns) |c| {
                var expected: f64 = 0;
                for (0..depth) |k| expected += @as(f64, round(x[r * depth + k])) * round(w[c * depth + k]);
                try std.testing.expectApproxEqAbs(@as(f32, @floatCast(expected)), result[r * columns + c], 2e-5);
            };
            try std.testing.expectError(error.ShortSource, transposed(a, std.testing.io, Source{ .values = w[0 .. w.len - 1] }, x, result, rows, depth, columns));
            try std.testing.expectError(error.InvalidMatrixShape, transposed(a, null, source, x, result, rows, depth, columns - 1));
        }
    }
}

test "signed int8 matrix product applies independent row scales and streams partial tiles" {
    if (comptime !compiled) return error.SkipZigTest;
    if (!supportsInt8()) return error.SkipZigTest;
    const Source = struct {
        values: []const f32,
        pub fn readRows(self: @This(), first: usize, depth: usize, dest: []f32) !void {
            @memcpy(dest, self.values[first * depth ..][0..dest.len]);
        }
        fn scale(row: []const f32) f32 {
            var peak: f32 = 0;
            for (row) |value| peak = @max(peak, @abs(value));
            return if (peak == 0) 1 else peak / 127;
        }
    };
    const rows = 13;
    const columns = 72;
    const depth = 40;
    var x: [rows * depth]f32 = undefined;
    var w: [columns * depth]f32 = undefined;
    var rng = std.Random.DefaultPrng.init(731);
    for ([_][]f32{ &x, &w }) |arr| for (arr, 0..) |*val, i| {
        val.* = (rng.random().float(f32) - 0.5) * @as(f32, @floatFromInt(i / depth));
    };
    var result: [rows * columns]f32 = undefined;
    var serial: [rows * columns]f32 = undefined;
    const source = Source{ .values = &w };
    try transposedProjection(.symmetric_i8, std.testing.allocator, std.testing.io, source, &x, &result, rows, depth, columns, null);
    try transposedProjection(.symmetric_i8, std.testing.allocator, null, source, &x, &serial, rows, depth, columns, null);
    try std.testing.expectEqualSlices(f32, &serial, &result);
    for (0..rows) |r| for (0..columns) |c| {
        const xr = x[r * depth ..][0..depth];
        const wr = w[c * depth ..][0..depth];
        const xs = Source.scale(xr);
        const ws = Source.scale(wr);
        var dot: i32 = 0;
        for (xr, wr) |a, b| dot += @as(i32, @intFromFloat(@round(a / xs))) * @as(i32, @intFromFloat(@round(b / ws)));
        const expected = @as(f32, @floatFromInt(dot)) * xs * ws;
        try std.testing.expectApproxEqAbs(expected, result[r * columns + c], 1e-4);
    };
    var bias: [columns]f32 = undefined;
    for (&bias) |*value| value.* = rng.random().float(f32) * 2 - 1;
    try transposedProjection(.symmetric_i8, std.testing.allocator, std.testing.io, source, &x, &result, rows, depth, columns, &bias);
    for (result, serial, 0..) |value, unbiased, i| try std.testing.expectEqual(unbiased + bias[i % columns], value);
    try std.testing.expectError(error.InvalidMatrixShape, transposedProjection(.symmetric_i8, std.testing.allocator, null, source, &x, &result, rows, depth, columns, bias[0..8]));
    // Cross the parallel packing threshold with a partial final row tile.
    // The input sections must advance by a full row pitch on every worker.
    const many_rows = 6557;
    const large = try std.testing.allocator.alloc(f32, many_rows * depth);
    defer std.testing.allocator.free(large);
    for (large, 0..) |*v, i| v.* = x[i % x.len];
    const wide = try std.testing.allocator.alloc(f32, many_rows * columns);
    defer std.testing.allocator.free(wide);
    try transposedProjection(.symmetric_i8, std.testing.allocator, std.testing.io, source, large, wide, many_rows, depth, columns, &bias);
    for (0..many_rows) |row| {
        const expected = result[(row % rows) * columns ..][0..columns];
        try std.testing.expectEqualSlices(f32, expected, wide[row * columns ..][0..columns]);
    }
    for ([_]f32{ std.math.nan(f32), std.math.inf(f32), std.math.floatMax(f32), std.math.floatMin(f32) }) |bad| {
        @memset(w[w.len - depth ..], bad);
        try std.testing.expectError(error.UnrepresentableInt8Scale, transposedProjection(.symmetric_i8, std.testing.allocator, std.testing.io, source, &x, &result, rows, depth, columns, null));
    }
    try std.testing.expectError(error.InvalidMatrixShape, transposedProjection(.symmetric_i8, std.testing.allocator, null, source, &x, &result, rows, 4, columns, null));
}

test "preparing a partial writable page span preserves all existing output bytes" {
    if (comptime !compiled) return error.SkipZigTest;
    const values = try std.testing.allocator.alloc(f32, std.heap.pageSize() * 2);
    defer std.testing.allocator.free(values);
    for (values, 0..) |*v, i| v.* = @floatFromInt(i + 1);
    try populateOutput(std.testing.io, values[3 .. values.len - 7]);
    for (values, 0..) |v, i| try std.testing.expectEqual(@as(f32, @floatFromInt(i + 1)), v);
}
