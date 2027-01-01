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

//! Fused K1024/K2560, N248320 projection/top1 (`lib/tile` `bf16_weight_rows_mma`).
//! F32 input is rounded to BF16 exactly as in the ordinary projection; no full
//! vocabulary logits are materialized. All buffers belong to the caller and
//! contain actual request rows only. Above 32 rows the inputs are rounded to
//! BF16 once into the caller's `rounded` scratch, which the tile then streams.
const std = @import("std");
const context = @import("context.zig");
const driver = @import("driver.zig");
const buffer = @import("buffer.zig");

const catalog = @import("../../tile/cuda_standalone.zig");
const embedded = @import("embedded_module.zig");
const geometry = @import("antfly_tile").bf16_weight_rows_mma.schedule.top1;
pub const vocab = 248320;
pub const tiles = (vocab + geometry.features - 1) / geometry.features;
pub const Request = struct {
    input: buffer.DeviceBuffer,
    weight: buffer.DeviceBuffer,
    partial: buffer.DeviceBuffer,
    indices: buffer.DeviceBuffer,
    suppress: buffer.DeviceBuffer,
    output: buffer.DeviceBuffer,
    /// BF16 copy of the inputs, `Scratch.rounded_bytes` long (empty at 32 rows or fewer).
    rounded: buffer.DeviceBuffer = .{},
    rows: usize,
    hidden: usize,
    suppress_count: usize,
};

/// The image targets SM80 tensor cores.
pub fn supported(major: i32, rows: usize, hidden: usize, columns: usize) bool {
    return major >= 8 and rows >= 1 and rows <= geometry.max_rows and (hidden == 1024 or hidden == 2560) and columns == vocab;
}

/// Rows past the last F32-input tile take the rounded-input tiles; only K1024
/// reaches them (K2560 is one row).
fn roundsInputs(rows: usize) bool {
    return rows > geometry.row_tiles[geometry.rounded_tile - 1];
}

pub const Scratch = struct {
    plane_bytes: usize,
    indices_offset: usize,
    rounded_offset: usize,
    rounded_bytes: usize,
    bytes: usize,

    pub fn forRows(rows: usize) !Scratch {
        if (rows == 0 or rows > geometry.max_rows) return error.InvalidShape;
        const plane_bytes = rows * tiles * @sizeOf(u32);
        const indices_offset = std.mem.alignForward(usize, plane_bytes, 16);
        const rounded_offset = std.mem.alignForward(usize, indices_offset + plane_bytes, 16);
        const rounded_bytes: usize = if (roundsInputs(rows)) rows * 1024 * @sizeOf(u16) else 0;
        return .{ .plane_bytes = plane_bytes, .indices_offset = indices_offset, .rounded_offset = rounded_offset, .rounded_bytes = rounded_bytes, .bytes = rounded_offset + rounded_bytes };
    }

    pub fn bind(self: Scratch, bank: buffer.DeviceBuffer) !struct { partial: buffer.DeviceBuffer, indices: buffer.DeviceBuffer, rounded: buffer.DeviceBuffer } {
        _ = try buffer.validateRegion(bank, self.bytes, 16);
        return .{
            .partial = .{ .ptr = bank.ptr, .len = self.plane_bytes },
            .indices = .{ .ptr = bank.ptr + self.indices_offset, .len = self.plane_bytes },
            .rounded = if (self.rounded_bytes == 0) .{} else .{ .ptr = bank.ptr + self.rounded_offset, .len = self.rounded_bytes },
        };
    }
};

pub fn validate(r: Request) !void {
    if (!supported(8, r.rows, r.hidden, vocab) or r.suppress_count > std.math.maxInt(i32)) return error.InvalidShape;
    const scratch = try Scratch.forRows(r.rows);
    if (scratch.rounded_bytes == 0) {
        if (r.rounded.len != 0) return error.InvalidShape;
        const regions = [_]buffer.DeviceBuffer{ r.input, r.weight, r.suppress, r.partial, r.indices, r.output };
        const lengths = [_]usize{ r.rows * r.hidden * 4, vocab * r.hidden * 2, try std.math.mul(usize, r.suppress_count, 4), scratch.plane_bytes, scratch.plane_bytes, r.rows * 4 };
        const alignment = [_]u64{ 4, 16, 4, 16, 16, 4 };
        return buffer.validateRegions(6, regions, lengths, alignment, 3);
    }
    // The rounding pass reads the inputs eight at a time.
    if (r.hidden != 1024) return error.InvalidShape;
    const regions = [_]buffer.DeviceBuffer{ r.input, r.weight, r.suppress, r.partial, r.indices, r.output, r.rounded };
    const lengths = [_]usize{ r.rows * r.hidden * 4, vocab * r.hidden * 2, try std.math.mul(usize, r.suppress_count, 4), scratch.plane_bytes, scratch.plane_bytes, r.rows * 4, scratch.rounded_bytes };
    const alignment = [_]u64{ 4, 16, 4, 16, 16, 4, 16 };
    try buffer.validateRegions(7, regions, lengths, alignment, 3);
}

const Programs = embedded.EmbeddedModule(struct {
    pub const image = embedded.profile(catalog.bf16_weight_rows).image;
}, catalog.bf16_weight_rows_entries);
/// Input-row tiles of 16, 32, 64 and 128 rows (`schedule.top1.row_tiles`).
pub const Program = enum { n16, n32, n64, n128 };

pub const Module = struct {
    programs: Programs = .{},
    /// Triple-buffered tiles exceed the default dynamic shared limit.
    shared_set: [4]bool = @splat(false),
    calls: usize = 0,

    k2560_enabled: bool = true,
    k2560_calls: usize = 0,

    const Schedule = struct { program: Program, entry: Programs.Entry, shared: u32 };
    fn schedule(program: Program) Schedule {
        const index = @backingInt(program);
        const entries = [_]Programs.Entry{ .top1_n16, .top1_n32, .top1_n64, .top1_n128 };
        return .{ .program = program, .entry = entries[index], .shared = geometry.shared[index] };
    }
    /// Pure selection also used before reserving bounded graph scratch.
    pub fn programForRows(self: *const Module, rows: usize, hidden: usize) ?Program {
        if (rows == 0 or rows > geometry.max_rows) return null;
        var program: Program = .n128;
        for (geometry.row_tiles, 0..) |tile_rows, index| if (rows <= tile_rows) {
            program = @fromBackingInt(@intCast(index));
            break;
        };
        return switch (hidden) {
            1024 => program,
            2560 => if (self.k2560_enabled and rows == 1) program else null,
            else => null,
        };
    }

    pub fn prepare(self: *Module, ctx: *context.CudaContext, rows: usize, hidden: usize) !Schedule {
        const program = self.programForRows(rows, hidden) orelse return error.UnsupportedOperation;
        const selected = schedule(program);
        try self.programs.init(ctx);
        const index = @backingInt(selected.program);
        if (selected.shared > 48 * 1024 and !self.shared_set[index]) {
            const set = ctx.driver.fns.cuFuncSetAttribute orelse return error.UnsupportedOperation;
            // CU_FUNC_ATTRIBUTE_MAX_DYNAMIC_SHARED_SIZE_BYTES
            if (set(self.programs.function(selected.entry), 8, @intCast(selected.shared)) != 0) return error.UnsupportedOperation;
            self.shared_set[index] = true;
        }
        return selected;
    }

    pub fn deinit(self: *Module, ctx: *context.CudaContext) void {
        self.programs.deinitChecked(ctx) catch return;
        self.* = .{};
    }

    pub fn run(self: *Module, ctx: *context.CudaContext, r: Request) !void {
        try validate(r);
        if (!supported(ctx.info.compute_major, r.rows, r.hidden, vocab)) return error.InvalidShape;
        const selected = try self.prepare(ctx, r.rows, r.hidden);
        var p = [6]u64{ r.input.ptr, r.weight.ptr, r.partial.ptr, r.indices.ptr, r.suppress.ptr, r.output.ptr };
        if (@backingInt(selected.program) >= geometry.rounded_tile) {
            var out = r.rounded.ptr;
            var count: u32 = @intCast(r.rows * r.hidden);
            var round = [_]?*anyopaque{ &out, &p[0], &count };
            const per_block = geometry.round_threads * geometry.round_per_thread;
            try ctx.launchKernel(self.programs.function(.top1_round_inputs), (count + per_block - 1) / per_block, 1, 1, geometry.round_threads, 1, 1, 0, ctx.stream, &round, null);
            ctx.noteKernelLaunch();
            p[0] = r.rounded.ptr;
        }
        var rows: u32 = @intCast(r.rows);
        var count: u32 = @intCast(r.suppress_count);
        var hidden: u32 = @intCast(r.hidden);
        var columns: u32 = vocab;
        var first = [_]?*anyopaque{ &p[0], &p[1], &p[2], &p[3], &p[4], &rows, &count, &hidden, &columns };
        try ctx.launchKernel(self.programs.function(selected.entry), tiles, 1, 1, geometry.threads, 1, 1, selected.shared, ctx.stream, &first, null);
        ctx.noteKernelLaunch();
        var tile_count: u32 = tiles;
        var last = [_]?*anyopaque{ &p[2], &p[3], &p[5], &tile_count };
        try ctx.launchKernel(self.programs.function(.top1_finish), @intCast(r.rows), 1, 1, geometry.finish_threads, 1, 1, 0, ctx.stream, &last, null);
        ctx.noteKernelLaunch();
        self.calls += 1;
        self.k2560_calls += @intFromBool(r.hidden == 2560);
    }
};

test "CUDA BF16 projection top1 bounds alignment and scratch ownership" {
    const valid = Request{ .input = .{ .ptr = 0x100004, .len = 7 * 1024 * 4 }, .weight = .{ .ptr = 0x10000000, .len = 248320 * 1024 * 2 }, .partial = .{ .ptr = 0x40000000, .len = 7 * tiles * 4 }, .indices = .{ .ptr = 0x50000000, .len = 7 * tiles * 4 }, .suppress = .{}, .output = .{ .ptr = 0x60000004, .len = 7 * 4 }, .rows = 7, .hidden = 1024, .suppress_count = 0 };
    try validate(valid);
    const scratch = try Scratch.forRows(valid.rows);
    const bound = try scratch.bind(.{ .ptr = valid.partial.ptr, .len = scratch.bytes });
    try std.testing.expectEqual(valid.partial.len, bound.partial.len);
    try std.testing.expectEqual(valid.indices.len, bound.indices.len);
    try std.testing.expect(bound.indices.ptr >= bound.partial.ptr + bound.partial.len);
    try std.testing.expectError(error.InvalidShape, scratch.bind(.{ .ptr = valid.partial.ptr, .len = scratch.bytes - 1 }));
    inline for (.{ "input", "weight", "partial", "indices", "output" }) |field| {
        var bad = valid;
        @field(bad, field).len -= 1;
        try std.testing.expectError(error.InvalidShape, validate(bad));
        bad = valid;
        @field(bad, field).ptr += 2;
        try std.testing.expectError(error.InvalidShape, validate(bad));
    }
    inline for (.{ "partial", "indices", "output" }) |written| {
        inline for (.{ "input", "weight", "partial", "indices", "output" }) |other| {
            if (comptime !std.mem.eql(u8, written, other)) {
                var bad = valid;
                @field(bad, written).ptr = @field(bad, other).ptr;
                try std.testing.expectError(error.InvalidShape, validate(bad));
            }
        }
    }
    var large = valid;
    large.hidden = 2560;
    try std.testing.expectError(error.InvalidShape, validate(large));
    large.weight = .{ .ptr = 0x100000000, .len = 248320 * 2560 * 2 };
    try std.testing.expectError(error.InvalidShape, validate(large));
    large.input.len = large.rows * large.hidden * 4;
    try validate(large);
    var bad = valid;
    bad.suppress_count = 1;
    try std.testing.expectError(error.InvalidShape, validate(bad));
    try std.testing.expect(!supported(12, 129, 1024, vocab));
    try std.testing.expect(supported(12, 7, 2560, vocab));
    try std.testing.expect(supported(8, 7, 1024, vocab));
    try std.testing.expect(!supported(12, 7, 2048, vocab));
    try std.testing.expect(!supported(7, 7, 1024, vocab));
}

test "CUDA BF16 projection top1 rounds inputs into owned scratch above 32 rows" {
    const small = try Scratch.forRows(32);
    try std.testing.expectEqual(@as(usize, 0), small.rounded_bytes);
    try std.testing.expectEqual(@as(usize, 0), (try small.bind(.{ .ptr = 0x40000000, .len = small.bytes })).rounded.len);
    const rows = 33;
    const scratch = try Scratch.forRows(rows);
    try std.testing.expectEqual(@as(usize, rows * 1024 * 2), scratch.rounded_bytes);
    const bound = try scratch.bind(.{ .ptr = 0x40000000, .len = scratch.bytes });
    try std.testing.expect(bound.rounded.ptr >= bound.indices.ptr + bound.indices.len and bound.rounded.ptr % 16 == 0);
    const valid = Request{ .input = .{ .ptr = 0x100004, .len = rows * 1024 * 4 }, .weight = .{ .ptr = 0x10000000, .len = 248320 * 1024 * 2 }, .partial = bound.partial, .indices = bound.indices, .rounded = bound.rounded, .suppress = .{}, .output = .{ .ptr = 0x60000004, .len = rows * 4 }, .rows = rows, .hidden = 1024, .suppress_count = 0 };
    try validate(valid);
    var bad = valid;
    bad.rounded = .{};
    try std.testing.expectError(error.InvalidShape, validate(bad));
    bad = valid;
    bad.rounded.len -= 1;
    try std.testing.expectError(error.InvalidShape, validate(bad));
    bad = valid;
    bad.rounded.ptr = bad.input.ptr - 4;
    try std.testing.expectError(error.InvalidShape, validate(bad));
    var unexpected = Request{ .input = .{ .ptr = 0x100004, .len = 7 * 1024 * 4 }, .weight = valid.weight, .partial = .{ .ptr = 0x40000000, .len = 7 * tiles * 4 }, .indices = .{ .ptr = 0x50000000, .len = 7 * tiles * 4 }, .rounded = .{ .ptr = 0x70000000, .len = 16 }, .suppress = .{}, .output = .{ .ptr = 0x60000004, .len = 7 * 4 }, .rows = 7, .hidden = 1024, .suppress_count = 0 };
    try std.testing.expectError(error.InvalidShape, validate(unexpected));
    unexpected.rounded = .{};
    try validate(unexpected);
}

test "projection top1 selects qualified schedules before allocation or capture" {
    var head: Module = .{};
    for (1..129) |rows| {
        const expected: Program = if (rows <= 16) .n16 else if (rows <= 32) .n32 else if (rows <= 64) .n64 else .n128;
        try std.testing.expectEqual(@as(?Program, expected), head.programForRows(rows, 1024));
        try std.testing.expectEqual(@as(?Program, if (rows == 1) .n16 else null), head.programForRows(rows, 2560));
    }
    head.k2560_enabled = false;
    try std.testing.expectEqual(@as(?Program, null), head.programForRows(1, 2560));
    try std.testing.expectEqual(@as(?Program, .n16), head.programForRows(1, 1024));
    try std.testing.expectEqual(@as(?Program, null), head.programForRows(0, 1024));
    try std.testing.expectEqual(@as(?Program, null), head.programForRows(129, 1024));
    try std.testing.expectEqual(@as(?Program, null), head.programForRows(16, 3072));
}
