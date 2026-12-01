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

//! Fused static K1024/K2560, N248320 projection/top1. F32 input is rounded to BF16 exactly
//! as in the ordinary projection; no full vocabulary logits are materialized.
//! All buffers belong to the caller and contain actual request rows only.
const std = @import("std");
const context = @import("context.zig");
const driver = @import("driver.zig");
const buffer = @import("buffer.zig");

const catalog = @import("../../tile/cuda_standalone.zig");
const image = @import("embedded_module.zig").profile;
pub const tiles = (catalog.top1[0].wide + 255) / 256;
pub const Request = struct {
    input: buffer.DeviceBuffer,
    weight: buffer.DeviceBuffer,
    partial: buffer.DeviceBuffer,
    indices: buffer.DeviceBuffer,
    suppress: buffer.DeviceBuffer,
    output: buffer.DeviceBuffer,
    rows: usize,
    hidden: usize,
    suppress_count: usize,
};

pub fn supported(major: i32, minor: i32, rows: usize, hidden: usize, vocab: usize) bool {
    return major == 12 and minor == 1 and rows >= 1 and rows <= 128 and (hidden == 1024 or hidden == 2560) and vocab == 248320;
}

pub const Scratch = struct {
    plane_bytes: usize,
    indices_offset: usize,
    bytes: usize,

    pub fn forRows(rows: usize) !Scratch {
        if (rows == 0 or rows > 128) return error.InvalidShape;
        const plane_bytes = rows * tiles * @sizeOf(u32);
        const indices_offset = std.mem.alignForward(usize, plane_bytes, 16);
        return .{ .plane_bytes = plane_bytes, .indices_offset = indices_offset, .bytes = indices_offset + plane_bytes };
    }

    pub fn bind(self: Scratch, bank: buffer.DeviceBuffer) !struct { partial: buffer.DeviceBuffer, indices: buffer.DeviceBuffer } {
        _ = try buffer.validateRegion(bank, self.bytes, 16);
        return .{
            .partial = .{ .ptr = bank.ptr, .len = self.plane_bytes },
            .indices = .{ .ptr = bank.ptr + self.indices_offset, .len = self.plane_bytes },
        };
    }
};

pub fn validate(r: Request) !void {
    if (!supported(12, 1, r.rows, r.hidden, 248320) or r.suppress_count > std.math.maxInt(i32)) return error.InvalidShape;
    const scratch = try Scratch.forRows(r.rows);
    const regions = [_]buffer.DeviceBuffer{ r.input, r.weight, r.suppress, r.partial, r.indices, r.output };
    const lengths = [_]usize{ r.rows * r.hidden * 4, 248320 * r.hidden * 2, try std.math.mul(usize, r.suppress_count, 4), scratch.plane_bytes, scratch.plane_bytes, r.rows * 4 };
    const alignment = [_]u64{ 4, 16, 4, 16, 16, 4 };
    try buffer.validateRegions(6, regions, lengths, alignment, 3);
}

// These historical device entries are retained compatibility ABI names.
const Programs = @import("embedded_module.zig").EmbeddedPrograms(struct {
    pub const programs = .{
        .partial = image(catalog.top1[0]),
        .finish = image(catalog.top1[1]),
        .partial_rows16 = image(catalog.top1[2]),
        .partial_k2560 = image(catalog.top1[3]),
        .partial_k2560_rows16 = image(catalog.top1[4]),
    };
});

pub const Module = struct {
    programs: Programs = .{},
    calls: usize = 0,

    rows16_enabled: bool = false,
    k2560_enabled: bool = false,
    rows16_calls: usize = 0,
    k2560_calls: usize = 0,

    const Schedule = struct { program: Programs.Program, threads: u32, shared: u32 };
    fn schedule(comptime program: Programs.Program) Schedule {
        const profile = catalog.top1[@backingInt(program)];
        return .{ .program = program, .threads = profile.threads, .shared = profile.shared };
    }
    fn partial(self: *const Module, rows: usize, hidden: usize) !Schedule {
        if (rows == 0 or rows > 128) return error.InvalidShape;
        const narrow = self.rows16_enabled and rows <= 16;
        return switch (hidden) {
            1024 => if (narrow) schedule(.partial_rows16) else schedule(.partial),
            2560 => if (!self.k2560_enabled) error.UnsupportedOperation else if (narrow) schedule(.partial_k2560_rows16) else schedule(.partial_k2560),
            else => error.InvalidShape,
        };
    }

    pub fn prepare(self: *Module, ctx: *context.CudaContext, rows: usize, hidden: usize) !Schedule {
        const selected = try self.partial(rows, hidden);
        try self.programs.init(ctx, selected.program);
        try self.programs.init(ctx, .finish);
        return selected;
    }

    pub fn deinit(self: *Module, ctx: *context.CudaContext) void {
        self.programs.deinitChecked(ctx) catch return;
        self.* = .{};
    }

    pub fn run(self: *Module, ctx: *context.CudaContext, r: Request) !void {
        try validate(r);
        if (!supported(ctx.info.compute_major, ctx.info.compute_minor, r.rows, r.hidden, 248320)) return error.InvalidShape;
        const selected = try self.prepare(ctx, r.rows, r.hidden);
        var p = [6]u64{ r.input.ptr, r.weight.ptr, r.partial.ptr, r.indices.ptr, r.suppress.ptr, r.output.ptr };
        var rows: u32 = @intCast(r.rows);
        var count: u32 = @intCast(r.suppress_count);
        // The pinned generator asserts both hidden ABI scratch sizes are zero.
        var scratch: u64 = 0;
        var first = [_]?*anyopaque{ &p[0], &p[1], &p[2], &p[3], &p[4], &rows, &count, &scratch, &scratch };
        try ctx.launchKernel(self.programs.function(selected.program), tiles, 1, 1, selected.threads, 1, 1, selected.shared, ctx.stream, &first, null);
        ctx.noteKernelLaunch();
        var last = [_]?*anyopaque{ &p[2], &p[3], &p[5], &scratch, &scratch };
        try ctx.launchKernel(self.programs.function(.finish), @intCast(r.rows), 1, 1, catalog.top1[1].threads, 1, 1, catalog.top1[1].shared, ctx.stream, &last, null);
        ctx.noteKernelLaunch();
        self.calls += 1;
        self.rows16_calls += @intFromBool(self.rows16_enabled and r.rows <= 16);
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
    var bad = valid;
    bad.suppress_count = 1;
    try std.testing.expectError(error.InvalidShape, validate(bad));
    try std.testing.expect(!supported(12, 1, 129, 1024, 248320));
    try std.testing.expect(supported(12, 1, 7, 2560, 248320));
    try std.testing.expect(!supported(12, 1, 7, 2048, 248320));
    try std.testing.expect(!supported(12, 0, 7, 1024, 248320));
}

test "projection top1 selects only compiled row schedules for the opted-in matrix" {
    var head: Module = .{};
    try std.testing.expectEqual(Programs.Program.partial, (try head.partial(16, 1024)).program);
    try std.testing.expectError(error.UnsupportedOperation, head.partial(16, 2560));
    head.rows16_enabled = true;
    head.k2560_enabled = true;
    for ([_]usize{ 1, 8, 16, 17, 64, 128 }) |rows| {
        try std.testing.expectEqual(if (rows <= 16) Programs.Program.partial_rows16 else .partial, (try head.partial(rows, 1024)).program);
        try std.testing.expectEqual(if (rows <= 16) Programs.Program.partial_k2560_rows16 else .partial_k2560, (try head.partial(rows, 2560)).program);
    }
    try std.testing.expectError(error.InvalidShape, head.partial(16, 3072));
    try std.testing.expectError(error.InvalidShape, head.partial(129, 1024));
}
