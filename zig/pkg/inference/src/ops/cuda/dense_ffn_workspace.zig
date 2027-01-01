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

//! Exact scratch/output lifetimes for the 16-bit input, F32-output
//! dense SiLU FFN. Geometry is a declaration, never provider/source authority.
const std = @import("std");
const storage = @import("../../execution/prepared_storage_admission.zig");

pub const GateUp = enum {
    separate_bf16,
    joined_bf16,
    joined_f32,

    pub fn scratchBytes(self: GateUp, rows: usize, hidden: usize, intermediate: usize) !usize {
        if (self == .separate_bf16) return (try Layout.init(rows, hidden, intermediate, 0)).scratch_bytes;
        return (try self.joined(rows, intermediate)).bytes;
    }

    pub fn joined(self: GateUp, rows: usize, intermediate: usize) !struct { projection: usize, activation: @import("buffer.zig").ByteSpan, bytes: usize } {
        if (rows == 0 or intermediate == 0 or self == .separate_bf16) return error.InvalidShape;
        const elements = try std.math.mul(usize, rows, intermediate);
        const projection = try std.math.mul(usize, elements, 2 * @sizeOf(f32));
        var bytes = projection;
        const activation = try @import("buffer.zig").ByteSpan.append(&bytes, try std.math.mul(usize, elements, if (self == .joined_bf16) @as(usize, 2) else 4), Layout.alignment);
        return .{ .projection = projection, .activation = activation, .bytes = bytes };
    }
};

/// The ordinary projection writes F32 before GELU narrows its result. The
/// fused projection reads the narrowed input and writes GELU directly. The
/// final biased projection, if needed, can overwrite the expired F32 plane.
pub const GeluWorkspace = struct {
    const buffer = @import("buffer.zig");
    const Span = buffer.ByteSpan;
    normalized: Span,
    projected: Span,
    activated: Span,
    biased: Span,
    bytes: usize,

    pub fn init(elements: usize, wide_elements: usize, fused_up: bool, separate_bias_output: bool) !GeluWorkspace {
        if (elements == 0 or wide_elements == 0) return error.InvalidShape;
        const narrow = try std.math.mul(usize, elements, @sizeOf(u16));
        const wide = try std.math.mul(usize, wide_elements, @sizeOf(u16));
        const projection = if (fused_up) 0 else try std.math.mul(usize, wide_elements, @sizeOf(f32));
        const bias_output = if (separate_bias_output) try std.math.mul(usize, elements, @sizeOf(f32)) else 0;
        const banks = try buffer.WorkspaceLayout(2).init(if (fused_up)
            .{ @max(narrow, bias_output), wide }
        else
            .{ @max(narrow, wide), @max(projection, bias_output) });
        return .{
            .normalized = .{ .offset = banks.spans[0].offset, .bytes = narrow },
            .activated = .{ .offset = banks.spans[@intFromBool(fused_up)].offset, .bytes = wide },
            .projected = .{ .offset = banks.spans[1].offset, .bytes = projection },
            .biased = .{ .offset = banks.spans[@intFromBool(!fused_up)].offset, .bytes = bias_output },
            .bytes = banks.bytes,
        };
    }
};

test "GELU command workspace reuses only nonoverlapping projection lifetimes" {
    for ([_]bool{ false, true }) |fused| {
        const plan = try GeluWorkspace.init(17, 68, fused, true);
        try std.testing.expectEqual(@as(usize, 34), plan.normalized.bytes);
        try std.testing.expectEqual(@as(usize, 136), plan.activated.bytes);
        try std.testing.expectEqual(@as(usize, 68), plan.biased.bytes);
        try std.testing.expect(plan.activated.offset != plan.biased.offset);
        if (fused) {
            try std.testing.expectEqual(@as(usize, 0), plan.projected.bytes);
            try std.testing.expect(plan.normalized.offset != plan.activated.offset);
        } else {
            try std.testing.expectEqual(@as(usize, 272), plan.projected.bytes);
            try std.testing.expectEqual(plan.normalized.offset, plan.activated.offset);
            try std.testing.expectEqual(plan.projected.offset, plan.biased.offset);
        }
        for ([_]GeluWorkspace.Span{ plan.normalized, plan.activated, plan.projected, plan.biased }) |span| {
            try std.testing.expect(span.offset + span.bytes <= plan.bytes);
            try std.testing.expectEqual(@as(usize, 0), span.offset % @import("buffer.zig").DeviceBuffer.allocation_alignment);
        }
    }
    try std.testing.expectError(error.Overflow, GeluWorkspace.init(std.math.maxInt(usize), 1, true, false));
}

pub const Layout = struct {
    rows: usize,
    hidden: usize,
    intermediate: usize,
    activation_offset: usize = 0,
    gate_offset: usize,
    up_offset: usize,
    scratch_bytes: usize,
    output_bytes: usize,
    vendor_bytes: usize,
    vendor_workspace_bytes: usize,
    const alignment = @import("buffer.zig").DeviceBuffer.allocation_alignment;

    fn alignBytes(bytes: usize) !usize {
        return (try std.math.add(usize, bytes, alignment - 1)) & ~@as(usize, alignment - 1);
    }
    pub fn init(rows: usize, hidden: usize, intermediate: usize, vendor_bytes: usize) !Layout {
        return initStorage(rows, hidden, intermediate, intermediate, vendor_bytes, .f32);
    }

    pub fn initCompact(rows: usize, hidden: usize, intermediate: usize) !Layout {
        return initStorage(rows, hidden, intermediate, intermediate, 0, .bf16);
    }

    pub fn initPanels(rows: usize, hidden: usize, intermediate: usize, columns: usize) !Layout {
        if (columns == 0 or intermediate % columns != 0) return error.InvalidShape;
        return initStorage(rows, hidden, intermediate, columns, 0, .f32);
    }

    fn initStorage(rows: usize, hidden: usize, intermediate: usize, columns: usize, vendor_bytes: usize, comptime intermediate_storage: enum { f32, bf16 }) !Layout {
        if (rows == 0 or rows > 8192 or hidden == 0 or intermediate == 0 or hidden > std.math.maxInt(u32) or intermediate > std.math.maxInt(u32)) return error.InvalidShape;
        const narrow = try std.math.mul(usize, rows, hidden);
        const wide = try std.math.mul(usize, rows, intermediate);
        if (narrow > std.math.maxInt(u32) or wide > std.math.maxInt(u32)) return error.InvalidShape;
        // A full gate/up pair releases its input before SiLU. With column
        // panels the input stays live until the final pair has consumed it.
        const offset = if (columns == intermediate) 0 else try alignBytes(try std.math.mul(usize, narrow, 2));
        const activation = try std.math.add(usize, offset, try alignBytes(try std.math.mul(usize, if (offset == 0) @max(narrow, wide) else wide, 2)));
        const gate_bytes = switch (intermediate_storage) {
            .f32 => try alignBytes(try std.math.mul(usize, rows * columns, @sizeOf(f32))),
            .bf16 => try alignBytes(try std.math.mul(usize, @max(narrow, wide), @sizeOf(u16))),
        };
        const up_bytes = if (intermediate_storage == .f32) gate_bytes else try alignBytes(try std.math.mul(usize, wide, @sizeOf(u16)));
        const up = try std.math.add(usize, activation, gate_bytes);
        return .{ .rows = rows, .hidden = hidden, .intermediate = intermediate, .activation_offset = offset, .gate_offset = activation, .up_offset = up, .scratch_bytes = try std.math.add(usize, up, up_bytes), .output_bytes = try alignBytes(try std.math.mul(usize, narrow, 4)), .vendor_bytes = try alignBytes(vendor_bytes), .vendor_workspace_bytes = vendor_bytes };
    }
    pub fn requirements(self: Layout, builder: *storage.Builder) !void {
        try builder.append(.{ .backend = .cuda, .class = .workspace, .bytes = self.scratch_bytes });
        for (0..2) |_| try builder.append(.{ .backend = .cuda, .class = .activation, .bytes = self.output_bytes });
        if (self.vendor_bytes != 0) try builder.append(.{ .backend = .cuda, .class = .workspace, .bytes = self.vendor_bytes });
    }
    pub fn matches(self: Layout, rows: usize, hidden: usize, intermediate: usize, vendor_bytes: usize) bool {
        const current = init(rows, hidden, intermediate, vendor_bytes) catch return false;
        return std.meta.eql(self, current);
    }
};

test "dense FFN layout derives original lifetimes and checked physical banks" {
    const small = try Layout.init(1, 1024, 3584, 0);
    try std.testing.expectEqual(@as(usize, 35840), small.scratch_bytes);
    try std.testing.expectEqual(@as(usize, 4096), small.output_bytes);
    const large = try Layout.init(1, 2560, 9216, 0);
    try std.testing.expectEqual(@as(usize, 92160), large.scratch_bytes);
    try std.testing.expectEqual(@as(usize, 10240), large.output_bytes);
    try std.testing.expect(small.gate_offset >= 2 * 3584);
    try std.testing.expect(small.up_offset >= small.gate_offset + 4 * 3584);
    try std.testing.expect(small.scratch_bytes >= small.up_offset + 4 * 3584);
    const compact = try Layout.initCompact(1, 1024, 3584);
    try std.testing.expectEqual(@as(usize, 3 * 3584 * @sizeOf(u16)), compact.scratch_bytes);
    try std.testing.expectEqual(compact.output_bytes, small.output_bytes);
    const compact_narrow = try Layout.initCompact(1, 1024, 512);
    try std.testing.expect(compact_narrow.up_offset - compact_narrow.gate_offset >= 1024 * @sizeOf(u16));
    const vendor = try Layout.init(1, 1024, 3584, 9);
    try std.testing.expectEqual(@as(usize, 256), vendor.vendor_bytes);
    try std.testing.expectEqual(@as(usize, 9), vendor.vendor_workspace_bytes);
    try std.testing.expect(!small.matches(2, 1024, 3584, 0));
    try std.testing.expectError(error.InvalidShape, Layout.init(0, 1024, 3584, 0));
    try std.testing.expectError(error.InvalidShape, Layout.init(1, std.math.maxInt(usize), 2, 0));
    try std.testing.expectError(error.Overflow, Layout.init(1, 1024, 3584, std.math.maxInt(usize)));
}

test "CUDA gated projection column panels keep projection inputs live and reuse the F32 pair" {
    const full = try Layout.init(2048, 2560, 9216, 0);
    try std.testing.expectEqual(full, try Layout.initPanels(2048, 2560, 9216, 9216));
    const panel = try Layout.initPanels(2048, 2560, 9216, 512);
    try std.testing.expectEqual(@as(usize, 54 * 1024 * 1024), panel.scratch_bytes);
    try std.testing.expectEqual(full.output_bytes, panel.output_bytes);
    const odd = try Layout.initPanels(17, 257, 1536, 512);
    try std.testing.expect(odd.activation_offset >= 17 * 257 * 2);
    try std.testing.expect(odd.gate_offset >= odd.activation_offset + 17 * 1536 * 2);
    try std.testing.expect(odd.up_offset >= odd.gate_offset + 17 * 512 * 4);
    try std.testing.expect(odd.scratch_bytes >= odd.up_offset + 17 * 512 * 4);
    try std.testing.expectError(error.InvalidShape, Layout.initPanels(17, 257, 1536, 0));
    try std.testing.expectError(error.InvalidShape, Layout.initPanels(17, 257, 1536, 511));
}
