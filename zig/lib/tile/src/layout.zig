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

//! Data-movement tiles: one output element per GPU thread.
//!
//! - `Im2col` unrolls a 1-D convolution so it runs as a GEMM:
//!   out[t, c * kernel + j] = x(c, t * stride + j - pad), zero outside.
//!   The input is channel-major ([C, T], the mel layout) or time-major
//!   ([T, C], a previous GEMM's output); the weight [C_out, C, kernel]
//!   flattens to the matching [C_out, C * kernel].
//! - `Embed` gathers token rows and adds positional rows:
//!   out[t, :] = table[ids[t], :] + pos[pos_offset + t, :].

const std = @import("std");
const parallel = @import("parallel.zig");

pub const InputLayout = enum { channel_major, time_major };

pub const Im2col = struct {
    name: []const u8,
    kernel: u32,
    stride: u32,
    pad: u32,
    layout: InputLayout,
    threads: u32 = 256,

    pub fn outLen(comptime c: Im2col, t_in: usize) usize {
        return (t_in + 2 * c.pad - c.kernel) / c.stride + 1;
    }
};

pub const Im2colArgs = struct {
    x: []const f32,
    out: []f32,
    channels: usize,
    t_in: usize,
};

/// Also the oracle: there is no arithmetic to round differently.
pub fn im2col(comptime c: Im2col, a: Im2colArgs) void {
    const t_out = c.outLen(a.t_in);
    const width = a.channels * c.kernel;
    const Ctx = struct {
        a: Im2colArgs,
        fn body(ctx: @This(), begin: usize, end: usize) void {
            const aa = ctx.a;
            const w = aa.channels * c.kernel;
            for (begin..end) |t| for (0..aa.channels) |ch| for (0..c.kernel) |j| {
                const src = @as(isize, @intCast(t * c.stride + j)) - @as(isize, c.pad);
                aa.out[t * w + ch * c.kernel + j] = if (src < 0 or src >= aa.t_in) 0 else switch (c.layout) {
                    .channel_major => aa.x[ch * aa.t_in + @as(usize, @intCast(src))],
                    .time_major => aa.x[@as(usize, @intCast(src)) * aa.channels + ch],
                };
            };
        }
    };
    _ = width;
    parallel.forRanges(t_out, 64, Ctx{ .a = a }, Ctx.body);
}

pub const Embed = struct {
    name: []const u8,
    threads: u32 = 256,
};

pub const EmbedArgs = struct {
    ids: []const u32,
    table: []const f32,
    pos: []const f32,
    out: []f32,
    dim: usize,
    pos_offset: usize,
};

pub fn embed(comptime _: Embed, a: EmbedArgs) void {
    for (a.ids, 0..) |id, t| {
        const src = a.table[@as(usize, id) * a.dim ..][0..a.dim];
        const p = a.pos[(a.pos_offset + t) * a.dim ..][0..a.dim];
        for (a.out[t * a.dim ..][0..a.dim], src, p) |*o, s, q| o.* = s + q;
    }
}

/// Element offsets, not byte offsets. A view can describe slices, transpose,
/// split projections, and padded packing without operation-specific loops.
pub const Rows = struct {
    rows: usize,
    cols: usize,
    row_stride: usize,
    col_stride: usize = 1,
    offset: usize = 0,
    pub fn validate(v: Rows, len: usize) error{InvalidLayout}!void {
        if (v.rows == 0 or v.cols == 0) {
            if (v.offset > len) return error.InvalidLayout;
            return;
        }
        const row = std.math.mul(usize, v.rows - 1, v.row_stride) catch return error.InvalidLayout;
        const col = std.math.mul(usize, v.cols - 1, v.col_stride) catch return error.InvalidLayout;
        const last = std.math.add(usize, v.offset, std.math.add(usize, row, col) catch return error.InvalidLayout) catch return error.InvalidLayout;
        if (last >= len) return error.InvalidLayout;
    }
};
/// Source and destination must not overlap. All validation happens before the
/// first store; contiguous rows lower to memcpy, including typed f16/u32 data.
pub fn copyRows(comptime T: type, src: []const T, sv: Rows, dst: []T, dv: Rows) error{InvalidLayout}!void {
    if (sv.rows != dv.rows or sv.cols != dv.cols) return error.InvalidLayout;
    try sv.validate(src.len);
    try dv.validate(dst.len);
    for (0..sv.rows) |r| copyRow(T, src, sv, r, dst, dv, r);
}
fn copyRow(comptime T: type, src: []const T, sv: Rows, sr: usize, dst: []T, dv: Rows, dr: usize) void {
    if (sv.cols == 0) return;
    const si = sv.offset + sr * sv.row_stride;
    const di = dv.offset + dr * dv.row_stride;
    if (sv.col_stride == 1 and dv.col_stride == 1) {
        @memcpy(dst[di..][0..dv.cols], src[si..][0..sv.cols]);
    } else {
        for (0..sv.cols) |c| dst[di + c * dv.col_stride] = src[si + c * sv.col_stride];
    }
}
pub fn gatherRows(comptime T: type, src: []const T, sv: Rows, ids: []const u32, dst: []T, dv: Rows) error{InvalidLayout}!void {
    if (ids.len != dv.rows or sv.cols != dv.cols) return error.InvalidLayout;
    try sv.validate(src.len);
    try dv.validate(dst.len);
    for (ids) |id| {
        if (id >= sv.rows) return error.InvalidLayout;
    }
    for (ids, 0..) |id, r| copyRow(T, src, sv, id, dst, dv, r);
}

/// Copy a logical range from a row-major, strided or broadcast view into
/// dense storage. A null start requires the whole view. Source and output
/// are disjoint. Repetition is an explicit host-view representation.
pub const AffineBounds = enum { strict, repeat_whole_buffer, wrap };
pub fn copyAffineF32(comptime bounds: AffineBounds, data: []const f32, base: usize, shape: []const i64, strides: []const usize, start: ?usize, output: []align(1) f32) !void {
    var dense: [8]usize = undefined;
    if (shape.len > dense.len or shape.len != strides.len or data.len == 0) return error.InvalidTensorShape;
    var count: usize = 1;
    var last = base;
    var axis = shape.len;
    while (axis > 0) {
        axis -= 1;
        const extent = std.math.cast(usize, shape[axis]) orelse return error.InvalidTensorShape;
        if (extent == 0) return error.InvalidTensorShape;
        dense[axis] = count;
        count = std.math.mul(usize, count, extent) catch return error.InvalidTensorShape;
        last = try std.math.add(usize, last, try std.math.mul(usize, extent - 1, strides[axis]));
    }
    const offset = start orelse 0;
    if ((start == null and output.len != count) or offset > count or output.len > count - offset) return error.InvalidTensorShape;
    if (last >= data.len) switch (bounds) {
        .strict => return error.InvalidTensorShape,
        .repeat_whole_buffer => if (count <= data.len or count % data.len != 0) return error.InvalidTensorShape,
        .wrap => {},
    };
    var axes = shape.len;
    var span: usize = 1;
    var step: usize = 1;
    while (axes > 0) {
        const d = axes - 1;
        const extent: usize = @intCast(shape[d]);
        if (extent > 1) {
            if (span == 1) step = strides[d] else if (strides[d] != (std.math.mul(usize, span, step) catch break)) break;
        }
        span *= extent;
        axes = d;
    }
    var written: usize = 0;
    while (written < output.len) {
        var remainder = offset + written;
        var source = base;
        for (strides[0..axes], dense[0..axes]) |stride, divisor| {
            const coordinate = remainder / divisor;
            remainder %= divisor;
            source += coordinate * stride;
        }
        source += remainder * step;
        var n = @min(span - remainder, output.len - written);
        if (bounds != .strict and last >= data.len) {
            if (source >= data.len) source %= data.len;
            if (step != 0) n = @min(n, 1 + (data.len - 1 - source) / step);
        }
        const dest = output[written..][0..n];
        switch (step) {
            0 => @memset(dest, data[source]),
            1 => @memcpy(dest, data[source..][0..n]),
            else => for (dest, 0..) |*value, i| {
                value.* = data[source + i * step];
            },
        }
        written += n;
    }
}

test "affine copies preserve slice offsets and distinct repeated backing bounds" {
    const data = [_]f32{ 1, 2, 3, 4 };
    var out: [5]f32 = @splat(-1);
    try std.testing.expectError(error.InvalidTensorShape, copyAffineF32(.strict, &data, 2, &.{ 2, 4 }, &.{ 4, 1 }, 1, &out));
    try std.testing.expectEqual([_]f32{ -1, -1, -1, -1, -1 }, out);
    try copyAffineF32(.repeat_whole_buffer, &data, 2, &.{ 2, 4 }, &.{ 4, 1 }, 1, &out);
    try std.testing.expectEqual([_]f32{ 4, 1, 2, 3, 4 }, out);
    try std.testing.expectError(error.InvalidTensorShape, copyAffineF32(.repeat_whole_buffer, &data, 1, &.{5}, &.{1}, null, &out));
    try copyAffineF32(.wrap, &data, 1, &.{5}, &.{1}, null, &out);
    try std.testing.expectEqual([_]f32{ 2, 3, 4, 1, 2 }, out);
    try std.testing.expectError(error.Overflow, copyAffineF32(.wrap, &data, std.math.maxInt(usize), &.{5}, &.{1}, null, &out));
    try std.testing.expectEqual([_]f32{ 2, 3, 4, 1, 2 }, out);

    // Enumerate small dense, transposed, broadcast, and wrapping layouts.
    // A partial copy can cross both a logical row and the backing boundary.
    for (0..5) |row_stride| for (0..5) |column_stride| for (0..4) |base| {
        var actual: [4]f32 = undefined;
        try copyAffineF32(.wrap, &data, base, &.{ 2, 3 }, &.{ row_stride, column_stride }, 1, &actual);
        for (actual, 1..) |value, flat| {
            const index = base + (flat / 3) * row_stride + (flat % 3) * column_stride;
            try std.testing.expectEqual(data[index % data.len], value);
        }
    };
}

pub const Element = enum { f32, f16, u32, i32 };
pub const Copy = struct { name: []const u8, element: Element = .f32, gather: bool = false, threads: u32 = 256 };

/// Shared host ABI for generated copies. Counts/strides are elements. This
/// prepared launch validates every index and catches flattened-size overflow
/// before a caller allocates buffers or submits GPU work.
pub const CopyParams = extern struct {
    rows: u64,
    cols: u64,
    src_offset: u64,
    src_row_stride: u64,
    src_col_stride: u64,
    dst_offset: u64,
    dst_row_stride: u64,
    dst_col_stride: u64,
};
pub const CopyLaunch = struct { params: CopyParams, groups: usize };
pub fn prepareCopy(comptime c: Copy, src: Rows, src_len: usize, dst: Rows, dst_len: usize, ids: ?[]const u32) error{InvalidLayout}!CopyLaunch {
    if (c.threads == 0 or c.threads > 1024) @compileError("copy threads must be between 1 and 1024");
    if (src.cols != dst.cols or (!c.gather and src.rows != dst.rows)) return error.InvalidLayout;
    try src.validate(src_len);
    try dst.validate(dst_len);
    if (c.gather) {
        const indices = ids orelse return error.InvalidLayout;
        if (indices.len != dst.rows) return error.InvalidLayout;
        for (indices) |id| {
            if (id >= src.rows) return error.InvalidLayout;
        }
    } else if (ids != null) return error.InvalidLayout;
    const count = std.math.mul(usize, dst.rows, dst.cols) catch return error.InvalidLayout;
    const groups = count / c.threads + @intFromBool(count % c.threads != 0);
    // Metal's threadgroup position is uint; individual element offsets remain u64.
    if (groups > std.math.maxInt(u32)) return error.InvalidLayout;
    return .{ .params = .{ .rows = dst.rows, .cols = dst.cols, .src_offset = src.offset, .src_row_stride = src.row_stride, .src_col_stride = src.col_stride, .dst_offset = dst.offset, .dst_row_stride = dst.row_stride, .dst_col_stride = dst.col_stride }, .groups = groups };
}

pub const InterleavedRows = struct {
    parts: u32,
    pub fn view(comptime split: InterleavedRows, rows: usize, dim: usize, part: usize) error{InvalidLayout}!Rows {
        if (split.parts == 0) @compileError("interleaved layout needs at least one part");
        if (part >= split.parts) return error.InvalidLayout;
        return .{ .rows = rows, .cols = dim, .row_stride = std.math.mul(usize, dim, split.parts) catch return error.InvalidLayout, .offset = std.math.mul(usize, dim, part) catch return error.InvalidLayout };
    }
    pub fn nativeStores(comptime split: InterleavedRows, comptime outputs: []const []const u8, comptime input: []const u8, comptime index: []const u8, comptime base: []const u8, comptime dim: []const u8) []const u8 {
        if (outputs.len != split.parts) @compileError("split output count must match physical parts");
        var text: []const u8 = "";
        for (outputs, 0..) |out, part| {
            const offset = if (part == 0) "" else if (part == 1) " + " ++ dim else std.fmt.comptimePrint(" + {s} * {d}u", .{ dim, part });
            text = text ++ "    " ++ out ++ "[" ++ index ++ "] = " ++ input ++ "[" ++ base ++ offset ++ "];\n";
        }
        return text;
    }
};

/// Four packed axes, innermost first. The batch axis is the final quotient.
/// Native schedules supply names/types and retain their existing integer width.
pub const DenseIndex4 = struct {
    axes: [4][]const u8,
    extents: [3][]const u8,
    pub fn native(comptime d: DenseIndex4, comptime integer: []const u8) []const u8 {
        return std.fmt.comptimePrint("    {s} {s} = idx % {s};\n    {s} tmp = idx / {s};\n    {s} {s} = tmp % {s};\n    tmp /= {s};\n    {s} {s} = tmp % {s};\n    {s} {s} = tmp / {s};", .{ integer, d.axes[0], d.extents[0], integer, d.extents[0], integer, d.axes[1], d.extents[1], d.extents[1], integer, d.axes[2], d.extents[2], integer, d.axes[3], d.extents[2] });
    }
};

/// Page table entries are either block numbers (CUDA TQ) or token bases
/// (Metal). Widened/capacity-checked and historical wrapping-U32 publication
/// are distinct policies; sharing addressing must not interchange them.
pub const PageTable = struct {
    pub const Unit = enum { blocks, token_bases };
    unit: Unit,
    pub const Native = struct {
        wide: bool,
        page_size: []const u8,
        block_count: []const u8,
        capacity: []const u8 = "physical_token_capacity",
        contiguous_flag: []const u8 = "p.contiguous_blocks",
        contiguous_base: []const u8 = "p.contiguous_base_token",
    };
    pub fn native(comptime p: PageTable, comptime n: Native) []const u8 {
        return @import("source_template.zig").render(
            \\{{#wide}}    unsigned long long physical = (unsigned long long)logical_token;
            \\    if (block_table != 0 && {{count}} != 0u && {{size}} != 0u) {
            \\{{/wide}}{{^wide}}    if ({{contiguous}} != 0u) return {{base}} + logical_token;
            \\{{/wide}}{{#wide}}    {{/wide}}    {{u}} block_index = logical_token / {{size}};
            \\{{#wide}}    {{/wide}}    if (block_index >= {{count}}) return 0xffffffffu;
            \\{{#wide}}    {{/wide}}    {{u}} token_offset = logical_token - block_index * {{size}};
            \\{{#wide}}        const unsigned long long physical_block = (unsigned long long)block_table[block_index];
            \\        physical = physical_block{{#blocks}} * (unsigned long long){{size}}{{/blocks}} +
            \\            (unsigned long long)token_offset;
            \\    }
            \\    if (physical > 0xffffffffull ||
            \\        physical >= (unsigned long long){{capacity}}) return 0xffffffffu;
            \\    return (unsigned int)physical;
            \\{{/wide}}{{^wide}}    return block_table[block_index]{{#blocks}} * {{size}}{{/blocks}} + token_offset;
            \\{{/wide}}
        , .{ .wide = n.wide, .blocks = p.unit == .blocks, .u = if (n.wide) "unsigned int" else "uint", .count = n.block_count, .size = n.page_size, .capacity = n.capacity, .contiguous = n.contiguous_flag, .base = n.contiguous_base });
    }
    pub fn map(p: PageTable, logical: u32, table: []const u32, page_size: u32, capacity: u32) ?u32 {
        if (page_size == 0) return null;
        const block = logical / page_size;
        if (block >= table.len) return null;
        const base: u64 = @as(u64, table[block]) * (if (p.unit == .blocks) @as(u64, page_size) else 1);
        const physical = base + logical % page_size;
        if (physical >= capacity or physical > std.math.maxInt(u32)) return null;
        return @intCast(physical);
    }
};
