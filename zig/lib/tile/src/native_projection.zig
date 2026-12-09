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

//! Ordered native dot phases. The caller owns storage conversion, accumulator
//! initialization, reduction/MMA schedule and epilogue publication.
const render = @import("source_template.zig").render;

/// Stable route packing by ascending expert ID. Within each expert, routes
/// retain the router's token/rank order. The inverse addresses grouped output
/// from the original token/rank slot used by the weighted reduction.
pub const ExpertRoutePacking = struct {
    storage: []usize,
    ends: []const usize,
    forward: []const usize,
    inverse: []const usize,

    pub fn init(allocator: @import("std").mem.Allocator, ids: []const u32, experts: usize) !ExpertRoutePacking {
        const std = @import("std");
        const storage = try allocator.alloc(usize, try std.math.add(usize, experts, try std.math.mul(usize, ids.len, 2)));
        errdefer allocator.free(storage);
        const ends = storage[0..experts];
        const forward = storage[experts..][0..ids.len];
        const inverse = storage[experts + ids.len ..];
        @memset(ends, 0);
        for (ids) |expert| {
            if (expert >= experts) return error.InvalidExpert;
            ends[expert] += 1;
        }
        var offset: usize = 0;
        for (ends) |*end| {
            const count = end.*;
            end.* = offset;
            offset += count;
        }
        for (ids, 0..) |expert, route| {
            const grouped = ends[expert];
            forward[grouped] = route;
            inverse[route] = grouped;
            ends[expert] += 1;
        }
        return .{ .storage = storage, .ends = ends, .forward = forward, .inverse = inverse };
    }

    pub fn deinit(self: ExpertRoutePacking, allocator: @import("std").mem.Allocator) void {
        allocator.free(self.storage);
    }
};

test "expert route packing preserves rank order within each expert and maps it back" {
    const testing = @import("std").testing;
    const packing = try ExpertRoutePacking.init(testing.allocator, &.{ 3, 1, 3, 0, 1, 3 }, 5);
    defer packing.deinit(testing.allocator);
    try testing.expectEqualSlices(usize, &.{ 1, 3, 3, 6, 6 }, packing.ends);
    try testing.expectEqualSlices(usize, &.{ 3, 1, 4, 0, 2, 5 }, packing.forward);
    for (packing.forward, 0..) |route, grouped| try testing.expectEqual(grouped, packing.inverse[route]);
    try testing.expectError(error.InvalidExpert, ExpertRoutePacking.init(testing.allocator, &.{5}, 5));
}

/// Pair ranks separated by four, then add the four results in rank order.
/// This consumes separately rounded products and publishes a BF16 result.
pub fn sumWeightedRankPairs8(lanes: []const f32, width: usize, column: usize) f32 {
    @setFloatMode(.strict);
    var sum = lanes[column] + lanes[4 * width + column];
    inline for (1..4) |rank| sum += lanes[rank * width + column] + lanes[(rank + 4) * width + column];
    return @import("fexpr.zig").roundBf16Value(sum);
}

test "ordered expert rank pairs preserve BF16 midpoint" {
    // Actual FP32 products, decoder layer zero, canvas row zero, column 1144.
    const words = [_]i32{ -1130580059, 1012734266, -1163454987, -1133709336, 1007521762, 1011638806, -1140140274, 1007618084 };
    var values: [8]f32 = undefined;
    for (words, 0..) |word, i| values[i] = @bitCast(word);
    const result = sumWeightedRankPairs8(&values, 1, 0);
    try @import("std").testing.expectEqual(@as(u32, 46683) << 16, @as(u32, @bitCast(result)));
}

/// CUDA widening, separate F32 products and pair additions, then BF16 publication.
pub const cuda_sum_weighted_rank_pairs8 =
    \\    float sum;
    \\    #pragma unroll
    \\    for (unsigned rank = 0; rank < 4; ++rank) {
    \\        const uint2 a = routes[row * 8 + rank];
    \\        const uint2 b = routes[row * 8 + rank + 4];
    \\        const float x = __bfloat162float(__float2bfloat16_rn(grouped[(size_t)a.x * width + column]));
    \\        const float y = __bfloat162float(__float2bfloat16_rn(grouped[(size_t)b.x * width + column]));
    \\        const float pair = __fadd_rn(__fmul_rn(x, __uint_as_float(a.y)),
    \\                                    __fmul_rn(y, __uint_as_float(b.y)));
    \\        sum = rank == 0 ? pair : __fadd_rn(sum, pair);
    \\    }
    \\    output[i] = __bfloat162float(__float2bfloat16_rn(sum));
;

/// Projection tiles over stable runs of routed rows. All three descriptor
/// planes use the grouped output row order, including short expert runs.
pub const GroupedRowTiles = struct {
    storage: []u32,
    expert_ids: []const u32,
    row_starts: []const u32,
    row_counts: []const u32,

    pub fn init(allocator: @import("std").mem.Allocator, row_experts: []const u32, row_tile: u32) !GroupedRowTiles {
        const std = @import("std");
        if (row_tile == 0 or row_experts.len > std.math.maxInt(u32)) return error.InvalidShape;
        var tiles: usize = 0;
        var start: usize = 0;
        while (start < row_experts.len) {
            const end = expertRunEnd(row_experts, start);
            tiles += std.math.divCeil(usize, end - start, row_tile) catch unreachable;
            start = end;
        }

        const storage = try allocator.alloc(u32, try std.math.mul(usize, tiles, 3));
        const experts = storage[0..tiles];
        const starts = storage[tiles..][0..tiles];
        const counts = storage[2 * tiles ..];
        start = 0;
        var tile: usize = 0;
        while (start < row_experts.len) {
            const end = expertRunEnd(row_experts, start);
            const expert = row_experts[start];
            while (start < end) : (tile += 1) {
                const count = @min(end - start, row_tile);
                experts[tile] = expert;
                starts[tile] = @intCast(start);
                counts[tile] = @intCast(count);
                start += count;
            }
        }
        return .{ .storage = storage, .expert_ids = experts, .row_starts = starts, .row_counts = counts };
    }

    pub fn deinit(self: GroupedRowTiles, allocator: @import("std").mem.Allocator) void {
        allocator.free(self.storage);
    }

    fn expertRunEnd(row_experts: []const u32, start: usize) usize {
        const expert = row_experts[start];
        var end = start + 1;
        while (end < row_experts.len and row_experts[end] == expert) : (end += 1) {}
        return end;
    }
};

test "grouped projection tiles preserve expert runs and tail rows" {
    const testing = @import("std").testing;
    const tiles = try GroupedRowTiles.init(testing.allocator, &.{ 7, 7, 7, 7, 7, 2, 7, 7 }, 4);
    defer tiles.deinit(testing.allocator);
    try testing.expectEqualSlices(u32, &.{ 7, 7, 2, 7 }, tiles.expert_ids);
    try testing.expectEqualSlices(u32, &.{ 0, 4, 5, 6 }, tiles.row_starts);
    try testing.expectEqualSlices(u32, &.{ 4, 1, 1, 2 }, tiles.row_counts);
}

/// Row-major packed values with one scale per block. Providers may
/// repack these planes after validating the original tensor extents.
pub const BlockScaledFormat = enum {
    nvfp4,
    mxfp8,
    q8_0,

    pub const Row = struct { values_bytes: usize, scales_bytes: usize };

    pub fn row(self: BlockScaledFormat, width: usize) error{InvalidShape}!Row {
        const block: usize = if (self == .nvfp4) 16 else 32;
        if (width == 0 or width % block != 0) return error.InvalidShape;
        return .{
            .values_bytes = if (self == .nvfp4) width / 2 else width,
            .scales_bytes = (width / block) * @as(usize, if (self == .q8_0) 2 else 1),
        };
    }
};

pub const Product = struct { left: []const u8, right: []const u8 };
pub const Association = enum { combined, termwise };

/// Relative-score schedules differ numerically: scalar schedules accumulate a
/// combined expression, while warp-striped CUDA schedules publish each product
/// into their accumulator in order.
/// The schedule selects that association explicitly; neither is reassociated.
pub fn accumulate(comptime terms: []const Product, comptime association: Association, comptime accumulator: []const u8) []const u8 {
    if (terms.len == 0) @compileError("ordered product phase needs a term");
    var result: []const u8 = "";
    for (terms, 0..) |term, i| {
        if (association == .termwise or i == 0) result = result ++ accumulator ++ " += ";
        result = result ++ term.left ++ " * " ++ term.right;
        result = result ++ if (association == .termwise or i + 1 == terms.len) ";\n" else " + ";
    }
    return result;
}

pub const Dot = struct {
    integer: []const u8,
    index: []const u8,
    begin: []const u8 = "0",
    end: []const u8,
    step: ?[]const u8 = null,
    left: []const u8 = "",
    right: []const u8 = "",
    terms: []const Product = &.{},
    association: Association = .combined,
    accumulator: []const u8 = "acc",
    indent: []const u8 = "    ",
    pub fn native(comptime d: Dot) []const u8 {
        if (d.terms.len != 0 and (d.left.len != 0 or d.right.len != 0)) @compileError("dot selects either a product list or one operand pair");
        if (d.terms.len == 0 and (d.left.len == 0 or d.right.len == 0)) @compileError("dot needs both operands");
        return render(
            \\{{indent}}for ({{u}} {{i}} = {{begin}}; {{i}} < {{end}}; {{increment}}) {
            \\{{indent}}    {{products}}
            \\{{indent}}}
            \\
        , .{ .indent = d.indent, .u = d.integer, .i = d.index, .begin = d.begin, .end = d.end, .increment = if (d.step) |step| d.index ++ " += " ++ step else "++" ++ d.index, .products = accumulate(if (d.terms.len == 0) &.{.{ .left = d.left, .right = d.right }} else d.terms, d.association, d.accumulator) });
    }
};

/// Ordered 256-value blocks, 32-value subblocks and eight-value staging for
/// the qualified Metal row schedule. Decoder symbols belong to ABI bindings.
/// Packed-value decoding remains owned by the format recipe; this schedule
/// stages each input vector once and visits output columns in their old order.
/// Register naming is an ABI adapter, not another traversal implementation.
pub const MetalBlock256Sub32Rows = struct {
    pub const Accumulators = union(enum) {
        pair: struct { first: [2][]const u8, second: [2][]const u8 },
        pair_array: struct { first: []const u8, second: []const u8 },
        scalar: [2][]const u8,
    };
    weight: []const u8,
    other_weight: ?[]const u8 = null,
    accumulators: Accumulators,
    dot: []const u8,
    pub fn native(comptime p: MetalBlock256Sub32Rows) []const u8 {
        const paired = p.other_weight != null;
        const update = switch (p.accumulators) {
            .pair => |a| if (paired) "if (row == 0u) { " ++ a.first[0] ++ " += block.x; " ++ a.second[0] ++ " += block.y; } else { " ++ a.first[1] ++ " += block.x; " ++ a.second[1] ++ " += block.y; }" else @compileError("paired accumulators need two weights"),
            .pair_array => |a| if (paired) a.first ++ "[row] += block.x; " ++ a.second ++ "[row] += block.y;" else @compileError("paired accumulators need two weights"),
            .scalar => |a| if (!paired) "if (row == 0u) " ++ a[0] ++ " += block; else " ++ a[1] ++ " += block;" else @compileError("scalar accumulators need one weight"),
        };
        return render(
            \\    for (uint sb = sb0; sb < total_subblocks; sb += NSG * NQ) { uint b = sb >> 3; uint sub = sb & 7u; uint chunk = sub >> 1; bool high = (sub & 1u) != 0u; uint j0 = il * NQ; uint input_off = in_row + b * 256u + sub * 32u + j0; float x[8]; for (uint i = 0; i < NQ; ++i) { x[i] = input[input_off + i]; } for (uint row = 0; row < NR0; ++row) { uint o = first_o + row; if (o >= p.out_dim) continue; {{type}} block = {{dot}}(x, {{weights}}, p.row_blocks, o, b, sub, chunk, high, j0); {{update}} } }
            \\
        , .{ .type = if (paired) "float2" else "float", .dot = p.dot, .weights = p.weight ++ (if (p.other_weight) |other| ", " ++ other else ""), .update = update });
    }
};

test "block-scaled projection rows require complete scale blocks" {
    const testing = @import("std").testing;
    try testing.expectEqual(BlockScaledFormat.Row{ .values_bytes = 1152, .scales_bytes = 144 }, try BlockScaledFormat.nvfp4.row(2304));
    try testing.expectEqual(BlockScaledFormat.Row{ .values_bytes = 1152, .scales_bytes = 36 }, try BlockScaledFormat.mxfp8.row(1152));
    try testing.expectError(error.InvalidShape, BlockScaledFormat.nvfp4.row(0));
    try testing.expectError(error.InvalidShape, BlockScaledFormat.mxfp8.row(16));
}
