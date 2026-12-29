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

//! Packed block semantics shared by CPU evaluation and GPU source lowering.
//! Recipes contain only scalar arithmetic; vectorization, tiles, reductions,
//! dp4a/tensor-core lowering and fusion remain target schedule decisions.
//! The shared quant block recipes live in lib/tile (`quant_recipe.zig`);
//! this file re-exports them and keeps the tests against the independent
//! GGUF decoders.

const std = @import("std");
const quant = @import("quant_matmul.zig");
const shared_recipe = @import("antfly_tile").quant_recipe;

pub const Id = shared_recipe.Id;
pub const Expression = shared_recipe.Expression;
pub const Recipe = shared_recipe.Recipe;
pub const forFormat = shared_recipe.forFormat;
pub const evaluate = shared_recipe.evaluate;
pub const evaluateLanes = shared_recipe.evaluateLanes;
pub const evaluateAlignedLanes = shared_recipe.evaluateAlignedLanes;
pub const evaluateSubblockLanes = shared_recipe.evaluateSubblockLanes;
pub const evaluateSubblockIntegers = shared_recipe.evaluateSubblockIntegers;
pub const evaluateInteger = shared_recipe.evaluateInteger;
pub const decode = shared_recipe.decode;
pub const dotBlock = shared_recipe.dotBlock;
pub const unpackIntegerBlock = shared_recipe.unpackIntegerBlock;
pub const writeScaleHeader = shared_recipe.writeScaleHeader;
pub const dotKBlock = shared_recipe.dotKBlock;
pub const cuda_half_source = shared_recipe.cuda_half_source;
pub const cuda_word_source = shared_recipe.cuda_word_source;
pub const cuda_float_source = shared_recipe.cuda_float_source;
pub const Target = shared_recipe.Target;
pub const render = shared_recipe.render;
pub const renderTo = shared_recipe.renderTo;
pub const formats = shared_recipe.formats;
pub const scaleMinHeader = shared_recipe.scaleMinHeader;
pub const scaleMinHeaderInteger = shared_recipe.scaleMinHeaderInteger;
pub const q6SubblockScale = shared_recipe.q6SubblockScale;
pub const unpackScaleMinHeader = shared_recipe.unpackScaleMinHeader;

test "shared quant recipes match every lane of independent GGUF block decoding" {
    const reference = @import("../gguf/testing/quant_reference.zig");
    inline for (formats) |format| {
        const recipe = comptime forFormat(format);
        var raw: [recipe.blockBytes()]u8 = undefined;
        var expected: [recipe.blockValues()]f32 = undefined;
        for (0..64) |trial| {
            @import("testing/quant_blocks.zig").fill(format, trial, &raw);
            try reference.decode(format, &raw, &expected);
            for (expected, 0..) |value, lane| try std.testing.expectEqual(value, evaluate(recipe, &raw, lane));
            var decoded: [recipe.blockValues()]f32 = undefined;
            try decode(format, &raw, &decoded);
            try std.testing.expectEqualSlices(f32, &expected, &decoded);
            // Aligned lowering may hoist only values uniform within the group.
            // Include groups spanning packed halves/subblocks, and retain an
            // unaligned call to protect the general gather semantics.
            inline for (.{ 2, 4, 8, 16, 32 }) |width| {
                var first: usize = 0;
                while (first < expected.len) : (first += width) {
                    const lanes = evaluateAlignedLanes(recipe, width, &raw, first);
                    try std.testing.expectEqualSlices(f32, expected[first..][0..width], &@as([width]f32, lanes));
                }
                const lanes = evaluateLanes(recipe, width, &raw, if (width < expected.len) 1 else 0);
                const first_unaligned: usize = if (width < expected.len) 1 else 0;
                try std.testing.expectEqualSlices(f32, expected[first_unaligned..][0..width], &@as([width]f32, lanes));
            }
            // A partial last block exercises SIMD groups and the scalar tail.
            for ([_]usize{ 0, 1, 7, 8, 17, recipe.blockValues() - 1 }) |count| {
                try decode(format, &raw, decoded[0..count]);
                try std.testing.expectEqualSlices(f32, expected[0..count], decoded[0..count]);
            }
        }
        for ([_]Target{ .metal, .cuda, .wgsl }) |target| {
            const source = try render(std.testing.allocator, recipe, target, "recipe_test");
            defer std.testing.allocator.free(source);
            try std.testing.expect(std.mem.indexOf(u8, source, "return v") != null);
        }
    }
}

test "native block-dot schedules agree with independent GGUF decoding and f64 dots" {
    const reference = @import("../gguf/testing/quant_reference.zig");
    inline for (formats) |format| {
        const recipe = comptime forFormat(format);
        var raw: [recipe.blockBytes()]u8 = undefined;
        var decoded: [recipe.blockValues()]f32 = undefined;
        var input: [recipe.blockValues()]f32 = undefined;
        for (0..128) |trial| {
            @import("testing/quant_blocks.zig").fill(format, trial, &raw);
            try reference.decode(format, &raw, &decoded);
            var expected: f64 = 0;
            var magnitude: f64 = 0;
            for (&input, decoded, 0..) |*x, weight, lane| {
                x.* = @as(f32, @floatFromInt(@as(i32, @intCast((lane * 79 + trial * 17) % 257)) - 128)) / 32;
                const product = @as(f64, x.*) * weight;
                expected += product;
                magnitude += @abs(product);
            }
            // Includes cancellation, signed/subnormal/zero scales and both
            // packed halves. Bound accumulated F32 error by the dot magnitude;
            // the independent oracle does not duplicate the native reduction.
            inline for (.{ 4, 8, 16 }) |width| {
                const actual = if (comptime format == .q2_k or format == .q3_k or format == .q4_k or format == .q5_k or format == .q6_k)
                    dotKBlock(format, width, &input, &raw)
                else
                    dotBlock(format, width, &input, &raw);
                try std.testing.expect(@abs(@as(f64, actual) - expected) <= 2e-6 * magnitude + 1e-12);
            }
        }
    }
}

test "prepared K headers and byte values reconstruct independent GGUF weights" {
    const reference = @import("../gguf/testing/quant_reference.zig");
    inline for (.{ quant.Format.q2_k, .q3_k, .q4_k, .q5_k, .q6_k }) |format| {
        const recipe = comptime forFormat(format);
        const group = if (format == .q4_k or format == .q5_k) 32 else 16;
        const count = 256 / group;
        const header_bytes = count * 4 * (if (format == .q6_k) @as(usize, 1) else 2);
        var raw: [recipe.blockBytes()]u8 = undefined;
        var header: [header_bytes]u8 = undefined;
        var values: [256]u8 = undefined;
        var expected: [256]f32 = undefined;
        for (0..128) |trial| {
            @import("testing/quant_blocks.zig").fill(format, trial, &raw);
            try reference.decode(format, &raw, &expected);
            writeScaleHeader(format, &raw, &header);
            unpackIntegerBlock(format, &raw, &values);
            for (expected, values, 0..) |weight, byte, lane| {
                const sub = lane / group;
                const scale: f32 = @bitCast(std.mem.readInt(u32, header[sub * 4 ..][0..4], .little));
                const q: i32 = if (format == .q3_k or format == .q6_k) @as(i8, @bitCast(byte)) else byte;
                const product = scale * @as(f32, @floatFromInt(q));
                const actual = if (format == .q6_k) product else product - @as(f32, @bitCast(std.mem.readInt(u32, header[(count + sub) * 4 ..][0..4], .little)));
                try std.testing.expectEqual(weight, actual);
            }
        }
    }
}

test "shared quant recipe compaction preserves every packed lane and hoistable component" {
    @setEvalBranchQuota(1000000);
    var original_nodes: usize = 0;
    var compact_nodes: usize = 0;
    inline for (formats) |format| {
        const original = comptime forFormat(format);
        const compacted = comptime original.compact();
        original_nodes += original.count;
        compact_nodes += compacted.count;
        try std.testing.expectEqual(compacted.count, compacted.compact().count);
        for (0..64) |trial| {
            var block: [original.blockBytes()]u8 = undefined;
            @import("testing/quant_blocks.zig").fill(format, trial, &block);
            for (0..original.blockValues()) |lane| {
                try std.testing.expectEqual(evaluate(original, &block, lane), evaluate(compacted, &block, lane));
                if (comptime original.scale_component != null) {
                    try std.testing.expectEqual(evaluate(comptime original.component(original.scale_component.?), &block, lane), evaluate(comptime compacted.component(compacted.scale_component.?), &block, lane));
                    try std.testing.expectEqual(evaluate(comptime original.component(original.value_component.?), &block, lane), evaluate(comptime compacted.component(compacted.value_component.?), &block, lane));
                }
                if (comptime original.minimum_component) |id| {
                    try std.testing.expectEqual(evaluate(comptime original.component(id), &block, lane), evaluate(comptime compacted.component(compacted.minimum_component.?), &block, lane));
                }
            }
        }
    }
    try std.testing.expect(compact_nodes < original_nodes);
}

test "scale-min recipes consume twelve-byte headers and preserve every six-bit field" {
    @setEvalBranchQuota(1000000);
    const scale = comptime scaleMinHeaderInteger(false).compact();
    const minimum = comptime scaleMinHeaderInteger(true).compact();
    try std.testing.expectEqual(@as(usize, 12), scale.blockBytes());
    try std.testing.expectEqual(@as(usize, 8), scale.blockValues());
    // Pack independent six-bit fields using the file layout, then decode them
    // through both integer and floating recipe lowerings, with no block padding.
    for (0..64) |seed| {
        var header: [12]u8 = @splat(0);
        var scales: [8]u8 = undefined;
        var minima: [8]u8 = undefined;
        for (0..8) |j| {
            scales[j] = @intCast((seed + j * 13) % 64);
            minima[j] = @intCast((seed * 7 + j * 19) % 64);
            if (j < 4) {
                header[j] |= scales[j];
                header[j + 4] |= minima[j];
            } else {
                header[j + 4] = (scales[j] & 15) | ((minima[j] & 15) << 4);
                header[j - 4] |= (scales[j] >> 4) << 6;
                header[j] |= (minima[j] >> 4) << 6;
            }
        }
        inline for (0..8) |j| {
            try std.testing.expectEqual(@as(i32, scales[j]), evaluateInteger(scale, &header, j));
            try std.testing.expectEqual(@as(i32, minima[j]), evaluateInteger(minimum, &header, j));
            try std.testing.expectEqual(@as(f32, @floatFromInt(scales[j])), evaluate(comptime scaleMinHeader(false).compact(), &header, j));
            try std.testing.expectEqual(@as(f32, @floatFromInt(minima[j])), evaluate(comptime scaleMinHeader(true).compact(), &header, j));
        }
    }
}
