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

//! Backend-independent checkpoint tensors and image grid for the Inkling visual encoder.
const std = @import("std");

pub const width = 1024;
pub const inner = 4096;
pub const text_width = 2304;
pub const patch_features = 20 * 20 * 3;
pub const layers = 23;
pub const eps = 1e-5;

pub const Layer = enum { ln1, bias1, ln2, bias2, scale1, scale2, q, q_bias, k, k_bias, v, v_bias, out, out_bias, up, up_bias, down, down_bias };
pub const Weight = enum { patch, pos, cls, cls_pos, pre, pre_bias, in, out };
pub const Plane = enum { patches, embedded, hidden, normalized, q, k, v, attention, update, wide, merged };

const Tensor = struct { name: []const u8, shape: []const i64 };

pub const model_tensors: std.EnumArray(Weight, Tensor) = .init(.{
    .patch = .{ .name = "backbone.embeddings.patch_embedding.weight", .shape = &.{ width, patch_features } },
    .pos = .{ .name = "backbone.embeddings.position_embedding", .shape = &.{ 32 * 32, width } },
    .cls = .{ .name = "backbone.embeddings.class_embedding", .shape = &.{width} },
    .cls_pos = .{ .name = "backbone.embeddings.cls_position_embedding", .shape = &.{width} },
    .pre = .{ .name = "backbone.ln_pre.weight", .shape = &.{width} },
    .pre_bias = .{ .name = "backbone.ln_pre.bias", .shape = &.{width} },
    .in = .{ .name = "proj_in.weight", .shape = &.{ inner, width * 4 } },
    .out = .{ .name = "proj_out.weight", .shape = &.{ text_width, inner } },
});
pub const layer_tensors: std.EnumArray(Layer, Tensor) = .init(.{
    .ln1 = .{ .name = "ln_1.weight", .shape = &.{width} },
    .bias1 = .{ .name = "ln_1.bias", .shape = &.{width} },
    .ln2 = .{ .name = "ln_2.weight", .shape = &.{width} },
    .bias2 = .{ .name = "ln_2.bias", .shape = &.{width} },
    .scale1 = .{ .name = "ls_1.gamma", .shape = &.{width} },
    .scale2 = .{ .name = "ls_2.gamma", .shape = &.{width} },
    .q = .{ .name = "self_attn.q_proj.weight", .shape = &.{ width, width } },
    .q_bias = .{ .name = "self_attn.q_proj.bias", .shape = &.{width} },
    .k = .{ .name = "self_attn.k_proj.weight", .shape = &.{ width, width } },
    .k_bias = .{ .name = "self_attn.k_proj.bias", .shape = &.{width} },
    .v = .{ .name = "self_attn.v_proj.weight", .shape = &.{ width, width } },
    .v_bias = .{ .name = "self_attn.v_proj.bias", .shape = &.{width} },
    .out = .{ .name = "self_attn.out_proj.weight", .shape = &.{ width, width } },
    .out_bias = .{ .name = "self_attn.out_proj.bias", .shape = &.{width} },
    .up = .{ .name = "mlp.c_fc.weight", .shape = &.{ inner, width } },
    .up_bias = .{ .name = "mlp.c_fc.bias", .shape = &.{inner} },
    .down = .{ .name = "mlp.c_proj.weight", .shape = &.{ width, inner } },
    .down_bias = .{ .name = "mlp.c_proj.bias", .shape = &.{width} },
});

/// Bytes of the tower's BF16 weights as stored and uploaded, one copy.
pub fn weightBytes() usize {
    var elements: usize = 0;
    for (std.enums.values(Weight)) |key| elements += tensorElements(model_tensors.get(key).shape);
    for (std.enums.values(Layer)) |key| elements += layers * tensorElements(layer_tensors.get(key).shape);
    return elements * 2;
}

fn tensorElements(shape: []const i64) usize {
    var count: usize = 1;
    for (shape) |axis| count *= @intCast(axis);
    return count;
}

test "Inkling 2 vision weight bytes count every stored BF16 tensor once" {
    // About 607 MiB on the GB10 in the 2026-12-25 memory measurement.
    const bytes = weightBytes();
    try std.testing.expect(bytes > 500 << 20 and bytes < 700 << 20);
}

pub const Geometry = struct {
    grid_x: u32,
    grid_y: u32,

    pub fn fromRgb(rgb: []const u8, x: u32, y: u32) !Geometry {
        if (x == 0 or y == 0 or x > max_image_side or y > max_image_side or rgb.len != @as(usize, x) * y * 3)
            return error.InvalidInkling2Image;
        return fromDimensions(x, y);
    }

    pub fn fromDimensions(x: u32, y: u32) Geometry {
        return .{ .grid_x = patchGrid(x), .grid_y = patchGrid(y) };
    }

    fn patchGrid(size: u32) u32 {
        const merge_size = 40;
        return 2 * (size / merge_size + @intFromBool(size % merge_size != 0));
    }

    pub fn patchRows(self: Geometry) u32 {
        return self.grid_x * self.grid_y;
    }

    pub fn mergedRows(self: Geometry) u32 {
        return self.patchRows() / 4;
    }
};

fn workspaceCounts(geometry: Geometry) std.EnumArray(Plane, usize) {
    const patches: usize = geometry.patchRows();
    const rows = patches + 1;
    const narrow = rows * width;
    return .init(.{
        .patches = patches * patch_features,
        .embedded = patches * width,
        .hidden = narrow,
        .normalized = narrow,
        .q = narrow,
        .k = narrow,
        .v = narrow,
        .attention = narrow,
        .update = narrow,
        .wide = rows * inner,
        .merged = geometry.mergedRows() * (width * 4),
    });
}

pub const WorkspacePlan = struct {
    elements: std.EnumArray(Plane, usize),
    offsets: std.EnumArray(Plane, usize) = .initFill(0),
    bytes: usize = 0,

    fn reserve(self: *WorkspacePlan, key: Plane, cursor: *usize) void {
        const offset = std.mem.alignForward(usize, cursor.*, 256);
        self.offsets.set(key, offset);
        cursor.* = offset + self.elements.get(key) * @sizeOf(u16);
        self.bytes = @max(self.bytes, cursor.*);
    }

    pub fn init(geometry: Geometry) WorkspacePlan {
        var plan: WorkspacePlan = .{ .elements = workspaceCounts(geometry) };
        var fixed: usize = 0;
        plan.reserve(.hidden, &fixed);
        plan.reserve(.normalized, &fixed);
        plan.offsets.set(.update, plan.offsets.get(.normalized));

        // These phases run in order in each frame. Keep their live operands
        // disjoint within a phase and reuse the same space between phases.
        var cursor = fixed;
        plan.reserve(.patches, &cursor);
        plan.reserve(.embedded, &cursor);
        cursor = fixed;
        for ([_]Plane{ .q, .k, .v, .attention }) |key| plan.reserve(key, &cursor);
        cursor = fixed;
        plan.reserve(.wide, &cursor);
        plan.reserve(.merged, &cursor);
        return plan;
    }
};

pub const max_image_side = 4096;

/// The released checkpoint for released-weight tests: `variable` when set,
/// else `thinkingmachines/Inkling-2-Mini` in the shared model store when it
/// holds a config, so hosts that keep the checkpoint run them by default.
pub fn releasedCheckpointDir(a: std.mem.Allocator, variable: [:0]const u8) !?[]u8 {
    if (@import("antfly_platform").env.getenv(variable)) |dir| return try a.dupe(u8, dir);
    // The shared model store (host/runtime_paths.zig's default). That file is
    // its own module in the antfly build, so it cannot be imported by path here.
    const platform = @import("antfly_platform");
    const models = if (platform.env.getenv("ANTFLY_INFERENCE_MODELS_DIR")) |value|
        try a.dupe(u8, value)
    else
        try std.fs.path.join(a, &.{ platform.env.getenv("HOME") orelse return null, ".antfly", "inference", "models" });
    defer a.free(models);
    const dir = try std.fs.path.join(a, &.{ models, "thinkingmachines", "Inkling-2-Mini" });
    errdefer a.free(dir);
    const config = try std.fs.path.join(a, &.{ dir, "config.json" });
    defer a.free(config);
    if (!@import("../util/c_file.zig").fileExists(a, config)) {
        a.free(dir);
        return null;
    }
    return dir;
}

/// Test fixture for the 64-wide-head bidirectional attention stage: BF16
/// query, key and value rows of `width` columns from a fixed generator, and
/// the F64 reference softmax(q k^T / 8) v per head.
pub const AttentionFixture = struct {
    rows: u32,
    q: []u16,
    k: []u16,
    v: []u16,
    expected: []f64,
    /// sum_j p_j |v_j| / sum_j p_j per output: what F16 probabilities can move it by.
    weighted: []f64,

    fn bf16(x: f32) u16 {
        const bits: u32 = @bitCast(x);
        return @intCast((bits +% 0x7fff +% ((bits >> 16) & 1)) >> 16);
    }

    fn value(bits: u16) f64 {
        return @as(f32, @bitCast(@as(u32, bits) << 16));
    }

    pub fn init(a: std.mem.Allocator, rows: u32, seed: u64) !AttentionFixture {
        const count = @as(usize, rows) * width;
        var result: AttentionFixture = .{ .rows = rows, .q = try a.alloc(u16, count), .k = undefined, .v = undefined, .expected = undefined, .weighted = undefined };
        errdefer a.free(result.q);
        result.k = try a.alloc(u16, count);
        errdefer a.free(result.k);
        result.v = try a.alloc(u16, count);
        errdefer a.free(result.v);
        result.expected = try a.alloc(f64, count);
        errdefer a.free(result.expected);
        result.weighted = try a.alloc(f64, count);
        errdefer a.free(result.weighted);
        var prng = std.Random.DefaultPrng.init(seed);
        const random = prng.random();
        // Scores spread over several units so the softmax is neither flat nor one-hot.
        for (result.q, result.k, result.v) |*q, *k, *v| {
            q.* = bf16((random.float(f32) - 0.5) * 3);
            k.* = bf16((random.float(f32) - 0.5) * 3);
            v.* = bf16((random.float(f32) - 0.5) * 4);
        }
        const scores = try a.alloc(f64, rows);
        defer a.free(scores);
        for (0..width / 64) |head| for (0..rows) |i| {
            var peak = -std.math.inf(f64);
            for (0..rows) |j| {
                var dot: f64 = 0;
                for (0..64) |d| dot += value(result.q[i * width + head * 64 + d]) * value(result.k[j * width + head * 64 + d]);
                scores[j] = dot / 8;
                peak = @max(peak, scores[j]);
            }
            var total: f64 = 0;
            for (scores) |*score| {
                score.* = @exp(score.* - peak);
                total += score.*;
            }
            for (0..64) |d| {
                var sum: f64 = 0;
                var magnitude: f64 = 0;
                for (0..rows) |j| {
                    const x = value(result.v[j * width + head * 64 + d]);
                    sum += scores[j] * x;
                    magnitude += scores[j] * @abs(x);
                }
                result.expected[i * width + head * 64 + d] = sum / total;
                result.weighted[i * width + head * 64 + d] = magnitude / total;
            }
        };
        return result;
    }

    pub fn deinit(self: AttentionFixture, a: std.mem.Allocator) void {
        a.free(self.q);
        a.free(self.k);
        a.free(self.v);
        a.free(self.expected);
        a.free(self.weighted);
    }

    /// The largest error over the BF16 output as a fraction of the rounding
    /// a tile with F16 probabilities declares (at most 1 passes): half a BF16
    /// step at the reference value plus 2^-11 (half an F16 step, relative) of
    /// sum p|v| / sum p. A single key (p = 1) leaves only the half step.
    pub fn maxTileError(self: AttentionFixture, actual: []const u16) f64 {
        var worst: f64 = 0;
        for (actual, self.expected, self.weighted) |bits, expected, weighted| {
            const step = if (expected == 0) 0 else std.math.pow(f64, 2, @floor(std.math.log2(@abs(expected))) - 7);
            const probability_term = if (self.rows == 1) 0 else weighted / 2048.0;
            const bound = 0.5 * step + probability_term + 1e-30;
            worst = @max(worst, @abs(value(bits) - expected) / bound);
        }
        return worst;
    }

    /// The largest error over the BF16 output in units of its own rounding
    /// step at the reference value (half a step is a correctly rounded result).
    pub fn maxError(self: AttentionFixture, actual: []const u16) f64 {
        var worst: f64 = 0;
        for (actual, self.expected) |bits, expected| {
            const magnitude = @max(@abs(expected), 1e-3);
            const step = std.math.pow(f64, 2, @floor(std.math.log2(magnitude)) - 7);
            worst = @max(worst, @abs(value(bits) - expected) / step);
        }
        return worst;
    }

    /// Rows that exercise one query, a partial query block, a partial key
    /// tile and several of each.
    pub const row_counts = [_]u32{ 1, 33, 65, 130 };
};

test "Inkling image grid pads each dimension to complete merge blocks" {
    const rgb: [41 * 79 * 3]u8 = undefined;
    const geometry = try Geometry.fromRgb(&rgb, 41, 79);
    try std.testing.expectEqual(@as(u32, 4), geometry.grid_x);
    try std.testing.expectEqual(@as(u32, 4), geometry.grid_y);
    try std.testing.expectEqual(@as(u32, 16), geometry.patchRows());
    try std.testing.expectEqual(@as(u32, 4), geometry.mergedRows());
    try std.testing.expectError(error.InvalidInkling2Image, Geometry.fromRgb(rgb[1..], 41, 79));
    try std.testing.expectError(error.InvalidInkling2Image, Geometry.fromRgb(&.{}, 4097, 1));
}

test "Inkling vision workspaces keep live planes disjoint at each phase" {
    for ([_]Geometry{ .fromDimensions(1, 1), .fromDimensions(41, 79), .fromDimensions(max_image_side, max_image_side) }) |geometry| {
        const plan = WorkspacePlan.init(geometry);
        for ([_][]const Plane{
            &.{ .hidden, .normalized, .patches, .embedded },
            &.{ .hidden, .normalized, .q, .k, .v, .attention },
            &.{ .hidden, .normalized, .wide, .merged },
        }) |phase| {
            var end: usize = 0;
            for (phase) |plane| {
                const offset = plan.offsets.get(plane);
                try std.testing.expect(offset % 256 == 0 and offset >= end);
                end = offset + plan.elements.get(plane) * @sizeOf(u16);
            }
            try std.testing.expect(end <= plan.bytes);
        }
        try std.testing.expectEqual(plan.offsets.get(.normalized), plan.offsets.get(.update));
        try std.testing.expectEqual(plan.offsets.get(.patches), plan.offsets.get(.q));
        try std.testing.expectEqual(plan.offsets.get(.q), plan.offsets.get(.wide));
    }
}
