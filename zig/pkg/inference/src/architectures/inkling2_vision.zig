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
    try built_architectures.skipUnless(.inkling2);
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

// The tower on the shared vision encoder block (`vision_encoder_ops.zig`):
// 23 layers over the 20-pixel patch grid with one class row, the 2x2 merge
// and the projector into the decoder's 2,304-wide rows. The result is the
// image's decoder input rows for `inkling2_ops.append`.

const ops = @import("../ops/ops.zig");
const vision_encoder = @import("vision_encoder_ops.zig");

pub const Capture = vision_encoder.Capture;

pub const encoder_config: vision_encoder.Config = .{
    .width = width,
    .heads = width / 64,
    .head_dim = 64,
    .inner = inner,
    .epsilon = eps,
    .activation = .gelu,
    .rotary = .patch_grid,
};

fn tensorBytes(source: anytype, name: []const u8, shape: []const i64) ![]const u8 {
    const entry = source.reader.header.tensors.get(name) orelse return error.MissingInkling2Weight;
    if (entry.dtype != .bf16 or entry.encoding != .dense or !std.mem.eql(i64, entry.shape, shape)) return error.InvalidInkling2Weight;
    return source.reader.rawTensorBytes(name);
}

fn upload(cb: *const ops.ComputeBackend, bytes: []const u8, shape: []const i64) !ops.CT {
    var dims: [2]i64 = .{ 1, 1 };
    if (shape.len == 1) dims[1] = shape[0] else dims = .{ shape[0], shape[1] };
    return (try cb.fromConstantBytes(bytes, .i16, &dims)) orelse error.UnsupportedTensorType;
}

/// The checkpoint's tower tensors by their safetensors names.
fn CheckpointTensors(comptime Source: type) type {
    return struct {
        source: Source,

        fn model(self: @This(), _: std.mem.Allocator, key: Weight) ![]const u8 {
            var name_buf: [128]u8 = undefined;
            const tensor = model_tensors.get(key);
            return tensorBytes(self.source, try std.fmt.bufPrint(&name_buf, "model.visual.{s}", .{tensor.name}), tensor.shape);
        }

        fn layer(self: @This(), _: std.mem.Allocator, index: usize, key: Layer) ![]const u8 {
            var name_buf: [128]u8 = undefined;
            const tensor = layer_tensors.get(key);
            return tensorBytes(self.source, try std.fmt.bufPrint(&name_buf, "model.visual.backbone.layers.{d}.{s}", .{ index, tensor.name }), tensor.shape);
        }
    };
}

/// The projector GGUF's tower tensors (`inkling2_gguf.visionModelTensor`).
const GgufTensors = struct {
    reader: *const @import("inkling2_gguf.zig").Reader,

    fn model(self: @This(), a: std.mem.Allocator, key: Weight) ![]const u8 {
        const gguf = @import("inkling2_gguf.zig");
        const spec = gguf.visionModelTensor(key);
        const raw = try self.reader.bf16(a, spec.name, spec.shape());
        if (key != .patch) return raw;
        // GGUF stores each filter as CHW; the patch projection takes HWC.
        const hwc = try a.alloc(u8, raw.len);
        for (0..width) |filter| for (0..400) |pixel| for (0..3) |channel| {
            const from = 2 * (filter * patch_features + channel * 400 + pixel);
            const to = 2 * (filter * patch_features + pixel * 3 + channel);
            @memcpy(hwc[to..][0..2], raw[from..][0..2]);
        };
        return hwc;
    }

    fn layer(self: @This(), a: std.mem.Allocator, index: usize, key: Layer) ![]const u8 {
        var name_buf: [80]u8 = undefined;
        const spec = try @import("inkling2_gguf.zig").visionLayerTensor(&name_buf, index, key);
        return self.reader.bf16(a, spec.name, spec.shape());
    }
};

/// The tower's weights on a `ComputeBackend`.
pub const Vision = struct {
    weights: std.EnumArray(Weight, ops.CT),
    layers: [layers]std.EnumArray(Layer, ops.CT),
    blocks: [layers]vision_encoder.Layer,

    /// From the checkpoint (`inkling2_checkpoint.Checkpoint`).
    pub fn load(cb: *const ops.ComputeBackend, source: anytype) !Vision {
        return loadFrom(cb, std.heap.page_allocator, CheckpointTensors(@TypeOf(source)){ .source = source });
    }

    /// From the released projector GGUF (`mmproj-*.gguf`, `clip` with the
    /// Inkling 2 image contract): its BF16 tensors, each patch filter
    /// reordered from CHW to the HWC the patch projection reads.
    pub fn loadGguf(cb: *const ops.ComputeBackend, allocator: std.mem.Allocator, path: []const u8) !Vision {
        const gguf = @import("inkling2_gguf.zig");
        var reader = try gguf.Reader.openArchitecture(allocator, path, "clip");
        defer reader.deinit();
        const contract = try @import("projector_format.zig").inspectFileContract(&reader.file);
        if (contract.kind != .clip_inkling2v_image) return error.UnsupportedInkling2Checkpoint;
        return loadFrom(cb, allocator, GgufTensors{ .reader = &reader });
    }

    fn loadFrom(cb: *const ops.ComputeBackend, allocator: std.mem.Allocator, source: anytype) !Vision {
        var scratch = std.heap.ArenaAllocator.init(allocator);
        defer scratch.deinit();
        const memory_site = @import("inkling2_ops.zig").memory_site;
        const previous_site = memory_site.enterSite(.weights);
        defer _ = memory_site.enterSite(previous_site);
        var self: Vision = undefined;
        var loaded: usize = 0;
        errdefer for (self.weights.values[0..loaded]) |t| cb.free(t);
        for (std.enums.values(Weight), &self.weights.values) |key, *slot| {
            const tensor = model_tensors.get(key);
            slot.* = try upload(cb, try source.model(scratch.allocator(), key), tensor.shape);
            _ = scratch.reset(.retain_capacity);
            loaded += 1;
        }
        var layers_loaded: usize = 0;
        var in_layer: usize = 0;
        errdefer {
            for (self.layers[0..layers_loaded]) |*layer| for (&layer.values) |t| cb.free(t);
            if (layers_loaded < layers) for (self.layers[layers_loaded].values[0..in_layer]) |t| cb.free(t);
        }
        for (&self.layers, &self.blocks, 0..) |*layer, *block, index| {
            in_layer = 0;
            for (std.enums.values(Layer), &layer.values) |key, *slot| {
                const tensor = layer_tensors.get(key);
                slot.* = try upload(cb, try source.layer(scratch.allocator(), index, key), tensor.shape);
                _ = scratch.reset(.retain_capacity);
                in_layer += 1;
            }
            layers_loaded += 1;
            block.* = .{
                .attention_norm = .{ .gamma = layer.get(.ln1), .beta = layer.get(.bias1) },
                .q = .{ .weight = layer.get(.q), .bias = layer.get(.q_bias) },
                .k = .{ .weight = layer.get(.k), .bias = layer.get(.k_bias) },
                .v = .{ .weight = layer.get(.v), .bias = layer.get(.v_bias) },
                .out = .{ .weight = layer.get(.out), .bias = layer.get(.out_bias) },
                .attention_scale = layer.get(.scale1),
                .mlp_norm = .{ .gamma = layer.get(.ln2), .beta = layer.get(.bias2) },
                .up = .{ .weight = layer.get(.up), .bias = layer.get(.up_bias) },
                .down = .{ .weight = layer.get(.down), .bias = layer.get(.down_bias) },
                .mlp_scale = layer.get(.scale2),
            };
        }
        return self;
    }

    pub fn deinit(self: *Vision, cb: *const ops.ComputeBackend) void {
        for (&self.layers) |*layer| for (&layer.values) |t| cb.free(t);
        for (&self.weights.values) |t| cb.free(t);
    }
};

fn markStage(cb: *const ops.ComputeBackend, stage: vision_encoder.Stage) void {
    @import("inkling2_ops.zig").Profile.mark(cb, switch (stage) {
        .projections => .vision_projections,
        .attention => .vision_attention,
        .other => .vision_other,
    });
}

/// The image's decoder input rows, BF16 `[geometry.mergedRows(), 2304]`,
/// from RGB bytes `[y, x, 3]`. The caller frees them on `cb`.
pub fn encode(cb: *const ops.ComputeBackend, vision: *const Vision, rgb: []const u8, x: u32, y: u32) !ops.CT {
    return encodeCaptured(cb, vision, rgb, x, y, null);
}

/// `encode` with each layer's rows passed to `capture` (`vision_encoder.Capture`).
pub fn encodeCaptured(cb: *const ops.ComputeBackend, vision: *const Vision, rgb: []const u8, x: u32, y: u32, capture: ?vision_encoder.Capture) !ops.CT {
    const Profile = @import("inkling2_ops.zig").Profile;
    const geometry = try Geometry.fromRgb(rgb, x, y);
    const patch_rows = geometry.patchRows();
    const e: vision_encoder.Encoder = .{
        .cb = cb,
        .config = encoder_config,
        .shape = .{ .rows = patch_rows + 1, .grid_x = geometry.grid_x, .grid_y = geometry.grid_y, .lead_rows = 1 },
        .marker = markStage,
        .capture = capture,
    };
    const rows = e.shape.rows;
    Profile.start(cb);
    defer Profile.mark(cb, .vision_other);
    const pixels = (try cb.fromConstantBytes(rgb, .u8, &.{@intCast(rgb.len)})) orelse return error.UnsupportedTensorType;
    const patches = blk: {
        defer cb.free(pixels);
        break :blk try e.patchStage(.{ .stage = .patches, .input = pixels, .rows = patch_rows, .width = width, .image_x = x, .image_y = y });
    };
    const embedded = blk: {
        defer cb.free(patches);
        break :blk try e.linear(patches, .{ .weight = vision.weights.get(.patch) }, patch_rows, patch_features, width, .none);
    };
    const positioned = blk: {
        defer cb.free(embedded);
        break :blk try e.patchStage(.{ .stage = .positions, .input = embedded, .second = vision.weights.get(.pos), .third = vision.weights.get(.cls), .fourth = vision.weights.get(.cls_pos), .rows = rows, .width = width });
    };
    const hidden = blk: {
        defer cb.free(positioned);
        break :blk try e.norm(positioned, .{ .gamma = vision.weights.get(.pre), .beta = vision.weights.get(.pre_bias) }, rows);
    };
    const encoded = try e.layers(hidden, &vision.blocks, true);
    const merged = blk: {
        defer cb.free(encoded);
        break :blk try e.patchStage(.{ .stage = .merge, .input = encoded, .rows = rows, .width = width });
    };
    defer cb.free(merged);
    const projector: vision_encoder.Projector = .{
        .in = .{ .weight = vision.weights.get(.in) },
        .out = .{ .weight = vision.weights.get(.out) },
        .in_width = width * 4,
        .inner = inner,
        .out_width = text_width,
    };
    return projector.project(e, merged, geometry.mergedRows());
}

/// The plan key of `encodePlanned` for an `x` by `y` image.
pub fn planKey(x: u32, y: u32) u64 {
    const geometry = Geometry.fromDimensions(x, y);
    return vision_encoder.planKey("inkling2", &.{ geometry.grid_x, geometry.grid_y, x, y });
}

/// The tower plans a plan keeps: the `capacity` image shapes used last, so
/// a repeated shape replays its recording while device memory stays at two
/// shapes' activations (a 4096x4096 tower's are about a gigabyte). The
/// least recently used shape is forgotten.
pub const TowerPlans = struct {
    pub const capacity = 2;
    keys: [capacity]u64 = undefined,
    count: usize = 0,

    /// `key` was just used on `plan`.
    pub fn touch(self: *TowerPlans, plan: anytype, key: u64) void {
        var index: usize = 0;
        while (index < self.count and self.keys[index] != key) : (index += 1) {}
        if (index == self.count) {
            if (self.count == capacity) {
                plan.forget(self.keys[capacity - 1]);
                index = capacity - 1;
            } else self.count += 1;
        }
        // Move to the front.
        while (index > 0) : (index -= 1) self.keys[index] = self.keys[index - 1];
        self.keys[0] = key;
    }

    pub fn forgetAll(self: *TowerPlans, plan: anytype) void {
        for (self.keys[0..self.count]) |key| plan.forget(key);
        self.count = 0;
    }
};

test "Inkling tower plans keep the two shapes used last" {
    try built_architectures.skipUnless(.inkling2);
    const Recorder = struct {
        forgotten: [8]u64 = undefined,
        count: usize = 0,
        fn forget(self: *@This(), key: u64) void {
            self.forgotten[self.count] = key;
            self.count += 1;
        }
    };
    var recorder: Recorder = .{};
    var plans: TowerPlans = .{};
    for ([_]u64{ 1, 2, 1, 3, 3, 4 }) |key| plans.touch(&recorder, key);
    // 1 was used again before 3 arrived, so 2 goes, then 1.
    try std.testing.expectEqualSlices(u64, &.{ 2, 1 }, recorder.forgotten[0..recorder.count]);
    try std.testing.expectEqualSlices(u64, &.{ 4, 3 }, plans.keys[0..plans.count]);
}

/// `encode` through a recorded plan, one recording per image shape. The
/// rows come back detached to `cb`; the caller frees them on `cb`.
pub fn encodePlanned(cb: *const ops.ComputeBackend, plan: anytype, vision: *const Vision, rgb: []const u8, x: u32, y: u32) !ops.CT {
    _ = try Geometry.fromRgb(rgb, x, y);
    const Context = struct { vision: *const Vision, rgb: []const u8, x: u32, y: u32 };
    return vision_encoder.encodePlanned(cb, plan, planKey(x, y), Context{ .vision = vision, .rgb = rgb, .x = x, .y = y }, struct {
        fn run(planned: *const ops.ComputeBackend, c: Context) anyerror!ops.CT {
            return encode(planned, c.vision, c.rgb, c.x, c.y);
        }
    }.run);
}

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
    try built_architectures.skipUnless(.inkling2);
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
    try built_architectures.skipUnless(.inkling2);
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

const built_architectures = @import("built.zig");
