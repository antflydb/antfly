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

//! TransNet V2 shot-boundary weights, read from the published ONNX export.
//!
//! The export (`edgetools/transnetv2`, `transnetv2.onnx`, MIT, mirrored from
//! `elya5/transnetv2`) keeps PyTorch's parameter names for every convolution
//! and batch norm; its linear layers are anonymous `MatMul` initializers,
//! found here through the nodes that read them. The graph itself is not run:
//! it uses 3-D convolutions and a histogram `ScatterElements` the in-house
//! importer does not execute. Loading reshapes the parameters for
//! `architectures/transnetv2.zig`:
//!
//! - Each (2+1)-D convolution keeps its spatial `[2F, C, 1, 3, 3]` kernel as a
//!   per-frame `[2F, C, 3, 3]` 2-D kernel. Its temporal `[F, 2F, 3, 1, 1]`
//!   kernel becomes a pointwise `[F, 3 * 2F]` kernel over the three
//!   time-shifted copies of its input, stacked tap-major.
//! - Inference batch norm (`eps = 1e-3`) is folded into the temporal kernels
//!   and becomes their bias; those convolutions have none of their own.
//! - `MatMul` weights `[in, out]` are transposed to the `[out, in]` linear
//!   layout, and `fc1`'s spatial columns are permuted from PyTorch's
//!   channels-last flattening `(h, w, c)` to the channel-major `(c, h, w)`
//!   layout the convolutions produce.

const std = @import("std");
const onnx_graph = @import("onnx_graph");
const c_file = @import("../util/c_file.zig");

/// Frame geometry the network was trained on: RGB, 48x27.
pub const frame_width: usize = 48;
pub const frame_height: usize = 27;
pub const frame_bytes: usize = frame_width * frame_height * 3;
/// Frames in one network input, and the context kept on either side of the
/// `step_frames` whose predictions each window contributes.
pub const window_frames: usize = 100;
pub const context_frames: usize = 25;
pub const step_frames: usize = window_frames - 2 * context_frames;
/// Frames compared on either side of each frame, inclusive of itself.
pub const lookup_window: usize = 101;

pub const blocks: usize = 3;
pub const cells_per_block: usize = 2;
pub const dilations = [_]usize{ 1, 2, 4, 8 };
pub const base_filters: usize = 16;
pub const similarity_dim: usize = 128;
pub const branch_dim: usize = 128;
pub const hidden_dim: usize = 1024;
pub const batch_norm_eps: f32 = 1e-3;

/// Channels each branch of block `block` produces (`F * 2^block`).
pub fn blockFilters(block: usize) usize {
    return base_filters << @intCast(block);
}

/// Channels block `block` outputs: four dilation branches.
pub fn blockChannels(block: usize) usize {
    return 4 * blockFilters(block);
}

/// Input channels of cell `cell` in block `block`.
pub fn cellInputChannels(block: usize, cell: usize) usize {
    if (cell != 0) return blockChannels(block);
    return if (block == 0) 3 else blockChannels(block - 1);
}

/// Spatial size after `block` blocks of 2x2 average pooling (floor).
pub fn spatialAfter(pooled_blocks: usize) [2]usize {
    var h = frame_height;
    var w = frame_width;
    for (0..pooled_blocks) |_| {
        h /= 2;
        w /= 2;
    }
    return .{ h, w };
}

/// Mean-pooled block features compared across frames: 64 + 128 + 256.
pub fn featureChannels() usize {
    var total: usize = 0;
    for (0..blocks) |block| total += blockChannels(block);
    return total;
}

/// The flattened last block, `C * H * W` = 256 * 3 * 6.
pub fn spatialFeatures() usize {
    const size = spatialAfter(blocks);
    return blockChannels(blocks - 1) * size[0] * size[1];
}

/// `fc1` input: color-histogram branch, frame-similarity branch, then the
/// flattened last block.
pub fn denseInput() usize {
    return 2 * branch_dim + spatialFeatures();
}

pub const Branch = struct {
    /// `[2F, C, 3, 3]`.
    spatial: []f32,
    /// `[F, 3 * 2F]`, tap-major: tap 0 reads frame `t - d`, 1 frame `t`,
    /// 2 frame `t + d`. Batch norm scale folded in.
    temporal: []f32,
    /// `[F]`, the folded batch norm shift.
    bias: []f32,
};

pub const Cell = struct {
    branches: [dilations.len]Branch,
};

/// Host-resident parameters in the layout the forward reads. Owns every slice.
pub const Weights = struct {
    allocator: std.mem.Allocator,
    cells: [blocks][cells_per_block]Cell,
    /// `[128, 448]` / `[128]`.
    projection: []f32,
    projection_bias: []f32,
    /// `[128, 101]` / `[128]`: the frame-similarity and color-histogram heads.
    similarity_fc: []f32,
    similarity_fc_bias: []f32,
    histogram_fc: []f32,
    histogram_fc_bias: []f32,
    /// `[1024, 4864]` / `[1024]`, columns `[histogram, similarity, (c, h, w)]`.
    fc1: []f32,
    fc1_bias: []f32,
    /// `[2, 1024]` / `[2]`: row 0 the cut frame, row 1 every transition frame.
    classifier: []f32,
    classifier_bias: []f32,

    pub fn load(allocator: std.mem.Allocator, onnx_path: []const u8) !Weights {
        const data = try c_file.readFile(allocator, onnx_path);
        defer allocator.free(data);
        return loadFromBytes(allocator, data);
    }

    pub fn loadFromBytes(allocator: std.mem.Allocator, data: []const u8) !Weights {
        var model = try onnx_graph.proto.parseModelProto(allocator, data);
        defer model.deinit(allocator);
        const graph = model.graph orelse return error.InvalidTransNetV2Model;
        return fromGraph(allocator, &graph);
    }

    fn fromGraph(allocator: std.mem.Allocator, graph: *const onnx_graph.proto.GraphProto) !Weights {
        var self: Weights = undefined;
        self.allocator = allocator;
        // Every slice starts empty so a partial load frees exactly what it made.
        for (&self.cells) |*block| for (block) |*cell| for (&cell.branches) |*branch| {
            branch.* = .{ .spatial = &.{}, .temporal = &.{}, .bias = &.{} };
        };
        inline for (owned_fields) |name| @field(self, name) = &.{};
        errdefer self.deinit();

        for (0..blocks) |block| for (0..cells_per_block) |cell| {
            try loadCell(allocator, graph, block, cell, &self.cells[block][cell]);
        };

        const features = featureChannels();
        self.projection = try transposedMatMul(allocator, graph, "/model/frame_sim_layer/projection/MatMul", features, similarity_dim);
        self.projection_bias = try floats(allocator, graph, "model.frame_sim_layer.projection.bias", similarity_dim);
        self.similarity_fc = try transposedMatMul(allocator, graph, "/model/frame_sim_layer/fc/MatMul", lookup_window, branch_dim);
        self.similarity_fc_bias = try floats(allocator, graph, "model.frame_sim_layer.fc.bias", branch_dim);
        self.histogram_fc = try transposedMatMul(allocator, graph, "/model/color_hist_layer/fc/MatMul", lookup_window, branch_dim);
        self.histogram_fc_bias = try floats(allocator, graph, "model.color_hist_layer.fc.bias", branch_dim);

        const dense_in = denseInput();
        const fc1_source = try matMulWeight(allocator, graph, "/model/fc1/MatMul", dense_in, hidden_dim);
        defer allocator.free(fc1_source);
        self.fc1 = try allocator.alloc(f32, hidden_dim * dense_in);
        permuteDense(fc1_source, self.fc1);
        self.fc1_bias = try floats(allocator, graph, "model.fc1.bias", hidden_dim);

        self.classifier = try allocator.alloc(f32, 2 * hidden_dim);
        self.classifier_bias = try allocator.alloc(f32, 2);
        inline for (.{ "/model/cls_layer1/MatMul", "/model/cls_layer2/MatMul" }, .{ "model.cls_layer1.bias", "model.cls_layer2.bias" }, 0..) |node, bias_name, row| {
            const column = try matMulWeight(allocator, graph, node, hidden_dim, 1);
            defer allocator.free(column);
            @memcpy(self.classifier[row * hidden_dim ..][0..hidden_dim], column);
            const bias = try floats(allocator, graph, bias_name, 1);
            defer allocator.free(bias);
            self.classifier_bias[row] = bias[0];
        }
        return self;
    }

    const owned_fields = .{ "projection", "projection_bias", "similarity_fc", "similarity_fc_bias", "histogram_fc", "histogram_fc_bias", "fc1", "fc1_bias", "classifier", "classifier_bias" };

    pub fn deinit(self: *Weights) void {
        const allocator = self.allocator;
        for (&self.cells) |*block| for (block) |*cell| for (&cell.branches) |*branch| {
            allocator.free(branch.spatial);
            allocator.free(branch.temporal);
            allocator.free(branch.bias);
        };
        inline for (owned_fields) |name| allocator.free(@field(self, name));
        self.* = undefined;
    }

    /// Bytes of parameters held.
    pub fn byteSize(self: *const Weights) usize {
        var count: usize = 0;
        for (self.cells) |block| for (block) |cell| for (cell.branches) |branch| {
            count += branch.spatial.len + branch.temporal.len + branch.bias.len;
        };
        inline for (owned_fields) |name| count += @field(self, name).len;
        return count * @sizeOf(f32);
    }
};

fn loadCell(allocator: std.mem.Allocator, graph: *const onnx_graph.proto.GraphProto, block: usize, cell_index: usize, cell: *Cell) !void {
    const in_channels = cellInputChannels(block, cell_index);
    const filters = blockFilters(block);
    const mid = 2 * filters;
    var name_buf: [128]u8 = undefined;

    // Batch norm over the four concatenated branches, folded per channel.
    const channels = 4 * filters;
    const bn = struct {
        fn read(a: std.mem.Allocator, g: *const onnx_graph.proto.GraphProto, buf: []u8, b: usize, c: usize, field: []const u8, len: usize) ![]f32 {
            return floats(a, g, try std.fmt.bufPrint(buf, "model.SDDCNN.{d}.DDCNN.{d}.bn.{s}", .{ b, c, field }), len);
        }
    };
    const gamma = try bn.read(allocator, graph, &name_buf, block, cell_index, "weight", channels);
    defer allocator.free(gamma);
    const beta = try bn.read(allocator, graph, &name_buf, block, cell_index, "bias", channels);
    defer allocator.free(beta);
    const mean = try bn.read(allocator, graph, &name_buf, block, cell_index, "running_mean", channels);
    defer allocator.free(mean);
    const variance = try bn.read(allocator, graph, &name_buf, block, cell_index, "running_var", channels);
    defer allocator.free(variance);

    for (dilations, 0..) |dilation, b| {
        const branch = &cell.branches[b];
        branch.spatial = try floats(allocator, graph, try std.fmt.bufPrint(&name_buf, "model.SDDCNN.{d}.DDCNN.{d}.Conv3D_{d}.layers.0.weight", .{ block, cell_index, dilation }), mid * in_channels * 9);
        const temporal = try floats(allocator, graph, try std.fmt.bufPrint(&name_buf, "model.SDDCNN.{d}.DDCNN.{d}.Conv3D_{d}.layers.1.weight", .{ block, cell_index, dilation }), filters * mid * 3);
        defer allocator.free(temporal);
        branch.temporal = try allocator.alloc(f32, filters * 3 * mid);
        branch.bias = try allocator.alloc(f32, filters);
        for (0..filters) |o| {
            const channel = b * filters + o;
            const scale = gamma[channel] / @sqrt(variance[channel] + batch_norm_eps);
            branch.bias[o] = beta[channel] - mean[channel] * scale;
            // Source layout `[F, 2F, 3, 1, 1]`; destination `[F, 3, 2F]`.
            for (0..3) |k| for (0..mid) |c| {
                branch.temporal[(o * 3 + k) * mid + c] = temporal[(o * mid + c) * 3 + k] * scale;
            };
        }
    }
}

/// `fc1` columns: histogram and similarity branches keep their place; the
/// spatial block moves from `(h, w, c)` to `(c, h, w)`. Source `[in, out]`.
fn permuteDense(source: []const f32, destination: []f32) void {
    const dense_in = denseInput();
    const size = spatialAfter(blocks);
    const area = size[0] * size[1];
    const channels = blockChannels(blocks - 1);
    for (0..dense_in) |column| {
        const source_row = if (column < 2 * branch_dim) column else blk: {
            const offset = column - 2 * branch_dim;
            const c = offset / area;
            const hw = offset % area;
            break :blk 2 * branch_dim + hw * channels + c;
        };
        for (0..hidden_dim) |o| destination[o * dense_in + column] = source[source_row * hidden_dim + o];
    }
}

fn initializer(graph: *const onnx_graph.proto.GraphProto, name: []const u8) ?*const onnx_graph.proto.TensorProto {
    for (graph.initializers) |*tensor| if (std.mem.eql(u8, tensor.name, name)) return tensor;
    return null;
}

fn floats(allocator: std.mem.Allocator, graph: *const onnx_graph.proto.GraphProto, name: []const u8, expected_len: usize) ![]f32 {
    const tensor = initializer(graph, name) orelse return error.MissingTransNetV2Weight;
    if (tensor.isExternal()) return error.UnsupportedTransNetV2WeightStorage;
    if (tensor.data_type != .float32) return error.InvalidTransNetV2Model;
    const bytes = if (tensor.raw_data.len > 0) tensor.raw_data else tensor.float_data;
    if (bytes.len != expected_len * 4) return error.InvalidTransNetV2Model;
    const out = try allocator.alloc(f32, expected_len);
    for (out, 0..) |*value, i| value.* = @bitCast(std.mem.readInt(u32, bytes[i * 4 ..][0..4], .little));
    return out;
}

/// The `[rows, cols]` weight operand of the `MatMul` node `node_name`.
fn matMulWeight(allocator: std.mem.Allocator, graph: *const onnx_graph.proto.GraphProto, node_name: []const u8, rows: usize, cols: usize) ![]f32 {
    for (graph.nodes) |node| {
        if (!std.mem.eql(u8, node.name, node_name)) continue;
        if (!std.mem.eql(u8, node.op_type, "MatMul") or node.inputs.len != 2) return error.InvalidTransNetV2Model;
        return floats(allocator, graph, node.inputs[1], rows * cols);
    }
    return error.MissingTransNetV2Weight;
}

/// A `MatMul` weight `[in, out]` as a linear weight `[out, in]`.
fn transposedMatMul(allocator: std.mem.Allocator, graph: *const onnx_graph.proto.GraphProto, node_name: []const u8, in_dim: usize, out_dim: usize) ![]f32 {
    const source = try matMulWeight(allocator, graph, node_name, in_dim, out_dim);
    defer allocator.free(source);
    const out = try allocator.alloc(f32, in_dim * out_dim);
    for (0..in_dim) |i| for (0..out_dim) |o| {
        out[o * in_dim + i] = source[i * out_dim + o];
    };
    return out;
}

/// The published export, under the inference model root.
pub fn defaultModelPath(allocator: std.mem.Allocator) !?[]u8 {
    const home_z = std.c.getenv("HOME") orelse return null;
    return try std.fs.path.join(allocator, &.{ std.mem.span(home_z), ".antfly", "inference", "models", "edgetools", "transnetv2", "transnetv2.onnx" });
}

test "transnetv2 geometry matches the reference network" {
    try std.testing.expectEqual(@as(usize, 448), featureChannels());
    try std.testing.expectEqual(@as(usize, 4608), spatialFeatures());
    try std.testing.expectEqual(@as(usize, 4864), denseInput());
    try std.testing.expectEqual([2]usize{ 13, 24 }, spatialAfter(1));
    try std.testing.expectEqual([2]usize{ 3, 6 }, spatialAfter(3));
    try std.testing.expectEqual(@as(usize, 3), cellInputChannels(0, 0));
    try std.testing.expectEqual(@as(usize, 64), cellInputChannels(0, 1));
    try std.testing.expectEqual(@as(usize, 64), cellInputChannels(1, 0));
    try std.testing.expectEqual(@as(usize, 256), cellInputChannels(2, 1));
    try std.testing.expectEqual(@as(usize, 50), step_frames);
}

test "transnetv2 fc1 permutation moves channels-last columns to channel-major" {
    const a = std.testing.allocator;
    const dense_in = denseInput();
    // Source `[in, out]` whose value encodes its input row.
    const source = try a.alloc(f32, dense_in * hidden_dim);
    defer a.free(source);
    for (0..dense_in) |row| for (0..hidden_dim) |o| {
        source[row * hidden_dim + o] = @floatFromInt(row);
    };
    const destination = try a.alloc(f32, hidden_dim * dense_in);
    defer a.free(destination);
    permuteDense(source, destination);
    // Branch columns stay; channel 1 at (h, w) = (0, 0) came from row 256 + 1.
    try std.testing.expectEqual(@as(f32, 5), destination[5]);
    try std.testing.expectEqual(@as(f32, 256 + 1), destination[256 + 18]);
    // Channel 0 at (h, w) = (0, 1) came from row 256 + 256.
    try std.testing.expectEqual(@as(f32, 256 + 256), destination[256 + 1]);
    try std.testing.expectEqual(@as(f32, 256 + 1), destination[3 * dense_in + 256 + 18]);
}
