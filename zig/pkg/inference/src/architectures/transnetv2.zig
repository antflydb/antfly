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

//! TransNet V2 (Souček and Lokoč, 2020) over `ComputeBackend`, so native,
//! Metal, CUDA and WASM share one forward.
//!
//! One window of `window_frames` RGB 48x27 frames yields, per frame, the
//! probability that a shot ends on it and the probability that it lies
//! inside a transition. Activations are frame-major and channel-major,
//! `[T, C, H, W]`, so every convolution is a 2-D convolution batched over
//! frames:
//!
//! - A (2+1)-D convolution's spatial `1x3x3` kernel is a 3x3 `conv2d`.
//! - Its temporal `3x1x1` kernel with dilation `d` reads frames `t - d`, `t`
//!   and `t + d`. Viewing the activation as `[T, C*H*W]` rows, the shifted
//!   copies are row slices padded with zero rows; concatenated per row they
//!   are the channels of a `[T, 3C, H, W]` tensor, and the temporal kernel is
//!   a pointwise `conv2d` over it.
//! - Concatenating branch outputs per row concatenates channels.
//! - 2x2 average pooling is a depthwise stride-2 `conv2d`.
//!
//! The frame-similarity and color-histogram branches compare each frame with
//! its 101 neighbors. Those `[T, 101]` bands are small and gathered on the
//! host; their projections run on the backend.

const std = @import("std");
const ops = @import("../ops/ops.zig");
const CT = ops.CT;
const ComputeBackend = ops.ComputeBackend;
const model = @import("../models/transnetv2.zig");

pub const Weights = model.Weights;

/// The host weights as backend tensors, created once per model.
pub const Resident = struct {
    pub const Branch = struct { spatial: CT, spatial_bias: CT, temporal: CT, bias: CT };
    cells: [model.blocks][model.cells_per_block][model.dilations.len]Branch,
    /// Per block: `[C, 1, 2, 2]` quarters and a zero bias, and the `[1, H*W]`
    /// spatial mean.
    pool: [model.blocks]CT,
    pool_bias: [model.blocks]CT,
    mean: [model.blocks]CT,
    projection: CT,
    projection_bias: CT,
    similarity_fc: CT,
    similarity_fc_bias: CT,
    histogram_fc: CT,
    histogram_fc_bias: CT,
    fc1: CT,
    fc1_bias: CT,
    classifier: CT,
    classifier_bias: CT,
    /// Tensors made so far, for unwinding a partial upload.
    made: std.ArrayList(CT) = .empty,

    pub fn init(cb: *const ComputeBackend, allocator: std.mem.Allocator, weights: *const Weights) !Resident {
        var self: Resident = undefined;
        self.made = .empty;
        errdefer self.deinit(cb, allocator);
        var uploader = Uploader{ .cb = cb, .allocator = allocator, .made = &self.made };
        for (0..model.blocks) |block| {
            const filters = model.blockFilters(block);
            for (0..model.cells_per_block) |cell| {
                const in_channels = model.cellInputChannels(block, cell);
                for (weights.cells[block][cell].branches, 0..) |weights_branch, b| {
                    self.cells[block][cell][b] = .{
                        .spatial = try uploader.tensor(weights_branch.spatial, &.{ @intCast(2 * filters), @intCast(in_channels), 3, 3 }),
                        .spatial_bias = try uploader.filled(2 * filters, 0),
                        .temporal = try uploader.tensor(weights_branch.temporal, &.{ @intCast(filters), @intCast(6 * filters), 1, 1 }),
                        .bias = try uploader.tensor(weights_branch.bias, &.{@intCast(filters)}),
                    };
                }
            }
            const channels = model.blockChannels(block);
            const quarters = try allocator.alloc(f32, channels * 4);
            defer allocator.free(quarters);
            @memset(quarters, 0.25);
            self.pool[block] = try uploader.tensor(quarters, &.{ @intCast(channels), 1, 2, 2 });
            self.pool_bias[block] = try uploader.filled(channels, 0);
            const size = model.spatialAfter(block + 1);
            const area = size[0] * size[1];
            const means = try allocator.alloc(f32, area);
            defer allocator.free(means);
            @memset(means, 1.0 / @as(f32, @floatFromInt(area)));
            self.mean[block] = try uploader.tensor(means, &.{ 1, @intCast(area) });
        }
        const features = model.featureChannels();
        self.projection = try uploader.tensor(weights.projection, &.{ model.similarity_dim, @intCast(features) });
        self.projection_bias = try uploader.tensor(weights.projection_bias, &.{model.similarity_dim});
        self.similarity_fc = try uploader.tensor(weights.similarity_fc, &.{ model.branch_dim, model.lookup_window });
        self.similarity_fc_bias = try uploader.tensor(weights.similarity_fc_bias, &.{model.branch_dim});
        self.histogram_fc = try uploader.tensor(weights.histogram_fc, &.{ model.branch_dim, model.lookup_window });
        self.histogram_fc_bias = try uploader.tensor(weights.histogram_fc_bias, &.{model.branch_dim});
        self.fc1 = try uploader.tensor(weights.fc1, &.{ model.hidden_dim, @intCast(model.denseInput()) });
        self.fc1_bias = try uploader.tensor(weights.fc1_bias, &.{model.hidden_dim});
        self.classifier = try uploader.tensor(weights.classifier, &.{ 2, model.hidden_dim });
        self.classifier_bias = try uploader.tensor(weights.classifier_bias, &.{2});
        return self;
    }

    pub fn deinit(self: *Resident, cb: *const ComputeBackend, allocator: std.mem.Allocator) void {
        for (self.made.items) |tensor| cb.free(tensor);
        self.made.deinit(allocator);
        self.made = .empty;
    }
};

const Uploader = struct {
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    made: *std.ArrayList(CT),

    fn tensor(self: *Uploader, data: []const f32, shape: []const i32) !CT {
        try self.made.ensureUnusedCapacity(self.allocator, 1);
        const host = try self.cb.fromFloat32Shape(data, shape);
        // Accelerators keep one resident copy for every request.
        const resident = self.cb.ensureDeviceResident(host) catch |err| {
            self.cb.free(host);
            return err;
        };
        if (resident) |device| {
            self.cb.free(host);
            self.made.appendAssumeCapacity(device);
            return device;
        }
        self.made.appendAssumeCapacity(host);
        return host;
    }

    fn filled(self: *Uploader, len: usize, value: f32) !CT {
        const data = try self.allocator.alloc(f32, len);
        defer self.allocator.free(data);
        @memset(data, value);
        return self.tensor(data, &.{@intCast(len)});
    }
};

/// Per-frame probabilities of one window: `[frames][2]`, column 0 the frame
/// a shot ends on, column 1 a frame inside a transition.
pub const Probabilities = []const [2]f32;

/// Run one window of `frames` RGB 48x27 frames (`frames * frame_bytes`
/// bytes, row-major, interleaved RGB). Returns `[frames][2]` sigmoid
/// probabilities on the host. Caller frees.
pub fn window(cb: *const ComputeBackend, allocator: std.mem.Allocator, weights: *const Resident, pixels: []const u8, frames: usize) ![][2]f32 {
    if (frames == 0 or pixels.len != frames * model.frame_bytes) return error.InvalidInputShape;
    const h0 = model.frame_height;
    const w0 = model.frame_width;

    // `[T, 3, H, W]` in [0, 1].
    const planar = try allocator.alloc(f32, frames * model.frame_bytes);
    defer allocator.free(planar);
    const area0 = h0 * w0;
    for (0..frames) |t| for (0..area0) |p| for (0..3) |c| {
        planar[(t * 3 + c) * area0 + p] = @as(f32, @floatFromInt(pixels[(t * area0 + p) * 3 + c])) / 255.0;
    };
    var x = try cb.fromFloat32Shape(planar, &.{ @intCast(frames), 3, @intCast(h0), @intCast(w0) });
    // Freed at exit, whichever block output it then holds.
    defer cb.free(x);

    var means: [model.blocks]CT = undefined;
    var means_made: usize = 0;
    defer for (means[0..means_made]) |tensor| cb.free(tensor);
    var h = h0;
    var w = w0;
    var channels: usize = 3;
    for (0..model.blocks) |block| {
        const pooled = try stackedBlock(cb, allocator, weights, block, x, frames, channels, h, w);
        cb.free(x);
        x = pooled;
        channels = model.blockChannels(block);
        h /= 2;
        w /= 2;
        means[block] = try spatialMean(cb, allocator, weights.mean[block], x, frames, channels, h * w);
        means_made += 1;
    }

    // Frame similarity over the concatenated block means.
    const features = model.featureChannels();
    const joined_01 = try cb.concat(means[0], means[1], frames, model.blockChannels(0), model.blockChannels(1));
    defer cb.free(joined_01);
    const joined = try cb.concat(joined_01, means[2], frames, model.blockChannels(0) + model.blockChannels(1), model.blockChannels(2));
    defer cb.free(joined);
    const projected = try cb.linear(joined, weights.projection, weights.projection_bias, frames, features, model.similarity_dim);
    defer cb.free(projected);
    const projected_host = try cb.toFloat32(projected, allocator);
    defer allocator.free(projected_host);
    l2NormalizeRows(projected_host, model.similarity_dim);
    const similarity = try branch(cb, allocator, projected_host, model.similarity_dim, frames, weights.similarity_fc, weights.similarity_fc_bias);
    defer cb.free(similarity);

    // Color histograms of the raw frames.
    const histograms = try colorHistograms(allocator, pixels, frames);
    defer allocator.free(histograms);
    const histogram = try branch(cb, allocator, histograms, histogram_bins, frames, weights.histogram_fc, weights.histogram_fc_bias);
    defer cb.free(histogram);

    // `[histogram, similarity, flattened last block]` -> fc1 -> classifiers.
    const heads = try cb.concat(histogram, similarity, frames, model.branch_dim, model.branch_dim);
    defer cb.free(heads);
    const spatial = model.spatialFeatures();
    const dense_input = try cb.concat(heads, x, frames, 2 * model.branch_dim, spatial);
    defer cb.free(dense_input);
    const hidden_linear = try cb.linear(dense_input, weights.fc1, weights.fc1_bias, frames, model.denseInput(), model.hidden_dim);
    defer cb.free(hidden_linear);
    const hidden = try cb.relu(hidden_linear);
    defer cb.free(hidden);
    const logits = try cb.linear(hidden, weights.classifier, weights.classifier_bias, frames, model.hidden_dim, 2);
    defer cb.free(logits);
    const probabilities = try cb.sigmoid(logits);
    defer cb.free(probabilities);
    const host = try cb.toFloat32(probabilities, allocator);
    defer allocator.free(host);
    if (host.len != frames * 2) return error.UnexpectedOutputShape;
    const out = try allocator.alloc([2]f32, frames);
    for (out, 0..) |*row, t| row.* = .{ host[2 * t], host[2 * t + 1] };
    return out;
}

/// Two dilated cells, a residual over the first, ReLU, then 2x2 pooling.
fn stackedBlock(cb: *const ComputeBackend, allocator: std.mem.Allocator, weights: *const Resident, block: usize, input: CT, frames: usize, in_channels: usize, h: usize, w: usize) !CT {
    const channels = model.blockChannels(block);
    const first = try dilatedCell(cb, allocator, &weights.cells[block][0], input, frames, in_channels, model.blockFilters(block), h, w);
    defer cb.free(first);
    const first_relu = try cb.relu(first);
    defer cb.free(first_relu);
    const second = try dilatedCell(cb, allocator, &weights.cells[block][1], first_relu, frames, channels, model.blockFilters(block), h, w);
    defer cb.free(second);
    const activated = try cb.relu(second);
    defer cb.free(activated);
    const summed = try cb.add(activated, first_relu);
    defer cb.free(summed);
    return cb.conv2d(summed, weights.pool[block], weights.pool_bias[block], frames, channels, channels, h, w, 2, 2, 2, 2, 0, 0, channels);
}

/// Four (2+1)-D branches with temporal dilations 1, 2, 4 and 8, batch norm
/// folded, concatenated over channels: `[T, 4F, H, W]`.
fn dilatedCell(cb: *const ComputeBackend, allocator: std.mem.Allocator, cell: *const [model.dilations.len]Resident.Branch, input: CT, frames: usize, in_channels: usize, filters: usize, h: usize, w: usize) !CT {
    const area = h * w;
    var joined: ?CT = null;
    errdefer if (joined) |tensor| cb.free(tensor);
    for (model.dilations, cell, 0..) |dilation, weights, b| {
        const mid = 2 * filters;
        const spatial = try cb.conv2d(input, weights.spatial, weights.spatial_bias, frames, in_channels, mid, h, w, 3, 3, 1, 1, 1, 1, 1);
        defer cb.free(spatial);
        const stacked = try temporalTaps(cb, allocator, spatial, frames, mid * area, dilation);
        defer cb.free(stacked);
        const branch_out = try cb.conv2d(stacked, weights.temporal, weights.bias, frames, 3 * mid, filters, h, w, 1, 1, 1, 1, 0, 0, 1);
        if (joined) |previous| {
            defer cb.free(branch_out);
            const next = try cb.concat(previous, branch_out, frames, b * filters * area, filters * area);
            cb.free(previous);
            joined = next;
        } else joined = branch_out;
    }
    return joined.?;
}

/// Rows `[x[t - d], x[t], x[t + d]]` of `[T, cols]` rows, zero outside.
fn temporalTaps(cb: *const ComputeBackend, allocator: std.mem.Allocator, input: CT, frames: usize, cols: usize, dilation: usize) !CT {
    const before = try shiftedRows(cb, allocator, input, frames, cols, dilation, .later);
    defer cb.free(before);
    const after = try shiftedRows(cb, allocator, input, frames, cols, dilation, .earlier);
    defer cb.free(after);
    const head = try cb.concat(before, input, frames, cols, cols);
    defer cb.free(head);
    return cb.concat(head, after, frames, 2 * cols, cols);
}

const Shift = enum {
    /// Row `t` holds input row `t - d`.
    later,
    /// Row `t` holds input row `t + d`.
    earlier,
};

fn shiftedRows(cb: *const ComputeBackend, allocator: std.mem.Allocator, input: CT, frames: usize, cols: usize, dilation: usize, shift: Shift) !CT {
    const pad = @min(dilation, frames);
    const zeros = try zeroRows(cb, allocator, pad, cols);
    if (pad == frames) return zeros;
    defer cb.free(zeros);
    const kept = frames - pad;
    const body = try cb.sliceRows2D(allocator, input, if (shift == .later) 0 else pad, kept, cols);
    defer cb.free(body);
    return switch (shift) {
        .later => cb.concatRows2D(allocator, zeros, body, pad, kept, cols),
        .earlier => cb.concatRows2D(allocator, body, zeros, kept, pad, cols),
    };
}

fn zeroRows(cb: *const ComputeBackend, allocator: std.mem.Allocator, rows: usize, cols: usize) !CT {
    if (try cb.zeroTensor(rows, cols)) |tensor| return tensor;
    const data = try allocator.alloc(f32, rows * cols);
    defer allocator.free(data);
    @memset(data, 0);
    return cb.fromFloat32Shape(data, &.{ @intCast(rows), @intCast(cols) });
}

/// `[T, C, H*W]` -> `[T, C]` mean over each channel plane.
fn spatialMean(cb: *const ComputeBackend, allocator: std.mem.Allocator, mean: CT, input: CT, frames: usize, channels: usize, area: usize) !CT {
    const planes = try cb.reshape2D(allocator, input, frames, channels * area, frames * channels, area);
    defer cb.free(planes);
    return cb.linearNoBias(planes, mean, frames * channels, area, 1);
}

/// The `lookup_window` band of cosine similarities of each frame with its
/// neighbors (rows already unit length), projected and rectified.
fn branch(cb: *const ComputeBackend, allocator: std.mem.Allocator, rows: []const f32, dim: usize, frames: usize, fc: CT, fc_bias: CT) !CT {
    const band = try similarityBand(allocator, rows, dim, frames);
    defer allocator.free(band);
    const input = try cb.fromFloat32Shape(band, &.{ @intCast(frames), model.lookup_window });
    defer cb.free(input);
    const projected = try cb.linear(input, fc, fc_bias, frames, model.lookup_window, model.branch_dim);
    defer cb.free(projected);
    return cb.relu(projected);
}

/// `band[t][j] = rows[t] . rows[t + j - 50]`, zero past either end.
pub fn similarityBand(allocator: std.mem.Allocator, rows: []const f32, dim: usize, frames: usize) ![]f32 {
    if (rows.len != frames * dim) return error.InvalidInputShape;
    const half = (model.lookup_window - 1) / 2;
    const band = try allocator.alloc(f32, frames * model.lookup_window);
    @memset(band, 0);
    for (0..frames) |t| for (0..model.lookup_window) |j| {
        const other = @as(isize, @intCast(t + j)) - @as(isize, @intCast(half));
        if (other < 0 or other >= frames) continue;
        const a = rows[t * dim ..][0..dim];
        const b = rows[@as(usize, @intCast(other)) * dim ..][0..dim];
        var dot: f32 = 0;
        for (a, b) |p, q| dot += p * q;
        band[t * model.lookup_window + j] = dot;
    };
    return band;
}

/// Rows divided by their L2 norm, clamped below at 1e-12 (`F.normalize`).
pub fn l2NormalizeRows(rows: []f32, dim: usize) void {
    var t: usize = 0;
    while (t * dim < rows.len) : (t += 1) {
        const row = rows[t * dim ..][0..dim];
        var sum: f32 = 0;
        for (row) |value| sum += value * value;
        const norm = @max(@sqrt(sum), 1e-12);
        for (row) |*value| value.* /= norm;
    }
}

pub const histogram_bins: usize = 512;

/// Per frame, the L2-normalized 512-bin histogram of `(r >> 5, g >> 5, b >> 5)`.
pub fn colorHistograms(allocator: std.mem.Allocator, pixels: []const u8, frames: usize) ![]f32 {
    if (pixels.len != frames * model.frame_bytes) return error.InvalidInputShape;
    const out = try allocator.alloc(f32, frames * histogram_bins);
    @memset(out, 0);
    const area = model.frame_width * model.frame_height;
    for (0..frames) |t| {
        const histogram = out[t * histogram_bins ..][0..histogram_bins];
        for (0..area) |p| {
            const rgb = pixels[(t * area + p) * 3 ..][0..3];
            const bin = (@as(usize, rgb[0] >> 5) << 6) | (@as(usize, rgb[1] >> 5) << 3) | (rgb[2] >> 5);
            histogram[bin] += 1;
        }
    }
    l2NormalizeRows(out, histogram_bins);
    return out;
}

test "transnetv2 similarity band zeroes neighbors past either end" {
    const a = std.testing.allocator;
    // Three unit rows: e0, e1, e0.
    const rows = [_]f32{ 1, 0, 0, 1, 1, 0 };
    const band = try similarityBand(a, &rows, 2, 3);
    defer a.free(band);
    const half = (model.lookup_window - 1) / 2;
    // Frame 0 against itself, frame 1 and frame 2.
    try std.testing.expectEqual(@as(f32, 1), band[half]);
    try std.testing.expectEqual(@as(f32, 0), band[half + 1]);
    try std.testing.expectEqual(@as(f32, 1), band[half + 2]);
    // Nothing before frame 0.
    try std.testing.expectEqual(@as(f32, 0), band[half - 1]);
    // Frame 2 against frame 0.
    try std.testing.expectEqual(@as(f32, 1), band[2 * model.lookup_window + half - 2]);
}

test "transnetv2 color histogram bins quantize each channel to three bits" {
    const a = std.testing.allocator;
    const pixels = try a.alloc(u8, model.frame_bytes);
    defer a.free(pixels);
    for (0..pixels.len / 3) |p| @memcpy(pixels[p * 3 ..][0..3], &[_]u8{ 255, 32, 31 });
    const histograms = try colorHistograms(a, pixels, 1);
    defer a.free(histograms);
    // r 7, g 1, b 0: one occupied bin, unit length.
    try std.testing.expectApproxEqAbs(@as(f32, 1), histograms[(7 << 6) | (1 << 3)], 1e-6);
}
