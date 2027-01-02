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

//! The shared conformer encoder on `ComputeBackend` ops: a convolutional
//! subsampling stack over log-mel features, then macaron conformer blocks
//! (half-step feed-forward, relative-position self-attention, a convolution
//! module, a second half-step feed-forward, a closing norm). A model supplies
//! its geometry as `Config` and its checkpoint's tensor names as `Names`;
//! nothing here is named after a model.
//!
//! - Subsampling: one dense conv2d over the `[frames, mels]` image, then
//!   depthwise-separable conv2d stages (depthwise, pointwise, ReLU), each
//!   with stride `stride`; the channels-by-bins rows are projected to the
//!   encoder width and optionally scaled by `sqrt(width)`.
//! - Attention: Transformer-XL relative positions. `q + u` scores the
//!   content, `q + v` the projected sinusoidal positions `[2T-1, width]`,
//!   shifted so key `j` of query `i` reads distance `i - j`. The backend
//!   runs it fused (`relativeShiftAttention`), as bounded score tiles with an
//!   online softmax (`relativeScoreSoftmax`, `mergeRelativeAttention`), or
//!   as dense attention with an additive position bias.
//! - Convolution module: pointwise conv to twice the width, GLU, a centered
//!   depthwise conv over time with its batch norm folded into the taps,
//!   SiLU, pointwise conv.
//! - Norms are LayerNorms with `layer_norm_eps`; every residual add and the
//!   following norm go through `addLayerNormSum` where the backend fuses it.
//!
//! Several sequences of different lengths run as stacked rows: projections,
//! norms and feed-forward networks take every row at once, attention and the
//! depthwise conv run per sequence, so nothing is padded or masked. The
//! projected positions and the folded convolutions depend only on the
//! checkpoint and live in `PositionCache` and `ConvolutionCache` between
//! forwards.

const std = @import("std");
const ops = @import("../ops/ops.zig");
pub const ExecutionControl = @import("../execution_control.zig").InferenceExecutionControl;

const CT = ops.CT;
const ComputeBackend = ops.ComputeBackend;

pub const layer_norm_eps: f32 = 1e-5;
pub const batch_norm_eps: f32 = 1e-5;

/// A conformer block tensor, by its role. `Names.layer` gives its prefix:
/// the block appends `.weight`, `.bias`, `.running_mean` or `.running_var`,
/// except for the attention biases `u` and `v`, whose name is the prefix.
pub const Role = enum {
    feed_forward1_norm,
    feed_forward1_up,
    feed_forward1_down,
    attention_norm,
    query,
    key,
    value,
    attention_out,
    /// The projection of the sinusoidal positions, without bias.
    position,
    position_bias_u,
    position_bias_v,
    convolution_norm,
    convolution_up,
    depthwise,
    /// The depthwise conv's batch norm.
    depthwise_norm,
    convolution_down,
    feed_forward2_norm,
    feed_forward2_up,
    feed_forward2_down,
    out_norm,
};

/// A subsampling tensor: the first, dense conv; stage `stage`'s depthwise
/// and pointwise convs (stages from 1); the closing projection.
pub const SubsamplingPart = enum { dense, depthwise, pointwise, projection };

pub const NameError = error{NameTooLong};

/// Where a checkpoint keeps each tensor. Both functions write into `buf`.
pub const Names = struct {
    layer: *const fn (buf: []u8, layer: usize, role: Role) NameError![]const u8,
    subsampling: *const fn (buf: []u8, stage: usize, part: SubsamplingPart) NameError![]const u8,
};

pub const Subsampling = struct {
    mel_bins: usize,
    channels: usize,
    kernel: usize,
    stride: usize,
    /// Strided stages: the dense conv and `stages - 1` depthwise-separable
    /// ones.
    stages: usize,
    /// Bins left after every stage; the projection reads `channels * bins`.
    out_bins: usize,
    /// Multiply the projected rows by `sqrt(width)`.
    scale_input: bool = false,
};

pub const Config = struct {
    width: usize,
    heads: usize,
    /// Feed-forward width.
    inner: usize,
    layers: usize,
    /// Whether the feed-forward and attention projections carry biases.
    projection_bias: bool = true,
    /// Whether the convolution module's convs carry biases.
    convolution_bias: bool = true,
    conv_kernel: usize,
    subsampling: Subsampling,
    names: Names,

    pub fn headDim(self: Config) usize {
        return self.width / self.heads;
    }

    /// Verify the checkpoint holds every tensor the encoder reads.
    pub fn validateWeights(self: Config, context: anytype, comptime contains: fn (@TypeOf(context), []const u8) bool) !void {
        const Context = @TypeOf(context);
        const Check = struct {
            fn one(ctx: Context, name: []const u8) !void {
                if (!contains(ctx, name)) return error.MissingWeight;
            }

            fn pair(ctx: Context, prefix: []const u8, bias: bool) !void {
                var buf: [256]u8 = undefined;
                try one(ctx, std.fmt.bufPrint(&buf, "{s}.weight", .{prefix}) catch return error.NameTooLong);
                if (bias) try one(ctx, std.fmt.bufPrint(&buf, "{s}.bias", .{prefix}) catch return error.NameTooLong);
            }
        };
        var buf: [256]u8 = undefined;
        try Check.pair(context, try self.names.subsampling(&buf, 0, .dense), true);
        for (1..self.subsampling.stages) |stage| {
            try Check.pair(context, try self.names.subsampling(&buf, stage, .depthwise), true);
            try Check.pair(context, try self.names.subsampling(&buf, stage, .pointwise), true);
        }
        try Check.pair(context, try self.names.subsampling(&buf, 0, .projection), true);
        for (0..self.layers) |layer| {
            for ([_]Role{ .feed_forward1_norm, .attention_norm, .convolution_norm, .feed_forward2_norm, .out_norm, .depthwise_norm }) |role| {
                try Check.pair(context, try self.names.layer(&buf, layer, role), true);
            }
            for ([_]Role{ .feed_forward1_up, .feed_forward1_down, .feed_forward2_up, .feed_forward2_down, .query, .key, .value, .attention_out }) |role| {
                try Check.pair(context, try self.names.layer(&buf, layer, role), self.projection_bias);
            }
            for ([_]Role{ .convolution_up, .depthwise, .convolution_down }) |role| {
                try Check.pair(context, try self.names.layer(&buf, layer, role), self.convolution_bias);
            }
            try Check.pair(context, try self.names.layer(&buf, layer, .position), false);
            try Check.one(context, try self.names.layer(&buf, layer, .position_bias_u));
            try Check.one(context, try self.names.layer(&buf, layer, .position_bias_v));
            var full: [256]u8 = undefined;
            const norm = try self.names.layer(&buf, layer, .depthwise_norm);
            for ([_][]const u8{ "running_mean", "running_var" }) |suffix| {
                try Check.one(context, std.fmt.bufPrint(&full, "{s}.{s}", .{ norm, suffix }) catch return error.NameTooLong);
            }
        }
    }
};

// ---------------------------------------------------------------------------
// Small helpers

/// The resident tensor to go on with in place of `input`, or null to keep
/// `input`. Through `residentInput` the backend answers a tensor either way,
/// which a plan records without ending its segment: a forward recorded for a
/// new length otherwise stops at each of these calls.
pub fn residentHandle(cb: *const ComputeBackend, input: CT) !?CT {
    return cb.residentInput(input);
}

/// `residentHandle` for a tensor this call owns, like
/// `ensureDeviceResidentOwned`.
pub fn residentOwned(cb: *const ComputeBackend, tensor: CT) !CT {
    const resident = residentHandle(cb, tensor) catch |err| {
        cb.free(tensor);
        return err;
    };
    if (resident) |value| {
        cb.free(tensor);
        return value;
    }
    return tensor;
}

pub fn shapeI32(dims: anytype) [dims.len]i32 {
    var out: [dims.len]i32 = undefined;
    inline for (dims, 0..) |d, i| out[i] = @intCast(d);
    return out;
}

pub fn shapeI64(dims: anytype) [dims.len]i64 {
    var out: [dims.len]i64 = undefined;
    inline for (dims, 0..) |d, i| out[i] = @intCast(d);
    return out;
}

pub fn scale(cb: *const ComputeBackend, input: CT, factor: f32, count: usize) !CT {
    if (try cb.multiplyScalar(input, factor)) |scaled| return scaled;
    const shape = [_]i64{@intCast(count)};
    const one = [_]f32{factor};
    const scalar = try cb.fromFloat32Shape(&one, &.{1});
    defer cb.free(scalar);
    const broadcast = try cb.primBroadcastInDim(scalar, &shape, &.{0}, &.{1});
    defer cb.free(broadcast);
    return cb.multiply(input, broadcast);
}

/// `input [rows, dim] + vector [dim]` broadcast over rows.
fn addRowVector(cb: *const ComputeBackend, input: CT, vector: CT, rows: usize, dim: usize) !CT {
    const broadcast = try cb.primBroadcastInDim(vector, &shapeI64(.{ rows, dim }), &.{1}, &shapeI64(.{dim}));
    defer cb.free(broadcast);
    return cb.add(input, broadcast);
}

const AddNorm = struct { sum: CT, normed: CT };

/// The block's weights by role, fetched as each call needs them.
const Weights = struct {
    cb: *const ComputeBackend,
    names: Names,
    /// When set, time spent in `linear` is also charged to `linear_ns`.
    clock: ?*Clock = null,
    buf: [256]u8 = undefined,
    full: [256]u8 = undefined,

    fn named(self: *Weights, prefix: []const u8, suffix: []const u8) !CT {
        const name = std.fmt.bufPrint(&self.full, "{s}{s}", .{ prefix, suffix }) catch return error.NameTooLong;
        return self.cb.getWeight(name);
    }

    fn get(self: *Weights, layer: usize, role: Role, suffix: []const u8) !CT {
        return self.named(try self.names.layer(&self.buf, layer, role), suffix);
    }

    fn subsampling(self: *Weights, stage: usize, part: SubsamplingPart, suffix: []const u8) !CT {
        return self.named(try self.names.subsampling(&self.buf, stage, part), suffix);
    }

    fn host(self: *Weights, allocator: std.mem.Allocator, layer: usize, role: Role, suffix: []const u8) ![]f32 {
        const tensor = try self.get(layer, role, suffix);
        defer self.cb.free(tensor);
        return self.cb.toFloat32(tensor, allocator);
    }

    /// The role's `.weight` (+ `.bias` when `bias`) applied to `rows`.
    fn linear(self: *Weights, input: CT, rows: usize, in_dim: usize, out_dim: usize, bias: bool, layer: usize, role: Role) !CT {
        const prefix = try self.names.layer(&self.buf, layer, role);
        return self.linearNamed(input, rows, in_dim, out_dim, bias, prefix);
    }

    /// `prefix` must not live in `full`.
    fn linearNamed(self: *Weights, input: CT, rows: usize, in_dim: usize, out_dim: usize, bias: bool, prefix: []const u8) !CT {
        var span = if (self.clock) |clock| try clock.start() else null;
        const out = try self.linearUntimed(input, rows, in_dim, out_dim, bias, prefix);
        errdefer self.cb.free(out);
        if (span) |*value| try value.charge("linear_ns");
        return out;
    }

    fn linearUntimed(self: *Weights, input: CT, rows: usize, in_dim: usize, out_dim: usize, bias: bool, prefix: []const u8) !CT {
        const cb = self.cb;
        const w = try self.named(prefix, ".weight");
        defer cb.free(w);
        const uploaded = if (cb.traits().prefers_resident_inputs) try residentHandle(cb, input) else null;
        defer if (uploaded) |value| cb.free(value);
        const activation = uploaded orelse input;
        if (!bias) return cb.linearNoBias(activation, w, rows, in_dim, out_dim);
        const b = try self.named(prefix, ".bias");
        defer cb.free(b);
        return cb.linear(activation, w, b, rows, in_dim, out_dim);
    }

    const Fused = enum { silu, scale };

    /// The role's weight and bias with an activation or scale in one backend
    /// operation, or null when the backend has none.
    fn linearFused(self: *Weights, input: CT, rows: usize, in_dim: usize, out_dim: usize, layer: usize, role: Role, fused: Fused, scale_value: f32) !?CT {
        const slot = switch (fused) {
            .silu => self.cb.vtable.linearSilu != null,
            .scale => self.cb.vtable.linearScaled != null,
        };
        if (!slot) return null;
        var span = if (self.clock) |clock| try clock.start() else null;
        const w = try self.get(layer, role, ".weight");
        defer self.cb.free(w);
        const b = try self.get(layer, role, ".bias");
        defer self.cb.free(b);
        const out = switch (fused) {
            .silu => try self.cb.linearSilu(input, w, b, rows, in_dim, out_dim),
            .scale => try self.cb.linearScaled(input, w, b, rows, in_dim, out_dim, scale_value),
        };
        if (out != null) if (span) |*value| try value.charge("linear_ns");
        return out;
    }

    fn layerNorm(self: *Weights, input: CT, dim: usize, layer: usize, role: Role) !CT {
        const g = try self.get(layer, role, ".weight");
        defer self.cb.free(g);
        const b = try self.get(layer, role, ".bias");
        defer self.cb.free(b);
        return self.normalize(input, g, b, dim);
    }

    /// Residual `a + b` and its layer norm, fused when the backend can.
    fn addLayerNorm(self: *Weights, a: CT, b: CT, dim: usize, layer: usize, role: Role) !AddNorm {
        const g = try self.get(layer, role, ".weight");
        defer self.cb.free(g);
        const beta = try self.get(layer, role, ".bias");
        defer self.cb.free(beta);
        if (try self.cb.addLayerNormSum(a, b, g, beta, dim, layer_norm_eps)) |fused| return .{ .sum = fused.sum, .normed = fused.normed };
        const sum = try self.cb.add(a, b);
        errdefer self.cb.free(sum);
        return .{ .sum = sum, .normed = try self.normalize(sum, g, beta, dim) };
    }

    fn normalize(self: *Weights, input: CT, gamma: CT, beta: CT, dim: usize) !CT {
        const uploaded = if (self.cb.traits().prefers_resident_inputs) try residentHandle(self.cb, input) else null;
        defer if (uploaded) |value| self.cb.free(value);
        return self.cb.layerNorm(uploaded orelse input, gamma, beta, dim, layer_norm_eps);
    }
};

// ---------------------------------------------------------------------------
// Profiling

/// Encoder time by section, measured on the submitting thread after a
/// backend synchronize, so it includes queued device work.
pub const Sections = struct {
    subsampling_ns: u64 = 0,
    feed_forward_ns: u64 = 0,
    attention_ns: u64 = 0,
    convolution_ns: u64 = 0,
    /// Parts of the sections above: every encoder linear, the relative
    /// position scores, the attention core, and the depthwise conv with its
    /// activation.
    linear_ns: u64 = 0,
    position_bias_ns: u64 = 0,
    attention_core_ns: u64 = 0,
    depthwise_ns: u64 = 0,

    pub fn add(self: *Sections, other: Sections) void {
        inline for (@typeInfo(Sections).@"struct".field_names) |name| @field(self, name) += @field(other, name);
    }
};

pub const Clock = struct {
    cb: *const ComputeBackend,
    sections: ?*Sections,
    last: u64,

    pub fn init(cb: *const ComputeBackend, sections: ?*Sections) Clock {
        return .{ .cb = cb, .sections = sections, .last = if (sections != null) now() else 0 };
    }

    fn now() u64 {
        return @import("antfly_platform").time.monotonicNs();
    }

    /// Charge the time since the previous lap to `field`.
    pub fn lap(self: *Clock, comptime field: []const u8) !void {
        const sections = self.sections orelse return;
        try self.cb.synchronize();
        const t = now();
        @field(sections, field) += t -| self.last;
        self.last = t;
    }

    /// A span inside the current lap, charged separately; null when timing
    /// is off.
    pub fn start(self: *Clock) !?Span {
        const sections = self.sections orelse return null;
        try self.cb.synchronize();
        return .{ .cb = self.cb, .sections = sections, .begin = now() };
    }

    pub const Span = struct {
        cb: *const ComputeBackend,
        sections: *Sections,
        begin: u64,

        pub fn charge(self: *Span, comptime field: []const u8) !void {
            try self.cb.synchronize();
            const t = now();
            @field(self.sections, field) += t -| self.begin;
            self.begin = t;
        }
    };
};

// ---------------------------------------------------------------------------
// Subsampling

/// The subsampled, projected (and, with `scale_input`, scaled) input of the
/// conformer blocks, `[frames, width]` resident on the backend.
pub const Subsampled = struct { hidden: CT, frames: usize };

/// Log-mel features on the host or on the backend, time-major
/// `[frames, mel_bins]`.
pub const FeatureSource = union(enum) { host: []const f32, tensor: CT };

fn convOut(length: usize, kernel: usize, stride: usize, padding: usize) usize {
    if (length + 2 * padding < kernel) return 0;
    return (length + 2 * padding - kernel) / stride + 1;
}

/// The convolutional subsampling of `features` as a one-channel
/// `[frames, mel_bins]` image. A tensor source stays the caller's.
pub fn subsample(cb: *const ComputeBackend, config: Config, features: FeatureSource, frames: usize, clock: *Clock) !Subsampled {
    const s = config.subsampling;
    const mels = s.mel_bins;
    if (frames == 0) return error.InvalidInputShape;
    switch (features) {
        .host => |data| if (data.len != frames * mels) return error.InvalidInputShape,
        .tensor => {},
    }
    const d = config.width;
    var w = Weights{ .cb = cb, .names = config.names, .clock = clock };

    const channels = s.channels;
    const kernel = s.kernel;
    const stride = s.stride;
    const padding = (kernel - 1) / 2;
    var height = frames;
    var width = mels;
    const x = subsample: {
        // The dense stage, its ReLU and the first depthwise stage in one
        // backend operation when it has one (the dense planes are the
        // subsampling's largest tensor); `fused` holds that depthwise output.
        var fused: ?CT = null;
        var hidden = blk: {
            const image = switch (features) {
                .host => |data| try cb.fromFloat32Shape(data, &shapeI32(.{ 1, 1, frames, mels })),
                .tensor => |rows| try cb.primReshape(rows, &shapeI64(.{ 1, 1, frames, mels })),
            };
            defer cb.free(image);
            const cw = try w.subsampling(0, .dense, ".weight");
            defer cb.free(cw);
            const cbias = try w.subsampling(0, .dense, ".bias");
            defer cb.free(cbias);
            if (s.stages > 1) {
                const dw_w = try w.subsampling(1, .depthwise, ".weight");
                defer cb.free(dw_w);
                const dw_b = try w.subsampling(1, .depthwise, ".bias");
                defer cb.free(dw_b);
                if (try cb.convReluDepthwise2d(image, cw, cbias, dw_w, dw_b, channels, height, width, kernel, stride, padding)) |value| {
                    fused = value;
                    // Both stages' output sizes.
                    for (0..2) |_| {
                        height = convOut(height, kernel, stride, padding);
                        width = convOut(width, kernel, stride, padding);
                    }
                    break :blk null;
                }
            }
            const conv = try cb.conv2d(image, cw, cbias, 1, 1, channels, height, width, kernel, kernel, stride, stride, padding, padding, 1);
            defer cb.free(conv);
            height = convOut(height, kernel, stride, padding);
            width = convOut(width, kernel, stride, padding);
            break :blk try reluImage(cb, conv, channels, height, width);
        };
        defer if (hidden) |value| cb.free(value);
        errdefer if (fused) |value| cb.free(value);
        for (1..s.stages) |stage| {
            const from_fused = fused != null;
            const depthwise = if (fused) |value| taken: {
                fused = null;
                break :taken value;
            } else direct: {
                const dw_w = try w.subsampling(stage, .depthwise, ".weight");
                defer cb.free(dw_w);
                const dw_b = try w.subsampling(stage, .depthwise, ".bias");
                defer cb.free(dw_b);
                break :direct try cb.conv2d(hidden.?, dw_w, dw_b, 1, channels, channels, height, width, kernel, kernel, stride, stride, padding, padding, channels);
            };
            defer cb.free(depthwise);
            if (!from_fused) {
                height = convOut(height, kernel, stride, padding);
                width = convOut(width, kernel, stride, padding);
            }
            const pw_w = try w.subsampling(stage, .pointwise, ".weight");
            defer cb.free(pw_w);
            const pw_b = try w.subsampling(stage, .pointwise, ".bias");
            defer cb.free(pw_b);
            const next = if (cb.traits().pointwise_conv_as_linear)
                try pointwiseRelu(cb, depthwise, pw_w, pw_b, channels, height, width)
            else direct: {
                const pointwise = try cb.conv2d(depthwise, pw_w, pw_b, 1, channels, channels, height, width, 1, 1, 1, 1, 0, 0, 1);
                defer cb.free(pointwise);
                break :direct try reluImage(cb, pointwise, channels, height, width);
            };
            if (hidden) |value| cb.free(value);
            hidden = next;
        }
        const t = height;
        if (t == 0) return error.AudioTooShort;
        if (width != s.out_bins) return error.InvalidInputShape;
        // [1, C, T, F] -> [T, C * F]
        const time_major = try cb.primTranspose(hidden.?, &.{ 0, 2, 1, 3 }, &shapeI64(.{ 1, channels, t, width }));
        defer cb.free(time_major);
        const rows = try cb.primReshape(time_major, &shapeI64(.{ t, channels * width }));
        defer cb.free(rows);
        const projected = try w.linearNamed(rows, t, channels * width, d, true, try config.names.subsampling(&w.buf, 0, .projection));
        if (!s.scale_input) break :subsample projected;
        defer cb.free(projected);
        break :subsample try scale(cb, projected, @sqrt(@as(f32, @floatFromInt(d))), t * d);
    };
    errdefer cb.free(x);
    try clock.lap("subsampling_ns");
    return .{ .hidden = x, .frames = height };
}

/// ReLU of `[1, channels, height, width]` through a two-dimensional view: a
/// backend whose device activation takes rows would otherwise read the image
/// back and run it on the host.
fn reluImage(cb: *const ComputeBackend, image: CT, channels: usize, height: usize, width: usize) !CT {
    const flat = try cb.primReshape(image, &shapeI64(.{ channels, height * width }));
    defer cb.free(flat);
    const active = try cb.relu(flat);
    defer cb.free(active);
    return cb.primReshape(active, &shapeI64(.{ 1, channels, height, width }));
}

/// A 1x1 convolution and ReLU over `[1, channels, height, width]` as one
/// linear over channel-last rows `[height * width, channels]`: the same
/// products as `conv2d`, summed in the linear's order.
fn pointwiseRelu(cb: *const ComputeBackend, input: CT, weight: CT, bias: CT, channels: usize, height: usize, width: usize) !CT {
    const pixels = height * width;
    const planes = try cb.primReshape(input, &shapeI64(.{ channels, pixels }));
    defer cb.free(planes);
    const rows = try cb.primTranspose(planes, &.{ 1, 0 }, &shapeI64(.{ channels, pixels }));
    defer cb.free(rows);
    // A lazy weight handle cannot be reshaped in place.
    const resident = try residentHandle(cb, weight);
    defer if (resident) |value| cb.free(value);
    const matrix = try cb.primReshape(resident orelse weight, &shapeI64(.{ channels, channels }));
    defer cb.free(matrix);
    const projected = try cb.linear(rows, matrix, bias, pixels, channels, channels);
    defer cb.free(projected);
    const active = try cb.relu(projected);
    defer cb.free(active);
    const back = try cb.primTranspose(active, &.{ 1, 0 }, &shapeI64(.{ pixels, channels }));
    defer cb.free(back);
    return cb.primReshape(back, &shapeI64(.{ 1, channels, height, width }));
}

// ---------------------------------------------------------------------------
// Blocks

/// Sequences one stacked forward takes at most.
pub const max_sequences = 8;

/// The conformer blocks over `input` `[frames, width]` (one sequence), with
/// relative positions over those frames. Takes ownership of `input`.
pub fn encode(cb: *const ComputeBackend, allocator: std.mem.Allocator, config: Config, input: CT, frames: usize, clock: *Clock, unprofiled: bool, position_cache: ?*PositionCache, convolution_cache: ?*ConvolutionCache, control: ?ExecutionControl) !CT {
    return encodeSequences(cb, allocator, config, input, &.{frames}, clock, unprofiled, position_cache, convolution_cache, control);
}

/// The conformer blocks over sequences of `lengths` frames, stacked as
/// `[sum(lengths), width]` rows: the projections, norms and feed-forward
/// networks take every sequence's rows at once (the weights read once for
/// all), the attention core and the depthwise convolution run per sequence
/// over its own rows, so no sequence is padded or masked. Without a
/// `position_cache` (or past its budget) a sequence shorter than the longest
/// projects its own positions. Takes ownership of `input`.
pub fn encodeSequences(cb: *const ComputeBackend, allocator: std.mem.Allocator, config: Config, input: CT, lengths: []const usize, clock: *Clock, unprofiled: bool, position_cache: ?*PositionCache, convolution_cache: ?*ConvolutionCache, control: ?ExecutionControl) !CT {
    const d = config.width;
    var w = Weights{ .cb = cb, .names = config.names, .clock = clock };
    var x = input;
    errdefer cb.free(x);
    var t: usize = 0;
    var rows: usize = 0;
    for (lengths) |length| {
        t = @max(t, length);
        rows += length;
    }

    // Relative positions, shared by every layer, projected per layer unless
    // the cache already holds that layer's projection.
    var cache: ?*PositionCache = position_cache;
    if (cache) |value| if (!try value.reserve(cb, t, config.layers, d)) {
        cache = null;
    };
    errdefer if (cache) |value| value.rollback(cb);
    var positions = Positions{ .cache = cache, .t = t, .dim = d };
    defer positions.deinit(cb);

    // Keep several layers in flight on Metal without retaining the scratch for
    // the full encoder; on WebGPU each frame's end submits its layers. The
    // first run fills the immutable convolution cache outside a frame because
    // folding needs host readback.
    const per_frame = layersPerFrame(rows, config.layers);
    const batch_commands = cb.traits().command_frames and unprofiled and
        if (convolution_cache) |value| value.ready(config.layers) else false;
    if (batch_commands and (cache == null or std.mem.indexOfScalar(?CT, cache.?.layers, null) != null)) {
        try positions.ensureTable(cb, allocator);
    }
    var frame = false;
    positions.command_frame = if (batch_commands) &frame else null;
    errdefer if (frame) cb.decoderRuntimeCancelFrame() catch {};
    for (0..config.layers) |layer| {
        if (control) |active| try active.check();
        if (batch_commands and layer % per_frame == 0) {
            frame = try cb.decoderRuntimeBeginFrame();
            if (frame) try cb.decoderRuntimeSetActiveFrameRegime(.prefill);
        }
        const next = try block(cb, allocator, config, &w, layer, x, &positions, convolution_cache, lengths, rows, clock);
        cb.free(x);
        x = next;
        if (frame and ((layer + 1) % per_frame == 0 or layer + 1 == config.layers)) {
            try cb.decoderRuntimeSubmitAndWaitFrame();
            frame = false;
        }
    }
    if (cache) |value| try value.finish(cb);
    return x;
}

/// Fill the caches a forward over `frames` subsampled frames reads, so the
/// first forward makes the same backend calls as every later one.
pub fn warmCaches(cb: *const ComputeBackend, allocator: std.mem.Allocator, config: Config, frames: usize, position_cache: *PositionCache, convolution_cache: *ConvolutionCache) !void {
    const d = config.width;
    var w = Weights{ .cb = cb, .names = config.names };
    if (frames != 0 and try position_cache.reserve(cb, frames, config.layers, d)) {
        errdefer position_cache.rollback(cb);
        var positions = Positions{ .cache = position_cache, .t = frames, .dim = d };
        defer positions.deinit(cb);
        for (0..config.layers) |layer| {
            if (position_cache.layers[layer] != null) continue;
            const projection = try positions.projectedFor(cb, allocator, &w, layer, frames);
            projection.deinit(cb);
        }
        try position_cache.finish(cb);
    }
    for (0..config.layers) |layer| {
        const folded = try convolution_cache.get(cb, allocator, config, &w, layer);
        if (folded.time_major != null and folded.kernel != 1) _ = try convolution_cache.getPadding(cb, allocator, folded.kernel, d);
    }
}

/// `t` is the rows of every sequence (`lengths`) together.
fn block(cb: *const ComputeBackend, allocator: std.mem.Allocator, config: Config, w: *Weights, layer: usize, input: CT, positions: *Positions, convolution_cache: ?*ConvolutionCache, lengths: []const usize, t: usize, clock: *Clock) !CT {
    const d = config.width;

    const ff1_in = try w.layerNorm(input, d, layer, .feed_forward1_norm);
    defer cb.free(ff1_in);
    const ff1 = try feedForward(cb, config, w, layer, .feed_forward1_up, .feed_forward1_down, ff1_in, t);
    defer cb.free(ff1);
    const x1 = try w.addLayerNorm(input, ff1, d, layer, .attention_norm);
    defer cb.free(x1.sum);
    defer cb.free(x1.normed);
    try clock.lap("feed_forward_ns");

    const attn = try selfAttention(cb, allocator, config, w, layer, x1.normed, positions, lengths, t);
    defer cb.free(attn);
    const x2 = try w.addLayerNorm(x1.sum, attn, d, layer, .convolution_norm);
    defer cb.free(x2.sum);
    defer cb.free(x2.normed);
    try clock.lap("attention_ns");

    const conv = try convolutionModule(cb, allocator, config, w, layer, x2.normed, lengths, t, convolution_cache);
    defer cb.free(conv);
    const x3 = try w.addLayerNorm(x2.sum, conv, d, layer, .feed_forward2_norm);
    defer cb.free(x3.sum);
    defer cb.free(x3.normed);
    try clock.lap("convolution_ns");

    const ff2 = try feedForward(cb, config, w, layer, .feed_forward2_up, .feed_forward2_down, x3.normed, t);
    defer cb.free(ff2);
    const x4 = try w.addLayerNorm(x3.sum, ff2, d, layer, .out_norm);
    cb.free(x4.sum);
    errdefer cb.free(x4.normed);
    try clock.lap("feed_forward_ns");
    return x4.normed;
}

/// Half-step macaron FFN on an already normalized input:
/// `0.5 * W2(silu(W1(x)))`.
fn feedForward(cb: *const ComputeBackend, config: Config, w: *Weights, layer: usize, up_role: Role, down_role: Role, normed: CT, t: usize) !CT {
    const d = config.width;
    const ff = config.inner;
    // Backends with fused epilogues run each projection in one operation.
    if (config.projection_bias) fused: {
        const act = try w.linearFused(normed, t, d, ff, layer, up_role, .silu, 0) orelse break :fused;
        defer cb.free(act);
        if (try w.linearFused(act, t, ff, d, layer, down_role, .scale, 0.5)) |out| return out;
        const down = try w.linear(act, t, ff, d, true, layer, down_role);
        defer cb.free(down);
        return scale(cb, down, 0.5, t * d);
    }
    const up = try w.linear(normed, t, d, ff, config.projection_bias, layer, up_role);
    defer cb.free(up);
    const act = try cb.silu(up);
    defer cb.free(act);
    const down = try w.linear(act, t, ff, d, config.projection_bias, layer, down_role);
    defer cb.free(down);
    return scale(cb, down, 0.5, t * d);
}

// ---------------------------------------------------------------------------
// Relative-position attention

/// Sinusoidal relative positions `[2T-1, D]` for distances `T-1 .. -(T-1)`,
/// sin and cos interleaved per frequency.
pub fn relativePositions(allocator: std.mem.Allocator, t: usize, dim: usize) ![]f32 {
    const positions = 2 * t - 1;
    const frequencies = try allocator.alloc(f32, dim / 2 + dim % 2);
    defer allocator.free(frequencies);
    for (frequencies, 0..) |*frequency, pair| {
        const exponent = @as(f32, @floatFromInt(pair * 2)) / @as(f32, @floatFromInt(dim));
        frequency.* = 1.0 / std.math.pow(f32, 10000.0, exponent);
    }
    const out = try allocator.alloc(f32, positions * dim);
    for (0..positions) |p| {
        const distance: f32 = @as(f32, @floatFromInt(t)) - 1.0 - @as(f32, @floatFromInt(p));
        for (frequencies, 0..) |frequency, pair| {
            const i = pair * 2;
            const angle = distance * frequency;
            out[p * dim + i] = @sin(angle);
            if (i + 1 < dim) out[p * dim + i + 1] = @cos(angle);
        }
    }
    return out;
}

/// One resident projection per layer. The table for a shorter request is the
/// center of the cached longer table, on the same backend as the encoder.
pub const PositionCache = struct {
    allocator: std.mem.Allocator,
    max_bytes: usize = 256 << 20,
    /// Precompute the model's immutable short-clip position bank at load.
    warm_frames: usize = 0,
    frames: usize = 0,
    layers: []?CT = &.{},
    pending: bool = false,

    pub fn deinit(self: *PositionCache, cb: *const ComputeBackend) void {
        for (self.layers) |layer| if (layer) |value| cb.free(value);
        self.allocator.free(self.layers);
        self.layers = &.{};
        self.frames = 0;
        self.pending = false;
    }

    fn store(self: *PositionCache, layer: usize, projection: CT) void {
        self.layers[layer] = projection;
        self.pending = true;
    }

    fn finish(self: *PositionCache, cb: *const ComputeBackend) !void {
        if (!self.pending) return;
        try cb.synchronize();
        self.pending = false;
    }

    fn rollback(self: *PositionCache, cb: *const ComputeBackend) void {
        if (self.pending) self.deinit(cb);
    }

    fn reserve(self: *PositionCache, cb: *const ComputeBackend, t: usize, layers: usize, dim: usize) !bool {
        if (t <= self.frames and self.layers.len == layers) return true;
        const per_frame = std.math.mul(usize, dim, @sizeOf(f32)) catch return false;
        const all_layers = std.math.mul(usize, per_frame, layers) catch return false;
        if (t == 0 or all_layers == 0) return false;
        const available_rows = self.max_bytes / all_layers;
        const max_frames = available_rows / 2 + available_rows % 2;
        if (t > max_frames) return false;
        const backend_traits = cb.traits();
        const capacity = if (backend_traits.cache_warm_rows)
            @min(max_frames, std.mem.alignForward(usize, @max(t, self.warm_frames), backend_traits.cache_row_alignment))
        else
            t;
        const slots = try self.allocator.alloc(?CT, layers);
        @memset(slots, null);
        self.deinit(cb);
        self.layers = slots;
        self.frames = capacity;
        return true;
    }

    fn rows(self: *const PositionCache, cb: *const ComputeBackend, layer: usize, t: usize, dim: usize) !?PositionProjection {
        const value = self.layers[layer] orelse return null;
        if (t == self.frames) return .{ .tensor = value, .owned = false };
        return .{ .tensor = try cb.sliceRows2D(self.allocator, value, self.frames - t, 2 * t - 1, dim), .owned = true };
    }
};

const PositionProjection = struct {
    tensor: CT,
    owned: bool,

    fn deinit(self: PositionProjection, cb: *const ComputeBackend) void {
        if (self.owned) cb.free(self.tensor);
    }
};

/// Projected relative positions for one input: from the cache when it holds
/// a layer, otherwise projected from the sinusoidal table (built on first
/// use) and stored when there is a cache.
const Positions = struct {
    cache: ?*PositionCache,
    t: usize,
    dim: usize,
    table: ?CT = null,
    command_frame: ?*bool = null,
    /// Without a cache, one layer's projection over `t` frames, which a
    /// shorter sequence of a batch reads the center of (`layer`'s).
    uncached: ?CT = null,
    uncached_layer: usize = 0,

    fn deinit(self: *Positions, cb: *const ComputeBackend) void {
        if (self.table) |table| cb.free(table);
        if (self.uncached) |value| cb.free(value);
    }

    fn ensureTable(self: *Positions, cb: *const ComputeBackend, allocator: std.mem.Allocator) !void {
        if (self.table != null) return;
        const frames = if (self.cache) |cache| cache.frames else self.t;
        const host = try relativePositions(allocator, frames, self.dim);
        defer allocator.free(host);
        self.table = try cb.ensureDeviceResidentOwned(try cb.fromFloat32Shape(host, &shapeI32(.{ 2 * frames - 1, self.dim })));
    }

    /// The projection for a sequence of `t` frames, at most `self.t`: the
    /// center of the layer's projection over the longest, cached or not.
    fn projectedFor(self: *Positions, cb: *const ComputeBackend, allocator: std.mem.Allocator, w: *Weights, layer: usize, t: usize) !PositionProjection {
        if (t > self.t) return error.InvalidInputShape;
        if (self.cache) |cache| if (try cache.rows(cb, layer, t, self.dim)) |cached| return cached;
        if (self.cache == null) {
            // A batch longer than the cache holds: each sequence reads the
            // center of one projection over the longest, as the cache would
            // serve it.
            if (self.uncached == null or self.uncached_layer != layer) {
                if (self.uncached) |old| cb.free(old);
                self.uncached = null;
                try self.ensureTable(cb, allocator);
                self.uncached = try w.linear(self.table.?, 2 * self.t - 1, self.dim, self.dim, false, layer, .position);
                self.uncached_layer = layer;
            }
            if (t == self.t) return .{ .tensor = self.uncached.?, .owned = false };
            return .{ .tensor = try cb.sliceRows2D(allocator, self.uncached.?, self.t - t, 2 * t - 1, self.dim), .owned = true };
        }
        try self.ensureTable(cb, allocator);
        const frames = if (self.cache) |cache| cache.frames else self.t;
        const r = try w.linear(self.table.?, 2 * frames - 1, self.dim, self.dim, false, layer, .position);
        if (self.cache) |cache| {
            cache.store(layer, r);
            return (try cache.rows(cb, layer, t, self.dim)).?;
        }
        return .{ .tensor = r, .owned = true };
    }
};

/// `t` is the rows of every sequence (`lengths`) together.
fn selfAttention(cb: *const ComputeBackend, allocator: std.mem.Allocator, config: Config, w: *Weights, layer: usize, input: CT, positions: *Positions, lengths: []const usize, t: usize) !CT {
    const d = config.width;
    const bias = config.projection_bias;

    // Without projection biases and where the backend prefers it, K and V
    // are one pair projection (the input staged once), and q + u, q + v
    // another whose biases are u and v (below), instead of three
    // projections and two broadcast row adds.
    const paired = !bias and cb.traits().biased_query_pair;
    var kv: [2]CT = undefined;
    if (paired) {
        var span = if (w.clock) |clock| try clock.start() else null;
        const wk = try w.get(layer, .key, ".weight");
        defer cb.free(wk);
        const wv = try w.get(layer, .value, ".weight");
        defer cb.free(wv);
        const pair = try cb.linearNoBiasPair(input, wk, wv, t, d, d);
        kv = .{ pair.first, pair.second };
        if (span) |*value| try value.charge("linear_ns");
    } else {
        kv[0] = try w.linear(input, t, d, d, bias, layer, .key);
        errdefer cb.free(kv[0]);
        kv[1] = try w.linear(input, t, d, d, bias, layer, .value);
    }
    const k = kv[0];
    defer cb.free(k);
    const v = kv[1];
    defer cb.free(v);

    // Metal's lazy weight handles pin checkpoint storage and cannot be
    // reshaped into independent aliases. Materialize them before flattening.
    const bias_u = try residentOwned(cb, try w.get(layer, .position_bias_u, ""));
    defer cb.free(bias_u);
    const bias_v = try residentOwned(cb, try w.get(layer, .position_bias_v, ""));
    defer cb.free(bias_v);
    const bias_u_flat = try cb.primReshape(bias_u, &shapeI64(.{d}));
    defer cb.free(bias_u_flat);
    const bias_v_flat = try cb.primReshape(bias_v, &shapeI64(.{d}));
    defer cb.free(bias_v_flat);
    var q_pair: [2]CT = undefined;
    if (paired) {
        var span = if (w.clock) |clock| try clock.start() else null;
        const wq = try w.get(layer, .query, ".weight");
        defer cb.free(wq);
        const pair = try cb.linearPair(input, wq, bias_u_flat, wq, bias_v_flat, t, d, d);
        q_pair = .{ pair.first, pair.second };
        if (span) |*value| try value.charge("linear_ns");
    } else {
        const q = try w.linear(input, t, d, d, bias, layer, .query);
        defer cb.free(q);
        q_pair[0] = try addRowVector(cb, q, bias_u_flat, t, d);
        errdefer cb.free(q_pair[0]);
        q_pair[1] = try addRowVector(cb, q, bias_v_flat, t, d);
    }
    const q_u = q_pair[0];
    defer cb.free(q_u);
    const q_v = q_pair[1];
    defer cb.free(q_v);

    const context = if (lengths.len == 1) try attentionCore(cb, allocator, config, w, layer, positions, q_u, q_v, k, v, t) else stacked: {
        const out = (try cb.allocUninitF32Shape(&shapeI32(.{ t, d }))) orelse return error.UnsupportedOperation;
        errdefer cb.free(out);
        var offset: usize = 0;
        for (lengths) |length| {
            var views: [4]CT = undefined;
            var made: usize = 0;
            defer for (views[0..made]) |view| cb.free(view);
            for ([_]CT{ q_u, q_v, k, v }) |whole| {
                views[made] = try cb.sliceRows2D(allocator, whole, offset, length, d);
                made += 1;
            }
            const one = try attentionCore(cb, allocator, config, w, layer, positions, views[0], views[1], views[2], views[3], length);
            defer cb.free(one);
            try cb.cacheWrite(out, one, offset, length, d);
            offset += length;
        }
        break :stacked out;
    };
    defer cb.free(context);
    return w.linear(context, t, d, d, bias, layer, .attention_out);
}

/// softmax(((q + u) k^T + shift((q + v) r^T)) / sqrt(dh)) v for one
/// sequence of `t` frames: the content term runs inside dense attention,
/// the position term is its additive bias. The caller owns the context.
fn attentionCore(cb: *const ComputeBackend, allocator: std.mem.Allocator, config: Config, w: *Weights, layer: usize, positions: *Positions, q_u: CT, q_v: CT, k: CT, v: CT, t: usize) !CT {
    const heads = config.heads;
    const head_dim = config.headDim();
    const projection = try positions.projectedFor(cb, allocator, w, layer, t);
    defer projection.deinit(cb);
    const r = projection.tensor;
    var span = if (w.clock) |clock| try clock.start() else null;
    const factor = 1.0 / @sqrt(@as(f32, @floatFromInt(head_dim)));
    if (try cb.relativeShiftAttention(q_u, q_v, k, v, r, t, heads, head_dim, factor)) |fused| {
        if (span) |*value| try value.charge("attention_core_ns");
        return fused;
    }
    const context = switch (cb.traits().batched_relative_attention) {
        true => try relativeAttentionBatched(cb, allocator, q_u, q_v, k, v, r, t, heads, head_dim, if (span) |*value| value else null, positions.command_frame),
        false => blk: {
            const position = try positionBias(cb, allocator, q_v, r, t, heads, head_dim);
            defer cb.free(position);
            if (span) |*value| try value.charge("position_bias_ns");
            break :blk try cb.scaledDotProductAttention(q_u, k, v, &.{}, position, 1, t, heads, head_dim);
        },
    };
    if (span) |*value| try value.charge("attention_core_ns");
    return context;
}

fn headMajor(cb: *const ComputeBackend, tensor: CT, rows: usize, heads: usize, head_dim: usize) !CT {
    const shape = shapeI64(.{ rows, heads, head_dim });
    const view = try cb.primReshape(tensor, &shape);
    defer cb.free(view);
    return cb.primTranspose(view, &.{ 1, 0, 2 }, &shape);
}

const relative_attention_key_tile = 512;

/// Blocks per command frame on backends with command frames.
pub fn layersPerFrame(rows: usize, layers: usize) usize {
    return if (rows <= relative_attention_key_tile) @min(layers, 4) else 1;
}

/// Small inputs use one vendor batch. With longer sequences, bound both
/// score dimensions and combine key tiles with an online softmax.
fn relativeAttentionBatched(cb: *const ComputeBackend, allocator: std.mem.Allocator, q_u: CT, q_v: CT, k: CT, v: CT, r: CT, t: usize, heads: usize, head_dim: usize, span: ?*Clock.Span, command_frame: ?*bool) !CT {
    const tile = relativeAttentionTile(t, heads);
    return relativeAttentionTiled(cb, allocator, q_u, q_v, k, v, r, t, heads, head_dim, tile.queries, tile.keys, span, command_frame);
}

pub fn relativeAttentionTile(t: usize, heads: usize) struct { queries: usize, keys: usize } {
    // The dense path has two square F32 score banks and one relative bank
    // with fewer than twice as many columns. Bound those three live banks.
    const score_budget = 80 << 20;
    if (score_budget / (@sizeOf(f32) * 4) / heads / t >= t) return .{ .queries = t, .keys = t };
    return .{ .queries = @min(t, 256), .keys = @min(t, relative_attention_key_tile) };
}

fn relativeAttentionTiled(cb: *const ComputeBackend, allocator: std.mem.Allocator, q_u: CT, q_v: CT, k: CT, v: CT, r: CT, t: usize, heads: usize, head_dim: usize, query_tile: usize, key_tile: usize, span: ?*Clock.Span, command_frame: ?*bool) !CT {
    const k_heads = try headMajor(cb, k, t, heads, head_dim);
    defer cb.free(k_heads);
    const v_heads = try headMajor(cb, v, t, heads, head_dim);
    defer cb.free(v_heads);
    const output_dim = heads * head_dim;
    var context: ?CT = null;
    errdefer if (context) |output| cb.free(output);
    var start: usize = 0;
    while (start < t) {
        const queries = @min(query_tile, t - start);
        const rows = try relativeQueryTile(cb, allocator, q_u, q_v, k_heads, v_heads, r, t, heads, head_dim, start, queries, key_tile, span, command_frame);
        if (context) |previous| {
            defer cb.free(rows);
            context = try cb.concatRows2D(allocator, previous, rows, start, queries, output_dim);
            cb.free(previous);
        } else context = rows;
        start += queries;
    }
    return context orelse error.InvalidShape;
}

const RelativeTile = struct {
    context: CT,
    log_mass: ?CT,

    fn deinit(self: RelativeTile, cb: *const ComputeBackend) void {
        cb.free(self.context);
        if (self.log_mass) |value| cb.free(value);
    }
};

fn relativeQueryTile(cb: *const ComputeBackend, allocator: std.mem.Allocator, q_u: CT, q_v: CT, k: CT, v: CT, r: CT, t: usize, heads: usize, head_dim: usize, start: usize, queries: usize, key_tile: usize, span: ?*Clock.Span, command_frame: ?*bool) !CT {
    const qu = try sliceRowHeads(cb, allocator, q_u, start, queries, t, heads, head_dim);
    defer cb.free(qu);
    const qv = try sliceRowHeads(cb, allocator, q_v, start, queries, t, heads, head_dim);
    defer cb.free(qv);
    const query_shape = shapeI64(.{ heads, queries, head_dim });
    var running: ?RelativeTile = null;
    defer if (running) |tile| tile.deinit(cb);
    var next_key: usize = 0;
    while (next_key < t) {
        // Metal commands retain their buffers until submission. Complete each
        // key tile before accumulating the next one's score intermediates.
        const outer = if (command_frame) |active| active.* else false;
        var frame = !outer and cb.traits().frames_hold_buffers and key_tile < t and span == null and try cb.decoderRuntimeBeginFrame();
        errdefer if (frame) cb.decoderRuntimeCancelFrame() catch {};
        if (frame) try cb.decoderRuntimeSetActiveFrameRegime(.prefill);
        const keys = @min(key_tile, t - next_key);
        const tile = try relativeKeyTile(cb, allocator, qu, qv, k, v, r, t, heads, head_dim, start, queries, next_key, keys, key_tile < t, span);
        if (running) |previous| {
            defer tile.deinit(cb);
            running = try mergeRelativeTiles(cb, previous, tile, heads, queries, head_dim);
            previous.deinit(cb);
        } else running = tile;
        next_key += keys;
        if (frame) {
            try cb.decoderRuntimeSubmitAndWaitFrame();
            frame = false;
        } else if (outer and key_tile < t and (next_key < t or start + queries < t)) {
            const active = command_frame.?;
            try cb.decoderRuntimeSubmitAndWaitFrame();
            active.* = false;
            active.* = try cb.decoderRuntimeBeginFrame();
            if (active.*) try cb.decoderRuntimeSetActiveFrameRegime(.prefill);
        }
    }
    const result = running orelse return error.InvalidShape;
    const rows = try cb.primTranspose(result.context, &.{ 1, 0, 2 }, &query_shape);
    defer cb.free(rows);
    const output = try cb.primReshape(rows, &shapeI64(.{ queries, heads * head_dim }));
    errdefer cb.free(output);
    if (span) |value| try value.charge("attention_core_ns");
    return output;
}

fn relativeKeyTile(cb: *const ComputeBackend, allocator: std.mem.Allocator, qu: CT, qv: CT, k: CT, v: CT, r: CT, t: usize, heads: usize, head_dim: usize, query_start: usize, queries: usize, key_start: usize, keys: usize, publish_mass: bool, span: ?*Clock.Span) !RelativeTile {
    const rel_count = queries + keys - 1;
    const rel_start = t - (query_start + queries) + key_start;
    const query_shape = shapeI64(.{ heads, queries, head_dim });
    const key_shape = shapeI64(.{ heads, keys, head_dim });
    const score_shape = shapeI64(.{ heads, queries, keys });
    const softmax = blk: {
        const raw = position: {
            const positions = try sliceRowHeads(cb, allocator, r, rel_start, rel_count, 2 * t - 1, heads, head_dim);
            defer cb.free(positions);
            break :position try cb.primDotGeneral(qv, positions, &query_shape, &shapeI64(.{ heads, rel_count, head_dim }), &.{2}, &.{2}, &.{0}, &.{0});
        };
        defer cb.free(raw);
        if (span) |value| try value.charge("position_bias_ns");

        const key_rows = try sliceAttentionKeys(cb, k, key_start, keys, t, heads, head_dim);
        defer if (key_rows) |value| cb.free(value);
        const dot = try cb.primDotGeneral(qu, key_rows orelse k, &query_shape, &key_shape, &.{2}, &.{2}, &.{0}, &.{0});
        defer cb.free(dot);
        const factor = 1.0 / @sqrt(@as(f32, @floatFromInt(head_dim)));
        if (try cb.relativeScoreSoftmax(dot, raw, queries, keys, heads, factor, publish_mass)) |fused| break :blk fused;
        const zero = try positionPadding(cb, allocator, queries, heads);
        defer cb.free(zero);
        const bias = try shiftPositionBias(cb, raw, zero, queries, keys, heads, factor);
        defer cb.free(bias);
        const content = try scale(cb, dot, factor, heads * queries * keys);
        defer cb.free(content);
        const scores = try cb.add(content, bias);
        defer cb.free(scores);
        const probabilities = try cb.primSoftmax(scores, @intCast(keys));
        errdefer cb.free(probabilities);
        break :blk ops.RelativeScoreSoftmax{
            .probabilities = probabilities,
            .log_mass = if (publish_mass) try scoreLogMass(cb, scores, heads, queries, keys) else null,
        };
    };
    errdefer softmax.deinit(cb);
    const value_rows = try sliceAttentionKeys(cb, v, key_start, keys, t, heads, head_dim);
    defer if (value_rows) |value| cb.free(value);
    const context = try cb.primDotGeneral(softmax.probabilities, value_rows orelse v, &score_shape, &key_shape, &.{2}, &.{1}, &.{0}, &.{0});
    errdefer cb.free(context);
    if (span) |value| try value.charge("attention_core_ns");
    cb.free(softmax.probabilities);
    return .{ .context = context, .log_mass = softmax.log_mass };
}

fn sliceAttentionKeys(cb: *const ComputeBackend, input: CT, start: usize, keys: usize, t: usize, heads: usize, dim: usize) !?CT {
    if (start == 0 and keys == t) return null;
    return try cb.primSlice(input, &shapeI64(.{ 0, start, 0 }), &shapeI64(.{ heads, start + keys, dim }), &.{ 1, 1, 1 }, &shapeI64(.{ heads, t, dim }));
}

fn scoreLogMass(cb: *const ComputeBackend, scores: CT, heads: usize, queries: usize, keys: usize) !CT {
    const shape = shapeI64(.{ heads, queries, keys });
    const mass_shape = shapeI64(.{ heads, queries });
    const maximum_raw = try cb.primReduceMax(scores, &.{2}, &shape);
    defer cb.free(maximum_raw);
    const maximum = try cb.primReshape(maximum_raw, &mass_shape);
    defer cb.free(maximum);
    const wide = try cb.primBroadcastInDim(maximum, &shape, &.{ 0, 1 }, &mass_shape);
    defer cb.free(wide);
    const diff = try cb.primSubtract(scores, wide);
    defer cb.free(diff);
    const exp = try cb.primExp(diff);
    defer cb.free(exp);
    const sum_raw = try cb.primReduceSum(exp, &.{2}, &shape);
    defer cb.free(sum_raw);
    const sum = try cb.primReshape(sum_raw, &mass_shape);
    defer cb.free(sum);
    const log = try cb.primLog(sum);
    defer cb.free(log);
    return cb.add(maximum, log);
}

/// Online softmax over key tiles. Each tile's context is normalized locally.
/// Scale both contexts by their mass relative to the largest log-mass, then
/// normalize their sum. This bounds state to one mass and one value per row.
fn mergeRelativeTiles(cb: *const ComputeBackend, previous: RelativeTile, tile: RelativeTile, heads: usize, queries: usize, dim: usize) !RelativeTile {
    const a = previous.log_mass orelse return error.InvalidShape;
    const b = tile.log_mass orelse return error.InvalidShape;
    if (try cb.mergeRelativeAttention(
        .{ .context = previous.context, .log_mass = a },
        .{ .context = tile.context, .log_mass = b },
        heads,
        queries,
        dim,
    )) |merged| return .{ .context = merged.context, .log_mass = merged.log_mass };
    const choose_b = try cb.primLessThan(a, b);
    defer cb.free(choose_b);
    const maximum = try cb.primWhereSelect(choose_b, b, a);
    defer cb.free(maximum);
    const diff_a = try cb.primSubtract(a, maximum);
    defer cb.free(diff_a);
    const diff_b = try cb.primSubtract(b, maximum);
    defer cb.free(diff_b);
    const weight_a = try cb.primExp(diff_a);
    defer cb.free(weight_a);
    const weight_b = try cb.primExp(diff_b);
    defer cb.free(weight_b);
    const sum = try cb.add(weight_a, weight_b);
    defer cb.free(sum);
    const log = try cb.primLog(sum);
    defer cb.free(log);
    const mass = try cb.add(maximum, log);
    errdefer cb.free(mass);
    const scale_a = try cb.primDivide(weight_a, sum);
    defer cb.free(scale_a);
    const scale_b = try cb.primDivide(weight_b, sum);
    defer cb.free(scale_b);
    const scaled_a = try scaleAttentionRows(cb, previous.context, scale_a, heads, queries, dim);
    defer cb.free(scaled_a);
    const scaled_b = try scaleAttentionRows(cb, tile.context, scale_b, heads, queries, dim);
    defer cb.free(scaled_b);
    return .{ .context = try cb.add(scaled_a, scaled_b), .log_mass = mass };
}

fn scaleAttentionRows(cb: *const ComputeBackend, context: CT, weights: CT, heads: usize, queries: usize, dim: usize) !CT {
    const broadcast = try cb.primBroadcastInDim(weights, &shapeI64(.{ heads, queries, dim }), &.{ 0, 1 }, &shapeI64(.{ heads, queries }));
    defer cb.free(broadcast);
    return cb.multiply(context, broadcast);
}

fn sliceRowHeads(cb: *const ComputeBackend, allocator: std.mem.Allocator, input: CT, start: usize, rows: usize, total: usize, heads: usize, head_dim: usize) !CT {
    if (start == 0 and rows == total) return headMajor(cb, input, total, heads, head_dim);
    const width = heads * head_dim;
    const sliced = try cb.sliceRows2D(allocator, input, start, rows, width);
    defer cb.free(sliced);
    return headMajor(cb, sliced, rows, heads, head_dim);
}

/// Padding to width R+1 and dropping the first Q values selects column
/// Q-1-i+j from unshifted query row i, with R=Q+K-1.
fn shiftPositionBias(cb: *const ComputeBackend, raw: CT, zero: CT, queries: usize, keys: usize, heads: usize, factor: f32) !CT {
    const p = queries + keys - 1;
    const padded = try cb.primConcatPrim(zero, raw, 2, &shapeI64(.{ heads, queries, 1 }), &shapeI64(.{ heads, queries, p }));
    defer cb.free(padded);
    const wide = shapeI64(.{ heads, p + 1, queries });
    const padded_rows = try cb.primReshape(padded, &wide);
    defer cb.free(padded_rows);
    const shifted = try cb.primSlice(padded_rows, &.{ 0, 1, 0 }, &wide, &.{ 1, 1, 1 }, &wide);
    defer cb.free(shifted);
    const shifted_shape = shapeI64(.{ heads, queries, p });
    const shifted_rows = try cb.primReshape(shifted, &shifted_shape);
    defer cb.free(shifted_rows);
    const bias = try cb.primSlice(shifted_rows, &.{ 0, 0, 0 }, &shapeI64(.{ heads, queries, keys }), &.{ 1, 1, 1 }, &shifted_shape);
    defer cb.free(bias);
    return scale(cb, bias, factor, heads * queries * keys);
}

fn positionPadding(cb: *const ComputeBackend, allocator: std.mem.Allocator, t: usize, heads: usize) !CT {
    const zero = try allocator.alloc(f32, heads * t);
    defer allocator.free(zero);
    @memset(zero, 0);
    return cb.ensureDeviceResidentOwned(try cb.fromFloat32Shape(zero, &shapeI32(.{ heads, t, 1 })));
}

/// Scaled relative-position scores `[H, T, T]` with
/// `out[h,i,j] = (q_v[i,h] . r[T-1-i+j,h]) / sqrt(dh)`: one `[T, dh] x
/// [2T-1, dh]^T` product per head, then the Transformer-XL shift on the host
/// while copying into the bias.
fn positionBias(cb: *const ComputeBackend, allocator: std.mem.Allocator, q_v: CT, r: CT, t: usize, heads: usize, head_dim: usize) !CT {
    const d = heads * head_dim;
    const p = 2 * t - 1;
    const factor = 1.0 / @sqrt(@as(f32, @floatFromInt(head_dim)));
    const q_host = try cb.toFloat32(q_v, allocator);
    defer allocator.free(q_host);
    const r_host = try cb.toFloat32(r, allocator);
    defer allocator.free(r_host);
    if (q_host.len != t * d or r_host.len != p * d) return error.InvalidInputShape;
    const q_head = try allocator.alloc(f32, t * head_dim);
    defer allocator.free(q_head);
    const r_head = try allocator.alloc(f32, p * head_dim);
    defer allocator.free(r_head);
    const out = try allocator.alloc(f32, heads * t * t);
    defer allocator.free(out);
    for (0..heads) |h| {
        for (0..t) |i| @memcpy(q_head[i * head_dim ..][0..head_dim], q_host[i * d + h * head_dim ..][0..head_dim]);
        for (0..p) |i| @memcpy(r_head[i * head_dim ..][0..head_dim], r_host[i * d + h * head_dim ..][0..head_dim]);
        const q_ct = try cb.fromFloat32Shape(q_head, &shapeI32(.{ t, head_dim }));
        defer cb.free(q_ct);
        const r_ct = try cb.fromFloat32Shape(r_head, &shapeI32(.{ p, head_dim }));
        defer cb.free(r_ct);
        const raw_ct = try cb.linearNoBias(q_ct, r_ct, t, head_dim, p);
        defer cb.free(raw_ct);
        const raw = try cb.toFloat32(raw_ct, allocator);
        defer allocator.free(raw);
        if (raw.len != t * p) return error.InvalidOutputShape;
        const head = out[h * t * t ..][0 .. t * t];
        for (0..t) |i| {
            const row = raw[i * p + (t - 1 - i) ..][0..t];
            for (head[i * t ..][0..t], row) |*dst, value| dst.* = value * factor;
        }
    }
    return cb.fromFloat32Shape(out, &shapeI32(.{ heads, t, t }));
}

// ---------------------------------------------------------------------------
// Convolution module

/// `t` is the rows of every sequence (`lengths`) together.
fn convolutionModule(cb: *const ComputeBackend, allocator: std.mem.Allocator, config: Config, w: *Weights, layer: usize, input: CT, lengths: []const usize, t: usize, cache: ?*ConvolutionCache) !CT {
    const d = config.width;
    const bias = config.convolution_bias;

    // Pointwise conv to 2D channels, then GLU over the channel halves.
    const expanded = try w.linear(input, t, d, 2 * d, bias, layer, .convolution_up);
    defer cb.free(expanded);
    const activated = if (lengths.len == 1) try depthwiseCore(cb, allocator, config, w, layer, expanded, t, cache) else stacked: {
        const out = (try cb.allocUninitF32Shape(&shapeI32(.{ t, d }))) orelse return error.UnsupportedOperation;
        errdefer cb.free(out);
        var offset: usize = 0;
        for (lengths) |length| {
            const view = try cb.sliceRows2D(allocator, expanded, offset, length, 2 * d);
            defer cb.free(view);
            const one = try depthwiseCore(cb, allocator, config, w, layer, view, length, cache);
            defer cb.free(one);
            try cb.cacheWrite(out, one, offset, length, d);
            offset += length;
        }
        break :stacked out;
    };
    defer cb.free(activated);
    return w.linear(activated, t, d, d, bias, layer, .convolution_down);
}

/// GLU, the depthwise conv over time with batch norm folded into its
/// weights, and SiLU, for one sequence of `t` frames `[t, 2 * width]`.
fn depthwiseCore(cb: *const ComputeBackend, allocator: std.mem.Allocator, config: Config, w: *Weights, layer: usize, expanded: CT, t: usize, cache: ?*ConvolutionCache) !CT {
    const d = config.width;
    var span = if (w.clock) |clock| try clock.start() else null;
    const folded = if (cache) |owner| try owner.get(cb, allocator, config, w, layer) else try prepareDepthwise(cb, allocator, config, w, layer);
    defer if (cache == null) folded.deinit(cb);
    // GLU, depthwise conv, batch norm and SiLU in one backend operation.
    if (try cb.gatedDepthwiseSilu(expanded, folded.channel_major, folded.bias, t, d, folded.kernel)) |activated| {
        if (span) |*value| try value.charge("depthwise_ns");
        return activated;
    }
    const glu = (try cb.gluRows(expanded, t, d)) orelse try gluSlices(cb, expanded, t, d);
    defer cb.free(glu);
    const padding = if (folded.time_major == null or folded.kernel == 1) null else if (cache) |owner|
        try owner.getPadding(cb, allocator, folded.kernel, d)
    else
        try depthwisePadding(cb, allocator, folded.kernel, d);
    defer if (cache == null) if (padding) |value| cb.free(value);
    const activated = (try depthwiseTimeMajor(cb, allocator, folded, glu, padding, t, d)) orelse try depthwiseChannelMajor(cb, folded, glu, t, d);
    if (span) |*value| try value.charge("depthwise_ns");
    return activated;
}

/// The symmetric depthwise conv on time-major `[t, d]` rows through the
/// backend's causal depthwise conv: with `pad = (kernel - 1) / 2` trailing
/// zero rows appended, causal output row `i + pad` is the centered output
/// for row `i`.
fn depthwiseTimeMajor(cb: *const ComputeBackend, allocator: std.mem.Allocator, folded: PreparedDepthwise, glu: CT, padding: ?CT, t: usize, d: usize) !?CT {
    const weight = folded.time_major orelse return null;
    const kernel = folded.kernel;
    const pad = (kernel - 1) / 2;
    const padded = if (padding) |tail| try cb.concatRows2D(allocator, glu, tail, t, pad, d) else null;
    defer if (padded) |value| cb.free(value);
    const conv = (try cb.depthwiseCausalConv1d(padded orelse glu, weight, t + pad, d, kernel)) orelse return null;
    defer cb.free(conv);
    const centered = if (pad == 0) null else try cb.primSlice(conv, &shapeI64(.{ pad, 0 }), &shapeI64(.{ t + pad, d }), &.{ 1, 1 }, &shapeI64(.{ t + pad, d }));
    defer if (centered) |value| cb.free(value);
    const biased = try addRowVector(cb, centered orelse conv, folded.bias, t, d);
    defer cb.free(biased);
    return try cb.silu(biased);
}

/// The same conv as a grouped conv2d over the channel-major `[1, d, t, 1]`
/// image, for backends without a causal depthwise conv.
fn depthwiseChannelMajor(cb: *const ComputeBackend, folded: PreparedDepthwise, glu: CT, t: usize, d: usize) !CT {
    const kernel = folded.kernel;
    const channel_major = try cb.primTranspose(glu, &.{ 1, 0 }, &shapeI64(.{ t, d }));
    defer cb.free(channel_major);
    const channel_image = try cb.primReshape(channel_major, &shapeI64(.{ 1, d, t, 1 }));
    defer cb.free(channel_image);
    const depthwise = try cb.conv2d(channel_image, folded.channel_major, folded.bias, 1, d, d, t, 1, kernel, 1, 1, 1, (kernel - 1) / 2, 0, d);
    defer cb.free(depthwise);
    const activated = try cb.silu(depthwise);
    defer cb.free(activated);
    const channel_rows = try cb.primReshape(activated, &shapeI64(.{ d, t }));
    defer cb.free(channel_rows);
    return cb.primTranspose(channel_rows, &.{ 1, 0 }, &shapeI64(.{ d, t }));
}

/// `value * sigmoid(gate)` over the halves of `[t, 2d]` rows, for backends
/// without a fused gated linear unit.
fn gluSlices(cb: *const ComputeBackend, expanded: CT, t: usize, d: usize) !CT {
    const wide = shapeI64(.{ t, 2 * d });
    const value = try cb.primSlice(expanded, &.{ 0, 0 }, &shapeI64(.{ t, d }), &.{ 1, 1 }, &wide);
    defer cb.free(value);
    const gate_pre = try cb.primSlice(expanded, &shapeI64(.{ 0, d }), &wide, &.{ 1, 1 }, &wide);
    defer cb.free(gate_pre);
    const gate = try cb.sigmoid(gate_pre);
    defer cb.free(gate);
    return cb.multiply(value, gate);
}

/// Host depthwise kernel `[d, kernel]` and bias `[d]`.
const Folded = struct {
    weight: []f32,
    bias: []f32,
    kernel: usize,

    fn deinit(self: *Folded, allocator: std.mem.Allocator) void {
        allocator.free(self.weight);
        allocator.free(self.bias);
    }
};

const PreparedDepthwise = struct {
    time_major: ?CT,
    channel_major: CT,
    bias: CT,
    kernel: usize,

    fn deinit(self: PreparedDepthwise, cb: *const ComputeBackend) void {
        if (self.time_major) |weight| cb.free(weight);
        cb.free(self.channel_major);
        cb.free(self.bias);
    }
};

/// Batch norm and its convolution weights depend only on the checkpoint.
/// Retain their folded values on the same backend between forwards.
pub const ConvolutionCache = struct {
    owner_allocator: ?std.mem.Allocator = null,
    layers: []?PreparedDepthwise = &.{},
    padding: ?CT = null,

    pub fn ready(self: *const ConvolutionCache, count: usize) bool {
        if (self.layers.len != count) return false;
        for (self.layers) |entry| if (entry == null) return false;
        return true;
    }

    fn get(self: *ConvolutionCache, cb: *const ComputeBackend, allocator: std.mem.Allocator, config: Config, weights: *Weights, layer: usize) !PreparedDepthwise {
        if (self.layers.len == 0) {
            self.layers = try (self.owner_allocator orelse allocator).alloc(?PreparedDepthwise, config.layers);
            @memset(self.layers, null);
        }
        if (self.layers[layer]) |value| return value;
        const prepared = try prepareDepthwise(cb, allocator, config, weights, layer);
        self.layers[layer] = prepared;
        return prepared;
    }

    fn getPadding(self: *ConvolutionCache, cb: *const ComputeBackend, allocator: std.mem.Allocator, kernel: usize, dim: usize) !CT {
        if (self.padding == null) self.padding = try depthwisePadding(cb, allocator, kernel, dim);
        return self.padding.?;
    }

    pub fn deinit(self: *ConvolutionCache, cb: *const ComputeBackend, allocator: std.mem.Allocator) void {
        for (self.layers) |entry| if (entry) |value| value.deinit(cb);
        (self.owner_allocator orelse allocator).free(self.layers);
        if (self.padding) |value| cb.free(value);
        self.* = .{};
    }
};

fn depthwisePadding(cb: *const ComputeBackend, allocator: std.mem.Allocator, kernel: usize, dim: usize) !CT {
    const pad = (kernel - 1) / 2;
    const zeros = try allocator.alloc(f32, pad * dim);
    defer allocator.free(zeros);
    @memset(zeros, 0);
    return cb.ensureDeviceResidentOwned(try cb.fromFloat32Shape(zeros, &shapeI32(.{ pad, dim })));
}

fn prepareDepthwise(cb: *const ComputeBackend, allocator: std.mem.Allocator, config: Config, weights: *Weights, layer: usize) !PreparedDepthwise {
    const d = config.width;
    var folded = try foldedDepthwise(allocator, config, weights, layer);
    defer folded.deinit(allocator);
    const kernel = folded.kernel;
    const bias = try cb.ensureDeviceResidentOwned(try cb.fromFloat32Shape(folded.bias, &shapeI32(.{d})));
    errdefer cb.free(bias);
    const channel_major = try cb.ensureDeviceResidentOwned(try cb.fromFloat32Shape(folded.weight, &shapeI32(.{ d, 1, kernel, 1 })));
    errdefer cb.free(channel_major);
    const time_major = if (cb.vtable.depthwiseCausalConv1d == null) null else blk: {
        const taps = try allocator.alloc(f32, kernel * d);
        defer allocator.free(taps);
        for (0..d) |c| for (0..kernel) |j| {
            taps[j * d + c] = folded.weight[c * kernel + j];
        };
        break :blk try cb.ensureDeviceResidentOwned(try cb.fromFloat32Shape(taps, &shapeI32(.{ kernel, d })));
    };
    return .{ .time_major = time_major, .channel_major = channel_major, .bias = bias, .kernel = kernel };
}

/// `BN(conv(x, w) + b)` as one depthwise conv: `w' = w * s` and
/// `b' = (b - mean) * s + beta` with `s = gamma / sqrt(var + eps)`.
fn foldedDepthwise(allocator: std.mem.Allocator, config: Config, w: *Weights, layer: usize) !Folded {
    const d = config.width;
    const kernel = config.conv_kernel;
    const weight = try w.host(allocator, layer, .depthwise, ".weight");
    errdefer allocator.free(weight);
    if (weight.len != d * kernel) return error.InvalidWeightShape;
    const gamma = try w.host(allocator, layer, .depthwise_norm, ".weight");
    defer allocator.free(gamma);
    const beta = try w.host(allocator, layer, .depthwise_norm, ".bias");
    defer allocator.free(beta);
    const mean = try w.host(allocator, layer, .depthwise_norm, ".running_mean");
    defer allocator.free(mean);
    const variance = try w.host(allocator, layer, .depthwise_norm, ".running_var");
    defer allocator.free(variance);
    const conv_bias: ?[]f32 = if (config.convolution_bias) try w.host(allocator, layer, .depthwise, ".bias") else null;
    defer if (conv_bias) |b| allocator.free(b);
    for ([_][]const f32{ gamma, beta, mean, variance }) |vector| if (vector.len != d) return error.InvalidWeightShape;
    if (conv_bias) |b| if (b.len != d) return error.InvalidWeightShape;

    const bias = try allocator.alloc(f32, d);
    errdefer allocator.free(bias);
    for (0..d) |c| {
        const s = gamma[c] / @sqrt(variance[c] + batch_norm_eps);
        for (weight[c * kernel ..][0..kernel]) |*value| value.* *= s;
        const b = if (conv_bias) |cbias| cbias[c] else 0;
        bias[c] = (b - mean[c]) * s + beta[c];
    }
    return .{ .weight = weight, .bias = bias, .kernel = kernel };
}

// ---------------------------------------------------------------------------
// Tests

test "relative positions interleave sin and cos from T-1 down to -(T-1)" {
    const a = std.testing.allocator;
    const table = try relativePositions(a, 3, 4);
    defer a.free(table);
    try std.testing.expectEqual(@as(usize, 5 * 4), table.len);
    // Row 0 is distance +2, row 2 distance 0, row 4 distance -2.
    try std.testing.expectApproxEqAbs(@sin(@as(f32, 2.0)), table[0], 1e-6);
    try std.testing.expectApproxEqAbs(@cos(@as(f32, 2.0)), table[1], 1e-6);
    try std.testing.expectApproxEqAbs(@as(f32, 0), table[2 * 4], 1e-6);
    try std.testing.expectApproxEqAbs(@as(f32, 1), table[2 * 4 + 1], 1e-6);
    try std.testing.expectApproxEqAbs(@sin(@as(f32, -2.0) / 100.0), table[4 * 4 + 2], 1e-6);
}

test "conformer relative attention uses online tiles above the dense score budget" {
    const dense = relativeAttentionTile(750, 8);
    try std.testing.expectEqual(@as(usize, 750), dense.queries);
    try std.testing.expectEqual(@as(usize, 750), dense.keys);
    const tiled = relativeAttentionTile(950, 8);
    try std.testing.expectEqual(@as(usize, 256), tiled.queries);
    try std.testing.expectEqual(@as(usize, 512), tiled.keys);
    const many_heads = relativeAttentionTile(750, 16);
    try std.testing.expectEqual(@as(usize, 512), many_heads.keys);
}

test "conformer batched relative shift matches per-head reference" {
    const a = std.testing.allocator;
    const native = @import("../ops/native_compute.zig");
    var store = native.WeightStore{ .allocator = a, .resident_weights = .empty, .lazy_weights = .empty };
    defer store.deinitOwned();
    var compute = native.NativeCompute.init(a, &store, null);
    defer compute.deinit();
    const cb = compute.computeBackend();
    try checkRelativeAttention(&cb);
}

test "conformer Metal relative tiling works without generated score kernels" {
    if (comptime !@import("build_options").enable_metal) return error.SkipZigTest;
    if (!@import("../backends/metal_runtime.zig").metalDeviceAvailable()) return error.SkipZigTest;
    const metal = @import("../ops/metal_compute.zig");
    const a = std.testing.allocator;
    var store = metal.testMetalWeightStoreInit(a);
    defer store.lazy_weights.deinit(a);
    var compute = try metal.MetalCompute.init(a, &store, null);
    defer compute.deinit();
    compute.upload_f32_inputs = true;
    compute.prefer_vendor_batched_f32 = true;
    var cb = compute.computeBackend();
    var vtable = cb.vtable.*;
    vtable.relativeScoreSoftmaxF32 = null;
    vtable.mergeRelativeAttentionF32 = null;
    cb.vtable = &vtable;
    try checkRelativeAttention(&cb);
}

fn checkRelativeAttention(cb: *const ComputeBackend) !void {
    const a = std.testing.allocator;
    const heads = 2;
    const width = 3;
    for ([_]usize{ 1, 5, 9 }) |t| {
        const p = 2 * t - 1;
        const q_values = try a.alloc(f32, t * heads * width);
        defer a.free(q_values);
        const r_values = try a.alloc(f32, p * heads * width);
        defer a.free(r_values);
        for (q_values, 0..) |*value, i| value.* = @sin(@as(f32, @floatFromInt(i)));
        for (r_values, 0..) |*value, i| value.* = @cos(@as(f32, @floatFromInt(i)) * 0.3);
        const q = try cb.fromFloat32Shape(q_values, &shapeI32(.{ t, heads * width }));
        defer cb.free(q);
        const r = try cb.fromFloat32Shape(r_values, &shapeI32(.{ p, heads * width }));
        defer cb.free(r);
        const oracle = try positionBias(cb, a, q, r, t, heads, width);
        defer cb.free(oracle);
        const want = try cb.scaledDotProductAttention(q, q, q, &.{}, oracle, 1, t, heads, width);
        defer cb.free(want);
        const want_values = try cb.toFloat32(want, a);
        defer a.free(want_values);
        for ([_][2]usize{ .{ t, t }, .{ 3, t }, .{ 3, 4 } }) |tile| {
            const got = try relativeAttentionTiled(cb, a, q, q, q, q, r, t, heads, width, tile[0], tile[1], null, null);
            defer cb.free(got);
            const got_values = try cb.toFloat32(got, a);
            defer a.free(got_values);
            try std.testing.expectEqual(want_values.len, got_values.len);
            for (want_values, got_values) |expected, value| try std.testing.expectApproxEqAbs(expected, value, 1e-6);
        }
    }
}

test "position cache preserves resident shorter views and its byte budget" {
    const a = std.testing.allocator;
    const native = @import("../ops/native_compute.zig");
    var store = native.WeightStore{ .allocator = a, .resident_weights = .empty, .lazy_weights = .empty };
    defer store.deinitOwned();
    var compute = native.NativeCompute.init(a, &store, null);
    defer compute.deinit();
    const cb = compute.computeBackend();
    var cache = PositionCache{ .allocator = a };
    defer cache.deinit(&cb);
    try std.testing.expect(try cache.reserve(&cb, 5, 2, 4));
    try std.testing.expect(try cache.rows(&cb, 0, 5, 4) == null);
    const long = try relativePositions(a, 5, 4);
    defer a.free(long);
    cache.store(1, try cb.fromFloat32Shape(long, &.{ 9, 4 }));
    try cache.finish(&cb);
    const entire = (try cache.rows(&cb, 1, 5, 4)).?;
    try std.testing.expect(!entire.owned);
    try std.testing.expectEqual(cache.layers[1], entire.tensor);

    try std.testing.expect(try cache.reserve(&cb, 3, 2, 4));
    const slice = (try cache.rows(&cb, 1, 3, 4)).?;
    defer slice.deinit(&cb);
    const values = try cb.toFloat32(slice.tensor, a);
    defer a.free(values);
    const short = try relativePositions(a, 3, 4);
    defer a.free(short);
    try std.testing.expectEqualSlices(f32, short, values);

    cache.max_bytes = 0;
    try std.testing.expect(!try cache.reserve(&cb, 6, 2, 4));
    try std.testing.expectEqual(@as(usize, 5), cache.frames);

    // A failed frame may never have written a newly cached device projection.
    // Existing completed projections survive an unrelated request failure.
    cache.rollback(&cb);
    try std.testing.expectEqual(@as(usize, 5), cache.frames);
    cache.store(0, try cb.fromFloat32Shape(long, &.{ 9, 4 }));
    cache.rollback(&cb);
    try std.testing.expectEqual(@as(usize, 0), cache.frames);
    try std.testing.expectEqual(@as(usize, 0), cache.layers.len);
}

test "conformer CUDA subsampling and relative attention routes match the generic CUDA routes" {
    if (comptime !@import("build_options").enable_cuda) return error.SkipZigTest;
    const cuda = @import("../ops/cuda/cuda_compute.zig");
    const a = std.testing.allocator;
    var compute = cuda.CudaCompute.init(a) catch |err| switch (@as(anyerror, err)) {
        error.CudaUnavailable, error.NoCudaDevices => return error.SkipZigTest,
        else => return err,
    };
    defer compute.deinit();
    try compute.enableGraphBlas(false);
    if (compute.graph_blas == null) return error.SkipZigTest;
    const cb = compute.computeBackend();

    // Subsampling stages: dense 3x3/2 over one channel, ReLU, depthwise
    // 3x3/2, pointwise. The fused dense-ReLU-depthwise program must equal
    // the direct chain bit for bit; the pointwise GEMM is F32 in another
    // summation order.
    const channels = 64;
    const height = 37;
    const width = 20;
    const values = struct {
        fn fill(allocator: std.mem.Allocator, count: usize, seed: f32) ![]f32 {
            const out = try allocator.alloc(f32, count);
            for (out, 0..) |*value, i| value.* = @sin(@as(f32, @floatFromInt(i)) * seed + seed);
            return out;
        }
    };
    const image_values = try values.fill(a, height * width, 0.37);
    defer a.free(image_values);
    const tensors = .{
        .{ channels * 9, 0.11 }, .{ channels, 0.53 }, .{ channels * 9, 0.29 }, .{ channels, 0.71 }, .{ channels * channels, 0.013 }, .{ channels, 0.61 },
    };
    var made: [6]CT = undefined;
    inline for (tensors, 0..) |spec, index| {
        const data = try values.fill(a, spec[0], spec[1]);
        defer a.free(data);
        made[index] = try cb.fromFloat32Shape(data, &shapeI32(.{spec[0]}));
    }
    defer for (made) |tensor| cb.free(tensor);
    const image = try cb.fromFloat32Shape(image_values, &shapeI32(.{ 1, 1, height, width }));
    defer cb.free(image);
    const mid_h = convOut(height, 3, 2, 1);
    const mid_w = convOut(width, 3, 2, 1);
    const out_h = convOut(mid_h, 3, 2, 1);
    const out_w = convOut(mid_w, 3, 2, 1);

    compute.pointwise_conv_vendor = false;
    try std.testing.expect((try cb.convReluDepthwise2d(image, made[0], made[1], made[2], made[3], channels, height, width, 3, 2, 1)) == null);
    const dense = try cb.conv2d(image, made[0], made[1], 1, 1, channels, height, width, 3, 3, 2, 2, 1, 1, 1);
    defer cb.free(dense);
    const active = try reluImage(&cb, dense, channels, mid_h, mid_w);
    defer cb.free(active);
    const depthwise = try cb.conv2d(active, made[2], made[3], 1, channels, channels, mid_h, mid_w, 3, 3, 2, 2, 1, 1, channels);
    defer cb.free(depthwise);
    const pointwise = try cb.conv2d(depthwise, made[4], made[5], 1, channels, channels, out_h, out_w, 1, 1, 1, 1, 0, 0, 1);
    defer cb.free(pointwise);

    compute.pointwise_conv_vendor = true;
    const fused = (try cb.convReluDepthwise2d(image, made[0], made[1], made[2], made[3], channels, height, width, 3, 2, 1)).?;
    defer cb.free(fused);
    const vendor = try cb.conv2d(fused, made[4], made[5], 1, channels, channels, out_h, out_w, 1, 1, 1, 1, 0, 0, 1);
    defer cb.free(vendor);
    const want_depthwise = try cb.toFloat32(depthwise, a);
    defer a.free(want_depthwise);
    const got_depthwise = try cb.toFloat32(fused, a);
    defer a.free(got_depthwise);
    try std.testing.expectEqualSlices(f32, want_depthwise, got_depthwise);
    const want_pointwise = try cb.toFloat32(pointwise, a);
    defer a.free(want_pointwise);
    const got_pointwise = try cb.toFloat32(vendor, a);
    defer a.free(got_pointwise);
    try std.testing.expectEqual(want_pointwise.len, got_pointwise.len);
    for (want_pointwise, got_pointwise) |expected, value| try std.testing.expectApproxEqAbs(expected, value, 1e-4 * @max(1, @abs(expected)));

    // The convolution module's GLU, centered depthwise convolution, bias and
    // SiLU in one program against the unfused time-major chain.
    {
        const rows = 29;
        const dim = 48;
        const kernel = 9;
        const expanded_values = try values.fill(a, rows * 2 * dim, 0.23);
        defer a.free(expanded_values);
        const channel_values = try values.fill(a, dim * kernel, 0.41);
        defer a.free(channel_values);
        const taps = try a.alloc(f32, kernel * dim);
        defer a.free(taps);
        for (0..dim) |c| for (0..kernel) |j| {
            taps[j * dim + c] = channel_values[c * kernel + j];
        };
        const bias_values = try values.fill(a, dim, 0.67);
        defer a.free(bias_values);
        const expanded = try cb.fromFloat32Shape(expanded_values, &shapeI32(.{ rows, 2 * dim }));
        defer cb.free(expanded);
        const folded = PreparedDepthwise{
            .time_major = try cb.fromFloat32Shape(taps, &shapeI32(.{ kernel, dim })),
            .channel_major = try cb.fromFloat32Shape(channel_values, &shapeI32(.{ dim, 1, kernel, 1 })),
            .bias = try cb.fromFloat32Shape(bias_values, &shapeI32(.{dim})),
            .kernel = kernel,
        };
        defer folded.deinit(&cb);
        compute.pointwise_conv_vendor = false;
        try std.testing.expect((try cb.gatedDepthwiseSilu(expanded, folded.channel_major, folded.bias, rows, dim, kernel)) == null);
        const glu = (try cb.gluRows(expanded, rows, dim)).?;
        defer cb.free(glu);
        const padding = try depthwisePadding(&cb, a, kernel, dim);
        defer cb.free(padding);
        const chain = (try depthwiseTimeMajor(&cb, a, folded, glu, padding, rows, dim)).?;
        defer cb.free(chain);
        compute.pointwise_conv_vendor = true;
        const one = (try cb.gatedDepthwiseSilu(expanded, folded.channel_major, folded.bias, rows, dim, kernel)).?;
        defer cb.free(one);
        const want = try cb.toFloat32(chain, a);
        defer a.free(want);
        const got = try cb.toFloat32(one, a);
        defer a.free(got);
        try std.testing.expectEqualSlices(f32, want, got);
    }

    // Token-major relative attention against the head-major tiles.
    const heads = 4;
    const head_dim = 32;
    for ([_]usize{ 1, 7, 45 }) |t| {
        const p = 2 * t - 1;
        var inputs: [5]CT = undefined;
        for (&inputs, 0..) |*slot, index| {
            const rows = if (index == 4) p else t;
            const data = try values.fill(a, rows * heads * head_dim, 0.17 + 0.09 * @as(f32, @floatFromInt(index)));
            defer a.free(data);
            slot.* = try cb.fromFloat32Shape(data, &shapeI32(.{ rows, heads * head_dim }));
        }
        defer for (inputs) |tensor| cb.free(tensor);
        const factor = 1.0 / @sqrt(@as(f32, head_dim));
        compute.token_major_relative_attention = false;
        try std.testing.expect((try cb.relativeShiftAttention(inputs[0], inputs[1], inputs[2], inputs[3], inputs[4], t, heads, head_dim, factor)) == null);
        const tiled = try relativeAttentionTiled(&cb, a, inputs[0], inputs[1], inputs[2], inputs[3], inputs[4], t, heads, head_dim, t, t, null, null);
        defer cb.free(tiled);
        compute.token_major_relative_attention = true;
        const direct = (try cb.relativeShiftAttention(inputs[0], inputs[1], inputs[2], inputs[3], inputs[4], t, heads, head_dim, factor)).?;
        defer cb.free(direct);
        const want = try cb.toFloat32(tiled, a);
        defer a.free(want);
        const got = try cb.toFloat32(direct, a);
        defer a.free(got);
        try std.testing.expectEqual(want.len, got.len);
        var worst: f32 = 0;
        for (want, got) |expected, value| worst = @max(worst, @abs(expected - value));
        std.debug.print("CUDA token-major relative attention t={d}: max |diff| {d}\n", .{ t, worst });
        try std.testing.expect(worst < 1e-4);
    }
}
