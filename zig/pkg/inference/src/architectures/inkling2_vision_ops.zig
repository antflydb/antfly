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

//! Inkling 2's vision tower on `ComputeBackend` ops: the 23-layer BF16 ViT
//! over the image's 20-pixel patch grid (`patchTransformerStage`), its 2x2
//! merge and the projector into the decoder's 2,304-wide rows
//! (`bf16Linear` with bias and GELU), in the order of the resident encoders
//! (`inkling2_vision_cuda.zig`, `inkling2_vision_metal.zig`). The result is
//! the image's decoder input rows for `inkling2_ops.append`.

const std = @import("std");
const ops = @import("../ops/ops.zig");
const checkpoint = @import("inkling2_checkpoint.zig");
const schema = @import("inkling2_vision.zig");
const plan_mod = @import("../plan/root.zig");
const Profile = @import("inkling2_ops.zig").Profile;
const ComputeBackend = ops.ComputeBackend;
const CT = ops.CT;

const width = schema.width;
const inner = schema.inner;
const Weight = schema.Weight;
const LayerWeight = schema.Layer;

pub const Geometry = schema.Geometry;

fn tensorBytes(source: *const checkpoint.Checkpoint, name: []const u8, shape: []const i64) ![]const u8 {
    const entry = source.reader.header.tensors.get(name) orelse return error.MissingInkling2Weight;
    if (entry.dtype != .bf16 or entry.encoding != .dense or !std.mem.eql(i64, entry.shape, shape)) return error.InvalidInkling2Weight;
    return source.reader.rawTensorBytes(name);
}

fn upload(cb: *const ComputeBackend, bytes: []const u8, shape: []const i64) !CT {
    var dims: [2]i64 = .{ 1, 1 };
    if (shape.len == 1) dims[1] = shape[0] else dims = .{ shape[0], shape[1] };
    return (try cb.fromConstantBytes(bytes, .i16, &dims)) orelse error.UnsupportedTensorType;
}

pub const Vision = struct {
    weights: std.EnumArray(Weight, CT),
    layers: [schema.layers]std.EnumArray(LayerWeight, CT),

    pub fn load(cb: *const ComputeBackend, source: *const checkpoint.Checkpoint) !Vision {
        const memory_site = @import("inkling2_ops.zig").memory_site;
        const previous_site = memory_site.enterSite(.weights);
        defer _ = memory_site.enterSite(previous_site);
        var self: Vision = undefined;
        var name_buf: [128]u8 = undefined;
        var loaded: usize = 0;
        errdefer for (self.weights.values[0..loaded]) |t| cb.free(t);
        for (std.enums.values(Weight), &self.weights.values) |key, *slot| {
            const tensor = schema.model_tensors.get(key);
            const name = try std.fmt.bufPrint(&name_buf, "model.visual.{s}", .{tensor.name});
            slot.* = try upload(cb, try tensorBytes(source, name, tensor.shape), tensor.shape);
            loaded += 1;
        }
        var layers_loaded: usize = 0;
        var in_layer: usize = 0;
        errdefer {
            for (self.layers[0..layers_loaded]) |*layer| for (&layer.values) |t| cb.free(t);
            if (layers_loaded < schema.layers) for (self.layers[layers_loaded].values[0..in_layer]) |t| cb.free(t);
        }
        for (&self.layers, 0..) |*layer, index| {
            in_layer = 0;
            for (std.enums.values(LayerWeight), &layer.values) |key, *slot| {
                const tensor = schema.layer_tensors.get(key);
                const name = try std.fmt.bufPrint(&name_buf, "model.visual.backbone.layers.{d}.{s}", .{ index, tensor.name });
                slot.* = try upload(cb, try tensorBytes(source, name, tensor.shape), tensor.shape);
                in_layer += 1;
            }
            layers_loaded += 1;
        }
        return self;
    }

    pub fn deinit(self: *Vision, cb: *const ComputeBackend) void {
        for (&self.layers) |*layer| for (&layer.values) |t| cb.free(t);
        for (&self.weights.values) |t| cb.free(t);
    }
};

/// Temporaries of one encode, each freed as soon as the next stage holds
/// what it needs.
const Encode = struct {
    cb: *const ComputeBackend,
    geometry: Geometry,
    rows: u32,

    fn stage(self: Encode, request: ops.PatchTransformerStageRequest) !CT {
        var r = request;
        r.grid_x = self.geometry.grid_x;
        r.grid_y = self.geometry.grid_y;
        return (try self.cb.patchTransformerStage(&r)) orelse error.UnsupportedOperation;
    }

    fn linear(self: Encode, input: CT, weight: CT, bias: ?CT, rows: u32, in_width: u32, out_width: u32, activation: ops.Bf16LinearActivation) !CT {
        return (try self.cb.bf16Linear(&.{ .input = input, .weight = weight, .bias = bias, .rows = rows, .in_width = in_width, .out_width = out_width, .activation = activation })) orelse error.UnsupportedOperation;
    }

    /// One encoder layer: pre-norm attention and MLP, each with its layer
    /// scale. Consumes `hidden`.
    fn layer(self: Encode, hidden: CT, l: *const std.EnumArray(LayerWeight, CT)) !CT {
        const cb = self.cb;
        const rows = self.rows;
        var normalized = try self.stage(.{ .stage = .norm, .input = hidden, .second = l.get(.ln1), .third = l.get(.bias1), .rows = rows, .width = width, .epsilon = schema.eps });
        Profile.mark(cb, .vision_other);
        var q: ?CT = null;
        var k: ?CT = null;
        var v: ?CT = null;
        defer for ([_]?CT{ q, k, v }) |t| if (t) |x| cb.free(x);
        {
            defer cb.free(normalized);
            q = try self.linear(normalized, l.get(.q), l.get(.q_bias), rows, width, width, .none);
            k = try self.linear(normalized, l.get(.k), l.get(.k_bias), rows, width, width, .none);
            v = try self.linear(normalized, l.get(.v), l.get(.v_bias), rows, width, width, .none);
        }
        Profile.mark(cb, .vision_projections);
        const attended = try self.stage(.{ .stage = .attention, .input = q.?, .second = k.?, .third = v.?, .rows = rows, .width = width, .grid_rotary = true });
        Profile.mark(cb, .vision_attention);
        for ([_]*?CT{ &q, &k, &v }) |slot| {
            cb.free(slot.*.?);
            slot.* = null;
        }
        const update = blk: {
            defer cb.free(attended);
            break :blk try self.linear(attended, l.get(.out), l.get(.out_bias), rows, width, width, .none);
        };
        Profile.mark(cb, .vision_projections);
        const after_attention = blk: {
            defer cb.free(update);
            defer cb.free(hidden);
            break :blk try self.stage(.{ .stage = .residual, .input = hidden, .second = update, .third = l.get(.scale1), .rows = rows, .width = width });
        };
        errdefer cb.free(after_attention);
        normalized = try self.stage(.{ .stage = .norm, .input = after_attention, .second = l.get(.ln2), .third = l.get(.bias2), .rows = rows, .width = width, .epsilon = schema.eps });
        Profile.mark(cb, .vision_other);
        const wide = blk: {
            defer cb.free(normalized);
            break :blk try self.linear(normalized, l.get(.up), l.get(.up_bias), rows, width, inner, .gelu);
        };
        const down = blk: {
            defer cb.free(wide);
            break :blk try self.linear(wide, l.get(.down), l.get(.down_bias), rows, inner, width, .none);
        };
        Profile.mark(cb, .vision_projections);
        defer cb.free(down);
        defer cb.free(after_attention);
        defer Profile.mark(cb, .vision_other);
        return self.stage(.{ .stage = .residual, .input = after_attention, .second = down, .third = l.get(.scale2), .rows = rows, .width = width });
    }
};

/// The image's decoder input rows, BF16 `[geometry.mergedRows(), 2304]`,
/// from RGB bytes `[y, x, 3]`. The caller frees them on `cb`.
pub fn encode(cb: *const ComputeBackend, vision: *const Vision, rgb: []const u8, x: u32, y: u32) !CT {
    const geometry = try Geometry.fromRgb(rgb, x, y);
    const patch_rows = geometry.patchRows();
    const e: Encode = .{ .cb = cb, .geometry = geometry, .rows = patch_rows + 1 };
    Profile.start(cb);
    defer Profile.mark(cb, .vision_other);
    const pixels = (try cb.fromConstantBytes(rgb, .u8, &.{@intCast(rgb.len)})) orelse return error.UnsupportedTensorType;
    const patches = blk: {
        defer cb.free(pixels);
        break :blk try e.stage(.{ .stage = .patches, .input = pixels, .rows = patch_rows, .width = width, .image_x = x, .image_y = y });
    };
    const embedded = blk: {
        defer cb.free(patches);
        break :blk try e.linear(patches, vision.weights.get(.patch), null, patch_rows, schema.patch_features, width, .none);
    };
    const positioned = blk: {
        defer cb.free(embedded);
        break :blk try e.stage(.{ .stage = .positions, .input = embedded, .second = vision.weights.get(.pos), .third = vision.weights.get(.cls), .fourth = vision.weights.get(.cls_pos), .rows = e.rows, .width = width });
    };
    var hidden = blk: {
        defer cb.free(positioned);
        break :blk try e.stage(.{ .stage = .norm, .input = positioned, .second = vision.weights.get(.pre), .third = vision.weights.get(.pre_bias), .rows = e.rows, .width = width, .epsilon = schema.eps });
    };
    for (&vision.layers) |*l| hidden = try e.layer(hidden, l);
    const merged_rows = geometry.mergedRows();
    const merged = blk: {
        defer cb.free(hidden);
        break :blk try e.stage(.{ .stage = .merge, .input = hidden, .rows = e.rows, .width = width });
    };
    const wide = blk: {
        defer cb.free(merged);
        break :blk try e.linear(merged, vision.weights.get(.in), null, merged_rows, width * 4, inner, .gelu);
    };
    defer cb.free(wide);
    return e.linear(wide, vision.weights.get(.out), null, merged_rows, inner, schema.text_width, .none);
}

/// The plan key of `encodePlanned` for an `x` by `y` image.
pub fn planKey(x: u32, y: u32) u64 {
    const geometry = Geometry.fromDimensions(x, y);
    return plan_mod.key("inkling2-vision-ops", &.{ geometry.grid_x, geometry.grid_y, x, y });
}

/// `encode` through a recorded plan, one recording per grid shape, so a
/// backend with command frames or stream capture replays the tower. The
/// rows come back detached to `cb`; the caller frees them on `cb`.
pub fn encodePlanned(cb: *const ComputeBackend, plan: *plan_mod.PlanCompute, vision: *const Vision, rgb: []const u8, x: u32, y: u32) !CT {
    _ = try Geometry.fromRgb(rgb, x, y);
    var attempt: usize = 0;
    while (true) : (attempt += 1) {
        plan.begin(planKey(x, y));
        var forward = plan.backend();
        const failure: anyerror = blk: {
            const rows = encode(&forward, vision, rgb, x, y) catch |err| break :blk err;
            const raw = plan.detach(rows) catch |err| {
                forward.free(rows);
                break :blk err;
            };
            plan.end() catch |err| {
                cb.free(raw);
                break :blk err;
            };
            return raw;
        };
        plan.abandon();
        if (plan.takeFrameDeclined() and attempt < plan_mod.max_frame_retries) continue;
        switch (failure) {
            error.PlanDiverged => if (attempt != 0) return failure,
            else => return failure,
        }
    }
}
