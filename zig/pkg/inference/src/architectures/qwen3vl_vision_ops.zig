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

//! The Qwen 3.5 vision tower (LightOnOCR-3) as one ops forward: its blocks,
//! the post-norm and the patch merger, written against `ComputeBackend`
//! entries only, so it runs under plan execution on every backend. Fused
//! kernels come from the backend's plan rewrites, not from checks here.
//!
//! `weights` provides `weight(name)` and `linear(name, in_dim, out_dim)`
//! (the projector's request weight cache); `cfg` the tower geometry.

const std = @import("std");
const ops = @import("../ops/ops.zig");

const ComputeBackend = ops.ComputeBackend;
const CT = ops.CT;

/// Metal's chunk: pages above this many patches project and run their MLP in
/// row chunks of this size (`BackendTraits.projection_row_limit`), so the
/// up-projection and its activation hold one chunk rather than the page. A
/// backend without the limit (CUDA) runs whole pages, so its fused-block
/// rewrites match them.
pub const chunk_rows: usize = 16_384;

fn chunkRows(cb: *const ComputeBackend) usize {
    const limit = cb.traits().projection_row_limit;
    return if (limit == 0 or !cb.supportsCopyRows2D()) std.math.maxInt(usize) else limit;
}

pub const Input = struct {
    /// Positioned patch embeddings, `[rows, vision_hidden]`.
    hidden: CT,
    /// Two-axis vision rotary positions, `[2][rows]`.
    positions: []const u32,
    /// Patches of all images.
    rows: usize,
    /// Images of equal geometry packed in `rows`.
    images: usize,
    /// Merged tokens of all images (`rows / merge²`).
    merged_rows: usize,
};

/// The tower from positioned embeddings to the projected tokens
/// `[merged_rows, text_hidden]`.
pub fn forward(cb: *const ComputeBackend, allocator: std.mem.Allocator, weights: anytype, cfg: anytype, input: Input) !CT {
    var hidden = input.hidden;
    var owned = false;
    errdefer if (owned) cb.free(hidden);
    var name: [96]u8 = undefined;
    for (0..cfg.block_count) |layer| {
        try cb.checkExecutionControl();
        const next = try block(cb, allocator, weights, cfg, hidden, input, layer, &name);
        if (owned) cb.free(hidden);
        hidden = next;
        owned = true;
    }
    const normed = try cb.layerNorm(hidden, try weights.weight("v.post_ln.weight"), try weights.weight("v.post_ln.bias"), cfg.vision_hidden, cfg.layer_norm_eps);
    if (owned) cb.free(hidden);
    owned = false;
    defer cb.free(normed);
    const merged_hidden = cfg.vision_hidden * cfg.spatial_merge * cfg.spatial_merge;
    const merged = try cb.reshape2D(allocator, normed, input.rows, cfg.vision_hidden, input.merged_rows, merged_hidden);
    defer cb.free(merged);
    const first = try linearRows(cb, merged, try weights.linear("mm.0.weight", merged_hidden, merged_hidden), try weights.weight("mm.0.bias"), input.merged_rows, merged_hidden, merged_hidden);
    defer cb.free(first);
    // The merger keeps its exact-erf GELU whatever the blocks use.
    const activated = (try cb.geluExact(first)) orelse try cb.gelu(first);
    defer cb.free(activated);
    return linearRows(cb, activated, try weights.linear("mm.2.weight", merged_hidden, cfg.text_hidden), try weights.weight("mm.2.bias"), input.merged_rows, merged_hidden, cfg.text_hidden);
}

fn blockName(buffer: []u8, layer: usize, part: []const u8) ![]const u8 {
    return std.fmt.bufPrint(buffer, "v.blk.{d}.{s}", .{ layer, part });
}

fn block(cb: *const ComputeBackend, allocator: std.mem.Allocator, weights: anytype, cfg: anytype, x: CT, input: Input, layer: usize, name: []u8) !CT {
    const hidden_size: usize = cfg.vision_hidden;
    const rows = input.rows;
    const head_dim = hidden_size / cfg.head_count;
    const eps: f32 = cfg.layer_norm_eps;
    const normed = try cb.layerNorm(x, try weights.weight(try blockName(name, layer, "ln1.weight")), try weights.weight(try blockName(name, layer, "ln1.bias")), hidden_size, eps);
    const qkv = qkv: {
        defer cb.free(normed);
        break :qkv try linearRows(cb, normed, try weights.linear(try blockName(name, layer, "attn_qkv.weight"), hidden_size, 3 * hidden_size), try weights.weight(try blockName(name, layer, "attn_qkv.bias")), rows, hidden_size, 3 * hidden_size);
    };
    const planes = planes: {
        defer cb.free(qkv);
        if (try cb.splitRotaryQkv(qkv, rows, hidden_size, head_dim, cfg.rope_theta, input.positions)) |rotated| break :planes rotated;
        // One three-plane split where the backend has it; slices otherwise
        // (its generic split goes through the host).
        const split: ops.SplitLastDim3Result = if (cb.vtable.splitLastDim3 != null)
            try cb.splitLastDim3(allocator, qkv, rows, hidden_size)
        else sliced: {
            const first = try cb.sliceLastDim(qkv, 0, hidden_size);
            errdefer cb.free(first);
            const second = try cb.sliceLastDim(qkv, hidden_size, 2 * hidden_size);
            errdefer cb.free(second);
            break :sliced .{ .first = first, .second = second, .third = try cb.sliceLastDim(qkv, 2 * hidden_size, 3 * hidden_size) };
        };
        const q_plane = split.first;
        defer cb.free(q_plane);
        const k_plane = split.second;
        defer cb.free(k_plane);
        const v_plane = split.third;
        errdefer cb.free(v_plane);
        const q = (try cb.visionRope(q_plane, rows, head_dim, cfg.rope_theta, input.positions)) orelse return error.UnsupportedVisionRopeBackend;
        errdefer cb.free(q);
        const k = (try cb.visionRope(k_plane, rows, head_dim, cfg.rope_theta, input.positions)) orelse return error.UnsupportedVisionRopeBackend;
        break :planes ops.SplitLastDim3Result{ .first = q, .second = k, .third = v_plane };
    };
    const attended = attended: {
        defer cb.free(planes.first);
        defer cb.free(planes.second);
        defer cb.free(planes.third);
        break :attended try cb.scaledDotProductAttentionQwen3VlVision(planes.first, planes.second, planes.third, input.images, rows / input.images, cfg.head_count, head_dim);
    };
    const projected = projected: {
        defer cb.free(attended);
        break :projected try linearRows(cb, attended, try weights.linear(try blockName(name, layer, "attn_out.weight"), hidden_size, hidden_size), try weights.weight(try blockName(name, layer, "attn_out.bias")), rows, hidden_size, hidden_size);
    };
    const residual = residual: {
        defer cb.free(projected);
        break :residual try cb.add(x, projected);
    };
    defer cb.free(residual);
    if (rows > chunkRows(cb)) return mlpChunked(cb, allocator, weights, cfg, residual, rows, layer, name);
    return mlp(cb, weights, cfg, residual, rows, layer, name);
}

/// `residual + down(act(up(layerNorm(residual))))`.
fn mlp(cb: *const ComputeBackend, weights: anytype, cfg: anytype, residual: CT, rows: usize, layer: usize, name: []u8) !CT {
    const hidden_size: usize = cfg.vision_hidden;
    const intermediate: usize = cfg.intermediate;
    const normed = try cb.layerNorm(residual, try weights.weight(try blockName(name, layer, "ln2.weight")), try weights.weight(try blockName(name, layer, "ln2.bias")), hidden_size, cfg.layer_norm_eps);
    const up = up: {
        defer cb.free(normed);
        break :up try linearRows(cb, normed, try weights.linear(try blockName(name, layer, "ffn_up.weight"), hidden_size, intermediate), try weights.weight(try blockName(name, layer, "ffn_up.bias")), rows, hidden_size, intermediate);
    };
    const activated = activated: {
        defer cb.free(up);
        // The checkpoint's blocks use tanh GELU (`hidden_act`).
        if (cfg.block_gelu_tanh) break :activated try cb.gelu(up);
        break :activated (try cb.geluExact(up)) orelse try cb.gelu(up);
    };
    const down = down: {
        defer cb.free(activated);
        break :down try linearRows(cb, activated, try weights.linear(try blockName(name, layer, "ffn_down.weight"), intermediate, hidden_size), try weights.weight(try blockName(name, layer, "ffn_down.bias")), rows, intermediate, hidden_size);
    };
    defer cb.free(down);
    return cb.add(residual, down);
}

fn mlpChunked(cb: *const ComputeBackend, allocator: std.mem.Allocator, weights: anytype, cfg: anytype, residual: CT, rows: usize, layer: usize, name: []u8) !CT {
    const hidden_size: usize = cfg.vision_hidden;
    const output = (try cb.allocUninitF32Shape(&.{ @intCast(rows), @intCast(hidden_size) })) orelse return error.UnsupportedResidentQwenVision;
    errdefer cb.free(output);
    const chunk = chunkRows(cb);
    var start: usize = 0;
    while (start < rows) : (start += chunk) {
        const count = @min(chunk, rows - start);
        const part = try cb.sliceRows2D(allocator, residual, start, count, hidden_size);
        defer cb.free(part);
        const sum = try mlp(cb, weights, cfg, part, count, layer, name);
        defer cb.free(sum);
        if (!try cb.copyRows2D(allocator, output, start, sum, 0, count, hidden_size)) return error.UnsupportedResidentQwenVision;
    }
    return output;
}

/// A biased projection; above `chunk_rows` rows, in chunks of that many.
fn linearRows(cb: *const ComputeBackend, input: CT, weight: CT, bias: CT, rows: usize, depth: usize, columns: usize) !CT {
    const chunk = chunkRows(cb);
    if (rows <= chunk) return cb.linear(input, weight, bias, rows, depth, columns);
    const output = (try cb.allocUninitF32Shape(&.{ @intCast(rows), @intCast(columns) })) orelse return error.UnsupportedResidentQwenVision;
    errdefer cb.free(output);
    var start: usize = 0;
    while (start < rows) : (start += chunk) {
        const count = @min(chunk, rows - start);
        const part = try cb.sliceRows2D(std.heap.page_allocator, input, start, count, depth);
        defer cb.free(part);
        const projected = try cb.linear(part, weight, bias, count, depth, columns);
        defer cb.free(projected);
        if (!try cb.copyRows2D(std.heap.page_allocator, output, start, projected, 0, count, columns)) return error.UnsupportedResidentQwenVision;
    }
    return output;
}
