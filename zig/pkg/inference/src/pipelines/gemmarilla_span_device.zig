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

//! Resident F32 span transformer. Document offsets and segment positions
//! follow the PyTorch SpanHead layout. Attention includes the learned null row.
const std = @import("std");
const span = @import("memorilla_span.zig");
const ops = @import("../ops/ops.zig");
const CB = ops.ComputeBackend;
const CT = ops.CT;
const A = std.mem.Allocator;

const plans = @import("../plan/root.zig");
const Pair = struct {
    weight: CT,
    bias: CT,
    fn linear(self: Pair, cb: *const CB, x: CT, rows: usize, width: usize, out: usize) !CT {
        if (cb.kind() == .graph) return cb.linear(x, self.weight, self.bias, rows, width, out);
        const plan = plans.PlanCompute.fromBackend(cb).?;
        const w = try plan.adopt(self.weight);
        defer cb.free(w);
        const b = try plan.adopt(self.bias);
        defer cb.free(b);
        return cb.linear(x, w, b, rows, width, out);
    }
    fn norm(self: Pair, cb: *const CB, x: CT, width: usize) !CT {
        if (cb.kind() == .graph) return cb.layerNorm(x, self.weight, self.bias, width, 1e-5);
        const plan = plans.PlanCompute.fromBackend(cb).?;
        const w = try plan.adopt(self.weight);
        defer cb.free(w);
        const b = try plan.adopt(self.bias);
        defer cb.free(b);
        return cb.layerNorm(x, w, b, width, 1e-5);
    }
};

const Layer = struct {
    norm1: Pair,
    norm2: Pair,
    qkv: [3]Pair,
    out: Pair,
    up: Pair,
    down: Pair,
};

pub const DeviceHead = struct {
    cb: *const CB,
    allocator: A,
    owned: std.ArrayList(CT) = .empty,
    project: Pair = undefined,
    projected_norm: Pair = undefined,
    null_row: CT = undefined,
    layers: []Layer,
    norm: Pair = undefined,
    logits: Pair = undefined,

    fn tensor(self: *DeviceHead, data: []const f32, shape: []const i32) !CT {
        const value = try self.cb.fromFloat32Shape(data, shape);
        errdefer self.cb.free(value);
        try self.owned.append(self.allocator, value);
        return value;
    }

    fn pair(self: *DeviceHead, w: []const f32, b: []const f32) !Pair {
        const n: i32 = @intCast(b.len);
        const weight = if (w.len == b.len) try self.tensor(w, &.{n}) else try self.tensor(w, &.{ n, @intCast(w.len / b.len) });
        return .{ .weight = weight, .bias = try self.tensor(b, &.{n}) };
    }

    pub fn init(a: A, cb: *const CB, head: *const span.Head) !DeviceHead {
        var self = DeviceHead{ .cb = cb, .allocator = a, .layers = try a.alloc(Layer, head.blocks.len) };
        errdefer self.deinit();
        const h = head.hidden;
        self.project = try self.pair(head.project_w, head.project_b);
        self.projected_norm = try self.pair(head.project_ln_w, head.project_ln_b);
        self.null_row = try self.tensor(head.null_row, &.{ 1, @intCast(h) });
        for (head.blocks, self.layers) |b, *l| {
            l.norm1 = try self.pair(b.n1_w, b.n1_b);
            l.norm2 = try self.pair(b.n2_w, b.n2_b);
            for (&l.qkv, 0..) |*p, i| p.* = try self.pair(b.in_w[i * h * h ..][0 .. h * h], b.in_b[i * h ..][0..h]);
            l.out = try self.pair(b.out_w, b.out_b);
            l.up = try self.pair(b.l1_w, b.l1_b);
            l.down = try self.pair(b.l2_w, b.l2_b);
        }
        self.norm = try self.pair(head.norm_w, head.norm_b);
        self.logits = try self.pair(head.out_w, head.out_b);
        return self;
    }

    pub fn deinit(self: *DeviceHead) void {
        for (self.owned.items) |item| self.cb.free(item);
        self.owned.deinit(self.allocator);
        self.allocator.free(self.layers);
        self.* = undefined;
    }

    pub fn forward(self: *const DeviceHead, cache: *plans.Cache, a: A, head: *const span.Head, features: []const f32, counts: []const usize) !span.Logits {
        return self.forwardWithContext(cache, a, head, features, counts, false);
    }

    const Forward = struct {
        device: *const DeviceHead,
        allocator: A,
        head: *const span.Head,
        features: []const f32,
        counts: []const usize,
        retain: bool,
        pub fn run(f: @This(), backend: *const CB) !span.Logits {
            return f.device.forwardOps(backend, f.allocator, f.head, f.features, f.counts, f.retain);
        }
        pub fn discard(_: @This(), result: span.Logits) void {
            var logits = result;
            logits.deinit();
        }
    };

    pub fn forwardWithContext(self: *const DeviceHead, cache: *plans.Cache, a: A, head: *const span.Head, features: []const f32, counts: []const usize, retain: bool) !span.Logits {
        const f = Forward{ .device = self, .allocator = a, .head = head, .features = features, .counts = counts, .retain = retain };
        const key = plans.key("gemma-span", &.{ features.len, counts.len, head.width, head.hidden, head.heads, self.layers.len, @intFromBool(retain) });
        return try plans.runOnce(a, self.cb.*, cache, key, .hidden, Forward, f) orelse error.PlanUnsupportedOp;
    }

    /// Return the final normalized states on the backing device for readout tuning.
    pub fn states(self: *const DeviceHead, cache: *plans.Cache, a: A, head: *const span.Head, features: []const f32, counts: []const usize) !CT {
        const States = struct {
            pub fn run(f: Forward, backend: *const CB) !CT {
                return f.device.statesOps(backend, f.allocator, f.head, f.features, f.counts);
            }
        };
        const f = Forward{ .device = self, .allocator = a, .head = head, .features = features, .counts = counts, .retain = false };
        const key = plans.key("gemma-span-states", &.{ features.len, counts.len, head.width, head.hidden, head.heads, self.layers.len });
        return try plans.runDetached(a, self.cb.*, cache, key, .hidden, States, f) orelse error.PlanUnsupportedOp;
    }

    fn statesOps(self: *const DeviceHead, cb: *const CB, a: A, head: *const span.Head, features: []const f32, counts: []const usize) !CT {
        var rows: usize = 0;
        for (counts) |n| rows = try std.math.add(usize, rows, n);
        if (rows == 0 or rows > 1024 or features.len != rows * head.width or counts.len > head.max_documents) return error.InvalidMemorillaStates;
        const h = head.hidden;
        const n = rows + 1;
        const positions = try a.alloc(f32, n * h);
        defer a.free(positions);
        @memcpy(positions[0..h], head.position[0..h]);
        var cursor: usize = 1;
        for (counts, 0..) |count, index| {
            const segment = head.segment[index * h ..][0..h];
            for (0..count) |_| {
                const position = head.position[@min(cursor, head.max_positions) * h ..][0..h];
                for (positions[cursor * h ..][0..h], position, segment) |*v, p, s| v.* = p + s;
                cursor += 1;
            }
        }
        const f = try cb.fromFloat32Shape(features, &.{ @intCast(rows), @intCast(head.width) });
        defer cb.free(f);
        const offsets = try cb.fromFloat32Shape(positions, &.{ @intCast(n), @intCast(h) });
        defer cb.free(offsets);
        return self.contextualize(cb, a, head, f, offsets, rows);
    }

    /// The trainer differentiates this same forward with trainable offsets.
    pub fn contextualize(self: *const DeviceHead, cb: *const CB, a: A, head: *const span.Head, f: CT, offsets: CT, rows: usize) !CT {
        const h = head.hidden;
        const n = rows + 1;
        const projection = try self.project.linear(cb, f, rows, head.width, h);
        defer cb.free(projection);
        const normalized = try self.projected_norm.norm(cb, projection, h);
        defer cb.free(normalized);
        const concat = if (cb.kind() == .graph)
            try cb.primConcatPrim(self.null_row, normalized, 0, &.{ 1, @intCast(h) }, &.{ @intCast(rows), @intCast(h) })
        else blk: {
            const null_row = try plans.PlanCompute.fromBackend(cb).?.adopt(self.null_row);
            defer cb.free(null_row);
            break :blk try cb.concatRows2D(a, null_row, normalized, 1, rows, h);
        };
        defer cb.free(concat);
        var x = try cb.add(concat, offsets);
        defer cb.free(x);
        // All rows are visible, including null. The unpadded training graph
        // needs no integer mask operand. Keep the serving kernel unchanged.
        const mask = if (cb.kind() == .graph) null else try a.alloc(i64, n);
        defer if (mask) |m| a.free(m);
        if (mask) |m| @memset(m, 1);
        for (self.layers) |l| {
            const z = try l.norm1.norm(cb, x, h);
            defer cb.free(z);
            const q = try l.qkv[0].linear(cb, z, n, h, h);
            defer cb.free(q);
            const k = try l.qkv[1].linear(cb, z, n, h, h);
            defer cb.free(k);
            const v = try l.qkv[2].linear(cb, z, n, h, h);
            defer cb.free(v);
            const attn = try cb.crossAttention(q, k, v, mask, 1, n, n, head.heads, h / head.heads);
            defer cb.free(attn);
            const out = try l.out.linear(cb, attn, n, h, h);
            defer cb.free(out);
            const residual = try cb.add(x, out);
            defer cb.free(residual);
            const z2 = try l.norm2.norm(cb, residual, h);
            defer cb.free(z2);
            const up = try l.up.linear(cb, z2, n, h, 4 * h);
            defer cb.free(up);
            const act = (try cb.geluExact(up)) orelse return error.UnsupportedMemorillaBackend;
            defer cb.free(act);
            const down = try l.down.linear(cb, act, n, 4 * h, h);
            defer cb.free(down);
            const next = try cb.add(residual, down);
            cb.free(x);
            x = next;
        }
        return self.norm.norm(cb, x, h);
    }

    pub fn classify(self: *const DeviceHead, cb: *const CB, norm: CT, rows: usize, hidden: usize) !CT {
        return self.logits.linear(cb, norm, rows, hidden, 2);
    }

    fn forwardOps(self: *const DeviceHead, cb: *const CB, a: A, head: *const span.Head, features: []const f32, counts: []const usize, retain: bool) !span.Logits {
        const norm = try self.statesOps(cb, a, head, features, counts);
        const h = head.hidden;
        const n = features.len / head.width + 1;
        defer cb.free(norm);
        const logits = try self.classify(cb, norm, n, h);
        defer cb.free(logits);
        const data = try cb.toFloat32(logits, a);
        defer a.free(data);
        var result = try span.Logits.fromInterleaved(a, data, n);
        errdefer result.deinit();
        if (retain) result.context = try cb.toFloat32(norm, a);
        return result;
    }
};
