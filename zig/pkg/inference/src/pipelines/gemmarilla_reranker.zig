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

//! A contextual correction to the listwise span ranker. The head's final
//! layer norm supplies all features in a single encoder and span pass.
const std = @import("std");
const candidates = @import("gemmarilla_candidates.zig");
const ops = @import("../ops/ops.zig");
const plans = @import("../plan/root.zig");
const safe = @import("../models/safetensors.zig");
const digest = @import("../models/memorilla.zig").digest;
const A = std.mem.Allocator;
const CB = ops.ComputeBackend;
const CT = ops.CT;

pub const units = 32;
pub const filename = "reranker.safetensors";
pub const max_bytes = 256 * 1024;

pub const Weights = struct {
    width: usize,
    input: []const f32,
    bias: []const f32,
    output: []const f32,

    fn read(a: A, reader: *const safe.MMapReader, key: []const u8, shape: []const i64) ![]const f32 {
        var t = try reader.readTensor(key);
        defer t.deinit();
        if (t.dtype != .f32 or !std.mem.eql(i64, t.shape, shape)) return error.InvalidSpanReranker;
        const values = try a.alloc(f32, t.data.len / 4);
        @memcpy(std.mem.sliceAsBytes(values), t.data);
        for (values) |v| if (!std.math.isFinite(v)) return error.InvalidSpanReranker;
        return values;
    }

    /// All tensor slices are owned by the bundle arena.
    pub fn parse(a: A, bytes: []const u8, hash: []const u8, hidden: usize) !Weights {
        return parseWidth(a, bytes, hash, hidden * 3);
    }

    pub fn parseWidth(a: A, bytes: []const u8, hash: []const u8, width: usize) !Weights {
        if (bytes.len > max_bytes or !std.mem.eql(u8, &digest(bytes), hash)) return error.BadSpanRerankerDigest;
        var reader = try safe.MMapReader.fromBorrowedBytesLimited(a, bytes, 4096);
        defer reader.deinit();
        try safe.validateReader(a, &reader);
        if (reader.header.tensors.count() != 3) return error.InvalidSpanReranker;
        return .{
            .width = width,
            .input = try read(a, &reader, "input.weight", &.{ units, @intCast(width) }),
            .bias = try read(a, &reader, "input.bias", &.{units}),
            .output = try read(a, &reader, "output.weight", &.{ 1, units }),
        };
    }
};

/// Concatenated document token indices are inclusive. Row zero is null.
/// Keep the order used by the linear objective, including both passages.
pub fn poolInputs(dest: []f32, hidden: usize, states: []const f32, pool: candidates.Pool) !void {
    if (hidden == 0 or states.len % hidden != 0 or dest.len != (pool.docs[0].len + pool.docs[1].len) * 3 * hidden) return error.InvalidMemorillaStates;
    var at: usize = 0;
    for (pool.docs) |doc| {
        for (doc) |p| {
            const b = p.best;
            if (b.start > b.end or b.end >= states.len / hidden -| 1 or b.end - b.start >= 30) return error.InvalidMemorillaStates;
            const first = (1 + b.start) * hidden;
            const last = (1 + b.end) * hidden;
            const row = dest[at..][0 .. 3 * hidden];
            @memcpy(row[0..hidden], states[first..][0..hidden]);
            @memcpy(row[hidden..][0..hidden], states[last..][0..hidden]);
            const mean = row[2 * hidden ..];
            @memset(mean, 0);
            for (b.start..b.end + 1) |i| {
                for (mean, states[(1 + i) * hidden ..][0..hidden]) |*m, x| m.* += x;
            }
            const scale = 1 / @as(f32, @floatFromInt(b.end + 1 - b.start));
            for (mean) |*m| m.* *= scale;
            at += 3 * hidden;
        }
    }
    for (dest) |x| if (!std.math.isFinite(x)) return error.InvalidMemorillaStates;
}

pub const Network = struct {
    cb: *const CB,
    width: usize,
    input: CT,
    bias: CT,
    output: CT,

    pub fn init(cb: *const CB, w: Weights) !Network {
        const input = try cb.fromFloat32Shape(w.input, &.{ units, @intCast(w.width) });
        errdefer cb.free(input);
        const bias = try cb.fromFloat32Shape(w.bias, &.{units});
        errdefer cb.free(bias);
        return .{ .cb = cb, .width = w.width, .input = input, .bias = bias, .output = try cb.fromFloat32Shape(w.output, &.{ 1, units }) };
    }

    pub fn deinit(self: Network) void {
        self.cb.free(self.input);
        self.cb.free(self.bias);
        self.cb.free(self.output);
    }

    pub fn activate(self: Network, x: CT, rows: usize) !CT {
        const z = try self.cb.linear(x, self.input, self.bias, rows, self.width, units);
        defer self.cb.free(z);
        return self.cb.tanh_act(z);
    }

    pub fn predict(self: Network, a: A, activation: CT, rows: usize) ![]f32 {
        const logits = try self.cb.linearNoBias(activation, self.output, rows, units, 1);
        defer self.cb.free(logits);
        const data = try self.cb.toFloat32(logits, a);
        errdefer a.free(data);
        if (data.len != rows) return error.InvalidSpanReranker;
        for (data) |v| if (!std.math.isFinite(v)) return error.InvalidSpanReranker;
        return data;
    }

    /// Return a request-owned pool. Preserve original order, ranks and raw
    /// scores so oracle evaluation remains independent of learned corrections.
    pub fn rerank(self: Network, cache: *plans.Cache, a: A, states: []const f32, pool: candidates.Pool) !candidates.Pool {
        const rows = pool.docs[0].len + pool.docs[1].len;
        if (rows == 0) return pool;
        const inputs = try a.alloc(f32, rows * self.width);
        defer a.free(inputs);
        try poolInputs(inputs, self.width / 3, states, pool);
        const deltas = try self.forward(cache, a, inputs);
        defer a.free(deltas);
        var result = pool;
        var i: usize = 0;
        for (pool.docs, &result.docs) |doc, *out| {
            const items = try a.dupe(candidates.Proposal, doc);
            for (items) |*item| {
                const base = item.rerank_score orelse return error.InvalidSpanReranker;
                item.rerank_score = base + deltas[i];
                i += 1;
            }
            out.* = items;
        }
        return result;
    }

    pub fn forward(self: Network, cache: *plans.Cache, a: A, inputs: []const f32) ![]f32 {
        if (inputs.len == 0 or inputs.len % self.width != 0) return error.InvalidSpanReranker;
        const Forward = struct {
            network: Network,
            allocator: A,
            features: []const f32,

            pub fn run(f: @This(), cb: *const CB) ![]f32 {
                const plan = plans.PlanCompute.fromBackend(cb).?;
                var net = f.network;
                net.cb = cb;
                net.input = try plan.adopt(net.input);
                defer cb.free(net.input);
                net.bias = try plan.adopt(net.bias);
                defer cb.free(net.bias);
                net.output = try plan.adopt(net.output);
                defer cb.free(net.output);
                const rows = f.features.len / net.width;
                const x = try cb.fromFloat32Shape(f.features, &.{ @intCast(rows), @intCast(net.width) });
                defer cb.free(x);
                const act = try net.activate(x, rows);
                defer cb.free(act);
                return net.predict(f.allocator, act, rows);
            }

            pub fn discard(f: @This(), result: []f32) void {
                f.allocator.free(result);
            }
        };
        const key = plans.key("gemma-span-scorer", &.{ inputs.len, self.width });
        const f = Forward{ .network = self, .allocator = a, .features = inputs };
        return try plans.runOnce(a, self.cb.*, cache, key, .hidden, Forward, f) orelse error.PlanUnsupportedOp;
    }
};
