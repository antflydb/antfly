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

//! Shared F32 gated-delta state update. Native adapters retain their existing
//! control preparation and scalar key-reduction order.
const std = @import("std");
const builtin = @import("builtin");
const Params = @import("ml").graph.node.GatedDeltaAttrs;

// Each SIMD lane owns one value column and reduces keys in scalar order.
inline fn columns(comptime lanes: usize, stride: usize, col: usize, state: []f32, key: []const f32, query: []const f32, value: []const f32, output: []f32, decay: f32, beta: f32) void {
    const V = @Vector(lanes, f32);
    var memory: V = @splat(0);
    for (key, 0..) |k, row| {
        const offset = row * stride + col;
        const old: V = state[offset..][0..lanes].*;
        const decayed = old * @as(V, @splat(decay));
        state[offset..][0..lanes].* = decayed;
        memory += decayed * @as(V, @splat(k));
    }
    const v: V = value[col..][0..lanes].*;
    const delta = (v - memory) * @as(V, @splat(beta));
    var out: V = @splat(0);
    for (key, query, 0..) |k, q, row| {
        const offset = row * stride + col;
        const decayed: V = state[offset..][0..lanes].*;
        const updated = decayed + @as(V, @splat(k)) * delta;
        state[offset..][0..lanes].* = updated;
        out += updated * @as(V, @splat(q));
    }
    output[col..][0..lanes].* = out;
}

pub fn head(state: []f32, key: []const f32, query: []const f32, value: []const f32, output: []f32, decay: f32, beta: f32) void {
    if (builtin.os.tag == .linux and builtin.cpu.arch == .aarch64 and value.len == 128 and key.len == 128) {
        for (0..4) |i| columns(32, 128, i * 32, state, key, query, value, output, decay, beta);
        return;
    }
    var col: usize = 0;
    while (col + 8 <= value.len) : (col += 8) {
        columns(8, value.len, col, state, key, query, value, output, decay, beta);
    }
    while (col < value.len) : (col += 1) {
        var memory: f32 = 0;
        for (key, 0..) |k, row| {
            const offset = row * value.len + col;
            state[offset] *= decay;
            memory += state[offset] * k;
        }
        const delta = (value[col] - memory) * beta;
        var out: f32 = 0;
        for (key, query, 0..) |k, q, row| {
            const offset = row * value.len + col;
            state[offset] += k * delta;
            out += state[offset] * q;
        }
        output[col] = out;
    }
}

/// Four-tap channel-major weights and rolling input for one 128-channel head.
pub const CausalFourTap128 = struct {
    weights: [4][128]f32,
    history: [4][128]f32,

    pub fn init(self: *@This(), weight: []const f32, prior: ?[]const f32) void {
        for (0..128) |c| {
            for (0..4) |tap| {
                self.weights[tap][c] = weight[4 * c + tap];
                self.history[tap][c] = if (prior) |h| h[4 * c + tap] else 0;
            }
        }
    }

    pub fn step(self: *@This(), row: usize, input: *const [128]f32, result: *[128]f32) void {
        self.history[row % 4] = input.*;
        const Vec = @Vector(4, f32);
        for (0..128 / 4) |i| {
            const c = i * 4;
            var sum: Vec = @splat(0);
            inline for (0..4) |tap| {
                const x: Vec = self.history[(row + tap + 1) % 4][c..][0..4].*;
                const w: Vec = self.weights[tap][c..][0..4].*;
                sum += x * w;
            }
            result[c..][0..4].* = sum;
        }
        @import("../backends/activations.zig").silu(result);
    }
};

/// Packed token-major Q/K/V with precomputed sigmoid beta and decay.
/// The returned prefix is independent of previous calls or graph executions.
pub fn fullPrefix(a: std.mem.Allocator, mixed: []const f32, beta: []const f32, decay: []const f32, p: Params) ![]f32 {
    if (p.rows == 0 or p.key_heads == 0 or p.value_heads == 0 or p.value_heads % p.key_heads != 0 or p.key_dim == 0 or p.key_dim > 512 or p.value_dim == 0) return error.InvalidInputShape;
    const key_width = try std.math.mul(usize, p.key_heads, p.key_dim);
    const value_width = try std.math.mul(usize, p.value_heads, p.value_dim);
    const channels = try std.math.add(usize, try std.math.mul(usize, key_width, 2), value_width);
    if (mixed.len != try std.math.mul(usize, p.rows, channels) or beta.len != try std.math.mul(usize, p.rows, p.value_heads) or decay.len != beta.len) return error.InvalidInputShape;
    const state_width = try std.math.mul(usize, p.key_dim, p.value_dim);
    const matrix = try a.alloc(f32, try std.math.mul(usize, p.value_heads, state_width));
    defer a.free(matrix);
    @memset(matrix, 0);
    const output = try a.alloc(f32, try std.math.mul(usize, p.rows, value_width));
    var q_storage: [512]f32 = undefined;
    var k_storage: [512]f32 = undefined;
    const q = q_storage[0..p.key_dim];
    const k = k_storage[0..p.key_dim];
    for (0..p.value_heads) |h| {
        const kh = h / (p.value_heads / p.key_heads);
        for (0..p.rows) |t| {
            const row = mixed[t * channels ..][0..channels];
            const qs = row[kh * p.key_dim ..][0..p.key_dim];
            const ks = row[key_width + kh * p.key_dim ..][0..p.key_dim];
            var q_sum: f32 = 0;
            var k_sum: f32 = 0;
            for (qs, ks) |x, y| {
                q_sum += x * x;
                k_sum += y * y;
            }
            const qi = 1 / @sqrt(q_sum + 1e-6);
            const ki = 1 / @sqrt(k_sum + 1e-6);
            for (qs, ks, q, k) |x, y, *qx, *kx| {
                qx.* = (x * qi) * (1 / @sqrt(@as(f32, @floatFromInt(p.key_dim))));
                kx.* = y * ki;
            }
            head(matrix[h * state_width ..][0..state_width], k, q, row[2 * key_width + h * p.value_dim ..][0..p.value_dim], output[t * value_width + h * p.value_dim ..][0..p.value_dim], decay[t * p.value_heads + h], beta[t * p.value_heads + h]);
        }
    }
    return output;
}

test "gated delta SIMD matches scalar state and output across continuation" {
    for ([_]usize{ 127, 128, 129 }) |width| {
        var actual: [128 * 129]f32 = undefined;
        var expected: [128 * 129]f32 = undefined;
        var key: [128]f32 = undefined;
        var query: [128]f32 = undefined;
        var value: [129]f32 = undefined;
        var output: [129]f32 = undefined;
        var prng = std.Random.DefaultPrng.init(42);
        const random = prng.random();
        for (actual[0 .. 128 * width]) |*x| x.* = random.float(f32) - 0.5;
        @memcpy(expected[0 .. 128 * width], actual[0 .. 128 * width]);
        for (0..4) |_| {
            for (&key, &query) |*k, *q| {
                k.* = random.float(f32) * 0.1;
                q.* = random.float(f32) * 0.1;
            }
            for (value[0..width]) |*x| x.* = random.float(f32);
            head(actual[0 .. 128 * width], &key, &query, value[0..width], output[0..width], 0.93, 0.4);
            for (0..width) |col| {
                var memory: f32 = 0;
                for (key, 0..) |k, row| {
                    expected[row * width + col] *= 0.93;
                    memory += expected[row * width + col] * k;
                }
                const delta = (value[col] - memory) * 0.4;
                var out: f32 = 0;
                for (key, query, 0..) |k, q, row| {
                    const x = &expected[row * width + col];
                    x.* += k * delta;
                    out += x.* * q;
                }
                try std.testing.expectEqual(out, output[col]);
            }
            try std.testing.expectEqualSlices(f32, expected[0 .. 128 * width], actual[0 .. 128 * width]);
        }
    }
}
