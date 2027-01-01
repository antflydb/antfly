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

//! Fixed-size F32 projection adapter. The base is still verified by Reader.identify.
//! Only the two projection tensors can be replaced. No offsets or shapes come from disk.
const std = @import("std");
const digest = @import("memorilla.zig").digest;

pub const input = 768;
pub const output = 2560;
pub const slots = 16;
pub const weights = input * output;
pub const weight_name = "memory_projection.weight";
pub const bias_name = "memory_projection.bias";
const magic = "antfly.gemmarilla.projection.v1\n";
const header = magic.len + 128;
pub const size = header + 4 * (weights + output);

pub fn encode(a: std.mem.Allocator, base: [64]u8, w: []const f32, b: []const f32) ![]u8 {
    if (w.len != weights or b.len != output) return error.InvalidProjection;
    const bytes = try a.alloc(u8, size);
    errdefer a.free(bytes);
    @memcpy(bytes[0..magic.len], magic);
    @memcpy(bytes[magic.len..][0..64], &base);
    var offset: usize = header;
    for ([_][]const f32{ w, b }) |values| {
        for (values) |v| {
            if (!std.math.isFinite(v)) return error.NonfiniteProjection;
            std.mem.writeInt(u32, bytes[offset..][0..4], @bitCast(v), .little);
            offset += 4;
        }
    }
    @memcpy(bytes[header - 64 .. header], &digest(bytes[header..]));
    return bytes;
}

pub const Adapter = struct {
    payload: []const u8,

    pub fn parse(bytes: []const u8, base: [64]u8) !Adapter {
        if (bytes.len != size or !std.mem.startsWith(u8, bytes, magic)) return error.InvalidProjection;
        if (!std.mem.eql(u8, bytes[magic.len..][0..64], &base)) return error.ProjectionBaseMismatch;
        if (!std.mem.eql(u8, bytes[header - 64 .. header], &digest(bytes[header..]))) return error.ProjectionDigestMismatch;
        return .{ .payload = bytes[header..] };
    }

    pub fn apply(self: Adapter, name: []const u8, values: []f32) !void {
        const start: usize = if (std.mem.eql(u8, name, weight_name)) 0 else if (std.mem.eql(u8, name, bias_name)) weights else return;
        if (values.len != (if (start == 0) @as(usize, weights) else output)) return error.InvalidProjection;
        for (values, 0..) |*v, i| {
            v.* = @bitCast(std.mem.readInt(u32, self.payload[4 * (start + i) ..][0..4], .little));
            if (!std.math.isFinite(v.*)) return error.NonfiniteProjection;
        }
    }
};

test "Gemmarilla projection is bound to its base and only replaces the two finite tensors" {
    try @import("../architectures/built.zig").skipUnless(.gpt);
    const a = std.testing.allocator;
    const w = try a.alloc(f32, weights);
    defer a.free(w);
    @memset(w, 0);
    w[weights - 1] = 0.125;
    var b: [output]f32 = @splat(-0.25);
    const base = digest("base");
    const bytes = try encode(a, base, w, &b);
    defer a.free(bytes);
    const adapter = try Adapter.parse(bytes, base);
    @memset(w, 0);
    @memset(&b, 0);
    try adapter.apply("layer_norm.bias", &b);
    try std.testing.expectEqual(0, b[0]);
    try adapter.apply(bias_name, &b);
    try adapter.apply(weight_name, w);
    try std.testing.expectEqual(-0.25, b[0]);
    try std.testing.expectEqual(0.125, w[weights - 1]);
    try std.testing.expectError(error.InvalidProjection, adapter.apply(weight_name, &b));
    try std.testing.expectError(error.ProjectionBaseMismatch, Adapter.parse(bytes, digest("other")));
    try std.testing.expectError(error.InvalidProjection, Adapter.parse(bytes[0 .. bytes.len - 1], base));
    bytes[header] ^= 1;
    try std.testing.expectError(error.ProjectionDigestMismatch, Adapter.parse(bytes, base));
    b[1] = std.math.nan(f32);
    try std.testing.expectError(error.NonfiniteProjection, encode(a, base, w, &b));
    std.mem.writeInt(u32, bytes[header..][0..4], @bitCast(std.math.inf(f32)), .little);
    @memcpy(bytes[header - 64 .. header], &digest(bytes[header..]));
    const invalid = try Adapter.parse(bytes, base);
    try std.testing.expectError(error.NonfiniteProjection, invalid.apply(weight_name, w));
}
