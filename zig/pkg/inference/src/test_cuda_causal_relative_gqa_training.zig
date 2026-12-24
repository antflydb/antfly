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

const std = @import("std");
const platform = @import("antfly_platform");
const buffer = @import("ops/cuda/buffer.zig");
const Context = @import("ops/cuda/context.zig").CudaContext;
const training = @import("ops/cuda/causal_relative_gqa_training.zig");
const files = @import("util/c_file.zig");

const Fixture = struct {
    rows: u32,
    keys: u32,
    q_start: u32,
    k_start: u32,
    q_heads: u32,
    kv_heads: u32,
    window: u32,
    extent: u32,
    score_scale: f32,
    torch_sdpa_median_ms: ?f64 = null,
    fp32_reference: ?bool = null,
    deterministic_sdpa: bool = false,

    fn geometry(self: Fixture) training.Geometry {
        return .{ .query = .{
            .rows = self.rows,
            .start = self.q_start,
            .q_heads = self.q_heads,
            .kv_heads = self.kv_heads,
            .window = self.window,
            .relative_extent = self.extent,
            .score_scale = self.score_scale,
        }, .key_start = self.k_start, .keys = self.keys };
    }
};

fn read(path: []const u8, name: []const u8, bytes: usize) ![]u8 {
    const a = std.testing.allocator;
    const full = try std.fs.path.join(a, &.{ path, name });
    defer a.free(full);
    const data = try files.readFileMax(a, full, @max(1, bytes));
    errdefer a.free(data);
    if (data.len != bytes) return error.InvalidAttentionOracle;
    return data;
}

fn upload(ctx: *Context, path: []const u8, name: []const u8, bytes: usize) !buffer.DeviceBuffer {
    if (bytes == 0) return .{};
    const data = try read(path, name, bytes);
    defer std.testing.allocator.free(data);
    var result = try buffer.DeviceBuffer.alloc(ctx, bytes);
    errdefer result.free(ctx);
    try result.copyFromHost(ctx, data);
    try ctx.synchronize();
    return result;
}

fn f32At(data: []const u8, byte: usize, bf16: bool) f32 {
    if (bf16) return @bitCast(@as(u32, std.mem.readInt(u16, data[byte..][0..2], .little)) << 16);
    return @bitCast(std.mem.readInt(u32, data[byte..][0..4], .little));
}

const Publication = enum { streaming, single_tile, tiled, deterministic_tiled };

fn publishedBf16(value: f32) f32 {
    const bits: u32 = @bitCast(value);
    const rounded = bits +% 0x7fff +% ((bits >> 16) & 1);
    return @bitCast(rounded & 0xffff0000);
}

fn check(ctx: *Context, path: []const u8, label: []const u8, names: []const []const u8, images: []const buffer.DeviceBuffer, publication: Publication) !void {
    const a = std.testing.allocator;
    const exact = std.mem.eql(u8, label, "fp32");
    for (names, images, 0..) |name, image, index| {
        if (image.len == 0) continue;
        const file = try std.fmt.allocPrint(a, "{s}.{s}", .{ label, name });
        defer a.free(file);
        const reference = try read(path, file, image.len);
        defer a.free(reference);
        var host = try buffer.HostBuffer.alloc(ctx, image.len);
        defer host.free(ctx);
        try image.copyToHost(ctx, host.bytes());
        try ctx.synchronize();
        const bf16 = index == 0;
        const step: usize = if (bf16) 2 else 4;
        var max: f64 = 0;
        var delta2: f64 = 0;
        var base2: f64 = 0;
        var at: usize = 0;
        while (at < image.len) : (at += step) {
            const target: f64 = f32At(reference, at, bf16);
            const value = f32At(host.constBytes(), at, bf16);
            const got: f64 = if (publication == .tiled or publication == .deterministic_tiled) publishedBf16(value) else value;
            try std.testing.expect(std.math.isFinite(got));
            const diff = @abs(target - got);
            max = @max(max, diff);
            delta2 += diff * diff;
            base2 += target * target;
        }
        const relative = @sqrt(delta2 / @max(base2, 1e-30));
        std.debug.print("{s} {s} max={d:.7} relative_l2={d:.7}\n", .{ label, name, max, relative });
        // BF16 publication may cross the rounding midpoint even for the
        // strict F32 oracle. Input gradients are checked in F32 separately.
        try std.testing.expect(relative <= (if (exact and !bf16) @as(f64, 0.00001) else 0.02));
        try std.testing.expect(max <= (if (exact and !bf16) @as(f64, 0.000002) else 0.006));
        if (publication == .deterministic_tiled) try std.testing.expectEqual(@as(f64, 0), max);
        if (publication == .tiled) try std.testing.expect(relative <= 0.0002);
        if (publication == .single_tile and (bf16 or std.mem.eql(u8, name, "dv.f32"))) {
            try std.testing.expect(relative <= 0.0005);
        }
    }
}

fn run(ctx: *Context, module: *training.Module, root: []const u8, name: []const u8) !void {
    const a = std.testing.allocator;
    const path = try std.fs.path.join(a, &.{ root, name });
    defer a.free(path);
    const geometry_path = try std.fs.path.join(a, &.{ path, "geometry.json" });
    defer a.free(geometry_path);
    const json = try files.readFileMax(a, geometry_path, 8192);
    defer a.free(json);
    const parsed = try std.json.parseFromSlice(Fixture, a, json, .{});
    defer parsed.deinit();
    const fixture = parsed.value;
    var tape = try training.Tape.init(ctx, fixture.geometry());
    defer tape.deinit();
    const l = tape.layout;
    const names = [_][]const u8{ "q.bf16", "k.bf16", "v.bf16", "relative.bf16", "sinks.bf16", "gate.bf16", "upstream.f32" };
    const sizes = [_]usize{ l.query_values, l.key_values, l.key_values, l.relative_values, l.row_heads, l.query_values };
    const result_names = [_][]const u8{ "output.bf16", "dq.f32", "dk.f32", "dv.f32", "drelative.f32", "dsinks.f32", "dgate.f32" };
    var inputs: [names.len]buffer.DeviceBuffer = @splat(.{});
    defer for (&inputs) |*image| image.free(ctx);
    for (names[0..6], sizes, inputs[0..6]) |part, size, *image|
        image.* = try upload(ctx, path, part, size * 2);
    inputs[6] = try upload(ctx, path, names[6], l.query_values * 4);
    var results: [result_names.len]buffer.DeviceBuffer = @splat(.{});
    defer for (&results) |*image| image.free(ctx);
    results[0] = try buffer.DeviceBuffer.alloc(ctx, l.query_values * 2);
    for (sizes, results[1..]) |size, *image|
        if (size != 0) {
            image.* = try buffer.DeviceBuffer.alloc(ctx, size * 4);
        };
    const args: training.Input = .{ .query = inputs[0], .key = inputs[1], .value = inputs[2], .relative = inputs[3], .sinks = inputs[4], .gate = inputs[5] };
    const grads: training.Gradients = .{ .query = results[1], .key = results[2], .value = results[3], .relative = results[4], .sinks = results[5], .gate = results[6] };
    try std.testing.expectError(error.AttentionTrainingTapeMissing, module.backward(&tape, inputs[6], grads));
    try module.forward(&tape, args, results[0]);
    try module.backward(&tape, inputs[6], grads);
    try ctx.synchronize();
    std.debug.print("case {s}\n", .{name});
    if (fixture.fp32_reference orelse (fixture.torch_sdpa_median_ms == null)) try check(ctx, path, "fp32", &result_names, &results, .streaming);
    try check(ctx, path, "sdpa", &result_names, &results, .streaming);
    if (fixture.torch_sdpa_median_ms) |torch_ms| {
        const pair = try ctx.createProfileEventPair();
        defer ctx.destroyProfileEventPair(pair);
        var samples: [7]u64 = undefined;
        for (&samples) |*us| {
            try ctx.recordProfileStart(pair);
            try module.forward(&tape, args, results[0]);
            try module.backward(&tape, inputs[6], grads);
            try ctx.recordProfileEnd(pair);
            try ctx.synchronize();
            us.* = try ctx.readProfileEventPairUs(pair);
        }
        std.mem.sort(u64, &samples, {}, std.sort.asc(u64));
        std.debug.print("timing {s} native_us={d} torch_sdpa_median_ms={d:.4} tape_bytes={d}\n", .{
            name, samples[samples.len / 2], torch_ms, try l.tapeBytes(),
        });
    }
    if (fixture.rows >= 512 and ctx.info.compute_major == 12 and ctx.info.compute_minor == 1) {
        tape.bf16_probability_context = true;
        tape.tiled_bf16_probability_context = true;
        try module.forward(&tape, args, results[0]);
        try module.backwardContractions(&tape, inputs[6], grads);
        std.debug.print("Grouped K8 SDPA publication {s}\n", .{name});
        try check(ctx, path, "sdpa", &result_names, &results, if (fixture.deterministic_sdpa) .deterministic_tiled else .tiled);
        // The earlier forward + streaming backward timing does not cover
        // the grouped reverse graph. Keep its sample separate.
        if (platform.env.getenvBool("ANTFLY_INKLING2_ATTENTION_BACKWARD_BENCHMARK")) {
            const events = try ctx.createProfileEventPair();
            defer ctx.destroyProfileEventPair(events);
            var samples: [15]u64 = undefined;
            for (&samples) |*us| {
                try ctx.recordProfileStart(events);
                try module.backwardContractions(&tape, inputs[6], grads);
                try ctx.recordProfileEnd(events);
                try ctx.synchronize();
                us.* = try ctx.readProfileEventPairUs(events);
            }
            std.mem.sort(u64, &samples, {}, std.sort.asc(u64));
            std.debug.print("grouped backward {s} median_us={d} scratch_bytes={d}\n", .{ name, samples[samples.len / 2], module.tensor_scratch.len });
        }
    }
    if (fixture.keys <= training.max_single_tile_keys) {
        tape.bf16_probability_context = true;
        try module.forward(&tape, args, results[0]);
        try module.backward(&tape, inputs[6], grads);
        try ctx.synchronize();
        std.debug.print("BF16 SDPA publication {s}\n", .{name});
        try check(ctx, path, "sdpa", &result_names, &results, .single_tile);
    }
}

test "CUDA causal relative GQA training matches the offline gradient oracle" {
    const path = platform.env.getenv("ANTFLY_INKLING2_ATTENTION_BACKWARD_FIXTURES") orelse return error.Inkling2FixtureRequired;
    var ctx = try Context.initDefault();
    defer ctx.deinit();
    var module: training.Module = .{};
    defer module.deinit(&ctx);
    for ([_][]const u8{ "global-prefix", "sliding-prefix", "no-relative" }) |name|
        try run(&ctx, &module, path, name);
    if (platform.env.getenvBool("ANTFLY_INKLING2_ATTENTION_BACKWARD_BENCHMARK")) {
        if (try files.fileExistsInDirChecked(std.testing.allocator, path, "model-1024/geometry.json"))
            try run(&ctx, &module, path, "model-1024");
        for ([_][]const u8{ "model-128", "model-512", "model-2048" }) |name|
            try run(&ctx, &module, path, name);
    }
}
