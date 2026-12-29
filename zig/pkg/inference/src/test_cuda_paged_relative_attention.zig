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
const buffer = @import("ops/cuda/buffer.zig");
const Context = @import("ops/cuda/context.zig").CudaContext;
const kv = @import("ops/cuda/hybrid_paged_kv.zig");
const attention = @import("ops/cuda/paged_relative_attention.zig");
const convolution = @import("ops/cuda/causal_depthwise4_bf16.zig");
const normalization = @import("ops/cuda/head_norm_bf16.zig");

const q_heads = 24;
const kv_heads = 8;
const head_dim = 128;
const rows = 2;
const relative_extent = 17;
const sliding_window = 133;
const model_scale = 1.0 / @sqrt(@as(f32, 128.0));

fn bf16(value: f32) u16 {
    const bits: u32 = @bitCast(value);
    return @truncate((bits +% 0x7fff +% ((bits >> 16) & 1)) >> 16);
}

fn fromBits(bits: u16) f32 {
    return @bitCast(@as(u32, bits) << 16);
}

fn sample(a: usize, b: usize, c: usize, salt: usize) f32 {
    const x: i32 = @as(i32, @intCast((a * 17 + b * 13 + c * 7 + a * c * 3 + salt) % 29)) - 14;
    return @as(f32, @floatFromInt(x)) / 32;
}

fn upload(ctx: *Context, bytes: []const u8) !buffer.DeviceBuffer {
    var host = try buffer.HostBuffer.alloc(ctx, bytes.len);
    defer host.free(ctx);
    @memcpy(host.bytes(), bytes);
    var result = try buffer.DeviceBuffer.alloc(ctx, bytes.len);
    errdefer result.free(ctx);
    try result.copyFromHost(ctx, host.constBytes());
    try ctx.synchronize();
    return result;
}

test "CUDA reference L2 clipping keeps the direct gradient at the rounded clamp boundary" {
    var ctx = try Context.initDefault();
    defer ctx.deinit();
    var norm: normalization.Module = .{ .reference_arithmetic = true };
    defer norm.deinit(&ctx);

    const heads = 3;
    var x: [heads * head_dim]u16 = @splat(0);
    var dy: [heads * head_dim]f32 = @splat(0);
    var expected: [heads * head_dim]f32 = @splat(0);
    for ([_]f32{ 16, 32, 64 }, 0..) |length, head| {
        const first = head * head_dim;
        x[first] = bf16(length);
        dy[first] = 1;
        dy[first + 1] = 2;
        // At 32, adding epsilon rounds back to 32 and the ratio is exactly one.
        expected[first] = if (length > 32) 0 else 1;
        expected[first + 1] = if (length > 32) 1 else 2;
    }
    var input = try upload(&ctx, std.mem.sliceAsBytes(&x));
    defer input.free(&ctx);
    var upstream = try upload(&ctx, std.mem.sliceAsBytes(&dy));
    defer upstream.free(&ctx);
    var output = try buffer.DeviceBuffer.alloc(&ctx, @sizeOf(@TypeOf(dy)));
    defer output.free(&ctx);
    var host = try buffer.HostBuffer.alloc(&ctx, output.len);
    defer host.free(&ctx);
    try norm.inputVjp(&ctx, .{
        .input = input,
        .output = output,
        .rows = 1,
        .heads = heads,
        .dim = head_dim,
        .position = 0,
        .clip = 32,
        .eps = 1e-6,
    }, upstream);
    try output.copyToHost(&ctx, host.bytes());
    try ctx.synchronize();
    try std.testing.expectEqualSlices(f32, &expected, std.mem.bytesAsSlice(f32, @as([]align(4) const u8, @alignCast(host.constBytes()))));
}

test "CUDA four-tap convolution and grouped BF16 normalization match separate launches" {
    var ctx = try Context.initDefault();
    defer ctx.deinit();
    var stencil: convolution.Module = .{};
    defer stencil.deinit(&ctx);
    var norm: normalization.Module = .{};
    defer norm.deinit(&ctx);

    const heads = 2;
    const channels = heads * head_dim;
    var input: [rows * channels]u16 = undefined;
    var weights: [4 * channels]u16 = undefined;
    var history: [3 * channels]u16 = undefined;
    var dynamic: [rows * heads * 4]u16 = undefined;
    for (&input, 0..) |*v, i| v.* = bf16(sample(i / channels, i / head_dim % heads, i % head_dim, 0));
    for (&weights, 0..) |*v, i| v.* = bf16(sample(i % 4, i / 4 / head_dim % heads, i / 4 % head_dim, 2));
    for (&history, 0..) |*v, i| v.* = bf16(sample(i / channels, i / head_dim % heads, i % head_dim, 4));
    for (&dynamic, 0..) |*v, i| v.* = bf16(sample(i / (heads * 4), i / 4 % heads, i % 4, 6));
    var sources: [4]buffer.DeviceBuffer = @splat(.{});
    defer for (&sources) |*device| device.free(&ctx);
    inline for (&sources, .{ &input, &weights, &history, &dynamic }) |*device, source| {
        device.* = try upload(&ctx, std.mem.sliceAsBytes(source));
    }
    const io_bytes = @sizeOf(@TypeOf(input));
    const history_bytes = @sizeOf(@TypeOf(history));
    var output: [5]buffer.DeviceBuffer = @splat(.{});
    defer for (&output) |*device| device.free(&ctx);
    for (&output, [_]usize{ io_bytes, io_bytes, history_bytes, io_bytes, history_bytes }) |*device, len| {
        device.* = try buffer.DeviceBuffer.alloc(&ctx, len);
    }
    var readback = try buffer.HostBuffer.alloc(&ctx, 2 * (io_bytes + history_bytes));
    defer readback.free(&ctx);
    for ([_]buffer.DeviceBuffer{ .{}, sources[3] }) |taps| {
        for ([_]f32{ 0, 1.25 }) |clip| {
            for ([_]u32{ 0, 1, 3 }) |valid| {
                var request: convolution.Request = .{
                    .input = sources[0],
                    .weight = sources[1],
                    .history = if (valid == 0) .{} else sources[2],
                    .dynamic_taps = taps,
                    .output = output[0],
                    .next_history = output[2],
                    .rows = rows,
                    .channels = channels,
                    .head_size = head_dim,
                    .valid_history = valid,
                    .output_scale = 1.0 / @sqrt(@as(f32, 5)),
                };
                try stencil.run(&ctx, request);
                try norm.run(&ctx, .{
                    .input = output[0],
                    .output = output[1],
                    .rows = rows,
                    .heads = heads,
                    .dim = head_dim,
                    .position = valid,
                    .clip = clip,
                    .eps = 1e-6,
                });
                request.output = output[3];
                request.next_history = output[4];
                try stencil.runHeadNorm(&ctx, request, clip, 1e-6);
                const stride = io_bytes + history_bytes;
                for (0..2) |side| {
                    try output[1 + 2 * side].copyToHost(&ctx, readback.bytes()[side * stride ..][0..io_bytes]);
                    try output[2 + 2 * side].copyToHost(&ctx, readback.bytes()[side * stride + io_bytes ..][0..history_bytes]);
                }
                try ctx.synchronize();
                try std.testing.expectEqualSlices(u8, readback.constBytes()[0..stride], readback.constBytes()[stride..]);
            }
        }
    }

    const relative_dim = 16;
    const relative_bytes = rows * heads * relative_dim * 2;
    var query: normalization.Request = .{
        .input = sources[0],
        .output = output[0],
        .gamma = sources[1],
        .rows = rows,
        .heads = heads,
        .dim = head_dim,
        .position = 8,
        .log_floor = 4,
        .log_alpha = 0.5,
        .clip = 1.25,
        .eps = 1e-6,
    };
    var relative = query;
    relative.output = output[1];
    relative.dim = relative_dim;
    relative.clip = 0.75;
    try norm.run(&ctx, query);
    try norm.run(&ctx, relative);
    query.output = output[2];
    relative.output = output[3];
    try norm.runPair(&ctx, query, relative, .{});
    const stride = io_bytes + relative_bytes;
    for (0..2) |side| {
        try output[2 * side].copyToHost(&ctx, readback.bytes()[side * stride ..][0..io_bytes]);
        try output[2 * side + 1].copyToHost(&ctx, readback.bytes()[side * stride + io_bytes ..][0..relative_bytes]);
    }
    try ctx.synchronize();
    try std.testing.expectEqualSlices(u8, readback.constBytes()[0..stride], readback.constBytes()[stride .. 2 * stride]);

    var position: [4]u8 = undefined;
    std.mem.writeInt(u32, &position, query.position, .little);
    var device_position = try upload(&ctx, &position);
    defer device_position.free(&ctx);
    query.position = 0;
    relative.position = 0;
    try norm.runPair(&ctx, query, relative, device_position);
    try output[2].copyToHost(&ctx, readback.bytes()[stride..][0..io_bytes]);
    try output[3].copyToHost(&ctx, readback.bytes()[stride + io_bytes ..][0..relative_bytes]);
    try ctx.synchronize();
    try std.testing.expectEqualSlices(u8, readback.constBytes()[0..stride], readback.constBytes()[stride .. 2 * stride]);
}

fn stage(cache: *kv.Cache, ctx: *Context, count: usize) !buffer.DeviceBuffer {
    const allocator = std.testing.allocator;
    const elements = count * kv_heads * head_dim;
    const data = try allocator.alloc(u16, 2 * elements);
    defer allocator.free(data);
    const start = cache.committedTokens();
    for (0..count) |row| for (0..kv_heads) |head| for (0..head_dim) |d| {
        const index = (row * kv_heads + head) * head_dim + d;
        data[index] = bf16(sample(start + row, head, d, 0));
        data[elements + index] = bf16(sample(start + row, head, d, 9));
    };
    var device = try upload(ctx, std.mem.sliceAsBytes(data));
    errdefer {
        ctx.synchronize() catch {};
        device.free(ctx);
    }
    const plane_bytes = elements * @sizeOf(u16);
    const planes: kv.Planes = .{
        .key = .{ .ptr = device.ptr, .len = plane_bytes, .borrowed = true },
        .value = .{ .ptr = device.ptr + plane_bytes, .len = plane_bytes, .borrowed = true },
    };
    try cache.prepareAppend(count);
    try cache.queueWrite(.{ .group = .full, .slot = 0 }, planes);
    try cache.queueWrite(.{ .group = .sliding, .slot = 0 }, planes);
    return device;
}

test "CUDA paged relative attention reads staged BF16 cache with GQA sink and gate" {
    var ctx = try Context.initDefault();
    defer ctx.deinit();
    var cache: kv.Cache = undefined;
    try cache.init(std.testing.allocator, &ctx, .{
        .layout = .{ .page_tokens = 16, .window_tokens = sliding_window, .max_tokens = 512, .max_append_tokens = 128 },
        .full_slots = 1,
        .sliding_slots = 1,
        .kv_heads = kv_heads,
        .head_dim = head_dim,
    });
    defer cache.deinit() catch @panic("unable to drain paged relative attention fixture");
    for ([_]usize{ 1, 128, 128, 16 }) |count| {
        var source = try stage(&cache, &ctx, count);
        defer source.free(&ctx);
        try cache.commit();
    }
    const start = cache.committedTokens();
    var source = try stage(&cache, &ctx, rows);
    defer source.free(&ctx);
    errdefer ctx.synchronize() catch {};

    var q: [rows * q_heads * head_dim]u16 = undefined;
    var gate: [q.len]u16 = undefined;
    var relative: [rows * q_heads * relative_extent]u16 = undefined;
    var sinks: [rows * q_heads]u16 = undefined;
    for (0..rows) |row| for (0..q_heads) |head| {
        const query_head = row * q_heads + head;
        for (0..head_dim) |d| {
            q[query_head * head_dim + d] = bf16(sample(start + row, head, d, 1));
            gate[query_head * head_dim + d] = bf16(sample(start + row, head, d, 11));
        }
        for (0..relative_extent) |distance|
            relative[query_head * relative_extent + distance] = bf16(sample(row, head, distance, 7) * 4);
        sinks[query_head] = bf16(sample(row, head, 0, 3) * 16);
    };
    var q_device = try upload(&ctx, std.mem.sliceAsBytes(&q));
    defer q_device.free(&ctx);
    var gate_device = try upload(&ctx, std.mem.sliceAsBytes(&gate));
    defer gate_device.free(&ctx);
    var relative_device = try upload(&ctx, std.mem.sliceAsBytes(&relative));
    defer relative_device.free(&ctx);
    var sink_device = try upload(&ctx, std.mem.sliceAsBytes(&sinks));
    defer sink_device.free(&ctx);
    var host = try buffer.HostBuffer.alloc(&ctx, q.len * 2);
    defer host.free(&ctx);
    var result = try buffer.DeviceBuffer.alloc(&ctx, host.len);
    defer result.free(&ctx);
    var module: attention.Module = .{};
    defer module.deinit(&ctx);

    for ([_]kv.Group{ .full, .sliding }) |group| {
        var ids: [32]u32 = undefined;
        const binding = try cache.stagedView(.{ .group = group, .slot = 0 }, &ids);
        if (group == .sliding) try std.testing.expect(binding.range.first_page > 0);
        var pages = try upload(&ctx, std.mem.sliceAsBytes(ids[0..binding.range.page_count]));
        defer pages.free(&ctx);
        const geometry: attention.Query = .{
            .rows = rows,
            .start = @intCast(start),
            .q_heads = q_heads,
            .kv_heads = kv_heads,
            .window = if (group == .sliding) sliding_window else 0,
            .relative_extent = relative_extent,
            .score_scale = model_scale,
        };
        var scratch = try buffer.DeviceBuffer.alloc(&ctx, try attention.scratchBytes(geometry, binding.range.visible_start, binding.range.visible_end));
        defer scratch.free(&ctx);
        var request: attention.Request = .{
            .geometry = geometry,
            .kv = binding,
            .device_page_ids = pages,
            .query = q_device,
            .relative = relative_device,
            .sinks = sink_device,
            .gate = gate_device,
            .scratch = scratch,
            .output = result,
        };
        try module.run(&ctx, request);
        try result.copyToHost(&ctx, host.bytes());
        try ctx.synchronize();

        for (0..rows) |row| for (0..q_heads) |head| {
            const query_head = row * q_heads + head;
            const kv_head = head / (q_heads / kv_heads);
            const position = start + row;
            const first = if (group == .sliding) position + 1 - sliding_window else 0;
            var denominator = @exp(@as(f64, fromBits(sinks[query_head])));
            var numerators: [head_dim]f64 = @splat(0);
            for (first..position + 1) |key_pos| {
                var dot: f64 = 0;
                for (0..head_dim) |d|
                    dot += @as(f64, fromBits(q[query_head * head_dim + d])) * sample(key_pos, kv_head, d, 0);
                const distance = position - key_pos;
                const bias: f64 = if (distance < relative_extent) fromBits(relative[query_head * relative_extent + distance]) else 0;
                const weight = @exp(dot * model_scale + bias);
                denominator += weight;
                for (&numerators, 0..) |*num, d| num.* += weight * sample(key_pos, kv_head, d, 9);
            }
            for (numerators, 0..) |num, d| {
                const index = query_head * head_dim + d;
                const expected = num / denominator / (1 + @exp(-@as(f64, fromBits(gate[index]))));
                const actual = fromBits(std.mem.readInt(u16, host.constBytes()[index * 2 ..][0..2], .little));
                try std.testing.expectApproxEqAbs(expected, @as(f64, actual), 0.0005);
            }
        };

        if (ctx.info.compute_major == 12 and ctx.info.compute_minor <= 1) {
            // The final row uses the same split boundaries when run on its own.
            const row_bytes = q_heads * head_dim * 2;
            const relative_bytes = q_heads * relative_extent * 2;
            const sink_bytes = q_heads * 2;
            var expected: [row_bytes]u8 = undefined;
            @memcpy(&expected, host.constBytes()[row_bytes..]);
            request.geometry.rows = 1;
            request.geometry.start += 1;
            request.query = deviceSlice(q_device, row_bytes, row_bytes);
            request.gate = deviceSlice(gate_device, row_bytes, row_bytes);
            request.relative = deviceSlice(relative_device, relative_bytes, relative_bytes);
            request.sinks = deviceSlice(sink_device, sink_bytes, sink_bytes);
            request.output = deviceSlice(result, row_bytes, row_bytes);
            try module.run(&ctx, request);
            try request.output.copyToHost(&ctx, host.bytes()[row_bytes..]);
            try ctx.synchronize();
            try std.testing.expectEqualSlices(u8, &expected, host.constBytes()[row_bytes..]);
        }
    }
    try cache.commit();
    try std.testing.expectEqual(start + rows, cache.committedTokens());
}

test "CUDA paged relative attention rows across a 128-key split boundary equal their one-row calls" {
    // Eight rows from 380: rows 4 and later have 385 or more keys, one more
    // 128-key split than the first rows, as a speculative verifier's rows
    // straddle a boundary.
    try verifyRowsMatchOneRowCalls(8, &.{ 128, 128, 124 });
    try verifyRowsMatchOneRowCalls(3, &.{ 1, 125 });
}

fn verifyRowsMatchOneRowCalls(comptime n: usize, commits: []const usize) !void {
    var ctx = try Context.initDefault();
    defer ctx.deinit();
    var cache: kv.Cache = undefined;
    try cache.init(std.testing.allocator, &ctx, .{
        .layout = .{ .page_tokens = 16, .window_tokens = sliding_window, .max_tokens = 512, .max_append_tokens = 128 },
        .full_slots = 1,
        .sliding_slots = 1,
        .kv_heads = kv_heads,
        .head_dim = head_dim,
    });
    defer cache.deinit() catch @panic("unable to drain paged relative attention fixture");
    for (commits) |count| {
        var source = try stage(&cache, &ctx, count);
        defer source.free(&ctx);
        try cache.commit();
    }
    const start = cache.committedTokens();
    var source = try stage(&cache, &ctx, n);
    defer source.free(&ctx);
    errdefer ctx.synchronize() catch {};

    const row_values = q_heads * head_dim;
    var q: [n * row_values]u16 = undefined;
    var gate: [q.len]u16 = undefined;
    var relative: [n * q_heads * relative_extent]u16 = undefined;
    var sinks: [n * q_heads]u16 = undefined;
    for (0..n) |row| for (0..q_heads) |head| {
        const query_head = row * q_heads + head;
        for (0..head_dim) |d| {
            q[query_head * head_dim + d] = bf16(sample(start + row, head, d, 1));
            gate[query_head * head_dim + d] = bf16(sample(start + row, head, d, 11));
        }
        for (0..relative_extent) |distance|
            relative[query_head * relative_extent + distance] = bf16(sample(row, head, distance, 7) * 4);
        sinks[query_head] = bf16(sample(row, head, 0, 3) * 16);
    };
    var q_device = try upload(&ctx, std.mem.sliceAsBytes(&q));
    defer q_device.free(&ctx);
    var gate_device = try upload(&ctx, std.mem.sliceAsBytes(&gate));
    defer gate_device.free(&ctx);
    var relative_device = try upload(&ctx, std.mem.sliceAsBytes(&relative));
    defer relative_device.free(&ctx);
    var sink_device = try upload(&ctx, std.mem.sliceAsBytes(&sinks));
    defer sink_device.free(&ctx);
    var host = try buffer.HostBuffer.alloc(&ctx, 2 * q.len * 2);
    defer host.free(&ctx);
    var result = try buffer.DeviceBuffer.alloc(&ctx, q.len * 2);
    defer result.free(&ctx);
    var module: attention.Module = .{};
    defer module.deinit(&ctx);

    for ([_]kv.Group{ .full, .sliding }) |group| {
        var ids: [32]u32 = undefined;
        const binding = try cache.stagedView(.{ .group = group, .slot = 0 }, &ids);
        var pages = try upload(&ctx, std.mem.sliceAsBytes(ids[0..binding.range.page_count]));
        defer pages.free(&ctx);
        const geometry: attention.Query = .{
            .rows = n,
            .start = @intCast(start),
            .q_heads = q_heads,
            .kv_heads = kv_heads,
            .window = if (group == .sliding) sliding_window else 0,
            .relative_extent = relative_extent,
            .score_scale = model_scale,
        };
        var scratch = try buffer.DeviceBuffer.alloc(&ctx, try attention.scratchBytes(geometry, binding.range.visible_start, binding.range.visible_end));
        defer scratch.free(&ctx);
        try module.run(&ctx, .{
            .geometry = geometry,
            .kv = binding,
            .device_page_ids = pages,
            .query = q_device,
            .relative = relative_device,
            .sinks = sink_device,
            .gate = gate_device,
            .scratch = scratch,
            .output = result,
        });
        const row_bytes = row_values * 2;
        const relative_bytes = q_heads * relative_extent * 2;
        const sink_bytes = q_heads * 2;
        try result.copyToHost(&ctx, host.bytes()[0 .. n * row_bytes]);
        try ctx.synchronize();
        for (0..n) |row| {
            var one = geometry;
            one.rows = 1;
            one.start = @intCast(start + row);
            try module.run(&ctx, .{
                .geometry = one,
                .kv = binding,
                .device_page_ids = pages,
                .query = deviceSlice(q_device, row * row_bytes, row_bytes),
                .relative = deviceSlice(relative_device, row * relative_bytes, relative_bytes),
                .sinks = deviceSlice(sink_device, row * sink_bytes, sink_bytes),
                .gate = deviceSlice(gate_device, row * row_bytes, row_bytes),
                .scratch = scratch,
                .output = deviceSlice(result, row * row_bytes, row_bytes),
            });
        }
        try result.copyToHost(&ctx, host.bytes()[n * row_bytes ..][0 .. n * row_bytes]);
        try ctx.synchronize();
        for (0..n) |row| {
            const together = host.constBytes()[row * row_bytes ..][0..row_bytes];
            const alone = host.constBytes()[(n + row) * row_bytes ..][0..row_bytes];
            if (!std.mem.eql(u8, together, alone)) {
                std.debug.print("paged relative attention group={s} rows={d} row {d} (position {d}) differs from its one-row call\n", .{ @tagName(group), n, row, start + row });
                return error.TestUnexpectedResult;
            }
        }
    }
    try cache.commit();
}

fn deviceSlice(parent: buffer.DeviceBuffer, offset: usize, len: usize) buffer.DeviceBuffer {
    return .{ .ptr = parent.ptr + offset, .len = len, .borrowed = true };
}

test "CUDA paged relative attention shares page translations with exact scalar GQA at 32K" {
    try verifyLongRelativeAttention(32766, 128, false);
}

test "CUDA paged relative attention wide global tile matches materialized BF16 bias with a partial query tile" {
    try verifyLongRelativeAttention(32769, 2049, true);
}

fn verifyLongRelativeAttention(comptime start: usize, comptime count: usize, comptime wide: bool) !void {
    var ctx = try Context.initDefault();
    defer ctx.deinit();
    if (ctx.info.compute_major != 12 or ctx.info.compute_minor != 1) return error.SkipZigTest;
    const end = start + count;
    const window = 1024;
    const bias_extent = 1024;
    var cache: kv.Cache = undefined;
    try cache.init(std.testing.allocator, &ctx, .{
        .layout = .{ .page_tokens = 16, .window_tokens = window, .max_tokens = end, .max_append_tokens = start },
        .full_slots = 1,
        .sliding_slots = 1,
        .kv_heads = kv_heads,
        .head_dim = head_dim,
    });
    defer cache.deinit() catch @panic("unable to drain long relative attention fixture");
    {
        var source = try stage(&cache, &ctx, start);
        defer source.free(&ctx);
        try cache.commit();
    }
    var suffix = try stage(&cache, &ctx, count);
    defer suffix.free(&ctx);

    const allocator = std.testing.allocator;
    const q = try allocator.alloc(u16, count * q_heads * head_dim);
    defer allocator.free(q);
    const gate = try allocator.alloc(u16, q.len);
    defer allocator.free(gate);
    const relative = try allocator.alloc(u16, count * q_heads * bias_extent);
    defer allocator.free(relative);
    var sinks: [count * q_heads]u16 = undefined;
    for (q, gate, 0..) |*query, *activation, i| {
        query.* = bf16(sample(i / (q_heads * head_dim), i / head_dim % q_heads, i % head_dim, 1));
        activation.* = bf16(sample(i / (q_heads * head_dim), i / head_dim % q_heads, i % head_dim, 11));
    }
    const rel_width = attention.relative_width;
    const rel_queries = try allocator.alloc(u16, count * q_heads * rel_width);
    defer allocator.free(rel_queries);
    var basis: [bias_extent * rel_width]u16 = undefined;
    for (rel_queries, 0..) |*value, i| value.* = bf16(sample(i / (q_heads * rel_width), i / rel_width % q_heads, i % rel_width, 7));
    for (&basis, 0..) |*value, i| value.* = bf16(sample(i / rel_width, 0, i % rel_width, 15));
    for (relative, 0..) |*bias, i| {
        var dot: f32 = 0;
        for (0..rel_width) |d| dot = @mulAdd(f32, fromBits(rel_queries[i / bias_extent * rel_width + d]), fromBits(basis[i % bias_extent * rel_width + d]), dot);
        bias.* = bf16(dot);
    }
    for (&sinks, 0..) |*sink, i| sink.* = bf16(sample(i / q_heads, i % q_heads, 0, 3));

    var q_device = try upload(&ctx, std.mem.sliceAsBytes(q));
    defer q_device.free(&ctx);
    var gate_device = try upload(&ctx, std.mem.sliceAsBytes(gate));
    defer gate_device.free(&ctx);
    var relative_device = try upload(&ctx, std.mem.sliceAsBytes(relative));
    defer relative_device.free(&ctx);
    var relative_query = try upload(&ctx, std.mem.sliceAsBytes(rel_queries));
    defer relative_query.free(&ctx);
    var relative_basis = try upload(&ctx, std.mem.sliceAsBytes(&basis));
    defer relative_basis.free(&ctx);
    var sink_device = try upload(&ctx, std.mem.sliceAsBytes(&sinks));
    defer sink_device.free(&ctx);
    var ids: [(end + 15) / 16]u32 = undefined;
    const bytes = q.len * 2;
    var result = try buffer.DeviceBuffer.alloc(&ctx, bytes);
    defer result.free(&ctx);
    const variants = if (wide) 2 else 5;
    const timed_runs = if (wide) 3 else 12;
    var host = try buffer.HostBuffer.alloc(&ctx, bytes * variants);
    defer host.free(&ctx);
    var module: attention.Module = .{};
    defer module.deinit(&ctx);
    const pair = try ctx.createProfileEventPair();
    defer ctx.destroyProfileEventPair(pair);
    const groups: []const kv.Group = if (wide) &.{.full} else &.{ .full, .sliding };
    for (groups) |group| {
        const binding = try cache.stagedView(.{ .group = group, .slot = 0 }, &ids);
        var pages = try upload(&ctx, std.mem.sliceAsBytes(ids[0..binding.range.page_count]));
        defer pages.free(&ctx);
        const geometry: attention.Query = .{ .rows = count, .start = start, .q_heads = q_heads, .kv_heads = kv_heads, .relative_extent = bias_extent, .score_scale = model_scale, .window = if (group == .sliding) window else 0 };
        var scratch = try buffer.DeviceBuffer.alloc(&ctx, try attention.scratchBytes(geometry, binding.range.visible_start, binding.range.visible_end));
        defer scratch.free(&ctx);
        var request: attention.Request = .{ .geometry = geometry, .kv = binding, .device_page_ids = pages, .query = q_device, .relative = relative_device, .sinks = sink_device, .gate = gate_device, .scratch = scratch, .output = result };
        var times: [variants]u64 = undefined;
        for (&times, 0..) |*elapsed, i| {
            const variant = if (wide) i + 3 else i;
            module.use_serial_chunks = variant == 0;
            module.use_page_rows = variant == 2;
            request.use_native_prefill = variant >= 3;
            request.relative_projection = if (variant == 4) .{ .query = relative_query, .basis = relative_basis } else null;
            try module.run(&ctx, request);
            try ctx.recordProfileStart(pair);
            for (0..timed_runs) |_| try module.run(&ctx, request);
            try ctx.recordProfileEnd(pair);
            try result.copyToHost(&ctx, host.bytes()[i * bytes ..][0..bytes]);
            try ctx.synchronize();
            elapsed.* = try ctx.readProfileEventPairUs(pair) / timed_runs;
        }
        if (wide) {
            try std.testing.expect(module.global_relative_shared_memory);
            try std.testing.expectEqualSlices(u8, host.constBytes()[0..bytes], host.constBytes()[bytes .. 2 * bytes]);
            std.debug.print("Wide global GQA ({d} queries): materialized {d} us, fused {d} us\n", .{ count, times[0], times[1] });
        } else {
            try std.testing.expectEqualSlices(u8, host.constBytes()[0..bytes], host.constBytes()[bytes .. 2 * bytes]);
            try std.testing.expectEqualSlices(u8, host.constBytes()[0..bytes], host.constBytes()[2 * bytes .. 3 * bytes]);
            for (4..variants) |variant|
                try std.testing.expectEqualSlices(u8, host.constBytes()[3 * bytes .. 4 * bytes], host.constBytes()[variant * bytes ..][0..bytes]);
            const outputs = std.mem.bytesAsSlice(u16, host.constBytes());
            for (3..variants) |variant| {
                var largest_delta: f32 = 0;
                for (outputs[0 .. bytes / 2], outputs[variant * bytes / 2 ..][0 .. bytes / 2]) |regular, tiled| {
                    largest_delta = @max(largest_delta, @abs(fromBits(regular) - fromBits(tiled)));
                }
                std.debug.print("32K {s} GQA ({d} queries): variant {d}, {d} us, max delta {d:.8}\n", .{
                    @tagName(group), count, variant, times[variant], largest_delta,
                });
                try std.testing.expect(largest_delta <= 0.0005);
            }
        }
        // Sample independent FP64 outputs on both sides of a page crossing.
        for ([_]usize{ 0, 17, count - 1 }) |row| for ([_]usize{ 0, 7, 23 }) |head| {
            const query_head = row * q_heads + head;
            const kv_head = head / (q_heads / kv_heads);
            const position = start + row;
            const component = 17;
            var denominator = @exp(@as(f64, fromBits(sinks[query_head])));
            var numerator: f64 = 0;
            const first = if (group == .sliding) position + 1 - window else 0;
            for (first..position + 1) |key_pos| {
                var dot: f64 = 0;
                for (0..head_dim) |d| dot += @as(f64, fromBits(q[query_head * head_dim + d])) * sample(key_pos, kv_head, d, 0);
                const distance = position - key_pos;
                const bias: f64 = if (distance < bias_extent) fromBits(relative[query_head * bias_extent + distance]) else 0;
                const weight = @exp(dot * model_scale + bias);
                denominator += weight;
                numerator += weight * sample(key_pos, kv_head, component, 9);
            }
            const i = query_head * head_dim + component;
            const expected = numerator / denominator / (1 + @exp(-@as(f64, fromBits(gate[i]))));
            for (0..variants) |variant| {
                const actual = fromBits(std.mem.readInt(u16, host.constBytes()[variant * bytes + i * 2 ..][0..2], .little));
                try std.testing.expectApproxEqAbs(expected, @as(f64, actual), 0.0005);
            }
        };
        if (wide) continue;
        // Both single-row production schedules keep the scalar dot product,
        // key order, and split layout, including after the window wraps.
        const row_bytes = q_heads * head_dim * @sizeOf(u16);
        request.geometry.rows = 1;
        request.geometry.start = @intCast(end - 1);
        request.use_native_prefill = false;
        request.relative_projection = null;
        for ([_]bool{ true, false }, 0..) |serial, i| {
            module.use_serial_chunks = serial;
            try module.run(&ctx, request);
            try deviceSlice(result, 0, row_bytes).copyToHost(&ctx, host.bytes()[i * row_bytes ..][0..row_bytes]);
        }
        try ctx.synchronize();
        try std.testing.expectEqualSlices(u8, host.constBytes()[0..row_bytes], host.constBytes()[row_bytes..][0..row_bytes]);
    }
}

test "CUDA four-tap convolution preserves its committed BF16 history on abort" {
    var ctx = try Context.initDefault();
    defer ctx.deinit();
    var module: convolution.Module = .{};
    defer module.deinit(&ctx);
    const tokens = 7;
    const channels = 16;
    const head_size = 4;
    const heads = channels / head_size;
    const row_bytes = channels * 2;
    var x: [tokens * channels]u16 = undefined;
    var taps: [channels * 4]u16 = undefined;
    var dynamic: [tokens * heads * 4]u16 = undefined;
    for (&x, 0..) |*value, i| value.* = bf16(sample(i / channels, 0, i % channels, 2));
    for (&taps, 0..) |*value, i| value.* = bf16(sample(i / 4, 1, i % 4, 9));
    for (&dynamic, 0..) |*value, i| value.* = bf16(sample(i / (heads * 4), i / 4 % heads, i % 4, 5));
    var x_device = try upload(&ctx, std.mem.sliceAsBytes(&x));
    defer x_device.free(&ctx);
    var taps_device = try upload(&ctx, std.mem.sliceAsBytes(&taps));
    defer taps_device.free(&ctx);
    var dynamic_device = try upload(&ctx, std.mem.sliceAsBytes(&dynamic));
    defer dynamic_device.free(&ctx);
    const zeroes: [3 * row_bytes]u8 = @splat(0);
    var poison = try upload(&ctx, &zeroes);
    defer poison.free(&ctx);
    var output = try buffer.DeviceBuffer.alloc(&ctx, tokens * row_bytes);
    defer output.free(&ctx);
    var history = try buffer.DeviceBuffer.alloc(&ctx, 3 * row_bytes);
    defer history.free(&ctx);
    var candidate = try buffer.DeviceBuffer.alloc(&ctx, 3 * row_bytes);
    defer candidate.free(&ctx);
    var host = try buffer.HostBuffer.alloc(&ctx, output.len);
    defer host.free(&ctx);

    for ([_]bool{ false, true }) |use_dynamic| {
        const scale: f32 = if (use_dynamic) 1.0 / 3.0 else 1.0 / @sqrt(@as(f32, 5.0));
        var offset: usize = 0;
        for ([_]usize{ 1, 2, 1, 3 }) |count| {
            var request: convolution.Request = .{
                .input = deviceSlice(x_device, offset * row_bytes, count * row_bytes),
                .weight = taps_device,
                .history = history,
                .dynamic_taps = if (use_dynamic) deviceSlice(dynamic_device, offset * heads * 8, count * heads * 8) else .{},
                .output = deviceSlice(output, offset * row_bytes, count * row_bytes),
                .next_history = candidate,
                .rows = @intCast(count),
                .channels = channels,
                .head_size = head_size,
                .valid_history = @intCast(@min(3, offset)),
                .output_scale = scale,
            };
            if (offset == 3) {
                const original = request.input;
                request.input = poison;
                try module.run(&ctx, request);
                // On abort, retain the original history rather than swapping.
                request.input = original;
            }
            try module.run(&ctx, request);
            std.mem.swap(buffer.DeviceBuffer, &history, &candidate);
            offset += count;
        }
        try output.copyToHost(&ctx, host.bytes());
        try ctx.synchronize();
        for (0..tokens) |row| for (0..channels) |c| {
            var sum: f32 = 0;
            for (0..4) |tap| {
                const lag = if (use_dynamic) tap else 3 - tap;
                if (lag > row) continue;
                var weight = fromBits(taps[if (use_dynamic) tap * channels + c else c * 4 + tap]);
                if (use_dynamic) weight += fromBits(dynamic[(row * heads + c / head_size) * 4 + tap]);
                sum = @mulAdd(f32, fromBits(x[(row - lag) * channels + c]), weight, sum);
            }
            const index = row * channels + c;
            const expected = bf16((sum + fromBits(x[index])) * scale);
            const actual = std.mem.readInt(u16, host.constBytes()[index * 2 ..][0..2], .little);
            try std.testing.expectEqual(expected, actual);
        };
    }
}

const residual = @import("ops/cuda/residual_block_mix_bf16.zig");
const residual_width = 2304;
const residual_rank = 64;

fn wave(index: usize, salt: usize, amplitude: f32) f32 {
    const x: f32 = @floatFromInt(index *% 2654435761 % 100003 + salt * 7919);
    return @sin(x * 0.0137 + @as(f32, @floatFromInt(salt))) * amplitude;
}

fn uploadValues(ctx: *Context, comptime dtype: enum { f32, bf16 }, count: usize, salt: usize, amplitude: f32) !buffer.DeviceBuffer {
    const allocator = std.testing.allocator;
    switch (dtype) {
        .f32 => {
            const host = try allocator.alloc(f32, count);
            defer allocator.free(host);
            for (host, 0..) |*v, i| v.* = wave(i, salt, amplitude);
            return upload(ctx, std.mem.sliceAsBytes(host));
        },
        .bf16 => {
            const host = try allocator.alloc(u16, count);
            defer allocator.free(host);
            for (host, 0..) |*v, i| v.* = bf16(wave(i, salt, amplitude));
            return upload(ctx, std.mem.sliceAsBytes(host));
        },
    }
}

fn downloadBytes(ctx: *Context, device: buffer.DeviceBuffer, len: usize) ![]u8 {
    const out = try std.testing.allocator.alloc(u8, len);
    errdefer std.testing.allocator.free(out);
    var host = try buffer.HostBuffer.alloc(ctx, len);
    defer host.free(ctx);
    try (try device.borrowRange(0, len)).copyToHost(ctx, host.bytes());
    try ctx.synchronize();
    @memcpy(out, host.constBytes());
    return out;
}

fn relativeL2(comptime T: type, a: []const u8, b: []const u8) f64 {
    const x = std.mem.bytesAsSlice(T, a);
    const y = std.mem.bytesAsSlice(T, b);
    var diff: f64 = 0;
    var norm: f64 = 0;
    for (x, y) |p, q| {
        const u: f64 = if (T == u16) fromBits(p) else p;
        const v: f64 = if (T == u16) fromBits(q) else q;
        diff += (u - v) * (u - v);
        norm += v * v;
    }
    return @sqrt(diff / @max(norm, 1e-30));
}

/// Row-major sources of a depth mix, a gated controller and their
/// adjoints over `rows` rows. Each row's values depend only on the row, so
/// row `r` is the same at every row count.
const ResidualCase = struct {
    rows: u32,
    blocks: buffer.DeviceBuffer,
    last: buffer.DeviceBuffer,
    addend: buffer.DeviceBuffer,
    query: buffer.DeviceBuffer,
    gamma: buffer.DeviceBuffer,
    dest: buffer.DeviceBuffer,
    down: buffer.DeviceBuffer,
    gates: buffer.DeviceBuffer,
    upstream: buffer.DeviceBuffer,
    gain: buffer.DeviceBuffer,
    forget: buffer.DeviceBuffer,

    const sources = 5;

    fn init(ctx: *Context, row_count: u32) !ResidualCase {
        const allocator = std.testing.allocator;
        const values = @as(usize, row_count) * residual_width;
        // Blocks are [sources - 1, rows, width]: fill per (source, row).
        const blocks_host = try allocator.alloc(u16, (sources - 1) * values);
        defer allocator.free(blocks_host);
        for (0..sources - 1) |s| for (0..row_count) |r| for (0..residual_width) |c| {
            blocks_host[(s * row_count + r) * residual_width + c] = bf16(wave(r * residual_width + c, 10 + s, 2.0 + @as(f32, @floatFromInt(s))));
        };
        return .{
            .rows = row_count,
            .blocks = try upload(ctx, std.mem.sliceAsBytes(blocks_host)),
            .last = try uploadValues(ctx, .bf16, values, 3, 1.5),
            .addend = try uploadValues(ctx, .bf16, values, 4, 0.5),
            .query = try uploadValues(ctx, .f32, residual_width, 5, 1.0),
            .gamma = try uploadValues(ctx, .bf16, residual_width, 6, 1.0),
            .dest = try uploadValues(ctx, .f32, values, 7, 3.0),
            .down = try uploadValues(ctx, .bf16, residual_rank * 2 * residual_width, 8, 0.05),
            .gates = try uploadValues(ctx, .bf16, 2 * residual_width * residual_rank, 9, 0.2),
            .upstream = try uploadValues(ctx, .f32, values, 12, 1.0),
            .gain = try uploadValues(ctx, .f32, values, 13, 2.0),
            .forget = try uploadValues(ctx, .f32, values, 14, 2.0),
        };
    }

    fn deinit(self: *ResidualCase, ctx: *Context) void {
        inline for (.{ "blocks", "last", "addend", "query", "gamma", "dest", "down", "gates", "upstream", "gain", "forget" }) |name| @field(self, name).free(ctx);
    }

    fn shape(self: ResidualCase) residual.Shape {
        return .{ .rows = self.rows, .width = residual_width };
    }

    /// BF16 normalized mix, F32 mix, controller output: one byte slice each.
    fn forwards(self: ResidualCase, ctx: *Context, module: *residual.Module) ![3][]u8 {
        const values = @as(usize, self.rows) * residual_width;
        var normed = try buffer.DeviceBuffer.alloc(ctx, values * 2);
        defer normed.free(ctx);
        var mixed = try buffer.DeviceBuffer.alloc(ctx, values * 4);
        defer mixed.free(ctx);
        try module.mixAndNorm(ctx, self.shape(), self.blocks, self.last, self.addend, sources, self.query, self.gamma, 1e-5, normed);
        try module.mix(ctx, self.shape(), self.blocks, self.last, .{}, sources, self.query, mixed);
        var rank_rows = try buffer.DeviceBuffer.alloc(ctx, @as(usize, self.rows) * residual_rank * 2);
        defer rank_rows.free(ctx);
        var message = try buffer.DeviceBuffer.alloc(ctx, values * 4);
        defer message.free(ctx);
        var blended = try buffer.DeviceBuffer.alloc(ctx, values * 4);
        defer blended.free(ctx);
        var controlled = try buffer.DeviceBuffer.alloc(ctx, values * 2);
        defer controlled.free(ctx);
        try module.controller(ctx, .{
            .shape = self.shape(),
            .rank = residual_rank,
            .first = try self.blocks.borrowRange(0, values * 2),
            .second = self.last,
            .query = self.query,
            .destination = self.dest,
            .down = self.down,
            .gates = self.gates,
            .gamma = self.gamma,
            .epsilon = 1e-5,
            .rank_rows = rank_rows,
            .message = message,
            .blended = blended,
            .output = controlled,
        });
        return .{ try downloadBytes(ctx, normed, values * 2), try downloadBytes(ctx, mixed, values * 4), try downloadBytes(ctx, controlled, values * 2) };
    }
};

test "CUDA row-of-eight residual mix and controller give each row the same bits at one to eight rows" {
    var ctx = try Context.initDefault();
    defer ctx.deinit();
    var module: residual.Module = .{ .row8 = true };
    defer module.deinit(&ctx);
    var reference = try ResidualCase.init(&ctx, 8);
    defer reference.deinit(&ctx);
    const wide = try reference.forwards(&ctx, &module);
    defer for (wide) |bytes| std.testing.allocator.free(bytes);
    for (1..8) |row_count| {
        var case = try ResidualCase.init(&ctx, @intCast(row_count));
        defer case.deinit(&ctx);
        const narrow = try case.forwards(&ctx, &module);
        defer for (narrow) |bytes| std.testing.allocator.free(bytes);
        for (narrow, wide, [_][]const u8{ "mix norm", "mix", "controller" }) |got, want, name| {
            if (!std.mem.eql(u8, got, want[0..got.len])) {
                std.debug.print("row-of-eight {s} at {d} rows differs from the same rows of an eight-row launch\n", .{ name, row_count });
                return error.TestUnexpectedResult;
            }
        }
    }
    // The 128-thread kernels sum in another order: close, not equal.
    var block128: residual.Module = .{ .row8 = false };
    defer block128.deinit(&ctx);
    const values = 8 * residual_width;
    var normed = try buffer.DeviceBuffer.alloc(&ctx, values * 2);
    defer normed.free(&ctx);
    var mixed = try buffer.DeviceBuffer.alloc(&ctx, values * 4);
    defer mixed.free(&ctx);
    try block128.mixAndNorm(&ctx, reference.shape(), reference.blocks, reference.last, reference.addend, ResidualCase.sources, reference.query, reference.gamma, 1e-5, normed);
    try block128.mix(&ctx, reference.shape(), reference.blocks, reference.last, .{}, ResidualCase.sources, reference.query, mixed);
    const old_normed = try downloadBytes(&ctx, normed, values * 2);
    defer std.testing.allocator.free(old_normed);
    const old_mixed = try downloadBytes(&ctx, mixed, values * 4);
    defer std.testing.allocator.free(old_mixed);
    try std.testing.expect(relativeL2(u16, wide[0], old_normed) < 4e-3);
    try std.testing.expect(relativeL2(f32, wide[1], old_mixed) < 1e-5);
}

test "CUDA row-of-eight residual controller follows an F64 reference" {
    var ctx = try Context.initDefault();
    defer ctx.deinit();
    var module: residual.Module = .{ .row8 = true };
    defer module.deinit(&ctx);
    var case = try ResidualCase.init(&ctx, 2);
    defer case.deinit(&ctx);
    const got = try case.forwards(&ctx, &module);
    defer for (got) |bytes| std.testing.allocator.free(bytes);
    const values = 2 * residual_width;
    const allocator = std.testing.allocator;
    const bytes = .{
        try downloadBytes(&ctx, case.blocks, values * 2),                           try downloadBytes(&ctx, case.last, values * 2),                              try downloadBytes(&ctx, case.query, residual_width * 4), try downloadBytes(&ctx, case.dest, values * 4),
        try downloadBytes(&ctx, case.down, residual_rank * 2 * residual_width * 2), try downloadBytes(&ctx, case.gates, 2 * residual_width * residual_rank * 2), try downloadBytes(&ctx, case.gamma, residual_width * 2),
    };
    defer inline for (bytes) |b| allocator.free(b);
    const first = std.mem.bytesAsSlice(u16, bytes[0]);
    const second = std.mem.bytesAsSlice(u16, bytes[1]);
    const query = std.mem.bytesAsSlice(f32, bytes[2]);
    const dest = std.mem.bytesAsSlice(f32, bytes[3]);
    const down = std.mem.bytesAsSlice(u16, bytes[4]);
    const gates = std.mem.bytesAsSlice(u16, bytes[5]);
    const gamma = std.mem.bytesAsSlice(u16, bytes[6]);
    const output = std.mem.bytesAsSlice(u16, got[2]);
    const w: f64 = residual_width;
    var diff: f64 = 0;
    var norm: f64 = 0;
    for (0..2) |row| {
        const at = row * residual_width;
        var dot = [2]f64{ 0, 0 };
        var sq = [2]f64{ 0, 0 };
        var dsq: f64 = 0;
        for (0..residual_width) |c| {
            const x = [2]f64{ fromBits(first[at + c]), fromBits(second[at + c]) };
            for (0..2) |s| {
                dot[s] += x[s] * query[c] / @sqrt(w);
                sq[s] += x[s] * x[s];
            }
            dsq += @as(f64, dest[at + c]) * dest[at + c];
        }
        var inv: [2]f64 = undefined;
        var logit: [2]f64 = undefined;
        for (0..2) |s| {
            inv[s] = 1 / @sqrt(sq[s] / w + 1e-6);
            logit[s] = dot[s] * inv[s];
        }
        const m = @max(logit[0], logit[1]);
        const e = [2]f64{ @exp(logit[0] - m), @exp(logit[1] - m) };
        const weight = [2]f64{ inv[0] * e[0] / (e[0] + e[1]), inv[1] * e[1] / (e[0] + e[1]) };
        const message = try allocator.alloc(f64, residual_width);
        defer allocator.free(message);
        var msq: f64 = 0;
        for (message, 0..) |*v, c| {
            v.* = fromBits(first[at + c]) * weight[0] + fromBits(second[at + c]) * weight[1];
            msq += v.* * v.*;
        }
        const dn = 1 / @sqrt(dsq / w + 1e-6);
        const mn = 1 / @sqrt(msq / w + 1e-6);
        var hidden: [residual_rank]f64 = undefined;
        for (&hidden, 0..) |*h, r| {
            var acc: f64 = 0;
            for (0..residual_width) |c| {
                acc += fromBits(bf16(@floatCast(dest[at + c] * dn))) * fromBits(down[r * 2 * residual_width + c]);
                acc += fromBits(bf16(@floatCast(message[c] * mn))) * fromBits(down[r * 2 * residual_width + residual_width + c]);
            }
            h.* = fromBits(bf16(@floatCast(acc)));
        }
        const x = try allocator.alloc(f64, residual_width);
        defer allocator.free(x);
        var xsq: f64 = 0;
        for (x, 0..) |*v, c| {
            var gain: f64 = 0;
            var forget: f64 = 0;
            for (hidden, 0..) |h, r| {
                gain += h * fromBits(gates[c * residual_rank + r]);
                forget += h * fromBits(gates[(residual_width + c) * residual_rank + r]);
            }
            v.* = (1 - std.math.tanh(forget)) * dest[at + c] + std.math.tanh(gain) * message[c];
            xsq += v.* * v.*;
        }
        const xn = 1 / @sqrt(xsq / w + 1e-5);
        for (x, 0..) |v, c| {
            const want = v * xn * fromBits(gamma[c]);
            const have: f64 = fromBits(output[at + c]);
            diff += (want - have) * (want - have);
            norm += want * want;
        }
    }
    try std.testing.expect(@sqrt(diff / norm) < 1e-2);
}

test "CUDA row-of-eight residual adjoints follow the 128-thread adjoints" {
    var ctx = try Context.initDefault();
    defer ctx.deinit();
    var fast: residual.Module = .{ .row8 = true };
    defer fast.deinit(&ctx);
    var block128: residual.Module = .{ .row8 = false };
    defer block128.deinit(&ctx);
    var case = try ResidualCase.init(&ctx, 3);
    defer case.deinit(&ctx);
    const values: usize = 3 * residual_width;
    const allocator = std.testing.allocator;
    var outputs: [2][]u8 = undefined;
    // Depth mix adjoint, with and without the norm.
    for ([_]bool{ true, false }) |normed| {
        for ([_]*residual.Module{ &fast, &block128 }, 0..) |module, arm| {
            var gradients = try buffer.DeviceBuffer.alloc(&ctx, ResidualCase.sources * values * 4);
            defer gradients.free(&ctx);
            try module.mixInputVjp(&ctx, .{
                .shape = case.shape(),
                .blocks = case.blocks,
                .last = case.last,
                .addend = case.addend,
                .sources = ResidualCase.sources,
                .query = case.query,
                .gamma = if (normed) case.gamma else .{},
                .epsilon = 1e-5,
                .upstream = case.upstream,
                .output = gradients,
            });
            outputs[arm] = try downloadBytes(&ctx, gradients, ResidualCase.sources * values * 4);
        }
        defer for (outputs) |b| allocator.free(b);
        const err = relativeL2(f32, outputs[0], outputs[1]);
        if (err >= 1e-5) std.debug.print("mix adjoint normed={} relative L2 {e}\n", .{ normed, err });
        try std.testing.expect(err < 1e-5);
    }
    // Blend adjoint: four planes.
    for ([_]*residual.Module{ &fast, &block128 }, 0..) |module, arm| {
        var planes = try buffer.DeviceBuffer.alloc(&ctx, 4 * values * 4);
        defer planes.free(&ctx);
        try module.blendInputVjp(&ctx, .{
            .shape = case.shape(),
            .input = case.dest,
            .message = case.gain,
            .gain = case.gain,
            .forget = case.forget,
            .gamma = case.gamma,
            .epsilon = 1e-5,
            .upstream = case.upstream,
            .output = .{ try planes.borrowRange(0, values * 4), try planes.borrowRange(values * 4, values * 4), try planes.borrowRange(2 * values * 4, values * 4), try planes.borrowRange(3 * values * 4, values * 4) },
        });
        outputs[arm] = try downloadBytes(&ctx, planes, 4 * values * 4);
    }
    {
        defer for (outputs) |b| allocator.free(b);
        try std.testing.expect(relativeL2(f32, outputs[0], outputs[1]) < 1e-5);
    }
    // Pair adjoint accumulates into its outputs.
    var pair_upstream = try uploadValues(&ctx, .f32, 2 * values, 21, 1.0);
    defer pair_upstream.free(&ctx);
    for ([_]*residual.Module{ &fast, &block128 }, 0..) |module, arm| {
        var planes = try uploadValues(&ctx, .f32, 2 * values, 22, 0.5);
        defer planes.free(&ctx);
        try module.accumulatePairInputVjp(&ctx, case.shape(), .{ case.dest, case.gain }, pair_upstream, .{ try planes.borrowRange(0, values * 4), try planes.borrowRange(values * 4, values * 4) });
        outputs[arm] = try downloadBytes(&ctx, planes, 2 * values * 4);
    }
    {
        defer for (outputs) |b| allocator.free(b);
        try std.testing.expect(relativeL2(f32, outputs[0], outputs[1]) < 1e-5);
    }
    // The resident pair and blend forwards.
    var pair = try buffer.DeviceBuffer.alloc(&ctx, 2 * values * 2);
    defer pair.free(&ctx);
    var message = try buffer.DeviceBuffer.alloc(&ctx, values * 4);
    defer message.free(&ctx);
    var blended = try buffer.DeviceBuffer.alloc(&ctx, values * 2);
    defer blended.free(&ctx);
    var forward: [2][3][]u8 = undefined;
    for ([_]*residual.Module{ &fast, &block128 }, 0..) |module, arm| {
        try module.mixPair(&ctx, case.shape(), try case.blocks.borrowRange(0, values * 2), case.last, case.query, case.dest, message, pair);
        try module.blend(&ctx, case.shape(), case.dest, message, case.gain, case.forget, case.gamma, 1e-5, blended);
        forward[arm] = .{ try downloadBytes(&ctx, pair, 2 * values * 2), try downloadBytes(&ctx, message, values * 4), try downloadBytes(&ctx, blended, values * 2) };
    }
    defer for (forward) |set| for (set) |b| allocator.free(b);
    try std.testing.expect(relativeL2(u16, forward[0][0], forward[1][0]) < 4e-3);
    try std.testing.expect(relativeL2(f32, forward[0][1], forward[1][1]) < 1e-5);
    try std.testing.expect(relativeL2(u16, forward[0][2], forward[1][2]) < 4e-3);
}

test "CUDA row-of-eight residual three controllers equal three one-row controllers" {
    var ctx = try Context.initDefault();
    defer ctx.deinit();
    var module: residual.Module = .{ .row8 = true };
    defer module.deinit(&ctx);
    var case = try ResidualCase.init(&ctx, 3);
    defer case.deinit(&ctx);
    const width: usize = residual_width;
    const matrix_bytes = residual_rank * width * 4;
    var downs = try uploadValues(&ctx, .bf16, 3 * residual_rank * 2 * width, 31, 0.05);
    defer downs.free(&ctx);
    var gates = try uploadValues(&ctx, .bf16, 3 * 2 * width * residual_rank, 32, 0.2);
    defer gates.free(&ctx);
    var gammas = try uploadValues(&ctx, .bf16, 3 * width, 33, 1.0);
    defer gammas.free(&ctx);
    var queries = try uploadValues(&ctx, .f32, 3 * width, 34, 1.0);
    defer queries.free(&ctx);
    var rank_rows = try buffer.DeviceBuffer.alloc(&ctx, 3 * residual_rank * 2);
    defer rank_rows.free(&ctx);
    var messages = try buffer.DeviceBuffer.alloc(&ctx, 3 * width * 4);
    defer messages.free(&ctx);
    var blended = try buffer.DeviceBuffer.alloc(&ctx, 3 * width * 4);
    defer blended.free(&ctx);
    var output = try buffer.DeviceBuffer.alloc(&ctx, 3 * width * 2);
    defer output.free(&ctx);
    const first = try case.blocks.borrowRange(0, width * 2);
    const second = try case.last.borrowRange(0, width * 2);
    const destination = try case.dest.borrowRange(0, width * 4);
    var three: residual.Module.ControllerThree = .{
        .width = residual_width,
        .rank = residual_rank,
        .first = first,
        .second = second,
        .destination = destination,
        .queries = undefined,
        .downs = undefined,
        .gates = undefined,
        .gammas = undefined,
        .epsilon = 1e-5,
        .rank_rows = rank_rows,
        .messages = messages,
        .blended = blended,
        .output = output,
    };
    for (0..3) |c| {
        three.queries[c] = try queries.borrowRange(c * width * 4, width * 4);
        three.downs[c] = try downs.borrowRange(c * matrix_bytes, matrix_bytes);
        three.gates[c] = try gates.borrowRange(c * matrix_bytes, matrix_bytes);
        three.gammas[c] = try gammas.borrowRange(c * width * 2, width * 2);
    }
    try module.controllerThree(&ctx, three);
    const together = try downloadBytes(&ctx, output, 3 * width * 2);
    defer std.testing.allocator.free(together);
    for (0..3) |c| {
        try module.controller(&ctx, .{
            .shape = .{ .rows = 1, .width = residual_width },
            .rank = residual_rank,
            .first = first,
            .second = second,
            .query = three.queries[c],
            .destination = destination,
            .down = three.downs[c],
            .gates = three.gates[c],
            .gamma = three.gammas[c],
            .epsilon = 1e-5,
            .rank_rows = try rank_rows.borrowRange(0, residual_rank * 2),
            .message = try messages.borrowRange(0, width * 4),
            .blended = try blended.borrowRange(0, width * 4),
            .output = try output.borrowRange(c * width * 2, width * 2),
        });
    }
    const alone = try downloadBytes(&ctx, output, 3 * width * 2);
    defer std.testing.allocator.free(alone);
    try std.testing.expectEqualSlices(u8, alone, together);
}
