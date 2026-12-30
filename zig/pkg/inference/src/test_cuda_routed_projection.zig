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
const checkpoint = @import("architectures/inkling2_checkpoint.zig");
const buffer = @import("ops/cuda/buffer.zig");
const Context = @import("ops/cuda/context.zig").CudaContext;
const projection = @import("ops/cuda/routed_block_scaled_projection.zig");

const width = 16;
const ids = [_]u32{ 1, 0, 1, 2 };
const row_count = ids.len;

fn e2m1(bits: u8) f64 {
    const values = [_]f64{ 0, 0.5, 1, 1.5, 2, 3, 4, 6 };
    return if (bits & 8 == 0) values[bits & 7] else -values[bits & 7];
}

fn e4m3(bits: u8) f64 {
    const exponent = (bits & 127) / 8;
    const mantissa: f64 = @floatFromInt(bits & 7);
    const value = if (exponent == 0) mantissa / 512 else @exp2(@as(f64, @floatFromInt(exponent)) - 7) * (1 + mantissa / 8);
    return if (bits & 128 == 0) value else -value;
}

fn bf16(value: f64) u16 {
    const bits: u32 = @bitCast(@as(f32, @floatCast(value)));
    return @truncate((bits +% 0x7fff +% ((bits >> 16) & 1)) >> 16);
}

fn widen(bits: u16) f32 {
    return @bitCast(@as(u32, bits) << 16);
}

fn mxfp8RoundTripUniform(value: f64) f64 {
    if (value == 0) return 0;
    const scale = @exp2(@ceil(@log2(@abs(value) / 448)));
    const normalized = @abs(value) / scale;
    var min_error: f64 = std.math.inf(f64);
    var selected: u8 = 0;
    for (0..127) |code| {
        const distance = @abs(normalized - e4m3(@intCast(code)));
        if (distance < min_error or (distance == min_error and code % 2 == 0)) {
            selected = @intCast(code);
            min_error = distance;
        }
    }
    return widen(bf16(e4m3(selected) * scale * @as(f64, if (value < 0) -1 else 1)));
}

fn expand(format: projection.Format, data: []const u8, scales: []const u8, i: usize) f64 {
    return switch (format) {
        .nvfp4 => e2m1(if (i % 2 == 0) data[i / 2] else data[i / 2] >> 4) * e4m3(scales[i / 16]),
        .q8_0 => unreachable,
        .mxfp8 => blk: {
            const scale = @exp2(@as(f64, @floatFromInt(scales[i / 32])) - 127);
            break :blk widen(bf16(e4m3(data[i]) * scale));
        },
    };
}

fn upload(ctx: *Context, bytes: []const u8) !buffer.DeviceBuffer {
    var staging = try buffer.HostBuffer.alloc(ctx, bytes.len);
    defer staging.free(ctx);
    @memcpy(staging.bytes(), bytes);
    var device = try buffer.DeviceBuffer.alloc(ctx, bytes.len);
    errdefer device.free(ctx);
    try device.copyFromHost(ctx, staging.constBytes());
    try ctx.synchronize();
    return device;
}

fn sampledRows(allocator: std.mem.Allocator, tensor: []const u8, columns: usize, row_bytes: usize) ![]u8 {
    const expert_stride = columns * row_bytes;
    const bytes = try allocator.alloc(u8, 2 * width * row_bytes);
    const selected_bytes = width * row_bytes;
    @memcpy(bytes[0..selected_bytes], tensor[0..selected_bytes]);
    @memcpy(bytes[selected_bytes..], tensor[expert_stride..][0..selected_bytes]);
    return bytes;
}

fn check(ctx: *Context, module: *projection.Module, source: *const checkpoint.Checkpoint, layer: usize, name: checkpoint.Projection) !void {
    const allocator = std.testing.allocator;
    const tensor = try source.experts(layer, name);
    const fp4 = tensor.format == .nvfp4;
    const format: projection.Format = if (fp4) .nvfp4 else .mxfp8;
    const config = source.config.value.text_config;
    const k = if (name == .w13) config.hidden_size else config.intermediate_size;
    const columns = if (name == .w13) 2 * config.intermediate_size else config.hidden_size;
    const packed_width: usize = if (fp4) k / 2 else k;
    const groups: usize = k / @as(u16, if (fp4) 16 else 32);
    const weights = try sampledRows(allocator, tensor.weights, columns, packed_width);
    defer allocator.free(weights);
    const scales = try sampledRows(allocator, tensor.block_scales, columns, groups);
    defer allocator.free(scales);

    const activation = try allocator.alloc(u8, row_count * packed_width);
    defer allocator.free(activation);
    const activation_scales = try allocator.alloc(u8, row_count * groups);
    defer allocator.free(activation_scales);
    for (activation, 0..) |*bits, i|
        bits.* = if (fp4) @truncate(i * 131 + i / 8) else @intCast(40 + (i * 13 + i / 17) % 24 + (i % 3) / 2 * 128);
    for (activation_scales, 0..) |*bits, i|
        bits.* = if (fp4) @intCast(48 + i % 12) else @intCast(125 + i % 5);
    const outer = [_]f32{ 0.75, 1.25, -0.625, 0 };
    const bytes = [_][]const u8{ activation, activation_scales, weights, scales, std.mem.sliceAsBytes(&ids), std.mem.sliceAsBytes(&outer) };
    var device: [bytes.len]buffer.DeviceBuffer = @splat(.{});
    defer for (&device) |*d| d.free(ctx);
    for (&device, bytes) |*d, src| d.* = try upload(ctx, src);
    var output = try buffer.DeviceBuffer.alloc(ctx, row_count * width * 2);
    defer output.free(ctx);
    var readback = try buffer.HostBuffer.alloc(ctx, output.len);
    defer readback.free(ctx);
    var resident: projection.PackedWeights = .{ .values = device[2], .scales = device[3] };
    device[2] = .{};
    device[3] = .{};
    defer resident.values.free(ctx);
    defer resident.scales.free(ctx);
    try module.interleaveWeights(ctx, &resident, format, k, width, 2);
    try module.run(ctx, .{
        .format = format,
        .activation = device[0],
        .activation_block_scale = device[1],
        .weight = resident.values,
        .weight_block_scale = resident.scales,
        .interleaved = resident.interleaved,
        .expert_ids = device[4],
        .row_outer_scale = device[5],
        .output = output,
        .rows = row_count,
        .in_dim = k,
        .out_dim = width,
        .expert_count = 2,
    });
    try output.copyToHost(ctx, readback.bytes());
    try ctx.synchronize();
    var exact: usize = 0;
    for (ids, 0..) |expert, row| for (0..width) |col| {
        const bits = std.mem.readInt(u16, readback.constBytes()[(row * width + col) * 2 ..][0..2], .little);
        if (expert >= 2) {
            try std.testing.expectEqual(@as(u16, 0), bits);
            continue;
        }
        const weight_row = expert * width + col;
        var sum: f64 = 0;
        for (0..k) |i| {
            const av = expand(format, activation[row * packed_width ..], activation_scales[row * groups ..], i);
            const wv = expand(format, weights[weight_row * packed_width ..], scales[weight_row * groups ..], i);
            sum += av * wv;
        }
        const expected = bf16(if (fp4) sum * outer[row] else sum);
        exact += @intFromBool(expected == bits);
        const difference: f32 = @abs(widen(expected) - widen(bits));
        try std.testing.expect(difference <= @abs(widen(expected)) * 0.008 + 1e-6);
    };
    std.debug.print("routed projection {s} {s} k={d} n={d} interleaved={} exact={d}/{d} plus masked row\n", .{ @tagName(format), @tagName(name), k, width, resident.interleaved, exact, (row_count - 1) * width });

    if (!resident.interleaved) return;
    const repeat = 2;
    const input_rows = row_count / repeat;
    const input = try allocator.alloc(u16, @as(usize, input_rows) * k);
    defer allocator.free(input);
    for (input, 0..) |*bits, i| {
        const value: f64 = @floatFromInt(@as(i32, @intCast((i * 73 + i / 17) % 129)) - 64);
        bits.* = bf16(value / 64);
    }
    var input_device = try upload(ctx, std.mem.sliceAsBytes(input));
    defer input_device.free(ctx);
    if (tensor.outer_amax) |amax| resident.amax = try upload(ctx, amax[0..8]);
    defer resident.amax.free(ctx);
    if (tensor.outer_denominator) |denominator| resident.denominator = try upload(ctx, denominator);
    defer resident.denominator.free(ctx);
    try module.runBf16(ctx, .{
        .format = format,
        .input = input_device,
        .weights = resident,
        .expert_ids = device[4],
        .output = output,
        .input_rows = input_rows,
        .repeat = repeat,
        .in_dim = k,
        .out_dim = width,
        .expert_count = 2,
    });
    try output.copyToHost(ctx, readback.bytes());
    try ctx.synchronize();
    exact = 0;
    for (ids, 0..) |expert, row| {
        const factor: f32 = if (fp4 and expert < 2) blk: {
            const amax: f32 = @bitCast(std.mem.readInt(u32, tensor.outer_amax.?[expert * 4 ..][0..4], .little));
            const denominator: f32 = @bitCast(std.mem.readInt(u32, tensor.outer_denominator.?[0..4], .little));
            break :blk amax / denominator;
        } else 1;
        for (0..width) |col| {
            const bits = std.mem.readInt(u16, readback.constBytes()[(row * width + col) * 2 ..][0..2], .little);
            if (expert >= 2) {
                try std.testing.expectEqual(@as(u16, 0), bits);
                continue;
            }
            const weight_row = expert * width + col;
            var sum: f64 = 0;
            for (0..k) |i| {
                const weight = expand(format, weights[weight_row * packed_width ..], scales[weight_row * groups ..], i);
                sum += @as(f64, widen(input[row / repeat * k + i])) * widen(bf16(weight * factor));
            }
            const expected = bf16(sum);
            exact += @intFromBool(expected == bits);
            const difference: f32 = @abs(widen(expected) - widen(bits));
            try std.testing.expect(difference <= @abs(widen(expected)) * 0.008 + 1e-6);
        }
    }
    std.debug.print("routed BF16-input projection {s} {s} exact={d}/{d} plus masked row\n", .{ @tagName(format), @tagName(name), exact, (row_count - 1) * width });
}

fn checkQuantize(ctx: *Context, module: *projection.Module, format: projection.Format) !void {
    const fp4 = format == .nvfp4;
    const k = 32;
    var input: [2 * k]u16 = @splat(0);
    for (input[0..k], 0..) |*bits, i| bits.* = bf16(if (i % 2 == 0) 1.0 else -1.0);
    const amax = [_]f32{ 2, 4 };
    const denominator = [_]f32{2};
    const inputs = [_][]const u8{ std.mem.sliceAsBytes(&input), std.mem.sliceAsBytes(&ids), std.mem.sliceAsBytes(&amax), std.mem.sliceAsBytes(&denominator) };
    var inputs_device: [inputs.len]buffer.DeviceBuffer = @splat(.{});
    defer for (&inputs_device) |*d| d.free(ctx);
    for (&inputs_device, inputs) |*d, bytes| d.* = try upload(ctx, bytes);
    const row_bytes: usize = if (fp4) k / 2 else k;
    const groups: usize = if (fp4) 2 else 1;
    const values_size = row_count * row_bytes;
    const scale_size = row_count * groups;
    var values = try buffer.DeviceBuffer.alloc(ctx, values_size);
    defer values.free(ctx);
    var scales = try buffer.DeviceBuffer.alloc(ctx, scale_size);
    defer scales.free(ctx);
    var outer = try buffer.DeviceBuffer.alloc(ctx, if (fp4) row_count * 4 else 0);
    defer outer.free(ctx);
    var download = try buffer.HostBuffer.alloc(ctx, values_size + scale_size + outer.len);
    defer download.free(ctx);
    try module.quantize(ctx, .{
        .format = format,
        .input = inputs_device[0],
        .expert_ids = inputs_device[1],
        .weight_amax = inputs_device[2],
        .weight_denominator = inputs_device[3],
        .activation = values,
        .activation_block_scale = scales,
        .row_outer_scale = outer,
        .input_rows = 2,
        .repeat = 2,
        .width = k,
        .expert_count = 2,
    });
    try values.copyToHost(ctx, download.bytes()[0..values_size]);
    try scales.copyToHost(ctx, download.bytes()[values_size..][0..scale_size]);
    try outer.copyToHost(ctx, download.bytes()[values_size + scale_size ..]);
    try ctx.synchronize();
    for (download.constBytes()[0..values_size], 0..) |byte, i| {
        const expected: u8 = if (i >= 2 * row_bytes) 0 else if (fp4) 0xf7 else if (i % 2 == 0) 120 else 248;
        try std.testing.expectEqual(expected, byte);
    }
    for (download.constBytes()[values_size..][0..scale_size], 0..) |byte, i| {
        const expected: u8 = if (i >= 2 * groups) 0 else if (fp4) 120 else 119;
        try std.testing.expectEqual(expected, byte);
    }
    if (fp4) {
        for ([_]f32{ 4.0 / 3072.0, 2.0 / 3072.0, 0, 0 }, 0..) |expected, i| {
            const bits = std.mem.readInt(u32, download.constBytes()[values_size + scale_size + 4 * i ..][0..4], .little);
            try std.testing.expectEqual(expected, @as(f32, @bitCast(bits)));
        }
    }
}

fn checkFfn(ctx: *Context, module: *projection.Module, format: projection.Format) !void {
    const w = 32;
    const fp4 = format == .nvfp4;
    const row_bytes = if (fp4) @as(usize, w / 2) else w;
    const group_count = if (fp4) @as(usize, 2) else 1;
    var gate_up: [2 * 2 * w * w]u8 = undefined;
    var down: [2 * w * w]u8 = undefined;
    var gate_up_scale: [2 * 2 * w * 2]u8 = undefined;
    var down_scale: [2 * w * 2]u8 = undefined;
    for (0..2) |expert| {
        for (0..2 * w) |column| {
            const one = (column % 2 == 1) != (expert == 1);
            const val: u8 = if (fp4) (if (one) 0x22 else 0x11) else (if (one) 56 else 48);
            @memset(gate_up[(expert * 2 * w + column) * row_bytes ..][0..row_bytes], val);
        }
        const val: u8 = if (fp4) (if (expert == 1) 0x22 else 0x11) else (if (expert == 1) 56 else 48);
        @memset(down[expert * w * row_bytes ..][0 .. w * row_bytes], val);
    }
    @memset(&gate_up_scale, if (fp4) 56 else 127);
    @memset(&down_scale, if (fp4) 56 else 127);
    var input: [2 * w]u16 = @splat(0);
    input[0] = bf16(1);
    input[w] = bf16(-1);
    const logits = [_]f32{ 0, 0, 0, 4 };
    const bias = [_]f32{ 0.2, -0.2 };
    const amax = [_]f32{ 1, 1 };
    const denom = [_]f32{1};
    const input_bytes = [_][]const u8{
        std.mem.sliceAsBytes(&input),         std.mem.sliceAsBytes(&logits),               std.mem.sliceAsBytes(&bias),
        gate_up[0 .. 2 * 2 * w * row_bytes],  gate_up_scale[0 .. 2 * 2 * w * group_count], down[0 .. 2 * w * row_bytes],
        down_scale[0 .. 2 * w * group_count], std.mem.sliceAsBytes(&amax),                 std.mem.sliceAsBytes(&denom),
    };
    var device: [input_bytes.len]buffer.DeviceBuffer = @splat(.{});
    defer for (&device) |*d| d.free(ctx);
    for (&device, input_bytes) |*dst, bytes| dst.* = try upload(ctx, bytes);
    var readback = try buffer.HostBuffer.alloc(ctx, 2 * w * 2);
    defer readback.free(ctx);
    var output = try buffer.DeviceBuffer.alloc(ctx, readback.len);
    defer output.free(ctx);
    var request: projection.FfnRequest = .{
        .format = format,
        .input = device[0],
        .logits = device[1],
        .router_bias = device[2],
        .gate_up = .{ .values = device[3], .scales = device[4], .amax = device[7], .denominator = device[8] },
        .down = .{ .values = device[5], .scales = device[6], .amax = device[7], .denominator = device[8] },
        .output = output,
        .scratch = .{},
        .rows = 2,
        .hidden = w,
        .intermediate = w,
        .experts = 2,
        .topk = 2,
        .route_scale = 8,
        .gate_cap = 4,
        .up_cap = 25,
    };
    var scratch = try buffer.DeviceBuffer.alloc(ctx, try projection.ffnScratchBytes(request));
    defer scratch.free(ctx);
    request.scratch = scratch;
    for ([_]u32{ 2, 1 }) |topk| {
        request.topk = topk;
        try module.runFfn(ctx, request);
        try output.copyToHost(ctx, readback.bytes());
        try ctx.synchronize();
        for (0..2) |row| {
            const sign: f64 = if (row == 0) 1 else -1;
            const p1 = 1 / (1 + @exp(-@as(f64, logits[row * 2 + 1])));
            var expected: f64 = 0;
            for (0..2) |expert| {
                if (topk == 1 and expert != row) continue;
                const probability = if (topk == 1) 1 else (if (expert == 0) 0.5 else p1) / (0.5 + p1);
                const gate = sign * @as(f64, if (expert == 0) 0.5 else 1);
                const up = sign * @as(f64, if (expert == 0) 1 else 0.5);
                const down_weight: f64 = if (expert == 0) 0.5 else 1;
                const a = 4 * std.math.tanh(gate / 4) / (1 + @exp(-gate));
                const b = 25 * std.math.tanh(up / 25);
                const activated = widen(bf16(a * b * probability * 8));
                const down_input = if (fp4) activated else mxfp8RoundTripUniform(activated);
                expected += widen(bf16(w * down_weight * down_input));
            }
            expected = widen(bf16(expected));
            for (0..w) |i| {
                const bits = std.mem.readInt(u16, readback.constBytes()[(row * w + i) * 2 ..][0..2], .little);
                try std.testing.expectApproxEqRel(expected, @as(f64, widen(bits)), 0.01);
            }
        }
    }
}

test "CUDA routed block scaled projection against released Inkling tensors" {
    const dir = @import("antfly_platform").env.getenv("ANTFLY_INKLING2_MODEL_DIR") orelse return error.Inkling2FixtureRequired;
    var source = try checkpoint.Checkpoint.open(std.testing.allocator, dir);
    defer source.deinit();
    var ctx = try Context.initDefault();
    defer ctx.deinit();
    var module: projection.Module = .{};
    defer module.deinit(&ctx);
    for ([_]projection.Format{ .nvfp4, .mxfp8 }, [_]usize{ 0, 20 }) |format, layer| {
        try checkQuantize(&ctx, &module, format);
        try checkFfn(&ctx, &module, format);
        try check(&ctx, &module, &source, layer, .w13);
        try check(&ctx, &module, &source, layer, .w2);
    }
}

fn checkFrozenAdjoint(
    ctx: *Context,
    blas: *@import("ops/cuda/cublaslt.zig").CublasLt,
    module: *@import("ops/cuda/block_scaled_projection_training.zig").Module,
    model: *const checkpoint.Checkpoint,
    layer: usize,
    kind: checkpoint.Projection,
) !void {
    const allocator = std.testing.allocator;
    const training = @import("ops/cuda/block_scaled_projection_training.zig");
    const tensor = try model.experts(layer, kind);
    const text = model.config.value.text_config;
    const gate_up = kind == .w13;
    const fp4 = tensor.format == .nvfp4;
    const geometry: training.Geometry = .{
        .format = if (fp4) .nvfp4 else .mxfp8,
        .experts = 2,
        .in_dim = if (gate_up) text.hidden_size else text.intermediate_size,
        .out_dim = if (gate_up) @as(u32, text.intermediate_size) * 2 else text.hidden_size,
        .split_pairs = gate_up,
    };
    const k: usize = geometry.in_dim;
    const n: usize = geometry.out_dim;
    const elements = k * n;
    const packed_bytes = if (fp4) elements / 2 else elements;
    const scale = elements / @as(usize, if (fp4) 16 else 32);
    var weights: projection.PackedWeights = .{ .values = try upload(ctx, tensor.weights[0 .. packed_bytes * 2]), .scales = .{} };
    defer weights.values.free(ctx);
    weights.scales = try upload(ctx, tensor.block_scales[0 .. scale * 2]);
    defer weights.scales.free(ctx);
    defer weights.amax.free(ctx);
    defer weights.denominator.free(ctx);
    const outer: f32 = if (fp4) blk: {
        const amax = tensor.outer_amax.?[0..8];
        const denom = tensor.outer_denominator.?;
        weights.amax = try upload(ctx, amax);
        weights.denominator = try upload(ctx, denom);
        const factor: f32 = @bitCast(std.mem.readInt(u32, amax[4..8], .little));
        const divisor: f32 = @bitCast(std.mem.readInt(u32, denom[0..4], .little));
        break :blk factor / divisor;
    } else 1;

    const x = try allocator.alloc(u16, k);
    defer allocator.free(x);
    const dy = try allocator.alloc(u16, n);
    defer allocator.free(dy);
    for (x, 0..) |*v, i| v.* = bf16(@as(f64, @floatFromInt(@as(i32, @intCast(i % 17)) - 8)) / 16);
    for (dy, 0..) |*v, i| v.* = bf16(@as(f64, @floatFromInt(@as(i32, @intCast(i % 23)) - 11)) / 16);
    var input = try upload(ctx, std.mem.sliceAsBytes(x));
    defer input.free(ctx);
    var upstream = try upload(ctx, std.mem.sliceAsBytes(dy));
    defer upstream.free(ctx);
    var output = try buffer.DeviceBuffer.alloc(ctx, n * 2);
    defer output.free(ctx);
    var dx = try buffer.DeviceBuffer.alloc(ctx, k * 4);
    defer dx.free(ctx);
    var workspace = try buffer.DeviceBuffer.alloc(ctx, 8 * 1024 * 1024);
    defer workspace.free(ctx);
    var decoded = try buffer.DeviceBuffer.alloc(ctx, try geometry.expansionBytes());
    defer decoded.free(ctx);
    var request: training.Request = .{
        .geometry = geometry,
        .weight = weights,
        .expert = 1,
        .rows = 1,
        .input = input,
        .output = output,
        .expansion = decoded,
        .workspace = workspace,
    };
    try module.run(ctx, blas, request, .forward);
    request.input = upstream;
    request.output = dx;
    try module.run(ctx, blas, request, .input_gradient);

    var host_y = try buffer.HostBuffer.alloc(ctx, output.len);
    defer host_y.free(ctx);
    var host_dx = try buffer.HostBuffer.alloc(ctx, dx.len);
    defer host_dx.free(ctx);
    try output.copyToHost(ctx, host_y.bytes());
    try dx.copyToHost(ctx, host_dx.bytes());
    try ctx.synchronize();

    const raw = tensor.weights[packed_bytes .. packed_bytes * 2];
    const scales = tensor.block_scales[scale .. scale * 2];
    for ([_]usize{ 0, 1, n / 2 - 1, n / 2, n / 2 + 1, n - 1 }) |row| {
        const physical_row = if (gate_up) (row % (n / 2)) * 2 + row / (n / 2) else row;
        var sum: f64 = 0;
        for (x, 0..) |input_bits, i| {
            const w = widen(bf16(expand(geometry.format, raw, scales, physical_row * k + i) * outer));
            sum += @as(f64, widen(input_bits)) * w;
        }
        const actual = widen(std.mem.readInt(u16, host_y.constBytes()[row * 2 ..][0..2], .little));
        try std.testing.expectApproxEqAbs(@as(f64, widen(bf16(sum))), @as(f64, actual), @abs(sum) * 0.01 + 0.0001);
    }
    for ([_]usize{ 0, 1, 15, 16, k / 2, k - 1 }) |col| {
        var sum: f64 = 0;
        for (dy, 0..) |grad_bits, row| {
            const physical_row = if (gate_up) (row % (n / 2)) * 2 + row / (n / 2) else row;
            const w = widen(bf16(expand(geometry.format, raw, scales, physical_row * k + col) * outer));
            sum += @as(f64, widen(grad_bits)) * w;
        }
        const actual: f32 = @bitCast(std.mem.readInt(u32, host_dx.constBytes()[col * 4 ..][0..4], .little));
        try std.testing.expectApproxEqAbs(sum, @as(f64, actual), 0.0001);
    }
    std.debug.print("Frozen training projection {s} {s}: BF16 forward and F32 input adjoint matched CPU dots\n", .{ @tagName(geometry.format), @tagName(kind) });
}

test "CUDA routed block scaled projection training adjoints against released Inkling tensors" {
    const dir = @import("antfly_platform").env.getenv("ANTFLY_INKLING2_MODEL_DIR") orelse return error.Inkling2FixtureRequired;
    var source = try checkpoint.Checkpoint.open(std.testing.allocator, dir);
    defer source.deinit();
    var ctx = try Context.initDefault();
    defer ctx.deinit();
    var blas = try @import("ops/cuda/cublaslt.zig").CublasLt.openWithAllocator(std.testing.allocator, &ctx);
    defer blas.deinit();
    var module: @import("ops/cuda/block_scaled_projection_training.zig").Module = .{};
    defer module.deinit(&ctx);
    for ([_]usize{ 0, 20 }) |layer| {
        try checkFrozenAdjoint(&ctx, &blas, &module, &source, layer, .w13);
        try checkFrozenAdjoint(&ctx, &blas, &module, &source, layer, .w2);
    }
}

test "CUDA routed block scaled projection full Inkling MoE adjoint" {
    const env = @import("antfly_platform").env;
    const dir = env.getenv("ANTFLY_INKLING2_MODEL_DIR") orelse return error.Inkling2FixtureRequired;
    const export_dir = env.getenv("ANTFLY_INKLING2_MOE_BACKWARD_DIR");
    var source = try checkpoint.Checkpoint.open(std.testing.allocator, dir);
    defer source.deinit();
    var ctx = try Context.initDefault();
    defer ctx.deinit();
    var blas = try @import("ops/cuda/cublaslt.zig").CublasLt.openWithAllocator(std.testing.allocator, &ctx);
    defer blas.deinit();
    var staging: @import("ops/cuda/pinned_input_arena.zig").Arena = .{};
    defer staging.clear(&ctx) catch @panic("unable to drain routed training fixture uploads");
    const text = source.config.value.text_config;
    const rows = 4;
    const count = @as(usize, rows) * text.hidden_size;
    const x = try std.testing.allocator.alloc(u16, count);
    defer std.testing.allocator.free(x);
    const dy = try std.testing.allocator.alloc(f32, count);
    defer std.testing.allocator.free(dy);
    for (x, dy, 0..) |*value, *grad, i| {
        // Two nearby token rows exercise expert groups with multiple routes.
        const col = i % text.hidden_size;
        const row = i / text.hidden_size;
        const sample: f64 = @floatFromInt(@as(i32, @intCast((col * 59 + col / 17 + (row / 2) * 47) % 251)) - 125);
        value.* = bf16(sample / 96 + @as(f64, @floatFromInt(row % 2)) / 64);
        const seed: f32 = @floatFromInt(@as(i32, @intCast((i * 29 + i / 13) % 193)) - 96);
        grad.* = seed / 256;
    }
    var input = try upload(&ctx, std.mem.sliceAsBytes(x));
    defer input.free(&ctx);
    var upstream = try upload(&ctx, std.mem.sliceAsBytes(dy));
    defer upstream.free(&ctx);
    var result = try buffer.DeviceBuffer.alloc(&ctx, count * @sizeOf(f32));
    defer result.free(&ctx);
    var host_dx = try buffer.HostBuffer.alloc(&ctx, result.len);
    defer host_dx.free(&ctx);
    var forward = try buffer.DeviceBuffer.alloc(&ctx, count * @sizeOf(u16));
    defer forward.free(&ctx);
    var host_forward = try buffer.HostBuffer.alloc(&ctx, forward.len);
    defer host_forward.free(&ctx);
    var host_ids = try buffer.HostBuffer.alloc(&ctx, rows * @as(usize, text.num_experts_per_tok) * @sizeOf(u32));
    defer host_ids.free(&ctx);
    for ([_]usize{ 0, 20 }) |layer_index| {
        var layer = try @import("architectures/inkling2_moe_cuda.zig").Layer.load(&ctx, &source, &staging, layer_index);
        defer layer.deinit(&ctx);
        var backward = try @import("architectures/inkling2_moe_backward_cuda.zig").Workspace.init(&ctx, text, rows, layer.format);
        defer backward.deinit();
        try backward.forward(&blas, &layer, input, forward);
        try backward.run(&blas, &layer, input, upstream, result);
        try result.copyToHost(&ctx, host_dx.bytes());
        try forward.copyToHost(&ctx, host_forward.bytes());
        try backward.selectedExperts().copyIndexMetadataToHost(&ctx, host_ids.bytes());
        try ctx.synchronize();
        var norm: f64 = 0;
        for (std.mem.bytesAsSlice(f32, host_dx.constBytes())) |value| {
            try std.testing.expect(std.math.isFinite(value));
            norm += @as(f64, value) * value;
        }
        try std.testing.expect(norm > 0);
        if (export_dir) |path| {
            const io = std.testing.io;
            var root = try std.Io.Dir.cwd().openDir(io, path, .{});
            defer root.close(io);
            var name_buf: [24]u8 = undefined;
            const name = try std.fmt.bufPrint(&name_buf, "layer-{d}", .{layer_index});
            var output = try root.createDirPathOpen(io, name, .{});
            defer output.close(io);
            try output.writeFile(io, .{ .sub_path = "input.bf16", .data = std.mem.sliceAsBytes(x) });
            try output.writeFile(io, .{ .sub_path = "upstream.f32", .data = std.mem.sliceAsBytes(dy) });
            try output.writeFile(io, .{ .sub_path = "input_gradient.f32", .data = host_dx.constBytes() });
            try output.writeFile(io, .{ .sub_path = "output.bf16", .data = host_forward.constBytes() });
            try output.writeFile(io, .{ .sub_path = "selected_experts.u32", .data = host_ids.constBytes() });
        }
        std.debug.print("Routed input adjoint: layer {d} {s}, gradient L2 {d:.6}\n", .{ layer_index, @tagName(layer.format), @sqrt(norm) });
    }
}

test "CUDA routed block scaled projection wide expert tile matches the 64-column tile" {
    const allocator = std.testing.allocator;
    var ctx = Context.initDefault() catch return error.SkipZigTest;
    defer ctx.deinit();
    if (ctx.info.compute_major != 12 or ctx.info.compute_minor != 1) return error.SkipZigTest;
    var module: projection.Module = .{};
    defer module.deinit(&ctx);
    // A pipelined prompt chunk at Inkling 2's expert geometry: 1,152 rows
    // (9,216 routes) over 32 experts, so every expert has several full
    // route groups and a partial one.
    const rows: u32 = 1152;
    const hidden: u32 = 2304;
    const intermediate: u32 = 1152;
    const experts: u32 = 32;
    const topk: u32 = 8;
    var prng = std.Random.DefaultPrng.init(2105);
    const random = prng.random();
    const gate_up_values = try allocator.alloc(u8, @as(usize, experts) * 2 * intermediate * hidden / 2);
    defer allocator.free(gate_up_values);
    const gate_up_scales = try allocator.alloc(u8, @as(usize, experts) * 2 * intermediate * hidden / 16);
    defer allocator.free(gate_up_scales);
    const down_values = try allocator.alloc(u8, @as(usize, experts) * hidden * intermediate / 2);
    defer allocator.free(down_values);
    const down_scales = try allocator.alloc(u8, @as(usize, experts) * hidden * intermediate / 16);
    defer allocator.free(down_scales);
    random.bytes(gate_up_values);
    random.bytes(down_values);
    for ([_][]u8{ gate_up_scales, down_scales }) |scales| for (scales) |*bits| {
        bits.* = 40 + random.uintLessThan(u8, 16);
    };
    var amax: [experts]f32 = undefined;
    for (&amax) |*value| value.* = 1 + random.float(f32);
    const denominator = [_]f32{2688};
    const input = try allocator.alloc(u16, @as(usize, rows) * hidden);
    defer allocator.free(input);
    for (input) |*value| value.* = bf16(random.floatNorm(f64) * 0.5);
    const route_ids = try allocator.alloc(u32, @as(usize, rows) * topk);
    defer allocator.free(route_ids);
    const route_weights = try allocator.alloc(f32, route_ids.len);
    defer allocator.free(route_weights);
    for (0..rows) |row| {
        var taken: [experts]bool = @splat(false);
        for (0..topk) |slot| {
            var expert = random.uintLessThan(u32, experts);
            while (taken[expert]) expert = (expert + 1) % experts;
            taken[expert] = true;
            route_ids[row * topk + slot] = expert;
            route_weights[row * topk + slot] = 0.05 + random.float(f32) * 0.2;
        }
    }
    var gate_up: projection.PackedWeights = .{ .values = try upload(&ctx, gate_up_values), .scales = try upload(&ctx, gate_up_scales) };
    defer gate_up.values.free(&ctx);
    defer gate_up.scales.free(&ctx);
    var down: projection.PackedWeights = .{ .values = try upload(&ctx, down_values), .scales = try upload(&ctx, down_scales) };
    defer down.values.free(&ctx);
    defer down.scales.free(&ctx);
    try module.interleaveWeights(&ctx, &gate_up, .nvfp4, hidden, 2 * intermediate, experts);
    try module.interleaveWeights(&ctx, &down, .nvfp4, intermediate, hidden, experts);
    if (!gate_up.interleaved or !down.interleaved) return error.SkipZigTest;
    var amax_device = try upload(&ctx, std.mem.sliceAsBytes(&amax));
    defer amax_device.free(&ctx);
    var denominator_device = try upload(&ctx, std.mem.sliceAsBytes(&denominator));
    defer denominator_device.free(&ctx);
    gate_up.amax = amax_device;
    gate_up.denominator = denominator_device;
    down.amax = amax_device;
    down.denominator = denominator_device;
    var input_device = try upload(&ctx, std.mem.sliceAsBytes(input));
    defer input_device.free(&ctx);
    var ids_device = try upload(&ctx, std.mem.sliceAsBytes(route_ids));
    defer ids_device.free(&ctx);
    var weights_device = try upload(&ctx, std.mem.sliceAsBytes(route_weights));
    defer weights_device.free(&ctx);
    var output = try buffer.DeviceBuffer.alloc(&ctx, @as(usize, rows) * hidden * 2);
    defer output.free(&ctx);
    var readback = try buffer.HostBuffer.alloc(&ctx, output.len);
    defer readback.free(&ctx);
    const results = try allocator.alloc(u8, 2 * output.len);
    defer allocator.free(results);
    // The frozen 64-column tiles, then the wide tile.
    for (0..2) |variant| {
        var request: projection.FfnRequest = .{
            .use_pipelined_projection = true,
            .format = .nvfp4,
            .input = input_device,
            .logits = .{},
            .router_bias = .{},
            .gate_up = gate_up,
            .down = down,
            .output = output,
            .scratch = .{},
            .rows = rows,
            .hidden = hidden,
            .intermediate = intermediate,
            .experts = experts,
            .topk = topk,
            .route_scale = 1,
            .gate_cap = 7,
            .up_cap = 7,
            .selected = .{ .ids = ids_device, .weights = weights_device },
        };
        module.use_narrow_expert_tiles = variant == 0;
        var scratch = try buffer.DeviceBuffer.alloc(&ctx, try projection.ffnScratchBytes(request));
        defer scratch.free(&ctx);
        request.scratch = scratch;
        try module.runFfn(&ctx, request);
        try output.copyToHost(&ctx, readback.bytes());
        try ctx.synchronize();
        @memcpy(results[variant * output.len ..][0..output.len], readback.constBytes());
    }
    const narrow = results[0..output.len];
    var nonzero = false;
    for (std.mem.bytesAsSlice(u16, narrow)) |bits| nonzero = nonzero or (bits & 0x7fff) != 0;
    try std.testing.expect(nonzero);
    try std.testing.expectEqualSlices(u8, narrow, results[output.len..][0..output.len]);
}
