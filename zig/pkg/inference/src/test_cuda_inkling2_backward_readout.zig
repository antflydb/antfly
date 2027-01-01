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
const checkpoint = @import("architectures/inkling2_checkpoint.zig");
const decoder = @import("architectures/inkling2_decoder_cuda.zig");
const attention = @import("architectures/inkling2_attention_cuda.zig");
const attention_backward = @import("architectures/inkling2_attention_backward_cuda.zig");
const weights = @import("architectures/inkling2_attention_weights.zig");
const gqa = @import("ops/cuda/causal_relative_gqa_training.zig");
const head = @import("finetune/frozen_head_lora_cuda.zig");
const loss_math = @import("ops/cuda/softcapped_cross_entropy.zig");
const cuda = @import("ops/cuda/buffer.zig");
const Context = @import("ops/cuda/context.zig").CudaContext;
const Buffer = cuda.DeviceBuffer;

const tokens = [_]u32{ 42, 376, 291, 48, 1205, 99, 3771, 298, 33, 38, 7, 102 };
const targets = (tokens[1..] ++ .{238}).*;
const rows = tokens.len;

fn readback(ctx: *Context, image: Buffer) !cuda.HostBuffer {
    var host = try cuda.HostBuffer.alloc(ctx, image.len);
    errdefer host.free(ctx);
    try image.copyToHost(ctx, host.bytes());
    try ctx.synchronize();
    return host;
}

fn exportBuffer(ctx: *Context, output: std.Io.Dir, name: []const u8, src: Buffer) !void {
    var host = try readback(ctx, src);
    defer host.free(ctx);
    try output.writeFile(std.testing.io, .{ .sub_path = name, .data = host.constBytes() });
}

fn exportProjectionTrace(
    sink: *anyopaque,
    ctx: *Context,
    visit: usize,
    projection: weights.Weight,
    operands: attention_backward.ProjectionOperands,
) !void {
    const dir: *std.Io.Dir = @ptrCast(@alignCast(sink));
    const labels = [_][]const u8{ "output-gradient", "rank-features", "rank-gradient", "a-gradient", "b-gradient" };
    const buffers = [_]Buffer{ operands.upstream, operands.features, operands.rank_gradient, operands.gradients.a, operands.gradients.b };
    for (labels, buffers) |label, data| {
        var filename: [96]u8 = undefined;
        const name = try std.fmt.bufPrint(&filename, "visit-{d}-{s}-{s}.f32", .{ visit, @tagName(projection), label });
        try exportBuffer(ctx, dir.*, name, data);
    }
}

fn seedActiveAdapter(allocator: std.mem.Allocator, ctx: *Context, destination: Buffer, rng: std.Random) !void {
    const values = try allocator.alloc(f32, destination.len / @sizeOf(f32));
    defer allocator.free(values);
    for (values) |*value| value.* = (2.0 * rng.float(f32) - 1.0) * 0.0005;
    try destination.copyFromHost(ctx, std.mem.sliceAsBytes(values));
    try ctx.synchronize();
}

fn readTokenFixture(allocator: std.mem.Allocator, dir: std.Io.Dir, name: []const u8, vocab: u32) ![]u32 {
    const bytes = try dir.readFileAlloc(std.testing.io, name, allocator, .limited(decoder.max_prefill_chunk_rows * 4));
    defer allocator.free(bytes);
    if (bytes.len == 0 or bytes.len % 4 != 0) return error.InvalidInkling2TrainingFixture;
    const values = try allocator.alloc(u32, bytes.len / 4);
    errdefer allocator.free(values);
    for (values, 0..) |*token, i| {
        token.* = std.mem.readInt(u32, bytes[i * 4 ..][0..4], .little);
        if (token.* >= vocab) return error.InvalidInkling2TrainingFixture;
    }
    return values;
}

fn finiteNorm(ctx: *Context, dev: Buffer) !f64 {
    var host = try readback(ctx, dev);
    defer host.free(ctx);
    var sum: f64 = 0;
    for (std.mem.bytesAsSlice(f32, host.constBytes())) |value| {
        try std.testing.expect(std.math.isFinite(value));
        sum += @as(f64, value) * value;
    }
    return @sqrt(sum);
}

fn matchesAttention(ctx: *Context, expected: Buffer, actual: Buffer) !void {
    var host = try readback(ctx, expected);
    defer host.free(ctx);
    var actual_host = try readback(ctx, actual);
    defer actual_host.free(ctx);
    var square: f64 = 0;
    var diff: f64 = 0;
    var offset: usize = 0;
    while (offset < expected.len) : (offset += 2) {
        const x: f32 = @bitCast(@as(u32, std.mem.readInt(u16, host.constBytes()[offset..][0..2], .little)) << 16);
        const y: f32 = @bitCast(@as(u32, std.mem.readInt(u16, actual_host.constBytes()[offset..][0..2], .little)) << 16);
        square += @as(f64, x) * x;
        const delta = @as(f64, x) - y;
        diff += delta * delta;
    }
    const relative = @sqrt(diff / @max(square, 1e-30));
    std.debug.print("captured attention output relative L2={d:.7}\n", .{relative});
    try std.testing.expect(relative < 0.008);
}

fn queryAdapterVjp(model: *decoder.Decoder, ordinal: usize, captured: attention.TrainingCapture, normalized_gradient: Buffer, shared: ?Buffer, output: ?std.Io.Dir) !void {
    const a = std.testing.allocator;
    const ctx = model.ctx;
    const text = model.text;
    const width = text.hidden_size;
    const output_width = weights.projectionWidth(text, .q);
    const rank = 8;
    const input_count = rows * @as(usize, width);
    const output_count = rows * @as(usize, output_width);
    const a_count = rank * @as(usize, width);
    const b_count = rank * @as(usize, output_width);
    const lengths = [_]usize{ input_count, output_count, a_count, b_count, rows * rank, rows * rank, a_count, b_count };
    var dev: [lengths.len]Buffer = @splat(.{});
    defer for (&dev) |*image| image.free(ctx);
    for (&dev, lengths) |*image, length| image.* = try Buffer.alloc(ctx, length * 4);
    var workspace = try Buffer.alloc(ctx, 8 * 1024 * 1024);
    defer workspace.free(ctx);

    const initial_a = try a.alloc(f32, a_count);
    defer a.free(initial_a);
    const initial_b = try a.alloc(f32, b_count);
    defer a.free(initial_b);
    @memset(initial_b, 0);
    for (initial_a, 0..) |*value, i|
        value.* = @as(f32, @floatFromInt(@as(i32, @intCast(i % 23)) - 11)) / 1024.0;
    errdefer ctx.synchronize() catch {};
    try dev[2].copyFromHost(ctx, std.mem.sliceAsBytes(initial_a));
    try dev[3].copyFromHost(ctx, std.mem.sliceAsBytes(initial_b));
    var conversion: loss_math.Module = .{};
    defer conversion.deinit(ctx);
    try conversion.convertBf16(ctx, dev[0], captured.query_source, @intCast(input_count));
    try model.trainingQueryNormalizationVjp(ordinal, rows, captured.query_projection, normalized_gradient, dev[1]);
    try model.blas.matmulF32WeightF32OutWithWorkspace(ctx, dev[4], dev[0], dev[2], workspace, rows, width, rank);
    try @import("ops/cuda/linear_lora_f32.zig").backward(ctx, &model.blas, .{
        .shape = .{ .rows = rows, .input_width = width, .output_width = output_width, .rank = rank },
        .state = .{ .input = dev[0], .rank_values = dev[4], .a = dev[2], .b = dev[3] },
        .upstream = dev[1],
        .rank_gradient = dev[5],
        .workspace = workspace,
        .weights = .{ .a = dev[6], .b = dev[7] },
    });
    if (shared) |total| {
        if (model.schedule[ordinal].pass == 0)
            try total.copyFromDevice(ctx, dev[7], dev[7].len)
        else
            try conversion.accumulateF32(ctx, total, dev[7], @intCast(b_count));
    }
    try ctx.synchronize();
    try std.testing.expectEqual(@as(f64, 0), try finiteNorm(ctx, dev[6]));
    const norm = try finiteNorm(ctx, dev[7]);
    try std.testing.expect(norm > 0);
    std.debug.print("query projection visit {d} LoRA B gradient norm={d:.7}\n", .{ ordinal, norm });
    if (output) |dir| {
        for ([_]Buffer{ captured.query_source, captured.query_projection, dev[1], dev[2], dev[7] }, [_][]const u8{ "query_source.bf16", "query_projection.bf16", "dquery_projection.f32", "query_adapter_a.f32", "dquery_adapter_b.f32" }) |image, name|
            try exportBuffer(ctx, dir, name, image);
    }
}

fn validateCapturedVjp(model: *decoder.Decoder, module: *gqa.Module, tape: *const gqa.Tape, projected: Buffer, captured: attention.TrainingCapture, ordinal: usize, shared: ?Buffer) !void {
    const ctx = model.ctx;
    const a = std.testing.allocator;
    const g = tape.geometry;
    const l = tape.layout;
    const upstream_host = try a.alloc(f32, l.query_values);
    defer a.free(upstream_host);
    for (upstream_host, 0..) |*value, i|
        value.* = @as(f32, @floatFromInt(@as(i32, @intCast(i % 19)) - 9)) / 1024;
    var upstream = try Buffer.alloc(ctx, l.query_values * 4);
    defer upstream.free(ctx);
    try upstream.copyFromHost(ctx, std.mem.sliceAsBytes(upstream_host));

    const lengths = [_]usize{ l.query_values, l.key_values, l.key_values, l.relative_values, l.row_heads, l.query_values };
    var dev: [lengths.len]Buffer = @splat(.{});
    defer for (&dev) |*image| image.free(ctx);
    for (&dev, lengths) |*image, length| image.* = try Buffer.alloc(ctx, length * 4);
    try module.backward(tape, upstream, .{ .query = dev[0], .key = dev[1], .value = dev[2], .relative = dev[3], .sinks = dev[4], .gate = dev[5] });
    try ctx.synchronize();
    for (dev) |image| try std.testing.expect(try finiteNorm(ctx, image) > 0);
    if (platform.env.getenv("ANTFLY_INKLING2_BACKWARD_READOUT_DIR")) |directory| {
        var parent = try std.Io.Dir.cwd().openDir(std.testing.io, directory, .{});
        defer parent.close(std.testing.io);
        var name_buf: [32]u8 = undefined;
        const name = try std.fmt.bufPrint(&name_buf, "visit-{d}", .{ordinal});
        try parent.createDirPath(std.testing.io, name);
        var output = try parent.openDir(std.testing.io, name, .{});
        defer output.close(std.testing.io);
        try queryAdapterVjp(model, ordinal, captured, dev[0], shared, output);
        const input = tape.input.?;
        for ([_]Buffer{ input.query, input.key, input.value, input.relative, input.sinks, input.gate, upstream, projected }, [_][]const u8{ "q.bf16", "k.bf16", "v.bf16", "relative.bf16", "sinks.bf16", "gate.bf16", "upstream.f32", "output.bf16" }) |image, part|
            try exportBuffer(ctx, output, part, image);
        for (dev, [_][]const u8{ "dq.f32", "dk.f32", "dv.f32", "drelative.f32", "dsinks.f32", "dgate.f32" }) |image, part|
            try exportBuffer(ctx, output, part, image);
        const q = g.query;
        const encoded = try std.json.Stringify.valueAlloc(a, .{
            .rows = q.rows,
            .keys = g.keys,
            .q_start = q.start,
            .k_start = g.key_start,
            .q_heads = q.q_heads,
            .kv_heads = q.kv_heads,
            .window = q.window,
            .extent = q.relative_extent,
            .score_scale = q.score_scale,
            .weight_layer = model.schedule[ordinal].weight_layer,
        }, .{});
        defer a.free(encoded);
        try output.writeFile(std.testing.io, .{ .sub_path = "geometry.json", .data = encoded });
    } else try queryAdapterVjp(model, ordinal, captured, dev[0], shared, null);
}

fn validateFullAttentionVjp(model: *decoder.Decoder, workspace: *attention_backward.Workspace, captured: attention.TrainingCapture, ordinal: usize, features: Buffer, blocks: Buffer) !void {
    const a = std.testing.allocator;
    const ctx = model.ctx;
    const text = model.text;
    const h = @as(usize, text.hidden_size);
    const q = @as(usize, weights.projectionWidth(text, .q));
    const k = @as(usize, weights.projectionWidth(text, .k));
    const length = rows * h;
    const host = try a.alloc(f32, length);
    defer a.free(host);
    for (host, 0..) |*value, i| value.* = @as(f32, @floatFromInt(@as(i32, @intCast((i * 7) % 31)) - 15)) / 1024;

    var incoming = try Buffer.alloc(ctx, length * 4);
    defer incoming.free(ctx);
    var sources: [3]Buffer = @splat(.{});
    defer for (&sources) |*item| item.free(ctx);
    for (&sources) |*item| item.* = try Buffer.alloc(ctx, length * 4);
    var factors: [4][4]Buffer = @splat(@splat(.{}));
    defer for (&factors) |*set| {
        for (set) |*item| item.free(ctx);
    };
    var adapters: attention_backward.Adapters = undefined;
    const rank = workspace.rank;
    const input_widths = [_]usize{ h, h, h, q };
    const output_widths = [_]usize{ q, k, k, h };
    try incoming.copyFromHost(ctx, std.mem.sliceAsBytes(host));
    try ctx.synchronize();
    for (&factors, &adapters, input_widths, output_widths, 0..) |*plane, *binding, in_dim, out_dim, index| {
        const sizes = [_]usize{ in_dim * rank, out_dim * rank, in_dim * rank, out_dim * rank };
        for (plane, sizes) |*target, n| target.* = try Buffer.alloc(ctx, n * 4);
        const initial = try a.alloc(f32, @max(sizes[0], sizes[1]));
        defer a.free(initial);
        errdefer ctx.synchronize() catch {};
        for (initial[0..sizes[0]], 0..) |*value, i|
            value.* = @as(f32, @floatFromInt(@as(i32, @intCast((i + index * 7) % 29)) - 14)) / 1024.0;
        try plane[0].copyFromHost(ctx, std.mem.sliceAsBytes(initial[0..sizes[0]]));
        try ctx.synchronize();
        for (initial[0..sizes[1]], 0..) |*value, i|
            value.* = @as(f32, @floatFromInt(@as(i32, @intCast((i * 5 + index * 3) % 23)) - 11)) / 512.0;
        try plane[1].copyFromHost(ctx, std.mem.sliceAsBytes(initial[0..sizes[1]]));
        try ctx.synchronize();
        binding.* = .{ .a = plane[0], .b = plane[1], .gradients = .{ .a = plane[2], .b = plane[3] } };
    }

    {
        var req: decoder.Request = undefined;
        try req.initWithPrefill(a, model, rows, rows);
        defer req.deinit() catch @panic("unable to drain active LoRA trace");
        try req.appendTrainingTrace(&tokens, features, blocks, ordinal, captured, workspace.forwardAdapters(adapters));
    }
    try model.trainingAttentionVjp(ordinal, workspace, .{
        .capture = captured,
        .upstream = incoming,
        .adapters = adapters,
        .inputs = .{ .q = sources[0], .k = sources[1], .v = sources[2] },
    });
    try ctx.synchronize();
    for (factors, weights.lora_projection_weights) |plane, key| {
        const norm_a = try finiteNorm(ctx, plane[2]);
        const norm_b = try finiteNorm(ctx, plane[3]);
        try std.testing.expect(norm_a > 0 and norm_b > 0);
        std.debug.print("attention visit {d} {s} active LoRA A/B gradient norms={d:.8}/{d:.8}\n", .{ ordinal, @tagName(key), norm_a, norm_b });
    }
    for (sources) |image| try std.testing.expect(try finiteNorm(ctx, image) > 0);

    if (platform.env.getenv("ANTFLY_INKLING2_BACKWARD_READOUT_DIR")) |directory| {
        var parent = try std.Io.Dir.cwd().openDir(std.testing.io, directory, .{});
        defer parent.close(std.testing.io);
        var name_buf: [32]u8 = undefined;
        const name = try std.fmt.bufPrint(&name_buf, "visit-{d}", .{ordinal});
        var visit_dir = try parent.openDir(std.testing.io, name, .{});
        defer visit_dir.close(std.testing.io);
        var output = try visit_dir.createDirPathOpen(std.testing.io, "active", .{});
        defer output.close(std.testing.io);
        for ([_]Buffer{
            incoming,                sources[0],                sources[1],                   sources[2],
            captured.query_source,   captured.key_source,       captured.value_source,        captured.query_projection,
            captured.key_projection, captured.value_projection, captured.relative_projection, captured.operands.query,
            captured.operands.key,   captured.operands.value,   captured.operands.relative,   captured.operands.sinks,
            captured.operands.gate,  captured.output,           captured.projected_output,
        }, [_][]const u8{
            "full_upstream.f32",   "full_dquery_source.f32", "full_dkey_source.f32",     "full_dvalue_source.f32",
            "query_source.bf16",   "key_source.bf16",        "value_source.bf16",        "query_projection.bf16",
            "key_projection.bf16", "value_projection.bf16",  "relative_projection.bf16", "q.bf16",
            "k.bf16",              "v.bf16",                 "relative.bf16",            "sinks.bf16",
            "gate.bf16",           "full_attention.bf16",    "projected_output.bf16",
        }) |image, part| try exportBuffer(ctx, output, part, image);
        for (factors, weights.lora_projection_weights) |plane, key| {
            for (plane, [_][]const u8{ "", "", "d", "d" }, [_][]const u8{ "a", "b", "a", "b" }) |image, prefix, factor| {
                var file_name: [40]u8 = undefined;
                try exportBuffer(ctx, output, try std.fmt.bufPrint(&file_name, "full_{s}{s}_{s}.f32", .{ prefix, @tagName(key), factor }), image);
            }
        }
    }
}

fn publishedTargets(source: *const checkpoint.Checkpoint) !void {
    const t = source.config.value.text_config;
    var total: usize = 0;
    for (0..checkpoint.layer_count) |layer| {
        const local = try weights.isLocal(t, layer);
        for (weights.lora_projection_weights) |target| {
            const q_width = weights.projectionWidth(t, .q);
            const expected: usize = if (target == .out) @as(usize, q_width) * t.hidden_size else @as(usize, weights.projectionWidth(t, target)) * t.hidden_size;
            const actual = try source.layerTensor(layer, weights.tensorName(target, local));
            try std.testing.expectEqual(expected * 2, actual.len);
            total += 1;
        }
    }
    try std.testing.expectEqual(@as(usize, 96), total);
    const vocabulary = try source.reader.rawTensorBytes("model.llm.unembed.weight");
    try std.testing.expectEqual(@as(usize, t.vocab_size) * t.hidden_size * 2, vocabulary.len);
}

test "CUDA Inkling 2 vocabulary loss seeds the five residual sources and captures loop attention" {
    try built_architectures.skipUnless(.inkling2);
    const a = std.testing.allocator;
    const path = platform.env.getenv("ANTFLY_INKLING2_MODEL_DIR") orelse return error.Inkling2FixtureRequired;
    var source = try checkpoint.Checkpoint.open(a, path);
    defer source.deinit();
    try publishedTargets(&source);
    const compute = try @import("ops/cuda/cuda_compute.zig").CudaCompute.create(std.testing.allocator);
    var compute_backend = compute.computeBackend();
    defer compute_backend.deinit();
    const ctx = &compute.ctx;
    var model = try decoder.Decoder.load(a, ctx, &source, .{ .retain_raw_head = true });
    defer model.deinit();
    const text = model.text;
    const hidden_count = @as(usize, text.hidden_size) * rows;
    var feat = try Buffer.alloc(ctx, hidden_count * 2);
    defer feat.free(ctx);
    var blocks = try Buffer.alloc(ctx, hidden_count * decoder.training_readout_sources * 2);
    defer blocks.free(ctx);
    var gradient = try Buffer.alloc(ctx, hidden_count * 4);
    defer gradient.free(ctx);
    var block_grad = try Buffer.alloc(ctx, hidden_count * decoder.training_readout_sources * 4);
    defer block_grad.free(ctx);
    const q_b_values = @as(usize, weights.projectionWidth(text, .q)) * 8;
    var shared_q_b = try Buffer.alloc(ctx, q_b_values * 4);
    defer shared_q_b.free(ctx);
    var readout_loss: ?f64 = null;

    const capture_visits = [_]usize{ 5, 10, 22, 34 };
    var workspace = try attention_backward.Workspace.init(ctx, text, rows, 8);
    defer workspace.deinit();
    var native: gqa.Module = .{};
    defer native.deinit(ctx);
    for (capture_visits, 0..) |ordinal, trial| {
        const visit = model.schedule[ordinal];
        var tape = try gqa.Tape.init(ctx, .{
            .query = .{
                .rows = rows,
                .start = 0,
                .q_heads = text.num_attention_heads,
                .kv_heads = text.num_key_value_heads,
                .window = if (visit.group == .sliding) text.sliding_window_size else 0,
                .relative_extent = text.rel_extent,
                .score_scale = 1.0 / @sqrt(@as(f32, @floatFromInt(text.head_dim))),
            },
            .key_start = 0,
            .keys = rows,
        });
        defer tape.deinit();
        const l = tape.layout;
        const lengths = [_]usize{ l.query_values, l.key_values, l.key_values, l.relative_values, l.row_heads, l.query_values, l.query_values, l.query_values, hidden_count, l.query_values, hidden_count, hidden_count, l.key_values, l.key_values, l.row_heads * text.d_rel, hidden_count };
        var dev: [lengths.len]Buffer = @splat(.{});
        defer for (&dev) |*image| image.free(ctx);
        for (&dev, lengths) |*image, length| image.* = try Buffer.alloc(ctx, length * 2);
        const inputs: gqa.Input = .{ .query = dev[0], .key = dev[1], .value = dev[2], .relative = dev[3], .sinks = dev[4], .gate = dev[5] };
        const captured: attention.TrainingCapture = .{
            .operands = inputs,
            .output = dev[6],
            .query_source = dev[8],
            .query_projection = dev[9],
            .key_source = dev[10],
            .value_source = dev[11],
            .key_projection = dev[12],
            .value_projection = dev[13],
            .relative_projection = dev[14],
            .projected_output = dev[15],
        };
        {
            var req: decoder.Request = undefined;
            try req.initWithPrefill(a, &model, rows, rows);
            defer req.deinit() catch @panic("unable to drain readout test request");
            try req.appendTrainingTrace(&tokens, feat, blocks, ordinal, captured, null);
        }
        try native.forward(&tape, inputs, dev[7]);
        std.debug.print("attention visit {d} layer {d} pass {d} {s}\n", .{ ordinal, visit.weight_layer, visit.pass, @tagName(visit.group) });
        try matchesAttention(ctx, dev[6], dev[7]);
        try validateCapturedVjp(&model, &native, &tape, dev[7], captured, ordinal, if (trial > 0) shared_q_b else null);

        if (trial == 0) {
            var loss: loss_math.Module = .{};
            defer loss.deinit(ctx);
            var batch = try head.Batch.init(ctx, &loss, feat, &targets, text.hidden_size, text.unpadded_vocab_size);
            defer batch.deinit(ctx);
            var trainer = try head.Trainer.init(a, compute, &model.blas, try model.trainingHead(), text.hidden_size, text.unpadded_vocab_size, 8, rows, text.final_logit_softcapping, 7);
            defer trainer.deinit();
            readout_loss = try trainer.seedFeatureGradient(batch, gradient);
            try model.trainingReadoutVjp(rows, blocks, gradient, block_grad);
            try ctx.synchronize();
            try std.testing.expect(try finiteNorm(ctx, gradient) > 0);
            for (0..decoder.training_readout_sources) |plane| {
                const slice = try block_grad.borrowRange(plane * hidden_count * 4, hidden_count * 4);
                const norm = try finiteNorm(ctx, slice);
                std.debug.print("residual plane {d} gradient norm={d:.7}\n", .{ plane, norm });
                try std.testing.expect(norm > 0);
            }
            if (platform.env.getenv("ANTFLY_INKLING2_BACKWARD_READOUT_DIR")) |directory| {
                var output = try std.Io.Dir.cwd().openDir(std.testing.io, directory, .{});
                defer output.close(std.testing.io);
                try exportBuffer(ctx, output, "features.bf16", feat);
                try exportBuffer(ctx, output, "blocks.bf16", blocks);
                try exportBuffer(ctx, output, "dfeatures.f32", gradient);
                try exportBuffer(ctx, output, "dblocks.f32", block_grad);
                try output.writeFile(std.testing.io, .{ .sub_path = "targets.u32", .data = std.mem.asBytes(&targets) });
                var data: [96]u8 = undefined;
                const json = try std.fmt.bufPrint(&data, "{{\"loss\":{d:.9},\"rows\":{d},\"sources\":{d}}}\n", .{ readout_loss.?, rows, decoder.training_readout_sources });
                try output.writeFile(std.testing.io, .{ .sub_path = "native.json", .data = json });
            }
        }
        try validateFullAttentionVjp(&model, &workspace, captured, ordinal, feat, blocks);
    }
    try std.testing.expect(try finiteNorm(ctx, shared_q_b) > 0);
    if (platform.env.getenv("ANTFLY_INKLING2_BACKWARD_READOUT_DIR")) |directory| {
        var output = try std.Io.Dir.cwd().openDir(std.testing.io, directory, .{});
        defer output.close(std.testing.io);
        try exportBuffer(ctx, output, "shared_query_adapter_b.f32", shared_q_b);
    }
    std.debug.print("released-readout loss={d:.7}\n", .{readout_loss.?});
}

test "CUDA Inkling 2 vocabulary loss updates every stored attention adapter" {
    try built_architectures.skipUnless(.inkling2);
    const a = std.testing.allocator;
    const path = platform.env.getenv("ANTFLY_INKLING2_MODEL_DIR") orelse return error.Inkling2FixtureRequired;
    var source = try checkpoint.Checkpoint.open(a, path);
    defer source.deinit();
    const compute = try @import("ops/cuda/cuda_compute.zig").CudaCompute.create(std.testing.allocator);
    var compute_backend = compute.computeBackend();
    defer compute_backend.deinit();
    const ctx = &compute.ctx;
    var model = try decoder.Decoder.load(a, ctx, &source, .{ .training_graph = true });
    defer model.deinit();
    // The full-step test can exercise an alternate implementation with the
    // same residual mixer ABI without replacing the production image.
    if (platform.env.getenv("ANTFLY_INKLING2_FULL_TRAINING_RESIDUAL_PTX")) |image_path| {
        const image = try std.Io.Dir.cwd().readFileAlloc(std.testing.io, image_path, a, .limited(4 * 1024 * 1024));
        defer a.free(image);
        const ptx = try a.dupeSentinel(u8, image, 0);
        defer a.free(ptx);
        try ctx.makeCurrent();
        try model.mix.program.deinitCurrent(ctx.driver);
        try model.mix.program.loadCurrent(ctx.driver, ptx);
    }
    const text = model.text;
    const fixture_path = platform.env.getenv("ANTFLY_INKLING2_FULL_TRAINING_FIXTURE");
    const input, const supervised = if (fixture_path) |directory| blk: {
        var fixture = try std.Io.Dir.cwd().openDir(std.testing.io, directory, .{});
        defer fixture.close(std.testing.io);
        const in = try readTokenFixture(a, fixture, "tokens.u32", text.unpadded_vocab_size);
        errdefer a.free(in);
        const labels = try readTokenFixture(a, fixture, "targets.u32", text.unpadded_vocab_size);
        errdefer a.free(labels);
        if (in.len < rows or labels.len > in.len) return error.InvalidInkling2TrainingFixture;
        break :blk .{ in, labels };
    } else blk: {
        const row_count = if (platform.env.getenv("ANTFLY_INKLING2_FULL_TRAINING_ROWS")) |raw|
            try std.fmt.parseInt(u32, raw, 10)
        else
            rows;
        if (row_count < rows or row_count > decoder.max_prefill_chunk_rows) return error.InvalidInkling2TrainingLength;
        const in = try a.alloc(u32, row_count);
        errdefer a.free(in);
        const prefix_count = in.len - tokens.len;
        for (in[0..prefix_count], 0..) |*id, i|
            id.* = @intCast(256 + (1664525 *% i +% 1013904223) % 31974);
        @memcpy(in[prefix_count..], &tokens);
        break :blk .{ in, try a.dupe(u32, targets[4..]) };
    };
    defer a.free(input);
    defer a.free(supervised);
    const backward_trace = platform.env.getenvBool("ANTFLY_INKLING2_FULL_TRAINING_BACKWARD_TRACE");
    const capture_trace = backward_trace or input.len == rows or platform.env.getenvBool("ANTFLY_INKLING2_FULL_TRAINING_TRACE");
    var head_trainer = try head.Trainer.init(a, compute, &model.blas, try model.trainingHead(), text.hidden_size, text.unpadded_vocab_size, 8, @intCast(supervised.len), text.final_logit_softcapping, 7);
    defer head_trainer.deinit();
    const full = @import("finetune/inkling2_lora_cuda.zig");
    const arithmetic: full.Arithmetic = if (platform.env.getenvBool("ANTFLY_INKLING2_FULL_TRAINING_REFERENCE")) .reference else .fast;
    var trainer = try full.Trainer.initWithArithmetic(a, &model, &head_trainer, 7, arithmetic);
    defer trainer.deinit();
    const replay_adapters = platform.env.getenvBool("ANTFLY_INKLING2_FULL_TRAINING_REPLAY_ADAPTERS");
    const active_lora = replay_adapters or platform.env.getenvBool("ANTFLY_INKLING2_FULL_TRAINING_ACTIVE_LORA");
    if (replay_adapters) {
        const directory = fixture_path orelse return error.InvalidInkling2TrainingFixture;
        var fixture = try std.Io.Dir.cwd().openDir(std.testing.io, directory, .{});
        defer fixture.close(std.testing.io);
        const names = [_][]const u8{ "attention_initial.f32", "head_a_initial.f32", "head_b_initial.f32" };
        for (names, [_]Buffer{ trainer.parameters.values, head_trainer.weights()[0], head_trainer.weights()[1] }) |name, destination| {
            const data = try fixture.readFileAlloc(std.testing.io, name, a, .limited(destination.len + 1));
            defer a.free(data);
            if (data.len != destination.len) return error.InvalidInkling2TrainingFixture;
            try destination.copyFromHost(ctx, data);
            try ctx.synchronize();
        }
    } else if (active_lora) {
        var rng = std.Random.DefaultPrng.init(17);
        for (trainer.bindings) |layer| for (layer) |factor| try seedActiveAdapter(a, ctx, factor.b, rng.random());
        try seedActiveAdapter(a, ctx, head_trainer.weights()[1], rng.random());
    }
    const training_graph = @import("architectures/inkling2_training_cuda.zig");
    const seed_name = platform.env.getenv("ANTFLY_INKLING2_FULL_TRAINING_SEED_STAGE");
    const seed_dir = platform.env.getenv("ANTFLY_INKLING2_FULL_TRAINING_SEED_DIR");
    if ((seed_name == null) != (seed_dir == null) or (seed_name != null and !backward_trace))
        return error.InvalidInkling2TrainingFixture;
    var seed_storage: Buffer = .{};
    defer seed_storage.free(ctx);
    const legacy_attention = platform.env.getenvBool("ANTFLY_INKLING2_FULL_TRAINING_LEGACY_ATTENTION");
    var backward_storage: Buffer = .{};
    defer backward_storage.free(ctx);
    if (legacy_attention or backward_trace) {
        trainer.tape = try training_graph.Tape.init(ctx, text, @intCast(input.len), head_trainer.rank, &trainer.bindings);
        if (legacy_attention) trainer.tape.?.attention_backward.tape.bf16_probability_context = false;
        if (backward_trace) {
            const tape = &trainer.tape.?;
            const planes = checkpoint.visit_count * @typeInfo(training_graph.BackwardStage).@"enum".field_names.len;
            backward_storage = try Buffer.alloc(ctx, @as(usize, tape.values) * 4 * planes);
            tape.backward_trace = backward_storage;
            if (seed_name) |name| {
                const stage = std.meta.stringToEnum(training_graph.BackwardStage, name) orelse return error.InvalidInkling2TrainingFixture;
                // Shared Q/K/V inputs have one accumulated autograd cotangent.
                // A single captured source cannot be injected independently.
                switch (stage) {
                    .query_source, .key_source, .value_source => return error.InvalidInkling2TrainingFixture,
                    else => {},
                }
                var seed_files = try std.Io.Dir.cwd().openDir(std.testing.io, seed_dir.?, .{});
                defer seed_files.close(std.testing.io);
                const bytes = @as(usize, tape.values) * @sizeOf(f32);
                seed_storage = try Buffer.alloc(ctx, checkpoint.visit_count * bytes);
                for (0..checkpoint.visit_count) |visit| {
                    var buf: [64]u8 = undefined;
                    const filename = try std.fmt.bufPrint(&buf, "visit-{d}-d-{s}.f32", .{ visit, @tagName(stage) });
                    const data = try seed_files.readFileAlloc(std.testing.io, filename, a, .limited(bytes + 1));
                    defer a.free(data);
                    if (data.len != bytes) return error.InvalidInkling2TrainingFixture;
                    const dest = try seed_storage.borrowRange(visit * bytes, bytes);
                    try dest.copyFromHost(ctx, data);
                    try ctx.synchronize();
                }
                tape.backward_replay = .{ .stage = stage, .values = seed_storage };
            }
        }
    }
    var output: ?std.Io.Dir = if (platform.env.getenv("ANTFLY_INKLING2_FULL_TRAINING_DIR")) |directory|
        try std.Io.Dir.cwd().openDir(std.testing.io, directory, .{})
    else
        null;
    defer if (output) |*dir| dir.close(std.testing.io);
    if (output) |dir| {
        try dir.writeFile(std.testing.io, .{ .sub_path = "tokens.u32", .data = std.mem.sliceAsBytes(input) });
        try dir.writeFile(std.testing.io, .{ .sub_path = "targets.u32", .data = std.mem.sliceAsBytes(supervised) });
        try exportBuffer(ctx, dir, "attention_initial.f32", trainer.parameters.values);
        try exportBuffer(ctx, dir, "head_a_initial.f32", head_trainer.weights()[0]);
        try exportBuffer(ctx, dir, "head_b_initial.f32", head_trainer.weights()[1]);
    }
    if (platform.env.getenvBool("ANTFLY_INKLING2_FULL_TRAINING_PROJECTION_TRACE")) {
        if (!backward_trace or output == null) return error.InvalidInkling2TrainingFixture;
        trainer.tape.?.attention_backward.projection_trace = .{ .sink = &output.?, .write = exportProjectionTrace };
    }
    const start = platform.time.monotonicNs();
    const first = try trainer.train(input, supervised, 1, 0.0002);
    const first_seconds = @as(f64, @floatFromInt(platform.time.monotonicNs() - start)) / 1e9;
    try std.testing.expect(first.attention_gradient_norm > 0 and first.gradient_norm > first.attention_gradient_norm);
    if (active_lora) try std.testing.expect(try finiteNorm(ctx, head_trainer.a.gradient) > 0);
    for (trainer.bindings) |layer| for (layer) |factor| {
        const norm_a = try finiteNorm(ctx, factor.gradients.a);
        try std.testing.expect(if (active_lora) norm_a > 0 else norm_a == 0);
        try std.testing.expect(try finiteNorm(ctx, factor.gradients.b) > 0);
        try std.testing.expect(try finiteNorm(ctx, factor.b) > 0);
    };
    if (output) |dir| {
        try exportBuffer(ctx, dir, "attention_gradient.f32", trainer.parameters.gradient);
        try exportBuffer(ctx, dir, "attention_updated.f32", trainer.parameters.values);
        try exportBuffer(ctx, dir, "head_a_gradient.f32", head_trainer.a.gradient);
        try exportBuffer(ctx, dir, "head_b_gradient.f32", head_trainer.b.gradient);
        try exportBuffer(ctx, dir, "features.bf16", trainer.tape.?.features);
        if (backward_trace) {
            const tape = &trainer.tape.?;
            try exportBuffer(ctx, dir, "d-features.f32", tape.get(.feature_grad));
            for (0..checkpoint.visit_count) |ordinal| {
                var name: [64]u8 = undefined;
                for (std.meta.tags(training_graph.BackwardStage)) |stage| {
                    if (ordinal == 0 and (stage == .query_source or stage == .key_source or stage == .value_source)) continue;
                    try exportBuffer(ctx, dir, try std.fmt.bufPrint(&name, "visit-{d}-d-{s}.f32", .{ ordinal, @tagName(stage) }), try tape.backwardTraceSlice(ordinal, stage));
                }
            }
        }
        if (capture_trace) try exportBuffer(ctx, dir, "embedding.bf16", trainer.tape.?.input);
        if (capture_trace) for (trainer.tape.?.visits, 0..) |captured, ordinal| {
            const attn = captured.attention;
            for ([_][]const u8{
                "ffn",          "residual", "q-source", "k-source", "v-source", "q-raw", "k-raw", "v-raw",
                "q",            "k",        "v",        "r",        "r-raw",    "sink",  "gate",  "heads",
                "attn-stencil",
            }, [_]Buffer{
                captured.ffn_input,    captured.residual,            attn.query_source,        attn.key_source,     attn.value_source,
                attn.query_projection, attn.key_projection,          attn.value_projection,    attn.operands.query, attn.operands.key,
                attn.operands.value,   attn.relative_normalized,     attn.relative_projection, attn.operands.sinks, attn.operands.gate,
                attn.output,           captured.convolved_attention,
            }) |label, data| {
                var name: [48]u8 = undefined;
                try exportBuffer(ctx, dir, try std.fmt.bufPrint(&name, "visit-{d}-{s}.bf16", .{ ordinal, label }), data);
            }
        };
        if (capture_trace) {
            const tape = &trainer.tape.?;
            var projection = try Buffer.alloc(ctx, tape.visits[0].ffn_input.len);
            defer projection.free(ctx);
            var heads: Buffer = if (active_lora) .{} else try Buffer.alloc(ctx, tape.visits[0].attention.output.len);
            defer heads.free(ctx);
            // The experts are frozen and first-step adapters start at zero B.
            // Re-evaluate the captured inputs outside the timed step.
            for (tape.visits, model.schedule, 0..) |visit, scheduled, ordinal| {
                const layer = &model.layers[scheduled.weight_layer];
                var name: [48]u8 = undefined;
                // Match the request workspace alignment used by the projection plan.
                if (!active_lora) {
                    try heads.copyFromDevice(ctx, visit.attention.output, heads.len);
                    try model.attn.projectTrainingOutput(ctx, &model.blas, text, &layer.attn, tape.rows, heads, projection, tape.get(.blas), tape.get(.attention_grad));
                    try exportBuffer(ctx, dir, try std.fmt.bufPrint(&name, "visit-{d}-attn-projected.bf16", .{ordinal}), projection);
                }
                try tape.ffn.forward(&model.blas, &layer.ffn, visit.ffn_input, projection);
                try exportBuffer(ctx, dir, try std.fmt.bufPrint(&name, "visit-{d}-ffn-raw.bf16", .{ordinal}), projection);
                try exportBuffer(ctx, dir, try std.fmt.bufPrint(&name, "visit-{d}-expert-ids.u32", .{ordinal}), tape.ffn.selectedExperts());
            }
        }
    }
    if (backward_trace) {
        trainer.tape.?.attention_backward.projection_trace = null;
        trainer.tape.?.backward_replay = null;
        trainer.tape.?.backward_trace = .{};
    }
    const next = platform.time.monotonicNs();
    const second = try trainer.train(input, supervised, 2, 0.0002);
    const second_seconds = @as(f64, @floatFromInt(platform.time.monotonicNs() - next)) / 1e9;
    for (trainer.bindings, 0..) |layer, id| for (layer, weights.lora_projection_weights) |factor, kind| {
        if (try finiteNorm(ctx, factor.gradients.a) == 0) {
            std.debug.print("missing second-step gradient for layer {d} {s}\n", .{ id, @tagName(kind) });
            return error.MissingAttentionGradient;
        }
    };
    if (output) |dir| {
        const result = try std.json.Stringify.valueAlloc(a, .{
            .rank = head_trainer.rank,
            .active_lora = active_lora,
            .first_step_cotangent_replay = seed_name,
            .arithmetic = arithmetic,
            .loss = .{ first.loss, second.loss },
            .steps_s = .{ first_seconds, second_seconds },
            .peak_bytes = ctx.device_allocations.snapshot().physical_peak,
        }, .{ .whitespace = .indent_2 });
        defer a.free(result);
        try dir.writeFile(std.testing.io, .{ .sub_path = "native.json", .data = result });
    }
    std.debug.print("full training on {d} input rows across {d} visits: loss {d:.8} -> {d:.8}; gradient L2 {d:.8}, {d:.8}; step seconds {d:.4}, {d:.4}\n", .{ input.len, checkpoint.visit_count, first.loss, second.loss, first.gradient_norm, second.gradient_norm, first_seconds, second_seconds });
    if (fixture_path == null and input.len == rows) try std.testing.expect(second.loss < first.loss);
}

test "CUDA Inkling 2 vocabulary loss static adjoint publishes BF16" {
    try built_architectures.skipUnless(.inkling2);
    @setFloatMode(.strict);
    const convolution = @import("ops/cuda/causal_depthwise4_bf16.zig");
    const row_count: u32 = 5;
    const width: u32 = 3;
    const scale: f32 = 1.0 / @sqrt(@as(f32, 5.0));
    const upstream = [_]f32{
        0.003051, -0.1049, 0.8261,
        -1.0037,  0.1457,  0.24512,
        0.415,    -0.2102, -0.00781,
        0.1517,   0.6185,  -0.9442,
        -0.2061,  0.9015,  0.03276,
    };
    const taps = [_]u16{ 0x3e00, 0xbf40, 0x3f00, 0xbe00, 0x3eb8, 0x3efc, 0x3f64, 0xbf26, 0xbf45, 0x3ea9, 0xbe98, 0x3de1 };
    // Independent training trace after BF16 publication at both interfaces.
    const expected = [_]u32{
        0xbeb50000, 0x3dc10000, 0x3f330000,
        0xbeb90000, 0x3e610000, 0xbce60000,
        0x3e880000, 0x3ed30000, 0x3e010000,
        0x3c580000, 0x3eea0000, 0xbef20000,
        0xbda50000, 0x3e110000, 0x3c850000,
    };

    var ctx = try Context.initDefault();
    defer ctx.deinit();
    var stencil: convolution.Module = .{};
    defer stencil.deinit(&ctx);
    var tap_buffer = try Buffer.alloc(&ctx, @sizeOf(@TypeOf(taps)));
    defer tap_buffer.free(&ctx);
    var input = try Buffer.alloc(&ctx, @sizeOf(@TypeOf(upstream)));
    defer input.free(&ctx);
    var output = try Buffer.alloc(&ctx, input.len);
    defer output.free(&ctx);
    try tap_buffer.copyFromHost(&ctx, std.mem.asBytes(&taps));
    try input.copyFromHost(&ctx, std.mem.asBytes(&upstream));
    try stencil.staticInputVjp(&ctx, row_count, width, scale, tap_buffer, input, output, true);
    var host = try readback(&ctx, output);
    defer host.free(&ctx);
    for (expected, 0..) |value, index| {
        const bits = std.mem.readInt(u32, host.constBytes()[index * 4 ..][0..4], .little);
        try std.testing.expectEqual(value, bits);
    }
}

const built_architectures = @import("architectures/built.zig");
