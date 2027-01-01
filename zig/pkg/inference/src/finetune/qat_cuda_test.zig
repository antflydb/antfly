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

//! Independent CPU oracle for the operation shared by resident trainers.
const std = @import("std");
const cuda = @import("../ops/cuda/buffer.zig");
const Buffer = cuda.DeviceBuffer;
const codec = @import("qat_codec.zig");
const qat = @import("qat_cuda.zig");

test "QAT CUDA merged BF16 LoRA matches Q8_0 and Q4_K pack, decode, padding and refresh" {
    const a = std.testing.allocator;
    var device = try @import("../graph/resident_training_fixture.zig").CudaDevice.init(a);
    defer device.deinit();
    const ctx = &device.backend.ctx;
    inline for (.{ codec.Format.q8_0, codec.Format.q4_k }) |format| {
        const cols = comptime format.width() * 2;
        const rows = 7;
        const rank = 3;
        var w: [rows * cols]u16 = undefined;
        var left: [rank * cols]f32 = undefined;
        var right: [(rows - 1) * rank]f32 = undefined;
        var random = std.Random.DefaultPrng.init(41);
        for (&w) |*v| v.* = @truncate(@as(u32, @bitCast(random.random().float(f32) - 0.5)) >> 16);
        for (&left) |*v| v.* = random.random().float(f32) - 0.5;
        for (&right) |*v| v.* = random.random().float(f32) - 0.5;
        // Inactive padding includes a zero block and exact round-away ties.
        @memset(w[w.len - cols ..], 0);
        w[w.len - 1] = 0x42fe;
        w[w.len - 2] = 0xbf00;
        w[w.len - 3] = 0x3f00;
        var base = try Buffer.alloc(ctx, @sizeOf(@TypeOf(w)));
        defer base.free(ctx);
        var da = try Buffer.alloc(ctx, @sizeOf(@TypeOf(left)));
        defer da.free(ctx);
        var db = try Buffer.alloc(ctx, @sizeOf(@TypeOf(right)));
        defer db.free(ctx);
        const matrix = qat.Matrix{ .base = base, .a = da, .b = db, .rows = rows, .format = format, .cols = cols, .rank = rank, .scale = 0.75, .padding = 1 };
        var resident = try qat.Resident.init(a, ctx, &.{matrix});
        defer resident.deinit(a);
        try base.copyFromHost(ctx, std.mem.asBytes(&w));
        try da.copyFromHost(ctx, std.mem.asBytes(&left));
        var encoded: [rows * cols / format.width() * format.size()]u8 = undefined;
        var packed_bytes = try Buffer.alloc(ctx, encoded.len);
        defer packed_bytes.free(ctx);
        for (0..2) |pass| {
            if (pass != 0) right[0] += 1;
            try db.copyFromHost(ctx, std.mem.asBytes(&right));
            try resident.refresh(&.{matrix});
            var actual: [rows * cols]u16 = undefined;
            try resident.weights[0].copyToHost(ctx, std.mem.asBytes(&actual));
            // A nonzero block offset exercises vocabulary export chunking.
            try matrix.merge(ctx, &resident.program, resident.weights[0], resident.status, packed_bytes, 1, try matrix.blocks() - 1);
            try packed_bytes.copyToHost(ctx, encoded[format.size()..]);
            try ctx.synchronize();
            var deployed: [rows * cols]u16 = undefined;
            try @import("qat_bf16.zig").merge(format, &deployed, std.mem.asBytes(&w), cols, rank, matrix.scale, &left, &right);
            try std.testing.expectEqualSlices(u16, &actual, &deployed);
            var expected: [rows * cols]f32 = undefined;
            for (&expected, w, 0..) |*v, bits, i| {
                v.* = @bitCast(@as(u32, bits) << 16);
                if (i / cols < rows - 1) {
                    for (0..rank) |r| v.* += left[r * cols + i % cols] * right[i / cols * rank + r] * matrix.scale;
                }
            }
            var oracle: [rows * cols / format.width() * format.size()]u8 = undefined;
            try format.simulate(&expected, .bf16, &oracle);
            try std.testing.expectEqualSlices(u8, oracle[format.size()..], encoded[format.size()..]);
            for (actual, expected) |bits, v| try std.testing.expectEqual(@as(u32, @bitCast(v)), @as(u32, bits) << 16);
        }
        right[0] = std.math.nan(f32);
        try db.copyFromHost(ctx, std.mem.asBytes(&right));
        try std.testing.expectError(error.NonFiniteQatWeight, resident.refresh(&.{matrix}));
        var invalid = matrix;
        invalid.cols = if (format == .q4_k) 1152 else 63;
        try std.testing.expectError(error.InvalidQatShape, invalid.elements());
    }
}

test "QAT CUDA projection export crosses a full chunk and rejects invalid data before publication" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const dir = try tmp.dir.realPathFileAlloc(io, ".", a);
    defer a.free(dir);
    var device = try @import("../graph/resident_training_fixture.zig").CudaDevice.init(a);
    defer device.deinit();
    const ctx = &device.backend.ctx;
    const rows = qat.chunk_bytes / 34 + 1;
    const words = try a.alloc(u16, rows * 32);
    defer a.free(words);
    @memset(words, 0);
    words[words.len - 1] = 0x42fe;
    var base = try Buffer.alloc(ctx, words.len * 2);
    defer base.free(ctx);
    var factors = try Buffer.alloc(ctx, 32 * 4);
    defer factors.free(ctx);
    const matrix = qat.Matrix{ .base = base, .a = factors, .b = factors, .cols = 32, .rank = 1, .rows = rows, .scale = 1, .padding = rows - 1 };
    var resident = try qat.Resident.init(a, ctx, &.{matrix});
    defer resident.deinit(a);
    var f: [32]f32 = @splat(0);
    f[0] = std.math.inf(f32);
    try base.copyFromHost(ctx, std.mem.sliceAsBytes(words));
    try factors.copyFromHost(ctx, std.mem.asBytes(&f));
    try std.testing.expectError(error.NonFiniteQatWeight, resident.save(a, io, dir, &.{matrix}, &.{"x"}));
    try std.testing.expectError(error.FileNotFound, tmp.dir.access(io, "qat", .{}));
    f[0] = 0;
    try factors.copyFromHost(ctx, std.mem.asBytes(&f));
    try resident.save(a, io, dir, &.{matrix}, &.{"x"});
    const bytes = try tmp.dir.readFileAlloc(io, codec.Overlay.path, a, .limited(qat.chunk_bytes + 4096));
    defer a.free(bytes);
    try std.testing.expectEqualStrings("GGUF", bytes[0..4]);
    const data = bytes[bytes.len - rows * 34 ..];
    for (0..rows) |i| {
        try std.testing.expectEqualSlices(u8, &.{ 0, 60 }, data[i * 34 ..][0..2]);
        for (data[i * 34 + 2 ..][0..32], 0..) |v, j| try std.testing.expectEqual(@as(u8, if (i == rows - 1 and j == 31) 127 else 0), v);
    }
}

test "QAT CUDA live MoE heads refresh after AdamW for both projection modes" {
    const training = @import("frozen_head_lora_cuda.zig");
    const Head = @import("qat_head_cuda.zig").Head;
    const a = std.testing.allocator;
    var device = try @import("../graph/resident_training_fixture.zig").CudaDevice.init(a);
    defer device.deinit();
    const ctx = &device.backend.ctx;
    var blas = try @import("../ops/cuda/cublaslt.zig").CublasLt.openWithAllocator(a, ctx);
    defer blas.deinit();
    const width = 256;
    const vocab = 128;
    var base = try Buffer.alloc(ctx, width * vocab * 4);
    defer base.free(ctx);
    var x = try Buffer.alloc(ctx, width * 2);
    defer x.free(ctx);
    const features: [width]u16 = @splat(0x3f80);
    try x.copyFromHost(ctx, std.mem.asBytes(&features));
    const zeros: [width * vocab]f32 = @splat(0);
    try base.copyFromHost(ctx, std.mem.asBytes(&zeros));
    inline for (.{ codec.Format.q8_0, codec.Format.q4_k }) |format| {
        for ([_]training.Projection{ .{ .softcapped_bf16 = 30 }, .uncapped_f32 }) |mode| {
            const weight = try base.borrowRange(0, if (mode == .uncapped_f32) width * vocab * 4 else width * vocab * 2);
            var t = try training.Trainer.initWithProjection(a, device.backend, &blas, weight, width, vocab, 4, 1, mode, 7);
            defer t.deinit();
            var batch = try training.Batch.init(ctx, &t.loss, x, &.{3}, width, vocab);
            defer batch.deinit(ctx);
            var q = try Head.init(a, &t, .{ .format = format });
            defer q.deinit(a, &t);
            try q.bind(&t, true);
            const initial = try t.evaluate(batch);
            try std.testing.expectApproxEqAbs(@log(@as(f64, vocab)), initial, 1e-5);
            const result = try t.train(batch, 1, 0.01);
            try std.testing.expect(result.gradient_norm > 0);
            // No double-counting the adapter when the merged binding is stale.
            try std.testing.expectEqual(initial, try t.evaluate(batch));
            try q.bind(&t, true);
            try std.testing.expect(try t.evaluate(batch) < initial);
            try q.bind(&t, false);
            try std.testing.expect(t.merged_head == null);
        }
    }
}

test "QAT live expert selector requires a stored layer and a known projection" {
    const Target = @import("inkling2_lora_cuda.zig").ExpertTarget;
    const target = try Target.parse("8:3:gate_up");
    const a = std.testing.allocator;
    const name = try target.module(a);
    defer a.free(name);
    try std.testing.expectEqualStrings("model.llm.layers.8.mlp.experts.3.gate_up", name);
    try std.testing.expectError(error.InvalidArguments, Target.parse("24:0:down"));
    try std.testing.expectError(error.InvalidArguments, Target.parse("2:0:invalid"));
    try std.testing.expectError(error.InvalidArguments, Target.parse("2:0:down:extra"));
}

test "QAT CUDA merged expert STE accumulates tied projection visits" {
    const lora = @import("../ops/cuda/linear_lora_f32.zig");
    const a = std.testing.allocator;
    var device = try @import("../graph/resident_training_fixture.zig").CudaDevice.init(a);
    defer device.deinit();
    const ctx = &device.backend.ctx;
    var blas = try @import("../ops/cuda/cublaslt.zig").CublasLt.openWithAllocator(a, ctx);
    defer blas.deinit();
    var math: @import("../ops/cuda/softcapped_cross_entropy.zig").Module = .{};
    defer math.deinit(ctx);
    const s = lora.Shape{ .input_width = 32, .output_width = 64, .rows = 2, .rank = 2 };
    var vjp = try lora.MergedBackward.init(ctx, s);
    defer vjp.storage.free(ctx);
    var workspace = try Buffer.alloc(ctx, 8 * 1024 * 1024);
    defer workspace.free(ctx);
    var data: [6]Buffer = @splat(.{});
    defer for (&data) |*b| b.free(ctx);
    var x: [64]u16 = undefined;
    var dy: [128]u16 = undefined;
    var left: [64]f32 = undefined;
    var right: [128]f32 = undefined;
    var da: [64]f32 = @splat(0);
    var db: [128]f32 = @splat(0);
    for (&x, 0..) |*v, i| v.* = if (i < 32) 0x3f80 else 0x4000;
    for (&dy, 0..) |*v, i| v.* = if (i < 64) 0x4000 else 0xbf80;
    // Change the second row so the two contributions do not cancel.
    dy[64] = 0x3f80;
    for (&left, 0..) |*v, i| v.* = if (i < 32) 1 else -1;
    for (&right, 0..) |*v, i| v.* = if (i % 2 == 0) 2 else 1;
    const inputs = [_][]const u8{ std.mem.asBytes(&x), std.mem.asBytes(&dy), std.mem.asBytes(&left), std.mem.asBytes(&right), std.mem.asBytes(&da), std.mem.asBytes(&db) };
    for (&data, inputs) |*b, bytes| {
        b.* = try Buffer.alloc(ctx, bytes.len);
        try b.copyFromHost(ctx, bytes);
    }
    for (0..2) |_| try vjp.run(ctx, &blas, &math, workspace, s, data[0], data[1], .{ .a = data[2], .b = data[3] }, .{ .a = data[4], .b = data[5] });
    try data[4].copyToHost(ctx, std.mem.asBytes(&da));
    try data[5].copyToHost(ctx, std.mem.asBytes(&db));
    try ctx.synchronize();
    // Two visits, sum_rows(dY^T X) has 4 in output row zero and 0 elsewhere.
    for (da, 0..) |v, i| try std.testing.expectEqual(@as(f32, if (i < 32) 16 else 8), v);
    for (db, 0..) |v, i| try std.testing.expectEqual(@as(f32, if (i == 0) 256 else if (i == 1) -256 else 0), v);
}
