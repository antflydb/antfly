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

//! Text SFT on the final supervised assistant reply of the native NVFP4 decoder.
const std = @import("std");
const capture = @import("qwen4_training_features.zig");
const head = @import("finetune/qwen4_head.zig");
const training = @import("finetune/frozen_head_lora_cuda.zig");
const checkpoint = @import("finetune/cuda_lora_checkpoint.zig");
const Region = @import("util/c_file.zig").MmapRegion;
const Context = @import("ops/cuda/context.zig").CudaContext;
const Blas = @import("ops/cuda/cublaslt.zig").CublasLt;
const Buffer = @import("ops/cuda/buffer.zig").DeviceBuffer;
const Loss = @import("ops/cuda/softcapped_cross_entropy.zig").Module;
const width = head.spec.input;
const vocab = head.spec.output;
const row_bytes = (1 + width) * 4;

const Options = struct {
    eval: ?[]const u8 = null,
    rank: u32 = 8,
    steps: u32 = 32,
    batch_size: u32 = 16,
    learning_rate: f64 = 0.001,
    seed: u64 = 7,

    fn parse(args: []const [:0]const u8) !Options {
        if (args.len % 2 != 0) return error.InvalidArguments;
        var opts: Options = .{};
        var i: usize = 0;
        while (i < args.len) : (i += 2) {
            const flag = args[i];
            const value = args[i + 1];
            if (std.mem.eql(u8, flag, "--eval-dataset")) {
                opts.eval = value;
            } else if (std.mem.eql(u8, flag, "--rank")) {
                opts.rank = try std.fmt.parseInt(u32, value, 10);
            } else if (std.mem.eql(u8, flag, "--steps")) {
                opts.steps = try std.fmt.parseInt(u32, value, 10);
            } else if (std.mem.eql(u8, flag, "--batch-size")) {
                opts.batch_size = try std.fmt.parseInt(u32, value, 10);
            } else if (std.mem.eql(u8, flag, "--learning-rate")) {
                opts.learning_rate = try std.fmt.parseFloat(f64, value);
            } else if (std.mem.eql(u8, flag, "--seed")) {
                opts.seed = try std.fmt.parseInt(u64, value, 10);
            } else return error.InvalidArguments;
        }
        if (opts.rank == 0 or opts.rank > width or opts.steps == 0 or opts.steps > 16777216 or opts.batch_size == 0 or !training.validLearningRate(opts.learning_rate)) return error.InvalidArguments;
        return opts;
    }
};

const Dataset = struct {
    region: Region,
    order: []usize,

    fn open(a: std.mem.Allocator, path: []const u8) !Dataset {
        var region = try Region.init(a, path);
        errdefer region.deinit();
        if (region.data.len == 0 or region.data.len % row_bytes != 0) return error.InvalidFeatureFile;
        const indices = try a.alloc(usize, region.data.len / row_bytes);
        for (indices, 0..) |*index, i| index.* = i;
        return .{ .region = region, .order = indices };
    }

    fn deinit(self: *Dataset, a: std.mem.Allocator) void {
        a.free(self.order);
        self.region.deinit();
    }
};

const Batcher = struct {
    features: []u8,
    targets: []u32,
    batch: training.Batch,

    fn init(a: std.mem.Allocator, ctx: *Context, size: u32) !Batcher {
        const features = try a.alloc(u8, @as(usize, size) * width * 4);
        errdefer a.free(features);
        const targets = try a.alloc(u32, size);
        errdefer a.free(targets);
        var batch: training.Batch = .{ .rows = 0 };
        errdefer batch.deinit(ctx);
        batch.f32 = try Buffer.alloc(ctx, features.len);
        batch.targets = try Buffer.alloc(ctx, targets.len * 4);
        return .{ .features = features, .targets = targets, .batch = batch };
    }

    fn deinit(self: *Batcher, a: std.mem.Allocator, ctx: *Context) void {
        self.batch.deinit(ctx);
        a.free(self.features);
        a.free(self.targets);
    }

    fn gather(self: *Batcher, ctx: *Context, data: Dataset, first: usize) !training.Batch {
        const count = @min(self.targets.len, data.order.len - first);
        for (data.order[first..][0..count], 0..) |index, i| {
            const row = data.region.data[index * row_bytes ..][0..row_bytes];
            self.targets[i] = std.mem.readInt(u32, row[0..4], .little);
            if (self.targets[i] >= vocab) return error.InvalidTrainingTarget;
            @memcpy(self.features[i * width * 4 ..][0 .. width * 4], row[4..]);
        }
        self.batch.rows = @intCast(count);
        try self.batch.f32.copyFromHost(ctx, self.features[0 .. count * width * 4]);
        try self.batch.targets.copyFromHost(ctx, std.mem.sliceAsBytes(self.targets[0..count]));
        return self.batch;
    }

    fn evaluate(self: *Batcher, trainer: *training.Trainer, data: Dataset) !f64 {
        var sum: f64 = 0;
        var first: usize = 0;
        while (first < data.order.len) {
            const batch = try self.gather(trainer.ctx, data, first);
            sum += try trainer.evaluate(batch) * @as(f64, @floatFromInt(batch.rows));
            first += batch.rows;
        }
        return sum / @as(f64, @floatFromInt(data.order.len));
    }
};

fn uploadHead(ctx: *Context, raw: []const u8) !Buffer {
    var weights = try Buffer.alloc(ctx, raw.len * 2);
    errdefer weights.free(ctx);
    var chunk = try Buffer.alloc(ctx, 16 << 20);
    defer chunk.free(ctx);
    var convert: Loss = .{};
    defer convert.deinit(ctx);
    errdefer ctx.synchronize() catch @import("antfly_platform").inference_process_supervisor.restartWorker();
    var offset: usize = 0;
    while (offset < raw.len) {
        const bytes = @min(chunk.len, raw.len - offset);
        try chunk.copyFromHost(ctx, raw[offset..][0..bytes]);
        try convert.convertBf16(ctx, try weights.borrowRange(offset * 2, bytes * 2), chunk, @intCast(bytes / 2));
        try ctx.synchronize();
        offset += bytes;
    }
    return weights;
}

fn train(init: std.process.Init, model: []const u8, input: []const u8, output: []const u8, opts: Options) !void {
    const a = init.gpa;
    const cwd = std.Io.Dir.cwd();
    const io = init.io;
    var temp = try @import("finetune/embedding_gemma2_fs.zig").OwnedStagingDir.forNewOutput(a, io, output);
    defer temp.deinit();
    const arena = init.arena.allocator();
    const stage = try std.fs.path.join(arena, &.{ temp.path, "adapter" });
    const splits = [_]capture.Dataset{
        .{ .input = input, .output = try std.fs.path.join(arena, &.{ temp.path, "train.bin" }) },
        .{ .input = opts.eval orelse "", .output = try std.fs.path.join(arena, &.{ temp.path, "eval.bin" }) },
    };
    try capture.writeDatasets(a, io, model, splits[0..if (opts.eval != null) @as(usize, 2) else 1]);
    var data = try Dataset.open(a, splits[0].output);
    defer data.deinit(a);
    var eval: ?Dataset = if (opts.eval != null) try Dataset.open(a, splits[1].output) else null;
    defer if (eval) |*d| d.deinit(a);
    var ctx = try Context.initDefault();
    defer ctx.deinit();
    var blas = try Blas.open(&ctx);
    defer blas.deinit();
    const base = try head.Head.open(a, model);
    defer base.shards.deinit();
    const digest = base.digest();
    var weights = try uploadHead(&ctx, base.raw);
    defer weights.free(&ctx);
    const batch_size: u32 = @intCast(@min(opts.batch_size, @max(data.order.len, if (eval) |d| d.order.len else 0)));
    var trainer = try training.Trainer.initWithProjection(a, &ctx, &blas, weights, width, vocab, opts.rank, batch_size, .uncapped_f32, opts.seed);
    defer trainer.deinit();
    var batches = try Batcher.init(a, &ctx, batch_size);
    defer batches.deinit(a, &ctx);
    errdefer ctx.synchronize() catch @import("antfly_platform").inference_process_supervisor.restartWorker();
    const before = try batches.evaluate(&trainer, data);
    const eval_before = if (eval) |d| try batches.evaluate(&trainer, d) else null;
    var rng = std.Random.DefaultPrng.init(opts.seed);
    var first = data.order.len;
    for (1..opts.steps + 1) |step| {
        if (first == data.order.len) {
            rng.random().shuffle(usize, data.order);
            first = 0;
        }
        const batch = try batches.gather(&ctx, data, first);
        _ = try trainer.train(batch, @intCast(step), opts.learning_rate);
        first += batch.rows;
    }
    try checkpoint.saveAndVerify(a, io, stage, model, &trainer, null);
    try checkpoint.writeResult(a, io, stage, .{
        .steps = opts.steps,
        .seed = opts.seed,
        .learning_rate = opts.learning_rate,
        .batch_size = opts.batch_size,
        .base_head_sha256 = &digest,
        .train_tokens = data.order.len,
        .train_nll_before = before,
        .train_nll_after = try batches.evaluate(&trainer, data),
        .eval_tokens = if (eval) |d| d.order.len else 0,
        .eval_nll_before = eval_before,
        .eval_nll_after = if (eval) |d| try batches.evaluate(&trainer, d) else null,
    });
    try std.Io.Dir.renamePreserve(cwd, stage, cwd, output, io);
}

pub fn main(init: std.process.Init) !void {
    const args = try init.minimal.args.toSlice(init.arena.allocator());
    if (args.len >= 5 and std.mem.eql(u8, args[1], "train")) return train(init, args[2], args[3], args[4], try Options.parse(args[5..]));
    if (args.len == 5 and std.mem.eql(u8, args[1], "merge")) return @import("finetune/lora_merge.zig").runCuda(init.io, args[2], args[3], args[4], .qwen4);
    std.debug.print("usage: {s} train MODEL DATASET.jsonl OUTPUT [--eval-dataset FILE] [--rank N] [--steps N] [--batch-size N] [--learning-rate RATE] [--seed N]\n       {s} merge MODEL ADAPTER OUTPUT\n", .{ args[0], args[0] });
    if (args.len != 2 or !std.mem.eql(u8, args[1], "--help")) return error.InvalidArguments;
}

test "CUDA frozen vocabulary LoRA feature batches keep shuffled labels aligned in a partial batch" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const labels = [_]u32{ 7, 3, 9 };
    const values = [_]f32{ 1.125, -2.25, 3.5 };
    const file = try tmp.dir.createFile(io, "train.bin", .{});
    {
        defer file.close(io);
        var row: [width]f32 = @splat(0);
        for (labels, values) |label, value| {
            row[0] = value;
            try file.writeStreamingAll(io, std.mem.asBytes(&label));
            try file.writeStreamingAll(io, std.mem.asBytes(&row));
        }
    }
    const path = try tmp.dir.realPathFileAlloc(io, "train.bin", a);
    defer a.free(path);
    var data = try Dataset.open(a, path);
    defer data.deinit(a);
    @memcpy(data.order, &[_]usize{ 2, 0, 1 });
    var ctx = try Context.initDefault();
    defer ctx.deinit();
    var batcher = try Batcher.init(a, &ctx, 2);
    defer batcher.deinit(a, &ctx);
    for ([_]usize{ 0, 2 }) |first| {
        const batch = try batcher.gather(&ctx, data, first);
        const n = @min(2, labels.len - first);
        try std.testing.expectEqual(n, batch.rows);
        var actual_labels: [2]u32 = undefined;
        var features: [2 * width]f32 = undefined;
        try batch.targets.copyToHost(&ctx, std.mem.sliceAsBytes(actual_labels[0..n]));
        try batch.f32.copyToHost(&ctx, std.mem.sliceAsBytes(features[0 .. n * width]));
        try ctx.synchronize();
        for (data.order[first..][0..n], 0..) |index, i| {
            try std.testing.expectEqual(labels[index], actual_labels[i]);
            try std.testing.expectEqual(values[index], features[i * width]);
        }
    }
}
