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
const parallel = @import("ops/cuda/data_parallel.zig");
const features_store = @import("finetune/qwen4_feature_store.zig");
const state = @import("finetune/cuda_lora_state.zig");
const qat = @import("finetune/qat_head_cuda.zig");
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
    cache: ?[]const u8 = null,
    storage: features_store.Storage = .shared,
    save_state: bool = false,
    resume_state: ?[]const u8 = null,
    checkpoint_every: u32 = 0,
    logit_cache_mib: u32 = 256,
    rank: u32 = 8,
    steps: u32 = 32,
    batch_size: u32 = 16,
    learning_rate: f64 = 0.001,
    seed: u64 = 7,
    quantization: ?qat.Schedule = null,

    fn parse(args: []const [:0]const u8) !Options {
        var opts: Options = .{};
        var i: usize = 0;
        while (i < args.len) {
            const flag = args[i];
            i += 1;
            if (std.mem.eql(u8, flag, "--save-state")) {
                opts.save_state = true;
                continue;
            }
            if (std.mem.eql(u8, flag, "--ptq-q8-0") or std.mem.eql(u8, flag, "--ptq-q4-k")) {
                if (opts.quantization != null) return error.InvalidArguments;
                opts.quantization = .{ .format = if (std.mem.eql(u8, flag, "--ptq-q8-0")) .q8_0 else .q4_k, .mode = .ptq };
                continue;
            }
            if (i == args.len) return error.InvalidArguments;
            const value = args[i];
            i += 1;
            if (std.mem.eql(u8, flag, "--qat-q8-0-start") or std.mem.eql(u8, flag, "--qat-q4-k-start")) {
                if (opts.quantization != null) return error.InvalidArguments;
                opts.quantization = .{ .format = if (std.mem.eql(u8, flag, "--qat-q8-0-start")) .q8_0 else .q4_k, .start_step = try std.fmt.parseInt(u32, value, 10) };
            } else if (std.mem.eql(u8, flag, "--eval-dataset")) {
                opts.eval = value;
            } else if (std.mem.eql(u8, flag, "--feature-cache")) {
                opts.cache = value;
            } else if (std.mem.eql(u8, flag, "--feature-storage")) {
                opts.storage = std.meta.stringToEnum(features_store.Storage, value) orelse return error.InvalidArguments;
            } else if (std.mem.eql(u8, flag, "--resume-state")) {
                opts.resume_state = value;
            } else if (std.mem.eql(u8, flag, "--checkpoint-every")) {
                opts.checkpoint_every = try std.fmt.parseInt(u32, value, 10);
                if (opts.checkpoint_every == 0) return error.InvalidArguments;
            } else if (std.mem.eql(u8, flag, "--logit-cache-mib")) {
                opts.logit_cache_mib = try std.fmt.parseInt(u32, value, 10);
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
        if (opts.cache != null and opts.storage == .local) return error.FeatureCacheRequiresSharedStorage;
        if (opts.quantization) |q| try q.check(opts.steps);
        return opts;
    }
};

const Dataset = struct {
    regions: []Region,
    rows: []const *const [row_bytes]u8,
    order: []usize,

    fn open(a: std.mem.Allocator, paths: []const []const u8) !Dataset {
        const regions = try a.alloc(Region, paths.len);
        errdefer a.free(regions);
        var n: usize = 0;
        errdefer for (regions[0..n]) |*r| r.deinit();
        var total: usize = 0;
        for (paths) |path| {
            regions[n] = Region.init(a, path) catch |err| switch (err) {
                error.EmptyFile => continue,
                else => return err,
            };
            n += 1;
            const bytes = regions[n - 1].data.len;
            if (bytes % row_bytes != 0) return error.InvalidFeatureFile;
            total += bytes / row_bytes;
        }
        if (total == 0) return error.EmptyTrainingDataset;
        const indices = try a.alloc(usize, total);
        errdefer a.free(indices);
        const rows = try a.alloc(*const [row_bytes]u8, total);
        errdefer a.free(rows);
        var i: usize = 0;
        for (regions[0..n]) |region| {
            for (0..region.data.len / row_bytes) |offset| {
                indices[i] = i;
                rows[i] = region.data[offset * row_bytes ..][0..row_bytes];
                i += 1;
            }
        }
        return .{ .regions = try a.realloc(regions, n), .rows = rows, .order = indices };
    }

    fn digest(self: Dataset, persistent: bool) state.Digest {
        var hash = state.Hasher.init(.{});
        for (self.regions) |*region| {
            if (persistent) region.preserveFileCacheOnDeinit();
            hash.update(region.data);
            // Training samples shuffled rows after this sequential verification.
            region.adviseRandom();
        }
        return state.finish(hash);
    }

    fn deinit(self: *Dataset, a: std.mem.Allocator) void {
        a.free(self.order);
        a.free(self.rows);
        for (self.regions) |*r| r.deinit();
        a.free(self.regions);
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
            const row = data.rows[index];
            self.targets[i] = std.mem.readInt(u32, row[0..4], .little);
            if (self.targets[i] >= vocab) return error.InvalidTrainingTarget;
            @memcpy(self.features[i * width * 4 ..][0 .. width * 4], row[4..]);
        }
        self.batch.rows = @intCast(count);
        try self.batch.f32.copyFromHost(ctx, self.features[0 .. count * width * 4]);
        try self.batch.targets.copyFromHost(ctx, std.mem.sliceAsBytes(self.targets[0..count]));
        return self.batch;
    }

    fn evaluate(self: *Batcher, trainer: *training.Trainer, data: Dataset, warm: ?*training.ProjectionCache) !f64 {
        var sum: f64 = 0;
        var first: usize = 0;
        while (first < data.order.len) {
            const batch = try self.gather(trainer.ctx, data, first);
            sum += try trainer.evaluate(batch) * @as(f64, @floatFromInt(batch.rows));
            if (warm) |cache| try cache.remember(trainer, data.order[first..][0..batch.rows]);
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

fn containsPath(parent: []const u8, child: []const u8) bool {
    return std.mem.startsWith(u8, child, parent) and
        (parent.len == child.len or parent.len == 1 or child[parent.len] == std.fs.path.sep);
}

fn validateCachePath(arena: std.mem.Allocator, io: std.Io, output: []const u8, cache: []const u8) !void {
    if (cache.len == 0 or cache[cache.len - 1] == std.fs.path.sep) return error.InvalidFeatureCachePath;
    const cwd = try std.process.currentPathAlloc(io, arena);
    const out = try std.fs.path.resolveAlloc(arena, &.{ cwd, output });
    const dir = try std.fs.path.resolveAlloc(arena, &.{ cwd, cache });
    const periodic = try std.fmt.allocPrint(arena, "{s}.checkpoints", .{out});
    if (containsPath(dir, out) or containsPath(out, dir) or containsPath(periodic, dir) or containsPath(dir, periodic))
        return error.InvalidFeatureCachePath;
}

fn train(init: std.process.Init, model: []const u8, input: []const u8, output: []const u8, opts: Options) !void {
    const a = init.gpa;
    const cwd = std.Io.Dir.cwd();
    const io = init.io;
    const arena = init.arena.allocator();
    if (opts.cache) |dir| try validateCachePath(arena, io, output, dir);
    var temp = try @import("finetune/checkpoint_publication.zig").OwnedStagingDir.forNewOutput(a, io, output);
    defer temp.deinit();
    const stage = try std.fs.path.join(arena, &.{ temp.path, "adapter" });
    const world = try parallel.World.load();
    const base = try head.Head.open(a, model);
    defer base.shards.deinit();
    // The generic SafeTensors reader marks payloads random. Both the digest
    // and upload scan the complete vocabulary projection in order.
    Region.adviseBytesSequential(base.raw);
    base.shards.keep_file_cache = opts.cache != null;
    const digest = base.digest();
    const store = try features_store.Store.prepare(a, arena, io, world, opts.storage, opts.cache, temp.path, output, model, digest, input, opts.eval);
    defer store.deinit();
    var ctx = try Context.initDefault();
    defer ctx.deinit();
    var group = try parallel.Group.init(world, ctx.stream);
    defer if (group) |*g| g.deinit();
    errdefer if (group) |*g| {
        g.failed = true;
    };
    if (group) |*g| try store.assemble(&ctx, g);
    var data = try Dataset.open(a, store.paths);
    defer data.deinit(a);
    try world.validate(data.order.len, opts.batch_size);
    var eval: ?Dataset = if (store.eval_path) |path| try Dataset.open(a, &.{path}) else null;
    defer if (eval) |*d| d.deinit(a);
    const train_hash = data.digest(opts.cache != null);
    if (group) |*g| try g.agree(&ctx, train_hash);
    try store.commit(arena, train_hash, if (eval) |d| d.digest(opts.cache != null) else null);
    const identity = trainingDigest(opts, world, store.inputs, train_hash);
    if (group) |*g| try g.agree(&ctx, identity);
    if (world.rank == 0) std.debug.print("features={s} tokens={}\n", .{ if (store.hit != null) "reused" else "captured", data.order.len });
    var blas = try Blas.open(&ctx);
    defer blas.deinit();
    var weights = try uploadHead(&ctx, base.raw);
    defer weights.free(&ctx);
    const batch_size: u32 = @intCast(@min(opts.batch_size, data.order.len) / world.size);
    var trainer = try training.Trainer.initWithProjection(a, &ctx, &blas, weights, width, vocab, opts.rank, batch_size, .uncapped_f32, opts.seed);
    defer trainer.deinit();
    var batches = try Batcher.init(a, &ctx, batch_size);
    defer batches.deinit(a, &ctx);
    errdefer ctx.synchronize() catch @import("antfly_platform").inference_process_supervisor.restartWorker();
    trainer.world = world;
    if (group) |*g| trainer.group = g;
    const completed = if (opts.resume_state) |path| try state.restore(a, io, path, &ctx, state.headSlots(&trainer), opts.steps, identity) else 0;
    if (group) |*g| {
        var restored = state.Hasher.init(.{});
        restored.update(&identity);
        state.hashInt(&restored, u32, completed);
        try g.agree(&ctx, state.finish(restored));
        if (completed > 0) try trainer.verifyState();
    }
    var quantized = if (opts.quantization != null) try qat.Head.init(a, &trainer, opts.quantization.?) else null;
    defer if (quantized) |*q| q.deinit(a, &trainer);
    if (quantized) |*q| try q.bind(&trainer, true);
    // Quantized training can change its effective head between steps.
    const budget = if (opts.quantization == null and opts.steps > completed + 1) @as(usize, opts.logit_cache_mib) * 1024 * 1024 else 0;
    var logits = try training.ProjectionCache.init(a, &trainer, data.order.len, budget);
    defer logits.deinit(a, &trainer);
    const before = if (world.rank == 0) try batches.evaluate(&trainer, data, &logits) else 0;
    const eval_before = if (eval) |d| try batches.evaluate(&trainer, d, null) else null;
    var rng = std.Random.DefaultPrng.init(opts.seed);
    var first = data.order.len;
    // Replay only the deterministic host permutations. This preserves the
    // original in-place shuffles, even at a partial tail across many epochs.
    const update_window = try @import("finetune/cuda_training_window.zig").Window.begin(&ctx);
    for (1..opts.steps + 1) |step| {
        if (first == data.order.len) {
            rng.random().shuffle(usize, data.order);
            first = 0;
        }
        const end = @min(first + opts.batch_size, data.order.len);
        if (step <= completed) {
            first = end;
            continue;
        }
        const local = world.slice(first, end);
        var shard = data;
        shard.order = data.order[local.start..local.end];
        var batch = try batches.gather(&ctx, shard, 0);
        batch.projected = try logits.gather(&trainer, shard.order);
        if (quantized) |*q| try q.bind(&trainer, opts.quantization.?.active(step - 1));
        const result = try trainer.train(batch, @intCast(step), opts.learning_rate);
        if (batch.projected.len == 0) try logits.remember(&trainer, shard.order);
        const loss = if (trainer.group) |g| try g.meanLoss(&ctx, result.loss) else result.loss;
        if (world.rank == 0) std.debug.print("step={} tokens={} nll={d} grad_norm={d}\n", .{ step, end - first, loss, result.gradient_norm });
        first = end;
        if (opts.checkpoint_every != 0 and step % opts.checkpoint_every == 0 and step < opts.steps) {
            try trainer.verifyState();
            if (world.rank == 0) {
                const path = try std.fmt.allocPrint(a, "{s}.checkpoints/step-{d}", .{ output, step });
                defer a.free(path);
                try state.save(a, io, path, &ctx, state.headSlots(&trainer), @intCast(step), identity);
            }
            if (group) |*g| try g.agree(&ctx, identity);
        }
    }
    try update_window.finish(&ctx, opts.steps - completed);
    try trainer.verifyState();
    if (world.rank != 0) return;
    try checkpoint.saveAndVerify(a, io, stage, model, &trainer, null);
    if (quantized) |*q| {
        try q.bind(&trainer, true);
        try q.save(a, io, stage, &trainer);
    }
    const save = opts.save_state or opts.checkpoint_every > 0;
    if (save) try state.save(a, io, stage, &ctx, state.headSlots(&trainer), opts.steps, identity);
    try checkpoint.writeResult(a, io, stage, .{
        .qat = opts.quantization,
        .qat_updates = if (opts.quantization) |q| q.count(opts.steps) else 0,
        .steps = opts.steps,
        .world_size = world.size,
        .resumed_steps = completed,
        .training_state = if (save) @as(?[]const u8, state.file_name) else null,
        .logit_cache_bytes = logits.table.len,
        .logit_cache_hits = logits.hits,
        .feature_storage = @tagName(opts.storage),
        .feature_cache_hit = store.hit != null,
        .features_blake3 = &std.fmt.bytesToHex(train_hash, .lower),
        .seed = opts.seed,
        .learning_rate = opts.learning_rate,
        .batch_size = opts.batch_size,
        .base_head_sha256 = &digest,
        .train_tokens = data.order.len,
        .train_nll_before = before,
        .train_nll_after = try batches.evaluate(&trainer, data, null),
        .eval_tokens = if (eval) |d| d.order.len else 0,
        .eval_nll_before = eval_before,
        .eval_nll_after = if (eval) |d| try batches.evaluate(&trainer, d, null) else null,
    });
    try std.Io.Dir.renamePreserve(cwd, stage, cwd, output, io);
    if (save) try state.syncDirectory(io, std.fs.path.dirname(output) orelse ".");
}

fn trainingDigest(opts: Options, world: parallel.World, inputs: state.Digest, train_hash: state.Digest) state.Digest {
    var hash = state.Hasher.init(.{});
    hash.update("qwen4-head-adamw-inplace-shuffle-v1");
    if (opts.quantization) |q| {
        hash.update(if (q.format == .q8_0) "qwen4-output-q8_0-v1" else "qwen4-output-q4_k-v1");
        hash.update(@tagName(q.mode));
        state.hashInt(&hash, u64, q.start_step);
    }
    hash.update(&inputs);
    hash.update(&train_hash);
    world.bind(&hash);
    state.hashInt(&hash, u32, opts.rank);
    state.hashInt(&hash, u32, opts.batch_size);
    state.hashInt(&hash, u64, opts.seed);
    state.hashInt(&hash, u64, @bitCast(opts.learning_rate));
    return state.finish(hash);
}

pub fn main(init: std.process.Init) !void {
    const args = try init.minimal.args.toSlice(init.arena.allocator());
    if (args.len >= 2 and (std.mem.eql(u8, args[1], "live") or std.mem.eql(u8, args[1], "score-live") or std.mem.eql(u8, args[1], "generate-live"))) return @import("finetune/qwen4_live.zig").run(init, args);
    if (args.len == 5 and std.mem.eql(u8, args[1], "plan")) return @import("finetune/qwen4_plan.zig").emit(init, args[2], args[3], try std.fmt.parseInt(u32, args[4], 10));
    if (args.len >= 5 and std.mem.eql(u8, args[1], "train")) return train(init, args[2], args[3], args[4], try Options.parse(args[5..]));
    if (args.len == 5 and std.mem.eql(u8, args[1], "merge")) return @import("finetune/lora_merge.zig").runCuda(init.io, args[2], args[3], args[4], .qwen4);
    std.debug.print("usage: {s} live MODEL decoder|vision|joint TRAIN.jsonl OUTPUT [--expert-schedule auto|ordered_tiles|packed_tiles|grouped] [--activations retained|checkpointed] [--eval-dataset FILE] [--resume-state FILE] [--rank N] [--steps N] [--learning-rate RATE]\n       {s} score-live MODEL decoder|vision|joint EVAL.jsonl ADAPTER [--expert-schedule auto|ordered_tiles|packed_tiles|grouped] [--rank N]\n       {s} generate-live MODEL decoder|vision|joint PROMPTS.jsonl ADAPTER|- [--expert-schedule auto|ordered_tiles|packed_tiles|grouped] [--rank N] [--max-tokens N]\n       {s} plan MODEL head|decoder|vision|joint RANK\n       {s} merge MODEL ADAPTER OUTPUT_DIR\n       {s} train MODEL DATASET.jsonl OUTPUT [--eval-dataset FILE] [--feature-storage shared|local] [--feature-cache DIR] [--logit-cache-mib N] [--save-state] [--qat-q8-0-start N | --ptq-q8-0 | --qat-q4-k-start N | --ptq-q4-k] [--checkpoint-every N] [--resume-state FILE] [--rank N] [--steps N] [--batch-size N] [--learning-rate RATE] [--seed N]\n", .{ args[0], args[0], args[0], args[0], args[0], args[0] });
    if (args.len != 2 or !std.mem.eql(u8, args[1], "--help")) return error.InvalidArguments;
}

test "CUDA frozen vocabulary LoRA feature batches keep shuffled labels aligned in a partial batch" {
    try built_architectures.skipUnless(.qwen4);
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
    var data = try Dataset.open(a, &.{path});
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

test "CUDA frozen vocabulary LoRA cache and resume options bind optimizer and data identity" {
    try built_architectures.skipUnless(.qwen4);
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    for ([_][]const u8{ "out", "out/features", "out.checkpoints", "a/../out" }) |path| {
        try std.testing.expectError(error.InvalidFeatureCachePath, validateCachePath(arena.allocator(), std.testing.io, "out", path));
    }
    try validateCachePath(arena.allocator(), std.testing.io, "out", "out-cache");
    try std.testing.expectError(error.FeatureCacheRequiresSharedStorage, Options.parse(&.{ "--feature-storage", "local", "--feature-cache", "dir" }));
    try std.testing.expectError(error.InvalidArguments, Options.parse(&.{ "--checkpoint-every", "0" }));
    const opts = try Options.parse(&.{ "--save-state", "--steps", "4", "--feature-cache", "cache" });
    const digest = trainingDigest(opts, .{}, @splat(3), @splat(4));
    var changed = opts;
    changed.logit_cache_mib = (try Options.parse(&.{ "--logit-cache-mib", "0" })).logit_cache_mib;
    try std.testing.expectEqual(0, changed.logit_cache_mib);
    changed.steps += 1;
    changed.save_state = false;
    changed.cache = null;
    try std.testing.expectEqual(digest, trainingDigest(changed, .{}, @splat(3), @splat(4)));
    changed.seed += 1;
    try std.testing.expect(!std.meta.eql(digest, trainingDigest(changed, .{}, @splat(3), @splat(4))));
    try std.testing.expect(!std.meta.eql(digest, trainingDigest(opts, .{ .size = 2 }, @splat(3), @splat(4))));
    try std.testing.expect(!std.meta.eql(digest, trainingDigest(opts, .{}, @splat(3), @splat(5))));
}

const built_architectures = @import("architectures/built.zig");
