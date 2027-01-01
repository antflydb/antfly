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

//! Bounded next-token qualification for a frozen Gemma 4 CUDA decoder.
//! Cache raw vocabulary logits so the native quantized projection and the
//! adapter share one softcap. Only the two adapter matrices receive gradients.
const std = @import("std");
const factory = @import("../architectures/session_factory.zig");
const gpt = @import("../architectures/gpt.zig");
const cuda = @import("../ops/cuda/cuda_compute.zig");
const parallel = @import("../ops/cuda/data_parallel.zig");
const qat = @import("qat_head_cuda.zig");
const Buffer = @import("../ops/cuda/buffer.zig").DeviceBuffer;
const training = @import("frozen_head_lora_cuda.zig");
const Example = struct { input_ids: []const i64, target: u32 };
const Job = struct {
    model_dir: []const u8,
    output_dir: []const u8,
    examples: []const Example,
    rank: u32 = 4,
    steps: u32 = 2,
    learning_rate: f64 = 0.001,
    seed: u64 = 7,
    qat: ?qat.Schedule = null,
};

fn project(a: std.mem.Allocator, cb: anytype, cfg: gpt.Config, trainer: *training.Trainer, ex: Example) !training.Batch {
    const ctx = trainer.ctx;
    const n = ex.input_ids.len;
    const hidden = try gpt.forwardHiddenTensorWithCudaReplay(cb, a, cfg, ex.input_ids, 1, n, null, "gemma4_head");
    defer cb.free(hidden);
    const last = if (n == 1) hidden else try cb.sliceRows2D(a, hidden, n - 1, 1, cfg.hidden_size);
    defer if (last != hidden) cb.free(last);
    const h: *const cuda.CudaTensor = @ptrCast(@alignCast(last));
    if (h.dtype != .f32 or h.elem_count != cfg.hidden_size) return error.InvalidProjection;
    var batch: training.Batch = .{ .rows = 1 };
    errdefer batch.deinit(ctx);
    batch.f32 = try Buffer.alloc(ctx, h.elem_count * 4);
    batch.targets = try Buffer.alloc(ctx, 4);
    errdefer ctx.synchronize() catch @import("antfly_platform").inference_process_supervisor.restartWorker();
    try batch.f32.copyFromDevice(ctx, h.buffer, batch.f32.len);
    if (trainer.head != null) {
        batch.bf16 = try Buffer.alloc(ctx, h.elem_count * 2);
        try trainer.loss.convertF32(ctx, batch.bf16, batch.f32, cfg.hidden_size);
    } else {
        const lm = try gpt.getLmHeadWeight(cb, cfg);
        defer cb.free(lm);
        const logits = try cb.linearNoBias(last, lm, 1, cfg.hidden_size, cfg.vocab_size);
        defer cb.free(logits);
        const l: *const cuda.CudaTensor = @ptrCast(@alignCast(logits));
        if (l.dtype != .f32 or l.elem_count != cfg.vocab_size) return error.InvalidProjection;
        batch.projected = try Buffer.alloc(ctx, l.elem_count * 4);
        try batch.projected.copyFromDevice(ctx, l.buffer, batch.projected.len);
    }
    try batch.targets.copyFromHost(ctx, std.mem.asBytes(&ex.target));
    try ctx.synchronize();
    return batch;
}

/// Materialize the projection once, including for a packed GGUF source.
/// Round to the same BF16 base used by the resident merge kernel.
fn trainingHead(a: std.mem.Allocator, cb: anytype, ctx: anytype, cfg: gpt.Config) !Buffer {
    const lm = try gpt.getLmHeadWeight(cb, cfg);
    defer cb.free(lm);
    const n = try std.math.mul(u32, cfg.hidden_size, cfg.vocab_size);
    const floats = try cb.toFloat32(lm, a);
    defer a.free(floats);
    if (floats.len != n) return error.InvalidProjection;
    const words = std.mem.bytesAsSlice(u16, std.mem.sliceAsBytes(floats))[0..n];
    for (floats, 0..) |v, i| {
        const rounded = @import("qat_codec.zig").Precision.bf16.round(v);
        if (!std.math.isFinite(rounded)) return error.NonFiniteQatWeight;
        words[i] = @truncate(@as(u32, @bitCast(rounded)) >> 16);
    }
    var base = try Buffer.alloc(ctx, @as(usize, n) * 2);
    errdefer base.free(ctx);
    try base.copyFromHost(ctx, std.mem.sliceAsBytes(words));
    try ctx.synchronize();
    return base;
}

pub fn run(init: std.process.Init) !void {
    const a = std.heap.c_allocator;
    const args = try init.minimal.args.toSlice(a);
    defer a.free(args);
    if (args.len != 2) return error.ExpectedJobJson;
    const raw = try std.Io.Dir.cwd().readFileAlloc(init.io, args[1], a, .limited(1024 * 1024));
    defer a.free(raw);
    const parsed = try std.json.parseFromSlice(Job, a, raw, .{});
    defer parsed.deinit();
    const j = parsed.value;
    const world = try parallel.World.load();
    if (j.examples.len == 0 or j.examples.len > 128 or j.examples.len % world.size != 0 or j.steps == 0 or j.steps > 10000 or j.rank == 0 or j.rank > 32 or !training.validLearningRate(j.learning_rate)) return error.InvalidJob;
    if (j.qat) |q| try q.check(j.steps);
    const session = try factory.createGemma4CudaQualificationSession(a, j.model_dir);
    defer session.close();
    factory.attachIo(session, init.io);
    var cb = try factory.getComputeBackend(session, a);
    defer cb.deinit();
    if (cb.kind() != .cuda) return error.RequiredCuda;
    const cfg = factory.getGptConfig(session) orelse return error.WrongArchitecture;
    if (cfg.family != .gemma or !cfg.gemma4_channel_protocol) return error.WrongArchitecture;
    for (j.examples) |ex| {
        if (ex.input_ids.len == 0 or ex.input_ids.len > 128 or ex.target >= cfg.vocab_size) return error.InvalidExample;
        for (ex.input_ids) |id| if (id < 0 or id >= cfg.vocab_size) return error.InvalidExample;
    }
    const compute: *cuda.CudaCompute = @ptrCast(@alignCast(cb.ptr));
    const ctx = &compute.ctx;
    try ctx.makeCurrent();
    var group = try parallel.Group.init(world, ctx.stream);
    defer if (group) |*active| active.deinit();
    var blas = try @import("../ops/cuda/cublaslt.zig").CublasLt.openWithAllocator(a, ctx);
    defer blas.deinit();
    std.debug.print("Gemma4 moe={} hidden={} vocab={} cap={} rank={}/{}\n", .{ cfg.usesMoe(), cfg.hidden_size, cfg.vocab_size, cfg.final_logit_softcapping, world.rank, world.size });
    var base = if (j.qat != null) try trainingHead(a, &cb, ctx, cfg) else Buffer{};
    defer base.free(ctx);
    var trainer = try training.Trainer.init(a, ctx, &blas, if (j.qat != null) base else null, cfg.hidden_size, cfg.vocab_size, j.rank, 1, cfg.final_logit_softcapping, j.seed);
    defer trainer.deinit();
    try trainer.enablePlan(a, compute);
    var quantized = if (j.qat != null) try qat.Head.init(a, &trainer, j.qat.?) else null;
    defer if (quantized) |*q| q.deinit(a, &trainer);
    const Hash = std.crypto.hash.sha2.Sha256;
    if (group) |*active| {
        var hash = Hash.init(.{});
        hash.update(raw);
        hash.update(std.mem.asBytes(&cfg.hidden_size));
        hash.update(std.mem.asBytes(&cfg.vocab_size));
        hash.update(std.mem.asBytes(&cfg.final_logit_softcapping));
        try active.agree(ctx, hash.finalResult());
        trainer.group = active;
    }
    trainer.world = world;
    const batches = try a.alloc(training.Batch, j.examples.len / world.size);
    defer a.free(batches);
    var count: usize = 0;
    defer for (batches[0..count]) |*batch| batch.deinit(ctx);
    for (batches, 0..) |*batch, i| {
        batch.* = try project(a, &cb, cfg, &trainer, j.examples[i * world.size + world.rank]);
        count += 1;
    }
    const update_window = try @import("cuda_training_window.zig").Window.begin(ctx);
    for (0..j.steps) |i| {
        if (quantized) |*q| try q.bind(&trainer, j.qat.?.active(i));
        const result = try trainer.train(batches[i % batches.len], @intCast(i + 1), j.learning_rate);
        std.debug.print("rank={} step={} nll={d} gradient_norm={d}\n", .{ world.rank, i + 1, if (trainer.group) |g| try g.meanLoss(ctx, result.loss) else result.loss, result.gradient_norm });
    }
    try update_window.finish(ctx, j.steps);
    if (quantized) |*q| try q.bind(&trainer, true);
    for (batches, 0..) |batch, i| std.debug.print("rank={} example={} final_nll={d}\n", .{ world.rank, i, try trainer.evaluate(batch) });
    try trainer.verifyState();
    const weights = trainer.weights();
    const left = try a.alloc(f32, weights[0].len / 4);
    defer a.free(left);
    const right = try a.alloc(f32, weights[1].len / 4);
    defer a.free(right);
    try weights[0].copyToHost(ctx, std.mem.sliceAsBytes(left));
    try weights[1].copyToHost(ctx, std.mem.sliceAsBytes(right));
    try ctx.synchronize();
    var digest = Hash.init(.{});
    for ([_][]const f32{ left, right }) |values| {
        for (values) |v| if (!std.math.isFinite(v)) return error.NonFiniteWeight;
        digest.update(std.mem.sliceAsBytes(values));
    }
    if (std.mem.allEqual(f32, right, 0)) return error.NoAdapterUpdate;
    if (group) |*active| try active.agree(ctx, digest.finalResult());
    if (world.rank != 0) return;
    var stage = try @import("checkpoint_publication.zig").OwnedStagingDir.create(a, init.io, j.output_dir, "tmp");
    defer stage.deinit();
    const path = try std.fs.path.join(a, &.{ stage.path, "adapter_model.safetensors" });
    defer a.free(path);
    try @import("safetensors_checkpoint.zig").save(a, path, &.{
        .{ .name = "base_model.model.lm_head.lora_A.weight", .shape = &.{ j.rank, cfg.hidden_size }, .data = left },
        .{ .name = "base_model.model.lm_head.lora_B.weight", .shape = &.{ cfg.vocab_size, j.rank }, .data = right },
    });
    if (quantized) |*q| {
        try q.save(a, init.io, stage.path, &trainer);
        const report = try std.json.Stringify.valueAlloc(a, .{ .qat = j.qat, .qat_updates = j.qat.?.count(j.steps), .moe = cfg.usesMoe(), .target = "lm_head.weight", .input_embedding_frozen = true }, .{});
        defer a.free(report);
        const report_path = try std.fs.path.join(a, &.{ stage.path, "result.json" });
        defer a.free(report_path);
        try std.Io.Dir.cwd().writeFile(init.io, .{ .sub_path = report_path, .data = report });
    }
    try stage.publish(j.output_dir);
}
