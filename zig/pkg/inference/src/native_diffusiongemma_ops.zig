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

//! `antfly-inference-dev diffusion_gemma generate --model <dir> <prompt | @file> [--backend cuda] [--seed N]
//! [--repeat N] [--full-generate] [--max-tokens N]`: loads one
//! DiffusionGemma checkpoint with the resident BF16 text weights the server
//! loads and runs a raw prompt (no chat template, no BOS) through the
//! planned forward (`diffusion_gemma_ops.Planned`). The default mode times
//! the prompt prefill and its replays, then refinement passes over a seeded
//! canvas, and prints the first pass's argmax ids. `--full-generate` drives
//! `block_diffusion.generate` and prints the answer and timed runs.

const std = @import("std");
const build_options = @import("build_options");
const ops = @import("ops/ops.zig");
const compute_factory = @import("backends/compute_factory.zig");
const native = @import("ops/native_compute.zig");
const tensor_store_mod = @import("models/tensor_store.zig");
const model = @import("architectures/diffusion_gemma.zig");
const diffusion_ops = @import("architectures/diffusion_gemma_ops.zig");
const block_diffusion = @import("pipelines/block_diffusion.zig");
const arithmetic = @import("architectures/diffusion_gemma_arithmetic.zig");
const diffusion_media = @import("pipelines/diffusion_media.zig");
const CudaCompute = if (build_options.enable_cuda) @import("ops/cuda/cuda_compute.zig").CudaCompute else void;

const Backend = enum { cuda, metal };
const MetalCompute = if (build_options.enable_metal) @import("ops/metal_compute.zig").MetalCompute else void;
const HostedStore = @import("ops/gpu_hosted_store.zig").WeightStore;

const Opened = struct {
    cb: ops.ComputeBackend,
    store: ?*native.WeightStore = null,
    compute: *if (build_options.enable_cuda) CudaCompute else void = undefined,
    metal: ?*MetalCompute = null,
    hosted: ?*HostedStore = null,

    fn close(self: *Opened, allocator: std.mem.Allocator) void {
        if (self.metal) |metal| {
            if (comptime build_options.enable_metal) metal.deinit();
            allocator.destroy(metal);
            self.hosted.?.lazy_weights.deinit(allocator);
            allocator.destroy(self.hosted.?);
            return;
        }
        compute_factory.closeCuda(allocator, self.compute);
        self.store.?.deinitOwned();
        allocator.destroy(self.store.?);
    }
};

/// No tensor is ever registered on this store: `model.TextModel.loadGguf`
/// reads weights eagerly from a `TensorStore` it is handed directly, never
/// through `cb.getWeight`, so the backend needs no lazy weight map here --
/// only whatever `attachLazyHostStore` itself requires to be present.
fn open(allocator: std.mem.Allocator, backend: Backend) !Opened {
    switch (backend) {
        .cuda => {
            if (comptime !build_options.enable_cuda) return error.CudaNotEnabled;
            const store = try allocator.create(native.WeightStore);
            errdefer allocator.destroy(store);
            store.* = .{ .allocator = allocator, .resident_weights = .empty, .lazy_weights = .empty };
            errdefer store.deinitOwned();
            const compute = try compute_factory.createCuda(allocator, .{}, .causal_transformer, .{}, .dynamic);
            errdefer compute_factory.closeCuda(allocator, compute);
            try compute.attachLazyHostStore(store);
            const cb = try compute_factory.acquireCuda(compute, null);
            return .{ .cb = cb, .store = store, .compute = compute };
        },
        .metal => {
            if (comptime !build_options.enable_metal) return error.MetalNotEnabled;
            const hosted = try allocator.create(HostedStore);
            errdefer allocator.destroy(hosted);
            hosted.* = .{ .allocator = allocator, .prefix = "", .lazy_weights = .empty };
            const metal = try allocator.create(MetalCompute);
            errdefer allocator.destroy(metal);
            metal.* = try MetalCompute.init(allocator, hosted, null);
            return .{ .cb = metal.computeBackend(), .metal = metal, .hosted = hosted };
        },
    }
}

fn findGguf(allocator: std.mem.Allocator, io: std.Io, dir_path: []const u8) ![]u8 {
    var dir = try std.Io.Dir.cwd().openDir(io, dir_path, .{ .iterate = true });
    defer dir.close(io);
    var it = dir.iterate();
    while (try it.next(io)) |entry| {
        if (entry.kind == .file and std.mem.endsWith(u8, entry.name, ".gguf") and std.mem.indexOf(u8, entry.name, "mmproj") == null)
            return std.fs.path.join(allocator, &.{ dir_path, entry.name });
    }
    return error.FileNotFound;
}

/// Collects committed canvas ids via the `TextRequest` `Sink.publish`
/// callback.
const Collector = struct {
    allocator: std.mem.Allocator,
    ids: std.ArrayList(u32) = .empty,

    fn publish(ptr: *anyopaque, block: []const u32) !void {
        const self: *Collector = @ptrCast(@alignCast(ptr));
        try self.ids.appendSlice(self.allocator, block);
    }

    fn reset(self: *Collector) void {
        self.ids.clearRetainingCapacity();
    }

    fn deinit(self: *Collector) void {
        self.ids.deinit(self.allocator);
    }
};

pub fn main(allocator: std.mem.Allocator, io: std.Io, args: []const []const u8) !void {
    if (args.len < 2) {
        std.debug.print("usage: antfly-inference-dev diffusion_gemma generate --model <dir> <prompt> [--backend cuda] [--seed N] [--repeat N] [--full-generate] [--max-tokens N] [--unqualified] [--mapped-banks]\n", .{});
        return error.InvalidArguments;
    }
    const dir = args[0];
    // `@path` reads the prompt from a file (long prompts exceed one argument).
    const prompt_file = if (std.mem.startsWith(u8, args[1], "@")) try std.Io.Dir.cwd().readFileAlloc(io, args[1][1..], allocator, .limited(16 * 1024 * 1024)) else null;
    defer if (prompt_file) |text| allocator.free(text);
    const prompt_text = prompt_file orelse args[1];
    var backend: Backend = .cuda;
    var max_tokens: usize = block_diffusion.canvas_length;
    var seed: u64 = 17;
    var repeat: usize = 3;
    var full_generate = false;
    var unqualified = false;
    var mapped_banks = false;
    var i: usize = 2;
    while (i < args.len) {
        if (std.mem.eql(u8, args[i], "--full-generate") or std.mem.eql(u8, args[i], "--unqualified") or std.mem.eql(u8, args[i], "--mapped-banks")) {
            if (std.mem.eql(u8, args[i], "--full-generate")) full_generate = true;
            if (std.mem.eql(u8, args[i], "--unqualified")) unqualified = true;
            if (std.mem.eql(u8, args[i], "--mapped-banks")) mapped_banks = true;
            i += 1;
            continue;
        }
        if (i + 1 >= args.len) return error.InvalidArguments;
        if (std.mem.eql(u8, args[i], "--backend")) {
            backend = std.meta.stringToEnum(Backend, args[i + 1]) orelse return error.InvalidArguments;
        } else if (std.mem.eql(u8, args[i], "--max-tokens")) {
            max_tokens = try std.fmt.parseInt(usize, args[i + 1], 10);
        } else if (std.mem.eql(u8, args[i], "--seed")) {
            seed = try std.fmt.parseInt(u64, args[i + 1], 10);
        } else if (std.mem.eql(u8, args[i], "--repeat")) {
            repeat = try std.fmt.parseInt(usize, args[i + 1], 10);
        } else return error.InvalidArguments;
        i += 2;
    }

    const gguf_path = try findGguf(allocator, io, dir);
    defer allocator.free(gguf_path);

    const hf = try @import("models/tokenizer_loader.zig").loadHuggingFaceTokenizerFromDirOrGguf(allocator, dir, gguf_path);
    defer hf.deinitSelf();
    const tokenizer = hf.tokenizer();

    // Raw prompt text, no chat template, no BOS: a correctness/perf harness,
    // not a chat CLI.
    const encoding = diffusion_media.PromptEncoding{ .limit = 131072, .add_bos = false, .bos = "" };
    const prompt_ids = try encoding.tokens(allocator, tokenizer, prompt_text);
    defer allocator.free(prompt_ids);
    if (prompt_ids.len == 0) return error.EmptyPrompt;

    const gguf_store = try tensor_store_mod.GgufStore.initAbsolute(allocator, gguf_path);
    const store = gguf_store.tensorStore();
    defer store.deinit();
    const canonical_bf16 = arithmetic.hasCanonicalBf16Weights(store);

    var opened = try open(allocator, backend);
    defer opened.close(allocator);
    const cb = &opened.cb;

    // Load the text weights the server loads: the resident BF16 ones on a
    // qualified device (`--unqualified`: the F32 projections an unqualified
    // device loads), and the expert banks uploaded (`--mapped-banks`: the
    // file's pages mapped for the device, as a coherent device whose load
    // admission cannot fund the uploads reads them).
    const resident = if (comptime build_options.enable_cuda) !unqualified and arithmetic.residentTextQualified(store, 30, 8, opened.compute.ctx.info.compute_major, opened.compute.ctx.info.compute_minor) else false;
    var mapped_budget = @import("runtime/root.zig").tier.memory.RunBudget.init(.{ .host_limit_bytes = std.math.maxInt(usize) / 4, .backend_limit_bytes = std.math.maxInt(usize) / 4, .combined_limit_bytes = std.math.maxInt(usize) / 4 });
    if (comptime build_options.enable_cuda) if (mapped_banks) {
        if (!opened.compute.supportsMappedBf16Banks()) return error.UnsupportedBackendOp;
        opened.compute.mapped_bf16_funding = .{ .unplaced = &mapped_budget };
    };
    defer if (comptime build_options.enable_cuda) {
        opened.compute.mapped_bf16_funding = null;
    };
    const previous_resident = arithmetic.setResidentText(resident);
    defer _ = arithmetic.setResidentText(previous_resident);
    const cuda_active = arithmetic.cudaActive(cb);
    const now = @import("antfly_platform").time.monotonicNs;
    const load_started = now();
    var weights = try model.TextModel.loadGguf(cb, allocator, store);
    defer weights.deinit(cb);
    const loaded = now();

    std.debug.print(
        "diffusiongemma-ops: backend={s} layers={d} vocab={d} top_k={d} canonical_bf16={} cuda_active={} resident_text={} mapped_banks={} prompt_tokens={d} load_s={d:.2}\n",
        .{ @tagName(backend), weights.layers.len, weights.cfg.vocab_size, weights.cfg.num_experts_per_tok, canonical_bf16, cuda_active, resident, mapped_banks, prompt_ids.len, @as(f64, @floatFromInt(loaded - load_started)) / 1e9 },
    );
    if (!diffusion_ops.supported(cb, &weights)) {
        std.debug.print("diffusiongemma-ops: the planned forward needs grouped attention, device routes and BF16 expert banks (resident_text={})\n", .{resident});
        return error.UnsupportedDiffusionBackend;
    }
    const planned = try diffusion_ops.Planned.create(allocator, cb.*, &weights);
    defer planned.destroy();

    if (full_generate) {
        try runFullGenerate(allocator, cb, planned, tokenizer, prompt_ids, seed, max_tokens, repeat, now);
        return;
    }
    try runSinglePass(allocator, cb, planned, prompt_ids, seed, repeat, now);
}

fn seconds(ns: u64) f64 {
    return @as(f64, @floatFromInt(ns)) / 1e9;
}

/// Default mode: one causal prefill, its replays, and refinement passes over
/// a seeded canvas against the encoded prompt, with the first pass's argmax
/// ids. Fast enough to repeat without the block loop's up-to-48-pass cost.
fn runSinglePass(allocator: std.mem.Allocator, cb: *const ops.ComputeBackend, planned: *diffusion_ops.Planned, prompt_ids: []const i64, seed: u64, repeat: usize, now: *const fn () u64) !void {
    const layers = planned.text.layers.len;
    var cache = try diffusion_ops.Cache.init(allocator, layers);
    defer cache.deinit(allocator, cb);
    const prefill_started = now();
    try planned.encode(prompt_ids, &cache, null);
    try cb.synchronize();
    std.debug.print("diffusiongemma-ops: prefill_s={d:.3}\n", .{seconds(now() - prefill_started)});
    // The same prompt again: the prefill replays its recording, so this
    // separates host recording and dispatch from device time.
    for (0..repeat) |again| {
        var replay = try diffusion_ops.Cache.init(allocator, layers);
        defer replay.deinit(allocator, cb);
        const replay_started = now();
        try planned.encode(prompt_ids, &replay, null);
        try cb.synchronize();
        std.debug.print("diffusiongemma-ops: prefill replay={d} s={d:.3}\n", .{ again, seconds(now() - replay_started) });
    }

    var canvas: [block_diffusion.canvas_length]i64 = undefined;
    var rng = std.Random.DefaultPrng.init(seed);
    for (&canvas) |*id| id.* = rng.random().uintLessThan(u32, planned.text.cfg.vocab_size);
    var round: usize = 0;
    while (round <= repeat) : (round += 1) {
        const started = now();
        const logits = try planned.refine(&canvas, &cache, null);
        defer cb.free(logits);
        try cb.synchronize();
        const elapsed = now() - started;
        if (round == 0) {
            const data = try cb.toFloat32(logits, allocator);
            defer allocator.free(data);
            const vocab = planned.text.cfg.vocab_size;
            const ids = try allocator.alloc(u32, canvas.len);
            defer allocator.free(ids);
            for (ids, 0..) |*id, pos| id.* = argmaxRow(data[pos * vocab ..][0..vocab]);
            std.debug.print("diffusiongemma-ops: pass=0 s={d:.3} argmax_ids: {any}\n", .{ seconds(elapsed), ids });
        } else {
            std.debug.print("diffusiongemma-ops: pass={d} s={d:.3} tok_s={d:.3}\n", .{ round, seconds(elapsed), @as(f64, @floatFromInt(canvas.len)) / seconds(elapsed) });
        }
    }
}

fn argmaxRow(row: []const f32) u32 {
    var best: usize = 0;
    var best_value = row[0];
    for (row[1..], 1..) |v, idx| {
        if (v > best_value) {
            best_value = v;
            best = idx;
        }
    }
    return @intCast(best);
}

/// `--full-generate`: the production `pipelines/block_diffusion.generate`
/// loop end to end (prefill, refinement loop, sampler, block commit), then
/// `repeat` timed runs with the same seed.
fn runFullGenerate(allocator: std.mem.Allocator, cb: *const ops.ComputeBackend, planned: *diffusion_ops.Planned, tokenizer: anytype, prompt_ids: []const i64, seed: u64, max_tokens: usize, repeat: usize, now: *const fn () u64) !void {
    var collector = Collector{ .allocator = allocator };
    defer collector.deinit();
    var round: usize = 0;
    while (round <= repeat) : (round += 1) {
        collector.reset();
        var request = try block_diffusion.TextRequest.init(allocator, cb, planned, prompt_ids, seed, .{ .context = &collector, .publish = Collector.publish });
        defer request.deinit();
        const started = now();
        const result = try block_diffusion.generate(&request, max_tokens, &.{}, .{});
        const elapsed = now() - started;
        std.debug.print("diffusiongemma-ops: run={d} passes={d} tokens={d} s={d:.3} tok_s={d:.3}\n", .{ round, result.decoder_passes, collector.ids.items.len, seconds(elapsed), @as(f64, @floatFromInt(collector.ids.items.len)) / seconds(elapsed) });
        if (round != 0) continue;
        std.debug.print("diffusiongemma-ops: ids: {any}\n", .{collector.ids.items});
        const signed = try allocator.alloc(i32, collector.ids.items.len);
        defer allocator.free(signed);
        for (signed, collector.ids.items) |*dst, id| dst.* = @intCast(id);
        const text = tokenizer.decode(allocator, signed) catch continue;
        defer allocator.free(text);
        std.debug.print("diffusiongemma-ops: text: {s}\n", .{text});
    }
}
