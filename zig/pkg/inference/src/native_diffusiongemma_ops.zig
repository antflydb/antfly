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
//! DiffusionGemma checkpoint on the resident BF16 text path the server
//! takes, then runs the same raw prompt (no chat template, no BOS) through
//! the resident session's forward (`diffusion_gemma.TextModel`) and the
//! planned forward (`diffusion_gemma_ops.Planned`). The default mode
//! encodes the prompt on both (timed), runs one refinement pass over the
//! same seeded canvas on each against its own prefix, and prints the logits'
//! L2 difference, both argmax rows and `--repeat N` timed pairs.
//! `--full-generate` drives `block_diffusion.generate` over both (the
//! resident `TextRequest` and the planned `OpsTextRequest`, host sampler on
//! the planned side) and prints both answers and timed pairs.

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

const Backend = enum { cuda };

const Opened = struct {
    cb: ops.ComputeBackend,
    store: *native.WeightStore,
    compute: *if (build_options.enable_cuda) CudaCompute else void,

    fn close(self: *Opened, allocator: std.mem.Allocator) void {
        compute_factory.closeCuda(allocator, self.compute);
        self.store.deinitOwned();
        allocator.destroy(self.store);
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

/// Collects committed canvas ids via the `TextRequest`/`OpsTextRequest`
/// `Sink.publish` callback.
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

fn firstDivergence(a: []const u32, b: []const u32) ?usize {
    const n = @min(a.len, b.len);
    for (0..n) |i| {
        if (a[i] != b[i]) return i;
    }
    return if (a.len != b.len) n else null;
}

pub fn main(allocator: std.mem.Allocator, io: std.Io, args: []const []const u8) !void {
    if (args.len < 2) {
        std.debug.print("usage: antfly-inference-dev diffusion_gemma generate --model <dir> <prompt> [--backend cuda] [--seed N] [--repeat N] [--full-generate] [--bisect-layers] [--max-tokens N]\n", .{});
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
    var bisect_layers = false;
    var i: usize = 2;
    while (i < args.len) {
        if (std.mem.eql(u8, args[i], "--full-generate")) {
            full_generate = true;
            i += 1;
            continue;
        }
        if (std.mem.eql(u8, args[i], "--bisect-layers")) {
            bisect_layers = true;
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
    // not a chat CLI, and it keeps both paths' prompt ids trivially
    // identical without pulling in manifest/chat-template machinery.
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
    const cuda_active = arithmetic.cudaActive(cb);

    // Load the resident BF16 text path the server takes, so the planned
    // forward borrows its expert banks.
    const resident = if (comptime build_options.enable_cuda) arithmetic.residentTextQualified(store, 30, 8, opened.compute.ctx.info.compute_major, opened.compute.ctx.info.compute_minor) else false;
    const previous_resident = arithmetic.setResidentText(resident);
    defer _ = arithmetic.setResidentText(previous_resident);
    const now = @import("antfly_platform").time.monotonicNs;
    const load_started = now();
    var weights = try model.TextModel.loadGguf(cb, allocator, store);
    defer weights.deinit(cb);
    const loaded = now();

    std.debug.print(
        "diffusiongemma-ops: backend={s} layers={d} vocab={d} top_k={d} canonical_bf16={} cuda_active={} prompt_tokens={d} load_s={d:.2}\n",
        .{ @tagName(backend), weights.layers.len, weights.cfg.vocab_size, weights.cfg.num_experts_per_tok, canonical_bf16, cuda_active, prompt_ids.len, @as(f64, @floatFromInt(loaded - load_started)) / 1e9 },
    );
    if (!diffusion_ops.supported(cb, &weights)) {
        std.debug.print("diffusiongemma-ops: the planned forward needs grouped attention, device routes and resident BF16 expert banks (resident={})\n", .{resident});
        return error.UnsupportedBackendOp;
    }
    const planned = try diffusion_ops.Planned.create(allocator, cb.*, &weights);
    defer planned.destroy();

    if (full_generate) {
        try runFullGenerate(allocator, cb, &weights, planned, tokenizer, prompt_ids, seed, max_tokens, repeat, now);
        return;
    }
    try runSinglePass(allocator, cb, &weights, planned, prompt_ids, seed, repeat, now, bisect_layers);
}

/// `--bisect-layers`: each decoder-side layer of the resident and the
/// planned forward on the same input rows (the resident layer's previous
/// output) against each forward's own prompt cache, so one layer's
/// disagreement shows without the layers before it.
fn relDiff(allocator: std.mem.Allocator, cb: *const ops.ComputeBackend, hand: anytype, other: @TypeOf(hand)) ![2]f64 {
    try cb.synchronize();
    const h = try cb.toFloat32(hand, allocator);
    defer allocator.free(h);
    const o = try cb.toFloat32(other, allocator);
    defer allocator.free(o);
    if (h.len != o.len) return error.InvalidShape;
    var diff: f64 = 0;
    var norm: f64 = 0;
    for (h, o) |x, y| {
        diff += (@as(f64, x) - y) * (@as(f64, x) - y);
        norm += @as(f64, x) * x;
    }
    return .{ @sqrt(diff / @max(norm, 1e-30)), @sqrt(norm) };
}

/// The encoder side of `--bisect-layers`: each layer of both forwards on
/// the same prompt rows from an empty prefix (the resident layer's previous
/// output), so a layer's own disagreement shows without its cache's.
fn bisectEncoderLayers(allocator: std.mem.Allocator, cb: *const ops.ComputeBackend, weights: *model.TextModel, planned: *diffusion_ops.Planned, prompt_ids: []const i64) !void {
    var hidden = try weights.embed(cb, prompt_ids);
    defer cb.free(hidden);
    for (weights.layers, 0..) |layer, index| {
        var scratch: model.EncoderLayerCache = .{};
        defer scratch.deinit(cb);
        const hand = try layer.forward(cb, hidden, &scratch, .encoder, null);
        errdefer cb.free(hand);
        const planned_out = try planned.debugEncoderLayer(index, hidden, prompt_ids.len);
        defer cb.free(planned_out);
        const r = try relDiff(allocator, cb, hand, planned_out);
        std.debug.print("diffusiongemma-ops: bisect encoder layer={d} sliding={} rel={e:.4} hand_l2={e:.4}\n", .{ index, layer.attention.sliding_window != 0, r[0], r[1] });
        cb.free(hidden);
        hidden = hand;
    }
}

fn bisectLayers(allocator: std.mem.Allocator, cb: *const ops.ComputeBackend, weights: *model.TextModel, planned: *diffusion_ops.Planned, cache: []model.EncoderLayerCache, planned_cache: *const diffusion_ops.Cache, canvas: []const i64) !void {
    const embeddings = try weights.embed(cb, canvas);
    defer cb.free(embeddings);
    const conditioned = try weights.conditioning.forward(cb, embeddings, null, canvas.len);
    defer cb.free(conditioned);
    var hidden = (try cb.tryRoundBf16F32(conditioned)) orelse return error.UnsupportedBackendOp;
    defer cb.free(hidden);
    for (weights.layers, cache, 0..) |layer, *entry, index| {
        const hand = try layer.forward(cb, hidden, entry, .decoder, null);
        errdefer cb.free(hand);
        const planned_out = try planned.debugDecoderLayer(index, hidden, planned_cache);
        defer cb.free(planned_out);
        try cb.synchronize();
        const h = try cb.toFloat32(hand, allocator);
        defer allocator.free(h);
        const o = try cb.toFloat32(planned_out, allocator);
        defer allocator.free(o);
        if (h.len != o.len) return error.InvalidShape;
        var diff: f64 = 0;
        var norm: f64 = 0;
        for (h, o) |x, y| {
            diff += (@as(f64, x) - y) * (@as(f64, x) - y);
            norm += @as(f64, x) * x;
        }
        std.debug.print("diffusiongemma-ops: bisect layer={d} sliding={} rel={e:.4} hand_l2={e:.4}\n", .{ index, layer.attention.sliding_window != 0, @sqrt(diff / @max(norm, 1e-30)), @sqrt(norm) });
        cb.free(hidden);
        hidden = hand;
    }
}

/// Default mode: one causal prefill (shared, read-only, built once) and one
/// decoder refinement pass over a seeded canvas, run through both forwards.
/// Fast enough to repeat for a speed comparison without the production
/// sampler/block loop's up-to-48-step-per-block cost.
fn runSinglePass(allocator: std.mem.Allocator, cb: *const ops.ComputeBackend, weights: *model.TextModel, planned: *diffusion_ops.Planned, prompt_ids: []const i64, seed: u64, repeat: usize, now: *const fn () u64, bisect: bool) !void {
    const cache = try allocator.alloc(model.EncoderLayerCache, weights.layers.len);
    defer {
        for (cache) |*entry| entry.deinit(cb);
        allocator.free(cache);
    }
    @memset(cache, .{});
    const prefill_started = now();
    try weights.encodePrompt(cb, prompt_ids, cache, null, null);
    try cb.synchronize();
    const prefill_ns = now() - prefill_started;
    var planned_cache = try diffusion_ops.Cache.init(allocator, weights.layers.len);
    defer planned_cache.deinit(allocator, cb);
    const planned_started = now();
    try planned.encode(prompt_ids, &planned_cache, null);
    try cb.synchronize();
    const planned_ns = now() - planned_started;
    std.debug.print("diffusiongemma-ops: prefill_s hand={d:.3} planned={d:.3}\n", .{ @as(f64, @floatFromInt(prefill_ns)) / 1e9, @as(f64, @floatFromInt(planned_ns)) / 1e9 });
    // The same prompt again: the planned prefill replays its recording, so
    // this separates host recording and dispatch from device time.
    for (0..repeat) |again| {
        var replay = try diffusion_ops.Cache.init(allocator, weights.layers.len);
        defer replay.deinit(allocator, cb);
        const replay_started = now();
        try planned.encode(prompt_ids, &replay, null);
        try cb.synchronize();
        std.debug.print("diffusiongemma-ops: planned prefill replay={d} s={d:.3}\n", .{ again, @as(f64, @floatFromInt(now() - replay_started)) / 1e9 });
    }

    var canvas: [block_diffusion.canvas_length]i64 = undefined;
    var rng = std.Random.DefaultPrng.init(seed);
    for (&canvas) |*id| id.* = rng.random().uintLessThan(u32, weights.cfg.vocab_size);
    if (bisect) {
        if (prompt_ids.len <= 8192) try bisectEncoderLayers(allocator, cb, weights, planned, prompt_ids);
        try bisectLayers(allocator, cb, weights, planned, cache, &planned_cache, &canvas);
    }

    var round: usize = 0;
    while (round <= repeat) : (round += 1) {
        const hand_started = now();
        const hand_logits = try weights.refine(cb, &canvas, cache, null, null);
        defer cb.free(hand_logits);
        try cb.synchronize();
        const hand_ns = now() - hand_started;

        const ops_started = now();
        const ops_logits = try planned.refine(&canvas, &planned_cache, null);
        defer cb.free(ops_logits);
        try cb.synchronize();
        const ops_ns = now() - ops_started;

        if (round == 0) {
            const hand_data = try cb.toFloat32(hand_logits, allocator);
            defer allocator.free(hand_data);
            const ops_data = try cb.toFloat32(ops_logits, allocator);
            defer allocator.free(ops_data);
            if (hand_data.len != ops_data.len) return error.InvalidShape;
            const vocab = weights.cfg.vocab_size;

            var sq_diff: f64 = 0;
            var hand_sq: f64 = 0;
            var ops_sq: f64 = 0;
            for (hand_data, ops_data) |h, o| {
                sq_diff += (@as(f64, h) - @as(f64, o)) * (@as(f64, h) - @as(f64, o));
                hand_sq += @as(f64, h) * @as(f64, h);
                ops_sq += @as(f64, o) * @as(f64, o);
            }
            std.debug.print(
                "diffusiongemma-ops: pass=0 logits_l2_diff={e:.6} hand_logits_l2={e:.6} ops_logits_l2={e:.6}\n",
                .{ @sqrt(sq_diff), @sqrt(hand_sq), @sqrt(ops_sq) },
            );

            const hand_ids = try allocator.alloc(u32, canvas.len);
            defer allocator.free(hand_ids);
            const ops_ids = try allocator.alloc(u32, canvas.len);
            defer allocator.free(ops_ids);
            for (0..canvas.len) |pos| {
                hand_ids[pos] = argmaxRow(hand_data[pos * vocab ..][0..vocab]);
                ops_ids[pos] = argmaxRow(ops_data[pos * vocab ..][0..vocab]);
            }
            const match = std.mem.eql(u32, hand_ids, ops_ids);
            std.debug.print("diffusiongemma-ops: pass=0 argmax_match={}\nhand_argmax_ids: {any}\nops_argmax_ids:  {any}\n", .{ match, hand_ids, ops_ids });
            if (!match) {
                const divergence = firstDivergence(hand_ids, ops_ids);
                std.debug.print("diffusiongemma-ops: first diverging canvas position={?d}\n", .{divergence});
            }
        } else {
            const hand_tok_s = @as(f64, @floatFromInt(canvas.len)) / (@as(f64, @floatFromInt(hand_ns)) / 1e9);
            const ops_tok_s = @as(f64, @floatFromInt(canvas.len)) / (@as(f64, @floatFromInt(ops_ns)) / 1e9);
            std.debug.print(
                "diffusiongemma-ops: pair={d} hand_s={d:.3} ops_s={d:.3} hand_tok_s={d:.3} ops_tok_s={d:.3} ratio_ops_over_hand={d:.3}\n",
                .{ round, @as(f64, @floatFromInt(hand_ns)) / 1e9, @as(f64, @floatFromInt(ops_ns)) / 1e9, hand_tok_s, ops_tok_s, @as(f64, @floatFromInt(ops_ns)) / @as(f64, @floatFromInt(hand_ns)) },
            );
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
/// loop driving the hand-built `TextRequest` and `OpsTextRequest` duck-types
/// over the same driver, end to end (prefill, refinement loop, sampler,
/// block commit). Much slower per run than `runSinglePass`.
fn runFullGenerate(allocator: std.mem.Allocator, cb: *const ops.ComputeBackend, weights: *model.TextModel, planned: *diffusion_ops.Planned, tokenizer: anytype, prompt_ids: []const i64, seed: u64, max_tokens: usize, repeat: usize, now: *const fn () u64) !void {
    var hand_collector = Collector{ .allocator = allocator };
    defer hand_collector.deinit();
    var ops_collector = Collector{ .allocator = allocator };
    defer ops_collector.deinit();

    {
        var hand_request = try block_diffusion.TextRequest.init(allocator, cb, weights, prompt_ids, seed, .{ .context = &hand_collector, .publish = Collector.publish });
        defer hand_request.deinit();
        var ops_request = try diffusion_ops.OpsTextRequest.init(allocator, planned, prompt_ids, seed, .{ .context = &ops_collector, .publish = Collector.publish });
        defer ops_request.deinit();

        const hand_started = now();
        const hand_result = try block_diffusion.generate(&hand_request, max_tokens, &.{}, .{});
        const hand_ns = now() - hand_started;

        const ops_started = now();
        const ops_result = try block_diffusion.generate(&ops_request, max_tokens, &.{}, .{});
        const ops_ns = now() - ops_started;

        const match = std.mem.eql(u32, hand_collector.ids.items, ops_collector.ids.items);
        std.debug.print(
            "diffusiongemma-ops: pass=0 match={} hand_passes={d} ops_passes={d} hand_s={d:.3} ops_s={d:.3}\nhand_ids: {any}\nops_ids:  {any}\n",
            .{ match, hand_result.decoder_passes, ops_result.decoder_passes, @as(f64, @floatFromInt(hand_ns)) / 1e9, @as(f64, @floatFromInt(ops_ns)) / 1e9, hand_collector.ids.items, ops_collector.ids.items },
        );
        if (!match) {
            const divergence = firstDivergence(hand_collector.ids.items, ops_collector.ids.items);
            std.debug.print("diffusiongemma-ops: first diverging committed-id index={?d}\n", .{divergence});
        }
        for ([_][]const u8{ "hand", "planned" }, [_][]const u32{ hand_collector.ids.items, ops_collector.ids.items }) |name, ids| {
            const signed = try allocator.alloc(i32, ids.len);
            defer allocator.free(signed);
            for (signed, ids) |*dst, id| dst.* = @intCast(id);
            const text = tokenizer.decode(allocator, signed) catch continue;
            defer allocator.free(text);
            std.debug.print("diffusiongemma-ops: {s}_text: {s}\n", .{ name, text });
        }
    }

    // Interleaved speed pairs: fresh requests each round (cache/signal/rng
    // state does not carry across a `generate` call), same seed every time
    // so both paths redo the identical canvas/noise schedule.
    var round: usize = 0;
    while (round < repeat) : (round += 1) {
        hand_collector.reset();
        ops_collector.reset();
        var hand_request = try block_diffusion.TextRequest.init(allocator, cb, weights, prompt_ids, seed, .{ .context = &hand_collector, .publish = Collector.publish });
        defer hand_request.deinit();
        const hand_started = now();
        _ = try block_diffusion.generate(&hand_request, max_tokens, &.{}, .{});
        const hand_ns = now() - hand_started;

        var ops_request = try diffusion_ops.OpsTextRequest.init(allocator, planned, prompt_ids, seed, .{ .context = &ops_collector, .publish = Collector.publish });
        defer ops_request.deinit();
        const ops_started = now();
        _ = try block_diffusion.generate(&ops_request, max_tokens, &.{}, .{});
        const ops_ns = now() - ops_started;

        const hand_tok_s = @as(f64, @floatFromInt(hand_collector.ids.items.len)) / (@as(f64, @floatFromInt(hand_ns)) / 1e9);
        const ops_tok_s = @as(f64, @floatFromInt(ops_collector.ids.items.len)) / (@as(f64, @floatFromInt(ops_ns)) / 1e9);
        std.debug.print(
            "diffusiongemma-ops: pair={d} hand_s={d:.3} ops_s={d:.3} hand_tok_s={d:.3} ops_tok_s={d:.3} ratio_ops_over_hand={d:.3}\n",
            .{ round, @as(f64, @floatFromInt(hand_ns)) / 1e9, @as(f64, @floatFromInt(ops_ns)) / 1e9, hand_tok_s, ops_tok_s, @as(f64, @floatFromInt(ops_ns)) / @as(f64, @floatFromInt(hand_ns)) },
        );
    }
}
