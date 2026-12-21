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

//! `diffusiongemma-ops <model dir> <prompt> [--backend cuda] [--seed N]
//! [--repeat N] [--full-generate] [--max-tokens N]`: loads one
//! DiffusionGemma checkpoint and its tokenizer once, builds the *same*
//! `architectures/diffusion_gemma.zig` `TextModel`, the *same* raw (no chat
//! template, no BOS) prompt ids, the *same* causal prefill cache
//! (`TextModel.encodePrompt`, read-only afterward and shared by both sides)
//! and the *same* seeded initial canvas, then runs exactly one decoder
//! refinement pass over that canvas through both forwards: the hand-built
//! `TextModel.refine` (CUDA session) and the `ComputeBackend`-only
//! `architectures/diffusion_gemma_ops.refine`. Prints each path's logits
//! L2/mean and per-position argmax ids, diffs the argmax ids, and on a
//! mismatch prints the first diverging canvas position. `--repeat N`
//! (default 3) times N additional interleaved pairs of that single pass for
//! a speed comparison (each pair reuses the same prefill cache; no sampling
//! or canvas remask runs between repeats, so the N pairs measure the
//! forward alone).
//!
//! `--full-generate` instead drives the production `pipelines/block_diffusion
//! .generate` loop end to end (hand-built `TextRequest` vs.
//! `OpsTextRequest`, both duck-typed over the same driver), sampling and
//! committing blocks up to `--max-tokens`; this exercises the full
//! prefill/sampler/block loop but is far slower per run (every refinement
//! step until commit, up to `Refinement.Config.max_steps`), since the ops
//! path's host-routed per-expert MoE does a host readback per layer per
//! step. Use the default single-pass mode for routine correctness/speed
//! evidence and `--full-generate` only to confirm the `OpsTextRequest`
//! integration itself still produces a committed block.
//!
//! This is a controlled, in-process comparison (one loaded checkpoint, two
//! forwards) rather than two separate CLI invocations: it isolates exactly
//! the forward-computation difference between the hand-built and ops paths.
//! Vision/video conditioning is out of scope for this phase -- only the
//! plain-text request path is run here.
//!
//! `ANTFLY_DIFFUSIONGEMMA_OPS_TRACE=1` (optionally
//! `ANTFLY_DIFFUSIONGEMMA_OPS_TRACE_LAYER=<n>`) prints the ops path's
//! per-stage tensor statistics (sum/l2/first4) for every refinement pass.
//!
//! `--bisect-layers` isolates which single decoder layer first disagrees
//! between the two forwards: it feeds the *same* input into the hand-built
//! `Layer.forward` and the ops `layerForward` at every layer (always
//! carrying the hand-built output forward as the reference for the next
//! layer, so later layers' reports are not contaminated by earlier
//! ops-side drift) and prints each layer's output L2 difference.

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
        std.debug.print("usage: diffusiongemma-ops <model dir> <prompt> [--backend cuda] [--seed N] [--repeat N] [--full-generate] [--bisect-layers] [--max-tokens N]\n", .{});
        return error.InvalidArguments;
    }
    const dir = args[0];
    const prompt_text = args[1];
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
    const encoding = diffusion_media.PromptEncoding{ .limit = 8192, .add_bos = false, .bos = "" };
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

    const now = @import("antfly_platform").time.monotonicNs;
    const load_started = now();
    var weights = try model.TextModel.loadGguf(cb, allocator, store);
    defer weights.deinit(cb);
    const loaded = now();

    std.debug.print(
        "diffusiongemma-ops: backend={s} layers={d} vocab={d} top_k={d} canonical_bf16={} cuda_active={} prompt_tokens={d} load_s={d:.2}\n",
        .{ @tagName(backend), weights.layers.len, weights.cfg.vocab_size, weights.cfg.num_experts_per_tok, canonical_bf16, cuda_active, prompt_ids.len, @as(f64, @floatFromInt(loaded - load_started)) / 1e9 },
    );
    if (canonical_bf16 or cuda_active) {
        std.debug.print(
            "diffusiongemma-ops: WARNING this checkpoint has canonical_bf16={} cuda_active={}; the hand-built path may take CUDA BF16 fast-path kernels the ops path never uses, so bit-for-bit id equality is not expected to hold -- see the module doc comment in architectures/diffusion_gemma_ops.zig\n",
            .{ canonical_bf16, cuda_active },
        );
    }

    if (full_generate) {
        try runFullGenerate(allocator, cb, &weights, prompt_ids, seed, max_tokens, repeat, now);
        return;
    }
    if (bisect_layers) {
        try runLayerBisect(allocator, cb, &weights, prompt_ids, seed);
        return;
    }
    try runSinglePass(allocator, cb, &weights, prompt_ids, seed, repeat, now);
}

/// `--bisect-layers`: isolates which single decoder layer's forward first
/// disagrees between the hand-built path and the ops path, instead of
/// letting 30 layers of independent rounding accumulate (as `runSinglePass`
/// does). Builds the same shared prefill and seeded canvas, computes the
/// same starting hidden state via the ops path's own (already-compared,
/// bit-identical-by-inspection) `embed`/`selfConditioning`, then for every
/// layer feeds that *same* input into both `Layer.forward` (hand-built,
/// `.decoder` side -- read-only on its cache argument, so safe to call
/// per-layer outside the normal `refine` loop) and
/// `diffusion_gemma_ops.layerForward` (ops), and reports each layer's
/// output L2 difference. The reference hidden state carried into the next
/// layer is always the hand-built output, so a later layer's report is not
/// contaminated by an earlier layer's ops-side drift.
fn reportL2(allocator: std.mem.Allocator, cb: *const ops.ComputeBackend, stage: []const u8, idx: usize, hand: ops.CT, ops_tensor: ops.CT) !void {
    const hand_data = try cb.toFloat32(hand, allocator);
    defer allocator.free(hand_data);
    const ops_data = try cb.toFloat32(ops_tensor, allocator);
    defer allocator.free(ops_data);
    var sq_diff: f64 = 0;
    var hand_sq: f64 = 0;
    var ops_sq: f64 = 0;
    for (hand_data, ops_data) |h, o| {
        sq_diff += (@as(f64, h) - @as(f64, o)) * (@as(f64, h) - @as(f64, o));
        hand_sq += @as(f64, h) * @as(f64, h);
        ops_sq += @as(f64, o) * @as(f64, o);
    }
    std.debug.print(
        "diffusiongemma-ops: bisect layer={d} stage={s} l2_diff={e:.6} hand_l2={e:.6} ops_l2={e:.6} rel={e:.6}\n",
        .{ idx, stage, @sqrt(sq_diff), @sqrt(hand_sq), @sqrt(ops_sq), @sqrt(sq_diff) / @max(@sqrt(hand_sq), 1e-12) },
    );
}

/// Every stage below is fed the hand-built path's *own* output from the
/// previous stage on both sides, so each comparison isolates exactly one
/// function's (ops vs. hand) own arithmetic -- no stage's report is
/// contaminated by an earlier stage's disagreement. Mirrors the exact
/// sequence in `Layer.afterAttention`: attentionResidual -> routerLogits ->
/// selectRoutes -> RoutedExperts.forward -> sharedBranch -> finish ->
/// one more BF16 round.
fn runLayerBisect(allocator: std.mem.Allocator, cb: *const ops.ComputeBackend, weights: *model.TextModel, prompt_ids: []const i64, seed: u64) !void {
    const cache = try allocator.alloc(model.EncoderLayerCache, weights.layers.len);
    defer {
        for (cache) |*entry| entry.deinit(cb);
        allocator.free(cache);
    }
    @memset(cache, .{});
    try weights.encodePrompt(cb, prompt_ids, cache, null, null);

    var canvas: [block_diffusion.canvas_length]i64 = undefined;
    var rng = std.Random.DefaultPrng.init(seed);
    for (&canvas) |*id| id.* = rng.random().uintLessThan(u32, weights.cfg.vocab_size);

    const embeddings = try diffusion_ops.embed(cb, weights, &canvas);
    defer cb.free(embeddings);
    const conditioned = try diffusion_ops.selfConditioning(cb, weights, embeddings, null, canvas.len);
    var hidden = (try cb.tryRoundBf16F32(conditioned)) orelse return error.UnsupportedBackendOp;

    for (weights.layers, cache, 0..) |layer, entry, idx| {
        const normed_raw = try cb.rmsNorm(hidden, layer.input_norm, layer.ffn.width, layer.ffn.epsilon);
        const normed = (try cb.tryRoundBf16F32(normed_raw)) orelse return error.UnsupportedBackendOp;
        cb.free(normed_raw);
        defer cb.free(normed);

        const hand_attn = try layer.attention.forward(cb, normed, entry.prefix, entry.positions);
        defer cb.free(hand_attn);
        const ops_attn = try diffusion_ops.attentionForward(allocator, cb, layer.attention, normed, entry.prefix, canvas.len, entry.positions);
        defer cb.free(ops_attn);
        try reportL2(allocator, cb, "attention", idx, hand_attn, ops_attn);

        const hand_res = try layer.ffn.attentionResidual(cb, hidden, hand_attn);
        defer cb.free(hand_res);
        const ops_res = try diffusion_ops.attentionResidual(cb, layer.ffn, hidden, hand_attn);
        defer cb.free(ops_res);
        try reportL2(allocator, cb, "residual", idx, hand_res, ops_res);

        const hand_logits = try layer.ffn.routerLogits(cb, hand_res);
        defer cb.free(hand_logits);
        const ops_logits = try diffusion_ops.routerLogits(cb, layer.ffn, hand_res, canvas.len);
        defer cb.free(ops_logits);
        try reportL2(allocator, cb, "router_logits", idx, hand_logits, ops_logits);

        const hand_routes = try layer.ffn.selectRoutes(cb, hand_logits);
        defer allocator.free(hand_routes.expert_ids);
        defer allocator.free(hand_routes.route_weights);
        const ops_routes = try diffusion_ops.selectRoutes(cb, allocator, layer.ffn, hand_logits, canvas.len);
        defer allocator.free(ops_routes.expert_ids);
        defer allocator.free(ops_routes.route_weights);
        var expert_mismatches: usize = 0;
        for (hand_routes.expert_ids, ops_routes.expert_ids) |h, o| {
            if (h != o) expert_mismatches += 1;
        }
        var weight_sq_diff: f64 = 0;
        for (hand_routes.route_weights, ops_routes.route_weights) |h, o| weight_sq_diff += (@as(f64, h) - @as(f64, o)) * (@as(f64, h) - @as(f64, o));
        std.debug.print(
            "diffusiongemma-ops: bisect layer={d} stage=select_routes expert_id_mismatches={d}/{d} weight_l2_diff={e:.6}\n",
            .{ idx, expert_mismatches, hand_routes.expert_ids.len, @sqrt(weight_sq_diff) },
        );

        const hand_routed = try layer.moe.forward(cb, layer.ffn.allocator, hand_res, hand_routes, null);
        defer cb.free(hand_routed);
        const ops_routed = try diffusion_ops.routedExpertsForward(cb, allocator, layer.moe, hand_res, hand_routes);
        defer cb.free(ops_routed);
        try reportL2(allocator, cb, "routed_experts", idx, hand_routed, ops_routed);

        const hand_shared = try layer.ffn.sharedBranch(cb, hand_res);
        defer cb.free(hand_shared);
        const ops_shared = try diffusion_ops.sharedBranch(cb, layer.ffn, hand_res, canvas.len);
        defer cb.free(ops_shared);
        try reportL2(allocator, cb, "shared_branch", idx, hand_shared, ops_shared);

        const hand_finish_raw = try layer.ffn.finish(cb, hand_res, hand_shared, hand_routed, .decoder);
        const hand_final = (try cb.tryRoundBf16F32(hand_finish_raw)) orelse return error.UnsupportedBackendOp;
        cb.free(hand_finish_raw);
        const ops_finish_raw = try diffusion_ops.finishLayer(cb, layer.ffn, hand_res, hand_shared, hand_routed);
        const ops_final = (try cb.tryRoundBf16F32(ops_finish_raw)) orelse return error.UnsupportedBackendOp;
        cb.free(ops_finish_raw);
        try reportL2(allocator, cb, "layer_out", idx, hand_final, ops_final);
        cb.free(ops_final);

        cb.free(hidden);
        hidden = hand_final; // carry the hand-built trajectory forward as ground truth
    }
    cb.free(hidden);
}

/// Default mode: one causal prefill (shared, read-only, built once) and one
/// decoder refinement pass over a seeded canvas, run through both forwards.
/// Fast enough to repeat for a speed comparison without the production
/// sampler/block loop's up-to-48-step-per-block cost.
fn runSinglePass(allocator: std.mem.Allocator, cb: *const ops.ComputeBackend, weights: *model.TextModel, prompt_ids: []const i64, seed: u64, repeat: usize, now: *const fn () u64) !void {
    const cache = try allocator.alloc(model.EncoderLayerCache, weights.layers.len);
    defer {
        for (cache) |*entry| entry.deinit(cb);
        allocator.free(cache);
    }
    @memset(cache, .{});
    const prefill_started = now();
    try weights.encodePrompt(cb, prompt_ids, cache, null, null);
    const prefill_ns = now() - prefill_started;
    std.debug.print("diffusiongemma-ops: prefill_s={d:.3} (shared by both paths)\n", .{@as(f64, @floatFromInt(prefill_ns)) / 1e9});

    var canvas: [block_diffusion.canvas_length]i64 = undefined;
    var rng = std.Random.DefaultPrng.init(seed);
    for (&canvas) |*id| id.* = rng.random().uintLessThan(u32, weights.cfg.vocab_size);

    var round: usize = 0;
    while (round <= repeat) : (round += 1) {
        const hand_started = now();
        const hand_logits = try weights.refine(cb, &canvas, cache, null, null);
        defer cb.free(hand_logits);
        const hand_ns = now() - hand_started;

        const ops_started = now();
        const ops_logits = try diffusion_ops.refine(cb, allocator, weights, &canvas, cache, null);
        defer cb.free(ops_logits);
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
fn runFullGenerate(allocator: std.mem.Allocator, cb: *const ops.ComputeBackend, weights: *model.TextModel, prompt_ids: []const i64, seed: u64, max_tokens: usize, repeat: usize, now: *const fn () u64) !void {
    var hand_collector = Collector{ .allocator = allocator };
    defer hand_collector.deinit();
    var ops_collector = Collector{ .allocator = allocator };
    defer ops_collector.deinit();

    {
        var hand_request = try block_diffusion.TextRequest.init(allocator, cb, weights, prompt_ids, seed, .{ .context = &hand_collector, .publish = Collector.publish });
        defer hand_request.deinit();
        var ops_request = try diffusion_ops.OpsTextRequest.init(allocator, cb, weights, prompt_ids, seed, .{ .context = &ops_collector, .publish = Collector.publish });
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

        var ops_request = try diffusion_ops.OpsTextRequest.init(allocator, cb, weights, prompt_ids, seed, .{ .context = &ops_collector, .publish = Collector.publish });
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
