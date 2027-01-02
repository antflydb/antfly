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

//! `antfly-inference-dev inkling2 generate --model <dir> <prompt> [--backend metal|cuda] [--max-tokens N]
//! [--plan]`: greedy Inkling 2 decode through `architectures/inkling2_ops.zig`,
//! one token per step (the prompt too). `--plan` runs each step through a
//! recorded `PlanCompute` forward instead of dispatching every call directly,
//! so a backend with command frames (Metal) or stream capture (CUDA) replays
//! the step. It prints the generated ids and text, so a run can be checked
//! token for token against the resident session's `chat` with thinking off,
//! and against the same model's eager (non-`--plan`) run.

const std = @import("std");
const build_options = @import("build_options");
const ops = @import("ops/ops.zig");
const compute_factory = @import("backends/compute_factory.zig");
const native = @import("ops/native_compute.zig");
const checkpoint = @import("architectures/inkling2_checkpoint.zig");
const inkling2 = @import("architectures/inkling2_ops.zig");
const vision_ops = @import("architectures/inkling2_vision.zig");
const prompt_ops = @import("architectures/inkling2_ops_prompt.zig");
const dspark = @import("architectures/inkling2_dspark_ops.zig");
const chat = @import("architectures/inkling2_chat.zig");
const generation = @import("pipelines/generation.zig");
const plan_mod = @import("plan/root.zig");
const CudaCompute = if (build_options.enable_cuda) @import("ops/cuda/cuda_compute.zig").CudaCompute else void;
const MetalWeights = if (build_options.enable_metal) @import("ops/gpu_hosted_store.zig").WeightStore else void;

pub const Backend = enum { metal, cuda };

pub const Opened = struct {
    cb: ops.ComputeBackend,
    native_store: ?*native.WeightStore = null,
    cuda_compute: if (build_options.enable_cuda) ?*CudaCompute else void = if (build_options.enable_cuda) null else {},
    metal_store: if (build_options.enable_metal) ?*MetalWeights else void = if (build_options.enable_metal) null else {},

    pub fn close(self: *Opened, allocator: std.mem.Allocator) void {
        if (comptime build_options.enable_cuda) {
            if (self.cuda_compute) |compute| compute_factory.closeCuda(allocator, compute) else self.cb.deinit();
        } else self.cb.deinit();
        if (self.native_store) |store| {
            store.deinitOwned();
            allocator.destroy(store);
        }
        if (comptime build_options.enable_metal) {
            if (self.metal_store) |store| {
                compute_factory.closeMetalWeights(allocator, store);
                allocator.destroy(store);
            }
        }
    }
};

/// A backend with no named weights: the forward uploads what it reads from
/// the mapped checkpoint itself.
pub fn open(allocator: std.mem.Allocator, io: std.Io, backend: Backend) !Opened {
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
            return .{ .cb = try compute_factory.acquireCuda(compute, null), .native_store = store, .cuda_compute = compute };
        },
        .metal => {
            if (comptime !build_options.enable_metal) return error.MetalNotEnabled;
            const store = try allocator.create(MetalWeights);
            errdefer allocator.destroy(store);
            store.* = .{ .allocator = allocator, .prefix = "", .lazy_weights = .empty, .tensor_store = null };
            errdefer compute_factory.closeMetalWeights(allocator, store);
            const cb = try compute_factory.createMetal(allocator, store, null, io, .{}, .{});
            return .{ .cb = cb, .metal_store = store };
        },
    }
}

pub fn main(allocator: std.mem.Allocator, io: std.Io, args: []const []const u8) !void {
    if (args.len < 2) {
        std.debug.print("usage: antfly-inference-dev inkling2 generate --model <dir> <prompt> [--backend metal|cuda] [--max-tokens N] [--plan] [--image PATH]... [--append-rows N] [--repeat N]\n", .{});
        return error.InvalidArguments;
    }
    const dir = args[0];
    const prompt_text = args[1];
    var backend: Backend = if (build_options.enable_cuda) .cuda else .metal;
    var max_tokens: usize = 32;
    var use_plan = false;
    var check_rows: u32 = 0;
    var check_ops: u32 = 0;
    var use_dspark = false;
    var baseline = true;
    var speculative_k: u32 = dspark.proposal_rows;
    var prefill_rows: u32 = 1;
    var prompt_file: ?[]const u8 = null;
    var rounds: usize = 1;
    var rowwise = false;
    var append_rows: u32 = 1;
    var repeat: usize = 1;
    var batch: u32 = 0;
    var image_paths: std.ArrayList([]const u8) = .empty;
    defer image_paths.deinit(allocator);
    var adaptive = false;
    var allow_mismatch = false;
    var i: usize = 2;
    while (i < args.len) {
        if (std.mem.eql(u8, args[i], "--plan")) {
            use_plan = true;
            i += 1;
            continue;
        }
        if (std.mem.eql(u8, args[i], "--dspark")) {
            use_dspark = true;
            i += 1;
            continue;
        }
        if (std.mem.eql(u8, args[i], "--no-baseline")) {
            baseline = false;
            i += 1;
            continue;
        }
        if (std.mem.eql(u8, args[i], "--allow-mismatch")) {
            allow_mismatch = true;
            i += 1;
            continue;
        }
        if (std.mem.eql(u8, args[i], "--logits-head")) {
            logits_head = true;
            i += 1;
            continue;
        }
        if (std.mem.eql(u8, args[i], "--gguf")) {
            if (i + 1 >= args.len) return error.InvalidArguments;
            gguf_dir = args[i + 1];
            i += 2;
            continue;
        }
        if (std.mem.eql(u8, args[i], "--attention-format") or std.mem.eql(u8, args[i], "--head-format")) {
            if (i + 1 >= args.len) return error.InvalidArguments;
            const format = std.meta.stringToEnum(ops.DenseWeightFormat, args[i + 1]) orelse return error.InvalidArguments;
            if (std.mem.eql(u8, args[i], "--head-format")) head_format = format else attention_format = format;
            i += 2;
            continue;
        }
        if (std.mem.eql(u8, args[i], "--kv-format")) {
            if (i + 1 >= args.len) return error.InvalidArguments;
            kv_format = std.meta.stringToEnum(@import("runtime/kv/hybrid_paged.zig").PlaneFormat, args[i + 1]) orelse return error.InvalidArguments;
            i += 2;
            continue;
        }
        if (std.mem.eql(u8, args[i], "--adaptive")) {
            adaptive = true;
            i += 1;
            continue;
        }
        if (std.mem.eql(u8, args[i], "--verify-rowwise")) {
            rowwise = true;
            i += 1;
            continue;
        }
        if (std.mem.eql(u8, args[i], "--rounds")) {
            if (i + 1 >= args.len) return error.InvalidArguments;
            rounds = try std.fmt.parseInt(usize, args[i + 1], 10);
            i += 2;
            continue;
        }
        if (std.mem.eql(u8, args[i], "--speculative-k") or std.mem.eql(u8, args[i], "--prefill-rows") or std.mem.eql(u8, args[i], "--prompt-file")) {
            if (i + 1 >= args.len) return error.InvalidArguments;
            if (std.mem.eql(u8, args[i], "--prompt-file")) {
                prompt_file = args[i + 1];
            } else {
                const value = try std.fmt.parseInt(u32, args[i + 1], 10);
                if (std.mem.eql(u8, args[i], "--speculative-k")) speculative_k = value else prefill_rows = value;
            }
            i += 2;
            continue;
        }
        if (std.mem.eql(u8, args[i], "--batch")) {
            if (i + 1 >= args.len) return error.InvalidArguments;
            batch = try std.fmt.parseInt(u32, args[i + 1], 10);
            if (batch == 0 or batch > inkling2.max_batch_lanes) return error.InvalidArguments;
            i += 2;
            continue;
        }
        if (std.mem.eql(u8, args[i], "--check-ops")) {
            if (i + 1 >= args.len) return error.InvalidArguments;
            check_ops = try std.fmt.parseInt(u32, args[i + 1], 10);
            i += 2;
            continue;
        }
        if (std.mem.eql(u8, args[i], "--image") or std.mem.eql(u8, args[i], "--append-rows") or std.mem.eql(u8, args[i], "--repeat")) {
            if (i + 1 >= args.len) return error.InvalidArguments;
            if (std.mem.eql(u8, args[i], "--image")) {
                try image_paths.append(allocator, args[i + 1]);
            } else if (std.mem.eql(u8, args[i], "--repeat")) {
                repeat = @max(1, try std.fmt.parseInt(usize, args[i + 1], 10));
            } else append_rows = @max(1, try std.fmt.parseInt(u32, args[i + 1], 10));
            i += 2;
            continue;
        }
        if (std.mem.eql(u8, args[i], "--check-rows")) {
            if (i + 1 >= args.len) return error.InvalidArguments;
            check_rows = try std.fmt.parseInt(u32, args[i + 1], 10);
            i += 2;
            continue;
        }
        if (i + 1 >= args.len) return error.InvalidArguments;
        if (std.mem.eql(u8, args[i], "--backend")) {
            backend = std.meta.stringToEnum(Backend, args[i + 1]) orelse return error.InvalidArguments;
        } else if (std.mem.eql(u8, args[i], "--max-tokens")) {
            max_tokens = try std.fmt.parseInt(usize, args[i + 1], 10);
        } else return error.InvalidArguments;
        i += 2;
    }
    const tokenizer_path = try std.fs.path.join(allocator, &.{ dir, "tokenizer.json" });
    defer allocator.free(tokenizer_path);
    const tokenizer_bytes = try std.Io.Dir.cwd().readFileAlloc(io, tokenizer_path, allocator, .unlimited);
    defer allocator.free(tokenizer_bytes);
    const hf = try @import("inference_hf_tokenizer").HfTokenizer.loadFromBytes(allocator, tokenizer_bytes);
    defer hf.deinitSelf();
    const tokenizer = hf.tokenizer();
    const file_text: ?[]u8 = if (prompt_file) |path| try std.Io.Dir.cwd().readFileAlloc(io, path, allocator, .unlimited) else null;
    defer if (file_text) |t| allocator.free(t);
    var image_data: std.ArrayList([]const u8) = .empty;
    defer {
        for (image_data.items) |bytes| allocator.free(bytes);
        image_data.deinit(allocator);
    }
    for (image_paths.items) |path| {
        try image_data.ensureUnusedCapacity(allocator, 1);
        image_data.appendAssumeCapacity(try std.Io.Dir.cwd().readFileAlloc(io, path, allocator, .unlimited));
    }
    const messages = [_]generation.Message{.{ .role = "user", .content = file_text orelse prompt_text, .image_bytes = if (image_data.items.len == 0) null else image_data.items }};
    const prompt = try chat.Prompt.init(allocator, tokenizer, &messages, .{}, false);
    if (prompt.media.len == 0) {
        // The text prompt's token ids, for feeding a reference runtime the
        // same prompt.
        std.debug.print("prompt-ids:", .{});
        for (prompt.suffix) |id| std.debug.print(" {d}", .{id});
        std.debug.print("\n", .{});
    }
    defer prompt.deinit(allocator);
    if (prompt.media.len != 0 and (check_rows != 0 or use_dspark)) return error.InvalidArguments;
    if (gguf_dir != null and (prompt.media.len != 0 or use_dspark)) return error.InvalidArguments;
    const turn_end = try chat.turnEndToken(allocator, tokenizer);

    const load_clock = @import("antfly_platform").time.monotonicNs;
    const load_started = load_clock();
    var source = try checkpoint.Checkpoint.open(allocator, dir);
    defer source.deinit();
    const checkpoint_opened = load_clock();
    var opened = try open(allocator, io, backend);
    defer opened.close(allocator);
    const backend_opened = load_clock();
    const cb = &opened.cb;
    var model = loadModel(cb, allocator, &source) catch |err| {
        std.log.err("inkling2 ops: loading weights failed: {s}", .{@errorName(err)});
        return err;
    };
    const weights_loaded = load_clock();
    std.log.info("inkling2 ops: load checkpoint_open={d:.2}s backend_open={d:.2}s weights_load={d:.2}s", .{
        @as(f64, @floatFromInt(checkpoint_opened - load_started)) / 1e9,
        @as(f64, @floatFromInt(backend_opened - checkpoint_opened)) / 1e9,
        @as(f64, @floatFromInt(weights_loaded - backend_opened)) / 1e9,
    });
    if (comptime build_options.enable_cuda) {
        if (opened.cuda_compute) |compute| {
            const stats = compute.stats;
            std.log.info(
                "inkling2 ops: load upload breakdown alloc={d:.2}s hostcopy={d:.2}s sync={d:.2}s f32_host_convert={d:.2}s upload_syncs={d} from_float32_calls={d} from_float32_mb={d:.1}",
                .{
                    @as(f64, @floatFromInt(stats.upload_alloc_ns)) / 1e9,
                    @as(f64, @floatFromInt(stats.upload_hostcopy_ns)) / 1e9,
                    @as(f64, @floatFromInt(stats.upload_sync_ns)) / 1e9,
                    @as(f64, @floatFromInt(inkling2.upload_f32_host_copy_ns)) / 1e9,
                    stats.upload_syncs,
                    stats.from_float32_calls,
                    @as(f64, @floatFromInt(stats.from_float32_bytes)) / (1024.0 * 1024.0),
                },
            );
        }
    }
    defer model.deinit(cb);
    var plan_options = plan_mod.optionsFor(cb);
    plan_options.adopt_foreign = true;
    const plan: ?*plan_mod.PlanCompute = if (use_plan) try plan_mod.PlanCompute.create(allocator, cb.*, plan_options) else null;
    defer if (plan) |p| p.destroy();

    if (check_ops != 0) return inkling2.checkRowOps(cb, allocator, &model, check_ops);
    if (batch != 0) {
        if (prompt.media.len != 0) return error.InvalidArguments;
        return batchedDecode(cb, allocator, &model, prompt.suffix, max_tokens, batch, @max(append_rows, 1), repeat);
    }
    if (check_rows != 0) return checkRows(cb, allocator, &model, prompt.suffix, max_tokens, check_rows);
    if (use_dspark) {
        if (speculative_k == 0 or speculative_k > dspark.proposal_rows or prefill_rows == 0 or prefill_rows > inkling2.max_step_rows) return error.InvalidArguments;
        const draft_config = source.config.value.mtp_config orelse return error.MissingInkling2DraftConfig;
        const draft_started = load_clock();
        var draft = try dspark.Draft.load(cb, allocator, dir, draft_config, &model);
        defer draft.deinit(cb);
        std.log.info("inkling2 ops: dspark load={d:.2}s", .{@as(f64, @floatFromInt(load_clock() - draft_started)) / 1e9});
        // Rounds alternate the arms (greedy, dspark, greedy, ...) so a
        // shared device's load changes reach both.
        var reference: ?Generated = null;
        defer if (reference) |*r| r.deinit(allocator);
        var speculative: Generated = .{};
        defer speculative.deinit(allocator);
        for (0..rounds) |round| {
            for ([_]bool{ false, true }) |drafting| {
                if (!drafting and !baseline) continue;
                var g = try generate(cb, plan, allocator, &model, if (drafting) &draft else null, prompt.suffix, max_tokens, turn_end, prefill_rows, speculative_k, rowwise, adaptive);
                std.debug.print("inkling2-ops: backend={s} plan={} round={d} arm={s} prompt_tokens={d} prefill_s={d:.2} generated={d} decode_s={d:.3} decode_tok_per_s={d:.3} passes={d} proposed={d} accepted={d} acceptance={d:.3} tokens_per_pass={d:.3} draft_s={d:.3} target_s={d:.3}\n", .{
                    @tagName(backend), use_plan,   round,      if (drafting) "dspark" else "greedy",                                                                  prompt.suffix.len,                                                                                      g.prefill_s, g.ids.items.len, g.decode_s, @as(f64, @floatFromInt(g.ids.items.len)) / @max(g.decode_s, 1e-9),
                    g.passes,          g.proposed, g.accepted, if (g.proposed == 0) 0 else @as(f64, @floatFromInt(g.accepted)) / @as(f64, @floatFromInt(g.proposed)), if (g.passes == 0) 0 else @as(f64, @floatFromInt(g.ids.items.len)) / @as(f64, @floatFromInt(g.passes)), g.draft_s,   g.target_s,
                });
                if (drafting) {
                    speculative.deinit(allocator);
                    speculative = g;
                } else {
                    if (reference) |*r| r.deinit(allocator);
                    reference = g;
                }
                g = .{};
            }
            if (reference) |r| {
                const same = std.mem.eql(u32, r.ids.items, speculative.ids.items);
                std.debug.print("inkling2-ops: round={d} dspark_matches_greedy={}\n", .{ round, same });
                if (!same) {
                    const shorter = @min(r.ids.items.len, speculative.ids.items.len);
                    const first = for (0..shorter) |at| {
                        if (r.ids.items[at] != speculative.ids.items[at]) break at;
                    } else shorter;
                    std.debug.print("inkling2-ops: first difference at token {d}: greedy={d} dspark={d} (lengths {d} and {d})\n", .{
                        first,
                        if (first < r.ids.items.len) r.ids.items[first] else 0,
                        if (first < speculative.ids.items.len) speculative.ids.items[first] else 0,
                        r.ids.items.len,
                        speculative.ids.items.len,
                    });
                }
                if (!same and !allow_mismatch) return error.Inkling2SpeculativeMismatch;
            }
        }
        std.debug.print("ids:", .{});
        for (speculative.ids.items) |id| std.debug.print(" {d}", .{id});
        std.debug.print("\n", .{});
        std.debug.print("text: ", .{});
        for (speculative.ids.items, 0..) |id, index| {
            const piece = try tokenizer.decodeToken(allocator, @intCast(id), index == 0);
            defer allocator.free(piece);
            std.debug.print("{s}", .{piece});
        }
        std.debug.print("\n", .{});
        return;
    }
    var tower: ?vision_ops.Vision = if (prompt.media.len != 0) try vision_ops.Vision.load(cb, &source) else null;
    // Repeats of one image replay its tower plan, as a served session does.
    var tower_plans: vision_ops.TowerPlans = .{};
    defer if (tower) |*t| t.deinit(cb);
    const S = struct {
        /// Time spent choosing the token after its step, which is a second
        /// device submission where the backend frames a step.
        var sample_ns: u64 = 0;
        fn stepOne(backend_cb: *const ops.ComputeBackend, maybe_plan: ?*plan_mod.PlanCompute, a: std.mem.Allocator, m: *const inkling2.Model, s: *inkling2.Sequence, token: u32) !u32 {
            const logits = if (maybe_plan) |p| try inkling2.stepPlanned(backend_cb, p, a, m, s, token) else try inkling2.step(backend_cb, a, m, s, token);
            return choose(backend_cb, a, m, logits);
        }
        fn choose(backend_cb: *const ops.ComputeBackend, a: std.mem.Allocator, m: *const inkling2.Model, logits: ops.CT) !u32 {
            defer backend_cb.free(logits);
            const sample_started = @import("antfly_platform").time.monotonicNs();
            defer sample_ns += @import("antfly_platform").time.monotonicNs() -| sample_started;
            return inkling2.greedy(backend_cb, a, m, logits);
        }
    };

    const now = @import("antfly_platform").time.monotonicNs;
    const capacity: u32 = @intCast(prompt.count() + max_tokens + 1);
    const rows_cap = @max(1, @min(append_rows, capacity));
    var out: std.ArrayList(u32) = .empty;
    defer out.deinit(allocator);
    // The first pass warms kernels and records plans; later passes are the
    // measured ones (`--repeat`).
    for (0..repeat + @intFromBool(repeat > 1)) |pass| {
        var seq = try inkling2.Sequence.initAppendFormat(cb, allocator, &model, capacity, 1, rows_cap, kv_format);
        defer seq.deinit(cb);
        var timing: prompt_ops.Timing = .{};
        const started = now();
        const logits = try prompt_ops.prefill(cb, plan, allocator, &model, if (tower) |*t| t else null, &tower_plans, &seq, prompt, rows_cap, &timing, null);
        var next = try S.choose(cb, allocator, &model, logits);
        const first_token = now();
        // The stage profile covers the prompt only.
        inkling2.Profile.print();
        inkling2.Profile.reset();
        const profiling = inkling2.Profile.enabled;
        inkling2.Profile.enabled = false;
        defer inkling2.Profile.enabled = profiling;
        S.sample_ns = 0;
        out.clearRetainingCapacity();
        while (out.items.len < max_tokens) {
            try out.append(allocator, next);
            if (next == turn_end) break;
            if (out.items.len == max_tokens) break;
            next = try S.stepOne(cb, plan, allocator, &model, &seq, next);
        }
        const decode_ns = now() - first_token;
        std.debug.print("inkling2-ops: pass={d}{s} backend={s} plan={} prompt_tokens={d} image_rows={d} append_rows={d} ttft_ms={d:.1} encode_ms={d:.1} append_ms={d:.1} appends={d} decode_tok_per_s={d:.3} tokens={d}\n", .{
            pass,
            if (repeat > 1 and pass == 0) " (warm-up)" else "",
            @tagName(backend),
            use_plan,
            prompt.count(),
            timing.image_rows,
            rows_cap,
            @as(f64, @floatFromInt(first_token - started)) / 1e6,
            @as(f64, @floatFromInt(timing.encode_ns)) / 1e6,
            @as(f64, @floatFromInt(timing.append_ns)) / 1e6,
            timing.appends,
            @as(f64, @floatFromInt(out.items.len -| 1)) / (@as(f64, @floatFromInt(@max(decode_ns, 1))) / 1e9),
            out.items.len,
        });
    }
    std.debug.print("ids:", .{});
    for (out.items) |id| std.debug.print(" {d}", .{id});
    std.debug.print("\ntext: ", .{});
    for (out.items, 0..) |id, index| {
        const piece = try tokenizer.decodeToken(allocator, @intCast(id), index == 0);
        defer allocator.free(piece);
        std.debug.print("{s}", .{piece});
    }
    std.debug.print("\n", .{});
    if (plan) |p| {
        std.debug.print("plan: forwards={d} guided={d} frames={d} declined_frames={d}\n", .{ p.stats.forwards, p.stats.guided_forwards, p.stats.frames, p.stats.declined_frames });
        if (plan_mod.stats_requested()) plan_mod.logStats(p);
    }
}

fn hostLogits(cb: *const ops.ComputeBackend, allocator: std.mem.Allocator, logits: ops.CT) ![]f32 {
    return cb.toFloat32(logits, allocator);
}

/// `--check-rows N`: decode greedily one row a step on one sequence, then
/// feed the same tokens to a second sequence in steps of up to N rows that
/// commit varying prefixes, with other tokens in the rows past each prefix,
/// and compare every kept row's logits with the one-row step's bit for bit.
/// Prints the first mismatches and a summary.
fn checkRows(cb: *const ops.ComputeBackend, allocator: std.mem.Allocator, model: *const inkling2.Model, prompt: []const i32, max_tokens: usize, rows: u32) !void {
    const vocab: usize = model.text.unpadded_vocab_size;
    const total = prompt.len + max_tokens;
    var single = try inkling2.Sequence.init(cb, allocator, model, @intCast(total + 1));
    defer single.deinit(cb);
    var multi = try inkling2.Sequence.initRows(cb, allocator, model, @intCast(total + rows + 1), rows);
    defer multi.deinit(cb);
    // Reference: one row a step over the prompt and the greedy continuation.
    var tokens: std.ArrayList(u32) = .empty;
    defer tokens.deinit(allocator);
    var reference: std.ArrayList([]f32) = .empty;
    defer {
        for (reference.items) |values| allocator.free(values);
        reference.deinit(allocator);
    }
    for (prompt) |id| try tokens.append(allocator, @intCast(id));
    var position: usize = 0;
    while (position < tokens.items.len) : (position += 1) {
        const logits = try inkling2.step(cb, allocator, model, &single, tokens.items[position]);
        defer cb.free(logits);
        const values = try hostLogits(cb, allocator, logits);
        try reference.append(allocator, values);
        std.debug.print("check-rows: reference position {d}\n", .{position});
        if (position + 1 == tokens.items.len and tokens.items.len < total) {
            var best: usize = 0;
            for (values[0..vocab], 0..) |v, index| if (v > values[best]) {
                best = index;
            };
            try tokens.append(allocator, @intCast(best));
        }
    }
    // Several rows a step, committing a varying prefix: 1, rows, rows - 1, ...
    var mismatched_rows: usize = 0;
    var compared_rows: usize = 0;
    var argmax_mismatches: usize = 0;
    var max_diff: f32 = 0;
    var pattern: usize = 0;
    position = 0;
    while (position < tokens.items.len) {
        const take: u32 = @intCast(@min(rows, tokens.items.len - position));
        const keep_options = [_]u32{ 1, rows, rows -| 1, rows / 2, 2 };
        const keep: u32 = @max(1, @min(take, keep_options[pattern % keep_options.len]));
        pattern += 1;
        // Rows past the kept prefix carry other tokens, as a rejected
        // speculative block does: what they leave behind must not reach the
        // kept rows or later steps.
        var fed: [inkling2.max_step_rows]u32 = undefined;
        for (fed[0..take], tokens.items[position..][0..take], 0..) |*t, id, r| t.* = if (r < keep) id else (id + 1 + @as(u32, @intCast(r))) % @as(u32, @intCast(vocab));
        var pending = try inkling2.stepRows(cb, allocator, model, &multi, fed[0..take], null);
        defer pending.deinit();
        const values = try hostLogits(cb, allocator, pending.logits.?);
        defer allocator.free(values);
        for (0..keep) |r| {
            const expected = reference.items[position + r];
            const got = values[r * vocab ..][0..vocab];
            compared_rows += 1;
            var row_diff: f32 = 0;
            var best_a: usize = 0;
            var best_b: usize = 0;
            for (expected[0..vocab], got, 0..) |a, b, index| {
                row_diff = @max(row_diff, @abs(a - b));
                if (a > expected[best_a]) best_a = index;
                if (b > got[best_b]) best_b = index;
            }
            if (row_diff != 0) {
                if (mismatched_rows < 8) std.debug.print("check-rows: position {d} (row {d} of {d}) max |diff| {e} argmax {d} vs {d}\n", .{ position + r, r, take, row_diff, best_a, best_b });
                mismatched_rows += 1;
            }
            if (best_a != best_b) argmax_mismatches += 1;
            max_diff = @max(max_diff, row_diff);
        }
        try pending.commit(keep);
        position += keep;
    }
    std.debug.print("check-rows: rows={d} compared={d} mismatched_rows={d} argmax_mismatches={d} max_abs_diff={e}\n", .{ rows, compared_rows, mismatched_rows, argmax_mismatches, max_diff });
}

const Generated = struct {
    ids: std.ArrayList(u32) = .empty,
    prefill_s: f64 = 0,
    decode_s: f64 = 0,
    passes: usize = 0,
    proposed: usize = 0,
    accepted: usize = 0,
    /// Decode time in the drafter (proposals and context) and in target
    /// steps.
    draft_s: f64 = 0,
    target_s: f64 = 0,

    fn deinit(self: *Generated, allocator: std.mem.Allocator) void {
        self.ids.deinit(allocator);
    }
};

/// Each row's greedy token, chosen on the device where the backend can
/// (one id a row read back instead of the rows' logits).
/// `--logits-head`: greedy decode steps write the vocabulary's logits and
/// choose from them even where the backend has a greedy head (the off arm).
var logits_head = false;

/// `--attention-format <bf16_packed|bf16|q8_0>` and `--head-format
/// <bf16|q8_0>`: how the attention projections and the vocabulary head are
/// stored (`inkling2.Model.LoadOptions`); unset, the serving session's
/// choice for the backend (`inkling2.Model.servingOptions`).
var attention_format: ?ops.DenseWeightFormat = null;
var head_format: ?ops.DenseWeightFormat = null;

/// `--kv-format <bf16|q4_head128>`: how the full-attention KV planes are
/// stored (`inkling2.Sequence.initAppendFormat`; the serving session's
/// `cache_dtype: "int4"` is `q4_head128`, Metal only).
var kv_format: @import("runtime/kv/hybrid_paged.zig").PlaneFormat = .bf16;

/// `--gguf <dir>`: the decoder's weights come from the GGUF in `<dir>`
/// (`inkling2.Model.loadGguf`); `--model` still supplies the tokenizer and
/// chat template. Text prompts without DSpark only.
var gguf_dir: ?[]const u8 = null;

fn loadModel(cb: *const ops.ComputeBackend, allocator: std.mem.Allocator, source: *const checkpoint.Checkpoint) !inkling2.Model {
    const dir = gguf_dir orelse {
        var options = inkling2.Model.servingOptions(cb);
        if (attention_format) |format| options.attention_format = format;
        if (head_format) |format| options.head_format = format;
        return inkling2.Model.loadWith(cb, allocator, source, options);
    };
    var manifest = try @import("models/manifest.zig").loadListingFromDir(allocator, dir);
    defer manifest.deinit();
    var gguf = try @import("architectures/inkling2_gguf.zig").Model.open(allocator, manifest.gguf_path orelse return error.NoModelFileFound);
    defer gguf.deinit();
    return inkling2.Model.loadGguf(cb, allocator, &gguf);
}

/// The greedy tokens of a decode step's rows, from its hidden rows on the
/// backend's greedy head or from its logits.
fn bestStepRows(cb: *const ops.ComputeBackend, allocator: std.mem.Allocator, model: *const inkling2.Model, step: *const inkling2.Rows) ![inkling2.max_step_rows]u32 {
    var best: [inkling2.max_step_rows]u32 = undefined;
    const ids = try inkling2.greedyRows(cb, allocator, model, step);
    defer allocator.free(ids);
    @memcpy(best[0..ids.len], ids);
    return best;
}

fn decodeHead(model: *const inkling2.Model) inkling2.Head {
    return if (logits_head) .logits else inkling2.greedyHeadKind(model);
}

fn bestRows(cb: *const ops.ComputeBackend, allocator: std.mem.Allocator, logits: ops.CT, rows: u32, vocab: usize) ![inkling2.max_step_rows]u32 {
    var best: [inkling2.max_step_rows]u32 = undefined;
    if (try cb.argmaxRows(logits, 0, rows, vocab, allocator)) |ids| {
        defer allocator.free(ids);
        @memcpy(best[0..rows], ids[0..rows]);
        return best;
    }
    const values = try cb.toFloat32(logits, allocator);
    defer allocator.free(values);
    for (best[0..rows], 0..) |*id, r| id.* = greedyRow(values, r, vocab);
    return best;
}

fn greedyRow(values: []const f32, row: usize, vocab: usize) u32 {
    const logits = values[row * vocab ..][0..vocab];
    var best: usize = 0;
    for (logits, 0..) |v, index| if (v > logits[best]) {
        best = index;
    };
    return @intCast(best);
}

/// Greedy generation on the ops forward, with the DSpark drafter when
/// `draft` is set: each pass drafts up to `k` tokens after the pending
/// token, verifies them in one step of the target (`stepRows`), keeps the
/// confirmed prefix and the target's own next token. Without a drafter
/// every pass is a one-row step. The prompt runs in steps of
/// `prefill_rows` rows on both arms.
/// Chooses each pass's proposal count from the measured acceptance and the
/// measured time of a pass of each size: the count with the most expected
/// tokens per second, zero (a plain step) when drafting does not pay, with
/// a two-token probe every sixteen plain steps to keep the estimate fresh.
const Adaptive = struct {
    enabled: bool,
    max_k: u32,
    acceptance: f64 = 0.6,
    pass_s: [dspark.proposal_rows + 1]f64 = @splat(0),
    plain_steps: u32 = 0,

    fn cost(self: *const Adaptive, k: usize) f64 {
        if (self.pass_s[k] > 0) return self.pass_s[k];
        const base = if (self.pass_s[0] > 0) self.pass_s[0] else 0.06;
        return base * (1 + 0.47 * @as(f64, @floatFromInt(k)));
    }

    fn choose(self: *Adaptive) u32 {
        if (!self.enabled) return self.max_k;
        var best: u32 = 0;
        var best_rate = 1 / self.cost(0);
        var expected: f64 = 1;
        var term: f64 = 1;
        for (1..self.max_k + 1) |k| {
            term *= self.acceptance;
            expected += term;
            const rate = expected / self.cost(k);
            if (rate > best_rate) {
                best_rate = rate;
                best = @intCast(k);
            }
        }
        if (best == 0 and self.plain_steps >= 16) {
            self.plain_steps = 0;
            return @min(2, self.max_k);
        }
        return best;
    }

    fn observe(self: *Adaptive, k: usize, accepted: usize, seconds: f64) void {
        self.pass_s[k] = if (self.pass_s[k] == 0) seconds else 0.7 * self.pass_s[k] + 0.3 * seconds;
        if (k == 0) {
            self.plain_steps += 1;
            return;
        }
        const rate = @as(f64, @floatFromInt(accepted)) / @as(f64, @floatFromInt(k));
        self.acceptance = 0.7 * self.acceptance + 0.3 * rate;
    }
};

/// `--batch N`: N sequences of the same prompt, then `max_tokens` greedy
/// tokens each, first one sequence at a time and then as one batched step
/// of all N, `repeat` rounds. Prints each arm's decode time and the summed
/// tokens per second, and whether every lane produced the one-sequence
/// tokens.
fn batchedDecode(cb: *const ops.ComputeBackend, allocator: std.mem.Allocator, model: *const inkling2.Model, prompt: []const i32, max_tokens: usize, lanes: u32, append_rows: u32, rounds: usize) !void {
    const now = @import("antfly_platform").time.monotonicNs;
    const capacity: u32 = @intCast(prompt.len + max_tokens + 1);
    const ids = try allocator.alloc(u32, prompt.len);
    defer allocator.free(ids);
    for (ids, prompt) |*id, token| id.* = @intCast(token);
    const reference = try allocator.alloc(u32, max_tokens);
    defer allocator.free(reference);
    for (0..rounds) |round| {
        // One sequence alone.
        var single_s: f64 = 0;
        {
            var seq = try inkling2.Sequence.initAppendFormat(cb, allocator, model, capacity, 1, @min(append_rows, capacity), kv_format);
            defer seq.deinit(cb);
            var last = try prefillIds(cb, allocator, model, &seq, ids, append_rows);
            const started = now();
            for (reference) |*token| {
                token.* = last;
                const logits = try inkling2.step(cb, allocator, model, &seq, last);
                defer cb.free(logits);
                last = try inkling2.greedy(cb, allocator, model, logits);
            }
            single_s = @as(f64, @floatFromInt(now() - started)) / 1e9;
        }
        // N sequences, one batched step a token.
        var seqs: [inkling2.max_batch_lanes]inkling2.Sequence = undefined;
        var opened: usize = 0;
        defer for (seqs[0..opened]) |*seq| seq.deinit(cb);
        var pointers: [inkling2.max_batch_lanes]*inkling2.Sequence = undefined;
        var tokens: [inkling2.max_batch_lanes]u32 = undefined;
        for (0..lanes) |lane| {
            seqs[lane] = try inkling2.Sequence.initAppendFormat(cb, allocator, model, capacity, lanes, @max(lanes, @min(append_rows, capacity)), kv_format);
            opened += 1;
            pointers[lane] = &seqs[lane];
            tokens[lane] = try prefillIds(cb, allocator, model, &seqs[lane], ids, append_rows);
        }
        var same = true;
        const started = now();
        for (reference) |expected| {
            for (tokens[0..lanes]) |t| same = same and t == expected;
            var step = try inkling2.stepBatchHead(cb, allocator, model, pointers[0..lanes], tokens[0..lanes], decodeHead(model));
            defer step.deinit();
            const chosen = try step.greedy(allocator, model);
            defer allocator.free(chosen);
            try step.commit();
            @memcpy(tokens[0..lanes], chosen);
        }
        const batch_s = @as(f64, @floatFromInt(now() - started)) / 1e9;
        std.debug.print("inkling2-ops batch round={d} lanes={d} tokens={d} single_s={d:.3} single_tok_s={d:.1} batch_s={d:.3} batch_tok_s={d:.1} same_tokens={}\n", .{
            round,                                                      lanes,   max_tokens,                                                        single_s,
            @as(f64, @floatFromInt(max_tokens)) / @max(single_s, 1e-9), batch_s, @as(f64, @floatFromInt(max_tokens * lanes)) / @max(batch_s, 1e-9), same,
        });
    }
}

/// The prompt through appends of at most `rows` rows; returns the greedy
/// token after it.
fn prefillIds(cb: *const ops.ComputeBackend, allocator: std.mem.Allocator, model: *const inkling2.Model, seq: *inkling2.Sequence, ids: []const u32, rows: u32) !u32 {
    var offset: usize = 0;
    var logits: ?ops.CT = null;
    while (offset < ids.len) {
        const take = @min(seq.max_append_rows, rows, ids.len - offset);
        if (logits) |t| cb.free(t);
        logits = try inkling2.append(cb, allocator, model, seq, .{ .tokens = ids[offset..][0..take] });
        offset += take;
    }
    const last = logits orelse return error.InvalidArguments;
    defer cb.free(last);
    return inkling2.greedy(cb, allocator, model, last);
}

fn generate(cb: *const ops.ComputeBackend, plan: ?*plan_mod.PlanCompute, allocator: std.mem.Allocator, model: *const inkling2.Model, draft: ?*dspark.Draft, prompt: []const i32, max_tokens: usize, turn_end: u32, prefill_rows: u32, k: u32, rowwise: bool, adaptive_policy: bool) !Generated {
    const vocab: usize = model.text.unpadded_vocab_size;
    const progress = @import("antfly_platform").env.getenvBool("ANTFLY_INKLING2_OPS_PROGRESS");
    const max_rows: u32 = if (draft != null) inkling2.max_step_rows else prefill_rows;
    const capacity: u32 = @intCast(prompt.len + max_tokens + inkling2.max_step_rows);
    var seq = try inkling2.Sequence.initRows(cb, allocator, model, capacity, @max(max_rows, prefill_rows));
    defer seq.deinit(cb);
    if (draft) |d| try d.beginRequest(cb, capacity, @max(max_rows, prefill_rows));
    defer if (draft) |d| d.endRequest(cb);
    const features: ?*const inkling2.Features = if (draft) |d| &d.features.? else null;
    const now = @import("antfly_platform").time.monotonicNs;
    var result: Generated = .{};
    errdefer result.deinit(allocator);
    const started = now();
    var tokens: [inkling2.max_step_rows]u32 = undefined;
    var pending_token: u32 = 0;
    var position: usize = 0;
    while (position < prompt.len) {
        const take: usize = @min(prefill_rows, prompt.len - position);
        for (tokens[0..take], prompt[position..][0..take]) |*t, id| t.* = @intCast(id);
        var step = if (plan) |p| try inkling2.stepRowsPlanned(cb, p, allocator, model, &seq, tokens[0..take], features) else try inkling2.stepRows(cb, allocator, model, &seq, tokens[0..take], features);
        defer step.deinit();
        try step.commit(@intCast(take));
        if (draft) |d| try stageDraft(cb, plan, d, @intCast(position), @intCast(take));
        position += take;
        if (position == prompt.len) {
            const best = try bestRows(cb, allocator, step.logits.?, @intCast(take), vocab);
            pending_token = best[take - 1];
        }
    }
    const prefilled = now();
    result.prefill_s = @as(f64, @floatFromInt(prefilled - started)) / 1e9;
    // Eager drafting stages a pass's context and drafts the next block in
    // one frame (`prepared`).
    var prepared: u32 = 0;
    var adapt: Adaptive = .{ .enabled = adaptive_policy and draft != null, .max_k = k };
    outer: while (result.ids.items.len < max_tokens) {
        const remaining = max_tokens - result.ids.items.len;
        tokens[0] = pending_token;
        var rows: usize = 1;
        const pass_started = now();
        const chosen: u32 = if (prepared != 0) prepared else @intCast(@min(adapt.choose(), remaining -| 1));
        if (draft) |d| if (remaining > 1 and chosen > 0) {
            const count: u32 = chosen;
            // A prepared block was drafted at the end of the previous pass.
            const drafted = if (prepared != 0) prepared else count;
            const proposal = if (prepared != 0) try d.readProposal(cb, drafted) else try d.proposeOn(cb, plan, pending_token, count);
            prepared = 0;
            @memcpy(tokens[1..][0..drafted], proposal[0..drafted]);
            rows += drafted;
            result.proposed += drafted;
        };
        var deferred_stage: ?[2]u32 = null;
        const proposed_at = now();
        result.draft_s += @as(f64, @floatFromInt(proposed_at - pass_started)) / 1e9;
        var context_ns: u64 = 0;
        var kept: usize = 1;
        if (rowwise and rows > 1) {
            // One-row target steps, stopping at the first disagreement:
            // exact wherever several-row steps are not row-invariant.
            kept = 0;
            while (kept < rows) {
                var step = if (plan) |p| try inkling2.stepRowsPlannedHead(cb, p, allocator, model, &seq, tokens[kept..][0..1], features, decodeHead(model)) else try inkling2.stepRowsHead(cb, allocator, model, &seq, tokens[kept..][0..1], features, decodeHead(model));
                defer step.deinit();
                const best = try bestStepRows(cb, allocator, model, &step);
                try step.commit(1);
                if (draft) |d| {
                    const staged = now();
                    try stageDraft(cb, plan, d, @intCast(seq.position() - 1), 1);
                    context_ns += now() - staged;
                }
                pending_token = best[0];
                kept += 1;
                if (kept == rows or pending_token != tokens[kept]) break;
            }
        } else {
            var step = if (plan) |p| try inkling2.stepRowsPlannedHead(cb, p, allocator, model, &seq, tokens[0..rows], features, decodeHead(model)) else try inkling2.stepRowsHead(cb, allocator, model, &seq, tokens[0..rows], features, decodeHead(model));
            defer step.deinit();
            const best = try bestStepRows(cb, allocator, model, &step);
            while (kept < rows and best[kept - 1] == tokens[kept]) kept += 1;
            try step.commit(@intCast(kept));
            if (draft) |d| {
                if (plan == null) {
                    deferred_stage = .{ @intCast(seq.position() - kept), @intCast(kept) };
                } else {
                    const staged = now();
                    try stageDraft(cb, plan, d, @intCast(seq.position() - kept), @intCast(kept));
                    context_ns += now() - staged;
                }
            }
            pending_token = best[kept - 1];
        }
        result.passes += 1;
        result.accepted += kept - 1;
        result.draft_s += @as(f64, @floatFromInt(context_ns)) / 1e9;
        result.target_s += @as(f64, @floatFromInt(now() - proposed_at - context_ns)) / 1e9;
        if (progress) std.debug.print("generate: arm={s} pass={d} rows={d} kept={d} generated={d}\n", .{ if (draft != null) "dspark" else "greedy", result.passes, rows, kept, result.ids.items.len + kept });
        for (tokens[0..kept]) |t| {
            try result.ids.append(allocator, t);
            if (t == turn_end or result.ids.items.len == max_tokens) break :outer;
        }
        if (deferred_stage) |stage| if (draft) |d| {
            const staged = now();
            const next_remaining = max_tokens - result.ids.items.len;
            const framed = try cb.decoderRuntimeBeginFrame();
            errdefer if (framed) cb.decoderRuntimeCancelFrame() catch {};
            try d.stageContext(cb, stage[0], stage[1]);
            adapt.observe(rows - 1, kept - 1, @as(f64, @floatFromInt(now() - pass_started)) / 1e9);
            const next: u32 = if (next_remaining > 1) @intCast(@min(adapt.choose(), next_remaining - 1)) else 0;
            if (next > 0) {
                prepared = next;
                try d.propose(cb, cb, pending_token, prepared);
            }
            if (framed) try cb.decoderRuntimeSubmitAndWaitFrame();
            result.draft_s += @as(f64, @floatFromInt(now() - staged)) / 1e9;
        };
    }
    result.decode_s = @as(f64, @floatFromInt(now() - prefilled)) / 1e9;
    return result;
}

/// The drafter's context for `count` committed rows, through the plan when
/// there is one.
fn stageDraft(cb: *const ops.ComputeBackend, plan: ?*plan_mod.PlanCompute, d: *dspark.Draft, start: u32, count: u32) !void {
    return d.stageContextOn(cb, plan, start, count);
}
