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

//! `antfly-inference-dev qwen4 generate --model <dir> <prompt> [--backend native|metal|cuda] [--max-tokens N]`:
//! greedy Qwen4 decode through `architectures/qwen4_ops.zig`, one token per
//! step (the prompt too). It prints the generated ids and text, so a run can
//! be checked token for token against the CUDA session's `chat`.

const std = @import("std");
const build_options = @import("build_options");
const ops = @import("ops/ops.zig");
const compute_factory = @import("backends/compute_factory.zig");
const native = @import("ops/native_compute.zig");
const tensor_store_mod = @import("models/tensor_store.zig");
const qwen4 = @import("architectures/qwen4_ops.zig");
const qwen4_session = @import("architectures/qwen4_session.zig");
const qwen4_vision = @import("architectures/qwen4_vision.zig");
const qwen4_nvfp4_weights = @import("architectures/qwen4_nvfp4_weights.zig");
const generation = @import("pipelines/generation.zig");
const gguf_meta = @import("gguf/root.zig").metadata;
const platform = @import("antfly_platform");
const metal_runtime_mod = @import("backends/metal_runtime.zig");
const CudaCompute = if (build_options.enable_cuda) @import("ops/cuda/cuda_compute.zig").CudaCompute else void;
const MetalWeights = if (build_options.enable_metal) @import("ops/gpu_hosted_store.zig").WeightStore else void;

const Backend = enum { native, metal, cuda };

const Opened = struct {
    cb: ops.ComputeBackend,
    native_store: ?*native.WeightStore = null,
    cuda_compute: if (build_options.enable_cuda) ?*CudaCompute else void = if (build_options.enable_cuda) null else {},
    metal_store: if (build_options.enable_metal) ?*MetalWeights else void = if (build_options.enable_metal) null else {},
    /// Set only by `openNvfp4`; owns the checkpoint adapter's host tensors
    /// (`native_store.?.lazy_weights` describes them by name, but the
    /// bytes themselves live here, not in a mapped checkpoint file).
    nvfp4_weights: ?*qwen4_nvfp4_weights.Weights = null,

    fn close(self: *Opened, allocator: std.mem.Allocator) void {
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
        if (self.nvfp4_weights) |weights| {
            weights.deinit();
            allocator.destroy(weights);
        }
    }
};

/// Every GGUF tensor as a lazy weight under its own name, and each routed
/// expert as `<name>#<expert>`: linears read the mapped quantized rows, so
/// nothing is copied up front.
fn open(allocator: std.mem.Allocator, io: std.Io, gguf_path: []const u8, backend: Backend) !Opened {
    const gguf_store = try tensor_store_mod.GgufStore.initAbsolute(allocator, gguf_path);
    var tensor_store: ?tensor_store_mod.TensorStore = gguf_store.tensorStore();
    errdefer if (tensor_store) |store| store.deinit();
    const parsed = gguf_store.parsed;
    switch (backend) {
        .native => {
            const store = try allocator.create(native.WeightStore);
            errdefer allocator.destroy(store);
            store.* = .{ .allocator = allocator, .resident_weights = .empty, .lazy_weights = .empty };
            store.tensor_store = tensor_store;
            tensor_store = null;
            errdefer store.deinitOwned();
            for (parsed.tensors) |t| try registerTensor(allocator, &store.lazy_weights, store.tensor_store.?, t.name, false);
            const cb = try compute_factory.createNative(allocator, store, null, io, .{ .prepare_native_weight_matrices = false });
            return .{ .cb = cb, .native_store = store };
        },
        .cuda => {
            if (comptime !build_options.enable_cuda) return error.CudaNotEnabled;
            // Lazy host weights uploaded on first use; packed expert tensors
            // stay whole for the generic routed experts.
            const store = try allocator.create(native.WeightStore);
            errdefer allocator.destroy(store);
            store.* = .{ .allocator = allocator, .resident_weights = .empty, .lazy_weights = .empty };
            store.tensor_store = tensor_store;
            tensor_store = null;
            errdefer store.deinitOwned();
            for (parsed.tensors) |t| try registerTensor(allocator, &store.lazy_weights, store.tensor_store.?, t.name, false);
            const compute = try compute_factory.createCuda(allocator, .{}, .causal_transformer, .{}, .dynamic);
            errdefer compute_factory.closeCuda(allocator, compute);
            try compute.attachLazyHostStore(store);
            return .{ .cb = try compute_factory.acquireCuda(compute, null), .native_store = store, .cuda_compute = compute };
        },
        .metal => {
            if (comptime !build_options.enable_metal) return error.MetalNotEnabled;
            const store = try allocator.create(MetalWeights);
            errdefer allocator.destroy(store);
            store.* = .{ .allocator = allocator, .prefix = "", .lazy_weights = .empty, .tensor_store = tensor_store.?, .f32_weight_borrow = .canonical_mapped };
            const source = tensor_store.?;
            tensor_store = null;
            errdefer compute_factory.closeMetalWeights(allocator, store);
            for (parsed.tensors) |t| try registerTensor(allocator, &store.lazy_weights, source, t.name, true);
            try compute_factory.initializeMetalWeightPrefetch(allocator, store, false);
            // Few-row norms (the four 2048-wide streams) reduce across a
            // SIMD group instead of a thread per row.
            const cb = try compute_factory.createMetal(allocator, store, null, io, .{}, .{ .parallel_row_norms = true });
            return .{ .cb = cb, .metal_store = store };
        },
    }
}

/// RadixArk's Qwen4-35B-A3B ModelOpt NVFP4 safetensors checkpoint
/// (`architectures/qwen4_nvfp4_weights.zig`), CUDA only: the routed
/// experts' block-scaled projection is a CUDA kernel family with no Metal
/// or native-CPU counterpart.
fn openNvfp4(allocator: std.mem.Allocator, index_path: []const u8, backend: Backend) !Opened {
    if (backend != .cuda) return error.BackendNotSupportedForNvfp4;
    if (comptime !build_options.enable_cuda) return error.CudaNotEnabled;
    const weights = try allocator.create(qwen4_nvfp4_weights.Weights);
    errdefer allocator.destroy(weights);
    weights.* = try qwen4_nvfp4_weights.load(allocator, index_path);
    errdefer weights.deinit();
    const source = weights.tensorStore();
    const store = try allocator.create(native.WeightStore);
    errdefer allocator.destroy(store);
    store.* = .{ .allocator = allocator, .resident_weights = .empty, .lazy_weights = .empty };
    store.tensor_store = source;
    errdefer store.deinitOwned();
    var it = weights.tensors.keyIterator();
    while (it.next()) |name_ptr| {
        const name = name_ptr.*;
        var ref = try source.describeTensor(allocator, name);
        errdefer ref.deinit(allocator);
        const key = try allocator.dupe(u8, name);
        errdefer allocator.free(key);
        try store.lazy_weights.put(allocator, key, .{ .tensor_ref = ref });
    }
    const compute = try compute_factory.createCuda(allocator, .{}, .causal_transformer, .{}, .dynamic);
    errdefer compute_factory.closeCuda(allocator, compute);
    try compute.attachLazyHostStore(store);
    return .{ .cb = try compute_factory.acquireCuda(compute, null), .native_store = store, .cuda_compute = compute, .nvfp4_weights = weights };
}

/// With `packed_view`, a packed tensor's own key is a packed-expert view
/// over the mapped checkpoint (what Metal's `mulMatId` binds without a copy).
fn registerTensor(allocator: std.mem.Allocator, lazy_weights: anytype, source: tensor_store_mod.TensorStore, name: []const u8, packed_view: bool) !void {
    var ref = try source.describeTensor(allocator, name);
    errdefer ref.deinit(allocator);
    const key = try allocator.dupe(u8, name);
    errdefer allocator.free(key);
    if (std.mem.endsWith(u8, name, "_exps.weight")) {
        if (packed_view) {
            if (ref.source_name == null) ref.source_name = try allocator.dupe(u8, ref.name);
            ref.packed_expert_count = qwen4.experts;
        }
        for (0..qwen4.experts) |expert| {
            const expert_key = try std.fmt.allocPrint(allocator, "{s}#{d}", .{ name, expert });
            errdefer allocator.free(expert_key);
            try lazy_weights.put(allocator, expert_key, .{ .tensor_ref = .{
                .name = try allocator.dupe(u8, expert_key),
                .source_name = try allocator.dupe(u8, ref.name),
                .byte_len = ref.byte_len / qwen4.experts,
                .quantized = ref.quantized,
                .packed_expert_index = @intCast(expert),
                .packed_expert_count = qwen4.experts,
                .expert_slice = true,
            } });
        }
    }
    try lazy_weights.put(allocator, key, .{ .tensor_ref = ref });
}

fn pleConfig(gguf_path: []const u8, allocator: std.mem.Allocator) ![35]u64 {
    const gguf_store = try tensor_store_mod.GgufStore.initAbsolute(allocator, gguf_path);
    defer gguf_store.tensorStore().deinit();
    const view = gguf_meta.View.init(&gguf_store.parsed);
    var cfg: [35]u64 = undefined;
    var index: usize = 0;
    for ([_][]const u8{ "qwen4exp.ple.layer_multipliers", "qwen4exp.ple.head_offsets", "qwen4exp.ple.head_vocab_sizes" }, [_]usize{ 3, 16, 16 }) |key, count| {
        const field = view.find(key) orelse return error.InvalidMetadata;
        if (field.value != .array or field.value.array.values.len != count) return error.InvalidMetadata;
        for (field.value.array.values) |item| {
            cfg[index] = switch (item) {
                .u64 => |value| value,
                .u32 => |value| value,
                else => return error.InvalidMetadata,
            };
            index += 1;
        }
    }
    return cfg;
}

/// The mapped bytes of the PLE table, kept by the store they come from.
fn pleTable(allocator: std.mem.Allocator, gguf_path: []const u8) !struct { store: *tensor_store_mod.GgufStore, bytes: []const u8, tensor_type: @import("gguf/root.zig").tensor_types.TensorType } {
    const store = try tensor_store_mod.GgufStore.initAbsolute(allocator, gguf_path);
    errdefer store.tensorStore().deinit();
    for (store.parsed.tensors) |t| if (std.mem.eql(u8, t.name, "per_layer_token_embd.weight")) {
        const len = @import("gguf/root.zig").tensor_types.byteLen(t.tensor_type, t.dimensions) orelse return error.UnsupportedTensorType;
        const offset: usize = @intCast(t.data_offset);
        return .{ .store = store, .bytes = store.rawData()[offset..][0..@intCast(len)], .tensor_type = t.tensor_type };
    };
    return error.TensorNotFound;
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

/// A dev-tool sibling-file lookup: the production convention (manifest-level
/// discovery, matched against `mmproj*.gguf`/`*-mmproj.gguf` naming) lives in
/// `models/manifest.zig`; this CLI takes a bare directory, so it just scans
/// for any `.gguf` file with "mmproj" in its name.
fn findProjectorGguf(allocator: std.mem.Allocator, io: std.Io, dir_path: []const u8) ![]u8 {
    var dir = try std.Io.Dir.cwd().openDir(io, dir_path, .{ .iterate = true });
    defer dir.close(io);
    var it = dir.iterate();
    while (try it.next(io)) |entry| {
        if (entry.kind == .file and std.mem.endsWith(u8, entry.name, ".gguf") and std.mem.indexOf(u8, entry.name, "mmproj") != null)
            return std.fs.path.join(allocator, &.{ dir_path, entry.name });
    }
    return error.FileNotFound;
}

pub fn main(allocator: std.mem.Allocator, io: std.Io, args: []const []const u8) !void {
    if (args.len < 2) {
        std.debug.print("usage: antfly-inference-dev qwen4 generate --model <dir> <prompt> [--backend native|metal|cuda] [--max-tokens N] [--no-load-warmup 1] [--prefill-chunk N] [--warm-prefill 1]\n", .{});
        return error.InvalidArguments;
    }
    const dir = args[0];
    const prompt_text = args[1];
    var backend: Backend = .native;
    var max_tokens: usize = 32;
    // `--one-step N`: run only the first N prompt tokens (with
    // ANTFLY_QWEN4_OPS_TRACE=1, to compare backends stage by stage).
    var one_step: usize = 0;
    // A lazy-weight backend (cuda, and metal's own lazy store) uploads each
    // tensor the first time a forward pass touches it. Left alone, that
    // one-time residency cost lands inside the first prompt token's step and
    // dominates `prefill_s` (measured 102s of mostly weight upload for a
    // 30-token CUDA prompt). This does NOT make loading faster: it only moves
    // the cost out of `prefill_s` into a separately reported `load_s`, so
    // `prefill_s` reflects prompt compute. `--no-load-warmup` restores the
    // old, unseparated timing (load cost folded into `prefill_s`).
    var load_warmup = true;
    // `--prefill-chunk N`: run the prompt through `qwen4.prefill` in chunks
    // of up to N rows through one forward pass each, instead of one
    // `qwen4.step` per prompt token. Chunks of 1, 64 and 512 rows give the
    // same ids on CUDA (904-token prompt) and on Metal (523-token prompt);
    // 512 rows prefill 2.2x faster than one row on CUDA and 6x faster than
    // 16 rows on Metal. --prefill-chunk 1 restores the per-token path byte
    // for byte.
    var prefill_chunk: usize = 512;
    // `--warm-prefill 1`: the load warmup runs the whole prompt once on a
    // throwaway sequence, so the timed prefill is the steady-state cost a
    // resident server pays (every routed expert already touched) rather
    // than a first prefill in a fresh process.
    var warm_prefill = false;
    var image_path: ?[]const u8 = null;
    var i: usize = 2;
    while (i + 1 < args.len) : (i += 2) {
        if (std.mem.eql(u8, args[i], "--backend")) {
            backend = std.meta.stringToEnum(Backend, args[i + 1]) orelse return error.InvalidArguments;
        } else if (std.mem.eql(u8, args[i], "--one-step")) {
            one_step = try std.fmt.parseInt(usize, args[i + 1], 10);
        } else if (std.mem.eql(u8, args[i], "--max-tokens")) {
            max_tokens = try std.fmt.parseInt(usize, args[i + 1], 10);
        } else if (std.mem.eql(u8, args[i], "--no-load-warmup")) {
            load_warmup = (try std.fmt.parseInt(u8, args[i + 1], 10)) == 0;
        } else if (std.mem.eql(u8, args[i], "--prefill-chunk")) {
            prefill_chunk = try std.fmt.parseInt(usize, args[i + 1], 10);
        } else if (std.mem.eql(u8, args[i], "--warm-prefill")) {
            warm_prefill = (try std.fmt.parseInt(u8, args[i + 1], 10)) != 0;
        } else if (std.mem.eql(u8, args[i], "--image")) {
            image_path = args[i + 1];
        } else return error.InvalidArguments;
    }
    if (prefill_chunk > 1 and one_step != 0) return error.InvalidArguments;
    if (image_path != null and one_step != 0) return error.InvalidArguments;
    // RadixArk's ModelOpt NVFP4 safetensors export has no `.gguf` file at
    // all; `model.safetensors.index.json` is how `qwen4_nvfp4_weights.zig`
    // (and the hand-built `qwen4_nvfp4.zig`) finds its shards.
    const nvfp4_index_path = try std.fs.path.join(allocator, &.{ dir, "model.safetensors.index.json" });
    defer allocator.free(nvfp4_index_path);
    const is_nvfp4 = !std.meta.isError(std.Io.Dir.cwd().access(io, nvfp4_index_path, .{}));
    const gguf_path = if (is_nvfp4) null else try findGguf(allocator, io, dir);
    defer if (gguf_path) |p| allocator.free(p);
    // The compatibility `tokenizer.json` when the directory has one
    // directly or under `tokenizer-compat/` (the ModelOpt export's
    // convention; see `models/manifest.zig`), else the tokenizer embedded
    // in the GGUF, which is all a pull of the GGUF repository provides.
    const hf = if (is_nvfp4) blk: {
        if (@import("models/tokenizer_loader.zig").loadHuggingFaceTokenizerFromDirOrGguf(allocator, dir, null)) |loaded| {
            break :blk loaded;
        } else |_| {
            const compat_dir = try std.fs.path.join(allocator, &.{ dir, "tokenizer-compat" });
            defer allocator.free(compat_dir);
            break :blk try @import("models/tokenizer_loader.zig").loadHuggingFaceTokenizerFromDirOrGguf(allocator, compat_dir, null);
        }
    } else try @import("models/tokenizer_loader.zig").loadHuggingFaceTokenizerFromDirOrGguf(allocator, dir, gguf_path.?);
    defer hf.deinitSelf();
    const tokenizer = hf.tokenizer();

    const image_bytes: ?[]u8 = if (image_path) |p| try std.Io.Dir.cwd().readFileAlloc(io, p, allocator, .unlimited) else null;
    defer if (image_bytes) |bytes| allocator.free(bytes);
    const image_parts = [_]generation.Message.ContentPart{ .{ .image = 0 }, .{ .text = prompt_text } };
    const messages = if (image_bytes) |bytes|
        [_]generation.Message{.{ .role = "user", .content = prompt_text, .image_bytes = &.{bytes}, .content_parts = &image_parts }}
    else
        [_]generation.Message{.{ .role = "user", .content = prompt_text }};
    var prepared_image: ?qwen4_vision.PromptWithImage = if (image_bytes != null)
        try qwen4_vision.buildPrompt(allocator, tokenizer, &messages, .off, 2048)
    else
        null;
    defer if (prepared_image) |*prepared| prepared.deinit(allocator);
    const prompt_ids = if (prepared_image) |prepared| prepared.ids else try qwen4_session.prompt(allocator, tokenizer, &messages, .off, 2048);
    defer if (prepared_image == null) allocator.free(prompt_ids);
    if (prepared_image != null) prefill_chunk = prompt_ids.len;

    var opened = if (is_nvfp4) try openNvfp4(allocator, nvfp4_index_path, backend) else try open(allocator, io, gguf_path.?, backend);
    defer opened.close(allocator);
    const cb = &opened.cb;
    // The NVFP4 adapter already read its PLE table/scale/config while
    // building `opened.nvfp4_weights` (`qwen4_nvfp4_weights.load`); the
    // GGUF path reads them here instead, from a separate mapped tensor.
    var gguf_ple_table_store: ?*tensor_store_mod.GgufStore = null;
    defer if (gguf_ple_table_store) |store| store.tensorStore().deinit();
    var constants = (if (is_nvfp4) blk: {
        const weights = opened.nvfp4_weights.?;
        break :blk qwen4.loadConstants(cb, allocator, weights.ple_scale.cfg, weights.ple_table, .e4m3, weights.ple_scale.value);
    } else blk: {
        const cfg = try pleConfig(gguf_path.?, allocator);
        const ple_table = try pleTable(allocator, gguf_path.?);
        gguf_ple_table_store = ple_table.store;
        const ple_table_format = qwen4.pleTableFormatFromTensorType(ple_table.tensor_type) catch |err| {
            std.log.err("qwen4 ops: unsupported per_layer_token_embd.weight quantization: {s}", .{@errorName(err)});
            return err;
        };
        break :blk qwen4.loadConstants(cb, allocator, cfg, ple_table.bytes, ple_table_format, 1.0);
    }) catch |err| {
        std.log.err("qwen4 ops: loading constants failed: {s}", .{@errorName(err)});
        return err;
    };
    defer constants.deinit(cb);
    var seq = qwen4.Sequence.init(cb, allocator, @min(qwen4.dense_attention_limit, prompt_ids.len + max_tokens + 1)) catch |err| {
        std.log.err("qwen4 ops: sequence state failed: {s}", .{@errorName(err)});
        return err;
    };
    seq.nvfp4_experts = is_nvfp4;
    // Frames: 3.3 -> 13.3 tok/s on an M4 Max, same tokens.
    seq.frames = !@import("antfly_platform").env.getenvBool("ANTFLY_QWEN4_OPS_NO_FRAMES");
    defer seq.deinit(cb);
    if (prepared_image) |prepared| {
        const projector_path = try findProjectorGguf(allocator, io, dir);
        defer allocator.free(projector_path);
        seq.image = qwen4_vision.attachImage(cb, allocator, projector_path, prepared) catch |err| {
            std.log.err("qwen4 ops: image encode failed: {s}", .{@errorName(err)});
            return err;
        };
    }

    const now = @import("antfly_platform").time.monotonicNs;
    const load_started = now();
    if (load_warmup and prompt_ids.len > 0) {
        // Every layer's weights are touched on any forward pass regardless of
        // the token or the experts it routes to (the packed MoE tensor is
        // fetched whole; routing only picks rows within it). One throwaway
        // step on an unrelated one-token sequence forces every lazy weight
        // to materialize/upload now, so that cost is reported here, as
        // `load_s`, instead of being folded into the timed prefill below.
        // This is accounting only: it does not reduce the one-time weight
        // residency cost itself, it only labels it correctly as load/residency
        // time rather than prompt compute. Time to first token for a cold
        // model is unchanged.
        const warm_rows: usize = if (warm_prefill and prefill_chunk > 1 and prepared_image == null) prompt_ids.len else 1;
        var warm_seq = qwen4.Sequence.init(cb, allocator, warm_rows) catch |err| {
            std.log.err("qwen4 ops: load warmup sequence failed: {s}", .{@errorName(err)});
            return err;
        };
        defer warm_seq.deinit(cb);
        warm_seq.frames = warm_rows > 1 and seq.frames;
        warm_seq.nvfp4_experts = seq.nvfp4_experts;
        if (warm_rows > 1) {
            const wide_ids = try allocator.alloc(i64, prompt_ids.len);
            defer allocator.free(wide_ids);
            for (wide_ids, prompt_ids) |*wide, id| wide.* = id;
            const warm_logits = qwen4.prefill(cb, allocator, &constants, &warm_seq, wide_ids, prefill_chunk) catch |err| {
                std.log.err("qwen4 ops: warm prefill failed: {s}", .{@errorName(err)});
                return err;
            };
            cb.free(warm_logits);
        } else {
            const warm_logits = qwen4.step(cb, allocator, &constants, &warm_seq, prompt_ids[0]) catch |err| {
                std.log.err("qwen4 ops: load warmup step failed: {s}", .{@errorName(err)});
                return err;
            };
            cb.free(warm_logits);
        }
    }
    const load_ns = now() - load_started;
    // The CUDA lazy-weight path already separates host read (dequant, for a
    // tensor the keep-list doesn't leave quantized, happens inline in this
    // number), first-touch paging and H2D upload into running stats; print
    // the split `load_s` folds together, so a slow load can be attributed.
    if (comptime build_options.enable_cuda) {
        if (opened.cuda_compute) |compute| {
            const s = compute.stats;
            std.debug.print(
                "qwen4-ops: load breakdown: demand_loads={d} prefetch_hits={d} host_read_s={d:.2} first_touch_s={d:.2} upload_s={d:.2} uploaded_mb={d}\n",
                .{
                    s.lazy_demand_loads,
                    s.lazy_host_prefetch_hits,
                    @as(f64, @floatFromInt(s.lazy_host_load_ns)) / 1e9,
                    @as(f64, @floatFromInt(s.lazy_host_page_touch_ns)) / 1e9,
                    @as(f64, @floatFromInt(s.lazy_upload_ns)) / 1e9,
                    s.lazy_uploaded_bytes / (1024 * 1024),
                },
            );
        }
    }
    const started = now();
    var next: u32 = 0;
    // ANTFLY_METAL_TRACE_PREFILL_GPU_BUSY: same two-line telemetry snapshot
    // `pipelines/generation.zig`'s prefill takes, around this op's own
    // `qwen4.prefill` call (this CLI bypasses the generation pipeline, so
    // that trace point never fires for it otherwise).
    const trace_prefill_gpu_busy = comptime build_options.enable_metal;
    var prefill_gpu_busy_snapshot_before: [if (trace_prefill_gpu_busy) metal_runtime_mod.metal_telemetry_count else 0]u64 = undefined;
    const trace_prefill_gpu_busy_on = trace_prefill_gpu_busy and platform.env.getenvBool("ANTFLY_METAL_TRACE_PREFILL_GPU_BUSY");
    if (trace_prefill_gpu_busy_on) metal_runtime_mod.antfly_metal_telemetry_snapshot(&prefill_gpu_busy_snapshot_before);
    if (prefill_chunk > 1 and prompt_ids.len > 0) {
        const wide_ids = try allocator.alloc(i64, prompt_ids.len);
        defer allocator.free(wide_ids);
        for (wide_ids, prompt_ids) |*wide, id| wide.* = id;
        const logits = try qwen4.prefill(cb, allocator, &constants, &seq, wide_ids, prefill_chunk);
        defer cb.free(logits);
        next = try qwen4.greedy(cb, allocator, logits);
    } else {
        for (prompt_ids[0..if (one_step != 0) @min(one_step, prompt_ids.len) else prompt_ids.len]) |id| {
            const logits = try qwen4.step(cb, allocator, &constants, &seq, id);
            defer cb.free(logits);
            next = try qwen4.greedy(cb, allocator, logits);
        }
    }
    if (one_step != 0) return;
    const prefilled = now();
    if (trace_prefill_gpu_busy_on) {
        var after: [metal_runtime_mod.metal_telemetry_count]u64 = undefined;
        metal_runtime_mod.antfly_metal_telemetry_snapshot(&after);
        std.debug.print(
            "metal_prefill_gpu_busy: wall_ms={d} gpu_busy_ms={d} command_buffers_completed={d} command_buffers_failed={d} gpu_timestamp_missing={d}\n",
            .{
                @divTrunc(prefilled - started, std.time.ns_per_ms),
                @divTrunc(after[metal_runtime_mod.metal_telemetry_gpu_nanos_index] -| prefill_gpu_busy_snapshot_before[metal_runtime_mod.metal_telemetry_gpu_nanos_index], std.time.ns_per_ms),
                after[metal_runtime_mod.metal_telemetry_command_completed_index] -| prefill_gpu_busy_snapshot_before[metal_runtime_mod.metal_telemetry_command_completed_index],
                after[metal_runtime_mod.metal_telemetry_command_failed_index] -| prefill_gpu_busy_snapshot_before[metal_runtime_mod.metal_telemetry_command_failed_index],
                after[metal_runtime_mod.metal_telemetry_gpu_timestamp_missing_index] -| prefill_gpu_busy_snapshot_before[metal_runtime_mod.metal_telemetry_gpu_timestamp_missing_index],
            },
        );
    }
    const prefill_ns = prefilled - started;
    // `ANTFLY_QWEN4_OPS_TEACHER_IDS=<comma-separated ids>`: a reference
    // greedy id list (e.g. the hand-built session's own dump) to feed back
    // in verbatim at every decode step instead of this backend's own
    // prediction, so a divergence can be separated into "the model agrees
    // once it sees the right history" (teacher-forced top-1 still matches)
    // from "the model itself would have picked differently even given the
    // correct context" (a real remaining bug past the first disagreement).
    if (@import("antfly_platform").env.getenv("ANTFLY_QWEN4_OPS_TEACHER_IDS")) |raw| {
        var forced: std.ArrayList(u32) = .empty;
        defer forced.deinit(allocator);
        var it = std.mem.tokenizeAny(u8, raw, ", \t\n");
        while (it.next()) |tok| try forced.append(allocator, try std.fmt.parseInt(u32, tok, 10));
        if (forced.items.len < 2) return error.InvalidArguments;
        var agree: usize = 0;
        var total: usize = 0;
        std.debug.print("qwen4 trace: teacher_forced step=0 predicted={d} reference={d} match={}\n", .{ next, forced.items[0], next == forced.items[0] });
        if (next == forced.items[0]) agree += 1;
        total += 1;
        var forced_index: usize = 1;
        while (forced_index < forced.items.len) : (forced_index += 1) {
            const logits = try qwen4.step(cb, allocator, &constants, &seq, forced.items[forced_index - 1]);
            defer cb.free(logits);
            const predicted = try qwen4.greedy(cb, allocator, logits);
            const match = predicted == forced.items[forced_index];
            std.debug.print("qwen4 trace: teacher_forced step={d} predicted={d} reference={d} match={}\n", .{ forced_index, predicted, forced.items[forced_index], match });
            if (match) agree += 1;
            total += 1;
        }
        std.debug.print("qwen4-ops: teacher-forced top-1 agreement {d}/{d}\n", .{ agree, total });
        return;
    }
    var out: std.ArrayList(u32) = .empty;
    defer out.deinit(allocator);
    while (out.items.len < max_tokens) {
        try out.append(allocator, next);
        if (next == qwen4.vocab or next == 248044 or next == 248046) break;
        const logits = try qwen4.step(cb, allocator, &constants, &seq, next);
        defer cb.free(logits);
        next = try qwen4.greedy(cb, allocator, logits);
    }
    const decode_ns = now() - prefilled;
    std.debug.print("qwen4-ops: backend={s} prompt_tokens={d} prefill_chunk={d} load_s={d:.2} prefill_s={d:.2} prefill_tok_per_s={d:.3} decode_tok_per_s={d:.3}\nids:", .{
        @tagName(backend),
        prompt_ids.len,
        prefill_chunk,
        @as(f64, @floatFromInt(load_ns)) / 1e9,
        @as(f64, @floatFromInt(prefill_ns)) / 1e9,
        @as(f64, @floatFromInt(prompt_ids.len)) / (@as(f64, @floatFromInt(prefill_ns)) / 1e9),
        @as(f64, @floatFromInt(out.items.len)) / (@as(f64, @floatFromInt(decode_ns)) / 1e9),
    });
    for (out.items) |id| std.debug.print(" {d}", .{id});
    std.debug.print("\ntext: ", .{});
    for (out.items, 0..) |id, index| {
        const piece = try tokenizer.decodeToken(allocator, @intCast(id), index == 0);
        defer allocator.free(piece);
        std.debug.print("{s}", .{piece});
    }
    std.debug.print("\n", .{});
}

// Exercise the decoder independently of the optional GGUF projector.
// Each input is a fresh pair of merged image tokens on a real checkpoint.
test "Qwen4 planned image prefill and decode rebind overlays and recurrent state" {
    if (comptime !build_options.enable_cuda) return error.SkipZigTest;
    const dir = platform.env.getenv("ANTFLY_QWEN4_CHECKPOINT") orelse return error.SkipZigTest;
    const plans = @import("plan/root.zig");
    const layout = @import("architectures/qwen3vl_plan.zig");
    const a = std.heap.c_allocator;
    const index = try std.fs.path.join(a, &.{ dir, "model.safetensors.index.json" });
    defer a.free(index);
    var opened = try openNvfp4(a, index, .cuda);
    defer opened.close(a);
    const cb = &opened.cb;
    const weights = opened.nvfp4_weights.?;
    var constants = try qwen4.loadConstants(cb, a, weights.ple_scale.cfg, weights.ple_table, .e4m3, weights.ple_scale.value);
    defer constants.deinit(cb);
    const original = plans.test_override;
    defer plans.test_override = original;
    const ids = [_]i64{ 1, qwen4_vision.vision_start_id, qwen4_vision.image_token_id, qwen4_vision.image_token_id, qwen4_vision.vision_end_id, 3 };
    var first: ?[]f32 = null;
    defer if (first) |values| a.free(values);
    for (0..3) |turn| {
        const grid = layout.VisionGrid{ .temporal = 1, .height = if (turn == 2) 4 else 2, .width = if (turn == 2) 2 else 4 };
        var prompt = try layout.buildRequestPlan(a, &.{ 0, 0, 1, 1, 0, 0 }, &.{grid}, 2, .{ .max_images = 1, .max_visual_tokens = 2, .max_input_tokens = ids.len });
        defer prompt.deinit();
        var embeddings: [2 * qwen4.hidden]f32 = undefined;
        for (&embeddings, 0..) |*v, i| v.* = @sin(@as(f32, @floatFromInt(i + turn * 31)) * 0.13);
        var expected: [2]?[]f32 = .{ null, null };
        defer for (expected) |output| if (output) |values| a.free(values);
        for ([_]bool{ false, true }) |planned| {
            plans.test_override = planned;
            var seq = try qwen4.Sequence.init(cb, a, ids.len + 1);
            defer seq.deinit(cb);
            seq.nvfp4_experts = true;
            seq.frames = false;
            {
                const positions = try a.dupe(u32, prompt.mrope_positions);
                errdefer a.free(positions);
                seq.image = .{
                    .grid = .{ grid.height, grid.width },
                    .span_offset = prompt.visual_spans[0].token_offset,
                    .span_count = 2,
                    .embeddings = try cb.fromFloat32Shape(&embeddings, &.{ 2, qwen4.hidden }),
                    .mrope_positions = positions,
                    .prompt_len = ids.len,
                    .mrope_position_delta = prompt.mrope_position_delta,
                };
            }
            for (&expected, 0..) |*reference, step| {
                const logits = if (step == 0) try qwen4.prefill(cb, a, &constants, &seq, &ids, ids.len) else try qwen4.step(cb, a, &constants, &seq, 5);
                defer cb.free(logits);
                const values = try cb.toFloat32(logits, a);
                if (!planned) {
                    reference.* = values;
                    continue;
                }
                defer a.free(values);
                try std.testing.expectEqualSlices(f32, reference.*.?, values);
                if (step == 0 and turn == 0) first = try a.dupe(f32, values);
                if (step == 0 and turn == 1) try std.testing.expect(!std.mem.eql(f32, first.?, values));
            }
        }
    }
    const stats = constants.plans.snapshot();
    try std.testing.expectEqual(4, stats.misses);
    try std.testing.expectEqual(2, stats.hits);
}
