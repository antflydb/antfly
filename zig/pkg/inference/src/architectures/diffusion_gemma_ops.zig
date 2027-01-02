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

//! DiffusionGemma's text forward on `ComputeBackend` ops, run as planned
//! forwards (`PlanCompute`): the causal prompt prefill (in chunks, with
//! visible spans for media prompts and projected media rows injected at
//! their positions), the encoding of a committed canvas block, and one
//! refinement pass over a canvas against the encoded prefix.
//!
//! Every stage is a backend op: projections (`linearNoBias` over the
//! checkpoint's BF16 matrices), head RMS norm with rotary positions
//! (`rmsNormHeadsRope`, Gemma 4's paired-halves layout with proportional
//! frequencies on global layers), segmented grouped-query attention
//! (`groupedAttention`: the cached prefix and the current rows as two key
//! segments, causal with the sliding window and visible spans for prefill,
//! unmasked for the canvas), device route selection
//! (`moeSelectRoutesTensor`) and routed experts over the resident BF16 banks
//! (`moeRoutedExperts` with a stacked gate/up bank). No route crosses to the
//! host, so a whole chunk or pass records as one plan forward.
//!
//! Arithmetic: activations stay F32 between ops and the backend's BF16
//! matrix products round their inputs to BF16, as a BF16 runtime (vLLM)
//! does. Routing ties at the eighth expert therefore resolve on F32 logits.
//! Outputs are qualified against vLLM by answers, not bits.
//!
//! This is DiffusionGemma's only text forward. The weights are
//! `diffusion_gemma.TextModel` (resident BF16 expert banks and compact BF16
//! projections on CUDA, banks mapped from the BF16 GGUF on Metal); this file
//! owns only the per-layer device expert scales.

const std = @import("std");
const ops = @import("../ops/ops.zig");
const CT = ops.CT;
const ComputeBackend = ops.ComputeBackend;
const model = @import("diffusion_gemma.zig");
const plan_mod = @import("../plan/root.zig");
const block_diffusion = @import("../pipelines/block_diffusion.zig");
const roundBf16Value = @import("antfly_tile").fexpr.roundBf16Value;

/// Whether `text` can run here: grouped attention, device routes and BF16
/// routed experts over resident banks (or, on Metal, banks mapped from the
/// file). A session refuses a model this returns false for.
pub fn supported(cb: *const ComputeBackend, text: *const model.TextModel) bool {
    if (cb.vtable.groupedAttention == null or cb.vtable.moeSelectRoutesTensor == null or cb.vtable.moeRoutedExperts == null) return false;
    for (text.layers) |layer| {
        if (layer.moe.gate_up.resident != null and layer.moe.down.resident != null) continue;
        // Metal streams the banks from the file mapping in place.
        if (cb.kind() == .metal and streamable(layer.moe.gate_up) and streamable(layer.moe.down)) continue;
        return false;
    }
    return text.layers.len != 0;
}

fn streamable(bank: anytype) bool {
    return bank.mapping != null and bank.dtype == .known and bank.dtype.known == .BF16;
}

/// One layer's expert banks as packed-expert views of the model's file
/// mapping (Metal): the gate rows, the up rows (a row offset into the same
/// stacked bank) and the down bank. The device reads them in place.
const StreamedBanks = struct {
    gate: CT,
    up: CT,
    down: CT,

    fn init(cb: *const ComputeBackend, allocator: std.mem.Allocator, moe: model.RoutedExperts) !StreamedBanks {
        if (comptime !@import("build_options").enable_metal) return error.UnsupportedBackendOp;
        const inner: u32 = moe.down.columns;
        const gate = try view(cb, allocator, moe.gate_up, moe.experts, 0);
        errdefer cb.free(gate);
        const up = try view(cb, allocator, moe.gate_up, moe.experts, inner);
        errdefer cb.free(up);
        return .{ .gate = gate, .up = up, .down = try view(cb, allocator, moe.down, moe.experts, 0) };
    }

    fn view(cb: *const ComputeBackend, allocator: std.mem.Allocator, bank: anytype, experts: usize, row_offset: u32) !CT {
        const shape = try allocator.dupe(i64, &.{ @intCast(experts), bank.rows, bank.columns });
        return @import("../ops/metal_compute.zig").MetalCompute.takePackedExpertStorage(cb, .{
            .tensor_type = bank.dtype,
            .raw_bytes = bank.bytes,
            .shape = shape,
            .raw_owned = false,
            .raw_mmap_backed = true,
            .raw_mmap_source_bytes = bank.mapping,
            .packed_expert = .{ .expert_index = 0, .expert_count = @intCast(experts), .expert_axis = 0, .row_offset = row_offset },
            .allocator = allocator,
        });
    }

    fn deinit(self: StreamedBanks, cb: *const ComputeBackend) void {
        cb.free(self.down);
        cb.free(self.up);
        cb.free(self.gate);
    }
};

/// One layer's retained keys and values, token-major `[kept, kv_heads *
/// dim]` each, the last `window - 1` rows on sliding layers: the F16
/// attention operands where the backend keeps them
/// (`groupedAttentionRetainF16`; every refinement pass reads them in
/// place), else F32 rows.
pub const LayerCache = struct {
    key: ?CT = null,
    value: ?CT = null,
    key16: ?CT = null,
    value16: ?CT = null,
    kept: usize = 0,

    pub fn deinit(self: *LayerCache, cb: *const ComputeBackend) void {
        if (self.key) |t| cb.free(t);
        if (self.value) |t| cb.free(t);
        if (self.key16) |t| cb.free(t);
        if (self.value16) |t| cb.free(t);
        self.* = .{};
    }
};

/// A request's encoded prefix: every layer's retained keys and values and
/// the number of positions encoded.
pub const Cache = struct {
    layers: []LayerCache,
    positions: usize = 0,

    pub fn init(allocator: std.mem.Allocator, layers: usize) !Cache {
        const entries = try allocator.alloc(LayerCache, layers);
        @memset(entries, .{});
        return .{ .layers = entries };
    }

    pub fn deinit(self: *Cache, allocator: std.mem.Allocator, cb: *const ComputeBackend) void {
        for (self.layers) |*entry| entry.deinit(cb);
        allocator.free(self.layers);
        self.* = undefined;
    }
};

/// Projected media rows a prompt carries: `rows` `[count, hidden]` F32
/// written over the embeddings at prompt positions `starts[i] ..
/// starts[i] + counts[i]`; each such span sees itself both ways.
pub const Media = struct {
    rows: CT,
    starts: []const usize,
    counts: []const usize,
};

pub const Planned = struct {
    allocator: std.mem.Allocator,
    /// The wrapped backend: weights, caches and results live here.
    cb: ComputeBackend,
    plan: *plan_mod.PlanCompute,
    text: *const model.TextModel,
    /// Per-layer expert output scales `[experts]` F32.
    expert_scales: []CT,
    /// Per-layer streamed bank views where the banks are not resident (Metal).
    streamed: ?[]StreamedBanks = null,
    /// Prompt rows per planned forward.
    chunk_rows: usize,
    /// The largest live activation bytes the plan's memory planner measured
    /// for each phase (`phase_peaks`), from recorded forwards.
    measured: [phase_count]u64 = @splat(0),

    pub fn create(allocator: std.mem.Allocator, cb: ComputeBackend, text: *const model.TextModel) !*Planned {
        const self = try allocator.create(Planned);
        errdefer allocator.destroy(self);
        const scales = try allocator.alloc(CT, text.layers.len);
        errdefer allocator.free(scales);
        var made: usize = 0;
        errdefer for (scales[0..made]) |t| cb.free(t);
        for (text.layers, scales) |layer, *scale| {
            scale.* = try cb.ensureDeviceResidentOwned(try cb.fromFloat32Shape(layer.ffn.expert_scales, &.{@intCast(layer.ffn.expert_scales.len)}));
            made += 1;
        }
        var streamed: ?[]StreamedBanks = null;
        errdefer if (streamed) |banks| {
            for (banks) |b| b.deinit(&cb);
            allocator.free(banks);
        };
        if (text.layers.len != 0 and text.layers[0].moe.gate_up.resident == null) {
            const banks = try allocator.alloc(StreamedBanks, text.layers.len);
            var built: usize = 0;
            errdefer {
                for (banks[0..built]) |b| b.deinit(&cb);
                allocator.free(banks);
            }
            for (text.layers, banks) |layer, *bank| {
                bank.* = try StreamedBanks.init(&cb, allocator, layer.moe);
                built += 1;
            }
            streamed = banks;
        }
        var options = plan_mod.optionsFor(&cb);
        options.adopt_foreign = true;
        // Prompt shapes rarely repeat: a key's first forward records the
        // plan and its planned memory together, so the second replays.
        options.assume_optional_answers = true;
        self.* = .{
            .streamed = streamed,
            .allocator = allocator,
            .cb = cb,
            .plan = try plan_mod.PlanCompute.create(allocator, cb, options),
            .text = text,
            .expert_scales = scales,
            .chunk_rows = model.TextModel.prompt_chunk_rows,
        };
        return self;
    }

    pub fn destroy(self: *Planned) void {
        if (plan_mod.stats_requested()) plan_mod.logStats(self.plan);
        self.plan.destroy();
        for (self.expert_scales) |t| self.cb.free(t);
        self.allocator.free(self.expert_scales);
        if (self.streamed) |banks| {
            for (banks) |b| b.deinit(&self.cb);
            self.allocator.free(banks);
        }
        self.allocator.destroy(self);
    }

    pub const Phase = enum(u8) { prefill, encode, refine, tower };
    const phase_count = @typeInfo(Phase).@"enum".field_names.len;

    /// Note what the plan's memory planner measured for the forward that
    /// just ended (unguided forwards record their lifetimes).
    fn notePeak(self: *Planned, plan: *const plan_mod.PlanCompute, phase: Phase, guided_before: u64) void {
        // A guided forward replays a recording and measures nothing new.
        if (plan.stats.guided_forwards != guided_before) return;
        const slot = &self.measured[@backingInt(phase)];
        slot.* = @max(slot.*, plan.stats.peak_live_bytes);
    }

    /// A phase's live activation bytes: the plan's measured peak for the
    /// phase when larger than the bound below, which follows the forward's
    /// own tensors (F32 rows; F16 key/value copies the attention reads; the
    /// routed experts' per-route rows; the canvas logits).
    pub fn phaseWorkspace(self: *const Planned, phase: Phase, rows: usize, prefix: usize, tower_bytes: usize) u64 {
        const cfg = self.text.cfg;
        const width: u64 = cfg.hidden_size;
        var q_width: u64 = 0;
        var kv_width: u64 = 0;
        for (self.text.layers) |layer| {
            q_width = @max(q_width, layer.attention.heads * layer.attention.dim);
            kv_width = @max(kv_width, layer.attention.kv_heads * layer.attention.dim);
        }
        const inner: u64 = if (self.text.layers.len != 0) self.text.layers[0].moe.down.columns else 0;
        const shared: u64 = if (self.text.layers.len != 0) self.text.layers[0].ffn.intermediate else 0;
        const r: u64 = rows;
        const keys: u64 = @as(u64, prefix) + r;
        const routes = r * cfg.num_experts_per_tok;
        const kept_bytes: u64 = self.retainedElementBytes();
        const layer_bytes = r * (6 * width + q_width + 3 * kv_width + 2 * shared) * 4 +
            keys * kv_width * 2 * 2 + // F16 key and value rows
            routes * (3 * inner + width) * 4 + routes * 8 + // per-route rows, ids and weights
            keys * kv_width * kept_bytes * 2; // the new retained keys and values
        const logits: u64 = if (phase == .refine) 3 * r * cfg.vocab_size * 4 else 0;
        const bound = switch (phase) {
            .tower => tower_bytes,
            else => layer_bytes + logits,
        };
        return @max(bound, self.measured[@backingInt(phase)]);
    }

    /// Bytes a retained key or value element takes: F16 where the backend
    /// keeps the attention's F16 rows (`groupedAttentionRetainF16`), else F32.
    fn retainedElementBytes(self: *const Planned) u64 {
        return if (self.cb.vtable.groupedAttentionRetainF16 != null) 2 else 4;
    }

    /// The request's admission from the phases' workspace: the encoded
    /// prefix's keys and values (both, on every layer, the last
    /// `window - 1` rows on sliding layers) and, as scratch, the largest
    /// phase. Phases run one after another, so the tower's workspace is
    /// charged against the text phases', not added to them.
    pub fn estimate(self: *const Planned, prompt_tokens: usize, aligned_output: usize, media: bool, tower_bytes: usize) !@import("../runtime/tier/memory.zig").Estimate {
        const cfg = self.text.cfg;
        const context = try std.math.add(usize, prompt_tokens, aligned_output);
        const chunk = if (media) @max(prompt_tokens, block_diffusion.canvas_length) else @min(@max(prompt_tokens, block_diffusion.canvas_length), self.chunk_rows);
        var kv: u64 = 0;
        var window_prefix: usize = context;
        for (self.text.layers) |layer| {
            const att = layer.attention;
            const kept: u64 = if (att.sliding_window != 0) @min(context, att.sliding_window - 1) else context;
            if (att.sliding_window != 0) window_prefix = @min(window_prefix, att.sliding_window - 1);
            kv += kept * att.kv_heads * att.dim * self.retainedElementBytes() * 2;
        }
        const prefill = self.phaseWorkspace(.prefill, chunk, if (prompt_tokens > chunk) prompt_tokens - chunk else 0, 0);
        const refinement = self.phaseWorkspace(.refine, block_diffusion.canvas_length, context, 0);
        const block_encode = self.phaseWorkspace(.encode, block_diffusion.canvas_length, context, 0);
        const tower = if (media) self.phaseWorkspace(.tower, 0, 0, tower_bytes) else 0;
        const scratch = @max(@max(prefill, refinement), @max(block_encode, tower));
        return .{
            .prompt_tokens = prompt_tokens,
            .retained_tokens = context,
            .kv_tier = .backend,
            .kv_bytes = std.math.cast(usize, kv) orelse return error.ResourceLimitExceeded,
            .scratch_tier = .backend,
            .scratch_bytes = std.math.cast(usize, scratch) orelse return error.ResourceLimitExceeded,
            // The sampler's host rows of one canvas.
            .host_metadata_bytes = block_diffusion.canvas_length * cfg.vocab_size * 4,
        };
    }

    /// Encode prompt or committed rows at the cache's positions, in planned
    /// chunks, and extend the cache. The cache changes only when every chunk
    /// succeeds. `media` (a prompt's first rows only) replaces embedding rows
    /// and makes its spans visible both ways.
    pub fn encode(self: *Planned, ids: []const i64, cache: *Cache, media: ?Media) !void {
        if (ids.len == 0 or cache.layers.len != self.text.layers.len) return error.InvalidShape;
        if (media != null and cache.positions != 0) return error.InvalidShape;
        var next = try Cache.init(self.allocator, cache.layers.len);
        defer next.deinit(self.allocator, &self.cb);
        next.positions = cache.positions;
        // Borrow the committed prefix for the first chunk; later chunks read
        // `next`'s own tensors.
        var borrowed = true;
        for (cache.layers, next.layers) |entry, *pending| pending.* = entry;
        defer if (borrowed) for (next.layers) |*pending| {
            pending.* = .{};
        };
        // Media prompts run as one chunk so every span sits in it.
        const chunk = if (media != null) ids.len else @max(self.chunk_rows, 1);
        var first: usize = 0;
        while (first < ids.len) : (first += chunk) {
            const rows = ids[first..@min(ids.len, first + chunk)];
            var fresh = try self.encodeChunk(rows, &next, media);
            errdefer fresh.deinit(self.allocator, &self.cb);
            if (!borrowed) for (next.layers) |*pending| pending.deinit(&self.cb);
            borrowed = false;
            for (next.layers, fresh.layers) |*pending, *made| {
                pending.* = made.*;
                made.* = .{};
            }
            next.positions = fresh.positions;
            fresh.deinit(self.allocator, &self.cb);
        }
        for (cache.layers) |*entry| entry.deinit(&self.cb);
        std.mem.swap([]LayerCache, &cache.layers, &next.layers);
        cache.positions = next.positions;
    }

    /// One planned forward over `ids` at `prior.positions`; returns the new
    /// retained caches (detached), leaving `prior` untouched.
    /// Prompt chunks run at a multiple of this many rows: rows past the
    /// prompt follow it (a causal row never sees them) and are cut from the
    /// retained keys and values, so every prompt of a bucket replays one
    /// recording, its planned memory and its graphs instead of recording its
    /// own.
    pub const row_bucket: usize = 256;

    fn encodeChunk(self: *Planned, ids: []const i64, prior: *const Cache, media: ?Media) !Cache {
        const plan = self.plan;
        const rows = std.mem.alignForward(usize, ids.len, row_bucket);
        const padded = try self.allocator.alloc(i64, rows);
        defer self.allocator.free(padded);
        @memcpy(padded[0..ids.len], ids);
        @memset(padded[ids.len..], 0);
        var attempt: usize = 0;
        while (true) : (attempt += 1) {
            const guided_before = plan.stats.guided_forwards;
            // A text chunk's token ids enter by their length, so its
            // recording guides every chunk of its shape, whatever its
            // tokens. Media spans are call operands, so a media chunk keys
            // on its values as before.
            const encode_key = plan_mod.key("diffusiongemma-encode", &.{ rows, prior.positions, @intFromBool(media != null) });
            if (media == null) plan.beginDynamic(encode_key, &.{}) else plan.begin(encode_key);
            var forward = plan.backend();
            var made = try Cache.init(self.allocator, prior.layers.len);
            const failure: anyerror = blk: {
                self.encodeForward(&forward, padded, ids.len, prior, &made, media) catch |err| break :blk err;
                plan.end() catch |err| break :blk err;
                self.notePeak(plan, if (ids.len == block_diffusion.canvas_length and prior.positions != 0 and media == null) .encode else .prefill, guided_before);
                made.positions = prior.positions + ids.len;
                return made;
            };
            made.deinit(self.allocator, &self.cb);
            plan.abandon();
            if (plan.takeFrameDeclined() and attempt < plan_mod.max_frame_retries) continue;
            if (failure == error.PlanDiverged and attempt == 0) continue;
            return failure;
        }
    }

    /// `ids` holds the chunk's `real` rows, then padding.
    fn encodeForward(self: *Planned, f: *const ComputeBackend, ids: []const i64, real: usize, prior: *const Cache, made: *Cache, media: ?Media) !void {
        const text = self.text;
        var hidden = try embed(f, text, ids);
        defer f.free(hidden);
        var spans_buf: [64][2]u32 = undefined;
        var spans: []const [2]u32 = &.{};
        if (media) |m| {
            if (m.starts.len != m.counts.len or m.starts.len > spans_buf.len) return error.InvalidShape;
            const injected = try injectMedia(f, self.allocator, hidden, ids.len, text.cfg.hidden_size, m);
            f.free(hidden);
            hidden = injected;
            for (m.starts, m.counts, 0..) |start, count, i| spans_buf[i] = .{ @intCast(start), @intCast(start + count) };
            spans = spans_buf[0..m.starts.len];
        }
        // The retained keys and values stay plan tensors until the forward
        // is recorded, then leave the plan together.
        const pending = try self.allocator.alloc([4]?CT, text.layers.len);
        defer self.allocator.free(pending);
        @memset(pending, .{ null, null, null, null });
        defer for (pending) |pair| for (pair) |maybe| if (maybe) |t| f.free(t);
        for (text.layers, prior.layers, made.layers, pending, 0..) |layer, entry, *out, *pair, i| {
            // The retained prefix is a new tensor every chunk and request:
            // named by its layer, every chunk of a shape reads the same, so
            // one recording guides them all.
            const adopted = try self.adoptPrefix(entry, i);
            defer self.freeAdopted(f, entry, adopted);
            const result = try self.layerForward(f, layer, i, hidden, ids.len, real, prior.positions, adopted, .encoder, spans, i + 1 < text.layers.len);
            f.free(hidden);
            hidden = result.hidden;
            pair.* = if (result.f16) .{ null, null, result.key, result.value } else .{ result.key, result.value, null, null };
            out.kept = result.kept;
        }
        for (made.layers, pending) |*out, *pair| {
            if (pair[0] != null and pair[1] != null) {
                out.key = try self.plan.detach(pair[0].?);
                pair[0] = null;
                out.value = try self.plan.detach(pair[1].?);
                pair[1] = null;
            }
            if (pair[2] != null and pair[3] != null) {
                out.key16 = try self.plan.detach(pair[2].?);
                pair[2] = null;
                out.value16 = try self.plan.detach(pair[3].?);
                pair[3] = null;
            }
        }
    }

    /// One refinement pass over a canvas: logits `[canvas, vocab]` F32 on the
    /// wrapped backend (the caller frees them). `soft` is the prior pass's
    /// sampler output, its processed logits widened from BF16
    /// (`[canvas, vocab]` F32), or null; the pass projects it
    /// (`projectSoftSignal`).
    const soft_role: u64 = 0x6467_736f_6674; // "dgsoft"

    fn prefixRole(layer: usize, plane: u64) u64 {
        return 0x6467_7072_0000_0000 | (@as(u64, layer) << 2) | plane; // "dgpr"
    }

    /// The retained prefix of layer `index` adopted by role: it is a new
    /// tensor every chunk, block and request, so named by its layer every
    /// forward of a shape reads the same and one recording guides them all.
    fn adoptPrefix(self: *Planned, entry: LayerCache, index: usize) !LayerCache {
        var adopted = entry;
        adopted.key = null;
        adopted.value = null;
        adopted.key16 = null;
        adopted.value16 = null;
        const backend = self.plan.backend();
        errdefer self.freeAdopted(&backend, entry, adopted);
        if (entry.key) |t| adopted.key = try self.plan.adoptAs(t, prefixRole(index, 0));
        if (entry.value) |t| adopted.value = try self.plan.adoptAs(t, prefixRole(index, 1));
        if (entry.key16) |t| adopted.key16 = try self.plan.adoptAs(t, prefixRole(index, 2));
        if (entry.value16) |t| adopted.value16 = try self.plan.adoptAs(t, prefixRole(index, 3));
        return adopted;
    }

    fn freeAdopted(_: *Planned, f: *const ComputeBackend, entry: LayerCache, adopted: LayerCache) void {
        _ = entry;
        inline for (.{ "key", "value", "key16", "value16" }) |name| if (@field(adopted, name)) |t| f.free(t);
    }

    pub fn refine(self: *Planned, ids: []const i64, cache: *const Cache, soft: ?CT) !CT {
        return self.refineLogits(ids, cache, soft, true);
    }

    /// A pass's logits before the final softcap, for a sampler that caps
    /// each logit as it reads it (`sampleCategoricalEntropyRowsCapped` with
    /// `cfg.final_logit_softcapping`): the capped logits are never written.
    pub fn refineUncapped(self: *Planned, ids: []const i64, cache: *const Cache, soft: ?CT) !CT {
        return self.refineLogits(ids, cache, soft, false);
    }

    fn refineLogits(self: *Planned, ids: []const i64, cache: *const Cache, soft: ?CT, capped: bool) !CT {
        if (ids.len != block_diffusion.canvas_length or cache.positions == 0 or cache.layers.len != self.text.layers.len) return error.InvalidShape;
        const plan = self.plan;
        var attempt: usize = 0;
        while (true) : (attempt += 1) {
            const guided_before = plan.stats.guided_forwards;
            // The canvas changes every pass: its ids enter by their length.
            plan.beginDynamic(plan_mod.key("diffusiongemma-refine", &.{ ids.len, cache.positions, @intFromBool(soft != null), @intFromBool(capped) }), &.{});
            var forward = plan.backend();
            const failure: anyerror = blk: {
                // The previous pass's processed logits are a new tensor
                // every pass: named by their role, every pass of a block reads
                // the same and the first pass's plan guides the rest.
                const signal = if (soft) |tensor| plan.adoptAs(tensor, soft_role) catch |err| break :blk err else null;
                defer if (signal) |wrap| forward.free(wrap);
                const logits = self.refineForward(&forward, ids, cache, signal, capped) catch |err| break :blk err;
                const raw = plan.detach(logits) catch |err| {
                    forward.free(logits);
                    break :blk err;
                };
                plan.end() catch |err| {
                    self.cb.free(raw);
                    break :blk err;
                };
                self.notePeak(plan, .refine, guided_before);
                return raw;
            };
            plan.abandon();
            if (plan.takeFrameDeclined() and attempt < plan_mod.max_frame_retries) continue;
            if (failure == error.PlanDiverged and attempt == 0) continue;
            return failure;
        }
    }

    fn refineForward(self: *Planned, f: *const ComputeBackend, ids: []const i64, cache: *const Cache, soft: ?CT, apply_cap: bool) !CT {
        const text = self.text;
        const rows = ids.len;
        const embeddings = try embed(f, text, ids);
        defer f.free(embeddings);
        const projected = if (soft) |scores| try projectSoftSignal(f, text, scores, rows) else null;
        defer if (projected) |value| f.free(value);
        var hidden = try roundBf16(f, try selfConditioning(f, text, embeddings, projected, rows));
        defer f.free(hidden);
        for (text.layers, cache.layers, 0..) |layer, entry, i| {
            if (entry.kept == 0 or (entry.key == null and entry.key16 == null)) return error.InvalidCheckpoint;
            // Named by layer, as the prompt chunks name it: every request's
            // passes at one position read the same.
            const adopted = try self.adoptPrefix(entry, i);
            defer self.freeAdopted(f, entry, adopted);
            const result = try self.layerForward(f, layer, i, hidden, rows, rows, cache.positions, adopted, .decoder, &.{}, true);
            f.free(hidden);
            hidden = result.hidden;
        }
        const normed = (try f.rmsNormProjectionInput(hidden, text.final_norm, text.cfg.hidden_size, text.cfg.norm_eps)) orelse try f.rmsNorm(hidden, text.final_norm, text.cfg.hidden_size, text.cfg.norm_eps);
        defer f.free(normed);
        const logits = try f.linearNoBias(normed, text.embedding, rows, text.cfg.hidden_size, text.cfg.vocab_size);
        if (!apply_cap) return logits;
        const cap = text.cfg.final_logit_softcapping;
        // The logits as a BF16 runtime publishes them, capped in one pass;
        // a backend without the op rounds, then scales, tanhs and scales.
        if (try f.logitSoftcap(&.{ .input = logits, .cap = cap, .bf16_input = true })) |capped| {
            f.free(logits);
            return capped;
        }
        const rounded = try roundBf16(f, logits);
        const down = down: {
            defer f.free(rounded);
            break :down try scaled(f, rounded, 1.0 / cap);
        };
        const capped = capped: {
            defer f.free(down);
            break :capped try f.tanh_act(down);
        };
        defer f.free(capped);
        return scaled(f, capped, cap);
    }

    /// `key` and `value` are F16 rows with `f16`, else F32.
    const LayerResult = struct { hidden: CT, key: CT, value: CT, kept: usize, f16: bool = false };

    /// One decoder layer. The encoder side attends causally over the
    /// retained prefix and the new rows and returns the new retained
    /// keys and values (in the result; the caller detaches them); the
    /// decoder side (a canvas) sees every prefix and canvas key and returns
    /// only the hidden rows.
    fn layerForward(self: *Planned, f: *const ComputeBackend, layer: model.Layer, index: usize, input: CT, rows: usize, real: usize, position: usize, prefix: LayerCache, side: model.LayerFeedForward.Side, spans: []const [2]u32, need_hidden: bool) !LayerResult {
        const att = layer.attention;
        const ffn = layer.ffn;
        const width = ffn.width;
        const eps = ffn.epsilon;
        const q_width = att.heads * att.dim;
        const kv_width = att.kv_heads * att.dim;

        // Q, K and V read the norm's BF16 roundings where the backend keeps
        // them beside it (one kernel instead of a norm and three casts).
        const normed = (try f.rmsNormProjectionInput(input, layer.input_norm, width, eps)) orelse try f.rmsNorm(input, layer.input_norm, width, eps);
        defer f.free(normed);
        const q_raw = try f.linearNoBias(normed, att.q, rows, width, q_width);
        defer f.free(q_raw);
        const k_raw = try f.linearNoBias(normed, att.k, rows, width, kv_width);
        defer f.free(k_raw);
        const v_raw = if (att.v) |w| try f.linearNoBias(normed, w, rows, width, kv_width) else k_raw;
        defer if (att.v != null) f.free(v_raw);
        const query = try headNormRope(f, q_raw, att.q_norm, rows, q_width, att, position);
        defer f.free(query);
        const key = try headNormRope(f, k_raw, att.k_norm, rows, kv_width, att, position);
        var key_owned = true;
        defer if (key_owned) f.free(key);
        const v_lanes = try f.primReshape(v_raw, &.{ @intCast(rows * att.kv_heads), att.dim });
        defer f.free(v_lanes);
        const v_normed = try need(try f.rmsNormBare(v_lanes, att.dim, att.epsilon), "rmsNormBare");
        defer f.free(v_normed);
        const value = try f.primReshape(v_normed, &.{ @intCast(rows), @intCast(kv_width) });
        var value_owned = true;
        defer if (value_owned) f.free(value);

        var keys: [2]CT = undefined;
        var values: [2]CT = undefined;
        var segments: usize = 0;
        if (prefix.key16) |k| {
            // The F16 operands the encode kept: read in place.
            keys[0] = k;
            values[0] = prefix.value16.?;
            segments = 1;
        } else if (prefix.key) |k| {
            keys[0] = k;
            values[0] = prefix.value.?;
            segments = 1;
        }
        keys[segments] = key;
        values[segments] = value;
        segments += 1;
        const encoder = side == .encoder;
        // Span positions are prompt rows; the keys start `kept` rows earlier.
        var shifted_buf: [64][2]u32 = undefined;
        const shifted = shifted_buf[0..spans.len];
        for (spans, shifted) |span, *out| out.* = .{ span[0] + @as(u32, @intCast(prefix.kept)), span[1] + @as(u32, @intCast(prefix.kept)) };
        const mixed = try need(try f.groupedAttention(&.{
            .query = query,
            .keys = keys[0..segments],
            .values = values[0..segments],
            .rows = rows,
            .heads = att.heads,
            .kv_heads = att.kv_heads,
            .dim = att.dim,
            .causal = encoder,
            .window = if (encoder) att.sliding_window else 0,
            .spans = if (encoder) shifted else &.{},
        }), "groupedAttention");
        defer f.free(mixed);
        const projected = try f.linearNoBias(mixed, att.output, rows, q_width, width);
        defer f.free(projected);
        const residual = (try f.rmsNormAddTensor(projected, ffn.attention_norm, input, width, eps)) orelse fallback: {
            const n = try f.rmsNorm(projected, ffn.attention_norm, width, eps);
            defer f.free(n);
            break :fallback try f.residualAdd(input, n);
        };
        defer f.free(residual);

        // The last encoder layer's output feeds nothing: only its keys and
        // values are kept.
        const hidden = if (!need_hidden) try f.primReshape(residual, &.{ @intCast(rows), @intCast(width) }) else try self.feedForward(f, layer, index, residual, rows, side);
        if (side != .encoder) return .{ .hidden = hidden, .key = undefined, .value = undefined, .kept = 0 };
        errdefer f.free(hidden);
        return self.retain(f, att, prefix, rows, real, hidden, key, value, &key_owned, &value_owned);
    }

    fn feedForward(self: *Planned, f: *const ComputeBackend, layer: model.Layer, index: usize, residual: CT, rows: usize, side: model.LayerFeedForward.Side) !CT {
        const ffn = layer.ffn;
        const width = ffn.width;
        const eps = ffn.epsilon;
        const encoder = side == .encoder;
        // The shared branch's, the experts' and the router's norms of one
        // residual row share its denominator: one kernel where the backend
        // has it, each output the separate norm's bits, with the router's
        // 1/sqrt(width) and the BF16 copies the shared branch's and the
        // router's projections read where it can.
        const same_eps = ffn.epsilon == layer.moe.epsilon;
        const projected = if (same_eps) try f.rmsNormTripleProjection(&.{
            .input = residual,
            .weights = .{ ffn.pre_norm, layer.moe.pre_norm, ffn.router_scale },
            .dim = width,
            .eps = eps,
            .third_scale = routerFactor(width),
            .projection_input = .{ true, false, true },
        }) else null;
        const triple = if (projected == null and same_eps) try f.rmsNormTriple(residual, ffn.pre_norm, layer.moe.pre_norm, ffn.router_scale, width, eps) else null;
        defer for ([_]?ops.RmsNormTripleResult{ projected, triple }) |maybe| if (maybe) |t| {
            f.free(t.first);
            f.free(t.second);
            f.free(t.third);
        };
        const normed: Normed = if (projected) |t| .{ .shared = t.first, .experts = t.second, .router_input = t.third } else if (triple) |t| .{ .shared = t.first, .experts = t.second, .router = t.third } else .{};
        const mixed = try self.routedBranch(f, layer, index, residual, rows, normed);
        defer f.free(mixed);
        const dense = try sharedBranch(f, ffn, residual, rows, normed.shared);
        defer f.free(dense);
        const scale = if (encoder) ffn.encoder_scale else ffn.decoder_scale;
        // The branches' post norms, their sum, its norm added to the
        // residual, the layer scale and the BF16 residual stream as one row
        // pass where the backend has it, with the chain's roundings.
        if (ffn.epsilon == layer.moe.epsilon) if (try f.parallelFfnPostResidual(&.{
            .shared = dense,
            .shared_weight = ffn.shared_post_norm,
            .routed = mixed,
            .routed_weight = layer.moe.post_norm,
            .combined_weight = ffn.post_norm,
            .residual = residual,
            .dim = width,
            .eps = eps,
            .output_scale = scale,
            .round_bf16 = true,
        })) |hidden| return hidden;
        const routed = try f.rmsNorm(mixed, layer.moe.post_norm, width, layer.moe.epsilon);
        defer f.free(routed);
        const shared = try f.rmsNorm(dense, ffn.shared_post_norm, width, eps);
        defer f.free(shared);
        const branches = try f.add(shared, routed);
        defer f.free(branches);
        const hidden = (try f.rmsNormAddOutputScaleTensor(branches, ffn.post_norm, residual, scale, width, eps)) orelse fallback: {
            const n = try f.rmsNorm(branches, ffn.post_norm, width, eps);
            defer f.free(n);
            const sum = try f.residualAdd(residual, n);
            defer f.free(sum);
            break :fallback try f.residualScale(sum, scale);
        };
        return roundBf16(f, hidden);
    }

    fn retain(_: *Planned, f: *const ComputeBackend, att: model.DecoderAttentionWeights, prefix: LayerCache, padded_rows: usize, rows: usize, hidden: CT, padded_key: CT, padded_value: CT, key_owned: *bool, value_owned: *bool) !LayerResult {
        const kv_width = att.kv_heads * att.dim;
        // Padding rows (a bucketed prompt chunk) leave the retained rows.
        var cut: [2]?CT = .{ null, null };
        defer for (cut) |maybe| if (maybe) |t| f.free(t);
        // The new retained prefix: the old rows then these, cut to the
        // window's last `window - 1` on sliding layers.
        const total = prefix.kept + rows;
        const keep = if (att.sliding_window != 0) @min(total, att.sliding_window - 1) else total;
        // As the F16 rows attention reads, where the backend keeps them: no
        // F32 copy of the cache is retained.
        if (prefix.key == null) f16: {
            var request: ops.GroupedAttentionRetainF16Request = .{ .prefix = prefix.key16, .prefix_rows = if (prefix.key16 != null) prefix.kept else 0, .rows = padded_key, .real = rows, .width = kv_width, .keep = keep };
            const key16 = (try f.groupedAttentionRetainF16(&request)) orelse break :f16;
            errdefer f.free(key16);
            request.prefix = prefix.value16;
            request.rows = padded_value;
            const value16 = (try f.groupedAttentionRetainF16(&request)) orelse return error.UnsupportedBackendOp;
            f.free(padded_key);
            key_owned.* = false;
            f.free(padded_value);
            value_owned.* = false;
            return .{ .hidden = hidden, .key = key16, .value = value16, .kept = keep, .f16 = true };
        }
        if (rows != padded_rows) {
            const shape = [2]i64{ @intCast(padded_rows), @intCast(kv_width) };
            for ([_]CT{ padded_key, padded_value }, &cut) |source, *out|
                out.* = try f.primSlice(source, &.{ 0, 0 }, &.{ @intCast(rows), @intCast(kv_width) }, &.{ 1, 1 }, &shape);
        }
        const key = cut[0] orelse padded_key;
        const value = cut[1] orelse padded_value;
        var retained: [2]CT = undefined;
        var made: usize = 0;
        errdefer for (retained[0..made]) |t| f.free(t);
        for ([_]?CT{ prefix.key, prefix.value }, [_]CT{ key, value }) |old, new| {
            const joined = if (old) |o|
                try f.primConcatPrim(o, new, 0, &.{ @intCast(prefix.kept), @intCast(kv_width) }, &.{ @intCast(rows), @intCast(kv_width) })
            else
                new;
            if (keep == total) {
                retained[made] = if (old == null) try f.primReshape(new, &.{ @intCast(rows), @intCast(kv_width) }) else joined;
            } else {
                defer if (old != null) f.free(joined);
                const shape = [2]i64{ @intCast(total), @intCast(kv_width) };
                retained[made] = try f.primSlice(joined, &.{ @intCast(total - keep), 0 }, &shape, &.{ 1, 1 }, &shape);
            }
            made += 1;
        }
        f.free(padded_key);
        key_owned.* = false;
        f.free(padded_value);
        value_owned.* = false;
        return .{ .hidden = hidden, .key = retained[0], .value = retained[1], .kept = keep };
    }

    /// A residual row's norms computed together (`rmsNormTriple`); null
    /// members are computed by the branch.
    const Normed = struct { shared: ?CT = null, experts: ?CT = null, router: ?CT = null, router_input: ?CT = null };

    fn routerFactor(width: usize) f32 {
        return 1.0 / @sqrt(@as(f32, @floatFromInt(width)));
    }

    /// The routed experts' sum, before their post norm.
    fn routedBranch(self: *Planned, f: *const ComputeBackend, layer: model.Layer, index: usize, residual: CT, rows: usize, normed: Normed) !CT {
        const ffn = layer.ffn;
        const moe = layer.moe;
        const width = ffn.width;
        // The bare norm times the router scale, as one weighted norm: each
        // value is (x * inverse RMS) * scale either way, so the bits are the
        // bare norm's product (a broadcast multiply took 0.94 s of a
        // 31,770-token prefill on CUDA).
        const router_input = normed.router_input orelse scaled_input: {
            const product = normed.router orelse try f.rmsNorm(residual, ffn.router_scale, width, ffn.epsilon);
            defer if (normed.router == null) f.free(product);
            break :scaled_input try scaled(f, product, routerFactor(width));
        };
        defer if (normed.router_input == null) f.free(router_input);
        // The router as a BF16 runtime computes it: BF16 operands, the
        // logits published as BF16 values (selection reads them rounded
        // anyway), through the vendor GEMM with its workspace. The
        // 128-column product took 150 us a layer on the workspace-free
        // cuBLASLt plan (13 us in vLLM).
        const logits = (try f.tryBf16SourceLinear(&.{
            .input = router_input,
            .weight = ffn.router_weight,
            .rows = rows,
            .width = width,
            .columns = ffn.experts,
            .cache_workspace = model.arithmetic.cacheCudaLinearWorkspace(),
        })) orelse try f.linearNoBias(router_input, ffn.router_weight, rows, width, ffn.experts);
        defer f.free(logits);
        // Scored as BF16 values, as a BF16 runtime's router publishes its
        // logits; a backend that cannot read them rounded selects over
        // rounded logits.
        var select: ops.MoeSelectRoutesTensorRequest = .{
            .layer_index = index,
            .router_logits = logits,
            .total = rows,
            .num_experts = ffn.experts,
            .top_k = ffn.top_k,
            .expert_scale = self.expert_scales[index],
            .bf16_logits = true,
        };
        const routes = (try f.moeSelectRoutesTensor(&select)) orelse fallback: {
            const rounded = try need(try f.tryRoundBf16F32(logits), "roundBf16F32");
            defer f.free(rounded);
            select.router_logits = rounded;
            select.bf16_logits = false;
            break :fallback try need(try f.moeSelectRoutesTensor(&select), "moeSelectRoutesTensor");
        };
        defer f.free(routes.ids);
        defer f.free(routes.weights);
        const normalized = normed.experts orelse try f.rmsNorm(residual, moe.pre_norm, width, moe.epsilon);
        defer if (normed.experts == null) f.free(normalized);
        const inner = moe.down.columns;
        // Resident banks (CUDA) read one stacked gate/up bank; streamed
        // banks (Metal) take a view of each half. The expert scale goes to
        // both route ops: a backend applies it once (CUDA in the selection,
        // Metal in the routed sum).
        const streamed = if (self.streamed) |banks| banks[index] else null;
        const mixed = try need(try f.moeRoutedExperts(&.{
            .layer_index = index,
            .input = normalized,
            .route_ids = routes.ids,
            .route_weights = routes.weights,
            .w1 = if (streamed) |b| b.gate else moe.gate_up.resident.?,
            .w3 = if (streamed) |b| b.up else moe.gate_up.resident.?,
            .w2 = if (streamed) |b| b.down else moe.down.resident.?,
            .expert_scale = self.expert_scales[index],
            .total = rows,
            .hidden_size = width,
            .inter_size = inner,
            .num_experts = ffn.experts,
            .top_k = ffn.top_k,
            .activation = .gelu_new,
            .packed_gate_up = streamed == null,
        }), "moeRoutedExperts");
        return mixed;
    }
};

/// `tensor` rounded to BF16 values (takes ownership): the residual stream a
/// BF16 runtime keeps between layers.
fn roundBf16(f: *const ComputeBackend, tensor: CT) !CT {
    defer f.free(tensor);
    return need(try f.tryRoundBf16F32(tensor), "roundBf16F32");
}

/// An optional op's result, or `error.UnsupportedBackendOp` naming the op
/// the backend declined.
fn need(value: anytype, comptime op: []const u8) !@typeInfo(@TypeOf(value)).optional.child {
    return value orelse {
        std.log.err("diffusiongemma planned forward: the backend declined {s}", .{op});
        return error.UnsupportedBackendOp;
    };
}

fn scaled(f: *const ComputeBackend, x: CT, factor: f32) !CT {
    if (try f.multiplyScalar(x, factor)) |value| return value;
    const scalar = try f.fromFloat32Shape(&.{factor}, &.{1});
    defer f.free(scalar);
    return f.multiply(x, scalar);
}

/// Per-head RMS norm, then rotary positions in Gemma 4's paired-halves
/// layout: one fused op where the backend has it, else the norm over head
/// lanes and `rope`.
fn headNormRope(f: *const ComputeBackend, input: CT, weight: CT, rows: usize, width: usize, att: model.DecoderAttentionWeights, position: usize) !CT {
    if (try f.rmsNormHeadsRope(input, weight, rows, width, att.dim, att.rotary_dim, att.epsilon, att.theta, 1, position, rows, false, 1)) |out| return out;
    const lanes = try f.primReshape(input, &.{ @intCast(rows * (width / att.dim)), att.dim });
    defer f.free(lanes);
    const normed = try f.rmsNorm(lanes, weight, att.dim, att.epsilon);
    defer f.free(normed);
    const flat = try f.primReshape(normed, &.{ @intCast(rows), @intCast(width) });
    defer f.free(flat);
    return f.rope(flat, rows, att.dim, att.rotary_dim, att.theta, 1, position, false);
}

/// Token embedding scaled by `sqrt(hidden)` (the checkpoint's BF16 factor).
pub fn embed(f: *const ComputeBackend, text: *const model.TextModel, ids: []const i64) !CT {
    if (ids.len == 0) return error.InvalidShape;
    for (ids) |id| if (id < 0 or id >= text.cfg.vocab_size) return error.InvalidTokenId;
    const raw = try f.embeddingLookup(text.embedding, ids, ids.len, text.cfg.hidden_size);
    defer f.free(raw);
    return scaled(f, raw, roundBf16Value(@sqrt(@as(f32, @floatFromInt(text.cfg.hidden_size)))));
}

/// Bias-free gated-GELU (tanh) MLP.
/// The gate and up projections share one staged input (`linearNoBiasPair`).
fn gatedGelu(f: *const ComputeBackend, input: CT, gate_w: CT, up_w: CT, down_w: CT, rows: usize, width: usize, inner: usize) !CT {
    const pair = try f.linearNoBiasPair(input, gate_w, up_w, rows, width, inner);
    const gate = pair.first;
    defer f.free(gate);
    const up = pair.second;
    defer f.free(up);
    // One pass where the backend fuses the activation with the product (the
    // same tanh GELU, then one multiply: the same bits on CUDA).
    const product = (try f.activationMultiply(gate, up, .gelu_new)) orelse product: {
        const activated = try f.geluNew(gate);
        defer f.free(activated);
        break :product try f.multiply(activated, up);
    };
    defer f.free(product);
    return f.linearNoBias(product, down_w, rows, inner, width);
}

/// Self-conditioning: the bare RMS norm of the embeddings, after adding a
/// gated-GELU MLP of the prior pass's signal when there is one.
fn selfConditioning(f: *const ComputeBackend, text: *const model.TextModel, embeddings: CT, soft: ?CT, rows: usize) !CT {
    const c = text.conditioning;
    const signal = soft orelse return need(try f.rmsNormBare(embeddings, c.width, c.epsilon), "rmsNormBare");
    const normalized = try f.rmsNorm(signal, c.pre_norm, c.width, c.epsilon);
    defer f.free(normalized);
    const projected = try gatedGelu(f, normalized, c.gate, c.up, c.down, rows, c.width, c.intermediate);
    defer f.free(projected);
    const combined = try f.add(embeddings, projected);
    defer f.free(combined);
    return need(try f.rmsNormBare(combined, c.width, c.epsilon), "rmsNormBare");
}

/// The previous pass's processed logits as the sampler published them
/// (`[rows, vocab]` F32 holding BF16 values) to the next canvas's soft
/// embeddings `[rows, hidden]`: a softmax over the vocabulary, the
/// probabilities times the tied `[vocab, hidden]` table in its source
/// layout (Transformers multiplies the whole BF16 canvas by it), scaled by
/// sqrt(hidden), each product published as BF16.
pub fn projectSoftSignal(f: *const ComputeBackend, text: *const model.TextModel, scores: CT, rows: usize) !CT {
    const width = text.cfg.hidden_size;
    const vocab = text.cfg.vocab_size;
    const probs = (try f.wideRowSoftmax(&.{ .input = scores, .width = vocab })) orelse try f.primSoftmax(scores, vocab);
    defer f.free(probs);
    const product = (try f.tryBf16SourceLinear(&.{
        .input = probs,
        .weight = text.embedding,
        .rows = rows,
        .width = vocab,
        .columns = width,
        .reference_weight_layout = .column_major,
        .cache_workspace = model.arithmetic.cacheCudaLinearWorkspace(),
    })) orelse product: {
        // Without BF16 source arithmetic: the same BF16 operands, an F32
        // contraction, then the BF16 publication.
        const rounded = try need(try f.tryRoundBf16F32(probs), "roundBf16F32");
        defer f.free(rounded);
        break :product try roundBf16(f, try f.primDotGeneral(rounded, text.embedding, &.{ @intCast(rows), vocab }, &.{ vocab, width }, &.{1}, &.{0}, &.{}, &.{}));
    };
    defer f.free(product);
    const factor = @import("antfly_tile").fexpr.roundBf16Value(@sqrt(@as(f32, @floatFromInt(width))));
    return roundBf16(f, try scaled(f, product, factor));
}

/// The shared gated-GELU branch, before its post norm.
fn sharedBranch(f: *const ComputeBackend, ffn: model.LayerFeedForward, residual: CT, rows: usize, prenormed: ?CT) !CT {
    const normalized = prenormed orelse try f.rmsNorm(residual, ffn.pre_norm, ffn.width, ffn.epsilon);
    defer if (prenormed == null) f.free(normalized);
    return gatedGelu(f, normalized, ffn.gate, ffn.up, ffn.down, rows, ffn.width, ffn.intermediate);
}

/// The embeddings with each media span's rows replaced by its projected
/// rows, as one gather: row `r` reads media row `m` when `r` is the `m`-th
/// media position, else its own embedding row.
fn injectMedia(f: *const ComputeBackend, allocator: std.mem.Allocator, embeddings: CT, rows: usize, width: usize, media: Media) !CT {
    var total: usize = 0;
    for (media.starts, media.counts) |start, count| {
        if (start + count > rows) return error.InvalidShape;
        total += count;
    }
    const joined = try f.primConcatPrim(embeddings, media.rows, 0, &.{ @intCast(rows), @intCast(width) }, &.{ @intCast(total), @intCast(width) });
    defer f.free(joined);
    const index = try allocator.alloc(i64, rows);
    defer allocator.free(index);
    for (index, 0..) |*slot, r| slot.* = @intCast(r);
    var next: usize = rows;
    for (media.starts, media.counts) |start, count| {
        for (start..start + count) |r| {
            index[r] = @intCast(next);
            next += 1;
        }
    }
    return f.embeddingLookup(joined, index, rows, width);
}

/// The soft-signal projection over a wrapped backend inside one plan
/// forward, freed of its plan handle, retried as `Planned.refine` retries.
fn plannedSoftSignal(plan: *plan_mod.PlanCompute, text: *const model.TextModel, scores: CT, rows: usize) !CT {
    var attempt: usize = 0;
    while (true) : (attempt += 1) {
        plan.begin(plan_mod.key("diffusiongemma-soft-signal-test", &.{rows}));
        const f = plan.backend();
        const failure: anyerror = blk: {
            const adopted = plan.adoptAs(scores, 0x7465_7374) catch |err| break :blk err;
            defer f.free(adopted);
            const value = projectSoftSignal(&f, text, adopted, rows) catch |err| break :blk err;
            const raw = plan.detach(value) catch |err| {
                f.free(value);
                break :blk err;
            };
            plan.end() catch |err| {
                plan.inner.free(raw);
                break :blk err;
            };
            return raw;
        };
        plan.abandon();
        if (plan.takeFrameDeclined() and attempt < plan_mod.max_frame_retries) continue;
        if (failure == error.PlanDiverged and attempt == 0) continue;
        return failure;
    }
}

fn expectSoftSignalPlanMatchesEager(cb: *const ComputeBackend, source_arithmetic: bool) !void {
    const allocator = std.testing.allocator;
    const rows = 4;
    const vocab = 8192;
    const width = 64;
    if (source_arithmetic) try @import("../ops/cuda/cuda_compute.zig").prepareBf16SourceOperations(cb);
    const table = try allocator.alloc(f32, vocab * width);
    defer allocator.free(table);
    for (table, 0..) |*v, i| v.* = roundBf16Value(@as(f32, @floatFromInt(@as(i32, @intCast((i * 7919) % 211)) - 105)) / 64);
    const scores_host = try allocator.alloc(f32, rows * vocab);
    defer allocator.free(scores_host);
    for (scores_host, 0..) |*v, i| v.* = roundBf16Value(@as(f32, @floatFromInt(@as(i32, @intCast((i * 104729) % 977)) - 488)) / 37);
    const embedding = try cb.fromFloat32Shape(table, &.{ vocab, width });
    defer cb.free(embedding);
    const scores = try cb.fromFloat32Shape(scores_host, &.{ rows, vocab });
    defer cb.free(scores);
    var text: model.TextModel = undefined;
    text.cfg = .{ .hidden_size = width, .vocab_size = vocab };
    text.embedding = embedding;
    const eager = try projectSoftSignal(cb, &text, scores, rows);
    defer cb.free(eager);
    const want = try cb.toFloat32(eager, allocator);
    defer allocator.free(want);
    // The model's weights enter as foreign tensors, as in `Planned`.
    var options = plan_mod.optionsFor(cb);
    options.adopt_foreign = true;
    options.assume_optional_answers = true;
    const plan = try plan_mod.PlanCompute.create(allocator, cb.*, options);
    defer plan.destroy();
    // The recording, then a guided replay.
    for (0..2) |_| {
        const planned = try plannedSoftSignal(plan, &text, scores, rows);
        defer cb.free(planned);
        const got = try cb.toFloat32(planned, allocator);
        defer allocator.free(got);
        try std.testing.expectEqualSlices(u32, std.mem.bytesAsSlice(u32, std.mem.sliceAsBytes(want)), std.mem.bytesAsSlice(u32, std.mem.sliceAsBytes(got)));
    }
}

test "DiffusionGemma soft-signal projection records in a CUDA plan and matches its eager call bit for bit" {
    try @import("built.zig").skipUnless(.diffusion_gemma);
    if (comptime !@import("build_options").enable_cuda) return error.SkipZigTest;
    const cuda = @import("../ops/cuda/cuda_compute.zig");
    for ([_]bool{ false, true }) |source_arithmetic| {
        var compute = cuda.CudaCompute.testing.init(std.testing.allocator) catch return error.SkipZigTest;
        defer compute.deinit();
        const cb = compute.computeBackend();
        try expectSoftSignalPlanMatchesEager(&cb, source_arithmetic);
    }
}

test "DiffusionGemma soft signal from the sampler's BF16 conditioning rows equals the F32 rows' bit for bit on CUDA" {
    try @import("built.zig").skipUnless(.diffusion_gemma);
    if (comptime !@import("build_options").enable_cuda) return error.SkipZigTest;
    const cuda = @import("../ops/cuda/cuda_compute.zig");
    const allocator = std.testing.allocator;
    var compute = cuda.CudaCompute.testing.init(allocator) catch return error.SkipZigTest;
    defer compute.deinit();
    const cb = compute.computeBackend();
    if (!cuda.supportsCategoricalEntropyRows(&cb)) return error.SkipZigTest;
    try cuda.prepareBf16SourceOperations(&cb);
    const rows = 4;
    const vocab = 8192;
    const width = 64;
    const table = try allocator.alloc(f32, vocab * width);
    defer allocator.free(table);
    for (table, 0..) |*v, i| v.* = roundBf16Value(@as(f32, @floatFromInt(@as(i32, @intCast((i * 7919) % 211)) - 105)) / 64);
    var prng = std.Random.DefaultPrng.init(7);
    const logits_host = try allocator.alloc(f32, rows * vocab);
    defer allocator.free(logits_host);
    for (logits_host) |*v| v.* = prng.random().floatNorm(f32) * 4;
    const embedding = try cb.fromFloat32Shape(table, &.{ vocab, width });
    defer cb.free(embedding);
    const logits = try cb.ensureDeviceResidentOwned(try cb.fromFloat32Shape(logits_host, &.{ rows, vocab }));
    defer cb.free(logits);
    var uniforms: [rows]f32 = .{ 0.1, 0.4, 0.7, 0.95 };
    var outcomes: [rows]cuda.CategoricalPosition = undefined;
    const temperature: f32 = 0.8;
    // The sampler's rows, BF16 storage; their values widened to F32 rows.
    const conditioning = try cuda.sampleCategoricalEntropyRows(&cb, logits, &uniforms, &outcomes, vocab, temperature);
    defer cb.free(conditioning);
    const widened = try cb.toFloat32(conditioning, allocator);
    defer allocator.free(widened);
    for (widened, logits_host) |got, logit| try std.testing.expectEqual(@as(u32, @bitCast(roundBf16Value(logit / temperature))), @as(u32, @bitCast(got)));
    const rows_f32 = try cb.ensureDeviceResidentOwned(try cb.fromFloat32Shape(widened, &.{ rows, vocab }));
    defer cb.free(rows_f32);
    var text: model.TextModel = undefined;
    text.cfg = .{ .hidden_size = width, .vocab_size = vocab };
    text.embedding = embedding;
    const from_f32 = try projectSoftSignal(&cb, &text, rows_f32, rows);
    defer cb.free(from_f32);
    const from_bf16 = try projectSoftSignal(&cb, &text, conditioning, rows);
    defer cb.free(from_bf16);
    const want = try cb.toFloat32(from_f32, allocator);
    defer allocator.free(want);
    const got = try cb.toFloat32(from_bf16, allocator);
    defer allocator.free(got);
    try std.testing.expectEqualSlices(u32, std.mem.bytesAsSlice(u32, std.mem.sliceAsBytes(want)), std.mem.bytesAsSlice(u32, std.mem.sliceAsBytes(got)));
}

test "DiffusionGemma router norm with its scale equals the bare norm times the scale bit for bit on CUDA" {
    try @import("built.zig").skipUnless(.diffusion_gemma);
    if (comptime !@import("build_options").enable_cuda) return error.SkipZigTest;
    const cuda = @import("../ops/cuda/cuda_compute.zig");
    const allocator = std.testing.allocator;
    var compute = cuda.CudaCompute.testing.init(allocator) catch return error.SkipZigTest;
    defer compute.deinit();
    const cb = compute.computeBackend();
    const width = 2816;
    for ([_]usize{ 3, 300, 1100 }) |rows| {
        var prng = std.Random.DefaultPrng.init(rows);
        const x = try allocator.alloc(f32, rows * width);
        defer allocator.free(x);
        for (x) |*v| v.* = prng.random().floatNorm(f32) * 7;
        var scale: [width]f32 = undefined;
        for (&scale) |*v| v.* = prng.random().floatNorm(f32);
        const input = try cb.ensureDeviceResidentOwned(try cb.fromFloat32Shape(x, &.{ @intCast(rows), width }));
        defer cb.free(input);
        const weight = try cb.ensureDeviceResidentOwned(try cb.fromFloat32Shape(&scale, &.{width}));
        defer cb.free(weight);
        const bare = (try cb.rmsNormBare(input, width, 1e-6)).?;
        defer cb.free(bare);
        const product = try cb.multiply(bare, weight);
        defer cb.free(product);
        const fused = try cb.rmsNorm(input, weight, width, 1e-6);
        defer cb.free(fused);
        const want = try cb.toFloat32(product, allocator);
        defer allocator.free(want);
        const got = try cb.toFloat32(fused, allocator);
        defer allocator.free(got);
        try std.testing.expectEqualSlices(u32, std.mem.bytesAsSlice(u32, std.mem.sliceAsBytes(want)), std.mem.bytesAsSlice(u32, std.mem.sliceAsBytes(got)));
    }
}
