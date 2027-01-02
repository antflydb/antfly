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

//! Inkling 2 single-token decode on `ComputeBackend` ops, following the
//! resident CUDA decoder (`inkling2_decoder_cuda.zig`) visit for visit, so
//! any backend with the ops runs the model those decoders run.
//!
//! - The residual is a stack of five BF16 blocks. Visits run the checkpoint
//!   schedule: layers 0-5, three passes over the core layers 6-17, then
//!   18-23. A block completes at every sixth layer; between, each visit adds
//!   its attention and expert outputs into the open block. The core passes
//!   save the stack top before the first pass and restore it before each
//!   later one, banking the two blocks the previous pass completed.
//! - Each sublayer reads a softmax mix over the stack (`residualDepthMix`)
//!   against a per-layer query; on later passes a gated low-rank controller
//!   (`gatedResidual`) blends that mix with the banked blocks.
//! - Attention (`pagedRelativeAttention`) projects queries, relative-position
//!   queries, a gate and a sink, normalizes queries with a length scale on
//!   global layers (`logScaledHeadNorm`), and convolves keys and values over
//!   their last three rows before paging them. Local layers attend over a
//!   1024-token window.
//! - Attention and expert outputs pass a four-tap convolution
//!   (`causalTapConv`) before they join the stack. The feed-forward is 8 of
//!   128 block-scaled experts (NVFP4, MXFP8 past layer 20) with a capped
//!   SwiGLU, routed by biased sigmoids.
//!
//! The KV page table is the shared hybrid paged layout
//! (`runtime/kv/hybrid_paged.zig`); its planes are backend tensors.

const std = @import("std");
const ops = @import("../ops/ops.zig");
const checkpoint = @import("inkling2_checkpoint.zig");
const weights = @import("inkling2_attention_weights.zig");
const kv = @import("../runtime/kv/hybrid_paged.zig");
const storage = @import("../runtime/kv/storage.zig");
const plan_mod = @import("../plan/root.zig");
/// Labels device allocations by forward stage on CUDA
/// (`ANTFLY_INFERENCE_CUDA_MEMORY_BREAKDOWN`); a no-op elsewhere.
pub const memory_site = if (@import("build_options").enable_cuda) @import("../ops/cuda/allocation_ledger.zig") else struct {
    pub const Site = enum { unattributed, weights, kv_cache, media_encoder, prompt_prefill, generation, workspace, residual_mixes, projections, attention, routed_experts };
    pub fn enterSite(site: Site) Site {
        return site;
    }
};
const ComputeBackend = ops.ComputeBackend;
const CT = ops.CT;

const layer_count = checkpoint.layer_count;
const visit_count = checkpoint.visit_count;
const block_slots = checkpoint.residual_slots;
const page_tokens = 16;

/// The most input rows one `stepRows` call takes: a DSpark block (its anchor
/// and seven proposals).
pub const max_step_rows = 8;

/// Tests only: a wide append attends row by row, the call each one-row
/// append makes, so a test can tell the wide attention's share of a wide
/// against one-row disagreement from the other several-row ops'.
pub var test_wide_attention_by_rows = false;

/// BF16 bytes as an `[rows, cols]` device tensor (`i16` elements).
fn uploadBf16(cb: *const ComputeBackend, bytes: []const u8, rows: usize, cols: usize) !CT {
    if (bytes.len != rows * cols * 2) return error.InvalidInkling2Weight;
    return (try cb.fromConstantBytes(bytes, .i16, &.{ @intCast(rows), @intCast(cols) })) orelse error.UnsupportedTensorType;
}

fn uploadBytes(cb: *const ComputeBackend, bytes: []const u8) !CT {
    return (try cb.fromConstantBytes(bytes, .u8, &.{@intCast(bytes.len)})) orelse error.UnsupportedTensorType;
}

/// Host nanoseconds spent in `uploadF32`'s unaligned-copy staging, under
/// `ANTFLY_INFERENCE_CUDA_UPLOAD_TIMING=1` only; the device-side allocation,
/// H2D copy, and sync for this same call land in `CudaCompute.stats`.
pub var upload_f32_host_copy_ns: u64 = 0;

/// F32 bytes (possibly unaligned in the mapping) as a device `[rows, cols]`.
fn uploadF32(cb: *const ComputeBackend, allocator: std.mem.Allocator, bytes: []const u8, rows: usize, cols: usize) !CT {
    if (bytes.len != rows * cols * 4) return error.InvalidInkling2Weight;
    const values = try allocator.alloc(f32, rows * cols);
    defer allocator.free(values);
    const platform = @import("antfly_platform");
    const timing = platform.env.getenvBoolDefault("ANTFLY_INFERENCE_CUDA_UPLOAD_TIMING", false);
    const started: u64 = if (timing) platform.time.monotonicNs() else 0;
    @memcpy(std.mem.sliceAsBytes(values), bytes);
    if (timing) upload_f32_host_copy_ns += platform.time.monotonicNs() - started;
    return cb.ensureDeviceResidentOwned(try cb.fromFloat32Shape(values, &.{ @intCast(rows), @intCast(cols) }));
}

fn zerosBf16(cb: *const ComputeBackend, allocator: std.mem.Allocator, rows: usize, cols: usize) !CT {
    // A device fill where the backend has one: a request makes hundreds of
    // these, and each upload of zeros synchronizes the stream.
    if (try cb.zerosBf16(@intCast(rows), @intCast(cols))) |zeros| return zeros;
    const bytes = try allocator.alloc(u8, rows * cols * 2);
    defer allocator.free(bytes);
    @memset(bytes, 0);
    return uploadBf16(cb, bytes, rows, cols);
}

const Experts = struct {
    values: CT,
    scales: CT,
    amax: ?CT = null,
    denominator: ?CT = null,

    fn load(cb: *const ComputeBackend, allocator: std.mem.Allocator, source: checkpoint.ExpertWeights, experts: usize) !Experts {
        var self: Experts = .{ .values = try uploadBytes(cb, source.weights), .scales = undefined };
        errdefer cb.free(self.values);
        self.scales = try uploadBytes(cb, source.block_scales);
        errdefer cb.free(self.scales);
        if (source.outer_amax) |bytes| self.amax = try uploadF32(cb, allocator, bytes, 1, experts);
        errdefer if (self.amax) |t| cb.free(t);
        if (source.outer_denominator) |bytes| self.denominator = try uploadF32(cb, allocator, bytes, 1, 1);
        return self;
    }

    fn deinit(self: *Experts, cb: *const ComputeBackend) void {
        for ([_]?CT{ self.values, self.scales, self.amax, self.denominator }) |tensor| if (tensor) |t| cb.free(t);
    }
};

const Controller = struct {
    down: CT,
    /// Gain then forget, `[2, hidden, rank]`.
    gates: CT,
};

const Layer = struct {
    local: bool,
    /// Every input projection as one output-major matrix, in the order
    /// q, r, gate, sink, k, k_dynamic, v, v_dynamic (the dynamic taps on
    /// global layers only). The three groups below are views of it, one per
    /// input, so a step issues one projection per distinct input.
    projections: CT,
    query: CT,
    key: CT,
    value: CT,
    out: CT,
    q_scale: CT,
    r_scale: CT,
    k_taps: CT,
    v_taps: CT,
    /// `[rel_extent, d_rel]`, output-major.
    relative_basis: CT,
    /// The query, key and value input norms (one, shared, on local layers).
    norms: [3]?CT,
    mlp_norm: CT,
    attn_taps: CT,
    mlp_taps: CT,
    /// Per channel (query, key, value), `[hidden]` F32; local layers have one.
    /// Layer 0 has none: its inputs are plain norms of the embedding.
    attn_query: [3]?CT,
    mlp_query: CT,
    /// Attention, key, value and expert streams on core layers.
    controllers: [4]?Controller,
    router: CT,
    router_bias: CT,
    format: ops.BlockScaledFormat,
    gate_up: Experts,
    down: Experts,

    /// Every tensor above and the controllers' (views included), freed together.
    owned: []CT,

    fn deinit(self: *Layer, cb: *const ComputeBackend, allocator: std.mem.Allocator) void {
        for (self.owned) |t| cb.free(t);
        allocator.free(self.owned);
        self.gate_up.deinit(cb);
        self.down.deinit(cb);
    }
};

pub const Model = struct {
    allocator: std.mem.Allocator,
    text: checkpoint.TextConfig,
    schedule: [visit_count]checkpoint.Visit,
    /// The BF16 token embedding table `[vocab_size, hidden]` on the host,
    /// as llama.cpp keeps `token_embd`: a step uploads its tokens' rows
    /// (`tokenRows`), about 4.6 KB a token, instead of holding 883 MiB on
    /// the device.
    embed_host: []align(16) u8,
    embed_norm: CT,
    unembed: CT,
    /// The backend prepared `unembed` for `greedyHead`: greedy steps then
    /// stop at the normalized rows (`Head.hidden`) and choose without
    /// writing the vocabulary's logits.
    greedy_head: bool = false,
    /// How the attention projections (`Layer.projections` and `Layer.out`)
    /// are stored on the device (`LoadOptions.attention_format`).
    attention_format: ops.DenseWeightFormat = .bf16,
    /// How `unembed` is stored: BF16, packed for F32 outputs where the
    /// backend packs it (`.bf16_packed`, `unpadded_vocab_size` rows; the
    /// greedy head's exact copy), or the GGUF's Q8_0 (no greedy head then).
    unembed_format: ops.DenseWeightFormat = .bf16,
    final_norm: CT,
    output_query: CT,
    /// `[2 * core layers, hidden]` F32 controller queries: attention and
    /// expert streams, and key and value streams.
    cross_queries: CT,
    cross_kv_queries: CT,
    layers: [layer_count]Layer,
    loaded: usize = 0,

    pub fn load(cb: *const ComputeBackend, allocator: std.mem.Allocator, source: *const checkpoint.Checkpoint) !Model {
        return loadWith(cb, allocator, source, .{});
    }

    /// `load` with a LoRA adapter merged into the attention projections and
    /// the vocabulary head it targets (`inkling2_lora_merge.zig`).
    pub fn loadWithAdapter(cb: *const ComputeBackend, allocator: std.mem.Allocator, source: *const checkpoint.Checkpoint, adapter: ?*lora.Adapter) !Model {
        return loadWith(cb, allocator, source, .{ .adapter = adapter });
    }

    pub const LoadOptions = struct {
        adapter: ?*lora.Adapter = null,
        /// `.q8_0` quantizes the attention projections (after any adapter
        /// merge) to GGUF Q8_0 blocks (`weights.quantizeQ8Blocks`), the
        /// arithmetic llama.cpp and the resident decoders use for them, at
        /// about half the bytes a step reads. `.bf16_packed` (the default)
        /// keeps the BF16 values losslessly packed where the backend packs
        /// them (`ComputeBackend.denseBf16Pack`), else plain BF16.
        attention_format: ops.DenseWeightFormat = .bf16_packed,
        /// `.q8_0` quantizes the vocabulary head (after any adapter merge)
        /// to the same GGUF Q8_0 blocks, as the GGUF ships it: no greedy
        /// head then. `.bf16` keeps the checkpoint's values.
        head_format: ops.DenseWeightFormat = .bf16,
    };

    /// How serving stores the checkpoint's BF16 attention projections and
    /// vocabulary head on `cb`. CUDA keeps them BF16 (losslessly packed):
    /// Q8_0 attention moved image first tokens past vLLM's bound there.
    /// Metal has neither the packed BF16 projection nor the greedy head, so
    /// a BF16 step reads about 1.75 GB more than Q8_0 storage; it stores both
    /// as Q8_0 blocks, the resident Metal session's storage (KL 0.0031
    /// against BF16 on wikitext-2, the size of llama.cpp's Q8_0 GGUF).
    pub fn servingOptions(cb: *const ComputeBackend) LoadOptions {
        return switch (cb.kind()) {
            .metal => .{ .attention_format = .q8_0, .head_format = .q8_0 },
            else => .{},
        };
    }

    pub fn loadWith(cb: *const ComputeBackend, allocator: std.mem.Allocator, source: *const checkpoint.Checkpoint, options: LoadOptions) !Model {
        // This walks almost the entire shard in file order; the reader's
        // default policy past its header is random-access (tuned for serving
        // lookups), which forces one kernel page-in per fault instead of
        // readahead. Restore sequential advice for this bulk pass, the same
        // way the resident CUDA decoder does for the same checkpoint format.
        const reader = &source.reader;
        const mapping = if (reader.mmap_region) |region| region.data else null;
        var upload_read = @import("../util/c_file.zig").MmapRegion.SequentialRead.begin(mapping, reader.file_bytes);
        defer upload_read.deinit();
        return loadSource(cb, allocator, .{ .safetensors = source }, options);
    }

    /// The released GGUF (`inkling2_gguf.Model`): its Q8_0 attention
    /// projections and vocabulary head stay Q8_0 (`DenseWeightFormat.q8_0`),
    /// its NVFP4 and Q8_0 experts keep their encodings, and the token table
    /// is widened to BF16 on the host. No adapters.
    pub fn loadGguf(cb: *const ComputeBackend, allocator: std.mem.Allocator, source: *const gguf_model.Model) !Model {
        return loadSource(cb, allocator, .{ .gguf = source }, .{ .attention_format = .q8_0 });
    }

    fn loadSource(cb: *const ComputeBackend, allocator: std.mem.Allocator, source: Source, options: LoadOptions) !Model {
        const adapter = options.adapter;
        if (adapter != null and source == .gguf) return error.InvalidAdapterConfig;
        if (source == .gguf and options.attention_format != .q8_0) return error.UnsupportedInkling2Checkpoint;
        const text = source.textConfig();
        const hidden: usize = text.hidden_size;
        const previous_site = memory_site.enterSite(.weights);
        defer _ = memory_site.enterSite(previous_site);
        var scratch = std.heap.ArenaAllocator.init(allocator);
        defer scratch.deinit();
        const arena = scratch.allocator();
        var self: Model = undefined;
        self.allocator = allocator;
        self.text = text;
        self.schedule = try source.schedule();
        self.loaded = 0;
        self.attention_format = options.attention_format;
        self.greedy_head = false;
        const embed_bytes = try source.embedBf16(arena);
        if (embed_bytes.len != @as(usize, text.vocab_size) * hidden * 2) return error.InvalidInkling2Weight;
        self.embed_host = try allocator.alignedAlloc(u8, .@"16", embed_bytes.len);
        errdefer allocator.free(self.embed_host);
        @memcpy(self.embed_host, embed_bytes);
        _ = scratch.reset(.retain_capacity);
        var merged = adapter_merge.init(adapter);
        switch (try source.head()) {
            .bf16 => |head_bytes| {
                const head_copy = try merged.copy(allocator, head_bytes);
                defer if (head_copy) |bytes| allocator.free(bytes);
                if (head_copy) |bytes| {
                    if (try adapter.?.mergeHead(text, bytes)) merged.count += 1;
                }
                self.unembed_format = switch (options.head_format) {
                    .q8_0 => .q8_0,
                    .bf16, .bf16_packed => .bf16,
                };
                self.unembed = try uploadDense(cb, allocator, head_copy orelse head_bytes, text.vocab_size, hidden, self.unembed_format);
            },
            .q8_blocks => |blocks| {
                self.unembed = try uploadQ8Blocks(cb, blocks, text.vocab_size, hidden);
                self.unembed_format = .q8_0;
            },
        }
        errdefer cb.free(self.unembed);
        if (self.unembed_format == .bf16) {
            // Where the backend packs the head for F32 outputs, the packed
            // rows are the greedy head's exact copy and serve every logits
            // projection, and the BF16 rows go: one copy of the vocabulary
            // matrix on the device instead of two (about 885 MiB).
            if (try cb.denseBf16Pack(&.{ .weight = self.unembed, .rows = text.unpadded_vocab_size, .cols = text.hidden_size, .f32_output = true })) |head| {
                if (try cb.prepareGreedyHead(&.{ .weight = head, .in_width = text.hidden_size, .out_width = text.unpadded_vocab_size, .rows = self.unembed })) {
                    cb.free(self.unembed);
                    // Out of the temporary cache before the layers upload:
                    // one of them took the whole 883 MiB buffer and kept it.
                    try cb.trimTemporaries();
                    self.unembed = head;
                    self.unembed_format = .bf16_packed;
                    self.greedy_head = true;
                } else cb.free(head);
            }
            if (!self.greedy_head)
                self.greedy_head = try cb.prepareGreedyHead(&.{ .weight = self.unembed, .in_width = text.hidden_size, .out_width = text.unpadded_vocab_size });
        }
        self.embed_norm = try uploadBf16(cb, try source.endpointBf16(arena, .embed_norm), 1, hidden);
        errdefer cb.free(self.embed_norm);
        self.final_norm = try uploadBf16(cb, try source.endpointBf16(arena, .final_norm), 1, hidden);
        errdefer cb.free(self.final_norm);
        self.output_query = try uploadF32(cb, allocator, try source.outputQuery(), 1, hidden);
        errdefer cb.free(self.output_query);
        const core = text.loop_config.core_end - text.loop_config.core_start;
        self.cross_queries = try uploadF32(cb, allocator, try source.queryBank(arena, false), 2 * core, hidden);
        errdefer cb.free(self.cross_queries);
        self.cross_kv_queries = try uploadF32(cb, allocator, try source.queryBank(arena, true), 2 * core, hidden);
        errdefer cb.free(self.cross_kv_queries);
        _ = scratch.reset(.retain_capacity);
        errdefer for (self.layers[0..self.loaded]) |*layer| layer.deinit(cb, allocator);
        while (self.loaded < layer_count) : (self.loaded += 1) {
            const merged_before = merged.count;
            self.layers[self.loaded] = loadLayer(cb, allocator, arena, source, self.loaded, &merged, self.attention_format) catch |err| switch (err) {
                // The backend does not pack these shapes: plain BF16 for every layer.
                error.Inkling2WeightNotPacked => if (self.loaded == 0) blk: {
                    self.attention_format = .bf16;
                    merged.count = merged_before;
                    break :blk try loadLayer(cb, allocator, arena, source, self.loaded, &merged, self.attention_format);
                } else return err,
                else => return err,
            };
            _ = scratch.reset(.retain_capacity);
        }
        if (adapter) |a| if (merged.count != a.targetCount()) return error.InvalidAdapterConfig;
        // The BF16 rows freed after packing (the head, the attention
        // projections) went to the backend's temporary cache, where no
        // request's temporaries fit them.
        try cb.trimTemporaries();
        return self;
    }

    pub fn deinit(self: *Model, cb: *const ComputeBackend) void {
        for (self.layers[0..self.loaded]) |*layer| layer.deinit(cb, self.allocator);
        for ([_]CT{ self.embed_norm, self.unembed, self.final_norm, self.output_query, self.cross_queries, self.cross_kv_queries }) |t| cb.free(t);
        self.allocator.free(self.embed_host);
    }

    /// The embedding rows of `tokens`, uploaded from the host table: BF16
    /// `[tokens.len, hidden]` on `cb` (without the embedding norm). The
    /// caller frees it.
    pub fn tokenRows(self: *const Model, cb: *const ComputeBackend, tokens: []const u32) !CT {
        const row_bytes = @as(usize, self.text.hidden_size) * 2;
        // 16-byte aligned like the mapped checkpoint the device table came
        // from: the upload reads the bytes as BF16 words.
        const rows = try self.allocator.alignedAlloc(u8, .@"16", tokens.len * row_bytes);
        defer self.allocator.free(rows);
        for (tokens, 0..) |token, index| {
            if (token >= self.text.unpadded_vocab_size) return error.InvalidInkling2Token;
            @memcpy(rows[index * row_bytes ..][0..row_bytes], self.embed_host[token * row_bytes ..][0..row_bytes]);
        }
        return uploadBf16(cb, rows, tokens.len, self.text.hidden_size);
    }
};

const lora = @import("inkling2_lora_merge.zig");
const gguf_model = @import("inkling2_gguf.zig");

/// Where `Model` reads its weights: the released safetensors checkpoint or
/// the GGUF. Accessors return borrowed bytes or bytes in `scratch`.
const Source = union(enum) {
    safetensors: *const checkpoint.Checkpoint,
    gguf: *const gguf_model.Model,

    const Endpoint = enum { embed_norm, final_norm };
    const Dense = union(enum) { bf16: []const u8, q8_blocks: []const u8 };

    fn textConfig(self: Source) checkpoint.TextConfig {
        return switch (self) {
            .safetensors => |s| s.config.value.text_config,
            .gguf => |g| g.text,
        };
    }

    fn schedule(self: Source) ![visit_count]checkpoint.Visit {
        return switch (self) {
            .safetensors => |s| s.schedule,
            .gguf => |g| try checkpoint.compileVisits(g.text),
        };
    }

    fn embedBf16(self: Source, scratch: std.mem.Allocator) ![]const u8 {
        return switch (self) {
            .safetensors => |s| s.reader.rawTensorBytes("model.llm.embed.weight"),
            .gguf => |g| g.endpoint(scratch, 0),
        };
    }

    fn head(self: Source) !Dense {
        switch (self) {
            .safetensors => |s| return .{ .bf16 = try s.reader.rawTensorBytes("model.llm.unembed.weight") },
            .gguf => |g| {
                const view = try g.endpointView(4);
                return if (view.conversion == .q8_to_bf16) .{ .q8_blocks = view.raw } else error.UnsupportedInkling2Checkpoint;
            },
        }
    }

    fn endpointBf16(self: Source, scratch: std.mem.Allocator, which: Endpoint) ![]const u8 {
        return switch (self) {
            .safetensors => |s| s.reader.rawTensorBytes(if (which == .embed_norm) "model.llm.embed_norm.weight" else "model.llm.norm.weight"),
            .gguf => |g| g.endpoint(scratch, if (which == .embed_norm) 1 else 3),
        };
    }

    fn outputQuery(self: Source) ![]const u8 {
        return switch (self) {
            .safetensors => |s| s.reader.rawTensorBytes("model.llm.attn_res.output_query"),
            .gguf => |g| (try g.endpointView(2)).raw,
        };
    }

    fn queryBank(self: Source, scratch: std.mem.Allocator, kv_bank: bool) ![]const u8 {
        return switch (self) {
            .safetensors => |s| s.reader.rawTensorBytes(if (kv_bank) "model.llm.middle_cycle_cross_pass_kv_queries" else "model.llm.middle_cycle_cross_pass_queries"),
            .gguf => |g| g.queryBank(scratch, kv_bank),
        };
    }

    /// An attention projection `[width, hidden]` (or the output projection).
    fn projection(self: Source, layer: usize, key: weights.Weight, local: bool) !Dense {
        switch (self) {
            .safetensors => |s| return .{ .bf16 = try s.layerTensor(layer, weights.tensorName(key, local)) },
            .gguf => |g| {
                const view = try g.attentionView(layer, key);
                return if (view.conversion == .q8_to_bf16) .{ .q8_blocks = view.raw } else error.UnsupportedInkling2Checkpoint;
            },
        }
    }

    /// A BF16 attention weight in the checkpoint's layout (scales, taps).
    fn attentionBf16(self: Source, scratch: std.mem.Allocator, layer: usize, key: weights.Weight, local: bool) ![]const u8 {
        return switch (self) {
            .safetensors => |s| s.layerTensor(layer, weights.tensorName(key, local)),
            .gguf => |g| g.attentionWeight(scratch, layer, key, local),
        };
    }

    /// The relative basis output-major, `[rel_extent, d_rel]` BF16.
    fn relativeBasis(self: Source, scratch: std.mem.Allocator, layer: usize, local: bool) ![]const u8 {
        const text = self.textConfig();
        return switch (self) {
            .safetensors => |s| weights.transposeRelative(scratch, try s.layerTensor(layer, weights.tensorName(.relative_basis, local)), text.d_rel, text.rel_extent),
            .gguf => |g| g.attentionWeight(scratch, layer, .relative_basis, local),
        };
    }

    fn residualWeight(self: Source, scratch: std.mem.Allocator, layer: usize, local: bool, key: checkpoint.ResidualWeight) !?[]const u8 {
        return switch (self) {
            .safetensors => |s| s.residualWeight(layer, local, key),
            .gguf => |g| g.residualWeight(scratch, layer, local, key),
        };
    }

    fn controller(self: Source, scratch: std.mem.Allocator, layer: usize, stream: checkpoint.ControllerStream) !checkpoint.ControllerWeights {
        return switch (self) {
            .safetensors => |s| s.controller(layer, stream),
            .gguf => |g| g.controller(scratch, layer, stream),
        };
    }

    fn router(self: Source, scratch: std.mem.Allocator, layer: usize) !checkpoint.RouterWeights {
        return switch (self) {
            .safetensors => |s| s.router(layer),
            .gguf => |g| g.router(scratch, layer),
        };
    }

    /// One expert bank; `held` keeps a GGUF bank's split planes until the
    /// caller has uploaded them.
    fn experts(self: Source, layer: usize, kind: checkpoint.Projection, held: *?gguf_model.Projection) !checkpoint.ExpertWeights {
        switch (self) {
            .safetensors => |s| return s.experts(layer, kind),
            .gguf => |g| {
                held.* = try g.reader.projection(layer, kind, g.text);
                return held.*.?.weights();
            },
        }
    }
};

/// The adapter a load merges and how many of its projections it merged.
const adapter_merge = struct {
    adapter: ?*lora.Adapter,
    count: usize = 0,

    fn init(adapter: ?*lora.Adapter) adapter_merge {
        return .{ .adapter = adapter };
    }

    /// A host copy of `bytes` to merge into when there is an adapter.
    fn copy(self: *const adapter_merge, allocator: std.mem.Allocator, bytes: []const u8) !?[]u8 {
        if (self.adapter == null) return null;
        return try allocator.dupe(u8, bytes);
    }
};

/// Elements of one weight row of `in_width` inputs in `format`'s tensor
/// (BF16 values, or Q8_0 rows bytes).
fn denseRowElements(format: ops.DenseWeightFormat, in_width: usize) usize {
    return switch (format) {
        .bf16, .bf16_packed => in_width,
        .q8_0 => @import("antfly_tile").bf16_rows_projection.q8RowBytes(in_width),
    };
}

/// Row-major BF16 `[rows, cols]` as a device tensor in `format`: Q8_0
/// quantizes it to GGUF blocks (`weights.quantizeQ8Blocks`) first.
fn uploadDense(cb: *const ComputeBackend, allocator: std.mem.Allocator, bytes: []const u8, rows: usize, cols: usize, format: ops.DenseWeightFormat) !CT {
    switch (format) {
        .bf16 => return uploadBf16(cb, bytes, rows, cols),
        .bf16_packed => {
            // One device copy: the BF16 upload goes once its packed form exists.
            const raw = try uploadBf16(cb, bytes, rows, cols);
            const packed_weight = (try cb.denseBf16Pack(&.{ .weight = raw, .rows = @intCast(rows), .cols = @intCast(cols) })) orelse {
                cb.free(raw);
                return error.Inkling2WeightNotPacked;
            };
            cb.free(raw);
            // The freed rows would wait in the backend's temporary cache,
            // where a later, smaller upload takes the whole buffer.
            try cb.trimTemporaries();
            return packed_weight;
        },
        .q8_0 => {
            if (bytes.len != rows * cols * 2) return error.InvalidInkling2Weight;
            const blocks = try allocator.alloc(u8, rows * cols / weights.q8_block_values * weights.q8_block_bytes);
            defer allocator.free(blocks);
            try quantizeQ8Parallel(bytes, blocks, rows, cols);
            return uploadQ8Blocks(cb, blocks, rows, cols);
        },
    }
}

/// `weights.quantizeQ8Blocks` over row ranges on up to 16 threads (each
/// block's codes depend on that block alone, so the bytes are the same).
fn quantizeQ8Parallel(bf16: []const u8, blocks: []u8, rows: usize, cols: usize) !void {
    const thread_count = @min(16, @max(1, std.Thread.getCpuCount() catch 1), rows);
    if (thread_count <= 1) return weights.quantizeQ8Blocks(bf16, blocks);
    const Work = struct {
        fn run(input: []const u8, output: []u8, failed: *std.atomic.Value(bool)) void {
            weights.quantizeQ8Blocks(input, output) catch failed.store(true, .release);
        }
    };
    const in_row = cols * 2;
    const out_row = cols / weights.q8_block_values * weights.q8_block_bytes;
    var failed: std.atomic.Value(bool) = .init(false);
    var threads: [16]std.Thread = undefined;
    var started: usize = 0;
    const per = (rows + thread_count - 1) / thread_count;
    var first: usize = 0;
    while (first < rows) : (first += per) {
        const count = @min(per, rows - first);
        const input = bf16[first * in_row ..][0 .. count * in_row];
        const output = blocks[first * out_row ..][0 .. count * out_row];
        threads[started] = std.Thread.spawn(.{}, Work.run, .{ input, output, &failed }) catch {
            Work.run(input, output, &failed);
            continue;
        };
        started += 1;
    }
    for (threads[0..started]) |thread| thread.join();
    if (failed.load(.acquire)) return error.InvalidShape;
}

/// GGUF Q8_0 blocks of `[rows, cols]` as the backend's Q8_0 weight.
fn uploadQ8Blocks(cb: *const ComputeBackend, blocks: []const u8, rows: usize, cols: usize) !CT {
    return (try cb.denseQ8FromBlocks(&.{ .blocks = blocks, .rows = @intCast(rows), .cols = @intCast(cols) })) orelse error.UnsupportedOperation;
}

fn loadLayer(cb: *const ComputeBackend, allocator: std.mem.Allocator, arena: std.mem.Allocator, source: Source, index: usize, merged: *adapter_merge, format: ops.DenseWeightFormat) !Layer {
    const text = source.textConfig();
    const hidden: usize = text.hidden_size;
    const local = try weights.isLocal(text, index);
    var owned: std.ArrayList(CT) = .empty;
    defer owned.deinit(allocator);
    errdefer for (owned.items) |t| cb.free(t);
    const S = struct {
        fn keep(list: *std.ArrayList(CT), a: std.mem.Allocator, tensor: CT) !CT {
            try list.append(a, tensor);
            return tensor;
        }
    };
    const width = struct {
        fn of(t: checkpoint.TextConfig, weight: weights.Weight) usize {
            return weights.projectionWidth(t, weight);
        }
    }.of;
    var layer: Layer = undefined;
    layer.local = local;
    {
        const global = [_]weights.Weight{ .q, .r, .gate, .sink, .k, .k_dynamic, .v, .v_dynamic };
        const keys: []const weights.Weight = if (local) &weights.projection_weights else &global;
        var rows: usize = 0;
        for (keys) |key| rows += width(text, key);
        // Safetensors projections are BF16 (quantized after any merge);
        // GGUF ones are Q8_0 blocks already, stacked as they are.
        const blocks_source = source == .gguf;
        const row_bytes = if (blocks_source) hidden / weights.q8_block_values * weights.q8_block_bytes else hidden * 2;
        const stacked = try allocator.alloc(u8, rows * row_bytes);
        defer allocator.free(stacked);
        var offset: usize = 0;
        for (keys) |key| {
            const bytes = switch (try source.projection(index, key, local)) {
                .bf16 => |b| if (blocks_source) return error.UnsupportedInkling2Checkpoint else b,
                .q8_blocks => |b| if (!blocks_source) return error.UnsupportedInkling2Checkpoint else b,
            };
            if (bytes.len != width(text, key) * row_bytes) return error.InvalidInkling2Layer;
            @memcpy(stacked[offset..][0..bytes.len], bytes);
            if (merged.adapter) |a| switch (key) {
                .q, .k, .v => if (try a.mergeLayer(text, index, key, stacked[offset..][0..bytes.len])) {
                    merged.count += 1;
                },
                else => {},
            };
            offset += bytes.len;
        }
        layer.projections = try S.keep(&owned, allocator, if (blocks_source)
            try uploadQ8Blocks(cb, stacked, rows, hidden)
        else
            try uploadDense(cb, allocator, stacked, rows, hidden, format));
        var query_rows: usize = 0;
        for (weights.query_weights) |key| query_rows += width(text, key);
        const group_rows = (rows - query_rows) / 2;
        var first: usize = 0;
        // Packed rows are sliced by the request (`weight_first_row`), not
        // by views: the groups name the whole stack.
        if (format == .bf16_packed) {
            layer.query = layer.projections;
            layer.key = layer.projections;
            layer.value = layer.projections;
        } else inline for (.{ "query", "key", "value" }, .{ query_rows, group_rows, group_rows }) |name, count| {
            const row_elements = denseRowElements(format, hidden);
            @field(layer, name) = try S.keep(&owned, allocator, (try cb.elementView(&.{ .tensor = layer.projections, .first = first * row_elements, .rows = @intCast(count), .cols = @intCast(row_elements) })) orelse return error.UnsupportedOperation);
            first += count;
        }
    }
    const q_width = width(text, .q);
    const kv_width = width(text, .k);
    {
        switch (try source.projection(index, .out, local)) {
            .q8_blocks => |blocks| layer.out = try S.keep(&owned, allocator, try uploadQ8Blocks(cb, blocks, hidden, q_width)),
            .bf16 => |out_bytes| {
                const out_copy = try merged.copy(allocator, out_bytes);
                defer if (out_copy) |bytes| allocator.free(bytes);
                if (out_copy) |bytes| {
                    if (try merged.adapter.?.mergeLayer(text, index, .out, bytes)) merged.count += 1;
                }
                layer.out = try S.keep(&owned, allocator, try uploadDense(cb, allocator, out_copy orelse out_bytes, hidden, q_width, format));
            },
        }
    }
    layer.q_scale = try S.keep(&owned, allocator, try uploadBf16(cb, try source.attentionBf16(arena, index, .q_scale, local), 1, q_width));
    layer.r_scale = try S.keep(&owned, allocator, try uploadBf16(cb, try source.attentionBf16(arena, index, .r_scale, local), 1, width(text, .r)));
    // Local taps are channel-major `[channel][4]`, global static taps
    // tap-major `[4][channel]`; both are the same element count.
    layer.k_taps = try S.keep(&owned, allocator, try uploadBf16(cb, try source.attentionBf16(arena, index, .k_taps, local), kv_width, 4));
    layer.v_taps = try S.keep(&owned, allocator, try uploadBf16(cb, try source.attentionBf16(arena, index, .v_taps, local), kv_width, 4));
    const basis = try source.relativeBasis(arena, index, local);
    layer.relative_basis = try S.keep(&owned, allocator, try uploadBf16(cb, basis, text.rel_extent, text.d_rel));

    const residual = struct {
        fn bf16(c: *const ComputeBackend, a: std.mem.Allocator, list: *std.ArrayList(CT), src: Source, scratch: std.mem.Allocator, l: usize, is_local: bool, w: checkpoint.ResidualWeight, rows: usize, cols: usize) !?CT {
            const bytes = (try src.residualWeight(scratch, l, is_local, w)) orelse return null;
            return try S.keep(list, a, try uploadBf16(c, bytes, rows, cols));
        }
    };
    const q_norm = (try residual.bf16(cb, allocator, &owned, source, arena, index, local, .q_norm, 1, hidden)).?;
    layer.norms = if (local) .{ q_norm, q_norm, q_norm } else .{
        q_norm,
        try residual.bf16(cb, allocator, &owned, source, arena, index, local, .k_norm, 1, hidden),
        try residual.bf16(cb, allocator, &owned, source, arena, index, local, .v_norm, 1, hidden),
    };
    layer.mlp_norm = (try residual.bf16(cb, allocator, &owned, source, arena, index, local, .mlp_norm, 1, hidden)).?;
    layer.attn_taps = (try residual.bf16(cb, allocator, &owned, source, arena, index, local, .attn_taps, hidden, 4)).?;
    layer.mlp_taps = (try residual.bf16(cb, allocator, &owned, source, arena, index, local, .mlp_taps, hidden, 4)).?;
    layer.attn_query = .{ null, null, null };
    if (try source.residualWeight(arena, index, local, .attn_query)) |bytes| {
        const channels = bytes.len / (hidden * 4);
        const table = try S.keep(&owned, allocator, try uploadF32(cb, allocator, bytes, channels, hidden));
        // One query per channel: rows of a `[3, hidden]` table on global
        // layers (views retain the table), the whole table on local ones.
        for (0..channels) |channel| layer.attn_query[channel] = if (channels == 1) table else try S.keep(&owned, allocator, (try cb.elementView(&.{ .tensor = table, .first = channel * hidden, .rows = 1, .cols = @intCast(hidden) })) orelse return error.UnsupportedOperation);
    }
    const mlp_query = (try source.residualWeight(arena, index, local, .mlp_query)).?;
    layer.mlp_query = try S.keep(&owned, allocator, try uploadF32(cb, allocator, mlp_query, 1, hidden));

    const loop = text.loop_config;
    layer.controllers = @splat(null);
    if (index >= loop.core_start and index < loop.core_end) {
        const rank: usize = loop.gate_rank;
        for (std.enums.values(checkpoint.ControllerStream), &layer.controllers) |stream, *slot| {
            const parts = try source.controller(arena, index, stream);
            const gates = try allocator.alloc(u8, parts.gain.len + parts.forget.len);
            defer allocator.free(gates);
            @memcpy(gates[0..parts.gain.len], parts.gain);
            @memcpy(gates[parts.gain.len..], parts.forget);
            slot.* = .{
                .down = try S.keep(&owned, allocator, try uploadBf16(cb, parts.down, rank, 2 * hidden)),
                .gates = try S.keep(&owned, allocator, try uploadBf16(cb, gates, 2 * hidden, rank)),
            };
        }
    }
    const router = try source.router(arena, index);
    layer.router = try S.keep(&owned, allocator, try uploadBf16(cb, router.weight, text.n_routed_experts, hidden));
    layer.router_bias = try S.keep(&owned, allocator, try uploadF32(cb, allocator, router.bias, 1, text.n_routed_experts));
    var gate_up_held: ?gguf_model.Projection = null;
    defer if (gate_up_held) |*held| held.deinit();
    const gate_up = try source.experts(index, .w13, &gate_up_held);
    layer.format = switch (gate_up.format) {
        .nvfp4 => .nvfp4,
        .mxfp8 => .mxfp8,
        .q8_0 => .q8_0,
    };
    layer.gate_up = try Experts.load(cb, allocator, gate_up, text.n_routed_experts);
    errdefer layer.gate_up.deinit(cb);
    var down_held: ?gguf_model.Projection = null;
    defer if (down_held) |*held| held.deinit();
    layer.down = try Experts.load(cb, allocator, try source.experts(index, .w2, &down_held), text.n_routed_experts);
    errdefer layer.down.deinit(cb);
    // The backend's tile order for routed projections of many rows (a
    // prompt's), as the resident decoder packs them at load.
    _ = try cb.prepareBlockScaledExperts(&.{ .values = layer.gate_up.values, .scales = layer.gate_up.scales, .format = layer.format, .in_width = text.hidden_size, .out_width = 2 * @as(u32, text.intermediate_size), .experts = text.n_routed_experts });
    _ = try cb.prepareBlockScaledExperts(&.{ .values = layer.down.values, .scales = layer.down.scales, .format = layer.format, .in_width = text.intermediate_size, .out_width = text.hidden_size, .experts = text.n_routed_experts });
    layer.owned = try owned.toOwnedSlice(allocator);
    return layer;
}

const Group = kv.Group;

/// One sequence's KV pages, histories and residual stack.
/// Zeroed BF16 tensors for a sequence: views of one zeroed allocation where
/// the backend has one (`parent`), else each its own (`zerosBf16`).
const SharedZeros = struct {
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    parent: ?CT = null,
    offset: usize = 0,

    fn take(self: *SharedZeros, rows: usize, cols: usize) !CT {
        const parent = self.parent orelse return zerosBf16(self.cb, self.allocator, rows, cols);
        const view = (try self.cb.elementView(&.{ .tensor = parent, .first = self.offset, .rows = @intCast(rows), .cols = @intCast(cols) })) orelse return error.UnsupportedOperation;
        self.offset += rows * cols;
        return view;
    }
};

pub const Sequence = struct {
    allocator: std.mem.Allocator,
    config: kv.BankConfig,
    pools: *[2]storage.KvStorage,
    pages: *kv.Sequence,
    /// Key and value planes per group slot: full then sliding.
    planes: [2][]([2]CT),
    /// Per visit: key, value (`[3, kv_width]`), attention and expert
    /// outputs (`[3, hidden]`); the last three inputs of each stencil.
    histories: [visit_count][4]CT,
    /// The residual stack, prelude and bank of the step in flight, laid out
    /// slot-major for the step's own row count (`[slots, rows, hidden]`):
    /// every step rebuilds them from its embedding, so a step of fewer rows
    /// reads the leading part of the same storage.
    stack: CT,
    prelude: CT,
    bank: CT,
    /// The most input rows one step may append (`stepRows`).
    max_rows: u32 = 1,
    /// The most rows one prompt append takes (`append`), and the rows a
    /// block of the stack, prelude and bank hold: at least `max_rows`.
    max_append_rows: u32 = 1,
    /// Sequences of several rows a step: per visit and stencil, two
    /// alternating `[3 + max_rows, channels]` windows of the previous history
    /// and the step's inputs. A partially committed step's histories are
    /// views of the side it wrote, so the next step writes the other side.
    windows: [2][visit_count][4]?CT = @splat(@splat(@splat(null))),
    window_side: u1 = 0,
    /// Several-row steps that attend row by row gather the rows' attended
    /// heads here (`[max_rows, q_heads * head_dim]`) before the output
    /// projection.
    attention_rows: ?CT = null,
    /// Batched steps (`stepBatch`) whose first lane this sequence is: each
    /// lane's attention and expert stencil outputs gathered into
    /// `[max_rows, hidden]` rows.
    lane_rows: [2]?CT = .{ null, null },
    /// Each group's device page table and the ids it holds: a table is
    /// uploaded again only when a page opens, not every step (an upload
    /// synchronizes the stream on CUDA).
    page_tables: [2]?CT = .{ null, null },
    page_ids: [2]std.ArrayList(i32) = .{ .empty, .empty },
    /// The step's token embedding rows, `[max_append_rows, hidden]`: each
    /// step uploads its rows from the host table (`Step.tokenEmbeddings`)
    /// and copies them here before the forward, so a recorded forward always
    /// reads this one tensor.
    token_rows: CT,
    /// The last upload, kept until the next step's so its copy completes.
    token_upload: ?CT = null,
    /// The one zeroed allocation the planes, histories, blocks and windows
    /// above view, where the backend fills zeros on the device (`initAppend`).
    zero_parent: ?CT = null,

    /// Device bytes `initAppend` allocates for these sizes: the KV planes,
    /// histories, stack, prelude, bank and token rows, and for several-row
    /// steps the attention and lane rows and the row windows. Not the
    /// temporaries of a step or append.
    pub fn deviceBytes(text: checkpoint.TextConfig, max_tokens: u32, max_rows: u32, max_append_rows: u32) !usize {
        return deviceBytesFormat(text, max_tokens, max_rows, max_append_rows, .bf16);
    }

    /// `deviceBytes` with the full-attention group's KV planes stored as
    /// `full_format`.
    pub fn deviceBytesFormat(text: checkpoint.TextConfig, max_tokens: u32, max_rows: u32, max_append_rows: u32, full_format: kv.PlaneFormat) !usize {
        const hidden: usize = text.hidden_size;
        const kv_width: usize = @as(usize, text.num_key_value_heads) * text.head_dim;
        const layout: kv.Layout = .{ .page_tokens = page_tokens, .window_tokens = text.sliding_window_size, .max_tokens = max_tokens, .max_append_tokens = max_append_rows };
        var elements: usize = 0;
        for ([_]Group{ .full, .sliding }, [_]usize{ checkpoint.full_slot_count, checkpoint.sliding_slot_count }) |group, slots|
            elements += 2 * slots * try layout.pageCapacity(group) * page_tokens * try planeWidth(text, if (group == .full) full_format else .bf16);
        elements += visit_count * 3 * (2 * kv_width + 2 * hidden);
        const block_rows: usize = max_append_rows;
        elements += (block_slots + 1 + 2 + 1) * block_rows * hidden;
        if (max_rows > 1) {
            const rows: usize = max_rows;
            elements += rows * @as(usize, text.num_attention_heads) * text.head_dim + 2 * rows * hidden;
            elements += 2 * visit_count * (3 + rows) * (2 * kv_width + 2 * hidden);
        }
        return elements * 2;
    }

    pub fn init(cb: *const ComputeBackend, allocator: std.mem.Allocator, model: *const Model, max_tokens: u32) !Sequence {
        return initRows(cb, allocator, model, max_tokens, 1);
    }

    /// A sequence whose steps may append up to `max_rows` input rows at once
    /// (`stepRows`), for speculative verification.
    pub fn initRows(cb: *const ComputeBackend, allocator: std.mem.Allocator, model: *const Model, max_tokens: u32, max_rows: u32) !Sequence {
        return initAppend(cb, allocator, model, max_tokens, max_rows, max_rows);
    }

    /// A sequence whose steps take up to `max_rows` rows (`stepRows`) and
    /// whose prompt appends take up to `max_append_rows` (`append`).
    pub fn initAppend(cb: *const ComputeBackend, allocator: std.mem.Allocator, model: *const Model, max_tokens: u32, max_rows: u32, max_append_rows: u32) !Sequence {
        return initAppendFormat(cb, allocator, model, max_tokens, max_rows, max_append_rows, .bf16);
    }

    /// BF16 elements a KV plane row of `format` takes: the planes are BF16
    /// tensors, and a `q4_head128` row's codes and scales fill
    /// `rowBytes / 2` of them.
    fn planeWidth(text: checkpoint.TextConfig, format: kv.PlaneFormat) !usize {
        return (try format.rowBytes(text.num_key_value_heads, text.head_dim)) / 2;
    }

    /// `initAppend` with the full-attention group's KV planes stored as
    /// `full_format` (`q4_head128`: 4-bit codes with a scale per head row;
    /// sliding planes stay BF16). Only backends whose paged relative
    /// attention reads that format run its steps.
    pub fn initAppendFormat(cb: *const ComputeBackend, allocator: std.mem.Allocator, model: *const Model, max_tokens: u32, max_rows: u32, max_append_rows: u32, full_format: kv.PlaneFormat) !Sequence {
        if (max_rows == 0 or max_rows > max_step_rows or max_append_rows < max_rows) return error.InvalidInkling2Context;
        const block_rows: usize = max_append_rows;
        const text = model.text;
        const hidden: usize = text.hidden_size;
        const kv_width: usize = @as(usize, text.num_key_value_heads) * text.head_dim;
        const config: kv.BankConfig = .{
            .layout = .{ .page_tokens = page_tokens, .window_tokens = text.sliding_window_size, .max_tokens = max_tokens, .max_append_tokens = max_append_rows },
            .full_slots = checkpoint.full_slot_count,
            .sliding_slots = checkpoint.sliding_slot_count,
            .kv_heads = text.num_key_value_heads,
            .head_dim = text.head_dim,
            .full_format = full_format,
        };
        var self: Sequence = undefined;
        self.allocator = allocator;
        self.config = config;
        self.max_rows = max_rows;
        self.max_append_rows = max_append_rows;
        self.pools = try allocator.create([2]storage.KvStorage);
        errdefer allocator.destroy(self.pools);
        for (self.pools, [_]Group{ .full, .sliding }, 0..) |*pool, group, built| {
            errdefer for (self.pools[0..built]) |*p| p.deinit(allocator);
            pool.* = try storage.initHost(allocator, .{
                .backend = .metal,
                .dtype = .bf16,
                .page_size_tokens = page_tokens,
                .num_layers_packed = config.slots(group),
                .num_kv_heads = config.kv_heads,
                .head_dim = config.head_dim,
                .store_cpu_bytes = false,
            });
            pool.hostPool().?.setTargetMaxBlocks(try config.layout.pageCapacity(group));
        }
        errdefer for (self.pools) |*p| p.deinit(allocator);
        self.pages = try allocator.create(kv.Sequence);
        errdefer allocator.destroy(self.pages);
        self.pages.* = try kv.Sequence.init(allocator, config.layout, &self.pools[0], &self.pools[1]);
        errdefer self.pages.deinit();

        var made: std.ArrayList(CT) = .empty;
        defer made.deinit(allocator);
        errdefer for (made.items) |t| cb.free(t);
        // Every zeroed tensor below is a view of one zeroed allocation where
        // the backend fills zeros on the device: one allocation a request
        // instead of about six hundred, the larger of which missed the
        // allocation cache (the KV planes: 0.5 to 30 ms a served request).
        const total_elements = (try deviceBytesFormat(text, max_tokens, max_rows, max_append_rows, full_format)) / 2;
        var shared: SharedZeros = .{ .cb = cb, .allocator = allocator };
        if (cb.vtable.zerosBf16 != null) {
            shared.parent = (try cb.zerosBf16(std.math.cast(u32, total_elements) orelse return error.InvalidInkling2Context, 1)) orelse null;
            if (shared.parent) |parent| try made.append(allocator, parent);
        }
        for (&self.planes, [_]Group{ .full, .sliding }) |*group_planes, group| {
            const rows = try config.layout.pageCapacity(group) * page_tokens;
            const width = try planeWidth(text, config.format(group));
            group_planes.* = try allocator.alloc([2]CT, config.slots(group));
            for (group_planes.*) |*pair| for (pair) |*plane| {
                plane.* = try shared.take(rows, width);
                try made.append(allocator, plane.*);
            };
        }
        for (&self.histories) |*kinds| for (kinds, [_]usize{ kv_width, kv_width, hidden, hidden }) |*history, cols| {
            history.* = try shared.take(3, cols);
            try made.append(allocator, history.*);
        };
        self.stack = try shared.take(block_slots * block_rows, hidden);
        try made.append(allocator, self.stack);
        self.prelude = try shared.take(block_rows, hidden);
        try made.append(allocator, self.prelude);
        self.bank = try shared.take(2 * block_rows, hidden);
        try made.append(allocator, self.bank);
        self.token_rows = try shared.take(block_rows, hidden);
        try made.append(allocator, self.token_rows);
        self.token_upload = null;
        self.windows = @splat(@splat(@splat(null)));
        self.window_side = 0;
        self.attention_rows = null;
        self.lane_rows = .{ null, null };
        if (max_rows > 1) {
            self.attention_rows = try shared.take(max_rows, @as(usize, text.num_attention_heads) * text.head_dim);
            try made.append(allocator, self.attention_rows.?);
            for (&self.lane_rows) |*rows| {
                rows.* = try shared.take(max_rows, hidden);
                try made.append(allocator, rows.*.?);
            }
        }
        if (max_rows > 1) for (&self.windows) |*side| for (side) |*kinds| for (kinds, [_]usize{ kv_width, kv_width, hidden, hidden }) |*window, cols| {
            window.* = try shared.take(3 + @as(usize, max_rows), cols);
            try made.append(allocator, window.*.?);
        };
        // Both page tables are made here, outside any forward: a table made
        // by a planned forward's first upload took a place in the plan's
        // device arena (on CUDA every allocation of an open forward is
        // planned, whichever backend handle asks), which later forwards
        // reused while the sequence still read its page ids there.
        if (shared.parent != null and shared.offset != total_elements) return error.InvalidInkling2Context;
        self.zero_parent = shared.parent;
        const table_capacity = try config.layout.pageCapacity(.full);
        {
            const zeros = try allocator.alloc(i32, table_capacity);
            defer allocator.free(zeros);
            @memset(zeros, 0);
            for (&self.page_tables) |*table| {
                table.* = (try cb.fromConstantBytes(std.mem.sliceAsBytes(zeros), .i32, &.{@intCast(table_capacity)})) orelse return error.UnsupportedOperation;
                try made.append(allocator, table.*.?);
            }
        }
        self.page_ids = .{ .empty, .empty };
        made.clearRetainingCapacity();
        return self;
    }

    pub fn deinit(self: *Sequence, cb: *const ComputeBackend) void {
        for (self.planes) |group_planes| {
            for (group_planes) |pair| for (pair) |plane| cb.free(plane);
            self.allocator.free(group_planes);
        }
        for (self.histories) |kinds| for (kinds) |history| cb.free(history);
        for ([_]CT{ self.stack, self.prelude, self.bank }) |t| cb.free(t);
        for (self.windows) |side| for (side) |kinds| for (kinds) |maybe| if (maybe) |t| cb.free(t);
        if (self.attention_rows) |t| cb.free(t);
        cb.free(self.token_rows);
        if (self.token_upload) |t| cb.free(t);
        for (self.lane_rows) |maybe| if (maybe) |t| cb.free(t);
        if (self.zero_parent) |t| cb.free(t);
        for (&self.page_tables, &self.page_ids) |table, *ids| {
            if (table) |t| cb.free(t);
            ids.deinit(self.allocator);
        }
        self.pages.deinit();
        self.allocator.destroy(self.pages);
        for (self.pools) |*pool| pool.deinit(self.allocator);
        self.allocator.destroy(self.pools);
    }

    pub fn position(self: *const Sequence) usize {
        return self.pages.committed_tokens;
    }
};

/// Steps of several rows attend all their rows in one call (on Metal each
/// row's result equals a one-row step's bit for bit, `--check-rows`), or
/// one row at a time, each the call a one-row step at its position makes,
/// under `ANTFLY_INKLING2_VERIFY_ATTENTION=each`.
fn attentionRowByRow() bool {
    const chosen = @import("antfly_platform").env.getenv("ANTFLY_INKLING2_VERIFY_ATTENTION") orelse return false;
    return std.mem.eql(u8, chosen, "each");
}

/// Synchronized stage times of eager forwards under
/// `ANTFLY_INKLING2_OPS_PROFILE=1`: each mark waits for the device and
/// charges the time since the previous mark to a stage, so stages add up
/// to the forward (diagnostics only; a plan's forwards are not marked).
pub const Profile = struct {
    pub const Stage = enum { inputs, controllers, projections, attention, output, convolution, router, experts, stack, head, vision_projections, vision_attention, vision_other };
    pub var ns: [@typeInfo(Stage).@"enum".field_names.len]u64 = @splat(0);
    pub var enabled: ?bool = null;
    var last: u64 = 0;

    pub fn on() bool {
        if (enabled == null) enabled = @import("antfly_platform").env.getenvBool("ANTFLY_INKLING2_OPS_PROFILE");
        return enabled.?;
    }

    pub fn start(cb: *const ComputeBackend) void {
        if (!on() or plan_mod.PlanCompute.fromBackend(cb) != null) return;
        cb.synchronize() catch {};
        last = @import("antfly_platform").time.monotonicNs();
    }

    pub fn mark(cb: *const ComputeBackend, stage: Stage) void {
        if (!on() or plan_mod.PlanCompute.fromBackend(cb) != null) return;
        cb.synchronize() catch {};
        const now = @import("antfly_platform").time.monotonicNs();
        ns[@backingInt(stage)] += now -| last;
        last = now;
    }

    pub fn reset() void {
        ns = @splat(0);
    }

    pub fn print() void {
        if (!on()) return;
        std.debug.print("inkling2-ops profile ms:", .{});
        for (std.enums.values(Stage), ns) |stage, value| std.debug.print(" {s}={d:.1}", .{ @tagName(stage), @as(f64, @floatFromInt(value)) / 1e6 });
        std.debug.print("\n", .{});
    }
};

fn declinedAt(comptime src: std.builtin.SourceLocation) error{UnsupportedOperation} {
    std.log.err("inkling2 ops: declined op at {s}:{d}", .{ src.file, src.line });
    return error.UnsupportedOperation;
}

/// Temporaries of one step, freed together.
/// One sequence of a batched step and what the step keeps for it until it
/// commits.
const Lane = struct {
    seq: *Sequence,
    append: kv.Append,
    position: u32,
    page_ids: [2]?CT = .{ null, null },
    next: [visit_count][4]?CT = @splat(@splat(null)),

    fn freeNext(self: *Lane, cb: *const ComputeBackend) void {
        for (&self.next) |*kinds| for (kinds) |*maybe| if (maybe.*) |t| {
            cb.free(t);
            maybe.* = null;
        };
    }
};

const Step = struct {
    cb: *const ComputeBackend,
    /// The wrapped, unplanned backend: `cb` itself when the step is eager,
    /// or the plan's backing backend when `cb` is a plan's recording
    /// wrapper. `seq.page_tables` lives across forwards the way `seq.stack`
    /// and `seq.histories` do, but (unlike them) it is rebuilt from host
    /// bytes most steps, so its upload and the old table's free must happen
    /// here, outside the plan, or the plan would reclaim the fresh table at
    /// `plan.end()` as a dead local result, and freeing the already-reclaimed
    /// table next step would double-free it.
    raw_cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    model: *const Model,
    seq: *Sequence,
    append: *kv.Append,
    position: u32,
    /// Input rows of this step (one token each).
    rows: u32 = 1,
    /// A prompt append (`append`): every row commits, so no row-prefix
    /// windows are kept and attention runs once over all rows.
    wide: bool = false,
    row_ids: []u32 = &.{},
    temps: std.ArrayList(CT) = .empty,
    /// The step's next histories, adopted when it commits.
    next: [visit_count][4]?CT = @splat(@splat(null)),
    /// Steps of several rows only: each stencil's previous history followed
    /// by this step's input rows (`[3 + rows, channels]`, the sequence's
    /// window storage), so a commit of a prefix of the rows takes its
    /// history from rows `k .. k + 3`.
    windows: [visit_count][4]?CT = @splat(@splat(null)),
    /// Where the step copies the DSpark target features of its rows: the
    /// open residual block at each tap visit, then the final normalized
    /// hidden state (`[max_rows, hidden]` BF16 each).
    features: ?*const Features = null,
    tap: usize = 0,
    page_ids: [2]?CT = .{ null, null },
    depth: usize = 0,
    prelude_depth: usize = 0,
    /// The bank messages of the current loop pass, one tensor per query
    /// table (attention and expert streams, then key and value) holding a
    /// row for every looped layer's two queries. The bank changes only at
    /// a restore, so one mix per table serves every visit until the next.
    bank_pairs: [2]?CT = .{ null, null },
    bank_pairs_declined: bool = false,
    /// A batched step (`stepBatch`): one row per lane, lane `i` row `i`.
    /// Row-wise ops run once over all rows in the first lane's stack;
    /// attention, its head norms and the stencils run per lane on that
    /// lane's sequence. Empty for a step of one sequence.
    lanes: []Lane = &.{},

    fn keep(self: *Step, tensor: CT) !CT {
        errdefer self.cb.free(tensor);
        try self.temps.append(self.allocator, tensor);
        return tensor;
    }

    fn need(self: *Step, tensor: ?CT) !CT {
        return self.keep(tensor orelse return error.UnsupportedOperation);
    }

    /// Take a kept tensor back from the step's temporaries: the caller owns
    /// it from here.
    fn release(self: *Step, tensor: CT) !CT {
        for (self.temps.items, 0..) |t, index| if (t == tensor) {
            _ = self.temps.orderedRemove(index);
            return tensor;
        };
        return error.InvalidInkling2Context;
    }

    /// Each token's embedding row with its norm, BF16 `[tokens.len,
    /// hidden]`. The rows are gathered on the host, uploaded on the raw
    /// backend and copied into `seq.token_rows` there, before and outside
    /// the forward; under a plan that tensor is adopted by role, so one
    /// recording reads each step's rows. The norm runs on `self.cb`.
    fn tokenEmbeddings(self: *Step, tokens: []const u32) !CT {
        const model = self.model;
        const text = model.text;
        const width: usize = text.hidden_size;
        if (tokens.len > self.seq.max_append_rows) return error.InvalidInkling2Context;
        const fresh = try model.tokenRows(self.raw_cb, tokens);
        if (self.seq.token_upload) |old| self.raw_cb.free(old);
        self.seq.token_upload = fresh;
        if (!try self.raw_cb.copyElements(&.{ .dst = self.seq.token_rows, .dst_first = 0, .src = fresh, .src_first = 0, .count = tokens.len * width }))
            return error.UnsupportedOperation;
        const table = self.seq.token_rows;
        const source = if (plan_mod.PlanCompute.fromBackend(self.cb)) |plan| try self.keep(try plan.adoptAs(table, plan_mod.key("inkling2-token-rows", &.{}))) else table;
        const ids = try self.allocator.alloc(u32, tokens.len);
        defer self.allocator.free(ids);
        for (ids, 0..) |*id, index| id.* = @intCast(index);
        return self.needAt(@src(), try self.cb.indexedRowRms(&.{ .table = source, .gamma = model.embed_norm, .ids = ids, .table_rows = self.seq.max_append_rows, .width = text.hidden_size, .epsilon = text.rms_norm_eps }));
    }

    /// Host storage for `rows` stack row ids, valid until the step ends.
    fn rowIds(self: *Step) ![]u32 {
        if (self.row_ids.len != self.rows) {
            self.allocator.free(self.row_ids);
            self.row_ids = &.{};
            self.row_ids = try self.allocator.alloc(u32, self.rows);
        }
        return self.row_ids;
    }

    /// `need`, naming the call site of a declined op.
    fn needAt(self: *Step, comptime src: std.builtin.SourceLocation, tensor: ?CT) !CT {
        return self.keep(tensor orelse return declinedAt(src));
    }

    fn deinit(self: *Step) void {
        for (self.temps.items) |t| self.cb.free(t);
        self.temps.deinit(self.allocator);
        self.allocator.free(self.row_ids);
        self.row_ids = &.{};
        self.releaseBankMessages();
        for (self.next) |kinds| for (kinds) |maybe| if (maybe) |t| self.cb.free(t);
        for (self.windows) |kinds| for (kinds) |maybe| if (maybe) |t| self.cb.free(t);
    }

    fn releaseBankMessages(self: *Step) void {
        for (&self.bank_pairs) |*slot| if (slot.*) |t| {
            self.cb.free(t);
            slot.* = null;
        };
    }

    fn hidden(self: *const Step) u32 {
        return self.model.text.hidden_size;
    }

    fn row(self: *Step, tensor: CT, index: usize, cols: u32) !CT {
        return self.needAt(@src(), try self.cb.elementView(&.{ .tensor = tensor, .first = index * cols, .rows = 1, .cols = cols }));
    }

    fn rowsView(self: *Step, tensor: CT, first_row: usize, count: u32, cols: u32) !CT {
        return self.needAt(@src(), try self.cb.elementView(&.{ .tensor = tensor, .first = first_row * cols, .rows = count, .cols = cols }));
    }

    /// Slot `index` of the residual stack: the step's rows of that block.
    fn block(self: *Step, index: usize) !CT {
        if (self.rows == 1) return self.row(self.seq.stack, index, self.hidden());
        return self.rowsView(self.seq.stack, index * self.rows, self.rows, self.hidden());
    }

    /// The `[slots, rows, hidden]` stack a depth mix reads.
    fn stackBlocks(self: *Step) !CT {
        if (self.rows == 1) return self.seq.stack;
        return self.rowsView(self.seq.stack, 0, block_slots * self.rows, self.hidden());
    }

    fn bankBlock(self: *Step, index: usize) !CT {
        return self.rowsView(self.seq.bank, index * self.rows, self.rows, self.hidden());
    }

    fn copyRowsOf(self: *Step, dst: CT, dst_row: usize, src: CT, src_row: usize, rows: usize, width: usize) !void {
        if (!try self.cb.copyElements(&.{ .dst = dst, .dst_first = dst_row * width, .src = src, .src_first = src_row * width, .count = rows * width }))
            return declinedAt(@src());
    }

    fn copyRows(self: *Step, dst: CT, dst_row: usize, src: CT, src_row: usize, rows: usize) !void {
        const width = self.hidden();
        if (!try self.cb.copyElements(&.{ .dst = dst, .dst_first = dst_row * width, .src = src, .src_first = src_row * width, .count = rows * width }))
            return declinedAt(@src());
    }

    fn mix(self: *Step, last: CT, addend: ?CT, sources: usize, query: CT, gamma: ?CT) !CT {
        const text = self.model.text;
        return self.needAt(@src(), try self.cb.residualDepthMix(&.{
            .blocks = if (sources > 1) try self.stackBlocks() else null,
            .last = last,
            .addend = addend,
            .query = query,
            .sources = @intCast(sources),
            .rows = self.rows,
            .width = self.hidden(),
            .epsilon = 1e-6,
            .gamma = gamma,
            .norm_epsilon = text.rms_norm_eps,
        }));
    }

    fn controllerQuery(self: *Step, layer: usize, stream: checkpoint.ControllerStream) !CT {
        const table = if (stream == .k or stream == .v) self.model.cross_kv_queries else self.model.cross_queries;
        const lane: usize = @intFromBool(stream == .v or stream == .mlp);
        return self.row(table, 2 * (layer - self.model.text.loop_config.core_start) + lane, self.hidden());
    }

    /// The bank mix one controller of this visit reads, a row of the mix of
    /// its whole query table against the bank. Null where the backend
    /// mixes one query at a time.
    fn bankMessage(self: *Step, layer: usize, stream: checkpoint.ControllerStream) !?CT {
        if (self.bank_pairs_declined) return null;
        const keyed = stream == .k or stream == .v;
        const lane: usize = @intFromBool(stream == .v or stream == .mlp);
        const width = self.hidden();
        const slot = &self.bank_pairs[@intFromBool(keyed)];
        if (slot.* == null) {
            const table = if (keyed) self.model.cross_kv_queries else self.model.cross_queries;
            const loop = self.model.text.loop_config;
            const mixed = try self.cb.residualDepthMix(&.{
                .blocks = try self.bankBlock(0),
                .last = try self.bankBlock(1),
                .query = table,
                .query_count = 2 * @as(u32, loop.core_end - loop.core_start),
                .sources = 2,
                .rows = self.rows,
                .width = width,
                .epsilon = self.model.text.rms_norm_eps,
            }) orelse {
                self.bank_pairs_declined = true;
                return null;
            };
            slot.* = mixed;
        }
        const query_index = 2 * (layer - self.model.text.loop_config.core_start) + lane;
        if (self.rows == 1) return try self.row(slot.*.?, query_index, width);
        return try self.rowsView(slot.*.?, query_index * self.rows, self.rows, width);
    }

    /// The controller blend of a later pass: `destination` (the F32 stack
    /// mix) against the two banked blocks.
    /// A looped local layer's three attention controllers over its one
    /// mix, as one call where the backend has it (one row); null otherwise,
    /// and the caller runs them one by one.
    fn threeControllers(self: *Step, layer_index: usize, partial: CT, layer: anytype) !?CT {
        const query = layer.attn_query[0] orelse return error.InvalidInkling2Layer;
        const destination = try self.mix(partial, null, self.depth + 1, query, null);
        var controls: [3]@TypeOf(layer.controllers[0].?) = undefined;
        var queries: [3]CT = undefined;
        for ([_]checkpoint.ControllerStream{ .attn, .k, .v }, &controls, &queries) |stream, *w, *q| {
            w.* = layer.controllers[@backingInt(stream)] orelse return error.InvalidInkling2Layer;
            q.* = try self.controllerQuery(layer_index, stream);
        }
        const out = (try self.cb.gatedResidualThree(&.{
            .destination = destination,
            .bank_first = try self.row(self.seq.bank, 0, self.hidden()),
            .bank_second = try self.row(self.seq.bank, 1, self.hidden()),
            .query0 = queries[0],
            .query1 = queries[1],
            .query2 = queries[2],
            .down0 = controls[0].down,
            .down1 = controls[1].down,
            .down2 = controls[2].down,
            .gates0 = controls[0].gates,
            .gates1 = controls[1].gates,
            .gates2 = controls[2].gates,
            .gamma0 = layer.norms[0].?,
            .gamma1 = layer.norms[1].?,
            .gamma2 = layer.norms[2].?,
            .width = self.hidden(),
            .rank = self.model.text.loop_config.gate_rank,
            .epsilon = self.model.text.rms_norm_eps,
        })) orelse return null;
        return try self.keep(out);
    }

    fn controller(self: *Step, layer_index: usize, stream: checkpoint.ControllerStream, destination: CT, gamma: CT) !CT {
        const layer = &self.model.layers[layer_index];
        const weights_for = layer.controllers[@backingInt(stream)] orelse return error.InvalidInkling2Layer;
        Profile.mark(self.cb, .inputs);
        defer Profile.mark(self.cb, .controllers);
        return self.needAt(@src(), try self.cb.gatedResidual(&.{
            .destination = destination,
            .bank_first = if (self.rows == 1) try self.row(self.seq.bank, 0, self.hidden()) else try self.bankBlock(0),
            .bank_second = if (self.rows == 1) try self.row(self.seq.bank, 1, self.hidden()) else try self.bankBlock(1),
            .query = try self.controllerQuery(layer_index, stream),
            .message = try self.bankMessage(layer_index, stream),
            .down = weights_for.down,
            .gates = weights_for.gates,
            .gamma = gamma,
            .rows = self.rows,
            .width = self.hidden(),
            .rank = self.model.text.loop_config.gate_rank,
            .epsilon = self.model.text.rms_norm_eps,
        }));
    }

    /// One projection of `input` by a stack of matrices; `parts[i]` views
    /// the `widths[i]` outputs of the i-th, or stays null at width zero.
    fn project(self: *Step, input: CT, weight: CT, in_width: u32, widths: []const u32, parts: []?CT) !void {
        const format = self.model.attention_format;
        if (self.rows > 1) {
            // Output columns of a stacked projection are not contiguous
            // across rows: one projection stores each part as its own
            // `[rows, width]` plane where the backend has planes, otherwise
            // each part projects on its own rows of the stacked weight.
            // Every output is the same dot product either way.
            var ends: [8]u32 = undefined;
            var plane_count: usize = 0;
            var total_cols: u32 = 0;
            for (widths) |cols| if (cols != 0) {
                total_cols += cols;
                ends[plane_count] = total_cols;
                plane_count += 1;
            };
            if (try self.cb.bf16Linear(&.{ .input = input, .weight = weight, .rows = self.rows, .in_width = in_width, .out_width = total_cols, .plane_ends = ends[0..plane_count], .weight_format = format, .throughput_rows = self.wide })) |planar| {
                const stored = try self.keep(planar);
                var begin: usize = 0;
                for (parts, widths) |*part, cols| {
                    if (cols == 0) continue;
                    part.* = try self.needAt(@src(), try self.cb.elementView(&.{ .tensor = stored, .first = begin * self.rows, .rows = self.rows, .cols = cols }));
                    begin += cols;
                }
                return;
            }
            var first_row: usize = 0;
            for (parts, widths) |*part, cols| {
                if (cols == 0) continue;
                const row_cols: u32 = @intCast(denseRowElements(format, in_width));
                const rows_of = try self.rowsView(weight, first_row, cols, row_cols);
                part.* = try self.linearAs(input, rows_of, in_width, cols, false, format);
                first_row += cols;
            }
            return;
        }
        var total: u32 = 0;
        for (widths) |cols| total += cols;
        const projected = try self.linearAs(input, weight, in_width, total, false, format);
        var first: usize = 0;
        for (parts, widths) |*part, cols| {
            if (cols == 0) continue;
            part.* = try self.needAt(@src(), try self.cb.elementView(&.{ .tensor = projected, .first = first, .rows = 1, .cols = cols }));
            first += cols;
        }
    }

    /// The stacked query, key and value projection of a packed weight in
    /// one call: the query parts read `inputs[0]`, the key parts `inputs[1]`
    /// and the value parts `inputs[2]` (`widths` as `attend` lays them out:
    /// four query parts, two key parts, two value parts). Several rows store
    /// each part as its own plane.
    fn projectPacked(self: *Step, inputs: [3]CT, weight: CT, in_width: u32, widths: []const u32, parts: []?CT) !void {
        var ends: [8]u32 = undefined;
        var plane_count: usize = 0;
        var total: u32 = 0;
        var group_ends: [2]u32 = .{ 0, 0 };
        for (widths, 0..) |cols, index| {
            if (cols != 0) {
                total += cols;
                ends[plane_count] = total;
                plane_count += 1;
            }
            if (index == 3) group_ends[0] = total;
            if (index == 5) group_ends[1] = total;
        }
        const segmented = inputs[1] != inputs[0] or inputs[2] != inputs[0];
        const projected = try self.needAt(@src(), try self.cb.bf16Linear(&.{
            .input = inputs[0],
            .weight = weight,
            .weight_format = .bf16_packed,
            .rows = self.rows,
            .in_width = in_width,
            .out_width = total,
            .plane_ends = if (self.rows > 1) ends[0..plane_count] else &.{},
            .segment_second = if (segmented) inputs[1] else null,
            .segment_third = if (segmented) inputs[2] else null,
            .segment_ends = if (segmented) group_ends else .{ 0, 0 },
        }));
        var begin: usize = 0;
        for (parts, widths) |*part, cols| {
            if (cols == 0) continue;
            part.* = try self.needAt(@src(), try self.cb.elementView(&.{ .tensor = projected, .first = begin * self.rows, .rows = self.rows, .cols = cols }));
            begin += cols;
        }
    }

    fn linear(self: *Step, input: CT, weight: CT, in_width: u32, out_width: u32, f32_output: bool) !CT {
        return self.linearAs(input, weight, in_width, out_width, f32_output, .bf16);
    }

    fn linearAs(self: *Step, input: CT, weight: CT, in_width: u32, out_width: u32, f32_output: bool, format: ops.DenseWeightFormat) !CT {
        return self.needAt(@src(), try self.cb.bf16Linear(&.{ .input = input, .weight = weight, .rows = self.rows, .in_width = in_width, .out_width = out_width, .f32_output = f32_output, .weight_format = format, .throughput_rows = self.wide }));
    }

    /// `seq.histories[ordinal][kind]`'s plan identity: a fresh tensor every
    /// step (`tapConv` below replaces it after each `causalTapConv`, the
    /// way a decode step's previous token would), so it must be adopted by
    /// `role`, not by its own changing address, or its signature bakes in a
    /// divergence on every step (`PlanCompute.adoptAs`'s own doc comment:
    /// "a forward input that is a different tensor every forward"). Passed
    /// through unchanged when `self.cb` is not a plan's recording wrapper.
    fn historyRole(ordinal: usize, kind: usize) u64 {
        return plan_mod.key("inkling2-history", &.{ ordinal, kind });
    }

    fn adoptedHistory(self: *Step, ordinal: usize, kind: usize, tensor: CT) !CT {
        // Eager: the raw sequence tensor itself, untracked here (it must
        // outlive this step). Planned: a fresh per-step wrapper, so it is
        // kept and freed with this step's other temporaries, never the
        // sequence tensor it wraps.
        const plan = plan_mod.PlanCompute.fromBackend(self.cb) orelse return tensor;
        return try self.keep(try plan.adoptAs(tensor, historyRole(ordinal, kind)));
    }

    fn history(self: *Step, ordinal: usize, kind: usize) !?CT {
        if (self.position == 0) return null;
        return try self.adoptedHistory(ordinal, kind, self.seq.histories[ordinal][kind]);
    }

    fn adopt(self: *Step, ordinal: usize, kind: usize, tensor: CT) void {
        if (self.next[ordinal][kind]) |old| self.cb.free(old);
        self.next[ordinal][kind] = tensor;
    }

    /// Steps of several rows keep a view of each stencil's input rows, so a
    /// partial commit can take its next history from any prefix of the rows
    /// (`Rows.commit`) without copying anything during the step.
    fn keepWindow(self: *Step, ordinal: usize, kind: usize, input: CT, cols: u32) !void {
        if (self.rows == 1 or self.wide) return;
        const view = (try self.cb.elementView(&.{ .tensor = input, .first = 0, .rows = self.rows, .cols = cols })) orelse return declinedAt(@src());
        if (self.windows[ordinal][kind]) |old| self.cb.free(old);
        self.windows[ordinal][kind] = view;
    }

    fn tapConv(self: *Step, ordinal: usize, kind: usize, input: CT, weight: CT) !CT {
        if (self.lanes.len != 0) return self.tapConvLanes(ordinal, kind, input, weight);
        try self.keepWindow(ordinal, kind, input, self.hidden());
        const result = (try self.cb.causalTapConv(&.{
            .input = input,
            .weight = weight,
            .history = try self.adoptedHistory(ordinal, kind, self.seq.histories[ordinal][kind]),
            .rows = self.rows,
            .channels = self.hidden(),
            .head_size = self.hidden(),
            .valid_history = @min(3, self.position),
            .output_scale = 1.0 / @sqrt(@as(f32, 5.0)),
        })) orelse return declinedAt(@src());
        self.adopt(ordinal, kind, result.next_history);
        return self.keep(result.output);
    }

    /// `tapConv` of a batched step: each lane's row through its own
    /// history, gathered into the first lane's lane rows.
    fn tapConvLanes(self: *Step, ordinal: usize, kind: usize, input: CT, weight: CT) !CT {
        const width = self.hidden();
        const gathered = try self.rowsView(self.seq.lane_rows[kind - 2] orelse return error.InvalidInkling2Context, 0, self.rows, width);
        for (self.lanes, 0..) |*lane, index| {
            const result = (try self.cb.causalTapConv(&.{
                .input = try self.rowsView(input, index, 1, width),
                .weight = weight,
                .history = try self.adoptedLaneHistory(index, ordinal, kind),
                .rows = 1,
                .channels = width,
                .head_size = width,
                .valid_history = @min(3, lane.position),
                .output_scale = 1.0 / @sqrt(@as(f32, 5.0)),
            })) orelse return error.UnsupportedOperation;
            defer self.cb.free(result.output);
            if (lane.next[ordinal][kind]) |old| self.cb.free(old);
            lane.next[ordinal][kind] = result.next_history;
            try self.copyRowsOf(gathered, index, result.output, 0, 1, width);
        }
        return gathered;
    }

    fn laneHistoryRole(lane: usize, ordinal: usize, kind: usize) u64 {
        return plan_mod.key("inkling2-lane-history", &.{ lane, ordinal, kind });
    }

    fn adoptedLaneHistory(self: *Step, lane: usize, ordinal: usize, kind: usize) !CT {
        const tensor = self.lanes[lane].seq.histories[ordinal][kind];
        const plan = plan_mod.PlanCompute.fromBackend(self.cb) orelse return tensor;
        return try self.keep(try plan.adoptAs(tensor, laneHistoryRole(lane, ordinal, kind)));
    }

    fn adoptedLanePageIds(self: *Step, lane: usize, group_index: usize) !CT {
        const tensor = self.lanes[lane].page_ids[group_index].?;
        const plan = plan_mod.PlanCompute.fromBackend(self.cb) orelse return tensor;
        return try self.keep(try plan.adoptAs(tensor, plan_mod.key("inkling2-lane-page-ids", &.{ lane, group_index })));
    }

    /// Each lane's page tables, uploaded on the raw backend as
    /// `uploadPageIds` does for one sequence.
    fn uploadLanePageIds(self: *Step) !void {
        for (self.lanes) |*lane| {
            for ([_]Group{ .full, .sliding }, &lane.page_ids, 0..) |group, *slot, group_index| {
                const range = try lane.append.stagedRange(group);
                const ids = try self.allocator.alloc(i32, range.page_count);
                defer self.allocator.free(ids);
                for (ids, range.first_page..) |*id, logical|
                    id.* = @intCast(lane.append.pageId(group, logical) orelse return error.InvalidKvRange);
                try writePageIds(self.raw_cb, lane.seq, group_index, ids);
                slot.* = lane.seq.page_tables[group_index].?;
            }
        }
    }

    fn uploadPageIds(self: *Step) !void {
        for ([_]Group{ .full, .sliding }, &self.page_ids, 0..) |group, *slot, group_index| {
            const range = try self.append.stagedRange(group);
            const ids = try self.allocator.alloc(i32, range.page_count);
            defer self.allocator.free(ids);
            for (ids, range.first_page..) |*id, logical|
                id.* = @intCast(self.append.pageId(group, logical) orelse return error.InvalidKvRange);
            try writePageIds(self.raw_cb, self.seq, group_index, ids);
            slot.* = self.seq.page_tables[group_index].?;
        }
    }

    /// Write a group's page ids into its sequence's table when they changed.
    /// On the raw backend, not `self.cb`. The table was made with the
    /// sequence (`Sequence.initAppend`), as long as its longest range, so a
    /// recorded step reads every page's id at one fixed address.
    fn writePageIds(raw_cb: *const ComputeBackend, seq: *Sequence, group_index: usize, ids: []const i32) !void {
        const held = &seq.page_ids[group_index];
        if (std.mem.eql(i32, held.items, ids)) return;
        if (ids.len > try seq.pages.layout.pageCapacity(.full)) return error.InvalidKvRange;
        const table = seq.page_tables[group_index].?;
        const fresh = (try raw_cb.fromConstantBytes(std.mem.sliceAsBytes(ids), .i32, &.{@intCast(ids.len)})) orelse return declinedAt(@src());
        defer raw_cb.free(fresh);
        if (!try raw_cb.copyElements(&.{ .dst = table, .dst_first = 0, .src = fresh, .src_first = 0, .count = ids.len })) return declinedAt(@src());
        held.clearRetainingCapacity();
        try held.appendSlice(seq.allocator, ids);
    }

    /// `seq.page_tables[group]`'s plan identity: one tensor for the
    /// sequence's life, which `uploadPageIds` rewrites in place when a page
    /// opens.
    fn pageIdsRole(group_index: usize) u64 {
        return plan_mod.key("inkling2-page-ids", &.{group_index});
    }

    fn adoptedPageIds(self: *Step, group_index: usize) !CT {
        const tensor = self.page_ids[group_index].?;
        const plan = plan_mod.PlanCompute.fromBackend(self.cb) orelse return tensor;
        return try self.keep(try plan.adoptAs(tensor, pageIdsRole(group_index)));
    }

    fn advance(self: *Step, visit: checkpoint.Visit) !void {
        switch (visit.preludeAction(self.model.text.loop_config.core_start)) {
            .none => {},
            .save => {
                self.prelude_depth = self.depth;
                try self.copyRows(self.seq.prelude, 0, self.seq.stack, self.depth * self.rows, self.rows);
            },
            .restore => {
                if (self.depth != self.prelude_depth + 2) return error.InvalidResidualSchedule;
                try self.copyRows(self.seq.bank, 0, self.seq.stack, (self.prelude_depth + 1) * self.rows, 2 * self.rows);
                self.releaseBankMessages();
                self.depth = self.prelude_depth;
                try self.copyRows(self.seq.stack, self.depth * self.rows, self.seq.prelude, 0, self.rows);
            },
        }
    }

    /// Copy the open residual block into the next DSpark target feature
    /// plane when this visit is one of the drafter's taps.
    fn captureTap(self: *Step, ordinal: usize) !void {
        const features = self.features orelse return;
        if (self.tap >= features.taps.len or ordinal != features.taps[self.tap]) return;
        try self.copyRows(features.planes[self.tap], 0, self.seq.stack, self.depth * self.rows, self.rows);
        self.tap += 1;
    }

    /// The query heads normed, and the relative heads normed as
    /// `[heads * rows, d_rel]`. The two planes share rows, heads and
    /// position, so they go in one launch where the backend pairs them (each
    /// plane keeps its own call's bits), as the resident decoder norms them.
    fn headNorms(self: *Step, q_request: ops.LogScaledHeadNormRequest, r_request: ops.LogScaledHeadNormRequest) !struct { CT, CT } {
        const rows = q_request.rows;
        const q_width = q_request.heads * q_request.dim;
        var pair = q_request;
        pair.second_input = r_request.input;
        pair.second_gamma = r_request.gamma;
        pair.second_dim = r_request.dim;
        pair.second_clip = r_request.clip;
        if (try self.cb.logScaledHeadNorm(&pair)) |both| {
            _ = try self.keep(both);
            return .{
                try self.needAt(@src(), try self.cb.elementView(&.{ .tensor = both, .first = 0, .rows = rows, .cols = q_width })),
                try self.needAt(@src(), try self.cb.elementView(&.{ .tensor = both, .first = @as(usize, rows) * q_width, .rows = r_request.heads * rows, .cols = r_request.dim })),
            };
        }
        const q_norm = try self.needAt(@src(), try self.cb.logScaledHeadNorm(&q_request));
        const r_norm = try self.needAt(@src(), try self.cb.logScaledHeadNorm(&r_request));
        return .{ q_norm, try self.needAt(@src(), try self.cb.elementView(&.{ .tensor = r_norm, .first = 0, .rows = r_request.heads * rows, .cols = r_request.dim })) };
    }

    fn attention(self: *Step, visit: checkpoint.Visit, ordinal: usize) !CT {
        const text = self.model.text;
        const index = visit.weight_layer;
        const layer = &self.model.layers[index];
        const looped = visit.pass > 0;
        const hidden_width = self.hidden();
        const partial = try self.block(self.depth);
        const streams = [_]checkpoint.ControllerStream{ .attn, .k, .v };
        var inputs: [3]CT = undefined;
        var shared_mix: ?CT = null;
        const three = if (looped and layer.local and index != 0 and self.rows == 1)
            try self.threeControllers(index, partial, layer)
        else
            null;
        if (three) |outputs| for (&inputs, 0..) |*input, channel| {
            input.* = try self.rowsView(outputs, channel, 1, hidden_width);
        };
        for (&inputs, 0..) |*input, channel| {
            if (three != null) break;
            if (layer.local and channel > 0 and !looped) {
                input.* = inputs[0];
                continue;
            }
            const gamma = layer.norms[channel].?;
            if (index == 0) {
                // Consecutive rows of the stack, which backends norm in
                // one pass.
                var few: [max_step_rows]u32 = undefined;
                const ids = if (self.rows <= max_step_rows) few[0..self.rows] else try self.rowIds();
                for (ids, 0..) |*id, r| id.* = @intCast(self.depth * self.rows + r);
                input.* = try self.needAt(@src(), try self.cb.indexedRowRms(&.{ .table = self.seq.stack, .gamma = gamma, .ids = ids, .table_rows = block_slots * self.seq.max_append_rows, .width = hidden_width, .epsilon = text.rms_norm_eps }));
                continue;
            }
            const query = layer.attn_query[if (layer.local) 0 else channel] orelse return error.InvalidInkling2Layer;
            if (looped) {
                // Local layers mix once and feed all three controllers.
                const destination = if (layer.local and channel > 0) shared_mix.? else try self.mix(partial, null, self.depth + 1, query, null);
                shared_mix = destination;
                input.* = try self.controller(index, streams[channel], destination, gamma);
            } else {
                input.* = try self.mix(partial, null, self.depth + 1, query, gamma);
            }
        }

        Profile.mark(self.cb, .inputs);
        _ = memory_site.enterSite(.projections);
        const heads: u32 = text.num_attention_heads;
        const q_width = heads * @as(u32, text.head_dim);
        const kv_width = @as(u32, text.num_key_value_heads) * text.head_dim;
        const r_width = heads * @as(u32, text.d_rel);
        // Output rows of one projection are independent, so the slices of
        // a stacked projection equal separate projections of the same input.
        const dynamic_width: u32 = if (layer.local) 0 else kv_width / text.head_dim * text.sconv_kernel_size;
        const widths = [_]u32{ q_width, r_width, q_width, heads, kv_width, dynamic_width, kv_width, dynamic_width };
        var parts: [widths.len]?CT = @splat(null);
        // Several rows store a projection's parts as planes, at most six a
        // call: one projection per input group.
        if (self.model.attention_format == .bf16_packed) {
            try self.projectPacked(inputs, layer.projections, hidden_width, &widths, &parts);
        } else if (self.rows == 1 and inputs[1] == inputs[0] and inputs[2] == inputs[0]) {
            try self.project(inputs[0], layer.projections, hidden_width, &widths, &parts);
        } else {
            try self.project(inputs[0], layer.query, hidden_width, widths[0..4], parts[0..4]);
            try self.project(inputs[1], layer.key, hidden_width, widths[4..6], parts[4..6]);
            try self.project(inputs[2], layer.value, hidden_width, widths[6..8], parts[6..8]);
        }
        Profile.mark(self.cb, .projections);
        const q = parts[0].?;
        const r = parts[1].?;
        const gate = parts[2].?;
        const sink = parts[3].?;
        const k = parts[4].?;
        const k_dynamic = parts[5];
        const v = parts[6].?;
        const v_dynamic = parts[7];
        const log_floor: u32 = if (layer.local) 0 else text.log_scaling_n_floor;
        if (self.lanes.len != 0) return self.attentionLanes(visit, ordinal, layer, log_floor, parts);
        const q_request: ops.LogScaledHeadNormRequest = .{ .input = q, .gamma = layer.q_scale, .rows = self.rows, .heads = heads, .dim = text.head_dim, .position = self.position, .log_floor = log_floor, .log_alpha = text.log_scaling_alpha, .clip = text.qk_l2_clip_threshold, .epsilon = text.rms_norm_eps };
        const r_request: ops.LogScaledHeadNormRequest = .{ .input = r, .gamma = layer.r_scale, .rows = self.rows, .heads = heads, .dim = text.d_rel, .position = self.position, .log_floor = log_floor, .log_alpha = text.log_scaling_alpha, .clip = text.rel_l2_clip_threshold, .epsilon = text.rms_norm_eps };
        const q_norm, const r_heads = try self.headNorms(q_request, r_request);
        const relative = try self.needAt(@src(), try self.cb.bf16Linear(&.{ .input = r_heads, .weight = layer.relative_basis, .rows = heads * self.rows, .in_width = text.d_rel, .out_width = text.rel_extent, .throughput_rows = self.wide }));

        const group_index: usize = @intFromBool(visit.group == .sliding);
        const pair = self.seq.planes[group_index][visit.slot];
        try self.keepWindow(ordinal, 0, k, kv_width);
        try self.keepWindow(ordinal, 1, v, kv_width);
        const range = try self.append.stagedRange(visit.group);
        var request: ops.PagedRelativeAttentionRequest = .{
            .query = q_norm,
            .relative = relative,
            .sinks = sink,
            .gates = gate,
            .key = k,
            .value = v,
            .key_taps = layer.k_taps,
            .value_taps = layer.v_taps,
            .key_dynamic_taps = k_dynamic,
            .value_dynamic_taps = v_dynamic,
            .key_history = try self.history(ordinal, 0),
            .value_history = try self.history(ordinal, 1),
            .key_pages = pair[0],
            .value_pages = pair[1],
            .page_ids = try self.adoptedPageIds(group_index),
            .range = range,
            .format = self.seq.config.format(visit.group),
            .attention = .{
                .rows = self.rows,
                .start = self.position,
                .q_heads = heads,
                .kv_heads = text.num_key_value_heads,
                .window = if (layer.local) text.sliding_window_size else 0,
                .relative_extent = text.rel_extent,
                .score_scale = 1.0 / @sqrt(@as(f32, @floatFromInt(text.head_dim))),
            },
            .conv_output_scale = if (layer.local) 1.0 / @sqrt(@as(f32, 5.0)) else 1.0 / 3.0,
            .key_clip = text.qk_l2_clip_threshold,
            .epsilon = text.rms_norm_eps,
        };
        const wide_by_rows = self.wide and test_wide_attention_by_rows;
        if (self.rows == 1 or (self.wide and !wide_by_rows) or !attentionRowByRow()) {
            Profile.mark(self.cb, .projections);
            _ = memory_site.enterSite(.attention);
            const result = (try self.cb.pagedRelativeAttention(&request)) orelse return declinedAt(@src());
            const heads_out = try self.keep(result.output);
            self.adopt(ordinal, 0, result.next_key_history);
            self.adopt(ordinal, 1, result.next_value_history);
            Profile.mark(self.cb, .attention);
            _ = memory_site.enterSite(.projections);
            const out = try self.linearAs(heads_out, layer.out, q_width, self.hidden(), false, self.model.attention_format);
            Profile.mark(self.cb, .output);
            return out;
        }
        // One attention call per row, each the call a one-row decode step at
        // that position would make: the K/V stencil carries its history from
        // row to row and each row sees keys through its own position.
        // A test's wide append attended row by row has no several-row
        // scratch of its own (the sequence takes one-row steps).
        const heads_out = if (wide_by_rows)
            try self.keep(try zerosBf16(self.cb, self.allocator, self.rows, q_width))
        else
            try self.rowsView(self.seq.attention_rows orelse return error.InvalidInkling2Context, 0, self.rows, q_width);
        for (0..self.rows) |row_index| {
            var one = request;
            one.query = try self.rowsView(q_norm, row_index, 1, q_width);
            one.relative = try self.rowsView(relative, row_index * heads, heads, text.rel_extent);
            one.sinks = try self.rowsView(sink, row_index, 1, heads);
            one.gates = try self.rowsView(gate, row_index, 1, q_width);
            one.key = try self.rowsView(k, row_index, 1, kv_width);
            one.value = try self.rowsView(v, row_index, 1, kv_width);
            if (k_dynamic) |t| one.key_dynamic_taps = try self.rowsView(t, row_index, 1, dynamic_width);
            if (v_dynamic) |t| one.value_dynamic_taps = try self.rowsView(t, row_index, 1, dynamic_width);
            if (row_index != 0) {
                one.key_history = self.next[ordinal][0];
                one.value_history = self.next[ordinal][1];
            }
            one.range.visible_end = self.position + row_index + 1;
            one.range.page_count = (one.range.visible_end - 1) / page_tokens + 1 - one.range.first_page;
            one.attention.rows = 1;
            one.attention.start = @intCast(self.position + row_index);
            const result = (try self.cb.pagedRelativeAttention(&one)) orelse return declinedAt(@src());
            defer self.cb.free(result.output);
            self.adopt(ordinal, 0, result.next_key_history);
            self.adopt(ordinal, 1, result.next_value_history);
            try self.copyRowsOf(heads_out, row_index, result.output, 0, 1, q_width);
        }
        return self.linearAs(heads_out, layer.out, q_width, self.hidden(), false, self.model.attention_format);
    }

    /// Attention of a batched step: each lane's row with its own position,
    /// pages and K/V histories, the call a one-row step of that lane makes;
    /// the output projection runs once over all rows.
    fn attentionLanes(self: *Step, visit: checkpoint.Visit, ordinal: usize, layer: anytype, log_floor: u32, parts: anytype) !CT {
        const text = self.model.text;
        const heads: u32 = text.num_attention_heads;
        const q_width = heads * @as(u32, text.head_dim);
        const kv_width = @as(u32, text.num_key_value_heads) * text.head_dim;
        const r_width = heads * @as(u32, text.d_rel);
        const dynamic_width: u32 = if (layer.local) 0 else kv_width / text.head_dim * text.sconv_kernel_size;
        const group_index: usize = @intFromBool(visit.group == .sliding);
        const heads_out = try self.rowsView(self.seq.attention_rows orelse return error.InvalidInkling2Context, 0, self.rows, q_width);
        Profile.mark(self.cb, .projections);
        _ = memory_site.enterSite(.attention);
        for (self.lanes, 0..) |*lane, index| {
            const q = try self.rowsView(parts[0].?, index, 1, q_width);
            const r = try self.rowsView(parts[1].?, index, 1, r_width);
            const q_norm, const r_heads = try self.headNorms(
                .{ .input = q, .gamma = layer.q_scale, .rows = 1, .heads = heads, .dim = text.head_dim, .position = lane.position, .log_floor = log_floor, .log_alpha = text.log_scaling_alpha, .clip = text.qk_l2_clip_threshold, .epsilon = text.rms_norm_eps },
                .{ .input = r, .gamma = layer.r_scale, .rows = 1, .heads = heads, .dim = text.d_rel, .position = lane.position, .log_floor = log_floor, .log_alpha = text.log_scaling_alpha, .clip = text.rel_l2_clip_threshold, .epsilon = text.rms_norm_eps },
            );
            const relative = try self.need(try self.cb.bf16Linear(&.{ .input = r_heads, .weight = layer.relative_basis, .rows = heads, .in_width = text.d_rel, .out_width = text.rel_extent }));
            const pair = lane.seq.planes[group_index][visit.slot];
            const first = lane.position == 0;
            const request: ops.PagedRelativeAttentionRequest = .{
                .query = q_norm,
                .relative = relative,
                .sinks = try self.rowsView(parts[3].?, index, 1, heads),
                .gates = try self.rowsView(parts[2].?, index, 1, q_width),
                .key = try self.rowsView(parts[4].?, index, 1, kv_width),
                .value = try self.rowsView(parts[6].?, index, 1, kv_width),
                .key_taps = layer.k_taps,
                .value_taps = layer.v_taps,
                .key_dynamic_taps = if (parts[5]) |t| try self.rowsView(t, index, 1, dynamic_width) else null,
                .value_dynamic_taps = if (parts[7]) |t| try self.rowsView(t, index, 1, dynamic_width) else null,
                .key_history = if (first) null else try self.adoptedLaneHistory(index, ordinal, 0),
                .value_history = if (first) null else try self.adoptedLaneHistory(index, ordinal, 1),
                .key_pages = pair[0],
                .value_pages = pair[1],
                .page_ids = try self.adoptedLanePageIds(index, group_index),
                .range = try lane.append.stagedRange(visit.group),
                .format = lane.seq.config.format(visit.group),
                .attention = .{
                    .rows = 1,
                    .start = lane.position,
                    .q_heads = heads,
                    .kv_heads = text.num_key_value_heads,
                    .window = if (layer.local) text.sliding_window_size else 0,
                    .relative_extent = text.rel_extent,
                    .score_scale = 1.0 / @sqrt(@as(f32, @floatFromInt(text.head_dim))),
                },
                .conv_output_scale = if (layer.local) 1.0 / @sqrt(@as(f32, 5.0)) else 1.0 / 3.0,
                .key_clip = text.qk_l2_clip_threshold,
                .epsilon = text.rms_norm_eps,
            };
            const result = (try self.cb.pagedRelativeAttention(&request)) orelse return error.UnsupportedOperation;
            defer self.cb.free(result.output);
            for ([_]CT{ result.next_key_history, result.next_value_history }, 0..) |next, kind| {
                if (lane.next[ordinal][kind]) |old| self.cb.free(old);
                lane.next[ordinal][kind] = next;
            }
            try self.copyRowsOf(heads_out, index, result.output, 0, 1, q_width);
        }
        Profile.mark(self.cb, .attention);
        _ = memory_site.enterSite(.projections);
        const out = try self.linearAs(heads_out, layer.out, q_width, self.hidden(), false, self.model.attention_format);
        Profile.mark(self.cb, .output);
        return out;
    }

    fn experts(self: *Step, index: usize, input: CT) !CT {
        const text = self.model.text;
        const layer = &self.model.layers[index];
        const logits = try self.linear(input, layer.router, self.hidden(), text.n_routed_experts, true);
        const routes = (try self.cb.moeSelectRoutesTensor(&.{
            .layer_index = index,
            .router_logits = logits,
            .total = self.rows,
            .num_experts = text.n_routed_experts,
            .top_k = text.num_experts_per_tok,
            .scoring = .biased_sigmoid,
            .route_bias = layer.router_bias,
            .route_scale = text.route_scale,
        })) orelse return declinedAt(@src());
        _ = try self.keep(routes.ids);
        _ = try self.keep(routes.weights);
        Profile.mark(self.cb, .router);
        defer Profile.mark(self.cb, .experts);
        return self.needAt(@src(), try self.cb.moeRoutedExperts(&.{
            .layer_index = index,
            .input = input,
            .route_ids = routes.ids,
            .route_weights = routes.weights,
            .w1 = layer.gate_up.values,
            .w3 = layer.gate_up.values,
            .w2 = layer.down.values,
            .expert_scale = null,
            .total = self.rows,
            .hidden_size = text.hidden_size,
            .inter_size = text.intermediate_size,
            .num_experts = text.n_routed_experts,
            .top_k = text.num_experts_per_tok,
            .activation = .silu,
            .block_scaled_format = layer.format,
            .gate_up_scales = layer.gate_up.scales,
            .gate_up_amax = layer.gate_up.amax,
            .gate_up_denominator = layer.gate_up.denominator,
            .down_scales = layer.down.scales,
            .down_amax = layer.down.amax,
            .down_denominator = layer.down.denominator,
            .gate_cap = text.mlp_gate_softcap,
            .up_cap = text.mlp_up_softcap,
        }));
    }

    fn visitLayer(self: *Step, visit: checkpoint.Visit, ordinal: usize) !void {
        const text = self.model.text;
        const index = visit.weight_layer;
        const layer = &self.model.layers[index];
        const mark = self.temps.items.len;
        const previous_site = memory_site.enterSite(.residual_mixes);
        defer _ = memory_site.enterSite(previous_site);
        const projected = try self.attention(visit, ordinal);
        const attn = try self.tapConv(ordinal, 2, projected, layer.attn_taps);
        Profile.mark(self.cb, .convolution);
        _ = memory_site.enterSite(.residual_mixes);
        const boundary = index % text.n_layers_per_attn_res_block == 0;
        const completed = self.depth + @intFromBool(boundary);
        const previous = if (boundary) null else try self.block(self.depth);
        const expert_input = if (visit.pass > 0)
            try self.controller(index, .mlp, try self.mix(attn, previous, completed + 1, layer.mlp_query, null), layer.mlp_norm)
        else
            try self.mix(attn, previous, completed + 1, layer.mlp_query, layer.mlp_norm);
        Profile.mark(self.cb, .inputs);
        _ = memory_site.enterSite(.routed_experts);
        const expert_output = try self.experts(index, expert_input);
        _ = memory_site.enterSite(.residual_mixes);
        const mlp = try self.tapConv(ordinal, 3, expert_output, layer.mlp_taps);
        Profile.mark(self.cb, .convolution);
        const sum = try self.needAt(@src(), try self.cb.residualSum3(&.{
            .previous = if (boundary) null else try self.block(completed),
            .a = attn,
            .b = mlp,
            .values = self.hidden() * self.rows,
        }));
        try self.copyRows(self.seq.stack, completed * self.rows, sum, 0, self.rows);
        Profile.mark(self.cb, .stack);
        self.depth = completed;
        // The visit's results are in the stack and the next histories, so
        // its temporaries go back now: a backend that reuses released
        // buffers within a frame then serves the next visit from them
        // instead of allocating a step's worth of outputs.
        for (self.temps.items[mark..]) |t| self.cb.free(t);
        self.temps.shrinkRetainingCapacity(mark);
    }
};

/// Where a step copies the DSpark drafter's target features: the open
/// residual block entering visits `taps`, then the final normalized hidden
/// state, each into rows `0 .. rows` of a `[max_rows, hidden]` BF16 plane.
pub const Features = struct {
    taps: [3]u8,
    planes: [4]CT,
};

/// A step of one or more input rows whose KV append and histories are still
/// pending: `commit` keeps a prefix of its rows (a speculative verification
/// keeps the rows whose inputs the target confirmed) and `deinit` drops the
/// rest.
pub const Rows = struct {
    cb: *const ComputeBackend,
    seq: *Sequence,
    append: kv.Append,
    rows: u32,
    /// F32 soft-capped logits `[rows, unpadded_vocab_size]`, owned here
    /// until `takeLogits`.
    logits: ?CT,
    /// With `Head.hidden`, the normalized BF16 rows `[rows, hidden]` the
    /// head reads, instead of logits.
    hidden: ?CT = null,
    next: [visit_count][4]?CT,
    windows: [visit_count][4]?CT,
    /// Channels of each stencil kind: key, value, attention, expert.
    widths: [4]u32,
    committed: bool = false,

    pub fn takeLogits(self: *Rows) CT {
        const logits = self.logits.?;
        self.logits = null;
        return logits;
    }

    /// Keep the first `count` rows: their KV pages, and as each stencil's
    /// history the newest three of the previous history and those rows.
    pub fn commit(self: *Rows, count: u32) !void {
        if (self.committed or count == 0 or count > self.rows) return error.InvalidInkling2Context;
        const cb = self.cb;
        const seq = self.seq;
        if (count == self.rows) {
            self.append.commit();
            for (&seq.histories, &self.next) |*kinds, *next| for (kinds, next) |*history, *candidate| if (candidate.*) |tensor| {
                cb.free(history.*);
                history.* = tensor;
                candidate.* = null;
            };
        } else {
            try self.append.commitPrefix(count);
            // The next history is rows `count .. count + 3` of `[history;
            // inputs]`: the inputs alone from three rows on, otherwise a
            // copy into this side's window, all in one frame.
            const framed = count < 3 and try cb.decoderRuntimeBeginFrame();
            errdefer if (framed) cb.decoderRuntimeCancelFrame() catch {};
            for (&seq.histories, &self.windows, &seq.windows[seq.window_side]) |*kinds, *inputs, *windows| for (kinds, inputs, windows, self.widths) |*history, input, window, cols| if (input) |rows| {
                const width: usize = cols;
                const kept = if (count >= 3)
                    (try cb.elementView(&.{ .tensor = rows, .first = (count - 3) * width, .rows = 3, .cols = cols })) orelse return error.UnsupportedOperation
                else blk: {
                    const target = window orelse return error.InvalidInkling2Context;
                    const old_rows = 3 - count;
                    if (!try cb.copyElements(&.{ .dst = target, .dst_first = 0, .src = history.*, .src_first = count * width, .count = old_rows * width }) or
                        !try cb.copyElements(&.{ .dst = target, .dst_first = old_rows * width, .src = rows, .src_first = 0, .count = count * width }))
                        return declinedAt(@src());
                    break :blk (try cb.elementView(&.{ .tensor = target, .first = 0, .rows = 3, .cols = cols })) orelse return declinedAt(@src());
                };
                cb.free(history.*);
                history.* = kept;
            };
            if (framed) try cb.decoderRuntimeSubmitAndWaitFrame();
            for (&self.next) |*kinds| for (kinds) |*candidate| if (candidate.*) |tensor| {
                cb.free(tensor);
                candidate.* = null;
            };
        }
        if (self.rows > 1) seq.window_side ^= 1;
        self.committed = true;
    }

    pub fn deinit(self: *Rows) void {
        // After a commit this releases only the staging metadata, which a
        // step of more pages than the staging keeps inline allocates.
        self.append.abort();
        if (self.logits) |t| self.cb.free(t);
        if (self.hidden) |t| self.cb.free(t);
        for (&self.windows) |*kinds| for (kinds) |*view| if (view.*) |t| {
            self.cb.free(t);
            view.* = null;
        };
        for (&self.next) |*kinds| for (kinds) |*candidate| if (candidate.*) |tensor| {
            self.cb.free(tensor);
            candidate.* = null;
        };
    }
};

/// Run `tokens` (at most `seq.max_rows`) as one step of that many rows at the
/// sequence's next positions. Each row's logits equal the logits a one-row
/// step of that token at that position returns where the backend's
/// several-row ops compute each row as their one-row form does. Nothing is
/// committed until `Rows.commit`.
/// What a step returns: the vocabulary's logits, or the normalized rows for
/// `greedyRows` (a backend that chooses greedily without writing logits).
pub const Head = enum { logits, hidden };

pub fn stepRows(cb: *const ComputeBackend, allocator: std.mem.Allocator, model: *const Model, seq: *Sequence, tokens: []const u32, features: ?*const Features) !Rows {
    return stepRowsHead(cb, allocator, model, seq, tokens, features, .logits);
}

pub fn stepRowsHead(cb: *const ComputeBackend, allocator: std.mem.Allocator, model: *const Model, seq: *Sequence, tokens: []const u32, features: ?*const Features, head: Head) !Rows {
    const text = model.text;
    if (tokens.len == 0 or tokens.len > seq.max_rows) return error.InvalidInkling2Context;
    for (tokens) |token| if (token >= text.unpadded_vocab_size) return error.InvalidInkling2Token;
    const rows: u32 = @intCast(tokens.len);
    var result: Rows = .{ .cb = cb, .seq = seq, .append = try seq.pages.prepareAppend(rows), .rows = rows, .logits = null, .next = @splat(@splat(null)), .windows = @splat(@splat(null)), .widths = .{
        @as(u32, text.num_key_value_heads) * text.head_dim, @as(u32, text.num_key_value_heads) * text.head_dim, text.hidden_size, text.hidden_size,
    } };
    errdefer result.deinit();
    var state: Step = .{ .cb = cb, .raw_cb = cb, .allocator = allocator, .model = model, .seq = seq, .append = &result.append, .position = @intCast(seq.position()), .rows = rows, .features = features };
    defer state.deinit();
    try state.uploadPageIds();
    // One backend frame for the step where the backend has frames (Metal):
    // the device starts each visit while the host encodes the next.
    const framed = try cb.decoderRuntimeBeginFrame();
    errdefer if (framed) cb.decoderRuntimeCancelFrame() catch {};
    const embedded = try state.tokenEmbeddings(tokens);
    try state.copyRows(seq.stack, 0, embedded, 0, rows);
    for (model.schedule, 0..) |visit, ordinal| {
        // One compute encoder per visit rather than one per kernel.
        const scoped = framed and try cb.decoderRuntimeBeginPlannedComputeScope();
        {
            defer if (scoped) cb.decoderRuntimeEndPlannedComputeScope();
            try state.advance(visit);
            try state.captureTap(ordinal);
            try state.visitLayer(visit, ordinal);
        }
        if (framed) cb.decoderRuntimeStreamFrame();
    }
    if (state.depth + 1 != block_slots) return error.InvalidResidualSchedule;
    const normalized = try state.mix(try state.block(state.depth), null, state.depth + 1, model.output_query, model.final_norm);
    if (features) |f| try state.copyRows(f.planes[3], 0, normalized, 0, rows);
    if (head == .hidden) {
        result.hidden = try state.release(normalized);
    } else result.logits = (try cb.bf16Linear(&.{
        .input = normalized,
        .weight = model.unembed,
        .weight_format = model.unembed_format,
        .rows = rows,
        .in_width = text.hidden_size,
        .out_width = text.unpadded_vocab_size,
        .f32_output = true,
        .softcap = text.final_logit_softcapping,
    })) orelse return declinedAt(@src());
    if (framed) try cb.decoderRuntimeSubmitAndWaitFrame();
    result.next = state.next;
    state.next = @splat(@splat(null));
    result.windows = state.windows;
    state.windows = @splat(@splat(null));
    return result;
}

/// The most sequences one batched step (`stepBatch`) takes.
pub const max_batch_lanes = 4;

/// A batched step whose KV appends and histories are still pending:
/// `commit` keeps every lane's row, `deinit` drops what is uncommitted.
pub const BatchRows = struct {
    cb: *const ComputeBackend,
    lanes: [max_batch_lanes]Lane = undefined,
    count: usize = 0,
    /// F32 soft-capped logits `[lanes, unpadded_vocab_size]`, lane `i` in
    /// row `i`, owned here until `takeLogits`.
    logits: ?CT = null,
    /// With `Head.hidden`: the normalized rows `[lanes, hidden]` instead of
    /// the logits, for `greedy`.
    hidden: ?CT = null,
    committed: bool = false,

    /// Each lane's greedy token: on the backend's greedy head from the
    /// normalized rows (`Head.hidden`), as a one-row step chooses, or from
    /// the logits.
    pub fn greedy(self: *const BatchRows, allocator: std.mem.Allocator, model: *const Model) ![]u32 {
        return greedyOf(self.cb, allocator, model, @intCast(self.count), self.logits, self.hidden);
    }

    pub fn takeLogits(self: *BatchRows) CT {
        const logits = self.logits.?;
        self.logits = null;
        return logits;
    }

    pub fn commit(self: *BatchRows) !void {
        if (self.committed) return error.InvalidInkling2Context;
        for (self.lanes[0..self.count]) |*lane| {
            lane.append.commit();
            adoptHistories(self.cb, lane.seq, &lane.next);
        }
        self.committed = true;
    }

    pub fn deinit(self: *BatchRows) void {
        for (self.lanes[0..self.count]) |*lane| {
            lane.append.abort();
            lane.freeNext(self.cb);
        }
        if (self.logits) |t| self.cb.free(t);
        if (self.hidden) |t| self.cb.free(t);
    }
};

/// One token for each of up to `max_batch_lanes` sequences in one step,
/// lane `i` taking `tokens[i]` at its own next position. Each lane's
/// logits equal a one-row step of that sequence where the row-wise ops
/// compute each row as their one-row form does. The first lane's sequence
/// holds the step's stack, so it takes several-row steps (`initRows` or
/// `initAppend` with `max_rows` at least the lane count). Nothing is
/// committed until `BatchRows.commit`.
pub fn stepBatch(cb: *const ComputeBackend, allocator: std.mem.Allocator, model: *const Model, lanes: []const *Sequence, tokens: []const u32) !BatchRows {
    return stepBatchHead(cb, allocator, model, lanes, tokens, .logits);
}

/// `stepBatch` stopping where `head` says: `.hidden` keeps the normalized
/// rows for `BatchRows.greedy`.
pub fn stepBatchHead(cb: *const ComputeBackend, allocator: std.mem.Allocator, model: *const Model, lanes: []const *Sequence, tokens: []const u32, head: Head) !BatchRows {
    const text = model.text;
    if (lanes.len == 0 or lanes.len > max_batch_lanes or tokens.len != lanes.len or lanes[0].max_rows < lanes.len) return error.InvalidInkling2Context;
    for (lanes, 0..) |seq, index| {
        if (std.mem.indexOfScalar(*Sequence, lanes[0..index], seq) != null) return error.InvalidInkling2Context;
    }
    for (tokens) |token| if (token >= text.unpadded_vocab_size) return error.InvalidInkling2Token;
    const rows: u32 = @intCast(lanes.len);
    var result: BatchRows = .{ .cb = cb };
    errdefer result.deinit();
    for (lanes) |seq| {
        result.lanes[result.count] = .{ .seq = seq, .append = try seq.pages.prepareAppend(1), .position = @intCast(seq.position()) };
        result.count += 1;
    }
    const lead = lanes[0];
    var state: Step = .{ .cb = cb, .raw_cb = cb, .allocator = allocator, .model = model, .seq = lead, .append = &result.lanes[0].append, .position = result.lanes[0].position, .rows = rows, .lanes = result.lanes[0..result.count] };
    defer state.deinit();
    try state.uploadLanePageIds();
    const framed = try cb.decoderRuntimeBeginFrame();
    errdefer if (framed) cb.decoderRuntimeCancelFrame() catch {};
    const embedded = try state.tokenEmbeddings(tokens);
    try state.copyRows(lead.stack, 0, embedded, 0, rows);
    for (model.schedule, 0..) |visit, ordinal| {
        const scoped = framed and try cb.decoderRuntimeBeginPlannedComputeScope();
        {
            defer if (scoped) cb.decoderRuntimeEndPlannedComputeScope();
            try state.advance(visit);
            try state.visitLayer(visit, ordinal);
        }
        if (framed) cb.decoderRuntimeStreamFrame();
    }
    if (state.depth + 1 != block_slots) return error.InvalidResidualSchedule;
    const normalized = try state.mix(try state.block(state.depth), null, state.depth + 1, model.output_query, model.final_norm);
    if (head == .hidden) {
        result.hidden = try state.release(normalized);
    } else result.logits = (try cb.bf16Linear(&.{
        .input = normalized,
        .weight = model.unembed,
        .weight_format = model.unembed_format,
        .rows = rows,
        .in_width = text.hidden_size,
        .out_width = text.unpadded_vocab_size,
        .f32_output = true,
        .softcap = text.final_logit_softcapping,
    })) orelse return error.UnsupportedOperation;
    if (framed) try cb.decoderRuntimeSubmitAndWaitFrame();
    return result;
}

/// Run one token and return its F32 logits `[1, unpadded_vocab_size]`
/// (soft-capped). The caller frees them.
pub fn step(cb: *const ComputeBackend, allocator: std.mem.Allocator, model: *const Model, seq: *Sequence, token: u32) !CT {
    var pending = try stepRows(cb, allocator, model, seq, &.{token}, null);
    defer pending.deinit();
    try pending.commit(1);
    return pending.takeLogits();
}

/// The recordable part of one planned decode step: everything from the
/// embedding lookup through detaching the logits and the next histories off
/// the plan, so `plan.end()` (run by the caller, after this returns) only
/// has to flush and keep the trace. Kept separate from `stepPlanned` so a
/// forward that the plan declines (see there) can be discarded and retried
/// from a clean `Step` without the retry loop duplicating this body.
fn stepPlannedOnce(forward: *ComputeBackend, cb: *const ComputeBackend, plan: *plan_mod.PlanCompute, state: *Step, model: *const Model, seq: *Sequence, tokens: []const u32, detached: *[visit_count][4]?CT, head: Head) !CT {
    const text = model.text;
    const rows: u32 = @intCast(tokens.len);
    _ = seq;
    // The page tables and the token rows are in place (`embedPlanned`).
    for (model.schedule, 0..) |visit, ordinal| {
        try state.advance(visit);
        try state.captureTap(ordinal);
        try state.visitLayer(visit, ordinal);
    }
    if (state.depth + 1 != block_slots) return error.InvalidResidualSchedule;
    const normalized = try state.mix(try state.block(state.depth), null, state.depth + 1, model.output_query, model.final_norm);
    if (state.features) |f| try state.copyRows(f.planes[3], 0, normalized, 0, rows);
    const logits = if (head == .hidden) try state.release(normalized) else (try forward.bf16Linear(&.{
        .input = normalized,
        .weight = model.unembed,
        .weight_format = model.unembed_format,
        .rows = rows,
        .in_width = text.hidden_size,
        .out_width = text.unpadded_vocab_size,
        .f32_output = true,
        .softcap = text.final_logit_softcapping,
    })) orelse return declinedAt(@src());
    // Give the forward's own tensors to `cb` before `plan.end()`: the next
    // histories and the logits must outlive this forward, which the plan
    // would otherwise reclaim.
    var logits_in_plan = true;
    errdefer if (logits_in_plan) forward.free(logits);
    const raw_logits = try plan.detach(logits);
    logits_in_plan = false;
    errdefer cb.free(raw_logits);
    errdefer for (detached) |kinds| for (kinds) |maybe| if (maybe) |t| cb.free(t);
    for (&state.next, detached) |*kinds, *out_kinds| for (kinds, out_kinds) |*candidate, *out| if (candidate.*) |tensor| {
        out.* = try plan.detach(tensor);
        candidate.* = null;
    };
    // The input views a partial commit reads go to `cb` as well.
    for (&state.windows) |*kinds| for (kinds) |*view| if (view.*) |tensor| {
        view.* = try plan.detach(tensor);
    };
    return raw_logits;
}

/// Run one token through a recorded plan, so a backend with command frames
/// or stream capture (`PlanCompute`'s segments) replays the step instead of
/// dispatching each call: every per-visit scalar the step takes (position,
/// token id, the depth row, the KV range) is already a plain argument on
/// one of the backend's optional entries, or a host slice hashed only by
/// length once `plan.beginStep` marks the forward dynamic, so the same
/// recording guides every later token at the same key. Returns F32 logits
/// `[1, unpadded_vocab_size]` detached to `cb` (the wrapped, unplanned
/// backend); the caller frees them on `cb`, as with `step`.
pub fn stepPlanned(cb: *const ComputeBackend, plan: *plan_mod.PlanCompute, allocator: std.mem.Allocator, model: *const Model, seq: *Sequence, token: u32) !CT {
    var pending = try stepRowsPlanned(cb, plan, allocator, model, seq, &.{token}, null);
    defer pending.deinit();
    try pending.commit(1);
    return pending.takeLogits();
}

/// A planned step's inputs that change from token to token, written on the
/// raw backend before the forward: the page tables (rewritten in place when
/// a page opens) and the tokens' embedded rows in the residual stack. Host
/// ids inside the forward would make every recording differ, and an upload
/// there only some steps make would move the plan arena's places. Returns
/// the page tables for the forward's `Step`.
fn embedPlanned(cb: *const ComputeBackend, allocator: std.mem.Allocator, model: *const Model, seq: *Sequence, pending: *kv.Append, tokens: []const u32) ![2]?CT {
    var pre: Step = .{ .cb = cb, .raw_cb = cb, .allocator = allocator, .model = model, .seq = seq, .append = pending, .position = @intCast(seq.position()), .rows = @intCast(tokens.len) };
    defer pre.deinit();
    try pre.uploadPageIds();
    const embedded = try pre.tokenEmbeddings(tokens);
    try pre.copyRows(seq.stack, 0, embedded, 0, tokens.len);
    return pre.page_ids;
}

/// `stepRows` through a recorded plan (see `stepPlanned`). The plan key
/// carries the row count, so each block width keeps its own recording.
///
/// Retries once on `error.PlanDiverged`, same as `plan.Session.run` and
/// `plan.runOnce`: a CUDA segment that stream capture can't record (the
/// backend's capture probe disables it mid-forward) declines its frame and
/// asks for the whole forward again, unframed. `uploadPageIds` and the KV
/// append live outside the plan and are idempotent for the same position,
/// so rerunning the body on the same `append` is safe.
pub fn stepRowsPlanned(cb: *const ComputeBackend, plan: *plan_mod.PlanCompute, allocator: std.mem.Allocator, model: *const Model, seq: *Sequence, tokens: []const u32, features: ?*const Features) !Rows {
    return stepRowsPlannedHead(cb, plan, allocator, model, seq, tokens, features, .logits);
}

pub fn stepRowsPlannedHead(cb: *const ComputeBackend, plan: *plan_mod.PlanCompute, allocator: std.mem.Allocator, model: *const Model, seq: *Sequence, tokens: []const u32, features: ?*const Features, head: Head) !Rows {
    const text = model.text;
    if (tokens.len == 0 or tokens.len > seq.max_rows) return error.InvalidInkling2Context;
    for (tokens) |token| if (token >= text.unpadded_vocab_size) return error.InvalidInkling2Token;
    const rows: u32 = @intCast(tokens.len);
    var result: Rows = .{ .cb = cb, .seq = seq, .append = try seq.pages.prepareAppend(rows), .rows = rows, .logits = null, .next = @splat(@splat(null)), .windows = @splat(@splat(null)), .widths = .{
        @as(u32, text.num_key_value_heads) * text.head_dim, @as(u32, text.num_key_value_heads) * text.head_dim, text.hidden_size, text.hidden_size,
    } };
    errdefer result.deinit();
    const position: usize = seq.position();
    const page_ids = try embedPlanned(cb, allocator, model, seq, &result.append, tokens);

    var attempt: usize = 0;
    while (true) : (attempt += 1) {
        // Local layers' attention range starts at `position -| window`
        // (`hybrid_paged.zig`'s `StagedRange.visible_start` for the sliding
        // group), which grows with position but is not `position` or
        // `length` itself; without its own dynamic slot it hashes as a
        // plain value that is different every step, so the guide breaks on
        // every local layer's `pagedRelativeAttention` call once past the
        // window.
        // A one-row step reads the history its predecessor wrote, so steps
        // alternate between two places for it: each parity keeps its own
        // recording, as the resident decoder keys its graphs by history
        // side, so a relaunch finds its inputs where the recording had them.
        const key = if (rows == 1 and features == null) plan_mod.key("inkling2-ops-step", &.{ position & 1, @backingInt(head) }) else plan_mod.key("inkling2-ops-step-rows", &.{ rows, @intFromBool(features != null), @backingInt(head) });
        // The page fields of both groups' ranges move once a page; as step
        // values they keep one recording across pages where the backend
        // plans from the whole page table (`Sequence.page_tables`).
        const full = try result.append.stagedRange(.full);
        const sliding = try result.append.stagedRange(.sliding);
        plan.beginStepWithExtra(key, position, position + rows, &.{ position -| @as(usize, text.sliding_window_size), full.page_count, sliding.first_page, sliding.page_count });
        var forward = plan.backend();
        var state: Step = .{ .cb = &forward, .raw_cb = cb, .allocator = allocator, .model = model, .seq = seq, .append = &result.append, .position = @intCast(position), .rows = rows, .features = features, .page_ids = page_ids };
        var detached: [visit_count][4]?CT = @splat(@splat(null));
        const failure: anyerror = blk: {
            const raw_logits = stepPlannedOnce(&forward, cb, plan, &state, model, seq, tokens, &detached, head) catch |err| break :blk err;
            plan.end() catch |err| {
                cb.free(raw_logits);
                for (&detached) |kinds| for (kinds) |maybe| if (maybe) |t| cb.free(t);
                break :blk err;
            };
            result.windows = state.windows;
            state.windows = @splat(@splat(null));
            state.deinit();
            if (head == .hidden) result.hidden = raw_logits else result.logits = raw_logits;
            result.next = detached;
            return result;
        };
        state.deinit();
        plan.abandon();
        if (plan.takeFrameDeclined() and attempt < plan_mod.max_frame_retries) continue;
        switch (failure) {
            error.PlanDiverged => if (attempt != 0) return failure,
            else => return failure,
        }
    }
}

/// What one prompt append feeds the decoder: token ids, or decoder input
/// rows the caller already holds, BF16 `[count, hidden]` (token embedding
/// rows with their norm, or projected image rows).
pub const Input = union(enum) {
    tokens: []const u32,
    rows: struct { tensor: CT, count: u32 },

    pub fn len(self: Input) u32 {
        return switch (self) {
            .tokens => |ids| @intCast(ids.len),
            .rows => |r| r.count,
        };
    }
};

/// Decoder input rows of `tokens`: each embedding row with its norm, BF16
/// `[tokens.len, hidden]`, the rows a token step puts in the stack. A
/// caller composing a prompt of text and image rows builds its input from
/// these. The caller frees the tensor.
pub fn embedTokens(cb: *const ComputeBackend, model: *const Model, tokens: []const u32) !CT {
    const text = model.text;
    for (tokens) |id| if (id >= text.unpadded_vocab_size) return error.InvalidInkling2Token;
    const rows = try model.tokenRows(cb, tokens);
    defer cb.free(rows);
    const ids = try model.allocator.alloc(u32, tokens.len);
    defer model.allocator.free(ids);
    for (ids, 0..) |*id, index| id.* = @intCast(index);
    return (try cb.indexedRowRms(&.{ .table = rows, .gamma = model.embed_norm, .ids = ids, .table_rows = @intCast(tokens.len), .width = text.hidden_size, .epsilon = text.rms_norm_eps })) orelse error.UnsupportedOperation;
}

/// One BF16 `[rows, hidden]` tensor of `parts` in order (decoder input rows
/// of text and images), for an append that spans several. The caller frees
/// it.
pub fn joinRows(cb: *const ComputeBackend, allocator: std.mem.Allocator, model: *const Model, parts: []const CT, counts: []const u32) !CT {
    const hidden: usize = model.text.hidden_size;
    var total: usize = 0;
    for (counts) |count| total += count;
    const joined = try zerosBf16(cb, allocator, total, hidden);
    errdefer cb.free(joined);
    var first: usize = 0;
    for (parts, counts) |part, count| {
        if (!try cb.copyElements(&.{ .dst = joined, .dst_first = first * hidden, .src = part, .src_first = 0, .count = count * hidden }))
            return error.UnsupportedOperation;
        first += count;
    }
    return joined;
}

fn validateInput(model: *const Model, seq: *const Sequence, input: Input) !u32 {
    const rows = input.len();
    if (rows == 0 or rows > seq.max_append_rows) return error.InvalidInkling2Context;
    switch (input) {
        .tokens => |ids| for (ids) |id| if (id >= model.text.unpadded_vocab_size) return error.InvalidInkling2Token,
        .rows => {},
    }
    return rows;
}

/// Block 0 of the stack from the input: each token's embedding row with
/// its norm, or the given rows (adopted by role under a plan, so one
/// recording reads whichever tensor holds them).
fn stageInput(state: *Step, forward: *const ComputeBackend, input: Input) !void {
    const rows = state.rows;
    switch (input) {
        .tokens => |ids| {
            const embedded = try state.tokenEmbeddings(ids);
            try state.copyRows(state.seq.stack, 0, embedded, 0, rows);
        },
        .rows => |r| {
            const source = if (plan_mod.PlanCompute.fromBackend(forward)) |plan| try state.keep(try plan.adoptAs(r.tensor, plan_mod.key("inkling2-input-rows", &.{}))) else r.tensor;
            try state.copyRows(state.seq.stack, 0, source, 0, rows);
        },
    }
}

/// The visits of one prompt append and its last row's soft-capped F32
/// logits `[1, unpadded_vocab_size]`, on `forward`.
fn appendRows(state: *Step, forward: *const ComputeBackend, input: Input, framed: bool) !CT {
    const model = state.model;
    const text = model.text;
    Profile.start(forward);
    try stageInput(state, forward, input);
    for (model.schedule, 0..) |visit, ordinal| {
        // One compute encoder per visit rather than one per kernel.
        const scoped = framed and try forward.decoderRuntimeBeginPlannedComputeScope();
        {
            defer if (scoped) forward.decoderRuntimeEndPlannedComputeScope();
            try state.advance(visit);
            try state.captureTap(ordinal);
            try state.visitLayer(visit, ordinal);
        }
        if (framed) forward.decoderRuntimeStreamFrame();
    }
    if (state.depth + 1 != block_slots) return error.InvalidResidualSchedule;
    const normalized = try state.mix(try state.block(state.depth), null, state.depth + 1, model.output_query, model.final_norm);
    if (state.features) |f| try state.copyRows(f.planes[3], 0, normalized, 0, state.rows);
    // Only the last row's logits are read: the token after the append.
    const last = if (state.rows == 1) normalized else try state.rowsView(normalized, state.rows - 1, 1, text.hidden_size);
    defer Profile.mark(forward, .head);
    return (try forward.bf16Linear(&.{
        .input = last,
        .weight = model.unembed,
        .weight_format = model.unembed_format,
        .rows = 1,
        .in_width = text.hidden_size,
        .out_width = text.unpadded_vocab_size,
        .f32_output = true,
        .softcap = text.final_logit_softcapping,
    })) orelse error.UnsupportedOperation;
}

fn adoptHistories(cb: *const ComputeBackend, seq: *Sequence, next: *[visit_count][4]?CT) void {
    for (&seq.histories, next) |*kinds, *kinds_next| for (kinds, kinds_next) |*history, *candidate| if (candidate.*) |tensor| {
        cb.free(history.*);
        history.* = tensor;
        candidate.* = null;
    };
}

/// Append a prompt's rows at once (chunk-causal: each row attends to the
/// cache and the rows before it; up to `seq.max_append_rows`), commit them
/// all and return the last row's F32 logits `[1, unpadded_vocab_size]`
/// (soft-capped). Unlike `stepRows`, attention runs once over every row
/// and no row prefix can be dropped. The caller frees the logits.
pub fn append(cb: *const ComputeBackend, allocator: std.mem.Allocator, model: *const Model, seq: *Sequence, input: Input) !CT {
    return appendCapturing(cb, allocator, model, seq, input, null);
}

/// `append` that also copies the DSpark drafter's target features of every
/// row into `features` (planes of at least the append's rows), so the
/// drafter can stage the prompt's context.
pub fn appendCapturing(cb: *const ComputeBackend, allocator: std.mem.Allocator, model: *const Model, seq: *Sequence, input: Input, features: ?*const Features) !CT {
    const rows = try validateInput(model, seq, input);
    var kv_append = try seq.pages.prepareAppend(rows);
    // `abort` after a commit releases the staging metadata only.
    defer kv_append.abort();
    var state: Step = .{ .cb = cb, .raw_cb = cb, .allocator = allocator, .model = model, .seq = seq, .append = &kv_append, .position = @intCast(seq.position()), .rows = rows, .wide = true, .features = features };
    defer state.deinit();
    try state.uploadPageIds();
    const framed = try cb.decoderRuntimeBeginFrame();
    errdefer if (framed) cb.decoderRuntimeCancelFrame() catch {};
    const logits = try appendRows(&state, cb, input, framed);
    errdefer cb.free(logits);
    if (framed) try cb.decoderRuntimeSubmitAndWaitFrame();
    kv_append.commit();
    adoptHistories(cb, seq, &state.next);
    return logits;
}

/// The plan key of an `appendPlanned` of `rows` rows. A prompt's appends
/// rarely recur at the same width, so a caller may `PlanCompute.forget`
/// it once the prompt is in, releasing the recording's device arena.
pub fn appendKey(rows: u32, input_rows: bool) u64 {
    return appendKeyCapturing(rows, input_rows, false);
}

/// The plan key of an `appendPlannedCapturing`.
pub fn appendKeyCapturing(rows: u32, input_rows: bool, capturing: bool) u64 {
    if (!capturing) return plan_mod.key("inkling2-ops-append", &.{ rows, @intFromBool(input_rows) });
    return plan_mod.key("inkling2-ops-append-features", &.{ rows, @intFromBool(input_rows) });
}

/// `append` through a recorded plan (see `stepPlanned`). The plan key
/// carries the row count and the input kind, so each append width keeps
/// its own recording. Retries a declined frame as `stepRowsPlanned` does.
pub fn appendPlanned(cb: *const ComputeBackend, plan: *plan_mod.PlanCompute, allocator: std.mem.Allocator, model: *const Model, seq: *Sequence, input: Input) !CT {
    return appendPlannedCapturing(cb, plan, allocator, model, seq, input, null);
}

/// `appendCapturing` through a recorded plan.
pub fn appendPlannedCapturing(cb: *const ComputeBackend, plan: *plan_mod.PlanCompute, allocator: std.mem.Allocator, model: *const Model, seq: *Sequence, input: Input, features: ?*const Features) !CT {
    const text = model.text;
    const rows = try validateInput(model, seq, input);
    var kv_append = try seq.pages.prepareAppend(rows);
    // `abort` after a commit releases the staging metadata only.
    defer kv_append.abort();
    const position: usize = seq.position();
    // The page tables are written before the forward, as a step's are
    // (`embedPlanned`): an upload inside it moves the arena's places.
    const page_ids = blk: {
        var pre: Step = .{ .cb = cb, .raw_cb = cb, .allocator = allocator, .model = model, .seq = seq, .append = &kv_append, .position = @intCast(position), .rows = rows, .wide = true };
        defer pre.deinit();
        try pre.uploadPageIds();
        break :blk pre.page_ids;
    };
    // The page fields of both groups' ranges move with the position: as
    // step values, as `stepRowsPlannedHead` declares them, every append of
    // one width follows one recording (each append re-recorded without
    // them: the local layers' attention signature changed every time).
    const full = try kv_append.stagedRange(.full);
    const sliding = try kv_append.stagedRange(.sliding);
    var attempt: usize = 0;
    while (true) : (attempt += 1) {
        plan.beginStepWithExtra(appendKeyCapturing(rows, input == .rows, features != null), position, position + rows, &.{ position -| @as(usize, text.sliding_window_size), full.page_count, sliding.first_page, sliding.page_count });
        var forward = plan.backend();
        var state: Step = .{ .cb = &forward, .raw_cb = cb, .allocator = allocator, .model = model, .seq = seq, .append = &kv_append, .position = @intCast(position), .rows = rows, .wide = true, .features = features, .page_ids = page_ids };
        var detached: [visit_count][4]?CT = @splat(@splat(null));
        const failure: anyerror = blk: {
            const raw_logits = appendPlannedOnce(&forward, cb, plan, &state, input, &detached) catch |err| break :blk err;
            plan.end() catch |err| {
                cb.free(raw_logits);
                for (&detached) |kinds| for (kinds) |maybe| if (maybe) |t| cb.free(t);
                break :blk err;
            };
            state.deinit();
            kv_append.commit();
            adoptHistories(cb, seq, &detached);
            return raw_logits;
        };
        state.deinit();
        plan.abandon();
        if (plan.takeFrameDeclined() and attempt < plan_mod.max_frame_retries) continue;
        switch (failure) {
            error.PlanDiverged => if (attempt != 0) return failure,
            else => return failure,
        }
    }
}

fn appendPlannedOnce(forward: *ComputeBackend, cb: *const ComputeBackend, plan: *plan_mod.PlanCompute, state: *Step, input: Input, detached: *[visit_count][4]?CT) !CT {
    const logits = try appendRows(state, forward, input, false);
    var logits_in_plan = true;
    errdefer if (logits_in_plan) forward.free(logits);
    const raw_logits = try plan.detach(logits);
    logits_in_plan = false;
    errdefer cb.free(raw_logits);
    errdefer for (detached) |kinds| for (kinds) |maybe| if (maybe) |t| cb.free(t);
    for (&state.next, detached) |*kinds, *out_kinds| for (kinds, out_kinds) |*candidate, *out| if (candidate.*) |tensor| {
        out.* = try plan.detach(tensor);
        candidate.* = null;
    };
    return raw_logits;
}

/// The highest logit's token, chosen on the backend where it can (one id
/// read back instead of the vocabulary's logits).
pub fn greedy(cb: *const ComputeBackend, allocator: std.mem.Allocator, model: *const Model, logits: CT) !u32 {
    if (try cb.argmaxRows(logits, 0, 1, model.text.unpadded_vocab_size, allocator)) |ids| {
        defer allocator.free(ids);
        return ids[0];
    }
    const values = try cb.toFloat32(logits, allocator);
    defer allocator.free(values);
    if (values.len < model.text.unpadded_vocab_size) return error.InvalidShape;
    var best: usize = 0;
    for (values[0..model.text.unpadded_vocab_size], 0..) |value, index| {
        if (value > values[best]) best = index;
    }
    return @intCast(best);
}

/// The greedy token of each of a step's rows: from its normalized rows on
/// the backend's greedy head (`Head.hidden`), else from its logits.
pub fn greedyRows(cb: *const ComputeBackend, allocator: std.mem.Allocator, model: *const Model, rows: *const Rows) ![]u32 {
    return greedyOf(cb, allocator, model, rows.rows, rows.logits, rows.hidden);
}

fn greedyOf(cb: *const ComputeBackend, allocator: std.mem.Allocator, model: *const Model, count: u32, logits_in: ?CT, hidden_in: ?CT) ![]u32 {
    const text = model.text;
    if (hidden_in) |hidden| {
        if (try cb.greedyHead(&.{ .input = hidden, .weight = model.unembed, .rows = count, .in_width = text.hidden_size, .out_width = text.unpadded_vocab_size, .softcap = text.final_logit_softcapping }, allocator)) |ids| return ids;
        const logits = (try cb.bf16Linear(&.{ .input = hidden, .weight = model.unembed, .weight_format = model.unembed_format, .rows = count, .in_width = text.hidden_size, .out_width = text.unpadded_vocab_size, .f32_output = true, .softcap = text.final_logit_softcapping })) orelse return error.UnsupportedOperation;
        defer cb.free(logits);
        return (try cb.argmaxRows(logits, 0, count, text.unpadded_vocab_size, allocator)) orelse error.UnsupportedOperation;
    }
    return (try cb.argmaxRows(logits_in.?, 0, count, text.unpadded_vocab_size, allocator)) orelse error.UnsupportedOperation;
}

/// The head a greedy step asks for on this model.
pub fn greedyHeadKind(model: *const Model) Head {
    return if (model.greedy_head) .hidden else .logits;
}

test "Inkling ops schedule leaves the stack full" {
    try built_architectures.skipUnless(.inkling2);
    // The schedule's block boundaries: layers 0, 6, 12 and 18 open blocks;
    // core passes rewind by two. Starting from the embedding at depth 0, the
    // final depth must be the last of the five slots.
    var depth: usize = 0;
    var prelude: usize = 0;
    for (0..layer_count) |layer| {
        if (layer == 6) {
            for (0..3) |pass| {
                if (pass == 0) prelude = depth else depth = prelude;
                for (6..18) |core| depth += @intFromBool(core % 6 == 0);
            }
            continue;
        }
        if (layer >= 6 and layer < 18) continue;
        depth += @intFromBool(layer % 6 == 0);
    }
    try std.testing.expectEqual(@as(usize, block_slots - 1), depth);
}

/// Row consistency of every op a several-row step issues, one op at a time:
/// each op runs once over `rows` rows of seeded inputs on the released
/// weights and once per row, and the rows' outputs are compared bit for
/// bit (BF16 outputs read back through an exact identity projection).
/// Prints one line per op; `inkling2 generate --check-ops N`.
/// Rows `checkRowOps` takes: up to a prompt append's width.
pub const max_check_rows = 64;

/// One `bf16Linear` over `rows` rows against the same call per row.
fn checkProjection(cb: *const ComputeBackend, allocator: std.mem.Allocator, reader: anytype, comptime Compare: type, narrow_values: *[max_check_rows][]f32, narrow_count: *usize, name: []const u8, input: CT, input_rows: *const [max_check_rows]CT, rows: u32, weight: CT, in_width: u32, out_width: u32, f32_out: bool, softcap: f32, format: ops.DenseWeightFormat) !void {
    const out = (try cb.bf16Linear(&.{ .input = input, .weight = weight, .weight_format = format, .rows = rows, .in_width = in_width, .out_width = out_width, .f32_output = f32_out, .softcap = softcap })) orelse return error.UnsupportedOperation;
    defer cb.free(out);
    const wide_values = try reader.read(out, rows, out_width, f32_out);
    defer allocator.free(wide_values);
    for (narrow_values[0..narrow_count.*]) |v| allocator.free(v);
    narrow_count.* = 0;
    for (0..rows) |r| {
        const single = (try cb.bf16Linear(&.{ .input = input_rows[r], .weight = weight, .weight_format = format, .rows = 1, .in_width = in_width, .out_width = out_width, .f32_output = f32_out, .softcap = softcap })) orelse return error.UnsupportedOperation;
        defer cb.free(single);
        narrow_values[r] = try reader.read(single, 1, out_width, f32_out);
        narrow_count.* += 1;
    }
    Compare.rowsEqual(name, wide_values, narrow_values[0..rows], out_width);
}

pub fn checkRowOps(cb: *const ComputeBackend, allocator: std.mem.Allocator, model: *const Model, rows: u32) !void {
    const text = model.text;
    const hidden: u32 = text.hidden_size;
    if (rows == 0 or rows > max_check_rows) return error.InvalidInkling2Context;
    // Above `max_step_rows` the wide side is a prompt append's step.
    var many = try Sequence.initAppend(cb, allocator, model, 2 * max_check_rows, @min(rows, max_step_rows), rows);
    defer many.deinit(cb);
    var one = try Sequence.init(cb, allocator, model, 64);
    defer one.deinit(cb);
    var append_many = try many.pages.prepareAppend(rows);
    defer append_many.abort();
    var append_one = try one.pages.prepareAppend(1);
    defer append_one.abort();
    var wide: Step = .{ .cb = cb, .raw_cb = cb, .allocator = allocator, .model = model, .seq = &many, .append = &append_many, .position = 3, .rows = rows, .wide = rows > max_step_rows };
    defer wide.deinit();
    var narrow: Step = .{ .cb = cb, .raw_cb = cb, .allocator = allocator, .model = model, .seq = &one, .append = &append_one, .position = 3 };
    defer narrow.deinit();

    var identities: std.AutoHashMapUnmanaged(u32, CT) = .empty;
    defer {
        var it = identities.valueIterator();
        while (it.next()) |t| cb.free(t.*);
        identities.deinit(allocator);
    }
    const Reader = struct {
        cb: *const ComputeBackend,
        allocator: std.mem.Allocator,
        identities: *std.AutoHashMapUnmanaged(u32, CT),
        fn read(self: @This(), tensor: CT, count: u32, cols: u32, f32_values: bool) ![]f32 {
            if (f32_values) return self.cb.toFloat32(tensor, self.allocator);
            const entry = try self.identities.getOrPut(self.allocator, cols);
            if (!entry.found_existing) {
                const bytes = try self.allocator.alloc(u8, @as(usize, cols) * cols * 2);
                defer self.allocator.free(bytes);
                @memset(bytes, 0);
                for (0..cols) |i| std.mem.writeInt(u16, bytes[(i * cols + i) * 2 ..][0..2], 0x3f80, .little);
                entry.value_ptr.* = try uploadBf16(self.cb, bytes, cols, cols);
            }
            const widened = (try self.cb.bf16Linear(&.{ .input = tensor, .weight = entry.value_ptr.*, .rows = count, .in_width = cols, .out_width = cols, .f32_output = true })) orelse return declinedAt(@src());
            defer self.cb.free(widened);
            return self.cb.toFloat32(widened, self.allocator);
        }
    };
    const reader: Reader = .{ .cb = cb, .allocator = allocator, .identities = &identities };
    const seeded = struct {
        fn upload(c: *const ComputeBackend, a: std.mem.Allocator, count: usize, cols: usize, seed: u64, scale: f32) !CT {
            const bytes = try a.alloc(u8, count * cols * 2);
            defer a.free(bytes);
            var prng = std.Random.DefaultPrng.init(seed);
            const random = prng.random();
            for (0..count * cols) |i| {
                const value: f32 = (random.float(f32) - 0.5) * 2 * scale;
                std.mem.writeInt(u16, bytes[i * 2 ..][0..2], @truncate(@as(u32, @bitCast(value)) >> 16), .little);
            }
            return uploadBf16(c, bytes, count, cols);
        }
    }.upload;
    const Compare = struct {
        fn rowsEqual(label: []const u8, wide_values: []const f32, narrow_values: []const []const f32, cols: usize) void {
            var mismatched: usize = 0;
            var max_diff: f32 = 0;
            for (narrow_values, 0..) |values, r| {
                var row_diff: f32 = 0;
                for (values[0..cols], wide_values[r * cols ..][0..cols]) |a, b| {
                    if (@as(u32, @bitCast(a)) != @as(u32, @bitCast(b))) row_diff = @max(row_diff, @max(@abs(a - b), std.math.floatMin(f32)));
                }
                if (row_diff != 0) mismatched += 1;
                max_diff = @max(max_diff, row_diff);
            }
            std.debug.print("check-ops: {s}: mismatched_rows={d}/{d} max_abs_diff={e}\n", .{ label, mismatched, narrow_values.len, max_diff });
        }
    };
    var narrow_values: [max_check_rows][]f32 = undefined;
    var narrow_count: usize = 0;
    defer for (narrow_values[0..narrow_count]) |v| allocator.free(v);
    const reset = struct {
        fn run(a: std.mem.Allocator, values: *[max_check_rows][]f32, count: *usize) void {
            for (values[0..count.*]) |v| a.free(v);
            count.* = 0;
        }
    }.run;

    const core = text.loop_config.core_start;
    const global_layer = blk: {
        for (model.layers, 0..) |layer, index| if (!layer.local and index >= core and index < text.loop_config.core_end) break :blk index;
        break :blk core;
    };
    const layer = &model.layers[global_layer];
    // Each row is its own tensor for the one-row calls (some backends take
    // only whole tensors as expert inputs), and the wide input holds them
    // in order.
    var x_rows: [max_check_rows]CT = undefined;
    var x_made: usize = 0;
    defer for (x_rows[0..x_made]) |t| cb.free(t);
    for (x_rows[0..rows], 0..) |*t, r| {
        t.* = try seeded(cb, allocator, 1, hidden, 100 + r, 2);
        x_made += 1;
    }
    const seeded_x = try seeded(cb, allocator, rows, hidden, 1, 2);
    defer cb.free(seeded_x);
    for (x_rows[0..rows], 0..) |t, r| try wide.copyRows(seeded_x, r, t, 0, 1);
    // The expert ops take the activations other ops produce (CUDA checks
    // for a BF16 tensor): pass the inputs through an exact `+ 0`.
    const zeros = try zerosBf16(cb, allocator, rows, hidden);
    defer cb.free(zeros);
    const x = (try cb.residualSum3(&.{ .a = seeded_x, .b = zeros, .values = rows * hidden })) orelse return declinedAt(@src());
    defer cb.free(x);
    for (&x_rows, 0..) |*t, r| if (r < rows) {
        const plain = t.*;
        t.* = (try cb.residualSum3(&.{ .a = plain, .b = try wide.rowsView(zeros, 0, 1, hidden), .values = hidden })) orelse return declinedAt(@src());
        cb.free(plain);
    };
    const q_width = @as(u32, text.num_attention_heads) * text.head_dim;
    const kv_width = @as(u32, text.num_key_value_heads) * text.head_dim;

    // Projections.
    const projections = [_]struct { name: []const u8, weight: CT, in_width: u32, out_width: u32, f32_out: bool, softcap: f32 = 0, format: ops.DenseWeightFormat = .bf16 }{
        .{ .name = "bf16Linear k", .weight = layer.key, .in_width = hidden, .out_width = kv_width, .f32_out = false, .format = model.attention_format },
        .{ .name = "bf16Linear router", .weight = layer.router, .in_width = hidden, .out_width = text.n_routed_experts, .f32_out = true },
        .{ .name = "bf16Linear head", .weight = model.unembed, .in_width = hidden, .out_width = text.unpadded_vocab_size, .f32_out = true, .softcap = text.final_logit_softcapping, .format = model.unembed_format },
    };
    for (projections) |p| try checkProjection(cb, allocator, reader, Compare, &narrow_values, &narrow_count, p.name, x, &x_rows, rows, p.weight, p.in_width, p.out_width, p.f32_out, p.softcap, p.format);
    {
        // The fused attention projection of a local layer (its three
        // inputs coincide; no dynamic taps), and the output projection.
        const local_layer = for (&model.layers) |*candidate| {
            if (candidate.local) break candidate;
        } else return error.InvalidInkling2Layer;
        const fused_width = 2 * q_width + @as(u32, text.num_attention_heads) * text.d_rel + text.num_attention_heads + 2 * kv_width;
        try checkProjection(cb, allocator, reader, Compare, &narrow_values, &narrow_count, "bf16Linear fused attention", x, &x_rows, rows, local_layer.projections, hidden, fused_width, false, 0, model.attention_format);
        const heads_in = try seeded(cb, allocator, rows, q_width, 7, 2);
        defer cb.free(heads_in);
        var head_rows: [max_check_rows]CT = undefined;
        var head_made: usize = 0;
        defer for (head_rows[0..head_made]) |t| cb.free(t);
        for (head_rows[0..rows], 0..) |*t, r| {
            t.* = (try cb.elementView(&.{ .tensor = heads_in, .first = r * q_width, .rows = 1, .cols = q_width })) orelse return error.UnsupportedOperation;
            head_made += 1;
        }
        try checkProjection(cb, allocator, reader, Compare, &narrow_values, &narrow_count, "bf16Linear out", heads_in, &head_rows, rows, layer.out, q_width, hidden, false, 0, model.attention_format);
    }

    // Head norm with the length scale.
    {
        const q = try seeded(cb, allocator, rows, q_width, 2, 3);
        defer cb.free(q);
        const out = (try cb.logScaledHeadNorm(&.{ .input = q, .gamma = layer.q_scale, .rows = rows, .heads = text.num_attention_heads, .dim = text.head_dim, .position = 2000, .log_floor = text.log_scaling_n_floor, .log_alpha = text.log_scaling_alpha, .clip = text.qk_l2_clip_threshold, .epsilon = text.rms_norm_eps })) orelse return declinedAt(@src());
        defer cb.free(out);
        const wide_values = try reader.read(out, rows, q_width, false);
        defer allocator.free(wide_values);
        reset(allocator, &narrow_values, &narrow_count);
        for (0..rows) |r| {
            const single = (try cb.logScaledHeadNorm(&.{ .input = try narrow.rowsView(q, r, 1, q_width), .gamma = layer.q_scale, .rows = 1, .heads = text.num_attention_heads, .dim = text.head_dim, .position = @intCast(2000 + r), .log_floor = text.log_scaling_n_floor, .log_alpha = text.log_scaling_alpha, .clip = text.qk_l2_clip_threshold, .epsilon = text.rms_norm_eps })) orelse return declinedAt(@src());
            defer cb.free(single);
            narrow_values[r] = try reader.read(single, 1, q_width, false);
            narrow_count += 1;
        }
        Compare.rowsEqual("logScaledHeadNorm", wide_values, narrow_values[0..rows], q_width);
    }

    // Depth mixes over a seeded stack (normalized BF16 and F32), then the
    // gated controller, through the step's own calls.
    {
        const sources = 4;
        const stack_values = try seeded(cb, allocator, block_slots * @as(usize, rows), hidden, 3, 4);
        defer cb.free(stack_values);
        // Slot-major [slots, rows, hidden] for the wide step; row r's
        // [slots, 1, hidden] for the narrow one.
        try wide.copyRows(many.stack, 0, stack_values, 0, block_slots * rows);
        const bank_values = try seeded(cb, allocator, 2 * @as(usize, rows), hidden, 4, 4);
        defer cb.free(bank_values);
        try wide.copyRows(many.bank, 0, bank_values, 0, 2 * rows);
        const query = layer.attn_query[0].?;
        const last_wide = try wide.block(sources - 1);
        const mixed = try wide.mix(last_wide, null, sources, query, layer.norms[0]);
        const mixed_f32 = try wide.mix(last_wide, null, sources, query, null);
        const gated = try wide.controller(global_layer, .attn, mixed_f32, layer.norms[0].?);
        const wide_mixed = try reader.read(mixed, rows, hidden, false);
        defer allocator.free(wide_mixed);
        const wide_mixed_f32 = try reader.read(mixed_f32, rows, hidden, true);
        defer allocator.free(wide_mixed_f32);
        const wide_gated = try reader.read(gated, rows, hidden, false);
        defer allocator.free(wide_gated);
        var narrow_mixed: [max_check_rows][]f32 = undefined;
        var narrow_f32: [max_check_rows][]f32 = undefined;
        var narrow_gated: [max_check_rows][]f32 = undefined;
        var made: usize = 0;
        defer for (0..made) |r| {
            allocator.free(narrow_mixed[r]);
            allocator.free(narrow_f32[r]);
            allocator.free(narrow_gated[r]);
        };
        for (0..rows) |r| {
            for (0..block_slots) |slot| try narrow.copyRows(one.stack, slot, stack_values, slot * rows + r, 1);
            for (0..2) |slot| try narrow.copyRows(one.bank, slot, bank_values, slot * rows + r, 1);
            narrow.releaseBankMessages();
            const last_one = try narrow.block(sources - 1);
            const m = try narrow.mix(last_one, null, sources, query, layer.norms[0]);
            const m32 = try narrow.mix(last_one, null, sources, query, null);
            const g = try narrow.controller(global_layer, .attn, m32, layer.norms[0].?);
            narrow_mixed[r] = try reader.read(m, 1, hidden, false);
            narrow_f32[r] = try reader.read(m32, 1, hidden, true);
            narrow_gated[r] = try reader.read(g, 1, hidden, false);
            made += 1;
        }
        Compare.rowsEqual("residualDepthMix gamma", wide_mixed, narrow_mixed[0..rows], hidden);
        Compare.rowsEqual("residualDepthMix f32", wide_mixed_f32, narrow_f32[0..rows], hidden);
        Compare.rowsEqual("gatedResidual", wide_gated, narrow_gated[0..rows], hidden);
    }

    // Four-tap convolution with a carried history (the narrow rows chain
    // their histories as one-row steps do).
    {
        const history = try seeded(cb, allocator, 3, hidden, 5, 2);
        defer cb.free(history);
        try wide.copyRows(many.histories[0][2], 0, history, 0, 3);
        try narrow.copyRows(one.histories[0][2], 0, history, 0, 3);
        const out = try wide.tapConv(0, 2, x, layer.attn_taps);
        const wide_values = try reader.read(out, rows, hidden, false);
        defer allocator.free(wide_values);
        reset(allocator, &narrow_values, &narrow_count);
        for (0..rows) |r| {
            const single = try narrow.tapConv(0, 2, x_rows[r], layer.attn_taps);
            narrow_values[r] = try reader.read(single, 1, hidden, false);
            narrow_count += 1;
            // The next row reads this row's history.
            const next = narrow.next[0][2].?;
            narrow.next[0][2] = null;
            cb.free(one.histories[0][2]);
            one.histories[0][2] = next;
            narrow.position += 1;
        }
        narrow.position = 3;
        Compare.rowsEqual("causalTapConv", wide_values, narrow_values[0..rows], hidden);
    }

    // Routed experts (route selection and the block-scaled experts).
    for ([_]usize{ global_layer, layer_count - 1 }) |index| {
        const out = wide.experts(index, x) catch |err| {
            std.debug.print("check-ops: moe layer {d} ({s}): {d}-row call failed: {s}\n", .{ index, @tagName(model.layers[index].format), rows, @errorName(err) });
            continue;
        };
        const wide_values = try reader.read(out, rows, hidden, false);
        defer allocator.free(wide_values);
        reset(allocator, &narrow_values, &narrow_count);
        for (0..rows) |r| {
            const single = narrow.experts(index, x_rows[r]) catch |err| {
                std.debug.print("check-ops: moe layer {d} ({s}): one-row call failed: {s}\n", .{ index, @tagName(model.layers[index].format), @errorName(err) });
                return err;
            };
            narrow_values[r] = try reader.read(single, 1, hidden, false);
            narrow_count += 1;
        }
        var label_buf: [48]u8 = undefined;
        Compare.rowsEqual(try std.fmt.bufPrint(&label_buf, "moe layer {d} ({s})", .{ index, @tagName(model.layers[index].format) }), wide_values, narrow_values[0..rows], hidden);
    }

    // Residual sum and indexed norm.
    {
        const y = try seeded(cb, allocator, rows, hidden, 6, 2);
        defer cb.free(y);
        const sum = (try cb.residualSum3(&.{ .previous = x, .a = y, .b = x, .values = rows * hidden })) orelse return declinedAt(@src());
        defer cb.free(sum);
        const wide_values = try reader.read(sum, rows, hidden, false);
        defer allocator.free(wide_values);
        reset(allocator, &narrow_values, &narrow_count);
        for (0..rows) |r| {
            const xr = x_rows[r];
            const single = (try cb.residualSum3(&.{ .previous = xr, .a = try narrow.rowsView(y, r, 1, hidden), .b = xr, .values = hidden })) orelse return declinedAt(@src());
            defer cb.free(single);
            narrow_values[r] = try reader.read(single, 1, hidden, false);
            narrow_count += 1;
        }
        Compare.rowsEqual("residualSum3", wide_values, narrow_values[0..rows], hidden);
        var ids: [max_check_rows]u32 = undefined;
        for (ids[0..rows], 0..) |*id, r| id.* = @intCast(r);
        const normed = (try cb.indexedRowRms(&.{ .table = x, .gamma = layer.mlp_norm, .ids = ids[0..rows], .table_rows = rows, .width = hidden, .epsilon = text.rms_norm_eps })) orelse return declinedAt(@src());
        defer cb.free(normed);
        const wide_norm = try reader.read(normed, rows, hidden, false);
        defer allocator.free(wide_norm);
        reset(allocator, &narrow_values, &narrow_count);
        for (0..rows) |r| {
            const single = (try cb.indexedRowRms(&.{ .table = x, .gamma = layer.mlp_norm, .ids = ids[r..][0..1], .table_rows = rows, .width = hidden, .epsilon = text.rms_norm_eps })) orelse return declinedAt(@src());
            defer cb.free(single);
            narrow_values[r] = try reader.read(single, 1, hidden, false);
            narrow_count += 1;
        }
        Compare.rowsEqual("indexedRowRms", wide_norm, narrow_values[0..rows], hidden);
    }
}

const built_architectures = @import("built.zig");
