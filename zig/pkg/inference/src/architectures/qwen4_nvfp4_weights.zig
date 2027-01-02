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

//! Presents RadixArk's Qwen4-35B-A3B ModelOpt NVFP4 safetensors checkpoint
//! under the same GGUF-equivalent tensor names `qwen4_ops.zig`'s forward
//! reads through `Step.weight`/`Step.project` (`self.cb.getWeight(name)`),
//! so that forward does not need to know which checkpoint format backs it.
//! `architectures/qwen4_nvfp4.zig` already performs this exact mapping for
//! the hand-built CUDA-only graph (`qwen4_graph.zig`); this file follows
//! its same per-tensor transformations (`sourceHead` reordering, `+1` norm
//! widening, `ssm_a = -exp(A_log)`, the QKV-gate/beta-alpha/ssm-out/
//! down-inject concatenations, the indexer Q/K split) but returns host
//! `Tensor` values for the generic lazy weight store instead of uploading
//! to a `Device` directly, so any `ComputeBackend` (today: CUDA only,
//! since NVFP4 experts are CUDA-only) can read them by name exactly like a
//! GGUF checkpoint.
//!
//! The routed (top 8 of 256) FFN experts are registered too, but under
//! their own names (`blk.N.ffn_{gate,up,down}_exps.{weight,scales,
//! weight_scale_2,input_scale}` plus the shared `ffn_exps.denominator`),
//! since Qwen4's checkpoint quantizes each expert's gate_proj and up_proj
//! as two fully independent NVFP4 matrices rather than Inkling 2's single
//! fused, pre-scaled operand. `qwen4_ops.zig`'s MoE dispatch reads those
//! names directly and calls `ComputeBackend.moeRoutedExperts` with
//! `MoeRoutedExpertsRequest.separate_gate_up = true` (see `experts`'s doc
//! comment for the exact layout and the CUDA-side extension that reads
//! it).

const std = @import("std");
const st = @import("../models/safetensors.zig");
const file = @import("../util/c_file.zig");
const tensor_store_mod = @import("../models/tensor_store.zig");
const weight_source_mod = @import("../models/weight_source.zig");
const tensor_mod = @import("../backends/tensor.zig");
const Tensor = tensor_mod.Tensor;
const DType = tensor_mod.DType;
const LazyTensorRef = tensor_store_mod.LazyTensorRef;
const TensorRangeRef = tensor_store_mod.TensorRangeRef;
const nvfp4 = @import("qwen4_nvfp4.zig");
const sourceHead = nvfp4.sourceHead;

const ScalarOp = enum { identity, add_one, negative_exp };
const Order = enum { natural, value_heads, qkv_heads, output_columns };

/// One checkpoint-wide PLE table scale, read once; `qwen4_ops.zig`'s
/// `Constants.ple_scale`/`PleTableFormat.e4m3` consume it beside the table.
pub const PleScale = struct { value: f32, cfg: [35]u64 };

/// The built weights, ready for `TensorStore`-style lazy lookups by
/// `native_qwen4_ops.zig`'s GGUF-equivalent names. Built eagerly (one pass
/// over the checkpoint) rather than per-name on first touch: every weight
/// this forward reads is touched every step regardless of token or expert
/// routing, so there is no benefit to deferring the host-side read/reorder
/// work itself; only the GPU upload stays lazy (the existing CUDA lazy
/// weight path handles that once these tensors are registered).
pub const Weights = struct {
    allocator: std.mem.Allocator,
    arena_state: std.heap.ArenaAllocator,
    tensors: std.StringHashMapUnmanaged(Tensor) = .empty,
    ple_table: []const u8 = &.{},
    ple_scale: PleScale = undefined,

    pub fn deinit(self: *Weights) void {
        var it = self.tensors.valueIterator();
        while (it.next()) |tensor| tensor.deinit();
        self.tensors.deinit(self.allocator);
        self.arena_state.deinit();
    }

    pub fn tensorStore(self: *Weights) tensor_store_mod.TensorStore {
        return .{ .ptr = self, .vtable = &Store.vtable };
    }
};

fn arena(self: *Weights) std.mem.Allocator {
    return self.arena_state.allocator();
}

fn put(self: *Weights, name: []const u8, tensor: Tensor) !void {
    const key = try self.arena_state.allocator().dupe(u8, name);
    try self.tensors.putNoClobber(self.allocator, key, tensor);
}

/// A mapped tensor's raw bytes, released back to the page cache once
/// consumed (a GB10 shares host and GPU physical memory with the file
/// cache, same reasoning as `qwen4_nvfp4.zig`'s `Source.release`).
const Source = struct {
    bytes: []const u8,
    mapping: ?*file.MmapRegion = null,

    fn release(self: Source) void {
        const mapping = self.mapping orelse return;
        if (self.bytes.len >= 65536)
            mapping.discardFileRange(@intFromPtr(self.bytes.ptr) - @intFromPtr(mapping.data.ptr), self.bytes.len);
    }
};

const Loader = struct {
    a: std.mem.Allocator,
    reader: *st.ShardedReader,
    out: *Weights,
    layer: ?usize = null,

    fn tensor(self: *Loader, suffix: []const u8, dtype: tensor_mod.DType, encoding: st.Encoding, shape: []const i64) !Source {
        var buf: [256]u8 = undefined;
        const name = if (self.layer) |l|
            try std.fmt.bufPrint(&buf, "model.language_model.layers.{d}.{s}", .{ l, suffix })
        else if (std.mem.eql(u8, suffix, "lm_head.weight")) suffix else try std.fmt.bufPrint(&buf, "model.language_model.{s}", .{suffix});
        const t = try self.reader.findTensorMeta(name);
        if (dtype != t.meta.dtype or encoding != t.meta.encoding or !std.mem.eql(i64, t.meta.shape, shape)) return error.InvalidCheckpointTensor;
        const raw = try t.reader.rawTensorBytes(name);
        if (raw.len >= 65536) file.MmapRegion.adviseBytesSequential(raw);
        return .{ .bytes = raw, .mapping = &t.reader.mmap_region.? };
    }

    fn putName(self: *Loader, name: []const u8, t: Tensor) !void {
        const key = if (self.layer) |l| try std.fmt.allocPrint(arena(self.out), "blk.{d}.{s}", .{ l, name }) else try arena(self.out).dupe(u8, name);
        try self.out.tensors.putNoClobber(self.out.allocator, key, t);
    }

    /// An unchanged BF16 dense tensor: a straight host copy under its
    /// alias name, same bytes and shape the checkpoint has.
    fn dense(self: *Loader, name: []const u8, src: []const u8, n: u32, k: u32) !void {
        const view = try self.tensor(src, .bf16, .dense, &.{ n, k });
        defer view.release();
        try self.putBf16(name, view.bytes, n, k);
    }

    fn putBf16(self: *Loader, name: []const u8, bytes: []const u8, n: u32, k: u32) !void {
        var t: Tensor = undefined;
        t.data = try self.out.allocator.dupe(u8, bytes);
        t.dtype = .bf16;
        t.shape = try self.out.allocator.dupe(i64, &.{ @intCast(n), @intCast(k) });
        t.name = name;
        t.allocator = self.out.allocator;
        t.owns_data = true;
        t.owns_shape = true;
        t.data_alignment = .@"1";
        t.mmap_source_bytes = null;
        t.shared_storage = null;
        t.admitted_storage_domain = null;
        t.lifetime = null;
        try self.putName(name, t);
    }

    /// A BF16 tensor widened to F32, with an optional elementwise op and
    /// reorder: norm vectors (`+1`), `ssm_a` (`-exp(A_log)`), and the
    /// gated-DeltaNet value-head/QKV-head reorders. Small (at most a few
    /// thousand elements), so widened eagerly on the host.
    fn floats(self: *Loader, name: []const u8, src: []const u8, shape: []const i64, op: ScalarOp, order: Order) !void {
        const view = try self.tensor(src, .bf16, .dense, shape);
        defer view.release();
        const bytes = view.bytes;
        const out = try self.out.allocator.alloc(f32, bytes.len / 2);
        errdefer self.out.allocator.free(out);
        for (out, 0..) |*v, i| {
            const j = switch (order) {
                .natural => i,
                .value_heads => sourceHead(i, 1),
                .qkv_heads => if (i < 4096 * 4) i else 4096 * 4 + sourceHead(i - 4096 * 4, 128 * 4),
                .output_columns => unreachable,
            };
            const x: f32 = @bitCast(@as(u32, std.mem.readInt(u16, bytes[j * 2 ..][0..2], .little)) << 16);
            v.* = switch (op) {
                .identity => x,
                .add_one => x + 1,
                .negative_exp => -@exp(x),
            };
        }
        const k: u32 = @intCast(shape[shape.len - 1]);
        var t: Tensor = undefined;
        t.data = std.mem.sliceAsBytes(out);
        t.dtype = .f32;
        t.shape = try self.out.allocator.dupe(i64, &.{ @intCast(out.len / k), k });
        t.name = name;
        t.allocator = self.out.allocator;
        t.owns_data = true;
        t.owns_shape = true;
        t.data_alignment = .of(f32);
        t.mmap_source_bytes = null;
        t.shared_storage = null;
        t.admitted_storage_domain = null;
        t.lifetime = null;
        try self.putName(name, t);
    }

    const Part = struct { name: []const u8, rows: u32, order: Order = .natural, head_width: usize = 128 };
    fn joined(self: *Loader, name: []const u8, k: u32, parts: []const Part) !void {
        var rows: u32 = 0;
        for (parts) |part| rows += part.rows;
        const out = try self.out.allocator.alloc(u8, @as(usize, rows) * k * 2);
        errdefer self.out.allocator.free(out);
        const pitch: usize = k * 2;
        var offset: usize = 0;
        for (parts) |part| {
            const view = try self.tensor(part.name, .bf16, .dense, &.{ part.rows, k });
            defer view.release();
            const src = view.bytes;
            const dst = out[offset..][0..src.len];
            switch (part.order) {
                .natural => @memcpy(dst, src),
                .output_columns => {
                    for (0..part.rows) |r| for (0..32) |h| {
                        const at = r * pitch + h * 256;
                        const from = r * pitch + sourceHead(h, 1) * 256;
                        @memcpy(dst[at..][0..256], src[from..][0..256]);
                    };
                },
                .qkv_heads, .value_heads => {
                    const prefix: usize = if (part.order == .qkv_heads) 4096 else 0;
                    @memcpy(dst[0 .. prefix * pitch], src[0 .. prefix * pitch]);
                    const head_bytes = part.head_width * pitch;
                    for (0..32) |h| {
                        const at = prefix * pitch + h * head_bytes;
                        const from = prefix * pitch + sourceHead(h, 1) * head_bytes;
                        @memcpy(dst[at..][0..head_bytes], src[from..][0..head_bytes]);
                    }
                },
            }
            offset += src.len;
        }
        try self.putBf16(name, out, rows, k);
        self.out.allocator.free(out);
    }

    fn mixer(self: *Loader, comptime name: []const u8, comptime source: []const u8) !void {
        try self.floats(name ++ "_norm.weight", source ++ ".hc_norm.weight", &.{8192}, .add_one, .natural);
        try self.dense(name ++ "_up.weight", source ++ ".input_mix_weight_up.weight", 8192, 256);
        if (self.layer == null) {
            try self.dense(name ++ "_down.weight", source ++ ".input_mix_weight_down.weight", 256, 8192);
        } else try self.joined(name ++ "_down_inject.weight", 8192, &.{
            .{ .name = source ++ ".input_mix_weight_down.weight", .rows = 256 },
            .{ .name = source ++ ".block_inject_weight.weight", .rows = 4 },
        });
    }

    fn attention(self: *Loader) !void {
        const prefix = "self_attn.";
        inline for (.{ "q", "k", "v", "output" }, .{ "q", "k", "v", "o" }, .{ 8192, 512, 512, 2048 }, .{ 2048, 2048, 2048, 4096 }) |dst, src, n, k|
            try self.dense("attn_" ++ dst ++ ".weight", prefix ++ src ++ "_proj.weight", n, k);
        inline for (.{ "q", "k" }) |qk| {
            try self.floats("attn_" ++ qk ++ "_norm.weight", prefix ++ qk ++ "_norm.weight", &.{256}, .add_one, .natural);
            try self.floats("indexer." ++ qk ++ "_norm.weight", prefix ++ "indexer." ++ qk ++ "_layernorm.weight", &.{128}, .add_one, .natural);
        }
        const view = try self.tensor(prefix ++ "indexer.index_qk_proj.weight", .bf16, .dense, &.{ 640, 2048 });
        defer view.release();
        const qk = view.bytes;
        try self.putBf16("indexer.q_proj.weight", qk[0 .. 512 * 2048 * 2], 512, 2048);
        try self.putBf16("indexer.k_proj.weight", qk[512 * 2048 * 2 ..], 128, 2048);
    }

    fn recurrent(self: *Loader) !void {
        const p = "linear_attn.";
        try self.joined("attn_qkv_gate.weight", 2048, &.{
            .{ .name = p ++ "in_proj_qkv.weight", .rows = 8192, .order = .qkv_heads },
            .{ .name = p ++ "in_proj_z.weight", .rows = 4096, .order = .value_heads },
        });
        try self.joined("ssm_beta_alpha.weight", 2048, &.{
            .{ .name = p ++ "in_proj_b.weight", .rows = 32, .order = .value_heads, .head_width = 1 },
            .{ .name = p ++ "in_proj_a.weight", .rows = 32, .order = .value_heads, .head_width = 1 },
        });
        try self.joined("ssm_out.weight", 4096, &.{.{ .name = p ++ "out_proj.weight", .rows = 2048, .order = .output_columns }});
        try self.floats("ssm_norm.weight", p ++ "norm.weight", &.{128}, .identity, .natural);
        try self.floats("ssm_a", p ++ "A_log", &.{32}, .negative_exp, .value_heads);
        try self.floats("ssm_dt.bias", p ++ "dt_bias", &.{32}, .identity, .value_heads);
        try self.floats("ssm_conv1d.weight", p ++ "conv1d.weight", &.{ 8192, 1, 4 }, .identity, .qkv_heads);
    }

    fn scale(self: *Loader, src: []const u8, shape: []const i64) !f32 {
        const view = try self.tensor(src, .f32, .dense, shape);
        defer view.release();
        const x: f32 = @bitCast(std.mem.readInt(u32, view.bytes[0..4], .little));
        if (!std.math.isFinite(x) or x <= 0) return error.InvalidQuantizationScale;
        return x;
    }

    /// A routed (top-8 of 256) expert projection: 256 independent NVFP4
    /// matrices (E2M1 nibbles plus an E4M3 scale per 16), each with its own
    /// `weight_scale_2` (an outer scale applied once per projection, not
    /// folded into the block scales) and `input_scale` (a fixed per-expert
    /// activation quantization scale; see `qwen4_ops.zig`'s MoE dispatch
    /// for how both are applied). `qwen4_nvfp4.zig`'s `experts` assembles
    /// the identical, pre-interleave byte layout before uploading and
    /// tile-packing it for the Blackwell MMA path; this keeps that same
    /// plain, row-major layout (expert-major, then output row, then packed
    /// column) since the generic scalar projection kernel
    /// (`routed_block_scaled_projection.zig`'s non-interleaved `Request`)
    /// reads it directly, with no GPU-side repacking.
    fn experts(self: *Loader, comptime proj: []const u8, n: u32, k: u32) !void {
        const values_per_expert = @as(usize, n) * k / 2;
        const scales_per_expert = @as(usize, n) * k / 16;
        const values = try self.out.allocator.alloc(u8, 256 * values_per_expert);
        errdefer self.out.allocator.free(values);
        const scales = try self.out.allocator.alloc(u8, 256 * scales_per_expert);
        errdefer self.out.allocator.free(scales);
        const weight_scale_2 = try self.out.allocator.alloc(f32, 256);
        errdefer self.out.allocator.free(weight_scale_2);
        const input_scale = try self.out.allocator.alloc(f32, 256);
        errdefer self.out.allocator.free(input_scale);
        for (0..256) |e| {
            var buf: [100]u8 = undefined;
            const pattern = "mlp.experts.{d}." ++ proj ++ "_proj.";
            const w = try self.tensor(try std.fmt.bufPrint(&buf, pattern ++ "weight", .{e}), .u8, .dense, &.{ n, k / 2 });
            const s = try self.tensor(try std.fmt.bufPrint(&buf, pattern ++ "weight_scale", .{e}), .u8, .e4m3fn, &.{ n, k / 16 });
            @memcpy(values[e * values_per_expert ..][0..w.bytes.len], w.bytes);
            // The MMA scale operand is unsigned E4M3. Positive zero is valid
            // for a zero block. Signed scales and the reserved NaN are
            // invalid (same check as `qwen4_nvfp4.zig`'s `experts`).
            for (s.bytes) |code| if (code >= 0x7f) return error.InvalidQuantizationScale;
            @memcpy(scales[e * scales_per_expert ..][0..s.bytes.len], s.bytes);
            w.release();
            s.release();
            weight_scale_2[e] = try self.scale(try std.fmt.bufPrint(&buf, pattern ++ "weight_scale_2", .{e}), &.{});
            input_scale[e] = try self.scale(try std.fmt.bufPrint(&buf, pattern ++ "input_scale", .{e}), &.{});
        }
        try self.putRaw("ffn_" ++ proj ++ "_exps.weight", values, .u8, &.{ @as(i64, 256) * n, k / 2 });
        try self.putRaw("ffn_" ++ proj ++ "_exps.scales", scales, .u8, &.{ @as(i64, 256) * n, k / 16 });
        try self.putRaw("ffn_" ++ proj ++ "_exps.weight_scale_2", std.mem.sliceAsBytes(weight_scale_2), .f32, &.{256});
        try self.putRaw("ffn_" ++ proj ++ "_exps.input_scale", std.mem.sliceAsBytes(input_scale), .f32, &.{256});
    }

    /// A raw host buffer under an alias name, with no further copy: `bytes`
    /// must already be allocator-owned (the caller hands ownership to the
    /// tensor store). `bytes` keeps the alignment it was actually allocated
    /// with (e.g. `std.mem.sliceAsBytes` of a `[]f32`, not a fresh `[]u8`
    /// allocation), so `data_alignment` must match `dtype`'s native
    /// alignment, not byte alignment, or a later `Tensor.deinit` frees with
    /// the wrong alignment and the allocator panics on the mismatch.
    fn putRaw(self: *Loader, name: []const u8, bytes: []u8, dtype: DType, shape: []const i64) !void {
        var t: Tensor = undefined;
        t.data = bytes;
        t.dtype = dtype;
        t.shape = try self.out.allocator.dupe(i64, shape);
        t.name = name;
        t.allocator = self.out.allocator;
        t.owns_data = true;
        t.owns_shape = true;
        t.data_alignment = .fromByteUnits(dtype.byteSize());
        t.mmap_source_bytes = null;
        t.shared_storage = null;
        t.admitted_storage_domain = null;
        t.lifetime = null;
        try self.putName(name, t);
    }

    fn ple(self: *Loader) !PleScale {
        const p = "ple.ple_embedding.";
        var cfg: [35]u64 = undefined;
        var offset: usize = 0;
        inline for (.{ "layer_multipliers", "ngram_heads_offsets", "ngram_heads_vocab_sizes" }, .{ 3, 16, 16 }) |field, count| {
            const view = try self.tensor(p ++ field, .i64, .dense, &.{count});
            defer view.release();
            for (0..count) |i| cfg[offset + i] = std.mem.readInt(u64, view.bytes[i * 8 ..][0..8], .little);
            offset += count;
        }
        for (cfg[3..19], cfg[19..35]) |base, count| {
            if (base >= nvfp4.table_rows or count == 0 or count > nvfp4.table_rows - base) return error.InvalidNgramTable;
        }
        const sf = try self.scale(p ++ "ngram_embedding.weight_scale", &.{1});
        const table = try self.out.allocator.alloc(u8, @as(usize, nvfp4.table_rows) * 128);
        errdefer self.out.allocator.free(table);
        for (0..128) |i| {
            var buf: [100]u8 = undefined;
            const src = try std.fmt.bufPrint(&buf, p ++ "ngram_embedding.shard_{d}.weight", .{i});
            const data = try self.tensor(src, .u8, .e4m3fn, &.{ nvfp4.rows_per_shard, 128 });
            defer data.release();
            @memcpy(table[i * data.bytes.len ..][0..data.bytes.len], data.bytes);
        }
        self.out.ple_table = table;
        try self.dense("ple_key.weight", "ple.key_proj.weight", 8192, 2048);
        try self.dense("ple_value.weight", "ple.value_proj.weight", 2048, 2048);
        inline for (.{ "key", "query", "conv" }) |part|
            try self.floats("ple_norm_" ++ part ++ ".weight", "ple.norm_" ++ part ++ ".weight", &.{8192}, .add_one, .natural);
        const conv = try self.tensor("ple.conv1d.weight", .bf16, .dense, &.{ 8192, 1, 4 });
        defer conv.release();
        try self.putBf16("ple_conv1d.weight", conv.bytes, 8192, 4);
        return .{ .value = sf, .cfg = cfg };
    }
};

/// Build every non-expert tensor `qwen4_ops.zig` reads, keyed exactly like
/// `native_qwen4_ops.zig` keys a GGUF checkpoint's lazy weights
/// (`blk.N.<name>`, or bare for the three layer-independent tensors).
/// `index_path` is the checkpoint's `model.safetensors.index.json`.
pub fn load(allocator: std.mem.Allocator, index_path: []const u8) !Weights {
    const reader = try st.ShardedReader.initAbsoluteWithOptions(allocator, index_path, .{ .allow_e4m3fn = true });
    defer reader.deinit();
    var out: Weights = .{ .allocator = allocator, .arena_state = std.heap.ArenaAllocator.init(allocator) };
    errdefer out.deinit();
    var l: Loader = .{ .a = allocator, .reader = reader, .out = &out };
    try l.dense("token_embd.weight", "embed_tokens.weight", 248320, 2048);
    try l.dense("output.weight", "lm_head.weight", 248320, 2048);
    try l.mixer("output_hc", "hyper_connection_mixer");
    for (0..40) |layer| {
        l.layer = layer;
        if (layer == 1) out.ple_scale = try l.ple();
        try l.mixer("hc_attn", "attn_hyper_connection");
        try l.mixer("hc_ffn", "mlp_hyper_connection");
        if (layer % 4 == 3) try l.attention() else try l.recurrent();
        try l.floats("ffn_gate_inp.weight", "mlp.gate.weight", &.{ 256, 2048 }, .identity, .natural);
        try l.floats("ffn_gate_inp_shexp.weight", "mlp.shared_expert_gate.weight", &.{ 1, 2048 }, .identity, .natural);
        inline for (.{ "gate", "up", "down" }, .{ 512, 512, 2048 }, .{ 2048, 2048, 512 }) |part, n, k| {
            try l.dense("ffn_" ++ part ++ "_shexp.weight", "mlp.shared_expert." ++ part ++ "_proj.weight", n, k);
            try l.experts(part, n, k);
        }
    }
    // The loop above leaves `l.layer` set to the last layer; reset it so
    // this shared, non-per-layer tensor is stored under its bare name
    // (`putName` prefixes with `blk.{layer}.` whenever `layer` is set),
    // matching `qwen4_ops.zig`'s `self.weight(null, "ffn_exps.denominator")`.
    l.layer = null;
    const denominator = try allocator.alloc(f32, 1);
    denominator[0] = 1.0;
    try l.putRaw("ffn_exps.denominator", std.mem.sliceAsBytes(denominator), .f32, &.{1});
    return out;
}

const Store = struct {
    const vtable = tensor_store_mod.TensorStore.VTable{
        .visitStorageSpans = null,
        .kind = @ptrCast(&kindImpl),
        .weightSource = @ptrCast(&weightSourceImpl),
        .describeTensor = @ptrCast(&describeTensorImpl),
        .describeTensorRange = @ptrCast(&describeTensorRangeImpl),
        .loadTensorRef = @ptrCast(&loadTensorRefImpl),
        .loadQuantizedStorageRef = @ptrCast(&loadQuantizedStorageRefImpl),
        .discardTensorFileCache = &discardTensorFileCacheNoop,
        .preserveFileCacheOnDeinit = @ptrCast(&preserveFileCacheOnDeinitImpl),
        .ggufFile = @ptrCast(&ggufFileImpl),
        .deinit = @ptrCast(&deinitNoop),
    };

    fn kindImpl(_: *Weights) tensor_store_mod.StoreKind {
        return .safetensors;
    }

    fn weightSourceImpl(_: *Weights) !?weight_source_mod.WeightSource {
        return null;
    }

    /// Every tensor is already built (see `load`): this is a plain lookup
    /// by its alias, not a second read.
    fn describeTensorImpl(self: *Weights, allocator: std.mem.Allocator, name: []const u8) !LazyTensorRef {
        const t = self.tensors.get(name) orelse return error.TensorNotFound;
        return .{ .name = try allocator.dupe(u8, name), .byte_len = t.data.len, .quantized = false };
    }

    fn describeTensorRangeImpl(_: *Weights, _: std.mem.Allocator, _: []const u8) !?TensorRangeRef {
        return null;
    }

    fn loadTensorRefImpl(self: *Weights, tensor_ref: *const LazyTensorRef) !weight_source_mod.LoadedWeight {
        const source = self.tensors.get(tensor_ref.name) orelse return error.TensorNotFound;
        var copy: Tensor = undefined;
        copy.data = try self.allocator.dupe(u8, source.data);
        copy.dtype = source.dtype;
        copy.shape = try self.allocator.dupe(i64, source.shape);
        copy.name = tensor_ref.name;
        copy.allocator = self.allocator;
        copy.owns_data = true;
        copy.owns_shape = true;
        copy.data_alignment = source.data_alignment;
        copy.mmap_source_bytes = null;
        copy.shared_storage = null;
        copy.admitted_storage_domain = null;
        copy.lifetime = null;
        return .{ .tensor = copy, .quantized = false };
    }

    fn loadQuantizedStorageRefImpl(_: *Weights, _: *const LazyTensorRef) !?weight_source_mod.QuantizedStorage {
        return null;
    }

    fn discardTensorFileCacheNoop(_: *anyopaque, _: []const u8) void {}

    fn preserveFileCacheOnDeinitImpl(_: *Weights) void {}

    fn ggufFileImpl(_: *Weights) ?*const @import("../gguf/root.zig").format.File {
        return null;
    }

    fn deinitNoop(_: *Weights) void {
        // `Weights.deinit` is called explicitly by the owner (the CLI's
        // `Opened.close`/an architecture session), which also owns the
        // `*Weights` this store points at; the generic `TensorStore`
        // consumer never allocates or frees the store itself.
    }
};

test "qwen4 nvfp4 weights: putBf16 stores a plain byte copy under the alias name, untransformed" {
    try built_architectures.skipUnless(.qwen4);
    const allocator = std.testing.allocator;
    var out: Weights = .{ .allocator = allocator, .arena_state = std.heap.ArenaAllocator.init(allocator) };
    defer out.deinit();
    var loader: Loader = .{ .a = allocator, .reader = undefined, .out = &out };
    // A fake 2-row, k=4 BF16 tensor: rows [1,2,3,4] and [5,6,7,8]. `dense`/
    // `putBf16` (used for every untransformed checkpoint tensor: the dense
    // attention/shared-expert/PLE projections and the embedding/output
    // heads) must reproduce these bytes exactly under the alias key, with
    // no reordering.
    const rows = [_]u16{ 1, 2, 3, 4, 5, 6, 7, 8 };
    try loader.putBf16("fused", std.mem.sliceAsBytes(&rows), 2, 4);
    const t = out.tensors.get("fused").?;
    try std.testing.expectEqual(DType.bf16, t.dtype);
    try std.testing.expectEqualSlices(i64, &.{ 2, 4 }, t.shape);
    try std.testing.expectEqualSlices(u8, std.mem.sliceAsBytes(&rows), t.data);
}

test "qwen4 nvfp4 weights: putRaw stores an owned buffer verbatim under its alias, for the routed experts' E2M1/E4M3/F32 arrays" {
    try built_architectures.skipUnless(.qwen4);
    const allocator = std.testing.allocator;
    var out: Weights = .{ .allocator = allocator, .arena_state = std.heap.ArenaAllocator.init(allocator) };
    defer out.deinit();
    var loader: Loader = .{ .a = allocator, .reader = undefined, .out = &out };
    // `experts` hands `putRaw` already-owned buffers for four different
    // dtypes (E2M1 nibbles and E4M3 scale codes as `.u8`, `weight_scale_2`/
    // `input_scale` as `.f32`); exercise the `.f32` case end to end, since
    // the `.u8` case is just a byte copy identical to `putBf16`'s test.
    const weight_scale_2 = try allocator.alloc(f32, 3);
    weight_scale_2[0] = 0.5;
    weight_scale_2[1] = 1.25;
    weight_scale_2[2] = 2.0;
    try loader.putRaw("ffn_gate_exps.weight_scale_2", std.mem.sliceAsBytes(weight_scale_2), .f32, &.{3});
    const t = out.tensors.get("ffn_gate_exps.weight_scale_2").?;
    try std.testing.expectEqual(DType.f32, t.dtype);
    try std.testing.expectEqualSlices(i64, &.{3}, t.shape);
    inline for (.{ 0.5, 1.25, 2.0 }, 0..) |want, i| {
        const got: f32 = @bitCast(std.mem.readInt(u32, t.data[i * 4 ..][0..4], .little));
        try std.testing.expectEqual(@as(f32, want), got);
    }
}

test "qwen4 nvfp4 weights: sourceHead is the bijection (h%16)*2+h/16 from checkpoint head h to graph head" {
    try built_architectures.skipUnless(.qwen4);
    // Lock down `sourceHead`'s literal formula (checkpoint index h, 32
    // value heads, 16 keys x 2 values-within-key) against a value computed
    // independently of `qwen4_nvfp4.zig`'s source, so a future edit to
    // either copy is caught by a mismatch here. This file reuses the one
    // `pub` `sourceHead` rather than a second copy of the permutation
    // itself (see its doc comment in `qwen4_nvfp4.zig`).
    for (0..32) |h| {
        const want = (h % 16) * 2 + h / 16;
        try std.testing.expectEqual(want, sourceHead(h, 1));
    }
    // It is still a bijection on 0..32 (every graph head position is hit
    // exactly once), so no value head is dropped or duplicated.
    var seen: [32]bool = @splat(false);
    for (0..32) |h| {
        const j = sourceHead(h, 1);
        try std.testing.expect(!seen[j]);
        seen[j] = true;
    }
    // width > 1: the permutation moves whole `width`-wide blocks, so the
    // in-block offset passes through unchanged.
    try std.testing.expectEqual(@as(usize, ((0 % 16) * 2 + 0 / 16) * 4 + 2), sourceHead(0 * 4 + 2, 4));
    try std.testing.expectEqual(@as(usize, ((16 % 16) * 2 + 16 / 16) * 4 + 2), sourceHead(16 * 4 + 2, 4));
}

const built_architectures = @import("built.zig");
