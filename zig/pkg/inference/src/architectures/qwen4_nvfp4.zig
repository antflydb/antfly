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

//! RadixArk's Qwen4-35B-A3B ModelOpt text checkpoint. The dense trunk stays
//! BF16, routed matrices retain E2M1 weights, and PLE retains its E4M3 table.
const std = @import("std");
const st = @import("../models/safetensors.zig");
const file = @import("../util/c_file.zig");
const Matrix = @import("qwen4_graph.zig").Matrix;
const Device = @import("../ops/cuda/hybrid_decode.zig").Device;
const Manifest = @import("../models/manifest.zig").ModelManifest;
const DType = @import("../backends/tensor.zig").DType;

pub const Weights = struct {
    matrices: std.StringHashMapUnmanaged(Matrix) = .empty,
    draft: ?*@import("qwen4_graph.zig").Model = null,
    needs_dense_staging: bool = false,
    ple_cfg: u64 = 0,
    ple_scale: u64 = 0,
    ple_table: u64 = 0,
    sharded_ple: bool = false,
};

fn matches(a: std.mem.Allocator, path: ?[]const u8, limit: usize, expected: []const u8) bool {
    var region = file.MmapRegion.initLimited(a, path orelse return false, limit) catch return false;
    defer region.deinit();
    var digest: [32]u8 = undefined;
    std.crypto.hash.sha2.Sha256.hash(region.data, &digest, .{});
    return std.mem.eql(u8, &std.fmt.bytesToHex(digest, .lower), expected);
}

// The graph hardcodes the layer schedule, vocabulary, rotary and PLE geometry.
pub fn matchesRelease(a: std.mem.Allocator, man: *const Manifest) bool {
    return man.nativeWeightArtifactKind() == .sharded_safetensors and
        matches(a, man.config_path, 64 << 10, "a8ef46632c62dbc4a69372d806da844df0a7add1da899a8c9d4b973666f684e7") and
        matches(a, man.safetensors_index_path, 16 << 20, "d9a3a102b669ec1be69fb9fd532e4f8dab63a6505240c677ae3a276ab215294c");
}

// The checkpoint includes one unquantized draft layer. Its two expert
// tensors contain 256 BF16 triples. The remaining allowance covers both
// FCs, Q/K/V/O, three mixers, router, norms and the shared expert. The
// embedding and vocabulary projection alias the target weights.
// The first full-attention slot in the graph schedule. Draft weights have
// their own dictionary and the draft view points at its own KV bank.
pub const draft_attention_slot = 3;
pub const draft_bytes = 256 * 3 * 2048 * 512 * 2 + (128 << 20);

pub fn draftRequested() bool {
    return @import("antfly_platform").env.getenvBool("ANTFLY_QWEN4_CUDA_MTP");
}

pub const rows_per_shard = 1250028;
const table_shards = 128;
pub const table_rows = table_shards * rows_per_shard;
pub const table_bytes: usize = table_rows * 128;
const Bank = @import("../ops/cuda/mapped_readonly_bank.zig").Bank;
const process_budget = &@import("../ops/cuda/allocation_budget.zig").process_device_allocations;

pub const TablePlacement = enum { upload, lazy, prefault };

pub fn tablePlacement() !TablePlacement {
    const raw = @import("antfly_platform").env.getenv("ANTFLY_QWEN4_CUDA_PLE") orelse return .upload;
    return std.meta.stringToEnum(TablePlacement, raw) orelse error.InvalidTablePlacement;
}

pub fn mappedTableBudget() usize {
    // Independent page-aligned mappings can include partial pages at both ends.
    return table_bytes + table_shards * (2 * std.heap.pageSize());
}

/// One owner per resident model. Each mapping is independent of the temporary
/// safetensors reader and covers only its tensor plus the two boundary pages.
pub const MappedTable = struct {
    banks: [table_shards]Bank = undefined,
    count: usize = 0,
    charged: usize = 0,

    fn append(self: *MappedTable, gpu: *Device, src: Source, prefault: bool) !u64 {
        const mapping = src.mapping orelse return error.InvalidCheckpointTensor;
        const offset = file.mappedSliceOffset(mapping.data, src.bytes) orelse return error.InvalidCheckpointTensor;
        if (self.count >= table_shards or src.bytes.len != table_bytes / table_shards) return error.InvalidNgramTable;
        const bank = (try Bank.openPrepaidBytes(mapping.fd, offset, src.bytes.len, &gpu.ctx.device_allocations, process_budget)) orelse return error.MappedWeightUnavailable;
        self.banks[self.count] = bank;
        self.count += 1;
        self.charged += bank.charged_bytes;
        if (prefault) {
            var read = file.MmapRegion.SequentialRead.begin(bank.mapping, bank.data);
            defer read.deinit();
            read.populateForRead();
        } else file.MmapRegion.adviseBytesRandom(bank.mapping);
        return @intFromPtr(bank.data.ptr);
    }

    pub fn deinit(self: *MappedTable, gpu: *Device) void {
        for (self.banks[0..self.count]) |*bank| bank.close(&gpu.ctx.device_allocations, process_budget);
        self.* = .{};
    }
};

// The two endpoints, mixers and shared expert are BF16. The router,
// normalization and recurrent constants are widened once. Indexer q/k share
// a single allocation. Only the bank currently being tiled needs a second copy.
pub const dense_staging_bytes: usize = 12288 * 2048 * @sizeOf(u16);
pub const bank_payload_bytes: usize = 256 * 512 * 2048 / 16 * 9;
pub const resident_bytes: u64 = blk: {
    const mixer = 8192 * 4 + 2 * 8192 * 256 * 2;
    const endpoints = 2 * 248320 * 2048 * 2 + mixer;
    const expert = @as(u64, bank_payload_bytes) + 2 * 256 * 4;
    const layer = 2 * (mixer + 4 * 8192 * 2) + 257 * 2048 * 4 + 3 * (2048 * 512 * 2 + expert);
    const attention = ((8192 + 512 + 512 + 640) * 2048 + 2048 * 4096) * 2 + (256 + 128) * 2 * 4;
    const recurrent = (12288 * 2048 + 64 * 2048 + 2048 * 4096) * 2 + (128 + 32 + 32 + 8192 * 4) * 4;
    const ple = 35 * 8 + 4 + table_rows * 128 + (8192 + 2048) * 2048 * 2 + 3 * 8192 * 4 + 8192 * 4 * 2;
    break :blk endpoints + 40 * layer + 10 * attention + 30 * recurrent + ple;
};
const ScalarOp = enum { identity, add_one, negative_exp };
const Order = enum { natural, value_heads, qkv_heads, output_columns };

// The recurrent graph numbers value heads as [value within key, key].
// The source checkpoint orders them [key, value within key]. Public so
// `qwen4_nvfp4_weights.zig` (the ops-forward adapter for this same
// checkpoint) reorders identically instead of a second copy of this
// permutation.
pub fn sourceHead(index: usize, width: usize) usize {
    const head = index / width;
    return ((head % 16) * 2 + head / 16) * width + index % width;
}

const Source = struct {
    bytes: []const u8,
    mapping: ?*file.MmapRegion = null,

    // A GB10 shares physical memory with the file cache. Drop consumed pages
    // after the host copy or synchronized upload. Small scales share pages.
    fn release(self: Source) void {
        const mapping = self.mapping orelse return;
        if (self.bytes.len >= 65536)
            mapping.discardFileRange(@intFromPtr(self.bytes.ptr) - @intFromPtr(mapping.data.ptr), self.bytes.len);
    }

    fn uploadTo(self: Source, gpu: *Device, dst: u64) !void {
        var at: usize = 0;
        while (at < self.bytes.len) {
            const count = @min(self.bytes.len - at, 32 << 20);
            const chunk: Source = .{ .bytes = self.bytes[at..][0..count], .mapping = self.mapping };
            try gpu.upload(dst + at, chunk.bytes);
            chunk.release();
            at += count;
        }
    }
};

fn uniformInputScale(scales: []const f32) ?f32 {
    for (scales[1..]) |scale| if (scale != scales[0]) return null;
    return scales[0];
}

test "Qwen4 calibrated input reuse requires identical scales across the bank" {
    try std.testing.expectEqual(@as(?f32, 0.25), uniformInputScale(&.{ 0.25, 0.25 }));
    try std.testing.expectEqual(@as(?f32, null), uniformInputScale(&.{ 0.25, 0.25, 0.25000003 }));
}

const Loader = struct {
    a: std.mem.Allocator,
    arena: std.mem.Allocator,
    reader: *st.ShardedReader,
    gpu: *Device,
    result: Weights = .{},
    q8_dense: bool = false,
    mapped_table: ?*MappedTable = null,
    prefault: bool = false,
    draft: bool = false,
    sequential_mapping: ?*file.MmapRegion = null,
    layer: ?usize = null,

    fn tensor(self: *Loader, suffix: []const u8, dtype: DType, encoding: st.Encoding, shape: []const i64) !Source {
        var buf: [256]u8 = undefined;
        const name = if (self.draft)
            try std.fmt.bufPrint(&buf, "{s}{s}", .{ if (self.layer == null) "mtp." else "mtp.layers.0.", suffix })
        else if (self.layer) |l|
            try std.fmt.bufPrint(&buf, "model.language_model.layers.{d}.{s}", .{ l, suffix })
        else if (std.mem.eql(u8, suffix, "lm_head.weight")) suffix else try std.fmt.bufPrint(&buf, "model.language_model.{s}", .{suffix});
        const t = try self.reader.findTensorMeta(name);
        if (dtype != t.meta.dtype or encoding != t.meta.encoding or !std.mem.eql(i64, t.meta.shape, shape)) return error.InvalidCheckpointTensor;
        const raw = try t.reader.rawTensorBytes(name);
        // The generic sharded reader sets random access after the header.
        // This resident loader scans whole banks, including 64 KiB scales.
        // Switch at shard boundaries to avoid a fault per page and avoid
        // splitting the mapping into one advice region per expert.
        const mapping = &t.reader.mmap_region.?;
        if (self.sequential_mapping != mapping) {
            file.MmapRegion.adviseBytesSequential(mapping.data);
            self.sequential_mapping = mapping;
        }
        return .{ .bytes = raw, .mapping = mapping };
    }

    fn put(self: *Loader, name: []const u8, matrix: Matrix) !void {
        const key = if (self.layer) |l| try std.fmt.allocPrint(self.arena, "blk.{d}.{s}", .{ l, name }) else try self.arena.dupe(u8, name);
        try self.result.matrices.putNoClobber(self.arena, key, matrix);
    }

    fn upload(self: *Loader, raw: []const u8) !u64 {
        const p = try self.gpu.allocate(raw.len);
        const src: Source = .{ .bytes = raw };
        try src.uploadTo(self.gpu, p);
        return p;
    }

    fn dense(self: *Loader, name: []const u8, src: []const u8, n: u32, k: u32) !void {
        const view = try self.tensor(src, .bf16, .dense, &.{ n, k });
        try self.putBf16(name, view, n, k);
    }

    fn putBf16(self: *Loader, name: []const u8, src: Source, n: u32, k: u32) !void {
        const raw = try self.gpu.allocate(src.bytes.len);
        try src.uploadTo(self.gpu, raw);
        const head = std.mem.eql(u8, name, "output.weight");
        // Token embeddings need random row access. The shared expert uses
        // BF16 GEMMs even for singleton steps. Keep both in their source layout.
        if (self.q8_dense and (head or (n >= 256 and n < 248320 and !std.mem.endsWith(u8, name, "_shexp.weight")))) {
            if (try self.gpu.tryPackQ8Dot(raw, k, n)) |matrix| {
                const owned = try self.arena.create(@TypeOf(matrix));
                owned.* = matrix;
                if (!head) self.result.needs_dense_staging = true;
                return self.put(name, .{ .p = 0, .q8_blocks = owned, .n = n, .k = k, .kind = .BF16 });
            }
        }
        if (k == 2048 and (head or n == 8192 or n == 12288)) {
            if (try self.gpu.tryPackBf16Weights(raw, k, n)) |matrix| {
                const owned = try self.arena.create(@TypeOf(matrix));
                owned.* = matrix;
                if (!head) self.result.needs_dense_staging = true;
                return self.put(name, .{ .p = 0, .packed_bf16 = owned, .n = n, .k = k, .kind = .BF16 });
            }
        }
        try self.put(name, .{ .p = raw, .n = n, .k = k, .kind = .BF16 });
    }

    fn floats(self: *Loader, name: []const u8, src: []const u8, shape: []const i64, op: ScalarOp, order: Order) !void {
        const view = try self.tensor(src, .bf16, .dense, shape);
        defer view.release();
        const bytes = view.bytes;
        const out = try self.a.alloc(f32, bytes.len / 2);
        defer self.a.free(out);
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
        try self.put(name, .{ .p = try self.upload(std.mem.sliceAsBytes(out)), .k = k, .n = @intCast(out.len / k), .kind = .F32 });
    }

    const Part = struct { name: []const u8, rows: u32, order: Order = .natural, head_width: usize = 128 };
    fn joined(self: *Loader, name: []const u8, k: u32, parts: []const Part) !void {
        var rows: u32 = 0;
        for (parts) |part| rows += part.rows;
        const out = try self.a.alloc(u8, @as(usize, rows) * k * 2);
        defer self.a.free(out);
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
        try self.putBf16(name, .{ .bytes = out }, rows, k);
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
        const p = try self.upload(qk);
        try self.put("indexer.q_proj.weight", .{ .p = p, .n = 512, .k = 2048, .kind = .BF16 });
        try self.put("indexer.k_proj.weight", .{ .p = p + 512 * 2048 * 2, .n = 128, .k = 2048, .kind = .BF16 });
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
        const bytes = (try self.tensor(src, .f32, .dense, shape)).bytes;
        const x: f32 = @bitCast(std.mem.readInt(u32, bytes[0..4], .little));
        if (!std.math.isFinite(x) or x <= 0) return error.InvalidQuantizationScale;
        return x;
    }

    fn experts(self: *Loader, comptime proj: []const u8, n: u32, k: u32) !void {
        const values_per_expert = @as(usize, n) * k / 2;
        const scales_per_expert = @as(usize, n) * k / 16;
        const values = try self.a.alloc(u8, 256 * values_per_expert);
        defer self.a.free(values);
        const scales = try self.a.alloc(u8, 256 * scales_per_expert);
        defer self.a.free(scales);
        var weight: [256]f32 = undefined;
        var input: [256]f32 = undefined;
        for (0..256) |e| {
            var buf: [100]u8 = undefined;
            const pattern = "mlp.experts.{d}." ++ proj ++ "_proj.";
            const w = try self.tensor(try std.fmt.bufPrint(&buf, pattern ++ "weight", .{e}), .u8, .dense, &.{ n, k / 2 });
            const s = try self.tensor(try std.fmt.bufPrint(&buf, pattern ++ "weight_scale", .{e}), .u8, .e4m3fn, &.{ n, k / 16 });
            @memcpy(values[e * values_per_expert ..][0..w.bytes.len], w.bytes);
            // The MMA scale operand is unsigned E4M3. Positive zero is valid
            // for a zero block. Signed scales and the reserved NaN are invalid.
            for (s.bytes) |code| if (code >= 0x7f) return error.InvalidQuantizationScale;
            @memcpy(scales[e * scales_per_expert ..][0..s.bytes.len], s.bytes);
            weight[e] = try self.scale(try std.fmt.bufPrint(&buf, pattern ++ "weight_scale_2", .{e}), &.{});
            input[e] = try self.scale(try std.fmt.bufPrint(&buf, pattern ++ "input_scale", .{e}), &.{});
        }
        // Release the 144 MiB bank together, after gathering scalar scales.
        // Discarding file ranges per expert also evicted adjacent projections
        // from the OS cache just before the next bank needed them. Clean file
        // pages are still reclaimable and the reader drops them on close.
        var shards = self.reader.readers.valueIterator();
        while (shards.next()) |shard| file.MmapRegion.adviseBytesDontNeed(shard.*.mmap_region.?.data);
        const w = try self.upload(values);
        defer self.gpu.free(w);
        const s = try self.upload(scales);
        defer self.gpu.free(s);
        const tiled_w = try self.gpu.allocate(values.len);
        const tiled_s = try self.gpu.allocate(scales.len);
        try self.gpu.run(.pack_nvfp4_tiles, 256 * (n / 16), 1, 256, &.{ tiled_w, tiled_s, w, s, k / 64, 4 });
        try self.gpu.sync();
        try self.put("ffn_" ++ proj ++ "_exps.weight", .{ .p = tiled_w, .block_scales = tiled_s, .input_scales = try self.upload(std.mem.asBytes(&input)), .uniform_input_scale = uniformInputScale(&input), .weight_scales = try self.upload(std.mem.asBytes(&weight)), .k = k, .n = n, .experts = 256, .kind = .NVFP4 });
    }

    fn loadDraft(self: *Loader) !void {
        // The target and drafter share one allocation ledger. The private
        // dictionary lets the layer use the ordinary full-attention adapter.
        var d: Loader = .{ .a = self.a, .arena = self.arena, .reader = self.reader, .gpu = self.gpu, .draft = true };
        inline for (.{ "token_embd.weight", "output.weight" }) |key|
            try d.put(key, self.result.matrices.get(key) orelse return error.MissingTensor);
        try d.mixer("output_hc", "hyper_connection_mixer");
        try d.floats("hidden_norm", "pre_fc_norm_hidden.weight", &.{8192}, .add_one, .natural);
        try d.floats("embedding_norm", "pre_fc_norm_embedding.weight", &.{2048}, .add_one, .natural);
        try d.dense("hidden_fc", "fc_hidden.weight", 2048, 2048);
        try d.dense("embedding_fc", "fc_embedding.weight", 2048, 2048);
        const zeros: [4]f32 = @splat(0);
        try d.put("broadcast", .{ .p = try d.upload(std.mem.asBytes(&zeros)), .k = 4, .kind = .F32 });
        d.layer = draft_attention_slot;
        try d.mixer("hc_attn", "attn_hyper_connection");
        try d.mixer("hc_ffn", "mlp_hyper_connection");
        try d.attention();
        try d.floats("ffn_gate_inp.weight", "mlp.gate.weight", &.{ 256, 2048 }, .identity, .natural);
        try d.floats("ffn_gate_inp_shexp.weight", "mlp.shared_expert_gate.weight", &.{ 1, 2048 }, .identity, .natural);
        inline for (.{ "gate", "up", "down" }, .{ 512, 512, 2048 }, .{ 2048, 2048, 512 }) |part, n, k|
            try d.dense("ffn_" ++ part ++ "_shexp.weight", "mlp.shared_expert." ++ part ++ "_proj.weight", n, k);
        inline for (.{ "gate_up", "down" }, .{ 1024, 2048 }, .{ 2048, 512 }) |part, n, k| {
            const src = try d.tensor("mlp.experts." ++ part ++ "_proj", .bf16, .dense, &.{ 256, n, k });
            const raw = try d.gpu.allocate(src.bytes.len);
            try src.uploadTo(d.gpu, raw);
            try d.put(part, .{ .p = raw, .n = n, .k = k, .experts = 256, .kind = .BF16 });
        }
        const draft = try self.arena.create(@import("qwen4_graph.zig").Model);
        draft.* = .{ .modelopt = d.result };
        self.result.draft = draft;
        self.result.needs_dense_staging = self.result.needs_dense_staging or d.result.needs_dense_staging;
    }

    fn ple(self: *Loader) !void {
        const p = "ple.ple_embedding.";
        var cfg: [35]u64 = undefined;
        var offset: usize = 0;
        inline for (.{ "layer_multipliers", "ngram_heads_offsets", "ngram_heads_vocab_sizes" }, .{ 3, 16, 16 }) |field, count| {
            const bytes = (try self.tensor(p ++ field, .i64, .dense, &.{count})).bytes;
            for (0..count) |i| cfg[offset + i] = std.mem.readInt(u64, bytes[i * 8 ..][0..8], .little);
            offset += count;
        }
        for (cfg[3..19], cfg[19..35]) |base, count| {
            if (base >= table_rows or count == 0 or count > table_rows - base) return error.InvalidNgramTable;
        }
        self.result.ple_cfg = try self.upload(std.mem.asBytes(&cfg));
        const sf = try self.scale(p ++ "ngram_embedding.weight_scale", &.{1});
        self.result.ple_scale = try self.upload(std.mem.asBytes(&sf));
        const table = if (self.mapped_table == null) try self.gpu.allocate(table_bytes) else 0;
        var addresses: [table_shards]u64 = undefined;
        for (0..table_shards) |i| {
            var buf: [100]u8 = undefined;
            const src = try std.fmt.bufPrint(&buf, p ++ "ngram_embedding.shard_{d}.weight", .{i});
            const data = try self.tensor(src, .u8, .e4m3fn, &.{ rows_per_shard, 128 });
            if (self.mapped_table) |owner| {
                addresses[i] = try owner.append(self.gpu, data, self.prefault);
            } else try data.uploadTo(self.gpu, table + i * data.bytes.len);
        }
        self.result.sharded_ple = self.mapped_table != null;
        self.result.ple_table = if (self.result.sharded_ple) try self.upload(std.mem.asBytes(&addresses)) else table;
        try self.dense("ple_key.weight", "ple.key_proj.weight", 8192, 2048);
        try self.dense("ple_value.weight", "ple.value_proj.weight", 2048, 2048);
        inline for (.{ "key", "query", "conv" }) |part|
            try self.floats("ple_norm_" ++ part ++ ".weight", "ple.norm_" ++ part ++ ".weight", &.{8192}, .add_one, .natural);
        const conv = try self.tensor("ple.conv1d.weight", .bf16, .dense, &.{ 8192, 1, 4 });
        defer conv.release();
        try self.put("ple_conv1d.weight", .{ .p = try self.upload(conv.bytes), .n = 8192, .k = 4, .kind = .BF16 });
    }
};

pub fn load(a: std.mem.Allocator, arena: std.mem.Allocator, man: *const Manifest, gpu: *Device) !Weights {
    return loadDense(a, arena, man, gpu, false, false, null);
}

pub fn loadDense(a: std.mem.Allocator, arena: std.mem.Allocator, man: *const Manifest, gpu: *Device, q8_dense: bool, draft: bool, owner: ?*MappedTable) !Weights {
    if (!matchesRelease(a, man)) return error.UnsupportedRelease;
    const reader = try st.ShardedReader.initAbsoluteWithOptions(a, man.safetensors_index_path.?, .{ .allow_e4m3fn = true });
    defer reader.deinit();
    const placement = if (owner != null) try tablePlacement() else TablePlacement.upload;
    if (placement != .upload and !gpu.ctx.driver.supportsPageableWeightAddresses(gpu.ctx.device))
        return error.UnsupportedCudaCapability;
    var l: Loader = .{
        .a = a,
        .arena = arena,
        .reader = reader,
        .gpu = gpu,
        .q8_dense = q8_dense,
        .mapped_table = if (placement != .upload) owner else null,
        .prefault = placement == .prefault,
    };
    try l.dense("token_embd.weight", "embed_tokens.weight", 248320, 2048);
    try l.dense("output.weight", "lm_head.weight", 248320, 2048);
    try l.mixer("output_hc", "hyper_connection_mixer");
    for (0..40) |layer| {
        l.layer = layer;
        if (layer == 1) try l.ple();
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
    if (draft) try l.loadDraft();
    return l.result;
}
