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

//! Qwen4-35B-A3B release adapter and its prefill and decode CUDA graphs.
const std = @import("std");
const fmt = @import("../gguf/format.zig");
const meta = @import("../gguf/metadata.zig");
const types = @import("../gguf/tensor_types.zig");
const WeightType = types.KnownTensorType;
const DevicePtr = u64;
const Handle = ?*anyopaque;
const tiled_prefill = @import("../tile/cuda_standalone.zig").paged_causal_prefill;
pub const max_ctx = 2048;
pub const fp8_max_ctx = 32768;
pub const fp8_chunk_rows = 256;
pub const grouped_fp8_chunk_rows = 2048;
pub const nvfp4_group_min_rows = 48;
// Top-eight routing averages 24 assignments per expert at this packet size.
const nvfp4_wide_group_min_rows = 768;
pub const execution_streams = 4;
const pool_width = 4;
const packed_kv_head_bytes = 264;
const packed_index_head_bytes = 132;
fn splits(capacity: u32) u32 {
    return divUp(@min(capacity, max_ctx + pool_width - 1), 128);
}
pub fn fp8LayerBytes(capacity: u32) usize {
    const kv = @as(usize, capacity) * 4 * packed_kv_head_bytes;
    return kv + if (capacity >= max_ctx + pool_width)
        @as(usize, 4 * 128 * 4) + (capacity / pool_width) * packed_index_head_bytes
    else
        0;
}
pub const vocab_size = 248320;
pub const end_of_text = 248044;
pub const turn_start = 248045;
pub const turn_end = 248046;
pub const think_start = 248068;
pub const think_end = 248069;
fn divUp(x: u32, n: u32) u32 {
    return (x + n - 1) / n;
}

pub const Op = @import("../ops/cuda/hybrid_decode_ops.zig").Op;
pub const Matrix = struct {
    p: DevicePtr,
    decode_weights: DevicePtr = 0,
    expert_tiles: DevicePtr = 0,
    prefill_bf16: DevicePtr = 0,
    packed_bf16: ?*const @import("../ops/cuda/dense_bf16_matvec.zig").PackedPointers = null,
    block_scales: DevicePtr = 0,
    weight_scales: DevicePtr = 0,
    input_scales: DevicePtr = 0,
    kind: WeightType,
    k: u32,
    n: u32 = 1,
    experts: u32 = 1,
};
pub const header_bytes = 32 << 20;

/// The tensor count of the two known Qwen4-35B-A3B `qwen4exp` Q4_K_M
/// releases this graph has run (the single-file checkpoint it was first
/// qualified on, and the multi-shard release merged into one file by
/// `gguf/merge.zig`): both publish the same 882 tensors, just requantized
/// differently tensor-by-tensor.
pub const expected_tensor_count: usize = 882;

/// Content-based qualification for the Qwen4-35B-A3B `qwen4exp` release
/// this graph's kernels are written against: the architecture name, decoder
/// geometry, DSA indexer configuration, and PLE head counts every kernel
/// below assumes, plus this release's tensor count.
///
/// Earlier qualification pinned one release by its exact file length and a
/// SHA256 hash of its header. That broke the moment the upstream repo
/// republished the same architecture as a differently-quantized, differently
/// split release: same tensors, different bytes. Per-tensor quantization is
/// instead resolved tensor-by-tensor as each weight loads (see
/// `pleTableFormatFromTensorType` in `qwen4_ops.zig` for one example), so
/// qualification only needs to confirm this is the geometry those loaders
/// and kernels were written for.
pub fn qualifiesRelease(parsed: *const fmt.File) bool {
    const v = meta.View.init(parsed);
    if (!std.mem.eql(u8, v.getString("general.architecture") orelse "", "qwen4exp")) return false;
    if (v.getU64("qwen4exp.block_count") != 40 or v.getU64("qwen4exp.embedding_length") != 2048) return false;
    if (v.getU64("qwen4exp.attention.indexer.top_k") != max_ctx or
        v.getU64("qwen4exp.attention.indexer.head_count") != 4 or
        v.getU64("qwen4exp.attention.indexer.key_length") != 128) return false;
    for ([_][]const u8{ "qwen4exp.ple.layer_multipliers", "qwen4exp.ple.head_offsets", "qwen4exp.ple.head_vocab_sizes" }, [_]usize{ 3, 16, 16 }) |key, count| {
        const field = v.find(key) orelse return false;
        if (field.value != .array or field.value.array.values.len != count) return false;
    }
    return parsed.tensors.len == expected_tensor_count;
}

fn flatPacked(t: fmt.TensorInfo) bool {
    if (t.tensor_type != .known) return false;
    const kind = t.tensor_type.known;
    return (kind == .Q4_K or kind == .Q6_K) and t.dimensions.len >= 2 and t.dimensions[1] % 16 == 0 and
        (std.mem.startsWith(u8, t.name, "blk.") or std.mem.eql(u8, t.name, "output.weight"));
}
const Packing = struct {
    flat: usize,
    tiles: usize,
    bf16: usize,
    fn forTensor(t: fmt.TensorInfo) Packing {
        if (!flatPacked(t)) return .{ .flat = 0, .tiles = 0, .bf16 = 0 };
        const experts = if (t.dimensions.len == 3) t.dimensions[2] else 1;
        const flat = t.dimensions[0] / 256 * t.dimensions[1] * experts * (if (t.tensor_type.known == .Q4_K) @as(usize, 148) else 212);
        return .{ .flat = flat, .tiles = if (experts > 1) flat else 0, .bf16 = if (t.dimensions.len == 2 and std.mem.startsWith(u8, t.name, "blk.")) t.dimensions[0] * t.dimensions[1] * 2 else 0 };
    }
};
pub const Storage = struct { peak: usize, resident: usize };
pub fn storage(a: std.mem.Allocator, file: []const u8, workspace: usize) !Storage {
    const prefix = file[0..@min(file.len, header_bytes)];
    var parsed = try fmt.parseWithExternalTokenizer(a, prefix);
    defer parsed.deinit(a);
    if (!qualifiesRelease(&parsed)) return error.UnsupportedRelease;
    var resident: usize = workspace + @sizeOf([35]u64);
    var peak = resident;
    for (parsed.tensors) |t| {
        const source = types.byteLen(t.tensor_type, t.dimensions) orelse return error.UnsupportedMatrix;
        const pack = Packing.forTensor(t);
        resident += source + pack.flat + pack.tiles + pack.bf16;
        peak = @max(peak, resident);
        if (pack.flat != 0) resident -= source;
    }
    return .{ .peak = peak, .resident = resident };
}
pub const nvfp4 = @import("qwen4_nvfp4.zig");
pub const Model = union(enum) {
    gguf: GgufModel,
    modelopt: nvfp4.Weights,

    pub fn load(io: std.Io, scratch: std.mem.Allocator, arena: std.mem.Allocator, path: []const u8, gpu: anytype) !Model {
        return .{ .gguf = try GgufModel.load(io, scratch, arena, path, gpu) };
    }

    fn get(m: *const Model, layer: ?usize, name: []const u8) !Matrix {
        var buf: [128]u8 = undefined;
        const key = if (layer) |l| try std.fmt.bufPrint(&buf, "blk.{d}.{s}", .{ l, name }) else name;
        return switch (m.*) {
            .gguf => |*g| g.get(key),
            .modelopt => |*w| w.matrices.get(key) orelse error.MissingTensor,
        };
    }

    fn pleConfig(m: *const Model) u64 {
        return switch (m.*) {
            inline else => |*w| w.ple_cfg,
        };
    }
};

const GgufModel = struct {
    parsed: fmt.File,
    tensor_indices: std.StringHashMapUnmanaged(usize),
    decode_weights: []DevicePtr,
    expert_tiles: []DevicePtr,
    prefill_bf16: []DevicePtr,
    raw: []DevicePtr,
    ple_cfg: DevicePtr,
    pub fn load(io: std.Io, scratch: std.mem.Allocator, arena: std.mem.Allocator, path: []const u8, gpu: anytype) !GgufModel {
        const f = try std.Io.Dir.cwd().openFile(io, path, .{});
        defer f.close(io);
        const size = try f.length(io);
        const header = try scratch.alloc(u8, header_bytes);
        defer scratch.free(header);
        const header_len = try f.readPositionalAll(io, header, 0);
        const parsed = try fmt.parseWithExternalTokenizer(arena, header[0..header_len]);

        // All graph dimensions and GGUF encodings below are pinned to this release.
        if (!qualifiesRelease(&parsed)) return error.UnsupportedRelease;
        try fmt.validateTensorDataRanges(&parsed, @intCast(size));
        const v = meta.View.init(&parsed);
        var cfg: [35]u64 = undefined;
        var index: usize = 0;
        for ([_][]const u8{ "qwen4exp.ple.layer_multipliers", "qwen4exp.ple.head_offsets", "qwen4exp.ple.head_vocab_sizes" }, [_]usize{ 3, 16, 16 }) |s, c| {
            const field = v.find(s) orelse return error.InvalidMetadata;
            if (field.value != .array or field.value.array.values.len != c) return error.InvalidMetadata;
            for (field.value.array.values) |item| {
                cfg[index] = switch (item) {
                    .u64 => |a| a,
                    .u32 => |a| a,
                    else => return error.InvalidMetadata,
                };
                index += 1;
            }
        }
        const cfg_ptr = try gpu.allocate(@sizeOf(@TypeOf(cfg)));
        try gpu.upload(cfg_ptr, std.mem.asBytes(&cfg));
        const buf = try scratch.alloc(u8, header_bytes);
        defer scratch.free(buf);
        const raw = try arena.alloc(DevicePtr, parsed.tensors.len);
        @memset(raw, 0);
        const prefill_bf16 = try arena.alloc(DevicePtr, parsed.tensors.len);
        @memset(prefill_bf16, 0);
        const decode_weights = try arena.alloc(DevicePtr, parsed.tensors.len);
        @memset(decode_weights, 0);
        const expert_tiles = try arena.alloc(DevicePtr, parsed.tensors.len);
        @memset(expert_tiles, 0);
        // Graph capture resolves each projection by name on every request.
        var tensor_indices: std.StringHashMapUnmanaged(usize) = .empty;
        try tensor_indices.ensureTotalCapacity(arena, @intCast(parsed.tensors.len));
        for (parsed.tensors, 0..) |t, i| {
            tensor_indices.putAssumeCapacityNoClobber(t.name, i);
            const len = types.byteLen(t.tensor_type, t.dimensions) orelse return error.UnsupportedMatrix;
            const source = try gpu.allocate(len);
            raw[i] = source;
            var at: usize = 0;
            while (at < len) {
                const amount = @min(buf.len, len - at);
                if (try f.readPositionalAll(io, buf[0..amount], t.data_offset + at) != amount) return error.TruncatedCheckpoint;
                try gpu.upload(source + at, buf[0..amount]);
                at += amount;
            }
            if (t.tensor_type != .known) return error.UnsupportedMatrix;
            const kind = t.tensor_type.known;
            const pack = Packing.forTensor(t);
            if (pack.flat != 0) {
                const k = t.dimensions[0];
                const n = t.dimensions[1];
                const e = if (t.dimensions.len == 3) t.dimensions[2] else 1;
                const blocks = k / 256 * n * e;
                decode_weights[i] = try gpu.allocate(pack.flat);
                const grid: u32 = @intCast(@min(blocks, 65535));
                try gpu.run(if (kind == .Q4_K) .flatpack4 else .flatpack6, grid, divUp(@intCast(blocks), grid), 64, &.{ source, decode_weights[i], blocks });
                if (e > 1) {
                    expert_tiles[i] = try gpu.allocate(pack.tiles);
                    try gpu.call(if (kind == .Q4_K) .pack4 else .pack6, @intCast(k / 256), @intCast(n / 16), @intCast(e), 256, 0, &.{ source, expert_tiles[i], k }, &.{});
                }
            }
            if (decode_weights[i] != 0) {
                if (pack.bf16 != 0) {
                    const count = t.dimensions[0] * t.dimensions[1];
                    prefill_bf16[i] = try gpu.allocate(pack.bf16);
                    try gpu.run(.expand_bf16, divUp(@intCast(count), 256), 1, 256, &.{ source, prefill_bf16[i], t.tensor_type.raw(), count });
                }
                try gpu.sync();
                gpu.free(source);
                raw[i] = 0;
            }
        }
        try gpu.sync();
        return .{ .decode_weights = decode_weights, .expert_tiles = expert_tiles, .prefill_bf16 = prefill_bf16, .parsed = parsed, .tensor_indices = tensor_indices, .raw = raw, .ple_cfg = cfg_ptr };
    }
    fn get(m: *const GgufModel, key: []const u8) !Matrix {
        const i = m.tensor_indices.get(key) orelse return error.MissingTensor;
        const t = m.parsed.tensors[i];
        return .{
            .decode_weights = m.decode_weights[i],
            .expert_tiles = m.expert_tiles[i],
            .prefill_bf16 = m.prefill_bf16[i],
            .p = m.raw[i],
            .k = @intCast(t.dimensions[0]),
            .n = if (t.dimensions.len > 1) @intCast(t.dimensions[1]) else 1,
            .experts = if (t.dimensions.len > 2) @intCast(t.dimensions[2]) else 1,
            .kind = t.tensor_type.known,
        };
    }
};
// The resident fitter captures normalized queries and binds request-owned KV
// planes. Exact generation uses the original interleaved state layout.
pub const AttentionHistory = struct { k: u64, v: u64, pos: u64, capacity: u32 };
pub const HistoryHooks = struct {
    context: *anyopaque,
    after_rotary: *const fn (*anyopaque, u32, u64, u64, u64, u64, u32) anyerror!?AttentionHistory,
};
pub fn Graph(comptime Gpu: type) type {
    return struct {
        const Decode = @This();
        gpu: *Gpu,
        model: *Model,
        r: u32,
        slab: DevicePtr,
        offsets: std.EnumArray(Slot, usize),

        capacity: u32,
        states: DevicePtr,
        external_kv: DevicePtr = 0,
        shared_kv: bool = false,
        fp8: bool = false,
        prefill_continues: bool = false,
        independent_rows: bool = false,
        history_hooks: ?HistoryHooks = null,
        tokens: DevicePtr,
        reference: DevicePtr,
        dense_staging: DevicePtr = 0,
        predictions: DevicePtr,
        teacher: bool,
        pos: DevicePtr,

        pub const Layout = struct {
            rows: u32,
            capacity: u32,
            offsets: std.EnumArray(Slot, usize),
            fp8: bool,
            scratch: usize,
            state: usize,
            id_bytes: usize,
            pub fn init(rows: u32, capacity: u32) !Layout {
                return initCache(rows, capacity, false);
            }
            pub fn initCache(prompt_rows: u32, capacity: u32, fp8: bool) !Layout {
                return initPacket(prompt_rows, capacity, fp8, fp8_chunk_rows);
            }
            pub fn initPacket(prompt_rows: u32, capacity: u32, fp8: bool, packet_rows: u32) !Layout {
                const rows = if (fp8) @min(prompt_rows, packet_rows) else prompt_rows;
                if (rows == 0 or capacity < prompt_rows or capacity > (if (fp8) @as(u32, fp8_max_ctx) else max_ctx)) return error.InferenceInputTokensExceeded;
                const id_bytes = (capacity + 1) * @sizeOf(u32);
                var offsets = std.EnumArray(Slot, usize).initUndefined();
                var scratch_bytes: usize = 0;
                for (std.enums.values(Slot)) |slot| {
                    offsets.set(slot, scratch_bytes);
                    const bytes = if (slot == .attention_partials and fp8)
                        @as(usize, rows) * 16 * splits(capacity) * 258 * @sizeOf(f32)
                    else
                        slotBytes(slot, rows, capacity);
                    scratch_bytes += std.mem.alignForward(usize, bytes, 256);
                }
                const state_bytes = if (fp8) stateBytes(0) + 10 * fp8LayerBytes(capacity) else stateBytes(capacity);
                return .{ .fp8 = fp8, .rows = rows, .capacity = capacity, .offsets = offsets, .scratch = scratch_bytes, .state = state_bytes, .id_bytes = id_bytes };
            }
            pub fn total(l: Layout) usize {
                return l.scratch + l.state + 3 * l.id_bytes + 4;
            }
            pub fn bind(l: Layout, gpu: *Gpu, model: *Model, slab: u64, teacher: bool) Decode {
                return l.bindWithState(gpu, model, slab, slab + l.scratch, teacher);
            }
            pub fn bindWithState(l: Layout, gpu: *Gpu, model: *Model, scratch: u64, states: u64, teacher: bool) Decode {
                const tokens = states + l.state;
                return .{ .gpu = gpu, .model = model, .fp8 = l.fp8, .r = l.rows, .slab = scratch, .offsets = l.offsets, .capacity = l.capacity, .states = states, .tokens = tokens, .reference = tokens + l.id_bytes, .predictions = tokens + 2 * l.id_bytes, .pos = tokens + 3 * l.id_bytes, .teacher = teacher };
            }
        };
        const recurrent_bytes = (32 * 128 * 128 + 4 * 8192) * @sizeOf(f32);
        const ple_bytes = 10 * 8192 * @sizeOf(f32);
        pub fn stateBytes(capacity: u32) usize {
            return 30 * recurrent_bytes + 10 * kvBytes(capacity) + ple_bytes;
        }
        fn kvBytes(capacity: u32) usize {
            return @as(usize, capacity) * 2 * 256 * @sizeOf(f16) * 2;
        }
        pub const Slot = enum {
            res,
            normed,
            low,
            gate,
            mixed,
            qkv,
            conv,
            ba,
            core,
            update,
            router,
            ids,
            weights,
            eg,
            eu,
            ed,
            sg,
            su,
            sd,
            shared_gate,
            iq,
            isc,
            key,
            value,
            query,
            tmp,
            ple,
            logits,
            parts,
            part_ids,
            groups,
            members,
            counts,
            sums,
            extra,
            attention_partials,
        };
        // Each range is sized for its widest producer across prefill and decode.
        // Decode evaluates eight routed experts and the shared expert together.
        pub fn slotBytes(slot: Slot, rows: usize, capacity: usize) usize {
            const floats: usize = switch (slot) {
                .res, .normed, .gate, .conv, .query, .ple, .key => rows * 8192,
                .tmp => @max(rows * 8192, 16 * capacity),
                .value, .mixed, .update, .sd => rows * 2048,
                .qkv => rows * 12288,
                .core => rows * 4096,
                .low => rows * 260,
                .ba => rows * 64,
                .eg, .eu => @max(9 * 512, rows * 8 * 512),
                .ed => @max(9 * 2048, rows * 8 * 2048),
                .sg, .su => rows * 512,
                .shared_gate => rows,
                .router, .members => rows * 256,
                .ids, .weights => rows * 8,
                .counts => 256,
                .groups => 1 + 256 + rows,
                .logits => vocab_size * execution_streams,
                .parts, .part_ids => 970,
                .isc, .sums => @max(9 * 512 / 32, rows * 256),
                .iq => return @max(9 * 512, rows * 8192),
                .attention_partials => 0,
                .extra => return rows * 8192 * @sizeOf(f16),
            };
            return floats * @sizeOf(f32);
        }
        fn buf(d: *Decode, k: Slot) DevicePtr {
            return d.slab + d.offsets.get(k);
        }
        fn mat(d: *Decode, il: ?usize, s: []const u8) !Matrix {
            return d.model.get(il, s);
        }
        fn weight(d: *Decode, il: ?usize, s: []const u8) !DevicePtr {
            return (try d.mat(il, s)).p;
        }
        fn kernel(d: *Decode, op: Op, x: u32, y: u32, t: u32, a: []const u64) !void {
            return d.gpu.run(op, x, y, t, a);
        }
        fn quantize(d: *Decode, input: DevicePtr, k: u32, rows: u32) !void {
            try d.kernel(.quant, divUp(k, 256), rows, 256, &.{ input, d.buf(.iq), d.buf(.isc), d.buf(.sums), k });
        }
        fn dot(d: *Decode, m: Matrix, out: DevicePtr, rows: u32, experts: u32, separated: bool) !void {
            if ((m.kind != .Q4_K and m.kind != .Q6_K) or m.k % 256 != 0 or m.experts != (if (experts == 1) @as(u32, 1) else @as(u32, 256))) return error.UnsupportedMatrix;
            // Schedule each group of up to eight tokens that selected this expert.
            if (rows > 1 and m.expert_tiles != 0) {
                // With many routed tokens, give each warp more independent tiles
                // and reduce fewer partial sums along the input dimension.
                const split: u32 = if (rows >= 512)
                    (if (m.k == 512) @as(u32, 1) else 2)
                else if (m.k == 512) 2 else 8;
                const warps: u32 = 8;
                return d.kernel(if (m.kind == .Q4_K) .grouped4 else .grouped6, divUp(m.n / 16, warps / split), 256 + rows, warps * 32, &.{ m.expert_tiles, d.buf(.iq), d.buf(.isc), d.buf(.sums), out, d.buf(.members), d.buf(.counts), d.buf(.groups), m.k, m.n, @intFromBool(separated), split, rows });
            }
            if (m.decode_weights == 0) return error.UnsupportedMatrix;
            // The short inner dimension benefits from two warps per output. The
            // large head and attention projections distribute it across eight.
            const split: u5 = if (m.k == 512) 1 else 3;
            const warps: u32 = if (m.k == 4096 and !d.independent_rows) 16 else if (m.k == 512 and m.kind == .Q6_K and experts == 1) 4 else 8;
            const shared = d.independent_rows and experts == 1 and (m.k == 2048 or m.k == 4096);
            const op: Op = if (m.kind == .Q4_K)
                (if (shared) .q4k_q8_shared_rows else .flat4)
            else if (shared) .q6k_q8_shared_rows else .flat6;
            const threads = if (shared and m.n < vocab_size) @as(u32, 128) else warps * 32;
            const groups = if (shared) divUp(m.n, rows * (threads / 128)) else divUp(m.n, warps >> split);
            const blocks = @as(u64, m.k / 256) * m.n * m.experts;
            try d.gpu.call(op, groups, rows, experts, threads, 0, &.{ m.decode_weights, d.buf(.iq), d.buf(.isc), d.buf(.sums), out, d.buf(.ids), m.k, m.n, experts, @intFromBool(separated), blocks, @as(u32, split) }, &.{});
        }
        fn packBf16(d: *Decode, input: DevicePtr, k: u32, pitch: u32, rows: u32) !void {
            try d.kernel(.pack_activation, divUp(k, 256), rows, 256, &.{ input, d.buf(.extra), k, pitch });
        }
        // All consumers of this packed activation must run before its slot is reused.
        fn batchProj(d: *Decode, m: Matrix, out: DevicePtr, rows: u32) !void {
            const w = if (m.packed_bf16) |p| blk: {
                const vectors = m.k * m.n / 8;
                if (d.dense_staging == 0 or @as(usize, vectors) * 16 > nvfp4.dense_staging_bytes) return error.InvalidDimensions;
                try d.kernel(.unpack_bf16_exponent_tiles, divUp(vectors, 256), 1, 256, &.{ p.low, p.high, p.tiles, p.spill, d.dense_staging, vectors });
                break :blk d.dense_staging;
            } else if (m.kind == .BF16) m.p else m.prefill_bf16;
            if (w == 0) return error.UnsupportedMatrix;
            const k = m.k;
            const n = m.n;
            // cuBLAS may change its reduction schedule when the row count changes.
            // Preserve the single-sequence math of the BF16 shared expert when
            // independent NVFP4 requests join or leave a captured decode batch.
            if (d.independent_rows) {
                if (d.model.* == .modelopt and ((n == 512 and k == 2048) or (n == 2048 and k == 512))) {
                    return d.kernel(.shared_expert_f32, n / 4, 1, 128, &.{ w, d.buf(.extra), out, n, k, rows });
                }
                for (0..rows) |row| try d.gpu.project(n, 1, k, w, d.buf(.extra) + row * k * @sizeOf(u16), out + row * n * @sizeOf(f32), 14);
            } else try d.prefillProject(n, rows, k, w, d.buf(.extra), out, 14);
        }
        // Group more expert routes per packet while retaining the cuBLAS matrix
        // dimensions and reduction order of the qualified FP8 prefill.
        fn prefillProject(d: *Decode, n: u32, rows: u32, k: u32, w: DevicePtr, input: DevicePtr, out: DevicePtr, comptime kind: c_int) !void {
            const step = if (d.fp8 and d.model.* == .modelopt) fp8_chunk_rows else rows;
            var first: usize = 0;
            while (first < rows) : (first += step) {
                const count: u32 = @min(step, rows - @as(u32, @intCast(first)));
                const elem = if (kind == 14) @sizeOf(u16) else @sizeOf(f32);
                try d.gpu.project(n, count, k, w, input + first * k * elem, out + first * n * @sizeOf(f32), kind);
            }
        }
        fn proj(d: *Decode, m: Matrix, input: DevicePtr, out: DevicePtr, stride: u32, rows: u32) !void {
            if (rows > 1 and !d.independent_rows and (m.kind == .BF16 or m.prefill_bf16 != 0)) {
                try d.packBf16(input, m.k, stride, rows);
                return d.batchProj(m, out, rows);
            }
            if (m.packed_bf16) |p| {
                if (stride != m.k or rows > execution_streams) return error.InvalidDimensions;
                return d.kernel(.packed_bf16_f32_rows_2048, m.n, 1, 256, &.{ p.low, p.high, p.tiles, p.spill, input, out, m.n, rows });
            }
            if (m.kind == .BF16 and m.k % 256 == 0 and (m.n % 8 == 0 or m.k >= 2048)) {
                const wide = m.k >= 2048;
                const tiles = if (wide) m.n else divUp(m.n, 8);
                const shared = d.independent_rows and stride % 4 == 0 and (m.k == 8192 or m.k == 4096 or m.k == 2048 or m.k == 256);
                return d.kernel(if (shared) .bf16_f32_shared_rows else .dense_vector, if (shared) divUp(tiles, rows) else tiles, rows, 256, &.{ m.p, input, out, m.k, m.n, stride, @intFromBool(wide) });
            }
            if (m.kind == .F32 or m.kind == .BF16) try d.kernel(.dense, divUp(m.n, 8), rows, 256, &.{ m.p, input, out, m.k, m.n, stride, @intFromBool(m.kind == .BF16) }) else {
                if (stride != m.k) return error.InvalidStride;
                try d.quantize(input, m.k, rows);
                try d.dot(m, out, rows, 1, false);
            }
        }
        const Projection = struct { []const u8, Slot };
        fn projectGroup(d: *Decode, l: usize, input: DevicePtr, k: u32, projections: []const Projection) !void {
            const prefill = d.r > 1 and !d.independent_rows;
            if (prefill) try d.packBf16(input, k, k, d.r);
            var quantized = false;
            for (projections) |entry| {
                const matrix = try d.mat(l, entry[0]);
                if (matrix.k != k) return error.InvalidDimensions;
                const out = d.buf(entry[1]);
                if (prefill) {
                    try d.batchProj(matrix, out, d.r);
                } else if (matrix.kind == .Q4_K or matrix.kind == .Q6_K) {
                    if (!quantized) {
                        try d.quantize(input, k, d.r);
                        quantized = true;
                    }
                    try d.dot(matrix, out, d.r, 1, false);
                } else try d.proj(matrix, input, out, k, d.r);
            }
        }
        fn mix(d: *Decode, il: ?usize, comptime which: []const u8, res: DevicePtr, rows: u32) !void {
            const head = comptime std.mem.eql(u8, which, "output_hc");
            const down = try d.mat(il, which ++ (if (head) "_down.weight" else "_down_inject.weight"));
            const up = try d.mat(il, which ++ "_up.weight");
            if (down.k != 8192 or down.n != (if (head) @as(u32, 256) else @as(u32, 260)) or up.k != 256 or up.n != 8192) return error.InvalidDimensions;
            const norm = try d.weight(il, which ++ "_norm.weight");
            if (rows > 1 and !d.independent_rows) {
                try d.kernel(.rownorm_pack_bf16, 4, rows, 256, &.{ res, norm, d.buf(.normed), d.buf(.extra) });
                try d.batchProj(down, d.buf(.low), rows);
                try d.kernel(.lowact_pack_bf16, divUp(down.n, 256), rows, 256, &.{ d.buf(.low), down.n, d.buf(.extra) });
                try d.batchProj(up, d.buf(.gate), rows);
            } else {
                try d.kernel(.rownorm, 4, rows, 256, &.{ res, norm, d.buf(.normed), 2048, 4, 0 });
                try d.proj(down, d.buf(.normed), d.buf(.low), 8192, rows);
                try d.kernel(.lowact, divUp(down.n, 256), rows, 256, &.{ d.buf(.low), down.n });
                try d.proj(up, d.buf(.low), d.buf(.gate), down.n, rows);
            }
            try d.gpu.call(.mean, rows, 16, 1, 128, 0, &.{ d.buf(.normed), d.buf(.gate), d.buf(.mixed) }, &.{ rows, 4, 2048 });
        }
        fn add(d: *Decode, res: DevicePtr, update: DevicePtr, low: DevicePtr, rows: u32) !void {
            try d.gpu.call(.add, rows, 16, 4, 128, 0, &.{ res, update, low + 256 * 4, res }, &.{ rows, 4, 2048, 260 });
        }
        fn ple(d: *Decode, l: usize) !void {
            const r = d.r;
            if (d.model.* == .modelopt) {
                try d.kernel(.ple_lookup_e4m3, 16, r, 128, &.{ d.model.modelopt.ple_table, d.tokens, d.pos, d.model.pleConfig(), d.buf(.ple), d.model.modelopt.ple_scale });
            } else {
                // The lookup kernel reads 22-byte Q5_0 blocks. A release that
                // stores the table in another format takes the ops path.
                const table = try d.mat(null, "per_layer_token_embd.weight");
                if (table.kind != .Q5_0) return error.UnsupportedMatrix;
                try d.kernel(.ple_lookup, 16, r, 128, &.{ table.p, d.tokens, d.pos, d.model.pleConfig(), d.buf(.ple) });
            }
            try d.projectGroup(l, d.buf(.ple), 2048, &.{ .{ "ple_key.weight", .key }, .{ "ple_value.weight", .value } });
            try d.kernel(.rownorm, 4, r, 256, &.{ d.buf(.key), try d.weight(l, "ple_norm_key.weight"), d.buf(.key), 2048, 4, 0 });
            try d.kernel(.rownorm, 4, r, 256, &.{ d.buf(.res), try d.weight(l, "ple_norm_query.weight"), d.buf(.query), 2048, 4, 0 });
            try d.kernel(.ple_gate, 4, r, 256, &.{ d.buf(.key), d.buf(.query), d.buf(.value), d.buf(.ple) });
            try d.kernel(.rownorm, 4, r, 256, &.{ d.buf(.ple), try d.weight(l, "ple_norm_conv.weight"), d.buf(.tmp), 2048, 4, 0 });
            try d.kernel(.ple_conv, 32, 1, 256, &.{ d.buf(.res), d.buf(.ple), d.buf(.tmp), try d.weight(l, "ple_conv1d.weight"), d.states + stateBytes(if (d.external_kv != 0) 0 else d.capacity) - ple_bytes, d.pos, r });
        }
        fn state(d: *const Decode, l: usize) DevicePtr {
            const attention_layers = l / 4;
            if (d.external_kv != 0) {
                if (l % 4 == 3) return d.external_kv + if (d.shared_kv) 0 else attention_layers * kvBytes(d.capacity);
                return d.states + (l - attention_layers) * recurrent_bytes;
            }
            return d.states + (l - attention_layers) * recurrent_bytes + attention_layers * kvBytes(d.capacity);
        }
        fn projectAttentionInputs(d: *Decode, l: usize) !void {
            const m = d.buf(.mixed);
            if (l % 4 == 3) {
                try d.projectGroup(l, m, 2048, &.{ .{ "attn_q.weight", .qkv }, .{ "attn_k.weight", .key }, .{ "attn_v.weight", .value } });
            } else try d.projectGroup(l, m, 2048, &.{ .{ "attn_qkv_gate.weight", .qkv }, .{ "ssm_beta_alpha.weight", .ba } });
        }
        fn projectAttentionOutput(d: *Decode, l: usize) !void {
            const weight_name = if (l % 4 == 3) "attn_output.weight" else "ssm_out.weight";
            try d.proj(try d.mat(l, weight_name), d.buf(.core), d.buf(.update), 4096, d.r);
        }
        fn recurrentState(d: *Decode, l: usize) !void {
            const r = d.r;
            if (r > 1 and !d.fp8 and !d.independent_rows) try d.kernel(.conv_prefill, 32, r, 256, &.{ d.buf(.qkv), try d.weight(l, "ssm_conv1d.weight"), d.state(l) + 32 * 128 * 128 * 4, d.buf(.conv), r }) else try d.kernel(.conv, 32, if (r >= 4) r - 2 else 1, 256, &.{ d.buf(.qkv), try d.weight(l, "ssm_conv1d.weight"), d.state(l) + 32 * 128 * 128 * 4, d.buf(.conv), d.pos, r });
            try d.kernel(.l2, 32, r, 128, &.{d.buf(.conv)});
            const prefill = r > 1 and !d.independent_rows;
            try d.gpu.call(if (prefill) .recur_prefill else .recur, if (prefill) 4 else 16, 32, 1, 256, if (prefill) r * 8 else 0, &.{ d.buf(.conv), d.buf(.ba), try d.weight(l, "ssm_a"), try d.weight(l, "ssm_dt.bias"), d.state(l), d.buf(.core), r }, &.{});
            try d.kernel(.gdngate, 32, r, 128, &.{ d.buf(.core), d.buf(.qkv), try d.weight(l, "ssm_norm.weight") });
        }
        fn recurrentBatch(d: *Decode, l: usize, lanes: []const Decode) !void {
            // Graph capture embeds request-owned addresses. Only active rows
            // enter the grid, including when the last member departs.
            var states: [execution_streams]DevicePtr = @splat(0);
            var histories: [execution_streams]DevicePtr = @splat(0);
            var positions: [execution_streams]DevicePtr = @splat(0);
            for (lanes, 0..) |*lane, i| {
                states[i] = lane.state(l);
                histories[i] = states[i] + 32 * 128 * 128 * @sizeOf(f32);
                positions[i] = lane.pos;
            }
            try d.kernel(.depthwise4_silu_l2_rows, 64, d.r, 128, &([_]DevicePtr{ d.buf(.qkv), try d.weight(l, "ssm_conv1d.weight"), d.buf(.conv) } ++ histories ++ positions));
            try d.gpu.call(.gated_delta_recurrent_rows, 16, 32, d.r, 256, 0, &([_]DevicePtr{ d.buf(.conv), d.buf(.ba), try d.weight(l, "ssm_a"), try d.weight(l, "ssm_dt.bias"), d.buf(.core) } ++ states), &.{});
            try d.kernel(.gdngate, 32, d.r, 128, &.{ d.buf(.core), d.buf(.qkv), try d.weight(l, "ssm_norm.weight") });
        }
        fn attentionState(d: *Decode, l: usize) !void {
            const r = d.r;
            try d.kernel(.rotary, 16, r, 256, &.{ d.buf(.qkv), try d.weight(l, "attn_q_norm.weight"), d.buf(.query), 0, 0, 0, d.pos, 16, 512 });
            if (d.fp8) {
                try d.retainedAttention(l, false);
                return;
            }
            const k = d.state(l);
            const v = k + kvBytes(d.capacity) / 2;
            try d.kernel(.rotary, 2, r, 256, &.{ d.buf(.key), try d.weight(l, "attn_k_norm.weight"), 0, k, d.buf(.value), v, d.pos, 2, 256 });
            var history: AttentionHistory = .{ .k = k, .v = v, .pos = d.pos, .capacity = d.capacity };
            if (d.history_hooks) |hooks| {
                if (try hooks.after_rotary(hooks.context, @intCast(l / 4), d.buf(.query), k, v, d.pos, r)) |selected| history = selected;
            }
            if (r > 128) {
                try d.kernel(.repeat_kv_half, 4, r, 256, &.{ k, v, d.buf(.key), d.buf(.value) });
                try d.gpu.call(.tiled_attention, divUp(r, 64), 16, 1, tiled_prefill.threads, tiled_prefill.shared, &.{ d.buf(.core), d.buf(.query), d.buf(.key), d.buf(.value), 0, r, 16, r, 0, 0, 0, 0 }, &.{});
                try d.kernel(.attention_output_gate, 16, r, 256, &.{ d.buf(.core), d.buf(.qkv) });
            } else if (r == 1 and history.capacity >= 512) {
                try d.kernel(.decode_attention_scores, divUp(history.capacity, 8), 16, 256, &.{ d.buf(.query), history.k, d.buf(.tmp), history.pos, history.capacity });
                try d.gpu.call(.decode_attention_values, 16, 1, 1, 256, history.capacity * 4, &.{ d.buf(.tmp), history.v, d.buf(.qkv), d.buf(.core), history.pos, history.capacity }, &.{});
            } else {
                try d.gpu.call(.attend, 16, r, 1, 256, history.capacity * 4, &.{ d.buf(.query), history.k, history.v, d.buf(.qkv), d.buf(.core), history.pos }, &.{});
            }
        }
        fn retainedAttention(d: *Decode, l: usize, history_only: bool) !void {
            const rows = d.r;
            const k = d.external_kv + (l / 4) * fp8LayerBytes(d.capacity);
            const plane = @as(usize, d.capacity) * 2 * packed_kv_head_bytes;
            const v = k + plane;
            try d.kernel(.rotary, 2, rows, 256, &.{ d.buf(.key), try d.weight(l, "attn_k_norm.weight"), d.buf(.tmp), 0, 0, 0, d.pos, 2, 256 });
            try d.gpu.call(.kv_store_e4m3_d256, 2, rows, 2, 256, 0, &.{ d.buf(.tmp), d.buf(.value), k, v, d.pos }, &.{});
            // Expert workspaces are idle during attention. At 32K the scores
            // and block IDs need 8,704 of the 16,384 F32 slots per row in ed.
            const scores = d.buf(.ed);
            const stride = d.capacity / pool_width;
            const selected = scores + @as(usize, rows) * stride * 4;
            if (d.capacity >= max_ctx + pool_width) {
                const tail = v + plane;
                const pools = tail + 4 * 128 * 4;
                const projections: []const Projection = &.{ .{ "indexer.q_proj.weight", .sg }, .{ "indexer.k_proj.weight", .su } };
                try d.projectGroup(l, d.buf(.mixed), 2048, if (history_only) projections[1..] else projections);
                try d.kernel(.index_pool4_e4m3, divUp(rows, 4), 1, 128, &.{ d.buf(.su), tail, try d.weight(l, "indexer.k_norm.weight"), d.pos, pools, rows });
                try d.kernel(.index_save_tail, @min(rows, 4), 1, 128, &.{ d.buf(.su), tail, d.pos, rows });
                if (!history_only) {
                    try d.kernel(.index_query_e4m3, 4, rows, 128, &.{ d.buf(.sg), try d.weight(l, "indexer.q_norm.weight"), d.pos, d.buf(.eg) });
                    try d.kernel(.index_relu_scores_e4m3, divUp(stride, 8), rows, 256, &.{ d.buf(.eg), pools, d.pos, scores, stride });
                    try d.kernel(.index_select512, rows, 1, 256, &.{ scores, stride, d.pos, selected });
                }
            }
            if (history_only) return;
            const count = splits(d.capacity);
            const grouped = rows >= 8;
            const op: Op = if (grouped) .retained_attention_e4m3_gqa8_prefill else .retained_attention_e4m3;
            try d.gpu.call(op, count, if (grouped) 2 else 16, rows, 256, 0, &.{ d.buf(.query), k, v, selected, d.pos, d.buf(.attention_partials) }, &.{});
            try d.kernel(.retained_attention_finish, 16, rows, 256, &.{ d.buf(.attention_partials), d.buf(.qkv), d.pos, count, d.buf(.core) });
        }
        // All three projections reuse the same table of routed token indices.
        const RouteGroups = struct { table: DevicePtr, count: DevicePtr, capacity: u32, wide: bool };
        fn calibratedRouteGroups(d: *Decode) !?RouteGroups {
            // Very short packets select too few repeated experts to amortize
            // building the histogram and scattering its route descriptors.
            if (d.r < nvfp4_group_min_rows or d.independent_rows) return null;
            const routes = d.r * 8;
            const experts = 256;
            const wide = d.r >= nvfp4_wide_group_min_rows;
            const width: u32 = if (wide) 64 else 8;
            const capacity = @min(routes, experts + routes / width);
            const table = d.buf(.members);
            const count = table + @as(usize, capacity) * (1 + width) * @sizeOf(u32);
            const prefixes = count + @sizeOf(u32);
            const cursors = prefixes + (experts + 1) * @sizeOf(u32);
            std.debug.assert(cursors + (experts + 1) * @sizeOf(u32) <= table + slotBytes(.members, d.r, d.capacity));
            try d.kernel(if (wide) .group_rows64_count else .group_rows8_count, 1, 1, 256, &.{ table, count, prefixes, cursors, d.buf(.ids), routes, experts });
            try d.kernel(if (wide) .group_rows64_scatter else .group_rows8_scatter, divUp(routes, 256), 1, 256, &.{ table, prefixes, cursors, d.buf(.ids), routes, experts });
            return .{ .table = table, .count = count, .capacity = capacity, .wide = wide };
        }

        fn projectNvfp4(d: *Decode, m: Matrix, out: Slot, repeat: u32, groups: ?RouteGroups) !void {
            const routes = d.r * 8;
            try d.kernel(.pack_calibrated_e2m1, divUp(m.k / 16, 128), routes, 128, &.{
                d.buf(.extra), d.buf(.ids), m.input_scales, m.weight_scales, d.buf(.iq), d.buf(.isc), d.buf(.sums), m.k, repeat, m.experts,
            });
            if (groups) |g| {
                const op: Op = if (g.wide) .nvfp4_routes64_cols32 else .nvfp4_routes8;
                const columns: u32 = if (g.wide) 32 else 16;
                return d.kernel(op, m.n / columns, g.capacity, 128, &.{
                    d.buf(out), d.buf(.iq), d.buf(.isc), m.p, m.block_scales, g.table, d.buf(.sums), m.k, m.n, m.experts, g.count,
                });
            }
            try d.kernel(.routed_nvfp4, m.n / 16, routes, 128, &.{
                d.buf(out), d.buf(.iq), d.buf(.isc), m.p, m.block_scales, d.buf(.ids), d.buf(.sums), m.k, m.n, m.experts,
            });
        }

        fn calibratedExperts(d: *Decode, l: usize) !void {
            const r = d.r;
            try d.packBf16(d.buf(.mixed), 2048, 2048, r);
            const groups = try d.calibratedRouteGroups();
            try d.projectNvfp4(try d.mat(l, "ffn_gate_exps.weight"), .eg, 8, groups);
            try d.projectNvfp4(try d.mat(l, "ffn_up_exps.weight"), .eu, 8, groups);
            try d.batchProj(try d.mat(l, "ffn_gate_shexp.weight"), d.buf(.sg), r);
            try d.batchProj(try d.mat(l, "ffn_up_shexp.weight"), d.buf(.su), r);
            try d.kernel(.swiglu_bf16, 2, 8 * r, 256, &.{ d.buf(.eg), d.buf(.eu), d.buf(.extra) });
            try d.projectNvfp4(try d.mat(l, "ffn_down_exps.weight"), .ed, 1, groups);
            try d.kernel(.swiglu_pack_bf16, 2, r, 256, &.{ d.buf(.sg), d.buf(.su), d.buf(.extra) });
            try d.batchProj(try d.mat(l, "ffn_down_shexp.weight"), d.buf(.sd), r);
            try d.kernel(.combine_routed_bf16, 8, r, 256, &.{ d.buf(.ed), d.buf(.weights), d.buf(.shared_gate), d.buf(.sd) });
        }

        fn moeOutput(d: *Decode) u64 {
            if (d.model.* == .gguf and (d.r == 1 or d.independent_rows)) return d.buf(.ed) + @as(usize, d.r) * 16384 * 4;
            return d.buf(.sd);
        }
        fn moe(d: *Decode, l: usize) !void {
            const r = d.r;
            const m = d.buf(.mixed);
            if (r > 1 and !d.independent_rows) {
                try d.prefillProject(256, r, 2048, try d.weight(l, "ffn_gate_inp.weight"), m, d.buf(.router), 0);
                try d.proj(try d.mat(l, "ffn_gate_inp_shexp.weight"), m, d.buf(.shared_gate), 2048, r);
            } else try d.kernel(.router_proj, 257, r, 128, &.{ try d.weight(l, "ffn_gate_inp.weight"), try d.weight(l, "ffn_gate_inp_shexp.weight"), m, d.buf(.router), d.buf(.shared_gate) });
            try d.kernel(.route, r, 1, 256, &.{ d.buf(.router), d.buf(.ids), d.buf(.weights) });
            if (d.model.* == .modelopt) return d.calibratedExperts(l);
            // All eight routed experts and the shared expert consume one vector.
            if (r == 1 or d.independent_rows) {
                const grouped = d.independent_rows;
                const jobs = if (grouped) d.buf(.groups) else d.buf(.ids);
                if (grouped) try d.kernel(.group_decode_routes, 1, 1, 32, &.{ d.buf(.ids), jobs, r });
                const groups = if (grouped) r * 3 else r;
                try d.quantize(m, 2048, r);
                try d.gpu.call(if (grouped) .q4k_q8_expert_gate_up_rows else .gates, 512, groups, if (grouped) 2 else 18, if (grouped) 128 else 256, 0, &.{ (try d.mat(l, "ffn_gate_exps.weight")).decode_weights, (try d.mat(l, "ffn_up_exps.weight")).decode_weights, (try d.mat(l, "ffn_gate_shexp.weight")).decode_weights, (try d.mat(l, "ffn_up_shexp.weight")).decode_weights, d.buf(.iq), d.buf(.isc), d.buf(.sums), d.buf(.eg), d.buf(.eu), jobs }, &.{});
                try d.kernel(.swiglu_quant, 18 * r, 1, 256, &.{ d.buf(.eg), d.buf(.eu), d.buf(.iq), d.buf(.isc), d.buf(.sums) });
                const down = try d.mat(l, "ffn_down_exps.weight");
                const op: Op = if (down.kind == .Q4_K)
                    (if (d.independent_rows) .q4k_q8_expert_down_rows else .down4)
                else if (d.independent_rows) .q6k_q8_expert_down_rows else .down6;
                const down_threads: u32 = if (grouped and down.kind == .Q4_K) 128 else 256;
                try d.gpu.call(op, if (grouped) 2048 / (down_threads / 32) else 512, groups, if (grouped) 1 else 9, down_threads, 0, &.{ down.decode_weights, (try d.mat(l, "ffn_down_shexp.weight")).decode_weights, d.buf(.iq), d.buf(.isc), d.buf(.sums), d.buf(.ed), jobs }, &.{});
                try d.kernel(.combine, 8, r, 256, &.{ d.buf(.ed), d.buf(.weights), d.buf(.shared_gate), d.buf(.ed) + @as(usize, r) * 16384 * 4 });
                return;
            }
            try d.kernel(.membership, 256, 1, 128, &.{ d.buf(.ids), d.buf(.members), d.buf(.counts), r });
            try d.kernel(.group_list, 1, 1, 256, &.{ d.buf(.counts), d.buf(.groups) });
            try d.kernel(.quant_pack_bf16, 8, r, 256, &.{ m, d.buf(.iq), d.buf(.isc), d.buf(.sums), d.buf(.extra) });
            try d.dot(try d.mat(l, "ffn_gate_exps.weight"), d.buf(.eg), r, 8, false);
            try d.dot(try d.mat(l, "ffn_up_exps.weight"), d.buf(.eu), r, 8, false);
            try d.batchProj(try d.mat(l, "ffn_gate_shexp.weight"), d.buf(.sg), r);
            try d.batchProj(try d.mat(l, "ffn_up_shexp.weight"), d.buf(.su), r);
            try d.kernel(.swiglu_pack_q8, 2, 8 * r, 256, &.{ d.buf(.eg), d.buf(.eu), d.buf(.iq), d.buf(.isc), d.buf(.sums) });
            try d.dot(try d.mat(l, "ffn_down_exps.weight"), d.buf(.ed), r, 8, true);
            try d.kernel(.swiglu_pack_bf16, 2, r, 256, &.{ d.buf(.sg), d.buf(.su), d.buf(.extra) });
            try d.batchProj(try d.mat(l, "ffn_down_shexp.weight"), d.buf(.sd), r);
            try d.kernel(.combine, 8, r, 256, &.{ d.buf(.ed), d.buf(.weights), d.buf(.shared_gate), d.buf(.sd) });
        }
        /// The final F32 vocabulary projection input survives token selection.
        pub fn headInput(d: *Decode) DevicePtr {
            return d.buf(.mixed);
        }

        fn selectLogits(d: *Decode, gpu: *Gpu, logits: DevicePtr, rows: u32) !void {
            try gpu.run(.argmax_parts, 970, 1, 256, &.{ logits, d.buf(.parts), d.buf(.part_ids), vocab_size });
            try gpu.run(.finish, 1, 1, 32, &.{ d.buf(.parts), d.buf(.part_ids), d.pos, d.tokens, rows, d.predictions, d.reference, @intFromBool(d.teacher) });
        }

        // Five prefill rows cover the widest four-lane decode slot: nine
        // expert outputs per request versus eight per temporal prefill row.
        pub const batch_scratch_rows = divUp(execution_streams * 9, 8);
        pub fn canBatch(layout: Layout) bool {
            return layout.rows >= batch_scratch_rows;
        }

        // The graph borrows packed activations from the first request's slab.
        // Recurrent and attention kernels still see exactly one token, their
        // own sequence position, cache, state and capacity.
        pub fn captureBatch(members: []const *Decode) !Handle {
            var batch = members[0].*;
            const count: u32 = @intCast(members.len);
            batch.r = count;
            batch.independent_rows = true;
            var lane_views: [execution_streams]Decode = undefined;
            const lanes = lane_views[0..count];
            for (lanes, members, 0..) |*lane, member, i| {
                lane.* = member.*;
                lane.gpu = batch.gpu;
                lane.r = 1;
                // Convert offsets to absolute addresses to allow a lane to
                // reference both its private slab and the packed activations.
                for (std.enums.values(Slot)) |slot| lane.offsets.set(slot, member.buf(slot));
                lane.slab = 0;
                lane.offsets.set(.res, batch.buf(.res) + i * 8192 * 4);
                lane.offsets.set(.mixed, batch.buf(.mixed) + i * 2048 * 4);
                lane.offsets.set(.ba, batch.buf(.ba) + i * 64 * 4);
                lane.offsets.set(.core, batch.buf(.core) + i * 4096 * 4);
            }

            try batch.gpu.beginCapture();
            var capturing = true;
            errdefer if (capturing) batch.gpu.abortCapture();
            const embedding = try batch.weight(null, "token_embd.weight");
            for (lanes) |*lane| try lane.kernel(if (lane.model.* == .modelopt) .embed_bf16 else .embed, 8, 1, 256, &.{ embedding, lane.tokens, lane.pos, lane.buf(.res) });
            for (0..40) |l| {
                if (l == 1) {
                    // The PLE projections use wider keys than self-attention.
                    for (lanes, members) |*lane, member| {
                        lane.offsets.set(.key, member.buf(.key));
                        lane.offsets.set(.value, member.buf(.value));
                        try lane.ple(l);
                    }
                }
                try batch.mix(l, "hc_attn", batch.buf(.res), count);
                const global = l % 4 == 3;
                try batch.projectAttentionInputs(l);
                if (global) {
                    for (lanes, 0..) |*lane, i| {
                        lane.offsets.set(.qkv, batch.buf(.qkv) + i * 8192 * 4);
                        lane.offsets.set(.key, batch.buf(.key) + i * 512 * 4);
                        lane.offsets.set(.value, batch.buf(.value) + i * 512 * 4);
                        try lane.attentionState(l);
                    }
                } else try batch.recurrentBatch(l, lanes);
                try batch.projectAttentionOutput(l);
                try batch.add(batch.buf(.res), batch.buf(.update), batch.buf(.low), count);
                try batch.mix(l, "hc_ffn", batch.buf(.res), count);
                try batch.moe(l);
                try batch.add(batch.buf(.res), batch.moeOutput(), batch.buf(.low), count);
            }
            try batch.mix(null, "output_hc", batch.buf(.res), count);
            try batch.proj(try batch.mat(null, "output.weight"), batch.headInput(), batch.buf(.logits), 2048, count);
            for (members, 0..) |member, i| try member.selectLogits(batch.gpu, batch.buf(.logits) + i * vocab_size * 4, 1);
            capturing = false;
            return batch.gpu.endCapture();
        }
        /// Share the decode projections across consecutive positions while
        /// retaining one causal attention history and one recurrent state.
        /// The ordinary prefill kernels assume empty convolution history and
        /// skip the last FFN on all but the final row.
        pub fn captureVerification(d: *const Decode, rows: u32) !Handle {
            if (rows < 2 or rows > execution_streams or d.fp8 or d.shared_kv or d.history_hooks != null or d.teacher)
                return error.InvalidSpeculativeState;
            var block = d.*;
            block.independent_rows = true;
            try block.gpu.beginCapture();
            var capturing = true;
            errdefer if (capturing) block.gpu.abortCapture();
            try block.embedStage(rows);
            for (0..40) |l| if (!try block.layerStage(@intCast(l), rows)) return error.InvalidStage;
            try block.mix(null, "output_hc", block.buf(.res), rows);
            try block.proj(try block.mat(null, "output.weight"), block.headInput(), block.buf(.logits), 2048, rows);
            // All proposed inputs have been consumed. Advance the shared
            // cursor once per choice and leave the final prediction pending.
            for (0..rows) |i| try block.selectLogits(block.gpu, block.buf(.logits) + i * vocab_size * 4, 1);
            capturing = false;
            return block.gpu.endCapture();
        }

        pub fn capture(d: *Decode, rows: u32) !Handle {
            try d.gpu.beginCapture();
            var capturing = true;
            errdefer if (capturing) d.gpu.abortCapture();
            try d.forward(rows);
            capturing = false;
            return d.gpu.endCapture();
        }

        pub fn forward(d: *Decode, rows: u32) !void {
            try d.embedStage(rows);
            for (0..40) |l| if (!try d.layerStage(@intCast(l), rows)) return;
            try d.headStage(rows);
        }

        /// The stages of one forward, in order: the embedding (0), each
        /// layer (1 to 40), then the head and token selection (41). A
        /// single-row step through `stage` launches what `forward(1)` does.
        pub const stages: u32 = 42;

        pub fn stage(d: *Decode, index: u32) !void {
            if (index == 0) return d.embedStage(1);
            if (index <= 40) {
                if (!try d.layerStage(index - 1, 1)) return error.InvalidStage;
                return;
            }
            if (index == stages - 1) return d.headStage(1);
            return error.InvalidStage;
        }

        fn embedStage(d: *Decode, rows: u32) !void {
            d.r = rows;
            try d.kernel(if (d.model.* == .modelopt) .embed_bf16 else .embed, 8, rows, 256, &.{ try d.weight(null, "token_embd.weight"), d.tokens, d.pos, d.buf(.res) });
        }

        /// `ANTFLY_QWEN4_DUMP=1` on an uncaptured forward: row 0's stage
        /// statistics, in the format of `qwen4_ops`'s trace.
        fn dump(d: *Decode, layer: u32, label: []const u8, ptr: DevicePtr, width: usize) !void {
            if (comptime !@hasDecl(Gpu, "debugRead")) return;
            if (!@import("antfly_platform").env.getenvBool("ANTFLY_QWEN4_DUMP")) return;
            // Debug readback synchronizes the stream. Only trace uncaptured
            // forwards, even when a request also records verification graphs.
            if (try d.gpu.ctx.streamCaptureActive()) return;
            var values: [8192]f32 = undefined;
            const row = @import("antfly_platform").env.getenvUsize("ANTFLY_QWEN4_DUMP_ROW") orelse 0;
            if (row >= d.r) return;
            try d.gpu.debugRead(ptr + row * width * @sizeOf(f32), values[0..width]);
            var sum: f64 = 0;
            var squares: f64 = 0;
            for (values[0..width]) |v| {
                sum += v;
                squares += @as(f64, v) * v;
            }
            std.debug.print("qwen4 trace: layer={d} {s} n={d} sum={e:.6} l2={e:.6} nonfinite=0 first={any}\n", .{ layer, label, width, sum, @sqrt(squares), values[0..4] });
        }

        /// False where a prefill chunk that continues stops early.
        fn layerStage(d: *Decode, l: u32, rows: u32) !bool {
            d.r = rows;
            if (l == 1) try d.ple(l);
            try d.dump(l, "res", d.buf(.res), 8192);
            try d.mix(l, "hc_attn", d.buf(.res), rows);
            try d.dump(l, "attn_mixed", d.buf(.mixed), 2048);
            if (l == 39 and d.prefill_continues) {
                // Only retained FP8 prompts span multiple graphs. Later chunks
                // read this layer's KV and pooled index, never its activations.
                std.debug.assert(d.fp8);
                try d.projectGroup(l, d.buf(.mixed), 2048, &.{ .{ "attn_k.weight", .key }, .{ "attn_v.weight", .value } });
                try d.retainedAttention(l, true);
                try d.kernel(.advance_position, 1, 1, 1, &.{ d.pos, rows });
                return false;
            }
            try d.projectAttentionInputs(l);
            if (l % 4 == 3) try d.attentionState(l) else try d.recurrentState(l);
            try d.projectAttentionOutput(l);
            try d.dump(l, "mixer_out", d.buf(.update), 2048);
            const last_only = l == 39 and rows > 1 and !d.independent_rows;
            const skip: DevicePtr = if (last_only) rows - 1 else 0;
            const res = d.buf(.res) + skip * 8192 * 4;
            d.r = if (last_only) 1 else rows;
            try d.add(res, d.buf(.update) + skip * 2048 * 4, d.buf(.low) + skip * 260 * 4, d.r);
            try d.mix(l, "hc_ffn", res, d.r);
            if (!last_only) try d.dump(l, "ffn_mixed", d.buf(.mixed), 2048);
            try d.moe(l);
            if (!last_only) try d.dump(l, "moe_out", d.moeOutput(), 2048);
            try d.add(res, d.moeOutput(), d.buf(.low), d.r);
            return true;
        }

        fn headStage(d: *Decode, rows: u32) !void {
            try d.mix(null, "output_hc", d.buf(.res) + @as(DevicePtr, rows - 1) * 8192 * 4, 1);
            try d.proj(try d.mat(null, "output.weight"), d.headInput(), d.buf(.logits), 2048, 1);
            try d.selectLogits(d.gpu, d.buf(.logits), rows);
        }
    };
}

test "Qwen4 decode score workspace spans every head for a short prefill" {
    try built_architectures.skipUnless(.qwen4);
    const Decode = Graph(void);
    const layout = try Decode.Layout.init(1, max_ctx);
    const bytes = layout.offsets.get(.ple) - layout.offsets.get(.tmp);
    try std.testing.expect(bytes >= 16 * max_ctx * @sizeOf(f32));
}

test "Qwen4 independent decode rows fit all nine experts per request" {
    try built_architectures.skipUnless(.qwen4);
    const Decode = Graph(void);
    const small = try Decode.Layout.init(4, max_ctx);
    const layout = try Decode.Layout.init(5, max_ctx);
    try std.testing.expect(!Decode.canBatch(small));
    try std.testing.expect(Decode.canBatch(layout));
    for ([_]Decode.Slot{ .eg, .eu, .ed }, [_]Decode.Slot{ .eu, .ed, .sg }, [_]usize{ 512, 512, 2048 }) |slot, next, width| {
        try std.testing.expect(layout.offsets.get(next) - layout.offsets.get(slot) >= execution_streams * 9 * width * @sizeOf(f32));
    }
    try std.testing.expect(layout.offsets.get(.parts) - layout.offsets.get(.logits) >= execution_streams * vocab_size * @sizeOf(f32));
}

test "Qwen4 retain-all admission includes the pooled index and bounds prefill scratch" {
    try built_architectures.skipUnless(.qwen4);
    const Decode = Graph(void);
    const dense = try Decode.Layout.initCache(2048, 2048, true);
    try std.testing.expectEqual(@as(usize, 2048 * 1056 * 10), dense.state - Decode.stateBytes(0));
    const long = try Decode.Layout.initCache(32767, 32768, true);
    try std.testing.expectEqual(@as(u32, fp8_chunk_rows), long.rows);
    try std.testing.expectEqual(@as(usize, 356864000), long.state - Decode.stateBytes(0));
    try std.testing.expectEqual(long.scratch, (try Decode.Layout.initCache(fp8_chunk_rows, 32768, true)).scratch);
    try std.testing.expectError(error.InferenceInputTokensExceeded, Decode.Layout.init(1, 2049));
    try std.testing.expectError(error.InferenceInputTokensExceeded, Decode.Layout.initCache(1, 32769, true));
    try std.testing.expectError(error.InferenceInputTokensExceeded, Decode.Layout.initCache(257, 256, true));
}

const built_architectures = @import("built.zig");
