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

//! Qwen4-35B-A3B release adapter and its single-sequence CUDA graph.
const std = @import("std");
const fmt = @import("../gguf/format.zig");
const meta = @import("../gguf/metadata.zig");
const types = @import("../gguf/tensor_types.zig");
const WeightType = types.KnownTensorType;
const DevicePtr = u64;
const Handle = ?*anyopaque;
const tiled_prefill = @import("../tile/cuda_standalone.zig").paged_causal_prefill;
pub const max_ctx = 2048;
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
const Matrix = struct { p: DevicePtr, decode_weights: DevicePtr, expert_tiles: DevicePtr, prefill_bf16: DevicePtr, kind: WeightType, k: u32, n: u32, experts: u32 };
pub const header_bytes = 32 << 20;
pub fn matchesRelease(size: u64, header: []const u8) bool {
    if (size != 36007915136 or header.len != header_bytes) return false;
    var digest: [32]u8 = undefined;
    std.crypto.hash.sha2.Sha256.hash(header, &digest, .{});
    return std.mem.eql(u8, &std.fmt.bytesToHex(digest, .lower), "47d5c24027da8159f9be9bd17a4a41078e056a14c26bbe926004fd42a4602f61");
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
    if (!matchesRelease(file.len, prefix)) return error.UnsupportedRelease;
    var parsed = try fmt.parseWithExternalTokenizer(a, prefix);
    defer parsed.deinit(a);
    var resident: usize = workspace + @sizeOf([35]u64);
    var peak = resident;
    for (parsed.tensors) |t| {
        if (std.mem.indexOf(u8, t.name, "indexer.") != null) continue;
        const source = types.byteLen(t.tensor_type, t.dimensions) orelse return error.UnsupportedMatrix;
        const pack = Packing.forTensor(t);
        resident += source + pack.flat + pack.tiles + pack.bf16;
        peak = @max(peak, resident);
        if (pack.flat != 0) resident -= source;
    }
    return .{ .peak = peak, .resident = resident };
}
pub const Model = struct {
    parsed: fmt.File,
    tensor_indices: std.StringHashMapUnmanaged(usize),
    decode_weights: []DevicePtr,
    expert_tiles: []DevicePtr,
    prefill_bf16: []DevicePtr,
    raw: []DevicePtr,
    ple_cfg: DevicePtr,
    pub fn load(io: std.Io, scratch: std.mem.Allocator, arena: std.mem.Allocator, path: []const u8, gpu: anytype) !Model {
        const f = try std.Io.Dir.cwd().openFile(io, path, .{});
        defer f.close(io);
        const size = try f.length(io);
        const header = try scratch.alloc(u8, header_bytes);
        defer scratch.free(header);
        const header_len = try f.readPositionalAll(io, header, 0);
        // All graph dimensions and GGUF encodings below are pinned to this release.
        if (!matchesRelease(size, header[0..header_len])) return error.UnsupportedRelease;
        const parsed = try fmt.parseWithExternalTokenizer(arena, header[0..header_len]);

        try fmt.validateTensorDataRanges(&parsed, @intCast(size));
        const v = meta.View.init(&parsed);
        if (!std.mem.eql(u8, v.getString("general.architecture") orelse "", "qwen4exp") or v.getU64("qwen4exp.block_count") != 40 or v.getU64("qwen4exp.embedding_length") != 2048) return error.UnsupportedRelease;
        // Within the selected-cell budget every causal key is visible.
        if ((v.getU64("qwen4exp.attention.indexer.top_k") orelse 0) < max_ctx) return error.UnsupportedRelease;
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
            if (std.mem.indexOf(u8, t.name, "indexer.") != null) continue; // Every pool is visible inside this runner's context limit.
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
    fn get(m: *const Model, layer: ?usize, name: []const u8) !Matrix {
        var buf: [128]u8 = undefined;
        const key = if (layer) |l| try std.fmt.bufPrint(&buf, "blk.{d}.{s}", .{ l, name }) else name;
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
        tokens: DevicePtr,
        reference: DevicePtr,
        predictions: DevicePtr,
        teacher: bool,
        pos: DevicePtr,

        pub const Layout = struct {
            rows: u32,
            capacity: u32,
            offsets: std.EnumArray(Slot, usize),
            scratch: usize,
            state: usize,
            id_bytes: usize,
            pub fn init(rows: u32, capacity: u32) !Layout {
                if (rows == 0 or capacity < rows or capacity > max_ctx) return error.InferenceInputTokensExceeded;
                const id_bytes = (capacity + 1) * @sizeOf(u32);
                var offsets = std.EnumArray(Slot, usize).initUndefined();
                var scratch_bytes: usize = 0;
                for (std.enums.values(Slot)) |slot| {
                    offsets.set(slot, scratch_bytes);
                    scratch_bytes += std.mem.alignForward(usize, slotBytes(slot, rows, capacity), 256);
                }
                const state_bytes = stateBytes(capacity);
                return .{ .rows = rows, .capacity = capacity, .offsets = offsets, .scratch = scratch_bytes, .state = state_bytes, .id_bytes = id_bytes };
            }
            pub fn total(l: Layout) usize {
                return l.scratch + l.state + 3 * l.id_bytes + 4;
            }
            pub fn bind(l: Layout, gpu: *Gpu, model: *Model, slab: u64, teacher: bool) Decode {
                const states = slab + l.scratch;
                const tokens = states + l.state;
                return .{ .gpu = gpu, .model = model, .r = l.rows, .slab = slab, .offsets = l.offsets, .capacity = l.capacity, .states = states, .tokens = tokens, .reference = tokens + l.id_bytes, .predictions = tokens + 2 * l.id_bytes, .pos = tokens + 3 * l.id_bytes, .teacher = teacher };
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
                .logits => 248320,
                .parts, .part_ids => 970,
                .isc, .sums => @max(9 * 512 / 32, rows * 256),
                .iq => return @max(9 * 512, rows * 8192),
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
            const warps: u32 = if (m.k == 4096) 16 else if (m.k == 512 and m.kind == .Q6_K and experts == 1) 4 else 8;
            const groups = divUp(m.n, warps >> split);
            const blocks = @as(u64, m.k / 256) * m.n * m.experts;
            try d.gpu.call(if (m.kind == .Q4_K) .flat4 else .flat6, groups, rows, experts, warps * 32, 0, &.{ m.decode_weights, d.buf(.iq), d.buf(.isc), d.buf(.sums), out, d.buf(.ids), m.k, m.n, experts, @intFromBool(separated), blocks, @as(u32, split) }, &.{});
        }
        fn packBf16(d: *Decode, input: DevicePtr, k: u32, pitch: u32, rows: u32) !void {
            try d.kernel(.pack_activation, divUp(k, 256), rows, 256, &.{ input, d.buf(.extra), k, pitch });
        }
        // All consumers of this packed activation must run before its slot is reused.
        fn batchProj(d: *Decode, m: Matrix, out: DevicePtr, rows: u32) !void {
            const w = if (m.kind == .BF16) m.p else m.prefill_bf16;
            if (w == 0) return error.UnsupportedMatrix;
            const k = m.k;
            const n = m.n;
            try d.gpu.project(n, rows, k, w, d.buf(.extra), out, 14);
        }
        fn proj(d: *Decode, m: Matrix, input: DevicePtr, out: DevicePtr, stride: u32, rows: u32) !void {
            if (rows > 1 and (m.kind == .BF16 or m.prefill_bf16 != 0)) {
                try d.packBf16(input, m.k, stride, rows);
                return d.batchProj(m, out, rows);
            }
            if (m.kind == .BF16 and m.k % 256 == 0 and (m.n % 8 == 0 or m.k >= 2048)) {
                const wide = m.k >= 2048;
                return d.kernel(.dense_vector, if (wide) m.n else divUp(m.n, 8), rows, 256, &.{ m.p, input, out, m.k, m.n, stride, @intFromBool(wide) });
            }
            if (m.kind == .F32 or m.kind == .BF16) try d.kernel(.dense, divUp(m.n, 8), rows, 256, &.{ m.p, input, out, m.k, m.n, stride, @intFromBool(m.kind == .BF16) }) else {
                if (stride != m.k) return error.InvalidStride;
                try d.quantize(input, m.k, rows);
                try d.dot(m, out, rows, 1, false);
            }
        }
        const Projection = struct { []const u8, Slot };
        fn projectGroup(d: *Decode, l: usize, input: DevicePtr, k: u32, projections: []const Projection) !void {
            if (d.r > 1) try d.packBf16(input, k, k, d.r);
            var quantized = false;
            for (projections) |entry| {
                const matrix = try d.mat(l, entry[0]);
                if (matrix.k != k) return error.InvalidDimensions;
                const out = d.buf(entry[1]);
                if (d.r > 1) {
                    try d.batchProj(matrix, out, d.r);
                } else if (matrix.kind == .Q4_K or matrix.kind == .Q6_K) {
                    if (!quantized) {
                        try d.quantize(input, k, 1);
                        quantized = true;
                    }
                    try d.dot(matrix, out, 1, 1, false);
                } else try d.proj(matrix, input, out, k, 1);
            }
        }
        fn mix(d: *Decode, il: ?usize, comptime which: []const u8, res: DevicePtr, rows: u32) !void {
            const head = comptime std.mem.eql(u8, which, "output_hc");
            const down = try d.mat(il, which ++ (if (head) "_down.weight" else "_down_inject.weight"));
            const up = try d.mat(il, which ++ "_up.weight");
            if (down.k != 8192 or down.n != (if (head) @as(u32, 256) else @as(u32, 260)) or up.k != 256 or up.n != 8192) return error.InvalidDimensions;
            const norm = try d.weight(il, which ++ "_norm.weight");
            if (rows > 1) {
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
            try d.kernel(.ple_lookup, 16, r, 128, &.{ try d.weight(null, "per_layer_token_embd.weight"), d.tokens, d.pos, d.model.ple_cfg, d.buf(.ple) });
            try d.projectGroup(l, d.buf(.ple), 2048, &.{ .{ "ple_key.weight", .key }, .{ "ple_value.weight", .value } });
            try d.kernel(.rownorm, 4, r, 256, &.{ d.buf(.key), try d.weight(l, "ple_norm_key.weight"), d.buf(.key), 2048, 4, 0 });
            try d.kernel(.rownorm, 4, r, 256, &.{ d.buf(.res), try d.weight(l, "ple_norm_query.weight"), d.buf(.query), 2048, 4, 0 });
            try d.kernel(.ple_gate, 4, r, 256, &.{ d.buf(.key), d.buf(.query), d.buf(.value), d.buf(.ple) });
            try d.kernel(.rownorm, 4, r, 256, &.{ d.buf(.ple), try d.weight(l, "ple_norm_conv.weight"), d.buf(.tmp), 2048, 4, 0 });
            try d.kernel(.ple_conv, 32, 1, 256, &.{ d.buf(.res), d.buf(.ple), d.buf(.tmp), try d.weight(l, "ple_conv1d.weight"), d.states + stateBytes(d.capacity) - ple_bytes, d.pos, r });
        }
        fn state(d: *Decode, l: usize) DevicePtr {
            const attention_layers = l / 4;
            return d.states + (l - attention_layers) * recurrent_bytes + attention_layers * kvBytes(d.capacity);
        }
        fn linearAttention(d: *Decode, l: usize) !void {
            const r = d.r;
            const m = d.buf(.mixed);
            try d.projectGroup(l, m, 2048, &.{ .{ "attn_qkv_gate.weight", .qkv }, .{ "ssm_beta_alpha.weight", .ba } });
            if (r > 1) try d.kernel(.conv_prefill, 32, r, 256, &.{ d.buf(.qkv), try d.weight(l, "ssm_conv1d.weight"), d.state(l) + 32 * 128 * 128 * 4, d.buf(.conv), r }) else try d.kernel(.conv, 32, 1, 256, &.{ d.buf(.qkv), try d.weight(l, "ssm_conv1d.weight"), d.state(l) + 32 * 128 * 128 * 4, d.buf(.conv), d.pos, r });
            try d.kernel(.l2, 32, r, 128, &.{d.buf(.conv)});
            try d.gpu.call(if (r > 1) .recur_prefill else .recur, 16, 32, 1, 256, if (r > 1) r * 8 else 0, &.{ d.buf(.conv), d.buf(.ba), try d.weight(l, "ssm_a"), try d.weight(l, "ssm_dt.bias"), d.state(l), d.buf(.core), r }, &.{});
            try d.kernel(.gdngate, 32, r, 128, &.{ d.buf(.core), d.buf(.qkv), try d.weight(l, "ssm_norm.weight") });
            try d.proj(try d.mat(l, "ssm_out.weight"), d.buf(.core), d.buf(.update), 4096, r);
        }
        fn attention(d: *Decode, l: usize) !void {
            const r = d.r;
            const m = d.buf(.mixed);
            try d.projectGroup(l, m, 2048, &.{ .{ "attn_q.weight", .qkv }, .{ "attn_k.weight", .key }, .{ "attn_v.weight", .value } });
            // At this context limit the top-k pool budget covers every causal key.
            const k = d.state(l);
            const v = k + kvBytes(d.capacity) / 2;
            try d.kernel(.rotary, 16, r, 256, &.{ d.buf(.qkv), try d.weight(l, "attn_q_norm.weight"), d.buf(.query), 0, 0, 0, d.pos, 16, 512 });
            try d.kernel(.rotary, 2, r, 256, &.{ d.buf(.key), try d.weight(l, "attn_k_norm.weight"), 0, k, d.buf(.value), v, d.pos, 2, 256 });
            if (r > 128) {
                try d.kernel(.repeat_kv_half, 4, r, 256, &.{ k, v, d.buf(.key), d.buf(.value) });
                try d.gpu.call(.tiled_attention, divUp(r, 64), 16, 1, tiled_prefill.threads, tiled_prefill.shared, &.{ d.buf(.core), d.buf(.query), d.buf(.key), d.buf(.value), 0, r, 16, r, 0, 0, 0, 0 }, &.{});
                try d.kernel(.attention_output_gate, 16, r, 256, &.{ d.buf(.core), d.buf(.qkv) });
            } else if (r == 1 and d.capacity >= 512) {
                try d.kernel(.decode_attention_scores, divUp(d.capacity, 8), 16, 256, &.{ d.buf(.query), k, d.buf(.tmp), d.pos, d.capacity });
                try d.gpu.call(.decode_attention_values, 16, 1, 1, 256, d.capacity * 4, &.{ d.buf(.tmp), v, d.buf(.qkv), d.buf(.core), d.pos, d.capacity }, &.{});
            } else {
                try d.gpu.call(.attend, 16, r, 1, 256, d.capacity * 4, &.{ d.buf(.query), k, v, d.buf(.qkv), d.buf(.core), d.pos }, &.{});
            }
            try d.proj(try d.mat(l, "attn_output.weight"), d.buf(.core), d.buf(.update), 4096, r);
        }
        fn moe(d: *Decode, l: usize) !void {
            const r = d.r;
            const m = d.buf(.mixed);
            if (r > 1) {
                try d.gpu.project(256, r, 2048, try d.weight(l, "ffn_gate_inp.weight"), m, d.buf(.router), 0);
                try d.proj(try d.mat(l, "ffn_gate_inp_shexp.weight"), m, d.buf(.shared_gate), 2048, r);
            } else try d.kernel(.router_proj, 257, r, 128, &.{ try d.weight(l, "ffn_gate_inp.weight"), try d.weight(l, "ffn_gate_inp_shexp.weight"), m, d.buf(.router), d.buf(.shared_gate) });
            try d.kernel(.route, r, 1, 256, &.{ d.buf(.router), d.buf(.ids), d.buf(.weights) });
            // All eight routed experts and the shared expert consume one vector.
            if (r == 1) {
                try d.quantize(m, 2048, 1);
                try d.gpu.call(.gates, 512, 1, 18, 256, 0, &.{ (try d.mat(l, "ffn_gate_exps.weight")).decode_weights, (try d.mat(l, "ffn_up_exps.weight")).decode_weights, (try d.mat(l, "ffn_gate_shexp.weight")).decode_weights, (try d.mat(l, "ffn_up_shexp.weight")).decode_weights, d.buf(.iq), d.buf(.isc), d.buf(.sums), d.buf(.eg), d.buf(.eu), d.buf(.ids) }, &.{});
                try d.kernel(.swiglu_quant, 18, 1, 256, &.{ d.buf(.eg), d.buf(.eu), d.buf(.iq), d.buf(.isc), d.buf(.sums) });
                const down = try d.mat(l, "ffn_down_exps.weight");
                try d.gpu.call(if (down.kind == .Q4_K) .down4 else .down6, 512, 1, 9, 256, 0, &.{ down.decode_weights, (try d.mat(l, "ffn_down_shexp.weight")).decode_weights, d.buf(.iq), d.buf(.isc), d.buf(.sums), d.buf(.ed), d.buf(.ids) }, &.{});
                try d.kernel(.combine, 8, 1, 256, &.{ d.buf(.ed), d.buf(.weights), d.buf(.shared_gate), d.buf(.ed) + 16384 * 4 });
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
        pub fn capture(d: *Decode, rows: u32) !Handle {
            d.r = rows;
            try d.gpu.beginCapture();
            var capturing = true;
            errdefer if (capturing) d.gpu.abortCapture();
            try d.kernel(.embed, 8, rows, 256, &.{ try d.weight(null, "token_embd.weight"), d.tokens, d.pos, d.buf(.res) });
            for (0..40) |l| {
                if (l == 1) try d.ple(l);
                try d.mix(l, "hc_attn", d.buf(.res), rows);
                if (l % 4 == 3) try d.attention(l) else try d.linearAttention(l);
                const last_only = l == 39 and rows > 1;
                const skip: DevicePtr = if (last_only) rows - 1 else 0;
                const res = d.buf(.res) + skip * 8192 * 4;
                d.r = if (last_only) 1 else rows;
                try d.add(res, d.buf(.update) + skip * 2048 * 4, d.buf(.low) + skip * 260 * 4, d.r);
                try d.mix(l, "hc_ffn", res, d.r);
                try d.moe(l);
                try d.add(res, if (d.r == 1) d.buf(.ed) + 16384 * 4 else d.buf(.sd), d.buf(.low), d.r);
            }
            try d.mix(null, "output_hc", d.buf(.res) + @as(DevicePtr, rows - 1) * 8192 * 4, 1);
            try d.proj(try d.mat(null, "output.weight"), d.buf(.mixed), d.buf(.logits), 2048, 1);
            try d.kernel(.argmax_parts, 970, 1, 256, &.{ d.buf(.logits), d.buf(.parts), d.buf(.part_ids), 248320 });
            try d.kernel(.finish, 1, 1, 32, &.{ d.buf(.parts), d.buf(.part_ids), d.pos, d.tokens, rows, d.predictions, d.reference, @intFromBool(d.teacher) });
            capturing = false;
            return d.gpu.endCapture();
        }
    };
}

test "Qwen4 decode score workspace spans every head for a short prefill" {
    const Decode = Graph(void);
    const layout = try Decode.Layout.init(1, max_ctx);
    const bytes = layout.offsets.get(.ple) - layout.offsets.get(.tmp);
    try std.testing.expect(bytes >= 16 * max_ctx * @sizeOf(f32));
}
