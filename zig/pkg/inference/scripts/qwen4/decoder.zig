// Copyright 2026 Antfly, Inc.
// SPDX-License-Identifier: Apache-2.0

// Single-sequence GGUF qualification runner. Its CUDA graph
// receives token IDs and publishes the greedy next token without host routing.
const std = @import("std");
const fmt = @import("gguf").format;
const meta = @import("gguf").metadata;
const programs = @import("gguf").cuda_programs;
const tiled_prefill = programs.paged_causal_prefill;
const WeightType = @import("gguf").tensor_types.KnownTensorType;
const DevicePtr = u64;
const Handle = ?*anyopaque;
extern "cublas" fn cublasGetStatusString(c_int) [*:0]const u8;
extern "cublas" fn cublasCreate_v2(*Handle) c_int;
extern "cublas" fn cublasSetStream_v2(Handle, Handle) c_int;
extern "cublas" fn cublasSetWorkspace_v2(Handle, DevicePtr, usize) c_int;
extern "cublas" fn cublasGemmEx(Handle, c_int, c_int, i32, i32, i32, *const f32, DevicePtr, c_int, i32, DevicePtr, c_int, i32, *const f32, DevicePtr, c_int, i32, c_int, c_int) c_int;
extern "cuda" fn cuInit(u32) c_int;
extern "cuda" fn cuDevicePrimaryCtxRetain(*Handle, c_int) c_int;
extern "cuda" fn cuCtxSetCurrent(Handle) c_int;
extern "cuda" fn cuStreamCreate(*Handle, u32) c_int;
extern "cuda" fn cuStreamSynchronize(Handle) c_int;
extern "cuda" fn cuModuleLoadData(*Handle, *const anyopaque) c_int;
extern "cuda" fn cuFuncSetAttribute(Handle, c_int, c_int) c_int;
extern "cuda" fn cuModuleGetFunction(*Handle, Handle, [*:0]const u8) c_int;
extern "cuda" fn cuMemAlloc_v2(*DevicePtr, usize) c_int;
extern "cuda" fn cuMemcpyHtoD_v2(DevicePtr, *const anyopaque, usize) c_int;
extern "cuda" fn cuMemcpyDtoH_v2(*anyopaque, DevicePtr, usize) c_int;
extern "cuda" fn cuMemFree_v2(DevicePtr) c_int;
extern "cuda" fn cuMemsetD8_v2(DevicePtr, u8, usize) c_int;
extern "cuda" fn cuLaunchKernel(Handle, u32, u32, u32, u32, u32, u32, u32, Handle, [*]?*anyopaque, ?*anyopaque) c_int;
extern "cuda" fn cuStreamBeginCapture(Handle, c_int) c_int;
extern "cuda" fn cuStreamEndCapture(Handle, *Handle) c_int;
extern "cuda" fn cuGraphInstantiateWithFlags(*Handle, Handle, u64) c_int;
extern "cuda" fn cuGraphExecDestroy(Handle) c_int;
extern "cuda" fn cuGraphLaunch(Handle, Handle) c_int;
extern "cuda" fn cuGraphDestroy(Handle) c_int;
extern "cuda" fn cuGetErrorString(c_int, *?[*:0]const u8) c_int;
fn ok(code: c_int) !void {
    if (code != 0) {
        var msg: ?[*:0]const u8 = null;
        _ = cuGetErrorString(code, &msg);
        std.debug.print("CUDA {d}: {s}\n", .{ code, if (msg) |m| std.mem.span(m) else "unknown" });
        return error.CudaFailure;
    }
}
fn blasOk(status: c_int) !void {
    if (status != 0) {
        std.debug.print("cuBLAS {d}: {s}\n", .{ status, std.mem.span(cublasGetStatusString(status)) });
        return error.BlasFailure;
    }
}
fn alloc(n: usize) !DevicePtr {
    var p: DevicePtr = 0;
    try ok(cuMemAlloc_v2(&p, n));
    return p;
}
fn divUp(x: u32, n: u32) u32 {
    return (x + n - 1) / n;
}

const Op = enum {
    conv_prefill,
    group_list,
    grouped4,
    grouped6,
    router_proj,
    gates,
    swiglu_quant,
    down4,
    down6,
    flatpack4,
    flatpack6,
    flat4,
    flat6,
    pack4,
    pack6,
    membership,
    dense_vector,
    pack_activation,
    expand_bf16,
    embed,
    ple_lookup,
    rownorm,
    rownorm_pack_bf16,
    lowact,
    lowact_pack_bf16,
    dense,
    quant,
    quant_pack_bf16,
    route,
    swiglu_pack_q8,
    swiglu_pack_bf16,
    combine,
    ple_gate,
    ple_conv,
    conv,
    l2,
    recur_prefill,
    recur,
    gdngate,
    rotary,
    repeat_kv_half,
    tiled_attention,
    attention_output_gate,
    decode_attention_scores,
    decode_attention_values,
    attend,
    argmax_parts,
    finish,
    mean,
    add,
};
const Gpu = struct {
    blas: Handle = null,
    stream: Handle = null,
    fun: [std.enums.values(Op).len]Handle = undefined,
    fn init() !Gpu {
        var g: Gpu = .{};
        var ctx: Handle = null;
        try ok(cuInit(0));
        try ok(cuDevicePrimaryCtxRetain(&ctx, 0));
        try ok(cuCtxSetCurrent(ctx));
        try ok(cuStreamCreate(&g.stream, 0));
        try blasOk(cublasCreate_v2(&g.blas));
        try blasOk(cublasSetStream_v2(g.blas, g.stream));
        try blasOk(cublasSetWorkspace_v2(g.blas, try alloc(32 << 20), 32 << 20));
        var prim: Handle = null;
        var hc: Handle = null;
        try ok(cuModuleLoadData(&prim, @import("gguf").cubin));
        try ok(cuModuleLoadData(&hc, @import("gguf").stream_ptx));
        var tiled: Handle = null;
        try ok(cuModuleLoadData(&tiled, @import("gguf").attention_ptx));
        inline for (std.enums.values(Op)) |op| {
            const name = switch (op) {
                .tiled_attention => tiled_prefill.entry,
                .mean => programs.stream_gates_entries.mean,
                .add => programs.stream_gates_entries.add_strided,
                else => @tagName(op),
            };
            try ok(cuModuleGetFunction(&g.fun[@backingInt(op)], switch (op) {
                .mean, .add => hc,
                .tiled_attention => tiled,
                else => prim,
            }, name));
        }
        try ok(cuFuncSetAttribute(g.fun[@backingInt(Op.tiled_attention)], 8, tiled_prefill.shared));
        return g;
    }
    fn call(g: *Gpu, op: Op, x: u32, y: u32, z: u32, threads: u32, sm: u32, args: []const u64, shape: []const u32) !void {
        var ptrs: [20]?*anyopaque = undefined;
        for (args, 0..) |*a, i| ptrs[i] = @ptrCast(@constCast(a));
        if (shape.len > 0) ptrs[args.len] = @ptrCast(@constCast(shape.ptr));
        try ok(cuLaunchKernel(g.fun[@backingInt(op)], x, y, z, threads, 1, 1, sm, g.stream, &ptrs, null));
    }
    fn run(g: *Gpu, op: Op, x: u32, y: u32, t: u32, a: []const u64) !void {
        return g.call(op, x, y, 1, t, 0, a, &.{});
    }
};
const Matrix = struct { p: DevicePtr, decode_weights: DevicePtr, expert_tiles: DevicePtr, prefill_bf16: DevicePtr, kind: WeightType, k: u32, n: u32, experts: u32 };
const Model = struct {
    parsed: fmt.File,
    decode_weights: []DevicePtr,
    expert_tiles: []DevicePtr,
    prefill_bf16: []DevicePtr,
    raw: []DevicePtr,
    ple_cfg: DevicePtr,
    fn load(init: std.process.Init, path: []const u8, gpu: *Gpu) !Model {
        const f = try std.Io.Dir.cwd().openFile(init.io, path, .{});
        defer f.close(init.io);
        const size = try f.length(init.io);
        const header = try init.gpa.alloc(u8, 32 << 20);
        defer init.gpa.free(header);
        const header_len = try f.readPositionalAll(init.io, header, 0);
        // All graph dimensions and GGUF encodings below are pinned to this release.
        var digest: [32]u8 = undefined;
        std.crypto.hash.sha2.Sha256.hash(header[0..header_len], &digest, .{});
        if (size != 36007915136 or !std.mem.eql(u8, &std.fmt.bytesToHex(digest, .lower), "47d5c24027da8159f9be9bd17a4a41078e056a14c26bbe926004fd42a4602f61")) return error.UnsupportedRelease;
        var parsed = try fmt.parseWithExternalTokenizer(init.gpa, header[0..header_len]);
        errdefer parsed.deinit(init.gpa);
        try fmt.validateTensorDataRanges(&parsed, @intCast(size));
        const v = meta.View.init(&parsed);
        if (!std.mem.eql(u8, v.getString("general.architecture") orelse "", "qwen4exp") or v.getU64("qwen4exp.block_count") != 40 or v.getU64("qwen4exp.embedding_length") != 2048) return error.UnsupportedRelease;
        // Within the selected-cell budget every causal key is visible.
        if ((v.getU64("qwen4exp.attention.indexer.top_k") orelse 0) < Decode.max_ctx) return error.UnsupportedRelease;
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
        const cfg_ptr = try alloc(@sizeOf(@TypeOf(cfg)));
        try ok(cuMemcpyHtoD_v2(cfg_ptr, &cfg, @sizeOf(@TypeOf(cfg))));
        const buf = try init.gpa.alloc(u8, 32 << 20);
        defer init.gpa.free(buf);
        const raw = try init.arena.allocator().alloc(DevicePtr, parsed.tensors.len);
        @memset(raw, 0);
        const prefill_bf16 = try init.arena.allocator().alloc(DevicePtr, parsed.tensors.len);
        @memset(prefill_bf16, 0);
        const decode_weights = try init.arena.allocator().alloc(DevicePtr, parsed.tensors.len);
        @memset(decode_weights, 0);
        const expert_tiles = try init.arena.allocator().alloc(DevicePtr, parsed.tensors.len);
        @memset(expert_tiles, 0);
        for (parsed.tensors, 0..) |t, i| {
            if (std.mem.indexOf(u8, t.name, "indexer.") != null) continue; // Every pool is visible inside this runner's context limit.
            const len = @import("gguf").tensor_types.byteLen(t.tensor_type, t.dimensions) orelse return error.UnsupportedMatrix;
            const source = try alloc(len);
            raw[i] = source;
            var at: usize = 0;
            while (at < len) {
                const amount = @min(buf.len, len - at);
                if (try f.readPositionalAll(init.io, buf[0..amount], t.data_offset + at) != amount) return error.TruncatedCheckpoint;
                try ok(cuMemcpyHtoD_v2(source + at, buf.ptr, amount));
                at += amount;
            }
            if (t.tensor_type != .known) return error.UnsupportedMatrix;
            const kind = t.tensor_type.known;
            if ((kind == .Q4_K or kind == .Q6_K) and t.dimensions.len >= 2 and t.dimensions[1] % 16 == 0 and (std.mem.startsWith(u8, t.name, "blk.") or std.mem.eql(u8, t.name, "output.weight"))) {
                const k = t.dimensions[0];
                const n = t.dimensions[1];
                const e = if (t.dimensions.len == 3) t.dimensions[2] else 1;
                const sz: usize = if (kind == .Q4_K) 2368 else 3392;
                const blocks = k / 256 * n * e;
                decode_weights[i] = try alloc(blocks * (if (kind == .Q4_K) @as(u32, 148) else 212));
                const grid: u32 = @intCast(@min(blocks, 65535));
                try gpu.run(if (kind == .Q4_K) .flatpack4 else .flatpack6, grid, divUp(@intCast(blocks), grid), 64, &.{ source, decode_weights[i], blocks });
                if (e > 1) {
                    expert_tiles[i] = try alloc((k / 256) * (n / 16) * sz * e);
                    try gpu.call(if (kind == .Q4_K) .pack4 else .pack6, @intCast(k / 256), @intCast(n / 16), @intCast(e), 256, 0, &.{ source, expert_tiles[i], k }, &.{});
                }
            }
            if (decode_weights[i] != 0) {
                if (t.dimensions.len == 2 and std.mem.startsWith(u8, t.name, "blk.")) {
                    const count = t.dimensions[0] * t.dimensions[1];
                    prefill_bf16[i] = try alloc(count * 2);
                    try gpu.run(.expand_bf16, divUp(@intCast(count), 256), 1, 256, &.{ source, prefill_bf16[i], t.tensor_type.raw(), count });
                }
                try ok(cuStreamSynchronize(gpu.stream));
                try ok(cuMemFree_v2(source));
                raw[i] = 0;
            }
        }
        try ok(cuStreamSynchronize(gpu.stream));
        return .{ .decode_weights = decode_weights, .expert_tiles = expert_tiles, .prefill_bf16 = prefill_bf16, .parsed = parsed, .raw = raw, .ple_cfg = cfg_ptr };
    }
    fn get(m: *const Model, layer: ?usize, name: []const u8) !Matrix {
        var buf: [128]u8 = undefined;
        const key = if (layer) |l| try std.fmt.bufPrint(&buf, "blk.{d}.{s}", .{ l, name }) else name;
        for (m.parsed.tensors, 0..) |t, i| if (std.mem.eql(u8, t.name, key)) {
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
        };
        std.debug.print("missing {s}\n", .{key});
        return error.MissingTensor;
    }
};
const Decode = struct {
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
    const max_ctx = 2048;
    const recurrent_bytes = (32 * 128 * 128 + 4 * 8192) * @sizeOf(f32);
    const ple_bytes = 10 * 8192 * @sizeOf(f32);
    fn stateBytes(capacity: u32) usize {
        return 30 * recurrent_bytes + 10 * kvBytes(capacity) + ple_bytes;
    }
    fn kvBytes(capacity: u32) usize {
        return @as(usize, capacity) * 2 * 256 * @sizeOf(f16) * 2;
    }
    const Slot = enum {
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
    fn slotBytes(slot: Slot, rows: usize) usize {
        const floats: usize = switch (slot) {
            .res, .normed, .gate, .conv, .query, .ple, .tmp, .key => rows * 8192,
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
        const one: f32 = 1;
        const zero: f32 = 0;
        try blasOk(cublasGemmEx(d.gpu.blas, 1, 0, @intCast(n), @intCast(rows), @intCast(k), &one, w, 14, @intCast(k), d.buf(.extra), 14, @intCast(k), &zero, out, 0, @intCast(n), 68, -1));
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
            const one: f32 = 1;
            const zero: f32 = 0;
            try blasOk(cublasGemmEx(d.gpu.blas, 1, 0, 256, @intCast(r), 2048, &one, try d.weight(l, "ffn_gate_inp.weight"), 0, 2048, m, 0, 2048, &zero, d.buf(.router), 0, 256, 68, -1));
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
    fn capture(d: *Decode, rows: u32) !Handle {
        d.r = rows;
        try ok(cuStreamBeginCapture(d.gpu.stream, 0));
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
        var graph: Handle = null;
        try ok(cuStreamEndCapture(d.gpu.stream, &graph));
        defer _ = cuGraphDestroy(graph);
        var exec: Handle = null;
        try ok(cuGraphInstantiateWithFlags(&exec, graph, 0));
        return exec;
    }
};
// Each case is five arguments: input IDs, mode, decode steps, reference IDs
// (or "-"), and output IDs. Additional cases reuse the resident model.
pub fn main(init: std.process.Init) !void {
    const args = try init.minimal.args.toSlice(init.arena.allocator());
    if (args.len < 7 or (args.len - 2) % 5 != 0) return error.ExpectedModelAndCases;
    var gpu = try Gpu.init();
    var model = try Model.load(init, args[1], &gpu);
    var i: usize = 2;
    while (i < args.len) : (i += 5) try runCase(init, &gpu, &model, args[i..][0..5]);
}
fn runCase(init: std.process.Init, gpu: *Gpu, model: *Model, args: []const [:0]const u8) !void {
    const input = try std.Io.Dir.cwd().readFileAlloc(init.io, args[0], init.gpa, .limited(Decode.max_ctx * 4 + 1));
    defer init.gpa.free(input);
    if (input.len == 0 or input.len % 4 != 0) return error.InvalidInput;
    const rows: u32 = @intCast(input.len / 4);
    for (0..rows) |i| if (std.mem.readInt(u32, input[i * 4 ..][0..4], .little) >= 248320) return error.InvalidToken;
    const teacher = std.mem.eql(u8, args[1], "matched");
    const generate = std.mem.eql(u8, args[1], "generate");
    if (!teacher and !generate and !std.mem.eql(u8, args[1], "greedy")) return error.InvalidMode;
    const steps = try std.fmt.parseUnsigned(usize, args[2], 10);
    if ((steps < 1 and !generate) or steps > 96 or rows + steps > Decode.max_ctx) return error.InvalidDecodeLength;
    const capacity: u32 = rows + @as(u32, @intCast(steps));
    const id_bytes = (capacity + 1) * @sizeOf(u32);
    var offsets = std.EnumArray(Decode.Slot, usize).initUndefined();
    var scratch_bytes: usize = 0;
    for (std.enums.values(Decode.Slot)) |slot| {
        offsets.set(slot, scratch_bytes);
        scratch_bytes += std.mem.alignForward(usize, Decode.slotBytes(slot, rows), 256);
    }
    const state_bytes = Decode.stateBytes(capacity);
    const slab = try alloc(scratch_bytes + state_bytes + 3 * id_bytes + @sizeOf(u32));
    defer _ = cuMemFree_v2(slab);
    const states = slab + scratch_bytes;
    const tokens = states + state_bytes;
    var d = Decode{ .gpu = gpu, .model = model, .r = rows, .slab = slab, .offsets = offsets, .capacity = capacity, .states = states, .tokens = tokens, .reference = tokens + id_bytes, .predictions = tokens + 2 * id_bytes, .pos = tokens + 3 * id_bytes, .teacher = teacher };
    if (teacher) {
        const history = try std.Io.Dir.cwd().readFileAlloc(init.io, args[3], init.gpa, .limited(Decode.max_ctx * 4));
        defer init.gpa.free(history);
        if (history.len != (steps + 1) * 4) return error.InvalidHistory;
        for (0..steps + 1) |i| if (std.mem.readInt(u32, history[i * 4 ..][0..4], .little) >= 248320) return error.InvalidToken;
        try ok(cuMemcpyHtoD_v2(d.reference + input.len, history.ptr, history.len));
    }
    const pp = try d.capture(rows);
    defer _ = cuGraphExecDestroy(pp);
    const tg = try d.capture(1);
    defer _ = cuGraphExecDestroy(tg);
    for (0..if (generate) @as(usize, 1) else 8) |trial| {
        try ok(cuMemsetD8_v2(d.states, 0, Decode.stateBytes(capacity)));
        try ok(cuMemsetD8_v2(d.pos, 0, 4));
        try ok(cuMemcpyHtoD_v2(d.tokens, input.ptr, input.len));
        try ok(cuStreamSynchronize(gpu.stream));
        var ids: [97]u32 = undefined;
        const start = std.Io.Timestamp.now(init.io, .awake);
        try ok(cuGraphLaunch(pp, gpu.stream));
        try ok(cuStreamSynchronize(gpu.stream));
        try ok(cuMemcpyDtoH_v2(&ids[0], d.predictions + input.len, 4));
        const mid = std.Io.Timestamp.now(init.io, .awake);
        var j: usize = 0;
        while (j < steps and !(generate and (ids[j] == 248046 or ids[j] == 248044))) {
            j += 1;
            try ok(cuGraphLaunch(tg, gpu.stream));
            try ok(cuStreamSynchronize(gpu.stream));
            try ok(cuMemcpyDtoH_v2(&ids[j], d.predictions + input.len + j * 4, 4));
        }
        const end = std.Io.Timestamp.now(init.io, .awake);
        const ps = @as(f64, @floatFromInt(mid.nanoseconds - start.nanoseconds)) * 1e-9;
        const ts = @as(f64, @floatFromInt(end.nanoseconds - mid.nanoseconds)) * 1e-9;
        std.debug.print("{s} {d} {d} {d} {d:.7} {d:.7} {d:.3} {d:.3}\n", .{ args[4], trial, rows, j, ps, ts, @as(f64, @floatFromInt(rows)) / ps, @as(f64, @floatFromInt(j)) / @max(ts, 1e-9) });
        if (trial == 0) try std.Io.Dir.cwd().writeFile(init.io, .{ .sub_path = args[4], .data = std.mem.sliceAsBytes(ids[0 .. j + 1]) });
    }
}
