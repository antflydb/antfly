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

//! Compare production forwards on deterministic FP32 weights. Each timed
//! interval includes the output readback. Keep uploads and checks outside it.
const std = @import("std");
const plan = @import("plan/root.zig");
const Cuda = @import("ops/cuda/cuda_compute.zig").CudaCompute;
const Backend = @import("ops/ops.zig").ComputeBackend;
const Tensor = @import("backends/tensor.zig").Tensor;
const clock = @import("antfly_platform").time.monotonicNs;
const a = std.heap.c_allocator;
const Model = enum { bert, qwen2 };
const layers = 4;
const width = 384;
const inner = width * 4;
const vocab = 512;
const kv = 128;
const max_len = 128;

fn weight(device: *Cuda, name: []const u8, dims: []const i64, unit: bool) !void {
    var count: usize = 1;
    for (dims) |dim| count *= @intCast(dim);
    const data = try a.alloc(f32, count);
    defer a.free(data);
    var seed = std.hash.Wyhash.hash(7, name);
    for (data) |*v| {
        seed = seed *% 6364136223846793005 +% 1;
        v.* = if (unit) 1 else (@as(f32, @floatFromInt(seed >> 48)) - 32768) / 1048576;
    }
    const tensor = Tensor.borrowFloat32(a, name, dims, data);
    try device.insertWeightFromTensor(try a.dupe(u8, name), &tensor);
    try device.ctx.synchronize();
}

fn load(device: *Cuda, model: Model) !void {
    if (model == .bert) {
        try weight(device, "embeddings.word_embeddings.weight", &.{ vocab, width }, false);
        try weight(device, "embeddings.position_embeddings.weight", &.{ max_len, width }, false);
        try weight(device, "embeddings.token_type_embeddings.weight", &.{ 2, width }, false);
        try weight(device, "embeddings.LayerNorm.weight", &.{width}, true);
        try weight(device, "embeddings.LayerNorm.bias", &.{width}, false);
    } else {
        try weight(device, "model.embed_tokens.weight", &.{ vocab, width }, false);
        try weight(device, "model.norm.weight", &.{width}, true);
    }
    var buf: [128]u8 = undefined;
    for (0..layers) |i| {
        if (model == .bert) {
            inline for (.{ "attention.self.query", "attention.self.key", "attention.self.value", "attention.output.dense", "intermediate.dense", "output.dense", "attention.output.LayerNorm", "output.LayerNorm" }, 0..) |name, k| {
                const n = if (k == 4) inner else width;
                const shape: []const i64 = if (k >= 6) &.{width} else &.{ n, if (k == 5) inner else width };
                try weight(device, try std.fmt.bufPrint(&buf, "encoder.layer.{d}." ++ name ++ ".weight", .{i}), shape, k >= 6);
                try weight(device, try std.fmt.bufPrint(&buf, "encoder.layer.{d}." ++ name ++ ".bias", .{i}), &.{n}, false);
            }
        } else {
            inline for (.{ "self_attn.q_proj", "self_attn.k_proj", "self_attn.v_proj", "self_attn.o_proj", "mlp.up_proj", "mlp.gate_proj", "mlp.down_proj", "input_layernorm", "post_attention_layernorm" }, 0..) |name, k| {
                const n = switch (k) {
                    1, 2 => kv,
                    4, 5 => inner,
                    else => width,
                };
                const shape: []const i64 = if (k >= 7) &.{width} else &.{ n, if (k == 6) inner else width };
                try weight(device, try std.fmt.bufPrint(&buf, "model.layers.{d}." ++ name ++ ".weight", .{i}), shape, k >= 7);
                if (k < 3) try weight(device, try std.fmt.bufPrint(&buf, "model.layers.{d}." ++ name ++ ".bias", .{i}), &.{n}, false);
            }
        }
    }
}

fn forward(cb: *const Backend, model: Model, ids: []const i64) ![]f32 {
    const mask: [max_len]i64 = @splat(1);
    return switch (model) {
        .bert => @import("architectures/bert.zig").forward(cb, a, .{ .vocab_size = vocab, .hidden_size = width, .intermediate_size = inner, .num_hidden_layers = layers, .num_attention_heads = 6, .max_position_embeddings = max_len, .hidden_act = .gelu_tanh }, ids, mask[0..ids.len], null, 1, ids.len),
        .qwen2 => @import("architectures/qwen2.zig").forward(cb, a, .{ .vocab_size = vocab, .hidden_size = width, .intermediate_size = inner, .num_hidden_layers = layers, .num_attention_heads = 6, .num_kv_heads = 2, .head_dim = 64, .max_position_embeddings = max_len }, ids, mask[0..ids.len], 1, ids.len),
    };
}

fn run(model: Model) !void {
    // In the extended run each input appears equally often first and
    // second in both modes. Preserve the short cross-revision digest.
    const long = @import("antfly_platform").env.getenvBoolDefault("ANTFLY_PLAN_TAIL_BENCH", false);
    const warm: usize = if (long) 20 else 5;
    const count: usize = if (long) 400 else 51;
    const p95 = (count * 95 + 99) / 100 - 1;
    const p99 = (count * 99 + 99) / 100 - 1;
    const device = try Cuda.create(a);
    const eager = device.computeBackend();
    defer eager.deinit();
    try load(device, model);
    for ([_]usize{ 16, max_len }) |len| {
        var ids: [2][max_len]i64 = undefined;
        var refs: [2][]f32 = undefined;
        for (&ids, 0..) |*row, k| {
            for (row, 0..) |*value, i| value.* = @intCast((i * 7 + k) % vocab);
            refs[k] = try forward(&eager, model, row[0..len]);
        }
        defer for (refs) |values| a.free(values);
        if (std.mem.eql(f32, refs[0], refs[1])) return error.InsensitiveInput;
        var opts = plan.optionsFor(&eager);
        // Isolate the segment executor from driver graph capture.
        opts.frames = false;
        const scheduled = try plan.PlanCompute.create(a, eager, opts);
        defer scheduled.destroy();
        const cb = scheduled.backend();
        var first: u64 = 0;
        var samples: [2][400]u64 = undefined;
        var max_err: f32 = 0;
        var digest = std.hash.Wyhash.init(0);
        for (0..warm + count) |i| {
            for (0..2) |j| {
                const m = ((if (long) i / 2 else i) + j) % 2;
                const k = i % 2;
                const start = clock();
                if (m == 1) scheduled.begin(len);
                const out = try forward(if (m == 1) &cb else &eager, model, ids[k][0..len]);
                defer a.free(out);
                if (m == 1) try scheduled.end();
                const elapsed = clock() - start;
                if (i == 0 and m == 1) first = elapsed;
                if (i >= warm) samples[m][i - warm] = elapsed;
                if (m == 1) digest.update(std.mem.sliceAsBytes(out));
                if (out.len != len * width or out.len != refs[k].len) return error.InvalidOutputShape;
                for (out, refs[k]) |x, y| {
                    if (!std.math.isFinite(x) or !std.math.isFinite(y)) return error.NonFinite;
                    max_err = @max(max_err, @abs(x - y));
                }
            }
        }
        if (max_err > 1e-4) return error.ParityFailure;
        var paired: [400]i64 = undefined;
        if (long) {
            for (0..count) |i| paired[i] = @as(i64, @intCast(samples[1][i])) - @as(i64, @intCast(samples[0][i]));
            std.mem.sort(i64, &paired, {}, std.sort.asc(i64));
        }
        for (&samples) |*rows| std.mem.sort(u64, rows[0..count], {}, std.sort.asc(u64));
        const st = scheduled.stats;
        std.debug.print("{s} len={d} first_ns={d} eager_ns={d} plan_ns={d} p95_ns={d} error={e} hash={x} guided={d} segments={d} nodes={d}", .{ @tagName(model), len, first, samples[0][(count - 1) / 2], samples[1][(count - 1) / 2], samples[1][p95], max_err, std.hash.Wyhash.hash(0, std.mem.sliceAsBytes(refs[0])), st.guided_forwards, st.segments, st.nodes });
        if (long) std.debug.print(" samples={d} eager_p95_ns={d} eager_p99_ns={d} plan_p99_ns={d} paired_p50_ns={d} paired_p95_ns={d}", .{ count, samples[0][p95], samples[0][p99], samples[1][p99], paired[(count - 1) / 2], paired[p95] });
        std.debug.print(" peak={d} output={x}", .{ device.ctx.device_allocations.snapshot().peak, digest.final() });
        if (@hasField(@TypeOf(st), "ir_reuses")) std.debug.print(" compiled={d} reused={d} tensor={d} opaque={d}", .{ st.ir_compilations, st.ir_reuses, st.ir_tensor_calls, st.ir_backend_calls });
        if (@hasField(@TypeOf(st), "ir_group_calls")) std.debug.print(" groups={d}", .{st.ir_group_calls});
        std.debug.print("\n", .{});
        if (@import("antfly_platform").env.getenvBoolDefault("ANTFLY_PLAN_LISTING", false)) {
            scheduled.options.capture_listing = true;
            scheduled.begin(len);
            const out = try forward(&cb, model, ids[0][0..len]);
            defer a.free(out);
            try scheduled.end();
            std.debug.print("{s}", .{scheduled.listing()});
            const opaque_calls = try scheduled.opaqueCalls(a);
            defer a.free(opaque_calls);
            for (opaque_calls) |entry| std.debug.print("opaque dispatch op={s} calls={d}\n", .{ @tagName(entry.op), entry.calls });
        }
    }
}

// Exercise the synchronous cache boundary without timing allocation of KV,
// input upload or graph construction on the first invocation. Zero keys
// give uniform attention. Only the last V row contributes, so a stale read,
// missed suffix replacement or unintended donor write changes the answer.
fn decode(dtype: @import("runtime/kv/pool.zig").KvDType, n: usize) !void {
    const Buffer = @import("ops/cuda/buffer.zig").DeviceBuffer;
    const dim = 64;
    const device = try Cuda.create(a);
    const eager = device.computeBackend();
    defer eager.deinit();
    var storage = try @import("runtime/kv/storage_runtime.zig").KvStorageRuntime.init(a, .{ .backend = .cuda, .dtype = dtype, .page_size_tokens = 16, .num_layers_packed = 1, .num_kv_heads = 1, .head_dim = dim });
    defer storage.deinit();
    try eager.provisionKvDeviceWriteHook(&storage);
    var manager = @import("runtime/kv/manager.zig").KvManager.init(a);
    defer manager.deinit();
    const pool = try manager.addPool(storage.storage.config);
    const seq = try manager.attachSequence(pool);
    if (seq != try storage.attachSequence(pool)) return error.InvalidSequence;
    try manager.appendTokens(seq, @intCast(n));
    try storage.appendTokens(seq, @intCast(n));
    if (dtype == .f16) try storage.reserveDeviceTokenCapacity(seq, n + 16, n + 32);
    const zeros = try a.alloc(f32, n * dim);
    defer a.free(zeros);
    @memset(zeros, 0);
    var seed = try Buffer.alloc(&device.ctx, zeros.len * 4);
    defer seed.free(&device.ctx);
    try seed.copyFromHost(&device.ctx, std.mem.sliceAsBytes(zeros));
    try storage.writeLayerKvSuffixDevice(.{ .sequence_id = seq, .layer_index = 0, .total_token_count = n, .suffix_token_count = n, .position_offset = 0, .num_kv_heads = 1, .head_dim = dim }, .{ .handle = @ptrFromInt(seed.ptr), .byte_offset = 0, .byte_len = zeros.len * 4 }, .{ .handle = @ptrFromInt(seed.ptr), .byte_offset = 0, .byte_len = zeros.len * 4 });
    const table = manager.blockTable(seq).?;
    var ctx = @import("ops/ops.zig").AttentionContext{ .mode = .paged_decode, .total_sequence_len = n, .query_sequence_len = 1, .kv_sequence_len = n, .kv_cache = .{ .sequence_id = seq, .pool_id = pool, .logical_block_count = table.len(), .tail_tokens = table.tail_tokens, .logical_blocks = table.blocks.items, .kv_storage = &storage }, .kv_manager = &manager, .kv_storage = &storage };
    const scheduled = try plan.PlanCompute.create(a, eager, .{ .frames = false });
    defer scheduled.destroy();
    const cb = scheduled.backend();
    const q = try eager.fromFloat32Shape(zeros[0 .. 2 * dim], &.{ 1, 2 * dim });
    defer eager.free(q);
    const k = try eager.fromFloat32Shape(zeros[0..dim], &.{ 1, dim });
    defer eager.free(k);
    const pq = try scheduled.adopt(q);
    defer cb.free(pq);
    const pk = try scheduled.adopt(k);
    defer cb.free(pk);
    const value: [dim]f32 = @splat(1.0007);
    const neg: [dim]f32 = @splat(-1.0007);
    const pos_v = try eager.fromFloat32Shape(&value, &.{ 1, dim });
    defer eager.free(pos_v);
    const neg_v = try eager.fromFloat32Shape(&neg, &.{ 1, dim });
    defer eager.free(neg_v);
    const v = [_]@TypeOf(q){ pos_v, neg_v };
    const pos = try scheduled.adopt(pos_v);
    defer cb.free(pos);
    const negated = try scheduled.adopt(neg_v);
    defer cb.free(negated);
    const pv = [_]@TypeOf(q){ pos, negated };
    try device.ctx.synchronize();
    const warm = 5;
    const count = 101;
    var samples: [2][2][count]u64 = undefined;
    const rounded: f32 = if (dtype == .f16) @as(f16, @floatCast(value[0])) else value[0];
    var max_err: f32 = 0;
    for (0..warm + count) |i| {
        for (0..2) |j| {
            const mode = (i + j) % 2;
            const backend = if (mode == 1) &cb else &eager;
            // Change sign on every write, including between the two modes.
            const expected = (if (j == 0) rounded else -rounded) / @as(f32, @floatFromInt(n));
            for (0..2) |read| {
                ctx.skip_kv_write = read == 1;
                const writes = device.stats.device_kv_writes;
                const which = (j + read) % 2;
                const start = clock();
                if (mode == 1) scheduled.begin(n);
                const out = try backend.gqaPagedAttention(if (mode == 1) pq else q, if (mode == 1) pk else k, if (mode == 1) pv[which] else v[which], null, ctx, 1, 2, 1, dim);
                defer backend.free(out);
                const values = try backend.toFloat32(out, a);
                defer a.free(values);
                if (mode == 1) try scheduled.end();
                const elapsed = clock() - start;
                if (i >= warm) samples[read][mode][i - warm] = elapsed;
                if (device.stats.device_kv_writes != writes + 1 - read or values.len != 2 * dim) return error.InvalidCacheEffect;
                for (values) |x| {
                    if (!std.math.isFinite(x)) return error.NonFinite;
                    max_err = @max(max_err, @abs(x - expected));
                }
            }
        }
    }
    const st = scheduled.stats;
    if (max_err > 1e-5 / @as(f32, @floatFromInt(n))) return error.ParityFailure;
    if (device.stats.paged_attention_host_fallbacks != 0 or st.ir_tensor_calls != 2 * (warm + count) or st.ir_reuses + 1 != st.ir_tensor_calls or st.ir_backend_calls != 0) return error.InvalidDispatch;
    for (&samples, 0..) |*pair, read| {
        for (pair) |*rows| std.mem.sort(u64, rows, {}, std.sort.asc(u64));
        std.debug.print("decode {s} len={d} {s} eager_ns={d} plan_ns={d} eager_p95_ns={d} plan_p95_ns={d} max_err={e} reused={d}\n", .{ @tagName(dtype), n, if (read == 1) "read" else "write", pair[0][50], pair[1][50], pair[0][95], pair[1][95], max_err, st.ir_reuses });
    }
}

pub fn main() !void {
    if (@import("antfly_platform").env.getenvBoolDefault("ANTFLY_PLAN_DECODE_BENCH", false)) {
        inline for (.{ .f16, .f32 }) |dtype| for ([_]usize{ 129, 1025 }) |n| try decode(dtype, n);
        return;
    }
    try run(.bert);
    try run(.qwen2);
}
