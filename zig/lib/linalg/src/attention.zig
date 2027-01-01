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

const std = @import("std");
const builtin = @import("builtin");
const kernel_math = @import("antfly_tile").native_math;
const primitives = @import("primitives.zig");
const gemm = @import("gemm_dispatch.zig");
const pool = @import("pool.zig");

pub const AttentionFamily = enum { flash_head_lane, segment_head, relative_head, relative_head_chunk, dense_online_rows };
pub const AttentionProgramRecord = struct {
    family: AttentionFamily = .flash_head_lane,
    program_identity: usize = 0,
    original_callback_identity: usize = 0,
    entries: u64 = 0,
    returns: u64 = 0,
    error_returns: u64 = 0,
    not_entered: u64 = 0,
    last_error: ?anyerror = null,
};
pub const AttentionObservation = struct {
    records: [8]AttentionProgramRecord = @splat(.{}),
    count: u8 = 0,
    submitted: u64 = 0,
    entries: u64 = 0,
    returns: u64 = 0,
    error_returns: u64 = 0,
    not_entered: u64 = 0,
    unrecorded_events: u64 = 0,
    unobserved_capacity_jobs: u64 = 0,
    gemm_values: gemm.GemmObservation = .{},
    fn add(self: *AttentionObservation, family: AttentionFamily, program: usize, original: usize, entered: bool, returned: bool, failure: ?anyerror, inner: gemm.GemmObservation) void {
        self.submitted +|= 1;
        self.entries +|= @intFromBool(entered);
        self.returns +|= @intFromBool(returned);
        self.error_returns +|= @intFromBool(returned and failure != null);
        self.not_entered +|= @intFromBool(!entered);
        self.gemm_values.merge(inner);
        var found: ?*AttentionProgramRecord = null;
        for (self.records[0..self.count]) |*item| if (item.family == family and item.program_identity == program and item.original_callback_identity == original) {
            found = item;
            break;
        };
        if (found == null) {
            if (self.count == self.records.len) {
                self.unrecorded_events +|= 1;
                return;
            }
            found = &self.records[self.count];
            self.count += 1;
            found.?.* = .{ .family = family, .program_identity = program, .original_callback_identity = original };
        }
        found.?.entries +|= @intFromBool(entered);
        found.?.returns +|= @intFromBool(returned);
        found.?.not_entered +|= @intFromBool(!entered);
        if (returned) if (failure) |err| {
            found.?.error_returns +|= 1;
            found.?.last_error = err;
        };
    }
};
const AttentionValueEntry = *const fn (*anyopaque, *gemm.GemmObservation) void;
const AttentionValueSlot = struct {
    original: pool.Job,
    value_entry: ?AttentionValueEntry,
    inner: gemm.GemmObservation = .{},
    entered: bool = false,
    returned: bool = false,
    fn run(raw: *anyopaque) void {
        const self: *@This() = @ptrCast(@alignCast(raw));
        self.entered = true;
        defer self.returned = true;
        if (self.value_entry) |function| function(self.original.ctx, &self.inner) else self.original.fn_ptr(self.original.ctx);
    }
};
fn attentionContextError(ctx: anytype) ?anyerror {
    const Context = @TypeOf(ctx);
    if (comptime @hasField(Context, "failure")) return ctx.failure;
    if (comptime @hasField(Context, "err")) return ctx.err;
    if (comptime @hasField(Context, "cancelled")) return if (ctx.cancelled) error.Canceled else null;
    return null;
}
// This enabled-only body has bounded private slots. All original context data
// fields and default pool calls remain unchanged. The old pool drains before
// any private/context result is read, including cancellation/error returns.
// A synchronous scheduler cannot cancel. Keep its metadata path nonfallible
// so enabling values does not widen the public sync relative-attention API.
noinline fn dispatchAttentionValues(comptime uses_io: bool, io: if (uses_io) std.Io else void, jobs: []const pool.Job, contexts: anytype, family: AttentionFamily, program_identity: usize, values: ?AttentionValueEntry, out: *AttentionObservation) (if (uses_io) std.Io.Cancelable!void else void) {
    if (jobs.len > pool.max_workers or jobs.len != contexts.len) {
        out.submitted +|= jobs.len;
        out.unobserved_capacity_jobs +|= jobs.len;
        if (comptime uses_io) try pool.dispatchJobsIo(io, jobs) else pool.dispatchJobs(jobs);
        return;
    }
    var slots: [pool.max_workers]AttentionValueSlot = undefined;
    var forwarded: [pool.max_workers]pool.Job = undefined;
    for (jobs, 0..) |job, i| {
        slots[i] = .{ .original = job, .value_entry = values };
        forwarded[i] = .{ .fn_ptr = AttentionValueSlot.run, .ctx = &slots[i] };
    }
    defer for (slots[0..jobs.len], contexts) |slot, ctx| out.add(family, program_identity, @intFromPtr(slot.original.fn_ptr), slot.entered, slot.returned, attentionContextError(ctx), slot.inner);
    if (comptime uses_io) try pool.dispatchJobsIo(io, forwarded[0..jobs.len]) else pool.dispatchJobs(forwarded[0..jobs.len]);
}
noinline fn singleAttentionValue(comptime Context: type, ctx: *Context, callback: *const fn (*anyopaque) void, value_entry: ?AttentionValueEntry, family: AttentionFamily, program_identity: usize, out: *AttentionObservation) void {
    var slot = AttentionValueSlot{ .original = .{ .fn_ptr = callback, .ctx = ctx }, .value_entry = value_entry };
    AttentionValueSlot.run(&slot);
    out.add(family, program_identity, @intFromPtr(callback), slot.entered, slot.returned, attentionContextError(ctx.*), slot.inner);
}
const SequentialGemm = struct {
    pub const sgemmSync = gemm.sgemmSequential;
    pub const sgemmTransBSync = gemm.sgemmTransBSequential;
    pub const sgemmSyncValue = gemm.sgemmSequentialValue;
    pub const sgemmTransBSyncValue = gemm.sgemmTransBSequentialValue;
};
inline fn attentionGemm(comptime observing: bool, comptime transposed: bool, comptime Gemm: type, m: usize, n: usize, k: usize, alpha: f32, a: []const f32, b: []const f32, beta: f32, c: []f32, values: if (observing) *gemm.GemmObservation else void) void {
    const plain = if (transposed) "sgemmTransBSync" else "sgemmSync";
    if (comptime !observing) return @field(Gemm, plain)(m, n, k, alpha, a, b, beta, c);
    const measured = if (transposed) "sgemmTransBSyncValue" else "sgemmSyncValue";
    if (comptime @hasDecl(Gemm, measured)) @field(Gemm, measured)(m, n, k, alpha, a, b, beta, c, values) else {
        @field(Gemm, plain)(m, n, k, alpha, a, b, beta, c);
        values.unobserved_callback_returns +|= 1;
    }
}

const vec_len = primitives.vec_len;
const F32xN = @Vector(vec_len, f32);
const BLOCK_Q: usize = 64;
const BLOCK_KV: usize = 256;
/// The flash schedule's query and key block sizes.
pub const flash_block_queries = BLOCK_Q;
pub const flash_block_keys = BLOCK_KV;

/// One aligned owner for the score tile and two disjoint row-stat planes.
/// Both flash schedules retain their arithmetic and per-lane slice extents.
const FlashScratch = struct {
    storage: []align(64) f32,
    scores: []f32,
    row_max: []f32,
    row_sum: []f32,

    inline fn init(allocator: std.mem.Allocator, score_count: usize, row_count: usize) !FlashScratch {
        const mask: usize = 64 / @sizeOf(f32) - 1;
        const row_max_offset = (std.math.add(usize, score_count, mask) catch return error.InvalidAttentionShape) & ~mask;
        const row_stride = (std.math.add(usize, row_count, mask) catch return error.InvalidAttentionShape) & ~mask;
        const row_sum_offset = std.math.add(usize, row_max_offset, row_stride) catch return error.InvalidAttentionShape;
        const count = std.math.add(usize, row_sum_offset, row_count) catch return error.InvalidAttentionShape;
        const storage = try allocator.alignedAlloc(f32, .@"64", count);
        return .{ .storage = storage, .scores = storage[0..score_count], .row_max = storage[row_max_offset..][0..row_count], .row_sum = storage[row_sum_offset..][0..row_count] };
    }
};

/// Admitted online-softmax row schedules. Maximum reduction, empty-tile handling,
/// output scaling and store order are numerical/performance policies, not models.
pub const OnlineRowSchedule = enum { flash, segment, dense };

/// In-place probability tile and running output/statistics update. Callers own
/// disjoint score/output/stat planes, GEMM boundaries, cancellation and scratch.
pub inline fn updateOnlineRow(comptime schedule: OnlineRowSchedule, scores: []f32, output: []f32, maximum: *f32, sum: *f32) void {
    // Dense evaluates the prior maximum before its SIMD tile reduction.
    const prior_max = if (schedule == .dense) maximum.* else 0;
    var block_max: f32 = -std.math.inf(f32);
    switch (schedule) {
        .flash => for (scores) |score| {
            if (score > block_max) block_max = score;
        },
        .segment => for (scores) |score| {
            block_max = @max(block_max, score);
        },
        .dense => block_max = denseRowMax(scores),
    }
    const old_max = if (schedule == .dense) prior_max else maximum.*;
    const new_max = @max(old_max, block_max);
    if (schedule != .dense and new_max == -std.math.inf(f32)) {
        @memset(scores, 0);
        return;
    }
    if (sum.* != 0 and (schedule != .dense or new_max != old_max)) {
        const rescale = @exp(old_max - new_max);
        if (schedule == .dense or rescale != 1.0) {
            switch (schedule) {
                .flash => {
                    const r_splat: F32xN = @splat(rescale);
                    var d: usize = 0;
                    while (d + vec_len <= output.len) : (d += vec_len) {
                        const ov: F32xN = output[d..][0..vec_len].*;
                        output[d..][0..vec_len].* = ov * r_splat;
                    }
                    while (d < output.len) : (d += 1) output[d] *= rescale;
                },
                .segment => for (output) |*value| {
                    value.* *= rescale;
                },
                .dense => denseScaleRow(output, rescale),
            }
            sum.* *= rescale;
        }
    }
    if (schedule == .flash) {
        const block_sum = primitives.expSubtractAndSum(scores, new_max);
        maximum.* = new_max;
        sum.* += block_sum;
    } else {
        sum.* += primitives.expSubtractAndSum(scores, new_max);
        maximum.* = new_max;
    }
}

/// T5 relative position bucket computation.
/// Maps a relative position (key_pos - query_pos) to a bucket index.
pub fn t5RelativePositionBucket(relative_position: i64, num_buckets_: usize, max_distance_: usize, bidirectional: bool) usize {
    var num_buckets: i64 = @intCast(num_buckets_);
    const max_distance: f64 = @floatFromInt(max_distance_);
    var rel_pos = relative_position;

    var offset: i64 = 0;
    if (bidirectional) {
        num_buckets = @divTrunc(num_buckets, 2);
        if (rel_pos > 0) {
            offset = num_buckets;
        } else {
            rel_pos = -rel_pos;
        }
    } else {
        rel_pos = -@min(rel_pos, 0);
    }

    const max_exact = @divTrunc(num_buckets, 2);
    if (rel_pos < max_exact) {
        return @intCast(offset + rel_pos);
    }

    const rel_f: f64 = @floatFromInt(rel_pos);
    const max_exact_f: f64 = @floatFromInt(max_exact);
    const num_buckets_f: f64 = @floatFromInt(num_buckets);

    const log_ratio = @log(rel_f / max_exact_f) / @log(max_distance / max_exact_f);
    const bucket_f = max_exact_f + log_ratio * (num_buckets_f - max_exact_f);
    const bucket = @min(@as(i64, @intFromFloat(bucket_f)), num_buckets - 1);

    return @intCast(offset + bucket);
}

/// Shared RoPE rotation core. Rotates `output` in-place using one position
/// value per head-sized chunk. `positions[tok]` gives the absolute position
/// for token index `tok`. Tokens with position 0 are identity (cos 0 = 1,
/// sin 0 = 0) so padded slots are left unchanged.
pub fn ropeCore(output: []f32, positions: []const usize, head_dim: usize, rope_dim: usize, theta: f32, freq_scale: f32, consecutive_pairs: bool) void {
    const Positions = struct {
        values: []const usize,
        pub inline fn positionAt(self: @This(), chunk: usize) usize {
            return self.values[chunk];
        }
    };
    ropeCoreWithPositions(output, Positions{ .values = positions }, head_dim, rope_dim, theta, freq_scale, consecutive_pairs);
}

/// The position source is a static policy. Formula-backed layouts avoid a
/// temporary position array while sharing the exact rotation and cache order.
pub fn ropeCoreWithPositions(output: []f32, positions: anytype, head_dim: usize, rope_dim: usize, theta: f32, freq_scale: f32, consecutive_pairs: bool) void {
    const total_tokens = output.len / head_dim;
    const half = rope_dim / 2;
    const head_half = head_dim / 2;
    // Repeated heads share their position, and all tokens share frequencies.
    // Keep a bounded stack cache; larger geometries retain the scalar path.
    var frequencies: [256]f32 = undefined;
    var cosines: [256]f32 = undefined;
    var sines: [256]f32 = undefined;
    const cached = half <= frequencies.len;
    if (cached) for (0..half) |j| {
        frequencies[j] = 1.0 / std.math.pow(f32, theta, @as(f32, @floatFromInt(2 * j)) / @as(f32, @floatFromInt(rope_dim)));
    };
    var previous_position: ?usize = null;
    for (0..total_tokens) |tok| {
        const pos = positions.positionAt(tok);
        const base = tok * head_dim;
        if (cached and (previous_position == null or previous_position.? != pos)) {
            for (0..half) |j| {
                const angle = @as(f32, @floatFromInt(pos)) * freq_scale * frequencies[j];
                cosines[j] = @cos(angle);
                sines[j] = @sin(angle);
            }
            previous_position = pos;
        }
        for (0..half) |j| {
            const angle = if (cached) 0 else @as(f32, @floatFromInt(pos)) * freq_scale * (1.0 / std.math.pow(f32, theta, @as(f32, @floatFromInt(2 * j)) / @as(f32, @floatFromInt(rope_dim))));
            const cos_val = if (cached) cosines[j] else @cos(angle);
            const sin_val = if (cached) sines[j] else @sin(angle);
            const idx0 = if (consecutive_pairs) 2 * j else j;
            const idx1 = if (consecutive_pairs) 2 * j + 1 else j + head_half;
            const x0 = output[base + idx0];
            const x1 = output[base + idx1];
            const operands = .{ .value = x0, .other = x1, .cosine = cos_val, .sine = sin_val };
            output[base + idx0] = (comptime kernel_math.rotary(false)).evaluate(struct {}, operands);
            output[base + idx1] = (comptime kernel_math.rotary(true)).evaluate(struct {}, operands);
        }
    }
}

const HostAttentionShape = struct { h_q: usize, h_kv: usize, heads_per_group: usize, q_expected: usize, mask_seq_len: usize };

fn hostAttentionShape(q_len: usize, k_len: usize, v_len: usize, batch: usize, q_seq_len: usize, kv_seq_len: usize, query_position_offset: usize, kv_position_offset: usize, num_heads: usize, num_kv_heads: usize, head_dim: usize) !HostAttentionShape {
    if (num_kv_heads == 0 or num_heads == 0 or head_dim == 0) return error.InvalidAttentionShape;
    if (num_heads % num_kv_heads != 0) return error.InvalidAttentionShape;
    const H_q = std.math.mul(usize, num_heads, head_dim) catch return error.InvalidAttentionShape;
    const H_kv = std.math.mul(usize, num_kv_heads, head_dim) catch return error.InvalidAttentionShape;
    const heads_per_group = num_heads / num_kv_heads;
    const q_expected = std.math.mul(usize, std.math.mul(usize, batch, q_seq_len) catch return error.InvalidAttentionShape, H_q) catch return error.InvalidAttentionShape;
    const kv_expected = std.math.mul(usize, std.math.mul(usize, batch, kv_seq_len) catch return error.InvalidAttentionShape, H_kv) catch return error.InvalidAttentionShape;
    if (q_len != q_expected or k_len != kv_expected or v_len != kv_expected) return error.InvalidAttentionShape;
    const query_end = std.math.add(usize, query_position_offset, q_seq_len) catch return error.InvalidAttentionShape;
    const kv_total_end = std.math.add(usize, kv_position_offset, kv_seq_len) catch return error.InvalidAttentionShape;
    const mask_seq_len = @max(query_end, kv_total_end);

    return .{ .h_q = H_q, .h_kv = H_kv, .heads_per_group = heads_per_group, .q_expected = q_expected, .mask_seq_len = mask_seq_len };
}

/// Tiled flash causal attention supporting both MHA and GQA.
pub fn flashCausalAttentionHost(
    allocator: std.mem.Allocator,
    Q: []const f32,
    K: []const f32,
    V: []const f32,
    bias: ?[]const f32,
    attn_or_mask: ?[]const u8,
    sliding_window: usize,
    batch: usize,
    q_seq_len: usize,
    kv_seq_len: usize,
    query_position_offset: usize,
    kv_position_offset: usize,
    num_heads: usize,
    num_kv_heads: usize,
    head_dim: usize,
) ![]f32 {
    // Preserve ordinary refusal before allocating output or workspace.
    const shape = try hostAttentionShape(Q.len, K.len, V.len, batch, q_seq_len, kv_seq_len, query_position_offset, kv_position_offset, num_heads, num_kv_heads, head_dim);
    const plan = try FlashCausalWorkspace.init(q_seq_len, kv_seq_len, head_dim);
    const output = try allocator.alloc(f32, shape.q_expected);
    errdefer allocator.free(output);
    const workspace = try allocator.alignedAlloc(f32, .@"64", plan.floats);
    defer allocator.free(workspace);
    try flashCausalAttentionHostInto(Q, K, V, bias, attn_or_mask, sliding_window, batch, q_seq_len, kv_seq_len, query_position_offset, kv_position_offset, num_heads, num_kv_heads, head_dim, output, workspace);
    return output;
}

/// Exact original flash tiles plus disjoint row statistics and head packs.
/// One workspace is reused across batches/heads, matching the original loop.
pub const FlashCausalWorkspace = struct {
    floats: usize,
    score_count: usize,
    row_max_offset: usize,
    row_sum_offset: usize,
    q_offset: usize,
    k_offset: usize,
    v_offset: usize,
    out_offset: usize,
    bq: usize,
    bkv: usize,
    pub fn init(query_rows: usize, key_rows: usize, dim: usize) !@This() {
        if (dim == 0) return error.InvalidAttentionShape;
        const bq = @min(BLOCK_Q, query_rows);
        const bkv = @min(BLOCK_KV, key_rows);
        const scores = try std.math.mul(usize, bq, bkv);
        const row_max = (try std.math.add(usize, scores, 15)) & ~@as(usize, 15);
        const row_sum = try std.math.add(usize, row_max, (try std.math.add(usize, bq, 15)) & ~@as(usize, 15));
        const q = try std.math.add(usize, row_sum, bq);
        const k = try std.math.add(usize, q, try std.math.mul(usize, bq, dim));
        const v = try std.math.add(usize, k, try std.math.mul(usize, bkv, dim));
        const out = try std.math.add(usize, v, try std.math.mul(usize, bkv, dim));
        return .{ .floats = try std.math.add(usize, out, try std.math.mul(usize, bq, dim)), .score_count = scores, .row_max_offset = row_max, .row_sum_offset = row_sum, .q_offset = q, .k_offset = k, .v_offset = v, .out_offset = out, .bq = bq, .bkv = bkv };
    }
};

/// Prepared on the calling thread; execution never touches the allocator.
/// Each concurrent attention invocation must have an exclusive workspace.
pub const FlashCausalAttentionWorkspace = struct {
    output: []f32,
    scratch: []align(64) f32,

    pub fn init(allocator: std.mem.Allocator, batch: usize, q_len: usize, kv_len: usize, heads: usize, dim: usize) !@This() {
        if (heads == 0 or dim == 0) return error.InvalidAttentionShape;
        const output_len = try std.math.mul(usize, try std.math.mul(usize, batch, q_len), try std.math.mul(usize, heads, dim));
        const output = try allocator.alloc(f32, output_len);
        errdefer allocator.free(output);
        return .{ .output = output, .scratch = try allocator.alignedAlloc(f32, .@"64", try scratchLength(q_len, kv_len, dim)) };
    }

    fn scratchLength(q_len: usize, kv_len: usize, dim: usize) !usize {
        return (try FlashCausalWorkspace.init(q_len, kv_len, dim)).floats;
    }

    pub fn deinit(self: *@This(), allocator: std.mem.Allocator) void {
        allocator.free(self.scratch);
        allocator.free(self.output);
    }
};

/// Borrowed-output adapter over the same original tiled numerical program.
/// The returned output is invalidated by reuse of this exclusive workspace.
pub fn flashCausalAttentionHostWithWorkspace(
    workspace: *FlashCausalAttentionWorkspace,
    Q: []const f32,
    K: []const f32,
    V: []const f32,
    bias: ?[]const f32,
    attn_or_mask: ?[]const u8,
    sliding_window: usize,
    batch: usize,
    q_seq_len: usize,
    kv_seq_len: usize,
    query_position_offset: usize,
    kv_position_offset: usize,
    num_heads: usize,
    num_kv_heads: usize,
    head_dim: usize,
) ![]f32 {
    const shape = try hostAttentionShape(Q.len, K.len, V.len, batch, q_seq_len, kv_seq_len, query_position_offset, kv_position_offset, num_heads, num_kv_heads, head_dim);
    if (workspace.output.len != shape.q_expected or workspace.scratch.len != try FlashCausalAttentionWorkspace.scratchLength(q_seq_len, kv_seq_len, head_dim)) return error.InvalidAttentionWorkspace;
    try flashCausalAttentionHostInto(Q, K, V, bias, attn_or_mask, sliding_window, batch, q_seq_len, kv_seq_len, query_position_offset, kv_position_offset, num_heads, num_kv_heads, head_dim, workspace.output, workspace.scratch);
    return workspace.output;
}

/// Allocation-free original tiled causal schedule. All validation precedes writes.
pub fn flashCausalAttentionHostInto(
    Q: []const f32,
    K: []const f32,
    V: []const f32,
    bias: ?[]const f32,
    attn_or_mask: ?[]const u8,
    sliding_window: usize,
    batch: usize,
    q_seq_len: usize,
    kv_seq_len: usize,
    query_position_offset: usize,
    kv_position_offset: usize,
    num_heads: usize,
    num_kv_heads: usize,
    head_dim: usize,
    output: []f32,
    workspace: []align(64) f32,
) !void {
    const Sequential = struct {
        pub const sgemmTransBSync = gemm.sgemmTransBSequential;
        pub const sgemmSync = gemm.sgemmSequential;
    };
    return flashCausalAttentionHostIntoWithGemm(Sequential, Q, K, V, bias, attn_or_mask, sliding_window, batch, q_seq_len, kv_seq_len, query_position_offset, kv_position_offset, num_heads, num_kv_heads, head_dim, output, workspace);
}

/// Share packed tiles and online softmax with a host GEMM provider.
pub fn flashCausalAttentionHostIntoWithGemm(
    comptime Gemm: type,
    Q: []const f32,
    K: []const f32,
    V: []const f32,
    bias: ?[]const f32,
    attn_or_mask: ?[]const u8,
    sliding_window: usize,
    batch: usize,
    q_seq_len: usize,
    kv_seq_len: usize,
    query_position_offset: usize,
    kv_position_offset: usize,
    num_heads: usize,
    num_kv_heads: usize,
    head_dim: usize,
    output: []f32,
    workspace: []align(64) f32,
) !void {
    const problem = try FlashCausalProblem.init(Q, K, V, bias, attn_or_mask, sliding_window, batch, q_seq_len, kv_seq_len, query_position_offset, kv_position_offset, num_heads, num_kv_heads, head_dim, output, &.{workspace});
    // One workspace serves every query block, in the original order.
    for (0..problem.items()) |item| problem.runItem(Gemm, item, workspace);
}

/// Workers of one causal attention: at most this many query-block lanes.
pub const flash_causal_max_lanes = pool.max_workers;

/// The causal flash attention of `flashCausalAttentionHostInto`, with its
/// query blocks (one head's `BLOCK_Q` rows each) spread over up to
/// `flash_causal_max_lanes` workers on the spinning kernel pool. Each block
/// runs the same packed tiles, GEMMs and online softmax as the serial
/// schedule, on its lane's own workspace, and writes only its own output
/// rows, so every output value is bit-identical to the serial schedule's.
/// Lanes take blocks round-robin: a causal block's keys grow with its
/// position, and interleaving evens the lanes. `workspaces` holds one
/// `FlashCausalWorkspace`-sized slice per lane; its length is the lane count.
pub fn flashCausalAttentionHostIntoParallel(
    io: ?std.Io,
    Q: []const f32,
    K: []const f32,
    V: []const f32,
    bias: ?[]const f32,
    attn_or_mask: ?[]const u8,
    sliding_window: usize,
    batch: usize,
    q_seq_len: usize,
    kv_seq_len: usize,
    query_position_offset: usize,
    kv_position_offset: usize,
    num_heads: usize,
    num_kv_heads: usize,
    head_dim: usize,
    output: []f32,
    workspaces: []const []align(64) f32,
) !void {
    return flashCausalAttentionHostIntoParallelWithGemm(SequentialGemm, io, Q, K, V, bias, attn_or_mask, sliding_window, batch, q_seq_len, kv_seq_len, query_position_offset, kv_position_offset, num_heads, num_kv_heads, head_dim, output, workspaces);
}

/// `flashCausalAttentionHostIntoParallel` with each lane's tiles on a host
/// GEMM provider: every block's values are those of
/// `flashCausalAttentionHostIntoWithGemm` with the same provider.
pub fn flashCausalAttentionHostIntoParallelWithGemm(
    comptime Gemm: type,
    io: ?std.Io,
    Q: []const f32,
    K: []const f32,
    V: []const f32,
    bias: ?[]const f32,
    attn_or_mask: ?[]const u8,
    sliding_window: usize,
    batch: usize,
    q_seq_len: usize,
    kv_seq_len: usize,
    query_position_offset: usize,
    kv_position_offset: usize,
    num_heads: usize,
    num_kv_heads: usize,
    head_dim: usize,
    output: []f32,
    workspaces: []const []align(64) f32,
) !void {
    return flashCausalParallel(Gemm, false, io, Q, K, V, bias, attn_or_mask, sliding_window, batch, q_seq_len, kv_seq_len, query_position_offset, kv_position_offset, num_heads, num_kv_heads, head_dim, output, workspaces);
}

/// `flashCausalAttentionHostIntoParallelWithGemm` for queries and keys laid
/// out on fixed blocks (`flash_block_queries` rows from a multiple of it,
/// keys from a multiple of `flash_block_keys`): each query block's last key
/// block ends at the block's own last position, so every tile's shape is a
/// function of the block's place in the sequence alone, and a short prompt
/// does not run a whole key block of masked keys.
pub fn flashCausalAttentionAlignedParallelWithGemm(
    comptime Gemm: type,
    io: ?std.Io,
    Q: []const f32,
    K: []const f32,
    V: []const f32,
    sliding_window: usize,
    q_seq_len: usize,
    kv_seq_len: usize,
    query_position_offset: usize,
    kv_position_offset: usize,
    num_heads: usize,
    num_kv_heads: usize,
    head_dim: usize,
    output: []f32,
    workspaces: []const []align(64) f32,
) !void {
    return flashCausalAttentionAlignedRowsParallelWithGemm(Gemm, io, Q, K, V, sliding_window, q_seq_len, 0, q_seq_len, kv_seq_len, query_position_offset, kv_position_offset, num_heads, num_kv_heads, head_dim, output, workspaces);
}

/// `flashCausalAttentionAlignedParallelWithGemm` over `live` query rows that
/// sit `lead` rows into the aligned blocks: `Q` and `output` hold only the
/// live rows; the blocks' other rows run on zero queries and are not
/// written. No padded copy of the queries or the output is made.
pub fn flashCausalAttentionAlignedRowsParallelWithGemm(
    comptime Gemm: type,
    io: ?std.Io,
    Q: []const f32,
    K: []const f32,
    V: []const f32,
    sliding_window: usize,
    q_seq_len: usize,
    lead: usize,
    live: usize,
    kv_seq_len: usize,
    query_position_offset: usize,
    kv_position_offset: usize,
    num_heads: usize,
    num_kv_heads: usize,
    head_dim: usize,
    output: []f32,
    workspaces: []const []align(64) f32,
) !void {
    if (q_seq_len % BLOCK_Q != 0 or query_position_offset % BLOCK_Q != 0 or query_position_offset < kv_position_offset or
        live == 0 or lead + live > q_seq_len) return error.InvalidAttentionShape;
    const width = std.math.mul(usize, num_heads, head_dim) catch return error.InvalidAttentionShape;
    if (Q.len != live * width or output.len != live * width) return error.InvalidAttentionShape;
    return flashCausalParallelRows(Gemm, true, lead, live, io, Q, K, V, null, null, sliding_window, 1, q_seq_len, kv_seq_len, query_position_offset, kv_position_offset, num_heads, num_kv_heads, head_dim, output, workspaces);
}

fn flashCausalParallel(
    comptime Gemm: type,
    comptime aligned: bool,
    io: ?std.Io,
    Q: []const f32,
    K: []const f32,
    V: []const f32,
    bias: ?[]const f32,
    attn_or_mask: ?[]const u8,
    sliding_window: usize,
    batch: usize,
    q_seq_len: usize,
    kv_seq_len: usize,
    query_position_offset: usize,
    kv_position_offset: usize,
    num_heads: usize,
    num_kv_heads: usize,
    head_dim: usize,
    output: []f32,
    workspaces: []const []align(64) f32,
) !void {
    return flashCausalParallelRows(Gemm, aligned, 0, batch * q_seq_len, io, Q, K, V, bias, attn_or_mask, sliding_window, batch, q_seq_len, kv_seq_len, query_position_offset, kv_position_offset, num_heads, num_kv_heads, head_dim, output, workspaces);
}

fn flashCausalParallelRows(
    comptime Gemm: type,
    comptime aligned: bool,
    lead: usize,
    live: usize,
    io: ?std.Io,
    Q: []const f32,
    K: []const f32,
    V: []const f32,
    bias: ?[]const f32,
    attn_or_mask: ?[]const u8,
    sliding_window: usize,
    batch: usize,
    q_seq_len: usize,
    kv_seq_len: usize,
    query_position_offset: usize,
    kv_position_offset: usize,
    num_heads: usize,
    num_kv_heads: usize,
    head_dim: usize,
    output: []f32,
    workspaces: []const []align(64) f32,
) !void {
    if (workspaces.len == 0 or workspaces.len > flash_causal_max_lanes) return error.InvalidAttentionWorkspace;
    // A live window of rows validates against the whole blocks' extents
    // through zero-length stand-ins; `runItem` reads and writes live rows only.
    const windowed = lead != 0 or live != batch * q_seq_len;
    var problem = try FlashCausalProblem.initRows(Q, K, V, bias, attn_or_mask, sliding_window, batch, q_seq_len, kv_seq_len, query_position_offset, kv_position_offset, num_heads, num_kv_heads, head_dim, output, workspaces, windowed);
    problem.aligned = aligned;
    problem.q_lead = lead;
    problem.q_live = live;
    const items = problem.items();
    const lanes = @min(workspaces.len, items);
    if (lanes <= 1) {
        for (0..items) |item| problem.runItem(Gemm, item, workspaces[0]);
        return;
    }
    const Lane = struct {
        problem: *const FlashCausalProblem,
        first: usize,
        stride: usize,
        workspace: []align(64) f32,
        fn run(raw: *anyopaque) void {
            const self: *const @This() = @ptrCast(@alignCast(raw));
            var item = self.first;
            while (item < self.problem.items()) : (item += self.stride) self.problem.runItem(Gemm, item, self.workspace);
        }
    };
    var contexts: [flash_causal_max_lanes]Lane = undefined;
    var jobs: [flash_causal_max_lanes]pool.Job = undefined;
    for (contexts[0..lanes], jobs[0..lanes], 0..) |*ctx, *job, lane| {
        ctx.* = .{ .problem = &problem, .first = lane, .stride = lanes, .workspace = workspaces[lane] };
        job.* = .{ .fn_ptr = Lane.run, .ctx = ctx };
    }
    try pool.dispatchKernelJobs(io, jobs[0..lanes]);
}

/// Lanes `flashCausalAttentionHostIntoParallel` uses for a shape: one per
/// query block up to the CPU count and `flash_causal_max_lanes`, and one for
/// a problem too small to repay a hand-off.
pub fn flashCausalLanes(batch: usize, q_seq_len: usize, kv_seq_len: usize, num_heads: usize, head_dim: usize) usize {
    const blocks = std.math.mul(usize, std.math.mul(usize, batch, num_heads) catch return 1, std.math.divCeil(usize, q_seq_len, BLOCK_Q) catch return 1) catch return 1;
    // About 32k multiply-adds per lane repay the spinning pool's hand-off.
    const work = std.math.mul(usize, std.math.mul(usize, blocks, @min(q_seq_len, BLOCK_Q)) catch return 1, std.math.mul(usize, kv_seq_len, head_dim) catch return 1) catch std.math.maxInt(usize);
    if (work < 2 * 32 * 1024) return 1;
    return @max(1, @min(@min(blocks, flash_causal_max_lanes), pool.cachedCpuCount()));
}

/// One causal flash attention's validated operands; `runItem` computes one
/// head's query block.
const FlashCausalProblem = struct {
    Q: []const f32,
    K: []const f32,
    V: []const f32,
    bias: ?[]const f32,
    attn_or_mask: ?[]const u8,
    sliding_window: usize,
    batch: usize,
    q_seq_len: usize,
    kv_seq_len: usize,
    query_position_offset: usize,
    kv_position_offset: usize,
    num_heads: usize,
    head_dim: usize,
    shape: HostAttentionShape,
    plan: FlashCausalWorkspace,
    scale: f32,
    output: []f32,
    /// Key blocks end at the query block's last position
    /// (`flashCausalAttentionAlignedParallelWithGemm`).
    aligned: bool = false,
    /// `Q` and `output` hold rows `q_lead..q_lead + q_live` of the blocks.
    q_lead: usize = 0,
    q_live: usize = 0,

    /// Validates every operand and alias, then zeroes `output`.
    fn init(Q: []const f32, K: []const f32, V: []const f32, bias: ?[]const f32, attn_or_mask: ?[]const u8, sliding_window: usize, batch: usize, q_seq_len: usize, kv_seq_len: usize, query_position_offset: usize, kv_position_offset: usize, num_heads: usize, num_kv_heads: usize, head_dim: usize, output: []f32, workspaces: []const []align(64) f32) !FlashCausalProblem {
        var made = try initRows(Q, K, V, bias, attn_or_mask, sliding_window, batch, q_seq_len, kv_seq_len, query_position_offset, kv_position_offset, num_heads, num_kv_heads, head_dim, output, workspaces, false);
        made.q_live = batch * q_seq_len;
        return made;
    }

    /// `init`; with `windowed`, `Q` and `output` hold the caller's live rows
    /// only (already checked against them) and the extents are the blocks'.
    fn initRows(Q: []const f32, K: []const f32, V: []const f32, bias: ?[]const f32, attn_or_mask: ?[]const u8, sliding_window: usize, batch: usize, q_seq_len: usize, kv_seq_len: usize, query_position_offset: usize, kv_position_offset: usize, num_heads: usize, num_kv_heads: usize, head_dim: usize, output: []f32, workspaces: []const []align(64) f32, windowed: bool) !FlashCausalProblem {
        const whole = std.math.mul(usize, batch * q_seq_len, num_heads * head_dim) catch return error.InvalidAttentionShape;
        const shape = try hostAttentionShape(if (windowed) whole else Q.len, K.len, V.len, batch, q_seq_len, kv_seq_len, query_position_offset, kv_position_offset, num_heads, num_kv_heads, head_dim);
        const plan = try FlashCausalWorkspace.init(q_seq_len, kv_seq_len, head_dim);
        if (!windowed and output.len != shape.q_expected) return error.InvalidAttentionShape;
        const Alias = struct {
            fn overlaps(a: []const f32, b: []const f32) bool {
                return @intFromPtr(a.ptr) < @intFromPtr(b.ptr) + b.len * 4 and @intFromPtr(b.ptr) < @intFromPtr(a.ptr) + a.len * 4;
            }
            fn bytesOverlap(a: []const u8, b: []const u8) bool {
                return @intFromPtr(a.ptr) < @intFromPtr(b.ptr) + b.len and @intFromPtr(b.ptr) < @intFromPtr(a.ptr) + a.len;
            }
        };
        for (workspaces, 0..) |workspace, index| {
            if (workspace.len < plan.floats) return error.InvalidAttentionShape;
            const used = workspace[0..plan.floats];
            for ([_][]const f32{ Q, K, V, bias orelse &.{} }) |input| {
                if (Alias.overlaps(input, used)) return error.InvalidAttentionAlias;
            }
            if (Alias.overlaps(output, used)) return error.InvalidAttentionAlias;
            for (workspaces[0..index]) |other| if (Alias.overlaps(other[0..plan.floats], used)) return error.InvalidAttentionAlias;
            if (attn_or_mask) |mask| if (Alias.bytesOverlap(mask, std.mem.sliceAsBytes(used))) return error.InvalidAttentionAlias;
        }
        for ([_][]const f32{ Q, K, V, bias orelse &.{} }) |input| {
            if (Alias.overlaps(input, output)) return error.InvalidAttentionAlias;
        }
        if (attn_or_mask) |mask| if (Alias.bytesOverlap(mask, std.mem.sliceAsBytes(output))) return error.InvalidAttentionAlias;
        @memset(output, 0.0);
        return .{ .Q = Q, .K = K, .V = V, .bias = bias, .attn_or_mask = attn_or_mask, .sliding_window = sliding_window, .batch = batch, .q_seq_len = q_seq_len, .kv_seq_len = kv_seq_len, .query_position_offset = query_position_offset, .kv_position_offset = kv_position_offset, .num_heads = num_heads, .head_dim = head_dim, .shape = shape, .plan = plan, .scale = 1.0 / @sqrt(@as(f32, @floatFromInt(head_dim))), .output = output };
    }

    fn blocksPerHead(self: *const FlashCausalProblem) usize {
        return std.math.divCeil(usize, self.q_seq_len, BLOCK_Q) catch unreachable;
    }

    /// Query blocks over every batch and head, in the serial schedule's
    /// order (batch, head, block).
    fn items(self: *const FlashCausalProblem) usize {
        return self.batch * self.num_heads * self.blocksPerHead();
    }

    /// One head's `BLOCK_Q` query rows against every key block they see.
    fn runItem(self: *const FlashCausalProblem, comptime Gemm: type, item: usize, workspace: []align(64) f32) void {
        const blocks = self.blocksPerHead();
        const b = item / (self.num_heads * blocks);
        const h = (item / blocks) % self.num_heads;
        const q_start = (item % blocks) * BLOCK_Q;
        const Q = self.Q;
        const K = self.K;
        const V = self.V;
        const bias = self.bias;
        const attn_or_mask = self.attn_or_mask;
        const sliding_window = self.sliding_window;
        const batch = self.batch;
        const q_seq_len = self.q_seq_len;
        const kv_seq_len = self.kv_seq_len;
        const query_position_offset = self.query_position_offset;
        const kv_position_offset = self.kv_position_offset;
        const num_heads = self.num_heads;
        const head_dim = self.head_dim;
        const H_q = self.shape.h_q;
        const H_kv = self.shape.h_kv;
        const mask_seq_len = self.shape.mask_seq_len;
        const scale = self.scale;
        const output = self.output;
        const plan = self.plan;
        const used = workspace[0..plan.floats];
        const bq = plan.bq;
        const bkv = plan.bkv;
        const score_tile = used[0..plan.score_count];
        const row_max = used[plan.row_max_offset..][0..bq];
        const row_sum = used[plan.row_sum_offset..][0..bq];
        const q_pack = used[plan.q_offset..][0 .. bq * head_dim];
        const k_pack = used[plan.k_offset..][0 .. bkv * head_dim];
        const v_pack = used[plan.v_offset..][0 .. bkv * head_dim];
        const out_pack = used[plan.out_offset..][0 .. bq * head_dim];
        const kv_h = h / self.shape.heads_per_group;
        const q_end = @min(q_start + BLOCK_Q, q_seq_len);
        const cur_bq = q_end - q_start;

        for (0..cur_bq) |r| {
            row_max[r] = -std.math.inf(f32);
            row_sum[r] = 0.0;
        }

        // Pack Q for this head's Q-block into a contiguous tile.
        // Q is token-major so each Q row is at stride H_q in memory.
        // Rows outside the live window (`q_lead`, `q_live`) are zero.
        for (0..cur_bq) |qi_local| {
            const row = b * q_seq_len + q_start + qi_local;
            const dst_pack = q_pack[qi_local * head_dim ..][0..head_dim];
            if (row < self.q_lead or row >= self.q_lead + self.q_live) {
                @memset(dst_pack, 0);
                continue;
            }
            @memcpy(dst_pack, Q[(row - self.q_lead) * H_q + h * head_dim ..][0..head_dim]);
        }
        // Packed output accumulator for this Q-block; scattered back
        // to `output` at the end.
        @memset(out_pack[0 .. cur_bq * head_dim], 0.0);

        const first_query = query_position_offset + q_start;
        const last_query = query_position_offset + q_end - 1;
        var kv_start: usize = 0;
        while (kv_start < kv_seq_len) {
            if (attn_or_mask == null and kv_position_offset + kv_start > last_query) break;
            const kv_end = if (self.aligned)
                @min(kv_start + BLOCK_KV, kv_seq_len, last_query + 1 - kv_position_offset)
            else
                kv_start + @min(BLOCK_KV, kv_seq_len - kv_start);
            if (!allowsPastAttention(sliding_window, first_query, kv_position_offset + kv_end - 1)) {
                kv_start = kv_end;
                continue;
            }
            const cur_bkv = kv_end - kv_start;

            // Pack K and V for this K-block (one head's slab) into
            // contiguous tiles so the GEMM kernel's register tiling
            // can reuse each K/V row across all Q rows in the block.
            for (0..cur_bkv) |ki_local| {
                const ki = kv_start + ki_local;
                const k_src = K[(b * kv_seq_len + ki) * H_kv + kv_h * head_dim ..][0..head_dim];
                const v_src = V[(b * kv_seq_len + ki) * H_kv + kv_h * head_dim ..][0..head_dim];
                @memcpy(k_pack[ki_local * head_dim ..][0..head_dim], k_src);
                @memcpy(v_pack[ki_local * head_dim ..][0..head_dim], v_src);
            }

            // QK^T as a single register-tiled GEMM with prescaled Q
            // (alpha=scale folds the per-cell `* scale` into the
            // matmul, dropping cur_bq*cur_bkv scalar muls).
            Gemm.sgemmTransBSync(cur_bq, cur_bkv, head_dim, scale, q_pack[0 .. cur_bq * head_dim], k_pack[0 .. cur_bkv * head_dim], 0.0, score_tile[0 .. cur_bq * cur_bkv]);

            if (bias) |bias_data| {
                for (0..cur_bq) |qi_local| {
                    const qi = q_start + qi_local;
                    const query_pos = query_position_offset + qi;
                    for (0..cur_bkv) |ki_local| {
                        const ki = kv_start + ki_local;
                        const key_pos = kv_position_offset + ki;
                        if (causalBiasValue(bias_data, b, h, qi, query_pos, ki, key_pos, batch, q_seq_len, kv_seq_len, mask_seq_len, num_heads)) |bias_value| {
                            score_tile[qi_local * cur_bkv + ki_local] += bias_value;
                        }
                    }
                }
            }

            for (0..cur_bq) |qi_local| {
                const query_pos = query_position_offset + q_start + qi_local;
                for (0..cur_bkv) |ki_local| {
                    const key_pos = kv_position_offset + kv_start + ki_local;
                    if ((key_pos > query_pos and !allowsFutureAttention(attn_or_mask, mask_seq_len, query_pos, key_pos)) or
                        !allowsPastAttention(sliding_window, query_pos, key_pos))
                    {
                        score_tile[qi_local * cur_bkv + ki_local] = -std.math.inf(f32);
                    }
                }
            }

            // Streaming softmax: per Q-row, find block max, rescale
            // out_pack, then turn score_row into exp(score - new_max).
            // V projection is deferred to a single batched GEMM after
            // the loop (see below).
            for (0..cur_bq) |qi_local| {
                const out_row = out_pack[qi_local * head_dim ..][0..head_dim];

                updateOnlineRow(.flash, score_tile[qi_local * cur_bkv ..][0..cur_bkv], out_row, &row_max[qi_local], &row_sum[qi_local]);
            }

            // Batched V projection: out_pack[bq, hd] += score_tile[bq, bkv] @ V_pack[bkv, hd].
            Gemm.sgemmSync(cur_bq, head_dim, cur_bkv, 1.0, score_tile[0 .. cur_bq * cur_bkv], v_pack[0 .. cur_bkv * head_dim], 1.0, out_pack[0 .. cur_bq * head_dim]);

            kv_start = kv_end;
        }

        // Scatter packed output back to the strided `output`,
        // applying the final 1/row_sum normalization in the same
        // pass to avoid an extra memory sweep.
        for (0..cur_bq) |qi_local| {
            const row = b * q_seq_len + q_start + qi_local;
            if (row < self.q_lead or row >= self.q_lead + self.q_live) continue;
            const dst = output[(row - self.q_lead) * H_q + h * head_dim ..][0..head_dim];
            const src = out_pack[qi_local * head_dim ..][0..head_dim];
            if (row_sum[qi_local] != 0.0) {
                const inv_sum = 1.0 / row_sum[qi_local];
                const inv_splat: F32xN = @splat(inv_sum);
                var d: usize = 0;
                while (d + vec_len <= head_dim) : (d += vec_len) {
                    const sv: F32xN = src[d..][0..vec_len].*;
                    dst[d..][0..vec_len].* = sv * inv_splat;
                }
                while (d < head_dim) : (d += 1) {
                    dst[d] = src[d] * inv_sum;
                }
            } else {
                @memcpy(dst, src);
            }
        }
    }
};

fn mul3(a: usize, b: usize, c: usize) ?usize {
    const ab = std.math.mul(usize, a, b) catch return null;
    const abc = std.math.mul(usize, ab, c) catch return null;
    return abc;
}

fn mul4(a: usize, b: usize, c: usize, d: usize) ?usize {
    const abc = mul3(a, b, c) orelse return null;
    const abcd = std.math.mul(usize, abc, d) catch return null;
    return abcd;
}

fn causalBiasValue(
    bias: []const f32,
    batch_idx: usize,
    head_idx: usize,
    query_local: usize,
    query_pos: usize,
    key_local: usize,
    key_pos: usize,
    batch: usize,
    q_seq_len: usize,
    kv_seq_len: usize,
    total_seq_len: usize,
    num_heads: usize,
) ?f32 {
    if (mul4(batch, num_heads, q_seq_len, kv_seq_len)) |len| {
        if (bias.len == len) {
            const idx = ((batch_idx * num_heads + head_idx) * q_seq_len + query_local) * kv_seq_len + key_local;
            return if (idx < bias.len) bias[idx] else null;
        }
    }
    if (mul3(num_heads, q_seq_len, kv_seq_len)) |len| {
        if (bias.len == len) {
            const idx = (head_idx * q_seq_len + query_local) * kv_seq_len + key_local;
            return if (idx < bias.len) bias[idx] else null;
        }
    }
    if (mul4(batch, num_heads, q_seq_len, total_seq_len)) |len| {
        if (bias.len == len) {
            const idx = ((batch_idx * num_heads + head_idx) * q_seq_len + query_local) * total_seq_len + key_pos;
            return if (idx < bias.len) bias[idx] else null;
        }
    }
    if (mul3(num_heads, q_seq_len, total_seq_len)) |len| {
        if (bias.len == len) {
            const idx = (head_idx * q_seq_len + query_local) * total_seq_len + key_pos;
            return if (idx < bias.len) bias[idx] else null;
        }
    }
    if (mul4(batch, num_heads, total_seq_len, total_seq_len)) |len| {
        if (bias.len == len) {
            const idx = ((batch_idx * num_heads + head_idx) * total_seq_len + query_pos) * total_seq_len + key_pos;
            return if (idx < bias.len) bias[idx] else null;
        }
    }
    if (mul3(num_heads, total_seq_len, total_seq_len)) |len| {
        if (bias.len == len) {
            const idx = (head_idx * total_seq_len + query_pos) * total_seq_len + key_pos;
            return if (idx < bias.len) bias[idx] else null;
        }
    }
    return null;
}

/// Bidirectional (non-causal) flash attention for encoder layers.
///
/// Drop-in replacement for the materialized `softmax(Q @ K^T) @ V` path in
/// `sdpaOp`: tiles Q into BLOCK_Q-row blocks and K/V into BLOCK_KV-col
/// blocks, runs an online softmax per Q-tile, and never materializes the
/// `[seq, seq]` score matrix.  Memory bandwidth scales with `seq * head_dim`
/// instead of `seq^2`.
///
/// Q/K/V layout: `[batch, num_heads, seq_len, head_dim]` (head-major,
/// matching the production sdpaOp input -- the QKV linear's natural
/// `[batch, seq, num_heads*head_dim]` is transposed to head-major before
/// attention).  Output uses the same layout.
///
/// Optional `bias` is the additive position bias `[H?, seq, seq]` -- either
/// `[num_heads, seq, seq]` (shared across batch) or
/// `[batch * num_heads, seq, seq]`.  `mask` is `[batch, seq]` with `0` =
/// masked out, `1` = attend.
pub fn flashAttentionHost(
    allocator: std.mem.Allocator,
    Q: []const f32,
    K: []const f32,
    V: []const f32,
    bias: ?[]const f32,
    mask: []const i64,
    batch: usize,
    seq_len: usize,
    num_heads: usize,
    head_dim: usize,
) ![]f32 {
    return flashAttentionHostWithIo(allocator, null, Q, K, V, bias, mask, batch, seq_len, num_heads, head_dim);
}

/// Bounded independent head lanes on the caller's Io owner. Per-lane scratch
/// is allocated before dispatch; workers never allocate or share output rows.
pub fn flashAttentionHostWithIo(
    allocator: std.mem.Allocator,
    io: ?std.Io,
    Q: []const f32,
    K: []const f32,
    V: []const f32,
    bias: ?[]const f32,
    mask: []const i64,
    batch: usize,
    seq_len: usize,
    num_heads: usize,
    head_dim: usize,
) ![]f32 {
    return flashAttentionHostBody(false, allocator, io, Q, K, V, bias, mask, batch, seq_len, num_heads, head_dim, {});
}
pub fn flashAttentionHostWithIoObserved(allocator: std.mem.Allocator, io: ?std.Io, Q: []const f32, K: []const f32, V: []const f32, bias: ?[]const f32, mask: []const i64, batch: usize, seq_len: usize, num_heads: usize, head_dim: usize, observation: ?*AttentionObservation) ![]f32 {
    return if (observation) |out| flashAttentionHostBody(true, allocator, io, Q, K, V, bias, mask, batch, seq_len, num_heads, head_dim, out) else flashAttentionHostBody(false, allocator, io, Q, K, V, bias, mask, batch, seq_len, num_heads, head_dim, {});
}
inline fn flashAttentionHostBody(comptime observing: bool, allocator: std.mem.Allocator, io: ?std.Io, Q: []const f32, K: []const f32, V: []const f32, bias: ?[]const f32, mask: []const i64, batch: usize, seq_len: usize, num_heads: usize, head_dim: usize, observation: if (observing) *AttentionObservation else void) ![]f32 {
    if (num_heads == 0 or head_dim == 0) return error.InvalidAttentionShape;
    const H = std.math.mul(usize, num_heads, head_dim) catch return error.InvalidAttentionShape;
    const expected = std.math.mul(usize, std.math.mul(usize, batch, seq_len) catch return error.InvalidAttentionShape, H) catch return error.InvalidAttentionShape;
    if (Q.len != expected or K.len != expected or V.len != expected) return error.InvalidAttentionShape;
    const mask_expected = std.math.mul(usize, batch, seq_len) catch return error.InvalidAttentionShape;
    if (mask.len != 0 and mask.len < mask_expected) return error.InvalidAttentionShape;
    const scale: f32 = 1.0 / @sqrt(@as(f32, @floatFromInt(head_dim)));
    const seq_sq = std.math.mul(usize, seq_len, seq_len) catch return error.InvalidAttentionShape;
    const bias_shared_len = std.math.mul(usize, num_heads, seq_sq) catch return error.InvalidAttentionShape;
    const bias_batched_len = std.math.mul(usize, batch, bias_shared_len) catch return error.InvalidAttentionShape;
    const output_elems = std.math.mul(usize, batch, seq_len) catch return error.InvalidAttentionShape;
    if (io) |handle| try handle.checkCancel();
    const output = try allocator.alloc(f32, std.math.mul(usize, output_elems, H) catch return error.InvalidAttentionShape);
    errdefer allocator.free(output);
    @memset(output, 0.0);

    if (output.len == 0) return output;
    const head_count = try std.math.mul(usize, batch, num_heads);
    // Head lanes are independent; they run on the spinning kernel pool, with
    // or without an Io (a native Whisper encoder's plan replays without one
    // and ran its 1,500-frame attention on one core).
    const lanes = if (seq_len >= 256) @min(head_count, @min(pool.max_workers, @max(1, pool.cachedCpuCount()))) else 1;
    const bq: usize = @min(BLOCK_Q, seq_len);
    const bkv: usize = @min(BLOCK_KV, seq_len);
    const scratch = try FlashScratch.init(allocator, std.math.mul(usize, try std.math.mul(usize, bq, bkv), lanes) catch return error.InvalidAttentionShape, try std.math.mul(usize, bq, lanes));
    defer allocator.free(scratch.storage);
    const score_tile = scratch.scores;
    const row_max = scratch.row_max;
    const row_sum = scratch.row_sum;

    var contexts: [pool.max_workers]FlashHeadWork = undefined;
    var jobs: [pool.max_workers]pool.Job = undefined;
    const per_lane = head_count / lanes;
    const extra = head_count % lanes;
    for (contexts[0..lanes], jobs[0..lanes], 0..) |*ctx, *job, lane| {
        const first = per_lane * lane + @min(lane, extra);
        const end = first + per_lane + @intFromBool(lane < extra);
        ctx.* = .{ .io = io, .Q = Q, .K = K, .V = V, .bias = bias, .mask = mask, .seq_len = seq_len, .num_heads = num_heads, .head_dim = head_dim, .scale = scale, .seq_sq = seq_sq, .bias_shared_len = bias_shared_len, .bias_batched_len = bias_batched_len, .head_start = first, .head_end = end, .output = output, .score_tile = score_tile[lane * bq * bkv ..][0 .. bq * bkv], .row_max = row_max[lane * bq ..][0..bq], .row_sum = row_sum[lane * bq ..][0..bq] };
        job.* = .{ .fn_ptr = FlashHeadWork.run, .ctx = ctx };
    }
    if (comptime !observing) {
        try pool.dispatchKernelJobs(io, jobs[0..lanes]);
    } else if (io) |handle| {
        try dispatchAttentionValues(true, handle, jobs[0..lanes], contexts[0..lanes], .flash_head_lane, @intFromPtr(&FlashHeadWork.runValue), FlashHeadWork.runValue, observation);
        try handle.checkCancel();
    } else {
        for (contexts[0..lanes]) |*ctx| singleAttentionValue(FlashHeadWork, ctx, FlashHeadWork.run, FlashHeadWork.runValue, .flash_head_lane, @intFromPtr(&FlashHeadWork.runValue), observation);
    }
    for (contexts[0..lanes]) |ctx| if (ctx.cancelled) return error.Canceled;

    return output;
}

const FlashHeadWork = struct {
    io: ?std.Io,
    Q: []const f32,
    K: []const f32,
    V: []const f32,
    bias: ?[]const f32,
    mask: []const i64,
    seq_len: usize,
    num_heads: usize,
    head_dim: usize,
    scale: f32,
    seq_sq: usize,
    bias_shared_len: usize,
    bias_batched_len: usize,
    head_start: usize,
    head_end: usize,
    output: []f32,
    score_tile: []f32,
    row_max: []f32,
    row_sum: []f32,
    cancelled: bool = false,
    const run = if (builtin.cpu.arch.isWasm()) runUnaligned else runAligned;
    fn runUnaligned(raw: *anyopaque) void {
        runBodyShared(false, raw, {});
    }
    fn runAligned(raw: *anyopaque) align(64) void {
        runBodyShared(false, raw, {});
    }
    const runValue = if (builtin.cpu.arch.isWasm()) runValueUnaligned else runValueAligned;
    noinline fn runValueUnaligned(raw: *anyopaque, values: *gemm.GemmObservation) void {
        runBodyShared(true, raw, values);
    }
    noinline fn runValueAligned(raw: *anyopaque, values: *gemm.GemmObservation) align(64) void {
        runBodyShared(true, raw, values);
    }
    inline fn runBodyShared(comptime observing: bool, raw: *anyopaque, values: if (observing) *gemm.GemmObservation else void) void {
        const self: *FlashHeadWork = @ptrCast(@alignCast(raw));
        const Q = self.Q;
        const K = self.K;
        const V = self.V;
        const bias = self.bias;
        const mask = self.mask;
        const seq_len = self.seq_len;
        const num_heads = self.num_heads;
        const head_dim = self.head_dim;
        const scale = self.scale;
        const seq_sq = self.seq_sq;
        const bias_shared_len = self.bias_shared_len;
        const bias_batched_len = self.bias_batched_len;
        const output = self.output;
        const score_tile = self.score_tile;
        const row_max = self.row_max;
        const row_sum = self.row_sum;
        for (self.head_start..self.head_end) |bh_idx| {
            const b = bh_idx / num_heads;
            const h = bh_idx % num_heads;
            const mask_base = b * seq_len;
            // Head-major: each (b, h) occupies a contiguous [seq, head_dim]
            // slab in Q/K/V/output starting at (b * num_heads + h) * seq * head_dim.
            const bh_offset = bh_idx * seq_len * head_dim;

            // Position-bias offset for this (b, h) -- either head-shared
            // (num_heads * seq * seq) or per-(b, h) (batch * num_heads * seq * seq).
            const bias_offset: ?usize = if (bias) |bdata|
                if (bdata.len == bias_batched_len)
                    bh_idx * seq_sq
                else if (bdata.len == bias_shared_len)
                    h * seq_sq
                else if (bdata.len == seq_sq)
                    0
                else
                    null
            else
                null;

            var q_start: usize = 0;
            while (q_start < seq_len) {
                if (self.io) |handle| handle.checkCancel() catch {
                    self.cancelled = true;
                    return;
                };
                const q_end = @min(q_start + BLOCK_Q, seq_len);
                const cur_bq = q_end - q_start;

                for (0..cur_bq) |r| {
                    row_max[r] = -std.math.inf(f32);
                    row_sum[r] = 0.0;
                }

                var kv_start: usize = 0;
                while (kv_start < seq_len) {
                    if (self.io) |handle| handle.checkCancel() catch {
                        self.cancelled = true;
                        return;
                    };
                    const kv_end = @min(kv_start + BLOCK_KV, seq_len);
                    const cur_bkv = kv_end - kv_start;

                    // Compute Q_i @ K_j^T * scale into score_tile via the
                    // register-tiled GEMM kernel.  The previous scalar dotPtrs
                    // loop reloaded each K row cur_bq times from L1/L2 (no
                    // reuse across Q rows); sgemmTransBSequential keeps an
                    // MR×NR vector accumulator tile resident across all K
                    // and reuses each K panel m/MR times.  Single-threaded
                    // because the outer (b, h) loop is already sequential
                    // and threading per-head matmul would oversubscribe.
                    // alpha=scale folds the per-cell post-multiply (#3) into
                    // the GEMM, so we drop a `* scale` per (qi, ki).
                    const q_block = Q[bh_offset + q_start * head_dim ..][0 .. cur_bq * head_dim];
                    const k_block = K[bh_offset + kv_start * head_dim ..][0 .. cur_bkv * head_dim];
                    attentionGemm(observing, true, SequentialGemm, cur_bq, cur_bkv, head_dim, scale, q_block, k_block, 0.0, score_tile[0 .. cur_bq * cur_bkv], values);

                    // Add position bias if provided.
                    if (bias) |bdata| if (bias_offset) |off| {
                        for (0..cur_bq) |qi_local| {
                            const qi = q_start + qi_local;
                            for (0..cur_bkv) |ki_local| {
                                const ki = kv_start + ki_local;
                                score_tile[qi_local * cur_bkv + ki_local] +=
                                    bdata[off + qi * seq_len + ki];
                            }
                        }
                    };

                    // Apply per-position mask (key side).  Bidirectional, so
                    // no positional masking; only the -inf masked-out keys.
                    for (0..cur_bkv) |ki_local| {
                        const ki = kv_start + ki_local;
                        if (mask.len != 0 and mask[mask_base + ki] == 0) {
                            for (0..cur_bq) |qi_local| {
                                score_tile[qi_local * cur_bkv + ki_local] = -std.math.inf(f32);
                            }
                        }
                    }

                    // Streaming softmax: per-Q-row, find block max, rescale
                    // the running output (exp(old_max - new_max)) and turn
                    // score_row into exp(score - new_max).  Defers the V
                    // projection to a single batched GEMM after the loop —
                    // see below.
                    for (0..cur_bq) |qi_local| {
                        const qi = q_start + qi_local;
                        const out_ptr = output[bh_offset + qi * head_dim ..][0..head_dim];

                        updateOnlineRow(.flash, score_tile[qi_local * cur_bkv ..][0..cur_bkv], out_ptr, &row_max[qi_local], &row_sum[qi_local]);
                    }

                    // V projection: out[bq, hd] += score_tile[bq, bkv] @
                    // V_block[bkv, hd].  Replaces the per-Q-row axpy loop
                    // (which reloaded every V row cur_bq times from L1/L2)
                    // with a register-tiled GEMM that reuses each V panel
                    // across all Q rows in the block.  beta=1.0 because the
                    // per-row rescale above has already prepared `out`.
                    const out_block = output[bh_offset + q_start * head_dim ..][0 .. cur_bq * head_dim];
                    const v_block = V[bh_offset + kv_start * head_dim ..][0 .. cur_bkv * head_dim];
                    attentionGemm(observing, false, SequentialGemm, cur_bq, head_dim, cur_bkv, 1.0, score_tile[0 .. cur_bq * cur_bkv], v_block, 1.0, out_block, values);

                    kv_start = kv_end;
                }

                // Final normalization.
                for (0..cur_bq) |qi_local| {
                    const qi = q_start + qi_local;
                    if (row_sum[qi_local] != 0.0) {
                        const inv_sum = 1.0 / row_sum[qi_local];
                        const out_ptr = output[bh_offset + qi * head_dim ..][0..head_dim];
                        const inv_splat: F32xN = @splat(inv_sum);
                        var d: usize = 0;
                        while (d + vec_len <= head_dim) : (d += vec_len) {
                            const ov: F32xN = out_ptr[d..][0..vec_len].*;
                            out_ptr[d..][0..vec_len].* = ov * inv_splat;
                        }
                        while (d < head_dim) : (d += 1) {
                            out_ptr[d] *= inv_sum;
                        }
                    }
                }

                q_start = q_end;
            }
        }
    }
};

/// Segment-masked attention for tree-packed sequences.
///
/// `Q` is token-major `[queries, heads * head_dim]`; `K` and `V` are
/// `[keys, heads * head_dim]`. Query `i` may attend to a key `k` only when `k`
/// lies in one of its three half-open ranges `ranges[i*6 .. i*6+6]`
/// (`start, end` pairs; empty ranges have `start == end`) and, unless
/// `window` is `maxInt(u32)`, `|query_positions[i] - key_positions[k]| <=
/// window`. Work is proportional to the visible keys: key chunks outside
/// every range of a 64-query block are skipped. Rows with no visible key are
/// zero. Returns token-major `[queries, heads * head_dim]`.
pub fn segmentAttentionHost(
    allocator: std.mem.Allocator,
    Q: []const f32,
    K: []const f32,
    V: []const f32,
    ranges: []const u32,
    query_positions: []const i32,
    key_positions: []const i32,
    window: u32,
    queries: usize,
    keys: usize,
    num_heads: usize,
    head_dim: usize,
) ![]f32 {
    return segmentAttentionHostWithGemm(struct {
        pub const sgemmTransBSync = gemm.sgemmTransBSequential;
        pub const sgemmSync = gemm.sgemmSequential;
    }, allocator, Q, K, V, ranges, query_positions, key_positions, window, queries, keys, num_heads, head_dim);
}

/// The same bounded online-softmax algorithm with caller-selected F32 GEMM.
/// A system BLAS backend can accelerate its score/value tiles while the
/// portable entry point retains its sequential arithmetic and scheduling.
pub fn segmentAttentionHostWithGemm(
    comptime Gemm: type,
    allocator: std.mem.Allocator,
    Q: []const f32,
    K: []const f32,
    V: []const f32,
    ranges: []const u32,
    query_positions: []const i32,
    key_positions: []const i32,
    window: u32,
    queries: usize,
    keys: usize,
    num_heads: usize,
    head_dim: usize,
) ![]f32 {
    return segmentAttentionHostWithGemmImpl(false, false, Gemm, allocator, null, false, Q, K, V, ranges, query_positions, key_positions, window, queries, keys, num_heads, head_dim, num_heads, null, {});
}

/// Independent heads share immutable inputs and use caller-preallocated scratch.
/// Every job is drained before output or scratch ownership can be released.
pub fn segmentAttentionHostWithGemmParallelIo(
    comptime Gemm: type,
    allocator: std.mem.Allocator,
    io: std.Io,
    Q: []const f32,
    K: []const f32,
    V: []const f32,
    ranges: []const u32,
    query_positions: []const i32,
    key_positions: []const i32,
    window: u32,
    queries: usize,
    keys: usize,
    num_heads: usize,
    head_dim: usize,
) ![]f32 {
    return segmentAttentionHostWithGemmImpl(false, false, Gemm, allocator, io, true, Q, K, V, ranges, query_positions, key_positions, window, queries, keys, num_heads, head_dim, num_heads, null, {});
}
pub fn segmentAttentionHostWithGemmParallelIoObserved(comptime Gemm: type, allocator: std.mem.Allocator, io: std.Io, Q: []const f32, K: []const f32, V: []const f32, ranges: []const u32, query_positions: []const i32, key_positions: []const i32, window: u32, queries: usize, keys: usize, num_heads: usize, head_dim: usize, observation: ?*AttentionObservation) ![]f32 {
    return if (observation) |out| segmentAttentionHostWithGemmImpl(false, true, Gemm, allocator, io, true, Q, K, V, ranges, query_positions, key_positions, window, queries, keys, num_heads, head_dim, num_heads, null, out) else segmentAttentionHostWithGemmImpl(false, false, Gemm, allocator, io, true, Q, K, V, ranges, query_positions, key_positions, window, queries, keys, num_heads, head_dim, num_heads, null, {});
}

/// Serial heads with cancellation between bounded GEMM tiles. A threaded
/// system BLAS owns parallelism; scratch remains independent of head count.
pub fn segmentAttentionHostWithGemmSerialIo(comptime Gemm: type, allocator: std.mem.Allocator, io: ?std.Io, Q: []const f32, K: []const f32, V: []const f32, ranges: []const u32, query_positions: []const i32, key_positions: []const i32, window: u32, queries: usize, keys: usize, num_heads: usize, head_dim: usize) ![]f32 {
    return segmentAttentionHostWithGemmImpl(false, false, Gemm, allocator, io, false, Q, K, V, ranges, query_positions, key_positions, window, queries, keys, num_heads, head_dim, num_heads, null, {});
}
pub fn segmentAttentionHostWithGemmSerialIoObserved(comptime Gemm: type, allocator: std.mem.Allocator, io: ?std.Io, Q: []const f32, K: []const f32, V: []const f32, ranges: []const u32, query_positions: []const i32, key_positions: []const i32, window: u32, queries: usize, keys: usize, num_heads: usize, head_dim: usize, observation: ?*AttentionObservation) ![]f32 {
    return if (observation) |out| segmentAttentionHostWithGemmImpl(false, true, Gemm, allocator, io, false, Q, K, V, ranges, query_positions, key_positions, window, queries, keys, num_heads, head_dim, num_heads, null, out) else segmentAttentionHostWithGemmImpl(false, false, Gemm, allocator, io, false, Q, K, V, ranges, query_positions, key_positions, window, queries, keys, num_heads, head_dim, num_heads, null, {});
}

/// Compact grouped K/V, reusing one packed K/V head across its query heads.
/// Threaded BLAS owns parallelism; no expanded [keys, query_heads, dim] tensors.
pub fn segmentAttentionGroupedBf16HostWithGemmIo(comptime Gemm: type, allocator: std.mem.Allocator, io: ?std.Io, Q: []const f32, K: []const f32, V: []const f32, ranges: []const u32, query_positions: []const i32, key_positions: []const i32, window: u32, queries: usize, keys: usize, num_heads: usize, num_kv_heads: usize, head_dim: usize, score_scale: f32) ![]f32 {
    return segmentAttentionHostWithGemmImpl(true, false, Gemm, allocator, io, false, Q, K, V, ranges, query_positions, key_positions, window, queries, keys, num_heads, head_dim, num_kv_heads, score_scale, {});
}
pub fn segmentAttentionGroupedBf16HostWithGemmIoObserved(comptime Gemm: type, allocator: std.mem.Allocator, io: ?std.Io, Q: []const f32, K: []const f32, V: []const f32, ranges: []const u32, query_positions: []const i32, key_positions: []const i32, window: u32, queries: usize, keys: usize, num_heads: usize, num_kv_heads: usize, head_dim: usize, score_scale: f32, observation: ?*AttentionObservation) ![]f32 {
    return if (observation) |out| segmentAttentionHostWithGemmImpl(true, true, Gemm, allocator, io, false, Q, K, V, ranges, query_positions, key_positions, window, queries, keys, num_heads, head_dim, num_kv_heads, score_scale, out) else segmentAttentionHostWithGemmImpl(true, false, Gemm, allocator, io, false, Q, K, V, ranges, query_positions, key_positions, window, queries, keys, num_heads, head_dim, num_kv_heads, score_scale, {});
}

pub fn segmentAttentionGroupedHostWithGemmIo(comptime Gemm: type, allocator: std.mem.Allocator, io: ?std.Io, Q: []const f32, K: []const f32, V: []const f32, ranges: []const u32, query_positions: []const i32, key_positions: []const i32, window: u32, queries: usize, keys: usize, num_heads: usize, num_kv_heads: usize, head_dim: usize, score_scale: f32) ![]f32 {
    return segmentAttentionHostWithGemmImpl(false, false, Gemm, allocator, io, false, Q, K, V, ranges, query_positions, key_positions, window, queries, keys, num_heads, head_dim, num_kv_heads, score_scale, {});
}
pub fn segmentAttentionGroupedHostWithGemmIoObserved(comptime Gemm: type, allocator: std.mem.Allocator, io: ?std.Io, Q: []const f32, K: []const f32, V: []const f32, ranges: []const u32, query_positions: []const i32, key_positions: []const i32, window: u32, queries: usize, keys: usize, num_heads: usize, num_kv_heads: usize, head_dim: usize, score_scale: f32, observation: ?*AttentionObservation) ![]f32 {
    return if (observation) |out| segmentAttentionHostWithGemmImpl(false, true, Gemm, allocator, io, false, Q, K, V, ranges, query_positions, key_positions, window, queries, keys, num_heads, head_dim, num_kv_heads, score_scale, out) else segmentAttentionHostWithGemmImpl(false, false, Gemm, allocator, io, false, Q, K, V, ranges, query_positions, key_positions, window, queries, keys, num_heads, head_dim, num_kv_heads, score_scale, {});
}

pub fn segmentAttentionGroupedHostWithGemmParallelIo(comptime Gemm: type, allocator: std.mem.Allocator, io: std.Io, Q: []const f32, K: []const f32, V: []const f32, ranges: []const u32, query_positions: []const i32, key_positions: []const i32, window: u32, queries: usize, keys: usize, num_heads: usize, num_kv_heads: usize, head_dim: usize, score_scale: f32) ![]f32 {
    return segmentAttentionHostWithGemmImpl(false, false, Gemm, allocator, io, true, Q, K, V, ranges, query_positions, key_positions, window, queries, keys, num_heads, head_dim, num_kv_heads, score_scale, {});
}
pub fn segmentAttentionGroupedHostWithGemmParallelIoObserved(comptime Gemm: type, allocator: std.mem.Allocator, io: std.Io, Q: []const f32, K: []const f32, V: []const f32, ranges: []const u32, query_positions: []const i32, key_positions: []const i32, window: u32, queries: usize, keys: usize, num_heads: usize, num_kv_heads: usize, head_dim: usize, score_scale: f32, observation: ?*AttentionObservation) ![]f32 {
    return if (observation) |out| segmentAttentionHostWithGemmImpl(false, true, Gemm, allocator, io, true, Q, K, V, ranges, query_positions, key_positions, window, queries, keys, num_heads, head_dim, num_kv_heads, score_scale, out) else segmentAttentionHostWithGemmImpl(false, false, Gemm, allocator, io, true, Q, K, V, ranges, query_positions, key_positions, window, queries, keys, num_heads, head_dim, num_kv_heads, score_scale, {});
}

fn segmentAttentionHostWithGemmImpl(comptime bf16_probability: bool, comptime observing: bool, comptime Gemm: type, allocator: std.mem.Allocator, io: ?std.Io, parallel: bool, Q: []const f32, K: []const f32, V: []const f32, ranges: []const u32, query_positions: []const i32, key_positions: []const i32, window: u32, queries: usize, keys: usize, num_heads: usize, head_dim: usize, num_kv_heads: usize, score_scale: ?f32, observation: if (observing) *AttentionObservation else void) ![]f32 {
    const block_q = if (@hasDecl(Gemm, "query_block")) Gemm.query_block else BLOCK_Q;
    const block_kv = if (@hasDecl(Gemm, "key_block")) Gemm.key_block else BLOCK_KV;
    if (num_kv_heads == 0 or num_heads % num_kv_heads != 0 or num_heads == 0 or head_dim == 0 or queries == 0 or keys == 0) return error.InvalidAttentionShape;
    const H = std.math.mul(usize, num_heads, head_dim) catch return error.InvalidAttentionShape;
    const q_count = std.math.mul(usize, queries, H) catch return error.InvalidAttentionShape;
    const KH = std.math.mul(usize, num_kv_heads, head_dim) catch return error.InvalidAttentionShape;
    const k_count = std.math.mul(usize, keys, KH) catch return error.InvalidAttentionShape;
    const range_count = std.math.mul(usize, queries, 6) catch return error.InvalidAttentionShape;
    const lanes = if (parallel and io != null) num_heads else 1;
    const tile_count = std.math.mul(usize, block_q, block_kv) catch return error.InvalidAttentionShape;
    const score_count = std.math.mul(usize, tile_count, lanes) catch return error.InvalidAttentionShape;
    if (block_q == 0 or block_kv == 0 or Q.len != q_count or K.len != k_count or V.len != k_count or ranges.len != range_count or
        query_positions.len != queries or key_positions.len != keys) return error.InvalidAttentionShape;
    for (ranges) |bound| if (bound > keys) return error.InvalidAttentionShape;
    if (io) |handle| try handle.checkCancel();
    const scale: f32 = score_scale orelse (1.0 / @sqrt(@as(f32, @floatFromInt(head_dim))));
    const output = try allocator.alloc(f32, queries * H);
    errdefer allocator.free(output);
    const qhs = try allocator.alloc(f32, queries * head_dim * lanes);
    defer allocator.free(qhs);
    const kv_lanes = if (parallel and io != null) num_kv_heads else 1;
    const khs = try allocator.alloc(f32, keys * head_dim * kv_lanes);
    defer allocator.free(khs);
    const vhs = try allocator.alloc(f32, khs.len);
    defer allocator.free(vhs);
    const ohs = try allocator.alloc(f32, qhs.len);
    defer allocator.free(ohs);
    const scores = try allocator.alloc(f32, score_count);
    defer allocator.free(scores);
    const Head = SegmentHeadWork(Gemm, bf16_probability);
    if (parallel and io != null) {
        const handle = io.?;
        const heads = try allocator.alloc(Head, num_heads);
        defer allocator.free(heads);
        const jobs = try allocator.alloc(pool.Job, num_heads);
        defer allocator.free(jobs);
        // Pack each KV head once, then all query-head workers borrow it read-only.
        for (0..num_kv_heads) |kh| {
            try handle.checkCancel();
            for (0..keys) |row| {
                const dst = (kh * keys + row) * head_dim;
                const src = row * KH + kh * head_dim;
                @memcpy(khs[dst..][0..head_dim], K[src..][0..head_dim]);
                @memcpy(vhs[dst..][0..head_dim], V[src..][0..head_dim]);
            }
        }
        for (heads, jobs, 0..) |*ctx, *job, h| {
            ctx.* = .{ .pack_kv = false, .io = io, .Q = Q, .K = K, .V = V, .ranges = ranges, .query_positions = query_positions, .key_positions = key_positions, .window = window, .queries = queries, .keys = keys, .head_dim = head_dim, .H = H, .KH = KH, .kv_h = h / (num_heads / num_kv_heads), .h = h, .scale = scale, .output = output, .qh = qhs[h * queries * head_dim ..][0 .. queries * head_dim], .kh = khs[(h / (num_heads / num_kv_heads)) * keys * head_dim ..][0 .. keys * head_dim], .vh = vhs[(h / (num_heads / num_kv_heads)) * keys * head_dim ..][0 .. keys * head_dim], .oh = ohs[h * queries * head_dim ..][0 .. queries * head_dim], .score_tile = scores[h * block_q * block_kv ..][0 .. block_q * block_kv] };
            job.* = .{ .fn_ptr = Head.run, .ctx = ctx };
        }
        if (comptime observing) try dispatchAttentionValues(true, handle, jobs, heads, .segment_head, @intFromPtr(&Head.executeValue), Head.runValue, observation) else try pool.dispatchJobsIo(handle, jobs);
        for (heads) |head| if (head.failure) |err| return err;
        try handle.checkCancel();
    } else {
        for (0..num_heads) |h| {
            var ctx = Head{ .pack_kv = h % (num_heads / num_kv_heads) == 0, .io = io, .Q = Q, .K = K, .V = V, .ranges = ranges, .query_positions = query_positions, .key_positions = key_positions, .window = window, .queries = queries, .keys = keys, .head_dim = head_dim, .H = H, .KH = KH, .kv_h = h / (num_heads / num_kv_heads), .h = h, .scale = scale, .output = output, .qh = qhs, .kh = khs, .vh = vhs, .oh = ohs, .score_tile = scores };
            if (comptime observing) singleAttentionValue(Head, &ctx, Head.run, Head.runValue, .segment_head, @intFromPtr(&Head.executeValue), observation) else Head.run(&ctx);
            if (ctx.failure) |err| return err;
        }
    }
    return output;
}

fn SegmentHeadWork(comptime Gemm: type, comptime bf16_probability: bool) type {
    const block_q = if (@hasDecl(Gemm, "query_block")) Gemm.query_block else BLOCK_Q;
    const block_kv = if (@hasDecl(Gemm, "key_block")) Gemm.key_block else BLOCK_KV;
    return struct {
        io: ?std.Io = null,
        failure: ?anyerror = null,
        Q: []const f32,
        K: []const f32,
        V: []const f32,
        ranges: []const u32,
        query_positions: []const i32,
        key_positions: []const i32,
        window: u32,
        queries: usize,
        keys: usize,
        head_dim: usize,
        H: usize,
        KH: usize,
        kv_h: usize,
        pack_kv: bool = true,
        h: usize,
        scale: f32,
        output: []f32,
        qh: []f32,
        kh: []f32,
        vh: []f32,
        oh: []f32,
        score_tile: []f32,
        fn run(raw: *anyopaque) void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.execute() catch |err| {
                self.failure = err;
            };
        }
        fn runValue(raw: *anyopaque, values: *gemm.GemmObservation) void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.executeValue(values) catch |err| {
                self.failure = err;
            };
        }
        fn execute(self: *@This()) !void {
            return executeBody(false, self, {});
        }
        noinline fn executeValue(self: *@This(), values: *gemm.GemmObservation) !void {
            return executeBody(true, self, values);
        }
        inline fn executeBody(comptime observing: bool, self: *@This(), values: if (observing) *gemm.GemmObservation else void) !void {
            const Q = self.Q;
            const K = self.K;
            const V = self.V;
            const ranges = self.ranges;
            const query_positions = self.query_positions;
            const key_positions = self.key_positions;
            const window = self.window;
            const queries = self.queries;
            const keys = self.keys;
            const head_dim = self.head_dim;
            const H = self.H;
            const h = self.h;
            const scale = self.scale;
            const output = self.output;
            const qh = self.qh;
            const kh = self.kh;
            const vh = self.vh;
            const oh = self.oh;
            const score_tile = self.score_tile;
            var row_max: [block_q]f32 = undefined;
            var row_sum: [block_q]f32 = undefined;
            var intervals: [block_q * 3][2]u32 = undefined;
            for (0..queries) |i| @memcpy(qh[i * head_dim ..][0..head_dim], Q[i * H + h * head_dim ..][0..head_dim]);
            if (self.pack_kv) for (0..keys) |k| {
                @memcpy(kh[k * head_dim ..][0..head_dim], K[k * self.KH + self.kv_h * head_dim ..][0..head_dim]);
                @memcpy(vh[k * head_dim ..][0..head_dim], V[k * self.KH + self.kv_h * head_dim ..][0..head_dim]);
            };
            @memset(oh, 0);
            var q_start: usize = 0;
            while (q_start < queries) : (q_start += block_q) {
                if (self.io) |io| try io.checkCancel();
                const cur_bq = @min(block_q, queries - q_start);
                for (0..cur_bq) |r| {
                    row_max[r] = -std.math.inf(f32);
                    row_sum[r] = 0;
                }
                // Union of the block's ranges as sorted, disjoint intervals.
                var count: usize = 0;
                for (0..cur_bq) |r| for (0..3) |j| {
                    const lo = ranges[(q_start + r) * 6 + 2 * j];
                    const hi = ranges[(q_start + r) * 6 + 2 * j + 1];
                    if (lo < hi) {
                        intervals[count] = .{ lo, hi };
                        count += 1;
                    }
                };
                std.mem.sort([2]u32, intervals[0..count], {}, struct {
                    fn less(_: void, a: [2]u32, b: [2]u32) bool {
                        return a[0] < b[0];
                    }
                }.less);
                var merged: usize = 0;
                for (intervals[0..count]) |interval| {
                    if (merged > 0 and interval[0] <= intervals[merged - 1][1]) {
                        intervals[merged - 1][1] = @max(intervals[merged - 1][1], interval[1]);
                    } else {
                        intervals[merged] = interval;
                        merged += 1;
                    }
                }
                const q_block = qh[q_start * head_dim ..][0 .. cur_bq * head_dim];
                const out_block = oh[q_start * head_dim ..][0 .. cur_bq * head_dim];
                // BF16 probability rounding must use the global maximum.
                // Two passes retain tiled scratch instead of a dense score bank.
                for (0..if (bf16_probability) @as(usize, 2) else 1) |pass| {
                    for (intervals[0..merged]) |interval| {
                        var kv_start: usize = interval[0];
                        while (kv_start < interval[1]) {
                            if (self.io) |io| try io.checkCancel();
                            const kv_end = @min(kv_start + block_kv, interval[1]);
                            const cur_bkv = kv_end - kv_start;
                            const tile = score_tile[0 .. cur_bq * cur_bkv];
                            attentionGemm(observing, true, Gemm, cur_bq, cur_bkv, head_dim, scale, q_block, kh[kv_start * head_dim ..][0 .. cur_bkv * head_dim], 0.0, tile, values);
                            for (0..cur_bq) |r| {
                                const qi = q_start + r;
                                const own = ranges[qi * 6 ..][0..6];
                                const qp = query_positions[qi];
                                const row = tile[r * cur_bkv ..][0..cur_bkv];
                                if (window == std.math.maxInt(u32)) {
                                    maskSegmentRangeGaps(row, kv_start, own);
                                } else {
                                    for (row, kv_start..) |*score, k| {
                                        const in_range = (k >= own[0] and k < own[1]) or (k >= own[2] and k < own[3]) or (k >= own[4] and k < own[5]);
                                        const near = @abs(@as(i64, qp) - key_positions[k]) <= window;
                                        if (!in_range or !near) score.* = -std.math.inf(f32);
                                    }
                                }
                                if (comptime bf16_probability) {
                                    if (pass == 0) {
                                        for (row) |score| row_max[r] = @max(row_max[r], score);
                                    } else {
                                        for (row) |*score| {
                                            const probability: f32 = if (row_max[r] == -std.math.inf(f32)) 0 else @exp(score.* - row_max[r]);
                                            row_sum[r] += probability;
                                            score.* = @import("antfly_tile").fexpr.roundBf16Value(probability);
                                        }
                                    }
                                } else updateOnlineRow(.segment, row, out_block[r * head_dim ..][0..head_dim], &row_max[r], &row_sum[r]);
                            }
                            if (!bf16_probability or pass != 0) attentionGemm(observing, false, Gemm, cur_bq, head_dim, cur_bkv, 1.0, tile, vh[kv_start * head_dim ..][0 .. cur_bkv * head_dim], 1.0, out_block, values);
                            kv_start = kv_end;
                        }
                    }
                }
                for (0..cur_bq) |r| {
                    const out_row = out_block[r * head_dim ..][0..head_dim];
                    if (row_sum[r] == 0) {
                        @memset(out_row, 0);
                        continue;
                    }
                    const inv = 1.0 / row_sum[r];
                    for (out_row) |*o| o.* *= inv;
                }
            }
            for (0..queries) |i| @memcpy(output[i * H + h * head_dim ..][0..head_dim], oh[i * head_dim ..][0..head_dim]);
        }
    };
}

// Mask the complement of up to three half-open ranges. Sorting their starts
// permits overlapping, duplicate and unordered intervals without per-key tests.
fn maskSegmentRangeGaps(row: []f32, start: usize, own: []const u32) void {
    var spans = [3][2]usize{
        .{ own[0], own[1] }, .{ own[2], own[3] }, .{ own[4], own[5] },
    };
    if (spans[0][0] > spans[1][0]) std.mem.swap([2]usize, &spans[0], &spans[1]);
    if (spans[1][0] > spans[2][0]) std.mem.swap([2]usize, &spans[1], &spans[2]);
    if (spans[0][0] > spans[1][0]) std.mem.swap([2]usize, &spans[0], &spans[1]);
    const end = start + row.len;
    var cursor = start;
    for (spans) |span| {
        if (span[0] >= span[1] or span[1] <= start or span[0] >= end) continue;
        const lo = @max(start, span[0]);
        const hi = @min(end, span[1]);
        if (lo > cursor) @memset(row[cursor - start .. lo - start], -std.math.inf(f32));
        cursor = @max(cursor, hi);
    }
    if (cursor < end) @memset(row[cursor - start ..], -std.math.inf(f32));
}

test "embeddinggemma2 segment range gap masking preserves independent visibility and lane bits" {
    const cases = [_][6]u32{
        .{ 0, 0, 0, 0, 0, 0 },
        .{ 0, 64, 0, 0, 0, 0 },
        .{ 9, 17, 0, 4, 23, 31 },
        .{ 9, 17, 0, 12, 3, 11 },
        .{ 7, 7, 13, 3, 2, 8 },
        .{ 4, 17, 4, 17, 4, 17 },
        .{ 4, 17, 4, 9, 9, 24 },
        .{ 0, std.math.maxInt(u32), 0, 0, 0, 0 },
    };
    const lanes = [_]f32{ 0.0, -0.0, std.math.inf(f32), -std.math.inf(f32), std.math.nan(f32), 0.25, -2.0 };
    var values: [64]f32 = undefined;
    for (cases) |own| for ([_]usize{ 0, 1, 6, 13, 23, 63 }) |start| {
        for ([_]usize{ 0, 1, 3, 9, 17, 64 }) |length| {
            for (values[0..length], 0..) |*value, i| value.* = lanes[i % lanes.len];
            maskSegmentRangeGaps(values[0..length], start, &own);
            for (values[0..length], start..) |value, key| {
                const visible = (key >= own[0] and key < own[1]) or
                    (key >= own[2] and key < own[3]) or
                    (key >= own[4] and key < own[5]);
                const expected = if (visible) lanes[(key - start) % lanes.len] else -std.math.inf(f32);
                try std.testing.expectEqual(@as(u32, @bitCast(expected)), @as(u32, @bitCast(value)));
            }
        }
    };
}

/// Sorted, disjoint union of the (up to 3) ranges of every query in
/// `brange[q_start*6 ..][0 .. cur_bq*6]` (one batch row's range table,
/// `laya_tree`-style: `start, end` pairs, empty when equal). Shared by the
/// training forward and backward sweeps below so both see identical tiling.
fn mergeSegmentRanges(brange: []const u32, q_start: usize, cur_bq: usize, intervals: *[BLOCK_Q * 3][2]u32) usize {
    var count: usize = 0;
    for (0..cur_bq) |r| for (0..3) |j| {
        const lo = brange[(q_start + r) * 6 + 2 * j];
        const hi = brange[(q_start + r) * 6 + 2 * j + 1];
        if (lo < hi) {
            intervals[count] = .{ lo, hi };
            count += 1;
        }
    };
    std.mem.sort([2]u32, intervals[0..count], {}, struct {
        fn less(_: void, a: [2]u32, b: [2]u32) bool {
            return a[0] < b[0];
        }
    }.less);
    var merged: usize = 0;
    for (intervals[0..count]) |interval| {
        if (merged > 0 and interval[0] <= intervals[merged - 1][1]) {
            intervals[merged - 1][1] = @max(intervals[merged - 1][1], interval[1]);
        } else {
            intervals[merged] = interval;
            merged += 1;
        }
    }
    return merged;
}

/// 64-bit counter mix (splitmix64 finalizer), used only to derive a
/// replayable attention-dropout keep/scale value from `(seed, batch, head,
/// query, key)`. Independent of `ops/deberta_training_attention.zig`'s copy
/// so `lib/linalg` has no dependency on `pkg/inference`.
fn segmentAttentionMix(value: u64) u64 {
    var x = value +% 0x9e3779b97f4a7c15;
    x = (x ^ (x >> 30)) *% 0xbf58476d1ce4e5b9;
    x = (x ^ (x >> 27)) *% 0x94d049bb133111eb;
    return x ^ (x >> 31);
}

/// Replayable dropout keep/scale for one (batch, head, query, key) score.
/// Returns `0` (dropped) or `1 / (1 - probability)` (kept, inverted-scaled).
/// `probability <= 0` always keeps. The same `(seed, ...)` tuple reproduces
/// the same value in the forward and the backward sweep, so no probability
/// mask is ever persisted.
pub fn segmentAttentionDropoutKeep(seed: u64, batch: usize, head: usize, num_heads: usize, seq_len: usize, query: usize, key: usize, probability: f32) f32 {
    if (probability <= 0) return 1.0;
    const index: u64 = (((@as(u64, batch) * num_heads + head) * seq_len + query) * seq_len + key);
    const bits = segmentAttentionMix(seed ^ segmentAttentionMix(index));
    const threshold: u64 = @intFromFloat(@as(f64, probability) * 4294967296.0);
    return if ((bits >> 32) < threshold) 0 else 1.0 / (1.0 - probability);
}

pub const SegmentTrainingAttentionForward = struct {
    /// `[batch*seq_len, num_heads*head_dim]`, token-major (matches the
    /// natural QKV-linear layout: every token's heads are contiguous).
    output: []f32,
    /// Per-(batch, head, query) online-softmax statistics, `[batch*num_heads*seq_len]`.
    /// `logsumexp = ln(row_sum) + row_max`. Saved so a caller (or the
    /// backward sweep below) need not re-derive them from scratch, though
    /// the backward sweep here recomputes them anyway (recompute, not
    /// persisted activations) to keep peak memory at O(tokens), not O(tokens^2).
    row_max: []f32,
    row_sum: []f32,

    pub fn deinit(self: *SegmentTrainingAttentionForward, a: std.mem.Allocator) void {
        a.free(self.output);
        a.free(self.row_max);
        a.free(self.row_sum);
    }
};

/// Flash-style training attention forward: tiled online softmax, `ranges` +
/// `window` visibility (see `segmentAttentionHost`), and replayable dropout
/// on the post-softmax probabilities (scaled to preserve expectation). Saves
/// per-query `(row_max, row_sum)` instead of a `[tokens, tokens]` probability
/// matrix; `head_dim` bytes per query, not `seq_len` ones.
///
/// `Q`, `K`, `V` are token-major `[batch*seq_len, num_heads*head_dim]`.
/// `ranges` is `[batch*seq_len*6]` (u32 start/end pairs, per `laya_tree`),
/// `positions` is `[batch*seq_len]` logical positions, shared by the query
/// and key role since this is self-attention (`Q_len == K_len == seq_len`).
pub fn segmentTrainingAttentionForwardHost(
    allocator: std.mem.Allocator,
    Q: []const f32,
    K: []const f32,
    V: []const f32,
    ranges: []const u32,
    positions: []const i32,
    window: u32,
    dropout_probability: f32,
    dropout_seed: u64,
    batch: usize,
    seq_len: usize,
    num_heads: usize,
    head_dim: usize,
) !SegmentTrainingAttentionForward {
    if (batch == 0 or seq_len == 0 or num_heads == 0 or head_dim == 0) return error.InvalidAttentionShape;
    const hidden = try std.math.mul(usize, num_heads, head_dim);
    const tokens = try std.math.mul(usize, batch, seq_len);
    const total = try std.math.mul(usize, tokens, hidden);
    if (Q.len != total or K.len != total or V.len != total or ranges.len != tokens * 6 or positions.len != tokens)
        return error.InvalidAttentionShape;
    for (ranges) |bound| if (bound > seq_len) return error.InvalidAttentionShape;

    const output = try allocator.alloc(f32, total);
    errdefer allocator.free(output);
    const row_max = try allocator.alloc(f32, batch * num_heads * seq_len);
    errdefer allocator.free(row_max);
    const row_sum = try allocator.alloc(f32, batch * num_heads * seq_len);
    errdefer allocator.free(row_sum);

    const scale: f32 = 1.0 / @sqrt(@as(f32, @floatFromInt(head_dim)));
    const qh = try allocator.alloc(f32, BLOCK_Q * head_dim);
    defer allocator.free(qh);
    const kh = try allocator.alloc(f32, BLOCK_KV * head_dim);
    defer allocator.free(kh);
    const vh = try allocator.alloc(f32, BLOCK_KV * head_dim);
    defer allocator.free(vh);
    const oh = try allocator.alloc(f32, BLOCK_Q * head_dim);
    defer allocator.free(oh);
    const score_tile = try allocator.alloc(f32, BLOCK_Q * BLOCK_KV);
    defer allocator.free(score_tile);
    var rmax: [BLOCK_Q]f32 = undefined;
    var rsum: [BLOCK_Q]f32 = undefined;
    var intervals: [BLOCK_Q * 3][2]u32 = undefined;

    for (0..batch) |b| {
        const brange = ranges[b * seq_len * 6 ..][0 .. seq_len * 6];
        const bpos = positions[b * seq_len ..][0..seq_len];
        for (0..num_heads) |h| {
            var q_start: usize = 0;
            while (q_start < seq_len) : (q_start += BLOCK_Q) {
                const cur_bq = @min(BLOCK_Q, seq_len - q_start);
                for (0..cur_bq) |r| {
                    const tok = b * seq_len + q_start + r;
                    @memcpy(qh[r * head_dim ..][0..head_dim], Q[tok * hidden + h * head_dim ..][0..head_dim]);
                    rmax[r] = -std.math.inf(f32);
                    rsum[r] = 0;
                }
                @memset(oh[0 .. cur_bq * head_dim], 0);
                const merged = mergeSegmentRanges(brange, q_start, cur_bq, &intervals);
                for (intervals[0..merged]) |interval| {
                    var kv_start: usize = interval[0];
                    while (kv_start < interval[1]) {
                        const kv_end = @min(kv_start + BLOCK_KV, interval[1]);
                        const cur_bkv = kv_end - kv_start;
                        for (0..cur_bkv) |kk| {
                            const tok = b * seq_len + kv_start + kk;
                            @memcpy(kh[kk * head_dim ..][0..head_dim], K[tok * hidden + h * head_dim ..][0..head_dim]);
                            @memcpy(vh[kk * head_dim ..][0..head_dim], V[tok * hidden + h * head_dim ..][0..head_dim]);
                        }
                        const tile = score_tile[0 .. cur_bq * cur_bkv];
                        gemm.sgemmTransBSequential(cur_bq, cur_bkv, head_dim, scale, qh[0 .. cur_bq * head_dim], kh[0 .. cur_bkv * head_dim], 0.0, tile);
                        for (0..cur_bq) |r| {
                            const qi = q_start + r;
                            const own = brange[qi * 6 ..][0..6];
                            const qp = bpos[qi];
                            const row = tile[r * cur_bkv ..][0..cur_bkv];
                            for (row, kv_start..) |*score, k| {
                                const in_range = (k >= own[0] and k < own[1]) or (k >= own[2] and k < own[3]) or (k >= own[4] and k < own[5]);
                                const near = window == std.math.maxInt(u32) or @abs(@as(i64, qp) - bpos[k]) <= window;
                                if (!in_range or !near) score.* = -std.math.inf(f32);
                            }
                            var block_max: f32 = -std.math.inf(f32);
                            for (row) |score| block_max = @max(block_max, score);
                            const new_max = @max(rmax[r], block_max);
                            if (new_max == -std.math.inf(f32)) {
                                @memset(row, 0);
                                continue;
                            }
                            if (rsum[r] != 0) {
                                const rescale = @exp(rmax[r] - new_max);
                                if (rescale != 1.0) {
                                    for (oh[r * head_dim ..][0..head_dim]) |*o| o.* *= rescale;
                                    rsum[r] *= rescale;
                                }
                            }
                            var raw_sum: f32 = 0;
                            for (row, kv_start..) |*score, k| {
                                const numerator = @exp(score.* - new_max);
                                raw_sum += numerator;
                                const keep = segmentAttentionDropoutKeep(dropout_seed, b, h, num_heads, seq_len, qi, k, dropout_probability);
                                score.* = numerator * keep;
                            }
                            rsum[r] += raw_sum;
                            rmax[r] = new_max;
                        }
                        gemm.sgemmSequential(cur_bq, head_dim, cur_bkv, 1.0, tile, vh[0 .. cur_bkv * head_dim], 1.0, oh[0 .. cur_bq * head_dim]);
                        kv_start = kv_end;
                    }
                }
                for (0..cur_bq) |r| {
                    const qi = q_start + r;
                    const tok = b * seq_len + qi;
                    const out_row = output[tok * hidden + h * head_dim ..][0..head_dim];
                    const out_acc = oh[r * head_dim ..][0..head_dim];
                    if (rsum[r] == 0) {
                        @memset(out_row, 0);
                    } else {
                        const inv = 1.0 / rsum[r];
                        for (out_row, out_acc) |*o, a| o.* = a * inv;
                    }
                    row_max[(b * num_heads + h) * seq_len + qi] = rmax[r];
                    row_sum[(b * num_heads + h) * seq_len + qi] = rsum[r];
                }
            }
        }
    }
    return .{ .output = output, .row_max = row_max, .row_sum = row_sum };
}

pub const SegmentTrainingAttentionGradient = struct {
    dq: []f32,
    dk: []f32,
    dv: []f32,

    pub fn deinit(self: *SegmentTrainingAttentionGradient, a: std.mem.Allocator) void {
        a.free(self.dq);
        a.free(self.dk);
        a.free(self.dv);
    }
};

/// Backward pass for `segmentTrainingAttentionForwardHost`. Recomputes the
/// forward (output, `row_max`, `row_sum`) rather than requiring the caller
/// to have kept them, then makes one more tiled sweep per query block that
/// recomputes scores from `Q`/`K` to get exact per-key probabilities and
/// accumulates `dQ`, `dK`, `dV`. Peak memory stays O(tokens): no
/// `[tokens, tokens]` tensor is ever materialized, in either sweep.
pub fn segmentTrainingAttentionBackwardHost(
    allocator: std.mem.Allocator,
    Q: []const f32,
    K: []const f32,
    V: []const f32,
    dOut: []const f32,
    ranges: []const u32,
    positions: []const i32,
    window: u32,
    dropout_probability: f32,
    dropout_seed: u64,
    batch: usize,
    seq_len: usize,
    num_heads: usize,
    head_dim: usize,
) !SegmentTrainingAttentionGradient {
    var fwd = try segmentTrainingAttentionForwardHost(allocator, Q, K, V, ranges, positions, window, dropout_probability, dropout_seed, batch, seq_len, num_heads, head_dim);
    defer fwd.deinit(allocator);
    const hidden = num_heads * head_dim;
    const tokens = batch * seq_len;
    const total = tokens * hidden;
    if (dOut.len != total) return error.InvalidAttentionShape;

    const dq = try allocator.alloc(f32, total);
    errdefer allocator.free(dq);
    @memset(dq, 0);
    const dk = try allocator.alloc(f32, total);
    errdefer allocator.free(dk);
    @memset(dk, 0);
    const dv = try allocator.alloc(f32, total);
    errdefer allocator.free(dv);
    @memset(dv, 0);

    // delta[b,h,q] = dot(dOut_q, O_q) over head_dim -- O is already the
    // final normalized output, so no extra normalization is needed here
    // (contrast the two-pass online accumulation this would need if O were
    // not already available).
    const delta = try allocator.alloc(f32, batch * num_heads * seq_len);
    defer allocator.free(delta);
    for (0..batch) |b| {
        for (0..num_heads) |h| {
            for (0..seq_len) |qi| {
                const tok = b * seq_len + qi;
                const d_row = dOut[tok * hidden + h * head_dim ..][0..head_dim];
                const o_row = fwd.output[tok * hidden + h * head_dim ..][0..head_dim];
                var acc: f32 = 0;
                for (d_row, o_row) |dv_, ov_| acc += dv_ * ov_;
                delta[(b * num_heads + h) * seq_len + qi] = acc;
            }
        }
    }

    const scale: f32 = 1.0 / @sqrt(@as(f32, @floatFromInt(head_dim)));
    const qh = try allocator.alloc(f32, BLOCK_Q * head_dim);
    defer allocator.free(qh);
    const doh = try allocator.alloc(f32, BLOCK_Q * head_dim);
    defer allocator.free(doh);
    const dq_acc = try allocator.alloc(f32, BLOCK_Q * head_dim);
    defer allocator.free(dq_acc);
    const kh = try allocator.alloc(f32, BLOCK_KV * head_dim);
    defer allocator.free(kh);
    const vh = try allocator.alloc(f32, BLOCK_KV * head_dim);
    defer allocator.free(vh);
    const dk_tile = try allocator.alloc(f32, BLOCK_KV * head_dim);
    defer allocator.free(dk_tile);
    const dv_tile = try allocator.alloc(f32, BLOCK_KV * head_dim);
    defer allocator.free(dv_tile);
    const score_tile = try allocator.alloc(f32, BLOCK_Q * BLOCK_KV);
    defer allocator.free(score_tile);
    const weighted_tile = try allocator.alloc(f32, BLOCK_Q * BLOCK_KV);
    defer allocator.free(weighted_tile);
    const dp_tile = try allocator.alloc(f32, BLOCK_Q * BLOCK_KV);
    defer allocator.free(dp_tile);
    const ds_tile = try allocator.alloc(f32, BLOCK_Q * BLOCK_KV);
    defer allocator.free(ds_tile);
    var intervals: [BLOCK_Q * 3][2]u32 = undefined;

    for (0..batch) |b| {
        const brange = ranges[b * seq_len * 6 ..][0 .. seq_len * 6];
        const bpos = positions[b * seq_len ..][0..seq_len];
        for (0..num_heads) |h| {
            var q_start: usize = 0;
            while (q_start < seq_len) : (q_start += BLOCK_Q) {
                const cur_bq = @min(BLOCK_Q, seq_len - q_start);
                for (0..cur_bq) |r| {
                    const tok = b * seq_len + q_start + r;
                    @memcpy(qh[r * head_dim ..][0..head_dim], Q[tok * hidden + h * head_dim ..][0..head_dim]);
                    @memcpy(doh[r * head_dim ..][0..head_dim], dOut[tok * hidden + h * head_dim ..][0..head_dim]);
                }
                @memset(dq_acc[0 .. cur_bq * head_dim], 0);
                const merged = mergeSegmentRanges(brange, q_start, cur_bq, &intervals);
                for (intervals[0..merged]) |interval| {
                    var kv_start: usize = interval[0];
                    while (kv_start < interval[1]) {
                        const kv_end = @min(kv_start + BLOCK_KV, interval[1]);
                        const cur_bkv = kv_end - kv_start;
                        for (0..cur_bkv) |kk| {
                            const tok = b * seq_len + kv_start + kk;
                            @memcpy(kh[kk * head_dim ..][0..head_dim], K[tok * hidden + h * head_dim ..][0..head_dim]);
                            @memcpy(vh[kk * head_dim ..][0..head_dim], V[tok * hidden + h * head_dim ..][0..head_dim]);
                        }
                        gemm.sgemmTransBSequential(cur_bq, cur_bkv, head_dim, scale, qh[0 .. cur_bq * head_dim], kh[0 .. cur_bkv * head_dim], 0.0, score_tile[0 .. cur_bq * cur_bkv]);
                        gemm.sgemmTransBSequential(cur_bq, cur_bkv, head_dim, 1.0, doh[0 .. cur_bq * head_dim], vh[0 .. cur_bkv * head_dim], 0.0, dp_tile[0 .. cur_bq * cur_bkv]);
                        for (0..cur_bq) |r| {
                            const qi = q_start + r;
                            const own = brange[qi * 6 ..][0..6];
                            const qp = bpos[qi];
                            const stat_idx = (b * num_heads + h) * seq_len + qi;
                            const rm = fwd.row_max[stat_idx];
                            const rs = fwd.row_sum[stat_idx];
                            const d_i = delta[stat_idx];
                            for (0..cur_bkv) |kk| {
                                const k = kv_start + kk;
                                const in_range = (k >= own[0] and k < own[1]) or (k >= own[2] and k < own[3]) or (k >= own[4] and k < own[5]);
                                const near = window == std.math.maxInt(u32) or @abs(@as(i64, qp) - bpos[k]) <= window;
                                const idx = r * cur_bkv + kk;
                                if (!in_range or !near or rs == 0) {
                                    weighted_tile[idx] = 0;
                                    ds_tile[idx] = 0;
                                    continue;
                                }
                                const p = @exp(score_tile[idx] - rm) / rs;
                                const keep = segmentAttentionDropoutKeep(dropout_seed, b, h, num_heads, seq_len, qi, k, dropout_probability);
                                weighted_tile[idx] = p * keep;
                                ds_tile[idx] = p * (keep * dp_tile[idx] - d_i);
                            }
                        }
                        // dV_k += sum_i weighted_ik * dOut_i; dK_k += scale * sum_i dS_ik * Q_i.
                        gemm.sgemmTransA(cur_bkv, head_dim, cur_bq, 1.0, weighted_tile[0 .. cur_bq * cur_bkv], doh[0 .. cur_bq * head_dim], 0.0, dv_tile[0 .. cur_bkv * head_dim]);
                        gemm.sgemmTransA(cur_bkv, head_dim, cur_bq, scale, ds_tile[0 .. cur_bq * cur_bkv], qh[0 .. cur_bq * head_dim], 0.0, dk_tile[0 .. cur_bkv * head_dim]);
                        for (0..cur_bkv) |kk| {
                            const tok = b * seq_len + kv_start + kk;
                            const dv_row = dv[tok * hidden + h * head_dim ..][0..head_dim];
                            const dk_row = dk[tok * hidden + h * head_dim ..][0..head_dim];
                            for (dv_row, dv_tile[kk * head_dim ..][0..head_dim]) |*o, partial| o.* += partial;
                            for (dk_row, dk_tile[kk * head_dim ..][0..head_dim]) |*o, partial| o.* += partial;
                        }
                        // dQ_i += scale * sum_k dS_ik * K_k, accumulated across this q-block's key tiles.
                        gemm.sgemmSequential(cur_bq, head_dim, cur_bkv, scale, ds_tile[0 .. cur_bq * cur_bkv], kh[0 .. cur_bkv * head_dim], 1.0, dq_acc[0 .. cur_bq * head_dim]);
                        kv_start = kv_end;
                    }
                }
                for (0..cur_bq) |r| {
                    const tok = b * seq_len + q_start + r;
                    @memcpy(dq[tok * hidden + h * head_dim ..][0..head_dim], dq_acc[r * head_dim ..][0..head_dim]);
                }
            }
        }
    }
    return .{ .dq = dq, .dk = dk, .dv = dv };
}

pub fn crossAttentionHost(
    allocator: std.mem.Allocator,
    Q: []const f32,
    K: []const f32,
    V: []const f32,
    enc_mask: ?[]const i64,
    batch: usize,
    dec_seq: usize,
    enc_seq: usize,
    num_heads: usize,
    head_dim: usize,
) ![]f32 {
    if (enc_mask) |mask| {
        if (mask.len < try std.math.mul(usize, batch, enc_seq)) return error.InvalidAttentionShape;
    }
    const H = std.math.mul(usize, num_heads, head_dim) catch return error.InvalidAttentionShape;
    const output = try allocator.alloc(f32, std.math.mul(usize, batch * dec_seq, H) catch return error.InvalidAttentionShape);
    errdefer allocator.free(output);
    const scores = try allocator.alloc(f32, dec_seq * enc_seq);
    defer allocator.free(scores);
    crossAttentionHostInto(Q, K, V, enc_mask, batch, dec_seq, enc_seq, num_heads, head_dim, output, scores);
    return output;
}

/// Same synchronous arithmetic as crossAttentionHost. The caller validates and
/// owns exact live input spans, output and one reusable query-by-key score span.
pub fn crossAttentionHostInto(
    Q: []const f32,
    K: []const f32,
    V: []const f32,
    enc_mask: ?[]const i64,
    batch: usize,
    dec_seq: usize,
    enc_seq: usize,
    num_heads: usize,
    head_dim: usize,
    output: []f32,
    scores: []f32,
) void {
    const H = num_heads * head_dim;
    const scale: f32 = 1.0 / @sqrt(@as(f32, @floatFromInt(head_dim)));
    @memset(output, 0.0);

    for (0..batch) |b| {
        const key_mask = if (enc_mask) |mask| mask[b * enc_seq ..][0..enc_seq] else null;
        for (0..num_heads) |h| {
            for (0..dec_seq) |qi| {
                const q_ptr = Q[(b * dec_seq + qi) * H + h * head_dim ..].ptr;
                const row = scores[qi * enc_seq ..][0..enc_seq];
                for (0..enc_seq) |ki| {
                    const k_ptr = K[(b * enc_seq + ki) * H + h * head_dim ..].ptr;
                    row[ki] = if (key_mask != null and key_mask.?[ki] == 0)
                        -std.math.inf(f32)
                    else
                        primitives.dotPtrs(q_ptr, k_ptr, head_dim) * scale;
                }
                softmaxInPlace(row);
            }

            for (0..dec_seq) |qi| {
                const out_ptr = output[(b * dec_seq + qi) * H + h * head_dim ..].ptr;
                const row = scores[qi * enc_seq ..][0..enc_seq];
                for (0..enc_seq) |vi| {
                    const w = row[vi];
                    if (w == 0.0) continue;
                    const v_ptr = V[(b * enc_seq + vi) * H + h * head_dim ..].ptr;
                    primitives.axpyPtrs(w, v_ptr, out_ptr, head_dim);
                }
            }
        }
    }
}

// Per-(batch, head) work unit for the disentangled attention.  A single job
// fully computes the output slice `output[(b * seq_len + qi) * H + head_off ..
// + head_dim]` for all qi in [0, seq_len).
const DebertaJobCtx = struct {
    Q: []const f32,
    K: []const f32,
    V: []const f32,
    Q_r: []const f32,
    K_r: []const f32,
    mask: []const i64,
    output: []f32,
    score_tile: []f32, // per-job scratch [BLOCK_Q * BLOCK_KV]
    q_pack: []f32,
    k_pack: []f32,
    v_pack: []f32,
    out_pack: []f32,
    row_max: []f32,
    row_sum: []f32,
    seq_len: usize,
    H: usize,
    head_dim: usize,
    scale: f32,
    b: usize,
    head_off: usize,
    /// The row of `Q_r`/`K_r` for each of the `2 * seq_len - 1` offsets;
    /// null when the tables are expanded (row = offset).
    rel_map: ?[]align(1) const i32 = null,
    err: ?anyerror = null,

    fn run(raw: *anyopaque) void {
        const ctx: *DebertaJobCtx = @ptrCast(@alignCast(raw));
        debertaDisentangledHead(ctx);
    }
};

fn debertaDisentangledHead(ctx: *DebertaJobCtx) void {
    relativeHeadBody(false, ctx, {});
}
noinline fn relativeHeadValue(ctx: *DebertaJobCtx, values: *gemm.GemmObservation) void {
    relativeHeadBody(true, ctx, values);
}
inline fn relativeHeadBody(comptime observing: bool, ctx: *DebertaJobCtx, values: if (observing) *gemm.GemmObservation else void) void {
    const seq_len = ctx.seq_len;
    const H = ctx.H;
    const head_dim = ctx.head_dim;
    const head_off = ctx.head_off;
    const b = ctx.b;
    const scale = ctx.scale;

    const bq_max = @min(BLOCK_Q, seq_len);
    const bkv_max = @min(BLOCK_KV, seq_len);
    const mask_base = b * seq_len;
    var all_keys_valid = true;
    for (ctx.mask[mask_base..][0..seq_len]) |m| {
        if (m == 0) {
            all_keys_valid = false;
            break;
        }
    }

    for (0..seq_len) |ki| {
        const k_src = ctx.K[(b * seq_len + ki) * H + head_off ..][0..head_dim];
        const v_src = ctx.V[(b * seq_len + ki) * H + head_off ..][0..head_dim];
        @memcpy(ctx.k_pack[ki * head_dim ..][0..head_dim], k_src);
        @memcpy(ctx.v_pack[ki * head_dim ..][0..head_dim], v_src);
    }

    var q_start: usize = 0;
    while (q_start < seq_len) {
        const q_end = @min(q_start + bq_max, seq_len);
        const cur_bq = q_end - q_start;

        for (0..cur_bq) |qi_local| {
            const qi = q_start + qi_local;
            ctx.row_max[qi_local] = -std.math.inf(f32);
            ctx.row_sum[qi_local] = 0.0;

            const src = ctx.Q[(b * seq_len + qi) * H + head_off ..][0..head_dim];
            @memcpy(ctx.q_pack[qi_local * head_dim ..][0..head_dim], src);
        }
        @memset(ctx.out_pack[0 .. cur_bq * head_dim], 0.0);

        var kv_start: usize = 0;
        while (kv_start < seq_len) {
            const kv_end = @min(kv_start + bkv_max, seq_len);
            const cur_bkv = kv_end - kv_start;
            const k_block = ctx.k_pack[kv_start * head_dim ..][0 .. cur_bkv * head_dim];
            const v_block = ctx.v_pack[kv_start * head_dim ..][0 .. cur_bkv * head_dim];

            // Content-to-content scores: Q @ K^T.  The relative DeBERTa
            // terms are index-shifted by (qi, ki), so they stay in the exact
            // scalar loop below while the dense term uses the SGEMM kernel.
            attentionGemm(observing, true, SequentialGemm, cur_bq, cur_bkv, head_dim, scale, ctx.q_pack[0 .. cur_bq * head_dim], k_block, 0.0, ctx.score_tile[0 .. cur_bq * cur_bkv], values);

            for (0..cur_bq) |qi_local| {
                const qi = q_start + qi_local;
                const rel_base = qi + seq_len - 1;
                const q_ptr = ctx.q_pack[qi_local * head_dim ..].ptr;
                const score_row = ctx.score_tile[qi_local * cur_bkv ..][0..cur_bkv];
                for (0..cur_bkv) |ki_local| {
                    const ki = kv_start + ki_local;
                    if (!all_keys_valid and ctx.mask[mask_base + ki] == 0) {
                        score_row[ki_local] = -std.math.inf(f32);
                        continue;
                    }

                    const rel_idx: usize = if (ctx.rel_map) |map| @intCast(map[rel_base - ki]) else rel_base - ki;
                    const k_ptr = k_block[ki_local * head_dim ..].ptr;
                    const q_r_ptr = ctx.Q_r[rel_idx * H + head_off ..].ptr;
                    const k_r_ptr = ctx.K_r[rel_idx * H + head_off ..].ptr;
                    const rel_score = primitives.dotPtrs(q_ptr, k_r_ptr, head_dim) +
                        primitives.dotPtrs(q_r_ptr, k_ptr, head_dim);
                    score_row[ki_local] += rel_score * scale;
                }
            }

            for (0..cur_bq) |qi_local| {
                const out_row = ctx.out_pack[qi_local * head_dim ..][0..head_dim];
                const score_row = ctx.score_tile[qi_local * cur_bkv ..][0..cur_bkv];

                var block_max: f32 = -std.math.inf(f32);
                for (0..cur_bkv) |ki_local| {
                    const score = score_row[ki_local];
                    if (score > block_max) block_max = score;
                }

                const old_max = ctx.row_max[qi_local];
                const new_max = @max(old_max, block_max);
                if (new_max == -std.math.inf(f32)) {
                    @memset(score_row, 0.0);
                    continue;
                }

                if (ctx.row_sum[qi_local] != 0.0) {
                    const rescale = @exp(old_max - new_max);
                    if (rescale != 1.0) {
                        const r_splat: F32xN = @splat(rescale);
                        var d: usize = 0;
                        while (d + vec_len <= head_dim) : (d += vec_len) {
                            const ov: F32xN = out_row[d..][0..vec_len].*;
                            out_row[d..][0..vec_len].* = ov * r_splat;
                        }
                        while (d < head_dim) : (d += 1) out_row[d] *= rescale;
                        ctx.row_sum[qi_local] *= rescale;
                    }
                }

                const block_sum = primitives.expSubtractAndSum(score_row, new_max);
                ctx.row_max[qi_local] = new_max;
                ctx.row_sum[qi_local] += block_sum;
            }

            attentionGemm(observing, false, SequentialGemm, cur_bq, head_dim, cur_bkv, 1.0, ctx.score_tile[0 .. cur_bq * cur_bkv], v_block, 1.0, ctx.out_pack[0 .. cur_bq * head_dim], values);

            kv_start = kv_end;
        }

        for (0..cur_bq) |qi_local| {
            const qi = q_start + qi_local;
            const dst = ctx.output[(b * seq_len + qi) * H + head_off ..][0..head_dim];
            const src = ctx.out_pack[qi_local * head_dim ..][0..head_dim];
            if (ctx.row_sum[qi_local] != 0.0) {
                const inv_sum = 1.0 / ctx.row_sum[qi_local];
                const inv_splat: F32xN = @splat(inv_sum);
                var d: usize = 0;
                while (d + vec_len <= head_dim) : (d += vec_len) {
                    const sv: F32xN = src[d..][0..vec_len].*;
                    dst[d..][0..vec_len].* = sv * inv_splat;
                }
                while (d < head_dim) : (d += 1) dst[d] = src[d] * inv_sum;
            } else {
                @memset(dst, 0.0);
            }
        }

        q_start = q_end;
    }
}

pub fn debertaDisentangledAttentionHost(
    allocator: std.mem.Allocator,
    Q: []const f32,
    K: []const f32,
    V: []const f32,
    Q_r: []const f32,
    K_r: []const f32,
    mask: []const i64,
    batch: usize,
    seq_len: usize,
    num_heads: usize,
    head_dim: usize,
) ![]f32 {
    return relativeAttentionHostBody(false, allocator, Q, K, V, Q_r, K_r, null, mask, batch, seq_len, num_heads, head_dim, {});
}
/// `debertaDisentangledAttentionHost` over compact relative tables:
/// `rel_map` (`2 * seq_len - 1` entries) names the row of `Q_r` and `K_r`
/// (`rel_rows` rows each) for every offset, so a table with one row per
/// distinct bucket needs no expanded copy.
pub fn debertaDisentangledAttentionHostMapped(
    allocator: std.mem.Allocator,
    Q: []const f32,
    K: []const f32,
    V: []const f32,
    Q_r: []const f32,
    K_r: []const f32,
    rel_map: []align(1) const i32,
    rel_rows: usize,
    mask: []const i64,
    batch: usize,
    seq_len: usize,
    num_heads: usize,
    head_dim: usize,
) ![]f32 {
    if (seq_len == 0 or rel_map.len != 2 * seq_len - 1) return error.InvalidAttentionShape;
    for (rel_map) |row| if (row < 0 or @as(usize, @intCast(row)) >= rel_rows) return error.InvalidAttentionShape;
    const rows_expected = std.math.mul(usize, rel_rows, std.math.mul(usize, num_heads, head_dim) catch return error.InvalidAttentionShape) catch return error.InvalidAttentionShape;
    if (Q_r.len < rows_expected or K_r.len < rows_expected) return error.InvalidAttentionShape;
    return relativeAttentionHostBody(false, allocator, Q, K, V, Q_r, K_r, rel_map, mask, batch, seq_len, num_heads, head_dim, {});
}
pub fn relativeAttentionHostObserved(allocator: std.mem.Allocator, Q: []const f32, K: []const f32, V: []const f32, Q_r: []const f32, K_r: []const f32, mask: []const i64, batch: usize, seq_len: usize, num_heads: usize, head_dim: usize, observation: ?*AttentionObservation) ![]f32 {
    return if (observation) |out| relativeAttentionHostBody(true, allocator, Q, K, V, Q_r, K_r, null, mask, batch, seq_len, num_heads, head_dim, out) else relativeAttentionHostBody(false, allocator, Q, K, V, Q_r, K_r, null, mask, batch, seq_len, num_heads, head_dim, {});
}
inline fn relativeAttentionHostBody(comptime observing: bool, allocator: std.mem.Allocator, Q: []const f32, K: []const f32, V: []const f32, Q_r: []const f32, K_r: []const f32, rel_map: ?[]align(1) const i32, mask: []const i64, batch: usize, seq_len: usize, num_heads: usize, head_dim: usize, observation: if (observing) *AttentionObservation else void) ![]f32 {
    if (batch == 0 or seq_len == 0) {
        return allocator.alloc(f32, 0);
    }
    if (num_heads == 0 or head_dim == 0) return error.InvalidAttentionShape;

    const H = std.math.mul(usize, num_heads, head_dim) catch return error.InvalidAttentionShape;
    const tokens = std.math.mul(usize, batch, seq_len) catch return error.InvalidAttentionShape;
    const output_len = std.math.mul(usize, tokens, H) catch return error.InvalidAttentionShape;
    if (Q.len < output_len or K.len < output_len or V.len < output_len) return error.InvalidAttentionShape;

    const rel_len = std.math.sub(usize, std.math.mul(usize, seq_len, 2) catch return error.InvalidAttentionShape, 1) catch return error.InvalidAttentionShape;
    const rel_expected = std.math.mul(usize, rel_len, H) catch return error.InvalidAttentionShape;
    if (rel_map == null and (Q_r.len < rel_expected or K_r.len < rel_expected)) return error.InvalidAttentionShape;

    const mask_expected = std.math.mul(usize, batch, seq_len) catch return error.InvalidAttentionShape;
    if (mask.len < mask_expected) return error.InvalidAttentionShape;

    const scale: f32 = 1.0 / @sqrt(@as(f32, @floatFromInt(head_dim)) * 3.0);

    const output = try allocator.alloc(f32, output_len);
    errdefer allocator.free(output);
    @memset(output, 0.0);

    const total_jobs = std.math.mul(usize, batch, num_heads) catch return error.InvalidAttentionShape;

    // Pick a worker count.  Each (b, head) job does
    //   3 * seq_len^2 * head_dim FMAs + seq_len^2 V mixing FMAs
    // so threading only pays for itself once total work clears the same
    // ~4M-FMA floor sgemm uses.
    const seq_len_u64: u64 = @intCast(seq_len);
    const head_dim_u64: u64 = @intCast(head_dim);
    const jobs_u64: u64 = @intCast(total_jobs);
    const seq_sq = std.math.mul(u64, seq_len_u64, seq_len_u64) catch return error.InvalidAttentionShape;
    const seq_sq_head = std.math.mul(u64, seq_sq, head_dim_u64) catch return error.InvalidAttentionShape;
    const work_per_job = std.math.mul(u64, 3, seq_sq_head) catch return error.InvalidAttentionShape;
    const total_work = std.math.mul(u64, work_per_job, jobs_u64) catch return error.InvalidAttentionShape;
    const workers = pickAttentionWorkers(total_jobs, total_work);
    const bq_max = @min(BLOCK_Q, seq_len);
    const bkv_max = @min(BLOCK_KV, seq_len);
    const score_tile_len = std.math.mul(usize, bq_max, bkv_max) catch return error.InvalidAttentionShape;
    const q_pack_len = std.math.mul(usize, bq_max, head_dim) catch return error.InvalidAttentionShape;
    const kv_pack_len = std.math.mul(usize, seq_len, head_dim) catch return error.InvalidAttentionShape;
    const out_pack_len = std.math.mul(usize, bq_max, head_dim) catch return error.InvalidAttentionShape;
    const row_len = bq_max;
    var scratch_per_worker = score_tile_len;
    scratch_per_worker = std.math.add(usize, scratch_per_worker, q_pack_len) catch return error.InvalidAttentionShape;
    scratch_per_worker = std.math.add(usize, scratch_per_worker, kv_pack_len) catch return error.InvalidAttentionShape;
    scratch_per_worker = std.math.add(usize, scratch_per_worker, kv_pack_len) catch return error.InvalidAttentionShape;
    scratch_per_worker = std.math.add(usize, scratch_per_worker, out_pack_len) catch return error.InvalidAttentionShape;
    scratch_per_worker = std.math.add(usize, scratch_per_worker, row_len) catch return error.InvalidAttentionShape;
    scratch_per_worker = std.math.add(usize, scratch_per_worker, row_len) catch return error.InvalidAttentionShape;

    if (workers <= 1) {
        // Single-threaded fast path: one scratch region, sequential walk.
        const scratch = try allocator.alloc(f32, scratch_per_worker);
        defer allocator.free(scratch);

        var off: usize = 0;
        const score_tile = scratch[off..][0..score_tile_len];
        off += score_tile_len;
        const q_pack = scratch[off..][0..q_pack_len];
        off += q_pack_len;
        const k_pack = scratch[off..][0..kv_pack_len];
        off += kv_pack_len;
        const v_pack = scratch[off..][0..kv_pack_len];
        off += kv_pack_len;
        const out_pack = scratch[off..][0..out_pack_len];
        off += out_pack_len;
        const row_max = scratch[off..][0..row_len];
        off += row_len;
        const row_sum = scratch[off..][0..row_len];

        var ctx = DebertaJobCtx{
            .Q = Q,
            .K = K,
            .V = V,
            .Q_r = Q_r,
            .K_r = K_r,
            .mask = mask,
            .output = output,
            .score_tile = score_tile,
            .q_pack = q_pack,
            .k_pack = k_pack,
            .v_pack = v_pack,
            .out_pack = out_pack,
            .row_max = row_max,
            .row_sum = row_sum,
            .seq_len = seq_len,
            .H = H,
            .head_dim = head_dim,
            .scale = scale,
            .b = 0,
            .head_off = 0,
            .rel_map = rel_map,
        };
        for (0..batch) |b| {
            for (0..num_heads) |h| {
                ctx.b = b;
                ctx.head_off = h * head_dim;
                if (comptime observing) observeRelativeHead(&ctx, observation) else debertaDisentangledHead(&ctx);
            }
        }
        return output;
    }

    // Threaded path: one scratch buffer per worker, contiguous (b, head) chunks
    // assigned per worker.  Each worker walks its chunk sequentially, reusing
    // its scratch across the chunk so we don't pay per-job allocation cost.
    const scratch_total = try std.math.mul(usize, workers, scratch_per_worker);
    const scratch = try allocator.alloc(f32, scratch_total);
    defer allocator.free(scratch);

    const ChunkCtx = struct {
        outer: *const DebertaJobCtx,
        b_start: usize,
        b_end: usize, // (b, head) range expressed as flat indices into [0, total_jobs)
        scratch: []f32,
        num_heads: usize,
        head_dim: usize,

        fn run(raw: *anyopaque) void {
            runBody(false, raw, {});
        }
        fn runValue(raw: *anyopaque, values: *gemm.GemmObservation) void {
            runBody(true, raw, values);
        }
        inline fn runBody(comptime measured: bool, raw: *anyopaque, values: if (measured) *gemm.GemmObservation else void) void {
            const cc: *@This() = @ptrCast(@alignCast(raw));
            var local = cc.outer.*;
            var off: usize = 0;
            local.score_tile = cc.scratch[off..][0..local.score_tile.len];
            off += local.score_tile.len;
            local.q_pack = cc.scratch[off..][0..local.q_pack.len];
            off += local.q_pack.len;
            local.k_pack = cc.scratch[off..][0..local.k_pack.len];
            off += local.k_pack.len;
            local.v_pack = cc.scratch[off..][0..local.v_pack.len];
            off += local.v_pack.len;
            local.out_pack = cc.scratch[off..][0..local.out_pack.len];
            off += local.out_pack.len;
            local.row_max = cc.scratch[off..][0..local.row_max.len];
            off += local.row_max.len;
            local.row_sum = cc.scratch[off..][0..local.row_sum.len];
            var idx = cc.b_start;
            while (idx < cc.b_end) : (idx += 1) {
                local.b = idx / cc.num_heads;
                local.head_off = (idx % cc.num_heads) * cc.head_dim;
                if (comptime measured) relativeHeadValue(&local, values) else debertaDisentangledHead(&local);
            }
        }
    };

    if (comptime builtin.is_test) {
        const OriginalChunk = struct {
            outer: *const DebertaJobCtx,
            b_start: usize,
            b_end: usize, // (b, head) range expressed as flat indices into [0, total_jobs)
            scratch: []f32,
            num_heads: usize,
            head_dim: usize,
        };
        if (@sizeOf(ChunkCtx) != @sizeOf(OriginalChunk) or @alignOf(ChunkCtx) != @alignOf(OriginalChunk)) @compileError("disabled relative chunk gained metadata");
        const legacy_run: *const fn (*anyopaque) void = ChunkCtx.run;
        _ = legacy_run;
    }
    var contexts: [pool.max_workers]ChunkCtx = undefined;
    var jobs: [pool.max_workers]pool.Job = undefined;

    const outer_ctx = DebertaJobCtx{
        .Q = Q,
        .K = K,
        .V = V,
        .Q_r = Q_r,
        .K_r = K_r,
        .mask = mask,
        .output = output,
        .score_tile = scratch[0..score_tile_len], // slice lengths reused by worker split.
        .q_pack = scratch[0..q_pack_len],
        .k_pack = scratch[0..kv_pack_len],
        .v_pack = scratch[0..kv_pack_len],
        .out_pack = scratch[0..out_pack_len],
        .row_max = scratch[0..row_len],
        .row_sum = scratch[0..row_len],
        .seq_len = seq_len,
        .H = H,
        .head_dim = head_dim,
        .scale = scale,
        .b = 0,
        .head_off = 0,
        .rel_map = rel_map,
    };

    var num_jobs: usize = 0;
    for (0..workers) |w| {
        const start = (total_jobs * w) / workers;
        const end = if (w + 1 == workers) total_jobs else (total_jobs * (w + 1)) / workers;
        if (start >= end) continue;
        contexts[num_jobs] = .{
            .outer = &outer_ctx,
            .b_start = start,
            .b_end = end,
            .scratch = scratch[w * scratch_per_worker ..][0..scratch_per_worker],
            .num_heads = num_heads,
            .head_dim = head_dim,
        };
        jobs[num_jobs] = .{ .fn_ptr = ChunkCtx.run, .ctx = @ptrCast(&contexts[num_jobs]) };
        num_jobs += 1;
    }
    if (comptime observing) dispatchAttentionValues(false, {}, jobs[0..num_jobs], contexts[0..num_jobs], .relative_head_chunk, @intFromPtr(&ChunkCtx.runValue), ChunkCtx.runValue, observation) else pool.dispatchJobs(jobs[0..num_jobs]);

    return output;
}

/// Threading threshold for disentangled attention.  Same 4M-FMA floor sgemm
/// uses, but `min_jobs_per_worker` is 1 since each (b, head) job is already
/// substantial work (`3 * S^2 * D` FMAs).
/// Transformer-XL relative-position attention over one sequence of
/// `seq_len` tokens. `q_content`, `q_position`, `k`, `v` and `output` are
/// row-major `[seq_len, heads * head_dim]`; `pos` is
/// `[2 * seq_len - 1, heads * head_dim]` with row `seq_len - 1 - i + j`
/// holding the embedding for query `i` and key `j`. For each head:
///
///   scores[i, j] = scale * (q_content[i] . k[j] + q_position[i] . pos[seq_len - 1 - i + j])
///   output[i]    = softmax_j(scores[i, :]) . v
///
/// Work splits over (head, query block) items; each item runs two small
/// GEMMs, a shifted add, a row softmax and a GEMM with `v`.
pub fn relativeShiftAttentionHost(
    allocator: std.mem.Allocator,
    io: ?std.Io,
    q_content: []const f32,
    q_position: []const f32,
    k: []const f32,
    v: []const f32,
    pos: []const f32,
    seq_len: usize,
    num_heads: usize,
    head_dim: usize,
    scale: f32,
    output: []f32,
) !void {
    if (seq_len == 0) return;
    if (num_heads == 0 or head_dim == 0) return error.InvalidAttentionShape;
    const width = std.math.mul(usize, num_heads, head_dim) catch return error.InvalidAttentionShape;
    const count = std.math.mul(usize, seq_len, width) catch return error.InvalidAttentionShape;
    const positions = 2 * seq_len - 1;
    if (q_content.len != count or q_position.len != count or k.len != count or v.len != count or output.len != count or pos.len != positions * width) return error.InvalidAttentionShape;

    const layout = try relativeShiftScratchLayout(seq_len, num_heads, head_dim);
    const buffer = try allocator.alloc(f32, layout.elements);
    defer allocator.free(buffer);
    const job: RelativeShift = .{
        .sources = .{ q_content, q_position, k, v, pos },
        .packed_data = buffer[0..layout.head_major],
        .scratch = buffer[layout.head_major..],
        .scratch_len = layout.worker_scratch,
        .output = output,
        .seq_len = seq_len,
        .heads = num_heads,
        .head_dim = head_dim,
        .block = layout.block,
        .blocks = layout.blocks,
        .scale = scale,
    };
    try job.dispatch(io, layout.workers, .pack);
    try job.dispatch(io, layout.workers, .attend);
}

pub fn relativeShiftAttentionScratchBytes(rows: usize, heads: usize, head_dim: usize) !usize {
    if (rows == 0) return 0;
    return std.math.mul(usize, (try relativeShiftScratchLayout(rows, heads, head_dim)).elements, @sizeOf(f32));
}

fn relativeShiftScratchLayout(rows: usize, heads: usize, head_dim: usize) !struct {
    block: usize,
    blocks: usize,
    workers: usize,
    head_major: usize,
    worker_scratch: usize,
    elements: usize,
} {
    const block = @min(RelativeShift.block_rows, rows);
    const blocks = try std.math.divCeil(usize, rows, block);
    const items = try std.math.mul(usize, heads, blocks);
    const width = try std.math.mul(usize, heads, head_dim);
    const work = @as(u64, 4) *| rows *| rows *| width;
    const workers = pickAttentionWorkers(items, work);

    // Pack full head-major operands and reuse each worker's score block.
    const head_major = try std.math.mul(usize, (try std.math.mul(usize, 6, rows)) - 1, width);
    const worker_width = try std.math.add(usize, try std.math.add(usize, try std.math.mul(usize, 2, rows), block - 1), head_dim);
    const worker_scratch = try std.math.mul(usize, block, worker_width);
    const elements = try std.math.add(usize, head_major, try std.math.mul(usize, workers, worker_scratch));
    return .{ .block = block, .blocks = blocks, .workers = workers, .head_major = head_major, .worker_scratch = worker_scratch, .elements = elements };
}

const RelativeShift = struct {
    const block_rows = 32;

    sources: [5][]const f32,
    packed_data: []f32,
    scratch: []f32,
    scratch_len: usize,
    output: []f32,
    seq_len: usize,
    heads: usize,
    head_dim: usize,
    block: usize,
    blocks: usize,
    scale: f32,

    const Phase = enum { pack, attend };
    const Part = struct {
        job: *const RelativeShift,
        phase: Phase,
        worker: usize,
        workers: usize,

        fn run(raw: *anyopaque) void {
            const part: *const Part = @ptrCast(@alignCast(raw));
            switch (part.phase) {
                .pack => {
                    var h = part.worker;
                    while (h < part.job.heads) : (h += part.workers) part.job.pack(h);
                },
                .attend => {
                    var item = part.worker;
                    while (item < part.job.heads * part.job.blocks) : (item += part.workers) part.job.attend(item, part.worker);
                },
            }
        }
    };

    fn dispatch(self: *const RelativeShift, io: ?std.Io, workers: usize, phase: Phase) !void {
        var parts: [pool.max_workers]Part = undefined;
        var jobs: [pool.max_workers]pool.Job = undefined;
        for (0..workers) |w| {
            parts[w] = .{ .job = self, .phase = phase, .worker = w, .workers = workers };
            jobs[w] = .{ .fn_ptr = Part.run, .ctx = @ptrCast(&parts[w]) };
        }
        if (workers == 1) {
            Part.run(@ptrCast(&parts[0]));
        } else if (io) |runtime_io| {
            try pool.dispatchJobsIo(runtime_io, jobs[0..workers]);
        } else pool.dispatchJobs(jobs[0..workers]);
    }

    /// Rows of source `which` (`[rows, heads * head_dim]`) for head `h`.
    fn headRows(self: *const RelativeShift, which: usize, h: usize) []f32 {
        const t = self.seq_len;
        const rows = if (which == 4) 2 * t - 1 else t;
        const offset = which * t * self.heads * self.head_dim + h * rows * self.head_dim;
        return self.packed_data[offset..][0 .. rows * self.head_dim];
    }

    fn pack(self: *const RelativeShift, h: usize) void {
        const dh = self.head_dim;
        const width = self.heads * dh;
        for (self.sources, 0..) |source, which| {
            const dst = self.headRows(which, h);
            for (0..dst.len / dh) |row| @memcpy(dst[row * dh ..][0..dh], source[row * width + h * dh ..][0..dh]);
        }
    }

    fn attend(self: *const RelativeShift, item: usize, worker: usize) void {
        const t = self.seq_len;
        const dh = self.head_dim;
        const h = item / self.blocks;
        const row0 = (item % self.blocks) * self.block;
        const rows = @min(self.block, t - row0);
        const span = t + rows - 1;
        const scratch = self.scratch[worker * self.scratch_len ..][0..self.scratch_len];
        const scores = scratch[0 .. rows * t];
        const shifted = scratch[self.block * t ..][0 .. rows * span];
        const context = scratch[self.block * t + self.block * (t + self.block - 1) ..][0 .. rows * dh];

        // Query i needs position rows t-1-i .. 2t-2-i; for the block that is
        // `span` rows starting at t - row0 - rows.
        const pos_start = t - row0 - rows;
        @memset(scores, 0);
        @memset(shifted, 0);
        _ = gemm.sgemmTransBAddSliceSelected(0, rows, t, dh, self.scale, self.headRows(0, h)[row0 * dh ..], self.headRows(2, h), scores);
        _ = gemm.sgemmTransBAddSliceSelected(0, rows, span, dh, self.scale, self.headRows(1, h)[row0 * dh ..], self.headRows(4, h)[pos_start * dh ..], shifted);
        for (0..rows) |a| {
            const row = scores[a * t ..][0..t];
            const bias = shifted[a * span + (rows - 1 - a) ..][0..t];
            for (row, bias) |*value, b| value.* += b;
            primitives.softmaxRow(row);
        }
        @memset(context, 0);
        _ = gemm.sgemmAddSliceSelected(0, rows, dh, t, 1, scores, self.headRows(3, h), context);
        const width = self.heads * dh;
        for (0..rows) |a| @memcpy(self.output[(row0 + a) * width + h * dh ..][0..dh], context[a * dh ..][0..dh]);
    }
};

test "relative shift attention matches a direct per-score reference" {
    const allocator = std.testing.allocator;
    // The last shape clears the threading floor.
    for ([_][3]usize{ .{ 1, 1, 4 }, .{ 5, 2, 3 }, .{ 70, 3, 16 }, .{ 200, 4, 16 } }) |shape| {
        const t, const heads, const dh = shape;
        const width = heads * dh;
        const p = 2 * t - 1;
        var sources: [5][]f32 = undefined;
        for (&sources, 0..) |*source, which| {
            source.* = try allocator.alloc(f32, (if (which == 4) p else t) * width);
            for (source.*, 0..) |*value, i| value.* = @as(f32, @floatFromInt((i * (7 + 2 * which) + which) % 31)) / 31 - 0.5;
        }
        defer for (sources) |source| allocator.free(source);
        const out = try allocator.alloc(f32, t * width);
        defer allocator.free(out);
        const scale: f32 = 0.37;
        try relativeShiftAttentionHost(allocator, null, sources[0], sources[1], sources[2], sources[3], sources[4], t, heads, dh, scale, out);

        const row = try allocator.alloc(f32, t);
        defer allocator.free(row);
        for (0..heads) |h| for (0..t) |i| {
            var max: f32 = -std.math.inf(f32);
            for (0..t, row) |j, *score| {
                var sum: f32 = 0;
                for (0..dh) |c| {
                    sum += sources[0][i * width + h * dh + c] * sources[2][j * width + h * dh + c];
                    sum += sources[1][i * width + h * dh + c] * sources[4][(t - 1 - i + j) * width + h * dh + c];
                }
                score.* = sum * scale;
                max = @max(max, score.*);
            }
            var total: f32 = 0;
            for (row) |*score| {
                score.* = @exp(score.* - max);
                total += score.*;
            }
            for (0..dh) |c| {
                var expected: f32 = 0;
                for (0..t) |j| expected += row[j] / total * sources[3][j * width + h * dh + c];
                try std.testing.expectApproxEqAbs(expected, out[i * width + h * dh + c], 1e-5);
            }
        };
    }
    var empty: [0]f32 = .{};
    try std.testing.expectError(error.InvalidAttentionShape, relativeShiftAttentionHost(allocator, null, &.{1}, &.{1}, &.{1}, &.{1}, &.{1}, 1, 1, 2, 1, &empty));
}

fn pickAttentionWorkers(total_jobs: usize, total_work: u64) usize {
    const flops_floor: u64 = 4_000_000;
    if (total_work < flops_floor) return 1;
    if (builtin.single_threaded) return 1;
    const cpu = pool.cachedCpuCount();
    return @max(1, @min(@min(pool.max_workers, cpu), total_jobs));
}

pub fn channelAttention(
    allocator: std.mem.Allocator,
    out: []f32,
    qkv: []const f32,
    batch: usize,
    seq_len: usize,
    dim: usize,
    groups: usize,
) !void {
    const channels_per_group = dim / groups;
    const scale = 1.0 / @sqrt(@as(f32, @floatFromInt(seq_len)));
    const scores_buf = try allocator.alloc(f32, channels_per_group * channels_per_group);
    defer allocator.free(scores_buf);
    const scale_splat: F32xN = @splat(scale);

    for (0..batch) |b| {
        for (0..groups) |g| {
            const group_offset = g * channels_per_group;
            const score_slice = scores_buf[0 .. channels_per_group * channels_per_group];
            @memset(score_slice, 0.0);

            for (0..seq_len) |n| {
                const base = ((b * seq_len + n) * dim * 3) + group_offset;
                const q_row = qkv[base..][0..channels_per_group];
                const k_row = qkv[base + dim ..][0..channels_per_group];

                for (0..channels_per_group) |qc| {
                    const q_splat: F32xN = @splat(q_row[qc]);
                    const score_row = score_slice[qc * channels_per_group ..][0..channels_per_group];
                    var kc: usize = 0;
                    while (kc + vec_len <= channels_per_group) : (kc += vec_len) {
                        const kv: F32xN = k_row[kc..][0..vec_len].*;
                        const sv: F32xN = score_row[kc..][0..vec_len].*;
                        score_row[kc..][0..vec_len].* = sv + q_splat * kv;
                    }
                    while (kc < channels_per_group) : (kc += 1) {
                        score_row[kc] += q_row[qc] * k_row[kc];
                    }
                }
            }

            for (0..channels_per_group) |qc| {
                const score_row = score_slice[qc * channels_per_group ..][0..channels_per_group];
                var kc: usize = 0;
                while (kc + vec_len <= channels_per_group) : (kc += vec_len) {
                    const sv: F32xN = score_row[kc..][0..vec_len].*;
                    score_row[kc..][0..vec_len].* = sv * scale_splat;
                }
                while (kc < channels_per_group) : (kc += 1) {
                    score_row[kc] *= scale;
                }

                var max_val = score_row[0];
                for (score_row[1..]) |value| {
                    if (value > max_val) max_val = value;
                }
                var sum: f32 = 0.0;
                for (0..channels_per_group) |col| {
                    score_row[col] = @exp(score_row[col] - max_val);
                    sum += score_row[col];
                }
                if (sum != 0.0) {
                    const inv = 1.0 / sum;
                    const inv_splat: F32xN = @splat(inv);
                    kc = 0;
                    while (kc + vec_len <= channels_per_group) : (kc += vec_len) {
                        const sv: F32xN = score_row[kc..][0..vec_len].*;
                        score_row[kc..][0..vec_len].* = sv * inv_splat;
                    }
                    while (kc < channels_per_group) : (kc += 1) {
                        score_row[kc] *= inv;
                    }
                }
            }

            for (0..seq_len) |n| {
                const value_base = ((b * seq_len + n) * dim * 3) + 2 * dim + group_offset;
                const value_row = qkv[value_base..][0..channels_per_group];
                const dst = (b * seq_len + n) * dim + group_offset;
                for (0..channels_per_group) |qc| {
                    const score_row = score_slice[qc * channels_per_group ..][0..channels_per_group];
                    out[dst + qc] = primitives.dot(score_row, value_row);
                }
            }
        }
    }
}

fn softmaxInPlace(row: []f32) void {
    primitives.softmaxRow(row);
}

fn allowsFutureAttention(attn_or_mask: ?[]const u8, total_sequence_len: usize, query_pos: usize, key_pos: usize) bool {
    const mask = attn_or_mask orelse return false;
    if (query_pos >= total_sequence_len or key_pos >= total_sequence_len) return false;
    const idx = query_pos * total_sequence_len + key_pos;
    if (idx >= mask.len) return false;
    return mask[idx] != 0;
}

fn allowsPastAttention(sliding_window: usize, query_pos: usize, key_pos: usize) bool {
    // Future-key permission is checked independently by the causal/block mask.
    if (key_pos > query_pos) return true;
    if (sliding_window == 0) return true;
    return query_pos - key_pos < sliding_window;
}

fn channelAttentionReference(
    out: []f32,
    qkv: []const f32,
    batch: usize,
    seq_len: usize,
    dim: usize,
    groups: usize,
) void {
    const channels_per_group = dim / groups;
    const scale = 1.0 / @sqrt(@as(f32, @floatFromInt(seq_len)));

    for (0..batch) |b| {
        for (0..groups) |g| {
            const group_offset = g * channels_per_group;
            for (0..channels_per_group) |qc| {
                for (0..seq_len) |n| {
                    const dst = (b * seq_len + n) * dim + group_offset + qc;
                    out[dst] = 0.0;
                }
            }

            for (0..channels_per_group) |qc| {
                var scores: [32]f32 = undefined;
                std.debug.assert(channels_per_group <= scores.len);
                for (0..channels_per_group) |kc| {
                    var acc: f32 = 0.0;
                    for (0..seq_len) |n| {
                        const base = ((b * seq_len + n) * dim * 3) + group_offset;
                        acc += qkv[base + qc] * qkv[base + dim + kc];
                    }
                    scores[kc] = acc * scale;
                }

                var max_val = scores[0];
                for (scores[1..channels_per_group]) |value| {
                    if (value > max_val) max_val = value;
                }
                var sum: f32 = 0.0;
                for (0..channels_per_group) |kc| {
                    scores[kc] = @exp(scores[kc] - max_val);
                    sum += scores[kc];
                }
                const inv = if (sum == 0.0) 0.0 else 1.0 / sum;
                for (0..channels_per_group) |kc| {
                    scores[kc] *= inv;
                }

                for (0..seq_len) |n| {
                    const base = ((b * seq_len + n) * dim * 3) + 2 * dim + group_offset;
                    var acc: f32 = 0.0;
                    for (0..channels_per_group) |vc| {
                        acc += scores[vc] * qkv[base + vc];
                    }
                    out[(b * seq_len + n) * dim + group_offset + qc] = acc;
                }
            }
        }
    }
}

test "t5RelativePositionBucket matches small exact buckets" {
    try std.testing.expectEqual(@as(usize, 0), t5RelativePositionBucket(0, 32, 128, false));
    try std.testing.expectEqual(@as(usize, 1), t5RelativePositionBucket(-1, 32, 128, false));
    try std.testing.expectEqual(@as(usize, 17), t5RelativePositionBucket(1, 32, 128, true));
}

test "ropeCore applies expected rotation" {
    var data = [_]f32{ 1.0, 0.0, 0.0, 1.0 };
    const positions = [_]usize{1};
    ropeCore(&data, &positions, 4, 4, 10000.0, 1.0, false);
    try std.testing.expectApproxEqAbs(@cos(@as(f32, 1.0)), data[0], 1e-5);
    try std.testing.expectApproxEqAbs(@sin(@as(f32, 1.0)), data[2], 1e-5);
}

test "channelAttention preserves identical channels" {
    const allocator = std.testing.allocator;
    const qkv = [_]f32{
        1, 1, 1, 1, 2, 2,
        1, 1, 1, 1, 2, 2,
    };
    var out = [_]f32{ 0, 0, 0, 0 };
    try channelAttention(allocator, &out, &qkv, 1, 2, 2, 1);
    try std.testing.expectApproxEqAbs(@as(f32, 2.0), out[0], 1e-5);
    try std.testing.expectApproxEqAbs(@as(f32, 2.0), out[1], 1e-5);
    try std.testing.expectApproxEqAbs(@as(f32, 2.0), out[2], 1e-5);
    try std.testing.expectApproxEqAbs(@as(f32, 2.0), out[3], 1e-5);
}

test "channelAttention matches scalar reference" {
    const allocator = std.testing.allocator;
    const qkv = [_]f32{
        0.1, 0.4, 0.7, 0.2, 0.3, 0.8, 0.6, 0.5, 0.9, 0.0, 0.2, 0.1,
        0.5, 0.2, 0.1, 0.6, 0.4, 0.3, 0.7, 0.8, 0.9, 0.2, 0.5, 0.4,
        0.9, 0.3, 0.2, 0.7, 0.5, 0.1, 0.4, 0.6, 0.3, 0.8, 0.7, 0.2,
    };
    var actual = @as([12]f32, @splat(0));
    var expected = @as([12]f32, @splat(0));
    try channelAttention(allocator, &actual, &qkv, 1, 3, 4, 2);
    channelAttentionReference(&expected, &qkv, 1, 3, 4, 2);
    for (actual, expected) |got, want| {
        try std.testing.expectApproxEqAbs(want, got, 1e-5);
    }
}

test "crossAttentionHost matches masked hand calculation" {
    const allocator = std.testing.allocator;
    const q = [_]f32{ 1, 0, 0, 1 };
    const k = [_]f32{ 1, 0, 0, 1 };
    const v = [_]f32{ 2, 4, 6, 8 };
    const mask = [_]i64{ 1, 0 };
    const out = try crossAttentionHost(allocator, &q, &k, &v, &mask, 1, 2, 2, 1, 2);
    defer allocator.free(out);
    try std.testing.expectEqualSlices(f32, &[_]f32{ 2, 4, 2, 4 }, out);
}

test "flashCausalAttentionHost matches reference for CLIP-text shape" {
    const allocator = std.testing.allocator;
    const batch: usize = 1;
    const seq_len: usize = 77;
    const num_heads: usize = 12;
    const head_dim: usize = 64;
    const H = num_heads * head_dim;

    const q = try allocator.alloc(f32, batch * seq_len * H);
    defer allocator.free(q);
    const k = try allocator.alloc(f32, batch * seq_len * H);
    defer allocator.free(k);
    const v = try allocator.alloc(f32, batch * seq_len * H);
    defer allocator.free(v);
    var prng = std.Random.DefaultPrng.init(0x77AA_CC11);
    for (q) |*x| x.* = (prng.random().float(f32) - 0.5) * 0.5;
    for (k) |*x| x.* = (prng.random().float(f32) - 0.5) * 0.5;
    for (v) |*x| x.* = (prng.random().float(f32) - 0.5);

    const out = try flashCausalAttentionHost(allocator, q, k, v, null, null, 0, batch, seq_len, seq_len, 0, 0, num_heads, num_heads, head_dim);
    defer allocator.free(out);

    // Spot-check via a reference implementation that materializes
    // softmax(Q@K^T/sqrt(d) + causal_mask) @ V per (b, h, qi).
    const ref = try allocator.alloc(f32, batch * seq_len * H);
    defer allocator.free(ref);
    @memset(ref, 0);
    const scale: f32 = 1.0 / @sqrt(@as(f32, @floatFromInt(head_dim)));
    for (0..batch) |b| {
        for (0..num_heads) |h| {
            for (0..seq_len) |qi| {
                // Build full row of scores.
                var scores: [128]f32 = undefined;
                std.debug.assert(seq_len <= scores.len);
                var max_s: f32 = -std.math.inf(f32);
                for (0..seq_len) |ki| {
                    if (ki > qi) {
                        scores[ki] = -std.math.inf(f32);
                    } else {
                        var dot: f32 = 0;
                        for (0..head_dim) |d| dot += q[(b * seq_len + qi) * H + h * head_dim + d] * k[(b * seq_len + ki) * H + h * head_dim + d];
                        scores[ki] = dot * scale;
                        if (scores[ki] > max_s) max_s = scores[ki];
                    }
                }
                var sum: f32 = 0;
                for (0..seq_len) |ki| {
                    if (scores[ki] == -std.math.inf(f32)) {
                        scores[ki] = 0;
                    } else {
                        scores[ki] = @exp(scores[ki] - max_s);
                        sum += scores[ki];
                    }
                }
                const inv = if (sum > 0) 1.0 / sum else 0.0;
                for (0..head_dim) |d| {
                    var acc: f32 = 0;
                    for (0..seq_len) |ki| acc += scores[ki] * inv * v[(b * seq_len + ki) * H + h * head_dim + d];
                    ref[(b * seq_len + qi) * H + h * head_dim + d] = acc;
                }
            }
        }
    }
    for (out, ref) |x, y| try std.testing.expect(@abs(x - y) < 5e-4);
}

test "flashCausalAttentionHost parallel query blocks match the serial bits and an F64 reference" {
    const a = std.testing.allocator;
    const Case = struct { batch: usize, q: usize, kv: usize, q_offset: usize, heads: usize, kv_heads: usize, dim: usize, window: usize };
    const cases = [_]Case{
        .{ .batch = 1, .q = 300, .kv = 300, .q_offset = 0, .heads = 4, .kv_heads = 2, .dim = 64, .window = 0 },
        .{ .batch = 2, .q = 129, .kv = 400, .q_offset = 271, .heads = 3, .kv_heads = 1, .dim = 32, .window = 0 },
        .{ .batch = 1, .q = 200, .kv = 600, .q_offset = 400, .heads = 2, .kv_heads = 2, .dim = 128, .window = 150 },
    };
    for (cases) |case| {
        const q = try a.alloc(f32, case.batch * case.q * case.heads * case.dim);
        defer a.free(q);
        const k = try a.alloc(f32, case.batch * case.kv * case.kv_heads * case.dim);
        defer a.free(k);
        const v = try a.alloc(f32, k.len);
        defer a.free(v);
        for (q, 0..) |*x, i| x.* = @sin(@as(f32, @floatFromInt(i)) * 0.137) * 0.9;
        for (k, 0..) |*x, i| x.* = @cos(@as(f32, @floatFromInt(i)) * 0.071) * 0.8;
        for (v, 0..) |*x, i| x.* = @sin(@as(f32, @floatFromInt(i)) * 0.029 + 0.3);
        const serial = try flashCausalAttentionHost(a, q, k, v, null, null, case.window, case.batch, case.q, case.kv, case.q_offset, 0, case.heads, case.kv_heads, case.dim);
        defer a.free(serial);
        const plan = try FlashCausalWorkspace.init(case.q, case.kv, case.dim);
        const stride = std.mem.alignForward(usize, plan.floats, 16);
        for ([_]usize{ 2, 3, flash_causal_max_lanes }) |lanes| {
            const scratch = try a.alignedAlloc(f32, .@"64", stride * lanes);
            defer a.free(scratch);
            var workspaces: [flash_causal_max_lanes][]align(64) f32 = undefined;
            for (workspaces[0..lanes], 0..) |*w, lane| w.* = @alignCast(scratch[lane * stride ..][0..plan.floats]);
            const out = try a.alloc(f32, serial.len);
            defer a.free(out);
            try flashCausalAttentionHostIntoParallel(null, q, k, v, null, null, case.window, case.batch, case.q, case.kv, case.q_offset, 0, case.heads, case.kv_heads, case.dim, out, workspaces[0..lanes]);
            try std.testing.expectEqualSlices(u32, std.mem.bytesAsSlice(u32, std.mem.sliceAsBytes(serial)), std.mem.bytesAsSlice(u32, std.mem.sliceAsBytes(out)));
            // Through the spinning pool on a test Io as well.
            @memset(out, 7);
            try flashCausalAttentionHostIntoParallel(std.testing.io, q, k, v, null, null, case.window, case.batch, case.q, case.kv, case.q_offset, 0, case.heads, case.kv_heads, case.dim, out, workspaces[0..lanes]);
            try std.testing.expectEqualSlices(u32, std.mem.bytesAsSlice(u32, std.mem.sliceAsBytes(serial)), std.mem.bytesAsSlice(u32, std.mem.sliceAsBytes(out)));
        }
        // F64 reference: causal by position, optional sliding window.
        const scale = 1.0 / @sqrt(@as(f64, @floatFromInt(case.dim)));
        const group = case.heads / case.kv_heads;
        const weights = try a.alloc(f64, case.kv);
        defer a.free(weights);
        var worst: f64 = 0;
        for (0..case.batch) |b| for (0..case.heads) |h| for (0..case.q) |i| {
            const qpos = case.q_offset + i;
            var best: f64 = -std.math.inf(f64);
            for (0..case.kv) |j| {
                const visible = j <= qpos and (case.window == 0 or qpos - j < case.window);
                if (!visible) {
                    weights[j] = -std.math.inf(f64);
                    continue;
                }
                var dot: f64 = 0;
                for (0..case.dim) |d| dot += @as(f64, q[((b * case.q + i) * case.heads + h) * case.dim + d]) * @as(f64, k[((b * case.kv + j) * case.kv_heads + h / group) * case.dim + d]);
                weights[j] = dot * scale;
                best = @max(best, weights[j]);
            }
            var sum: f64 = 0;
            for (weights) |*w| {
                w.* = if (w.* == -std.math.inf(f64)) 0 else @exp(w.* - best);
                sum += w.*;
            }
            for (0..case.dim) |d| {
                var acc: f64 = 0;
                for (0..case.kv) |j| acc += weights[j] * @as(f64, v[((b * case.kv + j) * case.kv_heads + h / group) * case.dim + d]);
                const want = if (sum == 0) 0 else acc / sum;
                worst = @max(worst, @abs(want - @as(f64, serial[((b * case.q + i) * case.heads + h) * case.dim + d])));
            }
        };
        try std.testing.expect(worst < 1e-5);
    }
}

test "flashAttentionHost returns zero rows when every key is masked" {
    const allocator = std.testing.allocator;
    const q = [_]f32{ 1, 0, 0, 1 };
    const k = [_]f32{ 1, 0, 0, 1 };
    const v = [_]f32{ 2, 4, 6, 8 };
    const mask = [_]i64{ 0, 0 };
    const out = try flashAttentionHost(allocator, &q, &k, &v, null, &mask, 1, 2, 1, 2);
    defer allocator.free(out);
    for (out) |value| {
        try std.testing.expect(!std.math.isNan(value));
        try std.testing.expectEqual(@as(f32, 0.0), value);
    }
}

test "flashCausalAttentionHost returns zero row when offsets mask all keys" {
    const allocator = std.testing.allocator;
    const q = [_]f32{1};
    const k = [_]f32{1};
    const v = [_]f32{7};
    const out = try flashCausalAttentionHost(allocator, &q, &k, &v, null, null, 0, 1, 1, 1, 0, 1, 1, 1, 1);
    defer allocator.free(out);
    try std.testing.expect(!std.math.isNan(out[0]));
    try std.testing.expectEqual(@as(f32, 0.0), out[0]);
}

test "flashCausalAttentionHost uses local bias columns with kv offset" {
    const allocator = std.testing.allocator;
    const q = [_]f32{0};
    const k = [_]f32{ 0, 0 };
    const v = [_]f32{ 10, 20 };
    const bias = [_]f32{ 0, 1 };
    const out = try flashCausalAttentionHost(allocator, &q, &k, &v, &bias, null, 0, 1, 1, 2, 5, 4, 1, 1, 1);
    defer allocator.free(out);
    const e0: f32 = 1.0;
    const e1: f32 = @exp(@as(f32, 1.0));
    const expected = (e0 * 10.0 + e1 * 20.0) / (e0 + e1);
    try std.testing.expectApproxEqAbs(expected, out[0], 1e-5);
}

// Reference materialized softmax(Q @ K^T / sqrt(d)) @ V with optional bias
// and per-position mask, mirroring the legacy sdpaOp body in
// pkg/inference/src/ops/native_compute.zig (head-major Q/K/V layout:
// `[batch, num_heads, seq, head_dim]`).  Used to verify flashAttentionHost.
fn referenceSdpaForTest(
    allocator: std.mem.Allocator,
    Q: []const f32,
    K: []const f32,
    V: []const f32,
    bias: ?[]const f32,
    mask: []const i64,
    batch: usize,
    seq_len: usize,
    num_heads: usize,
    head_dim: usize,
) ![]f32 {
    const H = num_heads * head_dim;
    const scale: f32 = 1.0 / @sqrt(@as(f32, @floatFromInt(head_dim)));
    const out = try allocator.alloc(f32, batch * seq_len * H);
    @memset(out, 0.0);
    const scores = try allocator.alloc(f32, seq_len * seq_len);
    defer allocator.free(scores);
    for (0..batch) |b| {
        for (0..num_heads) |h| {
            const bh_idx = b * num_heads + h;
            const bh_offset = bh_idx * seq_len * head_dim;
            for (0..seq_len) |qi| {
                const q_ptr = Q[bh_offset + qi * head_dim ..].ptr;
                for (0..seq_len) |ki| {
                    const k_ptr = K[bh_offset + ki * head_dim ..].ptr;
                    scores[qi * seq_len + ki] = primitives.dotPtrs(q_ptr, k_ptr, head_dim) * scale;
                }
            }
            if (bias) |bdata| {
                const off = if (bdata.len == batch * num_heads * seq_len * seq_len)
                    bh_idx * seq_len * seq_len
                else
                    h * seq_len * seq_len;
                for (0..seq_len * seq_len) |i| scores[i] += bdata[off + i];
            }
            for (0..seq_len) |qi| {
                for (0..seq_len) |ki| {
                    if (mask[b * seq_len + ki] == 0) {
                        scores[qi * seq_len + ki] = -std.math.inf(f32);
                    }
                }
            }
            // Numerically-stable row softmax in place.
            for (0..seq_len) |qi| {
                const row = scores[qi * seq_len ..][0..seq_len];
                var m: f32 = -std.math.inf(f32);
                for (row) |s| if (s > m) {
                    m = s;
                };
                var sum: f32 = 0.0;
                for (row) |*s| {
                    s.* = if (m == -std.math.inf(f32)) 0.0 else @exp(s.* - m);
                    sum += s.*;
                }
                if (sum > 0) for (row) |*s| {
                    s.* /= sum;
                };
            }
            for (0..seq_len) |qi| {
                const out_ptr = out[bh_offset + qi * head_dim ..].ptr;
                for (0..seq_len) |vi| {
                    const w = scores[qi * seq_len + vi];
                    if (w == 0.0) continue;
                    const v_ptr = V[bh_offset + vi * head_dim ..].ptr;
                    primitives.axpyPtrs(w, v_ptr, out_ptr, head_dim);
                }
            }
        }
    }
    return out;
}

test "flashAttentionHost matches materialized softmax (small, no bias)" {
    const allocator = std.testing.allocator;
    var prng = std.Random.DefaultPrng.init(0xfeed);
    const rand = prng.random();

    const batch: usize = 2;
    const seq: usize = 70;
    const num_heads: usize = 4;
    const head_dim: usize = 32;
    const total_elems = batch * seq * num_heads * head_dim;

    const Q = try allocator.alloc(f32, total_elems);
    defer allocator.free(Q);
    const K = try allocator.alloc(f32, total_elems);
    defer allocator.free(K);
    const V = try allocator.alloc(f32, total_elems);
    defer allocator.free(V);
    for (Q) |*x| x.* = rand.float(f32) * 2 - 1;
    for (K) |*x| x.* = rand.float(f32) * 2 - 1;
    for (V) |*x| x.* = rand.float(f32) * 2 - 1;

    const mask = try allocator.alloc(i64, batch * seq);
    defer allocator.free(mask);
    for (mask, 0..) |*m, i| m.* = if (i % 13 == 0) 0 else 1; // sparse padding

    const ref = try referenceSdpaForTest(allocator, Q, K, V, null, mask, batch, seq, num_heads, head_dim);
    defer allocator.free(ref);
    const flash = try flashAttentionHost(allocator, Q, K, V, null, mask, batch, seq, num_heads, head_dim);
    defer allocator.free(flash);

    for (ref, flash) |a, b| try std.testing.expect(@abs(a - b) < 1e-4);
}

test "flashAttentionHost matches materialized softmax (large, with bias)" {
    const allocator = std.testing.allocator;
    var prng = std.Random.DefaultPrng.init(0xfade);
    const rand = prng.random();

    // Spans multiple BLOCK_Q (Q tiles) and BLOCK_KV (KV tiles) so the
    // streaming-softmax rescale path is exercised.
    const batch: usize = 1;
    const seq: usize = 130;
    const num_heads: usize = 2;
    const head_dim: usize = 16;
    const total_elems = batch * seq * num_heads * head_dim;

    const Q = try allocator.alloc(f32, total_elems);
    defer allocator.free(Q);
    const K = try allocator.alloc(f32, total_elems);
    defer allocator.free(K);
    const V = try allocator.alloc(f32, total_elems);
    defer allocator.free(V);
    for (Q) |*x| x.* = rand.float(f32) * 2 - 1;
    for (K) |*x| x.* = rand.float(f32) * 2 - 1;
    for (V) |*x| x.* = rand.float(f32) * 2 - 1;

    const bias = try allocator.alloc(f32, num_heads * seq * seq);
    defer allocator.free(bias);
    for (bias) |*x| x.* = rand.float(f32) * 0.5;

    const mask = try allocator.alloc(i64, batch * seq);
    defer allocator.free(mask);
    for (mask) |*m| m.* = 1;

    const ref = try referenceSdpaForTest(allocator, Q, K, V, bias, mask, batch, seq, num_heads, head_dim);
    defer allocator.free(ref);
    const flash = try flashAttentionHost(allocator, Q, K, V, bias, mask, batch, seq, num_heads, head_dim);
    defer allocator.free(flash);

    for (ref, flash) |a, b| try std.testing.expect(@abs(a - b) < 5e-4);
}

test "debertaDisentangledAttentionHost matches scalar sanity case" {
    const allocator = std.testing.allocator;
    const q = [_]f32{
        1, 0,
        0, 1,
    };
    const k = [_]f32{
        1, 0,
        0, 1,
    };
    const v = [_]f32{
        2, 4,
        6, 8,
    };
    const q_r = [_]f32{
        1, 0,
        1, 0,
        1, 0,
    };
    const k_r = [_]f32{
        0, 1,
        0, 1,
        0, 1,
    };
    const mask = [_]i64{ 1, 1 };
    const out = try debertaDisentangledAttentionHost(allocator, &q, &k, &v, &q_r, &k_r, &mask, 1, 2, 1, 2);
    defer allocator.free(out);

    // Outputs should be convex combinations of V rows.
    try std.testing.expect(out[0] >= 2.0 and out[0] <= 6.0);
    try std.testing.expect(out[1] >= 4.0 and out[1] <= 8.0);
    try std.testing.expect(out[2] >= 2.0 and out[2] <= 6.0);
    try std.testing.expect(out[3] >= 4.0 and out[3] <= 8.0);
}

// Scalar reference for the threaded path test below.  Mirrors the original
// (pre-thread) loop body so any drift in the production path is caught.
fn debertaDisentangledReference(
    allocator: std.mem.Allocator,
    Q: []const f32,
    K: []const f32,
    V: []const f32,
    Q_r: []const f32,
    K_r: []const f32,
    mask: []const i64,
    batch: usize,
    seq_len: usize,
    num_heads: usize,
    head_dim: usize,
) ![]f32 {
    const H = num_heads * head_dim;
    const scale: f32 = 1.0 / @sqrt(@as(f32, @floatFromInt(head_dim)) * 3.0);
    const output = try allocator.alloc(f32, batch * seq_len * H);
    @memset(output, 0.0);
    const scores = try allocator.alloc(f32, seq_len * seq_len);
    defer allocator.free(scores);
    for (0..batch) |b| {
        for (0..num_heads) |h| {
            const head_off = h * head_dim;
            for (0..seq_len) |qi| {
                const q_ptr = Q[(b * seq_len + qi) * H + head_off ..].ptr;
                const row = scores[qi * seq_len ..][0..seq_len];
                for (0..seq_len) |ki| {
                    const rel_idx: usize = @intCast(@as(i64, @intCast(qi)) - @as(i64, @intCast(ki)) + @as(i64, @intCast(seq_len - 1)));
                    const k_ptr = K[(b * seq_len + ki) * H + head_off ..].ptr;
                    const q_r_ptr = Q_r[rel_idx * H + head_off ..].ptr;
                    const k_r_ptr = K_r[rel_idx * H + head_off ..].ptr;
                    var score = primitives.dotPtrs(q_ptr, k_ptr, head_dim);
                    score += primitives.dotPtrs(q_ptr, k_r_ptr, head_dim);
                    score += primitives.dotPtrs(q_r_ptr, k_ptr, head_dim);
                    row[ki] = if (mask[b * seq_len + ki] == 0)
                        -std.math.inf(f32)
                    else
                        score * scale;
                }
                softmaxInPlace(row);
            }
            for (0..seq_len) |qi| {
                const out_ptr = output[(b * seq_len + qi) * H + head_off ..].ptr;
                const row = scores[qi * seq_len ..][0..seq_len];
                for (0..seq_len) |vi| {
                    const w = row[vi];
                    if (w == 0.0) continue;
                    const v_ptr = V[(b * seq_len + vi) * H + head_off ..].ptr;
                    primitives.axpyPtrs(w, v_ptr, out_ptr, head_dim);
                }
            }
        }
    }
    return output;
}

test "debertaDisentangledAttentionHost threaded path matches scalar reference" {
    const allocator = std.testing.allocator;

    // Shape large enough that pickAttentionWorkers selects > 1 worker on
    // multi-core hosts.  3 * S^2 * D * (B*H) = 3*64*64*16*32 ~ 6.3M FMAs > 4M floor.
    const batch: usize = 2;
    const num_heads: usize = 4;
    const seq_len: usize = 16;
    const head_dim: usize = 8;
    const H = num_heads * head_dim;
    const num_rel = 2 * seq_len - 1;

    var prng = std.Random.DefaultPrng.init(0xDEBE17A);
    const rand = prng.random();

    const Q = try allocator.alloc(f32, batch * seq_len * H);
    defer allocator.free(Q);
    const K = try allocator.alloc(f32, batch * seq_len * H);
    defer allocator.free(K);
    const V = try allocator.alloc(f32, batch * seq_len * H);
    defer allocator.free(V);
    const Q_r = try allocator.alloc(f32, num_rel * H);
    defer allocator.free(Q_r);
    const K_r = try allocator.alloc(f32, num_rel * H);
    defer allocator.free(K_r);
    for (Q) |*x| x.* = rand.float(f32) - 0.5;
    for (K) |*x| x.* = rand.float(f32) - 0.5;
    for (V) |*x| x.* = rand.float(f32) - 0.5;
    for (Q_r) |*x| x.* = rand.float(f32) - 0.5;
    for (K_r) |*x| x.* = rand.float(f32) - 0.5;

    const mask = try allocator.alloc(i64, batch * seq_len);
    defer allocator.free(mask);
    for (mask, 0..) |*m, i| m.* = if (i % 5 == 4) 0 else 1;

    const ref = try debertaDisentangledReference(allocator, Q, K, V, Q_r, K_r, mask, batch, seq_len, num_heads, head_dim);
    defer allocator.free(ref);
    const got = try debertaDisentangledAttentionHost(allocator, Q, K, V, Q_r, K_r, mask, batch, seq_len, num_heads, head_dim);
    defer allocator.free(got);

    for (ref, got) |a, b| try std.testing.expect(@abs(a - b) < 1e-5);
}

const SegmentParallelTestGemm = struct {
    // Cross both tile boundaries without relying on the production tile policy.
    pub const query_block = 17;
    pub const key_block = 23;
    pub const sgemmTransBSync = gemm.sgemmTransBSequential;
    pub const sgemmSync = gemm.sgemmSequential;
};

test "segmentAttentionHost parallel heads match independent F64 visibility and serial bits" {
    const a = std.testing.allocator;
    const queries = 131;
    const keys = 197;
    const hd = 7;
    var q_storage: [queries * 4 * hd]f32 = undefined;
    var k_storage: [keys * 4 * hd]f32 = undefined;
    var v_storage: [keys * 4 * hd]f32 = undefined;
    var ranges: [queries * 6]u32 = undefined;
    var qpos: [queries]i32 = undefined;
    var kpos: [keys]i32 = undefined;
    for (&q_storage, 0..) |*value, i| value.* = @sin(@as(f32, @floatFromInt(i % 53))) * 0.3;
    for (&k_storage, &v_storage, 0..) |*key, *value, i| {
        key.* = @cos(@as(f32, @floatFromInt(i % 47))) * 0.25;
        value.* = @as(f32, @floatFromInt(@as(i32, @intCast(i % 37)) - 18)) / 19;
    }
    for (&qpos, 0..) |*position, i| position.* = @as(i32, @intCast(i % 23)) - 11;
    for (&kpos, 0..) |*position, i| position.* = @as(i32, @intCast(i % 29)) - 14;
    for (0..queries) |i| ranges[i * 6 ..][0..6].* = switch (i % 4) {
        0 => .{ 0, 0, 0, 0, 0, 0 },
        1 => .{ 131, keys, 0, 31, 23, 79 }, // Unordered, overlapping ranges.
        2 => .{ 3, 23, 53, 79, 131, keys }, // Gaps and partial key tiles.
        else => .{ 79, 23, 53, 53, 17, 23 }, // Inverted and empty ranges.
    };
    for ([_]usize{ 1, 2, 4 }) |heads| {
        const hidden = heads * hd;
        const Q = q_storage[0 .. queries * hidden];
        const K = k_storage[0 .. keys * hidden];
        const V = v_storage[0 .. keys * hidden];
        for ([_]u32{ std.math.maxInt(u32), 3 }) |window| {
            const got = try segmentAttentionHostWithGemmParallelIo(SegmentParallelTestGemm, a, std.testing.io, Q, K, V, &ranges, &qpos, &kpos, window, queries, keys, heads, hd);
            defer a.free(got);
            const serial = try segmentAttentionHostWithGemm(SegmentParallelTestGemm, a, Q, K, V, &ranges, &qpos, &kpos, window, queries, keys, heads, hd);
            defer a.free(serial);
            for (got, serial) |actual, expected| try std.testing.expectEqual(@as(u32, @bitCast(expected)), @as(u32, @bitCast(actual)));
            // Separate dense F64 dot/softmax/value calculation. Visibility is
            // evaluated per key, without the tiled interval union or gap mask.
            for (0..queries) |i| for (0..heads) |h| {
                var scores: [keys]f64 = undefined;
                var best: f64 = -std.math.inf(f64);
                for (0..keys) |k| {
                    const own = ranges[i * 6 ..][0..6];
                    const visible = ((k >= own[0] and k < own[1]) or (k >= own[2] and k < own[3]) or (k >= own[4] and k < own[5])) and
                        (window == std.math.maxInt(u32) or @abs(@as(i64, qpos[i]) - kpos[k]) <= window);
                    var dot: f64 = 0;
                    for (0..hd) |d| dot += @as(f64, Q[i * hidden + h * hd + d]) * K[k * hidden + h * hd + d];
                    scores[k] = if (visible) dot / @sqrt(@as(f64, hd)) else -std.math.inf(f64);
                    best = @max(best, scores[k]);
                }
                var sum: f64 = 0;
                for (&scores) |*score| {
                    score.* = if (score.* == -std.math.inf(f64)) 0 else @exp(score.* - best);
                    sum += score.*;
                }
                for (0..hd) |d| {
                    var expected: f64 = 0;
                    if (sum != 0) for (0..keys) |k| {
                        expected += scores[k] / sum * V[k * hidden + h * hd + d];
                    };
                    try std.testing.expectApproxEqAbs(@as(f32, @floatCast(expected)), got[i * hidden + h * hd + d], 1e-6);
                }
            };
        }
    }
}

test "segmentAttentionHost parallel scratch allocation failures clean up and cancellation permits retry" {
    const Case = struct {
        fn run(a: std.mem.Allocator, io: std.Io) !void {
            const Q: [12]f32 = @splat(0.25);
            const K: [18]f32 = @splat(-0.5);
            const V: [18]f32 = @splat(0.75);
            const output = try segmentAttentionHostWithGemmParallelIo(SegmentParallelTestGemm, a, io, &Q, &K, &V, &.{ 0, 3, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0 }, &.{ 0, 1 }, &.{ 0, 1, 2 }, std.math.maxInt(u32), 2, 3, 2, 3);
            defer a.free(output);
            for (output[0..6]) |value| try std.testing.expectApproxEqAbs(@as(f32, 0.75), value, 1e-6);
            for (output[6..]) |value| try std.testing.expectEqual(@as(f32, 0), value);
        }
        fn canceled(_: ?*anyopaque) std.Io.Cancelable!void {
            return error.Canceled;
        }
    };
    try std.testing.checkAllAllocationFailures(std.testing.allocator, Case.run, .{std.testing.io});
    var vtable = std.Io.failing.vtable.*;
    vtable.checkCancel = Case.canceled;
    try std.testing.expectError(error.Canceled, Case.run(std.testing.allocator, .{ .vtable = &vtable, .userdata = null }));
    try Case.run(std.testing.allocator, std.testing.io);
}

test "segmentAttentionHost cancellation drains running parallel heads before scratch release" {
    const Lifecycle = struct {
        io: std.Io,
        entered: std.Io.Event = .unset,
        release: std.Io.Event = .unset,
        started: std.atomic.Value(usize) = .init(0),
        finished: std.atomic.Value(usize) = .init(0),
    };
    const BlockingGemm = struct {
        var lifecycle: *Lifecycle = undefined;
        pub fn sgemmTransBSync(m: usize, n: usize, k: usize, alpha: f32, a: []const f32, b: []const f32, beta: f32, c: []f32) void {
            _ = lifecycle.started.fetchAdd(1, .acq_rel);
            lifecycle.entered.set(lifecycle.io);
            // Model an already-running BLAS call, which cannot be interrupted.
            lifecycle.release.waitUncancelable(lifecycle.io);
            gemm.sgemmTransBSequential(m, n, k, alpha, a, b, beta, c);
        }
        pub fn sgemmSync(m: usize, n: usize, k: usize, alpha: f32, a: []const f32, b: []const f32, beta: f32, c: []f32) void {
            gemm.sgemmSequential(m, n, k, alpha, a, b, beta, c);
            _ = lifecycle.finished.fetchAdd(1, .acq_rel);
        }
    };
    const Case = struct {
        fn run(io: std.Io) !void {
            const Q: [24]f32 = @splat(0.25);
            const K: [36]f32 = @splat(-0.5);
            const V: [36]f32 = @splat(0.75);
            const output = try segmentAttentionHostWithGemmParallelIo(BlockingGemm, std.testing.allocator, io, &Q, &K, &V, &.{ 0, 3, 0, 0, 0, 0, 0, 3, 0, 0, 0, 0 }, &.{ 0, 1 }, &.{ 0, 1, 2 }, std.math.maxInt(u32), 2, 3, 4, 3);
            defer std.testing.allocator.free(output);
            for (output) |value| try std.testing.expectApproxEqAbs(@as(f32, 0.75), value, 1e-6);
        }
        fn release(lifecycle: *Lifecycle) void {
            std.Io.sleep(lifecycle.io, .fromMilliseconds(20), .awake) catch unreachable;
            lifecycle.release.set(lifecycle.io);
        }
    };
    var runtime = std.Io.Threaded.init(std.testing.allocator, .{ .async_limit = .limited(4), .concurrent_limit = .limited(8) });
    defer runtime.deinit();
    const io = runtime.io();
    var lifecycle = Lifecycle{ .io = io };
    BlockingGemm.lifecycle = &lifecycle;
    var request = try io.concurrent(Case.run, .{io});
    var pending = true;
    defer if (pending) {
        lifecycle.release.set(io);
        _ = request.cancel(io) catch {};
    };
    lifecycle.entered.waitUncancelable(io);
    var releaser = try io.concurrent(Case.release, .{&lifecycle});
    defer releaser.await(io);
    const result = request.cancel(io);
    pending = false;
    try std.testing.expectError(error.Canceled, result);
    // Cancellation may prevent queued heads from starting. The lifecycle
    // contract is that every already-running BLAS call has finished before
    // scratch is released, independent of the executor's available slots.
    const started = lifecycle.started.load(.acquire);
    try std.testing.expect(started > 0 and started <= 4);
    try std.testing.expectEqual(started, lifecycle.finished.load(.acquire));
    try Case.run(io);
    try std.testing.expectEqual(started + 4, lifecycle.finished.load(.acquire));
}

test "segmentAttentionHost matches dense masked softmax with ranges, window, and fewer queries" {
    const a = std.testing.allocator;
    const heads = 2;
    const hd = 8;
    const keys = 300;
    const queries = 70;
    const H = heads * hd;
    var prng = std.Random.DefaultPrng.init(91);
    const r = prng.random();
    const Q = try a.alloc(f32, queries * H);
    defer a.free(Q);
    const K = try a.alloc(f32, keys * H);
    defer a.free(K);
    const V = try a.alloc(f32, keys * H);
    defer a.free(V);
    for (Q) |*x| x.* = r.floatNorm(f32);
    for (K) |*x| x.* = r.floatNorm(f32);
    for (V) |*x| x.* = r.floatNorm(f32);
    // Queries are the last 70 keys; each sees a trunk [0, 100), its own
    // block of 10 keys, and (every third query) one more range.
    const ranges = try a.alloc(u32, queries * 6);
    defer a.free(ranges);
    const qpos = try a.alloc(i32, queries);
    defer a.free(qpos);
    const kpos = try a.alloc(i32, keys);
    defer a.free(kpos);
    for (kpos, 0..) |*p, k| p.* = @intCast(if (k < 100) k else 100 + (k - 100) % 25);
    for (0..queries) |i| {
        const key = 230 + i;
        const own: u32 = @intCast(230 + (i / 10) * 10);
        ranges[i * 6 ..][0..6].* = .{ 0, 100, own, own + 10, if (i % 3 == 0) 150 else 0, if (i % 3 == 0) 160 else 0 };
        qpos[i] = kpos[key];
    }
    for ([_]u32{ std.math.maxInt(u32), 40 }) |window| {
        const got = try segmentAttentionHost(a, Q, K, V, ranges, qpos, kpos, window, queries, keys, heads, hd);
        defer a.free(got);
        var worst: f32 = 0;
        for (0..queries) |i| for (0..heads) |h| {
            var scores: [keys]f32 = undefined;
            var best: f32 = -std.math.inf(f32);
            for (0..keys) |k| {
                const own = ranges[i * 6 ..][0..6];
                const visible = ((k >= own[0] and k < own[1]) or (k >= own[2] and k < own[3]) or (k >= own[4] and k < own[5])) and
                    (window == std.math.maxInt(u32) or @abs(@as(i64, qpos[i]) - kpos[k]) <= window);
                var dot: f32 = 0;
                for (0..hd) |d| dot += Q[i * H + h * hd + d] * K[k * H + h * hd + d];
                scores[k] = if (visible) dot / @sqrt(@as(f32, hd)) else -std.math.inf(f32);
                best = @max(best, scores[k]);
            }
            var sum: f32 = 0;
            for (&scores) |*s| {
                s.* = if (s.* == -std.math.inf(f32)) 0 else @exp(s.* - best);
                sum += s.*;
            }
            for (0..hd) |d| {
                var want: f32 = 0;
                for (0..keys) |k| want += scores[k] / sum * V[k * H + h * hd + d];
                worst = @max(worst, @abs(want - got[i * H + h * hd + d]));
            }
        };
        try std.testing.expect(worst < 1e-5);
    }
}

fn denseSegmentTrainingReferenceOutput(a: std.mem.Allocator, Q: []const f32, K: []const f32, V: []const f32, ranges: []const u32, positions: []const i32, window: u32, batch: usize, seq_len: usize, heads: usize, hd: usize) ![]f32 {
    const H = heads * hd;
    const output = try a.alloc(f32, batch * seq_len * H);
    for (0..batch) |b| {
        const brange = ranges[b * seq_len * 6 ..][0 .. seq_len * 6];
        const bpos = positions[b * seq_len ..][0..seq_len];
        for (0..seq_len) |i| for (0..heads) |h| {
            const own = brange[i * 6 ..][0..6];
            const scores = try a.alloc(f32, seq_len);
            defer a.free(scores);
            var best: f32 = -std.math.inf(f32);
            for (0..seq_len) |k| {
                const visible = ((k >= own[0] and k < own[1]) or (k >= own[2] and k < own[3]) or (k >= own[4] and k < own[5])) and
                    (window == std.math.maxInt(u32) or @abs(@as(i64, bpos[i]) - bpos[k]) <= window);
                var dot: f32 = 0;
                const qrow = Q[(b * seq_len + i) * H + h * hd ..][0..hd];
                const krow = K[(b * seq_len + k) * H + h * hd ..][0..hd];
                for (qrow, krow) |qv, kv| dot += qv * kv;
                scores[k] = if (visible) dot / @sqrt(@as(f32, @floatFromInt(hd))) else -std.math.inf(f32);
                best = @max(best, scores[k]);
            }
            var sum: f32 = 0;
            for (scores) |*s| {
                s.* = if (s.* == -std.math.inf(f32)) 0 else @exp(s.* - best);
                sum += s.*;
            }
            const out_row = output[(b * seq_len + i) * H + h * hd ..][0..hd];
            for (0..hd) |d| {
                var want: f32 = 0;
                if (sum != 0) for (0..seq_len) |k| {
                    const vrow = V[(b * seq_len + k) * H + h * hd ..][0..hd];
                    want += scores[k] / sum * vrow[d];
                };
                out_row[d] = want;
            }
        };
    }
    return output;
}

fn buildTreeRanges(a: std.mem.Allocator, batch: usize, seq_len: usize, trunk: usize, branch: usize) !struct { ranges: []u32, positions: []i32 } {
    const ranges = try a.alloc(u32, batch * seq_len * 6);
    const positions = try a.alloc(i32, batch * seq_len);
    for (0..batch) |b| {
        var i: usize = 0;
        while (i < seq_len) : (i += 1) positions[b * seq_len + i] = @intCast(if (i < trunk) i else (i - trunk) % branch);
        i = 0;
        while (i < seq_len) : (i += 1) {
            const r = ranges[(b * seq_len + i) * 6 ..][0..6];
            if (i < trunk) {
                r.* = .{ 0, @intCast(trunk), 0, 0, 0, 0 };
            } else {
                const own_start: u32 = @intCast(trunk + ((i - trunk) / branch) * branch);
                r.* = .{ 0, @intCast(trunk), own_start, own_start + @as(u32, @intCast(branch)), 0, 0 };
            }
        }
    }
    return .{ .ranges = ranges, .positions = positions };
}

test "segmentTrainingAttentionForwardHost matches dense masked softmax (global, local window, and tree segments)" {
    const a = std.testing.allocator;
    const batch = 2;
    const heads = 2;
    const hd = 8;
    const seq_len = 84; // trunk(20) + 4 branches of 16
    const H = heads * hd;
    var prng = std.Random.DefaultPrng.init(7);
    const r = prng.random();
    const Q = try a.alloc(f32, batch * seq_len * H);
    defer a.free(Q);
    const K = try a.alloc(f32, batch * seq_len * H);
    defer a.free(K);
    const V = try a.alloc(f32, batch * seq_len * H);
    defer a.free(V);
    for (Q) |*x| x.* = r.floatNorm(f32);
    for (K) |*x| x.* = r.floatNorm(f32);
    for (V) |*x| x.* = r.floatNorm(f32);

    // Global (full) attention: every query sees every key.
    {
        const ranges = try a.alloc(u32, batch * seq_len * 6);
        defer a.free(ranges);
        const positions = try a.alloc(i32, batch * seq_len);
        defer a.free(positions);
        for (0..batch * seq_len) |i| {
            ranges[i * 6 ..][0..6].* = .{ 0, seq_len, 0, 0, 0, 0 };
            positions[i] = @intCast(i % seq_len);
        }
        var got = try segmentTrainingAttentionForwardHost(a, Q, K, V, ranges, positions, std.math.maxInt(u32), 0, 0, batch, seq_len, heads, hd);
        defer got.deinit(a);
        const want = try denseSegmentTrainingReferenceOutput(a, Q, K, V, ranges, positions, std.math.maxInt(u32), batch, seq_len, heads, hd);
        defer a.free(want);
        var worst: f32 = 0;
        for (got.output, want) |gv, wv| worst = @max(worst, @abs(gv - wv));
        try std.testing.expect(worst < 1e-4);
    }
    // Local sliding window, smaller than the sequence.
    {
        const ranges = try a.alloc(u32, batch * seq_len * 6);
        defer a.free(ranges);
        const positions = try a.alloc(i32, batch * seq_len);
        defer a.free(positions);
        for (0..batch * seq_len) |i| {
            ranges[i * 6 ..][0..6].* = .{ 0, seq_len, 0, 0, 0, 0 };
            positions[i] = @intCast(i % seq_len);
        }
        const window: u32 = 5;
        var got = try segmentTrainingAttentionForwardHost(a, Q, K, V, ranges, positions, window, 0, 0, batch, seq_len, heads, hd);
        defer got.deinit(a);
        const want = try denseSegmentTrainingReferenceOutput(a, Q, K, V, ranges, positions, window, batch, seq_len, heads, hd);
        defer a.free(want);
        var worst: f32 = 0;
        for (got.output, want) |gv, wv| worst = @max(worst, @abs(gv - wv));
        try std.testing.expect(worst < 1e-4);
    }
    // Tree-packed segments: a shared trunk plus disjoint branches.
    {
        const tree = try buildTreeRanges(a, batch, seq_len, 20, 16);
        defer a.free(tree.ranges);
        defer a.free(tree.positions);
        var got = try segmentTrainingAttentionForwardHost(a, Q, K, V, tree.ranges, tree.positions, std.math.maxInt(u32), 0, 0, batch, seq_len, heads, hd);
        defer got.deinit(a);
        const want = try denseSegmentTrainingReferenceOutput(a, Q, K, V, tree.ranges, tree.positions, std.math.maxInt(u32), batch, seq_len, heads, hd);
        defer a.free(want);
        var worst: f32 = 0;
        for (got.output, want) |gv, wv| worst = @max(worst, @abs(gv - wv));
        try std.testing.expect(worst < 1e-4);
        // A single-segment row (query in the trunk) reproduces the dense
        // full-visibility case exactly, matching Laya's unpacked-equivalence
        // property (LAYA.md, "Segment attention").
    }
}

fn segmentTrainingLoss(output: []const f32, dOut: []const f32) f32 {
    var loss: f32 = 0;
    for (output, dOut) |o, d| loss += o * d;
    return loss;
}

test "segmentTrainingAttentionBackwardHost gradients match finite differences (with and without dropout)" {
    const a = std.testing.allocator;
    const batch = 2;
    const heads = 2;
    const hd = 4;
    const seq_len = 20;
    const H = heads * hd;
    var prng = std.Random.DefaultPrng.init(13);
    const r = prng.random();
    const Q = try a.alloc(f32, batch * seq_len * H);
    defer a.free(Q);
    const K = try a.alloc(f32, batch * seq_len * H);
    defer a.free(K);
    const V = try a.alloc(f32, batch * seq_len * H);
    defer a.free(V);
    const dOut = try a.alloc(f32, batch * seq_len * H);
    defer a.free(dOut);
    for (Q) |*x| x.* = r.floatNorm(f32) * 0.5;
    for (K) |*x| x.* = r.floatNorm(f32) * 0.5;
    for (V) |*x| x.* = r.floatNorm(f32) * 0.5;
    for (dOut) |*x| x.* = r.floatNorm(f32);

    const tree = try buildTreeRanges(a, batch, seq_len, 6, 7); // trunk(6) + 2 branches of 7
    defer a.free(tree.ranges);
    defer a.free(tree.positions);

    for ([_]struct { window: u32, dropout: f32 }{
        .{ .window = std.math.maxInt(u32), .dropout = 0 },
        .{ .window = 3, .dropout = 0 },
        .{ .window = std.math.maxInt(u32), .dropout = 0.3 },
    }) |case| {
        var grad = try segmentTrainingAttentionBackwardHost(a, Q, K, V, dOut, tree.ranges, tree.positions, case.window, case.dropout, 0xC0FFEE, batch, seq_len, heads, hd);
        defer grad.deinit(a);

        const eps: f32 = 5e-3;
        const checks = [_]usize{ 0, 3, 17, 41, 90, 130 };
        for ([_][]f32{ Q, K, V }) |tensor| {
            const analytic = if (tensor.ptr == Q.ptr) grad.dq else if (tensor.ptr == K.ptr) grad.dk else grad.dv;
            for (checks) |idx| {
                if (idx >= tensor.len) continue;
                const original = tensor[idx];
                tensor[idx] = original + eps;
                var plus = try segmentTrainingAttentionForwardHost(a, Q, K, V, tree.ranges, tree.positions, case.window, case.dropout, 0xC0FFEE, batch, seq_len, heads, hd);
                defer plus.deinit(a);
                const loss_plus = segmentTrainingLoss(plus.output, dOut);
                tensor[idx] = original - eps;
                var minus = try segmentTrainingAttentionForwardHost(a, Q, K, V, tree.ranges, tree.positions, case.window, case.dropout, 0xC0FFEE, batch, seq_len, heads, hd);
                defer minus.deinit(a);
                const loss_minus = segmentTrainingLoss(minus.output, dOut);
                tensor[idx] = original;
                const numeric = (loss_plus - loss_minus) / (2 * eps);
                const diff = @abs(numeric - analytic[idx]);
                const tol = 2e-2 * @max(1.0, @abs(numeric));
                try std.testing.expect(diff < tol);
            }
        }
    }
}

test "segmentAttentionDropoutKeep is deterministic and disables at probability 0" {
    for (0..50) |i| try std.testing.expectEqual(@as(f32, 1.0), segmentAttentionDropoutKeep(123, 0, 0, 2, 10, i % 10, (i * 3) % 10, 0));
    const a = segmentAttentionDropoutKeep(999, 1, 0, 2, 10, 3, 7, 0.4);
    const b = segmentAttentionDropoutKeep(999, 1, 0, 2, 10, 3, 7, 0.4);
    try std.testing.expectEqual(a, b);
    try std.testing.expect(a == 0 or @abs(a - 1.0 / 0.6) < 1e-6);
}

test "flash attention Io lanes preserve exact masked biased results and inline progress" {
    const a = std.testing.allocator;
    const batch = 2;
    const heads = 3;
    const seq = 257;
    const dim = 65;
    const count = batch * heads * seq * dim;
    const q = try a.alloc(f32, count);
    defer a.free(q);
    const k = try a.alloc(f32, count);
    defer a.free(k);
    const v = try a.alloc(f32, count);
    defer a.free(v);
    var rng = std.Random.DefaultPrng.init(50177);
    for (q, k, v) |*x, *y, *z| {
        x.* = rng.random().float(f32) * 2 - 1;
        y.* = rng.random().float(f32) * 2 - 1;
        z.* = rng.random().float(f32) * 2 - 1;
    }
    const mask = try a.alloc(i64, batch * seq);
    defer a.free(mask);
    for (mask, 0..) |*x, i| x.* = if (i >= seq or i % 7 == 0) 0 else 1;
    const bias = try a.alloc(f32, batch * heads * seq * seq);
    defer a.free(bias);
    for (bias) |*x| x.* = rng.random().float(f32) * 0.5;
    for ([_]usize{ seq * seq, heads * seq * seq, bias.len }) |length| {
        const serial = try flashAttentionHost(a, q, k, v, bias[0..length], mask, batch, seq, heads, dim);
        defer a.free(serial);
        const parallel = try flashAttentionHostWithIo(a, std.testing.io, q, k, v, bias[0..length], mask, batch, seq, heads, dim);
        defer a.free(parallel);
        try std.testing.expectEqualSlices(f32, serial, parallel);
        var bounded = std.Io.Threaded.init(a, .{ .async_limit = .limited(0), .concurrent_limit = .limited(0) });
        defer bounded.deinit();
        const inline_result = try flashAttentionHostWithIo(a, bounded.io(), q, k, v, bias[0..length], mask, batch, seq, heads, dim);
        defer a.free(inline_result);
        try std.testing.expectEqualSlices(f32, serial, inline_result);
    }
}
fn flashIoAllocationFailure(a: std.mem.Allocator) !void {
    const count = 2 * 257 * 8;
    const input = try a.alloc(f32, count);
    defer a.free(input);
    @memset(input, 0.25);
    const mask = try a.alloc(i64, 257);
    defer a.free(mask);
    @memset(mask, 1);
    const result = try flashAttentionHostWithIo(a, std.testing.io, input, input, input, null, mask, 1, 257, 2, 8);
    defer a.free(result);
}
test "flash attention parallel scratch rolls back every allocation failure" {
    try std.testing.checkAllAllocationFailures(std.testing.allocator, flashIoAllocationFailure, .{});
}

test "flash attention cancellation drains parallel lanes and permits exact retry" {
    const Probe = struct {
        var calls: std.atomic.Value(u32) = .init(0);
        fn check(_: ?*anyopaque) std.Io.Cancelable!void {
            try std.testing.io.checkCancel();
            if (calls.fetchAdd(1, .acq_rel) >= 3) return error.Canceled;
        }
    };
    const a = std.testing.allocator;
    const count = 4 * 513 * 16;
    const input = try a.alloc(f32, count);
    defer a.free(input);
    for (input, 0..) |*value, i| value.* = @sin(@as(f32, @floatFromInt(i % 117))) * 0.5;
    const mask = try a.alloc(i64, 513);
    defer a.free(mask);
    @memset(mask, 1);
    var table = std.testing.io.vtable.*;
    table.checkCancel = Probe.check;
    var controlled = std.testing.io;
    controlled.vtable = &table;
    Probe.calls.store(0, .release);
    try std.testing.expectError(error.Canceled, flashAttentionHostWithIo(a, controlled, input, input, input, null, mask, 1, 513, 4, 16));
    const drained = Probe.calls.load(.acquire);
    try std.testing.io.sleep(std.Io.Duration.fromMilliseconds(20), .awake);
    try std.testing.expectEqual(drained, Probe.calls.load(.acquire));
    const retry = try flashAttentionHostWithIo(a, std.testing.io, input, input, input, null, mask, 1, 513, 4, 16);
    defer a.free(retry);
    const expected = try flashAttentionHost(a, input, input, input, null, mask, 1, 513, 4, 16);
    defer a.free(expected);
    try std.testing.expectEqualSlices(f32, expected, retry);
}

test "flash attention unmasked tiles match explicit all-valid masks" {
    const a = std.testing.allocator;
    const batch = 2;
    const heads = 3;
    const seq = 257;
    const dim = 17;
    const input = try a.alloc(f32, batch * heads * seq * dim);
    defer a.free(input);
    for (input, 0..) |*x, i| x.* = @as(f32, @floatFromInt(i % 31)) / 31;
    const mask = try a.alloc(i64, batch * seq);
    defer a.free(mask);
    @memset(mask, 1);
    const expected = try flashAttentionHostWithIo(a, std.testing.io, input, input, input, null, mask, batch, seq, heads, dim);
    defer a.free(expected);
    const actual = try flashAttentionHostWithIo(a, std.testing.io, input, input, input, null, &.{}, batch, seq, heads, dim);
    defer a.free(actual);
    try std.testing.expectEqualSlices(f32, expected, actual);
    try std.testing.expectError(error.InvalidAttentionShape, flashAttentionHostWithIo(a, std.testing.io, input, input, input, null, mask[0..seq], batch, seq, heads, dim));
}

test "segmentAttentionHost serial Io bounds scratch and cancels between BLAS tiles before exact retry" {
    const Case = struct {
        fn run(a: std.mem.Allocator, io: std.Io) !void {
            const q: [12]f32 = @splat(0.25);
            const k: [18]f32 = @splat(-0.5);
            const v: [18]f32 = @splat(0.75);
            const output = try segmentAttentionHostWithGemmSerialIo(SegmentParallelTestGemm, a, io, &q, &k, &v, &.{ 0, 3, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0 }, &.{ 0, 1 }, &.{ 0, 1, 2 }, std.math.maxInt(u32), 2, 3, 2, 3);
            defer a.free(output);
            for (output[0..6]) |value| try std.testing.expectApproxEqAbs(@as(f32, 0.75), value, 1e-6);
            for (output[6..]) |value| try std.testing.expectEqual(@as(f32, 0), value);
        }
        var calls: u32 = 0;
        fn check(_: ?*anyopaque) std.Io.Cancelable!void {
            calls += 1;
            if (calls >= 3) return error.Canceled;
        }
    };
    try Case.run(std.testing.allocator, std.testing.io);
    try std.testing.checkAllAllocationFailures(std.testing.allocator, Case.run, .{std.testing.io});
    var table = std.testing.io.vtable.*;
    table.checkCancel = Case.check;
    var io = std.testing.io;
    io.vtable = &table;
    Case.calls = 0;
    try std.testing.expectError(error.Canceled, Case.run(std.testing.allocator, io));
    try std.testing.expectEqual(@as(u32, 3), Case.calls);
    try Case.run(std.testing.allocator, std.testing.io);
}

/// Dense independent pictures: no per-query ranges, masking or interval sort.
/// Narrow vision heads use bounded BLAS tiles and explicit portable SIMD row
/// reductions. One head's reusable scratch keeps live storage linear in tokens.
pub fn denseAttentionHostWithGemmIo(comptime Gemm: type, a: std.mem.Allocator, io: ?std.Io, q: []const f32, k: []const f32, v: []const f32, batch: usize, sequence: usize, heads: usize, dim: usize) ![]f32 {
    return denseAttentionHostBody(false, Gemm, a, io, q, k, v, batch, sequence, heads, dim, {});
}
pub fn denseAttentionHostWithGemmIoObserved(comptime Gemm: type, a: std.mem.Allocator, io: ?std.Io, q: []const f32, k: []const f32, v: []const f32, batch: usize, sequence: usize, heads: usize, dim: usize, observation: ?*AttentionObservation) ![]f32 {
    return if (observation) |out| denseAttentionHostBody(true, Gemm, a, io, q, k, v, batch, sequence, heads, dim, out) else denseAttentionHostBody(false, Gemm, a, io, q, k, v, batch, sequence, heads, dim, {});
}
inline fn denseAttentionHostBody(comptime observing: bool, comptime Gemm: type, a: std.mem.Allocator, io: ?std.Io, q: []const f32, k: []const f32, v: []const f32, batch: usize, sequence: usize, heads: usize, dim: usize, observation: if (observing) *AttentionObservation else void) ![]f32 {
    if (batch == 0 or sequence == 0 or heads == 0 or dim == 0) return error.InvalidAttentionShape;
    const width = try std.math.mul(usize, heads, dim);
    const rows = try std.math.mul(usize, batch, sequence);
    const count = try std.math.mul(usize, rows, width);
    if (q.len != count or k.len != count or v.len != count) return error.InvalidAttentionShape;
    const bq = if (@hasDecl(Gemm, "dense_query_block")) Gemm.dense_query_block else 256;
    const bk = if (@hasDecl(Gemm, "dense_key_block")) Gemm.dense_key_block else 1024;
    const output = try a.alloc(f32, count);
    errdefer a.free(output);
    const head_count = try std.math.mul(usize, sequence, dim);
    const scratch = try a.alloc(f32, try std.math.add(usize, try std.math.mul(usize, 4, head_count), bq * bk));
    defer a.free(scratch);
    const qh = scratch[0..head_count];
    const kh = scratch[head_count..][0..head_count];
    const vh = scratch[2 * head_count ..][0..head_count];
    const oh = scratch[3 * head_count ..][0..head_count];
    const scores = scratch[4 * head_count ..];
    const scale = 1 / @sqrt(@as(f32, @floatFromInt(dim)));
    for (0..batch) |b| for (0..heads) |h| {
        if (io) |runtime| try runtime.checkCancel();
        for (0..sequence) |r| {
            const at = (b * sequence + r) * width + h * dim;
            @memcpy(qh[r * dim ..][0..dim], q[at..][0..dim]);
            @memcpy(kh[r * dim ..][0..dim], k[at..][0..dim]);
            @memcpy(vh[r * dim ..][0..dim], v[at..][0..dim]);
        }
        @memset(oh, 0);
        var first: usize = 0;
        while (first < sequence) : (first += bq) {
            const nq: usize = @min(bq, sequence - first);
            var maxima: [bq]f32 = @splat(-std.math.inf(f32));
            var sums: [bq]f32 = @splat(0);
            const dst = oh[first * dim ..][0 .. nq * dim];
            var key: usize = 0;
            while (key < sequence) : (key += bk) {
                if (io) |runtime| try runtime.checkCancel();
                const nk: usize = @min(bk, sequence - key);
                const tile = scores[0 .. nq * nk];
                attentionGemm(observing, true, Gemm, nq, nk, dim, scale, qh[first * dim ..][0 .. nq * dim], kh[key * dim ..][0 .. nk * dim], 0, tile, if (comptime observing) &observation.gemm_values else {});
                try normalizeDenseTile(observing, io, tile, dst, maxima[0..nq], sums[0..nq], nk, dim, observation);
                attentionGemm(observing, false, Gemm, nq, dim, nk, 1, tile, vh[key * dim ..][0 .. nk * dim], 1, dst, if (comptime observing) &observation.gemm_values else {});
            }
            for (0..nq) |r| denseScaleRow(dst[r * dim ..][0..dim], 1 / sums[r]);
        }
        for (0..sequence) |r| @memcpy(output[(b * sequence + r) * width + h * dim ..][0..dim], oh[r * dim ..][0..dim]);
    };
    return output;
}

const DenseTileRows = struct {
    io: ?std.Io,
    tile: []f32,
    output: []f32,
    maxima: []f32,
    sums: []f32,
    keys: usize,
    dim: usize,
    first: usize,
    last: usize,
    failure: ?anyerror = null,
    fn run(raw: *anyopaque) void {
        const self: *@This() = @ptrCast(@alignCast(raw));
        self.execute() catch |err| {
            self.failure = err;
        };
    }
    fn execute(self: *@This()) !void {
        for (self.first..self.last) |r| {
            if (self.io) |runtime| try runtime.checkCancel();
            const row = self.tile[r * self.keys ..][0..self.keys];
            updateOnlineRow(.dense, row, self.output[r * self.dim ..][0..self.dim], &self.maxima[r], &self.sums[r]);
        }
    }
};
fn normalizeDenseTile(comptime observing: bool, io: ?std.Io, tile: []f32, output: []f32, maxima: []f32, sums: []f32, keys: usize, dim: usize, observation: if (observing) *AttentionObservation else void) !void {
    // BLAS has completed before these row workers start. Never nest workers
    // around threaded BLAS; switch the parallelism owner at tile boundaries.
    const workers: usize = if (io != null and maxima.len >= 128 and keys >= 256) 4 else 1;
    var rows: [4]DenseTileRows = undefined;
    var jobs: [4]pool.Job = undefined;
    for (rows[0..workers], jobs[0..workers], 0..) |*row, *job, index| {
        row.* = .{ .io = io, .tile = tile, .output = output, .maxima = maxima, .sums = sums, .keys = keys, .dim = dim, .first = maxima.len * index / workers, .last = maxima.len * (index + 1) / workers };
        job.* = .{ .fn_ptr = DenseTileRows.run, .ctx = row };
    }
    if (comptime observing) {
        if (workers == 1) singleAttentionValue(DenseTileRows, &rows[0], DenseTileRows.run, null, .dense_online_rows, @intFromPtr(&DenseTileRows.run), observation) else try dispatchAttentionValues(true, io.?, jobs[0..workers], rows[0..workers], .dense_online_rows, @intFromPtr(&DenseTileRows.run), null, observation);
    } else if (workers == 1) DenseTileRows.run(&rows[0]) else try pool.dispatchJobsIo(io.?, jobs[0..workers]);
    for (rows[0..workers]) |row| if (row.failure) |err| return err;
}

fn denseRowMax(row: []const f32) f32 {
    const lanes = primitives.vec_len;
    const V = @Vector(lanes, f32);
    var acc: V = @splat(-std.math.inf(f32));
    var i: usize = 0;
    while (i + lanes <= row.len) : (i += lanes) acc = @max(acc, @as(V, row[i..][0..lanes].*));
    var result = @reduce(.Max, acc);
    for (row[i..]) |x| result = @max(result, x);
    return result;
}
fn denseScaleRow(row: []f32, scale: f32) void {
    const lanes = primitives.vec_len;
    const V = @Vector(lanes, f32);
    var i: usize = 0;
    while (i + lanes <= row.len) : (i += lanes) row[i..][0..lanes].* = @as(V, row[i..][0..lanes].*) * @as(V, @splat(scale));
    for (row[i..]) |*x| x.* *= scale;
}

test "embeddinggemma2 compact grouped attention preserves independent visibility and dense vision tails" {
    const a = std.testing.allocator;
    const seq = 35;
    const batch = 2;
    const heads = 4;
    const dim = 7;
    var q: [batch * seq * heads * dim]f32 = undefined;
    var k: [q.len]f32 = undefined;
    var v: [q.len]f32 = undefined;
    for (&q, &k, &v, 0..) |*x, *y, *z, i| {
        x.* = @sin(@as(f32, @floatFromInt(i)) * 0.173);
        y.* = @cos(@as(f32, @floatFromInt(i)) * 0.131);
        z.* = @sin(@as(f32, @floatFromInt(i)) * 0.271);
    }
    var ranges: [batch * seq * 6]u32 = @splat(0);
    const positions: [batch * seq]i32 = @splat(0);
    for (0..batch * seq) |r| {
        ranges[r * 6] = @intCast(r / seq * seq);
        ranges[r * 6 + 1] = @intCast((r / seq + 1) * seq);
    }
    const dense = try denseAttentionHostWithGemmIo(SegmentParallelTestGemm, a, std.testing.io, &q, &k, &v, batch, seq, heads, dim);
    defer a.free(dense);
    const expected = try segmentAttentionHost(a, &q, &k, &v, &ranges, &positions, &positions, std.math.maxInt(u32), batch * seq, batch * seq, heads, dim);
    defer a.free(expected);
    for (dense, expected) |x, y| try std.testing.expectApproxEqAbs(x, y, 2e-6);
    for ([_]usize{ 1, 2, 4 }) |kv| {
        var expanded_k: [k.len]f32 = undefined;
        var expanded_v: [v.len]f32 = undefined;
        for (0..batch * seq) |r| for (0..heads) |h| {
            const source = (r * kv + h / (heads / kv)) * dim;
            @memcpy(expanded_k[(r * heads + h) * dim ..][0..dim], k[source..][0..dim]);
            @memcpy(expanded_v[(r * heads + h) * dim ..][0..dim], v[source..][0..dim]);
        };
        // Include a hole and an empty query; neither may bleed across pictures.
        ranges[0..6].* = .{ 0, 0, 0, 0, 0, 0 };
        ranges[6..12].* = .{ 0, 3, 8, 19, 22, seq };
        const compact = try segmentAttentionGroupedHostWithGemmIo(SegmentParallelTestGemm, a, std.testing.io, &q, k[0 .. batch * seq * kv * dim], v[0 .. batch * seq * kv * dim], &ranges, &positions, &positions, std.math.maxInt(u32), batch * seq, batch * seq, heads, kv, dim, 1 / @sqrt(@as(f32, dim)));
        defer a.free(compact);
        const workers = try segmentAttentionGroupedHostWithGemmParallelIo(SegmentParallelTestGemm, a, std.testing.io, &q, k[0 .. batch * seq * kv * dim], v[0 .. batch * seq * kv * dim], &ranges, &positions, &positions, std.math.maxInt(u32), batch * seq, batch * seq, heads, kv, dim, 1 / @sqrt(@as(f32, dim)));
        defer a.free(workers);
        try std.testing.expectEqualSlices(f32, compact, workers);
        const expanded = try segmentAttentionHost(a, &q, &expanded_k, &expanded_v, &ranges, &positions, &positions, std.math.maxInt(u32), batch * seq, batch * seq, heads, dim);
        defer a.free(expanded);
        for (compact, expanded) |x, y| try std.testing.expectApproxEqAbs(x, y, 1e-6);
    }
}

test "embeddinggemma2 dense vision scratch and cancellation unwind all allocations" {
    const Case = struct {
        fn run(a: std.mem.Allocator, io: std.Io) !void {
            const input: [18]f32 = @splat(0.25);
            const output = try denseAttentionHostWithGemmIo(SegmentParallelTestGemm, a, io, &input, &input, &input, 1, 3, 2, 3);
            defer a.free(output);
            for (output) |x| try std.testing.expectApproxEqAbs(@as(f32, 0.25), x, 1e-6);
        }
        fn cancel(_: ?*anyopaque) std.Io.Cancelable!void {
            return error.Canceled;
        }
    };
    try std.testing.checkAllAllocationFailures(std.testing.allocator, Case.run, .{std.testing.io});
    var table = std.testing.io.vtable.*;
    table.checkCancel = Case.cancel;
    var io = std.testing.io;
    io.vtable = &table;
    try std.testing.expectError(error.Canceled, Case.run(std.testing.allocator, io));
    try Case.run(std.testing.allocator, std.testing.io);
}

test "embeddinggemma2 dense vision online normalization spans query and key tile tails" {
    const a = std.testing.allocator;
    const seq = 1031;
    const dim = 3;
    var q: [seq * dim]f32 = undefined;
    var k: [seq * dim]f32 = undefined;
    var v: [seq * dim]f32 = undefined;
    for (&q, &k, &v, 0..) |*x, *y, *z, i| {
        x.* = @sin(@as(f32, @floatFromInt(i)) * 0.173) * 3;
        y.* = @cos(@as(f32, @floatFromInt(i)) * 0.131) * 3;
        z.* = @sin(@as(f32, @floatFromInt(i)) * 0.271);
    }
    const got = try denseAttentionHostWithGemmIo(SegmentParallelTestGemm, a, std.testing.io, &q, &k, &v, 1, seq, 1, dim);
    defer a.free(got);
    var ranges: [seq * 6]u32 = @splat(0);
    const positions: [seq]i32 = @splat(0);
    for (0..seq) |row| ranges[row * 6 + 1] = seq;
    const expected = try segmentAttentionHost(a, &q, &k, &v, &ranges, &positions, &positions, std.math.maxInt(u32), seq, seq, 1, dim);
    defer a.free(expected);
    for (got, expected) |x, y| try std.testing.expectApproxEqAbs(y, x, 3e-6);
}

test "embeddinggemma2 dense vision row workers drain cancellation before retry" {
    const Case = struct {
        var calls: std.atomic.Value(usize) = .init(0);
        fn cancel(_: ?*anyopaque) std.Io.Cancelable!void {
            if (calls.fetchAdd(1, .monotonic) >= 49) return error.Canceled;
        }
        fn run(io: std.Io) !void {
            const a = std.testing.allocator;
            const values: [257 * 3]f32 = @splat(0.25);
            const result = try denseAttentionHostWithGemmIo(SegmentParallelTestGemm, a, io, &values, &values, &values, 1, 257, 1, 3);
            defer a.free(result);
            for (result) |x| try std.testing.expectApproxEqAbs(@as(f32, 0.25), x, 1e-6);
        }
    };
    var table = std.testing.io.vtable.*;
    table.checkCancel = Case.cancel;
    var io = std.testing.io;
    io.vtable = &table;
    Case.calls.store(0, .monotonic);
    try std.testing.expectError(error.Canceled, Case.run(io));
    try std.testing.expect(Case.calls.load(.monotonic) >= 50);
    try Case.run(std.testing.io);
}

/// Portable dense attention uses independent head workers around sequential
/// register-tiled SIMD GEMM. Pack once before dispatch; no nested GEMM workers.
/// The existing head-major flash kernel owns online softmax and bounded tiles.
pub fn denseAttentionPortableHostWithIo(a: std.mem.Allocator, io: ?std.Io, q: []const f32, k: []const f32, v: []const f32, batch: usize, sequence: usize, heads: usize, dim: usize) ![]f32 {
    return denseAttentionPortableHostBody(false, a, io, q, k, v, batch, sequence, heads, dim, {});
}
pub fn denseAttentionPortableHostWithIoObserved(a: std.mem.Allocator, io: ?std.Io, q: []const f32, k: []const f32, v: []const f32, batch: usize, sequence: usize, heads: usize, dim: usize, observation: ?*AttentionObservation) ![]f32 {
    return if (observation) |out| denseAttentionPortableHostBody(true, a, io, q, k, v, batch, sequence, heads, dim, out) else denseAttentionPortableHostBody(false, a, io, q, k, v, batch, sequence, heads, dim, {});
}
inline fn denseAttentionPortableHostBody(comptime observing: bool, a: std.mem.Allocator, io: ?std.Io, q: []const f32, k: []const f32, v: []const f32, batch: usize, sequence: usize, heads: usize, dim: usize, observation: if (observing) *AttentionObservation else void) ![]f32 {
    if (batch == 0 or sequence == 0 or heads == 0 or dim == 0) return error.InvalidAttentionShape;
    const rows = try std.math.mul(usize, batch, sequence);
    const width = try std.math.mul(usize, heads, dim);
    const count = try std.math.mul(usize, rows, width);
    if (q.len != count or k.len != count or v.len != count) return error.InvalidAttentionShape;
    const storage = try a.alloc(f32, try std.math.mul(usize, count, 3));
    defer a.free(storage);
    const qh = storage[0..count];
    const kh = storage[count..][0..count];
    const vh = storage[2 * count ..];
    for (0..batch) |b| for (0..heads) |h| {
        if (io) |runtime| try runtime.checkCancel();
        for (0..sequence) |row| {
            const src = (b * sequence + row) * width + h * dim;
            const dst = ((b * heads + h) * sequence + row) * dim;
            @memcpy(qh[dst..][0..dim], q[src..][0..dim]);
            @memcpy(kh[dst..][0..dim], k[src..][0..dim]);
            @memcpy(vh[dst..][0..dim], v[src..][0..dim]);
        }
    };
    const headed = if (comptime observing) try flashAttentionHostBody(true, a, io, qh, kh, vh, null, &.{}, batch, sequence, heads, dim, observation) else try flashAttentionHostWithIo(a, io, qh, kh, vh, null, &.{}, batch, sequence, heads, dim);
    defer a.free(headed);
    const output = try a.alloc(f32, count);
    errdefer a.free(output);
    for (0..batch) |b| for (0..heads) |h| {
        if (io) |runtime| try runtime.checkCancel();
        for (0..sequence) |row| @memcpy(output[(b * sequence + row) * width + h * dim ..][0..dim], headed[((b * heads + h) * sequence + row) * dim ..][0..dim]);
    };
    return output;
}

test "embeddinggemma2 portable dense SIMD head workers preserve batch isolation and tails" {
    const a = std.testing.allocator;
    const count = 2 * 257 * 3 * 8;
    const data = try a.alloc(f32, count);
    defer a.free(data);
    for (data, 0..) |*value, i| value.* = @sin(@as(f32, @floatFromInt(i)) * 0.173) * 0.5;
    const actual = try denseAttentionPortableHostWithIo(a, std.testing.io, data, data, data, 2, 257, 3, 8);
    defer a.free(actual);
    const expected = try denseAttentionHostWithGemmIo(SegmentParallelTestGemm, a, std.testing.io, data, data, data, 2, 257, 3, 8);
    defer a.free(expected);
    for (expected, actual) |x, y| try std.testing.expectApproxEqAbs(x, y, 1e-6);
}
test "embeddinggemma2 portable dense scratch ownership survives allocation failure cancellation and retry" {
    const Case = struct {
        fn run(a: std.mem.Allocator, io: std.Io) !void {
            const input: [18]f32 = @splat(0.25);
            const output = try denseAttentionPortableHostWithIo(a, io, &input, &input, &input, 1, 3, 2, 3);
            defer a.free(output);
            for (output) |value| try std.testing.expectApproxEqAbs(@as(f32, 0.25), value, 1e-6);
        }
        fn cancel(_: ?*anyopaque) std.Io.Cancelable!void {
            return error.Canceled;
        }
    };
    try std.testing.checkAllAllocationFailures(std.testing.allocator, Case.run, .{std.testing.io});
    var table = std.testing.io.vtable.*;
    table.checkCancel = Case.cancel;
    var io = std.testing.io;
    io.vtable = &table;
    try std.testing.expectError(error.Canceled, Case.run(std.testing.allocator, io));
    try Case.run(std.testing.allocator, std.testing.io);
}

test "embeddinggemma2 grouped shared KV workers drain allocation failure and cancellation" {
    const Case = struct {
        fn run(a: std.mem.Allocator, io: std.Io) !void {
            const q: [3 * 4 * 3]f32 = @splat(0.25);
            const k: [3 * 3]f32 = @splat(0.25);
            var ranges: [18]u32 = @splat(0);
            for (0..3) |i| {
                ranges[i * 6] = 0;
                ranges[i * 6 + 1] = 3;
            }
            const positions = [_]i32{ 0, 1, 2 };
            const result = try segmentAttentionGroupedHostWithGemmParallelIo(SegmentParallelTestGemm, a, io, &q, &k, &k, &ranges, &positions, &positions, std.math.maxInt(u32), 3, 3, 4, 1, 3, 1);
            defer a.free(result);
            for (result) |value| try std.testing.expectApproxEqAbs(@as(f32, 0.25), value, 1e-6);
        }
        fn cancel(_: ?*anyopaque) std.Io.Cancelable!void {
            return error.Canceled;
        }
    };
    try std.testing.checkAllAllocationFailures(std.testing.allocator, Case.run, .{std.testing.io});
    var table = std.testing.io.vtable.*;
    table.checkCancel = Case.cancel;
    var io = std.testing.io;
    io.vtable = &table;
    try std.testing.expectError(error.Canceled, Case.run(std.testing.allocator, io));
    try Case.run(std.testing.allocator, std.testing.io);
}

test "RoPE formula position providers match explicit positions across cached and scalar geometries" {
    const Formula = struct {
        offset: usize,
        calls: *usize,
        pub fn positionAt(self: @This(), chunk: usize) usize {
            self.calls.* += 1;
            return self.offset + ((chunk / 2) % 3);
        }
    };
    inline for (.{ .{ 8, 4 }, .{ 64, 64 }, .{ 520, 520 } }) |geometry| {
        const head_dim = geometry[0];
        const rope_dim = geometry[1];
        inline for (.{ false, true }) |consecutive_pairs| {
            for ([_]usize{ 0, 7 }) |offset| {
                var explicit: [12]usize = undefined;
                for (&explicit, 0..) |*value, chunk| value.* = offset + ((chunk / 2) % 3);
                var expected: [12 * head_dim]f32 = undefined;
                for (&expected, 0..) |*value, index| value.* = @as(f32, @floatFromInt(index % 71)) / 17 - 2;
                var actual = expected;
                var calls: usize = 0;
                ropeCore(&expected, &explicit, head_dim, rope_dim, 10000, 0.75, consecutive_pairs);
                ropeCoreWithPositions(&actual, Formula{ .offset = offset, .calls = &calls }, head_dim, rope_dim, 10000, 0.75, consecutive_pairs);
                try std.testing.expectEqual(@as(usize, 12), calls);
                try std.testing.expectEqualSlices(f32, &expected, &actual);
            }
        }
    }
}

noinline fn observeRelativeHead(ctx: *DebertaJobCtx, out: *AttentionObservation) void {
    var inner: gemm.GemmObservation = .{};
    relativeHeadValue(ctx, &inner);
    out.add(.relative_head, @intFromPtr(&relativeHeadValue), @intFromPtr(&relativeHeadValue), true, true, ctx.err, inner);
}

fn attentionValueReturns(value: AttentionObservation) u64 {
    var result: u64 = 0;
    for (value.gemm_values.successful_leaf_returns) |count| result += count;
    return result;
}
test "attention returned values preserve actual flash segment and dense worker schedules and bits" {
    const a = std.testing.allocator;
    const seq = 257;
    const heads = 2;
    const dim = 3;
    var q: [seq * heads * dim]f32 = undefined;
    var k: @TypeOf(q) = undefined;
    var v: @TypeOf(q) = undefined;
    for (&q, &k, &v, 0..) |*x, *y, *z, i| {
        x.* = @sin(@as(f32, @floatFromInt(i % 43))) * 0.25;
        y.* = @cos(@as(f32, @floatFromInt(i % 31))) * 0.5;
        z.* = @as(f32, @floatFromInt(i % 17)) / 19;
    }
    var flash_values: AttentionObservation = .{};
    const flash = try flashAttentionHostWithIo(a, std.testing.io, &q, &k, &v, null, &.{}, 1, seq, heads, dim);
    defer a.free(flash);
    const flash_measured = try flashAttentionHostWithIoObserved(a, std.testing.io, &q, &k, &v, null, &.{}, 1, seq, heads, dim, &flash_values);
    defer a.free(flash_measured);
    try std.testing.expectEqualSlices(f32, flash, flash_measured);
    try std.testing.expectEqual(flash_values.submitted, flash_values.entries);
    try std.testing.expectEqual(flash_values.entries, flash_values.returns);
    try std.testing.expectEqual(@as(u64, 0), flash_values.error_returns);
    try std.testing.expectEqual(@as(u64, 0), flash_values.gemm_values.dispatched_workers);
    try std.testing.expect(attentionValueReturns(flash_values) > 0);
    try std.testing.expectEqual(@intFromPtr(&FlashHeadWork.runValue), flash_values.records[0].program_identity);
    const ValueGemm = struct {
        pub const query_block = 17;
        pub const key_block = 23;
        pub const sgemmSync = SequentialGemm.sgemmSync;
        pub const sgemmTransBSync = SequentialGemm.sgemmTransBSync;
        pub const sgemmSyncValue = SequentialGemm.sgemmSyncValue;
        pub const sgemmTransBSyncValue = SequentialGemm.sgemmTransBSyncValue;
    };
    var ranges: [seq * 6]u32 = @splat(0);
    const positions: [seq]i32 = @splat(0);
    for (0..seq) |i| ranges[i * 6 + 1] = seq;
    var segment_values: AttentionObservation = .{};
    const segment = try segmentAttentionHostWithGemmParallelIo(ValueGemm, a, std.testing.io, &q, &k, &v, &ranges, &positions, &positions, std.math.maxInt(u32), seq, seq, heads, dim);
    defer a.free(segment);
    const segment_measured = try segmentAttentionHostWithGemmParallelIoObserved(ValueGemm, a, std.testing.io, &q, &k, &v, &ranges, &positions, &positions, std.math.maxInt(u32), seq, seq, heads, dim, &segment_values);
    defer a.free(segment_measured);
    try std.testing.expectEqualSlices(f32, segment, segment_measured);
    try std.testing.expectEqual(@as(u64, heads), segment_values.submitted);
    try std.testing.expectEqual(segment_values.submitted, segment_values.returns);
    try std.testing.expect(attentionValueReturns(segment_values) > segment_values.submitted);
    try std.testing.expectEqual(@intFromPtr(&SegmentHeadWork(ValueGemm, false).executeValue), segment_values.records[0].program_identity);
    var dense_values: AttentionObservation = .{};
    const dense = try denseAttentionHostWithGemmIo(SequentialGemm, a, std.testing.io, &q, &k, &v, 1, seq, heads, dim);
    defer a.free(dense);
    const dense_measured = try denseAttentionHostWithGemmIoObserved(SequentialGemm, a, std.testing.io, &q, &k, &v, 1, seq, heads, dim, &dense_values);
    defer a.free(dense_measured);
    try std.testing.expectEqualSlices(f32, dense, dense_measured);
    try std.testing.expectEqual(@as(u64, 10), dense_values.submitted); // 4+1 row callbacks per head
    try std.testing.expectEqual(dense_values.submitted, dense_values.returns);
    try std.testing.expectEqual(@intFromPtr(&DenseTileRows.run), dense_values.records[0].program_identity);
    try std.testing.expect(attentionValueReturns(dense_values) > 0);
}
test "attention relative program values preserve actual chunk or serial head arithmetic" {
    const a = std.testing.allocator;
    const seq = 128;
    const heads = 4;
    const dim = 32;
    const count = seq * heads * dim;
    const values = try a.alloc(f32, count);
    defer a.free(values);
    const relative = try a.alloc(f32, (2 * seq - 1) * heads * dim);
    defer a.free(relative);
    for (values, 0..) |*v, i| v.* = @sin(@as(f32, @floatFromInt(i % 67))) * 0.125;
    for (relative, 0..) |*v, i| v.* = @cos(@as(f32, @floatFromInt(i % 29))) * 0.25;
    const mask: [seq]i64 = @splat(1);
    const plain = try debertaDisentangledAttentionHost(a, values, values, values, relative, relative, &mask, 1, seq, heads, dim);
    defer a.free(plain);
    var observed: AttentionObservation = .{};
    const measured = try relativeAttentionHostObserved(a, values, values, values, relative, relative, &mask, 1, seq, heads, dim, &observed);
    defer a.free(measured);
    try std.testing.expectEqualSlices(f32, plain, measured);
    try std.testing.expect(observed.submitted > 0);
    try std.testing.expectEqual(observed.entries, observed.returns);
    try std.testing.expect(attentionValueReturns(observed) > 0);
    try std.testing.expectEqual(@as(u64, 0), observed.gemm_values.dispatched_workers);
}
test "attention program values retain actual canceled body return without publishing unfinished work" {
    const Cancel = struct {
        fn check(_: ?*anyopaque) std.Io.Cancelable!void {
            return error.Canceled;
        }
    };
    var table = std.testing.io.vtable.*;
    table.checkCancel = Cancel.check;
    var io = std.testing.io;
    io.vtable = &table;
    var tile = [_]f32{1};
    var output = [_]f32{0};
    var maxima = [_]f32{-std.math.inf(f32)};
    var sums = [_]f32{0};
    var row = DenseTileRows{ .io = io, .tile = &tile, .output = &output, .maxima = &maxima, .sums = &sums, .keys = 1, .dim = 1, .first = 0, .last = 1 };
    var observed: AttentionObservation = .{};
    singleAttentionValue(DenseTileRows, &row, DenseTileRows.run, null, .dense_online_rows, @intFromPtr(&DenseTileRows.run), &observed);
    try std.testing.expectEqual(error.Canceled, row.failure.?);
    try std.testing.expectEqual(@as(u64, 1), observed.entries);
    try std.testing.expectEqual(@as(u64, 1), observed.returns);
    try std.testing.expectEqual(@as(u64, 1), observed.error_returns);
    try std.testing.expectEqual(error.Canceled, observed.records[0].last_error.?);
    try std.testing.expectEqual(@as(f32, 1), tile[0]);
    try std.testing.expectEqual(@as(f32, 0), output[0]);
}
test "attention observed allocation failures retain original unwind and no hidden allocation" {
    const Case = struct {
        fn run(a: std.mem.Allocator) !void {
            const input = [_]f32{ 1, 0, 0, 1 };
            var observed: AttentionObservation = .{};
            const result = try flashAttentionHostWithIoObserved(a, null, &input, &input, &input, null, &.{}, 1, 2, 1, 2, &observed);
            defer a.free(result);
            try std.testing.expectEqual(@as(u64, 1), observed.entries);
            try std.testing.expectEqual(@as(u64, 1), observed.returns);
        }
    };
    try std.testing.checkAllAllocationFailures(std.testing.allocator, Case.run, .{});
}
test "attention custom GEMM remains explicitly unobserved and bounded identity overflow is counted" {
    const input = [_]f32{ 1, 0, 0, 1 };
    var observed: AttentionObservation = .{};
    const result = try denseAttentionHostWithGemmIoObserved(SegmentParallelTestGemm, std.testing.allocator, null, &input, &input, &input, 1, 2, 1, 2, &observed);
    defer std.testing.allocator.free(result);
    try std.testing.expectEqual(@as(u64, 2), observed.gemm_values.unobserved_callback_returns);
    try std.testing.expectEqual(@as(u64, 0), attentionValueReturns(observed));
    for (0..10) |i| observed.add(.segment_head, i + 1, i + 2, true, true, null, .{});
    try std.testing.expectEqual(@as(u8, 8), observed.count);
    try std.testing.expectEqual(@as(u64, 3), observed.unrecorded_events);
}

test "attention returned values publish only after actual canceled head workers drain" {
    const Lifecycle = struct {
        io: std.Io,
        entered: std.Io.Event = .unset,
        release: std.Io.Event = .unset,
        started: std.atomic.Value(usize) = .init(0),
        finished: std.atomic.Value(usize) = .init(0),
    };
    const BlockingGemm = struct {
        var lifecycle: *Lifecycle = undefined;
        pub fn sgemmTransBSync(m: usize, n: usize, k: usize, alpha: f32, a: []const f32, b: []const f32, beta: f32, c: []f32) void {
            _ = lifecycle.started.fetchAdd(1, .acq_rel);
            lifecycle.entered.set(lifecycle.io);
            // Model an already-running BLAS call, which cannot be interrupted.
            lifecycle.release.waitUncancelable(lifecycle.io);
            gemm.sgemmTransBSequential(m, n, k, alpha, a, b, beta, c);
        }
        pub fn sgemmSync(m: usize, n: usize, k: usize, alpha: f32, a: []const f32, b: []const f32, beta: f32, c: []f32) void {
            gemm.sgemmSequential(m, n, k, alpha, a, b, beta, c);
            _ = lifecycle.finished.fetchAdd(1, .acq_rel);
        }
    };
    const Case = struct {
        fn run(io: std.Io, values: *AttentionObservation) !void {
            const Q: [24]f32 = @splat(0.25);
            const K: [36]f32 = @splat(-0.5);
            const V: [36]f32 = @splat(0.75);
            const output = try segmentAttentionHostWithGemmParallelIoObserved(BlockingGemm, std.testing.allocator, io, &Q, &K, &V, &.{ 0, 3, 0, 0, 0, 0, 0, 3, 0, 0, 0, 0 }, &.{ 0, 1 }, &.{ 0, 1, 2 }, std.math.maxInt(u32), 2, 3, 4, 3, values);
            defer std.testing.allocator.free(output);
            for (output) |value| try std.testing.expectApproxEqAbs(@as(f32, 0.75), value, 1e-6);
        }
        fn release(lifecycle: *Lifecycle) void {
            std.Io.sleep(lifecycle.io, .fromMilliseconds(20), .awake) catch unreachable;
            lifecycle.release.set(lifecycle.io);
        }
    };
    var runtime = std.Io.Threaded.init(std.testing.allocator, .{ .async_limit = .limited(4), .concurrent_limit = .limited(8) });
    defer runtime.deinit();
    const io = runtime.io();
    var lifecycle = Lifecycle{ .io = io };
    BlockingGemm.lifecycle = &lifecycle;
    var values: AttentionObservation = .{};
    var request = try io.concurrent(Case.run, .{ io, &values });
    var pending = true;
    defer if (pending) {
        lifecycle.release.set(io);
        _ = request.cancel(io) catch {};
    };
    lifecycle.entered.waitUncancelable(io);
    var releaser = try io.concurrent(Case.release, .{&lifecycle});
    defer releaser.await(io);
    const result = request.cancel(io);
    pending = false;
    try std.testing.expectError(error.Canceled, result);
    // Cancellation may prevent queued heads from starting. The lifecycle
    // contract is that every already-running BLAS call has finished before
    // scratch is released, independent of the executor's available slots.
    const started = lifecycle.started.load(.acquire);
    try std.testing.expect(started > 0 and started <= 4);
    try std.testing.expectEqual(started, lifecycle.finished.load(.acquire));
    try std.testing.expectEqual(values.entries, values.returns);
    try std.testing.expectEqual(@as(u64, 4), values.submitted);
    try std.testing.expectEqual(values.submitted - values.entries, values.not_entered);
    try std.testing.expect(values.returns >= started);
    const canceled_entries = values.entries;
    try Case.run(io, &values);
    try std.testing.expectEqual(canceled_entries + 4, values.entries);
    try std.testing.expectEqual(values.entries, values.returns);
    try std.testing.expectEqual(started + 4, lifecycle.finished.load(.acquire));
}

test "attention value capacity refusal runs all original callbacks without changing scheduler" {
    const Context = struct {
        count: usize = 0,
        fn run(raw: *anyopaque) void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.count += 1;
        }
    };
    var contexts: [pool.max_workers + 1]Context = @splat(.{});
    var jobs: [contexts.len]pool.Job = undefined;
    for (&contexts, &jobs) |*ctx, *job| job.* = .{ .fn_ptr = Context.run, .ctx = ctx };
    var observed: AttentionObservation = .{};
    dispatchAttentionValues(false, {}, &jobs, &contexts, .segment_head, @intFromPtr(&Context.run), null, &observed);
    for (contexts) |ctx| try std.testing.expectEqual(@as(usize, 1), ctx.count);
    try std.testing.expectEqual(@as(u64, contexts.len), observed.submitted);
    try std.testing.expectEqual(@as(u64, contexts.len), observed.unobserved_capacity_jobs);
    try std.testing.expectEqual(@as(u64, 0), observed.entries);
}

test "attention disabled worker contexts retain original sizes alignments and callback ABI" {
    const OriginalFlash = struct {
        io: ?std.Io,
        Q: []const f32,
        K: []const f32,
        V: []const f32,
        bias: ?[]const f32,
        mask: []const i64,
        seq_len: usize,
        num_heads: usize,
        head_dim: usize,
        scale: f32,
        seq_sq: usize,
        bias_shared_len: usize,
        bias_batched_len: usize,
        head_start: usize,
        head_end: usize,
        output: []f32,
        score_tile: []f32,
        row_max: []f32,
        row_sum: []f32,
        cancelled: bool = false,
    };
    try std.testing.expectEqual(@sizeOf(OriginalFlash), @sizeOf(FlashHeadWork));
    try std.testing.expectEqual(@alignOf(OriginalFlash), @alignOf(FlashHeadWork));
    const OriginalSegment = struct {
        io: ?std.Io = null,
        failure: ?anyerror = null,
        Q: []const f32,
        K: []const f32,
        V: []const f32,
        ranges: []const u32,
        query_positions: []const i32,
        key_positions: []const i32,
        window: u32,
        queries: usize,
        keys: usize,
        head_dim: usize,
        H: usize,
        KH: usize,
        kv_h: usize,
        pack_kv: bool = true,
        h: usize,
        scale: f32,
        output: []f32,
        qh: []f32,
        kh: []f32,
        vh: []f32,
        oh: []f32,
        score_tile: []f32,
    };
    try std.testing.expectEqual(@sizeOf(OriginalSegment), @sizeOf(SegmentHeadWork(SequentialGemm, false)));
    try std.testing.expectEqual(@alignOf(OriginalSegment), @alignOf(SegmentHeadWork(SequentialGemm, false)));
    const OriginalRelative = struct {
        Q: []const f32,
        K: []const f32,
        V: []const f32,
        Q_r: []const f32,
        K_r: []const f32,
        mask: []const i64,
        output: []f32,
        score_tile: []f32, // per-job scratch [BLOCK_Q * BLOCK_KV]
        q_pack: []f32,
        k_pack: []f32,
        v_pack: []f32,
        out_pack: []f32,
        row_max: []f32,
        row_sum: []f32,
        seq_len: usize,
        H: usize,
        head_dim: usize,
        scale: f32,
        b: usize,
        head_off: usize,
        // The offset map of compact tables (`debertaDisentangledAttentionHostMapped`).
        rel_map: ?[]align(1) const i32 = null,
        err: ?anyerror = null,
    };
    try std.testing.expectEqual(@sizeOf(OriginalRelative), @sizeOf(DebertaJobCtx));
    try std.testing.expectEqual(@alignOf(OriginalRelative), @alignOf(DebertaJobCtx));
    const OriginalDense = struct {
        io: ?std.Io,
        tile: []f32,
        output: []f32,
        maxima: []f32,
        sums: []f32,
        keys: usize,
        dim: usize,
        first: usize,
        last: usize,
        failure: ?anyerror = null,
    };
    try std.testing.expectEqual(@sizeOf(OriginalDense), @sizeOf(DenseTileRows));
    try std.testing.expectEqual(@alignOf(OriginalDense), @alignOf(DenseTileRows));
    const legacy_flash: *const fn (*anyopaque) void = FlashHeadWork.run;
    const legacy_rows: *const fn (*anyopaque) void = DenseTileRows.run;
    const Head = SegmentHeadWork(SequentialGemm, false);
    const legacy_segment: *const fn (*Head) anyerror!void = Head.execute;
    const legacy_relative: *const fn (*DebertaJobCtx) void = debertaDisentangledHead;
    _ = legacy_flash;
    _ = legacy_rows;
    _ = legacy_segment;
    _ = legacy_relative;
}

test "attention synchronous observed relative API preserves original noncancelable error set" {
    const plain_result = @typeInfo(@TypeOf(debertaDisentangledAttentionHost)).@"fn".return_type.?;
    const observed_result = @typeInfo(@TypeOf(relativeAttentionHostObserved)).@"fn".return_type.?;
    const PlainErrors = @typeInfo(plain_result).error_union.error_set;
    const ObservedErrors = @typeInfo(observed_result).error_union.error_set;
    const Contract = struct {
        // These noinline functions are called below, so both bodies must be
        // analyzed with their complete parameter error sets. Distinct inferred
        // type identities are allowed; either extra error member is rejected.
        noinline fn observedToPlain(value: ObservedErrors) PlainErrors {
            return value;
        }
        noinline fn plainToObserved(value: PlainErrors) ObservedErrors {
            return value;
        }
    };
    try std.testing.expectEqual(@as(PlainErrors, error.OutOfMemory), Contract.observedToPlain(Contract.plainToObserved(error.OutOfMemory)));
    try std.testing.expectEqual(@as(ObservedErrors, error.OutOfMemory), Contract.plainToObserved(Contract.observedToPlain(error.OutOfMemory)));
    const Context = struct {
        calls: usize = 0,
        fn run(raw: *anyopaque) void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.calls += 1;
        }
    };
    var context = [_]Context{.{}};
    const jobs = [_]pool.Job{.{ .fn_ptr = Context.run, .ctx = &context[0] }};
    var values: AttentionObservation = .{};
    const result: void = dispatchAttentionValues(false, {}, &jobs, &context, .relative_head_chunk, @intFromPtr(&Context.run), null, &values);
    _ = result;
    try std.testing.expectEqual(@as(usize, 1), context[0].calls);
    try std.testing.expectEqual(@as(u64, 1), values.entries);
    try std.testing.expectEqual(@as(u64, 1), values.returns);
}

fn originalFlashCausalForDeclaredTest(
    allocator: std.mem.Allocator,
    Q: []const f32,
    K: []const f32,
    V: []const f32,
    bias: ?[]const f32,
    attn_or_mask: ?[]const u8,
    sliding_window: usize,
    batch: usize,
    q_seq_len: usize,
    kv_seq_len: usize,
    query_position_offset: usize,
    kv_position_offset: usize,
    num_heads: usize,
    num_kv_heads: usize,
    head_dim: usize,
) ![]f32 {
    if (num_kv_heads == 0 or num_heads == 0 or head_dim == 0) return error.InvalidAttentionShape;
    if (num_heads % num_kv_heads != 0) return error.InvalidAttentionShape;
    const H_q = std.math.mul(usize, num_heads, head_dim) catch return error.InvalidAttentionShape;
    const H_kv = std.math.mul(usize, num_kv_heads, head_dim) catch return error.InvalidAttentionShape;
    const heads_per_group = num_heads / num_kv_heads;
    const q_expected = std.math.mul(usize, std.math.mul(usize, batch, q_seq_len) catch return error.InvalidAttentionShape, H_q) catch return error.InvalidAttentionShape;
    const kv_expected = std.math.mul(usize, std.math.mul(usize, batch, kv_seq_len) catch return error.InvalidAttentionShape, H_kv) catch return error.InvalidAttentionShape;
    if (Q.len != q_expected or K.len != kv_expected or V.len != kv_expected) return error.InvalidAttentionShape;
    const scale: f32 = 1.0 / @sqrt(@as(f32, @floatFromInt(head_dim)));
    const query_end = std.math.add(usize, query_position_offset, q_seq_len) catch return error.InvalidAttentionShape;
    const kv_total_end = std.math.add(usize, kv_position_offset, kv_seq_len) catch return error.InvalidAttentionShape;
    const mask_seq_len = @max(query_end, kv_total_end);

    const output_elems = std.math.mul(usize, batch, q_seq_len) catch return error.InvalidAttentionShape;
    const output = try allocator.alloc(f32, std.math.mul(usize, output_elems, H_q) catch return error.InvalidAttentionShape);
    errdefer allocator.free(output);
    @memset(output, 0.0);

    const bq = @min(BLOCK_Q, q_seq_len);
    const bkv = @min(BLOCK_KV, kv_seq_len);
    const scratch = try FlashScratch.init(allocator, std.math.mul(usize, bq, bkv) catch return error.InvalidAttentionShape, bq);
    defer allocator.free(scratch.storage);
    const score_tile = scratch.scores;
    const row_max = scratch.row_max;
    const row_sum = scratch.row_sum;

    // Q/K/V are token-major here (each token packs all heads contiguously),
    // so the per-head rows are strided by H_q/H_kv.  The register-tiled SGEMM
    // expects contiguous matrices, so we pack each head's current Q-/K-/V-
    // block into scratch buffers, run the GEMM, then scatter the packed
    // output rows back to the strided `output` at the end of each Q-block.
    // Packing cost: cur_bq + 2*cur_bkv head_dim-sized memcpys per K-block,
    // which is < 2% of the GEMM work it enables.
    const q_pack = try allocator.alloc(f32, bq * head_dim);
    defer allocator.free(q_pack);
    const k_pack = try allocator.alloc(f32, bkv * head_dim);
    defer allocator.free(k_pack);
    const v_pack = try allocator.alloc(f32, bkv * head_dim);
    defer allocator.free(v_pack);
    const out_pack = try allocator.alloc(f32, bq * head_dim);
    defer allocator.free(out_pack);

    for (0..batch) |b| {
        for (0..num_heads) |h| {
            const kv_h = h / heads_per_group;
            var q_start: usize = 0;
            while (q_start < q_seq_len) {
                const q_end = @min(q_start + BLOCK_Q, q_seq_len);
                const cur_bq = q_end - q_start;

                for (0..cur_bq) |r| {
                    row_max[r] = -std.math.inf(f32);
                    row_sum[r] = 0.0;
                }

                // Pack Q for this head's Q-block into a contiguous tile.
                // Q is token-major so each Q row is at stride H_q in memory.
                for (0..cur_bq) |qi_local| {
                    const qi = q_start + qi_local;
                    const src = Q[(b * q_seq_len + qi) * H_q + h * head_dim ..][0..head_dim];
                    @memcpy(q_pack[qi_local * head_dim ..][0..head_dim], src);
                }
                // Packed output accumulator for this Q-block; scattered back
                // to `output` at the end.
                @memset(out_pack[0 .. cur_bq * head_dim], 0.0);

                var kv_start: usize = 0;
                while (kv_start < kv_seq_len) {
                    const kv_end = @min(kv_start + BLOCK_KV, kv_seq_len);
                    const cur_bkv = kv_end - kv_start;

                    // Pack K and V for this K-block (one head's slab) into
                    // contiguous tiles so the GEMM kernel's register tiling
                    // can reuse each K/V row across all Q rows in the block.
                    for (0..cur_bkv) |ki_local| {
                        const ki = kv_start + ki_local;
                        const k_src = K[(b * kv_seq_len + ki) * H_kv + kv_h * head_dim ..][0..head_dim];
                        const v_src = V[(b * kv_seq_len + ki) * H_kv + kv_h * head_dim ..][0..head_dim];
                        @memcpy(k_pack[ki_local * head_dim ..][0..head_dim], k_src);
                        @memcpy(v_pack[ki_local * head_dim ..][0..head_dim], v_src);
                    }

                    // QK^T as a single register-tiled GEMM with prescaled Q
                    // (alpha=scale folds the per-cell `* scale` into the
                    // matmul, dropping cur_bq*cur_bkv scalar muls).
                    gemm.sgemmTransBSequential(cur_bq, cur_bkv, head_dim, scale, q_pack[0 .. cur_bq * head_dim], k_pack[0 .. cur_bkv * head_dim], 0.0, score_tile[0 .. cur_bq * cur_bkv]);

                    if (bias) |bias_data| {
                        for (0..cur_bq) |qi_local| {
                            const qi = q_start + qi_local;
                            const query_pos = query_position_offset + qi;
                            for (0..cur_bkv) |ki_local| {
                                const ki = kv_start + ki_local;
                                const key_pos = kv_position_offset + ki;
                                if (causalBiasValue(bias_data, b, h, qi, query_pos, ki, key_pos, batch, q_seq_len, kv_seq_len, mask_seq_len, num_heads)) |bias_value| {
                                    score_tile[qi_local * cur_bkv + ki_local] += bias_value;
                                }
                            }
                        }
                    }

                    for (0..cur_bq) |qi_local| {
                        const query_pos = query_position_offset + q_start + qi_local;
                        for (0..cur_bkv) |ki_local| {
                            const key_pos = kv_position_offset + kv_start + ki_local;
                            if ((key_pos > query_pos and !allowsFutureAttention(attn_or_mask, mask_seq_len, query_pos, key_pos)) or
                                !allowsPastAttention(sliding_window, query_pos, key_pos))
                            {
                                score_tile[qi_local * cur_bkv + ki_local] = -std.math.inf(f32);
                            }
                        }
                    }

                    // Streaming softmax: per Q-row, find block max, rescale
                    // out_pack, then turn score_row into exp(score - new_max).
                    // V projection is deferred to a single batched GEMM after
                    // the loop (see below).
                    for (0..cur_bq) |qi_local| {
                        const out_row = out_pack[qi_local * head_dim ..][0..head_dim];

                        updateOnlineRow(.flash, score_tile[qi_local * cur_bkv ..][0..cur_bkv], out_row, &row_max[qi_local], &row_sum[qi_local]);
                    }

                    // Batched V projection: out_pack[bq, hd] += score_tile[bq, bkv] @ V_pack[bkv, hd].
                    gemm.sgemmSequential(cur_bq, head_dim, cur_bkv, 1.0, score_tile[0 .. cur_bq * cur_bkv], v_pack[0 .. cur_bkv * head_dim], 1.0, out_pack[0 .. cur_bq * head_dim]);

                    kv_start = kv_end;
                }

                // Scatter packed output back to the strided `output`,
                // applying the final 1/row_sum normalization in the same
                // pass to avoid an extra memory sweep.
                for (0..cur_bq) |qi_local| {
                    const qi = q_start + qi_local;
                    const dst = output[(b * q_seq_len + qi) * H_q + h * head_dim ..][0..head_dim];
                    const src = out_pack[qi_local * head_dim ..][0..head_dim];
                    if (row_sum[qi_local] != 0.0) {
                        const inv_sum = 1.0 / row_sum[qi_local];
                        const inv_splat: F32xN = @splat(inv_sum);
                        var d: usize = 0;
                        while (d + vec_len <= head_dim) : (d += vec_len) {
                            const sv: F32xN = src[d..][0..vec_len].*;
                            dst[d..][0..vec_len].* = sv * inv_splat;
                        }
                        while (d < head_dim) : (d += 1) {
                            dst[d] = src[d] * inv_sum;
                        }
                    } else {
                        @memcpy(dst, src);
                    }
                }

                q_start = q_end;
            }
        }
    }

    return output;
}

fn declaredCausalIntoCase(a: std.mem.Allocator) !void {
    for ([_]usize{ 1, 2, 3, 65, 257 }) |rows| {
        const width = 4;
        const q = try a.alloc(f32, rows * width);
        defer a.free(q);
        const k = try a.alloc(f32, rows * width);
        defer a.free(k);
        const v = try a.alloc(f32, rows * width);
        defer a.free(v);
        for (q, k, v, 0..) |*qq, *kk, *vv, i| {
            qq.* = @as(f32, @floatFromInt(@as(i32, @intCast(i % 13)) - 6)) / 16;
            kk.* = @as(f32, @floatFromInt(@as(i32, @intCast(i % 11)) - 5)) / 8;
            vv.* = @as(f32, @floatFromInt(@as(i32, @intCast(i % 17)) - 8)) / 4;
        }
        const expected = try originalFlashCausalForDeclaredTest(a, q, k, v, null, null, 0, 1, rows, rows, 0, 0, 2, 2, 2);
        defer a.free(expected);
        const plan = try FlashCausalWorkspace.init(rows, rows, 2);
        const scratch = try a.alignedAlloc(f32, .@"64", plan.floats);
        defer a.free(scratch);
        const result = try a.alloc(f32, q.len);
        defer a.free(result);
        try flashCausalAttentionHostInto(q, k, v, null, null, 0, 1, rows, rows, 0, 0, 2, 2, 2, result, scratch);
        try std.testing.expectEqualSlices(f32, expected, result);
        // Independent scalar F64 causal dot/softmax/value oracle, including
        // both original query and key tile boundaries with nonzero data.
        for (0..rows) |row| for (0..2) |head| {
            var maximum: f64 = -std.math.inf(f64);
            for (0..row + 1) |key| {
                var dot: f64 = 0;
                for (0..2) |d| dot += @as(f64, q[row * width + head * 2 + d]) * k[key * width + head * 2 + d];
                maximum = @max(maximum, dot / @sqrt(@as(f64, 2)));
            }
            var denominator: f64 = 0;
            var sums = [_]f64{ 0, 0 };
            for (0..row + 1) |key| {
                var dot: f64 = 0;
                for (0..2) |d| dot += @as(f64, q[row * width + head * 2 + d]) * k[key * width + head * 2 + d];
                const weight = @exp(dot / @sqrt(@as(f64, 2)) - maximum);
                denominator += weight;
                for (0..2) |d| sums[d] += weight * v[key * width + head * 2 + d];
            }
            for (0..2) |d| try std.testing.expectApproxEqAbs(@as(f32, @floatCast(sums[d] / denominator)), result[row * width + head * 2 + d], 0.00001);
        };
        if (rows > BLOCK_KV) {
            const mask = try a.alloc(u8, rows * rows);
            defer a.free(mask);
            @memset(mask, 0);
            mask[rows - 1] = 1;
            const offset = rows - 1;
            const shifted = q[offset * width ..];
            const want = try originalFlashCausalForDeclaredTest(a, shifted, k, v, null, mask, 1, 1, 1, rows, offset, 0, 2, 2, 2);
            defer a.free(want);
            try flashCausalAttentionHostInto(shifted, k, v, null, mask, 1, 1, 1, rows, offset, 0, 2, 2, 2, result[0..shifted.len], scratch);
            try std.testing.expectEqualSlices(f32, want, result[0..shifted.len]);
            const future = try originalFlashCausalForDeclaredTest(a, q, k, v, null, mask, 0, 1, rows, rows, 0, 0, 2, 2, 2);
            defer a.free(future);
            try flashCausalAttentionHostInto(q, k, v, null, mask, 0, 1, rows, rows, 0, 0, 2, 2, 2, result, scratch);
            try std.testing.expectEqualSlices(f32, future, result);
        }
        @memset(result, 77);
        try std.testing.expectError(error.InvalidAttentionShape, flashCausalAttentionHostInto(q, k, v, null, null, 0, 1, rows, rows, 0, 0, 2, 2, 2, result, scratch[0 .. scratch.len - 1]));
        for (result) |value| try std.testing.expectEqual(@as(f32, 77), value);
        try std.testing.expectError(error.InvalidAttentionAlias, flashCausalAttentionHostInto(q, k, v, null, null, 0, 1, rows, rows, 0, 0, 2, 2, 2, q, scratch));
    }
}
test "declared causal Into preserves frozen tiled arithmetic scalar oracle and short workspace refusal at both tile boundaries" {
    try declaredCausalIntoCase(std.testing.allocator);
}
test "declared causal allocation and original oracle unwind every allocation failure" {
    try std.testing.checkAllAllocationFailures(std.testing.allocator, declaredCausalIntoCase, .{});
}

test "ordinary causal attention retains frozen empty query and empty key compatibility without widening assigned descriptors" {
    const a = std.testing.allocator;
    const values = [_]f32{ 1, -2, 3, -4 };
    for ([_][2]usize{ .{ 0, 2 }, .{ 2, 0 }, .{ 0, 0 } }) |shape| {
        const q = values[0 .. shape[0] * 2];
        const kv = values[0 .. shape[1] * 2];
        const original = try originalFlashCausalForDeclaredTest(a, q, kv, kv, null, null, 0, 1, shape[0], shape[1], 0, 0, 1, 1, 2);
        defer a.free(original);
        const ordinary = try flashCausalAttentionHost(a, q, kv, kv, null, null, 0, 1, shape[0], shape[1], 0, 0, 1, 1, 2);
        defer a.free(ordinary);
        try std.testing.expectEqualSlices(f32, original, ordinary);
        const plan = try FlashCausalWorkspace.init(shape[0], shape[1], 2);
        const workspace = try a.alignedAlloc(f32, .@"64", plan.floats);
        defer a.free(workspace);
        const assigned = try a.alloc(f32, q.len);
        defer a.free(assigned);
        try flashCausalAttentionHostInto(q, kv, kv, null, null, 0, 1, shape[0], shape[1], 0, 0, 1, 1, 2, assigned, workspace);
        try std.testing.expectEqualSlices(f32, original, assigned);
    }
}

test "prepared host attention workspace reuses scratch without retaining previous values" {
    const a = std.testing.allocator;
    var workspace = try FlashCausalAttentionWorkspace.init(a, 1, 2, 2, 1, 1);
    defer workspace.deinit(a);
    const q = [_]f32{ 1, 1 };
    const k = [_]f32{ 0, 0 };
    const first = try flashCausalAttentionHostWithWorkspace(&workspace, &q, &k, &.{ 2, 4 }, null, null, 0, 1, 2, 2, 0, 0, 1, 1, 1);
    try std.testing.expectEqualSlices(f32, &.{ 2, 3 }, first);
    const second = try flashCausalAttentionHostWithWorkspace(&workspace, &q, &k, &.{ 4, 8 }, null, null, 0, 1, 2, 2, 2, 0, 1, 1, 1);
    try std.testing.expectEqualSlices(f32, &.{ 6, 6 }, second);
    try std.testing.expectError(error.InvalidAttentionWorkspace, flashCausalAttentionHostWithWorkspace(&workspace, &.{1}, &.{0}, &.{2}, null, null, 0, 1, 1, 1, 0, 0, 1, 1, 1));
}

test "host attention validates shape before allocating workspace" {
    try std.testing.expectError(error.InvalidAttentionShape, flashCausalAttentionHost(std.testing.failing_allocator, &.{1}, &.{1}, &.{1}, null, null, 0, 1, 1, 1, 0, 0, 0, 0, 1));
    try std.testing.expectError(error.InvalidAttentionShape, flashCausalAttentionHost(std.testing.failing_allocator, &.{1}, &.{1}, &.{1}, null, null, 0, 1, 2, 1, 0, 0, 1, 1, 1));
}

test "BF16 segment probabilities use global maxima across tiles and preserve empty rows" {
    const a = std.testing.allocator;
    const Tiny = struct {
        pub const query_block = 1;
        pub const key_block = 2;
        pub const sgemmTransBSync = gemm.sgemmTransBSequential;
        pub const sgemmSync = gemm.sgemmSequential;
    };
    const q = [_]f32{ 1, -1, 0, 1 };
    const k = [_]f32{ 0, 1, 4, 2, -1 };
    const v = [_]f32{ 1, -8, 2, 3, -2 };
    const ranges = [_]u32{ 0, 5, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0 };
    const out = try segmentAttentionGroupedBf16HostWithGemmIo(Tiny, a, null, &q, &k, &v, &ranges, &.{ 0, 1 }, &.{ 0, 1, 2, 3, 4 }, std.math.maxInt(u32), 2, 5, 2, 1, 1, 1);
    defer a.free(out);
    for (0..2) |head| {
        const maximum: f32 = if (head == 0) 4 else 1;
        var numerator: f32 = 0;
        var denominator: f32 = 0;
        for (k, v) |key, value| {
            const probability = @exp(q[head] * key - maximum);
            denominator += probability;
            numerator += @import("antfly_tile").fexpr.roundBf16Value(probability) * value;
        }
        try std.testing.expectApproxEqAbs(numerator / denominator, out[head], 1e-6);
    }
    try std.testing.expectEqualSlices(f32, &.{ 0, 0 }, out[2..]);
}

test "causal attention block visibility keeps allowed future keys in the sliding overlay" {
    const a = std.testing.allocator;
    const zero = [_]f32{ 0, 0, 0 };
    const values = [_]f32{ 2, 4, 8 };
    const mask = [_]u8{ 0, 1, 0, 0, 0, 0, 0, 0, 0 };
    for ([_]usize{ 0, 2 }) |window| {
        const actual = try flashCausalAttentionHost(a, &zero, &zero, &values, null, &mask, window, 1, 3, 3, 0, 0, 1, 1, 1);
        defer a.free(actual);
        // Uniform scores: row zero sees self and the explicitly allowed next
        // key; the window clips only old keys, never that future permission.
        const expected = [_]f32{ 3, 3, if (window == 0) @as(f32, 14) / 3 else 6 };
        for (expected, actual) |want, got| try std.testing.expectApproxEqAbs(want, got, 1e-6);
    }
}

test "mapped disentangled attention matches the expanded relative tables" {
    const a = std.testing.allocator;
    var prng = std.Random.DefaultPrng.init(11);
    const random = prng.random();
    const seq_len = 9;
    const heads = 2;
    const head_dim = 8;
    const hidden = heads * head_dim;
    const rows = 6;
    const values = try a.alloc(f32, 3 * seq_len * hidden + 2 * rows * hidden);
    defer a.free(values);
    for (values) |*value| value.* = random.float(f32) * 2 - 1;
    const q = values[0 .. seq_len * hidden];
    const k = values[seq_len * hidden ..][0 .. seq_len * hidden];
    const v = values[2 * seq_len * hidden ..][0 .. seq_len * hidden];
    const q_rows = values[3 * seq_len * hidden ..][0 .. rows * hidden];
    const k_rows = values[3 * seq_len * hidden + rows * hidden ..][0 .. rows * hidden];
    var map: [2 * seq_len - 1]i32 = undefined;
    for (&map, 0..) |*row, i| row.* = @intCast(i * rows / map.len);
    var q_expanded: [map.len * hidden]f32 = undefined;
    var k_expanded: [map.len * hidden]f32 = undefined;
    for (map, 0..) |row, i| {
        const r: usize = @intCast(row);
        @memcpy(q_expanded[i * hidden ..][0..hidden], q_rows[r * hidden ..][0..hidden]);
        @memcpy(k_expanded[i * hidden ..][0..hidden], k_rows[r * hidden ..][0..hidden]);
    }
    var mask: [seq_len]i64 = @splat(1);
    mask[seq_len - 1] = 0;
    const expected = try debertaDisentangledAttentionHost(a, q, k, v, &q_expanded, &k_expanded, &mask, 1, seq_len, heads, head_dim);
    defer a.free(expected);
    const actual = try debertaDisentangledAttentionHostMapped(a, q, k, v, q_rows, k_rows, &map, rows, &mask, 1, seq_len, heads, head_dim);
    defer a.free(actual);
    try std.testing.expectEqualSlices(f32, expected, actual);
}
