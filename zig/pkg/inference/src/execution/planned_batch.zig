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

//! Scheduled decode steps of several sequences as one planned forward.
//!
//! Each sequence keeps paged views of its KV (`gpt.PlainKvCache.initPaged`)
//! from its first planned step until it leaves the batch. A step runs the
//! batch's newest tokens through one forward with `plain_kv_batch`: the
//! projections take every row at once, and each sequence's rows rotate at
//! its own position and attend over its own cache. The plan is keyed by
//! batch size and takes the positions as dynamic inputs.
//!
//! A backend whose wide rows do not compute what its single rows do runs the
//! step's rows one at a time instead (`Rows.each`): the step is still one
//! scheduled step over every sequence, and each sequence gets the tokens it
//! would get alone.

const std = @import("std");
const platform = @import("antfly_platform");
const ops = @import("../ops/ops.zig");
const gpt_arch = @import("../architectures/gpt.zig");
const gpt_mod = @import("../models/gpt.zig");
const plan_mod = @import("../plan/root.zig");
const runtime = @import("../runtime/root.zig");
const decode_batch = @import("decode_batch.zig");
const decode_state_runtime = @import("decode_state_runtime.zig");
const ComputeBackend = ops.ComputeBackend;

/// Above this many rows a step takes the backend's batched attention.
pub const max_rows = 64;

pub const PlannedBatch = struct {
    allocator: std.mem.Allocator,
    cb: ComputeBackend,
    plan: *plan_mod.PlanCompute,
    caches: std.AutoHashMapUnmanaged(Key, *gpt_arch.PlainKvCache) = .empty,
    /// Recurrent layers' state of each sequence a recurrent model's steps
    /// serve (Qwen 3.5): copies of its eager state, two slots per layer
    /// (`gpt.PlainRecurrentState`). A sequence whose step runs eagerly gets
    /// its state written back first (`yieldRows`).
    recurrent: std.AutoHashMapUnmanaged(Key, *Recurrent) = .empty,
    rows: Rows = .wide,
    /// Steps run; with plan stats requested they are logged every 64, since
    /// a server's batch lives until shutdown.
    steps: u64 = 0,

    /// A decode state's process-unique identity: manager addresses and
    /// sequence ids recur across requests.
    const Key = u64;

    const Recurrent = struct {
        state: gpt_arch.PlainRecurrentState,
    };

    /// How a step's rows reach the backend.
    pub const Rows = enum {
        /// One forward over every row.
        wide,
        /// One forward per row. CUDA's K-quant decode kernels are
        /// single-row: they read the q8_1 activations the preceding norm
        /// wrote, and a wider call takes the f32-activation kernels instead.
        /// The two agree to rounding, which is enough to flip a near-tied
        /// greedy choice, so a sequence decoded in a wide step can leave the
        /// text it produces alone.
        each,

        fn of(cb: *const ComputeBackend) Rows {
            if (cb.kind() != .cuda) return .wide;
            return .each;
        }
    };

    pub fn create(allocator: std.mem.Allocator, cb: ComputeBackend) !*PlannedBatch {
        const self = try allocator.create(PlannedBatch);
        errdefer allocator.destroy(self);
        var options = plan_mod.optionsFor(&cb);
        options.adopt_foreign = true;
        self.* = .{ .allocator = allocator, .cb = cb, .plan = try plan_mod.PlanCompute.create(allocator, cb, options), .rows = Rows.of(&cb) };
        return self;
    }

    pub fn destroy(self: *PlannedBatch) void {
        if (plan_mod.stats_requested()) plan_mod.logStats(self.plan);
        self.plan.destroy();
        var it = self.caches.valueIterator();
        while (it.next()) |cache| self.dropCache(cache.*);
        self.caches.deinit(self.allocator);
        var states = self.recurrent.valueIterator();
        while (states.next()) |entry| self.dropRecurrent(entry.*);
        self.recurrent.deinit(self.allocator);
        self.allocator.destroy(self);
    }

    fn dropCache(self: *PlannedBatch, cache: *gpt_arch.PlainKvCache) void {
        cache.deinit(&self.cb);
        self.allocator.destroy(cache);
    }

    fn dropRecurrent(self: *PlannedBatch, entry: *Recurrent) void {
        entry.state.deinit(&self.cb);
        self.allocator.destroy(entry);
    }

    /// Whether every item is one decode row of a paged sequence a planned
    /// step serves. A recurrent model (Qwen 3.5) is served when each item
    /// keeps its recurrent state; its rows run one at a time.
    pub fn serves(config: *const gpt_mod.Config, items: []const decode_batch.Item) bool {
        const recurrent = gpt_arch.qwen35PlainStepServes(config);
        if (items.len == 0 or items.len > max_rows or !(gpt_arch.plainKvServes(config) or recurrent)) return false;
        for (items) |item| {
            const state = item.state;
            // A trimmed or compacted view's rows trail the sequence's
            // positions by the rows it dropped (`kv_position_offset`).
            if (item.query_sequence_len != 1 or item.kv_sequence_len == 0 or item.kv_sequence_len + item.kv_position_offset != item.total_sequence_len) return false;
            if (recurrent and item.kv_position_offset != 0) return false;
            if (state.kv_manager == null or state.sequence_id == null or state.pool_id == null or state.selection_capture_enabled) return false;
            if (recurrent and state.recurrent_state_cache == null) return false;
            if (!recurrent and (state.qwen3vl_mrope_position_delta orelse 0) != 0) return false;
        }
        return true;
    }

    /// Before `items` take an eager step: each sequence's recurrent state
    /// goes back to its eager cache and its slots are dropped, so the eager
    /// step reads the state the planned steps left. A later planned step
    /// copies it again.
    pub fn yieldRows(self: *PlannedBatch, items: []const decode_batch.Item) !void {
        for (items) |item| try self.yieldState(item.state);
    }

    pub fn yieldState(self: *PlannedBatch, state: *NativeDecodeState) !void {
        if (self.recurrent.count() == 0) return;
        const key: Key = decode_state_runtime.batchIdentity(state);
        const removed = self.recurrent.fetchRemove(key) orelse return;
        defer self.dropRecurrent(removed.value);
        try removed.value.state.writeBack(&self.cb);
    }

    /// The recurrent slots of `state`, copied from its eager cache on the
    /// sequence's first planned step at row `position`. Null when the
    /// backend keeps no device state to copy.
    fn recurrentFor(self: *PlannedBatch, config: *const gpt_mod.Config, state: *NativeDecodeState, position: usize) !?*gpt_arch.PlainRecurrentState {
        const key: Key = decode_state_runtime.batchIdentity(state);
        if (self.recurrent.get(key)) |entry| {
            if (entry.state.committed == position) return &entry.state;
            // A step this batch did not run moved the sequence: its eager
            // state is the current one.
            _ = self.recurrent.remove(key);
            self.dropRecurrent(entry);
        }
        const cache = if (state.recurrent_state_cache) |*value| value else return null;
        const entry = try self.allocator.create(Recurrent);
        errdefer self.allocator.destroy(entry);
        entry.* = .{ .state = (try gpt_arch.PlainRecurrentState.borrow(&self.cb, self.allocator, config, cache, position)) orelse {
            self.allocator.destroy(entry);
            return null;
        } };
        errdefer entry.state.deinit(&self.cb);
        try self.recurrent.put(self.allocator, key, entry);
        return &entry.state;
    }

    fn cacheFor(self: *PlannedBatch, config: *const gpt_mod.Config, state: anytype) !*gpt_arch.PlainKvCache {
        const manager = state.kv_manager.?;
        const key: Key = decode_state_runtime.batchIdentity(state);
        if (self.caches.get(key)) |cache| return cache;
        const cache = try self.allocator.create(gpt_arch.PlainKvCache);
        errdefer self.allocator.destroy(cache);
        const ring: gpt_arch.PlainKvCache.Ring = if (state.kv_view) |view| .{ .max_inflight_tokens = view.max_inflight_tokens, .allow_swa_ring = view.allow_swa_ring } else .{};
        cache.* = (try gpt_arch.PlainKvCache.initPaged(&self.cb, self.allocator, config, manager, state.kv_storage, state.sequence_id.?, state.pool_id.?, ring)) orelse return error.UnsupportedOperation;
        errdefer cache.deinit(&self.cb);
        try self.caches.put(self.allocator, key, cache);
        return cache;
    }

    /// Views of sequences that left the batch go once the map holds twice
    /// as many as the step.
    fn prune(self: *PlannedBatch, live: []const *gpt_arch.PlainKvCache) void {
        if (self.caches.count() <= 2 * live.len) return;
        var stale: [max_rows * 2]Key = undefined;
        var count: usize = 0;
        var it = self.caches.iterator();
        while (it.next()) |entry| {
            const kept = for (live) |cache| {
                if (cache == entry.value_ptr.*) break true;
            } else false;
            if (kept or count == stale.len) continue;
            stale[count] = entry.key_ptr.*;
            count += 1;
        }
        for (stale[0..count]) |key| {
            if (self.caches.fetchRemove(key)) |removed| self.dropCache(removed.value);
            // Its sequence left the batch: nothing reads these slots again.
            if (self.recurrent.fetchRemove(key)) |removed| self.dropRecurrent(removed.value);
        }
    }

    /// Sorts `perm` (initially identity) by each row's sequence's stable
    /// batch identity. The scheduler's round-robin leader rotates which
    /// sequence is `items[0]` from step to step, so without this a batch of
    /// the same sequences still hands the plan a call sequence whose row
    /// order keeps changing: every recorded op over `plain_kv_batch` reads
    /// as a fresh, never-seen call, the plan never replays
    /// (`guided_forwards` stays 0) and every step pays a full record
    /// instead of the cheap guided path single-row decode gets. Sorting by
    /// identity gives the same set of sequences the same row every step.
    fn sortRowsByIdentity(items: []const decode_batch.Item, perm: []usize) void {
        for (perm, 0..) |*p, i| p.* = i;
        const Context = struct {
            items: []const decode_batch.Item,
            fn less(self: @This(), a: usize, b: usize) bool {
                return decode_state_runtime.batchIdentity(self.items[a].state) < decode_state_runtime.batchIdentity(self.items[b].state);
            }
        };
        std.mem.sort(usize, perm, Context{ .items = items }, Context.less);
    }

    /// Row `perm[row]` of `items` became row `row` of `rows_out`; undo that
    /// so the result keeps the caller's item order. A stable (unpermuted)
    /// step returns `rows` unchanged, with no extra allocation or copy.
    fn unpermuteRows(allocator: std.mem.Allocator, rows: []f32, perm: []const usize) ![]f32 {
        var identity = true;
        for (perm, 0..) |orig, row| if (orig != row) {
            identity = false;
            break;
        };
        if (identity) return rows;
        const width = rows.len / perm.len;
        const result = try allocator.alloc(f32, rows.len);
        errdefer allocator.free(result);
        for (perm, 0..) |orig, row| @memcpy(result[orig * width ..][0..width], rows[row * width ..][0..width]);
        allocator.free(rows);
        return result;
    }

    /// The logits of each item's newest token, one row per item.
    pub fn forward(self: *PlannedBatch, allocator: std.mem.Allocator, config: *const gpt_mod.Config, items: []const decode_batch.Item, ids: []const i64) ![]f32 {
        if (ids.len != items.len) return error.InvalidBatchDecodeState;
        var perm: [max_rows]usize = undefined;
        sortRowsByIdentity(items, perm[0..items.len]);
        var caches: [max_rows]*gpt_arch.PlainKvCache = undefined;
        var positions: [max_rows]usize = undefined;
        var sorted_ids: [max_rows]i64 = undefined;
        var shifted = false;
        for (perm[0..items.len], 0..) |orig, row| {
            const item = items[orig];
            caches[row] = try self.cacheFor(config, item.state);
            positions[row] = item.kv_sequence_len - 1;
            caches[row].positions = positions[row];
            caches[row].rope_shift = item.kv_position_offset;
            shifted = shifted or item.kv_position_offset != 0;
            sorted_ids[row] = ids[orig];
        }
        self.prune(caches[0..items.len]);
        if (gpt_arch.qwen35PlainStepServes(config)) {
            var states: [max_rows]*gpt_arch.PlainRecurrentState = undefined;
            var deltas: [max_rows]i64 = undefined;
            for (perm[0..items.len], 0..) |orig, row| {
                const state = items[orig].state;
                states[row] = (try self.recurrentFor(config, state, positions[row])) orelse return error.UnsupportedOperation;
                deltas[row] = state.qwen3vl_mrope_position_delta orelse 0;
            }
            const out = try self.forwardRecurrent(allocator, config, caches[0..items.len], states[0..items.len], deltas[0..items.len], positions[0..items.len], sorted_ids[0..items.len]);
            self.steps += 1;
            if (self.steps % 64 == 0 and plan_mod.stats_requested()) plan_mod.logStats(self.plan);
            return unpermuteRows(allocator, out, perm[0..items.len]) catch |err| {
                allocator.free(out);
                return err;
            };
        }
        const out = switch (self.rows) {
            .wide => try self.forwardRows(allocator, config, caches[0..items.len], positions[0..items.len], sorted_ids[0..items.len], shifted),
            .each => try self.forwardEach(allocator, config, caches[0..items.len], positions[0..items.len], sorted_ids[0..items.len]),
        };
        self.steps += 1;
        if (self.steps % 64 == 0 and plan_mod.stats_requested()) plan_mod.logStats(self.plan);
        return unpermuteRows(allocator, out, perm[0..items.len]) catch |err| {
            allocator.free(out);
            return err;
        };
    }

    /// A recurrent model's rows, one planned step each: the single-sequence
    /// step (`plain_kv`, `plain_recurrent`, the M-RoPE text position delta)
    /// that a batch-1 planned decode takes. Each recurrent state parity is
    /// its own recording.
    fn forwardRecurrent(self: *PlannedBatch, allocator: std.mem.Allocator, config: *const gpt_mod.Config, caches: []const *gpt_arch.PlainKvCache, states: []const *gpt_arch.PlainRecurrentState, deltas: []const i64, positions: []const usize, ids: []const i64) ![]f32 {
        var joined: ?[]f32 = null;
        errdefer if (joined) |rows| allocator.free(rows);
        var backend = self.plan.backend();
        for (caches, states, deltas, positions, ids, 0..) |cache, state, delta, start, id, row| {
            const length = start + 1;
            cache.positions = start;
            const ctx = gpt_arch.DecodeContext{ .total_sequence_len = length, .query_sequence_len = 1, .kv_sequence_len = length, .plain_kv = cache, .plain_recurrent = state, .position_delta = delta };
            const token = [_]i64{id};
            var attempt: usize = 0;
            const one = attempts: while (true) : (attempt += 1) {
                self.plan.beginStepShifted(plan_mod.key("gpt-plain-recurrent-row", &.{state.slot(start)}), start, length, delta);
                const failure: anyerror = blk: {
                    const out = gpt_arch.forward(&backend, allocator, config.*, &token, 1, 1, &ctx) catch |err| break :blk err;
                    self.plan.end() catch |err| {
                        allocator.free(out);
                        break :blk err;
                    };
                    break :attempts out;
                };
                self.plan.abandon();
                if (self.plan.takeFrameDeclined() and attempt < plan_mod.max_frame_retries) continue;
                if (failure == error.PlanDiverged and attempt == 0) continue;
                return failure;
            };
            cache.positions = length;
            state.commit(start, length);
            defer allocator.free(one);
            if (joined == null) joined = try allocator.alloc(f32, one.len * caches.len);
            if (joined.?.len != one.len * caches.len) return error.InvalidBatchDecodeState;
            @memcpy(joined.?[row * one.len ..][0..one.len], one);
        }
        return joined.?;
    }

    /// `forwardRows` over one row at a time, joined in row order.
    fn forwardEach(self: *PlannedBatch, allocator: std.mem.Allocator, config: *const gpt_mod.Config, caches: []const *gpt_arch.PlainKvCache, positions: []const usize, ids: []const i64) ![]f32 {
        const shifted = for (caches) |cache| {
            if (cache.rope_shift != 0) break true;
        } else false;
        if (caches.len == 1) return self.forwardRows(allocator, config, caches, positions, ids, shifted);
        var joined: ?[]f32 = null;
        errdefer if (joined) |rows| allocator.free(rows);
        for (0..caches.len) |row| {
            const one = try self.forwardRows(allocator, config, caches[row..][0..1], positions[row..][0..1], ids[row..][0..1], caches[row].rope_shift != 0);
            defer allocator.free(one);
            if (joined == null) joined = try allocator.alloc(f32, one.len * caches.len);
            if (joined.?.len != one.len * caches.len) return error.InvalidBatchDecodeState;
            @memcpy(joined.?[row * one.len ..][0..one.len], one);
        }
        return joined.?;
    }

    /// One planned forward over `caches`, each written at its position.
    /// `shifted`: some row rotates ahead of its cache row (`rope_shift`),
    /// whose rotary positions are further step dynamics.
    fn forwardRows(self: *PlannedBatch, allocator: std.mem.Allocator, config: *const gpt_mod.Config, caches: []const *gpt_arch.PlainKvCache, positions: []const usize, ids: []const i64, shifted: bool) ![]f32 {
        var dynamic: [2 * max_rows]u64 = undefined;
        for (positions, caches, 0..) |position, cache, row| {
            dynamic[row] = position;
            dynamic[positions.len + row] = position + cache.rope_shift;
        }
        const dynamic_len = if (shifted) 2 * positions.len else positions.len;
        const views: []const *const gpt_arch.PlainKvCache = @ptrCast(caches);
        const ctx = gpt_arch.DecodeContext{ .total_sequence_len = 1, .query_sequence_len = 1, .kv_sequence_len = 1, .plain_kv_batch = views };
        var backend = self.plan.backend();
        var attempt: usize = 0;
        // ANTFLY_METAL_TRACE_PLANNED_STEP_GPU_BUSY also splits a step's wall
        // time between `gpt_arch.forward` (host encode, GPU execution and the
        // logits readback together) and this function's own bookkeeping
        // (`plan.end`), so a host-bound step is attributed
        // to one side or the other rather than left at the whole-step total
        // `decoder_step_executor.zig`'s call site already reports.
        const traced = platform.env.getenvBool("ANTFLY_METAL_TRACE_PLANNED_STEP_GPU_BUSY");
        while (true) : (attempt += 1) {
            self.plan.beginDynamic(plan_mod.key("gpt-plain-batch", &.{ caches.len, @intFromBool(shifted) }), dynamic[0..dynamic_len]);
            const failure: anyerror = blk: {
                const forward_started_ns = if (traced) platform.time.monotonicNs() else 0;
                const out = gpt_arch.forward(&backend, allocator, config.*, ids, caches.len, 1, &ctx) catch |err| break :blk err;
                const forward_ns = if (traced) platform.time.monotonicNs() -| forward_started_ns else 0;
                const end_started_ns = if (traced) platform.time.monotonicNs() else 0;
                self.plan.end() catch |err| {
                    allocator.free(out);
                    break :blk err;
                };
                const end_ns = if (traced) platform.time.monotonicNs() -| end_started_ns else 0;
                for (caches, positions) |cache, position| cache.positions = position + 1;
                if (traced) std.debug.print(
                    "metal_planned_step_breakdown: rows={d} forward_us={d} plan_end_us={d}\n",
                    .{ caches.len, @divTrunc(forward_ns, std.time.ns_per_us), @divTrunc(end_ns, std.time.ns_per_us) },
                );
                return out;
            };
            self.plan.abandon();
            if (self.plan.takeFrameDeclined() and attempt < plan_mod.max_frame_retries) continue;
            if (failure == error.PlanDiverged and attempt == 0) continue;
            return failure;
        }
    }
};

const NativeDecodeState = @import("decode_state_runtime.zig").NativeDecodeState;

var declines_logged: std.atomic.Value(u32) = .init(0);

/// `ANTFLY_INFERENCE_PLAN_STATS=1`: the first few decode steps a planned
/// batch did not take, with what each row lacked or the error its step
/// declined with.
pub fn noteDecline(items: []const decode_batch.Item, err: ?anyerror) void {
    if (!plan_mod.stats_requested() or declines_logged.fetchAdd(1, .monotonic) >= 8) return;
    for (items, 0..) |item, row| {
        const state = item.state;
        std.log.info("planned batch: declined row {d}/{d} err={s} query={d} offset={d} total={d} kv={d} manager={} sequence={} pool={} capture={} recurrent={} delta={d}", .{
            row,                                         items.len,               if (err) |e| @errorName(e) else "serves=false", item.query_sequence_len,
            item.kv_position_offset,                     item.total_sequence_len, item.kv_sequence_len,                           state.kv_manager != null,
            state.sequence_id != null,                   state.pool_id != null,   state.selection_capture_enabled,                state.recurrent_state_cache != null,
            state.qwen3vl_mrope_position_delta orelse 0,
        });
    }
}

fn testItem(state: *NativeDecodeState, total_sequence_len: usize) decode_batch.Item {
    return .{
        .state = state,
        .total_sequence_len = total_sequence_len,
        .query_sequence_len = 1,
        .kv_sequence_len = total_sequence_len,
        .kv_position_offset = 0,
        .attention_mode = .full_recompute,
    };
}

test "PlannedBatch row order survives the scheduler's round-robin leader rotation" {
    const a = std.testing.allocator;
    var states: [4]NativeDecodeState = undefined;
    for (&states) |*state| state.* = NativeDecodeState.initContiguous(a);
    defer for (&states) |*state| state.deinit();

    // Step 1: the scheduler's leader (items[0]) is sequence 0.
    const step1 = [_]decode_batch.Item{
        testItem(&states[0], 10),
        testItem(&states[1], 10),
        testItem(&states[2], 10),
        testItem(&states[3], 10),
    };
    var perm1: [4]usize = undefined;
    PlannedBatch.sortRowsByIdentity(&step1, &perm1);

    // Step 2: round-robin moved the leader to sequence 1, so the same four
    // sequences now arrive in a different `items` order. The chosen rows
    // must still land each state in the same slot as step 1, or the plan
    // sees a new call sequence every step and never replays.
    const step2 = [_]decode_batch.Item{
        testItem(&states[1], 11),
        testItem(&states[2], 11),
        testItem(&states[3], 11),
        testItem(&states[0], 11),
    };
    var perm2: [4]usize = undefined;
    PlannedBatch.sortRowsByIdentity(&step2, &perm2);

    for (0..4) |row| {
        try std.testing.expectEqual(step1[perm1[row]].state, step2[perm2[row]].state);
    }
}

test "PlannedBatch unpermuteRows restores caller order and skips the copy when already stable" {
    const a = std.testing.allocator;

    // A stable (identity) permutation returns the same buffer, unchanged.
    const stable = try a.dupe(f32, &.{ 1, 2, 3, 4 });
    const stable_perm = [_]usize{ 0, 1 };
    const stable_result = try PlannedBatch.unpermuteRows(a, stable, &stable_perm);
    try std.testing.expectEqual(stable.ptr, stable_result.ptr);
    a.free(stable_result);

    // Row `perm[row]` of the caller's items became row `row` of the plan's
    // output; restoring the caller's order undoes that. A non-identity
    // permutation frees its input buffer itself and returns a fresh one.
    const rows = try a.dupe(f32, &.{ 10, 20, 30 });
    const perm = [_]usize{ 2, 0, 1 };
    const restored = try PlannedBatch.unpermuteRows(a, rows, &perm);
    defer a.free(restored);
    try std.testing.expectEqualSlices(f32, &.{ 20, 30, 10 }, restored);
}
