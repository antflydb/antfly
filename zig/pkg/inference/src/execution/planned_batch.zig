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

const std = @import("std");
const ops = @import("../ops/ops.zig");
const gpt_arch = @import("../architectures/gpt.zig");
const gpt_mod = @import("../models/gpt.zig");
const plan_mod = @import("../plan/root.zig");
const runtime = @import("../runtime/root.zig");
const decode_batch = @import("decode_batch.zig");
const ComputeBackend = ops.ComputeBackend;

/// Above this many rows a step takes the backend's batched attention.
pub const max_rows = 64;

pub const PlannedBatch = struct {
    allocator: std.mem.Allocator,
    cb: ComputeBackend,
    plan: *plan_mod.PlanCompute,
    caches: std.AutoHashMapUnmanaged(Key, *gpt_arch.PlainKvCache) = .empty,
    /// Steps run; with plan stats requested they are logged every 64, since
    /// a server's batch lives until shutdown.
    steps: u64 = 0,

    /// A decode state's process-unique identity: manager addresses and
    /// sequence ids recur across requests.
    const Key = u64;

    pub fn create(allocator: std.mem.Allocator, cb: ComputeBackend) !*PlannedBatch {
        const self = try allocator.create(PlannedBatch);
        errdefer allocator.destroy(self);
        var options = plan_mod.optionsFor(&cb);
        options.adopt_foreign = true;
        self.* = .{ .allocator = allocator, .cb = cb, .plan = try plan_mod.PlanCompute.create(allocator, cb, options) };
        return self;
    }

    pub fn destroy(self: *PlannedBatch) void {
        if (plan_mod.stats_requested()) plan_mod.logStats(self.plan);
        self.plan.destroy();
        var it = self.caches.valueIterator();
        while (it.next()) |cache| self.dropCache(cache.*);
        self.caches.deinit(self.allocator);
        self.allocator.destroy(self);
    }

    fn dropCache(self: *PlannedBatch, cache: *gpt_arch.PlainKvCache) void {
        cache.deinit(&self.cb);
        self.allocator.destroy(cache);
    }

    /// Whether every item is one decode row of a paged sequence a planned
    /// step serves.
    pub fn serves(config: *const gpt_mod.Config, items: []const decode_batch.Item) bool {
        if (items.len == 0 or items.len > max_rows or !gpt_arch.plainKvServes(config)) return false;
        for (items) |item| {
            const state = item.state;
            if (item.query_sequence_len != 1 or item.kv_position_offset != 0 or item.total_sequence_len == 0 or item.kv_sequence_len != item.total_sequence_len) return false;
            if (state.kv_manager == null or state.sequence_id == null or state.pool_id == null or state.selection_capture_enabled) return false;
        }
        return true;
    }

    fn cacheFor(self: *PlannedBatch, config: *const gpt_mod.Config, state: anytype) !*gpt_arch.PlainKvCache {
        const manager = state.kv_manager.?;
        const key: Key = @import("decode_state_runtime.zig").batchIdentity(state);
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
        for (stale[0..count]) |key| if (self.caches.fetchRemove(key)) |removed| self.dropCache(removed.value);
    }

    /// The logits of each item's newest token, one row per item.
    pub fn forward(self: *PlannedBatch, allocator: std.mem.Allocator, config: *const gpt_mod.Config, items: []const decode_batch.Item, ids: []const i64) ![]f32 {
        if (ids.len != items.len) return error.InvalidBatchDecodeState;
        var caches: [max_rows]*gpt_arch.PlainKvCache = undefined;
        var positions: [max_rows]usize = undefined;
        for (items, 0..) |item, row| {
            caches[row] = try self.cacheFor(config, item.state);
            positions[row] = item.total_sequence_len - 1;
            caches[row].positions = positions[row];
        }
        self.prune(caches[0..items.len]);
        const views: []const *const gpt_arch.PlainKvCache = @ptrCast(caches[0..items.len]);
        const ctx = gpt_arch.DecodeContext{ .total_sequence_len = 1, .query_sequence_len = 1, .kv_sequence_len = 1, .plain_kv_batch = views };
        var backend = self.plan.backend();
        var attempt: usize = 0;
        while (true) : (attempt += 1) {
            self.plan.beginDynamic(plan_mod.key("gpt-plain-batch", &.{items.len}), positions[0..items.len]);
            const failure: anyerror = blk: {
                const out = gpt_arch.forward(&backend, allocator, config.*, ids, items.len, 1, &ctx) catch |err| break :blk err;
                self.plan.end() catch |err| {
                    allocator.free(out);
                    break :blk err;
                };
                for (caches[0..items.len], positions[0..items.len]) |cache, position| cache.positions = position + 1;
                self.steps += 1;
                if (self.steps % 64 == 0 and plan_mod.stats_requested()) plan_mod.logStats(self.plan);
                return out;
            };
            self.plan.abandon();
            if (self.plan.takeFrameDeclined() and attempt < plan_mod.max_frame_retries) continue;
            if (failure == error.PlanDiverged and attempt == 0) continue;
            return failure;
        }
    }
};
