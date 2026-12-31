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

//! Plans kept between requests of one model (`Cache`). A model whose backend
//! is made per request (the shared execution path) cannot keep a long-lived
//! `Session`; instead each request checks out an idle plan for its forward
//! key, rebinds it to the request's backend and returns it when done. The
//! plan keeps what it learned about its forwards (schedules, optional
//! outcomes, frame declines, relaunch keys); it drops every tensor of the
//! request's backend before it is kept. Idle plans are bounded by count and
//! by host bytes, least recently used first out, like llama.cpp's fixed
//! graph and allocator reservations rather than an unbounded cache.

const std = @import("std");
const platform = @import("antfly_platform");
const ops = @import("../ops/ops.zig");
const compute = @import("compute.zig");

const PlanCompute = compute.PlanCompute;
const training = @import("ml").graph.training;

pub const Cache = struct {
    allocator: std.mem.Allocator,
    /// Recorded call sequences and schedules shared by every plan of the
    /// model, idle or running.
    guides: compute.Guides,
    blocks: ?*training.blocks.Cache = null,
    lock: std.atomic.Mutex = .unlocked,
    idle: std.ArrayList(Entry) = .empty,
    clock: u64 = 0,
    limits: Limits,
    stats: Stats = .{},

    pub const Limits = struct {
        /// Idle plans kept; 0 makes a plan per request, as before.
        max_idle: usize = 8,
        /// Host bytes all idle plans may hold together.
        max_bytes: usize = 32 << 20,
        /// A plan holding more than this is trimmed (its arenas freed)
        /// before it is kept.
        max_plan_bytes: usize = 8 << 20,
        /// Plans keep their persistent results while idle
        /// (`compute.Options.keep_persistent`): the cache's owner frees it
        /// before the backend its plans bind to.
        keep_persistent: bool = false,
        /// `compute.Options.segment_nodes` for the cache's plans.
        segment_nodes: usize = 0,

        pub fn fromEnv() Limits {
            return .{};
        }
    };

    pub const Stats = struct {
        /// Checkouts served by an idle plan, and by a new one.
        hits: u64 = 0,
        misses: u64 = 0,
        /// Idle plans destroyed to stay within the limits.
        evictions: u64 = 0,
        /// Idle plans trimmed above `max_plan_bytes`.
        trims: u64 = 0,
    };

    const Entry = struct {
        key: u64,
        vtable: *const ops.ComputeBackend.VTable,
        regions: compute.RegionPolicy,
        plan: *PlanCompute,
        bytes: usize,
        last_use: u64,
    };

    pub fn init(allocator: std.mem.Allocator, limits: Limits) Cache {
        return .{ .allocator = allocator, .guides = .init(allocator), .limits = limits };
    }

    pub fn deinit(self: *Cache) void {
        for (self.idle.items) |entry| entry.plan.destroy();
        self.idle.deinit(self.allocator);
        self.guides.deinit();
        if (self.blocks) |blocks| {
            blocks.deinit(self.allocator);
            self.allocator.destroy(blocks);
        }
        self.* = undefined;
    }

    /// Specialized resident operations have a block schedule in addition
    /// to the backend guide. Copy just the instructions into the invocation
    /// arena so eviction by a concurrent request cannot invalidate them.
    pub fn blockProgram(self: *Cache, a: std.mem.Allocator, plan: *const training.adapters.Plan, layout: training.blocks.Layout) !training.blocks.Program {
        platform.sync.lockYielding(&self.lock);
        defer self.lock.unlock();
        if (self.blocks == null) {
            const cache = try self.allocator.create(training.blocks.Cache);
            cache.* = .{};
            self.blocks = cache;
        }
        var program = try self.blocks.?.get(self.allocator, plan, layout);
        program.nodes = try a.dupe(training.blocks.Instruction, program.nodes);
        return program;
    }

    pub fn snapshot(self: *Cache) Stats {
        platform.sync.lockYielding(&self.lock);
        defer self.lock.unlock();
        return self.stats;
    }

    /// A plan over `backend` for the forward `key`: an idle one made over
    /// the same backend vtable and region policy, rebound, or a new one.
    /// Give it back with `checkin` (or `discard` after a failure the plan
    /// itself may have caused).
    pub fn checkout(self: *Cache, key: u64, backend: ops.ComputeBackend, options: compute.Options) !*PlanCompute {
        if (self.take(key, backend.vtable, options.regions)) |plan| {
            plan.rebind(backend);
            return plan;
        }
        var made = options;
        made.guides = &self.guides;
        made.keep_persistent = self.limits.keep_persistent;
        made.segment_nodes = self.limits.segment_nodes;
        return PlanCompute.create(self.allocator, backend, made);
    }

    fn take(self: *Cache, key: u64, vtable: *const ops.ComputeBackend.VTable, regions: compute.RegionPolicy) ?*PlanCompute {
        platform.sync.lockYielding(&self.lock);
        defer self.lock.unlock();
        for (self.idle.items, 0..) |entry, at| {
            if (entry.key != key or entry.vtable != vtable or entry.regions != regions) continue;
            _ = self.idle.swapRemove(at);
            self.stats.hits += 1;
            return entry.plan;
        }
        self.stats.misses += 1;
        return null;
    }

    /// Keep `plan` for the next request with `key`, or destroy it when the
    /// limits leave no room. Its tensors of the request's backend are
    /// dropped first, so the backend may be destroyed after this returns.
    pub fn checkin(self: *Cache, key: u64, plan: *PlanCompute) void {
        plan.unbind();
        if (self.limits.max_idle == 0) return plan.destroy();
        var bytes = plan.retainedBytes();
        if (bytes > self.limits.max_plan_bytes) {
            plan.trim();
            bytes = plan.retainedBytes();
            self.stats.trims += 1;
        }
        if (bytes > self.limits.max_bytes) return plan.destroy();
        var evicted: std.ArrayList(*PlanCompute) = .empty;
        defer {
            for (evicted.items) |old| old.destroy();
            evicted.deinit(self.allocator);
        }
        platform.sync.lockYielding(&self.lock);
        defer self.lock.unlock();
        self.clock += 1;
        self.idle.append(self.allocator, .{
            .key = key,
            .vtable = plan.inner.vtable,
            .regions = plan.options.regions,
            .plan = plan,
            .bytes = bytes,
            .last_use = self.clock,
        }) catch return plan.destroy();
        while (self.idle.items.len > self.limits.max_idle or self.idleBytesLocked() > self.limits.max_bytes) {
            var oldest: usize = 0;
            for (self.idle.items, 0..) |entry, at| if (entry.last_use < self.idle.items[oldest].last_use) {
                oldest = at;
            };
            const old = self.idle.swapRemove(oldest);
            self.stats.evictions += 1;
            evicted.append(self.allocator, old.plan) catch old.plan.destroy();
        }
    }

    /// Drop a plan instead of keeping it.
    pub fn discard(_: *Cache, plan: *PlanCompute) void {
        plan.destroy();
    }

    fn idleBytesLocked(self: *const Cache) usize {
        var total: usize = 0;
        for (self.idle.items) |entry| total += entry.bytes;
        return total;
    }

    /// Idle plans and the host bytes they hold.
    pub fn idleCount(self: *Cache) usize {
        platform.sync.lockYielding(&self.lock);
        defer self.lock.unlock();
        return self.idle.items.len;
    }

    pub fn idleBytes(self: *Cache) usize {
        platform.sync.lockYielding(&self.lock);
        defer self.lock.unlock();
        return self.idleBytesLocked();
    }
};
