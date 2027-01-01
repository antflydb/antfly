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
const cache_budget = @import("antfly_cache_budget");
const platform_time = @import("antfly_platform").time;

pub const Key = [32]u8;
pub const Expiration = enum { sliding, fixed };
const CancellationToken = @import("antfly_cancellation").CancellationToken;

pub const Config = struct {
    enabled: bool = true,
    max_bytes: usize = 64 * 1024 * 1024,
    ttl_ns: u64 = 5 * std.time.ns_per_min,
    max_inflight: usize = 16,
};

pub const Stats = struct {
    hits: u64 = 0,
    misses: u64 = 0,
    coalesced_waiters: u64 = 0,
    producer_computations: u64 = 0,
    uncached_computations: u64 = 0,
    producer_compute_ns_total: u64 = 0,
    inflight_rejections: u64 = 0,
    waiter_timeouts: u64 = 0,
    evictions: u64 = 0,
    expirations: u64 = 0,
    rejected_admissions: u64 = 0,
    entries: usize = 0,
    live_bytes: usize = 0,
    inflight: usize = 0,
    max_inflight: usize = 0,
};

pub const ComputeFn = *const fn (context: *anyopaque, alloc: std.mem.Allocator) anyerror![]f32;

/// Stable production work boundaries at which a deployment may account for
/// or delay cache work. The cache does not depend on VOPR: production owners
/// can install any thread-safe implementation, while deterministic scenarios
/// adapt these operations to a node-bound logical service-rate model. An
/// installed implementation must be thread-safe and outlive every cache call
/// that can reach it.
pub const WorkKind = enum {
    request,
    hit_copy,
    coalesced_wait,
    producer_compute,
};

pub const WorkCostPort = struct {
    ptr: *anyopaque,
    charge_fn: *const fn (*anyopaque, WorkKind, u64) anyerror!void,

    pub fn charge(self: WorkCostPort, kind: WorkKind, units: u64) !void {
        try self.charge_fn(self.ptr, kind, units);
    }
};

/// Optional production-safe lifecycle seam used by deterministic schedules to
/// suspend after an entry is pinned but before its value is copied. The hook
/// runs outside the cache mutex and is unset in production.
pub const LifecycleHook = struct {
    ptr: *anyopaque,
    after_pin: *const fn (*anyopaque, Key) void,

    fn afterPin(self: LifecycleHook, key: Key) void {
        self.after_pin(self.ptr, key);
    }
};

const Entry = struct {
    key: Key,
    vector: []f32,
    charge_bytes: usize,
    expires_at_ns: u64,
    expiration: Expiration,
    pins: usize = 0,
    retired: bool = false,
    newer: ?*Entry = null,
    older: ?*Entry = null,
    expiry_prev: ?*Entry = null,
    expiry_next: ?*Entry = null,
};

const ExpiryQueue = struct {
    first: ?*Entry = null,
    last: ?*Entry = null,

    fn append(self: *ExpiryQueue, entry: *Entry) void {
        entry.expiry_prev = self.last;
        entry.expiry_next = null;
        if (self.last) |last| last.expiry_next = entry else self.first = entry;
        self.last = entry;
    }

    fn remove(self: *ExpiryQueue, entry: *Entry) void {
        if (entry.expiry_prev) |prev| prev.expiry_next = entry.expiry_next else self.first = entry.expiry_next;
        if (entry.expiry_next) |next| next.expiry_prev = entry.expiry_prev else self.last = entry.expiry_prev;
    }
};

const Flight = struct {
    refs: usize = 1,
    done: bool = false,
    result: ?[]f32 = null,
    err: ?anyerror = null,
    retry_not_before_ns: u64 = 0,
    ready: std.Io.Event = .unset,
};

/// Thread-safe byte-bounded LRU with per-key in-flight request coalescing.
/// Returned vectors are always owned by the caller.
pub const QueryEmbeddingCache = struct {
    const admission_expire_batch: usize = 64;
    const metrics_expire_batch: usize = 256;

    alloc: std.mem.Allocator,
    io: std.Io,
    config: Config,
    mutex: std.Io.Mutex = .init,
    entries: std.AutoHashMapUnmanaged(Key, *Entry) = .empty,
    flights: std.AutoHashMapUnmanaged(Key, *Flight) = .empty,
    newest: ?*Entry = null,
    oldest: ?*Entry = null,
    fixed_expiry: ExpiryQueue = .{},
    sliding_expiry: ExpiryQueue = .{},
    live_bytes: usize = 0,
    active_pins: usize = 0,
    uncached_inflight: usize = 0,
    counters: Stats = .{},
    lifecycle_hook: ?LifecycleHook = null,
    work_cost_port: ?WorkCostPort = null,

    pub fn init(alloc: std.mem.Allocator, io: std.Io, config: Config) QueryEmbeddingCache {
        return .{
            .alloc = alloc,
            .io = io,
            .config = config,
        };
    }

    pub fn setLifecycleHook(self: *QueryEmbeddingCache, hook: ?LifecycleHook) void {
        self.lifecycle_hook = hook;
    }

    pub fn setWorkCostPort(self: *QueryEmbeddingCache, port: ?WorkCostPort) void {
        // Configuration is owner-controlled. Install or remove the port only
        // while no cache request is concurrently executing.
        self.work_cost_port = port;
    }

    /// Returns the logical cache charge used for admission. Exposing the same
    /// calculation lets resource envelopes and deterministic tests configure
    /// exact one-entry or N-entry budgets without duplicating layout math.
    pub fn entryChargeBytes(vector_len: usize) usize {
        return entryCharge(vector_len);
    }

    pub fn deinit(self: *QueryEmbeddingCache, budget: *cache_budget.CacheBudget) void {
        self.mutex.lockUncancelable(self.io);
        std.debug.assert(self.flights.count() == 0);
        std.debug.assert(self.uncached_inflight == 0);
        std.debug.assert(self.active_pins == 0);
        while (self.oldest) |entry| self.removeEntryLocked(entry, budget, false);
        self.entries.deinit(self.alloc);
        self.flights.deinit(self.alloc);
        self.mutex.unlock(self.io);
        self.* = undefined;
    }

    /// Translate a query-engine deadline at the cache boundary. Cache TTLs,
    /// coalesced waits, and modeled work all stay in this cache's own clock.
    pub fn deadlineFromNative(self: *const QueryEmbeddingCache, deadline_ns: ?u64) ?u64 {
        const deadline = deadline_ns orelse return null;
        const target_now = self.nowNs();
        return target_now +| (deadline -| platform_time.monotonicNs());
    }

    /// Reuse an already completed computation without opening a new flight.
    /// Background batch producers probe first, then compute only their misses.
    pub fn lookup(self: *QueryEmbeddingCache, budget: *cache_budget.CacheBudget, caller_alloc: std.mem.Allocator, key: Key) !?[]f32 {
        if (!self.config.enabled) return null;
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        const entry = self.entries.get(key) orelse {
            self.counters.misses +|= 1;
            return null;
        };
        const now = self.nowNs();
        if (now >= entry.expires_at_ns) {
            self.removeEntryLocked(entry, budget, true);
            self.counters.misses +|= 1;
            return null;
        }
        const copied = try caller_alloc.dupe(f32, entry.vector);
        self.touchLocked(entry, now);
        self.counters.hits +|= 1;
        return copied;
    }

    /// Retain pure provider output under the same hard budget and eviction
    /// policy as query embeddings. Cache pressure never fails publication.
    pub fn remember(self: *QueryEmbeddingCache, budget: *cache_budget.CacheBudget, key: Key, vector: []const f32) void {
        if (!self.config.enabled) return;
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        if (self.entries.get(key)) |entry| {
            if (self.nowNs() < entry.expires_at_ns) return;
            self.removeEntryLocked(entry, budget, true);
        }
        self.admitLocked(key, vector, budget, .sliding) catch {
            self.counters.rejected_admissions +|= 1;
        };
    }

    /// deadline_ns belongs to this cache's std.Io .awake clock.
    pub fn getOrCompute(
        self: *QueryEmbeddingCache,
        budget: *cache_budget.CacheBudget,
        caller_alloc: std.mem.Allocator,
        key: Key,
        deadline_ns: ?u64,
        context: *anyopaque,
        compute: ComputeFn,
    ) ![]f32 {
        return self.getOrComputeWithCancellation(budget, caller_alloc, key, deadline_ns, .none, context, compute);
    }

    pub fn getOrComputeWithCancellation(
        self: *QueryEmbeddingCache,
        budget: *cache_budget.CacheBudget,
        caller_alloc: std.mem.Allocator,
        key: Key,
        deadline_ns: ?u64,
        cancellation: CancellationToken,
        context: *anyopaque,
        compute: ComputeFn,
    ) ![]f32 {
        return self.getOrComputeWithRetryHint(budget, caller_alloc, key, deadline_ns, cancellation, context, compute, null, .sliding);
    }

    pub fn getOrComputeWithRetryHint(
        self: *QueryEmbeddingCache,
        budget: *cache_budget.CacheBudget,
        caller_alloc: std.mem.Allocator,
        key: Key,
        deadline_ns: ?u64,
        cancellation: CancellationToken,
        context: *anyopaque,
        compute: ComputeFn,
        retry_not_before_ns: ?*u64,
        expiration: Expiration,
    ) ![]f32 {
        while (true) {
            if (retry_not_before_ns) |hint| hint.* = 0;
            try cancellation.check();
            if (deadlineExpiredAt(self.nowNs(), deadline_ns)) return error.Timeout;
            const vector = self.getOrComputeOnce(budget, caller_alloc, key, deadline_ns, cancellation, context, compute, retry_not_before_ns, expiration) catch |err| {
                if (err == error.QueryEmbeddingProducerAbandoned) continue;
                return err;
            };
            errdefer caller_alloc.free(vector);
            try cancellation.check();
            if (deadlineExpiredAt(self.nowNs(), deadline_ns)) return error.Timeout;
            return vector;
        }
    }

    fn getOrComputeOnce(
        self: *QueryEmbeddingCache,
        budget: *cache_budget.CacheBudget,
        caller_alloc: std.mem.Allocator,
        key: Key,
        deadline_ns: ?u64,
        cancellation: CancellationToken,
        context: *anyopaque,
        compute: ComputeFn,
        retry_not_before_ns: ?*u64,
        expiration: Expiration,
    ) ![]f32 {
        try self.chargeWork(.request, 1);
        if (deadlineExpiredAt(self.nowNs(), deadline_ns)) return error.Timeout;
        if (!self.config.enabled) return self.computeUncachedInner(caller_alloc, deadline_ns, context, compute);

        const io = self.io;
        self.mutex.lockUncancelable(io);
        if (self.entries.get(key)) |entry| {
            const now = self.nowNs();
            if (now < entry.expires_at_ns) {
                self.touchLocked(entry, now);
                self.counters.hits +|= 1;
                self.pinEntryLocked(entry);
                self.mutex.unlock(io);

                if (self.lifecycle_hook) |hook| hook.afterPin(key);

                self.chargeWork(.hit_copy, entry.vector.len) catch |err| {
                    self.mutex.lockUncancelable(io);
                    self.unpinEntryLocked(entry, budget);
                    self.mutex.unlock(io);
                    return err;
                };
                if (deadlineExpiredAt(self.nowNs(), deadline_ns)) {
                    self.mutex.lockUncancelable(io);
                    self.unpinEntryLocked(entry, budget);
                    self.mutex.unlock(io);
                    return error.Timeout;
                }

                const result = caller_alloc.dupe(f32, entry.vector) catch |err| {
                    self.mutex.lockUncancelable(io);
                    self.unpinEntryLocked(entry, budget);
                    self.mutex.unlock(io);
                    return err;
                };
                self.mutex.lockUncancelable(io);
                self.unpinEntryLocked(entry, budget);
                self.mutex.unlock(io);
                return result;
            }
            self.removeEntryLocked(entry, budget, true);
        }

        if (self.flights.get(key)) |flight| {
            if (flight.done and (if (flight.err) |err| err == error.QueryEmbeddingProducerAbandoned else false)) {
                self.mutex.unlock(io);
                try io.sleep(.fromMilliseconds(1), .awake);
                return error.QueryEmbeddingProducerAbandoned;
            }
            flight.refs += 1;
            self.counters.coalesced_waiters +|= 1;
            self.mutex.unlock(io);
            self.chargeWork(.coalesced_wait, 1) catch |err| {
                self.mutex.lockUncancelable(io);
                self.releaseFlightLocked(key, flight);
                self.mutex.unlock(io);
                return err;
            };
            self.waitForFlight(flight, deadline_ns, cancellation) catch |err| {
                self.mutex.lockUncancelable(io);
                if (err == error.Timeout) self.counters.waiter_timeouts +|= 1;
                self.releaseFlightLocked(key, flight);
                self.mutex.unlock(io);
                return err;
            };
            const result = copyFlightResult(caller_alloc, flight) catch |err| {
                if (retry_not_before_ns) |hint| hint.* = flight.retry_not_before_ns;
                self.mutex.lockUncancelable(io);
                self.releaseFlightLocked(key, flight);
                self.mutex.unlock(io);
                return err;
            };
            self.mutex.lockUncancelable(io);
            self.releaseFlightLocked(key, flight);
            self.mutex.unlock(io);
            return result;
        }

        if (deadlineExpiredAt(self.nowNs(), deadline_ns)) {
            self.mutex.unlock(io);
            return error.Timeout;
        }

        if (self.totalInflightLocked() >= self.config.max_inflight) {
            self.counters.inflight_rejections +|= 1;
            self.mutex.unlock(io);
            return error.QueryEmbeddingOverloaded;
        }

        const flight = self.alloc.create(Flight) catch |err| {
            self.counters.rejected_admissions +|= 1;
            self.mutex.unlock(io);
            return err;
        };
        flight.* = .{};
        self.flights.put(self.alloc, key, flight) catch |err| {
            self.alloc.destroy(flight);
            self.counters.rejected_admissions +|= 1;
            self.mutex.unlock(io);
            return err;
        };
        self.counters.misses +|= 1;
        self.counters.producer_computations +|= 1;
        self.mutex.unlock(io);

        const compute_started_ns = self.nowNs();
        self.chargeWork(.producer_compute, 1) catch |err| {
            self.mutex.lockUncancelable(io);
            self.recordProducerDurationLocked(compute_started_ns);
            flight.err = err;
            flight.done = true;
            flight.ready.set(io);
            self.releaseFlightLocked(key, flight);
            self.mutex.unlock(io);
            return err;
        };
        const computed = compute(context, self.alloc) catch |err| {
            // This producer lost its own grant. Allow coalesced callers to
            // elect another owner, just as after a caller cancellation. The
            // original caller receives its own denial and never retries it.
            const abandoned = err == error.QueryEmbeddingProducerDenied or ownerStopped(self.nowNs(), deadline_ns, cancellation);
            self.mutex.lockUncancelable(io);
            self.recordProducerDurationLocked(compute_started_ns);
            flight.err = if (abandoned) error.QueryEmbeddingProducerAbandoned else err;
            flight.retry_not_before_ns = if (abandoned) 0 else if (retry_not_before_ns) |hint| hint.* else 0;
            flight.done = true;
            flight.ready.set(io);
            self.releaseFlightLocked(key, flight);
            self.mutex.unlock(io);
            return err;
        };

        self.mutex.lockUncancelable(io);
        self.recordProducerDurationLocked(compute_started_ns);
        flight.result = computed;
        flight.done = true;
        self.admitLocked(key, computed, budget, expiration) catch {
            self.counters.rejected_admissions +|= 1;
        };
        flight.ready.set(io);
        self.mutex.unlock(io);

        const result = copyFlightResult(caller_alloc, flight) catch |err| {
            self.mutex.lockUncancelable(io);
            self.releaseFlightLocked(key, flight);
            self.mutex.unlock(io);
            return err;
        };
        self.mutex.lockUncancelable(io);
        self.releaseFlightLocked(key, flight);
        self.mutex.unlock(io);
        return result;
    }

    /// Run a query embedding that is unsafe to retain or coalesce while still
    /// sharing the provider admission bound with cacheable producers.
    pub fn computeUncached(
        self: *QueryEmbeddingCache,
        caller_alloc: std.mem.Allocator,
        deadline_ns: ?u64,
        context: *anyopaque,
        compute: ComputeFn,
    ) ![]f32 {
        try self.chargeWork(.request, 1);
        return self.computeUncachedInner(caller_alloc, deadline_ns, context, compute);
    }

    fn computeUncachedInner(
        self: *QueryEmbeddingCache,
        caller_alloc: std.mem.Allocator,
        deadline_ns: ?u64,
        context: *anyopaque,
        compute: ComputeFn,
    ) ![]f32 {
        const io = self.io;
        self.mutex.lockUncancelable(io);
        if (deadlineExpiredAt(self.nowNs(), deadline_ns)) {
            self.mutex.unlock(io);
            return error.Timeout;
        }
        if (self.totalInflightLocked() >= self.config.max_inflight) {
            self.counters.inflight_rejections +|= 1;
            self.mutex.unlock(io);
            return error.QueryEmbeddingOverloaded;
        }
        self.uncached_inflight += 1;
        self.counters.producer_computations +|= 1;
        self.counters.uncached_computations +|= 1;
        self.mutex.unlock(io);

        const compute_started_ns = self.nowNs();
        self.chargeWork(.producer_compute, 1) catch |err| {
            self.finishUncachedCompute(compute_started_ns);
            return err;
        };
        const result = compute(context, caller_alloc) catch |err| {
            self.finishUncachedCompute(compute_started_ns);
            return err;
        };
        self.finishUncachedCompute(compute_started_ns);
        return result;
    }

    pub fn stats(self: *QueryEmbeddingCache, budget: *cache_budget.CacheBudget) Stats {
        const io = self.io;
        self.mutex.lockUncancelable(io);
        defer self.mutex.unlock(io);
        self.expireDueLocked(self.nowNs(), budget, metrics_expire_batch);
        var result = self.counters;
        result.entries = self.entries.count();
        result.live_bytes = self.live_bytes;
        result.inflight = self.totalInflightLocked();
        result.max_inflight = self.config.max_inflight;
        return result;
    }

    fn recordProducerDurationLocked(self: *QueryEmbeddingCache, started_ns: u64) void {
        const elapsed_ns = self.nowNs() -| started_ns;
        self.counters.producer_compute_ns_total +|= elapsed_ns;
    }

    fn totalInflightLocked(self: *const QueryEmbeddingCache) usize {
        return self.flights.count() + self.uncached_inflight;
    }

    fn finishUncachedCompute(self: *QueryEmbeddingCache, started_ns: u64) void {
        const io = self.io;
        self.mutex.lockUncancelable(io);
        std.debug.assert(self.uncached_inflight > 0);
        self.uncached_inflight -= 1;
        self.recordProducerDurationLocked(started_ns);
        self.mutex.unlock(io);
    }

    fn ownerStopped(now_ns: u64, deadline_ns: ?u64, cancellation: CancellationToken) bool {
        cancellation.check() catch return true;
        return deadlineExpiredAt(now_ns, deadline_ns);
    }

    fn waitForFlight(self: *QueryEmbeddingCache, flight: *Flight, deadline_ns: ?u64, cancellation: CancellationToken) !void {
        const cancelable = cancellation.check_fn != null or cancellation.is_cancelled_fn != null;
        if (deadline_ns == null and !cancelable) return flight.ready.wait(self.io);
        while (!flight.ready.isSet()) {
            try cancellation.check();
            const now = self.nowNs();
            if (deadlineExpiredAt(now, deadline_ns)) return error.Timeout;
            const maximum_wait = if (deadline_ns) |deadline| deadline - now else std.math.maxInt(i64);
            const wait_ns = if (cancelable) @min(maximum_wait, 25 * std.time.ns_per_ms) else maximum_wait;
            flight.ready.waitTimeout(self.io, .{
                .duration = .{
                    .raw = std.Io.Duration.fromNanoseconds(@intCast(wait_ns)),
                    .clock = .awake,
                },
            }) catch |err| switch (err) {
                error.Timeout => continue,
                error.Canceled => return error.Canceled,
            };
        }
        try cancellation.check();
        if (deadlineExpiredAt(self.nowNs(), deadline_ns)) return error.Timeout;
    }

    fn releaseFlightLocked(self: *QueryEmbeddingCache, key: Key, flight: *Flight) void {
        std.debug.assert(flight.refs > 0);
        flight.refs -= 1;
        if (flight.refs != 0) return;
        std.debug.assert(flight.done);
        _ = self.flights.remove(key);
        if (flight.result) |result| self.alloc.free(result);
        self.alloc.destroy(flight);
    }

    fn admitLocked(self: *QueryEmbeddingCache, key: Key, vector: []const f32, budget: *cache_budget.CacheBudget, expiration: Expiration) !void {
        if (self.config.max_bytes == 0 or self.config.ttl_ns == 0) return;
        const charge = entryCharge(vector.len);
        if (charge > self.config.max_bytes) {
            self.counters.rejected_admissions +|= 1;
            return;
        }
        self.expireDueLocked(self.nowNs(), budget, admission_expire_batch);
        while (self.live_bytes > self.config.max_bytes - charge) {
            if (!self.reclaimForAdmissionLocked(budget)) break;
        }
        while (!budget.tryReserve(charge)) {
            if (!self.reclaimForAdmissionLocked(budget)) {
                self.counters.rejected_admissions +|= 1;
                return;
            }
        }
        errdefer budget.release(charge);

        const owned_vector = try self.alloc.dupe(f32, vector);
        errdefer self.alloc.free(owned_vector);
        const entry = try self.alloc.create(Entry);
        errdefer self.alloc.destroy(entry);
        entry.* = .{
            .key = key,
            .vector = owned_vector,
            .charge_bytes = charge,
            .expires_at_ns = self.nowNs() +| self.config.ttl_ns,
            .expiration = expiration,
        };
        try self.entries.put(self.alloc, key, entry);
        self.linkNewestLocked(entry);
        self.expiryQueue(expiration).append(entry);
        self.live_bytes += charge;
    }

    fn entryCharge(vector_len: usize) usize {
        // Include the owned vector, entry, map key/value pair, and conservative
        // hash-table occupancy overhead so the logical cap bounds allocator use.
        const vector_bytes = std.math.mul(usize, vector_len, @sizeOf(f32)) catch return std.math.maxInt(usize);
        return std.math.add(usize, vector_bytes, @sizeOf(Entry) + 2 * (@sizeOf(Key) + @sizeOf(*Entry))) catch std.math.maxInt(usize);
    }

    fn touchLocked(self: *QueryEmbeddingCache, entry: *Entry, now_ns: u64) void {
        if (entry.expiration == .sliding) {
            entry.expires_at_ns = now_ns +| self.config.ttl_ns;
            if (self.sliding_expiry.last != entry) {
                self.sliding_expiry.remove(entry);
                self.sliding_expiry.append(entry);
            }
        }
        if (self.newest == entry) return;
        self.unlinkLocked(entry);
        self.linkNewestLocked(entry);
    }

    fn linkNewestLocked(self: *QueryEmbeddingCache, entry: *Entry) void {
        entry.newer = null;
        entry.older = self.newest;
        if (self.newest) |current| current.newer = entry else self.oldest = entry;
        self.newest = entry;
    }

    fn unlinkLocked(self: *QueryEmbeddingCache, entry: *Entry) void {
        if (entry.newer) |newer| newer.older = entry.older else self.newest = entry.older;
        if (entry.older) |older| older.newer = entry.newer else self.oldest = entry.newer;
        entry.newer = null;
        entry.older = null;
    }

    fn expiryQueue(self: *QueryEmbeddingCache, expiration: Expiration) *ExpiryQueue {
        return switch (expiration) {
            .fixed => &self.fixed_expiry,
            .sliding => &self.sliding_expiry,
        };
    }

    fn expiredEntryLocked(self: *const QueryEmbeddingCache, now_ns: u64) ?*Entry {
        if (self.fixed_expiry.first) |entry| {
            if (entry.expires_at_ns <= now_ns) return entry;
        }
        if (self.sliding_expiry.first) |entry| {
            if (entry.expires_at_ns <= now_ns) return entry;
        }
        return null;
    }

    fn expireDueLocked(self: *QueryEmbeddingCache, now_ns: u64, budget: *cache_budget.CacheBudget, max_entries: usize) void {
        for (0..max_entries) |_| {
            const entry = self.expiredEntryLocked(now_ns) orelse return;
            self.removeEntryLocked(entry, budget, true);
        }
    }

    fn reclaimForAdmissionLocked(self: *QueryEmbeddingCache, budget: *cache_budget.CacheBudget) bool {
        const expired = self.expiredEntryLocked(self.nowNs());
        const victim = expired orelse self.oldest orelse return false;
        self.removeEntryLocked(victim, budget, expired != null);
        return true;
    }

    fn removeEntryLocked(self: *QueryEmbeddingCache, entry: *Entry, budget: *cache_budget.CacheBudget, expired: bool) void {
        std.debug.assert(!entry.retired);
        _ = self.entries.remove(entry.key);
        self.unlinkLocked(entry);
        self.expiryQueue(entry.expiration).remove(entry);
        entry.retired = true;
        if (entry.pins == 0) self.destroyEntryLocked(entry, budget);
        if (expired) self.counters.expirations +|= 1 else self.counters.evictions +|= 1;
    }

    fn pinEntryLocked(self: *QueryEmbeddingCache, entry: *Entry) void {
        std.debug.assert(!entry.retired);
        entry.pins += 1;
        self.active_pins += 1;
    }

    fn unpinEntryLocked(self: *QueryEmbeddingCache, entry: *Entry, budget: *cache_budget.CacheBudget) void {
        std.debug.assert(entry.pins > 0);
        std.debug.assert(self.active_pins > 0);
        entry.pins -= 1;
        self.active_pins -= 1;
        if (entry.retired and entry.pins == 0) self.destroyEntryLocked(entry, budget);
    }

    fn destroyEntryLocked(self: *QueryEmbeddingCache, entry: *Entry, budget: *cache_budget.CacheBudget) void {
        std.debug.assert(entry.retired);
        std.debug.assert(entry.pins == 0);
        self.live_bytes -= entry.charge_bytes;
        budget.release(entry.charge_bytes);
        self.alloc.free(entry.vector);
        self.alloc.destroy(entry);
    }

    fn nowNs(self: *const QueryEmbeddingCache) u64 {
        return @intCast(@max(std.Io.Timestamp.now(self.io, .awake).toNanoseconds(), 0));
    }

    fn chargeWork(self: *QueryEmbeddingCache, kind: WorkKind, units: usize) !void {
        if (self.work_cost_port) |port| try port.charge(kind, @intCast(units));
    }
};

fn copyFlightResult(alloc: std.mem.Allocator, flight: *const Flight) ![]f32 {
    std.debug.assert(flight.done);
    if (flight.err) |err| return err;
    return try alloc.dupe(f32, flight.result orelse return error.QueryEmbeddingProducerFailed);
}

fn deadlineExpiredAt(now_ns: u64, deadline_ns: ?u64) bool {
    const deadline = deadline_ns orelse return false;
    return now_ns >= deadline;
}

const TestCompute = struct {
    calls: @import("antfly_platform").atomic.Value(u64) = .init(0),
    value: f32,

    fn run(ptr: *anyopaque, alloc: std.mem.Allocator) ![]f32 {
        const self: *TestCompute = @ptrCast(@alignCast(ptr));
        _ = self.calls.fetchAdd(1, .monotonic);
        const result = try alloc.alloc(f32, 2);
        result[0] = self.value;
        result[1] = self.value + 1;
        return result;
    }
};

test "query embedding cache translates native query deadlines" {
    var io = try @import("vopr").vopr_io.VoprIo.init(.{
        .monotonic_ns = @intCast(platform_time.monotonicNs() + 1000 * std.time.ns_per_s),
    });
    defer io.deinit();
    var budget = cache_budget.CacheBudget.init(1024 * 1024);
    var cache = QueryEmbeddingCache.init(std.testing.allocator, io.io(), .{});
    defer cache.deinit(&budget);
    var compute = TestCompute{ .value = 4 };
    const deadline = cache.deadlineFromNative(platform_time.monotonicNs() + std.time.ns_per_s);
    const first = try cache.getOrCompute(&budget, std.testing.allocator, @as([32]u8, @splat(7)), deadline, &compute, TestCompute.run);
    defer std.testing.allocator.free(first);
    const hit = try cache.getOrCompute(&budget, std.testing.allocator, @as([32]u8, @splat(7)), deadline, &compute, TestCompute.run);
    defer std.testing.allocator.free(hit);
    try std.testing.expectEqual(@as(u64, 1), compute.calls.load(.monotonic));
    try std.testing.expectError(error.Timeout, cache.computeUncached(std.testing.allocator, cache.deadlineFromNative(0), &compute, TestCompute.run));
    try std.testing.expect(cache.deadlineFromNative(null) == null);
    io.monotonic_ns += std.time.ns_per_s;
    try std.testing.expectError(error.Timeout, cache.getOrCompute(&budget, std.testing.allocator, @as([32]u8, @splat(7)), deadline, &compute, TestCompute.run));
}

test "embedding completed results obey ownership and byte bounds" {
    const a = std.testing.allocator;
    const charge = QueryEmbeddingCache.entryChargeBytes(3);
    var budget = cache_budget.CacheBudget.init(charge);
    var cache = QueryEmbeddingCache.init(a, std.testing.io, .{ .max_bytes = charge });
    defer cache.deinit(&budget);
    const first: Key = @splat(1);
    const second: Key = @splat(2);
    cache.remember(&budget, first, &.{ 1, 2, 3 });
    const owned = (try cache.lookup(&budget, a, first)).?;
    defer a.free(owned);
    owned[0] = 99;
    cache.remember(&budget, second, &.{ 4, 5, 6 });
    try std.testing.expect(try cache.lookup(&budget, a, first) == null);
    const retained = (try cache.lookup(&budget, a, second)).?;
    defer a.free(retained);
    try std.testing.expectEqualSlices(f32, &.{ 4, 5, 6 }, retained);
    try std.testing.expectEqual(charge, budget.stats().used_bytes);
    cache.remember(&budget, first, &.{ 1, 2, 3, 4 });
    try std.testing.expect(try cache.lookup(&budget, a, first) == null);
    try std.testing.expectEqual(charge, budget.stats().used_bytes);
}

pub fn testOwnedValuesAndHits() !void {
    var budget = cache_budget.CacheBudget.init(1024 * 1024);
    var cache = QueryEmbeddingCache.init(std.testing.allocator, std.Io.Threaded.global_single_threaded.io(), .{});
    defer cache.deinit(&budget);
    var compute = TestCompute{ .value = 4 };
    const key: Key = @as([32]u8, @splat(7));

    const first = try cache.getOrCompute(&budget, std.testing.allocator, key, null, &compute, TestCompute.run);
    defer std.testing.allocator.free(first);
    first[0] = 99;
    const second = try cache.getOrCompute(&budget, std.testing.allocator, key, null, &compute, TestCompute.run);
    defer std.testing.allocator.free(second);

    try std.testing.expectEqual(@as(f32, 4), second[0]);
    try std.testing.expectEqual(@as(u64, 1), compute.calls.load(.monotonic));
    const current = cache.stats(&budget);
    try std.testing.expectEqual(@as(u64, 1), current.hits);
    try std.testing.expectEqual(@as(u64, 1), current.misses);
}

test "query embedding cache owns values and serves LRU hits" {
    try testOwnedValuesAndHits();
}

pub fn testConcurrentCoalescing() !void {
    const SlowCompute = struct {
        calls: @import("antfly_platform").atomic.Value(u64) = .init(0),
        io: std.Io,

        fn run(ptr: *anyopaque, alloc: std.mem.Allocator) ![]f32 {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            _ = self.calls.fetchAdd(1, .release);
            self.io.sleep(.fromNanoseconds(50 * std.time.ns_per_ms), .awake) catch {};
            return try alloc.dupe(f32, &.{ 1, 2, 3 });
        }
    };
    const Worker = struct {
        cache: *QueryEmbeddingCache,
        budget: *cache_budget.CacheBudget,
        compute: *SlowCompute,
        key: Key,
        result: ?[]f32 = null,
        err: ?anyerror = null,

        fn run(self: *@This()) void {
            self.result = self.cache.getOrCompute(self.budget, std.heap.page_allocator, self.key, null, self.compute, SlowCompute.run) catch |err| {
                self.err = err;
                return;
            };
        }
    };
    var compute_io = std.Io.Threaded.init(std.heap.page_allocator, .{});
    defer compute_io.deinit();
    var budget = cache_budget.CacheBudget.init(0);
    var cache = QueryEmbeddingCache.init(std.heap.page_allocator, compute_io.io(), .{ .max_bytes = 0 });
    defer cache.deinit(&budget);
    var compute = SlowCompute{ .io = compute_io.io() };
    const key: Key = @as([32]u8, @splat(9));
    var first = Worker{ .cache = &cache, .budget = &budget, .compute = &compute, .key = key };
    var second = Worker{ .cache = &cache, .budget = &budget, .compute = &compute, .key = key };

    var first_thread = try std.testing.io.concurrent(Worker.run, .{&first});
    defer {
        first_thread.await(std.testing.io);
        if (first.result) |result| std.heap.page_allocator.free(result);
    }
    while (compute.calls.load(.acquire) == 0) std.atomic.spinLoopHint();
    var second_thread = try std.testing.io.concurrent(Worker.run, .{&second});
    defer {
        second_thread.await(std.testing.io);
        if (second.result) |result| std.heap.page_allocator.free(result);
    }
    first_thread.await(std.testing.io);
    second_thread.await(std.testing.io);

    try std.testing.expectEqual(@as(?anyerror, null), first.err);
    try std.testing.expectEqual(@as(?anyerror, null), second.err);
    try std.testing.expectEqual(@as(u64, 1), compute.calls.load(.monotonic));
    try std.testing.expectEqualSlices(f32, &.{ 1, 2, 3 }, first.result.?);
    try std.testing.expectEqualSlices(f32, &.{ 1, 2, 3 }, second.result.?);
    const current = cache.stats(&budget);
    try std.testing.expectEqual(@as(u64, 1), current.coalesced_waiters);
    try std.testing.expect(current.producer_compute_ns_total > 0);
    try std.testing.expectEqual(@as(usize, 0), current.entries);
    try std.testing.expectEqual(@as(u64, 0), current.rejected_admissions);
}

test "query embedding cache coalesces concurrent misses" {
    try testConcurrentCoalescing();
}

test "query embedding waiters can cancel independently and replace an abandoned producer" {
    try testProducerFailureSharing(.owner_canceled);
}

test "query embedding waiters share provider cancellation when the producer is live" {
    try testProducerFailureSharing(.provider_canceled);
}

test "query embedding waiters replace a producer whose own grant was withdrawn" {
    try testProducerFailureSharing(.owner_denied);
}

fn testProducerFailureSharing(cause: enum { owner_canceled, provider_canceled, owner_denied }) !void {
    const Worker = struct {
        cache: *QueryEmbeddingCache,
        budget: *cache_budget.CacheBudget,
        io: std.Io,
        cancel: std.atomic.Value(bool) = .init(false),
        entered: std.Io.Event = .unset,
        block: bool = false,
        request_can_cancel: bool = true,
        blocked_error: anyerror = error.Canceled,
        failure: ?anyerror = null,
        result: ?[]f32 = null,

        fn compute(ptr: *anyopaque, a: std.mem.Allocator) ![]f32 {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.entered.set(self.io);
            if (self.block) {
                while (!self.cancel.load(.acquire)) try self.io.sleep(.fromMilliseconds(1), .awake);
                return self.blocked_error;
            }
            return a.dupe(f32, &.{2});
        }

        fn run(self: *@This()) void {
            const deadline = self.cache.nowNs() + 3 * std.time.ns_per_s;
            self.result = self.cache.getOrComputeWithCancellation(
                self.budget,
                std.heap.page_allocator,
                @splat(0),
                deadline,
                if (self.request_can_cancel) CancellationToken.fromAtomic(&self.cancel) else .none,
                self,
                compute,
            ) catch |err| {
                self.failure = err;
                return;
            };
        }
    };
    const a = std.heap.page_allocator;
    const io = std.testing.io;
    var budget = cache_budget.CacheBudget.init(1024 * 1024);
    var cache = QueryEmbeddingCache.init(a, io, .{ .max_inflight = 1 });
    defer cache.deinit(&budget);
    var owner: Worker = .{
        .cache = &cache,
        .budget = &budget,
        .io = io,
        .block = true,
        .request_can_cancel = cause == .owner_canceled,
        .blocked_error = if (cause == .owner_denied) error.QueryEmbeddingProducerDenied else error.Canceled,
    };
    var owner_task = try io.concurrent(Worker.run, .{&owner});
    defer {
        owner.cancel.store(true, .release);
        owner_task.await(io);
        if (owner.result) |vector| a.free(vector);
    }
    try owner.entered.wait(io);

    var departing: Worker = .{ .cache = &cache, .budget = &budget, .io = io };
    var departing_task = try io.concurrent(Worker.run, .{&departing});
    defer {
        departing.cancel.store(true, .release);
        departing_task.await(io);
        if (departing.result) |vector| a.free(vector);
    }
    const deadline = cache.nowNs() + std.time.ns_per_s;
    while (cache.stats(&budget).coalesced_waiters < 1 and cache.nowNs() < deadline)
        try io.sleep(.fromMilliseconds(1), .awake);
    try std.testing.expectEqual(@as(u64, 1), cache.stats(&budget).coalesced_waiters);
    departing.cancel.store(true, .release);
    departing_task.await(io);
    try std.testing.expectEqual(error.Canceled, departing.failure.?);
    try std.testing.expectEqual(@as(usize, 1), cache.stats(&budget).inflight);

    var continuing: Worker = .{ .cache = &cache, .budget = &budget, .io = io };
    var continuing_task = try io.concurrent(Worker.run, .{&continuing});
    defer {
        continuing.cancel.store(true, .release);
        continuing_task.await(io);
        if (continuing.result) |vector| a.free(vector);
    }
    const join_deadline = cache.nowNs() + std.time.ns_per_s;
    while (cache.stats(&budget).coalesced_waiters < 2 and cache.nowNs() < join_deadline)
        try io.sleep(.fromMilliseconds(1), .awake);
    try std.testing.expectEqual(@as(u64, 2), cache.stats(&budget).coalesced_waiters);
    owner.cancel.store(true, .release);
    continuing_task.await(io);
    if (cause != .provider_canceled) {
        try std.testing.expectEqualSlices(f32, &.{2}, continuing.result orelse return error.TestUnexpectedResult);
    } else {
        try std.testing.expectEqual(error.Canceled, continuing.failure.?);
        try std.testing.expect(!continuing.entered.isSet());
    }
    owner_task.await(io);
    try std.testing.expectEqual(owner.blocked_error, owner.failure.?);
}

pub fn testInflightAdmissionBound() !void {
    const BlockingCompute = struct {
        calls: @import("antfly_platform").atomic.Value(u64) = .init(0),
        release: std.atomic.Value(bool) = .init(false),
        io: std.Io,

        fn run(ptr: *anyopaque, alloc: std.mem.Allocator) ![]f32 {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            _ = self.calls.fetchAdd(1, .release);
            while (!self.release.load(.acquire)) std.atomic.spinLoopHint();
            return try alloc.dupe(f32, &.{1});
        }
    };
    const Worker = struct {
        cache: *QueryEmbeddingCache,
        budget: *cache_budget.CacheBudget,
        compute: *BlockingCompute,
        key: Key,
        result: ?[]f32 = null,
        err: ?anyerror = null,

        fn run(self: *@This()) void {
            self.result = self.cache.getOrCompute(self.budget, std.heap.page_allocator, self.key, null, self.compute, BlockingCompute.run) catch |err| {
                self.err = err;
                return;
            };
        }
    };
    const Releaser = struct {
        fn run(compute: *BlockingCompute) void {
            compute.io.sleep(.fromNanoseconds(100 * std.time.ns_per_ms), .awake) catch {};
            compute.release.store(true, .release);
        }
    };

    var compute_io = std.Io.Threaded.init(std.heap.page_allocator, .{});
    defer compute_io.deinit();
    var budget = cache_budget.CacheBudget.init(0);
    var cache = QueryEmbeddingCache.init(std.heap.page_allocator, compute_io.io(), .{ .max_bytes = 0, .max_inflight = 1 });
    defer cache.deinit(&budget);
    var compute = BlockingCompute{ .io = compute_io.io() };
    var producer = Worker{ .cache = &cache, .budget = &budget, .compute = &compute, .key = @as([32]u8, @splat(1)) };
    var producer_thread = try std.testing.io.concurrent(Worker.run, .{&producer});
    defer {
        compute.release.store(true, .release);
        producer_thread.await(std.testing.io);
        if (producer.result) |result| std.heap.page_allocator.free(result);
    }
    while (compute.calls.load(.acquire) == 0) std.atomic.spinLoopHint();
    var releaser_thread = try std.testing.io.concurrent(Releaser.run, .{&compute});
    defer releaser_thread.await(std.testing.io);

    const producer_key: Key = @as([32]u8, @splat(1));
    try std.testing.expectError(
        error.Timeout,
        cache.getOrCompute(
            &budget,
            std.testing.allocator,
            producer_key,
            @as(u64, @intCast(@max(std.Io.Timestamp.now(compute_io.io(), .awake).toNanoseconds(), 0))) +| std.time.ns_per_ms,
            &compute,
            BlockingCompute.run,
        ),
    );
    const rejected_key: Key = @as([32]u8, @splat(2));
    try std.testing.expectError(
        error.QueryEmbeddingOverloaded,
        cache.getOrCompute(&budget, std.testing.allocator, rejected_key, null, &compute, BlockingCompute.run),
    );
    try std.testing.expectError(
        error.QueryEmbeddingOverloaded,
        cache.computeUncached(std.testing.allocator, null, &compute, BlockingCompute.run),
    );
    const current = cache.stats(&budget);
    try std.testing.expectEqual(@as(u64, 2), current.inflight_rejections);
    try std.testing.expectEqual(@as(u64, 1), current.waiter_timeouts);
    try std.testing.expectEqual(@as(u64, 1), current.coalesced_waiters);
    try std.testing.expectEqual(@as(usize, 1), current.inflight);
    try std.testing.expectEqual(@as(u64, 1), compute.calls.load(.monotonic));

    compute.release.store(true, .release);
    releaser_thread.await(std.testing.io);
    producer_thread.await(std.testing.io);
    try std.testing.expectEqual(@as(?anyerror, null), producer.err);

    const uncached = try cache.computeUncached(std.testing.allocator, null, &compute, BlockingCompute.run);
    defer std.testing.allocator.free(uncached);
    const completed = cache.stats(&budget);
    try std.testing.expectEqual(@as(u64, 1), completed.uncached_computations);
    try std.testing.expectEqual(@as(usize, 0), completed.inflight);
    try std.testing.expectEqual(@as(u64, 2), compute.calls.load(.monotonic));
}

pub fn testDisabledCacheRetainsAdmissionBound() !void {
    const BlockingCompute = struct {
        calls: @import("antfly_platform").atomic.Value(u64) = .init(0),
        release: std.atomic.Value(bool) = .init(false),

        fn run(ptr: *anyopaque, alloc: std.mem.Allocator) ![]f32 {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            _ = self.calls.fetchAdd(1, .release);
            while (!self.release.load(.acquire)) std.atomic.spinLoopHint();
            return try alloc.dupe(f32, &.{1});
        }
    };
    const Worker = struct {
        cache: *QueryEmbeddingCache,
        budget: *cache_budget.CacheBudget,
        compute: *BlockingCompute,
        result: ?[]f32 = null,
        err: ?anyerror = null,

        fn run(self: *@This()) void {
            self.result = self.cache.getOrCompute(
                self.budget,
                std.heap.page_allocator,
                @as([32]u8, @splat(1)),
                null,
                self.compute,
                BlockingCompute.run,
            ) catch |err| {
                self.err = err;
                return;
            };
        }
    };

    const io = std.Io.Threaded.global_single_threaded.io();
    var budget = cache_budget.CacheBudget.init(0);
    var cache = QueryEmbeddingCache.init(std.heap.page_allocator, io, .{
        .enabled = false,
        .max_bytes = 0,
        .max_inflight = 1,
    });
    defer cache.deinit(&budget);
    var compute = BlockingCompute{};
    var worker = Worker{ .cache = &cache, .budget = &budget, .compute = &compute };
    var producer_thread = try std.testing.io.concurrent(Worker.run, .{&worker});
    defer {
        compute.release.store(true, .release);
        producer_thread.await(std.testing.io);
        if (worker.result) |result| std.heap.page_allocator.free(result);
    }
    while (compute.calls.load(.acquire) == 0) std.atomic.spinLoopHint();

    try std.testing.expectError(
        error.QueryEmbeddingOverloaded,
        cache.getOrCompute(&budget, std.testing.allocator, @as([32]u8, @splat(2)), null, &compute, BlockingCompute.run),
    );
    try std.testing.expectEqual(@as(usize, 1), cache.stats(&budget).inflight);

    compute.release.store(true, .release);
    producer_thread.await(std.testing.io);
    try std.testing.expectEqual(@as(?anyerror, null), worker.err);
    try std.testing.expectEqual(@as(usize, 0), cache.stats(&budget).entries);
}

test "disabled query embedding cache retains provider admission" {
    try testDisabledCacheRetainsAdmissionBound();
}

test "query embedding cache bounds distinct in-flight misses" {
    try testInflightAdmissionBound();
}

pub fn testFlightBookkeepingOOMFailsClosed() !void {
    var failing = std.testing.FailingAllocator.init(std.testing.allocator, .{});
    var budget = cache_budget.CacheBudget.init(1024 * 1024);
    var cache = QueryEmbeddingCache.init(failing.allocator(), std.Io.Threaded.global_single_threaded.io(), .{});
    defer cache.deinit(&budget);
    var compute = TestCompute{ .value = 1 };

    failing.fail_index = failing.alloc_index;
    try std.testing.expectError(
        error.OutOfMemory,
        cache.getOrCompute(&budget, std.testing.allocator, @as([32]u8, @splat(8)), null, &compute, TestCompute.run),
    );
    try std.testing.expectEqual(@as(u64, 0), compute.calls.load(.monotonic));
    try std.testing.expectEqual(@as(u64, 1), cache.stats(&budget).rejected_admissions);
}

test "query embedding cache fails closed when flight bookkeeping allocation fails" {
    try testFlightBookkeepingOOMFailsClosed();
}

pub fn testByteBudgetEviction() !void {
    const one_entry_bytes = QueryEmbeddingCache.entryCharge(2);
    var budget = cache_budget.CacheBudget.init(one_entry_bytes);
    var cache = QueryEmbeddingCache.init(std.testing.allocator, std.Io.Threaded.global_single_threaded.io(), .{ .max_bytes = one_entry_bytes });
    defer cache.deinit(&budget);
    var compute = TestCompute{ .value = 8 };
    const first_key: Key = @as([32]u8, @splat(1));
    const second_key: Key = @as([32]u8, @splat(2));

    const first = try cache.getOrCompute(&budget, std.testing.allocator, first_key, null, &compute, TestCompute.run);
    std.testing.allocator.free(first);
    const second = try cache.getOrCompute(&budget, std.testing.allocator, second_key, null, &compute, TestCompute.run);
    std.testing.allocator.free(second);
    const second_hit = try cache.getOrCompute(&budget, std.testing.allocator, second_key, null, &compute, TestCompute.run);
    std.testing.allocator.free(second_hit);
    const first_again = try cache.getOrCompute(&budget, std.testing.allocator, first_key, null, &compute, TestCompute.run);
    std.testing.allocator.free(first_again);

    const current = cache.stats(&budget);
    try std.testing.expectEqual(@as(usize, 1), current.entries);
    try std.testing.expectEqual(one_entry_bytes, current.live_bytes);
    try std.testing.expectEqual(@as(u64, 2), current.evictions);
    try std.testing.expectEqual(@as(u64, 3), compute.calls.load(.monotonic));
    try std.testing.expectEqual(one_entry_bytes, budget.stats().used_bytes);
}

test "query embedding cache enforces byte budget with LRU eviction" {
    try testByteBudgetEviction();
}

pub fn testPinnedHitRetainsBudgetUntilCopyCompletes() !void {
    const io = std.Io.Threaded.global_single_threaded.io();
    var budget = cache_budget.CacheBudget.init(1024 * 1024);
    var cache = QueryEmbeddingCache.init(std.testing.allocator, io, .{});
    defer cache.deinit(&budget);
    var compute = TestCompute{ .value = 5 };
    const key: Key = @as([32]u8, @splat(4));

    const result = try cache.getOrCompute(&budget, std.testing.allocator, key, null, &compute, TestCompute.run);
    std.testing.allocator.free(result);
    const charge = cache.live_bytes;

    cache.mutex.lockUncancelable(io);
    const entry = cache.entries.get(key).?;
    cache.pinEntryLocked(entry);
    cache.removeEntryLocked(entry, &budget, false);
    const retained_entries = cache.entries.count();
    const retained_live_bytes = cache.live_bytes;
    const retained_budget_bytes = budget.stats().used_bytes;
    cache.mutex.unlock(io);
    try std.testing.expectEqual(@as(usize, 0), retained_entries);
    try std.testing.expectEqual(charge, retained_live_bytes);
    try std.testing.expectEqual(charge, retained_budget_bytes);

    cache.mutex.lockUncancelable(io);
    cache.unpinEntryLocked(entry, &budget);
    const released_live_bytes = cache.live_bytes;
    const released_budget_bytes = budget.stats().used_bytes;
    cache.mutex.unlock(io);
    try std.testing.expectEqual(@as(usize, 0), released_live_bytes);
    try std.testing.expectEqual(@as(usize, 0), released_budget_bytes);
}

test "query embedding cache pins hit values outside the LRU lock" {
    try testPinnedHitRetainsBudgetUntilCopyCompletes();
}

pub fn testStatsExpireIdleEntries() !void {
    var budget = cache_budget.CacheBudget.init(1024 * 1024);
    var cache = QueryEmbeddingCache.init(std.testing.allocator, std.Io.Threaded.global_single_threaded.io(), .{ .ttl_ns = 0 });
    defer cache.deinit(&budget);
    var compute = TestCompute{ .value = 3 };
    const key: Key = @as([32]u8, @splat(3));

    const result = try cache.getOrCompute(&budget, std.testing.allocator, key, null, &compute, TestCompute.run);
    std.testing.allocator.free(result);
    const current = cache.stats(&budget);
    try std.testing.expectEqual(@as(usize, 0), current.entries);
    try std.testing.expectEqual(@as(usize, 0), current.live_bytes);
    try std.testing.expectEqual(@as(u64, 0), current.expirations);
    try std.testing.expectEqual(@as(u64, 0), current.rejected_admissions);
    try std.testing.expectEqual(@as(usize, 0), budget.stats().used_bytes);
}

test "query embedding cache fixed TTL survives hot hits without renewal" {
    const alloc = std.testing.allocator;
    var clock = try @import("vopr").vopr_io.VoprIo.init(.{});
    defer clock.deinit();
    var budget = cache_budget.CacheBudget.init(1024 * 1024);
    var cache = QueryEmbeddingCache.init(alloc, clock.io(), .{ .ttl_ns = 50 });
    defer cache.deinit(&budget);
    var compute = TestCompute{ .value = 3 };
    const key: Key = @splat(7);

    alloc.free(try cache.getOrComputeWithRetryHint(&budget, alloc, key, null, .none, &compute, TestCompute.run, null, .fixed));
    compute.value = 4;
    for (0..4) |_| {
        try clock.advance(10);
        const hit = try cache.getOrComputeWithRetryHint(&budget, alloc, key, null, .none, &compute, TestCompute.run, null, .fixed);
        defer alloc.free(hit);
        try std.testing.expectEqual(@as(f32, 3), hit[0]);
    }
    try std.testing.expectEqual(@as(u64, 1), cache.stats(&budget).producer_computations);

    try clock.advance(10);
    const recomputed = try cache.getOrComputeWithRetryHint(&budget, alloc, key, null, .none, &compute, TestCompute.run, null, .fixed);
    defer alloc.free(recomputed);
    try std.testing.expectEqual(@as(f32, 4), recomputed[0]);
    try std.testing.expectEqual(@as(u64, 2), cache.stats(&budget).producer_computations);
}

test "query embedding cache reclaims a hot expired fixed entry before a live sliding entry" {
    const alloc = std.testing.allocator;
    var clock = try @import("vopr").vopr_io.VoprIo.init(.{});
    defer clock.deinit();
    const capacity = 2 * QueryEmbeddingCache.entryChargeBytes(2);
    var budget = cache_budget.CacheBudget.init(capacity);
    var cache = QueryEmbeddingCache.init(alloc, clock.io(), .{ .ttl_ns = 50, .max_bytes = capacity });
    defer cache.deinit(&budget);
    var compute = TestCompute{ .value = 3 };
    const fixed: Key = @splat(1);
    const sliding: Key = @splat(2);
    const incoming: Key = @splat(3);

    alloc.free(try cache.getOrComputeWithRetryHint(&budget, alloc, fixed, null, .none, &compute, TestCompute.run, null, .fixed));
    try clock.advance(10);
    alloc.free(try cache.getOrCompute(&budget, alloc, sliding, null, &compute, TestCompute.run));
    try clock.advance(30);
    alloc.free((try cache.lookup(&budget, alloc, fixed)).?);
    try std.testing.expectEqual(cache.entries.get(sliding), cache.oldest);
    try clock.advance(10);
    alloc.free(try cache.getOrCompute(&budget, alloc, incoming, null, &compute, TestCompute.run));

    try std.testing.expect(!cache.entries.contains(fixed));
    try std.testing.expect(cache.entries.contains(sliding));
    try std.testing.expect(cache.entries.contains(incoming));
    const stats = cache.stats(&budget);
    try std.testing.expectEqual(@as(u64, 1), stats.expirations);
    try std.testing.expectEqual(@as(u64, 0), stats.evictions);
}

test "query embedding cache skips zero TTL retention" {
    try testStatsExpireIdleEntries();
}

pub fn testStatsBoundExpirationWork() !void {
    var budget = cache_budget.CacheBudget.init(1024 * 1024);
    var cache = QueryEmbeddingCache.init(std.testing.allocator, std.Io.Threaded.global_single_threaded.io(), .{});
    defer cache.deinit(&budget);
    var compute = TestCompute{ .value = 3 };

    for (0..300) |i| {
        var key: Key = @as([32]u8, @splat(0));
        key[0] = @intCast(i & 0xff);
        key[1] = @intCast(i >> 8);
        const result = try cache.getOrCompute(&budget, std.testing.allocator, key, null, &compute, TestCompute.run);
        std.testing.allocator.free(result);
    }
    var cursor = cache.oldest;
    while (cursor) |entry| {
        entry.expires_at_ns = 0;
        cursor = entry.newer;
    }

    const first = cache.stats(&budget);
    try std.testing.expectEqual(@as(usize, 44), first.entries);
    try std.testing.expectEqual(@as(u64, 256), first.expirations);
    const second = cache.stats(&budget);
    try std.testing.expectEqual(@as(usize, 0), second.entries);
    try std.testing.expectEqual(@as(u64, 300), second.expirations);
}

test "query embedding cache bounds metrics expiration work" {
    try testStatsBoundExpirationWork();
}
