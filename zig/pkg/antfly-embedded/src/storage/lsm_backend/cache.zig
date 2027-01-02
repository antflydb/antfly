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
const platform_sync = @import("antfly_platform").sync;
const builtin = @import("builtin");
const platform = @import("antfly_platform");

const Allocator = std.mem.Allocator;
const lsm_table_file = @import("../lsm/table_file.zig");
const resource_manager_mod = @import("../resource_manager.zig");
const ReadTrimPass = resource_manager_mod.ReadTrimPass;
const state_mod = @import("state.zig");

const State = state_mod.State;
const TableIndex = lsm_table_file.TableIndex;
const CounterU64 = platform.atomic.Value(u64);
const TrimFence = struct { id: ?u64 = null, cutoff: u64 = 0 };

pub const DefaultCacheSizeBytes: usize = 256 * 1024 * 1024;
pub const DefaultTableBlockSize: usize = 32 * 1024;
const default_shard_count: usize = if (builtin.os.tag == .freestanding) 1 else 16;

pub const Kind = enum {
    run_state,
    run_table_raw,
    run_table_index,
    run_table_block,
    run_table_physical_block,
};

pub const KindStats = struct {
    hits: u64 = 0,
    misses: u64 = 0,
    inserts: u64 = 0,
    transient_serves: u64 = 0,
    policy_bypasses: u64 = 0,
    evictions: u64 = 0,
    invalidations: u64 = 0,
    waits: u64 = 0,
    used_bytes: usize = 0,
    peak_used_bytes: usize = 0,
};

pub const Stats = struct {
    used_bytes: usize = 0,
    peak_used_bytes: usize = 0,
    data_block_used_bytes: usize = 0,
    data_block_peak_used_bytes: usize = 0,
    entry_count: usize = 0,
    run_state: KindStats = .{},
    run_table_raw: KindStats = .{},
    run_table_index: KindStats = .{},
    run_table_block: KindStats = .{},
    run_table_physical_block: KindStats = .{},
};

pub const Cache = struct {
    const Key = struct {
        kind: Kind,
        run_id: u64,
        generation: u64,
        path: []const u8,
        block_offset: u64 = 0,
        block_len: u32 = 0,
    };

    const KeyContext = struct {
        pub fn hash(_: @This(), key: anytype) u64 {
            return hashKey(key.path, key.run_id, key.generation, key.kind, key.block_offset, key.block_len);
        }

        pub fn eql(_: @This(), a: anytype, b: Key) bool {
            return a.kind == b.kind and
                a.run_id == b.run_id and
                a.generation == b.generation and
                a.block_offset == b.block_offset and
                a.block_len == b.block_len and
                std.mem.eql(u8, a.path, b.path);
        }
    };

    const EntryMap = std.HashMapUnmanaged(Key, *Entry, KeyContext, 80);
    const PendingMap = std.HashMapUnmanaged(Key, PendingLoad, KeyContext, 80);
    const priority_count: usize = 4;
    const read_priorities = evictionPriority(.run_state);
    const ReadCursor = struct {
        cutoff: u64 = 0,
        after: ?*Entry = null,
    };

    const Entry = struct {
        kind: Kind,
        run_id: u64,
        generation: u64,
        path: []u8,
        block_offset: u64 = 0,
        block_len: u32 = 0,
        value: Value,
        byte_cost: usize,
        ref_count: usize,
        transient_ref_count: std.atomic.Value(usize) = .init(0),
        last_access: u64,
        // First attempt after eight hits, then one probe per 256 hits. The
        // sentinel elects one in-flight promoter even across the retry window.
        point_promotion_hits: std.atomic.Value(u16) = .init(7),
        invalidated: bool = false,
        lru_prev: ?*Entry = null,
        lru_next: ?*Entry = null,
        // Per-path list within the owning shard, so invalidatePath visits only
        // the entries for that path instead of scanning every LRU list.
        path_prev: ?*Entry = null,
        path_next: ?*Entry = null,

        fn key(self: *const Entry) Key {
            return .{
                .kind = self.kind,
                .run_id = self.run_id,
                .generation = self.generation,
                .path = self.path,
                .block_offset = self.block_offset,
                .block_len = self.block_len,
            };
        }

        pub fn deinit(self: *Entry, allocator: Allocator) void {
            allocator.free(self.path);
            self.value.deinit(allocator);
            self.* = undefined;
        }
    };

    const Value = union(Kind) {
        run_state: State,
        run_table_raw: []u8,
        run_table_index: TableIndex,
        run_table_block: []u8,
        run_table_physical_block: []u8,

        pub fn deinit(self: *Value, allocator: Allocator) void {
            switch (self.*) {
                .run_state => |*state| state.deinit(allocator),
                .run_table_raw => |raw| allocator.free(raw),
                .run_table_index => |*index| index.deinit(allocator),
                .run_table_block => |raw| allocator.free(raw),
                .run_table_physical_block => |raw| allocator.free(raw),
            }
            self.* = undefined;
        }
    };

    const Shard = struct {
        mutex: std.atomic.Mutex = .unlocked,
        recent: resource_manager_mod.Lifetime.RecentBlocks = .{},
        entries: EntryMap = .empty,
        // Head of each path's entry list. Keys borrow the head entry's path.
        path_heads: std.StringHashMapUnmanaged(*Entry) = .empty,
        lru_heads: [priority_count]?*Entry = @as([priority_count]?*Entry, @splat(null)),
        lru_tails: [priority_count]?*Entry = @as([priority_count]?*Entry, @splat(null)),
        // Protected by the shard mutex. A hit can move the saved entry
        // to the tail. Its new access time invalidates the cursor.
        read_cursors: [read_priorities]ReadCursor = @splat(.{}),
        pending_sync: PendingSync = .{},
        pending_loads: PendingMap = .empty,
    };

    const PendingLoad = struct {};

    const AtomicKindStats = struct {
        hits: CounterU64 = .init(0),
        misses: CounterU64 = .init(0),
        inserts: CounterU64 = .init(0),
        transient_serves: CounterU64 = .init(0),
        policy_bypasses: CounterU64 = .init(0),
        evictions: CounterU64 = .init(0),
        invalidations: CounterU64 = .init(0),
        waits: CounterU64 = .init(0),

        fn snapshot(self: *const AtomicKindStats) KindStats {
            return .{
                .hits = self.hits.load(.monotonic),
                .misses = self.misses.load(.monotonic),
                .inserts = self.inserts.load(.monotonic),
                .transient_serves = self.transient_serves.load(.monotonic),
                .policy_bypasses = self.policy_bypasses.load(.monotonic),
                .evictions = self.evictions.load(.monotonic),
                .invalidations = self.invalidations.load(.monotonic),
                .waits = self.waits.load(.monotonic),
            };
        }
    };

    const AtomicStats = struct {
        run_state: AtomicKindStats = .{},
        run_table_raw: AtomicKindStats = .{},
        run_table_index: AtomicKindStats = .{},
        run_table_block: AtomicKindStats = .{},
        run_table_physical_block: AtomicKindStats = .{},

        fn byKind(self: *AtomicStats, kind: Kind) *AtomicKindStats {
            return switch (kind) {
                .run_state => &self.run_state,
                .run_table_raw => &self.run_table_raw,
                .run_table_index => &self.run_table_index,
                .run_table_block => &self.run_table_block,
                .run_table_physical_block => &self.run_table_physical_block,
            };
        }

        fn snapshot(
            self: *const AtomicStats,
            used_bytes: usize,
            peak_used_bytes: usize,
            data_block_used_bytes: usize,
            data_block_peak_used_bytes: usize,
            entry_count: usize,
            kind_bytes: [@typeInfo(Kind).@"enum".field_names.len]usize,
            kind_peak_bytes: [@typeInfo(Kind).@"enum".field_names.len]usize,
        ) Stats {
            var run_state = self.run_state.snapshot();
            var run_table_raw = self.run_table_raw.snapshot();
            var run_table_index = self.run_table_index.snapshot();
            var run_table_block = self.run_table_block.snapshot();
            var run_table_physical_block = self.run_table_physical_block.snapshot();
            run_state.used_bytes = kind_bytes[@backingInt(Kind.run_state)];
            run_table_raw.used_bytes = kind_bytes[@backingInt(Kind.run_table_raw)];
            run_table_index.used_bytes = kind_bytes[@backingInt(Kind.run_table_index)];
            run_table_block.used_bytes = kind_bytes[@backingInt(Kind.run_table_block)];
            run_table_physical_block.used_bytes = kind_bytes[@backingInt(Kind.run_table_physical_block)];
            run_state.peak_used_bytes = kind_peak_bytes[@backingInt(Kind.run_state)];
            run_table_raw.peak_used_bytes = kind_peak_bytes[@backingInt(Kind.run_table_raw)];
            run_table_index.peak_used_bytes = kind_peak_bytes[@backingInt(Kind.run_table_index)];
            run_table_block.peak_used_bytes = kind_peak_bytes[@backingInt(Kind.run_table_block)];
            run_table_physical_block.peak_used_bytes = kind_peak_bytes[@backingInt(Kind.run_table_physical_block)];
            return .{
                .used_bytes = used_bytes,
                .peak_used_bytes = peak_used_bytes,
                .data_block_used_bytes = data_block_used_bytes,
                .data_block_peak_used_bytes = data_block_peak_used_bytes,
                .entry_count = entry_count,
                .run_state = run_state,
                .run_table_raw = run_table_raw,
                .run_table_index = run_table_index,
                .run_table_block = run_table_block,
                .run_table_physical_block = run_table_physical_block,
            };
        }
    };

    allocator: Allocator,
    max_bytes: usize,
    shards: []Shard,
    used_bytes: std.atomic.Value(usize) = .init(0),
    peak_used_bytes: std.atomic.Value(usize) = .init(0),
    data_block_used_bytes: std.atomic.Value(usize) = .init(0),
    data_block_peak_used_bytes: std.atomic.Value(usize) = .init(0),
    entry_count: std.atomic.Value(usize) = .init(0),
    kind_bytes: [@typeInfo(Kind).@"enum".field_names.len]std.atomic.Value(usize) = .{
        .init(0),
        .init(0),
        .init(0),
        .init(0),
        .init(0),
    },
    kind_peak_bytes: [@typeInfo(Kind).@"enum".field_names.len]std.atomic.Value(usize) = .{
        .init(0),
        .init(0),
        .init(0),
        .init(0),
        .init(0),
    },
    access_clock: CounterU64 = .init(0),
    // Protected by resource_accounting_mutex. last_access is already
    // updated under each shard lock on insertion, retain and release.
    ingest_fence: TrimFence = .{},
    pressure_fence: TrimFence = .{},
    evict_cursor: std.atomic.Value(usize) = .init(0),
    pressure_target_bytes: std.atomic.Value(usize) = .init(0),
    // The constructor limit always bounds data, raw tables and run states.
    // An attached manager can explicitly lend the cache additional room
    // only for decoded SST navigation. All entries still share ONE charge,
    // identity, pin lifecycle and hard-pressure reclaimer.
    navigation_ceiling: std.atomic.Value(usize) = .init(0),
    evict_mutex: std.atomic.Mutex = .unlocked,
    resource_accounting_mutex: std.atomic.Mutex = .unlocked,
    resource_manager: ?*resource_manager_mod.ResourceManager = null,
    reclaimer_identity: u64 = 0,
    resource_accounted_bytes: u64 = 0,
    stats: AtomicStats = .{},

    pub fn init(allocator: Allocator, max_bytes: usize) Cache {
        return initFallible(allocator, max_bytes) catch @panic("OOM");
    }

    pub fn initFallible(allocator: Allocator, max_bytes: usize) Allocator.Error!Cache {
        const shards = try allocator.alloc(Shard, default_shard_count);
        @memset(shards, .{});
        return .{
            .allocator = allocator,
            .max_bytes = max_bytes,
            .shards = shards,
        };
    }

    pub fn deinit(self: *Cache) void {
        if (self.resource_manager) |manager| {
            manager.unregisterReclaimer(self.reclaimer_identity);
            self.reclaimer_identity = 0;
        }
        self.releaseResourceUsage();
        for (self.shards) |*shard| {
            for (0..priority_count) |priority| {
                var current = shard.lru_heads[priority];
                while (current) |entry| {
                    const next = entry.lru_next;
                    entry.deinit(self.allocator);
                    self.allocator.destroy(entry);
                    current = next;
                }
            }
            shard.entries.deinit(self.allocator);
            shard.path_heads.deinit(self.allocator);
            shard.pending_sync.lock();
            var pending_it = shard.pending_loads.iterator();
            while (pending_it.next()) |pending| {
                self.allocator.free(pending.key_ptr.path);
            }
            shard.pending_loads.deinit(self.allocator);
            shard.pending_sync.unlock();
        }
        self.allocator.free(self.shards);
        self.* = undefined;
    }

    pub fn attachResourceManager(self: *Cache, resource_manager: *resource_manager_mod.ResourceManager) void {
        const locked = lockAtomic(&self.resource_accounting_mutex);
        if (self.resource_manager == resource_manager and self.reclaimer_identity != 0) {
            if (locked) self.resource_accounting_mutex.unlock();
            return;
        }
        const old_manager = self.resource_manager;
        const old_reclaimer = self.reclaimer_identity;
        // The ledger includes detached payloads being freed outside the
        // locks and admissions that have not yet linked their entries.
        const current_bytes: u64 = if (old_manager != null) self.resource_accounted_bytes else @intCast(self.currentBytes());
        if (old_manager == null or old_manager.? != resource_manager) {
            if (old_manager) |manager| {
                manager.observeUsage(.lsm_block_table_cache, &self.resource_accounted_bytes, 0);
            } else {
                self.resource_accounted_bytes = 0;
            }
            self.resource_manager = resource_manager;
            resource_manager.observeUsage(.lsm_block_table_cache, &self.resource_accounted_bytes, current_bytes);
            self.configureNavigation(resource_manager, @import("../dense_perf_experiments.zig").enabled("ANTFLY_EXPERIMENT_SST_NAVIGATION"));
        }
        self.reclaimer_identity = 0;
        if (locked) self.resource_accounting_mutex.unlock();

        if (old_manager) |manager| manager.unregisterReclaimer(old_reclaimer);
        const identity = resource_manager.registerReclaimerWithOptions(
            .lsm_block_table_cache,
            self,
            reclaimForResourceManager,
            .{ .trim = trimIdleEntries, .trim_during_reads = trimDuringReads },
        ) catch return;
        const store_locked = lockAtomic(&self.resource_accounting_mutex);
        if (self.resource_manager == resource_manager and self.reclaimer_identity == 0) {
            self.reclaimer_identity = identity;
            if (store_locked) self.resource_accounting_mutex.unlock();
        } else {
            if (store_locked) self.resource_accounting_mutex.unlock();
            resource_manager.unregisterReclaimer(identity);
        }
    }

    /// Synthetic cold-read checks use the normal nonblocking reclaimer.
    /// Referenced handles remain pinned and retain their accounting.
    pub fn reclaimUnpinnedForTest(self: *Cache) u64 {
        if (!builtin.is_test) @compileError("test-only cache control");
        return reclaimForResourceManager(self, std.math.maxInt(u64));
    }

    fn reclaimForResourceManager(context: *anyopaque, target_bytes: u64) u64 {
        const self: *Cache = @ptrCast(@alignCast(context));
        if (target_bytes == 0) return 0;
        // Reclaim runs on another owner's admission path. It must never wait
        // behind cache accounting: that owner may already hold a shard lock
        // while publishing a release, and a blocking inverse acquisition
        // would turn optional cache retention into process-wide backpressure.
        // A busy cache simply declines this pass; the requester can use its
        // bounded transient path or a later background reclaim pass.
        if (!self.resource_accounting_mutex.tryLock()) return 0;
        defer self.resource_accounting_mutex.unlock();
        const before = self.currentBytes();
        while (before -| self.currentBytes() < target_bytes) {
            if (!self.tryEvictOneAccountingLocked()) break;
        }
        return @intCast(before -| self.currentBytes());
    }

    fn trimIdleEntries(context: *anyopaque, target: u64) u64 {
        return trimEntries(context, target, null);
    }

    fn trimDuringReads(context: *anyopaque, target: u64, pass: ReadTrimPass) u64 {
        return trimEntries(context, target, pass);
    }

    fn trimEntries(context: *anyopaque, target: u64, pass: ?ReadTrimPass) u64 {
        const self: *Cache = @ptrCast(@alignCast(context));
        if (target == 0 or !self.resource_accounting_mutex.tryLock()) return 0;
        const cutoff: ?u64 = if (pass) |p| blk: {
            const fence = switch (p.kind) {
                .post_ingest => &self.ingest_fence,
                .pressure => &self.pressure_fence,
            };
            if (fence.id != p.id) {
                fence.id = p.id;
                // Retain recently touched data and everything touched after
                // this sample. The fence cannot advance during the pass.
                fence.cutoff = self.access_clock.load(.monotonic) -| (self.entryCount() / 8);
            }
            break :blk fence.cutoff;
        } else null;
        // Take at most one entry per shard in the cheapest available
        // class. The manager checks for foreground work between batches.
        var retired: [default_shard_count]*Entry = undefined;
        var count: usize = 0;
        var bytes: usize = 0;
        const start = self.evict_cursor.fetchAdd(1, .monotonic);
        const levels = if (cutoff != null) read_priorities else if (self.navigationEnabled()) evictionPriority(.run_table_index) else priority_count;
        for (0..levels) |priority| {
            for (0..self.shards.len) |offset| {
                const shard = &self.shards[(start +% offset) % self.shards.len];
                const entry = self.tryTakeForReclaim(shard, priority, true, cutoff) orelse continue;
                retired[count] = entry;
                count += 1;
                bytes += entry.byte_cost;
                if (bytes >= target) break;
            }
            if (count != 0) break;
        }
        self.resource_accounting_mutex.unlock();
        // Unregister drains this callback. Keep the complete charge
        // until the final path, table or run state has been freed.
        for (retired[0..count]) |entry| self.destroyEntry(entry);
        self.releaseResourceBytes(bytes);
        return bytes;
    }

    pub fn snapshotStats(self: *const Cache) Stats {
        var by_kind: [@typeInfo(Kind).@"enum".field_names.len]usize = undefined;
        var peak_by_kind: [@typeInfo(Kind).@"enum".field_names.len]usize = undefined;
        inline for (0..by_kind.len) |i| by_kind[i] = self.kind_bytes[i].load(.monotonic);
        inline for (0..peak_by_kind.len) |i| {
            peak_by_kind[i] = @max(by_kind[i], self.kind_peak_bytes[i].load(.monotonic));
        }
        const used_bytes = self.currentBytes();
        const data_block_used_bytes = self.data_block_used_bytes.load(.monotonic);
        return self.stats.snapshot(
            used_bytes,
            @max(used_bytes, self.peak_used_bytes.load(.monotonic)),
            data_block_used_bytes,
            @max(data_block_used_bytes, self.data_block_peak_used_bytes.load(.monotonic)),
            self.entryCount(),
            by_kind,
            peak_by_kind,
        );
    }

    pub fn valueAllocator(self: *const Cache) Allocator {
        return self.allocator;
    }

    pub fn retainRunState(self: *Cache, path: []const u8, run_id: u64, generation: u64) ?Handle {
        return self.retain(path, run_id, generation, .run_state);
    }

    pub fn retainRunTableRaw(self: *Cache, path: []const u8, run_id: u64, generation: u64) ?Handle {
        return self.retain(path, run_id, generation, .run_table_raw);
    }

    pub fn retainRunTableIndex(self: *Cache, path: []const u8, run_id: u64, generation: u64) ?Handle {
        return self.retain(path, run_id, generation, .run_table_index);
    }

    pub fn retainRunTableBlock(self: *Cache, path: []const u8, run_id: u64, generation: u64, block_offset: u64, block_len: u32) ?Handle {
        return self.retainWithBlock(path, run_id, generation, .run_table_block, block_offset, block_len);
    }

    pub fn retainRunTablePhysicalBlock(self: *Cache, path: []const u8, run_id: u64, generation: u64, block_offset: u64, block_len: u32) ?Handle {
        return self.retainWithBlock(path, run_id, generation, .run_table_physical_block, block_offset, block_len);
    }

    pub fn putRunState(self: *Cache, path: []const u8, run_id: u64, generation: u64, state: State) !Handle {
        errdefer {
            var cleanup = state;
            cleanup.deinit(self.allocator);
        }
        return try self.put(path, run_id, generation, .{ .run_state = state }, estimateStateCost(path, &state));
    }

    pub fn putRunTableRaw(self: *Cache, path: []const u8, run_id: u64, generation: u64, raw: []u8) !Handle {
        errdefer self.allocator.free(raw);
        return try self.put(path, run_id, generation, .{ .run_table_raw = raw }, estimateRawTableCost(path, raw));
    }

    pub fn putRunTableIndex(self: *Cache, path: []const u8, run_id: u64, generation: u64, index: TableIndex) !Handle {
        var owned = index;
        errdefer owned.deinit(self.allocator);
        // Optional negative hints. Decode and verify all of the original
        // metadata first. A missing block prefix filter means "may match".
        // The whole-run filter, point filters, bounds and offsets stay intact.
        if (self.navigationEnabled() and @import("../dense_perf_experiments.zig").enabled("ANTFLY_EXPERIMENT_SST_COMPACT_PREFIXES"))
            discardBlockPrefixHints(self.allocator, &owned);
        return try self.put(path, run_id, generation, .{ .run_table_index = owned }, estimateTableIndexCost(path, &owned));
    }

    pub fn putRunTableBlock(self: *Cache, path: []const u8, run_id: u64, generation: u64, block_offset: u64, block_len: u32, block: []u8) !Handle {
        errdefer self.allocator.free(block);
        return try self.putWithBlock(
            path,
            run_id,
            generation,
            .{ .run_table_block = block },
            estimateTableBlockCost(path, block),
            block_offset,
            block_len,
            false,
        );
    }

    /// Consume a decoded buffer and transfer its construction admission into
    /// cache retention when both owners use the same ResourceManager.
    pub fn putRunTableBlockWithCredit(self: *Cache, path: []const u8, run_id: u64, generation: u64, block_offset: u64, block_len: u32, block: []u8, credit: ?*resource_manager_mod.Reservation) !Handle {
        errdefer self.allocator.free(block);
        return self.putWithBlockCredit(path, run_id, generation, .{ .run_table_block = block }, estimateTableBlockCost(path, block), block_offset, block_len, false, credit);
    }

    pub fn putTransientRunTableBlock(self: *Cache, path: []const u8, run_id: u64, generation: u64, block_offset: u64, block_len: u32, block: []u8) !Handle {
        errdefer self.allocator.free(block);
        return try self.putWithBlock(
            path,
            run_id,
            generation,
            .{ .run_table_block = block },
            estimateTableBlockCost(path, block),
            block_offset,
            block_len,
            true,
        );
    }

    pub fn putRunTablePhysicalBlock(self: *Cache, path: []const u8, run_id: u64, generation: u64, block_offset: u64, block_len: u32, block: []u8) !Handle {
        errdefer self.allocator.free(block);
        return try self.putWithBlock(
            path,
            run_id,
            generation,
            .{ .run_table_physical_block = block },
            estimateTableBlockCost(path, block),
            block_offset,
            block_len,
            false,
        );
    }

    pub fn putTransientRunTablePhysicalBlock(self: *Cache, path: []const u8, run_id: u64, generation: u64, block_offset: u64, block_len: u32, block: []u8) !Handle {
        errdefer self.allocator.free(block);
        return try self.putWithBlock(
            path,
            run_id,
            generation,
            .{ .run_table_physical_block = block },
            estimateTableBlockCost(path, block),
            block_offset,
            block_len,
            true,
        );
    }

    pub fn beginLoad(self: *Cache, path: []const u8, run_id: u64, generation: u64, kind: Kind) !void {
        return try self.beginLoadWithBlock(path, run_id, generation, kind, 0, 0);
    }

    pub fn beginLoadWithBlock(self: *Cache, path: []const u8, run_id: u64, generation: u64, kind: Kind, block_offset: u64, block_len: u32) !void {
        const key = makeKey(path, run_id, generation, kind, block_offset, block_len);
        const shard = self.shardForKey(key);
        while (true) {
            shard.pending_sync.lock();
            defer shard.pending_sync.unlock();

            if (shard.pending_loads.getPtrAdapted(key, KeyContext{}) != null) {
                self.bumpWait(kind);
                shard.pending_sync.wait();
                continue;
            }

            try self.publishPendingLoadLocked(shard, key);
            return;
        }
    }

    /// Optional work never waits for a loader or the pending-map mutex.
    pub fn tryBeginLoadWithBlock(self: *Cache, path: []const u8, run_id: u64, generation: u64, kind: Kind, block_offset: u64, block_len: u32) !bool {
        const key = makeKey(path, run_id, generation, kind, block_offset, block_len);
        const shard = self.shardForKey(key);
        if (!shard.pending_sync.tryLock()) return false;
        defer shard.pending_sync.unlock();
        if (shard.pending_loads.getPtrAdapted(key, KeyContext{}) != null) return false;
        try self.publishPendingLoadLocked(shard, key);
        return true;
    }

    fn publishPendingLoadLocked(self: *Cache, shard: *Shard, key: Key) !void {
        // Own the key before publishing a map slot. OOM leaves no pending owner.
        const owned_key = try copyKey(self.allocator, key);
        errdefer self.allocator.free(owned_key.path);
        const gop = try shard.pending_loads.getOrPutContextAdapted(self.allocator, key, KeyContext{}, KeyContext{});
        std.debug.assert(!gop.found_existing);
        gop.key_ptr.* = owned_key;
        gop.value_ptr.* = .{};
    }

    pub fn finishLoad(self: *Cache, path: []const u8, run_id: u64, generation: u64, kind: Kind) void {
        self.finishLoadWithBlock(path, run_id, generation, kind, 0, 0);
    }

    pub fn finishLoadWithBlock(self: *Cache, path: []const u8, run_id: u64, generation: u64, kind: Kind, block_offset: u64, block_len: u32) void {
        const key = makeKey(path, run_id, generation, kind, block_offset, block_len);
        const shard = self.shardForKey(key);
        shard.pending_sync.lock();
        defer shard.pending_sync.unlock();

        if (shard.pending_loads.fetchRemoveAdapted(key, KeyContext{})) |removed| {
            self.allocator.free(removed.key.path);
            shard.pending_sync.broadcast();
        }
    }

    pub fn invalidatePath(self: *Cache, path: []const u8) void {
        for (self.shards) |*shard| {
            const locked = lockAtomic(&shard.mutex);

            var current = shard.path_heads.get(path);
            while (current) |entry| {
                const next = entry.path_next;
                entry.invalidated = true;
                self.bumpInvalidation(entry.kind);
                if (entry.ref_count == 0) self.removeEntryLocked(shard, entry);
                current = next;
            }
            if (locked) shard.mutex.unlock();
        }
    }

    /// Capacity was reserved by the caller before the entry became visible.
    fn linkPathLocked(shard: *Shard, entry: *Entry) void {
        const gop = shard.path_heads.getOrPutAssumeCapacity(entry.path);
        if (gop.found_existing) {
            const head = gop.value_ptr.*;
            head.path_prev = entry;
            entry.path_next = head;
        }
        gop.key_ptr.* = entry.path;
        gop.value_ptr.* = entry;
    }

    fn unlinkPathLocked(shard: *Shard, entry: *Entry) void {
        if (entry.path_next) |next| next.path_prev = entry.path_prev;
        if (entry.path_prev) |prev| {
            prev.path_next = entry.path_next;
        } else if (entry.path_next) |next| {
            // The map key borrows the head's path; repoint it before the old
            // head (and its path) is freed.
            const kv = shard.path_heads.getEntry(entry.path) orelse unreachable;
            kv.key_ptr.* = next.path;
            kv.value_ptr.* = next;
        } else {
            _ = shard.path_heads.remove(entry.path);
        }
        entry.path_prev = null;
        entry.path_next = null;
    }

    pub fn invalidatePrefix(self: *Cache, prefix: []const u8) void {
        for (self.shards) |*shard| {
            const locked = lockAtomic(&shard.mutex);

            for (0..priority_count) |priority| {
                var current = shard.lru_heads[priority];
                while (current) |entry| {
                    const next = entry.lru_next;
                    if (std.mem.startsWith(u8, entry.path, prefix)) {
                        entry.invalidated = true;
                        self.bumpInvalidation(entry.kind);
                        if (entry.ref_count == 0) self.removeEntryLocked(shard, entry);
                    }
                    current = next;
                }
            }
            if (locked) shard.mutex.unlock();
        }
    }

    pub fn currentBytes(self: *const Cache) usize {
        return self.used_bytes.load(.monotonic);
    }

    pub fn entryCount(self: *const Cache) usize {
        return self.entry_count.load(.monotonic);
    }

    fn pendingLoadCountForTests(self: *Cache) usize {
        var count: usize = 0;
        for (self.shards) |*shard| {
            shard.pending_sync.lock();
            count += shard.pending_loads.count();
            shard.pending_sync.unlock();
        }
        return count;
    }

    fn retain(self: *Cache, path: []const u8, run_id: u64, generation: u64, kind: Kind) ?Handle {
        return self.retainWithBlock(path, run_id, generation, kind, 0, 0);
    }

    fn retainWithBlock(self: *Cache, path: []const u8, run_id: u64, generation: u64, kind: Kind, block_offset: u64, block_len: u32) ?Handle {
        const key = makeKey(path, run_id, generation, kind, block_offset, block_len);
        const shard = self.shardForKey(key);
        const locked = lockAtomic(&shard.mutex);
        defer if (locked) shard.mutex.unlock();

        if (self.findEntryLocked(shard, key)) |entry| {
            entry.ref_count += 1;
            entry.last_access = self.nextAccess();
            self.touchEntryLocked(shard, entry);
            self.bumpHit(kind);
            return .{
                .cache = self,
                .allocator = self.allocator,
                .entry = entry,
                .kind = kind,
            };
        }

        self.bumpMiss(kind);
        return null;
    }

    fn retainEntry(self: *Cache, entry: *Entry) void {
        const shard = self.shardForKey(entry.key());
        const locked = lockAtomic(&shard.mutex);
        defer if (locked) shard.mutex.unlock();

        std.debug.assert(entry.ref_count > 0);
        entry.ref_count += 1;
        entry.last_access = self.nextAccess();
        self.touchEntryLocked(shard, entry);
    }

    fn put(self: *Cache, path: []const u8, run_id: u64, generation: u64, value: Value, byte_cost: usize) !Handle {
        return try self.putWithBlock(path, run_id, generation, value, byte_cost, 0, 0, false);
    }

    fn putWithBlock(self: *Cache, path: []const u8, run_id: u64, generation: u64, value: Value, byte_cost: usize, block_offset: u64, block_len: u32, force_transient: bool) !Handle {
        return self.putWithBlockCredit(path, run_id, generation, value, byte_cost, block_offset, block_len, force_transient, null);
    }

    fn bypassColdData(self: *Cache, key: Key) bool {
        if (!isDataBlockKind(key.kind)) return false;
        const manager = self.resource_manager orelse return false;
        const ledger = &manager.lifetimes;
        if (!ledger.adaptive_blocks and !ledger.ingest_cache_guard) return false;
        if (ledger.ingest_cache_guard and resource_manager_mod.LinkedAllocationProbe.key_sweep) {
            // Keep cache hits and pinned handles. Do not teach the
            // admission filter that repeated seeks in a count are reuse.
            ledger.observeEvent(.transient_scan);
            return true;
        }
        const scan = resource_manager_mod.LinkedAllocationProbe.one_pass;
        const level = if (ledger.adaptive_blocks) ledger.blockAdmissionLevel() else 0;
        // Before the host starts thrashing, keep room for serving reads. Only
        // probationary data blocks from builders need evidence of reuse.
        // Pressure admission takes precedence, including its recovery ramp.
        if (level == 0 and !(ledger.ingest_cache_guard and scan and
            self.nonNavigationBytes() >= self.effectiveMaxBytes() / 2)) return false;
        const hash = (KeyContext{}).hash(key);
        const shard = &self.shards[@intCast(hash % self.shards.len)];
        if (level == 0) return ledger.bypassFirstUse(&shard.recent, hash);
        return ledger.bypassBlock(&shard.recent, level, hash, scan);
    }

    fn putWithBlockCredit(self: *Cache, path: []const u8, run_id: u64, generation: u64, value: Value, byte_cost: usize, block_offset: u64, block_len: u32, force_transient: bool, credit: ?*resource_manager_mod.Reservation) !Handle {
        const kind = std.meta.activeTag(value);
        const key = makeKey(path, run_id, generation, kind, block_offset, block_len);
        const owned_path = try self.allocator.dupe(u8, path);
        errdefer self.allocator.free(owned_path);

        const entry = try self.allocator.create(Entry);
        errdefer self.allocator.destroy(entry);
        entry.* = .{
            .kind = kind,
            .run_id = run_id,
            .generation = generation,
            .path = owned_path,
            .block_offset = block_offset,
            .block_len = block_len,
            .value = value,
            .byte_cost = byte_cost,
            .ref_count = 1,
            .last_access = 0,
        };

        // Retention is optional. Reserve its aggregate budget before making
        // the entry visible; when the budget cannot be reclaimed, ownership
        // stays in a transient handle so the read still succeeds.
        const bypass = force_transient or self.bypassColdData(key);
        const limit = if (kind == .run_table_index) self.combinedLimit() else self.effectiveMaxBytes();
        const retention_admitted = !bypass and byte_cost <= limit and (if (credit) |construction| self.admitResourceGrowthWithCredit(byte_cost, construction) else self.admitKind(kind, byte_cost));
        var reservation_active = retention_admitted;
        errdefer if (reservation_active) self.releaseResourceBytes(byte_cost);

        const shard = self.shardForKey(key);
        const locked = lockAtomic(&shard.mutex);
        errdefer if (locked) shard.mutex.unlock();
        if (self.findEntryLocked(shard, key)) |existing| {
            existing.ref_count += 1;
            existing.last_access = self.nextAccess();
            self.touchEntryLocked(shard, existing);
            if (reservation_active) {
                self.releaseResourceBytes(byte_cost);
                reservation_active = false;
            }
            entry.deinit(self.allocator);
            self.allocator.destroy(entry);
            if (locked) shard.mutex.unlock();
            return .{
                .cache = self,
                .allocator = self.allocator,
                .entry = existing,
                .kind = kind,
            };
        }

        if (!retention_admitted) {
            entry.ref_count = 0;
            entry.transient_ref_count.store(1, .release);
            self.bumpTransientServe(kind);
            if (bypass) self.bumpPolicyBypass(kind);
            if (locked) shard.mutex.unlock();
            return .{
                .cache = null,
                .allocator = self.allocator,
                .entry = entry,
                .kind = kind,
            };
        }

        entry.last_access = self.nextAccess();
        try shard.path_heads.ensureUnusedCapacity(self.allocator, 1);
        const gop = try shard.entries.getOrPutContextAdapted(self.allocator, key, KeyContext{}, KeyContext{});
        if (gop.found_existing) {
            const existing = gop.value_ptr.*;
            existing.ref_count += 1;
            existing.last_access = self.nextAccess();
            self.touchEntryLocked(shard, existing);
            self.releaseResourceBytes(byte_cost);
            reservation_active = false;
            entry.deinit(self.allocator);
            self.allocator.destroy(entry);
            if (locked) shard.mutex.unlock();
            return .{
                .cache = self,
                .allocator = self.allocator,
                .entry = existing,
                .kind = kind,
            };
        }
        gop.key_ptr.* = entry.key();
        gop.value_ptr.* = entry;
        self.linkEntryLocked(shard, entry);
        linkPathLocked(shard, entry);
        const used_bytes = self.used_bytes.fetchAdd(byte_cost, .monotonic) + byte_cost;
        updateAtomicMax(&self.peak_used_bytes, used_bytes);
        const kind_index = @backingInt(kind);
        const kind_bytes = self.kind_bytes[kind_index].fetchAdd(byte_cost, .monotonic) + byte_cost;
        updateAtomicMax(&self.kind_peak_bytes[kind_index], kind_bytes);
        if (isDataBlockKind(kind)) {
            const data_block_bytes = self.data_block_used_bytes.fetchAdd(byte_cost, .monotonic) + byte_cost;
            updateAtomicMax(&self.data_block_peak_used_bytes, data_block_bytes);
        }
        _ = self.entry_count.fetchAdd(1, .monotonic);
        self.bumpInsert(kind);
        reservation_active = false;
        if (locked) shard.mutex.unlock();
        self.refreshResourcePressure();
        self.evictToBudget();
        return .{
            .cache = self,
            .allocator = self.allocator,
            .entry = entry,
            .kind = kind,
        };
    }

    fn release(self: *Cache, entry: *Entry) void {
        const shard = self.shardForKey(entry.key());
        const locked = lockAtomic(&shard.mutex);

        std.debug.assert(entry.ref_count > 0);
        entry.ref_count -= 1;
        entry.last_access = self.nextAccess();
        self.touchEntryLocked(shard, entry);

        if (entry.ref_count == 0 and entry.invalidated) {
            self.removeEntryLocked(shard, entry);
            if (locked) shard.mutex.unlock();
            return;
        }
        if (locked) shard.mutex.unlock();
        self.evictToBudget();
    }

    fn findEntryLocked(self: *const Cache, shard: *const Shard, key: Key) ?*Entry {
        _ = self;
        const entry = shard.entries.getAdapted(key, KeyContext{}) orelse return null;
        if (entry.invalidated) return null;
        return entry;
    }

    fn shardFor(self: *Cache, path: []const u8, run_id: u64, generation: u64, kind: Kind) *Shard {
        return self.shardForKey(makeKey(path, run_id, generation, kind, 0, 0));
    }

    fn shardForBlock(self: *Cache, path: []const u8, run_id: u64, generation: u64, kind: Kind, block_offset: u64, block_len: u32) *Shard {
        return self.shardForKey(makeKey(path, run_id, generation, kind, block_offset, block_len));
    }

    fn shardForKey(self: *Cache, key: Key) *Shard {
        const hash = hashKey(key.path, key.run_id, key.generation, key.kind, key.block_offset, key.block_len);
        return &self.shards[@intCast(hash % self.shards.len)];
    }

    fn evictToBudget(self: *Cache) void {
        const locked = lockAtomic(&self.evict_mutex);
        defer if (locked) self.evict_mutex.unlock();

        if (!self.navigationEnabled()) {
            while (self.currentBytes() > self.effectiveMaxBytes() and self.evictOne(true)) {}
            return;
        }
        while (true) {
            const used = self.currentBytes();
            const indexes = self.kind_bytes[@backingInt(Kind.run_table_index)].load(.monotonic);
            const over_data = used -| indexes > self.effectiveMaxBytes();
            const ceiling = self.combinedLimit();
            if (!over_data and used <= ceiling) break;
            // A pinned scan is temporary. Never displace navigation for
            // it. Its final release retries eviction. The manager can still
            // reclaim any unpinned index for real aggregate pressure.
            if (!self.evictOne(indexes > ceiling)) break;
        }
    }

    fn configureNavigation(self: *Cache, manager: *resource_manager_mod.ResourceManager, enabled: bool) void {
        var ceiling: usize = 0;
        if (enabled and self.max_bytes != 0) {
            const stats = manager.sliceStats(.lsm_block_table_cache);
            const limit = @min(stats.soft_limit_bytes, stats.hard_limit_bytes);
            // In provisioned databases max_bytes is the slice hard limit.
            // Keep the two eviction domains there too, without growing it.
            ceiling = @min(clampU64ToUsize(limit), self.max_bytes +| 512 * 1024 * 1024);
        }
        self.navigation_ceiling.store(ceiling, .monotonic);
    }

    pub fn navigationEnabled(self: *const Cache) bool {
        return self.navigation_ceiling.load(.monotonic) != 0;
    }

    pub fn combinedLimit(self: *const Cache) usize {
        const configured = self.navigation_ceiling.load(.monotonic);
        const limit = if (configured == 0) self.max_bytes else configured;
        const target = self.pressure_target_bytes.load(.monotonic);
        return if (target == 0) limit else @min(limit, target);
    }

    fn nonNavigationBytes(self: *const Cache) usize {
        const used = self.currentBytes();
        return if (self.navigationEnabled()) used -| self.kind_bytes[@backingInt(Kind.run_table_index)].load(.monotonic) else used;
    }

    /// Atomic, advisory signal only; ownership admission remains authoritative.
    pub fn resultPinsUnderPressure(self: *const Cache) bool {
        if (self.pressure_target_bytes.load(.monotonic) != 0) return true;
        return self.currentBytes() >= self.combinedLimit() or self.nonNavigationBytes() >= self.max_bytes;
    }

    fn effectiveMaxBytes(self: *const Cache) usize {
        return @min(self.max_bytes, self.combinedLimit());
    }

    fn evictOne(self: *Cache, include_indexes: bool) bool {
        const start = self.evict_cursor.fetchAdd(1, .monotonic);
        const levels = if (include_indexes) priority_count else evictionPriority(.run_table_index);
        for (0..levels) |priority| {
            for (0..self.shards.len) |offset| {
                const shard = &self.shards[(start + offset) % self.shards.len];
                const locked = lockAtomic(&shard.mutex);

                var current = shard.lru_heads[priority];
                while (current) |entry| {
                    if (entry.ref_count == 0) {
                        self.removeEntryLocked(shard, entry);
                        if (locked) shard.mutex.unlock();
                        return true;
                    }
                    current = entry.lru_next;
                }
                if (locked) shard.mutex.unlock();
            }
        }
        return false;
    }

    fn tryEvictOneAccountingLocked(self: *Cache) bool {
        const start = self.evict_cursor.fetchAdd(1, .monotonic);
        for (0..priority_count) |priority| {
            for (0..self.shards.len) |offset| {
                const shard = &self.shards[(start +% offset) % self.shards.len];
                const entry = self.tryTakeForReclaim(shard, priority, false, null) orelse continue;
                const byte_cost = entry.byte_cost;
                self.destroyEntry(entry);
                self.releaseResourceBytesAccountingLocked(byte_cost);
                return true;
            }
        }
        return false;
    }

    const idle_scan_limit = 64;

    fn tryTakeForReclaim(self: *Cache, shard: *Shard, priority: usize, comptime idle: bool, cutoff: ?u64) ?*Entry {
        if (!shard.mutex.tryLock()) return null;
        defer shard.mutex.unlock();
        var current = shard.lru_heads[priority];
        if (cutoff) |fence| {
            const cursor = &shard.read_cursors[priority];
            if (cursor.cutoff == fence) {
                if (cursor.after) |prev| {
                    if (prev.last_access <= fence) current = prev.lru_next;
                }
            }
            cursor.* = .{ .cutoff = fence };
        }
        var inspected: usize = 0;
        while (current) |entry| : (current = entry.lru_next) {
            if (idle and inspected == idle_scan_limit) {
                // The reader pass also skips hot and raw entries. Rotating
                // those would corrupt the LRU order of reclaimable blocks.
                if (cutoff != null) {
                    shard.read_cursors[priority].after = entry.lru_prev;
                    break;
                }
                // Rotate the pinned prefix in constant time so the next
                // sample advances. Release always retouches a lease, so
                // this preserves the order of every evictable entry.
                const head = shard.lru_heads[priority].?;
                const tail = shard.lru_tails[priority].?;
                const last = entry.lru_prev.?;
                last.lru_next = null;
                shard.lru_tails[priority] = last;
                entry.lru_prev = null;
                shard.lru_heads[priority] = entry;
                tail.lru_next = head;
                head.lru_prev = tail;
                break;
            }
            inspected += 1;
            if (cutoff) |fence| {
                if (entry.last_access > fence or entry.kind == .run_table_raw) continue;
            }
            if (entry.ref_count != 0) continue;
            if (cutoff != null) shard.read_cursors[priority].after = entry.lru_prev;
            self.detachEntryLocked(shard, entry);
            return entry;
        }
        return null;
    }

    fn removeEntryLocked(self: *Cache, shard: *Shard, entry: *Entry) void {
        const byte_cost = entry.byte_cost;
        self.detachEntryLocked(shard, entry);
        self.destroyEntry(entry);
        self.releaseResourceBytes(byte_cost);
    }

    fn detachEntryLocked(self: *Cache, shard: *Shard, entry: *Entry) void {
        _ = shard.entries.fetchRemoveAdapted(entry.key(), KeyContext{}) orelse unreachable;
        std.debug.assert(entry.ref_count == 0);
        const priority = evictionPriority(entry.kind);
        if (priority < read_priorities and shard.read_cursors[priority].after == entry)
            shard.read_cursors[priority].after = entry.lru_prev;
        self.unlinkEntryLocked(shard, entry);
        unlinkPathLocked(shard, entry);
        _ = self.used_bytes.fetchSub(entry.byte_cost, .monotonic);
        _ = self.kind_bytes[@backingInt(entry.kind)].fetchSub(entry.byte_cost, .monotonic);
        if (isDataBlockKind(entry.kind)) {
            _ = self.data_block_used_bytes.fetchSub(entry.byte_cost, .monotonic);
        }
        _ = self.entry_count.fetchSub(1, .monotonic);
        self.bumpEviction(entry.kind);
    }

    fn destroyEntry(self: *Cache, entry: *Entry) void {
        entry.deinit(self.allocator);
        self.allocator.destroy(entry);
    }

    fn isDataBlockKind(kind: Kind) bool {
        return kind == .run_table_block or kind == .run_table_physical_block;
    }

    fn updateAtomicMax(counter: *std.atomic.Value(usize), value: usize) void {
        var observed = counter.load(.monotonic);
        while (observed < value) {
            if (counter.cmpxchgWeak(observed, value, .monotonic, .monotonic)) |actual| {
                observed = actual;
                continue;
            }
            return;
        }
    }

    fn nextAccess(self: *Cache) u64 {
        return self.access_clock.fetchAdd(1, .monotonic) + 1;
    }

    fn admitResourceGrowth(self: *Cache, bytes: usize) bool {
        return self.admitKind(.run_table_block, bytes);
    }

    fn admitKind(self: *Cache, kind: Kind, bytes: usize) bool {
        if (bytes == 0 or self.resource_manager == null) return true;
        while (true) {
            const locked = lockAtomic(&self.resource_accounting_mutex);
            const manager = self.resource_manager orelse {
                if (locked) self.resource_accounting_mutex.unlock();
                return true;
            };
            const next = std.math.add(u64, self.resource_accounted_bytes, @as(u64, @intCast(bytes))) catch {
                if (locked) self.resource_accounting_mutex.unlock();
                return false;
            };
            manager.adjustUsage(.lsm_block_table_cache, &self.resource_accounted_bytes, next) catch {
                if (locked) self.resource_accounting_mutex.unlock();
                // ResourceManager deliberately does not call the requester's
                // own reclaimer. Shed an unpinned LSM entry here, then retry
                // once the exact released bytes have been published.
                if (!self.evictOne(kind == .run_table_index or !self.navigationEnabled())) return false;
                continue;
            };
            if (locked) self.resource_accounting_mutex.unlock();
            return true;
        }
    }

    fn admitResourceGrowthWithCredit(self: *Cache, bytes: usize, credit: *resource_manager_mod.Reservation) bool {
        const locked = lockAtomic(&self.resource_accounting_mutex);
        const manager = self.resource_manager;
        if (manager == null or manager.? != credit.manager) {
            if (locked) self.resource_accounting_mutex.unlock();
            return self.admitResourceGrowth(bytes);
        }
        defer if (locked) self.resource_accounting_mutex.unlock();
        // Optional promotion never evicts other entries to rescue a failed
        // transfer. The caller retains construction credit until transient free.
        manager.?.adoptReservationUsage(credit, .lsm_block_table_cache, &self.resource_accounted_bytes, bytes) catch return false;
        return true;
    }

    fn releaseResourceBytes(self: *Cache, bytes: usize) void {
        if (bytes == 0) return;
        const locked = lockAtomic(&self.resource_accounting_mutex);
        defer if (locked) self.resource_accounting_mutex.unlock();
        self.releaseResourceBytesAccountingLocked(bytes);
    }

    // Caller owns resource_accounting_mutex. Keeping the ResourceManager
    // reconciliation in one helper makes both normal eviction and the
    // strictly non-blocking reclaim path exactly-once accounting owners.
    fn releaseResourceBytesAccountingLocked(self: *Cache, bytes: usize) void {
        const manager = self.resource_manager orelse return;
        const amount: u64 = @intCast(bytes);
        if (amount > self.resource_accounted_bytes) {
            manager.recordAccountingError();
            return;
        }
        manager.adjustUsage(
            .lsm_block_table_cache,
            &self.resource_accounted_bytes,
            self.resource_accounted_bytes - amount,
        ) catch return;
        self.refreshPressureTarget(manager);
    }

    fn refreshResourcePressure(self: *Cache) void {
        const manager = self.resource_manager orelse return;
        const locked = lockAtomic(&self.resource_accounting_mutex);
        defer if (locked) self.resource_accounting_mutex.unlock();
        self.refreshPressureTarget(manager);
    }

    fn releaseResourceUsage(self: *Cache) void {
        const manager = self.resource_manager orelse return;
        const locked = lockAtomic(&self.resource_accounting_mutex);
        defer if (locked) self.resource_accounting_mutex.unlock();
        manager.observeUsage(.lsm_block_table_cache, &self.resource_accounted_bytes, 0);
        self.resource_manager = null;
        self.navigation_ceiling.store(0, .monotonic);
        self.pressure_target_bytes.store(0, .monotonic);
    }

    fn refreshPressureTarget(self: *Cache, manager: *resource_manager_mod.ResourceManager) void {
        const stats = manager.sliceStats(.lsm_block_table_cache);
        const action = switch (stats.pressure) {
            .normal => {
                self.pressure_target_bytes.store(0, .monotonic);
                return;
            },
            .soft => stats.soft_action,
            .hard => stats.hard_action,
        };
        if (action != .shrink_cache) {
            self.pressure_target_bytes.store(0, .monotonic);
            return;
        }
        const target = if (stats.soft_limit_bytes > 0) stats.soft_limit_bytes else stats.hard_limit_bytes;
        self.pressure_target_bytes.store(clampU64ToUsize(target), .monotonic);
    }

    fn linkEntryLocked(self: *Cache, shard: *Shard, entry: *Entry) void {
        _ = self;
        const priority = evictionPriority(entry.kind);
        entry.lru_prev = shard.lru_tails[priority];
        entry.lru_next = null;
        if (entry.lru_prev) |prev| {
            prev.lru_next = entry;
        } else {
            shard.lru_heads[priority] = entry;
        }
        shard.lru_tails[priority] = entry;
    }

    fn unlinkEntryLocked(self: *Cache, shard: *Shard, entry: *Entry) void {
        _ = self;
        const priority = evictionPriority(entry.kind);
        if (entry.lru_prev) |prev| {
            prev.lru_next = entry.lru_next;
        } else {
            shard.lru_heads[priority] = entry.lru_next;
        }
        if (entry.lru_next) |next| {
            next.lru_prev = entry.lru_prev;
        } else {
            shard.lru_tails[priority] = entry.lru_prev;
        }
        entry.lru_prev = null;
        entry.lru_next = null;
    }

    fn touchEntryLocked(self: *Cache, shard: *Shard, entry: *Entry) void {
        const priority = evictionPriority(entry.kind);
        if (shard.lru_tails[priority] == entry) return;
        self.unlinkEntryLocked(shard, entry);
        self.linkEntryLocked(shard, entry);
    }

    fn bumpHit(self: *Cache, kind: Kind) void {
        _ = self.stats.byKind(kind).hits.fetchAdd(1, .monotonic);
    }

    fn bumpMiss(self: *Cache, kind: Kind) void {
        _ = self.stats.byKind(kind).misses.fetchAdd(1, .monotonic);
    }

    fn bumpInsert(self: *Cache, kind: Kind) void {
        _ = self.stats.byKind(kind).inserts.fetchAdd(1, .monotonic);
    }

    fn bumpTransientServe(self: *Cache, kind: Kind) void {
        _ = self.stats.byKind(kind).transient_serves.fetchAdd(1, .monotonic);
    }

    fn bumpPolicyBypass(self: *Cache, kind: Kind) void {
        _ = self.stats.byKind(kind).policy_bypasses.fetchAdd(1, .monotonic);
    }

    fn bumpEviction(self: *Cache, kind: Kind) void {
        _ = self.stats.byKind(kind).evictions.fetchAdd(1, .monotonic);
    }

    fn bumpInvalidation(self: *Cache, kind: Kind) void {
        _ = self.stats.byKind(kind).invalidations.fetchAdd(1, .monotonic);
    }

    fn bumpWait(self: *Cache, kind: Kind) void {
        _ = self.stats.byKind(kind).waits.fetchAdd(1, .monotonic);
    }
};

const supports_waitable_pending = builtin.os.tag != .freestanding and
    builtin.os.tag != .wasi and
    !builtin.single_threaded and
    builtin.link_libc and
    @hasDecl(std.c, "pthread_cond_wait");

const PendingSync = if (supports_waitable_pending)
    struct {
        mutex: std.c.pthread_mutex_t = std.c.PTHREAD_MUTEX_INITIALIZER,
        cond: std.c.pthread_cond_t = std.c.PTHREAD_COND_INITIALIZER,

        fn tryLock(self: *@This()) bool {
            return std.c.pthread_mutex_trylock(&self.mutex) == .SUCCESS;
        }

        fn lock(self: *@This()) void {
            if (std.c.pthread_mutex_lock(&self.mutex) != .SUCCESS) unreachable;
        }

        fn unlock(self: *@This()) void {
            if (std.c.pthread_mutex_unlock(&self.mutex) != .SUCCESS) unreachable;
        }

        fn wait(self: *@This()) void {
            if (std.c.pthread_cond_wait(&self.cond, &self.mutex) != .SUCCESS) unreachable;
        }

        fn broadcast(self: *@This()) void {
            if (std.c.pthread_cond_broadcast(&self.cond) != .SUCCESS) unreachable;
        }
    }
else
    struct {
        mutex: std.atomic.Mutex = .unlocked,

        fn tryLock(self: *@This()) bool {
            return self.mutex.tryLock();
        }

        fn lock(self: *@This()) void {
            _ = lockAtomic(&self.mutex);
        }

        fn unlock(self: *@This()) void {
            self.mutex.unlock();
        }

        fn wait(self: *@This()) void {
            self.unlock();
            if (!builtin.single_threaded) sleepNs(50_000);
            self.lock();
        }

        fn broadcast(_: *@This()) void {}
    };

pub const Handle = struct {
    cache: ?*Cache,
    allocator: Allocator,
    entry: *Cache.Entry,
    kind: Kind,

    pub fn retain(self: *const Handle) Handle {
        if (self.cache) |cache| {
            cache.retainEntry(self.entry);
        } else {
            _ = self.entry.transient_ref_count.fetchAdd(1, .acq_rel);
        }
        return .{
            .cache = self.cache,
            .allocator = self.allocator,
            .entry = self.entry,
            .kind = self.kind,
        };
    }

    pub fn release(self: *Handle) void {
        if (self.cache) |cache| {
            cache.release(self.entry);
        } else if (self.entry.transient_ref_count.fetchSub(1, .acq_rel) == 1) {
            self.entry.deinit(self.allocator);
            self.allocator.destroy(self.entry);
        }
        self.* = undefined;
    }

    pub fn isRetained(self: *const Handle) bool {
        return self.cache != null;
    }

    pub fn runState(self: *const Handle) *const State {
        std.debug.assert(self.kind == .run_state);
        return &self.entry.value.run_state;
    }

    pub fn runTableRaw(self: *const Handle) []u8 {
        std.debug.assert(self.kind == .run_table_raw);
        return self.entry.value.run_table_raw;
    }

    pub fn runTableIndex(self: *const Handle) *const TableIndex {
        std.debug.assert(self.kind == .run_table_index);
        return &self.entry.value.run_table_index;
    }

    pub fn runTableBlock(self: *const Handle) []const u8 {
        std.debug.assert(self.kind == .run_table_block);
        return self.entry.value.run_table_block;
    }

    /// Elect one promoter without allocating a separate hot-block directory.
    /// Transient/policy-bypassed blocks and oversized expansions stay direct.
    pub fn claimPointBlockPromotion(self: *const Handle, decoded_bytes: usize) bool {
        const cache = self.cache orelse return false;
        if (self.kind != .run_table_physical_block or decoded_bytes > 64 * 1024 or
            decoded_bytes +| self.entry.path.len > cache.effectiveMaxBytes() / 16) return false;
        const promoting = std.math.maxInt(u16);
        var remaining = self.entry.point_promotion_hits.load(.monotonic);
        while (remaining != promoting) {
            const next = if (remaining == 0) promoting else remaining - 1;
            if (self.entry.point_promotion_hits.cmpxchgWeak(remaining, next, .monotonic, .monotonic)) |observed| {
                remaining = observed;
            } else return remaining == 0;
        }
        return false;
    }

    pub fn finishPointBlockPromotion(self: *const Handle) void {
        std.debug.assert(self.entry.point_promotion_hits.load(.monotonic) == std.math.maxInt(u16));
        self.entry.point_promotion_hits.store(255, .monotonic);
    }

    pub fn runTablePhysicalBlock(self: *const Handle) []const u8 {
        std.debug.assert(self.kind == .run_table_physical_block);
        return self.entry.value.run_table_physical_block;
    }
};

pub fn estimateStateCost(path: []const u8, state: *const State) usize {
    var total = path.len + @sizeOf(State);
    total += state.entries.items.len * @sizeOf(state_mod.OwnedEntry);
    for (state.entries.items) |entry| {
        if (entry.namespace_name) |name| total += name.len;
        total += entry.key.len;
        total += entry.value.len;
    }
    return total;
}

pub fn estimateRawTableCost(path: []const u8, raw: []const u8) usize {
    return path.len + raw.len;
}

fn discardBlockPrefixHints(alloc: Allocator, index: *TableIndex) void {
    for (index.blocks) |*block| {
        if (block.prefix_filter) |*filter| filter.deinit(alloc);
        block.prefix_filter = null;
    }
}

pub fn estimateTableIndexCost(path: []const u8, index: *const TableIndex) usize {
    var total = path.len +
        @sizeOf(TableIndex) +
        index.entry_offsets.len * @sizeOf(u32) +
        index.block_entry_offsets.len * @sizeOf(u16) +
        index.filter.bytes.len;
    if (index.prefix_filter) |filter| total += filter.bytes.len;
    total += index.blocks.len * @sizeOf(TableIndex.BlockMeta);
    for (index.blocks) |block| {
        if (block.smallest_namespace_name) |name| total += name.len;
        if (block.smallest_key) |key| total += key.len;
        if (block.largest_namespace_name) |name| total += name.len;
        total += block.largest_key.len;
        if (block.filter) |filter| total += filter.bytes.len;
        if (block.prefix_filter) |filter| total += filter.bytes.len;
        total += block.hash_slots.len * @sizeOf(u32);
    }
    return total;
}

pub fn estimateTableBlockCost(path: []const u8, block: []const u8) usize {
    return path.len + block.len;
}

fn hashKey(path: []const u8, run_id: u64, generation: u64, kind: Kind, block_offset: u64, block_len: u32) u64 {
    var hasher = std.hash.Wyhash.init(0x15410f4dbdb67d1d);
    hasher.update(path);
    hasher.update(std.mem.asBytes(&run_id));
    hasher.update(std.mem.asBytes(&generation));
    const tag: u8 = @backingInt(kind);
    hasher.update(&.{tag});
    hasher.update(std.mem.asBytes(&block_offset));
    hasher.update(std.mem.asBytes(&block_len));
    return hasher.final();
}

fn evictionPriority(kind: Kind) u8 {
    return switch (kind) {
        .run_table_raw => 0,
        .run_table_block => 0,
        .run_table_physical_block => 1,
        .run_state => 2,
        .run_table_index => 3,
    };
}

fn makeKey(path: []const u8, run_id: u64, generation: u64, kind: Kind, block_offset: u64, block_len: u32) Cache.Key {
    return .{
        .kind = kind,
        .run_id = run_id,
        .generation = generation,
        .path = path,
        .block_offset = block_offset,
        .block_len = block_len,
    };
}

fn copyKey(allocator: Allocator, key: Cache.Key) !Cache.Key {
    return .{
        .kind = key.kind,
        .run_id = key.run_id,
        .generation = key.generation,
        .path = try allocator.dupe(u8, key.path),
        .block_offset = key.block_offset,
        .block_len = key.block_len,
    };
}

fn lockAtomic(mutex: *std.atomic.Mutex) bool {
    if (builtin.os.tag == .freestanding) return false;
    platform_sync.lockYielding(mutex);
    return true;
}

fn clampU64ToUsize(value: u64) usize {
    return if (value > std.math.maxInt(usize)) std.math.maxInt(usize) else @intCast(value);
}

fn sleepNs(ns: u64) void {
    if (ns == 0) return;
    var io_impl = std.Io.Threaded.init(std.heap.page_allocator, .{});
    defer io_impl.deinit();
    std.Io.Clock.Duration.sleep(.{
        .clock = .awake,
        .raw = .fromNanoseconds(@intCast(ns)),
    }, io_impl.io()) catch {};
}

test "cache retains and releases run state" {
    const allocator = std.testing.allocator;
    var cache = Cache.init(allocator, 1024 * 1024);
    defer cache.deinit();

    var state: State = .{};
    try state.upsert(allocator, .{ .name = "ns" }, "key", "value", false);

    var inserted = try cache.putRunState("run-1", 1, 1, state);
    defer inserted.release();

    try std.testing.expectEqual(@as(usize, 1), cache.entryCount());
    try std.testing.expect(cache.currentBytes() > 0);
    try std.testing.expectEqualStrings("value", try inserted.runState().get(.{ .name = "ns" }, "key"));

    var retained = cache.retainRunState("run-1", 1, 1) orelse return error.ExpectedCacheHit;
    defer retained.release();
    try std.testing.expectEqualStrings("value", try retained.runState().get(.{ .name = "ns" }, "key"));

    const stats = cache.snapshotStats();
    try std.testing.expectEqual(@as(u64, 1), stats.run_state.hits);
}

test "cache serves oversized entries transiently" {
    const allocator = std.testing.allocator;
    var cache = Cache.init(allocator, 1);
    defer cache.deinit();

    var first_state: State = .{};
    try first_state.upsert(allocator, .{ .name = "ns" }, "a", "value-a", false);
    var first = try cache.putRunState("run-1", 1, 1, first_state);
    try std.testing.expect(!first.isRetained());
    try std.testing.expectEqualStrings("value-a", try first.runState().get(.{ .name = "ns" }, "a"));
    first.release();

    try std.testing.expectEqual(@as(usize, 0), cache.currentBytes());
    try std.testing.expect(cache.retainRunState("run-1", 1, 1) == null);
}

test "cache policy serves table blocks transiently without consuming capacity" {
    const allocator = std.testing.allocator;
    var cache = Cache.init(allocator, 1024 * 1024);
    defer cache.deinit();

    const block = try allocator.dupe(u8, "decoded vector block");
    var handle = try cache.putTransientRunTableBlock("run-vector", 7, 3, 128, @intCast(block.len), block);
    defer handle.release();

    try std.testing.expectEqualStrings("decoded vector block", handle.runTableBlock());
    try std.testing.expectEqual(@as(usize, 0), cache.entryCount());
    try std.testing.expectEqual(@as(usize, 0), cache.currentBytes());
    try std.testing.expect(cache.retainRunTableBlock("run-vector", 7, 3, 128, @intCast(block.len)) == null);
    const stats = cache.snapshotStats().run_table_block;
    try std.testing.expectEqual(@as(u64, 1), stats.transient_serves);
    try std.testing.expectEqual(@as(u64, 1), stats.policy_bypasses);
    try std.testing.expectEqual(@as(u64, 0), stats.inserts);
}

test "cache preserves simultaneous data block residency high water after eviction" {
    const allocator = std.testing.allocator;
    var cache = Cache.init(allocator, 1024 * 1024);
    defer cache.deinit();

    const decoded = try allocator.dupe(u8, "decoded block");
    var decoded_handle = try cache.putRunTableBlock("run-peak", 1, 1, 0, @intCast(decoded.len), decoded);
    const after_decoded = cache.snapshotStats();
    try std.testing.expectEqual(after_decoded.data_block_used_bytes, after_decoded.data_block_peak_used_bytes);

    const physical = try allocator.dupe(u8, "physical block");
    var physical_handle = try cache.putRunTablePhysicalBlock("run-peak", 1, 1, 64, @intCast(physical.len), physical);
    const simultaneous = cache.snapshotStats();
    try std.testing.expectEqual(simultaneous.data_block_used_bytes, simultaneous.data_block_peak_used_bytes);
    try std.testing.expect(simultaneous.data_block_peak_used_bytes > after_decoded.data_block_peak_used_bytes);

    decoded_handle.release();
    physical_handle.release();
    cache.invalidatePath("run-peak");
    const after_eviction = cache.snapshotStats();
    try std.testing.expectEqual(@as(usize, 0), after_eviction.data_block_used_bytes);
    try std.testing.expectEqual(simultaneous.data_block_peak_used_bytes, after_eviction.data_block_peak_used_bytes);
}

test "cache snapshot clamps concurrently sampled peaks to current residency" {
    var cache = Cache.init(std.testing.allocator, 1024 * 1024);
    defer cache.deinit();

    // Model the small publication window between the current-byte increment
    // and the corresponding atomic-max update.
    cache.used_bytes.store(1024, .monotonic);
    cache.peak_used_bytes.store(512, .monotonic);
    cache.data_block_used_bytes.store(768, .monotonic);
    cache.data_block_peak_used_bytes.store(256, .monotonic);
    cache.kind_bytes[@backingInt(Kind.run_table_block)].store(768, .monotonic);
    cache.kind_peak_bytes[@backingInt(Kind.run_table_block)].store(256, .monotonic);
    defer {
        cache.used_bytes.store(0, .monotonic);
        cache.peak_used_bytes.store(0, .monotonic);
        cache.data_block_used_bytes.store(0, .monotonic);
        cache.data_block_peak_used_bytes.store(0, .monotonic);
        cache.kind_bytes[@backingInt(Kind.run_table_block)].store(0, .monotonic);
        cache.kind_peak_bytes[@backingInt(Kind.run_table_block)].store(0, .monotonic);
    }

    const stats = cache.snapshotStats();
    try std.testing.expectEqual(stats.used_bytes, stats.peak_used_bytes);
    try std.testing.expectEqual(stats.data_block_used_bytes, stats.data_block_peak_used_bytes);
    try std.testing.expectEqual(stats.run_table_block.used_bytes, stats.run_table_block.peak_used_bytes);
}

test "cache pending load waiter survives finish removal" {
    const allocator = std.testing.allocator;
    var cache = Cache.init(allocator, 1024 * 1024);
    defer cache.deinit();

    try cache.beginLoad("run-1", 1, 1, .run_table_index);

    const Waiter = struct {
        err: ?anyerror = null,

        fn run(self: *@This(), cache_ptr: *Cache) void {
            cache_ptr.beginLoad("run-1", 1, 1, .run_table_index) catch |err| {
                self.err = err;
                return;
            };
            cache_ptr.finishLoad("run-1", 1, 1, .run_table_index);
        }
    };

    var waiter = Waiter{};
    {
        var thread = try std.testing.io.concurrent(Waiter.run, .{ &waiter, &cache });
        defer thread.await(std.testing.io);
        defer cache.finishLoad("run-1", 1, 1, .run_table_index);
        // beginLoad increments waits under pending_sync before releasing the
        // mutex in wait(). finishLoad takes that same mutex, so observing the
        // counter guarantees removal follows waiter enrollment, even if the
        // worker starts late. A scheduling delay cannot prove that ordering.
        while (cache.snapshotStats().run_table_index.waits == 0)
            platform.time.yieldBriefly();
    }

    if (waiter.err) |err| return err;
    try std.testing.expectEqual(@as(usize, 0), cache.pendingLoadCountForTests());
    try std.testing.expect(cache.snapshotStats().run_table_index.waits > 0);
}

test "lsm cache navigation survives cyclic scans under a shared ceiling" {
    const a = std.testing.allocator;
    const raw = try lsm_table_file.encodeAlloc(a, &.{
        .{ .namespace_name = "docs", .key = "tenant-a:001", .value = "a" },
        .{ .namespace_name = "docs", .key = "tenant-c:001", .value = "c" },
    });
    defer a.free(raw);
    var decoded = try lsm_table_file.decodeIndexAlloc(a, raw);
    defer decoded.deinit(a);
    const cost = estimateTableIndexCost("sst", &decoded);
    const soft = 4 * cost;
    var budgets = resource_manager_mod.Options.defaultBudgets();
    budgets[@backingInt(resource_manager_mod.Slice.lsm_block_table_cache)] = .{
        .soft_limit_bytes = soft,
        .hard_limit_bytes = soft + cost,
    };
    for ([_]bool{ false, true }) |enabled| {
        var manager = resource_manager_mod.ResourceManager.init(.{ .budgets = budgets });
        defer manager.deinit(a);
        var cache = Cache.init(a, cost);
        cache.attachResourceManager(&manager);
        cache.configureNavigation(&manager, enabled);
        defer cache.deinit();
        try std.testing.expectEqual(if (enabled) soft else cost, cache.combinedLimit());
        var reloads: usize = 0;
        for (0..4) |pass| {
            for (0..3) |i| {
                var index = cache.retainRunTableIndex("sst", i, 1) orelse load: {
                    if (pass != 0) reloads += 1;
                    break :load try cache.putRunTableIndex("sst", i, 1, try decoded.clone(a));
                };
                try std.testing.expectEqual(@as(usize, 2), index.runTableIndex().entryCount());
                index.release();
            }
            // Flood both data priorities, with a fresh block on every turn.
            for (0..12) |i| {
                const data = try a.alloc(u8, cost / 2);
                @memset(data, 7);
                var block = if (i % 2 == 0)
                    try cache.putRunTableBlock("sst", i, pass, 0, @intCast(data.len), data)
                else
                    try cache.putRunTablePhysicalBlock("sst", i, pass, 0, @intCast(data.len), data);
                block.release();
            }
            try std.testing.expect(cache.nonNavigationBytes() <= cost);
            try std.testing.expect(cache.currentBytes() <= cache.combinedLimit());
            try std.testing.expectEqual(cache.currentBytes(), manager.sliceStats(.lsm_block_table_cache).used_bytes);
        }
        if (enabled) {
            try std.testing.expectEqual(@as(usize, 0), reloads);
            try std.testing.expectEqual(3 * cost, cache.snapshotStats().run_table_index.used_bytes);
            _ = Cache.trimIdleEntries(&cache, soft);
            try std.testing.expectEqual(3 * cost, cache.snapshotStats().run_table_index.used_bytes);
            var lease = cache.retainRunTableIndex("sst", 1, 1) orelse return error.MissingIndex;
            try std.testing.expectEqual(2 * cost, cache.reclaimUnpinnedForTest());
            cache.invalidatePath("sst");
            try std.testing.expect(cache.retainRunTableIndex("sst", 1, 1) == null);
            var fresh = try cache.putRunTableIndex("sst", 1, 2, try decoded.clone(a));
            fresh.release();
            try std.testing.expectEqual(@as(usize, 2), lease.runTableIndex().entryCount());
            lease.release();
            try std.testing.expectEqual(cost, cache.currentBytes());
        } else try std.testing.expect(reloads > 0);
        cache.invalidatePrefix("ss");
        try std.testing.expectEqual(@as(u64, 0), manager.sliceStats(.lsm_block_table_cache).used_bytes);
    }
}

test "lsm cache navigation cannot displace a leased index or borrow beyond manager capacity" {
    const a = std.testing.allocator;
    const raw = try lsm_table_file.encodeAlloc(a, &.{.{ .key = "a", .value = "value" }});
    defer a.free(raw);
    var decoded = try lsm_table_file.decodeIndexAlloc(a, raw);
    defer decoded.deinit(a);
    const cost = estimateTableIndexCost("sst", &decoded);
    var budgets = resource_manager_mod.Options.defaultBudgets();
    budgets[@backingInt(resource_manager_mod.Slice.lsm_block_table_cache)] = .{
        .soft_limit_bytes = cost,
        .hard_limit_bytes = cost,
    };
    var manager = resource_manager_mod.ResourceManager.init(.{ .budgets = budgets });
    defer manager.deinit(a);
    var first = Cache.init(a, cost);
    defer first.deinit();
    var second = Cache.init(a, cost / 2);
    defer second.deinit();
    for ([_]*Cache{ &first, &second }) |cache| {
        cache.attachResourceManager(&manager);
        cache.configureNavigation(&manager, true);
        try std.testing.expect(cache.navigationEnabled());
        try std.testing.expectEqual(cost, cache.combinedLimit());
    }
    var held = try first.putRunTableIndex("sst", 1, 1, try decoded.clone(a));
    var transient = try second.putRunTableIndex("sst", 2, 1, try decoded.clone(a));
    try std.testing.expect(!transient.isRetained());
    try std.testing.expectEqual(@as(usize, 1), transient.runTableIndex().entryCount());
    transient.release();
    held.release();
    // A data miss must not evict even an unleased index to make space.
    var block = try first.putRunTableBlock("sst", 1, 1, 0, 1, try a.dupe(u8, "x"));
    try std.testing.expect(!block.isRetained());
    block.release();
    try std.testing.expectEqual(cost, first.snapshotStats().run_table_index.used_bytes);
    try std.testing.expectEqual(cost, first.reclaimUnpinnedForTest());
    var next = try second.putRunTableIndex("sst", 2, 1, try decoded.clone(a));
    try std.testing.expect(next.isRetained());
    next.release();
    try std.testing.expectEqual(cost, manager.sliceStats(.lsm_block_table_cache).used_bytes);
}

test "lsm cache navigation accounts both bounds and may omit optional prefix hints" {
    const a = std.testing.allocator;
    const raw = try lsm_table_file.encodeAlloc(a, &.{
        .{ .namespace_name = "docs", .key = "tenant-a:001", .value = "a" },
        .{ .namespace_name = "docs", .key = "tenant-b:002", .value = "b" },
    });
    defer a.free(raw);
    var index = try lsm_table_file.decodeIndexAlloc(a, raw);
    defer index.deinit(a);
    const cost = estimateTableIndexCost("sst", &index);
    const block = &index.blocks[0];
    const first = block.smallest_key.?;
    const ns = block.smallest_namespace_name.?;
    block.smallest_key = null;
    block.smallest_namespace_name = null;
    const without_bounds = estimateTableIndexCost("sst", &index);
    block.smallest_key = first;
    block.smallest_namespace_name = ns;
    try std.testing.expectEqual(cost, without_bounds + first.len + ns.len);
    try std.testing.expect(block.prefix_filter != null);
    const Clone = struct {
        fn run(alloc: Allocator, source: *const TableIndex) !void {
            var copy = try source.clone(alloc);
            defer copy.deinit(alloc);
            discardBlockPrefixHints(alloc, &copy);
            try std.testing.expect(source.blocks[0].prefix_filter != null);
        }
    };
    try std.testing.checkAllAllocationFailures(a, Clone.run, .{@as(*const TableIndex, &index)});
    discardBlockPrefixHints(a, &index);
    try std.testing.expect(estimateTableIndexCost("sst", &index) < cost);
    try std.testing.expect(block.filter != null and block.prefix_filter == null);
    try std.testing.expect(block.maybeContainsPrefix("docs", "anything"));
    try std.testing.expect(index.prefix_filter != null);
    try std.testing.expectEqual(@as(?usize, 0), index.findBlockIndex("docs", "tenant-b:002"));
}

test "cache accounts table index prefix bloom filters" {
    const allocator = std.testing.allocator;
    const path = "run-prefix-index";
    const entries = [_]lsm_table_file.Entry{
        .{ .namespace_name = "docs", .key = "tenant-a:001", .value = "a" },
        .{ .namespace_name = "docs", .key = "tenant-a:002", .value = "b" },
        .{ .namespace_name = "docs", .key = "tenant-c:001", .value = "c" },
    };

    const encoded = try lsm_table_file.encodeAlloc(allocator, &entries);
    defer allocator.free(encoded);

    var index = try lsm_table_file.decodeIndexAlloc(allocator, encoded);
    var index_owned = true;
    errdefer if (index_owned) index.deinit(allocator);
    const table_prefix_filter = index.prefix_filter orelse return error.ExpectedPrefixFilter;
    try std.testing.expect(table_prefix_filter.bytes.len > 0);
    var block_prefix_filter_bytes: usize = 0;
    for (index.blocks) |block| {
        if (block.prefix_filter) |filter| block_prefix_filter_bytes += filter.bytes.len;
    }
    try std.testing.expect(block_prefix_filter_bytes > 0);

    const expected_cost = estimateTableIndexCost(path, &index);
    var cache = Cache.init(allocator, 1024 * 1024);
    defer cache.deinit();

    var handle = try cache.putRunTableIndex(path, 1, 1, index);
    index_owned = false;
    defer handle.release();

    const stats = cache.snapshotStats();
    try std.testing.expectEqual(expected_cost, cache.currentBytes());
    try std.testing.expectEqual(expected_cost, stats.run_table_index.used_bytes);
    try std.testing.expect(expected_cost >= path.len + table_prefix_filter.bytes.len + block_prefix_filter_bytes);
}

test "cache reports shared byte usage to resource manager" {
    const allocator = std.testing.allocator;
    var budgets = resource_manager_mod.Options.defaultBudgets();
    budgets[@backingInt(resource_manager_mod.Slice.lsm_block_table_cache)] = .{
        .soft_limit_bytes = 1,
        .hard_limit_bytes = 1024 * 1024,
    };
    var resource_manager = resource_manager_mod.ResourceManager.init(.{ .budgets = budgets });

    var cache = Cache.init(allocator, 1024 * 1024);
    cache.attachResourceManager(&resource_manager);
    defer cache.deinit();

    var state: State = .{};
    try state.upsert(allocator, .{ .name = "ns" }, "key", "value", false);
    var inserted = try cache.putRunState("run-1", 1, 1, state);
    try std.testing.expect(inserted.isRetained());

    var stats = resource_manager.snapshot();
    try std.testing.expect(stats.slices[@backingInt(resource_manager_mod.Slice.lsm_block_table_cache)].used_bytes > 0);
    try std.testing.expect(stats.slices[@backingInt(resource_manager_mod.Slice.lsm_block_table_cache)].soft_limit_events > 0);

    inserted.release();
    cache.invalidatePath("run-1");
    stats = resource_manager.snapshot();
    try std.testing.expectEqual(@as(u64, 0), stats.slices[@backingInt(resource_manager_mod.Slice.lsm_block_table_cache)].used_bytes);
}

test "cache falls back to a transient handle when retention exceeds the resource envelope" {
    const allocator = std.testing.allocator;
    var budgets = resource_manager_mod.Options.defaultBudgets();
    budgets[@backingInt(resource_manager_mod.Slice.lsm_block_table_cache)] = .{
        .soft_limit_bytes = 1,
        .hard_limit_bytes = 2,
    };
    var resource_manager = resource_manager_mod.ResourceManager.init(.{ .budgets = budgets });

    var cache = Cache.init(allocator, 1024 * 1024);
    cache.attachResourceManager(&resource_manager);
    defer cache.deinit();

    var state: State = .{};
    try state.upsert(allocator, .{ .name = "ns" }, "key", "value", false);
    var handle = try cache.putRunState("run-transient", 1, 1, state);
    try std.testing.expect(!handle.isRetained());
    try std.testing.expectEqualStrings("value", try handle.runState().get(.{ .name = "ns" }, "key"));
    try std.testing.expectEqual(@as(usize, 0), cache.currentBytes());
    try std.testing.expectEqual(@as(u64, 0), resource_manager.sliceStats(.lsm_block_table_cache).used_bytes);
    try std.testing.expect(resource_manager.sliceStats(.lsm_block_table_cache).hard_limit_rejections > 0);
    try std.testing.expectEqual(@as(u64, 1), cache.snapshotStats().run_state.transient_serves);
    handle.release();
}

test "cache transfers existing usage when resource manager changes" {
    const allocator = std.testing.allocator;
    var first_manager = resource_manager_mod.ResourceManager.init(.{});
    defer first_manager.deinit(std.testing.allocator);
    var second_manager = resource_manager_mod.ResourceManager.init(.{});
    defer second_manager.deinit(std.testing.allocator);

    var cache = Cache.init(allocator, 1024 * 1024);
    cache.attachResourceManager(&first_manager);
    defer cache.deinit();

    var state: State = .{};
    try state.upsert(allocator, .{ .name = "ns" }, "key", "value", false);
    var inserted = try cache.putRunState("run-transfer", 1, 1, state);
    inserted.release();
    const bytes: u64 = @intCast(cache.currentBytes());
    try std.testing.expect(bytes > 0);

    // A pending insert already owns its charge before linking a shard.
    const pending = 37;
    try std.testing.expect(cache.admitResourceGrowth(pending));
    cache.attachResourceManager(&second_manager);
    try std.testing.expectEqual(
        @as(u64, 0),
        first_manager.sliceStats(.lsm_block_table_cache).used_bytes,
    );
    try std.testing.expectEqual(bytes + pending, second_manager.sliceStats(.lsm_block_table_cache).used_bytes);
    cache.releaseResourceBytes(pending);
    try std.testing.expectEqual(
        bytes,
        second_manager.sliceStats(.lsm_block_table_cache).used_bytes,
    );
}

test "shared LSM cache yields to foreground aggregate admission" {
    const allocator = std.testing.allocator;
    var resource_manager = resource_manager_mod.ResourceManager.init(.{
        .memory_budget = .{ .soft_limit_bytes = 900, .hard_limit_bytes = 1024 },
    });
    defer resource_manager.deinit(std.testing.allocator);
    var cache = Cache.init(allocator, 1024 * 1024);
    cache.attachResourceManager(&resource_manager);
    defer cache.deinit();

    var state: State = .{};
    try state.upsert(allocator, .{ .name = "ns" }, "key", "value", false);
    var inserted = try cache.putRunState("run-reclaim", 1, 1, state);
    inserted.release();
    try std.testing.expect(cache.currentBytes() > 24);

    var foreground = try resource_manager.reserve(.dense_apply_working_set, 1000);
    defer foreground.release();
    try std.testing.expectEqual(@as(usize, 0), cache.currentBytes());
    try std.testing.expectEqual(@as(u64, 1000), resource_manager.snapshot().memory.used_bytes);
}

test "post-ingest trim frees real charged blocks under uninterrupted search without flushing hot data" {
    const alloc = std.testing.allocator;
    const mib = 1024 * 1024;
    const block_len = DefaultTableBlockSize;
    const limit = 14 * mib;
    var budgets = resource_manager_mod.Options.defaultBudgets();
    budgets[@backingInt(resource_manager_mod.Slice.lsm_block_table_cache)] = .{
        .soft_limit_bytes = 16 * mib,
        .hard_limit_bytes = 18 * mib,
    };
    var manager = resource_manager_mod.ResourceManager.init(.{ .budgets = budgets });
    defer manager.deinit(alloc);
    var cache = Cache.init(alloc, 18 * mib);
    cache.attachResourceManager(&manager);
    defer cache.deinit();
    const blocks = 16 * mib / block_len;
    for (0..blocks) |i| {
        const data = try alloc.alloc(u8, block_len);
        @memset(data, @truncate(i));
        var ref = try cache.putRunTableBlock("ingest", 1, 1, i * block_len, block_len, data);
        ref.release();
    }
    const start = cache.currentBytes();
    try std.testing.expect(start > limit);
    manager.post_ingest_reclaim = true;
    manager.foreground_write_quiet_until_ns.store(1, .release);
    manager.beginForegroundQuery();
    defer manager.finishForegroundQuery();
    manager.post_ingest_read_trim = false;
    try std.testing.expectEqual(0, manager.trimAfterIngest());
    try std.testing.expectEqual(0, manager.trimDuringQueries());
    try std.testing.expectEqual(start, cache.currentBytes());
    manager.post_ingest_read_trim = true;
    var total: u64 = 0;
    for (0..12) |tick| {
        for (blocks - 32..blocks) |i| {
            var hot = cache.retainRunTableBlock("ingest", 1, 1, i * block_len, block_len).?;
            defer hot.release();
            try std.testing.expectEqual(@as(u8, @truncate(i)), hot.runTableBlock()[0]);
        }
        const freed = manager.trimDuringQueriesForTest(tick);
        try std.testing.expect(freed <= 2 * mib + block_len + 1024);
        total += freed;
        try std.testing.expectEqual(start - total, manager.sliceStats(.lsm_block_table_cache).used_bytes);
    }
    try std.testing.expectEqual(start - total, cache.currentBytes());
    try std.testing.expectEqual(total, manager.snapshot().read_trim_bytes);
    try std.testing.expect(cache.currentBytes() <= limit);
    try std.testing.expect(cache.currentBytes() > limit - block_len - 1024);
}

test "post-ingest trim leaves live, re-touched and newly inserted blocks alone" {
    const alloc = std.testing.allocator;
    var cache = Cache.init(alloc, 1024 * 1024);
    defer cache.deinit();
    var pinned = try cache.putRunTableBlock("a", 1, 1, 0, 4, try alloc.dupe(u8, "live"));
    defer pinned.release();
    for (1..6) |offset| {
        var block = try cache.putRunTableBlock("a", 1, 1, offset, 4, try alloc.dupe(u8, "cold"));
        block.release();
    }
    // Snapshot the cache clock. Even a failed owner turn cannot move
    // the fence past data read between this turn and the next one.
    for (cache.shards) |*part| try std.testing.expect(part.mutex.tryLock());
    const blocked = Cache.trimDuringReads(&cache, 1024, .{ .id = 1 });
    for (cache.shards) |*part| part.mutex.unlock();
    try std.testing.expectEqual(0, blocked);
    var hot = cache.retainRunTableBlock("a", 1, 1, 2, 4).?;
    hot.release();
    var fresh = try cache.putRunTableBlock("a", 1, 1, 6, 4, try alloc.dupe(u8, "late"));
    fresh.release();
    // An interleaved pressure pass cannot advance the post-ingest cutoff.
    for (cache.shards) |*part| try std.testing.expect(part.mutex.tryLock());
    const pressure = Cache.trimDuringReads(&cache, 1024, .{ .kind = .pressure, .id = 2 });
    for (cache.shards) |*part| part.mutex.unlock();
    try std.testing.expectEqual(0, pressure);
    var freed: usize = 0;
    for (0..8) |_| freed += @intCast(Cache.trimDuringReads(&cache, 1024, .{ .id = 1 }));
    try std.testing.expect(freed > 0);
    try std.testing.expectEqual(3, cache.entryCount());
    try std.testing.expectEqualStrings("live", pinned.runTableBlock());
    var retained = cache.retainRunTableBlock("a", 1, 1, 2, 4).?;
    retained.release();
    var newer = cache.retainRunTableBlock("a", 1, 1, 6, 4).?;
    newer.release();
    try std.testing.expect(Cache.trimDuringReads(&cache, 1024, .{ .id = 2 }) > 0);
}

test "post-ingest trim resumes past raw tables without rotating the LRU" {
    const alloc = std.testing.allocator;
    var cache = Cache.init(alloc, 1024 * 1024);
    defer cache.deinit();
    const shard = &cache.shards[0];
    var run: u64 = 0;
    for (0..Cache.idle_scan_limit + 1) |_| {
        run += 1;
        while (cache.shardFor("raw", run, 1, .run_table_raw) != shard) run += 1;
        var raw = try cache.putRunTableRaw("raw", run, 1, try alloc.dupe(u8, "raw"));
        raw.release();
    }
    const oldest = shard.lru_heads[0].?;
    for ([_][]const u8{ "gone", "hot", "cold", "other" }) |path| {
        var offset: u64 = 0;
        while (cache.shardForBlock(path, 1, 1, .run_table_block, offset, 4) != shard) offset += 4;
        var handle = try cache.putRunTableBlock(path, 1, 1, offset, 4, try alloc.dupe(u8, "data"));
        handle.release();
    }
    // Keep the data blocks outside the recent-access allowance.
    for (0..8) |_| {
        var newest = cache.retainRunTableRaw("raw", run, 1).?;
        newest.release();
    }
    const pass: ReadTrimPass = .{ .id = 1 };
    try std.testing.expectEqual(0, Cache.trimDuringReads(&cache, 1, pass));
    cache.invalidatePath("gone");
    const touched = shard.path_heads.get("hot").?;
    var hot = cache.retainRunTableBlock("hot", 1, 1, touched.block_offset, 4).?;
    hot.release();
    try std.testing.expect(Cache.trimDuringReads(&cache, 1, pass) != 0);
    try std.testing.expect(Cache.trimDuringReads(&cache, 1, pass) != 0);
    try std.testing.expectEqual(oldest, shard.lru_heads[0].?);
    try std.testing.expectEqual(touched, shard.path_heads.get("hot").?);
    try std.testing.expectEqual(Cache.idle_scan_limit + 2, cache.entryCount());
    // Removing the saved predecessor between callbacks must not leave
    // a borrowed pointer into the retired path.
    cache.invalidatePath("raw");
    try std.testing.expect(shard.read_cursors[0].after == null);
    try std.testing.expectEqual(0, Cache.trimDuringReads(&cache, 1, pass));
    try std.testing.expectEqual(1, cache.entryCount());
}

test "shared LSM resource reclaimer drops both locks before idle frees" {
    var probe: @import("../test_allocator.zig").FreeLockProbe = .{ .backing = std.testing.allocator };
    const alloc = probe.allocator();
    var manager = resource_manager_mod.ResourceManager.init(.{ .memory_budget = .{ .soft_limit_bytes = 1 } });
    defer manager.deinit(alloc);
    manager.post_ingest_reclaim = true;
    var cache = Cache.init(alloc, 1024 * 1024);
    defer cache.deinit();
    cache.attachResourceManager(&manager);
    var pinned = try cache.putRunTableBlock("path", 1, 1, 0, 4, try alloc.dupe(u8, "live"));
    defer pinned.release();
    const pinned_bytes = cache.currentBytes();
    const shard = cache.shardForKey(pinned.entry.key());
    var offset: u64 = 4;
    while (cache.shardForBlock("path", 1, 1, .run_table_block, offset, 4) != shard) offset += 4;
    for ([_]*std.atomic.Mutex{ &shard.mutex, &cache.resource_accounting_mutex }, 1..) |mutex, epoch| {
        var neighbor = try cache.putRunTableBlock("path", 1, 1, offset, 4, try alloc.dupe(u8, "cold"));
        neighbor.release();
        const before = cache.resource_accounted_bytes;
        probe.mutex = mutex;
        probe.charge = &cache.resource_accounted_bytes;
        try std.testing.expectEqual(before - pinned_bytes, manager.trimAfterIdleForTest(epoch));
        try probe.expectUnlocked();
        try std.testing.expectEqual(before, probe.charge_at_free);
        try std.testing.expectEqual(pinned_bytes, manager.sliceStats(.lsm_block_table_cache).used_bytes);
        try std.testing.expectEqual(pinned.entry, shard.path_heads.get("path").?);
        try std.testing.expectEqualStrings("live", pinned.runTableBlock());
    }
}

test "shared LSM resource reclaimer advances past a bounded sample of pinned entries" {
    const alloc = std.testing.allocator;
    var cache = Cache.init(alloc, 1024 * 1024);
    defer cache.deinit();
    var pinned: [Cache.idle_scan_limit]Handle = undefined;
    var live: usize = 0;
    defer for (pinned[0..live]) |*handle| handle.release();
    var offset: u64 = 0;
    for (0..pinned.len + 1) |i| {
        while (cache.shardForBlock("path", 1, 1, .run_table_block, offset, 4) != &cache.shards[0]) offset += 4;
        var handle = try cache.putRunTableBlock("path", 1, 1, offset, 4, try alloc.dupe(u8, "data"));
        offset += 4;
        if (i == pinned.len) {
            handle.release();
        } else {
            pinned[i] = handle;
            live += 1;
        }
    }
    try std.testing.expectEqual(0, Cache.trimIdleEntries(&cache, 1));
    try std.testing.expect(Cache.trimIdleEntries(&cache, 1) > 0);
    try std.testing.expectEqual(pinned.len, cache.entryCount());
    for (&pinned) |*handle| try std.testing.expectEqualStrings("data", handle.runTableBlock());
}

test "shared LSM resource reclaimer never waits for active accounting" {
    const allocator = std.testing.allocator;
    var resource_manager = resource_manager_mod.ResourceManager.init(.{});
    defer resource_manager.deinit(std.testing.allocator);
    var cache = Cache.init(allocator, 1024 * 1024);
    cache.attachResourceManager(&resource_manager);
    defer cache.deinit();

    var state: State = .{};
    try state.upsert(allocator, .{ .name = "ns" }, "key", "value", false);
    var inserted = try cache.putRunState("run-nonblocking-reclaim", 1, 1, state);
    inserted.release();
    const bytes: u64 = @intCast(cache.currentBytes());
    try std.testing.expect(bytes > 0);

    try std.testing.expect(cache.resource_accounting_mutex.tryLock());
    {
        defer cache.resource_accounting_mutex.unlock();
        try std.testing.expectEqual(@as(u64, 0), Cache.reclaimForResourceManager(&cache, bytes));
        try std.testing.expectEqual(0, Cache.trimIdleEntries(&cache, bytes));
    }

    try std.testing.expectEqual(bytes, Cache.reclaimForResourceManager(&cache, bytes));
    try std.testing.expectEqual(@as(u64, 0), resource_manager.sliceStats(.lsm_block_table_cache).used_bytes);
}

test "cache shrinks against resource manager pressure target" {
    const allocator = std.testing.allocator;
    var budgets = resource_manager_mod.Options.defaultBudgets();
    budgets[@backingInt(resource_manager_mod.Slice.lsm_block_table_cache)] = .{
        .soft_limit_bytes = 1,
        .hard_limit_bytes = 1024 * 1024,
    };
    var resource_manager = resource_manager_mod.ResourceManager.init(.{ .budgets = budgets });

    var cache = Cache.init(allocator, 1024 * 1024);
    cache.attachResourceManager(&resource_manager);
    defer cache.deinit();

    var state: State = .{};
    try state.upsert(allocator, .{ .name = "ns" }, "key", "value", false);
    var inserted = try cache.putRunState("run-1", 1, 1, state);

    try std.testing.expect(cache.currentBytes() > 1);
    try std.testing.expectEqual(@as(usize, 1), cache.entryCount());

    inserted.release();
    try std.testing.expectEqual(@as(usize, 0), cache.entryCount());
    try std.testing.expectEqual(@as(usize, 0), cache.currentBytes());
}

test "cache invalidates path while pinned" {
    const allocator = std.testing.allocator;
    var cache = Cache.init(allocator, 1024 * 1024);
    defer cache.deinit();

    var state: State = .{};
    try state.upsert(allocator, .{ .name = "ns" }, "key", "value", false);
    var handle = try cache.putRunState("run-1", 1, 1, state);

    cache.invalidatePath("run-1");
    try std.testing.expect(cache.retainRunState("run-1", 1, 1) == null);
    try std.testing.expectEqual(@as(usize, 1), cache.entryCount());

    handle.release();
    try std.testing.expectEqual(@as(usize, 0), cache.entryCount());
}

test "cache invalidates path prefix while pinned" {
    const allocator = std.testing.allocator;
    var cache = Cache.init(allocator, 1024 * 1024);
    defer cache.deinit();

    var first_state: State = .{};
    try first_state.upsert(allocator, .{ .name = "ns" }, "key-a", "value-a", false);
    var first = try cache.putRunState("/tmp/group-1/table-db/runs/1.tbl", 1, 1, first_state);

    var second_state: State = .{};
    try second_state.upsert(allocator, .{ .name = "ns" }, "key-b", "value-b", false);
    var second = try cache.putRunState("/tmp/group-1/table-db/runs/2.tbl", 2, 1, second_state);

    cache.invalidatePrefix("/tmp/group-1/table-db");
    try std.testing.expect(cache.retainRunState("/tmp/group-1/table-db/runs/1.tbl", 1, 1) == null);
    try std.testing.expect(cache.retainRunState("/tmp/group-1/table-db/runs/2.tbl", 2, 1) == null);
    try std.testing.expectEqual(@as(usize, 2), cache.entryCount());

    first.release();
    second.release();
    try std.testing.expectEqual(@as(usize, 0), cache.entryCount());
}

test "cache distinguishes reused paths by run id" {
    const allocator = std.testing.allocator;
    var cache = Cache.init(allocator, 1024 * 1024);
    defer cache.deinit();

    var first_state: State = .{};
    try first_state.upsert(allocator, .{ .name = "ns" }, "key", "first", false);
    var first = try cache.putRunState("same-path", 1, 1, first_state);
    defer first.release();

    var second_state: State = .{};
    try second_state.upsert(allocator, .{ .name = "ns" }, "key", "second", false);
    var second = try cache.putRunState("same-path", 2, 2, second_state);
    defer second.release();

    var retained_first = cache.retainRunState("same-path", 1, 1) orelse return error.ExpectedCacheHit;
    defer retained_first.release();
    try std.testing.expectEqualStrings("first", try retained_first.runState().get(.{ .name = "ns" }, "key"));

    var retained_second = cache.retainRunState("same-path", 2, 2) orelse return error.ExpectedCacheHit;
    defer retained_second.release();
    try std.testing.expectEqualStrings("second", try retained_second.runState().get(.{ .name = "ns" }, "key"));
}

test "cache invalidates ownership move prefix without reviving pinned generations" {
    const allocator = std.testing.allocator;
    var cache = Cache.init(allocator, 1024 * 1024);
    defer cache.deinit();

    var old_state: State = .{};
    try old_state.upsert(allocator, .{ .name = "ns" }, "doc", "old-owner", false);
    var old_handle = try cache.putRunState("/tmp/group-9/table-1/range-91/run.tbl", 91, 7, old_state);

    var new_state: State = .{};
    try new_state.upsert(allocator, .{ .name = "ns" }, "doc", "new-owner", false);
    var new_handle = try cache.putRunState("/tmp/group-10/table-1/range-92/run.tbl", 92, 8, new_state);
    defer new_handle.release();

    cache.invalidatePrefix("/tmp/group-9/table-1");
    try std.testing.expect(cache.retainRunState("/tmp/group-9/table-1/range-91/run.tbl", 91, 7) == null);
    try std.testing.expect(cache.retainRunState("/tmp/group-9/table-1/range-91/run.tbl", 91, 8) == null);

    var retained_new = cache.retainRunState("/tmp/group-10/table-1/range-92/run.tbl", 92, 8) orelse return error.ExpectedCacheHit;
    defer retained_new.release();
    try std.testing.expectEqualStrings("new-owner", try retained_new.runState().get(.{ .name = "ns" }, "doc"));

    try std.testing.expectEqual(@as(usize, 2), cache.entryCount());
    old_handle.release();
    try std.testing.expectEqual(@as(usize, 1), cache.entryCount());
}

test "cache pending load allocation failure leaves no published entry" {
    const Fixture = struct {
        fn run(a: Allocator) !void {
            var cache = try Cache.initFallible(a, 1024);
            defer cache.deinit();
            cache.beginLoad("run-1", 1, 1, .run_table_index) catch |err| {
                try std.testing.expectEqual(@as(usize, 0), cache.pendingLoadCountForTests());
                return err;
            };
            cache.finishLoad("run-1", 1, 1, .run_table_index);
            try std.testing.expectEqual(@as(usize, 0), cache.pendingLoadCountForTests());
        }
    };
    try std.testing.checkAllAllocationFailures(std.testing.allocator, Fixture.run, .{});
}

test "lsm cache hot prefix promotion elects one concurrent owner and bounds expansion" {
    if (@import("builtin").single_threaded) return error.SkipZigTest;
    const a = std.testing.allocator;
    var cache = Cache.init(a, 1024 * 1024);
    defer cache.deinit();
    var handle = try cache.putRunTablePhysicalBlock("promotion", 1, 1, 0, 1, try a.dupe(u8, "x"));
    defer handle.release();
    try std.testing.expect(!handle.claimPointBlockPromotion(64 * 1024 + 1));
    cache.max_bytes = 1024;
    try std.testing.expect(!handle.claimPointBlockPromotion(4096));
    cache.max_bytes = 1024 * 1024;
    const Worker = struct {
        handle: *const Handle,
        winners: *std.atomic.Value(usize),
        fn run(self: @This()) void {
            for (0..64) |_| if (self.handle.claimPointBlockPromotion(4096)) {
                _ = self.winners.fetchAdd(1, .monotonic);
            };
        }
    };
    var winners = std.atomic.Value(usize).init(0);
    var threads: [4]std.Thread = undefined;
    var spawned: usize = 0;
    defer for (threads[0..spawned]) |thread| thread.join();
    for (&threads) |*thread| {
        thread.* = try std.Thread.spawn(.{}, Worker.run, .{Worker{ .handle = &handle, .winners = &winners }});
        spawned += 1;
    }
    for (threads[0..spawned]) |thread| thread.join();
    spawned = 0;
    try std.testing.expectEqual(@as(usize, 1), winners.load(.monotonic));
    try std.testing.expect(!handle.claimPointBlockPromotion(4096));
    handle.finishPointBlockPromotion();
    for (0..255) |_| try std.testing.expect(!handle.claimPointBlockPromotion(4096));
    try std.testing.expect(handle.claimPointBlockPromotion(4096));
    handle.finishPointBlockPromotion();
    var transient = try cache.putTransientRunTablePhysicalBlock("transient", 2, 1, 0, 1, try a.dupe(u8, "x"));
    defer transient.release();
    for (0..16) |_| try std.testing.expect(!transient.claimPointBlockPromotion(4096));
}

test "lsm cache optional load gate skips busy owners and mutexes" {
    const a = std.testing.allocator;
    var cache = try Cache.initFallible(a, 1024 * 1024);
    defer cache.deinit();
    try std.testing.expect(try cache.tryBeginLoadWithBlock("optional", 1, 1, .run_table_block, 10, 20));
    try std.testing.expect(!try cache.tryBeginLoadWithBlock("optional", 1, 1, .run_table_block, 10, 20));
    cache.finishLoadWithBlock("optional", 1, 1, .run_table_block, 10, 20);
    const shard = cache.shardForKey(makeKey("optional", 1, 1, .run_table_block, 10, 20));
    shard.pending_sync.lock();
    const busy = cache.tryBeginLoadWithBlock("optional", 1, 1, .run_table_block, 10, 20);
    shard.pending_sync.unlock();
    try std.testing.expect(!try busy);
    try std.testing.expectEqual(@as(u64, 0), cache.snapshotStats().run_table_block.waits);
    const Fixture = struct {
        fn run(alloc: Allocator) !void {
            var c = try Cache.initFallible(alloc, 1024 * 1024);
            defer c.deinit();
            const started = c.tryBeginLoadWithBlock("optional", 1, 1, .run_table_block, 10, 20) catch |err| {
                for (c.shards) |*part| try std.testing.expectEqual(@as(usize, 0), part.pending_loads.count());
                return err;
            };
            try std.testing.expect(started);
            c.finishLoadWithBlock("optional", 1, 1, .run_table_block, 10, 20);
        }
    };
    try std.testing.checkAllAllocationFailures(a, Fixture.run, .{});
}

test "lsm cache construction handoff cleans duplicate winners and allocation failures" {
    const a = std.testing.allocator;
    const Fixture = struct {
        fn run(alloc: Allocator) !void {
            var manager = resource_manager_mod.ResourceManager.init(.{ .identity_allocator = std.testing.allocator });
            defer manager.deinit(std.testing.allocator);
            defer std.debug.assert(manager.snapshot().memory.used_bytes == 0 and manager.snapshot().memory.accounting_errors == 0);
            var cache = try Cache.initFallible(alloc, 1024 * 1024);
            defer cache.deinit();
            cache.attachResourceManager(&manager);
            for (0..2) |_| {
                var credit = try manager.reserveWithoutReclaim(.lsm_read_working_set, 1024);
                defer credit.release();
                const bytes = try alloc.alloc(u8, 1024);
                @memset(bytes, 17);
                var handle = try cache.putRunTableBlockWithCredit("handoff", 1, 0, 0, 1024, bytes, &credit);
                defer handle.release();
                try std.testing.expect(handle.isRetained());
                try std.testing.expectEqual(@as(u64, 0), credit.bytes);
                try std.testing.expectEqual(@as(u8, 17), handle.runTableBlock()[0]);
                try std.testing.expectEqual(@as(u64, @intCast(cache.currentBytes())), manager.sliceStats(.lsm_block_table_cache).used_bytes);
            }
            try std.testing.expectEqual(@as(u64, 0), manager.sliceStats(.lsm_read_working_set).used_bytes);
        }
    };
    try std.testing.checkAllAllocationFailures(a, Fixture.run, .{});
}

test "lifetime pressure cache slabs preserve pinned blocks across invalidation and trimming" {
    const a = std.testing.allocator;
    var slabs: resource_manager_mod.OwnerSlabs = .{ .pages = std.heap.page_allocator, .fallback = a };
    defer slabs.deinit();
    {
        var manager = resource_manager_mod.ResourceManager.init(.{ .identity_allocator = a });
        defer manager.deinit(a);
        var cache = try Cache.initFallible(slabs.allocator(), 16 * 1024 * 1024);
        defer cache.deinit();
        cache.attachResourceManager(&manager);
        // Cross the small-object threshold. Pins must remain valid even
        // after the run is retired and idle slabs have been returned.
        for ([_]u32{ 4096, 65536 }) |len| {
            const bytes = try cache.valueAllocator().alloc(u8, len);
            @memset(bytes, 37);
            var writer = try cache.putRunTablePhysicalBlock("run", 1, 1, 0, len, bytes);
            defer writer.release();
            try std.testing.expect(writer.isRetained());
            var reader = cache.retainRunTablePhysicalBlock("run", 1, 1, 0, len).?;
            defer reader.release();
            cache.invalidatePath("run");
            try std.testing.expect(cache.retainRunTablePhysicalBlock("run", 1, 1, 0, len) == null);
            slabs.releaseSpares();
            try std.testing.expect(slabs.committed.load(.acquire) > 0);
            try std.testing.expectEqual(@as(u8, 37), reader.runTablePhysicalBlock()[len - 1]);
            try std.testing.expect(manager.sliceStats(.lsm_block_table_cache).used_bytes >= len);
        }
        try std.testing.expectEqual(0, manager.sliceStats(.lsm_block_table_cache).used_bytes);
    }
    slabs.releaseSpares();
    try std.testing.expectEqual(0, slabs.committed.load(.acquire));
}

test "lifetime pressure ingest guard protects demand blocks and admits repeated scan reads" {
    const a = std.testing.allocator;
    var manager = resource_manager_mod.ResourceManager.init(.{});
    defer manager.deinit(a);
    var cache = Cache.init(a, 1024 * 1024);
    cache.attachResourceManager(&manager);
    defer cache.deinit();
    manager.lifetimes.ingest_cache_guard = true;
    manager.lifetimes.adaptive_blocks = false;
    const Probe = resource_manager_mod.LinkedAllocationProbe;
    const scan = Probe.enter(.dense_replay);
    defer scan.leave();
    var seed = try cache.putRunTablePhysicalBlock("a", 1, 1, 0, 524288, try a.alloc(u8, 524288));
    defer seed.release();
    try std.testing.expect(seed.cache == &cache);
    {
        const read = Probe.enter(.lsm_read);
        defer read.leave();
        var first = try cache.putRunTablePhysicalBlock("b", 2, 1, 0, 1, try a.dupe(u8, "x"));
        defer first.release();
        try std.testing.expect(first.cache == null);
        var reused = try cache.putRunTablePhysicalBlock("b", 2, 1, 0, 1, try a.dupe(u8, "x"));
        defer reused.release();
        try std.testing.expect(reused.cache == &cache);
        var next = try cache.putRunTablePhysicalBlock("b", 2, 2, 0, 1, try a.dupe(u8, "y"));
        defer next.release();
        try std.testing.expect(next.cache == null);
    }
    const demand = Probe.enter(.query);
    defer demand.leave();
    var fresh = try cache.putRunTablePhysicalBlock("c", 3, 1, 0, 1, try a.dupe(u8, "z"));
    defer fresh.release();
    try std.testing.expect(fresh.cache == &cache);
}

test "lifetime pressure count scan restores demand admission after an error" {
    const Probe = resource_manager_mod.LinkedAllocationProbe;
    const a = std.testing.allocator;
    var manager = resource_manager_mod.ResourceManager.init(.{});
    defer manager.deinit(a);
    manager.lifetimes.ingest_cache_guard = true;
    manager.lifetimes.adaptive_blocks = false;
    var cache = Cache.init(a, 4096);
    cache.attachResourceManager(&manager);
    defer cache.deinit();
    const query = Probe.enter(.query);
    defer query.leave();
    var hot = try cache.putRunTablePhysicalBlock("hot", 1, 1, 0, 2048, try a.alloc(u8, 2048));
    defer hot.release();
    const Sweep = struct {
        fn run(c: *Cache) !void {
            const scan = Probe.enterKeySweep();
            defer scan.leave();
            try std.testing.expect(Probe.current == .query and !Probe.one_pass);
            const read = Probe.enter(.lsm_read);
            defer read.leave();
            var existing = c.retainRunTablePhysicalBlock("hot", 1, 1, 0, 2048) orelse return error.MissingBlock;
            defer existing.release();
            for (0..2) |_| {
                var cold = try c.putRunTablePhysicalBlock("cold", 1, 1, 0, 1, try std.testing.allocator.dupe(u8, "x"));
                defer cold.release();
                try std.testing.expect(cold.cache == null);
            }
            {
                const nested = Probe.enter(.query);
                defer nested.leave();
                try std.testing.expect(!Probe.key_sweep);
            }
            try std.testing.expect(Probe.key_sweep);
            return error.Interrupted;
        }
    };
    try std.testing.expectError(error.Interrupted, Sweep.run(&cache));
    try std.testing.expect(!Probe.key_sweep and !Probe.one_pass and Probe.current == .query);
    var demand = try cache.putRunTablePhysicalBlock("new", 1, 1, 0, 1, try a.dupe(u8, "y"));
    defer demand.release();
    try std.testing.expect(demand.cache == &cache);
}

test "lifetime pressure transient scan leaves room for reused demand data and keeps hits" {
    const a = std.testing.allocator;
    var manager = resource_manager_mod.ResourceManager.init(.{});
    defer manager.deinit(a);
    var cache = Cache.init(a, 1024 * 1024);
    cache.attachResourceManager(&manager);
    defer cache.deinit();
    const ledger = &manager.lifetimes;
    ledger.adaptive_blocks = true;
    ledger.admission_level.store(4, .monotonic);
    const Probe = resource_manager_mod.LinkedAllocationProbe;
    for (0..2) |_| {
        const background = Probe.enter(.checkpoint);
        defer background.leave();
        const nested = Probe.enter(.lsm_read);
        defer nested.leave();
        var transient = try cache.putRunTablePhysicalBlock("a", 1, 1, 0, 1, try a.dupe(u8, "x"));
        defer transient.release();
        try std.testing.expect(transient.cache == null);
    }
    try std.testing.expectEqual(0, cache.currentBytes());
    var first = try cache.putRunTablePhysicalBlock("a", 1, 1, 0, 1, try a.dupe(u8, "x"));
    first.release();
    try std.testing.expectEqual(0, cache.currentBytes());
    var hot = try cache.putRunTablePhysicalBlock("a", 1, 1, 0, 1, try a.dupe(u8, "x"));
    defer hot.release();
    try std.testing.expect(hot.cache == &cache and cache.currentBytes() > 0);
    const scan = Probe.enter(.dense_replay);
    defer scan.leave();
    var same = try cache.putRunTablePhysicalBlock("a", 1, 1, 0, 1, try a.dupe(u8, "x"));
    defer same.release();
    try std.testing.expect(same.entry == hot.entry);
    var different = try cache.putRunTablePhysicalBlock("a", 1, 2, 0, 1, try a.dupe(u8, "y"));
    defer different.release();
    try std.testing.expect(different.cache == null);
    ledger.admission_level.store(0, .monotonic);
    var normal = try cache.putRunTablePhysicalBlock("a", 1, 2, 0, 1, try a.dupe(u8, "y"));
    defer normal.release();
    try std.testing.expect(normal.cache != null);
}
