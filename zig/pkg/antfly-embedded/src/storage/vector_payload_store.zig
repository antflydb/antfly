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

//! Exact source payload ownership independent of ANN index lifetime.
//! Immutable identities include the complete logical artifact key and envelope.
//! Primary commit, not preparation in this store, selects visible artifacts.
const std = @import("std");
const stable_sort = @import("../common/stable_sort.zig");
const record_reader = @import("antfly-json").records;
const payload = @import("artifact_payload.zig");
const native = @import("vector_block_store.zig");
const source_control = @import("source_vector_control.zig");
const SourceControl = source_control.Buffer;
const CancellationToken = @import("antfly_cancellation").CancellationToken;
const lsm = @import("lsm_backend/mod.zig");
const codec = @import("db/enrichment/artifact_codec.zig");
const erased = @import("backend_erased.zig");
const vector_block = @import("antfly_vectorindex").vector_block;
const Allocator = std.mem.Allocator;
const resources = @import("resource_manager.zig");
const time = @import("antfly_platform").time;
const LiveSet = @import("source_vector_live_set.zig").LiveSet;
const generation_publication = @import("generation_publication.zig");

// Metadata grows with records that actually need appending. Keep superseded
// buffers out of the payload decode arena and preserve cross-session deduplication.
const PreparationMetadata = struct {
    alloc: Allocator,
    records: std.ArrayListUnmanaged(native.BatchRecord) = .empty,
    seen: std.AutoHashMapUnmanaged(payload.Digest, void) = .empty,

    fn deinit(self: *@This()) void {
        self.records.deinit(self.alloc);
        self.seen.deinit(self.alloc);
    }

    fn claim(self: *@This(), digest: payload.Digest) !bool {
        // getOrPut grows before probing when the map is full. Check existing
        // keys at that boundary so duplicates never trigger a needless grow.
        const limit = @as(u64, self.seen.capacity()) * std.hash_map.default_max_load_percentage / 100;
        if (self.seen.count() >= limit and self.seen.contains(digest)) return false;
        return !(try self.seen.getOrPut(self.alloc, digest)).found_existing;
    }

    fn append(self: *@This(), digest: payload.Digest, record: native.BatchRecord) !bool {
        if (!try self.claim(digest)) return false;
        errdefer _ = self.seen.remove(digest);
        try self.records.append(self.alloc, record);
        return true;
    }
};

pub const Stats = payload.Stats;

// Filled only by the deterministic interleaving test below.
const MarkInterleaving = if (@import("builtin").is_test) struct {
    var entered: std.atomic.Value(bool) = .init(false);
    var resume_scan: std.atomic.Value(bool) = .init(false);
    var cancel_entered: std.atomic.Value(bool) = .init(false);
    var cancel_done: std.atomic.Value(bool) = .init(false);
    var scan_error: ?anyerror = null;

    fn pause(_: *Store) void {
        entered.store(true, .release);
        while (!resume_scan.load(.acquire)) @import("antfly_platform").time.yieldNow();
    }
    fn scan(source: *Store) void {
        source.advanceMarkingSnapshot() catch |err| {
            scan_error = err;
        };
    }
    fn cancel(source: *Store) void {
        cancel_entered.store(true, .release);
        source.cancelMarking();
        cancel_done.store(true, .release);
    }
    fn awaitFlag(flag: *std.atomic.Value(bool)) !void {
        const start = time.monotonicNs();
        while (!flag.load(.acquire)) {
            if (time.monotonicNs() -| start > 10 * std.time.ns_per_s) return error.InterleavingTimedOut;
            @import("antfly_platform").time.yieldNow();
        }
    }
} else void;

pub const SegmentSizing = struct {
    /// Zero preserves the fixed-shard control for same-binary experiments.
    target_bytes: u64 = 0,
    min_shards: u32 = 16,
    max_shards: u32 = 1024,

    fn fromEnvironment() !SegmentSizing {
        const raw = if (@import("builtin").link_libc) std.c.getenv("ANTFLY_SOURCE_VECTOR_TARGET_SEGMENT_BYTES") else null;
        const text = if (raw) |value| std.mem.span(value) else return .{};
        const target = std.fmt.parseInt(u64, text, 10) catch return error.InvalidArgument;
        if (target != 0 and target < 1024 * 1024) return error.InvalidArgument;
        return .{ .target_bytes = target };
    }

    fn shardCount(self: SegmentSizing, bytes: u64, current: u32) u32 {
        if (self.target_bytes == 0) return current;
        var count = self.min_shards;
        while (count < self.max_shards and bytes / count > self.target_bytes) count *= 2;
        return count;
    }
};

// Source writes may hold this lock through a WAL sync. Park contending host
// threads so the I/O owner and foreground requests can use the available CPUs.
const SourceMutex = struct {
    const freestanding = @import("builtin").os.tag == .freestanding;
    state: if (freestanding) std.atomic.Mutex else std.Io.Mutex = if (freestanding) .unlocked else .init,

    pub fn tryLock(self: *@This()) bool {
        return self.state.tryLock();
    }

    fn lock(self: *@This()) void {
        if (comptime freestanding) {
            while (!self.tryLock()) std.atomic.spinLoopHint();
        } else self.state.lockUncancelable(std.Io.Threaded.global_single_threaded.io());
    }

    pub fn unlock(self: *@This()) void {
        if (comptime freestanding) self.state.unlock() else self.state.unlock(std.Io.Threaded.global_single_threaded.io());
    }
};

pub const Store = struct {
    pub const CheckpointWake = struct {
        ptr: *anyopaque,
        notify: *const fn (*anyopaque) void,
    };

    /// Candidate references are protected by the durable migration job until
    /// all primary rows and their final reference coverage have been verified.
    migration_retention: std.atomic.Value(bool) = .init(false),
    migration_disk_reserve: @import("antfly_platform").atomic.Value(u64) = .init(0),
    migration_temporary_limit: @import("antfly_platform").atomic.Value(u64) = .init(0),

    alloc: Allocator,
    mutex: SourceMutex = .{},
    publication_mutex: std.atomic.Mutex = .unlocked,
    published: ?*ReadView = null,
    published_poisoned: bool = false,
    consolidation_requested: std.atomic.Value(bool) = .init(false),
    checkpoint_running: bool = false,
    checkpoint_trace_id: u64 = 0,
    unlocked_checkpoint: bool = false,
    background_checkpoint: bool = false,
    checkpoint_wake: ?CheckpointWake = null,
    checkpoint_publishing: bool = false,
    checkpoint_write_waiters: std.atomic.Value(usize) = .init(0),
    checkpoint_epoch: std.atomic.Value(u32) = .init(0),
    checkpoint_test_hook: if (@import("builtin").is_test) ?*const fn (*Store, CheckpointPhase) anyerror!void else void = if (@import("builtin").is_test) null else {},
    active_sessions: @import("antfly_platform").atomic.Value(u64) = .init(0),
    session_start_epoch: @import("antfly_platform").atomic.Value(u64) = .init(0),
    read_stats: ReadStats = .{},
    outer_db_batch_lock_wait_ns: @import("antfly_platform").atomic.Value(u64) = .init(0),
    opened: native.Opened,
    stats: Stats = .{},
    read_only: bool,
    poisoned: bool = false,
    budget: ?*resources.BudgetedAllocator = null,
    wal_admission_bytes: u64 = 64 * 1024 * 1024,
    ann_reference_root: ?[]u8 = null,
    ann_owner: ?lsm.WalProtection = null,
    ann_scopes: ?[]u64 = null,
    location_cache: ?*native.ReferenceLocationCache = null,
    segment_sizing: SegmentSizing = .{},
    collection: ?*Collection = null,
    retiring: ?*Collection = null,
    detached_collection: bool = false,
    collection_reader_test_hook: if (@import("builtin").is_test) ?*const fn (*Store) anyerror!void else void = if (@import("builtin").is_test) null else {},
    marking: ?*Marking = null,
    background_gc: bool = false,
    mark_step_rows: usize = 0,
    mark_step_ns: u64 = 0,
    mark_outside_lock: bool = false,
    scan_duty_percent: u8 = 0,
    last_scan_ns: u64 = 0,
    last_copy_ns: u64 = 0,
    rescue_reappends: bool = false,
    shared_catalog: bool = false,
    source_base_filter: bool = false,
    independent_scan: bool = false,
    incremental_inventory: bool = false,
    delta_inventory: bool = false,
    debt_scheduling: bool = false,
    bitmap_marking: bool = false,
    bitmap_locator: bool = false,
    incremental_planning: bool = false,
    sparse_gc_copy_bytes: u64 = 0,
    inventory_min_payloads: u64 = 0,
    inventory_requested: bool = false,
    last_mark_completed_ns: u64 = 0,
    next_authority_check_ns: u64 = 0,
    cost_based_gc: bool = false,
    garbage_since_ns: u64 = 0,
    garbage_deadline_seconds: ?u64 = null,
    capacity_observation: ?resources.CapacityObservation = null,
    background_admission_deferred_ns: ?u64 = null,
    garbage_max_age_ns: u64 = 5 * std.time.ns_per_min,
    obsolete_debt: u64 = 0,
    inventory: Inventory = .{},
    // Test-only pause/clock injection exercises an actual in-flight scan.
    mark_test_hook: if (@import("builtin").is_test) ?*const fn (*Store) void else void = if (@import("builtin").is_test) null else {},
    mark_snapshot_test_hook: if (@import("builtin").is_test) ?struct { ctx: *anyopaque, call: *const fn (*anyopaque) anyerror!void } else void = if (@import("builtin").is_test) null else {},
    coalesce_directory: bool = false,
    receipt: ?CheckpointReceipt = null,
    checkpoint_receipts: bool = false,
    snapshot_reads: bool = false,
    positional_batch_reads: bool = false,
    append_only: bool = false,
    selective_gc: bool = false,
    group_commit: bool = false,
    preparation_alloc: Allocator = undefined,
    preparation_manager: ?*resources.ResourceManager = null,
    capacity_source: ?resources.CapacitySource = null,
    prepare_queue_mutex: std.atomic.Mutex = .unlocked,
    prepare_head: ?*PrepareRequest = null,
    prepare_tail: ?*PrepareRequest = null,
    prepare_running: bool = false,
    prepare_requests: @import("antfly_platform").atomic.Value(u64) = .init(0),

    directory: ?*@import("source_location_directory.zig").Directory = null,

    pub const CheckpointPhase = enum { stage, validating, publication };

    fn waitCheckpointLocked(self: *Store) void {
        if (!self.checkpoint_running) return;
        _ = self.checkpoint_write_waiters.fetchAdd(1, .release);
        defer _ = self.checkpoint_write_waiters.fetchSub(1, .release);
        while (self.checkpoint_running) {
            const observed = self.checkpoint_epoch.load(.acquire);
            self.mutex.unlock();
            self.waitCheckpointChange(observed);
            self.lock();
        }
    }

    const CheckpointStage = struct {
        source: *Store,
        yield_to_writers: bool,
        maintenance_stop: ?*const std.atomic.Value(bool),

        fn cancelled(self: *const @This()) bool {
            if (self.maintenance_stop) |stop| {
                if (stop.load(.acquire)) return true;
                if (self.source.preparation_manager) |manager| if (manager.physical_maintenance_stopping.load(.acquire)) return true;
            }
            return self.yield_to_writers and self.source.checkpoint_write_waiters.load(.acquire) != 0;
        }

        fn beforeWork(ptr: *const anyopaque) bool {
            const self: *const @This() = @ptrCast(@alignCast(ptr));
            if (self.cancelled()) return true;
            // Staging runs outside SourceLock. Keep partial output and pace it
            // using the same bounded foreground yield as primary compaction.
            if (self.maintenance_stop != null) if (self.source.preparation_manager) |manager|
                manager.yieldOptionalMaintenanceForForegroundQuery();
            return self.cancelled();
        }
    };

    fn checkpointBlocksAppend(self: *const Store) bool {
        const suffix_limit = self.wal_admission_bytes + @max(16 * 1024, self.wal_admission_bytes / 4);
        return self.checkpoint_publishing or (self.checkpoint_running and self.opened.store.wal_committed_bytes >= suffix_limit);
    }

    fn waitWriteAdmissionLocked(self: *Store) void {
        var waiting = false;
        defer if (waiting) {
            if (@import("db/write_stall_trace.zig").currentBatch()) |id|
                std.log.info("antfly_stall_capacity batch={d} event=admitted epoch={d} at_ns={d}", .{ id, self.checkpoint_epoch.load(.acquire), time.monotonicNs() });
            _ = self.checkpoint_write_waiters.fetchSub(1, .release);
        };
        while (self.checkpointBlocksAppend()) {
            if (!waiting) {
                waiting = true;
                _ = self.checkpoint_write_waiters.fetchAdd(1, .release);
            }
            const observed = self.checkpoint_epoch.load(.acquire);
            if (@import("db/write_stall_trace.zig").currentBatch()) |id|
                std.log.info("antfly_stall_capacity batch={d} event=waiting checkpoint={d} reason={s} epoch={d} wal_bytes={d} generation={d} at_ns={d}", .{
                    id, self.checkpoint_trace_id, if (self.checkpoint_publishing) "publication" else "suffix_limit", observed, self.opened.store.wal_committed_bytes, self.opened.store.manifest.?.latest_generation, time.monotonicNs(),
                });
            self.mutex.unlock();
            self.waitCheckpointChange(observed);
            self.lock();
        }
    }

    fn waitCheckpointChange(self: *Store, observed: u32) void {
        if (comptime @import("builtin").os.tag == .freestanding) {
            std.atomic.spinLoopHint();
            return;
        }
        std.Io.Threaded.global_single_threaded.io().futexWaitUncancelable(u32, &self.checkpoint_epoch.raw, observed);
    }

    fn notifyCheckpointChange(self: *Store) void {
        const previous = self.checkpoint_epoch.fetchAdd(1, .release);
        if (self.checkpoint_trace_id != 0) std.log.info("antfly_stall_capacity_wake checkpoint={d} epoch={d} running={} wal_bytes={d} at_ns={d}", .{
            self.checkpoint_trace_id, previous, self.checkpoint_running, self.opened.store.wal_committed_bytes, time.monotonicNs(),
        });
        if (comptime @import("builtin").os.tag != .freestanding)
            std.Io.Threaded.global_single_threaded.io().futexWake(u32, &self.checkpoint_epoch.raw, std.math.maxInt(u32));
    }

    const ReadStats = struct {
        resolved_payloads: @import("antfly_platform").atomic.Value(u64) = .init(0),
        resolved_bytes: @import("antfly_platform").atomic.Value(u64) = .init(0),
        snapshot_read_ns: @import("antfly_platform").atomic.Value(u64) = .init(0),
        catalog_metadata_bytes_shared: @import("antfly_platform").atomic.Value(u64) = .init(0),
        catalog_metadata_bytes_copied: @import("antfly_platform").atomic.Value(u64) = .init(0),
    };

    // Sample only at quiescent boundaries in the isolated test process.
    // References include one owner per published (or prepared) view.
    pub const ViewProbe = struct {
        pub var views = std.atomic.Value(usize).init(0);
        pub var references = std.atomic.Value(usize).init(0);
        pub var retired = std.atomic.Value(usize).init(0);
    };

    const ReadView = struct {
        // Keep identical layouts across the test consumer and linked owner.
        retired: bool = false,
        refs: std.atomic.Value(usize) = .init(1),
        alloc: Allocator,
        opened: native.Opened,

        fn retain(self: *ReadView) *ReadView {
            if (@import("builtin").is_test) _ = ViewProbe.references.fetchAdd(1, .monotonic);
            _ = self.refs.fetchAdd(1, .monotonic);
            return self;
        }
        fn release(self: *ReadView) void {
            if (@import("builtin").is_test) _ = ViewProbe.references.fetchSub(1, .monotonic);
            if (self.refs.fetchSub(1, .acq_rel) != 1) return;
            if (@import("builtin").is_test) {
                _ = ViewProbe.views.fetchSub(1, .monotonic);
                if (self.retired) _ = ViewProbe.retired.fetchSub(1, .monotonic);
            }
            const alloc = self.alloc;
            self.opened.deinit();
            alloc.destroy(self);
        }
    };

    fn usesPublishedReads(self: *const Store) bool {
        return self.positional_batch_reads or self.snapshot_reads;
    }

    fn lockPublication(self: *Store) void {
        while (!self.publication_mutex.tryLock()) @import("antfly_platform").time.yieldNow();
    }

    // Allocate before durability. Publication itself cannot fail and never
    // destroys an old catalog while excluding readers.
    fn prepareReadPublication(self: *Store, next: *native.Opened) !?*ReadView {
        if (!self.usesPublishedReads()) return null;
        try self.prepareReadCatalog(next);
        const view = try self.alloc.create(ReadView);
        errdefer self.alloc.destroy(view);
        view.* = .{ .alloc = self.alloc, .opened = try next.clone(self.alloc) };
        if (@import("builtin").is_test) {
            _ = ViewProbe.views.fetchAdd(1, .monotonic);
            _ = ViewProbe.references.fetchAdd(1, .monotonic);
        }
        view.opened.resource_manager = self.preparation_manager;
        view.opened.reference_location_cache = self.location_cache;
        return view;
    }

    fn exchangeReadView(self: *Store, next: ?*ReadView) ?*ReadView {
        if (next == null) return null;
        self.lockPublication();
        const old = self.published;
        if (@import("builtin").is_test) {
            // Still hold the owner reference. The final release acquires it.
            if (old) |view| {
                view.retired = true;
                _ = ViewProbe.retired.fetchAdd(1, .monotonic);
            }
        }
        self.published = next;
        self.publication_mutex.unlock();
        return old;
    }

    fn publishReadView(self: *Store, next: ?*ReadView) void {
        if (self.exchangeReadView(next)) |view| view.release();
    }

    fn setPoisoned(self: *Store, poisoned: bool) void {
        self.poisoned = poisoned;
        self.lockPublication();
        self.published_poisoned = poisoned;
        self.publication_mutex.unlock();
    }

    pub fn beginMigrationRetention(self: *Store) !void {
        self.lock();
        defer self.mutex.unlock();
        // A collector may be staging outside the mutex. Admit only after its
        // owner retires; atomic publication then prevents the next collector.
        if (self.marking != null or self.collection != null or self.retiring != null or self.checkpoint_running)
            return error.StorageBusy;
        self.migration_retention.store(true, .release);
    }

    pub fn setMigrationRetention(self: *Store, active: bool) void {
        self.migration_retention.store(active, .release);
    }

    pub fn poison(self: *Store) void {
        self.lock();
        defer self.mutex.unlock();
        self.setPoisoned(true);
    }

    fn countRead(self: *Store, count: usize, bytes: usize) void {
        _ = self.read_stats.resolved_payloads.fetchAdd(count, .monotonic);
        _ = self.read_stats.resolved_bytes.fetchAdd(bytes, .monotonic);
    }

    /// Rebuildable physical occurrence cache, never commit/ownership authority.
    /// WAL membership is refreshed at installation, not on every preparation.
    /// Between installations the normal append counters track new payloads.
    const Inventory = struct {
        const WalEvent = struct {
            digest: payload.Digest,
            batch: u64,
            fn less(_: void, a: @This(), b: @This()) bool {
                return a.batch < b.batch;
            }
        };
        const Occurrence = struct { dims: u32, count: u64 };
        counts: std.AutoHashMapUnmanaged(payload.Digest, Occurrence) = .empty,
        wal: std.AutoHashMapUnmanaged(payload.Digest, u64) = .empty,
        wal_events: std.ArrayListUnmanaged(WalEvent) = .empty,
        wal_head: usize = 0,
        delta: bool = false,
        wal_rows: u64 = 0,
        wal_retirements: u64 = 0,
        delta_installs: u64 = 0,
        fallback_installs: u64 = 0,
        segments: std.AutoHashMapUnmanaged(u128, void) = .empty,
        bytes: u64 = 0,
        initialized: bool = false,

        pub fn deinit(self: *@This(), alloc: Allocator) void {
            self.counts.deinit(alloc);
            self.wal.deinit(alloc);
            self.wal_events.deinit(alloc);
            self.segments.deinit(alloc);
            self.* = .{ .delta = self.delta };
        }
        fn id(reader: vector_block.Reader) u128 {
            return (@as(u128, reader.generation) << 64) | reader.shard_id;
        }
        fn add(self: *@This(), alloc: Allocator, digest: payload.Digest, dims: u32) !void {
            const entry = try self.counts.getOrPut(alloc, digest);
            if (!entry.found_existing) {
                entry.value_ptr.* = .{ .dims = dims, .count = 1 };
                self.bytes += @as(u64, dims) * 4;
            } else {
                if (entry.value_ptr.dims != dims) return error.VectorReferenceIdentityMismatch;
                entry.value_ptr.count = try std.math.add(u64, entry.value_ptr.count, 1);
            }
        }
        fn remove(self: *@This(), digest: payload.Digest) !void {
            const entry = self.counts.getPtr(digest) orelse return error.InvalidVectorInventory;
            if (entry.count > 1) entry.count -= 1 else {
                self.bytes -= @as(u64, entry.dims) * 4;
                _ = self.counts.remove(digest);
            }
        }
        fn addWal(self: *@This(), alloc: Allocator, key: []const u8, dims: u32, batch: u64) !void {
            if (key.len != 32) return error.InvalidVectorReference;
            self.wal_rows += 1;
            const entry = try self.wal.getOrPut(alloc, key[0..32].*);
            if (!entry.found_existing) {
                entry.value_ptr.* = batch;
                try self.add(alloc, key[0..32].*, dims);
            } else if (entry.value_ptr.* >= batch) return else entry.value_ptr.* = batch;
            if (self.delta) try self.wal_events.append(alloc, .{ .digest = key[0..32].*, .batch = batch });
        }
        fn addTree(self: *@This(), alloc: Allocator, node: ?*@import("vector_wal_view.zig").Node) anyerror!void {
            if (node) |n| {
                try self.addTree(alloc, n.left);
                if (n.record.kind == .upsert) try self.addWal(alloc, n.record.key, n.record.dims, n.record.batch_id);
                try self.addTree(alloc, n.right);
            }
        }
        fn retireWal(self: *@This(), through: u64) !void {
            while (self.wal_head < self.wal_events.items.len) {
                const event = self.wal_events.items[self.wal_head];
                if (event.batch > through) break;
                self.wal_head += 1;
                if (self.wal.get(event.digest)) |latest| {
                    if (latest != event.batch) continue;
                    try self.remove(event.digest);
                    _ = self.wal.remove(event.digest);
                    self.wal_retirements += 1;
                }
            }
            if (self.wal_head >= self.wal_events.items.len / 2) {
                const remaining = self.wal_events.items.len - self.wal_head;
                std.mem.copyForwards(WalEvent, self.wal_events.items[0..remaining], self.wal_events.items[self.wal_head..]);
                self.wal_events.items.len = remaining;
                self.wal_head = 0;
            }
        }
        pub fn sync(self: *@This(), alloc: Allocator, previous: ?*const native.Opened, next: *const native.Opened, rows: *u64) !void {
            // Any partial cache edit is discarded. A failed post-publication
            // install must reopen durable authority before accepting writes.
            errdefer self.deinit(alloc);
            var next_segments: std.AutoHashMapUnmanaged(u128, void) = .empty;
            defer next_segments.deinit(alloc);
            try next_segments.ensureTotalCapacity(alloc, @intCast(next.readers.len));
            for (next.readers) |reader| next_segments.putAssumeCapacity(id(reader), {});
            // The prepared successor carries a validated WAL-prefix delta.
            // Normal checkpoints empty the WAL; unknown transitions rebuild.
            const empty_wal = next.wal_tree == null and next.wal.records.items.len == 0;
            const reuse = if (empty_wal) native.Store.WalReuse{ .after_batch = std.math.maxInt(u64) } else next.wal_inventory_delta;
            const use_delta = self.delta and self.initialized and reuse != null;
            if (use_delta) self.delta_installs += 1 else self.fallback_installs += 1;
            if (self.initialized) {
                if (use_delta) {
                    switch (reuse.?) {
                        .all => {},
                        .after_batch => |batch| try self.retireWal(batch),
                    }
                } else {
                    var wal = self.wal.keyIterator();
                    while (wal.next()) |digest| try self.remove(digest.*);
                    self.wal.clearRetainingCapacity();
                    self.wal_events.clearRetainingCapacity();
                    self.wal_head = 0;
                }
                for (previous.?.readers) |reader| {
                    if (next_segments.contains(id(reader))) continue;
                    for (0..reader.count) |i| {
                        const row = reader.sourceIdentityAt(i);
                        rows.* += 1;
                        if (!row.vector or row.key.len != 32) return error.InvalidVectorReference;
                        try self.remove(row.key[0..32].*);
                    }
                }
            }
            for (next.readers) |reader| {
                if (self.segments.contains(id(reader))) continue;
                for (0..reader.count) |i| {
                    const row = reader.sourceIdentityAt(i);
                    rows.* += 1;
                    if (!row.vector or row.key.len != 32) return error.InvalidVectorReference;
                    try self.add(alloc, row.key[0..32].*, row.dims);
                }
            }
            if (!use_delta) {
                for (next.wal.records.items) |record| {
                    if (record.kind == .upsert) try self.addWal(alloc, record.key, record.dims, record.batch_id);
                }
                try self.addTree(alloc, next.wal_tree);
                if (self.delta) stable_sort.sort(WalEvent, self.wal_events.items, {}, WalEvent.less);
            }
            self.segments.deinit(alloc);
            self.segments = next_segments;
            next_segments = .empty;
            self.initialized = true;
        }
    };

    fn prepareReadCatalog(self: *const Store, opened: *native.Opened) !void {
        // Positional batches retain a read lease outside SourceLock. Copying
        // every segment's metadata for each bounded batch makes lease creation
        // grow with the entire table instead of the requested vectors.
        if (self.shared_catalog or self.usesPublishedReads()) {
            const measure = opened.shared_catalog == null and opened.readers.len != 0 and experimentEnabled("ANTFLY_BENCH_METRICS");
            const started = if (measure) time.monotonicNs() else 0;
            try opened.prepareSourceCatalogWithBase(if (opened == &self.opened) null else &self.opened, self.source_base_filter);
            if (measure) {
                const elapsed = time.monotonicNs() -| started;
                const filter_bytes = if (opened.shared_catalog) |catalog|
                    if (catalog.membership) |membership| membership.bytes() else 0
                else
                    0;
                std.log.info("antfly_bench_source_catalog base_filter={} segments={} shards={} filter_bytes={} prepare_ns={}", .{
                    self.source_base_filter, opened.readers.len, if (opened.store.manifest) |m| m.shard_count else 0, filter_bytes, elapsed,
                });
            }
        }
        // Even without published readers, the first writer needs a successor.
        try opened.shareRecoveredWal();
    }

    fn prepareOpened(self: *Store, next: *native.Opened) !void {
        if (self.inventory_min_payloads != 0) {
            const desired = self.inventory_requested and self.stats.retained_payloads >= self.inventory_min_payloads;
            if (desired != self.incremental_inventory) {
                self.inventory.deinit(self.alloc);
                self.incremental_inventory = desired;
                self.stats.inventory_policy_switches += 1;
            }
        }
        try self.prepareReadCatalog(next);
        if (self.incremental_inventory) {
            const started = time.monotonicNs();
            defer self.stats.inventory_update_ns += time.monotonicNs() -| started;
            try self.inventory.sync(self.alloc, &self.opened, next, &self.stats.inventory_rows_scanned);
            self.stats.inventory_updates += 1;
        }
    }

    fn installOpened(self: *Store, next: *native.Opened) !void {
        try self.prepareOpened(next);
        errdefer if (self.incremental_inventory) self.inventory.deinit(self.alloc);
        const publication = try self.prepareReadPublication(next);
        self.opened.deinit();
        self.opened = next.*;
        self.publishReadView(publication);
    }

    const PrepareRequest = struct {
        prepared: []const payload.Prepared,
        next: ?*PrepareRequest = null,
        state: std.atomic.Value(u8) = .init(0), // queued, elected leader, complete
        err: ?anyerror = null,
    };

    fn experimentEnabled(name: [*:0]const u8) bool {
        const raw = if (@import("builtin").link_libc) std.c.getenv(name) else null;
        return if (raw) |value| std.mem.eql(u8, std.mem.span(value), "1") else false;
    }

    const CheckpointReceipt = struct {
        source: payload.Digest,
        retained_payloads: u64,
        retained_payload_bytes: u64,
        primary_epoch: ?u64 = null,
        ann: ?payload.Digest = null,
        background_hint: bool = false,
    };

    fn sourceAuthorityDigest(self: *Store) !payload.Digest {
        const store = &self.opened.store;
        var hash = std.crypto.hash.sha2.Sha256.init(.{});
        if (store.directoryScope() != null) {
            // A cold writer republishes CURRENT after syncing a recovered WAL
            // suffix. Bind the receipt to the authenticated view at the actual
            // committed boundary so resealing the same cut preserves it.
            var manifest = store.manifest orelse return error.MissingVectorPayloadStore;
            manifest.wal_committed_bytes = store.wal_committed_bytes;
            const current = try manifest.encodeAlloc(self.alloc);
            defer self.alloc.free(current);
            defer std.crypto.secureZero(u8, current);
            hash.update(current);
        } else {
            // Preserve the existing receipt identity for ordinary stores.
            const path = try std.fs.path.join(self.alloc, &.{ store.root_dir, "CURRENT" });
            defer self.alloc.free(path);
            const current = try store.storage.readFileAlloc(self.alloc, path, 4 * 1024 * 1024);
            defer self.alloc.free(current);
            hash.update(current);
        }
        for ([_]u64{ store.wal_generation, store.wal_committed_bytes, store.last_committed_batch orelse 0, store.covered_source_sequence }) |value| {
            var bytes: [8]u8 = undefined;
            std.mem.writeInt(u64, &bytes, value, .little);
            hash.update(&bytes);
        }
        return hash.finalResult();
    }

    pub fn setAnnScopes(self: *Store, scopes: []const u64) !void {
        self.lock();
        defer self.mutex.unlock();
        const copy = try self.alloc.dupe(u64, scopes);
        if (self.ann_scopes) |old| self.alloc.free(old);
        self.ann_scopes = copy;
    }

    fn annScopeIsLive(self: *Store, key: []const u8) bool {
        const scopes = self.ann_scopes orelse return true;
        const scope = @import("internal_keys.zig").embeddingArtifactScopeHash(key) orelse return true;
        return std.mem.indexOfScalar(u64, scopes, scope) != null;
    }

    fn annScopeDigest(self: *const Store) payload.Digest {
        var hash = std.crypto.hash.sha2.Sha256.init(.{});
        hash.update("source-retention-hint-v1");
        if (self.ann_reference_root) |root| hash.update(root);
        if (self.ann_scopes) |scopes| hash.update(std.mem.sliceAsBytes(scopes));
        return hash.finalResult();
    }

    fn annAuthorityDigest(self: *Store) !payload.Digest {
        var hash = std.crypto.hash.sha2.Sha256.init(.{});
        if (self.ann_scopes) |scopes| {
            hash.update("catalog-scopes");
            hash.update(std.mem.sliceAsBytes(scopes));
        }
        const root = self.ann_reference_root orelse return hash.finalResult();
        const names = self.opened.store.storage.listFileNamesAlloc(self.alloc, root) catch |err| switch (err) {
            error.FileNotFound => return hash.finalResult(),
            else => return err,
        };
        defer lsm.Storage.freeFileNames(self.alloc, names);
        const Order = struct {
            fn less(_: void, a: []u8, b: []u8) bool {
                return std.mem.order(u8, a, b) == .lt;
            }
        };
        stable_sort.sort([]u8, names, {}, Order.less);
        for (names) |name| {
            if (!std.mem.eql(u8, name, "CURRENT") and !std.mem.endsWith(u8, name, ".afvw")) continue;
            const path = try std.fs.path.join(self.alloc, &.{ root, name });
            defer self.alloc.free(path);
            // Hash actual WAL contents: size/mtime alone is not a durable
            // identity after torn-tail repair. Immutable vector blocks are
            // already identified by CURRENT, so this does not read the corpus.
            const bytes = try self.opened.store.storage.readFileAlloc(self.alloc, path, 512 * 1024 * 1024);
            defer self.alloc.free(bytes);
            hash.update(name);
            hash.update(bytes);
        }
        return hash.finalResult();
    }

    fn primaryReferenceEpoch(txn: anytype) !u64 {
        const bytes = txn.get(payload.reference_epoch_key) catch |err| switch (err) {
            error.NotFound => return 0,
            else => return err,
        };
        if (bytes.len != 8) return error.InvalidVectorReferenceEpoch;
        return std.mem.readInt(u64, bytes[0..8], .little);
    }

    fn loadCheckpointReceipt(self: *Store) !bool {
        if (!self.checkpoint_receipts) return false;
        const path = try std.fs.path.join(self.alloc, &.{ self.opened.store.root_dir, "SOURCE_CHECKPOINT" });
        defer self.alloc.free(path);
        var data = SourceControl.read(self.alloc, self.opened.store.storage, path, self.opened.store.directoryScope(), source_control.Name.SOURCE_CHECKPOINT.maxPayloadBytes()) catch return false;
        defer data.deinit();
        const bytes = data.bytes;
        if (bytes.len < 40 or !std.mem.eql(u8, bytes[0..8], "AFVSCP01")) return false;
        var checksum: payload.Digest = undefined;
        std.crypto.hash.sha2.Sha256.hash(bytes[40..], &checksum, .{});
        if (!std.mem.eql(u8, &checksum, bytes[8..40])) return false;
        const parsed = record_reader.parseFromSlice(CheckpointReceipt, self.alloc, bytes[40..], .{}) catch return false;
        defer parsed.deinit();
        const receipt = parsed.value;
        if (!std.mem.eql(u8, &receipt.source, &try self.sourceAuthorityDigest())) return false;
        self.receipt = receipt;
        self.stats.retained_payloads = receipt.retained_payloads;
        self.stats.retained_payload_bytes = receipt.retained_payload_bytes;
        self.stats.checkpoint_inventory_restores += 1;
        return true;
    }

    fn saveCheckpointReceipt(self: *Store, epoch: ?u64, ann: ?payload.Digest) !void {
        return self.saveCheckpointReceiptWithPolicy(epoch, ann, false);
    }

    fn saveCheckpointReceiptWithPolicy(self: *Store, epoch: ?u64, ann: ?payload.Digest, background: bool) !void {
        if (!self.checkpoint_receipts) return;
        const receipt = CheckpointReceipt{
            .background_hint = background,
            .source = try self.sourceAuthorityDigest(),
            .retained_payloads = self.stats.retained_payloads,
            .retained_payload_bytes = self.stats.retained_payload_bytes,
            .primary_epoch = epoch,
            .ann = ann,
        };
        const json = try std.json.Stringify.valueAlloc(self.alloc, receipt, .{});
        const owner = self.opened.store.directoryScope();
        defer {
            if (owner != null) std.crypto.secureZero(u8, json);
            self.alloc.free(json);
        }
        var data = try SourceControl.init(self.alloc, owner, 40 + json.len);
        defer data.deinit();
        const bytes = data.bytes;
        @memcpy(bytes[0..8], "AFVSCP01");
        std.crypto.hash.sha2.Sha256.hash(json, bytes[8..40], .{});
        @memcpy(bytes[40..], json);
        const path = try std.fs.path.join(self.alloc, &.{ self.opened.store.root_dir, "SOURCE_CHECKPOINT" });
        defer self.alloc.free(path);
        try data.publish(self.opened.store.storage, path, owner);
        self.stats.checkpoint_receipt_bytes_written += bytes.len;
        self.receipt = receipt;
    }

    const CollectionItem = struct {
        digest: payload.Digest,
        dims: u32,
        hash: u64,
        shard: u32,
        fn less(_: void, a: @This(), b: @This()) bool {
            if (a.shard != b.shard) return a.shard < b.shard;
            if (a.hash != b.hash) return a.hash < b.hash;
            return std.mem.order(u8, &a.digest, &b.digest) == .lt;
        }
    };

    const Collection = struct {
        plan_ready: bool = true,
        background_hint: bool = false,
        input: native.Opened,
        live: LiveSet,
        tail: std.AutoHashMap(payload.Digest, u32),
        items: []CollectionItem,
        shards: u32,
        generation: u64,
        boundary: native.WalPrefixBoundary,
        staged: std.ArrayListUnmanaged(native.StagedBlock) = .empty,
        output: ?native.Store.StreamingBlock = null,
        sealed: ?native.SealedBlock = null,
        scratch: std.ArrayListUnmanaged(f32) = .empty,
        read_buffer: native.ExactReadBuffer = .{},
        pos: usize = 0,
        shard: u32 = 0,
        bytes_read: u64 = 0,
        total_live_bytes: u64,
        marked_live_bytes: u64,
        bytes_written: u64 = 0,
        publication_attempted: bool = false,
        primary_epoch: u64,
        ann: payload.Digest,
        rescued: bool = false,
        debt_at_cut: u64 = 0,
        selected: ?[]@import("antfly_vectorindex").vector_block_manifest.Segment = null,
        validated: std.ArrayListUnmanaged(native.ValidatedBlock) = .empty,
        validation_running: bool = false,
        validation_error: ?anyerror = null,
        retired_opened: ?native.Opened = null,
        retired_view: ?*ReadView = null,
        retirement: ?native.Store.PreparedPublication = null,

        pub fn deinit(self: *@This(), alloc: Allocator) void {
            std.debug.assert(!self.validation_running);
            if (self.retirement) |*prepared| {
                prepared.reclaimObsolete();
                prepared.deinit();
            }
            if (self.retired_opened) |*opened| opened.deinit();
            if (self.retired_view) |view| view.release();
            for (self.validated.items) |*item| item.deinit(alloc);
            self.validated.deinit(alloc);
            if (self.output) |*output| output.deinit();
            if (self.sealed) |sealed| sealed.discard(&self.input.store);
            if (!self.publication_attempted) self.input.store.discardStagedBlocks(self.staged.items);
            self.staged.deinit(alloc);
            self.read_buffer.deinit(alloc);
            self.scratch.deinit(alloc);
            alloc.free(self.items);
            if (self.selected) |selected| alloc.free(selected);
            self.live.deinit();
            self.tail.deinit();
            self.input.deinit();
            alloc.destroy(self);
        }
    };

    // Own the primary snapshot and ANN generation across maintenance turns.
    // No cursor key/value is retained after advancing its cursor.
    const Marking = struct {
        cost_policy: bool = false,
        // Writer-owned override: an unlocked scanner may read cost_policy, so
        // an explicit collection must not mutate that policy mid-scan.
        force_copy: bool = false,
        background_hint: bool = false,
        txn: erased.ReadTxn,
        cursor: erased.Cursor,
        indexed: bool,
        started: bool = false,
        primary_done: bool = false,
        // The reader retains its allocator until deinit. Keep this receipt
        // local to the attempt and at a stable address for the whole lease.
        ann_tracker: ?resources.BudgetedAllocator.FailureTrackingAllocator = null,
        ann: ?native.Opened,
        ann_reader: usize = 0,
        ann_row: usize = 0,
        ann_wal: usize = 0,
        verification: ?LiveSet.Iterator = null,
        verified_bytes: u64 = 0,
        epoch: u64,
        ann_digest: payload.Digest,
        boundary: native.WalPrefixBoundary,
        live: LiveSet,
        tail: std.AutoHashMap(payload.Digest, u32),
        source: native.Opened,
        retained_at_cut: u64,
        debt_at_cut: u64,
        scopes: ?[]u64,
        outside_lock: bool,
        running: bool = false, // source mutex protects lifetime and scan admission
        cancel_requested: bool = false,
        scan_done: bool = false,
        verification_done: bool = false,
        // Scanner-owned density summaries over the pinned physical cut. The
        // checkpoint path cannot replace segments while this mark is active.
        segment_stats: ?[]SegmentStats = null,
        planning_reader: usize = 0,
        planning_row: usize = 0,
        planning_required: bool = false,
        // Scanner-owned live map; only these bounded discoveries cross back
        // into the writer-owned tail map at the end of a scan turn.
        discovered: std.ArrayListUnmanaged(payload.Digest) = .empty,
        pending_tail: std.ArrayListUnmanaged(payload.Digest) = .empty,
        // Writer-owned protection requests for payloads durable before this cut.
        // Merge into live only after the scanner rejoins. No location may retire
        // until all these requests have been included in the copy plan.
        rescued: std.AutoHashMapUnmanaged(payload.Digest, u32) = .empty,
        rescued_any: bool = false,

        fn putLive(self: *@This(), digest: payload.Digest, dims: u32) !void {
            try self.live.put(digest, dims);
            // A retry can enter the suffix before the scan reaches its old
            // owner. Count the immutable payload once when planning finishes.
            if (self.outside_lock) {
                try self.discovered.append(self.live.allocator, digest);
            } else _ = self.tail.remove(digest);
        }

        pub fn deinit(self: *@This(), alloc: Allocator) void {
            std.debug.assert(!self.running);
            if (self.segment_stats) |stats| alloc.free(stats);
            self.source.deinit();
            if (self.scopes) |scopes| alloc.free(scopes);
            self.discovered.deinit(alloc);
            self.pending_tail.deinit(alloc);
            self.rescued.deinit(alloc);
            self.cursor.close();
            self.txn.abort();
            if (self.ann) |*ann| ann.deinit();
            self.live.deinit();
            self.tail.deinit();
            alloc.destroy(self);
        }
    };

    const ScanProgress = struct {
        rows: u64 = 0,
        owners: u64 = 0,
        retired: u64 = 0,
        budget_yield: bool = false,
    };

    fn markAnnKey(marking: *Marking, key: []const u8, progress: *ScanProgress) !void {
        if (marking.scopes) |scopes| {
            if (@import("internal_keys.zig").embeddingArtifactScopeHash(key)) |scope| {
                if (std.mem.indexOfScalar(u64, scopes, scope) == null) {
                    progress.retired += 1;
                    return;
                }
            }
        }
        const opened = &marking.ann.?;
        const found = try opened.locateHashed(key, vector_block.keyHash(key), opened.store.covered_source_sequence, null);
        if (found != .vector) return;
        const encoding = switch (found.vector) {
            .wal => |value| value.encoding,
            .block => |block| block.location.encoding,
        };
        if (encoding != .artifact_reference) return;
        var ref_bytes: [32]u8 = undefined;
        const row = try opened.readExactInto(found.vector, &ref_bytes);
        if (row.bytes.len != 32) return error.InvalidVectorReference;
        try marking.putLive(row.bytes[0..32].*, row.dims);
    }

    fn markBudgetExpired(started: u64, budget_ns: u64, limit: usize, progress: *ScanProgress) bool {
        if (progress.rows >= limit) return true;
        // Always admit one row. The elapsed limit is cooperative: one backend
        // operation or scheduler stall may exceed it, but no next row starts.
        if (progress.rows != 0 and budget_ns != 0 and time.monotonicNs() -| started >= budget_ns) {
            progress.budget_yield = true;
            return true;
        }
        return false;
    }

    // Liveness proves that the pinned source generation can resolve every
    // committed identity. Opening that generation already validates index/key
    // metadata and payload bounds. Do not turn a no-copy GC pass into a full
    // integrity scrub: exact reads and collection copies still validate payload
    // and residual checksums before consuming or republishing those bytes.
    fn verifyLiveLocation(source: *const native.Opened, digest: payload.Digest, dims: u32) !void {
        const found = try source.locateHashed(&digest, vector_block.keyHash(&digest), std.math.maxInt(u64), 1);
        if (found != .vector) return error.MissingCommittedVectorPayload;
        try verifyLiveLocatedValue(found.vector, dims);
    }

    fn verifyLiveLocatedValue(found: native.LocatedValue, dims: u32) !void {
        switch (found) {
            .wal => |value| {
                if (value.dims != dims) return error.MissingCommittedVectorPayload;
                if (value.encoding != .float32 or value.bytes.len != try vector_block.encodedVectorBytesLen(.float32, dims))
                    return error.InvalidVectorReference;
            },
            .block => |block| {
                const location = block.location;
                if (location.dims != dims) return error.MissingCommittedVectorPayload;
                switch (location.encoding) {
                    .float32 => {},
                    .float16 => if (location.residual_len == 0) return error.ExactVectorResidualMissing,
                    .artifact_reference => return error.InvalidVectorReference,
                }
            },
        }
    }

    fn scanMarking(marking: *Marking, started: u64, budget_ns: u64, limit: usize, allow_verification: bool, progress: *ScanProgress) !void {
        while (marking.live.locatorPending()) {
            if (markBudgetExpired(started, budget_ns, limit, progress)) return;
            if (try marking.live.advanceLocator()) progress.rows += 1;
        }
        while (!marking.primary_done) {
            if (markBudgetExpired(started, budget_ns, limit, progress)) return;
            const entry = if (!marking.started)
                (if (marking.indexed) try marking.cursor.seekAtOrAfter(payload.ownership_prefix) else try marking.cursor.first())
            else
                try marking.cursor.next();
            marking.started = true;
            const row = entry orelse {
                marking.primary_done = true;
                break;
            };
            progress.rows += 1;
            if (marking.indexed) {
                if (!std.mem.startsWith(u8, row.key, payload.ownership_prefix)) {
                    marking.primary_done = true;
                    break;
                }
                progress.owners += 1;
                if (row.value.len != 36) return error.InvalidVectorOwnershipRecord;
                try marking.putLive(row.value[0..32].*, std.mem.readInt(u32, row.value[32..36], .little));
            } else if (payload.isEmbeddingKey(row.key) and payload.isReference(row.value)) {
                const ref = try payload.Reference.decode(row.value);
                try marking.putLive(ref.digest, ref.dims);
            }
        }
        if (marking.ann) |*ann| {
            while (marking.ann_reader < ann.readers.len) {
                const reader = ann.readers[marking.ann_reader];
                while (marking.ann_row < reader.count) : (marking.ann_row += 1) {
                    if (markBudgetExpired(started, budget_ns, limit, progress)) return;
                    progress.rows += 1;
                    const row = reader.sourceIdentityAt(marking.ann_row);
                    try markAnnKey(marking, row.key, progress);
                }
                marking.ann_row = 0;
                marking.ann_reader += 1;
            }
            while (marking.ann_wal < ann.wal.records.items.len) : (marking.ann_wal += 1) {
                if (markBudgetExpired(started, budget_ns, limit, progress)) return;
                progress.rows += 1;
                const record = ann.wal.records.items[marking.ann_wal];
                if (record.kind == .reference or record.kind == .tombstone) try markAnnKey(marking, record.key, progress);
            }
        }
        if (marking.cost_policy or (allow_verification and marking.live.count() == marking.retained_at_cut)) {
            if (marking.verification == null) marking.verification = marking.live.iterator();
            while (true) {
                if (markBudgetExpired(started, budget_ns, limit, progress)) return;
                const item = marking.verification.?.next() orelse break;
                progress.rows += 1;
                try verifyLiveLocation(&marking.source, item.key_ptr.*, item.value_ptr.*);
                marking.verified_bytes += @as(u64, item.value_ptr.*) * 4;
            }
            marking.verification_done = true;
        }
        if (marking.segment_stats) |stats| {
            if (!marking.verification_done or marking.planning_required) while (marking.planning_reader < marking.source.readers.len) {
                const reader = marking.source.readers[marking.planning_reader];
                while (marking.planning_row < reader.count) : (marking.planning_row += 1) {
                    if (markBudgetExpired(started, budget_ns, limit, progress)) return;
                    progress.rows += 1;
                    try stats[marking.planning_reader].add(reader, marking.planning_row, &marking.live);
                }
                marking.planning_row = 0;
                marking.planning_reader += 1;
            };
        }
        marking.scan_done = true;
    }

    // Enter and return with the source mutex held, including on scan failure.
    // A running mark owns its snapshots until this function rejoins the writer.
    fn scanMarkingLocked(self: *Store, outside_lock: bool) !bool {
        const marking = self.marking orelse return false;
        if (marking.running) {
            self.stats.collection_mark_busy_deferrals += 1;
            return false;
        }
        if (marking.scan_done) return true;
        marking.running = true;
        const limit = if (self.mark_step_rows == 0) std.math.maxInt(usize) else self.mark_step_rows;
        const budget_ns = self.mark_step_ns;
        const allow_verification = marking.tail.count() == 0;
        if (outside_lock) self.mutex.unlock();
        const started = time.monotonicNs();
        if (comptime @import("builtin").is_test) {
            if (self.mark_test_hook) |hook| hook(self);
        }
        var progress: ScanProgress = .{};
        const result = scanMarking(marking, started, budget_ns, limit, allow_verification, &progress);
        const elapsed = time.monotonicNs() -| started;
        if (outside_lock) self.lock();
        marking.running = false;
        self.last_scan_ns = elapsed;
        self.stats.collection_mark_ns += elapsed;
        self.stats.collection_mark_steps += 1;
        self.stats.collection_mark_rows += progress.rows;
        self.stats.collection_mark_max_step_rows = @max(self.stats.collection_mark_max_step_rows, progress.rows);
        self.stats.collection_mark_max_step_ns = @max(self.stats.collection_mark_max_step_ns, elapsed);
        self.stats.ownership_index_entries_scanned += progress.owners;
        self.stats.retired_ann_references_skipped += progress.retired;
        if (progress.budget_yield) self.stats.collection_mark_budget_yields += 1;
        if (outside_lock) self.stats.collection_mark_outside_lock_ns += elapsed;
        if (marking.cancel_requested) {
            marking.deinit(self.alloc);
            self.marking = null;
            self.stats.collection_deferrals += 1;
            try result;
            return false;
        }
        errdefer {
            marking.deinit(self.alloc);
            self.marking = null;
        }
        try result;
        if (self.poisoned) return error.VectorPayloadStorePoisoned;
        const merge_started = time.monotonicNs();
        try self.mergeRescuedLocked(marking);
        for (marking.discovered.items) |digest| _ = marking.tail.remove(digest);
        marking.discovered.clearRetainingCapacity();
        for (marking.pending_tail.items) |digest| {
            if (marking.live.contains(digest)) _ = marking.tail.remove(digest);
        }
        marking.pending_tail.clearRetainingCapacity();
        // A tail consisting only of retries may become empty after this
        // merge. Verify on a subsequent turn before using the all-live fast
        // path; genuine post-cut additions make that verification unnecessary.
        if (marking.scan_done and !marking.verification_done and marking.tail.count() == 0 and
            marking.live.count() == self.stats.retained_payloads)
        {
            marking.scan_done = false;
        }
        const merge_ns = time.monotonicNs() -| merge_started;
        self.stats.collection_mark_merge_ns += merge_ns;
        self.stats.collection_mark_max_merge_ns = @max(self.stats.collection_mark_max_merge_ns, merge_ns);
        return marking.scan_done;
    }

    fn mergeRescuedLocked(self: *Store, marking: *Marking) !void {
        std.debug.assert(!marking.running);
        if (marking.rescued.count() == 0) return;
        var rescued = marking.rescued.iterator();
        while (rescued.next()) |item| {
            if (!marking.live.contains(item.key_ptr.*)) {
                // Only a newly protected owner changes reachability. Retrying
                // an already-live digest must not rewind verification forever.
                // End the iterator before a possible live-map reallocation.
                marking.verification = null;
                marking.verified_bytes = 0;
                marking.verification_done = false;
                marking.scan_done = false;
                // A retry can resurrect a row already classified as garbage.
                // Recompute summaries before selecting any retirement; the
                // writer queue never mutates scanner-owned state in flight.
                if (marking.segment_stats) |stats| @memset(stats, .{});
                marking.planning_reader = 0;
                marking.planning_row = 0;
                try marking.live.put(item.key_ptr.*, item.value_ptr.*);
                marking.rescued_any = true;
            }
            _ = marking.tail.remove(item.key_ptr.*);
        }
        self.stats.collection_rescued_payloads += marking.rescued.count();
        marking.rescued.clearRetainingCapacity();
    }

    fn scanPauseNs(elapsed_ns: u64, duty_percent: u8) u64 {
        std.debug.assert(duty_percent > 0 and duty_percent <= 100);
        // Wall-time duty bound, not a hard CPU quota. Even a 100% setting yields
        // briefly so shutdown and other work are not starved by tiny scans.
        return @max(100 * std.time.ns_per_us, (elapsed_ns / duty_percent) *| (100 - duty_percent));
    }

    pub fn activeScanPauseNs(self: *Store) ?u64 {
        self.lock();
        defer self.mutex.unlock();
        if (self.scan_duty_percent == 0 or !self.mark_outside_lock or self.poisoned or
            self.stats.unresolved_primary_commits != 0) return null;
        if (self.collection) |collection| {
            if (!collection.plan_ready or collection.sealed != null) return 0;
            if (self.detached_collection) return @min(100 * std.time.ns_per_ms, scanPauseNs(self.last_copy_ns, self.scan_duty_percent));
        }
        const marking = self.marking orelse return null;
        if (marking.running or marking.scan_done) return null;
        const pause = scanPauseNs(self.last_scan_ns, self.scan_duty_percent);
        self.stats.collection_active_scan_turns += 1;
        self.stats.collection_active_scan_pause_ns += pause;
        return pause;
    }

    /// An incomplete immutable scan has no DB apply transition to perform.
    /// Repair metadata can still request its own maintenance pass separately.
    pub fn continueScanWithoutApply(self: *Store) bool {
        self.lock();
        defer self.mutex.unlock();
        if (!self.independent_scan or !self.mark_outside_lock or self.poisoned or self.stats.unresolved_primary_commits != 0) return false;
        const marking = self.marking orelse return false;
        if (marking.scan_done) return false;
        self.stats.collection_apply_visits_avoided += 1;
        return true;
    }

    /// No primary publication or catalog access: safe before taking DB.apply.
    /// Only immutable leases and scanner-private state are accessed unlocked.
    pub fn advanceMarkingSnapshot(self: *Store) !void {
        if (self.cost_based_gc) if (self.preparation_manager) |manager| if (manager.capacitySource()) |probe| {
            const observation = probe.current() catch null;
            self.lock();
            self.capacity_observation = observation;
            self.mutex.unlock();
        };
        try self.advanceCollectionReaders();
        if (!self.mark_outside_lock) return;
        self.lock();
        defer self.mutex.unlock();
        if (self.poisoned) return error.VectorPayloadStorePoisoned;
        if (self.stats.unresolved_primary_commits != 0) return;
        _ = try self.scanMarkingLocked(true);
    }

    fn advanceMarkingLocked(self: *Store, budget_bytes: u64) !bool {
        if (self.marking.?.running) return false;
        try self.mergeRescuedLocked(self.marking.?);
        if (self.mark_outside_lock) {
            if (!self.marking.?.scan_done) return false;
        } else if (!try self.scanMarkingLocked(false)) return false;
        return self.finishMarkingLocked(budget_bytes);
    }

    /// Maintenance enters without DB.apply. The collection reservation keeps
    /// staged filenames exclusive while ordinary preparations append to its tail.
    /// Build one immutable reader per turn; neither a corpus validation nor old
    /// generation destruction belongs inside the publication fence.
    pub fn advanceCollectionReaders(self: *Store) !void {
        self.lock();
        if (self.retiring) |retired| {
            self.retiring = null;
            self.mutex.unlock();
            const start = time.monotonicNs();
            retired.deinit(self.alloc);
            self.lock();
            self.stats.collection_retire_outside_lock_ns += time.monotonicNs() -| start;
        }
        defer self.mutex.unlock();
        if (self.poisoned) return;
        const collection = self.collection orelse return;
        if (collection.validation_running or collection.validation_error != null) return;
        if (!collection.plan_ready) {
            collection.validation_running = true;
            self.mutex.unlock();
            const start = time.monotonicNs();
            var it = collection.live.iterator();
            var pos: usize = 0;
            while (it.next()) |item| : (pos += 1) {
                const hash = vector_block.keyHash(&item.key_ptr.*);
                collection.items[pos] = .{ .digest = item.key_ptr.*, .dims = item.value_ptr.*, .hash = hash, .shard = @intCast(hash & (collection.shards - 1)) };
            }
            std.debug.assert(pos == collection.items.len);
            stable_sort.sort(CollectionItem, collection.items, {}, CollectionItem.less);
            const elapsed = time.monotonicNs() -| start;
            self.lock();
            collection.plan_ready = true;
            collection.validation_running = false;
            self.stats.collection_plan_outside_lock_ns += elapsed;
            return;
        }
        const sealed = collection.sealed orelse return;
        const prepare_reader = self.detached_collection;
        if (prepare_reader) collection.validated.ensureUnusedCapacity(self.alloc, 1) catch |err| {
            collection.validation_error = err;
            return err;
        };
        collection.validation_running = true;
        self.mutex.unlock();
        const start = time.monotonicNs();
        const PreparedBlock = struct { receipt: native.StagedBlock, reader: ?native.ValidatedBlock };
        const result: anyerror!PreparedBlock = blk: {
            if (comptime @import("builtin").is_test) if (self.collection_reader_test_hook) |hook| {
                hook(self) catch |err| break :blk err;
            };
            const receipt = sealed.verify(&collection.input.store, .none) catch |err| break :blk err;
            const reader = if (prepare_reader) native.validateStagedBlock(&collection.input.store, receipt) catch |err| break :blk err else null;
            break :blk .{ .receipt = receipt, .reader = reader };
        };
        const elapsed = time.monotonicNs() -| start;
        self.lock();
        collection.validation_running = false;
        recordDuration(&self.stats.collection_reader_prepare_ns, &self.stats.collection_max_reader_prepare_ns, elapsed);
        if (result) |validated| {
            collection.staged.appendAssumeCapacity(validated.receipt);
            if (validated.reader) |reader| {
                collection.validated.appendAssumeCapacity(reader);
                self.stats.collection_readers_prepared += 1;
            }
            collection.sealed = null;
            collection.bytes_written += validated.receipt.bytes;
            self.stats.collection_bytes_written += validated.receipt.bytes;
        } else |err| {
            // The serialized collector owns abort/cleanup. It will discard
            // unpublished files before another builder may reuse the generation.
            collection.validation_error = err;
            return err;
        }
    }

    /// Table-owned stores reclaim after activation through the stable DB's
    /// maintenance owner. Explicit standalone Store collectors retain their
    /// existing policy; a table's scanner always yields and releases apply.
    pub fn enableBackgroundCollection(self: *Store) void {
        self.background_gc = true;
        self.cost_based_gc = experimentEnabled("ANTFLY_SOURCE_VECTOR_GC_COST_POLICY");
        if (self.cost_based_gc) self.loadGarbageDeadline() catch {
            // A corrupt/unavailable scheduling hint cannot prolong retention.
            self.garbage_deadline_seconds = 0;
        };
        self.detached_collection = experimentEnabled("ANTFLY_SOURCE_VECTOR_GC_PREPARE_READERS");
        self.mark_outside_lock = true;
        self.independent_scan = true;
        self.mark_step_rows = if (self.mark_step_rows == 0) 16384 else @min(16384, self.mark_step_rows);
        self.mark_step_ns = if (self.mark_step_ns == 0) 2 * std.time.ns_per_ms else @min(2 * std.time.ns_per_ms, self.mark_step_ns);
        self.scan_duty_percent = if (self.scan_duty_percent == 0) 25 else @min(50, self.scan_duty_percent);
        // This only schedules verification; it never establishes reachability.
        // Reference commits still notify debt even without the optional index.
        self.debt_scheduling = true;
    }

    pub fn backgroundCollectionStepBytes(self: *const Store) u64 {
        const requested = collectionStepBytes();
        if (!self.background_gc) return requested;
        return if (requested == 0) 8 * 1024 * 1024 else @min(requested, 8 * 1024 * 1024);
    }

    pub fn collectionStepBytes() u64 {
        const raw = if (@import("builtin").link_libc) std.c.getenv("ANTFLY_SOURCE_VECTOR_GC_STEP_BYTES") else null;
        const value = if (raw) |text| std.mem.span(text) else return 0;
        return std.fmt.parseInt(u64, value, 10) catch 0;
    }

    /// Stop borrowing the primary backend before its owner closes it.
    /// Marking publishes nothing; all post-cut preparations remain in the WAL.
    pub fn cancelMarking(self: *Store) void {
        while (true) {
            self.lock();
            if (self.marking) |marking| {
                if (marking.running) {
                    self.mutex.unlock();
                    @import("antfly_platform").time.yieldNow();
                    continue;
                }
                marking.deinit(self.alloc);
            }
            self.marking = null;
            self.mutex.unlock();
            return;
        }
    }

    pub fn recordBatchLockWait(self: *Store, elapsed_ns: u64) void {
        _ = self.outer_db_batch_lock_wait_ns.fetchAdd(elapsed_ns, .monotonic);
    }

    pub fn collectionPending(self: *Store) bool {
        self.lock();
        defer self.mutex.unlock();
        return self.collection != null or self.marking != null or self.retiring != null;
    }

    pub fn currentGeneration(self: *Store) u64 {
        self.lock();
        defer self.mutex.unlock();
        return self.opened.store.manifest.?.latest_generation;
    }

    fn initializeInventory(self: *Store, defer_from_receipt: bool) !void {
        // loadCheckpointReceipt already authenticated the exact durable source
        // identity and restored its physical inventory totals. Readers and
        // unchanged writers need no occurrence map. installOpened builds one
        // from the new durable view before segment installation uses it.
        std.debug.assert(!self.inventory.initialized);
        if (defer_from_receipt and self.receipt != null) return;
        const started = time.monotonicNs();
        defer self.stats.inventory_update_ns += time.monotonicNs() -| started;
        try self.inventory.sync(self.alloc, null, &self.opened, &self.stats.inventory_rows_scanned);
        self.stats.inventory_updates += 1;
        self.stats.retained_payloads = self.inventory.counts.count();
        self.stats.retained_payload_bytes = self.inventory.bytes;
    }

    fn configureDirectory(self: *Store) !void {
        self.preparation_alloc = self.alloc;
        if (self.read_only) {
            // Read-only cuts need immutable catalog leases, not writer GC
            // inventories, liveness scans or location-directory construction.
            self.positional_batch_reads = true;
            self.shared_catalog = true;
            try self.prepareReadCatalog(&self.opened);
            self.publishReadView(try self.prepareReadPublication(&self.opened));
            return;
        }
        self.source_base_filter = experimentEnabled("ANTFLY_EXPERIMENT_SOURCE_BASE_FILTER");
        self.unlocked_checkpoint = experimentEnabled("ANTFLY_SOURCE_VECTOR_UNLOCKED_CHECKPOINT");
        self.positional_batch_reads = @import("dense_perf_experiments.zig").enabledDefault("ANTFLY_SOURCE_VECTOR_POSITIONAL_BATCH_READS", true);
        self.coalesce_directory = experimentEnabled("ANTFLY_SOURCE_VECTOR_COALESCE_DIRECTORY");
        self.mark_outside_lock = experimentEnabled("ANTFLY_SOURCE_VECTOR_MARK_OUTSIDE_LOCK");
        self.rescue_reappends = experimentEnabled("ANTFLY_SOURCE_VECTOR_RESCUE_REAPPENDS");
        self.shared_catalog = @import("dense_perf_experiments.zig").enabledDefault("ANTFLY_SOURCE_VECTOR_SHARED_CATALOG", true);
        self.independent_scan = experimentEnabled("ANTFLY_SOURCE_VECTOR_INDEPENDENT_SCAN");
        self.incremental_inventory = experimentEnabled("ANTFLY_SOURCE_VECTOR_INCREMENTAL_INVENTORY");
        self.delta_inventory = experimentEnabled("ANTFLY_SOURCE_VECTOR_DELTA_INVENTORY");
        self.inventory.delta = self.delta_inventory;
        self.bitmap_marking = experimentEnabled("ANTFLY_SOURCE_VECTOR_BITMAP_MARKING");
        self.bitmap_locator = experimentEnabled("ANTFLY_SOURCE_VECTOR_BITMAP_LOCATOR");
        self.incremental_planning = experimentEnabled("ANTFLY_SOURCE_VECTOR_INCREMENTAL_PLANNING");
        if (@import("builtin").link_libc) {
            if (std.c.getenv("ANTFLY_SOURCE_VECTOR_SPARSE_GC_COPY_BYTES")) |raw|
                self.sparse_gc_copy_bytes = try std.fmt.parseInt(u64, std.mem.span(raw), 10);
        }
        self.inventory_requested = self.incremental_inventory;
        if (@import("builtin").link_libc) {
            if (std.c.getenv("ANTFLY_SOURCE_VECTOR_INVENTORY_MIN_PAYLOADS")) |raw|
                self.inventory_min_payloads = try std.fmt.parseInt(u64, std.mem.span(raw), 10);
        }
        if (self.inventory_min_payloads != 0 and self.inventory_requested and self.receipt == null) try self.inventoryRetainedPayloads();
        if (self.stats.retained_payloads < self.inventory_min_payloads) self.incremental_inventory = false;
        self.debt_scheduling = experimentEnabled("ANTFLY_SOURCE_VECTOR_DEBT_SCHEDULING") and payload.ownershipEnabled();
        try self.prepareReadCatalog(&self.opened);
        self.publishReadView(try self.prepareReadPublication(&self.opened));
        if (self.incremental_inventory) try self.initializeInventory(experimentEnabled("ANTFLY_SOURCE_VECTOR_LAZY_INVENTORY"));
        // Existing tables always verify on their first maintenance turn.
        if (self.stats.retained_payloads == 0) self.last_mark_completed_ns = time.monotonicNs();
        if (@import("builtin").link_libc) {
            if (std.c.getenv("ANTFLY_SOURCE_VECTOR_SCAN_DUTY_PERCENT")) |raw| {
                const duty = std.fmt.parseInt(u8, std.mem.span(raw), 10) catch 0;
                if (duty <= 100) self.scan_duty_percent = duty;
            }
        }
        if (@import("builtin").link_libc) {
            if (std.c.getenv("ANTFLY_SOURCE_VECTOR_MARK_STEP_ROWS")) |raw|
                self.mark_step_rows = try std.fmt.parseInt(usize, std.mem.span(raw), 10);
            if (std.c.getenv("ANTFLY_SOURCE_VECTOR_MARK_STEP_US")) |raw|
                self.mark_step_ns = try std.math.mul(u64, try std.fmt.parseInt(u64, std.mem.span(raw), 10), std.time.ns_per_us);
        }
        self.group_commit = experimentEnabled("ANTFLY_SOURCE_VECTOR_GROUP_COMMIT");
        self.append_only = experimentEnabled("ANTFLY_SOURCE_VECTOR_APPEND_ONLY");
        self.selective_gc = self.append_only and experimentEnabled("ANTFLY_SOURCE_VECTOR_SELECTIVE_GC");
        if (!self.append_only) return;
        const directory = try @import("source_location_directory.zig").Directory.create(self.alloc);
        self.directory = directory;
        directory.owner = self.opened.store.directory_owner;
        directory.load(self.opened.store.storage, self.opened.store.root_dir) catch {};
        try directory.update(&self.opened, directory.generation > self.opened.store.manifest.?.latest_generation);
        self.opened.source_directory = directory;
    }

    fn refreshDirectory(self: *Store, rebuild: bool, persist: bool) void {
        const directory = self.directory orelse return;
        self.opened.source_directory = directory;
        directory.update(&self.opened, rebuild) catch return;
        if (persist and !self.read_only) {
            if (self.coalesce_directory) {
                directory.saveCoalesced(self.opened.store.storage, self.opened.store.root_dir) catch {};
            } else directory.save(self.opened.store.storage, self.opened.store.root_dir) catch {};
        }
    }

    fn configureLocationCache(self: *Store) !void {
        const raw = if (@import("builtin").link_libc) std.c.getenv("ANTFLY_SOURCE_VECTOR_LOCATION_CACHE_ENTRIES") else null;
        const text = if (raw) |value| std.mem.span(value) else return;
        const count = std.fmt.parseInt(usize, text, 10) catch return error.InvalidArgument;
        if (count != 0) self.location_cache = try native.ReferenceLocationCache.createWithPolicy(self.alloc, count, experimentEnabled("ANTFLY_SOURCE_VECTOR_ADAPTIVE_CACHE"));
    }

    pub const OpenPolicy = struct {
        protection: native.Protection = .{},
        checkpoint_receipts: bool = false,
        inventory_read_only: bool = true,
        managed_checkpoint: bool = false,
        cancellation: CancellationToken = .none,
        recovery_manager: ?*const resources.ResourceManager = null,
        pub fn fromEnvironment() OpenPolicy {
            return .{ .checkpoint_receipts = experimentEnabled("ANTFLY_SOURCE_VECTOR_GC_RECEIPTS") };
        }
    };

    pub fn openManaged(alloc: Allocator, manager: ?*resources.ResourceManager, storage: lsm.Storage, root: []const u8, read_only: bool) !Store {
        return openManagedWithPolicy(alloc, manager, storage, root, read_only, OpenPolicy.fromEnvironment());
    }

    pub fn openManagedWithPolicy(alloc: Allocator, manager: ?*resources.ResourceManager, storage: lsm.Storage, root: []const u8, read_only: bool, policy: OpenPolicy) !Store {
        const resource_manager = manager orelse return openWithPolicy(alloc, storage, root, read_only, preferredEncoding(), policy);
        const budget = try alloc.create(resources.BudgetedAllocator);
        errdefer alloc.destroy(budget);
        budget.* = resources.BudgetedAllocator.initReclaiming(resource_manager, .dense_source_payload_state, alloc, 1);
        errdefer budget.deinit();
        var store = try openWithPolicy(budget.threadSafeAllocator(), storage, root, read_only, preferredEncoding(), policy);
        errdefer store.deinit();
        if (store.location_cache) |cache| try cache.attachManager(alloc, resource_manager);
        store.preparation_alloc = alloc;
        store.preparation_manager = resource_manager;
        if (store.published) |view| view.opened.resource_manager = resource_manager;
        store.budget = budget;
        const limit = resource_manager.sliceStats(.dense_source_payload_state).hard_limit_bytes;
        if (limit != 0) store.wal_admission_bytes = @min(store.wal_admission_bytes, @max(256 * 1024, limit / 8));
        return store;
    }

    fn preferredEncoding() vector_block.Encoding {
        const raw = if (@import("builtin").link_libc) std.c.getenv("ANTFLY_HBC_VECTOR_BLOCK_ENCODING") else null;
        // Fresh stores use the qualified exact-mapped float32 path. Open
        // continues to honor the encoding in an existing manifest.
        const value = if (raw) |z| std.mem.span(z) else return .float32;
        return if (std.ascii.eqlIgnoreCase(value, "float16") or std.ascii.eqlIgnoreCase(value, "f16")) .float16 else .float32;
    }

    pub fn open(alloc: Allocator, storage: lsm.Storage, root: []const u8, read_only: bool) !Store {
        return openWithEncoding(alloc, storage, root, read_only, .float32);
    }

    fn openWithEncoding(alloc: Allocator, storage: lsm.Storage, root: []const u8, read_only: bool, encoding: vector_block.Encoding) !Store {
        return openWithPolicy(alloc, storage, root, read_only, encoding, OpenPolicy.fromEnvironment());
    }

    fn openWithPolicy(alloc: Allocator, storage: lsm.Storage, root: []const u8, read_only: bool, encoding: vector_block.Encoding, policy: OpenPolicy) !Store {
        var scope = if (policy.protection.directory) |parent| parent.deriveSourceVectors() orelse return error.LsmDirectoryIndexProtectionRequired else null;
        defer if (scope) |*key| key.deinit();
        var binding = policy.protection;
        binding.directory = if (scope) |*key| key else null;
        const sizing = try SegmentSizing.fromEnvironment();
        const snapshot_reads = experimentEnabled("ANTFLY_SOURCE_VECTOR_SNAPSHOT_READS");
        if (read_only) {
            var result: Store = .{ .alloc = alloc, .opened = try native.Store.openReaders(alloc, storage, root, binding, true, null), .read_only = true, .segment_sizing = sizing, .snapshot_reads = snapshot_reads, .checkpoint_receipts = policy.checkpoint_receipts, .ann_owner = if (policy.protection.directory) |parent| parent.* else null };
            errdefer result.deinit();
            if (policy.inventory_read_only and !try result.loadCheckpointReceipt() and !experimentEnabled("ANTFLY_SOURCE_VECTOR_INCREMENTAL_INVENTORY")) try result.inventoryRetainedPayloads();
            try result.configureLocationCache();
            try result.configureDirectory();
            return result;
        }
        var restart_trace = @import("benchmark_device_io.zig").RestartTrace.begin();
        const profile_open = @import("dense_perf_experiments.zig").enabled("ANTFLY_DB_OPEN_PROFILE");
        const start = if (profile_open) time.monotonicNs() else 0;
        const opened = blk: {
            const admission = native.OpenControl.recovery(policy.recovery_manager, policy.cancellation);
            var current = try native.Store.openForAdmission(alloc, storage, root, binding, false, null, admission);
            if (current.store.manifest != null) break :blk current;
            defer current.deinit();
            try policy.cancellation.check();
            try current.store.publishEmptyBase(1, 0, .{ .shard_count = if (sizing.target_bytes == 0) 128 else sizing.min_shards, .encoding = encoding });
            break :blk try native.Store.openForAdmission(alloc, storage, root, binding, false, null, admission);
        };
        var result: Store = .{ .alloc = alloc, .opened = opened, .read_only = false, .segment_sizing = sizing, .snapshot_reads = snapshot_reads, .checkpoint_receipts = policy.checkpoint_receipts, .ann_owner = if (policy.protection.directory) |parent| parent.* else null };
        errdefer result.deinit();
        const blocks_end = if (profile_open) time.monotonicNs() else 0;
        if (restart_trace) |*trace| trace.mark("source_blocks");
        try policy.cancellation.check();
        const has_receipt = try result.loadCheckpointReceipt();
        if (!has_receipt and !experimentEnabled("ANTFLY_SOURCE_VECTOR_INCREMENTAL_INVENTORY")) try result.inventoryRetainedPayloadsCancellable(policy.cancellation);
        result.background_checkpoint = @import("dense_perf_experiments.zig").enabledDefault("ANTFLY_SOURCE_VECTOR_BACKGROUND_CHECKPOINT", policy.managed_checkpoint);
        const inventory_end = if (profile_open) time.monotonicNs() else 0;
        if (restart_trace) |*trace| trace.mark("source_inventory");
        // This is the table's writable startup owner, before any builder can
        // reserve a generation. A clean liveness receipt must not hide files
        // left by a crash during an unpublished incremental copy.
        try policy.cancellation.check();
        _ = try result.opened.store.reclaimStartupFiles(.source);
        try policy.cancellation.check();
        const reclaim_end = if (profile_open) time.monotonicNs() else 0;
        if (restart_trace) |*trace| trace.mark("source_reclaim");
        try result.configureLocationCache();
        try result.configureDirectory();
        if (restart_trace) |*trace| trace.mark("source_directory");
        if (profile_open) {
            const directory_end = time.monotonicNs();
            var metadata_blocks: usize = 0;
            var compact_blocks: usize = 0;
            var compact_bytes: u64 = 0;
            for (result.opened.readers) |reader| {
                if (reader.compact.len != 0) metadata_blocks += 1;
                const bytes = reader.compact.len + reader.residentDigestBytes();
                if (bytes == 0) continue;
                compact_blocks += 1;
                compact_bytes += bytes;
            }
            std.log.info("source_vector_open_profile blocks={} receipt={} block_open_ns={} inventory_ns={} reclaim_ns={} directory_ns={} compact_blocks={} compact_bytes={} metadata_blocks={}", .{
                result.opened.readers.len, has_receipt, blocks_end -| start, inventory_end -| blocks_end, reclaim_end -| inventory_end, directory_end -| reclaim_end, compact_blocks, compact_bytes, metadata_blocks,
            });
        }
        return result;
    }

    const InventoryTotals = struct { count: u64, bytes: u64 };

    fn inventoryRetainedPayloads(self: *Store) !void {
        return self.inventoryRetainedPayloadsCancellable(.none);
    }

    fn inventoryRetainedPayloadsCancellable(self: *Store, cancellation: CancellationToken) !void {
        const totals = try self.physicalInventoryCancellable(&self.opened, cancellation);
        self.stats.retained_payloads = totals.count;
        self.stats.retained_payload_bytes = totals.bytes;
    }

    fn physicalInventory(self: *Store, opened: *const native.Opened) !InventoryTotals {
        return self.physicalInventoryCancellable(opened, .none);
    }

    fn physicalInventoryCancellable(self: *Store, opened: *const native.Opened, cancellation: CancellationToken) !InventoryTotals {
        const started = time.monotonicNs();
        defer self.stats.inventory_update_ns += time.monotonicNs() -| started;
        self.stats.inventory_updates += 1;
        return InventoryMerge.countCancellable(self.alloc, opened, &self.stats.inventory_rows_scanned, cancellation);
    }

    // Immutable blocks, the replay index and the persistent WAL tree are all
    // ordered by (hash, full key). Merge metadata without retaining a digest
    // per payload or reading the vector bodies. Count physical upserts even
    // when a later tombstone hides them from logical reads.
    const InventoryMerge = struct {
        const Wal = @import("vector_wal_view.zig");
        const Stream = union(enum) { block: usize, replay, tree };
        const Head = struct {
            stream: Stream,
            pos: usize,
            hash: u64,
            key: []const u8,
            dims: ?u32,

            fn order(_: void, a: Head, b: Head) std.math.Order {
                if (a.hash != b.hash) return std.math.order(a.hash, b.hash);
                return std.mem.order(u8, a.key, b.key);
            }

            fn block(opened: *const native.Opened, index: usize, pos: usize) Head {
                const row = opened.readers[index].sourceIdentityAt(pos);
                return .{ .stream = .{ .block = index }, .pos = pos, .hash = row.hash, .key = row.key, .dims = if (row.vector) row.dims else null };
            }
            fn wal(stream: Stream, pos: usize, row: Wal.Record) Head {
                return .{ .stream = stream, .pos = pos, .hash = row.key_hash, .key = row.key, .dims = if (row.kind == .upsert) row.dims else null };
            }
        };

        alloc: Allocator,
        opened: *const native.Opened,
        heads: std.PriorityQueue(Head, void, Head.order) = .empty,
        parents: std.ArrayList(*Wal.Node) = .empty,
        totals: InventoryTotals = .{ .count = 0, .bytes = 0 },
        cancellation: CancellationToken,

        fn count(alloc: Allocator, opened: *const native.Opened, rows_scanned: *u64) !InventoryTotals {
            return countCancellable(alloc, opened, rows_scanned, .none);
        }

        fn countCancellable(alloc: Allocator, opened: *const native.Opened, rows_scanned: *u64, cancellation: CancellationToken) !InventoryTotals {
            var m = InventoryMerge{ .alloc = alloc, .opened = opened, .cancellation = cancellation };
            defer m.heads.deinit(alloc);
            defer m.parents.deinit(alloc);
            if (opened.wal_order.items.len == 0 and opened.wal_tree == null) {
                // Shards have disjoint hash spaces. Most reopened stores have
                // a checkpointed WAL, so only one shard's cursors are needed.
                for (opened.shard_offsets[0 .. opened.shard_offsets.len - 1], opened.shard_offsets[1..]) |lo, hi| {
                    try cancellation.check();
                    if (hi == lo + 1) {
                        const reader = opened.readers[opened.reader_order[lo]];
                        if (reader.distinct_digest_vector_bytes) |bytes| {
                            m.totals.count += reader.count;
                            m.totals.bytes += bytes;
                            continue;
                        }
                    }
                    try m.addBlocks(opened.reader_order[lo..hi]);
                    try m.drain(rows_scanned);
                }
            } else {
                try m.addBlocks(opened.reader_order);
                try m.addReplay(0);
                try m.addTree(opened.wal_tree);
                try m.drain(rows_scanned);
            }
            return m.totals;
        }

        fn addBlocks(m: *InventoryMerge, readers: []const usize) !void {
            for (readers) |i| {
                try m.cancellation.check();
                if (m.opened.readers[i].count != 0) try m.heads.push(m.alloc, Head.block(m.opened, i, 0));
            }
        }

        fn addReplay(m: *InventoryMerge, pos: usize) !void {
            if (pos < m.opened.wal_order.items.len) {
                const row = m.opened.wal.records.items[m.opened.wal_order.items[pos]];
                try m.heads.push(m.alloc, Head.wal(.replay, pos, row));
            }
        }

        fn addTree(m: *InventoryMerge, root: ?*Wal.Node) !void {
            var next = root;
            while (next) |n| : (next = n.left) try m.parents.append(m.alloc, n);
            if (m.parents.getLastOrNull()) |n| try m.heads.push(m.alloc, Head.wal(.tree, 0, n.record));
        }

        fn drain(m: *InventoryMerge, rows_scanned: *u64) !void {
            var previous_key: []const u8 = &.{};
            var previous_dims: u32 = 0;
            var next_check: u10 = 0;
            while (m.heads.pop()) |head| {
                if (next_check == 0) try m.cancellation.check();
                next_check +%= 1;
                if (head.dims) |dims| {
                    if (head.key.len != @sizeOf(payload.Digest)) return error.InvalidVectorReference;
                    // The payload digest includes its envelope and dimensions.
                    if (std.mem.eql(u8, previous_key, head.key)) {
                        if (previous_dims != dims) return error.VectorReferenceIdentityMismatch;
                    } else {
                        previous_key = head.key;
                        previous_dims = dims;
                        m.totals.count += 1;
                        m.totals.bytes += @as(u64, dims) * 4;
                    }
                }
                switch (head.stream) {
                    .block => |i| {
                        rows_scanned.* += 1;
                        if (head.pos + 1 < m.opened.readers[i].count)
                            try m.heads.push(m.alloc, Head.block(m.opened, i, head.pos + 1));
                    },
                    .replay => try m.addReplay(head.pos + 1),
                    .tree => try m.addTree(m.parents.pop().?.right),
                }
            }
        }
    };

    pub fn deinit(self: *Store) void {
        std.debug.assert(self.active_sessions.load(.acquire) == 0);
        std.debug.assert(!self.checkpoint_running);
        if (self.published) |view| view.release();
        if (self.marking) |marking| marking.deinit(self.alloc);
        if (self.collection) |collection| collection.deinit(self.alloc);
        if (self.retiring) |retired| retired.deinit(self.alloc);
        self.inventory.deinit(self.alloc);
        self.opened.deinit();
        if (self.directory) |directory| directory.deinit();
        if (self.location_cache) |cache| cache.deinit();
        if (self.ann_reference_root) |root| self.alloc.free(root);
        if (self.ann_owner) |*parent| parent.deinit();
        if (self.ann_scopes) |scopes| self.alloc.free(scopes);
        if (self.budget) |budget| {
            const backing = budget.backing;
            budget.deinit();
            backing.destroy(budget);
        }
    }

    /// Query retention seals the current vector authority alongside primary
    /// and ANN checkpoints. Immutable blocks/extents are linked; only the
    /// active committed WAL is copied, within the caller's remaining budget.
    pub fn sealQuerySnapshot(self: *Store, io: std.Io, target: []const u8, remaining_wal: *u64, cancellation: @import("antfly_cancellation").CancellationToken) !u64 {
        while (true) {
            try cancellation.check();
            if (self.mutex.tryLock()) {
                defer self.mutex.unlock();
                if (try self.trySealQuerySnapshotLocked(io, target, remaining_wal, cancellation)) |bytes| return bytes;
            }
            try io.sleep(.fromMilliseconds(1), .awake);
        }
    }

    fn trySealQuerySnapshotLocked(self: *Store, io: std.Io, target: []const u8, remaining_wal: *u64, cancellation: @import("antfly_cancellation").CancellationToken) !?u64 {
        if (self.poisoned) return error.VectorPayloadStorePoisoned;
        try cancellation.check();
        const store = &self.opened.store;
        var manifest = store.manifest orelse return error.MissingVectorPayloadStore;
        var active_bytes = store.wal_committed_bytes - try manifest.sealed_wals.bytes();
        // Physical bytes cannot be smaller than this logical prefix. When it
        // already exceeds the budget, sealWal authenticates it during rollover.
        var active_wire = if (active_bytes > remaining_wal.*) active_bytes else try queryCutActiveWire(store, active_bytes);
        if (active_wire > remaining_wal.*) {
            // Rotation changes the append target. Like writers, wait only
            // while the publisher binds its final suffix, never for staging.
            if (self.checkpoint_publishing) return null;
            // Retain a large active WAL as an immutable extent instead of
            // copying it under the query-cut fence or rewriting all vectors.
            // Existing reader views remain valid across this authority update.
            _ = store.sealWal() catch |err| {
                self.setPoisoned(store.poisoned);
                return err;
            };
            manifest = store.manifest orelse return error.MissingVectorPayloadStore;
            active_bytes = store.wal_committed_bytes - try manifest.sealed_wals.bytes();
            active_wire = try queryCutActiveWire(store, active_bytes);
        }
        remaining_wal.* = std.math.sub(u64, remaining_wal.*, active_wire) catch return error.QueryCandidateBudgetExceeded;
        const paths = @import("antfly_runtime_fs").fs_paths;
        const backup = @import("db/native_backup.zig");
        try paths.createDirPathPortable(io, target);
        var total: u64 = 0;
        for (manifest.segments) |segment| {
            try cancellation.check();
            const source_path = try native.checkpointBlockPathAlloc(self.alloc, store.root_dir, segment.generation, segment.shard_id);
            defer self.alloc.free(source_path);
            const target_path = try native.checkpointBlockPathAlloc(self.alloc, target, segment.generation, segment.shard_id);
            defer self.alloc.free(target_path);
            try std.Io.Dir.hardLink(.cwd(), source_path, .cwd(), target_path, io, .{});
            total = std.math.add(u64, total, (try backup.statRegularFile(io, target_path)).size) catch return error.FileTooBig;
        }
        for (manifest.sealed_wals.items[0..manifest.sealed_wals.count]) |extent| {
            try cancellation.check();
            const source_path = try native.checkpointWalPathAlloc(self.alloc, store.root_dir, extent.generation);
            defer self.alloc.free(source_path);
            const target_path = try native.checkpointWalPathAlloc(self.alloc, target, extent.generation);
            defer self.alloc.free(target_path);
            try std.Io.Dir.hardLink(.cwd(), source_path, .cwd(), target_path, io, .{});
            const wire = try store.walWireBytes(target_path, extent.generation, extent.committed_bytes, true);
            if ((try backup.statRegularFile(io, target_path)).size != wire) return error.SourceFileChanged;
            total = std.math.add(u64, total, wire) catch return error.FileTooBig;
        }
        const source_wal = try native.checkpointWalPathAlloc(self.alloc, store.root_dir, store.wal_generation);
        defer self.alloc.free(source_wal);
        const target_wal = try native.checkpointWalPathAlloc(self.alloc, target, store.wal_generation);
        defer self.alloc.free(target_wal);
        if ((try backup.statRegularFile(io, source_wal)).size != active_wire) return error.SourceFileChanged;
        total = std.math.add(u64, total, try backup.copyFileDurableCancellableWithSink(io, source_wal, target_wal, cancellation, null)) catch return error.FileTooBig;
        manifest.wal_generation = store.wal_generation;
        manifest.wal_committed_bytes = store.wal_committed_bytes;
        const bytes = try store.encodeManifest(self.alloc, manifest);
        defer self.alloc.free(bytes);
        const current = try std.fs.path.join(self.alloc, &.{ target, "CURRENT" });
        defer self.alloc.free(current);
        total = std.math.add(u64, total, try backup.writeFileDurable(io, current, bytes)) catch return error.FileTooBig;
        try paths.syncDirPortable(io, target);
        return total;
    }

    fn queryCutActiveWire(store: *const native.Store, logical: u64) !u64 {
        if (store.directoryScope() == null) return logical;
        const path = try native.checkpointWalPathAlloc(store.alloc, store.root_dir, store.wal_generation);
        defer store.alloc.free(path);
        return store.activeWalWireBytes(path, logical);
    }

    /// Immutable ANN leases share native blocks and persistent WAL nodes.
    /// Queries never acquire the source writer mutex or reassemble envelopes.
    pub fn snapshot(self: *Store, alloc: Allocator) !native.Opened {
        if (self.usesPublishedReads()) {
            const view = try self.acquireReadView(null);
            defer view.release();
            var lease = try view.opened.clone(alloc);
            // Native catalog clones deliberately omit table-owned hints.
            // Bind the cache at the same ownership boundary as writer snapshots;
            // its entries still validate generation/shard against this lease.
            lease.reference_location_cache = self.location_cache;
            return lease;
        }
        self.lock();
        defer self.mutex.unlock();
        if (self.poisoned) return error.VectorPayloadStorePoisoned;
        var lease = try self.opened.clone(alloc);
        self.recordCatalogSuccessor();
        lease.reference_location_cache = self.location_cache;
        return lease;
    }

    fn acquireReadView(self: *Store, timings: ?*payload.DenseReadStats) !*ReadView {
        const started = time.monotonicNs();
        self.lockPublication();
        const locked = time.monotonicNs();
        defer {
            self.publication_mutex.unlock();
            if (timings) |stats| {
                stats.lock_wait_ns += locked -| started;
                stats.locked_ns += time.monotonicNs() -| locked;
            }
        }
        if (self.published_poisoned) return error.VectorPayloadStorePoisoned;
        const view = self.published orelse return error.MissingVectorPayloadReadView;
        _ = self.read_stats.catalog_metadata_bytes_shared.fetchAdd(view.opened.catalogMetadataBytes(), .monotonic);
        return view.retain();
    }

    fn recordCatalogSuccessor(self: *Store) void {
        const bytes = self.opened.catalogMetadataBytes();
        if (self.opened.shared_catalog != null) {
            self.stats.catalog_metadata_bytes_shared += bytes;
        } else self.stats.catalog_metadata_bytes_copied += bytes;
    }

    pub fn interface(self: *Store) payload.Store {
        const normal: payload.Store.VTable = .{ .retain = retain, .release = release, .prepare = prepare, .prepare_without_checkpoint = prepareWithoutCheckpoint, .resolve = resolve, .resolve_dense_batch = resolveDenseBatch, .unresolved_commit = unresolvedCommit };
        const scheduled: payload.Store.VTable = .{ .retain = retain, .release = release, .prepare = prepare, .prepare_without_checkpoint = prepareWithoutCheckpoint, .resolve = resolve, .resolve_dense_batch = resolveDenseBatch, .unresolved_commit = unresolvedCommit, .retired_payloads = retiredPayloads };
        return .{ .ptr = self, .vtable = if (self.debt_scheduling) &scheduled else &normal };
    }

    fn cast(ptr: *anyopaque) *Store {
        return @ptrCast(@alignCast(ptr));
    }
    fn lock(self: *Store) void {
        self.mutex.lock();
    }
    fn retain(ptr: *anyopaque) void {
        const self = cast(ptr);
        _ = self.active_sessions.fetchAdd(1, .acq_rel);
        // This completes before the caller can select its primary snapshot.
        // GC checks the epoch across selecting its own primary cut.
        _ = self.session_start_epoch.fetchAdd(1, .acq_rel);
    }
    fn release(ptr: *anyopaque) void {
        const self = cast(ptr);
        const previous = self.active_sessions.fetchSub(1, .acq_rel);
        std.debug.assert(previous > 0);
    }

    fn retiredPayloads(ptr: *anyopaque, bytes: u64) void {
        const self = cast(ptr);
        self.lock();
        defer self.mutex.unlock();
        self.obsolete_debt +|= bytes;
    }

    fn unresolvedCommit(ptr: *anyopaque) void {
        const self = cast(ptr);
        self.lock();
        defer self.mutex.unlock();
        // Primary replay on reopen resolves the outcome. Until then, today's
        // visible primary tip is not proof that this payload is unreachable.
        self.stats.unresolved_primary_commits += 1;
    }

    fn prepare(ptr: *anyopaque, prepared: []const payload.Prepared) !void {
        const self = cast(ptr);
        _ = self.prepare_requests.fetchAdd(1, .monotonic);
        if (!self.group_commit) return self.prepareBatch(prepared);
        var request: PrepareRequest = .{ .prepared = prepared };
        self.queueLock();
        if (self.prepare_tail) |tail| tail.next = &request else self.prepare_head = &request;
        self.prepare_tail = &request;
        if (!self.prepare_running) {
            self.prepare_running = true;
            request.state.store(1, .release);
        }
        self.prepare_queue_mutex.unlock();
        while (true) {
            switch (request.state.load(.acquire)) {
                1 => {
                    // No timer weakens latency or durability. Arrivals during
                    // the prior durable append share the next bounded batch.
                    self.queueLock();
                    const first = self.prepare_head.?;
                    var last = first;
                    var count = first.prepared.len;
                    var requests: usize = 1;
                    while (last.next) |next| {
                        if (requests >= 32 or count + next.prepared.len > 256) break;
                        count += next.prepared.len;
                        requests += 1;
                        last = next;
                    }
                    self.prepare_head = last.next;
                    last.next = null;
                    if (self.prepare_head == null) self.prepare_tail = null;
                    self.prepare_queue_mutex.unlock();
                    const outcome: ?anyerror = batch: {
                        // Waiters retain their inputs until they are notified.
                        // A lone request needs no combined array or copy.
                        if (requests == 1) {
                            self.prepareBatch(first.prepared) catch |err| break :batch err;
                            break :batch null;
                        }
                        const items = self.preparation_alloc.alloc(payload.Prepared, count) catch |err| break :batch err;
                        defer self.preparation_alloc.free(items);
                        var pos: usize = 0;
                        var current: ?*PrepareRequest = first;
                        while (current) |part| : (current = part.next) {
                            @memcpy(items[pos..][0..part.prepared.len], part.prepared);
                            pos += part.prepared.len;
                        }
                        self.prepareBatch(items) catch |err| break :batch err;
                        break :batch null;
                    };
                    // Detach all waiter pointers before waking them; their
                    // stack frames may disappear immediately on notification.
                    var current: ?*PrepareRequest = first;
                    while (current) |part| {
                        const next = part.next;
                        part.err = outcome;
                        part.state.store(2, .release);
                        current = next;
                    }
                    self.queueLock();
                    if (self.prepare_head) |next| next.state.store(1, .release) else self.prepare_running = false;
                    self.prepare_queue_mutex.unlock();
                    if (outcome) |err| return err;
                    return;
                },
                2 => return if (request.err) |err| err else {},
                else => @import("antfly_platform").time.yieldNow(),
            }
        }
    }

    fn queueLock(self: *Store) void {
        while (!self.prepare_queue_mutex.tryLock()) @import("antfly_platform").time.yieldNow();
    }

    /// Cancelling unpublished work retains every preparation in the WAL.
    /// An active scanner owns its cursor until it rejoins; callers must defer
    /// admission rather than free its state or wait while holding this lock.
    fn discardCollectionForPressureLocked(self: *Store) bool {
        if (self.marking) |marking| {
            if (marking.running) {
                marking.cancel_requested = true;
                return false;
            }
            marking.deinit(self.alloc);
            self.marking = null;
            self.stats.collection_deferrals += 1;
        }
        if (self.collection) |collection| {
            if (collection.publication_attempted or collection.validation_running) return false;
            collection.deinit(self.alloc);
            self.collection = null;
            self.stats.collection_deferrals += 1;
        }
        return true;
    }

    fn reservePreparationLocked(self: *Store, record_count: usize, payload_bytes: u64, allow_checkpoint: bool) !?resources.BudgetedAllocator.ScratchReservation {
        const budget = self.budget orelse return null;
        // Eligibility already totals float32 payload bytes. Reuse that total
        // instead of scanning every record again. This is the same admission
        // bound: three payload copies, per-record metadata, and maintenance.
        const payload_size = std.math.cast(usize, payload_bytes) orelse return error.Overflow;
        const bytes = try std.math.add(usize, 2 * 1024 * 1024, try std.math.add(
            usize,
            try std.math.mul(usize, payload_size, 3),
            try std.math.mul(usize, record_count, 2048),
        ));
        return budget.reserveScratch(bytes) catch |err| {
            if (err != error.ResourceBudgetExceeded or !self.discardCollectionForPressureLocked()) return err;
            if (!allow_checkpoint and (self.checkpoint_running or self.walNeedsAdmissionCheckpoint())) return error.VectorPayloadAdmissionPending;
            if (self.checkpoint_running) self.waitCheckpointLocked();
            if (self.poisoned) return error.VectorPayloadStorePoisoned;
            // A cancelled mark no longer prevents flushing its growing WAL.
            if (self.walNeedsAdmissionCheckpoint()) try self.checkpointLocked(false);
            return try budget.reserveScratch(bytes);
        };
    }

    fn walAtCheckpointTarget(self: *const Store) bool {
        // Repeated seals with a small remaining budget can exhaust the
        // extent directory well before the normal byte watermark.
        return self.opened.store.walExtentPressure() or
            (self.opened.store.wal_has_mutations and self.opened.store.wal_committed_bytes >= self.wal_admission_bytes);
    }

    fn walNeedsAdmissionCheckpoint(self: *const Store) bool {
        // Background scheduling changes who performs the checkpoint, not its
        // target run size. Give the maintenance owner the existing bounded
        // overlap window before a writer must perform the work itself.
        if (!self.background_checkpoint) return self.walAtCheckpointTarget();
        const limit = self.wal_admission_bytes + @max(16 * 1024, self.wal_admission_bytes / 4);
        return self.opened.store.wal_has_mutations and self.opened.store.wal_committed_bytes >= limit;
    }

    fn collectPreparationLocked(
        self: *Store,
        prepared: []const payload.Prepared,
        decoded: ?[][]const f32,
        eligibility_alloc: Allocator,
        scratch: Allocator,
        metadata: *PreparationMetadata,
        bytes: *u64,
        added_payloads: *u64,
        added_bytes: *u64,
    ) !void {
        const records = &metadata.records;
        for (prepared, 0..) |*item, item_index| {
            // Eligibility proves identity and exact-payload availability under
            // this Opened lease; it is not an integrity scrub. Avoid touching
            // immutable payload bytes just to reuse a durable identity. Reads
            // and GC copies still verify payload/residual CRCs before use.
            const found = try self.opened.locateHashed(&item.reference.digest, vector_block.keyHash(&item.reference.digest), std.math.maxInt(u64), null);
            if (found == .vector) {
                verifyLiveLocatedValue(found.vector, item.reference.dims) catch |err| {
                    if (err == error.MissingCommittedVectorPayload) return error.VectorReferenceIdentityMismatch;
                    return err;
                };
                // A retry can select an orphan omitted from the initial mark.
                // Re-append it once after the cut so base+WAL retains it.
                if (self.collection) |collection| {
                    if (collection.live.contains(item.reference.digest) or collection.tail.contains(item.reference.digest)) continue;
                } else if (self.marking) |marking| {
                    if (marking.tail.contains(item.reference.digest) or (!marking.running and marking.live.contains(item.reference.digest))) continue;
                    if (self.rescue_reappends) {
                        if (marking.rescued.contains(item.reference.digest)) continue;
                        // Rescue receipts are rebuildable state. Grow only for
                        // a unique rescue, before any durable append.
                        try marking.rescued.put(eligibility_alloc, item.reference.digest, item.reference.dims);
                        self.stats.deduplicated_reappend_payloads += 1;
                        self.stats.deduplicated_reappend_bytes += @as(u64, item.reference.dims) * 4;
                        continue;
                    }
                } else continue;
            }
            if (!try metadata.claim(item.reference.digest)) continue;
            errdefer _ = metadata.seen.remove(item.reference.digest);
            const vector = if (decoded) |vectors| vectors[item_index] else (try codec.denseEmbeddingVectorView(item.artifact)) orelse try codec.decodeDenseEmbeddingAlloc(scratch, item.artifact);
            try records.append(metadata.alloc, .{
                .kind = .upsert,
                .key = &item.reference.digest,
                .source_sequence = 0, // Assigned after admission/checkpoint.
                .revision = 1,
                .vector = vector,
            });
            bytes.* = try std.math.add(u64, bytes.*, try std.math.mul(u64, vector.len, 4));
            if (found != .vector) {
                added_payloads.* += 1;
                added_bytes.* += vector.len * 4;
            }
        }
    }

    fn prepareWithoutCheckpoint(ptr: *anyopaque, prepared: []const payload.Prepared) !void {
        const self = cast(ptr);
        _ = self.prepare_requests.fetchAdd(1, .monotonic);
        return self.prepareBatchMode(prepared, false);
    }

    fn prepareBatch(self: *Store, prepared: []const payload.Prepared) !void {
        return self.prepareBatchMode(prepared, true);
    }

    fn prepareBatchMode(self: *Store, prepared: []const payload.Prepared, allow_checkpoint: bool) !void {
        const saved_origin = resources.LinkedAllocationProbe.enter(.source);
        defer saved_origin.leave();
        if (self.read_only) return error.ReadOnly;
        @import("db/write_stall_trace.zig").sourcePhase("source_capacity_check");
        const reserve = self.migration_disk_reserve.load(.acquire);
        if (reserve != 0) {
            var bytes: u64 = 0;
            for (prepared) |item| bytes +|= @as(u64, item.artifact.len) *| 8;
            const capacity = try @import("antfly_platform").filesystem.capacity(self.opened.store.root_dir);
            if (capacity.available_bytes < reserve +| bytes) return error.VectorMigrationDiskReserve;
        }
        // Decode independent artifact envelopes before entering source writer
        // exclusion. Each request has its own allocator reservation.
        @import("db/write_stall_trace.zig").sourcePhase("source_decode");
        var local_budget: ?resources.BudgetedAllocator = if (self.group_commit and self.preparation_manager != null)
            resources.BudgetedAllocator.initReclaiming(self.preparation_manager.?, .dense_source_payload_state, self.preparation_alloc, 1)
        else
            null;
        defer if (local_budget) |*budget| budget.deinit();
        var decode_arena = std.heap.ArenaAllocator.init(if (local_budget) |*budget| budget.allocator() else self.preparation_alloc);
        defer decode_arena.deinit();
        const decode_started = time.monotonicNs();
        var view_buffer_storage: [2048]u8 align(@alignOf(std.c.max_align_t)) = undefined;
        var view_buffer: std.heap.BufferFirstAllocator = .init(&view_buffer_storage, if (local_budget) |*budget| budget.allocator() else self.preparation_alloc);
        const view_alloc = view_buffer.allocator();
        const decoded = if (self.group_commit) try view_alloc.alloc([]const f32, prepared.len) else null;
        defer if (decoded) |vectors| view_alloc.free(vectors);
        if (decoded) |vectors| for (prepared, vectors) |item, *vector| {
            vector.* = (try codec.denseEmbeddingVectorView(item.artifact)) orelse try codec.decodeDenseEmbeddingAlloc(decode_arena.allocator(), item.artifact);
        };
        const lock_started = time.monotonicNs();
        @import("db/write_stall_trace.zig").sourcePhase("source_admission");
        var wake: ?CheckpointWake = null;
        defer if (wake) |target| target.notify(target.ptr);
        if (allow_checkpoint) {
            self.lock();
        } else if (!self.mutex.tryLock()) {
            return error.VectorPayloadAdmissionPending;
        }
        defer self.mutex.unlock();
        @import("db/write_stall_trace.zig").sourcePhase("source_locked");
        // Checkpoint publication preserves all durable identities. A retry
        // whose references already exist consumes no suffix capacity. GC
        // and migration still require the normal rescue/admission protocol.
        if (self.checkpointBlocksAppend() and !self.poisoned and self.marking == null and
            self.collection == null and self.migration_temporary_limit.load(.acquire) == 0)
        {
            for (prepared) |item| {
                const found = try self.opened.locateHashed(&item.reference.digest, vector_block.keyHash(&item.reference.digest), std.math.maxInt(u64), null);
                if (found != .vector) break;
                verifyLiveLocatedValue(found.vector, item.reference.dims) catch break;
            } else {
                self.stats.prepare_batches += 1;
                return;
            }
        }
        @import("db/write_stall_trace.zig").sourcePhase("source_checkpoint_admission");
        if (!allow_checkpoint and self.checkpointBlocksAppend()) return error.VectorPayloadAdmissionPending;
        self.waitWriteAdmissionLocked();
        @import("db/write_stall_trace.zig").sourcePhase("source_prepare");
        if (self.poisoned) return error.VectorPayloadStorePoisoned;
        const limit = self.migration_temporary_limit.load(.acquire);
        if (limit != 0) {
            var retained = self.stats.retained_payload_bytes;
            for (prepared) |item| retained +|= item.artifact.len;
            if (retained > limit / 8) return error.VectorMigrationTemporaryBudgetExceeded;
        }
        const started = time.monotonicNs();
        self.stats.prepare_lock_wait_ns += started -| lock_started;
        if (self.group_commit) self.stats.decode_outside_lock_ns += lock_started -| decode_started;
        self.stats.prepare_batches += 1;
        defer self.stats.preparation_ns += time.monotonicNs() -| started;
        var failure_tracker: ?resources.BudgetedAllocator.FailureTrackingAllocator = if (self.budget) |budget|
            if (self.alloc.ptr == @as(*anyopaque, @ptrCast(budget))) .{ .owner = budget } else null
        else
            null;
        const eligibility_alloc = if (failure_tracker) |*tracker| tracker.allocator() else self.alloc;
        var arena = std.heap.ArenaAllocator.init(eligibility_alloc);
        defer arena.deinit();
        const scratch = arena.allocator();
        var metadata_buffer_storage: [2048]u8 align(@alignOf(std.c.max_align_t)) = undefined;
        var metadata_buffer: std.heap.BufferFirstAllocator = .init(&metadata_buffer_storage, eligibility_alloc);
        const metadata_alloc = metadata_buffer.allocator();
        var metadata: PreparationMetadata = .{ .alloc = metadata_alloc };
        defer metadata.deinit();
        const records = &metadata.records;
        var bytes: u64 = 0;
        var added_payloads: u64 = 0;
        var added_bytes: u64 = 0;
        var scratch_reservation: ?resources.BudgetedAllocator.ScratchReservation = null;
        defer if (scratch_reservation) |reservation| reservation.release();
        var retried_pressure = false;
        eligibility: while (true) {
            bytes = 0;
            added_payloads = 0;
            added_bytes = 0;
            records.clearRetainingCapacity();
            metadata.seen.clearRetainingCapacity();
            _ = arena.reset(.retain_capacity);
            if (failure_tracker) |*tracker| tracker.last_failure = null;
            const collected = self.collectPreparationLocked(prepared, decoded, eligibility_alloc, scratch, &metadata, &bytes, &added_payloads, &added_bytes);
            collected catch |err| {
                const admission_denied = if (failure_tracker) |tracker| tracker.last_failure == .admission else false;
                if (err != error.OutOfMemory or !admission_denied) return err;
                if (retried_pressure or !self.discardCollectionForPressureLocked()) return error.ResourceBudgetExceeded;
                retried_pressure = true;
                // Return staged capacity and spare credits before one fresh
                // attempt. A running scanner is cancelled without freeing it.
                metadata.deinit();
                metadata_buffer.fixed_buffer_allocator.reset();
                metadata = .{ .alloc = metadata_alloc };
                _ = arena.reset(.free_all);
                _ = self.budget.?.releaseUnusedCreditThreadSafe();
                continue :eligibility;
            };
            if (records.items.len == 0) return;
            // Eligibility metadata and decoded vectors are already charged by
            // self.alloc. Admit encoding/publication only for unique writes; a
            // durable-only retry does not need checkpoint or publication scratch.
            // The checkpoint threshold is a bound during marking as well. A mark
            // is retryable from a newer cut; an ever-growing resident WAL is not.
            if (self.walAtCheckpointTarget() and (self.marking != null or self.collection != null)) {
                if (!self.discardCollectionForPressureLocked()) {
                    // The scanner rejoins without DB.apply. Give it one bounded
                    // suffix window to cancel; do not wait under a primary write
                    // transaction or reject ordinary overlap at the soft bound.
                    const hard_wal_limit = self.wal_admission_bytes + @max(16 * 1024, self.wal_admission_bytes / 4);
                    if (self.opened.store.wal_committed_bytes >= hard_wal_limit) return error.ResourceBudgetExceeded;
                }
            }
            // Admission can wait for or perform an unlocked checkpoint. Rebuild
            // eligibility if another writer/publication changed the source while
            // SourceLock was released; counts and rescue decisions must reflect
            // the authoritative view that will receive this append.
            const prior_sequence = self.opened.store.covered_source_sequence;
            const prior_generation = self.opened.store.manifest.?.latest_generation;
            const prior_epoch = self.checkpoint_epoch.load(.acquire);
            @import("db/write_stall_trace.zig").sourcePhase("source_reserve");
            if (!allow_checkpoint and self.walNeedsAdmissionCheckpoint()) return error.VectorPayloadAdmissionPending;
            scratch_reservation = try self.reservePreparationLocked(records.items.len, bytes, allow_checkpoint);
            if (self.walNeedsAdmissionCheckpoint()) {
                @import("db/write_stall_trace.zig").sourcePhase("source_checkpoint");
                try self.checkpointLocked(false);
                @import("db/write_stall_trace.zig").sourcePhase("source_checkpoint_done");
            }
            if (self.opened.store.covered_source_sequence != prior_sequence or
                self.opened.store.manifest.?.latest_generation != prior_generation or
                self.checkpoint_epoch.load(.acquire) != prior_epoch)
            {
                if (scratch_reservation) |reservation| reservation.release();
                scratch_reservation = null;
                continue;
            }
            break;
        }
        const sequence = try std.math.add(u64, self.opened.store.covered_source_sequence, 1);
        for (records.items) |*record| record.source_sequence = sequence;
        // Post-append updates must remain infallible. Reserve from the actual
        // eligible unique records, after durable/duplicate short-circuiting.
        const additions = std.math.cast(u32, records.items.len) orelse return error.Overflow;
        if (self.collection) |collection| try collection.tail.ensureUnusedCapacity(additions);
        if (self.marking) |marking| {
            try marking.tail.ensureUnusedCapacity(additions);
            if (marking.running) try marking.pending_tail.ensureUnusedCapacity(self.alloc, records.items.len);
        }
        var encoded = try self.opened.store.encodeBatch(try self.opened.store.nextBatchId(), records.items, sequence);
        defer encoded.deinit();
        var successor = try self.opened.prepareWalSuccessor(self.alloc, &encoded, true);
        errdefer successor.deinit();
        const publication = try self.prepareReadPublication(&successor);
        errdefer if (publication) |view| view.release();
        self.recordCatalogSuccessor();
        // Update this rebuildable cache before durability too. If admission or
        // publication fails, discard it and rebuild from the authoritative view.
        errdefer if (self.delta_inventory) self.inventory.deinit(self.alloc);
        if (self.incremental_inventory and self.delta_inventory and self.inventory.initialized) {
            const inventory_started = time.monotonicNs();
            defer self.stats.inventory_update_ns += time.monotonicNs() -| inventory_started;
            for (records.items) |record| try self.inventory.addWal(self.alloc, record.key, @intCast(record.vector.len), encoded.last_committed_batch.?);
        }
        // Prepare all reader allocations before the durable append. This sync
        // establishes payload durability before ANY subsequent primary commit
        // or asynchronous primary checkpoint can persist its reference.
        @import("db/write_stall_trace.zig").sourcePhase("source_wal_sync");
        const append_started = time.monotonicNs();
        const was_at_checkpoint_target = self.walAtCheckpointTarget();
        self.opened.store.appendEncodedBatch(&encoded, records.items, .{ .sync = true }) catch |err| {
            self.setPoisoned(self.opened.store.poisoned);
            return err;
        };
        @import("db/write_stall_trace.zig").sourcePhase("source_wal_synced");
        self.stats.durable_append_ns += time.monotonicNs() -| append_started;
        self.opened.deinit();
        self.opened = successor;
        self.publishReadView(publication);
        // An idle maintenance worker can be asleep while a write burst
        // crosses the soft bound. Wake once per crossing, outside SourceLock.
        if (self.background_checkpoint and !was_at_checkpoint_target and self.walAtCheckpointTarget())
            wake = self.checkpoint_wake;
        if (self.collection) |collection| {
            for (records.items) |record| collection.tail.putAssumeCapacity(record.key[0..32].*, @intCast(record.vector.len));
        }
        if (self.marking) |marking| {
            for (records.items) |record| {
                marking.tail.putAssumeCapacity(record.key[0..32].*, @intCast(record.vector.len));
                if (marking.running) marking.pending_tail.appendAssumeCapacity(record.key[0..32].*);
            }
        }
        self.stats.retained_payloads += added_payloads;
        self.stats.retained_payload_bytes += added_bytes;
        self.stats.prepared_payloads += records.items.len;
        self.stats.prepared_payload_bytes += bytes;
        self.stats.wal_bytes_written += encoded.bytes().len;
    }

    fn resolve(ptr: *anyopaque, alloc: Allocator, key: []const u8, reference: payload.Reference) ![]u8 {
        const self = cast(ptr);
        if (self.usesPublishedReads()) {
            const started = time.monotonicNs();
            // Select the immutable source view after the primary reference.
            // Retention and completion neither allocate nor acquire SourceLock.
            const view = try self.acquireReadView(null);
            defer view.release();
            const result = try resolveFrom(&view.opened, alloc, key, reference);
            _ = self.read_stats.snapshot_read_ns.fetchAdd(time.monotonicNs() -| started, .monotonic);
            self.countRead(1, @as(usize, reference.dims) * 4);
            return result;
        }
        self.lock();
        defer self.mutex.unlock();
        if (self.poisoned) return error.VectorPayloadStorePoisoned;
        const result = try resolveFrom(&self.opened, alloc, key, reference);
        self.countRead(1, @as(usize, reference.dims) * 4);
        return result;
    }

    fn resolveDenseBatch(ptr: *anyopaque, reads: []const payload.DenseRead, dims: usize, vectors: []f32, io: ?std.Io) !payload.DenseReadStats {
        if (dims == 0 or vectors.len != try std.math.mul(usize, reads.len, dims)) return error.InvalidVectorDimensions;
        const self = cast(ptr);
        var lease_fallbacks: u64 = 0;
        if (self.usesPublishedReads() and reads.len <= 32) {
            if (try self.resolveDensePositionalBatch(reads, dims, vectors, io)) |stats| return stats;
            lease_fallbacks = 1;
        }
        const started = time.monotonicNs();
        self.lock();
        const locked = time.monotonicNs();
        defer self.mutex.unlock();
        if (self.poisoned) return error.VectorPayloadStorePoisoned;
        var buffer: native.ExactReadBuffer = .{};
        defer buffer.deinit(self.alloc);
        for (reads, 0..) |read, i| {
            if (read.reference.dims != dims) return error.InvalidVectorDimensions;
            const found = try buffer.getDigest(&self.opened, self.alloc, &read.reference.digest);
            if (found != .vector) return error.MissingCommittedVectorPayload;
            if (found.vector.dims != dims) return error.VectorReferenceIdentityMismatch;
            const destination = vectors[i * dims ..][0..dims];
            const exact = try found.vector.decodeExactInto(destination);
            // decodeExactInto may borrow aligned float32 storage.
            if (exact.ptr != destination.ptr) @memcpy(destination, exact);
            try read.reference.validateVector(read.key, destination);
        }
        self.countRead(reads.len, vectors.len * @sizeOf(f32));
        return .{
            .batches = 1,
            .vectors = reads.len,
            .bytes = vectors.len * @sizeOf(f32),
            .lock_wait_ns = locked -| started,
            .locked_ns = time.monotonicNs() -| locked,
            .lease_fallbacks = lease_fallbacks,
        };
    }

    /// Float32 output doubles as positional-read scratch. The immutable lease
    /// keeps file and WAL views alive after the source writer lock retires;
    /// every payload still passes native CRC and complete artifact identity.
    /// Retaining the published view requires no allocation or writer lock.
    fn resolveDensePositionalBatch(self: *Store, reads: []const payload.DenseRead, dims: usize, vectors: []f32, io: ?std.Io) !?payload.DenseReadStats {
        var timings: payload.DenseReadStats = .{};
        const view = try self.acquireReadView(&timings);
        defer view.release();
        const lease = &view.opened;
        if (!self.positional_batch_reads or lease.payloadEncoding() != .float32) {
            var buffer: native.ExactReadBuffer = .{};
            defer buffer.deinit(self.alloc);
            for (reads, 0..) |read, i| {
                if (read.reference.dims != dims) return error.InvalidVectorDimensions;
                const found = try buffer.getDigest(lease, self.alloc, &read.reference.digest);
                if (found != .vector) return error.MissingCommittedVectorPayload;
                if (found.vector.dims != dims) return error.VectorReferenceIdentityMismatch;
                const destination = vectors[i * dims ..][0..dims];
                const exact = try found.vector.decodeExactInto(destination);
                if (exact.ptr != destination.ptr) @memcpy(destination, exact);
                try read.reference.validateVector(read.key, destination);
            }
            self.countRead(reads.len, vectors.len * @sizeOf(f32));
            timings.batches = 1;
            timings.vectors = reads.len;
            timings.bytes = vectors.len * @sizeOf(f32);
            return timings;
        }
        var requests: [32]native.ExactReadRequest = undefined;
        for (reads, 0..) |read, i| {
            if (read.reference.dims != dims) return error.InvalidVectorDimensions;
            const found = try lease.locateHashed(&read.reference.digest, vector_block.keyHash(&read.reference.digest), std.math.maxInt(u64), 1);
            if (found != .vector) return error.MissingCommittedVectorPayload;
            const required = try found.vector.exactScratchBytes();
            if (required > dims * @sizeOf(f32)) return error.InvalidVectorDimensions;
            requests[i] = .{ .located = found.vector, .scratch = std.mem.sliceAsBytes(vectors[i * dims ..][0..dims]) };
        }
        const physical = try lease.readExactIntoBatch(io, requests[0..reads.len]);
        for (requests[0..reads.len], reads, 0..) |request, read, i| {
            if (request.err) |err| return err;
            const value = request.value orelse return error.MissingCommittedVectorPayload;
            if (value.dims != dims) return error.VectorReferenceIdentityMismatch;
            const destination = vectors[i * dims ..][0..dims];
            const exact = value.vectorView() orelse try value.decodeExactInto(destination);
            if (exact.ptr != destination.ptr) @memcpy(destination, exact);
            try read.reference.validateVector(read.key, destination);
        }
        self.countRead(reads.len, vectors.len * @sizeOf(f32));
        timings.batches = 1;
        timings.vectors = reads.len;
        timings.bytes = vectors.len * @sizeOf(f32);
        timings.positional_batches = 1;
        timings.positional_bytes = physical.physical_bytes;
        inline for (comptime std.meta.fieldNames(native.ReadDispatchStats)) |reflected_name| {
            @field(timings, "read_" ++ reflected_name) = @field(physical.dispatch, reflected_name);
        }
        return timings;
    }

    fn resolveFrom(opened: *const native.Opened, alloc: Allocator, key: []const u8, reference: payload.Reference) ![]u8 {
        var buffer: native.ExactReadBuffer = .{};
        defer buffer.deinit(alloc);
        const found = try buffer.getDigest(opened, alloc, &reference.digest);
        if (found != .vector) return error.MissingCommittedVectorPayload;
        const value = found.vector;
        if (value.dims != reference.dims) return error.VectorReferenceIdentityMismatch;
        const result = try alloc.alloc(u8, codec.header_len + 4 + @as(usize, reference.dims) * 4);
        errdefer alloc.free(result);
        @memcpy(result[0..codec.header_len], &reference.header);
        std.mem.writeInt(u32, result[codec.header_len..][0..4], reference.dims, .little);
        const bytes = result[codec.header_len + 4 ..];
        if (value.encoding == .float32 and value.scale == 1) {
            @memcpy(bytes, value.bytes);
        } else {
            const scratch = try alloc.alloc(f32, reference.dims);
            defer alloc.free(scratch);
            const exact = try value.decodeExactInto(scratch);
            for (exact, 0..) |component, i| std.mem.writeInt(u32, bytes[i * 4 ..][0..4], @bitCast(component), .little);
        }
        const actual = try payload.Reference.forArtifact(key, result);
        if (!std.mem.eql(u8, &actual.digest, &reference.digest)) return error.VectorReferenceIdentityMismatch;
        return result;
    }

    /// A threshold crossing wakes maintenance. Poll faster only if that
    /// work is still due, for example while a collection owns publication.
    pub fn checkpointPending(self: *Store) bool {
        if (!self.background_checkpoint or self.read_only or !self.mutex.tryLock()) return false;
        defer self.mutex.unlock();
        return self.walAtCheckpointTarget();
    }

    /// Called by the existing lifecycle-owned maintenance worker, outside
    /// DB.apply. Hard WAL admission remains the synchronous backstop.
    pub fn checkpointMaintenance(self: *Store) !void {
        if (!self.background_checkpoint or self.read_only) return;
        self.lock();
        defer self.mutex.unlock();
        if (self.poisoned) return error.VectorPayloadStorePoisoned;
        if (self.checkpoint_running or self.marking != null or self.collection != null) return;
        if (!self.walAtCheckpointTarget()) return;
        try self.checkpointSnapshotLocked(null, false, null);
    }

    /// Serving generations already own a durable source snapshot. Coalesce
    /// their requests to flatten the payloads on the storage maintenance lane.
    pub fn requestConsolidation(self: *Store) void {
        self.consolidation_requested.store(true, .release);
    }

    pub fn runRequestedConsolidation(self: *Store, stopping: *const std.atomic.Value(bool)) !bool {
        if (!self.consolidation_requested.load(.acquire)) return false;
        if (stopping.load(.acquire)) return error.Canceled;
        if (self.preparation_manager) |manager| {
            if (manager.shouldDeferOptionalMaintenanceForForegroundTraffic()) return false;
        }
        if (!self.consolidation_requested.swap(false, .acq_rel)) return false;
        errdefer self.requestConsolidation();
        self.lock();
        defer self.mutex.unlock();
        if (self.collection != null or self.marking != null or self.checkpoint_running) {
            self.requestConsolidation();
            return false;
        }
        if (!try self.checkpointAndConsolidateLocked(true, stopping)) return error.Canceled;
        return true;
    }

    pub fn checkpoint(self: *Store) !void {
        return self.checkpointWithPolicy(false);
    }

    /// DB.sync permits concurrent reads during staging, including stores
    /// configured to acquire read snapshots through the source mutex.
    pub fn checkpointOnline(self: *Store) !void {
        return self.checkpointWithPolicy(true);
    }

    fn checkpointWithPolicy(self: *Store, online: bool) !void {
        const maintenance_io = @import("benchmark_device_io.zig").Maintenance.begin(.vector_checkpoint);
        defer if (maintenance_io) |trace| trace.finish();
        self.lock();
        defer self.mutex.unlock();
        if (self.collection != null or self.marking != null or self.checkpoint_running) return;
        _ = try self.checkpointAndConsolidateLocked(online, null);
    }

    fn checkpointAndConsolidateLocked(self: *Store, online: bool, maintenance_stop: ?*const std.atomic.Value(bool)) !bool {
        try self.checkpointLocked(online);
        // Initial ingest deliberately accumulates disjoint runs. Once ANN
        // publishes a stable tip, establish the source base as well so every
        // serving lookup does not search the whole bootstrap delta chain.
        // Ordinary preparation keeps the append path, and established bases
        // retain native bounded delta maintenance instead of being rewritten
        // at each enrichment completion.
        if (self.append_only) {
            self.refreshDirectory(false, true);
            return true;
        }
        if (self.opened.readers.len == 0) return true;
        var input_bytes: u64 = 0;
        for (self.opened.blocks) |block| input_bytes += block.len();
        const current_shards = self.opened.store.manifest.?.shard_count;
        const target_shards = self.segment_sizing.shardCount(input_bytes, current_shards);
        const bootstrap = self.opened.baseVectorCount() == 0;
        // Grow geometrically at stable publication boundaries. Shrinking an
        // established source belongs to collection, not every small update.
        if (!bootstrap and target_shards <= current_shards) return true;
        if (online or self.usesPublishedReads() or self.unlocked_checkpoint) {
            self.checkpointSnapshotLocked(target_shards, online, maintenance_stop) catch |err| {
                if (!online or err != error.Canceled) return err;
                self.requestConsolidation();
                return false;
            };
            return true;
        }
        const started = time.monotonicNs();
        defer self.stats.checkpoint_ns += time.monotonicNs() -| started;
        const prior_generation = self.opened.store.manifest.?.latest_generation;
        errdefer if (self.opened.store.poisoned or self.opened.store.manifest.?.latest_generation != prior_generation) {
            self.setPoisoned(true);
        };
        if (!try self.opened.compactDeltasToBaseWithShardCount(target_shards, 1024 * 1024)) return true;
        var next = try native.Store.openWithBlocksReusing(self.alloc, &self.opened);
        self.installOpened(&next) catch |err| {
            next.deinit();
            return err;
        };
        self.refreshDirectory(false, false);
        self.stats.checkpoint_bytes_read += input_bytes;
        for (self.opened.blocks) |block| self.stats.checkpoint_bytes_written += block.len();
        return true;
    }

    fn checkpointLocked(self: *Store, online: bool) !void {
        if (self.read_only) return error.ReadOnly;
        if (self.poisoned) return error.VectorPayloadStorePoisoned;
        if (self.checkpoint_running) return;
        if (self.marking != null) {
            if (self.stats.unresolved_primary_commits != 0) return;
            _ = try self.advanceMarkingLocked(@max(1024 * 1024, collectionStepBytes()));
            if (self.marking != null) return;
        }
        if (self.collection != null) {
            if (self.stats.unresolved_primary_commits != 0) return;
            // Writers help finish a reserved generation under WAL pressure,
            // bounding how long ordinary checkpointing can be deferred.
            _ = try self.advanceCollectionLocked(@max(1024 * 1024, collectionStepBytes()));
            if (self.collection != null) return;
        }
        if (online or self.usesPublishedReads() or self.unlocked_checkpoint) return self.checkpointSnapshotLocked(null, false, null);
        const started = time.monotonicNs();
        defer self.stats.checkpoint_ns += time.monotonicNs() -| started;
        const prior_generation = self.opened.store.manifest.?.latest_generation;
        errdefer if (self.opened.store.poisoned or self.opened.store.manifest.?.latest_generation != prior_generation) {
            self.setPoisoned(true);
        };
        const input_bytes = self.opened.store.wal_committed_bytes;
        if (!try self.opened.checkpointWalToDeltaWithPolicy(true, self.append_only)) return;
        self.stats.checkpoint_bytes_read += input_bytes;
        var next = try native.Store.openWithBlocksReusing(self.alloc, &self.opened);
        self.installOpened(&next) catch |err| {
            next.deinit();
            return err;
        };
        self.refreshDirectory(false, false);
        for (self.opened.readers, self.opened.blocks) |reader, block| {
            if (reader.generation > prior_generation) self.stats.checkpoint_bytes_written += block.len();
        }
    }

    fn reserveCheckpointGrowth(self: *Store, input: *const native.Store, bytes: u64, wal_limit: ?u64) !?resources.CapacityReservation {
        const manager = self.preparation_manager orelse return null;
        const probe = self.capacity_source orelse manager.capacitySource();
        var observation: resources.CapacityObservation = .{};
        var domain: resources.CapacityDomainId = 0;
        if (probe) |source| {
            domain = source.domain_id;
            observation = source.current() catch |err| switch (err) {
                error.UnsupportedPlatform => .{},
                else => return err,
            };
        } else if (@import("antfly_platform").filesystem.capacity_supported and input.storage.supportsHostPathGenerationPublication()) {
            // Standalone DBs can own a manager without an installed probe.
            // Measure the filesystem containing the actual output directory.
            const capacity = try @import("antfly_platform").filesystem.capacity(input.root_dir);
            observation = .{ .available_bytes = capacity.available_bytes, .capacity_bytes = capacity.total_bytes };
        } else return null;
        const claim = if (wal_limit) |limit| @import("wal_io_policy.zig").extent(bytes, limit, observation.available_bytes) else bytes;
        if (wal_limit != null and claim == 0) return null;
        return try manager.reserveCapacity(self.alloc, domain, claim, observation, time.monotonicNs());
    }

    fn reserveSuccessorWal(self: *Store, input: *const native.Store, limit: u64) void {
        if (comptime @import("builtin").os.tag != .linux) return;
        if (!experimentEnabled("ANTFLY_EXPERIMENT_WAL_EXTENTS")) return;
        const sealed = input.manifest.?.sealed_wals;
        if (sealed.count == 0) return;
        const prior = sealed.items[sealed.count - 1].committed_bytes;
        var lease = (self.reserveCheckpointGrowth(input, prior, limit) catch return) orelse return;
        defer lease.release();
        const path = native.checkpointWalPathAlloc(self.alloc, input.root_dir, input.wal_generation) catch return;
        defer self.alloc.free(path);
        const ok = input.storage.reserveWalExtent(path, lease.bytes);
        if (@import("db/write_stall_trace.zig").enabled()) {
            std.log.info("antfly_wal_extent generation={d} requested={d} reserved={}", .{ input.wal_generation, lease.bytes, ok });
        }
    }

    /// Called with SourceLock held, and returns with it held on every path.
    /// One reserved generation excludes GC/checkpoint builders, but ordinary
    /// preparations can append while encoding and file I/O run on the cut.
    fn checkpointSnapshotLocked(self: *Store, base_shards: ?u32, online: bool, maintenance_stop: ?*const std.atomic.Value(bool)) !void {
        if (self.checkpoint_running) return;
        if (base_shards == null and !self.opened.store.wal_has_mutations) return;
        // Seal the cut so publication can retain later WAL extents without
        // reading and copying their payloads. This is an authority update,
        // not a new artifact version, and existing read views remain valid.
        const wal_limit = self.wal_admission_bytes;
        const rotated = self.opened.store.sealWal() catch |err| {
            self.setPoisoned(self.opened.store.poisoned);
            return err;
        };
        var input = try self.opened.clone(self.alloc);
        const cut = input.store.walPrefixBoundary();
        const generation = input.store.manifest.?.latest_generation;
        const input_bytes = if (base_shards != null) blk: {
            var total = input.store.wal_committed_bytes;
            for (input.blocks) |block| total += block.len();
            break :blk total;
        } else input.store.wal_committed_bytes;
        self.checkpoint_running = true;
        if (@import("db/write_stall_trace.zig").enabled()) self.checkpoint_trace_id = @import("db/write_stall_trace.zig").nextId();
        const trace_id = self.checkpoint_trace_id;
        var locked = true;
        const started = time.monotonicNs();
        defer {
            if (locked) self.mutex.unlock();
            input.deinit();
            self.lock();
            self.checkpoint_publishing = false;
            self.checkpoint_running = false;
            self.notifyCheckpointChange();
            self.checkpoint_trace_id = 0;
            self.stats.checkpoint_ns += time.monotonicNs() -| started;
        }
        self.mutex.unlock();
        locked = false;
        if (@import("builtin").is_test) if (self.checkpoint_test_hook) |hook| try hook(self, .stage);
        // The source and old reader leases stay live through publication.
        // A reshard additionally spools the destination rows before writing
        // immutable blocks. Admit this optional I/O on the shared filesystem
        // domain before creating either file set, outside the source mutex.
        var disk_reservation: ?resources.CapacityReservation = null;
        defer if (disk_reservation) |*lease| lease.release();
        if (online) if (base_shards) |shards| {
            const copies: u64 = if (shards == input.store.manifest.?.shard_count) 1 else 2;
            const estimated = (input_bytes +| @as(u64, shards) * 4096) *| copies;
            disk_reservation = self.reserveCheckpointGrowth(&input.store, estimated, null) catch |err| {
                // Sync already made the WAL durable. Leave the optional base
                // pending even when the capacity probe itself is unavailable.
                if (maintenance_stop != null) return err;
                self.requestConsolidation();
                return;
            };
        };
        // The previous prefix and successor are now pinned. Perform optional
        // capacity checks and physical allocation outside source admission,
        // after accounting for competing base output on this filesystem.
        if (rotated) self.reserveSuccessorWal(&input.store, wal_limit);
        // The optional mapped sidecar cannot use protected samples, and its
        // deduplication table would retain additional copies of plaintext.
        var sharing = if (input.store.canMapPlaintextBlocks()) native.CheckpointSharing.init(self.alloc) else null;
        defer if (sharing) |*c| c.deinit();
        const capture = if (sharing) |*c| c else null;
        var base_build: ?native.StagedBaseBuild = null;
        defer if (base_build) |*build| build.deinit();
        var wal_build: ?native.StagedWalCheckpoint = null;
        defer if (wal_build) |*build| build.deinit();
        // A primary writer can wait for bounded WAL admission while owning
        // DB.apply. Yield optional base work so the writer can make progress.
        const stage: CheckpointStage = .{ .source = self, .yield_to_writers = online, .maintenance_stop = maintenance_stop };
        const cancellation: @import("antfly_cancellation").CancellationToken = if (online or maintenance_stop != null)
            .{ .ptr = &stage, .is_cancelled_fn = CheckpointStage.beforeWork }
        else
            .none;
        if (base_shards) |shards| {
            // Searches resolve exact vectors from this base as soon as it is published.
            // Let the kernel reclaim online output under normal memory pressure.
            traceCheckpointStage(trace_id, "stage_base");
            base_build = try input.stageBaseCapturing(shards, 1024 * 1024, cancellation, if (online) .cached_sequential else .cold_sequential, capture);
            if (base_build == null) return;
        } else {
            traceCheckpointStage(trace_id, "stage_wal");
            wal_build = try input.stageWalCapturing(true, self.append_only, capture);
            if (wal_build == null) return;
        }
        if (capture) |c| c.releaseSamples();
        // The staged files are immutable. Check their contents before closing
        // write admission. Publication below still binds the current WAL suffix
        // and verifies each descriptor against its retained reader.
        const build = if (base_build) |*value| value else &wal_build.?.build;
        const validated = try self.alloc.alloc(native.ValidatedBlock, build.staged.len);
        var validated_count: usize = 0;
        defer {
            for (validated[0..validated_count]) |*block| block.deinit(self.alloc);
            self.alloc.free(validated);
        }
        traceCheckpointStage(trace_id, "validate_blocks");
        for (build.staged, validated) |block, *reader| {
            if (stage.cancelled()) return error.Canceled;
            if (@import("builtin").is_test and validated_count == 0) {
                if (self.checkpoint_test_hook) |hook| try hook(self, .validating);
            }
            reader.* = try native.validateStagedBlock(&input.store, block);
            validated_count += 1;
        }
        const bind_start = time.monotonicNs();
        const shared_bytes = if (capture) |c| c.attach(validated, &input, base_build != null) catch 0 else 0;
        if (shared_bytes == 0 and @import("dense_perf_experiments.zig").linuxDefault("ANTFLY_EXPERIMENT_VECTOR_HASH_PREFIXES"))
            try native.attachStagedPrefixes(validated, if (base_build == null) input.blocks else &.{}, cancellation);
        const staged_at = time.monotonicNs();
        self.lock();
        locked = true;
        // Never wait on a foreground reader while holding the source mutex.
        if (stage.cancelled()) return error.Canceled;
        if (self.poisoned) return error.VectorPayloadStorePoisoned;
        if (self.opened.store.manifest.?.latest_generation != generation) return error.InvalidVectorBlockPublicationBoundary;
        // Fence the final WAL snapshot. New writers wait without holding
        // SourceLock; read acquisition and completion remain independent.
        self.checkpoint_publishing = true;
        traceCheckpointStage(trace_id, "snapshot_suffix");
        var latest = try self.opened.clone(self.alloc);
        defer latest.deinit();
        self.mutex.unlock();
        locked = false;
        if (@import("builtin").is_test) if (self.checkpoint_test_hook) |hook| try hook(self, .publication);
        traceCheckpointStage(trace_id, "prepare_publication");
        var prepared = if (base_build != null)
            try latest.store.prepareStagedBaseBuild(build, .{ .flatten_prefix = cut })
        else
            try latest.store.prepareStagedWalCheckpoint(&wal_build.?);
        defer prepared.deinit();
        traceCheckpointStage(trace_id, "open_readers");
        var next = try prepared.openReadersValidated(self.alloc, &latest, validated);
        var next_owned = true;
        defer if (next_owned) next.deinit();
        traceCheckpointStage(trace_id, "prepare_read_view");
        const publication = try self.prepareReadPublication(&next);
        var publication_owned = true;
        defer if (publication_owned) if (publication) |view| view.release();
        const prepared_at = time.monotonicNs();
        self.lock();
        locked = true;
        if (self.poisoned) return error.VectorPayloadStorePoisoned;
        traceCheckpointStage(trace_id, "prepare_inventory");
        try self.prepareOpened(&next);
        errdefer if (self.incremental_inventory) self.inventory.deinit(self.alloc);
        traceCheckpointStage(trace_id, "commit_manifest");
        self.opened.store.commitPrepared(&prepared) catch |err| {
            if (self.opened.store.poisoned) {
                build.disarmCleanup();
                self.setPoisoned(true);
            }
            return err;
        };
        build.disarmCleanup();
        var previous = self.opened;
        self.opened = next;
        next_owned = false;
        self.publishReadView(publication);
        publication_owned = false;
        traceCheckpointStage(trace_id, "refresh_directory");
        self.refreshDirectory(false, false);
        if (capture) |c| {
            self.stats.sharing_rows +|= c.live;
            self.stats.sharing_matches +|= c.hits.items.len;
            self.stats.sharing_directory_bytes +|= shared_bytes;
            self.stats.sharing_peak_scratch_bytes = @max(self.stats.sharing_peak_scratch_bytes, c.peak);
            self.stats.sharing_bind_ns +|= staged_at -| bind_start;
            if (c.pressure or c.disabled) self.stats.sharing_pressure_events +|= 1;
        }
        self.stats.checkpoint_bytes_read += input_bytes;
        for (build.staged) |block| self.stats.checkpoint_bytes_written += block.bytes;
        const committed_at = time.monotonicNs();
        // Admit appends against the successor before retiring the old files.
        // Keep the builder reservation until cleanup; readers own their leases.
        self.checkpoint_publishing = false;
        self.notifyCheckpointChange();
        self.mutex.unlock();
        locked = false;
        traceCheckpointStage(trace_id, "retire");
        previous.deinit();
        prepared.reclaimObsolete();
        // The successor has been committed and writer admission is open.
        // Retain the builder reservation and validated leases until the
        // optional cache is installed. A failed cache write never changes
        // the outcome of an already durable checkpoint.
        const metadata_start = time.monotonicNs();
        if (native.metadataEnabled() and !stage.cancelled())
            native.cacheCheckpoint(&input.store, validated, capture) catch {};
        if (capture) |c| if (experimentEnabled("ANTFLY_BENCH_METRICS")) {
            std.log.info("antfly_bench_source_sharing rows={} matches={} candidate_bytes={} directory_bytes={} peak_scratch={} pressure={} stopped={} disabled={} bind_ns={} metadata_ns={}", .{
                c.live, c.hits.items.len, c.matched_bytes, shared_bytes, c.peak, c.pressure, c.stopped, c.disabled, staged_at -| bind_start, time.monotonicNs() -| metadata_start,
            });
        };
        if (experimentEnabled("ANTFLY_BENCH_METRICS")) std.log.info("antfly_bench_source_checkpoint base={any} stage_ns={d} prepare_ns={d} commit_ns={d}", .{
            base_shards != null, staged_at -| started, prepared_at -| staged_at, committed_at -| prepared_at,
        });
    }

    fn traceCheckpointStage(id: u64, comptime phase: []const u8) void {
        if (id != 0) std.log.info("antfly_stall_checkpoint checkpoint={d} phase={s} at_ns={d}", .{ id, phase, time.monotonicNs() });
    }

    pub fn statsSnapshot(self: *Store) Stats {
        self.lock();
        defer self.mutex.unlock();
        return self.statsLocked();
    }

    pub fn tryStatsSnapshot(self: *Store) ?Stats {
        if (!self.mutex.tryLock()) return null;
        defer self.mutex.unlock();
        return self.statsLocked();
    }

    fn statsLocked(self: *Store) Stats {
        var stats = self.stats;
        stats.outer_db_batch_lock_wait_ns = self.outer_db_batch_lock_wait_ns.load(.monotonic);
        stats.active_sessions = self.active_sessions.load(.acquire);
        inline for (comptime std.meta.fieldNames(ReadStats)) |reflected_name| {
            @field(stats, reflected_name) += @field(self.read_stats, reflected_name).load(.monotonic);
        }
        stats.prepare_requests = self.prepare_requests.load(.monotonic);
        stats.source_segments = self.opened.readers.len;
        stats.inventory_incremental_active = @intFromBool(self.incremental_inventory);
        if (self.marking) |marking| {
            stats.mark_bitmap_bytes = marking.live.bitmapBytes();
            stats.mark_fallback_entries = marking.live.map.count();
        }
        if (self.collection) |collection| {
            stats.mark_bitmap_bytes = collection.live.bitmapBytes();
            stats.mark_fallback_entries = collection.live.map.count();
        }
        stats.obsolete_payload_debt_bytes = self.obsolete_debt;
        stats.inventory_wal_rows = self.inventory.wal_rows;
        stats.inventory_wal_retirements = self.inventory.wal_retirements;
        stats.inventory_delta_installs = self.inventory.delta_installs;
        stats.inventory_fallback_installs = self.inventory.fallback_installs;
        if (self.directory) |directory| {
            stats.directory_bytes_written = directory.bytes_written;
            stats.directory_publications = directory.publications;
            stats.directory_publication_deferrals = directory.publication_deferrals;
            stats.directory_entries = directory.entries.count();
            stats.directory_hits = directory.hits.load(.monotonic);
            stats.directory_misses = directory.misses.load(.monotonic);
        }
        if (self.location_cache) |cache| {
            stats.cache_reclaimed_bytes = cache.reclaimed_bytes.load(.monotonic);
            stats.location_cache_hits = cache.hits.load(.monotonic);
            stats.location_cache_misses = cache.misses.load(.monotonic);
            stats.location_cache_bytes = @sizeOf(native.ReferenceLocationCache) + cache.resident_bytes.load(.monotonic);
        }
        stats.source_shards = self.opened.store.manifest.?.shard_count;
        if (self.marking != null) stats.collection_pending_bytes = @max(1, stats.retained_payload_bytes);
        if (self.collection) |collection| {
            stats.collection_pending_bytes = collection.total_live_bytes -| collection.bytes_read;
        }
        if (self.budget) |budget| stats.heap_bytes = budget.liveBytesThreadSafe();
        if (self.location_cache) |cache| if (cache.adaptive and cache.manager != null) {
            stats.heap_bytes += cache.resident_bytes.load(.monotonic);
        };
        stats.active_wal_bytes = self.opened.store.wal_committed_bytes;
        for (self.opened.blocks) |block| stats.immutable_block_bytes += block.len();
        return stats;
    }

    /// Explicit quiescent collection for initial qualification. A session is
    /// retained BEFORE taking its primary snapshot, so zero sessions proves
    /// there is no old snapshot or prepared primary commit using this owner.
    /// Retained readers from other physical opens own their old native files.
    /// This conservative collector reports deferral instead of waiting for
    /// readers. Its serialized cost is included in experiment measurements.
    pub fn collectDeferredMark(self: *Store, primary: *erased.Store) !bool {
        const budget = if (self.background_gc) self.backgroundCollectionStepBytes() else collectionStepBytes();
        return self.collectStepDeferredMark(primary, if (budget == 0) std.math.maxInt(u64) else budget);
    }

    /// Scheduling never certifies liveness. Explicit collect/collectStep calls
    /// bypass this policy; background verification becomes eligible again
    /// after 30 seconds, subject to the normal reader and memory fences.
    pub fn collectBackgroundStepDeferredMark(self: *Store, primary: *erased.Store, budget_bytes: u64) !bool {
        self.lock();
        self.background_admission_deferred_ns = null;
        const defer_scan = self.shouldDeferMark(time.monotonicNs());
        if (defer_scan) self.stats.collection_debt_deferrals += 1;
        self.mutex.unlock();
        if (defer_scan) return false;
        return self.collectStepWithPolicy(primary, budget_bytes, true);
    }

    // Taking DB.apply cannot complete another owner's checkpoint or resolve a
    // pending primary commit. Recheck all these fences inside the actual step.
    fn collectionOwnerBusyLocked(self: *const Store) bool {
        return self.checkpoint_running or self.retiring != null or self.stats.unresolved_primary_commits != 0;
    }

    /// New marks may wait for a gap between readers. Preserve the
    /// admission deadline and let a collection in progress continue.
    pub fn backgroundCollectionAdmission(self: *Store) enum { idle, opportunistic, bounded, required } {
        if (self.backgroundCollectionStepBytes() == 0) return .idle;
        self.lock();
        defer self.mutex.unlock();
        const now = time.monotonicNs();
        if (self.shouldDeferMark(now)) {
            self.background_admission_deferred_ns = null;
            return .idle;
        }
        if (self.poisoned) return .required;
        if (self.migration_retention.load(.acquire) or self.collectionOwnerBusyLocked()) return .opportunistic;
        // The timer survives admission timeouts. A successful turn or an
        // idle observation resets it. Even continuous contention eventually
        // grants ordinary fair writer admission using the GC age budget.
        const first = self.background_admission_deferred_ns orelse now;
        self.background_admission_deferred_ns = first;
        if (now -| first >= self.garbage_max_age_ns) return .required;
        if (self.collection != null or self.marking != null) return .bounded;
        // A new mark cannot select its primary cut with a pinned session.
        if (self.active_sessions.load(.acquire) != 0) return .opportunistic;
        if (self.obsolete_debt != 0 or self.garbage_deadline_seconds != null or
            self.stats.unreferenced_payload_bytes_at_collection != 0) return .bounded;
        return .opportunistic;
    }

    fn shouldDeferMark(self: *const Store, now: u64) bool {
        if (self.cost_based_gc) if (self.garbage_deadline_seconds) |deadline| if ((time.realtimeNs() / std.time.ns_per_s) >= deadline) return false;
        return self.debt_scheduling and !self.poisoned and self.marking == null and self.collection == null and
            self.stats.unresolved_primary_commits == 0 and self.last_mark_completed_ns != 0 and
            (now < self.next_authority_check_ns or now -| self.last_mark_completed_ns < 30 * std.time.ns_per_s) and
            self.obsolete_debt < @max(8 * 1024 * 1024, self.stats.retained_payload_bytes / 20) and
            (self.stats.unreferenced_payload_bytes_at_collection == 0 or
                (self.cost_based_gc and self.garbage_since_ns != 0 and now -| self.garbage_since_ns < self.garbage_max_age_ns));
    }

    pub fn collect(self: *Store, primary: *erased.Store) !bool {
        const budget = if (self.background_gc) self.backgroundCollectionStepBytes() else collectionStepBytes();
        return self.collectStep(primary, if (budget == 0) std.math.maxInt(u64) else budget);
    }

    pub fn collectStep(self: *Store, primary: *erased.Store, budget_bytes: u64) !bool {
        if (try self.collectStepDeferredMark(primary, budget_bytes)) return true;
        if (!self.mark_outside_lock and !self.detached_collection) return false;
        try self.advanceMarkingSnapshot();
        self.lock();
        defer self.mutex.unlock();
        if (self.marking == null or self.stats.unresolved_primary_commits != 0) return false;
        return self.advanceMarkingLocked(@max(1, budget_bytes));
    }

    /// Caller may hold DB.apply. The experimental scan must be advanced by
    /// advanceMarkingSnapshot before that outer lock is acquired.
    pub fn collectStepDeferredMark(self: *Store, primary: *erased.Store, budget_bytes: u64) !bool {
        return self.collectStepWithPolicy(primary, budget_bytes, false);
    }

    fn collectStepWithPolicy(self: *Store, primary: *erased.Store, budget_bytes: u64, background: bool) !bool {
        self.lock();
        defer self.mutex.unlock();
        const locked_started = time.monotonicNs();
        defer recordDuration(&self.stats.collection_locked_ns, &self.stats.collection_max_locked_ns, time.monotonicNs() -| locked_started);
        if (!background) if (self.marking) |mark| {
            mark.force_copy = true;
        };
        const had_mark = self.marking != null;
        const done = try self.collectStepLocked(primary, budget_bytes, background);
        if (!had_mark) if (self.marking) |mark| {
            mark.cost_policy = background and self.cost_based_gc;
            return self.advanceMarkingLocked(@max(1, budget_bytes));
        };
        return done;
    }

    fn collectStepLocked(self: *Store, primary: *erased.Store, budget_bytes: u64, background: bool) !bool {
        if (self.read_only) return error.ReadOnly;
        if (self.poisoned) return error.VectorPayloadStorePoisoned;
        if (self.migration_retention.load(.acquire)) return false;
        if (self.collectionOwnerBusyLocked() or
            (self.collection == null and self.marking == null and self.active_sessions.load(.acquire) != 0))
        {
            self.stats.collection_deferrals += 1;
            return false;
        }
        if (self.collection != null) return self.advanceCollectionLocked(@max(1, budget_bytes));
        if (self.marking != null) return self.advanceMarkingLocked(@max(1, budget_bytes));
        return self.startMarkingWithPolicyLocked(primary, background) catch |err| switch (err) {
            // Setup has released every temporary snapshot before we defer.
            // A fenced ANN manifest cannot prove which payloads are live.
            // Defer the whole mark until primary replay rebuilds the index,
            // just as we do when the mark cannot obtain its workspace.
            // Backing allocation failures and durable I/O errors propagate.
            error.VectorBlockPrimaryRebuildRequired, error.CollectionWorkspaceUnavailable => {
                self.stats.collection_deferrals += 1;
                return false;
            },
            else => return err,
        };
    }

    fn markWorkspaceBytes(self: *const Store) !usize {
        const planning_bytes = if (self.incremental_planning and self.selective_gc)
            try std.math.mul(usize, self.opened.readers.len, @sizeOf(SegmentStats))
        else
            0;
        // AutoHashMap's 80% load factor rounds to a power-of-two capacity.
        // Forty bytes per bucket covers a digest, dimension and metadata;
        // fixed slack covers the header/alignment and the Marking itself.
        // Reserve also for the source lease (and full-GC sealing successor).
        if (self.bitmap_marking) {
            const locator_workspace = if (self.bitmap_locator) try LiveSet.locatorWorkspaceBytes(&self.opened) else 0;
            return std.math.add(usize, locator_workspace, try std.math.add(usize, try LiveSet.workspaceBytes(&self.opened), try std.math.add(usize, @sizeOf(Marking) + 4096 + planning_bytes, try std.math.mul(usize, @intCast(self.opened.catalogMetadataBytes()), 3))));
        }
        const count = std.math.cast(u32, self.stats.retained_payloads) orelse return error.VectorPayloadCountOverflow;
        const load_capacity = (try std.math.mul(usize, count, 5)) / 4;
        const slots = try std.math.ceilPowerOfTwo(usize, @max(8, try std.math.add(usize, load_capacity, 1)));
        return std.math.add(usize, try std.math.add(usize, try std.math.mul(usize, slots, 40), @sizeOf(Marking) + 4096 + planning_bytes), try std.math.mul(usize, @intCast(self.opened.catalogMetadataBytes()), 2));
    }

    fn startMarkingLocked(self: *Store, primary: *erased.Store) !bool {
        return self.startMarkingWithPolicyLocked(primary, false);
    }

    fn startMarkingWithPolicyLocked(self: *Store, primary: *erased.Store, background: bool) !bool {
        const setup_started = time.monotonicNs();
        defer recordDuration(&self.stats.collection_setup_ns, &self.stats.collection_max_setup_ns, time.monotonicNs() -| setup_started);
        const session_epoch = self.session_start_epoch.load(.acquire);
        if (self.active_sessions.load(.acquire) != 0) {
            self.stats.collection_deferrals += 1;
            return false;
        }
        // Reclamation must follow durable primary publication. An in-memory
        // update alone cannot retire the payload selected by the older WAL
        // tip: recovery might still need it after a power loss.
        // Source mode is gated to the local LSM backend. Its replay-state sync
        // fsyncs the same primary WAL that commits artifact references, without
        // forcing hot scalar documents out of the memtable during background
        // collection. Backends without that boundary retain the full sync.
        if (primary.vtable.sync_replay_state != null) {
            try primary.syncReplayState();
        } else {
            try primary.sync(true);
        }
        // Seal the cut before selecting segments; later preparations remain
        // in the WAL suffix preserved by publication.
        if (self.selective_gc) try self.checkpointLocked(false);
        if (!self.selective_gc and self.opened.store.wal_committed_bytes > try self.opened.store.manifest.?.sealed_wals.bytes()) {
            // Finish any checkpoint that can release SourceLock BEFORE
            // selecting the primary snapshot. Otherwise a writer can commit
            // in that gap and its payload lands inside the source cut but
            // outside both the primary mark and the protected WAL suffix.
            var successor = try self.opened.clone(self.alloc);
            var successor_owned = true;
            defer if (successor_owned) successor.deinit();
            const sealed = successor.store.sealWal() catch |err| {
                self.setPoisoned(successor.store.poisoned);
                return err;
            };
            if (sealed) {
                self.opened.deinit();
                self.opened = successor;
                successor_owned = false;
            } else try self.checkpointLocked(false);
        }
        if (@import("builtin").is_test) if (self.mark_snapshot_test_hook) |hook| try hook.call(hook.ctx);
        // This is a one-pass ownership scan, not foreground working-set data.
        // Keep the same read snapshot while bypassing ordinary cache admission.
        var txn = try primary.beginReadWithBlockCacheAdmission(.transient);
        var transferred = false;
        defer if (!transferred) txn.abort();
        // Retaining a source session no longer waits for SourceLock. A reader
        // could have selected an older primary version after the zero-reader
        // check above. Abandon this cut if any session began in that window,
        // even if it has already retired. Sessions starting after this fence
        // select a snapshot at least as new as the mark and are protected by
        // its live set plus the conservatively retained preparation suffix.
        if (self.session_start_epoch.load(.acquire) != session_epoch) {
            self.stats.collection_deferrals += 1;
            return false;
        }
        const epoch = try primaryReferenceEpoch(&txn);
        // Background hints can only postpone reclamation, never authorize
        // deletion. Bind primary/source/scopes cheaply and require a full mark
        // at least every five minutes. ANN-only retirement may leave garbage
        // during that bounded interval; never hash an entire ANN WAL under
        // DB.apply merely to avoid a scan. Startup and explicit collection
        // require the complete proof and cannot trust this process-local lease.
        const now = time.monotonicNs();
        const ann_digest = if (!self.checkpoint_receipts) @as([32]u8, @splat(0)) else if (background) self.annScopeDigest() else try self.annAuthorityDigest();
        if (self.receipt) |receipt| {
            const hint_valid = !background or (self.last_mark_completed_ns != 0 and
                now -| self.last_mark_completed_ns < 5 * std.time.ns_per_min);
            if (hint_valid and receipt.background_hint == background and receipt.primary_epoch == epoch and receipt.ann != null and
                std.mem.eql(u8, &receipt.ann.?, &ann_digest) and
                std.mem.eql(u8, &receipt.source, &try self.sourceAuthorityDigest()))
            {
                self.stats.checkpoint_receipt_hits += 1;
                self.next_authority_check_ns = time.monotonicNs() +| 30 * std.time.ns_per_s;
                self.stats.live_payloads_at_collection = receipt.retained_payloads;
                self.stats.live_payload_bytes_at_collection = receipt.retained_payload_bytes;
                self.stats.unreferenced_payload_bytes_at_collection = 0;
                return true;
            }
        }
        const owner_epoch_raw = if (payload.ownershipEnabled()) txn.get(payload.ownership_epoch_key) catch |err| switch (err) {
            error.NotFound => null,
            else => return err,
        } else null;
        const indexed = if (owner_epoch_raw) |raw| raw.len == 8 and std.mem.readInt(u64, raw[0..8], .little) == epoch else false;
        // Avoid opening the ANN WAL when the mark alone cannot fit. The
        // second admission below accounts for the actual retained reader.
        const workspace = if (self.budget != null) try self.markWorkspaceBytes() else 0;
        var tracker: ?resources.BudgetedAllocator.FailureTrackingAllocator = null;
        if (background) if (self.budget) |budget| {
            if (budget.availableAllocationBytesThreadSafe() < workspace) {
                // Let the budget reclaim idle buffers before deferring. Do
                // not pin workspace while the reader acquires its own lease.
                const preflight = budget.reserveScratch(workspace) catch return error.CollectionWorkspaceUnavailable;
                preflight.release();
            }
            if (self.alloc.ptr == @as(*anyopaque, @ptrCast(budget))) tracker = .{ .owner = budget };
        };
        var cursor = try txn.openCursor();
        errdefer cursor.close();
        const setup_alloc = if (tracker) |*t| t.allocator() else self.alloc;
        const marking = setup_alloc.create(Marking) catch |err| {
            if (tracker) |t| if (t.last_failure == .admission) return error.CollectionWorkspaceUnavailable;
            return err;
        };
        errdefer self.alloc.destroy(marking);
        marking.ann_tracker = tracker;
        const reader_alloc = if (marking.ann_tracker) |*t| t.allocator() else self.alloc;
        var ann: ?native.Opened = if (self.ann_reference_root) |root|
            native.Store.openReaders(reader_alloc, self.opened.store.storage, root, .{ .directory = if (self.ann_owner) |*parent| parent else null, .protected_scratch = self.opened.store.protected_scratch }, true, null) catch |err| switch (err) {
                error.FileNotFound, error.MissingVectorBlockManifest => null,
                error.OutOfMemory => {
                    if (marking.ann_tracker) |t| if (t.last_failure == .admission) return error.CollectionWorkspaceUnavailable;
                    return err;
                },
                else => return err,
            }
        else
            null;
        errdefer if (ann) |*opened| opened.deinit();
        if (ann) |*opened| if (opened.baseEncoding() != .artifact_reference) return error.VectorStoreReferenceFormatRequired;
        // The ANN lease may include a large reference WAL during ingestion.
        // Admit the complete mark map against that resident lease before
        // allocating it; otherwise a corpus-sized allocation can cross the
        // slice limit even with an empty source WAL. Retry after the ANN WAL
        // checkpoints or other leases release, without pinning this attempt.
        const mark_scratch = if (self.budget) |budget|
            budget.reserveScratch(workspace - @sizeOf(Marking)) catch return error.CollectionWorkspaceUnavailable
        else
            null;
        defer if (mark_scratch) |reservation| reservation.release();
        var source_snapshot = try self.opened.clone(self.alloc);
        errdefer source_snapshot.deinit();
        const scopes = if (self.ann_scopes) |scopes| try self.alloc.dupe(u64, scopes) else null;
        errdefer if (scopes) |copy| self.alloc.free(copy);
        // The physical inventory bounds the live set at this cut. Allocate
        // its map once before scanning, avoiding old+new hash-table peaks
        // midway through a mark while the post-cut WAL is also growing.
        var live = LiveSet.init(self.alloc);
        errdefer live.deinit();
        if (self.bitmap_marking) {
            try live.enableBitmapsDeferred(&source_snapshot, self.bitmap_locator);
        } else try live.ensureTotalCapacity(std.math.cast(u32, self.stats.retained_payloads) orelse return error.ResourceBudgetExceeded);
        const segment_stats = if (self.incremental_planning and self.selective_gc and !source_snapshot.store.manifest.?.hasPhysicalBase())
            try self.alloc.alloc(SegmentStats, source_snapshot.readers.len)
        else
            null;
        errdefer if (segment_stats) |stats| self.alloc.free(stats);
        if (segment_stats) |stats| @memset(stats, .{});
        marking.* = .{
            .ann_tracker = tracker,
            .background_hint = background,
            .source = source_snapshot,
            .segment_stats = segment_stats,
            .retained_at_cut = self.stats.retained_payloads,
            .debt_at_cut = self.obsolete_debt,
            .scopes = scopes,
            .outside_lock = self.mark_outside_lock,
            .txn = txn,
            .cursor = cursor,
            .indexed = indexed,
            .ann = ann,
            .epoch = epoch,
            .ann_digest = ann_digest,
            .live = live,
            .tail = .init(self.alloc),
            .boundary = self.opened.store.walPrefixBoundary(),
        };
        self.marking = marking;
        transferred = true;
        if (indexed) self.stats.ownership_index_collections += 1;
        // Advance in the caller after setup's allocation cleanup scope ends.
        return false;
    }

    fn recordDuration(total: *u64, maximum: *u64, elapsed: u64) void {
        total.* += elapsed;
        maximum.* = @max(maximum.*, elapsed);
    }

    const SegmentStats = struct {
        total: u64 = 0,
        dead: u64 = 0,
        live_rows: u64 = 0,

        fn add(self: *@This(), reader: anytype, index: usize, live: *const LiveSet) !void {
            const row = reader.sourceIdentityAt(index);
            if (!row.vector or row.key.len != 32) return;
            const bytes = @as(u64, row.dims) * 4;
            self.total += bytes;
            if (!live.contains(row.key[0..32].*)) self.dead += bytes else self.live_rows += 1;
        }
    };

    const SparseSegment = struct {
        index: usize,
        live_bytes: u64,
        live_rows: u64,
        ratio: f64,
        fn less(_: void, a: @This(), b: @This()) bool {
            return if (a.ratio == b.ratio) a.index < b.index else a.ratio > b.ratio;
        }
    };

    fn deferMarkPlanning(self: *Store) void {
        self.stats.collection_deferrals += 1;
        self.marking.?.deinit(self.alloc);
        self.marking = null;
    }

    fn loadGarbageDeadline(self: *Store) !void {
        const path = try std.fs.path.join(self.alloc, &.{ self.opened.store.root_dir, "GC_DEADLINE" });
        defer self.alloc.free(path);
        var data = SourceControl.read(self.alloc, self.opened.store.storage, path, self.opened.store.directoryScope(), source_control.Name.GC_DEADLINE.maxPayloadBytes()) catch |err| switch (err) {
            error.FileNotFound => return,
            else => return err,
        };
        defer data.deinit();
        const bytes = data.bytes;
        if (bytes.len != 20 or !std.mem.eql(u8, bytes[0..8], "AFVSGC01") or
            @import("antfly_hash").Crc32.hash(bytes[0..16]) != std.mem.readInt(u32, bytes[16..20], .little)) return error.InvalidGarbageDeadline;
        self.garbage_deadline_seconds = std.mem.readInt(u64, bytes[8..16], .little);
        // Clock rollback or an unrelated future hint must not renew the age.
        if (self.garbage_deadline_seconds.? > (time.realtimeNs() / std.time.ns_per_s) +| self.garbage_max_age_ns / std.time.ns_per_s)
            self.garbage_deadline_seconds = 0;
    }

    fn establishGarbageDeadline(self: *Store) !void {
        if (self.garbage_deadline_seconds != null) return;
        const deadline = (time.realtimeNs() / std.time.ns_per_s) +| self.garbage_max_age_ns / std.time.ns_per_s;
        const owner = self.opened.store.directoryScope();
        var data = try SourceControl.init(self.alloc, owner, 20);
        defer data.deinit();
        const bytes = data.bytes;
        @memcpy(bytes[0..8], "AFVSGC01");
        std.mem.writeInt(u64, bytes[8..16], deadline, .little);
        std.mem.writeInt(u32, bytes[16..20], @import("antfly_hash").Crc32.hash(bytes[0..16]), .little);
        const path = try std.fs.path.join(self.alloc, &.{ self.opened.store.root_dir, "GC_DEADLINE" });
        defer self.alloc.free(path);
        try data.publish(self.opened.store.storage, path, owner);
        self.garbage_deadline_seconds = deadline;
    }

    fn clearGarbageDeadline(self: *Store) void {
        self.garbage_since_ns = 0;
        self.garbage_deadline_seconds = null;
        self.stats.collection_deferred_obsolete_bytes = 0;
        self.stats.collection_reclaim_deadline_ns = 0;
        const path = std.fs.path.join(self.alloc, &.{ self.opened.store.root_dir, "GC_DEADLINE" }) catch return;
        defer self.alloc.free(path);
        self.opened.store.storage.deleteFileAbsolute(path) catch {};
    }

    fn shouldDeferCopy(self: *const Store, now: u64, live_bytes: u64, obsolete: u64) bool {
        if (self.garbage_deadline_seconds) |deadline| if ((time.realtimeNs() / std.time.ns_per_s) >= deadline) return false;
        // Bound write amplification for a full copy. A periodic ownership
        // verification alone is not a reason to rewrite an almost-live corpus.
        if (self.capacity_observation) |observation| if (observation.available_bytes) |available| {
            if (now -| observation.observed_at_ns <= 5 * std.time.ns_per_s and
                available < live_bytes +| 1024 * 1024 * 1024) return false;
        };
        return obsolete < @max(8 * 1024 * 1024, live_bytes / 10) and
            now -| self.garbage_since_ns < self.garbage_max_age_ns;
    }

    fn finishMarkingLocked(self: *Store, budget_bytes: u64) !bool {
        const started = time.monotonicNs();
        var plan_finished: ?u64 = null;
        defer recordDuration(&self.stats.collection_plan_ns, &self.stats.collection_max_plan_ns, (plan_finished orelse time.monotonicNs()) -| started);
        const marking = self.marking.?;
        // Planning consumes the mark's live map. On failure, retry from a new
        // snapshot rather than allowing a completed mark with an empty map.
        errdefer if (self.marking) |pending| {
            pending.deinit(self.alloc);
            self.marking = null;
        };
        var live = marking.live;
        marking.live = .init(self.alloc);
        defer live.deinit();
        const epoch = marking.epoch;
        const ann_digest = marking.ann_digest;
        // Cardinality alone is insufficient: verify every selected digest
        // before declaring the source inventory fully live. Clean restarts
        // then avoid rewriting the entire corpus just to collect zero bytes.
        if (marking.verification_done and marking.tail.count() == 0 and live.count() == self.stats.retained_payloads) {
            const live_bytes = marking.verified_bytes;
            self.stats.live_payloads_at_collection = live.count();
            self.stats.live_payload_bytes_at_collection = live_bytes;
            self.stats.unreferenced_payload_bytes_at_collection = 0;
            if (self.cost_based_gc or self.garbage_deadline_seconds != null) self.clearGarbageDeadline();
            self.stats.collections += 1;
            try self.saveCheckpointReceiptWithPolicy(if (marking.rescued_any) null else epoch, if (marking.rescued_any) null else ann_digest, marking.background_hint);
            self.last_mark_completed_ns = time.monotonicNs();
            self.obsolete_debt -|= marking.debt_at_cut;
            marking.deinit(self.alloc);
            self.marking = null;
            return true;
        }
        if (marking.segment_stats != null and marking.planning_reader != marking.source.readers.len) {
            // Verification skipped density work for an all-live cut, but a
            // post-cut preparation may now prevent that fast path. Resume the
            // bounded scan instead of doing a surprise corpus scan locked.
            marking.live = live;
            live = .init(self.alloc);
            marking.planning_required = true;
            marking.scan_done = false;
            return false;
        }
        const manifest = self.opened.store.manifest orelse return error.MissingVectorBlockManifest;
        var live_bytes: u64 = 0;
        var dimensions = live.valueIterator();
        while (dimensions.next()) |dims| live_bytes += @as(u64, dims.*) * 4;
        const now = time.monotonicNs();
        var tail_bytes: u64 = 0;
        var tail_dimensions = marking.tail.valueIterator();
        while (tail_dimensions.next()) |dims| tail_bytes += @as(u64, dims.*) * 4;
        const obsolete = self.stats.retained_payload_bytes -| live_bytes -| tail_bytes;
        if (marking.cost_policy and !marking.force_copy and marking.verification_done and obsolete != 0) {
            if (self.garbage_since_ns == 0) self.garbage_since_ns = now;
            try self.establishGarbageDeadline();
            if (self.shouldDeferCopy(now, live_bytes, obsolete)) {
                self.stats.collection_copy_deferrals += 1;
                self.stats.collection_deferred_obsolete_bytes = obsolete;
                self.stats.collection_reclaim_deadline_ns = now +| ((self.garbage_deadline_seconds.? -| (time.realtimeNs() / std.time.ns_per_s)) *| std.time.ns_per_s);
                self.stats.live_payloads_at_collection = live.count() + marking.tail.count();
                self.stats.live_payload_bytes_at_collection = live_bytes + tail_bytes;
                self.stats.unreferenced_payload_bytes_at_collection = obsolete;
                self.last_mark_completed_ns = now;
                self.obsolete_debt -|= marking.debt_at_cut;
                marking.deinit(self.alloc);
                self.marking = null;
                return true;
            }
        }
        // Reclamation is also the stable boundary at which an adaptive layout
        // may shrink after churn. The target is a bound, not equal-sized shards.
        const shards = if (self.selective_gc) manifest.shard_count else self.segment_sizing.shardCount(live_bytes, manifest.shard_count);
        var constructing = true;
        var selected = std.ArrayListUnmanaged(@import("antfly_vectorindex").vector_block_manifest.Segment).empty;
        defer selected.deinit(self.alloc);
        var copy_live = LiveSet.init(self.alloc);
        defer copy_live.deinit();
        const partial = self.selective_gc and !manifest.hasPhysicalBase();
        const bounded_plan = (self.bitmap_marking and self.bitmap_locator) or (partial and self.sparse_gc_copy_bytes != 0);
        const selection_scratch = if (self.budget) |budget| if (partial and self.sparse_gc_copy_bytes != 0)
            budget.reserveScratch(try std.math.mul(usize, self.opened.readers.len, 2 * @sizeOf(SparseSegment))) catch {
                self.deferMarkPlanning();
                return false;
            }
        else
            null else null;
        defer if (selection_scratch) |reservation| reservation.release();
        var selected_indices = std.ArrayListUnmanaged(usize).empty;
        defer selected_indices.deinit(self.alloc);
        var selected_rows: u64 = 0;
        if (partial) {
            // Retain cold segments byte-for-byte. Updated versions arrive in
            // newer append runs; prioritize segments with reclaimable bytes.
            var best: ?usize = null;
            var best_ratio: f64 = 0;
            var best_live_rows: u64 = 0;
            var selected_reclaimable = false;
            var selected_copy_bytes: u64 = 0;
            var selected_sparse_rows: u64 = 0;
            var sparse = std.ArrayListUnmanaged(SparseSegment).empty;
            defer sparse.deinit(self.alloc);
            for (self.opened.readers, 0..) |reader, index| {
                var counts: SegmentStats = .{};
                if (marking.segment_stats) |stats| {
                    std.debug.assert(marking.planning_reader == self.opened.readers.len);
                    std.debug.assert(reader.generation == marking.source.readers[index].generation and reader.shard_id == marking.source.readers[index].shard_id);
                    counts = stats[index];
                } else for (0..reader.count) |i| try counts.add(reader, i, &live);
                const total = counts.total;
                const dead = counts.dead;
                const live_rows = counts.live_rows;
                const ratio = @as(f64, @floatFromInt(dead)) / @as(f64, @floatFromInt(@max(1, total)));
                if (ratio > best_ratio) {
                    best_ratio = ratio;
                    best = index;
                    best_live_rows = live_rows;
                }
                if (ratio >= 0.25 or reader.count == 0) {
                    try selected.append(self.alloc, manifest.segments[index]);
                    try selected_indices.append(self.alloc, index);
                    selected_reclaimable = selected_reclaimable or dead != 0;
                    selected_copy_bytes +|= total - dead;
                    selected_rows +|= live_rows;
                } else if (self.sparse_gc_copy_bytes != 0 and dead != 0) {
                    try sparse.append(self.alloc, .{ .index = index, .live_bytes = total - dead, .live_rows = live_rows, .ratio = ratio });
                }
            }
            // Empty output segments are cheap to retire, but selecting one
            // must not starve real garbage below the density threshold.
            // Sparse batching is a fallback, not extra cold work appended to
            // an already useful dense collection. Empty segments do not count
            // as reclaimable work and must not suppress sparse progress.
            if (self.sparse_gc_copy_bytes != 0 and !selected_reclaimable) {
                stable_sort.sort(SparseSegment, sparse.items, {}, SparseSegment.less);
                for (sparse.items) |candidate| {
                    // Always admit the best nonempty candidate to make progress
                    // even when one segment exceeds the target. Copying still
                    // yields at the existing per-step byte budget.
                    if (selected_reclaimable and (candidate.live_bytes > self.sparse_gc_copy_bytes -| selected_copy_bytes or candidate.live_rows > 65536 -| selected_sparse_rows)) continue;
                    try selected.append(self.alloc, manifest.segments[candidate.index]);
                    try selected_indices.append(self.alloc, candidate.index);
                    selected_copy_bytes +|= candidate.live_bytes;
                    selected_sparse_rows +|= candidate.live_rows;
                    selected_rows +|= candidate.live_rows;
                    selected_reclaimable = true;
                }
            } else if (!selected_reclaimable) {
                if (best) |index| {
                    try selected.append(self.alloc, manifest.segments[index]);
                    try selected_indices.append(self.alloc, index);
                    selected_rows +|= best_live_rows;
                }
            }
        }
        const plan_count: u32 = if (partial) @intCast(@min(live.count(), selected_rows)) else live.count();
        const planning_scratch = if (self.budget) |budget| if (bounded_plan) blk: {
            var bytes = try std.math.add(usize, try std.math.mul(usize, plan_count, @sizeOf(CollectionItem)), try std.math.mul(usize, @intCast(self.opened.catalogMetadataBytes()), 3));
            if (partial) {
                if (self.bitmap_marking) {
                    bytes = try std.math.add(usize, bytes, try LiveSet.workspaceBytes(if (self.bitmap_locator) &live.source.? else &self.opened));
                } else {
                    const slots = try std.math.ceilPowerOfTwo(usize, @max(8, (@as(usize, plan_count) * 5) / 4 + 1));
                    bytes = try std.math.add(usize, bytes, try std.math.mul(usize, slots, 40));
                }
            }
            break :blk budget.reserveScratch(bytes) catch {
                self.deferMarkPlanning();
                return false;
            };
        } else null else null;
        defer if (planning_scratch) |reservation| reservation.release();
        if (partial) {
            if (self.bitmap_marking) {
                if (self.bitmap_locator) try copy_live.enableSubset(&live) else try copy_live.enableBitmaps(&self.opened);
            } else if (bounded_plan) try copy_live.ensureTotalCapacity(plan_count);
            for (selected_indices.items) |index| {
                const reader = self.opened.readers[index];
                for (0..reader.count) |i| {
                    const row = reader.sourceIdentityAt(i);
                    if (row.key.len != 32) continue;
                    if (live.get(row.key[0..32].*)) |dims| try copy_live.put(row.key[0..32].*, dims);
                }
            }
        }
        const copying = if (partial) &copy_live else &live;
        var copy_bytes: u64 = 0;
        var copy_dims = copying.valueIterator();
        while (copy_dims.next()) |dims| copy_bytes += @as(u64, dims.*) * 4;
        const items = try self.alloc.alloc(CollectionItem, copying.count());
        errdefer if (constructing) self.alloc.free(items);
        const detached_plan = self.detached_collection and !partial;
        if (!detached_plan) {
            var it = copying.iterator();
            var pos: usize = 0;
            while (it.next()) |item| : (pos += 1) {
                const hash = vector_block.keyHash(&item.key_ptr.*);
                items[pos] = .{ .digest = item.key_ptr.*, .dims = item.value_ptr.*, .hash = hash, .shard = @intCast(hash & (shards - 1)) };
            }
            stable_sort.sort(CollectionItem, items, {}, CollectionItem.less);
        }
        const generation = try std.math.add(u64, manifest.latest_generation, 1);
        const selected_owned = if (partial) try selected.toOwnedSlice(self.alloc) else null;
        errdefer if (constructing) {
            if (selected_owned) |owned| self.alloc.free(owned);
        };
        const collection = try self.alloc.create(Collection);
        errdefer if (constructing) self.alloc.destroy(collection);
        collection.* = .{
            .plan_ready = !detached_plan,
            .background_hint = marking.background_hint,
            .input = try self.opened.clone(self.alloc),
            .live = live,
            .tail = marking.tail,
            .items = items,
            .total_live_bytes = copy_bytes,
            .marked_live_bytes = live_bytes,
            .shards = shards,
            .generation = generation,
            .primary_epoch = epoch,
            .ann = ann_digest,
            .rescued = marking.rescued_any,
            .debt_at_cut = marking.debt_at_cut,
            .selected = selected_owned,
            .boundary = marking.boundary,
        };
        live = LiveSet.init(self.alloc);
        self.collection = collection;
        marking.tail = .init(self.alloc);
        marking.deinit(self.alloc);
        self.marking = null;
        constructing = false;
        plan_finished = time.monotonicNs();
        return self.advanceCollectionLocked(@max(1, budget_bytes));
    }

    fn advanceCollectionLocked(self: *Store, budget_bytes: u64) !bool {
        if (self.collection.?.validation_running or !self.collection.?.plan_ready) return false;
        self.stats.collection_steps += 1;
        const copy_started = time.monotonicNs();
        var publication_started: ?u64 = null;
        defer {
            self.last_copy_ns = (publication_started orelse time.monotonicNs()) -| copy_started;
            recordDuration(&self.stats.collection_copy_ns, &self.stats.collection_max_copy_ns, self.last_copy_ns);
            if (publication_started) |start| recordDuration(&self.stats.collection_publish_ns, &self.stats.collection_max_publish_ns, time.monotonicNs() -| start);
        }
        const collection = self.collection.?;
        const live_count = collection.live.count();
        // After a failed step, discard unpublished files and restart marking.
        // An ambiguous CURRENT is instead fenced and its files are preserved.
        errdefer {
            if (collection.publication_attempted) self.setPoisoned(true);
            collection.deinit(self.alloc);
            self.collection = null;
        }
        if (collection.validation_error) |err| return err;
        if (collection.sealed != null) return false;
        const initial_bytes = collection.bytes_read;
        while (collection.shard < collection.shards) {
            if (collection.selected != null and collection.output == null and
                (collection.pos == collection.items.len or collection.items[collection.pos].shard != collection.shard) and
                !(collection.items.len == 0 and collection.shard == 0))
            {
                collection.shard += 1;
                continue;
            }
            if (collection.output == null) collection.output = try collection.input.store.beginStreamingBlock(
                collection.generation,
                collection.boundary.covered_source_sequence,
                collection.shard,
                collection.shards,
                collection.input.baseEncoding() orelse return error.MissingVectorPayloadStore,
            );
            const output = &collection.output.?;
            while (collection.pos < collection.items.len and collection.items[collection.pos].shard == collection.shard) {
                const item = collection.items[collection.pos];
                const found = try collection.read_buffer.getDigest(&collection.input, self.alloc, &item.digest);
                if (found != .vector or found.vector.dims != item.dims) return error.MissingCommittedVectorPayload;
                try collection.scratch.resize(self.alloc, item.dims);
                const exact = try found.vector.decodeExactInto(collection.scratch.items);
                try output.writer.page.appendVector(&item.digest, collection.boundary.covered_source_sequence, 1, exact);
                try output.flushIfNeeded();
                collection.bytes_read += exact.len * 4;
                self.stats.collection_bytes_read += exact.len * 4;
                collection.pos += 1;
                if (collection.bytes_read - initial_bytes >= budget_bytes or
                    (self.detached_collection and time.monotonicNs() -| copy_started >= 2 * std.time.ns_per_ms)) return false;
            }
            try collection.staged.ensureUnusedCapacity(self.alloc, 1);
            if (self.background_gc or self.detached_collection) {
                // Hand off the immutable file before scanning its contents.
                // The collection reservation owns the name until verification.
                collection.sealed = try output.seal();
                output.deinit();
                collection.output = null;
                collection.shard += 1;
                return false;
            }
            const receipt = try output.finish();
            collection.staged.appendAssumeCapacity(receipt);
            collection.bytes_written += receipt.bytes;
            self.stats.collection_bytes_written += receipt.bytes;
            output.deinit();
            collection.output = null;
            collection.shard += 1;
        }
        publication_started = time.monotonicNs();
        const publication_scratch = if (self.budget) |budget|
            try budget.reserveScratch(try std.math.add(usize, 64 * 1024, try std.math.add(usize, try std.math.mul(usize, @intCast(self.opened.catalogMetadataBytes()), 2), try std.math.mul(usize, collection.staged.items.len, 1024))))
        else
            null;
        defer if (publication_scratch) |reservation| reservation.release();
        var prepared = try self.opened.store.prepareSourceCollection(collection.generation, collection.staged.items, collection.selected, collection.boundary);
        var prepared_owned = true;
        defer if (prepared_owned) prepared.deinit();
        var next = try prepared.openReadersValidated(self.alloc, &self.opened, collection.validated.items);
        var next_owned = true;
        defer if (next_owned) next.deinit();
        const totals = if (!self.incremental_inventory and collection.selected != null)
            try self.physicalInventory(&next)
        else
            null;
        try self.prepareOpened(&next);
        // Inventory describes next already. Any subsequent failure, including
        // read-view allocation before commit, must discard that unpublished
        // cache so a retry reconstructs it from the still-current authority.
        errdefer if (self.incremental_inventory) self.inventory.deinit(self.alloc);
        const publication = try self.prepareReadPublication(&next);
        errdefer if (publication) |view| view.release();
        collection.publication_attempted = true;
        self.opened.store.commitPrepared(&prepared) catch |err| {
            collection.publication_attempted = self.opened.store.poisoned;
            return err;
        };
        if (self.coalesce_directory) {
            if (self.directory) |directory| directory.removeRetired(&self.opened, &next) catch {};
        }
        if (self.detached_collection) collection.retired_opened = self.opened else self.opened.deinit();
        self.opened = next;
        next_owned = false;
        if (self.detached_collection) collection.retired_view = self.exchangeReadView(publication) else self.publishReadView(publication);
        if (self.coalesce_directory) {
            self.refreshDirectory(false, false);
            if (self.directory) |directory| directory.saveCoalesced(self.opened.store.storage, self.opened.store.root_dir) catch {};
        } else self.refreshDirectory(true, true);
        var tail_bytes: u64 = 0;
        var tail = collection.tail.valueIterator();
        while (tail.next()) |dims| tail_bytes += @as(u64, dims.*) * 4;
        const retained_bytes = collection.bytes_read + tail_bytes;
        const marked_live_bytes = collection.marked_live_bytes + tail_bytes;
        // A selective pass copies only selected segments. Untouched live
        // payloads are still live; excluding them would report the cold corpus
        // as garbage and include unreclaimed garbage in the live counters.
        self.stats.unreferenced_payload_bytes_at_collection = self.stats.retained_payload_bytes -| marked_live_bytes;
        self.stats.retained_payloads = collection.items.len + collection.tail.count();
        self.stats.retained_payload_bytes = retained_bytes;
        if (self.incremental_inventory) {
            self.stats.retained_payloads = self.inventory.counts.count();
            self.stats.retained_payload_bytes = self.inventory.bytes;
        } else if (totals) |physical| {
            self.stats.retained_payloads = physical.count;
            self.stats.retained_payload_bytes = physical.bytes;
        }
        if (self.inventory_min_payloads != 0 and self.incremental_inventory and self.stats.retained_payloads < self.inventory_min_payloads) {
            self.inventory.deinit(self.alloc);
            self.incremental_inventory = false;
            self.stats.inventory_policy_switches += 1;
        }
        // Includes post-cut preparations conservatively; the next mark decides
        // whether those transactions committed or became orphans.
        self.stats.live_payloads_at_collection = live_count + collection.tail.count();
        self.stats.live_payload_bytes_at_collection = marked_live_bytes;
        self.stats.collections += 1;
        if (self.cost_based_gc or self.garbage_deadline_seconds != null) self.clearGarbageDeadline();
        self.last_mark_completed_ns = time.monotonicNs();
        self.obsolete_debt -|= collection.debt_at_cut;
        const receipt_epoch: ?u64 = if (collection.tail.count() == 0 and collection.selected == null and !collection.rescued) collection.primary_epoch else null;
        const receipt_ann: ?payload.Digest = if (collection.tail.count() == 0 and collection.selected == null and !collection.rescued) collection.ann else null;
        // Authority and its serving view are installed. Cleanup and receipt
        // caching may retry later; neither can invalidate a healthy writer.
        if (!self.detached_collection) _ = self.opened.store.reclaimUnreferencedFiles() catch |err| blk: {
            std.log.warn("source collection cleanup deferred: {s}", .{@errorName(err)});
            break :blk 0;
        };
        self.saveCheckpointReceiptWithPolicy(receipt_epoch, receipt_ann, collection.background_hint) catch |err| {
            self.receipt = null;
            std.log.warn("source collection receipt deferred: {s}", .{@errorName(err)});
        };
        self.collection = null;
        if (self.detached_collection) {
            collection.retirement = prepared;
            prepared_owned = false;
            self.retiring = collection;
        } else collection.deinit(self.alloc);
        return true;
    }
};

test "source vector payloads collection syncs primary WAL without flushing hot documents" {
    var allocator_state: @import("test_allocator.zig").TestAllocator = .{};
    defer allocator_state.deinit();
    const alloc = allocator_state.allocator();
    const backend_mod = @import("lsm_backend.zig");
    const docs = @import("docstore.zig");
    const keys = @import("internal_keys.zig");
    var primary_memory = lsm.MemoryStorage.init(alloc);
    defer primary_memory.deinit();
    const SyncProbe = struct {
        var syncs: usize = 0;
        fn append(ptr: *anyopaque, path: []const u8, bytes: []const u8, sync: bool) !void {
            const memory: *lsm.MemoryStorage = @ptrCast(@alignCast(ptr));
            if (sync and bytes.len == 0) syncs += 1;
            try memory.storage().vtable.append_file_absolute.?(ptr, path, bytes, sync);
        }
    };
    var primary_vtable = primary_memory.storage().vtable.*;
    primary_vtable.append_file_absolute = SyncProbe.append;
    var primary_storage = primary_memory.storage();
    primary_storage.vtable = &primary_vtable;
    var source_memory = lsm.MemoryStorage.init(alloc);
    defer source_memory.deinit();
    const key = try keys.embeddingArtifactKeyForDocumentAlloc(alloc, "doc", "model-a");
    defer alloc.free(key);
    const first = try codec.encodeDenseEmbeddingAlloc(alloc, 1, &.{ 1, 2, 3 });
    defer alloc.free(first);
    const second = try codec.encodeDenseEmbeddingAlloc(alloc, 2, &.{ 4, 5, 6 });
    defer alloc.free(second);
    {
        var backend = try backend_mod.Backend.open(alloc, "/primary", .{
            .storage = primary_storage,
            .flush_threshold = 10000,
        });
        defer backend.abandonAfterCrash();
        var raw = try backend.runtimeStore(alloc, .{ .name = "docs" });
        defer raw.deinit();
        var source = try Store.open(alloc, source_memory.storage(), "/source", false);
        defer source.deinit();
        var store = try docs.DocStore.openRuntime(alloc, &raw);
        defer store.close();
        store.payload_store = source.interface();
        try store.put("doc", "current document");
        try store.put(key, first);
        try store.put(key, second);
        const mutable_before = backend.mutable.entryCount();
        try std.testing.expect(mutable_before > 0);
        SyncProbe.syncs = 0;
        try std.testing.expect(try source.collectStep(&raw, std.math.maxInt(u64)));
        try std.testing.expectEqual(@as(usize, 2), SyncProbe.syncs);
        try std.testing.expectEqual(mutable_before, backend.mutable.entryCount());
        try std.testing.expectEqual(@as(usize, 0), backend.runs.count());
        try std.testing.expectEqual(@as(u64, 1), source.stats.retained_payloads);
    }
    var reopened = try backend_mod.Backend.open(alloc, "/primary", .{
        .storage = primary_memory.storage(),
        .flush_threshold = 10000,
    });
    defer reopened.close();
    var raw = try reopened.runtimeStore(alloc, .{ .name = "docs" });
    defer raw.deinit();
    var source = try Store.open(alloc, source_memory.storage(), "/source", false);
    defer source.deinit();
    var store = try docs.DocStore.openRuntime(alloc, &raw);
    defer store.close();
    store.payload_store = source.interface();
    const document = try store.get(alloc, "doc");
    defer alloc.free(document);
    try std.testing.expectEqualStrings("current document", document);
    const artifact = try store.get(alloc, key);
    defer alloc.free(artifact);
    try std.testing.expectEqualSlices(u8, second, artifact);
}

test "source vector payloads batch wait accounting progresses during source maintenance" {
    var allocator_state: @import("test_allocator.zig").TestAllocator = .{};
    defer allocator_state.deinit();
    const alloc = allocator_state.allocator();
    var memory = lsm.MemoryStorage.init(alloc);
    defer memory.deinit();
    var source = try Store.open(alloc, memory.storage(), "/source", false);
    defer source.deinit();

    const Recorder = struct {
        fn run(store: *Store, done: *std.atomic.Value(bool)) void {
            store.recordBatchLockWait(7);
            store.recordBatchLockWait(13);
            done.store(true, .release);
        }
    };
    var done = std.atomic.Value(bool).init(false);
    {
        source.lock();
        const thread = std.Thread.spawn(.{}, Recorder.run, .{ &source, &done }) catch |err| {
            source.mutex.unlock();
            return err;
        };
        defer thread.join();
        defer source.mutex.unlock();
        try MarkInterleaving.awaitFlag(&done);
    }
    try std.testing.expectEqual(@as(u64, 20), source.statsSnapshot().outer_db_batch_lock_wait_ns);
}

test "source vector payloads survive restart and preserve independent model versions" {
    var allocator_state: @import("test_allocator.zig").TestAllocator = .{};
    defer allocator_state.deinit();
    const alloc = allocator_state.allocator();
    var memory = lsm.MemoryStorage.init(alloc);
    defer memory.deinit();
    const keys = @import("internal_keys.zig");
    const key = try keys.embeddingArtifactKeyForDocumentAlloc(alloc, "doc", "model-a");
    defer alloc.free(key);
    const artifact = try codec.encodeDenseEmbeddingAlloc(alloc, 17, &.{ 1, -0.125, 3 });
    defer alloc.free(artifact);
    var reference: [payload.reference_len]u8 = undefined;
    {
        var source = try Store.open(alloc, memory.storage(), "/source", false);
        defer source.deinit();
        const session = try payload.Session.create(alloc, source.interface());
        defer session.release();
        const value = try session.put(key, artifact);
        @memcpy(&reference, value);
        try std.testing.expectEqualSlices(u8, artifact, try session.get(key, value));
        try session.prepareCommit();
        try session.prepareCommit();
        try std.testing.expectEqual(@as(u64, 1), source.statsSnapshot().prepared_payloads);
        try source.checkpoint();
        try std.testing.expectEqual(@as(u64, if (source.append_only) 0 else 1), source.opened.baseVectorCount());
    }
    var reopened = try Store.open(alloc, memory.storage(), "/source", true);
    defer reopened.deinit();
    const session = try payload.Session.create(alloc, reopened.interface());
    defer session.release();
    try std.testing.expectEqualSlices(u8, artifact, try session.get(key, &reference));
    const other_key = try keys.embeddingArtifactKeyForDocumentAlloc(alloc, "doc", "model-b");
    defer alloc.free(other_key);
    try std.testing.expectError(error.VectorReferenceIdentityMismatch, session.get(other_key, &reference));
}

test "source vector payloads primary references preserve snapshot and cursor isolation" {
    var allocator_state: @import("test_allocator.zig").TestAllocator = .{};
    defer allocator_state.deinit();
    const alloc = allocator_state.allocator();
    const mem = @import("mem_backend.zig");
    const docs = @import("docstore.zig");
    const keys = @import("internal_keys.zig");
    var memory = lsm.MemoryStorage.init(alloc);
    defer memory.deinit();
    var source = try Store.open(alloc, memory.storage(), "/source-isolation", false);
    defer source.deinit();
    var backend = mem.Backend.init(alloc, .{});
    defer backend.close();
    var raw_store = try backend.runtimeStore(alloc, .{ .name = "docs" });
    defer raw_store.deinit();
    var store = try docs.DocStore.openRuntime(alloc, &raw_store);
    defer store.close();
    store.payload_store = source.interface();
    const key = try keys.embeddingArtifactKeyForDocumentAlloc(alloc, "doc", "model-a");
    defer alloc.free(key);
    const first = try codec.encodeDenseEmbeddingAlloc(alloc, 1, &.{ 1, 2, 3 });
    defer alloc.free(first);
    const second = try codec.encodeDenseEmbeddingAlloc(alloc, 2, &.{ 4, 5, 6 });
    defer alloc.free(second);
    try store.put(key, first);
    {
        var physical = try raw_store.beginRead();
        defer physical.abort();
        try std.testing.expectEqual(@as(usize, payload.reference_len), (try physical.get(key)).len);
        try std.testing.expect(payload.isReference(try physical.get(key)));
    }
    var old = try store.beginReadTxn();
    defer old.abort();
    try store.put(key, second);
    const resolved_before_metadata = source.statsSnapshot().resolved_payloads;
    const old_metadata = try old.getArtifactMetadata(key);
    const current_metadata = try store.getArtifactMetadata(key);
    try std.testing.expectEqual(@as(?u64, 1), old_metadata.sourceHash());
    try std.testing.expectEqual(@as(?u64, 2), current_metadata.sourceHash());
    try std.testing.expectEqual(@as(?u32, 3), current_metadata.dense_dimensions);
    const prefix_keys = try store.scanPrefixKeysPage(alloc, key, null, 10);
    defer {
        for (prefix_keys) |owned| alloc.free(owned);
        alloc.free(prefix_keys);
    }
    const range_keys = try store.scanRangeKeys(alloc, key, "");
    defer {
        for (range_keys) |owned| alloc.free(owned);
        alloc.free(range_keys);
    }
    try std.testing.expectEqual(@as(usize, 1), prefix_keys.len);
    try std.testing.expectEqual(@as(usize, 1), range_keys.len);
    try std.testing.expectEqualStrings(key, prefix_keys[0]);
    try std.testing.expectEqual(resolved_before_metadata, source.statsSnapshot().resolved_payloads);
    try std.testing.expectEqualSlices(u8, first, try old.get(key));
    {
        var current = try store.beginProbeTxn();
        defer current.abort();
        var values: [1]?[]const u8 = undefined;
        try current.getManySortedTransient(&.{key}, &values);
        try std.testing.expectEqualSlices(u8, second, values[0].?);
    }
    {
        var batch = try store.beginWriteBatch();
        defer batch.abort();
        try batch.put(key, first);
        try std.testing.expectEqualSlices(u8, first, try batch.get(key));
        // Simulate a crash/abort after durable preparation but before primary
        // commit. The prepared value must not replace the committed reference.
        try batch.payload_session.?.prepareCommit();
    }
    var current = try store.beginReadTxn();
    var cursor = try current.openCursor();
    defer cursor.close();
    current.abort();
    try std.testing.expectEqualSlices(u8, second, (try cursor.seekAtOrAfter(key)).?.value);
    try source.checkpoint();
    try std.testing.expectEqualSlices(u8, first, try old.get(key));
}

test "source vector payloads batch reads preserve versions preparation and bounded unlocked callbacks" {
    try checkDenseBatchReads(false, .float32);
    try checkDenseBatchReads(true, .float32);
    try checkDenseBatchReads(true, .float16);
}

fn checkDenseBatchReads(positional: bool, encoding: vector_block.Encoding) !void {
    var allocator_state: @import("test_allocator.zig").TestAllocator = .{};
    defer allocator_state.deinit();
    const alloc = allocator_state.allocator();
    const mem = @import("mem_backend.zig");
    const docs = @import("docstore.zig");
    const keys = @import("internal_keys.zig");
    var memory = lsm.MemoryStorage.init(alloc);
    defer memory.deinit();
    var source = try Store.openWithEncoding(alloc, memory.storage(), "/batch-source", false, encoding);
    defer source.deinit();
    source.positional_batch_reads = positional;
    var backend = mem.Backend.init(alloc, .{});
    defer backend.close();
    var raw_store = try backend.runtimeStore(alloc, .{ .name = "docs" });
    defer raw_store.deinit();
    var store = try docs.DocStore.openRuntime(alloc, &raw_store);
    defer store.close();
    store.payload_store = source.interface();
    const key = try keys.embeddingArtifactKeyForDocumentAlloc(alloc, "doc", "model-a");
    defer alloc.free(key);
    const other_key = try keys.embeddingArtifactKeyForDocumentAlloc(alloc, "doc", "model-b");
    defer alloc.free(other_key);
    const first = try codec.encodeDenseEmbeddingAlloc(alloc, 1, &.{ 1, -0.0, 3 });
    defer alloc.free(first);
    const second = try codec.encodeDenseEmbeddingAlloc(alloc, 2, &.{ 4, 5, 6 });
    defer alloc.free(second);
    const Sink = struct {
        source: *Store,
        expected: []const f32,
        count: usize = 0,
        fn put(ptr: *anyopaque, _: usize, vector: []const f32) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            try std.testing.expect(self.source.mutex.tryLock());
            self.source.mutex.unlock();
            try std.testing.expectEqualSlices(u8, std.mem.sliceAsBytes(self.expected), std.mem.sliceAsBytes(vector));
            self.count += 1;
        }
        fn sink(self: *@This()) payload.DenseSink {
            return .{ .ptr = self, .put = put, .io = std.testing.io };
        }
    };
    var sink: Sink = .{ .source = &source, .expected = &.{ 1, -0.0, 3 } };
    try store.put(key, first);
    var old = try store.beginReadTxn();
    defer old.abort();
    try store.put(key, second);
    try source.checkpoint();
    if (positional) try std.testing.expect(source.opened.shared_catalog != null);
    const copied_before_reads = source.statsSnapshot().catalog_metadata_bytes_copied;
    const shared_before_reads = source.statsSnapshot().catalog_metadata_bytes_shared;
    const repeated = @as([70][]const u8, @splat(key));
    // Exact-search fallback owns every payload in one wave's arena, while
    // preserving the old primary snapshot and its source-version lease.
    const payload_capacity = old.payload_session.?.arena.queryCapacity();
    var wave = std.heap.ArenaAllocator.init(alloc);
    defer wave.deinit();
    for (0..8) |_| {
        var owned: [70]?[]u8 = undefined;
        try old.getManySortedOwnedScoped(wave.allocator(), &repeated, &owned);
        for (owned) |value| try std.testing.expectEqualSlices(u8, first, value.?);
        try std.testing.expectEqual(payload_capacity, old.payload_session.?.arena.queryCapacity());
        _ = wave.reset(.retain_capacity);
    }
    var values: [70]?[]const u8 = undefined;
    const stats = try old.consumeDenseManySorted(alloc, &repeated, &values, 3, sink.sink());
    try std.testing.expectEqual(@as(u64, 3), stats.batches);
    try std.testing.expectEqual(@as(u64, 70), stats.vectors);
    try std.testing.expectEqual(@as(u64, if (positional and encoding == .float32) 3 else 0), stats.positional_batches);
    try std.testing.expectEqual(@as(usize, 70), sink.count);
    if (positional) {
        try std.testing.expectEqual(copied_before_reads, source.statsSnapshot().catalog_metadata_bytes_copied);
        try std.testing.expect(source.statsSnapshot().catalog_metadata_bytes_shared > shared_before_reads);
    }
    for (values) |raw| try std.testing.expectEqual(@as(usize, payload.reference_len), raw.?.len);
    var no_space: [1]u8 = undefined;
    var bounded = std.heap.FixedBufferAllocator.init(&no_space);
    try std.testing.expectError(error.OutOfMemory, old.consumeDenseManySorted(bounded.allocator(), &.{key}, values[0..1], 3, sink.sink()));
    var reserved_scratch: [3]f32 = undefined;
    var bounded_sink = sink.sink();
    bounded_sink.scratch = &reserved_scratch;
    const low_memory = try old.consumeDenseManySorted(bounded.allocator(), repeated[0..2], values[0..2], 3, bounded_sink);
    try std.testing.expectEqual(@as(u64, 1), low_memory.scratch_fallbacks);
    try std.testing.expectEqual(@as(u64, 2), low_memory.batches);
    try std.testing.expectEqual(@as(u64, 2), low_memory.vectors);
    {
        var budgets = resources.Options.defaultBudgets();
        budgets[@backingInt(resources.Slice.dense_apply_working_set)] = .{ .soft_limit_bytes = 24, .hard_limit_bytes = 24 };
        var manager = resources.ResourceManager.init(.{ .budgets = budgets });
        defer manager.deinit(alloc);
        // Model an already-full cache/scratch claim. Optional batching must
        // not turn a previously admitted ANN operation into a failed write.
        var resident = try manager.reserve(.dense_apply_working_set, 24);
        defer resident.release();
        var batch_budget = resources.BudgetedAllocator.initReclaiming(&manager, .dense_apply_working_set, alloc, 1);
        defer batch_budget.deinit();
        const admitted = try old.consumeDenseManySorted(batch_budget.allocator(), repeated[0..2], values[0..2], 3, bounded_sink);
        try std.testing.expectEqual(@as(u64, 1), admitted.scratch_fallbacks);
        try std.testing.expect(batch_budget.denied());
        try std.testing.expectEqual(@as(u64, 24), manager.sliceStats(.dense_apply_working_set).used_bytes);
    }
    if (positional and encoding == .float32) {
        var budgets = resources.Options.defaultBudgets();
        budgets[@backingInt(resources.Slice.dense_source_payload_state)] = .{ .soft_limit_bytes = 1, .hard_limit_bytes = 1 };
        var manager = resources.ResourceManager.init(.{ .budgets = budgets });
        defer manager.deinit(alloc);
        var resident = try manager.reserve(.dense_source_payload_state, 1);
        defer resident.release();
        source.preparation_manager = &manager;
        defer source.preparation_manager = null;
        const fallback = try old.consumeDenseManySorted(alloc, repeated[0..2], values[0..2], 3, sink.sink());
        try std.testing.expectEqual(@as(u64, 0), fallback.lease_fallbacks);
        try std.testing.expectEqual(@as(u64, 1), fallback.positional_batches);
        try std.testing.expectEqual(@as(u64, 1), manager.sliceStats(.dense_source_payload_state).used_bytes);
    }
    const first_ref = (try payload.Reference.forArtifact(key, first)).encode();
    {
        const reference = try payload.Reference.decode(&first_ref);
        const located = try source.opened.locateHashed(&reference.digest, vector_block.keyHash(&reference.digest), std.math.maxInt(u64), 1);
        const block = located.vector.block;
        const bytes = @constCast(source.opened.blocks[block.reader_index].bytes());
        bytes[block.location.vector_offset] ^= 1;
        defer bytes[block.location.vector_offset] ^= 1;
        try std.testing.expectError(error.VectorBlockPayloadChecksumMismatch, old.consumeDenseManySorted(alloc, &.{key}, values[0..1], 3, sink.sink()));
    }
    // Mixed inline/reference values use the same callback contract.
    _ = try old.payload_session.?.consumeDenseMany(alloc, &.{ key, key }, &.{ first, &first_ref }, 3, sink.sink());
    {
        var current = try store.beginProbeTxn();
        defer current.abort();
        sink.expected = &.{ 4, 5, 6 };
        _ = try current.consumeDenseManySorted(alloc, &.{key}, values[0..1], 3, sink.sink());
        try std.testing.expectError(error.InvalidVectorDimensions, current.consumeDenseManySorted(alloc, &.{key}, values[0..1], 2, sink.sink()));
        // A valid payload digest cannot be transplanted to another model key.
        try std.testing.expectError(error.VectorReferenceIdentityMismatch, current.payload_session.?.consumeDenseMany(alloc, &.{other_key}, values[0..1], 3, sink.sink()));
    }
    {
        try store.put(other_key, first);
        var write = try store.beginWriteBatch();
        defer write.abort();
        try write.put(key, first);
        sink.expected = &.{ 1, -0.0, 3 };
        const pending = try write.asTxn().consumeDenseManySorted(alloc, &.{key}, values[0..1], 3, sink.sink());
        try std.testing.expectEqual(@as(u64, 0), pending.batches);
        const mixed = try write.asTxn().consumeDenseManySorted(alloc, &.{ key, other_key }, values[0..2], 3, sink.sink());
        try std.testing.expectEqual(@as(u64, 1), mixed.vectors);
        try write.payload_session.?.prepareCommit();
        _ = try write.asTxn().consumeDenseManySorted(alloc, &.{key}, values[0..1], 3, sink.sink());
    }
    try store.delete(key);
    {
        var current = try store.beginReadTxn();
        defer current.abort();
        try std.testing.expectError(error.NotFound, current.consumeDenseManySorted(alloc, &.{key}, values[0..1], 3, sink.sink()));
    }
    try std.testing.expect(!try source.collect(&raw_store));
    _ = try old.consumeDenseManySorted(alloc, &.{key}, values[0..1], 3, sink.sink());
    // Corrupt or absent references remain errors, including on the batch path.
    var reference = try payload.Reference.forArtifact(key, first);
    reference.digest[0] ^= 1;
    var scratch: [3]f32 = undefined;
    try std.testing.expectError(error.MissingCommittedVectorPayload, Store.resolveDenseBatch(&source, &.{.{ .key = key, .reference = reference }}, 3, &scratch, std.testing.io));
}

test "source vector payloads collect obsolete versions only after readers retire" {
    var allocator_state: @import("test_allocator.zig").TestAllocator = .{};
    defer allocator_state.deinit();
    const alloc = allocator_state.allocator();
    const mem = @import("mem_backend.zig");
    const docs = @import("docstore.zig");
    const keys = @import("internal_keys.zig");
    var memory = lsm.MemoryStorage.init(alloc);
    defer memory.deinit();
    var source = try Store.open(alloc, memory.storage(), "/source-gc", false);
    defer source.deinit();
    var backend = mem.Backend.init(alloc, .{});
    defer backend.close();
    var raw = try backend.runtimeStore(alloc, .{ .name = "docs" });
    defer raw.deinit();
    var store = try docs.DocStore.openRuntime(alloc, &raw);
    defer store.close();
    store.payload_store = source.interface();
    const key = try keys.embeddingArtifactKeyForDocumentAlloc(alloc, "doc", "model");
    defer alloc.free(key);
    const first = try codec.encodeDenseEmbeddingAlloc(alloc, 1, &.{ 1, 2, 3 });
    defer alloc.free(first);
    const second = try codec.encodeDenseEmbeddingAlloc(alloc, 2, &.{ 4, 5, 6, 7 });
    defer alloc.free(second);
    try store.put(key, first);
    var old = try store.beginReadTxn();
    try store.put(key, second);
    try std.testing.expect(!try source.collect(&raw));
    try std.testing.expectEqualSlices(u8, first, try old.get(key));
    old.abort();
    try std.testing.expect(try source.collect(&raw));
    try std.testing.expectEqual(@as(u64, 1), source.statsSnapshot().live_payloads_at_collection);
    try std.testing.expectEqual(@as(u64, 16), source.statsSnapshot().live_payload_bytes_at_collection);
    const collected_generation = source.opened.store.manifest.?.latest_generation;
    const collected_bytes_written = source.statsSnapshot().collection_bytes_written;
    try std.testing.expect(try source.collect(&raw));
    try std.testing.expectEqual(collected_generation, source.opened.store.manifest.?.latest_generation);
    try std.testing.expectEqual(collected_bytes_written, source.statsSnapshot().collection_bytes_written);
    const old_reference = try payload.Reference.forArtifact(key, first);
    try std.testing.expect((try source.opened.get(&old_reference.digest, std.math.maxInt(u64), null)) == .missing);
    var txn = try store.beginWriteTxn();
    try txn.delete(key);
    try txn.commit();
    try std.testing.expect(try source.collect(&raw));
    try std.testing.expectEqual(@as(u64, 0), source.statsSnapshot().live_payloads_at_collection);
}

test "source vector payloads physical inventory uses bounded scratch across segments, WAL and tombstones" {
    const a = std.testing.allocator;
    var memory = lsm.MemoryStorage.init(a);
    defer memory.deinit();
    const root = "/source-inventory";
    var writer = try native.Store.open(a, memory.storage(), root);
    defer writer.deinit();
    try writer.publishEmptyBase(1, 0, .{ .shard_count = 2, .encoding = .float32 });

    var keys: [1025]payload.Digest = undefined;
    for (&keys, 0..) |*key, i| {
        key.* = @splat(0);
        std.mem.writeInt(u32, key[0..4], @intCast(i), .little);
    }
    var rows: [1024]native.BatchRecord = undefined;
    for (&rows, keys[0..rows.len]) |*row, *key|
        row.* = .{ .kind = .upsert, .key = key, .source_sequence = 1, .revision = 1, .vector = &.{ 1, 2 } };
    try writer.appendBatch(1, &rows, 1, .{});
    var opened = try native.Store.openWithBlocks(a, memory.storage(), root);
    defer opened.deinit();
    try std.testing.expect(try opened.checkpointWalToDeltaWithPolicy(true, true));
    // A second immutable generation repeats an identity already in the first.
    try opened.store.appendBatch(2, &.{.{ .kind = .upsert, .key = &keys[0], .source_sequence = 2, .revision = 1, .vector = &.{ 1, 2 } }}, 2, .{});
    var second = try native.Store.openWithBlocks(a, memory.storage(), root);
    defer second.deinit();
    try std.testing.expect(try second.checkpointWalToDeltaWithPolicy(true, true));

    const Check = struct {
        fn run(snapshot: *const native.Opened, expected_count: u64, expected_bytes: u64, expected_scans: u64) !void {
            // The previous full digest map needs tens of KiB for this corpus.
            var scratch: [4096]u8 = undefined;
            var fixed = std.heap.FixedBufferAllocator.init(&scratch);
            var scanned: u64 = 0;
            const totals = try Store.InventoryMerge.count(fixed.allocator(), snapshot, &scanned);
            try std.testing.expectEqual(expected_count, totals.count);
            try std.testing.expectEqual(expected_bytes, totals.bytes);
            try std.testing.expectEqual(expected_scans, scanned);
        }
    };
    var immutable = try native.Store.openReadOnlyWithBlocks(a, memory.storage(), root);
    defer immutable.deinit();
    // Only the shard containing the repeated identity requires a merge.
    var merged_rows: u64 = 1;
    const merged_shard = vector_block.keyHash(&keys[0]) & 1;
    for (keys[0..rows.len]) |*key| {
        if (vector_block.keyHash(key) & 1 == merged_shard) merged_rows += 1;
    }
    try Check.run(&immutable, 1024, 8192, merged_rows);
    try second.store.appendBatch(3, &.{
        .{ .kind = .upsert, .key = &keys[0], .source_sequence = 3, .revision = 1, .vector = &.{ 1, 2 } },
        .{ .kind = .tombstone, .key = &keys[1], .source_sequence = 3, .revision = 1 },
        .{ .kind = .upsert, .key = &keys[1024], .source_sequence = 3, .revision = 1, .vector = &.{ 1, 2, 3 } },
    }, 3, .{});
    var flat = try native.Store.openReadOnlyWithBlocks(a, memory.storage(), root);
    defer flat.deinit();
    try Check.run(&flat, 1025, 8204, 1025);
    var tree = try flat.clone(a);
    defer tree.deinit();
    try Check.run(&tree, 1025, 8204, 1025);
}

test "source vector payloads physical inventory rejects conflicting dimensions for a digest" {
    const a = std.testing.allocator;
    var memory = lsm.MemoryStorage.init(a);
    defer memory.deinit();
    const root = "/source-inventory-conflict";
    const key: payload.Digest = @splat(1);
    var writer = try native.Store.open(a, memory.storage(), root);
    defer writer.deinit();
    try writer.publishEmptyBase(1, 0, .{ .shard_count = 1, .encoding = .float32 });
    try writer.appendBatch(1, &.{.{ .kind = .upsert, .key = &key, .source_sequence = 1, .revision = 1, .vector = &.{1} }}, 1, .{});
    var first = try native.Store.openWithBlocks(a, memory.storage(), root);
    defer first.deinit();
    try std.testing.expect(try first.checkpointWalToDeltaWithPolicy(true, true));
    try first.store.appendBatch(2, &.{.{ .kind = .upsert, .key = &key, .source_sequence = 2, .revision = 1, .vector = &.{ 1, 2 } }}, 2, .{});

    var replay = try native.Store.openWithBlocks(a, memory.storage(), root);
    defer replay.deinit();
    var tree = try replay.clone(a);
    defer tree.deinit();
    var scanned: u64 = 0;
    for ([_]*const native.Opened{ &replay, &tree }) |snapshot|
        try std.testing.expectError(error.VectorReferenceIdentityMismatch, Store.InventoryMerge.count(a, snapshot, &scanned));

    try std.testing.expect(try replay.checkpointWalToDeltaWithPolicy(true, true));
    var immutable = try native.Store.openReadOnlyWithBlocks(a, memory.storage(), root);
    defer immutable.deinit();
    try std.testing.expectError(error.VectorReferenceIdentityMismatch, Store.InventoryMerge.count(a, &immutable, &scanned));
}

test "source vector payloads retain accounting across reopen before collection observations" {
    var allocator_state: @import("test_allocator.zig").TestAllocator = .{};
    defer allocator_state.deinit();
    const alloc = allocator_state.allocator();
    const mem = @import("mem_backend.zig");
    const docs = @import("docstore.zig");
    const keys = @import("internal_keys.zig");
    var memory = lsm.MemoryStorage.init(alloc);
    defer memory.deinit();
    var backend = mem.Backend.init(alloc, .{});
    defer backend.close();
    var raw = try backend.runtimeStore(alloc, .{ .name = "docs" });
    defer raw.deinit();
    var store = try docs.DocStore.openRuntime(alloc, &raw);
    defer store.close();
    const key_a = try keys.embeddingArtifactKeyForDocumentAlloc(alloc, "a", "model-a");
    defer alloc.free(key_a);
    const key_b = try keys.embeddingArtifactKeyForDocumentAlloc(alloc, "a", "model-b");
    defer alloc.free(key_b);
    const obsolete = try codec.encodeDenseEmbeddingAlloc(alloc, 1, &.{ 1, 0, 0 });
    defer alloc.free(obsolete);
    const current_a = try codec.encodeDenseEmbeddingAlloc(alloc, 2, &.{ 0, 0, 1 });
    defer alloc.free(current_a);
    const current_b = try codec.encodeDenseEmbeddingAlloc(alloc, 2, &.{ 1, 0 });
    defer alloc.free(current_b);

    // Complete reclamation before restart. There are no optional workers or
    // persisted collection receipts to race with the first reopened snapshot.
    {
        var source = try Store.openWithPolicy(alloc, memory.storage(), "/source-reopen-observation", false, .float32, .{});
        defer source.deinit();
        store.payload_store = source.interface();
        defer store.payload_store = null;
        try store.put(key_a, obsolete);
        try store.put(key_b, current_b);
        try store.put(key_a, current_a);
        try std.testing.expect(try source.collect(&raw));
        const stats = source.statsSnapshot();
        try std.testing.expect(stats.collections > 0);
        try std.testing.expectEqual(@as(u64, 2), stats.retained_payloads);
        try std.testing.expectEqual(@as(u64, 20), stats.retained_payload_bytes);
        try std.testing.expectEqual(@as(u64, 2), stats.live_payloads_at_collection);
    }
    // Status inspection can use a read-only owner; foreground activation can
    // subsequently open a writer. Neither inherits process-local GC counters.
    for ([_]bool{ true, false }) |read_only| {
        var source = try Store.openWithPolicy(alloc, memory.storage(), "/source-reopen-observation", read_only, .float32, .{});
        defer source.deinit();
        store.payload_store = source.interface();
        defer store.payload_store = null;
        const before = source.statsSnapshot();
        try std.testing.expectEqual(@as(u64, 2), before.retained_payloads);
        try std.testing.expectEqual(@as(u64, 20), before.retained_payload_bytes);
        try std.testing.expectEqual(@as(u64, 0), before.collection_pending_bytes);
        try std.testing.expectEqual(@as(u64, 0), before.collections);
        try std.testing.expectEqual(@as(u64, 0), before.live_payloads_at_collection);
        try std.testing.expectEqual(@as(u64, 0), before.live_payload_bytes_at_collection);
        const value_a = try store.get(alloc, key_a);
        defer alloc.free(value_a);
        const value_b = try store.get(alloc, key_b);
        defer alloc.free(value_b);
        try std.testing.expectEqualSlices(u8, current_a, value_a);
        try std.testing.expectEqualSlices(u8, current_b, value_b);
        if (!read_only) {
            const generation = source.opened.store.manifest.?.latest_generation;
            try std.testing.expect(try source.collect(&raw));
            const after = source.statsSnapshot();
            try std.testing.expectEqual(@as(u64, 1), after.collections);
            try std.testing.expectEqual(@as(u64, 2), after.live_payloads_at_collection);
            try std.testing.expectEqual(@as(u64, 20), after.live_payload_bytes_at_collection);
            try std.testing.expectEqual(@as(u64, 0), after.collection_pending_bytes);
            // Verification of an already reclaimed corpus need not rewrite it.
            try std.testing.expectEqual(generation, source.opened.store.manifest.?.latest_generation);
            try std.testing.expectEqual(@as(u64, 0), after.collection_bytes_written);
        }
    }
}

test "source vector payloads retry descriptor pressure before appending" {
    const alloc = std.testing.allocator;
    const Fault = struct {
        fn rejectBeforeAppend(_: *anyopaque, _: []const u8, _: []const u8, _: bool, may_have_appended: *bool) !void {
            may_have_appended.* = false;
            return error.ProcessFdQuotaExceeded;
        }
    };
    var memory = lsm.MemoryStorage.init(alloc);
    defer memory.deinit();
    const keys = @import("internal_keys.zig");
    const key = try keys.embeddingArtifactKeyForDocumentAlloc(alloc, "doc", "model");
    defer alloc.free(key);
    const artifact = try codec.encodeDenseEmbeddingAlloc(alloc, 23, &.{ 1, 2, 3 });
    defer alloc.free(artifact);
    var reference: [payload.reference_len]u8 = undefined;
    {
        var source = try Store.open(alloc, memory.storage(), "/descriptor-retry", false);
        defer source.deinit();
        var faulty_vtable = memory.storage().vtable.*;
        faulty_vtable.append_file_absolute_checked = Fault.rejectBeforeAppend;
        source.opened.store.storage.vtable = &faulty_vtable;
        const session = try payload.Session.create(alloc, source.interface());
        defer session.release();
        @memcpy(&reference, try session.put(key, artifact));
        const prior_batch = source.opened.store.last_committed_batch;
        try std.testing.expectError(error.ProcessFdQuotaExceeded, session.prepareCommit());
        try std.testing.expect(!source.poisoned);
        try std.testing.expectEqual(prior_batch, source.opened.store.last_committed_batch);
        source.opened.store.storage.vtable = memory.storage().vtable;
        try session.prepareCommit();
        session.committed = true;
    }
    var reopened = try Store.open(alloc, memory.storage(), "/descriptor-retry", false);
    defer reopened.deinit();
    const session = try payload.Session.create(alloc, reopened.interface());
    defer session.release();
    try std.testing.expectEqualSlices(u8, artifact, try session.get(key, &reference));
}

test "source vector payloads fence ambiguous durable preparations and recover retries" {
    var allocator_state: @import("test_allocator.zig").TestAllocator = .{};
    defer allocator_state.deinit();
    const alloc = allocator_state.allocator();
    const keys = @import("internal_keys.zig");
    const Fault = struct {
        fn appendThenFail(ptr: *anyopaque, path: []const u8, bytes: []const u8, _: bool, may_have_appended: *bool) !void {
            may_have_appended.* = true;
            const memory: *lsm.MemoryStorage = @ptrCast(@alignCast(ptr));
            try memory.storage().vtable.append_file_absolute.?(ptr, path, bytes, false);
            return error.InputOutput;
        }
        fn failSync(_: *anyopaque, _: []const u8) !void {
            return error.InputOutput;
        }
    };
    var memory = lsm.MemoryStorage.init(alloc);
    defer memory.deinit();
    const key = try keys.embeddingArtifactKeyForDocumentAlloc(alloc, "doc", "model");
    defer alloc.free(key);
    const artifact = try codec.encodeDenseEmbeddingAlloc(alloc, 23, &.{ 1, 2, 3 });
    defer alloc.free(artifact);
    var reference: [payload.reference_len]u8 = undefined;
    {
        var source = try Store.open(alloc, memory.storage(), "/ambiguous", false);
        defer source.deinit();
        var faulty_vtable = memory.storage().vtable.*;
        faulty_vtable.append_file_absolute_checked = Fault.appendThenFail;
        source.opened.store.storage.vtable = &faulty_vtable;
        const session = try payload.Session.create(alloc, source.interface());
        defer session.release();
        @memcpy(&reference, try session.put(key, artifact));
        try std.testing.expectError(error.InputOutput, session.prepareCommit());
        try std.testing.expect(source.poisoned);
        try std.testing.expectError(error.VectorPayloadStorePoisoned, session.prepareCommit());
    }
    var fault_storage = memory.storage();
    var fault_vtable = fault_storage.vtable.*;
    fault_vtable.sync_contents_absolute = Fault.failSync;
    fault_storage.vtable = &fault_vtable;
    try std.testing.expectError(error.InputOutput, Store.open(alloc, fault_storage, "/ambiguous", false));

    // Once recovery sync succeeds, retry can reuse the payload without an append.
    const syncs_before = memory.sync_contents_calls;
    var reopened = try Store.open(alloc, memory.storage(), "/ambiguous", false);
    defer reopened.deinit();
    try std.testing.expectEqual(syncs_before + 1, memory.sync_contents_calls);
    const session = try payload.Session.create(alloc, reopened.interface());
    defer session.release();
    try std.testing.expectEqualSlices(u8, artifact, try session.get(key, &reference));
    _ = try session.put(key, artifact);
    try session.prepareCommit();
    session.committed = true;
    try std.testing.expectEqual(@as(u64, 0), reopened.statsSnapshot().prepared_payloads);
}

test "source vector payloads readonly open cannot initialize missing authority" {
    var memory = lsm.MemoryStorage.init(std.testing.allocator);
    defer memory.deinit();
    try std.testing.expectError(error.MissingVectorBlockManifest, Store.open(std.testing.allocator, memory.storage(), "/missing", true));
    try std.testing.expectEqual(@as(usize, 0), memory.files.count());
}

test "source vector payloads failed prepare leaves primary unchanged and orphan is reclaimable after recovery" {
    var allocator_state: @import("test_allocator.zig").TestAllocator = .{};
    defer allocator_state.deinit();
    const alloc = allocator_state.allocator();
    const mem = @import("mem_backend.zig");
    const docs = @import("docstore.zig");
    const keys = @import("internal_keys.zig");
    const Fault = struct {
        fn appendThenFail(ptr: *anyopaque, path: []const u8, bytes: []const u8, sync: bool) !void {
            const memory: *lsm.MemoryStorage = @ptrCast(@alignCast(ptr));
            try memory.storage().vtable.append_file_absolute.?(ptr, path, bytes, sync);
            return error.InjectedLostAcknowledgement;
        }
    };
    var memory = lsm.MemoryStorage.init(alloc);
    defer memory.deinit();
    var backend = mem.Backend.init(alloc, .{});
    defer backend.close();
    var raw = try backend.runtimeStore(alloc, .{ .name = "docs" });
    defer raw.deinit();
    const key = try keys.embeddingArtifactKeyForDocumentAlloc(alloc, "doc", "model");
    defer alloc.free(key);
    const artifact = try codec.encodeDenseEmbeddingAlloc(alloc, 31, &.{ 1, 2, 3 });
    defer alloc.free(artifact);
    {
        var source = try Store.open(alloc, memory.storage(), "/failed-prepare", false);
        defer source.deinit();
        var faulty_vtable = memory.storage().vtable.*;
        faulty_vtable.append_file_absolute = Fault.appendThenFail;
        source.opened.store.storage.vtable = &faulty_vtable;
        var store = try docs.DocStore.openRuntime(alloc, &raw);
        defer store.close();
        store.payload_store = source.interface();
        try std.testing.expectError(error.InjectedLostAcknowledgement, store.put(key, artifact));
        var primary = try raw.beginRead();
        defer primary.abort();
        try std.testing.expectError(error.NotFound, primary.get(key));
    }
    var source = try Store.open(alloc, memory.storage(), "/failed-prepare", false);
    defer source.deinit();
    try std.testing.expectEqual(@as(u64, 12), source.statsSnapshot().retained_payload_bytes);
    try std.testing.expect(try source.collect(&raw));
    try std.testing.expectEqual(@as(u64, 0), source.statsSnapshot().retained_payload_bytes);
    try std.testing.expectEqual(@as(u64, 12), source.statsSnapshot().unreferenced_payload_bytes_at_collection);
    var store = try docs.DocStore.openRuntime(alloc, &raw);
    defer store.close();
    store.payload_store = source.interface();
    try store.put(key, artifact);
    const restored = try store.get(alloc, key);
    defer alloc.free(restored);
    try std.testing.expectEqualSlices(u8, artifact, restored);
}

test "source vector payloads recover both outcomes of an ambiguous primary commit" {
    var allocator_state: @import("test_allocator.zig").TestAllocator = .{};
    defer allocator_state.deinit();
    const alloc = allocator_state.allocator();
    const mem = @import("mem_backend.zig");
    const docs = @import("docstore.zig");
    const keys = @import("internal_keys.zig");
    for ([_]bool{ false, true }) |primary_committed| {
        var memory = lsm.MemoryStorage.init(alloc);
        defer memory.deinit();
        var backend = mem.Backend.init(alloc, .{});
        defer backend.close();
        var raw = try backend.runtimeStore(alloc, .{ .name = "docs" });
        defer raw.deinit();
        const key = try keys.embeddingArtifactKeyForDocumentAlloc(alloc, "doc", "model");
        defer alloc.free(key);
        const artifact = try codec.encodeDenseEmbeddingAlloc(alloc, 41, &.{ 1, 2, 3 });
        defer alloc.free(artifact);
        {
            var source = try Store.open(alloc, memory.storage(), "/primary-outcome", false);
            defer source.deinit();
            var store = try docs.DocStore.openRuntime(alloc, &raw);
            defer store.close();
            store.payload_store = source.interface();
            var txn = try store.beginWriteTxn();
            try txn.put(key, artifact);
            try txn.payload_session.?.prepareCommit();
            if (primary_committed) {
                // Commit the actual primary reference but lose acknowledgement
                // before DocStore can mark its payload session committed.
                try txn.write.?.commit();
                txn.write = null;
            }
            txn.abort();
            try std.testing.expectEqual(@as(u64, 1), source.statsSnapshot().unresolved_primary_commits);
            try std.testing.expect(!try source.collect(&raw));
            try std.testing.expectEqual(@as(u64, 12), source.statsSnapshot().retained_payload_bytes);
        }
        var source = try Store.open(alloc, memory.storage(), "/primary-outcome", false);
        defer source.deinit();
        try std.testing.expect(try source.collect(&raw));
        try std.testing.expectEqual(@as(u64, if (primary_committed) 12 else 0), source.statsSnapshot().retained_payload_bytes);
        var store = try docs.DocStore.openRuntime(alloc, &raw);
        defer store.close();
        store.payload_store = source.interface();
        if (primary_committed) {
            const restored = try store.get(alloc, key);
            defer alloc.free(restored);
            try std.testing.expectEqualSlices(u8, artifact, restored);
        } else {
            try std.testing.expectError(error.NotFound, store.get(alloc, key));
        }
        try store.put(key, artifact);
        try std.testing.expectEqual(@as(u64, if (primary_committed) 0 else 12), source.statsSnapshot().prepared_payload_bytes);
        const retried = try store.get(alloc, key);
        defer alloc.free(retried);
        try std.testing.expectEqualSlices(u8, artifact, retried);
    }
}

test "source vector payloads fresh managed encoding preserves persisted float16 on reopen" {
    var allocator_state: @import("test_allocator.zig").TestAllocator = .{};
    defer allocator_state.deinit();
    const alloc = allocator_state.allocator();
    var memory = lsm.MemoryStorage.init(alloc);
    defer memory.deinit();
    {
        var fresh = try Store.openManaged(alloc, null, memory.storage(), "/fresh-source", false);
        defer fresh.deinit();
        try std.testing.expectEqual(Store.preferredEncoding(), fresh.opened.payloadEncoding());
        if (!@import("builtin").link_libc or std.c.getenv("ANTFLY_HBC_VECTOR_BLOCK_ENCODING") == null)
            try std.testing.expectEqual(.float32, fresh.opened.payloadEncoding());
    }
    const key = try @import("internal_keys.zig").embeddingArtifactKeyForDocumentAlloc(alloc, "doc:existing", "model");
    defer alloc.free(key);
    const vector = [_]f32{ 1.234567, -9.876543 };
    const artifact = try codec.encodeDenseEmbeddingAlloc(alloc, 17, &vector);
    defer alloc.free(artifact);
    var reference: payload.Reference = undefined;
    {
        var existing = try Store.openWithEncoding(alloc, memory.storage(), "/existing-source", false, .float16);
        defer existing.deinit();
        const session = try payload.Session.create(alloc, existing.interface());
        defer session.release();
        reference = try payload.Reference.decode(try session.put(key, artifact));
        try session.prepareCommit();
        session.committed = true;
        try existing.checkpoint();
    }
    var reopened = try Store.openWithEncoding(alloc, memory.storage(), "/existing-source", false, .float32);
    defer reopened.deinit();
    try std.testing.expectEqual(.float16, reopened.opened.payloadEncoding());
    const session = try payload.Session.create(alloc, reopened.interface());
    defer session.release();
    const resolved = try session.getAlloc(alloc, key, &reference.encode());
    defer alloc.free(resolved);
    try std.testing.expectEqualSlices(u8, artifact, resolved);
}

test "source vector payloads ANN references share bytes across WAL checkpoint and immutable leases" {
    try testAnnReferenceLeases(false);
    try testAnnReferenceLeases(true);
}

fn testAnnReferenceLeases(published: bool) !void {
    for ([_]vector_block.Encoding{ .float32, .float16 }) |encoding| {
        var allocator_state: @import("test_allocator.zig").TestAllocator = .{};
        defer allocator_state.deinit();
        const alloc = allocator_state.allocator();
        var memory = lsm.MemoryStorage.init(alloc);
        defer memory.deinit();
        var source = try Store.openWithEncoding(alloc, memory.storage(), "/shared-source", false, encoding);
        defer source.deinit();
        source.positional_batch_reads = false;
        source.snapshot_reads = published;
        if (source.location_cache) |cache| cache.deinit();
        source.location_cache = try native.ReferenceLocationCache.create(alloc, 1);
        const keys = @import("internal_keys.zig");
        const key = try keys.embeddingArtifactKeyForDocumentAlloc(alloc, "doc", "model-a");
        defer alloc.free(key);
        var vector: [128]f32 = @splat(0.25);
        const artifact = try codec.encodeDenseEmbeddingAlloc(alloc, 17, &vector);
        defer alloc.free(artifact);
        const session = try payload.Session.create(alloc, source.interface());
        const ref = try payload.Reference.decode(try session.put(key, artifact));
        try session.prepareCommit();
        session.committed = true;
        session.release();
        var snapshot = try source.snapshot(alloc);
        defer snapshot.deinit();
        var ann = try native.Store.open(alloc, memory.storage(), "/shared-ann");
        defer ann.deinit();
        try ann.publishEmptyBase(1, 0, .{ .shard_count = 16, .encoding = .artifact_reference });
        try ann.appendBatch(1, &.{.{ .kind = .upsert, .key = key, .source_sequence = 1, .revision = 71, .reference = .{ .digest = ref.digest, .dims = 128 } }}, 1, .{});
        try std.testing.expect(ann.wal_committed_bytes < 512);
        var opened = try native.Store.openWithBlocks(alloc, memory.storage(), "/shared-ann");
        defer opened.deinit();
        opened.external_payloads = &snapshot;
        const first = try opened.get(key, 1, 71);
        var scratch: [128]f32 = undefined;
        try std.testing.expectEqualSlices(f32, &vector, try first.vector.decodeExactInto(&scratch));
        try std.testing.expectEqual(@as(u64, 71), first.vector.revision);
        try std.testing.expect(try opened.checkpointWalToDelta(true));
        var checkpointed = try native.Store.openWithBlocks(alloc, memory.storage(), "/shared-ann");
        defer checkpointed.deinit();
        // Raw serving files contain only the immutable digest, never the vector.
        const raw = try checkpointed.get(key, 1, 71);
        try std.testing.expectEqual(.artifact_reference, raw.vector.encoding);
        try std.testing.expectEqualSlices(u8, &ref.digest, raw.vector.bytes);
        checkpointed.external_payloads = &snapshot;
        const location = try checkpointed.locateHashed(key, vector_block.keyHash(key), 1, 71);
        var bytes: [512]u8 = undefined;
        var requests = [_]native.ExactReadRequest{.{ .located = location.vector, .scratch = &bytes }};
        _ = try checkpointed.readExactIntoBatch(null, &requests);
        try std.testing.expectEqualSlices(f32, &vector, try requests[0].value.?.decodeExactInto(&scratch));
        try source.checkpoint();
        // The old ANN source lease remains valid after source WAL rotation.
        const after = try checkpointed.get(key, 1, 71);
        try std.testing.expectEqualSlices(f32, &vector, try after.vector.decodeExactInto(&scratch));
        var source_blocks = try source.snapshot(alloc);
        defer source_blocks.deinit();
        checkpointed.external_payloads = &source_blocks;
        try std.testing.expectEqual(encoding, checkpointed.payloadEncoding());
        const block_location = try checkpointed.locateHashed(key, vector_block.keyHash(key), 1, 71);
        try std.testing.expect(block_location.vector == .block);
        const bound_row = checkpointed.sourceRow(block_location.vector).?;
        const rebound = try checkpointed.bindSourceRow(bound_row);
        try std.testing.expectEqualDeep(block_location.vector, rebound);
        try std.testing.expectError(error.CorruptedVectorBlock, checkpointed.bindSourceRow(.{
            .reader = bound_row.reader,
            .row = std.math.maxInt(u32),
            .source_sequence = 1,
            .revision = 71,
        }));
        try std.testing.expect(checkpointed.sourceRow(location.vector) == null); // source WAL
        const hits_before = source.location_cache.?.hits.load(.monotonic);
        _ = try checkpointed.locateHashed(key, vector_block.keyHash(key), 1, 71);
        try std.testing.expectEqual(hits_before + 1, source.location_cache.?.hits.load(.monotonic));
        requests[0] = .{ .located = block_location.vector, .scratch = &bytes };
        _ = try checkpointed.readExactIntoBatch(null, &requests);
        try std.testing.expectEqualSlices(f32, &vector, try requests[0].value.?.decodeExactInto(&scratch));
        try std.testing.expect(try checkpointed.compactDeltasToBase());
        // The shared hint must rebind after relocation, while an old query
        // can still resolve through its pinned source files independently.
        try std.testing.expect(try source.opened.compactDeltasToBaseWithShardCount(64, 4096));
        const relocated = try native.Store.openWithBlocksReusing(alloc, &source.opened);
        source.opened.deinit();
        source.opened = relocated;
        source.publishReadView(try source.prepareReadPublication(&source.opened));
        var new_source = try source.snapshot(alloc);
        defer new_source.deinit();
        checkpointed.external_payloads = &new_source;
        const misses_before = source.location_cache.?.misses.load(.monotonic);
        const new_value = try checkpointed.viewExact((try checkpointed.locateHashed(key, vector_block.keyHash(key), 1, 71)).vector);
        try std.testing.expectEqualSlices(f32, &vector, try new_value.decodeExactInto(&scratch));
        try std.testing.expectEqual(misses_before + 1, source.location_cache.?.misses.load(.monotonic));
        checkpointed.external_payloads = &source_blocks;
        const old_value = try checkpointed.viewExact((try checkpointed.locateHashed(key, vector_block.keyHash(key), 1, 71)).vector);
        try std.testing.expectEqualSlices(f32, &vector, try old_value.decodeExactInto(&scratch));
        try std.testing.expectEqual(misses_before + 2, source.location_cache.?.misses.load(.monotonic));
        // A retained generation's direct row survives compaction/publication,
        // with logical artifact version intact. Never transplant it to new_source.
        const bound_old = try checkpointed.viewExact(try checkpointed.bindSourceRow(bound_row));
        try std.testing.expectEqual(@as(u64, 71), bound_old.revision);
        try std.testing.expectEqualSlices(f32, &vector, try bound_old.decodeExactInto(&scratch));
    }
}

test "source vector payloads defer collection until a fenced ANN generation is rebuilt" {
    const alloc = std.testing.allocator;
    var memory = lsm.MemoryStorage.init(alloc);
    defer memory.deinit();
    var backend = @import("mem_backend.zig").Backend.init(alloc, .{});
    defer backend.close();
    var raw = try backend.runtimeStore(alloc, .{ .name = "docs" });
    defer raw.deinit();
    var primary = try @import("docstore.zig").DocStore.openRuntime(alloc, &raw);
    defer primary.close();
    var source = try Store.open(alloc, memory.storage(), "/source-rebuild", false);
    defer source.deinit();
    const root = "/ann-rebuild";
    source.ann_reference_root = try alloc.dupe(u8, root);
    const artifact = try codec.encodeDenseEmbeddingAlloc(alloc, 1, &.{ 1, 2, 3 });
    defer alloc.free(artifact);
    const ref = try payload.Reference.forArtifact("orphan", artifact);
    try Store.prepare(&source, &.{.{ .reference = ref, .artifact = artifact }});
    {
        var ann = try native.Store.open(alloc, memory.storage(), root);
        defer ann.deinit();
        try ann.publishEmptyBase(1, 0, .{ .shard_count = 2, .encoding = .artifact_reference });
    }
    try native.Store.requirePrimaryRebuild(alloc, memory.storage(), root, null);
    // During crash recovery the maintenance drain can run ahead of ANN repair.
    // Neither caller may treat an unreadable projection as an empty live set.
    try std.testing.expect(!try source.collectBackgroundStepDeferredMark(&raw, 4096));
    try std.testing.expect(!try source.collect(&raw));
    try std.testing.expectEqual(2, source.stats.collection_deferrals);
    try std.testing.expect(!source.collectionPending());
    try std.testing.expectEqual(1, source.stats.retained_payloads);
    {
        var repair = try native.Store.openRepairWriter(alloc, memory.storage(), root, .{});
        defer repair.deinit();
        _ = try repair.buildBaseFromArtifacts(&primary, 2, 0, .{ .shard_count = 2, .encoding = .artifact_reference });
    }
    try std.testing.expect(try source.collectStep(&raw, std.math.maxInt(u64)));
    try std.testing.expectEqual(0, source.stats.retained_payloads);
}

test "source vector payloads collection retains lagging durable ANN versions and old query leases" {
    for ([_]bool{ false, true }) |outside_lock| {
        var allocator_state: @import("test_allocator.zig").TestAllocator = .{};
        defer allocator_state.deinit();
        const alloc = allocator_state.allocator();
        const mem = @import("mem_backend.zig");
        const docs = @import("docstore.zig");
        const keys = @import("internal_keys.zig");
        var memory = lsm.MemoryStorage.init(alloc);
        defer memory.deinit();
        var source = try Store.open(alloc, memory.storage(), "/source-ann-gc", false);
        defer source.deinit();
        source.mark_step_rows = 1;
        source.mark_outside_lock = outside_lock;
        source.ann_reference_root = try alloc.dupe(u8, "/ann-gc");
        var backend = mem.Backend.init(alloc, .{});
        defer backend.close();
        var raw = try backend.runtimeStore(alloc, .{ .name = "docs" });
        defer raw.deinit();
        var store = try docs.DocStore.openRuntime(alloc, &raw);
        defer store.close();
        store.payload_store = source.interface();
        const key = try keys.embeddingArtifactKeyForDocumentAlloc(alloc, "doc", "model");
        defer alloc.free(key);
        const first = try codec.encodeDenseEmbeddingAlloc(alloc, 1, &.{ 1, 2, 3 });
        defer alloc.free(first);
        const second = try codec.encodeDenseEmbeddingAlloc(alloc, 2, &.{ 4, 5, 6 });
        defer alloc.free(second);
        try store.put(key, first);
        const ref = try payload.Reference.forArtifact(key, first);
        var ann = try native.Store.open(alloc, memory.storage(), "/ann-gc");
        defer ann.deinit();
        try ann.publishEmptyBase(1, 0, .{ .shard_count = 16, .encoding = .artifact_reference });
        try ann.appendBatch(1, &.{.{ .kind = .upsert, .key = key, .source_sequence = 1, .revision = 71, .reference = .{ .digest = ref.digest, .dims = 3 } }}, 1, .{});
        var old_query = try source.snapshot(alloc);
        defer old_query.deinit();
        try store.put(key, second);
        // A durable lagging ANN version remains reachable after primary overwrite.
        while (!try source.collect(&raw)) {}
        try std.testing.expectEqual(@as(u64, 2), source.statsSnapshot().retained_payloads);
        try ann.appendBatch(2, &.{.{ .kind = .tombstone, .key = key, .source_sequence = 2, .revision = 72 }}, 2, .{});
        var opened = try native.Store.openWithBlocks(alloc, memory.storage(), "/ann-gc");
        defer opened.deinit();
        try std.testing.expect(try opened.checkpointWalToDelta(true));
        try std.testing.expect(try opened.compactDeltasToBase());
        while (!try source.collect(&raw)) {}
        try std.testing.expectEqual(@as(u64, 1), source.statsSnapshot().retained_payloads);
        // A pinned old query still sees its immutable bytes after both owners collect.
        const retained = try old_query.get(&ref.digest, std.math.maxInt(u64), 1);
        var scratch: [3]f32 = undefined;
        try std.testing.expectEqualSlices(f32, &.{ 1, 2, 3 }, try retained.vector.decodeExactInto(&scratch));
        // Restart recovers current ownership; no old live source reference is needed.
        var recovered = try Store.open(alloc, memory.storage(), "/source-ann-gc", false);
        defer recovered.deinit();
        try std.testing.expectEqual(@as(u64, 1), recovered.statsSnapshot().retained_payloads);
        try std.testing.expectEqual(@as(u64, 1), source.stats.collection_mark_max_step_rows);
    }
}

test "source vector payloads retain online consolidation output for serving" {
    const alloc = std.testing.allocator;
    const Probe = struct {
        const io = lsm.storage_io;
        var block_sink: io.AtomicWriteSink.VTable = undefined;
        var normal: usize = 0;
        var cold: usize = 0;
        var cached: usize = 0;

        fn begin(ptr: *anyopaque, allocator: Allocator, path: []const u8) !io.AtomicWriteSink {
            const memory: *lsm.MemoryStorage = @ptrCast(@alignCast(ptr));
            var sink = try memory.storage().beginAtomicWrite(allocator, path);
            if (std.mem.endsWith(u8, path, ".afvb")) {
                block_sink = sink.vtable.*;
                block_sink.set_cache_intent = record;
                sink.vtable = &block_sink;
            }
            return sink;
        }

        fn record(_: *anyopaque, intent: io.AtomicWriteCacheIntent) void {
            switch (intent) {
                .normal => normal += 1,
                .cold_sequential, .cold_sequential_small => cold += 1,
                .cached_sequential => cached += 1,
            }
        }
    };

    const override = if (@import("builtin").link_libc) std.c.getenv("ANTFLY_EXPERIMENT_VECTOR_WRITE_CACHE") else null;
    const warm_all = if (override) |value| std.mem.eql(u8, std.mem.span(value), "all") else false;
    const artifact = try codec.encodeDenseEmbeddingAlloc(alloc, 1, &.{ 1, 2, 3 });
    defer alloc.free(artifact);
    const ref = try payload.Reference.forArtifact("model", artifact);
    for ([_]bool{ false, true }) |reshard| {
        var memory = lsm.MemoryStorage.init(alloc);
        defer memory.deinit();
        var storage = memory.storage();
        var vtable = storage.vtable.*;
        vtable.begin_atomic_write = Probe.begin;
        storage.vtable = &vtable;
        var source = try Store.open(alloc, storage, "/online-base-cache", false);
        defer source.deinit();
        try Store.prepare(&source, &.{.{ .reference = ref, .artifact = artifact }});
        const initial_shards = source.opened.store.manifest.?.shard_count;
        const shards = if (reshard) 2 * initial_shards else initial_shards;
        source.segment_sizing = .{ .target_bytes = 1, .min_shards = shards, .max_shards = shards };

        Probe.normal = 0;
        Probe.cold = 0;
        Probe.cached = 0;
        const stopping = std.atomic.Value(bool).init(false);
        var available: u64 = 0;
        var manager = resources.ResourceManager.init(.{});
        defer manager.deinit(alloc);
        try manager.installCapacitySource(.{ .domain_id = 1, .ptr = &available, .observe = struct {
            fn observe(ptr: *anyopaque) !resources.CapacityObservation {
                const bytes: *u64 = @ptrCast(@alignCast(ptr));
                return .{ .available_bytes = bytes.* };
            }
        }.observe });
        source.preparation_manager = &manager;
        defer source.preparation_manager = null;
        source.requestConsolidation();
        try std.testing.expectError(error.CapacityUnavailable, source.runRequestedConsolidation(&stopping));
        try std.testing.expect(source.consolidation_requested.load(.acquire));
        try std.testing.expectEqual(@as(usize, if (warm_all) 0 else 1), Probe.cached);
        const prior = try Store.resolve(&source, alloc, "model", ref);
        defer alloc.free(prior);
        try std.testing.expectEqualSlices(u8, artifact, prior);
        var output_bytes = @as(u64, shards) * 4096 + source.opened.store.wal_committed_bytes;
        for (source.opened.blocks) |block| output_bytes += block.len();
        available = manager.disk_safety_floor_bytes + output_bytes;
        if (reshard) {
            // One output fits, but its temporary reshard spools do not.
            try std.testing.expectError(error.CapacityUnavailable, source.runRequestedConsolidation(&stopping));
            available += output_bytes;
        }
        {
            var other = try manager.reserveCapacity(alloc, 1, 1, .{ .available_bytes = available }, time.monotonicNs());
            defer other.release();
            try std.testing.expectError(error.CapacityUnavailable, source.runRequestedConsolidation(&stopping));
        }
        try std.testing.expect(try source.runRequestedConsolidation(&stopping));
        try std.testing.expectEqual(shards, source.opened.store.manifest.?.shard_count);
        if (warm_all) {
            try std.testing.expectEqual(@as(usize, shards) + 1, Probe.normal);
            try std.testing.expectEqual(@as(usize, 0), Probe.cold + Probe.cached);
        } else {
            try std.testing.expectEqual(@as(usize, shards) + 1, Probe.cached);
            try std.testing.expectEqual(@as(usize, 0), Probe.cold);
        }
        const resolved = try Store.resolve(&source, alloc, "model", ref);
        defer alloc.free(resolved);
        try std.testing.expectEqualSlices(u8, artifact, resolved);
    }
}

test "source vector payloads adaptive segments retain mixed dimensions through growth and restart" {
    var allocator_state: @import("test_allocator.zig").TestAllocator = .{};
    defer allocator_state.deinit();
    const alloc = allocator_state.allocator();
    const keys = @import("internal_keys.zig");
    var memory = lsm.MemoryStorage.init(alloc);
    defer memory.deinit();
    var source = try Store.open(alloc, memory.storage(), "/adaptive-source", false);
    defer source.deinit();
    source.append_only = false;
    source.selective_gc = false;
    source.segment_sizing = .{ .target_bytes = 512, .min_shards = 1, .max_shards = 32 };
    const key_a = try keys.embeddingArtifactKeyForDocumentAlloc(alloc, "doc", "model-a");
    defer alloc.free(key_a);
    const key_b = try keys.embeddingArtifactKeyForDocumentAlloc(alloc, "doc", "model-b");
    defer alloc.free(key_b);
    const a = try codec.encodeDenseEmbeddingAlloc(alloc, 1, &.{ 1, 2, 3 });
    defer alloc.free(a);
    var medium: [128]f32 = @splat(0.125);
    const b = try codec.encodeDenseEmbeddingAlloc(alloc, 1, &medium);
    defer alloc.free(b);
    const first = try payload.Session.create(alloc, source.interface());
    const ref_a = try payload.Reference.decode(try first.put(key_a, a));
    const ref_b = try payload.Reference.decode(try first.put(key_b, b));
    try first.prepareCommit();
    first.committed = true;
    first.release();
    var old_reader = try source.snapshot(alloc);
    defer old_reader.deinit();
    try source.checkpoint();
    const first_shards = source.opened.store.manifest.?.shard_count;
    try std.testing.expect(first_shards < 128);
    var wide: [1024]f32 = @splat(0.75);
    const replacement = try codec.encodeDenseEmbeddingAlloc(alloc, 2, &wide);
    defer alloc.free(replacement);
    const update = try payload.Session.create(alloc, source.interface());
    const ref_new = try payload.Reference.decode(try update.put(key_b, replacement));
    try update.prepareCommit();
    update.committed = true;
    update.release();
    try source.checkpoint();
    try std.testing.expect(source.opened.store.manifest.?.shard_count > first_shards);
    try std.testing.expectEqual(@as(u32, 128), (try old_reader.get(&ref_b.digest, std.math.maxInt(u64), 1)).vector.dims);
    var reopened = try Store.open(alloc, memory.storage(), "/adaptive-source", false);
    defer reopened.deinit();
    try std.testing.expectEqual(@as(u64, 3), reopened.stats.retained_payloads);
    try std.testing.expectEqual(@as(u32, 3), (try reopened.opened.get(&ref_a.digest, std.math.maxInt(u64), 1)).vector.dims);
    try std.testing.expectEqual(@as(u32, 128), (try reopened.opened.get(&ref_b.digest, std.math.maxInt(u64), 1)).vector.dims);
    const current = (try reopened.opened.get(&ref_new.digest, std.math.maxInt(u64), 1)).vector;
    var scratch: [1024]f32 = undefined;
    try std.testing.expectEqualSlices(f32, &wide, try current.decodeExactInto(&scratch));
}

test "source vector payloads incremental collection retains updates retries deletes and old readers" {
    for ([_]usize{ 0, 1, 2, 3 }) |mark_rows| {
        var allocator_state: @import("test_allocator.zig").TestAllocator = .{};
        defer allocator_state.deinit();
        const alloc = allocator_state.allocator();
        const docs = @import("docstore.zig");
        const backend_mod = @import("lsm_backend.zig");
        const keys = @import("internal_keys.zig");
        var memory = lsm.MemoryStorage.init(alloc);
        defer memory.deinit();
        var backend = try backend_mod.Backend.open(alloc, "/incremental-primary", .{ .storage = memory.storage() });
        defer backend.close();
        var raw = try backend.runtimeStore(alloc, .{ .name = "docs" });
        defer raw.deinit();
        var source = try Store.open(alloc, memory.storage(), "/incremental", false);
        defer source.deinit();
        source.mark_step_rows = @min(mark_rows, 1);
        source.mark_outside_lock = mark_rows >= 2;
        source.detached_collection = mark_rows == 3;
        source.collection_reader_test_hook = struct {
            fn run(owner: *Store) !void {
                try std.testing.expect(owner.mutex.tryLock());
                owner.mutex.unlock();
            }
        }.run;
        source.append_only = false;
        source.selective_gc = false;
        var store = try docs.DocStore.openRuntime(alloc, &raw);
        defer store.close();
        store.payload_store = source.interface();
        const key = try keys.embeddingArtifactKeyForDocumentAlloc(alloc, "doc", "model-a");
        defer alloc.free(key);
        const other = try keys.embeddingArtifactKeyForDocumentAlloc(alloc, "doc", "model-b");
        defer alloc.free(other);
        const first = try codec.encodeDenseEmbeddingAlloc(alloc, 1, &.{ 1, 2, 3 });
        defer alloc.free(first);
        const second = try codec.encodeDenseEmbeddingAlloc(alloc, 2, &.{ 4, 5, 6, 7 });
        defer alloc.free(second);
        try store.put(key, first);
        try store.put(key, second);
        // The first version is now an orphan, excluded from the mark.
        try std.testing.expect(!try source.collectStep(&raw, 1));
        try std.testing.expect(source.collectionPending());
        try store.put(key, second); // retry before the scan reaches its existing owner
        try store.put(key, first); // retry resurrects an excluded digest
        try store.put(other, second); // independent model with another dimension
        var old = try store.beginReadTxn();
        var old_active = true;
        defer if (old_active) old.abort();
        var mutation = try store.beginWriteTxn();
        try mutation.delete(key);
        try mutation.commit();
        var passes: usize = 0;
        while (!try source.collectStep(&raw, 1)) : (passes += 1) {
            try std.testing.expect(passes < 1024);
        }
        try std.testing.expectEqual(@as(u64, 3), source.stats.retained_payloads);
        try std.testing.expectEqual(@as(u64, 44), source.stats.retained_payload_bytes);
        try std.testing.expectEqualSlices(u8, first, try old.get(key));
        try std.testing.expectError(error.NotFound, store.get(alloc, key));
        const value = try store.get(alloc, other);
        defer alloc.free(value);
        try std.testing.expectEqualSlices(u8, second, value);
        // A post-cut reader pins both pre-cut live objects and all WAL suffixes.
        try std.testing.expect(!try source.collectStep(&raw, std.math.maxInt(u64)));
        old.abort();
        old_active = false;
        if (mark_rows != 0) try std.testing.expectEqual(@as(u64, 1), source.stats.collection_mark_max_step_rows);
        source.mark_step_rows = 0;
        while (!try source.collectStep(&raw, std.math.maxInt(u64))) {}
        try source.advanceCollectionReaders();
        if (source.detached_collection) try std.testing.expect(source.stats.collection_readers_prepared != 0);
        try std.testing.expectEqual(@as(u64, 1), source.stats.retained_payloads);
        try std.testing.expectEqual(@as(u64, 16), source.stats.retained_payload_bytes);
        var reopened = try Store.open(alloc, memory.storage(), "/incremental", false);
        defer reopened.deinit();
        try std.testing.expectEqual(@as(u64, 1), reopened.stats.retained_payloads);
        const ref = try payload.Reference.forArtifact(other, second);
        const restored = try Store.resolve(&reopened, alloc, other, ref);
        defer alloc.free(restored);
        try std.testing.expectEqualSlices(u8, second, restored);
    }
}

test "source vector payloads GC checkpoints before selecting the primary cut" {
    var allocator_state: @import("test_allocator.zig").TestAllocator = .{};
    defer allocator_state.deinit();
    const alloc = allocator_state.allocator();
    const docs = @import("docstore.zig");
    const mem = @import("mem_backend.zig");
    const keys = @import("internal_keys.zig");
    var memory = lsm.MemoryStorage.init(alloc);
    defer memory.deinit();
    var source = try Store.open(alloc, memory.storage(), "/gc-checkpoint-cut", false);
    defer source.deinit();
    source.selective_gc = false;
    source.positional_batch_reads = true;
    var backend = mem.Backend.init(alloc, .{});
    defer backend.close();
    var raw = try backend.runtimeStore(alloc, .{ .name = "docs" });
    defer raw.deinit();
    var store = try docs.DocStore.openRuntime(alloc, &raw);
    defer store.close();
    store.payload_store = source.interface();
    const key = try keys.embeddingArtifactKeyForDocumentAlloc(alloc, "doc", "model");
    defer alloc.free(key);
    // Simulate a delayed maintenance worker. A workerless writer would
    // flatten the extents itself before the directory fills.
    source.background_checkpoint = true;
    // Exhaust the sealed-extent slots so mark setup must fall back to the
    // checkpoint path that releases SourceLock during file construction.
    const max_extents = @import("antfly_vectorindex").vector_block_manifest.wal_extents.max_extents;
    for (0..max_extents + 1) |sequence| {
        const artifact = try codec.encodeDenseEmbeddingAlloc(alloc, sequence, &.{ 1, 2, 3 });
        defer alloc.free(artifact);
        try store.put(key, artifact);
        if (sequence < max_extents) try std.testing.expect(try source.opened.store.sealWal());
    }
    const latest = try codec.encodeDenseEmbeddingAlloc(alloc, 99, &.{ 4, 5, 6 });
    defer alloc.free(latest);
    const Hook = struct {
        var primary: *docs.DocStore = undefined;
        var artifact_key: []const u8 = undefined;
        var artifact: []const u8 = undefined;
        var called: bool = false;
        fn run(_: *Store, phase: Store.CheckpointPhase) !void {
            if (phase != .stage or called) return;
            called = true;
            try primary.put(artifact_key, artifact);
        }
    };
    Hook.primary = &store;
    Hook.artifact_key = key;
    Hook.artifact = latest;
    Hook.called = false;
    source.checkpoint_test_hook = Hook.run;
    defer source.checkpoint_test_hook = null;
    try std.testing.expect(!try source.collect(&raw));
    try std.testing.expect(Hook.called);
    try std.testing.expect(!source.collectionPending());
    source.checkpoint_test_hook = null;
    while (!try source.collect(&raw)) {}
    const ref = try payload.Reference.forArtifact(key, latest);
    var reopened = try Store.open(alloc, memory.storage(), "/gc-checkpoint-cut", false);
    defer reopened.deinit();
    const resolved = try Store.resolve(&reopened, alloc, key, ref);
    defer alloc.free(resolved);
    try std.testing.expectEqualSlices(u8, latest, resolved);
}

test "source vector payloads lock-free session admission invalidates a racing GC cut" {
    var allocator_state: @import("test_allocator.zig").TestAllocator = .{};
    defer allocator_state.deinit();
    const alloc = allocator_state.allocator();
    const docs = @import("docstore.zig");
    const backend_mod = @import("lsm_backend.zig");
    const keys = @import("internal_keys.zig");
    for ([_]bool{ false, true }) |published| {
        for ([_]bool{ false, true }) |retire| {
            var memory = lsm.MemoryStorage.init(alloc);
            defer memory.deinit();
            var backend = try backend_mod.Backend.open(alloc, "/session-epoch-primary", .{ .storage = memory.storage() });
            defer backend.close();
            var raw = try backend.runtimeStore(alloc, .{ .name = "docs" });
            defer raw.deinit();
            var source = try Store.open(alloc, memory.storage(), "/session-epoch-source", false);
            defer source.deinit();
            source.positional_batch_reads = published;
            var store = try docs.DocStore.openRuntime(alloc, &raw);
            defer store.close();
            store.payload_store = source.interface();
            const key = try keys.embeddingArtifactKeyForDocumentAlloc(alloc, "doc", "model");
            defer alloc.free(key);
            const other = try keys.embeddingArtifactKeyForDocumentAlloc(alloc, "keep", "model");
            defer alloc.free(other);
            const artifact = try codec.encodeDenseEmbeddingAlloc(alloc, 1, &.{ 1, 2, 3 });
            defer alloc.free(artifact);
            try store.put(key, artifact);
            try store.put(other, artifact);
            const Probe = struct {
                store: *docs.DocStore,
                raw: *erased.Store,
                key: []const u8,
                retire: bool,
                old: ?docs.DocStore.Txn = null,
                fn run(ptr: *anyopaque) !void {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    self.old = try self.store.beginReadTxn();
                    // Delete primary ownership after the reader selects its
                    // version, before GC selects its newer primary snapshot.
                    var mutation = try self.raw.beginWrite();
                    mutation.delete(self.key) catch |err| {
                        mutation.abort();
                        return err;
                    };
                    try mutation.commit();
                    if (self.retire) {
                        self.old.?.abort();
                        self.old = null;
                    }
                }
            };
            var probe: Probe = .{ .store = &store, .raw = &raw, .key = key, .retire = retire };
            defer if (probe.old) |*old| old.abort();
            source.mark_snapshot_test_hook = .{ .ctx = &probe, .call = Probe.run };
            try std.testing.expect(!try source.collect(&raw));
            try std.testing.expect(!source.collectionPending());
            try std.testing.expectEqual(@as(u64, 2), source.stats.retained_payloads);
            if (probe.old) |*old| {
                try std.testing.expectEqualSlices(u8, artifact, try old.get(key));
                old.abort();
                probe.old = null;
            }
            source.mark_snapshot_test_hook = null;
            try std.testing.expect(try source.collect(&raw));
            try std.testing.expectEqual(@as(u64, 1), source.stats.retained_payloads);
            var lease = try source.snapshot(alloc);
            defer lease.deinit();
            source.poison();
            try std.testing.expectError(error.VectorPayloadStorePoisoned, store.get(alloc, other));
            const reference = try payload.Reference.forArtifact(other, artifact);
            try std.testing.expect((try lease.get(&reference.digest, std.math.maxInt(u64), 1)) == .vector);
        }
    }
}

test "source vector payloads abandoned incremental copy leaves recoverable authority" {
    for ([_]usize{ 0, 1, 2 }) |mark_rows| {
        var allocator_state: @import("test_allocator.zig").TestAllocator = .{};
        defer allocator_state.deinit();
        const alloc = allocator_state.allocator();
        const docs = @import("docstore.zig");
        const mem = @import("mem_backend.zig");
        const keys = @import("internal_keys.zig");
        var memory = lsm.MemoryStorage.init(alloc);
        defer memory.deinit();
        var backend = mem.Backend.init(alloc, .{});
        defer backend.close();
        var raw = try backend.runtimeStore(alloc, .{ .name = "docs" });
        defer raw.deinit();
        const key = try keys.embeddingArtifactKeyForDocumentAlloc(alloc, "doc", "model");
        defer alloc.free(key);
        const first = try codec.encodeDenseEmbeddingAlloc(alloc, 1, &.{ 1, 2, 3 });
        defer alloc.free(first);
        const second = try codec.encodeDenseEmbeddingAlloc(alloc, 2, &.{ 4, 5, 6 });
        defer alloc.free(second);
        {
            var source = try Store.open(alloc, memory.storage(), "/abandoned-copy", false);
            defer source.deinit();
            source.mark_step_rows = @min(mark_rows, 1);
            source.mark_outside_lock = mark_rows == 2;
            source.append_only = false;
            source.selective_gc = false;
            var store = try docs.DocStore.openRuntime(alloc, &raw);
            defer store.close();
            store.payload_store = source.interface();
            try store.put(key, first);
            try store.put(key, second);
            try std.testing.expect(!try source.collectStep(&raw, 1));
            try store.put(key, first);
            // DB shutdown cancels the primary snapshot before closing core.
            source.cancelMarking();
            try std.testing.expect(source.marking == null);
            // No new CURRENT was published; reopen must use the old base+WAL.
        }
        var source = try Store.open(alloc, memory.storage(), "/abandoned-copy", false);
        defer source.deinit();
        source.append_only = false;
        source.selective_gc = false;
        try std.testing.expect(try source.collectStep(&raw, std.math.maxInt(u64)));
        var store = try docs.DocStore.openRuntime(alloc, &raw);
        defer store.close();
        store.payload_store = source.interface();
        const restored = try store.get(alloc, key);
        defer alloc.free(restored);
        try std.testing.expectEqualSlices(u8, first, restored);
        try std.testing.expectEqual(@as(u64, 1), source.stats.retained_payloads);
    }
}

test "source vector payloads checkpoint receipt invalidates on delete and source preparation" {
    var allocator_state: @import("test_allocator.zig").TestAllocator = .{};
    defer allocator_state.deinit();
    const alloc = allocator_state.allocator();
    const docs = @import("docstore.zig");
    const mem = @import("mem_backend.zig");
    const keys = @import("internal_keys.zig");
    var memory = lsm.MemoryStorage.init(alloc);
    defer memory.deinit();
    var backend = mem.Backend.init(alloc, .{});
    defer backend.close();
    var raw = try backend.runtimeStore(alloc, .{ .name = "docs" });
    defer raw.deinit();
    var source = try Store.open(alloc, memory.storage(), "/receipt", false);
    defer source.deinit();
    source.checkpoint_receipts = true;
    var store = try docs.DocStore.openRuntime(alloc, &raw);
    defer store.close();
    store.payload_store = source.interface();
    const key = try keys.embeddingArtifactKeyForDocumentAlloc(alloc, "doc", "model");
    defer alloc.free(key);
    const artifact = try codec.encodeDenseEmbeddingAlloc(alloc, 1, &.{ 1, 2, 3 });
    defer alloc.free(artifact);
    try store.put(key, artifact);
    try std.testing.expect(try source.collectStep(&raw, std.math.maxInt(u64)));
    const collections = source.stats.collections;
    try std.testing.expect(try source.loadCheckpointReceipt());
    try std.testing.expect(try source.collectStep(&raw, std.math.maxInt(u64)));
    try std.testing.expectEqual(collections, source.stats.collections);
    // Aborting a deletion must leave the epoch and checkpoint proof intact.
    var aborted = try store.beginWriteTxn();
    try aborted.delete(key);
    aborted.abort();
    try std.testing.expect(try source.collectStep(&raw, std.math.maxInt(u64)));
    try std.testing.expectEqual(collections, source.stats.collections);
    var txn = try store.beginWriteTxn();
    try txn.delete(key);
    try txn.commit();
    try std.testing.expect(try source.collectStep(&raw, std.math.maxInt(u64)));
    try std.testing.expectEqual(@as(u64, 0), source.stats.retained_payloads);
    try store.put(key, artifact);
    try std.testing.expect(!try source.loadCheckpointReceipt());
    try std.testing.expect(try source.collectStep(&raw, std.math.maxInt(u64)));
    try std.testing.expectEqual(@as(u64, 1), source.stats.retained_payloads);
    try memory.storage().writeFileAbsolute("/receipt/SOURCE_CHECKPOINT", "corrupt");
    try std.testing.expect(!try source.loadCheckpointReceipt());
}

test "source vector payloads incremental collection fences ambiguous CURRENT and recovers" {
    @import("antfly_test_error_logs").expectErrorLogs(1);
    var allocator_state: @import("test_allocator.zig").TestAllocator = .{};
    defer allocator_state.deinit();
    const alloc = allocator_state.allocator();
    const docs = @import("docstore.zig");
    const mem = @import("mem_backend.zig");
    const keys = @import("internal_keys.zig");
    var memory = lsm.MemoryStorage.init(alloc);
    defer memory.deinit();
    var backend = mem.Backend.init(alloc, .{});
    defer backend.close();
    var raw = try backend.runtimeStore(alloc, .{ .name = "docs" });
    defer raw.deinit();
    var source = try Store.open(alloc, memory.storage(), "/ambiguous-collection", false);
    defer source.deinit();
    source.append_only = false;
    source.selective_gc = false;
    var store = try docs.DocStore.openRuntime(alloc, &raw);
    defer store.close();
    store.payload_store = source.interface();
    const key = try keys.embeddingArtifactKeyForDocumentAlloc(alloc, "doc", "model");
    defer alloc.free(key);
    const first = try codec.encodeDenseEmbeddingAlloc(alloc, 1, &.{ 1, 2, 3 });
    defer alloc.free(first);
    const second = try codec.encodeDenseEmbeddingAlloc(alloc, 2, &.{ 4, 5, 6 });
    defer alloc.free(second);
    try store.put(key, first);
    try store.put(key, second);
    try std.testing.expect(!try source.collectStep(&raw, 1));
    try store.put(key, first);
    generation_publication.injectPostPublishFailuresForTest(2);
    defer generation_publication.injectPostPublishFailuresForTest(0);
    try std.testing.expectError(error.GenerationPublicationDurabilityUncertain, source.collectStep(&raw, std.math.maxInt(u64)));
    try std.testing.expect(source.poisoned);
    try std.testing.expectError(error.VectorPayloadStorePoisoned, store.get(alloc, key));
    var reopened = try Store.open(alloc, memory.storage(), "/ambiguous-collection", false);
    defer reopened.deinit();
    try std.testing.expect(try reopened.collectStep(&raw, std.math.maxInt(u64)));
    const ref = try payload.Reference.forArtifact(key, first);
    const value = try Store.resolve(&reopened, alloc, key, ref);
    defer alloc.free(value);
    try std.testing.expectEqualSlices(u8, first, value);
}

test "source vector payloads delete-only ambiguous primary commit fences collection" {
    var allocator_state: @import("test_allocator.zig").TestAllocator = .{};
    defer allocator_state.deinit();
    const alloc = allocator_state.allocator();
    const docs = @import("docstore.zig");
    const mem = @import("mem_backend.zig");
    const keys = @import("internal_keys.zig");
    for ([_]bool{ false, true }) |committed| {
        var memory = lsm.MemoryStorage.init(alloc);
        defer memory.deinit();
        var backend = mem.Backend.init(alloc, .{});
        defer backend.close();
        var raw = try backend.runtimeStore(alloc, .{ .name = "docs" });
        defer raw.deinit();
        const key = try keys.embeddingArtifactKeyForDocumentAlloc(alloc, "doc", "model");
        defer alloc.free(key);
        const artifact = try codec.encodeDenseEmbeddingAlloc(alloc, 1, &.{ 1, 2, 3 });
        defer alloc.free(artifact);
        {
            var source = try Store.open(alloc, memory.storage(), "/ambiguous-delete", false);
            defer source.deinit();
            var store = try docs.DocStore.openRuntime(alloc, &raw);
            defer store.close();
            store.payload_store = source.interface();
            try store.put(key, artifact);
            var txn = try store.beginWriteTxn();
            try txn.delete(key);
            try txn.payload_session.?.stageReferenceEpoch(&txn);
            txn.payload_session.?.primary_commit_attempted = true;
            if (committed) {
                try txn.write.?.commit();
                txn.write = null;
            }
            txn.abort();
            try std.testing.expectEqual(@as(u64, 1), source.stats.unresolved_primary_commits);
            try std.testing.expect(!try source.collectStep(&raw, std.math.maxInt(u64)));
        }
        var reopened = try Store.open(alloc, memory.storage(), "/ambiguous-delete", false);
        defer reopened.deinit();
        try std.testing.expect(try reopened.collectStep(&raw, std.math.maxInt(u64)));
        try std.testing.expectEqual(@as(u64, if (committed) 0 else 1), reopened.stats.retained_payloads);
        var txn = try raw.beginRead();
        defer txn.abort();
        try std.testing.expectEqual(@as(u64, if (committed) 2 else 1), try Store.primaryReferenceEpoch(&txn));
    }
}

test "source vector payloads writable startup reclaims abandoned temporary outputs" {
    var allocator_state: @import("test_allocator.zig").TestAllocator = .{};
    defer allocator_state.deinit();
    const alloc = allocator_state.allocator();
    var memory = lsm.MemoryStorage.init(alloc);
    defer memory.deinit();
    {
        var source = try Store.open(alloc, memory.storage(), "/temporary-outputs", false);
        defer source.deinit();
    }
    const abandoned = [_][]const u8{
        "block-2-0.afvb.tmp-123",
        "wal-2.afvw.tmp-456",
        "SOURCE_CHECKPOINT.tmp-9",
        "SOURCE_DIRECTORY.tmp-8",
        "GC_DEADLINE.tmp-6",
        "CURRENT.tmp-7",
        "spool-1234567890abcdef1234567890abcdef-7.tmp",
        "compact-9-3.tmp.tmp-0",
    };
    for (abandoned) |name| {
        const path = try std.fs.path.join(alloc, &.{ "/temporary-outputs", name });
        defer alloc.free(path);
        try memory.storage().writeFileAbsolute(path, "unpublished bytes");
    }
    try memory.storage().writeFileAbsolute("/temporary-outputs/notes.tmp-1", "unrelated");
    {
        var readonly = try Store.open(alloc, memory.storage(), "/temporary-outputs", true);
        defer readonly.deinit();
        for (abandoned) |name| {
            const path = try std.fs.path.join(alloc, &.{ "/temporary-outputs", name });
            defer alloc.free(path);
            try std.testing.expectEqual(@as(u64, 17), try memory.storage().fileSize(path));
        }
    }
    var reopened = try Store.open(alloc, memory.storage(), "/temporary-outputs", false);
    defer reopened.deinit();
    for (abandoned) |name| {
        const path = try std.fs.path.join(alloc, &.{ "/temporary-outputs", name });
        defer alloc.free(path);
        try std.testing.expectError(error.FileNotFound, memory.storage().fileSize(path));
    }
    try std.testing.expectEqual(@as(u64, 9), try memory.storage().fileSize("/temporary-outputs/notes.tmp-1"));
}

test "source vector payloads append segments beyond legacy chain and ignore stale directory hints" {
    var allocator_state: @import("test_allocator.zig").TestAllocator = .{};
    defer allocator_state.deinit();
    const alloc = allocator_state.allocator();
    var memory = lsm.MemoryStorage.init(alloc);
    defer memory.deinit();
    var source = try Store.open(alloc, memory.storage(), "/append-source", false);
    defer source.deinit();
    source.append_only = true;
    if (source.directory == null) source.directory = try @import("source_location_directory.zig").Directory.create(alloc);
    source.opened.source_directory = source.directory;
    var first: payload.Reference = undefined;
    for (0..70) |i| {
        const artifact = try codec.encodeDenseEmbeddingAlloc(alloc, i, &.{ @floatFromInt(i), 0.25 });
        defer alloc.free(artifact);
        const ref = try payload.Reference.forArtifact("model-a", artifact);
        if (i == 0) first = ref;
        try Store.prepare(&source, &.{.{ .reference = ref, .artifact = artifact }});
        try source.checkpoint();
    }
    try std.testing.expectEqual(@as(?u64, 0), source.opened.baseVectorCount());
    try std.testing.expectEqual(@as(usize, 70), source.opened.readers.len);
    try std.testing.expectEqual(@as(u64, 2), source.opened.readers[0].generation);
    // A directory hint is disposable even when its checksum is intact.
    try source.directory.?.entries.put(first.digest, .{ .generation = 99999, .shard = 0 });
    const found = try source.opened.get(&first.digest, std.math.maxInt(u64), 1);
    try std.testing.expect(found == .vector);
    try source.directory.?.save(memory.storage(), "/append-source");
    var reopened = try Store.open(alloc, memory.storage(), "/append-source", true);
    defer reopened.deinit();
    const after = try reopened.opened.get(&first.digest, std.math.maxInt(u64), 1);
    try std.testing.expect(after == .vector);
    const current = try memory.storage().readFileAlloc(alloc, "/append-source/CURRENT", 1024 * 1024);
    defer alloc.free(current);
    try std.testing.expectEqual(@as(u16, 6), std.mem.readInt(u16, current[8..10], .big));
}

test "source vector payloads selective collection preserves cold files old leases and post cut changes" {
    for ([_]usize{ 0, 1, 2 }) |mark_rows| {
        var allocator_state: @import("test_allocator.zig").TestAllocator = .{};
        defer allocator_state.deinit();
        const alloc = allocator_state.allocator();
        const mem = @import("mem_backend.zig");
        const docs = @import("docstore.zig");
        const keys = @import("internal_keys.zig");
        var memory = lsm.MemoryStorage.init(alloc);
        defer memory.deinit();
        var source = try Store.open(alloc, memory.storage(), "/selective-source", false);
        defer source.deinit();
        source.mark_step_rows = @min(mark_rows, 1);
        source.mark_outside_lock = mark_rows == 2;
        source.append_only = true;
        source.coalesce_directory = mark_rows != 0;
        source.selective_gc = true;
        if (source.directory == null) source.directory = try @import("source_location_directory.zig").Directory.create(alloc);
        source.opened.source_directory = source.directory;
        var backend = mem.Backend.init(alloc, .{});
        defer backend.close();
        var raw = try backend.runtimeStore(alloc, .{ .name = "docs" });
        defer raw.deinit();
        var store = try docs.DocStore.openRuntime(alloc, &raw);
        defer store.close();
        store.payload_store = source.interface();
        const first = try codec.encodeDenseEmbeddingAlloc(alloc, 1, &.{ 1, 2, 3 });
        defer alloc.free(first);
        const second = try codec.encodeDenseEmbeddingAlloc(alloc, 2, &.{ 4, 5, 6 });
        defer alloc.free(second);
        var selected_keys: [4][]u8 = undefined;
        var count: usize = 0;
        defer for (selected_keys[0..count]) |key| alloc.free(key);
        var attempt: usize = 0;
        // Force a mixed live/dead segment so budget=1 suspends actual copying.
        while (count < 4) : (attempt += 1) {
            var doc_buf: [64]u8 = undefined;
            const doc = try std.fmt.bufPrint(&doc_buf, "doc-{d}", .{attempt});
            const key = try keys.embeddingArtifactKeyForDocumentAlloc(alloc, doc, "model-a");
            const ref = try payload.Reference.forArtifact(key, first);
            if (vector_block.keyHash(&ref.digest) & 127 != 0) {
                alloc.free(key);
                continue;
            }
            selected_keys[count] = key;
            count += 1;
            try store.put(key, first);
        }
        try source.checkpoint();
        const old_ref = try payload.Reference.forArtifact(selected_keys[0], first);
        var old = try source.snapshot(alloc);
        defer old.deinit();
        try store.put(selected_keys[0], second);
        try store.put(selected_keys[1], second);
        try source.checkpoint();
        const cold_generation = source.opened.store.manifest.?.latest_generation;
        try std.testing.expect(!try source.collectStep(&raw, 1));
        try store.put(selected_keys[2], second);
        try store.delete(selected_keys[3]);
        while (!try source.collectStep(&raw, 1)) {}
        var retained_cold = false;
        for (source.opened.readers) |reader| if (reader.generation == cold_generation) {
            retained_cold = true;
        };
        try std.testing.expect(retained_cold);
        try std.testing.expect((try old.get(&old_ref.digest, std.math.maxInt(u64), 1)) == .vector);
        for (selected_keys[0..3]) |key| {
            const value = try store.get(alloc, key);
            defer alloc.free(value);
            try std.testing.expectEqualSlices(u8, second, value);
        }
        try std.testing.expectError(error.NotFound, store.get(alloc, selected_keys[3]));
        for (0..1024) |_| {
            if (source.stats.retained_payloads == 3) break;
            _ = try source.collect(&raw);
        }
        try std.testing.expectEqual(@as(u64, 3), source.stats.retained_payloads);
        try std.testing.expect((try old.get(&old_ref.digest, std.math.maxInt(u64), 1)) == .vector);
        if (mark_rows != 0) {
            try std.testing.expectEqual(@as(u64, 1), source.stats.collection_mark_max_step_rows);
            try std.testing.expect(source.directory.?.publication_deferrals > 0);
            try std.testing.expectEqual(@as(u64, 0), source.directory.?.bytes_written);
            try std.testing.expectEqual(@as(usize, 3), source.directory.?.entries.count());
        }
    }
}

test "source vector payloads group commit batches waiting preparations without acknowledging early" {
    var allocator_state: @import("test_allocator.zig").TestAllocator = .{};
    defer allocator_state.deinit();
    const alloc = allocator_state.allocator();
    var memory = lsm.MemoryStorage.init(alloc);
    defer memory.deinit();
    var source = try Store.open(alloc, memory.storage(), "/group-source", false);
    defer source.deinit();
    source.group_commit = true;
    source.prepare_running = true;
    const artifact = try codec.encodeDenseEmbeddingAlloc(alloc, 1, &.{ 1, 2, 3 });
    defer alloc.free(artifact);
    const Context = struct {
        source: *Store,
        item: payload.Prepared,
        done: std.atomic.Value(bool) = .init(false),
        err: ?anyerror = null,
        fn run(self: *@This()) void {
            Store.prepare(self.source, &.{self.item}) catch |err| {
                self.err = err;
            };
            self.done.store(true, .release);
        }
    };
    var contexts: [8]Context = undefined;
    var threads: [8]std.Thread = undefined;
    source.lock();
    var locked = true;
    defer if (locked) source.mutex.unlock();
    var spawned: usize = 0;
    defer {
        if (locked) {
            source.queueLock();
            if (source.prepare_head) |head| head.state.store(1, .release);
            source.prepare_queue_mutex.unlock();
            source.mutex.unlock();
            locked = false;
        }
        for (threads[0..spawned]) |thread| thread.join();
    }
    for (&contexts, 0..) |*ctx, i| {
        var key_buf: [16]u8 = undefined;
        const key = try std.fmt.bufPrint(&key_buf, "key-{d}", .{i});
        ctx.* = .{ .source = &source, .item = .{ .reference = try payload.Reference.forArtifact(key, artifact), .artifact = artifact } };
        threads[i] = try std.Thread.spawn(.{}, Context.run, .{ctx});
        spawned += 1;
    }
    // Elect a leader only once every request has queued, then release the
    // writer boundary. No preparation can be acknowledged before this point.
    const deadline = time.monotonicNs() + 5 * std.time.ns_per_s;
    while (true) {
        source.queueLock();
        var queued: usize = 0;
        var request = source.prepare_head;
        while (request) |part| : (request = part.next) queued += 1;
        source.prepare_queue_mutex.unlock();
        if (queued == 8) break;
        if (time.monotonicNs() > deadline) return error.TestUnexpectedResult;
        @import("antfly_platform").time.yieldNow();
    }
    for (&contexts) |*ctx| try std.testing.expect(!ctx.done.load(.acquire));
    source.queueLock();
    source.prepare_head.?.state.store(1, .release);
    source.prepare_queue_mutex.unlock();
    source.mutex.unlock();
    locked = false;
    for (threads) |thread| thread.join();
    spawned = 0;
    for (&contexts) |*ctx| {
        if (ctx.err) |err| return err;
        try std.testing.expect((try source.opened.get(&ctx.item.reference.digest, std.math.maxInt(u64), 1)) == .vector);
    }
    try std.testing.expect(source.stats.prepare_batches <= 2);
    try std.testing.expectEqual(@as(u64, 8), source.stats.prepared_payloads);
}

test "source vector payloads concurrent lease retirement preserves shared budget accounting" {
    var allocator_state: @import("test_allocator.zig").TestAllocator = .{};
    defer allocator_state.deinit();
    const alloc = allocator_state.allocator();
    var manager = resources.ResourceManager.init(.{});
    defer manager.deinit(alloc);
    var memory = lsm.MemoryStorage.init(alloc);
    defer memory.deinit();
    {
        var source = try Store.openManaged(alloc, &manager, memory.storage(), "/lease-retirement", false);
        defer source.deinit();
        const Retire = struct {
            fn run(lease: *native.Opened) void {
                lease.deinit();
            }
        };
        for (0..50) |i| {
            const artifact = try codec.encodeDenseEmbeddingAlloc(alloc, i, &.{ @floatFromInt(i), 0.25 });
            defer alloc.free(artifact);
            const ref = try payload.Reference.forArtifact("model-a", artifact);
            var lease = try source.snapshot(alloc);
            const thread = try std.Thread.spawn(.{}, Retire.run, .{&lease});
            defer thread.join();
            try Store.prepare(&source, &.{.{ .reference = ref, .artifact = artifact }});
            if (i % 10 == 0) try source.checkpoint();
        }
        try std.testing.expect(source.statsSnapshot().heap_bytes > 0);
    }
    try std.testing.expectEqual(@as(u64, 0), manager.snapshot().memory.used_bytes);
}

test "source vector payloads selective collection cannot starve sparse garbage behind empty segments" {
    for ([_]usize{ 0, 1, 2 }) |mark_rows| {
        var allocator_state: @import("test_allocator.zig").TestAllocator = .{};
        defer allocator_state.deinit();
        const alloc = allocator_state.allocator();
        const mem = @import("mem_backend.zig");
        const docs = @import("docstore.zig");
        const keys = @import("internal_keys.zig");
        var memory = lsm.MemoryStorage.init(alloc);
        defer memory.deinit();
        var source = try Store.open(alloc, memory.storage(), "/sparse-garbage", false);
        defer source.deinit();
        source.append_only = true;
        source.selective_gc = true;
        source.coalesce_directory = true;
        source.mark_step_rows = @min(mark_rows, 1);
        source.mark_outside_lock = mark_rows == 2;
        var backend = mem.Backend.init(alloc, .{});
        defer backend.close();
        var raw = try backend.runtimeStore(alloc, .{ .name = "docs" });
        defer raw.deinit();
        var store = try docs.DocStore.openRuntime(alloc, &raw);
        defer store.close();
        store.payload_store = source.interface();
        const artifact = try codec.encodeDenseEmbeddingAlloc(alloc, 1, &.{ 1, 2, 3 });
        defer alloc.free(artifact);
        var selected_keys: [8][]u8 = undefined;
        var count: usize = 0;
        defer for (selected_keys[0..count]) |key| alloc.free(key);
        var attempt: usize = 0;
        // One obsolete row in this segment is below the 25% selection threshold.
        while (count < selected_keys.len) : (attempt += 1) {
            var buffer: [64]u8 = undefined;
            const doc = try std.fmt.bufPrint(&buffer, "cold-{d}", .{attempt});
            const key = try keys.embeddingArtifactKeyForDocumentAlloc(alloc, doc, "model-a");
            const ref = try payload.Reference.forArtifact(key, artifact);
            if (vector_block.keyHash(&ref.digest) & 127 != 0) {
                alloc.free(key);
                continue;
            }
            selected_keys[count] = key;
            count += 1;
            try store.put(key, artifact);
        }
        try source.checkpoint();
        const gone = try keys.embeddingArtifactKeyForDocumentAlloc(alloc, "gone", "model-a");
        defer alloc.free(gone);
        try store.put(gone, artifact);
        try source.checkpoint();
        var old = try source.snapshot(alloc);
        defer old.deinit();
        const old_ref = try payload.Reference.forArtifact(selected_keys[0], artifact);
        try store.delete(gone);
        while (!try source.collectStep(&raw, std.math.maxInt(u64))) {}
        try std.testing.expectEqual(@as(u64, 8), source.stats.retained_payloads);
        try std.testing.expectEqual(@as(u64, 8), source.stats.live_payloads_at_collection);
        try std.testing.expectEqual(@as(u64, 12), source.stats.unreferenced_payload_bytes_at_collection);
        var has_empty = false;
        for (source.opened.readers) |reader| if (reader.count == 0) {
            has_empty = true;
        };
        try std.testing.expect(has_empty);
        try store.delete(selected_keys[0]);
        while (!try source.collectStep(&raw, std.math.maxInt(u64))) {}
        // An empty segment must not suppress selection of the best nonempty
        // segment when all remaining garbage is below the density threshold.
        try std.testing.expectEqual(@as(u64, 7), source.stats.retained_payloads);
        try std.testing.expectEqual(@as(u64, 7), source.stats.live_payloads_at_collection);
        try std.testing.expectEqual(@as(u64, 12), source.stats.unreferenced_payload_bytes_at_collection);
        try std.testing.expect((try old.get(&old_ref.digest, std.math.maxInt(u64), 1)) == .vector);
        while (!try source.collectStep(&raw, std.math.maxInt(u64))) {}
        try std.testing.expectEqual(@as(u64, 0), source.stats.unreferenced_payload_bytes_at_collection);
        for (selected_keys[1..]) |key| {
            const value = try store.get(alloc, key);
            defer alloc.free(value);
            try std.testing.expectEqualSlices(u8, artifact, value);
        }
    }
}

test "source vector payloads unlocked marking admits writers fences cancellation and reconciles retries" {
    for ([_]bool{ false, true }) |planning_phase| {
        for ([_]bool{ false, true }) |rescue| {
            for ([_]enum { finish, cancel, ambiguous, poisoned }{ .finish, .cancel, .ambiguous, .poisoned }) |outcome| {
                var allocator_state: @import("test_allocator.zig").TestAllocator = .{};
                defer allocator_state.deinit();
                const alloc = allocator_state.allocator();
                const docs = @import("docstore.zig");
                const backend_mod = @import("lsm_backend.zig");
                const keys = @import("internal_keys.zig");
                var memory = lsm.MemoryStorage.init(alloc);
                defer memory.deinit();
                var backend = try backend_mod.Backend.open(alloc, "/unlocked-primary", .{ .storage = memory.storage() });
                defer backend.close();
                var raw = try backend.runtimeStore(alloc, .{ .name = "docs" });
                defer raw.deinit();
                var source = try Store.open(alloc, memory.storage(), "/unlocked-source", false);
                defer source.deinit();
                source.mark_outside_lock = true;
                source.incremental_planning = planning_phase;
                source.rescue_reappends = rescue;
                source.mark_step_rows = 1;
                source.append_only = true;
                source.selective_gc = true;
                var store = try docs.DocStore.openRuntime(alloc, &raw);
                defer store.close();
                store.payload_store = source.interface();
                const key = try keys.embeddingArtifactKeyForDocumentAlloc(alloc, "a", "model-a");
                defer alloc.free(key);
                const other = try keys.embeddingArtifactKeyForDocumentAlloc(alloc, "z", "model-b");
                defer alloc.free(other);
                const old_value = try codec.encodeDenseEmbeddingAlloc(alloc, 1, &.{ 1, 2, 3 });
                defer alloc.free(old_value);
                const current = try codec.encodeDenseEmbeddingAlloc(alloc, 2, &.{ 4, 5, 6, 7 });
                defer alloc.free(current);
                try store.put(key, old_value);
                try store.put(key, current);
                try store.put(other, current);
                const known = try payload.Reference.forArtifact(key, current);
                try std.testing.expect(!try source.collectStepDeferredMark(&raw, 1));
                while (!source.marking.?.live.contains(known.digest)) try source.advanceMarkingSnapshot();
                if (planning_phase) {
                    while (true) {
                        var classified: u64 = 0;
                        for (source.marking.?.segment_stats.?) |stats| classified += stats.total;
                        if (classified != 0) break;
                        try source.advanceMarkingSnapshot();
                    }
                }
                try std.testing.expect(!source.marking.?.scan_done);
                var old_reader = try store.beginReadTxn();
                var reader_active = true;
                defer if (reader_active) old_reader.abort();
                MarkInterleaving.entered.store(false, .release);
                MarkInterleaving.resume_scan.store(false, .release);
                MarkInterleaving.cancel_entered.store(false, .release);
                MarkInterleaving.cancel_done.store(false, .release);
                MarkInterleaving.scan_error = null;
                source.mark_test_hook = MarkInterleaving.pause;
                const thread = try std.Thread.spawn(.{}, MarkInterleaving.scan, .{&source});
                var joined = false;
                defer if (!joined) {
                    MarkInterleaving.resume_scan.store(true, .release);
                    thread.join();
                };
                try MarkInterleaving.awaitFlag(&MarkInterleaving.entered);
                // Fail promptly if a regression keeps the foreground lock held.
                const admitted = source.mutex.tryLock();
                if (admitted) source.mutex.unlock();
                try std.testing.expect(admitted);
                const generation = source.currentGeneration();
                try source.advanceMarkingSnapshot(); // no parallel access to cursor/live
                try std.testing.expect(source.statsSnapshot().collection_mark_busy_deferrals > 0);
                const wal_before_retry = source.statsSnapshot().wal_bytes_written;
                try store.put(key, current); // already scanned: reconcile pending tail
                try store.put(key, old_value); // resurrect an orphan after the cut
                if (rescue) {
                    try std.testing.expectEqual(wal_before_retry, source.statsSnapshot().wal_bytes_written);
                    try std.testing.expectEqual(@as(u64, 2), source.statsSnapshot().deduplicated_reappend_payloads);
                } else try std.testing.expect(source.statsSnapshot().wal_bytes_written > wal_before_retry);
                try store.delete(other);
                try source.checkpoint(); // cannot retire the scanner's source cut
                try std.testing.expectEqual(generation, source.currentGeneration());
                try source.setAnnScopes(&.{123}); // scanner owns the old scope snapshot
                var cancellation: ?std.Thread = null;
                defer if (cancellation) |cancel_thread| {
                    MarkInterleaving.resume_scan.store(true, .release);
                    cancel_thread.join();
                };
                if (outcome == .cancel) {
                    cancellation = try std.Thread.spawn(.{}, MarkInterleaving.cancel, .{&source});
                    try MarkInterleaving.awaitFlag(&MarkInterleaving.cancel_entered);
                    try std.testing.expect(!MarkInterleaving.cancel_done.load(.acquire));
                } else if (outcome == .ambiguous) {
                    Store.unresolvedCommit(&source);
                } else if (outcome == .poisoned) {
                    source.poison();
                }
                MarkInterleaving.resume_scan.store(true, .release);
                thread.join();
                joined = true;
                source.mark_test_hook = null;
                if (cancellation) |cancel_thread| {
                    cancel_thread.join();
                    cancellation = null;
                    try std.testing.expect(source.marking == null);
                }
                if (outcome == .poisoned) {
                    try std.testing.expectEqual(error.VectorPayloadStorePoisoned, MarkInterleaving.scan_error.?);
                    try std.testing.expect(source.marking == null);
                } else {
                    try std.testing.expect(MarkInterleaving.scan_error == null);
                    if (source.marking) |marking| try std.testing.expect(!marking.tail.contains(known.digest));
                }
                if (outcome == .finish) {
                    while (!try source.collectStep(&raw, 1)) {}
                    try std.testing.expectEqual(@as(u64, 3), source.statsSnapshot().retained_payloads);
                } else if (outcome == .ambiguous) {
                    try std.testing.expect(!try source.collectStep(&raw, std.math.maxInt(u64)));
                    try std.testing.expectEqual(generation, source.currentGeneration());
                }
                if (outcome == .poisoned) {
                    try std.testing.expectError(error.VectorPayloadStorePoisoned, old_reader.get(other));
                } else try std.testing.expectEqualSlices(u8, current, try old_reader.get(other));
                old_reader.abort();
                reader_active = false;
                source.cancelMarking();
                var reopened = try Store.open(alloc, memory.storage(), "/unlocked-source", false);
                defer reopened.deinit();
                while (!try reopened.collectStep(&raw, std.math.maxInt(u64))) {}
                try std.testing.expectEqual(@as(u64, 1), reopened.statsSnapshot().retained_payloads);
                const ref = try payload.Reference.forArtifact(key, old_value);
                const value = try Store.resolve(&reopened, alloc, key, ref);
                defer alloc.free(value);
                try std.testing.expectEqualSlices(u8, old_value, value);
            }
        }
    }
}

test "source vector payloads elapsed marking budget yields before the row cap and completes verification" {
    var allocator_state: @import("test_allocator.zig").TestAllocator = .{};
    defer allocator_state.deinit();
    const alloc = allocator_state.allocator();
    const mem = @import("mem_backend.zig");
    const docs = @import("docstore.zig");
    const keys = @import("internal_keys.zig");
    var memory = lsm.MemoryStorage.init(alloc);
    defer memory.deinit();
    var backend = mem.Backend.init(alloc, .{});
    defer backend.close();
    var raw = try backend.runtimeStore(alloc, .{ .name = "docs" });
    defer raw.deinit();
    var source = try Store.open(alloc, memory.storage(), "/elapsed-mark", false);
    defer source.deinit();
    source.mark_outside_lock = true;
    source.mark_step_rows = 16384;
    source.mark_step_ns = 1;
    source.rescue_reappends = true;
    // Ensure the one-nanosecond deadline has elapsed before scanning. A fast
    // optimized scan can otherwise finish verification within one clock tick,
    // leaving no partial verification for the concurrent-retry assertion.
    const expire_budget = struct {
        fn hook(_: *Store) void {
            const started = time.monotonicNs();
            while (time.monotonicNs() == started) std.atomic.spinLoopHint();
        }
    }.hook;
    source.mark_test_hook = expire_budget;
    var store = try docs.DocStore.openRuntime(alloc, &raw);
    defer store.close();
    store.payload_store = source.interface();
    const artifact = try codec.encodeDenseEmbeddingAlloc(alloc, 1, &.{ 1, 2, 3 });
    defer alloc.free(artifact);
    for (0..8) |i| {
        var buf: [32]u8 = undefined;
        const key = try keys.embeddingArtifactKeyForDocumentAlloc(alloc, try std.fmt.bufPrint(&buf, "doc-{d}", .{i}), "model");
        defer alloc.free(key);
        try store.put(key, artifact);
    }
    var steps: usize = 0;
    var retried_during_verification = false;
    while (!try source.collectStep(&raw, std.math.maxInt(u64))) : (steps += 1) {
        try std.testing.expect(steps < 256);
        if (!retried_during_verification and source.marking.?.verified_bytes > 0) {
            const verified_before = source.marking.?.verified_bytes;
            const key = try keys.embeddingArtifactKeyForDocumentAlloc(alloc, "doc-0", "model");
            defer alloc.free(key);
            const ref = try payload.Reference.forArtifact(key, artifact);
            MarkInterleaving.entered.store(false, .release);
            MarkInterleaving.resume_scan.store(false, .release);
            MarkInterleaving.scan_error = null;
            source.mark_test_hook = MarkInterleaving.pause;
            const thread = try std.Thread.spawn(.{}, MarkInterleaving.scan, .{&source});
            var joined = false;
            defer if (!joined) {
                MarkInterleaving.resume_scan.store(true, .release);
                thread.join();
            };
            try MarkInterleaving.awaitFlag(&MarkInterleaving.entered);
            const wal_before = source.statsSnapshot().wal_bytes_written;
            const tail_capacity = source.marking.?.tail.capacity();
            const pending_capacity = source.marking.?.pending_tail.capacity;
            const repeats = @as([256]payload.Prepared, @splat(.{ .reference = ref, .artifact = artifact }));
            // A durable-only retry must not cancel a scanner merely because
            // its existing WAL is above the admission checkpoint threshold.
            const saved_wal_limit = source.wal_admission_bytes;
            source.wal_admission_bytes = 1;
            defer source.wal_admission_bytes = saved_wal_limit;
            try Store.prepare(&source, &repeats);
            try std.testing.expect(!source.marking.?.cancel_requested);
            source.wal_admission_bytes = saved_wal_limit;
            try std.testing.expectEqual(tail_capacity, source.marking.?.tail.capacity());
            try std.testing.expectEqual(pending_capacity, source.marking.?.pending_tail.capacity);
            try std.testing.expect(source.marking.?.rescued.capacity() <= 8);
            try std.testing.expectEqual(wal_before, source.statsSnapshot().wal_bytes_written);
            MarkInterleaving.resume_scan.store(true, .release);
            thread.join();
            joined = true;
            source.mark_test_hook = expire_budget;
            try std.testing.expect(MarkInterleaving.scan_error == null);
            // This digest was already in the immutable cut's live set. A retry
            // must neither rewind verification nor invalidate the cut receipt.
            try std.testing.expect(source.marking.?.verified_bytes > verified_before);
            try std.testing.expect(!source.marking.?.rescued_any);
            retried_during_verification = true;
        }
    }
    try std.testing.expect(retried_during_verification);
    const stats = source.statsSnapshot();
    try std.testing.expect(stats.collection_mark_budget_yields > 0);
    try std.testing.expect(stats.collection_mark_max_step_rows < 16384);
    try std.testing.expect(stats.collection_mark_outside_lock_ns > 0);
    try std.testing.expectEqual(@as(u64, 8), stats.live_payloads_at_collection);
    try std.testing.expectEqual(@as(u64, 96), stats.live_payload_bytes_at_collection);
    try std.testing.expectEqual(@as(u64, 0), stats.unreferenced_payload_bytes_at_collection);

    // This phase deliberately requests a new cut after the preceding pass
    // may have certified the unchanged source when receipts are enabled.
    source.receipt = null;
    // Real post-cut additions rule out the all-live shortcut. Do not scan the
    // complete source inventory merely to reject that shortcut afterward.
    try std.testing.expect(!try source.collectStepDeferredMark(&raw, std.math.maxInt(u64)));
    const extra = try keys.embeddingArtifactKeyForDocumentAlloc(alloc, "extra", "another-model");
    defer alloc.free(extra);
    try store.put(extra, artifact);
    steps = 0;
    while (!source.marking.?.scan_done) : (steps += 1) {
        try std.testing.expect(steps < 256);
        try source.advanceMarkingSnapshot();
    }
    try std.testing.expectEqual(@as(u64, 0), source.marking.?.verified_bytes);
    try std.testing.expect(!source.marking.?.verification_done);
    try std.testing.expect(try source.collectStepDeferredMark(&raw, std.math.maxInt(u64)));
    try std.testing.expectEqual(@as(u64, 9), source.statsSnapshot().retained_payloads);
    const restored = try store.get(alloc, extra);
    defer alloc.free(restored);
    try std.testing.expectEqualSlices(u8, artifact, restored);
}

test "source vector payloads rescued preparations cannot certify an unchanged primary as fully live" {
    for ([_]bool{ false, true }) |extra_orphan| {
        var allocator_state: @import("test_allocator.zig").TestAllocator = .{};
        defer allocator_state.deinit();
        const alloc = allocator_state.allocator();
        const mem = @import("mem_backend.zig");
        const docs = @import("docstore.zig");
        const keys = @import("internal_keys.zig");
        var memory = lsm.MemoryStorage.init(alloc);
        defer memory.deinit();
        var backend = mem.Backend.init(alloc, .{});
        defer backend.close();
        var raw = try backend.runtimeStore(alloc, .{ .name = "docs" });
        defer raw.deinit();
        var source = try Store.open(alloc, memory.storage(), "/rescue-receipt", false);
        defer source.deinit();
        source.rescue_reappends = true;
        source.mark_outside_lock = true;
        source.mark_step_rows = 1;
        source.checkpoint_receipts = true;
        var store = try docs.DocStore.openRuntime(alloc, &raw);
        defer store.close();
        store.payload_store = source.interface();
        const key = try keys.embeddingArtifactKeyForDocumentAlloc(alloc, "a", "model");
        defer alloc.free(key);
        const old = try codec.encodeDenseEmbeddingAlloc(alloc, 1, &.{ 1, 2 });
        defer alloc.free(old);
        const current = try codec.encodeDenseEmbeddingAlloc(alloc, 2, &.{ 3, 4 });
        defer alloc.free(current);
        try store.put(key, old);
        try store.put(key, current);
        const ref = try payload.Reference.forArtifact(key, old);
        if (extra_orphan) {
            const unused = try payload.Reference.forArtifact("unused", old);
            try Store.prepare(&source, &.{.{ .reference = unused, .artifact = old }});
        }
        try std.testing.expect(!try source.collectStepDeferredMark(&raw, 1));
        const bytes = source.stats.wal_bytes_written;
        const tail_capacity = source.marking.?.tail.capacity();
        const repeats = @as([256]payload.Prepared, @splat(.{ .reference = ref, .artifact = old }));
        try Store.prepare(&source, &repeats);
        try std.testing.expectEqual(tail_capacity, source.marking.?.tail.capacity());
        try std.testing.expectEqual(@as(usize, 1), source.marking.?.rescued.count());
        try std.testing.expect(source.marking.?.rescued.capacity() <= 8);
        try std.testing.expectEqual(bytes, source.stats.wal_bytes_written);
        // Do not commit the prepared reference. It remains conservatively live
        // for this cut; a clean receipt for the old epoch would leak it forever.
        while (!try source.collectStep(&raw, 1)) {}
        try std.testing.expectEqual(@as(u64, 2), source.stats.retained_payloads);
        try std.testing.expect(source.receipt.?.primary_epoch == null);
        const rescued = try Store.resolve(&source, alloc, key, ref);
        defer alloc.free(rescued);
        try std.testing.expectEqualSlices(u8, old, rescued);
        while (!try source.collectStep(&raw, 1)) {}
        try std.testing.expectEqual(@as(u64, 1), source.stats.retained_payloads);
        try std.testing.expectError(error.MissingCommittedVectorPayload, Store.resolve(&source, alloc, key, ref));
    }
}

test "source vector payloads active scan scheduling preserves duty and fences" {
    try std.testing.expectEqual(@as(u64, 2_000_000), Store.scanPauseNs(2_000_000, 50));
    try std.testing.expectEqual(@as(u64, 6_000_000), Store.scanPauseNs(2_000_000, 25));
    try std.testing.expectEqual(@as(u64, 100_000), Store.scanPauseNs(2_000_000, 100));
    var allocator_state: @import("test_allocator.zig").TestAllocator = .{};
    defer allocator_state.deinit();
    const alloc = allocator_state.allocator();
    const mem = @import("mem_backend.zig");
    var memory = lsm.MemoryStorage.init(alloc);
    defer memory.deinit();
    var backend = mem.Backend.init(alloc, .{});
    defer backend.close();
    var raw = try backend.runtimeStore(alloc, .{ .name = "docs" });
    defer raw.deinit();
    var source = try Store.open(alloc, memory.storage(), "/scan-duty", false);
    defer source.deinit();
    source.mark_outside_lock = true;
    source.scan_duty_percent = 50;
    source.last_scan_ns = 2_000_000;
    try std.testing.expect(source.activeScanPauseNs() == null);
    try std.testing.expect(!try source.collectStepDeferredMark(&raw, 1));
    try std.testing.expectEqual(@as(?u64, 2_000_000), source.activeScanPauseNs());
    source.marking.?.running = true;
    try std.testing.expect(source.activeScanPauseNs() == null);
    source.marking.?.running = false;
    source.stats.unresolved_primary_commits = 1;
    try std.testing.expect(source.activeScanPauseNs() == null);
    source.stats.unresolved_primary_commits = 0;
    source.marking.?.scan_done = true;
    try std.testing.expect(source.activeScanPauseNs() == null);
    source.cancelMarking();
}

test "source vector payloads failed planning discards the consumed mark before retry" {
    var allocator_state: @import("test_allocator.zig").TestAllocator = .{};
    defer allocator_state.deinit();
    const alloc = allocator_state.allocator();
    const mem = @import("mem_backend.zig");
    const docs = @import("docstore.zig");
    const keys = @import("internal_keys.zig");
    var memory = lsm.MemoryStorage.init(alloc);
    defer memory.deinit();
    var backend = mem.Backend.init(alloc, .{});
    defer backend.close();
    var raw = try backend.runtimeStore(alloc, .{ .name = "docs" });
    defer raw.deinit();
    var source = try Store.open(alloc, memory.storage(), "/plan-failure", false);
    defer source.deinit();
    source.mark_outside_lock = true;
    source.mark_step_rows = 1;
    var store = try docs.DocStore.openRuntime(alloc, &raw);
    defer store.close();
    store.payload_store = source.interface();
    const key = try keys.embeddingArtifactKeyForDocumentAlloc(alloc, "a", "model");
    defer alloc.free(key);
    const old = try codec.encodeDenseEmbeddingAlloc(alloc, 1, &.{ 1, 2 });
    defer alloc.free(old);
    const current = try codec.encodeDenseEmbeddingAlloc(alloc, 2, &.{ 3, 4 });
    defer alloc.free(current);
    try store.put(key, old);
    try store.put(key, current);
    try std.testing.expect(!try source.collectStepDeferredMark(&raw, 1));
    while (!source.marking.?.scan_done) try source.advanceMarkingSnapshot();
    try std.testing.expectEqual(@as(u32, 1), source.marking.?.live.count());
    var failing = std.testing.FailingAllocator.init(alloc, .{ .fail_index = 0 });
    {
        source.alloc = failing.allocator();
        defer source.alloc = alloc;
        try std.testing.expectError(error.OutOfMemory, source.collectStepDeferredMark(&raw, 1));
    }
    try std.testing.expect(source.marking == null);
    try std.testing.expect(source.collection == null);
    try std.testing.expect(!source.poisoned);
    // Retry must take a new primary snapshot, not plan from the emptied map.
    while (!try source.collectStep(&raw, 1)) {}
    try std.testing.expectEqual(@as(u64, 1), source.stats.retained_payloads);
    const value = try store.get(alloc, key);
    defer alloc.free(value);
    try std.testing.expectEqualSlices(u8, current, value);
    var reopened = try Store.open(alloc, memory.storage(), "/plan-failure", false);
    defer reopened.deinit();
    const ref = try payload.Reference.forArtifact(key, current);
    const durable = try Store.resolve(&reopened, alloc, key, ref);
    defer alloc.free(durable);
    try std.testing.expectEqualSlices(u8, current, durable);
}

test "source vector payloads shared catalogs preserve old leases across WAL and segment publication" {
    try checkSharedCatalogLeases(false);
    try checkSharedCatalogLeases(true);
}

fn checkSharedCatalogLeases(positional: bool) !void {
    var allocator_state: @import("test_allocator.zig").TestAllocator = .{};
    defer allocator_state.deinit();
    const alloc = allocator_state.allocator();
    var memory = lsm.MemoryStorage.init(alloc);
    defer memory.deinit();
    var source = try Store.open(alloc, memory.storage(), "/shared-catalog", false);
    var source_live = true;
    defer if (source_live) source.deinit();
    source.shared_catalog = !positional;
    source.positional_batch_reads = positional;
    try source.prepareReadCatalog(&source.opened);
    try std.testing.expect(source.opened.shared_catalog != null);
    const first = try codec.encodeDenseEmbeddingAlloc(alloc, 1, &.{ 1, 2 });
    defer alloc.free(first);
    const first_ref = try payload.Reference.forArtifact("model-a", first);
    try Store.prepare(&source, &.{.{ .reference = first_ref, .artifact = first }});
    try source.checkpoint();
    var lease = try source.snapshot(alloc);
    defer lease.deinit();
    try std.testing.expect(lease.shared_catalog == source.opened.shared_catalog);
    try std.testing.expect(lease.readers.ptr == source.opened.readers.ptr);
    try std.testing.expect(lease.store.manifest_segments.ptr == source.opened.store.manifest_segments.ptr);
    const second = try codec.encodeDenseEmbeddingAlloc(alloc, 2, &.{ 3, 4, 5 });
    defer alloc.free(second);
    const second_ref = try payload.Reference.forArtifact("model-b", second);
    try Store.prepare(&source, &.{.{ .reference = second_ref, .artifact = second }});
    try std.testing.expect(lease.shared_catalog == source.opened.shared_catalog);
    try std.testing.expect((try lease.get(&second_ref.digest, std.math.maxInt(u64), null)) == .missing);
    try source.checkpoint();
    try std.testing.expect(lease.shared_catalog != source.opened.shared_catalog);
    source.deinit();
    source_live = false;
    // Source hints are table-owned; this raw lease test has no directory.
    lease.source_directory = null;
    lease.reference_location_cache = null;
    const old = try lease.get(&first_ref.digest, std.math.maxInt(u64), null);
    var decoded: [2]f32 = undefined;
    try std.testing.expectEqualSlices(f32, &.{ 1, 2 }, try old.vector.decodeInto(&decoded));
    var reopened = try Store.open(alloc, memory.storage(), "/shared-catalog", false);
    defer reopened.deinit();
    const current = try Store.resolve(&reopened, alloc, "model-b", second_ref);
    defer alloc.free(current);
    try std.testing.expectEqualSlices(u8, second, current);
}

test "source vector payloads share recovered WAL bytes through snapshots and appends" {
    const alloc = std.testing.allocator;
    var memory = lsm.MemoryStorage.init(alloc);
    defer memory.deinit();
    const root = "/recovered-shared-wal";
    var writer = try native.Store.open(alloc, memory.storage(), root);
    defer writer.deinit();
    try writer.publishEmptyBase(1, 0, .{ .shard_count = 1, .encoding = .float16 });
    try writer.appendBatch(try writer.nextBatchId(), &.{
        .{ .kind = .upsert, .key = "a", .source_sequence = 1, .revision = 1, .vector = &.{1} },
        .{ .kind = .upsert, .key = "a", .source_sequence = 1, .revision = 1, .vector = &.{2} },
        .{ .kind = .upsert, .key = "b", .source_sequence = 1, .revision = 1, .vector = &.{3} },
    }, 1, .{});
    var source: Store = .{ .alloc = alloc, .read_only = false, .opened = try native.Store.openWithBlocks(alloc, memory.storage(), root) };
    defer source.deinit();
    const opened = &source.opened;
    const value = (try opened.get("a", 1, 1)).vector;
    // Fail after one subtree was allocated. Both the records and their
    // backing bytes must still be owned by the replay for a retry.
    var failing = std.testing.FailingAllocator.init(alloc, .{ .fail_index = 2 });
    opened.store.alloc = failing.allocator();
    const failed = opened.shareRecoveredWal();
    opened.store.alloc = alloc;
    try std.testing.expectError(error.OutOfMemory, failed);
    try std.testing.expect(!opened.wal_tree_initialized);
    try source.prepareReadCatalog(opened);
    try std.testing.expect(opened.shared_catalog == null);
    try std.testing.expectEqual(@as(usize, 0), opened.wal_bytes.len);
    var snapshot = try opened.clone(alloc);
    defer snapshot.deinit();
    try std.testing.expect(opened.wal_tree != null and snapshot.wal_tree == opened.wal_tree);
    try std.testing.expectEqual(@as(u32, 2), opened.wal_tree.?.upsert_count);
    const recovered = (try snapshot.get("a", 1, 1)).vector;
    try std.testing.expect(value.bytes.ptr == recovered.bytes.ptr);
    var decoded: [1]f32 = undefined;
    try std.testing.expectEqualSlices(f32, &.{2}, try recovered.decodeInto(&decoded));
    const updates = [_]native.BatchRecord{.{ .kind = .upsert, .key = "a", .source_sequence = 2, .revision = 2, .vector = &.{4} }};
    var encoded = try writer.encodeBatch(try writer.nextBatchId(), &updates, 2);
    defer encoded.deinit();
    var next = try opened.prepareWalSuccessor(alloc, &encoded, true);
    defer next.deinit();
    try std.testing.expectEqual(@as(u32, 3), next.wal_tree.?.upsert_count);
    try std.testing.expectEqualSlices(f32, &.{4}, try (try next.get("a", 2, 2)).vector.decodeInto(&decoded));
    try std.testing.expectEqualSlices(f32, &.{2}, try (try snapshot.get("a", 2, null)).vector.decodeInto(&decoded));
}

test "source vector payloads admit a new vector after restart with less than one WAL of headroom" {
    const alloc = std.testing.allocator;
    var memory = lsm.MemoryStorage.init(alloc);
    defer memory.deinit();
    const root = "/restart-write-headroom";
    const vector = try alloc.alloc(f32, 8192);
    defer alloc.free(vector);
    @memset(vector, 1);
    const artifact = try codec.encodeDenseEmbeddingAlloc(alloc, 1, vector);
    defer alloc.free(artifact);
    var prepared: [128]payload.Prepared = undefined;
    for (&prepared, 0..) |*item, i| {
        var key: [8]u8 = undefined;
        std.mem.writeInt(u64, &key, i, .little);
        item.* = .{ .reference = try payload.Reference.forArtifact(&key, artifact), .artifact = artifact };
    }
    {
        var first = try Store.open(alloc, memory.storage(), root, false);
        defer first.deinit();
        try first.prepareBatch(&prepared);
    }
    const limit = 64 * 1024 * 1024;
    const headroom = 3 * 1024 * 1024;
    var budgets = resources.Options.defaultBudgets();
    budgets[@backingInt(resources.Slice.dense_source_payload_state)] = .{ .hard_limit_bytes = limit };
    var manager = resources.ResourceManager.init(.{ .budgets = budgets });
    defer manager.deinit(alloc);
    var source = try Store.openManaged(alloc, &manager, memory.storage(), root, false);
    defer source.deinit();
    try std.testing.expect(source.opened.store.wal_committed_bytes > headroom);
    _ = source.budget.?.releaseUnusedCredit();
    var held = try manager.reserve(.dense_source_payload_state, limit - manager.sliceStats(.dense_source_payload_state).used_bytes - headroom);
    defer held.release();
    const small = try codec.encodeDenseEmbeddingAlloc(alloc, 2, &.{42});
    defer alloc.free(small);
    const ref = try payload.Reference.forArtifact("new", small);
    try source.prepareBatch(&.{.{ .reference = ref, .artifact = small }});
    for ([_]payload.Reference{ prepared[0].reference, prepared[127].reference, ref }) |r| {
        const row = try source.opened.get(&r.digest, std.math.maxInt(u64), null);
        try std.testing.expect(row == .vector);
        try std.testing.expectEqual(r.dims, row.vector.dims);
    }
}

test "source vector payloads shared catalog allocation failures preserve original owners" {
    var allocator_state: @import("test_allocator.zig").TestAllocator = .{};
    defer allocator_state.deinit();
    const alloc = allocator_state.allocator();
    for (0..2) |fail_index| {
        var memory = lsm.MemoryStorage.init(alloc);
        defer memory.deinit();
        var source = try Store.open(alloc, memory.storage(), "/catalog-failure", false);
        defer source.deinit();
        // Environment-enabled sources already own a catalog; a fresh native
        // open gives this test the unshared ownership transition explicitly.
        var opened = try native.Store.openWithBlocks(alloc, memory.storage(), "/catalog-failure");
        defer opened.deinit();
        var failing = std.testing.FailingAllocator.init(alloc, .{ .fail_index = fail_index });
        opened.store.alloc = failing.allocator();
        const outcome = opened.shareSegmentCatalog();
        opened.store.alloc = alloc;
        try std.testing.expectError(error.OutOfMemory, outcome);
        try std.testing.expect(opened.shared_catalog == null);
        try std.testing.expect(opened.store.shared_manifest == null);
        try opened.shareSegmentCatalog();
        var failed_clone = std.testing.FailingAllocator.init(alloc, .{ .fail_index = 0 });
        try std.testing.expectError(error.OutOfMemory, opened.clone(failed_clone.allocator()));
        var clone = try opened.clone(alloc);
        defer clone.deinit();
        try std.testing.expect(clone.shared_catalog == opened.shared_catalog);
    }
}

test "source vector payloads incremental inventory matches full inventory after duplicate rescue updates and deletes" {
    var allocator_state: @import("test_allocator.zig").TestAllocator = .{};
    defer allocator_state.deinit();
    const alloc = allocator_state.allocator();
    const mem = @import("mem_backend.zig");
    const docs = @import("docstore.zig");
    const keys = @import("internal_keys.zig");
    var memory = lsm.MemoryStorage.init(alloc);
    defer memory.deinit();
    var backend = mem.Backend.init(alloc, .{});
    defer backend.close();
    var raw = try backend.runtimeStore(alloc, .{ .name = "docs" });
    defer raw.deinit();
    var source = try Store.open(alloc, memory.storage(), "/incremental-inventory", false);
    defer source.deinit();
    source.incremental_inventory = true;
    source.append_only = true;
    source.selective_gc = true;
    source.mark_outside_lock = true;
    source.mark_step_rows = 1;
    source.rescue_reappends = false;
    if (!source.inventory.initialized) try source.inventory.sync(alloc, null, &source.opened, &source.stats.inventory_rows_scanned);
    var store = try docs.DocStore.openRuntime(alloc, &raw);
    defer store.close();
    store.payload_store = source.interface();
    const key = try keys.embeddingArtifactKeyForDocumentAlloc(alloc, "doc", "model-a");
    defer alloc.free(key);
    const first = try codec.encodeDenseEmbeddingAlloc(alloc, 1, &.{ 1, 2 });
    defer alloc.free(first);
    const second = try codec.encodeDenseEmbeddingAlloc(alloc, 2, &.{ 3, 4, 5 });
    defer alloc.free(second);
    const first_ref = try payload.Reference.forArtifact(key, first);
    try store.put(key, first);
    try source.checkpoint();
    try store.put(key, second);
    try std.testing.expect(!try source.collectStepDeferredMark(&raw, 1));
    // The abandoned old version occurs in a segment and in the post-cut WAL.
    try Store.prepare(&source, &.{.{ .reference = first_ref, .artifact = first }});
    for (0..3) |_| {
        var steps: usize = 0;
        while (!try source.collectStep(&raw, 1)) : (steps += 1) try std.testing.expect(steps < 2048);
        const expected_count = source.stats.retained_payloads;
        const expected_bytes = source.stats.retained_payload_bytes;
        try source.inventoryRetainedPayloads();
        try std.testing.expectEqual(expected_count, source.stats.retained_payloads);
        try std.testing.expectEqual(expected_bytes, source.stats.retained_payload_bytes);
    }
    try std.testing.expectEqual(@as(u64, 1), source.stats.retained_payloads);
    try store.delete(key);
    while (!try source.collectStep(&raw, 1)) {}
    while (source.stats.retained_payloads != 0) {
        while (!try source.collectStep(&raw, 1)) {}
    }
    try std.testing.expectEqual(@as(u64, 0), source.inventory.bytes);
    var reopened = try Store.open(alloc, memory.storage(), "/incremental-inventory", false);
    defer reopened.deinit();
    try std.testing.expectEqual(@as(u64, 0), reopened.stats.retained_payloads);
}

test "source vector payloads publication reuses WAL under memory pressure" {
    try testPublicationMemoryPressure(false);
    try testPublicationMemoryPressure(true);
}

test "source vector payloads mark workspace admission releases snapshots and resumes reclamation" {
    var allocator_state: @import("test_allocator.zig").TestAllocator = .{};
    defer allocator_state.deinit();
    const alloc = allocator_state.allocator();
    const docs = @import("docstore.zig");
    const mem = @import("mem_backend.zig");
    const keys = @import("internal_keys.zig");
    for ([_]bool{ false, true }) |incremental| {
        var memory = lsm.MemoryStorage.init(alloc);
        defer memory.deinit();
        var backend = mem.Backend.init(alloc, .{});
        defer backend.close();
        var raw = try backend.runtimeStore(alloc, .{ .name = "docs" });
        defer raw.deinit();
        var budgets = resources.Options.defaultBudgets();
        const limit = 16 * 1024 * 1024;
        budgets[@backingInt(resources.Slice.dense_source_payload_state)] = .{ .hard_limit_bytes = limit };
        var manager = resources.ResourceManager.init(.{ .budgets = budgets });
        defer manager.deinit(alloc);
        var source = try Store.openManaged(alloc, &manager, memory.storage(), "/mark-admission", false);
        defer source.deinit();
        source.append_only = true;
        source.selective_gc = true;
        source.incremental_inventory = incremental;
        source.shared_catalog = incremental;
        source.mark_outside_lock = incremental;
        source.mark_step_rows = 64;
        source.ann_reference_root = try source.alloc.dupe(u8, "/mark-admission-ann");
        var store = try docs.DocStore.openRuntime(alloc, &raw);
        defer store.close();
        store.payload_store = source.interface();
        const key = try keys.embeddingArtifactKeyForDocumentAlloc(alloc, "doc", "model");
        defer alloc.free(key);
        const artifact = try codec.encodeDenseEmbeddingAlloc(alloc, 1, &.{ 1, 2, 3 });
        defer alloc.free(artifact);
        try store.put(key, artifact);
        const ref = try payload.Reference.forArtifact(key, artifact);
        for (0..2048) |i| {
            var identity: [8]u8 = undefined;
            std.mem.writeInt(u64, &identity, i, .little);
            const orphan = try payload.Reference.forArtifact(&identity, artifact);
            try Store.prepare(&source, &.{.{ .reference = orphan, .artifact = artifact }});
        }
        try source.checkpoint();
        var ann = try native.Store.open(alloc, memory.storage(), "/mark-admission-ann");
        defer ann.deinit();
        try ann.publishEmptyBase(1, 0, .{ .shard_count = 16, .encoding = .artifact_reference });
        try ann.appendBatch(1, &.{.{ .kind = .upsert, .key = key, .source_sequence = 1, .revision = 1, .reference = .{ .digest = ref.digest, .dims = 3 } }}, 1, .{});
        var old_query = try source.snapshot(alloc);
        defer old_query.deinit();
        const budget = source.budget.?;
        budget.reservation.shrink(budget.reservation.bytes - budget.live_bytes);
        const before_live = budget.live_bytes;
        const used = manager.sliceStats(.dense_source_payload_state).used_bytes;
        const workspace = try source.markWorkspaceBytes();
        // A second index can fill the shared slice before the background
        // collector has even opened the ANN lease. Leave no spare credit.
        {
            var pin = try manager.reserve(.dense_source_payload_state, limit - used);
            defer pin.release();
            const deferred = source.stats.collection_deferrals;
            try std.testing.expect(!try source.collectBackgroundStepDeferredMark(&raw, 4096));
            try std.testing.expectEqual(deferred + 1, source.stats.collection_deferrals);
            try std.testing.expect(source.marking == null and source.collection == null);
            try std.testing.expectEqual(before_live, budget.live_bytes);
        }
        var held = try manager.reserve(.dense_source_payload_state, limit - used - workspace / 2);
        defer held.release();
        const generation = source.currentGeneration();
        for (0..3) |_| {
            try std.testing.expect(!try source.collectStepDeferredMark(&raw, 4096));
            try std.testing.expect(source.marking == null and source.collection == null);
            try std.testing.expect(!source.poisoned);
            try std.testing.expectEqual(generation, source.currentGeneration());
            // Each denied attempt releases its primary cursor and ANN/source
            // leases rather than accumulating memory or blocking publication.
            try std.testing.expectEqual(before_live, budget.live_bytes);
            const denial = budget.allocationFailureThreadSafe().?;
            try std.testing.expect(denial.cause == .admission);
            try std.testing.expectEqual(workspace - @sizeOf(Store.Marking), denial.requested_bytes);
        }
        try std.testing.expect(source.stats.collection_deferrals >= 3);
        held.release();
        // Backing allocation failure remains an error, even after a prior
        // admission denial; a stale receipt must not swallow real OOMs.
        for (0..2) |fail_index| {
            for ([_]bool{ false, true }) |background| {
                var failing = std.testing.FailingAllocator.init(alloc, .{ .fail_index = fail_index });
                budget.backing = failing.allocator();
                defer budget.backing = alloc;
                try std.testing.expectError(error.OutOfMemory, if (background)
                    source.collectBackgroundStepDeferredMark(&raw, 4096)
                else
                    source.collectStepDeferredMark(&raw, 4096));
                try std.testing.expect(source.marking == null and source.collection == null);
                try std.testing.expectEqual(before_live, budget.live_bytes);
            }
        }
        // The background ANN reader must outlive setup and release every
        // allocation through the same budget when its lease is cancelled.
        try std.testing.expect(!try source.startMarkingWithPolicyLocked(&raw, true));
        try std.testing.expect(source.marking.?.ann_tracker != null);
        try std.testing.expect(source.marking.?.ann != null);
        source.cancelMarking();
        try std.testing.expectEqual(before_live, budget.live_bytes);
        // Admission can change between the cut and copy planning. Reject the
        // new plan before allocation, release its leases, and retry cleanly.
        source.bitmap_marking = true;
        source.bitmap_locator = true;
        source.sparse_gc_copy_bytes = 64 * 1024 * 1024;
        try std.testing.expect(!try source.startMarkingLocked(&raw));
        var progress: Store.ScanProgress = .{};
        try Store.scanMarking(source.marking.?, time.monotonicNs(), 0, std.math.maxInt(usize), true, &progress);
        try std.testing.expect(source.marking.?.scan_done);
        budget.reservation.shrink(budget.reservation.bytes - budget.live_bytes);
        var plan_pressure = try manager.reserve(.dense_source_payload_state, limit - manager.sliceStats(.dense_source_payload_state).used_bytes);
        defer plan_pressure.release();
        const before_deferred_plan = source.stats.collection_deferrals;
        try std.testing.expect(!try source.finishMarkingLocked(4096));
        try std.testing.expect(source.marking == null and source.collection == null);
        try std.testing.expect(!source.poisoned);
        try std.testing.expectEqual(before_deferred_plan + 1, source.stats.collection_deferrals);
        try std.testing.expectEqual(generation, source.currentGeneration());
        plan_pressure.release();
        var steps: usize = 0;
        while (!try source.collectStep(&raw, 4096)) : (steps += 1) try std.testing.expect(steps < 4096);
        try std.testing.expectEqual(@as(u64, 1), source.stats.retained_payloads);
        const old = try old_query.get(&ref.digest, std.math.maxInt(u64), 1);
        var decoded: [3]f32 = undefined;
        try std.testing.expectEqualSlices(f32, &.{ 1, 2, 3 }, try old.vector.decodeExactInto(&decoded));
        for (0..2) |_| {
            var reopened = try Store.open(alloc, memory.storage(), "/mark-admission", false);
            defer reopened.deinit();
            const value = try Store.resolve(&reopened, alloc, key, ref);
            defer alloc.free(value);
            try std.testing.expectEqualSlices(u8, artifact, value);
            try std.testing.expectEqual(@as(u64, 1), reopened.stats.retained_payloads);
        }
    }
}

fn testPublicationMemoryPressure(selective: bool) !void {
    var allocator_state: @import("test_allocator.zig").TestAllocator = .{};
    defer allocator_state.deinit();
    const alloc = allocator_state.allocator();
    const docs = @import("docstore.zig");
    const mem = @import("mem_backend.zig");
    const keys = @import("internal_keys.zig");
    var memory = lsm.MemoryStorage.init(alloc);
    defer memory.deinit();
    var backend = mem.Backend.init(alloc, .{});
    defer backend.close();
    var raw = try backend.runtimeStore(alloc, .{ .name = "docs" });
    defer raw.deinit();
    var budgets = resources.Options.defaultBudgets();
    const limit = 32 * 1024 * 1024;
    budgets[@backingInt(resources.Slice.dense_source_payload_state)] = .{ .hard_limit_bytes = limit };
    var manager = resources.ResourceManager.init(.{ .budgets = budgets });
    defer manager.deinit(alloc);
    var source = try Store.openManaged(alloc, &manager, memory.storage(), "/publication-memory", false);
    defer source.deinit();
    source.append_only = true;
    source.selective_gc = selective;
    source.mark_outside_lock = true;
    source.mark_step_rows = 1;
    var store = try docs.DocStore.openRuntime(alloc, &raw);
    defer store.close();
    store.payload_store = source.interface();
    const key = try keys.embeddingArtifactKeyForDocumentAlloc(alloc, "doc", "model");
    defer alloc.free(key);
    const first = try codec.encodeDenseEmbeddingAlloc(alloc, 1, &.{ 1, 2, 3 });
    defer alloc.free(first);
    const second = try codec.encodeDenseEmbeddingAlloc(alloc, 2, &.{ 4, 5, 6 });
    defer alloc.free(second);
    try store.put(key, first);
    try store.put(key, second);
    try std.testing.expect(!try source.collectStepDeferredMark(&raw, 1));
    while (!source.marking.?.scan_done) try source.advanceMarkingSnapshot();
    const prefix_bytes = source.marking.?.boundary.committed_bytes;
    const vector = @as([256]f32, @splat(1));
    const artifact = try codec.encodeDenseEmbeddingAlloc(alloc, 3, &vector);
    defer alloc.free(artifact);
    for (0..1024) |i| {
        var identity: [8]u8 = undefined;
        std.mem.writeInt(u64, &identity, i, .little);
        const ref = try payload.Reference.forArtifact(&identity, artifact);
        try Store.prepare(&source, &.{.{ .reference = ref, .artifact = artifact }});
    }
    const wal_bytes = source.opened.store.wal_committed_bytes;
    const budget = source.budget.?;
    budget.reservation.shrink(budget.reservation.bytes - budget.live_bytes);
    const used = manager.sliceStats(.dense_source_payload_state).used_bytes;
    var held = try manager.reserve(.dense_source_payload_state, limit - used - wal_bytes / 2);
    defer held.release();
    try std.testing.expect(try source.collectStep(&raw, std.math.maxInt(u64)));
    try std.testing.expect(!source.poisoned);
    try std.testing.expectEqual(@as(usize, 0), source.opened.wal_bytes.len);
    try std.testing.expectEqual(wal_bytes - prefix_bytes, source.opened.store.wal_committed_bytes);
    try std.testing.expect(budget.allocationFailureThreadSafe() == null);
    held.release();
    for (0..2) |_| {
        var reopened = try Store.open(alloc, memory.storage(), "/publication-memory", false);
        defer reopened.deinit();
        var identity: [8]u8 = undefined;
        std.mem.writeInt(u64, &identity, 1023, .little);
        const ref = try payload.Reference.forArtifact(&identity, artifact);
        const resolved = try Store.resolve(&reopened, alloc, &identity, ref);
        defer alloc.free(resolved);
        try std.testing.expectEqualSlices(u8, artifact, resolved);
    }
    // Actual admission pressure must precede append and leave the current
    // generation usable. Cancelling the pending mark cannot lose its tail.
    try std.testing.expect(!try source.collectStepDeferredMark(&raw, 1));
    budget.reservation.shrink(budget.reservation.bytes - budget.live_bytes);
    const pressure_used = manager.sliceStats(.dense_source_payload_state).used_bytes;
    var pressure = try manager.reserve(.dense_source_payload_state, limit - pressure_used - 1024);
    defer pressure.release();
    const before_batch = source.opened.store.last_committed_batch;
    const pressure_ref = try payload.Reference.forArtifact("pressure-retry", artifact);
    try std.testing.expectError(error.ResourceBudgetExceeded, Store.prepare(&source, &.{.{ .reference = pressure_ref, .artifact = artifact }}));
    try std.testing.expectEqual(before_batch, source.opened.store.last_committed_batch);
    try std.testing.expect(!source.poisoned);
    try std.testing.expect(source.marking == null);
    pressure.release();
    try Store.prepare(&source, &.{.{ .reference = pressure_ref, .artifact = artifact }});
}

test "source vector payloads publication allocation failures preserve usable authority" {
    var allocator_state: @import("test_allocator.zig").TestAllocator = .{};
    defer allocator_state.deinit();
    const alloc = allocator_state.allocator();
    const docs = @import("docstore.zig");
    const mem = @import("mem_backend.zig");
    const keys = @import("internal_keys.zig");
    var failures: usize = 0;
    var successes: usize = 0;
    for ([_]bool{ false, true }) |incremental| {
        var fail_index: usize = 0;
        var mode_failures: usize = 0;
        while (true) : (fail_index += 1) {
            var failing = std.testing.FailingAllocator.init(alloc, .{ .fail_index = fail_index });
            var memory = lsm.MemoryStorage.init(alloc);
            defer memory.deinit();
            var backend = mem.Backend.init(alloc, .{});
            defer backend.close();
            var raw = try backend.runtimeStore(alloc, .{ .name = "docs" });
            defer raw.deinit();
            var source = try Store.open(alloc, memory.storage(), "/publication-failure", false);
            defer source.deinit();
            // Include fallible read-view preparation after inventory has already
            // advanced to the candidate, even when an environment override is off.
            source.positional_batch_reads = true;
            source.append_only = true;
            source.selective_gc = true;
            source.mark_outside_lock = true;
            source.mark_step_rows = 1;
            source.shared_catalog = incremental;
            source.incremental_inventory = incremental;
            var store = try docs.DocStore.openRuntime(alloc, &raw);
            defer store.close();
            store.payload_store = source.interface();
            const key = try keys.embeddingArtifactKeyForDocumentAlloc(alloc, "doc", "model");
            defer alloc.free(key);
            const old = try codec.encodeDenseEmbeddingAlloc(alloc, 1, &.{ 1, 2 });
            defer alloc.free(old);
            const current = try codec.encodeDenseEmbeddingAlloc(alloc, 2, &.{ 3, 4 });
            defer alloc.free(current);
            try store.put(key, old);
            try store.put(key, current);
            var old_view = try source.snapshot(alloc);
            defer old_view.deinit();
            try std.testing.expect(!try source.collectStepDeferredMark(&raw, 1));
            while (!source.marking.?.scan_done) try source.advanceMarkingSnapshot();
            source.alloc = failing.allocator();
            source.opened.store.alloc = failing.allocator();
            const result = source.collectStep(&raw, std.math.maxInt(u64));
            source.alloc = alloc;
            source.opened.store.alloc = alloc;
            if (result) |complete| {
                try std.testing.expect(complete);
                successes += 1;
            } else |err| {
                failures += 1;
                if (err == error.GenerationPublicationDurabilityUncertain) {
                    @import("antfly_test_error_logs").expectErrorLogs(1);
                    try std.testing.expect(source.poisoned);
                } else {
                    try std.testing.expectEqual(error.OutOfMemory, err);
                    try std.testing.expect(!source.poisoned);
                    // Foreground reads and the next collection remain usable.
                    const value = try store.get(alloc, key);
                    defer alloc.free(value);
                    try std.testing.expectEqualSlices(u8, current, value);
                    while (!try source.collectStep(&raw, 1)) {}
                }
            }
            const old_ref = try payload.Reference.forArtifact(key, old);
            try std.testing.expect((try old_view.get(&old_ref.digest, std.math.maxInt(u64), null)) == .vector);
            for (0..2) |_| {
                var reopened = try Store.open(alloc, memory.storage(), "/publication-failure", false);
                defer reopened.deinit();
                const ref = try payload.Reference.forArtifact(key, current);
                const value = try Store.resolve(&reopened, alloc, key, ref);
                defer alloc.free(value);
                try std.testing.expectEqualSlices(u8, current, value);
            }
            // Some allocation failures are recovered internally. Only an attempt
            // that induced no failure proves we visited every preceding allocation.
            // Validate old readers and both reopens above before terminating.
            if (!failing.has_induced_failure) {
                try std.testing.expect(try result);
                try std.testing.expect(mode_failures > 0);
                if (@import("antfly_platform").env.getenvBool("ANTFLY_TEST_WORK_PROFILE"))
                    std.debug.print("\nWORK payload publication incremental={} attempts={d}\n", .{ incremental, fail_index + 1 });
                break;
            }
            mode_failures += 1;
        }
    }
    try std.testing.expect(failures != 0 and successes != 0);
}

test "source vector payloads WAL admission cancels unpublished marks and retains every append" {
    var allocator_state: @import("test_allocator.zig").TestAllocator = .{};
    defer allocator_state.deinit();
    const alloc = allocator_state.allocator();
    const docs = @import("docstore.zig");
    const mem = @import("mem_backend.zig");
    const keys = @import("internal_keys.zig");
    var memory = lsm.MemoryStorage.init(alloc);
    defer memory.deinit();
    var backend = mem.Backend.init(alloc, .{});
    defer backend.close();
    var raw = try backend.runtimeStore(alloc, .{ .name = "docs" });
    defer raw.deinit();
    var source = try Store.open(alloc, memory.storage(), "/bounded-wal", false);
    defer source.deinit();
    source.append_only = true;
    source.selective_gc = true;
    source.mark_outside_lock = true;
    source.mark_step_rows = 1;
    source.wal_admission_bytes = 64 * 1024;
    var store = try docs.DocStore.openRuntime(alloc, &raw);
    defer store.close();
    store.payload_store = source.interface();
    const key = try keys.embeddingArtifactKeyForDocumentAlloc(alloc, "doc", "model");
    defer alloc.free(key);
    const value = try codec.encodeDenseEmbeddingAlloc(alloc, 1, &.{ 1, 2 });
    defer alloc.free(value);
    try store.put(key, value);
    try std.testing.expect(!try source.collectStepDeferredMark(&raw, 1));
    const vector = @as([2048]f32, @splat(2));
    const artifact = try codec.encodeDenseEmbeddingAlloc(alloc, 2, &vector);
    defer alloc.free(artifact);
    MarkInterleaving.entered.store(false, .release);
    MarkInterleaving.resume_scan.store(false, .release);
    MarkInterleaving.scan_error = null;
    source.mark_test_hook = MarkInterleaving.pause;
    const scanner = try std.Thread.spawn(.{}, MarkInterleaving.scan, .{&source});
    var joined = false;
    defer if (!joined) {
        MarkInterleaving.resume_scan.store(true, .release);
        scanner.join();
    };
    try MarkInterleaving.awaitFlag(&MarkInterleaving.entered);
    for (0..12) |i| {
        if (i == 9) {
            try std.testing.expect(source.marking.?.cancel_requested);
            MarkInterleaving.resume_scan.store(true, .release);
            scanner.join();
            joined = true;
            source.mark_test_hook = null;
            try std.testing.expect(MarkInterleaving.scan_error == null);
            try std.testing.expect(source.marking == null);
        }
        var identity: [8]u8 = undefined;
        std.mem.writeInt(u64, &identity, i, .little);
        const ref = try payload.Reference.forArtifact(&identity, artifact);
        try Store.prepare(&source, &.{.{ .reference = ref, .artifact = artifact }});
        try std.testing.expect(source.opened.store.wal_committed_bytes < source.wal_admission_bytes + 16 * 1024);
    }
    try std.testing.expect(source.marking == null and source.collection == null);
    try std.testing.expect(source.stats.collection_deferrals > 0);
    try std.testing.expect(!source.poisoned);
    var reopened = try Store.open(alloc, memory.storage(), "/bounded-wal", false);
    defer reopened.deinit();
    for (0..12) |i| {
        var identity: [8]u8 = undefined;
        std.mem.writeInt(u64, &identity, i, .little);
        const ref = try payload.Reference.forArtifact(&identity, artifact);
        const resolved = try Store.resolve(&reopened, alloc, &identity, ref);
        defer alloc.free(resolved);
        try std.testing.expectEqualSlices(u8, artifact, resolved);
    }
    try store.delete(key);
    while (!try source.collectStep(&raw, std.math.maxInt(u64))) {}
    while (source.stats.retained_payloads != 0) {
        while (!try source.collectStep(&raw, std.math.maxInt(u64))) {}
    }
}

test "source vector payloads checkpoint inventory reuses validated row totals" {
    const alloc = std.testing.allocator;
    var memory = lsm.MemoryStorage.init(alloc);
    defer memory.deinit();
    var source = try Store.open(alloc, memory.storage(), "/validated-inventory", false);
    defer source.deinit();
    const artifact = try codec.encodeDenseEmbeddingAlloc(alloc, 1, &.{ 1, 2, 3 });
    defer alloc.free(artifact);
    const ref = try payload.Reference.forArtifact("model", artifact);
    try Store.prepare(&source, &.{.{ .reference = ref, .artifact = artifact }});
    try source.checkpoint();
    var read = try Store.open(alloc, memory.storage(), "/validated-inventory", true);
    defer read.deinit();
    var scanned: u64 = 0;
    const totals = try Store.InventoryMerge.count(alloc, &read.opened, &scanned);
    try std.testing.expectEqual(@as(u64, 1), totals.count);
    try std.testing.expectEqual(@as(u64, 12), totals.bytes);
    try std.testing.expectEqual(@as(u64, 0), scanned);
}

test "source vector payloads inventory allocation failure discards partial cache and rebuilds" {
    var allocator_state: @import("test_allocator.zig").TestAllocator = .{};
    defer allocator_state.deinit();
    const alloc = allocator_state.allocator();
    var memory = lsm.MemoryStorage.init(alloc);
    defer memory.deinit();
    var source = try Store.open(alloc, memory.storage(), "/inventory-failure", false);
    defer source.deinit();
    const artifact = try codec.encodeDenseEmbeddingAlloc(alloc, 1, &.{ 1, 2 });
    defer alloc.free(artifact);
    const ref = try payload.Reference.forArtifact("model-a", artifact);
    try Store.prepare(&source, &.{.{ .reference = ref, .artifact = artifact }});
    try source.checkpoint();
    var reached_success = false;
    for (0..32) |fail_index| {
        var failing = std.testing.FailingAllocator.init(alloc, .{ .fail_index = fail_index });
        var inventory: Store.Inventory = .{};
        defer inventory.deinit(alloc);
        var rows: u64 = 0;
        inventory.sync(failing.allocator(), null, &source.opened, &rows) catch |err| {
            try std.testing.expectEqual(error.OutOfMemory, err);
            try std.testing.expect(!inventory.initialized);
            try std.testing.expectEqual(@as(u32, 0), inventory.counts.count());
            try inventory.sync(alloc, null, &source.opened, &rows);
            try std.testing.expectEqual(@as(u64, 8), inventory.bytes);
            continue;
        };
        reached_success = true;
        break;
    }
    try std.testing.expect(reached_success);
}

test "source vector payloads deferred inventory preserves receipt totals and builds on installation" {
    var allocator_state: @import("test_allocator.zig").TestAllocator = .{};
    defer allocator_state.deinit();
    const alloc = allocator_state.allocator();
    var memory = lsm.MemoryStorage.init(alloc);
    defer memory.deinit();
    const first = try codec.encodeDenseEmbeddingAlloc(alloc, 1, &.{ 1, 2 });
    defer alloc.free(first);
    const second = try codec.encodeDenseEmbeddingAlloc(alloc, 2, &.{ 3, 4, 5 });
    defer alloc.free(second);
    const first_ref = try payload.Reference.forArtifact("model-a", first);
    const second_ref = try payload.Reference.forArtifact("model-b", second);
    {
        var source = try Store.open(alloc, memory.storage(), "/deferred-inventory", false);
        defer source.deinit();
        source.checkpoint_receipts = true;
        try Store.prepare(&source, &.{.{ .reference = first_ref, .artifact = first }});
        try source.checkpoint();
        try source.saveCheckpointReceipt(null, null);
    }
    var source = try Store.open(alloc, memory.storage(), "/deferred-inventory", false);
    defer source.deinit();
    source.checkpoint_receipts = true;
    try std.testing.expect(try source.loadCheckpointReceipt());
    // This fixture exercises deferred cache construction, regardless of a
    // process-wide small-table policy. The cutoff has separate transition tests.
    source.inventory_min_payloads = 0;
    source.inventory_requested = true;
    source.incremental_inventory = true;
    source.inventory.deinit(alloc);
    const updates = source.stats.inventory_updates;
    try source.initializeInventory(true);
    try std.testing.expect(!source.inventory.initialized);
    try std.testing.expectEqual(updates, source.stats.inventory_updates);
    try std.testing.expectEqual(@as(u64, 1), source.stats.retained_payloads);
    try std.testing.expectEqual(@as(u64, 8), source.stats.retained_payload_bytes);
    var lease = try source.snapshot(alloc);
    defer lease.deinit();
    const value = try Store.resolve(&source, alloc, "model-a", first_ref);
    defer alloc.free(value);
    try std.testing.expectEqualSlices(u8, first, value);
    try Store.prepare(&source, &.{.{ .reference = second_ref, .artifact = second }});
    try std.testing.expect(!source.inventory.initialized);
    try std.testing.expectEqual(@as(u64, 2), source.stats.retained_payloads);
    // A failed first map construction consumes neither the old source nor next.
    var next = try source.opened.clone(alloc);
    var next_owned = true;
    defer if (next_owned) next.deinit();
    var failing = std.testing.FailingAllocator.init(alloc, .{ .fail_index = 0 });
    {
        source.alloc = failing.allocator();
        defer source.alloc = alloc;
        const installation = source.installOpened(&next);
        if (installation) |_| {
            // Preserve single ownership even if the expected failure regresses.
            next_owned = false;
        } else |_| {}
        try std.testing.expectError(error.OutOfMemory, installation);
    }
    try std.testing.expect(!source.inventory.initialized);
    try source.checkpoint();
    try std.testing.expect(source.inventory.initialized);
    try std.testing.expectEqual(@as(u32, 2), source.inventory.counts.count());
    try std.testing.expectEqual(@as(u64, 20), source.inventory.bytes);
    try source.inventoryRetainedPayloads();
    try std.testing.expectEqual(source.inventory.bytes, source.stats.retained_payload_bytes);
    try std.testing.expectEqual(@as(u64, source.inventory.counts.count()), source.stats.retained_payloads);
    try std.testing.expect((try lease.get(&first_ref.digest, std.math.maxInt(u64), null)) == .vector);
    try std.testing.expect((try lease.get(&second_ref.digest, std.math.maxInt(u64), null)) == .missing);
}

test "source vector payloads deferred inventory rejects corrupt and stale receipts" {
    var allocator_state: @import("test_allocator.zig").TestAllocator = .{};
    defer allocator_state.deinit();
    const alloc = allocator_state.allocator();
    for ([_]bool{ false, true }) |corrupt| {
        var memory = lsm.MemoryStorage.init(alloc);
        defer memory.deinit();
        const artifact = try codec.encodeDenseEmbeddingAlloc(alloc, 1, &.{ 1, 2 });
        defer alloc.free(artifact);
        const first_ref = try payload.Reference.forArtifact("model-a", artifact);
        const second_ref = try payload.Reference.forArtifact("model-b", artifact);
        {
            var source = try Store.open(alloc, memory.storage(), "/invalid-receipt-inventory", false);
            defer source.deinit();
            source.checkpoint_receipts = true;
            try Store.prepare(&source, &.{.{ .reference = first_ref, .artifact = artifact }});
            try source.checkpoint();
            try source.saveCheckpointReceipt(null, null);
            if (corrupt) {
                try memory.storage().writeFileAbsolute("/invalid-receipt-inventory/SOURCE_CHECKPOINT", "corrupt");
            } else {
                try Store.prepare(&source, &.{.{ .reference = second_ref, .artifact = artifact }});
            }
        }
        var reopened = try Store.open(alloc, memory.storage(), "/invalid-receipt-inventory", false);
        defer reopened.deinit();
        reopened.checkpoint_receipts = true;
        try std.testing.expect(!try reopened.loadCheckpointReceipt());
        try std.testing.expect(reopened.receipt == null);
        reopened.inventory.deinit(alloc);
        try reopened.initializeInventory(true);
        try std.testing.expect(reopened.inventory.initialized);
        try std.testing.expectEqual(@as(u64, if (corrupt) 1 else 2), reopened.stats.retained_payloads);
        try std.testing.expectEqual(@as(u64, if (corrupt) 8 else 16), reopened.stats.retained_payload_bytes);
    }
}

test "source vector payloads independent scan skips apply only before planning and outside fences" {
    var allocator_state: @import("test_allocator.zig").TestAllocator = .{};
    defer allocator_state.deinit();
    const alloc = allocator_state.allocator();
    const mem = @import("mem_backend.zig");
    var memory = lsm.MemoryStorage.init(alloc);
    defer memory.deinit();
    var backend = mem.Backend.init(alloc, .{});
    defer backend.close();
    var raw = try backend.runtimeStore(alloc, .{ .name = "docs" });
    defer raw.deinit();
    var source = try Store.open(alloc, memory.storage(), "/independent-scan", false);
    defer source.deinit();
    source.mark_outside_lock = true;
    source.independent_scan = true;
    try std.testing.expect(!source.continueScanWithoutApply());
    try std.testing.expect(!try source.collectStepDeferredMark(&raw, 1));
    try std.testing.expect(source.continueScanWithoutApply());
    source.stats.unresolved_primary_commits = 1;
    try std.testing.expect(!source.continueScanWithoutApply());
    source.stats.unresolved_primary_commits = 0;
    try source.advanceMarkingSnapshot();
    try std.testing.expect(!source.continueScanWithoutApply());
    try std.testing.expect(try source.collectStepDeferredMark(&raw, 1));
    try std.testing.expectEqual(@as(u64, 1), source.stats.collection_apply_visits_avoided);
}

test "source vector payloads delta inventory retires only cut WAL events and preserves duplicate suffix" {
    var allocator_state: @import("test_allocator.zig").TestAllocator = .{};
    defer allocator_state.deinit();
    const alloc = allocator_state.allocator();
    var inventory: Store.Inventory = .{ .delta = true };
    defer inventory.deinit(alloc);
    const first: payload.Digest = @as([32]u8, @splat(1));
    const second: payload.Digest = @as([32]u8, @splat(2));
    // Batch zero is real. Reappearance in a later batch must keep the single
    // WAL contribution when an earlier occurrence crosses the checkpoint cut.
    try inventory.addWal(alloc, &first, 2, 0);
    try inventory.addWal(alloc, &second, 3, 1);
    try inventory.addWal(alloc, &first, 2, 2);
    try inventory.add(alloc, first, 2); // same identity also exists in a segment
    try inventory.retireWal(0);
    try std.testing.expectEqual(@as(u32, 2), inventory.wal.count());
    try std.testing.expectEqual(@as(u64, 2), inventory.counts.get(first).?.count);
    try inventory.retireWal(1);
    try std.testing.expect(!inventory.counts.contains(second));
    try inventory.retireWal(2);
    try std.testing.expectEqual(@as(u64, 1), inventory.counts.get(first).?.count);
    try std.testing.expectEqual(@as(u64, 8), inventory.bytes);
    try std.testing.expectEqual(@as(u32, 0), inventory.wal.count());
    try std.testing.expectEqual(@as(usize, 0), inventory.wal_events.items.len);
}

test "source vector payloads cost experiments preserve updates deletes old leases and independent inventory" {
    var allocator_state: @import("test_allocator.zig").TestAllocator = .{};
    defer allocator_state.deinit();
    const alloc = allocator_state.allocator();
    const mem = @import("mem_backend.zig");
    const docs = @import("docstore.zig");
    const keys = @import("internal_keys.zig");
    for ([_]bool{ false, true }) |bitmap| for ([_]bool{ false, true }) |delta| for ([_]u64{ 0, 2 }) |cutoff| for ([_]bool{ false, true }) |locator| {
        var memory = lsm.MemoryStorage.init(alloc);
        defer memory.deinit();
        var backend = mem.Backend.init(alloc, .{});
        defer backend.close();
        var raw = try backend.runtimeStore(alloc, .{ .name = "docs" });
        defer raw.deinit();
        var source = try Store.open(alloc, memory.storage(), "/cost-experiments", false);
        defer source.deinit();
        source.bitmap_marking = bitmap;
        source.bitmap_locator = locator;
        source.delta_inventory = delta;
        source.inventory.delta = delta;
        source.incremental_inventory = true;
        source.inventory_requested = true;
        source.inventory_min_payloads = cutoff;
        source.append_only = true;
        source.selective_gc = true;
        source.mark_outside_lock = true;
        source.mark_step_rows = 1;
        source.rescue_reappends = false;
        var store = try docs.DocStore.openRuntime(alloc, &raw);
        defer store.close();
        store.payload_store = source.interface();
        const a = try keys.embeddingArtifactKeyForDocumentAlloc(alloc, "doc", "model-a");
        defer alloc.free(a);
        const b = try keys.embeddingArtifactKeyForDocumentAlloc(alloc, "doc", "model-b");
        defer alloc.free(b);
        const old = try codec.encodeDenseEmbeddingAlloc(alloc, 1, &.{ 1, 2 });
        defer alloc.free(old);
        const new = try codec.encodeDenseEmbeddingAlloc(alloc, 2, &.{ 3, 4, 5 });
        defer alloc.free(new);
        const ref = try payload.Reference.forArtifact(a, old);
        try store.put(a, old);
        try source.checkpoint();
        if (cutoff != 0) try std.testing.expect(!source.incremental_inventory);
        try store.put(b, new);
        try source.checkpoint();
        try std.testing.expect(source.incremental_inventory);
        var lease = try source.snapshot(alloc);
        defer lease.deinit();
        try store.put(a, new);
        try std.testing.expect(!try source.collectStepDeferredMark(&raw, 1));
        // Force a post-cut reappend of the old version; it is protected for
        // this pass but must disappear after the following mark.
        try Store.prepare(&source, &.{.{ .reference = ref, .artifact = old }});
        for (0..3) |_| {
            var turns: usize = 0;
            while (!try source.collectStep(&raw, 1)) : (turns += 1) try std.testing.expect(turns < 2048);
            const expected_count = source.stats.retained_payloads;
            const expected_bytes = source.stats.retained_payload_bytes;
            try source.inventoryRetainedPayloads();
            try std.testing.expectEqual(expected_count, source.stats.retained_payloads);
            try std.testing.expectEqual(expected_bytes, source.stats.retained_payload_bytes);
        }
        try std.testing.expectEqual(@as(u64, 2), source.stats.retained_payloads);
        try store.delete(a);
        try store.delete(b);
        for (0..2048) |_| {
            if (source.stats.retained_payloads == 0) break;
            _ = try source.collectStep(&raw, 1);
        }
        try std.testing.expectEqual(@as(u64, 0), source.stats.retained_payloads);
        try source.checkpoint();
        if (cutoff != 0) try std.testing.expect(!source.incremental_inventory);
        try std.testing.expect((try lease.get(&ref.digest, std.math.maxInt(u64), 1)) == .vector);
        for (0..2) |_| {
            var reopened = try Store.open(alloc, memory.storage(), "/cost-experiments", false);
            defer reopened.deinit();
            try reopened.inventoryRetainedPayloads();
            try std.testing.expectEqual(@as(u64, 0), reopened.stats.retained_payloads);
        }
    };
}

test "source vector payloads debt policy bounds background deferral and explicit collection bypasses it" {
    var allocator_state: @import("test_allocator.zig").TestAllocator = .{};
    defer allocator_state.deinit();
    const alloc = allocator_state.allocator();
    const mem = @import("mem_backend.zig");
    var memory = lsm.MemoryStorage.init(alloc);
    defer memory.deinit();
    var backend = mem.Backend.init(alloc, .{});
    defer backend.close();
    var raw = try backend.runtimeStore(alloc, .{ .name = "docs" });
    defer raw.deinit();
    var source = try Store.open(alloc, memory.storage(), "/debt-policy", false);
    defer source.deinit();
    source.debt_scheduling = true;
    source.last_mark_completed_ns = 100;
    try std.testing.expect(source.shouldDeferMark(100 + 29 * std.time.ns_per_s));
    try std.testing.expect(!source.shouldDeferMark(100 + 30 * std.time.ns_per_s));
    Store.retiredPayloads(&source, 8 * 1024 * 1024);
    try std.testing.expect(!source.shouldDeferMark(101));
    source.obsolete_debt = 0;
    source.last_mark_completed_ns = time.monotonicNs();
    try std.testing.expect(!try source.collectBackgroundStepDeferredMark(&raw, 1));
    try std.testing.expect(source.marking == null);
    while (!try source.collectStep(&raw, 1)) {}
    try std.testing.expect(source.stats.collections > 0);
    source.stats.unresolved_primary_commits = 1;
    try std.testing.expect(!source.shouldDeferMark(time.monotonicNs()));
    try std.testing.expect(!try source.collectStep(&raw, 1));
}

test "source vector payloads debt notification counts committed replacements and deletes only" {
    if (!payload.ownershipEnabled()) return;
    var allocator_state: @import("test_allocator.zig").TestAllocator = .{};
    defer allocator_state.deinit();
    const alloc = allocator_state.allocator();
    const mem = @import("mem_backend.zig");
    const docs = @import("docstore.zig");
    const keys = @import("internal_keys.zig");
    var memory = lsm.MemoryStorage.init(alloc);
    defer memory.deinit();
    var backend = mem.Backend.init(alloc, .{});
    defer backend.close();
    var raw = try backend.runtimeStore(alloc, .{ .name = "docs" });
    defer raw.deinit();
    var source = try Store.open(alloc, memory.storage(), "/debt-commit", false);
    defer source.deinit();
    source.debt_scheduling = true;
    var store = try docs.DocStore.openRuntime(alloc, &raw);
    defer store.close();
    store.payload_store = source.interface();
    const key = try keys.embeddingArtifactKeyForDocumentAlloc(alloc, "doc", "model");
    defer alloc.free(key);
    const first = try codec.encodeDenseEmbeddingAlloc(alloc, 1, &.{ 1, 2 });
    defer alloc.free(first);
    const second = try codec.encodeDenseEmbeddingAlloc(alloc, 2, &.{ 3, 4, 5 });
    defer alloc.free(second);
    try store.put(key, first);
    try std.testing.expectEqual(@as(u64, 0), source.obsolete_debt);
    try store.put(key, first);
    try std.testing.expectEqual(@as(u64, 0), source.obsolete_debt);
    {
        var txn = try store.beginWriteTxn();
        try txn.put(key, second);
        txn.abort();
    }
    try std.testing.expectEqual(@as(u64, 0), source.obsolete_debt);
    try store.put(key, second);
    try std.testing.expectEqual(@as(u64, 8), source.obsolete_debt);
    try store.delete(key);
    try std.testing.expectEqual(@as(u64, 20), source.obsolete_debt);
    while (!try source.collectStep(&raw, 1)) {}
    try std.testing.expectEqual(@as(u64, 0), source.obsolete_debt);
}

fn testBitmapLocatorAllocation(alloc: Allocator, opened: *const native.Opened) !void {
    var live = LiveSet.init(alloc);
    defer live.deinit();
    try live.enableBitmapsMode(opened, true);
    var subset = LiveSet.init(alloc);
    defer subset.deinit();
    try subset.enableSubset(&live);
}

test "source vector payloads bitmap locator verifies collisions and owns immutable subset leases" {
    var allocator_state: @import("test_allocator.zig").TestAllocator = .{};
    defer allocator_state.deinit();
    const alloc = allocator_state.allocator();
    var memory = lsm.MemoryStorage.init(alloc);
    defer memory.deinit();
    var source = try Store.open(alloc, memory.storage(), "/bitmap-locator", false);
    defer source.deinit();
    source.append_only = true;
    const artifact = try codec.encodeDenseEmbeddingAlloc(alloc, 1, &.{ 1, 2, 3 });
    defer alloc.free(artifact);
    var references: [64]payload.Reference = undefined;
    for (&references, 0..) |*reference, i| {
        var buffer: [32]u8 = undefined;
        reference.* = try payload.Reference.forArtifact(try std.fmt.bufPrint(&buffer, "model-{d}", .{i}), artifact);
        try Store.prepare(&source, &.{.{ .reference = reference.*, .artifact = artifact }});
    }
    try source.checkpoint();
    try std.testing.checkAllAllocationFailures(alloc, testBitmapLocatorAllocation, .{&source.opened});
    var control = LiveSet.init(alloc);
    defer control.deinit();
    try control.enableBitmaps(&source.opened);
    var indexed = LiveSet.init(alloc);
    defer indexed.deinit();
    try indexed.enableBitmapsDeferred(&source.opened, true);
    try std.testing.expect(indexed.locatorPending());
    try indexed.put(references[0].digest, references[0].dims);
    while (try indexed.advanceLocator()) {
        try std.testing.expectEqual(@as(?u32, 3), indexed.get(references[0].digest));
    }
    try std.testing.expect(!indexed.locatorPending());
    for (references) |reference| {
        try control.put(reference.digest, reference.dims);
        try indexed.put(reference.digest, reference.dims);
    }
    try std.testing.expectEqual(control.count(), indexed.count());
    for (references) |reference| try std.testing.expectEqual(control.get(reference.digest), indexed.get(reference.digest));
    var collision = references[0].digest;
    collision[31] ^= 1; // identical bucket hash, different full identity
    try std.testing.expect(indexed.get(collision) == null);
    try std.testing.expectError(error.MissingCommittedVectorPayload, indexed.put(collision, 3));
    try std.testing.expectError(error.VectorReferenceIdentityMismatch, indexed.put(references[0].digest, 4));
    var subset = LiveSet.init(alloc);
    defer subset.deinit();
    try subset.enableSubset(&indexed);
    for (references[0..32]) |reference| try subset.put(reference.digest, reference.dims);
    indexed.clearRetainingCapacity();
    const late = try payload.Reference.forArtifact("late-model", artifact);
    try Store.prepare(&source, &.{.{ .reference = late, .artifact = artifact }});
    try source.checkpoint();
    try std.testing.expect(subset.get(late.digest) == null);
    for (references[0..32]) |reference| try std.testing.expectEqual(@as(?u32, 3), subset.get(reference.digest));
    var iterated: usize = 0;
    var it = subset.iterator();
    while (it.next()) |entry| {
        try std.testing.expectEqual(@as(?u32, 3), control.get(entry.key_ptr.*));
        iterated += 1;
    }
    try std.testing.expectEqual(@as(usize, 32), iterated);
}

test "source vector payloads sparse batches amortize one mark with bounded selection and old leases" {
    var allocator_state: @import("test_allocator.zig").TestAllocator = .{};
    defer allocator_state.deinit();
    const alloc = allocator_state.allocator();
    const mem = @import("mem_backend.zig");
    const docs = @import("docstore.zig");
    const keys = @import("internal_keys.zig");
    for ([_]struct { target: u64, dense: bool, planning: bool }{
        .{ .target = 0, .dense = false, .planning = false },
        .{ .target = 84, .dense = false, .planning = true },
        .{ .target = 64 * 1024 * 1024, .dense = false, .planning = true },
        .{ .target = 64 * 1024 * 1024, .dense = true, .planning = false },
        .{ .target = 64 * 1024 * 1024, .dense = true, .planning = true },
    }) |case| {
        const target = case.target;
        var memory = lsm.MemoryStorage.init(alloc);
        defer memory.deinit();
        var source = try Store.open(alloc, memory.storage(), "/sparse-batches", false);
        defer source.deinit();
        source.append_only = true;
        source.selective_gc = true;
        source.sparse_gc_copy_bytes = target;
        source.incremental_planning = case.planning;
        source.mark_outside_lock = true;
        source.mark_step_rows = 1;
        var backend = mem.Backend.init(alloc, .{});
        defer backend.close();
        var raw = try backend.runtimeStore(alloc, .{ .name = "docs" });
        defer raw.deinit();
        var store = try docs.DocStore.openRuntime(alloc, &raw);
        defer store.close();
        store.payload_store = source.interface();
        const artifact = try codec.encodeDenseEmbeddingAlloc(alloc, 1, &.{ 1, 2, 3 });
        defer alloc.free(artifact);
        var counts: [3]usize = @splat(0);
        var names: [3][8][]u8 = undefined;
        defer for (0..3) |shard| for (names[shard][0..counts[shard]]) |name| alloc.free(name);
        var attempt: usize = 0;
        while (counts[0] + counts[1] + counts[2] != 24) : (attempt += 1) {
            var buffer: [40]u8 = undefined;
            const key = try keys.embeddingArtifactKeyForDocumentAlloc(alloc, try std.fmt.bufPrint(&buffer, "sparse-{d}", .{attempt}), "model-a");
            const reference = try payload.Reference.forArtifact(key, artifact);
            const shard = vector_block.keyHash(&reference.digest) & 127;
            if (shard >= 3 or counts[shard] == 8) {
                alloc.free(key);
                continue;
            }
            names[shard][counts[shard]] = key;
            counts[shard] += 1;
            try store.put(key, artifact);
        }
        try source.checkpoint();
        var old = try source.snapshot(alloc);
        defer old.deinit();
        for (0..3) |shard| try store.delete(names[shard][0]);
        if (case.dense) try store.delete(names[0][1]);
        const collections = source.stats.collections;
        while (!try source.collectStep(&raw, 12)) {}
        try std.testing.expectEqual(collections + 1, source.stats.collections);
        // Each segment has seven live 12-byte vectors and one dead vector.
        try std.testing.expectEqual(@as(u64, if (case.dense) 22 else if (target > 84) 21 else 23), source.stats.retained_payloads);
        for (0..3) |shard| {
            const old_reference = try payload.Reference.forArtifact(names[shard][0], artifact);
            try std.testing.expect((try old.get(&old_reference.digest, std.math.maxInt(u64), 1)) == .vector);
            for (names[shard][if (case.dense and shard == 0) 2 else 1..]) |key| {
                const actual = try store.get(alloc, key);
                defer alloc.free(actual);
                try std.testing.expectEqualSlices(u8, artifact, actual);
            }
        }
        const expected: u64 = if (case.dense) 20 else 21;
        while (source.stats.retained_payloads != expected) _ = try source.collectStep(&raw, 12);
        try source.inventoryRetainedPayloads();
        try std.testing.expectEqual(expected, source.stats.retained_payloads);
        try std.testing.expectEqual(expected * 12, source.stats.retained_payload_bytes);
    }
}

test "source vector payloads transaction index preserves versions and deduplicates preparations" {
    var allocator_state: @import("test_allocator.zig").TestAllocator = .{};
    defer allocator_state.deinit();
    const alloc = allocator_state.allocator();
    var memory = lsm.MemoryStorage.init(alloc);
    defer memory.deinit();
    var source = try Store.open(alloc, memory.storage(), "/prepared-index", false);
    defer source.deinit();
    const session = try payload.Session.create(alloc, source.interface());
    defer session.release();
    const count = 12_500;
    const references = try alloc.alloc(payload.Reference, count);
    defer alloc.free(references);
    const artifact = try codec.encodeDenseEmbeddingAlloc(alloc, 17, &.{ 1, 2, 3 });
    defer alloc.free(artifact);
    for (references, 0..) |*reference, i| {
        const doc = try std.fmt.allocPrint(alloc, "{d}", .{i});
        defer alloc.free(doc);
        const key = try @import("internal_keys.zig").embeddingArtifactKeyForDocumentAlloc(alloc, doc, "model-a");
        defer alloc.free(key);
        reference.* = try payload.Reference.decode(try session.put(key, artifact));
        try std.testing.expectEqualSlices(u8, artifact, try session.get(key, &reference.encode()));
    }
    try std.testing.expectEqual(count, session.prepared.count());
    for (references) |reference| try std.testing.expectEqualSlices(u8, artifact, session.findPrepared(reference).?);
    const key = try @import("internal_keys.zig").embeddingArtifactKeyForDocumentAlloc(alloc, "0", "model-a");
    defer alloc.free(key);
    _ = try session.put(key, artifact);
    try std.testing.expectEqual(count, session.prepared.count());
    const changed = try codec.encodeDenseEmbeddingAlloc(alloc, 18, &.{ 4, 5, 6 });
    defer alloc.free(changed);
    const next = try payload.Reference.decode(try session.put(key, changed));
    try std.testing.expectEqual(count + 1, session.prepared.count());
    try std.testing.expectEqualSlices(u8, artifact, try session.get(key, &references[0].encode()));
    try std.testing.expectEqualSlices(u8, changed, try session.get(key, &next.encode()));
    const wrong_key = try @import("internal_keys.zig").embeddingArtifactKeyForDocumentAlloc(alloc, "0", "model-b");
    defer alloc.free(wrong_key);
    try std.testing.expectError(error.VectorReferenceIdentityMismatch, session.get(wrong_key, &next.encode()));
    const missing = try payload.Reference.forArtifact(wrong_key, artifact);
    try std.testing.expect(session.findPrepared(missing) == null);
    if (std.c.getenv("ANTFLY_BENCH_PREPARED_LOOKUP") != null) {
        const iterations = 20_000;
        var linear_hits: usize = 0;
        var comparisons: usize = 0;
        const linear_start = time.monotonicNs();
        for (0..iterations) |i| {
            const reference = if (i % 2 == 0) references[(i * 7919) % count] else missing;
            for (session.prepared.keys()) |pending| {
                comparisons += 1;
                if (std.mem.eql(u8, &pending.reference.digest, &reference.digest)) {
                    linear_hits += 1;
                    break;
                }
            }
        }
        const linear_ns = time.monotonicNs() -| linear_start;
        var indexed_hits: usize = 0;
        const indexed_start = time.monotonicNs();
        for (0..iterations) |i| {
            const reference = if (i % 2 == 0) references[(i * 7919) % count] else missing;
            indexed_hits += @intFromBool(session.findPrepared(reference) != null);
        }
        const indexed_ns = time.monotonicNs() -| indexed_start;
        try std.testing.expectEqual(linear_hits, indexed_hits);
        std.debug.print("prepared_lookup_benchmark preparations={d} reads={d} comparisons={d} linear_ns={d} indexed_ns={d} metadata_capacity={d}\n", .{ count, iterations, comparisons, linear_ns, indexed_ns, session.prepared.capacity() });
    }
}

test "source vector payloads transaction index allocation failures retain prior preparations" {
    var allocator_state: @import("test_allocator.zig").TestAllocator = .{};
    defer allocator_state.deinit();
    const alloc = allocator_state.allocator();
    var memory = lsm.MemoryStorage.init(alloc);
    defer memory.deinit();
    var source = try Store.open(alloc, memory.storage(), "/prepared-index-failure", false);
    defer source.deinit();
    const Check = struct {
        fn run(failing: Allocator, store: payload.Store) !void {
            const session = try payload.Session.create(failing, store);
            defer session.release();
            const key = try @import("internal_keys.zig").embeddingArtifactKeyForDocumentAlloc(failing, "doc", "model");
            defer failing.free(key);
            var refs: [32]payload.Reference = undefined;
            var done: usize = 0;
            defer for (refs[0..done]) |reference| {
                const raw = session.findPrepared(reference) orelse @panic("lost earlier preparation after allocation failure");
                const actual = payload.Reference.forArtifact(key, raw) catch @panic("invalid preparation");
                std.debug.assert(std.mem.eql(u8, &reference.digest, &actual.digest));
            };
            for (&refs, 0..) |*reference, i| {
                const raw = try codec.encodeDenseEmbeddingAlloc(failing, @intCast(i), &.{ 1, 2, 3 });
                defer failing.free(raw);
                reference.* = try payload.Reference.decode(try session.put(key, raw));
                done += 1;
                _ = try session.put(key, raw);
                try std.testing.expectEqual(done, session.prepared.count());
            }
        }
    };
    try std.testing.checkAllAllocationFailures(alloc, Check.run, .{source.interface()});
}

test "source vector payloads published readers and WAL suffix progress during checkpoint staging" {
    try checkPublishedCheckpointProgress(false, .stage, false, false);
    try checkPublishedCheckpointProgress(true, .stage, false, false);
    try checkPublishedCheckpointProgress(false, .validating, false, false);
    try checkPublishedCheckpointProgress(true, .validating, false, false);
    try checkPublishedCheckpointProgress(false, .publication, false, false);
    try checkPublishedCheckpointProgress(false, .stage, true, false);
    try checkPublishedCheckpointProgress(true, .stage, true, true);
}

fn checkPublishedCheckpointProgress(base: bool, pause_phase: Store.CheckpointPhase, admission: bool, yield_to_writers: bool) !void {
    var allocator_state: @import("test_allocator.zig").TestAllocator = .{};
    defer allocator_state.deinit();
    const alloc = allocator_state.allocator();
    const Interleave = struct {
        var entered: std.atomic.Value(bool) = .init(false);
        var resume_work: std.atomic.Value(bool) = .init(false);
        var phase: Store.CheckpointPhase = .stage;
        var build_base: bool = false;
        var yield_base: bool = false;
        var failure: ?anyerror = null;
        fn hook(_: *Store, current: Store.CheckpointPhase) !void {
            if (current != phase) return;
            entered.store(true, .release);
            while (!resume_work.load(.acquire)) @import("antfly_platform").time.yieldNow();
        }
        fn run(source: *Store) void {
            source.lock();
            defer source.mutex.unlock();
            source.checkpointSnapshotLocked(if (build_base) 128 else null, yield_base, null) catch |err| {
                failure = err;
            };
        }
    };
    Interleave.entered.store(false, .monotonic);
    Interleave.resume_work.store(false, .monotonic);
    Interleave.phase = pause_phase;
    Interleave.build_base = base;
    Interleave.yield_base = yield_to_writers;
    Interleave.failure = null;
    var memory = lsm.MemoryStorage.init(alloc);
    defer memory.deinit();
    var source = try Store.open(alloc, memory.storage(), "/published-checkpoint-progress", false);
    defer source.deinit();
    source.positional_batch_reads = true;
    const first = try codec.encodeDenseEmbeddingAlloc(alloc, 1, &.{ 1, 2 });
    defer alloc.free(first);
    const second = try codec.encodeDenseEmbeddingAlloc(alloc, 2, &.{ 3, 4 });
    defer alloc.free(second);
    const ref1 = try payload.Reference.forArtifact("model-a", first);
    const ref2 = try payload.Reference.forArtifact("model-b", second);
    try Store.prepare(&source, &.{.{ .reference = ref1, .artifact = first }});
    if (admission) {
        const large = try alloc.alloc(f32, 5000);
        defer alloc.free(large);
        @memset(large, 1);
        const artifact = try codec.encodeDenseEmbeddingAlloc(alloc, 1, large);
        defer alloc.free(artifact);
        try Store.prepare(&source, &.{.{ .reference = try payload.Reference.forArtifact("bulk", artifact), .artifact = artifact }});
        source.wal_admission_bytes = 1;
    }
    var old = try source.snapshot(alloc);
    defer old.deinit();
    source.checkpoint_test_hook = Interleave.hook;
    const thread = try std.Thread.spawn(.{}, Interleave.run, .{&source});
    var joined = false;
    defer if (!joined) {
        Interleave.resume_work.store(true, .release);
        thread.join();
    };
    try MarkInterleaving.awaitFlag(&Interleave.entered);
    // Holding the writer mutex cannot obstruct read acquisition, I/O,
    // accounting, or session lifetime. This would deadlock the former path.
    source.lock();
    {
        defer source.mutex.unlock();
        Store.retain(&source);
        defer Store.release(&source);
        var vector: [2]f32 = undefined;
        const stats = try Store.resolveDenseBatch(&source, &.{.{ .key = "model-a", .reference = ref1 }}, 2, &vector, std.testing.io);
        try std.testing.expectEqualSlices(f32, &.{ 1, 2 }, &vector);
        try std.testing.expectEqual(@as(u64, 1), stats.positional_batches);
        const artifact = try Store.resolve(&source, alloc, "model-a", ref1);
        defer alloc.free(artifact);
        try std.testing.expectEqualSlices(u8, first, artifact);
        try std.testing.expect(source.checkpoint_running);
    }
    const Write = struct {
        source: *Store,
        prepared: payload.Prepared,
        failure: ?anyerror = null,
        finished: std.atomic.Value(bool) = .init(false),
        fn run(self: *@This()) void {
            defer self.finished.store(true, .release);
            Store.prepare(self.source, &.{self.prepared}) catch |err| {
                self.failure = err;
            };
        }
    };
    var write: Write = .{ .source = &source, .prepared = .{ .reference = ref2, .artifact = second } };
    var writer: ?std.Thread = null;
    defer if (writer) |pending| {
        Interleave.resume_work.store(true, .release);
        pending.join();
    };
    if (pause_phase == .publication or admission) {
        // Reuse is already durable. A retry can acknowledge this payload
        // while a distinct new identity still has to wait for publication.
        var retry: Write = .{ .source = &source, .prepared = .{ .reference = ref1, .artifact = first } };
        const retry_thread = try std.Thread.spawn(.{}, Write.run, .{&retry});
        MarkInterleaving.awaitFlag(&retry.finished) catch |err| {
            Interleave.resume_work.store(true, .release);
            retry_thread.join();
            return err;
        };
        retry_thread.join();
        if (retry.failure) |err| return err;
        writer = try std.Thread.spawn(.{}, Write.run, .{&write});
        const wait_started = time.monotonicNs();
        while (source.checkpoint_write_waiters.load(.acquire) == 0) {
            if (time.monotonicNs() -| wait_started > 10 * std.time.ns_per_s) return error.InterleavingTimedOut;
            @import("antfly_platform").time.yieldNow();
        }
        // A blocked writer releases SourceLock so publication can finish.
        while (!source.mutex.tryLock()) {
            if (time.monotonicNs() -| wait_started > 10 * std.time.ns_per_s) return error.InterleavingTimedOut;
            @import("antfly_platform").time.yieldNow();
        }
        source.mutex.unlock();
    } else {
        // The staged prefix cannot include this later artifact. Publication
        // must preserve its WAL extent and reuse its immutable payload bytes.
        writer = try std.Thread.spawn(.{}, Write.run, .{&write});
        try MarkInterleaving.awaitFlag(&write.finished);
        writer.?.join();
        writer = null;
        if (write.failure) |err| return err;
        const after_append = try Store.resolve(&source, alloc, "model-b", ref2);
        defer alloc.free(after_append);
        try std.testing.expectEqualSlices(u8, second, after_append);
        if (pause_phase == .validating) {
            // A concurrent zero-budget backup seals the appended suffix
            // before the checkpoint can take its final publication cut.
            source.lock();
            defer source.mutex.unlock();
            try std.testing.expect(try source.opened.store.sealWal());
        }
    }
    Interleave.resume_work.store(true, .release);
    thread.join();
    joined = true;
    if (writer) |pending| {
        pending.join();
        writer = null;
        if (write.failure) |err| return err;
    }
    if (yield_to_writers) {
        try std.testing.expectEqual(@as(?anyerror, error.Canceled), Interleave.failure);
        try std.testing.expectEqual(@as(?u64, 0), source.opened.baseVectorCount());
    } else if (Interleave.failure) |err| return err;
    try std.testing.expect(!source.checkpoint_running and !source.checkpoint_publishing);
    try std.testing.expect((try old.get(&ref2.digest, std.math.maxInt(u64), 1)) == .missing);
    var scratch: [2]f32 = undefined;
    try std.testing.expectEqualSlices(f32, &.{ 1, 2 }, try (try old.get(&ref1.digest, std.math.maxInt(u64), 1)).vector.decodeInto(&scratch));
    for (0..2) |_| {
        var reopened = try Store.open(alloc, memory.storage(), "/published-checkpoint-progress", false);
        defer reopened.deinit();
        const artifact = try Store.resolve(&reopened, alloc, "model-a", ref1);
        defer alloc.free(artifact);
        try std.testing.expectEqualSlices(u8, first, artifact);
        const later = try Store.resolve(&reopened, alloc, "model-b", ref2);
        defer alloc.free(later);
        try std.testing.expectEqualSlices(u8, second, later);
    }
}

test "source vector payloads staged checkpoint failures preserve authority and recover ambiguous publication" {
    var allocator_state: @import("test_allocator.zig").TestAllocator = .{};
    defer allocator_state.deinit();
    const alloc = allocator_state.allocator();
    const Fault = struct {
        var ambiguous: bool = false;
        fn hook(_: *Store, phase: Store.CheckpointPhase) !void {
            if (phase != .publication) return;
            if (ambiguous) {
                generation_publication.injectPostPublishFailuresForTest(2);
            } else return error.InjectedCheckpointFailure;
        }
    };
    for ([_]bool{ false, true }) |ambiguous| {
        var memory = lsm.MemoryStorage.init(alloc);
        defer memory.deinit();
        var source = try Store.open(alloc, memory.storage(), "/checkpoint-failure", false);
        defer source.deinit();
        source.positional_batch_reads = true;
        const artifact = try codec.encodeDenseEmbeddingAlloc(alloc, 1, &.{ 1, 2 });
        defer alloc.free(artifact);
        const ref = try payload.Reference.forArtifact("model", artifact);
        try Store.prepare(&source, &.{.{ .reference = ref, .artifact = artifact }});
        var old = try source.snapshot(alloc);
        defer old.deinit();
        Fault.ambiguous = ambiguous;
        source.checkpoint_test_hook = Fault.hook;
        if (ambiguous) @import("antfly_test_error_logs").expectErrorLogs(1);
        try std.testing.expectError(if (ambiguous) error.GenerationPublicationDurabilityUncertain else error.InjectedCheckpointFailure, source.checkpoint());
        try std.testing.expect(!source.checkpoint_running and !source.checkpoint_publishing);
        try std.testing.expectEqual(ambiguous, source.poisoned);
        if (ambiguous) {
            try std.testing.expectError(error.VectorPayloadStorePoisoned, source.snapshot(alloc));
        } else {
            const current = try Store.resolve(&source, alloc, "model", ref);
            defer alloc.free(current);
            try std.testing.expectEqualSlices(u8, artifact, current);
            source.checkpoint_test_hook = null;
            try source.checkpoint();
        }
        try std.testing.expect((try old.get(&ref.digest, std.math.maxInt(u64), 1)) == .vector);
        for (0..2) |_| {
            var reopened = try Store.open(alloc, memory.storage(), "/checkpoint-failure", false);
            defer reopened.deinit();
            const current = try Store.resolve(&reopened, alloc, "model", ref);
            defer alloc.free(current);
            try std.testing.expectEqualSlices(u8, artifact, current);
        }
    }
}

test "source vector payloads read publication allocation failures leave the committed view usable" {
    var allocator_state: @import("test_allocator.zig").TestAllocator = .{};
    defer allocator_state.deinit();
    const alloc = allocator_state.allocator();
    var memory = lsm.MemoryStorage.init(alloc);
    defer memory.deinit();
    var source = try Store.open(alloc, memory.storage(), "/read-publication-allocation", false);
    defer source.deinit();
    source.positional_batch_reads = true;
    const artifact = try codec.encodeDenseEmbeddingAlloc(alloc, 1, &.{ 1, 2 });
    defer alloc.free(artifact);
    const ref = try payload.Reference.forArtifact("model", artifact);
    try Store.prepare(&source, &.{.{ .reference = ref, .artifact = artifact }});
    const original = source.published.?;
    var failures: usize = 0;
    var successes: usize = 0;
    for (0..4) |fail_index| {
        var failing = std.testing.FailingAllocator.init(alloc, .{ .fail_index = fail_index });
        source.alloc = failing.allocator();
        const result = source.prepareReadPublication(&source.opened);
        source.alloc = alloc;
        if (result) |view| {
            successes += 1;
            view.?.release();
        } else |err| {
            failures += 1;
            try std.testing.expectEqual(error.OutOfMemory, err);
        }
        try std.testing.expect(source.published.? == original);
        const current = try Store.resolve(&source, alloc, "model", ref);
        defer alloc.free(current);
        try std.testing.expectEqualSlices(u8, artifact, current);
    }
    try std.testing.expect(failures > 0 and successes > 0);
}

test "source vector payloads metadata inventory does not validate cold payload but reads do" {
    const a = std.testing.allocator;
    var memory = lsm.MemoryStorage.init(a);
    defer memory.deinit();
    var store = try Store.open(a, memory.storage(), "/metadata-only", false);
    defer store.deinit();
    const artifact = try codec.encodeDenseEmbeddingAlloc(a, 1, &.{ 1, 2, 3 });
    defer a.free(artifact);
    const ref = try payload.Reference.forArtifact("model", artifact);
    try Store.prepare(&store, &.{.{ .reference = ref, .artifact = artifact }});
    try store.checkpoint();
    const found = try store.opened.locateHashed(&ref.digest, vector_block.keyHash(&ref.digest), std.math.maxInt(u64), 1);
    const block = found.vector.block;
    const bytes = @constCast(store.opened.blocks[block.reader_index].bytes());
    bytes[block.location.vector_offset] ^= 1;
    defer bytes[block.location.vector_offset] ^= 1;
    try store.inventoryRetainedPayloads();
    try std.testing.expectEqual(@as(u64, 1), store.stats.retained_payloads);
    try std.testing.expectError(error.VectorBlockPayloadChecksumMismatch, Store.resolve(&store, a, "model", ref));
}

test "background collection admission preserves debt and bounds audit deferral" {
    const a = std.testing.allocator;
    var memory = lsm.MemoryStorage.init(a);
    defer memory.deinit();
    var store = try Store.openWithPolicy(a, memory.storage(), "/gc-admission", false, .float32, .{});
    defer store.deinit();
    store.background_gc = true;
    store.debt_scheduling = false;
    store.garbage_max_age_ns = std.math.maxInt(u64);
    try std.testing.expect(store.backgroundCollectionAdmission() == .opportunistic);
    try std.testing.expect(store.background_admission_deferred_ns != null);
    store.obsolete_debt = 1;
    try std.testing.expect(store.backgroundCollectionAdmission() == .bounded);
    store.obsolete_debt = 0;
    store.garbage_deadline_seconds = 1;
    try std.testing.expect(store.backgroundCollectionAdmission() == .bounded);
    {
        const session = store.interface();
        session.retain();
        defer session.release();
        try std.testing.expect(store.backgroundCollectionAdmission() == .opportunistic);
        // A continuous stream of overlapping sessions must not starve GC.
        store.garbage_max_age_ns = 0;
        try std.testing.expect(store.backgroundCollectionAdmission() == .required);
        store.garbage_max_age_ns = std.math.maxInt(u64);
    }
    try std.testing.expect(store.backgroundCollectionAdmission() == .bounded);
    store.checkpoint_running = true;
    try std.testing.expect(store.backgroundCollectionAdmission() == .opportunistic);
    store.checkpoint_running = false;
    store.stats.unresolved_primary_commits = 1;
    try std.testing.expect(store.backgroundCollectionAdmission() == .opportunistic);
    store.stats.unresolved_primary_commits = 0;
    store.migration_retention.store(true, .release);
    try std.testing.expect(store.backgroundCollectionAdmission() == .opportunistic);
    store.migration_retention.store(false, .release);
    // Retry the same debt without restarting the fairness clock.
    const first = store.background_admission_deferred_ns.?;
    try std.testing.expect(store.backgroundCollectionAdmission() == .bounded);
    try std.testing.expectEqual(first, store.background_admission_deferred_ns.?);
    store.garbage_max_age_ns = 0;
    try std.testing.expect(store.backgroundCollectionAdmission() == .required);
    store.garbage_max_age_ns = std.math.maxInt(u64);
    try std.testing.expect(store.backgroundCollectionAdmission() == .bounded);
    store.garbage_deadline_seconds = null;
    store.garbage_max_age_ns = 0;
    try std.testing.expect(store.backgroundCollectionAdmission() == .required);
    store.debt_scheduling = true;
    store.last_mark_completed_ns = time.monotonicNs();
    try std.testing.expect(store.backgroundCollectionAdmission() == .idle);
    try std.testing.expect(store.background_admission_deferred_ns == null);
}

test "source vector payloads workerless checkpoint keeps a WAL extent available for seals" {
    const a = std.testing.allocator;
    var memory = lsm.MemoryStorage.init(a);
    defer memory.deinit();
    var store = try Store.openWithPolicy(a, memory.storage(), "/extent-pressure", false, .float32, .{});
    defer store.deinit();
    const slots = @import("antfly_vectorindex").vector_block_manifest.wal_extents.max_extents;
    for (0..slots) |i| {
        const artifact = try codec.encodeDenseEmbeddingAlloc(a, i + 1, &.{ 1, 2, 3 });
        defer a.free(artifact);
        const ref = try payload.Reference.forArtifact("model", artifact);
        try Store.prepare(&store, &.{.{ .reference = ref, .artifact = artifact }});
        try std.testing.expect(try store.opened.store.sealWal());
        if (i + 2 == slots) {
            try std.testing.expect(store.opened.store.wal_committed_bytes < store.wal_admission_bytes);
            try std.testing.expect(store.opened.store.shouldCheckpointWal());
            try std.testing.expect(store.walNeedsAdmissionCheckpoint());
        }
    }
    try std.testing.expectEqual(1, store.opened.store.manifest.?.sealed_wals.count);
    try std.testing.expectEqual(slots - 1, store.opened.store.checkpointedThrough());
}

test "source vector payloads background checkpoint starts below hard admission without published reads" {
    const a = std.testing.allocator;
    var memory = lsm.MemoryStorage.init(a);
    defer memory.deinit();
    var store = try Store.openWithPolicy(a, memory.storage(), "/soft-checkpoint", false, .float32, .{ .managed_checkpoint = true });
    defer store.deinit();
    try std.testing.expect(store.background_checkpoint);
    try std.testing.expect(!store.checkpointPending());
    const Wake = struct {
        source: *Store,
        calls: usize = 0,
        fn notify(ptr: *anyopaque) void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            std.debug.assert(self.source.mutex.tryLock());
            self.source.mutex.unlock();
            self.calls += 1;
        }
    };
    var wake = Wake{ .source = &store };
    store.checkpoint_wake = .{ .ptr = &wake, .notify = Wake.notify };
    const artifact = try codec.encodeDenseEmbeddingAlloc(a, 1, &.{ 1, 2, 3 });
    defer a.free(artifact);
    const ref = try payload.Reference.forArtifact("model", artifact);
    try Store.prepare(&store, &.{.{ .reference = ref, .artifact = artifact }});
    const wal_bytes = store.opened.store.wal_committed_bytes;
    store.wal_admission_bytes = wal_bytes * 2;
    try std.testing.expect(!store.checkpointPending());
    try store.checkpointMaintenance();
    try std.testing.expect(store.opened.store.wal_has_mutations);
    try std.testing.expectEqual(@as(usize, 0), wake.calls);
    const next = try payload.Reference.forArtifact("another-model", artifact);
    try Store.prepare(&store, &.{.{ .reference = next, .artifact = artifact }});
    try std.testing.expect(store.checkpointPending());
    try std.testing.expect(!store.walNeedsAdmissionCheckpoint());
    try std.testing.expectEqual(@as(usize, 1), wake.calls);
    try Store.prepare(&store, &.{.{ .reference = next, .artifact = artifact }});
    try std.testing.expectEqual(@as(usize, 1), wake.calls);
    try store.checkpointMaintenance();
    try std.testing.expect(!store.opened.store.wal_has_mutations);
    const resolved = try Store.resolve(&store, a, "model", ref);
    defer a.free(resolved);
    try std.testing.expectEqualSlices(u8, artifact, resolved);
}

test "source vector payloads reopen validates metadata and defers payload CRC to reads" {
    const a = std.testing.allocator;
    var memory = lsm.MemoryStorage.init(a);
    defer memory.deinit();
    const artifact = try codec.encodeDenseEmbeddingAlloc(a, 1, &.{ 1, 2, 3 });
    defer a.free(artifact);
    const ref = try payload.Reference.forArtifact("model", artifact);
    {
        var store = try Store.open(a, memory.storage(), "/lazy-crc-reopen", false);
        defer store.deinit();
        try Store.prepare(&store, &.{.{ .reference = ref, .artifact = artifact }});
        try store.checkpoint();
        const found = try store.opened.locateHashed(&ref.digest, vector_block.keyHash(&ref.digest), std.math.maxInt(u64), 1);
        const block = found.vector.block;
        const corrupt = try a.dupe(u8, store.opened.blocks[block.reader_index].bytes());
        defer a.free(corrupt);
        corrupt[block.location.vector_offset] ^= 1;
        const path = try std.fmt.allocPrint(a, "/lazy-crc-reopen/block-{d}-{d}.afvb", .{ block.reader_generation, block.reader_shard_id });
        defer a.free(path);
        try memory.storage().writeFileAbsolute(path, corrupt);
    }
    var reopened = try Store.open(a, memory.storage(), "/lazy-crc-reopen", true);
    defer reopened.deinit();
    try std.testing.expectEqual(@as(u64, 1), reopened.stats.retained_payloads);
    try std.testing.expectError(error.VectorBlockPayloadChecksumMismatch, Store.resolve(&reopened, a, "model", ref));
}

test "source vector payloads GC scan preserves snapshots without admitting primary blocks" {
    const a = std.testing.allocator;
    const backend_mod = @import("lsm_backend.zig");
    const docs = @import("docstore.zig");
    const keys = @import("internal_keys.zig");
    var primary_memory = lsm.MemoryStorage.init(a);
    defer primary_memory.deinit();
    var source_memory = lsm.MemoryStorage.init(a);
    defer source_memory.deinit();
    var cache = backend_mod.Cache.init(a, 16 * 1024 * 1024);
    defer cache.deinit();
    var backend = try backend_mod.Backend.open(a, "/gc-transient-primary", .{
        .storage = primary_memory.storage(),
        .cache = &cache,
        .flush_threshold = 1024,
    });
    defer backend.close();
    var raw = try backend.runtimeStore(a, .{ .name = "docs" });
    defer raw.deinit();
    var source = try Store.open(a, source_memory.storage(), "/gc-transient-source", false);
    defer source.deinit();
    var store = try docs.DocStore.openRuntime(a, &raw);
    defer store.close();
    store.payload_store = source.interface();
    const key = try keys.embeddingArtifactKeyForDocumentAlloc(a, "doc", "model");
    defer a.free(key);
    const artifact = try codec.encodeDenseEmbeddingAlloc(a, 1, &.{ 1, 2, 3 });
    defer a.free(artifact);
    const ref = try payload.Reference.forArtifact(key, artifact);
    try store.put(key, artifact);
    {
        var txn = try raw.beginWrite();
        errdefer txn.abort();
        for (0..96) |i| {
            var buf: [32]u8 = undefined;
            try txn.put(try std.fmt.bufPrint(&buf, "scalar-{d:0>8}", .{i}), z17RepeatString("x", 1024));
        }
        try txn.commit();
    }
    try backend.sync(true);
    try source.checkpoint();
    try std.testing.expect(!try source.startMarkingLocked(&raw));
    // A delete after capture must not erase the old mark's ownership.
    try store.delete(key);
    const before = cache.snapshotStats();
    var progress: Store.ScanProgress = .{};
    try Store.scanMarking(source.marking.?, time.monotonicNs(), 0, std.math.maxInt(usize), true, &progress);
    try std.testing.expect(source.marking.?.verification_done);
    try std.testing.expectEqual(@as(u64, 12), source.marking.?.verified_bytes);
    const after = cache.snapshotStats();
    try std.testing.expectEqual(before.run_table_block.inserts + before.run_table_physical_block.inserts, after.run_table_block.inserts + after.run_table_physical_block.inserts);
    try std.testing.expect(after.run_table_block.transient_serves + after.run_table_physical_block.transient_serves >
        before.run_table_block.transient_serves + before.run_table_physical_block.transient_serves);
    try std.testing.expect(try source.finishMarkingLocked(std.math.maxInt(u64)));
    try Store.verifyLiveLocation(&source.opened, ref.digest, 3);
    try std.testing.expect(try source.collectStep(&raw, std.math.maxInt(u64)));
    try std.testing.expectEqual(@as(u64, 0), source.stats.retained_payloads);
}

test "source vector payloads durable retries and GC liveness defer checksums but reads and copies reject corruption" {
    const a = std.testing.allocator;
    const mem = @import("mem_backend.zig");
    const docs = @import("docstore.zig");
    const keys = @import("internal_keys.zig");
    for ([_]vector_block.Encoding{ .float32, .float16 }) |encoding| {
        var memory = lsm.MemoryStorage.init(a);
        defer memory.deinit();
        var backend = mem.Backend.init(a, .{});
        defer backend.close();
        var raw = try backend.runtimeStore(a, .{ .name = "docs" });
        defer raw.deinit();
        var source = try Store.openWithEncoding(a, memory.storage(), "/gc-lazy-crc", false, encoding);
        defer source.deinit();
        var store = try docs.DocStore.openRuntime(a, &raw);
        defer store.close();
        store.payload_store = source.interface();
        const key = try keys.embeddingArtifactKeyForDocumentAlloc(a, "doc", "model");
        defer a.free(key);
        const artifact = try codec.encodeDenseEmbeddingAlloc(a, 1, &.{ 1.1234567, -2.345678, 3.456789 });
        defer a.free(artifact);
        const ref = try payload.Reference.forArtifact(key, artifact);
        try store.put(key, artifact);
        try source.checkpoint();
        const found = try source.opened.locateHashed(&ref.digest, vector_block.keyHash(&ref.digest), std.math.maxInt(u64), 1);
        const block = found.vector.block;
        const bytes = @constCast(source.opened.blocks[block.reader_index].bytes());
        const offset = if (encoding == .float32) block.location.vector_offset else block.location.residual_offset;
        const expected_error = if (encoding == .float32) error.VectorBlockPayloadChecksumMismatch else error.VectorBlockResidualChecksumMismatch;
        bytes[offset] ^= 1;
        defer bytes[offset] ^= 1;
        const generation = source.currentGeneration();
        const before_wal = source.opened.store.wal_committed_bytes;
        const before_prepared = source.stats.prepared_payloads;
        for ([_]bool{ false, true }) |group_commit| {
            source.group_commit = group_commit;
            // A durable retry does not consume/republish the damaged bytes.
            // Keep integrity validation on reads and copy plans below.
            try Store.prepare(&source, &.{.{ .reference = ref, .artifact = artifact }});
            var wrong = ref;
            wrong.dims += 1;
            try std.testing.expectError(error.VectorReferenceIdentityMismatch, Store.prepare(&source, &.{.{ .reference = wrong, .artifact = artifact }}));
        }
        try std.testing.expectEqual(before_wal, source.opened.store.wal_committed_bytes);
        try std.testing.expectEqual(before_prepared, source.stats.prepared_payloads);
        try std.testing.expect(try source.collectStep(&raw, std.math.maxInt(u64)));
        try std.testing.expectEqual(generation, source.currentGeneration());
        try std.testing.expectEqual(@as(u64, 1), source.stats.retained_payloads);
        try std.testing.expectError(expected_error, Store.resolve(&source, a, key, ref));
        // An orphan forces a copy plan. GC may skip checksums only when it
        // retains existing immutable files; it must not republish corrupt data.
        const orphan = try payload.Reference.forArtifact("orphan", artifact);
        try Store.prepare(&source, &.{.{ .reference = orphan, .artifact = artifact }});
        try std.testing.expectError(expected_error, source.collectStep(&raw, std.math.maxInt(u64)));
        try std.testing.expect(!source.poisoned);
    }
}

test "source vector payloads GC identity validation rejects missing tombstone dimensions and reference chains" {
    const a = std.testing.allocator;
    var memory = lsm.MemoryStorage.init(a);
    defer memory.deinit();
    var writer = try native.Store.open(a, memory.storage(), "/gc-identities");
    defer writer.deinit();
    try writer.publishEmptyBase(1, 0, .{ .shard_count = 16, .encoding = .float32 });
    const digest = @as([32]u8, @splat(1));
    const missing = @as([32]u8, @splat(2));
    try writer.appendBatch(1, &.{.{ .kind = .upsert, .key = &digest, .source_sequence = 1, .revision = 1, .vector = &.{ 1, 2, 3 } }}, 1, .{});
    var old = try native.Store.openReadOnlyWithBlocks(a, memory.storage(), "/gc-identities");
    defer old.deinit();
    try Store.verifyLiveLocation(&old, digest, 3);
    try std.testing.expectError(error.MissingCommittedVectorPayload, Store.verifyLiveLocation(&old, missing, 3));
    try std.testing.expectError(error.MissingCommittedVectorPayload, Store.verifyLiveLocation(&old, digest, 2));
    try writer.appendBatch(2, &.{.{ .kind = .tombstone, .key = &digest, .source_sequence = 2, .revision = 1 }}, 2, .{});
    var deleted = try native.Store.openReadOnlyWithBlocks(a, memory.storage(), "/gc-identities");
    defer deleted.deinit();
    try std.testing.expectError(error.MissingCommittedVectorPayload, Store.verifyLiveLocation(&deleted, digest, 3));
    try Store.verifyLiveLocation(&old, digest, 3);
    try writer.appendBatch(3, &.{.{ .kind = .upsert, .key = &digest, .source_sequence = 3, .revision = 2, .vector = &.{ 4, 5, 6 } }}, 3, .{});
    var replaced = try native.Store.openReadOnlyWithBlocks(a, memory.storage(), "/gc-identities");
    defer replaced.deinit();
    try std.testing.expectError(error.VectorBlockRevisionMismatch, Store.verifyLiveLocation(&replaced, digest, 3));
    try writer.appendBatch(4, &.{.{ .kind = .upsert, .key = &missing, .source_sequence = 4, .revision = 1, .reference = .{ .digest = digest, .dims = 3 } }}, 4, .{});
    var chained = try native.Store.openReadOnlyWithBlocks(a, memory.storage(), "/gc-identities");
    defer chained.deinit();
    try std.testing.expectError(error.InvalidVectorReference, Store.verifyLiveLocation(&chained, missing, 3));
}

test "source vector payloads background verification defers small copies but explicit collection reclaims" {
    const a = std.testing.allocator;
    const docs = @import("docstore.zig");
    const backend_mod = @import("lsm_backend.zig");
    const keys = @import("internal_keys.zig");
    var memory = lsm.MemoryStorage.init(a);
    defer memory.deinit();
    var backend = try backend_mod.Backend.open(a, "/copy-policy-primary", .{ .storage = memory.storage() });
    defer backend.close();
    var raw = try backend.runtimeStore(a, .{ .name = "docs" });
    defer raw.deinit();
    var source = try Store.open(a, memory.storage(), "/copy-policy-source", false);
    defer source.deinit();
    source.cost_based_gc = true;
    var store = try docs.DocStore.openRuntime(a, &raw);
    defer store.close();
    store.payload_store = source.interface();
    const key = try keys.embeddingArtifactKeyForDocumentAlloc(a, "doc", "model");
    defer a.free(key);
    const first = try codec.encodeDenseEmbeddingAlloc(a, 1, &.{ 1, 2, 3 });
    defer a.free(first);
    const second = try codec.encodeDenseEmbeddingAlloc(a, 2, &.{ 4, 5, 6 });
    defer a.free(second);
    try store.put(key, first);
    try store.put(key, second);
    while (!try source.collectBackgroundStepDeferredMark(&raw, std.math.maxInt(u64))) {}
    try std.testing.expectEqual(@as(u64, 2), source.stats.retained_payloads);
    try std.testing.expectEqual(@as(u64, 12), source.stats.collection_deferred_obsolete_bytes);
    try std.testing.expectEqual(@as(u64, 0), source.stats.collection_bytes_written);
    const deadline = source.garbage_deadline_seconds.?;
    try std.testing.expect(deadline > time.realtimeNs() / std.time.ns_per_s);
    source.garbage_deadline_seconds = null;
    try source.loadGarbageDeadline();
    try std.testing.expectEqual(deadline, source.garbage_deadline_seconds.?);
    const since = source.garbage_since_ns;
    try std.testing.expect(source.shouldDeferCopy(since + 1, 12, 12));
    try std.testing.expect(!source.shouldDeferCopy(since + source.garbage_max_age_ns, 12, 12));
    source.capacity_observation = .{ .available_bytes = 1, .observed_at_ns = since };
    try std.testing.expect(!source.shouldDeferCopy(since + 1, 12, 12));
    try std.testing.expect(source.shouldDeferCopy(since + 6 * std.time.ns_per_s, 12, 12));
    while (!try source.collectStep(&raw, std.math.maxInt(u64))) {}
    try std.testing.expectEqual(@as(u64, 1), source.stats.retained_payloads);
    try std.testing.expectEqual(@as(u64, 0), source.stats.collection_deferred_obsolete_bytes);

    // Explicit collection must also override a background scan already in
    // progress, without changing the policy read by its unlocked scanner.
    try store.put(key, first);
    source.mark_outside_lock = true;
    source.mark_step_rows = 1;
    try std.testing.expect(!try source.collectBackgroundStepDeferredMark(&raw, 1));
    try std.testing.expect(source.marking != null);
    try std.testing.expect(source.marking.?.cost_policy);
    const deferrals = source.stats.collection_copy_deferrals;
    var steps: usize = 0;
    while (!try source.collectStep(&raw, 1)) : (steps += 1) {
        try std.testing.expect(steps < 100);
    }
    try std.testing.expectEqual(@as(u64, 1), source.stats.retained_payloads);
    try std.testing.expectEqual(deferrals, source.stats.collection_copy_deferrals);
}

test "source vector payloads background receipt is bounded retention and never an explicit deletion proof" {
    const a = std.testing.allocator;
    const docs = @import("docstore.zig");
    const mem = @import("mem_backend.zig");
    const keys = @import("internal_keys.zig");
    var memory = lsm.MemoryStorage.init(a);
    defer memory.deinit();
    var backend = mem.Backend.init(a, .{});
    defer backend.close();
    var raw = try backend.runtimeStore(a, .{ .name = "docs" });
    defer raw.deinit();
    var source = try Store.open(a, memory.storage(), "/hint-source", false);
    defer source.deinit();
    source.checkpoint_receipts = true;
    source.ann_reference_root = try a.dupe(u8, "/hint-ann");
    var store = try docs.DocStore.openRuntime(a, &raw);
    defer store.close();
    store.payload_store = source.interface();
    const key = try keys.embeddingArtifactKeyForDocumentAlloc(a, "doc", "model");
    defer a.free(key);
    const first = try codec.encodeDenseEmbeddingAlloc(a, 1, &.{ 1, 2, 3 });
    defer a.free(first);
    const second = try codec.encodeDenseEmbeddingAlloc(a, 2, &.{ 4, 5, 6 });
    defer a.free(second);
    try store.put(key, first);
    const ref = try payload.Reference.forArtifact(key, first);
    var ann = try native.Store.open(a, memory.storage(), "/hint-ann");
    defer ann.deinit();
    try ann.publishEmptyBase(1, 0, .{ .shard_count = 1, .encoding = .artifact_reference });
    try ann.appendBatch(1, &.{.{ .kind = .upsert, .key = key, .source_sequence = 1, .revision = 1, .reference = .{ .digest = ref.digest, .dims = 3 } }}, 1, .{});
    try store.put(key, second);
    while (!try source.collectBackgroundStepDeferredMark(&raw, std.math.maxInt(u64))) {}
    try std.testing.expectEqual(@as(u64, 2), source.stats.retained_payloads);
    const completed = source.last_mark_completed_ns;
    try ann.appendBatch(2, &.{.{ .kind = .tombstone, .key = key, .source_sequence = 2, .revision = 2 }}, 2, .{});
    try std.testing.expect(try source.collectBackgroundStepDeferredMark(&raw, std.math.maxInt(u64)));
    try std.testing.expectEqual(@as(u64, 1), source.stats.checkpoint_receipt_hits);
    try std.testing.expect(source.next_authority_check_ns > completed);
    try std.testing.expectEqual(completed, source.last_mark_completed_ns);
    // An explicit operation cannot use the background lease to hide garbage.
    while (!try source.collectStep(&raw, std.math.maxInt(u64))) {}
    try std.testing.expectEqual(@as(u64, 1), source.stats.retained_payloads);
    // Reopen may restore physical counts, but must establish liveness again.
    var reopened = try Store.open(a, memory.storage(), "/hint-source", false);
    defer reopened.deinit();
    reopened.checkpoint_receipts = true;
    try std.testing.expect(try reopened.loadCheckpointReceipt());
    try std.testing.expectEqual(@as(u64, 0), reopened.last_mark_completed_ns);
}

test "source vector payloads detached collection fences ambiguous CURRENT and recovers" {
    @import("antfly_test_error_logs").expectErrorLogs(1);
    var allocator_state: @import("test_allocator.zig").TestAllocator = .{};
    defer allocator_state.deinit();
    const alloc = allocator_state.allocator();
    const docs = @import("docstore.zig");
    const mem = @import("mem_backend.zig");
    const keys = @import("internal_keys.zig");
    var memory = lsm.MemoryStorage.init(alloc);
    defer memory.deinit();
    var backend = mem.Backend.init(alloc, .{});
    defer backend.close();
    var raw = try backend.runtimeStore(alloc, .{ .name = "docs" });
    defer raw.deinit();
    var source = try Store.open(alloc, memory.storage(), "/ambiguous-collection", false);
    defer source.deinit();
    source.detached_collection = true;
    source.append_only = false;
    source.selective_gc = false;
    var store = try docs.DocStore.openRuntime(alloc, &raw);
    defer store.close();
    store.payload_store = source.interface();
    const key = try keys.embeddingArtifactKeyForDocumentAlloc(alloc, "doc", "model");
    defer alloc.free(key);
    const first = try codec.encodeDenseEmbeddingAlloc(alloc, 1, &.{ 1, 2, 3 });
    defer alloc.free(first);
    const second = try codec.encodeDenseEmbeddingAlloc(alloc, 2, &.{ 4, 5, 6 });
    defer alloc.free(second);
    try store.put(key, first);
    try store.put(key, second);
    try std.testing.expect(!try source.collectStep(&raw, 1));
    try store.put(key, first);
    generation_publication.injectPostPublishFailuresForTest(2);
    defer generation_publication.injectPostPublishFailuresForTest(0);
    const outcome = blk: {
        for (0..1024) |_| {
            _ = source.collectStep(&raw, std.math.maxInt(u64)) catch |err| break :blk err;
        }
        break :blk error.ExpectedPublicationFailure;
    };
    try std.testing.expectEqual(error.GenerationPublicationDurabilityUncertain, outcome);
    try std.testing.expect(source.poisoned);
    try std.testing.expectError(error.VectorPayloadStorePoisoned, store.get(alloc, key));
    var reopened = try Store.open(alloc, memory.storage(), "/ambiguous-collection", false);
    defer reopened.deinit();
    try std.testing.expect(try reopened.collectStep(&raw, std.math.maxInt(u64)));
    const ref = try payload.Reference.forArtifact(key, first);
    const value = try Store.resolve(&reopened, alloc, key, ref);
    defer alloc.free(value);
    try std.testing.expectEqualSlices(u8, first, value);
}

test "source vector payloads detached readback failure retains authority and retries with a concurrent preparation" {
    try testCollectionReadbackFailure(true);
    try testCollectionReadbackFailure(false);
}

fn testCollectionReadbackFailure(detached: bool) !void {
    const a = std.testing.allocator;
    const docs = @import("docstore.zig");
    const backend_mod = @import("lsm_backend.zig");
    const keys = @import("internal_keys.zig");
    var memory = lsm.MemoryStorage.init(a);
    defer memory.deinit();
    var backend = try backend_mod.Backend.open(a, "/copy-policy-primary", .{ .storage = memory.storage() });
    defer backend.close();
    var raw = try backend.runtimeStore(a, .{ .name = "docs" });
    defer raw.deinit();
    var source = try Store.open(a, memory.storage(), "/copy-policy-source", false);
    defer source.deinit();
    if (!detached) source.enableBackgroundCollection();
    source.detached_collection = detached;
    source.segment_sizing = .{ .target_bytes = 1024 * 1024, .min_shards = 1, .max_shards = 1 };
    var store = try docs.DocStore.openRuntime(a, &raw);
    defer store.close();
    store.payload_store = source.interface();
    const key = try keys.embeddingArtifactKeyForDocumentAlloc(a, "doc", "model");
    defer a.free(key);
    const first = try codec.encodeDenseEmbeddingAlloc(a, 1, &.{ 1, 2, 3 });
    defer a.free(first);
    const second = try codec.encodeDenseEmbeddingAlloc(a, 2, &.{ 4, 5, 6 });
    defer a.free(second);
    try store.put(key, first);
    try store.put(key, second);

    source.collection_reader_test_hook = struct {
        fn corrupt(owner: *Store) !void {
            try std.testing.expect(owner.mutex.tryLock());
            owner.mutex.unlock();
            const input = &owner.collection.?.input.store;
            const receipt = owner.collection.?.sealed.?.receipt;
            const path = try std.fmt.allocPrint(owner.alloc, "{s}/block-{d}-{d}.afvb", .{ input.root_dir, receipt.generation, receipt.shard_id });
            defer owner.alloc.free(path);
            const bytes = try input.storage.readFileAlloc(owner.alloc, path, @intCast(receipt.bytes));
            defer owner.alloc.free(bytes);
            const reader = try vector_block.Reader.init(bytes);
            bytes[(try reader.locationAt(0)).vector.vector_offset] ^= 1;
            try input.storage.writeFileAbsolute(path, bytes);
        }
    }.corrupt;
    const outcome = blk: {
        for (0..1024) |_| {
            _ = source.collectStep(&raw, 1) catch |err| break :blk err;
        }
        break :blk error.ExpectedReaderFailure;
    };
    try std.testing.expectEqual(error.VectorBlockDescriptorMismatch, outcome);
    try std.testing.expectError(error.VectorBlockDescriptorMismatch, source.collectStepDeferredMark(&raw, 1));
    try std.testing.expect(source.collection == null);
    try std.testing.expect(!source.poisoned);
    const current = try store.get(a, key);
    defer a.free(current);
    try std.testing.expectEqualSlices(u8, second, current);
    source.collection_reader_test_hook = struct {
        fn prepare(owner: *Store) !void {
            owner.lock();
            const discarded = owner.discardCollectionForPressureLocked();
            owner.mutex.unlock();
            try std.testing.expect(!discarded);
            owner.collection_reader_test_hook = null;
            const artifact = try codec.encodeDenseEmbeddingAlloc(owner.alloc, 3, &.{ 7, 8, 9 });
            defer owner.alloc.free(artifact);
            const ref = try payload.Reference.forArtifact("orphan", artifact);
            // The real preparation path acquires the source mutex and appends
            // durably while immutable readers are being prepared outside it.
            try Store.prepare(owner, &.{.{ .reference = ref, .artifact = artifact }});
        }
    }.prepare;
    while (!try source.collectStep(&raw, 1)) {}
    try source.advanceCollectionReaders();
    try std.testing.expectEqual(@as(u64, 2), source.stats.retained_payloads);
    while (!try source.collectStep(&raw, 1)) {}
    try source.advanceCollectionReaders();
    try std.testing.expectEqual(@as(u64, 1), source.stats.retained_payloads);
}

fn z17RepeatString(comptime bytes: []const u8, comptime repetitions: usize) *const [bytes.len * repetitions:0]u8 {
    const result = comptime blk: {
        @setEvalBranchQuota(@intCast(@min(std.math.maxInt(u32), 100000 +| (repetitions *| 16))));
        var repeated: [bytes.len * repetitions:0]u8 = undefined;
        for (0..repetitions) |i| @memcpy(repeated[i * bytes.len ..][0..bytes.len], bytes);
        repeated[bytes.len * repetitions] = 0;
        break :blk repeated;
    };
    return &result;
}

fn preparationMetadataFailures(alloc: Allocator) !void {
    var buffer_storage: [2048]u8 align(@alignOf(std.c.max_align_t)) = undefined;
    var buffer: std.heap.BufferFirstAllocator = .init(&buffer_storage, alloc);
    var metadata: PreparationMetadata = .{ .alloc = buffer.allocator() };
    defer metadata.deinit();
    for (0..128) |i| {
        var digest: payload.Digest = @splat(0);
        std.mem.writeInt(u64, digest[0..8], i, .little);
        try std.testing.expect(try metadata.append(digest, .{ .kind = .upsert, .key = "key", .source_sequence = 1, .revision = 1 }));
        try std.testing.expect(!try metadata.append(digest, .{ .kind = .upsert, .key = "duplicate", .source_sequence = 2, .revision = 2 }));
    }
    try std.testing.expectEqual(@as(usize, 128), metadata.records.items.len);
}

test "source vector payloads preparation metadata grows only with eligible unique records" {
    var failing = std.testing.FailingAllocator.init(std.testing.allocator, .{ .fail_index = 0 });
    var buffer_storage: [2048]u8 align(@alignOf(std.c.max_align_t)) = undefined;
    var buffer: std.heap.BufferFirstAllocator = .init(&buffer_storage, failing.allocator());
    var metadata: PreparationMetadata = .{ .alloc = buffer.allocator() };
    defer metadata.deinit();
    try std.testing.expect(try metadata.append(@splat(0), .{ .kind = .upsert, .key = "one", .source_sequence = 1, .revision = 1 }));
    try std.testing.expectEqual(@as(usize, 1), metadata.records.items.len);
    try std.testing.expectEqual(@as(usize, 0), failing.alloc_index);
    try std.testing.checkAllAllocationFailures(std.testing.allocator, preparationMetadataFailures, .{});
}

test "source vector payloads mixed retry appends only missing records and deduplicates grouped requests" {
    const alloc = std.testing.allocator;
    var memory = lsm.MemoryStorage.init(alloc);
    defer memory.deinit();
    var store = try Store.open(alloc, memory.storage(), "/mixed-preparation", false);
    defer store.deinit();
    const artifact = try codec.encodeDenseEmbeddingAlloc(alloc, 17, &.{ 0.5, 0.25 });
    defer alloc.free(artifact);
    var prepared: [130]payload.Prepared = undefined;
    for (prepared[0..129], 0..) |*item, i| {
        var name: [32]u8 = undefined;
        const key = try @import("internal_keys.zig").embeddingArtifactKeyForDocumentAlloc(alloc, try std.fmt.bufPrint(&name, "document-{d}", .{i}), "model");
        defer alloc.free(key);
        item.* = .{ .reference = try payload.Reference.forArtifact(key, artifact), .artifact = artifact };
    }
    try store.prepareBatch(prepared[1..129]);
    const previous = store.stats.prepared_payloads;
    prepared[129] = prepared[0];
    try store.prepareBatch(&prepared);
    try std.testing.expectEqual(previous + 1, store.stats.prepared_payloads);
    try store.prepareBatch(&prepared);
    try std.testing.expectEqual(previous + 1, store.stats.prepared_payloads);
    for (&prepared) |item| {
        const found = try store.opened.get(&item.reference.digest, std.math.maxInt(u64), null);
        try std.testing.expect(found == .vector);
        try std.testing.expectEqual(@as(u32, 2), found.vector.dims);
    }
}

test "source vector payloads duplicate metadata at its load limit does not grow" {
    var failing = std.testing.FailingAllocator.init(std.testing.allocator, .{});
    var metadata: PreparationMetadata = .{ .alloc = failing.allocator() };
    defer metadata.deinit();
    try metadata.seen.ensureTotalCapacity(metadata.alloc, 1);
    const capacity = metadata.seen.capacity();
    const limit = @as(usize, capacity) * std.hash_map.default_max_load_percentage / 100;
    var first: payload.Digest = @splat(0);
    for (0..limit) |i| {
        var digest: payload.Digest = @splat(0);
        std.mem.writeInt(u64, digest[0..8], i, .little);
        if (i == 0) first = digest;
        try std.testing.expect(try metadata.claim(digest));
    }
    const allocations = failing.alloc_index;
    for (0..256) |_| try std.testing.expect(!try metadata.claim(first));
    try std.testing.expectEqual(capacity, metadata.seen.capacity());
    try std.testing.expectEqual(allocations, failing.alloc_index);
}

test "source vector payloads durable retries bypass write scratch under admission pressure" {
    const alloc = std.testing.allocator;
    var memory = lsm.MemoryStorage.init(alloc);
    defer memory.deinit();
    var budgets = resources.Options.defaultBudgets();
    const limit = 16 * 1024 * 1024;
    budgets[@backingInt(resources.Slice.dense_source_payload_state)] = .{ .hard_limit_bytes = limit };
    var manager = resources.ResourceManager.init(.{ .budgets = budgets });
    defer manager.deinit(alloc);
    var source = try Store.openManaged(alloc, &manager, memory.storage(), "/retry-admission", false);
    defer source.deinit();
    const artifact = try codec.encodeDenseEmbeddingAlloc(alloc, 1, &.{ 1, 2, 3 });
    defer alloc.free(artifact);
    const ref = try payload.Reference.forArtifact("doc", artifact);
    try Store.prepare(&source, &.{.{ .reference = ref, .artifact = artifact }});
    _ = source.budget.?.releaseUnusedCredit();
    const used = manager.sliceStats(.dense_source_payload_state).used_bytes;
    var held = try manager.reserve(.dense_source_payload_state, limit - used - 64 * 1024);
    defer held.release();
    const before_wal = source.opened.store.wal_committed_bytes;
    const prepared = @as([256]payload.Prepared, @splat(.{ .reference = ref, .artifact = artifact }));
    for ([_]bool{ false, true }) |group_commit| {
        source.group_commit = group_commit;
        try Store.prepare(&source, &prepared);
        try std.testing.expectEqual(before_wal, source.opened.store.wal_committed_bytes);
    }
    // A real write still requires admission and must fail before durability,
    // preserving the already-committed payload and WAL on rejection.
    const fresh = try payload.Reference.forArtifact("fresh", artifact);
    try std.testing.expectError(error.ResourceBudgetExceeded, Store.prepare(&source, &.{.{ .reference = fresh, .artifact = artifact }}));
    try std.testing.expectEqual(before_wal, source.opened.store.wal_committed_bytes);
    try std.testing.expect(!source.poisoned);
    const resolved = try Store.resolve(&source, alloc, "doc", ref);
    defer alloc.free(resolved);
    try std.testing.expectEqualSlices(u8, artifact, resolved);
}

test "source vector payloads duplicate fresh writes reserve only unique publication scratch" {
    const alloc = std.testing.allocator;
    var memory = lsm.MemoryStorage.init(alloc);
    defer memory.deinit();
    var budgets = resources.Options.defaultBudgets();
    const limit = 16 * 1024 * 1024;
    budgets[@backingInt(resources.Slice.dense_source_payload_state)] = .{ .hard_limit_bytes = limit };
    var manager = resources.ResourceManager.init(.{ .budgets = budgets });
    defer manager.deinit(alloc);
    var source = try Store.openManaged(alloc, &manager, memory.storage(), "/unique-admission", false);
    defer source.deinit();
    source.group_commit = false;
    _ = source.budget.?.releaseUnusedCredit();
    const used = manager.sliceStats(.dense_source_payload_state).used_bytes;
    var held = try manager.reserve(.dense_source_payload_state, limit - used - 3 * 1024 * 1024);
    defer held.release();
    const vector = @as([128]f32, @splat(1));
    const artifact = try codec.encodeDenseEmbeddingAlloc(alloc, 1, &vector);
    defer alloc.free(artifact);
    const ref = try payload.Reference.forArtifact("doc", artifact);
    const prepared = @as([1024]payload.Prepared, @splat(.{ .reference = ref, .artifact = artifact }));
    try Store.prepare(&source, &prepared);
    try std.testing.expectEqual(@as(u64, 1), source.stats.prepared_payloads);
    const resolved = try Store.resolve(&source, alloc, "doc", ref);
    defer alloc.free(resolved);
    try std.testing.expectEqualSlices(u8, artifact, resolved);
}

test "source vector payloads preparation rechecks eligibility after unlocked checkpoint overlap" {
    const alloc = std.testing.allocator;
    var memory = lsm.MemoryStorage.init(alloc);
    defer memory.deinit();
    var source = try Store.open(alloc, memory.storage(), "/eligibility-overlap", false);
    defer source.deinit();
    source.group_commit = false;
    source.unlocked_checkpoint = true;
    const artifact = try codec.encodeDenseEmbeddingAlloc(alloc, 1, &.{ 1, 2, 3 });
    defer alloc.free(artifact);
    const initial = try payload.Reference.forArtifact("initial", artifact);
    const next = try payload.Reference.forArtifact("next", artifact);
    try Store.prepare(&source, &.{.{ .reference = initial, .artifact = artifact }});
    const Hook = struct {
        var item: payload.Prepared = undefined;
        var called: bool = false;
        fn run(store: *Store, phase: Store.CheckpointPhase) !void {
            if (phase != .stage or called) return;
            called = true;
            // The checkpoint has released SourceLock. Model an overlapping
            // writer committing the same digest selected by the outer writer.
            try store.prepareBatch(&.{item});
        }
    };
    Hook.item = .{ .reference = next, .artifact = artifact };
    Hook.called = false;
    source.checkpoint_test_hook = Hook.run;
    defer source.checkpoint_test_hook = null;
    source.wal_admission_bytes = 1;
    try Store.prepare(&source, &.{Hook.item});
    try std.testing.expect(Hook.called);
    try std.testing.expectEqual(@as(u64, 2), source.stats.prepared_payloads);
    try std.testing.expectEqual(@as(u64, 2), source.stats.retained_payloads);
    const resolved = try Store.resolve(&source, alloc, "next", next);
    defer alloc.free(resolved);
    try std.testing.expectEqualSlices(u8, artifact, resolved);
}

fn testPreparationMetadataPressure(mode: enum { reclaimable, protected, backing }) !void {
    const alloc = std.testing.allocator;
    var memory = lsm.MemoryStorage.init(alloc);
    defer memory.deinit();
    var budgets = resources.Options.defaultBudgets();
    const limit = 16 * 1024 * 1024;
    budgets[@backingInt(resources.Slice.dense_source_payload_state)] = .{ .hard_limit_bytes = limit };
    var manager = resources.ResourceManager.init(.{ .budgets = budgets });
    defer manager.deinit(alloc);
    var source = try Store.openManaged(alloc, &manager, memory.storage(), "/review-collection", false);
    defer source.deinit();
    source.group_commit = false;
    const collection = try source.alloc.create(Store.Collection);
    collection.* = .{
        .input = try source.opened.clone(source.alloc),
        .live = LiveSet.init(source.alloc),
        .tail = .init(source.alloc),
        .items = try source.alloc.alloc(Store.CollectionItem, 0),
        .shards = 16,
        .generation = source.currentGeneration() + 1,
        .boundary = source.opened.store.walPrefixBoundary(),
        .total_live_bytes = 0,
        .marked_live_bytes = 0,
        .primary_epoch = 0,
        .ann = @as([32]u8, @splat(0)),
    };
    source.collection = collection;
    try collection.scratch.ensureTotalCapacity(source.alloc, 1024 * 1024);
    const artifact = try codec.encodeDenseEmbeddingAlloc(alloc, 1, &.{ 1, 2, 3 });
    defer alloc.free(artifact);
    var prepared: [128]payload.Prepared = undefined;
    for (&prepared, 0..) |*item, i| {
        var identity: [8]u8 = undefined;
        std.mem.writeInt(u64, &identity, i, .little);
        item.* = .{ .reference = try payload.Reference.forArtifact(&identity, artifact), .artifact = artifact };
    }
    _ = source.budget.?.releaseUnusedCredit();
    const used = manager.sliceStats(.dense_source_payload_state).used_bytes;
    var held: ?resources.Reservation = if (mode == .backing) null else try manager.reserve(.dense_source_payload_state, limit - used);
    defer if (held) |*reservation| reservation.release();
    if (mode == .protected) {
        collection.validation_running = true;
        defer collection.validation_running = false;
        try std.testing.expectError(error.ResourceBudgetExceeded, Store.prepare(&source, &prepared));
        try std.testing.expect(source.collection == collection);
        try std.testing.expectEqual(@as(u64, 0), source.stats.prepared_payloads);
    } else if (mode == .backing) {
        var failing = std.testing.FailingAllocator.init(alloc, .{ .fail_index = 0 });
        const original = source.budget.?.backing;
        source.budget.?.backing = failing.allocator();
        defer source.budget.?.backing = original;
        try std.testing.expectError(error.OutOfMemory, Store.prepare(&source, &prepared));
        try std.testing.expect(source.collection == collection);
        try std.testing.expectEqual(@as(u64, 0), source.stats.prepared_payloads);
    } else {
        try Store.prepare(&source, &prepared);
        try std.testing.expect(source.collection == null);
        try std.testing.expectEqual(@as(u64, 128), source.stats.prepared_payloads);
    }
}

test "source vector payloads preparation metadata pressure reclaims only cancellable GC and preserves backing OOM" {
    try testPreparationMetadataPressure(.reclaimable);
    try testPreparationMetadataPressure(.protected);
    try testPreparationMetadataPressure(.backing);
}

test "source vector payloads lone group request and small view descriptors need no preparation heap" {
    const alloc = std.testing.allocator;
    var memory = lsm.MemoryStorage.init(alloc);
    defer memory.deinit();
    var source = try Store.open(alloc, memory.storage(), "/group-inline", false);
    defer source.deinit();
    source.group_commit = true;
    const artifact = try codec.encodeDenseEmbeddingAlloc(alloc, 1, &.{ 1, 2, 3 });
    defer alloc.free(artifact);
    var prepared: [128]payload.Prepared = undefined;
    for (&prepared, 0..) |*item, i| {
        var key: [8]u8 = undefined;
        std.mem.writeInt(u64, &key, i, .little);
        item.* = .{ .reference = try payload.Reference.forArtifact(&key, artifact), .artifact = artifact };
    }
    var failing = std.testing.FailingAllocator.init(alloc, .{ .fail_index = 0 });
    source.preparation_alloc = failing.allocator();
    try Store.prepare(&source, &prepared);
    try Store.prepare(&source, &prepared);
    try std.testing.expectEqual(@as(u64, 128), source.stats.prepared_payloads);
    try std.testing.expectEqual(@as(usize, 0), failing.alloc_index);
}

test "source vector payloads session duplicate insertion at capacity does not grow metadata" {
    const alloc = std.testing.allocator;
    var memory = lsm.MemoryStorage.init(alloc);
    defer memory.deinit();
    var source = try Store.open(alloc, memory.storage(), "/session-duplicate", false);
    defer source.deinit();
    const session = try payload.Session.create(alloc, source.interface());
    defer session.release();
    try session.prepared.ensureTotalCapacity(alloc, 16);
    const capacity = session.prepared.capacity();
    const artifact = try codec.encodeDenseEmbeddingAlloc(alloc, 1, &.{ 1, 2, 3 });
    defer alloc.free(artifact);
    const first = try @import("internal_keys.zig").embeddingArtifactKeyForDocumentAlloc(alloc, "first", "model");
    defer alloc.free(first);
    _ = try session.put(first, artifact);
    for (1..capacity) |i| {
        var name: [32]u8 = undefined;
        const key = try @import("internal_keys.zig").embeddingArtifactKeyForDocumentAlloc(alloc, try std.fmt.bufPrint(&name, "doc-{d}", .{i}), "model");
        defer alloc.free(key);
        _ = try session.put(key, artifact);
    }
    try std.testing.expectEqual(capacity, session.prepared.count());
    var failing = std.testing.FailingAllocator.init(alloc, .{ .fail_index = 0 });
    session.alloc = failing.allocator();
    defer session.alloc = alloc;
    for (0..256) |_| _ = try session.put(first, artifact);
    try std.testing.expectEqual(capacity, session.prepared.capacity());
    try std.testing.expectEqual(@as(usize, 0), failing.alloc_index);
}

test "enrolled source vector payloads retain scratch-only protection without a durable vector key" {
    const t = std.testing;
    var memory = lsm.MemoryStorage.init(t.allocator);
    defer memory.deinit();
    for ([_]bool{ false, true }) |read_only| {
        var source = try Store.openWithPolicy(t.allocator, memory.storage(), "/scratch-source", read_only, .float32, .{
            .protection = .{ .protected_scratch = true },
        });
        defer source.deinit();
        try t.expect(source.opened.store.directoryScope() == null);
        try t.expect(source.opened.store.protected_scratch);
    }
}

test "enrolled source vector payloads reopen encrypted maintenance controls and recover an exact query cut" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{ .iterate = true });
    defer tmp.cleanup();
    const base = try tmp.dir.realPathFileAlloc(io, ".", a);
    defer a.free(base);
    const root = try std.fs.path.join(a, &.{ base, "store" });
    defer a.free(root);
    const target = try std.fs.path.join(a, &.{ base, "cut" });
    defer a.free(target);
    const sealed = try std.fs.path.join(a, &.{ base, "sealed" });
    defer a.free(sealed);
    var storage_owner = try lsm.NativeStorage.init(a, .threaded);
    defer storage_owner.deinit();
    const storage = storage_owner.storage();
    var parent = lsm.WalProtection.initForDirectory(io, &@splat(17), @splat(41));
    defer parent.deinit();
    const opts: Store.OpenPolicy = .{ .protection = .{ .directory = &parent }, .checkpoint_receipts = true };
    for ([_]bool{ false, true }) |read_only| {
        try std.testing.expectError(error.LsmDirectoryIndexProtectionRequired, Store.openWithPolicy(a, storage, root, read_only, .float32, opts));
    }
    parent.index_format = .graph;
    var vector: [1536]f32 = undefined;
    for (&vector, 0..) |*value, i| value.* = @as(f32, @floatFromInt(i)) * 0.13 + 0.14;
    const art = try codec.encodeDenseEmbeddingAlloc(a, 17, &vector);
    defer a.free(art);
    vector[0] = -12.5;
    const second = try codec.encodeDenseEmbeddingAlloc(a, 19, &vector);
    defer a.free(second);
    vector[0] = 81.25;
    const third = try codec.encodeDenseEmbeddingAlloc(a, 23, &vector);
    defer a.free(third);
    const key = try @import("internal_keys.zig").embeddingArtifactKeyForDocumentAlloc(a, "private-document", "model");
    defer a.free(key);
    const Put = struct {
        fn commit(alloc: Allocator, store: *Store, k: []const u8, value: []const u8) !payload.Reference {
            const session = try payload.Session.create(alloc, store.interface());
            defer session.release();
            const ref = try payload.Reference.decode(try session.put(k, value));
            try session.prepareCommit();
            session.committed = true;
            return ref;
        }
        fn check(alloc: Allocator, store: *Store, k: []const u8, ref: payload.Reference, expected: []const u8) !void {
            const session = try payload.Session.create(alloc, store.interface());
            defer session.release();
            const got = try session.getAlloc(alloc, k, &ref.encode());
            defer alloc.free(got);
            try std.testing.expectEqualSlices(u8, expected, got);
        }
    };
    var refs: [3]payload.Reference = undefined;
    var cache_generation: u64 = undefined;
    {
        var live = try Store.openWithPolicy(a, storage, root, false, .float32, opts);
        defer live.deinit();
        refs[0] = try Put.commit(a, &live, key, art);
        try live.checkpoint();
        try Put.check(a, &live, key, refs[0], art);
        const Directory = @import("source_location_directory.zig").Directory;
        const directory = try Directory.create(a);
        defer directory.deinit();
        directory.owner = live.opened.store.directory_owner;
        try directory.update(&live.opened, true);
        try directory.save(storage, root);
        {
            const loaded = try Directory.create(a);
            defer loaded.deinit();
            loaded.owner = directory.owner;
            try loaded.load(storage, root);
            try std.testing.expect(loaded.get(&refs[0].digest) != null);
        }
        refs[1] = try Put.commit(a, &live, key, second);
        var budget: u64 = 1024 * 1024;
        _ = try live.sealQuerySnapshot(io, target, &budget, .none);
        try std.testing.expect(budget < 1024 * 1024);
        budget = 0;
        _ = try live.sealQuerySnapshot(io, sealed, &budget, .none);
        try live.saveCheckpointReceipt(null, null);
        refs[2] = try Put.commit(a, &live, key, third);
        try std.testing.expect(!try live.loadCheckpointReceipt());
        try live.saveCheckpointReceipt(null, null);
        try std.testing.expect(try live.loadCheckpointReceipt());
        try live.establishGarbageDeadline();
        const checkpoint_path = try std.fs.path.join(a, &.{ root, "SOURCE_CHECKPOINT" });
        defer a.free(checkpoint_path);
        const saved = try storage.readFileAlloc(a, checkpoint_path, 4096);
        defer a.free(saved);
        const alias = try std.fs.path.join(a, &.{ root, "wrong-control" });
        defer a.free(alias);
        try storage.writeFileAbsolute(alias, saved);
        try std.testing.expectError(error.AuthenticationFailed, SourceControl.read(a, storage, alias, live.opened.store.directoryScope(), 4096));
        try storage.deleteFileAbsolute(alias);
        saved[saved.len - 1] ^= 1;
        try storage.writeFileAbsolute(checkpoint_path, saved);
        try std.testing.expect(!try live.loadCheckpointReceipt());
        try live.saveCheckpointReceipt(null, null);
        var dir = try tmp.dir.openDir(io, "store", .{ .iterate = true });
        defer dir.close(io);
        var it = dir.iterate();
        var saw_block = false;
        var saw_wal = false;
        while (try it.next(io)) |entry| {
            if (entry.kind != .file) continue;
            const data = try dir.readFileAlloc(io, entry.name, a, .limited(512 * 1024));
            defer a.free(data);
            if (std.mem.endsWith(u8, entry.name, ".afvb")) saw_block = true;
            if (std.mem.endsWith(u8, entry.name, ".afvw") and data.len > 0) {
                saw_wal = true;
                try std.testing.expect(std.mem.startsWith(u8, data, "AFVE"));
            }
            try std.testing.expect(std.mem.indexOf(u8, data, art[art.len - 80 ..]) == null);
            try std.testing.expect(std.mem.indexOf(u8, data, &refs[0].digest) == null);
        }
        try std.testing.expect(saw_block and saw_wal);
        try std.testing.expect(live.opened.store.manifest_segments.len != 0);
        cache_generation = live.opened.store.manifest_segments[0].generation;
        inline for (.{ "SOURCE_CHECKPOINT", "SOURCE_DIRECTORY", "GC_DEADLINE" }) |name| {
            const data = try dir.readFileAlloc(io, name, a, .limited(65536));
            defer a.free(data);
            try std.testing.expect(std.mem.startsWith(u8, data, "AFSC"));
        }
    }
    for ([_][]const u8{ target, sealed }) |cut| {
        var restored = try Store.openWithPolicy(a, storage, cut, true, .float32, opts);
        defer restored.deinit();
        try Put.check(a, &restored, key, refs[0], art);
        try Put.check(a, &restored, key, refs[1], second);
        try std.testing.expectError(error.MissingCommittedVectorPayload, Put.check(a, &restored, key, refs[2], third));
    }
    // A leftover mapping cache names a live block generation. A reader
    // must leave it alone, then the protected startup owner must discard it.
    const cache = try std.fmt.allocPrint(a, "{s}/metadata-{d}.afvmeta", .{ root, cache_generation });
    defer a.free(cache);
    try storage.writeFileAbsolute(cache, "obsolete metadata");
    {
        var reader = try Store.openWithPolicy(a, storage, root, true, .float32, opts);
        defer reader.deinit();
        try std.testing.expectEqual(@as(u64, 17), try storage.fileSize(cache));
    }
    var cold = try Store.openWithPolicy(a, storage, root, false, .float32, opts);
    defer cold.deinit();
    try std.testing.expectError(error.FileNotFound, storage.fileSize(cache));
    try std.testing.expectEqual(1, cold.stats.checkpoint_inventory_restores);
    try Put.check(a, &cold, key, refs[2], third);
    try std.testing.expect(try cold.loadCheckpointReceipt());
    var pinned = try Store.openWithPolicy(a, storage, root, true, .float32, opts);
    defer pinned.deinit();
    try std.testing.expect(try pinned.loadCheckpointReceipt());
    const generation = cold.opened.store.wal_generation;
    vector[0] = 97.0;
    const fourth = try codec.encodeDenseEmbeddingAlloc(a, 24, &vector);
    defer a.free(fourth);
    _ = try Put.commit(a, &cold, key, fourth);
    try std.testing.expectEqual(generation, cold.opened.store.wal_generation);
    try std.testing.expect(!try cold.loadCheckpointReceipt());
    try cold.checkpoint();
    try cold.saveCheckpointReceipt(null, null);
    try std.testing.expect(cold.opened.store.wal_generation != generation);
    try std.testing.expect(try cold.loadCheckpointReceipt());
    try std.testing.expect(!try pinned.loadCheckpointReceipt());
    try Put.check(a, &pinned, key, refs[2], third);
    var wrong = lsm.WalProtection.initForDirectory(io, &@splat(18), @splat(41));
    defer wrong.deinit();
    wrong.index_format = .graph;
    try std.testing.expectError(error.AuthenticationFailed, Store.openWithPolicy(a, storage, target, true, .float32, .{ .protection = .{ .directory = &wrong } }));
}

test "source checkpoint foreground write latency benchmark" {
    const experiment = @import("dense_perf_experiments.zig");
    if (@import("builtin").os.tag != .linux or !experiment.enabled("ANTFLY_BENCH_SOURCE_CHECKPOINT")) return error.SkipZigTest;
    const a = std.heap.smp_allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try tmp.dir.realPathFileAlloc(std.testing.io, ".", a);
    defer a.free(path);
    var disk = try lsm.NativeStorage.init(a, .threaded);
    defer disk.deinit();
    var store = try Store.open(a, disk.storage(), path, false);
    defer store.deinit();
    store.positional_batch_reads = true;
    store.group_commit = false;
    var coords: [768]f32 = undefined;
    for (&coords, 0..) |*v, i| v.* = @as(f32, @floatFromInt(i)) / 768;
    const artifact = try codec.encodeAuthoredDenseEmbeddingAlloc(a, &coords);
    defer a.free(artifact);
    const Trial = struct {
        var started: std.atomic.Value(bool) = .init(false);
        var finished: std.atomic.Value(bool) = .init(false);
        var elapsed: u64 = 0;
        var failure: ?anyerror = null;
        fn stage(_: *Store, phase: Store.CheckpointPhase) !void {
            if (phase == .stage) started.store(true, .release);
        }
        fn run(owner: *Store) void {
            const begin = time.monotonicNs();
            defer {
                elapsed = time.monotonicNs() - begin;
                finished.store(true, .release);
            }
            owner.checkpointOnline() catch |err| {
                failure = err;
            };
        }
        fn batch(owner: *Store, bytes: []const u8, first: usize, n: usize) !u64 {
            var values: [128]payload.Prepared = undefined;
            for (values[0..n], first..) |*item, id| {
                var key: [8]u8 = undefined;
                std.mem.writeInt(u64, &key, id, .little);
                item.* = .{ .reference = try payload.Reference.forArtifact(&key, bytes), .artifact = bytes };
            }
            const start = time.monotonicNs();
            try Store.prepare(owner, values[0..n]);
            return time.monotonicNs() - start;
        }
    };
    const rows = 16384;
    for (0..rows / 128) |i| _ = try Trial.batch(&store, artifact, i * 128, 128);
    // Leave one batch of headroom below the hard suffix bound. This reaches
    // the same capacity wait as a large ingest with only the preloaded WAL.
    const pressure = experiment.enabled("ANTFLY_BENCH_SOURCE_CHECKPOINT_PRESSURE");
    if (pressure) {
        const headroom = 8 * artifact.len;
        store.wal_admission_bytes = (store.opened.store.wal_committed_bytes + headroom) * 4 / 5;
        store.background_checkpoint = true;
    }
    const trace = @import("db/write_stall_trace.zig");
    if (trace.enabled()) std.testing.log_level = .info;
    store.checkpoint_test_hook = Trial.stage;
    const thread = try std.Thread.spawn(.{}, Trial.run, .{&store});
    var joined = false;
    defer if (!joined) thread.join();
    while (!Trial.started.load(.acquire) and !Trial.finished.load(.acquire)) time.yieldNow();
    var durations: [256]u64 = undefined;
    var n: usize = 0;
    for (&durations, 0..) |*latency, i| {
        if (Trial.finished.load(.acquire)) break;
        const old_trace = trace.enter(if (trace.enabled()) i + 1 else null);
        defer _ = trace.enter(old_trace);
        latency.* = try Trial.batch(&store, artifact, rows + 8 * i, 8);
        n += 1;
    }
    thread.join();
    joined = true;
    if (Trial.failure) |err| return err;
    if (n == 0) {
        std.debug.print("CHECKPOINT_RESULT n=0 pressure={} checkpoint_ns={d}\n", .{ pressure, Trial.elapsed });
        return;
    }
    std.mem.sort(u64, durations[0..n], {}, std.sort.asc(u64));
    const usage = std.posix.getrusage(std.posix.rusage.SELF);
    std.debug.print("CHECKPOINT_RESULT n={d} pressure={} checkpoint_ns={d} p50_ns={d} p95_ns={d} p99_ns={d} max_ns={d} rss_kib={d}\n", .{ n, pressure, Trial.elapsed, durations[(n - 1) / 2], durations[(n * 95 + 99) / 100 - 1], durations[(n * 99 + 99) / 100 - 1], durations[n - 1], usage.maxrss });
}

test "durable passage writes during vector reads benchmark" {
    if (@import("builtin").os.tag != .linux or !@import("dense_perf_experiments.zig").enabled("ANTFLY_BENCH_PASSAGE_WAL")) return error.SkipZigTest;
    const a = std.heap.smp_allocator;
    const Backend = @import("lsm_backend.zig").Backend;
    const DocStore = @import("docstore.zig").DocStore;
    const keys = @import("internal_keys.zig");
    const trace = @import("db/write_stall_trace.zig");
    if (trace.enabled()) std.testing.log_level = .info;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try tmp.dir.realPathFileAlloc(std.testing.io, ".", a);
    defer a.free(root);
    const primary = try std.fs.path.join(a, &.{ root, "primary" });
    defer a.free(primary);
    const source = try std.fs.path.join(a, &.{ root, "vectors" });
    defer a.free(source);
    var disk = try lsm.NativeStorage.init(a, .threaded);
    defer disk.deinit();
    var coords: [768]f32 = undefined;
    for (&coords, 0..) |*v, i| v.* = @as(f32, @floatFromInt(i)) / 768;
    const artifact = try codec.encodeAuthoredDenseEmbeddingAlloc(a, &coords);
    defer a.free(artifact);
    const Probe = struct {
        db: *DocStore,
        key: []const u8,
        expected: []const u8,
        reads: usize = 0,
        failure: ?anyerror = null,
        ready: std.Io.Event = .unset,
        stop: std.atomic.Value(bool) = .init(false),
        fn serve(self: *@This()) void {
            defer self.ready.set(std.testing.io);
            while (!self.stop.load(.acquire)) {
                const value = self.db.get(std.heap.smp_allocator, self.key) catch |err| {
                    self.failure = err;
                    return;
                };
                defer std.heap.smp_allocator.free(value);
                if (!std.mem.eql(u8, value, self.expected)) {
                    self.failure = error.WrongServingVector;
                    return;
                }
                self.reads += 1;
                self.ready.set(std.testing.io);
            }
        }
    };
    const seed = try keys.embeddingArtifactKeyForDocumentAlloc(a, "seed", "model");
    defer a.free(seed);
    var elapsed: [32]u64 = undefined;
    const inline_wal = @import("dense_perf_experiments.zig").enabled("ANTFLY_BENCH_PASSAGE_INLINE_WAL");
    for ([_]bool{ false, true }) |recover| {
        const opening = time.monotonicNs();
        var options = @import("db/config.zig").primary_lsm_options_default;
        options.storage = disk.storage();
        options.wal_sync_on_commit = true;
        var backend = try Backend.open(a, primary, options);
        defer if (recover) backend.close() else backend.abandonAfterCrash();
        var raw = try backend.runtimeStore(a, .{ .name = "docs" });
        defer raw.deinit();
        var vectors = try Store.open(a, disk.storage(), source, false);
        defer vectors.deinit();
        var store = try DocStore.openRuntime(a, &raw);
        defer store.close();
        if (!inline_wal) store.payload_store = vectors.interface();
        const open_ns = time.monotonicNs() - opening;
        if (recover) std.debug.print("PASSAGE_WAL_RECOVERY inline_wal={} open_ns={d}\n", .{ inline_wal, open_ns });
        if (!recover) try store.put(seed, artifact);
        var probe = Probe{ .db = &store, .key = seed, .expected = artifact };
        const primary_before = backend.snapshotWriteStats().wal_append_bytes;
        const source_before = vectors.statsSnapshot().wal_bytes_written;
        const thread = if (!recover) try std.Thread.spawn(.{}, Probe.serve, .{&probe}) else null;
        {
            defer if (thread) |t| {
                probe.stop.store(true, .release);
                t.join();
            };
            if (thread != null) probe.ready.waitUncancelable(std.testing.io);
            const wave_start = time.monotonicNs();
            for (&elapsed, 0..) |*duration, batch_id| {
                const prior = trace.enter(if (trace.enabled() and !recover) batch_id + 1 else null);
                defer _ = trace.enter(prior);
                const start = time.monotonicNs();
                var txn = if (!recover) try store.beginWriteTxn() else null;
                errdefer if (txn) |*t| t.abort();
                for (0..128) |i| {
                    var buf: [32]u8 = undefined;
                    const id = try std.fmt.bufPrint(&buf, "row-{d}", .{128 * batch_id + i});
                    const k = try keys.embeddingArtifactKeyForDocumentAlloc(a, id, "model");
                    defer a.free(k);
                    if (txn) |*t| {
                        try t.put(id, id);
                        try t.put(k, artifact);
                    } else {
                        const doc = try store.get(a, id);
                        defer a.free(doc);
                        try std.testing.expectEqualStrings(id, doc);
                        const vec = try store.get(a, k);
                        defer a.free(vec);
                        try std.testing.expectEqualSlices(u8, artifact, vec);
                    }
                }
                if (txn) |*t| {
                    try t.commit();
                    txn = null;
                    duration.* = time.monotonicNs() - start;
                }
            }
            if (!recover) std.debug.print("PASSAGE_WAL_WRITE inline_wal={} elapsed_ns={d} primary_bytes={d} source_bytes={d}\n", .{
                inline_wal,                                                     time.monotonicNs() - wave_start,
                backend.snapshotWriteStats().wal_append_bytes - primary_before, vectors.statsSnapshot().wal_bytes_written - source_before,
            });
        }
        if (probe.failure) |err| return err;
        if (!recover) {
            try std.testing.expect(probe.reads > 0);
            std.mem.sort(u64, &elapsed, {}, std.sort.asc(u64));
            std.debug.print("PASSAGE_WAL batches=32 rows=4096 reads={d} p95_ns={d} max_ns={d}\n", .{ probe.reads, elapsed[30], elapsed[31] });
        }
    }
}

test "source vector payloads published readers and WAL suffix progress during metadata publication" {
    if (@import("builtin").os.tag != .linux and (@import("builtin").os.tag != .macos or !@import("builtin").link_libc)) return error.SkipZigTest;
    const alloc = std.testing.allocator;
    var directory = try @import("../common/test_directory.zig").TestDirectory.init("metadata-publication");
    defer directory.cleanup();
    var disk = try lsm.NativeStorage.init(alloc, .threaded);
    defer disk.deinit();
    native.test_use_metadata = true;
    defer native.test_use_metadata = false;
    const Probe = struct {
        var underlying: lsm.Storage = undefined;
        var owner: *Store = undefined;
        var suffix: payload.Prepared = undefined;
        var appended = false;
        var failed_cache = false;
        fn begin(_: *anyopaque, a: Allocator, path: []const u8) !lsm.storage_io.AtomicWriteSink {
            if (std.mem.endsWith(u8, path, ".afvmeta")) {
                if (!owner.mutex.tryLock()) return error.WriterStillExcluded;
                const blocked = owner.checkpointBlocksAppend();
                owner.mutex.unlock();
                if (blocked) return error.WriterStillExcluded;
                if (appended) {
                    failed_cache = true;
                    return error.NoSpaceLeft;
                }
                try Store.prepare(owner, &.{suffix});
                appended = true;
            }
            return underlying.beginAtomicWrite(a, path);
        }
    };
    Probe.underlying = disk.storage();
    var wrapper = Probe.underlying;
    var table = wrapper.vtable.*;
    table.begin_atomic_write = Probe.begin;
    wrapper.vtable = &table;
    const suffix = try codec.encodeDenseEmbeddingAlloc(alloc, 1000, &.{ 1, 2 });
    defer alloc.free(suffix);
    Probe.suffix = .{ .artifact = suffix, .reference = try payload.Reference.forArtifact("late", suffix) };
    Probe.appended = false;
    Probe.failed_cache = false;
    const batch = try alloc.alloc(payload.Prepared, 512);
    defer alloc.free(batch);
    var n: usize = 0;
    defer for (batch[0..n]) |item| alloc.free(item.artifact);
    for (batch, 0..) |*item, i| {
        const artifact = try codec.encodeDenseEmbeddingAlloc(alloc, @intCast(i + 1), &.{ @floatFromInt(i), 3 });
        item.* = .{ .artifact = artifact, .reference = try payload.Reference.forArtifact("early", artifact) };
        n += 1;
    }
    {
        var source = try Store.open(alloc, wrapper, directory.path(), false);
        defer source.deinit();
        Probe.owner = &source;
        source.append_only = true;
        try Store.prepare(&source, batch);
        try source.checkpointOnline();
        try std.testing.expect(Probe.appended);
        try std.testing.expect(source.opened.store.wal_has_mutations);
    }
    {
        var source = try Store.open(alloc, wrapper, directory.path(), false);
        defer source.deinit();
        Probe.owner = &source;
        source.append_only = true;
        try std.testing.expect(source.opened.readers.len >= 64);
        for (source.opened.readers) |reader| try std.testing.expect(reader.compact.len != 0);
        var snapshot = try source.snapshot(alloc);
        defer snapshot.deinit();
        try source.checkpointOnline();
        try std.testing.expect(Probe.failed_cache);
        try std.testing.expect(!source.poisoned);
        const old = try Store.resolveFrom(&snapshot, alloc, "early", batch[0].reference);
        defer alloc.free(old);
        try std.testing.expectEqualSlices(u8, batch[0].artifact, old);
    }
    var recovered = try Store.open(alloc, disk.storage(), directory.path(), true);
    defer recovered.deinit();
    const late = try Store.resolveFrom(&recovered.opened, alloc, "late", Probe.suffix.reference);
    defer alloc.free(late);
    try std.testing.expectEqualSlices(u8, suffix, late);
    for (batch) |item| {
        const early = try Store.resolveFrom(&recovered.opened, alloc, "early", item.reference);
        defer alloc.free(early);
        try std.testing.expectEqualSlices(u8, item.artifact, early);
    }
}

// Resolve through the ANN reference map, not a direct source lookup. A
// duplicate physical vector must never replace the logical version or key.
fn verifyLiveSharing(alloc: Allocator, source: *native.Opened, batch: []const payload.Prepared) !usize {
    return measureLiveSharing(alloc, source, batch, false);
}

fn measureLiveSharing(alloc: Allocator, source: *native.Opened, batch: []const payload.Prepared, measure: bool) !usize {
    var memory = lsm.MemoryStorage.init(alloc);
    defer memory.deinit();
    const path = "/logical-references";
    const records = try alloc.alloc(native.BatchRecord, batch.len);
    defer alloc.free(records);
    for (records, batch, 0..) |*r, *item, i| r.* = .{
        .kind = .upsert,
        .key = &item.reference.digest,
        .source_sequence = 1,
        .revision = i + 101,
        .reference = .{ .dims = item.reference.dims, .digest = item.reference.digest },
    };
    {
        var store = try native.Store.open(alloc, memory.storage(), path);
        defer store.deinit();
        try store.publishEmptyBase(1, 0, .{ .shard_count = 16, .encoding = .artifact_reference });
        try store.appendBatch(try store.nextBatchId(), records, 1, .{});
    }
    var logical = try native.Store.openWithBlocks(alloc, memory.storage(), path);
    defer logical.deinit();
    logical.external_payloads = source;
    if (measure and @import("builtin").os.tag == .linux) {
        const bench = @import("benchmark_device_io.zig");
        const io = std.testing.io;
        var pages: usize = 0;
        for (source.blocks, source.readers) |block, reader| {
            const path_name = try native.checkpointBlockPathAlloc(alloc, source.store.root_dir, reader.generation, reader.shard_id);
            defer alloc.free(path_name);
            const file = try std.Io.Dir.cwd().openFile(io, path_name, .{});
            defer file.close(io);
            pages += try bench.evictMappedFile(alloc, file, block.shared.payload.mapped.bytes);
        }
        // Same deterministic permutation in all arms. Include lookup of
        // logical IDs, location validation, payload access and verification.
        for ([_]bool{ false, true, true }) |warm| {
            const before = (try bench.Device.baseline()) orelse return error.MissingBenchmarkDevice;
            var hits: usize = 0;
            const start = time.monotonicNs();
            for (0..1334) |n| {
                const k = (n * 7919) % batch.len;
                const r = records[k];
                const found = try logical.locateMatrixPayload(r.key, vector_block.keyHash(r.key), &hits);
                if (found != .vector) return error.MissingCommittedVectorPayload;
                const resolved = try logical.viewExact(found.vector);
                if (resolved.revision != r.revision or resolved.source_sequence != r.source_sequence or
                    !std.mem.eql(u8, batch[k].artifact[codec.header_len + 4 ..], resolved.bytes)) return error.VectorReferenceIdentityMismatch;
            }
            const elapsed = time.monotonicNs() - start;
            const after = (try bench.Device.sample()).?;
            std.debug.print("STREAM_PROBE warm={} pages={} redirects={} ns={} reads={} bytes={}\n", .{
                warm, pages, hits, elapsed, after.reads - before.reads, after.bytes - before.bytes,
            });
        }
        try bench.waveResidentMemory(false, true);
    }
    var redirects: usize = 0;
    for (records, batch) |r, item| {
        const found = try logical.locateMatrixPayload(r.key, vector_block.keyHash(r.key), &redirects);
        try std.testing.expect(found == .vector);
        const resolved = try logical.viewExact(found.vector);
        try std.testing.expectEqual(r.revision, resolved.revision);
        try std.testing.expectEqual(r.source_sequence, resolved.source_sequence);
        try std.testing.expectEqualSlices(u8, item.artifact[codec.header_len + 4 ..], resolved.bytes);
    }
    return redirects;
}

const SharingDistribution = enum { unique, repeated, mixed };

fn measureSharingCheckpoint(alloc: Allocator, rows: usize, distribution: SharingDistribution, sharing: bool, measure: bool) !void {
    var directory = try @import("../common/test_directory.zig").TestDirectory.init("incremental-payload-sharing");
    defer directory.cleanup();
    var disk = try lsm.NativeStorage.init(alloc, .threaded);
    defer disk.deinit();
    native.test_use_metadata = true;
    native.test_share_payloads = sharing;
    defer {
        native.test_use_metadata = false;
        native.test_share_payloads = false;
    }
    const batch = try alloc.alloc(payload.Prepared, rows);
    defer alloc.free(batch);
    var count: usize = 0;
    defer for (batch[0..count]) |item| alloc.free(item.artifact);
    var coords: [768]f32 = @splat(0.5);
    for (batch, 0..) |*item, i| {
        coords[0] = @floatFromInt(switch (distribution) {
            .unique => i,
            .repeated => i % 64,
            // 64 hot values among 49,152 singletons at 65,536 rows.
            .mixed => if (i % 4 == 0) (i / 4) % 64 else i + 64,
        });
        const artifact = try codec.encodeDenseEmbeddingAlloc(alloc, i + 1, &coords);
        item.* = .{ .artifact = artifact, .reference = try payload.Reference.forArtifact("checkpoint", artifact) };
        count += 1;
    }
    const Device = @import("benchmark_device_io.zig").Device;
    {
        var source = try Store.open(alloc, disk.storage(), directory.path(), false);
        defer source.deinit();
        source.append_only = true;
        source.background_checkpoint = false;
        // Keep the whole mixed generation inside the timed checkpoint.
        // This is a fixture setting, never a change to production admission.
        if (distribution == .mixed) source.wal_admission_bytes = 256 * 1024 * 1024;
        const starting_generation = source.opened.store.manifest.?.latest_generation;
        var pos: usize = 0;
        while (pos < rows) : (pos += 128) try Store.prepare(&source, batch[pos..][0..128]);
        try std.testing.expect(source.opened.store.wal_has_mutations);
        try std.testing.expectEqual(starting_generation, source.opened.store.manifest.?.latest_generation);
        if (!measure and distribution == .repeated and sharing) {
            // Stop after all private aliases have been constructed, before
            // manifest publication. A reopened reader must see the WAL.
            const Fault = struct {
                fn stop(_: *Store, phase: Store.CheckpointPhase) !void {
                    if (phase == .publication) return error.InterruptedPublication;
                }
            };
            source.checkpoint_test_hook = Fault.stop;
            try std.testing.expectError(error.InterruptedPublication, source.checkpointOnline());
            source.checkpoint_test_hook = null;
            var rollback = try Store.open(alloc, disk.storage(), directory.path(), true);
            defer rollback.deinit();
            try std.testing.expectEqual(0, try verifyLiveSharing(alloc, &rollback.opened, batch));
            try std.testing.expectEqual(starting_generation, rollback.opened.store.manifest.?.latest_generation);
        }
        const before = if (measure) try Device.baseline() else null;
        const start = time.monotonicNs();
        try source.checkpointOnline();
        const elapsed = time.monotonicNs() - start;
        const after = if (measure) try Device.sample() else null;
        try std.testing.expect(!source.opened.store.wal_has_mutations);
        const path = try std.fmt.allocPrint(alloc, "{s}/metadata-{d}.afvmeta", .{ directory.path(), source.opened.store.manifest.?.latest_generation });
        defer alloc.free(path);
        const image_size = try disk.storage().fileSize(path);
        var live = try source.snapshot(alloc);
        defer live.deinit();
        const aliases = try measureLiveSharing(alloc, &live, batch, measure);
        if (sharing and distribution != .unique) {
            try std.testing.expect(aliases > 0);
            try std.testing.expectEqual(source.stats.sharing_matches, aliases);
        } else try std.testing.expectEqual(0, aliases);
        if (!measure and distribution == .repeated and sharing) {
            var restored_directory = try @import("../common/test_directory.zig").TestDirectory.init("restored-sharing");
            defer restored_directory.cleanup();
            var wal_budget: u64 = 0;
            _ = try source.sealQuerySnapshot(std.testing.io, restored_directory.path(), &wal_budget, .none);
            // Rebuild at a different shard count. Keep the old reader alive
            // through retirement and compare both logical generations.
            {
                source.lock();
                defer source.mutex.unlock();
                try source.checkpointSnapshotLocked(256, false, null);
            }
            try std.testing.expect(source.opened.store.manifest.?.latest_generation > live.store.manifest.?.latest_generation);
            try std.testing.expectEqual(aliases, try verifyLiveSharing(alloc, &live, batch));
            try std.testing.expectEqual(aliases, try verifyLiveSharing(alloc, &source.opened, batch));
            var restored = try Store.open(alloc, disk.storage(), restored_directory.path(), true);
            defer restored.deinit();
            // The portable snapshot intentionally contains no optional cache.
            try std.testing.expectEqual(0, try verifyLiveSharing(alloc, &restored.opened, batch));
            native.test_share_payloads = false;
            defer native.test_share_payloads = true;
            native.test_use_metadata = false;
            defer native.test_use_metadata = true;
            var legacy = try Store.open(alloc, disk.storage(), directory.path(), true);
            defer legacy.deinit();
            try std.testing.expectEqual(0, try verifyLiveSharing(alloc, &legacy.opened, batch));
        }
        if (measure) std.debug.print("LIVE_SHARING rows={} aliases={} directory_bytes={} peak_scratch={} bind_ns={} pressure={}\n", .{
            rows, aliases, source.stats.sharing_directory_bytes, source.stats.sharing_peak_scratch_bytes, source.stats.sharing_bind_ns, source.stats.sharing_pressure_events,
        });
        if (measure) {
            const io = before orelse return error.MissingBenchmarkDevice;
            const end = after orelse return error.MissingBenchmarkDevice;
            std.debug.print("INCREMENTAL_CHECKPOINT rows={} distribution={s} sharing={} ns={} block_bytes={} image_bytes={} reads={} bytes={}\n", .{ rows, @tagName(distribution), sharing, elapsed, source.stats.checkpoint_bytes_written, image_size, end.reads - io.reads, end.bytes - io.bytes });
        }
    }
    var recovered = try Store.open(alloc, disk.storage(), directory.path(), true);
    defer recovered.deinit();
    var mapped: usize = 0;
    var redirected: usize = 0;
    for (recovered.opened.blocks, recovered.opened.readers) |block, reader| {
        try std.testing.expect(reader.compact.len > 0);
        mapped += reader.count;
        const slots = block.shared.representatives;
        if (!sharing or distribution == .unique) try std.testing.expectEqual(0, slots.len);
        for (0..slots.len / 8) |row| {
            const slot = slots[row * 8 ..][0..8];
            if (std.mem.readInt(u32, slot[4..8], .little) != 0) redirected += 1;
        }
    }
    if (!measure) try std.testing.expectEqual(redirected, try verifyLiveSharing(alloc, &recovered.opened, batch));
    try std.testing.expectEqual(rows, mapped);
    if (sharing and distribution == .mixed) {
        try std.testing.expect(redirected > 0 and redirected <= rows / 4 - 64);
    } else try std.testing.expectEqual(if (sharing and distribution == .repeated) rows - 64 else 0, redirected);
    if (measure) std.debug.print("INCREMENTAL_REOPEN redirects={}\n", .{redirected});
    for (batch) |item| {
        const actual = try Store.resolveFrom(&recovered.opened, alloc, "checkpoint", item.reference);
        defer alloc.free(actual);
        try std.testing.expectEqualSlices(u8, item.artifact, actual);
    }
}

test "source vector payloads published readers and WAL suffix progress with streaming payload sharing" {
    if (@import("builtin").os.tag != .linux and (@import("builtin").os.tag != .macos or !@import("builtin").link_libc)) return error.SkipZigTest;
    for ([_]SharingDistribution{ .unique, .repeated, .mixed }) |distribution| try measureSharingCheckpoint(std.testing.allocator, 512, distribution, true, false);
}

test "source checkpoint foreground write latency benchmark incremental payload sharing" {
    if (@import("builtin").os.tag != .linux or !@import("dense_perf_experiments.zig").enabled("ANTFLY_BENCH_INCREMENTAL_SHARING")) return error.SkipZigTest;
    for ([_]SharingDistribution{ .unique, .repeated, .mixed }) |distribution| {
        for ([_]bool{ false, true, true, false }) |sharing| try measureSharingCheckpoint(std.heap.smp_allocator, if (distribution == .mixed) 65536 else 8192, distribution, sharing, true);
    }
}

test "source checkpoint foreground write latency benchmark cold source admission" {
    if (@import("builtin").os.tag != .linux or !@import("dense_perf_experiments.zig").enabled("ANTFLY_BENCH_COLD_SOURCE")) return error.SkipZigTest;
    const alloc = std.heap.smp_allocator;
    const io = std.testing.io;
    const device = @import("benchmark_device_io.zig");
    var disk = try lsm.NativeStorage.init(alloc, .threaded);
    defer disk.deinit();
    const storage = disk.storage();
    defer native.test_use_metadata = false;
    if (native.metadataEnabled()) return error.InvalidBenchmarkCombination;
    const interval = 4096;
    const rows = 5 * interval;
    const batch = try alloc.alloc(payload.Prepared, rows);
    defer alloc.free(batch);
    var count: usize = 0;
    defer for (batch[0..count]) |item| alloc.free(item.artifact);
    var coords: [1536]f32 = @splat(0.5);
    for (batch, 0..) |*item, i| {
        coords[0] = @floatFromInt(i);
        const artifact = try codec.encodeDenseEmbeddingAlloc(alloc, i + 1, &coords);
        item.* = .{ .artifact = artifact, .reference = try payload.Reference.forArtifact("checkpoint", artifact) };
        count += 1;
    }
    // Build each arm from an empty directory. Switching only at reopen
    // would not charge the compact reader for constructing its metadata.
    var reference_digest: ?[32]u8 = null;
    // The last arm models the retained 1M + 250K boundary. The old 80%
    // has no sidecars and must still be admitted through native validation.
    for ([_]usize{ rows, 0, 0, rows, 4 * interval }) |legacy_rows| {
        const compact = legacy_rows < rows;
        native.test_use_metadata = legacy_rows == 0;
        var directory = try @import("../common/test_directory.zig").TestDirectory.init("source-admission");
        defer directory.cleanup();
        var paths: std.ArrayList([]u8) = .empty;
        defer {
            for (paths.items) |path| alloc.free(path);
            paths.deinit(alloc);
        }
        var checkpoint_ns: u64 = 0;
        var prepare_ns: u64 = 0;
        var block_bytes: u64 = 0;
        var digest = std.crypto.hash.sha2.Sha256.init(.{});
        var image_bytes: u64 = 0;
        {
            var source = try Store.open(alloc, storage, directory.path(), false);
            defer source.deinit();
            source.append_only = true;
            source.background_checkpoint = false;
            const initial = try device.Device.sample() orelse return error.MissingBenchmarkDevice;
            const start = time.monotonicNs();
            var pos: usize = 0;
            while (pos < rows) : (pos += 128) {
                native.test_use_metadata = pos >= legacy_rows;
                const began = time.monotonicNs();
                try Store.prepare(&source, batch[pos..][0..128]);
                prepare_ns += time.monotonicNs() - began;
                if ((pos + 128) % interval == 0) {
                    const started = time.monotonicNs();
                    try source.checkpointOnline();
                    checkpoint_ns += time.monotonicNs() - started;
                    if (!native.test_use_metadata) continue;
                    const path = try std.fmt.allocPrint(alloc, "{s}/metadata-{d}.afvmeta", .{ directory.path(), source.opened.store.manifest.?.latest_generation });
                    errdefer alloc.free(path);
                    image_bytes += try storage.fileSize(path);
                    try paths.append(alloc, path);
                }
            }
            const build_ns = time.monotonicNs() - start;
            const usage = try (try device.Device.sample() orelse return error.MissingBenchmarkDevice).difference(initial);
            std.debug.print("source_build compact={} legacy_rows={} rows={} dims={} checkpoints={} build_ns={} prepare_ns={} checkpoint_ns={} reads={} read_bytes={} writes={} written={} image_bytes={}\n", .{ compact, legacy_rows, rows, coords.len, rows / interval, build_ns, prepare_ns, checkpoint_ns, usage.reads, usage.bytes, usage.writes.?, usage.written.?, image_bytes });
            for (source.opened.store.manifest_segments) |s| {
                const path = try native.checkpointBlockPathAlloc(alloc, directory.path(), s.generation, s.shard_id);
                errdefer alloc.free(path);
                var block = try storage.mapDirectImmutableArtifact(alloc, path);
                defer block.deinit();
                block_bytes += block.bytes.len;
                digest.update(block.bytes);
                try paths.append(alloc, path);
            }
        }
        const actual_digest = digest.finalResult();
        if (reference_digest) |expected| try std.testing.expectEqualSlices(u8, &expected, &actual_digest);
        reference_digest = actual_digest;
        std.debug.print("source_fixture compact={} files={} block_bytes={} image_bytes={}\n", .{ compact, paths.items.len, block_bytes, image_bytes });
        var pages: usize = 0;
        for (paths.items) |path| {
            var mapping = try storage.mapDirectImmutableArtifact(alloc, path);
            defer mapping.deinit();
            const file = try std.Io.Dir.cwd().openFile(io, path, .{});
            defer file.close(io);
            try file.sync(io);
            pages += try device.evictSyncedFixture(alloc, file, mapping.bytes);
        }
        const before = try device.Device.baseline() orelse return error.MissingBenchmarkDevice;
        const began = time.monotonicNs();
        var reopened = try Store.open(alloc, storage, directory.path(), false);
        defer reopened.deinit();
        const elapsed = time.monotonicNs() - began;
        const after = try device.Device.sample() orelse return error.MissingBenchmarkDevice;
        var admitted: usize = 0;
        var covered: usize = 0;
        for (reopened.opened.readers) |reader| {
            admitted += reader.count;
            if (reader.compact.len != 0) covered += reader.count;
        }
        try std.testing.expectEqual(rows, admitted);
        try std.testing.expectEqual(rows - legacy_rows, covered);
        for (0..32) |i| {
            const item = batch[i * (rows / 32)];
            const actual = try Store.resolveFrom(&reopened.opened, alloc, "checkpoint", item.reference);
            defer alloc.free(actual);
            try std.testing.expectEqualSlices(u8, item.artifact, actual);
        }
        const wave_ns = time.monotonicNs() - began;
        const end = try device.Device.sample() orelse return error.MissingBenchmarkDevice;
        std.debug.print("source_admission compact={} blocks={} pages={} covered={} open_ns={} reads={} bytes={} through_queries_ns={} through_reads={} through_bytes={}\n", .{ compact, reopened.opened.readers.len, pages, covered, elapsed, after.reads - before.reads, after.bytes - before.bytes, wave_ns, end.reads - before.reads, end.bytes - before.bytes });
    }
}
